//! Clients events related logic and type definitions. For example, receival of client events from applications throught the HTTP API.

// pub(crate) mod admin_endpoints; // TODO: Add axum dependencies
#[cfg(feature = "websocket")]
pub(crate) mod chunk_reassembly;
pub(crate) mod client_peer;
pub(crate) mod client_put_admission;
pub(crate) mod combinator;
pub(crate) mod error;
#[cfg(test)]
mod integration_verification;
#[cfg(feature = "websocket")]
pub(crate) mod principal;
pub(crate) mod proxy;
pub(crate) mod result_router;
pub(crate) mod session_actor;
pub(crate) mod subscribe_attempt;
pub(crate) mod test;
#[cfg(test)]
mod test_correlation;
pub(crate) mod types;
#[cfg(test)]
mod unregister_dispatch_tests;

/// Largest client WebSocket message, and frame, the node accepts (see
/// `websocket::configure_upgrade`).
///
/// Lives here, outside the `websocket` feature gate, because it is also the
/// only bound on the size of a contract's code: a client PUT carries code,
/// parameters and state in one message of at most this many bytes. The
/// transport's inbound stream cap (`streaming::MAX_STREAM_TOTAL_BYTES`) is
/// derived from it, and that cap must not depend on which features this node
/// was built with, since the peer sending the stream may differ.
pub(crate) const WEBSOCKET_MAX_MESSAGE_SIZE: usize = 100 * 1024 * 1024;
/// Per-user operation/export rate limiting for hosted mode (#4561, P5 of #4381).
/// Not gated on the `websocket` feature: it has no axum dependency (just
/// `DashMap` + `tokio::time` + `UserId`) and its `DEFAULT_*` constants are the
/// single source of truth for the operator-config defaults in `config.rs`,
/// which compiles with or without the feature.
pub(crate) mod user_op_rate_limit;
#[cfg(feature = "websocket")]
pub(crate) mod websocket;

pub(crate) use error::{Error, ensure_peer_ready};
pub(crate) use proxy::BoxedClient;
pub use proxy::ClientEventsProxy;
pub(crate) use types::HostIncomingMsg;
pub use types::{
    AuthToken, ClientId, ConnectionScope, HostNotification, HostResult, OpenRequest, RequestId,
    SharedNotification,
};

use either::Either;
use freenet_stdlib::{
    client_api::{
        ClientError, ClientRequest, ContractRequest, ContractResponse, ErrorKind, HostResponse,
        QueryResponse,
    },
    prelude::*,
};
use futures::stream::FuturesUnordered;
use futures::{FutureExt, StreamExt, future::BoxFuture};
use std::convert::Infallible;
use tracing::Instrument;

use self::subscribe_attempt::ClientSubscribeAttempt;
use crate::contract::{ClientResponsesReceiver, ContractHandlerEvent};
use crate::message::{NodeEvent, QueryResult};
use crate::node::OpManager;
use crate::operations::{OpError, get, put, update};
use crate::ring::KnownPeerKeyLocation;
use crate::tracing::NetEventLog;
use crate::{config::GlobalExecutor, contract::StoreResponse};

use crate::contract::{contains_debug_sections, debug_sections};

/// Test-only record of the `subscribe` flag a client's GET or PUT was started
/// with, so tests can tell a request started without its subscription from one
/// that was not changed. Keyed by client id, which is unique per test.
#[cfg(test)]
static STARTED_WITH_SUBSCRIBE: std::sync::Mutex<Vec<(ClientId, bool)>> =
    std::sync::Mutex::new(Vec::new());

/// Per-(client, contract) locks serialising a client's subscription
/// registration (listener, then ring entry) against its `Unsubscribe`
/// (listener, then ring entry) for the same contract (#6685), and against the
/// removal that follows a failed request (`subscribe_attempt`). The Subscribe
/// arm holds it to the end of the arm, which also covers starting the op;
/// GET and PUT hold it only across the registration.
///
/// Each side touches the executor and then the ring with an await between, so
/// without this a registration landing inside an unsubscribe's gap could leave
/// the executor delivering to a client the ring no longer counts as demand (or
/// the reverse). Requests run concurrently, so this orders the two critical
/// sections, not the requests: an `Unsubscribe` sent before the `Subscribe`'s
/// reply can still run before that registration, so a client should await
/// the reply first. Entries are removed when the last holder lets go.
static SUBSCRIPTION_CHANGE_LOCKS: std::sync::LazyLock<SubscriptionChangeLocks> =
    std::sync::LazyLock::new(crate::util::compact_dashmap::compact_dashmap);

type SubscriptionChangeLocks =
    dashmap::DashMap<(ClientId, ContractInstanceId), Arc<tokio::sync::Mutex<()>>>;

/// Held while a client's subscription to one contract is being registered or
/// removed; see [`SUBSCRIPTION_CHANGE_LOCKS`].
struct SubscriptionChangeGuard {
    key: (ClientId, ContractInstanceId),
    guard: Option<tokio::sync::OwnedMutexGuard<()>>,
}

impl Drop for SubscriptionChangeGuard {
    fn drop(&mut self) {
        drop(self.guard.take());
        // Only this map holds the lock once no task has it or waits for it.
        SUBSCRIPTION_CHANGE_LOCKS.remove_if(&self.key, |_, lock| Arc::strong_count(lock) == 1);
    }
}

async fn lock_subscription_change(
    client_id: ClientId,
    contract: ContractInstanceId,
) -> SubscriptionChangeGuard {
    let key = (client_id, contract);
    let lock = SUBSCRIPTION_CHANGE_LOCKS
        .entry(key)
        .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
        .clone();
    SubscriptionChangeGuard {
        key,
        guard: Some(lock.lock_owned().await),
    }
}

/// Helper function to register a subscription listener for GET/PUT operations with auto-subscribe.
///
/// Returns `Ok(None)` when the client's `Disconnect` was handled before or
/// during the registration: nothing stays registered, and the caller must not
/// start a subscription for it. Otherwise the caller settles the returned
/// attempt with the request's outcome.
async fn register_subscription_listener(
    op_manager: &Arc<OpManager>,
    instance_id: ContractInstanceId,
    client_id: ClientId,
    subscription_listener: mpsc::Sender<HostNotification>,
    user: Option<crate::wasm_runtime::UserId>,
    operation_type: &str,
) -> Result<Option<ClientSubscribeAttempt>, Error> {
    // The client's `Disconnect` may already have been handled: requests run as
    // independent tasks, so one can still be in flight after it. Nothing would
    // ever clean up a subscription registered now (ANT-2026-VCHSBVO6).
    if op_manager.ring.is_client_disconnected(client_id) {
        tracing::debug!(
            client_id = %client_id,
            contract = %instance_id,
            operation = operation_type,
            "Client already disconnected, not registering subscription listener"
        );
        return Ok(None);
    }
    tracing::debug!(
        client_id = %client_id,
        contract = %instance_id,
        operation = operation_type,
        "Registering subscription listener"
    );
    let _subscription_change = lock_subscription_change(client_id, instance_id).await;
    let register_listener = op_manager
        .notify_contract_handler_prioritized(
            ContractHandlerEvent::RegisterSubscriberListener {
                key: instance_id,
                client_id,
                summary: None, // No summary for GET/PUT-based subscriptions
                subscriber_listener: subscription_listener,
                user,
            },
            crate::contract::Priority::ClientLocal,
        )
        .await
        .inspect_err(|err| {
            tracing::error!(
                client_id = %client_id,
                contract = %instance_id,
                operation = operation_type,
                error = %err,
                "Register subscriber listener failed"
            );
        });
    match register_listener {
        Ok(ContractHandlerEvent::RegisterSubscriberListenerResponse { result: Ok(()) }) => {
            tracing::debug!(
                client_id = %client_id,
                contract = %instance_id,
                operation = operation_type,
                "Subscriber listener registered successfully"
            );
            // Register client subscription to prevent upstream unsubscription while this client is active
            let result = op_manager
                .ring
                .add_client_subscription(&instance_id, client_id);
            let attempt = ClientSubscribeAttempt::new(
                op_manager.clone(),
                instance_id,
                client_id,
                result.attempt,
            );
            // Emit telemetry if this was the first client (hosting started)
            if result.is_first_client {
                if let Some(event) = NetEventLog::hosting_started(&op_manager.ring, instance_id) {
                    op_manager.ring.register_events(Either::Left(event)).await;
                }
            }
            if sweep_if_client_disconnected(op_manager, client_id).await {
                return Ok(None);
            }
            Ok(Some(attempt))
        }
        // #4681: registration was rejected (e.g. subscriber-limit reached).
        // Forward the underlying RequestError so the client sees the real
        // reason instead of a generic "unexpected op state".
        Ok(ContractHandlerEvent::RegisterSubscriberListenerResponse { result: Err(e) }) => {
            static REJECTED_LOG: crate::util::log_limiter::LogLimiter =
                crate::util::log_limiter::LogLimiter::once_a_minute();
            if let Some(suppressed) = REJECTED_LOG.permit() {
                tracing::error!(
                    client_id = %client_id,
                    contract = %instance_id,
                    operation = operation_type,
                    error = %e,
                    suppressed,
                    phase = "registration_failed",
                    "Subscriber listener registration rejected (logged at most once a minute)"
                );
            }
            Err(Error::Registration(e))
        }
        _ => {
            tracing::error!(
                client_id = %client_id,
                contract = %instance_id,
                operation = operation_type,
                phase = "registration_failed",
                "Subscriber listener registration failed"
            );
            discard_unconfirmed_listener(op_manager, instance_id, client_id);
            Err(Error::Op(OpError::UnexpectedOpState))
        }
    }
}

/// serve-DURING gate (#4642 R3 piece C — `hosting-invariants.md` invariant 1).
///
/// Decides whether a client GET is answered from this node's LOCAL copy
/// immediately, or routed through the network. The originator serves its best
/// local copy the instant it holds a FRESH one — it never blocks a read on a
/// network round-trip to confirm freshness (serve-DURING).
///
/// Serve locally when we have valid local state (`local_satisfies_request`) AND
/// any of:
/// 1. **No connections** — an isolated node can only answer from local state.
/// 2. **Actively receiving updates** (`is_subscribed`) — a network/client
///    subscription keeps the copy fresh.
/// 3. **Local interest** (`has_local_interest`) — this node is a fresh in-mesh
///    HOST of the contract. `has_local_interest` is true for a demandless
///    every-hop hosting copy (it registers `hosting = true` and joins the
///    InterestSync anti-entropy heartbeat — #4744 piece B), a local-client-
///    subscribed copy, or a copy with a downstream subscriber. This is the SAME
///    predicate the TERMINUS serve gate uses (`check_local_with_interest_gate`
///    → `InterestManager::has_local_interest`), so the originator no longer
///    routes a whole GET for a copy it already holds fresh.
///
/// Term 3 REPLACES the pre-serve-DURING `is_hosting_contract &&
/// has_local_client_access` gate, which served only copies the LOCAL user had
/// touched and forced a demandless hosted copy to route the whole GET — the
/// exact "goes dark on a read it could answer" gap serve-DURING closes.
/// Freshness is NOT confirmed here; it rides on the anti-entropy mesh
/// (invariant 1), and an isolated holder serves best-effort at the ~5-9%
/// near-miss floor. `local_satisfies_request` already guarantees valid state is
/// present, so a phantom (interested-but-stateless, #4440) copy is excluded even
/// though it can register interest via a downstream subscriber.
///
/// Do NOT re-add `is_hosting_contract` (the in-memory hosting-cache membership)
/// as a serve term — see .claude/rules/hosting-invariants.md (invariant 1). A
/// hosting-cache copy is NOT necessarily in the update mesh: on restart the
/// cache is restored but the InterestManager is not, so `is_hosting_contract`
/// can be true while the copy has no freshening path. Serving on it would
/// re-introduce the #3698 stale-serve bug. The correct fix for restored copies
/// is to rehydrate `has_local_interest` at startup
/// (`OpManager::rehydrate_local_hosting_interest`, #4780), which registers the
/// copy into anti-entropy so `has_local_interest` (term 3) is a true
/// fresh-in-mesh signal — NOT to widen this gate.
// `pub(crate)` so the restart-rehydration regression test
// (`node::op_state_manager::tests`) can assert the ACTUAL serve decision for a
// restored contract, not just the `has_local_interest` input — guarding against
// a future refactor that decouples the gate from `has_local_interest`. Pure fn,
// no state, safe to expose in-crate.
pub(crate) fn should_serve_local_copy(
    local_satisfies_request: bool,
    connection_count: usize,
    is_subscribed: bool,
    has_local_interest: bool,
) -> bool {
    local_satisfies_request && (connection_count == 0 || is_subscribed || has_local_interest)
}

/// Finish removing a client's subscription to `contract` from the ring:
/// release the clients' interest refcount when the ring handed it back
/// (`release_interest`, true only for the last WebSocket client and only if it
/// was held), and tear down the upstream subscription if nothing on this node
/// still needs it.
///
/// Returns whether the node lost local interest in `contract`. The caller
/// tells neighbours at once, as a downstream unsubscribe does, rather than
/// leaving them to learn it from the next interest heartbeat: the disconnect
/// sweep batches every contract into one `ChangeInterests`, because a client
/// can hold up to `MAX_SUBSCRIPTIONS_PER_CLIENT` and one event per contract
/// would burst the event loop's notification channel.
///
/// Shared by the disconnect sweep (once per contract the client held) and a
/// client's `Unsubscribe` (for the one contract), so the two cannot drift.
async fn release_client_subscription(
    op_manager: &Arc<OpManager>,
    contract: &ContractKey,
    release_interest: bool,
) -> bool {
    let lost_interest =
        release_interest && op_manager.interest_manager.remove_local_client(contract);

    // Send Unsubscribe upstream when no interest remains.
    // FLIP (keystone P6, #4642): the collapse decision is driven by the
    // reconcile controller's strict-farther interest gate
    // (`reconcile_wants_collapse` = `!contract_in_use`), replacing the
    // legacy ANY-downstream `should_unsubscribe_upstream`. The teardown
    // still targets the STORED upstream (narrow flip keeps the flag).
    // `contract_in_use` also counts a recent local GET/PUT, so a contract
    // read within the lease window keeps its upstream for now (#4738).
    if op_manager.reconcile_wants_collapse(
        contract,
        crate::node::network_status::ReconcileShadowSite::Collapse,
    ) {
        let op_mgr = op_manager.clone();
        let contract = *contract;
        GlobalExecutor::spawn(async move {
            // Re-check: a client may have subscribed between the decision
            // and this task running, and its upstream must survive.
            // `contract_in_use` is the side-effect-free half of the
            // decision (`reconcile_wants_collapse` also records telemetry).
            if op_mgr.ring.contract_in_use(&contract) {
                return;
            }
            op_mgr.send_unsubscribe_upstream(&contract).await;
        });
    }
    lost_interest
}

/// Remove one client's subscription to one contract, which frees its slots:
/// what a disconnect does, for one contract. Returns whether there was one, or
/// why it could not be removed.
///
/// The caller holds the client's subscription-change lock, so neither step
/// interleaves with a registration's.
async fn remove_client_subscription(
    op_manager: &Arc<OpManager>,
    contract: ContractInstanceId,
    client_id: ClientId,
) -> Result<bool, String> {
    // 1. Drop the notification channel and free the per-client slot.
    let listener_removed = match op_manager
        .notify_contract_handler_prioritized(
            ContractHandlerEvent::UnregisterSubscriberListener {
                key: contract,
                client_id,
            },
            crate::contract::Priority::ClientLocal,
        )
        .await
    {
        Ok(ContractHandlerEvent::UnregisterSubscriberListenerResponse { was_subscribed }) => {
            was_subscribed
        }
        Ok(other) => {
            tracing::error!(
                %client_id,
                %contract,
                response = %other,
                "Unexpected response to UnregisterSubscriberListener"
            );
            return Err("unexpected contract handler response".to_string());
        }
        Err(err) => return Err(err.to_string()),
    };

    // 2. Drop the ring's record of this client's demand, then release the
    //    interest it held and, if the contract is no longer in use, the
    //    upstream subscription.
    let ring = op_manager
        .ring
        .remove_client_from_contract(&contract, client_id);
    if let Some(contract) = &ring.contract {
        if release_client_subscription(op_manager, contract, ring.released_interest.is_some()).await
        {
            crate::operations::broadcast_change_interests(op_manager, vec![], vec![*contract])
                .await;
        }
    }
    Ok(listener_removed || ring.was_subscribed)
}

/// A registration got no answer. The handler may still carry it out later, for
/// a client that has been told it failed, so queue its removal behind it. Not
/// for a client that was subscribed before: that subscription stays.
///
/// The caller holds the client's subscription-change lock, so a retry's
/// registration is queued after this.
fn discard_unconfirmed_listener(
    op_manager: &OpManager,
    contract: ContractInstanceId,
    client_id: ClientId,
) {
    if op_manager.ring.is_client_subscribed(&contract, client_id) {
        return;
    }
    if let Err(err) = op_manager
        .ch_outbound
        .send_to_handler_fire_and_forget_prioritized(
            ContractHandlerEvent::UnregisterSubscriberListener {
                key: contract,
                client_id,
            },
            crate::contract::Priority::ClientLocal,
        )
    {
        tracing::warn!(
            %client_id,
            %contract,
            error = %err,
            "Could not discard a listener registration that got no answer"
        );
    }
}

/// Remove everything a client's `Disconnect` is responsible for: delegate
/// notification routing, ring and interest subscriptions, upstream
/// subscriptions nobody needs any more, and the contract handler's
/// per-client state. Idempotent, so it is also run again when a registration
/// lands after the client's `Disconnect` (ANT-2026-VCHSBVO6).
async fn sweep_disconnected_client(op_manager: &Arc<OpManager>, client_id: ClientId) {
    // Drop any delegate-notification routing registrations for this
    // client (#3275).
    crate::contract::delegate_app_registry::remove_client(client_id);

    let result = op_manager
        .ring
        .remove_client_from_all_subscriptions(client_id);

    // End this client's streaming PUTs still waiting for a permit (#6679).
    // AFTER the line above, which records the client as disconnected: a PUT
    // that creates a fresh entry after this removal is then refused by the
    // `is_client_disconnected` check in `acquire_streaming_put_permit`.
    op_manager
        .client_put_admission
        .client_disconnected(client_id);
    let mut lost_interest = Vec::new();
    for contract in &result.affected_contracts {
        let release_interest = result.released_interests.contains(contract);
        if release_client_subscription(op_manager, contract, release_interest).await {
            lost_interest.push(*contract);
        }
    }
    // A subscribe completing on another worker thread since its contract's
    // release may have taken interest again and announced it; retracting it
    // after that would leave neighbours believing the node uninterested until
    // the next interest heartbeat. This narrows that window, as the
    // subscription-cache sweep's identical filter does (`ring.rs`); a re-take
    // between here and the send remains (#5780).
    lost_interest.retain(|contract| !op_manager.interest_manager.has_local_interest(contract));
    if !lost_interest.is_empty() {
        crate::operations::broadcast_change_interests(op_manager, vec![], lost_interest).await;
    }
    if !result.affected_contracts.is_empty() {
        tracing::debug!(
            %client_id,
            subscriptions_cleaned = result.affected_contracts.len(),
            "Cleaned up client subscriptions and interest tracking"
        );
    }

    // Notify contract handler to clean up shared_summaries and
    // shared_notifications for this client (fire-and-forget — no response needed).
    if let Err(err) = op_manager
        .ch_outbound
        .send_to_handler_fire_and_forget(ContractHandlerEvent::ClientDisconnect { client_id })
    {
        // A refusal by a full lane is also counted, and logged at powers of two.
        tracing::debug!(
            %client_id,
            error = %err,
            "Failed to notify contract handler of client disconnect"
        );
    }

    // Drop the session actor's registrations for this client. It only forgets
    // one when a result is delivered, so a transaction whose request never
    // produced a result would otherwise stay registered for good.
    op_manager
        .ch_outbound
        .notify_session_actor_client_disconnect(client_id)
        .await;
}

/// Run the disconnect sweep again if `client_id`'s `Disconnect` was handled
/// while a registration for it was in flight.
///
/// The `Disconnect` records the client before it sweeps, so for any
/// registration either the sweep finds it, or this check, which runs after the
/// registration, sees the record and removes it (ANT-2026-VCHSBVO6). Returns
/// whether the client was gone.
async fn sweep_if_client_disconnected(op_manager: &Arc<OpManager>, client_id: ClientId) -> bool {
    if op_manager.ring.is_client_disconnected(client_id) {
        tracing::debug!(
            %client_id,
            "Client disconnected while a subscription was being registered, sweeping again"
        );
        sweep_disconnected_client(op_manager, client_id).await;
        return true;
    }
    false
}

/// Report an operation init failure to the client via the result router.
async fn report_op_init_error(
    op_manager: &OpManager,
    tx: crate::message::Transaction,
    contract: &(impl std::fmt::Display + Sync),
    op_name: &str,
    err: &OpError,
    client_id: ClientId,
    request_id: RequestId,
) {
    tracing::error!(
        client_id = %client_id,
        request_id = %request_id,
        tx = %tx,
        contract = %contract,
        error = %err,
        phase = "error",
        "{op_name} request failed"
    );

    // Convert ring errors to type-safe ErrorKind variants so that downstream
    // consumers (e.g. the HTTP handler's SERVICE_UNAVAILABLE page) can match on
    // them instead of relying on error message string contents.
    let error_kind = match err {
        OpError::RingError(crate::ring::RingError::EmptyRing) => ErrorKind::EmptyRing,
        OpError::RingError(crate::ring::RingError::PeerNotJoined) => ErrorKind::PeerNotJoined,
        // Admission-gate rejection during graceful shutdown — surface
        // as the existing `Shutdown` kind so clients see the same
        // typed reason as a mid-flight cancellation. Without an
        // explicit arm here the match is non-exhaustive (CI fails),
        // so this also serves as the source-of-truth for the
        // user-visible shape of `OpError::NodeShuttingDown`.
        OpError::NodeShuttingDown => ErrorKind::Shutdown,
        // Phase 7 egress self-block (#4300): a local client originated a
        // request for a contract this node has banned. Surface as a
        // typed `OperationError` (no dedicated wire variant exists in
        // stdlib, and adding one would be a wire-format change requiring
        // a separate stdlib-first release) so the client sees a clear,
        // contract-named reason instead of a silent timeout.
        OpError::ContractBanned { .. }
        | OpError::RingError(crate::ring::RingError::ConnError(_))
        | OpError::RingError(crate::ring::RingError::NoHostingPeers(_))
        | OpError::ConnError(_)
        | OpError::ContractError(_)
        | OpError::ExecutorError(_)
        | OpError::UnexpectedOpState
        | OpError::InvalidStateTransition { .. }
        | OpError::NotificationError
        | OpError::PeerDisconnected { .. }
        | OpError::NotificationChannelError(_)
        | OpError::IncorrectTxType(..)
        | OpError::OpNotPresent(_)
        | OpError::StreamCancelled
        | OpError::OrphanStreamClaimFailed
        | OpError::RelayedApplyLostContract { .. }
        | OpError::HostingFull { .. } => ErrorKind::OperationError {
            cause: format!("{op_name} operation failed: {err}").into(),
        },
    };

    // Clean up request router BEFORE sending the error response so a client
    // retrying immediately on receipt cannot coalesce onto this failed
    // transaction and receive stale errors or hang (diagnostic report 8TSMXY).
    op_manager.completed(tx);

    let error_response = Err(error_kind.into());

    if let Err(e) = op_manager.result_router_tx.try_send((tx, error_response)) {
        tracing::error!(
            tx = %tx,
            error = %e,
            "Failed to send {op_name} error to result router \
             (channel full or closed)"
        );
    }
}

/// RAII cleanup guard for a newly created `RequestRouter` entry.
///
/// Armed only when `route_request` returned `should_start_operation == true`
/// (this caller owns the new transaction). If an intermediate fallible step
/// such as `waiting_for_transaction_result` returns early with `?` or the task
/// is dropped before the operation driver is spawned, dropping the guard calls
/// `op_manager.completed(tx)` so the resource does not remain pinned in
/// `RequestRouter::resource_to_transaction`.
struct PendingRouteGuard<'a> {
    op_manager: &'a OpManager,
    tx: crate::message::Transaction,
    armed: bool,
}

impl<'a> PendingRouteGuard<'a> {
    fn new(op_manager: &'a OpManager, tx: crate::message::Transaction, armed: bool) -> Self {
        Self {
            op_manager,
            tx,
            armed,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for PendingRouteGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.op_manager.completed(self.tx);
            // Also publish a terminal error for any concurrent waiter that may
            // have coalesced onto `self.tx` while we were suspended in
            // `waiting_for_transaction_result` or before spawning the driver.
            // On the `?` error path from `waiting_for_transaction_result`, our
            // own client was never registered in SessionActor, so this cannot
            // double-deliver to the originating client.
            let err: HostResult = Err(ErrorKind::OperationError {
                cause: std::borrow::Cow::Borrowed(
                    "operation aborted before starting; retry request",
                ),
            }
            .into());
            if let Err(send_err) = self.op_manager.result_router_tx.try_send((self.tx, err)) {
                tracing::debug!(
                    tx = %self.tx,
                    error = %send_err,
                    "Failed to publish aborted-route error to result router"
                );
            }
        }
    }
}

/// Process client events.
///
/// # Architecture: Dual-Mode Client Handling
///
/// This function operates in one of two modes based on `op_manager.actor_clients`:
///
/// - Uses ResultRouter → SessionActor for centralized client communication
/// - Uses RequestRouter for operation deduplication (multiple clients share one operation)
/// - More scalable and efficient for concurrent clients
pub async fn client_event_handling<ClientEv>(
    op_manager: Arc<OpManager>,
    mut client_events: ClientEv,
    mut client_responses: ClientResponsesReceiver,
    node_controller: tokio::sync::mpsc::Sender<NodeEvent>,
) -> anyhow::Result<Infallible>
where
    ClientEv: ClientEventsProxy + Send + 'static,
{
    let request_router = std::sync::Arc::new(crate::node::RequestRouter::new());
    // Register the router with op_manager so completed operations clean up stale entries.
    // Without this, subsequent requests for the same resource would hang forever.
    op_manager.set_request_router(request_router.clone());
    let request_router = Some(request_router);
    let mut results = FuturesUnordered::new();
    // Cleared when every response sender is gone: a closed channel is always
    // ready, so polling it again would spin this task and starve the runtime
    // (under paused time, stop the clock).
    let mut responses_open = true;
    loop {
        // Uses deterministic_select! for DST - guards are evaluated BEFORE futures are created
        crate::deterministic_select! {
            client_request = client_events.recv() => {
                let req = match client_request {
                    Ok(request) => {
                        tracing::debug!(
                            client_id = %request.client_id,
                            request_id = %request.request_id,
                            request_type = ?crate::util::bounded_debug::ClientRequestSummary(&request.request),
                            "Received client request"
                        );
                        request
                    }
                    Err(error) if matches!(error.kind(), ErrorKind::Shutdown) => {
                        node_controller.send(NodeEvent::Disconnect { cause: None }).await.ok();
                        anyhow::bail!("shutdown event");
                    }
                    Err(error) if matches!(error.kind(), ErrorKind::TransportProtocolDisconnect) => {
                        // A single client disconnecting is not fatal — continue serving
                        // other clients. The combinator already cleaned up the dead slot.
                        tracing::debug!(error = %error, "Client transport disconnected");
                        continue;
                    }
                    Err(error) => {
                        tracing::debug!(error = %error, "Client error");
                        continue;
                    }
                };
                let cli_id = req.client_id;
                let delegate_origin = delegate_origin_for_request(&req.request);
                let res = process_open_request(req, op_manager.clone(), request_router.clone()).await;
                results.push(async move {
                    let outcome = match res.await {
                        Ok(Some(Either::Left(res))) => Ok(Some(res)),
                        Ok(Some(Either::Right(mut cb))) => {
                            match cb.recv().await {
                                Some(res) => Ok(Some(res)),
                                None => {
                                    tracing::error!(
                                        client_id = %cli_id,
                                        "Node query callback channel closed before response"
                                    );
                                    Err(ClientError::from(ErrorKind::ChannelClosed))
                                }
                            }
                        }
                        Ok(None) => Ok(None),
                        Err(Error::Disconnected) => {
                            tracing::debug!(client_id = %cli_id, "Client disconnected");
                            Err(ClientError::from(ErrorKind::Disconnect))
                        }
                        Err(Error::PeerNotJoined) => {
                            tracing::warn!(
                                client_id = %cli_id,
                                "Operation rejected: peer has not joined network yet - client should retry after join"
                            );
                            Err(ErrorKind::PeerNotJoined.into())
                        }
                        Err(Error::EmptyRing) => {
                            tracing::warn!(
                                client_id = %cli_id,
                                "Operation rejected: no ring connections found - client should retry after connections are established"
                            );
                            Err(ErrorKind::EmptyRing.into())
                        }
                        Err(err) => match typed_delegate_client_error(err) {
                            Ok(typed) => Err(typed),
                            Err(
                                err @ (Error::Executor(_)
                                | Error::Registration(_)
                                | Error::Panic(_)),
                            ) => {
                                // Already logged once at origin (executor, registration,
                                // or panic handler); avoid duplicating ERROR lines here.
                                tracing::debug!(
                                    client_id = %cli_id,
                                    error = %err,
                                    "Operation error (already logged at origin)"
                                );
                                Err(ErrorKind::OperationError { cause: format!("{err}").into() }.into())
                            }
                            Err(err @ Error::ClientPutQueueFull) => {
                                // A client-side overload, not a node fault.
                                tracing::info!(
                                    client_id = %cli_id,
                                    "Refused a streaming PUT: the client has too many queued (#6679)"
                                );
                                Err(ErrorKind::OperationError { cause: format!("{err}").into() }.into())
                            }
                            Err(err) => {
                                tracing::error!(
                                    client_id = %cli_id,
                                    error = %err,
                                    "Operation error"
                                );
                                Err(ErrorKind::OperationError { cause: format!("{err}").into() }.into())
                            }
                        },
                    };
                    (cli_id, outcome, delegate_origin)
                });
            },
            res = client_responses.recv(), if responses_open => {
                if res.is_none() {
                    responses_open = false;
                }
                if let Some((cli_id, request_id, res)) = res {
                    if let Ok(result) = &res {
                        tracing::debug!(
                            client_id = %cli_id,
                            request_id = %request_id,
                            response = %result,
                            "Sending client response"
                        );
                    }
                    if let Err(err) = client_events.send(cli_id, res).await {
                        tracing::debug!(
                            client_id = %cli_id,
                            error = %err,
                            "Client channel closed, response dropped"
                        );
                    }
                }
            },
            res = results.next(), if !results.is_empty() => {
                let Some(f_res) = res else {
                    unreachable!("results.next() should only return None if results is empty, which is guarded against");
                };
                match f_res {
                    (cli_id, Ok(Some(res)), delegate_origin) => {
                        let res = match res {
                            QueryResult::Connections(conns) => {
                                // Connected peers must have known addresses - use type-safe conversion
                                Ok(HostResponse::QueryResponse(QueryResponse::ConnectedPeers {
                                    peers: conns.into_iter().filter_map(|p| {
                                        KnownPeerKeyLocation::try_from(&p).ok().map(|known| {
                                            (p.pub_key.to_string(), known.socket_addr())
                                        })
                                    }).collect() }
                                ))
                            }
                            QueryResult::GetResult { key, state, contract } => {
                                Ok(HostResponse::ContractResponse(ContractResponse::GetResponse {
                                    key,
                                    state,
                                    contract,
                                }))
                            }
                            QueryResult::DelegateResult { response, .. } => {
                                response
                            }
                            QueryResult::NetworkDebug(debug_info) => {
                                // Convert internal types to stdlib types
                                let subscriptions = debug_info.application_subscriptions.into_iter().map(|sub| {
                                    freenet_stdlib::client_api::SubscriptionInfo {
                                        contract_key: sub.instance_id,
                                        client_id: sub.client_id.into(),
                                    }
                                }).collect();

                                // Connected peers must have known addresses - use type-safe conversion
                                let connected_peers = debug_info.connected_peers.into_iter().filter_map(|peer| {
                                    KnownPeerKeyLocation::try_from(&peer).ok().map(|known| {
                                        (peer.to_string(), known.socket_addr())
                                    })
                                }).collect();

                                Ok(HostResponse::QueryResponse(QueryResponse::NetworkDebug(
                                    freenet_stdlib::client_api::NetworkDebugInfo {
                                        subscriptions,
                                        connected_peers,
                                    }
                                )))
                            }
                            QueryResult::NodeDiagnostics(response) => {
                                Ok(HostResponse::QueryResponse(QueryResponse::NodeDiagnostics(response)))
                            }
                            QueryResult::UnsubscribeResult { instance_id, was_subscribed } => {
                                Ok(HostResponse::ContractResponse(
                                    ContractResponse::UnsubscribeResponse {
                                        instance_id,
                                        was_subscribed,
                                    },
                                ))
                            }
                        };
                        if let Ok(result) = &res {
                            tracing::debug!(
                                client_id = %cli_id,
                                response = %result,
                                "Sending client operation response"
                            );
                        }
                        if let Err(err) = client_events
                            .send_with_delegate_origin(cli_id, res, delegate_origin)
                            .await
                        {
                            tracing::debug!(
                                client_id = %cli_id,
                                error = %err,
                                "Client channel closed, operation response dropped"
                            );
                        }
                    }
                    (_, Ok(None), _) => continue,
                    (cli_id, Err(err), delegate_origin) => {
                        // Errors are logged once at their origin/classification
                        // boundary; keep this client-send boundary at DEBUG so
                        // we never duplicate or escalate WARN/ERROR lines.
                        if is_routine_delegate_client_error(&err) {
                            tracing::debug!(
                                client_id = %cli_id,
                                error = %err,
                                "Sending missing-delegate or refused-delegate response to client"
                            );
                        } else {
                            tracing::debug!(
                                client_id = %cli_id,
                                error = %err,
                                "Sending error response to client"
                            );
                        }
                        if let Err(send_err) = client_events
                            .send_with_delegate_origin(cli_id, Err(err), delegate_origin)
                            .await
                        {
                            tracing::debug!(
                                client_id = %cli_id,
                                error = %send_err,
                                "Client channel closed, error response dropped"
                            );
                        }
                    }
                }
            },
        }
    }
}

/// Extract originating `(delegate_key_bytes, is_register)` metadata from a
/// client request so delegate failures flattened to `OperationError` or keyless
/// `DelegateError::ExecutionError` can still arm per-delegate backoff on the
/// matching WebSocket connection lane.
fn delegate_origin_for_request(req: &ClientRequest<'_>) -> Option<([u8; 32], bool)> {
    if let ClientRequest::DelegateOp(delegate_req) = req {
        let is_register = matches!(
            delegate_req,
            freenet_stdlib::client_api::DelegateRequest::RegisterDelegate { .. }
        );
        delegate_req
            .key()
            .bytes()
            .try_into()
            .ok()
            .map(|key: [u8; 32]| (key, is_register))
    } else {
        None
    }
}

/// Maps the contract handler's response to a client-driven `DelegateRequest`
/// into either the values to hand back to the client, or the `Error` to
/// propagate — logging exactly as the inline match this was extracted from
/// did. Split out of `process_open_request`'s `DelegateOp` arm so the fix for
/// #5263 (a genuine delegate execution failure must reach the client as
/// `Err`, not an empty `Ok`) is unit-testable without constructing an
/// `OpManager`.
fn delegate_request_outcome(
    res: Result<ContractHandlerEvent, crate::contract::ContractError>,
    client_id: ClientId,
    request_id: RequestId,
    delegate_key: &DelegateKey,
    msg_type: Option<&str>,
) -> Result<Vec<OutboundDelegateMsg>, Error> {
    match res {
        Ok(ContractHandlerEvent::DelegateResponse(Ok(values))) => {
            if let Some(mt) = msg_type {
                tracing::info!(
                    delegate = %delegate_key,
                    msg_type = %mt,
                    request_id = %request_id,
                    outcome = "executed",
                    "DelegateRequest dispatch"
                );
            }
            Ok(values)
        }
        // Not registered on this node (#5727). Answered with the typed
        // `DelegateError::Missing` — see `typed_delegate_client_error` — and
        // NOT logged at error: migration walks probe predecessor delegates that
        // most nodes never ran, so this is routine traffic, not a node fault.
        // The executor loop already warned ("Delegate not found in store").
        Ok(ContractHandlerEvent::DelegateResponse(Err(exec_err)))
            if exec_err.is_missing_delegate() =>
        {
            tracing::debug!(
                client_id = %client_id,
                request_id = %request_id,
                delegate = %delegate_key,
                outcome = "missing",
                "DelegateRequest for a delegate not registered on this node"
            );
            Err(Error::Executor(exec_err))
        }
        // Refused: the request's params do not derive the delegate key. Caused
        // by the request, and already logged once at warn by the executor.
        Ok(ContractHandlerEvent::DelegateResponse(Err(exec_err)))
            if exec_err.is_params_mismatch() =>
        {
            tracing::debug!(
                client_id = %client_id,
                request_id = %request_id,
                delegate = %delegate_key,
                outcome = "params_mismatch",
                "DelegateRequest refused: parameters do not match the delegate key"
            );
            Err(Error::Executor(exec_err))
        }
        // Refused: an UnregisterDelegate from a connection that is not local,
        // or from a hosted node's client without a user token. Caused by the
        // request, and already logged once at debug by the executor.
        Ok(ContractHandlerEvent::DelegateResponse(Err(exec_err)))
            if exec_err.is_unregister_not_local() || exec_err.is_unregister_hosted() =>
        {
            tracing::debug!(
                client_id = %client_id,
                request_id = %request_id,
                delegate = %delegate_key,
                outcome = "unregister_refused",
                error = %exec_err,
                "DelegateRequest refused: UnregisterDelegate not allowed for this client"
            );
            Err(Error::Executor(exec_err))
        }
        // Refused: a delegate run with no user on a hosted node. No client can
        // send one (a hosted node refuses a connection with no user token), so
        // this means a node path did not supply the run's user; the executor
        // already logged it (at warn the first time, then at debug).
        Ok(ContractHandlerEvent::DelegateResponse(Err(exec_err)))
            if exec_err.is_hosted_run_without_user() =>
        {
            tracing::debug!(
                client_id = %client_id,
                request_id = %request_id,
                delegate = %delegate_key,
                outcome = "hosted_run_without_user",
                "DelegateRequest refused: a hosted node runs a delegate only on behalf of a user"
            );
            Err(Error::Executor(exec_err))
        }
        // Genuine delegate execution failure (#5263). The executor already logged
        // the failure once at its origin (WARN for client deser/refusals, ERROR
        // for host/guest failures), so log at DEBUG here to avoid duplicate ERRORs.
        Ok(ContractHandlerEvent::DelegateResponse(Err(exec_err))) => {
            tracing::debug!(
                client_id = %client_id,
                request_id = %request_id,
                delegate = %delegate_key,
                error = %exec_err,
                phase = "error",
                "Delegate execution failed"
            );
            Err(Error::Executor(exec_err))
        }
        Err(err) => {
            tracing::error!(
                client_id = %client_id,
                request_id = %request_id,
                delegate = %delegate_key,
                error = %err,
                phase = "error",
                "Delegate operation failed (contract error)"
            );
            Err(Error::Contract(err))
        }
        Ok(_) => {
            tracing::error!(
                client_id = %client_id,
                request_id = %request_id,
                delegate = %delegate_key,
                phase = "error",
                "Delegate operation failed (unexpected state)"
            );
            Err(Error::Op(OpError::UnexpectedOpState))
        }
    }
}

/// Keeps a missing-delegate failure (#5727), and the refusal of a request
/// whose params do not derive the delegate key or of a non-local
/// `UnregisterDelegate`, TYPED on their way to the client.
///
/// Returns the client error `freenet local` sends for the same request —
/// `RequestError::DelegateError(DelegateError::Missing(key))`, or
/// `RequestError::DelegateError(DelegateError::ExecutionError(..))` for a
/// refusal — when `err` is one of those failures, and hands every other error
/// back unchanged for the generic `OperationError { cause }` flattening. A
/// refusal is identified by `ExecutorError::is_delegate_refusal`, a typed flag,
/// never by its text.
///
/// Without this the missing-delegate answer would reach a network-mode client
/// only as a string, so it still could not tell "this delegate is not
/// registered here" from "this node failed", which is the distinction a
/// migration walk over predecessor delegates needs. Deliberately narrow: other
/// executor request errors keep their current shape.
#[allow(clippy::wildcard_enum_match_arm)] // see the wildcard arm below
fn typed_delegate_client_error(err: Error) -> Result<ClientError, Error> {
    match err {
        Error::Executor(exec_err)
            if exec_err.is_missing_delegate()
                || (exec_err.is_request() && exec_err.is_delegate_refusal()) =>
        {
            Ok(ErrorKind::RequestError(exec_err.unwrap_request()).into())
        }
        // The wildcard IS the contract here: every other error, including any
        // variant added later, passes through untouched to the existing
        // flattening. Listing today's variants would make a new one a compile
        // error in a function that has no opinion about it.
        other => Err(other),
    }
}

/// True for the typed client errors `typed_delegate_client_error` produces
/// (a missing delegate (#5727) or a refusal), so the send path can label them
/// distinctly at DEBUG; both were already logged once upstream.
///
/// The refusal is matched by variant AND message here because the flag that
/// identified it does not survive into a `ClientError`. That affects only the
/// log level: on this path an `ExecutionError` is produced only by
/// `typed_delegate_client_error`, which decided on the typed flag; every other
/// executor error reaches the client as `OperationError`.
#[allow(clippy::wildcard_enum_match_arm)] // every other kind is not routine
fn is_routine_delegate_client_error(err: &ClientError) -> bool {
    use freenet_stdlib::client_api::{DelegateError, RequestError};
    match err.kind() {
        ErrorKind::RequestError(RequestError::DelegateError(DelegateError::Missing(_))) => true,
        ErrorKind::RequestError(RequestError::DelegateError(DelegateError::ExecutionError(
            msg,
        ))) => {
            msg.starts_with(crate::wasm_runtime::DELEGATE_PARAMS_MISMATCH)
                || msg.starts_with(crate::wasm_runtime::DELEGATE_UNREGISTER_NOT_LOCAL)
                || msg.starts_with(crate::wasm_runtime::DELEGATE_UNREGISTER_HOSTED)
                || msg.starts_with(crate::wasm_runtime::DELEGATE_HOSTED_RUN_WITHOUT_USER)
        }
        _ => false,
    }
}

/// Take one of `client_id`'s streaming-PUT permits (#6679) when this PUT's
/// payload is large enough to be sent as a stream; `None` for a PUT that is
/// not. Waits while the client has its maximum in flight.
async fn acquire_streaming_put_permit(
    op_manager: &OpManager,
    client_id: ClientId,
    state: &WrappedState,
    contract: &ContractContainer,
) -> Result<Option<client_put_admission::ClientPutPermit>, Error> {
    let payload = put::op_ctx_task::client_put_payload_size(state, contract);
    if !crate::operations::should_use_streaming(op_manager.streaming_threshold, payload) {
        return Ok(None);
    }
    let permit = match op_manager
        .client_put_admission
        .acquire(client_id, *contract.key().id())
        .await
    {
        Ok(permit) => permit,
        Err(client_put_admission::PutAdmissionError::QueueFull) => {
            return Err(Error::ClientPutQueueFull);
        }
        Err(client_put_admission::PutAdmissionError::ClientGone) => {
            return Err(Error::Disconnected);
        }
    };
    // A permit granted after the client's `Disconnect` was swept came from a
    // fresh entry the sweep never saw (the sweep records the disconnect before
    // it removes the entry); the client is gone either way.
    if op_manager.ring.is_client_disconnected(client_id) {
        return Err(Error::Disconnected);
    }
    Ok(Some(permit))
}

#[inline]
async fn process_open_request(
    mut request: OpenRequest<'static>,
    op_manager: Arc<OpManager>,
    request_router: Option<Arc<crate::node::RequestRouter>>,
) -> BoxFuture<'static, Result<Option<Either<QueryResult, mpsc::Receiver<QueryResult>>>, Error>> {
    let (callback_tx, callback_rx) = if matches!(
        &*request.request,
        ClientRequest::NodeQueries(_) | ClientRequest::ContractOp(ContractRequest::Get { .. })
    ) {
        let (tx, rx) = mpsc::channel(1);
        (Some(tx), Some(rx))
    } else {
        (None, None)
    };

    // TODO: wait until we have a peer_id to attempt (should be connected)
    // this will indirectly start actions on the local contract executor
    let fut = async move {
        let client_id = request.client_id;
        let request_id = request.request_id;
        let subscriber_user = request.user_context.as_ref().map(|u| *u.user_id());

        let subscription_listener: Option<mpsc::Sender<HostNotification>> =
            request.notification_channel.take();

        match *request.request {
            ClientRequest::ContractOp(ops) => {
                match ops {
                    ContractRequest::Put {
                        state,
                        contract,
                        related_contracts,
                        subscribe,
                        blocking_subscribe,
                    } => {
                        let peer_id = ensure_peer_ready(&op_manager)?;

                        tracing::debug!(
                            client_id = %client_id,
                            request_id = %request_id,
                            peer = %peer_id,
                            phase = "request",
                            "Received PUT request from client"
                        );

                        let contract_key = contract.key();

                        // Driver handles both local-only and network
                        // PUTs: calls put_contract locally, finds
                        // peers, sends the request. Each task owns
                        // its own operation lifecycle.
                        let client_tx = crate::message::Transaction::new::<put::PutMsg>();

                        // Debug-compiled contracts are rejected below (#2257),
                        // so they never get a subscription.
                        let rejected_debug_wasm = contains_debug_sections(contract.data());
                        // Oversized parameters for a contract this node does
                        // not host are rejected below too, before routing.
                        let rejected_params =
                            put::reject_new_contract_container(&op_manager, &contract);

                        // Bound this client's concurrent streaming PUTs
                        // (#6679). Waits here, off the client event loop
                        // (this future runs in its `FuturesUnordered`), and
                        // before any registration, so a refused or abandoned
                        // PUT leaves nothing behind. A debug build is rejected
                        // below without touching the network, and so is a PUT
                        // with oversized parameters: neither waits for a permit.
                        let client_put_permit = if rejected_debug_wasm || rejected_params.is_some()
                        {
                            None
                        } else {
                            acquire_streaming_put_permit(&op_manager, client_id, &state, &contract)
                                .await?
                        };

                        // Register the subscription listener BEFORE the
                        // transaction. A refused listener (subscription cap)
                        // returns early, and a transaction registered by then
                        // is never published a result, so the session actor
                        // would keep it forever (ANT-2026-DN7GTB1F).
                        let mut subscribe = subscribe;
                        let mut subscribe_attempt = None;
                        if subscribe && !rejected_debug_wasm && rejected_params.is_none() {
                            if let Some(sl) = subscription_listener {
                                // A client that is already gone gets the PUT
                                // but no subscription.
                                subscribe_attempt = register_subscription_listener(
                                    &op_manager,
                                    *contract_key.id(),
                                    client_id,
                                    sl,
                                    subscriber_user,
                                    "PUT",
                                )
                                .await?;
                                subscribe = subscribe_attempt.is_some();
                            } else {
                                tracing::warn!(
                                    client_id = %client_id,
                                    contract = %contract_key,
                                    "PUT with subscribe=true but no subscription_listener"
                                );
                            }
                        }

                        op_manager
                            .ch_outbound
                            .waiting_for_transaction_result(client_tx, client_id, request_id)
                            .await
                            .inspect_err(|err| {
                                tracing::error!(
                                    client_id = %client_id,
                                    request_id = %request_id,
                                    tx = %client_tx,
                                    error = %err,
                                    "Error waiting for transaction result"
                                )
                            })?;

                        // Reject debug-compiled contracts BEFORE routing
                        // (#2257). Debug WASM carries DWARF `.debug_*`
                        // custom sections and is typically 10-100x larger
                        // than release builds, which can blow past
                        // WebSocket message-size limits and surface as a
                        // confusing "Message too long" transport error.
                        // Failing here gives the client an actionable
                        // "recompile with --release" message instead.
                        if rejected_debug_wasm {
                            // Re-scan only on the (rare) rejection path to
                            // name the offending sections in the error.
                            let detected = debug_sections(contract.data());
                            let err = OpError::ContractError(
                                crate::contract::ContractError::DebugWasmRejected {
                                    sections: detected.join(", "),
                                },
                            );
                            report_op_init_error(
                                &op_manager,
                                client_tx,
                                &contract_key,
                                "PUT",
                                &err,
                                client_id,
                                request_id,
                            )
                            .await;
                            return Ok(None);
                        }

                        if let Some(too_large) = rejected_params {
                            let err = OpError::ContractError(
                                crate::contract::ContractError::ParametersTooLarge(too_large),
                            );
                            report_op_init_error(
                                &op_manager,
                                client_tx,
                                &contract_key,
                                "PUT",
                                &err,
                                client_id,
                                request_id,
                            )
                            .await;
                            return Ok(None);
                        }

                        #[cfg(test)]
                        STARTED_WITH_SUBSCRIBE
                            .lock()
                            .unwrap()
                            .push((client_id, subscribe));
                        if let Err(err) = put::op_ctx_task::start_client_put(
                            op_manager.clone(),
                            client_tx,
                            contract,
                            related_contracts,
                            state,
                            op_manager.ring.max_hops_to_live,
                            subscribe,
                            blocking_subscribe,
                            subscribe_attempt,
                            client_put_permit,
                        )
                        .await
                        {
                            report_op_init_error(
                                &op_manager,
                                client_tx,
                                &contract_key,
                                "PUT",
                                &err,
                                client_id,
                                request_id,
                            )
                            .await;
                        }
                    }
                    ContractRequest::Update { key, data } => {
                        // Do not overtake this client's queued PUT of the
                        // same contract (#6679).
                        op_manager
                            .client_put_admission
                            .wait_for_queued_put(client_id, *key.id())
                            .await;
                        let peer_id = ensure_peer_ready(&op_manager)?;

                        tracing::debug!(
                            client_id = %client_id,
                            request_id = %request_id,
                            peer = %peer_id,
                            contract = %key,
                            phase = "request",
                            "Received UPDATE request from client"
                        );

                        let related_contracts = RelatedContracts::default();

                        tracing::debug!(
                            client_id = %client_id,
                            request_id = %request_id,
                            peer = %peer_id,
                            contract = %key,
                            data = ?crate::util::bounded_debug::UpdateDataSummary(&data),
                            phase = "starting",
                            "Starting UPDATE operation - passing delta to network layer"
                        );

                        // Convert UpdateData to 'static lifetime for storage in operation state.
                        // This is safe because we're cloning the underlying bytes.
                        let update_data: UpdateData<'static> = match data {
                            UpdateData::State(s) => UpdateData::State(State::from(s.into_bytes())),
                            UpdateData::Delta(d) => {
                                UpdateData::Delta(StateDelta::from(d.into_bytes()))
                            }
                            UpdateData::StateAndDelta { state, delta } => {
                                UpdateData::StateAndDelta {
                                    state: State::from(state.into_bytes()),
                                    delta: StateDelta::from(delta.into_bytes()),
                                }
                            }
                            UpdateData::RelatedState { related_to, state } => {
                                UpdateData::RelatedState {
                                    related_to,
                                    state: State::from(state.into_bytes()),
                                }
                            }
                            UpdateData::RelatedDelta { related_to, delta } => {
                                UpdateData::RelatedDelta {
                                    related_to,
                                    delta: StateDelta::from(delta.into_bytes()),
                                }
                            }
                            UpdateData::RelatedStateAndDelta {
                                related_to,
                                state,
                                delta,
                            } => UpdateData::RelatedStateAndDelta {
                                related_to,
                                state: State::from(state.into_bytes()),
                                delta: StateDelta::from(delta.into_bytes()),
                            },
                            // `UpdateData` is `#[non_exhaustive]` since
                            // stdlib 0.6.0. Future variants reach this
                            // arm because the compiler requires it; until
                            // they are explicitly handled (each variant
                            // has its own owned-bytes conversion), reject
                            // them here rather than silently dropping the
                            // payload further down the operation pipeline.
                            other => {
                                tracing::error!(
                                    client_id = %client_id,
                                    request_id = %request_id,
                                    contract = %key,
                                    variant = ?std::mem::discriminant(&other),
                                    "Rejecting UPDATE: unknown UpdateData variant — \
                                     freenet-core was built against an older stdlib than \
                                     the client expected; rebuild the host to handle this variant"
                                );
                                return Err(Error::Node(
                                    "UPDATE rejected: unknown UpdateData variant from client; \
                                     rebuild freenet-core against the stdlib version emitting \
                                     this variant"
                                        .to_string(),
                                ));
                            }
                        };

                        tracing::debug!(
                            client_id = %client_id,
                            request_id = %request_id,
                            peer = %peer_id,
                            contract = %key,
                            phase = "sending",
                            "Sending UPDATE operation to network layer"
                        );

                        if let Some(router) = &request_router {
                            tracing::debug!(
                                client_id = %client_id,
                                request_id = %request_id,
                                peer = %peer_id,
                                contract = %key,
                                phase = "routing",
                                "Routing UPDATE request through deduplication layer"
                            );

                            // Only UPDATE is joined. A joined client can register
                            // after the result arrived, and the session actor does
                            // not keep GET results for that (`session_actor`).
                            let request = crate::node::DeduplicatedRequest::Update {
                                key,
                                update_data: update_data.clone(),
                                related_contracts: related_contracts.clone(),
                                client_id,
                                request_id,
                            };

                            let (transaction_id, should_start_operation) =
                                router.route_request(request).await.map_err(|e| {
                                    Error::Node(format!("Request routing failed: {}", e))
                                })?;

                            // Guard the new dedup entry until start_client_update
                            // takes ownership (or report_op_init_error cleans it up).
                            // If waiting_for_transaction_result fails with `?` or this
                            // future is cancelled, Drop removes the orphaned entry.
                            let mut route_guard = PendingRouteGuard::new(
                                &op_manager,
                                transaction_id,
                                should_start_operation,
                            );

                            // Always register this client for the result
                            op_manager
                                .ch_outbound
                                .waiting_for_transaction_result(
                                    transaction_id,
                                    client_id,
                                    request_id,
                                )
                                .await
                                .inspect_err(|err| {
                                    tracing::error!(
                                        "Error waiting for transaction result: {}",
                                        err
                                    );
                                })?;

                            // Only start new network operation if this is a new operation
                            if should_start_operation {
                                tracing::debug!(
                                    client_id = %client_id,
                                    request_id = %request_id,
                                    tx = %transaction_id,
                                    peer = %peer_id,
                                    contract = %key,
                                    phase = "new_operation",
                                    "Starting new UPDATE network operation"
                                );

                                tracing::debug!(
                                    request_id = %request_id,
                                    transaction_id = %transaction_id,
                                    operation = "update",
                                    "Request-Transaction correlation"
                                );

                                match update::op_ctx_task::start_client_update(
                                    op_manager.clone(),
                                    transaction_id,
                                    key,
                                    update_data.clone(),
                                    related_contracts,
                                )
                                .await
                                {
                                    Ok(_) => {
                                        // The spawned driver now owns calling
                                        // `op_manager.completed(transaction_id)`.
                                        route_guard.disarm();
                                    }
                                    Err(err) => {
                                        // `report_op_init_error` calls
                                        // `op_manager.completed(transaction_id)`
                                        // before publishing the error. Disarm
                                        // after it completes so a future
                                        // suspension point inside it still has
                                        // guard protection (`completed` is
                                        // idempotent).
                                        report_op_init_error(
                                            &op_manager,
                                            transaction_id,
                                            &key,
                                            "UPDATE",
                                            &err,
                                            client_id,
                                            request_id,
                                        )
                                        .await;
                                        route_guard.disarm();
                                    }
                                }
                            } else {
                                tracing::debug!(
                                    client_id = %client_id,
                                    request_id = %request_id,
                                    tx = %transaction_id,
                                    peer = %peer_id,
                                    contract = %key,
                                    phase = "reuse",
                                    "Reusing existing UPDATE operation - client registered for result"
                                );
                            }
                        } else {
                            tracing::debug!(
                                client_id = %client_id,
                                request_id = %request_id,
                                peer = %peer_id,
                                contract = %key,
                                phase = "legacy",
                                "Starting direct UPDATE operation (legacy mode)"
                            );

                            // Legacy mode: direct operation without deduplication
                            let op_id = crate::message::Transaction::new::<update::UpdateMsg>();

                            tracing::debug!(
                                request_id = %request_id,
                                transaction_id = %op_id,
                                operation = "update",
                                "Request-Transaction correlation"
                            );

                            op_manager
                                .ch_outbound
                                .waiting_for_transaction_result(op_id, client_id, request_id)
                                .await
                                .inspect_err(|err| {
                                    tracing::error!(
                                        "Error waiting for transaction result: {}",
                                        err
                                    );
                                })?;

                            if let Err(err) = update::op_ctx_task::start_client_update(
                                op_manager.clone(),
                                op_id,
                                key,
                                update_data,
                                related_contracts,
                            )
                            .await
                            {
                                report_op_init_error(
                                    &op_manager,
                                    op_id,
                                    &key,
                                    "UPDATE",
                                    &err,
                                    client_id,
                                    request_id,
                                )
                                .await;
                            }
                        }
                    }
                    ContractRequest::Get {
                        key,
                        return_contract_code,
                        subscribe,
                        blocking_subscribe,
                    } => {
                        // Do not overtake this client's queued PUT of the
                        // same contract (#6679).
                        op_manager
                            .client_put_admission
                            .wait_for_queued_put(client_id, key)
                            .await;
                        // Try local cache before requiring ring join for non-subscribe GETs
                        // and non-blocking HTTP gateway GETs (no subscription_listener).
                        let peer_id = match ensure_peer_ready(&op_manager) {
                            Ok(id) => id,
                            Err(err)
                                if !subscribe
                                    || (!blocking_subscribe && subscription_listener.is_none()) =>
                            {
                                // Not joined yet — check if we can serve from local cache
                                let local_result = op_manager
                                    .notify_contract_handler_prioritized(
                                        ContractHandlerEvent::GetQuery {
                                            instance_id: key,
                                            return_contract_code,
                                        },
                                        crate::contract::Priority::ClientLocal,
                                    )
                                    .await;
                                if let Ok(ContractHandlerEvent::GetResponse {
                                    key: Some(full_key),
                                    response:
                                        Ok(StoreResponse {
                                            state: Some(state),
                                            contract,
                                        }),
                                }) = local_result
                                {
                                    if !return_contract_code || contract.is_some() {
                                        tracing::info!(
                                            client_id = %client_id,
                                            contract = %full_key,
                                            phase = "local_cache_pre_join",
                                            "Serving locally cached contract state before network join"
                                        );
                                        // Local-cache hit bypasses start_client_get, so
                                        // emit the client-terminal event here (attempts=0
                                        // marks a local hit) to keep the findability
                                        // metric covering ALL client GET successes.
                                        get::op_ctx_task::emit_local_get_terminal_event(
                                            &op_manager,
                                            key,
                                            full_key,
                                        )
                                        .await;
                                        op_manager.ring.record_get_served_locally();
                                        return Ok(Some(Either::Left(QueryResult::GetResult {
                                            key: full_key,
                                            state,
                                            contract,
                                        })));
                                    }
                                }
                                // No local cache — propagate the original error
                                return Err(err);
                            }
                            Err(err) => return Err(err),
                        };

                        // Query local store first. We use the result in two cases:
                        // 1. Error handling: if local storage has issues, fail fast
                        // 2. No connections: if isolated (no peers), return local cache immediately
                        //
                        // For connected nodes, we use smart cache routing: return local cache
                        // if subscribed (cache is fresh), otherwise fetch from network.
                        // See PR #2388 for why always-local-first was problematic.
                        let (full_key, state, contract) = match op_manager
                            .notify_contract_handler_prioritized(
                                ContractHandlerEvent::GetQuery {
                                    instance_id: key,
                                    return_contract_code,
                                },
                                crate::contract::Priority::ClientLocal,
                            )
                            .await
                        {
                            Ok(ContractHandlerEvent::GetResponse {
                                key: Some(full_key),
                                response: Ok(StoreResponse { state, contract }),
                            }) => (Some(full_key), state, contract),
                            Ok(ContractHandlerEvent::GetResponse {
                                key: None,
                                response:
                                    Ok(StoreResponse {
                                        state: None,
                                        contract: None,
                                    }),
                            }) => (None, None, None), // Contract not found locally
                            Ok(ContractHandlerEvent::GetResponse {
                                response: Err(err), ..
                            }) => {
                                tracing::error!(
                                    client_id = %client_id,
                                    request_id = %request_id,
                                    %key,
                                    error = %err,
                                    phase = "error",
                                    "GET query failed (executor error)"
                                );
                                return Err(Error::Executor(err));
                            }
                            Err(err) => {
                                tracing::error!(
                                    client_id = %client_id,
                                    request_id = %request_id,
                                    %key,
                                    error = %err,
                                    phase = "error",
                                    "GET query failed (contract error)"
                                );
                                return Err(Error::Contract(err));
                            }
                            Ok(_) => {
                                tracing::error!(
                                    client_id = %client_id,
                                    request_id = %request_id,
                                    %key,
                                    phase = "error",
                                    "GET query failed (unexpected state)"
                                );
                                return Err(Error::Op(OpError::UnexpectedOpState));
                            }
                        };

                        // Determine whether to route through network or return local cache.
                        //
                        // If we're actively receiving updates (is_receiving_updates), our
                        // local cache is fresh and we can return it directly. Otherwise,
                        // fetch from network to avoid serving stale state.
                        // See PR #2388 (original fix) and #3340 (LRU staleness fix).
                        let connection_count = op_manager.ring.open_connections();
                        let has_local_state = full_key.is_some() && state.is_some();
                        let local_satisfies_request =
                            has_local_state && (!return_contract_code || contract.is_some());

                        // Only return local cache if we're actively receiving updates
                        // (network subscription or client subscriptions). The hosting
                        // LRU cache alone is insufficient — contracts can outlive their
                        // subscriptions, leaving stale state (see #3340).
                        let is_subscribed = full_key
                            .as_ref()
                            .map(|k| op_manager.ring.is_receiving_updates(k))
                            .unwrap_or(false);

                        // serve-DURING (#4642 R3 piece C): serve immediately when
                        // this node HAS LOCAL INTEREST in the contract (i.e. it is
                        // a fresh in-mesh host). `has_local_interest` is true for a
                        // demandless every-hop copy (registers `hosting = true`,
                        // joins anti-entropy, #4744 piece B), a locally-subscribed
                        // copy, or one with a downstream subscriber. This is the
                        // predicate the TERMINUS serve gate uses
                        // (`check_local_with_interest_gate`), replacing the old
                        // `has_local_client_access` gate that forced a demandless
                        // hosted copy to route a whole GET through the network.
                        // Only here, a contract that a delegate has PUT and that
                        // is still being published counts as well (#6409).
                        let has_local_interest = full_key
                            .as_ref()
                            .map(|k| op_manager.has_local_interest_or_pending_put(k))
                            .unwrap_or(false);

                        // Return local cache if we have valid state AND any of:
                        // 1. No connections (isolated node)
                        // 2. Actively subscribed (cache kept fresh via updates)
                        // 3. We hold a fresh in-mesh copy (serve-DURING)
                        if should_serve_local_copy(
                            local_satisfies_request,
                            connection_count,
                            is_subscribed,
                            has_local_interest,
                        ) {
                            let full_key = full_key.unwrap();
                            let state = state.unwrap();

                            // Mark local client access and touch hosting ONLY on
                            // actual local serve (#6636): calling this before
                            // `should_serve_local_copy` double-counted `read_count`
                            // when a local miss fell through to `start_client_get`.
                            op_manager.ring.mark_local_client_access(&full_key);
                            if op_manager.ring.is_hosting_contract(&full_key) {
                                op_manager.ring.touch_hosting(&full_key);
                            }

                            tracing::info!(
                                client_id = %client_id,
                                request_id = %request_id,
                                peer = %peer_id,
                                contract = %full_key,
                                is_subscribed,
                                has_local_interest,
                                connection_count,
                                phase = "local_cache",
                                "Returning locally cached contract state"
                            );

                            // #4642 A3 hit-rate instrumentation: this client GET
                            // was answered from local hosted state (a hit).
                            op_manager.ring.record_get_served_locally();

                            // Handle subscription for locally found contracts
                            if subscribe {
                                let registered = if let Some(subscription_listener) =
                                    subscription_listener
                                {
                                    let Some(attempt) = register_subscription_listener(
                                        &op_manager,
                                        *full_key.id(),
                                        client_id,
                                        subscription_listener,
                                        subscriber_user,
                                        "local GET",
                                    )
                                    .await?
                                    else {
                                        // The client is gone: nobody to answer,
                                        // and no subscription to establish.
                                        return Ok(None);
                                    };
                                    // The state is in hand, so this GET succeeds.
                                    attempt.settle(true).await;
                                    true
                                } else {
                                    // Expected for HTTP web endpoint which sets subscribe=true
                                    // but has no notification channel. The subscription is
                                    // handled at the node level, not the client level: no
                                    // client is registered, so it takes no client interest
                                    // refcount (#6685).
                                    tracing::debug!(
                                        client_id = %client_id,
                                        contract = %full_key,
                                        "GET with subscribe=true but no subscription_listener (expected for HTTP clients)"
                                    );
                                    false
                                };

                                // serve-DURING (#4642 R3 piece C): a subscribe=true GET
                                // served from a LOCAL copy did NOT route through the
                                // network, which is where the subscribe normally rides
                                // (`maybe_subscribe_child`, the sole GET subscribe
                                // path). If we were not already receiving updates (a
                                // demandless every-hop copy), establish the upstream
                                // subscription so the client gets ongoing updates. The
                                // state itself was already served from the LOCAL copy
                                // above (serve-DURING) regardless of the flag — only the
                                // subscribe-registration wait differs here.
                                //
                                // `blocking_subscribe` is the client's real wire-API flag
                                // and is LOAD-BEARING (#4524): when `true`, the served read
                                // is held until the upstream subscription is registered, so
                                // the client cannot see the `GetResponse` before its
                                // downstream-subscriber chain exists (else an UPDATE sent
                                // immediately after the response would race registration and
                                // be missed — the exact bug #4524 fixed). Hardcoding `false`
                                // here would silently downgrade an explicit
                                // `blocking_subscribe=true` GET to fire-and-forget the moment
                                // serve-DURING fires — a regression vs the network path,
                                // which passes the real flag. When `false`, the subscribe is
                                // spawned in the background and the served read returns
                                // immediately.
                                //
                                // A subscribe=FALSE read establishes NOTHING: no durable
                                // demand is created, the demandless copy stays fresh via
                                // anti-entropy and is NEVER re-rooted (re-root is
                                // connection-drop-driven — P0 / #4642 piece F — and its
                                // interest gate refuses a demandless copy), so a burst of
                                // serve-DURING reads fans out ZERO re-links. This kick
                                // fires only on an EXPLICIT client subscribe — the
                                // client-subscribe origination path has no per-contract
                                // dedup, so re-link volume is bounded by explicit client
                                // subscribes plus the `!is_subscribed` gate (which skips a
                                // redundant subscribe when an upstream already exists), not
                                // by internal dedup. It therefore cannot become a read storm.
                                if !is_subscribed {
                                    get::op_ctx_task::maybe_subscribe_child(
                                        &op_manager,
                                        crate::message::Transaction::new::<get::GetMsg>(),
                                        full_key,
                                        true,               // subscribe
                                        blocking_subscribe, // honor the client's #4524 flag
                                    )
                                    .await;
                                } else if registered {
                                    // No op runs to complete, so take the
                                    // clients' interest here; a no-op if a
                                    // client already holds it (#6685).
                                    crate::operations::subscribe::take_subscribe_interest(
                                        &op_manager,
                                        full_key,
                                        crate::operations::subscribe::InterestOwner::Clients,
                                        false,
                                    )
                                    .await;
                                }
                            }

                            // Local-cache hit (serve-DURING / subscribed) bypasses
                            // start_client_get, so emit the client-terminal event
                            // here (attempts=0 marks a local hit) to keep the
                            // findability metric covering ALL client GET successes.
                            get::op_ctx_task::emit_local_get_terminal_event(
                                &op_manager,
                                key,
                                full_key,
                            )
                            .await;
                            return Ok(Some(Either::Left(QueryResult::GetResult {
                                key: full_key,
                                state,
                                contract,
                            })));
                        }

                        // #4642 A3 hit-rate instrumentation: this client GET could
                        // not be answered locally and is routed to the network
                        // (a forward/miss).
                        op_manager.ring.record_get_forwarded();

                        // Driver owns its routing state in task
                        // locals and calls notify_contract_handler
                        // locally as needed.
                        tracing::debug!(
                            client_id = %client_id,
                            request_id = %request_id,
                            peer = %peer_id,
                            contract = %key,
                            has_local = has_local_state,
                            is_subscribed,
                            connection_count,
                            phase = "network_routing",
                            "Routing GET request through network"
                        );

                        let client_tx = crate::message::Transaction::new::<get::GetMsg>();

                        // Listener first, transaction second: see the PUT arm
                        // (ANT-2026-DN7GTB1F).
                        let mut subscribe = subscribe;
                        let mut subscribe_attempt = None;
                        if subscribe {
                            if let Some(sl) = subscription_listener {
                                subscribe_attempt = register_subscription_listener(
                                    &op_manager,
                                    key,
                                    client_id,
                                    sl,
                                    subscriber_user,
                                    "GET",
                                )
                                .await?;
                                subscribe = subscribe_attempt.is_some();
                            } else {
                                tracing::debug!(
                                    client_id = %client_id,
                                    contract = %key,
                                    "GET with subscribe=true but no subscription_listener (expected for HTTP clients)"
                                );
                            }
                        }

                        op_manager
                            .ch_outbound
                            .waiting_for_transaction_result(client_tx, client_id, request_id)
                            .await
                            .inspect_err(|err| {
                                tracing::error!(
                                    client_id = %client_id,
                                    request_id = %request_id,
                                    tx = %client_tx,
                                    error = %err,
                                    "Error waiting for transaction result"
                                )
                            })?;

                        // `report_op_init_error` takes a &ContractKey, so we
                        // synthesize one from the instance_id for the error
                        // path (the full key isn't known until a Response).
                        let key_for_err = full_key.unwrap_or_else(|| {
                            ContractKey::from_id_and_code(
                                key,
                                freenet_stdlib::prelude::CodeHash::new([0u8; 32]),
                            )
                        });
                        #[cfg(test)]
                        STARTED_WITH_SUBSCRIBE
                            .lock()
                            .unwrap()
                            .push((client_id, subscribe));
                        if let Err(err) = get::op_ctx_task::start_client_get(
                            op_manager.clone(),
                            client_tx,
                            client_id,
                            key,
                            return_contract_code,
                            subscribe,
                            blocking_subscribe,
                            subscribe_attempt,
                        )
                        .await
                        {
                            report_op_init_error(
                                &op_manager,
                                client_tx,
                                &key_for_err,
                                "GET",
                                &err,
                                client_id,
                                request_id,
                            )
                            .await;
                        }
                    }
                    ContractRequest::Subscribe { key, summary } => {
                        // Do not overtake this client's queued PUT of the
                        // same contract (#6679).
                        op_manager
                            .client_put_admission
                            .wait_for_queued_put(client_id, key)
                            .await;
                        let peer_id = ensure_peer_ready(&op_manager)?;

                        tracing::debug!(
                            client_id = %client_id,
                            request_id = %request_id,
                            peer = %peer_id,
                            contract = %key,
                            phase = "request",
                            "Received SUBSCRIBE request from client"
                        );

                        // Reject Subscribe if the contract WASM isn't cached locally.
                        // Without WASM, the node can't validate or apply updates,
                        // leading to a "subscribed but can't update" state.
                        // Clients must PUT or GET first (any GET will cache WASM
                        // internally regardless of return_contract_code, see #3757).
                        //
                        // Note: This only guards explicit ContractRequest::Subscribe.
                        // GET+subscribe=true and PUT+subscribe=true bypass this check
                        // because those operations inherently fetch/provide the WASM.
                        match op_manager
                            .notify_contract_handler_prioritized(
                                crate::contract::ContractHandlerEvent::GetQuery {
                                    instance_id: key,
                                    return_contract_code: true,
                                },
                                crate::contract::Priority::ClientLocal,
                            )
                            .await
                        {
                            Ok(crate::contract::ContractHandlerEvent::GetResponse {
                                response:
                                    Ok(crate::contract::StoreResponse {
                                        state: Some(_),
                                        contract: Some(_),
                                    }),
                                ..
                            }) => {
                                // Contract WASM and state are cached locally, proceed
                            }
                            Ok(crate::contract::ContractHandlerEvent::GetResponse { .. }) => {
                                tracing::warn!(
                                    client_id = %client_id,
                                    request_id = %request_id,
                                    contract = %key,
                                    "Rejecting SUBSCRIBE: contract WASM not cached locally. \
                                     PUT the contract or GET the contract first."
                                );
                                return Err(Error::Node(format!(
                                    "Cannot subscribe to contract {key}: contract WASM/parameters \
                                     not cached locally. PUT the contract or GET the contract \
                                     before subscribing."
                                )));
                            }
                            Err(err) => {
                                tracing::error!(
                                    client_id = %client_id,
                                    request_id = %request_id,
                                    contract = %key,
                                    error = %err,
                                    "Contract handler error while checking WASM for SUBSCRIBE"
                                );
                                return Err(Error::Node(format!(
                                    "Cannot subscribe to contract {key}: \
                                     failed to query contract store: {err}"
                                )));
                            }
                            Ok(unexpected) => {
                                tracing::error!(
                                    client_id = %client_id,
                                    request_id = %request_id,
                                    contract = %key,
                                    "Unexpected contract handler response for SUBSCRIBE WASM check: {unexpected}"
                                );
                                return Err(Error::Node(format!(
                                    "Cannot subscribe to contract {key}: \
                                     unexpected contract handler response"
                                )));
                            }
                        }

                        let Some(subscriber_listener) = subscription_listener else {
                            tracing::error!(
                                client_id = %client_id,
                                request_id = %request_id,
                                contract = %key,
                                "No subscriber listener for SUBSCRIBE request"
                            );
                            return Ok(None);
                        };

                        // Held until the end of this arm, past the ring
                        // registration below.
                        let _subscription_change = lock_subscription_change(client_id, key).await;
                        let register_listener = op_manager
                            .notify_contract_handler_prioritized(
                                ContractHandlerEvent::RegisterSubscriberListener {
                                    key,
                                    client_id,
                                    summary,
                                    subscriber_listener,
                                    user: subscriber_user,
                                },
                                crate::contract::Priority::ClientLocal,
                            )
                            .await
                            .inspect_err(|err| {
                                tracing::error!(
                                    client_id = %client_id,
                                    request_id = %request_id,
                                    contract = %key,
                                    error = %err,
                                    "Register subscriber listener error"
                                );
                            });
                        let subscribe_attempt = match register_listener {
                            Ok(ContractHandlerEvent::RegisterSubscriberListenerResponse {
                                result: Ok(()),
                            }) => {
                                tracing::debug!(
                                    client_id = %client_id,
                                    request_id = %request_id,
                                    contract = %key,
                                    phase = "listener_registered",
                                    "Subscriber listener registered successfully"
                                );
                                // Register client subscription to enable subscription tree pruning on disconnect
                                let result =
                                    op_manager.ring.add_client_subscription(&key, client_id);
                                let attempt = ClientSubscribeAttempt::new(
                                    op_manager.clone(),
                                    key,
                                    client_id,
                                    result.attempt,
                                );
                                // Emit telemetry if this was the first client (hosting started)
                                if result.is_first_client {
                                    if let Some(event) =
                                        NetEventLog::hosting_started(&op_manager.ring, key)
                                    {
                                        op_manager.ring.register_events(Either::Left(event)).await;
                                    }
                                }
                                if sweep_if_client_disconnected(&op_manager, client_id).await {
                                    // The client is gone: starting the network
                                    // subscribe would re-create the upstream
                                    // subscription the sweep just collapsed.
                                    return Ok(None);
                                }
                                attempt
                            }
                            // #4681: registration rejected (e.g. subscriber-limit
                            // reached). Forward the underlying RequestError so the
                            // client sees the real reason instead of a generic
                            // "unexpected op state".
                            Ok(ContractHandlerEvent::RegisterSubscriberListenerResponse {
                                result: Err(e),
                            }) => {
                                static SUBSCRIBE_REJECTED_LOG:
                                    crate::util::log_limiter::LogLimiter =
                                    crate::util::log_limiter::LogLimiter::once_a_minute();
                                if let Some(suppressed) = SUBSCRIBE_REJECTED_LOG.permit() {
                                    tracing::error!(
                                        client_id = %client_id,
                                        request_id = %request_id,
                                        contract = %key,
                                        error = %e,
                                        suppressed,
                                        phase = "registration_failed",
                                        "Subscriber listener registration rejected (logged at most once a minute)"
                                    );
                                }
                                return Err(Error::Registration(e));
                            }
                            _ => {
                                tracing::error!(
                                    client_id = %client_id,
                                    request_id = %request_id,
                                    contract = %key,
                                    phase = "registration_failed",
                                    "Subscriber listener registration failed"
                                );
                                discard_unconfirmed_listener(&op_manager, key, client_id);
                                return Err(Error::Op(OpError::UnexpectedOpState));
                            }
                        };

                        // Now start the network subscription operation.
                        // Each client gets its own (they are lightweight), not
                        // one shared through the request router: when the
                        // contract is local a Subscribe completes at once, so a
                        // second client could be joined to a transaction that
                        // has already delivered its result and gone.
                        let tx = crate::message::Transaction::new::<
                            crate::operations::subscribe::SubscribeMsg,
                        >();

                        // CRITICAL: Register BEFORE starting operation to avoid race with instant-completion
                        op_manager
                            .ch_outbound
                            .waiting_for_transaction_result(tx, client_id, request_id)
                            .await
                            .inspect_err(|err| {
                                tracing::error!("Error waiting for transaction result: {}", err);
                            })?;

                        // `subscribe_with_id` is client-initiated-only; no
                        // `is_renewal` parameter. No client id: the waiter is
                        // registered above.
                        if let Err(err) = crate::node::subscribe_with_id(
                            op_manager.clone(),
                            key,
                            None,
                            Some(tx),
                            Some(subscribe_attempt),
                        )
                        .await
                        {
                            // Not `return Err`: that would answer the client but
                            // leave `tx` registered with the session actor.
                            report_op_init_error(
                                &op_manager,
                                tx,
                                &key,
                                "SUBSCRIBE",
                                &err,
                                client_id,
                                request_id,
                            )
                            .await;
                        } else {
                            tracing::debug!(
                                request_id = %request_id,
                                transaction_id = %tx,
                                operation = "subscribe",
                                "SUBSCRIBE operation started with dedicated transaction for this client"
                            );
                        }
                    }
                    ContractRequest::Unsubscribe { key } => {
                        // Do not overtake this client's queued PUT of the
                        // same contract (#6679): a queued `PUT{subscribe:true}`
                        // landing afterwards would silently re-subscribe.
                        op_manager
                            .client_put_admission
                            .wait_for_queued_put(client_id, key)
                            .await;

                        tracing::debug!(
                            client_id = %client_id,
                            request_id = %request_id,
                            contract = %key,
                            phase = "request",
                            "Received UNSUBSCRIBE request from client"
                        );

                        // The removal runs under the same lock as this
                        // client's registrations for the contract, so neither
                        // side's executor and ring steps interleave with the
                        // other's. This does not order the requests: an
                        // Unsubscribe sent before an earlier Subscribe's reply
                        // can still run before that Subscribe registers.
                        let _subscription_change = lock_subscription_change(client_id, key).await;

                        // The error names the contract: the wire error carries
                        // only a message, and clients correlate on the key in
                        // it (freenet-stdlib's TS `rejectForError`).
                        let was_subscribed =
                            remove_client_subscription(&op_manager, key, client_id)
                                .await
                                .map_err(|reason| {
                                    tracing::warn!(
                                        client_id = %client_id,
                                        request_id = %request_id,
                                        contract = %key,
                                        reason,
                                        "UNSUBSCRIBE failed"
                                    );
                                    Error::Node(format!(
                                        "failed to unsubscribe from contract {key}: {reason}"
                                    ))
                                })?;
                        tracing::debug!(
                            client_id = %client_id,
                            request_id = %request_id,
                            contract = %key,
                            was_subscribed,
                            phase = "complete",
                            "UNSUBSCRIBE complete"
                        );
                        return Ok(Some(Either::Left(QueryResult::UnsubscribeResult {
                            instance_id: key,
                            was_subscribed,
                        })));
                    }
                    _ => {
                        tracing::error!(
                            client_id = %client_id,
                            request_id = %request_id,
                            "Unsupported contract operation"
                        );
                        // `ContractRequest` is `#[non_exhaustive]`: a stdlib
                        // bump can add a variant that
                        // this node's build doesn't know how to handle yet.
                        // Falling through silently left the client waiting
                        // forever with no response at all — surface a real
                        // error instead so the client can tell "unsupported"
                        // apart from "still in flight".
                        return Err(Error::Node(
                            "unsupported contract operation: this node does \
                             not support the requested operation type"
                                .to_string(),
                        ));
                    }
                }
            }
            ClientRequest::DelegateOp(req) => {
                tracing::debug!(
                    client_id = %client_id,
                    request_id = %request_id,
                    phase = "request",
                    "Received delegate operation from client"
                );
                let delegate_key = req.key().clone();

                // Who this connection is, from the perspective of delegate
                // notification routing (GHSA-824h-7x5x-wfmf). Only a connection
                // the node proved is local may receive a delegate's output.
                // Locality is the WHOLE of the identity here — no contract id is
                // carried, because keying delivery on one is unsafe (see
                // `route_to_apps_for`).
                //
                // The executor dispatch further down is NOT handed this value —
                // it receives the raw `origin_contract` alongside
                // `connection_scope` and applies the gate itself, because it must
                // also gate the two origin sources this layer cannot see
                // (`caller_delegate` and the node's inherited-origins map). Both
                // read the SAME `request.connection_scope`, so they agree on
                // whether the caller is attestable.
                let app_identity = if request.connection_scope.is_local() {
                    crate::contract::delegate_app_registry::AppIdentity::Local
                } else {
                    crate::contract::delegate_app_registry::AppIdentity::Remote
                };

                // Register (or refresh) this app's routing path so the delegate
                // can push notification-driven ApplicationMessages back to it
                // (#3275). An app "registers with a delegate" by talking to it
                // over a connection that carries an async notification channel;
                // any ApplicationMessages request with such a channel establishes
                // the path. UnregisterDelegate tears it down, once the executor
                // has unregistered the delegate (below). RegisterDelegate
                // (installing the delegate binary) does NOT register an app —
                // it's an admin op, not an app conversation.
                //
                // The registration records `app_identity`: registering stays open
                // to anyone (it is how a client asks to be pushed to), but only a
                // LOCAL registration is ever a delivery target — see
                // `delegate_app_registry::route_to_apps_for`.
                //
                // `unregistered` is the key whose registrations an
                // UnregisterDelegate clears. They are cleared only after the
                // executor answers `Ok`, so a refused or failed unregister
                // leaves them.
                let mut unregistered = None;
                match &req {
                    freenet_stdlib::client_api::DelegateRequest::ApplicationMessages { .. } => {
                        if let Some(sender) = &subscription_listener {
                            if !crate::contract::delegate_app_registry::register_app_for_user(
                                &delegate_key,
                                client_id,
                                app_identity,
                                request.user_context.as_ref().map(|u| *u.user_id()),
                                // The app this connection was attested as. The
                                // registry keeps it only for a local
                                // registration, and delivers a delegate's
                                // output to it only for the apps that output
                                // serves.
                                request.origin_contract,
                                sender.clone(),
                            ) {
                                // The registry has already warned, at a limited
                                // rate; a refused client comes back here on
                                // every request.
                                tracing::debug!(
                                    %client_id,
                                    delegate = %delegate_key,
                                    "App not registered for delegate notifications (registry at capacity)"
                                );
                            }
                        }
                    }
                    freenet_stdlib::client_api::DelegateRequest::UnregisterDelegate(key) => {
                        unregistered = Some(key.clone());
                    }
                    // RegisterDelegate INSTALLS a delegate binary (an admin
                    // op), not an app conversation, so it registers no routing
                    // path — the path is established by an ApplicationMessages
                    // request that carries a notification channel (above), never
                    // by registration. It is listed EXPLICITLY (not swept) per
                    // this match's contract that app-facing variants must be
                    // handled above the wildcard; the wildcard remains ONLY to
                    // satisfy `#[non_exhaustive]` for genuinely future variants
                    // (see git-workflow.md).
                    //
                    // `RegisterDelegateWithPredecessors` was removed from the
                    // wire in freenet-stdlib 0.9.0 (freenet/freenet-stdlib#91,
                    // GHSA-824h-7x5x-wfmf): its node-side secret copy-forward
                    // (#4117) was gated on a forgeable `origin_contract`, and
                    // core had already disabled the copy in #5199. Do NOT
                    // reintroduce a registration variant that copies secrets
                    // forward without first making `origin_contract` attestable.
                    #[allow(clippy::wildcard_enum_match_arm)]
                    freenet_stdlib::client_api::DelegateRequest::RegisterDelegate { .. } | _ => {}
                }

                // Derive a short discriminant tag for the INFO logs, but only when INFO is
                // enabled — the Vec<&str> collect + format! would otherwise allocate on every
                // delegate dispatch even when the log line is suppressed.
                let msg_type: Option<String> = if tracing::enabled!(tracing::Level::INFO) {
                    Some(match &req {
                        freenet_stdlib::client_api::DelegateRequest::ApplicationMessages {
                            inbound,
                            ..
                        } => {
                            // Include the count of inbound message variants for observability.
                            // Each variant name is a short discriminant so operators can tell
                            // ApplicationMessage (from app) apart from GetContractResponse etc.
                            let tags: Vec<&str> = inbound
                                .iter()
                                .map(|m| match m {
                                    InboundDelegateMsg::ApplicationMessage(_) => {
                                        "ApplicationMessage"
                                    }
                                    InboundDelegateMsg::UserResponse(_) => "UserResponse",
                                    InboundDelegateMsg::GetContractResponse(_) => {
                                        "GetContractResponse"
                                    }
                                    InboundDelegateMsg::PutContractResponse(_) => {
                                        "PutContractResponse"
                                    }
                                    InboundDelegateMsg::UpdateContractResponse(_) => {
                                        "UpdateContractResponse"
                                    }
                                    InboundDelegateMsg::SubscribeContractResponse(_) => {
                                        "SubscribeContractResponse"
                                    }
                                    InboundDelegateMsg::ContractNotification(_) => {
                                        "ContractNotification"
                                    }
                                    InboundDelegateMsg::DelegateMessage(_) => "DelegateMessage",
                                    // Appended in stdlib 0.10.0. An app may
                                    // still send one, which the node refuses
                                    // (`contract::node_only_inbound`); the log
                                    // should name it, not say "Unknown".
                                    InboundDelegateMsg::UnsubscribeContractResponse(_) => {
                                        "UnsubscribeContractResponse"
                                    }
                                    InboundDelegateMsg::WakeupFired { .. } => "WakeupFired",
                                    // Appended in stdlib 0.12.0. The contract
                                    // loop refuses it from a client.
                                    InboundDelegateMsg::Lifecycle(_) => "Lifecycle",
                                    _ => "Unknown",
                                })
                                .collect();
                            // Format as "ApplicationMessages[ApplicationMessage,DelegateMessage]"
                            // when there are inbound messages, or bare "ApplicationMessages" when empty.
                            if tags.is_empty() {
                                "ApplicationMessages".to_string()
                            } else {
                                format!("ApplicationMessages[{}]", tags.join(","))
                            }
                        }
                        freenet_stdlib::client_api::DelegateRequest::RegisterDelegate {
                            ..
                        } => "RegisterDelegate".to_string(),
                        freenet_stdlib::client_api::DelegateRequest::UnregisterDelegate(_) => {
                            "UnregisterDelegate".to_string()
                        }
                        _ => "Unknown".to_string(),
                    })
                } else {
                    None
                };
                if let Some(ref mt) = msg_type {
                    tracing::info!(
                        delegate = %delegate_key,
                        msg_type = %mt,
                        request_id = %request_id,
                        outcome = "queued",
                        "DelegateRequest dispatch"
                    );
                }
                let origin_contract = request.origin_contract;
                let connection_scope = request.connection_scope;
                // Per-connection user secret namespace (hosted mode). Taken from
                // the OpenRequest, which received it from the connection layer —
                // NOT from anything inside `req`. Moving it into the event keeps
                // it on a channel the delegate/client cannot reach.
                let user_context = request.user_context;
                let user_unregistering = user_context.as_ref().map(|u| *u.user_id());
                let app_unregistering = if connection_scope.is_local() {
                    origin_contract
                } else {
                    None
                };

                let handler_res = op_manager
                    .notify_contract_handler_prioritized(
                        ContractHandlerEvent::DelegateRequest {
                            req,
                            origin_contract,
                            connection_scope,
                            user_context,
                            lane_ticket: Default::default(),
                        },
                        crate::contract::Priority::DELEGATE_REQUEST,
                    )
                    .await;
                let res = delegate_request_outcome(
                    handler_res,
                    client_id,
                    request_id,
                    &delegate_key,
                    msg_type.as_deref(),
                )?;
                // A hosted user unregisters a delegate only for themselves (the
                // executor removed nothing), so only their own registrations
                // go: those of the app that sent the request, or all of them if
                // it came from no app. (A hosted node delivers no pushes yet,
                // so nobody would notice a lost registration today.)
                // `user_unregistering` is read from the same `user_context` the
                // executor's branch is keyed on.
                //
                // Outside hosted mode too, an attested app's unregister clears
                // only that app's own registrations: the executor never removes
                // the delegate for it, and other apps may still use the
                // delegate. Only a tokenless local client (the node owner's
                // tools) removes the delegate, and clears every registration.
                // `app_unregistering` is the same gated value the executor's
                // decision reads.
                if let Some(key) = &unregistered {
                    match (&user_unregistering, &app_unregistering) {
                        (Some(user), Some(app)) => {
                            crate::contract::delegate_app_registry::remove_user_app_registrations(
                                key, user, app,
                            )
                        }
                        (Some(user), None) => {
                            crate::contract::delegate_app_registry::remove_user_registrations(
                                key, user,
                            )
                        }
                        (None, Some(app)) => {
                            crate::contract::delegate_app_registry::remove_app_registrations(
                                key, app,
                            )
                        }
                        (None, None) => {
                            crate::contract::delegate_app_registry::remove_delegate(key)
                        }
                    }
                }

                let host_response = Ok(HostResponse::DelegateResponse {
                    key: delegate_key.clone(),
                    values: res,
                });

                if let Some(ch) = &subscription_listener {
                    match ch.try_send(HostNotification::unique(host_response)) {
                        Ok(()) => {}
                        Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                            tracing::warn!(
                                client_id = %client_id,
                                request_id = %request_id,
                                delegate = %delegate_key,
                                "Subscription channel full — delegate response dropped"
                            );
                        }
                        Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                            tracing::debug!(
                                client_id = %client_id,
                                request_id = %request_id,
                                delegate = %delegate_key,
                                "Client subscription channel closed, delegate response dropped"
                            );
                        }
                    }
                    return Ok(None);
                }

                // Return the response to be sent by client_event_handling
                return Ok(Some(Either::Left(QueryResult::DelegateResult {
                    key: delegate_key,
                    response: host_response,
                })));
            }
            ClientRequest::Disconnect { .. } => {
                tracing::debug!(
                    client_id = %client_id,
                    request_id = %request_id,
                    "Received disconnect request from client, triggering subscription cleanup"
                );

                sweep_disconnected_client(&op_manager, client_id).await;
            }
            ClientRequest::NodeQueries(query) => {
                tracing::debug!(
                    client_id = %client_id,
                    request_id = %request_id,
                    query = ?crate::util::bounded_debug::NodeQuerySummary(&query),
                    "Received node query from client"
                );

                let Some(tx) = callback_tx else {
                    tracing::error!(
                        client_id = %client_id,
                        request_id = %request_id,
                        "callback_tx not available for NodeQueries"
                    );
                    unreachable!(
                        "callback_tx should always be Some for NodeQueries based on initialization logic"
                    );
                };

                let node_event = match query {
                    freenet_stdlib::client_api::NodeQuery::ConnectedPeers => {
                        NodeEvent::QueryConnections { callback: tx }
                    }
                    freenet_stdlib::client_api::NodeQuery::SubscriptionInfo => {
                        NodeEvent::QuerySubscriptions { callback: tx }
                    }
                    freenet_stdlib::client_api::NodeQuery::NodeDiagnostics { config } => {
                        NodeEvent::QueryNodeDiagnostics {
                            config,
                            callback: tx,
                        }
                    }
                    freenet_stdlib::client_api::NodeQuery::NeighborHostingInfo => {
                        // TODO: Implement neighbor hosting info query
                        tracing::warn!(
                            client_id = %client_id,
                            request_id = %request_id,
                            "NeighborHostingInfo query not yet implemented"
                        );
                        return Ok(None);
                    }
                };

                if let Err(err) = op_manager.notify_node_event(node_event).await {
                    tracing::error!(
                        client_id = %client_id,
                        request_id = %request_id,
                        error = %err,
                        "notify_node_event error"
                    );
                    return Err(Error::from(err));
                }

                return Ok(Some(Either::Right(callback_rx.unwrap())));
            }
            ClientRequest::Close => {
                return Err(Error::Disconnected);
            }
            // `Authenticate` can still reach this dispatch from legacy/stdlib
            // clients (unlike `Disconnect`, which the websocket layer
            // intercepts and returns early on). Connection `auth_token` and
            // `origin_contract` are bound once at WebSocket upgrade (never
            // overwritten by an unverified in-band `Authenticate` frame), and
            // no dispatch response is expected or awaited by the client. An
            // earlier version of this catch-all folded `Authenticate` into the
            // "unsupported" error path below, which broke stdlib clients older
            // than freenet-stdlib#94 (any `Err` response rejects all in-flight
            // requests on that connection). Keep this arm silent.
            ClientRequest::Authenticate { .. } => {
                return Ok(None);
            }
            // `StreamChunk` is named explicitly (rather than left to the
            // bare wildcard) because it IS a currently-known variant, even
            // though it never reaches this dispatch as itself in practice —
            // the websocket layer always reassembles it into a different
            // concrete request first, or returns early on an incomplete
            // chunk (see `websocket.rs`'s `ClientRequest::StreamChunk`
            // reassembly block). The trailing `_` covers only genuinely
            // future variants from a stdlib bump.
            ClientRequest::StreamChunk { .. } | _ => {
                tracing::error!(
                    client_id = %client_id,
                    request_id = %request_id,
                    "Unsupported operation"
                );
                // Falling through silently left the client waiting forever
                // with no response at all — surface a real error instead so
                // the client can tell "unsupported" apart from "still in
                // flight". Every currently-known variant is named above
                // (including `Authenticate`, which stays silent, and
                // `StreamChunk`, unreachable as noted above), so this arm
                // is unreachable with today's stdlib; it exists purely as a
                // forward-compatibility guard. See the source-scrape pin
                // `client_request_catch_all_returns_error_not_silence` in
                // `unsupported_request_tests` below.
                return Err(Error::Node(
                    "unsupported operation: this node does not support the \
                     requested operation type"
                        .to_string(),
                ));
            }
        }
        Ok(None)
    };

    GlobalExecutor::spawn(fut.instrument(tracing::info_span!(
        parent: tracing::Span::current(),
        "process_client_request"
    )))
    .map(|res| match res {
        Ok(Ok(res)) => Ok(res),
        Ok(Err(err)) => Err(err),
        Err(err) => {
            tracing::error!(
                error = %err,
                "Error processing client request (task panic)"
            );
            Err(Error::from(err))
        }
    })
    .boxed()
}

// Re-export mpsc so submodules that use `super::mpsc` still resolve correctly
use tokio::sync::mpsc;
// Re-export Arc for use in this module
use std::sync::Arc;

#[cfg(test)]
mod serve_during_gate_tests {
    use super::should_serve_local_copy;

    // Ring distinctions used below (from `LocalInterest::is_interested` +
    // `is_receiving_updates`): a demandless every-hop hosting copy has
    // `has_local_interest = true` (hosting flag) but `is_subscribed = false`.

    /// serve-DURING falsifier (#4642 R3 piece C): a DEMANDLESS but interested
    /// hosted copy — `has_local_interest = true`, `is_subscribed = false` — on a
    /// node WITH connections MUST be served locally. Before serve-DURING the
    /// third gate term was `is_hosting_contract && has_local_client_access`,
    /// which is `false` for a demandless copy (no local client ever touched it),
    /// so the whole GET was routed through the network — the "goes dark on a read
    /// it could answer" gap. This asserts the flipped behavior; it fails against
    /// the pre-serve-DURING client-access gate.
    #[test]
    fn demandless_interested_copy_serves_locally_with_connections() {
        assert!(
            should_serve_local_copy(
                /* local_satisfies_request */ true, /* connection_count       */ 8,
                /* is_subscribed           */ false, /* has_local_interest      */ true,
            ),
            "a demandless-but-interested hosted copy must serve locally (serve-DURING), \
             not route through the network"
        );
    }

    /// A copy with NO local interest and NO subscription on a connected node must
    /// still route (we have no fresh in-mesh copy to serve). Guards against
    /// over-broadening the gate to serve any stored bytes regardless of mesh
    /// membership (which would re-introduce stale-serve, invariant 1).
    #[test]
    fn uninterested_copy_forwards_with_connections() {
        assert!(
            !should_serve_local_copy(
                /* local_satisfies_request */ true, /* connection_count       */ 8,
                /* is_subscribed           */ false, /* has_local_interest      */ false,
            ),
            "a stored copy with no local interest and no subscription must route \
             (serve-DURING serves only a fresh in-mesh copy)"
        );
    }

    /// Never serve when local state does not satisfy the request, regardless of
    /// interest/subscription/connectivity.
    #[test]
    fn missing_local_state_never_serves() {
        for is_subscribed in [false, true] {
            for has_local_interest in [false, true] {
                for connection_count in [0usize, 8] {
                    assert!(
                        !should_serve_local_copy(
                            /* local_satisfies_request */ false,
                            connection_count,
                            is_subscribed,
                            has_local_interest,
                        ),
                        "must not serve without valid local state \
                         (is_subscribed={is_subscribed}, \
                         has_local_interest={has_local_interest}, \
                         connection_count={connection_count})"
                    );
                }
            }
        }
    }

    /// The three pre-existing serve reasons are preserved: isolated node
    /// (no connections), active subscription, and the new local-interest term.
    #[test]
    fn each_serve_reason_holds_independently() {
        // Isolated node: serves purely on zero connections.
        assert!(should_serve_local_copy(true, 0, false, false));
        // Actively receiving updates.
        assert!(should_serve_local_copy(true, 8, true, false));
        // Fresh in-mesh host (serve-DURING).
        assert!(should_serve_local_copy(true, 8, false, true));
    }

    /// #4524 regression guard (source-scrape): the serve-DURING subscribe kick
    /// MUST forward the client's real `blocking_subscribe` flag to
    /// `maybe_subscribe_child`, NOT a hardcoded `false`.
    ///
    /// `blocking_subscribe` is load-bearing (#4524): when `true` the served read
    /// must be held until the upstream subscription is registered, so the client
    /// cannot see the `GetResponse` before its downstream-subscriber chain exists
    /// (else an UPDATE sent immediately after the response races registration and
    /// is missed). Hardcoding `false` here silently downgrades an explicit
    /// `blocking_subscribe=true` GET to fire-and-forget the moment serve-DURING
    /// fires — a regression vs the network path, which passes the real flag.
    ///
    /// This deterministically FAILS on the pre-fix code (the fifth positional
    /// arg was `false`) and PASSES once the real flag is forwarded. It mirrors
    /// the codebase's source-scrape pin idiom (e.g.
    /// `maybe_subscribe_child_short_circuits_on_false` in get/op_ctx_task.rs).
    #[test]
    fn serve_during_kick_forwards_real_blocking_subscribe_flag() {
        const SOURCE: &str = include_str!("client_events.rs");
        let call_start = SOURCE
            .find("get::op_ctx_task::maybe_subscribe_child(")
            .expect("serve-DURING kick must call maybe_subscribe_child");
        // Slice the call up to its terminating `.await`.
        let call_tail = &SOURCE[call_start..];
        let call_end = call_tail
            .find(".await")
            .expect("maybe_subscribe_child call must be awaited");
        let call = &call_tail[..call_end];

        // Strip line comments so the pre-fix comment ("// blocking_subscribe:
        // never block the served read") cannot mask the hardcoded `false`.
        let args_only: String = call
            .lines()
            .map(|line| line.split("//").next().unwrap_or(""))
            .collect::<Vec<_>>()
            .join("\n");

        assert!(
            args_only.contains("blocking_subscribe"),
            "serve-DURING kick must forward the client's real `blocking_subscribe` \
             flag to maybe_subscribe_child (#4524), not a hardcoded value. \
             Call args: {args_only:?}"
        );
        assert!(
            !args_only.contains("false"),
            "serve-DURING kick must NOT pass a hardcoded `false` for \
             blocking_subscribe — that silently downgrades an explicit \
             blocking_subscribe=true GET to fire-and-forget (#4524 regression). \
             Call args: {args_only:?}"
        );
    }

    /// GHSA-824h-7x5x-wfmf: the app-routing registration must record WHO
    /// registered, derived from the connection scope.
    ///
    /// The type system alone does not protect this: `AppIdentity::Local`
    /// is constructible unconditionally, so a version that classified every
    /// registration as `Local` would compile and would re-open the hole for
    /// every off-host caller. This pins that the identity handed to
    /// `register_app_for_user` is derived through `connection_scope.is_local()`, and that
    /// the connection scope also reaches the executor.
    #[test]
    fn delegate_registration_binds_to_the_connection_scope() {
        let src = include_str!("client_events.rs");
        // Bound the scrape to the DelegateOp arm. An unbounded `split_once`
        // would happily match this test's own assertion strings further down
        // the file and pass vacuously.
        let arm = src
            .split("ClientRequest::DelegateOp(req) => {")
            .nth(1)
            .expect("the DelegateOp arm must exist");
        let arm = arm
            .split("\n            ClientRequest::")
            .next()
            .expect("the arm is bounded by the next ClientRequest arm");

        let derivation = arm
            .find("let app_identity = if request.connection_scope.is_local()")
            .expect(
                "the registration identity must be derived from \
                 `connection_scope.is_local()`",
            );
        let registration = arm
            .find("register_app_for_user(")
            .expect("the DelegateOp arm must register the app routing path");
        assert!(
            derivation < registration,
            "the scope gate must be applied BEFORE the value reaches register_app"
        );

        let register_call = &arm[registration..];
        let register_call = register_call
            .split(") {")
            .next()
            .expect("register_app call must be bounded");
        assert!(
            register_call.contains("app_identity"),
            "register_app must receive the scope-derived identity, not a value \
             built from `request.origin_contract` alone; got: {register_call}"
        );

        assert!(
            arm.contains("let connection_scope = request.connection_scope;")
                && arm.contains("connection_scope,\n                            user_context,"),
            "the same connection scope must also reach the executor via \
             ContractHandlerEvent::DelegateRequest"
        );
    }
}

/// Regression tests: an unsupported/unhandled request must reach the client
/// as an error, never as silence.
///
/// Background: both `process_open_request` match statements — the
/// `ContractRequest` dispatch and the outer `ClientRequest` dispatch — end
/// in a catch-all arm required because `ContractRequest` and `ClientRequest`
/// are `#[non_exhaustive]` (a stdlib bump can add a variant that this
/// node's build doesn't know how to handle yet, as
/// `ContractRequest::Unsubscribe` was for nodes built before it). Before the fix, both catch-all arms only logged
/// and fell through to `Ok(None)`. The outer `client_event_handling` loop
/// (`client_events.rs`) treats `Ok(None)` as "nothing to send" — so a client
/// whose request lands in either arm waits forever with no response and no
/// error, rather than getting a clear "unsupported" error it can act on.
#[cfg(test)]
mod unsupported_request_tests {
    use std::sync::Arc;

    use freenet_stdlib::client_api::ClientRequest;

    use super::{ClientId, OpenRequest, process_open_request};
    use crate::config::ConfigArgs;
    use crate::dev_tool::OperationMode;
    use crate::node::OpManager;

    /// Build a real `OpManager` backed by a temp-dir `Config`, mirroring
    /// `pool_tests::identical_input_probe_tests::build_op_manager`.
    /// `process_open_request` requires an `OpManager` to construct even
    /// though the catch-all arm below returns before touching it.
    async fn build_op_manager(id: &str) -> (Arc<OpManager>, Box<dyn std::any::Any>) {
        let config_args = ConfigArgs {
            id: Some(id.to_string()),
            mode: Some(OperationMode::Local),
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

    /// Regression guard for the bug caught in review of an earlier version
    /// of this fix: `ClientRequest::Authenticate` MUST stay silent
    /// (`Ok(None)`), not become an error. `Authenticate` DOES reach
    /// `process_open_request` in production (`websocket.rs` forwards it
    /// through without mutating connection identity; see the comment on the
    /// `ClientRequest::Authenticate` arm above), so an earlier revision that
    /// folded it into the "unsupported operation" catch-all made every
    /// client authentication return an error. Against a stdlib client older
    /// than the fix in freenet-stdlib#94, any `Err` response rejects ALL of
    /// that connection's in-flight requests -- so this one arm being wrong
    /// broke every hosted-mode connection, not just Authenticate itself.
    #[tokio::test(flavor = "current_thread")]
    async fn authenticate_returns_ok_none_not_error() {
        let (op_manager, _guards) = build_op_manager("authenticate-stays-silent").await;

        let open_req = OpenRequest::new(
            ClientId::FIRST,
            Box::new(ClientRequest::Authenticate {
                token: "irrelevant".to_string(),
            }),
        );

        let result = process_open_request(open_req, op_manager, None).await.await;

        assert!(
            matches!(result, Ok(None)),
            "in-band Authenticate is a compatibility no-op (connection identity \
             is bound at WebSocket upgrade); process_open_request must return \
             Ok(None), not an error. Got: {result:?}"
        );
    }

    /// Source-scrape pin for the outer `ClientRequest` catch-all (the plain
    /// `_ =>` arm, now that `Authenticate` has its own explicit silent arm
    /// above it).
    ///
    /// Why a source pin and not a behavioral test: every currently-known
    /// `ClientRequest` variant has its own explicit arm somewhere in this
    /// match (`ContractOp`, `DelegateOp`, `Disconnect`, `NodeQueries`,
    /// `Close`, `Authenticate`), and `StreamChunk` never reaches this
    /// dispatch as itself — the websocket layer always reassembles it into
    /// a different concrete request first (see `websocket.rs`'s
    /// `ClientRequest::StreamChunk` reassembly block) or returns early on an
    /// incomplete chunk. So there is no `ClientRequest` value constructible
    /// today that lands in the bare `_` arm; it exists purely as a
    /// forward-compatibility guard for a stdlib bump adding a new variant.
    ///
    /// The invariant: the arm must `return Err(...)`, not merely log and
    /// fall through — mirrors `contract_request_catch_all_returns_error_not_silence`
    /// below for the sibling `ContractRequest` catch-all.
    ///
    /// Anchored on comment text (not code layout) and whitespace-insensitive
    /// on the captured region, matching the convention in
    /// `pool_subscriber_limit_error_resolves_real_key`
    /// (`subscriber_limit_tests.rs`) — so `cargo fmt` reformatting this
    /// block cannot break the anchors or the assertions.
    #[test]
    fn client_request_catch_all_returns_error_not_silence() {
        let src = include_str!("client_events.rs");
        let start = src
            .find("// `StreamChunk` is named explicitly")
            .expect("the `StreamChunk` comment before the catch-all arm not found");
        let after = &src[start..];
        let end = after
            .find("GlobalExecutor::spawn(fut.instrument(")
            .expect("the arm is bounded by process_open_request's closing spawn call");
        let arm: String = after[..end]
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();

        assert!(
            arm.contains("ClientRequest::StreamChunk{..}|_=>{"),
            "expected the catch-all arm to explicitly name `StreamChunk` \
             alongside the wildcard, not found in: {arm:?}"
        );
        assert!(
            arm.contains("returnErr("),
            "the ClientRequest catch-all must return an error to the client, \
             not merely log and fall through to `Ok(None)` — a client whose \
             request lands here would wait forever with no response. \
             Arm content: {arm:?}"
        );
    }

    /// End-to-end proof that a real error returned by `process_open_request`
    /// unblocks the CLIENT, not merely the internal `Result`: drives the
    /// real `client_event_handling` loop (the function every production and
    /// simulation node runs — see `node/p2p_impl.rs` and
    /// `node/testing_impl/in_memory.rs`) with a minimal mock
    /// `ClientEventsProxy`, and asserts the mock's `send()` — the ONLY way a
    /// response reaches a client over the wire — is actually invoked.
    ///
    /// Driven via `ClientRequest::Close` (an existing, always-reachable
    /// `Err(Error::Disconnected)` return, untouched by this PR) rather than
    /// the new "unsupported operation" arms: after the `Authenticate`
    /// mistake caught in review, neither `ClientRequest`'s nor
    /// `ContractRequest`'s catch-all is reachable by any value this test can
    /// construct (see the source-scrape pins for both).
    ///
    /// `Close`'s `Error::Disconnected` takes its own named branch in the
    /// `results.push` closure (`Err(Error::Disconnected) => ...`), not the
    /// generic `Err(err) =>` arm the new `Error::Node(...)` returns fall
    /// into — but every branch of that inner match, named or generic,
    /// produces the same `(cli_id, Err(_: ClientError))` shape, which then
    /// flows through the ONE later `results.next()` arm that actually calls
    /// `client_events.send(cli_id, Err(err)).await` — the step this test
    /// exists to verify actually runs. That final delivery step has no
    /// per-variant branching at all, so `Close` proves it just as directly
    /// as `Error::Node` would.
    #[tokio::test(flavor = "current_thread")]
    async fn error_from_process_open_request_reaches_the_client() {
        use freenet_stdlib::client_api::{ClientError, HostResponse};
        use futures::FutureExt;
        use futures::future::BoxFuture;
        use std::collections::VecDeque;
        use std::sync::Mutex;

        /// Mock `ClientEventsProxy`: `recv()` yields one queued request then
        /// parks forever (mirrors a real proxy idling after its client sent
        /// everything it's going to send); `send()` forwards whatever the
        /// node tried to deliver to the client into a channel the test reads.
        struct MockProxy {
            to_recv: Mutex<VecDeque<OpenRequest<'static>>>,
            received_tx:
                tokio::sync::mpsc::UnboundedSender<(ClientId, Result<HostResponse, ClientError>)>,
        }

        impl crate::client_events::ClientEventsProxy for MockProxy {
            fn recv(&mut self) -> BoxFuture<'_, crate::client_events::types::HostIncomingMsg> {
                async move {
                    if let Some(req) = self.to_recv.lock().expect("lock poisoned").pop_front() {
                        Ok(req)
                    } else {
                        // No more requests queued: park forever rather than
                        // returning an error, so the loop just idles (as a
                        // real proxy would between client messages) instead
                        // of tearing down.
                        std::future::pending().await
                    }
                }
                .boxed()
            }

            fn send(
                &mut self,
                id: ClientId,
                response: Result<HostResponse, ClientError>,
            ) -> BoxFuture<'_, Result<(), ClientError>> {
                // The test may have already dropped its receiver (e.g. after
                // its single expected `send()`); a closed mock channel here
                // just means "test is done looking", not a real error.
                if self.received_tx.send((id, response)).is_err() {
                    tracing::debug!("MockProxy: test receiver dropped, ignoring send");
                }
                async move { Ok(()) }.boxed()
            }
        }

        let (op_manager, _guards) = build_op_manager("error-delivery-e2e").await;

        let mut to_recv = VecDeque::new();
        to_recv.push_back(OpenRequest::new(
            ClientId::FIRST,
            Box::new(ClientRequest::Close),
        ));
        let (received_tx, mut received_rx) = tokio::sync::mpsc::unbounded_channel();
        let proxy = MockProxy {
            to_recv: Mutex::new(to_recv),
            received_tx,
        };

        let (client_responses_rx, _client_responses_tx) =
            crate::contract::client_responses_channel();
        let (node_controller_tx, _node_controller_rx) = tokio::sync::mpsc::channel(1);

        // `client_event_handling` runs forever (`-> anyhow::Result<Infallible>`);
        // spawn it and only ever inspect what it sends, never its own exit.
        let _handle = tokio::spawn(crate::client_events::client_event_handling(
            op_manager,
            proxy,
            client_responses_rx,
            node_controller_tx,
        ));

        let (client_id, response) =
            tokio::time::timeout(std::time::Duration::from_secs(10), received_rx.recv())
                .await
                .expect(
                    "client_event_handling never called send() within 10s — a real \
                     client would never receive a response for its request",
                )
                .expect("the mock's response channel closed unexpectedly");

        assert_eq!(client_id, ClientId::FIRST);
        let err = response.expect_err("Close must surface Error::Disconnected to the client");
        let msg = err.to_string();
        assert!(
            msg.to_lowercase().contains("disconnect"),
            "the error the client actually RECEIVES must reflect \
             Error::Disconnected, got: {msg}"
        );
    }

    /// Source-scrape pin for the twin `ContractRequest` catch-all (the
    /// `ContractRequest` dispatch inside `ClientRequest::ContractOp`).
    ///
    /// Why a source pin and not a behavioral test: `ContractRequest` is
    /// `#[non_exhaustive]` and every variant it currently has (`Put`,
    /// `Update`, `Get`, `Subscribe`, `Unsubscribe`) has its own explicit
    /// arm — so there is no `ContractRequest` value constructible today that
    /// actually lands in this catch-all (it exists only for a stdlib bump
    /// that adds a variant this build predates). The
    /// behavioral test above exercises the SAME bug shape (silently falling
    /// through to `Ok(None)`) via the sibling outer catch-all, which IS
    /// reachable with a real value.
    ///
    /// The invariant: the arm must `return Err(...)`, not merely log and
    /// fall through.
    #[test]
    fn contract_request_catch_all_returns_error_not_silence() {
        let src = include_str!("client_events.rs");
        let start = src
            .find("\"Unsupported contract operation\"")
            .expect("`Unsupported contract operation` log message not found");
        let after = &src[start..];
        let end = after
            .find("ClientRequest::DelegateOp(req) => {")
            .expect("the arm is bounded by the following ClientRequest::DelegateOp arm");
        let arm = &after[..end];

        assert!(
            arm.contains("return Err("),
            "the ContractRequest catch-all must return an error to the \
             client, not merely log and fall through to `Ok(None)` — a \
             client whose request lands here would wait forever with no \
             response. Arm content: {arm:?}"
        );
    }
}

/// Unit tests for `delegate_request_outcome`, the mapping `process_open_request`
/// uses to turn the contract handler's response to a client `DelegateRequest`
/// into either the values to return or the `Error` to propagate. These drive
/// the function directly — no `OpManager` needed — so the #5263 fix (a
/// genuine delegate execution failure reaches the client as `Err`, not an
/// empty `Ok`) is covered at the exact layer the client actually sees.
#[cfg(test)]
mod delegate_request_outcome_tests {
    use super::*;
    use freenet_stdlib::prelude::ApplicationMessage;

    fn key() -> DelegateKey {
        DelegateKey::new([3u8; 32], CodeHash::new([0u8; 32]))
    }

    /// #5727: a missing delegate reaches a network-mode client as the typed
    /// `RequestError::DelegateError(DelegateError::Missing(key))`, the answer
    /// `freenet local` gives, not as an `OperationError` string and not as an
    /// empty success. Drives both steps the loop in `client_event_handling`
    /// takes: `delegate_request_outcome` then `typed_delegate_client_error`.
    #[test]
    fn missing_delegate_reaches_the_client_as_typed_missing() {
        use freenet_stdlib::client_api::{DelegateError, RequestError};
        let exec_err = crate::contract::ExecutorError::request(DelegateError::Missing(key()));
        let err = delegate_request_outcome(
            Ok(ContractHandlerEvent::DelegateResponse(Err(exec_err))),
            ClientId::next(),
            RequestId::new(),
            &key(),
            Some("ApplicationMessages"),
        )
        .expect_err("a missing delegate must not be answered as a success");
        let client_err = typed_delegate_client_error(err)
            .expect("a missing-delegate error must stay typed for the client");
        let ErrorKind::RequestError(RequestError::DelegateError(DelegateError::Missing(k))) =
            client_err.kind()
        else {
            panic!(
                "expected RequestError(DelegateError::Missing), got {:?}",
                client_err.kind()
            );
        };
        assert_eq!(k, &key(), "Missing must name the requested delegate");
    }

    /// The refusal of a request whose params do not derive the delegate key
    /// reaches a network-mode client typed, as it does on `freenet local`:
    /// `RequestError::DelegateError(DelegateError::ExecutionError(..))` with
    /// the refusal text (pinned as a literal), not an `OperationError` string.
    /// The send path treats it as routine (debug), and a delegate's own
    /// execution error with other text is not.
    ///
    /// FALSIFY by dropping `is_params_mismatch()` from
    /// `typed_delegate_client_error`: the refusal is flattened and this fails.
    #[test]
    fn params_mismatch_refusal_reaches_the_client_typed() {
        use freenet_stdlib::client_api::{DelegateError, RequestError};
        let exec_err = crate::contract::ExecutorError::test_params_mismatch(key());
        let err = delegate_request_outcome(
            Ok(ContractHandlerEvent::DelegateResponse(Err(exec_err))),
            ClientId::next(),
            RequestId::new(),
            &key(),
            Some("ApplicationMessages"),
        )
        .expect_err("a refused request must not be answered as a success");
        let client_err = typed_delegate_client_error(err)
            .expect("the params-mismatch refusal must stay typed for the client");
        let ErrorKind::RequestError(RequestError::DelegateError(DelegateError::ExecutionError(
            msg,
        ))) = client_err.kind()
        else {
            panic!(
                "expected RequestError(DelegateError::ExecutionError), got {:?}",
                client_err.kind()
            );
        };
        assert_eq!(
            msg.as_ref(),
            format!(
                "delegate request parameters do not match the delegate key {}",
                key()
            )
        );
        assert!(is_routine_delegate_client_error(&client_err));

        // A delegate's own typed execution error is not retyped by this path.
        let own = Error::Executor(crate::contract::ExecutorError::request(
            DelegateError::ExecutionError("trap".into()),
        ));
        assert!(matches!(
            typed_delegate_client_error(own),
            Err(Error::Executor(_))
        ));
    }

    /// Classification check (#5727): only the typed missing-delegate and
    /// delegate-refusal variants match `is_routine_delegate_client_error`, not
    /// generic execution or operation-error text.
    #[test]
    fn only_typed_missing_is_treated_as_routine_by_the_send_path() {
        use freenet_stdlib::client_api::{DelegateError, RequestError};
        let missing: ClientError =
            ErrorKind::RequestError(RequestError::DelegateError(DelegateError::Missing(key())))
                .into();
        assert!(is_routine_delegate_client_error(&missing));
        let exec: ClientError = ErrorKind::RequestError(RequestError::DelegateError(
            DelegateError::ExecutionError("trap".into()),
        ))
        .into();
        assert!(!is_routine_delegate_client_error(&exec));
        let op: ClientError = ErrorKind::OperationError {
            cause: "missing delegate".into(),
        }
        .into();
        assert!(
            !is_routine_delegate_client_error(&op),
            "must match the typed variant, not text that mentions it"
        );
    }

    /// The narrowness of the above: any OTHER error keeps its current path to
    /// the generic `OperationError` flattening. A mutation that typed every
    /// executor error (or every error) would change what existing clients see
    /// for unrelated failures.
    #[test]
    fn non_missing_errors_are_not_retyped() {
        use freenet_stdlib::client_api::DelegateError;
        let generic = Error::Executor(crate::contract::ExecutorError::other(anyhow::anyhow!(
            "boom"
        )));
        assert!(
            matches!(
                typed_delegate_client_error(generic),
                Err(Error::Executor(_))
            ),
            "a generic executor error must be handed back unchanged"
        );
        let exec_failure = Error::Executor(crate::contract::ExecutorError::request(
            DelegateError::ExecutionError("trap".into()),
        ));
        assert!(
            matches!(
                typed_delegate_client_error(exec_failure),
                Err(Error::Executor(_))
            ),
            "a typed delegate EXECUTION error is not a missing delegate and keeps \
             its current shape"
        );
        assert!(
            matches!(
                typed_delegate_client_error(Error::EmptyRing),
                Err(Error::EmptyRing)
            ),
            "a non-executor error must be handed back unchanged"
        );
    }

    #[test]
    fn delegate_origin_for_request_classifies_delegate_and_non_delegate_ops() {
        use freenet_stdlib::client_api::{ContractRequest, DelegateRequest, NodeQuery};
        use freenet_stdlib::prelude::{
            ContractInstanceId, Delegate, DelegateCode, DelegateContainer, DelegateWasmAPIVersion,
            Parameters,
        };

        let code = DelegateCode::from(vec![1u8, 2, 3, 4]);
        let params = Parameters::from(vec![5u8]);
        let container =
            DelegateContainer::Wasm(DelegateWasmAPIVersion::V1(Delegate::from((&code, &params))));
        let key = container.key().clone();
        let expected_bytes: [u8; 32] = key.bytes().try_into().unwrap();

        let app_req = ClientRequest::DelegateOp(DelegateRequest::ApplicationMessages {
            key: key.clone(),
            params: Parameters::from(vec![]),
            inbound: vec![],
        });
        assert_eq!(
            delegate_origin_for_request(&app_req),
            Some((expected_bytes, false))
        );

        let unreg_req = ClientRequest::DelegateOp(DelegateRequest::UnregisterDelegate(key.clone()));
        assert_eq!(
            delegate_origin_for_request(&unreg_req),
            Some((expected_bytes, false))
        );

        let reg_req = ClientRequest::DelegateOp(DelegateRequest::RegisterDelegate {
            delegate: container,
            cipher: [0u8; 32],
            nonce: [0u8; 24],
        });
        assert_eq!(
            delegate_origin_for_request(&reg_req),
            Some((expected_bytes, true))
        );

        let contract_req = ClientRequest::ContractOp(ContractRequest::Get {
            key: ContractInstanceId::new([7u8; 32]),
            return_contract_code: false,
            subscribe: false,
            blocking_subscribe: false,
        });
        assert_eq!(delegate_origin_for_request(&contract_req), None);

        let query_req = ClientRequest::NodeQueries(NodeQuery::ConnectedPeers);
        assert_eq!(delegate_origin_for_request(&query_req), None);
    }

    #[test]
    fn genuine_execution_failure_becomes_executor_error() {
        let exec_err = crate::contract::ExecutorError::other(anyhow::anyhow!(
            "missing message origin for message type: \"application message\""
        ));
        let res = delegate_request_outcome(
            Ok(ContractHandlerEvent::DelegateResponse(Err(exec_err))),
            ClientId::next(),
            RequestId::new(),
            &key(),
            None,
        );
        assert!(
            matches!(res, Err(Error::Executor(_))),
            "a genuine delegate execution failure must reach the client as \
             Err(Error::Executor(_)), not a fake success (#5263); got {res:?}"
        );
    }

    /// The success arm must return the delegate's OWN values, not merely
    /// something that is not an error.
    ///
    /// Passing only `vec![]` here would be vacuous: a mutation to
    /// `Ok(_) => Ok(vec![])` discards every outbound message the delegate
    /// produced and an emptiness-only assertion still passes. So this drives a
    /// non-empty payload and asserts it arrives verbatim. `OutboundDelegateMsg`
    /// is not `PartialEq`, hence the match on the payload rather than
    /// `assert_eq!` on the Vec.
    #[test]
    fn successful_execution_returns_the_values() {
        let payload = vec![7u8, 8, 9];
        let res = delegate_request_outcome(
            Ok(ContractHandlerEvent::DelegateResponse(Ok(vec![
                OutboundDelegateMsg::ApplicationMessage(ApplicationMessage::new(payload.clone())),
            ]))),
            ClientId::next(),
            RequestId::new(),
            &key(),
            Some("ApplicationMessages"),
        );
        let values = res.expect("a successful response must not be an error");
        assert_eq!(
            values.len(),
            1,
            "the delegate's outbound messages must be returned, not dropped"
        );
        // `let ... else` rather than a `match` with a catch-all: this crate
        // denies `clippy::wildcard_enum_match_arm`, and spelling out all seven
        // sibling variants here would need editing every time one is added,
        // for no gain -- the test only cares about the one it asked for.
        let OutboundDelegateMsg::ApplicationMessage(msg) = &values[0] else {
            panic!("expected the ApplicationMessage back, got {:?}", values[0]);
        };
        assert_eq!(
            msg.payload, payload,
            "the payload must arrive verbatim; a success arm that substitutes \
             its own value is the mutation this pins"
        );
    }

    /// The companion to the above, and the one closest to #5263: a delegate
    /// that legitimately produces NO outbound messages is still a SUCCESS.
    /// This is the regression this PR could most plausibly cause — turning a
    /// legitimate no-op response into a client-visible error.
    #[test]
    fn genuinely_empty_success_stays_ok() {
        let res = delegate_request_outcome(
            Ok(ContractHandlerEvent::DelegateResponse(Ok(vec![]))),
            ClientId::next(),
            RequestId::new(),
            &key(),
            Some("ApplicationMessages"),
        );
        assert!(
            res.expect("an empty but successful response must not be an error")
                .is_empty(),
            "an empty Vec on a genuinely successful response is still correct — \
             only a genuine failure should become Err"
        );
    }

    #[test]
    fn channel_level_contract_error_propagates_as_contract_error() {
        let res = delegate_request_outcome(
            Err(crate::contract::ContractError::NoEvHandlerResponse),
            ClientId::next(),
            RequestId::new(),
            &key(),
            None,
        );
        assert!(
            matches!(res, Err(Error::Contract(_))),
            "a channel-level failure (handler dropped, no response) must \
             surface as Error::Contract; got {res:?}"
        );
    }

    #[test]
    fn unexpected_response_variant_is_reported_as_unexpected_op_state() {
        let res = delegate_request_outcome(
            Ok(ContractHandlerEvent::ExportUserSecretsResponse(Ok(vec![]))),
            ClientId::next(),
            RequestId::new(),
            &key(),
            None,
        );
        assert!(
            matches!(res, Err(Error::Op(OpError::UnexpectedOpState))),
            "a response of the wrong ContractHandlerEvent variant must be \
             reported, not silently accepted; got {res:?}"
        );
    }
}

/// Client `Disconnect` racing in-flight registrations (ANT-2026-VCHSBVO6) and
/// refused subscribing requests leaving transactions registered
/// (ANT-2026-DN7GTB1F). Both drive the real `process_open_request` against a
/// scripted contract handler.
#[cfg(test)]
mod disconnect_and_refusal_tests {
    use std::sync::Arc;

    use freenet_stdlib::client_api::{
        ClientRequest, ContractError as StdContractError, ContractRequest, RequestError,
    };
    use freenet_stdlib::prelude::*;
    use futures::{FutureExt, StreamExt};
    use tokio::sync::mpsc;

    use super::{
        ClientId, ContractHandlerEvent, Error, OpenRequest, process_open_request,
        register_subscription_listener,
    };
    use crate::config::ConfigArgs;
    use crate::contract::{ContractHandlerChannel, SessionMessage, WaitingResolution};
    use crate::dev_tool::OperationMode;
    use crate::node::OpManager;

    struct Harness {
        op_manager: Arc<OpManager>,
        /// Messages the node sends to the session actor.
        session_rx: mpsc::Receiver<SessionMessage>,
        /// The event loop's client-transaction registrations.
        wait_for_event: ContractHandlerChannel<WaitingResolution>,
        /// One `()` per `RegisterSubscriberListener` the handler has received.
        got_rx: mpsc::UnboundedReceiver<()>,
        /// `(key, client_id, user)` of each `RegisterSubscriberListener` received.
        registered_users_rx: mpsc::UnboundedReceiver<(
            ContractInstanceId,
            ClientId,
            Option<crate::wasm_runtime::UserId>,
        )>,
        /// The client of each `ClientDisconnect` the handler has received.
        handler_disconnects: mpsc::UnboundedReceiver<ClientId>,
        /// A gated handler holds its reply until a permit is added.
        go: Arc<tokio::sync::Semaphore>,
        /// Whether the handler finds the contract's state and code.
        has_contract: Arc<std::sync::atomic::AtomicBool>,
        /// Whether the handler also holds unregistrations for a permit.
        hold_unregister: Arc<std::sync::atomic::AtomicBool>,
        /// Signalled when the handler receives an unregistration.
        unregister_received: Arc<tokio::sync::Notify>,
        /// The node events the code under test emits (`ChangeInterests`).
        notifications: crate::node::EventLoopNotificationsReceiver,
        /// Results published to clients through the result router.
        result_rx: mpsc::Receiver<(
            crate::message::Transaction,
            crate::client_events::HostResult,
        )>,
        _guards: Box<dyn std::any::Any>,
    }

    fn contract_key() -> ContractKey {
        ContractKey::from_id_and_code(ContractInstanceId::new([3u8; 32]), CodeHash::new([4u8; 32]))
    }

    fn test_contract() -> ContractContainer {
        ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            Arc::new(ContractCode::from(vec![1u8, 2, 3])),
            Parameters::from(vec![]),
        )))
    }

    /// An `OpManager` over a scripted contract handler: every
    /// `RegisterSubscriberListener` is answered `Ok`, or refused as a
    /// subscription-limit rejection when `refuse` is set, after waiting for a
    /// permit when `gated`.
    async fn harness(id: &str, refuse: bool, gated: bool, has_contract: bool) -> Harness {
        let config_args = ConfigArgs {
            id: Some(id.to_string()),
            mode: Some(OperationMode::Local),
            ..Default::default()
        };
        let mut node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        node_config.own_addr = Some("127.0.0.1:31337".parse().unwrap());

        let (notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (mut ops_ch_channel, mut ch_channel, wait_for_event) =
            crate::contract::contract_handler_channel();
        let (session_tx, session_rx) = mpsc::channel(64);
        ops_ch_channel.with_session_adapter(session_tx);
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, result_router_rx) = mpsc::channel(100);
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
            .peer_ready
            .store(true, std::sync::atomic::Ordering::SeqCst);

        let (got_tx, got_rx) = mpsc::unbounded_channel();
        let (registered_users_tx, registered_users_rx) = mpsc::unbounded_channel();
        let (disconnect_tx, handler_disconnects) = mpsc::unbounded_channel();
        let go = Arc::new(tokio::sync::Semaphore::new(0));
        let handler_go = go.clone();
        let has_contract = Arc::new(std::sync::atomic::AtomicBool::new(has_contract));
        let handler_has_contract = has_contract.clone();
        let hold_unregister = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let handler_hold_unregister = hold_unregister.clone();
        let unregister_received = Arc::new(tokio::sync::Notify::new());
        let handler_unregister_received = unregister_received.clone();
        tokio::spawn(async move {
            // Listeners registered so far, so an unregister can report whether
            // there was one, as the executor does.
            let mut listeners = std::collections::HashSet::new();
            while let Ok((event_id, ev, _priority)) = ch_channel.recv_from_sender().await {
                if let ContractHandlerEvent::ClientDisconnect { client_id } = ev {
                    listeners.retain(|(_, client)| *client != client_id);
                    disconnect_tx.send(client_id).ok();
                    continue;
                }
                if let ContractHandlerEvent::UnregisterSubscriberListener { key, client_id } = ev {
                    handler_unregister_received.notify_one();
                    if handler_hold_unregister.load(std::sync::atomic::Ordering::SeqCst) {
                        handler_go.acquire().await.expect("semaphore open").forget();
                    }
                    let was_subscribed = listeners.remove(&(key, client_id));
                    ch_channel
                        .send_to_sender(
                            event_id,
                            ContractHandlerEvent::UnregisterSubscriberListenerResponse {
                                was_subscribed,
                            },
                        )
                        .await
                        .ok();
                    continue;
                }
                if let ContractHandlerEvent::GetQuery { .. } = ev {
                    let has_contract =
                        handler_has_contract.load(std::sync::atomic::Ordering::SeqCst);
                    let found_key = has_contract.then(contract_key);
                    let response = if has_contract {
                        Ok(crate::contract::StoreResponse {
                            state: Some(WrappedState::new(vec![1u8])),
                            contract: Some(test_contract()),
                        })
                    } else {
                        Ok(crate::contract::StoreResponse {
                            state: None,
                            contract: None,
                        })
                    };
                    ch_channel
                        .send_to_sender(
                            event_id,
                            ContractHandlerEvent::GetResponse {
                                key: found_key,
                                response,
                            },
                        )
                        .await
                        .ok();
                } else if let ContractHandlerEvent::RegisterSubscriberListener {
                    key,
                    client_id,
                    user,
                    ..
                } = ev
                {
                    got_tx.send(()).ok();
                    registered_users_tx.send((key, client_id, user)).ok();
                    if !refuse {
                        listeners.insert((key, client_id));
                    }
                    if gated {
                        handler_go.acquire().await.expect("semaphore open").forget();
                    }
                    let result = if refuse {
                        Err(Box::new(RequestError::ContractError(
                            StdContractError::Subscribe {
                                key: contract_key(),
                                cause: "per-client subscription limit (500) reached".into(),
                            },
                        )))
                    } else {
                        Ok(())
                    };
                    ch_channel
                        .send_to_sender(
                            event_id,
                            ContractHandlerEvent::RegisterSubscriberListenerResponse { result },
                        )
                        .await
                        .ok();
                }
            }
        });

        Harness {
            op_manager,
            session_rx,
            wait_for_event,
            got_rx,
            registered_users_rx,
            handler_disconnects,
            go,
            has_contract,
            hold_unregister,
            unregister_received,
            result_rx: result_router_rx,
            notifications: notification_rx,
            _guards: Box::new(task_monitor),
        }
    }

    fn disconnect(client: ClientId) -> OpenRequest<'static> {
        OpenRequest::new(client, Box::new(ClientRequest::Disconnect { cause: None }))
    }

    fn drain(rx: &mut mpsc::Receiver<SessionMessage>) -> Vec<SessionMessage> {
        std::iter::from_fn(|| rx.try_recv().ok()).collect()
    }

    /// A subscription registered by a request that was still in flight when its
    /// client's `Disconnect` was handled must not stay behind: nothing would
    /// ever remove it, and 256 of them fill the contract's subscriber slots.
    #[tokio::test(flavor = "current_thread")]
    async fn subscription_registered_during_a_disconnect_is_removed() {
        let mut h = harness("disconnect-race-in-flight", false, true, false).await;
        let instance_id = *contract_key().id();
        let client = ClientId::next();
        let (listener, _listener_rx) = mpsc::channel(1);

        let op_manager = h.op_manager.clone();
        let registration = tokio::spawn(async move {
            register_subscription_listener(&op_manager, instance_id, client, listener, None, "GET")
                .await
        });
        // The handler holds the registration; now the client disconnects.
        h.got_rx
            .recv()
            .await
            .expect("handler received the listener");
        process_open_request(disconnect(client), h.op_manager.clone(), None)
            .await
            .await
            .expect("disconnect is handled");
        h.go.add_permits(1);
        let attempt = registration.await.unwrap().expect("registration returns");
        assert!(attempt.is_none(), "the client is gone");

        assert!(
            !h.op_manager.ring.has_client_subscriptions(&contract_key()),
            "a subscription registered after the client's disconnect leaked"
        );
    }

    /// A request that arrives after its client's `Disconnect` registers nothing.
    #[tokio::test(flavor = "current_thread")]
    async fn disconnected_client_registers_no_listener() {
        let mut h = harness("disconnect-race-after", false, false, false).await;
        let instance_id = *contract_key().id();
        let client = ClientId::next();
        process_open_request(disconnect(client), h.op_manager.clone(), None)
            .await
            .await
            .expect("disconnect is handled");

        let (listener, _listener_rx) = mpsc::channel(1);
        let attempt = register_subscription_listener(
            &h.op_manager,
            instance_id,
            client,
            listener,
            None,
            "PUT",
        )
        .await
        .expect("registration returns");
        assert!(attempt.is_none(), "the client is gone");

        assert!(
            h.got_rx.try_recv().is_err(),
            "the handler was asked to register"
        );
        assert!(!h.op_manager.ring.has_client_subscriptions(&contract_key()));
    }

    fn unsubscribe(client: ClientId) -> OpenRequest<'static> {
        OpenRequest::new(
            client,
            Box::new(ClientRequest::ContractOp(ContractRequest::Unsubscribe {
                key: *contract_key().id(),
            })),
        )
    }

    async fn unsubscribe_was_subscribed(h: &Harness, client: ClientId) -> bool {
        match process_open_request(unsubscribe(client), h.op_manager.clone(), None)
            .await
            .await
        {
            Ok(Some(either::Either::Left(crate::message::QueryResult::UnsubscribeResult {
                instance_id,
                was_subscribed,
            }))) => {
                assert_eq!(instance_id, *contract_key().id());
                was_subscribed
            }
            other => panic!("expected an UnsubscribeResult, got {other:?}"),
        }
    }

    /// A client's `Unsubscribe` removes its own subscription to the contract
    /// and no one else's, answers whether it was subscribed, and treats a
    /// repeat as a no-op rather than an error (#6685).
    #[tokio::test(flavor = "current_thread")]
    async fn unsubscribe_removes_only_that_clients_subscription() {
        let h = harness("unsubscribe-one-client", false, false, false).await;
        let instance_id = *contract_key().id();
        let leaving = ClientId::next();
        let staying = ClientId::next();
        // A completed subscribe records the contract in the ring
        // (`ring.subscribe`); that is how unsubscribe resolves the full key.
        h.op_manager.ring.subscribe(contract_key());
        let mut listeners = Vec::new();
        for client in [leaving, staying] {
            let (listener, listener_rx) = mpsc::channel(1);
            register_subscription_listener(
                &h.op_manager,
                instance_id,
                client,
                listener,
                None,
                "GET",
            )
            .await
            .expect("registration returns")
            .expect("client is connected")
            .settle(true)
            .await;
            listeners.push(listener_rx);
            complete_client_subscribe(&h).await;
        }

        assert!(unsubscribe_was_subscribed(&h, leaving).await);
        assert!(
            h.op_manager.ring.has_client_subscriptions(&contract_key()),
            "the other client's subscription must survive"
        );
        assert!(
            h.op_manager
                .interest_manager
                .has_local_interest(&contract_key()),
            "the other client's local interest must survive"
        );

        assert!(
            !unsubscribe_was_subscribed(&h, leaving).await,
            "a repeated unsubscribe reports that nothing was subscribed"
        );
        assert!(h.op_manager.ring.has_client_subscriptions(&contract_key()));
        assert!(
            h.op_manager
                .interest_manager
                .has_local_interest(&contract_key()),
            "a repeated unsubscribe must not release interest a second time"
        );

        assert!(unsubscribe_was_subscribed(&h, staying).await);
        assert!(
            !h.op_manager.ring.has_client_subscriptions(&contract_key()),
            "the last client's unsubscribe leaves no local subscription"
        );
        assert!(
            !h.op_manager
                .interest_manager
                .has_local_interest(&contract_key()),
            "the last client's unsubscribe releases the node's local interest"
        );
    }

    /// What a client's subscribe op does to local interest when it completes
    /// (`subscribe.rs`, `InterestOwner::Clients`).
    async fn complete_client_subscribe(h: &Harness) {
        crate::operations::subscribe::take_subscribe_interest(
            &h.op_manager,
            contract_key(),
            crate::operations::subscribe::InterestOwner::Clients,
            false,
        )
        .await;
    }

    async fn register(h: &Harness, client: ClientId) -> mpsc::Receiver<super::HostNotification> {
        let (listener, listener_rx) = mpsc::channel(1);
        register_subscription_listener(
            &h.op_manager,
            *contract_key().id(),
            client,
            listener,
            None,
            "GET",
        )
        .await
        .expect("registration returns")
        .expect("client is connected")
        .settle(true)
        .await;
        listener_rx
    }

    fn has_local_interest(h: &Harness) -> bool {
        h.op_manager
            .interest_manager
            .has_local_interest(&contract_key())
    }

    /// A client that subscribes to a contract twice (a GET with `subscribe`,
    /// then a Subscribe) and unsubscribes once leaves no local interest: the
    /// node takes one refcount for its clients, not one per completed op.
    #[tokio::test(flavor = "current_thread")]
    async fn unsubscribe_after_a_repeated_subscribe_releases_interest() {
        let h = harness("unsubscribe-after-resubscribe", false, false, false).await;
        h.op_manager.ring.subscribe(contract_key());
        let client = ClientId::next();
        let _first = register(&h, client).await;
        complete_client_subscribe(&h).await;
        let _second = register(&h, client).await;
        complete_client_subscribe(&h).await;
        assert!(has_local_interest(&h));

        assert!(unsubscribe_was_subscribed(&h, client).await);
        assert!(
            !has_local_interest(&h),
            "a repeated subscribe must not leave a refcount the unsubscribe \
             cannot release"
        );
    }

    /// An unsubscribe that lands before the client's subscribe op completes
    /// leaves no interest behind once it does complete.
    #[tokio::test(flavor = "current_thread")]
    async fn unsubscribe_before_the_subscribe_completes_leaves_no_interest() {
        let h = harness("unsubscribe-before-completion", false, false, false).await;
        h.op_manager.ring.subscribe(contract_key());
        let client = ClientId::next();
        let _listener = register(&h, client).await;

        assert!(unsubscribe_was_subscribed(&h, client).await);
        complete_client_subscribe(&h).await;
        assert!(
            !has_local_interest(&h),
            "a subscribe completing for a client that already left must not \
             take interest no one will release"
        );
    }

    /// A client whose subscribe never took interest (it failed, or had not
    /// completed) cannot release a refcount another holder took.
    #[tokio::test(flavor = "current_thread")]
    async fn unsubscribe_without_taken_interest_keeps_another_holders_interest() {
        let h = harness("unsubscribe-other-holder", false, false, false).await;
        h.op_manager.ring.subscribe(contract_key());
        // Another holder, as a delegate subscription takes it.
        crate::operations::subscribe::take_subscribe_interest(
            &h.op_manager,
            contract_key(),
            crate::operations::subscribe::InterestOwner::Delegate,
            false,
        )
        .await;
        let client = ClientId::next();
        let _listener = register(&h, client).await;

        assert!(unsubscribe_was_subscribed(&h, client).await);
        assert!(
            has_local_interest(&h),
            "the client's unsubscribe released a refcount it never took"
        );
    }

    /// The take a renewal's completion performs: for a client registered
    /// without the clients' refcount (its GET or PUT succeeded, the subscribe
    /// child failed and a renewal established the upstream) it takes it; for a delegate it takes
    /// nothing, because that refcount is not idempotent. Calls the helper the
    /// renewal paths use; that they call it as the clients' owner is
    /// source-pinned in `client_interest_has_one_taker_and_one_releaser`.
    #[tokio::test(flavor = "current_thread")]
    async fn a_renewal_takes_a_registered_clients_missing_interest() {
        let h = harness("renewal-takes-interest", false, false, false).await;
        h.op_manager.ring.subscribe(contract_key());
        let client = ClientId::next();
        let _listener = register(&h, client).await;
        assert!(!has_local_interest(&h));

        crate::operations::subscribe::take_subscribe_interest(
            &h.op_manager,
            contract_key(),
            crate::operations::subscribe::InterestOwner::Delegate,
            true,
        )
        .await;
        assert!(
            !has_local_interest(&h),
            "a delegate renewal took a refcount"
        );

        crate::operations::subscribe::take_subscribe_interest(
            &h.op_manager,
            contract_key(),
            crate::operations::subscribe::InterestOwner::Clients,
            true,
        )
        .await;
        assert!(has_local_interest(&h));
        assert!(unsubscribe_was_subscribed(&h, client).await);
        assert!(!has_local_interest(&h));
    }

    /// A GET with `subscribe: true` answered from a contract the node already
    /// receives updates for starts no subscribe op, so it takes the clients'
    /// refcount itself, and the client's unsubscribe releases it.
    #[tokio::test(flavor = "current_thread")]
    async fn subscribing_local_get_on_a_subscribed_contract_takes_interest() {
        let h = harness("local-get-subscribed", false, false, true).await;
        h.op_manager.ring.subscribe(contract_key());
        let client = ClientId::next();
        let (listener, _listener_rx) = mpsc::channel(1);
        let mut request = OpenRequest::new(
            client,
            Box::new(ClientRequest::ContractOp(ContractRequest::Get {
                key: *contract_key().id(),
                return_contract_code: false,
                subscribe: true,
                blocking_subscribe: false,
            })),
        );
        request.notification_channel = Some(listener);
        let outcome = process_open_request(request, h.op_manager.clone(), None)
            .await
            .await;
        assert!(
            matches!(
                outcome,
                Ok(Some(either::Either::Left(
                    crate::message::QueryResult::GetResult { .. }
                )))
            ),
            "expected a locally served GET, got {outcome:?}"
        );
        assert!(h.op_manager.ring.has_client_subscriptions(&contract_key()));
        assert!(
            has_local_interest(&h),
            "a subscribed client with no op to complete took no interest"
        );

        assert!(unsubscribe_was_subscribed(&h, client).await);
        assert!(!has_local_interest(&h));
    }

    /// Contract `n` of the multi-contract tests (`contract_key` is 3).
    fn nth_key(n: u8) -> ContractKey {
        ContractKey::from_id_and_code(ContractInstanceId::new([n; 32]), CodeHash::new([4u8; 32]))
    }

    /// The `removed` lists of the `ChangeInterests` broadcasts emitted so far.
    fn interest_removals(h: &mut Harness) -> Vec<Vec<u32>> {
        let mut removals = Vec::new();
        while let Ok(event) = h.notifications.notifications_receiver.try_recv() {
            if let either::Either::Right(crate::message::NodeEvent::BroadcastChangeInterests {
                removed,
                ..
            }) = event
            {
                if !removed.is_empty() {
                    removals.push(removed);
                }
            }
        }
        removals
    }

    /// A disconnect releases interest in every contract the client was the
    /// last holder of, keeps it where another client remains, and tells
    /// neighbours in ONE `ChangeInterests`: a client can hold 500
    /// subscriptions, and one event each would burst the event loop's channel.
    #[tokio::test(flavor = "current_thread")]
    async fn disconnect_releases_each_last_held_contract_in_one_broadcast() {
        let mut h = harness("disconnect-batches-broadcast", false, false, false).await;
        let (only_a, only_b, shared) = (nth_key(10), nth_key(11), nth_key(12));
        let leaving = ClientId::next();
        let staying = ClientId::next();
        let mut listeners = Vec::new();
        for (key, clients) in [
            (only_a, vec![leaving]),
            (only_b, vec![leaving]),
            (shared, vec![leaving, staying]),
        ] {
            h.op_manager.ring.subscribe(key);
            for client in clients {
                let (listener, listener_rx) = mpsc::channel(1);
                listeners.push(listener_rx);
                register_subscription_listener(
                    &h.op_manager,
                    *key.id(),
                    client,
                    listener,
                    None,
                    "GET",
                )
                .await
                .expect("registration returns")
                .expect("client is connected")
                .settle(true)
                .await;
                crate::operations::subscribe::take_subscribe_interest(
                    &h.op_manager,
                    key,
                    crate::operations::subscribe::InterestOwner::Clients,
                    false,
                )
                .await;
            }
        }
        let interested =
            |h: &Harness, key: &ContractKey| h.op_manager.interest_manager.has_local_interest(key);
        assert!(interested(&h, &only_a) && interested(&h, &only_b) && interested(&h, &shared));
        interest_removals(&mut h);

        process_open_request(disconnect(leaving), h.op_manager.clone(), None)
            .await
            .await
            .expect("disconnect is handled");

        assert!(!interested(&h, &only_a));
        assert!(!interested(&h, &only_b));
        assert!(
            interested(&h, &shared),
            "the staying client's interest was released"
        );
        let mut removals = interest_removals(&mut h);
        assert_eq!(
            removals.len(),
            1,
            "one broadcast per disconnect: {removals:?}"
        );
        let mut removed = removals.remove(0);
        removed.sort_unstable();
        let mut expected = vec![
            crate::ring::interest::contract_hash(&only_a),
            crate::ring::interest::contract_hash(&only_b),
        ];
        expected.sort_unstable();
        assert_eq!(removed, expected);
    }

    /// A client's `Unsubscribe` that loses the node's interest tells
    /// neighbours; one that leaves another client's interest says nothing.
    #[tokio::test(flavor = "current_thread")]
    async fn unsubscribe_broadcasts_only_lost_interest() {
        let mut h = harness("unsubscribe-broadcasts", false, false, false).await;
        h.op_manager.ring.subscribe(contract_key());
        let (first, second) = (ClientId::next(), ClientId::next());
        let _first = register(&h, first).await;
        complete_client_subscribe(&h).await;
        let _second = register(&h, second).await;
        interest_removals(&mut h);

        assert!(unsubscribe_was_subscribed(&h, first).await);
        assert!(interest_removals(&mut h).is_empty());
        assert!(unsubscribe_was_subscribed(&h, second).await);
        assert_eq!(
            interest_removals(&mut h),
            vec![vec![crate::ring::interest::contract_hash(&contract_key())]]
        );
    }

    /// A client's disconnect, through the real sweep, releases the clients'
    /// refcount it was the last holder of.
    #[tokio::test(flavor = "current_thread")]
    async fn disconnect_of_the_last_client_releases_interest() {
        let h = harness("disconnect-releases-interest", false, false, false).await;
        h.op_manager.ring.subscribe(contract_key());
        let client = ClientId::next();
        let _listener = register(&h, client).await;
        complete_client_subscribe(&h).await;
        assert!(has_local_interest(&h));

        process_open_request(disconnect(client), h.op_manager.clone(), None)
            .await
            .await
            .expect("disconnect is handled");
        assert!(!h.op_manager.ring.has_client_subscriptions(&contract_key()));
        assert!(!has_local_interest(&h));
    }

    /// Regression for #6070: a client that reconnects over and over (a page
    /// being reloaded), each time as a new `ClientId`, leaves no subscription
    /// or interest in the ring, and the contract handler is told to drop each
    /// one's notification channel.
    #[tokio::test(flavor = "current_thread")]
    async fn repeated_reconnects_leave_no_subscriptions() {
        let mut h = harness("reconnects-leave-nothing", false, false, false).await;
        for cycle in 0..16 {
            h.op_manager.ring.subscribe(contract_key());
            let client = ClientId::next();
            let _listener = register(&h, client).await;
            complete_client_subscribe(&h).await;
            assert!(
                h.op_manager.ring.has_client_subscriptions(&contract_key())
                    && has_local_interest(&h),
                "cycle {cycle}: the client must be subscribed while connected"
            );

            process_open_request(disconnect(client), h.op_manager.clone(), None)
                .await
                .await
                .expect("disconnect is handled");
            assert!(
                !h.op_manager.ring.has_client_subscriptions(&contract_key()),
                "cycle {cycle}: stale client subscription"
            );
            assert!(!has_local_interest(&h), "cycle {cycle}: stale interest");
            let told = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                h.handler_disconnects.recv(),
            )
            .await
            .expect("the contract handler was never told of the disconnect");
            assert_eq!(told, Some(client), "cycle {cycle}");
        }
    }

    /// An `Unsubscribe` issued while the same client's registration is still
    /// in flight leaves no subscription in either the executor or the ring,
    /// and the per-(client, contract) lock entry is gone afterwards. The
    /// scripted handler answers one event at a time and neither side awaits
    /// between its executor and ring steps, so this cannot force the
    /// interleaving the lock prevents on a multi-threaded runtime; the lock's
    /// acquisition is pinned in `client_interest_has_one_taker_and_one_releaser`.
    #[tokio::test(flavor = "current_thread")]
    async fn unsubscribe_after_an_in_flight_registration_leaves_no_subscription() {
        let mut h = harness("unsubscribe-waits-registration", false, true, false).await;
        h.op_manager.ring.subscribe(contract_key());
        let instance_id = *contract_key().id();
        let client = ClientId::next();
        let (listener, _listener_rx) = mpsc::channel(1);
        let op_manager = h.op_manager.clone();
        let registration = tokio::spawn(async move {
            register_subscription_listener(&op_manager, instance_id, client, listener, None, "GET")
                .await
        });
        h.got_rx
            .recv()
            .await
            .expect("handler received the listener");

        let unsubscribe = tokio::spawn(
            process_open_request(unsubscribe(client), h.op_manager.clone(), None).await,
        );
        h.go.add_permits(1);
        // Held to the end: only the unsubscribe may remove the subscription.
        let _attempt = registration.await.unwrap().expect("registration returns");
        match unsubscribe.await.expect("unsubscribe task") {
            Ok(Some(either::Either::Left(crate::message::QueryResult::UnsubscribeResult {
                was_subscribed,
                ..
            }))) => assert!(was_subscribed),
            other => panic!("expected an UnsubscribeResult, got {other:?}"),
        }
        assert!(
            !h.op_manager.ring.has_client_subscriptions(&contract_key()),
            "the registration outlived the unsubscribe that followed it"
        );
        assert!(
            !super::SUBSCRIPTION_CHANGE_LOCKS.contains_key(&(client, instance_id)),
            "the per-(client, contract) lock outlived its holders"
        );
    }

    /// Unsubscribing from a contract the client never subscribed to is a
    /// successful no-op, not an error.
    #[tokio::test(flavor = "current_thread")]
    async fn unsubscribe_without_a_subscription_is_not_an_error() {
        let h = harness("unsubscribe-never-subscribed", false, false, false).await;
        assert!(!unsubscribe_was_subscribed(&h, ClientId::next()).await);
    }

    /// A client that stays connected still gets its subscription.
    #[tokio::test(flavor = "current_thread")]
    async fn connected_client_keeps_its_subscription() {
        let h = harness("disconnect-race-control", false, false, false).await;
        let instance_id = *contract_key().id();
        let client = ClientId::next();
        let (listener, _listener_rx) = mpsc::channel(1);
        register_subscription_listener(&h.op_manager, instance_id, client, listener, None, "GET")
            .await
            .expect("registration returns")
            .expect("client is connected")
            .settle(true)
            .await;
        assert!(h.op_manager.ring.has_client_subscriptions(&contract_key()));
    }

    /// Hosted-mode `OpenRequest`s forward `request.user_context`'s `UserId`
    /// into `ContractHandlerEvent::RegisterSubscriberListener` so the executor
    /// applies the hosted per-contract (4096) and per-user (256) subscriber caps.
    #[tokio::test(flavor = "current_thread")]
    async fn hosted_subscribe_and_local_get_forward_user_id_to_contract_handler() {
        let mut h = harness("hosted-user-id-forwarding", false, false, true).await;
        let key = contract_key();
        let instance_id = *key.id();
        h.op_manager.ring.subscribe(key);

        let user_ctx = crate::wasm_runtime::UserSecretContext::from_token(b"hosted-sub-token");
        let expected_user = *user_ctx.user_id();

        // 1. ContractRequest::Subscribe with user_context
        let sub_client = ClientId::next();
        let (sub_tx, _sub_rx) = mpsc::channel(1);
        let sub_req = OpenRequest::new(
            sub_client,
            Box::new(ClientRequest::ContractOp(ContractRequest::Subscribe {
                key: instance_id,
                summary: None,
            })),
        )
        .with_notification(sub_tx)
        .with_user_context(Some(user_ctx.clone()));
        drop(
            process_open_request(sub_req, h.op_manager.clone(), None)
                .await
                .await,
        );
        let (got_key, got_client, got_user) = h
            .registered_users_rx
            .try_recv()
            .expect("Subscribe must send RegisterSubscriberListener");
        assert_eq!(got_key, instance_id);
        assert_eq!(got_client, sub_client);
        assert_eq!(
            got_user,
            Some(expected_user),
            "Subscribe must forward hosted UserId into RegisterSubscriberListener"
        );

        // 2. ContractRequest::Get { subscribe: true } (local hit) with user_context
        let get_client = ClientId::next();
        let (get_tx, _get_rx) = mpsc::channel(1);
        let get_req = OpenRequest::new(
            get_client,
            Box::new(ClientRequest::ContractOp(ContractRequest::Get {
                key: instance_id,
                return_contract_code: false,
                subscribe: true,
                blocking_subscribe: false,
            })),
        )
        .with_notification(get_tx)
        .with_user_context(Some(user_ctx));
        drop(
            process_open_request(get_req, h.op_manager.clone(), None)
                .await
                .await,
        );
        let (got_key, got_client, got_user) = h
            .registered_users_rx
            .try_recv()
            .expect("local GET+subscribe must send RegisterSubscriberListener");
        assert_eq!(got_key, instance_id);
        assert_eq!(got_client, get_client);
        assert_eq!(
            got_user,
            Some(expected_user),
            "GET+subscribe must forward hosted UserId into RegisterSubscriberListener"
        );

        // 3. Non-hosted request (`user_context: None`) forwards `user: None`
        let local_client = ClientId::next();
        let (local_tx, _local_rx) = mpsc::channel(1);
        let local_req = OpenRequest::new(
            local_client,
            Box::new(ClientRequest::ContractOp(ContractRequest::Subscribe {
                key: instance_id,
                summary: None,
            })),
        )
        .with_notification(local_tx);
        drop(
            process_open_request(local_req, h.op_manager.clone(), None)
                .await
                .await,
        );
        let (_, got_client, got_user) = h
            .registered_users_rx
            .try_recv()
            .expect("local Subscribe must send RegisterSubscriberListener");
        assert_eq!(got_client, local_client);
        assert_eq!(got_user, None);
    }

    /// Hosted-mode `Put { subscribe: true }` and network-routed
    /// `Get { subscribe: true }` (when the contract is not held locally) also
    /// forward `request.user_context`'s `UserId` into
    /// `ContractHandlerEvent::RegisterSubscriberListener`, while non-hosted
    /// requests forward `user: None`.
    #[tokio::test(flavor = "current_thread")]
    async fn hosted_put_and_network_get_forward_user_id_to_contract_handler() {
        let mut h = harness("hosted-put-net-get-user-id", false, false, false).await;
        let user_ctx = crate::wasm_runtime::UserSecretContext::from_token(b"hosted-put-get-token");
        let expected_user = *user_ctx.user_id();

        // 1. ContractRequest::Put { subscribe: true } with user_context
        let put_req_body = put_with_params(8, 1, b"hosted-put-sub-user-id");
        let ClientRequest::ContractOp(ContractRequest::Put { contract, .. }) = &put_req_body else {
            unreachable!("put_with_params builds a PUT");
        };
        let put_instance_id = *contract.key().id();
        let put_client = ClientId::next();
        let (put_tx, _put_rx) = mpsc::channel(1);
        let put_req = OpenRequest::new(put_client, Box::new(put_req_body))
            .with_notification(put_tx)
            .with_user_context(Some(user_ctx.clone()));
        drop(
            process_open_request(put_req, h.op_manager.clone(), None)
                .await
                .await,
        );
        let (got_key, got_client, got_user) = h
            .registered_users_rx
            .try_recv()
            .expect("PUT+subscribe must send RegisterSubscriberListener");
        assert_eq!(got_key, put_instance_id);
        assert_eq!(got_client, put_client);
        assert_eq!(
            got_user,
            Some(expected_user),
            "PUT+subscribe must forward hosted UserId into RegisterSubscriberListener"
        );

        // 2. ContractRequest::Get { subscribe: true } (network miss: has_contract=false)
        let get_instance_id = *contract_key().id();
        let get_client = ClientId::next();
        let (get_tx, _get_rx) = mpsc::channel(1);
        let get_req = OpenRequest::new(
            get_client,
            Box::new(ClientRequest::ContractOp(ContractRequest::Get {
                key: get_instance_id,
                return_contract_code: false,
                subscribe: true,
                blocking_subscribe: false,
            })),
        )
        .with_notification(get_tx)
        .with_user_context(Some(user_ctx));
        drop(
            process_open_request(get_req, h.op_manager.clone(), None)
                .await
                .await,
        );
        let (got_key, got_client, got_user) = h
            .registered_users_rx
            .try_recv()
            .expect("network GET+subscribe must send RegisterSubscriberListener");
        assert_eq!(got_key, get_instance_id);
        assert_eq!(got_client, get_client);
        assert_eq!(
            got_user,
            Some(expected_user),
            "network GET+subscribe must forward hosted UserId into RegisterSubscriberListener"
        );

        // 3. Non-hosted PUT+subscribe and network GET+subscribe forward `user: None`
        let local_put_client = ClientId::next();
        let (local_put_tx, _local_put_rx) = mpsc::channel(1);
        let local_put_req = OpenRequest::new(
            local_put_client,
            Box::new(put_with_params(8, 1, b"local-put-sub-user-id")),
        )
        .with_notification(local_put_tx);
        drop(
            process_open_request(local_put_req, h.op_manager.clone(), None)
                .await
                .await,
        );
        let (_, got_client, got_user) = h
            .registered_users_rx
            .try_recv()
            .expect("local PUT+subscribe must send RegisterSubscriberListener");
        assert_eq!(got_client, local_put_client);
        assert_eq!(got_user, None);

        let local_get_client = ClientId::next();
        let (local_get_tx, _local_get_rx) = mpsc::channel(1);
        let local_get_req = OpenRequest::new(
            local_get_client,
            Box::new(ClientRequest::ContractOp(ContractRequest::Get {
                key: get_instance_id,
                return_contract_code: false,
                subscribe: true,
                blocking_subscribe: false,
            })),
        )
        .with_notification(local_get_tx);
        drop(
            process_open_request(local_get_req, h.op_manager.clone(), None)
                .await
                .await,
        );
        let (_, got_client, got_user) = h
            .registered_users_rx
            .try_recv()
            .expect("local network GET+subscribe must send RegisterSubscriberListener");
        assert_eq!(got_client, local_get_client);
        assert_eq!(got_user, None);
    }

    /// The session actor forgets a client's transactions on disconnect; until
    /// now `ClientDisconnect` was never sent outside tests.
    #[tokio::test(flavor = "current_thread")]
    async fn disconnect_tells_the_session_actor() {
        let mut h = harness("disconnect-session-actor", false, false, false).await;
        let client = ClientId::next();
        process_open_request(disconnect(client), h.op_manager.clone(), None)
            .await
            .await
            .expect("disconnect is handled");

        let sent = drain(&mut h.session_rx);
        assert!(
            sent.iter().any(|m| matches!(
                m, SessionMessage::ClientDisconnect { client_id } if *client_id == client
            )),
            "no ClientDisconnect reached the session actor: {sent:?}"
        );
    }

    /// A subscribing PUT refused at the subscription cap must not leave its
    /// transaction registered: no result is ever published for it, so the
    /// session actor (and the event loop) would keep it for good.
    #[tokio::test(flavor = "current_thread")]
    async fn refused_subscribing_put_registers_no_transaction() {
        let mut h = harness("refused-put", true, false, false).await;
        let client = ClientId::next();
        let (listener, _listener_rx) = mpsc::channel(1);
        let contract = test_contract();
        let mut request = OpenRequest::new(
            client,
            Box::new(ClientRequest::ContractOp(ContractRequest::Put {
                contract,
                state: WrappedState::new(vec![1u8]),
                related_contracts: RelatedContracts::default(),
                subscribe: true,
                blocking_subscribe: false,
            })),
        );
        request.notification_channel = Some(listener);

        let result = process_open_request(request, h.op_manager.clone(), None)
            .await
            .await;
        assert!(
            matches!(result, Err(Error::Registration(_))),
            "the refusal must reach the client: {result:?}"
        );

        let sent = drain(&mut h.session_rx);
        assert!(
            sent.iter()
                .all(|m| !matches!(m, SessionMessage::RegisterTransaction { .. })),
            "the session actor was left holding a transaction: {sent:?}"
        );
        assert!(
            h.wait_for_event.next().now_or_never().is_none(),
            "the event loop was left holding a transaction"
        );
    }

    /// Send `request` for `client` with a notification channel, as a WebSocket
    /// client does, and return what the client event loop would get.
    async fn send(
        h: &Harness,
        client: ClientId,
        request: ContractRequest<'static>,
    ) -> Result<(), Error> {
        let (listener, _listener_rx) = mpsc::channel(1);
        let mut request = OpenRequest::new(client, Box::new(ClientRequest::ContractOp(request)));
        request.notification_channel = Some(listener);
        process_open_request(request, h.op_manager.clone(), None)
            .await
            .await
            .map(|_| ())
    }

    fn subscribe_request() -> ContractRequest<'static> {
        ContractRequest::Subscribe {
            key: *contract_key().id(),
            summary: None,
        }
    }

    fn subscribing_get() -> ContractRequest<'static> {
        ContractRequest::Get {
            key: *contract_key().id(),
            return_contract_code: false,
            subscribe: true,
            blocking_subscribe: false,
        }
    }

    fn subscribing_put() -> ContractRequest<'static> {
        ContractRequest::Put {
            contract: test_contract(),
            state: WrappedState::new(vec![1u8]),
            related_contracts: RelatedContracts::default(),
            subscribe: true,
            blocking_subscribe: false,
        }
    }

    /// Close the event loop's channels, so that a network operation fails at
    /// once instead of waiting for a loop this harness does not run.
    fn stop_event_loop(h: &mut Harness) {
        h.notifications = crate::node::event_loop_notification_channel().0;
    }

    async fn next_result(h: &mut Harness) -> crate::client_events::HostResult {
        tokio::time::timeout(std::time::Duration::from_secs(60), h.result_rx.recv())
            .await
            .expect("the client gets a result")
            .expect("result router open")
            .1
    }

    /// Whether `client` still takes up a slot, in the ring or the handler.
    /// Removes the subscription, so ask once.
    async fn holds_slot(h: &Harness, client: ClientId, contract: ContractInstanceId) -> bool {
        let request = OpenRequest::new(
            client,
            Box::new(ClientRequest::ContractOp(ContractRequest::Unsubscribe {
                key: contract,
            })),
        );
        match process_open_request(request, h.op_manager.clone(), None)
            .await
            .await
        {
            Ok(Some(either::Either::Left(crate::message::QueryResult::UnsubscribeResult {
                was_subscribed,
                ..
            }))) => was_subscribed,
            other => panic!("unexpected unsubscribe outcome: {other:?}"),
        }
    }

    /// The result of a failing request started with `hold_unregister` set.
    /// Checks that the client is told only once its slot is free: nothing is
    /// published while the handler holds the removal.
    async fn result_after_removal(
        h: &mut Harness,
        client: ClientId,
        contract: ContractInstanceId,
    ) -> crate::client_events::HostResult {
        tokio::time::timeout(
            std::time::Duration::from_secs(60),
            h.unregister_received.notified(),
        )
        .await
        .expect("the failed request removes its subscription");
        // Let a driver that does not wait for the removal go on to publish.
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert!(
            h.result_rx.try_recv().is_err(),
            "the client was told before its slot was free"
        );
        h.hold_unregister
            .store(false, std::sync::atomic::Ordering::SeqCst);
        h.go.add_permits(1);
        let result = next_result(h).await;
        assert!(!h.op_manager.ring.is_client_subscribed(&contract, client));
        result
    }

    fn hold_removals(h: &Harness) {
        h.hold_unregister
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// A request that cannot be started removes its registration in a spawned
    /// task; wait for it.
    async fn wait_until_unsubscribed(h: &Harness, client: ClientId, contract: ContractInstanceId) {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while h.op_manager.ring.is_client_subscribed(&contract, client) {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("a request that was not started kept its subscription");
    }

    /// Start a Subscribe that passes the local check and then finds neither the
    /// contract nor a peer.
    async fn start_failing_subscribe(h: &mut Harness, client: ClientId) {
        let (listener, _listener_rx) = mpsc::channel(1);
        let mut request = OpenRequest::new(
            client,
            Box::new(ClientRequest::ContractOp(subscribe_request())),
        );
        request.notification_channel = Some(listener);
        let request = tokio::spawn(process_open_request(request, h.op_manager.clone(), None).await);
        h.got_rx.recv().await.expect("listener registered");
        h.has_contract
            .store(false, std::sync::atomic::Ordering::SeqCst);
        h.go.add_permits(1);
        request.await.unwrap().expect("the subscribe is started");
    }

    async fn fail_a_subscribe(h: &mut Harness, client: ClientId) {
        start_failing_subscribe(h, client).await;
        assert!(next_result(h).await.is_err(), "the subscribe fails");
        h.has_contract
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// A Subscribe that fails has given its slots back by the time the client
    /// learns of it. They used to stay taken until the client disconnected, so
    /// 500 failures used up the client's limit, and 256 the contract's.
    #[tokio::test(flavor = "current_thread")]
    async fn failed_subscribe_frees_its_slot() {
        let mut h = harness("failed-subscribe", false, true, true).await;
        let client = ClientId::next();
        hold_removals(&h);
        start_failing_subscribe(&mut h, client).await;
        result_after_removal(&mut h, client, *contract_key().id())
            .await
            .expect_err("the subscribe fails");
        assert!(!holds_slot(&h, client, *contract_key().id()).await);
    }

    /// A node with a peer that cannot be reached, so that a search for the
    /// contract fails while the node still has it.
    async fn harness_with_unreachable_peer(id: &str) -> Harness {
        let mut h = harness(id, false, false, true).await;
        stop_event_loop(&mut h);
        let addr: std::net::SocketAddr = "127.0.0.1:31338".parse().unwrap();
        assert!(h.op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::from_address(&addr),
            addr,
            crate::transport::TransportKeypair::new().public().clone(),
            false,
        ));
        h
    }

    /// A Subscribe on a node that hosts the contract succeeds when no peer can
    /// serve as its upstream, and stays due for renewal, which looks for one.
    /// Removing it would leave the only host of a contract, or the closest to
    /// its key, unable to subscribe its own clients.
    #[tokio::test(flavor = "current_thread")]
    async fn subscribe_to_a_hosted_contract_outlives_a_failed_search() {
        let mut h = harness_with_unreachable_peer("hosted-subscribe").await;
        let _ = h.op_manager.ring.host_contract(
            contract_key(),
            1,
            crate::ring::AccessType::Put,
            crate::ring::HostingCause::TransitPut,
        );
        assert!(h.op_manager.ring.contracts_needing_renewal().is_empty());
        let client = ClientId::next();
        send(&h, client, subscribe_request())
            .await
            .expect("started");
        let result = next_result(&mut h).await;
        assert!(
            matches!(
                result,
                Ok(freenet_stdlib::client_api::HostResponse::ContractResponse(
                    freenet_stdlib::client_api::ContractResponse::SubscribeResponse {
                        subscribed: true,
                        ..
                    }
                ))
            ),
            "the client is subscribed to the hosted copy: {result:?}"
        );
        assert_eq!(
            h.op_manager.ring.contracts_needing_renewal(),
            vec![contract_key()],
            "renewal looks for an upstream"
        );
        assert!(
            h.op_manager
                .interest_manager
                .has_local_interest(&contract_key())
        );
        assert!(holds_slot(&h, client, *contract_key().id()).await);
    }

    /// A stored copy the node no longer hosts is not renewed, so a Subscribe to
    /// it still fails with the search and frees its slot.
    #[tokio::test(flavor = "current_thread")]
    async fn subscribe_to_an_unhosted_copy_fails_with_the_search() {
        let mut h = harness_with_unreachable_peer("unhosted-subscribe").await;
        let client = ClientId::next();
        hold_removals(&h);
        send(&h, client, subscribe_request())
            .await
            .expect("started");
        result_after_removal(&mut h, client, *contract_key().id())
            .await
            .expect_err("the subscribe fails");
        assert!(!holds_slot(&h, client, *contract_key().id()).await);
    }

    /// Same for a GET with `subscribe: true`.
    #[tokio::test(flavor = "current_thread")]
    async fn failed_subscribing_get_frees_its_slot() {
        let mut h = harness("failed-get", false, false, false).await;
        stop_event_loop(&mut h);
        let client = ClientId::next();
        hold_removals(&h);
        send(&h, client, subscribing_get()).await.expect("started");
        let result = result_after_removal(&mut h, client, *contract_key().id()).await;
        assert!(
            !matches!(
                result,
                Ok(freenet_stdlib::client_api::HostResponse::ContractResponse(
                    freenet_stdlib::client_api::ContractResponse::GetResponse { .. }
                ))
            ),
            "the GET finds nothing"
        );
        assert!(!holds_slot(&h, client, *contract_key().id()).await);
    }

    /// Same for a PUT with `subscribe: true`.
    #[tokio::test(flavor = "current_thread")]
    async fn failed_subscribing_put_frees_its_slot() {
        let mut h = harness("failed-put", false, false, false).await;
        stop_event_loop(&mut h);
        let client = ClientId::next();
        hold_removals(&h);
        send(&h, client, subscribing_put()).await.expect("started");
        result_after_removal(&mut h, client, *test_contract().key().id())
            .await
            .expect_err("the PUT fails");
        assert!(!holds_slot(&h, client, *test_contract().key().id()).await);
    }

    /// A Subscribe, GET or PUT the node refuses to start frees its slots too,
    /// and answers the client once, through its transaction. An error returned
    /// past it left the transaction registered until the client disconnected.
    #[tokio::test(flavor = "current_thread")]
    async fn requests_that_cannot_start_free_their_slots() {
        let mut h = harness("refused-start", false, false, true).await;
        h.op_manager
            .shutting_down
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let client = ClientId::next();
        for (request, contract) in [
            (subscribe_request(), *contract_key().id()),
            (subscribing_put(), *test_contract().key().id()),
        ] {
            send(&h, client, request)
                .await
                .expect("answered through the transaction");
            let err = next_result(&mut h).await.expect_err("refused");
            assert!(
                matches!(err.kind(), freenet_stdlib::client_api::ErrorKind::Shutdown),
                "the client must see why: {err:?}"
            );
            wait_until_unsubscribed(&h, client, contract).await;
            assert!(!holds_slot(&h, client, contract).await);
        }

        h.has_contract
            .store(false, std::sync::atomic::Ordering::SeqCst);
        send(&h, client, subscribing_get()).await.expect("answered");
        next_result(&mut h).await.expect_err("refused");
        wait_until_unsubscribed(&h, client, *contract_key().id()).await;
        assert!(!holds_slot(&h, client, *contract_key().id()).await);
    }

    /// A failed repeat of a Subscribe that worked leaves the subscription, and
    /// a failure of one client leaves another's.
    #[tokio::test(flavor = "current_thread")]
    async fn failed_subscribe_keeps_established_subscriptions() {
        let mut h = harness("failed-repeat", false, true, true).await;
        let (client, other) = (ClientId::next(), ClientId::next());
        // The node has the contract and no peers: this completes locally.
        h.go.add_permits(1);
        send(&h, client, subscribe_request())
            .await
            .expect("started");
        h.got_rx.recv().await.expect("listener registered");
        // The result goes through the event loop, which this harness does not
        // run, so wait for the driver to announce it.
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while h
                .op_manager
                .ring
                .is_client_subscription_tentative(contract_key().id(), client)
            {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the subscribe succeeds");

        fail_a_subscribe(&mut h, client).await;
        fail_a_subscribe(&mut h, other).await;
        assert!(!holds_slot(&h, other, *contract_key().id()).await);
        assert!(holds_slot(&h, client, *contract_key().id()).await);
    }

    async fn attempt(
        h: &Harness,
        client: ClientId,
    ) -> super::subscribe_attempt::ClientSubscribeAttempt {
        let (listener, _listener_rx) = mpsc::channel(1);
        register_subscription_listener(
            &h.op_manager,
            *contract_key().id(),
            client,
            listener,
            None,
            "GET",
        )
        .await
        .expect("registration returns")
        .expect("client is connected")
    }

    /// A failed request waits for its slot to be free before its client is told,
    /// but not for long if the handler is busy, and the removal then still
    /// happens.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_failure_waits_briefly_for_its_removal() {
        let h = harness("waits-for-removal", false, false, false).await;
        hold_removals(&h);
        let contract = *contract_key().id();

        let client = ClientId::next();
        let mut settling = Box::pin(attempt(&h, client).await.settle(false));
        let second = std::time::Duration::from_secs(1);
        assert!(
            tokio::time::timeout(second, &mut settling).await.is_err(),
            "settled before the slot was free"
        );
        h.go.add_permits(1);
        settling.await;
        assert!(!h.op_manager.ring.is_client_subscribed(&contract, client));

        let client = ClientId::next();
        let failing = attempt(&h, client).await;
        tokio::time::timeout(10 * second, failing.settle(false))
            .await
            .expect("a busy handler must not hold up the error");
        assert!(h.op_manager.ring.is_client_subscribed(&contract, client));
        h.go.add_permits(1);
        wait_until_unsubscribed(&h, client, contract).await;
    }

    /// Of several requests in flight, the subscription stays while one is still
    /// trying and goes with the last failure; one success keeps it.
    #[tokio::test(flavor = "current_thread")]
    async fn overlapping_subscribes_are_removed_only_when_all_fail() {
        let h = harness("overlapping", false, false, false).await;
        let contract = *contract_key().id();

        let client = ClientId::next();
        let (first, second) = (attempt(&h, client).await, attempt(&h, client).await);
        first.settle(false).await;
        assert!(h.op_manager.ring.is_client_subscribed(&contract, client));
        second.settle(false).await;
        assert!(!holds_slot(&h, client, contract).await);

        for success_first in [true, false] {
            let client = ClientId::next();
            let (first, second) = (attempt(&h, client).await, attempt(&h, client).await);
            first.settle(success_first).await;
            second.settle(!success_first).await;
            assert!(holds_slot(&h, client, contract).await);
        }
    }

    /// A request that fails after its client unsubscribed and subscribed again
    /// does not take the new subscription with it.
    #[tokio::test(flavor = "current_thread")]
    async fn a_late_failure_keeps_a_newer_subscription() {
        let h = harness("late-failure", false, false, false).await;
        let client = ClientId::next();
        let old = attempt(&h, client).await;
        assert!(unsubscribe_was_subscribed(&h, client).await);
        let new = attempt(&h, client).await;
        old.settle(false).await;
        new.settle(true).await;
        assert!(holds_slot(&h, client, *contract_key().id()).await);
    }

    /// Whether the handler, not the ring, has a listener for `client`. Removes
    /// it, so ask once.
    async fn handler_has_listener(
        h: &Harness,
        client: ClientId,
        contract: ContractInstanceId,
    ) -> bool {
        match h
            .op_manager
            .notify_contract_handler_prioritized(
                ContractHandlerEvent::UnregisterSubscriberListener {
                    key: contract,
                    client_id: client,
                },
                crate::contract::Priority::ClientLocal,
            )
            .await
        {
            Ok(ContractHandlerEvent::UnregisterSubscriberListenerResponse { was_subscribed }) => {
                was_subscribed
            }
            other => panic!("unexpected unregister outcome: {other:?}"),
        }
    }

    /// A registration the handler carries out only after the node stopped
    /// waiting for it leaves no listener behind.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn unanswered_registration_leaves_no_listener() {
        for (label, request, contract, has_contract) in [
            (
                "unanswered-subscribe",
                subscribe_request(),
                *contract_key().id(),
                true,
            ),
            (
                "unanswered-get",
                subscribing_get(),
                *contract_key().id(),
                false,
            ),
            (
                "unanswered-put",
                subscribing_put(),
                *test_contract().key().id(),
                false,
            ),
        ] {
            let h = harness(label, false, true, has_contract).await;
            let client = ClientId::next();
            send(&h, client, request)
                .await
                .expect_err("no answer in time");
            h.go.add_permits(1);
            assert!(!handler_has_listener(&h, client, contract).await, "{label}");
        }
    }

    /// An unanswered repeat leaves the subscription the client already had.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn unanswered_repeat_registration_keeps_the_subscription() {
        let h = harness("unanswered-repeat", false, true, true).await;
        let client = ClientId::next();
        h.go.add_permits(1);
        let _listener = register(&h, client).await;
        send(&h, client, subscribe_request())
            .await
            .expect_err("no answer in time");
        h.go.add_permits(1);
        assert!(handler_has_listener(&h, client, *contract_key().id()).await);
    }

    async fn request_during_disconnect(
        h: &mut Harness,
        client: ClientId,
        request: ClientRequest<'static>,
    ) {
        let (listener, _listener_rx) = mpsc::channel(1);
        let mut request = OpenRequest::new(client, Box::new(request));
        request.notification_channel = Some(listener);
        let fut = process_open_request(request, h.op_manager.clone(), None).await;
        let in_flight = tokio::spawn(fut);
        // The handler holds the listener registration; the client disconnects.
        h.got_rx
            .recv()
            .await
            .expect("handler received the listener");
        process_open_request(disconnect(client), h.op_manager.clone(), None)
            .await
            .await
            .expect("disconnect is handled");
        h.go.add_permits(1);
        let _outcome = in_flight.await.expect("request task");
    }

    /// A Subscribe still in flight when its client disconnects leaves no
    /// subscription and does not go on to start the network subscribe, which
    /// would re-create the upstream subscription the sweep just collapsed.
    #[tokio::test(flavor = "current_thread")]
    async fn subscribe_in_flight_during_disconnect_leaks_nothing() {
        let mut h = harness("race-subscribe", false, true, true).await;
        let client = ClientId::next();
        request_during_disconnect(
            &mut h,
            client,
            ClientRequest::ContractOp(ContractRequest::Subscribe {
                key: *contract_key().id(),
                summary: None,
            }),
        )
        .await;

        assert!(!h.op_manager.ring.has_client_subscriptions(&contract_key()));
        let sent = drain(&mut h.session_rx);
        assert!(
            sent.iter()
                .all(|m| !matches!(m, SessionMessage::RegisterTransaction { .. })),
            "the network subscribe was started for a disconnected client: {sent:?}"
        );
    }

    /// Same for a GET with `subscribe: true`.
    #[tokio::test(flavor = "current_thread")]
    async fn subscribing_get_in_flight_during_disconnect_leaks_nothing() {
        let mut h = harness("race-get", false, true, false).await;
        let client = ClientId::next();
        request_during_disconnect(
            &mut h,
            client,
            ClientRequest::ContractOp(ContractRequest::Get {
                key: *contract_key().id(),
                return_contract_code: false,
                subscribe: true,
                blocking_subscribe: false,
            }),
        )
        .await;

        assert!(!h.op_manager.ring.has_client_subscriptions(&contract_key()));
        assert_eq!(
            started_with_subscribe(client),
            vec![false],
            "the GET must be started without its subscription"
        );
    }

    /// Same for a PUT with `subscribe: true`.
    #[tokio::test(flavor = "current_thread")]
    async fn subscribing_put_in_flight_during_disconnect_leaks_nothing() {
        let mut h = harness("race-put", false, true, false).await;
        let client = ClientId::next();
        request_during_disconnect(
            &mut h,
            client,
            ClientRequest::ContractOp(ContractRequest::Put {
                contract: test_contract(),
                state: WrappedState::new(vec![1u8]),
                related_contracts: RelatedContracts::default(),
                subscribe: true,
                blocking_subscribe: false,
            }),
        )
        .await;

        assert!(!h.op_manager.ring.has_client_subscriptions(&contract_key()));
        assert_eq!(
            started_with_subscribe(client),
            vec![false],
            "the PUT must be started without its subscription"
        );
    }

    /// A client that stays connected keeps `subscribe` on its PUT.
    #[tokio::test(flavor = "current_thread")]
    async fn connected_clients_put_keeps_its_subscription_flag() {
        let h = harness("put-flag-control", false, false, false).await;
        let client = ClientId::next();
        let (listener, _listener_rx) = mpsc::channel(1);
        let mut request = OpenRequest::new(
            client,
            Box::new(ClientRequest::ContractOp(ContractRequest::Put {
                contract: test_contract(),
                state: WrappedState::new(vec![1u8]),
                related_contracts: RelatedContracts::default(),
                subscribe: true,
                blocking_subscribe: false,
            })),
        );
        request.notification_channel = Some(listener);
        let _outcome = process_open_request(request, h.op_manager.clone(), None)
            .await
            .await;
        assert_eq!(started_with_subscribe(client), vec![true]);
    }

    fn plain_put(state_len: usize) -> ClientRequest<'static> {
        ClientRequest::ContractOp(ContractRequest::Put {
            contract: test_contract(),
            state: WrappedState::new(vec![1u8; state_len]),
            related_contracts: RelatedContracts::default(),
            subscribe: false,
            blocking_subscribe: false,
        })
    }

    fn put_with_params(params_len: usize, state_len: usize, code: &[u8]) -> ClientRequest<'static> {
        ClientRequest::ContractOp(ContractRequest::Put {
            contract: ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
                Arc::new(ContractCode::from(code.to_vec())),
                Parameters::from(vec![6u8; params_len]),
            ))),
            state: WrappedState::new(vec![1u8; state_len]),
            related_contracts: RelatedContracts::default(),
            subscribe: true,
            blocking_subscribe: false,
        })
    }

    /// #6679: a client that already has its maximum of streaming PUTs in
    /// flight must not start another one. Before the fix nothing counted
    /// them, so one client could put dozens of streams on the node's uplink
    /// and starve every other client's publish. The waiting PUT starts as
    /// soon as one of the client's PUTs finishes.
    #[tokio::test(flavor = "current_thread")]
    async fn streaming_put_waits_while_its_client_is_at_the_cap() {
        let h = harness("put-cap-wait", false, false, false).await;
        let busy = ClientId::next();
        let streaming = h.op_manager.streaming_threshold + 1;

        let mut in_flight = Vec::new();
        for _ in 0..super::client_put_admission::PER_CLIENT_STREAMING_PUTS {
            in_flight.push(
                h.op_manager
                    .client_put_admission
                    .acquire(busy, *contract_key().id())
                    .await
                    .expect("under the cap"),
            );
        }

        let fut = process_open_request(
            OpenRequest::new(busy, Box::new(plain_put(streaming))),
            h.op_manager.clone(),
            None,
        )
        .await;
        let queued = tokio::spawn(fut);
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        assert!(
            started_with_subscribe(busy).is_empty(),
            "a streaming PUT started while its client had the maximum in flight"
        );
        assert!(!queued.is_finished(), "the PUT must wait, not fail");
        assert_eq!(h.op_manager.client_put_admission.waiting(busy), 1);

        drop(in_flight.pop());
        let _outcome = tokio::time::timeout(std::time::Duration::from_secs(30), queued)
            .await
            .expect("the waiting PUT is admitted once a permit is released")
            .expect("request task");
        assert_eq!(
            started_with_subscribe(busy),
            vec![false],
            "the waiting PUT must start once a permit is released"
        );
    }

    /// The PUT arm hands its permit to the driver: when the request returns,
    /// the permit is still held, so the client's slot is still tracked.
    /// Dropping the permit at the call site instead would let the request end
    /// and free the slot while the driver runs uncapped. This relies on the
    /// harness: its contract handler never answers the driver's store
    /// request, so the driver stays parked holding its `InflightPutGuard`.
    /// If the harness starts answering PUTs, hold the driver some other way.
    #[tokio::test(flavor = "current_thread")]
    async fn put_arm_hands_its_permit_to_the_driver() {
        let h = harness("put-cap-handoff", false, false, false).await;
        let client = ClientId::next();
        let streaming = h.op_manager.streaming_threshold + 1;
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            process_open_request(
                OpenRequest::new(client, Box::new(plain_put(streaming))),
                h.op_manager.clone(),
                None,
            )
            .then(|fut| fut),
        )
        .await
        .expect("an uncapped client's PUT is admitted at once");
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(started_with_subscribe(client), vec![false]);
        assert_eq!(h.op_manager.client_put_admission.waiting(client), 0);
        assert_eq!(
            h.op_manager.client_put_admission.tracked_clients(),
            1,
            "the driver must hold the client's streaming-PUT permit after the request returns"
        );
    }

    /// The cap is per client and only for PUTs that stream: another client's
    /// streaming PUT, and the busy client's own small PUT, start at once.
    #[tokio::test(flavor = "current_thread")]
    async fn put_cap_does_not_hold_other_clients_or_small_puts() {
        let h = harness("put-cap-other", false, false, false).await;
        let busy = ClientId::next();
        let streaming = h.op_manager.streaming_threshold + 1;
        let mut held = Vec::new();
        for _ in 0..super::client_put_admission::PER_CLIENT_STREAMING_PUTS {
            held.push(
                h.op_manager
                    .client_put_admission
                    .acquire(busy, *contract_key().id())
                    .await
                    .unwrap(),
            );
        }

        let other = ClientId::next();
        let _outcome = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            process_open_request(
                OpenRequest::new(other, Box::new(plain_put(streaming))),
                h.op_manager.clone(),
                None,
            )
            .then(|fut| fut),
        )
        .await
        .expect("another client's streaming PUT is not held");
        assert_eq!(started_with_subscribe(other), vec![false]);

        // The streaming decision counts state plus contract code and
        // parameters, so a state of the threshold's own size would stream.
        let _outcome = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            process_open_request(
                OpenRequest::new(busy, Box::new(plain_put(1))),
                h.op_manager.clone(),
                None,
            )
            .then(|fut| fut),
        )
        .await
        .expect("a small PUT is not held");
        assert_eq!(
            started_with_subscribe(busy),
            vec![false],
            "a PUT below the streaming threshold is not capped"
        );
        drop(held);
    }

    /// Past the waiting bound a streaming PUT is refused with a typed error
    /// rather than parked, so one client cannot hold unbounded payloads here.
    #[tokio::test(flavor = "current_thread")]
    async fn streaming_put_refused_past_the_waiting_bound() {
        let h = harness("put-cap-refuse", false, false, false).await;
        let busy = ClientId::next();
        let streaming = h.op_manager.streaming_threshold + 1;
        let adm = h.op_manager.client_put_admission.clone();
        let mut held = Vec::new();
        for _ in 0..super::client_put_admission::PER_CLIENT_STREAMING_PUTS {
            held.push(adm.acquire(busy, *contract_key().id()).await.unwrap());
        }
        let mut waiters = Vec::new();
        for _ in 0..super::client_put_admission::PER_CLIENT_QUEUED_STREAMING_PUTS {
            let adm = adm.clone();
            waiters.push(tokio::spawn(async move {
                adm.acquire(busy, *contract_key().id()).await.map(drop)
            }));
        }
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            adm.waiting(busy),
            super::client_put_admission::PER_CLIENT_QUEUED_STREAMING_PUTS
        );

        let result = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            process_open_request(
                OpenRequest::new(busy, Box::new(plain_put(streaming))),
                h.op_manager.clone(),
                None,
            )
            .then(|fut| fut),
        )
        .await
        .expect("a PUT past the waiting bound is refused at once, not queued");
        assert!(
            matches!(result, Err(Error::ClientPutQueueFull)),
            "{result:?}"
        );
        assert!(started_with_subscribe(busy).is_empty());
        drop(held);
        drop(waiters);
    }

    /// A client's `Disconnect` ends its streaming PUTs that are still waiting:
    /// they must not start later for a client that is gone.
    #[tokio::test(flavor = "current_thread")]
    async fn disconnect_ends_a_waiting_streaming_put() {
        let h = harness("put-cap-disconnect", false, false, false).await;
        let busy = ClientId::next();
        let streaming = h.op_manager.streaming_threshold + 1;
        let mut held = Vec::new();
        for _ in 0..super::client_put_admission::PER_CLIENT_STREAMING_PUTS {
            held.push(
                h.op_manager
                    .client_put_admission
                    .acquire(busy, *contract_key().id())
                    .await
                    .unwrap(),
            );
        }
        let fut = process_open_request(
            OpenRequest::new(busy, Box::new(plain_put(streaming))),
            h.op_manager.clone(),
            None,
        )
        .await;
        let queued = tokio::spawn(fut);
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        assert_eq!(h.op_manager.client_put_admission.waiting(busy), 1);

        process_open_request(disconnect(busy), h.op_manager.clone(), None)
            .await
            .await
            .expect("disconnect is handled");
        let result = tokio::time::timeout(std::time::Duration::from_secs(30), queued)
            .await
            .expect("the disconnect must end the waiting PUT")
            .expect("request task");
        assert!(matches!(result, Err(Error::Disconnected)), "{result:?}");
        drop(held);
        assert!(started_with_subscribe(busy).is_empty());
        assert_eq!(h.op_manager.client_put_admission.tracked_clients(), 0);
    }

    /// The cap applies exactly when the PUT streams: a payload (state plus
    /// contract code plus parameters) of exactly `streaming_threshold` is not
    /// capped, one byte more is, and code size counts toward it.
    #[tokio::test(flavor = "current_thread")]
    async fn streaming_put_permit_boundary_counts_code_and_params() {
        let h = harness("put-cap-boundary", false, false, false).await;
        let client = ClientId::next();
        let contract = test_contract();
        let overhead = contract.data().len() + contract.params().size();
        let threshold = h.op_manager.streaming_threshold;

        let at = WrappedState::new(vec![0u8; threshold - overhead]);
        let permit = super::acquire_streaming_put_permit(&h.op_manager, client, &at, &contract)
            .await
            .unwrap();
        assert!(
            permit.is_none(),
            "a payload at the threshold does not stream"
        );

        let over = WrappedState::new(vec![0u8; threshold - overhead + 1]);
        let permit = super::acquire_streaming_put_permit(&h.op_manager, client, &over, &contract)
            .await
            .unwrap();
        assert!(
            permit.is_some(),
            "one byte over, counting the contract code, streams and is capped"
        );
    }

    /// A streaming PUT that arrives after its client's `Disconnect` was swept
    /// creates a fresh admission entry the sweep never saw. It must still be
    /// refused, and must leave no entry behind.
    #[tokio::test(flavor = "current_thread")]
    async fn streaming_put_after_disconnect_is_refused() {
        let h = harness("put-cap-after-disconnect", false, false, false).await;
        let client = ClientId::next();
        process_open_request(disconnect(client), h.op_manager.clone(), None)
            .await
            .await
            .expect("disconnect is handled");

        let streaming = h.op_manager.streaming_threshold + 1;
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            process_open_request(
                OpenRequest::new(client, Box::new(plain_put(streaming))),
                h.op_manager.clone(),
                None,
            )
            .then(|fut| fut),
        )
        .await
        .expect("a PUT from a disconnected client is refused at once");
        assert!(matches!(result, Err(Error::Disconnected)), "{result:?}");
        assert!(started_with_subscribe(client).is_empty());
        assert_eq!(h.op_manager.client_put_admission.tracked_clients(), 0);
    }

    /// While a client's PUT of a contract waits for a permit, the client's
    /// SUBSCRIBE of that contract waits behind it instead of running against a
    /// contract that is not stored yet. A SUBSCRIBE of another contract is
    /// not held.
    #[tokio::test(flavor = "current_thread")]
    async fn subscribe_waits_behind_its_clients_queued_put_of_the_same_contract() {
        let h = harness("put-cap-order", false, false, false).await;
        let busy = ClientId::next();
        let streaming = h.op_manager.streaming_threshold + 1;
        let mut held = Vec::new();
        for _ in 0..super::client_put_admission::PER_CLIENT_STREAMING_PUTS {
            held.push(
                h.op_manager
                    .client_put_admission
                    .acquire(busy, ContractInstanceId::new([9u8; 32]))
                    .await
                    .unwrap(),
            );
        }
        let put = tokio::spawn(
            process_open_request(
                OpenRequest::new(busy, Box::new(plain_put(streaming))),
                h.op_manager.clone(),
                None,
            )
            .await,
        );
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        assert_eq!(h.op_manager.client_put_admission.waiting(busy), 1);

        let subscribe_to = |key: ContractInstanceId| {
            let op_manager = h.op_manager.clone();
            async move {
                process_open_request(
                    OpenRequest::new(
                        busy,
                        Box::new(ClientRequest::ContractOp(ContractRequest::Subscribe {
                            key,
                            summary: None,
                        })),
                    ),
                    op_manager,
                    None,
                )
                .await
                .await
            }
        };

        let other = tokio::spawn(subscribe_to(ContractInstanceId::new([8u8; 32])));
        let same = tokio::spawn(subscribe_to(*test_contract().key().id()));
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        let other_outcome = tokio::time::timeout(std::time::Duration::from_secs(30), other)
            .await
            .expect("a SUBSCRIBE of another contract is not held");
        drop(other_outcome);
        assert!(
            !same.is_finished(),
            "the SUBSCRIBE overtook its client's queued PUT of the same contract"
        );

        drop(held.pop());
        let _put_outcome = tokio::time::timeout(std::time::Duration::from_secs(30), put)
            .await
            .expect("the PUT is admitted once a permit is released");
        let _subscribe_outcome = tokio::time::timeout(std::time::Duration::from_secs(30), same)
            .await
            .expect("the SUBSCRIBE runs once the PUT is admitted");
        drop(held);
    }

    /// The clients' interest refcount has one taker and one releaser (#6685):
    /// every client-style subscribe completion takes it through
    /// `take_subscribe_interest`, and both client removals (disconnect sweep,
    /// `Unsubscribe`) release only what the ring handed back, through
    /// `release_client_subscription`. A source pin, because a hand-inlined
    /// `add_local_client` or `remove_local_client` at any of these sites
    /// reintroduces the per-op refcount every test above passes without.
    #[test]
    fn client_interest_has_one_taker_and_one_releaser() {
        let strip = |s: &str| s.split_whitespace().collect::<String>();
        let subscribe = strip(include_str!("operations/subscribe.rs"));
        for completion in [
            "asyncfncomplete_local_subscription(",
            "pub(super)asyncfnfinalize_originator_subscribe(",
        ] {
            let at = subscribe
                .find(completion)
                .unwrap_or_else(|| panic!("`{completion}` exists"));
            let next_fn = subscribe[at + completion.len()..]
                .find("asyncfn")
                .map_or(subscribe.len(), |i| at + completion.len() + i);
            let body = &subscribe[at..next_fn];
            assert!(
                body.contains("take_subscribe_interest(op_manager,key,interest,is_renewal).await;"),
                "`{completion}` must take interest through take_subscribe_interest"
            );
            assert!(
                !body.contains("add_local_client("),
                "`{completion}` must not take a refcount itself"
            );
        }

        // Renewals complete as the clients' owner, so a registered client
        // missing the refcount gets it (the take is idempotent).
        let driver = include_str!("operations/subscribe/op_ctx_task.rs");
        let start = driver
            .find("pub(crate) async fn run_renewal_subscribe(")
            .expect("run_renewal_subscribe exists");
        let renewal = strip(&driver[start..start + driver[start..].find("\n}\n").expect("fn end")]);
        assert!(
            renewal.contains("/*is_renewal*/true,InterestOwner::Clients,"),
            "the wire renewal must complete as the clients' owner"
        );
        assert!(
            renewal
                .contains("take_subscribe_interest(&op_manager,key,InterestOwner::Clients,true)"),
            "the root short-circuit must take the clients' refcount too"
        );

        let src = include_str!("client_events.rs");
        let prod = strip(
            &src[..src
                .find("\n#[cfg(test)]\nmod serve_during_gate_tests")
                .expect("test modules start here")],
        );
        assert_eq!(
            prod.matches("remove_local_client(").count(),
            1,
            "only release_client_subscription releases a client's interest"
        );
        assert!(prod.contains(
            "release_interest&&op_manager.interest_manager.remove_local_client(contract);"
        ));
        assert!(prod.contains(
            "letrelease_interest=result.released_interests.contains(contract);\
             ifrelease_client_subscription(op_manager,contract,release_interest).await{"
        ));
        assert!(prod.contains(
            "ifrelease_client_subscription(op_manager,contract,ring.released_interest.is_some()).await{"
        ));
        assert!(
            prod.contains(
                "lost_interest.retain(|contract|!op_manager.interest_manager.has_local_interest(contract));"
            ),
            "the disconnect sweep must not retract interest a concurrent subscribe re-took"
        );

        // Registration and `Unsubscribe` take the per-(client, contract) lock
        // before their executor step (the Subscribe arm registers directly).
        assert_eq!(
            prod.matches("let_subscription_change=lock_subscription_change(client_id,key).await;")
                .count(),
            2,
            "the Subscribe and Unsubscribe arms must take the subscription-change lock"
        );
        assert!(prod.contains(
            "let_subscription_change=lock_subscription_change(client_id,instance_id).await;"
        ));
    }

    /// Each contract request that could overtake a queued PUT (GET, UPDATE,
    /// SUBSCRIBE, UNSUBSCRIBE) waits for it at the top of its arm. A source pin: the
    /// harness above exercises SUBSCRIBE; GET and UPDATE need a routable
    /// network to reach a point where the overtaking shows.
    #[test]
    fn get_update_subscribe_arms_wait_for_a_queued_put() {
        let src = include_str!("client_events.rs");
        let prod = &src[..src
            .find("\n#[cfg(test)]\nmod serve_during_gate_tests")
            .expect("test modules start here")];
        let body_start = prod
            .find("async fn process_open_request(")
            .expect("process_open_request exists");
        let body = &prod[body_start..];
        for (arm, wait) in [
            (
                "ContractRequest::Update { key, data } => {",
                "op_manager.client_put_admission.wait_for_queued_put(client_id,*key.id()).await;",
            ),
            (
                "ContractRequest::Subscribe { key, summary } => {",
                "op_manager.client_put_admission.wait_for_queued_put(client_id,key).await;",
            ),
            (
                "ContractRequest::Get {\n                        key,",
                "op_manager.client_put_admission.wait_for_queued_put(client_id,key).await;",
            ),
            (
                "ContractRequest::Unsubscribe { key } => {",
                "op_manager.client_put_admission.wait_for_queued_put(client_id,key).await;",
            ),
        ] {
            let at = body
                .find(arm)
                .unwrap_or_else(|| panic!("arm `{arm}` exists"));
            let open = at + body[at..].find("=> {").expect("arm body") + "=> {".len();
            // The arm's first statement, with comment lines and whitespace
            // removed, so a commented-out or wrapped wait does not count.
            let code: String = body[open..]
                .lines()
                .filter(|l| !l.trim_start().starts_with("//"))
                .take(12)
                .collect::<String>()
                .chars()
                .filter(|c| !c.is_whitespace())
                .collect();
            assert!(
                code.starts_with(wait),
                "`{arm}` must start by waiting for the client's queued PUT of the \
                 same contract: expected `{wait}`, found `{}`",
                &code[..code.len().min(120)]
            );
        }
    }

    fn params_errors(
        rx: &mut mpsc::Receiver<(
            crate::message::Transaction,
            crate::client_events::HostResult,
        )>,
    ) -> usize {
        std::iter::from_fn(|| rx.try_recv().ok())
            .filter(|(_, res)| {
                res.as_ref()
                    .err()
                    .is_some_and(|e| e.to_string().contains("parameters are"))
            })
            .count()
    }

    /// The client API refuses a PUT whose parameters exceed
    /// `MAX_PARAMETERS_SIZE` before the operation starts, reports it to the
    /// client, and registers no subscription for it.
    #[tokio::test(flavor = "current_thread")]
    async fn client_put_with_oversized_params_is_refused_before_starting() {
        let mut h = harness("params-bound-client-over", false, false, false).await;
        let client = ClientId::next();
        let (listener, _listener_rx) = mpsc::channel(1);
        let mut request = OpenRequest::new(
            client,
            Box::new(put_with_params(
                crate::wasm_runtime::MAX_PARAMETERS_SIZE + 1,
                1,
                b"params-bound-client-over",
            )),
        );
        request.notification_channel = Some(listener);
        let result = process_open_request(request, h.op_manager.clone(), None)
            .await
            .await;
        assert!(matches!(result, Ok(None)), "got {result:?}");
        assert!(
            started_with_subscribe(client).is_empty(),
            "the PUT must not be started"
        );
        assert_eq!(params_errors(&mut h.result_rx), 1, "the client is told why");
        assert!(
            h.got_rx.try_recv().is_err(),
            "no subscription listener is registered for a refused PUT"
        );
    }

    /// Positive control: parameters of exactly `MAX_PARAMETERS_SIZE` bytes
    /// start the PUT.
    #[tokio::test(flavor = "current_thread")]
    async fn client_put_with_params_at_the_limit_starts() {
        let mut h = harness("params-bound-client-at", false, false, false).await;
        let client = ClientId::next();
        let (listener, _listener_rx) = mpsc::channel(1);
        let mut request = OpenRequest::new(
            client,
            Box::new(put_with_params(
                crate::wasm_runtime::MAX_PARAMETERS_SIZE,
                1,
                b"params-bound-client-at",
            )),
        );
        request.notification_channel = Some(listener);
        let _outcome = process_open_request(request, h.op_manager.clone(), None)
            .await
            .await;
        assert_eq!(started_with_subscribe(client), vec![true]);
        assert_eq!(params_errors(&mut h.result_rx), 0);
    }

    /// A contract this node already hosts is exempt from the bound, so the
    /// client's PUT for it starts even with oversized (pre-existing) params.
    #[tokio::test(flavor = "current_thread")]
    async fn client_put_for_hosted_contract_with_oversized_params_starts() {
        let mut h = harness("params-bound-client-hosted", false, false, false).await;
        let client = ClientId::next();
        let ClientRequest::ContractOp(ContractRequest::Put { contract, .. }) = put_with_params(
            crate::wasm_runtime::MAX_PARAMETERS_SIZE + 1,
            1,
            b"params-bound-client-hosted",
        ) else {
            unreachable!("put_with_params builds a PUT");
        };
        let _ = h.op_manager.ring.host_contract(
            contract.key(),
            1,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::ClientGet,
        );
        assert!(h.op_manager.ring.is_hosting_contract(&contract.key()));
        let (listener, _listener_rx) = mpsc::channel(1);
        let mut request = OpenRequest::new(
            client,
            Box::new(put_with_params(
                crate::wasm_runtime::MAX_PARAMETERS_SIZE + 1,
                1,
                b"params-bound-client-hosted",
            )),
        );
        request.notification_channel = Some(listener);
        let _outcome = process_open_request(request, h.op_manager.clone(), None)
            .await
            .await;
        assert_eq!(started_with_subscribe(client), vec![true]);
        assert_eq!(params_errors(&mut h.result_rx), 0);
    }

    /// The client API exempts a contract whose oversized parameters are still
    /// stored but which has left the hosting cache, and refuses one that was
    /// fully removed.
    #[tokio::test(flavor = "current_thread")]
    async fn client_put_exempts_a_stored_contract_that_left_the_hosting_cache() {
        for (fully_removed, code) in [
            (false, b"params-bound-client-stored".as_slice()),
            (true, b"params-bound-client-removed".as_slice()),
        ] {
            let mut h = harness(
                if fully_removed {
                    "params-bound-client-removed"
                } else {
                    "params-bound-client-stored"
                },
                false,
                false,
                false,
            )
            .await;
            let len = crate::wasm_runtime::MAX_PARAMETERS_SIZE + 1;
            let ClientRequest::ContractOp(ContractRequest::Put { contract, .. }) =
                put_with_params(len, 1, code)
            else {
                unreachable!("put_with_params builds a PUT");
            };
            let key = contract.key();
            h.op_manager.ring.seed_disk_tracker_for_test([]);
            let _ = h.op_manager.ring.host_contract(
                key,
                1,
                crate::ring::AccessType::Get,
                crate::ring::HostingCause::ClientGet,
            );
            h.op_manager.ring.record_params_write(&key, len);
            h.op_manager
                .ring
                .hosting_manager_for_test()
                .remove_from_cache_for_test(&key);
            if fully_removed {
                h.op_manager.ring.record_state_removed(&key);
            }
            let client = ClientId::next();
            let (listener, _listener_rx) = mpsc::channel(1);
            let mut request = OpenRequest::new(client, Box::new(put_with_params(len, 1, code)));
            request.notification_channel = Some(listener);
            let _outcome = process_open_request(request, h.op_manager.clone(), None)
                .await
                .await;
            let expected_errors = usize::from(fully_removed);
            assert_eq!(
                params_errors(&mut h.result_rx),
                expected_errors,
                "fully_removed={fully_removed}"
            );
            assert_eq!(started_with_subscribe(client).len(), 1 - expected_errors);
        }
    }

    /// A refused PUT does not wait for, or fail on, the client's streaming
    /// permit: a client already at its cap gets the parameter-size error at
    /// once, and leaves nothing queued.
    #[tokio::test(flavor = "current_thread")]
    async fn refused_params_put_does_not_wait_for_a_streaming_permit() {
        let mut h = harness("params-bound-client-cap", false, false, false).await;
        let busy = ClientId::next();
        let streaming = h.op_manager.streaming_threshold + 1;
        let mut held = Vec::new();
        for _ in 0..super::client_put_admission::PER_CLIENT_STREAMING_PUTS {
            held.push(
                h.op_manager
                    .client_put_admission
                    .acquire(busy, *contract_key().id())
                    .await
                    .expect("under the cap"),
            );
        }

        let result = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            process_open_request(
                OpenRequest::new(
                    busy,
                    Box::new(put_with_params(
                        crate::wasm_runtime::MAX_PARAMETERS_SIZE + 1,
                        streaming,
                        b"params-bound-client-cap",
                    )),
                ),
                h.op_manager.clone(),
                None,
            )
            .then(|fut| fut),
        )
        .await
        .expect("a refused PUT must not wait for a streaming permit");
        assert!(matches!(result, Ok(None)), "got {result:?}");
        assert_eq!(params_errors(&mut h.result_rx), 1, "the client is told why");
        assert_eq!(h.op_manager.client_put_admission.waiting(busy), 0);
    }

    fn started_with_subscribe(client: ClientId) -> Vec<bool> {
        super::STARTED_WITH_SUBSCRIBE
            .lock()
            .unwrap()
            .iter()
            .filter(|(c, _)| *c == client)
            .map(|(_, s)| *s)
            .collect()
    }

    /// The GET arm registers the listener before the transaction, like the PUT
    /// arm. A source pin: building a GET that reaches that point needs a
    /// routable network.
    #[test]
    fn get_arm_registers_the_listener_before_the_transaction() {
        let src = include_str!("client_events.rs");
        let arm = &src[src.find("get::GetMsg>();").expect("GET arm")..];
        let listener = arm
            .find("register_subscription_listener(")
            .expect("GET listener registration");
        let transaction = arm
            .find(".waiting_for_transaction_result(client_tx")
            .expect("GET transaction registration");
        assert!(
            listener < transaction,
            "a refused listener would return with the transaction registered"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn pending_route_guard_cleans_up_router_only_when_armed() {
        use super::{PendingRouteGuard, RequestId};

        let h = harness("pending-route-guard", false, false, false).await;
        let router = Arc::new(crate::node::RequestRouter::new());
        h.op_manager.set_request_router(router.clone());

        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([0x42; 32]),
            CodeHash::new([0x24; 32]),
        );

        let make_req = || crate::node::DeduplicatedRequest::Update {
            key,
            update_data: UpdateData::Delta(StateDelta::from(vec![1, 2, 3])),
            related_contracts: RelatedContracts::new(),
            client_id: ClientId::next(),
            request_id: RequestId::new(),
        };

        // 1. Armed guard dropped on early error cleans up the new dedup entry
        // so the next request starts a fresh transaction instead of hanging.
        let (tx1, started1) = router.route_request(make_req()).await.unwrap();
        assert!(started1);
        {
            let _guard = PendingRouteGuard::new(&h.op_manager, tx1, started1);
            // Simulated early `?` return without calling disarm().
        }
        let (tx2, started2) = router.route_request(make_req()).await.unwrap();
        assert!(
            started2,
            "dropped armed PendingRouteGuard must clean up tx1 so tx2 starts fresh"
        );
        assert_ne!(tx1, tx2);

        // 2. Unarmed guard (coalesced waiter with should_start_operation == false)
        // dropped on early error must NOT remove the owner's active entry.
        let (tx_coalesced, started_coalesced) = router.route_request(make_req()).await.unwrap();
        assert_eq!(tx_coalesced, tx2);
        assert!(!started_coalesced);
        {
            let _guard = PendingRouteGuard::new(&h.op_manager, tx_coalesced, started_coalesced);
        }
        let (tx_still_active, started_again) = router.route_request(make_req()).await.unwrap();
        assert_eq!(
            tx_still_active, tx2,
            "dropping an unarmed guard must not evict the owner's active transaction"
        );
        assert!(!started_again);

        // 3. Disarmed guard leaves the entry intact for the spawned driver.
        {
            let mut guard = PendingRouteGuard::new(&h.op_manager, tx2, true);
            guard.disarm();
        }
        let (tx_after_disarm, started_after_disarm) =
            router.route_request(make_req()).await.unwrap();
        assert_eq!(tx_after_disarm, tx2);
        assert!(!started_after_disarm);

        h.op_manager.completed(tx2);
    }

    /// End-to-end test through `process_open_request` on `ContractRequest::Update`:
    /// when `waiting_for_transaction_result` fails with `?` (wait_for_event
    /// receiver dropped), `PendingRouteGuard` cleans up `RequestRouter` so a
    /// subsequent UPDATE starts a fresh transaction instead of hanging.
    #[tokio::test(flavor = "current_thread")]
    async fn process_open_request_update_early_error_cleans_up_request_router() {
        use super::RequestId;

        let h = harness("update-early-error-router-cleanup", false, false, false).await;
        let router = Arc::new(crate::node::RequestRouter::new());
        h.op_manager.set_request_router(router.clone());

        // Drop the event-loop side of wait_for_event so waiting_for_transaction_result
        // fails immediately with Err(ContractError::NoEvHandlerResponse).
        drop(h.wait_for_event);

        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([0x77; 32]),
            CodeHash::new([0x88; 32]),
        );
        let update_data = UpdateData::Delta(StateDelta::from(vec![9, 8, 7]));
        let open_req = OpenRequest::new(
            ClientId::next(),
            Box::new(ClientRequest::ContractOp(ContractRequest::Update {
                key,
                data: update_data.clone(),
            })),
        );

        let result = process_open_request(open_req, h.op_manager.clone(), Some(router.clone()))
            .await
            .await;
        assert!(
            result.is_err(),
            "dropping wait_for_event must fail waiting_for_transaction_result"
        );

        // RequestRouter must NOT have a leaked dedup entry for `key`: a fresh
        // route_request for the same UPDATE must return should_start_operation == true.
        let (_fresh_tx, should_start) = router
            .route_request(crate::node::DeduplicatedRequest::Update {
                key,
                update_data,
                related_contracts: RelatedContracts::new(),
                client_id: ClientId::next(),
                request_id: RequestId::new(),
            })
            .await
            .unwrap();
        assert!(
            should_start,
            "early ? error in process_open_request UPDATE must unpin RequestRouter"
        );
    }

    /// Pin: `report_op_init_error` must call `op_manager.completed(tx)` before
    /// publishing the error to `result_router_tx`, so a client retrying upon
    /// error receipt cannot coalesce onto the failed transaction.
    #[test]
    fn report_op_init_error_completes_before_publishing() {
        let full = include_str!("client_events.rs");
        let prod = &full[..full
            .find("\n#[cfg(test)]\nmod serve_during_gate_tests {")
            .expect("inline test modules")];
        let start = prod
            .find("async fn report_op_init_error(")
            .expect("report_op_init_error must exist");
        let brace = prod[start..].find('{').expect("fn body");
        let body_start = start + brace + 1;
        let bytes = prod.as_bytes();
        let mut depth: i32 = 1;
        let mut i = body_start;
        while i < bytes.len() && depth > 0 {
            match bytes[i] {
                b'{' => depth += 1,
                b'}' => depth -= 1,
                _ => {}
            }
            i += 1;
        }
        let body = &prod[body_start..i - 1];
        let completed_line = body
            .lines()
            .enumerate()
            .find(|(_, l)| {
                let t = l.trim();
                !t.starts_with("//") && t.starts_with("op_manager.completed(")
            })
            .map(|(idx, _)| idx)
            .expect("report_op_init_error must call op_manager.completed()");
        let send_line = body
            .lines()
            .enumerate()
            .find(|(_, l)| {
                let t = l.trim();
                !t.starts_with("//") && t.contains("op_manager.result_router_tx.try_send(")
            })
            .map(|(idx, _)| idx)
            .expect("report_op_init_error must publish to result_router_tx");
        assert!(
            completed_line < send_line,
            "report_op_init_error must call op_manager.completed() (line {completed_line}) \
             before result_router_tx.try_send() (line {send_line})"
        );
    }
}

#[cfg(test)]
mod pre_join_and_logging_tests {
    use super::*;
    use crate::contract::{ContractHandlerEvent, StoreResponse};
    use crate::node::{NodeConfig, OpManager, event_loop_notification_channel};
    use crate::util::test_log_capture;
    use freenet_stdlib::client_api::{
        ClientError, ClientRequest, ContractRequest, DelegateRequest, HostResponse,
    };
    use freenet_stdlib::prelude::{
        CodeHash, ContractCode, ContractContainer, ContractKey, ContractWasmAPIVersion,
        DelegateKey, InboundDelegateMsg, Parameters, WrappedContract, WrappedState,
    };
    use futures::FutureExt;
    use futures::future::BoxFuture;
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};
    use tokio::sync::mpsc;

    fn test_contract() -> ContractContainer {
        ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            Arc::new(ContractCode::from(vec![0xAB, 0xCD])),
            Parameters::from(vec![1u8, 2]),
        )))
    }

    fn test_delegate_key() -> DelegateKey {
        DelegateKey::new([0x33; 32], CodeHash::new([0x44; 32]))
    }

    async fn build_test_node(
        id: &str,
        peer_ready: bool,
        has_local_contract: bool,
        delegate_result: Result<
            Vec<freenet_stdlib::prelude::OutboundDelegateMsg>,
            crate::contract::ExecutorError,
        >,
    ) -> (Arc<OpManager>, Box<dyn std::any::Any + Send>) {
        let config_args = crate::config::ConfigArgs {
            id: Some(id.to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let node_config = NodeConfig::new(config_args.build().await.expect("build Config"))
            .await
            .expect("build NodeConfig");
        let (notification_rx, notification_tx) = event_loop_notification_channel();
        let (ops_ch_channel, mut ch_channel, wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, result_router_rx) = mpsc::channel(64);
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
            .peer_ready
            .store(peer_ready, std::sync::atomic::Ordering::SeqCst);
        if peer_ready {
            op_manager
                .ring
                .connection_manager
                .set_own_addr_local_for_test("127.0.0.1:18700".parse().unwrap());
        }

        let contract = test_contract();
        let full_key: ContractKey = contract.key();
        let delegate_res = Arc::new(Mutex::new(Some(delegate_result)));
        tokio::spawn(async move {
            while let Ok((event_id, ev, _prio)) = ch_channel.recv_from_sender().await {
                if matches!(ev, ContractHandlerEvent::GetQuery { .. }) {
                    let resp = if has_local_contract {
                        ContractHandlerEvent::GetResponse {
                            key: Some(full_key),
                            response: Ok(StoreResponse {
                                state: Some(WrappedState::new(vec![7, 8, 9])),
                                contract: Some(contract.clone()),
                            }),
                        }
                    } else {
                        ContractHandlerEvent::GetResponse {
                            key: None,
                            response: Ok(StoreResponse {
                                state: None,
                                contract: None,
                            }),
                        }
                    };
                    if ch_channel.send_to_sender(event_id, resp).await.is_err() {
                        break;
                    }
                } else if matches!(ev, ContractHandlerEvent::DelegateRequest { .. }) {
                    let res = delegate_res
                        .lock()
                        .unwrap()
                        .take()
                        .unwrap_or_else(|| Ok(Vec::new()));
                    if ch_channel
                        .send_to_sender(event_id, ContractHandlerEvent::DelegateResponse(res))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            }
        });

        (
            op_manager,
            Box::new((
                notification_rx,
                result_router_rx,
                wait_for_event,
                task_monitor,
            )),
        )
    }

    #[tokio::test(flavor = "current_thread")]
    async fn pre_join_http_get_serves_local_cache_and_gates_ws_and_blocking() {
        let key = *test_contract().key().id();
        let (op_manager, _guards) =
            build_test_node("pre-join-http-cache-hit", false, true, Ok(Vec::new())).await;

        // 1. HTTP gateway GET: subscribe=true, blocking_subscribe=false, no notification_channel -> serves local cache.
        let req_http = OpenRequest::new(
            ClientId::next(),
            Box::new(ClientRequest::ContractOp(ContractRequest::Get {
                key,
                return_contract_code: true,
                subscribe: true,
                blocking_subscribe: false,
            })),
        );
        let res_http = process_open_request(req_http, op_manager.clone(), None)
            .await
            .await;
        assert!(
            matches!(
                res_http,
                Ok(Some(Either::Left(QueryResult::GetResult { .. })))
            ),
            "pre-join HTTP GET (subscribe=true, !blocking_subscribe, no listener) must serve local cache; got {res_http:?}"
        );

        // 2. WebSocket subscribing GET (notification_channel = Some) -> still returns PeerNotJoined.
        let (ws_tx, _ws_rx) = mpsc::channel(4);
        let mut req_ws = OpenRequest::new(
            ClientId::next(),
            Box::new(ClientRequest::ContractOp(ContractRequest::Get {
                key,
                return_contract_code: true,
                subscribe: true,
                blocking_subscribe: false,
            })),
        );
        req_ws.notification_channel = Some(ws_tx);
        let res_ws = process_open_request(req_ws, op_manager.clone(), None)
            .await
            .await;
        assert!(
            matches!(res_ws, Err(Error::PeerNotJoined)),
            "pre-join WS subscribing GET must still return PeerNotJoined; got {res_ws:?}"
        );

        // 3. Blocking subscribe GET (blocking_subscribe=true, no listener) -> still returns PeerNotJoined.
        let req_blocking = OpenRequest::new(
            ClientId::next(),
            Box::new(ClientRequest::ContractOp(ContractRequest::Get {
                key,
                return_contract_code: true,
                subscribe: true,
                blocking_subscribe: true,
            })),
        );
        let res_blocking = process_open_request(req_blocking, op_manager.clone(), None)
            .await
            .await;
        assert!(
            matches!(res_blocking, Err(Error::PeerNotJoined)),
            "pre-join blocking_subscribe GET must still return PeerNotJoined; got {res_blocking:?}"
        );

        // 4. HTTP GET on local cache miss -> still returns PeerNotJoined.
        let (op_miss, _guards_miss) =
            build_test_node("pre-join-http-cache-miss", false, false, Ok(Vec::new())).await;
        let req_miss = OpenRequest::new(
            ClientId::next(),
            Box::new(ClientRequest::ContractOp(ContractRequest::Get {
                key,
                return_contract_code: true,
                subscribe: true,
                blocking_subscribe: false,
            })),
        );
        let res_miss = process_open_request(req_miss, op_miss, None).await.await;
        assert!(
            matches!(res_miss, Err(Error::PeerNotJoined)),
            "pre-join HTTP GET cache miss must return PeerNotJoined; got {res_miss:?}"
        );
    }

    #[test]
    fn delegate_request_outcome_does_not_duplicate_executor_error_log() {
        let (logs, guard) = test_log_capture::install();
        let exec_err = crate::contract::ExecutorError::other(anyhow::anyhow!("boom"));
        let res = delegate_request_outcome(
            Ok(ContractHandlerEvent::DelegateResponse(Err(exec_err))),
            ClientId::next(),
            RequestId::new(),
            &test_delegate_key(),
            None,
        );
        drop(guard);
        assert!(matches!(res, Err(Error::Executor(_))));
        let captured = logs.lock().unwrap();
        assert!(
            !captured.iter().any(|l| l.starts_with("ERROR")),
            "delegate_request_outcome must not duplicate ERROR log already emitted by executor: {captured:?}"
        );
        assert!(
            captured
                .iter()
                .any(|l| l.starts_with("DEBUG") && l.contains("Delegate execution failed")),
            "delegate_request_outcome must still record failure at DEBUG: {captured:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn client_event_handling_does_not_duplicate_executor_or_peer_not_joined_errors() {
        struct MockProxy {
            to_recv: Mutex<VecDeque<OpenRequest<'static>>>,
            received_tx: mpsc::UnboundedSender<(ClientId, Result<HostResponse, ClientError>)>,
        }
        impl ClientEventsProxy for MockProxy {
            fn recv(&mut self) -> BoxFuture<'_, crate::client_events::types::HostIncomingMsg> {
                async move {
                    if let Some(req) = self.to_recv.lock().unwrap().pop_front() {
                        Ok(req)
                    } else {
                        std::future::pending().await
                    }
                }
                .boxed()
            }
            fn send(
                &mut self,
                id: ClientId,
                response: Result<HostResponse, ClientError>,
            ) -> BoxFuture<'_, Result<(), ClientError>> {
                drop(self.received_tx.send((id, response)));
                async move { Ok(()) }.boxed()
            }
        }

        let (op_manager, _guards) = build_test_node(
            "client-err-log-dedup",
            false,
            false,
            Err(crate::contract::ExecutorError::other(anyhow::anyhow!(
                "simulated delegate execution failure"
            ))),
        )
        .await;
        let cli_del = ClientId::next();
        let cli_get = ClientId::next();
        let req_del = OpenRequest::new(
            cli_del,
            Box::new(ClientRequest::DelegateOp(
                DelegateRequest::ApplicationMessages {
                    key: test_delegate_key(),
                    params: Parameters::from(vec![]),
                    inbound: Vec::<InboundDelegateMsg>::new(),
                },
            )),
        );
        let req_get = OpenRequest::new(
            cli_get,
            Box::new(ClientRequest::ContractOp(ContractRequest::Get {
                key: *test_contract().key().id(),
                return_contract_code: false,
                subscribe: false,
                blocking_subscribe: false,
            })),
        );
        let (received_tx, mut received_rx) = mpsc::unbounded_channel();
        let proxy = MockProxy {
            to_recv: Mutex::new(VecDeque::from([req_del, req_get])),
            received_tx,
        };
        let (resp_rx, _resp_tx) = crate::contract::client_responses_channel();
        let (node_ctrl_tx, _node_ctrl_rx) = mpsc::channel(4);

        let (logs, guard) = test_log_capture::install();
        let loop_fut = client_event_handling(op_manager, proxy, resp_rx, node_ctrl_tx);
        tokio::pin!(loop_fut);
        let mut seen = Vec::new();
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while seen.len() < 2 {
                tokio::select! {
                    _ = &mut loop_fut => panic!("client_event_handling exited early"),
                    item = received_rx.recv() => {
                        seen.push(item.expect("response delivered"));
                    }
                }
            }
        })
        .await
        .expect("timed out waiting for client error responses");
        drop(guard);

        let del_err = seen
            .iter()
            .find(|(id, _)| *id == cli_del)
            .expect("delegate response delivered")
            .1
            .as_ref()
            .expect_err("delegate call must return error");
        assert!(
            matches!(del_err.kind(), ErrorKind::OperationError { .. }),
            "expected OperationError for delegate failure, got {:?}",
            del_err.kind()
        );
        let get_err = seen
            .iter()
            .find(|(id, _)| *id == cli_get)
            .expect("get response delivered")
            .1
            .as_ref()
            .expect_err("pre-join cache miss must return error");
        assert!(
            matches!(get_err.kind(), ErrorKind::PeerNotJoined),
            "expected PeerNotJoined for pre-join cache miss, got {:?}",
            get_err.kind()
        );

        let captured = logs.lock().unwrap();
        let error_lines: Vec<_> = captured.iter().filter(|l| l.starts_with("ERROR")).collect();
        assert!(
            error_lines.is_empty(),
            "client_event_handling must not emit duplicate ERROR logs for Executor or PeerNotJoined: {error_lines:?}"
        );
        assert!(
            captured.iter().any(|l| {
                l.starts_with("DEBUG") && l.contains("Operation error (already logged at origin)")
            }),
            "expected DEBUG log for executor error in results.push: {captured:?}"
        );
        assert!(
            captured
                .iter()
                .any(|l| l.starts_with("WARN") && l.contains("peer has not joined")),
            "expected WARN log for PeerNotJoined: {captured:?}"
        );
        assert!(
            captured
                .iter()
                .any(|l| l.starts_with("DEBUG") && l.contains("Sending error response to client")),
            "expected DEBUG log at send boundary: {captured:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn delegate_response_closed_subscription_channel_logs_debug_not_error() {
        let (op_manager, _guards) =
            build_test_node("delegate-closed-sub-ch", true, false, Ok(Vec::new())).await;
        let (tx, rx) = mpsc::channel(1);
        drop(rx);
        let mut req = OpenRequest::new(
            ClientId::next(),
            Box::new(ClientRequest::DelegateOp(
                DelegateRequest::ApplicationMessages {
                    key: test_delegate_key(),
                    params: Parameters::from(vec![]),
                    inbound: Vec::<InboundDelegateMsg>::new(),
                },
            )),
        );
        req.notification_channel = Some(tx);

        let (logs, guard) = test_log_capture::install();
        let res = process_open_request(req, op_manager, None).await.await;
        drop(guard);
        assert!(matches!(res, Ok(None)));
        let captured = logs.lock().unwrap();
        assert!(
            !captured.iter().any(|l| l.starts_with("ERROR")),
            "closed subscription channel on delegate response must not log ERROR: {captured:?}"
        );
        assert!(
            captured
                .iter()
                .any(|l| l.starts_with("DEBUG") && l.contains("delegate response dropped")),
            "closed subscription channel must log at DEBUG: {captured:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn network_get_subscribe_without_listener_logs_debug_not_warn() {
        let (op_manager, _guards) =
            build_test_node("net-get-no-listener", true, false, Ok(Vec::new())).await;
        let req = OpenRequest::new(
            ClientId::next(),
            Box::new(ClientRequest::ContractOp(ContractRequest::Get {
                key: *test_contract().key().id(),
                return_contract_code: false,
                subscribe: true,
                blocking_subscribe: false,
            })),
        );

        let (logs, guard) = test_log_capture::install();
        // We only need process_open_request to advance past the network-GET
        // subscription_listener check; op_manager has no ring peers so it may
        // fail cleanly right after the check.
        let _outcome = process_open_request(req, op_manager, None).await.await;
        drop(guard);
        let captured = logs.lock().unwrap();
        assert!(
            !captured
                .iter()
                .any(|l| l.starts_with("WARN") && l.contains("subscription_listener")),
            "network GET subscribe=true with no subscription_listener must not log WARN: {captured:?}"
        );
        assert!(
            captured
                .iter()
                .any(|l| l.starts_with("DEBUG") && l.contains("subscription_listener")),
            "network GET subscribe=true with no subscription_listener must log at DEBUG: {captured:?}"
        );
    }

    /// #6636: a local GET miss (contract bytes on disk, connected peer, neither
    /// subscribed nor in-mesh local interest -> falls through to network) must
    /// NOT touch hosting (`client_read_count` stays 0 and `local_client_access`
    /// stays false), while a locally served hit increments `client_read_count`
    /// by 1 and marks `local_client_access`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn local_get_miss_does_not_touch_hosting_while_local_hit_does() {
        let contract = test_contract();
        let key = contract.key();

        // 1. Connected node with unsubscribed, non-interest hosted contract:
        //    `should_serve_local_copy` is false -> must NOT touch hosting.
        let (miss_op, _guards_miss) =
            build_test_node("local-get-miss-no-touch", true, true, Ok(Vec::new())).await;
        let peer_addr: std::net::SocketAddr = "127.0.0.1:41999".parse().unwrap();
        let peer_pk = crate::transport::TransportPublicKey::from_bytes([0x55; 32]);
        let _ = miss_op.ring.connection_manager.add_connection(
            crate::ring::Location::new(0.4),
            peer_addr,
            peer_pk,
            false,
        );
        miss_op.ring.admit_contract(
            key,
            64,
            crate::ring::AccessType::Put,
            crate::ring::HostingCause::TransitPut,
            crate::ring::DemandOrigin::TransitPut,
            crate::ring::AdmissionPolicy::Unconditional,
        );
        let req_miss = OpenRequest::new(
            ClientId::next(),
            Box::new(ClientRequest::ContractOp(ContractRequest::Get {
                key: *key.id(),
                return_contract_code: false,
                subscribe: false,
                blocking_subscribe: false,
            })),
        );
        let miss_res = process_open_request(req_miss, miss_op.clone(), None)
            .await
            .await;
        assert!(
            !matches!(miss_res, Ok(Some(_))),
            "connected node without local interest must not serve locally, got {miss_res:?}"
        );
        let miss_entry = miss_op
            .ring
            .hosted_entry_for_test(&key)
            .expect("hosted entry present");
        assert_eq!(
            miss_entry.client_read_count, 0,
            "local GET miss falling through to network must not increment client_read_count"
        );
        assert!(
            !miss_entry.local_client_access,
            "local GET miss falling through to network must not mark local_client_access"
        );

        // 2. Isolated node (0 connections) with hosted contract:
        //    `should_serve_local_copy` is true -> touches hosting exactly once.
        let (hit_op, _guards_hit) =
            build_test_node("local-get-hit-touches", true, true, Ok(Vec::new())).await;
        hit_op.ring.admit_contract(
            key,
            64,
            crate::ring::AccessType::Put,
            crate::ring::HostingCause::TransitPut,
            crate::ring::DemandOrigin::TransitPut,
            crate::ring::AdmissionPolicy::Unconditional,
        );
        let req_hit = OpenRequest::new(
            ClientId::next(),
            Box::new(ClientRequest::ContractOp(ContractRequest::Get {
                key: *key.id(),
                return_contract_code: false,
                subscribe: false,
                blocking_subscribe: false,
            })),
        );
        let hit_res = process_open_request(req_hit, hit_op.clone(), None)
            .await
            .await;
        assert!(
            matches!(hit_res, Ok(Some(_))),
            "isolated node with local state must serve locally, got {hit_res:?}"
        );
        let hit_entry = hit_op
            .ring
            .hosted_entry_for_test(&key)
            .expect("hosted entry present");
        assert_eq!(
            hit_entry.client_read_count, 1,
            "locally served client GET hit must increment client_read_count by 1"
        );
        assert!(
            hit_entry.local_client_access,
            "locally served client GET hit must mark local_client_access"
        );
    }

    /// #6409. A contract that a delegate here has PUT is read locally while it is
    /// still being published. This node does not host it yet and no other node
    /// has it, so a GET sent to the network would find nothing.
    ///
    /// FALSIFY: gate the client GET on `interest_manager.has_local_interest`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_delegates_contract_is_served_locally_while_it_is_being_published() {
        let key = test_contract().key();
        let (op_manager, _guards) =
            build_test_node("get-pending-delegate-put", true, true, Ok(Vec::new())).await;
        let _ = op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::new(0.4),
            "127.0.0.1:41998".parse().unwrap(),
            crate::transport::TransportPublicKey::from_bytes([0x56; 32]),
            false,
        );
        let get = || {
            OpenRequest::new(
                ClientId::next(),
                Box::new(ClientRequest::ContractOp(ContractRequest::Get {
                    key: *key.id(),
                    return_contract_code: false,
                    subscribe: false,
                    blocking_subscribe: false,
                })),
            )
        };

        let pending = op_manager
            .delegate_puts
            .hold_for_test(*key.id(), &test_delegate_key());
        let served = process_open_request(get(), op_manager.clone(), None)
            .await
            .await;
        assert!(matches!(served, Ok(Some(_))), "{served:?}");

        drop(pending);
        let routed = process_open_request(get(), op_manager.clone(), None)
            .await
            .await;
        assert!(!matches!(routed, Ok(Some(_))), "{routed:?}");

        let _pending = op_manager
            .delegate_puts
            .hold_for_test(*key.id(), &test_delegate_key());
        op_manager.ring.contract_ban_list.ban(
            *key.id(),
            tokio::time::Instant::now() + std::time::Duration::from_secs(3600),
            crate::ring::contract_ban_list::BanReason::AutoMad,
        );
        let banned = process_open_request(get(), op_manager, None).await.await;
        assert!(!matches!(banned, Ok(Some(_))), "{banned:?}");
    }
}
