//! SUBSCRIBE operation: registers downstream interest in a contract
//! and threads UPDATE broadcasts back through the subscription tree.
//!
//! Every SUBSCRIBE wire variant dispatches unconditionally:
//!
//! - `SubscribeMsg::Request` → `op_ctx_task::start_relay_subscribe`
//! - `SubscribeMsg::Response` → reply bypass to originator waiter
//! - `SubscribeMsg::Unsubscribe` → `handle_unsubscribe_inbound`
//! - `SubscribeMsg::ForwardingAck` → no-op telemetry hook
//!
//! The wire-format types, the originator-shared helpers
//! (`InitialRequest`, `prepare_initial_request`,
//! `complete_local_subscription`, `wait_for_contract_with_timeout_for_relay`,
//! `wait_for_inflight_put_for_relay`),
//! the inbound `Unsubscribe` handler, and
//! `register_downstream_subscriber` survive here because the
//! drivers consume them.

use std::sync::Arc;

use either::Either;

pub(crate) use self::messages::{SubscribeMsg, SubscribeMsgResult};
use super::OpError;
use super::bootstrap::bootstrap_gateway_target;
use super::relay_admission::RelayDriverPermit;
use crate::ring::PeerKeyLocation;
use crate::tracing::NetEventLog;
use crate::{
    message::{InnerMessage, Transaction},
    node::OpManager,
    ring::Location,
};
use freenet_stdlib::prelude::*;
use serde::{Deserialize, Serialize};
use tokio::time::{Duration, sleep};

/// Maximum peers to try per hop (breadth search).
/// (GET's former DEFAULT_MAX_BREADTH no longer exists — its selection
/// uses k=1 per advance; this constant is now SUBSCRIBE-only.)
pub(super) const MAX_BREADTH: usize = 3;

/// Maximum retry rounds (each round queries k_closest for new candidates).
/// (No longer tied to GET's MAX_RETRIES, which is 3; this constant is
/// SUBSCRIBE-only.)
pub(super) const MAX_RETRIES: usize = 10;

/// Base inter-attempt delay for the Phase 2b client-subscribe retry loop.
///
/// The task-per-transaction driver loops `send_and_await` → advance →
/// `send_and_await` with no time spent in the event loop between
/// attempts. Legacy got incidental backoff from cycling through the
/// event loop; the task-per-tx driver does not. Without a delay, a
/// contract no peer hosts lets one client subscribe burn
/// `MAX_BREADTH * MAX_RETRIES` (= 30) attempts as fast as the network
/// replies — a topology-wide DoS vector (see #3808).
///
/// 50ms is the issue's suggested ballpark: large enough to break the
/// tight reply-driven spin loop (worst case 30 attempts now span ~1.5s
/// of pacing instead of completing in a few network round-trips), small
/// enough to be negligible against the `OPERATION_TTL`-bounded per-attempt
/// cost of a real subscribe. Per-attempt jitter (±20%) is applied on top
/// to avoid synchronised retry waves across many clients.
pub(super) const RETRY_BASE_DELAY: Duration = Duration::from_millis(50);

/// Timeout for waiting on contract storage notification.
/// Used when a subscription arrives before the contract has been propagated via PUT,
/// and while a subscription fetches the contract with a GET.
pub(super) const CONTRACT_WAIT_TIMEOUT_MS: u64 = 2_000;

/// How long a forwarded SUBSCRIBE whose body did not arrive within
/// [`CONTRACT_WAIT_TIMEOUT_MS`] goes on waiting for it, off the driver, to
/// register the requester then. The wait also ends when the GET does. On a busy
/// gateway one relayed SUBSCRIBE in ten took longer than 2 s, and nearly all
/// of those less than 60 s (January 2027).
const LATE_BODY_WAIT: Duration = crate::config::OPERATION_TTL;

/// Why a relayed SUBSCRIBE ended with no downstream subscriber registered
/// although this node held, or was handed, the contract. A refusal on the local
/// hit that the forwarded path later registers is not counted. Each cause has
/// its own remedy, so the router snapshot counts them separately.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum UnadmittedCause {
    /// The relay-lane contract-handler query was refused or timed out.
    LaneOverload,
    /// The stored state and code do not match, or the code is missing.
    CannotHost,
    /// The contract was evicted from the hosting cache before the
    /// registration completed.
    EvictedDuringRegistration,
    /// Hosting the contract would have evicted one that has subscribers.
    NoRoom,
}

impl UnadmittedCause {
    /// Number of causes, the length of the per-cause counter arrays.
    pub(crate) const COUNT: usize = 4;

    /// Position in the per-cause counter arrays: `[lane overload, cannot
    /// host, evicted during registration, no room]`.
    pub(crate) const fn index(self) -> usize {
        match self {
            Self::LaneOverload => 0,
            Self::CannotHost => 1,
            Self::EvictedDuringRegistration => 2,
            Self::NoRoom => 3,
        }
    }
}

/// Result of [`finalize_host_subscribe`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum HostFormation {
    /// The requester was registered and the node hosts the contract.
    Registered,
    /// The body has not arrived; nothing was registered. On the forwarded path
    /// [`register_when_body_arrives`] still registers the requester if the body
    /// comes later.
    FetchFailed,
    /// The contract could not be admitted; nothing was registered.
    Unadmitted(UnadmittedCause),
}

/// Records at most one unadmitted-subscribe cause per relayed request, when
/// dropped, so a request that fails on the local hit and again on the
/// forwarded path is counted once.
pub(super) struct UnadmittedRecorder<'a> {
    op_manager: &'a OpManager,
    cause: Option<UnadmittedCause>,
}

impl<'a> UnadmittedRecorder<'a> {
    pub(super) fn new(op_manager: &'a OpManager) -> Self {
        Self {
            op_manager,
            cause: None,
        }
    }

    /// Forget the noted cause: the request was registered after all.
    pub(super) fn clear(&mut self) {
        self.cause = None;
    }

    /// Note the cause; the first one wins.
    pub(super) fn note(&mut self, cause: UnadmittedCause) {
        self.cause.get_or_insert(cause);
    }
}

impl Drop for UnadmittedRecorder<'_> {
    fn drop(&mut self) {
        if let Some(cause) = self.cause {
            self.op_manager.ring.record_subscribe_unadmitted(cause);
        }
    }
}

/// Outcome of a local contract presence check in relay subscribe paths.
pub(super) enum LocalContractWait {
    /// Contract state and code are both stored locally.
    Found(ContractKey),
    /// Contract is not present locally.
    Missing,
    /// The contract handler refused or timed out on the query (`ContractQueueFull`,
    /// `NoEvHandlerResponse`, or `HandlerTimeout` on the relay lane).
    HandlerOverloaded,
}

/// Whether this node holds the contract: its state AND its code. A copy
/// without code is not one this node can host, so it counts as `Missing`.
pub(super) async fn has_contract_for_relay(
    op_manager: &OpManager,
    instance_id: ContractInstanceId,
    originator_loopback: bool,
) -> Result<LocalContractWait, OpError> {
    local_contract_lookup(op_manager, instance_id, originator_loopback, true).await
}

/// [`has_contract_for_relay`] for callers that only need the state (an inbound
/// `Unsubscribe` removes a registration whatever the node still stores).
async fn has_contract_state_for_relay(
    op_manager: &OpManager,
    instance_id: ContractInstanceId,
    originator_loopback: bool,
) -> Result<LocalContractWait, OpError> {
    local_contract_lookup(op_manager, instance_id, originator_loopback, false).await
}

async fn local_contract_lookup(
    op_manager: &OpManager,
    instance_id: ContractInstanceId,
    originator_loopback: bool,
    require_code: bool,
) -> Result<LocalContractWait, OpError> {
    let query = crate::contract::ContractHandlerEvent::GetQuery {
        instance_id,
        return_contract_code: require_code,
    };
    let result = if originator_loopback {
        op_manager
            .notify_contract_handler_prioritized(query, crate::contract::Priority::ClientLocal)
            .await
    } else {
        op_manager.notify_contract_handler_relay(query).await
    };
    let event = match result {
        Ok(event) => event,
        Err(
            crate::contract::ContractError::NoEvHandlerResponse
            | crate::contract::ContractError::HandlerTimeout(_),
        ) if !originator_loopback => {
            return Ok(LocalContractWait::HandlerOverloaded);
        }
        Err(err) => return Err(OpError::from(err)),
    };
    if let crate::contract::ContractHandlerEvent::GetResponse { key, response } = event {
        match response {
            Ok(crate::contract::StoreResponse {
                state: Some(_),
                contract,
            }) => {
                if let Some(key) = key
                    && (contract.is_some() || !require_code)
                {
                    return Ok(LocalContractWait::Found(key));
                }
            }
            Err(ref err) if err.is_contract_queue_full() => {
                return Ok(LocalContractWait::HandlerOverloaded);
            }
            Ok(_) | Err(_) => {}
        }
    }
    Ok(LocalContractWait::Missing)
}

/// Wait for a contract to become available locally, using relay-aware handler
/// queries.
///
/// Queries the contract handler on `Priority::ClientLocal` for originator
/// loopback and via [`OpManager::notify_contract_handler_relay`] for remote
/// peers, short-circuiting immediately without sleeping when the relay lane
/// refuses or times out on the query.
pub(super) async fn wait_for_contract_with_timeout_for_relay(
    op_manager: &OpManager,
    instance_id: ContractInstanceId,
    timeout_ms: u64,
    originator_loopback: bool,
) -> Result<LocalContractWait, OpError> {
    match has_contract_for_relay(op_manager, instance_id, originator_loopback).await? {
        LocalContractWait::Missing => {}
        other @ (LocalContractWait::Found(_) | LocalContractWait::HandlerOverloaded) => {
            return Ok(other);
        }
    }

    let notifier = op_manager.wait_for_contract(instance_id);

    match has_contract_for_relay(op_manager, instance_id, originator_loopback).await? {
        LocalContractWait::Missing => {}
        other @ (LocalContractWait::Found(_) | LocalContractWait::HandlerOverloaded) => {
            return Ok(other);
        }
    }

    crate::deterministic_select! {
        _ = notifier => {},
        _ = sleep(Duration::from_millis(timeout_ms)) => {},
    }

    has_contract_for_relay(op_manager, instance_id, originator_loopback).await
}

/// Check local contract availability for a relay SUBSCRIBE hop, waiting up to
/// `timeout_ms` only when a PUT for `instance_id` is in flight on this node
/// (#6513).
///
/// Without an in-flight PUT, this returns `LocalContractWait::Missing` after a
/// single local check (0 ms sleep) so intermediate hops forward immediately
/// instead of sleeping `CONTRACT_WAIT_TIMEOUT_MS` per hop.
///
/// If an in-flight PUT finishes storing while poll 1 is running, the snapshot
/// taken before poll 1 ensures poll 2 still observes the stored contract. If
/// the last in-flight PUT exits without storing (error, skip, or cancel), the
/// completion watch channel wakes the wait immediately instead of burning the
/// remaining timeout.
pub(super) async fn wait_for_inflight_put_for_relay(
    op_manager: &OpManager,
    instance_id: ContractInstanceId,
    timeout_ms: u64,
    originator_loopback: bool,
) -> Result<LocalContractWait, OpError> {
    let put_was_inflight = op_manager.has_inflight_put(&instance_id);
    let store_seq_before = op_manager.contract_store_seq();
    match has_contract_for_relay(op_manager, instance_id, originator_loopback).await? {
        LocalContractWait::Missing => {}
        other @ (LocalContractWait::Found(_) | LocalContractWait::HandlerOverloaded) => {
            return Ok(other);
        }
    }

    let mut put_done = op_manager.subscribe_inflight_put_done(&instance_id);
    let store_seq_after = op_manager.contract_store_seq();
    if !put_was_inflight && put_done.is_none() && store_seq_after == store_seq_before {
        return Ok(LocalContractWait::Missing);
    }

    // If a PUT completed during poll 1 (`put_done` is `None`), check storage
    // once without allocating a `contract_waiters` entry. Track
    // `contract_store_seq` across poll 2 too, so a replacement PUT that both
    // starts and commits strictly during poll 2 is still caught.
    if put_done.is_none() {
        let poll2_seq_before = op_manager.contract_store_seq();
        match has_contract_for_relay(op_manager, instance_id, originator_loopback).await? {
            LocalContractWait::Missing => {}
            other @ (LocalContractWait::Found(_) | LocalContractWait::HandlerOverloaded) => {
                return Ok(other);
            }
        }
        put_done = op_manager.subscribe_inflight_put_done(&instance_id);
        if put_done.is_none() && op_manager.contract_store_seq() != poll2_seq_before {
            return has_contract_for_relay(op_manager, instance_id, originator_loopback).await;
        }
    }

    let Some(mut done_rx) = put_done else {
        return Ok(LocalContractWait::Missing);
    };

    // Single shared deadline and single `contract_waiters` registration across
    // any sequential replacement PUTs (e.g. `RequestCodeHash -> NeedCode ->
    // Request`), bounding total wait to `timeout_ms` without duplicate storage
    // polls or orphaned `oneshot::Sender` entries on generation turnover.
    let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout_ms);
    let mut notifier = op_manager.wait_for_contract(instance_id);
    match has_contract_for_relay(op_manager, instance_id, originator_loopback).await? {
        LocalContractWait::Missing => {}
        other @ (LocalContractWait::Found(_) | LocalContractWait::HandlerOverloaded) => {
            return Ok(other);
        }
    }

    loop {
        let woke_by_done = crate::deterministic_select! {
            _ = &mut notifier => false,
            _ = done_rx.changed() => true,
            _ = tokio::time::sleep_until(deadline) => false,
        };

        if !woke_by_done {
            return has_contract_for_relay(op_manager, instance_id, originator_loopback).await;
        }

        // The previous in-flight PUT generation finished. Check whether it
        // stored the contract, and if not, whether a replacement PUT is now in
        // flight within the remaining timeout budget.
        let post_done_seq_before = op_manager.contract_store_seq();
        match has_contract_for_relay(op_manager, instance_id, originator_loopback).await? {
            LocalContractWait::Missing => {}
            other @ (LocalContractWait::Found(_) | LocalContractWait::HandlerOverloaded) => {
                return Ok(other);
            }
        }

        if tokio::time::Instant::now() >= deadline {
            return Ok(LocalContractWait::Missing);
        }

        match op_manager.subscribe_inflight_put_done(&instance_id) {
            Some(next_rx) => {
                done_rx = next_rx;
            }
            None => {
                if op_manager.contract_store_seq() != post_done_seq_before {
                    return has_contract_for_relay(op_manager, instance_id, originator_loopback)
                        .await;
                }
                return Ok(LocalContractWait::Missing);
            }
        }
    }
}

/// Outcome of [`prepare_initial_request`]: the decision about how to originate
/// a subscribe request based on the node's current ring state and contract
/// availability.
///
/// This type exists so all driver subscribe entry points
/// (`op_ctx_task::run_client_subscribe`,
/// `op_ctx_task::run_renewal_subscribe`,
/// `op_ctx_task::run_executor_subscribe`) share the "which peer, or
/// local-complete, or give up?" decision logic without duplicating
/// `k_closest_potentially_hosting` + fallback + local-completion
/// handling.
///
/// The returned values describe what the caller should do; the helper does
/// NOT mutate `op_manager` or push state. Any side-effects (emitting
/// telemetry via `NetEventLog::subscribe_request`, calling
/// `complete_local_subscription`, sending the wire message) are the
/// caller's responsibility.
#[derive(Debug)]
pub(super) enum InitialRequest {
    /// Contract is available locally and no network round-trip is required.
    /// Caller should call [`complete_local_subscription`] with the original
    /// transaction id and propagate its result.
    LocallyComplete { key: ContractKey },
    /// No remote peers could be found and the contract is not available
    /// locally. Caller should return `RingError::NoHostingPeers`.
    NoHostingPeers,
    /// Peer has not joined the ring yet (no own location) and the contract is
    /// not available locally. Caller should return `RingError::PeerNotJoined`.
    PeerNotJoined,
    /// A target peer was selected and the caller should send a
    /// `SubscribeMsg::Request` to it. `visited` and `alternatives` carry the
    /// routing state the caller must thread into its retry logic.
    NetworkRequest {
        /// The chosen target peer (already removed from `alternatives`).
        target: PeerKeyLocation,
        /// Socket address of `target`; pre-resolved for convenience.
        target_addr: std::net::SocketAddr,
        /// Bloom filter of visited peers, already including `own_addr` and
        /// `target_addr`, keyed on the transaction passed in. For the caller's
        /// own peer selection only: `SubscribeMsg::Request.visited` must be
        /// keyed on the id of the message that carries it.
        visited: super::VisitedPeers,
        /// Remaining k_closest candidates not yet tried at this hop.
        alternatives: Vec<PeerKeyLocation>,
        /// Initial HTL for the request (= `op_manager.ring.max_hops_to_live`).
        htl: usize,
        /// `target` is a configured gateway chosen because the ring was empty
        /// (the #4361 bootstrap fallback). Such a gateway does not hold us as
        /// a ring connection, so it cannot register us as its downstream
        /// subscriber; a `Subscribed` from it makes the lease provisional
        /// (#2524).
        via_bootstrap_gateway: bool,
    },
}

/// Compute the initial "where do we send this subscribe, or do we complete
/// locally?" decision for a subscribe request.
///
/// All driver subscribe entry points (`op_ctx_task::run_client_subscribe`,
/// `run_renewal_subscribe`, `run_executor_subscribe`) reuse the same ring
/// lookup / fallback / local-completion logic via this helper. The helper is
/// pure modulo telemetry emission: it calls `NetEventLog::subscribe_request`
/// on the `NetworkRequest` branch so all callers get identical event logs,
/// but it does not mutate `op_manager` state.
///
/// Decision branches:
///
/// 1. If the peer has no ring location (hasn't joined), check local contract
///    availability and either complete locally or return `PeerNotJoined`.
/// 2. Query `k_closest_potentially_hosting` with `own_addr` already visited.
///    If it returns candidates, take the first as the target.
/// 3. If `k_closest` returned empty, fall back to any connected peer that
///    hasn't been visited (sorted by location for determinism).
/// 4. If no fallback is available either, check local contract availability
///    one more time (standalone node / sole holder case) and either complete
///    locally or return `NoHostingPeers`.
///
/// When `first_hop` is `Some(holder)`, the ring-selection block (branches 2–4)
/// is bypassed entirely and `holder` is used as the target directly (a directed
/// subscribe, e.g. driven by a received `SubscribeHint`). The peer-not-joined
/// check still applies. There are no alternatives in this mode.
///
/// `log_as` says whether this selection is the one that routes, for the routing
/// dataset: a pre-check whose network result is discarded passes `Unlogged`,
/// and then writes no bypass lines either.
pub(super) async fn prepare_initial_request(
    op_manager: &OpManager,
    id: Transaction,
    instance_id: ContractInstanceId,
    is_renewal: bool,
    first_hop: Option<PeerKeyLocation>,
    log_as: crate::router::dataset::DecisionLog,
) -> Result<InitialRequest, OpError> {
    let own_addr = match op_manager.ring.connection_manager.peer_addr() {
        Ok(addr) => addr,
        Err(_) => {
            // Peer hasn't joined the network yet - check if contract is available locally
            if let Some(key) = super::has_contract(op_manager, instance_id).await? {
                tracing::info!(
                    tx = %id,
                    contract = %key,
                    phase = "local_complete",
                    "Peer not joined, but contract available locally - completing subscription locally"
                );
                return Ok(InitialRequest::LocallyComplete { key });
            }
            tracing::warn!(
                tx = %id,
                contract = %instance_id,
                phase = "peer_not_joined",
                "Cannot subscribe: peer has not joined network yet and contract not available locally"
            );
            return Ok(InitialRequest::PeerNotJoined);
        }
    };

    // IMPORTANT: Even if we have the contract locally (e.g., from PUT forwarding),
    // we MUST send a Subscribe::Request to the network to register ourselves as a
    // downstream subscriber in the subscription tree. Otherwise, when the contract
    // is updated at the source, we won't receive the update because we're not
    // registered in the upstream peer's subscriber list.
    //
    // The local subscription completion happens when we receive the Response back.
    // This ensures proper subscription tree management for update propagation.

    // Find a peer to forward the request to (needed even if we have contract locally)
    let mut visited = super::VisitedPeers::new(&id);
    visited.mark_visited(own_addr);

    // Set when the target is the bootstrap gateway of an empty ring (below).
    let mut via_bootstrap_gateway = false;

    // Directed subscribe: a caller (e.g. a received SubscribeHint) named the
    // first hop explicitly. Bypass ring selection and target `holder` directly,
    // with no alternatives.
    let (target, candidates): (PeerKeyLocation, Vec<PeerKeyLocation>) = if let Some(holder) =
        first_hop
    {
        tracing::debug!(
            tx = %id,
            contract = %instance_id,
            target = ?holder.socket_addr(),
            phase = "directed_first_hop",
            "Using caller-supplied first hop for subscription (bypassing ring selection)"
        );
        if log_as != crate::router::dataset::DecisionLog::Unlogged {
            crate::router::dataset::record_bypass(
                crate::node::network_status::OpType::Subscribe,
                crate::ring::Location::from(&instance_id),
                &holder,
                crate::router::dataset::UncapturedReason::DirectedFirstHop,
            );
        }
        (holder, Vec::new())
    } else {
        let mut candidates = op_manager.ring.k_closest_potentially_hosting(
            log_as,
            &instance_id,
            &visited,
            MAX_BREADTH,
        );

        // First try the best candidates from k_closest_potentially_hosting.
        // If that returns empty, fall back to any available connection.
        // This ensures we join the subscription tree even when the routing algorithm
        // can't find ideal candidates (e.g., due to timing or location filtering).
        let target = if !candidates.is_empty() {
            candidates.remove(0)
        } else {
            // k_closest_potentially_hosting returned empty - try any connected peer as fallback.
            // The subscription will be forwarded toward the contract location.
            let connections = op_manager
                .ring
                .connection_manager
                .get_connections_by_location();
            // Sort keys for deterministic iteration order (HashMap iteration is non-deterministic)
            let mut sorted_keys: Vec<_> = connections.keys().collect();
            sorted_keys.sort();
            let fallback_target = sorted_keys
                .into_iter()
                .filter_map(|loc| connections.get(loc))
                .flatten()
                .find(|conn| {
                    conn.location
                        .socket_addr()
                        .map(|addr| !visited.probably_visited(addr))
                        .unwrap_or(false)
                })
                .map(|conn| conn.location.clone());

            match fallback_target {
                Some(target) => {
                    tracing::debug!(
                        tx = %id,
                        contract = %instance_id,
                        target = ?target.socket_addr(),
                        phase = "fallback_routing",
                        "Using fallback connection for subscription (k_closest returned empty)"
                    );
                    if log_as != crate::router::dataset::DecisionLog::Unlogged {
                        crate::router::dataset::record_bypass(
                            crate::node::network_status::OpType::Subscribe,
                            crate::ring::Location::from(&instance_id),
                            &target,
                            crate::router::dataset::UncapturedReason::AnyConnectionFallback,
                        );
                    }
                    target
                }
                None => {
                    // Bootstrap fallback (#4361 / #4365): the ring-connection
                    // scan above sees only promoted ring peers
                    // (`get_connections_by_location`), so an empty-ring node
                    // finds nothing here even though it holds a live transient
                    // gateway connection. Route the initial request via a
                    // configured gateway so a freshly-bootstrapped node can
                    // still join the subscription tree, before falling back to
                    // local completion / NoHostingPeers.
                    if let Some((gateway, gateway_addr)) =
                        bootstrap_gateway_target(op_manager, |addr| visited.probably_visited(addr))
                    {
                        tracing::info!(
                            tx = %id,
                            contract = %instance_id,
                            gateway = %gateway_addr,
                            phase = "bootstrap_gateway",
                            "subscribe: ring empty — routing initial request via configured gateway"
                        );
                        if log_as != crate::router::dataset::DecisionLog::Unlogged {
                            crate::router::dataset::record_bypass(
                                crate::node::network_status::OpType::Subscribe,
                                crate::ring::Location::from(&instance_id),
                                &gateway,
                                crate::router::dataset::UncapturedReason::BootstrapGateway,
                            );
                        }
                        via_bootstrap_gateway = true;
                        gateway
                    } else if let Some(key) = super::has_contract(op_manager, instance_id).await? {
                        // No gateway either - fall back to local completion only if isolated.
                        // This handles a standalone node or when we're the only node with the contract.
                        tracing::info!(
                            tx = %id,
                            contract = %key,
                            phase = "local_complete",
                            "Contract available locally and no network connections, completing subscription locally"
                        );
                        return Ok(InitialRequest::LocallyComplete { key });
                    } else {
                        tracing::warn!(tx = %id, contract = %instance_id, phase = "error", "No remote peers available for subscription");
                        return Ok(InitialRequest::NoHostingPeers);
                    }
                }
            }
        };
        (target, candidates)
    };

    let target_addr = target
        .socket_addr()
        .expect("target must have socket address");
    visited.mark_visited(target_addr);

    tracing::debug!(
        tx = %id,
        contract = %instance_id,
        is_renewal,
        target_peer = %target_addr,
        "subscribe: forwarding Request to target peer"
    );

    // Emit telemetry for subscribe request initiation so both legacy and
    // driver paths produce identical `NetEventLog::subscribe_request`
    // events.
    if let Some(event) = NetEventLog::subscribe_request(
        &id,
        &op_manager.ring,
        instance_id,
        target.clone(),
        op_manager.ring.max_hops_to_live,
    ) {
        op_manager.ring.register_events(Either::Left(event)).await;
    }

    Ok(InitialRequest::NetworkRequest {
        target,
        target_addr,
        visited,
        alternatives: candidates,
        htl: op_manager.ring.max_hops_to_live,
        via_bootstrap_gateway,
    })
}

/// Complete a **standalone** local subscription by notifying the client layer.
///
/// **IMPORTANT:** Only used when no remote peers are available (standalone
/// node). For normal network subscriptions, the driver awaits the wire
/// `Response` and publishes through `result_router_tx`.
///
/// **Architecture Note (Issue #2075):**
/// Local client subscriptions are deliberately kept separate from network subscriptions:
/// - **Network subscriptions** are stored in `ring.hosting_manager.subscribers` and are used
///   for peer-to-peer UPDATE propagation between nodes.
/// - **Local subscriptions** are managed by the contract executor via `update_notifications`
///   channels, which deliver `UpdateNotification` directly to WebSocket clients.
async fn complete_local_subscription(
    op_manager: &OpManager,
    id: Transaction,
    key: ContractKey,
    is_renewal: bool,
    interest: InterestOwner,
) -> Result<(), OpError> {
    tracing::debug!(
        %key,
        tx = %id,
        is_renewal,
        "Local subscription completed - client will receive updates via executor notification channel"
    );

    // Register local interest so that ChangeInterests from peers get
    // processed. Enables bidirectional interest discovery: when peers
    // announce they seed this contract, our has_local_interest() check
    // passes, and we register their peer interest, enabling direct
    // update broadcasts from them to us.
    take_subscribe_interest(op_manager, key, interest, is_renewal).await;

    // Notify client layer that subscription is complete. The actual update
    // delivery happens through the executor's update_notifications when
    // contract state changes, not through network broadcast targets.
    op_manager
        .notify_node_event(crate::message::NodeEvent::LocalSubscribeComplete {
            tx: id,
            key,
            subscribed: true,
            is_renewal,
        })
        .await?;

    op_manager.completed(id);
    Ok(())
}

/// Result of [`fetch_contract_if_missing`].
pub(super) enum BodyFetch {
    /// State and code are stored here.
    Held,
    /// They are not, or not yet. `running` resolves when the GET fetching them
    /// for a relayed SUBSCRIBE ends; `None` when there is no such GET.
    Missing {
        running: Option<tokio::sync::oneshot::Receiver<()>>,
    },
}

/// Fetch the contract body locally if we do not already have it.
///
/// Fire-and-forget GET sub-op + bounded wait for the contract to land in
/// local storage. Used by the originator finalization helper so that a
/// peer that successfully subscribed to a contract it had never seen can
/// answer subsequent GETs from local state rather than returning
/// `get_not_found`. See issue #4223 — the v0.2.51+ task-per-tx SUBSCRIBE
/// migration dropped this call, leaving subscribers with the lease
/// installed but no contract body, so 37% of GETs that routed through a
/// subscriber were returning NotFound.
///
/// Returns [`BodyFetch::Held`] if the contract is locally available after the
/// fetch attempt (including the case where it was already present),
/// [`BodyFetch::Missing`] if it could not be obtained within `CONTRACT_WAIT_TIMEOUT_MS`
/// (the originator's subscribe still completes — the contract may arrive
/// later via UPDATE), and `Err` only for local infrastructure failures
/// (channel closed, etc.).
///
/// `driver_permit` is the relay driver permit of the SUBSCRIBE this fetch is
/// for, or `None` when it is this node's own. The GET holds the permit until
/// it ends, which can be long after this function has stopped waiting.
pub(super) async fn fetch_contract_if_missing(
    op_manager: &OpManager,
    instance_id: ContractInstanceId,
    directed_holder: Option<PeerKeyLocation>,
    driver_permit: Option<&Arc<RelayDriverPermit>>,
) -> Result<BodyFetch, OpError> {
    let originator_loopback = driver_permit.is_none();
    match has_contract_for_relay(op_manager, instance_id, originator_loopback).await? {
        LocalContractWait::Found(_) => return Ok(BodyFetch::Held),
        LocalContractWait::HandlerOverloaded if !originator_loopback => {
            return Ok(BodyFetch::Missing { running: None });
        }
        LocalContractWait::HandlerOverloaded | LocalContractWait::Missing => {}
    }

    // Spawn the sub-op GET. We drop the receiver/transaction — we don't care
    // about the structured `SubOpGetOutcome`, only the side effect of caching
    // the contract locally. `wait_for_contract_with_timeout_for_relay` (storage
    // poll + wait_for_contract channel + timeout) detects arrival.
    let running = match (driver_permit, directed_holder) {
        // A relayed SUBSCRIBE's fetch is the peer's demand, not this node's.
        (Some(permit), holder) => {
            let (_tx, ended) = super::get::op_ctx_task::start_relay_subscribe_get(
                op_manager,
                instance_id,
                holder,
                permit.clone(),
            );
            Some(ended)
        }
        // Placement nudge: fetch the body THROUGH the holder, not greedily.
        // A greedy GET toward the key could dead-end at the close non-hosting
        // cluster (the very failure the migration resolves), leaving this peer
        // subscribed-but-bodyless.
        (None, Some(holder)) => {
            let _tx = super::get::op_ctx_task::start_targeted_sub_op_get(
                op_manager,
                instance_id,
                holder,
                crate::ring::DemandOrigin::RepairSubOp,
                crate::contract::PutOrigin::GetCacheWrite,
            );
            None
        }
        (None, None) => {
            let (_tx, _rx) = super::get::op_ctx_task::start_sub_op_get(
                op_manager,
                instance_id,
                true,
                crate::ring::DemandOrigin::RepairSubOp,
            );
            None
        }
    };

    match wait_for_contract_with_timeout_for_relay(
        op_manager,
        instance_id,
        CONTRACT_WAIT_TIMEOUT_MS,
        originator_loopback,
    )
    .await?
    {
        LocalContractWait::Found(_) => Ok(BodyFetch::Held),
        LocalContractWait::Missing | LocalContractWait::HandlerOverloaded => {
            Ok(BodyFetch::Missing { running })
        }
    }
}

/// Finalize an originator-side subscribe success.
///
/// Called from the task-per-tx SUBSCRIBE driver
/// (`op_ctx_task::drive_client_subscribe_inner`) after a `Subscribed`
/// reply arrives. Performs every side-effect the originator needs so the
/// subscription is fully usable end-to-end:
///
/// 1. Register the responding peer as our upstream interest (so
///    `send_unsubscribe_upstream` can find it on client disconnect — #3874).
/// 2. Install the lease in `active_subscriptions`
///    (`op_manager.ring.subscribe`).
/// 3. Clear pending backoff state for this contract
///    (`op_manager.ring.complete_subscription_request(..., true)`).
/// 4. **Fetch the contract body locally if missing** (#4223). Without
///    this, the peer registers as a subscriber but answers `NotFound`
///    on GETs that route through it because the contract body never
///    arrived.
/// 5. **Announce that we host this contract to neighbors**, *only when
///    the body is locally present after step 4*. Announcing without a
///    body would tell neighbors to forward UPDATEs to a peer that
///    cannot validate or store them. If the body lands later via the
///    sub-op GET's own cache path, `get/op_ctx_task.rs` announces
///    there when that cache newly hosts the contract with its state
///    held locally, whether persisted now or already on disk (#5780).
///    If the re-subscribe fetch times out, that fallback does not run
///    and neighbors learn we host the contract again either through
///    the next renewal cycle's finalization (if the body has arrived
///    by then) or via UPDATE delivery + auto-fetch.
/// 6. Register the contract in our local interest manager (so inbound
///    `ChangeInterests` for this contract get processed) and broadcast
///    a `ChangeInterests` so connected peers learn we became interested.
///    Through [`take_subscribe_interest`]: a client subscribe takes the
///    clients' one refcount per contract, only while a client is still
///    registered, on renewals too ([`InterestOwner::Clients`]); a delegate's
///    is taken on non-renewals only, because `add_local_client` is NOT
///    idempotent and a per-renewal call would leak the gauge unboundedly.
///
/// Latency note: because this function is awaited before the driver
/// publishes `SubscribeResponse` to the client, a first-time subscribe
/// to a contract we don't host can take up to `CONTRACT_WAIT_TIMEOUT_MS`
/// (2 s) longer than the prior task-per-tx path took. This implements
/// issue #4223's proposed approach point 2 ("do not emit
/// subscribe_success to the client until fetch_contract_if_missing
/// completes"); the latency is the cost of the client knowing the
/// subscriber can actually serve a follow-up GET.
///
/// (The former `crate::operations::complete_piggyback_subscription`
/// GET-piggyback originator finalization path was removed with
/// GET-auto-subscribe in piece E of the demand-driven hosting redesign;
/// explicit `subscribe=true` GETs now route through the ordinary subscribe
/// driver, which reaches this helper.)
pub(super) async fn finalize_originator_subscribe(
    op_manager: &std::sync::Arc<OpManager>,
    key: ContractKey,
    upstream_addr: std::net::SocketAddr,
    is_renewal: bool,
    // Who owns the local interest a completed subscribe takes. A renewal
    // takes the clients' (idempotent) but not a delegate's.
    interest: InterestOwner,
    // `Some(_)` marks a directed placement nudge (`SubscribeHint`) subscribe;
    // `None` marks an ordinary subscribe. When `Some`, the body fetch is routed
    // through the peer that accepted the subscription (`upstream_addr`) so it
    // cannot dead-end the way a greedy GET would; when `None` the fetch is
    // greedy. (The value is only used as the directed/ordinary marker — the
    // actual fetch target is the responder, resolved below.)
    directed_holder: Option<PeerKeyLocation>,
    // The request went to the bootstrap gateway of an empty ring (#4361):
    // the gateway could not register us as its downstream subscriber, so the
    // lease is provisional and is renewed through the ring once we have a ring
    // connection (#2524).
    via_bootstrap_gateway: bool,
) {
    let upstream = op_manager
        .ring
        .connection_manager
        .get_peer_by_addr(upstream_addr);
    // Provisional unless the answer looks like a repair (#2524): it came over
    // the ring AND the answering upstream is still a ring connection now. A
    // hop that forwarded the request sends `Subscribed` BEFORE its body fetch
    // and registration of the requester (operations.md: forward upstream before
    // contract-handling work; a hop that already holds state and code registers
    // first, with only local work before its reply), so a ring upstream that
    // dropped in between may never have
    // registered us. A still-connected ring responder is only our best local
    // evidence of registration, not proof: it registers nobody if that
    // post-ACK fetch fails or its subscriber cap rejects us. That residual is
    // the same as on main (which never retries early); proving registration
    // would need a wire-level registration ack (#2524).
    let provisional = via_bootstrap_gateway || upstream.is_none();
    let answered_over_ring = upstream.is_some();
    if let Some(pkl) = upstream {
        let peer_key = crate::ring::interest::PeerKey::from(pkl.pub_key);
        // Refresh-if-present, register-if-absent. A bare `register_peer_interest`
        // inserts a fresh `PeerInterest` over an existing entry and WIPES its
        // cached delta-sync summary, which then reports `NeverPopulated` and
        // forces every subsequent broadcast to this peer back to full state.
        // Renewals reach here at `SUBSCRIPTION_RENEWAL_INTERVAL` (120s) against
        // an 8-minute lease, so the unguarded form clobbered ~30x per subscribed
        // contract per hour. Same guard as `node.rs`'s Interests handler and the
        // downstream registration below.
        let is_new = if op_manager
            .interest_manager
            .refresh_peer_interest_with_upstream(&key, &peer_key, true)
        {
            false
        } else {
            op_manager.interest_manager.register_peer_interest_from(
                &key,
                peer_key,
                None,
                true,
                crate::ring::interest::InterestRegistrationSource::SubscribeOriginator,
            )
        };
        if is_new {
            // #4359 (MUST-FIX 1): this upstream peer is now a viable broadcast
            // target. If a fresh-contract PUT gave up with no targets and is
            // stashed, flush it so the deferred state reaches the network.
            op_manager.flush_pending_broadcast_on_interest(&key).await;
        }
    }

    op_manager.ring.subscribe(key);
    op_manager
        .ring
        .set_subscription_provisional(&key, provisional);
    op_manager.ring.complete_subscription_request(&key, true);

    // Fetch the contract body if we don't have it locally. The result
    // gates the announce step: we only advertise hosting to neighbors
    // when the body actually lands. On timeout (Ok(None)) or
    // infrastructure failure (Err), the subscription is still finalized
    // (lease installed, peer registered) — the contract may arrive
    // later via UPDATE propagation or the sub-op GET completing past
    // the 2 s wait window, at which point the GET driver's own
    // `announce_contract_hosted` call fires.
    //
    // For a directed (migration) subscribe, route the body fetch through the
    // peer that ACTUALLY accepted the subscription (`upstream_addr`) — which
    // holds the contract — rather than the original hint holder. In the common
    // case the responder IS the hint holder; but if the hinted holder went away
    // and the subscribe fell back to a greedy peer, the responder is that peer,
    // so the targeted fetch still goes to a peer that has the body instead of
    // the stale holder (which would dead-end the fetch). A greedy GET toward the
    // key could dead-end at the same close non-hosting cluster the migration is
    // resolving, hence the targeted fetch. `None` (ordinary subscribe) keeps the
    // greedy fetch.
    let directed_fetch_target = directed_holder.as_ref().and_then(|_| {
        op_manager
            .ring
            .connection_manager
            .get_peer_by_addr(upstream_addr)
    });
    let have_body =
        match fetch_contract_if_missing(op_manager, *key.id(), directed_fetch_target, None).await {
            Ok(BodyFetch::Held) => true,
            Ok(BodyFetch::Missing { .. }) => {
                tracing::debug!(
                    contract = %key,
                    timeout_ms = CONTRACT_WAIT_TIMEOUT_MS,
                    "subscribe: contract body did not arrive within timeout; \
                     deferring announce_contract_hosted — the sub-op GET will \
                     announce when it caches, or UPDATE delivery will fill the gap"
                );
                false
            }
            Err(err) => {
                // Infrastructure failure (notification channel closed,
                // contract handler down). `warn` rather than `debug`
                // because this signals broken local plumbing, not a
                // routine cache miss.
                tracing::warn!(
                    contract = %key,
                    error = %err,
                    "subscribe: fetch_contract_if_missing returned infra error; \
                     deferring announce_contract_hosted — operator should \
                     investigate (contract handler / notification channel)"
                );
                false
            }
        };

    if have_body {
        // Originator path: its client subscription is registered by the caller,
        // so a refused admission needs no rollback here.
        // Advertise only a contract that is hosted: a refused admission, or one
        // evicted again by the formation, must not be announced.
        if let Ok(pending) = ensure_subscribed_contract_hosted(op_manager, key, false).await {
            pending.complete(op_manager, key).await;
            if op_manager.ring.is_hosting_contract(&key) {
                super::announce_contract_hosted(op_manager, &key).await;
            }
        }
    }

    take_subscribe_interest(op_manager, key, interest, is_renewal).await;

    // `Subscribed` carries no state, so if the upstream already held a newer
    // one we would not hear of it (#6841). Only a ring peer can act on the
    // check: the upstream resolves us among its own ring connections.
    if have_body && answered_over_ring {
        crate::node::spawn_subscribe_state_check(op_manager, key, upstream_addr);
    }
}

/// Who owns the local interest a completed subscribe takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InterestOwner {
    /// A WebSocket client's subscribe, or a GET/PUT's `subscribe: true`
    /// child. The clients hold one refcount per contract between them, taken
    /// only while a client is registered for it
    /// ([`crate::ring::Ring::take_client_interest`]) and released by the last
    /// client to leave (unsubscribe, disconnect or eviction). Taking one per
    /// completed op instead leaked a refcount for a client that subscribed
    /// twice or unsubscribed before its subscribe completed, and released one
    /// it never took after a failed subscribe (#6685).
    Clients,
    /// An executor auto-subscribe (`run_executor_subscribe`). For a delegate
    /// it takes its own refcount, once per delegate hold
    /// (`already_subscribed` in `contract.rs`), released with that hold. The
    /// executor's other subscribe callers (related-contract
    /// `StateThenSubscribe`, local-mode Subscribe) also run here with no such
    /// hold, so their refcount is never released (pre-existing).
    Delegate,
}

/// Take the local interest a completed subscribe establishes, and tell
/// neighbours when the node newly became interested.
///
/// The clients' take is idempotent, so it runs on renewals too: a client
/// whose GET or PUT succeeded but whose subscribe child failed, and whose
/// upstream a renewal then established, gets the refcount from the next
/// completion. A delegate's `add_local_client` is not idempotent
/// (`ring::interest::Contract::add_client` counts every call), so renewals
/// skip it: on every ~2-minute renewal it would leak the gauge unboundedly.
///
/// Lock order: the clients' take runs `add_local_client` while holding the
/// ring's `client_subscriptions` entry guard (`client_subscriptions`, then
/// the interest manager's maps). The interest manager never reaches back into
/// the ring, so no path takes these in the reverse order.
pub(crate) async fn take_subscribe_interest(
    op_manager: &OpManager,
    key: ContractKey,
    owner: InterestOwner,
    is_renewal: bool,
) {
    let became_interested = match owner {
        InterestOwner::Delegate if is_renewal => false,
        InterestOwner::Clients => op_manager
            .ring
            .take_client_interest(&key, |key| {
                op_manager.interest_manager.add_local_client(key)
            })
            .unwrap_or(false),
        InterestOwner::Delegate => op_manager.interest_manager.add_local_client(&key),
    };
    if became_interested {
        super::broadcast_change_interests(op_manager, vec![key], vec![]).await;
    }
}

/// The `PeerKey` a requester would be registered under as our downstream
/// subscriber, looked up by address among our RING connections.
///
/// `None` for a requester we reach only over a transient link: the transient
/// table records no public key, and UPDATE fan-out resolves its targets among
/// ring connections only, so such a requester can be neither registered nor
/// sent an UPDATE. The hop still answers its first-time subscribe
/// `Subscribed`: that is the bootstrap path of an empty-ring node (#4361), and
/// the requester repairs it by re-subscribing through the ring once it has a
/// ring connection (#2524, `SubscriptionLease::provisional`). Its renewals are
/// answered `NotFound` (`drive_relay_subscribe`).
pub(super) fn resolve_downstream_peer(
    op_manager: &OpManager,
    requester_addr: std::net::SocketAddr,
    source_addr: Option<std::net::SocketAddr>,
) -> Option<crate::ring::interest::PeerKey> {
    let connections = &op_manager.ring.connection_manager;
    connections
        .get_peer_by_addr(requester_addr)
        .or_else(|| source_addr.and_then(|sa| connections.get_peer_by_addr(sa)))
        .map(|pkl| crate::ring::interest::PeerKey::from(pkl.pub_key))
}

/// Register a downstream subscriber for a contract that must be in the hosting
/// cache: nothing is registered (and `false` returned) when it is not.
///
/// Resolves the requester's `PeerKey` by address; on a hit it records the peer in
/// both the downstream subscriber list and the interest manager so UPDATE
/// broadcasts reach it immediately.
pub(crate) async fn register_downstream_subscriber_if_hosted(
    op_manager: &OpManager,
    key: &ContractKey,
    requester_addr: std::net::SocketAddr,
    source_addr: Option<std::net::SocketAddr>,
    tx: &Transaction,
    warn_suffix: &str,
) -> bool {
    let peer_key = resolve_downstream_peer(op_manager, requester_addr, source_addr);

    if let Some(peer_key) = peer_key {
        let Some(outcome) = op_manager
            .ring
            .add_downstream_subscriber_if_hosted(key, peer_key.clone())
        else {
            return false;
        };
        if !matches!(outcome, crate::ring::AddSubscriberOutcome::Rejected) {
            // Register protocol interest WITHOUT clobbering an existing
            // entry's cached summary: `register_peer_interest` inserts a
            // fresh `PeerInterest` with `summary = None`, so calling it for
            // an already-tracked peer (every ~8-min lease renewal, or a
            // #4952 delivery-seeded co-host formally subscribing) wiped the
            // summary and forced the next broadcast back to full state.
            // One acquisition via the refresh's own bool — see
            // `InterestManager::refresh_peer_interest` for why the
            // `get_peer_interest(..).is_some()` form it replaces was both
            // expensive (it clones the cached summary) and racy.
            if !op_manager
                .interest_manager
                .refresh_peer_interest(key, &peer_key)
            {
                op_manager.interest_manager.register_peer_interest_from(
                    key,
                    peer_key,
                    None,
                    false,
                    crate::ring::interest::InterestRegistrationSource::SubscribeDownstream,
                );
            }
            // Key the demand-counter increment on HOSTING-map newness
            // (NewAdd vs Renewal), NOT on interest-map newness: a #4952
            // summary-upserted entry makes interest-map newness unreliable
            // (a delivery-seeded co-host that later genuinely subscribes is
            // not "new" there but IS new demand), and an interest entry that
            // TTL-expired mid-lease would double-count on re-registration.
            // The decrement side is keyed to hosting-map removal/expiry
            // (`handle_unsubscribe_inbound`, lease sweep), so this pairing
            // is exactly balanced.
            if matches!(outcome, crate::ring::AddSubscriberOutcome::NewAdd) {
                // #4359: a fresh-contract PUT whose initial broadcast found no
                // targets is stashed by the fan-out handler. This new
                // downstream subscriber is the first viable target — flush the
                // deferred state to it so the never-before-seen id reaches the
                // network instead of staying locally-hosted only.
                op_manager.flush_pending_broadcast_on_interest(key).await;
                let became_interested = op_manager.interest_manager.add_downstream_subscriber(key);
                if became_interested {
                    super::broadcast_change_interests(op_manager, vec![*key], vec![]).await;
                }
            }
        } else {
            tracing::warn!(
                tx = %tx,
                contract = %key,
                "Downstream subscriber limit reached — skipping peer interest registration"
            );
        }
    } else if op_manager
        .ring
        .connection_manager
        .is_transient(requester_addr)
    {
        // Expected: an empty-ring node subscribes through us over its
        // transient bootstrap link (#4361). It marks that subscription
        // provisional and re-subscribes through the ring once it has a ring
        // connection (#2524), so this is not worth a WARN per request.
        tracing::debug!(
            tx = %tx,
            contract = %key,
            requester_addr = %requester_addr,
            "Subscribe: transient requester not registered as downstream{}",
            warn_suffix
        );
    } else {
        tracing::warn!(
            tx = %tx,
            contract = %key,
            requester_addr = %requester_addr,
            source_addr = ?source_addr,
            "Subscribe: could not find peer to register interest{}",
            warn_suffix
        );
    }
    true
}

/// Host-formation sequence for a peer that just handled a relayed SUBSCRIBE:
/// fetch the contract body FIRST, admit it into the hosting cache, and only if
/// both succeed register the requester as a downstream subscriber, install the
/// local subscription lease, and announce hosting. This makes the phantom
/// (`contract_in_use && !contract_state_present`) unrepresentable, and likewise
/// the in-use-but-unhosted contract (`contract_in_use && !is_hosting_contract`):
/// a peer registers demand only AFTER it holds state and the unified eviction
/// decision can see the contract (D-ORDER, step 10 §1b; admit-before-register).
///
/// Steps, in order (the pin `finalize_host_subscribe_fetches_before_register`
/// enforces fetch BEFORE admit BEFORE register BEFORE announce, and NO
/// `add_local_client`):
/// 1. **Fetch the body if missing** (`fetch_contract_if_missing`). Greedy fetch
///    toward the key — the downstream that answered `Subscribed` holds the body,
///    so a route toward the key reaches it.
/// 2. On fetch failure (timeout / infra `Err`) register NOTHING and return. On
///    the forwarded path, where the requester already has `Subscribed`, a body
///    that is only late still registers it, from a task of its own
///    ([`register_when_body_arrives`]); if none comes the chain hole heals on
///    the requester's next lease renewal. This differs from the
///    pre-step-10 relay behavior, which registered the downstream subscriber
///    unconditionally and so left a stateless phantom (#4404/#4612).
/// 3. **Admit into `HostingCache`** (`ensure_subscribed_contract_hosted`). If it
///    does not admit (relay-lane query refused, or stored state and code do not
///    match) register NOTHING and return, as in step 2.
/// 4. On success: register the requester as our downstream subscriber, install
///    the local subscription lease (`ring.subscribe`) so we become a real host
///    kept fresh in the update mesh (piece D: chain hops are real hosts). A
///    local hit does not extend a live lease that the renewal loop will renew
///    toward the key (see `register_host`). Then clear the pending-subscribe
///    backoff, and announce hosting (idempotent backstop).
///
/// Returns [`HostFormation::Registered`] when the requester was registered,
/// otherwise says why nothing was. A caller that has not yet answered the
/// requester must not answer `Subscribed` unless it is `Registered`.
///
/// Does NOT call `add_local_client` (D-NO-LOCAL-CLIENT): a relay has no local
/// client, and `add_local_client` is non-idempotent — copying it here would
/// inflate `local_client_count` and wrongly make the relay evicted-last.
///
/// The `requester_addr` / `source_addr` / `tx` / `warn_suffix` params are
/// forwarded verbatim to [`register_downstream_subscriber`].
#[allow(clippy::too_many_arguments)]
pub(super) async fn finalize_host_subscribe(
    op_manager: &OpManager,
    key: ContractKey,
    requester_addr: std::net::SocketAddr,
    source_addr: Option<std::net::SocketAddr>,
    // The peer to route the body fetch THROUGH, when known (review Fix 4). On the
    // forwarded relay path this is the downstream that just answered `Subscribed`
    // (`next_hop`) — it holds the body, so a directed fetch reaches it instead of
    // greedily routing toward the key and dead-ending at a closer non-hosting
    // peer (which would leave this hop registering nothing yet still bubbling
    // `Subscribed` upstream — a chain hole that drops updates). `None` = ordinary
    // greedy fetch: the stranded-holder recovery, which has the state already and
    // answers only afterwards, so nothing is registered for it after returning.
    directed_holder: Option<PeerKeyLocation>,
    // The relay driver permit of this request; `None` for this node's own. A
    // body fetch that outlives the driver keeps it.
    driver_permit: Option<&Arc<RelayDriverPermit>>,
    tx: &Transaction,
    warn_suffix: &str,
) -> HostFormation {
    let originator_loopback = driver_permit.is_none();
    // Capture the responder's interest key BEFORE the fetch consumes
    // `directed_holder` (review Fix D). On the forwarded relay path the
    // `directed_holder` is the peer that answered `Subscribed` — this hop's
    // UPSTREAM toward the key. We register it as an upstream interest below so an
    // early unsubscribe can propagate to it. `None` on the local-hit path (this
    // node already holds the state; its upstream is established via renewal).
    let upstream_peer = directed_holder
        .as_ref()
        .map(|pkl| crate::ring::interest::PeerKey::from(pkl.pub_key.clone()));

    // The contract has no subscriber until `register_host` records one. Hold it
    // until then, or a node at its limit of unsubscribed contracts can evict it
    // in between. On the forwarded path the requester already has `Subscribed`,
    // so it would not learn of the loss until its next renewal.
    let hold = op_manager.ring.hold_for_subscriber(key.id());

    // Fetch BEFORE register (D-ORDER). `directed_holder` routes the fetch through
    // the responding peer when known, else greedy toward the key.
    let (have_body, running_fetch) = match fetch_contract_if_missing(
        op_manager,
        *key.id(),
        directed_holder,
        driver_permit,
    )
    .await
    {
        Ok(BodyFetch::Held) => (true, None),
        Ok(BodyFetch::Missing { running }) => {
            tracing::debug!(
                contract = %key,
                timeout_ms = CONTRACT_WAIT_TIMEOUT_MS,
                "subscribe host-formation: body did not arrive within timeout; \
                 registering nothing yet (no phantom)"
            );
            (false, running)
        }
        Err(err) => {
            tracing::warn!(
                contract = %key,
                error = %err,
                "subscribe host-formation: fetch_contract_if_missing infra error; \
                 registering nothing (no phantom) — operator should investigate \
                 (contract handler / notification channel)"
            );
            (false, None)
        }
    };

    if !have_body {
        // Register-after-state: on fetch-fail we create NO downstream
        // registration, so `contract_in_use` stays false and no phantom exists.
        // A fetch that was declined for room says so.
        return if !originator_loopback && !op_manager.ring.has_room_for_remote_host(key.id()) {
            HostFormation::Unadmitted(UnadmittedCause::NoRoom)
        } else {
            // Only the forwarded path names a responder. Its requester has been
            // told `Subscribed`, so register it when the body does arrive. One
            // that is no ring neighbour cannot be registered.
            if let (Some(permit), Some(responder), Some(fetch_ended), Some(requester)) = (
                driver_permit,
                upstream_peer,
                running_fetch,
                resolve_downstream_peer(op_manager, requester_addr, source_addr),
            ) {
                crate::config::GlobalExecutor::spawn(register_when_body_arrives(
                    Arc::new(op_manager.clone()),
                    key,
                    requester_addr,
                    requester,
                    responder,
                    *tx,
                    fetch_ended,
                    permit.clone(),
                ));
            }
            HostFormation::FetchFailed
        };
    }

    register_and_announce(
        op_manager,
        key,
        requester_addr,
        source_addr,
        upstream_peer,
        originator_loopback,
        hold,
        tx,
        warn_suffix,
    )
    .await
}

/// [`finalize_host_subscribe`] once the body is stored: register, release
/// `hold`, then do the network-bound formation and announce.
#[allow(clippy::too_many_arguments)]
async fn register_and_announce(
    op_manager: &OpManager,
    key: ContractKey,
    requester_addr: std::net::SocketAddr,
    source_addr: Option<std::net::SocketAddr>,
    upstream_peer: Option<crate::ring::interest::PeerKey>,
    originator_loopback: bool,
    hold: Option<crate::ring::SubscriberHold>,
    tx: &Transaction,
    warn_suffix: &str,
) -> HostFormation {
    let registered = register_host(
        op_manager,
        key,
        requester_addr,
        source_addr,
        upstream_peer,
        originator_loopback,
        tx,
        warn_suffix,
    )
    .await;
    drop(hold);
    match registered {
        Ok(pending) => pending.complete(op_manager, key).await,
        Err(cause) => return HostFormation::Unadmitted(cause),
    }
    // NOTE (review Fix B): do NOT call `complete_subscription_request` here. That
    // clears the node-wide per-contract pending-subscription dedup slot and
    // records backoff success — but a RELAY never CLAIMED that slot
    // (`mark_subscription_pending` is called only by the client-subscribe /
    // renewal / re-root drivers, not the relay path). Releasing it here would
    // free a concurrent LOCAL renewal/re-root's dedup slot early and overwrite
    // its retry state → duplicate renewals / masked failures. It is correct only
    // in `finalize_originator_subscribe`, where the originator DID claim the slot.
    // Announce backstop, gated on have_body. `fetch_contract_if_missing`'s own
    // cache path already announces on a first-time store; `announce_contract_hosted`
    // is one-shot (dedup via `neighbor_hosting.rs`'s `my_contracts` DashSet), so a
    // duplicate is a no-op; this guarantees the advert fires even when the
    // body was already present locally.
    super::announce_contract_hosted(op_manager, &key).await;
    HostFormation::Registered
}

/// Finish a forwarded SUBSCRIBE whose body did not arrive while its driver
/// waited: register the requester when the GET stores the body, as
/// [`finalize_host_subscribe`] would have. Without this the requester, already
/// told `Subscribed`, had no registration here until its next renewal, and the
/// contract no subscriber, so a full node soon evicted it.
///
/// Registers nothing when the GET ends without the body, after
/// [`LATE_BODY_WAIT`], or when the requester is no longer our ring neighbour at
/// that address. A
/// requester that unsubscribed meanwhile is registered all the same (its
/// `Unsubscribe` found no contract here), until that registration expires
/// unrenewed.
///
/// `_permit` is the relay driver permit of the request, which bounds these
/// tasks per source and node-wide.
#[allow(clippy::too_many_arguments)]
async fn register_when_body_arrives(
    op_manager: Arc<OpManager>,
    key: ContractKey,
    requester_addr: std::net::SocketAddr,
    requester: crate::ring::interest::PeerKey,
    responder: crate::ring::interest::PeerKey,
    tx: Transaction,
    fetch_ended: tokio::sync::oneshot::Receiver<()>,
    _permit: Arc<RelayDriverPermit>,
) {
    let started = tokio::time::Instant::now();
    let stored = op_manager.wait_for_contract(*key.id());
    let mut hold = op_manager.ring.hold_for_subscriber(key.id());
    // The body may have been stored just before `stored` was set up.
    let mut body = has_contract_for_relay(&op_manager, *key.id(), false).await;
    if !matches!(body, Ok(LocalContractWait::Found(_))) {
        // A hold lasts a few seconds from when it was taken, so take a new one
        // when the body arrives.
        drop(hold);
        crate::deterministic_select! {
            _ = stored => {},
            _ = fetch_ended => {},
            _ = sleep(LATE_BODY_WAIT) => {},
        }
        hold = op_manager.ring.hold_for_subscriber(key.id());
        body = has_contract_for_relay(&op_manager, *key.id(), false).await;
    }

    let mut unadmitted = UnadmittedRecorder::new(&op_manager);
    match body {
        Ok(LocalContractWait::Found(_)) => {}
        Ok(LocalContractWait::Missing) => {
            if !op_manager.ring.has_room_for_remote_host(key.id()) {
                unadmitted.note(UnadmittedCause::NoRoom);
            }
            return;
        }
        Ok(LocalContractWait::HandlerOverloaded) => {
            unadmitted.note(UnadmittedCause::LaneOverload);
            return;
        }
        Err(err) => {
            tracing::warn!(
                %tx,
                contract = %key,
                error = %err,
                "SUBSCRIBE relay: could not look up a late body; registering nothing"
            );
            return;
        }
    }
    if resolve_downstream_peer(&op_manager, requester_addr, None) != Some(requester) {
        tracing::debug!(
            %tx,
            contract = %key,
            %requester_addr,
            "SUBSCRIBE relay: requester gone before its body arrived; registering nothing"
        );
        return;
    }
    let upstream_peer = op_manager
        .ring
        .connection_manager
        .get_peer_by_pub_key(&responder.0)
        .is_some()
        .then_some(responder);
    let linked = upstream_peer.is_some();
    let formation = register_and_announce(
        &op_manager,
        key,
        requester_addr,
        Some(requester_addr),
        upstream_peer,
        false,
        hold,
        &tx,
        " (late body)",
    )
    .await;
    match formation {
        HostFormation::Registered => {
            tracing::info!(
                %tx,
                contract = %key,
                waited_ms = started.elapsed().as_millis() as u64,
                "SUBSCRIBE relay: requester registered after a late body"
            );
            if !linked {
                // The peer that answered has gone, so nothing links this host
                // toward the key. Link it now rather than at lease renewal.
                op_manager.spawn_local_hit_reroot(key, requester_addr);
            }
        }
        HostFormation::Unadmitted(cause) => unadmitted.note(cause),
        HostFormation::FetchFailed => {}
    }
}

/// Host formation still owed after an admission: the network-bound announce and
/// interest broadcast (`complete_host_formation`), carrying the contracts the
/// admission evicted. `None` when the contract was already hosted or formation
/// does not apply.
#[derive(Debug, PartialEq, Eq)]
#[must_use = "a dropped PendingFormation skips the host registration and the interest removals"]
pub(super) struct PendingFormation(Option<Vec<ContractKey>>);

impl PendingFormation {
    /// The admission was followed by no hosting (the registration was refused):
    /// send only the interest removals for the contracts it evicted.
    async fn broadcast_removals(self, op_manager: &OpManager) {
        let removed: Vec<ContractKey> = self
            .0
            .unwrap_or_default()
            .into_iter()
            .filter(|k| {
                !op_manager.ring.is_hosting_contract(k)
                    && !op_manager.interest_manager.has_local_interest(k)
            })
            .collect();
        if !removed.is_empty() {
            super::broadcast_change_interests(op_manager, Vec::new(), removed).await;
        }
    }

    async fn complete(self, op_manager: &OpManager, key: ContractKey) {
        if let Some(removed) = self.0 {
            super::complete_host_formation(op_manager, key, removed).await;
        }
    }
}

/// Admit the contract, register the requester as our downstream subscriber,
/// install our lease and record the upstream interest: everything of host
/// formation that is local, with nothing waiting on the network except the
/// contract handler and the registration's own broadcasts. Does not announce.
#[allow(clippy::too_many_arguments)]
async fn register_host(
    op_manager: &OpManager,
    key: ContractKey,
    requester_addr: std::net::SocketAddr,
    source_addr: Option<std::net::SocketAddr>,
    upstream_peer: Option<crate::ring::interest::PeerKey>,
    originator_loopback: bool,
    tx: &Transaction,
    warn_suffix: &str,
) -> Result<PendingFormation, UnadmittedCause> {
    // A node registers a downstream subscriber only for a contract it hosts,
    // with its code. Admit first; when that does not happen register nothing.
    let pending =
        match ensure_subscribed_contract_hosted(op_manager, key, !originator_loopback).await {
            Ok(pending) => pending,
            Err(cause) => {
                tracing::debug!(
                    contract = %key,
                    ?cause,
                    "subscribe host-formation: contract not admitted to the hosting cache; \
                     registering nothing"
                );
                return Err(cause);
            }
        };

    // Register the requester as our downstream subscriber. The insert checks
    // that the contract is still hosted under the hosting-cache lock that
    // eviction takes, so a contract evicted since admission gains no subscriber.
    if !register_downstream_subscriber_if_hosted(
        op_manager,
        &key,
        requester_addr,
        source_addr,
        tx,
        warn_suffix,
    )
    .await
    {
        pending.broadcast_removals(op_manager).await;
        return Err(UnadmittedCause::EvictedDuringRegistration);
    }
    // A local hit (`upstream_peer` None) contacted no upstream, so when this
    // host holds a live lease that the renewal loop will renew toward the key
    // (its strict gate, `reconcile_wants_renewal`), the hit leaves the lease
    // alone. Extending it on each downstream renewal (about every 6 minutes
    // against an 8-minute lease) kept it out of the renewal window, so the
    // host never renewed toward the key and its part of the update mesh
    // stayed cut off from the holders nearer the key (#6579, #5892). With no
    // live lease, a hit installs one as before. A host the gate would not
    // renew (its downstreams are no farther from the key) also extends as
    // before: the loop will not renew it, so its lease would otherwise lapse
    // while it serves them.
    let leave_live_lease = upstream_peer.is_none()
        && op_manager.ring.is_subscribed(&key)
        && op_manager.reconcile_wants_renewal(&key);
    if !leave_live_lease {
        op_manager.ring.subscribe(key);
    }
    // A ring upstream answered this forwarded subscribe and is still
    // connected: our best local evidence that it registered us as its
    // downstream, so treat it as a repair of a provisional lease (#2524), on
    // the same condition as the originator's in
    // `finalize_originator_subscribe`. It is not proof: the upstream answered
    // before its own body fetch and registration, and registers nobody if
    // that fetch fails or its subscriber cap rejects us (the residual
    // documented there). A local hit (`upstream_peer` None) repairs nothing.
    if upstream_peer.as_ref().is_some_and(|peer| {
        op_manager
            .ring
            .connection_manager
            .get_peer_by_pub_key(&peer.0)
            .is_some()
    }) {
        op_manager.ring.set_subscription_provisional(&key, false);
    }
    // Register the RESPONDER as our UPSTREAM interest (review Fix D), mirroring
    // `finalize_originator_subscribe`'s step 1. Without this the relay is an
    // incomplete host: `send_unsubscribe_upstream` would find no upstream peer if
    // the requester unsubscribes before this relay's first renewal, so it would
    // only drop the local lease — leaving the responder with a stale downstream
    // registration for us, fanning updates to a collapsing relay until its ~8-min
    // lease expires. Recording the upstream lets an early unsubscribe propagate
    // promptly. `is_new` marks a freshly-viable broadcast target → flush any
    // deferred fresh-contract broadcast (#4359), same as the originator.
    if let Some(peer_key) = upstream_peer {
        // Refresh-if-present, register-if-absent — see the identical guard in
        // `finalize_originator_subscribe`. A bare `register_peer_interest` here
        // wipes the cached summary on every renewal.
        let is_new = if op_manager
            .interest_manager
            .refresh_peer_interest_with_upstream(&key, &peer_key, true)
        {
            false
        } else {
            op_manager.interest_manager.register_peer_interest_from(
                &key,
                peer_key,
                None,
                true,
                crate::ring::interest::InterestRegistrationSource::SubscribeRelay,
            )
        };
        if is_new {
            op_manager.flush_pending_broadcast_on_interest(&key).await;
        }
    }
    Ok(pending)
}

/// [`finalize_host_subscribe`] for a local hit: this node already holds the
/// state and code, so there is nothing to fetch. Registers and returns, so the
/// caller can answer `Subscribed` before the network-bound formation and
/// announce ([`announce_local_host`]), as the forward-before-handler-work rule
/// requires. Before the reply it waits only for the local admission: the
/// handler `GetQuery` (bounded by `RELAY_HANDLER_TIMEOUT`) and the cache write.
pub(super) async fn finalize_host_subscribe_local(
    op_manager: &OpManager,
    key: ContractKey,
    requester_addr: std::net::SocketAddr,
    source_addr: Option<std::net::SocketAddr>,
    originator_loopback: bool,
    tx: &Transaction,
    warn_suffix: &str,
) -> Result<PendingFormation, UnadmittedCause> {
    register_host(
        op_manager,
        key,
        requester_addr,
        source_addr,
        None,
        originator_loopback,
        tx,
        warn_suffix,
    )
    .await
}

/// The network-bound half of host formation for a local hit, run after the
/// reply: the formation a first admission still owes, then the announce.
pub(super) async fn announce_local_host(
    op_manager: &OpManager,
    key: &ContractKey,
    pending: PendingFormation,
) {
    pending.complete(op_manager, *key).await;
    super::announce_contract_hosted(op_manager, key).await;
}

/// Admit a subscribed contract whose state and code are already on disk into
/// `HostingCache` via the shared admission chokepoint (#6636).
///
/// Uses a single `GetQuery { return_contract_code: true }` (bounded with
/// `notify_contract_handler_relay` on relay paths and `Priority::ClientLocal`
/// on originator paths) and verifies `stored_state_and_code_match` BEFORE
/// admitting into `HostingCache`, so missing code or mismatched code hashes
/// never evict incumbents or leave code-less entries hosted (#5782).
///
/// Uses `AccessType::Subscribe` / `DemandOrigin::Subscribe` and
/// `Ring::remote_demand_policy` on relay paths (`AdmissionPolicy::Unconditional`
/// on originator paths), so subscribe-chain hosts are tracked in
/// `HostingCache` without incrementing `client_read_count`, `transit_read_count`,
/// `recency_seq`, or `last_genuine_access` (legacy `read_count` keeps its
/// existing `AccessType::Subscribe` behavior for backward-compatible gauges).
async fn ensure_subscribed_contract_hosted(
    op_manager: &OpManager,
    key: ContractKey,
    is_relay: bool,
) -> Result<PendingFormation, UnadmittedCause> {
    if op_manager.ring.is_hosting_contract(&key) {
        return Ok(PendingFormation(None));
    }
    let query = crate::contract::ContractHandlerEvent::GetQuery {
        instance_id: *key.id(),
        return_contract_code: true,
    };
    let lookup = if is_relay {
        op_manager.notify_contract_handler_relay(query).await
    } else {
        op_manager
            .notify_contract_handler_prioritized(query, crate::contract::Priority::ClientLocal)
            .await
    };
    let overloaded = match &lookup {
        Err(
            crate::contract::ContractError::NoEvHandlerResponse
            | crate::contract::ContractError::HandlerTimeout(_),
        ) => true,
        Ok(crate::contract::ContractHandlerEvent::GetResponse {
            response: Err(err), ..
        }) => err.is_contract_queue_full(),
        // Every other failure is not overload: the stored state and code
        // check below decides what it means.
        Err(
            crate::contract::ContractError::ChannelDropped(_)
            | crate::contract::ContractError::IOError(_)
            | crate::contract::ContractError::FatalExecutorError { .. }
            | crate::contract::ContractError::DebugWasmRejected { .. }
            | crate::contract::ContractError::ParametersTooLarge(_),
        ) => false,
        Ok(_) => false,
    };
    if overloaded {
        return Err(UnadmittedCause::LaneOverload);
    }
    if !crate::operations::stored_state_and_code_match(&lookup, &key) {
        return Err(UnadmittedCause::CannotHost);
    }
    if let Ok(crate::contract::ContractHandlerEvent::GetResponse {
        response: Ok(crate::contract::StoreResponse {
            state: Some(state), ..
        }),
        ..
    }) = lookup
    {
        let (outcome, pending) = crate::operations::admit_hosted_contract_deferred(
            op_manager,
            key,
            state.size() as u64,
            crate::ring::AccessType::Subscribe,
            crate::ring::HostingCause::SubOpGet,
            crate::ring::DemandOrigin::Subscribe,
            if is_relay {
                op_manager.ring.remote_demand_policy(&key)
            } else {
                crate::ring::AdmissionPolicy::Unconditional
            },
            false,
            true,
            false,
            is_relay,
        )
        .await;
        // The contract is not yet in use, so it can be evicted before the
        // caller registers its subscriber; that insert re-checks under the
        // hosting-cache lock.
        if outcome.admitted {
            return Ok(PendingFormation(pending));
        }
        op_manager.ring.note_remote_host_declined(
            &key,
            (state.size() as u64).saturating_add(op_manager.ring.params_size(&key)),
            op_manager.ring.code_size(&key),
        );
        return Err(UnadmittedCause::NoRoom);
    }
    Err(UnadmittedCause::CannotHost)
}

/// Handle a fresh inbound `SubscribeMsg::Unsubscribe` from a peer.
///
/// Removes the sender's downstream subscriber tracking for the contract and
/// chains the unsubscribe upstream if no remaining interest is present.
///
/// Called from the node.rs dispatch site for inbound Unsubscribe
/// wire messages.
pub(crate) async fn handle_unsubscribe_inbound(
    op_manager: &OpManager,
    tx: Transaction,
    instance_id: ContractInstanceId,
    source_addr: Option<std::net::SocketAddr>,
) {
    tracing::debug!(
        tx = %tx,
        %instance_id,
        ?source_addr,
        "received unsubscribe notification"
    );

    let originator_loopback = source_addr.is_none();
    let _driver_permit = match source_addr {
        Some(addr) => {
            match op_manager
                .relay_driver_admission
                .try_admit_logged(addr, "unsubscribe")
            {
                Ok(permit) => Some(permit),
                Err(_refusal) => return,
            }
        }
        None => None,
    };

    let sender_peer = source_addr.and_then(|addr| {
        op_manager
            .ring
            .connection_manager
            .get_peer_by_addr(addr)
            .map(|pkl| crate::ring::interest::PeerKey::from(pkl.pub_key))
    });

    let key = match has_contract_state_for_relay(op_manager, instance_id, originator_loopback).await
    {
        Ok(LocalContractWait::Found(key)) => key,
        Ok(LocalContractWait::Missing) => {
            tracing::debug!(
                tx = %tx,
                %instance_id,
                "Contract not found locally, ignoring unsubscribe"
            );
            return;
        }
        Ok(LocalContractWait::HandlerOverloaded) => {
            tracing::debug!(
                tx = %tx,
                %instance_id,
                "Contract handler relay lane overloaded, ignoring unsubscribe"
            );
            return;
        }
        Err(err) => {
            tracing::warn!(
                tx = %tx,
                %instance_id,
                %err,
                "Contract lookup failed while handling unsubscribe"
            );
            return;
        }
    };

    if let Some(peer) = &sender_peer {
        let was_downstream = op_manager.ring.remove_downstream_subscriber(&key, peer);
        // Interest-entry removal is unconditional cleanup, but it must NOT
        // gate the demand decrement: the counter increments only on a
        // hosting-map NewAdd (`register_downstream_subscriber`), so decrement
        // only on hosting-map removal. Interest entries exist for peers that
        // never incremented demand — heartbeat `Interests` registrations and
        // #4952 delivery-seeded co-hosts — and a late/duplicate Unsubscribe
        // from one of those (or from a peer the lease sweep already
        // decremented) would otherwise steal a decrement from a real
        // subscriber's count and under-report demand to eviction ranking.
        let _was_interested = op_manager.interest_manager.remove_peer_interest_for(
            &key,
            peer,
            crate::ring::interest::InterestRemovalCause::Unsubscribe,
        );
        if was_downstream {
            let lost_interest = op_manager
                .interest_manager
                .remove_downstream_subscriber(&key);
            if lost_interest {
                super::broadcast_change_interests(op_manager, vec![], vec![key]).await;
            }
        }
    } else if source_addr.is_some_and(|addr| op_manager.ring.connection_manager.is_transient(addr))
    {
        tracing::debug!(
            tx = %tx,
            %instance_id,
            ?source_addr,
            "Unsubscribe from transient connection: peer not in ring topology, ignoring"
        );
        return;
    } else {
        tracing::warn!(
            tx = %tx,
            %instance_id,
            ?source_addr,
            "Unsubscribe: could not resolve sender peer, downstream entry not removed"
        );
    }

    // FLIP (keystone P6, #4642), INBOUND-UNSUBSCRIBE site. The downstream peer just
    // left (removal above is complete, so the strict-farther gate reflects it);
    // does that leave us not-in-use, i.e. should the controller tear down our lease?
    // The collapse decision is now DRIVEN by the reconcile controller's
    // strict-farther interest gate (`reconcile_wants_collapse` = `!contract_in_use`),
    // replacing the legacy ANY-downstream `should_unsubscribe_upstream`. The strict
    // gate collapses the "still-subscribed-only-by-a-CLOSER-downstream / mutual
    // co-host" case the legacy predicate left hosting (v0.2.93 shadow measured this
    // InboundUnsubscribe collapse diff at ~0.00%). The teardown still targets the
    // STORED upstream (narrow flip keeps the flag); the repurposed `Collapse`
    // reconcile counter is recorded inside `reconcile_wants_collapse`.
    if op_manager.reconcile_wants_collapse(
        &key,
        crate::node::network_status::ReconcileShadowSite::InboundUnsubscribe,
    ) {
        tracing::debug!(
            tx = %tx,
            contract = %key,
            "No remaining strict-farther interest, propagating unsubscribe upstream"
        );
        op_manager.send_unsubscribe_upstream(&key).await;
    } else {
        tracing::debug!(
            tx = %tx,
            contract = %key,
            "Still have strict-farther interest, not propagating unsubscribe"
        );
    }
}

#[cfg(test)]
mod tests;

/// Source-scrape pins for the subscribe-seeds-state-via-GET invariant.
///
/// This is the load-bearing property that makes removing the Source-2
/// (interest-manager) live-update fan-out safe (#4642 step 9, see
/// `operations/update.rs::get_broadcast_targets_update`). Because
/// `finalize_originator_subscribe` awaits `fetch_contract_if_missing` (which
/// drives a sub-op GET) BEFORE it advertises hosting or returns subscribe
/// success, a genuine subscriber pulls current state (including any
/// already-committed UPDATE) via its OWN GET and never persists in the
/// "interested but no local state" condition. That is why it is safe for live
/// UPDATE fan-out to target advertised co-hosts only: a real subscriber has
/// state and advertises, so it is a Source-1 target and has a non-empty summary.
///
/// If a future change let a peer register as a subscriber WITHOUT that seeding
/// GET, a no-state subscriber relying on live fan-out would reappear and the
/// Source-2 removal WOULD drop its first update. These pins fail loudly if the
/// seed-GET is dropped, made fire-and-forget, or reordered after the advertise.
#[cfg(test)]
mod source_pin_tests {
    /// Extract the balanced-brace body of the named `async fn` from this file.
    /// The needle is composed at runtime so the pin does not match itself.
    fn extract_fn_body(fn_name: &str) -> &'static str {
        let src = include_str!("subscribe.rs");
        let head = ["async fn ", fn_name, "("].concat();
        let start = src
            .find(&head)
            .unwrap_or_else(|| panic!("`async fn {fn_name}(` must exist in subscribe.rs"));
        let body_open = src[start..].find('{').map(|off| start + off).unwrap();
        let mut depth: i32 = 0;
        let mut end = body_open;
        for (i, ch) in src[body_open..].char_indices() {
            match ch {
                '{' => depth += 1,
                '}' => {
                    depth -= 1;
                    if depth == 0 {
                        end = body_open + i + 1;
                        break;
                    }
                }
                _ => {}
            }
        }
        &src[start..end]
    }

    #[test]
    fn subscribe_seeds_state_via_get_before_finalize() {
        let body = extract_fn_body("finalize_originator_subscribe");

        // (1) The seed-GET call is present at all.
        let fetch_idx = body.find("fetch_contract_if_missing(").expect(
            "#4642 step 9 safety: `finalize_originator_subscribe` MUST call \
             `fetch_contract_if_missing` to seed baseline state via GET before \
             finalizing. Without it, a peer can become a subscriber with no local \
             state and rely on a live UPDATE fan-out that Source-2 removal deleted.",
        );

        // Match the CALL (`announce_contract_hosted(`), not the several prose
        // mentions of the name in comments above it.
        let announce_idx = body.find("announce_contract_hosted(").expect(
            "`finalize_originator_subscribe` should still advertise hosting via \
             `announce_contract_hosted`.",
        );

        // (2) The seed-GET precedes the advertise (seed BEFORE announce): a peer
        // must not advertise itself as a host before it has pulled state.
        assert!(
            fetch_idx < announce_idx,
            "#4642 step 9 safety: `fetch_contract_if_missing` (seed state via GET) \
             must run BEFORE `announce_contract_hosted` in \
             `finalize_originator_subscribe`. Advertising before seeding would make \
             the peer a Source-1 target with no state.",
        );

        // (3) It is AWAITED (not fire-and-forget): the fetch result must gate the
        // subsequent finalize steps, so a `.await` must appear between the call
        // and the advertise.
        assert!(
            body[fetch_idx..announce_idx].contains(".await"),
            "#4642 step 9 safety: the `fetch_contract_if_missing` seed-GET must be \
             AWAITED before finalizing. A fire-and-forget fetch would let the \
             subscription complete before state lands, reintroducing the no-state \
             subscriber that live fan-out no longer covers.",
        );

        // (4) The fetch genuinely drives a GET (not merely a local cache peek), so
        // committed-but-not-yet-seen state is actually pulled in.
        let fetch_body = extract_fn_body("fetch_contract_if_missing");
        assert!(
            fetch_body.contains("start_sub_op_get")
                || fetch_body.contains("start_targeted_sub_op_get"),
            "#4642 step 9 safety: `fetch_contract_if_missing` must drive a sub-op \
             GET (`start_sub_op_get` / `start_targeted_sub_op_get`) so a subscriber \
             pulls current state, including any already-committed UPDATE.",
        );
    }
}

/// Task-per-transaction SUBSCRIBE drivers.
pub(crate) mod op_ctx_task;

pub(crate) use op_ctx_task::{
    RenewalOutcome, run_client_subscribe, run_executor_subscribe, run_renewal_subscribe,
    start_client_subscribe,
};

mod messages {
    use std::fmt::Display;

    use super::*;

    /// Result of a SUBSCRIBE operation - either subscription succeeded or contract was not found.
    ///
    /// This provides explicit semantics for "contract not found" rather than
    /// requiring interpretation of `subscribed: false` which could also mean other failures.
    #[derive(Debug, Serialize, Deserialize, Clone)]
    pub(crate) enum SubscribeMsgResult {
        /// Subscription succeeded - includes full contract key
        Subscribed { key: ContractKey },
        /// Contract was not found after exhaustive search
        NotFound,
    }

    /// Subscribe operation messages.
    ///
    /// Uses hop-by-hop routing: each node stores `requester_addr` from the transport layer
    /// to route responses back. No `PeerKeyLocation` is embedded in wire messages.
    #[derive(Debug, Serialize, Deserialize, Clone)]
    pub(crate) enum SubscribeMsg {
        /// Request to subscribe to a contract. Forwarded hop-by-hop toward contract location.
        Request {
            id: Transaction,
            /// Contract instance to subscribe to (full key not needed for routing)
            instance_id: ContractInstanceId,
            /// Hops to live - decremented at each hop
            htl: usize,
            /// Bloom filter tracking visited peers to prevent loops
            visited: super::super::VisitedPeers,
            /// Whether this is a renewal (requester already has contract state).
            /// If true, responder skips sending state to save bandwidth.
            is_renewal: bool,
        },
        /// Response for a SUBSCRIBE operation. Routed hop-by-hop back to originator.
        /// Uses instance_id for routing (always available from the request).
        /// The full ContractKey is only present in SubscribeMsgResult::Subscribed.
        Response {
            id: Transaction,
            instance_id: ContractInstanceId,
            result: SubscribeMsgResult,
            /// Forward-path hop count: how many hops the originating Request
            /// traversed before reaching the node that produced this Response
            /// (the hosting peer for `Subscribed`, or the relay that reported
            /// exhaustion / no-candidates / forward-failure for `NotFound`).
            ///
            /// Computed as `max_hops_to_live - htl_at_responder`. The relay
            /// chain preserves this value as the Response bubbles back to the
            /// originator — it does NOT increment on the return path. For
            /// `NotFound`, treat this as the depth at which exhaustion
            /// occurred, not depth-to-the-contract.
            ///
            /// `#[serde(default)]` is set for source-level clarity. Bincode
            /// does not honour serde defaults (positional encoding), so wire
            /// compat with peers that lack this field is handled at the
            /// handshake layer via `MIN_COMPATIBLE_VERSION`.
            ///
            /// Mirror of `GetMsg::Response.hop_count` (PR #4245); see also
            /// `PutMsg::Response.hop_count`.
            #[serde(default)]
            hop_count: usize,
        },
        /// Explicit unsubscribe notification sent upstream for fast cleanup.
        /// Fire-and-forget: does not require a response or existing operation state.
        Unsubscribe {
            id: Transaction,
            instance_id: ContractInstanceId,
        },

        /// Lightweight ACK sent by a relay peer back to its upstream when it forwards
        /// a SUBSCRIBE request to the next hop. Tells the upstream "I'm working on it"
        /// so the GC task can distinguish dead peers from slow multi-hop chains.
        /// Fire-and-forget — no response expected.
        ForwardingAck {
            id: Transaction,
            instance_id: ContractInstanceId,
        },
    }

    impl InnerMessage for SubscribeMsg {
        fn id(&self) -> &Transaction {
            match self {
                Self::Request { id, .. }
                | Self::Response { id, .. }
                | Self::Unsubscribe { id, .. }
                | Self::ForwardingAck { id, .. } => id,
            }
        }

        fn requested_location(&self) -> Option<Location> {
            match self {
                Self::Request { instance_id, .. }
                | Self::Response { instance_id, .. }
                | Self::Unsubscribe { instance_id, .. }
                | Self::ForwardingAck { instance_id, .. } => Some(Location::from(instance_id)),
            }
        }
    }

    impl Display for SubscribeMsg {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            let id = self.id();
            match self {
                Self::Request { instance_id, .. } => {
                    write!(f, "Subscribe::Request(id: {id}, contract: {instance_id})")
                }
                Self::Response {
                    instance_id,
                    result,
                    ..
                } => {
                    let result_str = match result {
                        SubscribeMsgResult::Subscribed { key } => format!("Subscribed({key})"),
                        SubscribeMsgResult::NotFound => "NotFound".to_string(),
                    };
                    write!(
                        f,
                        "Subscribe::Response(id: {id}, instance_id: {instance_id}, result: {result_str})"
                    )
                }
                Self::Unsubscribe { instance_id, .. } => {
                    write!(
                        f,
                        "Subscribe::Unsubscribe(id: {id}, contract: {instance_id})"
                    )
                }
                Self::ForwardingAck { instance_id, .. } => {
                    write!(
                        f,
                        "Subscribe::ForwardingAck(id: {id}, instance_id: {instance_id})"
                    )
                }
            }
        }
    }
}

#[cfg(test)]
mod pr6636_subscribe_admission_tests {
    use super::*;
    use crate::operations::route_attempt::driver_test_support::op_manager_with_peers_and_store;
    use std::time::Duration;

    /// #6636: `ensure_subscribed_contract_hosted` admits an already-on-disk
    /// subscribed contract (with both state and code present) into
    /// `HostingCache` via `admit_hosted_contract` without fabricating GET read
    /// demand (`client_read_count == 0`, `transit_read_count == 0`,
    /// `last_genuine_access == None`).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn ensure_subscribed_contract_hosted_admits_on_disk_contract_without_fabricating_read_demand()
     {
        let node_id = "sub-admit-on-disk";
        let (op_manager, _rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(node_id, 1).await;
        let contract = crate::operations::test_utils::make_test_contract(b"sub-on-disk-state");
        let key = contract.key();
        *store.lock() = Some((key, WrappedState::new(vec![42u8; 64])));
        crate::operations::route_attempt::driver_test_support::set_stored_contract(
            node_id,
            Some(contract),
        );
        assert!(!op_manager.ring.is_hosting_contract(&key));

        let _pending = ensure_subscribed_contract_hosted(&op_manager, key, false)
            .await
            .expect("admitted");

        assert!(
            op_manager.ring.is_hosting_contract(&key),
            "subscribed contract with state and code on disk must be admitted to HostingCache"
        );
        let entry = op_manager
            .ring
            .hosted_entry_for_test(&key)
            .expect("entry present in HostingCache");
        assert_eq!(entry.size_bytes, 64);
        assert_eq!(entry.client_read_count, 0);
        assert_eq!(entry.transit_read_count, 0);
        assert_eq!(entry.last_genuine_access, None);
    }

    /// #5782 / #6636: `ensure_subscribed_contract_hosted` refuses to admit a
    /// contract into `HostingCache` when its code is missing from disk, so it
    /// neither leaves a code-less entry hosted nor evicts incumbents.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn ensure_subscribed_contract_hosted_skips_when_code_missing() {
        let node_id = "sub-admit-missing-code";
        let (op_manager, _rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(node_id, 1).await;
        let contract = crate::operations::test_utils::make_test_contract(b"sub-missing-code");
        let key = contract.key();
        *store.lock() = Some((key, WrappedState::new(vec![7u8; 64])));
        // No stored contract code registered for `node_id`.
        assert!(!op_manager.ring.is_hosting_contract(&key));

        assert_eq!(
            ensure_subscribed_contract_hosted(&op_manager, key, true).await,
            Err(UnadmittedCause::CannotHost)
        );

        assert!(
            !op_manager.ring.is_hosting_contract(&key),
            "code-less subscribed contract must not be admitted to HostingCache"
        );
    }

    /// A relayed SUBSCRIBE does not take a subscribed contract's place, while
    /// this node's own does. The declined size is remembered for a while, so
    /// the next relayed SUBSCRIBE can be refused before it is answered.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relayed_subscribe_does_not_evict_a_subscribed_contract() {
        let node_id = "sub-admit-no-room";
        let (op_manager, _rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(node_id, 1).await;
        op_manager.ring.set_hosting_budget_for_test(64);
        let incumbent = crate::operations::test_utils::make_test_contract(b"sub-incumbent").key();
        op_manager
            .ring
            .add_client_subscription(incumbent.id(), crate::client_events::ClientId::next());
        let _ = op_manager.ring.host_contract(
            incumbent,
            32,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::ClientGet,
        );
        let contract = crate::operations::test_utils::make_test_contract(b"sub-newcomer");
        let key = contract.key();
        *store.lock() = Some((key, WrappedState::new(vec![1u8; 64])));
        crate::operations::route_attempt::driver_test_support::set_stored_contract(
            node_id,
            Some(contract),
        );
        assert!(op_manager.ring.has_room_for_remote_host(key.id()));

        assert_eq!(
            ensure_subscribed_contract_hosted(&op_manager, key, true).await,
            Err(UnadmittedCause::NoRoom)
        );
        assert!(op_manager.ring.is_hosting_contract(&incumbent));
        assert!(!op_manager.ring.is_hosting_contract(&key));
        assert!(!op_manager.ring.has_room_for_remote_host(key.id()));
        assert!(op_manager.ring.has_room_for_remote_host(incumbent.id()));
        assert_eq!(
            op_manager.ring.remote_demand_policy(&incumbent),
            crate::ring::AdmissionPolicy::Unconditional,
            "in use here already"
        );
        // A requester answered `Subscribed` just before the decline renews in
        // the last two minutes of its 8-minute lease, and must be refused then.
        tokio::time::advance(std::time::Duration::from_secs(8 * 60)).await;
        assert!(!op_manager.ring.has_room_for_remote_host(key.id()));
        tokio::time::advance(std::time::Duration::from_secs(2 * 60)).await;
        assert!(op_manager.ring.has_room_for_remote_host(key.id()));

        assert!(
            ensure_subscribed_contract_hosted(&op_manager, key, false)
                .await
                .is_ok()
        );
        assert!(op_manager.ring.is_hosting_contract(&key));
        assert!(!op_manager.ring.is_hosting_contract(&incumbent));
    }

    /// A relayed SUBSCRIBE whose body fetch is declined for room ends as
    /// `NoRoom`, registers nobody, and leaves the size behind so that the
    /// requester's renewal is refused before it is answered.
    ///
    /// FALSIFY: drop `note_remote_host_declined` from the pre-check in
    /// `cache_contract_locally`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_body_fetch_declined_for_room_is_no_room_and_remembered() {
        use crate::message::{NetMessage, NetMessageV1};
        use crate::operations::get::{GetMsg, GetMsgResult};
        use crate::operations::route_attempt::driver_test_support::{Answer, Step, serve_attempts};
        let (op_manager, rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("sub-fetch-no-room", 2).await;
        op_manager.ring.set_hosting_budget_for_test(64);
        let incumbent = crate::operations::test_utils::make_test_contract(b"fetch-incumbent").key();
        op_manager
            .ring
            .add_client_subscription(incumbent.id(), crate::client_events::ClientId::next());
        let _ = op_manager.ring.host_contract(
            incumbent,
            32,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::ClientGet,
        );
        let contract = crate::operations::test_utils::make_test_contract(b"fetch-newcomer");
        let key = contract.key();
        let hop = peers[1].clone();
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |_, msg, _| {
                let NetMessage::V1(NetMessageV1::Get(GetMsg::Request { id, .. })) = msg else {
                    return Step {
                        hop: None,
                        answer: Answer::DropWaiter,
                    };
                };
                Step {
                    hop: Some(hop.clone()),
                    answer: Answer::Reply(NetMessage::from(GetMsg::Response {
                        id: *id,
                        instance_id: *key.id(),
                        result: GetMsgResult::Found {
                            key,
                            value: crate::contract::StoreResponse {
                                state: Some(WrappedState::new(vec![1u8; 64])),
                                contract: Some(contract.clone()),
                            },
                        },
                        hop_count: 1,
                    })),
                }
            },
        );
        let requester = peers[0].socket_addr().expect("peer address");
        assert!(op_manager.ring.has_room_for_remote_host(key.id()));
        let formation = finalize_host_subscribe(
            &op_manager,
            key,
            requester,
            Some(requester),
            None,
            Some(&op_manager.relay_driver_admission.admit_for_test(requester)),
            &Transaction::new::<SubscribeMsg>(),
            "",
        )
        .await;
        assert_eq!(
            formation,
            HostFormation::Unadmitted(UnadmittedCause::NoRoom)
        );
        assert!(!op_manager.ring.has_downstream_subscribers(&key));
        assert!(op_manager.ring.is_hosting_contract(&incumbent));
        assert!(!op_manager.ring.has_room_for_remote_host(key.id()));
    }

    /// How long the holder in the two tests below takes to answer the body
    /// fetch. The subscribe is waiting for the store by then.
    const BODY_DELAY: Duration = Duration::from_millis(100);

    /// A node without `contract`, whose GETs are answered with it after
    /// [`BODY_DELAY`].
    async fn node_fetching_the_body(
        node_id: &'static str,
    ) -> (
        std::sync::Arc<OpManager>,
        ContractKey,
        std::net::SocketAddr,
        impl Sized,
    ) {
        let (op_manager, key, [peer, _holder], guards) =
            node_fetching_the_body_after(node_id, BODY_DELAY).await;
        let peer = peer.socket_addr().expect("peer address");
        (op_manager, key, peer, guards)
    }

    /// As [`node_fetching_the_body`], with the GETs answered after `delay`.
    /// Returns both peers; the second is the one that answers.
    async fn node_fetching_the_body_after(
        node_id: &'static str,
        delay: Duration,
    ) -> (
        std::sync::Arc<OpManager>,
        ContractKey,
        [PeerKeyLocation; 2],
        impl Sized,
    ) {
        use crate::message::{NetMessage, NetMessageV1};
        use crate::operations::get::{GetMsg, GetMsgResult};
        use crate::operations::route_attempt::driver_test_support::{Answer, Step, serve_attempts};
        let (op_manager, rx, peers, guards, _store) =
            op_manager_with_peers_and_store(node_id, 2).await;
        // A contract nearer to this node than to the requester, whose
        // subscription then entitles this node to a link toward the key.
        let own = op_manager.ring.connection_manager.own_location();
        let (own, requester) = (own.location(), peers[0].location());
        let (own, requester) = (own.expect("own location"), requester.expect("location"));
        let contract = (0u32..1000)
            .map(|i| {
                let seed = format!("{node_id}-{i}");
                crate::operations::test_utils::make_test_contract(seed.as_bytes())
            })
            .find(|contract| {
                let at = crate::ring::Location::from(&contract.key());
                own.distance(at) < requester.distance(at)
            })
            .expect("a contract nearer to this node");
        let key = contract.key();
        let hop = peers[1].clone();
        serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Get,
            move |_, msg, _| {
                let NetMessage::V1(NetMessageV1::Get(GetMsg::Request { id, .. })) = msg else {
                    return Step {
                        hop: None,
                        answer: Answer::DropWaiter,
                    };
                };
                Step {
                    hop: Some(hop.clone()),
                    answer: Answer::ReplyAfter(
                        delay,
                        NetMessage::from(GetMsg::Response {
                            id: *id,
                            instance_id: *key.id(),
                            result: GetMsgResult::Found {
                                key,
                                value: crate::contract::StoreResponse {
                                    state: Some(WrappedState::new(vec![1u8; 64])),
                                    contract: Some(contract.clone()),
                                },
                            },
                            hop_count: 1,
                        }),
                    ),
                }
            },
        );
        let peers = <[PeerKeyLocation; 2]>::try_from(peers).expect("two peers");
        (op_manager, key, peers, guards)
    }

    /// A body delay past the 2 s that a relayed SUBSCRIBE waits for it.
    const LATE_BODY_DELAY: Duration = Duration::from_secs(4);

    /// Host formation of a SUBSCRIBE from `requester` that this node forwarded
    /// and `holder` answered `Subscribed`.
    async fn finalize_forwarded(
        op_manager: &std::sync::Arc<OpManager>,
        key: ContractKey,
        requester: std::net::SocketAddr,
        holder: Option<PeerKeyLocation>,
    ) -> HostFormation {
        finalize_host_subscribe(
            op_manager,
            key,
            requester,
            Some(requester),
            holder,
            Some(&op_manager.relay_driver_admission.admit_for_test(requester)),
            &Transaction::new::<SubscribeMsg>(),
            "",
        )
        .await
    }

    fn assert_nothing_registered(op_manager: &OpManager, key: &ContractKey) {
        assert!(!op_manager.ring.has_downstream_subscribers(key));
        assert!(!op_manager.ring.is_subscribed(key));
        assert!(!op_manager.ring.contract_in_use(key));
        assert_eq!(op_manager.ring.subscriber_hold_count(), 0);
        assert_eq!(op_manager.relay_driver_admission.in_flight(), 0);
    }

    /// A forwarded SUBSCRIBE whose body takes 4 s registers the requester, this
    /// node's lease and its upstream when the body arrives. Without that the
    /// contract has no subscriber here, so a node at its limit of unsubscribed
    /// contracts evicts it and the requester gets no UPDATE through this node
    /// until it renews.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn late_body_registers_the_requester_and_keeps_the_contract() {
        let (op_manager, key, [requester, holder], _guards) =
            node_fetching_the_body_after("sub-late-body", LATE_BODY_DELAY).await;
        op_manager.ring.configure_tier0_count_cap_for_test(1, false);
        let requester = requester.socket_addr().expect("peer address");

        let formed = finalize_forwarded(&op_manager, key, requester, Some(holder.clone())).await;
        assert_eq!(formed, HostFormation::FetchFailed, "scenario: a late body");
        assert!(!op_manager.ring.contract_in_use(&key), "no phantom");

        tokio::time::sleep(LATE_BODY_DELAY).await;
        for seed in 1..=3 {
            op_manager.ring.host_contract(
                crate::operations::test_utils::make_contract_key(seed),
                8,
                crate::ring::AccessType::Get,
                crate::ring::HostingCause::ClientGet,
            );
        }
        assert!(
            op_manager.ring.is_hosting_contract(&key),
            "evicted, so no UPDATE reaches the requester through this node"
        );
        assert!(op_manager.ring.has_downstream_subscribers(&key));
        assert!(op_manager.ring.is_subscribed(&key), "our own lease");
        let holder = crate::ring::interest::PeerKey::from(holder.pub_key);
        assert!(
            op_manager
                .interest_manager
                .get_peer_interest(&key, &holder)
                .is_some_and(|interest| interest.is_upstream),
            "the peer that answered is our upstream"
        );
        assert!(
            op_manager.ring.can_request_subscription(&key),
            "linked already, so no subscribe toward the key of our own"
        );
        assert_eq!(op_manager.ring.subscriber_hold_count(), 0);
        assert_eq!(op_manager.relay_driver_admission.in_flight(), 0);
    }

    /// The late body's contract is held from its arrival until the subscriber
    /// is recorded, although the hold taken before the fetch has expired.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn late_body_is_not_evicted_before_the_subscriber_is_recorded() {
        use crate::operations::route_attempt::driver_test_support::slow_gets;
        let node_id = "sub-late-body-hold";
        let delay = Duration::from_secs(10);
        let (op_manager, key, [requester, holder], _guards) =
            node_fetching_the_body_after(node_id, delay).await;
        op_manager.ring.configure_tier0_count_cap_for_test(1, false);
        let requester = requester.socket_addr().expect("peer address");
        let started = tokio::time::Instant::now();
        finalize_forwarded(&op_manager, key, requester, Some(holder)).await;

        // From here each look at the store takes 1 s: the GET's before it
        // stores the body, then the registration's after it.
        tokio::time::sleep_until(started + delay - Duration::from_millis(100)).await;
        slow_gets(node_id, Duration::from_secs(1));
        while !op_manager.ring.is_hosting_contract(&key) {
            assert!(started.elapsed() < delay * 2, "the body is stored");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            !op_manager.ring.has_downstream_subscribers(&key),
            "scenario: the subscriber is not recorded yet"
        );
        for seed in 1..=3 {
            op_manager.ring.host_contract(
                crate::operations::test_utils::make_contract_key(seed),
                8,
                crate::ring::AccessType::Get,
                crate::ring::HostingCause::ClientGet,
            );
        }
        assert!(op_manager.ring.is_hosting_contract(&key), "evicted");
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(op_manager.ring.has_downstream_subscribers(&key));
        assert_eq!(op_manager.ring.subscriber_hold_count(), 0);
    }

    /// A requester that disconnected before its late body arrived is not
    /// registered, and this node takes no lease for it.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn late_body_registers_nothing_for_a_requester_that_has_gone() {
        let (op_manager, key, [requester, holder], _guards) =
            node_fetching_the_body_after("sub-late-body-gone", LATE_BODY_DELAY).await;
        let requester = requester.socket_addr().expect("peer address");
        finalize_forwarded(&op_manager, key, requester, Some(holder)).await;
        op_manager
            .ring
            .connection_manager
            .prune_alive_connection(requester);

        tokio::time::sleep(LATE_BODY_DELAY).await;
        assert!(
            op_manager.ring.is_hosting_contract(&key),
            "scenario: the body arrived"
        );
        assert_nothing_registered(&op_manager, &key);
    }

    /// Nor is another peer that has connected from the requester's address.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn late_body_registers_nobody_else_at_the_requesters_address() {
        let (op_manager, key, [requester, holder], _guards) =
            node_fetching_the_body_after("sub-late-body-other-peer", LATE_BODY_DELAY).await;
        let requester = requester.socket_addr().expect("peer address");
        finalize_forwarded(&op_manager, key, requester, Some(holder)).await;
        let connections = &op_manager.ring.connection_manager;
        connections.prune_alive_connection(requester);
        assert!(connections.add_connection(
            crate::ring::Location::from_address(&requester),
            requester,
            crate::transport::TransportKeypair::new().public().clone(),
            false,
        ));

        tokio::time::sleep(LATE_BODY_DELAY).await;
        assert!(
            op_manager.ring.is_hosting_contract(&key),
            "scenario: the body arrived"
        );
        assert_nothing_registered(&op_manager, &key);
    }

    /// The wait ends with the GET when that stores nothing, rather than keeping
    /// the relay driver permit until the time limit.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn the_wait_for_a_late_body_ends_when_the_get_does() {
        let node_id = "sub-late-body-rejected";
        let (op_manager, key, [requester, holder], _guards) =
            node_fetching_the_body_after(node_id, LATE_BODY_DELAY).await;
        crate::operations::route_attempt::driver_test_support::reject_stores(node_id);
        let requester = requester.socket_addr().expect("peer address");
        finalize_forwarded(&op_manager, key, requester, Some(holder)).await;
        assert_eq!(op_manager.relay_driver_admission.in_flight(), 1, "waiting");

        tokio::time::sleep(LATE_BODY_DELAY).await;
        assert_nothing_registered(&op_manager, &key);
    }

    /// The wait has a limit of its own, for a GET that runs longer.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn the_wait_for_a_late_body_has_a_time_limit() {
        let (op_manager, _rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("sub-late-body-limit", 2).await;
        let key = crate::operations::test_utils::make_test_contract(b"sub-late-limit").key();
        let requester = peers[0].socket_addr().expect("peer address");
        let (_get_still_running, fetch_ended) = tokio::sync::oneshot::channel();
        let waiting = tokio::spawn(register_when_body_arrives(
            op_manager.clone(),
            key,
            requester,
            crate::ring::interest::PeerKey::from(peers[0].pub_key.clone()),
            crate::ring::interest::PeerKey::from(peers[1].pub_key.clone()),
            Transaction::new::<SubscribeMsg>(),
            fetch_ended,
            op_manager.relay_driver_admission.admit_for_test(requester),
        ));

        tokio::time::sleep(LATE_BODY_WAIT - Duration::from_secs(1)).await;
        assert!(!waiting.is_finished());
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert!(waiting.is_finished());
        assert_nothing_registered(&op_manager, &key);
    }

    /// When the peer that answered `Subscribed` has gone by the time the body
    /// arrives, the requester is registered, that peer is not recorded as our
    /// upstream, and this node subscribes toward the key at once.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn late_body_records_no_upstream_that_has_gone() {
        let (op_manager, key, [requester, holder], _guards) =
            node_fetching_the_body_after("sub-late-body-no-upstream", LATE_BODY_DELAY).await;
        let requester = requester.socket_addr().expect("peer address");
        finalize_forwarded(&op_manager, key, requester, Some(holder.clone())).await;
        op_manager
            .ring
            .connection_manager
            .prune_alive_connection(holder.socket_addr().expect("holder address"));
        // Some other peer nearer to the key, or this node would be the root,
        // which needs no link.
        let at = crate::ring::Location::from(&key);
        let connections = &op_manager.ring.connection_manager;
        let own = connections.own_location().location().expect("own location");
        let nearer = (36000u16..37000)
            .map(|port| std::net::SocketAddr::from(([127, 0, 0, 1], port)))
            .find(|a| crate::ring::Location::from_address(a).distance(at) < own.distance(at))
            .expect("an address nearer to the key");
        assert!(connections.add_connection(
            crate::ring::Location::from_address(&nearer),
            nearer,
            crate::transport::TransportKeypair::new().public().clone(),
            false,
        ));

        tokio::time::sleep(LATE_BODY_DELAY).await;
        assert!(op_manager.ring.has_downstream_subscribers(&key));
        let holder = crate::ring::interest::PeerKey::from(holder.pub_key);
        assert!(
            op_manager
                .interest_manager
                .get_peer_interest(&key, &holder)
                .is_none()
        );
        assert!(
            !op_manager.ring.can_request_subscription(&key),
            "our own subscribe is in flight"
        );
    }

    /// A body that never arrives registers nothing, and the wait for it ends.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_body_that_never_arrives_registers_nothing() {
        // Longer than the GET keeps trying.
        let (op_manager, key, [requester, holder], _guards) =
            node_fetching_the_body_after("sub-no-body", Duration::from_secs(36_000)).await;
        let requester = requester.socket_addr().expect("peer address");
        finalize_forwarded(&op_manager, key, requester, Some(holder)).await;

        tokio::time::sleep(Duration::from_secs(1800)).await;
        assert!(!op_manager.ring.is_hosting_contract(&key));
        assert_nothing_registered(&op_manager, &key);
    }

    /// Without a holder to fetch from this is the stranded-holder recovery,
    /// which answers `NotFound` when host formation fails: a late body must not
    /// register a requester that was told so.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn late_body_registers_nothing_when_the_requester_was_refused() {
        let (op_manager, key, [requester, _holder], _guards) =
            node_fetching_the_body_after("sub-late-body-recovery", LATE_BODY_DELAY).await;
        let requester = requester.socket_addr().expect("peer address");
        finalize_forwarded(&op_manager, key, requester, None).await;

        tokio::time::sleep(LATE_BODY_DELAY).await;
        assert!(
            op_manager.ring.is_hosting_contract(&key),
            "scenario: the body arrived"
        );
        assert_nothing_registered(&op_manager, &key);
    }

    /// A relayed SUBSCRIBE for a contract this node lacks registers the
    /// requester when the body arrives, not when the wait for it runs out:
    /// UPDATEs in between would not reach the requester.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn relayed_subscribe_registers_the_requester_when_the_body_arrives() {
        let (op_manager, key, requester, _guards) =
            node_fetching_the_body("sub-body-wakes-relay").await;
        let started = tokio::time::Instant::now();

        let (has_downstream, _) = finalize_and_report(&op_manager, key, requester).await;

        assert!(
            has_downstream,
            "the body arrived, so the requester registers"
        );
        let took = started.elapsed();
        assert!(took >= BODY_DELAY, "scenario: the subscribe had to wait");
        assert!(
            took < BODY_DELAY * 2,
            "the body arrived after {BODY_DELAY:?} but the requester was registered after {took:?}"
        );
    }

    /// The same for this node's own subscribe, whose client is answered only
    /// after the body fetch.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn own_subscribe_completes_when_the_body_arrives() {
        let (op_manager, key, upstream, _guards) =
            node_fetching_the_body("sub-body-wakes-originator").await;
        let started = tokio::time::Instant::now();

        finalize_originator_subscribe(
            &op_manager,
            key,
            upstream,
            false,
            InterestOwner::Clients,
            None,
            false,
        )
        .await;

        assert!(op_manager.ring.is_hosting_contract(&key));
        let took = started.elapsed();
        assert!(took >= BODY_DELAY, "scenario: the subscribe had to wait");
        assert!(
            took < BODY_DELAY * 2,
            "the body arrived after {BODY_DELAY:?} but the subscribe completed after {took:?}"
        );
    }

    /// The body fetch of a relayed SUBSCRIBE is attributed to the peer, and this
    /// node's own is not.
    ///
    /// FALSIFY: swap the demand origins of the two.
    #[test]
    fn relayed_subscribe_fetch_is_remote_demand() {
        fn compact_body(src: &str, signature: &str) -> String {
            src.split(signature)
                .nth(1)
                .and_then(|rest| rest.split("\n}\n").next())
                .expect(signature)
                .split_whitespace()
                .collect()
        }
        let fetch = compact_body(
            include_str!("subscribe.rs"),
            "async fn fetch_contract_if_missing(",
        );
        assert!(fetch.contains(
            "(Some(permit),holder)=>{let(_tx,ended)=super::get::op_ctx_task::start_relay_subscribe_get("
        ));
        assert_eq!(fetch.matches("DemandOrigin::RepairSubOp").count(), 2);
        assert!(!fetch.contains("DemandOrigin::RemoteSubOp"));
        let relayed = compact_body(
            include_str!("get/op_ctx_task.rs"),
            "fn start_relay_subscribe_get(",
        );
        assert!(relayed.contains("DemandOrigin::RemoteSubOp"));
    }

    /// Drive `finalize_host_subscribe` for a relayed request from `requester`
    /// and report whether a downstream subscriber was registered.
    async fn finalize_and_report(
        op_manager: &OpManager,
        key: ContractKey,
        requester: std::net::SocketAddr,
    ) -> (bool, bool) {
        let tx = Transaction::new::<SubscribeMsg>();
        finalize_host_subscribe(
            op_manager,
            key,
            requester,
            Some(requester),
            None,
            Some(&op_manager.relay_driver_admission.admit_for_test(requester)),
            &tx,
            "",
        )
        .await;
        (
            op_manager.ring.has_downstream_subscribers(&key),
            op_manager.ring.contract_in_use(&key),
        )
    }

    /// The lease expiry `ring` holds for `key`, if any.
    fn lease_expiry(op_manager: &OpManager, key: &ContractKey) -> Option<tokio::time::Instant> {
        op_manager
            .ring
            .get_subscription_states()
            .into_iter()
            .find(|(k, ..)| k == key)
            .and_then(|(.., expires_at)| expires_at)
    }

    /// Set up a node holding `key`'s state and code on disk, plus one peer to
    /// act as the downstream requester. The contract is chosen so the
    /// requester is strictly farther from its key than this node
    /// (`requester_farther`), which makes the renewal loop's strict gate
    /// (`reconcile_wants_renewal`) want this host renewed toward the key, or
    /// strictly closer, which makes it not.
    async fn local_hit_fixture(
        node_id: &'static str,
        requester_farther: bool,
    ) -> (
        std::sync::Arc<OpManager>,
        ContractKey,
        std::net::SocketAddr,
        impl Sized,
        impl Sized,
    ) {
        let (op_manager, rx, peers, guards, store) =
            op_manager_with_peers_and_store(node_id, 1).await;
        let my_location = op_manager
            .ring
            .connection_manager
            .own_location()
            .location()
            .expect("own location known");
        let requester_location = peers[0].location().expect("requester location");
        let contract = (0u32..1000)
            .map(|i| {
                crate::operations::test_utils::make_test_contract(
                    format!("{node_id}-{i}").as_bytes(),
                )
            })
            .find(|contract| {
                let at = crate::ring::Location::from(&contract.key());
                let mine = my_location.distance(at);
                let theirs = requester_location.distance(at);
                if requester_farther {
                    theirs > mine
                } else {
                    theirs < mine
                }
            })
            .expect("a contract with the wanted geometry");
        let key = contract.key();
        *store.lock() = Some((key, WrappedState::new(vec![3u8; 64])));
        crate::operations::route_attempt::driver_test_support::set_stored_contract(
            node_id,
            Some(contract),
        );
        let requester = peers[0].socket_addr().expect("peer addr");
        (op_manager, key, requester, rx, guards)
    }

    async fn answer_local_hit(
        op_manager: &OpManager,
        key: ContractKey,
        requester: std::net::SocketAddr,
    ) {
        let tx = Transaction::new::<SubscribeMsg>();
        finalize_host_subscribe_local(op_manager, key, requester, Some(requester), false, &tx, "")
            .await
            .expect("local hit admitted and registered")
            .complete(op_manager, key)
            .await;
    }

    /// #6579 / #5892: a host answering downstream SUBSCRIBEs from its own copy
    /// must not keep its own lease alive with them when it is meant to renew
    /// toward the key. Downstream renewals arrive about every 6 minutes
    /// against an 8-minute lease, so extending the lease on each one kept it
    /// from ever entering the 2-minute renewal window, and the host never
    /// subscribed toward the key. A gateway in that state can miss changes
    /// that a writer PUT to holders nearer the key.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn local_hit_does_not_extend_a_live_lease() {
        let (op_manager, key, requester, _rx, _guards) =
            local_hit_fixture("sub-local-hit-live-lease", true).await;
        op_manager.ring.subscribe(key);
        let original = lease_expiry(&op_manager, &key).expect("lease installed");

        // A downstream renewal arrives 5 minutes into the 8-minute lease.
        tokio::time::advance(std::time::Duration::from_secs(5 * 60)).await;
        answer_local_hit(&op_manager, key, requester).await;
        assert!(
            op_manager.reconcile_wants_renewal(&key),
            "fixture: a strictly-farther downstream makes the host renewable"
        );

        assert_eq!(
            lease_expiry(&op_manager, &key),
            Some(original),
            "a local hit contacted no upstream and must not extend our own lease"
        );

        // Inside the renewal window the in-use host is due to renew upstream.
        tokio::time::advance(std::time::Duration::from_secs(90)).await;
        assert!(
            op_manager.ring.contracts_needing_renewal().contains(&key),
            "the host has a downstream subscriber and a lease nearing expiry, so it \
             must renew toward its upstream"
        );
    }

    /// #6579: a local hit on a host with no lease installs an ordinary one,
    /// which the renewal loop renews toward the key near expiry. A later local
    /// hit does not extend it.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn local_hit_without_lease_installs_one_that_is_renewed_upstream() {
        let (op_manager, key, requester, _rx, _guards) =
            local_hit_fixture("sub-local-hit-no-lease", true).await;
        assert!(lease_expiry(&op_manager, &key).is_none());

        answer_local_hit(&op_manager, key, requester).await;
        let installed = lease_expiry(&op_manager, &key)
            .expect("the host must hold a lease once it serves a downstream subscriber");
        assert!(!op_manager.ring.is_subscription_provisional(&key));

        tokio::time::advance(std::time::Duration::from_secs(5 * 60)).await;
        answer_local_hit(&op_manager, key, requester).await;
        assert_eq!(lease_expiry(&op_manager, &key), Some(installed));
        tokio::time::advance(std::time::Duration::from_secs(90)).await;
        assert!(op_manager.ring.contracts_needing_renewal().contains(&key));
    }

    /// A host the renewal loop will not renew (its only downstream is closer
    /// to the key, so the strict gate refuses) keeps extending its lease on a
    /// local hit, as before #6579: otherwise the lease would lapse while the
    /// host serves that downstream, with no upstream renewal to show for it.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn local_hit_on_a_host_the_gate_will_not_renew_extends_the_lease() {
        let (op_manager, key, requester, _rx, _guards) =
            local_hit_fixture("sub-local-hit-gate-refuses", false).await;
        op_manager.ring.subscribe(key);
        let original = lease_expiry(&op_manager, &key).expect("lease installed");
        tokio::time::advance(std::time::Duration::from_secs(5 * 60)).await;

        answer_local_hit(&op_manager, key, requester).await;
        assert!(
            !op_manager.reconcile_wants_renewal(&key),
            "fixture: a downstream closer to the key does not make the host renewable"
        );

        let renewed = lease_expiry(&op_manager, &key).expect("lease kept");
        assert!(
            renewed > original,
            "the lease must not lapse under the downstream"
        );
    }

    /// #5892 through the node's own renewal loop: a host between a closer and
    /// a farther peer keeps subscribing upstream while the farther peer renews
    /// here every 5 minutes. When each local hit extended the host's lease, it
    /// never came due and no SUBSCRIBE left this node.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn steady_local_hits_do_not_stop_upstream_renewals() {
        use crate::message::{MessageStats, NetMessage};
        use crate::operations::route_attempt::driver_test_support::{
            Answer, Step, serve_attempts, set_stored_contract,
        };
        let node_id = "sub-steady-local-hits";
        let (op_manager, rx, peers, _guards, store) =
            op_manager_with_peers_and_store(node_id, 2).await;
        let mine = op_manager
            .ring
            .connection_manager
            .own_location()
            .location()
            .expect("own location known");
        let farther = |key: &ContractKey| -> Vec<std::net::SocketAddr> {
            let at = crate::ring::Location::from(key);
            peers
                .iter()
                .filter(|p| p.location().expect("peer location").distance(at) > mine.distance(at))
                .map(|p| p.socket_addr().expect("peer addr"))
                .collect()
        };
        let contract = (0u32..1000)
            .map(|i| {
                crate::operations::test_utils::make_test_contract(
                    format!("{node_id}-{i}").as_bytes(),
                )
            })
            .find(|contract| farther(&contract.key()).len() == 1)
            .expect("a contract we are second closest to");
        let key = contract.key();
        let requester = farther(&key)[0];
        *store.lock() = Some((key, WrappedState::new(vec![3u8; 64])));
        set_stored_contract(node_id, Some(contract));
        let sent = serve_attempts(
            op_manager.clone(),
            rx,
            crate::message::TransactionType::Subscribe,
            move |_, msg, _| Step {
                hop: None,
                answer: Answer::Reply(NetMessage::from(SubscribeMsg::Response {
                    id: *msg.id(),
                    instance_id: *key.id(),
                    result: SubscribeMsgResult::Subscribed { key },
                    hop_count: 1,
                })),
            },
        );

        for _ in 0..6 {
            answer_local_hit(&op_manager, key, requester).await;
            for _ in 0..10 {
                tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                assert!(
                    op_manager.ring.is_subscribed(&key),
                    "the lease must not lapse while the host serves a downstream"
                );
            }
        }
        // Half an hour holds at least three 8-minute leases.
        let sent = sent.load(std::sync::atomic::Ordering::SeqCst);
        assert!(
            sent >= 3,
            "the host must keep renewing upstream, but sent {sent} SUBSCRIBEs"
        );
    }

    /// Control for the tests above: a forwarded subscribe whose upstream
    /// answered still renews our lease, since that upstream registered us.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn forwarded_host_formation_still_extends_the_lease() {
        let (op_manager, key, requester, _rx, _guards) =
            local_hit_fixture("sub-forwarded-extends", true).await;
        op_manager.ring.subscribe(key);
        let original = lease_expiry(&op_manager, &key).expect("lease installed");
        tokio::time::advance(std::time::Duration::from_secs(5 * 60)).await;

        let upstream = crate::ring::interest::PeerKey::from(
            crate::transport::TransportKeypair::new().public().clone(),
        );
        let tx = Transaction::new::<SubscribeMsg>();
        register_host(
            &op_manager,
            key,
            requester,
            Some(requester),
            Some(upstream),
            false,
            &tx,
            "",
        )
        .await
        .expect("admitted and registered")
        .complete(&op_manager, key)
        .await;

        let renewed = lease_expiry(&op_manager, &key).expect("lease kept");
        assert!(
            renewed > original,
            "a forwarded subscribe answered by an upstream renews our lease"
        );
    }

    /// Positive control for the two tests below: with state and code on disk the
    /// requester IS registered and the contract is hosted.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn finalize_host_subscribe_registers_requester_when_contract_admitted() {
        let node_id = "sub-finalize-admitted";
        let (op_manager, _rx, peers, _guards, store) =
            op_manager_with_peers_and_store(node_id, 1).await;
        let contract = crate::operations::test_utils::make_test_contract(b"sub-fin-admitted");
        let key = contract.key();
        *store.lock() = Some((key, WrappedState::new(vec![1u8; 64])));
        crate::operations::route_attempt::driver_test_support::set_stored_contract(
            node_id,
            Some(contract),
        );
        let requester = peers[0].socket_addr().expect("peer addr");

        let (has_downstream, in_use) = finalize_and_report(&op_manager, key, requester).await;

        assert!(op_manager.ring.is_hosting_contract(&key));
        assert!(has_downstream && in_use, "requester must be registered");
        assert_eq!(op_manager.ring.in_use_unhosted_count(), 0);
    }

    /// A contract that a relayed SUBSCRIBE is still working on is not evicted
    /// before its subscriber is recorded, even when the node is at its limit of
    /// unsubscribed contracts and admits others meanwhile. Afterwards nothing
    /// holds it but the subscriber.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn forwarded_subscribe_keeps_the_contract_until_the_subscriber_is_recorded() {
        use crate::operations::route_attempt::driver_test_support::slow_gets;
        let node_id = "sub-hold-forwarded";
        let (op_manager, _rx, peers, _guards, store) =
            op_manager_with_peers_and_store(node_id, 1).await;
        op_manager.ring.configure_tier0_count_cap_for_test(1, false);
        let contract = crate::operations::test_utils::make_test_contract(b"sub-hold");
        let key = contract.key();
        *store.lock() = Some((key, WrappedState::new(vec![1u8; 64])));
        crate::operations::route_attempt::driver_test_support::set_stored_contract(
            node_id,
            Some(contract),
        );
        // The body fetch's store: hosted, no subscriber yet.
        op_manager.ring.host_contract(
            key,
            64,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::SubOpGet,
        );
        // Before it records the subscriber, the body fetch looks the contract up
        // in the store.
        slow_gets(node_id, Duration::from_secs(1));
        let requester = peers[0].socket_addr().expect("peer addr");
        let node = op_manager.clone();
        let finalize = tokio::spawn(async move {
            let tx = Transaction::new::<SubscribeMsg>();
            let formed = finalize_host_subscribe(
                &node,
                key,
                requester,
                Some(requester),
                None,
                Some(&node.relay_driver_admission.admit_for_test(requester)),
                &tx,
                "",
            )
            .await;
            assert_eq!(formed, HostFormation::Registered);
        });
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(
            !op_manager.ring.has_downstream_subscribers(&key),
            "scenario: the subscriber is not recorded yet"
        );
        for seed in 1..=3 {
            op_manager.ring.host_contract(
                crate::operations::test_utils::make_contract_key(seed),
                8,
                crate::ring::AccessType::Get,
                crate::ring::HostingCause::ClientGet,
            );
        }
        assert!(
            op_manager.ring.is_hosting_contract(&key),
            "evicted before its subscriber was recorded"
        );
        finalize.await.expect("finalize");
        assert!(op_manager.ring.has_downstream_subscribers(&key));
        assert_eq!(op_manager.ring.subscriber_hold_count(), 0);
    }

    /// State on disk but the CODE missing: the node cannot host the contract,
    /// so it registers NO downstream subscriber.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn finalize_host_subscribe_registers_nothing_when_code_missing() {
        let node_id = "sub-finalize-no-code";
        let (op_manager, _rx, peers, _guards, store) =
            op_manager_with_peers_and_store(node_id, 1).await;
        let contract = crate::operations::test_utils::make_test_contract(b"sub-fin-no-code");
        let key = contract.key();
        *store.lock() = Some((key, WrappedState::new(vec![1u8; 64])));
        // No stored contract code registered for `node_id`.
        let requester = peers[0].socket_addr().expect("peer addr");

        let (has_downstream, in_use) = finalize_and_report(&op_manager, key, requester).await;

        assert!(!op_manager.ring.is_hosting_contract(&key));
        assert!(
            !has_downstream && !in_use,
            "a contract that was not admitted must not gain a downstream subscriber"
        );
        assert_eq!(op_manager.ring.in_use_unhosted_count(), 0);
        assert_eq!(op_manager.ring.subscriber_hold_count(), 0);
    }

    /// The relay-lane refusal case: the admission query is refused, so the
    /// helper reports "not hosted" (which `finalize_host_subscribe` turns into
    /// "register nothing"). On the loopback lane the same contract is admitted.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn ensure_subscribed_contract_hosted_reports_false_when_relay_lane_refuses() {
        let node_id = "sub-ensure-lane-refused";
        let (op_manager, _rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(node_id, 1).await;
        let contract = crate::operations::test_utils::make_test_contract(b"sub-lane-refused");
        let key = contract.key();
        *store.lock() = Some((key, WrappedState::new(vec![3u8; 64])));
        crate::operations::route_attempt::driver_test_support::set_stored_contract(
            node_id,
            Some(contract),
        );
        crate::operations::route_attempt::driver_test_support::overload_relay_lane(node_id);

        assert_eq!(
            ensure_subscribed_contract_hosted(&op_manager, key, true).await,
            Err(UnadmittedCause::LaneOverload)
        );
        assert!(!op_manager.ring.is_hosting_contract(&key));
        assert!(
            ensure_subscribed_contract_hosted(&op_manager, key, false)
                .await
                .is_ok()
        );
        assert!(op_manager.ring.is_hosting_contract(&key));
    }

    /// The registration is checked against the hosting cache at the insert: a
    /// contract that is not hosted (for instance evicted since its admission)
    /// gains no downstream subscriber, and one that is hosted does.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn registration_requires_the_contract_to_be_hosted_at_the_insert() {
        let node_id = "sub-register-hosted-check";
        let (op_manager, _rx, peers, _guards, store) =
            op_manager_with_peers_and_store(node_id, 1).await;
        let contract = crate::operations::test_utils::make_test_contract(b"sub-reg-hosted");
        let key = contract.key();
        *store.lock() = Some((key, WrappedState::new(vec![1u8; 64])));
        crate::operations::route_attempt::driver_test_support::set_stored_contract(
            node_id,
            Some(contract),
        );
        let requester = peers[0].socket_addr().expect("peer addr");
        let tx = Transaction::new::<SubscribeMsg>();

        assert!(!op_manager.ring.is_hosting_contract(&key));
        let registered = register_downstream_subscriber_if_hosted(
            &op_manager,
            &key,
            requester,
            Some(requester),
            &tx,
            "",
        )
        .await;
        assert!(!registered, "a contract outside the hosting cache");
        assert!(!op_manager.ring.has_downstream_subscribers(&key));
        assert_eq!(op_manager.ring.in_use_unhosted_count(), 0);

        // Admitted, then evicted before the insert (the window the check
        // closes): still nothing is registered.
        let _pending = ensure_subscribed_contract_hosted(&op_manager, key, false)
            .await
            .expect("admitted");
        assert_eq!(op_manager.ring.trigger_cost_eviction_for_test(&key), 1);
        assert!(
            !register_downstream_subscriber_if_hosted(
                &op_manager,
                &key,
                requester,
                Some(requester),
                &tx,
                "",
            )
            .await
        );
        assert!(!op_manager.ring.has_downstream_subscribers(&key));

        // Hosted: the insert succeeds.
        let _pending = ensure_subscribed_contract_hosted(&op_manager, key, false)
            .await
            .expect("re-admitted");
        assert!(
            register_downstream_subscriber_if_hosted(
                &op_manager,
                &key,
                requester,
                Some(requester),
                &tx,
                "",
            )
            .await
        );
        assert!(op_manager.ring.has_downstream_subscribers(&key));
    }

    /// `finalize_host_subscribe` registers the requester BEFORE the announce
    /// that formation owes: with the node-event channel full (the announce
    /// waits up to 30s) the registration is already in place.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn finalize_host_subscribe_registers_before_a_blocked_announce() {
        use crate::operations::route_attempt::driver_test_support::{
            op_manager_with_peers_and_store_on, set_stored_contract,
        };
        let node_id = "sub-finalize-blocked-announce";
        let (op_manager, _rx, peers, _guards, store) =
            op_manager_with_peers_and_store_on(node_id, 1, Some(1)).await;
        let contract = crate::operations::test_utils::make_test_contract(b"sub-fin-blocked");
        let key = contract.key();
        *store.lock() = Some((key, WrappedState::new(vec![1u8; 64])));
        set_stored_contract(node_id, Some(contract));
        let requester = peers[0].socket_addr().expect("peer addr");
        let filler = crate::operations::test_utils::make_test_contract(b"sub-fin-blocked-filler");
        announce_contract_hosted_for_test(&op_manager, filler.key()).await;

        let worker = op_manager.clone();
        let finalize = tokio::spawn(async move {
            let tx = Transaction::new::<SubscribeMsg>();
            finalize_host_subscribe(
                &worker,
                key,
                requester,
                Some(requester),
                None,
                Some(&worker.relay_driver_admission.admit_for_test(requester)),
                &tx,
                "",
            )
            .await
        });
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(
            !finalize.is_finished(),
            "scenario: formation must still be awaiting its announcement"
        );
        assert!(op_manager.ring.is_hosting_contract(&key));
        assert!(
            op_manager.ring.has_downstream_subscribers(&key),
            "the requester is registered before the announce"
        );
        assert_eq!(op_manager.ring.in_use_unhosted_count(), 0);
        assert_eq!(
            finalize.await.expect("finalize task"),
            HostFormation::Registered
        );
    }

    /// The originator's first admission of a contract whose state and code are
    /// on disk forms the host: it registers local hosting (so the contract
    /// joins anti-entropy and its interest is sent), not only the advert.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn originator_first_admission_registers_local_hosting() {
        let node_id = "sub-originator-forms-host";
        let (op_manager, _rx, peers, _guards, store) =
            op_manager_with_peers_and_store(node_id, 1).await;
        let contract = crate::operations::test_utils::make_test_contract(b"sub-orig-host");
        let key = contract.key();
        *store.lock() = Some((key, WrappedState::new(vec![1u8; 64])));
        crate::operations::route_attempt::driver_test_support::set_stored_contract(
            node_id,
            Some(contract),
        );
        let upstream = peers[0].socket_addr().expect("peer addr");
        assert!(!op_manager.interest_manager.has_local_interest(&key));

        // A renewal, so the only possible source of local interest is the
        // hosting registration that host formation performs.
        finalize_originator_subscribe(
            &op_manager,
            key,
            upstream,
            true,
            InterestOwner::Clients,
            None,
            false,
        )
        .await;

        assert!(op_manager.ring.is_hosting_contract(&key));
        assert!(
            op_manager.interest_manager.has_local_interest(&key),
            "the first admission must register local hosting"
        );
    }

    /// The originator advertises hosting only for a contract it hosts: when the
    /// body fetch succeeds but the admission is refused (the code is gone by the
    /// time of the admission query), nothing is announced.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn originator_does_not_announce_a_contract_it_failed_to_admit() {
        use crate::operations::route_attempt::driver_test_support::{
            set_stored_contract, slow_gets,
        };
        let node_id = "sub-originator-no-announce";
        let (op_manager, _rx, peers, _guards, store) =
            op_manager_with_peers_and_store(node_id, 1).await;
        let contract = crate::operations::test_utils::make_test_contract(b"sub-orig-no-ann");
        let key = contract.key();
        *store.lock() = Some((key, WrappedState::new(vec![1u8; 64])));
        set_stored_contract(node_id, Some(contract));
        // Each handler read takes 1s and reads the store at its end: the body
        // fetch (ending at 1s) sees the code, the admission query (ending at
        // 2s) does not.
        slow_gets(node_id, Duration::from_secs(1));
        let id = node_id.to_string();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(1500)).await;
            set_stored_contract(&id, None);
        });
        let upstream = peers[0].socket_addr().expect("peer addr");

        finalize_originator_subscribe(
            &op_manager,
            key,
            upstream,
            true,
            InterestOwner::Clients,
            None,
            false,
        )
        .await;

        assert!(
            !op_manager.ring.is_hosting_contract(&key),
            "scenario: refused"
        );
        assert!(
            !op_manager.neighbor_hosting.is_hosted_locally(&key),
            "a contract that was not admitted must not be advertised"
        );
    }

    async fn announce_contract_hosted_for_test(op_manager: &OpManager, key: ContractKey) {
        let _timed_out = tokio::time::timeout(
            Duration::from_secs(1),
            super::super::announce_contract_hosted(op_manager, &key),
        )
        .await;
    }

    /// A request that fails on the local hit and again on the forwarded path
    /// is counted once, under the first cause.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn unadmitted_recorder_counts_one_cause_per_request() {
        let (op_manager, _rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store("sub-recorder", 1).await;
        {
            let mut recorder = UnadmittedRecorder::new(&op_manager);
            recorder.note(UnadmittedCause::CannotHost);
            recorder.note(UnadmittedCause::EvictedDuringRegistration);
        }
        {
            let _untouched = UnadmittedRecorder::new(&op_manager);
        }
        assert_eq!(op_manager.ring.subscribe_unadmitted_totals(), [0, 1, 0, 0]);
    }
}
