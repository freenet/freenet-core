#[cfg(debug_assertions)]
use std::backtrace::Backtrace as StdTrace;
use std::time::Duration;

use freenet_stdlib::prelude::{ContractInstanceId, ContractKey};
use tokio::sync::mpsc::error::SendError;

use crate::{
    config::GlobalExecutor,
    contract::{ContractError, ExecutorError},
    message::{Transaction, TransactionType},
    node::{ConnectionError, OpManager},
    ring::{Location, PeerKeyLocation, RingError},
};

pub(crate) mod bootstrap;
pub(crate) mod connect;
// EXPERIMENT-ONLY findability instrumentation (NOT for ship). See the module
// docs; gated to test/testing builds so it never links into production.
#[cfg(any(test, feature = "testing"))]
pub(crate) mod findability_probe;
pub(crate) mod get;
pub(crate) mod not_found_backoff;
pub(crate) mod op_ctx;
pub(crate) mod orphan_streams;
pub(crate) mod put;
pub(crate) mod relay_admission;
pub(crate) mod reply_key_fault_injection;
#[cfg(all(test, feature = "simulation_tests"))]
mod reply_key_sim_e2e_tests;
pub(crate) mod route_attempt;
pub(crate) mod stream_progress;
pub(crate) mod subscribe;
#[cfg(test)]
pub(crate) mod test_utils;
pub(crate) mod update;
pub(crate) mod visited_peers;

pub(crate) use op_ctx::OpCtx;
pub(crate) use visited_peers::VisitedPeers;

// Driver finalization paths publish `HostResult` directly via
// `result_router_tx` (see `op_ctx_task::*`); no central carrier
// is required.

#[derive(Debug)]
#[allow(dead_code)]
pub(crate) enum OpOutcome<'a> {
    /// An op which involves a contract completed successfully.
    ContractOpSuccess {
        target_peer: &'a PeerKeyLocation,
        contract_location: Location,
        /// Time the operation took to initiate.
        first_response_time: Duration,
        /// Size of the payload (contract, state, etc.) in bytes.
        payload_size: usize,
        /// Transfer time of the payload.
        payload_transfer_time: Duration,
    },
    /// An op which involves a contract completed successfully but has no timing data
    /// (put, update). Feeds only the failure estimator.
    ContractOpSuccessUntimed {
        target_peer: &'a PeerKeyLocation,
        contract_location: Location,
    },
    /// An op which involves a contract completed unsuccessfully.
    ContractOpFailure {
        target_peer: &'a PeerKeyLocation,
        contract_location: Location,
    },
    /// In transit contract operation.
    Incomplete,
    /// This operation stats are not relevant for this peer.
    Irrelevant,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum OpError {
    #[error(transparent)]
    ConnError(#[from] ConnectionError),
    #[error(transparent)]
    RingError(#[from] RingError),
    #[error(transparent)]
    ContractError(#[from] ContractError),
    #[error(transparent)]
    ExecutorError(#[from] ExecutorError),

    #[error("unexpected operation state")]
    UnexpectedOpState,
    #[error(
        "cannot perform a state transition from the current state with the provided input (tx: {tx})"
    )]
    InvalidStateTransition {
        tx: Transaction,
        #[cfg(debug_assertions)]
        state: Option<Box<dyn std::fmt::Debug + Send + Sync>>,
        #[cfg(debug_assertions)]
        trace: StdTrace,
    },
    #[error("failed notifying, channel closed")]
    NotificationError,
    /// The peer this op was awaiting was pruned before sending its terminal
    /// reply (#4313). Delivered through the waiter channel by the
    /// `TransactionOrphaned` handler. Routes to the generic advance arm in
    /// `drive_retry_loop` (the peer is gone — do not infra-retry it), unlike
    /// `NotificationError` which infra-retries the same peer.
    #[error("awaited peer {peer} disconnected before replying")]
    PeerDisconnected { peer: std::net::SocketAddr },
    #[error("notification channel error: {0}")]
    NotificationChannelError(String),
    #[allow(dead_code)]
    #[error("unspected transaction type, trying to get a {0:?} from a {1:?}")]
    IncorrectTxType(TransactionType, TransactionType),
    #[allow(dead_code)]
    #[error("op not present: {0}")]
    OpNotPresent(Transaction),

    // Streaming-related errors
    #[error("stream was cancelled")]
    StreamCancelled,
    #[error("failed to claim orphan stream")]
    OrphanStreamClaimFailed,

    /// Admission-gate rejection: a `start_client_*` was called after
    /// `ShutdownHandle::shutdown` flipped the `OpManager::shutting_down`
    /// flag. The driver task is NOT spawned and the counter is NOT
    /// bumped — the client should retry once the node is back up.
    /// Closes the drain race window between `counter == 0` and
    /// `NodeEvent::Disconnect`.
    #[error("node is shutting down; client operation rejected")]
    NodeShuttingDown,

    /// Phase 7 egress self-block (#4300): a local client tried to
    /// originate a PUT/GET/SUBSCRIBE/UPDATE for a contract this node
    /// has banned. The driver task is NOT spawned — we refuse to
    /// launder requests for a contract we have decided is harmful. The
    /// receive-side gate (PR #4299) already drops inbound requests for
    /// the same contract; this is the complementary egress gate so the
    /// ban is a true block, not just a receive-side filter. Surfaced to
    /// the client as a typed error rather than silently proceeding into
    /// a timeout.
    #[error("contract {instance_id} is banned on this node; request rejected")]
    ContractBanned { instance_id: ContractInstanceId },

    /// #5809: a relayed merge failed with "missing contract parameters"
    /// because the contract was evicted after the relay driver's hosting
    /// check and before the merge ran (the eviction rides the contract
    /// handler's control lane, which overtakes the relay lane). Decided once,
    /// in `update::update_contract`, so its log level and the driver's
    /// handling cannot disagree. Only `ApplyOrigin::NetworkRelay` applies
    /// return it. A broadcast receive counts it as `RxNotHosted`; a routed
    /// `RequestUpdate` and a PUT `ProbeReconcile` route the write on toward
    /// the hosts. The PUT originator's reverse-delta apply is also tagged
    /// `NetworkRelay` but has no hosting gate; it treats any merge error as
    /// best-effort, so there the variant only changes the log level.
    ///
    /// Hosting state is read after the failure, not captured at the gate, so
    /// a contract evicted and hosted again before the failure returns is
    /// reported as the original error (the pre-#5809 behaviour).
    #[error("contract {key} was evicted before the relayed update could be merged")]
    RelayedApplyLostContract { key: ContractKey },

    /// The last hop of a relayed PUT cannot store the contract without evicting
    /// one that has subscribers. Answered upstream as an overload, so the
    /// originator tries another peer.
    #[error("no room to host contract {key} beside the contracts with subscribers")]
    HostingFull { key: ContractKey },
}

impl OpError {
    pub fn invalid_transition(tx: Transaction) -> Self {
        Self::InvalidStateTransition {
            tx,
            #[cfg(debug_assertions)]
            state: None,
            #[cfg(debug_assertions)]
            trace: StdTrace::force_capture(),
        }
    }

    /// Returns true if this error indicates a contract's WASM merge function
    /// ran and rejected the update. When true, the contract code is present
    /// locally and auto-fetching would be unnecessary.
    ///
    /// BROADER than `is_invalid_update_rejection` : includes runtime failures
    /// like OOG/timeout/traps. Use this for auto-fetch decisions, NOT for log
    /// severity. See `ExecutorError::is_contract_exec_rejection`.
    pub fn is_contract_exec_rejection(&self) -> bool {
        matches!(self, Self::ExecutorError(e) if e.is_contract_exec_rejection())
    }

    /// Narrow predicate for the originator-side UPDATE auto-fetch
    /// trigger: returns true only for "missing contract parameters"
    /// from `runtime.rs::get_params`. See
    /// `ExecutorError::is_missing_contract_parameters` for rationale.
    pub fn is_missing_contract_parameters(&self) -> bool {
        matches!(self, Self::ExecutorError(e) if e.is_missing_contract_parameters())
    }

    /// Returns true ONLY when the contract WASM merge function rejected the
    /// update with a typed `InvalidUpdate{,WithInfo}` error (the benign
    /// stale-state case from issue #3914). Use this for log-severity
    /// decisions: real WASM faults (OOG, traps, timeouts) return false here
    /// and stay at ERROR/WARN. See `ExecutorError::is_invalid_update_rejection`.
    pub fn is_invalid_update_rejection(&self) -> bool {
        matches!(self, Self::ExecutorError(e) if e.is_invalid_update_rejection())
    }

    /// Returns true for the typed `ContractQueueFull` marker. Callers MUST
    /// gate amplification side effects (auto-fetch, ResyncRequest, ERROR
    /// logs) on this predicate so a saturated contract queue doesn't induce
    /// network-wide storms. See `ExecutorError::is_contract_queue_full` and
    /// issue #4251.
    pub fn is_contract_queue_full(&self) -> bool {
        matches!(self, Self::ExecutorError(e) if e.is_contract_queue_full())
    }

    /// Returns true when the executor refused because related contract state
    /// the operation needs is not available on this node.
    pub fn is_missing_related(&self) -> bool {
        matches!(self, Self::ExecutorError(e) if e.is_missing_related())
    }

    /// The related contract a `MissingRelated` refusal names, if this is one.
    pub(crate) fn missing_related_id(&self) -> Option<freenet_stdlib::prelude::ContractInstanceId> {
        let Self::ExecutorError(e) = self else {
            return None;
        };
        e.missing_related_id()
    }

    /// Returns true ONLY when the contract's WASM merge/validate hit the
    /// execution time limit (#4861). Used by the per-contract merge-failure
    /// backoff to select the longer Timeout-class cooldown. See
    /// `ExecutorError::is_wasm_timeout`.
    pub fn is_wasm_timeout(&self) -> bool {
        matches!(self, Self::ExecutorError(e) if e.is_wasm_timeout())
    }

    /// Returns true ONLY when the contract's WASM merge/validate never ran
    /// because it sat queued on a saturated blocking pool past the deadline
    /// (#4864 round-6). The broadcast drivers' record sites EXCLUDE it from the
    /// merge-failure backoff (like queue-full) and route it through the
    /// transient resync heal, since the guest never applied the delta. Disjoint
    /// from `is_wasm_timeout`. See `ExecutorError::is_scheduler_timeout`.
    pub fn is_scheduler_timeout(&self) -> bool {
        matches!(self, Self::ExecutorError(e) if e.is_scheduler_timeout())
    }
}

impl<T> From<SendError<T>> for OpError {
    fn from(_: SendError<T>) -> OpError {
        OpError::NotificationError
    }
}

/// Phase 7 egress self-block (#4300). Returns `Err(OpError::ContractBanned)`
/// if `instance_id`'s contract is on this node's ban list, otherwise
/// `Ok(())`.
///
/// Called at the top of every client-originator entry point
/// (`start_client_put` / `_get` / `_subscribe` / `_update`) BEFORE the
/// driver task is spawned, so a banned contract's request is rejected
/// with a typed error instead of consuming this node's outbound network
/// resources and then failing (or worse, succeeding at peers that don't
/// know about our ban). This mirrors the receive-side wire-boundary drop
/// added in PR #4299: a banned contract can neither receive new state via
/// this node (receive gate) nor transmit new state via this node (this
/// egress gate).
///
/// Keyed on `ContractInstanceId` because that is what the ban list keys
/// on and what every entry point has available (`key.id()` for PUT/UPDATE,
/// the bare `instance_id` for GET/SUBSCRIBE). Factored out of the four
/// entry points so the gate logic is unit-testable against a
/// `ContractBanList` directly, and so the early-return shape stays
/// identical across ops. The fan-out egress path (`BroadcastStateChange`)
/// has no client to notify, so it skips rather than erroring — that gate
/// lives at its own call site in `p2p_protoc.rs`.
///
/// # Errors
///
/// Returns `Err(OpError::ContractBanned { instance_id })` when the
/// contract is currently on this node's `ContractBanList`. Returns
/// `Ok(())` for any non-banned (or expired-ban) contract.
pub(crate) fn reject_if_contract_banned(
    op_manager: &OpManager,
    instance_id: &ContractInstanceId,
) -> Result<(), OpError> {
    reject_if_contract_banned_on(&op_manager.ring.contract_ban_list, instance_id)
}

/// Egress-gate core, extracted from [`reject_if_contract_banned`] so the
/// real `is_banned`-backed decision can be unit-tested against a
/// `ContractBanList` fixture directly, without standing up a full
/// `OpManager` (which spawns background tasks and needs a `NodeConfig`,
/// channels, and a `NetEventRegister`). Mirrors the `*_on` extraction
/// convention used throughout `op_state_manager.rs` for the same reason.
///
/// # Errors
///
/// Returns `Err(OpError::ContractBanned { instance_id })` when the
/// contract is currently on `ban_list`. Returns `Ok(())` otherwise.
pub(crate) fn reject_if_contract_banned_on(
    ban_list: &crate::ring::contract_ban_list::ContractBanList,
    instance_id: &ContractInstanceId,
) -> Result<(), OpError> {
    if ban_list.is_banned(instance_id) {
        tracing::debug!(
            %instance_id,
            phase = "egress_banned_reject",
            "rejecting locally started request for banned contract"
        );
        return Err(OpError::ContractBanned {
            instance_id: *instance_id,
        });
    }
    Ok(())
}

/// Whether a `GetQuery { return_contract_code: true }` reply proves that both
/// state and contract code are on disk under the exact requested `ContractKey`
/// (matching both instance ID and code hash, #5782).
pub(crate) fn stored_state_and_code_match(
    stored: &Result<crate::contract::ContractHandlerEvent, crate::contract::ContractError>,
    key: &ContractKey,
) -> bool {
    matches!(
        stored,
        Ok(crate::contract::ContractHandlerEvent::GetResponse {
            key: Some(stored_key),
            response: Ok(crate::contract::StoreResponse {
                state: Some(_),
                contract: Some(_),
            }),
        }) if stored_key.code_hash() == key.code_hash()
    )
}

/// Outcome of running the shared hosting admission chokepoint (#6636).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct AdmitHostedOutcome {
    /// True if the contract is hosted after this call (inserted or refreshed);
    /// false when an [`crate::ring::AdmissionPolicy::Offer`] or
    /// [`crate::ring::AdmissionPolicy::RemoteDemand`] was declined.
    pub admitted: bool,
    /// True if this call newly inserted the contract into `HostingCache`.
    pub is_new: bool,
    /// True if host formation ran: a new host, or one whose formation had not
    /// run yet, with state and code present on disk and still hosted after
    /// eviction.
    pub forms_host: bool,
}

/// Unified hosting admission chokepoint (#4735, #5780, #6636).
///
/// Routes GET, PUT, and SUBSCRIBE through ONE admission, teardown, disk
/// reclamation, and host-formation sequence:
/// 1. Calls `op_manager.ring.admit_contract(...)`.
/// 2. Optionally marks `local_client_access` when `mark_local_client` is true.
/// 3. Replays every `evicted_in_use_teardown` against `InterestManager`,
///    unregisters local hosting (re-checking `is_hosting_contract` for #5780),
///    and dispatches `reclaim_evicted_contract`.
/// 4. When newly hosted with state and code present (checking on-disk code for
///    re-hosts from existing state, #5782) and still hosted, runs
///    [`complete_host_formation`]; otherwise broadcasts any `removed_contracts`.
///    A contract admitted while its code was missing forms no host then, so it
///    forms one on the first later GET or PUT that stores them or finds them
///    on disk ([`host_is_formed`]).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn admit_hosted_contract(
    op_manager: &OpManager,
    key: ContractKey,
    size_bytes: u64,
    access_type: crate::ring::AccessType,
    cause: crate::ring::HostingCause,
    origin: crate::ring::DemandOrigin,
    policy: crate::ring::AdmissionPolicy,
    mark_local_client: bool,
    state_persisted_now: bool,
    verify_code_on_rehost: bool,
    is_relay: bool,
) -> AdmitHostedOutcome {
    let (outcome, pending) = admit_hosted_contract_deferred(
        op_manager,
        key,
        size_bytes,
        access_type,
        cause,
        origin,
        policy,
        mark_local_client,
        state_persisted_now,
        verify_code_on_rehost,
        is_relay,
    )
    .await;
    if let Some(removed) = pending {
        complete_host_formation(op_manager, key, removed).await;
    }
    outcome
}

/// [`admit_hosted_contract`] without the final [`complete_host_formation`]:
/// the second value is `Some(removed)` when host formation is still to run
/// (the caller then calls [`complete_host_formation`] with `removed`), so a
/// caller that must reply first can do so before the network-bound announce.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn admit_hosted_contract_deferred(
    op_manager: &OpManager,
    key: ContractKey,
    size_bytes: u64,
    access_type: crate::ring::AccessType,
    cause: crate::ring::HostingCause,
    origin: crate::ring::DemandOrigin,
    policy: crate::ring::AdmissionPolicy,
    mark_local_client: bool,
    state_persisted_now: bool,
    verify_code_on_rehost: bool,
    is_relay: bool,
) -> (AdmitHostedOutcome, Option<Vec<ContractKey>>) {
    let access_result =
        op_manager
            .ring
            .admit_contract(key, size_bytes, access_type, cause, origin, policy);
    if !access_result.admitted {
        return (
            AdmitHostedOutcome {
                admitted: false,
                is_new: false,
                forms_host: false,
            },
            None,
        );
    }

    if mark_local_client {
        op_manager.ring.mark_local_client_access(&key);
    }

    for teardown in &access_result.evicted_in_use_teardown {
        sync_interest_for_evicted_in_use(op_manager, teardown);
    }

    let mut removed_contracts = Vec::new();
    for (evicted_key, expected_generation) in &access_result.evicted {
        // Skip if re-hosted since the eviction decision (#5780).
        if !op_manager.ring.is_hosting_contract(evicted_key)
            && op_manager
                .interest_manager
                .unregister_local_hosting(evicted_key)
        {
            removed_contracts.push(*evicted_key);
        }
        reclaim_evicted_contract(op_manager, *evicted_key, *expected_generation);
    }

    // Not `is_new` alone: a contract admitted while its code was missing owes
    // its formation until an access finds the code stored.
    let owes_formation = access_result.is_new || !host_is_formed(op_manager, &key);
    let rehost_has_code = if owes_formation
        && verify_code_on_rehost
        && !state_persisted_now
        && op_manager.ring.is_hosting_contract(&key)
    {
        let query = crate::contract::ContractHandlerEvent::GetQuery {
            instance_id: *key.id(),
            return_contract_code: true,
        };
        let stored = if is_relay {
            op_manager.notify_contract_handler_relay(query).await
        } else if mark_local_client {
            op_manager
                .notify_contract_handler_prioritized(query, crate::contract::Priority::ClientLocal)
                .await
        } else {
            op_manager.notify_contract_handler(query).await
        };
        stored_state_and_code_match(&stored, &key)
    } else {
        false
    };

    let forms_host = owes_formation
        && (state_persisted_now || rehost_has_code)
        && op_manager.ring.is_hosting_contract(&key);

    let pending = if forms_host {
        Some(removed_contracts)
    } else {
        if !removed_contracts.is_empty() {
            broadcast_change_interests(op_manager, Vec::new(), removed_contracts).await;
        }
        None
    };

    (
        AdmitHostedOutcome {
            admitted: true,
            is_new: access_result.is_new,
            forms_host,
        },
        pending,
    )
}

/// Whether [`complete_host_formation`] has taken effect for `key`: it is both
/// registered as hosted and advertised. A hosted contract that is not still
/// owes formation. Usually it was admitted while its code was missing. It may
/// also have a formation waiting on its announce (a second one is harmless,
/// each half takes effect once), have been advertised by a SUBSCRIBE only, or
/// have lost one half to an eviction that raced a re-host.
pub(crate) fn host_is_formed(op_manager: &OpManager, key: &ContractKey) -> bool {
    op_manager.interest_manager.is_registered_host(key)
        && op_manager.neighbor_hosting.is_hosted_locally(key)
}

/// Side effects of a contract becoming hosted with its state held locally
/// (#5780): advertise it to neighbours (so it receives live UPDATE fan-out),
/// nudge placement, register local hosting (so it joins anti-entropy,
/// hosting-invariants invariant 1), and send one interest change carrying it
/// together with any `removed` contracts from the same event.
///
/// One helper so every path that forms a host runs the whole sequence: the GET
/// cache path and the PUT relay store both call it. A path that registered
/// without announcing left a re-hosted copy unadvertised after its eviction had
/// retracted the advertisement; one that announced without checking the
/// contract was still hosted left an advertisement and a hosting flag for a
/// contract it no longer held.
///
/// Callers check `is_hosting_contract` first, and the helper checks again after
/// the announce, which can wait up to 30s: if the contract was evicted in that
/// window nothing is registered, so no local-hosting flag or `added` interest
/// outlives the eviction. Nor is anything registered if the eviction retracted
/// the advertisement and a re-host without the code followed: that host still
/// owes formation ([`host_is_formed`]). The retraction issued then is often a no-op, since
/// the eviction already removed the advertisement entry; like every hosting
/// retraction it is best-effort, and a dropped one is healed when a co-host
/// re-requests our hosted set on the interest heartbeat (~5 min). Neither check
/// is atomic with eviction: a flag set just before an eviction is cleared and
/// retracted by the hosting sweep's reconciliation, within
/// `RECONCILE_MIN_UNUSED_AGE` plus one sweep interval.
pub(crate) async fn complete_host_formation(
    op_manager: &OpManager,
    key: ContractKey,
    removed: Vec<ContractKey>,
) {
    announce_contract_hosted(op_manager, &key).await;
    // The announce can wait up to 30s; an evicted contract re-hosted or
    // re-subscribed meanwhile must not be sent as removed after its own
    // addition went out.
    let removed: Vec<ContractKey> = removed
        .into_iter()
        .filter(|k| {
            !op_manager.ring.is_hosting_contract(k)
                && !op_manager.interest_manager.has_local_interest(k)
        })
        .collect();
    if !op_manager.ring.is_hosting_contract(&key) {
        retract_advertisement_for_evicted_contract(op_manager, &key);
        if !removed.is_empty() {
            broadcast_change_interests(op_manager, Vec::new(), removed).await;
        }
        return;
    }
    let added = if op_manager.neighbor_hosting.is_hosted_locally(&key)
        && op_manager.interest_manager.register_local_hosting(&key)
    {
        vec![key]
    } else {
        Vec::new()
    };
    if !added.is_empty() || !removed.is_empty() {
        broadcast_change_interests(op_manager, added, removed).await;
    }
}

/// Announces to neighbors that we're hosting a contract.
/// This broadcasts to all connected peers so they know to forward UPDATEs to us.
pub(crate) async fn announce_contract_hosted(op_manager: &OpManager, key: &ContractKey) {
    if let Some(announcement) = op_manager.neighbor_hosting.on_contract_hosted(key) {
        tracing::debug!(
            %key,
            "NEIGHBOR_HOSTING: Announcing contract hosted to neighbors"
        );
        // DELIBERATELY blocking — unlike the other Broadcast* emission
        // sites in this PR, `announce_contract_hosted` carries a
        // one-shot transition: `on_contract_hosted(key)` above just
        // inserted `key` into `my_contracts`, and any subsequent call
        // for the same key returns `None` (the `if let Some(...)`
        // arm we are inside never re-fires). Dropping this emission
        // on `Full` would silently lose the only hosting
        // announcement we will ever send for this contract, leaving
        // neighbors unaware that this node hosts it until a
        // reconnect or unrelated state-exchange round.
        //
        // Acceptable trade-off because this path runs only on the
        // *first* PUT/GET of a new contract — low frequency, so a
        // 30s blocking await under wedge conditions is rare and the
        // error is preferable to silent loss. If this becomes a
        // wedge contributor in its own right, the right fix is to
        // separate the `my_contracts` insertion from the
        // announcement (so the transition isn't consumed until the
        // broadcast is queued), not to switch back to try_notify.
        // See review on PR #4231 (Codex P1) and #4145.
        if let Err(err) = op_manager
            .notify_node_event(crate::message::NodeEvent::BroadcastHostingUpdate {
                message: announcement,
            })
            .await
        {
            tracing::warn!(
                contract = %key,
                error = %err,
                phase = "error",
                "NEIGHBOR_HOSTING: Failed to broadcast hosting announcement"
            );
        }
    }
}

/// Retracts our advertisement that we host `key`, telling connected co-hosts to
/// stop fanning updates to us and stop routing reads to us for it. The retraction
/// half of Fix 1 (#4642 spec step 1).
///
/// Called from `RuntimePool::remove_contract` once a required on-disk half is
/// actually gone — the confirmed-`ReclaimOutcome::Full | Partial` delete path (a
/// `Partial` half-delete can no longer be served, so it retracts too; `Err`, with
/// nothing deleted, does not) — i.e. AFTER the re-host / re-subscribe /
/// newer-generation guards that would otherwise keep the contract.
///
/// This is the RECLAMATION-side retraction and it is now a backstop, not the
/// primary one: eviction retracts at the eviction decision via
/// [`retract_advertisement_for_evicted_contract`], because gating the
/// advertisement on the delete succeeding let an evicted contract keep receiving
/// and applying updates indefinitely (#5059 — read that function's doc for the
/// loop). This path still covers a delete that reaches reclamation from anywhere
/// the eviction funnel did not, and `on_contract_unhosted` is idempotent, so
/// re-entering it after the advertisement is already gone is a harmless no-op.
///
/// Best-effort and non-blocking — see [`emit_hosting_retraction`].
pub(crate) fn announce_contract_unhosted(op_manager: &OpManager, key: &ContractKey) {
    if let Some(retraction) = op_manager.neighbor_hosting.on_contract_unhosted(key) {
        tracing::debug!(
            %key,
            "NEIGHBOR_HOSTING: Retracting hosting advertisement to neighbors"
        );
        emit_hosting_retraction(op_manager, key, retraction);
    }
}

/// Retract the co-host advertisement for a contract the hosting cache has just
/// EVICTED, unless it has already been re-hosted or is back in use.
///
/// This is the advertisement half of eviction, and it is deliberately NOT gated on
/// the on-disk delete succeeding. [`announce_contract_unhosted`] fires from
/// `RuntimePool::remove_contract` on a confirmed delete, behind three guards; the
/// third of those — "the state generation advanced since eviction" — is a guard on
/// deleting BYTES, and using it to gate the advertisement created a self-sustaining
/// loop (#5059):
///
/// 1. cost-pressure eviction sheds a zero-demand storm contract, but the
///    advertisement stays, and co-host fan-out targets come from the advertisement
///    (`neighbor_hosting`) with no interest check;
/// 2. so inbound updates keep arriving and keep being applied — which is where the
///    WASM CPU the eviction was supposed to reclaim actually goes;
/// 3. every applied update bumps the state generation, so the deferred
///    `EvictContract` always bails at guard 3, never reaches the retraction, and
///    re-queues itself for a retry that bails the same way;
/// 4. and the ~5-min full-set re-request replays `my_contracts`, actively
///    RE-ASSERTING the phantom advertisement to every co-host.
///
/// Field evidence (#5040): a contract's `send_update_notification` warn ran at
/// ~10-11/s continuously THROUGH three separate cost evictions of that contract,
/// with no gap at any eviction timestamp.
///
/// Retracting here instead is what invariant 1 asks for — advertise iff a fresh
/// in-mesh host — because eviction is exactly the moment the contract stops being
/// one. Holding bytes on disk that no longer belong to any hosted contract is a
/// reclamation concern, and reclamation keeps its own retries.
///
/// Three conditions mean "still a host", and any of them keeps the
/// advertisement:
///
/// - `is_hosting_contract` — a GET/PUT re-hosted it into the hosting cache.
/// - `contract_in_use` — a client or downstream subscriber re-registered.
///   (These two match guards 1 and 2 in `RuntimePool::remove_contract`.)
/// - `is_subscribed` — we hold a live upstream subscription lease. A lease is
///   not demand (it follows hosting); it is checked here because a SUBSCRIBE
///   installs it before the body fetch and the announce, so a live lease may
///   mean a host is forming. A lease left on a contract with no host and no
///   demand is not renewed, so it lapses within one lease period (#5782). The
///   hosting sweep's reconciliation calls this retraction every pass for each
///   advertised or tracked contract that has been unhosted and unused for
///   `RECONCILE_MIN_UNUSED_AGE` and is lease-free, so the advertisement goes
///   on the first such pass after the lease ends, however it ended.
///
/// The lease check is what makes the ordering guarantee below hold for the
/// SUBSCRIBE path, whose announce is gated on the body being present ON DISK
/// (`finalize_originator_subscribe` → `fetch_contract_if_missing` →
/// `has_contract`), not on a hosting-cache insert. `ring.subscribe` installs the
/// lease before both that fetch and that announce, so the lease is the signal
/// that is reliably set first there. Without it, a contract evicted with its
/// state still on disk and awaiting reclamation could be re-subscribed, announce,
/// and then have the pending-reclamation retry retract it right back out — leaving
/// the node subscribed, holding the body, and unadvertised.
///
/// This does not weaken the eviction retraction, because `HostingManager` drops
/// zero-subscriber leases at eviction time for both periodic sweeps
/// (`sweep_expired_hosting_with_cost_and_idle`) and GET/PUT insert-eviction
/// (`record_contract_access`) before callers invoke reclamation. A live lease
/// seen here therefore reflects a concurrent re-subscribe (such as one landing
/// during pending reclamation), which must keep its advertisement.
///
/// The check runs AFTER the removal — see
/// `NeighborHostingManager::on_contract_unhosted_unless_rehosted` for why that
/// ordering is the race-free one.
///
/// Idempotent: a pending-reclamation retry re-entering this is a no-op once the
/// advertisement is gone. Best-effort emission, like its siblings.
pub(crate) fn retract_advertisement_for_evicted_contract(
    op_manager: &OpManager,
    key: &ContractKey,
) {
    let retraction = op_manager
        .neighbor_hosting
        .on_contract_unhosted_unless_rehosted(key, || {
            op_manager.ring.is_hosting_contract(key)
                || op_manager.ring.contract_in_use(key)
                || op_manager.ring.is_subscribed(key)
        });
    if let Some(retraction) = retraction {
        tracing::debug!(
            %key,
            "NEIGHBOR_HOSTING: Retracting hosting advertisement for an evicted contract"
        );
        emit_hosting_retraction(op_manager, key, retraction);
    }
}

/// Put a prepared `HostingAnnounce{removed}` on the wire.
///
/// Best-effort and non-blocking (`try_notify_node_event`): unlike
/// [`announce_contract_hosted`] (a one-shot hosting announce that MUST be
/// delivered, hence its blocking await), a dropped retraction self-heals within
/// one interest-heartbeat interval (~5 min) when a co-host re-requests our full
/// hosted set and full-replaces its view of us (the piggybacked hosting
/// re-request in `interest_heartbeat`) — that replay is only a backstop for a
/// dropped MESSAGE, never for a `my_contracts` entry that should not be there.
fn emit_hosting_retraction(
    op_manager: &OpManager,
    key: &ContractKey,
    retraction: crate::message::NeighborHostingMessage,
) {
    if let Err(err) =
        op_manager.try_notify_node_event(crate::message::NodeEvent::BroadcastHostingUpdate {
            message: retraction,
        })
    {
        // Best-effort by design — the periodic full-set re-request
        // (piggybacked on `interest_heartbeat`) is the convergence backstop for
        // a dropped retraction. Debug, not warn: benign back-pressure under load.
        //
        // The counter, not this log, is the field signal: `debug!` compiles out
        // in release, and a node under the #5059 broadcast storm is exactly when
        // this cap-2048 channel is most likely to be full — so without it a slow
        // heal and a failed fix look identical in production.
        crate::node::network_status::record_hosting_retraction_dropped();
        tracing::debug!(
            contract = %key,
            error = %err,
            "NEIGHBOR_HOSTING: retraction broadcast dropped (best-effort; \
             healed by periodic full-set re-request)"
        );
    } else {
        crate::node::network_status::record_hosting_retraction_emitted();
    }
}

/// Terminal advertisement consult (hosting redesign piece C, invariant 5:
/// "findability is routing + on-demand advertisement").
///
/// A GET/SUBSCRIBE routes toward a contract's key and reaches a *terminus*
/// — the closest peer it can route to, from which `k_closest_potentially_
/// hosting` yields no closer candidate. Location routing is purely
/// distance-based, so it never selects a neighbor that happens to host the
/// contract but sits *off* the direct routing path (farther from the key).
/// Before the terminus gives up with NotFound, it consults the host
/// advertisements its neighbors already broadcast (`NeighborHostingManager`)
/// and forwards the request to an advertised host if one exists.
///
/// This is NOT speculative pre-replication (invariant 5 forbids that): it
/// only ever forwards to a peer that *already advertised* hosting the
/// contract. It pushes and caches nothing and manufactures no demand.
///
/// Returns up to `max_hosts` connected advertised hosts, closest-to-key
/// first, each paired with its resolved socket address. `is_excluded`
/// screens out peers already tried/visited plus this node and the upstream
/// (so the consult can reuse the caller's existing visited/dedup state and
/// cannot loop back). Records the per-node consult attempt (and a hit when
/// at least one usable host is returned) on both the production
/// `network_status` scalars and the simulation-visible `GlobalTestMetrics`.
pub(crate) fn consult_advertised_hosts(
    op_manager: &OpManager,
    instance_id: &ContractInstanceId,
    max_hosts: usize,
    is_excluded: impl Fn(std::net::SocketAddr) -> bool,
) -> Vec<(PeerKeyLocation, std::net::SocketAddr)> {
    crate::config::GlobalTestMetrics::record_terminal_consult_attempt();
    crate::node::network_status::record_terminal_consult_attempt();

    // Resolve advertised neighbor pub keys to currently-connected peers.
    let advertised: Vec<PeerKeyLocation> = op_manager
        .neighbor_hosting
        .neighbors_with_contract_id(instance_id)
        .into_iter()
        .filter_map(|pub_key| {
            op_manager
                .ring
                .connection_manager
                .get_ring_peer_by_pub_key(&pub_key)
        })
        .collect();

    let hosts = rank_advertised_hosts(
        Location::from(instance_id),
        advertised,
        max_hosts,
        is_excluded,
    );

    if !hosts.is_empty() {
        crate::config::GlobalTestMetrics::record_terminal_consult_hit();
        crate::node::network_status::record_terminal_consult_hit();
        tracing::debug!(
            %instance_id,
            advertised_hosts = hosts.len(),
            "TERMINAL_CONSULT: found advertised host(s) off the routing path"
        );
    }

    hosts
}

/// Pure ranking core of [`consult_advertised_hosts`], split out for unit
/// testing. Filters `advertised` to peers with a routable address and a
/// location that `is_excluded` does not reject, orders them closest-to-key
/// first (deterministic address tie-break), and returns at most `max_hosts`.
fn rank_advertised_hosts(
    target: Location,
    advertised: Vec<PeerKeyLocation>,
    max_hosts: usize,
    is_excluded: impl Fn(std::net::SocketAddr) -> bool,
) -> Vec<(PeerKeyLocation, std::net::SocketAddr)> {
    let mut candidates: Vec<(PeerKeyLocation, std::net::SocketAddr, Location)> = advertised
        .into_iter()
        .filter_map(|peer| {
            // Need a routable address AND a location to rank by; an
            // addressless advertised host cannot be a wire target.
            let addr = peer.socket_addr()?;
            let loc = peer.location()?;
            if is_excluded(addr) {
                return None;
            }
            Some((peer, addr, loc))
        })
        .collect();

    // Deterministic ordering: closest to the key first, tie-break on addr so
    // the pick is stable across runs (DashMap iteration is not).
    candidates.sort_by(|(_, a_addr, a_loc), (_, b_addr, b_loc)| {
        a_loc
            .distance(target)
            .partial_cmp(&b_loc.distance(target))
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| a_addr.cmp(b_addr))
    });
    candidates.truncate(max_hosts);

    candidates
        .into_iter()
        .map(|(peer, addr, _loc)| (peer, addr))
        .collect()
}

/// Record the terminal outcome of a consult that ran at a terminus:
/// `resolved_found = true` when a consult forward closed the dead-end
/// (Found/Subscribed), `false` when the request still ended NotFound.
/// Mirrors to both the production `network_status` scalars and the
/// simulation-visible `GlobalTestMetrics`.
pub(crate) fn record_terminal_consult_outcome(resolved_found: bool) {
    if resolved_found {
        crate::config::GlobalTestMetrics::record_terminal_consult_resolved_found();
        crate::node::network_status::record_terminal_consult_resolved_found();
    } else {
        crate::config::GlobalTestMetrics::record_terminal_consult_still_not_found();
        crate::node::network_status::record_terminal_consult_still_not_found();
    }
}

/// Replay a subscriber-primary eviction's subscription teardown against the
/// state that lives outside `HostingManager` (#4642 invariant 3, PR #4734 Fix
/// 1; delegates #4669).
///
/// The ONE call every eviction consumer makes for each
/// `evicted_in_use_teardown` entry (the hosting sweep, GET's
/// `cache_contract_locally`, PUT's host-formation helper), so the side effects
/// cannot drift apart between them:
///
/// 1. `InterestManager::remove_evicted_in_use` for the downstream peers and
///    WebSocket clients the teardown removed.
/// 2. For delegate subscriptions, release THIS node's delegate interest holds
///    on the contract. Each release decrements the `InterestManager` refcount
///    and the hosting-side delegate count together, so afterwards
///    `contract_in_use` is false and reclamation can proceed, exactly as for a
///    client. Without it a delegate-subscribed contract would be shed from the
///    cache yet stay in use forever: never reclaimed, and re-subscribed by the
///    renewal loop, i.e. pinned, which invariant 3 forbids.
///
/// Run it BEFORE `unregister_local_hosting`, so that call observes the zeroed
/// counts and reports full interest loss.
pub(crate) fn sync_interest_for_evicted_in_use(
    op_manager: &OpManager,
    teardown: &crate::ring::EvictedInUseTeardown,
) {
    op_manager.interest_manager.remove_evicted_in_use(
        &teardown.key,
        &teardown.downstream_peers,
        teardown.client_interest_count,
    );
    if teardown.delegate_subscription_count > 0 {
        crate::wasm_runtime::delegate_interest::release_contract_for_node(
            teardown.key.id(),
            op_manager.node_identity,
        );
    }
}

/// Reclaim the on-disk storage of a contract that was evicted from the
/// hosting cache. Skips contracts that are still in use — an active client
/// subscription or a downstream peer subscriber means something still
/// depends on us hosting it, so its state/code must NOT be deleted. See
/// `HostingManager::contract_in_use` for why an active upstream network
/// subscription alone is NOT included in the gate.
///
/// `expected_generation` is the state-write generation captured atomically
/// with the eviction decision (see `HostingCache::record_access` /
/// `sweep_expired`). It is carried through `EvictContract` so the
/// deletion-time guard in `RuntimePool::remove_contract` can detect a
/// state write (PUT/UPDATE) that re-hosted the contract between eviction
/// and this handler running — that case must skip disk reclamation
/// because the freshly written state would otherwise be deleted.
///
/// Fire-and-forget: emits an `EvictContract` event to the contract handler,
/// which routes it through the fair queue (serialized per-contract with other
/// ops on the same key) and reclaims disk in `handle_contract_event`.
pub(crate) fn reclaim_evicted_contract(
    op_manager: &OpManager,
    key: ContractKey,
    expected_generation: u64,
) {
    if op_manager.ring.contract_in_use(&key) {
        tracing::debug!(
            contract = %key,
            "Skipping disk reclamation for evicted contract — still in use \
             (client subscription or downstream subscriber); queued for retry"
        );
        // Queue for retry by the periodic sweep: the hosting-cache entry is
        // already gone (we are processing its `evicted` tuple), so when the
        // subscriber later expires nothing else would emit another
        // EvictContract for this key — without this, the disk state/code
        // would leak permanently. Mirrors the symmetric in-use skip in
        // RuntimePool::remove_contract.
        op_manager
            .ring
            .pending_reclamation_add(key, expected_generation);
        return;
    }
    // Retract the co-host advertisement NOW, at the eviction decision — the node
    // has stopped hosting `key`, so under invariant 1 it must stop advertising it,
    // whether or not the bytes come off disk. Deferring this to the confirmed-delete
    // path in `RuntimePool::remove_contract` was #5059: that path's third guard
    // ("written since eviction") guards deleting BYTES, and a contract that keeps
    // receiving updates BECAUSE it is still advertised keeps tripping it, so the
    // retraction never ran and the fan-out never stopped. The two guards that
    // genuinely mean "still a host" — re-hosted, or back in use — are re-checked
    // inside the helper, so a contract kept alive by that race stays advertised.
    // This covers every eviction funnel (GET/PUT insert eviction, the periodic byte
    // and cost sweeps, and — once built — evict-to-admit); the reclamation-side
    // `announce_contract_unhosted` remains as an idempotent backstop.
    // (Interest-
    // gated COLLAPSE does not stop hosting on current `main`: `send_unsubscribe_
    // upstream` drops only the lease, leaving a still-fresh cached copy that must
    // keep advertising; when the reconcile-core flip makes demand-loss stop
    // hosting, that collapse-then-evict flows through this very funnel too.)
    retract_advertisement_for_evicted_contract(op_manager, &key);

    // The node stopped hosting `key`: forget which payloads it had absorbed.
    // If the contract is hosted again it may be from a different state, and
    // the node must then accept payloads it saw before. Clearing only loses
    // skips, so doing it here, before the bytes are (or are not) deleted, is
    // safe. See `crate::ring::applied_payloads`.
    op_manager.ring.applied_payloads.reset(&key);
    op_manager.broadcast_dedup_cache.remove_contract(&key);
    if !op_manager.ring.may_merge_relayed_update(&key) {
        op_manager
            .ring
            .outstanding_resync_requests
            .remove_contract(*key.id());
    }

    // Disk reclamation after hosting-cache eviction is what makes the hosting
    // budget a real disk bound, so it is NOT background-tier: `Background`
    // yields to `NetworkRelay`, the tier remote peers feed, and gets only its
    // anti-starvation floor share while that tier stays busy — a peer could
    // hold reclamation back for as long as it kept sending. At relay precedence
    // it still yields the contract loop to client work (#4534) and takes its
    // turn among the relayed writes that caused the eviction.
    let queued = op_manager.notify_contract_handler_fire_and_forget_prioritized(
        crate::contract::ContractHandlerEvent::EvictContract {
            key,
            expected_generation,
        },
        crate::contract::Priority::NetworkRelay,
    );
    if !queued {
        // The control lane is full (#3333), or the node is shutting down. The
        // hosting-cache entry is already gone, so only the periodic sweep's
        // retry can still reclaim the disk.
        op_manager
            .ring
            .pending_reclamation_add(key, expected_generation);
    }
}

// `complete_piggyback_subscription` and `auto_subscribe_on_get_response` were
// REMOVED in piece E of the demand-driven hosting redesign
// (docs/design/demand-driven-hosting.md §9, hosting-invariants anti-patterns
// table). Their only caller was the GET-auto-subscribe block in
// `get/op_ctx_task.rs`, which auto-installed a durable subscription on every
// successful GET (subscribe=false) — the "GET-auto-subscribe" anti-pattern that
// manufactures demand no client requested. A GET now hosts on the return path
// only under piece A's demand gauge (evictable, non-durable); a client that
// wants ongoing freshness sets `subscribe=true`, which routes through the
// explicit subscribe path (`maybe_subscribe_child` -> `run_client_subscribe`).
// do NOT re-add an auto-subscribe-on-GET helper — see hosting-invariants
// (invariants 1 & 2).

/// Broadcast ChangeInterests message to all connected peers.
///
/// Called when local interest in contracts changes (gained or lost).
pub(crate) async fn broadcast_change_interests(
    op_manager: &OpManager,
    added: Vec<ContractKey>,
    removed: Vec<ContractKey>,
) {
    use crate::ring::interest::contract_hash;

    if added.is_empty() && removed.is_empty() {
        return;
    }

    let added_hashes: Vec<u32> = added.iter().map(contract_hash).collect();
    let removed_hashes: Vec<u32> = removed.iter().map(contract_hash).collect();

    tracing::debug!(
        added_count = added_hashes.len(),
        removed_count = removed_hashes.len(),
        "Broadcasting ChangeInterests to neighbors"
    );

    // Non-blocking emit: interest changes are best-effort gossip;
    // a missed one will be re-broadcast on the next change or
    // converged via the periodic InterestSync exchange (#4145).
    if let Err(err) =
        op_manager.try_notify_node_event(crate::message::NodeEvent::BroadcastChangeInterests {
            added: added_hashes,
            removed: removed_hashes,
        })
    {
        // Best-effort by design — log at debug to keep the caller
        // layer in step with the helper-internal downgrade (#4238).
        tracing::debug!(
            error = %err,
            "Failed to broadcast ChangeInterests (best-effort)"
        );
    }
}

/// Initiates a subscription after a PUT or GET, routing through the
/// subscribe driver as a fire-and-forget background task.
///
/// `blocking` is accepted for API stability (callers may inspect it for
/// telemetry) but has no behavioral effect here: PUT/GET drivers that
/// want to wait for completion `await` `subscribe::run_client_subscribe`
/// inline (see `maybe_subscribe_child` in `put/op_ctx_task.rs` and
/// `get/op_ctx_task.rs`).
pub(super) fn start_subscription_request(
    op_manager: &OpManager,
    parent_tx: Transaction,
    key: ContractKey,
    blocking: bool,
) -> Transaction {
    let child_tx = Transaction::new_child_of::<subscribe::SubscribeMsg>(&parent_tx);

    tracing::debug!(
        %parent_tx,
        %child_tx,
        %key,
        blocking,
        "spawning child subscription operation (driver)"
    );

    // `run_client_subscribe` requires `Arc<OpManager>`. Callers on
    // legacy `process_message` paths only have `&OpManager`, so we
    // wrap a single clone here. PUT/GET task drivers that already
    // hold `&Arc<OpManager>` route through their own
    // `maybe_subscribe_child` helper (see
    // `put/op_ctx_task.rs::maybe_subscribe_child` and the GET
    // counterpart) and don't pay this cost.
    let op_manager_arc = std::sync::Arc::new(op_manager.clone());
    let instance_id = *key.id();
    GlobalExecutor::spawn(async move {
        subscribe::run_client_subscribe(op_manager_arc, instance_id, child_tx).await;
    });

    child_tx
}

pub(crate) async fn has_contract(
    op_manager: &OpManager,
    instance_id: ContractInstanceId,
) -> Result<Option<ContractKey>, OpError> {
    match op_manager
        .notify_contract_handler(crate::contract::ContractHandlerEvent::GetQuery {
            instance_id,
            return_contract_code: false,
        })
        .await?
    {
        crate::contract::ContractHandlerEvent::GetResponse {
            key,
            response: Ok(crate::contract::StoreResponse { state: Some(_), .. }),
        } => Ok(key),
        crate::contract::ContractHandlerEvent::DelegateRequest { .. }
        | crate::contract::ContractHandlerEvent::DelegateResponse(_)
        | crate::contract::ContractHandlerEvent::ExportUserSecrets { .. }
        | crate::contract::ContractHandlerEvent::ExportUserSecretsResponse(_)
        | crate::contract::ContractHandlerEvent::ImportSecrets { .. }
        | crate::contract::ContractHandlerEvent::ImportSecretsResponse(_)
        | crate::contract::ContractHandlerEvent::PutQuery { .. }
        | crate::contract::ContractHandlerEvent::PutResponse { .. }
        | crate::contract::ContractHandlerEvent::GetQuery { .. }
        | crate::contract::ContractHandlerEvent::GetResponse { .. }
        | crate::contract::ContractHandlerEvent::UpdateQuery { .. }
        | crate::contract::ContractHandlerEvent::UpdateResponse { .. }
        | crate::contract::ContractHandlerEvent::UpdateNoChange { .. }
        | crate::contract::ContractHandlerEvent::RegisterSubscriberListener { .. }
        | crate::contract::ContractHandlerEvent::RegisterSubscriberListenerResponse { .. }
        | crate::contract::ContractHandlerEvent::UnregisterSubscriberListener { .. }
        | crate::contract::ContractHandlerEvent::UnregisterSubscriberListenerResponse { .. }
        | crate::contract::ContractHandlerEvent::QuerySubscriptions { .. }
        | crate::contract::ContractHandlerEvent::QuerySubscriptionsResponse
        | crate::contract::ContractHandlerEvent::GetSummaryQuery { .. }
        | crate::contract::ContractHandlerEvent::GetSummaryResponse { .. }
        | crate::contract::ContractHandlerEvent::GetDeltaQuery { .. }
        | crate::contract::ContractHandlerEvent::GetDeltaResponse { .. }
        | crate::contract::ContractHandlerEvent::GetStateAndSummaryQuery { .. }
        | crate::contract::ContractHandlerEvent::GetStateAndSummaryResponse { .. }
        | crate::contract::ContractHandlerEvent::ClientDisconnect { .. }
        | crate::contract::ContractHandlerEvent::EvictContract { .. }
        | crate::contract::ContractHandlerEvent::FetchCodeByHash { .. }
        | crate::contract::ContractHandlerEvent::FetchCodeByHashResponse { .. } => Ok(None),
    }
}

/// Determines if streaming transport should be used for a payload of the given size.
///
/// Returns `true` if the payload size exceeds the streaming threshold (default: 64KB).
///
/// # Arguments
/// * `streaming_threshold` - Size threshold above which streaming is used (exclusive)
/// * `payload_size` - Size of the payload in bytes
///
/// # Note
/// The threshold comparison is exclusive (`>`), meaning payloads exactly at the
/// threshold will NOT use streaming. This is intentional: the threshold represents
/// "the maximum size for non-streaming transfers", so payloads must exceed it.
pub(crate) fn should_use_streaming(streaming_threshold: usize, payload_size: usize) -> bool {
    payload_size > streaming_threshold
}

/// Conservative effective throughput floor for streaming transfers (bytes/sec).
///
/// Used to scale the per-attempt timeout for streaming PUTs. Set to 20 KiB/s
/// so that even a slow link (or congested gateway) has time to drain a large
/// payload before the retry loop fires. Real-world end-to-end throughput
/// observed for the freenet.org website upload (2.4 MB in ~62 s) is ~40 KiB/s,
/// so 20 KiB/s gives ~2x safety margin.
const STREAMING_THROUGHPUT_FLOOR_BPS: usize = 20 * 1024;

/// Minimum drain budget added to streaming timeouts on top of `OPERATION_TTL`.
///
/// Without this floor, payloads just above `streaming_threshold` (where
/// `payload_size / STREAMING_THROUGHPUT_FLOOR_BPS` rounds down to 0) would
/// fall back to the unscaled `OPERATION_TTL` even though `process_message`
/// chose to stream them. That's exactly the #4001 bug — so guarantee at
/// least an extra 30 s of headroom for *every* streaming-eligible payload.
/// 30 s covers stream handshake + first chunk RTT + brief congestion.
const STREAMING_MIN_DRAIN_SECS: u64 = 30;

/// Hard ceiling on the per-attempt timeout for streaming PUTs.
///
/// Even at the throughput floor, a 25 MB payload would only need ~21 minutes,
/// but capping at 10 minutes prevents pathological cases (a wedged remote that
/// never errors) from holding the driver hostage indefinitely. The retry loop
/// can still recover by advancing to a different peer when this fires.
pub(crate) const STREAMING_ATTEMPT_TIMEOUT_CAP: std::time::Duration =
    std::time::Duration::from_secs(600);

/// Compute the per-attempt timeout for an operation whose payload may use
/// streaming transport.
///
/// For non-streaming payloads (size <= `streaming_threshold`), returns
/// [`crate::config::OPERATION_TTL`] (60 s) — there is no per-fragment progress
/// to wait on, so the standard timeout applies.
///
/// For streaming payloads, returns `OPERATION_TTL` (handshake / k-closest /
/// downstream relays) plus `max(STREAMING_MIN_DRAIN_SECS, payload_size /
/// STREAMING_THROUGHPUT_FLOOR_BPS)` seconds to give the streaming layer time
/// to drain the bytes, capped at [`STREAMING_ATTEMPT_TIMEOUT_CAP`] (10 min).
/// The `STREAMING_MIN_DRAIN_SECS` floor ensures payloads just above the
/// threshold still escape the unscaled `OPERATION_TTL` (integer truncation
/// would otherwise reduce the drain term to zero — re-introducing the
/// #4001 bug for payloads of size `(threshold, threshold + floor_bps)`).
///
/// This is a heuristic: it relocates the cliff at which `drive_retry_loop`
/// fires retries while the original streaming op is still in flight, but does
/// not eliminate it. Issue #4001 has a follow-up design to replace this with
/// a true stream-inactivity timeout that observes per-fragment progress.
pub(crate) fn streaming_aware_attempt_timeout(
    streaming_threshold: usize,
    payload_size: usize,
) -> std::time::Duration {
    if !should_use_streaming(streaming_threshold, payload_size) {
        return crate::config::OPERATION_TTL;
    }
    let drain_secs =
        ((payload_size / STREAMING_THROUGHPUT_FLOOR_BPS) as u64).max(STREAMING_MIN_DRAIN_SECS);
    let total = crate::config::OPERATION_TTL + std::time::Duration::from_secs(drain_secs);
    total.min(STREAMING_ATTEMPT_TIMEOUT_CAP)
}

/// Records a routing event observed by a relay/forwarding hop.
///
/// Without this hook only the operation's originator would feed events into
/// the router, and on a relay-heavy node the failure-probability model would
/// stay untrained and the per-peer dashboard panels empty even when MB of
/// traffic flowed through each connection.
///
/// Call this at the relay-side SUCCESS sites of each operation, when the
/// downstream peer the relay chose delivered. Non-success outcomes (timeouts,
/// send failures, `NotFound`) go through
/// [`route_attempt::RouteAttemptRecorder`], which owns the labelling rules for
/// them, including when a downstream `NotFound` becomes a `Failure`. (Earlier
/// revisions of this comment said timeouts were "already covered by
/// `report_timeout_failure` in `node/op_state_manager.rs` via
/// `failure_routing_info`". Both were deleted by the task-per-tx migration,
/// #4053/#4065/#4076/#4087, and nothing replaced them until #5657.)
///
/// # Outcome attribution
///
/// A downstream `NotFound` is a `RouteOutcome::Failure` for routing purposes
/// only when the same search then proves the contract exists (a later Found):
/// the model asks "will routing via this peer deliver this contract?", and
/// only then do we know it would have been deliverable. A `NotFound` from a
/// search that never proves existence is ambiguous (the contract may not
/// exist, or not yet) and is handled by
/// [`route_attempt::ambiguous_not_found_policy`], which does not train it.
/// Neither is ever a peer-health signal, which is why relay events (like every
/// recorder event) feed the router only.
///
/// `LocalCompletion` and unexpected-reply variants are NOT recorded: whether
/// they indicate a local bug or peer misbehaviour is unknown, and the invariant
/// is one event per unambiguously attributable observation.
///
/// # UPDATE exclusion
///
/// **UPDATE is intentionally not covered by this helper at relay sites.**
/// UPDATE relays use `send_fire_and_forget` for downstream forwarding
/// (`drive_relay_request_update`, `drive_relay_broadcast_to`, and the
/// streaming variants), so the relay never observes whether the downstream
/// peer succeeded or failed. Recording only the local send-error path
/// would bias the per-peer UPDATE failure rate to 100% by construction.
/// The UPDATE originator is fire-and-forget as well, so UPDATE feeds the
/// router nothing, on either side.
pub(crate) fn record_relay_route_event(
    op_manager: &OpManager,
    next_hop: PeerKeyLocation,
    contract_location: Location,
    outcome: crate::router::RouteOutcome,
    op_type: crate::node::network_status::OpType,
) {
    count_relay_route_event(op_type);
    // Feed only the routing model, NOT peer_health or topology_manager. See
    // `Ring::record_route_event_router_only` for why. Tagged `Relay` for the
    // routing dataset (#5648).
    op_manager.ring.record_route_event_router_only(
        crate::router::RouteEvent {
            peer: next_hop,
            contract_location,
            outcome,
            op_type: Some(op_type),
        },
        crate::router::dataset::RouteSource::Relay,
    );
}

/// Label `next_hop` a failure for answering with a reply that names another
/// contract than the one requested, as a relay that forwarded the request.
/// Router-only, like [`record_relay_route_event`], and counted under
/// `AttemptFailure::WrongReply` for `op_type`.
pub(crate) fn record_relay_wrong_reply(
    op_manager: &OpManager,
    next_hop: PeerKeyLocation,
    contract_location: Location,
    op_type: crate::node::network_status::OpType,
) {
    count_relay_route_event(op_type);
    op_manager.ring.record_route_failure(
        crate::router::RouteEvent {
            peer: next_hop,
            contract_location,
            outcome: crate::router::RouteOutcome::Failure,
            op_type: Some(op_type),
        },
        route_attempt::AttemptFailure::WrongReply,
        crate::router::dataset::RouteSource::Relay,
    );
}

/// Advance the per-op-type `RELAY_*_ROUTE_EVENT_COUNT` test hook. A no-op in
/// production builds. Shared by [`record_relay_route_event`] and the relay-side
/// [`route_attempt::RouteAttemptRecorder`], so relay successes and relay
/// failures both count.
#[cfg_attr(not(any(test, feature = "testing")), allow(unused_variables))]
pub(crate) fn count_relay_route_event(op_type: crate::node::network_status::OpType) {
    #[cfg(any(test, feature = "testing"))]
    {
        use std::sync::atomic::Ordering;
        let counter = match op_type {
            crate::node::network_status::OpType::Get => &RELAY_GET_ROUTE_EVENT_COUNT,
            crate::node::network_status::OpType::Put => &RELAY_PUT_ROUTE_EVENT_COUNT,
            crate::node::network_status::OpType::Update => &RELAY_UPDATE_ROUTE_EVENT_COUNT,
            crate::node::network_status::OpType::Subscribe => &RELAY_SUBSCRIBE_ROUTE_EVENT_COUNT,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }
}

/// Test hook: counter incremented every time `record_relay_route_event`
/// fires for a relay-forwarded GET. Used by simulation tests to verify
/// the per-op-type relay hooks are reached. See `dev_tool` re-export.
#[cfg(any(test, feature = "testing"))]
pub static RELAY_GET_ROUTE_EVENT_COUNT: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

#[cfg(any(test, feature = "testing"))]
pub static RELAY_PUT_ROUTE_EVENT_COUNT: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

#[cfg(any(test, feature = "testing"))]
pub static RELAY_UPDATE_ROUTE_EVENT_COUNT: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

#[cfg(any(test, feature = "testing"))]
pub static RELAY_SUBSCRIBE_ROUTE_EVENT_COUNT: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

#[cfg(test)]
mod ordering_invariant_tests {
    //! Tests documenting critical ordering invariants in the operations module.
    //!
    //! These tests don't reproduce actual race conditions (which would require
    //! non-deterministic timing), but document the design decisions and invariants
    //! that prevent them.
    //!
    //! # Push-Before-Send Invariant
    //!
    //! The `handle_op_result` function (lines 178-182) maintains a critical invariant:
    //!
    //! ```text
    //! op_manager.push(id, updated_state).await?;  // FIRST
    //! network_bridge.send(target, msg).await?;    // SECOND
    //! ```
    //!
    //! ## Why This Ordering Matters
    //!
    //! If the order were reversed:
    //! 1. Message is sent to peer
    //! 2. Peer processes and responds FAST
    //! 3. Response arrives at origin
    //! 4. `load_or_init` tries to find operation in storage
    //! 5. **RACE**: `push` hasn't happened yet → operation not found → error
    //!
    //! ## The Invariant
    //!
    //! By pushing state BEFORE sending, we guarantee that when a response
    //! arrives (no matter how fast), the operation state is already in storage.
    //!
    //! ## Why We Can't Easily Test This
    //!
    //! Testing the race would require:
    //! 1. Intercepting between `push` and `send` calls
    //! 2. Simulating an instant response arrival
    //! 3. Verifying `load_or_init` finds the state
    //!
    //! This would require modifying production code to accept test hooks,
    //! which adds complexity for minimal benefit since the invariant is
    //! clear and the code correctly implements it.
    //!
    //! Instead, we document the invariant here and verify the building blocks work.

    use super::test_utils::MockNetworkBridge;
    use crate::message::{NetMessage, NetMessageV1, Transaction};
    use crate::node::NetworkBridge;
    use crate::operations::connect::ConnectMsg;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    /// Verify that MockNetworkBridge correctly records send ordering.
    ///
    /// This is a building block for any future ordering tests.
    #[tokio::test]
    async fn mock_network_bridge_records_send_ordering() {
        let bridge = MockNetworkBridge::new();
        let addr1 = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 5000);
        let addr2 = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 5001);

        let tx1 = Transaction::new::<ConnectMsg>();
        let tx2 = Transaction::new::<ConnectMsg>();

        // Send in specific order
        bridge
            .send(addr1, NetMessage::V1(NetMessageV1::Aborted(tx1)))
            .await
            .unwrap();
        bridge
            .send(addr2, NetMessage::V1(NetMessageV1::Aborted(tx2)))
            .await
            .unwrap();

        // Verify ordering is preserved in recording
        let sent = bridge.sent_messages();
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[0].0, addr1, "First send should be to addr1");
        assert_eq!(sent[1].0, addr2, "Second send should be to addr2");
    }

    /// Document that push-before-send is intentional via code comment verification.
    ///
    /// This test serves as a tripwire: if someone removes the comment explaining
    /// the invariant, this test name will remind them of its importance.
    #[test]
    fn push_before_send_invariant_is_documented() {
        // The invariant is documented at operations.rs lines 178-182:
        //
        // ```rust
        // // IMPORTANT: Push state BEFORE sending message to avoid race condition.
        // // If we send first, a fast response might arrive before the state is saved,
        // // causing load_or_init to fail to find the operation.
        // op_manager.push(id, updated_state).await?;
        // network_bridge.send(target, msg).await?;
        // ```
        //
        // This test documents that the invariant exists and is intentional.
        // If refactoring this code, maintain the push-before-send ordering!
    }
}

#[cfg(test)]
mod streaming_tests {
    use super::{
        STREAMING_ATTEMPT_TIMEOUT_CAP, should_use_streaming, streaming_aware_attempt_timeout,
    };
    use crate::config::OPERATION_TTL;
    use std::time::Duration;

    const DEFAULT_THRESHOLD: usize = 64 * 1024; // 64KB

    #[test]
    fn test_streaming_respects_threshold() {
        assert!(!should_use_streaming(DEFAULT_THRESHOLD, 0));
        assert!(!should_use_streaming(DEFAULT_THRESHOLD, 1000));
        assert!(!should_use_streaming(DEFAULT_THRESHOLD, DEFAULT_THRESHOLD)); // exactly at threshold
        assert!(should_use_streaming(
            DEFAULT_THRESHOLD,
            DEFAULT_THRESHOLD + 1
        )); // just above
        assert!(should_use_streaming(DEFAULT_THRESHOLD, 1024 * 1024)); // 1MB
    }

    #[test]
    fn test_streaming_custom_threshold() {
        let custom_threshold = 128 * 1024; // 128KB
        assert!(!should_use_streaming(custom_threshold, 64 * 1024));
        assert!(!should_use_streaming(custom_threshold, custom_threshold));
        assert!(should_use_streaming(custom_threshold, custom_threshold + 1));
    }

    #[test]
    fn test_streaming_zero_threshold() {
        // With threshold of 0, any non-zero payload uses streaming
        assert!(!should_use_streaming(0, 0));
        assert!(should_use_streaming(0, 1));
        assert!(should_use_streaming(0, 100));
    }

    /// Non-streaming payloads (at or below the threshold) get the standard
    /// `OPERATION_TTL`. Crossing the threshold is what triggers scaling.
    #[test]
    fn non_streaming_payload_uses_operation_ttl() {
        assert_eq!(
            streaming_aware_attempt_timeout(DEFAULT_THRESHOLD, 0),
            OPERATION_TTL
        );
        assert_eq!(
            streaming_aware_attempt_timeout(DEFAULT_THRESHOLD, 1024),
            OPERATION_TTL
        );
        assert_eq!(
            streaming_aware_attempt_timeout(DEFAULT_THRESHOLD, DEFAULT_THRESHOLD),
            OPERATION_TTL
        );
    }

    /// Regression test for #4001: a 2.4 MB payload (the freenet.org website
    /// case) MUST get a per-attempt timeout that exceeds the observed
    /// end-to-end completion time of ~62 s. With the old hard-coded 60 s
    /// `OPERATION_TTL`, the retry loop fired three retries while the
    /// original streaming PUT was still in flight, causing version-conflict
    /// failures on every push to `freenet/web`.
    #[test]
    fn website_payload_attempt_timeout_exceeds_observed_completion() {
        let website_payload_size = 2_460_242; // bytes, from freenet/web 2026-05-01 logs
        let timeout = streaming_aware_attempt_timeout(DEFAULT_THRESHOLD, website_payload_size);
        let observed_completion = Duration::from_secs(63); // log: elapsed_ms=62335

        assert!(
            timeout > observed_completion,
            "streaming-aware timeout ({timeout:?}) must exceed observed \
             completion time ({observed_completion:?}) so the retry loop \
             does not fire while the original streaming PUT is still in \
             flight (issue #4001)"
        );
        assert!(
            timeout > OPERATION_TTL,
            "streaming-aware timeout ({timeout:?}) must exceed OPERATION_TTL \
             ({OPERATION_TTL:?}); otherwise the fix is a no-op for the bug \
             reported in #4001"
        );
    }

    /// Streaming timeouts grow with payload size — a 10 MB payload gets a
    /// strictly larger timeout than a 1 MB payload, so the cliff scales.
    #[test]
    fn streaming_timeout_scales_with_payload_size() {
        let small_streaming = streaming_aware_attempt_timeout(DEFAULT_THRESHOLD, 1_000_000);
        let medium_streaming = streaming_aware_attempt_timeout(DEFAULT_THRESHOLD, 10_000_000);

        assert!(
            small_streaming < medium_streaming,
            "1 MB timeout ({small_streaming:?}) must be smaller than \
             10 MB timeout ({medium_streaming:?})"
        );
        assert!(small_streaming > OPERATION_TTL);
        assert!(medium_streaming > OPERATION_TTL);
    }

    /// Pathological payloads cannot push the per-attempt timeout above the
    /// hard ceiling. Without this, a wedged remote could hold the driver
    /// hostage indefinitely.
    #[test]
    fn streaming_timeout_capped_at_ceiling() {
        // 1 GB — far beyond the per-attempt ceiling at 20 KB/s floor.
        let huge = streaming_aware_attempt_timeout(DEFAULT_THRESHOLD, 1024 * 1024 * 1024);
        assert_eq!(
            huge, STREAMING_ATTEMPT_TIMEOUT_CAP,
            "huge payloads must clamp to the cap"
        );
    }

    /// Boundary: the threshold itself is non-streaming, but `threshold + 1`
    /// crosses into streaming territory. The timeout MUST jump *strictly*
    /// above `OPERATION_TTL` at the crossing — otherwise streaming PUTs
    /// just over the threshold inherit the unscaled 60 s timeout that this
    /// fix is trying to escape.
    ///
    /// Without [`super::STREAMING_MIN_DRAIN_SECS`], integer division
    /// would truncate `1 / 20 KiB` to 0 s of drain budget for any payload
    /// of size `(threshold, threshold + STREAMING_THROUGHPUT_FLOOR_BPS)`,
    /// silently re-introducing the #4001 bug. Pin both ends of that gap.
    #[test]
    fn streaming_timeout_jumps_above_threshold_boundary() {
        let at_threshold = streaming_aware_attempt_timeout(DEFAULT_THRESHOLD, DEFAULT_THRESHOLD);
        let just_above = streaming_aware_attempt_timeout(DEFAULT_THRESHOLD, DEFAULT_THRESHOLD + 1);
        // 19 KiB above threshold — would be `0 s drain` under naive
        // truncation, but the floor saves us.
        let in_truncation_gap =
            streaming_aware_attempt_timeout(DEFAULT_THRESHOLD, DEFAULT_THRESHOLD + 19 * 1024);
        assert_eq!(at_threshold, OPERATION_TTL);
        assert!(
            just_above > OPERATION_TTL,
            "just-above-threshold timeout {just_above:?} must STRICTLY \
             exceed OPERATION_TTL ({OPERATION_TTL:?}); a fix that lets \
             this equal OPERATION_TTL is a no-op for the size range \
             (threshold, threshold + 20 KiB) — exactly the truncation \
             gap STREAMING_MIN_DRAIN_SECS exists to close (#4001 \
             skeptical review)"
        );
        assert!(
            in_truncation_gap > OPERATION_TTL,
            "payload in the truncation gap (threshold + 19 KiB) must \
             exceed OPERATION_TTL — STREAMING_MIN_DRAIN_SECS guarantees it"
        );
    }

    /// The minimum-drain floor applies to every streaming-eligible payload.
    /// Pin the exact value so a future tightening of the floor can't
    /// silently reintroduce the truncation gap.
    #[test]
    fn streaming_timeout_min_drain_floor() {
        let just_above = streaming_aware_attempt_timeout(DEFAULT_THRESHOLD, DEFAULT_THRESHOLD + 1);
        assert_eq!(
            just_above,
            OPERATION_TTL + Duration::from_secs(super::STREAMING_MIN_DRAIN_SECS),
            "streaming-eligible payloads must get at least \
             OPERATION_TTL + STREAMING_MIN_DRAIN_SECS"
        );
    }

    /// Pin the exact payload size where the timeout stops scaling and
    /// clamps to the 10-min ceiling. With a 60 s base + 20 KiB/s floor +
    /// 600 s cap, scaling stops at exactly `(600 - 60) * 20 KiB`.
    #[test]
    fn streaming_timeout_cap_boundary() {
        const FLOOR_BPS: usize = 20 * 1024;
        let scaling_max_bytes =
            (STREAMING_ATTEMPT_TIMEOUT_CAP - OPERATION_TTL).as_secs() as usize * FLOOR_BPS;
        let just_below_cap = streaming_aware_attempt_timeout(DEFAULT_THRESHOLD, scaling_max_bytes);
        let at_cap = streaming_aware_attempt_timeout(DEFAULT_THRESHOLD, scaling_max_bytes + 1);
        assert_eq!(just_below_cap, STREAMING_ATTEMPT_TIMEOUT_CAP);
        assert_eq!(at_cap, STREAMING_ATTEMPT_TIMEOUT_CAP);
    }
}

#[cfg(test)]
mod sub_op_subscribe_pin_tests {
    //! Pin tests that prove `start_subscription_request` spawns
    //! `subscribe::run_client_subscribe` and does not register with a
    //! sub-operation tracker.

    fn extract_start_subscription_request_body() -> &'static str {
        let src = include_str!("operations.rs");
        // Compose runtime-needle to avoid self-trigger (the test file
        // itself contains the literal "fn start_subscription_request").
        let head = ["fn ", "start_subscription_request("].concat();
        let start = src
            .find(&head)
            .expect("`fn start_subscription_request(` must exist in operations.rs");
        // Walk forward from the function signature to the first `{`,
        // then track brace depth until we find the matching close.
        // This is robust against renaming/moving the next function.
        let body_open = src[start..]
            .find('{')
            .map(|off| start + off)
            .expect("expected `{` after function signature");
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
        assert!(
            end > body_open,
            "failed to find matching `}}` for start_subscription_request"
        );
        &src[start..end]
    }

    #[test]
    fn start_subscription_request_uses_run_client_subscribe() {
        let body = extract_start_subscription_request_body();
        assert!(
            !body.contains("subscribe::request_subscribe"),
            "`start_subscription_request` must route through \
             `subscribe::run_client_subscribe`, not `request_subscribe`."
        );
    }

    #[test]
    fn start_subscription_request_does_not_register_with_sub_op_tracker() {
        let body = extract_start_subscription_request_body();
        assert!(
            !body.contains("expect_and_register_sub_operation"),
            "`start_subscription_request` must NOT register with a \
             sub-operation tracker."
        );
        assert!(
            !body.contains("sub_operation_failed"),
            "`start_subscription_request` must NOT propagate failures \
             via `sub_operation_failed` — the subscribe driver \
             publishes its own `HostResult::Err`."
        );
    }

    #[test]
    fn start_subscription_request_spawns_driver_driver() {
        let body = extract_start_subscription_request_body();
        assert!(
            body.contains("subscribe::run_client_subscribe"),
            "`start_subscription_request` must spawn the driver \
             subscribe driver `subscribe::run_client_subscribe` — \
             matches the `maybe_subscribe_child` pattern in \
             `put/op_ctx_task.rs` and `get/op_ctx_task.rs`."
        );
    }
}

/// Behaviour of `retract_advertisement_for_evicted_contract` against a real
/// `OpManager` (#5782): the hosting sweep calls it every pass for unhosted,
/// unused contracts, and it must leave the advertisement while this node's own
/// lease is live and retract it once the lease has ended.
#[cfg(test)]
mod retraction_lease_tests {
    use std::sync::Arc;

    use freenet_stdlib::prelude::{CodeHash, ContractInstanceId, ContractKey};

    async fn op_manager(id: &str) -> Arc<crate::node::OpManager> {
        let config_args = crate::config::ConfigArgs {
            id: Some(id.to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        let (_notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, _ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = tokio::sync::mpsc::channel(100);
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
        op_manager
    }

    #[tokio::test]
    async fn retraction_waits_for_an_own_lease_to_end() {
        let op_manager = op_manager("retraction-lease-5782").await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([11u8; 32]),
            CodeHash::new([12u8; 32]),
        );
        op_manager.neighbor_hosting.on_contract_hosted(&key);
        op_manager.ring.subscribe(key);

        super::retract_advertisement_for_evicted_contract(&op_manager, &key);
        assert!(
            op_manager.neighbor_hosting.is_hosted_locally(&key),
            "a live lease keeps the advertisement"
        );

        op_manager.ring.unsubscribe(&key);
        super::retract_advertisement_for_evicted_contract(&op_manager, &key);
        assert!(
            !op_manager.neighbor_hosting.is_hosted_locally(&key),
            "once the lease has ended the advertisement is retracted"
        );
    }
}

#[cfg(test)]
mod reclaim_retraction_pin_tests {
    //! Pin tests for the hosting-advertisement retraction wiring (#4642 spec
    //! step 1, #5059).
    //!
    //! Two retraction sites, each with its own gate, and neither may absorb the
    //! other:
    //!
    //! - **Eviction decision** (`reclaim_evicted_contract`) — the PRIMARY one.
    //!   It must retract, and it must do so through
    //!   `retract_advertisement_for_evicted_contract`, whose gate is
    //!   re-hosted-or-in-use. Calling the bare `announce_contract_unhosted` here
    //!   instead would retract unconditionally and strand a contract that the
    //!   re-host race kept alive.
    //! - **Confirmed delete** (`RuntimePool::remove_contract`, gated
    //!   `ReclaimOutcome::Full | Partial`) — the reclamation-side backstop.
    //!
    //! What must never come back is the OLD arrangement, where the delete-side
    //! gate was the ONLY gate: its third guard ("written since eviction") guards
    //! deleting bytes, and an evicted-but-still-advertised contract keeps
    //! receiving updates, keeps bumping the generation, and so keeps that guard
    //! tripped forever — the #5059 loop. A future refactor, including the
    //! reconcile-core `Retract` flip, must keep the eviction-decision retraction.

    fn extract_fn_body(src: &'static str, needle: &str) -> &'static str {
        let start = src
            .find(needle)
            .unwrap_or_else(|| panic!("`{needle}` must exist"));
        let body_open = src[start..]
            .find('{')
            .map(|off| start + off)
            .expect("expected `{` after function signature");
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
        assert!(
            end > body_open,
            "failed to find matching `}}` for `{needle}`"
        );
        &src[start..end]
    }

    /// `extract_fn_body` with `//` comments stripped, so a pin asserting the
    /// ABSENCE of a call cannot be satisfied — or spuriously broken — by prose.
    /// Both of the absence pins below name their forbidden call in the very
    /// comment that explains why it is forbidden.
    fn extract_fn_code(src: &'static str, needle: &str) -> String {
        extract_fn_body(src, needle)
            .lines()
            .map(|line| match line.find("//") {
                Some(idx) => &line[..idx],
                None => line,
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn reclaim_evicted_contract_retracts_through_the_guarded_helper() {
        let src = include_str!("operations.rs");
        // Runtime-compose the needles so these pins do not match themselves.
        let needle = ["fn ", "reclaim_evicted_contract("].concat();
        let code = extract_fn_code(src, &needle);
        assert!(
            code.contains(&["retract_advertisement_for_evicted", "_contract(op_manager"].concat()),
            "`reclaim_evicted_contract` MUST retract the co-host advertisement at the \
             eviction decision (#5059). Leaving it to the confirmed-delete path in \
             `RuntimePool::remove_contract` means an evicted contract that keeps \
             receiving updates keeps tripping that path's newer-generation guard, so \
             the retraction never fires and the fan-out never stops."
        );
        assert!(
            !code.contains(&["announce_contract_", "unhosted(op_manager"].concat()),
            "the eviction-decision retraction must go through \
             `retract_advertisement_for_evicted_contract` (gated on re-hosted / \
             in-use / subscribed), NOT the bare `announce_contract_unhosted`, which \
             retracts unconditionally and would strand a contract that a re-host or \
             a re-subscribe kept alive."
        );
    }

    /// EvictContract is what makes the hosting budget a disk bound, so it must
    /// not be sheddable `Background` work that relayed writes (the tier remote
    /// peers feed) can postpone (ANT-2026-YTU5DE0O).
    #[test]
    fn evict_contract_is_not_sent_at_background_priority() {
        let src = include_str!("operations.rs");
        let needle = ["fn ", "reclaim_evicted_contract("].concat();
        let code = extract_fn_code(src, &needle);
        assert!(
            code.contains(&["Priority::Network", "Relay"].concat()),
            "`reclaim_evicted_contract` must send EvictContract at NetworkRelay priority"
        );
        assert!(
            !code.contains(&["Priority::Back", "ground"].concat()),
            "EvictContract enforces a resource bound and must never be Background"
        );
    }

    #[test]
    fn reclaim_evicted_contract_clears_outstanding_resync_requests_when_unhosted() {
        let src = include_str!("operations.rs");
        let needle = ["fn ", "reclaim_evicted_contract("].concat();
        let code = extract_fn_code(src, &needle);
        assert!(
            code.contains("outstanding_resync_requests")
                && code.contains(".remove_contract(*key.id())")
                && code.contains("!op_manager.ring.may_merge_relayed_update(&key)"),
            "`reclaim_evicted_contract` must clear `outstanding_resync_requests` for \
             evicted contracts when `!may_merge_relayed_update(&key)` so in-flight \
             ResyncResponses arriving post-eviction are dropped cleanly"
        );
    }

    /// The emission must stay INSIDE the guard. The helper's protection is the
    /// `on_contract_unhosted_unless_rehosted` return value; a refactor that
    /// inlined `try_notify_node_event` at the call site — or emitted a retraction
    /// the primitive declined to produce — would send a retraction for a contract
    /// that is still hosted, which nothing else in this file would catch.
    #[test]
    fn eviction_retraction_emits_only_what_the_guard_returned() {
        let src = include_str!("operations.rs");
        let needle = ["fn ", "retract_advertisement_for_evicted_contract("].concat();
        let code = extract_fn_code(src, &needle);
        assert!(
            code.contains(&["emit_hosting_", "retraction("].concat()),
            "the helper must emit through `emit_hosting_retraction`"
        );
        assert!(
            !code.contains("try_notify_node_event"),
            "the helper must NOT emit the node event directly — that bypasses \
             `emit_hosting_retraction` and invites emitting outside the guard"
        );
        // The emission must be reached only through the `Some(..)` arm of the
        // guard's return, never unconditionally.
        let guard_idx = code
            .find(&["on_contract_unhosted_unless", "_rehosted("].concat())
            .expect("the guard call must exist");
        let emit_idx = code
            .find(&["emit_hosting_", "retraction("].concat())
            .expect("the emission must exist");
        assert!(
            emit_idx > guard_idx,
            "the emission must come after the guard, not before it"
        );
        assert!(
            code[guard_idx..emit_idx].contains("if let Some("),
            "the emission must be inside the guard's `Some(..)` arm, so a declined \
             retraction emits nothing"
        );
    }

    /// The helper's gate must be exactly the three conditions that mean "still a
    /// host" — in the hosting cache, in use, or holding a live upstream lease —
    /// and NOT the state-generation guard, which is what made the delete-side gate
    /// unusable for the advertisement (#5059). A generation check creeping in here
    /// would restore the loop; dropping the lease check would reopen the
    /// SUBSCRIBE-path window (that path's announce is gated on disk presence, so
    /// the lease is the only one of the three reliably set before it).
    #[test]
    fn eviction_retraction_helper_gates_on_rehost_and_in_use_only() {
        let src = include_str!("operations.rs");
        let needle = ["fn ", "retract_advertisement_for_evicted_contract("].concat();
        let code = extract_fn_code(src, &needle);
        for required in ["is_hosting_contract(", "contract_in_use(", "is_subscribed("] {
            assert!(
                code.contains(required),
                "`retract_advertisement_for_evicted_contract` must re-check `{required}` \
                 so a contract re-hosted, re-subscribed, or holding a live upstream \
                 lease since the eviction decision keeps its advertisement"
            );
        }
        assert!(
            !code.contains("state_generation("),
            "the eviction retraction must NOT be gated on the state generation — a \
             contract that keeps receiving updates because it is still advertised \
             advances its generation forever, which is exactly the #5059 loop"
        );
        // The re-host check must run through the remove-then-check primitive, not
        // as a plain `if` before an unconditional removal — see
        // `NeighborHostingManager::on_contract_unhosted_unless_rehosted` for why
        // check-then-remove loses the race against a concurrent re-host announce.
        assert!(
            code.contains(&["on_contract_unhosted_unless", "_rehosted("].concat()),
            "the retraction must go through `on_contract_unhosted_unless_rehosted`, \
             which applies the re-host check AFTER removing from `my_contracts`"
        );
    }

    #[test]
    fn remove_contract_retracts_on_any_confirmed_delete_not_on_err() {
        // pool.rs is the ONLY layer with the deletion-time generation guard and
        // the Full/Partial reclaim outcome, so the retraction lives there.
        let src = include_str!("contract/executor/runtime/pool.rs");
        let needle = ["fn ", "remove_contract("].concat();
        let body = extract_fn_body(src, &needle);
        assert!(
            body.contains("announce_contract_unhosted("),
            "`RuntimePool::remove_contract` must retract the hosting advertisement \
             on the confirmed delete (Fix 1, invariant 1)."
        );
        // It must fire only when a required on-disk half is actually gone — i.e.
        // gated on `ReclaimOutcome::Full | ReclaimOutcome::Partial`. `Err` (both
        // deletes failed → nothing removed → still serveable) must KEEP advertising.
        assert!(
            body.contains("ReclaimOutcome::Full | ReclaimOutcome::Partial"),
            "the retraction must be gated on `ReclaimOutcome::Full | ReclaimOutcome::\
             Partial` (any required half gone) — a `Partial` half-delete can no \
             longer be served, so it must retract too; `Err` (nothing deleted) must \
             not."
        );
        // It must come AFTER the deletion-time guards / the reclaim match — never at
        // the eviction decision (the premature-retraction bug Codex flagged): a
        // guard-bail (re-host / re-subscribe / newer generation) returns early
        // BEFORE reaching the reclaim, so it never retracts a still-present contract.
        let outcome = body
            .find("ReclaimOutcome::Full")
            .expect("the reclaim-outcome match must exist");
        let retract = body
            .find("announce_contract_unhosted(")
            .expect("the retraction call must exist");
        assert!(
            retract > outcome,
            "the retraction must come after the reclaim-outcome match (post-guards), \
             so a guard-bail does NOT retract a contract whose state is still present"
        );
    }
}

#[cfg(test)]
mod egress_banned_gate_tests {
    //! Direct behavioral tests for the #4300 egress self-block gate
    //! (`reject_if_contract_banned` → `reject_if_contract_banned_on`).
    //!
    //! The source-scrape pins in each `op_ctx_task.rs` prove the four
    //! `start_client_*` entry points *call* the gate, and the mapping
    //! test in `client_events.rs` proves `OpError::ContractBanned` maps
    //! to the right `ErrorKind`. Neither exercises the gate's actual
    //! decision against a real `ContractBanList`, so an inverted
    //! predicate (`!is_banned`), a wrong-id lookup, or a swapped
    //! `Ok`/`Err` return would pass every existing test. These tests
    //! drive the real `is_banned`-backed logic so that class of bug
    //! fails CI.
    use super::{OpError, reject_if_contract_banned_on};
    use crate::ring::contract_ban_list::{BanReason, ContractBanList};
    use crate::util::time_source::{SharedMockTimeSource, TimeSource};
    use freenet_stdlib::prelude::ContractInstanceId;
    use std::sync::Arc;
    use std::time::Duration;

    fn mk_contract(byte: u8) -> ContractInstanceId {
        ContractInstanceId::new([byte; 32])
    }

    fn mk_ban_list() -> (ContractBanList, SharedMockTimeSource) {
        let ts = SharedMockTimeSource::new();
        let bl = ContractBanList::new(Arc::new(ts.clone()));
        (bl, ts)
    }

    /// A banned contract's id must be rejected with the typed
    /// `OpError::ContractBanned` carrying that exact id. Catches an
    /// inverted predicate (would return `Ok`) and a swapped return.
    #[test]
    fn banned_contract_is_rejected_with_typed_error() {
        let (bl, ts) = mk_ban_list();
        let banned = mk_contract(1);
        bl.ban(
            banned,
            ts.now() + Duration::from_secs(60),
            BanReason::AutoMad,
        );

        match reject_if_contract_banned_on(&bl, &banned) {
            Err(OpError::ContractBanned { instance_id }) => {
                assert_eq!(
                    instance_id, banned,
                    "the rejected id must be the banned contract's id, not some other id"
                );
            }
            other => panic!(
                "banned contract must be rejected with OpError::ContractBanned, got {other:?}"
            ),
        }
    }

    /// A contract that is NOT on the ban list must pass the gate.
    /// Catches an inverted predicate (would reject everything).
    #[test]
    fn unbanned_contract_passes() {
        let (bl, _ts) = mk_ban_list();
        assert!(
            reject_if_contract_banned_on(&bl, &mk_contract(2)).is_ok(),
            "a contract that is not banned must pass the egress gate"
        );
    }

    /// The gate keys on the specific id: banning contract A must not
    /// reject a different, unbanned contract B. Catches a wrong-id
    /// lookup that ignores the argument and consults the whole list.
    #[test]
    fn ban_is_scoped_to_the_specific_contract_id() {
        let (bl, ts) = mk_ban_list();
        let banned = mk_contract(1);
        let other = mk_contract(2);
        bl.ban(
            banned,
            ts.now() + Duration::from_secs(60),
            BanReason::AutoMad,
        );

        assert!(
            reject_if_contract_banned_on(&bl, &banned).is_err(),
            "the banned contract must be rejected"
        );
        assert!(
            reject_if_contract_banned_on(&bl, &other).is_ok(),
            "a different, unbanned contract must NOT be rejected by another contract's ban"
        );
    }

    /// Once a ban's TTL expires, the gate must let the contract through
    /// again — the egress block is time-bounded, matching the
    /// receive-side `is_banned` expiry semantics.
    #[test]
    fn expired_ban_no_longer_rejects() {
        let (bl, ts) = mk_ban_list();
        let contract = mk_contract(1);
        bl.ban(
            contract,
            ts.now() + Duration::from_secs(60),
            BanReason::AutoMad,
        );
        assert!(
            reject_if_contract_banned_on(&bl, &contract).is_err(),
            "contract must be rejected while the ban is active"
        );

        ts.advance_time(Duration::from_secs(61));
        assert!(
            reject_if_contract_banned_on(&bl, &contract).is_ok(),
            "contract must pass the gate once its ban TTL has expired"
        );
    }
}

#[cfg(test)]
mod terminal_consult_tests {
    //! Unit tests for the pure ranking core of the terminal advertisement
    //! consult (hosting redesign piece C, invariant 5). The end-to-end
    //! behaviour (a GET whose only host is one hop off the routing path)
    //! is covered by the simulation test
    //! `test_terminal_advertisement_consult_closes_get_dead_end`.
    use super::rank_advertised_hosts;
    use crate::ring::{Location, PeerKeyLocation};
    use crate::transport::TransportKeypair;
    use std::net::SocketAddr;

    // Loopback addresses so `Location::from_address` differentiates by port
    // (it masks the last IP byte for non-loopback addresses, which would
    // collapse distinct hosts onto one ring location).
    fn peer_at(addr: &str) -> PeerKeyLocation {
        let addr: SocketAddr = addr.parse().unwrap();
        PeerKeyLocation::new(TransportKeypair::new().public().clone(), addr)
    }

    #[test]
    fn ranks_closest_advertised_host_to_key_first() {
        let a = peer_at("127.0.0.1:1000");
        let b = peer_at("127.0.0.1:2000");
        let c = peer_at("127.0.0.1:3000");
        // Target = location of peer `b`'s address, so `b` is the closest
        // advertised host and must rank first regardless of input order.
        let target = b.location().unwrap();

        let ranked =
            rank_advertised_hosts(target, vec![a.clone(), b.clone(), c.clone()], 3, |_| false);

        assert_eq!(ranked.len(), 3);
        assert_eq!(
            ranked[0].0.pub_key(),
            b.pub_key(),
            "the advertised host closest to the key must be returned first"
        );
    }

    #[test]
    fn truncates_to_max_hosts() {
        let peers = vec![
            peer_at("127.0.0.1:1000"),
            peer_at("127.0.0.1:2000"),
            peer_at("127.0.0.1:3000"),
        ];
        let target = Location::from_address(&"127.0.0.1:9000".parse().unwrap());

        let ranked = rank_advertised_hosts(target, peers, 2, |_| false);
        assert_eq!(ranked.len(), 2, "must return at most max_hosts candidates");
    }

    #[test]
    fn excludes_filtered_addresses() {
        let keep = peer_at("127.0.0.1:1000");
        let skip = peer_at("127.0.0.1:2000");
        let skip_addr = skip.socket_addr().unwrap();
        let target = Location::from_address(&"127.0.0.1:9000".parse().unwrap());

        let ranked =
            rank_advertised_hosts(target, vec![keep.clone(), skip.clone()], 5, move |addr| {
                addr == skip_addr
            });

        assert_eq!(
            ranked.len(),
            1,
            "the excluded (already-visited) host must be dropped"
        );
        assert_eq!(ranked[0].0.pub_key(), keep.pub_key());
        assert!(
            ranked.iter().all(|(_, addr)| *addr != skip_addr),
            "the excluded address must never be returned as a forward target"
        );
    }

    #[test]
    fn empty_when_no_advertised_hosts() {
        let target = Location::from_address(&"127.0.0.1:9000".parse().unwrap());
        let ranked = rank_advertised_hosts(target, vec![], 2, |_| false);
        assert!(ranked.is_empty());
    }

    #[test]
    fn terminal_consult_metrics_reset_and_increment() {
        use crate::config::GlobalTestMetrics;
        GlobalTestMetrics::reset();
        assert_eq!(GlobalTestMetrics::terminal_consult_attempts(), 0);
        assert_eq!(GlobalTestMetrics::terminal_consult_hits(), 0);
        assert_eq!(GlobalTestMetrics::terminal_consult_resolved_found(), 0);
        assert_eq!(GlobalTestMetrics::terminal_consult_still_not_found(), 0);

        GlobalTestMetrics::record_terminal_consult_attempt();
        GlobalTestMetrics::record_terminal_consult_hit();
        super::record_terminal_consult_outcome(true);
        super::record_terminal_consult_outcome(false);

        assert_eq!(GlobalTestMetrics::terminal_consult_attempts(), 1);
        assert_eq!(GlobalTestMetrics::terminal_consult_hits(), 1);
        assert_eq!(GlobalTestMetrics::terminal_consult_resolved_found(), 1);
        assert_eq!(GlobalTestMetrics::terminal_consult_still_not_found(), 1);
        GlobalTestMetrics::reset();
    }
}

/// Source pins for the routing dataset's call-site classification (#4485).
///
/// Which ring selections are routing decisions (`DecisionLog::Joinable`), which
/// are not (`Unlogged`), and which routes bypass ring selection
/// (`record_bypass`) decide whether a replay can join an outcome to the decision
/// that produced it. A wrong classification fails nothing at runtime: outcomes
/// silently join the wrong decision, and `Unlogged` is not a safe default (a
/// routing decision wrongly left unlogged lets its outcome join an older
/// capture). The GET sites also have a behavioural test
/// (`get::op_ctx_task::candidate_log_call_site_tests`).
///
/// The pins read code only: comments, string and char literal contents, and
/// `#[cfg(test)]` modules are removed first, and identifiers are matched by
/// suffix so an imported short path counts the same as a full one. Every
/// selection call in a file must be in the table, with its log argument
/// classified.
#[cfg(test)]
mod routing_dataset_call_site_pins {
    const GET: &str = include_str!("operations/get/op_ctx_task.rs");
    const PUT: &str = include_str!("operations/put/op_ctx_task.rs");
    const SUBSCRIBE_DRIVER: &str = include_str!("operations/subscribe/op_ctx_task.rs");
    const SUBSCRIBE: &str = include_str!("operations/subscribe.rs");
    const UPDATE: &str = include_str!("operations/update/op_ctx_task.rs");

    const SELECTION: &str = "closest_potentially_hosting(";
    const JOINABLE: &str = "DecisionLog::Joinable(";
    const UNLOGGED: &str = "DecisionLog::Unlogged";
    const BYPASS: &str = "record_bypass(";

    /// Code with comments removed and string / char literal contents emptied,
    /// newlines kept. Raw strings (with or without a `b`/`c` prefix), escapes
    /// including `'\''`, non-ASCII char literals, nested block comments and
    /// lifetimes are handled. Fails CLOSED: an unterminated comment or literal
    /// panics rather than silently masking the rest of the file.
    fn mask(src: &str) -> String {
        let b = src.as_bytes();
        let ident = |at: usize| at > 0 && (b[at - 1].is_ascii_alphanumeric() || b[at - 1] == b'_');
        let mut out = String::with_capacity(src.len());
        let mut i = 0;
        while i < b.len() {
            let c = b[i];
            if c == b'/' && b.get(i + 1) == Some(&b'/') {
                while i < b.len() && b[i] != b'\n' {
                    i += 1;
                }
            } else if c == b'/' && b.get(i + 1) == Some(&b'*') {
                let mut depth = 0;
                loop {
                    assert!(i < b.len(), "pin lexer: unterminated block comment");
                    if b[i] == b'/' && b.get(i + 1) == Some(&b'*') {
                        depth += 1;
                        i += 2;
                    } else if b[i] == b'*' && b.get(i + 1) == Some(&b'/') {
                        depth -= 1;
                        i += 2;
                        if depth == 0 {
                            break;
                        }
                    } else {
                        if b[i] == b'\n' {
                            out.push('\n');
                        }
                        i += 1;
                    }
                }
            } else if !ident(i)
                && (c == b'r' || ((c == b'b' || c == b'c') && b.get(i + 1) == Some(&b'r')))
                && {
                    let r = if c == b'r' { i } else { i + 1 };
                    let mut j = r + 1;
                    while b.get(j) == Some(&b'#') {
                        j += 1;
                    }
                    b.get(j) == Some(&b'"')
                }
            {
                let r = if c == b'r' { i } else { i + 1 };
                let mut j = r + 1;
                let mut hashes = 0;
                while b.get(j) == Some(&b'#') {
                    hashes += 1;
                    j += 1;
                }
                j += 1;
                loop {
                    assert!(j < b.len(), "pin lexer: unterminated raw string");
                    if b[j] == b'"'
                        && b[j + 1..]
                            .iter()
                            .take(hashes)
                            .filter(|x| **x == b'#')
                            .count()
                            == hashes
                    {
                        j += 1 + hashes;
                        break;
                    }
                    j += 1;
                }
                out.push_str("\"\"");
                i = j;
            } else if c == b'"' {
                let mut j = i + 1;
                loop {
                    assert!(j < b.len(), "pin lexer: unterminated string");
                    if b[j] == b'\\' {
                        j += 2;
                    } else if b[j] == b'"' {
                        break;
                    } else {
                        j += 1;
                    }
                }
                out.push_str("\"\"");
                i = j + 1;
            } else if c == b'\'' {
                if b.get(i + 1) == Some(&b'\\') {
                    // An escape: skip the escaped byte (which may itself be a
                    // quote), then up to the closing quote (for `\u{..}`).
                    let mut j = i + 3;
                    while j < b.len() && b[j] != b'\'' {
                        j += 1;
                    }
                    assert!(j < b.len(), "pin lexer: unterminated char literal");
                    out.push_str("' '");
                    i = j + 1;
                } else {
                    // One (possibly multi-byte) char then a quote is a char
                    // literal; anything else is a lifetime.
                    let width = match b.get(i + 1) {
                        Some(lead) if *lead >= 0xF0 => 4,
                        Some(lead) if *lead >= 0xE0 => 3,
                        Some(lead) if *lead >= 0xC0 => 2,
                        _ => 1,
                    };
                    if b.get(i + 1 + width) == Some(&b'\'') {
                        out.push_str("' '");
                        i += 2 + width;
                    } else {
                        out.push('\'');
                        i += 1;
                    }
                }
            } else {
                // Copy whole UTF-8 characters.
                let ch = src[i..].chars().next().unwrap();
                out.push(ch);
                i += ch.len_utf8();
            }
        }
        out
    }

    /// The index of the brace closing the one opened at `open`.
    fn matching_brace(code: &str, open: usize) -> usize {
        let mut depth = 0;
        for (i, c) in code[open..].char_indices() {
            match c {
                '{' => depth += 1,
                '}' => {
                    depth -= 1;
                    if depth == 0 {
                        return open + i;
                    }
                }
                _ => {}
            }
        }
        panic!("unbalanced braces");
    }

    /// Masked production code: `#[cfg(test)] mod name;` and
    /// `#[cfg(test)] mod name { .. }` removed wherever they appear. Other
    /// `#[cfg(test)]` forms (a test-only `fn`, `#[cfg(any(test, ..))]`, an
    /// attribute between `#[cfg(test)]` and `mod`) stay counted as production:
    /// a site there makes a pin fail by over-counting, never pass vacuously.
    /// Unbalanced braces panic, so a lexer gap fails closed.
    fn production(src: &str) -> String {
        let mut code = mask(src);
        assert_eq!(
            code.matches('{').count(),
            code.matches('}').count(),
            "pin lexer: unbalanced braces after masking"
        );
        while let Some(at) = code.find("#[cfg(test)]") {
            let rest = &code[at..];
            let item = rest["#[cfg(test)]".len()..].trim_start();
            let item_at = code.len() - item.len();
            let end = if item.starts_with("mod ") || item.starts_with("pub(crate) mod ") {
                let semi = item.find(';');
                let brace = item.find('{');
                match (semi, brace) {
                    (Some(semi), Some(brace)) if semi < brace => item_at + semi + 1,
                    (Some(semi), None) => item_at + semi + 1,
                    (_, Some(brace)) => matching_brace(&code, item_at + brace) + 1,
                    (None, None) => panic!("malformed test module"),
                }
            } else {
                // Some other test-only item: remove just the attribute.
                at + "#[cfg(test)]".len()
            };
            code.replace_range(at..end, "");
        }
        code
    }

    /// Whitespace removed, rustfmt's trailing commas dropped, and a turbofish
    /// on a selection call removed, so `k_closest_potentially_hosting::<K>(`
    /// counts like any other call.
    fn squash(code: &str) -> String {
        let mut code = code
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect::<String>()
            .replace(",)", ")");
        let turbofish = "closest_potentially_hosting::<";
        while let Some(at) = code.find(turbofish) {
            let open = at + turbofish.len() - 1;
            let mut depth = 0;
            let close = code[open..]
                .char_indices()
                .find_map(|(i, c)| {
                    match c {
                        '<' => depth += 1,
                        '>' => depth -= 1,
                        _ => {}
                    }
                    (depth == 0).then_some(open + i)
                })
                .expect("pin lexer: unterminated turbofish");
            code.replace_range(open - 2..=close, "");
        }
        code
    }

    /// The body of the one production function called `name`.
    fn fn_body(production: &str, name: &str) -> String {
        let signatures: Vec<usize> = production
            .match_indices(&format!("fn {name}"))
            .map(|(at, _)| at)
            .filter(|&at| {
                let before_ok = at == 0 || !production.as_bytes()[at - 1].is_ascii_alphanumeric();
                let next = production[at + 3 + name.len()..].chars().next();
                before_ok && matches!(next, Some('(') | Some('<'))
            })
            .collect();
        assert_eq!(signatures.len(), 1, "exactly one production `fn {name}`");
        let open = signatures[0] + production[signatures[0]..].find('{').unwrap();
        squash(&production[open..=matching_brace(production, open)])
    }

    /// `Joinable(..)` arguments naming `op`.
    fn joinable_for(code: &str, op: &str) -> usize {
        code.match_indices(JOINABLE)
            .filter(|(at, _)| {
                let argument = &code[at + JOINABLE.len()..];
                let argument = &argument[..argument.find(')').unwrap_or(argument.len())];
                argument.ends_with(&format!("OpType::{op}"))
            })
            .count()
    }

    struct Site {
        name: &'static str,
        selections: usize,
        joinable: usize,
        unlogged: usize,
        bypasses: &'static [&'static str],
    }

    const fn site(
        name: &'static str,
        selections: usize,
        joinable: usize,
        unlogged: usize,
        bypasses: &'static [&'static str],
    ) -> Site {
        Site {
            name,
            selections,
            joinable,
            unlogged,
            bypasses,
        }
    }

    fn check(file: &str, src: &str, op: &str, sites: &[Site]) {
        let production = production(src);
        for site in sites {
            let body = fn_body(&production, site.name);
            let context = format!("{file}::{}", site.name);
            assert_eq!(
                body.matches(SELECTION).count(),
                site.selections,
                "{context}: selections"
            );
            assert_eq!(
                joinable_for(&body, op),
                site.joinable,
                "{context}: Joinable({op})"
            );
            assert_eq!(
                body.matches(JOINABLE).count(),
                site.joinable,
                "{context}: Joinable of another op"
            );
            assert_eq!(
                body.matches(UNLOGGED).count(),
                site.unlogged,
                "{context}: Unlogged"
            );
            assert_eq!(
                body.matches(BYPASS).count(),
                site.bypasses.len(),
                "{context}: bypass lines"
            );
            for reason in site.bypasses {
                assert!(
                    body.contains(&format!("UncapturedReason::{reason})")),
                    "{context}: bypass reason {reason}"
                );
            }
        }
        let whole = squash(&production);
        let total = |f: fn(&Site) -> usize| sites.iter().map(f).sum::<usize>();
        assert_eq!(
            whole.matches(SELECTION).count(),
            total(|s| s.selections),
            "{file}: a selection call outside the table"
        );
        assert_eq!(
            whole.matches(JOINABLE).count(),
            total(|s| s.joinable),
            "{file}: a Joinable outside the table"
        );
        assert_eq!(
            whole.matches(UNLOGGED).count(),
            total(|s| s.unlogged),
            "{file}: an Unlogged outside the table"
        );
        assert_eq!(
            whole.matches(BYPASS).count(),
            total(|s| s.bypasses.len()),
            "{file}: a bypass outside the table"
        );
        // Every selection call states how it logs, as its first argument.
        for (at, _) in whole.match_indices(SELECTION) {
            let argument = &whole[at + SELECTION.len()..];
            let argument = &argument[..argument.find(',').unwrap_or(argument.len())];
            assert!(
                argument.contains(JOINABLE) || argument.ends_with(UNLOGGED) || argument == "log_as",
                "{file}: selection with unclassified log argument `{argument}`"
            );
        }
    }

    #[test]
    fn get_sites_are_classified() {
        check(
            "get",
            GET,
            "Get",
            &[
                site("drive_client_get_inner", 1, 0, 1, &[]),
                site("fallback_target", 1, 0, 1, &[]),
                site("advance_to_next_peer", 1, 0, 1, &[]),
                site("sub_op_driver", 1, 0, 1, &[]),
                site("first_hop_candidate", 1, 0, 1, &[]),
                site(
                    "relay_advance_to_next_peer",
                    1,
                    1,
                    0,
                    &["PinnedFirstHop", "BootstrapGateway"],
                ),
                site("hedge_peer", 1, 0, 1, &["Hedge"]),
                site("drive_relay_get_inner", 0, 0, 0, &["TerminalConsult"]),
            ],
        );
    }

    #[test]
    fn put_sites_are_classified() {
        check(
            "put",
            PUT,
            "Put",
            &[
                site("drive_client_put_inner", 1, 0, 1, &[]),
                site("advance_to_next_peer", 1, 0, 1, &[]),
                site("probe_put_will_finalize_locally", 1, 0, 1, &[]),
                site("drive_relay_put", 1, 1, 0, &["BootstrapGateway"]),
                site("drive_relay_put_streaming", 1, 1, 0, &["BootstrapGateway"]),
                site("drive_relay_probe", 1, 0, 1, &[]),
                site("drive_relay_probe_reconcile", 1, 0, 1, &[]),
            ],
        );
    }

    /// The PUT stop rule ("stop only when no ready connected peer is strictly
    /// closer to the key") lives in `Ring::descended_closest_potentially_hosting`
    /// (selection) and `PutHopCtx::resolve` (stop decision). Every one of the
    /// four hop drivers must (1) build the hop context, (2) pass
    /// `hop_ctx.descended_own` to the selection, after the HTL check, (3)
    /// resolve the selection and USE the result (`hop.terminate`, `hop.peer`),
    /// and (4) not apply the stop predicate to the router's pick itself. Read
    /// on masked production code (comments, strings and test modules removed),
    /// by function body, and failing closed on a missing or duplicated function.
    #[test]
    fn put_hop_drivers_apply_the_stop_rule_to_the_resolved_hop() {
        let production = production(PUT);
        // (driver, HTL check, where the selection is invoked). `drive_relay_put`
        // defines the selection as a closure and calls it under the HTL check.
        for (driver, htl_guard, invoked, forwards_peer) in [
            (
                "drive_relay_put",
                "letnext_hop=ifhtl>0{",
                "pick(&",
                "(peer,addr,hop_overridden)",
            ),
            (
                "drive_relay_put_streaming",
                "letnext_hop=ifhtl>0{",
                "descended_closest_potentially_hosting(",
                "else{Some(peer)}",
            ),
            (
                "drive_relay_probe",
                "letnext_hop=ifhtl>0{",
                "descended_closest_potentially_hosting(",
                "matchpeer.socket_addr()",
            ),
            (
                "drive_relay_probe_reconcile",
                "ifhtl==0{",
                "descended_closest_potentially_hosting(",
                "matchpeer.socket_addr()",
            ),
        ] {
            let body = fn_body(&production, driver);
            let at = |needle: &str| {
                body.find(needle)
                    .unwrap_or_else(|| panic!("{driver}: missing `{needle}`"))
            };
            let ctx = at("PutHopCtx::new(");
            let guard = at(htl_guard);
            let select = at("descended_closest_potentially_hosting(");
            let resolve = at("hop_ctx.resolve(");
            let terminate = at("hop.terminate");
            assert!(
                ctx < select,
                "{driver}: the hop context precedes the selection"
            );
            assert!(
                guard < at(invoked),
                "{driver}: HTL is checked before the selection"
            );
            assert!(select < resolve && resolve < terminate, "{driver}: order");
            assert!(
                body[select..resolve].contains("hop_ctx.descended_own"),
                "{driver}: the selection must be given the descended location"
            );
            let peer_bound = body[resolve..]
                .find("letpeer=hop.peer;")
                .unwrap_or_else(|| panic!("{driver}: the resolved peer is not bound"));
            assert!(
                body[resolve + peer_bound..].contains(forwards_peer),
                "{driver}: the resolved peer must be the one forwarded to (`{forwards_peer}`)"
            );
            for forbidden in [
                "put_routing_should_terminate(",
                "is_strictly_closer(",
                "closest_potentially_hosting(DecisionLog",
            ] {
                assert!(
                    !body.contains(forbidden),
                    "{driver}: must not decide the stop itself (`{forbidden}`)"
                );
            }
        }

        // The stop decision itself: terminate only through the predicate,
        // which an override always satisfies.
        let resolve = fn_body(&production, "resolve");
        assert!(resolve.contains("put_routing_should_terminate("));
        assert!(resolve.contains("selection.overridden"));
        // An under-connected relay never claims terminus, and the suppression
        // is produced here, at the decision.
        assert!(resolve.contains("stop&&!self.under_connected"));
        assert!(resolve.contains("stop_suppressed:stop&&self.under_connected"));
        // Only the two real drivers count it; the probes mirror the routing
        // without recording.
        for driver in ["drive_relay_put", "drive_relay_put_streaming"] {
            let body = fn_body(&production, driver);
            assert!(
                body.contains("hop.stop_suppressed")
                    && body.contains("record_put_underconnected_forward()"),
                "{driver}: must count a suppressed stop"
            );
        }
        for driver in ["drive_relay_probe", "drive_relay_probe_reconcile"] {
            assert!(
                !fn_body(&production, driver).contains("record_put_underconnected_forward"),
                "{driver}: the probes must not count"
            );
        }
        let ring = fn_body(&production_ring(), "descended_closest_potentially_hosting");
        assert!(ring.contains("strictly_closer_candidates("));
        assert!(ring.contains("log.record("));

        // The non-streaming terminus still replicates to the router's
        // unrestricted pick (`hop.peer` is that pick when the hop stops).
        let relay = fn_body(&production, "drive_relay_put");
        assert!(relay.contains("letpeer=hop.peer;"));
        assert!(relay.contains("letreplicate_to=peer.socket_addr();"));
        // Every failure of a forward by a relay that stored the contract goes
        // through the decision function with the stored-here and override
        // inputs: four lost-forward sites (waiter registration, stream send,
        // send/recv error, timeout), the overload arm and the other-error arm.
        // The stored-here input is `may_store_here`: this hop stored, or it
        // skipped its store for missing related state and stores before it
        // answers as the storer (`terminus.finish`).
        assert!(
            relay.contains("letmay_store_here=stored_here||store_skipped.is_some();"),
            "may_store_here must be derived from stored_here"
        );
        assert_eq!(
            relay
                .matches("put_forward_failure_finalizes_locally(may_store_here,hop_overridden,")
                .count(),
            6,
            "each forward-failure arm and both downstream-error arms of drive_relay_put \
             must consult the stored-here and override inputs"
        );
        assert_eq!(relay.matches("PutForwardFailure::Lost").count(), 4);
    }

    fn production_ring() -> String {
        production(include_str!("ring.rs"))
    }

    #[test]
    fn subscribe_sites_are_classified() {
        check(
            "subscribe driver",
            SUBSCRIBE_DRIVER,
            "Subscribe",
            &[
                // The pre-check's `Unlogged` is its argument to
                // `prepare_initial_request`.
                site("run_executor_subscribe", 0, 0, 1, &[]),
                site("drive_client_subscribe_inner", 0, 1, 0, &[]),
                site("advance_to_next_peer", 1, 1, 0, &[]),
                site("drive_relay_subscribe", 1, 1, 0, &["TerminalConsult"]),
            ],
        );
        check(
            "subscribe",
            SUBSCRIBE,
            "Subscribe",
            &[site(
                "prepare_initial_request",
                1,
                0,
                // The three bypass guards compare against `Unlogged`.
                3,
                &[
                    "DirectedFirstHop",
                    "AnyConnectionFallback",
                    "BootstrapGateway",
                ],
            )],
        );
        let body = fn_body(&production(SUBSCRIBE), "prepare_initial_request");
        assert!(body.contains(&format!("{SELECTION}log_as,")));
        assert_eq!(
            body.matches(&format!(
                "iflog_as!=crate::router::dataset::{UNLOGGED}{{crate::router::dataset::{BYPASS}"
            ))
            .count(),
            3,
            "every bypass is skipped for a pre-check"
        );
    }

    #[test]
    fn update_sites_are_never_logged() {
        check(
            "update",
            UPDATE,
            "Update",
            &[
                site("client_update_target", 1, 0, 1, &[]),
                site("drive_relay_request_update", 2, 0, 2, &[]),
            ],
        );
    }

    /// The masking the pins rely on: comments, literals and test modules do
    /// not count, and production code after a `mod tests;` does.
    #[test]
    fn the_pins_read_code_only() {
        let src = r#"
fn a() {
    // x.closest_potentially_hosting(DecisionLog::Unlogged, k)
    /* x.closest_potentially_hosting(DecisionLog::Unlogged, k) /* nested */ */
    let s = "closest_potentially_hosting(";
    let c = '{';
    y.closest_potentially_hosting(DecisionLog::Joinable(OpType::Get), k); // record_bypass(
}
#[cfg(test)]
mod tests;
#[cfg(test)]
mod more {
    fn b() { z.closest_potentially_hosting(DecisionLog::Unlogged, k); }
}
fn c<'a>(x: &'a str) { record_bypass(o, l, p, UncapturedReason::TerminalConsult); }
"#;
        let code = squash(&production(src));
        assert_eq!(code.matches(SELECTION).count(), 1);
        assert_eq!(code.matches(UNLOGGED).count(), 0);
        assert_eq!(joinable_for(&code, "Get"), 1);
        assert_eq!(
            code.matches(BYPASS).count(),
            1,
            "code after `mod tests;` is production"
        );
        assert_eq!(fn_body(&production(src), "c").matches(BYPASS).count(), 1);
    }

    /// Literals that once mis-lexed, each followed by a brace and a site that
    /// must still count; and a turbofish call.
    #[test]
    fn the_pin_lexer_handles_awkward_literals_and_turbofish() {
        let src = r##"
fn a() {
    let q = ['\'','{'];
    let arrow = ['→','{'];
    let esc = '\u{7d}';
    let raw = br"\";
    let craw = cr#"\"#;
    let brace = "}";
    x.k_closest_potentially_hosting::<ContractInstanceId>(DecisionLog::Unlogged, k, s, 1);
}
"##;
        let code = production(src);
        assert_eq!(fn_body(&code, "a").matches(SELECTION).count(), 1);
        assert_eq!(squash(&code).matches(UNLOGGED).count(), 1);
    }

    #[test]
    #[should_panic(expected = "pin lexer: unterminated string")]
    fn the_pin_lexer_fails_closed_on_an_unterminated_string() {
        let _ = mask("fn a() { let s = \"never closed; }");
    }

    #[test]
    #[should_panic(expected = "pin lexer: unterminated raw string")]
    fn the_pin_lexer_fails_closed_on_an_unterminated_raw_string() {
        let _ = mask("fn a() { let s = br#\"never closed; }");
    }

    #[test]
    #[should_panic(expected = "pin lexer: unterminated block comment")]
    fn the_pin_lexer_fails_closed_on_an_unterminated_block_comment() {
        let _ = mask("fn a() { /* never closed /* nested */ }");
    }

    #[test]
    #[should_panic(expected = "pin lexer: unterminated char literal")]
    fn the_pin_lexer_fails_closed_on_an_unterminated_char_literal() {
        let _ = mask("fn a() { let c = '\\n; }");
    }

    #[test]
    #[should_panic(expected = "pin lexer: unbalanced braces")]
    fn the_pin_lexer_fails_closed_on_unbalanced_braces() {
        let _ = production("fn a() { if x { }");
    }
}

#[cfg(test)]
mod admit_hosted_contract_tests {
    use super::*;
    use crate::operations::route_attempt::driver_test_support::{
        op_manager_with_peers_and_store, op_manager_with_peers_and_store_on, set_stored_contract,
    };

    /// #4735 / #5780 / #6636: direct behavioral verification of the shared
    /// `admit_hosted_contract` chokepoint:
    /// 1. Declined `Offer` returns `admitted == false` without evicting subscribed
    ///    incumbents or modifying `InterestManager`.
    /// 2. `mark_local_client = true` sets `local_client_access` and forms a host.
    /// 3. Unconditional eviction of a subscribed incumbent runs
    ///    `evicted_in_use_teardown` against `InterestManager`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn admit_hosted_contract_enforces_offer_local_mark_and_teardown() {
        let node_id = "admit-chokepoint-behavior";
        let (op_manager, _rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(node_id, 1).await;
        op_manager.ring.set_hosting_budget_for_test(64);

        let sub_c = crate::operations::test_utils::make_test_contract(b"admit-sub-incumbent");
        let sub_key = sub_c.key();
        let offer_c = crate::operations::test_utils::make_test_contract(b"admit-offer-newcomer");
        let offer_key = offer_c.key();
        let uncond_c = crate::operations::test_utils::make_test_contract(b"admit-uncond-newcomer");
        let uncond_key = uncond_c.key();

        // 1. Admit `sub_key` with `mark_local_client = true` and a local subscription.
        let client_id = crate::client_events::ClientId::next();
        op_manager
            .ring
            .add_client_subscription(sub_key.id(), client_id);
        let first = admit_hosted_contract(
            &op_manager,
            sub_key,
            64,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::ClientGet,
            crate::ring::DemandOrigin::ClientGet,
            crate::ring::AdmissionPolicy::Unconditional,
            true,
            true,
            false,
            false,
        )
        .await;
        assert!(first.admitted && first.is_new && first.forms_host);
        assert!(op_manager.ring.is_hosting_contract(&sub_key));
        assert!(
            op_manager
                .ring
                .hosted_entry_for_test(&sub_key)
                .unwrap()
                .local_client_access
        );
        assert!(op_manager.interest_manager.has_local_interest(&sub_key));

        // 2. Passive `Offer` cannot displace subscribed `sub_key`.
        let declined = admit_hosted_contract(
            &op_manager,
            offer_key,
            64,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::TransitGet,
            crate::ring::DemandOrigin::TransitGet,
            crate::ring::AdmissionPolicy::Offer,
            false,
            true,
            false,
            true,
        )
        .await;
        assert!(!declined.admitted);
        assert!(!declined.is_new);
        assert!(!declined.forms_host);
        assert!(op_manager.ring.is_hosting_contract(&sub_key));
        assert!(!op_manager.ring.is_hosting_contract(&offer_key));

        // 3. `verify_code_on_rehost = true` with code present on disk forms host,
        //    and unconditional eviction tears down `sub_key` in `InterestManager`.
        *store.lock() = Some((
            uncond_key,
            freenet_stdlib::prelude::WrappedState::new(vec![1u8; 64]),
        ));
        set_stored_contract(node_id, Some(uncond_c));
        let admitted = admit_hosted_contract(
            &op_manager,
            uncond_key,
            64,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::ClientGet,
            crate::ring::DemandOrigin::ClientGet,
            crate::ring::AdmissionPolicy::Unconditional,
            false,
            false,
            true,
            false,
        )
        .await;
        assert!(admitted.admitted && admitted.is_new && admitted.forms_host);
        assert!(!op_manager.ring.is_hosting_contract(&sub_key));
        assert!(
            !op_manager.interest_manager.has_local_interest(&sub_key),
            "evicted subscribed incumbent must have local interest torn down"
        );
        assert!(op_manager.ring.is_hosting_contract(&uncond_key));
    }

    /// A hosted contract whose host formation never ran (its code was missing
    /// when it was admitted) forms a host on the later PUT that stores it, and
    /// a formed host does not form again unless it lost a half.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_hosted_contract_forms_a_host_once_when_its_code_arrives() {
        let node_id = "admit-late-code";
        let (op_manager, _rx, _peers, _guards, store) =
            op_manager_with_peers_and_store(node_id, 1).await;
        let code = crate::operations::test_utils::make_test_contract(b"admit-late-code");
        let key = code.key();
        *store.lock() = Some((
            key,
            freenet_stdlib::prelude::WrappedState::new(vec![1u8; 8]),
        ));
        let access = async |access_type, persisted: bool| {
            admit_hosted_contract(
                &op_manager,
                key,
                8,
                access_type,
                crate::ring::HostingCause::Other,
                crate::ring::DemandOrigin::Other,
                crate::ring::AdmissionPolicy::Unconditional,
                false,
                persisted,
                !persisted,
                false,
            )
            .await
        };
        // Neither a local client's interest nor an advertisement (a SUBSCRIBE
        // sends one on its own) must pass for a formed host.
        op_manager.interest_manager.add_local_client(&key);
        let first = access(crate::ring::AccessType::Get, false).await;
        assert!(first.is_new && !first.forms_host);
        assert!(!op_manager.neighbor_hosting.is_hosted_locally(&key));
        announce_contract_hosted(&op_manager, &key).await;
        let codeless = access(crate::ring::AccessType::Get, false).await;
        assert!(!codeless.is_new && !codeless.forms_host);

        set_stored_contract(node_id, Some(code));
        let restored = access(crate::ring::AccessType::Put, true).await;
        assert!(!restored.is_new && restored.forms_host);
        assert!(host_is_formed(&op_manager, &key));

        let refresh = access(crate::ring::AccessType::Get, false).await;
        assert!(refresh.admitted && !refresh.forms_host, "formed only once");

        // Registered but no longer advertised is not formed either.
        let retraction = op_manager.neighbor_hosting.on_contract_unhosted(&key);
        assert!(retraction.is_some());
        let healed = access(crate::ring::AccessType::Get, false).await;
        assert!(healed.forms_host && host_is_formed(&op_manager, &key));
    }

    /// A contract evicted and re-hosted without its code while its formation
    /// waits on the announce is not registered: the eviction retracted the
    /// advertisement, and a registered contract would be served locally and
    /// never fetch its code.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_formation_whose_advertisement_was_retracted_registers_nothing() {
        let (op_manager, _rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store_on("admit-retracted", 1, Some(1)).await;
        let key = crate::operations::test_utils::make_test_contract(b"admit-retracted").key();
        op_manager.ring.host_contract(
            key,
            8,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::Other,
        );
        // Nothing drains the event loop channel. Fill it so the announce waits.
        let sender = op_manager.to_event_listener.notifications_sender();
        while sender
            .try_send(either::Either::Right(
                crate::message::NodeEvent::TransactionCompleted(
                    crate::message::Transaction::new::<crate::operations::get::GetMsg>(),
                ),
            ))
            .is_ok()
        {}

        let formation = complete_host_formation(&op_manager, key, Vec::new());
        tokio::pin!(formation);
        assert!(futures::poll!(formation.as_mut()).is_pending());
        assert!(op_manager.neighbor_hosting.is_hosted_locally(&key));
        let retraction = op_manager.neighbor_hosting.on_contract_unhosted(&key);
        assert!(retraction.is_some());
        formation.await;

        assert!(op_manager.ring.is_hosting_contract(&key));
        assert!(!op_manager.interest_manager.is_registered_host(&key));
    }
}
