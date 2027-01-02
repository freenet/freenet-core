//! Task-per-transaction UPDATE drivers.
//!
//! UPDATE is fire-and-forget end-to-end: the originator applies the
//! update locally, sends a `RequestUpdate` to a remote peer or holds it
//! back while `verify_soon` checks the fan-out, and delivers the result
//! to the client without awaiting a response; no retry loop. One wait: a
//! client UPDATE on a node that lacks
//! the contract awaits the originator auto-fetch (up to
//! `ORIGINATOR_AUTO_FETCH_WAIT`) and applies once more (#5809).
//!
//! Drivers use [`OpManager::send_client_result`] (which emits
//! [`NodeEvent::TransactionCompleted`] for `tx_to_client` and
//! `pending_op_results` cleanup) and never push state into a
//! `OpManager.ops.*` DashMap.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use either::Either;
use freenet_stdlib::client_api::{ContractResponse, ErrorKind, HostResponse};
use freenet_stdlib::prelude::*;

use crate::client_events::HostResult;
use crate::config::{GlobalExecutor, GlobalRng};
use crate::contract::{ContractHandlerEvent, StoreResponse, UpdateInput};
use crate::message::{DeltaOrFullState, InterestMessage, NetMessage, NodeEvent, Transaction};
use crate::node::OpManager;
use crate::operations::OpError;
use crate::operations::bootstrap::bootstrap_gateway_target;
use crate::ring::interest::RESYNC_REQUEST_MIN_INTERVAL;
use crate::ring::{PeerKeyLocation, RingError};
use crate::tracing::{NetEventLog, OperationFailure, state_hash_full};

use super::{
    AutoFetchReason, BroadcastStreamingPayload, UpdateExecution, UpdateMsg, UpdateStreamingPayload,
};
use crate::transport::StreamId;

/// Counter: number of times `start_relay_request_update` or
/// `start_relay_broadcast_to` was invoked. Incremented under
/// test/testing feature only; used by structural pin tests to prove
/// the dispatch gate routes fresh inbound traffic through the
/// driver.
#[cfg(any(test, feature = "testing"))]
pub static RELAY_UPDATE_DRIVER_CALL_COUNT: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Counter: relay UPDATE drivers currently in flight. Decremented in the
/// RAII guard on driver exit. Diagnostic for `FREENET_MEMORY_STATS`.
pub static RELAY_UPDATE_INFLIGHT: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Counter: total relay UPDATE drivers ever spawned on this node.
pub static RELAY_UPDATE_SPAWNED_TOTAL: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Counter: total relay UPDATE drivers that exited (any path).
pub static RELAY_UPDATE_COMPLETED_TOTAL: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Counter: number of duplicate inbound `RequestUpdate` /
/// `BroadcastTo` Requests rejected by the per-node dedup gate.
pub static RELAY_UPDATE_DEDUP_REJECTS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

// ── Streaming relay UPDATE counters ──────────────────────────────────────
//
// Separate from the non-streaming `RELAY_UPDATE_*` counters so
// operators can ramp-compare observability between the two. The tx
// dedup set (`active_relay_update_txs`) and
// `RELAY_UPDATE_DEDUP_REJECTS` are shared.

/// Counter: number of times `start_relay_request_update_streaming` or
/// `start_relay_broadcast_to_streaming` was invoked. Used by dispatch
/// gate pin tests to prove streaming relays route through the
/// driver rather than `handle_op_request`.
#[cfg(any(test, feature = "testing"))]
pub static RELAY_UPDATE_STREAMING_DRIVER_CALL_COUNT: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Counter: streaming relay UPDATE drivers currently in flight.
pub static RELAY_UPDATE_STREAMING_INFLIGHT: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Counter: total streaming relay UPDATE drivers ever spawned on this
/// node.
pub static RELAY_UPDATE_STREAMING_SPAWNED_TOTAL: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Counter: total streaming relay UPDATE drivers that exited.
pub static RELAY_UPDATE_STREAMING_COMPLETED_TOTAL: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Start a client-initiated UPDATE, returning as soon as the task has been
/// spawned (mirrors legacy `request_update` timing).
///
/// The caller must have already registered a result waiter for `client_tx`
/// via `op_manager.ch_outbound.waiting_for_transaction_result`. This
/// function does NOT touch the waiter; it only drives the local merge +
/// optional network forward and publishes the terminal result to
/// `result_router_tx` keyed by `client_tx`.
pub(crate) async fn start_client_update(
    op_manager: Arc<OpManager>,
    client_tx: Transaction,
    key: ContractKey,
    update_data: UpdateData<'static>,
    related_contracts: RelatedContracts<'static>,
) -> Result<Transaction, OpError> {
    // Phase 7 egress self-block (#4300): refuse to originate an UPDATE
    // for a contract this node has banned, BEFORE spawning the driver.
    // This covers the client-originated UPDATE path; the delegate-driven
    // broadcast fan-out is gated separately at `handle_broadcast_state_change`
    // in p2p_protoc.rs. Mirrors the receive-side `UpdateMsg::*` drop in
    // node.rs (PR #4299). The client gets a typed `ContractBanned` error.
    crate::operations::reject_if_contract_banned(&op_manager, key.id())?;

    tracing::debug!(
        tx = %client_tx,
        contract = %key,
        "update: spawning client-initiated task"
    );

    // Spawn the driver. Same fire-and-forget rationale as PUT's
    // `start_client_put` — failures are delivered to the client via
    // `result_router_tx`, not via this function's return value.
    //
    // Not registered with `BackgroundTaskMonitor`: per-transaction task
    // that terminates via happy path or infra error.
    //
    // Amplification ceiling: the client_events.rs UPDATE handler allocates
    // one task per client UPDATE request. Client request rate is bounded by
    // the WS connection handler's backpressure.
    // Atomic admission gate + counter bump (closes the drain race
    // window). See `OpManager::admit_client_op` for the race
    // analysis. The guard is held by the driver task for its
    // lifetime so `ShutdownHandle::shutdown` waits for in-flight
    // client UPDATEs before tearing down peer connections.
    let inflight_guard = match op_manager.admit_client_op() {
        Some(g) => g,
        None => return Err(OpError::NodeShuttingDown),
    };
    GlobalExecutor::spawn(async move {
        let _inflight_guard = inflight_guard;
        run_client_update(op_manager, client_tx, key, update_data, related_contracts).await;
    });

    Ok(client_tx)
}

async fn run_client_update(
    op_manager: Arc<OpManager>,
    client_tx: Transaction,
    key: ContractKey,
    update_data: UpdateData<'static>,
    related_contracts: RelatedContracts<'static>,
) {
    let outcome = drive_client_update(&op_manager, client_tx, key, update_data, related_contracts)
        .await
        .unwrap_or_else(DriverOutcome::InfrastructureError);
    deliver_outcome(&op_manager, client_tx, outcome);
}

enum DriverOutcome {
    /// The driver produced a `HostResult` that must be published via
    /// `send_client_result`.
    Publish(HostResult),
    /// A genuine infrastructure failure escaped the driver.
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

/// The first of `advertised`, neighbours that say they host `key`, to send a
/// client's update to: a ring peer, so never a leaf (#7074), and not
/// `sender_addr`.
pub(crate) fn advertised_update_target(
    op_manager: &OpManager,
    key: &ContractKey,
    advertised: &[crate::transport::TransportPublicKey],
    sender_addr: SocketAddr,
) -> Option<PeerKeyLocation> {
    advertised.iter().find_map(|pub_key| {
        let peer = op_manager
            .ring
            .connection_manager
            .get_ring_peer_by_pub_key(pub_key);
        if peer.is_none() {
            tracing::debug!(
                %key,
                peer = %pub_key,
                "update: proximity cache neighbor not connected, trying next"
            );
        }
        peer.filter(|peer| peer.socket_addr() != Some(sender_addr))
    })
}

/// Where a client's write to one contract is requested, beside this node's own
/// fan-out.
struct RequestTarget {
    peer: PeerKeyLocation,
    /// `peer` says it hosts the contract, so it is a fan-out target too.
    advertised: bool,
}

/// The peer to request a client's write to `key` from: a neighbour that says it
/// hosts the contract, else the closest peer that may, else a configured gateway.
fn client_update_target(
    op_manager: &OpManager,
    key: &ContractKey,
    sender_addr: SocketAddr,
) -> Option<RequestTarget> {
    let proximity_neighbors: Vec<_> = op_manager.neighbor_hosting.neighbors_with_contract(key);

    if let Some(peer) = advertised_update_target(op_manager, key, &proximity_neighbors, sender_addr)
    {
        tracing::debug!(
            %key,
            target = ?peer.socket_addr(),
            proximity_neighbors_found = proximity_neighbors.len(),
            "update: using proximity cache neighbor as target"
        );
        return Some(RequestTarget {
            peer,
            advertised: true,
        });
    }
    op_manager
        .ring
        .closest_potentially_hosting(
            crate::router::dataset::DecisionLog::Unlogged,
            key,
            [sender_addr].as_slice(),
        )
        // Bootstrap fallback (#4361 / #4365): with an empty ring there
        // is no routing candidate, so route the UPDATE via a configured
        // gateway instead of handling it locally. In the hosting case
        // the remote-target branch applies the update locally and
        // forwards it to the gateway, so it actually propagates instead
        // of broadcasting to an empty ring. In the not-hosting case the
        // local apply fails with missing params and the client is asked
        // to retry: the originator auto-fetch (#5809) needs the target
        // in the connection manager, which a node with an empty ring
        // usually lacks. Still better than the flat NoHostingPeers a
        // fresh node would otherwise hit.
        .or_else(|| {
            bootstrap_gateway_target(op_manager, |addr| addr == sender_addr).map(
                |(gateway, gateway_addr)| {
                    tracing::info!(
                        %key,
                        gateway = %gateway_addr,
                        "update: ring empty, target falls back to configured gateway"
                    );
                    gateway
                },
            )
        })
        .map(|peer| RequestTarget {
            peer,
            advertised: false,
        })
}

/// Ask `target` to apply a client's write: send it `state`, the whole state
/// after the merge. Never the client's delta: the target may hold no state to
/// apply it to, and receivers of every version merge the value as a full state.
async fn send_update_request(
    op_manager: &OpManager,
    tx: Transaction,
    key: ContractKey,
    target: PeerKeyLocation,
    target_addr: SocketAddr,
    related_contracts: RelatedContracts<'static>,
    state: WrappedState,
) -> Result<(), OpError> {
    // Emit telemetry: UPDATE request initiated (mirrors legacy line 2047)
    if let Some(event) = NetEventLog::update_request(&tx, &op_manager.ring, key, target) {
        op_manager.ring.register_events(Either::Left(event)).await;
    }

    let msg = NetMessage::from(UpdateMsg::RequestUpdate {
        id: tx,
        key,
        related_contracts,
        value: state,
    });

    // Record our own request as relayed here, so a routing cycle that
    // brings it back to this node ends here instead of being relayed
    // once more (#3911). The return value is irrelevant: `tx` is fresh.
    let _ = op_manager
        .recent_relay_update_requests
        .first_sighting(tx, op_manager.ring.time_source.now());

    // Fire-and-forget send to target peer. The test seam for the #6143
    // failure class swallows it too: it is an inline message from the
    // originator, the class that node lost.
    if super::inline_leg_fault_injection::inline_leg_fate(op_manager, &key)
        == super::inline_leg_fault_injection::LegFate::Send
    {
        let mut ctx = op_manager.op_ctx(tx);
        ctx.send_fire_and_forget(target_addr, msg).await?;
    }

    // No release_pending_op_slot call: `send_fire_and_forget` leaves no slot.
    Ok(())
}

/// Late requests sent at a time. Bounds the states in memory when many contracts
/// are due at once, without one slow contract holding up all the others.
const MAX_LATE_REQUESTS_AT_ONCE: usize = 4;

/// Send the requests that `verify_soon` held back and whose target did not
/// confirm the write (see `VerifySoon::owe_request`).
pub(super) async fn send_owed_requests(op_manager: Arc<OpManager>, keys: Vec<ContractKey>) {
    use super::propagation_stats::{PropagationEvent, record_propagation_event};
    use futures::StreamExt;
    let op_manager = &op_manager;
    futures::stream::iter(keys)
        .for_each_concurrent(MAX_LATE_REQUESTS_AT_ONCE, |key| async move {
            let event = match send_owed_request(op_manager, key).await {
                Ok(target) => {
                    tracing::info!(
                        contract = %key,
                        %target,
                        phase = "request_sent_late",
                        "update: a client's write was not confirmed, so the whole \
                         state was sent to one peer"
                    );
                    PropagationEvent::ClientRequestSentLate
                }
                Err(cause) => {
                    tracing::warn!(
                        contract = %key,
                        %cause,
                        phase = "request_late_failed",
                        "update: a client's write was not confirmed, and the whole \
                         state could not be sent to one peer"
                    );
                    PropagationEvent::ClientRequestLateFailed
                }
            };
            record_propagation_event(op_manager, key.id(), event);
        })
        .await;
}

/// Choose the target again and read the state again: both may have changed
/// since the write. Returns the address the request went to.
async fn send_owed_request(op_manager: &OpManager, key: ContractKey) -> Result<SocketAddr, String> {
    crate::operations::reject_if_contract_banned(op_manager, key.id())
        .map_err(|err| err.to_string())?;
    let sender_addr = op_manager
        .ring
        .connection_manager
        .peer_addr()
        .map_err(|err| err.to_string())?;
    let (target, target_addr) = client_update_target(op_manager, &key, sender_addr)
        .and_then(|target| {
            let addr = target.peer.socket_addr()?;
            Some((target.peer, addr))
        })
        .ok_or("no peer to send it to")?;
    // In the client lane, like the write itself: relay load must not refuse it.
    let state = match op_manager
        .notify_contract_handler_prioritized(
            ContractHandlerEvent::GetQuery {
                instance_id: *key.id(),
                return_contract_code: false,
            },
            crate::contract::Priority::ClientLocal,
        )
        .await
    {
        Ok(ContractHandlerEvent::GetResponse {
            response: Ok(StoreResponse {
                state: Some(state), ..
            }),
            ..
        }) => state,
        Ok(ContractHandlerEvent::GetResponse {
            response: Err(err), ..
        }) => return Err(format!("could not read the state: {err}")),
        Err(err) => return Err(format!("could not read the state: {err}")),
        Ok(_) => return Err("the contract is no longer stored here".into()),
    };
    let tx = Transaction::new::<UpdateMsg>();
    op_manager.ring.record_tx_start(tx);
    // No related contracts: receivers do not apply a relayed map.
    let sent = send_update_request(
        op_manager,
        tx,
        key,
        target,
        target_addr,
        RelatedContracts::default(),
        state,
    )
    .await;
    op_manager.completed(tx);
    sent.map_err(|err| err.to_string())?;
    Ok(target_addr)
}

async fn drive_client_update(
    op_manager: &OpManager,
    client_tx: Transaction,
    key: ContractKey,
    update_data: UpdateData<'static>,
    related_contracts: RelatedContracts<'static>,
) -> Result<DriverOutcome, OpError> {
    op_manager.ring.record_tx_start(client_tx);
    let sender_addr = op_manager.ring.connection_manager.peer_addr()?;

    // Whether this client update is a pure DELTA — the only convergence-proving
    // merge, per the strictly-delta-only backoff-reset rule (#4861). Captured
    // before `update_data` is moved into `update_contract` below; used to clear
    // the merge-failure backoff when a local client's delta recovers a contract
    // (#4864 review P2). A client full-state (State) update just replaces state
    // and proves nothing, so it does NOT reset.
    let is_delta_update = matches!(
        &update_data,
        UpdateData::Delta(_) | UpdateData::RelatedDelta { .. }
    );

    // --- Find target peer (proximity cache → ring routing) ---
    // Mirrors request_update's target selection at update.rs:1871-1995.

    let target = client_update_target(op_manager, &key, sender_addr);

    match target {
        None => {
            // --- No remote peers: handle locally ---
            tracing::debug!(
                tx = %client_tx,
                %key,
                "update: no remote peers, handling locally"
            );

            let is_hosting = op_manager.ring.is_hosting_contract(&key);
            if !is_hosting {
                tracing::error!(
                    contract = %key,
                    phase = "error",
                    "update: cannot update contract on isolated node — not hosted"
                );
                return Err(OpError::RingError(RingError::NoHostingPeers(*key.id())));
            }

            // No remote target → no peer to auto-fetch from. If
            // `is_hosting_contract` reports true but `state_store`
            // doesn't have params, that's an internal inconsistency
            // (the ring's hosting registry is the announce/subscribe
            // layer, not the executor's StateStore — they CAN
            // diverge if a hosting announcement races with state
            // eviction). Surface the missing-params case explicitly
            // so operators can correlate the inconsistency, instead
            // of letting it bubble as an opaque OpError.
            let UpdateExecution { value: _, changed } = match super::update_contract(
                op_manager,
                key,
                update_data,
                related_contracts,
                crate::contract::Priority::ClientLocal,
                crate::node::ApplyOrigin::ClientLocal,
                // #5147: no upstream sender, so nothing is covered. An EMPTY
                // registration is not the same as no registration — it collapses
                // any concurrent relayed coverage for this contract, so a local
                // update is never suppressed against someone else's target list.
                crate::ring::broadcast_coverage::BroadcastOrigin::local(),
            )
            .await
            {
                Ok(execution) => {
                    // A successful client-local DELTA merge proves the contract's
                    // merge works now — clear any merge-failure backoff so inbound
                    // broadcasts resume (#4864 review P2, delta-only).
                    if is_delta_update {
                        // Contract-wide clear only when the state advanced
                        // (execution.changed) — a no-op client delta must not
                        // wipe a live Timeout quarantine (#4864 round-4).
                        op_manager
                            .ring
                            .merge_backoff
                            .record_success_local(key.id(), execution.changed);
                    } else if execution.changed {
                        // #4864 round-9 item 3: a CHANGED client FULL-STATE apply
                        // advances the state, invalidating the failed-payload MEMO's
                        // premise — clear ONLY the memo (mirrors the relay + streaming
                        // + resync paths). NOT a backoff reset (fork-flip no-reset
                        // doctrine holds); gated on execution.changed.
                        op_manager
                            .ring
                            .merge_backoff
                            .invalidate_payload_memo(key.id());
                    }
                    execution
                }
                Err(err) if err.is_missing_contract_parameters() => {
                    tracing::error!(
                        tx = %client_tx,
                        contract = %key,
                        error = %err,
                        phase = "ring_state_store_inconsistency",
                        "update: is_hosting_contract reports true \
                         but state_store has no params for this contract; cannot \
                         auto-fetch (no remote target) — the ring/state-store \
                         divergence must be repaired by a re-PUT or a manual \
                         seeding step (#4066)"
                    );
                    return Ok(DriverOutcome::Publish(Err(ErrorKind::OperationError {
                        cause: format!(
                            "originator hosts {key} per ring but local state_store \
                             is missing contract code/params; no remote peer \
                             available to auto-fetch from"
                        )
                        .into(),
                    }
                    .into())));
                }
                Err(err) => return Err(err),
            };

            if !changed {
                tracing::debug!(
                    tx = %client_tx,
                    %key,
                    "update: local update resulted in no change"
                );
            } else {
                tracing::debug!(
                    tx = %client_tx,
                    %key,
                    "update: local-only update complete"
                );
            }

            // BroadcastStateChange is emitted automatically by the executor
            // inside update_contract → commit_state_update.
            //
            // #4923: fetch the contract's REAL summary for the client
            // response — never the state relabeled as a summary. Fetched
            // AFTER the update committed, so under concurrency it may
            // describe a state slightly NEWER than the one this update
            // produced (another update can land between commit and
            // summarize). Harmless for consumers: the summary is an opaque
            // advisory snapshot of "current state after your update", not a
            // receipt for the exact merged bytes.
            let summary = super::contract_summary_or_empty(
                op_manager,
                key,
                crate::contract::Priority::ClientLocal,
            )
            .await;
            let host_result: HostResult = Ok(HostResponse::ContractResponse(
                ContractResponse::UpdateResponse { key, summary },
            ));
            Ok(DriverOutcome::Publish(host_result))
        }

        Some(target) => {
            // --- Remote target: apply locally then forward ---
            let RequestTarget {
                peer: target,
                advertised,
            } = target;
            let target_addr = match target.socket_addr() {
                Some(addr) => addr,
                None => {
                    tracing::error!(
                        tx = %client_tx,
                        %key,
                        target_pub_key = %target.pub_key(),
                        "update: target peer has no socket address"
                    );
                    return Err(OpError::RingError(RingError::NoHostingPeers(*key.id())));
                }
            };

            tracing::debug!(
                tx = %client_tx,
                %key,
                target_peer = %target_addr,
                "update: applying locally before forwarding"
            );

            let apply_locally = || {
                super::update_contract(
                    op_manager,
                    key,
                    update_data.clone(),
                    related_contracts.clone(),
                    crate::contract::Priority::ClientLocal,
                    crate::node::ApplyOrigin::ClientLocal,
                    // #5147: no upstream sender, so nothing is covered. An EMPTY
                    // registration is not the same as no registration — it collapses
                    // any concurrent relayed coverage for this contract, so a local
                    // update is never suppressed against someone else's target list.
                    crate::ring::broadcast_coverage::BroadcastOrigin::local(),
                )
            };

            let local_apply = match apply_locally().await {
                // The wire format `UpdateMsg::RequestUpdate.value:
                // WrappedState` carries a post-merge full state, so this
                // branch must produce one before forwarding. "Missing contract
                // parameters" from `runtime.rs::get_params` means the local
                // `state_store` has no entry for this contract: the originator
                // never PUT/GET'd it, or held it and evicted it (#5809: on a
                // gateway at its hosting cap, a contract a local client keeps
                // updating without subscribing is evicted between updates).
                //
                // Self-heal by fetching it from the target peer chosen by
                // proximity / ring routing for this contract key, WAIT for the
                // fetch, and apply the client's update once more. Before #5809
                // the fetch ran in the background and the client was told to
                // retry; clients that do not retry lost the update (on a
                // nova gateway 7% of client UPDATEs failed this way, and 78%
                // of those saw no further UPDATE of the contract within 2 min).
                //
                // Why `target_addr` and not some other peer: the auto-fetch
                // is a directed sub-op GET targeting a SocketAddr, and
                // `target_addr` is the only addr we have at this site that the
                // routing layer just confirmed is reachable AND closer to the
                // key than we are. It may not host the contract directly, but
                // its own proximity cache / closest_hosting routing is far
                // more likely to land on a hoster on the next hop than ours is.
                //
                // Discriminator is the NARROW
                // `is_missing_contract_parameters` predicate, NOT the
                // broader `!is_contract_exec_rejection`: an
                // `is_contract_exec_rejection`-negation also matches
                // `Deser` / `InvalidState` / `InvalidDelta` / `Other`
                // / `DoublePut` / `InvalidArrayLength` and storage
                // errors. Auto-fetching on a malformed-input or
                // disk-error case is wasted work and an
                // amplification vector (every malformed delta
                // triggers a wire-level GET). Skeptical-review
                // callout on PR #4072 #4 (#4066).
                Err(err) if err.is_missing_contract_parameters() => {
                    tracing::info!(
                        tx = %client_tx,
                        contract = %key,
                        target = %target_addr,
                        phase = "auto_fetch_originator",
                        "update: originator has no contract code/params for this \
                         contract; fetching it from the target before applying"
                    );
                    // Originator self-heal: a local client is waiting, so this
                    // is demand-driven and bypasses the #4473 phantom-interest
                    // gate (the Originator reason, Codex review on
                    // #4489). It shares the per-contract cooldown with every
                    // other auto-fetch, so it starts no fetch the background
                    // form would not have started.
                    let claim =
                        op_manager.try_auto_fetch_contract_for_originator(&key, target_addr);
                    let (fetch, claimed_at_ms) = match claim {
                        Some(claim) => (Some(claim.outcome), Some(claim.claimed_at_ms)),
                        None => (None, None),
                    };
                    let fetched = reapply_after_originator_fetch(
                        fetch,
                        ORIGINATOR_AUTO_FETCH_WAIT,
                        apply_locally,
                    )
                    .await;
                    match originator_fetch_answer(fetched) {
                        Ok(reapplied) => {
                            // The fetch delivered and the update applied, so
                            // there is no failing fetch for the 5-minute
                            // cooldown to throttle. Shorten it to the floor, or
                            // the next client UPDATE after another eviction
                            // inside the window gets no fetch (24% of the gw1
                            // failures in the #5809 sample). Not on a failed
                            // re-apply: a contract evicted again before it
                            // applied keeps the full cooldown, so a retrying
                            // client cannot drive a fetch/evict loop.
                            op_manager.finish_originator_fetch(
                                &key,
                                claimed_at_ms,
                                reapplied.is_ok(),
                            );
                            reapplied
                        }
                        Err(cause) => {
                            tracing::warn!(
                                tx = %client_tx,
                                contract = %key,
                                target = %target_addr,
                                cause = %cause,
                                phase = "auto_fetch_originator",
                                "update: could not get the contract before \
                                 applying; asking the client to retry"
                            );
                            return Ok(originator_missing_contract_outcome(
                                &key,
                                target_addr,
                                &cause,
                            ));
                        }
                    }
                }
                other => other,
            };

            let UpdateExecution {
                value: updated_value,
                changed,
            } = match local_apply {
                Ok(execution) => {
                    // Successful client-local DELTA merge on the remote-target
                    // path clears the backoff too (#4864 review P2, delta-only).
                    if is_delta_update {
                        // Contract-wide clear only when the state advanced
                        // (execution.changed) — a no-op client delta must not
                        // wipe a live Timeout quarantine (#4864 round-4).
                        op_manager
                            .ring
                            .merge_backoff
                            .record_success_local(key.id(), execution.changed);
                    } else if execution.changed {
                        // #4864 round-9 item 3: a CHANGED client FULL-STATE apply on
                        // the remote-target path invalidates the failed-payload MEMO
                        // premise — clear ONLY the memo (mirrors the other paths).
                        // NOT a backoff reset; gated on execution.changed.
                        op_manager
                            .ring
                            .merge_backoff
                            .invalidate_payload_memo(key.id());
                    }
                    execution
                }
                // The fetch landed but the contract was gone again by the
                // re-apply (evicted in between; a gateway at its hosting cap
                // can evict a fresh Tier-0 copy within a second). Fetching
                // again here could loop against the same eviction, so answer
                // as before #5809. The cooldown keeps its full length here,
                // which bounds a retrying client to one fetch per 5 minutes.
                Err(err) if err.is_missing_contract_parameters() => {
                    tracing::warn!(
                        tx = %client_tx,
                        contract = %key,
                        error = %err,
                        target = %target_addr,
                        phase = "auto_fetch_originator",
                        "update: contract fetched but no longer held when the \
                         update was re-applied; asking the client to retry"
                    );
                    return Ok(originator_missing_contract_outcome(
                        &key,
                        target_addr,
                        "the contract was fetched but evicted again before the \
                         update was applied",
                    ));
                }
                Err(err) => {
                    // Transient load (queue full, scheduler timeout) logs at
                    // DEBUG; benign contract invalid-update rejections log at
                    // INFO; real WASM/storage faults keep ERROR.
                    log_client_update_local_apply_error(&client_tx, &key, &err);
                    return Err(err);
                }
            };

            // The fan-out carries this write to the peers that host the contract
            // as a delta, so the request, with the whole state attached, mostly
            // repeats it. Hold it back while `verify_soon` asks those peers; it
            // is sent if the target does not confirm the write.
            //
            // Sent now when that check may not cover the write or the request:
            // - the write changed nothing: there is no fan-out and no check;
            // - no ring neighbour advertises the contract: the target is one
            //   the fan-out does not reach;
            // - nobody here uses the contract: it can be evicted before the
            //   check ends (#5809), and then there is no state left to send;
            // - `verify_soon` has no first round about to start for it.
            use super::propagation_stats::{PropagationEvent, record_propagation_event};
            if changed
                && advertised
                && op_manager.ring.contract_in_use(&key)
                && op_manager.verify_soon.owe_request(
                    &key,
                    crate::ring::PeerKey::from(target.pub_key().clone()),
                    op_manager.ring.time_source.now(),
                )
            {
                record_propagation_event(
                    op_manager,
                    key.id(),
                    PropagationEvent::ClientRequestDeferred,
                );
                tracing::debug!(
                    tx = %client_tx,
                    %key,
                    target_peer = %target_addr,
                    "update: request held back until the fan-out is checked"
                );
            } else {
                send_update_request(
                    op_manager,
                    client_tx,
                    key,
                    target,
                    target_addr,
                    related_contracts,
                    updated_value,
                )
                .await?;
                record_propagation_event(op_manager, key.id(), PropagationEvent::ClientRequestSent);
                tracing::debug!(
                    tx = %client_tx,
                    %key,
                    target_peer = %target_addr,
                    "update: forwarded to target, operation complete"
                );
            }

            // #4923: same as the local-only arm — fetch the contract's REAL
            // summary post-commit for the client response (may describe a
            // slightly newer state under concurrency; harmless, see the
            // local-only arm's comment).
            let summary = super::contract_summary_or_empty(
                op_manager,
                key,
                crate::contract::Priority::ClientLocal,
            )
            .await;
            let host_result: HostResult = Ok(HostResponse::ContractResponse(
                ContractResponse::UpdateResponse { key, summary },
            ));
            Ok(DriverOutcome::Publish(host_result))
        }
    }
}

/// How long a client UPDATE waits for the originator auto-fetch before it is
/// answered with "retry" (#5809). A healthy fetch takes well under a second
/// (50-180 ms on the nova gateways); the bound only matters when the target
/// cannot serve the contract and the sub-op GET walks its retries. It is kept
/// well below the default shutdown drain (`shutdown_drain_secs`, 30 s), so a
/// waiting UPDATE does not hold a restart for the whole drain. The stdlib
/// WebSocket client sets no per-request timeout, so a client sees a slower
/// answer rather than a dropped one.
pub(crate) const ORIGINATOR_AUTO_FETCH_WAIT: Duration = Duration::from_secs(15);

/// What became of the originator auto-fetch of a client UPDATE (#5809).
#[derive(Debug)]
pub(crate) enum OriginatorFetch<T> {
    /// No fetch was started: the contract's auto-fetch cooldown was held, or
    /// the target is no longer connected.
    NotStarted,
    /// The fetch ended without the contract (`NotFound` / infra error), or
    /// its task went away without answering.
    NotFetched(String),
    /// The fetch did not finish within the wait.
    TimedOut,
    /// The fetch stored the contract and the update was applied once more;
    /// this is that apply's result.
    Reapplied(T),
}

/// Wait up to `wait` for the originator auto-fetch, and when it stored the
/// contract, run the local apply once more. The re-apply runs only after a
/// `Found` outcome, which `drive_sub_op_get` sends after re-reading the state
/// from the local store. A fetch still running at the bound is detached, not
/// cancelled: it keeps priming the local store, its outcome is logged because
/// nobody receives it, and its cooldown slot stays at the full length.
pub(crate) async fn reapply_after_originator_fetch<T, Fut>(
    fetch: Option<
        tokio::sync::oneshot::Receiver<crate::operations::get::op_ctx_task::SubOpGetOutcome>,
    >,
    wait: Duration,
    reapply: impl FnOnce() -> Fut,
) -> OriginatorFetch<T>
where
    Fut: std::future::Future<Output = T>,
{
    use crate::operations::get::op_ctx_task::SubOpGetOutcome;

    let Some(fetch) = fetch else {
        return OriginatorFetch::NotStarted;
    };
    match tokio::time::timeout(wait, fetch).await {
        Ok(Ok(SubOpGetOutcome::Found(_))) => OriginatorFetch::Reapplied(reapply().await),
        Ok(Ok(SubOpGetOutcome::NotFound(cause))) => OriginatorFetch::NotFetched(cause),
        Ok(Ok(SubOpGetOutcome::Infra(err))) => OriginatorFetch::NotFetched(err.to_string()),
        Ok(Err(_closed)) => {
            OriginatorFetch::NotFetched("fetch task ended without an outcome".into())
        }
        Err(_elapsed) => OriginatorFetch::TimedOut,
    }
}

/// The re-apply's result, or why the update could not be applied (the cause
/// the client and the log are given). Every outcome but `Reapplied` ends the
/// client's UPDATE with a retryable error.
pub(crate) fn originator_fetch_answer<T>(fetched: OriginatorFetch<T>) -> Result<T, String> {
    match fetched {
        OriginatorFetch::Reapplied(reapplied) => Ok(reapplied),
        OriginatorFetch::NotStarted => Err("no fetch was started: another fetch of this \
             contract is in flight or ran recently, or the target is no longer connected"
            .into()),
        OriginatorFetch::TimedOut => Err(format!(
            "the fetch did not finish within {} s",
            ORIGINATOR_AUTO_FETCH_WAIT.as_secs()
        )),
        OriginatorFetch::NotFetched(cause) => Err(format!("the fetch failed: {cause}")),
    }
}

/// The client answer when the originator could not get the contract: a
/// retryable error naming why. A fetch that is still running keeps priming the
/// local store, so a retry usually succeeds.
fn originator_missing_contract_outcome(
    key: &ContractKey,
    target_addr: SocketAddr,
    cause: &str,
) -> DriverOutcome {
    DriverOutcome::Publish(Err(ErrorKind::OperationError {
        cause: format!(
            "originator missing contract code/params for {key} (fetching from \
             {target_addr}): {cause}; retry the update"
        )
        .into(),
    }
    .into()))
}

// --- Outcome delivery ---

/// Dashboard op_stats success classifier (issue #4010). Extracted so the
/// success/failure mapping per `DriverOutcome` variant has direct unit
/// coverage; `deliver_outcome` itself takes an `OpManager` which is
/// expensive to construct in tests.
fn classify_update_outcome_for_op_stats(outcome: &DriverOutcome) -> bool {
    matches!(outcome, DriverOutcome::Publish(Ok(_)))
}

fn log_client_update_local_apply_error(tx: &Transaction, key: &ContractKey, err: &OpError) {
    if err.is_contract_queue_full() {
        tracing::debug!(
            tx = %tx,
            contract = %key,
            error = %err,
            event = "queue_full",
            "update: per-contract queue saturated before forwarding"
        );
    } else if err.is_scheduler_timeout() {
        tracing::debug!(
            tx = %tx,
            contract = %key,
            error = %err,
            event = "scheduler_overloaded",
            "update: execution pool saturated before forwarding (transient)"
        );
    } else if err.is_invalid_update_rejection() {
        tracing::info!(
            tx = %tx,
            contract = %key,
            error = %err,
            event = "merge_rejected_invalid_update",
            "update: contract rejected incoming update before forwarding"
        );
    } else {
        tracing::error!(
            tx = %tx,
            contract = %key,
            error = %err,
            phase = "error",
            "update: failed to apply update locally before forwarding"
        );
    }
}

fn log_client_update_infrastructure_error(tx: &Transaction, err: &OpError) {
    if err.is_contract_queue_full() {
        tracing::debug!(
            tx = %tx,
            error = %err,
            event = "queue_full",
            "update: contract queue saturated; publishing client error"
        );
    } else if err.is_scheduler_timeout() {
        tracing::debug!(
            tx = %tx,
            error = %err,
            event = "scheduler_overloaded",
            "update: execution pool saturated; publishing client error"
        );
    } else if err.is_invalid_update_rejection() {
        tracing::info!(
            tx = %tx,
            error = %err,
            event = "merge_rejected_invalid_update",
            "update: contract rejected incoming update; publishing client error"
        );
    } else {
        tracing::warn!(
            tx = %tx,
            error = %err,
            "update: infrastructure error; publishing synthesized client error"
        );
    }
}

fn log_relay_update_driver_error(
    tx: &Transaction,
    key: &ContractKey,
    err: &OpError,
    phase: &'static str,
    msg: &'static str,
) {
    if err.is_contract_queue_full() {
        tracing::debug!(
            tx = %tx,
            %key,
            error = %err,
            phase,
            event = "queue_full",
            "{msg}"
        );
    } else if err.is_scheduler_timeout() {
        tracing::debug!(
            tx = %tx,
            %key,
            error = %err,
            phase,
            event = "scheduler_overloaded",
            "{msg}"
        );
    } else if err.is_invalid_update_rejection() {
        tracing::info!(
            tx = %tx,
            %key,
            error = %err,
            phase,
            event = "merge_rejected_invalid_update",
            "{msg}"
        );
    } else {
        tracing::warn!(
            tx = %tx,
            %key,
            error = %err,
            phase,
            "{msg}"
        );
    }
}

fn deliver_outcome(op_manager: &OpManager, client_tx: Transaction, outcome: DriverOutcome) {
    // Dashboard op_stats UPDATE counter (issue #4010). The legacy
    // `report_result` recording path is bypassed for driver
    // terminal replies (see `node::record_op_result` rustdoc), so
    // every terminal outcome must be recorded here.
    //
    // Sub-operation gate: defensive. Today UPDATE has no sub-operation
    // entry points (it's fire-and-forget at the originator), so
    // `client_tx.is_sub_operation()` is always false on this path. The
    // explicit gate matches SUBSCRIBE's pattern so a future change that
    // routes a sub-op tx through `run_client_update` doesn't silently
    // start inflating the user-facing dashboard counter.
    if !client_tx.is_sub_operation() {
        let success = classify_update_outcome_for_op_stats(&outcome);
        crate::node::network_status::record_op_result(
            crate::node::network_status::OpType::Update,
            success,
        );
    }

    // Clean up request router dedup, completed set, and live tx tracker BEFORE
    // publishing the client result. Publishing first opens a race where a client
    // receives UpdateResponse and immediately sends another UPDATE that coalesces
    // onto the already-finished transaction and hangs forever.
    op_manager.completed(client_tx);

    match outcome {
        DriverOutcome::Publish(result) => {
            // send_client_result handles both result_router_tx.try_send AND
            // NodeEvent::TransactionCompleted, fixing the legacy bug where
            // Path B (remote-target) skipped TransactionCompleted.
            op_manager.send_client_result(client_tx, result);
        }
        DriverOutcome::InfrastructureError(err) => {
            log_client_update_infrastructure_error(&client_tx, &err);
            let synthesized: HostResult = Err(ErrorKind::OperationError {
                cause: format!("UPDATE failed: {err}").into(),
            }
            .into());
            op_manager.send_client_result(client_tx, synthesized);
        }
    }
}

// ── Relay UPDATE drivers (non-streaming) ─────────────────────────────────────
//
// UPDATE has no end-to-end response, so the relay drivers are
// strictly fire-and-forget: they apply state changes locally (or
// forward once downstream) and exit. No `send_and_await`, no
// `pending_op_results` slot, no upstream reply.
//
// Amplifier audit (vs GET relay):
//   1. No retry loop at relay → no MAX_RELAY_RETRIES needed.
//   2. No fresh `attempt_tx` → forwarding reuses `incoming_tx`.
//   3. No `ForwardingAck` → never had one.
//   4. Per-node dedup gate (`active_relay_update_txs`) drops
//      duplicate inbound Requests for an in-flight tx.
//   5. `RequestUpdate*` carries no HTL, so a relay also remembers each
//      request tx it relayed for at least `recent_requests::RETENTION`
//      and drops one that returns, which ends a routing cycle (#3911).
//
// Migrated wire variants:
//   - `UpdateMsg::RequestUpdate` (non-streaming relay arm).
//   - `UpdateMsg::BroadcastTo`  (non-streaming relay arm:
//      `update.rs::process_message`, lines 595–825).
//
// UPDATE auto-fetch (`OpManager::try_auto_fetch_contract`)
// dispatches `get::op_ctx_task::start_targeted_sub_op_get` (a
// directed GET that pre-seeds the UPDATE sender as the first hop
// and falls back to `k_closest_potentially_hosting` for retries).

/// Spawn a relay driver for a fresh inbound `UpdateMsg::RequestUpdate`.
///
/// Caller-side gates (in `node.rs`): `source_addr.is_some()`. Per-node
/// dedup against concurrent inbound retries is enforced by
/// `OpManager.active_relay_update_txs` inside this driver.
///
/// Returns immediately after spawning. Driver publishes its own side
/// effects (local merge → BroadcastStateChange via the executor, OR a
/// single fire-and-forget downstream forward).
pub(crate) async fn start_relay_request_update(
    op_manager: Arc<OpManager>,
    incoming_tx: Transaction,
    key: ContractKey,
    related_contracts: RelatedContracts<'static>,
    value: WrappedState,
    sender_addr: SocketAddr,
) -> Result<(), OpError> {
    #[cfg(any(test, feature = "testing"))]
    RELAY_UPDATE_DRIVER_CALL_COUNT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);

    // Note: the per-(sender, contract) rate limit is applied at the wire
    // dispatch site in `node.rs`, before this driver, with a separate budget
    // per `UpdateClass`: the two `RequestUpdate*` opcodes share the Request
    // class and the six broadcast opcodes the Broadcast class.
    // Rejected messages never reach this driver.

    if request_already_relayed(&op_manager, incoming_tx, &key, sender_addr) {
        return Ok(());
    }

    if !op_manager.active_relay_update_txs.insert(incoming_tx) {
        RELAY_UPDATE_DEDUP_REJECTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        tracing::debug!(
            tx = %incoming_tx,
            %key,
            %sender_addr,
            phase = "relay_update_dedup_reject",
            "UPDATE relay: duplicate RequestUpdate for in-flight tx, dropping"
        );
        return Ok(());
    }

    // Relay driver permit (ANT-2026-K0YQ8CG4), held by the guard until the
    // driver exits. See `admit_relay_update` for what a refusal does.
    let Some(driver_permit) =
        admit_relay_update(&op_manager, incoming_tx, &key, sender_addr, false).await
    else {
        return Ok(());
    };

    // Routing/hosting attribution (Group C): count this as a genuine relayed
    // UPDATE (past the dedup gate — a deduped duplicate is not a relay).
    crate::node::network_status::record_relayed_update();

    tracing::debug!(
        tx = %incoming_tx,
        %key,
        %sender_addr,
        phase = "relay_update_request_start",
        "UPDATE relay: spawning RequestUpdate driver"
    );

    // Construct guard + bump counters BEFORE spawn so the dedup-set
    // entry is paired with a Drop even if the spawned future is dropped
    // before its first poll (executor shutdown, scheduling panic).
    // Without this, a pre-poll drop would permanently leak the
    // `active_relay_update_txs` entry — no TTL → permanent dedup
    // blind-spot for that tx.
    RELAY_UPDATE_INFLIGHT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    RELAY_UPDATE_SPAWNED_TOTAL.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let guard = RelayUpdateInflightGuard {
        op_manager: op_manager.clone(),
        incoming_tx,
        _driver_permit: driver_permit,
    };

    GlobalExecutor::spawn(run_relay_request_update(
        guard,
        op_manager,
        incoming_tx,
        key,
        related_contracts,
        value,
        sender_addr,
    ));
    Ok(())
}

/// Resolve an originator's target list against the peers we could ourselves
/// broadcast this contract to (#5147).
///
/// Resolves against `advertised_cohost_pub_keys` — the exact set
/// `get_broadcast_targets_update` draws from — rather than every connected
/// peer, so the work is proportional to the fan-out (median 16-17) instead of
/// the connection count, and a named peer we would never have targeted costs
/// nothing.
///
/// `tx` is the transaction the list arrived on. The hashes are seeded with it,
/// so resolving under any other transaction yields nothing; that is what stops
/// a list from being replayed onto a different broadcast.
///
/// # Both halves are behind the #5147 version gate, including the sender
///
/// The sender exclusion needs no wire change of its own — it is a decision
/// about our OWN fan-out — so it would ship unconditionally if left ungated.
/// It is gated anyway, and deliberately:
///
/// * It has the same unsafe shape as the target list. Excluding the peer that
///   delivered a payload assumes it holds what we are about to send, and on a
///   merge path our post-merge state can be strictly newer than what it sent
///   us. That is the same assumption the target list makes, so it deserves the
///   same caution rather than inheriting the list's without its gate.
/// * Ungated, it would reach every peer on the floor release with none of the
///   machinery that makes the rest of this reviewable — no sim override, so no
///   simulation could turn it off to get a baseline, and no version floor, so
///   no staged rollout.
///
/// Gating on the SENDER's version is the coherent choice: if the peer that
/// delivered this payload predates the feature, we are in the legacy world
/// with it and behave toward it exactly as today. An unknown version fails
/// closed, which on a gateway link is the common case until #5161 deploys.
/// NOTE: `pub(crate)` rather than private, and deliberately NOT reached through
/// a test-only shim, so a unit test in `node::op_state_manager` drives the real
/// gate.
///
/// A test-gated item must not be introduced above this point in the file. The
/// source-scrape pins below slice production code with `production_source`,
/// which truncates the file at the first test-gate attribute, so an earlier one
/// silently hides every function after it from those pins — they then fail with
/// "could not find ...", or worse, pass vacuously. Note the attribute must not
/// be spelled out in prose here either: `production_source` matches the literal
/// text, so even a comment mentioning it truncates the slice. That is not
/// hypothetical; writing this warning the obvious way broke four pins.
pub(crate) fn resolve_covered_peers(
    op_manager: &OpManager,
    key: &ContractKey,
    tx: &Transaction,
    sender_addr: SocketAddr,
    covered: &crate::ring::broadcast_coverage::CoveredPeers,
) -> crate::ring::broadcast_coverage::BroadcastOrigin {
    // The two halves are gated SEPARATELY, and conflating them is what made the
    // whole feature inert. See `BroadcastOrigin::relayed_list_only`.
    //
    // The covered LIST is self-gating: it rides only on the V2 variants, so a
    // pre-floor sender hands us an empty one and suppresses nothing no matter
    // what we do here. Holding a populated list IS proof the sender supports the
    // feature — its own act, rather than our record of it.
    //
    // The sender EXCLUSION keeps the version gate — but as a ROLLOUT SWITCH,
    // not as wire or semantic safety, and it is worth being exact because the
    // obvious reading is wrong. Not sending a peer a message cannot break its
    // decoding, so there is no wire-compat exposure to fail closed against; and
    // the semantic worry (our post-merge state can be newer than what the
    // sender gave us) is version-INDEPENDENT — a post-floor sender has exactly
    // the same property, and that is the risk the list half accepts and the
    // multi-writer simulation validates. What the gate buys is a staged rollout
    // and a sim toggle, both of which are worth having on a change with this
    // blast radius.
    //
    // Consequence to keep in view: on an unknown-version link we honour the
    // sender's list while still echoing back to the sender itself — suppressing
    // legs that are only probably redundant, while keeping the one that is
    // certainly redundant. At the fleet median fan-out of 16-17 that is roughly
    // 6% of legs left on the table, on the gateway links that matter most,
    // until #5167 propagates.
    let resolved = if covered.is_empty() {
        std::collections::HashSet::new()
    } else {
        let candidates = op_manager.advertised_cohost_pub_keys(key);
        covered.resolve(tx, candidates.iter())
    };

    if op_manager
        .ring
        .connection_manager
        .supports_broadcast_target_list(sender_addr)
    {
        crate::ring::broadcast_coverage::BroadcastOrigin::relayed(sender_addr, resolved)
    } else {
        // Pre-floor or UNKNOWN sender version. Unknown is the common case, not a
        // corner: a node does not learn its gateway's version until #5167
        // propagates, and simulations ran with that ack gate OFF until #6552.
        // Gating the list on this lookup too discarded a claim the message in
        // hand had already proven honourable, which zeroed suppression on the
        // highest-degree links in production and entirely in simulation.
        crate::ring::broadcast_coverage::BroadcastOrigin::relayed_list_only(resolved)
    }
}

/// Spawn a relay driver for a fresh inbound `UpdateMsg::BroadcastTo`.
///
/// Same gates as `start_relay_request_update`. The driver applies the
/// broadcast payload locally (after dedup) and the executor's
/// `BroadcastStateChange` event fans out to other interested peers
/// automatically — the driver itself never sends `BroadcastTo`
/// downstream.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn start_relay_broadcast_to(
    op_manager: Arc<OpManager>,
    incoming_tx: Transaction,
    key: ContractKey,
    payload: DeltaOrFullState,
    sender_summary: super::SenderSummary,
    sender_addr: SocketAddr,
    // Peers the sender says it already delivered to (#5147). Empty for the
    // legacy `BroadcastTo`, which names none.
    covered: crate::ring::broadcast_coverage::CoveredPeers,
) -> Result<(), OpError> {
    #[cfg(any(test, feature = "testing"))]
    RELAY_UPDATE_DRIVER_CALL_COUNT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);

    if !op_manager.active_relay_update_txs.insert(incoming_tx) {
        RELAY_UPDATE_DEDUP_REJECTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        tracing::debug!(
            tx = %incoming_tx,
            %key,
            %sender_addr,
            phase = "relay_update_dedup_reject",
            "UPDATE relay: duplicate BroadcastTo for in-flight tx, dropping"
        );
        return Ok(());
    }

    // Relay driver permit (ANT-2026-K0YQ8CG4), held by the guard until the
    // driver exits. See `admit_relay_update` for what a refusal does.
    let Some(driver_permit) =
        admit_relay_update(&op_manager, incoming_tx, &key, sender_addr, true).await
    else {
        return Ok(());
    };

    // NOT counted in `relayed_updates_total`: BroadcastTo is update-mesh
    // fan-out to interested co-hosts, not a relayed UPDATE *request* toward the
    // key. Counting fan-out here would conflate relay volume with fan-out
    // volume (one update -> N broadcasts). See `record_relayed_update` doc.

    tracing::debug!(
        tx = %incoming_tx,
        %key,
        %sender_addr,
        phase = "relay_update_broadcast_start",
        "UPDATE relay: spawning BroadcastTo driver"
    );

    // See `start_relay_request_update` — guard pre-spawn closes the
    // pre-poll dedup-leak window.
    RELAY_UPDATE_INFLIGHT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    RELAY_UPDATE_SPAWNED_TOTAL.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let guard = RelayUpdateInflightGuard {
        op_manager: op_manager.clone(),
        incoming_tx,
        _driver_permit: driver_permit,
    };

    GlobalExecutor::spawn(run_relay_broadcast_to(
        guard,
        op_manager,
        incoming_tx,
        key,
        payload,
        sender_summary,
        sender_addr,
        covered,
    ));
    Ok(())
}

/// Take a relay driver permit for an inbound UPDATE from `sender_addr`
/// (ANT-2026-K0YQ8CG4): the per-source and node-wide bound every relay driver
/// takes. `None` when refused; the dedup entry is undone.
///
/// A refused BROADCAST needs a repair, for the reason written out at the
/// rate-limiter drop in `node.rs`: its sender already treats the change as
/// delivered. So it goes into the same throttled `ResyncRequest` repair,
/// behind the same gate (only for a contract this node holds). A refused
/// `RequestUpdate*` is not repaired, as at the rate limiter: UPDATE is
/// fire-and-forget, and the write reaches the mesh through the originator's
/// own apply and fan-out.
async fn admit_relay_update(
    op_manager: &Arc<OpManager>,
    incoming_tx: Transaction,
    key: &ContractKey,
    sender_addr: SocketAddr,
    broadcast: bool,
) -> Option<crate::operations::relay_admission::RelayDriverPermit> {
    match op_manager
        .relay_driver_admission
        .try_admit_logged(sender_addr, "update")
    {
        Ok(permit) => Some(permit),
        Err(_refusal) => {
            op_manager.active_relay_update_txs.remove(&incoming_tx);
            if broadcast && op_manager.ring.should_summarize_or_broadcast(key) {
                send_dropped_broadcast_resync_request(
                    op_manager,
                    *key,
                    sender_addr,
                    incoming_tx,
                    DroppedBroadcastReason::RelayAdmission,
                )
                .await;
            }
            None
        }
    }
}

/// Loop bound for routed UPDATE requests (#3911, ANT-2026-B9HNLA3P).
///
/// Returns `true`, and the caller drops the message, when this node has
/// already relayed a `RequestUpdate*` with this transaction id. The wire
/// variants carry no hops-to-live, so this node-local record is what ends a
/// request circling peers that do not host its contract. It must be checked
/// before `active_relay_update_txs`, whose entry is gone by the time a cycle
/// brings the request back. See [`super::recent_requests`].
fn request_already_relayed(
    op_manager: &OpManager,
    incoming_tx: Transaction,
    key: &ContractKey,
    sender_addr: SocketAddr,
) -> bool {
    let now = op_manager.ring.time_source.now();
    if op_manager
        .recent_relay_update_requests
        .first_sighting(incoming_tx, now)
    {
        return false;
    }
    let returned = op_manager.recent_relay_update_requests.returned_total();
    // Release-visible, but logarithmic in the drop count so a sustained
    // stream of returning requests does not become a log flood.
    if returned.is_power_of_two() {
        tracing::info!(
            tx = %incoming_tx,
            %key,
            %sender_addr,
            returned_total = returned,
            phase = "relay_update_request_returned",
            "UPDATE relay: request already relayed by this node, dropping"
        );
    } else {
        tracing::debug!(
            tx = %incoming_tx,
            %key,
            %sender_addr,
            phase = "relay_update_request_returned",
            "UPDATE relay: request already relayed by this node, dropping"
        );
    }
    true
}

/// RAII guard that decrements `RELAY_UPDATE_INFLIGHT`, bumps
/// `RELAY_UPDATE_COMPLETED_TOTAL`, and removes the driver's
/// `incoming_tx` from `active_relay_update_txs` on drop. Mirrors GET's
/// `RelayInflightGuard` pattern.
struct RelayUpdateInflightGuard {
    op_manager: Arc<OpManager>,
    incoming_tx: Transaction,
    /// Relay driver permit (ANT-2026-K0YQ8CG4), released with the guard.
    _driver_permit: crate::operations::relay_admission::RelayDriverPermit,
}

impl Drop for RelayUpdateInflightGuard {
    fn drop(&mut self) {
        self.op_manager
            .active_relay_update_txs
            .remove(&self.incoming_tx);
        RELAY_UPDATE_INFLIGHT.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        RELAY_UPDATE_COMPLETED_TOTAL.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

async fn run_relay_request_update(
    guard: RelayUpdateInflightGuard,
    op_manager: Arc<OpManager>,
    incoming_tx: Transaction,
    key: ContractKey,
    related_contracts: RelatedContracts<'static>,
    value: WrappedState,
    sender_addr: SocketAddr,
) {
    let _guard = guard;

    if let Err(err) = drive_relay_request_update(
        &op_manager,
        incoming_tx,
        key,
        related_contracts,
        value,
        sender_addr,
    )
    .await
    {
        log_relay_update_driver_error(
            &incoming_tx,
            &key,
            &err,
            "relay_update_request_error",
            "UPDATE relay: RequestUpdate driver returned error",
        );
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_relay_broadcast_to(
    guard: RelayUpdateInflightGuard,
    op_manager: Arc<OpManager>,
    incoming_tx: Transaction,
    key: ContractKey,
    payload: DeltaOrFullState,
    sender_summary: super::SenderSummary,
    sender_addr: SocketAddr,
    covered: crate::ring::broadcast_coverage::CoveredPeers,
) {
    let _guard = guard;

    if let Err(err) = drive_relay_broadcast_to(
        &op_manager,
        incoming_tx,
        key,
        payload,
        sender_summary,
        sender_addr,
        covered,
        false,
    )
    .await
    {
        log_relay_update_driver_error(
            &incoming_tx,
            &key,
            &err,
            "relay_update_broadcast_error",
            "UPDATE relay: BroadcastTo driver returned error",
        );
    }
}

/// Inner driver for `RequestUpdate`. Mirrors `update.rs:347-594`.
///
/// Decision tree:
///   - We host the contract → apply update locally; executor emits
///     `BroadcastStateChange` automatically. No downstream forward.
///   - We do NOT host the contract → forward `RequestUpdate` once to
///     `closest_potentially_hosting`. No retry, no upstream reply.
async fn drive_relay_request_update(
    op_manager: &OpManager,
    incoming_tx: Transaction,
    key: ContractKey,
    related_contracts: RelatedContracts<'static>,
    value: WrappedState,
    sender_addr: SocketAddr,
) -> Result<(), OpError> {
    let executing_addr = op_manager
        .ring
        .connection_manager
        .own_location()
        .socket_addr();
    tracing::debug!(
        tx = %incoming_tx,
        %key,
        executing_peer = ?executing_addr,
        request_sender = %sender_addr,
        "UPDATE relay: processing RequestUpdate"
    );

    // ── Step 1: do we host the contract locally? ──────────────────────────
    //
    // There's a TOCTOU between this lookup and the update_contract() call
    // below. A contract evicted in between is handled at the merge (#5809,
    // the `'local_apply` block): the request is forwarded instead.
    let state_before = match op_manager
        .notify_contract_handler(ContractHandlerEvent::GetQuery {
            instance_id: *key.id(),
            return_contract_code: false,
        })
        .await
    {
        Ok(ContractHandlerEvent::GetResponse {
            response: Ok(StoreResponse { state: Some(s), .. }),
            ..
        }) => Some(s),
        _ => None,
    };

    // `'local_apply` is left early (`break 'local_apply`) when the contract
    // is evicted between the gate below and the merge (#5809): the request
    // then takes the forward path, as it would have had the eviction landed
    // before the gate, instead of being dropped.
    'local_apply: {
        if state_before.is_some() && op_manager.ring.may_merge_relayed_update(&key) {
            // ── Local apply path ──────────────────────────────────────────────
            let hash_before = state_before.as_ref().map(state_hash_full);

            // Note: legacy comment at update.rs:402-406 — RequestUpdate sender
            // should NOT be excluded from broadcast. Sender is REQUESTING the
            // update and needs to receive the result via subscription.
            let UpdateExecution {
                value: updated_value,
                changed,
            } = match super::update_contract(
                op_manager,
                key,
                value.clone(),
                // A related-contract map received from a peer is forwarded onward
                // unchanged but not applied here.
                RelatedContracts::default(),
                crate::contract::Priority::NetworkRelay,
                crate::node::ApplyOrigin::NetworkRelay,
                // #5147: a `RequestUpdate` names no delivery targets (it is a
                // routed request, not a fan-out), so this apply attests to no
                // coverage. Registering empty is deliberate — see the two
                // client-local sites.
                crate::ring::broadcast_coverage::BroadcastOrigin::local(),
            )
            .await
            {
                Ok(exec) => exec,
                Err(OpError::RelayedApplyLostContract { .. }) => break 'local_apply,
                Err(err) => return Err(err),
            };

            let hash_after = Some(state_hash_full(&updated_value));

            // Telemetry: UPDATE succeeded at this peer (mirrors update.rs:428-444).
            if let Some(requester_pkl) = op_manager
                .ring
                .connection_manager
                .get_peer_by_addr(sender_addr)
            {
                if let Some(event) = NetEventLog::update_success(
                    &incoming_tx,
                    &op_manager.ring,
                    key,
                    requester_pkl,
                    hash_before,
                    hash_after,
                    Some(updated_value.len()),
                ) {
                    op_manager.ring.register_events(Either::Left(event)).await;
                }
            }

            if !changed {
                tracing::debug!(
                    tx = %incoming_tx,
                    %key,
                    "UPDATE relay: yielded no state change, skipping broadcast"
                );
            } else {
                tracing::debug!(
                    tx = %incoming_tx,
                    %key,
                    "UPDATE relay: RequestUpdate succeeded, state changed"
                );
            }
            // No `Finished`/`ReceivedRequest` bookkeeping: relay driver owns
            // its lifetime; BroadcastStateChange fans out automatically.
            return Ok(());
        }
    }

    // ── Forward path: contract not local ──────────────────────────────────
    let self_addr = op_manager.ring.connection_manager.peer_addr()?;
    let skip_list = vec![self_addr, sender_addr];

    let next_target = op_manager.ring.closest_potentially_hosting(
        crate::router::dataset::DecisionLog::Unlogged,
        &key,
        skip_list.as_slice(),
    );

    let forward_target = match next_target {
        Some(t) => t,
        None => {
            // Mirrors update.rs:560-590: no peers + no local contract.
            let candidates = op_manager
                .ring
                .k_closest_potentially_hosting(
                    crate::router::dataset::DecisionLog::Unlogged,
                    &key,
                    skip_list.as_slice(),
                    5,
                )
                .into_iter()
                .filter_map(|loc| loc.socket_addr())
                .map(|addr| format!("{:.8}", addr))
                .collect::<Vec<_>>();
            let connection_count = op_manager.ring.connection_manager.num_connections();
            tracing::error!(
                tx = %incoming_tx,
                contract = %key,
                ?candidates,
                connection_count,
                peer_addr = %sender_addr,
                phase = "error",
                "UPDATE relay: contract not local and no peers to forward to"
            );
            if let Some(event) = NetEventLog::update_failure(
                &incoming_tx,
                &op_manager.ring,
                key,
                OperationFailure::NoPeersAvailable,
            ) {
                op_manager.ring.register_events(Either::Left(event)).await;
            }
            return Err(OpError::RingError(RingError::NoHostingPeers(*key.id())));
        }
    };

    let forward_addr = match forward_target.socket_addr() {
        Some(addr) => addr,
        None => {
            tracing::error!(
                tx = %incoming_tx,
                %key,
                target_pub_key = %forward_target.pub_key(),
                "UPDATE relay: forward target has no socket address"
            );
            return Err(OpError::RingError(RingError::NoHostingPeers(*key.id())));
        }
    };

    tracing::debug!(
        tx = %incoming_tx,
        %key,
        next_peer = %forward_addr,
        "UPDATE relay: forwarding to peer that might have contract"
    );

    // Telemetry: relay forwarding update request.
    if let Some(event) =
        NetEventLog::update_request(&incoming_tx, &op_manager.ring, key, forward_target.clone())
    {
        op_manager.ring.register_events(Either::Left(event)).await;
    }

    // Forward downstream. We use the INCOMING tx (end-to-end preservation).
    //
    // Slice A scope: this driver only handles the inbound non-streaming
    // wire variant (the dispatch gate in node.rs filters out the
    // streaming sibling). On relay forward we re-emit the same
    // non-streaming variant regardless of payload size — the size-based
    // upgrade to the streaming sibling on forward (legacy
    // update.rs:518-535 checks `should_use_streaming`) is deferred to
    // slice B together with the streaming-variant migration.
    let request = NetMessage::from(UpdateMsg::RequestUpdate {
        id: incoming_tx,
        key,
        related_contracts,
        value,
    });

    let mut ctx = op_manager.op_ctx(incoming_tx);
    if let Err(err) = ctx.send_fire_and_forget(forward_addr, request).await {
        tracing::warn!(
            tx = %incoming_tx,
            %key,
            target = %forward_addr,
            error = %err,
            "UPDATE relay: forward send failed"
        );
        return Err(err);
    }

    Ok(())
}

/// Why an inbound broadcast was dropped, for
/// [`send_dropped_broadcast_resync_request`]'s telemetry.
///
/// The repair is identical for both — the sender's summary cache is poisoned
/// the same way either way — but the OPERATOR reading `resync_request_sent`
/// needs to tell them apart: a queue-full drop means this node's executor is
/// saturated, a rate-limited drop means the `(sender, contract)` pair exceeded
/// the dispatch budget in `crate::ring::update_rate_limit`. Those call for
/// different responses, so they must not share one label.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DroppedBroadcastReason {
    /// `ContractQueueFull` from the executor (#4857).
    QueueFull,
    /// Refused by the per-(sender, contract) UPDATE dispatch rate limiter
    /// in `node.rs` before any driver ran (#5510).
    RateLimited,
    /// Refused by the per-contract merge budget in `node.rs` before any
    /// driver ran (#6190).
    MergeBudget,
    /// Refused by the relay driver admission (`relay_admission`,
    /// ANT-2026-K0YQ8CG4) before any driver ran.
    RelayAdmission,
    /// The transport refused the broadcast's stream, for example because the
    /// sender's streams already waiting here fill its inbound allowance.
    StreamRefused,
}

impl DroppedBroadcastReason {
    /// Stable telemetry label. `"queue_full"` is preserved verbatim from the
    /// pre-#5510 log line so existing operator greps keep working.
    fn as_str(self) -> &'static str {
        match self {
            DroppedBroadcastReason::QueueFull => "queue_full",
            DroppedBroadcastReason::RateLimited => "rate_limited",
            DroppedBroadcastReason::MergeBudget => "merge_budget",
            DroppedBroadcastReason::RelayAdmission => "relay_admission",
            DroppedBroadcastReason::StreamRefused => "stream_refused",
        }
    }
}

/// On a DROPPED inbound broadcast, emit a RATE-LIMITED `ResyncRequest` to the
/// sender so it clears its poisoned summary cache of us and re-sends the change
/// it believes we already have (#4857, #5510).
///
/// Several distinct drops land here, and the reason they need the SAME repair is
/// the reason they are handled by one helper:
///
/// - `ContractQueueFull` at the executor (#4857) — the delta / full state
///   reached this node but was never applied.
/// - Refusal by the dispatch rate limiter in `node.rs` (#5510) — the payload
///   never even reached a driver.
/// - Refusal by the per-contract merge budget in `node.rs` (#6190), likewise
///   before any driver ran.
/// - Refusal of the broadcast's stream by the transport. The stream stays
///   charged to the sender until its merge ends, so a slow handler shows up
///   here as well as in its own queue.
///
/// `reason` distinguishes them in telemetry; see `DroppedBroadcastReason`.
///
/// Both are SILENT to the sender: it cached its own summary as ours on send-Ok
/// (`broadcast_queue.rs::record_delivery_to_interest`), so it believes we are
/// current and will never re-send the dropped change. Since #5464 the payload
/// is a true difference against that belief, so once the belief is wrong the
/// lost entries are excluded from every LATER delta too — the divergence is
/// permanent, not just delayed. Left unhealed, a rarely-changing field
/// (member_info, a ban, a config) diverges until the InterestSync heartbeat
/// happens to correct it, which is 300s at minimum and 40-75 min at field
/// shared-set sizes since #5238/#5346. An inbound `ResyncRequest` makes the
/// sender clear that cached summary (node.rs handler) and re-send full state.
///
/// The `ResyncRequest` this emits, and the `ResyncResponse` it provokes, both
/// ride `NetMessageV1::InterestSync` — NOT `NetMessageV1::Update` — so neither
/// is subject to the UPDATE dispatch rate limiter that caused the #5510 drop.
/// The repair therefore cannot be silenced by the condition it repairs. do NOT
/// move this repair onto an `Update` wire variant.
///
/// Issue #4251 suppressed this entirely because one request per dropped delta
/// amplifies into a full-state storm onto the same saturated queue (~40
/// ResyncRequests/sec on a hot contract). The rate limit
/// (`InterestManager::begin_resync_request`) bounds that to at most one
/// request per (contract, sender) per `RESYNC_REQUEST_MIN_INTERVAL`.
///
/// Shared by both broadcast drivers (`drive_relay_broadcast_to` and
/// `drive_relay_broadcast_to_streaming`) and by the `node.rs` rate-limiter drop
/// arm, so the three drop paths cannot drift. The queue-full callers keep
/// auto-fetch suppressed (we already hold the contract; a GET onto the same
/// saturated queue is pure amplification).
///
/// do NOT re-add an unthrottled emission — see #4251/#4857.
pub(crate) async fn send_dropped_broadcast_resync_request(
    op_manager: &OpManager,
    key: ContractKey,
    sender_addr: SocketAddr,
    incoming_tx: Transaction,
    reason: DroppedBroadcastReason,
) {
    // Gate 1 — per-(contract, sender)/30s throttle (#4857/#4862 + #4864 round-6).
    // RESERVE the window atomically (`begin` checks AND records under the
    // throttle's own lock) and return the reservation deadline on the throttle's
    // OWN clock (the #4862 retry anchors to it). Two concurrent queue-full
    // callbacks for the same (contract, sender) cannot both pass. If the global
    // cap below then rejects, we `cancel` the reservation so the window is
    // released (not burned).
    let Some(reservation_deadline) = op_manager
        .interest_manager
        .begin_resync_request(&key, sender_addr)
    else {
        // Per-(contract, sender)/30s throttle (existing #4857 bound).
        tracing::debug!(
            tx = %incoming_tx,
            contract = %key,
            sender = %sender_addr,
            event = "queue_full_resync_throttled",
            reason = reason.as_str(),
            "UPDATE relay: dropped-broadcast ResyncRequest throttled (rate limit) to avoid amplification"
        );
        return;
    };

    // ALSO subject to the GLOBAL per-contract emit cap (#4864 round-4 P1): the
    // #4857 queue-full heal path previously bypassed it, so a saturated contract
    // with many senders still emitted per-(contract, sender)/30s. Routing it
    // through resync_emit_limiter bounds the contract's TOTAL queue-full resync
    // emission. (This is NOT a mirror of the delta-failure path — that path is
    // global-cap-only, with no per-sender throttle. The global suppression records
    // the same `record_resync_request_suppressed` metric node.rs does.) On
    // suppression, CANCEL the reservation so the per-sender window is released and
    // the sender retries as soon as global tokens refill.
    if !op_manager
        .ring
        .resync_emit_limiter
        .check_and_record(*key.id())
    {
        op_manager
            .interest_manager
            .cancel_resync_request(&key, sender_addr);
        crate::config::GlobalTestMetrics::record_resync_request_suppressed();
        tracing::debug!(
            tx = %incoming_tx,
            contract = %key,
            sender = %sender_addr,
            event = "queue_full_resync_suppressed_global",
            reason = reason.as_str(),
            "UPDATE relay: dropped-broadcast ResyncRequest suppressed by global per-contract cap"
        );
        return;
    }

    // Both gates passed → the reservation stands (already recorded by `begin`).
    tracing::info!(
        tx = %incoming_tx,
        contract = %key,
        target = %sender_addr,
        event = "resync_request_sent",
        reason = reason.as_str(),
        "UPDATE relay: sending rate-limited ResyncRequest after a dropped inbound \
         broadcast (#4857/#5510)"
    );
    // #4864 round-8: record the outstanding request so the matching ResyncResponse
    // from this peer is authorized ONCE at the receive arm; an unsolicited or
    // replayed response finds no entry and is dropped without running WASM.
    //
    // #4863: this MUST stay ABOVE the retry spawn below. The retry's conditional
    // gate READS this record to decide whether the first request already landed
    // (the receive arm consumes it on a matching ResyncResponse), so a retry task
    // that could observe a not-yet-written record would conclude "landed" and skip
    // the heal. Recording first makes that race structurally impossible; pinned by
    // `queue_full_resync_retry_is_bounded_and_reservation_scoped`. Recording is a
    // non-blocking map insert, so it does not delay the spawn (#4862 P2).
    // `false` = the strict cap rejected a brand-new key, so the request is
    // UNCORRELATED. The retry's gate must then fall back to unconditional
    // re-dispatch: `is_outstanding` would read `false` forever, and reading that
    // as "landed" would silently disable the retry node-wide while the map is
    // full. A re-dispatch still heals when uncorrelated — the responder clears
    // its cached summary on the ResyncRequest itself (#4857), independently of
    // our correlation record; only the full-state ResyncResponse needs it.
    let correlated = op_manager
        .ring
        .outstanding_resync_requests
        .record(*key.id(), sender_addr);

    // #4862 (P2): the immediate ResyncRequest below rides a LOSSY path
    // (`notify_node_event` → event loop → `P2pBridge::try_send`), which can drop
    // it under the SAME backpressure that caused the queue-full drop. If dropped,
    // the sender never clears its poisoned summary and a one-off change diverges
    // until the ~5-min heartbeat. Schedule a BOUNDED trailing re-dispatch so the
    // resync gets more chances to land — well before the heartbeat.
    //
    // Spawn CONCURRENTLY, BEFORE the blocking immediate enqueue below (#4862 P2):
    // `notify_node_event(...).await` can consume up to NOTIFICATION_SEND_TIMEOUT
    // (30s) under backpressure; spawning after it would let the task start with
    // the window already gone (`now >= reservation_deadline`) and do nothing. The
    // first attempt is a jittered delay out (never t=0), so it does not duplicate
    // the immediate send, and it stays anchored to `reservation_deadline` (the
    // throttle's own clock) so it can NEVER spill into a new reservation. The
    // retries re-deliver the ONE already-authorized emit, so they do NOT
    // re-consult the per-sender throttle or the global emit cap and do NOT
    // re-record the correlation entry recorded above.
    //
    // #4863: each attempt is CONDITIONAL on that correlation entry still being
    // outstanding, so a retry fires only while the first request is NOT observed
    // to have landed.
    //
    // #4862 P1: gate the spawn on a node-wide retry-task slot so the throttle LRU
    // evicting active reservations under key churn cannot spawn unbounded
    // overlapping tasks. At cap ONLY the retry is skipped; the immediate send
    // below still fires. Fire-and-forget; the slot guard frees on completion.
    if let Some(slot) = op_manager.interest_manager.try_reserve_resync_retry_slot() {
        let op_mgr = op_manager.clone();
        GlobalExecutor::spawn(async move {
            let _slot = slot; // frees the node-wide retry slot on task exit
            resend_dropped_broadcast_resync_request(
                &op_mgr,
                key,
                sender_addr,
                incoming_tx,
                reservation_deadline,
                correlated,
            )
            .await;
        });
    }

    // Immediate (first) ResyncRequest — blocking best-effort enqueue. The
    // #4862 trailing retry above re-sends the SAME request and relies on the ONE
    // correlation record made before the spawn — see
    // `resend_dropped_broadcast_resync_request`.
    if let Err(e) = op_manager
        .notify_node_event(NodeEvent::SendInterestMessage {
            target: sender_addr,
            message: InterestMessage::ResyncRequest { key },
        })
        .await
    {
        tracing::warn!(
            tx = %incoming_tx,
            error = %e,
            "UPDATE relay: failed to send dropped-broadcast ResyncRequest"
        );
    }
}

/// Maximum ADDITIONAL trailing re-dispatch attempts for a queue-full
/// `ResyncRequest` after the immediate one (#4857 P2). Kept small so the whole
/// retry burst for a single drop stays far below the #4251 storm: one
/// reservation (see [`crate::ring::InterestManager::begin_resync_request`])
/// dispatches at most `1 + QUEUE_FULL_RESYNC_MAX_RETRIES` ResyncRequests per
/// (contract, peer) per `RESYNC_REQUEST_MIN_INTERVAL` (30s).
const QUEUE_FULL_RESYNC_MAX_RETRIES: u32 = 2;

/// Base inter-attempt delay for queue-full `ResyncRequest` retries (#4857 P2).
///
/// Linear backoff: the `attempt`-th retry waits ~`attempt * BASE` (±20%
/// jitter), MEASURED ON THE THROTTLE'S CLOCK (see `resend_dropped_broadcast_resync_request`).
/// The worst-case total span (`sum_{n=1..=MAX} n * BASE * 1.2` = 3 · 2s · 1.2 =
/// 7.2s for the current constants) stays comfortably under
/// `RESYNC_REQUEST_MIN_INTERVAL` (30s); the retry is ALSO hard-stopped at the
/// reservation deadline regardless of span, so it can never spill into the next
/// reservation. Pinned by `resync_retry_span_stays_within_throttle_window`.
const QUEUE_FULL_RESYNC_RETRY_BASE_DELAY: Duration = Duration::from_secs(2);

/// Poll granularity for the injected-clock retry wait (#4857 P2).
///
/// The util `TimeSource` the throttle uses exposes only `now()` — no sleep — so
/// `resend_dropped_broadcast_resync_request` waits by polling `interest_manager.now()`
/// in bounded `tokio` increments until the injected clock reaches the attempt's
/// target (or the reservation deadline). Small enough that a retry fires
/// promptly once the clock reaches its target; large enough that wakeups stay
/// negligible (a ~2s delay ⇒ ~20 polls, and the burst is throttle-bounded to
/// one per (contract, peer) per 30s). Under an injected mock clock the wait
/// advances only as the sim advances that clock, and `tokio` auto-advance
/// interleaves this poll timer with the sim's own timers (bounded wakeups).
const QUEUE_FULL_RESYNC_RETRY_POLL_INTERVAL: Duration = Duration::from_millis(100);

/// Jittered delay before the `attempt`-th queue-full `ResyncRequest` retry
/// (#4857 P2).
///
/// Linear backoff (`attempt * BASE`) with ±20% jitter via [`GlobalRng`]
/// (deterministic under the simulation harness), so a load spike that drops
/// broadcasts to MANY (contract, peer) pairs at once does not produce a
/// synchronised retry wave onto the just-recovering bridge. Pure fn so the
/// bounds are unit-testable without a runtime.
fn jittered_resync_retry_delay(attempt: u32) -> Duration {
    // Sample in [0.8, 1.2): at least the ±20% the retry/backoff rule mandates.
    let factor: f64 = GlobalRng::random_range(0.8..1.2);
    QUEUE_FULL_RESYNC_RETRY_BASE_DELAY.mul_f64(attempt as f64 * factor)
}

/// Trailing best-effort re-dispatch of a dropped-broadcast `ResyncRequest`
/// (#4857 P2).
///
/// Runs as a short-lived fire-and-forget task spawned by
/// [`send_dropped_broadcast_resync_request`] AFTER its immediate ResyncRequest,
/// and ONLY when the throttle reservation was granted. It serves whichever drop
/// caused that emit; the `queue_full_resync_retry_*` log events keep their
/// pre-#5510 names (they are `debug!`, so they never reached a release build
/// and no operator grep depends on them) rather than churning a mechanism this
/// change does not alter. It re-dispatches the same
/// ResyncRequest up to [`QUEUE_FULL_RESYNC_MAX_RETRIES`] times with jittered
/// backoff so a resync dropped by the lossy event-loop → `P2pBridge::try_send`
/// path still heals the divergence before the ~5-min heartbeat.
///
/// Anchored to the reservation window (#4857 P2, review P2-A/P2-B):
/// `reservation_deadline` is the instant the throttle's window closes, on the
/// SAME clock the throttle stamped it with (`interest_manager.now()` — the
/// injected `hosting_time_source_override` in sims, the wall clock in prod).
/// Both the inter-attempt delay and the stop condition are driven by that
/// clock: each attempt waits until the injected clock reaches its jittered
/// target, and the WHOLE task bails the moment the injected clock reaches
/// `reservation_deadline`. So a burst can never cross into a new reservation —
/// even if the caller's blocking `notify_node_event(...).await` consumed most
/// of the window before this task was spawned — and sims that advance the
/// injected clock see deterministic pacing. The util `TimeSource` has no sleep
/// primitive, so the wait polls `now()` in bounded `tokio` increments
/// ([`QUEUE_FULL_RESYNC_RETRY_POLL_INTERVAL`]).
///
/// DST liveness backstop: the injected deadline is PRIMARY, but a decoupled
/// injected clock (`hosting_time_source_override`) that FREEZES before its
/// deadline would leave the injected gates never firing and this poll spinning
/// forever. So the task is ALSO floored at one reservation interval of tokio
/// time (`RESYNC_REQUEST_MIN_INTERVAL` from `started`). In production the two
/// clocks coincide and the injected stop fires first, so the floor is a no-op;
/// it only takes effect when the injected clock stalls.
///
/// Conditional (#4863): each attempt re-dispatches ONLY while the caller's
/// request is still outstanding in the correlation map. The `ResyncResponse`
/// receive arm consumes that entry before applying, so its absence means the
/// response arrived and was AUTHORIZED (not necessarily applied — the consume
/// precedes the apply, which can still fail). Re-dispatching then would make the
/// sender clear its summary and ship FULL STATE again onto a receiver whose
/// queue was just full (up to [`QUEUE_FULL_RESYNC_MAX_RETRIES`] redundant
/// full-state responses per drop). The check is READ-ONLY (`is_outstanding`,
/// never `consume`): consuming the entry here would make the genuine response
/// look unsolicited and be dropped without applying.
///
/// The gate applies ONLY when `correlated` — see the caller. An uncorrelated
/// request (strict-cap rejection) reads `is_outstanding == false` forever, so
/// gating on it unconditionally would disable this retry node-wide whenever the
/// map is full.
///
/// Scale note: against a peer running >= v0.2.102 the responder's own
/// `resync_response_limiter` already caps it at ONE full-state reply per
/// (peer, contract) per 30s, and the whole retry burst lives inside one such
/// window — so there the redundant responses were already suppressed at the
/// source. The amplification this gate removes is reachable against peers older
/// than that, i.e. it shrinks as the fleet upgrades. The gate is still worth
/// having: it also stops the redundant REQUESTS, and it is the only bound that
/// does not depend on the remote peer's version.
///
/// Storm bound (#4251 / #4864 cap): this fn RE-DELIVERS the one already-authorized
/// emit — it deliberately does NOT call `begin_resync_request` (no new
/// reservation), does NOT consume a `resync_emit_limiter` token (no new global
/// emit), and does NOT re-record the correlation entry (the caller's one record
/// authorizes the eventual response once; a redundant response is dropped by
/// #4864 before WASM). All its sends belong to the single reservation already
/// granted by the caller. Combined with the deadline stop, steady-state stays
/// capped at one reservation (≤ `1 + MAX` sends) per (contract, peer) per window.
///
/// Uses the NON-blocking `try_notify_node_event` (bounded-channel rule): a
/// dropped retry is covered by the next attempt or the heartbeat backstop, and
/// blocking would keep the task alive up to `NOTIFICATION_SEND_TIMEOUT` (30s).
///
/// do NOT add a `begin_resync_request`/`resync_emit_limiter` call here, do NOT
/// switch to a blocking `notify_node_event`, and do NOT drive the delay/deadline
/// off a clock other than `interest_manager.now()` — see #4251/#4857/#4864.
async fn resend_dropped_broadcast_resync_request(
    op_manager: &OpManager,
    key: ContractKey,
    sender_addr: SocketAddr,
    incoming_tx: Transaction,
    reservation_deadline: Instant,
    correlated: bool,
) {
    // Tokio-clock liveness backstop (DST safety). The injected `reservation_deadline`
    // below is the PRIMARY stop, but if the injected clock is a DECOUPLED
    // `hosting_time_source_override` that FREEZES before its deadline, the
    // injected gates would never fire and this poll would spin forever (a
    // `start_paused` test hangs; a real sim leaks a task per drop). tokio's clock
    // always advances (or `start_paused` auto-advances), so cap the whole task at
    // one reservation interval of tokio time as a floor. In production the two
    // clocks coincide and the injected deadline — captured at reservation stamp,
    // strictly before `started` — always fires first, so this floor is a no-op.
    let started = tokio::time::Instant::now();
    for attempt in 1..=QUEUE_FULL_RESYNC_MAX_RETRIES {
        // Target wake time for THIS attempt, on the throttle's own clock, CLAMPED
        // into the remaining reservation window (#4862 P2). A fixed
        // `now + jittered_delay` could already be past `reservation_deadline` when
        // the initial enqueue consumed most of the window — then the deadline
        // check below returns with ZERO retries, exactly failing to heal the
        // backpressure case. Clamping the delay to at most half the remaining
        // window keeps the target strictly inside `[now, reservation_deadline)`,
        // so a retry still fires (and the geometric shrink lets later attempts
        // fit too). No-op in the common full-window case (jittered delay wins).
        let now = op_manager.interest_manager.now();
        let remaining = reservation_deadline.saturating_duration_since(now);
        let delay = jittered_resync_retry_delay(attempt).min(remaining / 2);
        let target = now + delay;

        // Wait until the injected clock reaches `target`, bailing the instant it
        // reaches the reservation deadline (P2-A). Interruptible-sleep note:
        // this is an unmonitored fire-and-forget task (mirrors the step-6
        // proactive-summary spawn) holding no locks or channel receivers; each
        // poll sleep is cancel-safe, and the whole task is hard-bounded by BOTH
        // the injected reservation deadline and the tokio backstop, so a runtime
        // shutdown drops it cleanly.
        loop {
            let now = op_manager.interest_manager.now();
            // PRIMARY stop: injected reservation window closed (P2-A/P2-B).
            if now >= reservation_deadline {
                tracing::debug!(
                    tx = %incoming_tx,
                    contract = %key,
                    attempt,
                    event = "queue_full_resync_retry_window_elapsed",
                    "UPDATE relay: reservation window elapsed, stopping queue-full \
                     ResyncRequest retries (#4857 P2)"
                );
                return;
            }
            if now >= target {
                break;
            }
            // FLOOR: never depend solely on the injected clock — if it froze
            // before its deadline, bail after one reservation interval of tokio
            // time so the task can't spin. (No-op in prod; injected stop above
            // fires first when the injected clock advances normally.)
            if started.elapsed() >= RESYNC_REQUEST_MIN_INTERVAL {
                tracing::debug!(
                    tx = %incoming_tx,
                    contract = %key,
                    attempt,
                    event = "queue_full_resync_retry_backstop",
                    "UPDATE relay: tokio liveness backstop elapsed (injected clock \
                     stalled), stopping queue-full ResyncRequest retries (#4857 P2)"
                );
                return;
            }
            tokio::time::sleep(QUEUE_FULL_RESYNC_RETRY_POLL_INTERVAL).await;
        }

        // #4863: CONDITIONAL re-dispatch. Every ResyncRequest makes the sender
        // clear its cached summary of us and re-send FULL contract state, so a
        // BLIND retry lands up to MAX redundant full-state ResyncResponses on a
        // receiver whose queue was full moments ago. Re-dispatch only while the
        // request is NOT observed to have landed.
        //
        // The signal is the #4864 round-8 correlation record: the ResyncResponse
        // receive arm (node.rs) require-and-CONSUMES the (contract, sender) entry
        // before applying, so its absence means the request landed, the sender
        // answered, and we AUTHORIZED the answer. It observes authorization, not
        // application — the receive arm consumes before applying and the apply can
        // still fail — so this is not an end-to-end heal confirmation. It is still
        // the right stop signal: a redundant response would be dropped by the
        // consume-once gate anyway, so re-dispatching cannot repair a failed apply.
        //
        // Gated on `correlated` (#4863 review): when the strict cap rejected the
        // record, `is_outstanding` reads false FOREVER, and treating that as
        // "landed" would silently disable this retry node-wide while the map is
        // full. Uncorrelated requests fall back to unconditional re-dispatch,
        // which still heals — the responder clears its cached summary on the
        // ResyncRequest itself (#4857), with no dependence on our record.
        //
        // Read-only on purpose: the retry must NOT consume the entry — that
        // authorization belongs to the receive arm, and consuming it here would
        // make the real response look unsolicited (dropped without applying).
        //
        // Return, don't continue: once the heal has landed every REMAINING
        // attempt is redundant too, and returning frees the node-wide retry slot
        // (#4862 P1) via its RAII guard instead of holding it for the rest of the
        // window. The residual case this cannot cover is a request that landed but
        // whose response is still in flight — bounded by the same `1 + MAX` cap as
        // before, never worse than the blind retry it replaces.
        if correlated
            && !op_manager
                .ring
                .outstanding_resync_requests
                .is_outstanding(*key.id(), sender_addr)
        {
            // info!, not debug!: `release_max_level_info` compiles debug out of
            // release builds, and this is the ONLY field-visible signal of the
            // gate's decision. Both the benefit (fewer redundant full-state
            // resends) and the main risk (a gate that wrongly skips silently
            // loses the #4857 heal) are unfalsifiable without it. Rate is
            // bounded by the per-(contract, peer) reservation, so this cannot
            // become a log storm.
            tracing::info!(
                tx = %incoming_tx,
                contract = %key,
                target = %sender_addr,
                attempt,
                event = "queue_full_resync_retry_skipped_landed",
                "UPDATE relay: dropped-broadcast ResyncRequest already landed \
                 (its ResyncResponse was consumed), skipping the redundant \
                 full-state re-dispatch (#4863)"
            );
            return;
        }

        match op_manager.try_notify_node_event(NodeEvent::SendInterestMessage {
            target: sender_addr,
            message: InterestMessage::ResyncRequest { key },
        }) {
            Ok(()) => tracing::debug!(
                tx = %incoming_tx,
                contract = %key,
                target = %sender_addr,
                attempt,
                event = "queue_full_resync_retry_sent",
                "UPDATE relay: re-dispatched queue-full ResyncRequest (#4857 P2)"
            ),
            Err(e) => tracing::debug!(
                tx = %incoming_tx,
                contract = %key,
                error = %e,
                attempt,
                event = "queue_full_resync_retry_dropped",
                "UPDATE relay: queue-full ResyncRequest retry dropped (heartbeat backstops)"
            ),
        }
    }
}

/// Seed our cache of a broadcast sender's summary from the wire field.
///
/// # Why an EMPTY wire field is never usable evidence
///
/// `sender_summary_bytes` is a bare `Vec<u8>` on the wire, so it cannot
/// express "absent". Empty bytes arrive from **two** different causes and the
/// receiver cannot tell them apart:
///
/// 1. **The sender could not summarize itself.** Every producer builds the
///    field as `our_summary…unwrap_or_default()` (both arms of
///    `broadcast_queue.rs`, plus the sim-path twins in
///    `p2p_protoc/broadcast.rs`), so a `get_contract_summary` that returned
///    `None` (WASM `summarize_state` error, or a contract-handler timeout at
///    `BROADCAST_CH_TIMEOUT` under load) ships empty rather than omitting the
///    field. This is the `PayloadArm::FullNoOurSummary` arm.
/// 2. **The contract's summary genuinely IS empty.** Real contracts in this
///    tree do this: `tests/test-app-1`'s container and deps return
///    `StateSummary::from(vec![])` unconditionally, and `website-contract` /
///    `freenet-ping` return it for empty state.
///
/// Neither is worth caching, for different reasons that happen to agree:
///
/// - In case 1 the bytes say nothing about what the peer holds, so caching
///   them is simply false. `PeerInterest::summary_missing_reason` reports no
///   reason for a *populated* entry, so the cache would look healthy while
///   being wrong, and it would be invisible to the `tracked_missing_*`
///   telemetry built to find exactly this class of staleness.
/// - In case 2 the summary is real but carries zero information, and the
///   fan-out path compares cached summaries **by bytes**
///   (`plan_fanout_send`'s equal-summaries short circuit). Two peers that
///   both summarize to empty would compare equal and skip the broadcast
///   entirely, which is a wrongful skip: matching zero-information summaries
///   prove nothing about convergence. Declining to cache turns that silent
///   skip into a correct full-state send.
///
/// So the rule is "an empty summary is not usable evidence about the peer",
/// which is right under either cause.
///
/// The sender side already takes this care — `record_delivery_to_interest`
/// gates its own write on `if let Some(summary)` — so this closes the
/// receiving half of the same asymmetry.
///
/// # Why skip rather than clear
///
/// Declining to cache must not destroy what we already hold. This function
/// only ever adds information; it never removes any. That is deliberately
/// different from [`SummaryMissingReason::ClearedByNoneReport`], which belongs
/// to a peer that explicitly reported `None` in an InterestSync `Summaries`
/// message: there the wire type IS `Option<Vec<u8>>`, so the `None` is a real
/// claim about that peer and clearing is the right response.
///
/// For the same reason the empty path still refreshes an existing entry's TTL.
/// A broadcast did arrive from this peer, which is liveness evidence even when
/// the summary is not; without the refresh, an entry kept alive solely by
/// empty-summary broadcasts would age out at `INTEREST_TTL`.
///
/// # Sibling sites
///
/// `node.rs`'s `ResyncResponse` handler also stores a possibly-empty summary,
/// and that one is CORRECT as-is: its producer bails when it cannot summarize,
/// so empty there is unambiguously a genuine empty summary rather than a
/// failure. Do not "fix" it to match this function.
///
/// Returns whether a summary was cached.
fn seed_sender_summary_from_broadcast(
    op_manager: &OpManager,
    key: &ContractKey,
    sender_summary_bytes: &[u8],
    sender_addr: SocketAddr,
) -> bool {
    let Some(sender_pkl) = op_manager
        .ring
        .connection_manager
        .get_peer_by_addr(sender_addr)
    else {
        return false;
    };
    let sender_key = crate::ring::PeerKey::from(sender_pkl.pub_key().clone());

    if sender_summary_bytes.is_empty() {
        // Liveness without information: refresh an EXISTING entry's TTL, but
        // never create one and never overwrite a good cached summary.
        op_manager
            .interest_manager
            .refresh_peer_interest(key, &sender_key);
        tracing::debug!(
            contract = %key,
            peer = %sender_addr,
            "Broadcast carried an empty sender summary; refreshed the interest \
             TTL but left the cached summary untouched"
        );
        return false;
    }

    // #4952: upsert — the sender self-reported this summary, and the fan-out
    // sender population is by definition co-hosts we often don't
    // interest-track. Seeding here lets OUR next broadcast to them be a delta
    // without waiting for a delivered send.
    let outcome = op_manager.interest_manager.upsert_peer_summary_from(
        key,
        &sender_key,
        StateSummary::from(sender_summary_bytes.to_vec()),
        crate::ring::interest::SummaryPopulationSource::InboundBroadcast,
    );
    !matches!(
        outcome,
        crate::ring::interest::SummaryPopulationOutcome::RejectedAtCap
            | crate::ring::interest::SummaryPopulationOutcome::RejectedOversized
    )
}

/// What a broadcast's summary digest says about the sender's cached summary.
enum DigestComparison {
    /// The cached summary is the one the sender named: it already was, or ours
    /// is and was cached now.
    Match,
    /// The sender named neither; the cached summary was left alone.
    Mismatch,
    /// There was no digest, no such peer, or no summary of ours to compare.
    Unknown,
}

/// Compare a broadcast's summary digest with our own summary and, if they
/// agree, cache ours as the sender's.
///
/// On a mismatch the sender's cached summary stays. Dropping it would make our
/// next send to that peer a full state. Keeping it is right when it is behind
/// what the sender holds: our next delta then only repeats something. It is
/// wrong when the sender missed a delivery we recorded, because that delta then
/// leaves the missed update out. [`settle_sender_digest`] asks for the summary
/// for that reason.
async fn cache_sender_summary_by_digest(
    op_manager: &OpManager,
    key: &ContractKey,
    sender_summary: &super::SenderSummary,
    sender_addr: SocketAddr,
) -> DigestComparison {
    let super::SenderSummary::Digest(digest) = sender_summary else {
        return DigestComparison::Unknown;
    };
    let Some(sender) = op_manager
        .ring
        .connection_manager
        .get_peer_by_addr(sender_addr)
    else {
        return DigestComparison::Unknown;
    };
    let sender_key = crate::ring::PeerKey::from(sender.pub_key().clone());
    if op_manager
        .interest_manager
        .peer_summary_has_digest(key, &sender_key, digest)
    {
        return DigestComparison::Match;
    }
    // The gate every summarize on a peer's behalf takes (#4473).
    if !op_manager.ring.should_summarize_or_broadcast(key) {
        return DigestComparison::Unknown;
    }
    let Some(ours) = op_manager
        .interest_manager
        .get_contract_summary(op_manager, key)
        .await
    else {
        return DigestComparison::Unknown;
    };
    if !sender_summary.matches(ours.as_ref()) {
        return DigestComparison::Mismatch;
    }
    op_manager.interest_manager.upsert_peer_summary_from(
        key,
        &sender_key,
        ours,
        crate::ring::interest::SummaryPopulationSource::DigestAgreement,
    );
    DigestComparison::Match
}

/// Learn what the sender of a duplicate broadcast holds. The first copy may
/// still be merging, so a mismatch proves nothing and asks for nothing.
async fn settle_duplicate_sender_digest(
    op_manager: &OpManager,
    key: &ContractKey,
    sender_summary: &super::SenderSummary,
    sender_addr: SocketAddr,
) {
    match cache_sender_summary_by_digest(op_manager, key, sender_summary, sender_addr).await {
        DigestComparison::Match | DigestComparison::Mismatch | DigestComparison::Unknown => {}
    }
}

/// Learn what the sender of a broadcast holds, after merging it. On a mismatch
/// ask the sender for its summary, at the bounded rate of
/// `InterestManager::begin_digest_summary_request`.
async fn settle_sender_digest(
    op_manager: &OpManager,
    key: &ContractKey,
    sender_summary: &super::SenderSummary,
    sender_addr: SocketAddr,
) {
    use super::propagation_stats::PropagationEvent;
    match cache_sender_summary_by_digest(op_manager, key, sender_summary, sender_addr).await {
        DigestComparison::Unknown => return,
        DigestComparison::Match => {
            count_receiver_skip(op_manager, key, PropagationEvent::RxDigestMatch);
            return;
        }
        DigestComparison::Mismatch => {
            count_receiver_skip(op_manager, key, PropagationEvent::RxDigestMismatch);
        }
    }
    if !op_manager
        .interest_manager
        .begin_digest_summary_request(key, sender_addr)
    {
        return;
    }
    count_receiver_skip(op_manager, key, PropagationEvent::RxDigestAsked);
    if let Err(error) = op_manager
        .notify_node_event(NodeEvent::SendInterestMessage {
            target: sender_addr,
            message: InterestMessage::SummaryRequest {
                hashes: vec![crate::ring::interest::contract_hash(key)],
            },
        })
        .await
    {
        tracing::debug!(
            contract = %key,
            peer = %sender_addr,
            %error,
            "Failed to ask for a summary after a digest mismatch (the interest heartbeat repairs it)"
        );
    }
}

/// `sender_summary_bytes` as the rest of a streamed broadcast may use it:
/// emptied when it is longer than any summary of `key` the interest table
/// would store for a neighbour (`contract_summary_cap`).
///
/// Empty already means "no usable summary" (see
/// [`seed_sender_summary_from_broadcast`]), so the update itself still
/// applies; only its oversized summary is not held through the merge. The
/// interest table still sees the summary first, because refusing it there also
/// clears the sender's previous one, which no longer describes what it holds.
fn usable_sender_summary(
    op_manager: &OpManager,
    key: &ContractKey,
    sender_summary_bytes: Vec<u8>,
    sender_addr: SocketAddr,
) -> Vec<u8> {
    let cap = op_manager.interest_manager.neighbour_summary_len_cap(key);
    if sender_summary_bytes.len() as u64 <= cap {
        return sender_summary_bytes;
    }
    tracing::debug!(
        contract = %key,
        summary_bytes = sender_summary_bytes.len(),
        cap,
        "Streamed broadcast carried an oversized sender summary; ignoring the summary"
    );
    if let Some(sender) = op_manager
        .ring
        .connection_manager
        .get_peer_by_addr(sender_addr)
    {
        op_manager.interest_manager.upsert_peer_summary_from(
            key,
            &crate::ring::PeerKey::from(sender.pub_key().clone()),
            StateSummary::from(sender_summary_bytes),
            crate::ring::interest::SummaryPopulationSource::InboundBroadcast,
        );
    }
    Vec::new()
}

/// Count a receiver-side skip of an inbound broadcast (dedup, already
/// applied, merge backoff) in the per-contract propagation summary (#6143),
/// which tracks the contract only if this node hosts it.
/// Each skip logs at debug only, which release builds compile out, so this
/// count is how a receiver dropping one sender's broadcasts becomes visible.
fn count_receiver_skip(
    op_manager: &OpManager,
    key: &ContractKey,
    ev: super::propagation_stats::PropagationEvent,
) {
    super::propagation_stats::record_received_event(op_manager, key, ev);
}

/// #5809: handle a relayed broadcast whose merge failed because the contract
/// was evicted after this driver's `may_merge_relayed_update` gate. Returns
/// `true` when that is what happened; the caller then ends the receive with
/// `Ok(())`.
///
/// The eviction travels on the contract handler's control lane and overtakes
/// the queued merge, so the merge finds no parameters. Nothing is wrong with
/// the payload or the sender, so this:
/// - counts `RxNotHosted` and records no receiver terminal outcome, which is
///   what the gate records had the eviction landed a moment earlier, rather
///   than a merge failure;
/// - forgets the payload's dedup entry, which `check_and_insert` recorded
///   before the merge: the payload was never applied, and leaving the entry
///   drops every other copy for `DEDUP_TTL`, including copies arriving after
///   the contract is hosted again;
/// - sends no `ResyncRequest` and no auto-fetch: this node no longer holds
///   the contract, and `try_auto_fetch_contract` would refuse anyway (#4473).
///
/// `update_contract` makes the decision (`OpError::RelayedApplyLostContract`).
/// Missing parameters for a contract that is still hosted or in use is a
/// real fault, comes back as the original error, and is left to the caller's
/// normal failure handling.
fn end_receive_if_contract_evicted_mid_merge(
    op_manager: &OpManager,
    key: &ContractKey,
    err: &OpError,
    payload_bytes: &[u8],
    is_delta: bool,
    receiver_terminal: &mut crate::node::ReceiverTerminalGuard<'_>,
) -> bool {
    // Decided once, by `update_contract`, which also chose the log level.
    if !matches!(err, OpError::RelayedApplyLostContract { .. }) {
        return false;
    }
    op_manager
        .broadcast_dedup_cache
        .forget(key, payload_bytes, is_delta);
    count_receiver_skip(
        op_manager,
        key,
        super::propagation_stats::PropagationEvent::RxNotHosted,
    );
    receiver_terminal.mark_not_hosted();
    true
}

/// Inner driver for inline `BroadcastTo` / `BroadcastToV2` and streamed
/// `BroadcastToDeltaStreaming` deltas. Mirrors `update.rs:595-825`.
///
/// 1. Reject oversized payloads (`> MAX_STATE_SIZE`) before summary/dedup/WASM.
/// 2. Update sender's cached summary in `interest_manager`.
/// 3. Dedup / already-applied / merge-backoff gates BEFORE cloning telemetry
///    or calling WASM.
/// 4. Telemetry (`update_broadcast_received`) + WASM merge via `update_contract`.
///    On delta failure -> ResyncRequest; on full-state failure -> `try_auto_fetch_contract`.
/// 5. Telemetry (`update_broadcast_applied`) + proactive summary notification.
#[allow(clippy::too_many_arguments)]
async fn drive_relay_broadcast_to(
    op_manager: &OpManager,
    incoming_tx: Transaction,
    key: ContractKey,
    payload: DeltaOrFullState,
    sender_summary: impl Into<super::SenderSummary>,
    sender_addr: SocketAddr,
    covered: crate::ring::broadcast_coverage::CoveredPeers,
    is_streaming: bool,
) -> Result<(), OpError> {
    let sender_summary = sender_summary.into();
    let self_location = op_manager.ring.connection_manager.own_location();

    if !op_manager.ring.may_merge_relayed_update(&key) {
        count_receiver_skip(
            op_manager,
            &key,
            super::propagation_stats::PropagationEvent::RxNotHosted,
        );
        return Ok(());
    }

    let (is_delta, payload_bytes) = match payload {
        DeltaOrFullState::Delta(bytes) => {
            tracing::debug!(
                contract = %key,
                delta_size = bytes.len(),
                is_streaming,
                "UPDATE relay: received delta broadcast"
            );
            (true, bytes)
        }
        DeltaOrFullState::FullState(bytes) => {
            tracing::debug!(
                contract = %key,
                state_size = bytes.len(),
                is_streaming,
                "UPDATE relay: received full state broadcast"
            );
            (false, bytes)
        }
    };

    if payload_bytes.len() > crate::wasm_runtime::MAX_STATE_SIZE
        || sender_summary.len() > crate::wasm_runtime::MAX_STATE_SIZE
    {
        tracing::warn!(
            tx = %incoming_tx,
            contract = %key,
            payload_bytes = payload_bytes.len(),
            summary_bytes = sender_summary.len(),
            limit_bytes = crate::wasm_runtime::MAX_STATE_SIZE,
            is_delta,
            is_streaming,
            sender = %sender_addr,
            "UPDATE relay: rejecting oversized broadcast payload before dedup/WASM"
        );
        return Err(OpError::invalid_transition(incoming_tx));
    }

    // ── Step 1: update sender's cached summary ────────────────────────────
    // Empty bytes mean the sender could not summarize itself, NOT that its
    // summary is empty; see `seed_sender_summary_from_broadcast`. A digest
    // can only be compared with our own summary, so it is settled below, once
    // this node has merged the payload: `settle_sender_digest`.
    match &sender_summary {
        super::SenderSummary::Bytes(bytes) => {
            seed_sender_summary_from_broadcast(op_manager, &key, bytes, sender_addr);
        }
        super::SenderSummary::Digest(_) => {
            // Nothing to cache yet, but the sender is alive.
            seed_sender_summary_from_broadcast(op_manager, &key, &[], sender_addr);
        }
    }
    let mut receiver_terminal = op_manager
        .payload_mix
        .receiver_terminal_guard(is_delta, payload_bytes.len());

    // ── Step 2: dedup cache (BEFORE telemetry clone & merge) ──────────────
    //
    // Mirrors update.rs:670-694 and apply_streaming_broadcast. MUST run before
    // update_contract and before allocating telemetry clones, so duplicate
    // multi-MB streamed deltas never trigger extra full-buffer copies or WASM merges.
    if op_manager.broadcast_dedup_cache.check_and_insert(
        &key,
        &payload_bytes,
        is_delta,
        op_manager.interest_manager.now(),
    ) {
        receiver_terminal.mark_dedup();
        count_receiver_skip(
            op_manager,
            &key,
            super::propagation_stats::PropagationEvent::RxDedup,
        );
        let dup_hash = op_manager
            .ring
            .applied_payloads
            .payload_hash(is_delta, &payload_bytes);
        op_manager.broadcast_tree.maybe_send_prune_on_duplicate(
            op_manager,
            key,
            sender_addr,
            dup_hash,
            is_streaming,
        );
        tracing::debug!(
            tx = %incoming_tx,
            %key,
            is_streaming,
            "UPDATE relay: BroadcastTo skipped (duplicate payload, dedup hit)"
        );
        settle_duplicate_sender_digest(op_manager, &key, &sender_summary, sender_addr).await;
        return Ok(());
    }

    // ── Step 3a: already-applied check (BEFORE merge) ─────────────────────
    //
    // Skip a payload this node has already merged into its current state.
    // For a contract whose merge is idempotent the merge would be a no-op;
    // for one whose merge does not converge, re-merging a payload from a
    // fixed replayed set is what keeps the replay going. Runs after the 60s
    // dedup cache above, which also suppresses copies that arrive while the
    // first is still being merged (this record learns of a payload only after
    // its merge commits), so the skip count here is the suppression the dedup
    // cache did not already provide. The executor records the payload; see
    // `crate::ring::applied_payloads`.
    if op_manager.ring.applied_payloads.contains(
        &key,
        op_manager
            .ring
            .applied_payloads
            .payload_hash(is_delta, &payload_bytes),
    ) {
        receiver_terminal.mark_already_applied();
        count_receiver_skip(
            op_manager,
            &key,
            super::propagation_stats::PropagationEvent::RxAlreadyApplied,
        );
        let applied_dup_hash = op_manager
            .ring
            .applied_payloads
            .payload_hash(is_delta, &payload_bytes);
        op_manager.broadcast_tree.maybe_send_prune_on_duplicate(
            op_manager,
            key,
            sender_addr,
            applied_dup_hash,
            is_streaming,
        );
        tracing::debug!(
            tx = %incoming_tx,
            %key,
            is_streaming,
            "UPDATE relay: BroadcastTo skipped, payload already merged into local state"
        );
        settle_duplicate_sender_digest(op_manager, &key, &sender_summary, sender_addr).await;
        return Ok(());
    }

    // Record first arrival immediately after dedup + applied_payloads pass and
    // BEFORE merge_backoff so a self-resend during merge or backoff never
    // triggers a spurious BroadcastPrune against the original sender.
    let applied_payload_hash = op_manager
        .ring
        .applied_payloads
        .payload_hash(is_delta, &payload_bytes);
    op_manager.broadcast_tree.record_first_arrival(
        key.id(),
        applied_payload_hash,
        sender_addr,
        op_manager.ring.time_source.now(),
    );

    // ── Step 3b: merge-failure backoff gate (#4861) ───────────────────────
    //
    // Quarantine "poison" contracts whose merges reliably fail/time out. While a
    // contract is in cooldown (or this exact payload is known-failed) skip the
    // WASM merge entirely and — critically — do NOT emit the ResyncRequest
    // amplification or clear the sender's cached summary. Complete exactly like
    // the dedup-skip path above. Cleared the instant a merge succeeds (below).
    //
    // A cooldown says nothing about THIS payload, which was not merged, so its
    // dedup entry from step 2 is forgotten: a copy from a host that is not in
    // cooldown, or one arriving after a contract-wide cooldown ends, must be
    // merged, not dropped as a duplicate. This gate still skips the repeats
    // that arrive during the cooldown. A known-failed payload fails for every
    // host, so its entry stays.
    //
    // The payload hash is computed EAGERLY even on the common Allow path (#4864
    // review declined lazy-hash suggestion): a single ahash of the payload bytes
    // is negligible next to the WASM merge it gates, and the hash is reused
    // verbatim by `record_failure` in the error arm, so lazy computation would
    // only duplicate the work on the failure path.
    let payload_hash = crate::ring::merge_backoff::merge_payload_hash(is_delta, &payload_bytes);
    match op_manager
        .ring
        .merge_backoff
        .check(key.id(), sender_addr, payload_hash)
    {
        crate::ring::merge_backoff::MergeDecision::Allow => {}
        decision @ (crate::ring::merge_backoff::MergeDecision::InBackoff
        | crate::ring::merge_backoff::MergeDecision::KnownFailedPayload) => {
            receiver_terminal.mark_backoff();
            if decision == crate::ring::merge_backoff::MergeDecision::InBackoff {
                op_manager
                    .broadcast_dedup_cache
                    .forget(&key, &payload_bytes, is_delta);
            }
            count_receiver_skip(
                op_manager,
                &key,
                super::propagation_stats::PropagationEvent::RxBackoff,
            );
            crate::config::GlobalTestMetrics::record_merge_suppressed_by_backoff();
            tracing::debug!(
                tx = %incoming_tx,
                %key,
                ?decision,
                "UPDATE relay: BroadcastTo merge skipped (contract in merge-failure backoff)"
            );
            return Ok(());
        }
    }

    // ── Step 3c: telemetry (broadcast received, only after skip gates) ────
    let state_for_telemetry = WrappedState::from(payload_bytes);
    if let Some(requester_pkl) = op_manager
        .ring
        .connection_manager
        .get_peer_by_addr(sender_addr)
    {
        if let Some(event) = NetEventLog::update_broadcast_received(
            &incoming_tx,
            &op_manager.ring,
            key,
            requester_pkl,
            state_for_telemetry.clone(),
        ) {
            op_manager.ring.register_events(Either::Left(event)).await;
        }
    }

    // A full state is shared with the merge, not copied.
    let update_data = if is_delta {
        UpdateInput::from(UpdateData::Delta(StateDelta::from(
            state_for_telemetry.to_vec(),
        )))
    } else {
        UpdateInput::from(state_for_telemetry.clone())
    };

    // ── Step 4: apply broadcast via WASM merge ────────────────────────────
    let update_result = super::update_contract(
        op_manager,
        key,
        update_data,
        RelatedContracts::default(),
        crate::contract::Priority::NetworkRelay,
        crate::node::ApplyOrigin::NetworkRelay,
        resolve_covered_peers(op_manager, &key, &incoming_tx, sender_addr, &covered),
    )
    .await;

    let UpdateExecution {
        value: updated_value,
        changed,
    } = match update_result {
        Ok(result) => {
            // Per-contract merge budget (#6190): only a merge that changed the
            // stored state spends a token, so duplicates and no-op deltas
            // cannot empty the bucket. Checked in `node.rs` before this driver.
            if result.changed {
                op_manager
                    .ring
                    .contract_merge_budget
                    .charge_changed(*key.id());
            }
            // Reset the merge-failure backoff ONLY on a successful DELTA merge
            // (#4861): a delta that applies cleanly proves the incoming change
            // was compatible with local state — genuine convergence. A
            // successful FULL-STATE apply just replaces state and "succeeds"
            // regardless of which fork it carries, so it proves nothing about
            // convergence (the semantic fork-oscillation poison class flips
            // forks on every full-state apply). Full-state broadcasts therefore
            // do NOT reset here; the resync-apply path in node.rs does not reset
            // either (see the note there).
            if is_delta {
                // Per-sender Invalid channel clears unconditionally on a clean
                // delta apply (channel-trust); the contract-wide Timeout + memo
                // clear only when the state ADVANCED (result.changed) — a no-op
                // delta must not wipe a live Timeout quarantine (#4864 round-4).
                op_manager.ring.merge_backoff.record_success_from_sender(
                    key.id(),
                    sender_addr,
                    result.changed,
                );
                // Delta-incompat memo self-heal (HQk7 resync loop): a delta
                // that applied cleanly proves the contract takes deltas, so
                // drop the memo and its failure counter. Deliberately NOT
                // gated on `result.changed` — a no-op delta apply still ran
                // the contract's delta path successfully, which is the exact
                // property the memo tracks. See `crate::ring::delta_incompat`.
                op_manager
                    .ring
                    .delta_incompat
                    .record_delta_success(key.id());
            } else if result.changed {
                // #4864 round-9 item 3: a CHANGED FULL-STATE broadcast apply
                // advances the state, which invalidates the failed-payload MEMO's
                // premise (a delta that failed against the OLD state may be valid
                // against the NEW one). Mirror the streaming Ok arm and the
                // resync-apply path in node.rs: clear ONLY the memo. This is NOT a
                // backoff reset — no cooldown channel is touched — so the fork-flip
                // no-reset doctrine still holds (a full-state merge carries the same
                // fork ambiguity). Gated on result.changed so a no-op full-state
                // apply does not needlessly re-admit known-bad payloads. Without
                // this, a payload that failed against old state stayed
                // KnownFailedPayload for up to FAILED_PAYLOAD_TTL (10min) after the
                // full state advanced it — the non-streaming relay's omission.
                op_manager
                    .ring
                    .merge_backoff
                    .invalidate_payload_memo(key.id());
            }
            result
        }
        Err(err) => {
            if end_receive_if_contract_evicted_mid_merge(
                op_manager,
                &key,
                &err,
                state_for_telemetry.as_ref(),
                is_delta,
                &mut receiver_terminal,
            ) {
                return Ok(());
            }
            // On benign stale-version rejection (not OOG/traps/validation
            // failures; see `is_invalid_update_rejection`), check once under
            // the per-contract summary throttle whether our local summary
            // already matches the sender's non-empty summary. When it matches,
            // send our summary back so the sender refreshes its peer-summary
            // cache of us, and treat the rejection as benign: skip
            // `merge_backoff`, `delta_incompat`, and `ResyncRequest`. When the
            // throttle suppresses the check or summaries differ, this returns
            // `false` and we fall through conservatively to normal failure
            // handling so needed resyncs are never dropped.
            let summary_already_matches = if err.is_invalid_update_rejection() {
                super::send_summary_back_on_rejection_and_check_match(
                    op_manager,
                    &key,
                    sender_addr,
                    &sender_summary,
                )
                .await
            } else {
                false
            };

            // Record the merge failure for the per-contract backoff (#4861),
            // but ONLY for genuine contract-exec failures (the merge ran and the
            // contract rejected it or it timed out) that are not benign
            // summary-matched stale-version rejections.
            // `is_contract_exec_rejection` excludes queue-full (transient load)
            // and missing-contract failures (healed by the auto-fetch below).
            // A timeout gets the longer Timeout-class cooldown.
            //
            // #4864 round-6: a SCHEDULER timeout (guest never ran, blocking-pool
            // saturation) IS an exec rejection by cause-prefix, but the guest
            // never executed the delta, so it must NOT be quarantined: exclude
            // it here exactly like queue-full.
            #[allow(clippy::collapsible_if)]
            if err.is_contract_exec_rejection() && !err.is_scheduler_timeout() {
                if !summary_already_matches {
                    let class = if err.is_wasm_timeout() {
                        crate::ring::merge_backoff::MergeFailureClass::Timeout
                    } else {
                        crate::ring::merge_backoff::MergeFailureClass::Invalid
                    };
                    op_manager.ring.merge_backoff.record_failure(
                        key.id(),
                        sender_addr,
                        class,
                        payload_hash,
                    );
                    // Delta-incompatibility signal (HQk7 resync loop): an
                    // `Invalid`-class DELTA rejection is the receiver-side form of
                    // "this contract can't take deltas". We fan the same contract
                    // out to our own downstreams, so count it toward the
                    // sender-side memo that switches our broadcasts to full state.
                    // Timeout-class failures are load, not incompatibility, and
                    // full-state merges say nothing about deltas, so both are
                    // excluded. See `crate::ring::delta_incompat`.
                    if is_delta && class == crate::ring::merge_backoff::MergeFailureClass::Invalid {
                        op_manager
                            .ring
                            .delta_incompat
                            .note_delta_apply_failed(*key.id(), sender_addr);
                    }
                }
            }

            // Issue #4251: on queue-full the merge never ran, so neither
            // amplification branch below is correct: an unthrottled
            // ResyncRequest asks the sender to resend full state onto the same
            // saturated queue, and auto-fetch enqueues a GET right back onto it.
            // Skip both; the `queue_full` branch sends a rate-limited
            // ResyncRequest instead (#4857).
            //
            // #4864 round-6: a scheduler timeout (guest never ran, blocking-pool
            // saturation) is the SAME transient/load class (the delta was never
            // applied and we still hold the contract), so it takes the identical
            // heal path. Keep the name `queue_full` so the downstream branch
            // logic is untouched.
            let queue_full = err.is_contract_queue_full() || err.is_scheduler_timeout();
            if queue_full {
                // Never applied, so another host's copy is not a duplicate. A
                // payload the contract itself failed stays suppressed.
                op_manager.broadcast_dedup_cache.forget(
                    &key,
                    state_for_telemetry.as_ref(),
                    is_delta,
                );
            }

            if err.is_missing_contract_parameters() && !queue_full {
                // Missing contract parameters (e.g. parameters never stored or
                // contract evicted concurrently): a `ResyncRequest` cannot heal
                // this because `ResyncResponse` carries only state + summary
                // (never code or parameters). Route to `try_auto_fetch_contract`,
                // which fetches full code + parameters when the contract is
                // still in use and stays quiet when it was evicted (#4473).
                op_manager.try_auto_fetch_contract(
                    &key,
                    sender_addr,
                    AutoFetchReason::InboundRelay,
                );
            } else if is_delta && !queue_full && op_manager.ring.may_merge_relayed_update(&key) {
                if summary_already_matches {
                    tracing::debug!(
                        tx = %incoming_tx,
                        contract = %key,
                        sender = %sender_addr,
                        event = "delta_reject_summary_matched",
                        "UPDATE relay: skipping ResyncRequest after InvalidUpdate rejection because local summary already matches sender"
                    );
                } else {
                    // #5510: count THIS cause at the branch that DECIDES it, which
                    // is here (above the emit cap, not inside it).
                    crate::config::GlobalTestMetrics::record_delta_failure_resync();

                    // Delta application failed -> send ResyncRequest. Rate-limited
                    // per-contract (#4861): a poison contract that fails deltas from
                    // many senders must not drive a full-state resync storm. When
                    // the emit is suppressed, skip the sender summary-clear too.
                    if op_manager
                        .ring
                        .resync_emit_limiter
                        .check_and_record(*key.id())
                    {
                        if err.is_invalid_update_rejection() {
                            tracing::info!(
                                tx = %incoming_tx,
                                contract = %key,
                                sender = %sender_addr,
                                error = %err,
                                event = "delta_apply_failed",
                                "UPDATE relay: delta apply rejected by contract, sending ResyncRequest"
                            );
                        } else {
                            tracing::warn!(
                                tx = %incoming_tx,
                                contract = %key,
                                sender = %sender_addr,
                                error = %err,
                                event = "delta_apply_failed",
                                "UPDATE relay: delta apply failed, sending ResyncRequest"
                            );
                        }

                        if let Some(sender_pkl) = op_manager
                            .ring
                            .connection_manager
                            .get_peer_by_addr(sender_addr)
                        {
                            let sender_key =
                                crate::ring::PeerKey::from(sender_pkl.pub_key().clone());
                            op_manager.interest_manager.clear_peer_summary(
                                &key,
                                &sender_key,
                                crate::ring::interest::SummaryMissingReason::ClearedByDeltaApplyFailure,
                            );
                        }

                        tracing::info!(
                            tx = %incoming_tx,
                            contract = %key,
                            target = %sender_addr,
                            event = "resync_request_sent",
                            "UPDATE relay: sending ResyncRequest after delta failure"
                        );
                        // #4864 round-8: record the outstanding request so only the
                        // matching ResyncResponse from this peer is authorized (once)
                        // at the receive arm; unsolicited/replayed responses are
                        // dropped without running WASM.
                        let _correlated = op_manager
                            .ring
                            .outstanding_resync_requests
                            .record(*key.id(), sender_addr);
                        if let Err(e) = op_manager
                            .notify_node_event(NodeEvent::SendInterestMessage {
                                target: sender_addr,
                                message: InterestMessage::ResyncRequest { key },
                            })
                            .await
                        {
                            tracing::warn!(
                                tx = %incoming_tx,
                                error = %e,
                                "UPDATE relay: failed to send ResyncRequest"
                            );
                        }
                    } else {
                        crate::config::GlobalTestMetrics::record_resync_request_suppressed();
                        tracing::debug!(
                            tx = %incoming_tx,
                            contract = %key,
                            target = %sender_addr,
                            event = "resync_request_suppressed",
                            "UPDATE relay: ResyncRequest suppressed by per-contract rate limit"
                        );
                    }
                }
            } else if !is_delta && !err.is_contract_exec_rejection() && !queue_full {
                // Full state failed and the merge function did NOT reject it
                // (so contract code is missing). Trigger self-healing GET.
                // Inbound relay path → gated on `contract_in_use` (#4473).
                op_manager.try_auto_fetch_contract(
                    &key,
                    sender_addr,
                    AutoFetchReason::InboundRelay,
                );
            } else if queue_full {
                // Issue #4857: a queue-full drop is SILENT — the sender cached
                // our summary on send-Ok and will never re-send the dropped
                // change. Emit a rate-limited ResyncRequest so it re-syncs
                // (guarded on still hosting/using the contract so an evicted
                // contract never emits a futile ResyncRequest). The auto-fetch
                // branch stays suppressed on queue-full (we already hold the
                // contract). Shared with the streaming driver.
                if op_manager.ring.may_merge_relayed_update(&key) {
                    send_dropped_broadcast_resync_request(
                        op_manager,
                        key,
                        sender_addr,
                        incoming_tx,
                        DroppedBroadcastReason::QueueFull,
                    )
                    .await;
                }
            }
            return Err(err);
        }
    };

    tracing::debug!(
        tx = %incoming_tx,
        %key,
        "UPDATE relay: BroadcastTo applied"
    );

    // ── Step 5: telemetry — broadcast applied ─────────────────────────────
    receiver_terminal.mark_applied(changed, updated_value.len());
    if let Some(event) = NetEventLog::update_broadcast_applied(
        &incoming_tx,
        &op_manager.ring,
        key,
        &state_for_telemetry,
        &updated_value,
        changed,
    ) {
        op_manager.ring.register_events(Either::Left(event)).await;
    }

    if !changed {
        tracing::debug!(
            tx = %incoming_tx,
            %key,
            "UPDATE relay: BroadcastTo produced no change, ending propagation"
        );
        settle_sender_digest(op_manager, &key, &sender_summary, sender_addr).await;
        return Ok(());
    }

    op_manager
        .broadcast_tree
        .record_fresh_delivery(op_manager, key.id(), sender_addr);

    // Dashboard `updates_received` counter (issue #4828). Mirrors the
    // streaming twin `drive_relay_broadcast_to_streaming`, and must stay
    // in both: `broadcast_queue.rs` only picks the streaming variant above
    // `streaming_threshold` (default 64 KB), so this non-streaming path
    // carries every ordinary small delta — the normal River case. Before
    // #4828 only the streaming twin recorded, so an actively-receiving
    // subscriber displayed 0 (`cards.rs` renders `updates_received` as the
    // ONLY UPDATE number for subscriber nodes).
    //
    // Placed after the `!changed` guard, matching the streaming twin: a
    // broadcast that mutated nothing is not a received update.
    crate::node::network_status::record_update_received();

    tracing::debug!(
        "UPDATE relay: contract {} @ {:?} updated via BroadcastTo",
        key,
        self_location.location()
    );

    // ── Step 6: proactive summary notification ────────────────────────────
    //
    // Mirrors update.rs:806-819 — spawn a background task to notify
    // interested peers our state changed. Unregistered with
    // BackgroundTaskMonitor to match legacy timing semantics
    // (per-broadcast spawn, dies when complete). Per-broadcast
    // amplification is bounded by `should_send_summary_notification`'s
    // 100ms-per-contract throttle inside the task. The helper fetches the
    // contract's REAL summary itself (#4923) — no caller-supplied value.
    let op_mgr = op_manager.clone();
    GlobalExecutor::spawn(async move {
        super::send_proactive_summary_notification(&op_mgr, &key, sender_addr).await;
    });

    settle_sender_digest(op_manager, &key, &sender_summary, sender_addr).await;

    Ok(())
}

// ── Relay UPDATE streaming drivers ───────────────────────────────────────
//
// Streaming UPDATE relays are qualitatively simpler than streaming PUT
// relays:
//   - No upstream reply to bubble (UPDATE is fire-and-forget e2e).
//   - No downstream forward via `pipe_stream` — network propagation is
//     automatic via `BroadcastStateChange` after local apply.
//   - The driver's job = claim inbound stream → assemble → deserialize
//     payload → `update_contract` → emit telemetry + (BroadcastTo only)
//     dedup + proactive summary.
//
// Shared with slice A:
//   - `active_relay_update_txs` dedup set (tx space is unified).
//   - `RelayUpdateInflightGuard` RAII (same tx cleanup semantics).
//   - `RELAY_UPDATE_DEDUP_REJECTS` counter for dedup observability.
//
// NOT shared (slice-C-specific counters):
//   - `RELAY_UPDATE_STREAMING_INFLIGHT` / `_SPAWNED_TOTAL` /
//     `_COMPLETED_TOTAL` / `_DRIVER_CALL_COUNT` — separate streams for
//     ramp comparison, mirroring PUT slice B rationale.
//
// Fragment-level dedup is handled by `orphan_stream_registry` via
// `claim_or_wait`; tx-level dedup is handled by `active_relay_update_txs`.
// These are complementary — fragment metadata may arrive on a new tx
// while tx dedup catches wire-level retries of the metadata message.
//
// # Why tx dedup is held across `claim_or_wait`'s timeout window
//
// The driver inserts into `active_relay_update_txs` BEFORE calling
// `claim_or_wait`. Worst case (attacker sends a bogus
// `RequestUpdateStreaming` with a fabricated `stream_id` whose
// fragments never arrive), the tx entry is held for up to
// `STREAM_CLAIM_TIMEOUT` (60s) before the RAII guard drops and frees
// it. This is deliberate: releasing the tx entry before
// `claim_or_wait` returns would let a duplicate metadata message
// spawn a parallel driver that would also block on `claim_or_wait` —
// amplifying work and producing duplicate telemetry on eventual
// fragment arrival. The 60s hold is bounded, per-tx (not per-peer),
// and the stream-level dedup inside `orphan_stream_registry` still
// short-circuits real duplicates. Operators monitoring
// `RELAY_UPDATE_STREAMING_INFLIGHT` will see anomalous growth if a
// peer floods bogus stream_ids — that's the intended signal.

/// Spawn a relay driver for a fresh inbound
/// `UpdateMsg::RequestUpdateStreaming`.
///
/// Caller-side gates (in `node.rs`): `source_addr.is_some()`. Per-node
/// dedup against concurrent inbound retries is enforced by
/// `OpManager.active_relay_update_txs` inside this driver.
pub(crate) async fn start_relay_request_update_streaming(
    op_manager: Arc<OpManager>,
    incoming_tx: Transaction,
    key: ContractKey,
    stream_id: StreamId,
    total_size: u64,
    sender_addr: SocketAddr,
) -> Result<(), OpError> {
    #[cfg(any(test, feature = "testing"))]
    RELAY_UPDATE_STREAMING_DRIVER_CALL_COUNT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);

    if request_already_relayed(&op_manager, incoming_tx, &key, sender_addr) {
        return Ok(());
    }

    if !op_manager.active_relay_update_txs.insert(incoming_tx) {
        RELAY_UPDATE_DEDUP_REJECTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        tracing::debug!(
            tx = %incoming_tx,
            %key,
            %sender_addr,
            phase = "relay_update_streaming_dedup_reject",
            "UPDATE relay (driver streaming): duplicate RequestUpdateStreaming for in-flight tx, dropping"
        );
        return Ok(());
    }

    // Relay driver permit (ANT-2026-K0YQ8CG4), held by the guard until the
    // driver exits. See `admit_relay_update` for what a refusal does.
    let Some(driver_permit) =
        admit_relay_update(&op_manager, incoming_tx, &key, sender_addr, false).await
    else {
        return Ok(());
    };

    // Routing/hosting attribution (Group C): count this as a genuine relayed
    // UPDATE, mirroring the non-streaming `start_relay_request_update`.
    // `relayed_updates_total` counts relayed UPDATE *requests* toward the key;
    // `RequestUpdateStreaming` is the large-payload variant of that request, so
    // it is counted. No loopback exclusion: UPDATE relay drivers run only for
    // `source_addr.is_some()` (an internal/loopback UPDATE is dropped in
    // node.rs and never reaches this driver).
    crate::node::network_status::record_relayed_update();

    tracing::debug!(
        tx = %incoming_tx,
        %key,
        %sender_addr,
        %stream_id,
        total_size,
        phase = "relay_update_streaming_request_start",
        "UPDATE relay (driver streaming): spawning RequestUpdateStreaming driver"
    );

    // Guard pre-spawn (see `start_relay_request_update` rationale).
    RELAY_UPDATE_STREAMING_INFLIGHT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    RELAY_UPDATE_STREAMING_SPAWNED_TOTAL.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let guard = RelayUpdateStreamingInflightGuard {
        op_manager: op_manager.clone(),
        incoming_tx,
        _driver_permit: driver_permit,
    };

    GlobalExecutor::spawn(run_relay_request_update_streaming(
        guard,
        op_manager,
        incoming_tx,
        key,
        stream_id,
        total_size,
        sender_addr,
    ));
    Ok(())
}

/// Spawn a relay driver for a fresh inbound
/// `UpdateMsg::BroadcastToStreaming`, `BroadcastToStreamingV2`, or
/// `BroadcastToDeltaStreaming`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn start_relay_broadcast_to_streaming(
    op_manager: Arc<OpManager>,
    incoming_tx: Transaction,
    key: ContractKey,
    stream_id: StreamId,
    total_size: u64,
    sender_addr: SocketAddr,
    // Peers the sender says it already delivered to (#5147). Empty for the
    // legacy `BroadcastToStreaming`.
    covered: crate::ring::broadcast_coverage::CoveredPeers,
    // True for `BroadcastToDeltaStreaming`, where `state_bytes` holds delta bytes.
    is_delta: bool,
) -> Result<(), OpError> {
    #[cfg(any(test, feature = "testing"))]
    RELAY_UPDATE_STREAMING_DRIVER_CALL_COUNT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);

    if !op_manager.active_relay_update_txs.insert(incoming_tx) {
        RELAY_UPDATE_DEDUP_REJECTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        tracing::debug!(
            tx = %incoming_tx,
            %key,
            %sender_addr,
            phase = "relay_update_streaming_dedup_reject",
            "UPDATE relay (driver streaming): duplicate BroadcastToStreaming for in-flight tx, dropping"
        );
        return Ok(());
    }

    // Relay driver permit (ANT-2026-K0YQ8CG4), held by the guard until the
    // driver exits. See `admit_relay_update` for what a refusal does.
    let Some(driver_permit) =
        admit_relay_update(&op_manager, incoming_tx, &key, sender_addr, true).await
    else {
        return Ok(());
    };

    // NOT counted in `relayed_updates_total` (see `start_relay_broadcast_to`):
    // BroadcastToStreaming is update-mesh fan-out, not a relayed request.

    tracing::debug!(
        tx = %incoming_tx,
        %key,
        %sender_addr,
        %stream_id,
        total_size,
        phase = "relay_update_streaming_broadcast_start",
        "UPDATE relay (driver streaming): spawning BroadcastToStreaming driver"
    );

    RELAY_UPDATE_STREAMING_INFLIGHT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    RELAY_UPDATE_STREAMING_SPAWNED_TOTAL.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let guard = RelayUpdateStreamingInflightGuard {
        op_manager: op_manager.clone(),
        incoming_tx,
        _driver_permit: driver_permit,
    };

    GlobalExecutor::spawn(run_relay_broadcast_to_streaming(
        guard,
        op_manager,
        incoming_tx,
        key,
        stream_id,
        total_size,
        sender_addr,
        covered,
        is_delta,
    ));
    Ok(())
}

/// RAII guard for streaming relay UPDATE drivers. Mirrors slice A's
/// `RelayUpdateInflightGuard` but uses the streaming-specific counters.
/// Still cleans up `active_relay_update_txs` (unified tx space).
struct RelayUpdateStreamingInflightGuard {
    op_manager: Arc<OpManager>,
    incoming_tx: Transaction,
    /// Relay driver permit (ANT-2026-K0YQ8CG4), released with the guard.
    _driver_permit: crate::operations::relay_admission::RelayDriverPermit,
}

impl Drop for RelayUpdateStreamingInflightGuard {
    fn drop(&mut self) {
        self.op_manager
            .active_relay_update_txs
            .remove(&self.incoming_tx);
        RELAY_UPDATE_STREAMING_INFLIGHT.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        RELAY_UPDATE_STREAMING_COMPLETED_TOTAL.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

async fn run_relay_request_update_streaming(
    guard: RelayUpdateStreamingInflightGuard,
    op_manager: Arc<OpManager>,
    incoming_tx: Transaction,
    key: ContractKey,
    stream_id: StreamId,
    total_size: u64,
    sender_addr: SocketAddr,
) {
    let _guard = guard;

    if let Err(err) = drive_relay_request_update_streaming(
        &op_manager,
        incoming_tx,
        key,
        stream_id,
        total_size,
        sender_addr,
    )
    .await
    {
        log_relay_update_driver_error(
            &incoming_tx,
            &key,
            &err,
            "relay_update_streaming_request_error",
            "UPDATE relay (driver streaming): RequestUpdateStreaming driver returned error",
        );
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_relay_broadcast_to_streaming(
    guard: RelayUpdateStreamingInflightGuard,
    op_manager: Arc<OpManager>,
    incoming_tx: Transaction,
    key: ContractKey,
    stream_id: StreamId,
    total_size: u64,
    sender_addr: SocketAddr,
    covered: crate::ring::broadcast_coverage::CoveredPeers,
    is_delta: bool,
) {
    let _guard = guard;

    if let Err(err) = drive_relay_broadcast_to_streaming(
        &op_manager,
        incoming_tx,
        key,
        stream_id,
        total_size,
        sender_addr,
        covered,
        is_delta,
    )
    .await
    {
        log_relay_update_driver_error(
            &incoming_tx,
            &key,
            &err,
            "relay_update_streaming_broadcast_error",
            "UPDATE relay (driver streaming): BroadcastToStreaming driver returned error",
        );
    }
}

/// Inner driver for `RequestUpdateStreaming`. Mirrors the legacy
/// handler at `update.rs:871-1071`:
///
/// 1. Claim inbound stream via orphan registry (atomic dedup on
///    `stream_id`).
/// 2. Assemble stream data.
/// 3. Deserialize `UpdateStreamingPayload`.
/// 4. `update_contract` (state update — related contracts preserved).
/// 5. Emit `update_success` telemetry.
///
/// Network propagation is automatic via `BroadcastStateChange`.
async fn drive_relay_request_update_streaming(
    op_manager: &OpManager,
    incoming_tx: Transaction,
    key: ContractKey,
    stream_id: StreamId,
    total_size: u64,
    sender_addr: SocketAddr,
) -> Result<(), OpError> {
    use crate::operations::orphan_streams::{OrphanStreamError, STREAM_CLAIM_TIMEOUT};

    tracing::info!(
        tx = %incoming_tx,
        contract = %key,
        %stream_id,
        total_size,
        "UPDATE relay (driver streaming): processing RequestUpdateStreaming"
    );

    // Validate advertised `total_size` BEFORE claiming the stream.
    // `UpdateStreamingPayload` carries `related_contracts` (up to
    // `WEBSOCKET_MAX_MESSAGE_SIZE` = 100 MiB) plus `value` (up to
    // `MAX_STATE_SIZE` = 50 MiB), so its wire ceiling is
    // `MAX_STREAM_TOTAL_BYTES` (158 MiB, see `streaming.rs`).
    let max_update_stream_bytes =
        crate::transport::peer_connection::streaming::MAX_STREAM_TOTAL_BYTES;
    if total_size == 0 || total_size > max_update_stream_bytes {
        op_manager
            .orphan_stream_registry()
            .abandon_claim(sender_addr, stream_id);
        tracing::warn!(
            tx = %incoming_tx,
            contract = %key,
            %stream_id,
            total_size,
            max_bytes = max_update_stream_bytes,
            sender = %sender_addr,
            "UPDATE relay (driver streaming): rejecting invalid RequestUpdateStreaming advertised total_size"
        );
        return Err(OpError::invalid_transition(incoming_tx));
    }

    // Step 1: claim stream.
    let stream_handle = match op_manager
        .orphan_stream_registry()
        .claim_or_wait(sender_addr, stream_id, STREAM_CLAIM_TIMEOUT)
        .await
    {
        Ok(handle) => handle,
        Err(OrphanStreamError::AlreadyClaimed) => {
            tracing::debug!(
                tx = %incoming_tx,
                %stream_id,
                "UPDATE relay (driver streaming): RequestUpdateStreaming skipped — stream already claimed (dedup)"
            );
            return Ok(());
        }
        Err(e @ OrphanStreamError::Disconnected) => {
            tracing::warn!(
                tx = %incoming_tx,
                %stream_id,
                error = %e,
                "UPDATE relay (driver streaming): failed to claim stream from orphan registry (peer disconnected)"
            );
            return Err(OpError::OrphanStreamClaimFailed);
        }
        Err(e) => {
            tracing::error!(
                tx = %incoming_tx,
                %stream_id,
                error = %e,
                "UPDATE relay (driver streaming): failed to claim stream from orphan registry"
            );
            return Err(OpError::OrphanStreamClaimFailed);
        }
    };

    // Verify transport stream length BEFORE awaiting assembly so a peer cannot
    // advertise a small `total_size` in the control header while streaming a
    // larger payload on `stream_id`.
    let handle_bytes = stream_handle.total_bytes();
    if handle_bytes != total_size || handle_bytes > max_update_stream_bytes {
        stream_handle.cancel();
        tracing::warn!(
            tx = %incoming_tx,
            contract = %key,
            %stream_id,
            handle_bytes,
            advertised = total_size,
            sender = %sender_addr,
            "UPDATE relay (driver streaming): RequestUpdateStreaming stream length mismatches advertised total_size"
        );
        return Err(OpError::invalid_transition(incoming_tx));
    }

    // Step 2: assemble stream, then trade the handle for its charge: the
    // transport buffer is freed before deserialization and WASM merge, while
    // the connection's `InboundStreamBudget` stays charged until this driver
    // ends, since the payload stays in memory at least that long. (After a
    // handler timeout the queued merge outlives the driver, and the handler's
    // queue limits are what bound it.)
    let stream_data = match stream_handle.assemble().await {
        Ok(data) => {
            tracing::debug!(
                tx = %incoming_tx,
                %stream_id,
                assembled_size = data.len(),
                expected_size = total_size,
                "UPDATE relay (driver streaming): stream assembled"
            );
            data
        }
        Err(e) => {
            stream_handle.cancel();
            tracing::error!(
                tx = %incoming_tx,
                %stream_id,
                error = %e,
                "UPDATE relay (driver streaming): failed to assemble stream"
            );
            return Err(OpError::StreamCancelled);
        }
    };
    let _inbound_charge = stream_handle.into_charge();

    if stream_data.len() as u64 != total_size {
        tracing::warn!(
            tx = %incoming_tx,
            contract = %key,
            %stream_id,
            assembled = stream_data.len(),
            expected = total_size,
            sender = %sender_addr,
            "UPDATE relay (driver streaming): RequestUpdateStreaming assembled size mismatches advertised total_size"
        );
        return Err(OpError::invalid_transition(incoming_tx));
    }

    // Step 3: bounded bincode deserialize (rejecting trailing garbage), then
    // drop `stream_data` immediately so the raw wire buffer is not retained on
    // this async frame across forwarding or WASM merge.
    use bincode::Options;
    let payload: UpdateStreamingPayload = match bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .reject_trailing_bytes()
        .with_limit(stream_data.len() as u64)
        .deserialize(&stream_data)
    {
        Ok(p) => p,
        Err(e) => {
            tracing::error!(
                tx = %incoming_tx,
                error = %e,
                "UPDATE relay (driver streaming): failed to deserialize UpdateStreamingPayload"
            );
            return Err(OpError::invalid_transition(incoming_tx));
        }
    };
    drop(stream_data);

    let UpdateStreamingPayload {
        related_contracts,
        value,
    } = payload;

    if value.size() > crate::wasm_runtime::MAX_STATE_SIZE {
        tracing::warn!(
            tx = %incoming_tx,
            contract = %key,
            %stream_id,
            state_bytes = value.size(),
            limit_bytes = crate::wasm_runtime::MAX_STATE_SIZE,
            sender = %sender_addr,
            "UPDATE relay (driver streaming): rejecting oversized RequestUpdateStreaming state"
        );
        return Err(OpError::invalid_transition(incoming_tx));
    }

    if !op_manager.ring.may_merge_relayed_update(&key) {
        tracing::debug!(
            tx = %incoming_tx,
            %key,
            "UPDATE relay (driver streaming): RequestUpdateStreaming not merged, \
             contract is not hosted here; forwarding"
        );
        // The non-streaming driver sees the gate refuse as well and takes its
        // forward path.
        return drive_relay_request_update(
            op_manager,
            incoming_tx,
            key,
            related_contracts,
            value,
            sender_addr,
        )
        .await;
    }

    // Step 4: apply update. BroadcastStateChange propagates automatically.
    let UpdateExecution {
        value: updated_value,
        changed,
    } = match super::update_contract(
        op_manager,
        key,
        value.clone(),
        // See the non-streaming relay apply: a peer's map is not applied here.
        RelatedContracts::default(),
        crate::contract::Priority::NetworkRelay,
        crate::node::ApplyOrigin::NetworkRelay,
        // A streaming `RequestUpdateStreaming` names no delivery targets; see
        // the non-streaming twin.
        crate::ring::broadcast_coverage::BroadcastOrigin::local(),
    )
    .await
    {
        Ok(exec) => exec,
        // #5809: the contract was evicted after the gate above. Hand the
        // request to the non-streaming driver, as the gate's own refusal
        // does: it sees the contract is no longer held and forwards it.
        Err(OpError::RelayedApplyLostContract { .. }) => {
            return drive_relay_request_update(
                op_manager,
                incoming_tx,
                key,
                related_contracts,
                value,
                sender_addr,
            )
            .await;
        }
        Err(err) => return Err(err),
    };

    // Step 5: telemetry.
    let hash_after = Some(state_hash_full(&updated_value));
    if let Some(requester_pkl) = op_manager
        .ring
        .connection_manager
        .get_peer_by_addr(sender_addr)
    {
        if let Some(event) = NetEventLog::update_success(
            &incoming_tx,
            &op_manager.ring,
            key,
            requester_pkl,
            None, // No before-hash for streaming (legacy match).
            hash_after,
            Some(updated_value.len()),
        ) {
            op_manager.ring.register_events(Either::Left(event)).await;
        }
    }

    if changed {
        tracing::debug!(
            tx = %incoming_tx,
            %key,
            "UPDATE relay (driver streaming): RequestUpdateStreaming succeeded, state changed"
        );
    } else {
        tracing::debug!(
            tx = %incoming_tx,
            %key,
            "UPDATE relay (driver streaming): RequestUpdateStreaming yielded no state change"
        );
    }

    Ok(())
}

/// Maximum serialized size of a `BroadcastStreamingPayload` stream (full state
/// or delta up to `MAX_STATE_SIZE`, plus sender summary up to `MAX_STATE_SIZE`,
/// plus framing margin). Prevents a malicious peer from pushing a 158 MiB
/// transport stream into broadcast assembly.
const MAX_BROADCAST_STREAM_BYTES: u64 =
    (2 * crate::wasm_runtime::MAX_STATE_SIZE + 1024 * 1024) as u64;

/// Inner driver for `BroadcastToStreaming`, `BroadcastToStreamingV2`, and
/// `BroadcastToDeltaStreaming`. Mirrors the legacy handler at `update.rs:1073-1366`:
///
/// 1. Claim inbound stream.
/// 2. Assemble stream.
/// 3. Deserialize `BroadcastStreamingPayload`.
/// 4. Update sender's cached summary.
/// 5. Dedup check against broadcast_dedup_cache (BEFORE WASM merge).
/// 6. Telemetry: `update_broadcast_received`.
/// 7. `update_contract` (state update).
/// 8. On success: telemetry + proactive summary notification.
/// 9. On failure: classify via `log_broadcast_to_streaming_failure`;
///    `try_auto_fetch_contract` on real failure,
///    `send_summary_back_on_rejection_and_check_match` on benign stale-version.
#[allow(clippy::too_many_arguments)]
async fn drive_relay_broadcast_to_streaming(
    op_manager: &OpManager,
    incoming_tx: Transaction,
    key: ContractKey,
    stream_id: StreamId,
    total_size: u64,
    sender_addr: SocketAddr,
    covered: crate::ring::broadcast_coverage::CoveredPeers,
    is_delta: bool,
) -> Result<(), OpError> {
    use crate::operations::orphan_streams::{OrphanStreamError, STREAM_CLAIM_TIMEOUT};
    use bincode::Options as _;

    tracing::info!(
        tx = %incoming_tx,
        contract = %key,
        %stream_id,
        total_size,
        is_delta,
        sender = %sender_addr,
        "UPDATE relay (driver streaming): processing BroadcastToStreaming"
    );

    // Reject unhosted contracts BEFORE claiming or assembling the stream so a
    // peer cannot force multi-MB stream assembly for contracts we do not host.
    if !op_manager.ring.may_merge_relayed_update(&key) {
        op_manager
            .orphan_stream_registry()
            .abandon_claim(sender_addr, stream_id);
        count_receiver_skip(
            op_manager,
            &key,
            super::propagation_stats::PropagationEvent::RxNotHosted,
        );
        return Ok(());
    }

    // Validate advertised `total_size` BEFORE claiming the stream so a peer
    // cannot force a 158 MiB stream allocation.
    if total_size == 0 || total_size > MAX_BROADCAST_STREAM_BYTES {
        op_manager
            .orphan_stream_registry()
            .abandon_claim(sender_addr, stream_id);
        tracing::warn!(
            tx = %incoming_tx,
            contract = %key,
            %stream_id,
            total_size,
            is_delta,
            max_bytes = MAX_BROADCAST_STREAM_BYTES,
            sender = %sender_addr,
            "UPDATE relay (driver streaming): rejecting invalid advertised total_size"
        );
        return Err(OpError::invalid_transition(incoming_tx));
    }

    // Step 1: claim stream.
    let stream_handle = match op_manager
        .orphan_stream_registry()
        .claim_or_wait(sender_addr, stream_id, STREAM_CLAIM_TIMEOUT)
        .await
    {
        Ok(handle) => handle,
        Err(OrphanStreamError::AlreadyClaimed) => {
            tracing::debug!(
                tx = %incoming_tx,
                %stream_id,
                is_delta,
                "UPDATE relay (driver streaming): BroadcastToStreaming skipped (stream already claimed)"
            );
            return Ok(());
        }
        Err(e @ OrphanStreamError::Disconnected) => {
            tracing::warn!(
                tx = %incoming_tx,
                %stream_id,
                is_delta,
                error = %e,
                "UPDATE relay (driver streaming): failed to claim stream from orphan registry (broadcast, peer disconnected)"
            );
            return Err(OpError::OrphanStreamClaimFailed);
        }
        Err(e) => {
            tracing::error!(
                tx = %incoming_tx,
                %stream_id,
                is_delta,
                error = %e,
                "UPDATE relay (driver streaming): failed to claim stream from orphan registry (broadcast)"
            );
            // The sender may count the broadcast as delivered all the same, so
            // repair it like the other drops.
            if matches!(e, OrphanStreamError::Refused)
                && op_manager.ring.may_merge_relayed_update(&key)
            {
                send_dropped_broadcast_resync_request(
                    op_manager,
                    key,
                    sender_addr,
                    incoming_tx,
                    DroppedBroadcastReason::StreamRefused,
                )
                .await;
            }
            return Err(OpError::OrphanStreamClaimFailed);
        }
    };

    // Verify transport stream length BEFORE awaiting assembly so a peer cannot
    // advertise a small `total_size` in the control header while streaming up
    // to `MAX_STREAM_TOTAL_BYTES` (~158 MiB) on `stream_id`.
    let handle_bytes = stream_handle.total_bytes();
    if handle_bytes != total_size || handle_bytes > MAX_BROADCAST_STREAM_BYTES {
        stream_handle.cancel();
        tracing::warn!(
            tx = %incoming_tx,
            contract = %key,
            %stream_id,
            handle_bytes,
            advertised = total_size,
            is_delta,
            sender = %sender_addr,
            "UPDATE relay (driver streaming): stream length mismatches advertised total_size"
        );
        return Err(OpError::invalid_transition(incoming_tx));
    }

    // Step 2: assemble stream, then trade the handle for its charge: the
    // transport buffer is freed before deserialization and WASM merge, while
    // the connection's `InboundStreamBudget` stays charged until this driver
    // ends, since the payload stays in memory at least that long. (After a
    // handler timeout the queued merge outlives the driver, and the handler's
    // queue limits are what bound it.)
    let stream_data = match stream_handle.assemble().await {
        Ok(data) => {
            tracing::debug!(
                tx = %incoming_tx,
                %stream_id,
                assembled_size = data.len(),
                expected_size = total_size,
                is_delta,
                "UPDATE relay (driver streaming): stream assembled (broadcast)"
            );
            data
        }
        Err(e) => {
            stream_handle.cancel();
            tracing::error!(
                tx = %incoming_tx,
                %stream_id,
                is_delta,
                error = %e,
                "UPDATE relay (driver streaming): failed to assemble stream (broadcast)"
            );
            return Err(OpError::StreamCancelled);
        }
    };
    let _inbound_charge = stream_handle.into_charge();

    if stream_data.len() as u64 != total_size {
        tracing::warn!(
            tx = %incoming_tx,
            contract = %key,
            %stream_id,
            assembled = stream_data.len(),
            advertised = total_size,
            is_delta,
            sender = %sender_addr,
            "UPDATE relay (driver streaming): assembled stream length mismatches total_size"
        );
        return Err(OpError::invalid_transition(incoming_tx));
    }

    // Step 3: bounded bincode deserialize (rejecting trailing garbage), then
    // drop `stream_data` immediately so the raw wire buffer is not retained on
    // this async frame across merge.
    let payload: BroadcastStreamingPayload = match bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .reject_trailing_bytes()
        .with_limit(stream_data.len() as u64)
        .deserialize(&stream_data)
    {
        Ok(p) => p,
        Err(e) => {
            tracing::error!(
                tx = %incoming_tx,
                is_delta,
                error = %e,
                "UPDATE relay (driver streaming): failed to deserialize BroadcastStreamingPayload"
            );
            return Err(OpError::invalid_transition(incoming_tx));
        }
    };
    drop(stream_data);

    let BroadcastStreamingPayload {
        state_bytes,
        sender_summary_bytes,
    } = payload;

    // Enforce `MAX_STATE_SIZE` on both inner payloads before delegating so an
    // oversized delta or summary cannot enter dedup/summary cloning or WASM.
    if state_bytes.len() > crate::wasm_runtime::MAX_STATE_SIZE
        || sender_summary_bytes.len() > crate::wasm_runtime::MAX_STATE_SIZE
    {
        tracing::warn!(
            tx = %incoming_tx,
            contract = %key,
            %stream_id,
            payload_bytes = state_bytes.len(),
            summary_bytes = sender_summary_bytes.len(),
            limit_bytes = crate::wasm_runtime::MAX_STATE_SIZE,
            is_delta,
            sender = %sender_addr,
            "UPDATE relay (driver streaming): rejecting oversized inner broadcast payload"
        );
        return Err(OpError::invalid_transition(incoming_tx));
    }
    let sender_summary_bytes =
        usable_sender_summary(op_manager, &key, sender_summary_bytes, sender_addr);

    if is_delta {
        drive_relay_broadcast_to(
            op_manager,
            incoming_tx,
            key,
            DeltaOrFullState::Delta(state_bytes),
            sender_summary_bytes,
            sender_addr,
            covered,
            true,
        )
        .await
    } else {
        apply_streaming_broadcast(
            op_manager,
            incoming_tx,
            key,
            state_bytes,
            sender_summary_bytes,
            sender_addr,
            covered,
        )
        .await
    }
}

/// Apply an assembled streaming full-state broadcast (steps 4-9 of
/// `drive_relay_broadcast_to_streaming`): update the sender's cached summary,
/// dedup, WASM-merge the full state, classify failures, and fan out the
/// proactive summary. Extracted from the driver so the #4857 queue-full heal on
/// the streaming path is unit-testable without the transport stream plumbing
/// (steps 1-3: claim + assemble + deserialize).
#[allow(clippy::too_many_arguments)]
async fn apply_streaming_broadcast(
    op_manager: &OpManager,
    incoming_tx: Transaction,
    key: ContractKey,
    state_bytes: Vec<u8>,
    sender_summary_bytes: Vec<u8>,
    sender_addr: SocketAddr,
    covered: crate::ring::broadcast_coverage::CoveredPeers,
) -> Result<(), OpError> {
    if !op_manager.ring.may_merge_relayed_update(&key) {
        count_receiver_skip(
            op_manager,
            &key,
            super::propagation_stats::PropagationEvent::RxNotHosted,
        );
        return Ok(());
    }
    let mut receiver_terminal = op_manager
        .payload_mix
        .receiver_terminal_guard(false, state_bytes.len());
    // Step 4: update sender's cached summary. Same self-reported provenance
    // and the same empty-means-could-not-summarize guard as the non-streaming
    // BroadcastTo arm above.
    seed_sender_summary_from_broadcast(op_manager, &key, &sender_summary_bytes, sender_addr);

    // Step 5: dedup cache BEFORE merge (mirrors non-streaming slice A
    // ordering; skipping WASM merge on duplicate broadcast is the key
    // amplifier mitigation). This helper handles full-state streams only
    // (`is_delta = false`); streamed deltas delegate to `drive_relay_broadcast_to`.
    if op_manager.broadcast_dedup_cache.check_and_insert(
        &key,
        &state_bytes,
        false,
        op_manager.interest_manager.now(),
    ) {
        receiver_terminal.mark_dedup();
        count_receiver_skip(
            op_manager,
            &key,
            super::propagation_stats::PropagationEvent::RxDedup,
        );
        let dup_hash = op_manager
            .ring
            .applied_payloads
            .payload_hash(false, &state_bytes);
        op_manager.broadcast_tree.maybe_send_prune_on_duplicate(
            op_manager,
            key,
            sender_addr,
            dup_hash,
            true,
        );
        tracing::debug!(
            tx = %incoming_tx,
            %key,
            "UPDATE relay (driver streaming): BroadcastToStreaming skipped — duplicate payload (dedup hit)"
        );
        return Ok(());
    }

    // Step 5a: already-applied check BEFORE merge. Same rule and ordering as
    // the non-streaming driver's step 3a; streaming is always full state.
    if op_manager.ring.applied_payloads.contains(
        &key,
        op_manager
            .ring
            .applied_payloads
            .payload_hash(false, &state_bytes),
    ) {
        receiver_terminal.mark_already_applied();
        count_receiver_skip(
            op_manager,
            &key,
            super::propagation_stats::PropagationEvent::RxAlreadyApplied,
        );
        let stream_dup_hash = op_manager
            .ring
            .applied_payloads
            .payload_hash(false, &state_bytes);
        op_manager.broadcast_tree.maybe_send_prune_on_duplicate(
            op_manager,
            key,
            sender_addr,
            stream_dup_hash,
            true,
        );
        tracing::debug!(
            tx = %incoming_tx,
            %key,
            "UPDATE relay (driver streaming): BroadcastToStreaming skipped, payload already merged into local state"
        );
        return Ok(());
    }

    let stream_applied_hash = op_manager
        .ring
        .applied_payloads
        .payload_hash(false, &state_bytes);
    op_manager.broadcast_tree.record_first_arrival(
        key.id(),
        stream_applied_hash,
        sender_addr,
        op_manager.ring.time_source.now(),
    );

    // Step 5b: merge-failure backoff gate (#4861). Same rule as the
    // non-streaming driver's step 3b, including when the dedup entry is
    // forgotten; streaming is always full state (`is_delta = false`). A skip
    // here sends no ResyncRequest. The only one this driver sends is for a
    // merge that never ran (queue full or scheduler timeout, below).
    let stream_payload_hash = crate::ring::merge_backoff::merge_payload_hash(false, &state_bytes);
    match op_manager
        .ring
        .merge_backoff
        .check(key.id(), sender_addr, stream_payload_hash)
    {
        crate::ring::merge_backoff::MergeDecision::Allow => {}
        decision @ (crate::ring::merge_backoff::MergeDecision::InBackoff
        | crate::ring::merge_backoff::MergeDecision::KnownFailedPayload) => {
            receiver_terminal.mark_backoff();
            if decision == crate::ring::merge_backoff::MergeDecision::InBackoff {
                op_manager
                    .broadcast_dedup_cache
                    .forget(&key, &state_bytes, false);
            }
            count_receiver_skip(
                op_manager,
                &key,
                super::propagation_stats::PropagationEvent::RxBackoff,
            );
            crate::config::GlobalTestMetrics::record_merge_suppressed_by_backoff();
            tracing::debug!(
                tx = %incoming_tx,
                %key,
                ?decision,
                "UPDATE relay (driver streaming): merge skipped — contract in merge-failure backoff"
            );
            return Ok(());
        }
    }

    // One copy of the state, shared by telemetry, the merge and the failure
    // handling below.
    let state_for_telemetry = WrappedState::from(state_bytes);

    // Step 6: telemetry — broadcast received.
    if let Some(requester_pkl) = op_manager
        .ring
        .connection_manager
        .get_peer_by_addr(sender_addr)
    {
        if let Some(event) = NetEventLog::update_broadcast_received(
            &incoming_tx,
            &op_manager.ring,
            key,
            requester_pkl,
            state_for_telemetry.clone(),
        ) {
            op_manager.ring.register_events(Either::Left(event)).await;
        }
    }

    // Step 7: WASM merge.
    let update_result = super::update_contract(
        op_manager,
        key,
        state_for_telemetry.clone(),
        RelatedContracts::default(),
        crate::contract::Priority::NetworkRelay,
        crate::node::ApplyOrigin::NetworkRelay,
        resolve_covered_peers(op_manager, &key, &incoming_tx, sender_addr, &covered),
    )
    .await;

    let UpdateExecution {
        value: updated_value,
        changed,
    } = match update_result {
        Ok(exec) => {
            // Strictly delta-only reset (#4861): a streaming full-state broadcast
            // merge is mechanically the SAME operation as a ResyncResponse apply
            // (a WASM merge of an incoming FULL STATE), so the fork-oscillation
            // trap applies identically — a large forked contract would oscillate
            // via streaming full states and reset its own backoff on every flip,
            // so the backoff would never trip. Only a clean DELTA apply proves the
            // receiver shared the sender's base (genuine convergence). Streaming
            // is always full state, so it NEVER resets the backoff here; a
            // recovered contract's entry simply ages out via the reaper if
            // failures stop.
            //
            // BUT a state-advancing full-state apply (exec.changed) invalidates
            // the failed-payload MEMO's premise: a delta that failed against the
            // OLD state may be valid against the new one (#4864 round-4 P2). This
            // clears ONLY the memo — NOT any cooldown channel — so it is NOT a
            // backoff reset (the delta-only no-reset doctrine stands; the
            // streaming pin still forbids resetting the backoff here).
            if exec.changed {
                op_manager
                    .ring
                    .merge_backoff
                    .invalidate_payload_memo(key.id());
                // Per-contract merge budget (#6190): see the non-streaming driver.
                op_manager
                    .ring
                    .contract_merge_budget
                    .charge_changed(*key.id());
            }
            exec
        }
        Err(err) => {
            if end_receive_if_contract_evicted_mid_merge(
                op_manager,
                &key,
                &err,
                state_for_telemetry.as_ref(),
                false,
                &mut receiver_terminal,
            ) {
                return Ok(());
            }
            // Same check as the non-streaming driver: a stale-version rejection
            // from a sender whose summary equals ours is benign, so send our
            // summary back and do not count it toward the merge backoff.
            let summary_already_matches = err.is_invalid_update_rejection()
                && super::send_summary_back_on_rejection_and_check_match(
                    op_manager,
                    &key,
                    sender_addr,
                    &super::SenderSummary::Bytes(sender_summary_bytes),
                )
                .await;

            // Record poison-contract merge failures for the backoff (#4861),
            // same classification as the non-streaming driver: only genuine
            // contract-exec rejections, timeout → longer cooldown. #4864 round-6:
            // exclude a scheduler timeout (guest never ran) just like the
            // non-streaming driver — it must not quarantine the contract.
            if err.is_contract_exec_rejection()
                && !err.is_scheduler_timeout()
                && !summary_already_matches
            {
                let class = if err.is_wasm_timeout() {
                    crate::ring::merge_backoff::MergeFailureClass::Timeout
                } else {
                    crate::ring::merge_backoff::MergeFailureClass::Invalid
                };
                op_manager.ring.merge_backoff.record_failure(
                    key.id(),
                    sender_addr,
                    class,
                    stream_payload_hash,
                );
            }

            // #4864 round-6: a scheduler timeout (guest never ran, blocking-pool
            // saturation) is the SAME transient/load class as queue-full — heal
            // via ResyncRequest, no auto-fetch (we still hold the contract).
            // `log_broadcast_to_streaming_failure` already returns false for it
            // (it is an exec rejection), so the auto-fetch branch stays
            // suppressed; keep the name `queue_full` so the heal arm is untouched.
            let queue_full = err.is_contract_queue_full() || err.is_scheduler_timeout();
            if queue_full {
                // Same rule as the non-streaming driver: never applied, so
                // another host's copy is not a duplicate.
                op_manager
                    .broadcast_dedup_cache
                    .forget(&key, state_for_telemetry.as_ref(), false);
            }

            // Real failure: self-heal via try_auto_fetch_contract. A benign
            // stale-version rejection was already answered above.
            if super::log_broadcast_to_streaming_failure(&incoming_tx, &key, &err) {
                // Inbound broadcast relay path → gated on `contract_in_use` (#4473).
                op_manager.try_auto_fetch_contract(
                    &key,
                    sender_addr,
                    AutoFetchReason::InboundRelay,
                );
            } else if queue_full {
                // Issue #4857 on the STREAMING full-state path: identical
                // poisoning to the non-streaming driver. A delivered streaming
                // full-state broadcast caches the peer summary
                // (broadcast_queue.rs → record_streaming_delivery →
                // record_delivery_to_interest), so a queue-full drop here leaves
                // the sender believing we are current while our subsequent CRDT
                // deltas merge onto a diverged base WITHOUT error — the
                // delta-apply-failure heal never fires. Emit the same
                // rate-limited ResyncRequest as the non-streaming path when the
                // contract is still hosted or in use.
                if op_manager.ring.may_merge_relayed_update(&key) {
                    send_dropped_broadcast_resync_request(
                        op_manager,
                        key,
                        sender_addr,
                        incoming_tx,
                        DroppedBroadcastReason::QueueFull,
                    )
                    .await;
                }
            }
            return Err(err);
        }
    };

    // Step 8: telemetry — broadcast applied + proactive summary.
    receiver_terminal.mark_applied(changed, updated_value.len());
    if let Some(event) = NetEventLog::update_broadcast_applied(
        &incoming_tx,
        &op_manager.ring,
        key,
        &state_for_telemetry,
        &updated_value,
        changed,
    ) {
        op_manager.ring.register_events(Either::Left(event)).await;
    }

    if !changed {
        tracing::debug!(
            tx = %incoming_tx,
            %key,
            "UPDATE relay (driver streaming): BroadcastToStreaming produced no change"
        );
        return Ok(());
    }

    op_manager
        .broadcast_tree
        .record_fresh_delivery(op_manager, key.id(), sender_addr);

    crate::node::network_status::record_update_received();
    tracing::debug!(
        tx = %incoming_tx,
        %key,
        "UPDATE relay (driver streaming): BroadcastToStreaming applied (state changed)"
    );

    // The helper fetches the contract's REAL summary itself (#4923) — no
    // caller-supplied value.
    let op_mgr = op_manager.clone();
    GlobalExecutor::spawn(async move {
        super::send_proactive_summary_notification(&op_mgr, &key, sender_addr).await;
    });

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `start_client_update` must acquire a `ClientOpGuard` before
    /// the `GlobalExecutor::spawn` and move it into the spawned
    /// future. See the sibling pin in `put/op_ctx_task.rs` for the
    /// full rationale (shutdown drain depends on the per-driver
    /// counter; without it the gateway tears down peer connections
    /// mid-UPDATE on auto-update).
    #[test]
    fn start_client_update_acquires_inflight_guard_before_spawn() {
        let src = include_str!("op_ctx_task.rs");
        let entry = src
            .find("pub(crate) async fn start_client_update(")
            .expect("start_client_update must exist");
        let after_spawn = src[entry..]
            .find("GlobalExecutor::spawn(")
            .expect("start_client_update must spawn a driver task");
        let before_spawn = &src[entry..entry + after_spawn];
        assert!(
            before_spawn.contains("op_manager.admit_client_op()"),
            "start_client_update must call op_manager.admit_client_op() \
             before GlobalExecutor::spawn (atomic admission gate + \
             counter bump; closes the Codex r2 TOCTOU)."
        );
        assert!(
            before_spawn.contains("OpError::NodeShuttingDown"),
            "start_client_update must early-return OpError::NodeShuttingDown \
             on a refused admission."
        );
        let spawned = &src[entry + after_spawn..];
        let block_end = spawned
            .find("\n    Ok(client_tx)")
            .expect("start_client_update must return Ok(client_tx)");
        let spawn_block = &spawned[..block_end];
        assert!(
            spawn_block.contains("let _inflight_guard = inflight_guard;"),
            "the ClientOpGuard must be moved into the spawned future."
        );
    }

    /// Phase 7 egress self-block pin (#4300). `start_client_update` MUST
    /// reject a banned contract BEFORE spawning the driver. Mirrors the
    /// receive-side `update_dispatch_gates_banned_contracts` pin in
    /// `ring/contract_ban_list.rs`. See the sibling pin in
    /// `put/op_ctx_task.rs` for the full rationale. The delegate-driven
    /// broadcast fan-out is gated separately at
    /// `handle_broadcast_state_change` in p2p_protoc.rs (pinned there).
    #[test]
    fn start_client_update_gates_banned_contracts_before_spawn() {
        let src = include_str!("op_ctx_task.rs");
        let entry = src
            .find("pub(crate) async fn start_client_update(")
            .expect("start_client_update must exist");
        let after_spawn = src[entry..]
            .find("GlobalExecutor::spawn(")
            .expect("start_client_update must spawn a driver task");
        let before_spawn = &src[entry..entry + after_spawn];
        assert!(
            before_spawn.contains("reject_if_contract_banned"),
            "start_client_update must call reject_if_contract_banned() \
             before GlobalExecutor::spawn so a banned contract's UPDATE \
             is rejected with a typed error instead of being driven to \
             peers (#4300 egress self-block)."
        );
    }

    /// Phase 7 egress self-block pin (#4300). The typed
    /// `OpError::ContractBanned` raised by the egress gate MUST be
    /// translated to a client-visible error in `report_op_init_error`
    /// (`client_events.rs`). The match there is exhaustive (no wildcard),
    /// so a missing arm fails to compile — but this pin documents the
    /// requirement and fails loudly if someone routes ContractBanned to
    /// an inappropriate handler (e.g. silently swallows it).
    #[test]
    fn report_op_init_error_handles_contract_banned() {
        let src = include_str!("../../client_events.rs");
        assert!(
            src.contains("OpError::ContractBanned"),
            "report_op_init_error in client_events.rs must explicitly \
             handle OpError::ContractBanned so the egress self-block \
             (#4300) surfaces a typed error to the client instead of a \
             silent proceed-then-timeout."
        );
    }

    /// Guard: `client_events.rs` must call `start_client_update` for both the
    /// routed and legacy UPDATE paths, not the legacy `request_update`.
    #[test]
    fn client_events_calls_start_client_update() {
        let src = include_str!("../../client_events.rs");
        // The routed path and legacy path should both reference start_client_update
        assert!(
            src.contains("op_ctx_task::start_client_update"),
            "client_events.rs must call update::op_ctx_task::start_client_update \
             for client-initiated UPDATEs (not the legacy request_update path)"
        );
        // The legacy request_update should no longer be called from client_events
        // for client-initiated UPDATEs. It may still be referenced elsewhere
        // (relay paths, imports), so we check specifically in the UPDATE handler section.
        let update_section = src
            .split("ContractRequest::Update")
            .nth(1)
            .expect("client_events.rs must contain a ContractRequest::Update handler");
        // Truncate to the next ContractRequest variant to avoid false positives
        let update_section = update_section
            .split("ContractRequest::")
            .next()
            .unwrap_or(update_section);
        assert!(
            !update_section.contains("request_update("),
            "client_events.rs UPDATE handler must NOT call request_update() directly \
             — it should use op_ctx_task::start_client_update instead"
        );
    }

    /// Guard: the driver must use `send_client_result` (which emits
    /// `TransactionCompleted`) rather than raw `result_router_tx.try_send`.
    #[test]
    fn driver_uses_send_client_result_not_raw_try_send() {
        let src = include_str!("op_ctx_task.rs");
        assert!(
            src.contains("send_client_result"),
            "driver must use op_manager.send_client_result() for result delivery"
        );
        // Verify the production functions (`deliver_outcome`, `drive_client_update`)
        // never call `.result_router_tx.try_send(` — only comments/docs mention it.
        // Extract deliver_outcome body as the critical section.
        let deliver_fn = src
            .find("fn deliver_outcome(")
            .expect("deliver_outcome must exist");
        let deliver_body = &src[deliver_fn..];
        // Take up to the next top-level function or #[cfg(test)]
        let end = deliver_body
            .find("#[cfg(test)]")
            .unwrap_or(deliver_body.len());
        let deliver_body = &deliver_body[..end];
        assert!(
            deliver_body.contains("send_client_result("),
            "deliver_outcome must call send_client_result"
        );
    }

    /// Guard: `deliver_outcome` must call `op_manager.completed(client_tx)`
    /// BEFORE every `op_manager.send_client_result(...)` call so a client
    /// receiving its UPDATE response cannot coalesce its next UPDATE onto the
    /// finished tx. Uses `production_source` + `extract_fn_body` + statement-
    /// position line scanning so comments or test text cannot satisfy the pin.
    #[test]
    fn driver_calls_completed() {
        let prod = production_source(include_str!("op_ctx_task.rs"));
        let deliver_body = extract_fn_body(prod, "fn deliver_outcome(");
        let mut completed_line = None;
        let mut publish_lines = Vec::new();
        for (idx, raw_line) in deliver_body.lines().enumerate() {
            let line = raw_line.trim();
            if line.starts_with("//") {
                continue;
            }
            if line.starts_with("op_manager.completed(") {
                completed_line.get_or_insert(idx);
            }
            if line.starts_with("op_manager.send_client_result(") {
                publish_lines.push(idx);
            }
        }
        let completed_line =
            completed_line.expect("deliver_outcome must call op_manager.completed()");
        assert!(
            !publish_lines.is_empty(),
            "deliver_outcome must call op_manager.send_client_result()"
        );
        for publish_line in publish_lines {
            assert!(
                completed_line < publish_line,
                "deliver_outcome must call op_manager.completed() (line {completed_line}) \
                 before every op_manager.send_client_result() (line {publish_line})"
            );
        }
    }

    /// Guard: the driver must call `update_contract` to preserve all side
    /// effects (WASM merge, state persistence, BroadcastStateChange emission,
    /// delegate notifications, dashboard last-updated telemetry via
    /// `Ring::record_contract_update`).
    #[test]
    fn driver_calls_update_contract() {
        let src = include_str!("op_ctx_task.rs");
        assert!(
            src.contains("update_contract("),
            "driver must call update_contract() to preserve WASM merge + \
             BroadcastStateChange + persistence side effects"
        );
    }

    /// Source-grep pin (#4361 / #4365): the client UPDATE driver must
    /// consult `bootstrap_gateway_target` when neither the proximity
    /// cache nor `closest_potentially_hosting` yields a target, so a
    /// freshly-bootstrapped node (empty ring) routes the UPDATE through a
    /// configured gateway. In the hosting case this propagates the update
    /// instead of applying it locally to no audience; in the not-hosting
    /// case it lets the existing missing-params auto-fetch + retry path
    /// prime the local store from the gateway rather than failing flat.
    #[test]
    fn drive_client_update_uses_bootstrap_gateway_fallback() {
        // Brace-matched `extract_fn_body` over `production_source()` (not a
        // `"\nasync fn "` EOF scan): the scan bounded this pin only by
        // function ordering — if `drive_client_update` ever became the last
        // top-level `async fn`, its "body" would run to EOF and swallow the
        // test module (the defect that neutered the PUT streaming pin, #4635
        // review). Brace-matching bounds it structurally instead.
        const SOURCE: &str = include_str!("op_ctx_task.rs");
        let prod = production_source(SOURCE);
        let body = extract_fn_body(prod, "fn client_update_target(");
        assert!(
            body.contains("bootstrap_gateway_target("),
            "client_update_target must fall back to bootstrap_gateway_target \
             on an empty ring instead of applying locally to no audience or \
             failing with NoHostingPeers (#4361 / #4365)"
        );
        // The exclusion predicate must skip this node's own address, matching
        // the skip list passed to closest_potentially_hosting — not a no-op.
        assert!(
            body.contains("bootstrap_gateway_target(op_manager, |addr| addr == sender_addr)"),
            "drive_client_update must exclude its own address (sender_addr) \
             when selecting the bootstrap gateway (#4361 / #4365)"
        );
    }

    // ── Relay UPDATE driver structural pin tests. These pin the
    // driver SOURCE against documented invariants; a future change
    // that breaks any invariant should fail
    // these before sim runs catch the consequence. Behavioral tests for
    // the dispatch gate live in commit 2.

    /// Pin: relay drivers must NOT call `send_and_await` anywhere. UPDATE
    /// is fire-and-forget end-to-end; introducing a `send_and_await`
    /// reintroduces the four-amplifier surface that hit phase-5 GET.
    #[test]
    fn relay_drivers_never_call_send_and_await() {
        let src = include_str!("op_ctx_task.rs");
        // Find the relay driver section (everything between the relay
        // marker comment and the test module).
        // Skip past the section header / module-level scope doc comment
        // (which references variant names by design) by anchoring on the
        // first relay entry-point fn.
        let relay_start = src
            .find("pub(crate) async fn start_relay_request_update(")
            .expect("start_relay_request_update not found");
        let relay_end = src
            .find("#[cfg(test)]")
            .expect("test module marker not found");
        let relay_src = &src[relay_start..relay_end];
        // Match call-site forms only (`.send_and_await(` /
        // `send_and_await(`), so doc comments mentioning the symbol
        // don't trip the lint.
        assert!(
            !relay_src.contains(".send_and_await("),
            "Relay UPDATE drivers MUST NOT call send_and_await. UPDATE is \
             fire-and-forget; introducing a wait reintroduces phase-5 GET's \
             amplifier surface."
        );
    }

    /// Pin: `RequestUpdate` driver must call `send_fire_and_forget` for
    /// the forward path (single forward, no retry, no ack).
    #[test]
    fn relay_request_update_uses_fire_and_forget() {
        let src = include_str!("op_ctx_task.rs");
        let driver_start = src
            .find("async fn drive_relay_request_update(")
            .expect("drive_relay_request_update not found");
        let driver_end_marker = src[driver_start..]
            .find("\n}")
            .expect("driver body end not found");
        let driver_src = &src[driver_start..driver_start + driver_end_marker];
        assert!(
            driver_src.contains("send_fire_and_forget"),
            "drive_relay_request_update must use send_fire_and_forget for the \
             forward path"
        );
    }

    /// Pin: `BroadcastTo` driver must check the dedup cache BEFORE calling
    /// `update_contract`. If the order flips, duplicate broadcasts re-run
    /// the WASM merge and amplify executor cost N-fold.
    #[test]
    fn broadcast_to_dedup_runs_before_merge() {
        let src = include_str!("op_ctx_task.rs");
        let driver_start = src
            .find("async fn drive_relay_broadcast_to(")
            .expect("drive_relay_broadcast_to not found");
        let driver_end_marker = src[driver_start..]
            .find("\n}")
            .expect("driver body end not found");
        let driver_src = &src[driver_start..driver_start + driver_end_marker];

        let dedup_pos = driver_src
            .find("broadcast_dedup_cache.check_and_insert")
            .expect("dedup cache check missing in BroadcastTo driver");
        let merge_pos = driver_src
            .find("super::update_contract(")
            .expect("update_contract call missing in BroadcastTo driver");
        assert!(
            dedup_pos < merge_pos,
            "broadcast_dedup_cache.check_and_insert MUST appear before \
             update_contract() in drive_relay_broadcast_to. If the order \
             flips, duplicate broadcasts re-run WASM merge and amplify cost."
        );
    }

    /// Pin: `BroadcastTo` driver must send `ResyncRequest` on delta apply
    /// failure (before returning the error). Without this, peers stay out
    /// of sync indefinitely on delta divergence.
    #[test]
    fn broadcast_to_sends_resync_on_delta_failure() {
        let src = include_str!("op_ctx_task.rs");
        let driver_start = src
            .find("async fn drive_relay_broadcast_to(")
            .expect("drive_relay_broadcast_to not found");
        let driver_src = &src[driver_start..];
        assert!(
            driver_src.contains("InterestMessage::ResyncRequest"),
            "drive_relay_broadcast_to must emit InterestMessage::ResyncRequest \
             when a delta payload fails to apply (mirrors legacy update.rs:745-758)."
        );
    }

    /// Pin: `BroadcastTo` driver must call `try_auto_fetch_contract` on
    /// full-state failure that is NOT a contract execution rejection. This
    /// is the self-healing recovery path for missing contract code.
    #[test]
    fn broadcast_to_triggers_auto_fetch_on_full_state_failure() {
        let src = include_str!("op_ctx_task.rs");
        let driver_start = src
            .find("async fn drive_relay_broadcast_to(")
            .expect("drive_relay_broadcast_to not found");
        let driver_src = &src[driver_start..];
        assert!(
            driver_src.contains("try_auto_fetch_contract"),
            "drive_relay_broadcast_to must call try_auto_fetch_contract on \
             non-rejection full-state failures (mirrors legacy update.rs:764)."
        );
    }

    /// Pin: `BroadcastTo` driver must spawn the proactive summary
    /// notification background task on a successful state change. Skipping
    /// it causes peers to repeatedly broadcast stale data.
    #[test]
    fn broadcast_to_spawns_proactive_summary() {
        let src = include_str!("op_ctx_task.rs");
        let driver_start = src
            .find("async fn drive_relay_broadcast_to(")
            .expect("drive_relay_broadcast_to not found");
        let driver_src = &src[driver_start..];
        assert!(
            driver_src.contains("send_proactive_summary_notification"),
            "drive_relay_broadcast_to must spawn send_proactive_summary_notification \
             after a successful state change (mirrors legacy update.rs:806-819)."
        );
    }

    /// Pin: on `is_invalid_update_rejection()` (benign stale-version
    /// rejection, NOT OOG/traps/validation failures), the driver MUST call
    /// `send_summary_back_on_rejection_and_check_match` so the sender's cached peer
    /// summary of us converges. Without this, the sender keeps
    /// full-state-ing identical content to us every interest cycle; see
    /// PR description for the production evidence and the
    /// `broadcast_queue.rs:352-356` full-state fallback that this
    /// counteracts.
    #[test]
    fn broadcast_to_sends_summary_back_on_rejection() {
        let src = include_str!("op_ctx_task.rs");
        let driver_start = src
            .find("async fn drive_relay_broadcast_to(")
            .expect("drive_relay_broadcast_to not found");
        // Scope to the driver body only.
        let after_start = &src[driver_start + 1..];
        let end_offset = after_start
            .find("\nasync fn ")
            .or_else(|| after_start.find("\n#[cfg(test)]"))
            .unwrap_or(after_start.len());
        let driver_src = &src[driver_start..driver_start + 1 + end_offset];

        assert!(
            driver_src.contains("err.is_invalid_update_rejection()"),
            "drive_relay_broadcast_to must gate summary-back on \
             is_invalid_update_rejection (not is_contract_exec_rejection): \
             the broader predicate matches OOG/traps which are \
             attacker-inducible and must not amplify into summary-back"
        );
        assert!(
            driver_src.contains("send_summary_back_on_rejection_and_check_match("),
            "drive_relay_broadcast_to must call send_summary_back_on_rejection_and_check_match \
             when the WASM merge rejects — otherwise the sender's cached view \
             of us stays wrong and it keeps full-state-broadcasting identical \
             content"
        );
    }

    /// Pin (HQk7 resync loop): the BroadcastTo driver must feed the
    /// delta-incompatibility memo on BOTH edges — arm it on an
    /// `Invalid`-class DELTA rejection (receiver-side signal that the
    /// contract can't take deltas) and clear it on a successful delta apply
    /// (self-heal). If either call is dropped, the sender-side full-state
    /// fallback in `broadcast_to_single_peer` either never arms (the doomed
    /// delta → ResyncRequest → full-state loop resumes) or never heals (a
    /// recovered contract is stuck on full-state sends until TTL expiry).
    /// See `crate::ring::delta_incompat`.
    #[test]
    fn broadcast_to_feeds_delta_incompat_memo() {
        let driver_src = broadcast_to_driver_src();

        // Arm: inside the exec-rejection failure classification, gated on
        // is_delta AND the Invalid class (Timeout is load, not
        // incompatibility; full-state merges say nothing about deltas).
        let arm_pos = driver_src
            .find(".note_delta_apply_failed(")
            .expect("drive_relay_broadcast_to must arm the delta-incompat memo on delta failure");
        assert!(
            driver_src.contains(
                "if is_delta && class == crate::ring::merge_backoff::MergeFailureClass::Invalid"
            ),
            "the delta-incompat arm must be gated on is_delta AND the Invalid \
             failure class — arming on Timeout (load) or full-state failures \
             would flip healthy contracts to full-state fan-out"
        );

        // Clear: inside the `if is_delta` success arm, next to the backoff
        // reset (the same delta-only convergence signal).
        let clear_pos = driver_src
            .find(".record_delta_success(")
            .expect("drive_relay_broadcast_to must clear the delta-incompat memo on delta success");
        let is_delta_gate_pos = driver_src
            .find("if is_delta {")
            .expect("is_delta success gate not found");
        assert!(
            is_delta_gate_pos < clear_pos && clear_pos < arm_pos,
            "record_delta_success must sit inside the `if is_delta` success arm \
             (delta-only signal), before the failure classification \
             (order: is_delta gate {is_delta_gate_pos} < clear {clear_pos} < arm {arm_pos})"
        );
    }

    /// Helper: return the source of `drive_relay_broadcast_to`'s body,
    /// bounded to the next top-level `async fn` / test module.
    #[cfg(test)]
    fn broadcast_to_driver_src() -> &'static str {
        let src = include_str!("op_ctx_task.rs");
        let start = src
            .find("async fn drive_relay_broadcast_to(")
            .expect("drive_relay_broadcast_to not found");
        let after = &src[start + 1..];
        let end = after
            .find("\nasync fn ")
            .or_else(|| after.find("\n#[cfg(test)]"))
            .unwrap_or(after.len());
        &src[start..start + 1 + end]
    }

    /// Pin (#4861): the merge-failure backoff gate MUST run AFTER the dedup
    /// check and BEFORE `update_contract`. If it ran after the merge, a poison
    /// contract would still re-run the (failing, expensive) WASM merge on every
    /// inbound broadcast — the exact CPU churn the backoff exists to stop.
    #[test]
    fn broadcast_to_backoff_gate_runs_before_merge() {
        let driver_src = broadcast_to_driver_src();
        let dedup_pos = driver_src
            .find("broadcast_dedup_cache.check_and_insert")
            .expect("dedup check missing");
        let backoff_pos = driver_src
            .find(".check(key.id(), sender_addr, payload_hash)")
            .expect("merge_backoff.check gate missing in BroadcastTo driver");
        let merge_pos = driver_src
            .find("super::update_contract(")
            .expect("update_contract call missing");
        assert!(
            dedup_pos < backoff_pos && backoff_pos < merge_pos,
            "merge_backoff.check MUST appear after the dedup check and before \
             update_contract() (order: dedup {dedup_pos} < backoff {backoff_pos} \
             < merge {merge_pos})"
        );
    }

    /// Pin (#4861): the backoff reset MUST be gated on `is_delta` (only a
    /// successful DELTA merge resets — a full-state apply proves nothing about
    /// convergence, see the fork-oscillation note), and a failure MUST be
    /// recorded — but ONLY for genuine contract-exec rejections. Gating
    /// `record_failure` on `is_contract_exec_rejection()` excludes queue-full
    /// (transient load) and missing-contract failures (healed by auto-fetch);
    /// backing either off would block recovery.
    #[test]
    fn broadcast_to_backoff_records_success_and_gated_failure() {
        let driver_src = broadcast_to_driver_src();
        let success_pos = driver_src
            .find(".record_success_from_sender(")
            .expect("drive_relay_broadcast_to must clear the backoff on a successful merge");
        // The reset must be gated on is_delta (delta-only convergence signal).
        let is_delta_gate_pos = driver_src
            .find("if is_delta {")
            .expect("backoff reset must be gated on `if is_delta` (#4861)");
        assert!(
            is_delta_gate_pos < success_pos,
            "merge_backoff.record_success_from_sender MUST be inside an `if is_delta` \
             gate so a full-state apply does not reset the backoff (#4861 fork oscillation)"
        );
        let record_pos = driver_src
            .find(".record_failure(")
            .expect("merge_backoff.record_failure missing in BroadcastTo driver");
        // The record_failure must be inside an is_contract_exec_rejection guard
        // that ALSO excludes scheduler timeouts (#4864 round-6): a scheduler
        // timeout is an exec rejection by cause-prefix but the guest never ran,
        // so it must not create a backoff entry.
        let guard_pos = driver_src
            .find("if err.is_contract_exec_rejection() && !err.is_scheduler_timeout() {")
            .expect(
                "record_failure must be gated on \
                 is_contract_exec_rejection() && !err.is_scheduler_timeout()",
            );
        assert!(
            guard_pos < record_pos,
            "merge_backoff.record_failure MUST be gated on \
             is_contract_exec_rejection() so queue-full and missing-contract \
             failures do NOT create a backoff entry (#4861)"
        );
        // #4864 round-6: the same guard must exclude a scheduler timeout via
        // !err.is_scheduler_timeout() — the guest-never-ran case takes the
        // transient (queue-full-style) path, never the contract quarantine.
        assert!(
            driver_src.contains("!err.is_scheduler_timeout()"),
            "the record gate MUST exclude scheduler timeouts via \
             !err.is_scheduler_timeout() (#4864 round-6): a queued-never-ran \
             merge must not quarantine the contract"
        );
        assert!(
            driver_src.contains("is_wasm_timeout()"),
            "the failure class must distinguish a WASM timeout (longer cooldown) \
             via is_wasm_timeout()"
        );
    }

    /// Pin (#4861): the `ResyncRequest` emission on delta-apply failure MUST be
    /// gated by the per-contract emit rate limiter, and the sender summary-clear
    /// MUST live inside that gate (it is part of the resync handshake — clearing
    /// it without emitting would force the sender to full-state us next cycle).
    #[test]
    fn broadcast_to_resync_emit_is_rate_limited() {
        let driver_src = broadcast_to_driver_src();
        // Match the field name (fmt-stable) rather than the full method call,
        // which rustfmt may break across lines.
        let gate_pos = driver_src
            .find("resync_emit_limiter")
            .expect("ResyncRequest emit must be gated by resync_emit_limiter");
        let summary_clear_pos = driver_src
            .find("clear_peer_summary(")
            .expect("sender summary-clear missing");
        assert!(
            driver_src.contains("SummaryMissingReason::ClearedByDeltaApplyFailure"),
            "the sender summary-clear must be tagged ClearedByDeltaApplyFailure \
             so #4961 can attribute the full_no_their_summary_tracked arm to \
             this path"
        );
        let resync_pos = driver_src
            .find("InterestMessage::ResyncRequest")
            .expect("ResyncRequest emission missing");
        assert!(
            gate_pos < summary_clear_pos && summary_clear_pos < resync_pos,
            "emit rate-limit gate ({gate_pos}) must wrap BOTH the summary-clear \
             ({summary_clear_pos}) and the ResyncRequest emission ({resync_pos})"
        );
        assert!(
            driver_src.contains("record_resync_request_suppressed()"),
            "the suppressed branch must record the resync-request-suppressed metric"
        );
    }

    /// Pin (#4861): the streaming full-state merge path must carry the same
    /// backoff gate + record wiring (a poison contract must be quarantined on
    /// the streaming path too). The streaming merge logic lives in
    /// `apply_streaming_broadcast` (steps 4-9), which
    /// `drive_relay_broadcast_to_streaming` delegates to after assembling the
    /// stream — scrape that function, not the thin transport wrapper.
    #[test]
    fn broadcast_to_streaming_has_backoff_wiring() {
        let src = include_str!("op_ctx_task.rs");
        let start = src
            .find("async fn apply_streaming_broadcast(")
            .expect("apply_streaming_broadcast (streaming merge path) not found");
        let after = &src[start + 1..];
        let end = after
            .find("\nasync fn ")
            .or_else(|| after.find("\n#[cfg(test)]"))
            .unwrap_or(after.len());
        let driver_src = &src[start..start + 1 + end];

        // Match the args (fmt-stable) rather than `merge_backoff.check(`, which
        // rustfmt breaks across lines here (the longer `stream_payload_hash`
        // pushes the chain over the chain-width limit).
        let backoff_pos = driver_src
            .find(".check(key.id(), sender_addr, stream_payload_hash)")
            .expect("streaming merge path missing merge_backoff.check gate");
        let merge_pos = driver_src
            .find("super::update_contract(")
            .expect("streaming merge path missing update_contract");
        assert!(
            backoff_pos < merge_pos,
            "streaming merge_backoff.check MUST run before update_contract"
        );
        // Strictly delta-only reset (#4861): streaming is always full state, and
        // a full-state merge is the same fork-flippable operation as a resync
        // apply, so the streaming path must NOT reset the backoff. (Assemble
        // the needle so this literal is not a self-referential match.)
        // Match any `record_success*` variant (record_success_from_sender /
        // record_success_local) — the streaming full-state path must call none.
        let record_success = concat!("record_", "success");
        assert!(
            !driver_src.contains(record_success),
            "streaming path must NOT reset the backoff — a full-state merge is \
             not convergence evidence (only a clean DELTA apply is). See #4861."
        );
        assert!(
            driver_src.contains(".record_failure(")
                && driver_src.contains("is_contract_exec_rejection()"),
            "streaming path must record gated failures like the non-streaming driver"
        );
        // #4864 round-7: the streaming record gate MUST also exclude scheduler
        // timeouts (the guest-never-ran, queued-on-a-saturated-pool case), exactly
        // like the relay driver (pinned in
        // broadcast_to_backoff_records_success_and_gated_failure). Without this
        // needle a refactor dropping the exclusion from the streaming driver would
        // silently re-quarantine a healthy contract on transient scheduler
        // overload — the round-6/7 regression this exclusion exists to prevent.
        assert!(
            driver_src.contains("!err.is_scheduler_timeout()"),
            "streaming record gate MUST exclude scheduler timeouts \
             (!err.is_scheduler_timeout(), #4864 round-6/7): a queued-never-ran \
             failure is transient load, not a contract fault — mirror of the relay pin"
        );
    }

    /// Pin (#4864 review P2): a successful client-local DELTA merge in
    /// `drive_client_update` MUST reset the merge-failure backoff (so a contract
    /// a local client recovers stops suppressing inbound broadcasts), gated
    /// delta-only (a client full-state update proves nothing).
    #[test]
    fn client_local_delta_success_resets_backoff() {
        let src = include_str!("op_ctx_task.rs");
        let start = src
            .find("async fn drive_client_update(")
            .expect("drive_client_update not found");
        let after = &src[start + 1..];
        let end = after
            .find("\nasync fn ")
            .or_else(|| after.find("\n#[cfg(test)]"))
            .unwrap_or(after.len());
        let body = &src[start..start + 1 + end];
        let success = concat!(".record_", "success_local(");
        assert!(
            body.contains(success),
            "drive_client_update must reset the backoff on a successful merge via \
             record_success_local (contract-wide only, not per-sender) (#4864 P2)"
        );
        assert!(
            body.contains("is_delta_update"),
            "the client-local backoff reset must be gated delta-only (is_delta_update)"
        );
    }

    /// Pin: both relay drivers MUST gate on
    /// `active_relay_update_txs` to reject duplicate inbound
    /// messages for an in-flight tx (amplification guard).
    #[test]
    fn relay_drivers_use_per_node_dedup_gate() {
        let src = include_str!("op_ctx_task.rs");
        let request_start = src
            .find("pub(crate) async fn start_relay_request_update(")
            .expect("start_relay_request_update not found");
        let broadcast_start = src
            .find("pub(crate) async fn start_relay_broadcast_to(")
            .expect("start_relay_broadcast_to not found");

        // Take ~1KB of body after each entry — enough to cover the dedup
        // gate but not the rest of the file.
        let req_body = &src[request_start..request_start + 1500];
        let bc_body = &src[broadcast_start..broadcast_start + 1500];
        assert!(
            req_body.contains("active_relay_update_txs.insert"),
            "start_relay_request_update must check active_relay_update_txs"
        );
        assert!(
            bc_body.contains("active_relay_update_txs.insert"),
            "start_relay_broadcast_to must check active_relay_update_txs"
        );
    }

    /// Pin: dedup gate must increment `RELAY_UPDATE_DEDUP_REJECTS` when it
    /// rejects a duplicate. Without the counter, the regression
    /// signal is invisible to `FREENET_MEMORY_STATS` operators.
    #[test]
    fn dedup_rejection_increments_counter() {
        let src = include_str!("op_ctx_task.rs");
        // Restrict to the production driver section so the test source's
        // own grep references don't enter the iteration.
        let relay_start = src
            .find("pub(crate) async fn start_relay_request_update(")
            .expect("start_relay_request_update not found");
        let relay_end = src
            .find("#[cfg(test)]")
            .expect("test module marker not found");
        let relay_src = &src[relay_start..relay_end];

        let sites: Vec<&str> = relay_src
            .split("active_relay_update_txs.insert(incoming_tx)")
            .skip(1)
            .collect();
        assert_eq!(
            sites.len(),
            4,
            "expected four dedup sites (RequestUpdate + BroadcastTo + \
             RequestUpdateStreaming + BroadcastToStreaming)"
        );
        for (idx, section) in sites.iter().enumerate() {
            let window = &section[..500.min(section.len())];
            assert!(
                window.contains("RELAY_UPDATE_DEDUP_REJECTS.fetch_add"),
                "dedup gate site #{idx} does not increment RELAY_UPDATE_DEDUP_REJECTS"
            );
        }
    }

    /// Pin: the RAII guard must remove from `active_relay_update_txs` on
    /// drop. Without this, a panicking driver would permanently block
    /// future drivers for the same tx.
    #[test]
    fn raii_guard_clears_dedup_set_on_drop() {
        let src = include_str!("op_ctx_task.rs");
        let drop_start = src
            .find("impl Drop for RelayUpdateInflightGuard")
            .expect("RelayUpdateInflightGuard Drop impl not found");
        let drop_body = &src[drop_start..drop_start + 600];
        assert!(
            drop_body.contains("active_relay_update_txs"),
            "RelayUpdateInflightGuard::drop must remove from active_relay_update_txs"
        );
        assert!(
            drop_body.contains("RELAY_UPDATE_INFLIGHT.fetch_sub"),
            "RelayUpdateInflightGuard::drop must decrement RELAY_UPDATE_INFLIGHT"
        );
        assert!(
            drop_body.contains("RELAY_UPDATE_COMPLETED_TOTAL.fetch_add"),
            "RelayUpdateInflightGuard::drop must increment RELAY_UPDATE_COMPLETED_TOTAL"
        );
    }

    /// Pin: the slice A non-streaming drivers (`drive_relay_request_update`
    /// / `drive_relay_broadcast_to`) must NOT reference the streaming
    /// wire variants. Streaming logic lives in the slice C drivers.
    #[test]
    fn slice_a_drivers_do_not_touch_streaming_variants() {
        let src = include_str!("op_ctx_task.rs");
        for driver_name in ["drive_relay_request_update(", "drive_relay_broadcast_to("] {
            let start = src
                .find(&format!("async fn {driver_name}"))
                .unwrap_or_else(|| panic!("{driver_name} not found"));
            // End at the fn's closing brace at column 0 — "\n}\n" — which
            // is the cargo-fmt-canonical shape for a top-level fn body.
            let after = &src[start..];
            let end = after.find("\n}\n").expect("fn body end not found");
            let driver_src = &after[..end];
            assert!(
                !driver_src.contains("RequestUpdateStreaming"),
                "{driver_name} (slice A) must not reference RequestUpdateStreaming"
            );
            assert!(
                !driver_src.contains("BroadcastToStreaming"),
                "{driver_name} (slice A) must not reference BroadcastToStreaming"
            );
            assert!(
                !driver_src.contains("BroadcastToDeltaStreaming"),
                "{driver_name} (slice A) must not reference BroadcastToDeltaStreaming"
            );
        }
    }

    // ── Streaming relay driver structural pin tests ─────────────────────

    /// Pin: streaming drivers must exist and be public at the
    /// crate level.
    #[test]
    fn slice_c_streaming_drivers_exist() {
        let src = include_str!("op_ctx_task.rs");
        assert!(
            src.contains("pub(crate) async fn start_relay_request_update_streaming("),
            "start_relay_request_update_streaming must exist (slice C entry point)"
        );
        assert!(
            src.contains("pub(crate) async fn start_relay_broadcast_to_streaming("),
            "start_relay_broadcast_to_streaming must exist (slice C entry point)"
        );
    }

    /// Pin: streaming drivers must gate on `active_relay_update_txs`
    /// (unified tx dedup set across slices A and C).
    #[test]
    fn slice_c_drivers_use_tx_dedup_gate() {
        let src = include_str!("op_ctx_task.rs");
        for entry in [
            "pub(crate) async fn start_relay_request_update_streaming(",
            "pub(crate) async fn start_relay_broadcast_to_streaming(",
        ] {
            let start = src.find(entry).unwrap_or_else(|| panic!("{entry} missing"));
            let body = &src[start..start + 1500];
            assert!(
                body.contains("active_relay_update_txs.insert"),
                "{entry} must insert into active_relay_update_txs for per-tx dedup"
            );
            assert!(
                body.contains("RELAY_UPDATE_DEDUP_REJECTS.fetch_add"),
                "{entry} must increment RELAY_UPDATE_DEDUP_REJECTS on dedup reject"
            );
        }
    }

    /// Pin: streaming drivers must claim via
    /// `orphan_stream_registry().claim_or_wait` — this is the atomic
    /// stream-level dedup that prevents duplicate assembly runs.
    #[test]
    fn slice_c_drivers_claim_orphan_stream() {
        let src = include_str!("op_ctx_task.rs");
        for driver in [
            "drive_relay_request_update_streaming(",
            "drive_relay_broadcast_to_streaming(",
        ] {
            let start = src
                .find(&format!("async fn {driver}"))
                .unwrap_or_else(|| panic!("{driver} not found"));
            let after = &src[start + 1..];
            let end = after
                .find("\nasync fn ")
                .or_else(|| after.find("\n#[cfg(test)]"))
                .unwrap_or(after.len());
            let driver_src = &src[start..start + 1 + end];
            assert!(
                driver_src.contains("orphan_stream_registry()"),
                "{driver} must claim via orphan_stream_registry() for atomic \
                 stream dedup"
            );
            assert!(
                driver_src.contains("claim_or_wait("),
                "{driver} must use claim_or_wait on the orphan stream registry"
            );
        }
    }

    /// Pin: streaming drivers are fire-and-forget. They MUST NOT call
    /// `send_and_await` (no upstream reply) and MUST NOT call
    /// `pipe_stream` (propagation is via BroadcastStateChange, not
    /// explicit forward).
    #[test]
    fn slice_c_drivers_are_fire_and_forget() {
        let src = include_str!("op_ctx_task.rs");
        for driver in [
            "drive_relay_request_update_streaming(",
            "drive_relay_broadcast_to_streaming(",
        ] {
            let start = src
                .find(&format!("async fn {driver}"))
                .unwrap_or_else(|| panic!("{driver} not found"));
            let after = &src[start + 1..];
            let end = after
                .find("\nasync fn ")
                .or_else(|| after.find("\n#[cfg(test)]"))
                .unwrap_or(after.len());
            let driver_src = &src[start..start + 1 + end];
            assert!(
                !driver_src.contains(".send_and_await("),
                "{driver} must not call send_and_await — UPDATE streaming is \
                 fire-and-forget"
            );
            assert!(
                !driver_src.contains(".pipe_stream("),
                "{driver} must not call pipe_stream — streaming UPDATE relay \
                 propagation is via BroadcastStateChange after local apply, \
                 not explicit downstream piping"
            );
        }
    }

    /// Pin: `BroadcastToStreaming` driver must check dedup cache BEFORE
    /// calling `update_contract`. If the order flips, duplicate
    /// broadcasts re-run WASM merge and amplify cost.
    #[test]
    fn broadcast_to_streaming_dedup_runs_before_merge() {
        let src = include_str!("op_ctx_task.rs");
        let start = src
            .find("async fn apply_streaming_broadcast(")
            .expect("apply_streaming_broadcast not found");
        let after = &src[start + 1..];
        let end = after
            .find("\nasync fn ")
            .or_else(|| after.find("\n#[cfg(test)]"))
            .unwrap_or(after.len());
        let driver_src = &src[start..start + 1 + end];

        let dedup_pos = driver_src
            .find("broadcast_dedup_cache.check_and_insert")
            .expect("dedup check missing in BroadcastToStreaming driver");
        let merge_pos = driver_src
            .find("super::update_contract(")
            .expect("update_contract call missing in BroadcastToStreaming driver");
        assert!(
            dedup_pos < merge_pos,
            "broadcast_dedup_cache.check_and_insert MUST appear before \
             update_contract() in apply_streaming_broadcast"
        );
    }

    /// Issue #4857 / #4251 reconciliation pin (+ #4864 round-4). On a queue-full
    /// broadcast drop, BOTH broadcast drivers must emit a RATE-LIMITED
    /// `ResyncRequest` — neither suppress it (permanent divergence, #4857) nor
    /// emit it unthrottled (full-state storm, #4251). Both route through the
    /// shared `send_dropped_broadcast_resync_request` helper, which gates the
    /// `InterestMessage::ResyncRequest` emit behind BOTH the per-(contract, sender)
    /// `begin_resync_request` throttle AND the global per-contract
    /// `resync_emit_limiter` cap (each a `!gate { return; }` guard before the
    /// emit). Auto-fetch stays suppressed on each driver's queue-full arm.
    #[test]
    fn broadcast_to_sends_throttled_resync_on_queue_full() {
        let src = include_str!("op_ctx_task.rs");

        // Slice a top-level `async fn NAME(` body out of the source (up to the
        // next top-level `async fn` or the test module).
        let fn_body = |name: &str| -> &str {
            let start = src.find(name).unwrap_or_else(|| panic!("{name} not found"));
            let after = &src[start + 1..];
            // Terminate on ANY fn opener, not just `async fn` (review finding
            // 19). Plain `fn`s sit between the async ones this pin slices —
            // `jittered_resync_retry_delay` between the two resync fns,
            // `seed_sender_summary_from_broadcast` before the broadcast driver
            // — so an `async fn`-only terminator ran a slice straight through
            // them into the NEXT async fn, and a gate deleted from the sliced
            // function would still satisfy the pin as long as the same
            // identifier appeared anywhere downstream. Taking the MINIMUM
            // rather than the first match matters: the openers are not in
            // source order.
            let end = [
                "\nasync fn ",
                "\nfn ",
                "\npub async fn ",
                "\npub fn ",
                "\npub(",
            ]
            .iter()
            .filter_map(|kw| after.find(kw))
            .chain(after.find("\n#[cfg(test)]"))
            .min()
            .unwrap_or(after.len());
            &src[start..start + 1 + end]
        };
        // Slice the queue-full match arm (from `marker` up to its closing
        // `return Err(err);`) out of a driver body.
        let queue_full_arm = |body: &'static str, marker: &str| -> &'static str {
            let arm_start = body
                .find(marker)
                .unwrap_or_else(|| panic!("queue-full arm `{marker}` missing"));
            let arm_end = body[arm_start..]
                .find("return Err(err);")
                .expect("return after queue-full arm missing");
            &body[arm_start..arm_start + arm_end]
        };

        // Non-streaming driver delegates to the helper and does NOT auto-fetch.
        // #4864 round-6: the `queue_full` local now also folds in a scheduler
        // timeout (transient load, same heal path), so the classification is
        // `is_contract_queue_full() || is_scheduler_timeout()`.
        let ns = fn_body("async fn drive_relay_broadcast_to(");
        assert!(
            ns.contains(
                "let queue_full = err.is_contract_queue_full() || err.is_scheduler_timeout();"
            ),
            "drive_relay_broadcast_to must still classify queue-full and fold in \
             scheduler timeouts (#4251, #4864 round-6)"
        );
        let ns_arm = queue_full_arm(ns, "} else if queue_full {");
        assert!(
            ns_arm.contains("send_dropped_broadcast_resync_request("),
            "drive_relay_broadcast_to queue-full arm MUST delegate to \
             send_dropped_broadcast_resync_request (heals #4857)"
        );
        assert!(
            !ns_arm.contains("try_auto_fetch_contract"),
            "drive_relay_broadcast_to queue-full arm must NOT auto-fetch (#4251)"
        );

        // Streaming path: the queue-full arm lives in `apply_streaming_broadcast`
        // (steps 4-9, extracted from the driver for testability). It delegates to
        // the SAME helper and does NOT auto-fetch (auto-fetch lives in the
        // separate log_broadcast_to_streaming_failure branch). Missing arm ⇒
        // #4857 open on the streaming full-state path.
        assert!(
            fn_body("async fn drive_relay_broadcast_to_streaming(")
                .contains("apply_streaming_broadcast("),
            "drive_relay_broadcast_to_streaming must delegate to \
             apply_streaming_broadcast — otherwise the streaming apply/heal logic \
             is unreachable"
        );
        // #4864 round-6: the streaming heal arm is now gated on the same
        // `queue_full` local (queue-full OR scheduler timeout).
        let st = fn_body("async fn apply_streaming_broadcast(");
        assert!(
            st.contains(
                "let queue_full = err.is_contract_queue_full() || err.is_scheduler_timeout();"
            ),
            "apply_streaming_broadcast must classify queue-full and fold in \
             scheduler timeouts (#4251, #4864 round-6)"
        );
        let st_arm = queue_full_arm(st, "} else if queue_full {");
        assert!(
            st_arm.contains("send_dropped_broadcast_resync_request("),
            "apply_streaming_broadcast queue-full arm MUST delegate to \
             send_dropped_broadcast_resync_request — otherwise #4857 stays OPEN on the \
             streaming full-state path"
        );
        assert!(
            !st_arm.contains("try_auto_fetch_contract"),
            "streaming queue-full arm must NOT auto-fetch (#4251)"
        );

        // The shared helper gates the single emit behind BOTH the per-(contract,
        // sender) throttle AND the global per-contract emit cap (#4251/#4857 +
        // #4864 round-4). Each is a `!gate { return; }` guard that precedes the
        // emit, so an unthrottled emission cannot re-open the #4251 storm. The
        // per-sender throttle is RESERVED atomically (`begin`, records under the
        // lock) then RELEASED (`cancel`) if the global cap rejects (#4864 round-6
        // item 2), so concurrent callbacks can't both pass and a globally
        // suppressed emit does not burn the window.
        let helper = fn_body("async fn send_dropped_broadcast_resync_request(");
        let per_sender = helper.find(".begin_resync_request(").expect(
            "helper must RESERVE the per-sender throttle atomically via \
             begin_resync_request (#4864 round-6 item 2)",
        );
        // Anchor on the CALL, not the bare identifier — a comment earlier in the
        // helper mentions `resync_emit_limiter` before the real gate (#4864 round-6
        // item 6c).
        let global_cap = helper.find(".check_and_record(*key.id())").expect(
            "helper must ALSO gate on the global per-contract emit cap \
             (resync_emit_limiter.check_and_record, #4864 round-4)",
        );
        let emit = helper
            .find("InterestMessage::ResyncRequest")
            .expect("helper must emit InterestMessage::ResyncRequest (heal, #4857)");
        let cancel = helper.find(".cancel_resync_request(").expect(
            "helper must CANCEL the reservation when the global cap rejects, so the \
             window is released (#4864 round-6 item 2)",
        );
        assert!(
            per_sender < emit && global_cap < emit,
            "the ResyncRequest emit ({emit}) MUST come AFTER both the per-sender \
             throttle reservation ({per_sender}) and the global emit cap ({global_cap}), \
             so an unthrottled emission cannot re-open the #4251 storm"
        );
        assert!(
            per_sender < global_cap && global_cap < cancel && cancel < emit,
            "the cancel ({cancel}) MUST be in the global-cap reject branch — after the \
             reservation ({per_sender}) and the global cap ({global_cap}), before the \
             emit ({emit}) — so a global-cap suppression releases the window (#4864 round-6)"
        );
    }

    /// Drain the event-loop notification channel (non-blocking) and return the
    /// targets of every `ResyncRequest(key)` emitted since the last drain.
    fn drain_resync_targets(
        rx: &mut crate::node::EventLoopNotificationsReceiver,
        key: ContractKey,
    ) -> Vec<SocketAddr> {
        let mut targets = Vec::new();
        while let Ok(ev) = rx.notifications_receiver.try_recv() {
            if let Either::Right(NodeEvent::SendInterestMessage {
                target,
                message: InterestMessage::ResyncRequest { key: k },
            }) = ev
            {
                if k == key {
                    targets.push(target);
                }
            }
        }
        targets
    }

    /// Build a minimal real OpManager wired to a contract-handler stand-in that
    /// answers every `UpdateQuery` with `ContractQueueFull` (the silent drop a
    /// saturated receiver hits under load) and every `GetQuery` with "no state".
    /// Returns the op_manager, the event-loop notification receiver (to observe
    /// emitted `ResyncRequest`s), and a keep-alive guard holding the handler task
    /// plus the channel halves that must outlive the op_manager. Mirrors
    /// `op_state_manager.rs::build_reroot_test_op_manager`; shared by the #4857
    /// queue-full behavioral tests for the non-streaming and streaming paths.
    async fn build_queue_full_test_node(
        id: &str,
    ) -> (
        Arc<OpManager>,
        crate::node::EventLoopNotificationsReceiver,
        Box<dyn std::any::Any>,
    ) {
        build_queue_full_test_node_with_clock(id, None).await
    }

    /// As [`build_queue_full_test_node`], but injects `override_clock` as the
    /// node's `hosting_time_source_override` — the SAME clock the `InterestManager`
    /// throttle uses (see `op_state_manager.rs`). A `SharedMockTimeSource` here
    /// lets a test DECOUPLE the throttle's clock from tokio's, exercising the
    /// #4857 P2 retry's injected-clock pacing and DST liveness backstop.
    async fn build_queue_full_test_node_with_clock(
        id: &str,
        override_clock: Option<crate::util::time_source::DynTimeSource>,
    ) -> (
        Arc<OpManager>,
        crate::node::EventLoopNotificationsReceiver,
        Box<dyn std::any::Any>,
    ) {
        build_test_node_with_update_response(
            id,
            override_clock,
            Box::new(|_, _| ContractHandlerEvent::UpdateResponse {
                new_value: Err(crate::contract::ExecutorError::other(
                    crate::contract::ContractQueueFull,
                )),
                state_changed: false,
            }),
            None,
        )
        .await
    }

    /// The stand-in contract handler's answer to an `UpdateQuery`. It gets the
    /// node, so a test can change hosting state at the exact point the real
    /// handler would run the merge.
    type UpdateResponder = Box<dyn Fn(&OpManager, ContractKey) -> ContractHandlerEvent + Send>;

    /// As [`build_queue_full_test_node_with_clock`], but every `UpdateQuery`
    /// is answered by `respond`.
    async fn build_test_node_with_update_response(
        id: &str,
        override_clock: Option<crate::util::time_source::DynTimeSource>,
        respond: UpdateResponder,
        held_state: Option<WrappedState>,
    ) -> (
        Arc<OpManager>,
        crate::node::EventLoopNotificationsReceiver,
        Box<dyn std::any::Any>,
    ) {
        build_test_node_with_summary(id, override_clock, respond, held_state, Vec::new()).await
    }

    /// As [`build_test_node_with_update_response`], but every
    /// `GetSummaryQuery` is answered with `local_summary`.
    async fn build_test_node_with_summary(
        id: &str,
        override_clock: Option<crate::util::time_source::DynTimeSource>,
        respond: UpdateResponder,
        held_state: Option<WrappedState>,
        local_summary: Vec<u8>,
    ) -> (
        Arc<OpManager>,
        crate::node::EventLoopNotificationsReceiver,
        Box<dyn std::any::Any>,
    ) {
        // Distinct `id` per caller: `ConfigArgs::build` derives a Local-mode data
        // directory from it, so two concurrently-running tests sharing an id race
        // on that directory (flaky "No such file or directory").
        let config_args = crate::config::ConfigArgs {
            id: Some(id.to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let mut node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        // Decouple the throttle/hosting clock from tokio when a test asks for it.
        node_config.hosting_time_source_override = override_clock;
        let (notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, mut ch_channel, wait_for_event) =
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
        let self_addr: SocketAddr = "127.0.0.1:12000".parse().unwrap();
        op_manager
            .ring
            .connection_manager
            .set_own_addr_local_for_test(self_addr);

        // Weak: the handler must not keep the node alive past the test.
        let node = Arc::downgrade(&op_manager);
        let handler = tokio::spawn(async move {
            while let Ok((id, ev, _priority)) = ch_channel.recv_from_sender().await {
                #[allow(
                    clippy::wildcard_enum_match_arm,
                    reason = "a stand-in handler that serves exactly the three events these tests drive; any other event is an unexpected-input panic, and enumerating all 20+ ContractHandlerEvent variants to reach the same panic would only rot"
                )]
                let response = match ev {
                    ContractHandlerEvent::GetQuery { .. } => ContractHandlerEvent::GetResponse {
                        key: None,
                        response: Ok(StoreResponse {
                            state: held_state.clone(),
                            contract: None,
                        }),
                    },
                    ContractHandlerEvent::UpdateQuery { key, .. } => {
                        let Some(node) = node.upgrade() else { break };
                        respond(&node, key)
                    }
                    ContractHandlerEvent::GetSummaryQuery { key } => {
                        ContractHandlerEvent::GetSummaryResponse {
                            key,
                            summary: Ok(StateSummary::from(local_summary.clone())),
                        }
                    }
                    other => panic!("unexpected handler event in stand-in: {other:?}"),
                };
                if ch_channel.send_to_sender(id, response).await.is_err() {
                    break;
                }
            }
        });

        let guard: Box<dyn std::any::Any> =
            Box::new((handler, result_router_rx, task_monitor, wait_for_event));
        (op_manager, notification_rx, guard)
    }

    /// Issue #4857 behavioral reproduction (non-streaming delta path): when an
    /// inbound broadcast delta is dropped with `ContractQueueFull`,
    /// `drive_relay_broadcast_to` MUST emit a `ResyncRequest` back to the sender
    /// so it clears its poisoned summary cache and re-sends the dropped change —
    /// and that emission MUST be rate-limited so a burst of drops does not
    /// re-open the #4251 storm.
    ///
    /// On `origin/main` this test FAILS: the queue-full arm suppresses the
    /// ResyncRequest entirely, so `first` is empty (the divergence is silent and
    /// permanent). With the fix, the first drop emits exactly one ResyncRequest
    /// and the immediate second drop is throttled.
    ///
    /// The drop is injected at the contract-handler seam (a stand-in handler
    /// answers every `UpdateQuery` with `ContractQueueFull`) rather than by
    /// saturating the real 100-slot fair queue, which is non-deterministic.
    ///
    /// Note (#4857 P2): each drop also spawns a trailing-retry task, but its
    /// first re-dispatch is a jittered ~1.6-2.4s away on the throttle's clock —
    /// far beyond this synchronous, non-`start_paused` test's wall-clock window
    /// — so the immediate/throttled emit counts asserted here are unaffected.
    #[tokio::test]
    async fn queue_full_broadcast_emits_throttled_resync_request() {
        let (op_manager, mut notification_rx, _guard) =
            build_queue_full_test_node("queue-full-resync-4857-delta").await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([7u8; 32]),
            CodeHash::new([8u8; 32]),
        );
        host_for_test(&op_manager, key);
        let sender_addr: SocketAddr = "127.0.0.1:12100".parse().unwrap();

        // First broadcast delta → dropped queue-full → MUST emit a ResyncRequest.
        let r1 = drive_relay_broadcast_to(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            DeltaOrFullState::Delta(vec![1, 2, 3]),
            Vec::new(),
            sender_addr,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            false,
        )
        .await;
        assert!(
            r1.as_ref()
                .err()
                .is_some_and(|e| e.is_contract_queue_full()),
            "expected a queue-full error from the stand-in handler, got {r1:?}"
        );
        assert_eq!(
            drain_resync_targets(&mut notification_rx, key),
            vec![sender_addr],
            "a queue-full drop MUST emit exactly one ResyncRequest to the sender \
             so it clears its poisoned summary and re-sends (heals #4857)"
        );

        // Second broadcast with DIFFERENT delta bytes (so it is not a dedup hit)
        // within the throttle window → still queue-full, but ResyncRequest is
        // throttled (bounds the #4251 amplification).
        let r2 = drive_relay_broadcast_to(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            DeltaOrFullState::Delta(vec![4, 5, 6]),
            Vec::new(),
            sender_addr,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            false,
        )
        .await;
        assert!(
            r2.as_ref()
                .err()
                .is_some_and(|e| e.is_contract_queue_full()),
            "second broadcast should still hit queue-full, got {r2:?}"
        );
        assert!(
            drain_resync_targets(&mut notification_rx, key).is_empty(),
            "a second queue-full drop within the throttle window MUST NOT emit \
             another ResyncRequest (bounds #4251 amplification)"
        );
    }

    /// Issue #4857 behavioral reproduction (STREAMING full-state path): the
    /// large-room case the round-2 review flagged. A delivered streaming
    /// full-state broadcast caches the peer summary, so a `ContractQueueFull`
    /// drop here poisons the sender identically to the delta path — and the
    /// streaming Err arm previously had NO resync branch. `apply_streaming_broadcast`
    /// (steps 4-9 of `drive_relay_broadcast_to_streaming`) MUST now emit the same
    /// throttled `ResyncRequest`.
    ///
    /// On `origin/main` (and on the round-1 fix, which only patched the
    /// non-streaming driver) this FAILS: `first` is empty. With the round-2 fix
    /// the first drop emits one ResyncRequest and the second is throttled.
    ///
    /// Note (#4857 P2): as in the delta test, the trailing-retry task's first
    /// re-dispatch is ~1.6-2.4s out on the throttle's clock, well beyond this
    /// synchronous non-`start_paused` test's window, so the counts asserted here
    /// are unaffected.
    #[tokio::test]
    async fn queue_full_streaming_broadcast_emits_throttled_resync_request() {
        let (op_manager, mut notification_rx, _guard) =
            build_queue_full_test_node("queue-full-resync-4857-streaming").await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([9u8; 32]),
            CodeHash::new([10u8; 32]),
        );
        host_for_test(&op_manager, key);
        let sender_addr: SocketAddr = "127.0.0.1:12200".parse().unwrap();

        // First streaming full-state → dropped queue-full → MUST emit a ResyncRequest.
        let r1 = apply_streaming_broadcast(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            vec![1, 2, 3],
            Vec::new(),
            sender_addr,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
        )
        .await;
        assert!(
            r1.as_ref()
                .err()
                .is_some_and(|e| e.is_contract_queue_full()),
            "expected a queue-full error from the stand-in handler, got {r1:?}"
        );
        assert_eq!(
            drain_resync_targets(&mut notification_rx, key),
            vec![sender_addr],
            "a queue-full streaming full-state drop MUST emit exactly one \
             ResyncRequest (heals #4857 on the streaming path)"
        );

        // Second streaming full-state with DIFFERENT bytes (not a dedup hit)
        // within the throttle window → still queue-full, ResyncRequest throttled.
        let r2 = apply_streaming_broadcast(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            vec![4, 5, 6],
            Vec::new(),
            sender_addr,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
        )
        .await;
        assert!(
            r2.as_ref()
                .err()
                .is_some_and(|e| e.is_contract_queue_full()),
            "second streaming broadcast should still hit queue-full, got {r2:?}"
        );
        assert!(
            drain_resync_targets(&mut notification_rx, key).is_empty(),
            "a second streaming queue-full drop within the throttle window MUST \
             NOT emit another ResyncRequest (bounds #4251 amplification)"
        );
    }

    /// A broadcast whose stream the transport refused is repaired like one the
    /// handler's queue refused: the sender may believe it was delivered. The
    /// repair shares their throttle, and a contract not hosted here gets none.
    #[tokio::test]
    async fn refused_broadcast_stream_emits_throttled_resync_request() {
        let (op_manager, mut notification_rx, _guard) =
            build_queue_full_test_node("refused-stream-resync").await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([87u8; 32]),
            CodeHash::new([88u8; 32]),
        );
        let sender: SocketAddr = "127.0.0.1:12201".parse().unwrap();
        for (hosted, is_delta, want) in [
            (false, false, vec![]),
            (true, false, vec![sender]),
            (true, true, vec![]), // throttled
        ] {
            if hosted {
                host_for_test(&op_manager, key);
            }
            let sid = StreamId::next();
            op_manager.orphan_stream_registry().fail_stream(
                sender,
                sid,
                crate::operations::orphan_streams::OrphanStreamError::Refused,
            );
            let result = drive_relay_broadcast_to_streaming(
                &op_manager,
                Transaction::new::<UpdateMsg>(),
                key,
                sid,
                128 * 1024,
                sender,
                crate::ring::broadcast_coverage::CoveredPeers::empty(),
                is_delta,
            )
            .await;
            assert_eq!(result.is_err(), hosted, "{result:?}");
            assert_eq!(
                drain_resync_targets(&mut notification_rx, key),
                want,
                "hosted={hosted} is_delta={is_delta}"
            );
        }
    }

    /// The streaming twin of
    /// `broadcast_to_skips_resync_when_invalid_update_summary_matches_and_emits_when_differs`:
    /// a benign stale-version rejection
    /// from a sender whose summary equals ours must not count toward the
    /// contract's merge backoff, while a differing summary or any other exec
    /// failure still must.
    #[tokio::test]
    async fn streaming_broadcast_strikes_backoff_unless_invalid_update_summary_matches() {
        use freenet_stdlib::client_api::{ContractError as StdContractError, RequestError};

        use crate::ring::merge_backoff::{MergeDecision, merge_payload_hash};

        let make_key = |id: u8| {
            ContractKey::from_id_and_code(
                ContractInstanceId::new([id; 32]),
                CodeHash::new([id + 1; 32]),
            )
        };
        let oog_key = make_key(205);
        let local_summary = vec![0xAAu8, 0xBB, 0xCC, 0xDD];
        let (op_manager, mut notification_rx, _guard) = build_test_node_with_summary(
            "streaming-reject-summary-match",
            None,
            Box::new(move |_, key| {
                let cause = if key == oog_key {
                    "out of gas"
                } else {
                    "invalid contract update"
                };
                let req: RequestError = StdContractError::update_exec_error(key, cause).into();
                ContractHandlerEvent::UpdateResponse {
                    new_value: Err(req.into()),
                    state_changed: false,
                }
            }),
            None,
            local_summary.clone(),
        )
        .await;
        let sender_addr: SocketAddr = "127.0.0.1:13520".parse().unwrap();
        let state_bytes = vec![10u8, 20, 30];
        let payload_hash = merge_payload_hash(false, &state_bytes);

        // (case, key, sender summary, decision afterwards, summary sent back).
        // A key per case keeps the per-contract summary throttle clear.
        let cases = [
            (
                "stale version, same summary",
                make_key(201),
                local_summary.clone(),
                MergeDecision::Allow,
                true,
            ),
            (
                "stale version, different summary",
                make_key(203),
                vec![0x11, 0x22],
                MergeDecision::KnownFailedPayload,
                false,
            ),
            (
                "out of gas, same summary",
                oog_key,
                local_summary,
                MergeDecision::KnownFailedPayload,
                false,
            ),
        ];
        for (case, key, sender_summary, expected, summary_sent) in cases {
            host_for_test(&op_manager, key);
            let result = apply_streaming_broadcast(
                &op_manager,
                Transaction::new::<UpdateMsg>(),
                key,
                state_bytes.clone(),
                sender_summary,
                sender_addr,
                crate::ring::broadcast_coverage::CoveredPeers::empty(),
            )
            .await;
            assert!(result.is_err(), "{case}: the merge must be rejected");
            assert_eq!(
                op_manager
                    .ring
                    .merge_backoff
                    .check(key.id(), sender_addr, payload_hash),
                expected,
                "{case}: wrong merge backoff decision"
            );

            let mut summary_targets = Vec::new();
            while let Ok(event) = notification_rx.notifications_receiver.try_recv() {
                if let Either::Right(NodeEvent::SendInterestMessage {
                    target,
                    message: InterestMessage::Summaries { .. },
                }) = event
                {
                    summary_targets.push(target);
                }
            }
            let expected_targets = if summary_sent {
                vec![sender_addr]
            } else {
                Vec::new()
            };
            assert_eq!(
                summary_targets, expected_targets,
                "{case}: wrong summary sent back"
            );
        }
    }

    /// #6143: a receiver skipping a broadcast before the merge logs at debug,
    /// so release builds cannot see it. Driving both real receive paths with
    /// the same payload twice must count the second as a dedup skip against
    /// the contract.
    #[tokio::test]
    async fn receiver_dedup_skip_is_counted_on_both_broadcast_paths() {
        use crate::operations::update::propagation_stats::PropagationEvent as Ev;

        // The merge runs and the contract rejects it, so the payload stays in
        // the dedup cache (a queue-full one would be forgotten).
        let (op_manager, _notification_rx, _guard) = build_test_node_with_update_response(
            "rx-dedup-count-6143",
            None,
            Box::new(|_, key| ContractHandlerEvent::UpdateResponse {
                new_value: Err(exec_reject_err(key)),
                state_changed: false,
            }),
            None,
        )
        .await;
        let sender_addr: SocketAddr = "127.0.0.1:12300".parse().unwrap();
        let inline_key = ContractKey::from_id_and_code(
            ContractInstanceId::new([11u8; 32]),
            CodeHash::new([12u8; 32]),
        );
        let stream_key = ContractKey::from_id_and_code(
            ContractInstanceId::new([13u8; 32]),
            CodeHash::new([14u8; 32]),
        );
        // Only a hosted contract gets a per-contract entry for a received
        // event; `unhosted` stands for a key a peer made up.
        let unhosted = ContractKey::from_id_and_code(
            ContractInstanceId::new([15u8; 32]),
            CodeHash::new([16u8; 32]),
        );
        for key in [inline_key, stream_key] {
            host_for_test(&op_manager, key);
        }

        for _ in 0..2 {
            let _result: Result<(), OpError> = drive_relay_broadcast_to(
                &op_manager,
                Transaction::new::<UpdateMsg>(),
                unhosted,
                DeltaOrFullState::Delta(vec![7, 8, 9]),
                Vec::new(),
                sender_addr,
                crate::ring::broadcast_coverage::CoveredPeers::empty(),
                false,
            )
            .await;
            // The stand-in handler rejects the merge; only the pre-merge
            // dedup outcome matters here.
            let _result: Result<(), OpError> = drive_relay_broadcast_to(
                &op_manager,
                Transaction::new::<UpdateMsg>(),
                inline_key,
                DeltaOrFullState::Delta(vec![1, 2, 3]),
                Vec::new(),
                sender_addr,
                crate::ring::broadcast_coverage::CoveredPeers::empty(),
                false,
            )
            .await;
            // The stand-in handler rejects the merge; only the pre-merge
            // dedup outcome matters here.
            let _result: Result<(), OpError> = apply_streaming_broadcast(
                &op_manager,
                Transaction::new::<UpdateMsg>(),
                stream_key,
                vec![4, 5, 6],
                Vec::new(),
                sender_addr,
                crate::ring::broadcast_coverage::CoveredPeers::empty(),
            )
            .await;
        }

        for key in [inline_key, stream_key] {
            let events = op_manager
                .update_propagation_stats
                .events_for_test(key.id());
            assert_eq!(events.get(Ev::RxDedup), 1, "{key}: {events:?}");
        }
        let events = op_manager
            .update_propagation_stats
            .events_for_test(unhosted.id());
        assert_eq!(
            events.get(Ev::RxDedup),
            0,
            "an unhosted contract must not get a per-contract entry: {events:?}"
        );
        assert_eq!(
            op_manager
                .payload_mix
                .propagation_event_for_test(Ev::RxDedup),
            2,
            "a broadcast for a contract this node does not host is skipped before the \
             dedup cache (counted as RxNotHosted), so only the two hosted keys' repeats \
             are counted here"
        );
        // The two unhosted broadcasts are counted as their own event, node-wide
        // only (no per-contract entry for a contract this node does not host).
        assert_eq!(
            op_manager
                .payload_mix
                .propagation_event_for_test(Ev::RxNotHosted),
            2,
            "a skipped broadcast for an unhosted contract must be counted"
        );
        assert_eq!(events.get(Ev::RxNotHosted), 0, "{events:?}");
    }

    /// The three ways a relayed broadcast payload reaches `update_contract`.
    #[derive(Clone, Copy, Debug)]
    enum BroadcastRoute {
        InlineDelta,
        InlineFullState,
        StreamedFullState,
    }

    impl BroadcastRoute {
        const ALL: [Self; 3] = [
            Self::InlineDelta,
            Self::InlineFullState,
            Self::StreamedFullState,
        ];

        async fn deliver(
            self,
            op_manager: &OpManager,
            key: ContractKey,
            bytes: &[u8],
            sender_addr: SocketAddr,
        ) -> Result<(), OpError> {
            let tx = Transaction::new::<UpdateMsg>();
            let covered = crate::ring::broadcast_coverage::CoveredPeers::empty();
            let payload = match self {
                Self::InlineDelta => DeltaOrFullState::Delta(bytes.to_vec()),
                Self::InlineFullState => DeltaOrFullState::FullState(bytes.to_vec()),
                Self::StreamedFullState => {
                    return apply_streaming_broadcast(
                        op_manager,
                        tx,
                        key,
                        bytes.to_vec(),
                        Vec::new(),
                        sender_addr,
                        covered,
                    )
                    .await;
                }
            };
            drive_relay_broadcast_to(
                op_manager,
                tx,
                key,
                payload,
                Vec::new(),
                sender_addr,
                covered,
                false,
            )
            .await
        }
    }

    /// A node whose FIRST `UpdateQuery` fails with `first_failure` and whose
    /// later ones succeed without changing state, plus the `UpdateQuery` count.
    async fn build_first_merge_fails_node(
        id: &str,
        first_failure: fn(ContractKey) -> crate::contract::ExecutorError,
    ) -> (
        Arc<OpManager>,
        crate::node::EventLoopNotificationsReceiver,
        Arc<std::sync::atomic::AtomicUsize>,
        Box<dyn std::any::Any>,
    ) {
        let merges = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = merges.clone();
        let (op_manager, notification_rx, guard) = build_test_node_with_update_response(
            id,
            None,
            Box::new(move |_, key| {
                let first = counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed) == 0;
                ContractHandlerEvent::UpdateResponse {
                    new_value: if first {
                        Err(first_failure(key))
                    } else {
                        Ok(WrappedState::from(vec![1u8, 2, 3]))
                    },
                    state_changed: false,
                }
            }),
            None,
        )
        .await;
        (op_manager, notification_rx, merges, guard)
    }

    /// A payload whose merge never ran (contract queue full, or the merge timed
    /// out waiting for a worker) was not applied, so a copy from another host
    /// must be merged, not dropped as a duplicate for `DEDUP_TTL` and counted
    /// toward pruning that host. Once a copy does merge, later copies are
    /// duplicates again.
    #[tokio::test]
    async fn broadcast_dedup_forgets_unapplied_payload_on_queue_full_and_scheduler_timeout() {
        use crate::operations::update::propagation_stats::PropagationEvent as Ev;
        use std::sync::atomic::Ordering;

        type Failure = fn(ContractKey) -> crate::contract::ExecutorError;
        let failures: [(&str, Failure); 2] = [
            ("queue-full", |_| queue_full_err()),
            (
                "scheduler-timeout",
                crate::contract::ExecutorError::test_host_scheduler_timeout,
            ),
        ];
        let host = |n: u16| SocketAddr::from(([127, 0, 0, 1], 12700 + n));
        for (name, failure) in failures {
            for route in BroadcastRoute::ALL {
                let case = format!("{name}-{route:?}");
                let (op_manager, _notification_rx, merges, _guard) =
                    build_first_merge_fails_node(&format!("dedup-forget-{case}"), failure).await;
                let key = ContractKey::from_id_and_code(
                    ContractInstanceId::new([61u8; 32]),
                    CodeHash::new([62u8; 32]),
                );
                host_for_test(&op_manager, key);
                let dedup_hits = || {
                    op_manager
                        .payload_mix
                        .propagation_event_for_test(Ev::RxDedup)
                };
                let bytes = [7u8, 8, 9];

                let first = route.deliver(&op_manager, key, &bytes, host(0)).await;
                assert!(
                    first
                        .as_ref()
                        .err()
                        .is_some_and(|e| e.is_contract_queue_full() || e.is_scheduler_timeout()),
                    "{case}: premise: the first merge never ran, got {first:?}"
                );

                let second = route.deliver(&op_manager, key, &bytes, host(1)).await;
                assert!(second.is_ok(), "{case}: {second:?}");
                assert_eq!(
                    (merges.load(Ordering::Relaxed), dedup_hits()),
                    (2, 0),
                    "{case}: the second host's copy must be merged, not dropped as a duplicate"
                );

                let third = route.deliver(&op_manager, key, &bytes, host(2)).await;
                assert!(third.is_ok(), "{case}: {third:?}");
                assert_eq!(
                    (merges.load(Ordering::Relaxed), dedup_hits()),
                    (2, 1),
                    "{case}: after a copy merged, the next one is a duplicate"
                );
            }
        }
    }

    /// Control for the test above: when the contract itself failed the payload
    /// (rejected it, or ran past its time limit), copies stay suppressed.
    #[tokio::test]
    async fn broadcast_dedup_keeps_payload_the_contract_failed() {
        use crate::operations::update::propagation_stats::PropagationEvent as Ev;
        use std::sync::atomic::Ordering;

        type Failure = fn(ContractKey) -> crate::contract::ExecutorError;
        let failures: [(&str, Failure); 3] = [
            ("invalid-update", |key| {
                let req: freenet_stdlib::client_api::RequestError =
                    freenet_stdlib::client_api::ContractError::update_exec_error(
                        key,
                        "invalid contract update",
                    )
                    .into();
                req.into()
            }),
            ("exec-reject", exec_reject_err),
            (
                "compute-timeout",
                crate::contract::ExecutorError::test_host_compute_timeout,
            ),
        ];
        for (name, failure) in failures {
            for route in BroadcastRoute::ALL {
                let case = format!("{name}-{route:?}");
                let (op_manager, _notification_rx, merges, _guard) =
                    build_first_merge_fails_node(&format!("dedup-keep-{case}"), failure).await;
                let key = ContractKey::from_id_and_code(
                    ContractInstanceId::new([63u8; 32]),
                    CodeHash::new([64u8; 32]),
                );
                host_for_test(&op_manager, key);
                let bytes = [7u8, 8, 9];

                let first = route
                    .deliver(&op_manager, key, &bytes, "127.0.0.1:12710".parse().unwrap())
                    .await;
                assert!(
                    first.as_ref().err().is_some_and(
                        |e| e.is_contract_exec_rejection() && !e.is_scheduler_timeout()
                    ),
                    "{case}: premise: the contract failed the payload, got {first:?}"
                );
                let second = route
                    .deliver(&op_manager, key, &bytes, "127.0.0.1:12711".parse().unwrap())
                    .await;
                assert!(second.is_ok(), "{case}: {second:?}");
                assert_eq!(
                    (
                        merges.load(Ordering::Relaxed),
                        op_manager
                            .payload_mix
                            .propagation_event_for_test(Ev::RxDedup)
                    ),
                    (1, 1),
                    "{case}: the second copy must be a dedup hit"
                );
            }
        }
    }

    /// A hosted contract on a node whose merges all succeed without changing
    /// state, for the tests of deliveries the merge backoff skips.
    struct BackoffSkipNode {
        op_manager: Arc<OpManager>,
        key: ContractKey,
        merges: Arc<std::sync::atomic::AtomicUsize>,
        _notification_rx: crate::node::EventLoopNotificationsReceiver,
        _guard: Box<dyn std::any::Any>,
    }

    impl BackoffSkipNode {
        const PAYLOAD: [u8; 3] = [7, 8, 9];

        async fn new(id: &str) -> Self {
            let merges = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let counter = merges.clone();
            let (op_manager, notification_rx, guard) = build_test_node_with_update_response(
                id,
                None,
                Box::new(move |_, _| {
                    counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    ContractHandlerEvent::UpdateResponse {
                        new_value: Ok(WrappedState::from(vec![1u8, 2, 3])),
                        state_changed: false,
                    }
                }),
                None,
            )
            .await;
            let key = ContractKey::from_id_and_code(
                ContractInstanceId::new([67u8; 32]),
                CodeHash::new([68u8; 32]),
            );
            host_for_test(&op_manager, key);
            Self {
                op_manager,
                key,
                merges,
                _notification_rx: notification_rx,
                _guard: guard,
            }
        }

        fn host(n: u16) -> SocketAddr {
            SocketAddr::from(([127, 0, 0, 1], 12740 + n))
        }

        /// Host `n` delivers [`Self::PAYLOAD`]; returns the totals so far of
        /// `(merges run, backoff skips, dedup hits)`.
        async fn deliver(&self, route: BroadcastRoute, n: u16) -> (usize, u64, u64) {
            use crate::operations::update::propagation_stats::PropagationEvent as Ev;
            let result = route
                .deliver(&self.op_manager, self.key, &Self::PAYLOAD, Self::host(n))
                .await;
            assert!(result.is_ok(), "{route:?}, host {n}: {result:?}");
            let mix = &self.op_manager.payload_mix;
            (
                self.merges.load(std::sync::atomic::Ordering::Relaxed),
                mix.propagation_event_for_test(Ev::RxBackoff),
                mix.propagation_event_for_test(Ev::RxDedup),
            )
        }

        fn fail_merges(
            &self,
            n: u16,
            class: crate::ring::merge_backoff::MergeFailureClass,
            payload_hashes: [u64; 3],
        ) {
            for hash in payload_hashes {
                self.op_manager.ring.merge_backoff.record_failure(
                    self.key.id(),
                    Self::host(n),
                    class,
                    hash,
                );
            }
        }
    }

    /// A sender in its own merge cooldown has its copy skipped, not merged, so
    /// a healthy host's copy of the same payload must be merged, not dropped as
    /// a duplicate. The skip, not the dedup cache, keeps the first sender's
    /// repeats away from the contract.
    #[tokio::test]
    async fn payload_skipped_by_sender_backoff_is_merged_from_another_host() {
        use crate::ring::merge_backoff::MergeFailureClass;

        for route in BroadcastRoute::ALL {
            let node = BackoffSkipNode::new(&format!("backoff-skip-sender-{route:?}")).await;
            node.fail_merges(0, MergeFailureClass::Invalid, [0x31, 0x32, 0x33]);

            assert_eq!(node.deliver(route, 0).await, (0, 1, 0), "{route:?}");
            assert_eq!(
                node.deliver(route, 0).await,
                (0, 2, 0),
                "{route:?}: a repeat from the sender in cooldown must not be merged"
            );
            assert_eq!(
                node.deliver(route, 1).await,
                (1, 2, 0),
                "{route:?}: the healthy host's copy must be merged"
            );
            assert_eq!(
                node.deliver(route, 2).await,
                (1, 2, 1),
                "{route:?}: after a copy merged, the next one is a duplicate"
            );
        }
    }

    /// The contract-wide timeout cooldown skips every host. Those copies were
    /// not merged either, so they are no duplicates of each other, and the
    /// first copy to arrive after the cooldown ends must be merged.
    #[tokio::test]
    async fn payload_skipped_by_contract_backoff_is_merged_once_it_ends() {
        use crate::ring::merge_backoff::MergeFailureClass;

        for route in BroadcastRoute::ALL {
            let node = BackoffSkipNode::new(&format!("backoff-skip-contract-{route:?}")).await;
            node.fail_merges(0, MergeFailureClass::Timeout, [0x31, 0x32, 0x33]);

            assert_eq!(node.deliver(route, 1).await, (0, 1, 0), "{route:?}");
            assert_eq!(
                node.deliver(route, 2).await,
                (0, 2, 0),
                "{route:?}: every host is skipped, and none counts as a duplicate"
            );
            // A local client's update that changes the state ends the cooldown.
            node.op_manager
                .ring
                .merge_backoff
                .record_success_local(node.key.id(), true);
            assert_eq!(
                node.deliver(route, 1).await,
                (1, 2, 0),
                "{route:?}: the cooldown is over, so the payload must be merged"
            );
        }
    }

    /// Control for the two tests above: a payload that already failed fails for
    /// every host, so its copies stay duplicates, also when the host that
    /// delivers it is in cooldown itself.
    #[tokio::test]
    async fn known_failed_payload_skipped_by_backoff_stays_deduped() {
        use crate::ring::merge_backoff::{MergeFailureClass, merge_payload_hash};

        for route in BroadcastRoute::ALL {
            let node = BackoffSkipNode::new(&format!("backoff-skip-known-{route:?}")).await;
            let is_delta = matches!(route, BroadcastRoute::InlineDelta);
            let hash = merge_payload_hash(is_delta, &BackoffSkipNode::PAYLOAD);
            node.fail_merges(0, MergeFailureClass::Invalid, [hash; 3]);

            assert_eq!(node.deliver(route, 0).await, (0, 1, 0), "{route:?}");
            assert_eq!(
                node.deliver(route, 1).await,
                (0, 1, 1),
                "{route:?}: the known-failed payload must stay suppressed"
            );
        }
    }

    /// While the queue stays full, every host's copy of ONE payload now retries
    /// the merge. The resync limiters, not the dedup cache, must bound the
    /// `ResyncRequest`s that causes: at most one per host, and `EMIT_BURST` in
    /// all for the contract.
    #[tokio::test]
    async fn same_payload_retries_while_queue_full_keep_resyncs_bounded() {
        for route in BroadcastRoute::ALL {
            let (op_manager, mut notification_rx, _guard) =
                build_queue_full_test_node(&format!("dedup-forget-resync-{route:?}")).await;
            let key = ContractKey::from_id_and_code(
                ContractInstanceId::new([65u8; 32]),
                CodeHash::new([66u8; 32]),
            );
            host_for_test(&op_manager, key);
            // Two copies from each of six hosts.
            for n in 0..12u16 {
                let host = SocketAddr::from(([127, 0, 0, 1], 12720 + n / 2));
                let result = route.deliver(&op_manager, key, &[7, 8, 9], host).await;
                assert!(
                    result
                        .as_ref()
                        .err()
                        .is_some_and(|e| e.is_contract_queue_full()),
                    "{route:?}: premise: copy {n} must reach the full queue, got {result:?}"
                );
            }
            let targets = drain_resync_targets(&mut notification_rx, key);
            assert_eq!(
                targets.len(),
                crate::ring::resync_rate_limit::EMIT_BURST as usize,
                "{route:?}: {targets:?}"
            );
            let distinct: std::collections::HashSet<_> = targets.iter().collect();
            assert_eq!(
                distinct.len(),
                targets.len(),
                "{route:?}: at most one ResyncRequest per host: {targets:?}"
            );
        }
    }

    /// The streaming receive path declines a broadcast for a contract this
    /// node does not host: it counts `RxNotHosted` and returns before the
    /// dedup cache, the sender-summary seeding and the merge.
    #[tokio::test]
    async fn streaming_broadcast_for_an_unhosted_contract_is_counted_and_not_merged() {
        use crate::operations::update::propagation_stats::PropagationEvent as Ev;

        let (op_manager, _notification_rx, _guard) =
            build_queue_full_test_node("rx-not-hosted-streaming").await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([21u8; 32]),
            CodeHash::new([22u8; 32]),
        );
        let state = vec![4u8, 5, 6];
        let result: Result<(), OpError> = apply_streaming_broadcast(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            state.clone(),
            Vec::new(),
            "127.0.0.1:12301".parse().unwrap(),
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
        )
        .await;
        assert!(result.is_ok(), "{result:?}");
        let mix = &op_manager.payload_mix;
        assert_eq!(mix.propagation_event_for_test(Ev::RxNotHosted), 1);
        for other in [Ev::RxDedup, Ev::RxAlreadyApplied, Ev::RxBackoff] {
            assert_eq!(mix.propagation_event_for_test(other), 0, "{other:?}");
        }
        // The skip returned before the dedup cache: the same payload is still
        // unseen, which it would not be had the merge path run.
        assert!(
            !op_manager.broadcast_dedup_cache.check_and_insert(
                &key,
                &state,
                false,
                op_manager.interest_manager.now(),
            ),
            "a declined broadcast must not reach the dedup cache or the merge"
        );
    }

    /// Mark `key` hosted, as a contract this node stores is.
    fn host_for_test(op_manager: &OpManager, key: ContractKey) {
        op_manager.ring.host_contract(
            key,
            10,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::Other,
        );
    }

    /// "missing contract parameters", the failure the real executor returns
    /// when a merge runs for a contract whose parameters are gone.
    fn missing_contract_parameters() -> crate::contract::ExecutorError {
        use freenet_stdlib::client_api::{ContractError as StdContractError, RequestError};
        let req: RequestError = StdContractError::Update {
            key: ContractKey::from_id_and_code(
                ContractInstanceId::new([0u8; 32]),
                CodeHash::new([0u8; 32]),
            ),
            cause: "missing contract parameters".into(),
        }
        .into();
        req.into()
    }

    /// A stand-in handler for the #5809 race. When `evict` is set it evicts
    /// the contract on the unified hosting decision's soft msg-rate axis, the
    /// eviction seen on gw2, at the moment the real handler would run the
    /// merge (the eviction rides the control lane and overtakes the queued
    /// merge). Either way the merge then fails with missing parameters.
    async fn build_evicted_during_merge_node(
        id: &str,
        evict: bool,
    ) -> (
        Arc<OpManager>,
        crate::node::EventLoopNotificationsReceiver,
        Box<dyn std::any::Any>,
    ) {
        build_evicted_during_merge_node_holding(id, evict, None).await
    }

    /// [`build_evicted_during_merge_node`] whose handler answers every
    /// `GetQuery` with `held_state`, as a node holding the contract's state
    /// does (the `RequestUpdate` relay applies locally only then).
    async fn build_evicted_during_merge_node_holding(
        id: &str,
        evict: bool,
        held_state: Option<WrappedState>,
    ) -> (
        Arc<OpManager>,
        crate::node::EventLoopNotificationsReceiver,
        Box<dyn std::any::Any>,
    ) {
        build_test_node_with_update_response(
            id,
            None,
            Box::new(move |node, key| {
                if evict {
                    assert_eq!(
                        node.ring.trigger_cost_eviction_for_test(&key),
                        1,
                        "the stand-in must actually evict the contract"
                    );
                }
                ContractHandlerEvent::UpdateResponse {
                    new_value: Err(missing_contract_parameters()),
                    state_changed: false,
                }
            }),
            held_state,
        )
        .await
    }

    /// #5809, inline path: a broadcast that passed the hosting gate, then lost
    /// its contract to an eviction before the merge ran, is counted as
    /// `RxNotHosted`, sends no `ResyncRequest`, returns `Ok`, logs nothing at
    /// WARN or ERROR, and does NOT leave its payload in the dedup cache, so the
    /// next copy (from another co-host, after the contract is hosted again) is
    /// merged rather than dropped as a duplicate. Run for a delta and for a
    /// full state, since the dedup entry is keyed on the payload kind.
    #[tokio::test]
    async fn broadcast_whose_contract_is_evicted_before_the_merge_is_not_hosted_not_deduped() {
        use crate::operations::update::propagation_stats::PropagationEvent as Ev;

        for (n, is_delta) in [(0u8, true), (1u8, false)] {
            let (op_manager, mut notification_rx, _guard) = build_evicted_during_merge_node(
                &format!("evicted-during-merge-5809-inline-{n}"),
                true,
            )
            .await;
            let key = ContractKey::from_id_and_code(
                ContractInstanceId::new([31u8 + n; 32]),
                CodeHash::new([32u8; 32]),
            );
            host_for_test(&op_manager, key);
            assert!(op_manager.ring.may_merge_relayed_update(&key));
            let bytes = vec![9u8, 8, 7];
            let payload = if is_delta {
                DeltaOrFullState::Delta(bytes.clone())
            } else {
                DeltaOrFullState::FullState(bytes.clone())
            };

            let (logs, log_guard) = crate::util::test_log_capture::install();
            let result = drive_relay_broadcast_to(
                &op_manager,
                Transaction::new::<UpdateMsg>(),
                key,
                payload,
                Vec::new(),
                "127.0.0.1:12500".parse().unwrap(),
                crate::ring::broadcast_coverage::CoveredPeers::empty(),
                false,
            )
            .await;
            drop(log_guard);

            assert!(
                result.is_ok(),
                "is_delta={is_delta}: an eviction race is not a failure: {result:?}"
            );
            assert!(
                !op_manager.ring.may_merge_relayed_update(&key),
                "the stand-in evicted the contract"
            );
            assert_eq!(
                op_manager
                    .payload_mix
                    .propagation_event_for_test(Ev::RxNotHosted),
                1
            );
            assert!(drain_resync_targets(&mut notification_rx, key).is_empty());
            let terminal = op_manager.payload_mix.receiver_apply_stats();
            assert_eq!(
                terminal.terminal_counts.iter().flatten().sum::<u64>(),
                0,
                "the race ends like a hosting-gate skip, which records no terminal \
                 outcome, not as a failed merge"
            );
            assert!(
                !op_manager.broadcast_dedup_cache.check_and_insert(
                    &key,
                    &bytes,
                    is_delta,
                    op_manager.interest_manager.now(),
                ),
                "is_delta={is_delta}: the payload was never applied, so its dedup \
                 entry must be gone"
            );
            let captured = logs.lock().unwrap();
            assert!(
                captured
                    .iter()
                    .any(|l| l.contains("event=\"evicted_during_relay\"")
                        || l.contains("event=evicted_during_relay")),
                "the race is logged as such: {captured:?}"
            );
            assert!(
                !captured
                    .iter()
                    .any(|l| l.starts_with("ERROR") || l.starts_with("WARN")),
                "an eviction race must not log at WARN or ERROR: {captured:?}"
            );
        }
    }

    /// #5809, streaming full-state path: same outcome as the inline path.
    #[tokio::test]
    async fn streamed_broadcast_whose_contract_is_evicted_before_the_merge_is_not_hosted_not_deduped()
     {
        use crate::operations::update::propagation_stats::PropagationEvent as Ev;

        let (op_manager, mut notification_rx, _guard) =
            build_evicted_during_merge_node("evicted-during-merge-5809-streaming", true).await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([33u8; 32]),
            CodeHash::new([34u8; 32]),
        );
        host_for_test(&op_manager, key);
        let state = vec![6u8, 5, 4];

        let result = apply_streaming_broadcast(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            state.clone(),
            Vec::new(),
            "127.0.0.1:12501".parse().unwrap(),
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
        )
        .await;

        assert!(
            result.is_ok(),
            "an eviction race is not a failure: {result:?}"
        );
        assert!(!op_manager.ring.may_merge_relayed_update(&key));
        assert_eq!(
            op_manager
                .payload_mix
                .propagation_event_for_test(Ev::RxNotHosted),
            1
        );
        assert!(drain_resync_targets(&mut notification_rx, key).is_empty());
        let terminal = op_manager.payload_mix.receiver_apply_stats();
        assert_eq!(
            terminal.terminal_counts.iter().flatten().sum::<u64>(),
            0,
            "the race ends like a hosting-gate skip, which records no terminal \
             outcome, not as a failed merge"
        );
        assert!(
            !op_manager.broadcast_dedup_cache.check_and_insert(
                &key,
                &state,
                false,
                op_manager.interest_manager.now(),
            ),
            "the payload was never applied, so its dedup entry must be gone"
        );
    }

    /// #5809, routed `RequestUpdate`: when the contract is evicted between
    /// the relay's hosting gate and the merge, the request is forwarded
    /// toward the hosts, as it would have been had the eviction landed before
    /// the gate. Before the fix the driver returned the merge error and the
    /// client's write went nowhere.
    #[tokio::test]
    async fn request_update_whose_contract_is_evicted_before_the_merge_is_forwarded() {
        let (op_manager, notification_rx, _guard) = build_evicted_during_merge_node_holding(
            "evicted-during-merge-5809-request-update",
            true,
            Some(WrappedState::new(vec![4u8, 4, 4])),
        )
        .await;
        let crate::node::EventLoopNotificationsReceiver {
            notifications_receiver: _notifications,
            mut op_execution_receiver,
        } = notification_rx;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([37u8; 32]),
            CodeHash::new([38u8; 32]),
        );
        let next_hop: SocketAddr = "127.0.0.1:12601".parse().unwrap();
        assert!(op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::new(0.5),
            next_hop,
            crate::transport::TransportKeypair::new().public().clone(),
            false,
        ));
        host_for_test(&op_manager, key);
        let sender: SocketAddr = "127.0.0.1:12600".parse().unwrap();

        let result = drive_relay_request_update(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            RelatedContracts::default(),
            WrappedState::new(vec![5u8, 5, 5]),
            sender,
        )
        .await;

        assert!(result.is_ok(), "{result:?}");
        assert!(!op_manager.ring.may_merge_relayed_update(&key));
        let mut forwarded = Vec::new();
        while let Ok((_reply, msg, target)) = op_execution_receiver.try_recv() {
            if let NetMessage::V1(crate::message::NetMessageV1::Update(
                UpdateMsg::RequestUpdate { .. },
            )) = msg
            {
                forwarded.push(target);
            }
        }
        assert_eq!(
            forwarded,
            vec![Some(next_hop)],
            "the request must be forwarded to the next hop"
        );
    }

    /// Control for the two tests above: missing parameters for a contract
    /// that is STILL hosted is a real fault. It stays an error, is not
    /// counted as `RxNotHosted`, and keeps its dedup entry (other copies of a
    /// payload this node cannot apply would only fail the same way).
    #[tokio::test]
    async fn missing_parameters_for_a_still_hosted_contract_stays_an_error() {
        use crate::operations::update::propagation_stats::PropagationEvent as Ev;

        let (op_manager, _notification_rx, _guard) =
            build_evicted_during_merge_node("missing-params-hosted-5809", false).await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([35u8; 32]),
            CodeHash::new([36u8; 32]),
        );
        host_for_test(&op_manager, key);
        let delta = vec![1u8, 1, 2];

        let result = drive_relay_broadcast_to(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            DeltaOrFullState::Delta(delta.clone()),
            Vec::new(),
            "127.0.0.1:12502".parse().unwrap(),
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            false,
        )
        .await;

        assert!(
            result
                .as_ref()
                .err()
                .is_some_and(|e| e.is_missing_contract_parameters()),
            "{result:?}"
        );
        assert_eq!(
            op_manager
                .payload_mix
                .propagation_event_for_test(Ev::RxNotHosted),
            0
        );
        assert!(op_manager.broadcast_dedup_cache.check_and_insert(
            &key,
            &delta,
            true,
            op_manager.interest_manager.now(),
        ));
    }

    /// Streaming twin of the control above: missing parameters for a contract
    /// that is still hosted stays an error on the streaming receive too.
    #[tokio::test]
    async fn streamed_missing_parameters_for_a_still_hosted_contract_stays_an_error() {
        use crate::operations::update::propagation_stats::PropagationEvent as Ev;

        let (op_manager, _notification_rx, _guard) =
            build_evicted_during_merge_node("missing-params-hosted-5809-streaming", false).await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([39u8; 32]),
            CodeHash::new([40u8; 32]),
        );
        host_for_test(&op_manager, key);
        let state = vec![2u8, 3, 4];

        let result = apply_streaming_broadcast(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            state.clone(),
            Vec::new(),
            "127.0.0.1:12503".parse().unwrap(),
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
        )
        .await;

        assert!(
            result
                .as_ref()
                .err()
                .is_some_and(|e| e.is_missing_contract_parameters()),
            "{result:?}"
        );
        assert_eq!(
            op_manager
                .payload_mix
                .propagation_event_for_test(Ev::RxNotHosted),
            0
        );
        assert!(op_manager.broadcast_dedup_cache.check_and_insert(
            &key,
            &state,
            false,
            op_manager.interest_manager.now(),
        ));
    }

    /// #6143: the other two receiver pre-merge skips, on both receive paths.
    /// A payload already merged into local state is `RxAlreadyApplied`; one
    /// from a sender whose per-sender merge backoff has tripped is
    /// `RxBackoff`. Each case uses a fresh payload so the dedup cache does
    /// not take it first.
    #[tokio::test]
    async fn receiver_already_applied_and_backoff_skips_are_counted() {
        use crate::operations::update::propagation_stats::PropagationEvent as Ev;
        use crate::ring::merge_backoff::MergeFailureClass;

        let (op_manager, _notification_rx, _guard) =
            build_queue_full_test_node("rx-skips-count-6143").await;
        let sender_addr: SocketAddr = "127.0.0.1:12400".parse().unwrap();
        let key_of = |seed: u8| {
            ContractKey::from_id_and_code(
                ContractInstanceId::new([seed; 32]),
                CodeHash::new([seed + 1; 32]),
            )
        };
        let (inline_key, stream_key) = (key_of(21), key_of(23));
        for key in [inline_key, stream_key] {
            host_for_test(&op_manager, key);
        }
        let inline = |key: ContractKey, bytes: Vec<u8>| {
            let op_manager = &op_manager;
            async move {
                let _result: Result<(), OpError> = drive_relay_broadcast_to(
                    op_manager,
                    Transaction::new::<UpdateMsg>(),
                    key,
                    DeltaOrFullState::Delta(bytes),
                    Vec::new(),
                    sender_addr,
                    crate::ring::broadcast_coverage::CoveredPeers::empty(),
                    false,
                )
                .await;
            }
        };
        let streamed = |key: ContractKey, bytes: Vec<u8>| {
            let op_manager = &op_manager;
            async move {
                let _result: Result<(), OpError> = apply_streaming_broadcast(
                    op_manager,
                    Transaction::new::<UpdateMsg>(),
                    key,
                    bytes,
                    Vec::new(),
                    sender_addr,
                    crate::ring::broadcast_coverage::CoveredPeers::empty(),
                )
                .await;
            }
        };

        // Already applied.
        let applied = &op_manager.ring.applied_payloads;
        applied.record_absorbed(&inline_key, applied.payload_hash(true, &[1, 1]));
        applied.record_absorbed(&stream_key, applied.payload_hash(false, &[2, 2]));
        inline(inline_key, vec![1, 1]).await;
        streamed(stream_key, vec![2, 2]).await;

        // Per-sender backoff: three consecutive Invalid failures trip it.
        for key in [inline_key, stream_key] {
            for h in [0x31u64, 0x32, 0x33] {
                op_manager.ring.merge_backoff.record_failure(
                    key.id(),
                    sender_addr,
                    MergeFailureClass::Invalid,
                    h,
                );
            }
        }
        inline(inline_key, vec![3, 3]).await;
        streamed(stream_key, vec![4, 4]).await;

        for key in [inline_key, stream_key] {
            let events = op_manager
                .update_propagation_stats
                .events_for_test(key.id());
            assert_eq!(events.get(Ev::RxAlreadyApplied), 1, "{key}: {events:?}");
            assert_eq!(events.get(Ev::RxBackoff), 1, "{key}: {events:?}");
        }
    }

    /// A generic contract-exec rejection: `is_contract_exec_rejection() == true`
    /// (recorded by the merge backoff as the Invalid class) but NOT
    /// `is_invalid_update_rejection` (so the driver does not send a summary back)
    /// and NOT a wasm timeout. Used by the behavioral backoff-gate tests.
    #[cfg(test)]
    fn exec_reject_err(key: ContractKey) -> crate::contract::ExecutorError {
        crate::contract::ExecutorError::from(
            freenet_stdlib::client_api::RequestError::ContractError(
                freenet_stdlib::client_api::ContractError::update_exec_error(
                    key,
                    "contract merge failed (test poison)",
                ),
            ),
        )
    }

    /// A `ContractQueueFull` executor error (transient backpressure). Satisfies
    /// `is_contract_queue_full()` but NOT `is_contract_exec_rejection()`, so the
    /// backoff recording gate MUST skip it (queue-full is load, not poison).
    fn queue_full_err() -> crate::contract::ExecutorError {
        crate::contract::ExecutorError::other(crate::contract::ContractQueueFull)
    }

    /// What the exec-reject stand-in handler returns for a DELTA `UpdateQuery`.
    #[derive(Clone, Copy)]
    pub(super) enum DeltaOutcome {
        /// Fail with a contract-exec rejection (recorded by the backoff).
        ExecReject,
        /// Fail with `ContractQueueFull` (NOT recorded — transient load).
        QueueFull,
        /// Succeed with `state_changed: true` — a clean DELTA merge that advanced
        /// state.
        Success,
        /// Succeed with `state_changed: false` — a NO-OP delta merge (e.g. an
        /// idempotent re-apply). The state did NOT advance, so the contract-side
        /// backoff clear must NOT fire (#4864 round-5 item 4).
        SuccessNoChange,
        /// Fail with `missing contract parameters` (e.g., params missing or
        /// concurrently reclaimed).
        MissingParams,
    }

    /// Build a node whose stand-in contract handler resolves every DELTA
    /// `UpdateQuery` per `delta_outcome` (fail-exec-reject / fail-queue-full /
    /// succeed) and SUCCEEDS every full-state `UpdateQuery`, while counting the
    /// `UpdateQuery` events that reach it. `GetSummaryQuery` (from the
    /// post-success proactive-summary spawn) is answered benignly. The counter
    /// lets a test assert whether the backoff PREVENTS executor invocation
    /// (#4864 review testing H1 / P1).
    pub(super) async fn build_broadcast_test_node(
        id: &str,
        delta_outcome: DeltaOutcome,
    ) -> (
        Arc<OpManager>,
        crate::node::EventLoopNotificationsReceiver,
        std::sync::Arc<std::sync::atomic::AtomicUsize>,
        Box<dyn std::any::Any>,
    ) {
        build_observed_broadcast_test_node(id, delta_outcome, |_| {}).await
    }

    async fn build_observed_broadcast_test_node(
        id: &str,
        delta_outcome: DeltaOutcome,
        observe: impl Fn(&ContractHandlerEvent) + Send + 'static,
    ) -> (
        Arc<OpManager>,
        crate::node::EventLoopNotificationsReceiver,
        std::sync::Arc<std::sync::atomic::AtomicUsize>,
        Box<dyn std::any::Any>,
    ) {
        build_broadcast_test_node_with_summary(id, delta_outcome, Vec::new(), None, observe).await
    }

    /// [`build_broadcast_test_node`], with `observe` called on every event
    /// that reaches the contract handler, before it is answered,
    /// `own_summary` as this node's summary of every contract, and `stored` as
    /// the state a `GetQuery` finds.
    pub(super) async fn build_broadcast_test_node_with_summary(
        id: &str,
        delta_outcome: DeltaOutcome,
        own_summary: Vec<u8>,
        stored: Option<WrappedState>,
        observe: impl Fn(&ContractHandlerEvent) + Send + 'static,
    ) -> (
        Arc<OpManager>,
        crate::node::EventLoopNotificationsReceiver,
        std::sync::Arc<std::sync::atomic::AtomicUsize>,
        Box<dyn std::any::Any>,
    ) {
        use std::sync::atomic::Ordering;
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
        let (ops_ch_channel, mut ch_channel, wait_for_event) =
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
        let self_addr: SocketAddr = "127.0.0.1:12000".parse().unwrap();
        op_manager
            .ring
            .connection_manager
            .set_own_addr_local_for_test(self_addr);

        let update_query_count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = update_query_count.clone();
        let handler = tokio::spawn(async move {
            while let Ok((id, ev, priority)) = ch_channel.recv_from_sender().await {
                observe(&ev);
                #[allow(
                    clippy::wildcard_enum_match_arm,
                    reason = "a stand-in handler that serves exactly the two events this test drives; any other event is an unexpected-input panic, and enumerating all 20+ ContractHandlerEvent variants to reach the same panic would only rot"
                )]
                let response = match ev {
                    ContractHandlerEvent::GetQuery { .. } => {
                        // A full relay lane would refuse the read.
                        assert_eq!(priority, crate::contract::Priority::ClientLocal);
                        ContractHandlerEvent::GetResponse {
                            key: None,
                            response: Ok(StoreResponse {
                                state: stored.clone(),
                                contract: None,
                            }),
                        }
                    }
                    ContractHandlerEvent::GetSummaryQuery { key } => {
                        ContractHandlerEvent::GetSummaryResponse {
                            key,
                            summary: Ok(StateSummary::from(own_summary.clone())),
                        }
                    }
                    ContractHandlerEvent::UpdateQuery { key, data, .. } => {
                        counter.fetch_add(1, Ordering::Relaxed);
                        let is_delta = matches!(
                            &data,
                            UpdateInput::Other(
                                UpdateData::Delta(_) | UpdateData::RelatedDelta { .. }
                            )
                        );
                        if is_delta {
                            match delta_outcome {
                                DeltaOutcome::ExecReject => ContractHandlerEvent::UpdateResponse {
                                    new_value: Err(exec_reject_err(key)),
                                    state_changed: false,
                                },
                                DeltaOutcome::QueueFull => ContractHandlerEvent::UpdateResponse {
                                    new_value: Err(queue_full_err()),
                                    state_changed: false,
                                },
                                DeltaOutcome::Success => ContractHandlerEvent::UpdateResponse {
                                    new_value: Ok(WrappedState::from(vec![1u8, 2, 3])),
                                    state_changed: true,
                                },
                                DeltaOutcome::SuccessNoChange => {
                                    ContractHandlerEvent::UpdateResponse {
                                        new_value: Ok(WrappedState::from(vec![1u8, 2, 3])),
                                        state_changed: false,
                                    }
                                }
                                DeltaOutcome::MissingParams => {
                                    ContractHandlerEvent::UpdateResponse {
                                        new_value: Err(crate::contract::ExecutorError::request(
                                            freenet_stdlib::client_api::ContractError::Put {
                                                key,
                                                cause: "missing contract parameters".into(),
                                            },
                                        )),
                                        state_changed: false,
                                    }
                                }
                            }
                        } else {
                            ContractHandlerEvent::UpdateResponse {
                                new_value: Ok(WrappedState::from(vec![1u8, 2, 3])),
                                state_changed: true,
                            }
                        }
                    }
                    other => {
                        panic!("unexpected handler event in exec-reject stand-in: {other:?}")
                    }
                };
                if ch_channel.send_to_sender(id, response).await.is_err() {
                    break;
                }
            }
        });

        let guard: Box<dyn std::any::Any> =
            Box::new((handler, result_router_rx, task_monitor, wait_for_event));
        (op_manager, notification_rx, update_query_count, guard)
    }

    /// Receiver-side end-to-end test for `UpdateMsg::BroadcastToDeltaStreaming`:
    /// assembles a streamed `BroadcastStreamingPayload` from `orphan_stream_registry`
    /// with `is_delta = true` and verifies:
    /// 1. Clean apply reaches the handler as `UpdateData::Delta`, caches
    ///    `sender_summary_bytes` in `interest_manager`, and preserves non-empty
    ///    `CoveredPeers` in `broadcast_coverage`.
    /// 2. Under `DeltaOutcome::ExecReject`, `is_delta = true` fails, arms
    ///    `delta_incompat` on the tripping strike, while a counterfactual
    ///    `is_delta = false` on the same node succeeds (proving delta vs full
    ///    distinction is non-vacuous).
    #[tokio::test]
    async fn drive_relay_broadcast_to_streaming_delta_applies_as_delta() {
        use std::sync::atomic::Ordering;

        let register_payload = |op_manager: &OpManager,
                                sender_addr: SocketAddr,
                                delta_bytes: Vec<u8>,
                                sender_summary: Vec<u8>| {
            let wire_payload = bincode::serialize(&BroadcastStreamingPayload {
                state_bytes: delta_bytes,
                sender_summary_bytes: sender_summary,
            })
            .expect("serialize BroadcastStreamingPayload");
            let sid = crate::transport::peer_connection::StreamId::next();
            let handle = crate::transport::peer_connection::streaming::StreamHandle::new(
                sid,
                wire_payload.len() as u64,
            );
            let chunk_size =
                crate::transport::peer_connection::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;
            for (i, chunk) in wire_payload.chunks(chunk_size).enumerate() {
                handle
                    .push_fragment((i + 1) as u32, bytes::Bytes::copy_from_slice(chunk))
                    .expect("push stream fragment");
            }
            assert!(handle.is_complete(), "stream handle must be complete");
            op_manager
                .orphan_stream_registry()
                .register_test_orphan(sender_addr, sid, handle);
            (sid, wire_payload.len() as u64)
        };

        // 1. Clean apply: `is_delta = true` reaches the contract handler as Delta,
        //    seeds `sender_summary_bytes`, and propagates non-empty `CoveredPeers`.
        let (op_manager, _rx, update_queries, _guard) =
            build_broadcast_test_node("stream-delta-rx-ok", DeltaOutcome::Success).await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([71u8; 32]),
            CodeHash::new([72u8; 32]),
        );
        host_for_test(&op_manager, key);
        let (sender_addr, sender_pk) = connect_test_peer(&op_manager, 12371, 0.3);
        let (_other_addr, other_pk) = connect_test_peer(&op_manager, 12372, 0.6);
        op_manager.neighbor_hosting.handle_message(
            &other_pk.0,
            crate::message::NeighborHostingMessage::HostingAnnounce {
                added: vec![*key.id()],
                removed: vec![],
                is_response: true,
            },
        );
        let tx = Transaction::new::<UpdateMsg>();
        let covered = crate::ring::broadcast_coverage::CoveredPeers::from_targets(
            &tx,
            [&other_pk.0].into_iter(),
        );
        let sender_summary = vec![0xAA; 16];
        let (sid, total_size) = register_payload(
            &op_manager,
            sender_addr,
            vec![0xD2u8; 80 * 1024],
            sender_summary.clone(),
        );
        drive_relay_broadcast_to_streaming(
            &op_manager,
            tx,
            key,
            sid,
            total_size,
            sender_addr,
            covered,
            true,
        )
        .await
        .expect("streamed delta broadcast should apply cleanly");
        assert_eq!(update_queries.load(Ordering::Relaxed), 1);
        assert_eq!(
            op_manager
                .interest_manager
                .get_peer_summary(&key, &sender_pk),
            Some(StateSummary::from(sender_summary)),
            "streamed delta must seed sender_summary_bytes into interest_manager"
        );
        let origin = op_manager.broadcast_coverage.take(key.id());
        assert!(
            origin.covers(&other_pk.0),
            "streamed delta must propagate non-empty CoveredPeers into broadcast_coverage"
        );

        // 2. Non-vacuity proof: under `DeltaOutcome::ExecReject`, the stand-in
        //    handler rejects ONLY `UpdateData::Delta` (and succeeds full state).
        //    Running `is_delta = true` must trip the delta rejection path and
        //    arm `delta_incompat`, while counterfactual `is_delta = false` succeeds.
        let (op_rej, _rx_rej, queries_rej, _guard_rej) =
            build_broadcast_test_node("stream-delta-rx-rej", DeltaOutcome::ExecReject).await;
        host_for_test(&op_rej, key);
        let sender_rej: SocketAddr = "127.0.0.1:12373".parse().unwrap();
        for _ in 0..(crate::ring::delta_incompat::INCOMPAT_TRIP_THRESHOLD - 1) {
            op_rej
                .ring
                .delta_incompat
                .note_delta_apply_failed(*key.id(), sender_rej);
        }
        assert!(
            !op_rej.ring.delta_incompat.deltas_suppressed_peek(key.id()),
            "precondition: delta_incompat not yet armed before tripping strike"
        );
        let (sid_rej, total_rej) =
            register_payload(&op_rej, sender_rej, vec![0xD3u8; 80 * 1024], vec![0xBB; 16]);
        let res = drive_relay_broadcast_to_streaming(
            &op_rej,
            Transaction::new::<UpdateMsg>(),
            key,
            sid_rej,
            total_rej,
            sender_rej,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            true,
        )
        .await;
        assert!(
            res.is_err(),
            "is_delta = true must pass UpdateData::Delta to handler (which rejects under ExecReject)"
        );
        assert_eq!(queries_rej.load(Ordering::Relaxed), 1);
        assert!(
            op_rej.ring.delta_incompat.deltas_suppressed_peek(key.id()),
            "rejected streamed delta must record local delta_incompat strike"
        );

        // The driver names the delta's real sender: two strikes from that
        // sender plus this one are one host, so the arm did not escalate. The
        // same with the first two from another host does.
        assert_eq!(op_rej.ring.delta_incompat.local_arm_count(key.id()), 0);
        let key_two = ContractKey::from_id_and_code(
            ContractInstanceId::new([77u8; 32]),
            CodeHash::new([78u8; 32]),
        );
        host_for_test(&op_rej, key_two);
        let other_host: SocketAddr = "10.0.0.1:12373".parse().unwrap();
        for _ in 0..(crate::ring::delta_incompat::INCOMPAT_TRIP_THRESHOLD - 1) {
            op_rej
                .ring
                .delta_incompat
                .note_delta_apply_failed(*key_two.id(), other_host);
        }
        let (sid_two, total_two) =
            register_payload(&op_rej, sender_rej, vec![0xD4u8; 80 * 1024], vec![0xBB; 16]);
        drive_relay_broadcast_to_streaming(
            &op_rej,
            Transaction::new::<UpdateMsg>(),
            key_two,
            sid_two,
            total_two,
            sender_rej,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            true,
        )
        .await
        .expect_err("the handler rejects deltas");
        assert_eq!(op_rej.ring.delta_incompat.local_arm_count(key_two.id()), 1);
        let queries_before_full = queries_rej.load(Ordering::Relaxed);

        // Counterfactual: `is_delta = false` on the same ExecReject node succeeds.
        let (sid_full, total_full) =
            register_payload(&op_rej, sender_rej, vec![0xF4u8; 80 * 1024], vec![0xCC; 16]);
        drive_relay_broadcast_to_streaming(
            &op_rej,
            Transaction::new::<UpdateMsg>(),
            key,
            sid_full,
            total_full,
            sender_rej,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            false,
        )
        .await
        .expect("counterfactual is_delta = false must apply as full state and succeed");
        assert_eq!(queries_rej.load(Ordering::Relaxed), queries_before_full + 1);
    }

    /// What the contract handler saw when a merge reached it.
    #[derive(Default)]
    struct SeenAtMerge {
        /// Address of the full state's bytes.
        state_ptr: Option<usize>,
        /// The stream's buffer: still held (so still charged), and emptied.
        charged: bool,
        fragments_freed: bool,
        store_reads: usize,
    }

    type BufferSlot =
        std::sync::Weak<crate::transport::peer_connection::streaming_buffer::LockFreeStreamBuffer>;

    /// A node that records [`SeenAtMerge`], watching the stream buffer put in
    /// the returned slot.
    async fn build_merge_observing_node(
        id: &str,
    ) -> (
        Arc<OpManager>,
        Arc<parking_lot::Mutex<SeenAtMerge>>,
        Arc<parking_lot::Mutex<BufferSlot>>,
        Box<dyn std::any::Any>,
    ) {
        let seen = Arc::new(parking_lot::Mutex::new(SeenAtMerge::default()));
        let buffer = Arc::new(parking_lot::Mutex::new(BufferSlot::new()));
        let (seen_tx, buffer_rx) = (seen.clone(), buffer.clone());
        let (op_manager, rx, _count, guard) =
            build_observed_broadcast_test_node(id, DeltaOutcome::Success, move |ev| {
                let mut seen = seen_tx.lock();
                if matches!(ev, ContractHandlerEvent::GetQuery { .. }) {
                    seen.store_reads += 1;
                }
                if let ContractHandlerEvent::UpdateQuery { data, .. } = ev {
                    if let UpdateInput::State(state) = data {
                        seen.state_ptr = Some(state.as_ref().as_ptr() as usize);
                    }
                    if let Some(buffer) = buffer_rx.lock().upgrade() {
                        seen.charged = true;
                        seen.fragments_freed = buffer.iter().all(|f| f.is_none());
                    }
                }
            })
            .await;
        (op_manager, seen, buffer, Box::new((rx, guard)))
    }

    /// Register `wire` as a complete stream from `sender`, as the transport
    /// would, keeping only a weak reference to its buffer.
    fn register_complete_stream(
        op_manager: &OpManager,
        sender: SocketAddr,
        wire: &[u8],
    ) -> (StreamId, BufferSlot) {
        let sid = StreamId::next();
        let handle =
            crate::transport::peer_connection::streaming::StreamHandle::new(sid, wire.len() as u64);
        let chunk = crate::transport::peer_connection::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;
        for (i, piece) in wire.chunks(chunk).enumerate() {
            handle
                .push_fragment((i + 1) as u32, bytes::Bytes::copy_from_slice(piece))
                .expect("push stream fragment");
        }
        let weak = handle.buffer_weak();
        op_manager
            .orphan_stream_registry()
            .register_test_orphan(sender, sid, handle);
        (sid, weak)
    }

    /// The merge of a full-state broadcast gets the very allocation the
    /// driver was given: no copy for telemetry, the query or its fallback,
    /// and no stored state is read just to wait alongside it.
    #[tokio::test]
    async fn full_state_broadcasts_reach_the_merge_without_a_copy() {
        let (op_manager, seen, _buffer, _guard) =
            build_merge_observing_node("update-no-copy").await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([81u8; 32]),
            CodeHash::new([82u8; 32]),
        );
        host_for_test(&op_manager, key);
        let (sender, _) = connect_test_peer(&op_manager, 12381, 0.3);

        for streaming in [true, false] {
            *seen.lock() = SeenAtMerge::default();
            let state = vec![0xA0 + streaming as u8; 1024 * 1024];
            let ptr = state.as_ptr() as usize;
            let tx = Transaction::new::<UpdateMsg>();
            let covered = crate::ring::broadcast_coverage::CoveredPeers::empty();
            if streaming {
                apply_streaming_broadcast(&op_manager, tx, key, state, vec![1], sender, covered)
                    .await
            } else {
                drive_relay_broadcast_to(
                    &op_manager,
                    tx,
                    key,
                    DeltaOrFullState::FullState(state),
                    vec![1],
                    sender,
                    covered,
                    false,
                )
                .await
            }
            .expect("full state applies");
            let seen = seen.lock();
            assert_eq!(seen.state_ptr, Some(ptr), "streaming={streaming}: copied");
            assert_eq!(seen.store_reads, 0, "streaming={streaming}");
        }
    }

    /// Every streaming UPDATE driver keeps its stream charged against the
    /// sender's inbound allowance until the merge is over, holding none of
    /// the stream's fragments meanwhile, and lets go when it ends.
    #[tokio::test]
    async fn streaming_drivers_hold_the_stream_charge_through_the_merge() {
        let (op_manager, seen, buffer, _guard) =
            build_merge_observing_node("update-stream-charge").await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([83u8; 32]),
            CodeHash::new([84u8; 32]),
        );
        host_for_test(&op_manager, key);
        let (sender, _) = connect_test_peer(&op_manager, 12382, 0.3);

        for case in ["full state", "delta", "request"] {
            *seen.lock() = SeenAtMerge::default();
            let body = vec![case.len() as u8; 80 * 1024];
            let wire = if case == "request" {
                bincode::serialize(&UpdateStreamingPayload {
                    related_contracts: RelatedContracts::default(),
                    value: WrappedState::from(body),
                })
            } else {
                bincode::serialize(&BroadcastStreamingPayload {
                    state_bytes: body,
                    sender_summary_bytes: vec![7; 16],
                })
            }
            .expect("serialize");
            let (sid, weak) = register_complete_stream(&op_manager, sender, &wire);
            *buffer.lock() = weak.clone();
            let tx = Transaction::new::<UpdateMsg>();
            let total = wire.len() as u64;
            if case == "request" {
                drive_relay_request_update_streaming(&op_manager, tx, key, sid, total, sender).await
            } else {
                drive_relay_broadcast_to_streaming(
                    &op_manager,
                    tx,
                    key,
                    sid,
                    total,
                    sender,
                    crate::ring::broadcast_coverage::CoveredPeers::empty(),
                    case == "delta",
                )
                .await
            }
            .unwrap_or_else(|e| panic!("{case}: {e}"));
            let seen = seen.lock();
            assert!(seen.charged, "{case}: charge released before the merge");
            assert!(seen.fragments_freed, "{case}: fragments still held");
            assert_eq!(weak.strong_count(), 0, "{case}: charge outlived the driver");
        }
    }

    /// A streamed broadcast's sender summary is used up to the longest one the
    /// interest table would store, and dropped above it.
    #[tokio::test]
    async fn oversized_sender_summary_is_dropped_before_the_merge() {
        let (op_manager, _rx, _count, _guard) =
            build_broadcast_test_node("update-summary-cap", DeltaOutcome::Success).await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([85u8; 32]),
            CodeHash::new([86u8; 32]),
        );
        let cap = crate::ring::interest::FALLBACK_CONTRACT_SUMMARY_CAP as usize;
        let (sender, sender_key) = connect_test_peer(&op_manager, 12383, 0.3);
        let usable = |len| usable_sender_summary(&op_manager, &key, vec![1; len], sender).len();
        assert_eq!(usable(cap), cap);
        assert_eq!(usable(cap + 1), 0);

        // The bound follows our own summary's length once that is known.
        let cached = || {
            op_manager
                .interest_manager
                .get_peer_summary(&key, &sender_key)
        };
        assert!(seed_sender_summary_from_broadcast(
            &op_manager,
            &key,
            &[2; 16],
            sender
        ));
        let ours = StateSummary::from(vec![3u8; 100 * 1024]);
        op_manager.interest_manager.note_own_summary(&key, &ours);
        assert_eq!(usable(cap + 1), cap + 1);
        assert!(cached().is_some());

        // Dropping an oversized summary also drops the sender's previous one.
        assert_eq!(usable(1024 * 1024), 0);
        assert_eq!(cached(), None, "a stale summary was kept");
    }

    /// Receiver-side DoS bounds for `drive_relay_broadcast_to_streaming`:
    /// 1. Unhosted contract (`!may_merge_relayed_update`) skips immediately
    ///    without waiting for or assembling a stream.
    /// 2. `total_size == 0` and `total_size > MAX_BROADCAST_STREAM_BYTES` reject
    ///    immediately without invoking WASM.
    /// 3. Header `total_size` mismatching `stream_handle.total_bytes()` cancels
    ///    the stream handle and rejects before `assemble()`.
    /// 4. Inner `state_bytes.len() > MAX_STATE_SIZE` rejects before WASM
    ///    (`update_queries == 0`).
    #[tokio::test]
    async fn drive_relay_broadcast_to_streaming_enforces_receiver_dos_bounds() {
        use std::sync::atomic::Ordering;

        let (op_manager, _rx, update_queries, _guard) =
            build_broadcast_test_node("stream-delta-dos", DeltaOutcome::Success).await;
        let hosted_key = ContractKey::from_id_and_code(
            ContractInstanceId::new([73u8; 32]),
            CodeHash::new([74u8; 32]),
        );
        let unhosted_key = ContractKey::from_id_and_code(
            ContractInstanceId::new([75u8; 32]),
            CodeHash::new([76u8; 32]),
        );
        host_for_test(&op_manager, hosted_key);
        let sender_addr: SocketAddr = "127.0.0.1:12374".parse().unwrap();

        // 1. Unhosted contract returns Ok immediately without touching orphan registry or WASM.
        tokio::time::timeout(
            Duration::from_secs(2),
            drive_relay_broadcast_to_streaming(
                &op_manager,
                Transaction::new::<UpdateMsg>(),
                unhosted_key,
                crate::transport::peer_connection::StreamId::next(),
                128 * 1024,
                sender_addr,
                crate::ring::broadcast_coverage::CoveredPeers::empty(),
                true,
            ),
        )
        .await
        .expect("unhosted contract must exit immediately, not wait for stream")
        .expect("unhosted skip returns Ok");
        assert_eq!(update_queries.load(Ordering::Relaxed), 0);

        // 2a. total_size == 0 rejected before stream wait.
        let res_zero = drive_relay_broadcast_to_streaming(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            hosted_key,
            crate::transport::peer_connection::StreamId::next(),
            0,
            sender_addr,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            true,
        )
        .await;
        assert!(res_zero.is_err(), "total_size == 0 must be rejected");

        // 2b. total_size > MAX_BROADCAST_STREAM_BYTES rejected before stream wait.
        let res_over = drive_relay_broadcast_to_streaming(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            hosted_key,
            crate::transport::peer_connection::StreamId::next(),
            MAX_BROADCAST_STREAM_BYTES + 1,
            sender_addr,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            true,
        )
        .await;
        assert!(
            res_over.is_err(),
            "total_size > MAX_BROADCAST_STREAM_BYTES must be rejected"
        );

        // 3. StreamHandle total_bytes != header total_size cancels the handle.
        let sid_mismatch = crate::transport::peer_connection::StreamId::next();
        let handle_mismatch =
            crate::transport::peer_connection::streaming::StreamHandle::new(sid_mismatch, 1024);
        op_manager.orphan_stream_registry().register_test_orphan(
            sender_addr,
            sid_mismatch,
            handle_mismatch.clone(),
        );
        let res_mismatch = drive_relay_broadcast_to_streaming(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            hosted_key,
            sid_mismatch,
            2048,
            sender_addr,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            true,
        )
        .await;
        assert!(
            res_mismatch.is_err(),
            "mismatched stream_handle.total_bytes() must be rejected"
        );
        assert!(
            handle_mismatch.is_cancelled(),
            "mismatched stream handle must be cancelled to release inbound budget"
        );

        // 4. Inner state_bytes.len() > MAX_STATE_SIZE rejected before WASM.
        let oversized_wire = bincode::serialize(&BroadcastStreamingPayload {
            state_bytes: vec![0xE1u8; crate::wasm_runtime::MAX_STATE_SIZE + 1],
            sender_summary_bytes: Vec::new(),
        })
        .expect("serialize oversized payload");
        let sid_oversized = crate::transport::peer_connection::StreamId::next();
        let handle_oversized = crate::transport::peer_connection::streaming::StreamHandle::new(
            sid_oversized,
            oversized_wire.len() as u64,
        );
        let chunk_size = crate::transport::peer_connection::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;
        for (i, chunk) in oversized_wire.chunks(chunk_size).enumerate() {
            handle_oversized
                .push_fragment((i + 1) as u32, bytes::Bytes::copy_from_slice(chunk))
                .expect("push fragment");
        }
        op_manager.orphan_stream_registry().register_test_orphan(
            sender_addr,
            sid_oversized,
            handle_oversized,
        );
        let res_inner = drive_relay_broadcast_to_streaming(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            hosted_key,
            sid_oversized,
            oversized_wire.len() as u64,
            sender_addr,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            true,
        )
        .await;
        assert!(
            res_inner.is_err(),
            "inner state_bytes > MAX_STATE_SIZE must be rejected before WASM"
        );

        // 5. Inner sender_summary_bytes.len() > MAX_STATE_SIZE rejected before WASM.
        let oversized_summary_wire = bincode::serialize(&BroadcastStreamingPayload {
            state_bytes: vec![0xE2u8; 64],
            sender_summary_bytes: vec![0xE3u8; crate::wasm_runtime::MAX_STATE_SIZE + 1],
        })
        .expect("serialize oversized summary payload");
        let sid_summary = crate::transport::peer_connection::StreamId::next();
        let handle_summary = crate::transport::peer_connection::streaming::StreamHandle::new(
            sid_summary,
            oversized_summary_wire.len() as u64,
        );
        for (i, chunk) in oversized_summary_wire.chunks(chunk_size).enumerate() {
            handle_summary
                .push_fragment((i + 1) as u32, bytes::Bytes::copy_from_slice(chunk))
                .expect("push fragment");
        }
        op_manager.orphan_stream_registry().register_test_orphan(
            sender_addr,
            sid_summary,
            handle_summary,
        );
        let res_summary = drive_relay_broadcast_to_streaming(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            hosted_key,
            sid_summary,
            oversized_summary_wire.len() as u64,
            sender_addr,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            true,
        )
        .await;
        assert!(
            res_summary.is_err(),
            "inner sender_summary_bytes > MAX_STATE_SIZE must be rejected before WASM"
        );

        // 6. Crafted bincode length prefix (u64::MAX) in tiny stream rejected without OOM.
        let crafted = [0xFFu8; 16];
        let sid_crafted = crate::transport::peer_connection::StreamId::next();
        let handle_crafted = crate::transport::peer_connection::streaming::StreamHandle::new(
            sid_crafted,
            crafted.len() as u64,
        );
        handle_crafted
            .push_fragment(1, bytes::Bytes::copy_from_slice(&crafted))
            .expect("push crafted fragment");
        op_manager.orphan_stream_registry().register_test_orphan(
            sender_addr,
            sid_crafted,
            handle_crafted,
        );
        let res_crafted = drive_relay_broadcast_to_streaming(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            hosted_key,
            sid_crafted,
            crafted.len() as u64,
            sender_addr,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            true,
        )
        .await;
        assert!(
            res_crafted.is_err(),
            "crafted oversized bincode length prefix must be rejected without OOM"
        );

        // 7. Valid payload padded with trailing garbage bytes rejected.
        let mut padded = bincode::serialize(&BroadcastStreamingPayload {
            state_bytes: vec![0xE4u8; 64],
            sender_summary_bytes: vec![0xAA; 8],
        })
        .expect("serialize valid payload");
        padded.extend_from_slice(&[0xDE, 0xAD, 0xBE, 0xEF]);
        let sid_padded = crate::transport::peer_connection::StreamId::next();
        let handle_padded = crate::transport::peer_connection::streaming::StreamHandle::new(
            sid_padded,
            padded.len() as u64,
        );
        handle_padded
            .push_fragment(1, bytes::Bytes::copy_from_slice(&padded))
            .expect("push padded fragment");
        op_manager.orphan_stream_registry().register_test_orphan(
            sender_addr,
            sid_padded,
            handle_padded,
        );
        let res_padded = drive_relay_broadcast_to_streaming(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            hosted_key,
            sid_padded,
            padded.len() as u64,
            sender_addr,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            true,
        )
        .await;
        assert!(
            res_padded.is_err(),
            "stream payload with trailing garbage bytes must be rejected"
        );

        // 8. Inline oversized delta in drive_relay_broadcast_to rejected before WASM.
        let res_inline = drive_relay_broadcast_to(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            hosted_key,
            DeltaOrFullState::Delta(vec![0xE5u8; crate::wasm_runtime::MAX_STATE_SIZE + 1]),
            Vec::new(),
            sender_addr,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            false,
        )
        .await;
        assert!(
            res_inline.is_err(),
            "inline delta > MAX_STATE_SIZE must be rejected before dedup/WASM"
        );

        assert_eq!(
            update_queries.load(Ordering::Relaxed),
            0,
            "none of the rejected DoS inputs may invoke WASM"
        );
    }

    /// Regression test: when a relayed DELTA update fails with
    /// "missing contract parameters", `drive_relay_broadcast_to` must NOT emit
    /// a `ResyncRequest` (which carries only state+summary, never params) and
    /// instead must route to `try_auto_fetch_contract` (which fetches full code
    /// and parameters when the contract is in use, and stays quiet when not).
    #[tokio::test(flavor = "current_thread")]
    async fn drive_relay_broadcast_to_delta_missing_params_auto_fetches_instead_of_resync() {
        let (op_manager, mut rx, _update_queries, _guard) =
            build_broadcast_test_node("delta-missing-params", DeltaOutcome::MissingParams).await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([191u8; 32]),
            CodeHash::new([192u8; 32]),
        );
        host_for_test(&op_manager, key);
        // Mark contract in-use with a local client so auto-fetch is armed.
        op_manager
            .ring
            .add_client_subscription(key.id(), crate::client_events::ClientId::next());
        let (sender_addr, _peer_key) = connect_test_peer(&op_manager, 19191, 0.42);

        let res = drive_relay_broadcast_to(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            DeltaOrFullState::Delta(vec![1u8, 2, 3]),
            Vec::new(),
            sender_addr,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            false,
        )
        .await;
        assert!(res.is_err(), "missing params update must return Err");

        // Must NOT record an outstanding ResyncRequest or send ResyncRequest.
        assert!(
            !op_manager
                .ring
                .outstanding_resync_requests
                .is_outstanding(*key.id(), sender_addr),
            "delta missing-params failure must not emit ResyncRequest (ResyncResponse has no params)"
        );
        while let Ok(ev) = rx.notifications_receiver.try_recv() {
            assert!(
                !matches!(
                    ev,
                    either::Right(crate::message::NodeEvent::SendInterestMessage {
                        message: crate::message::InterestMessage::ResyncRequest { .. },
                        ..
                    })
                ),
                "unexpected ResyncRequest emitted on missing contract parameters"
            );
        }
        // Must have attempted auto-fetch (recorded in pending_contract_fetches).
        assert!(
            op_manager.pending_contract_fetches.contains_key(key.id()),
            "delta missing-params on an in-use contract must trigger try_auto_fetch_contract"
        );

        // 2. Missing-params delta on a hosted-but-NOT-in-use contract must stay
        //    quiet: no ResyncRequest AND no auto-fetch (#4473).
        let key_quiet = ContractKey::from_id_and_code(
            ContractInstanceId::new([195u8; 32]),
            CodeHash::new([196u8; 32]),
        );
        host_for_test(&op_manager, key_quiet);
        let res_quiet = drive_relay_broadcast_to(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key_quiet,
            DeltaOrFullState::Delta(vec![4u8, 5, 6]),
            Vec::new(),
            sender_addr,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            false,
        )
        .await;
        assert!(res_quiet.is_err());
        assert!(
            !op_manager
                .ring
                .outstanding_resync_requests
                .is_outstanding(*key_quiet.id(), sender_addr),
            "non-in-use missing-params delta must not emit ResyncRequest"
        );
        assert!(
            !op_manager
                .pending_contract_fetches
                .contains_key(key_quiet.id()),
            "non-in-use missing-params delta must not trigger auto-fetch"
        );
        assert!(
            drain_resync_targets(&mut rx, key_quiet).is_empty(),
            "non-in-use missing-params delta must emit no ResyncRequest event"
        );
    }

    /// Regression test: if a contract is concurrently evicted while a delta
    /// `UpdateQuery` is in flight and that delta fails with a normal merge
    /// error, `drive_relay_broadcast_to` must NOT emit a `ResyncRequest` for
    /// the now-unhosted contract.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn drive_relay_broadcast_to_concurrent_eviction_suppresses_resync_request() {
        let config_args = crate::config::ConfigArgs {
            id: Some("delta-evict-suppress-resync".to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        let (mut rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, mut ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = tokio::sync::mpsc::channel(100);
        let task_monitor = crate::node::background_task_monitor::BackgroundTaskMonitor::new();
        let op_manager = std::sync::Arc::new(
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
            .ring
            .connection_manager
            .set_own_addr_local_for_test("127.0.0.1:19400".parse().unwrap());

        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([197u8; 32]),
            CodeHash::new([198u8; 32]),
        );
        host_for_test(&op_manager, key);
        // Age past COST_RATE_MIN_WINDOW so cost eviction can shed `key` mid-UpdateQuery.
        tokio::time::advance(std::time::Duration::from_secs(310)).await;
        let (sender_addr, _peer_key) = connect_test_peer(&op_manager, 19401, 0.42);

        // Stand-in handler that evicts the contract mid-UpdateQuery and returns
        // a normal delta rejection error.
        let op_mgr_for_handler = op_manager.clone();
        let _handler = tokio::spawn(async move {
            while let Ok((id, ev, _prio)) = ch_channel.recv_from_sender().await {
                if let ContractHandlerEvent::UpdateQuery { key: k, .. } = ev {
                    let evicted = op_mgr_for_handler.ring.trigger_cost_eviction_for_test(&k);
                    assert_eq!(evicted, 1, "expected mid-flight cost eviction");
                    let resp = ContractHandlerEvent::UpdateResponse {
                        new_value: Err(crate::contract::ExecutorError::request(
                            freenet_stdlib::client_api::RequestError::ContractError(
                                freenet_stdlib::client_api::ContractError::Update {
                                    key: k,
                                    cause: "execution error: invalid delta".into(),
                                },
                            ),
                        )),
                        state_changed: false,
                    };
                    if ch_channel.send_to_sender(id, resp).await.is_err() {
                        break;
                    }
                }
            }
        });

        let res = drive_relay_broadcast_to(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            DeltaOrFullState::Delta(vec![7u8, 8, 9]),
            Vec::new(),
            sender_addr,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            false,
        )
        .await;
        assert!(res.is_err());
        assert!(!op_manager.ring.may_merge_relayed_update(&key));
        assert!(
            !op_manager
                .ring
                .outstanding_resync_requests
                .is_outstanding(*key.id(), sender_addr),
            "evicted contract must not record an outstanding ResyncRequest"
        );
        assert!(
            drain_resync_targets(&mut rx, key).is_empty(),
            "evicted contract must not emit a ResyncRequest"
        );
    }

    /// Regression test: `drive_relay_request_update_streaming` must enforce
    /// `total_size` and `stream_handle.total_bytes()` bounds before assembly,
    /// reject oversized inner state payloads, and cancel the stream handle on
    /// mismatch or assembly error so inbound stream buffers are released
    /// immediately.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn drive_relay_request_update_streaming_enforces_size_and_cancels_on_error() {
        let (op_manager, _rx, _update_queries, _guard) =
            build_broadcast_test_node("req-upd-stream-bounds", DeltaOutcome::Success).await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([193u8; 32]),
            CodeHash::new([194u8; 32]),
        );
        let sender_addr: SocketAddr = "127.0.0.1:19393".parse().unwrap();

        // 0a. total_size == 0 is rejected before claiming and abandons/cancels any parked orphan.
        let sid_zero = crate::transport::peer_connection::StreamId::next();
        let handle_zero =
            crate::transport::peer_connection::streaming::StreamHandle::new(sid_zero, 64);
        op_manager.orphan_stream_registry().register_test_orphan(
            sender_addr,
            sid_zero,
            handle_zero.clone(),
        );
        let res_zero = drive_relay_request_update_streaming(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            sid_zero,
            0,
            sender_addr,
        )
        .await;
        assert!(res_zero.is_err(), "total_size == 0 must be rejected");
        assert!(
            handle_zero.is_cancelled(),
            "parked orphan handle must be cancelled via abandon_claim when total_size == 0"
        );

        // 0b. total_size > MAX_STREAM_TOTAL_BYTES is rejected before claiming and cancels parked orphan.
        let sid_over = crate::transport::peer_connection::StreamId::next();
        let handle_over =
            crate::transport::peer_connection::streaming::StreamHandle::new(sid_over, 64);
        op_manager.orphan_stream_registry().register_test_orphan(
            sender_addr,
            sid_over,
            handle_over.clone(),
        );
        let res_over = drive_relay_request_update_streaming(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            sid_over,
            crate::transport::peer_connection::streaming::MAX_STREAM_TOTAL_BYTES + 1,
            sender_addr,
        )
        .await;
        assert!(
            res_over.is_err(),
            "total_size > MAX_STREAM_TOTAL_BYTES must be rejected"
        );
        assert!(
            handle_over.is_cancelled(),
            "parked orphan handle must be cancelled via abandon_claim when total_size exceeds ceiling"
        );

        // 1. Mismatched stream_handle.total_bytes() vs advertised total_size cancels handle.
        let sid_mismatch = crate::transport::peer_connection::StreamId::next();
        let handle_mismatch =
            crate::transport::peer_connection::streaming::StreamHandle::new(sid_mismatch, 1024);
        op_manager.orphan_stream_registry().register_test_orphan(
            sender_addr,
            sid_mismatch,
            handle_mismatch.clone(),
        );
        let res_mismatch = drive_relay_request_update_streaming(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            sid_mismatch,
            2048,
            sender_addr,
        )
        .await;
        assert!(
            res_mismatch.is_err(),
            "mismatched stream_handle.total_bytes() must be rejected"
        );
        assert!(
            handle_mismatch.is_cancelled(),
            "mismatched stream handle must be cancelled"
        );

        // 2. Assembly failure (inactivity timeout) cancels the handle.
        let sid_timeout = crate::transport::peer_connection::StreamId::next();
        let handle_timeout =
            crate::transport::peer_connection::streaming::StreamHandle::new(sid_timeout, 2048);
        op_manager.orphan_stream_registry().register_test_orphan(
            sender_addr,
            sid_timeout,
            handle_timeout.clone(),
        );
        let res_timeout = drive_relay_request_update_streaming(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            sid_timeout,
            2048,
            sender_addr,
        )
        .await;
        assert!(res_timeout.is_err(), "assembly timeout must return Err");
        assert!(
            handle_timeout.is_cancelled(),
            "stream handle must be cancelled on assembly error"
        );
    }

    /// Plumtree eager-tree duplicate pruning for streamed deltas:
    /// because `drive_relay_broadcast_to_streaming(..., is_delta = true)` passes
    /// `is_streaming = true` into `drive_relay_broadcast_to`, the FIRST duplicate
    /// streamed delta from a second peer emits `UpdateMsg::BroadcastPrune`
    /// (matching streaming threshold 1 rather than inline streak 2).
    #[tokio::test]
    async fn drive_relay_broadcast_to_streaming_delta_prunes_on_first_duplicate() {
        let (op_manager, mut notification_rx, _queries, _guard) =
            build_broadcast_test_node("stream-delta-prune", DeltaOutcome::Success).await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([77u8; 32]),
            CodeHash::new([78u8; 32]),
        );
        host_for_test(&op_manager, key);
        let (addr_a, pk_a) = connect_test_peer(&op_manager, 12375, 0.2);
        let (addr_b, pk_b) = connect_test_peer(&op_manager, 12376, 0.7);
        for (addr, pk) in [(addr_a, &pk_a), (addr_b, &pk_b)] {
            op_manager
                .ring
                .connection_manager
                .record_remote_version(addr, Some(crate::node::PLUMTREE_MIN_VERSION));
            op_manager.neighbor_hosting.handle_message(
                &pk.0,
                crate::message::NeighborHostingMessage::HostingAnnounce {
                    added: vec![*key.id()],
                    removed: vec![],
                    is_response: true,
                },
            );
        }

        let register_delta = |sender: SocketAddr, delta: Vec<u8>| {
            let wire = bincode::serialize(&BroadcastStreamingPayload {
                state_bytes: delta,
                sender_summary_bytes: vec![0xAA; 8],
            })
            .expect("serialize");
            let sid = crate::transport::peer_connection::StreamId::next();
            let handle = crate::transport::peer_connection::streaming::StreamHandle::new(
                sid,
                wire.len() as u64,
            );
            let chunk_size =
                crate::transport::peer_connection::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;
            for (i, chunk) in wire.chunks(chunk_size).enumerate() {
                handle
                    .push_fragment((i + 1) as u32, bytes::Bytes::copy_from_slice(chunk))
                    .expect("push fragment");
            }
            op_manager
                .orphan_stream_registry()
                .register_test_orphan(sender, sid, handle);
            (sid, wire.len() as u64)
        };

        let delta = vec![0xD5u8; 80 * 1024];
        // First delivery from peer A installs the payload into dedup cache.
        let (sid_a, len_a) = register_delta(addr_a, delta.clone());
        drive_relay_broadcast_to_streaming(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            sid_a,
            len_a,
            addr_a,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            true,
        )
        .await
        .expect("first streamed delta from peer A applies");

        // Drain any non-prune notifications from the first apply.
        while notification_rx.notifications_receiver.try_recv().is_ok() {}

        // First duplicate of the exact same streamed delta from peer B:
        // must immediately emit BroadcastPrune to addr_b (streaming threshold = 1).
        let (sid_b, len_b) = register_delta(addr_b, delta);
        drive_relay_broadcast_to_streaming(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            sid_b,
            len_b,
            addr_b,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            true,
        )
        .await
        .expect("duplicate streamed delta returns Ok after dedup skip");

        let mut saw_prune_to_b = false;
        while let Ok(ev) = notification_rx.notifications_receiver.try_recv() {
            if let either::Either::Right(crate::message::NodeEvent::SendNetMessage {
                target,
                msg,
            }) = ev
            {
                if target == addr_b
                    && matches!(
                        *msg,
                        crate::message::NetMessage::V1(crate::message::NetMessageV1::Update(
                            UpdateMsg::BroadcastPrune { key: k, .. }
                        )) if k == key
                    )
                {
                    saw_prune_to_b = true;
                }
            }
        }
        assert!(
            saw_prune_to_b,
            "first duplicate streamed delta from peer B must emit BroadcastPrune (is_streaming = true)"
        );
    }

    /// Applied-payload record, behaviour on both receive drivers: a payload
    /// already recorded as merged never reaches the contract handler, and the
    /// skip is counted in the receiver telemetry. The payload is fresh to the
    /// 60s dedup cache, which is the case this record exists for (a replay
    /// whose period exceeds that cache's TTL). A payload NOT recorded still
    /// reaches the handler.
    #[tokio::test]
    async fn an_already_applied_payload_never_reaches_the_merge() {
        use std::sync::atomic::Ordering;
        let (op_manager, _rx, update_queries, _guard) =
            build_broadcast_test_node("applied-payload-skip", DeltaOutcome::Success).await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([41u8; 32]),
            CodeHash::new([42u8; 32]),
        );
        host_for_test(&op_manager, key);
        let sender_addr: SocketAddr = "127.0.0.1:12300".parse().unwrap();
        let set = &op_manager.ring.applied_payloads;

        // Non-streaming delta, recorded as merged.
        set.record_absorbed(&key, set.payload_hash(true, &[1, 1, 1]));
        drive_relay_broadcast_to(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            DeltaOrFullState::Delta(vec![1, 1, 1]),
            Vec::new(),
            sender_addr,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            false,
        )
        .await
        .expect("skip returns Ok");
        assert_eq!(
            update_queries.load(Ordering::Relaxed),
            0,
            "an already-applied delta must not be merged again"
        );

        // The same bytes as a FULL STATE were never merged: not skipped.
        drive_relay_broadcast_to(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            DeltaOrFullState::FullState(vec![1, 1, 1]),
            Vec::new(),
            sender_addr,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            false,
        )
        .await
        .expect("merge");
        assert_eq!(update_queries.load(Ordering::Relaxed), 1);

        // Streaming full state, recorded as merged.
        set.record_absorbed(&key, set.payload_hash(false, &[2, 2, 2]));
        apply_streaming_broadcast(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            vec![2, 2, 2],
            Vec::new(),
            sender_addr,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
        )
        .await
        .expect("skip returns Ok");
        assert_eq!(
            update_queries.load(Ordering::Relaxed),
            1,
            "an already-applied streaming state must not be merged again"
        );

        assert_eq!(
            op_manager
                .payload_mix
                .receiver_apply_stats()
                .already_applied,
            [1, 1, 3, 3],
            "each skip is counted once, at the decision, by kind and bytes"
        );
    }

    /// A node whose contract handler is the REAL `contract_handling` loop over a
    /// `MockWasmRuntime` executor wired to the same `OpManager`, so a payload
    /// goes driver -> handler -> executor and the executor's record is what the
    /// driver reads. The node's interest/hosting clock is a
    /// `SharedMockTimeSource` the test advances past the 60s dedup-cache TTL, so
    /// what the test observes is the applied-payload record and not that cache.
    /// Returns the op_manager, the clock, the storage (its `store_count` is the
    /// number of committed writes), the installed contract key, and a guard.
    async fn build_applied_payload_e2e_node(
        id: &str,
    ) -> (
        Arc<OpManager>,
        crate::util::time_source::SharedMockTimeSource,
        crate::wasm_runtime::MockStateStorage,
        ContractKey,
        Box<dyn std::any::Any>,
    ) {
        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let config_args = crate::config::ConfigArgs {
            id: Some(id.to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let mut node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        node_config.hosting_time_source_override =
            Some(Arc::new(clock.clone()) as crate::util::time_source::DynTimeSource);
        let (mut notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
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
        op_manager
            .ring
            .connection_manager
            .set_own_addr_local_for_test("127.0.0.1:12000".parse().unwrap());

        let storage = crate::wasm_runtime::MockStateStorage::new();
        let handler = crate::contract::MockWasmContractHandler::new_test_with_storage(
            ch_channel,
            Some(op_manager.clone()),
            id,
            storage.clone(),
        )
        .await;
        let contract_loop = GlobalExecutor::spawn(crate::contract::contract_handling(
            handler,
            crate::contract::user_input::AutoApprovePrompter,
        ));
        // Drain the event-loop notifications (fan-out of committed changes) so
        // nothing upstream waits on a full channel.
        let drain = GlobalExecutor::spawn(async move {
            while notification_rx
                .notifications_receiver
                .recv()
                .await
                .is_some()
            {}
        });

        let code = freenet_stdlib::prelude::ContractCode::from(id.as_bytes().to_vec());
        let contract = freenet_stdlib::prelude::ContractContainer::Wasm(
            freenet_stdlib::prelude::ContractWasmAPIVersion::V1(
                freenet_stdlib::prelude::WrappedContract::new(
                    Arc::new(code),
                    freenet_stdlib::prelude::Parameters::from(vec![]),
                ),
            ),
        );
        let key = contract.key();
        let installed = op_manager
            .notify_contract_handler(ContractHandlerEvent::PutQuery {
                key,
                state: WrappedState::new(b"initial".to_vec()),
                related_contracts: RelatedContracts::default(),
                contract: Some(contract),
                origin: crate::contract::PutOrigin::LocalClient,
            })
            .await
            .expect("install");
        assert!(
            matches!(
                installed,
                ContractHandlerEvent::PutResponse {
                    new_value: Ok(_),
                    ..
                }
            ),
            "install failed: {installed}"
        );
        // Hosted, so the ring reaper keeps the record.
        op_manager.ring.host_contract(
            key,
            16,
            crate::ring::AccessType::Put,
            crate::ring::HostingCause::Other,
        );

        let guard: Box<dyn std::any::Any> = Box::new((
            contract_loop,
            drain,
            result_router_rx,
            task_monitor,
            wait_for_event,
        ));
        (op_manager, clock, storage, key, guard)
    }

    /// Deliver one broadcast payload through the real non-streaming driver.
    async fn deliver(op_manager: &OpManager, key: ContractKey, payload: DeltaOrFullState) {
        // A skip and an apply both return Ok; what the tests measure is how
        // many writes reached the store.
        drive_relay_broadcast_to(
            op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            payload,
            Vec::new(),
            "127.0.0.1:12400".parse().unwrap(),
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            false,
        )
        .await
        .expect("broadcast delivery");
    }

    /// End to end through driver, real contract loop and executor: a delta and
    /// a full state each reach the executor exactly once; replaying each later
    /// (past the dedup cache's TTL) is skipped. This proves the executor records
    /// the same hash the driver looks up, for both payload kinds.
    #[tokio::test(flavor = "current_thread")]
    async fn a_replayed_delta_and_state_reach_the_executor_once_each() {
        let (op_manager, clock, storage, key, _guard) =
            build_applied_payload_e2e_node("applied-e2e-once").await;
        let past_dedup_ttl = std::time::Duration::from_secs(61);

        let writes_before = storage.store_count();
        deliver(
            &op_manager,
            key,
            DeltaOrFullState::Delta(b"delta-1".to_vec()),
        )
        .await;
        deliver(
            &op_manager,
            key,
            DeltaOrFullState::FullState(b"state-1".to_vec()),
        )
        .await;
        // Move the stored state away from both payloads, so that a replay that
        // wrongly reached the executor would change it and write. Without this
        // the full-state replay would equal the stored state and hit the
        // executor's byte-identical short-circuit, which writes nothing, and
        // the store count could not tell a skip from an apply.
        deliver(
            &op_manager,
            key,
            DeltaOrFullState::FullState(b"state-2".to_vec()),
        )
        .await;
        assert_eq!(
            storage.store_count() - writes_before,
            3,
            "each first delivery must merge and commit"
        );

        clock.advance_time(past_dedup_ttl);
        deliver(
            &op_manager,
            key,
            DeltaOrFullState::Delta(b"delta-1".to_vec()),
        )
        .await;
        clock.advance_time(past_dedup_ttl);
        deliver(
            &op_manager,
            key,
            DeltaOrFullState::FullState(b"state-1".to_vec()),
        )
        .await;
        assert_eq!(
            storage.store_count() - writes_before,
            3,
            "a replayed delta or state must not reach the executor again"
        );
        assert_eq!(
            op_manager
                .payload_mix
                .receiver_apply_stats()
                .already_applied[..2],
            [1, 1],
            "one delta skip and one full-state skip"
        );
    }

    /// A contract whose merge moves between two states, fed the two payloads
    /// over and over (each delivery past the dedup cache's TTL): without the
    /// record every delivery would change the state and fan out again. With
    /// it, the merge count stops growing after the first cycle and every later
    /// delivery is counted as a skip.
    #[tokio::test(flavor = "current_thread")]
    async fn a_two_state_replay_stops_after_the_first_cycle() {
        let (op_manager, clock, storage, key, _guard) =
            build_applied_payload_e2e_node("applied-e2e-loop").await;
        let past_dedup_ttl = std::time::Duration::from_secs(61);
        let payloads = [b"state-a".to_vec(), b"state-b".to_vec()];

        let writes_before = storage.store_count();
        let skips_before = crate::config::GlobalTestMetrics::already_applied_skips();
        let rounds = 10;
        for round in 0..rounds {
            clock.advance_time(past_dedup_ttl);
            deliver(
                &op_manager,
                key,
                DeltaOrFullState::FullState(payloads[round % 2].clone()),
            )
            .await;
            if round == 1 {
                assert_eq!(
                    storage.store_count() - writes_before,
                    2,
                    "the first cycle moves the state twice"
                );
            }
        }
        assert_eq!(
            storage.store_count() - writes_before,
            2,
            "after the first cycle no delivery may change the state again"
        );
        assert_eq!(
            crate::config::GlobalTestMetrics::already_applied_skips() - skips_before,
            (rounds - 2) as u64,
            "every delivery after the first cycle is skipped and counted"
        );

        // Past the age bound both hashes have expired: the replay runs exactly
        // one more cycle, then stops again.
        clock.advance_time(crate::ring::applied_payloads::APPLIED_PAYLOAD_MAX_AGE);
        for round in 0..6 {
            clock.advance_time(past_dedup_ttl);
            deliver(
                &op_manager,
                key,
                DeltaOrFullState::FullState(payloads[round % 2].clone()),
            )
            .await;
        }
        assert_eq!(
            storage.store_count() - writes_before,
            4,
            "after the age bound the replay re-runs one cycle (two writes), no more"
        );
    }

    /// The streaming receiver end to end, as for BroadcastTo: a full state
    /// assembled from a stream reaches the executor once, and the same bytes
    /// streamed again later (past the dedup cache's TTL) are skipped. Starts at
    /// `apply_streaming_broadcast`, after stream claim and assembly, which need
    /// transport plumbing and do not touch the record.
    #[tokio::test(flavor = "current_thread")]
    async fn a_replayed_streaming_state_reaches_the_executor_once() {
        let (op_manager, clock, storage, key, _guard) =
            build_applied_payload_e2e_node("applied-e2e-streaming").await;
        let stream = |bytes: &[u8]| {
            let op_manager = &op_manager;
            let bytes = bytes.to_vec();
            async move {
                apply_streaming_broadcast(
                    op_manager,
                    Transaction::new::<UpdateMsg>(),
                    key,
                    bytes,
                    Vec::new(),
                    "127.0.0.1:12500".parse().unwrap(),
                    crate::ring::broadcast_coverage::CoveredPeers::empty(),
                )
                .await
                .expect("streaming delivery");
            }
        };
        let writes_before = storage.store_count();
        stream(b"streamed-state").await;
        // Move the stored state away, so a replay that wrongly reached the
        // executor would change it and write (an identical state would hit the
        // byte-identical short-circuit and write nothing).
        stream(b"streamed-other").await;
        assert_eq!(storage.store_count() - writes_before, 2);
        clock.advance_time(std::time::Duration::from_secs(61));
        stream(b"streamed-state").await;
        assert_eq!(
            storage.store_count() - writes_before,
            2,
            "a replayed streaming state must not reach the executor again"
        );
        assert_eq!(
            op_manager
                .payload_mix
                .receiver_apply_stats()
                .already_applied[1],
            1
        );
    }

    /// Convenience wrapper: a node whose stand-in handler fails every delta with
    /// a contract-exec rejection (the common case for the backoff-gate tests).
    async fn build_exec_reject_test_node(
        id: &str,
    ) -> (
        Arc<OpManager>,
        crate::node::EventLoopNotificationsReceiver,
        std::sync::Arc<std::sync::atomic::AtomicUsize>,
        Box<dyn std::any::Any>,
    ) {
        build_broadcast_test_node(id, DeltaOutcome::ExecReject).await
    }

    /// #5510: a delta that FAILS TO APPLY increments the delta-failure resync
    /// counter, and a queue-full drop does NOT.
    ///
    /// This is what stops `test_full_state_send_no_incorrect_caching`'s new
    /// assertion from being vacuous. That test asserts
    /// `delta_failure_resyncs() == 0`, having previously asserted on the TOTAL
    /// resync count; if the counter were never incremented the assertion would
    /// pass forever and the #2763 summary-caching regression it guards would
    /// walk straight through it. So: prove the counter FIRES on the cause it
    /// names, and prove it does NOT fire on a different cause that also emits a
    /// ResyncRequest — otherwise it would be the same over-broad proxy under a
    /// new name.
    #[tokio::test]
    async fn a_failed_delta_is_counted_separately_from_a_queue_full_drop() {
        // (a) FIRES on a delta-apply failure.
        crate::config::GlobalTestMetrics::reset();
        let (op_manager, mut notification_rx, _queries, _guard) =
            build_broadcast_test_node("delta-failure-metric-5510", DeltaOutcome::ExecReject).await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([81u8; 32]),
            CodeHash::new([82u8; 32]),
        );
        host_for_test(&op_manager, key);
        let sender_addr: SocketAddr = "127.0.0.1:13300".parse().unwrap();

        let r = drive_relay_broadcast_to(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            DeltaOrFullState::Delta(vec![1, 2, 3]),
            Vec::new(),
            sender_addr,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            false,
        )
        .await;
        assert!(r.is_err(), "the stand-in handler must reject the delta");
        assert_eq!(
            crate::config::GlobalTestMetrics::delta_failure_resyncs(),
            1,
            "a delta that failed to apply MUST be counted as a delta-failure \
             resync — this is the #2763 signal, and a counter that never fires \
             turns its assertion into a no-op"
        );
        drain_resync_targets(&mut notification_rx, key);

        // (b) does NOT fire on a queue-full drop, which also emits a
        //     ResyncRequest but is a different cause entirely.
        crate::config::GlobalTestMetrics::reset();
        let (qf_manager, mut qf_rx, _qf_guard) =
            build_queue_full_test_node("delta-failure-metric-5510-qf").await;
        let qf_key = ContractKey::from_id_and_code(
            ContractInstanceId::new([83u8; 32]),
            CodeHash::new([84u8; 32]),
        );
        host_for_test(&qf_manager, qf_key);
        let qf_sender: SocketAddr = "127.0.0.1:13400".parse().unwrap();

        let qf = drive_relay_broadcast_to(
            &qf_manager,
            Transaction::new::<UpdateMsg>(),
            qf_key,
            DeltaOrFullState::Delta(vec![4, 5, 6]),
            Vec::new(),
            qf_sender,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            false,
        )
        .await;
        assert!(
            qf.as_ref()
                .err()
                .is_some_and(|e| e.is_contract_queue_full()),
            "expected a queue-full error, got {qf:?}"
        );
        assert_eq!(
            drain_resync_targets(&mut qf_rx, qf_key),
            vec![qf_sender],
            "precondition: the queue-full drop DID emit a ResyncRequest, so this \
             is a real discrimination test rather than a scenario with no resync"
        );
        assert_eq!(
            crate::config::GlobalTestMetrics::delta_failure_resyncs(),
            0,
            "a queue-full drop emits a ResyncRequest but NO delta failed, so it \
             must not be counted as one — counting it would rebuild the same \
             over-broad proxy #5510 replaced"
        );
    }

    /// #4864 review (testing H1): the load-bearing #4861 behavior — the backoff
    /// PREVENTS executor invocation in the REAL driver. After the (N=3) Invalid
    /// threshold trips, the next broadcast's merge is SKIPPED: no additional
    /// `UpdateQuery` reaches the handler, the suppression metric is bumped, and
    /// no `ResyncRequest` is emitted while suppressed.
    #[tokio::test]
    async fn backoff_gate_skips_merge_after_invalid_threshold_trips() {
        use std::sync::atomic::Ordering;
        crate::config::GlobalTestMetrics::reset();
        let (op_manager, mut notification_rx, update_queries, _guard) =
            build_exec_reject_test_node("backoff-gate-4864").await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([21u8; 32]),
            CodeHash::new([22u8; 32]),
        );
        host_for_test(&op_manager, key);
        let sender: SocketAddr = "127.0.0.1:12200".parse().unwrap();

        // Three consecutive delta failures (distinct bytes so none is a dedup
        // hit) trip the Invalid threshold; each runs the merge → 1 UpdateQuery.
        for bytes in [vec![1u8], vec![2u8], vec![3u8]] {
            let r = drive_relay_broadcast_to(
                &op_manager,
                Transaction::new::<UpdateMsg>(),
                key,
                DeltaOrFullState::Delta(bytes),
                Vec::new(),
                sender,
                crate::ring::broadcast_coverage::CoveredPeers::empty(),
                false,
            )
            .await;
            assert!(r.is_err(), "each poison delta must fail the merge");
            let _ = drain_resync_targets(&mut notification_rx, key); // failure path may emit
        }
        assert_eq!(
            update_queries.load(Ordering::Relaxed),
            3,
            "3 failing merges reached the executor"
        );
        let suppressed_before = crate::config::GlobalTestMetrics::merges_suppressed_by_backoff();

        // The 4th broadcast: the backoff has tripped → the merge is SKIPPED.
        let r4 = drive_relay_broadcast_to(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            DeltaOrFullState::Delta(vec![4u8]),
            Vec::new(),
            sender,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            false,
        )
        .await;
        assert!(
            r4.is_ok(),
            "a suppressed broadcast completes Ok (like a dedup skip)"
        );
        assert_eq!(
            update_queries.load(Ordering::Relaxed),
            3,
            "the suppressed merge MUST NOT reach the executor (no 4th UpdateQuery)"
        );
        assert!(
            crate::config::GlobalTestMetrics::merges_suppressed_by_backoff() > suppressed_before,
            "the suppressed merge MUST bump merges_suppressed_by_backoff"
        );
        assert!(
            drain_resync_targets(&mut notification_rx, key).is_empty(),
            "no ResyncRequest may be emitted while the merge is suppressed"
        );
    }

    /// #4864 review (testing #2): a full-state success does NOT reset the backoff
    /// (strictly delta-only). Two delta failures + a full-state success leave the
    /// consecutive count intact, so a 3rd delta failure still trips (proving no
    /// reset) and the following delta is suppressed.
    #[tokio::test]
    async fn full_state_success_does_not_reset_backoff() {
        use std::sync::atomic::Ordering;
        crate::config::GlobalTestMetrics::reset();
        let (op_manager, mut notification_rx, update_queries, _guard) =
            build_exec_reject_test_node("backoff-fullstate-noreset-4864").await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([31u8; 32]),
            CodeHash::new([32u8; 32]),
        );
        host_for_test(&op_manager, key);
        let sender: SocketAddr = "127.0.0.1:12300".parse().unwrap();

        // Two delta failures (count = 2, below the trip threshold).
        for bytes in [vec![1u8], vec![2u8]] {
            let driven = drive_relay_broadcast_to(
                &op_manager,
                Transaction::new::<UpdateMsg>(),
                key,
                DeltaOrFullState::Delta(bytes),
                Vec::new(),
                sender,
                crate::ring::broadcast_coverage::CoveredPeers::empty(),
                false,
            )
            .await;
            // Pin the PREMISE: these two must actually fail, or the backoff
            // count below never advances and the test passes vacuously.
            assert!(
                driven.is_err(),
                "the stand-in executor must reject this delta, got {driven:?}"
            );
            let _ = drain_resync_targets(&mut notification_rx, key);
        }
        // A full-state broadcast SUCCEEDS via the stand-in — but must NOT reset
        // the consecutive count (strictly delta-only reset).
        let ok = drive_relay_broadcast_to(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            DeltaOrFullState::FullState(vec![9, 9, 9]),
            Vec::new(),
            sender,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            false,
        )
        .await;
        assert!(
            ok.is_ok(),
            "full-state merge should succeed via the stand-in"
        );
        let _ = drain_resync_targets(&mut notification_rx, key);

        // A 3rd delta failure now trips (count 2 → 3), proving the success did
        // NOT reset it to 0 (else the count would only reach 1 here).
        let third = drive_relay_broadcast_to(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            DeltaOrFullState::Delta(vec![3u8]),
            Vec::new(),
            sender,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            false,
        )
        .await;
        assert!(
            third.is_err(),
            "the tripping delta must actually fail, got {third:?}"
        );
        let _ = drain_resync_targets(&mut notification_rx, key);
        let queries_after_trip = update_queries.load(Ordering::Relaxed);

        // The following delta is SUPPRESSED (merge skipped) — the backoff tripped
        // across the full-state success, so the count was never reset.
        let r = drive_relay_broadcast_to(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            DeltaOrFullState::Delta(vec![4u8]),
            Vec::new(),
            sender,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            false,
        )
        .await;
        assert!(r.is_ok());
        assert_eq!(
            update_queries.load(Ordering::Relaxed),
            queries_after_trip,
            "the backoff tripped across the full-state success (no reset) — the \
             following delta merge is skipped"
        );
    }

    /// #4864 review P1 (the adversarial regression, driven through the REAL
    /// driver): one sender tripping its Invalid channel must NOT suppress a
    /// DIFFERENT sender's delta — the second sender's merge still reaches the
    /// executor. A contract-wide gate would blackout the healthy sender here,
    /// which is the peer-triggerable-blackout this per-sender rework prevents.
    #[tokio::test]
    async fn backoff_gate_is_scoped_per_sender_in_driver() {
        use std::sync::atomic::Ordering;
        crate::config::GlobalTestMetrics::reset();
        let (op_manager, mut notification_rx, update_queries, _guard) =
            build_exec_reject_test_node("backoff-per-sender-4864").await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([41u8; 32]),
            CodeHash::new([42u8; 32]),
        );
        host_for_test(&op_manager, key);
        let sender_a: SocketAddr = "127.0.0.1:12400".parse().unwrap();
        let sender_b: SocketAddr = "127.0.0.1:12500".parse().unwrap();

        // Sender A trips its own Invalid channel (3 consecutive delta failures).
        for bytes in [vec![1u8], vec![2u8], vec![3u8]] {
            let driven = drive_relay_broadcast_to(
                &op_manager,
                Transaction::new::<UpdateMsg>(),
                key,
                DeltaOrFullState::Delta(bytes),
                Vec::new(),
                sender_a,
                crate::ring::broadcast_coverage::CoveredPeers::empty(),
                false,
            )
            .await;
            // Pin the PREMISE: A must actually fail 3 times, or it never trips
            // and the per-sender scoping below is never exercised.
            assert!(
                driven.is_err(),
                "the stand-in executor must reject A's delta, got {driven:?}"
            );
            let _ = drain_resync_targets(&mut notification_rx, key);
        }
        assert_eq!(
            update_queries.load(Ordering::Relaxed),
            3,
            "A's 3 failing merges reached the executor"
        );

        // A's next delta is now suppressed (A's channel tripped).
        let ra = drive_relay_broadcast_to(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            DeltaOrFullState::Delta(vec![4u8]),
            Vec::new(),
            sender_a,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            false,
        )
        .await;
        assert!(ra.is_ok(), "A's suppressed broadcast completes Ok");
        assert_eq!(
            update_queries.load(Ordering::Relaxed),
            3,
            "A's suppressed delta MUST NOT reach the executor"
        );

        // Sender B's delta (distinct payload) STILL reaches the executor — the
        // contract stays live for healthy senders despite A's backoff. It fails
        // via the stand-in, so B's channel starts counting, but the merge RAN.
        let rb = drive_relay_broadcast_to(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            DeltaOrFullState::Delta(vec![5u8]),
            Vec::new(),
            sender_b,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            false,
        )
        .await;
        let _ = drain_resync_targets(&mut notification_rx, key);
        assert!(
            rb.is_err(),
            "B's delta reaches the merge (fails via stand-in)"
        );
        assert_eq!(
            update_queries.load(Ordering::Relaxed),
            4,
            "B's delta MUST reach the executor despite A's per-sender backoff"
        );
    }

    /// #4864 review item 7(b): `ContractQueueFull` is transient backpressure, not
    /// poison — the driver's `is_contract_exec_rejection()` gate must NOT record
    /// it, so no amount of consecutive queue-full failures trips the backoff.
    /// Every delta keeps reaching the executor (no suppression).
    #[tokio::test]
    async fn queue_full_failures_do_not_trip_backoff() {
        use std::sync::atomic::Ordering;
        crate::config::GlobalTestMetrics::reset();
        let (op_manager, mut notification_rx, update_queries, _guard) =
            build_broadcast_test_node("backoff-queuefull-4864", DeltaOutcome::QueueFull).await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([51u8; 32]),
            CodeHash::new([52u8; 32]),
        );
        host_for_test(&op_manager, key);
        let sender: SocketAddr = "127.0.0.1:12600".parse().unwrap();

        // Five consecutive queue-full delta failures (well past the N=3 Invalid
        // trip threshold). None may be recorded to the backoff.
        for bytes in [vec![1u8], vec![2u8], vec![3u8], vec![4u8], vec![5u8]] {
            let driven = drive_relay_broadcast_to(
                &op_manager,
                Transaction::new::<UpdateMsg>(),
                key,
                DeltaOrFullState::Delta(bytes),
                Vec::new(),
                sender,
                crate::ring::broadcast_coverage::CoveredPeers::empty(),
                false,
            )
            .await;
            // Pin the PREMISE: every one of the five must be a queue-full
            // failure, else "5 failures did not trip the backoff" proves nothing.
            assert!(
                driven.is_err(),
                "the stand-in executor must report queue-full, got {driven:?}"
            );
            let _ = drain_resync_targets(&mut notification_rx, key);
        }
        assert_eq!(
            update_queries.load(Ordering::Relaxed),
            5,
            "every queue-full delta must still reach the executor — queue-full \
             must NOT trip the backoff (it is transient load, not poison)"
        );
        assert_eq!(
            crate::config::GlobalTestMetrics::merges_suppressed_by_backoff(),
            0,
            "no merge may be suppressed — queue-full never records a backoff entry"
        );
        assert_eq!(
            op_manager.ring.merge_backoff.contracts_in_backoff(),
            0,
            "no contract may be in backoff after only queue-full failures"
        );
    }

    /// #4864 round-4 P1 (item 3): the #4857 queue-full resync heal must be bound
    /// by the GLOBAL per-contract emit cap. A flood of DISTINCT senders (each
    /// passing its own per-(contract, sender) throttle) sending queue-full deltas
    /// for ONE contract must emit at most `EMIT_BURST` ResyncRequests total — not
    /// one per sender. Without the global cap this would be one per sender.
    #[tokio::test]
    async fn queue_full_resync_flood_is_bounded_by_global_emit_cap() {
        crate::config::GlobalTestMetrics::reset();
        let (op_manager, mut notification_rx, _update_queries, _guard) =
            build_broadcast_test_node("queuefull-emit-cap-4864", DeltaOutcome::QueueFull).await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([71u8; 32]),
            CodeHash::new([72u8; 32]),
        );
        host_for_test(&op_manager, key);
        // Six DISTINCT senders (each clears its own per-sender throttle) each send
        // a distinct-payload queue-full delta for the SAME contract.
        let sender_count = 6u16;
        for i in 0..sender_count {
            let sender: SocketAddr = format!("127.0.0.1:{}", 13000 + i).parse().unwrap();
            let driven = drive_relay_broadcast_to(
                &op_manager,
                Transaction::new::<UpdateMsg>(),
                key,
                DeltaOrFullState::Delta(vec![i as u8]),
                Vec::new(),
                sender,
                crate::ring::broadcast_coverage::CoveredPeers::empty(),
                false,
            )
            .await;
            // Pin the PREMISE: each sender's delta must actually hit queue-full,
            // or the emit cap below is never put under pressure.
            assert!(
                driven.is_err(),
                "the stand-in executor must report queue-full, got {driven:?}"
            );
        }
        // The global per-contract emit cap (EMIT_BURST = 2) bounds total emissions
        // regardless of sender count — NOT one per sender.
        let emissions = drain_resync_targets(&mut notification_rx, key);
        let burst = crate::ring::resync_rate_limit::EMIT_BURST as usize;
        assert_eq!(
            emissions.len(),
            burst,
            "queue-full resync emissions ({}) must be bounded by the global \
             per-contract cap (EMIT_BURST = {}), not one per sender ({sender_count})",
            emissions.len(),
            burst
        );
    }

    /// Pin (#4864 round-4 item 3): the queue-full resync heal helper must route
    /// through BOTH the per-(contract, sender) throttle AND the global
    /// per-contract emit cap — the latter was the #4857 bypass.
    #[test]
    fn queue_full_resync_helper_goes_through_global_emit_cap() {
        let src = include_str!("op_ctx_task.rs");
        let start = src
            .find("async fn send_dropped_broadcast_resync_request(")
            .expect("send_dropped_broadcast_resync_request not found");
        let after = &src[start + 1..];
        let end = after
            .find("\nasync fn ")
            .or_else(|| after.find("\n#[cfg(test)]"))
            .unwrap_or(after.len());
        let body = &src[start..start + 1 + end];
        assert!(
            body.contains("resync_emit_limiter"),
            "the queue-full resync helper must route through the GLOBAL \
             per-contract emit cap (resync_emit_limiter) (#4864 round-4)"
        );
        assert!(
            body.contains("begin_resync_request"),
            "and keep the per-(contract, sender) throttle"
        );
    }

    /// #4864 round-8 pin (Codex P1): every PRODUCTION `ResyncRequest` emission
    /// MUST be preceded by an `outstanding_resync_requests.record(...)` so the
    /// receive arm can correlate (and consume) the matching `ResyncResponse`. A
    /// future emit site that forgets to record would make its legitimate response
    /// look unsolicited (a silent heal regression) — and the record is the whole
    /// basis of the receive-side DoS gate, so it must never drift from the emit.
    #[test]
    fn every_production_resync_request_emit_records_outstanding() {
        let src = include_str!("op_ctx_task.rs");
        // Bound to PRODUCTION code (before the test module) so the mock emit in
        // the harness below is not counted.
        let prod_end = src.find("\nmod tests {").unwrap_or(src.len());
        let prod = &src[..prod_end];

        // EXEMPT the #4862 queue-full RETRY (`resend_dropped_broadcast_resync_request`).
        // It RE-DELIVERS an emit whose `outstanding_resync_requests.record(...)`
        // was ALREADY made by `send_dropped_broadcast_resync_request` (the initial). It
        // deliberately does NOT re-record, because re-recording would re-authorize
        // a REDUNDANT `ResyncResponse` — the opposite of round-8's drop-the-
        // redundant intent (and would re-run the full-state WASM merge the record
        // exists to bound). In the bridge-drop case the initial record is still
        // outstanding when the retry's response arrives (so it IS authorized);
        // once that record is consumed, a further retry's response is correctly
        // dropped. So the retry's re-send is legitimately un-recorded — skip it.
        let retry_start = prod
            .find("async fn resend_dropped_broadcast_resync_request(")
            .expect("resend_dropped_broadcast_resync_request (the #4862 retry) not found");
        let retry_end = retry_start
            + 1
            + prod[retry_start + 1..]
                .find("\nasync fn ")
                .unwrap_or(prod.len() - retry_start - 1);

        let mut emits = 0usize;
        let mut cursor = 0usize;
        while let Some(rel) = prod[cursor..].find("message: InterestMessage::ResyncRequest") {
            let pos = cursor + rel;
            cursor = pos + 1;
            // Skip the exempt retry re-delivery (see above).
            if (retry_start..retry_end).contains(&pos) {
                continue;
            }
            emits += 1;
            // Look back to the start of the ENCLOSING production fn for the record
            // call that authorizes the ResyncResponse this emit will provoke
            // (fmt-robust: match the field identifier, which survives
            // line-wrapping of the method chain).
            //
            // This was a fixed 600-byte lookback until #4863 moved the queue-full
            // helper's record ABOVE the retry spawn — the retry's conditional gate
            // reads that record, so it must exist before the task can observe it —
            // which pushed the record out of a byte window that was always an
            // arbitrary proxy for "same statement sequence". Scoping to the
            // enclosing fn keeps the real guarantee (an emit is preceded by its
            // record, on the same code path) without the brittle distance.
            // Anchor on the LAST fn-opening token before the emit. Must cover
            // visibility-prefixed forms (`pub async fn`, `pub(crate) async fn`):
            // matching only "\nasync fn "/"\nfn " would skip past a `pub` fn and
            // anchor to an EARLIER one, whose window may contain an unrelated
            // record — a false pass for exactly the regression this pin catches.
            let fn_start = [
                "\nasync fn ",
                "\nfn ",
                "\npub async fn ",
                "\npub fn ",
                "\npub(",
            ]
            .iter()
            .filter_map(|kw| prod[..pos].rfind(kw))
            .max()
            .unwrap_or(0);
            // Require the identifier to be part of an actual `.record(` call, not
            // merely mentioned. #4863 added the first NON-recording use of this
            // field (`is_outstanding`), so a bare identifier match would let a
            // READ satisfy a pin whose entire purpose is to require a WRITE.
            // Whitespace-stripped so rustfmt line-wrapping of the method chain
            // cannot break the match.
            let window: String = prod[fn_start..pos]
                .chars()
                .filter(|c| !c.is_whitespace())
                .collect();
            assert!(
                window.contains("outstanding_resync_requests.record("),
                "a production ResyncRequest emit at byte {pos} is NOT preceded by an \
                 outstanding_resync_requests.record(...) in the same fn — the \
                 receive arm would drop its response as unsolicited (#4864 round-8)"
            );
        }
        assert!(
            emits >= 2,
            "expected at least the queue-full-helper and delta-failure ResyncRequest \
             emit sites in production ({emits} found) — has the emit path moved?"
        );
    }

    /// Guard (#4903 review / invariant 3): the UPDATE and broadcast paths must
    /// NEVER stamp hosting recency. "UPDATE churn never counts as genuine
    /// access" is what keeps a zero-demand storm contract cost-evictable
    /// (`hosting-invariants.md` invariant 3: a storm contract whose only
    /// activity is its own UPDATE churn stays evictable) — a future refactor
    /// that routes an UPDATE through `host_contract` / `record_get_access` /
    /// `touch_hosting` / `mark_local_client_access` would make storms
    /// self-protecting and silently disarm cost-pressure eviction. This pin
    /// scans the PRODUCTION regions of the update op modules, the broadcast
    /// queue, AND the executor apply chokepoint (`executor_impl.rs`, #4903
    /// review L3 — the PUT/UPDATE state-apply path, which today reports only
    /// `ExecCpuMicros` and must never grow a recency stamp on the UPDATE side)
    /// for any recency-stamping call, with comment text stripped so prose
    /// references stay legal.
    #[test]
    fn update_and_broadcast_paths_never_stamp_hosting_recency() {
        // Strip line comments so documentation may mention the forbidden
        // calls without tripping the pin; only real code counts.
        fn code_only(src: &str) -> String {
            src.lines()
                .map(|line| line.split("//").next().unwrap_or(""))
                .collect::<Vec<_>>()
                .join("\n")
        }

        let sources: [(&str, &str); 4] = [
            (
                "operations/update/op_ctx_task.rs",
                include_str!("op_ctx_task.rs"),
            ),
            ("operations/update.rs", include_str!("../update.rs")),
            (
                "node/network_bridge/broadcast_queue.rs",
                include_str!("../../node/network_bridge/broadcast_queue.rs"),
            ),
            (
                "contract/executor/runtime/executor_impl.rs",
                include_str!("../../contract/executor/runtime/executor_impl.rs"),
            ),
        ];
        // Every entry point that stamps hosting recency (`recency_seq` /
        // `last_genuine_access`) or the local-client renewal lease
        // (`local_client_last_access`). Matched as method calls (leading dot)
        // so type/fn definitions elsewhere don't count.
        let forbidden = [
            ".host_contract(",
            ".record_get_access(",
            ".admit_contract(",
            ".record_contract_access_with_policy(",
            "admit_hosted_contract(",
            ".touch_hosting(",
            ".touch(",
            ".record_contract_access(",
            ".record_access(",
            ".record_access_with_cause(",
            ".mark_local_client_access(",
        ];
        for (name, src) in sources {
            let prod_end = src.find("\nmod tests {").unwrap_or(src.len());
            let prod = code_only(&src[..prod_end]);
            for needle in forbidden {
                assert!(
                    !prod.contains(needle),
                    "{name} production code must not call `{needle}` — an UPDATE/\
                     broadcast path stamping hosting recency would let a storm \
                     contract protect itself from cost eviction (invariant 3)"
                );
            }
        }
    }

    /// #4864 round-4 (item 9): a memoized payload replayed through the REAL
    /// `drive_relay_broadcast_to` by a SECOND sender is hard-skipped — the merge
    /// never reaches the executor, that sender's Invalid channel never trips (its
    /// OWN novel delta still merges), and no ResyncRequest is emitted. Seed the
    /// memo directly with THREE DISTINCT payloads (so each replay is a genuine
    /// memo hit rather than a `BroadcastDedupCache` hit — the dedup cache is
    /// content-addressed too, so an identical replay would be swallowed by dedup
    /// before reaching the backoff gate).
    #[tokio::test]
    async fn memoized_payload_replay_from_second_sender_is_hard_skipped() {
        use std::sync::atomic::Ordering;
        crate::config::GlobalTestMetrics::reset();
        let (op_manager, mut notification_rx, update_queries, _guard) =
            build_exec_reject_test_node("memo-replay-4864").await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([83u8; 32]),
            CodeHash::new([84u8; 32]),
        );
        host_for_test(&op_manager, key);
        let sender_a: SocketAddr = "127.0.0.1:13300".parse().unwrap();
        let sender_b: SocketAddr = "127.0.0.1:13400".parse().unwrap();

        // Seed the contract-wide memo with three distinct poison delta payloads
        // (as if sender A had already failed them). record_failure memoizes each.
        let poisons = [vec![91u8], vec![92u8], vec![93u8]];
        for p in &poisons {
            let h = crate::ring::merge_backoff::merge_payload_hash(true, p);
            op_manager.ring.merge_backoff.record_failure(
                key.id(),
                sender_a,
                crate::ring::merge_backoff::MergeFailureClass::Invalid,
                h,
            );
        }

        // Sender B replays each memoized payload: each is a hard memo skip.
        for p in &poisons {
            let r = drive_relay_broadcast_to(
                &op_manager,
                Transaction::new::<UpdateMsg>(),
                key,
                DeltaOrFullState::Delta(p.clone()),
                Vec::new(),
                sender_b,
                crate::ring::broadcast_coverage::CoveredPeers::empty(),
                false,
            )
            .await;
            assert!(
                r.is_ok(),
                "a memoized-payload skip completes Ok (like a dedup skip)"
            );
        }
        assert_eq!(
            update_queries.load(Ordering::Relaxed),
            0,
            "B's replays of memoized payloads MUST NOT reach the executor"
        );
        assert_eq!(
            crate::config::GlobalTestMetrics::merges_suppressed_by_backoff(),
            poisons.len() as u64,
            "each replay must be a memo skip (bumps merges_suppressed_by_backoff), \
             not a dedup skip"
        );
        assert!(
            drain_resync_targets(&mut notification_rx, key).is_empty(),
            "a memo skip must NOT emit a ResyncRequest"
        );

        // B's channel never tripped — its OWN novel delta still reaches the merge.
        let novel = drive_relay_broadcast_to(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            DeltaOrFullState::Delta(vec![94u8]),
            Vec::new(),
            sender_b,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            false,
        )
        .await;
        let _ = drain_resync_targets(&mut notification_rx, key);
        assert!(
            novel.is_err(),
            "B's novel delta reaches the merge (fails via stand-in)"
        );
        assert_eq!(
            update_queries.load(Ordering::Relaxed),
            1,
            "B's novel delta MUST reach the executor — the memo skips never advanced \
             B's channel"
        );
    }

    /// #4864 review item 6: a successful client-local DELTA driven through the
    /// REAL `drive_client_update` clears the CONTRACT-WIDE side (Timeout + memo)
    /// via `record_success_local`, but must NOT clear a remote sender's Invalid
    /// channel (a local success says nothing about that sender's fork).
    #[tokio::test]
    async fn client_local_delta_success_clears_contract_side_not_other_senders() {
        let (op_manager, _notification_rx, _update_queries, _guard) =
            build_broadcast_test_node("backoff-client-local-4864", DeltaOutcome::Success).await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([61u8; 32]),
            CodeHash::new([62u8; 32]),
        );
        // Make the local node host the contract so drive_client_update's
        // target=None path applies the update locally instead of erroring.
        op_manager.ring.host_contract(
            key,
            100,
            crate::ring::AccessType::Put,
            crate::ring::HostingCause::Other,
        );

        let remote_sender: SocketAddr = "127.0.0.1:12700".parse().unwrap();
        let probe_sender: SocketAddr = "127.0.0.1:12800".parse().unwrap();

        // Seed a contract-wide Timeout (trips at 1) and a remote sender's tripped
        // Invalid channel (3 consecutive).
        op_manager.ring.merge_backoff.record_failure(
            key.id(),
            remote_sender,
            crate::ring::merge_backoff::MergeFailureClass::Timeout,
            0x01,
        );
        for h in [0x11u64, 0x12, 0x13] {
            op_manager.ring.merge_backoff.record_failure(
                key.id(),
                remote_sender,
                crate::ring::merge_backoff::MergeFailureClass::Invalid,
                h,
            );
        }
        // Precondition: the contract-wide Timeout suppresses a fresh probe sender.
        assert_eq!(
            op_manager
                .ring
                .merge_backoff
                .check(key.id(), probe_sender, 0x99),
            crate::ring::merge_backoff::MergeDecision::InBackoff,
            "seeded contract-wide Timeout should suppress before the client success"
        );

        // Drive a successful client-local DELTA through the real driver.
        let outcome = drive_client_update(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            UpdateData::Delta(StateDelta::from(vec![7u8, 7, 7])),
            RelatedContracts::default(),
        )
        .await;
        assert!(
            outcome.is_ok(),
            "client-local delta merge should succeed via the stand-in: {outcome:?}"
        );

        // Contract-wide side (Timeout + memo) is cleared: the probe sender, which
        // has no Invalid channel of its own, is now Allowed.
        assert_eq!(
            op_manager
                .ring
                .merge_backoff
                .check(key.id(), probe_sender, 0x99),
            crate::ring::merge_backoff::MergeDecision::Allow,
            "record_success_local must clear the contract-wide Timeout + memo"
        );
        // But the remote sender's Invalid channel is UNTOUCHED — still suppressed.
        assert_eq!(
            op_manager
                .ring
                .merge_backoff
                .check(key.id(), remote_sender, 0x99),
            crate::ring::merge_backoff::MergeDecision::InBackoff,
            "a local client's success must NOT clear a remote sender's Invalid \
             channel (it says nothing about that sender's fork)"
        );
    }

    /// #4864 round-4 addendum (CI rule-review): the client-path mirror of
    /// `full_state_success_does_not_reset_backoff`. A successful client-local
    /// FULL-STATE update (`is_delta_update == false`) driven through the REAL
    /// `drive_client_update` must NOT reset the backoff — `record_success_local`
    /// is gated `is_delta_update`, and a full-state apply is fork-flippable so it
    /// proves nothing about convergence. Closes the bot warning that the
    /// delta-only gating was source-scrape-only. (With round-4 item 1 the
    /// contract-side clear also needs `changed`, but the `is_delta` gate fires
    /// first, so this holds regardless of `changed`.)
    #[tokio::test]
    async fn client_local_full_state_success_does_not_reset_backoff() {
        let (op_manager, _notification_rx, _update_queries, _guard) =
            build_broadcast_test_node("backoff-client-fullstate-4864", DeltaOutcome::Success).await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([63u8; 32]),
            CodeHash::new([64u8; 32]),
        );
        op_manager.ring.host_contract(
            key,
            100,
            crate::ring::AccessType::Put,
            crate::ring::HostingCause::Other,
        );

        let remote_sender: SocketAddr = "127.0.0.1:15100".parse().unwrap();
        let probe_sender: SocketAddr = "127.0.0.1:15200".parse().unwrap();

        // Seed a contract-wide Timeout + a remote sender's tripped Invalid channel.
        op_manager.ring.merge_backoff.record_failure(
            key.id(),
            remote_sender,
            crate::ring::merge_backoff::MergeFailureClass::Timeout,
            0x01,
        );
        for h in [0x11u64, 0x12, 0x13] {
            op_manager.ring.merge_backoff.record_failure(
                key.id(),
                remote_sender,
                crate::ring::merge_backoff::MergeFailureClass::Invalid,
                h,
            );
        }
        assert_eq!(
            op_manager
                .ring
                .merge_backoff
                .check(key.id(), probe_sender, 0x99),
            crate::ring::merge_backoff::MergeDecision::InBackoff,
            "seeded contract-wide Timeout should suppress before the client update"
        );

        // Drive a successful client-local FULL-STATE update (is_delta_update=false).
        let outcome = drive_client_update(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            UpdateData::State(State::from(vec![9u8, 9, 9])),
            RelatedContracts::default(),
        )
        .await;
        assert!(
            outcome.is_ok(),
            "client-local full-state update should succeed via the stand-in: {outcome:?}"
        );

        // The backoff is NOT reset: the contract-wide Timeout still suppresses the
        // probe (a full-state apply is not convergence evidence, delta-only reset).
        assert_eq!(
            op_manager
                .ring
                .merge_backoff
                .check(key.id(), probe_sender, 0x99),
            crate::ring::merge_backoff::MergeDecision::InBackoff,
            "a client FULL-STATE success must NOT clear the contract-wide Timeout \
             (record_success_local is gated is_delta_update)"
        );
        // ... and the remote sender's Invalid channel is likewise untouched.
        assert_eq!(
            op_manager
                .ring
                .merge_backoff
                .check(key.id(), remote_sender, 0x99),
            crate::ring::merge_backoff::MergeDecision::InBackoff,
            "a client FULL-STATE success must NOT clear a remote sender's Invalid channel"
        );
    }

    /// #4864 round-5 item 4: a successful client-local DELTA that did NOT advance
    /// state (`state_changed == false`, e.g. an idempotent re-apply) driven
    /// through the REAL `drive_client_update` must NOT clear the contract-side
    /// backoff — `record_success_local` is gated `changed`, so a no-op success is
    /// not a state-generation signal. This closes the round-4 no-op-wipe bug end
    /// to end (previously not drivable: no harness variant returned Ok with
    /// `state_changed: false`).
    #[tokio::test]
    async fn client_local_no_op_delta_success_does_not_clear_contract_side() {
        let (op_manager, _notification_rx, _update_queries, _guard) = build_broadcast_test_node(
            "backoff-client-nochange-4864",
            DeltaOutcome::SuccessNoChange,
        )
        .await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([65u8; 32]),
            CodeHash::new([66u8; 32]),
        );
        op_manager.ring.host_contract(
            key,
            100,
            crate::ring::AccessType::Put,
            crate::ring::HostingCause::Other,
        );

        let remote_sender: SocketAddr = "127.0.0.1:15300".parse().unwrap();
        let probe_sender: SocketAddr = "127.0.0.1:15400".parse().unwrap();

        // Seed a contract-wide Timeout + a remote sender's tripped Invalid channel.
        op_manager.ring.merge_backoff.record_failure(
            key.id(),
            remote_sender,
            crate::ring::merge_backoff::MergeFailureClass::Timeout,
            0x01,
        );
        for h in [0x11u64, 0x12, 0x13] {
            op_manager.ring.merge_backoff.record_failure(
                key.id(),
                remote_sender,
                crate::ring::merge_backoff::MergeFailureClass::Invalid,
                h,
            );
        }
        assert_eq!(
            op_manager
                .ring
                .merge_backoff
                .check(key.id(), probe_sender, 0x99),
            crate::ring::merge_backoff::MergeDecision::InBackoff,
            "seeded contract-wide Timeout should suppress before the client update"
        );

        // Drive a client-local DELTA (is_delta_update == true) that SUCCEEDS with
        // state_changed == false via the stand-in.
        let outcome = drive_client_update(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            UpdateData::Delta(StateDelta::from(vec![7u8, 7, 7])),
            RelatedContracts::default(),
        )
        .await;
        assert!(
            outcome.is_ok(),
            "no-op client-local delta should succeed via the stand-in: {outcome:?}"
        );

        // The contract-side backoff is NOT cleared (the state did not advance): the
        // probe is still suppressed by the contract-wide Timeout.
        assert_eq!(
            op_manager
                .ring
                .merge_backoff
                .check(key.id(), probe_sender, 0x99),
            crate::ring::merge_backoff::MergeDecision::InBackoff,
            "a no-op (changed=false) client delta success must NOT clear the \
             contract-wide Timeout (record_success_local is gated on changed)"
        );
        // ... and the remote sender's Invalid channel is likewise untouched.
        assert_eq!(
            op_manager
                .ring
                .merge_backoff
                .check(key.id(), remote_sender, 0x99),
            crate::ring::merge_backoff::MergeDecision::InBackoff,
            "a no-op client delta success must NOT clear a remote sender's Invalid channel"
        );
    }

    /// Pin (#4864 round-5 item 4): the three success call sites must pass the REAL
    /// `changed` field, not a literal `true` — a literal would re-introduce the
    /// round-4 no-op-wipe bug (wiping the contract-side Timeout/memo on every
    /// no-op merge) while passing every other test.
    #[test]
    fn success_sites_pass_real_changed_flag_not_a_literal() {
        let src = include_str!("op_ctx_task.rs");
        // Both drive_client_update success arms pass execution.changed.
        let client = extract_fn_body(src, "async fn drive_client_update(");
        let client_calls = client
            .matches("record_success_local(key.id(), execution.changed)")
            .count();
        assert!(
            client_calls >= 2,
            "both drive_client_update success arms must pass the REAL \
             execution.changed to record_success_local (found {client_calls}, \
             expected >= 2) — not a literal `true` (#4864 round-5 item 4)"
        );
        assert!(
            !client.contains("record_success_local(key.id(), true)"),
            "drive_client_update must NOT hardcode `true` for the changed flag"
        );
        // The relay broadcast success arm passes result.changed AS THE ARGUMENT of
        // record_success_from_sender (anchored to the call, not a loose match on
        // the whole body — #4864 round-6 item 6a).
        let relay = broadcast_to_driver_src();
        let call = relay.find(".record_success_from_sender(").expect(
            "drive_relay_broadcast_to must clear the backoff via record_success_from_sender",
        );
        let call_args = &relay[call..(call + 160).min(relay.len())];
        assert!(
            call_args.contains("result.changed"),
            "record_success_from_sender must be passed the REAL result.changed \
             (found in its arg list), not a literal `true` (#4864 round-5 item 4)"
        );
    }

    /// Pin (#4864 round-5 item 6): the CHANGED streaming full-state apply arm MUST
    /// call `invalidate_payload_memo` inside the `if exec.changed` gate — same
    /// reason as the node.rs resync-apply site: a state-advancing full-state apply
    /// invalidates the memo's premise. Dropping it silently widens the staleness
    /// corner to the full 10-min TTL. (The streaming path still must NOT reset the
    /// backoff — covered by `broadcast_to_streaming_has_backoff_wiring`.)
    #[test]
    fn streaming_changed_apply_invalidates_payload_memo() {
        let src = include_str!("op_ctx_task.rs");
        let st = extract_fn_body(src, "async fn apply_streaming_broadcast(");
        let changed_gate = st
            .find("if exec.changed")
            .expect("streaming Ok arm must gate on `if exec.changed`");
        // Brace-match the `if exec.changed { ... }` block so we assert containment,
        // not just relative order (#4864 round-6 item 6b).
        let open_brace = changed_gate
            + st[changed_gate..]
                .find('{')
                .expect("if exec.changed block must have a body");
        let mut depth = 0usize;
        let mut close_brace = None;
        for (i, ch) in st[open_brace..].char_indices() {
            match ch {
                '{' => depth += 1,
                '}' => {
                    depth -= 1;
                    if depth == 0 {
                        close_brace = Some(open_brace + i);
                        break;
                    }
                }
                _ => {}
            }
        }
        let close_brace = close_brace.expect("if exec.changed block must be balanced");
        let invalidate = concat!("invalidate_", "payload_memo(");
        let inv_pos = st.find(invalidate).expect(
            "the CHANGED streaming full-state apply must call invalidate_payload_memo \
             (#4864 round-5 item 6)",
        );
        assert!(
            open_brace < inv_pos && inv_pos < close_brace,
            "invalidate_payload_memo ({inv_pos}) must be INSIDE the `if exec.changed \
             {{ .. }}` block ({open_brace}..{close_brace}) so a no-op streaming apply \
             does not invalidate the memo"
        );
    }

    /// #4864 round-9 item 3: the NON-streaming CHANGED full-state success arms
    /// (relay `drive_relay_broadcast_to` + client `drive_client_update`) MUST also
    /// invalidate the failed-payload memo (memo only, NO backoff reset), so a
    /// payload that failed against old state doesn't stay KnownFailedPayload for up
    /// to FAILED_PAYLOAD_TTL after a full state advances it — the omission the
    /// streaming and resync-apply paths did NOT have. Mirror of
    /// `streaming_changed_apply_invalidates_payload_memo` for the other two drivers.
    #[test]
    fn nonstreaming_changed_fullstate_success_invalidates_payload_memo() {
        let src = include_str!("op_ctx_task.rs");
        let invalidate = concat!("invalidate_", "payload_memo(");
        for (fn_needle, changed_expr) in [
            (
                "async fn drive_relay_broadcast_to(",
                "else if result.changed",
            ),
            ("async fn drive_client_update(", "else if execution.changed"),
        ] {
            let body = extract_fn_body(src, fn_needle);
            let gate = body.find(changed_expr).unwrap_or_else(|| {
                panic!(
                    "`{fn_needle}` must have an `{changed_expr}` full-state success arm \
                     (#4864 round-9 item 3)"
                )
            });
            // Brace-match the else-if block; the memo invalidation must be INSIDE it
            // (so a NO-op full-state apply does not invalidate the memo).
            let open_brace = gate
                + body[gate..]
                    .find('{')
                    .expect("else-if block must have a body");
            let mut depth = 0usize;
            let mut close = None;
            for (i, ch) in body[open_brace..].char_indices() {
                match ch {
                    '{' => depth += 1,
                    '}' => {
                        depth -= 1;
                        if depth == 0 {
                            close = Some(open_brace + i);
                            break;
                        }
                    }
                    _ => {}
                }
            }
            let close = close.expect("else-if block must be balanced");
            let inv = body
                .find(invalidate)
                .unwrap_or_else(|| panic!("`{fn_needle}` must call invalidate_payload_memo"));
            assert!(
                open_brace < inv && inv < close,
                "`{fn_needle}`: invalidate_payload_memo must be INSIDE the \
                 `{changed_expr}` full-state block (memo-only, gated on changed)"
            );
        }
    }

    /// Issue #4857 (P2): the immediate queue-full `ResyncRequest` rides a lossy
    /// path (event loop → `P2pBridge::try_send`) and can be dropped under the
    /// same backpressure that caused the queue-full drop. If it is, the sender
    /// never clears its poisoned summary and a one-off change diverges until the
    /// ~5-min heartbeat. `send_dropped_broadcast_resync_request` therefore schedules a
    /// BOUNDED trailing retry that re-dispatches the ResyncRequest within the
    /// single reserved throttle window.
    ///
    /// This test drives ONE queue-full drop, then advances virtual time (which,
    /// with no injected clock override, IS the throttle's clock) and asserts the
    /// trailing retry re-emits exactly `QUEUE_FULL_RESYNC_MAX_RETRIES` additional
    /// ResyncRequests (all to the original sender) — proving the resync heals
    /// without waiting on the heartbeat, even though no further broadcast occurs
    /// (the rarely-changing-field case). Time advances stay under the 30s
    /// reservation deadline so the deadline gate does not trip here (the
    /// deadline-stop behavior is covered by
    /// `queue_full_resync_retry_stops_after_reservation_deadline`).
    #[tokio::test(start_paused = true)]
    async fn queue_full_resync_retry_redispatches_within_reservation() {
        let (op_manager, mut notification_rx, _guard) =
            build_queue_full_test_node("queue-full-resync-4857-retry").await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([9u8; 32]),
            CodeHash::new([10u8; 32]),
        );
        host_for_test(&op_manager, key);
        let sender_addr: SocketAddr = "127.0.0.1:12300".parse().unwrap();

        // One queue-full drop → immediate ResyncRequest + a spawned trailing
        // retry task. No second broadcast is issued (the rarely-changing field
        // case), so the only way further ResyncRequests appear is the retry.
        let r1 = drive_relay_broadcast_to(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            DeltaOrFullState::Delta(vec![1, 2, 3]),
            Vec::new(),
            sender_addr,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            false,
        )
        .await;
        assert!(
            r1.as_ref()
                .err()
                .is_some_and(|e| e.is_contract_queue_full()),
            "expected a queue-full error from the stand-in handler, got {r1:?}"
        );
        assert_eq!(
            drain_resync_targets(&mut notification_rx, key),
            vec![sender_addr],
            "the immediate (pre-retry) ResyncRequest must fire exactly once"
        );

        // Let the spawned retry task run through its bounded, jittered waits.
        // The retry paces on the throttle's clock via a `now()`-poll, so advance
        // the (paused) clock in small steps and yield between them to let the
        // poll loop make progress; drain after each. 40 × 500ms = 20s total,
        // safely under the 30s reservation deadline, and we stop as soon as both
        // retries have fired. The extra rounds after that prove the retry does
        // NOT keep emitting past the bound.
        let mut retries = Vec::new();
        for _ in 0..40 {
            if retries.len() >= QUEUE_FULL_RESYNC_MAX_RETRIES as usize {
                break;
            }
            tokio::time::advance(Duration::from_millis(500)).await;
            tokio::task::yield_now().await;
            retries.extend(drain_resync_targets(&mut notification_rx, key));
        }

        assert_eq!(
            retries.len(),
            QUEUE_FULL_RESYNC_MAX_RETRIES as usize,
            "the trailing retry must re-dispatch the ResyncRequest exactly \
             QUEUE_FULL_RESYNC_MAX_RETRIES times within the single reservation, \
             so a bridge-dropped resync heals before the ~5-min heartbeat — and \
             must NOT exceed that bound (storm bound #4251)"
        );
        assert!(
            retries.iter().all(|t| *t == sender_addr),
            "every retry ResyncRequest must target the original sender, got {retries:?}"
        );
    }

    /// Issue #4863: the #4862 trailing retry must be CONDITIONAL — it must NOT
    /// re-dispatch once the first queue-full `ResyncRequest` is observed to have
    /// landed. Every `ResyncRequest` makes the sender clear its cached summary
    /// of us and re-send FULL contract state, so a blind retry lands up to
    /// `QUEUE_FULL_RESYNC_MAX_RETRIES` redundant full-state `ResyncResponse`s on
    /// a receiver whose queue was full moments ago — the exact amplification the
    /// #4251 storm bound exists to avoid.
    ///
    /// The observed-landed signal is the #4864 round-8 correlation record: the
    /// `ResyncResponse` receive arm (`node.rs`) require-and-CONSUMES the
    /// `(contract, sender)` entry before applying, so the entry's absence is an
    /// END-TO-END confirmation that the request landed, the sender answered, and
    /// we authorized the answer.
    ///
    /// This drives ONE queue-full drop, then simulates the response landing
    /// exactly the way the receive arm does (consume the record), then advances
    /// the throttle's clock across the whole retry burst window. NO retry may
    /// fire. It also asserts the node-wide retry slot (#4862 P1) is RELEASED on
    /// the skip rather than burned.
    #[tokio::test(start_paused = true)]
    async fn queue_full_resync_retry_skipped_once_response_landed() {
        let (op_manager, mut notification_rx, _guard) =
            build_queue_full_test_node("queue-full-resync-4863-landed").await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([17u8; 32]),
            CodeHash::new([18u8; 32]),
        );
        host_for_test(&op_manager, key);
        let sender_addr: SocketAddr = "127.0.0.1:12700".parse().unwrap();

        let r1 = drive_relay_broadcast_to(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            DeltaOrFullState::Delta(vec![1, 2, 3]),
            Vec::new(),
            sender_addr,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            false,
        )
        .await;
        assert!(
            r1.as_ref()
                .err()
                .is_some_and(|e| e.is_contract_queue_full()),
            "expected a queue-full error from the stand-in handler, got {r1:?}"
        );
        assert_eq!(
            drain_resync_targets(&mut notification_rx, key),
            vec![sender_addr],
            "the immediate (pre-retry) ResyncRequest must fire exactly once"
        );

        // The sender's `ResyncResponse` arrives: `node.rs`'s receive arm
        // require-and-consumes the outstanding correlation record before applying
        // the full state. Doing exactly that here IS the "first request landed"
        // event, from the retry's point of view.
        assert!(
            op_manager
                .ring
                .outstanding_resync_requests
                .consume(*key.id(), sender_addr, 0),
            "the helper must have recorded the outstanding request, so the \
             matching ResyncResponse is authorized once (#4864 round-8)"
        );

        // Advance the throttle's clock across the whole retry burst (20s, under
        // the 30s reservation deadline) — the same pacing the blind-retry test
        // uses to observe both retries.
        let mut retries = Vec::new();
        for _ in 0..40 {
            tokio::time::advance(Duration::from_millis(500)).await;
            tokio::task::yield_now().await;
            retries.extend(drain_resync_targets(&mut notification_rx, key));
        }

        assert!(
            retries.is_empty(),
            "the first ResyncRequest already landed (its ResyncResponse was \
             received and consumed), so the trailing retry MUST NOT re-dispatch \
             — each redundant request costs another full-state ResyncResponse \
             onto a just-saturated receiver (#4863). Got {retries:?}"
        );
        assert_eq!(
            op_manager.interest_manager.outstanding_resync_retries(),
            0,
            "skipping the retry must RELEASE the node-wide retry slot (the task \
             returns and its RAII guard drops), never burn it (#4862 P1)"
        );
    }

    /// Issue #4863 (edge case): the conditional gate is re-evaluated on EVERY
    /// attempt, not just the first. When the `ResyncResponse` lands between
    /// retry 1 and retry 2, retry 1 legitimately fired (nothing had landed yet)
    /// but retry 2 MUST be skipped.
    ///
    /// This is the partial-heal case a first-attempt-only check would miss, and
    /// it also proves the gate stops the burst rather than merely delaying it.
    #[tokio::test(start_paused = true)]
    async fn queue_full_resync_retry_stops_at_the_attempt_after_response_lands() {
        let (op_manager, mut notification_rx, _guard) =
            build_queue_full_test_node("queue-full-resync-4863-midburst").await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([19u8; 32]),
            CodeHash::new([20u8; 32]),
        );
        host_for_test(&op_manager, key);
        let sender_addr: SocketAddr = "127.0.0.1:12800".parse().unwrap();

        let r1 = drive_relay_broadcast_to(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            DeltaOrFullState::Delta(vec![1, 2, 3]),
            Vec::new(),
            sender_addr,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            false,
        )
        .await;
        assert!(
            r1.as_ref()
                .err()
                .is_some_and(|e| e.is_contract_queue_full()),
            "expected a queue-full error from the stand-in handler, got {r1:?}"
        );
        assert_eq!(
            drain_resync_targets(&mut notification_rx, key),
            vec![sender_addr],
            "the immediate (pre-retry) ResyncRequest must fire exactly once"
        );

        // Nothing has landed yet → the FIRST retry must still fire (the #4857
        // heal for a genuinely bridge-dropped request is preserved).
        let mut retries = Vec::new();
        for _ in 0..20 {
            tokio::time::advance(Duration::from_millis(500)).await;
            tokio::task::yield_now().await;
            retries.extend(drain_resync_targets(&mut notification_rx, key));
            if !retries.is_empty() {
                break;
            }
        }
        assert_eq!(
            retries.len(),
            1,
            "with nothing landed, the first trailing retry MUST still fire \
             (preserves the #4857 heal), got {retries:?}"
        );

        // NOW the response lands (receive arm consumes the correlation record).
        assert!(
            op_manager
                .ring
                .outstanding_resync_requests
                .consume(*key.id(), sender_addr, 0),
            "the outstanding record must still be present before the response lands"
        );

        // Advance across the remaining burst window; retry 2 must be skipped.
        for _ in 0..30 {
            tokio::time::advance(Duration::from_millis(500)).await;
            tokio::task::yield_now().await;
            retries.extend(drain_resync_targets(&mut notification_rx, key));
        }
        assert_eq!(
            retries.len(),
            1,
            "once the response lands mid-burst, every REMAINING attempt must be \
             skipped — the gate is re-evaluated per attempt (#4863). Got {retries:?}"
        );
        assert_eq!(
            op_manager.interest_manager.outstanding_resync_retries(),
            0,
            "the retry task must exit and free its node-wide slot (#4862 P1)"
        );
    }

    /// Issue #4857 (P2, review P2-A): the trailing retry burst is anchored to
    /// the reservation deadline on the throttle's OWN clock. If the injected
    /// clock crosses that deadline before a retry's target is reached, the retry
    /// task MUST stop — never dispatching into a fresh reservation window. This
    /// makes the #4251 `1 + MAX`-per-window bound rigorous even when the caller's
    /// blocking `notify_node_event(...).await` consumed most of the window.
    ///
    /// Here the (paused) clock — which, with no override, IS the throttle's
    /// clock — is advanced PAST the 30s `RESYNC_REQUEST_MIN_INTERVAL` before any
    /// retry's jittered target elapses, so the deadline gate fires first and
    /// NO retry is emitted.
    #[tokio::test(start_paused = true)]
    async fn queue_full_resync_retry_stops_after_reservation_deadline() {
        let (op_manager, mut notification_rx, _guard) =
            build_queue_full_test_node("queue-full-resync-4857-deadline").await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([11u8; 32]),
            CodeHash::new([12u8; 32]),
        );
        host_for_test(&op_manager, key);
        let sender_addr: SocketAddr = "127.0.0.1:12400".parse().unwrap();

        let r1 = drive_relay_broadcast_to(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            DeltaOrFullState::Delta(vec![1, 2, 3]),
            Vec::new(),
            sender_addr,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            false,
        )
        .await;
        assert!(
            r1.as_ref()
                .err()
                .is_some_and(|e| e.is_contract_queue_full()),
            "expected a queue-full error from the stand-in handler, got {r1:?}"
        );
        assert_eq!(
            drain_resync_targets(&mut notification_rx, key),
            vec![sender_addr],
            "the immediate (pre-retry) ResyncRequest must fire exactly once"
        );

        // Let the retry task reach its first poll wait, then jump the clock PAST
        // the 30s reservation deadline (RESYNC_REQUEST_MIN_INTERVAL, interest.rs).
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(35)).await;
        // Give the task several scheduling turns to observe the elapsed deadline
        // and return without dispatching.
        let mut retries = Vec::new();
        for _ in 0..5 {
            tokio::task::yield_now().await;
            retries.extend(drain_resync_targets(&mut notification_rx, key));
        }

        assert!(
            retries.is_empty(),
            "once the injected clock passes the reservation deadline, the retry \
             MUST stop and emit no further ResyncRequests (P2-A), got {retries:?}"
        );
    }

    /// Issue #4857 (P2, DST backstop): the retry gates on the injected throttle
    /// clock, but that clock may be a DECOUPLED `hosting_time_source_override`
    /// (`SharedMockTimeSource`) that a sim FREEZES before the reservation
    /// deadline. If termination depended SOLELY on the injected clock, the poll
    /// would spin forever (a `start_paused` test hangs; a real sim leaks a task
    /// per drop). The tokio-clock liveness backstop must terminate the task
    /// regardless.
    ///
    /// This test injects a mock clock, FREEZES it (never advances it) below the
    /// deadline, then lets ONLY tokio time advance (`start_paused` auto-advance).
    /// It asserts (a) the retry task TERMINATES within a bounded tokio budget —
    /// a spin would make the `timeout` fail instead of hanging — and (b) NO
    /// retry dispatches (the frozen injected clock never crosses a target).
    #[tokio::test(start_paused = true)]
    async fn queue_full_resync_retry_terminates_when_injected_clock_frozen() {
        let (op_manager, mut notification_rx, _guard) = build_queue_full_test_node_with_clock(
            "queue-full-resync-4857-frozen-clock",
            Some(
                Arc::new(crate::util::time_source::SharedMockTimeSource::new())
                    as crate::util::time_source::DynTimeSource,
            ),
        )
        .await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([13u8; 32]),
            CodeHash::new([14u8; 32]),
        );
        let sender_addr: SocketAddr = "127.0.0.1:12500".parse().unwrap();

        // Deadline FAR in the injected-clock future: the mock is frozen at ~0,
        // so `now >= target` and `now >= reservation_deadline` never hold and
        // only the tokio backstop can stop the task.
        let reservation_deadline = op_manager.interest_manager.now() + Duration::from_secs(30);

        // This test drives the retry DIRECTLY, so it does what the real caller
        // (`send_dropped_broadcast_resync_request`) does and records the outstanding
        // request first.
        //
        // Note this record is INERT here, and deliberately so: the injected clock
        // is frozen at ~0, so `now >= target` never holds and the wait loop can
        // only exit via the tokio liveness backstop — the #4863 landed-gate below
        // it is never reached. The record keeps the fixture faithful to the real
        // caller (and makes the test strictly stricter if the gate ever does
        // become reachable on this path) but it is NOT what makes this test pass,
        // and this test does NOT cover the gate on the frozen-clock path.
        let _correlated = op_manager
            .ring
            .outstanding_resync_requests
            .record(*key.id(), sender_addr);

        let op_mgr = op_manager.clone();
        let handle = tokio::spawn(async move {
            resend_dropped_broadcast_resync_request(
                &op_mgr,
                key,
                sender_addr,
                Transaction::new::<UpdateMsg>(),
                reservation_deadline,
                true,
            )
            .await;
        });

        // The mock clock stays FROZEN. Under `start_paused`, tokio auto-advances
        // while everything is parked, driving the poll's sleeps and — via the
        // backstop — the ~30s tokio floor. `timeout` converts a spin into a
        // failure rather than an indefinite hang.
        let terminated = tokio::time::timeout(Duration::from_secs(300), handle).await;
        assert!(
            terminated.is_ok(),
            "the retry task MUST terminate via the tokio liveness backstop when \
             the injected clock is frozen — a spin would hang here (DST safety, \
             #4857 P2)"
        );
        terminated.unwrap().expect("retry task must not panic");

        assert!(
            drain_resync_targets(&mut notification_rx, key).is_empty(),
            "a frozen injected clock never crosses a retry target, so no retry \
             ResyncRequest should dispatch"
        );
    }

    /// Issue #4862 (P1): the node-wide retry-task cap bounds outstanding retry
    /// tasks even when the throttle LRU evicts active reservations under key
    /// churn. Reserving up to the cap succeeds; the next reservation is refused
    /// (so `send_dropped_broadcast_resync_request` skips the spawn — the immediate
    /// ResyncRequest still sends); freeing a slot re-admits exactly one. The
    /// outstanding count never exceeds the cap (hard CAS cap). Uses a per-node
    /// OpManager so the count is isolated from other tests.
    #[tokio::test]
    async fn queue_full_resync_retry_slot_cap_bounds_outstanding_tasks() {
        let (op_manager, _rx, _guard) =
            build_queue_full_test_node("queue-full-resync-4857-cap").await;
        let im = &op_manager.interest_manager;
        let cap = crate::ring::interest::MAX_OUTSTANDING_QUEUE_FULL_RESYNC_RETRIES;

        // Reserve up to the cap — simulating `cap` outstanding retry tasks that
        // LRU churn would have spawned. Every reservation within the cap succeeds.
        let mut slots = Vec::new();
        for i in 0..cap {
            let slot = im
                .try_reserve_resync_retry_slot()
                .unwrap_or_else(|| panic!("reservation {i} within the cap must succeed"));
            slots.push(slot);
        }
        assert_eq!(
            im.outstanding_resync_retries(),
            cap,
            "outstanding count must reach exactly the cap"
        );

        // At cap: a further reservation is refused (the caller skips the spawn;
        // the immediate ResyncRequest is unaffected), and the count does NOT grow.
        assert!(
            im.try_reserve_resync_retry_slot().is_none(),
            "at cap, a further retry-slot reservation MUST be refused (#4862 P1)"
        );
        assert_eq!(
            im.outstanding_resync_retries(),
            cap,
            "a refused reservation must not increment the count (hard cap)"
        );

        // Freeing one slot re-admits exactly one.
        slots.pop();
        assert_eq!(
            im.outstanding_resync_retries(),
            cap - 1,
            "dropping a slot guard must free it"
        );
        let readmit = im.try_reserve_resync_retry_slot();
        assert!(
            readmit.is_some(),
            "a freed slot must re-admit exactly one reservation"
        );
        assert_eq!(
            im.outstanding_resync_retries(),
            cap,
            "re-admission returns the count to the cap"
        );

        drop(slots);
        drop(readmit);
        assert_eq!(
            im.outstanding_resync_retries(),
            0,
            "every slot guard frees its slot on drop"
        );
    }

    /// Issue #4862 (P2): when the initial (blocking) enqueue consumes most of the
    /// reservation window, a fixed `now + jittered_delay` first target would
    /// already be PAST the deadline → the retry would return with ZERO attempts,
    /// failing to heal the exact backpressure case. The clamp pulls the first
    /// target into the remaining window so ≥1 retry still dispatches within
    /// `[now, reservation_deadline)`.
    ///
    /// Simulated by calling the retry with a deadline only 500ms out (well below
    /// a jittered attempt-1 delay of ~1.6-2.4s) and asserting a retry fires
    /// before it — without the clamp, none would.
    #[tokio::test(start_paused = true)]
    async fn queue_full_resync_retry_fires_within_a_short_remaining_window() {
        let (op_manager, mut notification_rx, _guard) =
            build_queue_full_test_node("queue-full-resync-4857-shortwindow").await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([15u8; 32]),
            CodeHash::new([16u8; 32]),
        );
        let sender_addr: SocketAddr = "127.0.0.1:12600".parse().unwrap();

        // Deadline only 500ms out — much less than jittered_resync_retry_delay(1)
        // (~1.6-2.4s), so a fixed first target would exceed it.
        let reservation_deadline = op_manager.interest_manager.now() + Duration::from_millis(500);
        // Driving the retry DIRECTLY, so record the outstanding request the way
        // the real caller (`send_dropped_broadcast_resync_request`) does — otherwise the
        // #4863 landed-gate skips every attempt and this test would fail for a
        // reason unrelated to the clamp it is pinning. (Unlike the frozen-clock
        // test, the gate IS reachable here — the 500ms deadline clamps the first
        // target to ~250ms, which the injected clock does reach.)
        let _correlated = op_manager
            .ring
            .outstanding_resync_requests
            .record(*key.id(), sender_addr);
        let op_mgr = op_manager.clone();
        let handle = tokio::spawn(async move {
            resend_dropped_broadcast_resync_request(
                &op_mgr,
                key,
                sender_addr,
                Transaction::new::<UpdateMsg>(),
                reservation_deadline,
                true,
            )
            .await;
        });

        // Advance up to the deadline in small steps; a clamped retry must fire.
        let mut fired = Vec::new();
        for _ in 0..20 {
            tokio::time::advance(Duration::from_millis(50)).await;
            tokio::task::yield_now().await;
            fired.extend(drain_resync_targets(&mut notification_rx, key));
            if !fired.is_empty() {
                break;
            }
        }
        tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("the resend task must finish once the deadline passes")
            .expect("the resend task must not panic");

        assert!(
            !fired.is_empty(),
            "with a short remaining window the clamp must still fire ≥1 retry \
             within [now, reservation_deadline) (#4862 P2), got none"
        );
        assert!(
            fired.iter().all(|t| *t == sender_addr),
            "retry must target the original sender, got {fired:?}"
        );
    }

    /// Issue #4857 (P2) storm-bound pin: the trailing retry must (1) be spawned
    /// only AFTER both rate-limit gates pass (the per-sender `begin_resync_request`
    /// reservation and the global `resync_emit_limiter` emit cap), never on a
    /// throttled/suppressed drop, and (2) create NO new reservation and stay
    /// bounded, so the #4251 steady-state cap (≤ `1 + QUEUE_FULL_RESYNC_MAX_RETRIES`
    /// ResyncRequests per (contract, peer) per 30s window) is preserved.
    #[test]
    fn queue_full_resync_retry_is_bounded_and_reservation_scoped() {
        let src = include_str!("op_ctx_task.rs");
        let fn_body = |name: &str| -> &str {
            let start = src.find(name).unwrap_or_else(|| panic!("{name} not found"));
            let after = &src[start + 1..];
            // Terminate on ANY fn opener, not just `async fn` (review finding
            // 19). Plain `fn`s sit between the async ones this pin slices —
            // `jittered_resync_retry_delay` between the two resync fns,
            // `seed_sender_summary_from_broadcast` before the broadcast driver
            // — so an `async fn`-only terminator ran a slice straight through
            // them into the NEXT async fn, and a gate deleted from the sliced
            // function would still satisfy the pin as long as the same
            // identifier appeared anywhere downstream. Taking the MINIMUM
            // rather than the first match matters: the openers are not in
            // source order.
            let end = [
                "\nasync fn ",
                "\nfn ",
                "\npub async fn ",
                "\npub fn ",
                "\npub(",
            ]
            .iter()
            .filter_map(|kw| after.find(kw))
            .chain(after.find("\n#[cfg(test)]"))
            .min()
            .unwrap_or(after.len());
            &src[start..start + 1 + end]
        };

        // (1) The retry is scheduled only AFTER both rate-limit gates pass — the
        // per-(contract, sender) throttle reservation (`begin_resync_request`) and
        // the global per-contract emit cap (`resync_emit_limiter`, #4864) — so it
        // never runs on a throttled or globally-suppressed drop.
        let helper = fn_body("async fn send_dropped_broadcast_resync_request(");
        let gate = helper
            .find(".begin_resync_request(")
            .expect("helper must gate on begin_resync_request (per-sender throttle, #4251)");
        let global_cap = helper
            .find("resync_emit_limiter")
            .expect("helper must gate on the global per-contract emit cap (#4864)");
        let spawn = helper
            .find("resend_dropped_broadcast_resync_request(")
            .expect("helper must schedule the trailing retry (heal #4857 P2)");
        assert!(
            gate < spawn && global_cap < spawn,
            "the trailing-retry spawn MUST come AFTER both the begin_resync_request \
             reservation and the global emit-cap gate, so retries only run within a \
             granted, globally-authorized reservation (never on a throttled or \
             suppressed drop)"
        );
        assert!(
            helper.contains("GlobalExecutor::spawn("),
            "the trailing retry must be a spawned background task"
        );

        // (1a) The retry spawn is gated on a node-wide slot (#4862 P1) so LRU
        // churn cannot spawn unbounded overlapping retry tasks, and the slot is
        // moved INTO the task (freed on completion via its Drop guard).
        let reserve = helper.find("try_reserve_resync_retry_slot(").expect(
            "retry spawn must be gated on interest_manager.try_reserve_resync_retry_slot() (#4862 P1)",
        );
        assert!(
            reserve < spawn,
            "the slot reservation must gate the spawn (P1): a spawn without a slot \
             would defeat the node-wide retry-task cap"
        );
        assert!(
            helper.contains("let _slot = slot;"),
            "the retry slot guard must be moved into the spawned task so it frees \
             on task completion (#4862 P1)"
        );

        // (1b) The retry is spawned CONCURRENTLY, BEFORE the blocking immediate
        // enqueue (#4862 P2), so its timer runs DURING a backpressured send —
        // otherwise a send that consumed the whole window would leave the task
        // starting past the deadline with zero retries.
        let immediate_send = helper
            .find(".notify_node_event(")
            .expect("helper must perform the immediate (blocking) ResyncRequest enqueue");
        assert!(
            spawn < immediate_send,
            "the retry spawn MUST come BEFORE the blocking .notify_node_event() \
             immediate send (#4862 P2), so the retry timer runs during a \
             backpressured enqueue"
        );

        // The helper passes the reservation deadline into the retry so the burst
        // is anchored to THIS reservation window (review P2-A).
        assert!(
            helper.contains("reservation_deadline"),
            "the helper must thread the reservation deadline from \
             begin_resync_request into the retry (anchor to the window, P2-A)"
        );

        // (1d) #4863: the correlation record MUST be written BEFORE the retry
        // spawn. The retry's conditional gate READS that record to decide whether
        // the first request already landed; a task spawned before the record
        // exists could observe "absent", conclude "landed", and skip the heal.
        let record = helper.find(".record(*key.id(), sender_addr)").expect(
            "helper must record the outstanding request for receive-arm \
             correlation (#4864 round-8)",
        );
        assert!(
            record < spawn,
            "the outstanding-request record ({record}) MUST precede the retry \
             spawn ({spawn}) — the retry's #4863 conditional gate reads it, and a \
             task that could observe a not-yet-written record would skip the heal"
        );

        // (2) The retry body RE-DELIVERS the one already-authorized emit: it must
        // NOT re-consult the per-sender throttle (begin_resync_request), the
        // global emit cap (resync_emit_limiter), re-record the correlation entry
        // (`.record(`), or CONSUME it (`.consume(` — that one-shot authorization
        // belongs to the receive arm; consuming it here would make the genuine
        // ResyncResponse look unsolicited). So the retry creates no new
        // reservation and consumes no extra global token (storm bound #4251 /
        // #4864 cap).
        let retry = fn_body("async fn resend_dropped_broadcast_resync_request(");
        assert!(
            !retry.contains("begin_resync_request")
                && !retry.contains("resync_emit_limiter")
                && !retry.contains(".record(")
                && !retry.contains(".consume("),
            "resend_dropped_broadcast_resync_request must NOT re-consult the throttle or \
             the global emit cap, and must neither re-record NOR consume the \
             outstanding-request entry — its sends belong to the caller's single \
             granted reservation, and the entry's consumption belongs to the \
             ResyncResponse receive arm (storm bound #4251 / #4864 cap)"
        );

        // (2a) #4863: every re-dispatch is GATED on the outstanding-request entry
        // still being present (read-only). A blind retry re-sends a request that
        // already landed, which makes the sender clear its summary and ship FULL
        // STATE again onto a receiver whose queue was just full.
        let landed_gate = retry.find("is_outstanding(").expect(
            "the retry must gate each re-dispatch on \
             outstanding_resync_requests.is_outstanding(...) (#4863)",
        );
        let retry_emit = retry
            .find("try_notify_node_event(")
            .expect("the retry must emit via the non-blocking try_notify_node_event");
        assert!(
            landed_gate < retry_emit,
            "the #4863 landed-gate ({landed_gate}) MUST be checked BEFORE the \
             re-dispatch ({retry_emit}) — checking after would send the redundant \
             request anyway"
        );
        assert!(
            retry.contains("in 1..=QUEUE_FULL_RESYNC_MAX_RETRIES"),
            "the retry loop must be bounded by QUEUE_FULL_RESYNC_MAX_RETRIES"
        );
        assert!(
            retry.contains("try_notify_node_event"),
            "retries must use the NON-blocking try_notify_node_event \
             (bounded-channel rule; blocking would pin the task up to 30s)"
        );
        // (3) Both the delay pacing and the stop condition are driven by the
        // throttle's OWN clock (`interest_manager.now()`), not tokio's or a
        // fresh wall clock, so sims that advance the injected clock are
        // deterministic and the burst can never cross the reservation window
        // (review P2-A/P2-B).
        assert!(
            retry.contains("interest_manager.now()"),
            "the retry must pace + gate on interest_manager.now() (the throttle's \
             injected clock), not tokio's independent clock (P2-B)"
        );
        assert!(
            retry.contains("reservation_deadline"),
            "the retry must stop once interest_manager.now() reaches the \
             reservation deadline (P2-A)"
        );
        // (4) A tokio-clock liveness backstop floors the task at one reservation
        // interval so a DECOUPLED injected clock that freezes before its deadline
        // cannot make the poll spin forever (DST safety). The injected deadline
        // above stays primary; this is purely an additional floor.
        assert!(
            retry.contains("started.elapsed()") && retry.contains("RESYNC_REQUEST_MIN_INTERVAL"),
            "the retry must have a tokio-clock liveness backstop \
             (started.elapsed() >= RESYNC_REQUEST_MIN_INTERVAL) so a frozen \
             injected clock cannot make it spin — while keeping the injected \
             reservation deadline as the primary stop"
        );
    }

    /// Issue #4857 (P2): the whole trailing-retry burst, measured from
    /// task-start on the throttle's clock, comfortably fits inside the single
    /// 30s `RESYNC_REQUEST_MIN_INTERVAL` reservation. This is a belt-and-braces
    /// check: the retry is ALSO hard-stopped at the reservation deadline (see
    /// `queue_full_resync_retry_stops_after_reservation_deadline`), so it can
    /// never spill into the next reservation even if this span check regressed.
    /// Pins the worst-case span against the constants.
    #[test]
    fn resync_retry_span_stays_within_throttle_window() {
        // Worst case = sum_{n=1..=MAX} n * BASE * 1.2 (largest jitter factor).
        let max = QUEUE_FULL_RESYNC_MAX_RETRIES as u64;
        let triangular = max * (max + 1) / 2; // sum of 1..=MAX
        let worst_case = QUEUE_FULL_RESYNC_RETRY_BASE_DELAY.mul_f64(triangular as f64 * 1.2);
        // RESYNC_REQUEST_MIN_INTERVAL is 30s (crate::ring::interest.rs); kept
        // private there, so pin the literal here with a cross-reference.
        assert!(
            worst_case < Duration::from_secs(30),
            "worst-case retry span {worst_case:?} must stay under the 30s \
             RESYNC_REQUEST_MIN_INTERVAL reservation window (interest.rs)"
        );
        // #4863: the whole retry span must ALSO stay inside the correlation
        // entry's TTL. The conditional gate reads `is_outstanding`, which goes
        // false once the entry expires — so a TTL at or below the retry span
        // would silently turn the #4862 heal into a no-op for later attempts
        // (they would read "landed" and skip) with entirely green CI. Nothing
        // else couples these two constants, so pin the relationship here.
        assert!(
            worst_case < crate::ring::resync_rate_limit::OUTSTANDING_RESYNC_TTL,
            "worst-case retry span {worst_case:?} must stay under the outstanding \
             correlation TTL {:?} — otherwise a later attempt reads its own \
             expired entry as 'landed' and silently skips the #4862 heal (#4863)",
            crate::ring::resync_rate_limit::OUTSTANDING_RESYNC_TTL
        );
    }

    /// Issue #4857 (P2): the jittered retry delay must stay within the ±20%
    /// band around `attempt * QUEUE_FULL_RESYNC_RETRY_BASE_DELAY` the
    /// retry/backoff rule mandates — never below 0.8× (spin-loop guard) and
    /// strictly below 1.2× (half-open `random_range`). Sampled across many
    /// seeds so a bad jitter formula can't slip through on one lucky seed.
    #[test]
    fn jittered_resync_retry_delay_stays_within_bounds() {
        for attempt in 1..=QUEUE_FULL_RESYNC_MAX_RETRIES {
            let lo = QUEUE_FULL_RESYNC_RETRY_BASE_DELAY.mul_f64(attempt as f64 * 0.8);
            let hi = QUEUE_FULL_RESYNC_RETRY_BASE_DELAY.mul_f64(attempt as f64 * 1.2);
            for seed in 0..128u64 {
                let _guard = GlobalRng::seed_guard(seed);
                for _ in 0..16 {
                    let d = jittered_resync_retry_delay(attempt);
                    assert!(
                        d >= lo,
                        "delay {d:?} below 0.8× for attempt {attempt} (seed {seed})"
                    );
                    assert!(
                        d < hi,
                        "delay {d:?} at/above 1.2× for attempt {attempt} (seed {seed})"
                    );
                }
            }
        }
    }

    /// Issue #4251 follow-up: the four `run_relay_*` driver wrappers each
    /// log at WARN when the inner driver returns an error. PR #4253 gated
    /// the amplification side effects (auto-fetch, ResyncRequest) on
    /// `is_contract_queue_full()` inside the drivers, but left the WARN at
    /// the wrapper boundary unconditional. On a hot contract (production
    /// `4PjqN55KUCidW8vJvw5fhy5fe5maxXKNrWSyK33QjjVq` saturating its
    /// per-contract queue) the broadcast wrapper alone emitted
    /// ~40 WARNs/sec — 148k lines in a single hour on `nova`. Each wrapper
    /// MUST drop queue-full to DEBUG with `event = "queue_full"` and keep
    /// other errors at WARN. Regressing any of these re-opens the spam.
    #[test]
    fn run_relay_wrappers_gate_queue_full_log_severity() {
        let src = include_str!("op_ctx_task.rs");
        for wrapper in [
            "async fn run_relay_request_update(",
            "async fn run_relay_broadcast_to(",
            "async fn run_relay_request_update_streaming(",
            "async fn run_relay_broadcast_to_streaming(",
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
                body.contains("log_relay_update_driver_error("),
                "{wrapper} must route errors through log_relay_update_driver_error"
            );
        }

        let helper_start = src
            .find("fn log_relay_update_driver_error(")
            .expect("log_relay_update_driver_error not found");
        let after_helper = &src[helper_start + 1..];
        let helper_end = after_helper
            .find("\nfn ")
            .or_else(|| after_helper.find("\n#[cfg(test)]"))
            .unwrap_or(after_helper.len());
        let helper_body = &src[helper_start..helper_start + 1 + helper_end];

        assert!(
            helper_body.contains("is_contract_queue_full()"),
            "log_relay_update_driver_error must gate its WARN log on err.is_contract_queue_full()"
        );
        assert!(
            helper_body.contains("is_scheduler_timeout()"),
            "log_relay_update_driver_error must gate scheduler timeouts to DEBUG"
        );
        assert!(
            helper_body.contains("is_invalid_update_rejection()"),
            "log_relay_update_driver_error must gate invalid-update rejections to INFO"
        );
        assert!(
            helper_body.contains("event = \"queue_full\""),
            "log_relay_update_driver_error must tag the DEBUG branch with event = \"queue_full\""
        );
        assert!(
            helper_body.contains("event = \"scheduler_overloaded\""),
            "log_relay_update_driver_error must tag scheduler timeouts with event = \"scheduler_overloaded\""
        );
        assert!(
            helper_body.contains("event = \"merge_rejected_invalid_update\""),
            "log_relay_update_driver_error must tag invalid-update rejections with event = \"merge_rejected_invalid_update\""
        );
        assert!(
            helper_body.contains("tracing::debug!")
                && helper_body.contains("tracing::info!")
                && helper_body.contains("tracing::warn!"),
            "log_relay_update_driver_error must keep debug!, info!, and warn! branches"
        );
    }

    /// Pin: `BroadcastToStreaming` driver must classify failures via
    /// `log_broadcast_to_streaming_failure` and start auto-fetch or
    /// send a summary back based on the result (mirror of slice A invariant).
    #[test]
    fn broadcast_to_streaming_classifies_failures() {
        let src = include_str!("op_ctx_task.rs");
        let start = src
            .find("async fn apply_streaming_broadcast(")
            .expect("apply_streaming_broadcast not found");
        let after = &src[start + 1..];
        let end = after
            .find("\nasync fn ")
            .or_else(|| after.find("\n#[cfg(test)]"))
            .unwrap_or(after.len());
        let driver_src = &src[start..start + 1 + end];

        assert!(
            driver_src.contains("log_broadcast_to_streaming_failure"),
            "apply_streaming_broadcast must call \
             log_broadcast_to_streaming_failure for failure classification"
        );
        assert!(
            driver_src.contains("try_auto_fetch_contract"),
            "apply_streaming_broadcast must call try_auto_fetch_contract \
             on real (non-benign) failures for self-heal"
        );
        assert!(
            driver_src.contains("send_summary_back_on_rejection_and_check_match("),
            "apply_streaming_broadcast must call \
             send_summary_back_on_rejection_and_check_match on is_invalid_update_rejection"
        );
    }

    /// Pin: `BroadcastToStreaming` driver must spawn the proactive
    /// summary notification on successful state change (mirrors slice
    /// A invariant at `broadcast_to_spawns_proactive_summary`).
    #[test]
    fn broadcast_to_streaming_spawns_proactive_summary() {
        let src = include_str!("op_ctx_task.rs");
        let start = src
            .find("async fn apply_streaming_broadcast(")
            .expect("apply_streaming_broadcast not found");
        let after = &src[start + 1..];
        let end = after
            .find("\nasync fn ")
            .or_else(|| after.find("\n#[cfg(test)]"))
            .unwrap_or(after.len());
        let driver_src = &src[start..start + 1 + end];
        assert!(
            driver_src.contains("send_proactive_summary_notification"),
            "apply_streaming_broadcast must spawn \
             send_proactive_summary_notification on successful state change"
        );
    }

    /// Pin: the streaming RAII guard must remove from
    /// `active_relay_update_txs` and touch the slice-C-specific
    /// counters on drop (not the slice A counters).
    #[test]
    fn streaming_raii_guard_clears_dedup_and_streaming_counters() {
        let src = include_str!("op_ctx_task.rs");
        let drop_start = src
            .find("impl Drop for RelayUpdateStreamingInflightGuard")
            .expect("RelayUpdateStreamingInflightGuard Drop impl not found");
        let drop_body = &src[drop_start..drop_start + 700];
        assert!(
            drop_body.contains("active_relay_update_txs"),
            "streaming guard Drop must remove from active_relay_update_txs"
        );
        assert!(
            drop_body.contains("RELAY_UPDATE_STREAMING_INFLIGHT.fetch_sub"),
            "streaming guard Drop must decrement RELAY_UPDATE_STREAMING_INFLIGHT"
        );
        assert!(
            drop_body.contains("RELAY_UPDATE_STREAMING_COMPLETED_TOTAL.fetch_add"),
            "streaming guard Drop must increment \
             RELAY_UPDATE_STREAMING_COMPLETED_TOTAL"
        );
    }

    /// Pin: `log_broadcast_to_streaming_failure` must stay
    /// `pub(crate)` so the streaming driver can reuse the shared
    /// classifier. Re-privatising it would silently break the
    /// driver's failure branch.
    #[test]
    fn log_broadcast_to_streaming_failure_is_pub_crate() {
        let src = include_str!("../update.rs");
        assert!(
            src.contains("pub(crate) fn log_broadcast_to_streaming_failure("),
            "log_broadcast_to_streaming_failure must remain pub(crate) — \
             reused by apply_streaming_broadcast"
        );
    }

    /// Pin: the deprecated `UpdateMsg::Broadcasting` variant has been
    /// removed. Re-introducing it would shift bincode discriminant
    /// tags and silently break wire compatibility with peers gated by
    /// the bumped `min-compatible-version`. If a future change needs
    /// a new variant, append it at the end of the enum to preserve
    /// existing tags.
    #[test]
    fn deprecated_broadcasting_variant_must_not_return() {
        let src = include_str!("../update.rs");
        assert!(
            !src.contains("Broadcasting {"),
            "UpdateMsg::Broadcasting must remain deleted; appending new variants \
             at the end of UpdateMsg preserves bincode discriminant tags."
        );
    }

    /// Issue #4010: `deliver_outcome` must record the UPDATE outcome to
    /// the dashboard `op_stats.updates` counter (the driver bypass
    /// at `handle_pure_network_message_v1` skips the legacy
    /// `report_result` recording path) and gate the call on
    /// `!client_tx.is_sub_operation()` for parity with SUBSCRIBE.
    /// Walks brace depth so the test does not depend on any nearby
    /// section comments staying named the same.
    #[test]
    fn deliver_outcome_records_update_op_result() {
        const SOURCE: &str = include_str!("op_ctx_task.rs");
        let prod = production_source(SOURCE);
        let body = extract_fn_body(prod, "fn deliver_outcome(");

        assert!(
            body.contains("record_op_result"),
            "deliver_outcome must call record_op_result so the dashboard \
             UPDATE counter advances on driver terminal replies. \
             Issue #4010."
        );
        assert!(
            body.contains("OpType::Update"),
            "record_op_result inside deliver_outcome must be passed \
             OpType::Update (not Get/Put/Subscribe)."
        );
        assert!(
            body.contains("!client_tx.is_sub_operation()"),
            "deliver_outcome must gate record_op_result on \
             `!client_tx.is_sub_operation()` (note the leading `!`) for \
             parity with SUBSCRIBE; defensive against a future change \
             that routes a sub-op tx through run_client_update and \
             silently inflates the user-facing dashboard counter. \
             Issue #4010."
        );
    }

    /// Pure-function unit test: `classify_update_outcome_for_op_stats`
    /// covers every `DriverOutcome` variant. Pins the success/failure
    /// mapping against accidental `success: !success` flips. Issue #4010.
    #[test]
    fn classify_update_outcome_covers_all_variants() {
        use freenet_stdlib::client_api::{ContractResponse, ErrorKind, HostResponse};
        use freenet_stdlib::prelude::{CodeHash, ContractInstanceId, ContractKey, StateSummary};

        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([7u8; 32]),
            CodeHash::new([8u8; 32]),
        );
        let publish_ok = DriverOutcome::Publish(Ok(HostResponse::ContractResponse(
            ContractResponse::UpdateResponse {
                key,
                summary: StateSummary::from(Vec::<u8>::new()),
            },
        )));
        let publish_err = DriverOutcome::Publish(Err(ErrorKind::OperationError {
            cause: "synthetic".into(),
        }
        .into()));
        let infra = DriverOutcome::InfrastructureError(OpError::UnexpectedOpState);

        assert!(classify_update_outcome_for_op_stats(&publish_ok));
        assert!(!classify_update_outcome_for_op_stats(&publish_err));
        assert!(!classify_update_outcome_for_op_stats(&infra));
    }

    /// Regression for #4066: when the originator is non-hosting and
    /// `super::update_contract` fails because the local executor lacks
    /// contract code/params (the "missing contract parameters" error
    /// from `runtime.rs:920-953`), the client-initiated remote-target
    /// branch must self-heal by triggering `try_auto_fetch_contract`
    /// against the chosen forward target and synthesise a retriable
    /// `OperationError` instead of returning a raw `OpError` to the
    /// driver loop. Without this, every UPDATE from a non-hosting
    /// originator returns a hard failure to the client and never
    /// primes the local store, so subsequent retries also fail.
    ///
    /// The discriminator is the NARROW
    /// `is_missing_contract_parameters` predicate, NOT the broader
    /// `!is_contract_exec_rejection` (skeptical-review callout on
    /// PR #4072). The broad form negates errors like `Deser`,
    /// `InvalidState`, `InvalidDelta`, `Other`, `DoublePut`,
    /// `InvalidArrayLength`, and storage errors — auto-fetching on
    /// any of those is wasted work and an amplification vector
    /// (every malformed delta would trigger a wire-level GET).
    #[test]
    fn drive_client_update_remote_target_auto_fetches_on_missing_params() {
        const SOURCE: &str = include_str!("op_ctx_task.rs");
        let prod = production_source(SOURCE);
        let body = extract_fn_body(prod, "async fn drive_client_update(");

        // Locate the remote-target arm. The `Some(target) =>` arm of the
        // match on the proximity/ring-routed target peer is the only
        // place `update_contract` is called for forwarding.
        let arm = body
            .find("Some(target) =>")
            .expect("drive_client_update must have a Some(target) remote-target arm");
        let arm_body = &body[arm..];

        assert!(
            arm_body.contains("is_missing_contract_parameters"),
            "remote-target arm must distinguish missing-code/params errors \
             via the NARROW `is_missing_contract_parameters` predicate, \
             NOT `!is_contract_exec_rejection` — see #4066. Auto-fetching \
             on the broader negation triggers unnecessary GETs for \
             malformed-input and storage failures."
        );
        assert!(
            !arm_body.contains("!err.is_contract_exec_rejection()"),
            "remote-target arm must NOT use the broad \
             `!is_contract_exec_rejection` discriminator — see the \
             skeptical-review callout on PR #4072 #4. Use the narrow \
             `is_missing_contract_parameters` predicate instead."
        );
        assert!(
            arm_body.contains("try_auto_fetch_contract"),
            "remote-target arm must call `op_manager.try_auto_fetch_contract` \
             when the local apply fails with the missing-params error so the \
             contract code/params get pulled from the chosen target peer. \
             See #4066."
        );
    }

    /// #5809: the remote-target arm must WAIT for the originator auto-fetch
    /// and re-apply the client's update, not answer "retry" while the fetch
    /// runs in the background. Clients that do not retry lost the update
    /// (7% of client UPDATEs on a nova gateway). The behaviour is covered end
    /// to end by `test_client_update_from_node_without_the_contract_is_applied`
    /// (simulation) and the helper by `reapply_after_originator_fetch_*`; this
    /// pins that the driver routes through the helper and re-applies with the
    /// same apply closure it used the first time.
    #[test]
    fn drive_client_update_remote_target_reapplies_after_awaited_fetch() {
        const SOURCE: &str = include_str!("op_ctx_task.rs");
        let prod = production_source(SOURCE);
        let body = extract_fn_body(prod, "async fn drive_client_update(");
        let arm = body
            .find("Some(target) =>")
            .expect("drive_client_update must have a Some(target) remote-target arm");
        let arm_body = &body[arm..];

        let fetch = arm_body
            .find("op_manager.try_auto_fetch_contract_for_originator(&key, target_addr)")
            .expect("the remote-target arm must start the awaitable originator fetch");
        let wait = arm_body
            .find("reapply_after_originator_fetch(")
            .expect("the remote-target arm must await the fetch through the helper");
        assert!(
            fetch < wait,
            "the fetch must be started before it is awaited"
        );
        let call = &arm_body[wait..];
        let call = &call[..call.find(".await").expect("the helper call is awaited")];
        assert!(
            call.contains("fetch,") && call.contains("apply_locally"),
            "the helper must get the started fetch and the same apply closure \
             the first attempt used: {call}"
        );
        let answer = arm_body
            .find("match originator_fetch_answer(fetched)")
            .expect("the outcome must be mapped by originator_fetch_answer");
        let ok_arm = &arm_body[answer..];
        let ok_arm = &ok_arm[..ok_arm
            .find("Err(cause) =>")
            .expect("the answer has an Err(cause) arm")];
        // What finish_originator_fetch does with the result is tested on a
        // real OpManager (`finish_originator_fetch_shortens_only_after_an_applied_update`);
        // this pins that the driver hands it the claim and the re-apply outcome.
        let shorten = ok_arm
            .find("op_manager.finish_originator_fetch(")
            .expect("the driver must settle the cooldown through finish_originator_fetch");
        let args = &ok_arm[shorten..];
        let args = &args[..args.find(");").expect("the call is closed")];
        assert!(
            args.contains("&key")
                && args.contains("claimed_at_ms")
                && args.contains("reapplied.is_ok()"),
            "finish_originator_fetch must get the key, the claim stamp and whether \
             the re-apply succeeded: {args}"
        );
        assert!(
            !args.contains("!reapplied"),
            "only a successful re-apply may shorten the cooldown: {args}"
        );
        let after_call = &ok_arm[shorten + args.len() + 2..];
        assert!(
            after_call.trim_start().starts_with("reapplied\n"),
            "a re-applied result must flow into the normal forward path: {after_call}"
        );
        assert!(
            !arm_body.contains("op_manager.try_auto_fetch_contract("),
            "the remote-target arm must not fall back to the fire-and-forget \
             fetch: it would answer the client before the fetch lands"
        );
    }

    fn found_outcome() -> crate::operations::get::op_ctx_task::SubOpGetOutcome {
        crate::operations::get::op_ctx_task::SubOpGetOutcome::Found(
            crate::operations::get::GetResult {
                state: WrappedState::new(vec![1, 2, 3]),
                contract: None,
            },
        )
    }

    /// #5809: a `Found` fetch re-applies exactly once and returns that
    /// apply's result.
    #[tokio::test]
    async fn reapply_after_originator_fetch_reapplies_once_when_found() {
        let (tx, rx) = tokio::sync::oneshot::channel();
        tx.send(found_outcome()).unwrap();
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let outcome = reapply_after_originator_fetch(Some(rx), Duration::from_secs(1), || async {
            calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            "applied"
        })
        .await;
        assert!(
            matches!(outcome, OriginatorFetch::Reapplied("applied")),
            "{outcome:?}"
        );
        assert_eq!(calls.load(std::sync::atomic::Ordering::Relaxed), 1);
    }

    /// #5809: without a stored contract nothing is re-applied: no fetch
    /// started, a `NotFound` or infra outcome, or a fetch task that went
    /// away without answering.
    #[tokio::test]
    async fn reapply_after_originator_fetch_does_not_reapply_without_the_contract() {
        use crate::operations::get::op_ctx_task::SubOpGetOutcome;

        let reapply = || async { panic!("must not re-apply without a stored contract") };

        let none: OriginatorFetch<()> =
            reapply_after_originator_fetch(None, Duration::from_secs(1), reapply).await;
        assert!(matches!(none, OriginatorFetch::NotStarted), "{none:?}");

        let (tx, rx) = tokio::sync::oneshot::channel();
        tx.send(SubOpGetOutcome::NotFound("no holder".into()))
            .unwrap();
        let not_found: OriginatorFetch<()> =
            reapply_after_originator_fetch(Some(rx), Duration::from_secs(1), reapply).await;
        assert!(
            matches!(&not_found, OriginatorFetch::NotFetched(cause) if cause == "no holder"),
            "{not_found:?}"
        );

        let (tx, rx) = tokio::sync::oneshot::channel();
        tx.send(SubOpGetOutcome::Infra(OpError::UnexpectedOpState))
            .unwrap();
        let infra: OriginatorFetch<()> =
            reapply_after_originator_fetch(Some(rx), Duration::from_secs(1), reapply).await;
        assert!(matches!(infra, OriginatorFetch::NotFetched(_)), "{infra:?}");

        let (tx, rx) = tokio::sync::oneshot::channel::<SubOpGetOutcome>();
        drop(tx);
        let dropped: OriginatorFetch<()> =
            reapply_after_originator_fetch(Some(rx), Duration::from_secs(1), reapply).await;
        assert!(
            matches!(dropped, OriginatorFetch::NotFetched(_)),
            "{dropped:?}"
        );
    }

    /// #5809: the client is not held past the wait. A fetch that answers
    /// only after it does not re-apply, and the wait ends at the bound, not
    /// later.
    #[tokio::test(start_paused = true)]
    async fn reapply_after_originator_fetch_stops_waiting_at_the_bound() {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let late = tokio::spawn(async move {
            tokio::time::sleep(ORIGINATOR_AUTO_FETCH_WAIT + Duration::from_secs(1)).await;
            tx.send(found_outcome())
                .expect_err("the waiter gave up at the bound, so the send finds no receiver");
        });
        let started = tokio::time::Instant::now();
        let outcome: OriginatorFetch<()> =
            reapply_after_originator_fetch(Some(rx), ORIGINATOR_AUTO_FETCH_WAIT, || async {
                panic!("must not re-apply after the wait expired")
            })
            .await;
        assert!(matches!(outcome, OriginatorFetch::TimedOut), "{outcome:?}");
        assert_eq!(started.elapsed(), ORIGINATOR_AUTO_FETCH_WAIT);
        late.await.unwrap();
    }

    /// #5809: only a re-apply continues to the forward path; every other
    /// outcome is an error that names its own cause, so the client and the
    /// log can tell a held cooldown from a slow or failed fetch.
    #[test]
    fn originator_fetch_answer_maps_every_outcome() {
        assert_eq!(
            originator_fetch_answer(OriginatorFetch::Reapplied(7)),
            Ok(7)
        );
        let not_started = originator_fetch_answer::<()>(OriginatorFetch::NotStarted)
            .expect_err("no fetch means no apply");
        assert!(
            not_started.contains("no fetch was started"),
            "{not_started}"
        );
        let timed_out = originator_fetch_answer::<()>(OriginatorFetch::TimedOut)
            .expect_err("a timed-out fetch means no apply");
        assert!(
            timed_out.contains(&format!("{} s", ORIGINATOR_AUTO_FETCH_WAIT.as_secs())),
            "{timed_out}"
        );
        let failed = originator_fetch_answer::<()>(OriginatorFetch::NotFetched("no holder".into()))
            .expect_err("a failed fetch means no apply");
        assert!(failed.contains("no holder"), "{failed}");
        assert!(
            ORIGINATOR_AUTO_FETCH_WAIT < Duration::from_secs(30),
            "the wait must stay below the default 30 s shutdown drain"
        );
    }

    /// The local-only branch (`None =>`, no remote target) must
    /// surface `is_hosting_contract` / `state_store` divergence
    /// explicitly instead of letting it bubble as an opaque
    /// `OpError`. There is no remote peer to auto-fetch from, so the
    /// only correct behavior is a structured error so operators can
    /// correlate the inconsistency. Skeptical-review callout on
    /// PR #4072 #1.
    #[test]
    fn drive_client_update_local_branch_surfaces_ring_state_store_divergence() {
        const SOURCE: &str = include_str!("op_ctx_task.rs");
        let prod = production_source(SOURCE);
        let body = extract_fn_body(prod, "async fn drive_client_update(");

        // Locate the local-only branch (no remote target).
        let arm = body
            .find("None =>")
            .expect("drive_client_update must have a None local-only arm");
        // Bound at the next match arm.
        let arm_body = &body[arm..];
        let arm_end = arm_body[1..]
            .find("Some(target) =>")
            .map(|p| p + 1)
            .unwrap_or(arm_body.len());
        let arm_slice = &arm_body[..arm_end];

        assert!(
            arm_slice.contains("is_missing_contract_parameters"),
            "local-only arm must explicitly handle the \
             `is_missing_contract_parameters` failure — see #4066. \
             Without this, an `is_hosting_contract`/`state_store` \
             divergence surfaces as an opaque OpError rather than a \
             structured error operators can act on."
        );
        assert!(
            arm_slice.contains("ring_state_store_inconsistency"),
            "local-only arm must log the divergence with phase = \
             \"ring_state_store_inconsistency\" so the inconsistency \
             is searchable in operator dashboards (#4066)"
        );
    }

    /// Truncate the source at the `#[cfg(test)]` marker so the pin
    /// tests don't see test-module code or comments (avoids false
    /// positives where a test asserts a substring that also appears in
    /// a sibling test).
    fn production_source(full: &str) -> &str {
        let cutoff = full
            .find("#[cfg(test)]")
            .expect("file must have a #[cfg(test)] section");
        &full[..cutoff]
    }

    /// Walk brace depth from the opening `{` of the named fn to the
    /// matching `}`. Returns the body slice. Robust to nearby section
    /// comments being renamed.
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

    /// ANT-2026-K0YQ8CG4: every relay UPDATE driver takes a relay driver
    /// permit after its dedup gate and holds it in its guard; a refused
    /// broadcast of a held contract is repaired, a refused request is not.
    ///
    /// FALSIFY: drop the `admit_relay_update` call from any start function,
    /// pass `false` for a broadcast, or drop the repair.
    #[test]
    fn relay_update_drivers_take_a_driver_permit() {
        let src = production_source(include_str!("op_ctx_task.rs"));
        for (sig, broadcast) in [
            ("pub(crate) async fn start_relay_request_update(", "false"),
            ("pub(crate) async fn start_relay_broadcast_to(", "true"),
            (
                "pub(crate) async fn start_relay_request_update_streaming(",
                "false",
            ),
            (
                "pub(crate) async fn start_relay_broadcast_to_streaming(",
                "true",
            ),
        ] {
            let body = extract_fn_body(src, sig);
            let dedup = body
                .find("active_relay_update_txs.insert(incoming_tx)")
                .unwrap_or_else(|| panic!("{sig} has a dedup gate"));
            let admit = body
                .find("admit_relay_update(")
                .unwrap_or_else(|| panic!("{sig} must take a relay driver permit"));
            assert!(dedup < admit, "{sig}: a duplicate must take no slot");
            assert!(
                body[admit..].starts_with(&format!(
                    "admit_relay_update(&op_manager, incoming_tx, &key, sender_addr, {broadcast})"
                )),
                "{sig}: broadcast = {broadcast}"
            );
            assert!(
                body.contains("_driver_permit: driver_permit,"),
                "{sig}: the guard holds the permit"
            );
        }
        let admit = extract_fn_body(src, "async fn admit_relay_update(");
        assert!(admit.contains("active_relay_update_txs.remove(&incoming_tx)"));
        let repair = admit
            .find("send_dropped_broadcast_resync_request(")
            .expect("a refused broadcast is repaired");
        let gate = admit
            .find("if broadcast && op_manager.ring.should_summarize_or_broadcast(key)")
            .expect("only a broadcast of a held contract");
        assert!(gate < repair);
    }

    /// Issue #4828: `record_update_received` must be recorded by BOTH
    /// broadcast-apply paths, not just the streaming one. Before #4828 the
    /// sole call site in the crate sat in the streaming path, but
    /// `broadcast_queue.rs` only picks the streaming variant above
    /// `streaming_threshold` (default 64 KB), so ordinary small deltas —
    /// the normal River case — were invisible. `cards.rs` renders
    /// `updates_received` as the ONLY UPDATE number for subscriber nodes,
    /// so an actively-receiving subscriber displayed 0.
    ///
    /// Both paths must record AFTER their `if !changed` early-return, so
    /// the counter tracks updates that actually mutated local state rather
    /// than no-op re-broadcasts. The streaming path applies via the
    /// extracted `apply_streaming_broadcast` helper (#4857), so its record
    /// lives there and the streaming driver must delegate to it — pinned
    /// below so the delegation cannot silently break the streaming record.
    #[test]
    fn both_broadcast_drivers_record_update_received() {
        let full = include_str!("op_ctx_task.rs");
        let src = production_source(full);
        // Each broadcast path maps to the function that owns its `!changed`
        // guard and its record call: the non-streaming driver records
        // inline, the streaming driver records via `apply_streaming_broadcast`.
        for sig in [
            "async fn drive_relay_broadcast_to(",
            "async fn apply_streaming_broadcast(",
        ] {
            let body = extract_fn_body(src, sig);
            // Exactly once: a second call double-counts every changed
            // broadcast on this path; zero calls rots the counter.
            let record_calls = body.matches("record_update_received()").count();
            assert_eq!(
                record_calls, 1,
                "{sig} must call record_update_received() EXACTLY once — \
                 `updates_received` is the only UPDATE number the dashboard \
                 shows for subscriber nodes, and broadcast_queue.rs picks the \
                 NON-streaming variant for every payload under \
                 streaming_threshold (64 KB), i.e. the normal small-delta \
                 case. Found {record_calls}. Issue #4828."
            );
            // Must sit AFTER the entire `if !changed { ... }` guard block —
            // not merely after some `return` inside it, which a nested
            // early-return could fake. Brace-match the guard block and
            // require the record after its closing `}`, so no in-block path
            // can record a no-op re-broadcast as a received update.
            let changed_guard = body
                .find("if !changed {")
                .unwrap_or_else(|| panic!("{sig} must keep its `if !changed` early-return"));
            let guard_open = changed_guard
                + body[changed_guard..]
                    .find('{')
                    .expect("the `!changed` guard must have an opening brace");
            let guard_end = {
                let bytes = body.as_bytes();
                let mut depth = 0i32;
                let mut end = None;
                for (i, &b) in bytes.iter().enumerate().skip(guard_open) {
                    match b {
                        b'{' => depth += 1,
                        b'}' => {
                            depth -= 1;
                            if depth == 0 {
                                end = Some(i);
                                break;
                            }
                        }
                        _ => {}
                    }
                }
                end.expect("the `!changed` guard block must have a matching closing brace")
            };
            let record_pos = body
                .find("record_update_received()")
                .expect("checked above");
            assert!(
                record_pos > guard_end,
                "{sig} must call record_update_received() AFTER the entire \
                 `if !changed` guard block (past its closing brace), so no \
                 in-block early-return path can record on a no-op broadcast. \
                 Issue #4828."
            );
        }
        // The streaming driver records via the extracted helper (#4857), so
        // it must delegate to apply_streaming_broadcast EXACTLY once and must
        // NOT record directly — zero delegations means the streaming path
        // never records (counter rots for large payloads); a direct call or a
        // second delegation would double-count.
        let streaming_driver = extract_fn_body(src, "async fn drive_relay_broadcast_to_streaming(");
        let delegations = streaming_driver
            .matches("apply_streaming_broadcast(")
            .count();
        assert_eq!(
            delegations, 1,
            "drive_relay_broadcast_to_streaming must delegate to \
             apply_streaming_broadcast EXACTLY once (found {delegations}); \
             that helper owns the streaming record_update_received() call \
             (#4857). Zero means the streaming path never records; two would \
             double-count. Issue #4828."
        );
        assert!(
            !streaming_driver.contains("record_update_received()"),
            "drive_relay_broadcast_to_streaming must NOT call \
             record_update_received() directly — the record lives in \
             apply_streaming_broadcast (#4857). A direct call here would \
             double-count the streaming path. Issue #4828."
        );
    }

    /// Applied-payload record (`crate::ring::applied_payloads`): both
    /// broadcast receive paths check it at statement position, AFTER the 60s
    /// dedup cache (which keeps the in-flight protection this record cannot
    /// give, since it learns of a payload only after its merge commits) and
    /// BEFORE the WASM merge, and classify the skip for telemetry before the
    /// early return. Insertion is the executor's job, never the driver's: a
    /// driver that recorded a payload could record one whose merge was later
    /// refused or suppressed.
    #[test]
    fn broadcast_paths_check_applied_payloads_between_dedup_and_merge() {
        let full = include_str!("op_ctx_task.rs");
        let src = production_source(full);
        let at_statement = |body: &str, needle: &str| -> usize {
            body.match_indices(needle)
                .find(|(i, _)| {
                    let line_start = body[..*i].rfind('\n').map_or(0, |n| n + 1);
                    body[line_start..*i].trim().is_empty()
                })
                .map(|(i, _)| i)
                .unwrap_or_else(|| panic!("`{needle}` is not at statement position"))
        };
        for sig in [
            "async fn drive_relay_broadcast_to(",
            "async fn apply_streaming_broadcast(",
        ] {
            let body = extract_fn_body(src, sig);
            let dedup = at_statement(
                body,
                "if op_manager.broadcast_dedup_cache.check_and_insert(",
            );
            let check = at_statement(body, "if op_manager.ring.applied_payloads.contains(");
            let merge = body
                .find("super::update_contract(")
                .unwrap_or_else(|| panic!("{sig} must merge via update_contract"));
            assert!(
                dedup < check && check < merge,
                "{sig}: order must be dedup cache ({dedup}) < applied-payload \
                 check ({check}) < merge ({merge})"
            );
            let mark = at_statement(body, "receiver_terminal.mark_already_applied();");
            assert!(
                check < mark && mark < merge,
                "{sig} must classify the already-applied skip inside the check"
            );
            assert!(
                body[mark..merge].contains("return Ok(());"),
                "{sig} must return after an already-applied skip, before the merge"
            );
            assert!(
                !body.contains("applied_payloads.record_absorbed("),
                "{sig} must not record payloads; only the executor knows the \
                 merge committed"
            );
        }
    }

    /// #5090: every received payload is terminally classified by an RAII guard,
    /// and successful no-ops are marked before returning.
    #[test]
    fn both_broadcast_apply_paths_record_receiver_outcome_before_noop_return() {
        let full = include_str!("op_ctx_task.rs");
        let src = production_source(full);
        for sig in [
            "async fn drive_relay_broadcast_to(",
            "async fn apply_streaming_broadcast(",
        ] {
            let body = extract_fn_body(src, sig);
            assert_eq!(
                body.matches("receiver_terminal_guard(").count(),
                1,
                "{sig} must create exactly one terminal receiver guard"
            );
            let record = body
                .find("receiver_terminal.mark_applied(changed, updated_value.len())")
                .unwrap_or_else(|| panic!("{sig} must classify successful apply outcome"));
            let no_op_return = body
                .find("if !changed {")
                .unwrap_or_else(|| panic!("{sig} must retain its no-op early return"));
            assert!(
                record < no_op_return,
                "{sig} must count a successfully executed no-op before returning"
            );
            for marker in [
                "receiver_terminal.mark_dedup();",
                "receiver_terminal.mark_backoff();",
            ] {
                let marker_offset = body.find(marker).unwrap_or_else(|| {
                    panic!("{sig} must classify {marker} before its early return")
                });
                let return_offset =
                    body[marker_offset..]
                        .find("return Ok(());")
                        .unwrap_or_else(|| {
                            panic!("{sig} must retain the early return following {marker}")
                        });
                assert!(
                    return_offset > 0,
                    "{sig} must classify {marker} before its early return"
                );
            }
        }
    }

    /// Pin (telemetry accuracy / scope): `relayed_updates_total` counts
    /// relayed UPDATE *requests* only. Both request entries record
    /// `record_relayed_update`; the broadcast fan-out entries must NOT (they
    /// are update-mesh fan-out, not a relayed request — counting them would
    /// conflate relay volume with fan-out volume).
    #[test]
    fn relayed_update_counter_scope_requests_only() {
        let full = include_str!("op_ctx_task.rs");
        let src = production_source(full);
        for sig in [
            "pub(crate) async fn start_relay_request_update(",
            "pub(crate) async fn start_relay_request_update_streaming(",
        ] {
            assert!(
                extract_fn_body(src, sig).contains("record_relayed_update()"),
                "{sig} must record the relayed UPDATE request counter"
            );
        }
        for sig in [
            "pub(crate) async fn start_relay_broadcast_to(",
            "pub(crate) async fn start_relay_broadcast_to_streaming(",
        ] {
            assert!(
                !extract_fn_body(src, sig).contains("record_relayed_update()"),
                "{sig} must NOT record relayed_updates_total (fan-out, not a \
                 relayed request)"
            );
        }
    }

    // ── Empty `sender_summary_bytes` must not poison the peer-summary cache ──
    //
    // Regression coverage for the poisoning already documented on
    // `PayloadArm::FullNoOurSummary`: every producer builds the wire field as
    // `our_summary…unwrap_or_default()`, so a sender that could not summarize
    // itself ships empty bytes, and the receiver used to cache `Some(empty)`
    // as that peer's summary.

    /// Register a connected peer and return `(addr, PeerKey)`.
    fn connect_test_peer(
        op_manager: &OpManager,
        port: u16,
        loc: f64,
    ) -> (SocketAddr, crate::ring::PeerKey) {
        let keypair = crate::transport::TransportKeypair::new();
        let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
        op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::new(loc),
            addr,
            keypair.public().clone(),
            false,
        );
        (addr, crate::ring::PeerKey::from(keypair.public().clone()))
    }

    /// Deliver one delta from `sender` that names `summary` by digest.
    async fn deliver_digest_delta(
        op_manager: &OpManager,
        key: ContractKey,
        delta: &[u8],
        summary: &[u8],
        sender: SocketAddr,
    ) {
        drive_relay_broadcast_to(
            op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            DeltaOrFullState::Delta(delta.to_vec()),
            crate::operations::update::SenderSummary::digest_of(summary.to_vec()),
            sender,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            false,
        )
        .await
        .expect("delta applies");
    }

    /// Peers asked for their summary of `key` since the last call.
    fn drain_summary_requests(
        rx: &mut crate::node::EventLoopNotificationsReceiver,
        key: ContractKey,
    ) -> Vec<SocketAddr> {
        let wanted = crate::ring::interest::contract_hash(&key);
        let mut asked = Vec::new();
        while let Ok(ev) = rx.notifications_receiver.try_recv() {
            if let Either::Right(NodeEvent::SendInterestMessage {
                target,
                message: InterestMessage::SummaryRequest { hashes },
            }) = ev
            {
                assert_eq!(hashes, vec![wanted]);
                asked.push(target);
            }
        }
        asked
    }

    /// A digest equal to that of our summary after the merge is as good as the
    /// summary itself: it becomes the sender's cached summary.
    #[tokio::test]
    async fn a_matching_digest_caches_our_summary_as_the_senders() {
        use crate::operations::update::propagation_stats::PropagationEvent as Ev;
        for (id, outcome) in [
            ("digest-match-changed", DeltaOutcome::Success),
            ("digest-match-unchanged", DeltaOutcome::SuccessNoChange),
        ] {
            let ours = vec![7u8; 2_000];
            let (op_manager, mut rx, _queries, _guard) =
                build_broadcast_test_node_with_summary(id, outcome, ours.clone(), None, |_| {})
                    .await;
            let key = crate::operations::test_utils::make_contract_key(41);
            host_for_test(&op_manager, key);
            let (sender, sender_key) = connect_test_peer(&op_manager, 12441, 0.3);

            deliver_digest_delta(&op_manager, key, &[1, 2], &ours, sender).await;

            assert_eq!(
                op_manager
                    .interest_manager
                    .get_peer_summary(&key, &sender_key),
                Some(StateSummary::from(ours)),
                "{id}"
            );
            assert!(drain_summary_requests(&mut rx, key).is_empty(), "{id}");
            let mix = &op_manager.payload_mix;
            assert_eq!(mix.propagation_event_for_test(Ev::RxDigestMatch), 1, "{id}");
            assert_eq!(mix.propagation_event_for_test(Ev::RxDigestMismatch), 0);
        }
    }

    /// A digest that is not ours must leave the sender's cached summary alone,
    /// or the next send to it is a full state. The sender is asked once.
    #[tokio::test]
    async fn a_differing_digest_keeps_the_cached_summary_and_asks_once() {
        use crate::operations::update::propagation_stats::PropagationEvent as Ev;
        let (op_manager, mut rx, _queries, _guard) = build_broadcast_test_node_with_summary(
            "digest-mismatch",
            DeltaOutcome::Success,
            vec![7u8; 2_000],
            None,
            |_| {},
        )
        .await;
        let key = crate::operations::test_utils::make_contract_key(42);
        host_for_test(&op_manager, key);
        let (sender, sender_key) = connect_test_peer(&op_manager, 12442, 0.3);
        let earlier = StateSummary::from(vec![5u8; 1_990]);
        op_manager.interest_manager.upsert_peer_summary_from(
            &key,
            &sender_key,
            earlier.clone(),
            crate::ring::interest::SummaryPopulationSource::Delivery,
        );

        deliver_digest_delta(&op_manager, key, &[1], &[9u8; 2_000], sender).await;
        assert_eq!(
            op_manager
                .interest_manager
                .get_peer_summary(&key, &sender_key),
            Some(earlier.clone())
        );
        assert_eq!(drain_summary_requests(&mut rx, key), vec![sender]);

        deliver_digest_delta(&op_manager, key, &[2], &[8u8; 2_000], sender).await;
        assert_eq!(
            op_manager
                .interest_manager
                .get_peer_summary(&key, &sender_key),
            Some(earlier)
        );
        assert!(drain_summary_requests(&mut rx, key).is_empty(), "throttled");
        let mix = &op_manager.payload_mix;
        assert_eq!(mix.propagation_event_for_test(Ev::RxDigestMismatch), 2);
        assert_eq!(mix.propagation_event_for_test(Ev::RxDigestAsked), 1);
        assert_eq!(mix.propagation_event_for_test(Ev::RxDigestMatch), 0);
    }

    /// A second copy of a payload is not merged, but still shows that its
    /// sender holds our state, which saves a send back to it. A second copy
    /// whose digest differs proves nothing and asks for nothing.
    #[tokio::test]
    async fn a_duplicate_with_a_matching_digest_caches_the_senders_summary() {
        let ours = vec![7u8; 2_000];
        let (op_manager, mut rx, queries, _guard) = build_broadcast_test_node_with_summary(
            "digest-duplicate",
            DeltaOutcome::Success,
            ours.clone(),
            None,
            |_| {},
        )
        .await;
        let key = crate::operations::test_utils::make_contract_key(43);
        host_for_test(&op_manager, key);
        let (first, _) = connect_test_peer(&op_manager, 12443, 0.3);
        let (second, second_key) = connect_test_peer(&op_manager, 12444, 0.4);
        let (third, third_key) = connect_test_peer(&op_manager, 12445, 0.5);

        deliver_digest_delta(&op_manager, key, &[1], &ours, first).await;
        deliver_digest_delta(&op_manager, key, &[1], &ours, second).await;
        deliver_digest_delta(&op_manager, key, &[1], &[9u8; 2_000], third).await;

        assert_eq!(queries.load(std::sync::atomic::Ordering::Relaxed), 1);
        let cached = |peer| op_manager.interest_manager.get_peer_summary(&key, peer);
        assert_eq!(cached(&second_key), Some(StateSummary::from(ours)));
        assert_eq!(cached(&third_key), None);
        assert!(drain_summary_requests(&mut rx, key).is_empty());
    }

    #[tokio::test]
    async fn broadcast_with_empty_sender_summary_does_not_cache_an_empty_summary() {
        let (op_manager, _rx, _h) =
            build_queue_full_test_node_with_clock("empty-summary-no-cache", None).await;
        let key = crate::operations::test_utils::make_contract_key(7);
        let (addr, peer_key) = connect_test_peer(&op_manager, 12401, 0.3);

        let cached = seed_sender_summary_from_broadcast(&op_manager, &key, &[], addr);

        assert!(!cached, "an empty wire summary must not be cached");
        assert_eq!(
            op_manager
                .interest_manager
                .get_peer_summary(&key, &peer_key),
            None,
            "caching Some(empty) is the #4965-review poisoning: the entry then \
             reports no SummaryMissingReason and looks healthy while being wrong"
        );
    }

    #[tokio::test]
    async fn broadcast_with_real_sender_summary_is_cached() {
        let (op_manager, _rx, _h) =
            build_queue_full_test_node_with_clock("empty-summary-real-cached", None).await;
        let key = crate::operations::test_utils::make_contract_key(8);
        let (addr, peer_key) = connect_test_peer(&op_manager, 12402, 0.4);

        let cached = seed_sender_summary_from_broadcast(&op_manager, &key, &[1, 2, 3], addr);

        assert!(cached, "a real summary must still be cached (#4952)");
        assert_eq!(
            op_manager
                .interest_manager
                .get_peer_summary(&key, &peer_key),
            Some(StateSummary::from(vec![1u8, 2, 3])),
            "the #4952 seeding behaviour must survive the empty-bytes guard"
        );
    }

    #[tokio::test]
    async fn empty_sender_summary_preserves_a_previously_cached_summary() {
        // The load-bearing case for "skip, don't clear": a peer that already
        // has a good cached summary must not lose it because ONE broadcast
        // arrived from a sender that transiently could not summarize itself.
        let (op_manager, _rx, _h) =
            build_queue_full_test_node_with_clock("empty-summary-preserves", None).await;
        let key = crate::operations::test_utils::make_contract_key(9);
        let (addr, peer_key) = connect_test_peer(&op_manager, 12403, 0.5);

        assert!(seed_sender_summary_from_broadcast(
            &op_manager,
            &key,
            &[9, 9],
            addr
        ));

        let cached = seed_sender_summary_from_broadcast(&op_manager, &key, &[], addr);

        assert!(!cached);
        assert_eq!(
            op_manager
                .interest_manager
                .get_peer_summary(&key, &peer_key),
            Some(StateSummary::from(vec![9u8, 9])),
            "an empty broadcast field says the SENDER could not summarize \
             itself; it is not a claim about the peer, so it must never \
             discard a good cached summary (contrast ClearedByNoneReport, \
             where the peer explicitly reported None)"
        );
    }

    #[tokio::test]
    async fn empty_sender_summary_from_an_unknown_peer_is_a_no_op() {
        // Boundary: empty bytes AND an unresolvable sender. Must not panic and
        // must not create an entry.
        let (op_manager, _rx, _h) =
            build_queue_full_test_node_with_clock("empty-summary-unknown-peer", None).await;
        let key = crate::operations::test_utils::make_contract_key(10);
        let unknown: SocketAddr = "127.0.0.1:12499".parse().unwrap();

        assert!(!seed_sender_summary_from_broadcast(
            &op_manager,
            &key,
            &[],
            unknown
        ));
        assert!(!seed_sender_summary_from_broadcast(
            &op_manager,
            &key,
            &[4, 2],
            unknown
        ));
        assert!(
            op_manager
                .interest_manager
                .get_interested_peers(&key)
                .is_empty()
        );
    }

    /// Source pin: BOTH broadcast receive paths must go through the guard.
    ///
    /// The pure tests above cannot catch a driver that re-inlines a bare
    /// `upsert_peer_summary(&key, &sender_key, StateSummary::from(bytes))`,
    /// which is exactly the shape being removed here and exactly the
    /// `.claude/rules/operations.md` failure mode (#3791): a data-layer test
    /// that stays green after the dispatch site is reverted.
    #[test]
    fn both_broadcast_receive_paths_route_through_the_empty_summary_guard() {
        let src = include_str!("op_ctx_task.rs");
        // Cut at `mod tests` (NOT `#[cfg(test)]`) so these needles cannot
        // match this test module via `include_str!`.
        let prod = &src[..src.find("\nmod tests {").expect("tests module not found")];

        for func in [
            "async fn drive_relay_broadcast_to(",
            "async fn apply_streaming_broadcast(",
        ] {
            // Brace-matched, so the window is EXACTLY this function. An
            // earlier version bounded it with `find("\nasync fn ")`, which
            // over-read into the following functions: the positive needle
            // could then be satisfied by a sibling's body, and the negative
            // one could trip on unrelated code while naming the wrong function.
            let body: String = extract_fn_body(prod, func)
                .chars()
                .filter(|c| !c.is_whitespace())
                .collect();

            assert!(
                body.contains("seed_sender_summary_from_broadcast(op_manager,&key,"),
                "{func} must seed the sender summary through \
                 seed_sender_summary_from_broadcast, which refuses EMPTY bytes \
                 (not usable evidence about the peer under either cause) \
                 instead of caching Some(empty)"
            );
            assert!(
                !body.contains("upsert_peer_summary("),
                "{func} must not re-inline a bare upsert_peer_summary — that \
                 re-opens the empty-summary poisoning the guard exists to close"
            );
        }
    }

    #[tokio::test]
    async fn empty_sender_summary_still_refreshes_an_existing_interest_ttl() {
        // A broadcast arriving is liveness evidence even when its summary is
        // not usable, so declining to cache must not let the entry age out at
        // INTEREST_TTL. On main the unconditional upsert refreshed the TTL for
        // free; this pins that we kept that side effect.
        let (op_manager, _rx, _h) =
            build_queue_full_test_node_with_clock("empty-summary-ttl", None).await;
        let key = crate::operations::test_utils::make_contract_key(11);
        let (addr, peer_key) = connect_test_peer(&op_manager, 12404, 0.6);

        assert!(seed_sender_summary_from_broadcast(
            &op_manager,
            &key,
            &[5, 5],
            addr
        ));
        let before = op_manager
            .interest_manager
            .get_peer_interest(&key, &peer_key)
            .expect("entry seeded")
            .last_refreshed;

        seed_sender_summary_from_broadcast(&op_manager, &key, &[], addr);

        let entry = op_manager
            .interest_manager
            .get_peer_interest(&key, &peer_key)
            .expect("entry must survive an empty-summary broadcast");
        assert!(
            entry.last_refreshed >= before,
            "an empty-summary broadcast must still refresh the interest TTL"
        );
        assert_eq!(
            entry.summary().cloned(),
            Some(StateSummary::from(vec![5u8, 5])),
            "refreshing the TTL must not disturb the cached summary"
        );
    }

    #[tokio::test]
    async fn empty_sender_summary_does_not_create_an_interest_entry() {
        // The other half: refresh what exists, never manufacture an entry from
        // bytes that carry no information.
        let (op_manager, _rx, _h) =
            build_queue_full_test_node_with_clock("empty-summary-no-create", None).await;
        let key = crate::operations::test_utils::make_contract_key(12);
        let (addr, _peer_key) = connect_test_peer(&op_manager, 12405, 0.7);

        seed_sender_summary_from_broadcast(&op_manager, &key, &[], addr);

        assert!(
            op_manager
                .interest_manager
                .get_interested_peers(&key)
                .is_empty(),
            "an empty summary must not manufacture an interest entry"
        );
    }

    #[tokio::test]
    async fn single_byte_sender_summary_is_cached() {
        // Boundary against the emptiness check: one byte is a real summary.
        let (op_manager, _rx, _h) =
            build_queue_full_test_node_with_clock("empty-summary-one-byte", None).await;
        let key = crate::operations::test_utils::make_contract_key(13);
        let (addr, peer_key) = connect_test_peer(&op_manager, 12406, 0.8);

        assert!(seed_sender_summary_from_broadcast(
            &op_manager,
            &key,
            &[0u8],
            addr
        ));
        assert_eq!(
            op_manager
                .interest_manager
                .get_peer_summary(&key, &peer_key),
            Some(StateSummary::from(vec![0u8])),
            "a single zero byte is a real summary, not an absent one"
        );
    }
}

/// #3911 / ANT-2026-B9HNLA3P: a `RequestUpdate` that comes back to a relay it
/// already passed through must not be forwarded again. Drives the real
/// `start_relay_request_update` against a stubbed event loop.
#[cfg(test)]
mod relay_request_loop_tests {
    use super::*;
    use crate::operations::route_attempt::driver_test_support::op_manager_with_peers_and_store;
    use std::time::Duration;

    type Forwards = Arc<parking_lot::Mutex<Vec<(Transaction, Option<SocketAddr>)>>>;

    /// Every forwarded `RequestUpdate` the relay handed to the event loop.
    fn record_forwards(
        mut rx: tokio::sync::mpsc::Receiver<crate::node::OpExecutionPayload>,
    ) -> Forwards {
        let sent = Forwards::default();
        let log = sent.clone();
        tokio::spawn(async move {
            while let Some((_reply, msg, target)) = rx.recv().await {
                if let NetMessage::V1(crate::message::NetMessageV1::Update(
                    UpdateMsg::RequestUpdate { id, .. },
                )) = msg
                {
                    log.lock().push((id, target));
                }
            }
        });
        sent
    }

    fn unhosted_key() -> ContractKey {
        ContractKey::from_id_and_code(
            freenet_stdlib::prelude::ContractInstanceId::new([0x39; 32]),
            freenet_stdlib::prelude::CodeHash::new([0x11; 32]),
        )
    }

    async fn relay(op_manager: &Arc<OpManager>, tx: Transaction, from: SocketAddr) {
        start_relay_request_update(
            op_manager.clone(),
            tx,
            unhosted_key(),
            RelatedContracts::default(),
            WrappedState::new(vec![1, 2, 3]),
            from,
        )
        .await
        .expect("dispatch");
        // Let the spawned driver finish, so its in-flight entry is released
        // as it is in production before a cycle brings the request back.
        for _ in 0..50 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// ANT-2026-C5XJZSLS: state on disk for a contract that is neither hosted
    /// nor in use (evicted, reclamation pending) must not be merged into by a
    /// relayed UPDATE: a remote peer decides when one arrives, and the write
    /// would keep the bytes on disk outside every budget. The request is
    /// forwarded toward the hosts instead.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn an_update_to_an_evicted_unhosted_contract_is_forwarded_not_merged() {
        let (op_manager, rx, peers, _guards, store) =
            op_manager_with_peers_and_store("update-evicted-no-merge", 2).await;
        let sent = record_forwards(rx);
        let from = peers[0].socket_addr().expect("addr");
        *store.lock() = Some((unhosted_key(), WrappedState::new(vec![9; 16])));
        assert!(!op_manager.ring.is_hosting_contract(&unhosted_key()));
        assert!(!op_manager.ring.contract_in_use(&unhosted_key()));

        relay(&op_manager, Transaction::new::<UpdateMsg>(), from).await;

        assert_eq!(
            sent.lock().len(),
            1,
            "the request must be forwarded, not merged into the evicted copy"
        );
    }

    /// The other side of the rule: a hosted contract IS merged into, so the
    /// request is handled locally and not forwarded. (The stub handler leaves
    /// the merge unanswered; the driver logs the failure and forwards nothing.)
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn an_update_to_a_hosted_contract_is_merged_locally() {
        let (op_manager, rx, peers, _guards, store) =
            op_manager_with_peers_and_store("update-hosted-merges", 2).await;
        let sent = record_forwards(rx);
        let from = peers[0].socket_addr().expect("addr");
        *store.lock() = Some((unhosted_key(), WrappedState::new(vec![9; 16])));
        op_manager.ring.host_contract(
            unhosted_key(),
            16,
            crate::ring::AccessType::Put,
            crate::ring::HostingCause::Other,
        );
        assert!(op_manager.ring.is_hosting_contract(&unhosted_key()));

        relay(&op_manager, Transaction::new::<UpdateMsg>(), from).await;

        assert!(
            sent.lock().is_empty(),
            "a hosted contract takes the local apply path, not the forward path"
        );
    }

    /// `src` with comments and the contents of string literals blanked, so a
    /// needle can only match code that compiles. A commented-out call, a call
    /// quoted in a doc, and a pin's own string literals all vanish. (Raw
    /// strings and char literals are not special-cased; none occur in the
    /// functions pinned here.)
    fn blank_comments_and_literals(src: &str) -> String {
        let b = src.as_bytes();
        let mut out = String::with_capacity(src.len());
        let mut i = 0;
        while i < b.len() {
            if b[i] == b'/' && b.get(i + 1) == Some(&b'/') {
                while i < b.len() && b[i] != b'\n' {
                    i += 1;
                }
            } else if b[i] == b'/' && b.get(i + 1) == Some(&b'*') {
                let mut depth = 0;
                while i < b.len() {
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
            } else if b[i] == b'"' {
                out.push('"');
                i += 1;
                while i < b.len() && b[i] != b'"' {
                    if b[i] == b'\\' {
                        i += 1;
                    }
                    if b.get(i) == Some(&b'\n') {
                        out.push('\n');
                    }
                    i += 1;
                }
                out.push('"');
                i += 1;
            } else {
                out.push(b[i] as char);
                i += 1;
            }
        }
        out
    }

    /// Code (comments and string literals blanked) of the one top-level
    /// production `fn <name>(` in `src`, from its signature to its closing
    /// brace at column 0. Panics unless exactly one such function exists
    /// above the file's test module, so a rename, a move into the test
    /// module, or a second function of the same name fails loudly instead of
    /// matching the pin's own string literals.
    fn pinned_fn_body(src: &str, name: &str) -> String {
        let test_mod = src
            .find("\n#[cfg(test)]\nmod tests")
            .expect("the file has a test module");
        let production = blank_comments_and_literals(&src[..test_mod]);
        let needle = format!("fn {name}(");
        let found: Vec<usize> = production
            .match_indices(&needle)
            .map(|(at, _)| at)
            .filter(|&at| {
                let line_start = production[..at].rfind('\n').map_or(0, |n| n + 1);
                let prefix = &production[line_start..at];
                !prefix.starts_with(char::is_whitespace)
                    && prefix
                        .split_whitespace()
                        .all(|w| w == "async" || w == "pub" || w.starts_with("pub("))
            })
            .collect();
        assert_eq!(
            found.len(),
            1,
            "expected exactly one top-level production `fn {name}(`"
        );
        let rest = &production[found[0]..];
        let end = rest
            .find("\n}\n")
            .unwrap_or_else(|| panic!("`fn {name}` has no closing brace at column 0"));
        rest[..end].to_string()
    }

    /// Byte offset of the first `call` in `body`, which is already code only.
    fn call_at(body: &str, call: &str, what: &str) -> usize {
        body.find(call)
            .unwrap_or_else(|| panic!("{what}: no `{call}` in code (commented out or renamed?)"))
    }

    /// #5809: a `RequestUpdate` whose contract is evicted between the gate and
    /// the merge must be forwarded, not dropped. The non-streaming driver is
    /// covered behaviourally
    /// (`request_update_whose_contract_is_evicted_before_the_merge_is_forwarded`);
    /// the streaming driver needs a claimed stream to reach its merge, so its
    /// hand-off to the non-streaming driver is pinned here.
    #[test]
    fn streaming_request_update_forwards_when_its_contract_is_evicted_mid_merge() {
        let src = include_str!("op_ctx_task.rs");
        let body = pinned_fn_body(src, "drive_relay_request_update_streaming");
        let compact: String = body.chars().filter(|c| !c.is_whitespace()).collect();
        let arm = "Err(OpError::RelayedApplyLostContract{..})=>{";
        let at = compact
            .find(arm)
            .expect("the merge's eviction-race arm is gone (or commented out)");
        let after = &compact[at + arm.len()..];
        assert!(
            after.starts_with(
                "returndrive_relay_request_update(op_manager,incoming_tx,key,\
                 related_contracts,value,sender_addr,)"
            ),
            "the eviction-race arm must hand the request, with the peer's \
             related-contract map, to the non-streaming driver, which forwards it"
        );
        let non_streaming = pinned_fn_body(src, "drive_relay_request_update");
        let compact: String = non_streaming
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        assert!(
            compact.contains("Err(OpError::RelayedApplyLostContract{..})=>break'local_apply,"),
            "the non-streaming driver must fall through to its forward path"
        );
    }

    /// #5809: a PUT probe reconcile whose copy is evicted between the hosting
    /// check and the merge leaves the merge block for the routing path, which
    /// forwards the same delta, rather than returning.
    #[test]
    fn probe_reconcile_routes_its_delta_on_when_evicted_mid_merge() {
        let put_src = include_str!("../put/op_ctx_task.rs");
        let body: String = pinned_fn_body(put_src, "drive_relay_probe_reconcile")
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        let block = call_at(&body, "'local_merge:{", "probe reconcile");
        let merge = call_at(&body, "update::update_contract(", "probe reconcile");
        let arm = call_at(
            &body,
            "Err(OpError::RelayedApplyLostContract{..})=>break'local_merge,",
            "probe reconcile",
        );
        let routing = call_at(&body, "letmutnew_skip_list=skip_list;", "probe reconcile");
        let forward = call_at(
            &body,
            "PutMsg::ProbeReconcile{id:incoming_tx,key,delta,",
            "probe reconcile",
        );
        assert!(
            block < merge && merge < arm && arm < routing && routing < forward,
            "the eviction arm must sit in the merge's match inside `'local_merge`, \
             before the routing path that forwards `delta`"
        );
        assert!(
            body[merge..].contains("UpdateData::Delta(delta.clone())"),
            "the merge must take a clone, so the delta survives to the forward"
        );
    }

    /// Every driver that merges a relayed write into the local copy must ask
    /// `may_merge_relayed_update`, as an `if` condition, before EVERY call
    /// that reaches the merge (anything named `update_contract(`), so renaming
    /// a wrapper cannot slip past: a merge call with no gate before it in the
    /// same driver fails.
    #[test]
    fn every_relay_merge_site_checks_may_merge_relayed_update() {
        let update_src = include_str!("op_ctx_task.rs");
        let put_src = include_str!("../put/op_ctx_task.rs");
        for (src, name) in [
            (update_src, "drive_relay_request_update"),
            (update_src, "drive_relay_broadcast_to"),
            (update_src, "drive_relay_request_update_streaming"),
            (update_src, "apply_streaming_broadcast"),
            (put_src, "drive_relay_probe_reconcile"),
        ] {
            let body = pinned_fn_body(src, name);
            let gate = call_at(&body, "may_merge_relayed_update(", name);
            let line_start = body[..gate].rfind('\n').map_or(0, |n| n + 1);
            let line_end = body[gate..].find('\n').map_or(body.len(), |n| gate + n);
            let condition = body[line_start..line_end].trim();
            // The gate must sit in an `if` whose condition is an `&&` chain:
            // an `||` or a literal term (`if false && gate(..)`, `if x || gate(..)`)
            // lets the merge run without the gate deciding. The gate term is
            // exactly `[!]<path>.may_merge_relayed_update(<args>)`.
            let chain = condition
                .strip_prefix("if ")
                .unwrap_or_else(|| panic!("{name}: gate line is not an `if`: `{condition}`"));
            let chain = chain.strip_suffix('{').unwrap_or(chain).trim();
            assert!(
                !chain.contains("||"),
                "{name}: `||` in gate condition `{condition}`"
            );
            let gate_terms: Vec<&str> = chain
                .split("&&")
                .map(str::trim)
                .inspect(|term| {
                    assert!(
                        !matches!(*term, "false" | "true" | "0" | "1"),
                        "{name}: literal term in gate condition `{condition}`"
                    );
                })
                .filter(|term| term.contains("may_merge_relayed_update("))
                .collect();
            assert_eq!(gate_terms.len(), 1, "{name}: gate term in `{condition}`");
            let term = gate_terms[0].trim_start_matches('!').trim_start();
            let (path, args) = term
                .split_once("may_merge_relayed_update(")
                .expect("term contains the gate call");
            assert!(
                path.chars()
                    .all(|c| c.is_alphanumeric() || "_.".contains(c))
                    && args.ends_with(')')
                    && !args.contains('('),
                "{name}: the gate term must be exactly the gate call, found `{term}`"
            );
            let mut merges = 0;
            for (at, _) in body.match_indices("update_contract(") {
                merges += 1;
                assert!(
                    gate < at,
                    "{name}: a merge call at byte {at} is not preceded by the gate"
                );
            }
            assert!(
                merges > 0,
                "{name} no longer calls update_contract(; re-anchor"
            );
        }
    }

    /// Both applies of a streamed broadcast get the bounded sender summary.
    #[test]
    fn streamed_sender_summary_is_bounded_before_either_apply() {
        let body = pinned_fn_body(
            include_str!("op_ctx_task.rs"),
            "drive_relay_broadcast_to_streaming",
        );
        let bound = call_at(&body, "usable_sender_summary(", "summary bound");
        assert!(bound < call_at(&body, "apply_streaming_broadcast(", "full-state apply"));
        assert!(bound < call_at(&body, "drive_relay_broadcast_to(", "delta apply"));
    }

    /// A streamed `RequestUpdate` this node declines to merge is forwarded
    /// toward the hosts, like the non-streaming request.
    #[test]
    fn declined_streaming_request_update_is_forwarded() {
        let body = pinned_fn_body(
            include_str!("op_ctx_task.rs"),
            "drive_relay_request_update_streaming",
        );
        let gate = call_at(&body, "may_merge_relayed_update(", "gate");
        let forward = call_at(&body, "drive_relay_request_update(", "forward");
        let merge = call_at(&body, "update_contract(", "merge");
        assert!(gate < forward && forward < merge);
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_request_returning_around_a_cycle_is_not_forwarded_again() {
        let (op_manager, rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("update-loop-3911", 3).await;
        let sent = record_forwards(rx);
        let a = peers[0].socket_addr().expect("addr");
        let c = peers[2].socket_addr().expect("addr");
        let tx = Transaction::new::<UpdateMsg>();

        relay(&op_manager, tx, a).await;
        assert_eq!(
            sent.lock().len(),
            1,
            "precondition: an unhosted contract's request is forwarded once"
        );
        assert!(
            !op_manager.active_relay_update_txs.contains(&tx),
            "precondition: the driver has exited and released its in-flight entry"
        );

        // The same request arrives again from another neighbour, as it does
        // when the forward went round A -> B -> C -> A.
        relay(&op_manager, tx, c).await;
        let forwards = sent.lock().clone();
        assert_eq!(
            forwards.len(),
            1,
            "a request this node already relayed must be dropped, or a cycle of \
             relays forwards it forever: {forwards:?}"
        );
        assert_eq!(op_manager.recent_relay_update_requests.returned_total(), 1);

        // A different request is still relayed.
        relay(&op_manager, Transaction::new::<UpdateMsg>(), c).await;
        assert_eq!(sent.lock().len(), 2);
    }

    /// The streaming variant shares the same record: a `RequestUpdateStreaming`
    /// whose tx this node already relayed starts no second driver, even after
    /// the first driver has exited.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_streaming_request_returning_around_a_cycle_starts_no_driver() {
        let (op_manager, rx, peers, _guards, _store) =
            op_manager_with_peers_and_store("update-streaming-loop-3911", 3).await;
        let _sent = record_forwards(rx);
        let a = peers[0].socket_addr().expect("addr");
        let c = peers[2].socket_addr().expect("addr");
        let tx = Transaction::new::<UpdateMsg>();

        let announce = |from: SocketAddr| {
            start_relay_request_update_streaming(
                op_manager.clone(),
                tx,
                unhosted_key(),
                crate::transport::peer_connection::StreamId::next(),
                4096,
                from,
            )
        };

        announce(a).await.expect("dispatch");
        assert!(
            op_manager.active_relay_update_txs.contains(&tx),
            "precondition: the first announcement starts a driver"
        );
        // No stream ever arrives: the driver gives up and exits.
        tokio::time::sleep(Duration::from_secs(180)).await;
        assert!(
            !op_manager.active_relay_update_txs.contains(&tx),
            "precondition: the first driver has exited"
        );

        announce(c).await.expect("dispatch");
        // A started driver would still be waiting for its stream here.
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(
            !op_manager.active_relay_update_txs.contains(&tx),
            "a streaming request this node already relayed must start no driver"
        );
        assert_eq!(op_manager.recent_relay_update_requests.returned_total(), 1);
    }

    #[test]
    fn relay_and_client_update_log_severity_guards() {
        use crate::contract::ExecutorError;
        use crate::util::test_log_capture;
        use freenet_stdlib::client_api::{ContractError as StdContractError, RequestError};

        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([191u8; 32]),
            CodeHash::new([192u8; 32]),
        );
        let tx = Transaction::new::<UpdateMsg>();
        let invalid_req: RequestError =
            StdContractError::update_exec_error(key, "invalid contract update").into();
        let invalid_err: OpError = ExecutorError::from(invalid_req).into();
        let queue_full_err: OpError =
            ExecutorError::other(crate::contract::ContractQueueFull).into();
        let scheduler_timeout_err: OpError = ExecutorError::test_host_scheduler_timeout(key).into();
        let real_err: OpError =
            ExecutorError::request(freenet_stdlib::client_api::ContractError::Put {
                key,
                cause: "missing contract parameters".into(),
            })
            .into();

        // 1. InvalidUpdate rejection must log at INFO (never WARN or ERROR).
        let (messages, guard) = test_log_capture::install();
        log_relay_update_driver_error(&tx, &key, &invalid_err, "relay_test", "relay msg");
        log_client_update_local_apply_error(&tx, &key, &invalid_err);
        log_client_update_infrastructure_error(&tx, &invalid_err);
        drop(guard);
        let logs = messages.lock().unwrap().clone();
        assert_eq!(
            logs.iter()
                .filter(|l| l.starts_with("INFO") && l.contains("merge_rejected_invalid_update"))
                .count(),
            3,
            "all three update error loggers must emit INFO for InvalidUpdate: {logs:#?}"
        );
        assert!(
            !logs
                .iter()
                .any(|l| l.starts_with("WARN") || l.starts_with("ERROR")),
            "InvalidUpdate must never emit WARN or ERROR: {logs:#?}"
        );

        // 2. Queue-full and scheduler timeout must log at DEBUG with their
        // event tags (never WARN/ERROR).
        let (messages, guard) = test_log_capture::install();
        for transient in [&queue_full_err, &scheduler_timeout_err] {
            log_relay_update_driver_error(&tx, &key, transient, "relay_test", "relay msg");
            log_client_update_local_apply_error(&tx, &key, transient);
            log_client_update_infrastructure_error(&tx, transient);
        }
        drop(guard);
        let logs = messages.lock().unwrap().clone();
        assert_eq!(
            logs.iter()
                .filter(|l| l.starts_with("DEBUG") && l.contains("queue_full"))
                .count(),
            3,
            "all three update error loggers must emit DEBUG with event=queue_full: {logs:#?}"
        );
        assert_eq!(
            logs.iter()
                .filter(|l| l.starts_with("DEBUG") && l.contains("scheduler_overloaded"))
                .count(),
            3,
            "all three update error loggers must emit DEBUG with event=scheduler_overloaded: {logs:#?}"
        );
        assert!(
            !logs
                .iter()
                .any(|l| l.starts_with("WARN") || l.starts_with("ERROR")),
            "queue_full and scheduler_timeout must never emit WARN or ERROR: {logs:#?}"
        );

        // 3. Real failure still logs at WARN/ERROR.
        let (messages, guard) = test_log_capture::install();
        log_relay_update_driver_error(&tx, &key, &real_err, "relay_test", "relay msg");
        log_client_update_local_apply_error(&tx, &key, &real_err);
        log_client_update_infrastructure_error(&tx, &real_err);
        drop(guard);
        let logs = messages.lock().unwrap().clone();
        assert!(
            logs.iter().filter(|l| l.starts_with("WARN")).count() >= 2,
            "real failures must keep WARN on relay and infrastructure paths: {logs:#?}"
        );
        assert!(
            logs.iter().any(|l| l.starts_with("ERROR")),
            "real failures must keep ERROR on client local apply path: {logs:#?}"
        );
    }

    #[tokio::test]
    async fn broadcast_to_skips_resync_when_invalid_update_summary_matches_and_emits_when_differs()
    {
        check_resync_after_invalid_update("delta-reject-summary-match", |bytes| bytes.into()).await;
    }

    /// The same when the sender names its summary by digest. Without this a
    /// harmless rejected delta counts against the contract, and three of them
    /// switch it to full-state broadcasts.
    #[tokio::test]
    async fn digest_broadcast_skips_resync_when_invalid_update_summary_matches() {
        check_resync_after_invalid_update(
            "delta-reject-digest-match",
            crate::operations::update::SenderSummary::digest_of,
        )
        .await;
    }

    async fn check_resync_after_invalid_update(
        id: &str,
        named: fn(Vec<u8>) -> crate::operations::update::SenderSummary,
    ) {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        use freenet_stdlib::client_api::{ContractError as StdContractError, RequestError};

        let config_args = crate::config::ConfigArgs {
            id: Some(id.to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        let (mut notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, mut ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = tokio::sync::mpsc::channel(100);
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
            .set_own_addr_local_for_test("127.0.0.1:12410".parse().unwrap());

        let local_summary = vec![0xAAu8, 0xBB, 0xCC, 0xDD];
        let summary_for_handler = local_summary.clone();
        let summary_queries = Arc::new(AtomicUsize::new(0));
        let summary_queries_handler = Arc::clone(&summary_queries);
        let emit_oog = Arc::new(AtomicBool::new(false));
        let emit_oog_handler = Arc::clone(&emit_oog);
        let _handler = tokio::spawn(async move {
            while let Ok((id, ev, _priority)) = ch_channel.recv_from_sender().await {
                #[allow(clippy::wildcard_enum_match_arm)]
                let response = match ev {
                    ContractHandlerEvent::GetQuery { .. } => ContractHandlerEvent::GetResponse {
                        key: None,
                        response: Ok(StoreResponse {
                            state: None,
                            contract: None,
                        }),
                    },
                    ContractHandlerEvent::GetSummaryQuery { key } => {
                        summary_queries_handler.fetch_add(1, Ordering::SeqCst);
                        ContractHandlerEvent::GetSummaryResponse {
                            key,
                            summary: Ok(StateSummary::from(summary_for_handler.clone())),
                        }
                    }
                    ContractHandlerEvent::UpdateQuery { key, .. } => {
                        let cause = if emit_oog_handler.load(Ordering::SeqCst) {
                            "out of gas"
                        } else {
                            "invalid contract update"
                        };
                        let req: RequestError =
                            StdContractError::update_exec_error(key, cause).into();
                        ContractHandlerEvent::UpdateResponse {
                            new_value: Err(req.into()),
                            state_changed: false,
                        }
                    }
                    other => panic!("unexpected handler event: {other:?}"),
                };
                if ch_channel.send_to_sender(id, response).await.is_err() {
                    break;
                }
            }
        });

        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([195u8; 32]),
            CodeHash::new([196u8; 32]),
        );
        let _ = op_manager.ring.host_contract(
            key,
            8,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::Other,
        );
        let sender_addr: SocketAddr = "127.0.0.1:13510".parse().unwrap();
        let sender_pub = crate::transport::TransportKeypair::new().public().clone();
        op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::new(0.3),
            sender_addr,
            sender_pub.clone(),
            false,
        );

        let drain_interest =
            |rx: &mut crate::node::EventLoopNotificationsReceiver| -> (Vec<SocketAddr>, Vec<SocketAddr>) {
                let mut resyncs = Vec::new();
                let mut summaries = Vec::new();
                while let Ok(ev) = rx.notifications_receiver.try_recv() {
                    if let Either::Right(NodeEvent::SendInterestMessage { target, message }) = ev {
                        #[allow(clippy::wildcard_enum_match_arm)]
                        match message {
                            InterestMessage::ResyncRequest { key: k } if k == key => {
                                resyncs.push(target);
                            }
                            InterestMessage::Summaries { .. } => {
                                summaries.push(target);
                            }
                            _ => {}
                        }
                    }
                }
                (resyncs, summaries)
            };

        // Pre-seed delta_incompat one strike below threshold so a single
        // spurious strike during case 1 would immediately arm suppression.
        for _ in 0..(crate::ring::delta_incompat::INCOMPAT_TRIP_THRESHOLD - 1) {
            op_manager
                .ring
                .delta_incompat
                .note_delta_apply_failed(*key.id(), sender_addr);
        }
        assert!(
            !op_manager
                .ring
                .delta_incompat
                .deltas_suppressed_peek(key.id())
        );

        // 1. Same summary as sender -> InvalidUpdate must send Summaries back
        // via ONE GetSummaryQuery, skip ResyncRequest, and NOT strike
        // merge_backoff or delta_incompat.
        let matching_delta = vec![10, 20, 30];
        let res = drive_relay_broadcast_to(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            DeltaOrFullState::Delta(matching_delta.clone()),
            named(local_summary.clone()),
            sender_addr,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            false,
        )
        .await;
        assert!(res.is_err());
        let (resyncs, summaries) = drain_interest(&mut notification_rx);
        assert!(
            resyncs.is_empty(),
            "when local summary already matches sender, InvalidUpdate delta must not emit ResyncRequest"
        );
        assert_eq!(
            summaries,
            vec![sender_addr],
            "when local summary matches sender, InvalidUpdate delta must still send Summaries back"
        );
        assert_eq!(
            summary_queries.load(Ordering::SeqCst),
            1,
            "summary match + summary-back must share a single GetSummaryQuery"
        );
        assert!(
            !op_manager
                .ring
                .delta_incompat
                .deltas_suppressed_peek(key.id()),
            "benign summary-matched InvalidUpdate must not strike delta_incompat"
        );
        assert_eq!(
            op_manager
                .interest_manager
                .get_peer_summary(&key, &crate::ring::PeerKey::from(sender_pub)),
            Some(StateSummary::from(local_summary.clone())),
            "the sender is now known to hold our summary"
        );
        let matching_hash = crate::ring::merge_backoff::merge_payload_hash(true, &matching_delta);
        assert_eq!(
            op_manager
                .ring
                .merge_backoff
                .check(key.id(), sender_addr, matching_hash),
            crate::ring::merge_backoff::MergeDecision::Allow,
            "benign summary-matched InvalidUpdate must not strike merge_backoff"
        );

        // 2. Different summary from sender -> InvalidUpdate MUST emit
        // ResyncRequest, strike merge_backoff + delta_incompat, and log
        // delta_apply_failed at INFO (never WARN). Use a fresh contract key so
        // the per-contract summary throttle does not mask the real mismatch
        // lookup.
        let key_diff = ContractKey::from_id_and_code(
            ContractInstanceId::new([199u8; 32]),
            CodeHash::new([200u8; 32]),
        );
        let _ = op_manager.ring.host_contract(
            key_diff,
            8,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::Other,
        );
        for _ in 0..(crate::ring::delta_incompat::INCOMPAT_TRIP_THRESHOLD - 1) {
            op_manager
                .ring
                .delta_incompat
                .note_delta_apply_failed(*key_diff.id(), sender_addr);
        }
        let diff_delta = vec![40, 50, 60];
        let queries_before_diff = summary_queries.load(Ordering::SeqCst);
        let (diff_messages, diff_guard) = crate::util::test_log_capture::install();
        let res = drive_relay_broadcast_to(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key_diff,
            DeltaOrFullState::Delta(diff_delta.clone()),
            named(vec![0x11u8, 0x22, 0x33, 0x44]),
            sender_addr,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            false,
        )
        .await;
        drop(diff_guard);
        assert!(res.is_err());
        let mut diff_resyncs = Vec::new();
        let mut diff_summaries = Vec::new();
        while let Ok(ev) = notification_rx.notifications_receiver.try_recv() {
            if let Either::Right(NodeEvent::SendInterestMessage { target, message }) = ev {
                #[allow(clippy::wildcard_enum_match_arm)]
                match message {
                    InterestMessage::ResyncRequest { key: k } if k == key_diff => {
                        diff_resyncs.push(target);
                    }
                    InterestMessage::Summaries { .. } => {
                        diff_summaries.push(target);
                    }
                    _ => {}
                }
            }
        }
        assert_eq!(
            diff_resyncs,
            vec![sender_addr],
            "when local summary differs from sender, InvalidUpdate delta must emit ResyncRequest to converge"
        );
        assert!(
            diff_summaries.is_empty(),
            "when local summary differs, summary-back must not fire"
        );
        assert_eq!(
            summary_queries.load(Ordering::SeqCst),
            queries_before_diff + 1,
            "differing-summary case must perform exactly one GetSummaryQuery"
        );
        assert!(
            op_manager
                .ring
                .delta_incompat
                .deltas_suppressed_peek(key_diff.id()),
            "real differing-summary InvalidUpdate delta must strike delta_incompat"
        );
        let diff_hash = crate::ring::merge_backoff::merge_payload_hash(true, &diff_delta);
        assert_eq!(
            op_manager
                .ring
                .merge_backoff
                .check(key_diff.id(), sender_addr, diff_hash),
            crate::ring::merge_backoff::MergeDecision::KnownFailedPayload,
            "real differing-summary InvalidUpdate delta must strike merge_backoff"
        );
        {
            let logs = diff_messages.lock().unwrap().clone();
            assert!(
                logs.iter()
                    .any(|l| l.starts_with("INFO") && l.contains("delta_apply_failed")),
                "InvalidUpdate delta failure must log delta_apply_failed at INFO: {logs:#?}"
            );
            assert!(
                !logs
                    .iter()
                    .any(|l| l.starts_with("WARN") && l.contains("delta_apply_failed")),
                "InvalidUpdate delta failure must not log delta_apply_failed at WARN: {logs:#?}"
            );
        }

        // 3. Non-InvalidUpdate exec rejection (out of gas) with matching
        // summary -> must STILL strike merge_backoff, emit ResyncRequest, and
        // log delta_apply_failed at WARN (using a fresh contract key so the
        // resync emit limiter and summary throttle are clean).
        emit_oog.store(true, Ordering::SeqCst);
        let key_oog = ContractKey::from_id_and_code(
            ContractInstanceId::new([197u8; 32]),
            CodeHash::new([198u8; 32]),
        );
        let _ = op_manager.ring.host_contract(
            key_oog,
            8,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::Other,
        );
        let oog_delta = vec![70, 80, 90];
        let queries_before_oog = summary_queries.load(Ordering::SeqCst);
        let (oog_messages, oog_guard) = crate::util::test_log_capture::install();
        let res = drive_relay_broadcast_to(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key_oog,
            DeltaOrFullState::Delta(oog_delta.clone()),
            local_summary.clone(),
            sender_addr,
            crate::ring::broadcast_coverage::CoveredPeers::empty(),
            false,
        )
        .await;
        drop(oog_guard);
        assert!(res.is_err());
        let mut oog_resyncs = Vec::new();
        while let Ok(ev) = notification_rx.notifications_receiver.try_recv() {
            if let Either::Right(NodeEvent::SendInterestMessage {
                target,
                message: InterestMessage::ResyncRequest { key: k },
            }) = ev
            {
                if k == key_oog {
                    oog_resyncs.push(target);
                }
            }
        }
        assert_eq!(
            oog_resyncs,
            vec![sender_addr],
            "non-InvalidUpdate exec rejection (OOG) with matching summary must still emit ResyncRequest"
        );
        assert_eq!(
            summary_queries.load(Ordering::SeqCst),
            queries_before_oog,
            "non-InvalidUpdate exec rejection must not invoke summary-back GetSummaryQuery"
        );
        let oog_hash = crate::ring::merge_backoff::merge_payload_hash(true, &oog_delta);
        assert_eq!(
            op_manager
                .ring
                .merge_backoff
                .check(key_oog.id(), sender_addr, oog_hash),
            crate::ring::merge_backoff::MergeDecision::KnownFailedPayload,
            "non-InvalidUpdate exec rejection (OOG) with matching summary must still strike merge_backoff"
        );
        {
            let logs = oog_messages.lock().unwrap().clone();
            assert!(
                logs.iter()
                    .any(|l| l.starts_with("WARN") && l.contains("delta_apply_failed")),
                "non-InvalidUpdate delta failure must log delta_apply_failed at WARN: {logs:#?}"
            );
        }
    }
}

/// When a client write sends one peer the whole state in a `RequestUpdate`. Runs
/// the real `drive_client_update` and the real verify-soon driver on paused time,
/// with a stand-in contract handler. The test answers the check for the peers.
#[cfg(test)]
mod client_request_tests {
    use super::super::propagation_stats::PropagationEvent as Ev;
    use super::tests::{DeltaOutcome, build_broadcast_test_node_with_summary};
    use super::*;
    use crate::message::NetMessageV1;
    use crate::ring::PeerKey;
    use crate::transport::{TransportKeypair, TransportPublicKey};
    use freenet_stdlib::prelude::{CodeHash, ContractInstanceId, StateDelta};

    /// What the stand-in handler answers a write with.
    const MERGED: [u8; 3] = [1, 2, 3];
    /// What it holds when a late request reads it, later writes included.
    const STORED: [u8; 4] = [1, 2, 3, 4];

    const ANSWERS_CHECKS: Option<(u8, u8, u16)> =
        Some(crate::node::HASH_FIRST_SUMMARIES_MIN_VERSION);

    struct Node {
        op_manager: Arc<OpManager>,
        rx: crate::node::EventLoopNotificationsReceiver,
        key: ContractKey,
        client: crate::client_events::ClientId,
        _guard: Box<dyn std::any::Any>,
    }

    impl Node {
        /// A node hosting a contract that a local client subscribes to.
        async fn new(id: &str, outcome: DeltaOutcome, stored: Option<&[u8]>) -> Self {
            let stored = stored.map(|bytes| WrappedState::from(bytes.to_vec()));
            let (op_manager, rx, _queries, guard) =
                build_broadcast_test_node_with_summary(id, outcome, vec![], stored, |_| {}).await;
            let key = ContractKey::from_id_and_code(
                ContractInstanceId::new([0x17; 32]),
                CodeHash::new([0x40; 32]),
            );
            op_manager.ring.host_contract(
                key,
                100,
                crate::ring::AccessType::Put,
                crate::ring::HostingCause::Other,
            );
            let client = crate::client_events::ClientId::next();
            op_manager.ring.add_client_subscription(key.id(), client);
            Self {
                op_manager,
                rx,
                key,
                client,
                _guard: guard,
            }
        }

        fn connect(&self, port: u16, version: Option<(u8, u8, u16)>) -> TransportPublicKey {
            let peer = TransportKeypair::new().public().clone();
            let addr = SocketAddr::from(([127, 0, 0, 1], port));
            let connections = &self.op_manager.ring.connection_manager;
            assert!(connections.add_connection(
                crate::ring::Location::new(f64::from(port % 10) / 10.0),
                addr,
                peer.clone(),
                false,
            ));
            connections.record_remote_version(addr, version);
            peer
        }

        fn advertise(&self, peer: &TransportPublicKey) {
            self.op_manager.neighbor_hosting.handle_message(
                peer,
                crate::message::NeighborHostingMessage::HostingAnnounce {
                    added: vec![*self.key.id()],
                    removed: vec![],
                    is_response: true,
                },
            );
        }

        async fn write(&self) {
            let outcome = drive_client_update(
                &self.op_manager,
                Transaction::new::<UpdateMsg>(),
                self.key,
                UpdateData::Delta(StateDelta::from(vec![7u8])),
                RelatedContracts::default(),
            )
            .await;
            assert!(
                matches!(outcome, Ok(DriverOutcome::Publish(Ok(_)))),
                "the client gets its answer whether or not a request is held back: {outcome:?}"
            );
        }

        /// The state in each `RequestUpdate` sent since the last call.
        fn requests(&mut self) -> Vec<Vec<u8>> {
            let mut states = vec![];
            while let Ok((_reply, msg, _target)) = self.rx.op_execution_receiver.try_recv() {
                if let NetMessage::V1(NetMessageV1::Update(UpdateMsg::RequestUpdate {
                    value,
                    ..
                })) = msg
                {
                    states.push(value.as_ref().to_vec());
                }
            }
            states
        }

        /// Peers asked for their summary since the last call.
        fn asked(&mut self) -> usize {
            let mut asked = 0;
            while let Ok(item) = self.rx.notifications_receiver.try_recv() {
                if let Either::Right(NodeEvent::SendInterestMessage {
                    message: InterestMessage::SummaryRequest { .. },
                    ..
                }) = item
                {
                    asked += 1;
                }
            }
            asked
        }

        /// Let the first round go out, and check it asked `expected` peers.
        async fn first_round(&mut self, expected: usize) {
            assert_eq!(self.asked(), 0, "the check must not have started yet");
            tokio::time::sleep(Duration::from_secs(7)).await;
            assert_eq!(self.asked(), expected);
        }

        /// The peer the driver would send a request to now.
        fn target(&self) -> TransportPublicKey {
            let own = SocketAddr::from(([127, 0, 0, 1], 12000));
            let target = client_update_target(&self.op_manager, &self.key, own).unwrap();
            target.peer.pub_key().clone()
        }

        fn answer(&self, peer: &TransportPublicKey, stale: bool) {
            self.answer_with(peer, stale, &[9]);
        }

        fn answer_with(&self, peer: &TransportPublicKey, stale: bool, summary: &[u8]) {
            super::super::verify_soon::on_summary_comparison(
                &self.op_manager,
                &self.key,
                &PeerKey::from(peer.clone()),
                stale,
                crate::ring::futile_repair::OutcomeEvidence::Verdict,
                summary,
            );
        }

        fn count(&self, event: Ev) -> u64 {
            self.op_manager
                .payload_mix
                .propagation_event_for_test(event)
        }
    }

    /// Long enough for every round of a check to end.
    const SETTLED: Duration = Duration::from_secs(60);

    #[tokio::test(start_paused = true)]
    async fn no_request_once_the_target_confirms_the_write() {
        let mut node = Node::new(
            "client-request-confirmed",
            DeltaOutcome::Success,
            Some(&STORED),
        )
        .await;
        for port in [17401, 17402] {
            let host = node.connect(port, ANSWERS_CHECKS);
            node.advertise(&host);
        }

        node.write().await;
        assert!(node.requests().is_empty(), "held back");
        node.first_round(2).await;
        node.answer(&node.target(), false);
        tokio::time::sleep(SETTLED).await;

        assert!(node.requests().is_empty());
        assert_eq!(node.count(Ev::ClientRequestDeferred), 1);
        assert_eq!(node.count(Ev::ClientRequestSent), 0);
        assert_eq!(node.count(Ev::ClientRequestSentLate), 0);
    }

    /// A target that evicted the contract, that drops broadcasts in its merge
    /// backoff, or whose leg waits in this node's queue looks the same from
    /// here: it does not confirm the write.
    #[tokio::test(start_paused = true)]
    async fn one_request_when_no_peer_answers() {
        let mut node = Node::new(
            "client-request-silent",
            DeltaOutcome::Success,
            Some(&STORED),
        )
        .await;
        let host = node.connect(17411, ANSWERS_CHECKS);
        node.advertise(&host);

        // Two writes before the round: one request covers both.
        node.write().await;
        node.write().await;
        node.first_round(1).await;
        assert!(node.requests().is_empty(), "the round is still waiting");
        tokio::time::sleep(SETTLED).await;

        assert_eq!(
            node.requests(),
            [STORED.to_vec()],
            "the state as stored now"
        );
        assert_eq!(node.count(Ev::ClientRequestDeferred), 2);
        assert_eq!(node.count(Ev::ClientRequestSentLate), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn one_request_when_the_only_answer_is_stale() {
        let mut node =
            Node::new("client-request-stale", DeltaOutcome::Success, Some(&STORED)).await;
        let host = node.connect(17421, ANSWERS_CHECKS);
        node.advertise(&host);

        node.write().await;
        node.first_round(1).await;
        node.answer(&host, true);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(
            node.requests(),
            [STORED.to_vec()],
            "sent when the round resolves, not after the confirm rounds"
        );
        tokio::time::sleep(SETTLED).await;
        assert!(node.requests().is_empty(), "sent once");
    }

    /// Each fan-out leg names the other targets as covered, so a host that has
    /// the write does not pass it on to a target that dropped its own leg.
    #[tokio::test(start_paused = true)]
    async fn one_request_when_only_another_host_confirms() {
        let mut node =
            Node::new("client-request-other", DeltaOutcome::Success, Some(&STORED)).await;
        let hosts = [17431, 17432].map(|port| node.connect(port, ANSWERS_CHECKS));
        hosts.iter().for_each(|host| node.advertise(host));
        let target = node.target();

        node.write().await;
        node.first_round(2).await;
        for host in &hosts {
            node.answer(host, *host == target);
        }
        tokio::time::sleep(SETTLED).await;

        assert_eq!(node.requests(), [STORED.to_vec()]);
    }

    /// A contract that does not summarize its state gives every peer the same
    /// empty summary, whatever the peer holds.
    #[tokio::test(start_paused = true)]
    async fn an_empty_summary_does_not_confirm_a_write() {
        let mut node =
            Node::new("client-request-empty", DeltaOutcome::Success, Some(&STORED)).await;
        let host = node.connect(17501, ANSWERS_CHECKS);
        node.advertise(&host);

        node.write().await;
        node.first_round(1).await;
        node.answer_with(&host, false, &[]);
        tokio::time::sleep(SETTLED).await;

        assert_eq!(node.requests(), [STORED.to_vec()]);
    }

    /// A confirm round asks only the peers found stale before.
    #[tokio::test(start_paused = true)]
    async fn a_write_before_a_confirm_round_is_sent_at_once() {
        let mut node = Node::new(
            "client-request-confirm",
            DeltaOutcome::Success,
            Some(&STORED),
        )
        .await;
        let host = node.connect(17511, ANSWERS_CHECKS);
        node.advertise(&host);

        node.write().await;
        node.first_round(1).await;
        node.answer(&host, true);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(node.requests(), [STORED.to_vec()]);
        node.write().await;
        assert_eq!(node.requests(), [MERGED.to_vec()]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_write_that_finds_the_check_table_full_is_sent_at_once() {
        let mut node = Node::new("client-request-full", DeltaOutcome::Success, Some(&STORED)).await;
        let host = node.connect(17521, ANSWERS_CHECKS);
        node.advertise(&host);
        let now = node.op_manager.ring.time_source.now();
        for n in 0..super::super::verify_soon::MAX_TRACKED_CONTRACTS {
            let mut id = [0u8; 32];
            id[..8].copy_from_slice(&(n as u64).to_le_bytes());
            let other =
                ContractKey::from_id_and_code(ContractInstanceId::new(id), CodeHash::new(id));
            node.op_manager.verify_soon.note_originated(other, now);
        }

        node.write().await;
        assert_eq!(node.requests(), [MERGED.to_vec()]);
    }

    #[tokio::test(start_paused = true)]
    async fn one_request_when_the_host_is_too_old_to_be_asked() {
        let mut node = Node::new(
            "client-request-old-host",
            DeltaOutcome::Success,
            Some(&STORED),
        )
        .await;
        let host = node.connect(17441, None);
        node.advertise(&host);

        node.write().await;
        assert!(node.requests().is_empty(), "held back");
        node.first_round(0).await;

        assert_eq!(node.requests(), [STORED.to_vec()]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_that_cannot_be_sent_late_is_counted() {
        let mut node = Node::new("client-request-gone", DeltaOutcome::Success, None).await;
        let host = node.connect(17451, ANSWERS_CHECKS);
        node.advertise(&host);

        node.write().await;
        tokio::time::sleep(SETTLED).await;

        assert!(node.requests().is_empty());
        assert_eq!(node.count(Ev::ClientRequestSentLate), 0);
        assert_eq!(node.count(Ev::ClientRequestLateFailed), 1);
    }

    /// The running round may have asked before this write, so its answers say
    /// nothing about it.
    #[tokio::test(start_paused = true)]
    async fn a_write_during_a_running_check_is_sent_at_once() {
        let mut node = Node::new(
            "client-request-running",
            DeltaOutcome::Success,
            Some(&STORED),
        )
        .await;
        let host = node.connect(17461, ANSWERS_CHECKS);
        node.advertise(&host);

        node.write().await;
        node.first_round(1).await;
        node.write().await;
        assert_eq!(node.requests(), [MERGED.to_vec()]);
        node.answer(&host, false);
        assert_eq!(node.count(Ev::ClientRequestDeferred), 1);
        assert_eq!(node.count(Ev::ClientRequestSent), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_write_that_changed_nothing_is_sent_at_once() {
        let mut node = Node::new(
            "client-request-no-change",
            DeltaOutcome::SuccessNoChange,
            Some(&STORED),
        )
        .await;
        let host = node.connect(17471, ANSWERS_CHECKS);
        node.advertise(&host);

        node.write().await;
        assert_eq!(node.requests(), [MERGED.to_vec()]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_target_that_does_not_advertise_the_contract_is_sent_the_state_at_once() {
        let mut node = Node::new(
            "client-request-not-host",
            DeltaOutcome::Success,
            Some(&STORED),
        )
        .await;
        node.connect(17481, ANSWERS_CHECKS);

        node.write().await;
        assert_eq!(node.requests(), [MERGED.to_vec()]);
        tokio::time::sleep(SETTLED).await;
        assert!(node.requests().is_empty(), "not sent a second time");
    }

    /// #5809: a contract nobody subscribes to can be evicted before the check
    /// ends, and then there is no state left to send.
    #[tokio::test(start_paused = true)]
    async fn a_write_to_a_contract_not_in_use_here_is_sent_at_once() {
        let mut node = Node::new(
            "client-request-not-in-use",
            DeltaOutcome::Success,
            Some(&STORED),
        )
        .await;
        let host = node.connect(17491, ANSWERS_CHECKS);
        node.advertise(&host);
        node.op_manager
            .ring
            .remove_client_from_contract(node.key.id(), node.client);

        node.write().await;
        assert_eq!(node.requests(), [MERGED.to_vec()]);
    }
}
