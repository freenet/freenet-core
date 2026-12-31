//! Task-per-transaction drivers for CONNECT.
//!
//! The joiner driver holds state in task locals, sends a single
//! `ConnectMsg::Request` to the first-hop gateway via
//! `OpCtx::send_to_and_collect_replies`, and drains a multi-reply
//! receiver until `target_connections` acceptances arrive or an
//! overall timeout fires. A gateway join started with no ring connection
//! dials its acceptors concurrently and, if the gateway does not answer in
//! time, counts toward redialling the gateway link (#5858).
//!
//! Side effects per reply variant:
//!
//! - `Response`: `NetEventLog::connect_response_received`,
//!   `NodeEvent::ExpectPeerConnection`, `NodeEvent::ConnectPeer`,
//!   then await the callback, up to `MAX_CONCURRENT_ACCEPTOR_DIALS`
//!   acceptors at once (the rest queue). On
//!   hole-punch success: `record_acceptor_outcome(addr, true, now)`.
//!   On hole-punch failure: emit `ConnectMsg::ConnectFailed`
//!   downstream; stay in loop awaiting more Responses. When
//!   `accepted >= target_connections`: reset jitter, record gateway
//!   + location success.
//! - `Rejected`: record connection failure, exit driver.
//! - `ObservedAddress`: handled by the joiner driver inbox —
//!   `set_own_addr` / `update_location`.
//! - `ConnectFailed`: emitted by this driver, never received by it.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;

use either::Either;
use freenet_stdlib::prelude::*;
use tokio::sync::mpsc;
use tokio::time::Instant;

use crate::message::{NetMessage, NetMessageV1, NodeEvent, Transaction};
use crate::node::{OpManager, WaiterReply};
use crate::operations::OpError;
use crate::ring::{ConnectionFailureReason, Location, ObservedAddrOutcome, PeerKeyLocation};
use crate::tracing::NetEventLog;
use crate::util::time_source::TimeSource;

use super::{
    ConnectMsg, ConnectRequest, DEFAULT_UPHILL_BUDGET, ForwardAttempt, RejectReason, RelayEnv,
    RelayState, dispatch_expect_connection_from,
};

// ─── Relay CONNECT scaffolding ───────────────────────────────────────
//
// Counters and RAII guard for `start_relay_connect`.

/// Test-only counter incremented every time a relay-CONNECT driver is
/// spawned. Used by test_relay_driver_calls_per_op-style guards to
/// confirm the dispatch site actually routed a fresh inbound Request
/// through the driver vs. the legacy
/// `handle_op_request` path.
#[cfg(any(test, feature = "testing"))]
#[allow(dead_code)]
pub static RELAY_CONNECT_DRIVER_CALL_COUNT: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Number of relay-CONNECT driver tasks currently executing.
/// Incremented on spawn, decremented on completion.
#[allow(dead_code)]
pub static RELAY_CONNECT_INFLIGHT: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Lifetime count of relay-CONNECT driver spawns. Paired with
/// `RELAY_CONNECT_COMPLETED_TOTAL`.
#[allow(dead_code)]
pub static RELAY_CONNECT_SPAWNED_TOTAL: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Lifetime count of relay-CONNECT driver completions.
#[allow(dead_code)]
pub static RELAY_CONNECT_COMPLETED_TOTAL: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Lifetime count of relay-CONNECT spawns rejected by the dedup gate
/// because a driver for the same `incoming_tx` was already active on
/// this node.
#[allow(dead_code)]
pub static RELAY_CONNECT_DEDUP_REJECTS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// RAII guard that decrements `RELAY_CONNECT_INFLIGHT`, bumps
/// `RELAY_CONNECT_COMPLETED_TOTAL`, and removes the driver's
/// `incoming_tx` from `active_relay_connect_txs` on drop. Mirrors
/// `RelaySubscribeInflightGuard` / `RelayInflightGuard` patterns for
/// the other relay drivers.
pub(crate) struct RelayConnectInflightGuard {
    pub(crate) op_manager: std::sync::Arc<OpManager>,
    pub(crate) incoming_tx: Transaction,
}

impl Drop for RelayConnectInflightGuard {
    fn drop(&mut self) {
        self.op_manager
            .active_relay_connect_txs
            .remove(&self.incoming_tx);
        RELAY_CONNECT_INFLIGHT.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        RELAY_CONNECT_COMPLETED_TOTAL.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

/// Why a client-initiated CONNECT was issued, where that changes what the
/// driver does with an acceptance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClientConnectKind {
    /// Ring acquisition through existing ring neighbors (`Ring::acquire_new`).
    Standard,
    /// Initial gateway join or cached-peer fast-reconnect (`join_ring_request`),
    /// where the first hop may not be in `connection_manager` or
    /// `configured_gateways` and must be registered for unconnected outbound dialing.
    Bootstrap,
    /// Route-to-self nearest-neighbor lattice probe (`Ring::connection_maintenance`),
    /// issued in scheduler `generation`: an acceptor that is not a lattice edge
    /// is reported as a probe miss for that generation
    /// (`ConnectionManager::record_lattice_probe_result`, #5814).
    LatticeProbe { generation: u64 },
}

/// Drive a client-initiated CONNECT to completion.
///
/// Replaces the legacy `send_gateway_connect` + `process_message`
/// joiner state machine for the originator. Returns when the joiner
/// has accumulated `target_connections` accepted peers, the gateway
/// rejects, or the bypass receiver closes.
///
/// `gateway_addr` is the first-hop target — for client-initiated
/// CONNECT, the gateway is always the first hop. The driver uses
/// `gateway_addr` as both the initial Request destination and the
/// upstream target for `ConnectFailed` re-route signalling. If a
/// future caller introduces a non-gateway first hop, split this
/// parameter into `first_hop_addr` and `gateway_addr` (legacy
/// `get_next_hop_addr()` returned the first hop, not the gateway).
///
/// `overall_timeout`, when supplied, bounds the driver's lifetime
/// internally — exceeding it causes a graceful exit through the
/// normal `release_pending_op_slot` cleanup. Use this in preference
/// to wrapping the future in `tokio::time::timeout`, which would
/// cancel the future mid-flight and leak the
/// `pending_op_results` slot until the 60s sweep (#3100).
///
/// `tx` is supplied by the caller so the joiner-side transaction id
/// can be registered with `LiveTransactionTracker` before the driver
/// task is spawned. Allocating tx inside the driver would race the
/// caller's `add_transaction` registration against the first inbound
/// Response, which can arrive before the spawn completes on a busy
/// runtime.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn start_client_connect(
    tx: Transaction,
    gateway: PeerKeyLocation,
    gateway_addr: SocketAddr,
    op_manager: &OpManager,
    own: PeerKeyLocation,
    desired_location: Location,
    overall_timeout: Option<std::time::Duration>,
    kind: ClientConnectKind,
) -> Result<(), OpError> {
    start_client_connect_counted(
        tx,
        gateway,
        gateway_addr,
        op_manager,
        own,
        desired_location,
        None,
        overall_timeout,
        kind,
    )
    .await
    .map(|_| ())
}

/// RAII guard for a bootstrap/cached-peer client CONNECT target peer entry.
///
/// Registers `(tx, gateway)` only for [`ClientConnectKind::Bootstrap`] so
/// `Ring::acquire_new` cannot auto-dial and re-promote a just-pruned ring peer,
/// and guarantees removal on normal exit, error return, timeout, or task
/// cancellation. Pending reservation cleanup is owned by `join_ring_request_inner`
/// via a monotonic reservation token so overlapping rounds never wipe each other.
struct ClientConnectCleanupGuard<'a> {
    op_manager: &'a OpManager,
    registered_tx: Option<Transaction>,
}

impl<'a> ClientConnectCleanupGuard<'a> {
    fn new(
        op_manager: &'a OpManager,
        tx: Transaction,
        gateway: PeerKeyLocation,
        kind: ClientConnectKind,
    ) -> Self {
        let registered_tx = if kind == ClientConnectKind::Bootstrap {
            op_manager.register_target_peer(tx, gateway);
            Some(tx)
        } else {
            None
        };
        Self {
            op_manager,
            registered_tx,
        }
    }
}

impl Drop for ClientConnectCleanupGuard<'_> {
    fn drop(&mut self) {
        if let Some(tx) = self.registered_tx {
            self.op_manager.unregister_target_peer(&tx);
        }
    }
}

/// [`start_client_connect`], returning how many acceptors the CONNECT
/// connected.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn start_client_connect_counted(
    tx: Transaction,
    gateway: PeerKeyLocation,
    gateway_addr: SocketAddr,
    op_manager: &OpManager,
    own: PeerKeyLocation,
    desired_location: Location,
    round_cancel: Option<tokio_util::sync::CancellationToken>,
    overall_timeout: Option<std::time::Duration>,
    kind: ClientConnectKind,
) -> Result<usize, OpError> {
    // Count this CONNECT toward the connection_maintenance acquisition throttle.
    // `start_client_connect` is the single entry for every *self-initiated*
    // (originator) CONNECT (ring acquisition `Ring::acquire_new` and gateway
    // joins `join_ring_request`), so registering once here keeps the throttle's
    // storm-safety cap honest across all of them. Relayed CONNECTs go through
    // `start_relay_connect` and are deliberately NOT counted (#4348). Registered
    // before the first send below so it precedes any reply or completion.
    op_manager.ring.live_tx_tracker.register_acquisition(tx);
    // Record our own originated CONNECT tx so a reflected `ConnectMsg::Request`
    // for `tx` is rejected immediately without spawning a relay driver that
    // would call `release_pending_op_slot(tx)` and abort our live join (#6512).
    op_manager
        .recent_relay_connect_requests
        .record(tx, op_manager.ring.time_source.now());

    // Snapshot whether the joiner knows its own external address before
    // contacting the gateway. Mirrors legacy `JoinerState`'s
    // `started_without_address` field at connect.rs:1162. Used at the
    // completion debug-assert below to catch transport-layer regressions
    // where `ObservedAddress` is never delivered (e.g. if the transport
    // prematurely fills in the joiner's address, preventing emission).
    let started_without_address = op_manager.ring.connection_manager.get_own_addr().is_none();
    let ttl = op_manager
        .ring
        .max_hops_to_live
        .max(1)
        .min(u8::MAX as usize) as u8;
    let target_connections = op_manager.ring.connection_manager.min_connections;

    let failed_addrs = op_manager.ring.connection_manager.recently_failed_addrs();
    let connected_addrs = op_manager.ring.connection_manager.connected_peer_addrs();
    tracing::debug!(
        failed = failed_addrs.len(),
        connected = connected_addrs.len(),
        "pre-populating bloom filter with excluded peer addresses"
    );
    let mut exclude_addrs = failed_addrs;
    exclude_addrs.extend(connected_addrs);

    let request_msg = super::prepare_join_request(
        tx,
        &own,
        &gateway,
        desired_location,
        ttl,
        &exclude_addrs,
        op_manager
            .ring
            .connection_manager
            .native_connect()
            .readiness(),
    );
    // The offer this request carries, against which a response's QUIC-native
    // decision is judged.
    let sent_offer = match &request_msg {
        ConnectMsg::Request { payload, .. } => payload.native_offer,
        ConnectMsg::Response { .. }
        | ConnectMsg::ObservedAddress { .. }
        | ConnectMsg::Rejected { .. }
        | ConnectMsg::ConnectFailed { .. } => None,
    };

    if let Some(event) = NetEventLog::connect_request_sent(
        &tx,
        &op_manager.ring,
        desired_location,
        own,
        gateway.clone(),
        ttl,
        true, // is_initial
    ) {
        op_manager.ring.register_events(Either::Left(event)).await;
    }

    tracing::debug!(
        gateway = %gateway.pub_key(),
        tx = %tx,
        target_connections,
        ttl,
        "Initiating gateway connect"
    );

    let _cleanup_guard = ClientConnectCleanupGuard::new(op_manager, tx, gateway.clone(), kind);
    let mut ctx = op_manager.op_ctx(tx);
    let capacity = compute_reply_capacity(target_connections);
    let receiver = match ctx
        .send_to_and_collect_replies(
            gateway_addr,
            NetMessage::V1(NetMessageV1::Connect(request_msg)),
            capacity,
        )
        .await
    {
        Ok(rx) => rx,
        Err(e) => {
            // Slot was never inserted into pending_op_results on this failure
            // path (send_to_and_collect_replies fails before insertion).
            // `_cleanup_guard` unregisters any Bootstrap target peer on drop,
            // and `join_ring_request_inner`'s token guard releases its own
            // pending reservation without touching an established ring peer.
            return Err(e);
        }
    };

    let mut connected = 0;
    let inner = drive_client_connect(
        tx,
        gateway,
        gateway_addr,
        desired_location,
        target_connections,
        started_without_address,
        receiver,
        round_cancel,
        op_manager,
        kind,
        sent_offer,
        &mut connected,
    );

    let outcome = match overall_timeout {
        Some(timeout) => match tokio::time::timeout(timeout, inner).await {
            Ok(result) => result,
            Err(_) => {
                tracing::debug!(
                    %tx,
                    timeout_ms = timeout.as_millis(),
                    "connect driver: overall timeout fired; exiting gracefully"
                );
                Ok(ClientConnectEnd::Finished)
            }
        },
        None => inner.await,
    };
    let outcome = outcome.map(|_| connected);

    op_manager.release_pending_op_slot(tx).await;
    outcome
}

/// Bootstrapping CONNECTs through `gateway_addr` went without the
/// `ObservedAddress` a live gateway sends as soon as it has the request, past
/// `GATEWAY_ANSWER_DEADLINE`, for `SILENT_ROUNDS_BEFORE_REDIAL` rounds in a
/// row (#5858). The gateway has
/// most likely dropped this transport as a zombie, and with no close message
/// in the protocol every later CONNECT on it would vanish too. Drop our end so
/// the next round dials the gateway afresh (a fresh intro on the gateway's
/// side resets a stale session, so this is safe even if the link was alive).
/// Never drops a ring connection.
///
/// Waits (bounded) for the event loop to handle the drop. The next round's
/// CONNECT goes out on the op-execution channel, which the event loop can
/// otherwise serve first, sending it over the link about to be dropped.
///
/// Returns false if the drop could not be queued, so the caller can undo the
/// redial it recorded.
async fn drop_dead_gateway_link(
    op_manager: &OpManager,
    tx: Transaction,
    gateway_addr: SocketAddr,
) -> bool {
    if op_manager.ring.connection_manager.is_in_ring(gateway_addr) {
        return true;
    }
    tracing::info!(
        %tx,
        gateway = %gateway_addr,
        "connect driver: gateway did not answer bootstrapping CONNECTs; dropping the link to redial"
    );
    let (done, mut dropped) = mpsc::channel(1);
    if let Err(e) = op_manager.try_notify_node_event(NodeEvent::DropStaleGatewayLink {
        addr: gateway_addr,
        done,
    }) {
        tracing::warn!(
            %tx,
            gateway = %gateway_addr,
            error = %e,
            "connect driver: could not queue drop of a dead gateway link; next round reuses it"
        );
        return false;
    }
    if tokio::time::timeout(STALE_LINK_DROP_WAIT, dropped.recv())
        .await
        .is_err()
    {
        tracing::debug!(
            %tx,
            gateway = %gateway_addr,
            "connect driver: dead gateway link drop not confirmed in time; continuing"
        );
    }
    true
}

/// Bound on waiting for the event loop to drop a dead gateway link.
const STALE_LINK_DROP_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

/// Inner driver loop. Drains `receiver` until `target_connections`
/// acceptors are connected, a Rejected arrives (after which the dials already
/// started are still finished), or the transaction ends. `connected_dials`
/// counts the acceptors connected, as they connect, so a caller that cuts
/// the driver short still has it.
#[allow(clippy::too_many_arguments)]
async fn drive_client_connect(
    tx: Transaction,
    gateway: PeerKeyLocation,
    gateway_addr: SocketAddr,
    desired_location: Location,
    target_connections: usize,
    started_without_address: bool,
    mut receiver: mpsc::Receiver<WaiterReply>,
    round_cancel: Option<tokio_util::sync::CancellationToken>,
    op_manager: &OpManager,
    kind: ClientConnectKind,
    sent_offer: Option<super::native::NativeOffer>,
    connected_dials: &mut usize,
) -> Result<ClientConnectEnd, OpError> {
    use futures::StreamExt;
    use futures::stream::FuturesUnordered;
    use std::collections::HashSet;

    use super::bootstrap::{
        AcceptorDialQueue, GATEWAY_ANSWER_DEADLINE, MAX_CONCURRENT_ACCEPTOR_DIALS, Offer,
        acceptor_limit,
    };

    let mut accepted: HashSet<PeerKeyLocation> = HashSet::with_capacity(target_connections);
    // Acceptors that decided `Native`, which this node cannot dial: each is
    // counted and handled once (dialled over UDP at its fallback time, or
    // reported upstream), whatever duplicates arrive. The
    // acceptor in a response is named by whoever sent it, so this holds at
    // most `refused_native_cap` (the most acceptors this CONNECT takes);
    // further `Native` responses are dropped unanswered and counted, so a
    // misbehaving relay cannot grow it or the `ConnectFailed` traffic.
    let refused_native_cap = acceptor_limit(target_connections);
    let mut refused_native: HashSet<PeerKeyLocation> = HashSet::new();
    // Acceptors that decided `Native` and that this node dials native, taken
    // out when their dial starts (`start_dials!`). A subset of `accepted`, so it stays
    // within `acceptor_limit`.
    let mut native_acceptors: HashSet<PeerKeyLocation> = HashSet::new();
    // Acceptors that decided UDP for a pair in the control arm
    // (`native::joiner_in_control`), taken out when their dial ends. A subset
    // of `accepted`, like `native_acceptors`.
    let mut control_acceptors: HashSet<PeerKeyLocation> = HashSet::new();
    // `connected_dials`: acceptors actually connected. `accepted` also holds
    // acceptors still queued or being dialled, so it cannot decide that the
    // target is reached.
    // A gateway join sent with no ring connection (#5858), decided once for
    // this transaction. It collects replies to its TTL like any CONNECT (live
    // replies are often slow), but dials concurrently and checks that the
    // gateway is there.
    let bootstrapping = matches!(
        kind,
        ClientConnectKind::Standard | ClientConnectKind::Bootstrap
    ) && op_manager.ring.connection_manager.connection_count() == 0;
    let (has_round_cancel, round_cancel) = match round_cancel {
        Some(token) => (true, token),
        None => (false, tokio_util::sync::CancellationToken::new()),
    };
    // The gateway sends `ObservedAddress` as soon as it has the request, but
    // only while this peer's address is unknown; otherwise any reply shows
    // the gateway is there, and silence proves nothing. A join still waiting
    // for it at the deadline counts as silent toward redialling the link,
    // and keeps collecting.
    // Only through a configured gateway: a cached-peer reconnect is also a
    // Standard join at zero connections, but its first hop is no gateway.
    let started = Instant::now();
    let mut heard_gateway = false;
    // The first relay sends exactly one `ObservedAddress` per CONNECT, so only
    // the first one is acted on; repeats would otherwise let any sender keep
    // rewriting this node's own address until the TTL.
    let mut applied_observed_address = false;
    let through_gateway = op_manager
        .configured_gateways
        .iter()
        .any(|gw| gw.socket_addr() == Some(gateway_addr));
    let mut answer_deadline = (bootstrapping && started_without_address && through_gateway)
        .then(|| started + GATEWAY_ANSWER_DEADLINE);
    // Reply collection ends on a Rejected, the TTL, or the waiter closing, but
    // acceptors already taken are still dialled to the end (bounded by
    // `DIAL_DRAIN_LIMIT`): a failed punch still gets its ConnectFailed, a
    // queued acceptor still gets its ConnectPeer, and a successful one is not
    // counted against the gateway.
    let mut collection_end: Option<(CollectionEnd, Instant)> = None;
    // Acceptors connected when a Rejected arrived: only a dial still in flight
    // then can spare the gateway its backoff.
    let mut connected_at_reject: usize = 0;
    // While bootstrapping, acceptors are dialled concurrently (bounded), so
    // one unreachable acceptor cannot hold the next one past its hole-punch
    // window (#5858). A peer that already has a connection keeps dialling
    // one at a time, as before.
    // Each acceptor carries when its Response arrived, so the dial can
    // report how long it waited in the queue (telemetry).
    let mut dial_queue: AcceptorDialQueue<(PeerKeyLocation, Instant)> = AcceptorDialQueue::new(
        if bootstrapping {
            MAX_CONCURRENT_ACCEPTOR_DIALS
        } else {
            1
        },
        acceptor_limit(target_connections),
    );
    let mut dials = FuturesUnordered::new();
    // Starts the dial to `$first`, an acceptor a dial slot was just taken for,
    // as `plan_acceptor_dial` says. A UDP dial planned for later frees the
    // slot at once (it waits outside the queue), so the next queued acceptor
    // is started too, and so on.
    macro_rules! start_dials {
        ($first:expr) => {{
            let mut next: Option<(PeerKeyLocation, Instant)> = $first;
            while let Some((acceptor, answered_at)) = next.take() {
                let window = if native_acceptors.remove(&acceptor) {
                    crate::transport::native_setup_window(
                        acceptor.pub_key(),
                        &op_manager.ring.connection_manager.pub_key,
                    )
                    .or(Some(std::time::Duration::ZERO))
                } else {
                    None
                };
                match plan_acceptor_dial(answered_at, window, Instant::now()) {
                    AcceptorDialPlan::Now(transport) => {
                        // Test-only: a UDP dial beside the native one, at once.
                        #[cfg(any(test, feature = "testing"))]
                        if transport.is_native() {
                            if let Some(addr) = acceptor.socket_addr().filter(|addr| {
                                super::native_wire_trace::udp_beside_forced(*addr, false)
                            }) {
                                dials.push(futures::future::Either::Right(udp_fallback_dial(
                                    op_manager.clone(),
                                    tx,
                                    acceptor.clone(),
                                    addr,
                                    Instant::now(),
                                    None,
                                )));
                            }
                        }
                        dials.push(futures::future::Either::Left(
                            begin_acceptor_dial(op_manager, tx, acceptor, answered_at, transport)
                                .await?,
                        ));
                    }
                    AcceptorDialPlan::UdpAt(at) => {
                        let acceptor_addr =
                            acceptor.socket_addr().ok_or(OpError::UnexpectedOpState)?;
                        tracing::info!(
                            tx = %tx,
                            acceptor = %acceptor_addr,
                            queued_ms = answered_at.elapsed().as_millis(),
                            "connect driver: too late for this acceptor's QUIC-native setup; \
                             dialling UDP"
                        );
                        dials.push(futures::future::Either::Right(udp_fallback_dial(
                            op_manager.clone(),
                            tx,
                            acceptor,
                            acceptor_addr,
                            at,
                            None,
                        )));
                        next = dial_queue.finish();
                    }
                }
            }
        }};
    }

    loop {
        if collection_end.is_none() && should_exit_for_ttl(&tx) {
            tracing::debug!(
                %tx,
                accepted = accepted.len(),
                refused_native = refused_native.len(),
                target_connections,
                "connect driver: transaction timed out; finishing started dials"
            );
            collection_end = Some((CollectionEnd::Ended, Instant::now()));
        }
        if collection_end.is_some() {
            // No more gateway answers are expected; a CONNECT ending is not
            // a gateway's silence.
            answer_deadline = None;
        }
        if answer_deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            answer_deadline = None;
            let redial = op_manager.bootstrap_pacer.lock().gateway_silent(
                gateway_addr,
                started,
                Instant::now(),
            );
            if redial && !drop_dead_gateway_link(op_manager, tx, gateway_addr).await {
                // Not dropped: let the next silent join try again rather
                // than wait out the redial interval for a redial that never
                // happened.
                op_manager
                    .bootstrap_pacer
                    .lock()
                    .redial_not_sent(gateway_addr);
            }
        }
        if let Some((end, since)) = collection_end {
            // A UDP dial waiting for its fallback time holds no slot, so the
            // queue alone does not say the dials are done.
            if (!dial_queue.busy() && dials.is_empty())
                || Instant::now() >= since + DIAL_DRAIN_LIMIT
            {
                // Gateway rotation backoff (2c). A peer with a connection is
                // always rotated, as before #5858; a bootstrapping one is
                // spared only if a dial still in flight at the Rejected
                // connected.
                let spared = bootstrapping && *connected_dials > connected_at_reject;
                // The gateway refused, whichever address it was asked at.
                let gateway_addrs = crate::operations::bootstrap::addresses_of_same_gateway(
                    &op_manager.configured_gateways,
                    gateway_addr,
                );
                // Overlapping bootstrap CONNECTs already in flight when the
                // gateway was backed off add nothing: the backoff escalates
                // once per rejection of a CONNECT sent after it, as with
                // one round at a time.
                if end == CollectionEnd::Rejected
                    && !spared
                    && (!bootstrapping
                        || op_manager.bootstrap_pacer.lock().gateway_rejected(
                            gateway_addrs[0],
                            started,
                            Instant::now(),
                        ))
                {
                    let mut backoff = op_manager.gateway_backoff.lock();
                    for addr in gateway_addrs {
                        backoff.record_failure(addr);
                    }
                }
                return Ok(ClientConnectEnd::Finished);
            }
        }

        // Poll the receiver with a periodic timeout so the loop can
        // re-evaluate `tx.timed_out()` even when no replies are
        // arriving. Without this the driver would hang on `recv` for
        // indefinitely-long periods after the gateway has stopped
        // sending Responses (e.g. when target_connections exceeds the
        // reachable network).
        const RECV_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(500);
        let event = if let Some((_, since)) = collection_end {
            // Collection is over; only the taken acceptors' dials are left.
            match tokio::time::timeout_at(since + DIAL_DRAIN_LIMIT, dials.next()).await {
                Ok(dial) => DriverEvent::Dial(dial),
                Err(_) => continue,
            }
        } else {
            crate::deterministic_select! {
                reply = tokio::time::timeout(RECV_POLL_INTERVAL, receiver.recv()) => DriverEvent::Reply(reply),
                dial = dials.next(), if !dials.is_empty() => DriverEvent::Dial(dial),
                _ = round_cancel.cancelled(), if has_round_cancel => DriverEvent::RoundCancelled,
            }
        };
        let reply = match event {
            DriverEvent::Reply(reply) => reply,
            DriverEvent::RoundCancelled => {
                tracing::debug!(
                    %tx,
                    gateway = %gateway_addr,
                    "connect driver: bootstrap round cancelled; finishing started dials"
                );
                collection_end = Some((CollectionEnd::Ended, Instant::now()));
                continue;
            }
            DriverEvent::Dial(None) => continue,
            DriverEvent::Dial(Some(AcceptorDial {
                acceptor,
                acceptor_addr,
                result,
                transport,
                answered_at,
                holds_slot,
                after_native,
            })) => {
                // The decided UDP dial of a control pair ends here. Only an
                // acceptor that decided UDP is in `control_acceptors`, so the UDP
                // dial after a failed native setup (the rescue) is never in an
                // arm. A dial with no result (it could not start, or its
                // callback closed) is not counted.
                if let (true, Some(result)) = (control_acceptors.remove(&acceptor), &result) {
                    crate::transport::TRANSPORT_METRICS.record_connect_arm(
                        crate::transport::ConnectArm::Control,
                        crate::transport::NativeConnectSide::Joiner,
                        result.is_ok(),
                    );
                }
                // A native dial that failed is followed by a UDP dial to the
                // same acceptor, before anything counts it as failed: until
                // UDP is removed a failed native setup must never cost the
                // join. The UDP dial starts `NATIVE_FALLBACK_AFTER` after the
                // response arrived, when the acceptor starts its own
                // (`dispatch_expect_connection_from`), so the two hole punches
                // overlap. It waits outside the dial queue: the slot goes to
                // the next acceptor at once, whose own punch window is already
                // running. So a joiner can have more dials in flight than the
                // queue allows: the queue's own, plus these fallbacks, plus
                // the UDP dials to acceptors whose `Native` decision it
                // refused (at most `refused_native_cap`, also outside the
                // queue). A rescue is counted when
                // that UDP dial connects after a path failure (below).
                if transport.is_native() && !matches!(result, Some(Ok(_))) {
                    tracing::info!(
                        tx = %tx,
                        acceptor = %acceptor_addr,
                        "connect driver: QUIC-native setup failed; dialling UDP"
                    );
                    dials.push(futures::future::Either::Right(udp_fallback_dial(
                        op_manager.clone(),
                        tx,
                        acceptor,
                        acceptor_addr,
                        answered_at + crate::transport::NATIVE_FALLBACK_AFTER,
                        Some(native_path_failed(&result)),
                    )));
                    start_dials!(dial_queue.finish());
                    continue;
                }
                if let Some(path_failed) = after_native {
                    let connected = matches!(result, Some(Ok(_)));
                    if connected {
                        crate::transport::TRANSPORT_METRICS
                            .record_connect_native_fallback_connected(
                                crate::transport::NativeConnectSide::Joiner,
                            );
                    }
                    if connected && path_failed {
                        crate::transport::TRANSPORT_METRICS.record_connect_native_rescued_by_udp(
                            crate::transport::NativeConnectSide::Joiner,
                        );
                    }
                    #[cfg(any(test, feature = "testing"))]
                    super::native_wire_trace::record_at(
                        acceptor_addr,
                        super::native_wire_trace::NativeWireEvent::UdpFallbackEnded {
                            own: op_manager.ring.connection_manager.get_own_addr(),
                            peer: acceptor_addr,
                            connected,
                            path_failed,
                        },
                    );
                }
                if holds_slot {
                    start_dials!(dial_queue.finish());
                }
                // The address the connection was made to, which can differ from
                // the advertised one when an existing transport is reused.
                let (hole_punch_ok, connected_addr) = match result {
                    Some(Ok((peer_id, _remaining))) => {
                        tracing::info!(
                            %peer_id,
                            tx = %tx,
                            elapsed_ms = tx.elapsed().as_millis(),
                            "connect driver: joined peer"
                        );
                        // `record_acceptor_outcome` accepts a
                        // `tokio::time::Instant` because the
                        // `ConnectionManager` stores acceptor stats as
                        // tokio Instants throughout (see
                        // `connection_manager.rs:28` use). Tokio's
                        // `start_paused(true)` runtime (used by the
                        // simulation harness) keeps tokio time
                        // deterministic, so this is DST-safe. Routing
                        // this through `TimeSource` would require
                        // changing `ConnectionManager`'s public API —
                        // out of scope for this slice.
                        let now = tokio::time::Instant::now();
                        op_manager.ring.connection_manager.record_acceptor_outcome(
                            acceptor_addr,
                            true,
                            now,
                        );
                        (true, peer_id)
                    }
                    Some(Err(_)) => {
                        tracing::warn!(
                            tx = %tx,
                            elapsed_ms = tx.elapsed().as_millis(),
                            "connect driver: ConnectPeer failed"
                        );
                        (false, acceptor_addr)
                    }
                    None => {
                        tracing::warn!(
                            tx = %tx,
                            acceptor = %acceptor,
                            "connect driver: ConnectPeer callback closed without result"
                        );
                        (false, acceptor_addr)
                    }
                };

                // Lattice-probe result (#5814). The route-to-self probe aims at
                // the nearest UNCONNECTED peer (and near-terminus relays may also
                // accept). If an acceptor neither fills nor tightens a lattice
                // side, that is evidence the side is tight: report a miss, and
                // once both sides have missed the scheduler sleeps until the
                // lattice changes or its re-check, instead of probing every
                // tau_max and keeping a non-lattice link each time. Classified
                // before the failure branch below can `continue`: at
                // max_connections our own cap refuses a non-lattice acceptor,
                // which arrives here as a failure, but the probe did land there
                // (otherwise a peer at max would never sleep). A lattice edge
                // that could not be connected is reported as a failed hit, so
                // the scheduler re-checks on its retry ladder. An established link
                // is kept: dropping it would leave it dead on the far end until
                // its idle timeout, since the transport has no close message.
                if let ClientConnectKind::LatticeProbe { generation } = kind {
                    let cm = &op_manager.ring.connection_manager;
                    if cm.record_lattice_probe_result(
                        Location::from_address(&connected_addr),
                        connected_addr,
                        generation,
                        hole_punch_ok,
                        cm.at_max_connections(),
                    ) {
                        tracing::debug!(
                            tx = %tx,
                            acceptor = %acceptor_addr,
                            generation,
                            "connect driver: lattice probe found no closer neighbor"
                        );
                    }
                }

                if !hole_punch_ok {
                    accepted.remove(&acceptor);
                    if collection_end.is_some() {
                        // Nobody reads replies any more: a re-route would
                        // only reserve a new acceptor for nothing, and with
                        // the gateway pruned it would start a fresh handshake
                        // outside the pacer for a dead transaction.
                        continue;
                    }
                    let failed_msg = ConnectMsg::ConnectFailed {
                        id: tx,
                        failed_acceptor_addr: acceptor_addr,
                    };
                    tracing::info!(
                        tx = %tx,
                        failed_acceptor = %acceptor_addr,
                        gateway = %gateway_addr,
                        "connect driver: sending ConnectFailed to gateway for re-routing"
                    );
                    // Legacy `network_bridge.send().await?` on this path
                    // would unwind the whole Response handler. The driver
                    // logs and continues instead so other in-flight
                    // replies still drain — the upstream re-route path is
                    // best-effort regardless. If the event loop is wedged
                    // the channel.recv() below also returns None and the
                    // driver exits benignly.
                    if let Err(e) = op_manager
                        .notify_node_event(NodeEvent::SendNetMessage {
                            target: gateway_addr,
                            msg: Box::new(NetMessage::V1(NetMessageV1::Connect(failed_msg))),
                        })
                        .await
                    {
                        tracing::warn!(
                            tx = %tx,
                            error = %e,
                            "connect driver: failed to emit ConnectFailed"
                        );
                    }
                    continue;
                }

                *connected_dials += 1;
                if *connected_dials >= target_connections {
                    // INVARIANT (mirrors legacy JoinerState::register_acceptance
                    // at connect.rs:1352-1359): if the joiner started without
                    // knowing its external address, ObservedAddress must have
                    // landed by the time CONNECT completes. Catches transport-
                    // layer regressions where ObservedAddress is never emitted
                    // (e.g. transport prematurely fills the joiner's address).
                    debug_assert!(
                        !started_without_address
                            || applied_observed_address
                            || op_manager.ring.connection_manager.get_own_addr().is_some(),
                        "BUG: Connect completed but joiner never received ObservedAddress. \
                         This indicates the transport layer may have prematurely filled in \
                         the joiner's address, preventing ObservedAddress emission."
                    );
                    op_manager
                        .ring
                        .connection_manager
                        .reset_connect_jitter_failures();
                    {
                        let mut backoff = op_manager.gateway_backoff.lock();
                        for addr in crate::operations::bootstrap::addresses_of_same_gateway(
                            &op_manager.configured_gateways,
                            gateway_addr,
                        ) {
                            backoff.record_success(addr);
                        }
                    }
                    op_manager.ring.record_connection_success(desired_location);
                    tracing::info!(
                        tx = %tx,
                        accepted = accepted.len(),
                        refused_native = refused_native.len(),
                        target_connections,
                        "connect driver: target reached, completing"
                    );
                    return Ok(ClientConnectEnd::Finished);
                }
                continue;
            }
        };
        let msg = match reply {
            // For relays only: this node is where the request started.
            Ok(Some(WaiterReply::UpstreamConnectFailed { .. })) => continue,
            Ok(Some(WaiterReply::Reply(msg))) => {
                let first_answer = !heard_gateway
                    && (!started_without_address
                        || matches!(
                            &msg,
                            NetMessage::V1(NetMessageV1::Connect(
                                ConnectMsg::ObservedAddress { .. }
                            ))
                        ));
                if bootstrapping && first_answer {
                    heard_gateway = true;
                    answer_deadline = None;
                    op_manager
                        .bootstrap_pacer
                        .lock()
                        .gateway_answered(gateway_addr, Instant::now());
                }
                msg
            }
            Ok(Some(WaiterReply::PeerDisconnected { peer })) => {
                // The gateway we sent the CONNECT Request to was pruned
                // mid-flight (#4313). No further Responses will arrive on
                // this waiter; end collection with whatever was accepted.
                tracing::debug!(
                    %tx,
                    %peer,
                    accepted = accepted.len(),
                    refused_native = refused_native.len(),
                    "connect driver: gateway disconnected mid-connect; ending reply collection"
                );
                collection_end = Some((CollectionEnd::Ended, Instant::now()));
                continue;
            }
            Ok(None) => {
                tracing::debug!(
                    tx = %tx,
                    accepted = accepted.len(),
                    refused_native = refused_native.len(),
                    target_connections,
                    gateway = %gateway.pub_key(),
                    "connect driver: receiver closed"
                );
                collection_end = Some((CollectionEnd::Ended, Instant::now()));
                continue;
            }
            Err(_) => continue,
        };

        let connect_msg = match msg {
            NetMessage::V1(NetMessageV1::Connect(c)) => c,
            other => {
                tracing::warn!(
                    tx = %tx,
                    "connect driver received unexpected message kind: {}",
                    other
                );
                continue;
            }
        };

        match connect_msg {
            ConnectMsg::Response { payload, .. } => {
                if let Some(event) = NetEventLog::connect_response_received(
                    &tx,
                    &op_manager.ring,
                    payload.acceptor.clone(),
                ) {
                    op_manager.ring.register_events(Either::Left(event)).await;
                }

                if payload.acceptor.socket_addr().is_none() {
                    tracing::warn!(
                        tx = %tx,
                        "connect driver: acceptor missing socket_addr; skipping"
                    );
                    continue;
                }

                // A joiner standing in for a release below the floor sends no
                // offer, so its responses carry no decision by design; only an
                // at-floor joiner's missing decision is the fallback the trace
                // counts.
                #[cfg(any(test, feature = "testing"))]
                if let Some(addr) = payload
                    .acceptor
                    .socket_addr()
                    .filter(|_| !op_manager.ring.connection_manager.native_wire().pre_floor)
                {
                    super::wire::sim_trace::record_at(
                        addr,
                        super::wire::sim_trace::NativeWireEvent::JoinerResponse {
                            with_decision: payload.native_decision.is_some(),
                        },
                    );
                }
                if accepted.contains(&payload.acceptor)
                    || refused_native.contains(&payload.acceptor)
                {
                    // Duplicate acceptor — ignore.
                    continue;
                }

                // `None` and `Udp` dial UDP as today; `Native` dials native
                // when this node offered and can still dial. A `Native` this
                // node cannot honour is counted by why. When the node offered
                // and has since lost native (its endpoint went down), it dials
                // the acceptor over UDP at the time the acceptor's own
                // fallback starts, so the punches overlap
                // (`native::refused_decision_plan`). A `Native` that answered
                // no offer is reported upstream as `ConnectFailed` like a
                // failed punch, so the relay marks the acceptor visited and
                // re-routes.
                let can_dial = op_manager
                    .ring
                    .connection_manager
                    .native_connect()
                    .joiner_can_dial_now();
                let transport = match super::native::joiner_response_action(
                    sent_offer,
                    payload.native_decision,
                    can_dial,
                ) {
                    Ok(transport) => transport,
                    Err(failure) => {
                        if refused_native.len() >= refused_native_cap {
                            crate::transport::metrics::TRANSPORT_METRICS
                                .record_connect_native_decision_over_cap();
                            tracing::debug!(
                                tx = %tx,
                                acceptor = %payload.acceptor,
                                "connect driver: Native response past the refused-acceptor cap; \
                                 dropped"
                            );
                            continue;
                        }
                        crate::transport::metrics::TRANSPORT_METRICS
                            .record_connect_native_decision_failure(failure);
                        refused_native.insert(payload.acceptor.clone());
                        let plan = super::native::refused_decision_plan(failure, Instant::now());
                        if let (
                            super::native::RefusedDecisionPlan::DialUdpAt(at),
                            Some(acceptor_addr),
                        ) = (plan, payload.acceptor.socket_addr())
                        {
                            // The acceptor punches UDP alone when its native
                            // wait ends; dial it at the same time so the two
                            // punches overlap, as after a native dial that
                            // failed. Waits outside the dial queue, as that
                            // fallback does. Not a fallback after a native
                            // attempt (`after_native` None): this node made
                            // none, so the dial is not counted as one.
                            #[cfg(any(test, feature = "testing"))]
                            super::native_wire_trace::record_at(
                                acceptor_addr,
                                super::native_wire_trace::NativeWireEvent::DecisionRefused,
                            );
                            tracing::info!(
                                tx = %tx,
                                acceptor = %payload.acceptor,
                                ?failure,
                                "connect driver: acceptor decided a native connection this node \
                                 cannot set up; dialling UDP at its fallback time"
                            );
                            dials.push(futures::future::Either::Right(udp_fallback_dial(
                                op_manager.clone(),
                                tx,
                                payload.acceptor.clone(),
                                acceptor_addr,
                                at,
                                None,
                            )));
                            continue;
                        }
                        tracing::warn!(
                            tx = %tx,
                            acceptor = %payload.acceptor,
                            ?failure,
                            "connect driver: acceptor decided a native connection this node \
                             cannot set up; reporting it failed"
                        );
                        if collection_end.is_none() {
                            if let Some(failed_acceptor_addr) = payload.acceptor.socket_addr() {
                                let failed_msg = ConnectMsg::ConnectFailed {
                                    id: tx,
                                    failed_acceptor_addr,
                                };
                                if let Err(e) = op_manager
                                    .notify_node_event(NodeEvent::SendNetMessage {
                                        target: gateway_addr,
                                        msg: Box::new(NetMessage::V1(NetMessageV1::Connect(
                                            failed_msg,
                                        ))),
                                    })
                                    .await
                                {
                                    tracing::warn!(
                                        tx = %tx,
                                        error = %e,
                                        "connect driver: failed to emit ConnectFailed"
                                    );
                                }
                            }
                        }
                        continue;
                    }
                };

                let in_control = super::native::joiner_in_control(
                    sent_offer,
                    payload.native_decision,
                    super::native::native_bucket(
                        &op_manager.ring.connection_manager.pub_key,
                        payload.acceptor.pub_key(),
                    ),
                );
                // `accepted` only grows with what the queue takes, so both
                // stay within `acceptor_limit`.
                match dial_queue.offer((payload.acceptor.clone(), Instant::now())) {
                    Offer::Dial((acceptor, answered_at)) => {
                        accepted.insert(acceptor.clone());
                        if transport.is_native() {
                            native_acceptors.insert(acceptor.clone());
                        } else if in_control {
                            control_acceptors.insert(acceptor.clone());
                        }
                        start_dials!(Some((acceptor, answered_at)));
                    }
                    Offer::Queued => {
                        accepted.insert(payload.acceptor.clone());
                        if transport.is_native() {
                            native_acceptors.insert(payload.acceptor.clone());
                        } else if in_control {
                            control_acceptors.insert(payload.acceptor.clone());
                        }
                    }
                    Offer::Refused => {
                        tracing::debug!(
                            tx = %tx,
                            acceptor = %payload.acceptor,
                            "connect driver: acceptor limit reached; ignoring Response"
                        );
                    }
                }
            }
            ConnectMsg::Rejected {
                desired_location: dl,
                ..
            } => {
                tracing::info!(
                    tx = %tx,
                    desired_location = %dl,
                    "connect driver: explicit rejection from relay"
                );
                crate::node::join_failure::record_connect_rejected(
                    op_manager.ring.connection_manager.connection_count() == 0,
                );
                // Under min_connections a Rejected reflects the *acceptor's*
                // capacity (a saturated gateway neighborhood), NOT a property
                // of our desired location `dl`. Stamping the full escalating
                // 30s→600s location backoff on `dl` (which is a jitter of our
                // OWN location) traps late joiners that cluster near the same
                // saturated gateways: every retry routes into the same wall and
                // re-stamps an ever-longer backoff until the node is parked
                // below min for minutes (the bootstrap dead zone).
                //
                // At/above min: keep the full escalating backoff (a Rejected
                // there is a real "stop probing this region" signal).
                //
                // Below min: apply a SHORT, non-escalating backoff instead of
                // the escalating one. This still throttles THIS connect-driver
                // retry cadence (so the joiner stops re-issuing CONNECTs into
                // the saturated neighborhood every fast-tick, bounding the
                // network-wide rejection storm) but never ramps toward the
                // 600s trap, so the under-connected node keeps probing and 2b's
                // widened re-route can find spare capacity. The maintenance
                // loop still bypasses location backoff entirely under min via
                // should_respect_location_backoff(); this is the connect-driver
                // counterpart. Throttled refinement of the #4348 "under-min
                // ignores location backoff" escape. See #4362.
                let current_connections = op_manager.ring.connection_manager.connection_count();
                let min_connections = op_manager.ring.connection_manager.min_connections;
                if current_connections >= min_connections {
                    op_manager
                        .ring
                        .record_connection_failure(dl, ConnectionFailureReason::Rejected);
                } else {
                    op_manager.ring.record_connection_short_reject_backoff(dl);
                    tracing::debug!(
                        tx = %tx,
                        desired_location = %dl,
                        current_connections,
                        min_connections,
                        "connect driver: under min_connections, applying short \
                         non-escalating reject backoff (#4362)"
                    );
                }
                // Gateway rotation backoff: even under min we want the next
                // attempt to advance to a DIFFERENT gateway so we escape the
                // saturated neighborhood (2c). Recorded once the dials already
                // started have finished (top of the loop), and only if none of
                // them connected.
                connected_at_reject = *connected_dials;
                collection_end = Some((CollectionEnd::Rejected, Instant::now()));
                continue;
            }
            ConnectMsg::ObservedAddress { address, .. } if applied_observed_address => {
                tracing::debug!(
                    tx = %tx,
                    observed_address = %address,
                    "connect driver: ignoring repeated ObservedAddress"
                );
            }
            ConnectMsg::ObservedAddress { address, .. } => {
                applied_observed_address = true;
                // The joiner doesn't know its external IP behind NAT;
                // the gateway observes it from the UDP packet source
                // and ships it back. Update both `own_addr` (for
                // diagnostics) and `own_location` (for routing).
                // Only the first ObservedAddress per transaction is applied
                // (see the guard arm above); repeats are ignored.
                let connection_manager = &op_manager.ring.connection_manager;
                // GLOBAL-ADDR-WRITE-OK: production. A real node learning its
                // peer-observed address is exactly what the external_address
                // mirror is for (#4918). A private observation (a gateway
                // behind our own NAT) never displaces a fresh public own_addr
                // (#6378).
                let outcome = connection_manager.apply_observed_address(address);
                match outcome {
                    ObservedAddrOutcome::Applied { location_changed } => tracing::info!(
                        tx = %tx,
                        observed_address = %address,
                        location_changed,
                        location = ?connection_manager.get_stored_location(),
                        "connect driver: updated own_addr from ObservedAddress"
                    ),
                    ObservedAddrOutcome::Ignored => tracing::info!(
                        tx = %tx,
                        observed_address = %address,
                        "connect driver: ignoring ObservedAddress (invalid/unroutable, remote peer/gateway, non-global downgrade, or connected/configured drift guard)"
                    ),
                }
            }
            other @ ConnectMsg::Request { .. } | other @ ConnectMsg::ConnectFailed { .. } => {
                // Bypass at node.rs forwards Response/Rejected/
                // ObservedAddress/ConnectFailed. ConnectFailed is
                // forwarded for the relay driver's inbox — but the
                // joiner driver also subscribes to the same per-tx
                // waiter, so it can receive ConnectFailed too. The
                // joiner emitted ConnectFailed on hole-punch failure
                // (line 398-427 above) and would not normally receive
                // its own emission, but a relay could theoretically
                // bounce it back. Drop with a debug log — joiner-side
                // semantic is "the originator already learned of the
                // failure when it emitted the message".
                //
                // Request is the spawn signal handled by the dispatch
                // gate before reaching the bypass forward; reaching
                // this arm would mean a routing bug.
                tracing::debug!(
                    tx = %tx,
                    "connect driver: ignoring unexpected variant on bypass: {}",
                    other
                );
            }
        }
    }
}

/// Why a client CONNECT stopped collecting replies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CollectionEnd {
    /// A relay rejected the request.
    Rejected,
    /// The TTL passed, the gateway was pruned, or the waiter closed.
    Ended,
}

/// How long a CONNECT that has stopped collecting keeps finishing the dials
/// of acceptors it already took: ten hole-punch deadlines, room for the
/// queued acceptors of a peer that dials one at a time.
///
/// Sized for UDP dials (3 s each). A failed native dial holds its slot until
/// its UDP fallback ends, up to `NATIVE_FALLBACK_AFTER` plus one punch (15 s),
/// so a drain that starts behind one leaves room for about five more UDP
/// dials. Queued native acceptors whose setup is over are dialled over UDP
/// directly (`plan_acceptor_dial`), so a native failure costs that time once
/// per acceptor dialled native, not once per queued acceptor. Acceptors still
/// queued at the limit are not dialled, as for UDP today. Revisit with the
/// first enable step's joiner CONNECT outcomes (#6317) before native goes
/// wider.
pub(crate) const DIAL_DRAIN_LIMIT: std::time::Duration = std::time::Duration::from_secs(
    10 * crate::transport::connection_handler::NAT_TRAVERSAL_DEADLINE.as_secs(),
);

/// How the client CONNECT driver ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClientConnectEnd {
    /// Target reached, transaction expired, rejected, or the waiter closed.
    Finished,
}

/// What woke the client driver.
enum DriverEvent<R, D> {
    Reply(R),
    Dial(Option<D>),
    RoundCancelled,
}

/// The outcome of one acceptor dial started by [`begin_acceptor_dial`].
struct AcceptorDial {
    acceptor: PeerKeyLocation,
    acceptor_addr: SocketAddr,
    result: Option<crate::message::ConnectResult>,
    /// The transport dialled; a failed native dial is retried over UDP.
    transport: super::native::DialTransport,
    /// When the acceptor's response arrived: the joiner's reference point
    /// for its UDP fallback. For a UDP dial to a native acceptor, the
    /// fallback time it was started at.
    answered_at: Instant,
    /// Whether this dial holds a slot in the dial queue. A UDP dial to a
    /// native acceptor waits for the fallback time outside the queue.
    holds_slot: bool,
    /// `Some` for the UDP dial after a failed native setup: its success is
    /// counted as `connect_native_fallback_connected`, and, if the native
    /// setup failed on the path (`Some(true)`, [`native_path_failed`]), as a
    /// rescue (`connect_native_rescued_by_udp`).
    after_native: Option<bool>,
}

/// Whether a native dial's result says native does not work on the path:
/// its setup timed out, failed its handshake or lost its Hello
/// (`NativeSetupOutcome::says_native_failed_on_path`). A UDP dial that connects
/// after such a failure is a rescue (`connect_native_rescued_by_udp`); one
/// after a local refusal (punch budget, setups full, too late) or any other
/// failure is not, on either side (design note 10.2 item 16).
pub(super) fn native_path_failed(result: &Option<crate::message::ConnectResult>) -> bool {
    matches!(result, Some(Err(Some(outcome))) if outcome.says_native_failed_on_path())
}

/// The joiner's UDP dial to an acceptor that decided native, after a failed
/// native dial or in place of a late one: wait until `at`, the common fallback
/// time, then dial as [`begin_acceptor_dial`] does. A dial that cannot be
/// started ends as a failed one. It holds no slot in the dial queue.
/// `after_native`: `Some` when it follows a failed native setup, carrying
/// whether that failure was on the path ([`native_path_failed`]).
///
/// The acceptor starts its own UDP punch at `at` (measured from its decision),
/// so the dial-queue wait is recorded from `at`: how late this dial is
/// against that punch.
async fn udp_fallback_dial(
    op_manager: OpManager,
    tx: Transaction,
    acceptor: PeerKeyLocation,
    acceptor_addr: SocketAddr,
    at: Instant,
    after_native: Option<bool>,
) -> AcceptorDial {
    tokio::time::sleep_until(at).await;
    let dial = match begin_acceptor_dial(
        &op_manager,
        tx,
        acceptor.clone(),
        at,
        super::native::DialTransport::Udp,
    )
    .await
    {
        Ok(dial) => dial.await,
        Err(error) => {
            tracing::warn!(tx = %tx, %error, "connect driver: UDP fallback dial could not start");
            AcceptorDial {
                acceptor,
                acceptor_addr,
                result: None,
                transport: super::native::DialTransport::Udp,
                answered_at: at,
                holds_slot: false,
                // Set below; a dial that never started has no result, so it is
                // never counted.
                after_native: None,
            }
        }
    };
    AcceptorDial {
        holds_slot: false,
        after_native,
        ..dial
    }
}

/// How the joiner dials an acceptor whose response arrived at `answered_at`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AcceptorDialPlan {
    /// Dial now over this transport.
    Now(super::native::DialTransport),
    /// Dial over UDP at this time (now, if it has passed), with no native
    /// attempt.
    UdpAt(Instant),
}

/// Plans the dial to an acceptor whose response arrived at `answered_at`:
/// UDP now if it decided UDP (`acceptor_window` is `None`), or else native
/// unless the acceptor's own setup has ended or is about to.
///
/// `acceptor_window` is the acceptor's setup window, by its role
/// (`native_setup_window`: 8 s as client, 12 s as server). The acceptor
/// started it when it decided, a little before `answered_at`, so
/// `answered_at + acceptor_window` is a late estimate of its end, which errs
/// toward trying native. With less than `NATIVE_MIN_WINDOW_LEFT` of it left,
/// a native attempt could only time out and
/// push its UDP dial past the acceptor's, so the acceptor is dialled over UDP
/// at the common fallback time instead (`answered_at + NATIVE_FALLBACK_AFTER`,
/// now if it has passed). A native attempt's deadline is that fallback time,
/// so this node's own fallback is never later than the acceptor's.
fn plan_acceptor_dial(
    answered_at: Instant,
    acceptor_window: Option<std::time::Duration>,
    now: Instant,
) -> AcceptorDialPlan {
    use super::native::DialTransport;
    let Some(acceptor_window) = acceptor_window else {
        return AcceptorDialPlan::Now(DialTransport::Udp);
    };
    let fallback_at = answered_at + crate::transport::NATIVE_FALLBACK_AFTER;
    let acceptor_left = (answered_at + acceptor_window).saturating_duration_since(now);
    if acceptor_left >= crate::transport::NATIVE_MIN_WINDOW_LEFT {
        AcceptorDialPlan::Now(DialTransport::Native {
            deadline: fallback_at,
        })
    } else {
        AcceptorDialPlan::UdpAt(fallback_at)
    }
}

/// Records an accept in the simulation's native-wire trace: whether the
/// request carried an offer (the response carries a decision exactly then),
/// and whether it was accepted after a `Rejected` or `ConnectFailed` re-route.
/// Called once the accept is dispatched, so a failed dispatch is not traced.
fn trace_accept(
    upstream: SocketAddr,
    response: &super::ConnectResponse,
    joiner: Option<SocketAddr>,
    retry: bool,
) {
    #[cfg(any(test, feature = "testing"))]
    super::native_wire_trace::record_at(
        upstream,
        super::native_wire_trace::NativeWireEvent::Accepted {
            with_offer: response.native_decision.is_some(),
            retry,
            joiner,
        },
    );
    #[cfg(not(any(test, feature = "testing")))]
    let _ = (upstream, response, joiner, retry);
}

/// Starts the hole punch to `acceptor`, whose Response arrived at
/// `answered_at`, and returns a future that resolves with its outcome, so
/// several acceptors can be dialled at once.
async fn begin_acceptor_dial(
    op_manager: &OpManager,
    tx: Transaction,
    acceptor: PeerKeyLocation,
    answered_at: Instant,
    transport: super::native::DialTransport,
) -> Result<impl std::future::Future<Output = AcceptorDial> + Send + 'static, OpError> {
    // The Response arm only queues acceptors that have a socket address.
    let acceptor_addr = acceptor.socket_addr().ok_or(OpError::UnexpectedOpState)?;
    // A native dial expects no UDP handshake; its UDP fallback, if it fails,
    // registers its own expectation then.
    if transport == super::native::DialTransport::Udp {
        op_manager
            .notify_node_event(NodeEvent::ExpectPeerConnection {
                addr: acceptor_addr,
                peer_key: acceptor.pub_key().clone(),
            })
            .await?;
    }

    let (callback, mut rx) = mpsc::channel(1);
    op_manager
        .notify_node_event(NodeEvent::ConnectPeer {
            peer: acceptor.clone(),
            tx,
            callback,
            is_gw: false,
            origin: crate::transport::NatAttemptOrigin::ConnectJoiner,
            transport,
        })
        .await?;
    // The acceptor started punching when it accepted, before its Response
    // reached us; time spent queued here comes out of its 3 s window. Taken
    // only once the dial is handed to the event loop, so the wait includes
    // any time the two sends above were blocked, and a dial that was never
    // sent is not counted.
    crate::transport::TRANSPORT_METRICS
        .record_dial_queue_wait(acceptor_addr, answered_at.elapsed());
    Ok(async move {
        let result = rx.recv().await;
        AcceptorDial {
            acceptor,
            acceptor_addr,
            result,
            transport,
            answered_at,
            holds_slot: true,
            after_native: None,
        }
    })
}

/// Capacity for the multi-reply receiver registered with the bypass.
/// `target_connections * 2` provides headroom for one Response and one
/// Rejected per acceptor slot. Bounded below by 2 so the channel can
/// always buffer at least one reply when `target_connections` is 0
/// (defensive — production never sets it to 0 but
/// `mpsc::channel(0)` panics).
///
/// Bypass uses `try_send`; over-capacity replies drop with a debug
/// log (`node::try_forward_driver_reply`). The driver drains the
/// receiver while hole punches run (up to
/// `MAX_CONCURRENT_ACCEPTOR_DIALS` at once, the rest queued in the
/// driver, not the channel), so the worst-case burst is bounded by
/// simultaneously-arriving relay-branch replies, which `2x` covers for
/// normal min_connections values. A flood of
/// rejects beyond `2x` would drop legitimate replies — flagged as
/// follow-up but acceptable here because the driver re-issues nothing.
fn compute_reply_capacity(target_connections: usize) -> usize {
    target_connections.saturating_mul(2).max(2)
}

// ─── Relay CONNECT driver ────────────────────────────────────────────
//
// Owns the relay-side `Request → forward + observed + (optional
// accept) + (optional reject)` flow plus the `Response / Rejected
// / ObservedAddress / ConnectFailed` re-entries that arrive for the
// same tx after the initial Request. State (`RelayState`, `recency`,
// `forward_attempts`) lives in driver task locals.
//
// Re-entries arrive via the bypass at
// `node.rs::handle_pure_network_message_v1`, which forwards them
// into the per-tx multi-reply receiver registered by
// `OpCtx::send_to_and_collect_replies`.

const RELAY_RECV_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(500);

/// Spawn a relay driver for a fresh inbound `ConnectMsg::Request`.
///
/// Gated by the dispatch site in `node.rs::handle_pure_network_message_v1`
/// on `source_addr.is_some()` and `active_relay_connect_txs.get(id)`. The
/// driver owns the entire transaction lifetime in task locals: initial
/// `handle_request` decision, downstream forward, upstream emits
/// (ObservedAddress, Response, Rejected), and re-entry processing (Response,
/// Rejected, ObservedAddress, ConnectFailed). It exits when:
///
/// 1. A `Rejected` is forwarded upstream after retries are exhausted,
/// 2. The transaction TTL expires (`should_exit_for_ttl`), or the driver has
///    run for `OPERATION_TTL`,
/// 3. The downstream peer disconnects after a `Response` has been forwarded
///    upstream (or an earlier peer disconnects after a retry rebind),
/// 4. Or the bypass receiver closes (executor shutdown).
///
/// Returns immediately after spawning. All side effects publish from
/// the spawned task.
///
/// # Dedup and recent-tx gates (#6512)
///
/// `start_relay_connect` serializes `active_relay_connect_txs.entry(incoming_tx)`
/// with `recent_relay_connect_requests.is_seen(incoming_tx, now)` under the
/// `DashMap` shard guard:
///
/// - Active driver for the same `upstream_addr`: dropped silently (the running
///   driver will service that upstream) and counted in
///   `RELAY_CONNECT_DEDUP_REJECTS`.
/// - Active driver for a distinct `upstream_addr`: immediately answered with
///   `ConnectMsg::Rejected` so sibling branches do not stall until
///   `OPERATION_TTL`, and counted in `RELAY_CONNECT_DEDUP_REJECTS`.
/// - Not active, already seen in `recent_relay_connect_requests`: answered
///   with `ConnectMsg::Rejected` without touching `active_relay_connect_txs`
///   or spawning a driver.
/// - Fresh transaction: inserted into `active_relay_connect_txs` atomically
///   before constructing `RelayConnectInflightGuard` and spawning.
///
/// # Admission
///
/// A fresh transaction then takes a permit from
/// `OpManager::relay_connect_admission` (per source and node-wide) and holds it
/// until the driver ends. A refused one is answered with `ConnectMsg::Rejected`
/// and is not recorded as recently relayed, so it may be sent again.
pub(crate) async fn start_relay_connect(
    op_manager: Arc<OpManager>,
    incoming_tx: Transaction,
    payload: ConnectRequest,
    upstream_addr: SocketAddr,
) -> Result<(), OpError> {
    #[cfg(any(test, feature = "testing"))]
    RELAY_CONNECT_DRIVER_CALL_COUNT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);

    enum RelayDedupOutcome {
        Admitted,
        ActiveSameUpstream,
        ActiveDistinctUpstream,
        RecentlyRelayed,
    }

    let outcome = {
        let now = op_manager.ring.time_source.now();
        match op_manager.active_relay_connect_txs.entry(incoming_tx) {
            dashmap::mapref::entry::Entry::Occupied(entry) => {
                let active_upstream = *entry.get();
                drop(entry);
                if active_upstream == upstream_addr {
                    RelayDedupOutcome::ActiveSameUpstream
                } else {
                    RelayDedupOutcome::ActiveDistinctUpstream
                }
            }
            dashmap::mapref::entry::Entry::Vacant(entry) => {
                // Check `recent_relay_connect_requests` under the active-map
                // shard guard (lock order: active map -> recent leaf mutex,
                // never reversed) so a concurrent same-upstream retransmit
                // cannot race past the active check into `is_seen`, while
                // recent-tx hits never insert into `active_relay_connect_txs`.
                if op_manager
                    .recent_relay_connect_requests
                    .is_seen(incoming_tx, now)
                {
                    drop(entry);
                    RelayDedupOutcome::RecentlyRelayed
                } else {
                    entry.insert(upstream_addr);
                    RelayDedupOutcome::Admitted
                }
            }
        }
    };

    match outcome {
        RelayDedupOutcome::Admitted => {}
        RelayDedupOutcome::ActiveSameUpstream => {
            RELAY_CONNECT_DEDUP_REJECTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            tracing::debug!(
                tx = %incoming_tx,
                %upstream_addr,
                phase = "relay_connect_dedup_reject",
                "CONNECT relay: duplicate Request from same upstream for in-flight tx, dropping"
            );
            return Ok(());
        }
        RelayDedupOutcome::ActiveDistinctUpstream => {
            RELAY_CONNECT_DEDUP_REJECTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            tracing::debug!(
                tx = %incoming_tx,
                %upstream_addr,
                phase = "relay_connect_dedup_sibling_reject",
                "CONNECT relay: Request from distinct upstream for in-flight tx, rejecting"
            );
            let mut ctx = op_manager.op_ctx(incoming_tx);
            if let Err(err) = ctx
                .send_fire_and_forget(
                    upstream_addr,
                    NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Rejected {
                        id: incoming_tx,
                        desired_location: payload.desired_location,
                    })),
                )
                .await
            {
                tracing::debug!(
                    tx = %incoming_tx,
                    %upstream_addr,
                    error = %err,
                    "CONNECT relay: failed to send Rejected for in-flight sibling tx"
                );
            }
            return Ok(());
        }
        RelayDedupOutcome::RecentlyRelayed => {
            let returned = op_manager.recent_relay_connect_requests.returned_total();
            if returned.is_power_of_two() {
                tracing::info!(
                    tx = %incoming_tx,
                    %upstream_addr,
                    returned_total = returned,
                    phase = "relay_connect_recent_reject",
                    "CONNECT relay: Request for recently relayed tx, rejecting without forwarding"
                );
            } else {
                tracing::debug!(
                    tx = %incoming_tx,
                    %upstream_addr,
                    returned_total = returned,
                    phase = "relay_connect_recent_reject",
                    "CONNECT relay: Request for recently relayed tx, rejecting without forwarding"
                );
            }
            let mut ctx = op_manager.op_ctx(incoming_tx);
            if let Err(err) = ctx
                .send_fire_and_forget(
                    upstream_addr,
                    NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Rejected {
                        id: incoming_tx,
                        desired_location: payload.desired_location,
                    })),
                )
                .await
            {
                tracing::debug!(
                    tx = %incoming_tx,
                    %upstream_addr,
                    error = %err,
                    "CONNECT relay: failed to send Rejected for recently relayed tx"
                );
            }
            return Ok(());
        }
    }

    let permit = match op_manager
        .relay_connect_admission
        .try_admit_logged(upstream_addr, "connect")
    {
        Ok(permit) => permit,
        Err(_refusal) => {
            op_manager.active_relay_connect_txs.remove(&incoming_tx);
            if let Some(event) = NetEventLog::connect_rejected(
                &incoming_tx,
                &op_manager.ring,
                payload.desired_location,
                "too many relayed connects in flight",
            ) {
                op_manager.ring.register_events(Either::Left(event)).await;
            }
            let mut ctx = op_manager.op_ctx(incoming_tx);
            if let Err(err) = ctx
                .send_fire_and_forget(
                    upstream_addr,
                    NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Rejected {
                        id: incoming_tx,
                        desired_location: payload.desired_location,
                    })),
                )
                .await
            {
                tracing::debug!(
                    tx = %incoming_tx,
                    %upstream_addr,
                    error = %err,
                    "CONNECT relay: failed to send Rejected for a refused request"
                );
            }
            return Ok(());
        }
    };

    tracing::debug!(
        tx = %incoming_tx,
        desired_location = %payload.desired_location,
        ttl = payload.ttl,
        %upstream_addr,
        phase = "relay_connect_start",
        "CONNECT relay: spawning driver"
    );

    // Construct guard + bump counters BEFORE spawn so the dedup-set
    // entry is paired with a Drop even if the spawned future is dropped
    // before its first poll. Same pattern as PUT/SUBSCRIBE relay.
    RELAY_CONNECT_INFLIGHT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    RELAY_CONNECT_SPAWNED_TOTAL.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let guard = RelayConnectInflightGuard {
        op_manager: op_manager.clone(),
        incoming_tx,
    };

    crate::operations::GlobalExecutor::spawn(run_relay_connect(
        guard,
        permit,
        op_manager,
        incoming_tx,
        payload,
        upstream_addr,
    ));
    Ok(())
}

async fn run_relay_connect(
    guard: RelayConnectInflightGuard,
    permit: crate::operations::relay_admission::RelayDriverPermit,
    op_manager: Arc<OpManager>,
    incoming_tx: Transaction,
    payload: ConnectRequest,
    upstream_addr: SocketAddr,
) {
    let _guard = guard;
    let _permit = permit;

    if let Err(err) = drive_relay_connect(&op_manager, incoming_tx, payload, upstream_addr).await {
        tracing::warn!(
            tx = %incoming_tx,
            error = %err,
            phase = "relay_connect_error",
            "CONNECT relay: driver returned error"
        );
    }

    // Release the per-tx pending_op_results slot at driver exit. The
    // multi-reply waiter installed by send_to_and_collect_replies stays
    // in the slot until the 60s sweep otherwise; explicit release is
    // the same pattern used by PUT/SUBSCRIBE/UPDATE relay drivers.
    tokio::task::yield_now().await;
    op_manager.release_pending_op_slot(incoming_tx).await;
}

/// Outcome of attempting to dispatch a forwarded CONNECT `Request` downstream.
enum ForwardDispatch {
    /// Dispatched to the downstream peer (carrying a new reply receiver when
    /// `install_receiver` was true: first successful forward, or after a
    /// closed/orphaned waiter was cleared).
    Sent(Option<mpsc::Receiver<WaiterReply>>),
    /// Could not be sent to this peer (no socket address, or a non-shutdown
    /// dispatch failure). Treated like a downstream failure for that peer so
    /// the relay immediately tries another hop, accepts locally, or notifies
    /// upstream instead of leaving upstream waiting until TTL (#6697).
    Unsent,
}

async fn dispatch_relay_forward(
    op_manager: &OpManager,
    incoming_tx: Transaction,
    peer: &PeerKeyLocation,
    request: ConnectRequest,
    install_receiver: bool,
    context: &'static str,
) -> Result<ForwardDispatch, OpError> {
    let Some(addr) = peer.socket_addr() else {
        tracing::warn!(
            tx = %incoming_tx,
            next_peer = %peer.pub_key(),
            context,
            "CONNECT relay: next hop has no socket address; treating forward as unsent"
        );
        return Ok(ForwardDispatch::Unsent);
    };

    let mut ctx = op_manager.op_ctx(incoming_tx);
    let msg = NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request {
        id: incoming_tx,
        payload: request,
    }));

    let result = if install_receiver {
        let capacity = compute_reply_capacity(op_manager.ring.connection_manager.min_connections);
        ctx.send_to_and_collect_replies(addr, msg, capacity)
            .await
            .map(Some)
    } else {
        ctx.send_fire_and_forget(addr, msg).await.map(|()| None)
    };

    match result {
        Ok(rx) => Ok(ForwardDispatch::Sent(rx)),
        Err(e) => {
            if matches!(e, OpError::NotificationError) {
                tracing::warn!(
                    tx = %incoming_tx,
                    target = %addr,
                    context,
                    "CONNECT relay: failed to dispatch downstream Request (op_execution channel closed)"
                );
                Err(e)
            } else {
                // Defensive: `OpCtx` send methods currently only return
                // `OpError::NotificationError`, so this branch is only reached
                // if a future per-peer dispatch error variant is introduced.
                tracing::warn!(
                    tx = %incoming_tx,
                    target = %addr,
                    error = %e,
                    context,
                    "CONNECT relay: failed to dispatch downstream Request; treating forward as unsent"
                );
                Ok(ForwardDispatch::Unsent)
            }
        }
    }
}

/// Minimum clamped initial `ttl` required for a first-hop `Rejected` fallback
/// report (#6735).
///
/// `RelayState::forward_to_peer` decrements `state.request.ttl` by 1 on every
/// forward including retries, and downstream uphill routing requires `ttl >= 2`.
/// Requiring `initial_ttl >= max_ttl.min(MIN_REJECTED_FALLBACK_TTL)` (and `>= 2`)
/// ensures even the first hop's second retry (`ttl - 3`) hands hop 2 `ttl >= 2`
/// on standard rings (`max_hops_to_live = 7..=10`), while still working on
/// smaller configured test rings.
pub(crate) const MIN_REJECTED_FALLBACK_TTL: u8 = 5;

/// Minimum clamped initial `uphill_budget` required for a first-hop `Rejected`
/// fallback report (#6735). Honest joiners always originate with
/// `DEFAULT_UPHILL_BUDGET` (8); requiring at least half prevents crippled
/// requests from forcing downstream `UphillBudgetExhausted` on an unsaturated ring.
pub(crate) const MIN_REJECTED_FALLBACK_UPHILL_BUDGET: u8 = DEFAULT_UPHILL_BUDGET / 2;

/// Maximum incoming `VisitedPeers` bloom-filter set bits allowed for a
/// first-hop `Rejected` fallback report (#6735).
///
/// Each marked address sets up to 4 bits (`NUM_HASHES = 4` in a 512-bit
/// bloom). A freshly bootstrapping joiner with zero ring connections marks
/// its own address (if known), its target gateway, and any recently failed
/// dials (e.g., stale cached peers on restart plus a few failed punches; up to
/// ~10 addresses = `<= 40` bits). Excluding denser incoming filters prevents
/// both (a) already-connected peers with `>= 10` connections in
/// `initial_join_procedure` from burning gateway fallback capacity on routine
/// `Rejected` replies, and (b) crafted near-saturated bloom filters from
/// forcing `NoUphillPeers` rejections on an unsaturated ring (measured
/// false-positive rate in `visited_peers.rs` is ~1 in 8,400 at 10 peers).
pub(crate) const MAX_REJECTED_FALLBACK_VISITED_BITS: u32 = 40;

async fn drive_relay_connect(
    op_manager: &Arc<OpManager>,
    incoming_tx: Transaction,
    payload: ConnectRequest,
    upstream_addr: SocketAddr,
) -> Result<(), OpError> {
    drive_relay_connect_with_env(op_manager, incoming_tx, payload, upstream_addr, |om| {
        RelayEnv::new(om)
    })
    .await
}

async fn drive_relay_connect_with_env<'a, C: super::RelayContext + 'a>(
    op_manager: &'a Arc<OpManager>,
    incoming_tx: Transaction,
    payload: ConnectRequest,
    upstream_addr: SocketAddr,
    make_env: impl Fn(&'a Arc<OpManager>) -> C,
) -> Result<(), OpError> {
    let started = Instant::now();
    let desired_location = payload.desired_location;

    // Build relay state in task locals. Mirrors `ConnectOp::new_relay`
    // at connect.rs:1184, but the state never leaves this task.
    //
    // Bloom-filter rekeying: incoming `payload.visited.hash_keys` are
    // zeroed (`#[serde(skip)]` over the wire). Re-key against the
    // transaction id so subsequent `mark_visited` / `probably_visited`
    // checks operate on a properly-keyed bloom — same step
    // `new_relay` performs at connect.rs:1193.
    let mut request = payload;
    request.visited = request.visited.with_transaction(&incoming_tx);
    request.uphill_budget = request.uphill_budget.min(DEFAULT_UPHILL_BUDGET);
    let max_ttl = op_manager
        .ring
        .max_hops_to_live
        .max(1)
        .min(u8::MAX as usize) as u8;
    request.ttl = request.ttl.min(max_ttl);
    // Snapshot the clamped initial budgets and incoming visited-filter density
    // before forwarding mutates `state.request`, so the first-hop `Rejected`
    // fallback (#6735) ignores requests crippled to force an immediate
    // downstream rejection (hop 2 needs `ttl >= 2` to route uphill even after
    // first-hop retries, so hop 1 requires `ttl >= max_ttl.min(MIN_REJECTED_FALLBACK_TTL)`
    // and `>= 2`, plus `uphill_budget >= MIN_REJECTED_FALLBACK_UPHILL_BUDGET`),
    // or requests carrying a dense `visited` bloom filter (either a
    // well-connected peer in `initial_join_procedure` or a crafted filter).
    let initial_ttl = request.ttl;
    let min_rejected_ttl = max_ttl.min(MIN_REJECTED_FALLBACK_TTL);
    let initial_uphill_budget = request.uphill_budget;
    let initial_visited_bits = request.visited.set_bits();

    let mut state = RelayState {
        upstream_addr,
        request,
        forwarded_to: None,
        forwarded_at: None,
        observed_sent: false,
        accepted_locally: false,
        response_forwarded: false,
        reject_retries: 0,
        connect_failed_retries: 0,
    };
    let mut recency: HashMap<PeerKeyLocation, Instant> = HashMap::new();
    let mut forward_attempts: HashMap<PeerKeyLocation, ForwardAttempt> = HashMap::new();
    // Acceptor answers this driver relayed upstream for the transaction; each
    // backs one failed-acceptor report naming that acceptor (#6247,
    // `RelayState::accept_unreachable_joiner`).
    let mut relayed_acceptors = super::RelayedAcceptors::default();
    // Whether this transaction already relayed any `Response` upstream (unlike
    // `state.response_forwarded`, never cleared on `ConnectFailed`). Stops a
    // transaction governed by `ConnectFailed` from also counting a subsequent
    // re-route `Rejected` (#6735).
    let mut relayed_any_response = false;
    // The failed acceptor this driver last passed down to `forwarded_to` for
    // re-routing. A report naming it from that hop is its answer that it could
    // not re-route.
    let mut reroute_asked: Option<SocketAddr> = None;
    // Whether at least one real (non-synthetic) downstream `Rejected` arrived
    // in this transaction (#6735). Unsent forwards and pre-response downstream
    // disconnects feed synthetic retries and never back the first-hop fallback.
    let mut saw_downstream_rejected = false;

    let initial_pre_budget = (state.request.ttl, state.request.uphill_budget);
    // Initial Request handling. Admission RAII guard scope is held only
    // across the decision (handle_request + initial outbound emits) so
    // the slot count tracks "concurrent admissions" not "in-flight
    // relay drivers" — the receive loop below runs without the guard.
    let mut initial_actions = {
        let _admission = match op_manager.ring.connection_manager.try_admit_connect() {
            Some(g) => g,
            None => {
                tracing::info!(
                    tx = %incoming_tx,
                    desired_location = %state.request.desired_location,
                    %upstream_addr,
                    "CONNECT relay: gateway overloaded, rejecting request"
                );
                if let Some(event) = NetEventLog::connect_rejected(
                    &incoming_tx,
                    &op_manager.ring,
                    state.request.desired_location,
                    "gateway overloaded",
                ) {
                    op_manager.ring.register_events(Either::Left(event)).await;
                }
                let mut ctx = op_manager.op_ctx(incoming_tx);
                ctx.send_fire_and_forget(
                    upstream_addr,
                    NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Rejected {
                        id: incoming_tx,
                        desired_location: state.request.desired_location,
                    })),
                )
                .await?;
                return Ok(());
            }
        };

        // Record `incoming_tx` in the recent-relayed cache ONLY after
        // admission succeeds (while `active_relay_connect_txs` still holds
        // the slot), so overload rejections never poison the cache and there
        // is zero gap when `_guard` drops on exit (#6512).
        op_manager
            .recent_relay_connect_requests
            .record(incoming_tx, op_manager.ring.time_source.now());

        // Snapshot the estimator inside this synchronous block so the cloned
        // IsotonicEstimator is dropped BEFORE any `.await` instead of being
        // pinned inside the async future for the full 60s OPERATION_TTL loop.
        let env = make_env(op_manager);
        let estimator = op_manager.connect_forward_estimator.read().clone();
        let now = Instant::now();
        state.handle_request(&env, &recency, &mut forward_attempts, &estimator, now)
    };

    // Telemetry: connect_request_received (mirrors connect.rs:1595)
    if let Some(event) = NetEventLog::connect_request_received(
        &incoming_tx,
        &op_manager.ring,
        state.request.desired_location,
        state.request.joiner.clone(),
        upstream_addr,
        initial_actions
            .forward
            .as_ref()
            .map(|(peer, _)| peer.clone()),
        initial_actions.accept.is_some(),
        state.request.ttl,
    ) {
        op_manager.ring.register_events(Either::Left(event)).await;
    }

    // ObservedAddress: emit toward upstream/joiner (legacy connect.rs:1608).
    if let Some((_target, address)) = initial_actions.observed_address {
        tracing::debug!(
            tx = %incoming_tx,
            observed_address = %address,
            sending_to = %upstream_addr,
            "Sending ObservedAddress to joiner"
        );
        let mut ctx = op_manager.op_ctx(incoming_tx);
        ctx.send_fire_and_forget(
            upstream_addr,
            NetMessage::V1(NetMessageV1::Connect(ConnectMsg::ObservedAddress {
                id: incoming_tx,
                address,
            })),
        )
        .await?;
    }

    // Local accept (promote joiner BEFORE sending Response upstream;
    // legacy connect.rs:1636).
    if let Some(accept) = initial_actions.accept.as_mut() {
        dispatch_expect_connection_from(
            op_manager,
            incoming_tx,
            accept.joiner.clone(),
            accept.response.native_decision,
            accept.native_arm,
            accept.native_admission.take(),
        )
        .await?;
    }

    // Forward downstream (legacy connect.rs:1641). The forward decision
    // populates `state.forwarded_to` via `RelayState::forward_to_peer`.
    // The downstream waiter is registered via `send_to_and_collect_replies`
    // BEFORE the request hits the wire, so any inbound reply for this tx
    // lands in `receiver` once the bypass at node.rs forwards it.
    //
    // If a forward cannot be sent to this peer (no socket address, or a
    // non-shutdown dispatch error), feed a synthetic `ConnectMsg::Rejected`
    // into the loop below so the relay records the failure and immediately
    // retries another hop, accepts locally, or sends `Rejected` upstream
    // instead of exiting silently (#6697).
    let mut pre_forward_budget = initial_actions.forward.as_ref().map(|_| initial_pre_budget);
    let mut active_connect_failed: Option<SocketAddr> = None;
    let mut synthetic_msg: Option<ConnectMsg> = None;
    let mut downstream_receiver = match initial_actions.forward {
        Some((next, request)) => {
            recency.insert(next.clone(), Instant::now());
            match dispatch_relay_forward(op_manager, incoming_tx, &next, request, true, "initial")
                .await?
            {
                ForwardDispatch::Sent(rx) => rx,
                ForwardDispatch::Unsent => {
                    synthetic_msg = Some(ConnectMsg::Rejected {
                        id: incoming_tx,
                        desired_location,
                    });
                    None
                }
            }
        }
        None => None,
    };

    // Local emit Response upstream after the forward (legacy connect.rs:1689).
    if let Some(accept) = initial_actions.accept {
        if let Some(event) = NetEventLog::connect_response_sent(
            &incoming_tx,
            &op_manager.ring,
            accept.response.acceptor.clone(),
            state.request.joiner.clone(),
        ) {
            op_manager.ring.register_events(Either::Left(event)).await;
        }
        trace_accept(
            upstream_addr,
            &accept.response,
            accept.joiner.socket_addr(),
            false,
        );
        let mut ctx = op_manager.op_ctx(incoming_tx);
        ctx.send_fire_and_forget(
            upstream_addr,
            NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Response {
                id: incoming_tx,
                payload: accept.response,
            })),
        )
        .await?;
    }

    if let Some(reject_reason) = initial_actions.rejected {
        // Pass the SPECIFIC cause, never a constant: the rejection log lines
        // are `debug!` (#5335) and `release_max_level_info` compiles them out
        // of release builds, so this event's reason string is the only thing
        // distinguishing the causes in production: "no uphill peers
        // available" (connectivity), "uphill budget exhausted" (the uphill
        // amplification bound), "TTL exhausted" (reach), "relay retry limit
        // reached" (the per-relay backtracking cap, #6512), and "joiner
        // address out of relay scope" (the address-scope rule, #6378). See
        // `RejectReason::as_event_reason`, which owns those strings.
        if let Some(event) = NetEventLog::connect_rejected(
            &incoming_tx,
            &op_manager.ring,
            state.request.desired_location,
            reject_reason.as_event_reason(),
        ) {
            op_manager.ring.register_events(Either::Left(event)).await;
        }
        let mut ctx = op_manager.op_ctx(incoming_tx);
        ctx.send_fire_and_forget(
            upstream_addr,
            NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Rejected {
                id: incoming_tx,
                desired_location: state.request.desired_location,
            })),
        )
        .await?;
        return Ok(());
    }

    // No downstream waiter installed and no unsent forward to retry.
    // The driver has nothing more to do.
    if downstream_receiver.is_none() && synthetic_msg.is_none() {
        return Ok(());
    }

    // Drain re-entry replies (and any synthetic retry from an unsent or
    // disconnected forward) until terminal-or-TTL.
    loop {
        if should_exit_for_ttl(&incoming_tx) || started.elapsed() >= crate::config::OPERATION_TTL {
            tracing::debug!(
                tx = %incoming_tx,
                phase = "relay_connect_ttl_exit",
                "CONNECT relay: transaction timed out; exiting"
            );
            return Ok(());
        }

        // Set for a `ConnectFailed` from the joiner's side; one without it is
        // the downstream hop's.
        let mut from_upstream = false;
        let (connect_msg, is_synthetic_retry) = if let Some(synthetic) = synthetic_msg.take() {
            (synthetic, true)
        } else {
            let Some(receiver) = downstream_receiver.as_mut() else {
                return Ok(());
            };
            match tokio::time::timeout(RELAY_RECV_POLL_INTERVAL, receiver.recv()).await {
                Ok(Some(WaiterReply::UpstreamConnectFailed { failed_acceptor })) => {
                    from_upstream = true;
                    (
                        ConnectMsg::ConnectFailed {
                            id: incoming_tx,
                            failed_acceptor_addr: failed_acceptor,
                        },
                        false,
                    )
                }
                Ok(Some(WaiterReply::Reply(msg))) => match msg {
                    NetMessage::V1(NetMessageV1::Connect(c)) => (c, false),
                    other => {
                        tracing::warn!(
                            tx = %incoming_tx,
                            "CONNECT relay: unexpected message kind: {}",
                            other
                        );
                        continue;
                    }
                },
                Ok(Some(WaiterReply::PeerDisconnected { peer })) => {
                    let matches_current = state
                        .forwarded_to
                        .as_ref()
                        .and_then(|fwd| fwd.socket_addr())
                        == Some(peer);
                    if !state.response_forwarded && matches_current {
                        // The downstream peer we forwarded to disconnected or
                        // could not be resolved by OutboundMessageWithTarget
                        // (orphaning this waiter). Clear the closed receiver so
                        // a retry installs a fresh waiter, and retry on the
                        // active path (ConnectFailed if re-routing a failed
                        // acceptor, otherwise Rejected) (#6697).
                        tracing::debug!(
                            tx = %incoming_tx,
                            %peer,
                            active_connect_failed = ?active_connect_failed,
                            "CONNECT relay: downstream peer disconnected before response; retrying"
                        );
                        downstream_receiver = None;
                        let reentry = match active_connect_failed {
                            Some(failed_acceptor_addr) => ConnectMsg::ConnectFailed {
                                id: incoming_tx,
                                failed_acceptor_addr,
                            },
                            None => ConnectMsg::Rejected {
                                id: incoming_tx,
                                desired_location,
                            },
                        };
                        (reentry, true)
                    } else {
                        // Either a Response was already forwarded upstream or
                        // the disconnect came from an earlier peer after a
                        // retry rebind (the waiter slot is already removed by
                        // orphan_transaction, so this driver cannot await
                        // further replies) (#4313).
                        tracing::debug!(
                            tx = %incoming_tx,
                            %peer,
                            response_forwarded = state.response_forwarded,
                            matches_current,
                            "CONNECT relay: downstream peer disconnected; exiting"
                        );
                        return Ok(());
                    }
                }
                Ok(None) => return Ok(()),
                Err(_) => continue,
            }
        };

        match connect_msg {
            ConnectMsg::Response { payload, .. } => {
                // Forward Response toward upstream (joiner side); record
                // forward outcome for the downstream peer that produced it.
                if let Some(ref fwd) = state.forwarded_to.clone() {
                    op_manager.connect_forward_estimator.write().record(
                        fwd,
                        desired_location,
                        true,
                    );
                }
                tracing::debug!(
                    tx = %incoming_tx,
                    %upstream_addr,
                    acceptor_pub_key = %payload.acceptor.pub_key(),
                    forwarded_from = ?state.forwarded_to,
                    "CONNECT relay: forwarding Response upstream"
                );
                let relayed_acceptor = payload.acceptor.socket_addr();
                let mut ctx = op_manager.op_ctx(incoming_tx);
                ctx.send_fire_and_forget(
                    upstream_addr,
                    NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Response {
                        id: incoming_tx,
                        payload,
                    })),
                )
                .await?;
                state.response_forwarded = true;
                relayed_any_response = true;
                relayed_acceptors.relayed(relayed_acceptor);
                pre_forward_budget = None;
                active_connect_failed = None;
                // Stay in the loop so a subsequent `ConnectFailed` can
                // be re-routed downstream (legacy semantic). The driver
                // exits naturally on TTL or channel closure.
            }
            ConnectMsg::Rejected {
                desired_location: dl,
                ..
            } => {
                // Mirror connect.rs:2002-2114. Record forward failure;
                // re-run handle_request for retry (different peer and/or
                // accept locally, or forward Rejected upstream).
                active_connect_failed = None;
                if is_synthetic_retry {
                    // Restore hop/uphill budget consumed by `handle_request` /
                    // `forward_to_peer` on an unsent forward or pre-response
                    // downstream disconnect (still bounded by
                    // `MAX_RELAY_REJECT_RETRIES`).
                    if let Some((ttl, uphill_budget)) = pre_forward_budget.take() {
                        state.request.ttl = ttl;
                        state.request.uphill_budget = uphill_budget;
                    }
                } else {
                    pre_forward_budget = None;
                    saw_downstream_rejected = true;
                }
                let failed_peer = state.forwarded_to.take();
                state.forwarded_at = None;
                reroute_asked = None;
                if let Some(ref fwd) = failed_peer {
                    op_manager
                        .connect_forward_estimator
                        .write()
                        .record(fwd, dl, false);
                    forward_attempts.remove(fwd);
                }
                state.record_downstream_rejected();

                let now = Instant::now();
                let retry_pre_budget = (state.request.ttl, state.request.uphill_budget);
                let retry = {
                    let env = make_env(op_manager);
                    let estimator = op_manager.connect_forward_estimator.read().clone();
                    state.handle_request(&env, &recency, &mut forward_attempts, &estimator, now)
                };

                let retry_forwarded = retry.forward.is_some();
                let retry_accepted = retry.accept.is_some();

                if let Some((peer, forward_req)) = retry.forward {
                    pre_forward_budget = Some(retry_pre_budget);
                    recency.insert(peer.clone(), now);
                    tracing::debug!(
                        tx = %incoming_tx,
                        failed_peer = ?failed_peer,
                        retry_peer = %peer.pub_key(),
                        "CONNECT relay: retrying with different uphill peer after rejection"
                    );
                    // If the previous hop's disconnect already closed and
                    // removed our pending waiter behind the `Rejected` reply,
                    // clear `downstream_receiver` so the retry installs a fresh
                    // waiter, `live_tx_tracker` entry, and reply source.
                    if downstream_receiver
                        .as_ref()
                        .is_some_and(tokio::sync::mpsc::Receiver::is_closed)
                    {
                        downstream_receiver = None;
                    }
                    match dispatch_relay_forward(
                        op_manager,
                        incoming_tx,
                        &peer,
                        forward_req,
                        downstream_receiver.is_none(),
                        "rejected_retry",
                    )
                    .await?
                    {
                        ForwardDispatch::Sent(Some(rx)) => {
                            downstream_receiver = Some(rx);
                        }
                        ForwardDispatch::Sent(None) => {}
                        ForwardDispatch::Unsent => {
                            synthetic_msg = Some(ConnectMsg::Rejected {
                                id: incoming_tx,
                                desired_location: dl,
                            });
                        }
                    }
                }
                if let Some(accept) = retry.accept {
                    tracing::info!(
                        tx = %incoming_tx,
                        failed_peer = ?failed_peer,
                        acceptor = %accept.response.acceptor.pub_key(),
                        "CONNECT relay: accepting locally after uphill rejection"
                    );
                    if let Some(event) = NetEventLog::connect_response_sent(
                        &incoming_tx,
                        &op_manager.ring,
                        accept.response.acceptor.clone(),
                        accept.joiner.clone(),
                    ) {
                        op_manager.ring.register_events(Either::Left(event)).await;
                    }
                    let joiner_addr = accept.joiner.socket_addr();
                    dispatch_expect_connection_from(
                        op_manager,
                        incoming_tx,
                        accept.joiner,
                        accept.response.native_decision,
                        accept.native_arm,
                        accept.native_admission,
                    )
                    .await?;
                    trace_accept(upstream_addr, &accept.response, joiner_addr, true);
                    let mut ctx = op_manager.op_ctx(incoming_tx);
                    ctx.send_fire_and_forget(
                        upstream_addr,
                        NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Response {
                            id: incoming_tx,
                            payload: accept.response,
                        })),
                    )
                    .await?;
                }
                if !retry_forwarded && !retry_accepted {
                    // #6735: extend #6719's first-hop fallback to repeated
                    // downstream `Rejected` answers (saturated relays). Counted
                    // at most once per failed transaction, only when at least
                    // one real (non-synthetic) downstream `Rejected` arrived,
                    // no `Response` was already relayed in this transaction,
                    // the request carried non-degenerate routing budgets
                    // (`ttl >= max_ttl.min(MIN_REJECTED_FALLBACK_TTL)` and `>= 2`,
                    // `uphill_budget >= MIN_REJECTED_FALLBACK_UPHILL_BUDGET`),
                    // and its incoming `visited` bloom filter was sparse
                    // (`<= MAX_REJECTED_FALLBACK_VISITED_BITS`). Reuses every
                    // #6719 admission bound (first hop only, not already a ring
                    // peer of this node, 3 reports in 10 min, 3/4 fill ceiling,
                    // 2 per IPv4/IPv6-/48 source live and per window,
                    // max_connections/10 per 10 min with half reserved for
                    // #6247, blocklist).
                    let rejected_backed = saw_downstream_rejected
                        && !relayed_any_response
                        && initial_ttl >= min_rejected_ttl
                        && initial_ttl >= 2
                        && initial_uphill_budget >= MIN_REJECTED_FALLBACK_UPHILL_BUDGET
                        && initial_visited_bits <= MAX_REJECTED_FALLBACK_VISITED_BITS;
                    let env = make_env(op_manager);
                    if let Some(accept) = state.accept_rejected_joiner(&env, rejected_backed) {
                        tracing::info!(
                            tx = %incoming_tx,
                            failed_peer = ?failed_peer,
                            "CONNECT relay: accepting joiner locally at first hop after repeated rejections (#6735)"
                        );
                        if let Some(event) = NetEventLog::connect_response_sent(
                            &incoming_tx,
                            &op_manager.ring,
                            accept.response.acceptor.clone(),
                            accept.joiner.clone(),
                        ) {
                            op_manager.ring.register_events(Either::Left(event)).await;
                        }
                        let joiner_addr = accept.joiner.socket_addr();
                        dispatch_expect_connection_from(
                            op_manager,
                            incoming_tx,
                            accept.joiner,
                            accept.response.native_decision,
                            accept.native_arm,
                            accept.native_admission,
                        )
                        .await?;
                        trace_accept(upstream_addr, &accept.response, joiner_addr, true);
                        let mut ctx = op_manager.op_ctx(incoming_tx);
                        ctx.send_fire_and_forget(
                            upstream_addr,
                            NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Response {
                                id: incoming_tx,
                                payload: accept.response,
                            })),
                        )
                        .await?;
                        return Ok(());
                    }
                    tracing::debug!(
                        tx = %incoming_tx,
                        %upstream_addr,
                        failed_peer = ?failed_peer,
                        rejected_backed,
                        saw_downstream_rejected,
                        initial_ttl,
                        initial_uphill_budget,
                        initial_visited_bits,
                        "CONNECT relay: forwarding rejection upstream (no retry peers)"
                    );
                    // This branch is reached by re-running the SAME
                    // `handle_request` whose terminus arms carry a specific
                    // cause, so a constant here would reintroduce exactly the
                    // conflation #5335 removed from the initial path — and on
                    // live traffic this retry path is roughly half of this
                    // driver's rejections, so it is not a corner case.
                    //
                    // The generic fallback is for the case where
                    // `handle_request` returned no forward, no accept AND no
                    // rejection. That is genuinely reachable, but NOT via the
                    // already-forwarded arm: `forwarded_to.take()` above sets
                    // it to `None` before the call, and that arm is gated on
                    // `forwarded_to.is_some()`. The reachable path is
                    // `accepted_locally == true` — near-terminus acceptance
                    // accepts while ALSO forwarding, so when that forward is
                    // later rejected we re-enter here with every terminus arm
                    // gated off by `!accepted_locally` and nothing set. A
                    // different situation from a terminus rejection, so it
                    // keeps its own wording rather than borrowing a cause.
                    let reason = retry
                        .rejected
                        .map(RejectReason::as_event_reason)
                        .unwrap_or("relay no retry peers available");
                    if let Some(event) =
                        NetEventLog::connect_rejected(&incoming_tx, &op_manager.ring, dl, reason)
                    {
                        op_manager.ring.register_events(Either::Left(event)).await;
                    }
                    let mut ctx = op_manager.op_ctx(incoming_tx);
                    ctx.send_fire_and_forget(
                        upstream_addr,
                        NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Rejected {
                            id: incoming_tx,
                            desired_location: dl,
                        })),
                    )
                    .await?;
                    return Ok(());
                }
            }
            ConnectMsg::ObservedAddress { address, .. } => {
                // Joiner-bound, forward upstream unchanged. The relay
                // never updates its own_addr from a downstream
                // ObservedAddress — that's the joiner's role.
                let mut ctx = op_manager.op_ctx(incoming_tx);
                ctx.send_fire_and_forget(
                    upstream_addr,
                    NetMessage::V1(NetMessageV1::Connect(ConnectMsg::ObservedAddress {
                        id: incoming_tx,
                        address,
                    })),
                )
                .await?;
            }
            ConnectMsg::ConnectFailed {
                failed_acceptor_addr,
                ..
            } => {
                // Mirror connect.rs:2125-2273. Two routing modes:
                //   (a) response_forwarded == true and the report came from
                //       upstream: forward downstream
                //       to forwarded_to so the closer relay can re-route
                //       with its local knowledge; clear response_forwarded.
                //   (b) Otherwise: try local re-route via handle_request
                //       (mark failed acceptor visited, retry forward and/or
                //       accept locally, or propagate ConnectFailed upstream).
                let now = Instant::now();
                active_connect_failed = Some(failed_acceptor_addr);
                // Whether the joiner's side reports an acceptor whose answer
                // this driver relayed. Any other report re-routes and scores at
                // most the hop itself.
                let backed = from_upstream && relayed_acceptors.take_backing(failed_acceptor_addr);
                let hop_gave_up = !from_upstream
                    && !is_synthetic_retry
                    && reroute_asked == Some(failed_acceptor_addr);
                if backed {
                    op_manager.ring.connection_manager.record_acceptor_outcome(
                        failed_acceptor_addr,
                        false,
                        now,
                    );
                }
                if !is_synthetic_retry {
                    // #6247: the first hop reaches the joiner directly, so once
                    // enough acceptors have failed to reach the joiner (counted
                    // across its transactions) it takes the joiner itself when
                    // it has room, instead of only re-routing until its budget
                    // runs out. Re-routing below continues either way. Gated on
                    // `!is_synthetic_retry` so an unsent/disconnected re-route
                    // hop cannot consume a second backing entry or double-count
                    // the same `failed_acceptor_addr`.
                    let unreachable_accept =
                        state.accept_unreachable_joiner(&RelayEnv::new(op_manager), backed);
                    if let Some(accept) = unreachable_accept {
                        tracing::info!(
                            tx = %incoming_tx,
                            failed_acceptor = %failed_acceptor_addr,
                            "CONNECT relay: accepting unreachable joiner locally at first hop"
                        );
                        if let Some(event) = NetEventLog::connect_response_sent(
                            &incoming_tx,
                            &op_manager.ring,
                            accept.response.acceptor.clone(),
                            accept.joiner.clone(),
                        ) {
                            op_manager.ring.register_events(Either::Left(event)).await;
                        }
                        let joiner_addr = accept.joiner.socket_addr();
                        dispatch_expect_connection_from(
                            op_manager,
                            incoming_tx,
                            accept.joiner,
                            accept.response.native_decision,
                            accept.native_arm,
                            accept.native_admission,
                        )
                        .await?;
                        trace_accept(upstream_addr, &accept.response, joiner_addr, true);
                        let mut ctx = op_manager.op_ctx(incoming_tx);
                        ctx.send_fire_and_forget(
                            upstream_addr,
                            NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Response {
                                id: incoming_tx,
                                payload: accept.response,
                            })),
                        )
                        .await?;
                    }
                }
                if from_upstream
                    && !downstream_receiver
                        .as_ref()
                        .is_some_and(tokio::sync::mpsc::Receiver::is_closed)
                {
                    if state.response_forwarded {
                        if let Some(ref fwd) = state.forwarded_to {
                            if let Some(fwd_addr) = fwd.socket_addr() {
                                tracing::debug!(
                                    tx = %incoming_tx,
                                    forwarded_to_addr = %fwd_addr,
                                    failed_acceptor = %failed_acceptor_addr,
                                    "CONNECT relay: forwarding ConnectFailed downstream"
                                );
                                let mut ctx = op_manager.op_ctx(incoming_tx);
                                ctx.send_fire_and_forget(
                                    fwd_addr,
                                    NetMessage::V1(NetMessageV1::Connect(
                                        ConnectMsg::ConnectFailed {
                                            id: incoming_tx,
                                            failed_acceptor_addr,
                                        },
                                    )),
                                )
                                .await?;
                                state.response_forwarded = false;
                                reroute_asked = backed.then_some(failed_acceptor_addr);
                                pre_forward_budget = None;
                                continue;
                            }
                        }
                    }
                }

                if is_synthetic_retry {
                    // Restore hop/uphill budget consumed by `handle_request` /
                    // `forward_to_peer` on an unsent forward or pre-response
                    // downstream disconnect (still bounded by
                    // `MAX_RELAY_CONNECT_FAILED_RETRIES`).
                    if let Some((ttl, uphill_budget)) = pre_forward_budget.take() {
                        state.request.ttl = ttl;
                        state.request.uphill_budget = uphill_budget;
                    }
                } else {
                    pre_forward_budget = None;
                }
                // The hop is charged when it was unreachable (a synthetic
                // retry), when the acceptor it found failed, or when it
                // answers that it could not re-route.
                let hop_failed = is_synthetic_retry || backed || hop_gave_up;
                reroute_asked = None;
                let failed_peer = state.forwarded_to.clone();
                if let Some(ref fwd) = failed_peer {
                    if hop_failed {
                        op_manager.connect_forward_estimator.write().record(
                            fwd,
                            desired_location,
                            false,
                        );
                    }
                    forward_attempts.remove(fwd);
                }

                state.request.visited.mark_visited(failed_acceptor_addr);
                state.forwarded_to = None;
                state.forwarded_at = None;
                state.response_forwarded = false;
                state.record_connect_failed();

                let retry_pre_budget = (state.request.ttl, state.request.uphill_budget);
                let retry = {
                    let env = make_env(op_manager);
                    let estimator = op_manager.connect_forward_estimator.read().clone();
                    state.handle_request(&env, &recency, &mut forward_attempts, &estimator, now)
                };

                let retry_forwarded = retry.forward.is_some();
                let retry_accepted = retry.accept.is_some();

                if let Some((peer, forward_req)) = retry.forward {
                    pre_forward_budget = Some(retry_pre_budget);
                    recency.insert(peer.clone(), now);
                    tracing::debug!(
                        tx = %incoming_tx,
                        failed_acceptor = %failed_acceptor_addr,
                        retry_peer = %peer.pub_key(),
                        "CONNECT relay: re-routing to different peer after ConnectFailed"
                    );
                    if downstream_receiver
                        .as_ref()
                        .is_some_and(tokio::sync::mpsc::Receiver::is_closed)
                    {
                        downstream_receiver = None;
                    }
                    match dispatch_relay_forward(
                        op_manager,
                        incoming_tx,
                        &peer,
                        forward_req,
                        downstream_receiver.is_none(),
                        "connect_failed_retry",
                    )
                    .await?
                    {
                        ForwardDispatch::Sent(Some(rx)) => {
                            downstream_receiver = Some(rx);
                        }
                        ForwardDispatch::Sent(None) => {}
                        ForwardDispatch::Unsent => {
                            // Stay on the ConnectFailed path so retry caps,
                            // `failed_acceptor_addr` propagation, and #5335
                            // telemetry invariants are preserved (#6697).
                            synthetic_msg = Some(ConnectMsg::ConnectFailed {
                                id: incoming_tx,
                                failed_acceptor_addr,
                            });
                        }
                    }
                }
                if let Some(accept) = retry.accept {
                    tracing::info!(
                        tx = %incoming_tx,
                        failed_acceptor = %failed_acceptor_addr,
                        acceptor = %accept.response.acceptor.pub_key(),
                        "CONNECT relay: accepting locally after ConnectFailed"
                    );
                    if let Some(event) = NetEventLog::connect_response_sent(
                        &incoming_tx,
                        &op_manager.ring,
                        accept.response.acceptor.clone(),
                        accept.joiner.clone(),
                    ) {
                        op_manager.ring.register_events(Either::Left(event)).await;
                    }
                    let joiner_addr = accept.joiner.socket_addr();
                    dispatch_expect_connection_from(
                        op_manager,
                        incoming_tx,
                        accept.joiner,
                        accept.response.native_decision,
                        accept.native_arm,
                        accept.native_admission,
                    )
                    .await?;
                    trace_accept(upstream_addr, &accept.response, joiner_addr, true);
                    let mut ctx = op_manager.op_ctx(incoming_tx);
                    ctx.send_fire_and_forget(
                        upstream_addr,
                        NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Response {
                            id: incoming_tx,
                            payload: accept.response,
                        })),
                    )
                    .await?;
                }
                if !retry_forwarded {
                    active_connect_failed = None;
                }
                if !retry_forwarded && !retry_accepted {
                    // KNOWN GAP (#5335): `retry.rejected` may carry a specific
                    // cause here, and this branch deliberately emits NO
                    // `connect_rejected` event. In a release build this
                    // `debug!` is compiled out by `release_max_level_info`, so
                    // on this path the cause is recorded NOWHERE — not in a
                    // log, not in an event, on this node or any other. State
                    // that plainly rather than implying it is relocated: a
                    // `ConnectFailed` is handled in exactly one place (the arm
                    // this branch belongs to) and its outcomes are forward
                    // downstream, re-route, accept locally, or propagate
                    // further upstream. At NO hop does it turn into a
                    // `Rejected` or emit `connect_rejected`, so there is
                    // nothing upstream that re-records this.
                    //
                    // It is nonetheless deliberate, for a reason that survives
                    // the above: the terminal outcome here is ConnectFailed
                    // PROPAGATION, which is a different decision from a
                    // rejection. Folding it into `connect_rejected` would make
                    // one event name cover two decisions and inflate
                    // `connect_rejects_emitted` across this release boundary,
                    // breaking comparability of the counter. No event variant
                    // exists for "propagated ConnectFailed" and adding one is a
                    // telemetry schema change beyond the scope of #5335.
                    //
                    // So: an accepted, documented loss on this path, not a
                    // covered case. Revisit if it is ever sized in production.
                    tracing::debug!(
                        tx = %incoming_tx,
                        %upstream_addr,
                        failed_acceptor = %failed_acceptor_addr,
                        reject_reason = ?retry.rejected,
                        "CONNECT relay: propagating ConnectFailed upstream (no re-route)"
                    );
                    let mut ctx = op_manager.op_ctx(incoming_tx);
                    ctx.send_fire_and_forget(
                        upstream_addr,
                        NetMessage::V1(NetMessageV1::Connect(ConnectMsg::ConnectFailed {
                            id: incoming_tx,
                            failed_acceptor_addr,
                        })),
                    )
                    .await?;
                }
            }
            ConnectMsg::Request { .. } => {
                // Driver bypass at node.rs filters Request — the
                // dispatch gate handles it as the spawn signal. If a
                // Request reaches the driver inbox the bypass logic
                // has regressed. Drop with a warning so future
                // refactors notice.
                tracing::warn!(
                    tx = %incoming_tx,
                    "CONNECT relay: unexpected Request on driver inbox; bypass logic regressed"
                );
            }
        }
    }
}

/// Decide whether the driver loop should exit because the transaction
/// has exceeded its TTL.
///
/// Mirrors the legacy GC path at `op_state_manager.rs:688`
/// (`Transaction::timed_out()` check). The driver does not push state
/// into `ops.connect`, so the legacy GC sweep never sees this tx;
/// without an internal exit on TTL, an originator with
/// `target_connections` larger than the reachable network would block
/// its task forever, leaking its `pending_op_results` slot until the
/// 60s sweep. Extracted as a free function so the predicate can be
/// regression-tested without standing up a full `OpManager`.
fn should_exit_for_ttl(tx: &Transaction) -> bool {
    tx.timed_out()
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    use super::{compute_reply_capacity, should_exit_for_ttl};
    use crate::message::Transaction;
    use crate::operations::connect::ConnectMsg;

    #[test]
    fn compute_reply_capacity_floor_is_two() {
        assert_eq!(compute_reply_capacity(0), 2, "0 must clamp to 2");
        assert_eq!(compute_reply_capacity(1), 2, "1*2 == 2");
    }

    #[test]
    fn compute_reply_capacity_doubles_target() {
        assert_eq!(compute_reply_capacity(5), 10);
        assert_eq!(compute_reply_capacity(10), 20);
    }

    #[test]
    fn compute_reply_capacity_saturates_on_overflow() {
        // Defensive: `usize::MAX * 2` saturates instead of wrapping.
        assert_eq!(compute_reply_capacity(usize::MAX), usize::MAX);
    }

    /// `ConnectFailed` is constructed inline by the driver on hole-punch
    /// failure and emitted via `NodeEvent::SendNetMessage`. The variant
    /// must carry the failed acceptor's address (not the gateway's), so
    /// the upstream gateway can route the re-attempt away from that
    /// specific peer. Regression guard: legacy joiner-side handler at
    /// `connect.rs::process_message::ConnectMsg::Response` (hole-punch
    /// failure branch) sent the *acceptor* addr; if a future refactor
    /// flipped this to `gateway_addr`, the gateway would treat itself
    /// as the failed peer and refuse to re-route.
    /// Regression guard for the `tx.timed_out()` exit at the top of
    /// `drive_client_connect_inner`'s loop. Before this fix, an
    /// originator with `target_connections` larger than the reachable
    /// network would block on `receiver.recv()` forever, never
    /// declaring CONNECT complete and never running the cleanup that
    /// `release_pending_op_slot` covers. Symptom in CI:
    /// `test_get_routing_coverage_low_htl` failure — joiners never
    /// reset jitter / `gateway_backoff.record_success` /
    /// `record_connection_success`, breaking downstream GET routing.
    ///
    /// `Transaction::ttl_transaction()` produces a transaction whose
    /// timestamp is already at the TTL cutoff, so `timed_out()` is
    /// true on first inspection — same condition the loop checks.
    #[test]
    fn should_exit_for_ttl_returns_true_for_expired_tx() {
        let expired = Transaction::ttl_transaction();
        assert!(
            should_exit_for_ttl(&expired),
            "TTL-expired tx must trigger driver exit"
        );
    }

    #[test]
    fn should_exit_for_ttl_returns_false_for_fresh_tx() {
        let fresh = Transaction::new::<ConnectMsg>();
        assert!(
            !should_exit_for_ttl(&fresh),
            "fresh tx must NOT trigger driver exit on first iteration"
        );
    }

    #[test]
    fn connect_failed_carries_acceptor_addr_not_gateway() {
        let acceptor_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 50)), 50001);
        let id = Transaction::new::<ConnectMsg>();

        let failed = ConnectMsg::ConnectFailed {
            id,
            failed_acceptor_addr: acceptor_addr,
        };

        #[allow(clippy::wildcard_enum_match_arm)]
        match failed {
            ConnectMsg::ConnectFailed {
                failed_acceptor_addr,
                ..
            } => {
                assert_eq!(failed_acceptor_addr, acceptor_addr);
            }
            other => panic!("expected ConnectFailed, got {other:?}"),
        }
    }

    /// Source-literal regression guard: `start_relay_connect` MUST
    /// insert into `active_relay_connect_txs` before any work happens,
    /// so `RelayConnectInflightGuard` can clean it up on driver exit.
    /// Mirrors the pattern enforced for PUT/SUBSCRIBE/UPDATE relay
    /// drivers (`start_relay_subscribe_checks_dedup_gate` family).
    #[test]
    fn start_relay_connect_inserts_into_dedup_set() {
        const SOURCE: &str = include_str!("op_ctx_task.rs");
        let tests_at = SOURCE
            .find("\n#[cfg(test)]\n")
            .expect("expected a `#[cfg(test)]` module in op_ctx_task.rs");
        let prod = &SOURCE[..tests_at];
        let fn_start = prod
            .find("pub(crate) async fn start_relay_connect(")
            .expect("start_relay_connect not found in production code");
        let fn_end = prod[fn_start..]
            .find("\n}\n")
            .expect("start_relay_connect has no closing brace");
        let raw_body = &prod[fn_start..fn_start + fn_end];
        // Strip line comments and whitespace so commented-out code cannot
        // satisfy the pin and rustfmt reflows cannot break it.
        let code: String = raw_body
            .lines()
            .map(|line| line.split("//").next().unwrap_or(""))
            .collect::<String>()
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        assert!(
            code.contains("active_relay_connect_txs.entry(incoming_tx)"),
            "start_relay_connect MUST claim `incoming_tx` in `active_relay_connect_txs` \
             before spawning. Without this, racing duplicate Requests spawn N drivers \
             and leak `RelayConnectInflightGuard`s."
        );
        assert!(
            code.contains("RELAY_CONNECT_DEDUP_REJECTS"),
            "start_relay_connect MUST increment RELAY_CONNECT_DEDUP_REJECTS \
             when the dedup gate fires; without it, dedup storms are \
             invisible to telemetry."
        );
        // `is_seen` must be serialized inside the `Vacant` entry arm before
        // `entry.insert(upstream_addr)` so concurrent same-upstream retransmits
        // cannot race into `is_seen` and recent-tx hits never insert into
        // `active_relay_connect_txs` (#6512).
        let vacant_pos = code
            .find("Entry::Vacant(entry)=>{")
            .expect("start_relay_connect must handle Entry::Vacant on active_relay_connect_txs");
        let is_seen_pos = code[vacant_pos..]
            .find("recent_relay_connect_requests.is_seen(incoming_tx,now)")
            .expect("Entry::Vacant must check recent_relay_connect_requests.is_seen");
        let insert_pos = code[vacant_pos..]
            .find("entry.insert(upstream_addr)")
            .expect("Entry::Vacant must insert upstream_addr when not recently seen");
        assert!(
            is_seen_pos < insert_pos,
            "recent_relay_connect_requests.is_seen must run before entry.insert(upstream_addr)"
        );
    }

    /// Source-literal guard: the joiner driver applies only the first
    /// `ObservedAddress` per CONNECT transaction. Repeats must hit the
    /// ignoring arm BEFORE the applying arm, and the applying arm must set the
    /// flag, so a peer cannot keep rewriting this node's own address.
    #[test]
    fn joiner_driver_applies_only_first_observed_address() {
        const SOURCE: &str = include_str!("op_ctx_task.rs");
        let guard = SOURCE
            .find("ConnectMsg::ObservedAddress { address, .. } if applied_observed_address =>")
            .expect("repeat-ignoring ObservedAddress arm removed");
        let apply = SOURCE
            .find("ConnectMsg::ObservedAddress { address, .. } => {\n                applied_observed_address = true;")
            .expect("applying arm must set applied_observed_address first");
        assert!(
            guard < apply,
            "the ignoring arm must precede the applying arm"
        );
        let body_end = SOURCE[apply..]
            .find("apply_observed_address(address)")
            .expect("apply_observed_address call");
        assert!(
            body_end < 2000,
            "apply_observed_address must stay in the applying arm"
        );
        // The outcome must be consumed, not dropped: the log says whether the
        // address and location were really applied.
        let after_call = &SOURCE[apply + body_end..];
        let arm_end = after_call
            .find("other @ ConnectMsg::Request")
            .expect("arm after the ObservedAddress arm");
        assert!(
            after_call[..arm_end].contains("match outcome")
                && after_call[..arm_end].contains("ObservedAddrOutcome::Ignored"),
            "the apply outcome must be matched in the applying arm"
        );
    }

    /// Source-literal guard: the relay driver runs the full re-entry
    /// state machine (Response/Rejected/ObservedAddress/ConnectFailed)
    /// on its inbox receiver. Removing any of these branches would
    /// strand the corresponding re-entry.
    #[test]
    fn drive_relay_connect_handles_all_reentry_variants() {
        const SOURCE: &str = include_str!("op_ctx_task.rs");
        let wrapper_start = SOURCE
            .find("async fn drive_relay_connect(")
            .expect("drive_relay_connect not found");
        let fn_start = SOURCE
            .find("async fn drive_relay_connect_with_env<")
            .expect("drive_relay_connect_with_env not found");
        let wrapper = &SOURCE[wrapper_start..fn_start];
        assert!(
            wrapper.contains("drive_relay_connect_with_env("),
            "drive_relay_connect must delegate to drive_relay_connect_with_env"
        );
        // Window ends at `should_exit_for_ttl` definition.
        let fn_end = SOURCE[fn_start..]
            .find("/// Decide whether the driver loop should exit")
            .expect("drive_relay_connect_with_env has no successor function — guard outdated")
            + fn_start;
        let body = &SOURCE[fn_start..fn_end];

        for variant in &[
            "ConnectMsg::Response { payload, .. }",
            "ConnectMsg::Rejected {",
            "ConnectMsg::ObservedAddress { address, .. }",
            "ConnectMsg::ConnectFailed {",
        ] {
            assert!(
                body.contains(variant),
                "drive_relay_connect MUST match `{variant}`. \
                 Removing this arm strands the variant on legacy \
                 process_message after commit 4 retires it."
            );
        }

        assert!(
            body.contains("should_exit_for_ttl(&incoming_tx)"),
            "drive_relay_connect MUST poll should_exit_for_ttl in the \
             receive loop; without it a wedged tx leaks the \
             pending_op_results slot until the 60s sweep."
        );
    }

    /// Source-literal guard: the relay driver's admission RAII guard
    /// MUST be dropped before entering the receive loop. Holding the
    /// guard for the full driver lifetime would starve the gateway
    /// admission slot under load (driver lifetimes >> handle_request
    /// decision latencies). See plan risk #4.
    #[test]
    fn relay_driver_admission_guard_scoped_to_initial_actions() {
        const SOURCE: &str = include_str!("op_ctx_task.rs");
        let fn_start = SOURCE
            .find("async fn drive_relay_connect_with_env<")
            .expect("drive_relay_connect_with_env not found");
        let fn_end = SOURCE[fn_start..]
            .find("/// Decide whether the driver loop should exit")
            .expect("drive_relay_connect_with_env has no successor function")
            + fn_start;
        let body = &SOURCE[fn_start..fn_end];

        let guard_decl_pos = body
            .find("let _admission = match op_manager.ring.connection_manager.try_admit_connect()")
            .expect(
                "driver no longer binds admission guard as `let _admission = match ... try_admit_connect()`. \
                 The RAII guard MUST be bound to `_admission` (drops at end of initial-actions scope) \
                 — not held across the recv loop. See plan risk #4 (admission slot starvation)."
            );
        let receive_loop_pos = body
            .find("loop {\n        if should_exit_for_ttl")
            .expect("driver no longer has the recv loop with TTL exit");

        assert!(
            guard_decl_pos < receive_loop_pos,
            "admission gate (`let _admission = match ... try_admit_connect()`) \
             must appear BEFORE the recv loop with TTL exit, so the guard \
             drops at the end of its block scope and does not span the \
             receive loop."
        );
    }

    /// Regression guard for the retry-accept ring-promotion invariant
    /// (#3838 / PR #3893; tracked by #3894).
    ///
    /// The CONNECT relay accepts a joiner from THREE production sites:
    ///
    /// 1. the happy-path terminus/near-terminus accept
    ///    (`initial_actions.accept`),
    /// 2. the `Rejected` retry-accept ("accepting locally after uphill
    ///    rejection"), and
    /// 3. the `ConnectFailed` retry-accept ("accepting locally after
    ///    ConnectFailed").
    ///
    /// EVERY accept site MUST call `dispatch_expect_connection_from` to
    /// promote the joiner's transient transport connection into a ring
    /// connection (it emits `NodeEvent::ExpectPeerConnection` +
    /// `NodeEvent::ConnectPeer { is_gw: false }`). The original #3838 bug
    /// was exactly a retry branch that sent the `ConnectResponse` upstream
    /// but DROPPED the promotion call, stranding the joiner in
    /// `transient_connections` on the acceptor — invisible to
    /// `get_peer_by_addr` (subscribe interest registration, broadcast
    /// fan-out), so UPDATEs never reached it.
    ///
    /// PR #3893 made the data-level drop unrepresentable by bundling the
    /// response + joiner into `AcceptOutcome` (covered by the unit test
    /// `connect.rs::relay_retry_acceptance_bundles_joiner_with_response`).
    /// This source-scrape pin closes the remaining gap at the *driver*
    /// level: it fails the build if a future edit re-inlines an accept
    /// branch that forwards the response without dispatching the promotion.
    ///
    /// A behavioural simulation test was investigated for #3894 but is not
    /// viable: the retry-accept branches are not deterministically reached
    /// by emergent SimNetwork topology (a sparse-ring run exercised only the
    /// terminus / near-terminus accept paths, never the `Rejected` /
    /// `ConnectFailed` retries), and `FaultConfig` cannot inject a CONNECT
    /// rejection to force them. Forcing the branch via capacity races would
    /// be seed/timing-dependent (a flaky test). This pin is the deterministic
    /// guard for the same invariant.
    #[test]
    fn every_relay_accept_site_promotes_joiner_to_ring() {
        const SOURCE: &str = include_str!("op_ctx_task.rs");

        // Restrict to production code: the `#[cfg(test)]` module below must
        // not contribute (or mask) call sites.
        let prod_end = SOURCE
            .find("\n#[cfg(test)]\n")
            .expect("expected a `#[cfg(test)]` module in op_ctx_task.rs");
        let prod = &SOURCE[..prod_end];

        // 1. Exactly five accept sites, each pairing its `accept` with the
        //    promotion dispatch. The count is load-bearing: an added accept
        //    branch without a matching dispatch would NOT raise this above 5,
        //    so the per-branch checks below are also required.
        let dispatch_sites = prod.matches("dispatch_expect_connection_from(").count();
        assert_eq!(
            dispatch_sites, 5,
            "expected exactly 5 `dispatch_expect_connection_from` call sites in \
             the CONNECT relay driver (happy-path accept + `Rejected` retry-accept \
             + first-hop rejected-joiner accept (#6735) + `ConnectFailed` retry-accept \
             + first-hop unreachable-joiner accept (#6247)), found {dispatch_sites}. \
             If you added or removed an accept site, update this pin AND ensure the \
             new site promotes the joiner (see #3838 / PR #3893)."
        );

        // 2. Each retry-accept branch, anchored by its unique log message,
        //    MUST dispatch the promotion BEFORE it forwards the
        //    `ConnectMsg::Response` upstream. The Response send is the
        //    branch's terminal action, so requiring the dispatch to precede
        //    it pins both presence ("the branch promotes the joiner") and the
        //    documented ordering ("promote joiner BEFORE sending Response
        //    upstream"). Without the dispatch the joiner is accepted but never
        //    promoted — the #3838 signature.
        for (anchor, branch) in [
            (
                "CONNECT relay: accepting locally after uphill rejection",
                "`Rejected` retry-accept",
            ),
            (
                "CONNECT relay: accepting joiner locally at first hop after repeated rejections (#6735)",
                "first-hop rejected-joiner accept (#6735)",
            ),
            (
                "CONNECT relay: accepting locally after ConnectFailed",
                "`ConnectFailed` retry-accept",
            ),
            (
                "CONNECT relay: accepting unreachable joiner locally at first hop",
                "first-hop unreachable-joiner accept (#6247)",
            ),
        ] {
            let anchor_pos = prod.find(anchor).unwrap_or_else(|| {
                panic!(
                    "retry-accept anchor log line not found: {anchor:?}. The {branch} \
                     branch was renamed or removed — update this pin and verify the \
                     branch still promotes the joiner (#3838 / PR #3893)."
                )
            });
            let window = &prod[anchor_pos..];
            // The branch's terminal action is forwarding the ConnectResponse
            // upstream. Bound the window to that send so we only inspect this
            // branch's body, independent of how the surrounding arms are
            // structured (`} else {`, early return, etc.).
            let response_send_offset = window
                .find("NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Response {")
                .unwrap_or_else(|| {
                    panic!(
                        "{branch} branch (anchored at {anchor:?}) no longer forwards a \
                         ConnectMsg::Response upstream — update this pin and verify the \
                         branch still promotes the joiner before replying (#3838)."
                    )
                });
            let dispatch_offset = window.find("dispatch_expect_connection_from(");
            assert!(
                dispatch_offset.is_some_and(|d| d < response_send_offset),
                "{branch} branch (anchored at {anchor:?}) forwards the ConnectResponse \
                 upstream WITHOUT first calling `dispatch_expect_connection_from`. \
                 This re-introduces #3838: the joiner is accepted but never promoted \
                 from `transient_connections` to a ring connection, so subscribe \
                 interest registration and broadcast fan-out can't find it."
            );
        }

        // 3. The happy-path accept branch must dispatch too, so the pin is
        //    not satisfied solely by the retry branches.
        let happy_pos = prod
            .find("if let Some(accept) = initial_actions.accept.as_mut() {")
            .expect(
                "happy-path accept branch `if let Some(accept) = initial_actions.accept.as_mut()` \
                 not found — renamed or removed; update this pin and verify it still \
                 promotes the joiner.",
            );
        let happy_window = &prod[happy_pos..];
        let happy_dispatch = happy_window.find("dispatch_expect_connection_from(");
        let happy_block_end = happy_window.find("\n    }").unwrap_or(happy_window.len());
        assert!(
            happy_dispatch.is_some_and(|d| d < happy_block_end),
            "happy-path accept branch (`initial_actions.accept`) must call \
             `dispatch_expect_connection_from` to promote the joiner to a ring \
             connection before forwarding the response upstream (#3838 / PR #3893)."
        );

        // 4. Every site passes the response's QUIC-native decision, so an
        //    acceptor that decided native sets up the connection it promised
        //    (#5940). Passing `None` would dial UDP and leave the joiner's
        //    native dial with nobody waiting.
        for (at, _) in prod.match_indices("dispatch_expect_connection_from(") {
            let call = &prod[at..];
            let call = &call[..call.find(".await").expect("each call is awaited")];
            assert!(
                call.contains("accept.response.native_decision"),
                "a `dispatch_expect_connection_from` call does not pass \
                 `accept.response.native_decision`: {call}"
            );
            // 5. ... and the decision's native setup admission (#6345). A
            //    site passing `None` leaves the ticket in the accept, which
            //    drops when the response block ends: the admission would be
            //    held for milliseconds, not to the dial deadline, and the
            //    acceptor's cap would bound nothing.
            let flat: String = call.split_whitespace().collect();
            assert!(
                flat.contains(",accept.native_admission") && !flat.contains(",None,)"),
                "a `dispatch_expect_connection_from` call does not hand over \
                 `accept.native_admission`: {call}"
            );
        }
        // The happy path borrows the accept (it is read after the dispatch),
        // so it must take the ticket out of it.
        let happy_call = &happy_window[happy_dispatch.expect("checked above")..];
        let happy_call = &happy_call[..happy_call.find(".await").expect("awaited")];
        let happy_flat: String = happy_call.split_whitespace().collect();
        assert!(
            happy_flat.contains(",accept.native_admission.take(),"),
            "the happy-path dispatch must pass `accept.native_admission.take()`: {happy_call}"
        );
    }

    /// #6247: the relay driver counts a `ConnectFailed` toward the first-hop
    /// fallback only when it names an acceptor whose answer this relay passed
    /// upstream (each answer backing one report), and the `ConnectFailed` arm
    /// offers the fallback before it re-routes.
    ///
    /// Slices of production code bounded by the arm anchors (the
    /// ConnectFailed arm ends at the `Request` arm); each call is required at
    /// statement position, so commenting one out fails the pin. The
    /// per-answer matching itself is unit-tested on `RelayedAcceptors`.
    /// FALSIFY: delete `relayed_acceptors.relayed(relayed_acceptor);` in the
    /// Response arm, replace the `take_backing` derivation of `backed`, or move
    /// the `accept_unreachable_joiner(` call after the
    /// `if state.response_forwarded {` re-route, and this fails.
    #[test]
    fn connect_failed_arm_counts_only_backed_reports_before_rerouting() {
        const SOURCE: &str = include_str!("op_ctx_task.rs");
        let prod_end = SOURCE
            .find("\n#[cfg(test)]\n")
            .expect("expected a `#[cfg(test)]` module in op_ctx_task.rs");
        let prod = &SOURCE[..prod_end];

        fn at_statement(region: &str, needle: &str) -> Option<usize> {
            region.match_indices(needle).map(|(i, _)| i).find(|i| {
                let line_start = region[..*i].rfind('\n').map_or(0, |n| n + 1);
                region[line_start..*i].trim().is_empty()
            })
        }

        let relay_fn = prod
            .find("async fn drive_relay_connect(")
            .expect("drive_relay_connect not found");
        let relay = &prod[relay_fn..];

        // Response arm: each relayed answer is counted.
        let response_arm = relay
            .find("ConnectMsg::Response { payload, .. } => {")
            .expect("relay Response arm not found");
        let rejected_arm = relay[response_arm..]
            .find("ConnectMsg::Rejected {")
            .map(|o| response_arm + o)
            .expect("relay Rejected arm not found after the Response arm");
        let response_region = &relay[response_arm..rejected_arm];
        let read = at_statement(
            response_region,
            "let relayed_acceptor = payload.acceptor.socket_addr();",
        )
        .expect("the relay Response arm no longer reads the relayed acceptor's address");
        let recorded = at_statement(
            response_region,
            "relayed_acceptors.relayed(relayed_acceptor);",
        )
        .expect(
            "the relay Response arm no longer records relayed acceptor answers; \
                 a ConnectFailed must be backed by one before it counts (#6247)",
        );
        assert!(read < recorded);

        // ConnectFailed arm: backing check, then the fallback, then re-route.
        let cf_arm = relay
            .find("ConnectMsg::ConnectFailed {\n                failed_acceptor_addr,")
            .expect("relay ConnectFailed arm not found");
        let cf_end = relay[cf_arm..]
            .find("ConnectMsg::Request { .. } => {")
            .map(|o| cf_arm + o)
            .expect("relay Request arm not found after the ConnectFailed arm");
        let arm = &relay[cf_arm..cf_end];
        let backed = at_statement(
            arm,
            "let backed = from_upstream && relayed_acceptors.take_backing(failed_acceptor_addr);",
        )
        .expect("ConnectFailed arm no longer derives `backed` from relayed answers");
        let offer = arm
            .find("state.accept_unreachable_joiner(&RelayEnv::new(op_manager), backed)")
            .expect("ConnectFailed arm no longer offers the first-hop fallback with `backed`");
        let offer_line = arm[..offer].rfind('\n').map_or(0, |n| n + 1);
        assert!(
            !arm[offer_line..offer].trim_start().starts_with("//"),
            "the first-hop fallback call is commented out"
        );
        let reroute = at_statement(arm, "if state.response_forwarded {")
            .expect("ConnectFailed arm re-route not found");
        assert!(
            backed < offer && offer < reroute,
            "the ConnectFailed arm must derive `backed`, then offer the first-hop \
             fallback, then re-route (#6247)"
        );
    }

    /// #6735: the relay driver counts a `Rejected` toward the first-hop
    /// fallback at most once per failed transaction (only in the terminal
    /// `!retry_forwarded && !retry_accepted` branch before forwarding
    /// `Rejected` upstream), gated on a real (non-synthetic) downstream
    /// `Rejected`, no relayed `Response` in the transaction, non-degenerate
    /// initial routing budgets (`ttl >= max_ttl.min(MIN_REJECTED_FALLBACK_TTL)`
    /// (5) and `>= 2`, `uphill_budget >= MIN_REJECTED_FALLBACK_UPHILL_BUDGET`
    /// (4)), and a sparse incoming `visited` bloom filter
    /// (`<= MAX_REJECTED_FALLBACK_VISITED_BITS` (40)).
    ///
    /// Strips `//` comments and requires statement position so commenting
    /// out any guard or call fails the pin.
    #[test]
    fn rejected_arm_counts_only_backed_reports_before_forwarding_rejected() {
        const SOURCE: &str = include_str!("op_ctx_task.rs");
        let prod_end = SOURCE
            .find("\n#[cfg(test)]\n")
            .expect("expected a `#[cfg(test)]` module in op_ctx_task.rs");
        let prod: String = SOURCE[..prod_end]
            .lines()
            .map(|line| line.split_once("//").map_or(line, |(code, _)| code))
            .collect::<Vec<_>>()
            .join("\n");

        fn at_statement(region: &str, needle: &str) -> Option<usize> {
            region.match_indices(needle).map(|(i, _)| i).find(|i| {
                let line_start = region[..*i].rfind('\n').map_or(0, |n| n + 1);
                region[line_start..*i].trim().is_empty()
            })
        }

        let relay_fn = prod
            .find("async fn drive_relay_connect_with_env<")
            .expect("drive_relay_connect_with_env not found");
        let relay = &prod[relay_fn..];

        // Response arm marks relayed_any_response so a later re-route Rejected
        // does not double-count a transaction already governed by ConnectFailed.
        let response_arm = relay
            .find("ConnectMsg::Response { payload, .. } => {")
            .expect("relay Response arm not found");
        let rejected_arm = relay[response_arm..]
            .find("ConnectMsg::Rejected {")
            .map(|o| response_arm + o)
            .expect("relay Rejected arm not found");
        let response_region = &relay[response_arm..rejected_arm];
        assert!(
            at_statement(response_region, "relayed_any_response = true;").is_some(),
            "Response arm must set `relayed_any_response = true` (#6735)"
        );

        let obs_arm = relay[rejected_arm..]
            .find("ConnectMsg::ObservedAddress {")
            .map(|o| rejected_arm + o)
            .expect("relay ObservedAddress arm not found after Rejected arm");
        let arm = &relay[rejected_arm..obs_arm];
        let synthetic_branch = at_statement(arm, "if is_synthetic_retry {")
            .expect("Rejected arm synthetic retry branch not found");
        let synthetic_else = arm[synthetic_branch..]
            .find("} else {")
            .map(|o| synthetic_branch + o)
            .expect("Rejected arm non-synthetic else branch not found");
        let saw_real = at_statement(arm, "saw_downstream_rejected = true;")
            .expect("Rejected arm must mark `saw_downstream_rejected = true` on real replies");
        let terminal = at_statement(arm, "if !retry_forwarded && !retry_accepted {")
            .expect("Rejected arm terminal branch not found");
        assert!(
            synthetic_else < saw_real && saw_real < terminal,
            "`saw_downstream_rejected = true;` must sit inside the non-synthetic `else` branch (#6735)"
        );
        let terminal_region = &arm[terminal..];
        let backed_decl = at_statement(terminal_region, "let rejected_backed =")
            .expect("terminal Rejected branch must derive `rejected_backed` at statement position");
        let backed_stmt = &terminal_region[backed_decl
            ..backed_decl
                + terminal_region[backed_decl..]
                    .find(';')
                    .expect("rejected_backed statement end")];
        let backed_flat: String = backed_stmt.split_whitespace().collect();
        for clause in [
            "saw_downstream_rejected",
            "!relayed_any_response",
            "initial_ttl>=min_rejected_ttl",
            "initial_ttl>=2",
            "initial_uphill_budget>=MIN_REJECTED_FALLBACK_UPHILL_BUDGET",
            "initial_visited_bits<=MAX_REJECTED_FALLBACK_VISITED_BITS",
        ] {
            assert!(
                backed_flat.contains(clause),
                "`rejected_backed` must include `{clause}`, got `{backed_stmt}` (#6735)"
            );
        }
        let offer = at_statement(
            terminal_region,
            "if let Some(accept) = state.accept_rejected_joiner(&env, rejected_backed) {",
        )
        .expect("terminal Rejected branch must offer first-hop fallback at statement position");
        let send_rejected = terminal_region
            .find("NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Rejected {")
            .expect("terminal Rejected branch must forward Rejected upstream when not accepted");
        assert!(
            backed_decl < offer && offer < send_rejected,
            "Rejected arm must derive `rejected_backed` and offer the first-hop \
             fallback inside `!retry_forwarded && !retry_accepted` before sending \
             Rejected upstream (#6735)"
        );
    }

    /// Pins the wiring of the lattice-probe miss report (#5814), which the
    /// model test in `ring/lattice_degree_model.rs` exercises only through the
    /// shared predicate and scheduler: (1) the maintenance loop tags its
    /// route-to-self probe as `ClientConnectKind::LatticeProbe` and nothing
    /// else, and `acquire_new` forwards the kind; (2) the client driver, after a
    /// successful hole punch, classifies each probe acceptor with
    /// `record_lattice_probe_result`, and does not drop it. Without (2) the
    /// scheduler never learns the lattice is tight, probes forever, and degree
    /// creeps.
    #[test]
    fn lattice_probe_miss_is_wired() {
        const DRIVER: &str = include_str!("op_ctx_task.rs");
        const RING: &str = include_str!("../../ring.rs");
        // Production code only (before the first test module), with `//`
        // comments removed so a commented-out call does not count.
        let prod = |src: &str| -> String {
            src[..src
                .find("\n#[cfg(test)]\nmod ")
                .expect("expected a `#[cfg(test)]` test module")]
                .lines()
                .map(|line| line.split_once("//").map_or(line, |(code, _)| code))
                .collect::<Vec<_>>()
                .join("\n")
        };
        // Whitespace removed, so formatting changes do not matter.
        let squash = |s: &str| -> String { s.split_whitespace().collect() };
        // The item starting at `start`, up to its closing line `end`, squashed.
        let item = |src: &str, start: &str, end: &str| -> String {
            let rest = &src[src
                .find(start)
                .unwrap_or_else(|| panic!("{start} not found"))..];
            squash(&rest[..rest.find(end).unwrap_or_else(|| panic!("end of {start}"))])
        };

        // (1) ring.rs, inside `connection_maintenance`: the scheduler reads
        // this peer's connection manager before the acquisition drain, and
        // exactly one acquisition is tagged as a lattice probe (chosen by the
        // probe-target comparison, with the scheduler's generation);
        // `acquire_new` forwards the kind; and the router snapshot task
        // exports the miss count.
        let ring = prod(RING);
        let maintenance = item(&ring, "async fn connection_maintenance(", "\n    }\n");
        let tick = maintenance
            .find("lattice_probe.tick_for(&self.connection_manager,")
            .expect("connection_maintenance must drive LatticeProbeScheduler from its own ConnectionManager");
        let drain = maintenance
            .find("whileletSome(ideal_location)=pending_conn_adds.pop_first()")
            .expect("acquisition drain loop not found in connection_maintenance");
        assert!(
            tick < drain,
            "the probe must be scheduled before the drain, so it launches in the same tick"
        );
        assert!(
            maintenance.contains(
                "ifletSome(interval)=outcome.fired{self.connection_manager.record_lattice_probe_issued();pending_conn_adds.insert(me);"
            ),
            "the probe target must be queued only when the scheduler fires"
        );
        assert!(
            maintenance.contains("#[cfg(not(test))]letprobe_timing=lattice_probe_timing::production();")
                && maintenance.contains(
                    "LatticeProbeScheduler::new(self.time_source.now(),self.connection_manager.lattice_probe_misses(),probe_timing,)"
                ),
            "connection_maintenance must run the scheduler on the production timing"
        );
        assert!(
            maintenance.contains(
                "GlobalRng::random_range(lattice_probe_timing::JITTER_LOW..=lattice_probe_timing::JITTER_HIGH,)"
            ),
            "the probe intervals must be jittered with the production bounds"
        );
        assert_eq!(
            squash(&ring)
                .matches("ClientConnectKind::LatticeProbe{")
                .count(),
            1,
            "ring.rs must tag exactly one acquisition as a lattice probe"
        );
        assert!(
            maintenance.contains(
                "iflattice_probe_target==Some(ideal_location){ClientConnectKind::LatticeProbe{generation:lattice_probe.generation(),}"
            ),
            "the drain in connection_maintenance must tag the probe target with the current generation"
        );
        let acquire = item(&ring, "async fn acquire_new(", "\n    }\n");
        assert!(
            acquire.contains("kind:ClientConnectKind,")
                && acquire.contains("ideal_location,None,kind,)"),
            "acquire_new must forward its kind to start_client_connect"
        );
        let snapshot = item(
            &ring,
            "async fn emit_router_snapshot_telemetry(",
            "\n    }\n",
        );
        assert!(
            snapshot.contains("snapshot.lattice_probe_misses=Some(cm.lattice_probe_miss_total());"),
            "the router snapshot task must export the probe miss count"
        );

        // (2) The client driver threads the kind through and classifies every
        // lattice-probe acceptor for the probe's generation once the hole-punch
        // result is known, before the failure branch can `continue`, and
        // never drops it.
        let driver = prod(DRIVER);
        let start = item(
            &driver,
            "pub(crate) async fn start_client_connect(",
            "\n}\n",
        );
        assert!(
            start.contains("kind:ClientConnectKind,") && start.contains("overall_timeout,kind,)"),
            "start_client_connect must forward its kind to start_client_connect_counted"
        );
        let counted = item(
            &driver,
            "pub(crate) async fn start_client_connect_counted(",
            "\n}\n",
        );
        assert!(
            counted.contains("kind:ClientConnectKind,")
                && counted.contains("op_manager,kind,sent_offer,&mutconnected,);"),
            "start_client_connect_counted must forward its kind to the driver"
        );
        let body = item(&driver, "async fn drive_client_connect(", "\n}\n");
        let joined = body
            .find("\"connectdriver:joinedpeer\"")
            .expect("hole-punch result handling not found");
        let gate = body
            .find("ifletClientConnectKind::LatticeProbe{generation}=kind{")
            .expect("lattice-probe miss report not found in drive_client_connect");
        let failed = body
            .find("if!hole_punch_ok{")
            .expect("hole-punch failure branch not found");
        assert!(
            joined < gate && gate < failed,
            "the miss report must run once the hole-punch result is known and before the \
             failure branch can `continue`, so a cap-refused acceptor still counts"
        );
        let gate_block = &body[gate..failed];
        assert!(
            gate_block.contains(
                "ifcm.record_lattice_probe_result(Location::from_address(&connected_addr),connected_addr,generation,hole_punch_ok,cm.at_max_connections(),)"
            ),
            "every probe acceptor must be classified, for the probe's generation"
        );
        assert!(
            !body.contains("NodeEvent::DropConnection(acceptor_addr")
                && !gate_block.contains("continue;"),
            "a probe acceptor must be kept (a dropped link stays dead on the far end)"
        );
    }
}

/// Behaviour of the client driver while this peer has no ring connection
/// (#5858), against a real `OpManager` whose event-loop notifications this
/// test answers itself. Paused time: hole-punch delays and long silences cost
/// nothing.
#[cfg(test)]
mod driver_timing_tests {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::sync::Arc;
    use std::time::Duration;

    use either::Either;
    use tokio::sync::mpsc;
    use tokio::time::Instant;

    use super::{ClientConnectEnd, ClientConnectKind};
    use crate::message::{NetMessage, NetMessageV1, NodeEvent, Transaction};
    use crate::node::{OpManager, WaiterReply};
    use crate::operations::connect::bootstrap::GATEWAY_ANSWER_DEADLINE;
    use crate::operations::connect::{ConnectMsg, ConnectResponse};
    use crate::ring::{Location, PeerKeyLocation};
    use crate::transport::TransportKeypair;
    use crate::transport::connection_handler::NAT_TRAVERSAL_DEADLINE;

    /// [`super::drive_client_connect`] without the connected count.
    #[allow(clippy::too_many_arguments)]
    async fn drive_client_connect_inner(
        tx: Transaction,
        gateway: PeerKeyLocation,
        gateway_addr: SocketAddr,
        desired_location: Location,
        target_connections: usize,
        started_without_address: bool,
        receiver: mpsc::Receiver<WaiterReply>,
        op_manager: &OpManager,
        kind: ClientConnectKind,
    ) -> Result<ClientConnectEnd, crate::operations::OpError> {
        let mut connected = 0;
        super::drive_client_connect(
            tx,
            gateway,
            gateway_addr,
            desired_location,
            target_connections,
            started_without_address,
            receiver,
            None,
            op_manager,
            kind,
            Some(super::super::native::NativeOffer::capable(0)),
            &mut connected,
        )
        .await
    }

    async fn op_manager_with_events(
        id: &str,
    ) -> (
        Arc<OpManager>,
        mpsc::Receiver<Either<NetMessage, NodeEvent>>,
    ) {
        let (op_manager, events, op_execution) = op_manager_with_channels(id).await;
        std::mem::forget(op_execution);
        (op_manager, events)
    }

    async fn op_manager_with_channels(
        id: &str,
    ) -> (
        Arc<OpManager>,
        mpsc::Receiver<Either<NetMessage, NodeEvent>>,
        mpsc::Receiver<(mpsc::Sender<WaiterReply>, NetMessage, Option<SocketAddr>)>,
    ) {
        op_manager_at(id, true, None).await
    }

    async fn gateway_op_manager_with_channels(
        id: &str,
    ) -> (
        Arc<OpManager>,
        mpsc::Receiver<Either<NetMessage, NodeEvent>>,
        mpsc::Receiver<(mpsc::Sender<WaiterReply>, NetMessage, Option<SocketAddr>)>,
    ) {
        op_manager_at_with_role(id, true, None, true).await
    }

    /// A fresh joiner: it does not know its own address yet, so its gateway
    /// joins expect an `ObservedAddress`.
    async fn unaddressed_op_manager(
        id: &str,
    ) -> (
        Arc<OpManager>,
        mpsc::Receiver<Either<NetMessage, NodeEvent>>,
        mpsc::Receiver<(mpsc::Sender<WaiterReply>, NetMessage, Option<SocketAddr>)>,
    ) {
        op_manager_at(id, false, None).await
    }

    const GATEWAY_PORTS: [u16; 7] = [24862, 24864, 24867, 24868, 24869, 24882, 24883];

    /// The second address of the gateway at `port` (one of [`GATEWAY_PORTS`]).
    fn other_gateway_addr(port: u16) -> SocketAddr {
        SocketAddr::from(([0x2001, 0xdb8, 0, 0, 0, 0, 0, 1], port))
    }

    async fn op_manager_at(
        id: &str,
        addressed: bool,
        native_override: Option<u8>,
    ) -> (
        Arc<OpManager>,
        mpsc::Receiver<Either<NetMessage, NodeEvent>>,
        mpsc::Receiver<(mpsc::Sender<WaiterReply>, NetMessage, Option<SocketAddr>)>,
    ) {
        op_manager_at_with_role(id, addressed, native_override, false).await
    }

    async fn op_manager_at_with_role(
        id: &str,
        addressed: bool,
        native_override: Option<u8>,
        is_gateway: bool,
    ) -> (
        Arc<OpManager>,
        mpsc::Receiver<Either<NetMessage, NodeEvent>>,
        mpsc::Receiver<(mpsc::Sender<WaiterReply>, NetMessage, Option<SocketAddr>)>,
    ) {
        let config_args = crate::config::ConfigArgs {
            id: Some(id.to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let mut node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        if is_gateway {
            node_config.is_gateway = true;
        }
        node_config.native_connect_override = native_override;
        // The ports the liveness tests use as gateways; anything else is a
        // non-gateway first hop.
        for port in GATEWAY_PORTS {
            let gateway = peer(port);
            let location = Location::from_address(&gateway.socket_addr().unwrap());
            node_config.gateways.push(
                crate::node::InitPeerNode::new(gateway, location)
                    .with_other_addresses(vec![other_gateway_addr(port)]),
            );
        }
        let (notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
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
        // Not attached to its ring: the ring's maintenance loop then parks
        // instead of running its own zero-connection bootstrap through the
        // gateways configured above, which would send CONNECTs these tests
        // do not expect and count join attempts in the process-global
        // network_status that other tests assert on.
        if addressed {
            op_manager
                .ring
                .connection_manager
                .set_own_addr_local_for_test("127.0.0.1:14858".parse().unwrap());
        } else {
            op_manager.ring.connection_manager.clear_own_addr_for_test();
        }
        std::mem::forget((ch_channel, result_router_rx));
        (
            op_manager,
            notification_rx.notifications_receiver,
            notification_rx.op_execution_receiver,
        )
    }

    fn peer(port: u16) -> PeerKeyLocation {
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
        PeerKeyLocation::new(TransportKeypair::new().public().clone(), addr)
    }

    fn response(tx: Transaction, acceptor: &PeerKeyLocation) -> WaiterReply {
        WaiterReply::Reply(NetMessage::V1(NetMessageV1::Connect(
            ConnectMsg::Response {
                id: tx,
                payload: ConnectResponse {
                    acceptor: acceptor.clone(),
                    native_decision: None,
                },
            },
        )))
    }

    /// Answers `ConnectPeer` like the event loop: an `unreachable` acceptor
    /// fails after the NAT traversal deadline; any other acceptor connects if
    /// it is dialled within its own punch window, which opens when its
    /// Response was sent (`t0`). Returns when each acceptor was dialled.
    fn fake_event_loop(
        mut events: mpsc::Receiver<Either<NetMessage, NodeEvent>>,
        unreachable: SocketAddr,
        t0: Instant,
    ) -> tokio::task::JoinHandle<Vec<(SocketAddr, Duration)>> {
        tokio::spawn(async move {
            let mut dialled = Vec::new();
            while let Some(event) = events.recv().await {
                let Either::Right(NodeEvent::ConnectPeer { peer, callback, .. }) = event else {
                    continue;
                };
                let addr = peer.socket_addr().expect("acceptor address");
                let at = t0.elapsed();
                dialled.push((addr, at));
                let in_window = at < NAT_TRAVERSAL_DEADLINE;
                tokio::spawn(async move {
                    tokio::time::sleep(NAT_TRAVERSAL_DEADLINE).await;
                    let result = if addr != unreachable && in_window {
                        Ok((addr, None))
                    } else {
                        Err(None)
                    };
                    // The driver may already have ended; nothing to do then.
                    callback.send(result).await.ok();
                });
                if dialled.len() == 2 {
                    return dialled;
                }
            }
            dialled
        })
    }

    #[tokio::test(start_paused = true)]
    async fn a_reachable_acceptor_is_dialled_while_an_unreachable_one_is_still_failing() {
        let (op_manager, events) = op_manager_with_events("driver-concurrent-dials").await;
        let gateway = peer(24858);
        let (unreachable, reachable) = (peer(24859), peer(24860));
        let tx = Transaction::new::<ConnectMsg>();
        let (replies_tx, replies_rx) = mpsc::channel(8);
        let t0 = Instant::now();
        let fake = fake_event_loop(events, unreachable.socket_addr().unwrap(), t0);
        replies_tx.send(response(tx, &unreachable)).await.unwrap();
        replies_tx.send(response(tx, &reachable)).await.unwrap();

        let driver = drive_client_connect_inner(
            tx,
            gateway.clone(),
            gateway.socket_addr().unwrap(),
            Location::new(0.5),
            op_manager.ring.connection_manager.min_connections,
            false,
            replies_rx,
            &op_manager,
            ClientConnectKind::Standard,
        );
        let dialled = tokio::select! {
            dialled = fake => dialled.expect("fake event loop"),
            _ = driver => panic!("driver ended before both acceptors were dialled"),
        };
        let reachable_at = dialled
            .iter()
            .find(|(a, _)| Some(*a) == reachable.socket_addr())
            .map(|(_, at)| *at)
            .expect("the reachable acceptor must be dialled");
        assert!(
            reachable_at < NAT_TRAVERSAL_DEADLINE,
            "the reachable acceptor was dialled {reachable_at:?} after its Response, after its \
             punch window closed: the driver waited for the unreachable one first"
        );
        drop(replies_tx);
    }

    /// While alive, the driver's handling of `ObservedAddress` (which calls
    /// `set_own_addr`) leaves the process-global `network_status` address
    /// alone, as for a simulated node, so these tests cannot race
    /// `test_set_own_addr_atomic_with_network_status`. The test runtime is
    /// single-threaded, so the thread-local marker covers the driver.
    struct NoGlobalAddress;

    impl NoGlobalAddress {
        fn new() -> Self {
            crate::ring::topology_registry::set_current_network_name("driver-timing-tests");
            Self
        }
    }

    impl Drop for NoGlobalAddress {
        fn drop(&mut self) {
            crate::ring::topology_registry::clear_current_network_name();
        }
    }

    fn observed_address(tx: Transaction) -> WaiterReply {
        WaiterReply::Reply(NetMessage::V1(NetMessageV1::Connect(
            ConnectMsg::ObservedAddress {
                id: tx,
                address: "127.0.0.1:14858".parse().unwrap(),
            },
        )))
    }

    /// A bootstrapping CONNECT is not cut short by silence (#5858): live
    /// replies are often slow, so it keeps collecting, and a re-routed
    /// acceptor that answers 30 s after a failed dial is still dialled.
    #[tokio::test(start_paused = true)]
    async fn a_bootstrapping_connect_keeps_collecting_through_a_long_silence() {
        let _marker = NoGlobalAddress::new();
        let (op_manager, events) = op_manager_with_events("driver-bootstrap-slow").await;
        let gateway = peer(24875);
        let (bad, late) = (peer(24876), peer(24877));
        let log = scripted_event_loop(events, vec![bad.socket_addr().unwrap()]);
        let tx = Transaction::new::<ConnectMsg>();
        let (replies_tx, replies_rx) = mpsc::channel(8);
        replies_tx.send(observed_address(tx)).await.unwrap();
        replies_tx.send(response(tx, &bad)).await.unwrap();
        let late_reply = late.clone();
        let feeder = async move {
            tokio::time::sleep(Duration::from_secs(30)).await;
            replies_tx.send(response(tx, &late_reply)).await.unwrap();
            tokio::time::sleep(Duration::from_secs(10)).await;
            // The transaction ends.
            drop(replies_tx);
        };
        let started = Instant::now();
        let (end, ()) = tokio::join!(
            drive_client_connect_inner(
                tx,
                gateway.clone(),
                gateway.socket_addr().unwrap(),
                Location::new(0.5),
                op_manager.ring.connection_manager.min_connections,
                true,
                replies_rx,
                &op_manager,
                ClientConnectKind::Standard,
            ),
            feeder
        );
        assert_eq!(end.expect("driver result"), ClientConnectEnd::Finished);
        assert!(
            started.elapsed() >= Duration::from_secs(40),
            "the CONNECT ended after {:?}, before its replies stopped",
            started.elapsed()
        );
        let log = log.lock();
        assert_eq!(log.connect_failed, vec![bad.socket_addr().unwrap()]);
        assert!(
            log.dials
                .iter()
                .any(|(a, _)| Some(*a) == late.socket_addr()),
            "the late acceptor must be dialled; dials {:?}",
            log.dials
        );
    }

    /// The relay's "holds a transport to the joiner" input, read from the
    /// ring when it decides: a ring connection under the joiner's key (at any
    /// address), a ring connection at the joiner's address (under any key),
    /// or a transient transport at its address. Each is read live, so one
    /// made after the request arrived counts.
    #[tokio::test(start_paused = true)]
    async fn the_relay_reads_held_transports_from_the_ring_when_it_decides() {
        use crate::operations::connect::{RelayContext, RelayEnv};
        let (op_manager, events) = op_manager_with_events("relay-holds-transport").await;
        std::mem::forget(events);
        let connections = &op_manager.ring.connection_manager;
        let env = RelayEnv::new(&op_manager);

        let by_key = peer(24901);
        assert!(!env.holds_transport_to(&by_key), "nothing held yet");
        let other_addr = peer(24902).socket_addr().unwrap();
        assert!(connections.add_connection(
            Location::from_address(&other_addr),
            other_addr,
            by_key.pub_key().clone(),
            false,
        ));
        assert!(env.holds_transport_to(&by_key), "same key, other address");

        let by_addr = peer(24903);
        let addr = by_addr.socket_addr().unwrap();
        assert!(!env.holds_transport_to(&by_addr));
        assert!(connections.add_connection(
            Location::from_address(&addr),
            addr,
            TransportKeypair::new().public().clone(),
            false,
        ));
        assert!(env.holds_transport_to(&by_addr), "same address, other key");

        let transient = peer(24904);
        assert!(!env.holds_transport_to(&transient));
        assert!(connections.try_register_transient(transient.socket_addr().unwrap(), None));
        assert!(env.holds_transport_to(&transient), "a transient transport");

        // A gateway's joiner that has not been promoted: its transient entry
        // expires after the TTL while the bridge keeps the transport open.
        let unpromoted = peer(24906);
        let addr = unpromoted.socket_addr().unwrap();
        connections.note_transport_open(addr);
        assert!(connections.try_register_transient(addr, None));
        tokio::time::advance(connections.transient_ttl() + Duration::from_secs(1)).await;
        connections.cleanup_expired_transients();
        assert!(
            !connections.is_transient(addr),
            "premise: the entry expired"
        );
        assert!(
            env.holds_transport_to(&unpromoted),
            "the transport is still open past the transient TTL"
        );
        connections.note_transport_closed(addr);
        assert!(!env.holds_transport_to(&unpromoted), "closed");

        assert!(!env.holds_transport_to(&peer(24905)));
    }

    #[tokio::test(start_paused = true)]
    async fn a_connected_peers_connect_keeps_collecting_acceptors() {
        let (op_manager, events) = op_manager_with_events("driver-connected-peer").await;
        std::mem::forget(events);
        let existing = peer(24863);
        let addr = existing.socket_addr().unwrap();
        assert!(op_manager.ring.connection_manager.add_connection(
            Location::from_address(&addr),
            addr,
            existing.pub_key().clone(),
            false,
        ));
        let gateway = peer(24864);
        let tx = Transaction::new::<ConnectMsg>();
        let (replies_tx, replies_rx) = mpsc::channel(8);
        let outcome = tokio::time::timeout(
            Duration::from_secs(30),
            drive_client_connect_inner(
                tx,
                gateway.clone(),
                gateway.socket_addr().unwrap(),
                Location::new(0.5),
                op_manager.ring.connection_manager.min_connections,
                false,
                replies_rx,
                &op_manager,
                ClientConnectKind::Standard,
            ),
        )
        .await;
        assert!(
            outcome.is_err(),
            "a peer with a ring connection keeps its TTL-bounded collection"
        );
        drop(replies_tx);
    }

    /// Plays the event loop and the gateway: each request is answered with
    /// `answer(tx)`, if any, and its reply channel is then held open, so the
    /// CONNECT runs until the caller's overall timeout.
    fn scripted_gateway(
        mut op_execution: mpsc::Receiver<(
            mpsc::Sender<WaiterReply>,
            NetMessage,
            Option<SocketAddr>,
        )>,
        answer: fn(Transaction) -> Option<WaiterReply>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Some((reply, msg, _target)) = op_execution.recv().await {
                if let NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { id, .. })) = msg {
                    if let Some(first) = answer(id) {
                        reply.send(first).await.ok();
                    }
                }
                held.push(reply);
            }
        })
    }

    fn drops_link(
        events: &mut mpsc::Receiver<Either<NetMessage, NodeEvent>>,
        gateway_addr: SocketAddr,
    ) -> bool {
        let mut dropped = false;
        while let Ok(event) = events.try_recv() {
            if matches!(event, Either::Right(NodeEvent::DropStaleGatewayLink { addr, .. }) if addr == gateway_addr)
            {
                dropped = true;
            }
        }
        dropped
    }

    /// One CONNECT through the real entry point, ended by an overall timeout
    /// past the gateway answer deadline.
    async fn connect_once(
        op_manager: &OpManager,
        gateway: &PeerKeyLocation,
        kind: ClientConnectKind,
    ) {
        let own = op_manager.ring.connection_manager.own_location();
        super::start_client_connect(
            Transaction::new::<ConnectMsg>(),
            gateway.clone(),
            gateway.socket_addr().unwrap(),
            op_manager,
            own,
            Location::new(0.5),
            Some(GATEWAY_ANSWER_DEADLINE + Duration::from_secs(5)),
            kind,
        )
        .await
        .expect("driver result");
    }

    /// Two gateway joins in a row through `gateway_addr`, each answered with
    /// `answer`; returns whether the first, then the second, dropped the link.
    async fn two_joins(
        id: &str,
        port: u16,
        addressed: bool,
        answer: fn(Transaction) -> Option<WaiterReply>,
    ) -> (bool, bool) {
        let _marker = NoGlobalAddress::new();
        let (op_manager, mut events, op_execution) = op_manager_at(id, addressed, None).await;
        let gateway = peer(port);
        let gateway_addr = gateway.socket_addr().unwrap();
        let script = scripted_gateway(op_execution, answer);
        connect_once(&op_manager, &gateway, ClientConnectKind::Standard).await;
        let first = drops_link(&mut events, gateway_addr);
        connect_once(&op_manager, &gateway, ClientConnectKind::Standard).await;
        let second = drops_link(&mut events, gateway_addr);
        script.abort();
        (first, second)
    }

    /// Through the real entry point: gateway joins with no `ObservedAddress`
    /// by the deadline drop the link on the second in a row, while the join
    /// is still running.
    #[tokio::test(start_paused = true)]
    async fn start_client_connect_drops_a_gateway_link_that_never_answers() {
        let (first, second) = two_joins("driver-dead-link-entry", 24867, false, |_| None).await;
        assert!(
            !first,
            "one silent round may be a slow gateway: the link must be kept"
        );
        assert!(
            second,
            "a second silent round in a row must drop the link for a redial"
        );
    }

    /// Gateway liveness is the gateway's own `ObservedAddress`, not whether an
    /// acceptor answered: with it the link is kept however quiet the rest of
    /// the CONNECT is, and an acceptor's Response alone does not show it.
    #[tokio::test(start_paused = true)]
    async fn gateway_liveness_is_the_gateways_observed_address() {
        let answered = two_joins("driver-liveness-observed", 24862, false, |tx| {
            Some(observed_address(tx))
        })
        .await;
        assert_eq!(
            answered,
            (false, false),
            "a gateway that answers keeps its link"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_acceptor_response_alone_does_not_show_the_gateway_link() {
        let acceptor_only = two_joins("driver-liveness-response", 24864, false, |tx| {
            Some(response(tx, &peer(24863)))
        })
        .await;
        assert_eq!(
            acceptor_only,
            (false, true),
            "an acceptor's Response without the gateway's ObservedAddress does not show the link"
        );
    }

    /// A slow gateway is not a dead one: two overlapping joins whose
    /// `ObservedAddress` arrives 10 s after each request, inside the deadline,
    /// keep the link.
    #[tokio::test(start_paused = true)]
    async fn a_gateway_that_answers_within_the_deadline_keeps_its_link() {
        let _marker = NoGlobalAddress::new();
        let (op_manager, mut events, mut op_execution) =
            unaddressed_op_manager("driver-liveness-slow").await;
        let gateway = peer(24882);
        let gateway_addr = gateway.socket_addr().unwrap();
        let script = tokio::spawn(async move {
            let mut answers = Vec::new();
            while let Some((reply, msg, _target)) = op_execution.recv().await {
                if let NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { id, .. })) = msg {
                    answers.push(tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_secs(10)).await;
                        reply.send(observed_address(id)).await.ok();
                        // Hold the channel open: the join runs to its timeout.
                        std::future::pending::<()>().await;
                    }));
                }
            }
        });
        tokio::join!(
            connect_once(&op_manager, &gateway, ClientConnectKind::Standard),
            connect_once(&op_manager, &gateway, ClientConnectKind::Standard),
        );
        assert!(
            !drops_link(&mut events, gateway_addr),
            "answers inside the deadline must not count as silence"
        );
        script.abort();
    }

    /// Overlapping joins through one gateway are judged against when each
    /// was sent (review item 8): a join sent before the gateway's last answer
    /// says nothing about the link now. Join A (t=0) goes unanswered, join B
    /// (t=5 s) is answered at once; A's deadline then passes, and one more
    /// unanswered join C must not make A and C two silent rounds in a row.
    #[tokio::test(start_paused = true)]
    async fn an_overlapping_join_sent_before_the_gateways_answer_is_not_counted() {
        let _marker = NoGlobalAddress::new();
        let (op_manager, mut events, mut op_execution) =
            unaddressed_op_manager("driver-liveness-overlap").await;
        let gateway = peer(24883);
        let gateway_addr = gateway.socket_addr().unwrap();
        let script = tokio::spawn(async move {
            let mut held = Vec::new();
            let mut nth = 0;
            while let Some((reply, msg, _target)) = op_execution.recv().await {
                if let NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { id, .. })) = msg {
                    nth += 1;
                    if nth == 2 {
                        reply.send(observed_address(id)).await.ok();
                    }
                }
                held.push(reply);
            }
        });
        let a = connect_once(&op_manager, &gateway, ClientConnectKind::Standard);
        let b = async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            connect_once(&op_manager, &gateway, ClientConnectKind::Standard).await;
            // B's ObservedAddress taught this peer its address; C starts
            // unaddressed again so it is judged.
            op_manager.ring.connection_manager.clear_own_addr_for_test();
        };
        tokio::join!(a, b);
        connect_once(&op_manager, &gateway, ClientConnectKind::Standard).await;
        assert!(
            !drops_link(&mut events, gateway_addr),
            "A was sent before the gateway answered B; it must not count toward a redial"
        );
        script.abort();
    }

    /// A cached-peer reconnect is a Standard join at zero connections too,
    /// but through a peer that is no gateway: its silence says nothing about
    /// a gateway link and never drops one (review nit).
    #[tokio::test(start_paused = true)]
    async fn a_join_through_a_non_gateway_never_counts_toward_a_redial() {
        let (first, second) = two_joins("driver-liveness-cached", 24884, false, |_| None).await;
        assert_eq!((first, second), (false, false));
    }

    /// If the drop of a dead link cannot be queued (the event loop's channel
    /// is gone or full), the recorded redial is undone (Codex re-review P2):
    /// otherwise the link would wait out MIN_REDIAL_INTERVAL for a redial that
    /// never happened.
    #[tokio::test(start_paused = true)]
    async fn a_redial_that_could_not_be_queued_is_undone() {
        let (op_manager, events, op_execution) =
            unaddressed_op_manager("driver-redial-unsent").await;
        // The event loop is gone: every notification fails to queue.
        drop(events);
        let gateway = peer(24867);
        let gateway_addr = gateway.socket_addr().unwrap();
        let script = scripted_gateway(op_execution, |_| None);
        connect_once(&op_manager, &gateway, ClientConnectKind::Standard).await;
        connect_once(&op_manager, &gateway, ClientConnectKind::Standard).await;
        let now = Instant::now();
        assert!(
            op_manager
                .bootstrap_pacer
                .lock()
                .gateway_silent(gateway_addr, now, now),
            "the next silent join must ask for the redial again"
        );
        script.abort();
    }

    /// A peer that knows its address gets no `ObservedAddress`, so silence
    /// proves nothing about its gateway link.
    #[tokio::test(start_paused = true)]
    async fn an_addressed_peers_silent_joins_do_not_drop_the_link() {
        let dropped = two_joins("driver-liveness-addressed", 24869, true, |_| None).await;
        assert_eq!(dropped, (false, false));
    }

    /// A version probe runs outside the bootstrap pacer, so its silence must
    /// not count toward redialling the gateway link: two silent probes and
    /// then one silent join drop nothing.
    #[tokio::test(start_paused = true)]
    async fn a_silent_version_probe_does_not_count_toward_a_redial() {
        let (op_manager, mut events, op_execution) =
            unaddressed_op_manager("driver-probe-silent").await;
        let gateway = peer(24868);
        let gateway_addr = gateway.socket_addr().unwrap();
        let script = scripted_gateway(op_execution, |_| None);
        for _ in 0..2 {
            super::super::gateway_version_probe(&gateway, &op_manager)
                .await
                .expect("silent version probe exits cleanly on timeout");
        }
        connect_once(&op_manager, &gateway, ClientConnectKind::Standard).await;
        assert!(
            !drops_link(&mut events, gateway_addr),
            "a probe's silence redialled the gateway link"
        );
        script.abort();
    }

    /// `gateway_version_probe` (#6703) probes via a handshake-only transient
    /// transport dial (`NodeEvent::ProbeGatewayVersion`) without issuing a
    /// `ConnectMsg::Request`, immediately drops the transient link via
    /// `NodeEvent::DropProbeGatewayLink` once the handshake completes, skips
    /// when the gateway is already in the ring or has a pending reservation,
    /// bounds an unresponsive gateway by `GATEWAY_VERSION_PROBE_TIMEOUT`, and
    /// triggers best-effort teardown if cancelled mid-flight.
    #[tokio::test(start_paused = true)]
    async fn gateway_version_probe_handshake_only_drop_timeout_and_cancel() {
        let (op_manager, mut events, mut op_execution) =
            unaddressed_op_manager("version-probe-handshake-only").await;
        let gateway = peer(24868);
        let gateway_addr = gateway.socket_addr().unwrap();

        // Case 1: Successful handshake emits ProbeGatewayVersion (zero
        // ConnectMsg::Request on op_execution) followed by DropProbeGatewayLink.
        let probe_handle = tokio::spawn({
            let op_manager = op_manager.clone();
            let gateway = gateway.clone();
            async move { super::super::gateway_version_probe(&gateway, &op_manager).await }
        });
        let probe_ev = tokio::time::timeout(Duration::from_secs(1), events.recv())
            .await
            .expect("ProbeGatewayVersion emitted")
            .expect("channel open");
        let Either::Right(NodeEvent::ProbeGatewayVersion {
            gateway: ev_gw,
            callback,
            ..
        }) = probe_ev
        else {
            panic!("expected ProbeGatewayVersion, got {probe_ev:?}");
        };
        assert_eq!(ev_gw.socket_addr(), Some(gateway_addr));
        callback
            .send(Ok((gateway_addr, None)))
            .await
            .expect("deliver handshake success");
        let drop_ev = tokio::time::timeout(Duration::from_secs(1), events.recv())
            .await
            .expect("DropProbeGatewayLink emitted after handshake")
            .expect("channel open");
        let Either::Right(NodeEvent::DropProbeGatewayLink { addr, done }) = drop_ev else {
            panic!("expected DropProbeGatewayLink, got {drop_ev:?}");
        };
        assert_eq!(addr, gateway_addr);
        done.try_send(()).expect("signal drop done");
        probe_handle.await.expect("join").expect("probe returns Ok");
        assert!(
            op_execution.try_recv().is_err(),
            "handshake-only version probe must not send ConnectMsg::Request"
        );
        assert!(
            !op_manager
                .gateway_backoff
                .lock()
                .is_in_backoff(gateway_addr),
            "version probe must not stamp gateway backoff"
        );

        // Case 2: Dial skipped/failed (Err(None)) does not queue DropProbeGatewayLink.
        let probe_handle = tokio::spawn({
            let op_manager = op_manager.clone();
            let gateway = gateway.clone();
            async move { super::super::gateway_version_probe(&gateway, &op_manager).await }
        });
        let probe_ev = tokio::time::timeout(Duration::from_secs(1), events.recv())
            .await
            .expect("ProbeGatewayVersion emitted")
            .expect("channel open");
        let Either::Right(NodeEvent::ProbeGatewayVersion { callback, .. }) = probe_ev else {
            panic!("expected ProbeGatewayVersion, got {probe_ev:?}");
        };
        callback
            .send(Err(None))
            .await
            .expect("deliver skipped/failed dial");
        probe_handle
            .await
            .expect("join")
            .expect("probe returns Ok on skipped dial");
        assert!(
            events.try_recv().is_err(),
            "skipped/failed probe dial must not emit DropProbeGatewayLink"
        );

        // Case 3: Silent gateway hits GATEWAY_VERSION_PROBE_TIMEOUT (~20s)
        // and queues DropProbeGatewayLink without DropStaleGatewayLink.
        let start = Instant::now();
        let probe_handle = tokio::spawn({
            let op_manager = op_manager.clone();
            let gateway = gateway.clone();
            async move { super::super::gateway_version_probe(&gateway, &op_manager).await }
        });
        let probe_ev = tokio::time::timeout(Duration::from_secs(1), events.recv())
            .await
            .expect("ProbeGatewayVersion emitted")
            .expect("channel open");
        let Either::Right(NodeEvent::ProbeGatewayVersion {
            callback: held_callback,
            ..
        }) = probe_ev
        else {
            panic!("expected ProbeGatewayVersion, got {probe_ev:?}");
        };
        let drop_ev = tokio::time::timeout(
            super::super::GATEWAY_VERSION_PROBE_TIMEOUT + Duration::from_secs(2),
            events.recv(),
        )
        .await
        .expect("DropProbeGatewayLink emitted after timeout")
        .expect("channel open");
        assert!(
            held_callback.is_closed(),
            "probe receiver must already be closed before DropProbeGatewayLink is handled on timeout"
        );
        let elapsed = start.elapsed();
        assert!(
            elapsed >= super::super::GATEWAY_VERSION_PROBE_TIMEOUT
                && elapsed < super::super::GATEWAY_VERSION_PROBE_TIMEOUT + Duration::from_secs(2),
            "silent probe must exit at GATEWAY_VERSION_PROBE_TIMEOUT ({:?}), got {elapsed:?}",
            super::super::GATEWAY_VERSION_PROBE_TIMEOUT
        );
        let Either::Right(NodeEvent::DropProbeGatewayLink { addr, done }) = drop_ev else {
            panic!("expected DropProbeGatewayLink after timeout, got {drop_ev:?}");
        };
        assert_eq!(addr, gateway_addr);
        done.try_send(()).expect("signal drop done");
        probe_handle
            .await
            .expect("join")
            .expect("timed out probe returns Ok");
        assert!(
            events.try_recv().is_err(),
            "timed out probe must not emit DropStaleGatewayLink or extra events"
        );

        // Case 3b: Dropped callback (Ok(None)) does not emit DropProbeGatewayLink.
        let probe_handle = tokio::spawn({
            let op_manager = op_manager.clone();
            let gateway = gateway.clone();
            async move { super::super::gateway_version_probe(&gateway, &op_manager).await }
        });
        let probe_ev = tokio::time::timeout(Duration::from_secs(1), events.recv())
            .await
            .expect("ProbeGatewayVersion emitted")
            .expect("channel open");
        let Either::Right(NodeEvent::ProbeGatewayVersion { callback, .. }) = probe_ev else {
            panic!("expected ProbeGatewayVersion, got {probe_ev:?}");
        };
        drop(callback);
        probe_handle
            .await
            .expect("join")
            .expect("probe returns Ok when callback closes");
        assert!(
            events.try_recv().is_err(),
            "closed probe callback must not emit DropProbeGatewayLink"
        );

        // Case 4: Cancelling the probe mid-flight queues best-effort
        // DropProbeGatewayLink via its RAII cleanup guard.
        let probe_handle = tokio::spawn({
            let op_manager = op_manager.clone();
            let gateway = gateway.clone();
            async move { super::super::gateway_version_probe(&gateway, &op_manager).await }
        });
        let probe_ev = tokio::time::timeout(Duration::from_secs(1), events.recv())
            .await
            .expect("ProbeGatewayVersion emitted")
            .expect("channel open");
        let Either::Right(NodeEvent::ProbeGatewayVersion {
            callback: held_callback,
            ..
        }) = probe_ev
        else {
            panic!("expected ProbeGatewayVersion, got {probe_ev:?}");
        };
        probe_handle.abort();
        assert!(
            probe_handle.await.is_err(),
            "aborted probe task must report cancellation"
        );
        assert!(
            held_callback.is_closed(),
            "probe receiver must be closed before cancellation DropProbeGatewayLink is handled"
        );
        let cancel_drop = tokio::time::timeout(Duration::from_secs(1), events.recv())
            .await
            .expect("DropProbeGatewayLink emitted on cancellation")
            .expect("channel open");
        assert!(
            matches!(
                cancel_drop,
                Either::Right(NodeEvent::DropProbeGatewayLink { addr, .. }) if addr == gateway_addr
            ),
            "cancellation must emit DropProbeGatewayLink for gateway, got {cancel_drop:?}"
        );

        // Case 5: Pending ring reservation AND established ring connection both
        // skip ProbeGatewayVersion altogether.
        let cm = &op_manager.ring.connection_manager;
        assert!(cm.should_accept(Location::from_address(&gateway_addr), gateway_addr));
        super::super::gateway_version_probe(&gateway, &op_manager)
            .await
            .expect("pending reservation probe returns Ok immediately");
        assert!(
            events.try_recv().is_err(),
            "probe must skip when gateway has a pending ring reservation"
        );
        cm.release_pending_reservation(gateway_addr);

        assert!(cm.add_connection(
            Location::from_address(&gateway_addr),
            gateway_addr,
            gateway.pub_key().clone(),
            true,
        ));
        super::super::gateway_version_probe(&gateway, &op_manager)
            .await
            .expect("ring gateway probe returns Ok immediately");
        assert!(
            events.try_recv().is_err(),
            "probe must skip when gateway is already in ring"
        );
    }

    /// What the scripted event loop saw.
    #[derive(Debug, Default)]
    struct DialLog {
        /// Each acceptor dialled, and when (from the start of the test).
        dials: Vec<(SocketAddr, Duration)>,
        /// Most dials in flight at once.
        max_in_flight: usize,
        /// Acceptors the driver reported to the gateway as failed.
        connect_failed: Vec<SocketAddr>,
        /// The origin each dial was tagged with.
        origins: Vec<crate::transport::NatAttemptOrigin>,
    }

    /// Plays the event loop: every dial takes the NAT traversal deadline and
    /// fails for the acceptors in `unreachable`, connects otherwise.
    fn scripted_event_loop(
        mut events: mpsc::Receiver<Either<NetMessage, NodeEvent>>,
        unreachable: Vec<SocketAddr>,
    ) -> Arc<parking_lot::Mutex<DialLog>> {
        let log = Arc::new(parking_lot::Mutex::new(DialLog::default()));
        let in_flight = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let t0 = Instant::now();
        let shared = log.clone();
        tokio::spawn(async move {
            use std::sync::atomic::Ordering::SeqCst;
            while let Some(event) = events.recv().await {
                match event {
                    Either::Right(NodeEvent::ConnectPeer {
                        peer,
                        callback,
                        origin,
                        ..
                    }) => {
                        let addr = peer.socket_addr().expect("acceptor address");
                        let now_in_flight = in_flight.fetch_add(1, SeqCst) + 1;
                        {
                            let mut log = shared.lock();
                            log.dials.push((addr, t0.elapsed()));
                            log.origins.push(origin);
                            log.max_in_flight = log.max_in_flight.max(now_in_flight);
                        }
                        let ok = !unreachable.contains(&addr);
                        let in_flight = in_flight.clone();
                        tokio::spawn(async move {
                            tokio::time::sleep(NAT_TRAVERSAL_DEADLINE).await;
                            in_flight.fetch_sub(1, SeqCst);
                            let result = if ok { Ok((addr, None)) } else { Err(None) };
                            callback.send(result).await.ok();
                        });
                    }
                    Either::Right(NodeEvent::SendNetMessage { msg, .. }) => {
                        if let NetMessage::V1(NetMessageV1::Connect(ConnectMsg::ConnectFailed {
                            failed_acceptor_addr,
                            ..
                        })) = *msg
                        {
                            shared.lock().connect_failed.push(failed_acceptor_addr);
                        }
                    }
                    Either::Left(_) | Either::Right(_) => {}
                }
            }
        });
        log
    }

    /// Bookkeeping a successful CONNECT must leave, set up to fail first.
    fn record_prior_failures(op_manager: &OpManager, gateway_addr: SocketAddr, desired: Location) {
        op_manager
            .gateway_backoff
            .lock()
            .record_failure(gateway_addr);
        op_manager.ring.record_connection_failure(
            desired,
            crate::ring::ConnectionFailureReason::RoutingFailed,
        );
        op_manager
            .ring
            .connection_manager
            .increment_connect_jitter_failures(Instant::now());
        assert!(
            op_manager
                .gateway_backoff
                .lock()
                .is_in_backoff(gateway_addr)
        );
        assert!(op_manager.ring.is_in_connection_backoff(desired));
        assert!(
            op_manager
                .ring
                .connection_manager
                .connect_jitter_failure_count()
                > 0
        );
    }

    fn assert_success_recorded(
        op_manager: &OpManager,
        gateway_addr: SocketAddr,
        desired: Location,
    ) {
        assert!(
            !op_manager
                .gateway_backoff
                .lock()
                .is_in_backoff(gateway_addr),
            "the gateway's backoff must be cleared"
        );
        assert!(
            !op_manager.ring.is_in_connection_backoff(desired),
            "the target's connection backoff must be cleared"
        );
        assert_eq!(
            op_manager
                .ring
                .connection_manager
                .connect_jitter_failure_count(),
            0,
            "the jitter failure count must be reset"
        );
    }

    /// The dial-queue wait is recorded only once `ConnectPeer` is handed to
    /// the event loop: a dial whose send fails records nothing, and a dial
    /// whose sends were held up counts the time they were held.
    #[tokio::test(start_paused = true)]
    async fn the_dial_queue_wait_is_recorded_only_after_the_dial_is_sent() {
        use crate::transport::metrics::DialQueueWait;
        // The wait log is process-global and keyed only by address, so these
        // ports (24920..=24922) must not be used by any other test in the
        // crate: under plain `cargo test`, a test that dials one of them
        // leaves a wait this test then reads as its own.
        let waits = |p: &PeerKeyLocation| {
            crate::transport::TRANSPORT_METRICS.dial_queue_waits_for(p.socket_addr().unwrap())
        };
        let tx = Transaction::new::<ConnectMsg>();

        // The event loop is gone: the dial is never sent.
        let (op_manager, events) = op_manager_with_events("dial-wait-unsent").await;
        drop(events);
        let unsent = peer(24920);
        assert!(
            super::begin_acceptor_dial(
                &op_manager,
                tx,
                unsent.clone(),
                Instant::now(),
                super::super::native::DialTransport::Udp
            )
            .await
            .is_err(),
            "premise: the dial cannot be sent"
        );
        assert!(waits(&unsent).is_empty(), "an unsent dial records no wait");

        // `ExpectPeerConnection` goes out but `ConnectPeer` cannot: the
        // channel has room for exactly one event, and the event loop stops
        // accepting before taking more.
        let (op_manager, mut events) = op_manager_with_events("dial-wait-half-sent").await;
        while op_manager
            .try_notify_node_event(NodeEvent::TransactionCompleted(tx))
            .is_ok()
        {}
        drop(events.recv().await.expect("a filler event"));
        let half = peer(24922);
        let half_addr = half.socket_addr().unwrap();
        let closing_loop = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(1)).await;
            events.close();
            let mut expected = false;
            while let Some(event) = events.recv().await {
                match event {
                    Either::Right(NodeEvent::ExpectPeerConnection { addr, .. })
                        if addr == half_addr =>
                    {
                        expected = true;
                    }
                    Either::Right(NodeEvent::ConnectPeer { .. }) => panic!("ConnectPeer was sent"),
                    Either::Left(_) | Either::Right(_) => {}
                }
            }
            expected
        });
        assert!(
            super::begin_acceptor_dial(
                &op_manager,
                tx,
                half.clone(),
                Instant::now(),
                super::super::native::DialTransport::Udp
            )
            .await
            .is_err(),
            "premise: ConnectPeer cannot be sent"
        );
        assert!(
            closing_loop.await.expect("event loop"),
            "premise: ExpectPeerConnection was sent"
        );
        assert!(
            waits(&half).is_empty(),
            "a dial whose ConnectPeer was not sent records no wait"
        );

        // The event loop's channel is full and is not drained for 4 s, so the
        // sends block that long: the recorded wait must span it.
        let (op_manager, mut events) = op_manager_with_events("dial-wait-held").await;
        let mut filler = 0usize;
        while op_manager
            .try_notify_node_event(NodeEvent::TransactionCompleted(tx))
            .is_ok()
        {
            filler += 1;
        }
        assert!(filler > 0, "premise: the channel filled");
        let held = peer(24921);
        let answered_at = Instant::now();
        let slow_loop = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(4)).await;
            while let Some(event) = events.recv().await {
                if let Either::Right(NodeEvent::ConnectPeer { callback, .. }) = event {
                    return callback;
                }
            }
            panic!("no ConnectPeer");
        });
        let dial = super::begin_acceptor_dial(
            &op_manager,
            tx,
            held.clone(),
            answered_at,
            super::super::native::DialTransport::Udp,
        )
        .await
        .expect("sent");
        assert_eq!(waits(&held), vec![DialQueueWait::Ge3S]);
        drop(slow_loop.await.expect("event loop"));
        drop(dial);
    }

    /// An acceptor's punch towards the joiner it accepted is tagged
    /// `ConnectAcceptor`.
    #[tokio::test]
    async fn an_acceptors_dial_to_its_joiner_is_tagged_connect_acceptor() {
        let (op_manager, mut events) = op_manager_with_events("acceptor-origin").await;
        let joiner = peer(24880);
        let tx = Transaction::new::<ConnectMsg>();
        super::super::dispatch_expect_connection_from(
            &op_manager,
            tx,
            joiner.clone(),
            None,
            None,
            None,
        )
        .await
        .expect("dispatch");
        loop {
            let event = tokio::time::timeout(Duration::from_secs(5), events.recv())
                .await
                .expect("a ConnectPeer is sent")
                .expect("events open");
            if let Either::Right(NodeEvent::ConnectPeer { peer, origin, .. }) = event {
                assert_eq!(peer, joiner);
                assert_eq!(origin, crate::transport::NatAttemptOrigin::ConnectAcceptor);
                break;
            }
        }
    }

    /// The next `NodeEvent` sent, skipping other events.
    async fn next_node_event<T>(
        events: &mut tokio::sync::mpsc::Receiver<Either<T, NodeEvent>>,
    ) -> NodeEvent {
        loop {
            if let Either::Right(event) = events.recv().await.expect("events open") {
                return event;
            }
        }
    }

    /// An acceptor whose native setup fails at once still waits until
    /// `NATIVE_FALLBACK_AFTER` after its decision before its UDP fallback
    /// (expectation, then dial), so its hole punch overlaps the joiner's.
    #[tokio::test(start_paused = true)]
    async fn an_acceptors_udp_fallback_waits_for_the_common_fallback_time() {
        use super::super::native::{DialTransport, NativeDecision};
        let (op_manager, mut events) = op_manager_with_events("acceptor-fallback-time").await;
        let joiner = peer(24890);
        let tx = Transaction::new::<ConnectMsg>();
        let decided_at = Instant::now();
        super::super::dispatch_expect_connection_from(
            &op_manager,
            tx,
            joiner.clone(),
            Some(NativeDecision::Native),
            None,
            None,
        )
        .await
        .expect("dispatch");
        let NodeEvent::ConnectPeer {
            callback,
            transport: DialTransport::Native { .. },
            ..
        } = next_node_event(&mut events).await
        else {
            panic!("the native dial comes first");
        };
        callback.send(Err(None)).await.expect("callback open");
        let NodeEvent::ExpectPeerConnection { addr, .. } = next_node_event(&mut events).await
        else {
            panic!("the fallback registers the expectation first");
        };
        assert_eq!(Some(addr), joiner.socket_addr());
        assert!(
            Instant::now() >= decided_at + crate::transport::NATIVE_FALLBACK_AFTER,
            "fell back {:?} after the decision",
            Instant::now() - decided_at
        );
        let NodeEvent::ConnectPeer {
            transport: DialTransport::Udp,
            ..
        } = next_node_event(&mut events).await
        else {
            panic!("then dials UDP");
        };
    }

    /// The joiner's UDP fallback starts at its `at`, not before.
    #[tokio::test(start_paused = true)]
    async fn a_joiners_udp_fallback_starts_at_its_time() {
        let (op_manager, mut events) = op_manager_with_events("joiner-fallback-time").await;
        let acceptor = peer(24891);
        let addr = acceptor.socket_addr().unwrap();
        let answered_at = Instant::now();
        let at = answered_at + crate::transport::NATIVE_FALLBACK_AFTER;
        let dial = tokio::spawn(super::udp_fallback_dial(
            (*op_manager).clone(),
            Transaction::new::<ConnectMsg>(),
            acceptor,
            addr,
            at,
            Some(true),
        ));
        let NodeEvent::ExpectPeerConnection { addr: expected, .. } =
            next_node_event(&mut events).await
        else {
            panic!("the fallback registers the expectation first");
        };
        assert_eq!(expected, addr);
        assert!(Instant::now() >= at);
        dial.abort();
    }

    /// Gate 16: a UDP connect after a native dial counts as a rescue only
    /// when the native setup failed on the path (timed out, failed its
    /// handshake, lost its Hello). A local refusal, a UDP or local failure
    /// (no outcome), a closed channel or a success is not one.
    #[test]
    fn only_a_native_path_failure_makes_the_fallback_a_rescue() {
        use crate::transport::NativeSetupOutcome as O;
        for outcome in O::ALL {
            assert_eq!(
                super::native_path_failed(&Some(Err(Some(outcome)))),
                outcome.says_native_failed_on_path(),
                "{outcome:?}"
            );
        }
        assert!(super::native_path_failed(&Some(Err(Some(O::TimedOut)))));
        assert!(!super::native_path_failed(&Some(Err(Some(
            O::OverBudgetDestination
        )))));
        assert!(!super::native_path_failed(&Some(Err(None))));
        assert!(!super::native_path_failed(&None));
        assert!(!super::native_path_failed(&Some(Ok((
            "127.0.0.1:1".parse().unwrap(),
            None
        )))));
    }

    /// Gate 16, both sides: the acceptor counts a rescue under the same
    /// definition as the joiner (`native_path_failed`).
    #[test]
    fn the_acceptor_counts_a_rescue_only_after_a_path_failure() {
        const CONNECT: &str = include_str!("../connect.rs");
        // Bounded to the acceptor's function, so a copy elsewhere in the
        // file cannot satisfy it.
        let start = CONNECT
            .find("pub(super) async fn dispatch_expect_connection_from(")
            .expect("the acceptor's function");
        let end = start + CONNECT[start..].find("\n}\n").expect("its end");
        let flat: String = CONNECT[start..end].split_whitespace().collect();
        assert!(flat.contains("letpath_failed=op_ctx_task::native_path_failed(&failed);"));
        assert!(flat.contains(
            "ifconnected&&path_failed{crate::transport::TRANSPORT_METRICS.record_connect_native_rescued_by_udp("
        ));
        // Every connected fallback is counted for the phase-D gate, whatever
        // the native failure.
        assert!(flat.contains(
            "ifconnected{crate::transport::TRANSPORT_METRICS.record_connect_native_fallback_connected("
        ));
    }

    /// The driver measures the joiner's fallback from the response's arrival,
    /// as the acceptor measures its own from the decision.
    #[test]
    fn the_joiners_fallback_is_timed_from_the_response() {
        const SOURCE: &str = include_str!("op_ctx_task.rs");
        let prod = &SOURCE[..SOURCE.find("\n#[cfg(test)]\n").expect("test module")];
        let flat: String = prod.split_whitespace().collect();
        assert!(flat.contains(
            "dials.push(futures::future::Either::Right(udp_fallback_dial(op_manager.clone(),tx,acceptor,acceptor_addr,answered_at+crate::transport::NATIVE_FALLBACK_AFTER,Some(native_path_failed(&result)),)));"
        ));
        const CONNECT: &str = include_str!("../connect.rs");
        let flat: String = CONNECT.split_whitespace().collect();
        assert!(flat.contains(
            "tokio::time::sleep_until(decided_at+crate::transport::NATIVE_FALLBACK_AFTER).await;"
        ));
    }

    /// A joiner that cannot use an acceptor's `Native` decision because it lost
    /// native after offering (its endpoint went down) dials that acceptor over
    /// UDP at the fallback time instead of reporting it failed: otherwise the
    /// acceptor's UDP fallback punches alone and cannot pass a restricted NAT
    /// (`test_quic_native_blocked_pairs_connect_over_udp_behind_nats` failed
    /// that way). Code lines only, so a commented-out dial does not satisfy it.
    #[test]
    fn a_refused_native_decision_is_dialled_over_udp_at_the_fallback_time() {
        const SOURCE: &str = include_str!("op_ctx_task.rs");
        let prod = &SOURCE[..SOURCE.find("\n#[cfg(test)]\n").expect("test module")];
        let start = prod
            .find("record_connect_native_decision_failure(failure);")
            .expect("the refusal arm");
        let end = start
            + prod[start..]
                .find("\"connect driver: failed to emit ConnectFailed\"")
                .expect("the end of the refusal arm");
        let flat: String = prod[start..end]
            .lines()
            .filter(|line| !line.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .concat()
            .split_whitespace()
            .collect();
        let plan = flat
            .find("letplan=super::native::refused_decision_plan(failure,Instant::now());")
            .expect("the arm asks for the plan");
        let dial = flat
            .find(
                "dials.push(futures::future::Either::Right(udp_fallback_dial(op_manager.clone(),tx,payload.acceptor.clone(),acceptor_addr,at,None,)));",
            )
            .expect("the arm dials UDP at the planned time");
        let report = flat
            .find("ConnectMsg::ConnectFailed{")
            .expect("the arm still reports a decision without an offer");
        assert!(
            plan < dial && dial < report,
            "plan, then dial, then the report for the other case"
        );
    }

    /// The joiner plans a native acceptor's dial against the acceptor's own
    /// window, by its role: native, bounded by the common fallback time, while
    /// at least `NATIVE_MIN_WINDOW_LEFT` of the acceptor's window is left;
    /// after that, UDP at the fallback time with no native attempt.
    #[test]
    fn a_native_acceptors_dial_is_planned_against_the_acceptors_window() {
        use super::super::native::DialTransport;
        use super::{AcceptorDialPlan, plan_acceptor_dial};
        let answered_at = Instant::now();
        let fallback_at = answered_at + crate::transport::NATIVE_FALLBACK_AFTER;
        let at = |secs: f64| answered_at + Duration::from_secs_f64(secs);
        let native = AcceptorDialPlan::Now(DialTransport::Native {
            deadline: fallback_at,
        });
        let late = AcceptorDialPlan::UdpAt(fallback_at);
        let (client, server) = (Some(Duration::from_secs(8)), Some(Duration::from_secs(12)));
        // The acceptor as client: its window ends 8 s after the response.
        assert_eq!(plan_acceptor_dial(answered_at, client, at(0.0)), native);
        assert_eq!(plan_acceptor_dial(answered_at, client, at(4.0)), native);
        assert_eq!(plan_acceptor_dial(answered_at, client, at(4.001)), late);
        // The acceptor as server: 12 s.
        assert_eq!(plan_acceptor_dial(answered_at, server, at(8.0)), native);
        assert_eq!(plan_acceptor_dial(answered_at, server, at(8.001)), late);
        assert_eq!(plan_acceptor_dial(answered_at, server, at(15.0)), late);
        // A UDP acceptor.
        assert_eq!(
            plan_acceptor_dial(answered_at, None, at(15.0)),
            AcceptorDialPlan::Now(DialTransport::Udp)
        );
    }

    /// The window a node runs as each role in a native setup.
    #[test]
    fn the_native_setup_window_follows_the_role() {
        let (low, high) = ordered_keys();
        assert_eq!(
            crate::transport::native_setup_window(&low, &high),
            Some(Duration::from_secs(8))
        );
        assert_eq!(
            crate::transport::native_setup_window(&high, &low),
            Some(Duration::from_secs(12))
        );
        assert_eq!(crate::transport::native_setup_window(&low, &low), None);
    }

    /// Two distinct public keys, lower first.
    fn ordered_keys() -> (
        crate::transport::TransportPublicKey,
        crate::transport::TransportPublicKey,
    ) {
        let (a, b) = (
            TransportKeypair::new().public().clone(),
            TransportKeypair::new().public().clone(),
        );
        if a < b { (a, b) } else { (b, a) }
    }

    /// A peer at `port` whose key is above `than` (a native server against
    /// it) or below (a client).
    fn peer_as(
        port: u16,
        than: &crate::transport::TransportPublicKey,
        server: bool,
    ) -> PeerKeyLocation {
        loop {
            let candidate = peer(port);
            if (candidate.pub_key() > than) == server && candidate.pub_key() != than {
                return candidate;
            }
        }
    }

    /// A joiner that can dial native, at percent 100.
    async fn native_joiner(
        id: &str,
    ) -> (
        Arc<OpManager>,
        mpsc::Receiver<Either<NetMessage, NodeEvent>>,
        tokio::sync::watch::Sender<crate::transport::QuicAvailability>,
    ) {
        let (op_manager, events, op_execution) = op_manager_at(id, true, Some(100)).await;
        std::mem::forget(op_execution);
        let (endpoint, watch) = crate::transport::QuicAvailabilityWatch::for_test(
            crate::transport::QuicAvailability::Up,
        );
        let connect = op_manager.ring.connection_manager.native_connect();
        connect.set_endpoint(watch, true);
        assert!(
            connect.readiness().ready,
            "premise: the joiner can dial native"
        );
        (op_manager, events, endpoint)
    }

    /// Each `ConnectPeer` a scripted node saw: the peer, the transport, and
    /// when (from the start of the test).
    type TransportLog =
        Arc<parking_lot::Mutex<Vec<(SocketAddr, super::super::native::DialTransport, Duration)>>>;

    /// UDP hole punches each of two scripted nodes started, by side.
    type Punches = Arc<parking_lot::Mutex<[Vec<Instant>; 2]>>;

    /// Plays one node's event loop for native dials. A native dial fails
    /// after `native_takes` (cut to the dial's `within`), as a setup on a
    /// path that blocks native does at the end of its window. A UDP dial
    /// takes the NAT traversal deadline; with `punches`, it connects only if
    /// the other side started a punch to this one within that deadline of
    /// its own, as two peers behind NATs must punch at the same time;
    /// without, it always connects.
    fn native_event_loop(
        mut events: mpsc::Receiver<Either<NetMessage, NodeEvent>>,
        native_takes: Duration,
        punches: Option<(Punches, usize)>,
        log: TransportLog,
    ) {
        use super::super::native::DialTransport;
        let t0 = Instant::now();
        tokio::spawn(async move {
            while let Some(event) = events.recv().await {
                let Either::Right(NodeEvent::ConnectPeer {
                    peer,
                    callback,
                    transport,
                    ..
                }) = event
                else {
                    continue;
                };
                let addr = peer.socket_addr().expect("peer address");
                log.lock().push((addr, transport, t0.elapsed()));
                let punches = punches.clone();
                tokio::spawn(async move {
                    let result = match transport {
                        DialTransport::Native { deadline } => {
                            let within = deadline.saturating_duration_since(Instant::now());
                            tokio::time::sleep(native_takes.min(within)).await;
                            Err(Some(MOCK_NATIVE_OUTCOME.with(|o| o.get())))
                        }
                        DialTransport::Udp => {
                            let started = Instant::now();
                            if let Some((punches, side)) = &punches {
                                punches.lock()[*side].push(started);
                            }
                            tokio::time::sleep(NAT_TRAVERSAL_DEADLINE).await;
                            let overlapped = punches.as_ref().is_none_or(|(punches, side)| {
                                punches.lock()[1 - *side].iter().any(|other| {
                                    other.max(&started).duration_since(*other.min(&started))
                                        <= NAT_TRAVERSAL_DEADLINE
                                })
                            });
                            if overlapped {
                                Ok((addr, None))
                            } else {
                                Err(None)
                            }
                        }
                    };
                    callback.send(result).await.ok();
                });
            }
        });
    }

    /// Runs a joiner with a connection (it dials one acceptor at a time)
    /// against `acceptors`, all answering at once, each as (port, decided
    /// native, its role is server); native dials fail after 8 s, UDP dials
    /// connect after 3 s. Returns what it dialled, and when.
    async fn queued_dials(
        name: &str,
        acceptors: &[(u16, bool, bool)],
    ) -> (
        Instant,
        Vec<SocketAddr>,
        Vec<(SocketAddr, super::super::native::DialTransport, Duration)>,
    ) {
        use super::super::native::{NativeDecision, NativeOffer};
        let (op_manager, events, _endpoint) = native_joiner(name).await;
        connect_existing_peer(&op_manager, acceptors[0].0 - 1);
        let log = TransportLog::default();
        // The log's times and the responses are both from here.
        let t0 = Instant::now();
        native_event_loop(events, Duration::from_secs(8), None, log.clone());
        let tx = Transaction::new::<ConnectMsg>();
        let gateway = peer(acceptors[0].0 - 2);
        let own = op_manager.ring.connection_manager.pub_key.clone();
        let (replies_tx, replies_rx) = mpsc::channel(acceptors.len());
        let mut addrs = Vec::new();
        for &(port, native, server) in acceptors {
            let acceptor = peer_as(port, &own, server);
            addrs.push(acceptor.socket_addr().unwrap());
            let decision = if native {
                NativeDecision::Native
            } else {
                NativeDecision::Udp
            };
            replies_tx
                .send(response_deciding(tx, &acceptor, Some(decision)))
                .await
                .unwrap();
        }
        let mut connected = 0;
        tokio::time::timeout(
            Duration::from_secs(60),
            super::drive_client_connect(
                tx,
                gateway.clone(),
                gateway.socket_addr().unwrap(),
                Location::new(0.5),
                acceptors.len(),
                false,
                replies_rx,
                None,
                &op_manager,
                ClientConnectKind::Standard,
                Some(NativeOffer::capable(100)),
                &mut connected,
            ),
        )
        .await
        .expect("bounded")
        .expect("driver result");
        assert_eq!(connected, acceptors.len(), "every acceptor connects");
        drop(replies_tx);
        let mut log = log.lock().clone();
        log.sort_by_key(|(addr, _, at)| (*at, *addr));
        (t0, addrs, log)
    }

    thread_local! {
        /// How the mock's native dials fail (`queued_dials`).
        static MOCK_NATIVE_OUTCOME: std::cell::Cell<crate::transport::NativeSetupOutcome> =
            const { std::cell::Cell::new(crate::transport::NativeSetupOutcome::TimedOut) };
    }

    /// UDP dials that connected after any failed native setup on this thread:
    /// (as joiner, as acceptor).
    fn fallbacks_here() -> (u64, u64) {
        let [joiner, acceptor] =
            crate::transport::metrics::NATIVE_FALLBACKS_CONNECTED_ON_THIS_THREAD.with(|c| c.get());
        (joiner, acceptor)
    }

    /// #6264 review item 1: a UDP dial that connects after a native setup
    /// refused LOCALLY (here its punch budget) is not a rescue, but it is a
    /// join a node without UDP would lose, so the phase-D figure counts it.
    #[tokio::test(start_paused = true)]
    async fn a_fallback_after_a_local_refusal_counts_for_phase_d_but_is_no_rescue() {
        MOCK_NATIVE_OUTCOME
            .with(|o| o.set(crate::transport::NativeSetupOutcome::OverBudgetDestination));
        let (rescues, fallbacks) = (rescues_here(), fallbacks_here());
        queued_dials("fallback-local-refusal", &[(24990, true, false)]).await;
        MOCK_NATIVE_OUTCOME.with(|o| o.set(crate::transport::NativeSetupOutcome::TimedOut));
        assert_eq!(rescues_here(), rescues, "no rescue");
        assert_eq!(fallbacks_here(), (fallbacks.0 + 1, fallbacks.1), "counted");
    }

    /// CONNECT dials counted per arm and side on this thread.
    fn arm_counts_here() -> [u64; crate::transport::metrics::ConnectArmCounter::COUNT] {
        crate::transport::metrics::CONNECT_ARM_ON_THIS_THREAD.with(|c| c.get())
    }

    /// What moved between two readings of [`arm_counts_here`], by label.
    fn arm_moved(
        before: [u64; crate::transport::metrics::ConnectArmCounter::COUNT],
    ) -> Vec<(&'static str, u64)> {
        let after = arm_counts_here();
        crate::transport::metrics::ConnectArmCounter::ALL
            .iter()
            .zip(before.into_iter().zip(after))
            .filter(|(_, (b, a))| a != b)
            .map(|(counter, (b, a))| (counter.label(), a - b))
            .collect()
    }

    /// The joiner counts its decided UDP dials to acceptors that answered a
    /// `Udp` decision to its offer as control, when the pair's bucket is at or
    /// above its offered percent. At 0 every pair is: the two answered UDP
    /// dials are control attempts that connected, as joiner, and nothing else
    /// moves (an acceptor with no decision is not both-offered, an unknown
    /// decision is not a `Udp` one).
    #[tokio::test(start_paused = true)]
    async fn a_joiner_counts_decided_udp_dials_at_percent_zero_as_control() {
        use crate::operations::connect::native::{NativeDecision, NativeOffer};
        let before = arm_counts_here();
        let run = dials_for_decisions(
            "arm-joiner-zero",
            Some(NativeOffer::capable(0)),
            vec![
                (0, Some(NativeDecision::Udp)),
                (1, Some(NativeDecision::Udp)),
                (2, None),
                (3, Some(NativeDecision::Unknown(9))),
            ],
        )
        .await;
        assert_eq!(run.dialled.len(), 4, "all four are dialled over UDP");
        assert_eq!(
            arm_moved(before),
            vec![
                ("control_attempts_joiner", 2),
                ("control_established_joiner", 2)
            ]
        );
    }

    /// At 100 every bucket is below the offered percent, so the joiner cannot
    /// tell a control pair from one the acceptor sent to UDP for another
    /// reason, and counts none, however the acceptors answer; a `Native` one
    /// is dialled native (treated is counted by the dial, not here) and its
    /// UDP fallback is in no arm.
    #[tokio::test(start_paused = true)]
    async fn a_joiner_counts_nothing_for_pairs_it_cannot_place_in_control() {
        use crate::operations::connect::native::{NativeDecision, NativeOffer};
        let before = arm_counts_here();
        let _ = dials_for_decisions(
            "arm-joiner-hundred",
            Some(NativeOffer::capable(100)),
            vec![
                (0, Some(NativeDecision::Udp)),
                (1, Some(NativeDecision::Native)),
                (2, None),
            ],
        )
        .await;
        assert_eq!(arm_moved(before), vec![]);
    }

    /// The node sizes its acceptor setup cap from its connection limit
    /// (`ConnectionManager::new` passes `max_connections`), so a node with a
    /// low limit refuses past half its real setup slots.
    #[tokio::test]
    async fn the_connection_manager_sizes_the_acceptor_setup_cap() {
        let config_args = crate::config::ConfigArgs {
            id: Some("admission-cap-wiring".to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let mut node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        node_config.max_number_conn = Some(4);
        let cm = crate::ring::ConnectionManager::new(&node_config);
        let cap = super::super::native::acceptor_pending_setups_max(cm.max_connections);
        assert!(
            cap < crate::transport::NATIVE_SETUPS_MAX / 2,
            "premise: the limit lowers the cap ({cap})"
        );
        let native = cm.native_connect();
        let tickets: Vec<_> = (0..cap as u8)
            .map(|i| {
                native
                    .admit_acceptor_setup(Some(SocketAddr::from(([198, 51, 7, i], 1))))
                    .expect("within the cap")
            })
            .collect();
        assert_eq!(
            native.acceptor_setup_room(Some(SocketAddr::from(([198, 51, 8, 1], 1)))),
            Err(super::super::native::SetupAdmissionRefusal::Full)
        );
        drop(tickets);
    }

    /// The node's relay context admits a native setup by the joiner's
    /// address into the node's own admission state, and an accept that is
    /// never dispatched (or whose dispatch fails) releases it with its ticket.
    #[tokio::test(start_paused = true)]
    async fn the_relay_env_admits_by_address_and_a_dropped_accept_releases_it() {
        use super::super::RelayContext;
        let (op_manager, _events, _endpoint) = native_joiner("admission-relay-env").await;
        let native = op_manager.ring.connection_manager.native_connect();
        let joiner = peer(24873);
        let env = super::super::RelayEnv::new(&op_manager);
        let ticket = env.admit_native_setup(&joiner).expect("admitted");
        assert_eq!(native.pending_acceptor_setups(), 1);
        assert_eq!(env.native_setup_room(&joiner), Ok(()), "its own address");
        let accept = super::super::AcceptOutcome {
            response: super::super::ConnectResponse {
                acceptor: peer(24874),
                native_decision: Some(super::super::native::NativeDecision::Native),
            },
            joiner: joiner.clone(),
            native_arm: None,
            native_admission: Some(ticket),
        };
        drop(accept);
        assert_eq!(
            native.pending_acceptor_setups(),
            0,
            "released with the accept"
        );
        let unaddressed = PeerKeyLocation::with_unknown_addr(joiner.pub_key().clone());
        assert_eq!(
            env.admit_native_setup(&unaddressed).map(|_| ()),
            Err(super::super::native::SetupAdmissionRefusal::NoAddress)
        );
    }

    /// The acceptor's native setup admission is released at the native
    /// dial's deadline (`NATIVE_CONNECT_WITHIN` after the dispatch), when the
    /// setup can no longer hold a setup slot: not at the dial's answer, which
    /// can come before the setup ends or never. Answered connected, failed,
    /// callback dropped, or not answered at all.
    #[tokio::test(start_paused = true)]
    async fn an_acceptors_native_setup_admission_is_released_at_the_dial_deadline() {
        use super::super::native::NativeDecision;
        let (op_manager, mut events) = op_manager_with_events("admission-release").await;
        // (port, how the dial is answered: Some(Some(connected)), Some(None)
        // for a callback dropped unanswered, None for one kept and never
        // answered)
        let mut unanswered = Vec::new();
        for (port, connects) in [
            (24870u16, Some(Some(true))),
            (24871, Some(Some(false))),
            (24872, Some(None)),
            (24875, None),
        ] {
            let joiner = peer(port);
            let joiner_addr = joiner.socket_addr().unwrap();
            let native = op_manager.ring.connection_manager.native_connect();
            let ticket = native
                .admit_acceptor_setup(joiner.socket_addr())
                .expect("admitted");
            assert_eq!(native.pending_acceptor_setups(), 1);
            let start = tokio::time::Instant::now();
            super::super::dispatch_expect_connection_from(
                &op_manager,
                Transaction::new::<ConnectMsg>(),
                joiner,
                Some(NativeDecision::Native),
                None,
                Some(ticket),
            )
            .await
            .expect("dispatch");
            loop {
                if let NodeEvent::ConnectPeer {
                    callback,
                    transport,
                    ..
                } = next_node_event(&mut events).await
                {
                    // The previous case's UDP fallback dial can come first.
                    if !transport.is_native() {
                        continue;
                    }
                    assert_eq!(
                        native.pending_acceptor_setups(),
                        1,
                        "held while the setup runs"
                    );
                    match connects {
                        Some(Some(true)) => callback
                            .send(Ok((joiner_addr, None)))
                            .await
                            .expect("the dial waits"),
                        Some(Some(false)) => callback
                            .send(Err(Some(crate::transport::NativeSetupOutcome::TimedOut)))
                            .await
                            .expect("the dial waits"),
                        Some(None) => drop(callback),
                        None => unanswered.push(callback),
                    }
                    break;
                }
            }
            // The deadline is set at the dispatch, which on the paused clock
            // is `start`.
            let deadline = start + super::super::native::NATIVE_CONNECT_WITHIN;
            tokio::time::sleep_until(deadline - Duration::from_millis(10)).await;
            assert_eq!(
                native.pending_acceptor_setups(),
                1,
                "still held just before the deadline: a late setup may run ({connects:?})"
            );
            tokio::time::sleep_until(deadline + Duration::from_millis(10)).await;
            assert_eq!(
                native.pending_acceptor_setups(),
                0,
                "released at the dial's deadline ({connects:?})"
            );
        }
    }

    /// The acceptor counts the result of its own UDP dial for a pair its
    /// decision put in the control arm, and nothing for a decision outside
    /// every arm. A dial that connected moves attempts and established, one
    /// that failed only attempts.
    #[tokio::test(start_paused = true)]
    async fn an_acceptor_counts_its_decided_udp_dial_by_arm() {
        use super::super::native::NativeDecision;
        use crate::transport::ConnectArm;
        let (op_manager, mut events) = op_manager_with_events("arm-acceptor").await;
        let mut dispatch = async |port, decision, arm, reply: Option<bool>| {
            let joiner = peer(port);
            let joiner_addr = joiner.socket_addr().unwrap();
            let before = arm_counts_here();
            super::super::dispatch_expect_connection_from(
                &op_manager,
                Transaction::new::<ConnectMsg>(),
                joiner,
                decision,
                arm,
                None,
            )
            .await
            .expect("dispatch");
            loop {
                if let NodeEvent::ConnectPeer { callback, .. } = next_node_event(&mut events).await
                {
                    let result = match reply {
                        Some(true) => Some(Ok((joiner_addr, None))),
                        Some(false) => Some(Err(None)),
                        None => None,
                    };
                    if let Some(result) = result {
                        callback.send(result).await.expect("the dial waits");
                    }
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
            arm_moved(before)
        };
        assert_eq!(
            dispatch(
                24860,
                Some(NativeDecision::Udp),
                Some(ConnectArm::Control),
                Some(true)
            )
            .await,
            vec![
                ("control_attempts_acceptor", 1),
                ("control_established_acceptor", 1)
            ],
            "a control dial that connected"
        );
        assert_eq!(
            dispatch(
                24861,
                Some(NativeDecision::Udp),
                Some(ConnectArm::Control),
                Some(false)
            )
            .await,
            vec![("control_attempts_acceptor", 1)],
            "a control dial that failed"
        );
        assert_eq!(
            dispatch(
                24864,
                Some(NativeDecision::Udp),
                Some(ConnectArm::Control),
                None
            )
            .await,
            vec![("control_attempts_acceptor", 1)],
            "a control dial whose callback closed unanswered is still an attempt"
        );
        assert_eq!(
            dispatch(24862, Some(NativeDecision::Udp), None, Some(true)).await,
            vec![],
            "a UDP decision in no arm (a transport already held)"
        );
        assert_eq!(
            dispatch(24863, None, None, Some(true)).await,
            vec![],
            "a request with no offer"
        );
    }

    /// Native setups rescued by UDP on this thread: (as joiner, as acceptor).
    fn rescues_here() -> (u64, u64) {
        let [joiner, acceptor] =
            crate::transport::metrics::NATIVE_RESCUES_ON_THIS_THREAD.with(|c| c.get());
        (joiner, acceptor)
    }

    /// 10.2 items 9 and 10, the acceptors as clients: a joiner with a
    /// connection dials one acceptor at a time. The first native dial fails at
    /// 8 s, and its UDP fallback waits for the fallback time (12 s) outside
    /// the dial queue, so the queue moves on at once. The second native
    /// acceptor, a client whose window ended at 8 s, gets no native attempt (it
    /// could only time out): it waits for its own fallback
    /// time too, also outside the queue. So the UDP acceptor queued behind
    /// them is dialled at 8 s, inside its punch window, not after the
    /// fallbacks.
    #[tokio::test(start_paused = true)]
    async fn a_queue_behind_a_failed_native_dial_moves_on_at_once() {
        use super::super::native::DialTransport;
        let before = rescues_here();
        let fallbacks = fallbacks_here();
        let (t0, addrs, log) = queued_dials(
            "queued-native-clients",
            &[
                (24970, true, false),
                (24971, true, false),
                (24972, false, false),
            ],
        )
        .await;
        let fallback = crate::transport::NATIVE_FALLBACK_AFTER;
        let s = Duration::from_secs;
        let mut expected = vec![
            (
                addrs[0],
                DialTransport::Native {
                    deadline: t0 + fallback,
                },
                s(0),
            ),
            (addrs[2], DialTransport::Udp, s(8)),
            (addrs[0], DialTransport::Udp, fallback),
            (addrs[1], DialTransport::Udp, fallback),
        ];
        expected.sort_by_key(|(addr, _, at)| (*at, *addr));
        assert_eq!(log, expected);
        // Only the first had a native setup for UDP to rescue (R5), and it
        // counts for phase D too.
        assert_eq!(rescues_here(), (before.0 + 1, before.1));
        assert_eq!(fallbacks_here(), (fallbacks.0 + 1, fallbacks.1));
    }

    /// 10.2 item 10, the acceptors as servers: a server's window runs 12 s,
    /// so the second native acceptor, reached at 8 s, still has 4 s of it
    /// left and is dialled native, bounded by its fallback time; it fails at
    /// 12 s and falls back at once.
    #[tokio::test(start_paused = true)]
    async fn a_queued_server_acceptor_with_its_window_left_is_dialled_native() {
        use super::super::native::DialTransport;
        let before = rescues_here();
        let (t0, addrs, log) = queued_dials(
            "queued-native-servers",
            &[(24975, true, true), (24976, true, true)],
        )
        .await;
        let fallback = crate::transport::NATIVE_FALLBACK_AFTER;
        let s = Duration::from_secs;
        let native = DialTransport::Native {
            deadline: t0 + fallback,
        };
        let mut expected = vec![
            (addrs[0], native, s(0)),
            (addrs[1], native, s(8)),
            (addrs[0], DialTransport::Udp, fallback),
            (addrs[1], DialTransport::Udp, fallback),
        ];
        expected.sort_by_key(|(addr, _, at)| (*at, *addr));
        assert_eq!(log, expected);
        assert_eq!(rescues_here(), (before.0 + 2, before.1));
    }

    /// Review round 2, must-fix 2: the two sides of one CONNECT, joiner as
    /// client and acceptor as server, on a path that blocks native, where a
    /// UDP dial connects only if both sides punch together. The acceptor's
    /// setup ends at 12 s and the joiner's at 8 s; this pair connects only
    /// because both start their UDP fallback at the common fallback time.
    /// (Falling back as each setup ends, the joiner punches at 8 s and the
    /// acceptor at 12 s, and neither punch is answered.)
    #[tokio::test(start_paused = true)]
    async fn a_pair_whose_native_path_is_blocked_connects_over_udp() {
        use super::super::native::{DialTransport, NativeDecision, NativeOffer};
        let punches = Punches::default();
        let (joiner_om, joiner_events, _endpoint) = native_joiner("pair-joiner").await;
        connect_existing_peer(&joiner_om, 24974);
        let joiner_log = TransportLog::default();
        native_event_loop(
            joiner_events,
            crate::transport::NATIVE_FALLBACK_AFTER - Duration::from_secs(4),
            Some((punches.clone(), 0)),
            joiner_log.clone(),
        );
        let (acceptor_om, acceptor_events) = op_manager_with_events("pair-acceptor").await;
        let acceptor_log = TransportLog::default();
        native_event_loop(
            acceptor_events,
            crate::transport::NATIVE_FALLBACK_AFTER,
            Some((punches.clone(), 1)),
            acceptor_log.clone(),
        );
        let before = rescues_here();
        let joiner = peer(24977);
        let acceptor = peer_as(24978, &joiner_om.ring.connection_manager.pub_key, true);
        let gateway = peer(24979);
        let t0 = Instant::now();
        let tx = Transaction::new::<ConnectMsg>();

        // The acceptor decides native and starts its setup; its response
        // reaches the joiner half a second later.
        super::super::dispatch_expect_connection_from(
            &acceptor_om,
            tx,
            joiner.clone(),
            Some(NativeDecision::Native),
            None,
            None,
        )
        .await
        .expect("dispatch");
        let travel = Duration::from_millis(500);
        let (replies_tx, replies_rx) = mpsc::channel(1);
        tokio::spawn({
            let acceptor = acceptor.clone();
            async move {
                tokio::time::sleep(travel).await;
                replies_tx
                    .send(response_deciding(
                        tx,
                        &acceptor,
                        Some(NativeDecision::Native),
                    ))
                    .await
                    .unwrap();
                // Held open so the CONNECT ends at its target, not here.
                std::future::pending::<()>().await;
            }
        });
        let mut connected = 0;
        let ended = tokio::time::timeout(
            Duration::from_secs(40),
            super::drive_client_connect(
                tx,
                gateway.clone(),
                gateway.socket_addr().unwrap(),
                Location::new(0.5),
                1,
                false,
                replies_rx,
                None,
                &joiner_om,
                ClientConnectKind::Standard,
                Some(NativeOffer::capable(100)),
                &mut connected,
            ),
        )
        .await;
        // The outcome first: with the old timing the CONNECT never reaches its
        // target and runs until this timeout.
        assert_eq!(connected, 1, "the pair connects over UDP");
        ended.expect("bounded").expect("driver result");

        let transports = |log: &TransportLog| -> Vec<(DialTransport, Duration)> {
            log.lock().iter().map(|(_, t, at)| (*t, *at)).collect()
        };
        let fallback = crate::transport::NATIVE_FALLBACK_AFTER;
        let acceptor_dials = transports(&acceptor_log);
        assert!(
            matches!(
                acceptor_dials.as_slice(),
                [(DialTransport::Native { .. }, start), (DialTransport::Udp, at)]
                    if *start == Duration::ZERO && *at == fallback
            ),
            "the acceptor punches at the fallback time after its decision: {acceptor_dials:?}"
        );
        assert_eq!(
            transports(&joiner_log),
            vec![
                (
                    DialTransport::Native {
                        deadline: t0 + travel + fallback
                    },
                    travel
                ),
                (DialTransport::Udp, travel + fallback),
            ],
            "the joiner punches at the fallback time after the response"
        );
        // Each side counts the rescue once (R5).
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(rescues_here(), (before.0 + 1, before.1 + 1));
    }

    /// A peer that already has a connection (#5858 leaves it unchanged):
    /// acceptors are dialled one at a time, a failed one is reported to the
    /// gateway, and the CONNECT ends when `target_connections` acceptors have
    /// actually connected, not when that many have answered.
    #[tokio::test(start_paused = true)]
    async fn a_connected_peers_connect_dials_one_at_a_time_and_ends_at_the_target() {
        let (op_manager, events) = op_manager_with_events("driver-connected-target").await;
        let existing = peer(24870);
        let existing_addr = existing.socket_addr().unwrap();
        assert!(op_manager.ring.connection_manager.add_connection(
            Location::from_address(&existing_addr),
            existing_addr,
            existing.pub_key().clone(),
            false,
        ));
        let gateway = peer(GATEWAY_PORTS[0]);
        let gateway_addr = gateway.socket_addr().unwrap();
        let (bad, good, other) = (peer(24872), peer(24873), peer(24874));
        let desired = Location::new(0.5);
        record_prior_failures(&op_manager, gateway_addr, desired);
        let other_addr = other_gateway_addr(GATEWAY_PORTS[0]);
        op_manager.gateway_backoff.lock().record_failure(other_addr);
        let log = scripted_event_loop(events, vec![bad.socket_addr().unwrap()]);
        let tx = Transaction::new::<ConnectMsg>();
        let (replies_tx, replies_rx) = mpsc::channel(8);
        for acceptor in [&bad, &good, &other] {
            replies_tx.send(response(tx, acceptor)).await.unwrap();
        }
        let end = tokio::time::timeout(
            Duration::from_secs(50),
            drive_client_connect_inner(
                tx,
                gateway.clone(),
                gateway_addr,
                desired,
                2,
                false,
                replies_rx,
                &op_manager,
                ClientConnectKind::Standard,
            ),
        )
        .await
        .expect("the target is reachable well inside the TTL")
        .expect("driver result");
        assert_eq!(end, ClientConnectEnd::Finished);
        let log = log.lock();
        let dialled: Vec<_> = log.dials.iter().map(|(a, _)| *a).collect();
        assert_eq!(
            dialled,
            vec![
                bad.socket_addr().unwrap(),
                good.socket_addr().unwrap(),
                other.socket_addr().unwrap()
            ],
            "two answered acceptors are not two connections: the third must be dialled"
        );
        assert_eq!(log.max_in_flight, 1, "a connected peer dials one at a time");
        assert_eq!(log.connect_failed, vec![bad.socket_addr().unwrap()]);
        assert_eq!(
            log.origins,
            vec![crate::transport::NatAttemptOrigin::ConnectJoiner; 3],
            "a joiner's acceptor dials are tagged ConnectJoiner"
        );
        // Each waited in the queue from its Response until the dial before
        // it ended: `bad` at once, the others for one or two hole-punch
        // deadlines (3 s each).
        {
            use crate::transport::metrics::DialQueueWait;
            let waits = |p: &PeerKeyLocation| {
                crate::transport::TRANSPORT_METRICS.dial_queue_waits_for(p.socket_addr().unwrap())
            };
            assert_eq!(waits(&bad), vec![DialQueueWait::Lt100Ms]);
            assert_eq!(waits(&good), vec![DialQueueWait::Ge3S]);
            assert_eq!(waits(&other), vec![DialQueueWait::Ge3S]);
        }
        assert_success_recorded(&op_manager, gateway_addr, desired);
        assert!(
            !op_manager.gateway_backoff.lock().is_in_backoff(other_addr),
            "cleared at the gateway's other address too (#3666)"
        );
        drop(replies_tx);
    }

    /// A peer with a ring connection (it dials one acceptor at a time).
    fn connect_existing_peer(op_manager: &OpManager, port: u16) {
        let existing = peer(port);
        let addr = existing.socket_addr().unwrap();
        assert!(op_manager.ring.connection_manager.add_connection(
            Location::from_address(&addr),
            addr,
            existing.pub_key().clone(),
            false,
        ));
    }

    /// Feeds `replies` to a CONNECT, then ends its collection with `last`
    /// (`None`: the waiter closes). Returns what the event loop saw.
    async fn collection_ends_after(
        op_manager: &OpManager,
        events: mpsc::Receiver<Either<NetMessage, NodeEvent>>,
        unreachable: Vec<SocketAddr>,
        target_connections: usize,
        replies: Vec<WaiterReply>,
        last: Option<WaiterReply>,
    ) -> Arc<parking_lot::Mutex<DialLog>> {
        let log = scripted_event_loop(events, unreachable);
        let gateway = peer(24890);
        let (replies_tx, replies_rx) = mpsc::channel(64);
        for reply in replies {
            replies_tx.send(reply).await.unwrap();
        }
        if let Some(last) = last {
            replies_tx.send(last).await.unwrap();
        }
        drop(replies_tx);
        let end = tokio::time::timeout(
            Duration::from_secs(60),
            drive_client_connect_inner(
                Transaction::new::<ConnectMsg>(),
                gateway.clone(),
                gateway.socket_addr().unwrap(),
                Location::new(0.5),
                target_connections,
                false,
                replies_rx,
                op_manager,
                ClientConnectKind::Standard,
            ),
        )
        .await
        .expect("the drain is bounded")
        .expect("driver result");
        assert_eq!(end, ClientConnectEnd::Finished);
        // Let the scripted event loop take the driver's last notification.
        tokio::time::sleep(Duration::from_millis(10)).await;
        log
    }

    fn response_deciding(
        tx: Transaction,
        acceptor: &PeerKeyLocation,
        decision: Option<crate::operations::connect::native::NativeDecision>,
    ) -> WaiterReply {
        WaiterReply::Reply(NetMessage::V1(NetMessageV1::Connect(
            ConnectMsg::Response {
                id: tx,
                payload: ConnectResponse {
                    acceptor: acceptor.clone(),
                    native_decision: decision,
                },
            },
        )))
    }

    /// What a joiner did with the responses it got.
    struct DecisionRun {
        /// The acceptors it dialled.
        dialled: Vec<SocketAddr>,
        /// Every acceptor's address, by index.
        all: Vec<SocketAddr>,
        /// The acceptors it reported to the gateway as failed.
        connect_failed: Vec<SocketAddr>,
        /// Each dial and when it started (from the start of the test).
        dial_times: Vec<(SocketAddr, Duration)>,
        /// The CONNECT's acceptor limit.
        acceptor_limit: usize,
    }

    /// Runs a joiner that sent `sent_offer` against `responses`, each an
    /// acceptor's index and its decision (an index may repeat, for a
    /// duplicate response).
    async fn dials_for_decisions(
        name: &str,
        sent_offer: Option<crate::operations::connect::native::NativeOffer>,
        responses: Vec<(
            usize,
            Option<crate::operations::connect::native::NativeDecision>,
        )>,
    ) -> DecisionRun {
        let (op_manager, events) = op_manager_with_events(name).await;
        connect_existing_peer(&op_manager, 24949);
        let log = scripted_event_loop(events, vec![]);
        let tx = Transaction::new::<ConnectMsg>();
        let gateway = peer(24950);
        let count = responses.iter().map(|(i, _)| i + 1).max().unwrap_or(0);
        let acceptors: Vec<_> = (0..count as u16).map(|i| peer(24951 + i)).collect();
        let (replies_tx, replies_rx) = mpsc::channel(responses.len().max(1));
        for (index, decision) in responses {
            replies_tx
                .send(response_deciding(tx, &acceptors[index], decision))
                .await
                .unwrap();
        }
        drop(replies_tx);
        let mut connected = 0;
        tokio::time::timeout(
            Duration::from_secs(60),
            super::drive_client_connect(
                tx,
                gateway.clone(),
                gateway.socket_addr().unwrap(),
                Location::new(0.5),
                op_manager.ring.connection_manager.min_connections,
                false,
                replies_rx,
                None,
                &op_manager,
                ClientConnectKind::Standard,
                sent_offer,
                &mut connected,
            ),
        )
        .await
        .expect("bounded")
        .expect("driver result");
        tokio::time::sleep(Duration::from_millis(10)).await;
        let log = log.lock();
        DecisionRun {
            dialled: log.dials.iter().map(|(addr, _)| *addr).collect(),
            dial_times: log.dials.clone(),
            all: acceptors.iter().map(|a| a.socket_addr().unwrap()).collect(),
            connect_failed: log.connect_failed.clone(),
            acceptor_limit: crate::operations::connect::bootstrap::acceptor_limit(
                op_manager.ring.connection_manager.min_connections,
            ),
        }
    }

    fn decision_failures_here() -> (u64, u64) {
        let [without_offer, unsupported] =
            crate::transport::metrics::NATIVE_DECISION_FAILURES_ON_THIS_THREAD.with(|c| c.get());
        (without_offer, unsupported)
    }

    /// A response deciding `Native` to a joiner that offered 0 cannot be
    /// honoured: that acceptor is not dialled, it is reported to the gateway
    /// as failed (so the relay re-routes), and it counts as a decision without
    /// an offer. `Udp`, no decision and an unknown decision are dialled as
    /// today. (One run per test: an `OpManager` per test runtime.)
    #[tokio::test(start_paused = true)]
    async fn a_native_decision_to_a_zero_offer_fails_the_attempt() {
        use crate::operations::connect::native::{NativeDecision, NativeOffer};
        let before = decision_failures_here();
        let run = dials_for_decisions(
            "native-decision-zero-offer",
            Some(NativeOffer::capable(0)),
            vec![
                (0, None),
                (1, Some(NativeDecision::Udp)),
                (2, Some(NativeDecision::Native)),
                (3, Some(NativeDecision::Unknown(9))),
            ],
        )
        .await;
        assert_eq!(
            run.dialled,
            vec![run.all[0], run.all[1], run.all[3]],
            "only the Native one is skipped"
        );
        assert_eq!(run.connect_failed, vec![run.all[2]]);
        assert_eq!(decision_failures_here(), (before.0 + 1, before.1));
    }

    /// `Native` responses from more distinct acceptors than the CONNECT's
    /// acceptor limit: the first `limit` are counted and dialled over UDP at
    /// the fallback time, the rest are dropped with no message and counted as
    /// over the cap. A `Udp` response after them is still dialled.
    #[tokio::test(start_paused = true)]
    async fn native_decisions_past_the_acceptor_limit_are_dropped_and_counted() {
        use crate::operations::connect::native::{NativeDecision, NativeOffer};
        let over_cap = || {
            crate::transport::metrics::NATIVE_DECISIONS_OVER_CAP_ON_THIS_THREAD
                .with(std::cell::Cell::get)
        };
        const NATIVE: usize = 200;
        let before = (decision_failures_here(), over_cap());
        let mut responses: Vec<_> = (0..NATIVE)
            .map(|i| (i, Some(NativeDecision::Native)))
            .collect();
        responses.push((NATIVE, Some(NativeDecision::Udp)));
        let run = dials_for_decisions(
            "native-decision-over-cap",
            Some(NativeOffer::capable(30)),
            responses,
        )
        .await;
        let limit = run.acceptor_limit;
        assert!(
            limit < NATIVE,
            "premise: more Native responses than the limit"
        );
        assert!(run.connect_failed.is_empty(), "{:?}", run.connect_failed);
        assert_eq!(
            decision_failures_here(),
            (before.0.0, before.0.1 + limit as u64)
        );
        assert_eq!(over_cap(), before.1 + (NATIVE - limit) as u64);
        let mut dialled = run.dialled.clone();
        dialled.sort();
        let mut want: Vec<_> = run.all[..limit].to_vec();
        want.push(run.all[NATIVE]);
        want.sort();
        assert_eq!(
            dialled, want,
            "the refused ones within the cap, and the Udp one"
        );
    }

    /// A duplicate of a `Native` response is ignored: one count, one dial.
    #[tokio::test(start_paused = true)]
    async fn a_duplicate_native_decision_counts_once() {
        use crate::operations::connect::native::{NativeDecision, NativeOffer};
        let before = decision_failures_here();
        let run = dials_for_decisions(
            "native-decision-duplicate",
            Some(NativeOffer::capable(30)),
            vec![
                (0, Some(NativeDecision::Native)),
                (0, Some(NativeDecision::Native)),
                (1, Some(NativeDecision::Udp)),
            ],
        )
        .await;
        assert_eq!(run.dialled, vec![run.all[1], run.all[0]]);
        assert!(run.connect_failed.is_empty(), "{:?}", run.connect_failed);
        assert_eq!(decision_failures_here(), (before.0, before.1 + 1));
    }

    /// A joiner that offered above 0 but cannot dial native when the `Native`
    /// response comes (this test's node has no native dial, as one whose endpoint is down)
    /// counts it as unsupported and dials that acceptor over UDP at the
    /// fallback time, when the acceptor's own UDP fallback starts, instead of
    /// reporting it failed: a lone punch from the acceptor cannot pass a
    /// restricted NAT.
    #[tokio::test(start_paused = true)]
    async fn a_native_decision_the_joiner_lost_is_dialled_over_udp() {
        use crate::operations::connect::native::{NativeDecision, NativeOffer};
        let before = decision_failures_here();
        let run = dials_for_decisions(
            "native-decision-real-offer",
            Some(NativeOffer::capable(30)),
            vec![
                (0, Some(NativeDecision::Native)),
                (1, Some(NativeDecision::Udp)),
            ],
        )
        .await;
        assert_eq!(run.dialled, vec![run.all[1], run.all[0]]);
        assert!(run.connect_failed.is_empty(), "{:?}", run.connect_failed);
        assert_eq!(decision_failures_here(), (before.0, before.1 + 1));
        let refused_at = run
            .dial_times
            .iter()
            .find(|(addr, _)| *addr == run.all[0])
            .map(|(_, at)| *at)
            .expect("the refused acceptor was dialled");
        assert!(
            refused_at >= crate::transport::NATIVE_FALLBACK_AFTER,
            "dialled at {refused_at:?}, before the acceptor's fallback ({:?})",
            crate::transport::NATIVE_FALLBACK_AFTER
        );
        assert!(
            refused_at < crate::transport::NATIVE_FALLBACK_AFTER + Duration::from_secs(1),
            "dialled at {refused_at:?}, not at the fallback time"
        );
    }

    /// When the waiter closes, acceptors already taken are still dialled,
    /// queued ones included (review item 2: a connected peer dials one at a
    /// time, so the second acceptor is queued when the waiter closes), but a
    /// failed punch asks for no re-route (re-review N1).
    #[tokio::test(start_paused = true)]
    async fn a_closed_waiter_still_finishes_started_and_queued_dials() {
        let (op_manager, events) = op_manager_with_events("driver-drain-closed").await;
        connect_existing_peer(&op_manager, 24891);
        let tx = Transaction::new::<ConnectMsg>();
        let (bad, good) = (peer(24892), peer(24893));
        let log = collection_ends_after(
            &op_manager,
            events,
            vec![bad.socket_addr().unwrap()],
            op_manager.ring.connection_manager.min_connections,
            vec![response(tx, &bad), response(tx, &good)],
            None,
        )
        .await;
        let log = log.lock();
        let dialled: Vec<_> = log.dials.iter().map(|(a, _)| *a).collect();
        assert_eq!(
            dialled,
            vec![bad.socket_addr().unwrap(), good.socket_addr().unwrap()]
        );
        assert!(
            log.connect_failed.is_empty(),
            "no re-route once collection has ended: nobody would read it"
        );
    }

    /// Simulation time for transaction TTLs on this (single-threaded) test
    /// runtime, cleared on drop so it cannot leak into the next test.
    struct SimulationClock;

    impl SimulationClock {
        fn set(ms: u64) -> Self {
            crate::config::GlobalSimulationTime::set_time_ms(ms);
            Self
        }
    }

    impl Drop for SimulationClock {
        fn drop(&mut self) {
            crate::config::GlobalSimulationTime::clear_time();
        }
    }

    /// Adds `count` ring neighbours closer to the returned location than this
    /// node, which is itself too far from it to accept a joiner outright.
    fn neighbors_closer_to_a_target(
        op_manager: &OpManager,
        count: usize,
    ) -> (Location, Vec<PeerKeyLocation>) {
        let own = op_manager
            .ring
            .connection_manager
            .own_location()
            .location()
            .expect("own location");
        let desired = Location::new((own.as_f64() + 0.10).rem_euclid(1.0));
        let neighbors: Vec<_> = (25500..28000u16)
            .map(peer)
            .filter(|p| p.location().unwrap().distance(desired) < own.distance(desired))
            .take(count)
            .collect();
        assert_eq!(neighbors.len(), count);
        for p in &neighbors {
            assert!(op_manager.ring.connection_manager.add_connection(
                p.location().unwrap(),
                p.socket_addr().unwrap(),
                p.pub_key().clone(),
                false,
            ));
        }
        (desired, neighbors)
    }

    fn relay_request(
        tx: &Transaction,
        desired_location: Location,
        joiner: PeerKeyLocation,
    ) -> super::ConnectRequest {
        super::ConnectRequest {
            desired_location,
            joiner,
            ttl: 6,
            visited: crate::operations::VisitedPeers::new(tx),
            uphill_budget: 0,
            native_offer: None,
        }
    }

    /// The relay's next outbound message, which must come within a second.
    async fn next_sent(
        op_execution: &mut mpsc::Receiver<(
            mpsc::Sender<WaiterReply>,
            NetMessage,
            Option<SocketAddr>,
        )>,
    ) -> (mpsc::Sender<WaiterReply>, NetMessage, SocketAddr) {
        let (reply_tx, msg, target) =
            tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                .await
                .expect("the relay sends a message")
                .expect("channel open");
        (reply_tx, msg, target.expect("a target"))
    }

    /// A relay driver runs for `OPERATION_TTL` at most and gives its admission
    /// permit back. The clock behind the transaction's age stands still here, so
    /// the driver's own age is what ends it.
    #[tokio::test(start_paused = true)]
    async fn a_relay_driver_runs_for_the_operation_ttl_at_most() {
        let _clock = SimulationClock::set(1_700_000_000_000);
        let tx = Transaction::new::<ConnectMsg>();

        let (op_manager, mut events, mut op_execution) =
            op_manager_with_channels("relay-driver-age").await;
        let (desired, _) = neighbors_closer_to_a_target(&op_manager, 1);
        let upstream = peer(25163).socket_addr().unwrap();
        let started = Instant::now();
        super::start_relay_connect(
            op_manager.clone(),
            tx,
            relay_request(&tx, desired, peer(25290)),
            upstream,
        )
        .await
        .unwrap();
        let (reply_tx, _, _) = next_sent(&mut op_execution).await;
        reply_tx.send(response(tx, &peer(25994))).await.unwrap();
        let (_, _, target) = next_sent(&mut op_execution).await;
        assert_eq!(target, upstream, "the answer goes upstream");
        assert_eq!(op_manager.relay_connect_admission.in_flight(), 1);

        let ttl = crate::config::OPERATION_TTL;
        while op_manager.active_relay_connect_txs.contains_key(&tx) {
            assert!(
                started.elapsed() < ttl + Duration::from_secs(5),
                "still running after the TTL"
            );
            while events.try_recv().is_ok() {}
            while op_execution.try_recv().is_ok() {}
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        assert!(
            started.elapsed() >= ttl,
            "ended early: {:?}",
            started.elapsed()
        );
        assert!(!tx.timed_out(), "ended by the driver's own age");
        assert_eq!(op_manager.relay_connect_admission.in_flight(), 0);
        drop(reply_tx);
    }

    /// A source with its full share of relay CONNECT drivers in flight is
    /// answered `Rejected` at once and nothing is forwarded for it; another
    /// source is still served, and the refused transaction works when it is sent
    /// again later. Contract relays have a bound of their own.
    #[tokio::test(start_paused = true)]
    async fn a_source_at_its_relay_connect_cap_is_rejected() {
        use crate::operations::relay_admission::CONNECT_PER_SOURCE_CAP;

        let (op_manager, _events, mut op_execution) =
            op_manager_with_channels("relay-connect-cap").await;
        let (desired, neighbors) = neighbors_closer_to_a_target(&op_manager, 1);
        let neighbor = neighbors[0].socket_addr().unwrap();
        let busy: SocketAddr = "198.51.100.7:4000".parse().unwrap();
        let other: SocketAddr = "198.51.100.8:4000".parse().unwrap();
        let held: Vec<_> = (0..CONNECT_PER_SOURCE_CAP)
            .map(|_| op_manager.relay_connect_admission.try_admit(busy).unwrap())
            .collect();
        assert!(op_manager.relay_driver_admission.try_admit(busy).is_ok());

        let tx = Transaction::new::<ConnectMsg>();
        let request = relay_request(&tx, desired, peer(25290));
        super::start_relay_connect(op_manager.clone(), tx, request.clone(), busy)
            .await
            .unwrap();
        let (_, msg, target) = next_sent(&mut op_execution).await;
        assert_eq!(target, busy);
        assert!(matches!(
            msg,
            NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Rejected { id, .. })) if id == tx
        ));
        assert!(!op_manager.active_relay_connect_txs.contains_key(&tx));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(op_execution.try_recv().is_err(), "nothing is forwarded");

        let tx2 = Transaction::new::<ConnectMsg>();
        super::start_relay_connect(
            op_manager.clone(),
            tx2,
            relay_request(&tx2, desired, peer(25291)),
            other,
        )
        .await
        .unwrap();
        let (_reply_tx2, _, target) = next_sent(&mut op_execution).await;
        assert_eq!(target, neighbor, "another source is served");

        drop(held);
        super::start_relay_connect(op_manager.clone(), tx, request, busy)
            .await
            .unwrap();
        let (_reply_tx, _, target) = next_sent(&mut op_execution).await;
        assert_eq!(target, neighbor, "the refused transaction can be retried");
    }

    /// A relay whose request went to a first hop, with `neighbors` hops to
    /// choose from.
    struct ScoredRelay {
        op_manager: Arc<OpManager>,
        _events: mpsc::Receiver<Either<NetMessage, NodeEvent>>,
        op_execution: mpsc::Receiver<(mpsc::Sender<WaiterReply>, NetMessage, Option<SocketAddr>)>,
        tx: Transaction,
        upstream: SocketAddr,
        waiter: mpsc::Sender<WaiterReply>,
        hop: SocketAddr,
    }

    impl ScoredRelay {
        async fn start(id: &str, neighbors: usize) -> Self {
            let (op_manager, _events, mut op_execution) = op_manager_with_channels(id).await;
            let (desired, _) = neighbors_closer_to_a_target(&op_manager, neighbors);
            let upstream = peer(25163).socket_addr().unwrap();
            let tx = Transaction::new::<ConnectMsg>();
            super::start_relay_connect(
                op_manager.clone(),
                tx,
                relay_request(&tx, desired, peer(25290)),
                upstream,
            )
            .await
            .unwrap();
            let (waiter, _, hop) = next_sent(&mut op_execution).await;
            Self {
                op_manager,
                _events,
                op_execution,
                tx,
                upstream,
                waiter,
                hop,
            }
        }

        /// The hop answers with `acceptor`, and the relay passes that on.
        async fn hop_answers(&mut self, acceptor: &PeerKeyLocation) {
            self.waiter.send(response(self.tx, acceptor)).await.unwrap();
            assert_eq!(next_sent(&mut self.op_execution).await.2, self.upstream);
        }

        async fn upstream_reports(&mut self, failed: &PeerKeyLocation) -> (NetMessage, SocketAddr) {
            let report = WaiterReply::UpstreamConnectFailed {
                failed_acceptor: failed.socket_addr().unwrap(),
            };
            self.waiter.send(report).await.unwrap();
            let (_, msg, target) = next_sent(&mut self.op_execution).await;
            (msg, target)
        }

        async fn hop_reports(&mut self, failed: &PeerKeyLocation) -> (NetMessage, SocketAddr) {
            let report = WaiterReply::Reply(NetMessage::V1(NetMessageV1::Connect(
                ConnectMsg::ConnectFailed {
                    id: self.tx,
                    failed_acceptor_addr: failed.socket_addr().unwrap(),
                },
            )));
            self.waiter.send(report).await.unwrap();
            let (_, msg, target) = next_sent(&mut self.op_execution).await;
            (msg, target)
        }

        fn score(&self, p: &PeerKeyLocation) -> f64 {
            self.op_manager
                .ring
                .connection_manager
                .peer_acceptor_reliability(p.socket_addr().unwrap(), Instant::now())
        }

        /// The score of a peer nothing was ever recorded for.
        fn unknown(&self) -> f64 {
            self.score(&peer(25992))
        }

        /// Outcomes the forward estimator has seen for hops.
        fn hop_outcomes(&self) -> usize {
            self.op_manager
                .connect_forward_estimator
                .read()
                .snapshot()
                .2
        }
    }

    fn is_request(msg: &NetMessage) -> bool {
        matches!(
            msg,
            NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { .. }))
        )
    }

    /// An acceptor whose answer this relay passed on, and which the joiner's
    /// side then reports, is scored once. The hop that found it is asked to
    /// re-route, and is charged when it answers that it cannot.
    #[tokio::test(start_paused = true)]
    async fn a_reported_acceptor_is_scored_once_and_a_hop_that_gives_up_is_charged() {
        let acceptor = peer(25991);
        let mut relay = ScoredRelay::start("relay-cf-backed", 2).await;
        relay.hop_answers(&acceptor).await;
        let before = relay.hop_outcomes();

        let (_, target) = relay.upstream_reports(&acceptor).await;
        assert_eq!(target, relay.hop, "passed down for re-routing");
        let once = relay.score(&acceptor);
        assert!(once < relay.unknown(), "a relayed acceptor is scored");
        assert_eq!(relay.hop_outcomes(), before, "the hop may still re-route");

        let (msg, target) = relay.hop_reports(&acceptor).await;
        assert!(
            is_request(&msg) && target != relay.hop,
            "re-routed: {msg:?}"
        );
        assert_eq!(relay.hop_outcomes(), before + 1, "the hop is charged");
        assert_eq!(relay.score(&acceptor), once, "the acceptor only once");
    }

    /// A report naming an address this relay relayed no answer from re-routes and
    /// scores nobody.
    #[tokio::test(start_paused = true)]
    async fn a_report_of_an_acceptor_this_relay_never_relayed_scores_nobody() {
        let (acceptor, stranger) = (peer(25991), peer(25990));
        for (id, repeated_by_upstream) in [
            ("relay-cf-unbacked-up", true),
            ("relay-cf-unbacked-hop", false),
        ] {
            let mut relay = ScoredRelay::start(id, 2).await;
            relay.hop_answers(&acceptor).await;
            let before = relay.hop_outcomes();

            let (_, target) = relay.upstream_reports(&stranger).await;
            assert_eq!(target, relay.hop, "passed down for re-routing");
            let (msg, target) = if repeated_by_upstream {
                relay.upstream_reports(&stranger).await
            } else {
                relay.hop_reports(&stranger).await
            };
            assert!(
                is_request(&msg) && target != relay.hop,
                "re-routed: {msg:?}"
            );
            assert_eq!(relay.hop_outcomes(), before, "{id}: the hop is not charged");
            for p in [&acceptor, &stranger] {
                assert_eq!(relay.score(p), relay.unknown(), "{id}: nor is an acceptor");
            }
        }
    }

    /// A report from the hop means that the hop could not re-route: the relay
    /// asks another one, and the acceptor's score is left to the joiner's side.
    #[tokio::test(start_paused = true)]
    async fn a_report_from_the_hop_moves_the_relay_on_to_another() {
        let acceptor = peer(25991);
        let mut relay = ScoredRelay::start("relay-cf-hop", 2).await;
        relay.hop_answers(&acceptor).await;
        let (msg, target) = relay.hop_reports(&acceptor).await;
        assert!(
            is_request(&msg) && target != relay.hop,
            "re-routed: {msg:?}"
        );
        assert_eq!(relay.score(&acceptor), relay.unknown());
    }

    /// A hop that disconnects while it was asked to replace a failed acceptor
    /// is charged.
    #[tokio::test(start_paused = true)]
    async fn a_hop_that_disconnects_during_a_reroute_is_charged() {
        let mut relay = ScoredRelay::start("relay-cf-disconnect", 3).await;
        let before = relay.hop_outcomes();
        let (msg, second_hop) = relay.upstream_reports(&peer(25990)).await;
        assert!(is_request(&msg) && second_hop != relay.hop);
        assert_eq!(relay.hop_outcomes(), before);
        relay
            .waiter
            .send(WaiterReply::PeerDisconnected { peer: second_hop })
            .await
            .unwrap();
        let (_waiter, msg, third_hop) = next_sent(&mut relay.op_execution).await;
        assert!(is_request(&msg) && third_hop != second_hop);
        assert_eq!(relay.hop_outcomes(), before + 1);
    }

    /// The same when the transaction's TTL runs out while a dial is in flight
    /// (re-review testing 2). Deterministic: the TTL reads the simulation
    /// clock, which the test moves past the TTL 1 s into a 3 s dial (paused
    /// tokio time).
    #[tokio::test(start_paused = true)]
    async fn a_ttl_expiring_mid_dial_still_lets_the_dial_finish() {
        let (op_manager, events) = op_manager_with_events("driver-drain-ttl").await;
        let _log = scripted_event_loop(events, vec![]);
        const EPOCH_MS: u64 = 1_700_000_000_000;
        let _clock = SimulationClock::set(EPOCH_MS);
        let tx = Transaction::new::<ConnectMsg>();
        let gateway = peer(24896);
        let acceptor = peer(24897);
        let (replies_tx, replies_rx) = mpsc::channel(8);
        replies_tx.send(response(tx, &acceptor)).await.unwrap();
        let expire = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            crate::config::GlobalSimulationTime::set_time_ms(
                EPOCH_MS + crate::config::OPERATION_TTL.as_millis() as u64 + 1_000,
            );
        };
        let mut connected = 0;
        let started = Instant::now();
        let (end, ()) = tokio::join!(
            super::drive_client_connect(
                tx,
                gateway.clone(),
                gateway.socket_addr().unwrap(),
                Location::new(0.5),
                op_manager.ring.connection_manager.min_connections,
                false,
                replies_rx,
                None,
                &op_manager,
                ClientConnectKind::Standard,
                Some(super::super::native::NativeOffer::capable(0)),
                &mut connected,
            ),
            expire
        );
        assert_eq!(end.expect("driver result"), ClientConnectEnd::Finished);
        assert_eq!(connected, 1, "the dial in flight at the TTL was finished");
        assert!(
            started.elapsed() >= NAT_TRAVERSAL_DEADLINE,
            "the CONNECT waited for its dial"
        );
        drop(replies_tx);
    }

    /// The same when the gateway is pruned mid-flight.
    #[tokio::test(start_paused = true)]
    async fn a_pruned_gateway_still_lets_started_dials_finish() {
        let (op_manager, events) = op_manager_with_events("driver-drain-pruned").await;
        let tx = Transaction::new::<ConnectMsg>();
        let bad = peer(24894);
        let log = collection_ends_after(
            &op_manager,
            events,
            vec![bad.socket_addr().unwrap()],
            op_manager.ring.connection_manager.min_connections,
            vec![response(tx, &bad)],
            Some(WaiterReply::PeerDisconnected {
                peer: peer(24890).socket_addr().unwrap(),
            }),
        )
        .await;
        let log = log.lock();
        assert_eq!(log.dials.len(), 1);
        assert!(
            log.connect_failed.is_empty(),
            "no re-route through a pruned gateway: it would start a fresh handshake"
        );
    }

    /// A first hop that keeps sending distinct Responses gets no more than
    /// `acceptor_limit` dials out of one CONNECT (review item 1).
    #[tokio::test(start_paused = true)]
    async fn one_connect_dials_no_more_than_its_acceptor_limit() {
        let (op_manager, events) = op_manager_with_events("driver-acceptor-limit").await;
        let tx = Transaction::new::<ConnectMsg>();
        let acceptors: Vec<_> = (0..10).map(|i| peer(24900 + i)).collect();
        let unreachable = acceptors.iter().map(|a| a.socket_addr().unwrap()).collect();
        let target = 2;
        let log = collection_ends_after(
            &op_manager,
            events,
            unreachable,
            target,
            acceptors.iter().map(|a| response(tx, a)).collect(),
            None,
        )
        .await;
        assert_eq!(
            log.lock().dials.len(),
            crate::operations::connect::bootstrap::acceptor_limit(target)
        );
    }

    fn rejected(tx: Transaction) -> WaiterReply {
        WaiterReply::Reply(NetMessage::V1(NetMessageV1::Connect(
            ConnectMsg::Rejected {
                id: tx,
                desired_location: Location::new(0.5),
            },
        )))
    }

    /// A Rejected arriving while an acceptor is being dialled (a near-terminus
    /// relay accepted and forwarded on, and a later hop rejected) must not
    /// abandon that dial. Returns the end, what the event loop saw, and
    /// whether the gateway was backed off.
    async fn rejected_mid_dial(
        id: &str,
        acceptor_reachable: bool,
    ) -> (ClientConnectEnd, Vec<SocketAddr>, bool) {
        rejected_mid_dial_as(id, acceptor_reachable, false).await
    }

    async fn rejected_mid_dial_as(
        id: &str,
        acceptor_reachable: bool,
        connected_peer: bool,
    ) -> (ClientConnectEnd, Vec<SocketAddr>, bool) {
        let (op_manager, events) = op_manager_with_events(id).await;
        if connected_peer {
            connect_existing_peer(&op_manager, 24895);
        }
        let gateway = peer(24880);
        let gateway_addr = gateway.socket_addr().unwrap();
        let acceptor = peer(24881);
        let unreachable = if acceptor_reachable {
            vec![]
        } else {
            vec![acceptor.socket_addr().unwrap()]
        };
        let log = scripted_event_loop(events, unreachable);
        let tx = Transaction::new::<ConnectMsg>();
        let (replies_tx, replies_rx) = mpsc::channel(8);
        replies_tx.send(response(tx, &acceptor)).await.unwrap();
        replies_tx.send(rejected(tx)).await.unwrap();
        let end = tokio::time::timeout(
            Duration::from_secs(30),
            drive_client_connect_inner(
                tx,
                gateway.clone(),
                gateway_addr,
                Location::new(0.5),
                op_manager.ring.connection_manager.min_connections,
                false,
                replies_rx,
                &op_manager,
                ClientConnectKind::Standard,
            ),
        )
        .await
        .expect("a rejected CONNECT ends once its dial has")
        .expect("driver result");
        // Let the scripted event loop take the driver's last notification.
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(
            log.lock().dials.len(),
            1,
            "the acceptor that answered before the rejection is dialled"
        );
        let failed = log.lock().connect_failed.clone();
        let backed_off = op_manager
            .gateway_backoff
            .lock()
            .is_in_backoff(gateway_addr);
        drop(replies_tx);
        (end, failed, backed_off)
    }

    #[tokio::test(start_paused = true)]
    async fn a_rejection_lets_a_started_dial_finish_and_spares_the_gateway_if_it_connects() {
        let (end, failed, backed_off) = rejected_mid_dial("driver-reject-ok", true).await;
        assert_eq!(end, ClientConnectEnd::Finished);
        assert!(failed.is_empty());
        assert!(
            !backed_off,
            "the CONNECT produced a connection: the gateway must not be backed off"
        );
    }

    /// #3666: a refusal is the gateway's, so it backs off the gateway at each of
    /// its addresses; its other address is not a way around the backoff.
    #[tokio::test(start_paused = true)]
    async fn a_rejection_backs_off_every_address_of_the_gateway() {
        let (op_manager, _events) = op_manager_with_events("driver-reject-both-addrs").await;
        let gateway = peer(GATEWAY_PORTS[0]);
        let gateway_addr = gateway.socket_addr().unwrap();
        let tx = Transaction::new::<ConnectMsg>();
        let (replies_tx, replies_rx) = mpsc::channel(8);
        replies_tx.send(rejected(tx)).await.unwrap();
        let end = drive_client_connect_inner(
            tx,
            gateway,
            gateway_addr,
            Location::new(0.5),
            op_manager.ring.connection_manager.min_connections,
            false,
            replies_rx,
            &op_manager,
            ClientConnectKind::Standard,
        )
        .await
        .expect("driver result");
        assert_eq!(end, ClientConnectEnd::Finished);
        let backoff = op_manager.gateway_backoff.lock();
        assert!(backoff.is_in_backoff(gateway_addr));
        assert!(backoff.is_in_backoff(other_gateway_addr(GATEWAY_PORTS[0])));
        assert!(!backoff.is_in_backoff(peer(GATEWAY_PORTS[1]).socket_addr().unwrap()));
    }

    /// A peer that already has a connection is rotated off a rejecting
    /// gateway whatever its dials do, as on main (rule 2c, review item 3).
    #[tokio::test(start_paused = true)]
    async fn a_connected_peer_is_always_rotated_off_a_rejecting_gateway() {
        let (end, failed, backed_off) =
            rejected_mid_dial_as("driver-reject-connected", true, true).await;
        assert_eq!(end, ClientConnectEnd::Finished);
        assert!(failed.is_empty());
        assert!(
            backed_off,
            "a connected peer always backs off a rejecting gateway"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_rejection_drains_a_failing_dial_without_a_reroute() {
        let (end, failed, backed_off) = rejected_mid_dial("driver-reject-fail", false).await;
        assert_eq!(end, ClientConnectEnd::Finished);
        assert!(
            failed.is_empty(),
            "after a Rejected nobody reads a re-routed acceptor's Response"
        );
        assert!(backed_off, "nothing connected: the gateway is backed off");
    }

    #[tokio::test(start_paused = true)]
    async fn a_dead_gateway_link_is_dropped_but_never_a_ring_connection() {
        let (op_manager, mut events) = op_manager_with_events("driver-dead-link").await;
        let gateway = peer(24865).socket_addr().unwrap();
        let tx = Transaction::new::<ConnectMsg>();
        let drop = {
            let op_manager = op_manager.clone();
            tokio::spawn(async move {
                super::drop_dead_gateway_link(&op_manager, tx, gateway).await;
            })
        };
        let done = match events.recv().await {
            Some(Either::Right(NodeEvent::DropStaleGatewayLink { addr, done })) => {
                assert_eq!(addr, gateway);
                done
            }
            other => panic!("expected a DropStaleGatewayLink for the gateway, got {other:?}"),
        };
        tokio::task::yield_now().await;
        assert!(
            !drop.is_finished(),
            "the caller must wait for the event loop to drop the link"
        );
        done.try_send(()).unwrap();
        tokio::time::timeout(Duration::from_millis(100), drop)
            .await
            .expect("the caller returns once the drop is confirmed")
            .unwrap();

        let in_ring = peer(24866);
        let in_ring_addr = in_ring.socket_addr().unwrap();
        assert!(op_manager.ring.connection_manager.add_connection(
            Location::from_address(&in_ring_addr),
            in_ring_addr,
            in_ring.pub_key().clone(),
            false,
        ));
        super::drop_dead_gateway_link(&op_manager, tx, in_ring_addr).await;
        assert!(
            events.try_recv().is_err(),
            "a gateway that is a ring connection must not be dropped"
        );
    }

    /// #6512: once a relay finishes handling a CONNECT transaction and exits
    /// `active_relay_connect_txs`, a subsequent `ConnectMsg::Request` for the
    /// same tx (e.g. from a DFS backtracking sibling branch) must be rejected
    /// immediately without spawning a new relay driver or forwarding to ring
    /// neighbors.
    #[tokio::test(start_paused = true)]
    async fn start_relay_connect_rejects_recently_relayed_tx_without_spawning_driver() {
        let (op_manager, _events, mut op_execution) =
            op_manager_with_channels("relay-recent-tx-dedup").await;
        // Give the node a connected neighbor closer to desired_location so a
        // spawned driver WOULD forward a Request if the recent-tx gate failed.
        let neighbor = peer(25101);
        let neighbor_addr = neighbor.socket_addr().unwrap();
        let desired_location = Location::from_address(&neighbor_addr);
        assert!(op_manager.ring.connection_manager.add_connection(
            desired_location,
            neighbor_addr,
            neighbor.pub_key().clone(),
            false,
        ));

        let tx = Transaction::new::<ConnectMsg>();
        let joiner = peer(25102);
        let upstream_a = peer(25103).socket_addr().unwrap();
        let upstream_b = peer(25104).socket_addr().unwrap();
        let payload = super::ConnectRequest {
            desired_location,
            joiner,
            ttl: 6,
            visited: crate::operations::VisitedPeers::new(&tx),
            uphill_budget: crate::operations::connect::DEFAULT_UPHILL_BUDGET,
            native_offer: None,
        };

        // First sighting spawns a relay driver and forwards to `neighbor`.
        super::start_relay_connect(op_manager.clone(), tx, payload.clone(), upstream_a)
            .await
            .expect("first start_relay_connect succeeds");
        let (reply_tx, fwd_msg, fwd_target) =
            tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                .await
                .expect("first driver must forward promptly")
                .expect("op_execution open");
        assert_eq!(fwd_target, Some(neighbor_addr));
        assert!(matches!(
            fwd_msg,
            NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { .. }))
        ));

        // Downstream neighbor rejects; driver has no other neighbors, rejects
        // upstream_a, and exits `active_relay_connect_txs`.
        reply_tx
            .send(WaiterReply::Reply(NetMessage::V1(NetMessageV1::Connect(
                ConnectMsg::Rejected {
                    id: tx,
                    desired_location,
                },
            ))))
            .await
            .unwrap();
        drop(reply_tx);
        for _ in 0..50 {
            while op_execution.try_recv().is_ok() {}
            if !op_manager.active_relay_connect_txs.contains_key(&tx) {
                break;
            }
            tokio::task::yield_now().await;
            tokio::time::advance(Duration::from_millis(10)).await;
        }
        assert!(
            !op_manager.active_relay_connect_txs.contains_key(&tx),
            "first relay driver must exit and release active_relay_connect_txs"
        );
        while op_execution.try_recv().is_ok() {}

        let returned_before = op_manager.recent_relay_connect_requests.returned_total();

        // Second sighting from a sibling branch must reject immediately without
        // spawning a driver, even after yielding to let any accidentally spawned
        // task run and forward to `neighbor`.
        super::start_relay_connect(op_manager.clone(), tx, payload, upstream_b)
            .await
            .expect("second start_relay_connect succeeds");
        for _ in 0..5 {
            tokio::task::yield_now().await;
        }

        assert!(
            !op_manager.active_relay_connect_txs.contains_key(&tx),
            "recent-tx rejection must never occupy active_relay_connect_txs"
        );
        assert_eq!(
            op_manager.recent_relay_connect_requests.returned_total(),
            returned_before + 1,
            "recent_relay_connect_requests must record the repeat sighting"
        );

        let (_, msg, target) = op_execution
            .try_recv()
            .expect("recent-tx rejection must emit ConnectMsg::Rejected to upstream_b");
        assert_eq!(target, Some(upstream_b));
        match msg {
            NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Rejected {
                id,
                desired_location: dl,
            })) => {
                assert_eq!(id, tx);
                assert_eq!(dl, desired_location);
            }
            other => panic!("expected ConnectMsg::Rejected, got {other:?}"),
        }
        assert!(
            op_execution.try_recv().is_err(),
            "recent-tx rejection must not spawn a driver or forward to neighbor"
        );
    }

    /// #6512: a relayed tx remains rejected inside the retention window (55 s)
    /// and is re-admitted once two retention generations pass (> 120 s).
    #[tokio::test(start_paused = true)]
    async fn start_relay_connect_recent_tx_retained_within_window_and_expires_after() {
        let (op_manager, _events, mut op_execution) =
            op_manager_with_channels("relay-recent-tx-expiry").await;
        let tx = Transaction::new::<ConnectMsg>();
        let joiner = peer(25105);
        let upstream = peer(25106).socket_addr().unwrap();
        let payload = super::ConnectRequest {
            desired_location: Location::new(0.77),
            joiner,
            ttl: 4,
            visited: crate::operations::VisitedPeers::new(&tx),
            uphill_budget: crate::operations::connect::DEFAULT_UPHILL_BUDGET,
            native_offer: None,
        };

        super::start_relay_connect(op_manager.clone(), tx, payload.clone(), upstream)
            .await
            .expect("initial start_relay_connect succeeds");
        for _ in 0..50 {
            while op_execution.try_recv().is_ok() {}
            if !op_manager.active_relay_connect_txs.contains_key(&tx) {
                break;
            }
            tokio::task::yield_now().await;
            tokio::time::advance(Duration::from_millis(10)).await;
        }
        assert!(!op_manager.active_relay_connect_txs.contains_key(&tx));
        while op_execution.try_recv().is_ok() {}

        // Inside the 60s retention window (at 55s): must still reject.
        tokio::time::advance(
            crate::operations::connect::CONNECT_RECENT_TX_RETENTION - Duration::from_secs(5),
        )
        .await;
        let returned_before = op_manager.recent_relay_connect_requests.returned_total();
        super::start_relay_connect(op_manager.clone(), tx, payload.clone(), upstream)
            .await
            .expect("in-window start_relay_connect succeeds");
        assert_eq!(
            op_manager.recent_relay_connect_requests.returned_total(),
            returned_before + 1,
            "tx must still be remembered at 55s inside the 60s retention window"
        );
        let (_, msg, _) = op_execution.try_recv().expect("in-window Rejected emitted");
        assert!(matches!(
            msg,
            NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Rejected { .. }))
        ));

        // Advance past two full retention generations (> 120s).
        tokio::time::advance(
            crate::operations::connect::CONNECT_RECENT_TX_RETENTION
                .saturating_mul(2)
                .saturating_add(Duration::from_secs(5)),
        )
        .await;

        let returned_after_window = op_manager.recent_relay_connect_requests.returned_total();
        super::start_relay_connect(op_manager.clone(), tx, payload, upstream)
            .await
            .expect("post-expiry start_relay_connect succeeds");
        assert_eq!(
            op_manager.recent_relay_connect_requests.returned_total(),
            returned_after_window,
            "expired tx must be admitted again rather than rejected by recent cache"
        );
        assert!(
            op_manager.active_relay_connect_txs.contains_key(&tx),
            "post-expiry admission must claim active_relay_connect_txs and spawn a driver"
        );
        // Drain the re-admitted driver cleanly before test exit.
        for _ in 0..50 {
            while op_execution.try_recv().is_ok() {}
            if !op_manager.active_relay_connect_txs.contains_key(&tx) {
                break;
            }
            tokio::task::yield_now().await;
            tokio::time::advance(Duration::from_millis(10)).await;
        }
        assert!(!op_manager.active_relay_connect_txs.contains_key(&tx));
    }

    /// #6512: while a relay driver is actively running for `upstream_a`, a
    /// duplicate Request from `upstream_a` drops silently, whereas a Request
    /// from a distinct sibling `upstream_b` receives an immediate `Rejected`.
    #[tokio::test(start_paused = true)]
    async fn start_relay_connect_distinguishes_same_vs_distinct_upstream_while_active() {
        let (op_manager, _events, mut op_execution) =
            op_manager_with_channels("relay-active-sibling-reject").await;
        let neighbor = peer(25110);
        let neighbor_addr = neighbor.socket_addr().unwrap();
        let desired_location = Location::from_address(&neighbor_addr);
        assert!(op_manager.ring.connection_manager.add_connection(
            desired_location,
            neighbor_addr,
            neighbor.pub_key().clone(),
            false,
        ));

        let tx = Transaction::new::<ConnectMsg>();
        let joiner = peer(25111);
        let upstream_a = peer(25112).socket_addr().unwrap();
        let upstream_b = peer(25113).socket_addr().unwrap();
        let payload = super::ConnectRequest {
            desired_location,
            joiner,
            ttl: 6,
            visited: crate::operations::VisitedPeers::new(&tx),
            uphill_budget: crate::operations::connect::DEFAULT_UPHILL_BUDGET,
            native_offer: None,
        };

        super::start_relay_connect(op_manager.clone(), tx, payload.clone(), upstream_a)
            .await
            .unwrap();
        let (reply_tx, _, fwd_target) =
            tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                .await
                .expect("driver forwards to neighbor")
                .expect("channel open");
        assert_eq!(fwd_target, Some(neighbor_addr));
        assert!(op_manager.active_relay_connect_txs.contains_key(&tx));

        // Same-upstream retransmit: silently dropped.
        super::start_relay_connect(op_manager.clone(), tx, payload.clone(), upstream_a)
            .await
            .unwrap();
        assert!(
            op_execution.try_recv().is_err(),
            "same-upstream retransmit while active must drop silently"
        );

        // Distinct-upstream sibling branch: rejected immediately.
        super::start_relay_connect(op_manager.clone(), tx, payload, upstream_b)
            .await
            .unwrap();
        let (_, msg, target) = op_execution
            .try_recv()
            .expect("distinct-upstream sibling while active must receive Rejected");
        assert_eq!(target, Some(upstream_b));
        assert!(matches!(
            msg,
            NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Rejected { id, .. })) if id == tx
        ));

        // Close downstream waiter so driver exits cleanly.
        drop(reply_tx);
        for _ in 0..50 {
            while op_execution.try_recv().is_ok() {}
            if !op_manager.active_relay_connect_txs.contains_key(&tx) {
                break;
            }
            tokio::task::yield_now().await;
            tokio::time::advance(Duration::from_millis(10)).await;
        }
        assert!(!op_manager.active_relay_connect_txs.contains_key(&tx));
    }

    /// #6512: rejecting due to connect-admission overload must NOT poison
    /// `recent_relay_connect_requests` for that transaction.
    #[tokio::test(start_paused = true)]
    async fn start_relay_connect_overload_does_not_poison_recent_tx_cache() {
        let (op_manager, _events, mut op_execution) =
            gateway_op_manager_with_channels("relay-overload-no-poison").await;
        // Exhaust gateway connect admission slots (bounded to
        // MAX_CONCURRENT_GATEWAY_CONNECTS).
        let mut guards = Vec::new();
        while let Some(g) = op_manager.ring.connection_manager.try_admit_connect() {
            guards.push(g);
            assert!(
                guards.len() <= 256,
                "gateway connect admission must have a finite bound"
            );
        }
        assert!(
            !guards.is_empty(),
            "gateway must admit at least one connect before saturating"
        );

        let tx = Transaction::new::<ConnectMsg>();
        let joiner = peer(25115);
        let upstream = peer(25116).socket_addr().unwrap();
        let payload = super::ConnectRequest {
            desired_location: Location::new(0.33),
            joiner,
            ttl: 5,
            visited: crate::operations::VisitedPeers::new(&tx),
            uphill_budget: crate::operations::connect::DEFAULT_UPHILL_BUDGET,
            native_offer: None,
        };

        super::start_relay_connect(op_manager.clone(), tx, payload.clone(), upstream)
            .await
            .unwrap();
        let mut saw_overload_rejected = false;
        for _ in 0..50 {
            while let Ok((_, msg, target)) = op_execution.try_recv() {
                if target == Some(upstream)
                    && matches!(
                        msg,
                        NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Rejected { id, .. }))
                            if id == tx
                    )
                {
                    saw_overload_rejected = true;
                }
            }
            if !op_manager.active_relay_connect_txs.contains_key(&tx) {
                break;
            }
            tokio::task::yield_now().await;
            tokio::time::advance(Duration::from_millis(10)).await;
        }
        assert!(!op_manager.active_relay_connect_txs.contains_key(&tx));
        assert!(
            saw_overload_rejected,
            "overload path must emit ConnectMsg::Rejected upstream"
        );
        while op_execution.try_recv().is_ok() {}

        // Release admission slots: the same tx must NOT be treated as recently
        // relayed because it was never admitted.
        drop(guards);
        let returned_before = op_manager.recent_relay_connect_requests.returned_total();
        super::start_relay_connect(op_manager.clone(), tx, payload, upstream)
            .await
            .unwrap();
        assert_eq!(
            op_manager.recent_relay_connect_requests.returned_total(),
            returned_before,
            "overload-rejected tx must not be poisoned in recent_relay_connect_requests"
        );
        assert!(op_manager.active_relay_connect_txs.contains_key(&tx));
        for _ in 0..50 {
            while op_execution.try_recv().is_ok() {}
            if !op_manager.active_relay_connect_txs.contains_key(&tx) {
                break;
            }
            tokio::task::yield_now().await;
            tokio::time::advance(Duration::from_millis(10)).await;
        }
        assert!(!op_manager.active_relay_connect_txs.contains_key(&tx));
        assert!(
            op_manager
                .recent_relay_connect_requests
                .is_seen(tx, op_manager.ring.time_source.now()),
            "admitted second call must record tx in recent_relay_connect_requests"
        );
    }

    /// #6512: driver-level test verifying `drive_relay_connect` clamps wire
    /// `uphill_budget` and `ttl`, forwards to distinct neighbors on `Rejected`,
    /// and stops backtracking after `MAX_RELAY_REJECT_RETRIES` (3 total
    /// forwards) by sending `Rejected` upstream.
    #[tokio::test(start_paused = true)]
    async fn drive_relay_connect_clamps_wire_bounds_and_caps_rejected_retries() {
        let (op_manager, _events, mut op_execution) =
            op_manager_with_channels("relay-driver-clamp-and-cap").await;
        // Connect 6 distinct ring neighbors so plenty of closer/uphill hops exist.
        let mut neighbors = Vec::new();
        for port in 25120..25126 {
            let p = peer(port);
            let addr = p.socket_addr().unwrap();
            assert!(op_manager.ring.connection_manager.add_connection(
                Location::from_address(&addr),
                addr,
                p.pub_key().clone(),
                false,
            ));
            neighbors.push(p);
        }
        let desired_location = Location::from_address(&neighbors[0].socket_addr().unwrap());
        let tx = Transaction::new::<ConnectMsg>();
        let joiner = peer(25130);
        let upstream = peer(25131).socket_addr().unwrap();
        let payload = super::ConnectRequest {
            desired_location,
            joiner,
            ttl: u8::MAX,
            visited: crate::operations::VisitedPeers::new(&tx),
            uphill_budget: u8::MAX,
            native_offer: None,
        };

        super::start_relay_connect(op_manager.clone(), tx, payload, upstream)
            .await
            .unwrap();

        let (reply_tx, first_msg, first_target) =
            tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                .await
                .expect("driver emits initial forward")
                .expect("channel open");
        let first_target = first_target.expect("forward has target");
        let mut seen_targets = std::collections::HashSet::new();
        seen_targets.insert(first_target);
        let max_ttl = op_manager
            .ring
            .max_hops_to_live
            .max(1)
            .min(u8::MAX as usize) as u8;
        match first_msg {
            NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { payload: fwd, .. })) => {
                assert!(
                    fwd.uphill_budget <= crate::operations::connect::DEFAULT_UPHILL_BUDGET,
                    "drive_relay_connect must clamp wire uphill_budget, got {}",
                    fwd.uphill_budget
                );
                assert!(
                    fwd.ttl < max_ttl,
                    "drive_relay_connect must clamp wire ttl before decrementing, got {} (max_ttl={})",
                    fwd.ttl,
                    max_ttl
                );
            }
            other => panic!("expected initial ConnectMsg::Request forward, got {other:?}"),
        }

        // Feed MAX_RELAY_REJECT_RETRIES + 1 rejections: first 2 should retry to
        // fresh neighbors, 3rd must stop backtracking and send Rejected upstream.
        let mut retry_forwards = 0usize;
        let mut upstream_rejected = false;
        for _ in 0..=crate::operations::connect::MAX_RELAY_REJECT_RETRIES {
            reply_tx
                .send(WaiterReply::Reply(NetMessage::V1(NetMessageV1::Connect(
                    ConnectMsg::Rejected {
                        id: tx,
                        desired_location,
                    },
                ))))
                .await
                .unwrap();
            let (_, msg, target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("driver reacts to Rejected")
                    .expect("channel open");
            match msg {
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { .. })) => {
                    let t = target.expect("retry forward has target");
                    assert!(
                        seen_targets.insert(t),
                        "relay must never re-pick a previously rejected peer {t}"
                    );
                    retry_forwards += 1;
                }
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Rejected { id, .. })) => {
                    assert_eq!(id, tx);
                    assert_eq!(target, Some(upstream));
                    upstream_rejected = true;
                }
                other => panic!("unexpected outbound message on Rejected retry: {other:?}"),
            }
        }

        assert_eq!(
            retry_forwards,
            crate::operations::connect::MAX_RELAY_REJECT_RETRIES,
            "driver must perform exactly MAX_RELAY_REJECT_RETRIES retries before rejecting upstream"
        );
        assert!(
            upstream_rejected,
            "driver must emit ConnectMsg::Rejected upstream once retry cap is hit"
        );

        drop(reply_tx);
        for _ in 0..50 {
            if !op_manager.active_relay_connect_txs.contains_key(&tx) {
                break;
            }
            tokio::task::yield_now().await;
            tokio::time::advance(Duration::from_millis(10)).await;
        }
        assert!(!op_manager.active_relay_connect_txs.contains_key(&tx));
    }

    /// #6512: a reflected `ConnectMsg::Request` carrying this node's own
    /// originated CONNECT transaction ID (recorded by
    /// `start_client_connect_counted`) is rejected immediately without spawning
    /// a relay driver that would call `release_pending_op_slot(tx)`.
    #[tokio::test(start_paused = true)]
    async fn reflected_request_for_own_client_connect_tx_does_not_spawn_driver() {
        let (op_manager, mut events, mut op_execution) =
            op_manager_with_channels("relay-reflected-own-tx").await;
        let tx = Transaction::new::<ConnectMsg>();
        let gateway = peer(25135);
        let gateway_addr = gateway.socket_addr().unwrap();
        let own = op_manager.ring.connection_manager.own_location();

        // Actually invoke `start_client_connect_counted` so removing its
        // `recent_relay_connect_requests.record(tx, ...)` fails this test.
        let op_for_client = op_manager.clone();
        let client_task = tokio::spawn(async move {
            super::start_client_connect_counted(
                tx,
                gateway,
                gateway_addr,
                &op_for_client,
                own,
                Location::new(0.11),
                None,
                Some(Duration::from_secs(30)),
                ClientConnectKind::Standard,
            )
            .await
        });

        // Wait until the client driver emits its initial ConnectMsg::Request.
        let (client_reply_tx, init_msg, init_target) =
            tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                .await
                .expect("client connect must emit initial Request")
                .expect("op_execution open");
        assert_eq!(init_target, Some(gateway_addr));
        assert!(matches!(
            init_msg,
            NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { id, .. })) if id == tx
        ));

        let attacker = peer(25136).socket_addr().unwrap();
        let payload = super::ConnectRequest {
            desired_location: Location::new(0.11),
            joiner: peer(25137),
            ttl: 0,
            visited: crate::operations::VisitedPeers::new(&tx),
            uphill_budget: 0,
            native_offer: None,
        };

        super::start_relay_connect(op_manager.clone(), tx, payload, attacker)
            .await
            .unwrap();
        for _ in 0..5 {
            tokio::task::yield_now().await;
        }

        assert!(!op_manager.active_relay_connect_txs.contains_key(&tx));
        let (_, msg, target) = op_execution
            .try_recv()
            .expect("reflected own tx must receive Rejected");
        assert_eq!(target, Some(attacker));
        assert!(matches!(
            msg,
            NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Rejected { id, .. })) if id == tx
        ));
        while let Ok(ev) = events.try_recv() {
            assert!(
                !matches!(ev, Either::Right(NodeEvent::TransactionCompleted(done_tx)) if done_tx == tx),
                "reflected own tx must never spawn a relay driver or emit TransactionCompleted"
            );
        }

        drop(client_reply_tx);
        let client_res = client_task.await;
        assert!(
            client_res.is_ok(),
            "client connect task should exit cleanly"
        );
    }

    /// #6512: two `start_relay_connect` calls for the same tx from the SAME
    /// upstream drop the second silently instead of sending a spurious
    /// `Rejected` to the active upstream. (Cross-thread serialization of
    /// `Entry::Vacant -> is_seen -> entry.insert` is pinned structurally by
    /// `start_relay_connect_inserts_into_dedup_set`.)
    #[tokio::test(start_paused = true)]
    async fn concurrent_same_upstream_requests_never_emit_spurious_rejected() {
        let (op_manager, _events, mut op_execution) =
            op_manager_with_channels("relay-concurrent-same-upstream").await;
        let neighbor = peer(25140);
        let neighbor_addr = neighbor.socket_addr().unwrap();
        let desired_location = Location::from_address(&neighbor_addr);
        assert!(op_manager.ring.connection_manager.add_connection(
            desired_location,
            neighbor_addr,
            neighbor.pub_key().clone(),
            false,
        ));

        let tx = Transaction::new::<ConnectMsg>();
        let upstream = peer(25141).socket_addr().unwrap();
        let payload = super::ConnectRequest {
            desired_location,
            joiner: peer(25142),
            ttl: 6,
            visited: crate::operations::VisitedPeers::new(&tx),
            uphill_budget: crate::operations::connect::DEFAULT_UPHILL_BUDGET,
            native_offer: None,
        };

        let (r1, r2) = tokio::join!(
            super::start_relay_connect(op_manager.clone(), tx, payload.clone(), upstream),
            super::start_relay_connect(op_manager.clone(), tx, payload, upstream),
        );
        r1.unwrap();
        r2.unwrap();

        let (reply_tx, fwd_msg, fwd_target) =
            tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                .await
                .expect("winner forwards downstream")
                .expect("channel open");
        assert_eq!(fwd_target, Some(neighbor_addr));
        assert!(matches!(
            fwd_msg,
            NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { .. }))
        ));
        // The winner may also accept the joiner itself (a random decision),
        // which sends one `Response` upstream. Anything else is the duplicate
        // leaking through.
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        let mut responses = 0;
        while let Ok((_, msg, target)) = op_execution.try_recv() {
            assert!(
                matches!(
                    msg,
                    NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Response { .. }))
                ) && target == Some(upstream),
                "concurrent same-upstream retransmit must drop silently, got {msg:?}"
            );
            responses += 1;
        }
        assert!(responses <= 1, "the joiner was accepted twice");

        drop(reply_tx);
        for _ in 0..50 {
            while op_execution.try_recv().is_ok() {}
            if !op_manager.active_relay_connect_txs.contains_key(&tx) {
                break;
            }
            tokio::task::yield_now().await;
            tokio::time::advance(Duration::from_millis(10)).await;
        }
        assert!(!op_manager.active_relay_connect_txs.contains_key(&tx));
    }

    #[tokio::test(start_paused = true)]
    async fn start_client_connect_counted_registers_only_bootstrap_and_preserves_reservations() {
        let (op_manager, _events, mut op_execution) =
            op_manager_with_channels("client-connect-raii-cleanup").await;
        let own = op_manager.ring.connection_manager.own_location();

        // 1. Bootstrap kind registers target peer while in flight, unregisters on
        // timeout exit, and does NOT wipe an unrelated pending reservation.
        let cached_peer = peer(25150);
        let cached_addr = cached_peer.socket_addr().unwrap();
        let cached_loc = Location::from_address(&cached_addr);
        assert!(
            op_manager
                .ring
                .connection_manager
                .should_accept(cached_loc, cached_addr)
        );

        let tx1 = Transaction::new::<ConnectMsg>();
        let op_mgr_clone = op_manager.clone();
        let peer_clone = cached_peer.clone();
        let own_clone = own.clone();
        let join_handle = tokio::spawn(async move {
            super::start_client_connect_counted(
                tx1,
                peer_clone,
                cached_addr,
                &op_mgr_clone,
                own_clone,
                cached_loc,
                None,
                Some(Duration::from_millis(50)),
                super::ClientConnectKind::Bootstrap,
            )
            .await
        });

        let (_reply_tx, _msg, target) =
            tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                .await
                .expect("request sent")
                .expect("channel open");
        assert_eq!(target, Some(cached_addr));
        assert_eq!(
            op_manager.peek_target_peer(&tx1),
            Some(cached_peer.clone()),
            "Bootstrap CONNECT must register target peer while in flight"
        );

        let res = tokio::time::timeout(Duration::from_secs(1), join_handle)
            .await
            .expect("connect exits on timeout")
            .expect("task did not panic")
            .expect("timeout returns Ok(0)");
        assert_eq!(res, 0);
        assert_eq!(
            op_manager.peek_target_peer(&tx1),
            None,
            "target peer must be unregistered after exit"
        );
        assert!(
            op_manager
                .ring
                .connection_manager
                .has_connection_or_pending(cached_addr),
            "start_client_connect_counted must NOT wipe unrelated pending reservations (token-owned by join_ring_request_inner)"
        );

        // 2. Standard kind (Ring::acquire_new) must NOT register target peer, and
        // send error must never prune an established ring connection.
        let established_peer = peer(25151);
        let established_addr = established_peer.socket_addr().unwrap();
        let established_loc = Location::from_address(&established_addr);
        assert!(op_manager.ring.connection_manager.add_connection(
            established_loc,
            established_addr,
            established_peer.pub_key().clone(),
            false,
        ));
        let tx_std = Transaction::new::<ConnectMsg>();
        let op_mgr_std = op_manager.clone();
        let peer_std = established_peer.clone();
        let own_std = own.clone();
        let std_handle = tokio::spawn(async move {
            super::start_client_connect_counted(
                tx_std,
                peer_std,
                established_addr,
                &op_mgr_std,
                own_std,
                established_loc,
                None,
                Some(Duration::from_millis(50)),
                super::ClientConnectKind::Standard,
            )
            .await
        });
        let (_std_reply_tx, _msg, target) =
            tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                .await
                .expect("standard request sent")
                .expect("channel open");
        assert_eq!(target, Some(established_addr));
        assert_eq!(
            op_manager.peek_target_peer(&tx_std),
            None,
            "Standard CONNECT (Ring::acquire_new) must NOT register outbound_target_peers"
        );
        let std_res = tokio::time::timeout(Duration::from_secs(1), std_handle)
            .await
            .expect("standard connect exits")
            .expect("standard connect did not panic")
            .expect("standard connect timeout returns Ok(0)");
        assert_eq!(std_res, 0);

        drop(op_execution);
        let tx2 = Transaction::new::<ConnectMsg>();
        let err = super::start_client_connect_counted(
            tx2,
            established_peer,
            established_addr,
            &op_manager,
            own,
            established_loc,
            None,
            Some(Duration::from_millis(50)),
            super::ClientConnectKind::Standard,
        )
        .await;
        assert!(err.is_err(), "closed op_execution channel must return Err");
        assert_eq!(op_manager.peek_target_peer(&tx2), None);
        assert!(
            op_manager
                .ring
                .connection_manager
                .is_in_ring(established_addr),
            "send error must NEVER prune an established ring connection"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn drive_client_connect_exits_promptly_when_bootstrap_round_cancelled() {
        let (op_manager, mut events, mut op_execution) =
            op_manager_with_channels("client-connect-round-cancel").await;
        let own = op_manager.ring.connection_manager.own_location();
        let gw = peer(25152);
        let gw_addr = gw.socket_addr().unwrap();
        let gw_loc = Location::from_address(&gw_addr);

        let mut round = super::super::bootstrap::BootstrapRoundGuard::try_begin(
            &op_manager.bootstrap_pacer,
            Instant::now(),
        )
        .expect("begin bootstrap round");
        round.issue();
        let round_cancel = round.cancel_token();

        let tx = Transaction::new::<ConnectMsg>();
        let op_mgr_clone = op_manager.clone();
        let gw_clone = gw.clone();
        let join_handle = tokio::spawn(async move {
            super::start_client_connect_counted(
                tx,
                gw_clone,
                gw_addr,
                &op_mgr_clone,
                own,
                gw_loc,
                Some(round_cancel),
                None,
                super::ClientConnectKind::Bootstrap,
            )
            .await
        });

        let (_held_reply_tx, _msg, target) =
            tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                .await
                .expect("connect request sent")
                .expect("channel open");
        assert_eq!(target, Some(gw_addr));

        // Cancel round via force_reset_for_suspend while reply channel is still open.
        op_manager
            .bootstrap_pacer
            .lock()
            .force_reset_for_suspend(Instant::now());

        let res = tokio::time::timeout(Duration::from_secs(2), join_handle)
            .await
            .expect("cancelled bootstrap round must exit promptly without waiting for TTL")
            .expect("task did not panic")
            .expect("cancelled round exits cleanly");
        drop(round);
        assert_eq!(res, 0);
        assert_eq!(op_manager.peek_target_peer(&tx), None);
        let mut saw_completed = false;
        while let Ok(ev) = events.try_recv() {
            if matches!(ev, Either::Right(NodeEvent::TransactionCompleted(done_tx)) if done_tx == tx)
            {
                saw_completed = true;
            }
        }
        assert!(
            saw_completed,
            "cancelled bootstrap round must release its pending_op_results slot"
        );
    }

    /// Helper for #6698: drives a relay whose own location is within
    /// `NEAR_TERMINUS_DISTANCE` of `desired_location` with two closer
    /// neighbors. Blocks local acceptance on the initial forward by
    /// pre-reserving the joiner's address, then releases that reservation
    /// before injecting the trigger returned by `make_trigger` (`Rejected` or
    /// `ConnectFailed`).
    /// Uses a seeded RNG and a fresh `OpManager` per trial so repeated
    /// failures never poison `acceptor_reliability` or
    /// `connect_forward_estimator`. When the retry's `handle_request`
    /// returns both `retry.forward` and `retry.accept`, verifies that BOTH
    /// are executed (downstream `Request`, upstream `Response`, and
    /// `NodeEvent::ExpectPeerConnection`) with no spurious upstream fallback.
    async fn assert_retry_handles_both_forward_and_accept(
        label: &str,
        make_trigger: impl Fn(Transaction, Location, SocketAddr) -> ConnectMsg,
    ) {
        let _rng = crate::config::GlobalRng::seed_guard(0x6698_0001);
        let upstream = peer(25162).socket_addr().unwrap();

        let mut hit_both = false;
        for trial in 0..64u16 {
            let trial_label = format!("{label}-{trial}");
            let (op_manager, mut events, mut op_execution) =
                op_manager_with_channels(&trial_label).await;
            let own_loc = op_manager
                .ring
                .connection_manager
                .own_location()
                .location()
                .expect("addressed op_manager has own location");
            // Place desired_location within NEAR_TERMINUS_DISTANCE (0.05) of own_loc
            // so near-terminus acceptance can trigger while forwarding.
            let desired_location = Location::new((own_loc.as_f64() + 0.02).rem_euclid(1.0));
            let own_dist = own_loc.distance(desired_location).as_f64();

            // Find two distinct neighbors whose real address-derived locations are
            // strictly closer to desired_location than own_loc, so both the initial
            // forward and the retry forward take the greedy next-hop branch.
            let mut closer_neighbors = Vec::new();
            for port in 25500..27000u16 {
                let candidate = peer(port);
                let addr = candidate.socket_addr().unwrap();
                let loc = Location::from_address(&addr);
                if loc.distance(desired_location).as_f64() < own_dist {
                    assert!(op_manager.ring.connection_manager.add_connection(
                        loc,
                        addr,
                        candidate.pub_key().clone(),
                        false,
                    ));
                    closer_neighbors.push(candidate);
                    if closer_neighbors.len() == 2 {
                        break;
                    }
                }
            }
            assert_eq!(
                closer_neighbors.len(),
                2,
                "expected two neighbors strictly closer to desired_location than own_loc"
            );
            let neighbor_addrs = [
                closer_neighbors[0].socket_addr().unwrap(),
                closer_neighbors[1].socket_addr().unwrap(),
            ];

            let joiner = peer(25200 + trial);
            let joiner_addr = joiner.socket_addr().unwrap();
            let joiner_loc = Location::from_address(&joiner_addr);

            // Prevent local acceptance on the initial forward so `accepted_locally`
            // stays false when the retry triggers.
            assert!(
                op_manager
                    .ring
                    .connection_manager
                    .should_accept(joiner_loc, joiner_addr),
                "pre-reserve joiner address before initial forward"
            );

            let tx = Transaction::new::<ConnectMsg>();
            let payload = super::ConnectRequest {
                desired_location,
                joiner,
                ttl: 6,
                visited: crate::operations::VisitedPeers::new(&tx),
                uphill_budget: crate::operations::connect::DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            };

            super::start_relay_connect(op_manager.clone(), tx, payload, upstream)
                .await
                .unwrap();

            let (reply_tx, first_msg, first_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("driver emits initial forward")
                    .expect("channel open");
            let first_target = first_target.expect("initial forward has target");
            assert!(neighbor_addrs.contains(&first_target));
            assert!(matches!(
                first_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { .. }))
            ));

            // Allow local acceptance on the retry.
            assert!(
                op_manager
                    .ring
                    .connection_manager
                    .release_pending_reservation(joiner_addr),
                "release pre-reservation before retry"
            );
            while events.try_recv().is_ok() {}

            reply_tx
                .send(WaiterReply::Reply(NetMessage::V1(NetMessageV1::Connect(
                    make_trigger(tx, desired_location, first_target),
                ))))
                .await
                .unwrap();

            // Wait for the retry forward to the second neighbor.
            let (_, retry_msg, retry_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("driver emits retry forward")
                    .expect("channel open");
            let retry_target = retry_target.expect("retry forward has target");
            assert!(
                neighbor_addrs.contains(&retry_target) && retry_target != first_target,
                "retry must forward to the other neighbor"
            );
            assert!(matches!(
                retry_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { .. }))
            ));

            // `should_accept` runs inside `handle_request` before the retry forward
            // is sent, so `has_connection_or_pending` already tells us whether this
            // trial returned BOTH `retry.forward` and `retry.accept`.
            let accepted_in_handle_request = op_manager
                .ring
                .connection_manager
                .has_connection_or_pending(joiner_addr);

            if accepted_in_handle_request {
                hit_both = true;
                let (_, resp_msg, resp_target) =
                    tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                        .await
                        .expect("retry that both forwarded and accepted must still send ConnectMsg::Response upstream")
                        .expect("channel open");
                assert_eq!(resp_target, Some(upstream));
                assert!(
                    matches!(
                        resp_msg,
                        NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Response { id, .. }))
                            if id == tx
                    ),
                    "expected ConnectMsg::Response upstream, got {resp_msg:?}"
                );
                let mut saw_expect_connection = false;
                while let Ok(ev) = events.try_recv() {
                    if matches!(
                        ev,
                        Either::Right(NodeEvent::ExpectPeerConnection { addr, .. })
                            if addr == joiner_addr
                    ) {
                        saw_expect_connection = true;
                    }
                }
                assert!(
                    saw_expect_connection,
                    "retry that both forwarded and accepted must still dispatch ExpectPeerConnection"
                );
            }

            // Let the driver return to its recv loop and verify no spurious
            // fallback (Rejected/ConnectFailed/extra Response) was emitted.
            for _ in 0..5 {
                tokio::task::yield_now().await;
            }
            if let Ok((_, extra_msg, extra_target)) = op_execution.try_recv() {
                panic!(
                    "unexpected extra outbound message on retry: {extra_msg:?} -> {extra_target:?}"
                );
            }
            assert!(
                op_manager.active_relay_connect_txs.contains_key(&tx),
                "driver must stay active awaiting replies from the retry forward"
            );

            drop(reply_tx);
            for _ in 0..50 {
                if !op_manager.active_relay_connect_txs.contains_key(&tx) {
                    break;
                }
                tokio::task::yield_now().await;
                tokio::time::advance(Duration::from_millis(10)).await;
            }
            assert!(
                !op_manager.active_relay_connect_txs.contains_key(&tx),
                "driver must exit and unregister tx after reply channel closes"
            );
            if hit_both {
                break;
            }
        }
        assert!(
            hit_both,
            "expected near-terminus retry to return both forward and accept within 64 trials"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn drive_relay_connect_rejected_retry_handles_both_forward_and_accept() {
        assert_retry_handles_both_forward_and_accept(
            "relay-rejected-retry-both",
            |tx, desired_location, _failed_target| ConnectMsg::Rejected {
                id: tx,
                desired_location,
            },
        )
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn drive_relay_connect_connect_failed_retry_handles_both_forward_and_accept() {
        assert_retry_handles_both_forward_and_accept(
            "relay-connect-failed-retry-both",
            |tx, _desired_location, failed_target| ConnectMsg::ConnectFailed {
                id: tx,
                failed_acceptor_addr: failed_target,
            },
        )
        .await;
    }

    /// Deterministic strict-terminus coverage for the retry fallback guards
    /// (`if !retry_forwarded && !retry_accepted`) on both `Rejected` and
    /// `ConnectFailed`:
    /// - `(false, true)` emits `Response` + `ExpectPeerConnection` without
    ///   emitting a fallback `Rejected` or `ConnectFailed` upstream.
    /// - `(false, false)` on `ConnectFailed` propagates `ConnectFailed` upstream.
    #[tokio::test(start_paused = true)]
    async fn drive_relay_connect_retry_accept_only_and_connect_failed_fallback() {
        let upstream = peer(25163).socket_addr().unwrap();

        // 1. Strict-terminus accept-only `(false, true)` on both Rejected and ConnectFailed.
        for (label, is_connect_failed) in [
            ("relay-retry-accept-only-rejected", false),
            ("relay-retry-accept-only-connect-failed", true),
        ] {
            let (op_manager, mut events, mut op_execution) = op_manager_with_channels(label).await;
            let own_loc = op_manager
                .ring
                .connection_manager
                .own_location()
                .location()
                .expect("addressed op_manager has own location");
            // Farther than NEAR_TERMINUS_DISTANCE (0.05) so initial forward never accepts,
            // with only one closer neighbor so retry deterministically reaches strict terminus.
            let desired_location = Location::new((own_loc.as_f64() + 0.10).rem_euclid(1.0));
            let own_dist = own_loc.distance(desired_location).as_f64();
            let mut single_neighbor = None;
            for port in 25500..27000u16 {
                let candidate = peer(port);
                let addr = candidate.socket_addr().unwrap();
                let loc = Location::from_address(&addr);
                if loc.distance(desired_location).as_f64() < own_dist {
                    assert!(op_manager.ring.connection_manager.add_connection(
                        loc,
                        addr,
                        candidate.pub_key().clone(),
                        false,
                    ));
                    single_neighbor = Some(addr);
                    break;
                }
            }
            let neighbor_addr = single_neighbor.expect("one closer neighbor");
            let joiner = peer(25290);
            let joiner_addr = joiner.socket_addr().unwrap();
            let tx = Transaction::new::<ConnectMsg>();
            let payload = super::ConnectRequest {
                desired_location,
                joiner,
                ttl: 6,
                visited: crate::operations::VisitedPeers::new(&tx),
                uphill_budget: 0,
                native_offer: None,
            };

            super::start_relay_connect(op_manager.clone(), tx, payload, upstream)
                .await
                .unwrap();

            let (reply_tx, first_msg, first_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("initial forward")
                    .expect("channel open");
            assert_eq!(first_target, Some(neighbor_addr));
            assert!(matches!(
                first_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { .. }))
            ));
            while events.try_recv().is_ok() {}

            let trigger = if is_connect_failed {
                ConnectMsg::ConnectFailed {
                    id: tx,
                    failed_acceptor_addr: neighbor_addr,
                }
            } else {
                ConnectMsg::Rejected {
                    id: tx,
                    desired_location,
                }
            };
            reply_tx
                .send(WaiterReply::Reply(NetMessage::V1(NetMessageV1::Connect(
                    trigger,
                ))))
                .await
                .unwrap();

            let (_, resp_msg, resp_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("strict-terminus retry emits Response")
                    .expect("channel open");
            assert_eq!(resp_target, Some(upstream));
            assert!(matches!(
                resp_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Response { id, .. })) if id == tx
            ));
            let mut saw_expect = false;
            while let Ok(ev) = events.try_recv() {
                if matches!(
                    ev,
                    Either::Right(NodeEvent::ExpectPeerConnection { addr, .. }) if addr == joiner_addr
                ) {
                    saw_expect = true;
                }
            }
            assert!(
                saw_expect,
                "{label}: accept-only retry must dispatch ExpectPeerConnection"
            );
            for _ in 0..5 {
                tokio::task::yield_now().await;
            }
            if let Ok((_, extra_msg, extra_target)) = op_execution.try_recv() {
                panic!(
                    "{label}: accept-only retry must not emit fallback {extra_msg:?} -> {extra_target:?}"
                );
            }
            assert!(
                op_manager.active_relay_connect_txs.contains_key(&tx),
                "{label}: driver must remain active after local accept"
            );
            drop(reply_tx);
            for _ in 0..50 {
                if !op_manager.active_relay_connect_txs.contains_key(&tx) {
                    break;
                }
                tokio::task::yield_now().await;
                tokio::time::advance(Duration::from_millis(10)).await;
            }
            assert!(
                !op_manager.active_relay_connect_txs.contains_key(&tx),
                "{label}: driver must exit after reply channel closes"
            );
        }

        // 2. Deterministic `(true, false)` forward-only on ConnectFailed:
        //    outside NEAR_TERMINUS_DISTANCE with 2 closer neighbors, verifies
        //    retry forwards to the second neighbor without emitting fallback.
        {
            let (op_manager, _events, mut op_execution) =
                op_manager_with_channels("relay-connect-failed-forward-only").await;
            let own_loc = op_manager
                .ring
                .connection_manager
                .own_location()
                .location()
                .expect("addressed op_manager has own location");
            let desired_location = Location::new((own_loc.as_f64() + 0.10).rem_euclid(1.0));
            let own_dist = own_loc.distance(desired_location).as_f64();
            let mut two_neighbors = Vec::new();
            for port in 25500..27000u16 {
                let candidate = peer(port);
                let addr = candidate.socket_addr().unwrap();
                let loc = Location::from_address(&addr);
                if loc.distance(desired_location).as_f64() < own_dist {
                    assert!(op_manager.ring.connection_manager.add_connection(
                        loc,
                        addr,
                        candidate.pub_key().clone(),
                        false,
                    ));
                    two_neighbors.push(addr);
                    if two_neighbors.len() == 2 {
                        break;
                    }
                }
            }
            assert_eq!(two_neighbors.len(), 2, "expected two closer neighbors");
            let joiner = peer(25292);
            let tx = Transaction::new::<ConnectMsg>();
            let payload = super::ConnectRequest {
                desired_location,
                joiner,
                ttl: 6,
                visited: crate::operations::VisitedPeers::new(&tx),
                uphill_budget: 0,
                native_offer: None,
            };
            super::start_relay_connect(op_manager.clone(), tx, payload, upstream)
                .await
                .unwrap();
            let (reply_tx, first_msg, first_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("initial forward")
                    .expect("channel open");
            let first_target = first_target.expect("initial forward target");
            assert!(two_neighbors.contains(&first_target));
            assert!(matches!(
                first_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { .. }))
            ));
            reply_tx
                .send(WaiterReply::Reply(NetMessage::V1(NetMessageV1::Connect(
                    ConnectMsg::ConnectFailed {
                        id: tx,
                        failed_acceptor_addr: first_target,
                    },
                ))))
                .await
                .unwrap();
            let (_, retry_msg, retry_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("ConnectFailed forward-only retry emits Request")
                    .expect("channel open");
            let retry_target = retry_target.expect("retry forward target");
            assert!(two_neighbors.contains(&retry_target) && retry_target != first_target);
            assert!(matches!(
                retry_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { .. }))
            ));
            for _ in 0..5 {
                tokio::task::yield_now().await;
            }
            if let Ok((_, extra_msg, extra_target)) = op_execution.try_recv() {
                panic!(
                    "ConnectFailed forward-only retry must not emit extra {extra_msg:?} -> {extra_target:?}"
                );
            }
            assert!(
                op_manager.active_relay_connect_txs.contains_key(&tx),
                "driver must stay active after ConnectFailed forward-only retry"
            );
            drop(reply_tx);
            for _ in 0..50 {
                if !op_manager.active_relay_connect_txs.contains_key(&tx) {
                    break;
                }
                tokio::task::yield_now().await;
                tokio::time::advance(Duration::from_millis(10)).await;
            }
            assert!(
                !op_manager.active_relay_connect_txs.contains_key(&tx),
                "driver must exit after reply channel closes"
            );
        }

        // 3. `(false, false)` on ConnectFailed propagates ConnectFailed upstream.
        let (op_manager, _events, mut op_execution) =
            op_manager_with_channels("relay-connect-failed-propagate").await;
        let own_loc = op_manager
            .ring
            .connection_manager
            .own_location()
            .location()
            .expect("addressed op_manager has own location");
        let desired_location = Location::new((own_loc.as_f64() + 0.10).rem_euclid(1.0));
        let own_dist = own_loc.distance(desired_location).as_f64();
        let mut single_neighbor = None;
        for port in 25500..27000u16 {
            let candidate = peer(port);
            let addr = candidate.socket_addr().unwrap();
            let loc = Location::from_address(&addr);
            if loc.distance(desired_location).as_f64() < own_dist {
                assert!(op_manager.ring.connection_manager.add_connection(
                    loc,
                    addr,
                    candidate.pub_key().clone(),
                    false,
                ));
                single_neighbor = Some(addr);
                break;
            }
        }
        let neighbor_addr = single_neighbor.expect("one closer neighbor");
        let joiner = peer(25291);
        let joiner_addr = joiner.socket_addr().unwrap();
        // Keep joiner pre-reserved so strict-terminus retry cannot accept locally,
        // and uphill_budget == 0 so it cannot route uphill either.
        assert!(
            op_manager
                .ring
                .connection_manager
                .should_accept(Location::from_address(&joiner_addr), joiner_addr)
        );
        let tx = Transaction::new::<ConnectMsg>();
        let payload = super::ConnectRequest {
            desired_location,
            joiner,
            ttl: 6,
            visited: crate::operations::VisitedPeers::new(&tx),
            uphill_budget: 0,
            native_offer: None,
        };
        super::start_relay_connect(op_manager.clone(), tx, payload, upstream)
            .await
            .unwrap();
        let (reply_tx, _, _) = tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
            .await
            .expect("initial forward")
            .expect("channel open");
        reply_tx
            .send(WaiterReply::Reply(NetMessage::V1(NetMessageV1::Connect(
                ConnectMsg::ConnectFailed {
                    id: tx,
                    failed_acceptor_addr: neighbor_addr,
                },
            ))))
            .await
            .unwrap();
        let (_, prop_msg, prop_target) =
            tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                .await
                .expect("ConnectFailed fallback must propagate upstream")
                .expect("channel open");
        assert_eq!(prop_target, Some(upstream));
        assert!(matches!(
            prop_msg,
            NetMessage::V1(NetMessageV1::Connect(ConnectMsg::ConnectFailed {
                id,
                failed_acceptor_addr,
            })) if id == tx && failed_acceptor_addr == neighbor_addr
        ));
        drop(reply_tx);
        for _ in 0..50 {
            if !op_manager.active_relay_connect_txs.contains_key(&tx) {
                break;
            }
            tokio::task::yield_now().await;
            tokio::time::advance(Duration::from_millis(10)).await;
        }
        assert!(
            !op_manager.active_relay_connect_txs.contains_key(&tx),
            "driver must exit after reply channel closes"
        );
    }

    /// Test wrapper around `RelayEnv` that injects addressless `PeerKeyLocation`
    /// candidates into `select_next_hop` so `#6697` tests deterministically
    /// exercise the `ForwardDispatch::Unsent` path even though production
    /// `ConnectionManager::routing_candidates` already filters `None` addresses.
    struct AddresslessRelayEnv<'a> {
        inner: super::RelayEnv<'a>,
        addressless_next_hops: Vec<PeerKeyLocation>,
        prefer_inner_first: bool,
        addressless_selected: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl super::super::RelayContext for AddresslessRelayEnv<'_> {
        fn self_location(&self) -> &PeerKeyLocation {
            self.inner.self_location()
        }

        fn should_accept(&self, joiner: &crate::ring::KnownPeerKeyLocation) -> bool {
            self.inner.should_accept(joiner)
        }

        fn should_accept_first_hop_fallback(
            &self,
            joiner: &crate::ring::KnownPeerKeyLocation,
            cause: crate::ring::FirstHopFallbackCause,
        ) -> bool {
            self.inner.should_accept_first_hop_fallback(joiner, cause)
        }

        fn leaf_admission(&self, joiner_addr: SocketAddr) -> Option<bool> {
            self.inner.leaf_admission(joiner_addr)
        }

        fn record_unreachable_joiner_report(&self, joiner_addr: SocketAddr) -> u32 {
            self.inner.record_unreachable_joiner_report(joiner_addr)
        }

        fn select_next_hop(
            &self,
            desired_location: Location,
            visited: &crate::operations::VisitedPeers,
            scope: &super::super::ScopeFilter,
            recency: &std::collections::HashMap<PeerKeyLocation, tokio::time::Instant>,
            estimator: &super::super::ConnectForwardEstimator,
        ) -> Option<PeerKeyLocation> {
            if self.prefer_inner_first {
                if let Some(peer) =
                    self.inner
                        .select_next_hop(desired_location, visited, scope, recency, estimator)
                {
                    return Some(peer);
                }
            }
            for cand in &self.addressless_next_hops {
                if !recency.contains_key(cand) {
                    self.addressless_selected
                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    return Some(cand.clone());
                }
            }
            if !self.prefer_inner_first {
                self.inner
                    .select_next_hop(desired_location, visited, scope, recency, estimator)
            } else {
                None
            }
        }

        fn select_uphill_hop(
            &self,
            desired_location: Location,
            visited: &crate::operations::VisitedPeers,
            scope: &super::super::ScopeFilter,
            recency: &std::collections::HashMap<PeerKeyLocation, tokio::time::Instant>,
        ) -> Option<PeerKeyLocation> {
            self.inner
                .select_uphill_hop(desired_location, visited, scope, recency)
        }

        fn native_readiness(&self) -> super::super::native::NativeReadiness {
            self.inner.native_readiness()
        }

        fn holds_transport_to(&self, joiner: &PeerKeyLocation) -> bool {
            self.inner.holds_transport_to(joiner)
        }

        fn admit_native_setup(
            &self,
            joiner: &PeerKeyLocation,
        ) -> Result<super::super::native::SetupTicket, super::super::native::SetupAdmissionRefusal>
        {
            self.inner.admit_native_setup(joiner)
        }

        fn native_setup_room(
            &self,
            joiner: &PeerKeyLocation,
        ) -> Result<(), super::super::native::SetupAdmissionRefusal> {
            self.inner.native_setup_room(joiner)
        }
    }

    fn find_uphill_peer(
        own_loc: Location,
        desired: Location,
    ) -> (PeerKeyLocation, SocketAddr, Location) {
        let own_dist = own_loc.distance(desired).as_f64();
        for port in 25500..27500u16 {
            let candidate = peer(port);
            let addr = candidate.socket_addr().unwrap();
            let loc = Location::from_address(&addr);
            if loc.distance(desired).as_f64() > own_dist + 0.05 {
                return (candidate, addr, loc);
            }
        }
        panic!("could not find an uphill neighbor");
    }

    fn find_closer_peer(
        own_loc: Location,
        desired: Location,
    ) -> (PeerKeyLocation, SocketAddr, Location) {
        let own_dist = own_loc.distance(desired).as_f64();
        for port in 25500..27500u16 {
            let candidate = peer(port);
            let addr = candidate.socket_addr().unwrap();
            let loc = Location::from_address(&addr);
            if loc.distance(desired).as_f64() < own_dist {
                return (candidate, addr, loc);
            }
        }
        panic!("could not find a closer neighbor");
    }

    /// #6697: when the initial forward target has no socket address, the relay
    /// driver must treat the unsent forward like a downstream `Rejected`
    /// instead of silently exiting `Ok(())` and leaving upstream waiting for
    /// TTL. Covers all three retry outcomes with explicit non-vacuity checks
    /// confirming the addressless peer was selected first:
    /// 1. forwarding to another hop (installing a live downstream waiter so
    ///    its `Response` forwards upstream),
    /// 2. accepting locally at strict terminus (`ExpectPeerConnection` +
    ///    `Response`), and
    /// 3. sending `Rejected` upstream immediately when no other peer or local
    ///    accept is available.
    #[tokio::test(start_paused = true)]
    async fn drive_relay_connect_unsent_initial_forward_retries_accepts_or_rejects() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let upstream = peer(25164).socket_addr().unwrap();

        // Case 1: unsent initial forward -> retries uphill peer, installs live
        // downstream waiter, and forwards its Response upstream.
        {
            let (op_manager, _events, mut op_execution) =
                op_manager_with_channels("relay-unsent-init-retry-hop").await;
            let own_loc = op_manager
                .ring
                .connection_manager
                .own_location()
                .location()
                .expect("own location");
            let desired_location = Location::new((own_loc.as_f64() + 0.10).rem_euclid(1.0));

            // Joiner already in ring so relay refuses local accept and routes uphill.
            let joiner = peer(25291);
            let joiner_addr = joiner.socket_addr().unwrap();
            assert!(op_manager.ring.connection_manager.add_connection(
                Location::from_address(&joiner_addr),
                joiner_addr,
                joiner.pub_key().clone(),
                false,
            ));

            let (uphill, uphill_addr, uphill_loc) = find_uphill_peer(own_loc, desired_location);
            assert!(op_manager.ring.connection_manager.add_connection(
                uphill_loc,
                uphill_addr,
                uphill.pub_key().clone(),
                false,
            ));

            let addressless = PeerKeyLocation::with_unknown_addr(peer(25901).pub_key().clone());
            let selected = Arc::new(AtomicUsize::new(0));
            let tx = Transaction::new::<ConnectMsg>();
            let mut visited = crate::operations::VisitedPeers::new(&tx);
            visited.mark_visited(joiner_addr);
            let payload = super::ConnectRequest {
                desired_location,
                joiner,
                ttl: 6,
                visited,
                uphill_budget: 2,
                native_offer: None,
            };

            let om_task = op_manager.clone();
            let sel_task = selected.clone();
            let driver = tokio::spawn(async move {
                super::drive_relay_connect_with_env(&om_task, tx, payload, upstream, |om| {
                    AddresslessRelayEnv {
                        inner: super::RelayEnv::new(om),
                        addressless_next_hops: vec![addressless.clone()],
                        prefer_inner_first: false,
                        addressless_selected: sel_task.clone(),
                    }
                })
                .await
            });

            let (reply_tx, fwd_msg, fwd_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("unsent initial forward must retry uphill peer")
                    .expect("channel open");
            assert_eq!(
                selected.load(Ordering::SeqCst),
                1,
                "addressless peer must have been selected on initial forward"
            );
            assert_eq!(fwd_target, Some(uphill_addr));
            assert!(matches!(
                fwd_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { id, .. })) if id == tx
            ));
            assert!(
                !reply_tx.is_closed(),
                "retry forward after unsent initial forward must install a live downstream receiver"
            );

            // Downstream uphill peer responds -> relay forwards Response upstream.
            let acceptor = peer(25902);
            reply_tx
                .send(WaiterReply::Reply(NetMessage::V1(NetMessageV1::Connect(
                    ConnectMsg::Response {
                        id: tx,
                        payload: crate::operations::connect::ConnectResponse {
                            acceptor,
                            native_decision: None,
                        },
                    },
                ))))
                .await
                .unwrap();

            let (_, resp_msg, resp_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("Response from retry hop must forward upstream")
                    .expect("channel open");
            assert_eq!(resp_target, Some(upstream));
            assert!(matches!(
                resp_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Response { id, .. })) if id == tx
            ));
            drop(reply_tx);
            driver.await.unwrap().unwrap();
        }

        // Case 2: unsent initial forward -> no other peer, accepts locally.
        {
            let (op_manager, mut events, mut op_execution) =
                op_manager_with_channels("relay-unsent-init-accept").await;
            let own_loc = op_manager
                .ring
                .connection_manager
                .own_location()
                .location()
                .expect("own location");
            let desired_location = Location::new((own_loc.as_f64() + 0.10).rem_euclid(1.0));

            let addressless = PeerKeyLocation::with_unknown_addr(peer(25903).pub_key().clone());
            let selected = Arc::new(AtomicUsize::new(0));
            let joiner = peer(25292);
            let joiner_addr = joiner.socket_addr().unwrap();
            let tx = Transaction::new::<ConnectMsg>();
            let payload = super::ConnectRequest {
                desired_location,
                joiner,
                ttl: 6,
                visited: crate::operations::VisitedPeers::new(&tx),
                uphill_budget: 0,
                native_offer: None,
            };

            let om_task = op_manager.clone();
            let sel_task = selected.clone();
            let driver = tokio::spawn(async move {
                super::drive_relay_connect_with_env(&om_task, tx, payload, upstream, |om| {
                    AddresslessRelayEnv {
                        inner: super::RelayEnv::new(om),
                        addressless_next_hops: vec![addressless.clone()],
                        prefer_inner_first: false,
                        addressless_selected: sel_task.clone(),
                    }
                })
                .await
            });

            let (_, resp_msg, resp_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("unsent initial forward must fall back to local accept")
                    .expect("channel open");
            assert_eq!(
                selected.load(Ordering::SeqCst),
                1,
                "addressless peer must have been selected on initial forward"
            );
            assert_eq!(resp_target, Some(upstream));
            assert!(matches!(
                resp_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Response { id, .. })) if id == tx
            ));
            let mut saw_expect = false;
            while let Ok(ev) = events.try_recv() {
                if matches!(
                    ev,
                    Either::Right(NodeEvent::ExpectPeerConnection { addr, .. }) if addr == joiner_addr
                ) {
                    saw_expect = true;
                }
            }
            assert!(
                saw_expect,
                "local accept after unsent initial forward must dispatch ExpectPeerConnection"
            );
            driver.await.unwrap().unwrap();
            if let Ok((_, extra, target)) = op_execution.try_recv() {
                panic!("unexpected extra outbound message to {target:?}: {extra:?}");
            }
        }

        // Case 3: unsent initial forward -> cannot accept locally, no other peer -> Rejected upstream.
        {
            let (op_manager, _events, mut op_execution) =
                op_manager_with_channels("relay-unsent-init-reject").await;
            let own_loc = op_manager
                .ring
                .connection_manager
                .own_location()
                .location()
                .expect("own location");
            let desired_location = Location::new((own_loc.as_f64() + 0.10).rem_euclid(1.0));

            let joiner = peer(25293);
            let joiner_addr = joiner.socket_addr().unwrap();
            assert!(op_manager.ring.connection_manager.add_connection(
                Location::from_address(&joiner_addr),
                joiner_addr,
                joiner.pub_key().clone(),
                false,
            ));

            let addressless = PeerKeyLocation::with_unknown_addr(peer(25904).pub_key().clone());
            let selected = Arc::new(AtomicUsize::new(0));
            let tx = Transaction::new::<ConnectMsg>();
            let mut visited = crate::operations::VisitedPeers::new(&tx);
            visited.mark_visited(joiner_addr);
            let payload = super::ConnectRequest {
                desired_location,
                joiner,
                ttl: 6,
                visited,
                uphill_budget: 0,
                native_offer: None,
            };

            let om_task = op_manager.clone();
            let sel_task = selected.clone();
            let driver = tokio::spawn(async move {
                super::drive_relay_connect_with_env(&om_task, tx, payload, upstream, |om| {
                    AddresslessRelayEnv {
                        inner: super::RelayEnv::new(om),
                        addressless_next_hops: vec![addressless.clone()],
                        prefer_inner_first: false,
                        addressless_selected: sel_task.clone(),
                    }
                })
                .await
            });

            let (_, rej_msg, rej_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect(
                        "unsent initial forward with no alternatives must send Rejected upstream",
                    )
                    .expect("channel open");
            assert_eq!(
                selected.load(Ordering::SeqCst),
                1,
                "addressless peer must have been selected on initial forward"
            );
            assert_eq!(rej_target, Some(upstream));
            assert!(matches!(
                rej_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Rejected { id, .. })) if id == tx
            ));
            driver.await.unwrap().unwrap();
        }
    }

    /// #6697: in both retry arms (`Rejected` and `ConnectFailed`), when the
    /// chosen retry peer has no socket address, the relay must treat that
    /// unsent forward on the active retry path (retry another hop, or send
    /// `Rejected` / propagate `ConnectFailed` upstream) instead of silently
    /// skipping it and parking until TTL.
    #[tokio::test(start_paused = true)]
    async fn drive_relay_connect_unsent_retry_forward_after_rejected_and_connect_failed() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let upstream = peer(25165).socket_addr().unwrap();

        for (label, is_connect_failed, with_uphill_fallback) in [
            ("retry-unsent-rejected-to-uphill", false, true),
            ("retry-unsent-rejected-to-upstream-reject", false, false),
            ("retry-unsent-connect-failed-to-uphill", true, true),
            (
                "retry-unsent-connect-failed-propagates-upstream",
                true,
                false,
            ),
        ] {
            let (op_manager, _events, mut op_execution) = op_manager_with_channels(label).await;
            let own_loc = op_manager
                .ring
                .connection_manager
                .own_location()
                .location()
                .expect("own location");
            let desired_location = Location::new((own_loc.as_f64() + 0.10).rem_euclid(1.0));

            let joiner = peer(25294);
            let joiner_addr = joiner.socket_addr().unwrap();
            assert!(op_manager.ring.connection_manager.add_connection(
                Location::from_address(&joiner_addr),
                joiner_addr,
                joiner.pub_key().clone(),
                false,
            ));

            let (first_peer, first_addr, first_loc) = find_closer_peer(own_loc, desired_location);
            assert!(op_manager.ring.connection_manager.add_connection(
                first_loc,
                first_addr,
                first_peer.pub_key().clone(),
                false,
            ));

            let mut uphill_addr = None;
            if with_uphill_fallback {
                let (uphill, addr, loc) = find_uphill_peer(own_loc, desired_location);
                assert!(op_manager.ring.connection_manager.add_connection(
                    loc,
                    addr,
                    uphill.pub_key().clone(),
                    false,
                ));
                uphill_addr = Some(addr);
            }

            let addressless = PeerKeyLocation::with_unknown_addr(peer(25905).pub_key().clone());
            let selected = Arc::new(AtomicUsize::new(0));
            let tx = Transaction::new::<ConnectMsg>();
            let mut visited = crate::operations::VisitedPeers::new(&tx);
            visited.mark_visited(joiner_addr);
            let payload = super::ConnectRequest {
                desired_location,
                joiner,
                ttl: 6,
                visited,
                uphill_budget: if with_uphill_fallback { 2 } else { 0 },
                native_offer: None,
            };

            let om_task = op_manager.clone();
            let sel_task = selected.clone();
            let driver = tokio::spawn(async move {
                super::drive_relay_connect_with_env(&om_task, tx, payload, upstream, |om| {
                    AddresslessRelayEnv {
                        inner: super::RelayEnv::new(om),
                        addressless_next_hops: vec![addressless.clone()],
                        prefer_inner_first: true,
                        addressless_selected: sel_task.clone(),
                    }
                })
                .await
            });

            let (reply_tx, first_msg, first_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("initial forward to real closer peer")
                    .expect("channel open");
            assert_eq!(first_target, Some(first_addr));
            assert!(matches!(
                first_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { .. }))
            ));
            assert_eq!(
                selected.load(Ordering::SeqCst),
                0,
                "{label}: addressless peer must not be picked on initial forward"
            );

            // Trigger the retry arm: inner closer peer is now visited, so retry picks `addressless`.
            let trigger = if is_connect_failed {
                ConnectMsg::ConnectFailed {
                    id: tx,
                    failed_acceptor_addr: first_addr,
                }
            } else {
                ConnectMsg::Rejected {
                    id: tx,
                    desired_location,
                }
            };
            reply_tx
                .send(WaiterReply::Reply(NetMessage::V1(NetMessageV1::Connect(
                    trigger,
                ))))
                .await
                .unwrap();

            let (_, next_msg, next_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .unwrap_or_else(|_| {
                        panic!("{label}: unsent retry forward left upstream waiting")
                    })
                    .expect("channel open");
            assert_eq!(
                selected.load(Ordering::SeqCst),
                1,
                "{label}: addressless peer must have been selected on retry"
            );
            if let Some(expected_uphill) = uphill_addr {
                assert_eq!(
                    next_target,
                    Some(expected_uphill),
                    "{label}: must retry uphill peer after unsent addressless retry"
                );
                assert!(matches!(
                    next_msg,
                    NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { id, .. })) if id == tx
                ));
            } else if is_connect_failed {
                assert_eq!(
                    next_target,
                    Some(upstream),
                    "{label}: must propagate ConnectFailed upstream when no retry peers remain"
                );
                assert!(matches!(
                    next_msg,
                    NetMessage::V1(NetMessageV1::Connect(ConnectMsg::ConnectFailed {
                        id,
                        failed_acceptor_addr,
                    })) if id == tx && failed_acceptor_addr == first_addr
                ));
            } else {
                assert_eq!(
                    next_target,
                    Some(upstream),
                    "{label}: must send Rejected upstream when no retry peers remain"
                );
                assert!(matches!(
                    next_msg,
                    NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Rejected { id, .. })) if id == tx
                ));
            }
            drop(reply_tx);
            driver.await.unwrap().unwrap();
        }
    }

    /// #6697: multiple unsent forwards remain bounded by
    /// `MAX_RELAY_REJECT_RETRIES` (1 initial + 2 retries = 3 attempts, never
    /// picking the 4th addressless candidate) and send `Rejected` upstream
    /// promptly; and a closed local `op_execution` channel returns
    /// `Err(NotificationError)` without swallowing the error or dispatching an
    /// orphaned `ExpectPeerConnection`.
    #[tokio::test(start_paused = true)]
    async fn drive_relay_connect_unsent_forwards_respect_retry_cap_and_closed_channel() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let upstream = peer(25166).socket_addr().unwrap();

        // Subtest A: 4 addressless peers hit MAX_RELAY_REJECT_RETRIES and send Rejected upstream.
        {
            let (op_manager, _events, mut op_execution) =
                op_manager_with_channels("relay-unsent-retry-cap").await;
            let own_loc = op_manager
                .ring
                .connection_manager
                .own_location()
                .location()
                .expect("own location");
            let desired_location = Location::new((own_loc.as_f64() + 0.10).rem_euclid(1.0));

            let joiner = peer(25295);
            let joiner_addr = joiner.socket_addr().unwrap();
            assert!(op_manager.ring.connection_manager.add_connection(
                Location::from_address(&joiner_addr),
                joiner_addr,
                joiner.pub_key().clone(),
                false,
            ));

            let addressless_peers: Vec<PeerKeyLocation> = (25910..25914u16)
                .map(|port| PeerKeyLocation::with_unknown_addr(peer(port).pub_key().clone()))
                .collect();
            let selected = Arc::new(AtomicUsize::new(0));

            let tx = Transaction::new::<ConnectMsg>();
            let mut visited = crate::operations::VisitedPeers::new(&tx);
            visited.mark_visited(joiner_addr);
            let payload = super::ConnectRequest {
                desired_location,
                joiner,
                ttl: 6,
                visited,
                uphill_budget: 4,
                native_offer: None,
            };

            let om_task = op_manager.clone();
            let sel_task = selected.clone();
            let driver = tokio::spawn(async move {
                super::drive_relay_connect_with_env(&om_task, tx, payload, upstream, |om| {
                    AddresslessRelayEnv {
                        inner: super::RelayEnv::new(om),
                        addressless_next_hops: addressless_peers.clone(),
                        prefer_inner_first: false,
                        addressless_selected: sel_task.clone(),
                    }
                })
                .await
            });

            let (_, rej_msg, rej_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("unsent forwards must hit retry cap and send Rejected upstream")
                    .expect("channel open");
            assert_eq!(rej_target, Some(upstream));
            assert!(matches!(
                rej_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Rejected { id, .. })) if id == tx
            ));
            assert_eq!(
                selected.load(Ordering::SeqCst),
                super::super::MAX_RELAY_REJECT_RETRIES + 1,
                "must stop after 1 initial + MAX_RELAY_REJECT_RETRIES attempts"
            );
            driver.await.unwrap().unwrap();
        }

        // Subtest B: closed op_execution channel returns Err(NotificationError)
        // directly without swallowing the error or dispatching ExpectPeerConnection.
        {
            let (op_manager, mut events, op_execution) =
                op_manager_with_channels("relay-closed-op-exec").await;
            let own_loc = op_manager
                .ring
                .connection_manager
                .own_location()
                .location()
                .expect("own location");
            let desired_location = Location::new((own_loc.as_f64() + 0.10).rem_euclid(1.0));
            let (closer, closer_addr, closer_loc) = find_closer_peer(own_loc, desired_location);
            assert!(op_manager.ring.connection_manager.add_connection(
                closer_loc,
                closer_addr,
                closer.pub_key().clone(),
                false,
            ));

            // Drop op_execution receiver so send_to_and_collect_replies fails with NotificationError.
            drop(op_execution);

            let joiner = peer(25296);
            let tx = Transaction::new::<ConnectMsg>();
            let payload = super::ConnectRequest {
                desired_location,
                joiner,
                ttl: 6,
                visited: crate::operations::VisitedPeers::new(&tx),
                uphill_budget: 0,
                native_offer: None,
            };
            let result = super::drive_relay_connect(&op_manager, tx, payload, upstream).await;
            assert!(
                matches!(result, Err(crate::operations::OpError::NotificationError)),
                "closed op_execution channel must return Err(NotificationError), got {result:?}"
            );
            while let Ok(ev) = events.try_recv() {
                if matches!(ev, Either::Right(NodeEvent::ExpectPeerConnection { .. })) {
                    panic!(
                        "must not dispatch ExpectPeerConnection after op_execution channel closed"
                    );
                }
            }
        }
    }

    /// #6697 + #6698: when the initial decision produces BOTH a near-terminus
    /// local accept AND an addressless forward, the local accept (`Response` +
    /// `ExpectPeerConnection`) is preserved upstream AND the unsent forward
    /// still retries the next closer peer (installing a live receiver).
    #[tokio::test(start_paused = true)]
    async fn drive_relay_connect_unsent_initial_forward_preserves_near_terminus_accept() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let _rng_guard = crate::config::GlobalRng::seed_guard(0x6697_0001);
        let upstream = peer(25167).socket_addr().unwrap();

        let mut hit_both = false;
        for trial in 0..64u16 {
            let (op_manager, mut events, mut op_execution) =
                op_manager_with_channels(&format!("relay-unsent-init-near-terminus-{trial}")).await;
            let own_loc = op_manager
                .ring
                .connection_manager
                .own_location()
                .location()
                .expect("own location");
            // Within NEAR_TERMINUS_DISTANCE (0.05) while leaving room for a closer peer.
            let desired_location = Location::new((own_loc.as_f64() + 0.02).rem_euclid(1.0));
            let (closer, closer_addr, closer_loc) = find_closer_peer(own_loc, desired_location);
            assert!(op_manager.ring.connection_manager.add_connection(
                closer_loc,
                closer_addr,
                closer.pub_key().clone(),
                false,
            ));

            let addressless =
                PeerKeyLocation::with_unknown_addr(peer(25920 + trial).pub_key().clone());
            let selected = Arc::new(AtomicUsize::new(0));
            let joiner = peer(25300 + trial);
            let joiner_addr = joiner.socket_addr().unwrap();
            let tx = Transaction::new::<ConnectMsg>();
            let payload = super::ConnectRequest {
                desired_location,
                joiner,
                ttl: 6,
                visited: crate::operations::VisitedPeers::new(&tx),
                uphill_budget: 0,
                native_offer: None,
            };

            let om_task = op_manager.clone();
            let sel_task = selected.clone();
            let driver = tokio::spawn(async move {
                super::drive_relay_connect_with_env(&om_task, tx, payload, upstream, |om| {
                    AddresslessRelayEnv {
                        inner: super::RelayEnv::new(om),
                        addressless_next_hops: vec![addressless.clone()],
                        prefer_inner_first: false,
                        addressless_selected: sel_task.clone(),
                    }
                })
                .await
            });

            let (first_reply_tx, first_msg, first_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("must emit Response or retry Request")
                    .expect("channel open");
            assert_eq!(selected.load(Ordering::SeqCst), 1);

            if first_target == Some(upstream)
                && matches!(
                    first_msg,
                    NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Response { id, .. })) if id == tx
                )
            {
                // Near-terminus accept fired alongside the unsent addressless forward.
                let mut saw_expect = false;
                while let Ok(ev) = events.try_recv() {
                    if matches!(
                        ev,
                        Either::Right(NodeEvent::ExpectPeerConnection { addr, .. }) if addr == joiner_addr
                    ) {
                        saw_expect = true;
                    }
                }
                assert!(
                    saw_expect,
                    "near-terminus accept must dispatch ExpectPeerConnection"
                );
                let (retry_reply_tx, second_msg, second_target) =
                    tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                        .await
                        .expect("unsent forward must still retry the closer neighbor")
                        .expect("channel open");
                assert_eq!(second_target, Some(closer_addr));
                assert!(matches!(
                    second_msg,
                    NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { id, .. })) if id == tx
                ));
                assert!(
                    !retry_reply_tx.is_closed(),
                    "retry forward must install a live downstream receiver"
                );
                drop(retry_reply_tx);
                driver.await.unwrap().unwrap();
                hit_both = true;
                break;
            } else {
                // Near-terminus accept did not roll on this trial; retry forwarded to closer_addr.
                assert_eq!(first_target, Some(closer_addr));
                drop(first_reply_tx);
                driver.await.unwrap().unwrap();
            }
        }
        assert!(
            hit_both,
            "expected near-terminus accept + unsent forward within 64 trials"
        );
    }

    /// #6697 production path: when the event loop cannot send to the forwarded
    /// peer (no open transport) or the peer drops before answering, it delivers
    /// `WaiterReply::PeerDisconnected` and removes the old waiter. The relay
    /// driver must treat that like a downstream `Rejected` (retry another hop
    /// with a fresh live waiter, accept locally, or reject upstream) when no
    /// `Response` has been forwarded yet, and still exit cleanly without a
    /// spurious `Rejected` once a `Response` was already forwarded or when an
    /// unrelated peer disconnects.
    #[tokio::test(start_paused = true)]
    async fn drive_relay_connect_downstream_peer_disconnected_before_response_retries_accepts_or_rejects()
     {
        let upstream = peer(25168).socket_addr().unwrap();

        // 1. Downstream disconnect before Response -> retries uphill peer with fresh live waiter.
        {
            let (op_manager, _events, mut op_execution) =
                op_manager_with_channels("relay-peer-disc-retry").await;
            let own_loc = op_manager
                .ring
                .connection_manager
                .own_location()
                .location()
                .expect("own location");
            let desired_location = Location::new((own_loc.as_f64() + 0.10).rem_euclid(1.0));

            let joiner = peer(25297);
            let joiner_addr = joiner.socket_addr().unwrap();
            assert!(op_manager.ring.connection_manager.add_connection(
                Location::from_address(&joiner_addr),
                joiner_addr,
                joiner.pub_key().clone(),
                false,
            ));

            let (closer, closer_addr, closer_loc) = find_closer_peer(own_loc, desired_location);
            assert!(op_manager.ring.connection_manager.add_connection(
                closer_loc,
                closer_addr,
                closer.pub_key().clone(),
                false,
            ));
            let (uphill, uphill_addr, uphill_loc) = find_uphill_peer(own_loc, desired_location);
            assert!(op_manager.ring.connection_manager.add_connection(
                uphill_loc,
                uphill_addr,
                uphill.pub_key().clone(),
                false,
            ));

            let tx = Transaction::new::<ConnectMsg>();
            let mut visited = crate::operations::VisitedPeers::new(&tx);
            visited.mark_visited(joiner_addr);
            let payload = super::ConnectRequest {
                desired_location,
                joiner,
                ttl: 6,
                visited,
                uphill_budget: 2,
                native_offer: None,
            };
            super::start_relay_connect(op_manager.clone(), tx, payload, upstream)
                .await
                .unwrap();

            let (reply_tx1, first_msg, first_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("initial forward")
                    .expect("channel open");
            assert_eq!(first_target, Some(closer_addr));
            assert!(matches!(
                first_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { .. }))
            ));

            // Event loop reports PeerDisconnected and drops the old waiter sender.
            reply_tx1
                .send(WaiterReply::PeerDisconnected { peer: closer_addr })
                .await
                .unwrap();
            drop(reply_tx1);

            let (reply_tx2, retry_msg, retry_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("PeerDisconnected must retry uphill peer")
                    .expect("channel open");
            assert_eq!(retry_target, Some(uphill_addr));
            assert!(matches!(
                retry_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { id, .. })) if id == tx
            ));
            assert!(
                !reply_tx2.is_closed(),
                "retry after PeerDisconnected must install a fresh live receiver"
            );

            // Uphill peer answers -> Response forwards upstream.
            reply_tx2
                .send(WaiterReply::Reply(NetMessage::V1(NetMessageV1::Connect(
                    ConnectMsg::Response {
                        id: tx,
                        payload: crate::operations::connect::ConnectResponse {
                            acceptor: peer(25990),
                            native_decision: None,
                        },
                    },
                ))))
                .await
                .unwrap();
            let (_, resp_msg, resp_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("Response from retry hop must forward upstream")
                    .expect("channel open");
            assert_eq!(resp_target, Some(upstream));
            assert!(matches!(
                resp_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Response { id, .. })) if id == tx
            ));

            // Now a disconnect AFTER Response was forwarded must exit without sending Rejected.
            reply_tx2
                .send(WaiterReply::PeerDisconnected { peer: uphill_addr })
                .await
                .unwrap();
            drop(reply_tx2);
            for _ in 0..50 {
                if !op_manager.active_relay_connect_txs.contains_key(&tx) {
                    break;
                }
                tokio::task::yield_now().await;
            }
            assert!(
                !op_manager.active_relay_connect_txs.contains_key(&tx),
                "driver must exit cleanly after post-Response PeerDisconnected"
            );
            if let Ok((_, extra, target)) = op_execution.try_recv() {
                panic!(
                    "unexpected message after post-Response PeerDisconnected to {target:?}: {extra:?}"
                );
            }
        }

        // 2. Downstream disconnect with no other peers and joiner already connected -> Rejected upstream.
        {
            let (op_manager, _events, mut op_execution) =
                op_manager_with_channels("relay-peer-disc-reject").await;
            let own_loc = op_manager
                .ring
                .connection_manager
                .own_location()
                .location()
                .expect("own location");
            let desired_location = Location::new((own_loc.as_f64() + 0.10).rem_euclid(1.0));

            let joiner = peer(25298);
            let joiner_addr = joiner.socket_addr().unwrap();
            assert!(op_manager.ring.connection_manager.add_connection(
                Location::from_address(&joiner_addr),
                joiner_addr,
                joiner.pub_key().clone(),
                false,
            ));

            let (closer, closer_addr, closer_loc) = find_closer_peer(own_loc, desired_location);
            assert!(op_manager.ring.connection_manager.add_connection(
                closer_loc,
                closer_addr,
                closer.pub_key().clone(),
                false,
            ));

            let tx = Transaction::new::<ConnectMsg>();
            let mut visited = crate::operations::VisitedPeers::new(&tx);
            visited.mark_visited(joiner_addr);
            let payload = super::ConnectRequest {
                desired_location,
                joiner,
                ttl: 6,
                visited,
                uphill_budget: 0,
                native_offer: None,
            };
            super::start_relay_connect(op_manager.clone(), tx, payload, upstream)
                .await
                .unwrap();

            let (reply_tx, _, first_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("initial forward")
                    .expect("channel open");
            assert_eq!(first_target, Some(closer_addr));

            reply_tx
                .send(WaiterReply::PeerDisconnected { peer: closer_addr })
                .await
                .unwrap();
            drop(reply_tx);

            let (_, rej_msg, rej_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("PeerDisconnected with no alternatives must send Rejected upstream")
                    .expect("channel open");
            assert_eq!(rej_target, Some(upstream));
            assert!(matches!(
                rej_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Rejected { id, .. })) if id == tx
            ));
            for _ in 0..50 {
                if !op_manager.active_relay_connect_txs.contains_key(&tx) {
                    break;
                }
                tokio::task::yield_now().await;
            }
            assert!(
                !op_manager.active_relay_connect_txs.contains_key(&tx),
                "driver must exit cleanly after PeerDisconnected->Rejected"
            );
            if let Ok((_, extra, target)) = op_execution.try_recv() {
                panic!(
                    "unexpected message after PeerDisconnected->Rejected to {target:?}: {extra:?}"
                );
            }
        }

        // 3. Downstream disconnect when relay can accept locally -> local accept (ExpectPeerConnection + Response).
        {
            let (op_manager, mut events, mut op_execution) =
                op_manager_with_channels("relay-peer-disc-accept").await;
            let own_loc = op_manager
                .ring
                .connection_manager
                .own_location()
                .location()
                .expect("own location");
            let desired_location = Location::new((own_loc.as_f64() + 0.10).rem_euclid(1.0));
            let (closer, closer_addr, closer_loc) = find_closer_peer(own_loc, desired_location);
            assert!(op_manager.ring.connection_manager.add_connection(
                closer_loc,
                closer_addr,
                closer.pub_key().clone(),
                false,
            ));

            let joiner = peer(25299);
            let joiner_addr = joiner.socket_addr().unwrap();
            let tx = Transaction::new::<ConnectMsg>();
            let payload = super::ConnectRequest {
                desired_location,
                joiner,
                ttl: 6,
                visited: crate::operations::VisitedPeers::new(&tx),
                uphill_budget: 0,
                native_offer: None,
            };
            super::start_relay_connect(op_manager.clone(), tx, payload, upstream)
                .await
                .unwrap();

            let (reply_tx, _, first_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("initial forward")
                    .expect("channel open");
            assert_eq!(first_target, Some(closer_addr));
            while events.try_recv().is_ok() {}

            reply_tx
                .send(WaiterReply::PeerDisconnected { peer: closer_addr })
                .await
                .unwrap();
            drop(reply_tx);

            let (_, resp_msg, resp_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("PeerDisconnected must fall back to local accept")
                    .expect("channel open");
            assert_eq!(resp_target, Some(upstream));
            assert!(matches!(
                resp_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Response { id, .. })) if id == tx
            ));
            let mut saw_expect = false;
            while let Ok(ev) = events.try_recv() {
                if matches!(
                    ev,
                    Either::Right(NodeEvent::ExpectPeerConnection { addr, .. }) if addr == joiner_addr
                ) {
                    saw_expect = true;
                }
            }
            assert!(
                saw_expect,
                "local accept after PeerDisconnected must dispatch ExpectPeerConnection"
            );
            for _ in 0..50 {
                if !op_manager.active_relay_connect_txs.contains_key(&tx) {
                    break;
                }
                tokio::task::yield_now().await;
            }
            assert!(
                !op_manager.active_relay_connect_txs.contains_key(&tx),
                "driver must exit cleanly after PeerDisconnected->local accept"
            );
            if let Ok((_, extra, target)) = op_execution.try_recv() {
                panic!(
                    "unexpected message after PeerDisconnected->local accept to {target:?}: {extra:?}"
                );
            }
        }

        // 4. Mismatched peer in PeerDisconnected exits cleanly without blaming current hop or sending Rejected.
        {
            let (op_manager, _events, mut op_execution) =
                op_manager_with_channels("relay-peer-disc-mismatch").await;
            let own_loc = op_manager
                .ring
                .connection_manager
                .own_location()
                .location()
                .expect("own location");
            let desired_location = Location::new((own_loc.as_f64() + 0.10).rem_euclid(1.0));
            let (closer, closer_addr, closer_loc) = find_closer_peer(own_loc, desired_location);
            assert!(op_manager.ring.connection_manager.add_connection(
                closer_loc,
                closer_addr,
                closer.pub_key().clone(),
                false,
            ));

            let tx = Transaction::new::<ConnectMsg>();
            let payload = super::ConnectRequest {
                desired_location,
                joiner: peer(25289),
                ttl: 6,
                visited: crate::operations::VisitedPeers::new(&tx),
                uphill_budget: 0,
                native_offer: None,
            };
            super::start_relay_connect(op_manager.clone(), tx, payload, upstream)
                .await
                .unwrap();

            let (reply_tx, _, first_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("initial forward")
                    .expect("channel open");
            assert_eq!(first_target, Some(closer_addr));

            let unrelated = peer(25999).socket_addr().unwrap();
            reply_tx
                .send(WaiterReply::PeerDisconnected { peer: unrelated })
                .await
                .unwrap();
            drop(reply_tx);

            for _ in 0..50 {
                if !op_manager.active_relay_connect_txs.contains_key(&tx) {
                    break;
                }
                tokio::task::yield_now().await;
            }
            assert!(
                !op_manager.active_relay_connect_txs.contains_key(&tx),
                "driver must exit cleanly on mismatched PeerDisconnected"
            );
            if let Ok((_, extra, target)) = op_execution.try_recv() {
                panic!(
                    "mismatched PeerDisconnected must not emit outbound message to {target:?}: {extra:?}"
                );
            }
        }
    }

    /// #6697 review fix: when Hop 1 sends `Rejected` and disconnects before
    /// the relay pops `Rejected` (`orphan_transaction` drops the waiter sender
    /// behind the reply so `downstream_receiver.is_closed() == true`), the
    /// retry arm must clear `downstream_receiver` and install a fresh live
    /// waiter for Hop 2 instead of sending fire-and-forget and exiting on the
    /// stale trailing `PeerDisconnected`.
    #[tokio::test(start_paused = true)]
    async fn drive_relay_connect_closed_receiver_behind_rejected_reinstalls_waiter() {
        let upstream = peer(25169).socket_addr().unwrap();
        let (op_manager, _events, mut op_execution) =
            op_manager_with_channels("relay-closed-rx-behind-rejected").await;
        let own_loc = op_manager
            .ring
            .connection_manager
            .own_location()
            .location()
            .expect("own location");
        let desired_location = Location::new((own_loc.as_f64() + 0.10).rem_euclid(1.0));

        let joiner = peer(25288);
        let joiner_addr = joiner.socket_addr().unwrap();
        assert!(op_manager.ring.connection_manager.add_connection(
            Location::from_address(&joiner_addr),
            joiner_addr,
            joiner.pub_key().clone(),
            false,
        ));
        let (closer, closer_addr, closer_loc) = find_closer_peer(own_loc, desired_location);
        assert!(op_manager.ring.connection_manager.add_connection(
            closer_loc,
            closer_addr,
            closer.pub_key().clone(),
            false,
        ));
        let (uphill, uphill_addr, uphill_loc) = find_uphill_peer(own_loc, desired_location);
        assert!(op_manager.ring.connection_manager.add_connection(
            uphill_loc,
            uphill_addr,
            uphill.pub_key().clone(),
            false,
        ));

        let tx = Transaction::new::<ConnectMsg>();
        let mut visited = crate::operations::VisitedPeers::new(&tx);
        visited.mark_visited(joiner_addr);
        let payload = super::ConnectRequest {
            desired_location,
            joiner,
            ttl: 6,
            visited,
            uphill_budget: 2,
            native_offer: None,
        };
        super::start_relay_connect(op_manager.clone(), tx, payload, upstream)
            .await
            .unwrap();

        let (reply_tx1, _, first_target) =
            tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                .await
                .expect("initial forward")
                .expect("channel open");
        assert_eq!(first_target, Some(closer_addr));

        // Enqueue Rejected followed immediately by PeerDisconnected and close
        // sender (simulating orphan_transaction racing ahead of relay pop).
        reply_tx1
            .try_send(WaiterReply::Reply(NetMessage::V1(NetMessageV1::Connect(
                ConnectMsg::Rejected {
                    id: tx,
                    desired_location,
                },
            ))))
            .unwrap();
        reply_tx1
            .try_send(WaiterReply::PeerDisconnected { peer: closer_addr })
            .expect("reply channel capacity >= 2");
        drop(reply_tx1);

        // Retry to uphill_addr MUST install a fresh live waiter (`!reply_tx2.is_closed()`).
        let (reply_tx2, retry_msg, retry_target) =
            tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                .await
                .expect("retry after Rejected+close")
                .expect("channel open");
        assert_eq!(retry_target, Some(uphill_addr));
        assert!(matches!(
            retry_msg,
            NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { id, .. })) if id == tx
        ));
        assert!(
            !reply_tx2.is_closed(),
            "retry with closed old receiver must install a fresh live waiter"
        );

        // Hop 2's Response arrives on the new waiter and forwards upstream.
        reply_tx2
            .send(WaiterReply::Reply(NetMessage::V1(NetMessageV1::Connect(
                ConnectMsg::Response {
                    id: tx,
                    payload: crate::operations::connect::ConnectResponse {
                        acceptor: peer(25991),
                        native_decision: None,
                    },
                },
            ))))
            .await
            .unwrap();
        let (_, resp_msg, resp_target) =
            tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                .await
                .expect("Hop 2 Response must forward upstream")
                .expect("channel open");
        assert_eq!(resp_target, Some(upstream));
        assert!(matches!(
            resp_msg,
            NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Response { id, .. })) if id == tx
        ));
        drop(reply_tx2);
    }

    /// #6697 review fix:
    /// 1. `ttl == 1` with a disconnected/unsent closer peer and a live closer
    ///    peer restores `ttl` before retry so the live peer receives `Request`
    ///    (with `ttl == 0`) instead of failing with `TtlExhausted`.
    /// 2. `ConnectFailed` retry whose downstream hop disconnects stays on the
    ///    separate `connect_failed_retries` budget (even when `reject_retries`
    ///    already reached `MAX_RELAY_REJECT_RETRIES`), retries another hop, and
    ///    on exhaustion propagates `ConnectMsg::ConnectFailed { failed_acceptor_addr }`
    ///    upstream without emitting `Rejected`.
    #[tokio::test(start_paused = true)]
    async fn drive_relay_connect_unsent_and_disconnected_preserve_ttl_and_connect_failed_budget() {
        let upstream = peer(25170).socket_addr().unwrap();

        // Subtest 1: ttl == 1 with 2 closer peers; first disconnects -> restores ttl and forwards to second.
        {
            let (op_manager, _events, mut op_execution) =
                op_manager_with_channels("relay-ttl1-peer-disc-restore").await;
            let own_loc = op_manager
                .ring
                .connection_manager
                .own_location()
                .location()
                .expect("own location");
            let desired_location = Location::new((own_loc.as_f64() + 0.15).rem_euclid(1.0));
            let own_dist = own_loc.distance(desired_location).as_f64();

            let joiner = peer(25287);
            let joiner_addr = joiner.socket_addr().unwrap();
            assert!(op_manager.ring.connection_manager.add_connection(
                Location::from_address(&joiner_addr),
                joiner_addr,
                joiner.pub_key().clone(),
                false,
            ));

            let mut closer_addrs = Vec::new();
            for port in 25500..27500u16 {
                let candidate = peer(port);
                let addr = candidate.socket_addr().unwrap();
                let loc = Location::from_address(&addr);
                if loc.distance(desired_location).as_f64() < own_dist {
                    assert!(op_manager.ring.connection_manager.add_connection(
                        loc,
                        addr,
                        candidate.pub_key().clone(),
                        false,
                    ));
                    closer_addrs.push(addr);
                    if closer_addrs.len() == 2 {
                        break;
                    }
                }
            }
            assert_eq!(closer_addrs.len(), 2, "need two distinct closer peers");

            let tx = Transaction::new::<ConnectMsg>();
            let mut visited = crate::operations::VisitedPeers::new(&tx);
            visited.mark_visited(joiner_addr);
            let payload = super::ConnectRequest {
                desired_location,
                joiner,
                ttl: 1,
                visited,
                uphill_budget: 0,
                native_offer: None,
            };
            super::start_relay_connect(op_manager.clone(), tx, payload, upstream)
                .await
                .unwrap();

            let (reply_tx1, first_msg, first_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("initial forward at ttl=1")
                    .expect("channel open");
            let first_addr = first_target.expect("first target");
            assert!(closer_addrs.contains(&first_addr));
            assert!(matches!(
                first_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { ref payload, .. })) if payload.ttl == 0
            ));

            // First closer peer disconnects before answering.
            reply_tx1
                .send(WaiterReply::PeerDisconnected { peer: first_addr })
                .await
                .unwrap();
            drop(reply_tx1);

            let (reply_tx2, second_msg, second_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("ttl must be restored so second closer peer is tried")
                    .expect("channel open");
            let second_addr = second_target.expect("second target");
            assert_ne!(second_addr, first_addr);
            assert!(closer_addrs.contains(&second_addr));
            assert!(matches!(
                second_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { ref payload, .. })) if payload.ttl == 0
            ));
            drop(reply_tx2);
        }

        // Subtest 2: exhaust MAX_RELAY_REJECT_RETRIES (2) first, then Hop 3
        // returns Response, then ConnectFailed arrives and its retry hop
        // disconnects -> must stay on connect_failed_retries (NOT trip
        // MAX_RELAY_REJECT_RETRIES), try Hop 5, and when Hop 5 also disconnects
        // propagate ConnectMsg::ConnectFailed upstream with failed_acceptor_addr.
        {
            let (op_manager, _events, mut op_execution) =
                op_manager_with_channels("relay-cf-peer-disc-separate-budget").await;
            let own_loc = op_manager
                .ring
                .connection_manager
                .own_location()
                .location()
                .expect("own location");
            let desired_location = Location::new((own_loc.as_f64() + 0.20).rem_euclid(1.0));
            let own_dist = own_loc.distance(desired_location).as_f64();

            let joiner = peer(25286);
            let joiner_addr = joiner.socket_addr().unwrap();
            assert!(op_manager.ring.connection_manager.add_connection(
                Location::from_address(&joiner_addr),
                joiner_addr,
                joiner.pub_key().clone(),
                false,
            ));

            let mut closer_addrs = Vec::new();
            for port in 25500..28500u16 {
                let candidate = peer(port);
                let addr = candidate.socket_addr().unwrap();
                let loc = Location::from_address(&addr);
                if loc.distance(desired_location).as_f64() < own_dist {
                    assert!(op_manager.ring.connection_manager.add_connection(
                        loc,
                        addr,
                        candidate.pub_key().clone(),
                        false,
                    ));
                    closer_addrs.push(addr);
                    if closer_addrs.len() == 5 {
                        break;
                    }
                }
            }
            assert_eq!(closer_addrs.len(), 5, "need 5 closer peers");

            let tx = Transaction::new::<ConnectMsg>();
            let mut visited = crate::operations::VisitedPeers::new(&tx);
            visited.mark_visited(joiner_addr);
            let payload = super::ConnectRequest {
                desired_location,
                joiner,
                ttl: 8,
                visited,
                uphill_budget: 0,
                native_offer: None,
            };
            super::start_relay_connect(op_manager.clone(), tx, payload, upstream)
                .await
                .unwrap();

            let (reply_tx1, _, hop1) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("hop 1")
                    .expect("open");
            assert!(hop1.is_some());

            // Burn both reject_retries (Hop 1 Rejected -> Hop 2, Hop 2 Rejected -> Hop 3).
            for _ in 0..super::super::MAX_RELAY_REJECT_RETRIES {
                reply_tx1
                    .send(WaiterReply::Reply(NetMessage::V1(NetMessageV1::Connect(
                        ConnectMsg::Rejected {
                            id: tx,
                            desired_location,
                        },
                    ))))
                    .await
                    .unwrap();
                let (_, msg, target) =
                    tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                        .await
                        .expect("retry hop after Rejected")
                        .expect("open");
                assert!(target.is_some());
                assert!(matches!(
                    msg,
                    NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { .. }))
                ));
            }

            // Hop 3 answers with Response (forwarded upstream).
            let failed_acceptor = peer(25992);
            let failed_acceptor_addr = failed_acceptor.socket_addr().unwrap();
            reply_tx1
                .send(WaiterReply::Reply(NetMessage::V1(NetMessageV1::Connect(
                    ConnectMsg::Response {
                        id: tx,
                        payload: crate::operations::connect::ConnectResponse {
                            acceptor: failed_acceptor,
                            native_decision: None,
                        },
                    },
                ))))
                .await
                .unwrap();
            let (_, resp_msg, resp_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("Response upstream")
                    .expect("open");
            assert_eq!(resp_target, Some(upstream));
            assert!(matches!(
                resp_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Response { .. }))
            ));

            // Upstream sends ConnectFailed -> mode (a) forwards downstream to Hop 3,
            // clearing response_forwarded = false.
            reply_tx1
                .send(WaiterReply::UpstreamConnectFailed {
                    failed_acceptor: failed_acceptor_addr,
                })
                .await
                .unwrap();
            let (_, cf_fwd, hop3_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("mode (a) forward ConnectFailed downstream")
                    .expect("open");
            let hop3_addr = hop3_target.expect("hop3 target");
            assert!(matches!(
                cf_fwd,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::ConnectFailed {
                    failed_acceptor_addr: a,
                    ..
                })) if a == failed_acceptor_addr
            ));

            // Hop 3 disconnects right after receiving ConnectFailed -> must re-arm
            // recovery on the ConnectFailed path (NOT burn reject_retries!) and try Hop 4.
            reply_tx1
                .send(WaiterReply::PeerDisconnected { peer: hop3_addr })
                .await
                .unwrap();
            drop(reply_tx1);

            let (reply_tx4, hop4_msg, hop4_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("PeerDisconnected on ConnectFailed must retry Hop 4")
                    .expect("open");
            let hop4_addr = hop4_target.expect("hop4 target");
            assert!(matches!(
                hop4_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { id, .. })) if id == tx
            ));
            assert!(!reply_tx4.is_closed());

            // Hop 4 disconnects -> retries Hop 5.
            reply_tx4
                .send(WaiterReply::PeerDisconnected { peer: hop4_addr })
                .await
                .unwrap();
            drop(reply_tx4);

            let (reply_tx5, hop5_msg, hop5_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("PeerDisconnected on ConnectFailed retry must try Hop 5")
                    .expect("open");
            let hop5_addr = hop5_target.expect("hop5 target");
            assert!(matches!(
                hop5_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { id, .. })) if id == tx
            ));
            assert!(!reply_tx5.is_closed());

            // Hop 5 disconnects -> no more peers -> must propagate ConnectMsg::ConnectFailed
            // upstream with failed_acceptor_addr (NOT ConnectMsg::Rejected!).
            reply_tx5
                .send(WaiterReply::PeerDisconnected { peer: hop5_addr })
                .await
                .unwrap();
            drop(reply_tx5);

            let (_, up_msg, up_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("exhausted ConnectFailed retries must propagate ConnectFailed upstream")
                    .expect("open");
            assert_eq!(up_target, Some(upstream));
            assert!(matches!(
                up_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::ConnectFailed {
                    id,
                    failed_acceptor_addr: a,
                })) if id == tx && a == failed_acceptor_addr
            ));
        }
    }

    /// #6697 review fix: multi-hop `WaiterReply::PeerDisconnected` coverage:
    /// 1. `Rejected` retry (`send_fire_and_forget`, keeping existing receiver)
    ///    followed by `PeerDisconnected { peer: second_hop }` clears the
    ///    receiver, installs a fresh live waiter for hop 3, and forwards its
    ///    `Response` upstream.
    /// 2. Consecutive `PeerDisconnected`s across 4+ peers hit
    ///    `MAX_RELAY_REJECT_RETRIES` (3 attempts) and emit `Rejected` upstream.
    #[tokio::test(start_paused = true)]
    async fn drive_relay_connect_multihop_peer_disconnected_and_retry_cap() {
        let upstream = peer(25171).socket_addr().unwrap();

        // 1. Rejected -> retry hop 2 (fire-and-forget) -> PeerDisconnected(hop2) -> hop 3 -> Response.
        {
            let (op_manager, _events, mut op_execution) =
                op_manager_with_channels("relay-multihop-rej-then-disc").await;
            let own_loc = op_manager
                .ring
                .connection_manager
                .own_location()
                .location()
                .expect("own location");
            let desired_location = Location::new((own_loc.as_f64() + 0.20).rem_euclid(1.0));
            let own_dist = own_loc.distance(desired_location).as_f64();

            let joiner = peer(25285);
            let joiner_addr = joiner.socket_addr().unwrap();
            assert!(op_manager.ring.connection_manager.add_connection(
                Location::from_address(&joiner_addr),
                joiner_addr,
                joiner.pub_key().clone(),
                false,
            ));

            let mut closer_count = 0;
            for port in 25500..28000u16 {
                let candidate = peer(port);
                let addr = candidate.socket_addr().unwrap();
                let loc = Location::from_address(&addr);
                if loc.distance(desired_location).as_f64() < own_dist {
                    assert!(op_manager.ring.connection_manager.add_connection(
                        loc,
                        addr,
                        candidate.pub_key().clone(),
                        false,
                    ));
                    closer_count += 1;
                    if closer_count == 3 {
                        break;
                    }
                }
            }
            assert_eq!(closer_count, 3);

            let tx = Transaction::new::<ConnectMsg>();
            let mut visited = crate::operations::VisitedPeers::new(&tx);
            visited.mark_visited(joiner_addr);
            let payload = super::ConnectRequest {
                desired_location,
                joiner,
                ttl: 6,
                visited,
                uphill_budget: 0,
                native_offer: None,
            };
            super::start_relay_connect(op_manager.clone(), tx, payload, upstream)
                .await
                .unwrap();

            let (reply_tx1, _, hop1) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("hop 1")
                    .expect("open");
            assert!(hop1.is_some());

            // Hop 1 sends wire Rejected -> Hop 2 uses fire-and-forget on existing receiver.
            reply_tx1
                .send(WaiterReply::Reply(NetMessage::V1(NetMessageV1::Connect(
                    ConnectMsg::Rejected {
                        id: tx,
                        desired_location,
                    },
                ))))
                .await
                .unwrap();
            let (_, hop2_msg, hop2_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("hop 2")
                    .expect("open");
            let hop2_addr = hop2_target.expect("hop 2 addr");
            assert!(matches!(
                hop2_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { .. }))
            ));

            // Hop 2 disconnects -> matches rebound forwarded_to -> installs fresh waiter for Hop 3.
            reply_tx1
                .send(WaiterReply::PeerDisconnected { peer: hop2_addr })
                .await
                .unwrap();
            drop(reply_tx1);

            let (reply_tx3, hop3_msg, hop3_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("hop 3 after hop 2 PeerDisconnected")
                    .expect("open");
            assert!(hop3_target.is_some());
            assert!(matches!(
                hop3_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { id, .. })) if id == tx
            ));
            assert!(!reply_tx3.is_closed());

            reply_tx3
                .send(WaiterReply::Reply(NetMessage::V1(NetMessageV1::Connect(
                    ConnectMsg::Response {
                        id: tx,
                        payload: crate::operations::connect::ConnectResponse {
                            acceptor: peer(25993),
                            native_decision: None,
                        },
                    },
                ))))
                .await
                .unwrap();
            let (_, resp_msg, resp_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("hop 3 Response forwarded upstream")
                    .expect("open");
            assert_eq!(resp_target, Some(upstream));
            assert!(matches!(
                resp_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Response { id, .. })) if id == tx
            ));
            drop(reply_tx3);
        }

        // 2. Consecutive PeerDisconnected across 4 closer peers hits MAX_RELAY_REJECT_RETRIES (3 tries).
        {
            let (op_manager, _events, mut op_execution) =
                op_manager_with_channels("relay-consecutive-peer-disc-cap").await;
            let own_loc = op_manager
                .ring
                .connection_manager
                .own_location()
                .location()
                .expect("own location");
            let desired_location = Location::new((own_loc.as_f64() + 0.20).rem_euclid(1.0));
            let own_dist = own_loc.distance(desired_location).as_f64();

            let joiner = peer(25284);
            let joiner_addr = joiner.socket_addr().unwrap();
            assert!(op_manager.ring.connection_manager.add_connection(
                Location::from_address(&joiner_addr),
                joiner_addr,
                joiner.pub_key().clone(),
                false,
            ));

            let mut closer_count = 0;
            for port in 25500..28500u16 {
                let candidate = peer(port);
                let addr = candidate.socket_addr().unwrap();
                let loc = Location::from_address(&addr);
                if loc.distance(desired_location).as_f64() < own_dist {
                    assert!(op_manager.ring.connection_manager.add_connection(
                        loc,
                        addr,
                        candidate.pub_key().clone(),
                        false,
                    ));
                    closer_count += 1;
                    if closer_count == 4 {
                        break;
                    }
                }
            }
            assert_eq!(closer_count, 4);

            let tx = Transaction::new::<ConnectMsg>();
            let mut visited = crate::operations::VisitedPeers::new(&tx);
            visited.mark_visited(joiner_addr);
            let payload = super::ConnectRequest {
                desired_location,
                joiner,
                ttl: 6,
                visited,
                uphill_budget: 4,
                native_offer: None,
            };
            super::start_relay_connect(op_manager.clone(), tx, payload, upstream)
                .await
                .unwrap();

            for attempt in 0..=super::super::MAX_RELAY_REJECT_RETRIES {
                let (reply_tx, req_msg, target) =
                    tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                        .await
                        .unwrap_or_else(|_| panic!("expected forward attempt {attempt}"))
                        .expect("open");
                let addr = target.expect("target addr");
                assert!(matches!(
                    req_msg,
                    NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { id, .. })) if id == tx
                ));
                assert!(!reply_tx.is_closed());
                reply_tx
                    .send(WaiterReply::PeerDisconnected { peer: addr })
                    .await
                    .unwrap();
                drop(reply_tx);
            }

            // 4th attempt must NOT happen; relay hits MAX_RELAY_REJECT_RETRIES and emits Rejected upstream.
            let (_, rej_msg, rej_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("must emit Rejected upstream at MAX_RELAY_REJECT_RETRIES")
                    .expect("open");
            assert_eq!(rej_target, Some(upstream));
            assert!(matches!(
                rej_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Rejected { id, .. })) if id == tx
            ));
            for _ in 0..50 {
                if !op_manager.active_relay_connect_txs.contains_key(&tx) {
                    break;
                }
                tokio::task::yield_now().await;
            }
            assert!(
                !op_manager.active_relay_connect_txs.contains_key(&tx),
                "driver must exit cleanly after retry-cap Rejected"
            );
            if let Ok((_, extra, target)) = op_execution.try_recv() {
                panic!(
                    "unexpected extra message after retry-cap Rejected to {target:?}: {extra:?}"
                );
            }
        }
    }

    /// #6697 re-review additions:
    /// 1. `uphill_budget == 1` restoration: when the first uphill hop
    ///    disconnects before responding, `uphill_budget` is restored so the
    ///    second uphill hop receives `Request` with `uphill_budget == 0`
    ///    instead of failing with `UphillBudgetExhausted`.
    /// 2. `ConnectFailed` with already-closed `downstream_receiver` (e.g.,
    ///    `orphan_transaction` dropped `PeerDisconnected` on a full channel
    ///    behind `ConnectFailed`): mode (a) falls through to mode (b), clears
    ///    the closed receiver, and installs a fresh live waiter for the
    ///    re-routed hop whose `Response` forwards upstream.
    #[tokio::test(start_paused = true)]
    async fn drive_relay_connect_uphill_budget_restore_and_closed_rx_connect_failed() {
        let upstream = peer(25172).socket_addr().unwrap();

        // 1. uphill_budget == 1 with 2 uphill peers; first disconnects -> restores uphill_budget and tries second.
        {
            let (op_manager, _events, mut op_execution) =
                op_manager_with_channels("relay-uphill-budget1-restore").await;
            let own_loc = op_manager
                .ring
                .connection_manager
                .own_location()
                .location()
                .expect("own location");
            let desired_location = Location::new((own_loc.as_f64() + 0.15).rem_euclid(1.0));
            let own_dist = own_loc.distance(desired_location).as_f64();

            let joiner = peer(25283);
            let joiner_addr = joiner.socket_addr().unwrap();
            assert!(op_manager.ring.connection_manager.add_connection(
                Location::from_address(&joiner_addr),
                joiner_addr,
                joiner.pub_key().clone(),
                false,
            ));

            let mut uphill_addrs = Vec::new();
            for port in 25500..28000u16 {
                let candidate = peer(port);
                let addr = candidate.socket_addr().unwrap();
                let loc = Location::from_address(&addr);
                if loc.distance(desired_location).as_f64() > own_dist + 0.05 {
                    assert!(op_manager.ring.connection_manager.add_connection(
                        loc,
                        addr,
                        candidate.pub_key().clone(),
                        false,
                    ));
                    uphill_addrs.push(addr);
                    if uphill_addrs.len() == 2 {
                        break;
                    }
                }
            }
            assert_eq!(uphill_addrs.len(), 2, "need two uphill peers");

            let tx = Transaction::new::<ConnectMsg>();
            let mut visited = crate::operations::VisitedPeers::new(&tx);
            visited.mark_visited(joiner_addr);
            let payload = super::ConnectRequest {
                desired_location,
                joiner,
                ttl: 6,
                visited,
                uphill_budget: 1,
                native_offer: None,
            };
            super::start_relay_connect(op_manager.clone(), tx, payload, upstream)
                .await
                .unwrap();

            let (reply_tx1, first_msg, first_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("first uphill forward")
                    .expect("open");
            let first_addr = first_target.expect("first target");
            assert!(uphill_addrs.contains(&first_addr));
            assert!(matches!(
                first_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { ref payload, .. }))
                    if payload.uphill_budget == 0
            ));

            reply_tx1
                .send(WaiterReply::PeerDisconnected { peer: first_addr })
                .await
                .unwrap();
            drop(reply_tx1);

            let (reply_tx2, second_msg, second_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("uphill_budget must be restored so second uphill peer is tried")
                    .expect("open");
            let second_addr = second_target.expect("second target");
            assert_ne!(second_addr, first_addr);
            assert!(uphill_addrs.contains(&second_addr));
            assert!(matches!(
                second_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { ref payload, .. }))
                    if payload.uphill_budget == 0
            ));
            assert!(!reply_tx2.is_closed());
            drop(reply_tx2);
        }

        // 2. ConnectFailed arrives while response_forwarded == true and sender is
        //    already closed -> mode (a) falls through to mode (b), reinstalls a
        //    fresh live waiter for Hop 2, and forwards Hop 2's Response upstream.
        {
            let (op_manager, _events, mut op_execution) =
                op_manager_with_channels("relay-cf-closed-rx-mode-a-fallthrough").await;
            let own_loc = op_manager
                .ring
                .connection_manager
                .own_location()
                .location()
                .expect("own location");
            let desired_location = Location::new((own_loc.as_f64() + 0.15).rem_euclid(1.0));
            let own_dist = own_loc.distance(desired_location).as_f64();

            let joiner = peer(25282);
            let joiner_addr = joiner.socket_addr().unwrap();
            assert!(op_manager.ring.connection_manager.add_connection(
                Location::from_address(&joiner_addr),
                joiner_addr,
                joiner.pub_key().clone(),
                false,
            ));

            let mut closer_addrs = Vec::new();
            for port in 25500..28000u16 {
                let candidate = peer(port);
                let addr = candidate.socket_addr().unwrap();
                let loc = Location::from_address(&addr);
                if loc.distance(desired_location).as_f64() < own_dist {
                    assert!(op_manager.ring.connection_manager.add_connection(
                        loc,
                        addr,
                        candidate.pub_key().clone(),
                        false,
                    ));
                    closer_addrs.push(addr);
                    if closer_addrs.len() == 2 {
                        break;
                    }
                }
            }
            assert_eq!(closer_addrs.len(), 2, "need two closer peers");

            let tx = Transaction::new::<ConnectMsg>();
            let mut visited = crate::operations::VisitedPeers::new(&tx);
            visited.mark_visited(joiner_addr);
            let payload = super::ConnectRequest {
                desired_location,
                joiner,
                ttl: 6,
                visited,
                uphill_budget: 0,
                native_offer: None,
            };
            super::start_relay_connect(op_manager.clone(), tx, payload, upstream)
                .await
                .unwrap();

            let (reply_tx1, _, first_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("initial forward")
                    .expect("open");
            let first_addr = first_target.expect("first addr");

            let failed_acceptor = peer(25994);
            let failed_acceptor_addr = failed_acceptor.socket_addr().unwrap();
            reply_tx1
                .send(WaiterReply::Reply(NetMessage::V1(NetMessageV1::Connect(
                    ConnectMsg::Response {
                        id: tx,
                        payload: crate::operations::connect::ConnectResponse {
                            acceptor: failed_acceptor,
                            native_decision: None,
                        },
                    },
                ))))
                .await
                .unwrap();
            let (_, resp_msg, resp_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("Response upstream")
                    .expect("open");
            assert_eq!(resp_target, Some(upstream));
            assert!(matches!(
                resp_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Response { id, .. })) if id == tx
            ));

            // Queue ConnectFailed and drop sender immediately (simulating
            // orphan_transaction closing the waiter behind ConnectFailed).
            reply_tx1
                .try_send(WaiterReply::UpstreamConnectFailed {
                    failed_acceptor: failed_acceptor_addr,
                })
                .expect("queue ConnectFailed");
            drop(reply_tx1);

            // Must skip dead mode (a) target and re-route to second closer peer with a live waiter.
            let (reply_tx2, reroute_msg, reroute_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("closed receiver must fall through mode (a) into mode (b) re-route")
                    .expect("open");
            let second_addr = reroute_target.expect("second addr");
            assert_ne!(second_addr, first_addr);
            assert!(closer_addrs.contains(&second_addr));
            assert!(matches!(
                reroute_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { id, .. })) if id == tx
            ));
            assert!(
                !reply_tx2.is_closed(),
                "mode (b) re-route after closed receiver must install a fresh live waiter"
            );

            reply_tx2
                .send(WaiterReply::Reply(NetMessage::V1(NetMessageV1::Connect(
                    ConnectMsg::Response {
                        id: tx,
                        payload: crate::operations::connect::ConnectResponse {
                            acceptor: peer(25995),
                            native_decision: None,
                        },
                    },
                ))))
                .await
                .unwrap();
            let (_, resp2_msg, resp2_target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("Hop 2 Response must forward upstream")
                    .expect("open");
            assert_eq!(resp2_target, Some(upstream));
            assert!(matches!(
                resp2_msg,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Response { id, .. })) if id == tx
            ));
            drop(reply_tx2);
        }
    }

    /// Helper: build an `OpManager` for #6735 first-hop `Rejected` fallback
    /// tests with custom `max_connections` and optional `blocked_addresses`,
    /// populated with `closer_count` ring neighbors closer to `desired` than
    /// `own_loc` (at distance > `NEAR_TERMINUS_DISTANCE` so initial forwards
    /// never near-terminus accept).
    async fn first_hop_rejected_fixture(
        id: &str,
        max_connections: usize,
        blocked_addresses: Option<std::collections::HashSet<SocketAddr>>,
        closer_count: usize,
    ) -> (
        Arc<OpManager>,
        mpsc::Receiver<Either<NetMessage, NodeEvent>>,
        mpsc::Receiver<(mpsc::Sender<WaiterReply>, NetMessage, Option<SocketAddr>)>,
        Location,
        Vec<SocketAddr>,
    ) {
        first_hop_rejected_fixture_with_htl(
            id,
            max_connections,
            blocked_addresses,
            closer_count,
            None,
        )
        .await
    }

    async fn first_hop_rejected_fixture_with_htl(
        id: &str,
        max_connections: usize,
        blocked_addresses: Option<std::collections::HashSet<SocketAddr>>,
        closer_count: usize,
        max_hops_to_live: Option<usize>,
    ) -> (
        Arc<OpManager>,
        mpsc::Receiver<Either<NetMessage, NodeEvent>>,
        mpsc::Receiver<(mpsc::Sender<WaiterReply>, NetMessage, Option<SocketAddr>)>,
        Location,
        Vec<SocketAddr>,
    ) {
        let config_args = crate::config::ConfigArgs {
            id: Some(id.to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let mut config = config_args.build().await.expect("build Config");
        config.network_api.blocked_addresses = blocked_addresses;
        let mut node_config = crate::node::NodeConfig::new(config)
            .await
            .expect("build NodeConfig");
        node_config.is_gateway = true;
        node_config.max_number_conn = Some(max_connections);
        node_config.min_number_conn = Some(1);
        node_config.max_hops_to_live = max_hops_to_live;
        let (notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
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
        let own_addr: SocketAddr = "203.0.113.1:31337".parse().unwrap();
        op_manager
            .ring
            .connection_manager
            .set_own_addr_local_for_test(own_addr);
        let own_loc = op_manager
            .ring
            .connection_manager
            .own_location()
            .location()
            .expect("own location");
        let desired = Location::new((own_loc.as_f64() + 0.25).rem_euclid(1.0));
        let own_dist = own_loc.distance(desired).as_f64();

        let mut closer_addrs = Vec::new();
        for second in 1u8..=250 {
            if closer_addrs.len() >= closer_count {
                break;
            }
            // Distinct /24 subnets so every peer has a distinct Location
            // (routing_candidates picks one connection per Location).
            let addr: SocketAddr = format!("198.52.{second}.1:31337").parse().unwrap();
            let loc = Location::from_address(&addr);
            if loc.distance(desired).as_f64() < own_dist {
                let key = crate::transport::TransportKeypair::new().public().clone();
                assert!(
                    op_manager
                        .ring
                        .connection_manager
                        .add_connection(loc, addr, key, false)
                );
                closer_addrs.push(addr);
            }
        }
        assert_eq!(
            closer_addrs.len(),
            closer_count,
            "fixture must find {closer_count} closer ring peers"
        );
        std::mem::forget((ch_channel, result_router_rx));
        (
            op_manager,
            notification_rx.notifications_receiver,
            notification_rx.op_execution_receiver,
            desired,
            closer_addrs,
        )
    }

    /// Helper: run one `start_relay_connect` transaction where every forwarded
    /// downstream hop replies with `ConnectMsg::Rejected`, returning the final
    /// upstream reply (`Response` or `Rejected`) and whether `ExpectPeerConnection`
    /// was dispatched for `joiner_addr`.
    async fn run_all_rejected_tx(
        op_manager: &Arc<OpManager>,
        events: &mut mpsc::Receiver<Either<NetMessage, NodeEvent>>,
        op_execution: &mut mpsc::Receiver<(
            mpsc::Sender<WaiterReply>,
            NetMessage,
            Option<SocketAddr>,
        )>,
        desired_location: Location,
        joiner: PeerKeyLocation,
        upstream_addr: SocketAddr,
        (ttl, uphill_budget): (u8, u8),
    ) -> (ConnectMsg, bool, usize) {
        let tx = Transaction::new::<ConnectMsg>();
        let payload = super::ConnectRequest {
            desired_location,
            joiner: joiner.clone(),
            ttl,
            visited: crate::operations::VisitedPeers::new(&tx),
            uphill_budget,
            native_offer: None,
        };
        while events.try_recv().is_ok() {}
        super::start_relay_connect(op_manager.clone(), tx, payload, upstream_addr)
            .await
            .expect("spawn relay connect");

        let mut downstream_waiter: Option<mpsc::Sender<WaiterReply>> = None;
        let mut forwards_rejected = 0usize;
        let terminal_msg = loop {
            let (reply_tx, msg, target) =
                tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                    .await
                    .expect("expected relay outbound message")
                    .expect("channel open");
            let NetMessage::V1(NetMessageV1::Connect(cmsg)) = msg else {
                panic!("unexpected non-CONNECT message: {msg:?}");
            };
            match cmsg {
                ConnectMsg::ObservedAddress { .. } => {
                    assert_eq!(target, Some(upstream_addr));
                }
                ConnectMsg::Request { .. } => {
                    assert_ne!(target, Some(upstream_addr));
                    // Only the initial forward installs a new waiter; retries
                    // reuse the existing waiter via fire-and-forget.
                    if downstream_waiter.is_none() {
                        downstream_waiter = Some(reply_tx);
                    }
                    forwards_rejected += 1;
                    downstream_waiter
                        .as_ref()
                        .unwrap()
                        .send(WaiterReply::Reply(NetMessage::V1(NetMessageV1::Connect(
                            ConnectMsg::Rejected {
                                id: tx,
                                desired_location,
                            },
                        ))))
                        .await
                        .expect("deliver downstream Rejected");
                }
                terminal @ (ConnectMsg::Response { .. } | ConnectMsg::Rejected { .. }) => {
                    assert_eq!(target, Some(upstream_addr));
                    break terminal;
                }
                other @ ConnectMsg::ConnectFailed { .. } => {
                    panic!("unexpected outbound CONNECT message: {other:?}")
                }
            }
        };

        // Drain driver exit so no stale message leaks into the next tx.
        for _ in 0..50 {
            if !op_manager.active_relay_connect_txs.contains_key(&tx) {
                break;
            }
            tokio::task::yield_now().await;
            tokio::time::advance(Duration::from_millis(10)).await;
        }
        assert!(
            !op_manager.active_relay_connect_txs.contains_key(&tx),
            "relay driver must exit after terminal reply"
        );
        assert!(
            op_execution.try_recv().is_err(),
            "driver must not send a second terminal reply (e.g. Rejected after Response)"
        );

        let expected_addr = joiner.socket_addr().unwrap_or(upstream_addr);
        let mut promoted = false;
        while let Ok(ev) = events.try_recv() {
            if matches!(
                ev,
                Either::Right(NodeEvent::ExpectPeerConnection { addr, .. }) if addr == expected_addr
            ) {
                promoted = true;
            }
        }
        (terminal_msg, promoted, forwards_rejected)
    }

    /// #6735: a first hop with room counts at most ONE report per failed
    /// transaction even when a single transaction hits `MAX_RELAY_REJECT_RETRIES`
    /// (3 downstream rejections), forwards `Rejected` on transactions 1 and 2,
    /// and promotes + responds with `ConnectMsg::Response` (no `Rejected`) on
    /// transaction `UNREACHABLE_JOINER_MIN_REPORTS` (3).
    #[tokio::test(start_paused = true)]
    async fn drive_relay_connect_first_hop_accepts_joiner_after_repeated_rejected() {
        let (op_manager, mut events, mut op_execution, desired, _closer) =
            first_hop_rejected_fixture("first-hop-rejected-threshold", 20, None, 3).await;
        let joiner_addr: SocketAddr = "192.0.2.10:40001".parse().unwrap();
        let joiner = PeerKeyLocation::with_unknown_addr(
            crate::transport::TransportKeypair::new().public().clone(),
        );
        assert!(
            op_manager
                .ring
                .connection_manager
                .try_register_transient(joiner_addr, None)
        );

        // Transactions 1 and 2: each exhausts 3 downstream forwards (initial +
        // 2 retries), yet counts as only ONE report per transaction.
        for attempt in 1..crate::ring::UNREACHABLE_JOINER_MIN_REPORTS {
            let (msg, promoted, forwards) = run_all_rejected_tx(
                &op_manager,
                &mut events,
                &mut op_execution,
                desired,
                joiner.clone(),
                joiner_addr,
                (7, super::DEFAULT_UPHILL_BUDGET),
            )
            .await;
            assert_eq!(
                forwards,
                super::super::MAX_RELAY_REJECT_RETRIES + 1,
                "premise: tx {attempt} must exhaust all 3 downstream forwards"
            );
            assert!(
                matches!(msg, ConnectMsg::Rejected { .. }),
                "tx {attempt} (below threshold) must still forward Rejected upstream, got {msg:?}"
            );
            assert!(!promoted, "tx {attempt} must not promote the joiner yet");
        }

        // Transaction 3 reaches UNREACHABLE_JOINER_MIN_REPORTS -> first hop
        // promotes the joiner and sends Response (not Rejected) upstream.
        let (msg, promoted, forwards) = run_all_rejected_tx(
            &op_manager,
            &mut events,
            &mut op_execution,
            desired,
            joiner,
            joiner_addr,
            (7, super::DEFAULT_UPHILL_BUDGET),
        )
        .await;
        assert_eq!(forwards, super::super::MAX_RELAY_REJECT_RETRIES + 1);
        assert!(
            matches!(msg, ConnectMsg::Response { .. }),
            "tx 3 at threshold must accept locally with ConnectMsg::Response, got {msg:?}"
        );
        assert!(
            promoted,
            "first-hop Rejected fallback must dispatch ExpectPeerConnection before Response"
        );
        assert_eq!(
            op_manager
                .ring
                .connection_manager
                .unreachable_joiner_counts()
                .admitted,
            1
        );
    }

    /// Shared `RelayContext` wrapper that refuses normal `should_accept` (e.g.,
    /// Kleinberg refusal on a far joiner) while delegating everything else,
    /// including `should_accept_first_hop_fallback` with its exact `cause`.
    struct RefuseNormalAcceptEnv<'a>(super::RelayEnv<'a>);

    impl super::super::RelayContext for RefuseNormalAcceptEnv<'_> {
        fn self_location(&self) -> &PeerKeyLocation {
            self.0.self_location()
        }
        fn should_accept(&self, _joiner: &crate::ring::KnownPeerKeyLocation) -> bool {
            false
        }
        fn should_accept_first_hop_fallback(
            &self,
            joiner: &crate::ring::KnownPeerKeyLocation,
            cause: crate::ring::FirstHopFallbackCause,
        ) -> bool {
            self.0.should_accept_first_hop_fallback(joiner, cause)
        }
        fn leaf_admission(&self, joiner_addr: SocketAddr) -> Option<bool> {
            self.0.leaf_admission(joiner_addr)
        }
        fn record_unreachable_joiner_report(&self, joiner_addr: SocketAddr) -> u32 {
            self.0.record_unreachable_joiner_report(joiner_addr)
        }
        fn select_next_hop(
            &self,
            desired_location: Location,
            visited: &crate::operations::VisitedPeers,
            scope: &super::super::ScopeFilter,
            recency: &std::collections::HashMap<PeerKeyLocation, tokio::time::Instant>,
            estimator: &super::super::ConnectForwardEstimator,
        ) -> Option<PeerKeyLocation> {
            self.0
                .select_next_hop(desired_location, visited, scope, recency, estimator)
        }
        fn select_uphill_hop(
            &self,
            desired_location: Location,
            visited: &crate::operations::VisitedPeers,
            scope: &super::super::ScopeFilter,
            recency: &std::collections::HashMap<PeerKeyLocation, tokio::time::Instant>,
        ) -> Option<PeerKeyLocation> {
            self.0
                .select_uphill_hop(desired_location, visited, scope, recency)
        }
        fn native_readiness(&self) -> super::super::native::NativeReadiness {
            self.0.native_readiness()
        }
        fn holds_transport_to(&self, joiner: &PeerKeyLocation) -> bool {
            self.0.holds_transport_to(joiner)
        }
        fn admit_native_setup(
            &self,
            joiner: &PeerKeyLocation,
        ) -> Result<super::super::native::SetupTicket, super::super::native::SetupAdmissionRefusal>
        {
            self.0.admit_native_setup(joiner)
        }
        fn native_setup_room(
            &self,
            joiner: &PeerKeyLocation,
        ) -> Result<(), super::super::native::SetupAdmissionRefusal> {
            self.0.native_setup_room(joiner)
        }
    }

    /// #6735: the `Rejected` first-hop fallback must NOT count or accept on:
    /// (1) degenerate routing budgets (`ttl < min_rejected_ttl` or
    ///     `uphill_budget < MIN_REJECTED_FALLBACK_UPHILL_BUDGET`),
    /// (2) synthetic `Rejected` retries (`PeerDisconnected` with no real downstream
    ///     `Rejected`),
    /// (3) a transaction that already relayed a `Response` upstream and later
    ///     got `Rejected` on a `ConnectFailed` re-route (no double-count), or
    /// (4) a non-first-hop relay (`joiner.socket_addr() != upstream_addr`).
    #[tokio::test(start_paused = true)]
    async fn drive_relay_connect_rejected_fallback_ignores_unbacked_and_non_first_hop() {
        let (op_manager, mut events, mut op_execution, desired, _closer) =
            first_hop_rejected_fixture("first-hop-rejected-guards", 20, None, 3).await;
        let joiner_addr: SocketAddr = "192.0.2.20:40001".parse().unwrap();
        let joiner = PeerKeyLocation::with_unknown_addr(
            crate::transport::TransportKeypair::new().public().clone(),
        );
        assert!(
            op_manager
                .ring
                .connection_manager
                .try_register_transient(joiner_addr, None)
        );

        // Pre-seed to threshold - 1 so a single spurious count would trigger admission.
        for _ in 1..crate::ring::UNREACHABLE_JOINER_MIN_REPORTS {
            op_manager
                .ring
                .connection_manager
                .record_unreachable_joiner_report(joiner_addr);
        }

        // (1a) ttl = 1 (crippled to force downstream TtlExhausted) must not count.
        // Drive with `RefuseNormalAcceptEnv` so the `ttl == 0` terminus falls
        // straight into `!retry_forwarded && !retry_accepted` and exercises the
        // `initial_ttl` guard.
        {
            let tx = Transaction::new::<ConnectMsg>();
            let payload = super::ConnectRequest {
                desired_location: desired,
                joiner: joiner.clone(),
                ttl: 1,
                visited: crate::operations::VisitedPeers::new(&tx),
                uphill_budget: super::DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            };
            let om = op_manager.clone();
            let driver = tokio::spawn(async move {
                super::drive_relay_connect_with_env(&om, tx, payload, joiner_addr, |o| {
                    RefuseNormalAcceptEnv(super::RelayEnv::new(o))
                })
                .await
            });
            let terminal = loop {
                let (reply_tx, msg, target) =
                    tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                        .await
                        .expect("outbound")
                        .expect("open");
                let NetMessage::V1(NetMessageV1::Connect(cmsg)) = msg else {
                    panic!("unexpected {msg:?}");
                };
                match cmsg {
                    ConnectMsg::ObservedAddress { .. } => {}
                    ConnectMsg::Request { .. } => {
                        reply_tx
                            .send(WaiterReply::Reply(NetMessage::V1(NetMessageV1::Connect(
                                ConnectMsg::Rejected {
                                    id: tx,
                                    desired_location: desired,
                                },
                            ))))
                            .await
                            .unwrap();
                    }
                    other @ (ConnectMsg::Response { .. }
                    | ConnectMsg::Rejected { .. }
                    | ConnectMsg::ConnectFailed { .. })
                        if target == Some(joiner_addr) =>
                    {
                        break other;
                    }
                    other @ (ConnectMsg::Response { .. }
                    | ConnectMsg::Rejected { .. }
                    | ConnectMsg::ConnectFailed { .. }) => panic!("unexpected {other:?}"),
                }
            };
            driver.await.unwrap().unwrap();
            assert!(
                matches!(terminal, ConnectMsg::Rejected { .. }),
                "ttl=1 must not trigger Rejected fallback, got {terminal:?}"
            );
        }

        // (1b) uphill_budget = 0 must not count.
        let (msg, promoted, _) = run_all_rejected_tx(
            &op_manager,
            &mut events,
            &mut op_execution,
            desired,
            joiner.clone(),
            joiner_addr,
            (7, 0),
        )
        .await;
        assert!(matches!(msg, ConnectMsg::Rejected { .. }) && !promoted);

        // (2) Synthetic Rejected from PeerDisconnected (no real downstream Rejected)
        // must not count even when every forward disconnects until retry cap.
        {
            let tx = Transaction::new::<ConnectMsg>();
            let payload = super::ConnectRequest {
                desired_location: desired,
                joiner: joiner.clone(),
                ttl: 7,
                visited: crate::operations::VisitedPeers::new(&tx),
                uphill_budget: super::DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            };
            super::start_relay_connect(op_manager.clone(), tx, payload, joiner_addr)
                .await
                .unwrap();
            let terminal = loop {
                let (reply_tx, msg, target) =
                    tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                        .await
                        .expect("outbound")
                        .expect("open");
                let NetMessage::V1(NetMessageV1::Connect(cmsg)) = msg else {
                    panic!("unexpected {msg:?}");
                };
                match cmsg {
                    ConnectMsg::ObservedAddress { .. } => {}
                    ConnectMsg::Request { .. } => {
                        let peer_addr = target.expect("downstream target");
                        reply_tx
                            .send(WaiterReply::PeerDisconnected { peer: peer_addr })
                            .await
                            .unwrap();
                    }
                    other @ (ConnectMsg::Response { .. }
                    | ConnectMsg::Rejected { .. }
                    | ConnectMsg::ConnectFailed { .. }) => break other,
                }
            };
            assert!(
                matches!(terminal, ConnectMsg::Rejected { .. }),
                "synthetic PeerDisconnected retries must not trigger Rejected fallback, got {terminal:?}"
            );
            for _ in 0..50 {
                if !op_manager.active_relay_connect_txs.contains_key(&tx) {
                    break;
                }
                tokio::task::yield_now().await;
                tokio::time::advance(Duration::from_millis(10)).await;
            }
        }

        // (3) Transaction that relayed a Response upstream (then ConnectFailed
        // -> re-route -> Rejected): the final Rejected must NOT double-count.
        // Use a fresh joiner at 1 report so ConnectFailed makes it 2, and a
        // spurious Rejected count would push it to 3 and admit it.
        {
            let joiner2_addr: SocketAddr = "192.0.2.21:40001".parse().unwrap();
            let joiner2 = PeerKeyLocation::with_unknown_addr(
                crate::transport::TransportKeypair::new().public().clone(),
            );
            assert!(
                op_manager
                    .ring
                    .connection_manager
                    .try_register_transient(joiner2_addr, None)
            );
            assert_eq!(
                op_manager
                    .ring
                    .connection_manager
                    .record_unreachable_joiner_report(joiner2_addr),
                1
            );

            let tx = Transaction::new::<ConnectMsg>();
            let payload = super::ConnectRequest {
                desired_location: desired,
                joiner: joiner2,
                ttl: 7,
                visited: crate::operations::VisitedPeers::new(&tx),
                uphill_budget: super::DEFAULT_UPHILL_BUDGET,
                native_offer: None,
            };
            super::start_relay_connect(op_manager.clone(), tx, payload, joiner2_addr)
                .await
                .unwrap();

            // Drain ObservedAddress + initial Request.
            let waiter = loop {
                let (reply_tx, msg, _) =
                    tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                        .await
                        .unwrap()
                        .unwrap();
                match msg {
                    NetMessage::V1(NetMessageV1::Connect(ConnectMsg::ObservedAddress {
                        ..
                    })) => {}
                    NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { .. })) => {
                        break reply_tx;
                    }
                    other => panic!("unexpected {other:?}"),
                }
            };
            let acceptor = peer(25990);
            let acceptor_addr = acceptor.socket_addr().unwrap();
            waiter
                .send(WaiterReply::Reply(NetMessage::V1(NetMessageV1::Connect(
                    ConnectMsg::Response {
                        id: tx,
                        payload: ConnectResponse {
                            acceptor,
                            native_decision: None,
                        },
                    },
                ))))
                .await
                .unwrap();
            let (_, resp, _) = tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(
                resp,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Response { .. }))
            ));

            // Joiner reports ConnectFailed (report #2) -> mode (a) forwards
            // ConnectFailed downstream; downstream answers with Rejected;
            // all remaining retries also return Rejected. Must NOT double-count
            // to 3 and accept!
            waiter
                .send(WaiterReply::UpstreamConnectFailed {
                    failed_acceptor: acceptor_addr,
                })
                .await
                .unwrap();
            let (_, cf_fwd, _) = tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(
                cf_fwd,
                NetMessage::V1(NetMessageV1::Connect(ConnectMsg::ConnectFailed { .. }))
            ));
            waiter
                .send(WaiterReply::Reply(NetMessage::V1(NetMessageV1::Connect(
                    ConnectMsg::Rejected {
                        id: tx,
                        desired_location: desired,
                    },
                ))))
                .await
                .unwrap();
            let terminal = loop {
                let (_, msg, target) =
                    tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                        .await
                        .unwrap()
                        .unwrap();
                match msg {
                    NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { .. })) => {
                        waiter
                            .send(WaiterReply::Reply(NetMessage::V1(NetMessageV1::Connect(
                                ConnectMsg::Rejected {
                                    id: tx,
                                    desired_location: desired,
                                },
                            ))))
                            .await
                            .unwrap();
                    }
                    NetMessage::V1(NetMessageV1::Connect(other))
                        if target == Some(joiner2_addr) =>
                    {
                        break other;
                    }
                    other => panic!("unexpected {other:?}"),
                }
            };
            assert!(
                matches!(terminal, ConnectMsg::Rejected { .. }),
                "re-route Rejected after relayed Response must not double-count to admit, got {terminal:?}"
            );
            assert_eq!(
                op_manager
                    .ring
                    .connection_manager
                    .unreachable_joiner_counts()
                    .admitted,
                0
            );
        }

        // (4) Non-first-hop relay (known joiner != upstream_addr) never counts or accepts.
        let non_first_hop_upstream: SocketAddr = "192.0.2.99:40001".parse().unwrap();
        let known_joiner = PeerKeyLocation::new(
            crate::transport::TransportKeypair::new().public().clone(),
            joiner_addr,
        );
        for _ in 0..=crate::ring::UNREACHABLE_JOINER_MIN_REPORTS {
            let (msg, promoted, _) = run_all_rejected_tx(
                &op_manager,
                &mut events,
                &mut op_execution,
                desired,
                known_joiner.clone(),
                non_first_hop_upstream,
                (7, super::DEFAULT_UPHILL_BUDGET),
            )
            .await;
            assert!(matches!(msg, ConnectMsg::Rejected { .. }) && !promoted);
        }
        assert_eq!(
            op_manager
                .ring
                .connection_manager
                .unreachable_joiner_counts()
                .admitted,
            0
        );
    }

    /// #6735: a flood of repeated `Rejected` transactions cannot fill a gateway
    /// or bypass any #6719 limit (already-connected ring peer, blocklist,
    /// 2 per IPv4/IPv6-/48 source, `max_connections / 10` per 10-min window,
    /// and 3/4 fill ceiling).
    #[tokio::test(start_paused = true)]
    async fn drive_relay_connect_rejected_fallback_enforces_flood_and_capacity_limits() {
        let blocked_addr: SocketAddr = "192.0.2.50:40001".parse().unwrap();
        let blocked: std::collections::HashSet<SocketAddr> = [blocked_addr].into_iter().collect();
        // max_connections = 8 -> 3/4 fill ceiling = 6, rate cap = max(8/10, 1) = 1 per 10 min.
        // Fixture inserts 3 closer ring peers (open = 3).
        let (op_manager, mut events, mut op_execution, desired, closer) =
            first_hop_rejected_fixture("first-hop-rejected-limits", 8, Some(blocked), 3).await;

        let drive_to_threshold = |addr: SocketAddr| {
            let om = op_manager.clone();
            async move {
                let joiner = PeerKeyLocation::with_unknown_addr(
                    crate::transport::TransportKeypair::new().public().clone(),
                );
                let _ = om
                    .ring
                    .connection_manager
                    .try_register_transient(addr, None);
                // Seed threshold - 1 reports so the driven tx crosses the threshold.
                for _ in 1..crate::ring::UNREACHABLE_JOINER_MIN_REPORTS {
                    om.ring
                        .connection_manager
                        .record_unreachable_joiner_report(addr);
                }
                joiner
            }
        };

        // 1. Existing ring peer is never counted or admitted (run all
        // UNREACHABLE_JOINER_MIN_REPORTS transactions with an open transport
        // so `unreachable_joiner_gate` passes and deleting the
        // `location_for_peer` skip in `record_unreachable_joiner_report` would
        // reach `should_accept_first_hop_fallback` and increment `refused_known`).
        let existing_peer = closer[0];
        op_manager
            .ring
            .connection_manager
            .note_transport_open(existing_peer);
        let existing_joiner = PeerKeyLocation::with_unknown_addr(
            crate::transport::TransportKeypair::new().public().clone(),
        );
        for _ in 0..crate::ring::UNREACHABLE_JOINER_MIN_REPORTS {
            let (msg, promoted, forwards) = run_all_rejected_tx(
                &op_manager,
                &mut events,
                &mut op_execution,
                desired,
                existing_joiner.clone(),
                existing_peer,
                (7, super::DEFAULT_UPHILL_BUDGET),
            )
            .await;
            assert!(
                forwards >= 1,
                "premise: existing peer tx must forward downstream"
            );
            assert!(matches!(msg, ConnectMsg::Rejected { .. }) && !promoted);
        }
        assert_eq!(
            op_manager
                .ring
                .connection_manager
                .unreachable_joiner_counts()
                .refused_known,
            0,
            "existing ring peer must be skipped at report time, not refused at admission"
        );
        assert_eq!(
            op_manager
                .ring
                .connection_manager
                .unreachable_joiner_counts()
                .admitted,
            0
        );

        // 2. Blocklisted joiner is refused.
        let blocked_joiner = drive_to_threshold(blocked_addr).await;
        let (msg, promoted, _) = run_all_rejected_tx(
            &op_manager,
            &mut events,
            &mut op_execution,
            desired,
            blocked_joiner,
            blocked_addr,
            (7, super::DEFAULT_UPHILL_BUDGET),
        )
        .await;
        assert!(matches!(msg, ConnectMsg::Rejected { .. }) && !promoted);

        // 3. First distinct joiner from source A is admitted (consumes rate cap = 1/10min).
        let src_a_1: SocketAddr = "192.0.2.60:40001".parse().unwrap();
        let joiner_a1 = drive_to_threshold(src_a_1).await;
        let (msg, promoted, _) = run_all_rejected_tx(
            &op_manager,
            &mut events,
            &mut op_execution,
            desired,
            joiner_a1,
            src_a_1,
            (7, super::DEFAULT_UPHILL_BUDGET),
        )
        .await;
        assert!(matches!(msg, ConnectMsg::Response { .. }) && promoted);

        // 4. Immediate flood from another source B hits the rate cap (1/10min) and is refused.
        let src_b: SocketAddr = "192.0.2.61:40001".parse().unwrap();
        let joiner_b = drive_to_threshold(src_b).await;
        let (msg, promoted, _) = run_all_rejected_tx(
            &op_manager,
            &mut events,
            &mut op_execution,
            desired,
            joiner_b,
            src_b,
            (7, super::DEFAULT_UPHILL_BUDGET),
        )
        .await;
        assert!(matches!(msg, ConnectMsg::Rejected { .. }) && !promoted);
        assert_eq!(
            op_manager
                .ring
                .connection_manager
                .unreachable_joiner_counts()
                .refused_rate,
            1
        );

        // Advance past the 10-min rate window and promote src_a_1 into open connections
        // so its reservation doesn't expire.
        assert!(op_manager.ring.connection_manager.add_connection(
            Location::from_address(&src_a_1),
            src_a_1,
            crate::transport::TransportKeypair::new().public().clone(),
            false,
        ));
        tokio::time::advance(Duration::from_secs(601)).await;

        // 5. Second joiner from source A is admitted (same_source = 2).
        let src_a_2: SocketAddr = "192.0.2.60:40002".parse().unwrap();
        let joiner_a2 = drive_to_threshold(src_a_2).await;
        let (msg, promoted, _) = run_all_rejected_tx(
            &op_manager,
            &mut events,
            &mut op_execution,
            desired,
            joiner_a2,
            src_a_2,
            (7, super::DEFAULT_UPHILL_BUDGET),
        )
        .await;
        assert!(matches!(msg, ConnectMsg::Response { .. }) && promoted);
        assert!(op_manager.ring.connection_manager.add_connection(
            Location::from_address(&src_a_2),
            src_a_2,
            crate::transport::TransportKeypair::new().public().clone(),
            false,
        ));
        tokio::time::advance(Duration::from_secs(601)).await;

        // 6. Third joiner from source A hits the per-source bound (2) and is refused.
        let src_a_3: SocketAddr = "192.0.2.60:40003".parse().unwrap();
        let joiner_a3 = drive_to_threshold(src_a_3).await;
        let (msg, promoted, _) = run_all_rejected_tx(
            &op_manager,
            &mut events,
            &mut op_execution,
            desired,
            joiner_a3,
            src_a_3,
            (7, super::DEFAULT_UPHILL_BUDGET),
        )
        .await;
        assert!(matches!(msg, ConnectMsg::Rejected { .. }) && !promoted);
        assert_eq!(
            op_manager
                .ring
                .connection_manager
                .unreachable_joiner_counts()
                .refused_source,
            1
        );

        // 7. Add 1 more open peer to reach 3/4 ceiling (open = 6 == 8 * 3 / 4);
        // another distinct source is refused by the fill ceiling.
        let filler: SocketAddr = "198.51.100.251:31337".parse().unwrap();
        assert!(op_manager.ring.connection_manager.add_connection(
            Location::from_address(&filler),
            filler,
            crate::transport::TransportKeypair::new().public().clone(),
            false,
        ));
        let src_c: SocketAddr = "192.0.2.62:40001".parse().unwrap();
        let joiner_c = drive_to_threshold(src_c).await;
        let (msg, promoted, _) = run_all_rejected_tx(
            &op_manager,
            &mut events,
            &mut op_execution,
            desired,
            joiner_c,
            src_c,
            (7, super::DEFAULT_UPHILL_BUDGET),
        )
        .await;
        assert!(matches!(msg, ConnectMsg::Rejected { .. }) && !promoted);
        assert_eq!(
            op_manager
                .ring
                .connection_manager
                .unreachable_joiner_counts()
                .refused_ceiling,
            1
        );
    }

    /// #6735: exercises the exact snapshot boundary conditions for
    /// `rejected_backed`:
    /// - `initial_ttl = MIN_REJECTED_FALLBACK_TTL - 1` (4) is refused.
    /// - `initial_uphill_budget = MIN_REJECTED_FALLBACK_UPHILL_BUDGET - 1` (3) is refused.
    /// - Exact `MAX_REJECTED_FALLBACK_VISITED_BITS + 1` (41 bits) is refused.
    /// - Exact lower boundary `(ttl = 5, uphill_budget = 4, visited = 40 bits)`
    ///   is accepted, INCLUDING on an uphill-only hop where forwarding
    ///   decrements `state.request.uphill_budget` from `4` down to `3`
    ///   (proving the check uses the snapshotted `initial_uphill_budget`, not
    ///   the post-forward `state.request.uphill_budget`).
    /// - `admitted_rejected` increments separately from `admitted_unreachable`.
    #[tokio::test(start_paused = true)]
    async fn drive_relay_connect_rejected_fallback_boundaries_and_visited_density() {
        let (op_manager, mut _events, mut op_execution, desired, _closer) =
            first_hop_rejected_fixture("first-hop-rejected-boundaries", 20, None, 3).await;
        let joiner_addr: SocketAddr = "192.0.2.80:40001".parse().unwrap();
        let joiner = PeerKeyLocation::with_unknown_addr(
            crate::transport::TransportKeypair::new().public().clone(),
        );
        assert!(
            op_manager
                .ring
                .connection_manager
                .try_register_transient(joiner_addr, None)
        );
        // Seed threshold - 1 so a single backed tx crosses threshold.
        for _ in 1..crate::ring::UNREACHABLE_JOINER_MIN_REPORTS {
            op_manager
                .ring
                .connection_manager
                .record_unreachable_joiner_report(joiner_addr);
        }

        async fn drive_custom(
            op_manager: &Arc<OpManager>,
            op_execution: &mut mpsc::Receiver<(
                mpsc::Sender<WaiterReply>,
                NetMessage,
                Option<SocketAddr>,
            )>,
            desired: Location,
            joiner: &PeerKeyLocation,
            joiner_addr: SocketAddr,
            (ttl, uphill_budget, exact_visited_bits): (u8, u8, usize),
            must_not_match: &[SocketAddr],
        ) -> (ConnectMsg, usize) {
            let own_addr = op_manager
                .ring
                .connection_manager
                .get_own_addr()
                .expect("own addr");
            // Choose a transaction whose bloom hashes do not collide with any
            // required forwarding peer after `handle_request` marks joiner and
            // self, eliminating probabilistic false-positive flakiness.
            let (tx, visited) = loop {
                let candidate_tx = Transaction::new::<ConnectMsg>();
                let candidate_visited = crate::operations::VisitedPeers::with_exact_set_bits(
                    &candidate_tx,
                    exact_visited_bits,
                );
                let mut probe = candidate_visited.clone();
                probe.mark_visited(joiner_addr);
                probe.mark_visited(own_addr);
                if must_not_match
                    .iter()
                    .all(|addr| !probe.probably_visited(*addr))
                {
                    break (candidate_tx, candidate_visited);
                }
            };
            assert_eq!(visited.set_bits() as usize, exact_visited_bits);
            let payload = super::ConnectRequest {
                desired_location: desired,
                joiner: joiner.clone(),
                ttl,
                visited,
                uphill_budget,
                native_offer: None,
            };
            let om_task = op_manager.clone();
            let driver = tokio::spawn(async move {
                super::drive_relay_connect_with_env(&om_task, tx, payload, joiner_addr, |o| {
                    RefuseNormalAcceptEnv(super::RelayEnv::new(o))
                })
                .await
            });
            let mut waiter: Option<mpsc::Sender<WaiterReply>> = None;
            let mut forwards = 0usize;
            let terminal = loop {
                let (reply_tx, msg, target) =
                    tokio::time::timeout(Duration::from_secs(1), op_execution.recv())
                        .await
                        .expect("outbound")
                        .expect("open");
                let NetMessage::V1(NetMessageV1::Connect(cmsg)) = msg else {
                    panic!("unexpected {msg:?}");
                };
                match cmsg {
                    ConnectMsg::ObservedAddress { .. } => {}
                    ConnectMsg::Request { .. } => {
                        forwards += 1;
                        if waiter.is_none() {
                            waiter = Some(reply_tx);
                        }
                        waiter
                            .as_ref()
                            .unwrap()
                            .send(WaiterReply::Reply(NetMessage::V1(NetMessageV1::Connect(
                                ConnectMsg::Rejected {
                                    id: tx,
                                    desired_location: desired,
                                },
                            ))))
                            .await
                            .unwrap();
                    }
                    other @ (ConnectMsg::Response { .. }
                    | ConnectMsg::Rejected { .. }
                    | ConnectMsg::ConnectFailed { .. })
                        if target == Some(joiner_addr) =>
                    {
                        break other;
                    }
                    other @ (ConnectMsg::Response { .. }
                    | ConnectMsg::Rejected { .. }
                    | ConnectMsg::ConnectFailed { .. }) => panic!("unexpected {other:?}"),
                }
            };
            driver.await.unwrap().unwrap();
            (terminal, forwards)
        }

        // 1. initial_ttl = MIN_REJECTED_FALLBACK_TTL - 1 (4) must be refused.
        let (msg, forwards) = drive_custom(
            &op_manager,
            &mut op_execution,
            desired,
            &joiner,
            joiner_addr,
            (
                super::MIN_REJECTED_FALLBACK_TTL - 1,
                super::DEFAULT_UPHILL_BUDGET,
                0,
            ),
            &[],
        )
        .await;
        assert!(forwards >= 1, "premise: ttl=4 must forward downstream");
        assert!(
            matches!(msg, ConnectMsg::Rejected { .. }),
            "ttl below MIN_REJECTED_FALLBACK_TTL must not back Rejected fallback, got {msg:?}"
        );

        // 2. initial_uphill_budget = MIN_REJECTED_FALLBACK_UPHILL_BUDGET - 1 (3) must be refused.
        let (msg, forwards) = drive_custom(
            &op_manager,
            &mut op_execution,
            desired,
            &joiner,
            joiner_addr,
            (7, super::MIN_REJECTED_FALLBACK_UPHILL_BUDGET - 1, 0),
            &[],
        )
        .await;
        assert!(forwards >= 1, "premise: uphill=3 must forward downstream");
        assert!(
            matches!(msg, ConnectMsg::Rejected { .. }),
            "uphill below MIN_REJECTED_FALLBACK_UPHILL_BUDGET must not back Rejected fallback, got {msg:?}"
        );

        // 3. Exact MAX_REJECTED_FALLBACK_VISITED_BITS + 1 (41 bits) must be refused.
        let (msg, forwards) = drive_custom(
            &op_manager,
            &mut op_execution,
            desired,
            &joiner,
            joiner_addr,
            (
                7,
                super::DEFAULT_UPHILL_BUDGET,
                super::MAX_REJECTED_FALLBACK_VISITED_BITS as usize + 1,
            ),
            &_closer,
        )
        .await;
        assert!(
            forwards >= 1,
            "premise: 41-bit filter must still forward downstream"
        );
        assert!(
            matches!(msg, ConnectMsg::Rejected { .. }),
            "visited filter at MAX+1 bits must not back Rejected fallback, got {msg:?}"
        );

        // 4. Exact lower boundary (ttl = 5, uphill_budget = 4, visited = 40 bits)
        // must be accepted on an uphill-only hop (where forwarding decrements
        // state.request.uphill_budget from 4 to 3, proving the snapshot is checked).
        let (uphill_om, mut _uphill_events, mut uphill_exec, uphill_desired, _) =
            first_hop_rejected_fixture("first-hop-rejected-uphill-boundary", 20, None, 0).await;
        let uphill_own_loc = uphill_om
            .ring
            .connection_manager
            .own_location()
            .location()
            .unwrap();
        let uphill_own_dist = uphill_own_loc.distance(uphill_desired).as_f64();
        let mut uphill_peer_addr = None;
        for second in 1u8..=250 {
            let addr: SocketAddr = format!("198.53.{second}.1:31337").parse().unwrap();
            let loc = Location::from_address(&addr);
            if loc.distance(uphill_desired).as_f64() > uphill_own_dist {
                assert!(uphill_om.ring.connection_manager.add_connection(
                    loc,
                    addr,
                    crate::transport::TransportKeypair::new().public().clone(),
                    false,
                ));
                uphill_peer_addr = Some(addr);
                break;
            }
        }
        let uphill_peer_addr = uphill_peer_addr.expect("fixture must find one uphill ring peer");
        assert!(
            uphill_om
                .ring
                .connection_manager
                .try_register_transient(joiner_addr, None)
        );
        for _ in 1..crate::ring::UNREACHABLE_JOINER_MIN_REPORTS {
            uphill_om
                .ring
                .connection_manager
                .record_unreachable_joiner_report(joiner_addr);
        }
        let (msg, forwards) = drive_custom(
            &uphill_om,
            &mut uphill_exec,
            uphill_desired,
            &joiner,
            joiner_addr,
            (
                super::MIN_REJECTED_FALLBACK_TTL,
                super::MIN_REJECTED_FALLBACK_UPHILL_BUDGET,
                super::MAX_REJECTED_FALLBACK_VISITED_BITS as usize,
            ),
            &[uphill_peer_addr],
        )
        .await;
        assert_eq!(
            forwards, 1,
            "premise: single uphill peer forwards once and decrements uphill_budget"
        );
        assert!(
            matches!(msg, ConnectMsg::Response { .. }),
            "exact lower boundary (ttl=5, uphill=4, visited=40 bits) on uphill hop must admit, got {msg:?}"
        );
        let counts = uphill_om
            .ring
            .connection_manager
            .unreachable_joiner_counts();
        assert_eq!(counts.admitted, 1);
        assert_eq!(counts.admitted_rejected, 1);
        assert_eq!(counts.admitted_unreachable, 0);

        // 5. Small max_hops_to_live = 3 ring: min_rejected_ttl clamps to 3, so
        // ttl = 2 is refused while ttl = 3 admits.
        let (small3_om, mut _small3_events, mut small3_exec, small3_desired, small3_closer) =
            first_hop_rejected_fixture_with_htl(
                "first-hop-rejected-small-htl-3",
                20,
                None,
                2,
                Some(3),
            )
            .await;
        assert!(
            small3_om
                .ring
                .connection_manager
                .try_register_transient(joiner_addr, None)
        );
        for _ in 1..crate::ring::UNREACHABLE_JOINER_MIN_REPORTS {
            small3_om
                .ring
                .connection_manager
                .record_unreachable_joiner_report(joiner_addr);
        }
        let (msg, forwards) = drive_custom(
            &small3_om,
            &mut small3_exec,
            small3_desired,
            &joiner,
            joiner_addr,
            (2, super::DEFAULT_UPHILL_BUDGET, 0),
            &small3_closer,
        )
        .await;
        assert!(forwards >= 1, "premise: ttl=2 in max_ttl=3 ring forwards");
        assert!(
            matches!(msg, ConnectMsg::Rejected { .. }),
            "ttl=2 below clamped min_rejected_ttl=3 must be refused, got {msg:?}"
        );
        let (msg, forwards) = drive_custom(
            &small3_om,
            &mut small3_exec,
            small3_desired,
            &joiner,
            joiner_addr,
            (3, super::DEFAULT_UPHILL_BUDGET, 0),
            &small3_closer,
        )
        .await;
        assert!(forwards >= 1, "premise: ttl=3 in max_ttl=3 ring forwards");
        assert!(
            matches!(msg, ConnectMsg::Response { .. }),
            "ttl=3 matching clamped min_rejected_ttl=3 must admit, got {msg:?}"
        );

        // 6. Degenerate max_hops_to_live = 1 ring: initial_ttl >= 2 still
        // refuses ttl = 1 even though min_rejected_ttl = 1.
        let (small1_om, mut _small1_events, mut small1_exec, small1_desired, small1_closer) =
            first_hop_rejected_fixture_with_htl(
                "first-hop-rejected-small-htl-1",
                20,
                None,
                1,
                Some(1),
            )
            .await;
        assert!(
            small1_om
                .ring
                .connection_manager
                .try_register_transient(joiner_addr, None)
        );
        for _ in 1..crate::ring::UNREACHABLE_JOINER_MIN_REPORTS {
            small1_om
                .ring
                .connection_manager
                .record_unreachable_joiner_report(joiner_addr);
        }
        let (msg, forwards) = drive_custom(
            &small1_om,
            &mut small1_exec,
            small1_desired,
            &joiner,
            joiner_addr,
            (1, super::DEFAULT_UPHILL_BUDGET, 0),
            &small1_closer,
        )
        .await;
        assert!(forwards >= 1, "premise: ttl=1 forwards to hop 2");
        assert!(
            matches!(msg, ConnectMsg::Rejected { .. }),
            "ttl=1 must be refused by initial_ttl >= 2 even when max_ttl=1, got {msg:?}"
        );
    }

    #[test]
    fn drive_relay_connect_drops_estimator_clone_before_await() {
        // Pin that every `connect_forward_estimator.read().clone()` inside
        // `drive_relay_connect_with_env` is scoped inside a synchronous block
        // whose ACTUAL enclosing lexical block (tracked by balanced brace depth,
        // skipping comments and literals) ends before any `.await`.
        fn slice_to_enclosing_block_end(after: &str) -> &str {
            let mut depth: i32 = 0;
            for (idx, ch) in after.char_indices() {
                match ch {
                    '{' => depth += 1,
                    '}' => {
                        if depth == 0 {
                            return &after[..idx];
                        }
                        depth -= 1;
                    }
                    _ => {}
                }
            }
            panic!("unbalanced braces while scanning enclosing lexical block");
        }

        let src = include_str!("op_ctx_task.rs");
        let prod = crate::contract::source_pin_util::strip_comments_and_literals(
            src.split("#[cfg(test)]")
                .next()
                .expect("op_ctx_task.rs has #[cfg(test)]"),
        );
        let fn_start = prod
            .find("async fn drive_relay_connect_with_env<")
            .expect("drive_relay_connect_with_env exists");
        let open_brace = prod[fn_start..]
            .find('{')
            .expect("drive_relay_connect_with_env has body")
            + fn_start
            + 1;
        let fn_body = slice_to_enclosing_block_end(&prod[open_brace..]);

        let needle = "connect_forward_estimator.read().clone()";
        let call_needle = concat!("state.", "handle_request(");
        let mut search_from = 0;
        let mut clone_sites = 0;
        while let Some(pos) = fn_body[search_from..].find(needle) {
            let abs = search_from + pos;
            clone_sites += 1;
            let after = &fn_body[abs + needle.len()..];
            let enclosing = slice_to_enclosing_block_end(after);
            assert!(
                !enclosing.contains(".await"),
                "estimator clone #{clone_sites} must be dropped before any `.await` in its enclosing lexical block"
            );
            assert!(
                enclosing.contains(call_needle),
                "estimator clone #{clone_sites} must only live across handle_request"
            );
            search_from = abs + needle.len();
        }
        assert_eq!(
            clone_sites, 3,
            "expected 3 estimator clone sites (initial, Rejected retry, ConnectFailed retry)"
        );
    }
}
