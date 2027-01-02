//! Event-loop dispatch for [`P2pConnManager`]: priority-select result
//! routing and the per-message / per-event handlers it fans out to.
//!
//! Extracted from `p2p_protoc.rs`. The extraction was behavior-preserving;
//! `install_pending_op_callback` has since gained a live-incumbent guard.

use super::*;

impl P2pConnManager {
    /// Process a SelectResult from the priority select stream
    pub(super) async fn process_select_result(
        &mut self,
        result: priority_select::SelectResult,
        state: &mut EventListenerState,
        handshake_commands: &HandshakeCommandSender,
    ) -> anyhow::Result<EventResult> {
        let peer_id = &self.bridge.op_manager.ring.connection_manager.pub_key;

        use priority_select::SelectResult;
        match result {
            SelectResult::Notification(msg) => {
                tracing::debug!(
                    peer = %peer_id,
                    msg_present = msg.is_some(),
                    "PrioritySelect: notifications_receiver READY"
                );
                Ok(self.handle_notification_msg(msg))
            }
            SelectResult::OpExecution(msg) => {
                tracing::debug!(
                    peer = %peer_id,
                    "PrioritySelect: op_execution_receiver READY"
                );
                Ok(self.handle_op_execution(msg, state))
            }
            SelectResult::PeerConnection(msg) => {
                tracing::debug!(
                    peer = %peer_id,
                    "PrioritySelect: connection events READY"
                );
                self.handle_transport_event(msg, state, handshake_commands)
                    .await
            }
            SelectResult::ConnBridge(msg) => {
                tracing::debug!(
                    peer = %peer_id,
                    "PrioritySelect: conn_bridge_rx READY"
                );
                Ok(self.handle_bridge_msg(msg))
            }
            SelectResult::Handshake(result) => {
                tracing::debug!(
                    peer = %peer_id,
                        "PrioritySelect: handshake event READY"
                );
                match result {
                    Some(event) => {
                        self.handle_handshake_action(event, state, handshake_commands)
                            .await?;
                        Ok(EventResult::Continue)
                    }
                    None => {
                        tracing::warn!(
                            "Handshake handler stream closed; notifying pending callbacks"
                        );
                        self.handle_handshake_stream_closed(state).await?;
                        Ok(EventResult::Continue)
                    }
                }
            }
            SelectResult::NodeController(msg) => {
                tracing::debug!(
                    peer = %peer_id,
                    "PrioritySelect: node_controller READY"
                );
                Ok(self.handle_node_controller_msg(msg))
            }
            SelectResult::ClientTransaction(event_id) => {
                tracing::debug!(
                    peer = %peer_id,
                    "PrioritySelect: client_wait_for_transaction READY"
                );
                Ok(self.handle_client_transaction_subscription(event_id, state))
            }
            SelectResult::ExecutorTransaction(id) => {
                tracing::debug!(
                    peer = %peer_id,
                    "PrioritySelect: executor_listener READY"
                );
                Ok(self.handle_executor_transaction(id))
            }
        }
    }

    pub(super) async fn handle_inbound_message(
        &self,
        msg: NetMessage,
        source_addr: Option<SocketAddr>,
        op_manager: &Arc<OpManager>,
        state: &mut EventListenerState,
    ) -> anyhow::Result<()> {
        let tx = *msg.id();
        tracing::debug!(
            %tx,
            tx_type = ?tx.transaction_type(),
            ?source_addr,
            "Handling inbound NetMessage at event loop"
        );
        match msg {
            NetMessage::V1(NetMessageV1::Aborted(tx)) => {
                tracing::debug!(
                    %tx,
                    tx_type = ?tx.transaction_type(),
                    "Received Aborted wire message — driver owns cancellation, ignoring"
                );
            }
            msg => {
                self.process_message(msg, source_addr, op_manager, state)
                    .await;
            }
        }
        Ok(())
    }

    async fn process_message(
        &self,
        msg: NetMessage,
        source_addr: Option<SocketAddr>,
        op_manager: &Arc<OpManager>,
        state: &mut EventListenerState,
    ) {
        tracing::debug!(
            tx = %msg.id(),
            tx_type = ?msg.id().transaction_type(),
            msg_type = %msg,
            ?source_addr,
            peer = ?op_manager.ring.connection_manager.get_own_addr(),
            "process_message called - processing network message"
        );

        if let Some(source) = source_addr
            && let Some(refusal) = inbound_refusal(state, &msg)
        {
            tracing::debug!(
                tx = %msg.id(),
                tx_type = ?msg.id().transaction_type(),
                %msg,
                %source,
                ?refusal,
                "Inbound message refused"
            );
            match refusal {
                InboundRefusal::OtherOperation => count_other_operation(&msg, source),
                InboundRefusal::DriverWaiting => refuse_duplicate_request(&msg, source, op_manager),
            }
            return;
        }

        let span = tracing::info_span!(
            "process_network_message",
            transaction = %msg.id(),
            tx_type = %msg.id().transaction_type()
        );

        let connect_upstream = op_manager.relay_connect_upstream(msg.id());
        let pending_op_result = waiter_for_message(state, &msg, source_addr, connect_upstream);

        GlobalExecutor::spawn(
            process_message_decoupled(
                msg,
                source_addr,
                op_manager.clone(),
                self.bridge.clone(),
                self.event_listener.trait_clone(),
                pending_op_result,
            )
            .instrument(span),
        );
    }

    /// Looks up a connection by public key using the reverse lookup map.
    /// Returns the socket address and connection entry if found.
    pub(super) fn connection_entry_by_pub_key(
        &self,
        pub_key: &TransportPublicKey,
    ) -> Option<(SocketAddr, &ConnectionEntry)> {
        self.addr_by_pub_key
            .get(pub_key)
            .and_then(|addr| self.connections.get(addr).map(|entry| (*addr, entry)))
    }

    fn handle_notification_msg(&self, msg: Option<Either<NetMessage, NodeEvent>>) -> EventResult {
        match msg {
            Some(Left(msg)) => {
                // With hop-by-hop routing, messages no longer embed target.
                // For initial requests (GET, PUT, Subscribe, Connect), extract next hop from operation state.
                // For other messages, process locally (they'll be routed through network_bridge.send()).
                let tx = *msg.id();

                // Try to get next hop from operation state for initial outbound requests
                // Uses peek methods to avoid pop/push overhead
                if let Some(next_hop_addr) = self.bridge.op_manager.peek_next_hop_addr(&tx) {
                    tracing::debug!(
                        tx = %msg.id(),
                        msg_type = %msg,
                        next_hop = %next_hop_addr,
                        "handle_notification_msg: Found next hop in operation state, routing as OutboundMessage"
                    );
                    // Fire-and-forget ops (Update, Unsubscribe) are completed after routing.
                    // Other ops expect responses and stay in the state map.
                    let is_fire_and_forget = tx.transaction_type() == TransactionType::Update
                        || matches!(
                            &msg,
                            NetMessage::V1(NetMessageV1::Subscribe(
                                crate::operations::subscribe::SubscribeMsg::Unsubscribe { .. }
                            ))
                        );
                    if is_fire_and_forget {
                        self.bridge.op_manager.completed(tx);
                    }
                    return EventResult::Event(
                        ConnEvent::OutboundMessageWithTarget {
                            target_addr: next_hop_addr,
                            msg,
                        }
                        .into(),
                    );
                }

                // Message has no next hop or couldn't get from op state - process locally
                tracing::debug!(
                    tx = %msg.id(),
                    msg_type = %msg,
                    "handle_notification_msg: No next hop found, processing locally"
                );
                EventResult::Event(ConnEvent::InboundMessage(msg.into()).into())
            }
            Some(Right(action)) => {
                tracing::debug!(
                    event = %action,
                    "handle_notification_msg: Received NodeEvent notification"
                );
                EventResult::Event(ConnEvent::NodeAction(action).into())
            }
            None => EventResult::Event(
                ConnEvent::ClosedChannel(ChannelCloseReason::Notification).into(),
            ),
        }
    }

    fn handle_op_execution(
        &self,
        msg: Option<super::super::OpExecutionPayload>,
        state: &mut EventListenerState,
    ) -> EventResult {
        match msg {
            Some((callback, msg, target_addr)) => {
                install_pending_op_callback(state, *msg.id(), callback);
                // When the driver supplied an explicit target, dispatch the
                // message to that peer over the network instead of looping it
                // back as a local InboundMessage. The reply still flows back
                // through the `pending_op_results` callback we just inserted.
                //
                // This is the load-bearing branch for issue #3838:
                // client-initiated SUBSCRIBE with the contract cached locally
                // would otherwise short-circuit in `process_message` and never
                // register as a downstream subscriber on the home node.
                match target_addr {
                    Some(target_addr) => {
                        // Track `tx → target_addr` so disconnect-cancellation in
                        // `prune_connection` / `handle_orphaned_transactions` can
                        // wake the parked driver (#4154). Two cases register here:
                        //   - `send_to_and_await`: this branch just installed a
                        //     waiter into `pending_op_results` above.
                        //   - `send_fire_and_forget` from a relay driver running
                        //     on the originator: the callback is closed (no insert
                        //     above) but the originator's client driver has an
                        //     earlier `pending_op_results[tx]` waiter that needs
                        //     waking.
                        // Skip when no waiter is present (e.g. cancelled-driver
                        // teardown races): registering with nothing to wake would
                        // hold a live_tx_tracker entry until the peer disconnects
                        // or the tracker's retention sweep drops it (#4565).
                        // Same-peer duplicates (e.g. CONNECT's parallel
                        // `Ring::initiate_connect` registration) collapse into one
                        // entry, since the per-peer index is keyed by transaction.
                        // Cross-peer rebinds (same tx forwarded to two peers in
                        // turn) leave a stale entry on the earlier peer until that
                        // peer disconnects or the sweep drops it, as documented in
                        // `LiveTransactionTracker::add_transaction`.
                        let tx = *msg.id();
                        // Do not register unrelated peers receiving a
                        // fire-and-forget `ConnectMsg::Rejected` in
                        // `live_tx_tracker`: we never await a reply from them,
                        // and registering them would let their disconnect
                        // orphan a live client CONNECT or active relay driver
                        // sharing `tx` (#6512).
                        if should_track_live_tx_for_outbound(&msg)
                            && state.pending_op_results.contains_key(&tx)
                        {
                            self.bridge
                                .op_manager
                                .ring
                                .live_tx_tracker
                                .add_transaction(target_addr, tx);
                        }
                        EventResult::Event(
                            ConnEvent::OutboundMessageWithTarget { target_addr, msg }.into(),
                        )
                    }
                    None => EventResult::Event(ConnEvent::InboundMessage(msg.into()).into()),
                }
            }
            None => {
                EventResult::Event(ConnEvent::ClosedChannel(ChannelCloseReason::OpExecution).into())
            }
        }
    }

    fn handle_bridge_msg(&self, msg: Option<P2pBridgeEvent>) -> EventResult {
        match msg {
            Some(P2pBridgeEvent::Message(target, msg)) => {
                // Use OutboundMessageWithTarget to preserve the target address from
                // P2pBridge::send(). This is critical for NAT scenarios where
                // the address in the message differs from the actual transport address.
                // The target.socket_addr() contains the address that was used to look up
                // the peer in P2pBridge::send(), which is the correct transport address.
                if let Some(target_addr) = target.socket_addr() {
                    EventResult::Event(
                        ConnEvent::OutboundMessageWithTarget {
                            target_addr,
                            msg: *msg,
                        }
                        .into(),
                    )
                } else {
                    // Fall back to OutboundMessage if no explicit address
                    // (shouldn't happen in normal operation)
                    tracing::warn!(
                        tx = %msg.id(),
                        target_pub_key = %target.pub_key(),
                        "handle_bridge_msg: target has no socket address, falling back to msg.target()"
                    );
                    EventResult::Event(ConnEvent::OutboundMessage(*msg).into())
                }
            }
            Some(P2pBridgeEvent::NodeAction(action)) => {
                EventResult::Event(ConnEvent::NodeAction(action).into())
            }
            Some(P2pBridgeEvent::StreamSend {
                target_addr,
                stream_id,
                data,
                metadata,
                completion_tx,
                progress,
                stream_kind,
            }) => EventResult::Event(
                ConnEvent::StreamSend {
                    target_addr,
                    stream_id,
                    data,
                    metadata,
                    completion_tx,
                    progress,
                    stream_kind,
                }
                .into(),
            ),
            Some(P2pBridgeEvent::PipeStream {
                target_addr,
                outbound_stream_id,
                inbound_handle,
                metadata,
                progress,
                stream_kind,
            }) => EventResult::Event(
                ConnEvent::PipeStream {
                    target_addr,
                    outbound_stream_id,
                    inbound_handle,
                    metadata,
                    progress,
                    stream_kind,
                }
                .into(),
            ),
            None => EventResult::Event(ConnEvent::ClosedChannel(ChannelCloseReason::Bridge).into()),
        }
    }

    fn handle_node_controller_msg(&self, msg: Option<NodeEvent>) -> EventResult {
        match msg {
            Some(msg) => EventResult::Event(ConnEvent::NodeAction(msg).into()),
            None => {
                EventResult::Event(ConnEvent::ClosedChannel(ChannelCloseReason::Controller).into())
            }
        }
    }

    // Removed handle_handshake_msg as it's integrated into wait_for_event

    fn handle_client_transaction_subscription(
        &self,
        event_id: Result<(ClientId, WaitingTransaction), anyhow::Error>,
        state: &mut EventListenerState,
    ) -> EventResult {
        let Ok((client_id, transaction)) = event_id.inspect_err(|e| {
            tracing::error!("Error while receiving client transaction result: {:?}", e);
        }) else {
            return EventResult::Continue;
        };
        record_client_transaction_subscription(state, client_id, transaction, Instant::now());
        EventResult::Continue
    }

    fn handle_executor_transaction(&self, id: Result<Transaction, anyhow::Error>) -> EventResult {
        if let Err(err) = id {
            tracing::error!("Error while receiving transaction from executor: {:?}", err);
        }
        EventResult::Continue
    }
}

pub(super) fn record_client_transaction_subscription(
    state: &mut EventListenerState,
    client_id: ClientId,
    transaction: WaitingTransaction,
    now: Instant,
) {
    static TX_TO_CLIENT_EVICTIONS: std::sync::atomic::AtomicU64 =
        std::sync::atomic::AtomicU64::new(0);
    static CLIENT_WAITING_CONTRACT_EVICTIONS: std::sync::atomic::AtomicU64 =
        std::sync::atomic::AtomicU64::new(0);
    static CLIENT_WAITING_PER_CONTRACT_EVICTIONS: std::sync::atomic::AtomicU64 =
        std::sync::atomic::AtomicU64::new(0);

    match transaction {
        WaitingTransaction::Transaction(tx) => {
            tracing::debug!(%tx, %client_id, "Subscribing client to transaction results");
            let (inserted, total_waiting) =
                if let Some((clients, _)) = state.tx_to_client.get_mut(&tx) {
                    let inserted = clients.insert(client_id);
                    (inserted, clients.len())
                } else {
                    if let Some((evicted_tx, _)) = state
                        .tx_to_client
                        .push(tx, (HashSet::from_iter([client_id]), now))
                    {
                        if evicted_tx != tx {
                            let total = TX_TO_CLIENT_EVICTIONS
                                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                                + 1;
                            if total == 1 || total.is_power_of_two() {
                                tracing::info!(
                                    evictions_at_cap = total,
                                    cap = MAX_CLIENT_WAITER_ENTRIES,
                                    "tx_to_client hit capacity; evicted LRU transaction"
                                );
                            }
                        }
                    }
                    (true, 1)
                };
            tracing::debug!(
                "tx_to_client: tx={} client={} inserted={} total_waiting_clients={}",
                tx,
                client_id,
                inserted,
                total_waiting
            );
        }
        WaitingTransaction::Subscription { contract_key } => {
            tracing::debug!(%client_id, %contract_key, "Client waiting for subscription");
            if let Some(clients) = state.client_waiting_transaction.get_mut(&contract_key) {
                if !clients.contains_key(&client_id)
                    && clients.len() >= MAX_WAITING_CLIENTS_PER_CONTRACT
                {
                    clients.retain(|_, ts| now.saturating_duration_since(*ts) < REPLY_SOURCES_IDLE);
                    if clients.len() >= MAX_WAITING_CLIENTS_PER_CONTRACT {
                        if let Some(oldest_client) = clients
                            .iter()
                            .min_by_key(|(cid, ts)| (**ts, **cid))
                            .map(|(cid, _)| *cid)
                        {
                            clients.remove(&oldest_client);
                            let total = CLIENT_WAITING_PER_CONTRACT_EVICTIONS
                                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                                + 1;
                            if total == 1 || total.is_power_of_two() {
                                tracing::info!(
                                    evictions_at_cap = total,
                                    cap = MAX_WAITING_CLIENTS_PER_CONTRACT,
                                    "client_waiting_transaction hit per-contract client cap; evicted oldest client"
                                );
                            }
                        }
                    }
                }
                clients.insert(client_id, now);
            } else if let Some((evicted_contract, _)) = state
                .client_waiting_transaction
                .push(contract_key, HashMap::from_iter([(client_id, now)]))
            {
                if evicted_contract != contract_key {
                    let total = CLIENT_WAITING_CONTRACT_EVICTIONS
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                        + 1;
                    if total == 1 || total.is_power_of_two() {
                        tracing::info!(
                            evictions_at_cap = total,
                            cap = MAX_CLIENT_WAITER_ENTRIES,
                            "client_waiting_transaction hit contract cap; evicted LRU contract"
                        );
                    }
                }
            }
        }
    }
}

/// Drops orphaned `tx_to_client` entries (idle past [`REPLY_SOURCES_IDLE`] with
/// no live waiter in `pending_op_results`) and expired per-client entries in
/// `client_waiting_transaction`, removing contracts whose client maps empty out.
/// Reuses `REPLY_SOURCES_IDLE` (120s, > 60s `OPERATION_TTL`) so no in-flight
/// local client transaction or standalone subscribe can be swept prematurely.
pub(super) fn sweep_client_waiters(state: &mut EventListenerState, now: Instant) {
    let EventListenerState {
        pending_op_results,
        tx_to_client,
        client_waiting_transaction,
        ..
    } = state;

    let expired_txs: Vec<Transaction> = tx_to_client
        .iter()
        .filter(|(tx, (_, inserted_at))| {
            !pending_op_results.contains_key(*tx)
                && now.saturating_duration_since(*inserted_at) >= REPLY_SOURCES_IDLE
        })
        .map(|(tx, _)| *tx)
        .collect();
    for tx in expired_txs {
        tx_to_client.pop(&tx);
    }

    let mut emptied_contracts = Vec::new();
    for (contract_id, clients) in client_waiting_transaction.iter_mut() {
        clients.retain(|_, ts| now.saturating_duration_since(*ts) < REPLY_SOURCES_IDLE);
        if clients.is_empty() {
            emptied_contracts.push(*contract_id);
        }
    }
    for contract_id in emptied_contracts {
        client_waiting_transaction.pop(&contract_id);
    }
}

/// The waiting driver `msg` from `source` is passed to, if any.
///
/// A reply from a remote peer reaches the driver only if this node sent a
/// request for the transaction to that peer ([`ReplySources`]). One message also
/// comes from the other side: a joiner reports an acceptor it could not reach
/// (`ConnectMsg::ConnectFailed`) along the path its request came, so a relay's
/// driver takes that from `connect_upstream`, the peer that sent this node the
/// CONNECT request (`None`: this node is not relaying the transaction).
/// Anything else for the transaction is handled as if no driver were waiting. A
/// message with no source was produced by this node; a transaction no request
/// was recorded for is not checked.
///
/// Every driver waits on a transaction of its own operation, so only messages of
/// that operation are passed on. To a GET, PUT or SUBSCRIBE driver any other
/// message is an answer that does not fit its request, which ends the attempt.
pub(super) fn waiter_for_message(
    state: &EventListenerState,
    msg: &NetMessage,
    source: Option<SocketAddr>,
    connect_upstream: Option<SocketAddr>,
) -> Option<Sender<WaiterReply>> {
    let tx = msg.id();
    let sender = state.pending_op_results.get(tx)?;
    if !operation_matches_transaction(msg) {
        tracing::debug!(
            %tx,
            ?source,
            tx_type = ?tx.transaction_type(),
            %msg,
            "Message for a waiting transaction of another operation; not passed \
             to the waiting driver"
        );
        return None;
    }
    if let (Some(source), Some(sources)) = (source, state.reply_sources.get(tx)) {
        let from_upstream = is_connect_failed(msg) && connect_upstream == Some(source);
        if !from_upstream && !sources.contains(&source) {
            tracing::debug!(
                %tx,
                %source,
                "Message for a waiting transaction from a peer no request for it \
                 was sent to; not passed to the waiting driver"
            );
            return None;
        }
    }
    Some(sender.clone())
}

/// Whether `msg` belongs to the operation its transaction id was made for.
fn operation_matches_transaction(msg: &NetMessage) -> bool {
    match operation_of(msg) {
        Some(operation) => msg.id().transaction_type() == operation,
        // `Aborted` carries nothing but the transaction; the others belong to
        // no transaction.
        None => matches!(msg, NetMessage::V1(NetMessageV1::Aborted(_))),
    }
}

/// The operation `msg` is part of, or `None` if it is part of none.
fn operation_of(msg: &NetMessage) -> Option<TransactionType> {
    let NetMessage::V1(v1) = msg;
    match v1 {
        NetMessageV1::Connect(_) => Some(TransactionType::Connect),
        NetMessageV1::Put(_) => Some(TransactionType::Put),
        NetMessageV1::Get(_) => Some(TransactionType::Get),
        NetMessageV1::Subscribe(_) => Some(TransactionType::Subscribe),
        NetMessageV1::Update(_) => Some(TransactionType::Update),
        NetMessageV1::Aborted(_)
        | NetMessageV1::NeighborHosting { .. }
        | NetMessageV1::InterestSync { .. }
        | NetMessageV1::ReadyState { .. }
        | NetMessageV1::SubscribeHint(_) => None,
    }
}

/// Why a message from a remote peer is not handled.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum InboundRefusal {
    /// Its transaction id was made for another operation. No release sends
    /// such a message.
    OtherOperation,
    /// It asks this node to start a driver for a transaction that a driver
    /// here is already waiting on.
    DriverWaiting,
}

/// Whether `msg`, received from a remote peer, must not be handled.
///
/// A transaction belongs to one operation and has at most one driver at a time.
/// This is where inbound messages are checked for both.
fn inbound_refusal(state: &EventListenerState, msg: &NetMessage) -> Option<InboundRefusal> {
    let tx = msg.id();
    if operation_of(msg).is_some_and(|operation| operation != tx.transaction_type()) {
        return Some(InboundRefusal::OtherOperation);
    }
    let waiting = state
        .pending_op_results
        .get(tx)
        .is_some_and(|waiter| !waiter.is_closed());
    (waiting && starts_releasing_driver(msg)).then_some(InboundRefusal::DriverWaiting)
}

/// Whether handling `msg` starts a driver that manages the transaction's waiter
/// slot, or (`GetMsg::FetchCode`) one that shares the relay drivers' duplicate
/// check. `ConnectMsg::Request` is not included: it has its own duplicate check
/// where it is dispatched (#6512).
fn starts_releasing_driver(msg: &NetMessage) -> bool {
    let NetMessage::V1(v1) = msg;
    match v1 {
        NetMessageV1::Connect(_) => false,
        NetMessageV1::Put(crate::operations::put::PutMsg::ProbeReconcile { .. }) => true,
        NetMessageV1::Put(_)
        | NetMessageV1::Get(_)
        | NetMessageV1::Subscribe(_)
        | NetMessageV1::Update(_)
        | NetMessageV1::Aborted(_)
        | NetMessageV1::NeighborHosting { .. }
        | NetMessageV1::InterestSync { .. }
        | NetMessageV1::ReadyState { .. }
        | NetMessageV1::SubscribeHint(_) => is_outbound_request_awaiting_reply(msg),
    }
}

/// Counts a message refused as [`InboundRefusal::OtherOperation`]. Logged in
/// release builds, rate-limited to powers of two, so that a release which sends
/// such messages by mistake can be diagnosed.
fn count_other_operation(msg: &NetMessage, source: SocketAddr) {
    static REFUSED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let refused_total = REFUSED.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
    if refused_total.is_power_of_two() {
        tracing::info!(
            tx = %msg.id(),
            tx_type = ?msg.id().transaction_type(),
            %msg,
            %source,
            refused_total,
            "Dropped a message whose transaction is of another operation"
        );
    }
}

/// Counts a request refused as [`InboundRefusal::DriverWaiting`] and answers it
/// as the relay drivers' own duplicate check does: SUBSCRIBE gets `NotFound`, so
/// a peer relaying in a loop can try elsewhere, GET and PUT get nothing.
fn refuse_duplicate_request(msg: &NetMessage, source: SocketAddr, op_manager: &Arc<OpManager>) {
    use crate::operations::{get, put, subscribe};
    use std::sync::atomic::Ordering;

    let NetMessage::V1(v1) = msg;
    match v1 {
        NetMessageV1::Get(_) => {
            get::op_ctx_task::RELAY_DEDUP_REJECTS.fetch_add(1, Ordering::Relaxed);
        }
        NetMessageV1::Put(put::PutMsg::RequestStreaming { .. }) => {
            put::op_ctx_task::RELAY_PUT_STREAMING_DEDUP_REJECTS.fetch_add(1, Ordering::Relaxed);
        }
        NetMessageV1::Put(_) => {
            put::op_ctx_task::RELAY_PUT_DEDUP_REJECTS.fetch_add(1, Ordering::Relaxed);
        }
        NetMessageV1::Subscribe(subscribe::SubscribeMsg::Request {
            id,
            instance_id,
            htl,
            ..
        }) => {
            subscribe::op_ctx_task::RELAY_SUBSCRIBE_DEDUP_REJECTS.fetch_add(1, Ordering::Relaxed);
            GlobalExecutor::spawn(subscribe::op_ctx_task::refuse_subscribe_request(
                op_manager.clone(),
                *id,
                *instance_id,
                *htl,
                source,
            ));
        }
        NetMessageV1::Subscribe(_)
        | NetMessageV1::Connect(_)
        | NetMessageV1::Update(_)
        | NetMessageV1::Aborted(_)
        | NetMessageV1::NeighborHosting { .. }
        | NetMessageV1::InterestSync { .. }
        | NetMessageV1::ReadyState { .. }
        | NetMessageV1::SubscribeHint(_) => {}
    }
}

fn is_connect_failed(msg: &NetMessage) -> bool {
    matches!(
        msg,
        NetMessage::V1(NetMessageV1::Connect(
            crate::operations::connect::ConnectMsg::ConnectFailed { .. }
        ))
    )
}

/// Records `target` as a peer a reply to `msg`'s transaction may come from,
/// when `msg` is a request that awaits a reply and a driver is waiting on the
/// transaction. Replies and other messages sent for the transaction (for
/// example an answer sent upstream) record nothing.
pub(super) fn record_request_target(
    state: &mut EventListenerState,
    msg: &NetMessage,
    target: SocketAddr,
    now: Instant,
) {
    let tx = *msg.id();
    if !is_outbound_request_awaiting_reply(msg) || !state.pending_op_results.contains_key(&tx) {
        return;
    }
    state
        .reply_sources
        .entry(tx)
        .or_insert_with(|| ReplySources::new(now))
        .record(target, now);
}

/// Drops the reply sources of transactions no driver is waiting on and no
/// request was sent for in the last [`REPLY_SOURCES_IDLE`].
pub(super) fn sweep_reply_sources(state: &mut EventListenerState, now: Instant) {
    let EventListenerState {
        pending_op_results,
        reply_sources,
        ..
    } = state;
    reply_sources.retain(|tx, sources| {
        pending_op_results.contains_key(tx)
            || now.saturating_duration_since(sources.idle_since()) < REPLY_SOURCES_IDLE
    });
}

/// Decide whether an `OpExecutionPayload`'s reply callback gets installed
/// into `pending_op_results[tx]`.
///
/// Extracted from `handle_op_execution` so the install decision is unit
/// testable without a full `P2pConnManager` (same pattern as
/// `fail_awaiting_connection`).
///
/// The driver task may have been cancelled between
/// `op_execution_sender.send()` and our processing of the
/// event — e.g. simulation teardown drops driver futures.
/// When the response receiver is dropped before we reach
/// here, the callback sender is closed; inserting it
/// would leak `pending_op_results` until the 60s sweep,
/// detectable as imbalance in #3100's regression guard
/// `test_pending_op_results_bounded`. Skipping the
/// insert keeps the HashMap bounded; the outbound
/// request still dispatches because the receiving
/// peer's view of the operation is independent of the
/// local driver's lifecycle.
pub(super) fn install_pending_op_callback(
    state: &mut EventListenerState,
    tx: Transaction,
    callback: Sender<WaiterReply>,
) {
    // INVARIANT: at most one LIVE waiter exists per tx per node.
    //
    // The live-incumbent branch below is only correct while that holds — it
    // refuses the newcomer, so a second *legitimate* waiter for the same tx
    // would be dropped rather than served. It holds today because
    // `RetryDriver` allocates a fresh channel per attempt
    // (`operations/op_ctx.rs:448`), and because sequential same-tx reuse drops
    // the previous receiver in the producer task before the next payload is
    // enqueued, so the incumbent is observed closed and replaced.
    //
    // `Transaction::NULL` is the one key that could collide by construction:
    // it is returned as `msg.id()` for NeighborHosting / InterestSync /
    // ReadyState / SubscribeHint. Those route via `network_bridge.send()`
    // rather than `op_execution_sender`, so this is latent rather than live —
    // but the consequence changed shape with this guard. Before, a NULL-keyed
    // collision was last-writer-wins; now the first live waiter sticks and
    // blocks every later one until the 60s sweep.
    debug_assert!(
        tx != *Transaction::NULL,
        "install_pending_op_callback called with Transaction::NULL: every NULL-keyed \
         op would share one slot, and the live-incumbent guard would block all but the first"
    );
    if callback.is_closed() {
        tracing::debug!(
            %tx,
            "handle_op_execution: callback already closed (driver cancelled before insert); skipping"
        );
    } else if state
        .pending_op_results
        .get(&tx)
        .is_some_and(|existing| !existing.is_closed())
    {
        // A LIVE waiter is already registered for this tx — never displace it.
        //
        // The `callback.is_closed()` guard above is NOT sufficient on its own.
        // Producers such as `send_local_loopback` / `send_fire_and_forget` build a
        // throwaway channel and drop its receiver, but the receiver is a NAMED binding
        // that only drops when the producer's poll finishes — while the event loop can
        // dequeue the payload inside that enqueue->drop window and observe
        // `is_closed() == false`. Inserting then drops the ORIGINATOR's sender, its
        // `recv()` yields `None` -> `OpError::NotificationError`, and the client is told
        // "failed notifying, channel closed" for an operation that actually succeeded
        // (the #4111 forbidden marker). Widens with event-loop starvation.
        tracing::debug!(
            %tx,
            "handle_op_execution: a live waiter is already registered for this tx; \
             not displacing it"
        );
        crate::config::GlobalTestMetrics::record_pending_op_skip();
    } else {
        state.pending_op_results.insert(tx, callback);
        crate::config::GlobalTestMetrics::record_pending_op_insert();
        crate::config::GlobalTestMetrics::record_pending_op_size(
            state.pending_op_results.len() as u64
        );
    }
}

/// Whether an outbound message sent to `target_addr` should register
/// `(target_addr, tx)` in `live_tx_tracker` when `pending_op_results` holds a
/// live waiter for `tx`.
///
/// `ConnectMsg::Rejected` is a fire-and-forget upstream refusal that never
/// awaits a reply from `target_addr`; registering it would let an unrelated
/// sibling branch or reflecting peer's disconnect orphan a live client CONNECT
/// or active relay driver (#6512). A SUBSCRIBE answer awaits no reply either.
fn should_track_live_tx_for_outbound(msg: &NetMessage) -> bool {
    !matches!(
        msg,
        NetMessage::V1(
            NetMessageV1::Connect(crate::operations::connect::ConnectMsg::Rejected { .. })
                | NetMessageV1::Subscribe(
                    crate::operations::subscribe::SubscribeMsg::Response { .. }
                )
        )
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dev_tool::Location;
    use crate::operations::connect::ConnectMsg;

    #[test]
    fn connect_rejected_outbound_does_not_track_live_tx() {
        let tx = Transaction::new::<ConnectMsg>();
        let rejected = NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Rejected {
            id: tx,
            desired_location: Location::new(0.5),
        }));
        assert!(
            !should_track_live_tx_for_outbound(&rejected),
            "ConnectMsg::Rejected must not register target in live_tx_tracker (#6512)"
        );

        let connect_failed = NetMessage::V1(NetMessageV1::Connect(ConnectMsg::ConnectFailed {
            id: tx,
            failed_acceptor_addr: "127.0.0.1:9000".parse().unwrap(),
        }));
        assert!(should_track_live_tx_for_outbound(&connect_failed));
    }

    #[test]
    fn subscribe_answer_does_not_track_live_tx() {
        use crate::operations::VisitedPeers;
        use crate::operations::subscribe::{SubscribeMsg, SubscribeMsgResult};

        let id = Transaction::new::<SubscribeMsg>();
        let instance_id = freenet_stdlib::prelude::ContractInstanceId::new([0x44; 32]);
        assert!(!should_track_live_tx_for_outbound(&NetMessage::from(
            SubscribeMsg::Response {
                id,
                instance_id,
                result: SubscribeMsgResult::NotFound,
                hop_count: 0,
            }
        )));
        assert!(should_track_live_tx_for_outbound(&NetMessage::from(
            SubscribeMsg::Request {
                id,
                instance_id,
                htl: 3,
                visited: VisitedPeers::new(&id),
                is_renewal: false,
            }
        )));
    }

    #[test]
    fn sweep_client_waiters_reclaims_orphaned_tx_and_expired_subscriptions() {
        let mut state = EventListenerState::new();
        let t0 = Instant::now();
        let orphaned_tx = Transaction::new::<ConnectMsg>();
        let live_tx = Transaction::new::<ConnectMsg>();
        let contract = freenet_stdlib::prelude::ContractInstanceId::new([0x33; 32]);

        let (live_sender, _live_rx) = tokio::sync::mpsc::channel(1);
        state.pending_op_results.insert(live_tx, live_sender);

        record_client_transaction_subscription(
            &mut state,
            ClientId(1),
            WaitingTransaction::Transaction(orphaned_tx),
            t0,
        );
        record_client_transaction_subscription(
            &mut state,
            ClientId(2),
            WaitingTransaction::Transaction(live_tx),
            t0,
        );
        record_client_transaction_subscription(
            &mut state,
            ClientId(10),
            WaitingTransaction::Subscription {
                contract_key: contract,
            },
            t0,
        );
        let t_mid = t0 + Duration::from_secs(60);
        record_client_transaction_subscription(
            &mut state,
            ClientId(11),
            WaitingTransaction::Subscription {
                contract_key: contract,
            },
            t_mid,
        );

        // Just before REPLY_SOURCES_IDLE: both orphaned_tx and ClientId(10) stay.
        sweep_client_waiters(&mut state, t0 + REPLY_SOURCES_IDLE - Duration::from_secs(1));
        assert!(state.tx_to_client.contains(&orphaned_tx));
        assert!(
            state
                .client_waiting_transaction
                .peek(&contract)
                .unwrap()
                .contains_key(&ClientId(10))
        );

        // At t0 + REPLY_SOURCES_IDLE: orphaned_tx and ClientId(10) expire;
        // live_tx (still in pending_op_results) and fresh ClientId(11) survive.
        let t_sweep = t0 + REPLY_SOURCES_IDLE;
        sweep_client_waiters(&mut state, t_sweep);
        assert!(!state.tx_to_client.contains(&orphaned_tx));
        assert!(state.tx_to_client.contains(&live_tx));
        {
            let clients = state.client_waiting_transaction.peek(&contract).unwrap();
            assert!(!clients.contains_key(&ClientId(10)));
            assert!(clients.contains_key(&ClientId(11)));
        }

        // Once live_tx completes and ClientId(11) ages past TTL, both shrink to 0.
        state.pending_op_results.remove(&live_tx);
        sweep_client_waiters(&mut state, t_mid + REPLY_SOURCES_IDLE);
        assert_eq!(state.tx_to_client.len(), 0);
        assert_eq!(state.client_waiting_transaction.len(), 0);
    }

    #[test]
    fn client_waiting_transaction_bounds_clients_per_contract_and_contracts() {
        let mut state = EventListenerState::new();
        let t0 = Instant::now();
        let hot = freenet_stdlib::prelude::ContractInstanceId::new([0x44; 32]);

        for i in 0..(MAX_WAITING_CLIENTS_PER_CONTRACT + 50) {
            record_client_transaction_subscription(
                &mut state,
                ClientId(i + 1),
                WaitingTransaction::Subscription { contract_key: hot },
                t0 + Duration::from_millis(i as u64),
            );
        }
        {
            let clients = state.client_waiting_transaction.peek(&hot).unwrap();
            assert_eq!(clients.len(), MAX_WAITING_CLIENTS_PER_CONTRACT);
            assert!(
                !clients.contains_key(&ClientId(1)),
                "oldest client must be evicted"
            );
            assert!(
                clients.contains_key(&ClientId(MAX_WAITING_CLIENTS_PER_CONTRACT + 50)),
                "newest client must be retained"
            );
        }

        // Refreshing an already-present client at capacity must not evict anyone.
        let refresh_client = ClientId(MAX_WAITING_CLIENTS_PER_CONTRACT + 50);
        record_client_transaction_subscription(
            &mut state,
            refresh_client,
            WaitingTransaction::Subscription { contract_key: hot },
            t0 + Duration::from_secs(1),
        );
        assert_eq!(
            state.client_waiting_transaction.peek(&hot).unwrap().len(),
            MAX_WAITING_CLIENTS_PER_CONTRACT
        );

        // After REPLY_SOURCES_IDLE, inserting one fresh client prunes all expired
        // clients first rather than evicting only one.
        let t_expired = t0 + Duration::from_secs(2) + REPLY_SOURCES_IDLE;
        record_client_transaction_subscription(
            &mut state,
            ClientId(99_999),
            WaitingTransaction::Subscription { contract_key: hot },
            t_expired,
        );
        assert_eq!(
            state.client_waiting_transaction.peek(&hot).unwrap().len(),
            1
        );

        // Contract-count cap on client_waiting_transaction.
        for i in 0..(MAX_CLIENT_WAITER_ENTRIES + 25) {
            let mut bytes = [0u8; 32];
            bytes[..8].copy_from_slice(&(i as u64).to_le_bytes());
            record_client_transaction_subscription(
                &mut state,
                ClientId(1),
                WaitingTransaction::Subscription {
                    contract_key: freenet_stdlib::prelude::ContractInstanceId::new(bytes),
                },
                t0,
            );
        }
        assert_eq!(
            state.client_waiting_transaction.len(),
            MAX_CLIENT_WAITER_ENTRIES
        );

        // Transaction-count cap on tx_to_client.
        for _ in 0..(MAX_CLIENT_WAITER_ENTRIES + 25) {
            record_client_transaction_subscription(
                &mut state,
                ClientId(1),
                WaitingTransaction::Transaction(Transaction::new::<ConnectMsg>()),
                t0,
            );
        }
        assert_eq!(state.tx_to_client.len(), MAX_CLIENT_WAITER_ENTRIES);
    }
}
