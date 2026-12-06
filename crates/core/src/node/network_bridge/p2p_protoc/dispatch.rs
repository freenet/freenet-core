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
                Ok(self.handle_executor_transaction(id, state))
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

        let span = tracing::info_span!(
            "process_network_message",
            transaction = %msg.id(),
            tx_type = %msg.id().transaction_type()
        );

        let pending_op_result = waiter_for_message(state, &msg, source_addr);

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
                        // teardown races) — registering with nothing to wake would
                        // leak a live_tx_tracker entry until the peer disconnects.
                        // Same-peer duplicates (e.g. CONNECT's parallel
                        // `Ring::initiate_connect` registration) are tolerated by
                        // `remove_finished_transaction`'s per-peer `retain`. Cross-
                        // peer rebinds (same tx forwarded to two peers in turn) leave
                        // a stale entry on the earlier peer until that peer
                        // disconnects — a known limitation documented in
                        // `LiveTransactionTracker::add_transaction`'s rustdoc.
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
                stream_kind,
            }) => EventResult::Event(
                ConnEvent::PipeStream {
                    target_addr,
                    outbound_stream_id,
                    inbound_handle,
                    metadata,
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
        match transaction {
            WaitingTransaction::Transaction(tx) => {
                tracing::debug!(%tx, %client_id, "Subscribing client to transaction results");
                let entry = state.tx_to_client.entry(tx).or_default();
                let inserted = entry.insert(client_id);
                tracing::debug!(
                    "tx_to_client: tx={} client={} inserted={} total_waiting_clients={}",
                    tx,
                    client_id,
                    inserted,
                    entry.len()
                );
            }
            WaitingTransaction::Subscription { contract_key } => {
                tracing::debug!(%client_id, %contract_key, "Client waiting for subscription");
                if let Some(clients) =
                    state
                        .client_waiting_transaction
                        .iter_mut()
                        .find_map(|(tx, clients)| {
                            if let WaitingTransaction::Subscription { contract_key: key } = tx {
                                return (key == &contract_key).then_some(clients);
                            }
                            None
                        })
                {
                    clients.insert(client_id);
                } else {
                    state.client_waiting_transaction.push((
                        WaitingTransaction::Subscription { contract_key },
                        HashSet::from_iter([client_id]),
                    ));
                }
            }
        }
        EventResult::Continue
    }

    fn handle_executor_transaction(
        &self,
        id: Result<Transaction, anyhow::Error>,
        state: &mut EventListenerState,
    ) -> EventResult {
        let Ok(id) = id.map_err(|err| {
            tracing::error!("Error while receiving transaction from executor: {:?}", err);
        }) else {
            return EventResult::Continue;
        };
        state.pending_from_executor.insert(id);
        EventResult::Continue
    }
}

/// The waiting driver `msg` from `source` is passed to, if any.
///
/// A reply from a remote peer reaches the driver only if this node sent a
/// request for the transaction to that peer ([`ReplySources`]). Anything else
/// for the transaction is handled as if no driver were waiting. A message with
/// no source was produced by this node; a transaction no request was recorded
/// for is not checked; nor is a message that does not answer a request this
/// node sent (see [`answers_a_sent_request`]).
pub(super) fn waiter_for_message(
    state: &EventListenerState,
    msg: &NetMessage,
    source: Option<SocketAddr>,
) -> Option<Sender<WaiterReply>> {
    let tx = msg.id();
    let sender = state.pending_op_results.get(tx)?;
    if !answers_a_sent_request(msg) {
        return Some(sender.clone());
    }
    if let (Some(source), Some(sources)) = (source, state.reply_sources.get(tx)) {
        if !sources.contains(&source) {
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

/// Whether `msg` comes back from a peer this node sent a request to. A
/// `ConnectMsg::ConnectFailed` does not: a joiner sends it upstream, along the
/// path its request came, to report an acceptor it could not reach, so it
/// reaches a relay's waiter from the peer that sent the relay the request.
fn answers_a_sent_request(msg: &NetMessage) -> bool {
    !matches!(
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
/// or active relay driver (#6512).
fn should_track_live_tx_for_outbound(msg: &NetMessage) -> bool {
    !matches!(
        msg,
        NetMessage::V1(NetMessageV1::Connect(
            crate::operations::connect::ConnectMsg::Rejected { .. }
        ))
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
}
