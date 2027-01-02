//! Per-transaction execution context for the driver model.
//!
//! Ships the `OpCtx` struct and its `send_and_await` round-trip
//! primitive. Each transaction is owned and driven by a single
//! task; state lives in task locals rather than the legacy
//! `OpManager.ops.*` DashMap.

use std::net::SocketAddr;

use tokio::sync::mpsc;

use crate::message::{MessageStats, NetMessage, Transaction};
use crate::node::{OpExecutionPayload, WaiterReply};
use crate::operations::OpError;

/// Per-transaction execution context for the driver model.
///
/// An `OpCtx` binds a single [`Transaction`] to the channel used to
/// drive its network round-trip through the event loop. The context
/// is [`Send`] but intentionally not [`Clone`].
pub(crate) struct OpCtx {
    tx: Transaction,
    op_execution_sender: mpsc::Sender<OpExecutionPayload>,
    /// See [`Self::reply_source`].
    reply_source: Option<SocketAddr>,
}

impl OpCtx {
    /// Construct a new context bound to `tx`.
    ///
    /// `pub(crate)` because the only legitimate constructors are
    /// [`crate::node::OpManager::op_ctx`] and the in-module tests.
    pub(crate) fn new(
        tx: Transaction,
        op_execution_sender: mpsc::Sender<OpExecutionPayload>,
    ) -> Self {
        Self {
            tx,
            op_execution_sender,
            reply_source: None,
        }
    }

    /// The peer that sent the reply last received through this context, if
    /// the event loop named it ([`WaiterReply::ReplyFrom`]: GET only).
    pub(crate) fn reply_source(&self) -> Option<SocketAddr> {
        self.reply_source
    }

    /// The transaction this context is bound to.
    ///
    /// Kept on the API for future per-tx inbox / `OpRegistry`
    /// lookups; current production callers hold the attempt tx in a
    /// local instead.
    #[allow(dead_code)]
    pub fn tx(&self) -> Transaction {
        self.tx
    }

    /// Send `msg` through the event loop and await a single reply
    /// keyed by the same [`Transaction`].
    ///
    /// # Single-use per [`Transaction`]
    ///
    /// The reply callback fires exactly once per tx because the
    /// `completed`/`under_progress` dedup sets suppress subsequent
    /// dispatches. A second call with the same tx will hang on
    /// `response_receiver.recv()`. Multi-attempt protocols (e.g.
    /// SUBSCRIBE's fallback to alternative peers) must allocate a
    /// fresh [`Transaction`] per attempt.
    ///
    /// # Deadlock risk
    ///
    /// `response_receiver.recv()` has no timeout. The reply side
    /// uses `try_send` so the pure-network-message handler cannot
    /// block; the remaining risk is on the caller side. Callers
    /// must guarantee the awaiting task is not the sole driver of
    /// completion, or wrap the await in an explicit timeout (see
    /// `.claude/rules/channel-safety.md`).
    ///
    /// # Where to call this
    ///
    /// Must be called from an op task (spawned via
    /// [`crate::config::GlobalExecutor::spawn`]), not from the main
    /// event loop. The internal `.send().await` on
    /// `op_execution_sender` is bounded and can block; spawned tasks
    /// are OK, event loops are not.
    ///
    /// # Set up state, then send
    ///
    /// All task-local state the reply handler will read (retry
    /// counters, visited-peer filters, pending sub-ops) must be
    /// initialized before calling this method.
    ///
    /// # Terminal reply, not success reply
    ///
    /// The returned [`NetMessage`] is whatever the pipeline produced
    /// when `is_operation_completed` flipped true, including
    /// non-success terminal states (e.g.
    /// `SubscribeMsg::Response::NotFound`). `Ok(reply)` does NOT
    /// imply protocol success — callers must inspect the reply.
    ///
    /// # Errors
    ///
    /// Returns [`OpError::NotificationError`] if the executor channel
    /// is closed (send failure) or the reply receiver is dropped
    /// (receiver hang-up).
    #[allow(dead_code)]
    pub async fn send_and_await(&mut self, msg: NetMessage) -> Result<NetMessage, OpError> {
        self.send_and_await_inner(msg, None).await
    }

    /// Like [`Self::send_and_await`] but dispatches the message directly to
    /// `target_addr` over the network instead of looping it back to the local
    /// event loop as an `InboundMessage`.
    ///
    /// This is the load-bearing variant for ops that need their first hop to
    /// reach a remote peer even when local processing of the same message
    /// would short-circuit. The motivating case is client-initiated SUBSCRIBE
    /// when the contract is already cached locally (#3838): looping the
    /// `Subscribe::Request` back through `process_message` hits the
    /// "originator has contract locally" branch and synthesizes a success
    /// reply without the gateway ever seeing the request, so the home node
    /// never learns we want updates. By emitting
    /// [`crate::node::network_bridge::p2p_protoc::ConnEvent::OutboundMessageWithTarget`]
    /// instead, the request reaches the home node and triggers
    /// `register_downstream_subscriber` there. The reply still flows back via
    /// the same `pending_op_results` callback registered by
    /// `handle_op_execution`.
    pub async fn send_to_and_await(
        &mut self,
        target_addr: SocketAddr,
        msg: NetMessage,
    ) -> Result<NetMessage, OpError> {
        self.send_and_await_inner(msg, Some(target_addr)).await
    }

    /// Fire-and-forget send: dispatch `msg` to `target_addr` over the network
    /// without awaiting a reply.
    ///
    /// The message flows through `handle_op_execution` as
    /// [`ConnEvent::OutboundMessageWithTarget`], the same path used by
    /// [`Self::send_to_and_await`]. The difference is that the response
    /// receiver is dropped immediately — the `pending_op_results` callback
    /// becomes reclaimable on the next periodic sweep (its receiver half is
    /// closed, so `Sender::is_closed()` returns `true`).
    ///
    /// # Cleanup of the `pending_op_results` entry
    ///
    /// Do **not** call `release_pending_op_slot` immediately after this
    /// method. `release_pending_op_slot` sends `TransactionCompleted` on
    /// the notification channel (higher priority than op_execution), so it
    /// can arrive at the event loop *before* `handle_op_execution` inserts
    /// the callback — making the cleanup a no-op. Instead, let the caller's
    /// subsequent `send_client_result` emit `TransactionCompleted`, which
    /// runs after `handle_op_execution` has processed the outbound message.
    ///
    /// Load-bearing primitive for UPDATE: applies the update locally
    /// and fires a `RequestUpdate` to a remote peer without waiting
    /// for acknowledgement.
    pub async fn send_fire_and_forget(
        &mut self,
        target_addr: SocketAddr,
        msg: NetMessage,
    ) -> Result<(), OpError> {
        debug_assert_eq!(
            msg.id(),
            &self.tx,
            "OpCtx::send_fire_and_forget: msg.id must match ctx.tx"
        );

        let (response_sender, response_receiver) = mpsc::channel::<WaiterReply>(1);
        // Drop the receiver BEFORE enqueuing so `install_pending_op_callback`
        // always observes `callback.is_closed() == true` and skips inserting a
        // stale slot into `pending_op_results`.
        drop(response_receiver);

        self.op_execution_sender
            .send((response_sender, msg, Some(target_addr)))
            .await
            .map_err(|_| OpError::NotificationError)
    }

    /// Fire-and-forget loopback: dispatch `msg` to the local event loop
    /// as an `InboundMessage` (target=None semantics) without awaiting
    /// a reply.
    ///
    /// Used by `relay_put_finalize_local` when the relay driver runs
    /// on the originator's own node (originator-loopback PUT).
    /// Sending a wire-bound `PutMsg::Response` to `own_addr` fails —
    /// there's no self-connection. Routing it through `InboundMessage`
    /// lands at `handle_pure_network_message_v1`'s PUT bypass and
    /// forwards to the originator's `pending_op_results` waiter via
    /// `try_forward_driver_reply`.
    pub async fn send_local_loopback(&mut self, msg: NetMessage) -> Result<(), OpError> {
        debug_assert_eq!(
            msg.id(),
            &self.tx,
            "OpCtx::send_local_loopback: msg.id must match ctx.tx"
        );

        let (response_sender, response_receiver) = mpsc::channel::<WaiterReply>(1);
        drop(response_receiver);

        self.op_execution_sender
            .send((response_sender, msg, None))
            .await
            .map_err(|_| OpError::NotificationError)
    }

    /// Dispatch `msg` to `target_addr` and return the reply receiver
    /// without awaiting the response.
    ///
    /// Callers that need to interleave the reply await with other work
    /// (e.g., driving a stream-fork piping path in parallel with the
    /// downstream request/reply round-trip) use this primitive so the
    /// `pending_op_results` waiter is installed BEFORE the caller
    /// kicks off side work. Installing the waiter first closes a race
    /// where a fast downstream reply would land on the event loop
    /// before `handle_op_execution` has inserted the callback —
    /// `try_forward_driver_reply` would then drop the reply as
    /// `OpNotPresent`.
    ///
    /// Await the returned receiver to get the terminal reply:
    ///
    /// ```ignore
    /// let mut rx = ctx.send_to_and_register_waiter(addr, msg).await?;
    /// // ... side work that must run in parallel ...
    /// match rx.recv().await {
    ///     Some(reply) => /* ... */,
    ///     None => /* channel closed — treat as infra error */,
    /// }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns [`OpError::NotificationError`] if the event-loop
    /// `op_execution_sender` channel is closed (receiver dropped —
    /// typically only happens during node shutdown). The caller
    /// should treat this as an infrastructure failure.
    pub async fn send_to_and_register_waiter(
        &mut self,
        target_addr: SocketAddr,
        msg: NetMessage,
    ) -> Result<mpsc::Receiver<WaiterReply>, OpError> {
        debug_assert_eq!(
            msg.id(),
            &self.tx,
            "OpCtx::send_to_and_register_waiter: msg.id must match ctx.tx"
        );

        let (response_sender, response_receiver) = mpsc::channel::<WaiterReply>(1);

        self.op_execution_sender
            .send((response_sender, msg, Some(target_addr)))
            .await
            .map_err(|_| OpError::NotificationError)?;

        Ok(response_receiver)
    }

    /// Dispatch `msg` and return a multi-reply receiver. Caller drains
    /// the receiver until its own completion predicate fires.
    ///
    /// Load-bearing primitive for ops with fan-in semantics:
    /// CONNECT sends a single Request and expects up to
    /// `target_connections` ConnectResponses over time as relay
    /// branches accept the joiner. `send_and_await` and
    /// `send_to_and_register_waiter` use a capacity-1 channel and
    /// cannot model fan-in.
    ///
    /// # When the bypass forwards multiple replies
    ///
    /// `node::try_forward_driver_reply` calls `try_send` on the
    /// stored callback. With a capacity > 1 channel, multiple inbound
    /// replies for the same tx land in the channel without dropping each
    /// other (capacity-1 callers would receive only the first because the
    /// receiver hangs up after `recv().await` resolves once and the second
    /// `try_send` fails as `Closed`). Bypass call sites that want
    /// multi-reply behaviour must opt in by NOT returning early after the
    /// first forward; the channel-side capacity governs how many concurrent
    /// replies can be buffered before `try_send` drops.
    ///
    /// # Cleanup
    ///
    /// The `pending_op_results` slot is NOT cleaned up by this primitive.
    /// Callers must call `OpManager::release_pending_op_slot(tx)` when the
    /// driver task exits, or the entry will live until the 60s sweep.
    ///
    /// # Errors
    ///
    /// Returns [`OpError::NotificationError`] if the event-loop
    /// `op_execution_sender` channel is closed (receiver dropped —
    /// typically only happens during node shutdown).
    #[allow(dead_code)]
    pub async fn send_and_collect_replies(
        &mut self,
        msg: NetMessage,
        capacity: usize,
    ) -> Result<mpsc::Receiver<WaiterReply>, OpError> {
        debug_assert_eq!(
            msg.id(),
            &self.tx,
            "OpCtx::send_and_collect_replies: msg.id must match ctx.tx"
        );
        debug_assert!(
            capacity >= 1,
            "OpCtx::send_and_collect_replies: capacity must be >= 1"
        );

        let (response_sender, response_receiver) = mpsc::channel::<WaiterReply>(capacity);

        self.op_execution_sender
            .send((response_sender, msg, None))
            .await
            .map_err(|_| OpError::NotificationError)?;

        Ok(response_receiver)
    }

    /// Like [`Self::send_and_collect_replies`] but dispatches to a specific
    /// target instead of looping back to the local event loop.
    ///
    /// CONNECT joiner sends Request to its first-hop gateway via this
    /// primitive: the request travels over the network, fans out through
    /// relays, and ConnectResponses bubble back along distinct paths to
    /// the joiner.
    pub async fn send_to_and_collect_replies(
        &mut self,
        target_addr: SocketAddr,
        msg: NetMessage,
        capacity: usize,
    ) -> Result<mpsc::Receiver<WaiterReply>, OpError> {
        debug_assert_eq!(
            msg.id(),
            &self.tx,
            "OpCtx::send_to_and_collect_replies: msg.id must match ctx.tx"
        );
        debug_assert!(
            capacity >= 1,
            "OpCtx::send_to_and_collect_replies: capacity must be >= 1"
        );

        let (response_sender, response_receiver) = mpsc::channel::<WaiterReply>(capacity);

        self.op_execution_sender
            .send((response_sender, msg, Some(target_addr)))
            .await
            .map_err(|_| OpError::NotificationError)?;

        Ok(response_receiver)
    }

    async fn send_and_await_inner(
        &mut self,
        msg: NetMessage,
        target_addr: Option<SocketAddr>,
    ) -> Result<NetMessage, OpError> {
        debug_assert_eq!(
            msg.id(),
            &self.tx,
            "OpCtx::send_and_await: msg.id must match ctx.tx"
        );

        let (response_sender, mut response_receiver) = mpsc::channel::<WaiterReply>(1);

        self.op_execution_sender
            .send((response_sender, msg, target_addr))
            .await
            .map_err(|_| OpError::NotificationError)?;

        self.recv_waiter_reply(&mut response_receiver).await
    }

    /// Await the next reply on a `pending_op_results[tx]` waiter channel.
    ///
    /// Single chokepoint: the `WaiterReply` enum forces every caller to
    /// handle the terminal `PeerDisconnected` signal the prune path
    /// delivers through the channel (#4313). On a `PeerDisconnected`
    /// item the awaited peer was pruned mid-flight, so the driver should
    /// advance to another route; a bare channel close with no terminal
    /// item is a genuine teardown and falls back to `NotificationError`.
    pub(crate) async fn recv_waiter_reply(
        &mut self,
        receiver: &mut mpsc::Receiver<WaiterReply>,
    ) -> Result<NetMessage, OpError> {
        self.reply_source = None;
        let item = receiver.recv().await;
        if let Some(WaiterReply::ReplyFrom { source, .. }) = &item {
            self.reply_source = Some(*source);
        }
        match item {
            Some(WaiterReply::Reply(reply) | WaiterReply::ReplyFrom { reply, .. }) => {
                // A mismatched reply tx would be a bug in the bypass
                // layer; catch it in debug builds.
                debug_assert_eq!(
                    reply.id(),
                    &self.tx,
                    "recv_waiter_reply: reply tx must match ctx.tx"
                );
                Ok(reply)
            }
            Some(WaiterReply::PeerDisconnected { peer }) => Err(OpError::PeerDisconnected { peer }),
            // Sent to relay CONNECT drivers only, which read their own channel.
            Some(WaiterReply::UpstreamConnectFailed { .. }) => Err(OpError::UnexpectedOpState),
            // Genuine teardown with no terminal signal (executor torn
            // down, callback dropped): pre-#4313 fallback.
            None => Err(OpError::NotificationError),
        }
    }
}

// ─────────────────────────────────────────────────────────────────
// Shared retry-loop driver.
//
// Encapsulates the tx-split + timeout + cleanup + classification
// boilerplate. Op-specific pieces are provided via `RetryDriver`.
// ─────────────────────────────────────────────────────────────────

use crate::config::OPERATION_TTL;
use crate::node::OpManager;

/// Whether a reply's contract key is the one the request was for.
///
/// Every driver's `classify`/`classify_reply` (and every relay that forwards
/// or credits a reply) must consult this before accepting a reply that
/// carries a contract key: a reply for any other contract is a failed
/// attempt, never a terminal success, and nothing may be keyed by it.
#[inline]
pub(crate) fn reply_key_matches_request(
    requested: &freenet_stdlib::prelude::ContractInstanceId,
    reply_key: &freenet_stdlib::prelude::ContractKey,
) -> bool {
    let matches = reply_key.id() == requested;
    #[cfg(any(test, feature = "testing"))]
    if !matches {
        crate::operations::reply_key_fault_injection::seam::note_refused(requested);
    }
    matches
}

/// [`reply_key_matches_request`] for a request that names the full contract
/// key (instance id and code hash), as a PUT does. A reply with the same
/// instance id but another code hash does not match. (`ContractKey`'s `==`
/// compares the instance id only, so the code hash is compared explicitly.)
#[inline]
pub(crate) fn reply_full_key_matches_request(
    requested: &freenet_stdlib::prelude::ContractKey,
    reply_key: &freenet_stdlib::prelude::ContractKey,
) -> bool {
    let matches =
        reply_key.id() == requested.id() && reply_key.code_hash() == requested.code_hash();
    #[cfg(any(test, feature = "testing"))]
    if !matches {
        crate::operations::reply_key_fault_injection::seam::note_refused(requested.id());
    }
    matches
}

/// What `classify` returns for each terminal reply.
#[allow(dead_code)] // Retry used by SUBSCRIBE; all variants needed for future ops
pub(crate) enum AttemptOutcome<T> {
    /// The reply is a terminal success. Carries the caller's domain value.
    Terminal(T),
    /// The peer couldn't help but we should retry (e.g., NotFound).
    Retry,
    /// A reply that is no answer to the request (e.g. a `Found` without state,
    /// or a variant meant for another exchange). The attempt failed: the hop
    /// it was forwarded to, if any, is labelled `WrongReply` and the next peer
    /// is tried.
    Unexpected,
}

/// What `advance` returns.
pub(crate) enum AdvanceOutcome {
    /// Retry with the next peer.
    Next,
    /// All peers exhausted.
    Exhausted,
}

/// Terminal outcome of the shared retry loop.
#[allow(dead_code)] // InfraError used when send_and_await returns Err inside the loop
pub(crate) enum RetryLoopOutcome<T> {
    /// A terminal reply was classified successfully.
    Done(T),
    /// All peers exhausted after retries. Carries a human-readable cause.
    Exhausted(String),
    /// Infrastructure error (executor channel closed, etc.).
    InfraError(OpError),
}

/// Op-specific behaviour for the shared retry loop.
///
/// Implementors hold their own routing state (tried peers, retry
/// counters, etc.) as fields, avoiding the borrow-conflict that
/// closure-based APIs would hit when `build_request` reads state
/// that `advance` mutates.
pub(crate) trait RetryDriver {
    /// The domain value extracted from a successful terminal reply.
    type Terminal;

    /// Allocate a fresh `Transaction` for retry attempts.
    fn new_attempt_tx(&mut self) -> Transaction;

    /// Construct the wire message for this attempt.
    fn build_request(&mut self, attempt_tx: Transaction) -> NetMessage;

    /// Classify a terminal reply from the network.
    fn classify(&mut self, reply: NetMessage) -> AttemptOutcome<Self::Terminal>;

    /// Pick the next peer or signal exhaustion.
    fn advance(&mut self) -> AdvanceOutcome;

    /// Called when a local callback drop is about to be retried on the same
    /// peer, which does not go through [`advance`](Self::advance). Return
    /// `false` when the driver's own budget no longer allows another attempt;
    /// the loop then exhausts. Default: always allow (GET / SUBSCRIBE).
    fn on_infra_retry(&mut self) -> bool {
        true
    }

    /// Per-attempt wall-clock timeout. Defaults to [`OPERATION_TTL`].
    ///
    /// PUT overrides this to scale with payload size: large streaming
    /// payloads need significantly longer than `OPERATION_TTL` to
    /// complete a single attempt, otherwise the retry loop fires
    /// while the original streaming op is still in flight (#4001).
    fn attempt_timeout(&self) -> std::time::Duration {
        OPERATION_TTL
    }

    /// Resolves when the operation should end now rather than wait for the
    /// attempt in flight: the loop then calls [`Self::on_given_up`] and
    /// exhausts, blaming no hop. Asked anew for each non-streaming attempt;
    /// the future is dropped when the attempt ends, so what must outlive the
    /// attempt belongs in the driver. Default: never (a client GET on a node
    /// with no connection overrides it, #4166).
    fn give_up(&mut self) -> futures::future::BoxFuture<'_, ()> {
        Box::pin(std::future::pending())
    }

    /// Called when [`Self::give_up`] ended the operation. Default: ignore.
    fn on_given_up(&mut self) {}

    /// Whether a timed-out attempt is blamed on its hop. `false` for an
    /// attempt whose timeout this driver cut short for its own reasons, so a
    /// hop is not recorded as failing for a deadline it was never given
    /// (GET after a lost-route wait, #6637). Asked once per attempt, with
    /// the timeout the attempt was given.
    fn blames_timed_out_hop(&self, _attempt_timeout: std::time::Duration) -> bool {
        true
    }

    /// Hard ceiling for one streaming attempt (the `StreamCeiling` timeout).
    /// Defaults to [`crate::operations::STREAMING_ATTEMPT_TIMEOUT_CAP`]. A
    /// driver whose retries share one wall-clock budget (PUT) returns what is
    /// left of it, so a later attempt cannot run a full cap past the first
    /// (freenet-git#53). Unused when `stream_progress()` is `None`.
    fn streaming_attempt_ceiling(&self) -> std::time::Duration {
        crate::operations::STREAMING_ATTEMPT_TIMEOUT_CAP
    }

    /// Optional per-attempt stream-progress liveness for streaming PUTs (#4001).
    ///
    /// Defaults to `None`: GET / SUBSCRIBE and non-streaming drivers use the
    /// fixed [`Self::attempt_timeout`] path unchanged. When `Some`, the retry
    /// loop replaces the fixed per-attempt deadline with a stream-inactivity
    /// timeout driven by the returned [`StreamProgress`] (Notify + atomic
    /// tiebreak) bounded by the hard
    /// [`crate::operations::STREAMING_ATTEMPT_TIMEOUT_CAP`] ceiling. PUT
    /// overrides this only for streaming-eligible payloads. The seam is
    /// additive: a later GET/SUBSCRIBE PR can plug into the same default.
    fn stream_progress(&self) -> Option<crate::operations::stream_progress::StreamProgress> {
        None
    }

    /// The recorder that labels this driver's non-success attempts for the
    /// router's failure-probability model (#5657).
    ///
    /// Defaults to `None` (record nothing). When `Some`, [`drive_retry_loop`]
    /// reports every attempt that ended without a terminal reply to it,
    /// attributed to the peer the loopback relay ACTUALLY forwarded the attempt
    /// to (see [`crate::operations::route_attempt::AttemptHopRegistry`]):
    /// a timeout or a dropped connection as a failure, and a
    /// [`AttemptOutcome::Retry`] reply as a `NotFound`.
    fn attempt_recorder(
        &mut self,
    ) -> Option<&mut crate::operations::route_attempt::RouteAttemptRecorder> {
        None
    }

    /// Called when an attempt classified [`AttemptOutcome::Terminal`], with the
    /// peer that attempt was actually forwarded to (`None` when the loopback
    /// relay did not forward it, e.g. the reply was produced locally). Lets the
    /// driver attribute its terminal success event to the real hop rather than
    /// its own `current_target` guess. Default: ignore.
    fn on_terminal_hop(&mut self, _hop: Option<crate::ring::PeerKeyLocation>) {}

    /// Called when an attempt was answered [`AttemptOutcome::Retry`] (a
    /// `NotFound`) or [`AttemptOutcome::Unexpected`], with the peer that
    /// attempt was actually forwarded to
    /// (`None` when none was recorded), before `advance()`. A driver may avoid
    /// that peer as a later attempt's FIRST hop (see
    /// [`Self::first_hop_exclusions`]), and nowhere else: a relay also answers
    /// `NotFound` when its own downstream send failed or its connection
    /// dropped, so the peer may still be the only route to a host. The loop's
    /// own timeouts and disconnects are not reported here. Default: ignore.
    fn on_not_found_hop(&mut self, _hop: Option<&crate::ring::PeerKeyLocation>) {}

    /// How the router labels the attempt that just ended in
    /// [`AttemptOutcome::Retry`]. Defaults to `NotFound`; a driver whose
    /// `classify` saw a reply for a different contract than the one requested
    /// returns `WrongReply`, a definite failure for the peer that sent it, and
    /// PUT returns `Timeout` for a hop its loopback relay reports as silent.
    /// Called once per `Retry`, after [`Self::on_not_found_hop`]. Also called,
    /// and ignored, for an [`AttemptOutcome::Unexpected`], which is always
    /// `WrongReply`.
    fn retry_failure_label(&mut self) -> crate::operations::route_attempt::AttemptFailure {
        crate::operations::route_attempt::AttemptFailure::NotFound
    }

    /// Called once per attempt, before its outcome is handled, with the peer
    /// the attempt was actually forwarded to (`None` when none was recorded).
    /// Not called for an attempt that ends in a local infra retry (a callback
    /// dropped on this node, retried on the same peer without spending the
    /// retry budget): no verdict came from the peer. Default: ignore.
    fn on_attempt_hop(&mut self, _hop: Option<&crate::ring::PeerKeyLocation>) {}

    /// Called before [`Self::on_attempt_hop`] with the peer an attempt went to
    /// first, when that peer was silent for so long that the loopback relay
    /// also asked another, whose answer then ended the attempt. The first did
    /// not have a full attempt, so this is not a verdict on what it holds.
    /// Only GET attempts are hedged. Default: ignore.
    fn on_hop_passed_over(&mut self, _hop: &crate::ring::PeerKeyLocation) {}

    /// Called when the connection to the peer the attempt was forwarded to
    /// dropped before any reply (`OpError::PeerDisconnected` for that hop),
    /// before `advance()`. Unlike a timeout, this tells the driver the
    /// request did not get a verdict from that peer, so the forward is known
    /// not to have completed. Default: ignore.
    fn on_attempt_peer_disconnected(&mut self, _hop: &crate::ring::PeerKeyLocation) {}

    /// Called on a timed-out attempt with the hop the router blames, i.e. only
    /// when that hop had its share of the attempt budget, before `advance()`.
    /// A timeout stays ambiguous for delivery (the hop may have applied the
    /// request and only the reply was lost), so implementations must not treat
    /// it as undelivered. Default: ignore.
    fn on_attempt_timed_out(&mut self, _hop: Option<&crate::ring::PeerKeyLocation>) {}

    /// Peers the originator-loopback relay should not pick as this attempt's
    /// first hop, handed to it through
    /// [`crate::operations::route_attempt::AttemptHopRegistry`] and applied to
    /// that one pick only. They are never put in the request's visited bloom,
    /// so relays further along may still route through them. Default: none.
    fn first_hop_exclusions(&self) -> Vec<std::net::SocketAddr> {
        Vec::new()
    }

    /// The peer the originator-loopback relay should use as this attempt's
    /// first hop instead of its own ranking, handed over the same way as
    /// [`Self::first_hop_exclusions`]. The relay honours it only while that
    /// peer is still one of its routing candidates, and otherwise picks as
    /// usual. Default: none.
    fn first_hop_pin(&self) -> Option<std::net::SocketAddr> {
        None
    }
}

/// Report one non-terminal attempt outcome to the driver's recorder, if any.
/// The ONLY place [`drive_retry_loop`] labels an attempt; every non-terminal
/// resolution arm calls it.
fn record_attempt_failure<D: RetryDriver>(
    driver: &mut D,
    hop: Option<crate::ring::PeerKeyLocation>,
    failure: crate::operations::route_attempt::AttemptFailure,
) {
    if let Some(recorder) = driver.attempt_recorder() {
        recorder.record_attempt(hop.as_ref(), failure, true);
    }
}

/// Maximum cheap, fast retries of a `NotificationError` (local callback
/// dropped without a reply) on the same peer before falling through to
/// peer advancement.
///
/// `NotificationError` from `send_and_await` has two sources. First,
/// `op_execution_sender.send()` fails — receiver dropped (genuine
/// shutdown, will keep failing). Second, `response_receiver.recv()`
/// returns `None` — the event loop received the request but dropped
/// the callback without a reply, which is a transient startup-window
/// race (a freshly-booted gateway whose downstream handler isn't
/// ready yet for the first streaming PUT). The second case recovers
/// within milliseconds; the first will exhaust the budget and
/// surface promptly. Both are decoupled from "is the chosen peer
/// slow/dead", so they MUST NOT count against the per-driver
/// peer-advancement cap (which exists to bound wall-clock budget
/// against slow transport-stall timeouts — freenet-git#53).
///
/// 3 retries with cumulative jittered delay under 300 ms adds
/// negligible wall-clock vs a single `STREAMING_ATTEMPT_TIMEOUT_CAP`
/// (600 s) and stays well under any WS-client per-attempt patience.
const MAX_INFRA_RETRIES: usize = 3;

/// Why an attempt ended without a terminal reply.
///
/// [`drive_retry_loop`] treats all three the same way (advance to the next
/// peer), but they carry very different diagnostic meaning AND very different
/// effective budgets, so the shared `outcome="timeout"` warning must name which
/// one fired. [`RetryDriver::attempt_timeout`] bounds only [`Self::Deadline`];
/// the streaming path never enforces it.
///
/// Concretely, issue #4912 reported a gateway PUT logging `timeout_secs=117`.
/// Measured from the attempt's own start (`PUT relay: processing Request` at
/// 15:35:20.894 to `attempt timed out` at 15:35:50.895) that attempt ran
/// 30.001 s, because the [`STREAM_OP_INACTIVITY_TIMEOUT`] stall check (30 s
/// at the time; widened by #5432) is
/// what abandoned it. The client-visible span was ~150 s, but the extra ~120 s
/// was queue starvation BEFORE the attempt began, not attempt time. Reporting
/// a 117 s budget described neither number.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TimeoutCause {
    /// The fixed per-attempt deadline ([`RetryDriver::attempt_timeout`])
    /// elapsed — the non-streaming GET / SUBSCRIBE / PUT path.
    Deadline,
    /// Streaming PUT: no fragment arrived for a whole
    /// [`STREAM_OP_INACTIVITY_TIMEOUT`] window (a confirmed stall).
    StreamStall,
    /// Streaming PUT: the hard [`STREAMING_ATTEMPT_TIMEOUT_CAP`] ceiling was
    /// reached while fragments were still dribbling in.
    StreamCeiling,
}

impl TimeoutCause {
    /// Stable, greppable label for the `timeout_kind` log field.
    ///
    /// These strings are an operator-facing interface (log filters, dashboard
    /// queries). Treat a rename as a breaking change; the values are pinned by
    /// `attempt_timeout_budget_matches_the_condition_that_fired`.
    pub(crate) fn label(self) -> &'static str {
        // Exhaustive on purpose: a catch-all would silently give a future
        // variant the wrong label, which is the class of bug this whole type
        // exists to prevent (and the codebase bans wildcard arms in
        // classification code for exactly that reason).
        match self {
            Self::Deadline => "attempt_deadline",
            Self::StreamStall => "stream_stall",
            Self::StreamCeiling => "stream_ceiling",
        }
    }

    /// The configured bound that governed this attempt.
    ///
    /// This is the RULE that fired, not a measurement of how long the attempt
    /// ran. Only [`Self::Deadline`] is bounded by the driver's
    /// `attempt_timeout`; the two streaming variants are bounded by their own
    /// constants. Logging `attempt_timeout` for those is what made #4912 hard
    /// to read — pair this with [`Self::label`] so a reader can tell which
    /// bound the number refers to.
    fn budget(
        self,
        attempt_timeout: std::time::Duration,
        stream_ceiling: std::time::Duration,
    ) -> std::time::Duration {
        match self {
            Self::Deadline => attempt_timeout,
            Self::StreamStall => crate::operations::stream_progress::STREAM_OP_INACTIVITY_TIMEOUT,
            Self::StreamCeiling => stream_ceiling,
        }
    }
}

/// Await a single streaming attempt under a stream-inactivity timeout (#4001).
///
/// Returns `Ok(reply)` when the terminal reply arrives, and the specific
/// [`TimeoutCause`] variant when the attempt is abandoned (no fragment for
/// [`STREAM_OP_INACTIVITY_TIMEOUT`], or the hard
/// [`STREAMING_ATTEMPT_TIMEOUT_CAP`] ceiling is reached). Both abandon paths
/// map to the shared `outcome="timeout"` advance arm in [`drive_retry_loop`],
/// which reports the variant so the log names the condition that really fired.
///
/// The three concurrent arms:
/// 1. **Terminal reply** — `ctx.send_and_await(request)`; identical to the
///    non-streaming path's awaited future, just not wrapped in a fixed timeout.
/// 2. **Inactivity loop** — wakes on each `Notify` ping and, on each inactivity
///    sleep expiry, re-reads `last_progress` via the atomic; only declares a
///    stall when the atomic CONFIRMS no fragment landed in the race window
///    (the tiebreak that closes the `Notify` lost-wakeup gap).
/// 3. **Hard ceiling** — a sibling [`STREAMING_ATTEMPT_TIMEOUT_CAP`] sleep,
///    OUTSIDE the inactivity loop, so a stream that keeps dribbling fragments
///    forever still can't hold the driver hostage indefinitely.
///
/// All sleeps go through the driver's `TimeSource` (via [`StreamProgress`]) so
/// the path is VirtualTime-correct under DST — `tokio::time::sleep`/`timeout`
/// would not advance under VirtualTime.
async fn await_streaming_attempt(
    ctx: &mut OpCtx,
    request: NetMessage,
    progress: &crate::operations::stream_progress::StreamProgress,
    ceiling: std::time::Duration,
) -> Result<Result<NetMessage, OpError>, TimeoutCause> {
    use crate::operations::stream_progress::STREAM_OP_INACTIVITY_TIMEOUT;

    // A streaming attempt is live by its own rule (no
    // `STREAM_OP_INACTIVITY_TIMEOUT` of silence) from the moment it starts;
    // keep a client op's shutdown drain waiting for it on the same terms
    // (#5838). Each fragment and the final reply note again below.
    crate::node::note_client_op_progress(STREAM_OP_INACTIVITY_TIMEOUT);

    let handle = progress.handle();
    // NOTE: deliberately NOT resetting the progress clock here, though
    // `StreamProgress` is built once per OPERATION and cloned per attempt so a
    // retry does inherit the previous attempt's accrued silence. It cannot
    // matter: the stall verdict below needs a full `STREAM_OP_INACTIVITY_TIMEOUT`
    // sleep to expire, measured from the loop iteration, before it even reads
    // `since_last()` — and that read can only ever SUPPRESS a stall, never
    // bring one forward. So the earliest possible verdict is attempt start plus
    // one window regardless of what the handle already holds, and a reset would
    // be inert. An earlier revision of this fix added one anyway; it was
    // removed once that was traced, rather than left in as a line no test could
    // fail on. If the sleep ever stops being a full window per iteration, this
    // reasoning expires with it.
    let round_trip = ctx.send_and_await(request);
    tokio::pin!(round_trip);

    // Arm 3: hard ceiling sibling — a single sleep started once, raced against
    // the terminal reply and the inactivity loop.
    let ceiling = progress.sleep(ceiling);
    tokio::pin!(ceiling);

    loop {
        // Arm 2 (inner): one inactivity window. Re-created each iteration so a
        // `Notify` ping resets the clock by restarting the sleep.
        let inactivity = progress.sleep(STREAM_OP_INACTIVITY_TIMEOUT);

        tokio::select! {
            // Arm 1: terminal reply (unchanged semantics).
            reply = &mut round_trip => {
                // The transfer ended with a reply: give the op's tail
                // (finalize, deliver the result, or the retry a rejection
                // leads to; the reply kind is not distinguished) its drain
                // window, replacing the streaming window (#5838).
                crate::node::note_client_op_phase_end();
                return Ok(reply);
            }
            // Arm 3: hard ceiling.
            _ = &mut ceiling => {
                // The phase is over; do not leave its streaming window on
                // the op (#5838).
                crate::node::note_client_op_phase_end();
                return Err(TimeoutCause::StreamCeiling);
            }
            // Arm 2: a fragment landed — reset the inactivity window.
            _ = handle.notified() => {
                // A fragment moved: keep a client op's shutdown drain
                // waiting for it (#5838).
                crate::node::note_client_op_progress(STREAM_OP_INACTIVITY_TIMEOUT);
                continue;
            }
            // Arm 2: inactivity window elapsed with no Notify ping. Before
            // declaring a stall, re-read the atomic: a fragment that landed in
            // the Notify race window (notify_one permit consumed elsewhere, or
            // store-then-no-wake ordering) makes `since_last` < the window, so
            // reset and continue.
            _ = inactivity => {
                // `since_last()` reads the handle's own clock — the SAME clock
                // record() writes to — so this elapsed value is the true gap
                // since the last fragment (#4001 single-epoch invariant).
                // Only a confirmed stall returns `TimeoutCause::StreamStall`.
                let elapsed = handle.since_last();
                if elapsed < STREAM_OP_INACTIVITY_TIMEOUT {
                    // A fragment raced this arm and is recognised here
                    // rather than in the notified arm: refresh the client
                    // op's drain deadline the same way (#5838).
                    crate::node::note_client_op_progress(STREAM_OP_INACTIVITY_TIMEOUT);
                    continue;
                }
                crate::node::note_client_op_phase_end();
                return Err(TimeoutCause::StreamStall);
            }
        }
    }
}

/// Drive a retry loop against the network.
///
/// The first attempt reuses `client_tx` so telemetry correlates with the
/// client-visible transaction. Subsequent attempts use
/// [`RetryDriver::new_attempt_tx`].
///
/// The loop handles:
/// - `tokio::time::timeout(driver.attempt_timeout(), ...)` wrapping
/// - `release_pending_op_slot` cleanup on every exit path
/// - Structured `outcome=wire_error|timeout` logging
/// - Cheap fast retries of `NotificationError` (callback drop) on
///   the same peer, decoupled from the peer-advancement cap — see
///   [`MAX_INFRA_RETRIES`]
pub(crate) async fn drive_retry_loop<D: RetryDriver>(
    op_manager: &OpManager,
    client_tx: Transaction,
    op_label: &str,
    driver: &mut D,
) -> RetryLoopOutcome<D::Terminal> {
    let mut is_first_attempt = true;
    let mut attempt_count: usize = 0;
    let mut infra_retries: usize = 0;

    loop {
        let attempt_tx = if is_first_attempt {
            client_tx
        } else {
            driver.new_attempt_tx()
        };
        is_first_attempt = false;
        attempt_count += 1;

        let request = driver.build_request(attempt_tx);

        // Route attribution slot for this attempt (#5657). Registered BEFORE
        // the send (Initialize-Before-Send): the originator-loopback relay that
        // picks the real first hop may run before `send_and_await` returns.
        // Dropped at the end of this iteration on every path, so a `continue`
        // or `return` cannot leak it.
        let hop_slot = op_manager.attempt_hop_registry().register_excluding(
            attempt_tx,
            driver.first_hop_exclusions(),
            driver.first_hop_pin(),
        );
        let attempt_started = tokio::time::Instant::now();

        let attempt_timeout = driver.attempt_timeout();
        let blames_timeout = driver.blames_timed_out_hop(attempt_timeout);
        // Read once per attempt: the ceiling the streaming path enforces and
        // the one the timeout log reports are the same value.
        let stream_ceiling = driver.streaming_attempt_ceiling();
        let mut ctx = op_manager.op_ctx(attempt_tx);

        // `round_trip: Result<Result<NetMessage, OpError>, TimeoutCause>` —
        // the `Err` arm models "attempt timed out" (fixed deadline OR streaming
        // stall/ceiling) so the downstream match arms below are shared by both
        // paths, while still naming WHICH condition fired for the log.
        let mut given_up = false;
        let round_trip = match driver.stream_progress() {
            // Non-streaming path (GET / SUBSCRIBE / non-streaming PUT):
            // fixed-deadline `tokio::time::timeout`, cut short only by a
            // driver that overrides `give_up`.
            None => tokio::select! {
                // The reply first: one that is already in must win.
                biased;
                round_trip =
                    tokio::time::timeout(attempt_timeout, ctx.send_and_await(request)) =>
                {
                    round_trip.map_err(|_| TimeoutCause::Deadline)
                }
                () = driver.give_up() => {
                    given_up = true;
                    // Never read: `given_up` returns before the match below.
                    Err(TimeoutCause::Deadline)
                }
            },
            // Streaming PUT path (#4001): replace the fixed deadline with a
            // stream-inactivity timeout driven by real per-fragment progress,
            // bounded by the STREAMING_ATTEMPT_TIMEOUT_CAP hard ceiling.
            //
            // The retry-loop task and the originator-loopback relay-streaming
            // task share only `attempt_tx`, so we publish the progress handle
            // into the `OpManager`-owned registry BEFORE sending; the loopback
            // relay looks it up by `attempt_tx` and records per fragment.
            // `StreamProgressGuard` removes the entry on Drop — so it is cleaned
            // up on EVERY exit (success, stall, ceiling, error) AND if this
            // future is cancelled or panics mid-`await`. It cannot leak.
            Some(progress) => {
                let _progress_guard = crate::operations::stream_progress::StreamProgressGuard::new(
                    op_manager.stream_progress_registry().clone(),
                    attempt_tx,
                    progress.handle(),
                );
                await_streaming_attempt(&mut ctx, request, &progress, stream_ceiling).await
            }
        };

        // The hop this attempt was forwarded to and when, read NOW (#5657): a
        // loopback `record_hop` landing during the release await below would
        // otherwise be blamed for a timeout that fired before the relay
        // forwarded the request.
        let attempt_resolved = tokio::time::Instant::now();
        // A GET attempt may have gone to a second peer (`get::hedge_delay`):
        // `hop_record` is then the one that answered, or the later one if none
        // did, and `passed_over` a first one that stayed silent.
        let answered_by = match &round_trip {
            Ok(Err(OpError::PeerDisconnected { peer })) => Some(*peer),
            _ => ctx.reply_source(),
        };
        let (hop_record, passed_over) = hop_slot.settle(answered_by);
        let attempt_hop = hop_record.as_ref().map(|(hop, _)| hop.clone());
        // A local callback drop within the infra-retry budget is retried on
        // the same peer below. It got no verdict from that peer, so the driver
        // does not count it as an attempt on it (#5660).
        let infra_retry = matches!(round_trip, Ok(Err(OpError::NotificationError)))
            && infra_retries < MAX_INFRA_RETRIES;
        // Nor does an attempt the driver itself gave up on.
        if !infra_retry && !given_up {
            if let Some(hop) = passed_over {
                // It had the whole attempt if the second never answered, and
                // is then blamed on the same terms.
                let whole_attempt = round_trip.is_err();
                if whole_attempt {
                    driver.on_attempt_hop(Some(&hop));
                } else {
                    driver.on_hop_passed_over(&hop);
                }
                if !whole_attempt || blames_timeout {
                    record_attempt_failure(
                        driver,
                        Some(hop),
                        crate::operations::route_attempt::AttemptFailure::Timeout,
                    );
                }
            }
            driver.on_attempt_hop(attempt_hop.as_ref());
        }

        // Release the per-attempt pending_op_results slot regardless
        // of outcome. Without this, slots are only reclaimed by the
        // 60s periodic sweep.
        op_manager.release_pending_op_slot(attempt_tx).await;

        if given_up {
            driver.on_given_up();
            let peer_attempts = attempt_count.saturating_sub(infra_retries);
            return RetryLoopOutcome::Exhausted(format!(
                "{op_label} given up during peer attempt {peer_attempts} \
                 ({infra_retries} infra-retries on same peer)"
            ));
        }

        let reply = match round_trip {
            Ok(Ok(reply)) => reply,
            // Fast infra-retry path: a `NotificationError` is a local
            // callback drop (event loop received the request but
            // didn't deliver a reply), NOT a slow peer-stall. Retry
            // the SAME peer with a fresh attempt_tx — decoupled from
            // the peer-advancement cap. See `MAX_INFRA_RETRIES` doc
            // for the budget analysis. Capped to avoid burning CPU in
            // a true shutdown (where the receiver is genuinely
            // dropped and will keep failing).
            Ok(Err(OpError::NotificationError)) if infra_retry => {
                infra_retries += 1;
                tracing::debug!(
                    tx = %client_tx,
                    attempt_tx = %attempt_tx,
                    attempt = attempt_count,
                    infra_retry = infra_retries,
                    "{op_label}: infrastructure error (callback dropped); \
                     retrying same peer with fresh attempt_tx"
                );
                // Brief jittered delay so the receiver side can
                // recover from whatever transient state caused the
                // drop (e.g., a downstream handler still initializing
                // on a freshly-booted gateway). Base `50 ms ×
                // infra_retries` with ±20% jitter via `GlobalRng`
                // (deterministic under simulation, ±20% per the
                // `code-style.md` retry/backoff rule). Worst-case
                // cumulative is 50+100+150 ms × 1.2 = 360 ms —
                // negligible against the per-attempt timeout cap.
                let base_ms = 50 * infra_retries as u64;
                let jitter_factor = crate::config::GlobalRng::random_range::<f64, _>(0.8..1.2);
                let sleep_ms = (base_ms as f64 * jitter_factor) as u64;
                tokio::time::sleep(std::time::Duration::from_millis(sleep_ms)).await;
                if !driver.on_infra_retry() {
                    return RetryLoopOutcome::Exhausted(format!(
                        "{op_label} budget spent after {} peer attempt(s) \
                         ({infra_retries} infra-retries on same peer; last error: \
                         callback dropped)",
                        attempt_count.saturating_sub(infra_retries)
                    ));
                }
                continue;
            }
            Ok(Err(err)) => {
                tracing::warn!(
                    tx = %client_tx,
                    attempt_tx = %attempt_tx,
                    attempt = attempt_count,
                    outcome = "wire_error",
                    error = %err,
                    "{op_label}: send_and_await failed; advancing"
                );
                // Only a dropped connection TO THE ATTEMPTED HOP is attributable
                // to it. A `NotificationError` that outlived the infra-retry
                // budget is a local callback drop, and a disconnect of some
                // other peer is not this hop's doing.
                let hop = attempt_hop;
                let blame = match (&err, hop.as_ref().and_then(|h| h.socket_addr())) {
                    (OpError::PeerDisconnected { peer }, Some(hop_addr)) => *peer == hop_addr,
                    _ => false,
                };
                if blame && let Some(hop) = hop.as_ref() {
                    driver.on_attempt_peer_disconnected(hop);
                }
                if blame {
                    record_attempt_failure(
                        driver,
                        hop,
                        crate::operations::route_attempt::AttemptFailure::SendFailure,
                    );
                }
                match driver.advance() {
                    AdvanceOutcome::Next => continue,
                    AdvanceOutcome::Exhausted => {
                        let peer_attempts = attempt_count.saturating_sub(infra_retries);
                        return RetryLoopOutcome::Exhausted(format!(
                            "{op_label} failed after {peer_attempts} peer attempt(s) \
                             ({infra_retries} infra-retries on same peer; last error: {err})"
                        ));
                    }
                }
            }
            Err(cause) => {
                tracing::warn!(
                    tx = %client_tx,
                    attempt_tx = %attempt_tx,
                    attempt = attempt_count,
                    outcome = "timeout",
                    timeout_kind = cause.label(),
                    timeout_secs = cause.budget(attempt_timeout, stream_ceiling).as_secs(),
                    "{op_label}: attempt timed out; advancing"
                );
                // Blame the hop only if the loopback relay's local dispatch
                // returned with a meaningful share of the attempt still to
                // run: a hop dispatched near the deadline, or whose dispatch
                // had not returned, did not stall it (#5657).
                let blamed = hop_record
                    .filter(|_| blames_timeout)
                    .filter(|(_, dispatched_at)| {
                        crate::operations::route_attempt::hop_had_budget_share(
                            attempt_started,
                            *dispatched_at,
                            attempt_resolved,
                        )
                    })
                    .map(|(hop, _)| hop);
                record_attempt_failure(
                    driver,
                    blamed.clone(),
                    crate::operations::route_attempt::AttemptFailure::Timeout,
                );
                driver.on_attempt_timed_out(blamed.as_ref());
                match driver.advance() {
                    AdvanceOutcome::Next => continue,
                    AdvanceOutcome::Exhausted => {
                        let peer_attempts = attempt_count.saturating_sub(infra_retries);
                        return RetryLoopOutcome::Exhausted(format!(
                            "{op_label} timed out after {peer_attempts} peer attempt(s) \
                             ({infra_retries} infra-retries on same peer)"
                        ));
                    }
                }
            }
        };

        match driver.classify(reply) {
            AttemptOutcome::Terminal(value) => {
                driver.on_terminal_hop(attempt_hop);
                return RetryLoopOutcome::Done(value);
            }
            outcome @ (AttemptOutcome::Retry | AttemptOutcome::Unexpected) => {
                let unexpected = matches!(outcome, AttemptOutcome::Unexpected);
                if unexpected {
                    tracing::warn!(
                        tx = %client_tx,
                        attempt_tx = %attempt_tx,
                        attempt = attempt_count,
                        hop = ?attempt_hop.as_ref().and_then(|h| h.socket_addr()),
                        outcome = "unexpected_reply",
                        "{op_label}: reply is no answer to the request; advancing"
                    );
                } else {
                    tracing::debug!(
                        tx = %client_tx,
                        attempt_tx = %attempt_tx,
                        attempt = attempt_count,
                        outcome = "retry",
                        "{op_label}: peer indicated retry; advancing"
                    );
                }
                // `Retry` means the attempt got an answer that did not serve
                // the request: GET's `NotFound`, PUT's `ReplyClass::Overloaded`
                // (a hop that could not take the PUT for overload,
                // ANT-2026-K0YQ8CG4) or `WrongKey`, and PUT's `HopTimedOut`,
                // where the loopback relay answers for a silent hop (#3465).
                // The driver's `retry_failure_label` says how the hop is
                // labelled.
                driver.on_not_found_hop(attempt_hop.as_ref());
                // An unexpected reply is labelled for the recorded hop, if any:
                // `dispatch::waiter_for_message` passes on replies from peers
                // this node asked.
                let mut retry_label = driver.retry_failure_label();
                if unexpected {
                    retry_label = crate::operations::route_attempt::AttemptFailure::WrongReply;
                }
                record_attempt_failure(driver, attempt_hop, retry_label);
                match driver.advance() {
                    AdvanceOutcome::Next => continue,
                    AdvanceOutcome::Exhausted => {
                        // Do NOT say "exhausted all peers": `advance()` also
                        // reports Exhausted when the RETRY BUDGET ran out,
                        // where candidates may well remain (#5252 — this
                        // string sits right beside the new `exhaustion_reason`
                        // field in an analyst's view, so conflating the two
                        // here undoes the discriminator). Count peer attempts,
                        // not raw attempts, to match the sibling arms above —
                        // `attempt_count` includes same-peer infra-retries.
                        let peer_attempts = attempt_count.saturating_sub(infra_retries);
                        return RetryLoopOutcome::Exhausted(format!(
                            "{op_label} stopped advancing after {peer_attempts} peer \
                             attempt(s) ({infra_retries} infra-retries on same peer); \
                             last peer replied retry"
                        ));
                    }
                }
            }
        }
    }
}

#[cfg(test)]
const _: fn() = || {
    fn assert_send<T: Send>() {}
    assert_send::<OpCtx>();
};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::NetMessageV1;
    use crate::node::{EventLoopNotificationsReceiver, event_loop_notification_channel};
    use crate::operations::connect::ConnectMsg;
    use tokio::time::{Duration, timeout};

    /// #5657 L2: the attempt's hop is read BEFORE the pending-slot release
    /// await, and never re-read after it. A loopback `record_hop` landing
    /// during that await must not be blamed for a timeout that fired before
    /// the relay forwarded the request.
    #[test]
    fn attempt_hop_is_read_before_the_release_await() {
        use crate::operations::route_attempt::driver_test_support::production_fn_body;
        let body = production_fn_body(
            include_str!("op_ctx.rs"),
            "pub(crate) async fn drive_retry_loop<D: RetryDriver>(",
        );
        let read = body
            .find("let (hop_record, passed_over) = hop_slot.settle(answered_by);")
            .expect("the hop must be read once, into hop_record");
        let release = body
            .find("op_manager.release_pending_op_slot(attempt_tx).await;")
            .expect("the retry loop releases the pending slot");
        assert!(
            read < release,
            "the hop must be read before the release await"
        );
        assert!(
            !body[release..].contains("hop_slot."),
            "no hop read may follow the release await"
        );
    }

    /// The timeout arm tells the driver which hop the router blamed, at
    /// statement position and BEFORE `advance()` picks the next attempt (PUT
    /// uses it to stop re-picking a dead first hop). A commented-out or
    /// reordered call must fail this pin.
    ///
    /// FALSIFY: delete the `driver.on_attempt_timed_out(` line; or move it
    /// after `driver.advance()`.
    #[test]
    fn timeout_arm_reports_blamed_hop_before_advance() {
        use crate::operations::route_attempt::driver_test_support::production_fn_body;
        let body = production_fn_body(
            include_str!("op_ctx.rs"),
            "pub(crate) async fn drive_retry_loop<D: RetryDriver>(",
        );
        let arm = body
            .split("outcome = \"timeout\"")
            .nth(1)
            .and_then(|rest| rest.split("AdvanceOutcome::Exhausted").next())
            .expect("timeout arm of drive_retry_loop");
        let code: Vec<&str> = arm
            .lines()
            .map(|l| l.split("//").next().unwrap_or(l).trim())
            .collect();
        let line_of = |needle: &str| code.iter().position(|l| l.starts_with(needle));
        let hook = line_of("driver.on_attempt_timed_out(blamed.as_ref());")
            .expect("the timeout arm must call driver.on_attempt_timed_out at statement position");
        let advance =
            line_of("match driver.advance()").expect("the timeout arm must call driver.advance()");
        assert!(hook < advance, "the hook must run before driver.advance()");
    }

    /// Behavioural pin on `drive_retry_loop`'s `AttemptOutcome::Terminal`
    /// arm: it MUST return `RetryLoopOutcome::Done(value)` synchronously,
    /// WITHOUT calling `driver.advance()`.
    ///
    /// Why this is a source-pin: a fully behavioural test requires
    /// instantiating an `OpManager` (the function takes `&OpManager` to
    /// build the per-attempt `OpCtx` and to send `TransactionCompleted`),
    /// which costs too much for a unit test. The structural pin
    /// scopes the assertion to the Terminal arm itself — the production
    /// code under test is exactly five lines — and a regression that
    /// routes Terminal through `advance()` would unambiguously contain
    /// the substring `.advance()` inside this arm.
    ///
    /// Pairs with `classify_reply_error_maps_to_terminal_error_with_cause`
    /// in `crate::operations::put::op_ctx_task::tests` to cover the full
    /// PUT-error chain (PutMsg::Error → TerminalError → Terminal →
    /// Done(Err) without advance).
    #[test]
    fn drive_retry_loop_terminal_arm_does_not_call_advance() {
        const SOURCE: &str = include_str!("op_ctx.rs");

        let fn_anchor = "pub(crate) async fn drive_retry_loop<D: RetryDriver>(";
        let fn_start = SOURCE.find(fn_anchor).expect(
            "drive_retry_loop not found — signature has been renamed, \
             update this guard",
        );

        // The `match driver.classify(reply) {` block contains the
        // Terminal arm we care about. Locate it.
        let classify_match = SOURCE[fn_start..]
            .find("match driver.classify(reply) {")
            .map(|p| fn_start + p)
            .expect("`match driver.classify(reply)` not found in drive_retry_loop");

        let terminal_arm_anchor = "AttemptOutcome::Terminal(value) =>";
        let arm_start = SOURCE[classify_match..]
            .find(terminal_arm_anchor)
            .map(|p| classify_match + p)
            .expect(
                "Terminal arm `AttemptOutcome::Terminal(value) =>` not \
                 found — the production arm shape has changed; update \
                 this guard with the new shape",
            );

        // The Terminal arm is delimited by the next `AttemptOutcome::`
        // sibling arm. Anchor on that.
        let arm_end = SOURCE[arm_start + terminal_arm_anchor.len()..]
            .find("AttemptOutcome::")
            .map(|p| arm_start + terminal_arm_anchor.len() + p)
            .expect("end-of-Terminal-arm marker (next AttemptOutcome::) not found");

        let arm_body = &SOURCE[arm_start..arm_end];

        assert!(
            arm_body.contains("return RetryLoopOutcome::Done(value);"),
            "Terminal arm MUST `return RetryLoopOutcome::Done(value);` \
             synchronously — re-routing terminal replies into the retry \
             loop would burn the budget on a deterministic failure and \
             re-introduce the M1/M2 race the PR fixes.\n\
             Arm body:\n{arm_body}"
        );
        assert!(
            !arm_body.contains(".advance()"),
            "Terminal arm MUST NOT call driver.advance() — terminal \
             classifications are by definition non-retriable. A \
             regression that calls advance() here would burn the \
             retry budget against the same deterministic failure and \
             surface the synthesised 'failed notifying, channel \
             closed' marker instead of the real cause (issue #4111).\n\
             Arm body:\n{arm_body}"
        );
        assert!(
            !arm_body.contains("continue"),
            "Terminal arm MUST NOT `continue` — that would skip the \
             return and fall back to the next loop iteration, which \
             would re-`send_and_await` against the SAME closed \
             attempt-tx channel and surface NotificationError.\n\
             Arm body:\n{arm_body}"
        );
    }

    /// Build a synthetic terminal reply keyed by `tx`. Mirrors
    /// `node::tests::callback_forward_tests::dummy_reply` but lets the
    /// caller supply the transaction so both sides of the round-trip agree.
    /// The helper only looks at `NetMessage::id()`, so the tx-only
    /// `Aborted` variant is sufficient payload.
    fn dummy_reply_with_tx(tx: Transaction) -> NetMessage {
        NetMessage::V1(NetMessageV1::Aborted(tx))
    }

    /// Unwrap a `WaiterReply::Reply` in collect-replies tests; panic on the
    /// other variants (not expected on the happy path).
    fn expect_reply(item: WaiterReply) -> NetMessage {
        match item {
            WaiterReply::Reply(msg) | WaiterReply::ReplyFrom { reply: msg, .. } => msg,
            other @ (WaiterReply::PeerDisconnected { .. }
            | WaiterReply::UpstreamConnectFailed { .. }) => {
                panic!("expected WaiterReply::Reply, got: {other:?}")
            }
        }
    }

    /// Happy path: `send_and_await` fires an outbound message, the fake
    /// executor reads it, replies with a terminal message keyed by the
    /// same tx, and `send_and_await` returns `Ok(reply)`.
    ///
    /// "Happy path" here means "the round-trip mechanics work" — NOT
    /// "the reply represents success". `send_and_await`'s `Ok(reply)`
    /// contract is that the caller receives whatever terminal message
    /// the op pipeline produced, including non-success terminals like
    /// `SubscribeMsg::Response::NotFound`. The `NetMessageV1::Aborted`
    /// variant used here is deliberately orthogonal to "success" — it
    /// only carries a `Transaction`, so the assertion is purely on the
    /// tx-routing mechanics. Callers of `send_and_await` must inspect
    /// the returned `NetMessage` to decide what actually happened.
    #[tokio::test]
    async fn send_and_await_returns_reply_on_completion() {
        let (receiver, sender) = event_loop_notification_channel();
        let EventLoopNotificationsReceiver {
            mut op_execution_receiver,
            ..
        } = receiver;

        let tx = Transaction::new::<ConnectMsg>();
        let mut ctx = OpCtx::new(tx, sender.op_execution_sender.clone());

        // Executor task: receive the outbound message and fire a synthetic
        // terminal reply keyed by the same tx.
        let executor = tokio::spawn(async move {
            let (reply_sender, outbound, target_addr) = op_execution_receiver
                .recv()
                .await
                .expect("outbound msg should be delivered");
            assert_eq!(outbound.id(), &tx, "outbound msg tx must match the ctx tx");
            assert_eq!(
                target_addr, None,
                "send_and_await should not specify a target"
            );
            reply_sender
                .try_send(WaiterReply::Reply(dummy_reply_with_tx(tx)))
                .expect("capacity-1 reply channel should accept the first send");
        });

        let outbound = dummy_reply_with_tx(tx);
        let reply = timeout(Duration::from_secs(1), ctx.send_and_await(outbound))
            .await
            .expect("send_and_await should complete quickly")
            .expect("send_and_await should return Ok");

        assert_eq!(reply.id(), &tx, "reply tx must match ctx tx");

        executor
            .await
            .expect("executor task should complete without panicking");
    }

    /// Regression for #3838. `send_to_and_await` MUST forward the
    /// caller-provided target address through the op execution channel so
    /// `handle_op_execution` can dispatch to that peer via
    /// `OutboundMessageWithTarget` instead of looping the message back as a
    /// local `InboundMessage`. The local-loop variant short-circuits in
    /// `process_message` when the contract is cached locally, which is how
    /// `test_ping_blocked_peers` was failing in the merge queue: the
    /// gateway never saw the Subscribe Request, so it never registered the
    /// node as a downstream subscriber, so UPDATE broadcasts never reached
    /// it.
    ///
    /// This test asserts the channel-level invariant. The full integration
    /// path (Request reaching the gateway, gateway responding, reply
    /// classification) is covered by `test_ping_blocked_peers`, but that
    /// test takes ~30 s to run; this one runs in milliseconds and pins the
    /// contract so a regression that drops the target on the floor would
    /// fail here first.
    #[tokio::test]
    async fn send_to_and_await_forwards_target_address() {
        use std::net::{IpAddr, Ipv4Addr, SocketAddr};

        let (receiver, sender) = event_loop_notification_channel();
        let EventLoopNotificationsReceiver {
            mut op_execution_receiver,
            ..
        } = receiver;

        let tx = Transaction::new::<ConnectMsg>();
        let mut ctx = OpCtx::new(tx, sender.op_execution_sender.clone());
        let expected_target = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 42)), 31337);

        let executor = tokio::spawn(async move {
            let (reply_sender, outbound, target_addr) = op_execution_receiver
                .recv()
                .await
                .expect("outbound msg should be delivered");
            assert_eq!(outbound.id(), &tx, "outbound msg tx must match the ctx tx");
            assert_eq!(
                target_addr,
                Some(expected_target),
                "send_to_and_await must propagate the caller's target address \
                 through the op execution channel (regression for #3838)"
            );
            reply_sender
                .try_send(WaiterReply::Reply(dummy_reply_with_tx(tx)))
                .expect("capacity-1 reply channel should accept the first send");
        });

        let outbound = dummy_reply_with_tx(tx);
        let reply = timeout(
            Duration::from_secs(1),
            ctx.send_to_and_await(expected_target, outbound),
        )
        .await
        .expect("send_to_and_await should complete quickly")
        .expect("send_to_and_await should return Ok");

        assert_eq!(reply.id(), &tx, "reply tx must match ctx tx");

        executor
            .await
            .expect("executor task should complete without panicking");
    }

    /// Regression for issue #4350. The renewal driver wraps each
    /// `send_to_and_await` attempt in a per-attempt timeout, and
    /// `recover_orphaned_subscriptions` wraps the whole renewal future in an
    /// **outer** cancel deadline. Before the fix the per-attempt wait was the
    /// global `OPERATION_TTL` (60 s) while the outer deadline was only 25 s, so
    /// a peer that replied between 25 s and 60 s tripped the OUTER cancel first
    /// — dropping the future (and its capacity-1 reply receiver) mid-`await`,
    /// so the in-flight reply landed on a closed receiver.
    ///
    /// This pins the corrected nesting at the timeout layer where the bug
    /// lives, in virtual time (`start_paused = true`): with a per-attempt
    /// timeout strictly *below* the outer deadline, a slow peer makes the INNER
    /// per-attempt timeout fire first, returning a clean `Elapsed` to the
    /// renewal task while the outer deadline still has budget left — so the
    /// task records its own failure instead of being cancelled mid-flight.
    ///
    /// It also asserts the inverse to prove the test actually discriminates:
    /// the pre-fix shape (per-attempt wait > outer deadline) is killed by the
    /// outer cancel, which is exactly the discarded-reply path #4350 removes.
    #[tokio::test(start_paused = true)]
    async fn renewal_per_attempt_timeout_fires_before_outer_cancel() {
        use crate::ring::Ring;
        use std::net::{IpAddr, Ipv4Addr, SocketAddr};

        // Current production constants/relationship from #4350.
        let per_attempt = Ring::RENEWAL_PER_ATTEMPT_TIMEOUT; // 20 s
        let outer = Ring::renewal_outer_cancel(); // 55 s (budget + cleanup + margin)
        assert!(
            per_attempt < outer,
            "test precondition: per-attempt ({per_attempt:?}) must be below the \
             outer cancel deadline ({outer:?}) — the #4350 invariant"
        );

        let target = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 7)), 31337);

        // --- Fixed shape: outer(per_attempt(send_to_and_await)) ---
        // A slow peer that never replies within the 20 s per-attempt window.
        // With the fix the inner per-attempt timeout fires first, well before
        // the 55 s outer cancel; the task gets a clean Elapsed to classify.
        {
            let (receiver, sender) = event_loop_notification_channel();
            let EventLoopNotificationsReceiver {
                mut op_execution_receiver,
                ..
            } = receiver;
            let tx = Transaction::new::<ConnectMsg>();
            let mut ctx = OpCtx::new(tx, sender.op_execution_sender.clone());

            // Slow peer holds the reply sender well past the per-attempt
            // timeout (but `peer.abort()` removes the timer so it can't advance
            // virtual time past the deadline).
            let peer = tokio::spawn(async move {
                let (reply_sender, _outbound, _target) = op_execution_receiver
                    .recv()
                    .await
                    .expect("outbound msg should be delivered");
                tokio::time::sleep(outer * 100).await;
                drop(reply_sender);
            });

            let outbound = dummy_reply_with_tx(tx);
            let outer_result = tokio::time::timeout(
                outer,
                tokio::time::timeout(per_attempt, ctx.send_to_and_await(target, outbound)),
            )
            .await;

            // The OUTER deadline must NOT fire: the inner per-attempt timeout
            // resolves first, so `tokio::time::timeout(outer, ..)` returns Ok.
            let inner_result = outer_result.expect(
                "outer cancel deadline must NOT fire — the per-attempt timeout \
                 resolves first (issue #4350); an outer Err here means the \
                 future was cancelled mid-await, discarding the in-flight reply",
            );
            // The inner per-attempt timeout DID fire (slow peer exceeded it),
            // returning a clean Elapsed the renewal task can classify.
            assert!(
                inner_result.is_err(),
                "the per-attempt timeout should elapse for a slow peer, yielding \
                 a clean in-task failure rather than an outer-cancel drop"
            );
            peer.abort();
        }

        // --- Pre-fix shape (historical bug, literal values) ---
        // Proves the test discriminates: the original bug was a 25 s outer
        // deadline wrapping a 60 s `OPERATION_TTL` per-attempt wait. A peer
        // replying between 25 s and 60 s tripped the outer cancel first,
        // dropping the future (and its receiver) mid-await. Modelled with
        // literal values so it stays a faithful record of the pre-fix shape
        // even as the production constants evolve.
        {
            let old_outer = Duration::from_secs(25);
            let old_per_attempt = OPERATION_TTL; // 60 s
            let reply_delay = Duration::from_secs(40); // in (25 s, 60 s)
            assert!(old_outer < reply_delay && reply_delay < old_per_attempt);

            let (receiver, sender) = event_loop_notification_channel();
            let EventLoopNotificationsReceiver {
                mut op_execution_receiver,
                ..
            } = receiver;
            let tx = Transaction::new::<ConnectMsg>();
            let mut ctx = OpCtx::new(tx, sender.op_execution_sender.clone());

            let peer = tokio::spawn(async move {
                let (reply_sender, _outbound, _target) = op_execution_receiver
                    .recv()
                    .await
                    .expect("outbound msg should be delivered");
                tokio::time::sleep(reply_delay).await;
                // Expected to fail: the receiver is dropped by the outer cancel
                // in this buggy pre-fix shape. Swallow it deliberately.
                drop(reply_sender.try_send(WaiterReply::Reply(dummy_reply_with_tx(tx))));
            });

            let outbound = dummy_reply_with_tx(tx);
            let outer_result = tokio::time::timeout(
                old_outer,
                tokio::time::timeout(old_per_attempt, ctx.send_to_and_await(target, outbound)),
            )
            .await;

            assert!(
                outer_result.is_err(),
                "pre-fix shape (per-attempt wait > outer deadline) MUST be \
                 killed by the outer cancel — this is the discarded-reply path \
                 #4350 removes; if this passes the test no longer discriminates"
            );
            peer.await.expect("peer task should not panic");
        }
    }

    /// Regression for issue #4350, **multi-attempt** case (Codex review P2).
    /// A single shorter per-attempt timeout is not enough on its own: when a
    /// renewal advances to a second peer (e.g. after a fast NotFound from the
    /// first), a fresh full-length per-attempt timeout on that second attempt
    /// could still outlive the outer cancel, so its reply would be dropped
    /// mid-await — the #4350 bug, just on the retry.
    ///
    /// The driver closes this by clamping EACH attempt to the budget remaining
    /// until its task deadline (`Ring::RENEWAL_TASK_BUDGET`, kept below the
    /// outer cancel). This pins that behaviour at the timeout layer in virtual
    /// time: attempt 1 replies fast (consuming little budget) and attempt 2 is
    /// a slow peer clamped to the *remaining* budget. Both resolve inside the
    /// task deadline, so the outer cancel never fires even across the retry.
    #[tokio::test(start_paused = true)]
    async fn renewal_clamps_retry_attempt_to_remaining_budget() {
        use crate::ring::Ring;
        use std::net::{IpAddr, Ipv4Addr, SocketAddr};

        let outer = Ring::renewal_outer_cancel(); // 55 s
        let budget = Ring::RENEWAL_TASK_BUDGET; // 20 s, < outer
        let per_attempt_cap = Ring::RENEWAL_PER_ATTEMPT_TIMEOUT;
        let min_attempt = Ring::RENEWAL_MIN_ATTEMPT_BUDGET;
        assert!(budget < outer, "task budget must be below the outer cancel");

        let target = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 9)), 31337);

        // Model the driver's loop: a single task deadline, each attempt's
        // timeout clamped to the remaining budget. Attempt 1's peer replies
        // fast; attempt 2's peer never replies (slow peer) and must be cut by
        // the clamped per-attempt timeout, NOT the outer cancel.
        let deadline = tokio::time::Instant::now() + budget;

        let sequence = async {
            let mut rounds = 0u32;
            let mut last_attempt_timed_out = false;
            loop {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining < min_attempt {
                    break (rounds, last_attempt_timed_out);
                }
                let attempt_timeout = remaining.min(per_attempt_cap);

                let (receiver, sender) = event_loop_notification_channel();
                let EventLoopNotificationsReceiver {
                    mut op_execution_receiver,
                    ..
                } = receiver;
                let tx = Transaction::new::<ConnectMsg>();
                let mut ctx = OpCtx::new(tx, sender.op_execution_sender.clone());

                // Round 0: peer replies fast (1 s). Later rounds: slow peer
                // that never replies within the clamped window.
                let fast = rounds == 0;
                let peer = tokio::spawn(async move {
                    let (reply_sender, _outbound, _target) = op_execution_receiver
                        .recv()
                        .await
                        .expect("outbound msg should be delivered");
                    if fast {
                        tokio::time::sleep(Duration::from_secs(1)).await;
                        drop(reply_sender.try_send(WaiterReply::Reply(dummy_reply_with_tx(tx))));
                    } else {
                        // Slow peer: hold the reply sender (so the driver's
                        // recv() doesn't see a hang-up and actually waits) far
                        // beyond any deadline. `peer.abort()` below removes this
                        // timer so it can't advance virtual time. The clamped
                        // per-attempt timeout must cut the driver's await first.
                        tokio::time::sleep(outer * 100).await;
                        drop(reply_sender);
                    }
                });

                let outbound = dummy_reply_with_tx(tx);
                let attempt =
                    tokio::time::timeout(attempt_timeout, ctx.send_to_and_await(target, outbound))
                        .await;
                last_attempt_timed_out = attempt.is_err();
                rounds += 1;
                // Drop (don't await) the slow peer so its indefinite hold can't
                // advance virtual time past the deadline. The fast peer has
                // already replied by here.
                peer.abort();

                // After a fast reply, keep retrying (models advance_to_next_peer);
                // after a slow-peer timeout we've demonstrated the clamp held.
                if last_attempt_timed_out || rounds >= 10 {
                    break (rounds, last_attempt_timed_out);
                }
            }
        };

        let outer_result = tokio::time::timeout(outer, sequence).await;
        assert!(
            outer_result.is_ok(),
            "the outer cancel deadline must NOT fire — every clamped attempt \
             completes within the task budget, so retries can't be killed \
             mid-await (issue #4350, Codex P2)"
        );
        let (rounds, last_timed_out) = outer_result.unwrap();
        assert!(
            rounds >= 2,
            "expected at least two attempts (fast reply then clamped slow retry), got {rounds}"
        );
        assert!(
            last_timed_out,
            "the slow second attempt must be cut by its own clamped timeout \
             inside the task budget, not left awaiting the outer cancel"
        );
    }

    #[tokio::test]
    async fn send_and_await_errors_on_dropped_receiver() {
        let (receiver, sender) = event_loop_notification_channel();
        let EventLoopNotificationsReceiver {
            mut op_execution_receiver,
            ..
        } = receiver;

        let tx = Transaction::new::<ConnectMsg>();
        let mut ctx = OpCtx::new(tx, sender.op_execution_sender.clone());

        // Executor task: receive the outbound message and drop `reply_sender`
        // without firing anything. The caller must observe the hang-up as
        // `NotificationError`.
        let executor = tokio::spawn(async move {
            let (reply_sender, _outbound, _target_addr) = op_execution_receiver
                .recv()
                .await
                .expect("outbound msg should be delivered");
            drop(reply_sender);
        });

        let outbound = dummy_reply_with_tx(tx);
        let result = timeout(Duration::from_secs(1), ctx.send_and_await(outbound))
            .await
            .expect("send_and_await should not hang when reply_sender is dropped");

        assert!(
            matches!(result, Err(OpError::NotificationError)),
            "expected NotificationError on dropped reply_sender, got {result:?}"
        );

        executor
            .await
            .expect("executor task should complete without panicking");
    }

    #[tokio::test]
    async fn send_and_await_errors_on_closed_sender() {
        let (receiver, sender) = event_loop_notification_channel();
        // Drop the receiver immediately so the executor channel is closed
        // before we can send.
        drop(receiver);

        let tx = Transaction::new::<ConnectMsg>();
        let mut ctx = OpCtx::new(tx, sender.op_execution_sender.clone());

        let outbound = dummy_reply_with_tx(tx);
        let result = ctx.send_and_await(outbound).await;

        assert!(
            matches!(result, Err(OpError::NotificationError)),
            "expected NotificationError on closed executor channel, got {result:?}"
        );
    }

    /// `send_fire_and_forget` delivers the message through the op execution
    /// channel with the caller-supplied target address, then drops the
    /// response receiver. The executor sees `Some(target_addr)` — the same
    /// `OutboundMessageWithTarget` path that `send_to_and_await` uses.
    #[tokio::test]
    async fn send_fire_and_forget_delivers_message_with_target() {
        use std::net::{IpAddr, Ipv4Addr, SocketAddr};

        let (receiver, sender) = event_loop_notification_channel();
        let EventLoopNotificationsReceiver {
            mut op_execution_receiver,
            ..
        } = receiver;

        let tx = Transaction::new::<ConnectMsg>();
        let mut ctx = OpCtx::new(tx, sender.op_execution_sender.clone());
        let expected_target = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 9000);

        let executor = tokio::spawn(async move {
            let (reply_sender, outbound, target_addr) = op_execution_receiver
                .recv()
                .await
                .expect("outbound msg should be delivered");
            assert_eq!(outbound.id(), &tx, "outbound msg tx must match the ctx tx");
            assert_eq!(
                target_addr,
                Some(expected_target),
                "send_fire_and_forget must propagate the target address"
            );
            // The response receiver was dropped by send_fire_and_forget,
            // so the sender's is_closed() should be true.
            assert!(
                reply_sender.is_closed(),
                "response receiver should be dropped (callback reclaimable)"
            );
        });

        let outbound = dummy_reply_with_tx(tx);
        timeout(
            Duration::from_secs(1),
            ctx.send_fire_and_forget(expected_target, outbound),
        )
        .await
        .expect("send_fire_and_forget should complete quickly")
        .expect("send_fire_and_forget should return Ok");

        executor
            .await
            .expect("executor task should complete without panicking");
    }

    /// Regression: the originator-loopback PUT path uses
    /// `send_local_loopback` to deliver `PutMsg::Response` back to
    /// the originator's `pending_op_results` waiter when the relay
    /// driver runs on the originator's own node
    /// (`upstream_addr == own_addr`). Contract: target=None so
    /// `handle_op_execution` dispatches as `InboundMessage` rather
    /// than trying to ship over a non-existent self-connection.
    #[tokio::test]
    async fn send_local_loopback_passes_none_target() {
        let (receiver, sender) = event_loop_notification_channel();
        let EventLoopNotificationsReceiver {
            mut op_execution_receiver,
            ..
        } = receiver;

        let tx = Transaction::new::<ConnectMsg>();
        let mut ctx = OpCtx::new(tx, sender.op_execution_sender.clone());

        let executor = tokio::spawn(async move {
            let (reply_sender, outbound, target_addr) = op_execution_receiver
                .recv()
                .await
                .expect("outbound msg should be delivered");
            assert_eq!(outbound.id(), &tx, "outbound msg tx must match the ctx tx");
            assert_eq!(
                target_addr, None,
                "send_local_loopback MUST pass target_addr=None so \
                 handle_op_execution dispatches as InboundMessage"
            );
            // The response receiver was dropped by send_local_loopback,
            // so the sender's is_closed() should be true. This is what
            // tells `handle_op_execution` to skip the
            // `pending_op_results` insert (its `if callback.is_closed()`
            // branch).
            assert!(
                reply_sender.is_closed(),
                "response receiver should be dropped so handle_op_execution \
                 skips the pending_op_results insert (would otherwise \
                 overwrite the originator's callback)"
            );
        });

        let outbound = dummy_reply_with_tx(tx);
        timeout(Duration::from_secs(1), ctx.send_local_loopback(outbound))
            .await
            .expect("send_local_loopback should complete quickly")
            .expect("send_local_loopback should return Ok");

        executor
            .await
            .expect("executor task should complete without panicking");
    }

    /// Issue #4111: the originator-loopback PUT failure path emits a
    /// `PutMsg::Error { id, cause }` via `send_local_loopback`. This
    /// pins the contract from the *sender* side: an Error envelope
    /// flows through the same primitive as a successful Response, with
    /// `target=None` and the same `is_closed()` response-receiver
    /// signal so `handle_op_execution` skips the `pending_op_results`
    /// insert and the originator's pre-installed callback survives.
    ///
    /// (The reception side — that the bypass actually forwards Error
    /// to the originator's waiter — is pinned by
    /// `put_branch_bypass_forwards_error` in `node.rs`.)
    #[tokio::test]
    async fn send_local_loopback_carries_put_error_to_event_loop() {
        use crate::message::NetMessageV1;
        use crate::operations::put::PutMsg;

        let (receiver, sender) = event_loop_notification_channel();
        let EventLoopNotificationsReceiver {
            mut op_execution_receiver,
            ..
        } = receiver;

        // Allocate the tx as a PutMsg tx so `Transaction::is_for::<PutMsg>()`
        // is consistent across the round-trip.
        let tx = Transaction::new::<PutMsg>();
        let mut ctx = OpCtx::new(tx, sender.op_execution_sender.clone());
        let cause = "contract rejected: invalid update".to_string();

        let executor_cause = cause.clone();
        let executor = tokio::spawn(async move {
            let (reply_sender, outbound, target_addr) = op_execution_receiver
                .recv()
                .await
                .expect("PutMsg::Error envelope should be delivered");

            assert_eq!(
                outbound.id(),
                &tx,
                "Error envelope tx must match the ctx tx — debug_assert in \
                 send_local_loopback should already enforce this"
            );
            assert_eq!(
                target_addr, None,
                "send_local_loopback MUST pass target_addr=None for the \
                 PutMsg::Error envelope so handle_op_execution dispatches \
                 it as InboundMessage (same path as a Response loopback)"
            );

            // Verify the wire payload is the Error variant with the
            // intended cause — not a placeholder or truncated string.
            // The catch-all arm covers the long tail of NetMessage
            // variants (Get/Subscribe/Update/Aborted/Connect/...) which
            // are irrelevant here; listing each one in the assertion
            // would obscure the actual contract.
            #[allow(clippy::wildcard_enum_match_arm)]
            match outbound {
                NetMessage::V1(NetMessageV1::Put(PutMsg::Error {
                    id,
                    cause: decoded_cause,
                })) => {
                    assert_eq!(id, tx, "Error.id must equal the originator tx");
                    assert_eq!(
                        decoded_cause, executor_cause,
                        "Error.cause must be the verbatim cause string"
                    );
                }
                other => panic!(
                    "expected NetMessage::V1(Put(Error {{ .. }})), got {:?}",
                    std::any::type_name_of_val(&other)
                ),
            }

            assert!(
                reply_sender.is_closed(),
                "send_local_loopback drops its response receiver, so \
                 handle_op_execution must observe is_closed() on the \
                 reply sender and skip the pending_op_results insert — \
                 otherwise it would clobber the originator's pre-installed \
                 callback (the one waiting for this Error)"
            );
        });

        let outbound = NetMessage::V1(NetMessageV1::Put(PutMsg::Error {
            id: tx,
            cause: cause.clone(),
        }));
        timeout(Duration::from_secs(1), ctx.send_local_loopback(outbound))
            .await
            .expect("send_local_loopback should complete quickly")
            .expect("send_local_loopback should return Ok");

        executor
            .await
            .expect("executor task should complete without panicking");
    }

    /// `send_local_loopback` errors with `NotificationError` when the
    /// executor channel is already closed (same contract as
    /// `send_fire_and_forget` / `send_and_await`).
    #[tokio::test]
    async fn send_local_loopback_errors_on_closed_sender() {
        let (receiver, sender) = event_loop_notification_channel();
        drop(receiver);

        let tx = Transaction::new::<ConnectMsg>();
        let mut ctx = OpCtx::new(tx, sender.op_execution_sender.clone());

        let outbound = dummy_reply_with_tx(tx);
        let result = ctx.send_local_loopback(outbound).await;

        assert!(
            matches!(result, Err(OpError::NotificationError)),
            "expected NotificationError on closed executor channel, got {result:?}"
        );
    }

    /// `send_fire_and_forget` errors with `NotificationError` when the
    /// executor channel is already closed (same contract as `send_and_await`).
    #[tokio::test]
    async fn send_fire_and_forget_errors_on_closed_sender() {
        let (receiver, sender) = event_loop_notification_channel();
        drop(receiver);

        let tx = Transaction::new::<ConnectMsg>();
        let mut ctx = OpCtx::new(tx, sender.op_execution_sender.clone());

        let outbound = dummy_reply_with_tx(tx);
        let result = ctx
            .send_fire_and_forget(
                std::net::SocketAddr::new(
                    std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
                    1234,
                ),
                outbound,
            )
            .await;

        assert!(
            matches!(result, Err(OpError::NotificationError)),
            "expected NotificationError on closed executor channel, got {result:?}"
        );
    }

    /// Documents the "single-use per `Transaction`" constraint on
    /// Pin the doc claim that a second `send_and_await` on the same
    /// tx hangs forever. The reply helper fires exactly once per tx
    /// (the `completed`/`under_progress` dedup sets short-circuit
    /// subsequent dispatches in `OpManager`); the second
    /// `send_and_await` call has its callback registered but
    /// `forward_pending_op_result_if_completed` never runs.
    ///
    /// The test simulates the dedup effect by holding the second
    /// `reply_sender` alive without firing it. It does NOT guard the
    /// real dedup logic — that lives in `OpManager` and is covered
    /// by integration tests.
    #[tokio::test]
    async fn send_and_await_second_call_hangs_as_documented() {
        use tokio::sync::oneshot;

        let (receiver, sender) = event_loop_notification_channel();
        let EventLoopNotificationsReceiver {
            mut op_execution_receiver,
            ..
        } = receiver;

        let tx = Transaction::new::<ConnectMsg>();
        let mut ctx = OpCtx::new(tx, sender.op_execution_sender.clone());

        // Shutdown signal the test sends once the second call has
        // been observed hanging for the expected window. The executor
        // releases its held `reply_sender_2` only after this fires,
        // avoiding a permanent leak if something goes wrong.
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

        let executor = tokio::spawn(async move {
            // First outbound: fire the terminal reply and let the first
            // `send_and_await` resolve normally.
            let (reply_sender_1, _first, _target_addr_1) = op_execution_receiver
                .recv()
                .await
                .expect("first outbound delivered");
            reply_sender_1
                .try_send(WaiterReply::Reply(dummy_reply_with_tx(tx)))
                .expect("first reply accepted");

            // Second outbound: hold `reply_sender_2` alive — do NOT
            // drop it, do NOT fire it. Models what the real dedup
            // does at the `OpManager` level: the reply callback is
            // installed, `forward_pending_op_result_if_completed`
            // never runs again (the op is already in `completed`),
            // so the reply channel never produces a message.
            let (reply_sender_2, _second, _target_addr_2) = op_execution_receiver
                .recv()
                .await
                .expect("second outbound delivered");

            // Wait for the test to signal it has observed the hang, then
            // drop the held sender cleanly so no resources leak. The
            // `Result` is discarded via `drop` to satisfy the crate-level
            // `clippy::let_underscore_must_use = "deny"` lint.
            drop(shutdown_rx.await);
            drop(reply_sender_2);
        });

        // First call: resolves normally.
        let first = timeout(
            Duration::from_secs(1),
            ctx.send_and_await(dummy_reply_with_tx(tx)),
        )
        .await
        .expect("first send_and_await should complete quickly")
        .expect("first send_and_await should return Ok");
        assert_eq!(first.id(), &tx);

        // Second call: expected to hang until our timeout elapses because
        // the fake executor holds `reply_sender_2` without firing.
        //
        // 500 ms is ~5× the resolution time of the first call under
        // uncontended local runs and ~2.5× what the other three tests
        // give themselves (1 s default timeout, but those complete
        // effectively instantly). That window is wide enough to survive
        // CI overload — the Simulation job runs four fdev sims in
        // parallel on the same runner — without meaningfully slowing
        // the test suite. Keep it at 500 ms; if this becomes flaky,
        // the root cause is scheduler starvation, not the constant.
        let second = timeout(
            Duration::from_millis(500),
            ctx.send_and_await(dummy_reply_with_tx(tx)),
        )
        .await;
        assert!(
            second.is_err(),
            "second send_and_await should have elapsed per the single-use-per-tx doc; got {second:?}"
        );

        // Release the executor so it can clean up. Send errors are
        // ignored — if the executor already dropped its receiver (e.g.,
        // because an earlier `expect` panicked), the shutdown signal is
        // redundant. Explicit `match` is used instead of `let _ =` or
        // `drop(...)` to satisfy both `clippy::let_underscore_must_use =
        // "deny"` (the `Result` is `#[must_use]`) and
        // `clippy::dropping_copy_types` (`Result<(), ()>` is `Copy`).
        match shutdown_tx.send(()) {
            Ok(()) | Err(()) => {}
        }
        executor
            .await
            .expect("executor task should complete without panicking");
    }

    /// Source-grep pin for the fast infra-retry path in
    /// `drive_retry_loop`. A `NotificationError` (local callback
    /// dropped without a reply) is a transient infra hiccup, NOT a
    /// slow peer-stall — it MUST be retried on the SAME peer without
    /// calling `driver.advance()`, so it doesn't burn the per-driver
    /// peer-advancement cap. Reverting to a shape that lumps it in
    /// with `Ok(Err(err))` re-opens the freenet-git mirror's
    /// `test_large_state_put_get` failure (transient startup-window
    /// callback drop → exhausts the streaming cap of 0 advancements →
    /// surfaces as `put failed after 1 attempts`).
    ///
    /// The path also MUST NOT loop forever in a true shutdown
    /// (receiver genuinely dropped) — `MAX_INFRA_RETRIES` caps the
    /// retry count and falls through to the regular `advance()` arm
    /// after exhaustion.
    #[test]
    fn drive_retry_loop_has_fast_infra_retry_path() {
        let src = include_str!("op_ctx.rs");
        // Every assertion reads the production body only, so no assertion's
        // own text can satisfy it — and with the `//` comments stripped, so
        // production PROSE cannot either. Without the strip, `MAX_INFRA_RETRIES`
        // below is satisfied by the arm's own explanatory comment, which
        // survives deleting the code that reads the cap. (Line comments only:
        // this body has no block comment, and no string literal in it contains
        // `//`, so keep needles out of string literals.)
        let raw = crate::operations::route_attempt::driver_test_support::production_fn_body(
            src,
            "pub(crate) async fn drive_retry_loop",
        );
        let body: String = raw
            .lines()
            .map(|line| line.split_once("//").map_or(line, |(code, _)| code))
            .collect::<Vec<_>>()
            .join("\n");
        let body = body.as_str();
        assert!(
            body.contains("MAX_INFRA_RETRIES"),
            "drive_retry_loop's CODE must reference the MAX_INFRA_RETRIES cap \
             (comments are stripped before this check, so naming it only in \
             prose does not count)"
        );
        assert!(
            body.contains("Ok(Err(OpError::NotificationError))"),
            "drive_retry_loop must pattern-match `Ok(Err(OpError::NotificationError))` \
             to route the infra-retry path — bare `Ok(Err(err))` would lump it with \
             real wire errors and call advance()"
        );
        assert!(
            body.contains("&& infra_retries < MAX_INFRA_RETRIES;")
                && body.contains("Ok(Err(OpError::NotificationError)) if infra_retry =>"),
            "the NotificationError arm must be guarded by `infra_retry`, which \
             requires `infra_retries < MAX_INFRA_RETRIES`, so a true shutdown \
             doesn't loop forever burning CPU"
        );
        // The infra-retry arm must `continue` (re-attempt same peer)
        // without calling `driver.advance()` in its body. Carve out a
        // window between the NotificationError pattern and the next
        // `match` (the regular wire_error arm) and assert it doesn't
        // contain `driver.advance()`.
        let infra_arm_start = body
            .find("Ok(Err(OpError::NotificationError)) if infra_retry =>")
            .expect("matched above");
        let next_arm_start = body[infra_arm_start..]
            .find("Ok(Err(err)) => {")
            .expect("regular wire_error arm follows infra-retry arm");
        let infra_arm = &body[infra_arm_start..infra_arm_start + next_arm_start];
        assert!(
            !infra_arm.contains("driver.advance()"),
            "infra-retry arm MUST NOT call driver.advance() — the whole \
             point is to decouple cheap callback-drop retries from the \
             slow peer-stall budget. Arm body:\n{infra_arm}"
        );
        let hook_line = infra_arm
            .lines()
            .position(|l| l.trim_start().starts_with("if !driver.on_infra_retry() {"))
            .expect("infra-retry arm must call driver.on_infra_retry() at statement position");
        let continue_line = infra_arm
            .lines()
            .position(|l| l.trim() == "continue;")
            .expect("infra-retry arm must `continue;`");
        assert!(
            hook_line < continue_line,
            "on_infra_retry must be consulted before the infra-retry `continue;`"
        );
        assert!(
            infra_arm.contains("continue;"),
            "infra-retry arm must `continue;` to re-attempt the same peer \
             with a fresh attempt_tx"
        );
    }

    /// `RetryDriver::attempt_timeout`'s default value is the unscaled
    /// [`OPERATION_TTL`] that non-streaming and pre-#4001 op drivers
    /// (GET / SUBSCRIBE) rely on. Drivers that need a different
    /// per-attempt timeout — currently only PUT, for streaming-payload
    /// scaling per #4001 — must override explicitly. Pin the default so
    /// a refactor that changes the trait can't silently shift behaviour
    /// for the drivers that don't override it.
    #[test]
    fn retry_driver_default_attempt_timeout_is_operation_ttl() {
        struct DefaultDriver;
        impl RetryDriver for DefaultDriver {
            type Terminal = ();
            fn new_attempt_tx(&mut self) -> Transaction {
                unreachable!()
            }
            fn build_request(&mut self, _attempt_tx: Transaction) -> NetMessage {
                unreachable!()
            }
            fn classify(&mut self, _reply: NetMessage) -> AttemptOutcome<()> {
                unreachable!()
            }
            fn advance(&mut self) -> AdvanceOutcome {
                unreachable!()
            }
        }
        let d = DefaultDriver;
        assert_eq!(d.attempt_timeout(), OPERATION_TTL);
    }

    /// Drive `drive_retry_loop` with one attempt whose recorded hop is `hop`
    /// and whose waiter is told that `disconnected` dropped; returns how many
    /// times the driver's `on_attempt_peer_disconnected` ran.
    async fn disconnect_hook_calls(label: &str, disconnected_is_attempted_hop: bool) -> usize {
        use crate::operations::put::PutMsg;
        use crate::operations::route_attempt::driver_test_support::op_manager_with_peers;

        struct HookDriver {
            hook_calls: usize,
        }
        impl RetryDriver for HookDriver {
            type Terminal = ();
            fn new_attempt_tx(&mut self) -> Transaction {
                Transaction::new::<PutMsg>()
            }
            fn build_request(&mut self, attempt_tx: Transaction) -> NetMessage {
                NetMessage::from(PutMsg::Error {
                    id: attempt_tx,
                    cause: "request".to_string(),
                })
            }
            fn classify(&mut self, _reply: NetMessage) -> AttemptOutcome<()> {
                AttemptOutcome::Unexpected
            }
            fn advance(&mut self) -> AdvanceOutcome {
                AdvanceOutcome::Exhausted
            }
            fn on_attempt_peer_disconnected(&mut self, _hop: &crate::ring::PeerKeyLocation) {
                self.hook_calls += 1;
            }
        }

        let (op_manager, mut rx, peers, _guards) = op_manager_with_peers(label, 2).await;
        let hop = peers[0].clone();
        let hop_addr = hop.socket_addr().expect("peer address");
        let other_addr = peers[1].socket_addr().expect("peer address");
        let gone = if disconnected_is_attempted_hop {
            hop_addr
        } else {
            other_addr
        };
        let registry = op_manager.clone();
        tokio::spawn(async move {
            while let Some((reply_tx, msg, _target)) = rx.recv().await {
                registry.attempt_hop_registry().record_hop(msg.id(), &hop);
                reply_tx
                    .try_send(WaiterReply::PeerDisconnected { peer: gone })
                    .expect("the attempt's waiter accepts the signal");
            }
        });
        let mut driver = HookDriver { hook_calls: 0 };
        let outcome = drive_retry_loop(
            &op_manager,
            Transaction::new::<PutMsg>(),
            "put",
            &mut driver,
        )
        .await;
        assert!(matches!(outcome, RetryLoopOutcome::Exhausted(_)));
        driver.hook_calls
    }

    /// `on_attempt_peer_disconnected` runs only for a drop of the ATTEMPTED
    /// hop: a disconnect of some other peer is not this hop's doing and must
    /// not mark the attempt undelivered.
    ///
    /// FALSIFY: move the hook call out of the `blame` check (the other-peer
    /// case then counts 1).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn only_the_attempted_hops_disconnect_calls_the_hook() {
        assert_eq!(
            disconnect_hook_calls("disconnect-hook-other", false).await,
            0,
            "a disconnect of a peer other than the attempted hop must not call the hook"
        );
        assert_eq!(
            disconnect_hook_calls("disconnect-hook-hop", true).await,
            1,
            "a disconnect of the attempted hop calls the hook once"
        );
    }

    /// `send_and_collect_replies` returns a receiver that buffers
    /// multiple inbound replies for the same tx. Used by CONNECT
    /// joiners that fan-in N `ConnectResponse`s from distinct relay
    /// branches against a single outbound `ConnectMsg::Request`.
    ///
    /// Channel-level invariant only: the executor fires three
    /// replies before the caller drains, all three must land in
    /// order.
    #[tokio::test]
    async fn send_and_collect_replies_buffers_multiple_inbound_replies() {
        let (receiver, sender) = event_loop_notification_channel();
        let EventLoopNotificationsReceiver {
            mut op_execution_receiver,
            ..
        } = receiver;

        let tx = Transaction::new::<ConnectMsg>();
        let mut ctx = OpCtx::new(tx, sender.op_execution_sender.clone());

        let executor = tokio::spawn(async move {
            let (reply_sender, outbound, target_addr) = op_execution_receiver
                .recv()
                .await
                .expect("outbound msg should be delivered");
            assert_eq!(outbound.id(), &tx, "outbound msg tx must match the ctx tx");
            assert_eq!(
                target_addr, None,
                "send_and_collect_replies should not specify a target"
            );
            for _ in 0..3 {
                reply_sender
                    .try_send(WaiterReply::Reply(dummy_reply_with_tx(tx)))
                    .expect("capacity-N reply channel should accept all sends within capacity");
            }
            // Hold reply_sender to keep the channel open while the caller drains.
            reply_sender
        });

        let outbound = dummy_reply_with_tx(tx);
        let mut rx = timeout(
            Duration::from_secs(1),
            ctx.send_and_collect_replies(outbound, 4),
        )
        .await
        .expect("send_and_collect_replies should complete quickly")
        .expect("send_and_collect_replies should return Ok");

        let _reply_sender = executor
            .await
            .expect("executor task should complete without panicking");

        for i in 0..3 {
            let reply = timeout(Duration::from_secs(1), rx.recv())
                .await
                .unwrap_or_else(|_| panic!("recv #{i} should yield buffered reply"));
            let reply = expect_reply(reply.unwrap_or_else(|| panic!("recv #{i} returned None")));
            assert_eq!(reply.id(), &tx, "reply #{i} tx must match ctx tx");
        }
    }

    /// `send_to_and_collect_replies` propagates the caller-supplied target
    /// address, mirroring the `send_to_and_await` regression for #3838.
    /// CONNECT slice 2 will use this to route the joiner's outbound
    /// `Request` to the gateway over the wire (not through a local
    /// `InboundMessage` short-circuit).
    #[tokio::test]
    async fn send_to_and_collect_replies_forwards_target_address() {
        use std::net::{IpAddr, Ipv4Addr, SocketAddr};

        let (receiver, sender) = event_loop_notification_channel();
        let EventLoopNotificationsReceiver {
            mut op_execution_receiver,
            ..
        } = receiver;

        let tx = Transaction::new::<ConnectMsg>();
        let mut ctx = OpCtx::new(tx, sender.op_execution_sender.clone());
        let expected_target = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 7)), 9090);

        let executor = tokio::spawn(async move {
            let (reply_sender, outbound, target_addr) = op_execution_receiver
                .recv()
                .await
                .expect("outbound msg should be delivered");
            assert_eq!(outbound.id(), &tx);
            assert_eq!(
                target_addr,
                Some(expected_target),
                "send_to_and_collect_replies must propagate target_addr"
            );
            reply_sender
                .try_send(WaiterReply::Reply(dummy_reply_with_tx(tx)))
                .expect("capacity-N channel accepts first send");
            reply_sender
        });

        let outbound = dummy_reply_with_tx(tx);
        let mut rx = timeout(
            Duration::from_secs(1),
            ctx.send_to_and_collect_replies(expected_target, outbound, 2),
        )
        .await
        .expect("send_to_and_collect_replies should complete quickly")
        .expect("send_to_and_collect_replies should return Ok");

        let _reply_sender = executor
            .await
            .expect("executor task should complete without panicking");

        let reply = expect_reply(
            timeout(Duration::from_secs(1), rx.recv())
                .await
                .expect("recv should yield buffered reply")
                .expect("recv returned None"),
        );
        assert_eq!(reply.id(), &tx);
    }

    /// Capacity-1 collect_replies is the degenerate case: one buffered
    /// reply, then `try_send` fails on the executor side. This pins the
    /// expectation that the caller is free to choose `capacity = 1` if
    /// fan-in turns out to be unnecessary, without a panic from the
    /// `debug_assert!(capacity >= 1)` invariant.
    #[tokio::test]
    async fn send_and_collect_replies_capacity_one_works_like_single_shot() {
        let (receiver, sender) = event_loop_notification_channel();
        let EventLoopNotificationsReceiver {
            mut op_execution_receiver,
            ..
        } = receiver;

        let tx = Transaction::new::<ConnectMsg>();
        let mut ctx = OpCtx::new(tx, sender.op_execution_sender.clone());

        let executor = tokio::spawn(async move {
            let (reply_sender, _outbound, _target_addr) = op_execution_receiver
                .recv()
                .await
                .expect("outbound msg should be delivered");
            reply_sender
                .try_send(WaiterReply::Reply(dummy_reply_with_tx(tx)))
                .expect("capacity-1 channel accepts first send");
            reply_sender
        });

        let outbound = dummy_reply_with_tx(tx);
        let mut rx = ctx
            .send_and_collect_replies(outbound, 1)
            .await
            .expect("send_and_collect_replies should return Ok");

        let _reply_sender = executor.await.expect("executor task should complete");

        let reply = expect_reply(rx.recv().await.expect("first recv should yield reply"));
        assert_eq!(reply.id(), &tx);
    }

    /// A `WaiterReply::Reply` item resolves to the carried `NetMessage`.
    #[tokio::test]
    async fn recv_waiter_reply_returns_reply_on_reply_item() {
        let (_receiver, sender) = event_loop_notification_channel();
        let tx = Transaction::new::<ConnectMsg>();
        let mut ctx = OpCtx::new(tx, sender.op_execution_sender.clone());

        let (waiter_sender, mut rx) = mpsc::channel::<WaiterReply>(1);
        waiter_sender
            .try_send(WaiterReply::Reply(dummy_reply_with_tx(tx)))
            .expect("capacity-1 channel accepts first send");

        let reply = ctx
            .recv_waiter_reply(&mut rx)
            .await
            .expect("Reply item must resolve to Ok");
        assert_eq!(reply.id(), &tx);
    }

    /// `reply_source` names the sender of the last item only if it was a reply
    /// that carried one.
    #[tokio::test]
    async fn reply_source_is_the_sender_of_the_last_reply() {
        let (_receiver, sender) = event_loop_notification_channel();
        let tx = Transaction::new::<ConnectMsg>();
        let mut ctx = OpCtx::new(tx, sender.op_execution_sender.clone());
        let source: SocketAddr = "1.2.3.4:5678".parse().unwrap();
        let named = || WaiterReply::ReplyFrom {
            reply: dummy_reply_with_tx(tx),
            source,
        };
        for after in [
            Some(WaiterReply::Reply(dummy_reply_with_tx(tx))),
            Some(WaiterReply::PeerDisconnected { peer: source }),
            None,
        ] {
            let (waiter_sender, mut rx) = mpsc::channel::<WaiterReply>(2);
            waiter_sender.try_send(named()).unwrap();
            if let Some(after) = after {
                waiter_sender.try_send(after).unwrap();
            }
            drop(waiter_sender);
            assert!(ctx.recv_waiter_reply(&mut rx).await.is_ok());
            assert_eq!(ctx.reply_source(), Some(source));
            let _second = ctx.recv_waiter_reply(&mut rx).await;
            assert_eq!(ctx.reply_source(), None);
        }
    }

    /// A `WaiterReply::PeerDisconnected` item (the prune signal) surfaces as
    /// `OpError::PeerDisconnected` carrying the peer — NOT the FORBIDDEN_MARKER
    /// (#4313). Delivering it before the sender drops is what makes this
    /// deterministic; see the concurrency regression below.
    #[tokio::test]
    async fn recv_waiter_reply_returns_peer_disconnected_signal() {
        let (_receiver, sender) = event_loop_notification_channel();
        let tx = Transaction::new::<ConnectMsg>();
        let mut ctx = OpCtx::new(tx, sender.op_execution_sender.clone());
        let peer: SocketAddr = "1.2.3.4:5678"
            .parse()
            .expect("test peer addr must be valid");

        // Deliver the cause, then drop the sender — mirrors the
        // `TransactionOrphaned` handler's send-before-drop.
        let (waiter_sender, mut rx) = mpsc::channel::<WaiterReply>(1);
        waiter_sender
            .try_send(WaiterReply::PeerDisconnected { peer })
            .expect("capacity-1 channel accepts first send");
        drop(waiter_sender);

        let err = ctx
            .recv_waiter_reply(&mut rx)
            .await
            .expect_err("PeerDisconnected item must surface as Err");
        assert!(
            matches!(err, OpError::PeerDisconnected { peer: p } if p == peer),
            "expected PeerDisconnected({peer}), got: {err:?}"
        );
    }

    /// A bare channel close with no terminal item is a genuine teardown
    /// and falls back to `NotificationError` (pre-#4313 semantics).
    #[tokio::test]
    async fn recv_waiter_reply_falls_back_to_notification_error_on_bare_close() {
        let (_receiver, sender) = event_loop_notification_channel();
        let tx = Transaction::new::<ConnectMsg>();
        let mut ctx = OpCtx::new(tx, sender.op_execution_sender.clone());

        let (waiter_sender, mut rx) = mpsc::channel::<WaiterReply>(1);
        drop(waiter_sender);

        let err = ctx
            .recv_waiter_reply(&mut rx)
            .await
            .expect_err("closed channel must surface as Err");
        assert!(
            matches!(err, OpError::NotificationError),
            "expected NotificationError fallback, got: {err:?}"
        );
    }

    /// #4313 regression: the prune path delivers `PeerDisconnected` through
    /// the channel BEFORE dropping the sender, so a parked driver reads it
    /// deterministically even under multi-thread scheduling. The deleted
    /// orphan-cause registry approach raced a `drop_entry` against this
    /// `recv` and lost ~99.99% of the time, surfacing the FORBIDDEN_MARKER.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn parked_driver_always_observes_peer_disconnected_under_churn() {
        let (_receiver, sender) = event_loop_notification_channel();
        let peer: SocketAddr = "9.9.9.9:9999".parse().expect("valid addr");

        for _ in 0..2_000 {
            let tx = Transaction::new::<ConnectMsg>();
            let mut ctx = OpCtx::new(tx, sender.op_execution_sender.clone());
            let (waiter_sender, mut rx) = mpsc::channel::<WaiterReply>(1);

            let driver = tokio::spawn(async move { ctx.recv_waiter_reply(&mut rx).await });

            // Let the driver actually park on recv() before the wake.
            tokio::task::yield_now().await;

            // Production handler order: send the cause, THEN drop the sender.
            #[allow(clippy::let_underscore_must_use)]
            let _ = waiter_sender.try_send(WaiterReply::PeerDisconnected { peer });
            drop(waiter_sender);

            match driver.await.expect("driver task panicked") {
                Err(OpError::PeerDisconnected { peer: observed }) => {
                    assert_eq!(observed, peer);
                }
                other => panic!("expected PeerDisconnected, got: {other:?}"),
            }
        }
    }

    // -------------------------------------------------------------------------
    // #4001 stream-inactivity timeout regression tests.
    //
    // These drive `await_streaming_attempt` — the core of `drive_retry_loop`'s
    // streaming branch — directly, which avoids standing up an `OpManager`.
    // They run under tokio's `start_paused` virtual clock with `RealTime` as
    // the `TimeSource`; `RealTime::sleep`/`now` delegate to tokio's (paused,
    // auto-advancing) clock, so virtual time advances deterministically when
    // all tasks are idle. This is the same pattern as
    // `renewal_per_attempt_timeout_fires_before_outer_cancel`.
    //
    // `await_streaming_attempt` returns `Ok(reply)` on the terminal reply,
    // `TimeoutCause::StreamStall` on a stream-inactivity stall, and
    // `TimeoutCause::StreamCeiling` on the hard ceiling. The non-streaming
    // `None` arm (a fixed `OPERATION_TTL`/scaled deadline) instead fires
    // `TimeoutCause::Deadline` at the fixed deadline regardless of fragment
    // progress — which is exactly the #4001 self-retry-while-in-flight bug
    // these tests guard against.
    // -------------------------------------------------------------------------

    use crate::operations::stream_progress::{
        STREAM_OP_INACTIVITY_TIMEOUT, StreamProgress, StreamProgressHandle,
    };
    // `TimeSource` is needed for `RealTime::now()` in the elapsed-time asserts.
    use crate::simulation::{RealTime, TimeSource};

    /// Build an `(OpCtx, StreamProgress)` pair plus the executor receiver, all
    /// sharing a fresh `RealTime` (tokio paused clock). The returned handle is
    /// the SAME one bundled in the `StreamProgress` (so its record()/since_last()
    /// read the loop's clock — the #4001 single-epoch invariant). The receiver
    /// lets a test spawn a fake peer that replies on its own schedule.
    fn streaming_attempt_fixture() -> (
        OpCtx,
        Transaction,
        StreamProgressHandle,
        StreamProgress,
        mpsc::Receiver<crate::node::OpExecutionPayload>,
    ) {
        let (receiver, sender) = event_loop_notification_channel();
        let EventLoopNotificationsReceiver {
            op_execution_receiver,
            ..
        } = receiver;
        let tx = Transaction::new::<ConnectMsg>();
        let ctx = OpCtx::new(tx, sender.op_execution_sender.clone());
        let progress = StreamProgress::new(RealTime::new());
        let handle = progress.handle();
        (ctx, tx, handle, progress, op_execution_receiver)
    }

    /// A fragment lands every ~10 s of virtual time for 120 s (well past the
    /// 60 s `OPERATION_TTL` cliff that the OLD fixed-deadline path would fire
    /// at), then the peer replies at ~125 s. The streaming-inactivity path MUST
    /// return the terminal reply (`Ok`) — it MUST NOT time out — because the
    /// inactivity window is continuously reset by progress.
    ///
    /// This FAILS against the pre-#4001 fixed-deadline behaviour: a 60 s
    /// (or even payload-scaled) deadline fires `TimeoutCause::Deadline` at
    /// 60 s while the stream is still flowing, producing the version-conflict
    /// self-retry.
    #[tokio::test(start_paused = true)]
    async fn streaming_put_does_not_retry_while_chunks_flow() {
        let (mut ctx, tx, handle, progress, mut rx) = streaming_attempt_fixture();

        // Fake peer: record progress every 10 s for 120 s, reply at 125 s.
        let producer = tokio::spawn(async move {
            let (reply_sender, _outbound, _target) =
                rx.recv().await.expect("outbound msg should be delivered");
            for _ in 0..12 {
                tokio::time::sleep(Duration::from_secs(10)).await;
                handle.record();
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
            reply_sender
                .try_send(WaiterReply::Reply(dummy_reply_with_tx(tx)))
                .expect("capacity-1 reply channel accepts the reply");
        });

        let outbound = dummy_reply_with_tx(tx);
        let result = await_streaming_attempt(
            &mut ctx,
            outbound,
            &progress,
            crate::operations::STREAMING_ATTEMPT_TIMEOUT_CAP,
        )
        .await;
        assert!(
            result.is_ok(),
            "stream that keeps flowing for 125 s must deliver the terminal \
             reply, not time out — a fixed 60 s deadline would have fired the \
             #4001 self-retry here"
        );
        assert_eq!(result.unwrap().unwrap().id(), &tx);
        producer.await.expect("producer task panicked");
    }

    /// #5838: a streaming attempt run by a client-op driver must keep that
    /// op's shutdown-drain deadline a progress window ahead of its start,
    /// of each fragment, and of its final reply, or a healthy transfer
    /// older than `OPERATION_TTL` is abandoned at SIGTERM. Drives the real
    /// `await_streaming_attempt` inside the real `with_client_op_drain`
    /// scope, so a broken scope (whose note is a silent no-op) fails here.
    #[tokio::test(start_paused = true)]
    async fn streaming_attempt_notes_client_op_progress() {
        use crate::node::op_state_manager_test_support::{
            TAIL_WINDOW, admit_test_client_op, deadlines,
        };
        const PROGRESS_WINDOW: Duration = STREAM_OP_INACTIVITY_TIMEOUT;

        let (mut ctx, tx, handle, progress, mut rx) = streaming_attempt_fixture();
        let registry = deadlines();
        let guard = admit_test_client_op(&registry);
        // An old op: its admission deadline is long past.
        tokio::time::advance(Duration::from_secs(100)).await;
        let t0 = tokio::time::Instant::now();
        assert!(registry.latest_deadline().unwrap() < t0);

        let samples = std::sync::Arc::new(parking_lot::Mutex::new(Vec::new()));
        let observed = samples.clone();
        let observer_registry = registry.clone();
        let peer = tokio::spawn(async move {
            let (reply_sender, _outbound, _target) =
                rx.recv().await.expect("outbound msg should be delivered");
            let sample = |at| {
                observed
                    .lock()
                    .push((at, observer_registry.latest_deadline().unwrap()));
            };
            tokio::time::sleep_until(t0 + Duration::from_millis(500)).await;
            sample(tokio::time::Instant::now()); // before any fragment
            tokio::time::sleep_until(t0 + Duration::from_secs(5)).await;
            handle.record(); // one fragment
            tokio::time::sleep_until(t0 + Duration::from_millis(5100)).await;
            sample(tokio::time::Instant::now());
            // A long quiet phase after the last fragment (still inside the
            // attempt's own inactivity window). The reply's tail window ends
            // before the fragment's would, so the exact-deadline assertion
            // below tells replacing the window from keeping the longer one.
            tokio::time::sleep_until(t0 + Duration::from_secs(100)).await;
            reply_sender
                .try_send(WaiterReply::Reply(dummy_reply_with_tx(tx)))
                .expect("reply channel accepts the reply");
        });
        let result = crate::node::with_client_op_drain(
            guard.drain_handle(),
            await_streaming_attempt(
                &mut ctx,
                dummy_reply_with_tx(tx),
                &progress,
                crate::operations::STREAMING_ATTEMPT_TIMEOUT_CAP,
            ),
        )
        .await;
        let replied = tokio::time::Instant::now();
        assert!(result.is_ok());
        peer.await.expect("peer task panicked");

        let samples = samples.lock().clone();
        assert!(
            samples[0].1 >= t0 + PROGRESS_WINDOW,
            "starting the attempt must extend the drain deadline"
        );
        assert!(
            samples[1].1 >= t0 + Duration::from_secs(5) + PROGRESS_WINDOW,
            "a fragment must extend the drain deadline"
        );
        assert!(
            registry.latest_deadline().unwrap() == replied + TAIL_WINDOW,
            "the final reply must give the op's tail exactly its window"
        );
    }

    /// #5838: a streaming attempt that ends in a stall must not leave its
    /// 240 s streaming window on the client op: the phase end replaces it
    /// with the tail window, as a reply does.
    #[tokio::test(start_paused = true)]
    async fn stalled_streaming_attempt_ends_the_drain_phase() {
        use crate::node::op_state_manager_test_support::{
            TAIL_WINDOW, admit_test_client_op, deadlines,
        };

        let (mut ctx, tx, _handle, progress, mut rx) = streaming_attempt_fixture();
        let registry = deadlines();
        let guard = admit_test_client_op(&registry);
        // The peer accepts the request and then never sends anything.
        let peer = tokio::spawn(async move {
            let delivered = rx.recv().await.expect("outbound msg should be delivered");
            tokio::time::sleep(Duration::from_secs(3600)).await;
            drop(delivered);
        });
        let result = crate::node::with_client_op_drain(
            guard.drain_handle(),
            await_streaming_attempt(
                &mut ctx,
                dummy_reply_with_tx(tx),
                &progress,
                crate::operations::STREAMING_ATTEMPT_TIMEOUT_CAP,
            ),
        )
        .await;
        let ended = tokio::time::Instant::now();
        assert!(matches!(result, Err(TimeoutCause::StreamStall)));
        assert_eq!(
            registry.latest_deadline(),
            Some(ended + TAIL_WINDOW),
            "a stalled attempt must end its drain phase with the tail window"
        );
        peer.abort();
    }

    /// Progress flows for 40 s then stops. The inactivity timeout MUST fire
    /// exactly one window after the last fragment, returning
    /// `TimeoutCause::StreamStall` exactly once. Asserts the stall is
    /// detected on a genuinely dead stream.
    ///
    /// The expected instant is computed from `STREAM_OP_INACTIVITY_TIMEOUT`
    /// rather than written as a literal, so #5432's resizing of that window
    /// (30 s -> 240 s) could not silently invalidate it.
    #[tokio::test(start_paused = true)]
    async fn streaming_put_retries_on_true_stall() {
        let (mut ctx, tx, handle, progress, mut rx) = streaming_attempt_fixture();

        // Fake peer: progress every 10 s for 40 s, then go silent forever
        // (never replies). The inactivity timeout must fire one full window
        // after the last fragment.
        let producer = tokio::spawn(async move {
            let (_reply_sender, _outbound, _target) =
                rx.recv().await.expect("outbound msg should be delivered");
            for _ in 0..4 {
                tokio::time::sleep(Duration::from_secs(10)).await;
                handle.record();
            }
            // Hold the reply sender open but never reply; sleep beyond the
            // ceiling so the task doesn't drop the channel and synthesise a
            // close before the inactivity timeout fires.
            tokio::time::sleep(Duration::from_secs(3600)).await;
        });

        let start = RealTime::new();
        let t0 = start.now();
        let outbound = dummy_reply_with_tx(tx);
        let result = await_streaming_attempt(
            &mut ctx,
            outbound,
            &progress,
            crate::operations::STREAMING_ATTEMPT_TIMEOUT_CAP,
        )
        .await;
        let elapsed = start.now().saturating_sub(t0);
        // Assert the CAUSE, not merely that it failed: a stall reported as a
        // ceiling (or vice versa) is the same class of misattribution #4912 is
        // about, and `is_err()` alone would not notice the two being swapped.
        assert_eq!(
            result.err(),
            Some(TimeoutCause::StreamStall),
            "a stalled stream must be attributed to StreamStall"
        );
        // Stall detected one full inactivity window after the last fragment
        // at 40 s, and well before the 600 s ceiling.
        //
        // Stated in terms of the constant rather than a literal: #5432 resized
        // the window (30 s -> 240 s) because it has to cover the phases in
        // which nothing can record, and a hard-coded 70 s here would have had
        // to be re-guessed. The bound is tight on both sides so a window that
        // silently restarts, or one that stops firing at all, still fails.
        let expected = Duration::from_secs(40) + STREAM_OP_INACTIVITY_TIMEOUT;
        assert!(
            elapsed >= expected && elapsed < expected + Duration::from_secs(5),
            "inactivity stall should fire one window after the last fragment \
             ({expected:?}), got {elapsed:?}"
        );
        producer.abort();
    }

    /// Regression for #5432 — the **pre-upload** no-progress window.
    ///
    /// The originator dispatches no fragment until the loopback relay has run
    /// `relay_put_store_locally`: a wait on the single-threaded
    /// contract-handling queue, then WASM `validate_state`/`update_state`, then
    /// a disk persist of the whole state. For a multi-MiB `fdev website
    /// publish`/`update` payload that regularly exceeds 30 s — and the
    /// inactivity clock is already running, because it starts when
    /// `StreamProgress` is constructed, before the request is even emitted.
    /// So the attempt was killed with zero bytes ever streamed, and since
    /// a stalled streaming PUT gets no further attempt
    /// (`MAX_PEER_ADVANCEMENTS_STREAMING = 0`) that was an immediate
    /// client-visible failure.
    ///
    /// Here NO progress is ever recorded and the reply lands 120 s in — the
    /// contract-handler queue starvation #4912 actually measured on a real
    /// gateway, which is the length this window has to clear to stop killing
    /// PUTs that were about to succeed. This MUST return the reply.
    ///
    /// That figure, not a token "more than 30 s", is the point: it pins the
    /// MAGNITUDE the fix is sized for, so a window nudged back down below the
    /// observed starvation fails here and not only in the arithmetic pin.
    ///
    /// Against the pre-fix 30 s window this FAILS: the first inactivity expiry
    /// at 30 s sees `since_last() == 30 s` and returns `StreamStall`.
    #[tokio::test(start_paused = true)]
    async fn streaming_put_survives_local_store_before_first_fragment() {
        let (mut ctx, tx, _handle, progress, mut rx) = streaming_attempt_fixture();

        // Fake originator: no fragment is ever dispatched (the send loop has
        // not been reached yet), then the terminal reply arrives after a
        // realistic local-store stall — the ~120 s of contract-handling queue
        // starvation #4912 measured on a real gateway.
        let store_took = Duration::from_secs(120);
        let producer = tokio::spawn(async move {
            let (reply_sender, _outbound, _target) =
                rx.recv().await.expect("outbound msg should be delivered");
            tokio::time::sleep(store_took).await;
            reply_sender
                .try_send(WaiterReply::Reply(dummy_reply_with_tx(tx)))
                .expect("capacity-1 reply channel accepts the reply");
        });

        let outbound = dummy_reply_with_tx(tx);
        let result = await_streaming_attempt(
            &mut ctx,
            outbound,
            &progress,
            crate::operations::STREAMING_ATTEMPT_TIMEOUT_CAP,
        )
        .await;
        assert!(
            result.is_ok(),
            "silence before the first fragment is local work, not a dead \
             stream: the attempt must survive it and deliver the reply, \
             got {:?}",
            result.err()
        );
        assert_eq!(result.unwrap().unwrap().id(), &tx);
        producer.await.expect("producer task panicked");
    }

    /// Regression for #5432 — the **post-upload** no-progress window.
    ///
    /// `handle.record()` is only ever called by the originator's outbound
    /// stream send loop, once per fragment dispatched. Once the last fragment
    /// is out nothing records again, yet the operation still has to finish:
    /// remote reassembly, the remote's own WASM execution, further downstream
    /// relay hops (each re-streaming the payload), and the reply's return trip.
    /// A 30 s window could not tell that from a dead stream.
    ///
    /// Here fragments flow for 60 s (the upload), then stop, and the reply
    /// lands 90 s later at 150 s. This MUST return the reply.
    ///
    /// Against the pre-fix 30 s window this FAILS: 30 s after the last fragment
    /// the window confirms `since_last() == 30 s` and returns `StreamStall` at
    /// ~90 s, while the PUT was progressing normally.
    ///
    /// This is the half a floor measured from attempt start cannot fix: for a
    /// payload whose upload outlasts the floor, the floor is already spent when
    /// the last fragment goes out, leaving the same too-short grace behind it.
    /// Sizing the window itself covers both phases at any payload size.
    #[tokio::test(start_paused = true)]
    async fn streaming_put_survives_downstream_work_after_last_fragment() {
        let (mut ctx, tx, handle, progress, mut rx) = streaming_attempt_fixture();

        // Fake originator: 6 fragments over 60 s (the upload completing), then
        // silence while the downstream hops do their work, reply at 150 s.
        let producer = tokio::spawn(async move {
            let (reply_sender, _outbound, _target) =
                rx.recv().await.expect("outbound msg should be delivered");
            for _ in 0..6 {
                tokio::time::sleep(Duration::from_secs(10)).await;
                handle.record();
            }
            tokio::time::sleep(Duration::from_secs(90)).await;
            reply_sender
                .try_send(WaiterReply::Reply(dummy_reply_with_tx(tx)))
                .expect("capacity-1 reply channel accepts the reply");
        });

        let outbound = dummy_reply_with_tx(tx);
        let result = await_streaming_attempt(
            &mut ctx,
            outbound,
            &progress,
            crate::operations::STREAMING_ATTEMPT_TIMEOUT_CAP,
        )
        .await;
        assert!(
            result.is_ok(),
            "silence after the last fragment is downstream work, not a dead \
             stream: the attempt must survive it and deliver the reply, \
             got {:?}",
            result.err()
        );
        assert_eq!(result.unwrap().unwrap().id(), &tx);
        producer.await.expect("producer task panicked");
    }

    /// A long upload followed by downstream work must survive too (#5432).
    ///
    /// This is the case that rules out "just give the attempt a head start":
    /// any grace measured from ATTEMPT START is already spent by the time a
    /// large payload finishes uploading, so the post-upload phase is left with
    /// whatever the bare window allows. Here fragments flow for 300 s — longer
    /// than any plausible fixed head start — and the reply lands 120 s after
    /// the last one, still inside the 600 s ceiling.
    ///
    /// It is the window itself, measured from the last fragment, that has to be
    /// the right size; this test fails against a 30 s window AND against an
    /// attempt-start floor of any value.
    #[tokio::test(start_paused = true)]
    async fn streaming_put_survives_downstream_work_after_a_long_upload() {
        let (mut ctx, tx, handle, progress, mut rx) = streaming_attempt_fixture();

        let producer = tokio::spawn(async move {
            let (reply_sender, _outbound, _target) =
                rx.recv().await.expect("outbound msg should be delivered");
            // 300 s of steady upload.
            for _ in 0..30 {
                tokio::time::sleep(Duration::from_secs(10)).await;
                handle.record();
            }
            // Then downstream work, well inside the window but far past
            // anything a head start would still have left.
            tokio::time::sleep(Duration::from_secs(120)).await;
            reply_sender
                .try_send(WaiterReply::Reply(dummy_reply_with_tx(tx)))
                .expect("capacity-1 reply channel accepts the reply");
        });

        let outbound = dummy_reply_with_tx(tx);
        let result = await_streaming_attempt(
            &mut ctx,
            outbound,
            &progress,
            crate::operations::STREAMING_ATTEMPT_TIMEOUT_CAP,
        )
        .await;
        assert!(
            result.is_ok(),
            "a long upload's downstream phase must get the full inactivity \
             window measured from its OWN last fragment, got {:?}",
            result.err()
        );
        assert_eq!(result.unwrap().unwrap().id(), &tx);
        producer.await.expect("producer task panicked");
    }

    /// The widened window must still leave a stall REACHABLE and correctly
    /// ATTRIBUTED, well short of the ceiling (#5432).
    ///
    /// This is the guard against the obvious wrong fix — widening the window
    /// until stall detection can no longer fire and the 600 s ceiling becomes
    /// the only bound, which would report every dead stream as
    /// `stream_ceiling`: the #4912 misattribution class, reintroduced by the
    /// #5432 fix itself. A stream dead from the outset must be abandoned as
    /// `StreamStall`, at the window, with ceiling headroom to spare.
    #[tokio::test(start_paused = true)]
    async fn streaming_put_stall_stays_reachable_below_the_ceiling() {
        let (mut ctx, tx, _handle, progress, mut rx) = streaming_attempt_fixture();

        // Fake originator: never a fragment, never a reply. Dead from t=0.
        let producer = tokio::spawn(async move {
            let (_reply_sender, _outbound, _target) =
                rx.recv().await.expect("outbound msg should be delivered");
            tokio::time::sleep(Duration::from_secs(7200)).await;
        });

        let start = RealTime::new();
        let t0 = start.now();
        let outbound = dummy_reply_with_tx(tx);
        let result = await_streaming_attempt(
            &mut ctx,
            outbound,
            &progress,
            crate::operations::STREAMING_ATTEMPT_TIMEOUT_CAP,
        )
        .await;
        let elapsed = start.now().saturating_sub(t0);

        assert_eq!(
            result.err(),
            Some(TimeoutCause::StreamStall),
            "a dead stream must still be reported as a stall, not laundered \
             into a ceiling"
        );
        // Tight both ways: the verdict is due exactly one window in, and the
        // gap to the ceiling is what keeps the attribution honest.
        assert!(
            elapsed >= STREAM_OP_INACTIVITY_TIMEOUT
                && elapsed < STREAM_OP_INACTIVITY_TIMEOUT + Duration::from_secs(5),
            "the stall must fire one inactivity window in, got {elapsed:?}"
        );
        assert!(
            elapsed < crate::operations::STREAMING_ATTEMPT_TIMEOUT_CAP,
            "a stall must be reached BEFORE the ceiling, or every dead stream \
             gets reported as a ceiling, got {elapsed:?} against a {:?} ceiling",
            crate::operations::STREAMING_ATTEMPT_TIMEOUT_CAP
        );
        producer.abort();
    }

    /// A stream that records a fragment forever (never replies, so the
    /// inactivity window never expires) MUST still be bounded: the hard 600 s
    /// `STREAMING_ATTEMPT_TIMEOUT_CAP` ceiling fires and returns
    /// `TimeoutCause::StreamCeiling`.
    #[tokio::test(start_paused = true)]
    async fn streaming_put_hard_ceiling_fires() {
        let (mut ctx, tx, handle, progress, mut rx) = streaming_attempt_fixture();

        // Fake peer: keep recording progress every 10 s indefinitely so the
        // inactivity window NEVER expires — only the ceiling can stop it.
        let producer = tokio::spawn(async move {
            let (_reply_sender, _outbound, _target) =
                rx.recv().await.expect("outbound msg should be delivered");
            loop {
                tokio::time::sleep(Duration::from_secs(10)).await;
                handle.record();
            }
        });

        let start = RealTime::new();
        let t0 = start.now();
        let outbound = dummy_reply_with_tx(tx);
        let result = await_streaming_attempt(
            &mut ctx,
            outbound,
            &progress,
            crate::operations::STREAMING_ATTEMPT_TIMEOUT_CAP,
        )
        .await;
        let elapsed = start.now().saturating_sub(t0);
        // Assert the CAUSE, not merely that it failed: reporting a ceiling as
        // a stall (or vice versa) is the misattribution class #4912 is about,
        // and `is_err()` alone would not notice the two being swapped.
        assert_eq!(
            result.err(),
            Some(TimeoutCause::StreamCeiling),
            "the hard ceiling must be attributed to StreamCeiling"
        );
        assert!(
            elapsed >= crate::operations::STREAMING_ATTEMPT_TIMEOUT_CAP,
            "ceiling must fire at/after STREAMING_ATTEMPT_TIMEOUT_CAP (600 s), \
             got {elapsed:?}"
        );
        producer.abort();
    }

    /// A fragment landing just inside the inactivity window keeps the attempt
    /// alive instead of stalling it.
    ///
    /// # What this does NOT cover, despite its history
    ///
    /// This test was written as, and until #5432 was documented as, a pin on
    /// the `since_last` **atomic tiebreak** — the re-check that suppresses a
    /// false stall when a fragment's `Notify` ping is lost. It never exercised
    /// that path. At `window - RACE_SLACK` the `record()` lands strictly BEFORE
    /// the inactivity sleep's deadline, so `notify_one()`'s permit is always
    /// waiting and `select!` resolves on the `notified()` arm; the inactivity
    /// arm, and therefore the atomic re-check, is never reached — at any pass
    /// count or slack value, because the loop restarts the sleep after every
    /// consumed permit, so the sleep can only ever expire a full window after
    /// the last record.
    ///
    /// The re-check is genuinely hard to drive deterministically here: with a
    /// single consumer and `notify_one`, no permit is ever dropped, which is
    /// the condition it defends against. It remains **defensive and unpinned**.
    /// Renamed and re-documented rather than left asserting coverage it does
    /// not provide — a false claim on a lost-wakeup guard is worse than a
    /// visibly weak test, because it stops the next reviewer looking.
    #[tokio::test(start_paused = true)]
    async fn streaming_put_survives_fragment_landing_inside_the_window() {
        // Land the fragment just inside the window.
        const RACE_SLACK: Duration = Duration::from_millis(500);
        let (mut ctx, tx, handle, progress, mut rx) = streaming_attempt_fixture();

        let producer = tokio::spawn(async move {
            let (reply_sender, _outbound, _target) =
                rx.recv().await.expect("outbound msg should be delivered");
            // Two fragments, each landing just before an inactivity boundary.
            //
            // Not the original five: #5432 widened the window, so five would
            // overrun the 600 s ceiling and quietly turn this into a duplicate
            // of the ceiling test. But TWO fit (2 x 239.5 + 5 = 484 s < 600 s),
            // and two is the minimum that distinguishes "the window resets on
            // EVERY fragment" from "the window resets once" — which, for a
            // change that is entirely about window-reset semantics, is the one
            // bit worth keeping.
            for _ in 0..2 {
                tokio::time::sleep(STREAM_OP_INACTIVITY_TIMEOUT - RACE_SLACK).await;
                handle.record();
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
            reply_sender
                .try_send(WaiterReply::Reply(dummy_reply_with_tx(tx)))
                .expect("capacity-1 reply channel accepts the reply");
        });

        let outbound = dummy_reply_with_tx(tx);
        let result = await_streaming_attempt(
            &mut ctx,
            outbound,
            &progress,
            crate::operations::STREAMING_ATTEMPT_TIMEOUT_CAP,
        )
        .await;
        assert!(
            result.is_ok(),
            "a fragment landing inside the inactivity window must reset it, \
             not trigger a false stall"
        );
        assert_eq!(result.unwrap().unwrap().id(), &tx);
        producer.await.expect("producer task panicked");
    }

    /// Control: a driver whose `stream_progress()` returns `None` (every
    /// non-streaming op: GET / SUBSCRIBE / small PUT) is byte-identical to the
    /// pre-#4001 fixed-deadline path — `drive_retry_loop` takes the
    /// `None => tokio::time::timeout(...)` arm. Pin that the default trait hook
    /// is `None` so the streaming branch is never entered for those drivers.
    #[test]
    fn non_streaming_put_uses_fixed_timeout() {
        struct NonStreamingDriver;
        impl RetryDriver for NonStreamingDriver {
            type Terminal = ();
            fn new_attempt_tx(&mut self) -> Transaction {
                unreachable!()
            }
            fn build_request(&mut self, _attempt_tx: Transaction) -> NetMessage {
                unreachable!()
            }
            fn classify(&mut self, _reply: NetMessage) -> AttemptOutcome<()> {
                unreachable!()
            }
            fn advance(&mut self) -> AdvanceOutcome {
                unreachable!()
            }
        }
        assert!(
            NonStreamingDriver.stream_progress().is_none(),
            "non-streaming drivers MUST return None so drive_retry_loop keeps \
             the unchanged fixed-deadline timeout path"
        );

        // Source pin: the `None` arm of the stream_progress branch is the
        // unchanged `tokio::time::timeout` path.
        const SRC: &str = include_str!("op_ctx.rs");
        let loop_pos = SRC
            .find("pub(crate) async fn drive_retry_loop")
            .expect("drive_retry_loop must exist");
        let body = &SRC[loop_pos..];
        let branch_pos = body
            .find("match driver.stream_progress() {")
            .expect("drive_retry_loop must branch on driver.stream_progress()");
        let after = &body[branch_pos..];
        let none_arm = after.find("None =>").expect("None arm must exist");
        let some_arm = after
            .find("Some(progress) =>")
            .expect("Some arm must exist");
        assert!(
            none_arm < some_arm,
            "None arm must precede Some arm in the stream_progress branch"
        );
        let none_body = &after[none_arm..some_arm];
        assert!(
            none_body
                .contains("tokio::time::timeout(attempt_timeout, ctx.send_and_await(request))"),
            "the None arm MUST keep the fixed-deadline \
             tokio::time::timeout path; non-streaming ops must not regress"
        );
    }

    /// Regression pin for #4912: each timeout condition reports the budget
    /// that ACTUALLY governed it, not the driver's fixed `attempt_timeout`.
    ///
    /// Before the fix all three conditions collapsed to `Err(())` and the
    /// shared warning logged `attempt_timeout` unconditionally. On the nova
    /// gateway that printed `timeout_secs=117` for an attempt the stream
    /// inactivity check had abandoned after 30.001 s, with nothing in the log
    /// to explain the gap, which sent the investigation after the wrong
    /// mechanism.
    #[test]
    fn attempt_timeout_budget_matches_the_condition_that_fired() {
        use crate::operations::STREAMING_ATTEMPT_TIMEOUT_CAP;
        use crate::operations::stream_progress::STREAM_OP_INACTIVITY_TIMEOUT;

        // A deliberately distinctive value so a mix-up is unambiguous, and
        // one that matches neither streaming constant.
        let attempt_timeout = Duration::from_secs(117);

        assert_eq!(
            TimeoutCause::Deadline.budget(attempt_timeout, STREAMING_ATTEMPT_TIMEOUT_CAP),
            attempt_timeout,
            "the fixed-deadline path IS bounded by attempt_timeout"
        );
        assert_eq!(
            TimeoutCause::StreamStall.budget(attempt_timeout, STREAMING_ATTEMPT_TIMEOUT_CAP),
            STREAM_OP_INACTIVITY_TIMEOUT,
            "a stream stall is bounded by the inactivity window, NOT attempt_timeout"
        );
        assert_eq!(
            TimeoutCause::StreamCeiling.budget(attempt_timeout, STREAMING_ATTEMPT_TIMEOUT_CAP),
            STREAMING_ATTEMPT_TIMEOUT_CAP,
            "the hard ceiling is bounded by the cap, NOT attempt_timeout"
        );
        // A shortened (retry) ceiling is what the log must report, not the cap.
        let shortened = Duration::from_secs(321);
        assert_eq!(
            TimeoutCause::StreamCeiling.budget(attempt_timeout, shortened),
            shortened,
            "the ceiling reported is the one this attempt actually ran under"
        );

        // The specific #4912 misreport: a stall must never be described
        // using the driver's per-attempt budget.
        assert_ne!(
            TimeoutCause::StreamStall.budget(attempt_timeout, STREAMING_ATTEMPT_TIMEOUT_CAP),
            attempt_timeout,
            "#4912 regression: a stream stall reported as a 117s \
             attempt deadline is exactly the misattribution this fixes"
        );

        // Pin the label VALUES, not just their uniqueness. These strings are an
        // operator-facing interface: a silent rename breaks every saved log
        // filter and dashboard query built on `timeout_kind`.
        assert_eq!(TimeoutCause::Deadline.label(), "attempt_deadline");
        assert_eq!(TimeoutCause::StreamStall.label(), "stream_stall");
        assert_eq!(TimeoutCause::StreamCeiling.label(), "stream_ceiling");
    }

    /// The two streaming abandon paths must stay distinguishable at their
    /// return sites — collapsing them back to one value would reintroduce
    /// #4912's ambiguity even with the enum in place.
    #[test]
    fn streaming_stall_and_ceiling_return_distinct_causes() {
        const SRC: &str = include_str!("op_ctx.rs");
        let fn_pos = SRC
            .find("async fn await_streaming_attempt")
            .expect("await_streaming_attempt must exist");
        let body = &SRC[fn_pos..];
        let end = body
            .find("\npub(crate) async fn drive_retry_loop")
            .expect("await_streaming_attempt must precede drive_retry_loop");
        let body = &body[..end];

        // Check each arm SEPARATELY. Asserting only that both variant names
        // appear somewhere in the function would pass even if the two returns
        // were swapped between arms — which is precisely the misattribution
        // this change exists to prevent.
        let ceiling_arm_start = body
            .find("_ = &mut ceiling =>")
            .expect("the hard-ceiling select arm must exist");
        let ceiling_arm = &body[ceiling_arm_start..];
        // The arm runs up to the next select arm (it also ends the
        // client-op drain phase, #5838, so it is no longer one line).
        let ceiling_arm_end = ceiling_arm
            .find("_ = handle.notified()")
            .expect("the fragment arm must follow the ceiling arm");
        let ceiling_arm = &ceiling_arm[..ceiling_arm_end];
        assert!(
            ceiling_arm.contains("Err(TimeoutCause::StreamCeiling)"),
            "the hard-ceiling arm must report StreamCeiling, got: {ceiling_arm}"
        );

        let stall_arm_start = body
            .find("_ = inactivity =>")
            .expect("the inactivity select arm must exist");
        let stall_arm = &body[stall_arm_start..];
        assert!(
            stall_arm.contains("Err(TimeoutCause::StreamStall)"),
            "the confirmed-stall arm must report StreamStall"
        );
        assert!(
            !stall_arm.contains("StreamCeiling"),
            "the stall arm must not report a ceiling"
        );

        // #5838: every exit ends the client-op drain phase, and a fragment
        // recognised by the fallback refreshes the drain deadline. The
        // reply and stall exits also have behavioural tests; the ceiling
        // exit and the fallback note are pinned here.
        assert!(
            ceiling_arm.contains("note_client_op_phase_end()"),
            "the ceiling arm must end the client-op drain phase"
        );
        let fallback = stall_arm
            .split_once("if elapsed < STREAM_OP_INACTIVITY_TIMEOUT {")
            .expect("the stall arm must keep its since_last fallback")
            .1;
        let fallback = fallback
            .split_once("continue;")
            .expect("the fallback must continue")
            .0;
        assert!(
            fallback.contains("note_client_op_progress(STREAM_OP_INACTIVITY_TIMEOUT)"),
            "a fragment recognised by the fallback must refresh the drain deadline"
        );

        assert!(
            !body.contains("Err(())"),
            "streaming abandon paths must not regress to an untyped Err(()) — \
             that is what made #4912's log unreadable"
        );
    }

    /// Source pin: the shared `outcome="timeout"` warning must report the
    /// condition-specific budget, never `attempt_timeout` unconditionally.
    #[test]
    fn timeout_warning_reports_condition_specific_budget() {
        const SRC: &str = include_str!("op_ctx.rs");
        let loop_pos = SRC
            .find("pub(crate) async fn drive_retry_loop")
            .expect("drive_retry_loop must exist");
        let body = &SRC[loop_pos..];
        let warn_pos = body
            .find("outcome = \"timeout\"")
            .expect("drive_retry_loop must emit the outcome=timeout warning");
        // Bound the window to the warning's own field list by anchoring on its
        // closing message rather than a byte count. A fixed-width slice would
        // panic if it ever landed mid-character — this file contains multibyte
        // punctuation — and would silently widen or narrow as fields are added.
        let msg_anchor = "\"{op_label}: attempt timed out; advancing\"";
        let warn_len = body[warn_pos..]
            .find(msg_anchor)
            .expect("the timeout warning must retain its message literal");
        let window = &body[warn_pos..warn_pos + warn_len];

        assert!(
            window.contains("timeout_kind = cause.label()"),
            "the timeout warning MUST name which condition fired via timeout_kind"
        );
        assert!(
            window.contains("timeout_secs = cause.budget(attempt_timeout, stream_ceiling)"),
            "the timeout warning MUST report the budget that actually governed \
             the attempt, derived from the cause"
        );
        assert!(
            !window.contains("timeout_secs = attempt_timeout.as_secs()"),
            "#4912 regression: logging attempt_timeout unconditionally \
             misreports streaming stalls/ceilings by a wide margin"
        );
        // No measured-duration field here on purpose. An `elapsed_secs` would
        // need the SAME clock the path being timed uses: the streaming path
        // sleeps on the driver's injected `TimeSource` (`VirtualTime` under
        // DST), which `tokio::time::Instant` does not track, so a 30 s virtual
        // stall would log 0. Getting it right means threading a clock through
        // this generic loop for both paths — a design change, not a log tweak.
        // See the follow-up issue referenced on #4916.
        assert!(
            !window.contains("elapsed_secs"),
            "an elapsed_secs field must not be reintroduced without a \
             clock-correct source for BOTH the streaming and non-streaming \
             paths; a wall-clock reading is wrong under VirtualTime"
        );
    }

    /// Regression guard: `send_fire_and_forget` and `send_local_loopback` MUST
    /// drop `response_receiver` BEFORE awaiting `op_execution_sender.send()`,
    /// so `install_pending_op_callback` always observes `is_closed() == true`
    /// on arrival and never inserts a stale slot into `pending_op_results`.
    #[tokio::test]
    async fn fire_and_forget_drops_receiver_before_send_completes() {
        use std::net::{IpAddr, Ipv4Addr, SocketAddr};

        // Structural pin: `drop(response_receiver)` must occur BEFORE
        // `self.op_execution_sender.send(` in both fire-and-forget methods
        // (reverting the explicit drop fails this guard immediately, whereas
        // checking only after `.await` completes would pass even with a named
        // binding dropped at scope exit).
        let src = include_str!("op_ctx.rs");
        let cutoff = src.find("\n#[cfg(test)]").expect("test cutoff");
        let prod = &src[..cutoff];
        for (sig, next_anchor) in [
            (
                "pub async fn send_fire_and_forget(",
                "\n    /// Fire-and-forget loopback:",
            ),
            (
                "pub async fn send_local_loopback(",
                "\n    /// Dispatch `msg` to `target_addr` and return the reply receiver",
            ),
        ] {
            let start = prod.find(sig).unwrap_or_else(|| panic!("missing {sig}"));
            let end = prod[start..]
                .find(next_anchor)
                .unwrap_or_else(|| panic!("missing anchor after {sig}"))
                + start;
            let body = &prod[start..end];
            let drop_pos = body
                .find("drop(response_receiver);")
                .unwrap_or_else(|| panic!("{sig} must drop(response_receiver) before send"));
            let send_pos = body
                .find("self.op_execution_sender")
                .unwrap_or_else(|| panic!("{sig} missing op_execution_sender send"));
            assert!(
                drop_pos < send_pos,
                "{sig} must drop(response_receiver) strictly before enqueueing on op_execution_sender"
            );
        }

        // Behavioral check: both methods deliver a closed callback sender with the expected target.
        let (op_tx, mut op_rx) = mpsc::channel(2);
        let tx = Transaction::new::<ConnectMsg>();
        let target = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)), 9001);
        let mut ctx = OpCtx::new(tx, op_tx);

        ctx.send_fire_and_forget(target, dummy_reply_with_tx(tx))
            .await
            .unwrap();
        let (delivered_sender, _, delivered_target) = op_rx.recv().await.unwrap();
        assert_eq!(delivered_target, Some(target));
        assert!(
            delivered_sender.is_closed(),
            "send_fire_and_forget must deliver an already-closed callback sender"
        );

        ctx.send_local_loopback(dummy_reply_with_tx(tx))
            .await
            .unwrap();
        let (loopback_sender, _, loopback_target) = op_rx.recv().await.unwrap();
        assert_eq!(loopback_target, None);
        assert!(
            loopback_sender.is_closed(),
            "send_local_loopback must deliver an already-closed callback sender"
        );
    }
}
