//! Session actor for client connection refactor
//!
//! This module provides a simplified session actor that manages client sessions
//! and handles efficient 1→N result delivery to multiple clients.
//!
//! # Cache Eviction Strategy
//!
//! The `pending_results` cache uses **lazy evaluation** for cleanup - there is no
//! background task or periodic timer. Eviction happens **only** as a side effect of
//! processing incoming messages.
//!
//! ## How It Works
//!
//! 1. **On every message** (`process_message`): `prune_pending_results()` is called
//! 2. **TTL-based pruning**: Removes entries older than `PENDING_RESULT_TTL` (60s)
//! 3. **Capacity enforcement**: on every insertion, least recently used entries are
//!    evicted until the cache holds at most `MAX_PENDING_RESULTS` (2048) entries and
//!    at most `PENDING_RESULTS_MAX_BYTES` (2 MiB)
//!
//! ## Who reads the cache
//!
//! Only a client that registers for a transaction AFTER its result arrived. Every
//! operation registers its own client before it starts, so that is only a client whose
//! UPDATE was joined to an identical one already in flight (`RequestRouter`). It
//! registers right after joining, unless the node is so busy that the registration waits
//! for room in a queue. If its result has been evicted by then, it gets no reply.
//!
//! So a GET result, which carries a whole contract state, is never cached: nobody
//! registers late for one, and it would evict results that are needed. For a result too
//! large to cache, an error is cached in its place, so that a late client is told to
//! retry instead of waiting forever.
//!
//! ## Tradeoffs
//!
//! **Advantages:**
//! - Simpler implementation - no separate task management required
//! - Cleanup cost is amortized across normal message processing
//! - No overhead when actor is idle
//!
//! **Limitations:**
//! - **Idle memory retention**: During idle periods (no incoming messages), stale
//!   entries remain in memory indefinitely until the next message arrives
//! - **Burst accumulation**: After a burst of activity, cache may sit at max capacity
//!   (its entry count or its byte budget) until next message triggers pruning
//!
//! ## Future Considerations
//!
//! If idle memory retention becomes problematic in production:
//! - Add a background tokio task with periodic cleanup (e.g., every 30s)
//! - Add metrics/monitoring for cache size to detect accumulation patterns

use crate::client_events::{ClientId, HostResponse, HostResult, RequestId};
use crate::contract::{ClientResponsesSender, SessionMessage};
use crate::message::Transaction;
use crate::util::DecisionHashMap;
use crate::util::byte_bounded_lru::ByteBoundedLruCache;
use crate::util::time_source::{InstantTimeSrc, TimeSource};
use freenet_stdlib::client_api::{ContractResponse, ErrorKind};
use freenet_stdlib::prelude::{ContractContainer, ContractWasmAPIVersion};
use std::num::NonZeroUsize;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::Instant;
use tracing::debug;

/// Time-to-live for cached pending results. Entries older than this duration are
/// eligible for removal during pruning (triggered on message processing).
///
/// Note: Due to lazy evaluation, stale entries may persist beyond TTL during idle periods.
const PENDING_RESULT_TTL: Duration = Duration::from_secs(60);

/// Maximum number of cached pending results. When this limit is reached, LRU eviction
/// removes the oldest entry to make room for new ones. The cache is also limited by
/// size, see [`PENDING_RESULTS_MAX_BYTES`].
const MAX_PENDING_RESULTS: NonZeroUsize = NonZeroUsize::new(2048).unwrap();

/// Most bytes of results to cache.
///
/// A contract chooses how large its results are, so the entry count alone does not bound
/// memory. When GET results were cached too, a gateway and a hosted node each peaked at
/// about 80 MB of them, with 500 to 600 entries (replay of three days of logs,
/// 2026-12-20 to 23). What is cached now is mostly UPDATE responses, which carry a state
/// summary, and errors, so the limit is small enough to be the same on every host.
const PENDING_RESULTS_MAX_BYTES: usize = 2 * 1024 * 1024;

/// Most requests of one client that may wait for the same transaction.
///
/// Only identical UPDATEs sent while the first is running share a transaction. A
/// client does that by retrying, or by sending the same change from a few places, so a
/// handful is normal. Each request gets its own copy of the result, all queued at once
/// for the client event loop, whose queue every client shares. A request over the limit
/// is answered with an error at once.
const MAX_JOINED_REQUESTS_PER_CLIENT: usize = 32;

/// Simple session actor for client connection refactor.
///
/// Generic over `T: TimeSource` to enable deterministic testing of cache eviction.
/// For production use, see the type alias [`SessionActorImpl`] which uses real time.
pub struct SessionActor<T: TimeSource> {
    message_rx: mpsc::Receiver<SessionMessage>,
    /// The requests waiting for each transaction's result, in the order they were
    /// registered. A client is listed once per request, because each request needs its
    /// own reply: identical UPDATEs from one client share a transaction. At most
    /// [`MAX_JOINED_REQUESTS_PER_CLIENT`] per client and transaction.
    client_transactions: DecisionHashMap<Transaction, Vec<(ClientId, RequestId)>>,
    /// Requests refused because of [`MAX_JOINED_REQUESTS_PER_CLIENT`].
    refused_joins: u64,
    /// Cache of pending results for late-arriving subscribers.
    ///
    /// Uses lazy evaluation for cleanup - entries are pruned only during message processing.
    /// See module-level documentation for detailed cache eviction strategy and limitations.
    /// Add or change an entry only through [`Self::cache_result`], which enforces the
    /// limits, keeps the byte count exact and marks it most recently used.
    pending_results: ByteBoundedLruCache<Transaction, PendingResult>,
    /// Results evicted, or replaced by an error, because of the byte budget.
    dropped_for_bytes: u64,
    client_responses: ClientResponsesSender,
    /// Time source for cache TTL calculations.
    time_source: T,
}

/// Production type alias using real system time.
pub type SessionActorImpl = SessionActor<InstantTimeSrc>;

#[derive(Clone)]
struct PendingResult {
    result: std::sync::Arc<HostResult>,
    last_accessed: Instant,
}

impl PendingResult {
    fn new(result: std::sync::Arc<HostResult>, now: Instant) -> Self {
        Self {
            result,
            last_accessed: now,
        }
    }

    fn touch(&mut self, now: Instant) {
        self.last_accessed = now;
    }

    /// Bytes counted against the cache's budget, on top of the cache's fixed
    /// overhead per entry. State bytes are counted in full although their buffer may
    /// be shared with the copy sent to the client.
    fn payload_bytes(&self) -> usize {
        host_result_bytes(&self.result)
    }
}

fn is_get_response(result: &HostResult) -> bool {
    matches!(
        result,
        Ok(HostResponse::ContractResponse(
            ContractResponse::GetResponse { .. }
        ))
    )
}

/// Heap bytes held by an operation result. A result of a kind this does not know how
/// to measure counts as `usize::MAX`, so it is never cached.
//
// `wildcard_enum_match_arm` fires on the match expression, so the `allow` has to be on
// the function. The enums are `#[non_exhaustive]`; the variants that carry contract
// data are all listed.
#[allow(clippy::wildcard_enum_match_arm)]
fn host_result_bytes(result: &HostResult) -> usize {
    match result {
        Ok(HostResponse::ContractResponse(response)) => match response {
            ContractResponse::GetResponse {
                contract, state, ..
            } => state
                .size()
                .saturating_add(contract.as_ref().map_or(0, contract_bytes)),
            ContractResponse::UpdateNotification { update, .. } => update.size(),
            ContractResponse::UpdateResponse { summary, .. } => summary.size(),
            ContractResponse::PutResponse { .. }
            | ContractResponse::SubscribeResponse { .. }
            | ContractResponse::NotFound { .. }
            | ContractResponse::UnsubscribeResponse { .. } => 0,
            other => serialized_bytes(other),
        },
        Ok(HostResponse::Ok) => 0,
        // Not operation results, so not expected here.
        Ok(other) => serialized_bytes(other),
        // An error can carry a message written by a contract.
        Err(err) => serialized_bytes(err),
    }
}

fn contract_bytes(contract: &ContractContainer) -> usize {
    // Borrows: `ContractContainer::params()` would copy the parameters.
    let ContractContainer::Wasm(ContractWasmAPIVersion::V1(contract)) = contract else {
        return usize::MAX;
    };
    contract
        .code()
        .data()
        .len()
        .saturating_add(contract.params().as_ref().len())
}

fn serialized_bytes<S: serde::Serialize>(value: &S) -> usize {
    bincode::serialized_size(value)
        .ok()
        .and_then(|size| usize::try_from(size).ok())
        .unwrap_or(usize::MAX)
}

impl SessionActorImpl {
    /// Create a new session actor using real system time.
    ///
    /// This is the production constructor. For testing with controlled time,
    /// use [`SessionActor::with_time_source`].
    pub fn new(
        message_rx: mpsc::Receiver<SessionMessage>,
        client_responses: ClientResponsesSender,
    ) -> Self {
        Self::with_time_source(message_rx, client_responses, InstantTimeSrc::new())
    }
}

impl<T: TimeSource> SessionActor<T> {
    /// Create a new session actor with a custom time source.
    ///
    /// This constructor is primarily intended for testing with [`SharedMockTimeSource`]
    /// to enable deterministic cache eviction testing.
    pub fn with_time_source(
        message_rx: mpsc::Receiver<SessionMessage>,
        client_responses: ClientResponsesSender,
        time_source: T,
    ) -> Self {
        Self {
            message_rx,
            client_transactions: Default::default(),
            refused_joins: 0,
            pending_results: ByteBoundedLruCache::new(
                MAX_PENDING_RESULTS,
                PENDING_RESULTS_MAX_BYTES,
                PendingResult::payload_bytes,
            ),
            dropped_for_bytes: 0,
            client_responses,
            time_source,
        }
    }

    /// Main message processing loop
    pub async fn run(mut self) {
        while let Some(msg) = self.message_rx.recv().await {
            self.process_message(msg).await;
        }
    }

    /// Process a single message.
    ///
    /// Note: This method triggers cache pruning on EVERY message via `prune_pending_results()`.
    /// This is the only mechanism for cache cleanup (lazy evaluation - no background task).
    async fn process_message(&mut self, msg: SessionMessage) {
        self.prune_pending_results();
        match msg {
            SessionMessage::DeliverHostResponse { tx, response } => {
                self.handle_result_delivery(tx, response);
            }
            SessionMessage::DeliverHostResponseWithRequestId {
                tx,
                response,
                request_id,
            } => {
                self.handle_result_delivery_with_request_id(tx, response, request_id);
            }
            SessionMessage::RegisterTransaction {
                tx,
                client_id,
                request_id,
            } => {
                self.register_request(tx, client_id, request_id);
            }
            SessionMessage::ClientDisconnect { client_id } => {
                self.cleanup_client_transactions(client_id);
                debug!(
                    "Cleaned up transactions for disconnected client {}",
                    client_id
                );
            }
            SessionMessage::RegisterClient { client_id, .. } => {
                debug!("Registered client session: {}", client_id);
                // Note: Client registration handled by existing transport layer
            }
            SessionMessage::DeliverResult { tx, result: _ } => {
                debug!(
                    "Session actor received legacy DeliverResult for transaction {}",
                    tx
                );
                // Legacy variant - preserved for compatibility
            }
        }
    }

    /// Make a request wait for the result of `tx`, or answer it now if the result is
    /// already here. Each request is registered once, so each gets one reply.
    fn register_request(&mut self, tx: Transaction, client_id: ClientId, request_id: RequestId) {
        if let Some(mut pending) = self.pending_results.pop(&tx) {
            pending.touch(self.time_source.now());
            let result = pending.result.clone();
            self.cache_result(tx, pending);
            self.deliver_result(tx, vec![(client_id, request_id)], &result);
            return;
        }

        let waiting = self.client_transactions.entry(tx).or_default();
        let from_client = waiting.iter().filter(|(c, _)| *c == client_id).count();
        if from_client >= MAX_JOINED_REQUESTS_PER_CLIENT {
            self.refused_joins += 1;
            if self.refused_joins.is_power_of_two() {
                tracing::info!(
                    %tx,
                    %client_id,
                    %request_id,
                    limit = MAX_JOINED_REQUESTS_PER_CLIENT,
                    total_refused = self.refused_joins,
                    "Refused a request: its client already has the maximum number of \
                     identical requests waiting. Logged at powers of two of the running total"
                );
            }
            let refusal = Err(ErrorKind::OperationError {
                cause: "too many identical requests are already waiting for this operation; \
                        it is still running and they will get its result"
                    .into(),
            }
            .into());
            // A refused delivery is counted and logged by `deliver`.
            self.client_responses
                .deliver(client_id, request_id, refusal);
            return;
        }
        waiting.push((client_id, request_id));

        tracing::info!(
            "Registered transaction {} for client {} (request {}), total requests: {}",
            tx,
            client_id,
            request_id,
            waiting.len()
        );
    }

    /// Send `result` to each of `requests`.
    fn deliver_result(
        &self,
        tx: Transaction,
        requests: Vec<(ClientId, RequestId)>,
        result: &HostResult,
    ) {
        tracing::info!(
            "Delivering result for transaction {} to {} requests",
            tx,
            requests.len()
        );

        if let Ok(HostResponse::ContractResponse(ContractResponse::GetResponse {
            key,
            state,
            ..
        })) = result
        {
            tracing::info!(
                "Contract GET response ready for delivery: contract={} bytes={}",
                key,
                state.as_ref().len()
            );
        }

        for (client_id, request_id) in requests {
            // A refusal is counted and logged by `deliver`.
            if self
                .client_responses
                .deliver(client_id, request_id, result.clone())
            {
                tracing::debug!(
                    "Delivered result for transaction {} to client {} with request correlation {}",
                    tx,
                    client_id,
                    request_id
                );
            }
        }
    }

    /// Answer every request waiting for `tx`, and cache the result for requests that
    /// are registered later.
    fn handle_result_delivery(&mut self, tx: Transaction, result: std::sync::Arc<HostResult>) {
        tracing::debug!(
            "Session actor attempting to deliver result for transaction {}, registered transactions: {}",
            tx,
            self.client_transactions.len()
        );

        self.cache_result(
            tx,
            PendingResult::new(result.clone(), self.time_source.now()),
        );
        if let Some(requests) = self.client_transactions.remove(&tx) {
            self.deliver_result(tx, requests, &result);
        } else {
            tracing::debug!(
                "No clients waiting for transaction result: {}, caching response for deferred delivery",
                tx
            );
        }
    }

    /// Answer only the request `request_id`, leaving others waiting for `tx`.
    fn handle_result_delivery_with_request_id(
        &mut self,
        tx: Transaction,
        result: std::sync::Arc<HostResult>,
        request_id: RequestId,
    ) {
        let request = self.client_transactions.get_mut(&tx).and_then(|waiting| {
            let index = waiting.iter().position(|(_, id)| *id == request_id)?;
            Some(waiting.remove(index))
        });
        let Some(request) = request else {
            tracing::warn!(
                "No client found for transaction {} with request ID {}, falling back to general delivery",
                tx,
                request_id
            );
            self.handle_result_delivery(tx, result);
            return;
        };
        if self.client_transactions.get(&tx).is_some_and(Vec::is_empty) {
            self.client_transactions.remove(&tx);
        }
        self.cache_result(
            tx,
            PendingResult::new(result.clone(), self.time_source.now()),
        );
        self.deliver_result(tx, vec![request], &result);
    }

    /// Clean up client from all transaction mappings on disconnect
    fn cleanup_client_transactions(&mut self, client_id: ClientId) {
        self.client_transactions.retain(|_, waiting| {
            waiting.retain(|(client, _)| *client != client_id);
            !waiting.is_empty()
        });
    }

    /// Cache `entry` as the most recently used, evicting the least recently used
    /// entries over either limit. See the module docs for what is not cached. Results
    /// dropped for the byte budget are counted and logged here.
    fn cache_result(&mut self, tx: Transaction, mut entry: PendingResult) {
        if is_get_response(&entry.result) {
            return;
        }
        let refused = !self.pending_results.would_admit(&entry);
        if refused {
            entry.result = std::sync::Arc::new(Err(ErrorKind::OperationError {
                cause: "the operation finished but its result is too large to keep for a request \
                        that joined it late; retry to get it"
                    .into(),
            }
            .into()));
        }
        let evicted_before = self.pending_results.byte_budget_evictions();
        self.pending_results.put(tx, entry);
        let evicted = self.pending_results.byte_budget_evictions() - evicted_before;

        let before = self.dropped_for_bytes;
        self.dropped_for_bytes += evicted + u64::from(refused);
        // `info`, not `warn`: a client is only affected if it registers late.
        if self.dropped_for_bytes.checked_ilog2() != before.checked_ilog2() {
            tracing::info!(
                %tx,
                evicted,
                refused,
                total_dropped = self.dropped_for_bytes,
                "Session actor result cache is at its byte budget. Logged each time \
                 the running total passes a power of two"
            );
        }
    }

    /// Prune stale pending results based on TTL.
    ///
    /// This is the only cleanup by age - there is no background task. The entry and byte
    /// limits are enforced when an entry is cached.
    /// Called on every message in `process_message()`.
    ///
    /// # Cleanup Strategy (Lazy Evaluation)
    ///
    /// 1. **Skip if empty**: Early return if no cached results
    /// 2. **TTL-based removal**: Remove entries older than `PENDING_RESULT_TTL`, except those
    ///    of transactions that still have waiting clients
    ///
    /// # Lazy Evaluation Implications
    ///
    /// - During idle periods (no messages), stale entries persist in memory
    /// - Cache cleanup happens only when actor receives messages
    /// - Stale entries may remain beyond TTL until next message arrives
    fn prune_pending_results(&mut self) {
        if self.pending_results.iter().next().is_none() {
            return;
        }

        let now = self.time_source.now();
        let stale: Vec<Transaction> = self
            .pending_results
            .iter()
            .filter_map(|(tx, pending)| {
                if self.client_transactions.contains_key(tx) {
                    return None;
                }
                if now.duration_since(pending.last_accessed) > PENDING_RESULT_TTL {
                    Some(*tx)
                } else {
                    None
                }
            })
            .collect();

        for tx in stale {
            self.pending_results.pop(&tx);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client_events::{ClientId, RequestId};
    use crate::config::GlobalExecutor;
    use crate::message::Transaction;
    use crate::operations::put::PutMsg;
    use freenet_stdlib::client_api::HostResponse;
    use freenet_stdlib::prelude::{
        ContractCode, ContractContainer, ContractWasmAPIVersion, Parameters, WrappedContract,
    };
    use std::collections::HashSet;
    use std::sync::Arc;
    use tokio::sync::mpsc;

    #[tokio::test]
    async fn test_session_actor_one_to_many_delivery() {
        use crate::contract::client_responses_channel;

        let (session_tx, session_rx) = mpsc::channel(100);
        let (mut client_responses_rx, client_responses_tx) = client_responses_channel();
        let actor = SessionActor::new(session_rx, client_responses_tx);

        // Start the actor
        let actor_handle = GlobalExecutor::spawn(async move {
            actor.run().await;
        });

        // Register 3 clients for same transaction
        let tx = Transaction::new::<PutMsg>();
        let clients = vec![ClientId::FIRST, ClientId::next(), ClientId::next()];

        let mut request_ids = Vec::new();
        for &client_id in &clients {
            let request_id = RequestId::new();
            request_ids.push(request_id);
            session_tx
                .send(SessionMessage::RegisterTransaction {
                    tx,
                    client_id,
                    request_id,
                })
                .await
                .unwrap();
        }

        // Create test data
        let contract = WrappedContract::new(
            Arc::new(ContractCode::from(vec![1, 2, 3])),
            Parameters::from(vec![4u8, 5u8]),
        );
        let host_result = Ok(HostResponse::ContractResponse(
            freenet_stdlib::client_api::ContractResponse::PutResponse {
                key: *contract.key(),
            },
        ));

        // Send result
        let message = SessionMessage::DeliverHostResponse {
            tx,
            response: std::sync::Arc::new(host_result.clone()),
        };
        session_tx.send(message).await.unwrap();

        // Verify that ALL 3 clients receive the result with proper RequestId correlation (true 1→N delivery)
        let mut received_count = 0;
        let mut received_clients = HashSet::new();
        let mut received_request_ids = HashSet::new();

        while let Ok(timeout_result) = tokio::time::timeout(
            tokio::time::Duration::from_millis(100),
            client_responses_rx.recv(),
        )
        .await
        {
            if let Some((client_id, request_id, received_result)) = timeout_result {
                assert!(clients.contains(&client_id));
                assert!(request_ids.contains(&request_id));

                // Verify result structure without full equality (since PartialEq might not be fully implemented)
                match (&received_result, &host_result) {
                    (Ok(_), Ok(_)) => {}   // Both are Ok variants
                    (Err(_), Err(_)) => {} // Both are Err variants
                    _ => panic!("Result type mismatch: expected same variant (Ok/Err)"),
                }

                received_clients.insert(client_id);
                received_request_ids.insert(request_id);
                received_count += 1;

                tracing::debug!(
                    "Test: Client {} received result with RequestId {} ({}/{})",
                    client_id,
                    request_id,
                    received_count,
                    clients.len()
                );

                if received_count == clients.len() {
                    break;
                }
            } else {
                panic!("Expected client to receive result but channel was closed");
            }
        }

        assert_eq!(
            received_count,
            clients.len(),
            "All {} clients should receive result",
            clients.len()
        );
        assert_eq!(
            received_clients.len(),
            clients.len(),
            "Each client should receive result exactly once"
        );
        assert_eq!(
            received_request_ids.len(),
            clients.len(),
            "Each RequestId should be correlated exactly once"
        );

        // Clean up
        drop(session_tx);
        actor_handle.await.unwrap();
    }

    /// While the client event loop takes nothing, the response queue stops
    /// growing at its capacity (#3333). The actor drops further responses,
    /// counts them and keeps going, on both delivery paths, and delivers again
    /// once the loop is back.
    ///
    /// FALSIFY: make `client_responses_channel` unbounded again (the queue
    /// outgrows its capacity), or make `deliver` wait for room (the actor
    /// stops and the timeout fires).
    #[tokio::test]
    async fn a_stalled_client_event_loop_does_not_grow_the_response_queue_past_its_capacity() {
        use crate::contract::{
            CLIENT_RESPONSES_CAPACITY, client_responses_channel, fill_queue_router_snapshot,
        };

        const OVER: usize = 10;
        async fn answer(actor: &mut SessionActorImpl, by_request_id: bool) -> RequestId {
            let tx = Transaction::new::<PutMsg>();
            let request_id = RequestId::new();
            let response = Arc::new(Ok(HostResponse::Ok));
            actor
                .process_message(SessionMessage::RegisterTransaction {
                    tx,
                    client_id: ClientId::FIRST,
                    request_id,
                })
                .await;
            let delivery = if by_request_id {
                SessionMessage::DeliverHostResponseWithRequestId {
                    tx,
                    response,
                    request_id,
                }
            } else {
                SessionMessage::DeliverHostResponse { tx, response }
            };
            actor.process_message(delivery).await;
            request_id
        }

        let (_session_tx, session_rx) = mpsc::channel(1);
        let (mut responses, responses_tx) = client_responses_channel();
        let mut actor = SessionActor::new(session_rx, responses_tx);
        let mut snapshot = crate::router::Router::new(&[]).snapshot();
        fill_queue_router_snapshot(&mut snapshot);
        let dropped_before = snapshot.client_responses_dropped_total.unwrap();

        let first = answer(&mut actor, false).await;
        tokio::time::timeout(Duration::from_secs(60), async {
            for i in 1..CLIENT_RESPONSES_CAPACITY + OVER {
                answer(&mut actor, i % 2 == 0).await;
            }
        })
        .await
        .expect("a full response queue must not block the session actor");

        assert_eq!(responses.len(), CLIENT_RESPONSES_CAPACITY);
        // Not exact counts: the counters are process-global.
        fill_queue_router_snapshot(&mut snapshot);
        assert!(snapshot.client_responses_dropped_total >= Some(dropped_before + OVER as u64));
        assert!(snapshot.client_response_queue_peak >= Some(CLIENT_RESPONSES_CAPACITY as u64));

        // The oldest responses are the ones kept, and delivery resumes.
        let (_, request_id, _) = responses.recv().await.expect("queued");
        assert_eq!(request_id, first);
        let resumed = answer(&mut actor, false).await;
        let mut last = None;
        while let Ok((_, request_id, _)) = responses.try_recv() {
            last = Some(request_id);
        }
        assert_eq!(last, Some(resumed));
    }

    #[tokio::test]
    async fn test_pending_result_reaches_late_registered_clients() {
        use crate::contract::client_responses_channel;
        use crate::operations::subscribe::SubscribeMsg;
        use freenet_stdlib::client_api::{ContractResponse, HostResponse};
        use freenet_stdlib::prelude::{CodeHash, ContractInstanceId, ContractKey};

        let (session_tx, session_rx) = mpsc::channel(100);
        let (mut client_responses_rx, client_responses_tx) = client_responses_channel();
        let actor = SessionActor::new(session_rx, client_responses_tx);

        let actor_handle = GlobalExecutor::spawn(async move {
            actor.run().await;
        });

        let tx = Transaction::new::<SubscribeMsg>();
        let contract_key = ContractKey::from_id_and_code(
            ContractInstanceId::new([7u8; 32]),
            CodeHash::new([8u8; 32]),
        );
        let host_result = Ok(HostResponse::ContractResponse(
            ContractResponse::SubscribeResponse {
                key: contract_key,
                subscribed: true,
            },
        ));

        // Deliver result before any clients register; this models LocalSubscribeComplete firing
        // before the session actor processes the pending subscription registration.
        session_tx
            .send(SessionMessage::DeliverHostResponse {
                tx,
                response: std::sync::Arc::new(host_result.clone()),
            })
            .await
            .unwrap();

        // First client registers and should receive the cached result.
        let client_one = ClientId::FIRST;
        let request_one = RequestId::new();
        session_tx
            .send(SessionMessage::RegisterTransaction {
                tx,
                client_id: client_one,
                request_id: request_one,
            })
            .await
            .unwrap();

        let (delivered_client_one, delivered_request_one, delivered_result_one) =
            tokio::time::timeout(
                tokio::time::Duration::from_millis(200),
                client_responses_rx.recv(),
            )
            .await
            .expect("session actor failed to deliver cached result to first client")
            .expect("client response channel closed unexpectedly");
        assert_eq!(delivered_client_one, client_one);
        assert_eq!(delivered_request_one, request_one);
        match delivered_result_one {
            Ok(HostResponse::ContractResponse(ContractResponse::SubscribeResponse {
                key,
                subscribed,
            })) => {
                assert_eq!(key, contract_key);
                assert!(subscribed);
            }
            other => panic!("unexpected result delivered to first client: {:?}", other),
        }

        // Second client registers later; we expect the cached result to still be available.
        let client_two = ClientId::next();
        let request_two = RequestId::new();
        session_tx
            .send(SessionMessage::RegisterTransaction {
                tx,
                client_id: client_two,
                request_id: request_two,
            })
            .await
            .unwrap();

        let (delivered_client_two, delivered_request_two, delivered_result_two) =
            tokio::time::timeout(
                tokio::time::Duration::from_millis(200),
                client_responses_rx.recv(),
            )
            .await
            .expect("pending result was not delivered to late-registered client")
            .expect("client response channel closed unexpectedly for late registrant");
        assert_eq!(delivered_client_two, client_two);
        assert_eq!(delivered_request_two, request_two);
        match delivered_result_two {
            Ok(HostResponse::ContractResponse(ContractResponse::SubscribeResponse {
                key,
                subscribed,
            })) => {
                assert_eq!(key, contract_key);
                assert!(subscribed);
            }
            other => panic!(
                "unexpected result delivered to late-registered client: {:?}",
                other
            ),
        }

        actor_handle.abort();
    }

    #[tokio::test]
    async fn test_pending_result_delivered_after_registration() {
        use crate::contract::client_responses_channel;

        let (session_tx, session_rx) = mpsc::channel(100);
        let (mut client_responses_rx, client_responses_tx) = client_responses_channel();
        let actor = SessionActor::new(session_rx, client_responses_tx);

        let actor_handle = GlobalExecutor::spawn(async move {
            actor.run().await;
        });

        let tx = Transaction::new::<PutMsg>();
        let client_id = ClientId::FIRST;
        let request_id = RequestId::new();
        let host_result = Arc::new(Ok(HostResponse::Ok));

        session_tx
            .send(SessionMessage::DeliverHostResponse {
                tx,
                response: host_result.clone(),
            })
            .await
            .unwrap();

        // Ensure the actor processes the pending result before registration.
        tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;

        session_tx
            .send(SessionMessage::RegisterTransaction {
                tx,
                client_id,
                request_id,
            })
            .await
            .unwrap();

        let delivered = tokio::time::timeout(
            tokio::time::Duration::from_millis(200),
            client_responses_rx.recv(),
        )
        .await
        .expect("Timed out waiting for pending result delivery")
        .expect("Client response channel closed unexpectedly");

        let (returned_client, returned_request, returned_result) = delivered;
        assert_eq!(returned_client, client_id);
        assert_eq!(returned_request, request_id);
        match returned_result {
            Ok(HostResponse::Ok) => {}
            other => panic!(
                "Unexpected result delivered. got={:?}, expected=Ok(HostResponse::Ok)",
                other
            ),
        }

        drop(session_tx);
        actor_handle.await.unwrap();
    }

    #[tokio::test]
    async fn test_session_actor_client_disconnect_cleanup() {
        use crate::contract::client_responses_channel;

        let (_session_tx, session_rx) = mpsc::channel(100);
        let (_client_responses_rx, client_responses_tx) = client_responses_channel();
        let mut actor = SessionActor::new(session_rx, client_responses_tx);

        // Register client for transaction
        let tx = Transaction::new::<PutMsg>();
        let client_id = ClientId::FIRST;
        let request_id = RequestId::new();

        // Two requests of this client and one of another wait for `tx`; only this
        // client waits for `tx2`.
        let tx2 = Transaction::new::<PutMsg>();
        let other = (ClientId::next(), RequestId::new());
        actor.register_request(tx, client_id, request_id);
        actor.register_request(tx, other.0, other.1);
        actor.register_request(tx, client_id, RequestId::new());
        actor.register_request(tx2, client_id, RequestId::new());
        assert_eq!(actor.client_transactions[&tx].len(), 3);
        assert_eq!(actor.client_transactions[&tx2].len(), 1);

        // Simulate client disconnect
        actor.cleanup_client_transactions(client_id);

        // All of its requests are gone, and the other client's is not.
        assert_eq!(actor.client_transactions[&tx], [other]);
        assert!(!actor.client_transactions.contains_key(&tx2));
    }

    #[tokio::test]
    async fn test_session_actor_handles_all_message_types() {
        use crate::contract::client_responses_channel;

        let (session_tx, session_rx) = mpsc::channel(100);
        let (_client_responses_rx, client_responses_tx) = client_responses_channel();
        let actor = SessionActor::new(session_rx, client_responses_tx);

        // Start the actor
        let actor_handle = GlobalExecutor::spawn(async move {
            actor.run().await;
        });

        // Test RegisterClient
        let client_id = ClientId::FIRST;
        let request_id = RequestId::new();
        let (transport_tx, _transport_rx) = mpsc::unbounded_channel();

        session_tx
            .send(SessionMessage::RegisterClient {
                client_id,
                request_id,
                transport_tx,
                token: None,
            })
            .await
            .unwrap();

        // Test RegisterTransaction
        let tx = Transaction::new::<PutMsg>();
        let request_id = RequestId::new();
        session_tx
            .send(SessionMessage::RegisterTransaction {
                tx,
                client_id,
                request_id,
            })
            .await
            .unwrap();

        // Test ClientDisconnect
        session_tx
            .send(SessionMessage::ClientDisconnect { client_id })
            .await
            .unwrap();

        // Give actor time to process all messages
        tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;

        // Clean up
        drop(session_tx);
        actor_handle.await.unwrap();
    }

    #[tokio::test]
    async fn test_request_id_correlation_isolation() {
        use crate::contract::client_responses_channel;

        let (session_tx, session_rx) = mpsc::channel(100);
        let (mut client_responses_rx, client_responses_tx) = client_responses_channel();
        let actor = SessionActor::new(session_rx, client_responses_tx);

        // Start the actor
        let actor_handle = GlobalExecutor::spawn(async move {
            actor.run().await;
        });

        // Test RequestId correlation isolation between different transactions
        let tx1 = Transaction::new::<PutMsg>();
        let tx2 = Transaction::new::<PutMsg>();
        let client_id = ClientId::FIRST;

        let request_id1 = RequestId::new();
        let request_id2 = RequestId::new();

        // Register same client for two different transactions with different RequestIds
        session_tx
            .send(SessionMessage::RegisterTransaction {
                tx: tx1,
                client_id,
                request_id: request_id1,
            })
            .await
            .unwrap();

        session_tx
            .send(SessionMessage::RegisterTransaction {
                tx: tx2,
                client_id,
                request_id: request_id2,
            })
            .await
            .unwrap();

        // Create test contract keys
        let contract1 = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            Arc::new(ContractCode::from([1u8; 32].to_vec())),
            Parameters::from([].as_slice()),
        )));
        let contract2 = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            Arc::new(ContractCode::from([2u8; 32].to_vec())),
            Parameters::from([].as_slice()),
        )));

        // Create test results
        let result1 = Ok(HostResponse::ContractResponse(
            freenet_stdlib::client_api::ContractResponse::PutResponse {
                key: contract1.key(),
            },
        ));
        let result2 = Ok(HostResponse::ContractResponse(
            freenet_stdlib::client_api::ContractResponse::PutResponse {
                key: contract2.key(),
            },
        ));

        // Send results for both transactions
        session_tx
            .send(SessionMessage::DeliverHostResponse {
                tx: tx1,
                response: std::sync::Arc::new(result1.clone()),
            })
            .await
            .unwrap();

        session_tx
            .send(SessionMessage::DeliverHostResponse {
                tx: tx2,
                response: std::sync::Arc::new(result2.clone()),
            })
            .await
            .unwrap();

        // Verify RequestId correlation is preserved correctly
        let mut received_correlations = Vec::new();

        for _ in 0..2 {
            if let Ok(Some((received_client_id, received_request_id, _received_result))) =
                tokio::time::timeout(
                    tokio::time::Duration::from_millis(100),
                    client_responses_rx.recv(),
                )
                .await
            {
                assert_eq!(received_client_id, client_id);
                received_correlations.push(received_request_id);
            } else {
                panic!("Expected to receive result with RequestId correlation");
            }
        }

        // Verify both RequestIds were received
        assert!(received_correlations.contains(&request_id1));
        assert!(received_correlations.contains(&request_id2));
        assert_eq!(received_correlations.len(), 2);

        tracing::debug!(
            "RequestId correlation isolation test passed: {:?}",
            received_correlations
        );

        // Clean up
        drop(session_tx);
        actor_handle.await.unwrap();
    }

    /// Route `request_id` through the real deduplication layer and register it
    /// with the actor, as the client event loop does for an UPDATE. Returns the
    /// transaction and whether it is a new one.
    async fn send_same_update(
        router: &crate::node::RequestRouter,
        actor: &mut SessionActorImpl,
        client_id: ClientId,
        request_id: RequestId,
    ) -> (Transaction, bool) {
        use freenet_stdlib::prelude::{
            CodeHash, ContractInstanceId, ContractKey, RelatedContracts, StateDelta, UpdateData,
        };
        let (tx, is_new) = router
            .route_request(crate::node::DeduplicatedRequest::Update {
                key: ContractKey::from_id_and_code(
                    ContractInstanceId::new([1; 32]),
                    CodeHash::new([2; 32]),
                ),
                update_data: UpdateData::Delta(StateDelta::from(vec![3])),
                related_contracts: RelatedContracts::new(),
                client_id,
                request_id,
            })
            .await
            .unwrap();
        actor
            .process_message(SessionMessage::RegisterTransaction {
                tx,
                client_id,
                request_id,
            })
            .await;
        (tx, is_new)
    }

    /// A client that sends the same UPDATE again while the first is running gets a
    /// reply to each request, in the order it sent them. Keeping one request per
    /// client left the first one without a reply forever.
    #[tokio::test]
    async fn same_client_joined_requests_each_get_a_response() {
        let (_session_tx, session_rx) = mpsc::channel(1);
        let (mut responses, responses_tx) = crate::contract::client_responses_channel();
        let mut actor = SessionActor::new(session_rx, responses_tx);
        let router = crate::node::RequestRouter::new();

        let client = ClientId::next();
        let other = ClientId::next();
        let sent = [client, other, client].map(|client| (client, RequestId::new()));
        let mut txs = Vec::new();
        for (client_id, request_id) in sent {
            txs.push(send_same_update(&router, &mut actor, client_id, request_id).await);
        }
        let tx = txs[0].0;
        assert_eq!(txs, [(tx, true), (tx, false), (tx, false)], "not joined");

        let response = Arc::new(Ok(HostResponse::Ok));
        for _ in 0..2 {
            // The second delivery finds nobody waiting.
            actor
                .process_message(SessionMessage::DeliverHostResponse {
                    tx,
                    response: response.clone(),
                })
                .await;
        }

        let mut answered = Vec::new();
        while let Ok((client_id, request_id, result)) = responses.try_recv() {
            assert!(result.is_ok());
            answered.push((client_id, request_id));
        }
        assert_eq!(answered, sent);
        assert!(actor.client_transactions.is_empty());
    }

    /// A request that was joined to a running UPDATE but is registered only after the
    /// result arrived gets that result, although its client already got a reply to an
    /// earlier request.
    #[tokio::test]
    async fn same_client_request_joining_after_completion_gets_the_result() {
        let (_session_tx, session_rx) = mpsc::channel(1);
        let (mut responses, responses_tx) = crate::contract::client_responses_channel();
        let mut actor = SessionActor::new(session_rx, responses_tx);
        let router = crate::node::RequestRouter::new();

        let client_id = ClientId::next();
        let first = RequestId::new();
        let (tx, _) = send_same_update(&router, &mut actor, client_id, first).await;
        actor
            .process_message(SessionMessage::DeliverHostResponse {
                tx,
                response: Arc::new(Ok(HostResponse::Ok)),
            })
            .await;
        assert_eq!(responses.try_recv().expect("first reply").1, first);

        for _ in 0..2 {
            let late = RequestId::new();
            let joined = send_same_update(&router, &mut actor, client_id, late).await;
            assert_eq!(joined, (tx, false), "not joined");
            let (to, request_id, result) = responses.try_recv().expect("late reply");
            assert_eq!((to, request_id), (client_id, late));
            assert!(result.is_ok());
            assert!(responses.try_recv().is_err(), "one reply per request");
        }
        assert!(actor.client_transactions.is_empty());
    }

    /// Over the limit, a further identical request is answered with an error at once
    /// instead of waiting, while those within it, and another client's, get the result.
    #[tokio::test]
    async fn joined_requests_over_the_limit_are_refused_with_an_error() {
        let (_session_tx, session_rx) = mpsc::channel(1);
        let (mut responses, responses_tx) = crate::contract::client_responses_channel();
        let mut actor = SessionActor::new(session_rx, responses_tx);

        let tx = Transaction::new::<PutMsg>();
        let client = ClientId::next();
        let mut waiting: Vec<_> = (0..MAX_JOINED_REQUESTS_PER_CLIENT)
            .map(|_| (client, RequestId::new()))
            .collect();
        for (client_id, request_id) in &waiting {
            actor.register_request(tx, *client_id, *request_id);
        }
        assert!(responses.try_recv().is_err(), "refused within the limit");

        let over = RequestId::new();
        actor.register_request(tx, client, over);
        let (to, request_id, result) = responses.try_recv().expect("refused at once");
        assert_eq!((to, request_id), (client, over));
        assert!(result.unwrap_err().to_string().contains("too many"));
        assert_eq!(actor.refused_joins, 1);

        let other = (ClientId::next(), RequestId::new());
        actor.register_request(tx, other.0, other.1);
        waiting.push(other);

        actor.handle_result_delivery(tx, Arc::new(Ok(HostResponse::Ok)));
        let mut answered = Vec::new();
        while let Ok((client_id, request_id, result)) = responses.try_recv() {
            assert!(result.is_ok());
            answered.push((client_id, request_id));
        }
        assert_eq!(answered, waiting);
    }

    /// Delivery to one request leaves the client's other request waiting.
    #[tokio::test]
    async fn delivery_by_request_id_answers_only_that_request() {
        let (_session_tx, session_rx) = mpsc::channel(1);
        let (mut responses, responses_tx) = crate::contract::client_responses_channel();
        let mut actor = SessionActor::new(session_rx, responses_tx);

        let tx = Transaction::new::<PutMsg>();
        let [first, second] = [RequestId::new(), RequestId::new()];
        actor.register_request(tx, ClientId::FIRST, first);
        actor.register_request(tx, ClientId::FIRST, second);
        for request_id in [second, first] {
            actor
                .process_message(SessionMessage::DeliverHostResponseWithRequestId {
                    tx,
                    response: Arc::new(Ok(HostResponse::Ok)),
                    request_id,
                })
                .await;
            assert_eq!(responses.try_recv().expect("delivered").1, request_id);
            assert!(responses.try_recv().is_err());
        }
        assert!(actor.client_transactions.is_empty());
    }

    // =========================================================================
    // Cache eviction tests using SharedMockTimeSource
    // =========================================================================

    mod cache_eviction {
        use super::*;
        use crate::contract::client_responses_channel;
        use crate::util::time_source::SharedMockTimeSource;

        /// Helper to create an actor with controlled time for cache eviction tests.
        fn create_test_actor_with_time(
            time_source: SharedMockTimeSource,
        ) -> (
            mpsc::Sender<SessionMessage>,
            SessionActor<SharedMockTimeSource>,
        ) {
            let (session_tx, session_rx) = mpsc::channel(100);
            let (_client_responses_rx, client_responses_tx) = client_responses_channel();
            let actor =
                SessionActor::with_time_source(session_rx, client_responses_tx, time_source);
            (session_tx, actor)
        }

        #[tokio::test]
        async fn test_pending_result_ttl_expiration() {
            // Test that entries older than PENDING_RESULT_TTL (60s) are pruned
            let time_source = SharedMockTimeSource::new();
            let (_session_tx, mut actor) = create_test_actor_with_time(time_source.clone());

            // Add a pending result directly
            let tx = Transaction::new::<PutMsg>();
            let result = Arc::new(Ok(HostResponse::Ok));
            let now = time_source.now();
            actor
                .pending_results
                .put(tx, PendingResult::new(result, now));

            // Verify the entry exists
            assert!(actor.pending_results.contains_key(&tx));
            assert_eq!(actor.pending_results.len(), 1);

            // Advance time by 30 seconds (less than TTL) - should NOT prune
            time_source.advance_time(Duration::from_secs(30));
            actor.prune_pending_results();
            assert!(
                actor.pending_results.contains_key(&tx),
                "Entry should still exist before TTL expires"
            );

            // Advance time past TTL (another 31 seconds = 61 total)
            time_source.advance_time(Duration::from_secs(31));
            actor.prune_pending_results();
            assert!(
                !actor.pending_results.contains_key(&tx),
                "Entry should be pruned after TTL expires"
            );
            assert_eq!(actor.pending_results.len(), 0);
        }

        #[tokio::test]
        async fn test_active_transaction_not_pruned() {
            // Test that entries with active client transactions are NOT pruned even past TTL
            let time_source = SharedMockTimeSource::new();
            let (_session_tx, mut actor) = create_test_actor_with_time(time_source.clone());

            // Add a pending result and register a client for it
            let tx = Transaction::new::<PutMsg>();
            let client_id = ClientId::FIRST;
            let request_id = RequestId::new();
            let result = Arc::new(Ok(HostResponse::Ok));
            let now = time_source.now();

            actor
                .pending_results
                .put(tx, PendingResult::new(result, now));
            actor
                .client_transactions
                .insert(tx, vec![(client_id, request_id)]);

            // Advance time past TTL
            time_source.advance_time(Duration::from_secs(120));
            actor.prune_pending_results();

            // Entry should NOT be pruned because there's an active client waiting
            assert!(
                actor.pending_results.contains_key(&tx),
                "Active transaction should not be pruned even past TTL"
            );
        }

        #[tokio::test]
        async fn test_lru_eviction_at_capacity() {
            // Test that when cache reaches MAX_PENDING_RESULTS, oldest entry is evicted
            let time_source = SharedMockTimeSource::new();
            let (_session_tx, mut actor) = create_test_actor_with_time(time_source.clone());

            // Fill cache to capacity (MAX_PENDING_RESULTS = 2048)
            // For test efficiency, we'll manually set up a scenario near capacity
            let mut oldest_tx = None;
            for i in 0..MAX_PENDING_RESULTS.get() {
                let tx = Transaction::new::<PutMsg>();
                let result = Arc::new(Ok(HostResponse::Ok));
                let now = time_source.now();
                actor
                    .pending_results
                    .put(tx, PendingResult::new(result, now));

                if i == 0 {
                    oldest_tx = Some(tx);
                }

                // Advance time slightly so each entry has a different timestamp
                time_source.advance_time(Duration::from_millis(1));
            }

            assert_eq!(actor.pending_results.len(), MAX_PENDING_RESULTS.get());
            assert!(oldest_tx.is_some());
            assert!(actor.pending_results.contains_key(&oldest_tx.unwrap()));

            // Add one more entry - this should trigger LRU eviction
            let new_tx = Transaction::new::<PutMsg>();
            let result = Arc::new(Ok(HostResponse::Ok));
            let now = time_source.now();
            actor
                .pending_results
                .put(new_tx, PendingResult::new(result, now));

            // The oldest entry should have been evicted
            assert!(
                !actor.pending_results.contains_key(&oldest_tx.unwrap()),
                "Oldest entry should be evicted when at capacity"
            );
            assert!(
                actor.pending_results.contains_key(&new_tx),
                "Newly added entry should exist"
            );
        }

        #[tokio::test]
        async fn test_touch_updates_last_accessed() {
            // Test that touching an entry updates its last_accessed time
            let time_source = SharedMockTimeSource::new();
            let (_session_tx, mut actor) = create_test_actor_with_time(time_source.clone());

            // Add a pending result
            let tx = Transaction::new::<PutMsg>();
            let result = Arc::new(Ok(HostResponse::Ok));
            let initial_time = time_source.now();
            actor
                .pending_results
                .put(tx, PendingResult::new(result, initial_time));

            let initial_accessed = actor.pending_results.get(&tx).unwrap().last_accessed;
            assert_eq!(initial_accessed, initial_time);

            // Advance time and touch the entry
            time_source.advance_time(Duration::from_secs(30));
            let touch_time = time_source.now();
            let mut entry = actor.pending_results.pop(&tx).unwrap();
            entry.touch(touch_time);
            actor.cache_result(tx, entry);

            let updated_accessed = actor.pending_results.get(&tx).unwrap().last_accessed;
            assert_eq!(updated_accessed, touch_time);
            assert!(updated_accessed > initial_accessed);
        }

        #[tokio::test]
        async fn test_lazy_eviction_only_on_message_processing() {
            // Test that stale entries persist until a message triggers pruning
            let time_source = SharedMockTimeSource::new();
            let (session_tx, actor) = create_test_actor_with_time(time_source.clone());

            // We need to run the actor to test lazy eviction
            let actor_handle = GlobalExecutor::spawn(async move {
                actor.run().await;
            });

            // Register a transaction so we can send a result
            let tx = Transaction::new::<PutMsg>();
            let client_id = ClientId::FIRST;
            let request_id = RequestId::new();

            // First, deliver a result (which will cache it)
            let result = Arc::new(Ok(HostResponse::Ok));
            session_tx
                .send(SessionMessage::DeliverHostResponse {
                    tx,
                    response: result,
                })
                .await
                .unwrap();

            // Give actor time to process
            tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;

            // Advance time past TTL
            time_source.advance_time(Duration::from_secs(120));

            // At this point, the entry is stale but hasn't been pruned yet
            // because no message has triggered pruning

            // Send a new message to trigger pruning
            let new_tx = Transaction::new::<PutMsg>();
            session_tx
                .send(SessionMessage::RegisterTransaction {
                    tx: new_tx,
                    client_id,
                    request_id,
                })
                .await
                .unwrap();

            // Give actor time to process and prune
            tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;

            // Clean up
            drop(session_tx);
            actor_handle.await.unwrap();
        }

        #[tokio::test]
        async fn test_multiple_entries_ttl_selective_pruning() {
            // Test that only stale entries are pruned, recent ones kept
            let time_source = SharedMockTimeSource::new();
            let (_session_tx, mut actor) = create_test_actor_with_time(time_source.clone());

            // Add first entry
            let tx1 = Transaction::new::<PutMsg>();
            let result1 = Arc::new(Ok(HostResponse::Ok));
            let time1 = time_source.now();
            actor
                .pending_results
                .put(tx1, PendingResult::new(result1, time1));

            // Advance time by 50 seconds
            time_source.advance_time(Duration::from_secs(50));

            // Add second entry
            let tx2 = Transaction::new::<PutMsg>();
            let result2 = Arc::new(Ok(HostResponse::Ok));
            let time2 = time_source.now();
            actor
                .pending_results
                .put(tx2, PendingResult::new(result2, time2));

            // Advance time by 15 seconds (total 65s since tx1, 15s since tx2)
            time_source.advance_time(Duration::from_secs(15));

            // Prune - tx1 should be removed (65s > 60s TTL), tx2 should remain (15s < 60s)
            actor.prune_pending_results();

            assert!(
                !actor.pending_results.contains_key(&tx1),
                "First entry should be pruned (65s old)"
            );
            assert!(
                actor.pending_results.contains_key(&tx2),
                "Second entry should remain (15s old)"
            );
        }

        #[tokio::test]
        async fn duplicate_register_transaction_cleans_up_maps_and_allows_ttl_prune() {
            let time_source = SharedMockTimeSource::new();
            let (_session_tx, mut actor) = create_test_actor_with_time(time_source.clone());

            let tx = Transaction::new::<PutMsg>();
            let client_id = ClientId::FIRST;
            let req1 = RequestId::new();
            let req2 = RequestId::new();
            let result = Arc::new(Ok(HostResponse::Ok));

            actor
                .process_message(SessionMessage::RegisterTransaction {
                    tx,
                    client_id,
                    request_id: req1,
                })
                .await;
            actor
                .process_message(SessionMessage::DeliverHostResponse {
                    tx,
                    response: result,
                })
                .await;
            assert!(!actor.client_transactions.contains_key(&tx));
            assert!(actor.pending_results.contains_key(&tx));

            // Another request of a client that already got the result must not leave a
            // stale entry in client_transactions, nor pin pending_results past PENDING_RESULT_TTL.
            actor
                .process_message(SessionMessage::RegisterTransaction {
                    tx,
                    client_id,
                    request_id: req2,
                })
                .await;
            assert!(
                !actor.client_transactions.contains_key(&tx),
                "duplicate RegisterTransaction must not leak client_transactions"
            );

            time_source.advance_time(PENDING_RESULT_TTL + Duration::from_secs(1));
            actor.prune_pending_results();
            assert!(
                !actor.pending_results.contains_key(&tx),
                "pending_results entry must expire after TTL once duplicate registration is cleaned up"
            );
        }

        const KIB: usize = 1024;

        fn get_result(state_len: usize, code_len: usize) -> Arc<HostResult> {
            let contract = WrappedContract::new(
                Arc::new(ContractCode::from(vec![7u8; code_len])),
                Parameters::from(vec![1u8; 10]),
            );
            let key = *contract.key();
            Arc::new(Ok(HostResponse::ContractResponse(
                ContractResponse::GetResponse {
                    key,
                    contract: (code_len > 0).then_some(ContractContainer::Wasm(
                        ContractWasmAPIVersion::V1(contract),
                    )),
                    state: vec![0u8; state_len].into(),
                },
            )))
        }

        fn update_result(summary_len: usize) -> Arc<HostResult> {
            let contract = WrappedContract::new(
                Arc::new(ContractCode::from(vec![1u8])),
                Parameters::from(vec![]),
            );
            Arc::new(Ok(HostResponse::ContractResponse(
                ContractResponse::UpdateResponse {
                    key: *contract.key(),
                    summary: vec![0u8; summary_len].into(),
                },
            )))
        }

        async fn deliver(
            actor: &mut SessionActor<SharedMockTimeSource>,
            response: Arc<HostResult>,
        ) -> Transaction {
            let tx = Transaction::new::<PutMsg>();
            actor
                .process_message(SessionMessage::DeliverHostResponse { tx, response })
                .await;
            tx
        }

        async fn register(
            actor: &mut SessionActor<SharedMockTimeSource>,
            tx: Transaction,
        ) -> RequestId {
            let request_id = RequestId::new();
            actor
                .process_message(SessionMessage::RegisterTransaction {
                    tx,
                    client_id: ClientId::FIRST,
                    request_id,
                })
                .await;
            request_id
        }

        /// Large results are evicted once they add up to the byte budget, long before
        /// there are `MAX_PENDING_RESULTS` of them, least recently used first. A client
        /// that registers late still gets a result that was kept, and registering counts
        /// as a use.
        ///
        /// FALSIFY: pass `usize::MAX` as the byte budget in `with_time_source` (nothing
        /// is evicted), or drop the `cache_result` call in the `RegisterTransaction` arm
        /// (the entry is not kept).
        #[tokio::test]
        async fn large_results_are_evicted_at_the_byte_budget() {
            const BUDGET: usize = PENDING_RESULTS_MAX_BYTES;
            let (_session_tx, session_rx) = mpsc::channel(1);
            let (mut responses, responses_tx) = client_responses_channel();
            let mut actor = SessionActor::with_time_source(
                session_rx,
                responses_tx,
                SharedMockTimeSource::new(),
            );

            // Nine fit, with their overhead; ten do not.
            let mut txs = Vec::new();
            for _ in 0..9 {
                txs.push(deliver(&mut actor, update_result(220 * KIB)).await);
            }
            assert_eq!(actor.pending_results.len(), 9);
            assert_eq!(actor.dropped_for_bytes, 0);

            // Using the oldest one keeps it; the second oldest is evicted instead.
            let late = register(&mut actor, txs[0]).await;
            let (_, request_id, result) = responses.try_recv().expect("served from the cache");
            assert_eq!(request_id, late);
            assert!(result.is_ok());
            deliver(&mut actor, update_result(220 * KIB)).await;
            assert!(actor.pending_results.contains_key(&txs[0]));
            assert!(!actor.pending_results.contains_key(&txs[1]));
            assert!(actor.pending_results.contains_key(&txs[2]));
            assert_eq!(actor.dropped_for_bytes, 1);

            for _ in 0..50 {
                let newest = deliver(&mut actor, update_result(220 * KIB)).await;
                assert!(actor.pending_results.total_bytes() <= BUDGET);
                assert!(actor.pending_results.contains_key(&newest));
            }
            assert_eq!(actor.pending_results.len(), 9);
            assert_eq!(actor.dropped_for_bytes, 51);
        }

        /// A result larger than the whole budget is not cached and evicts nothing. The
        /// client already waiting for it still gets it, on both delivery paths, and a
        /// client that registers late gets an error instead of waiting forever.
        ///
        /// FALSIFY: in `cache_result`, do not put the error in place of a refused result
        /// (the late client gets nothing).
        #[tokio::test]
        async fn a_result_over_the_whole_budget_still_reaches_its_client() {
            const BUDGET: usize = PENDING_RESULTS_MAX_BYTES;
            let (_session_tx, session_rx) = mpsc::channel(1);
            let (mut responses, responses_tx) = client_responses_channel();
            let mut actor = SessionActor::with_time_source(
                session_rx,
                responses_tx,
                SharedMockTimeSource::new(),
            );
            let small = deliver(&mut actor, update_result(KIB)).await;

            for by_request_id in [false, true] {
                let tx = Transaction::new::<PutMsg>();
                let request_id = register(&mut actor, tx).await;
                let response = update_result(BUDGET + 1);
                let msg = if by_request_id {
                    SessionMessage::DeliverHostResponseWithRequestId {
                        tx,
                        response,
                        request_id,
                    }
                } else {
                    SessionMessage::DeliverHostResponse { tx, response }
                };
                actor.process_message(msg).await;

                let (_, delivered_to, result) = responses.try_recv().expect("delivered");
                assert_eq!(delivered_to, request_id);
                assert_eq!(host_result_bytes(&result), BUDGET + 1);

                // Another client that registers late is told to retry.
                let late = RequestId::new();
                actor
                    .process_message(SessionMessage::RegisterTransaction {
                        tx,
                        client_id: ClientId::next(),
                        request_id: late,
                    })
                    .await;
                let (_, delivered_to, result) = responses.try_recv().expect("an error");
                assert_eq!(delivered_to, late);
                assert!(result.unwrap_err().to_string().contains("too large"));
                assert!(actor.pending_results.total_bytes() < 4 * KIB);
                assert!(actor.client_transactions.is_empty());
            }
            assert!(actor.pending_results.contains_key(&small));
            assert_eq!(actor.dropped_for_bytes, 2);
        }

        /// GET results are not cached, whether their client is still there or has
        /// disconnected, so any number of them leaves an UPDATE result in place for a
        /// client that registers late.
        ///
        /// FALSIFY: remove the `is_get_response` check in `cache_result`.
        #[tokio::test]
        async fn get_results_do_not_evict_an_update_result() {
            let (_session_tx, session_rx) = mpsc::channel(1);
            let (mut responses, responses_tx) = client_responses_channel();
            let mut actor = SessionActor::with_time_source(
                session_rx,
                responses_tx,
                SharedMockTimeSource::new(),
            );
            let update = deliver(&mut actor, update_result(KIB)).await;
            for i in 0..20 {
                let tx = Transaction::new::<PutMsg>();
                let request_id = register(&mut actor, tx).await;
                let disconnected = i % 2 == 1;
                if disconnected {
                    actor
                        .process_message(SessionMessage::ClientDisconnect {
                            client_id: ClientId::FIRST,
                        })
                        .await;
                }
                actor
                    .process_message(SessionMessage::DeliverHostResponse {
                        tx,
                        response: get_result(300 * KIB, 0),
                    })
                    .await;
                let delivered_to = responses.try_recv().ok().map(|(_, id, _)| id);
                assert_eq!(delivered_to, (!disconnected).then_some(request_id));
            }
            assert_eq!(actor.pending_results.len(), 1);
            assert_eq!(actor.dropped_for_bytes, 0);

            let late = register(&mut actor, update).await;
            let (_, delivered_to, result) = responses.try_recv().expect("served from the cache");
            assert_eq!(delivered_to, late);
            assert_eq!(host_result_bytes(&result), KIB);
        }

        /// The largest result that fits is cached, and one byte more is not.
        #[tokio::test]
        async fn the_byte_budget_includes_the_overhead_per_entry() {
            let largest = PENDING_RESULTS_MAX_BYTES
                - crate::util::byte_bounded_lru::CACHE_ENTRY_OVERHEAD_BYTES;
            for (len, dropped) in [(largest, 0), (largest + 1, 1)] {
                let (_session_tx, mut actor) =
                    create_test_actor_with_time(SharedMockTimeSource::new());
                deliver(&mut actor, update_result(len)).await;
                assert_eq!(actor.dropped_for_bytes, dropped, "{len}");
            }
        }

        /// The byte count follows entries that are replaced, used again and expired.
        #[tokio::test]
        async fn cached_bytes_stay_exact_until_expiry() {
            let time_source = SharedMockTimeSource::new();
            let (_session_tx, mut actor) = create_test_actor_with_time(time_source.clone());

            let tx = deliver(&mut actor, update_result(100 * KIB)).await;
            deliver(&mut actor, update_result(KIB)).await;
            actor
                .process_message(SessionMessage::DeliverHostResponse {
                    tx,
                    response: update_result(10 * KIB),
                })
                .await;
            register(&mut actor, tx).await;
            let expected: usize = actor
                .pending_results
                .iter()
                .map(|(_, entry)| {
                    entry.payload_bytes()
                        + crate::util::byte_bounded_lru::CACHE_ENTRY_OVERHEAD_BYTES
                })
                .sum();
            assert_eq!(actor.pending_results.len(), 2);
            assert_eq!(actor.pending_results.total_bytes(), expected);
            assert!((11 * KIB..13 * KIB).contains(&expected), "{expected}");

            time_source.advance_time(PENDING_RESULT_TTL + Duration::from_secs(1));
            actor.prune_pending_results();
            assert_eq!(actor.pending_results.len(), 0);
            assert_eq!(actor.pending_results.total_bytes(), 0);
        }

        /// Every part of a result whose size a contract or client chooses is counted.
        #[test]
        fn result_size_counts_state_code_parameters_summary_and_error_text() {
            assert_eq!(host_result_bytes(&get_result(5000, 0)), 5000);
            assert_eq!(host_result_bytes(&get_result(5000, 300)), 5000 + 300 + 10);
            assert_eq!(host_result_bytes(&Ok(HostResponse::Ok)), 0);

            assert_eq!(host_result_bytes(&update_result(700)), 700);

            let error = Err(freenet_stdlib::client_api::ErrorKind::OperationError {
                cause: "x".repeat(900).into(),
            }
            .into());
            assert!((900..1000).contains(&host_result_bytes(&error)));
        }
    }
}
