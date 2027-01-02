//! Hash-before-send (`IHAVE`) negotiation for full-state broadcasts.
//!
//! # Scope and latency guarantee
//!
//! This exchange runs **only** for non-forced full-state broadcasts at or above
//! [`OFFER_STATE_MIN_SIZE`] (8 KiB) or above `OpManager::streaming_threshold`
//! (default 64 KiB, matching [`should_offer_state`]) to peers at or above
//! [`crate::node::HASH_BEFORE_STREAM_MIN_VERSION`]. Ordinary small updates and
//! deltas (for example River group chat messages) never enter this path and pay
//! zero extra round trips.
//!
//! # Protocol
//!
//! 1. Before sending a full state (`>= 8 KiB` or `> streaming_threshold`), the
//!    sender looks up or computes `state_hash = blake3(state_bytes)` (reusing
//!    the generation-stamped per-contract cache on `Ring` across fan-out legs,
//!    offloaded via `offload_blocking` for large buffers) and sends a compact
//!    `UpdateMsg::OfferState { id, key, state_hash, total_size }`.
//! 2. The receiver admits inbound offers through bounded per-peer, global,
//!    per-`(peer, contract)` interval, and in-flight state-size guards. When
//!    `should_summarize_or_broadcast(&key)` is true:
//!    - On a generation-verified O(1) `blake3` cache hit matching `state_hash`,
//!      it replies `OfferDecision::AlreadyHave` synchronously without acquiring
//!      an inbound offer permit or touching the contract handler.
//!    - On a cache hit that does NOT match `state_hash`, it queries only
//!      `GetSummaryQuery` (zero full-state bytes read) to attach its local
//!      summary.
//!    - On a cache miss, it runs a single `GetStateAndSummaryQuery`, hashes
//!      and caches the stored state if the generation did not change, and
//!      replies `AlreadyHave` or `WantState { receiver_summary }`. If the read
//!      outlasts [`INBOUND_OFFER_HANDLER_TIMEOUT`] it replies
//!      `WantState { receiver_summary: None }` at once and keeps waiting up to
//!      [`INBOUND_OFFER_LATE_RESULT_WAIT`] so the hash is still cached.
//! 3. When the sender receives `WantState { receiver_summary: Some(summary) }`,
//!    it warms its peer-summary cache via `upsert_peer_summary_bounded` and
//!    runs metered `compute_delta`:
//!    - Empty delta (`Ok(None)`): the peer is already logically converged, so
//!      the sender refreshes peer interest and skips sending (zero bytes).
//!    - Smaller inline delta (`< sent_state_size` and `<= streaming_threshold`):
//!      the sender downgrades the leg to an inline delta `BroadcastTo`/`BroadcastToV2`.
//!    - Otherwise (no summary, rejected oversized summary, delta suppressed,
//!      failed, or not smaller, or timeout/disconnect): the sender falls back
//!      cleanly to the normal full-state path (inline when `<= streaming_threshold`,
//!      streamed when `> streaming_threshold`).

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use freenet_stdlib::prelude::{ContractInstanceId, ContractKey, StateSummary, WrappedState};
use lru::LruCache;
use parking_lot::Mutex;
use serde::{Deserialize, Deserializer, Serialize};
use tokio::sync::oneshot;
use tokio::time::Instant;

use crate::contract::{ContractHandlerEvent, Priority};
use crate::message::{NetMessage, NodeEvent, Transaction};
use crate::node::{NetworkBridge, OpManager};
use crate::operations::update::UpdateMsg;
use crate::ring::PeerKey;
use crate::ring::interest::{DeltaUnavailable, SummaryPopulationOutcome, SummaryPopulationSource};
use crate::topology::meter::ResourceType;

/// Global cap on simultaneously awaiting outbound stream offers.
pub(crate) const MAX_PENDING_STREAM_OFFERS: usize = 256;

/// Per-peer cap on simultaneously awaiting outbound stream offers so one slow
/// peer cannot exhaust the global offer table.
pub(crate) const MAX_PENDING_OFFERS_PER_PEER: usize = 16;

/// Global concurrency cap on inbound `OfferState` handler tasks.
pub(crate) const MAX_CONCURRENT_INBOUND_OFFERS: usize = 4;

/// Per-peer concurrency cap on inbound `OfferState` handler tasks so one peer
/// cannot starve honest peers' offer negotiations.
pub(crate) const MAX_CONCURRENT_INBOUND_OFFERS_PER_PEER: usize = 2;

/// Global cap on estimated concurrent state sizes read by in-flight inbound
/// `OfferState` tasks (16 MiB). Prevents simultaneous multi-MiB state reads
/// from causing transient memory spikes on 1 GiB nodes. One state larger than
/// this is still read when nothing else is in flight, and then holds the cap
/// alone (see [`StreamOfferRegistry::try_admit_inbound_offer`]).
pub(crate) const MAX_INBOUND_OFFER_INFLIGHT_SIZE: usize = 16 * 1024 * 1024;

/// Minimum interval between admitted inbound `OfferState` handler runs for the
/// same `(peer, contract)` pair, preventing a peer from spamming contract
/// handler queries without touching the `UpdateClass::Broadcast` limiter.
pub(crate) const MIN_INBOUND_OFFER_INTERVAL: Duration = Duration::from_millis(50);

/// LRU capacity for the per-`(peer, contract)` inbound offer throttle.
const INBOUND_OFFER_THROTTLE_CAPACITY: usize = 2048;

/// Maximum inbound `OfferState` control replies (`OfferResponse`) a single peer
/// may trigger per 1-second window. Any excess spam (including unhosted-key
/// floods) is silently dropped before touching the shared notification channel.
pub(crate) const MAX_INBOUND_OFFER_REPLIES_PER_PEER_PER_SEC: usize = 32;

/// LRU capacity for the per-peer inbound reply rate limiter.
const INBOUND_PEER_REPLY_RATE_CAPACITY: usize = 1024;

/// Maximum `receiver_summary` length attached to an `OfferResponse::WantState`
/// (60 KiB, keeping the framed `OfferResponse` control message strictly below
/// the 64 KiB streaming threshold and bounding deserialization memory).
pub(crate) const MAX_OFFER_SUMMARY_LEN: usize = 60 * 1024;

/// Minimum full-state payload size (8 KiB) before running `OfferState`
/// (`IHAVE`) hash-before-send negotiation.
///
/// An `OfferState` + `OfferResponse` control round-trip is ~230 B bincode
/// (~300 B on QUIC). At 8 KiB, an `AlreadyHave` hit saves >96% of the payload
/// while keeping small single-cwnd first deliveries (< 8 KiB) and deltas off
/// the offer path. Compatible with all `>= 0.2.168` peers without wire changes.
pub(crate) const OFFER_STATE_MIN_SIZE: usize = 8 * 1024;

/// Whether a non-forced full-state broadcast of `payload_size` bytes should
/// run `OfferState` (`IHAVE`) negotiation before transmission.
///
/// Also returns `true` whenever `should_use_streaming` is true so tests with a
/// low custom `streaming_threshold` keep exercising hash-before-stream.
pub(crate) fn should_offer_state(streaming_threshold: usize, payload_size: usize) -> bool {
    payload_size >= OFFER_STATE_MIN_SIZE
        || crate::operations::should_use_streaming(streaming_threshold, payload_size)
}

/// Whether a send that got no answer from an overloaded contract handler
/// (`SummaryUnavailable::HandlerBusy`, `DeltaUnavailable::HandlerBusy`) may
/// carry the `state_size`-byte full state instead of a delta.
///
/// Only a small one. A large full state costs far more bandwidth and merge work
/// than the delta it replaces, and every leg takes this path at once when the
/// handler falls behind, so the fallback would feed the overload that caused it.
/// A leg refused here sends nothing. Its peer's cached summary is left alone, so
/// the next delta to that peer carries this update too, and if there is none the
/// verify-soon check (for this node's own updates) or the interest heartbeat
/// finds the peer behind and heals it.
pub(crate) fn full_state_allowed_when_handler_busy(state_size: usize) -> bool {
    state_size < OFFER_STATE_MIN_SIZE
}

/// Buffer length threshold above which `blake3` hashing is offloaded via
/// `crate::util::blocking::offload_blocking` so large states never stall async
/// workers while staying DST-deterministic.
pub(crate) const ASYNC_HASH_OFFLOAD_THRESHOLD: usize = 64 * 1024;

/// Maximum time the sender waits for `OfferResponse` before falling back to
/// streaming the full state.
pub(crate) const STREAM_OFFER_WAIT_TIMEOUT: Duration = Duration::from_secs(2);

/// Maximum time the receiver waits on `GetStateAndSummaryQuery` before replying
/// `WantState { receiver_summary: None }` (it may keep waiting for the result
/// afterwards, see [`INBOUND_OFFER_LATE_RESULT_WAIT`]). Strictly shorter than
/// [`STREAM_OFFER_WAIT_TIMEOUT`] so slow executors still answer before sender
/// fallback.
pub(crate) const INBOUND_OFFER_HANDLER_TIMEOUT: Duration = Duration::from_millis(1200);

/// How long the receiver keeps waiting for a `GetStateAndSummaryQuery` result
/// after it has already answered `WantState` at
/// [`INBOUND_OFFER_HANDLER_TIMEOUT`]. The handler reads the state regardless,
/// so the result is used to warm the BLAKE3 cache: without this, a state whose
/// read always exceeds the reply timeout (a 50 MB state on a slow node) never
/// gets a cached hash and every offer for it pays the read and still streams.
/// The inbound permit is held for this wait, so the read stays counted: the
/// contract handler serves the read on its own loop whether or not anyone
/// waits. The cost is that the permit occupies a concurrency slot and its
/// budget share for that long, and an oversize one refuses every other cold
/// full-state offer (they fall back to the full stream, as before). The
/// value is not derived from a measurement; it is a generous ceiling on a
/// 50 MB read plus queueing on a loaded node.
pub(crate) const INBOUND_OFFER_LATE_RESULT_WAIT: Duration = Duration::from_secs(10);

/// Deserialize an `Option<Vec<u8>>` while rejecting any length strictly above
/// [`MAX_OFFER_SUMMARY_LEN`] before allocating the buffer.
fn deserialize_bounded_summary<'de, D>(deserializer: D) -> Result<Option<Vec<u8>>, D::Error>
where
    D: Deserializer<'de>,
{
    struct BoundedBytes(Vec<u8>);

    impl<'de> Deserialize<'de> for BoundedBytes {
        fn deserialize<D2>(deserializer: D2) -> Result<Self, D2::Error>
        where
            D2: Deserializer<'de>,
        {
            struct BoundedBytesVisitor;

            impl<'de> serde::de::Visitor<'de> for BoundedBytesVisitor {
                type Value = BoundedBytes;

                fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                    write!(
                        formatter,
                        "a byte sequence of at most {MAX_OFFER_SUMMARY_LEN} bytes"
                    )
                }

                fn visit_bytes<E>(self, v: &[u8]) -> Result<Self::Value, E>
                where
                    E: serde::de::Error,
                {
                    if v.len() > MAX_OFFER_SUMMARY_LEN {
                        return Err(E::custom(format!(
                            "offer receiver_summary length {} exceeds limit {MAX_OFFER_SUMMARY_LEN}",
                            v.len()
                        )));
                    }
                    Ok(BoundedBytes(v.to_vec()))
                }

                fn visit_byte_buf<E>(self, v: Vec<u8>) -> Result<Self::Value, E>
                where
                    E: serde::de::Error,
                {
                    if v.len() > MAX_OFFER_SUMMARY_LEN {
                        return Err(E::custom(format!(
                            "offer receiver_summary length {} exceeds limit {MAX_OFFER_SUMMARY_LEN}",
                            v.len()
                        )));
                    }
                    Ok(BoundedBytes(v))
                }

                fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
                where
                    A: serde::de::SeqAccess<'de>,
                {
                    if let Some(hint) = seq.size_hint()
                        && hint > MAX_OFFER_SUMMARY_LEN
                    {
                        return Err(serde::de::Error::custom(format!(
                            "offer receiver_summary length {hint} exceeds limit {MAX_OFFER_SUMMARY_LEN}"
                        )));
                    }
                    let cap = seq.size_hint().unwrap_or(0).min(MAX_OFFER_SUMMARY_LEN);
                    let mut out = Vec::with_capacity(cap);
                    while let Some(byte) = seq.next_element::<u8>()? {
                        if out.len() >= MAX_OFFER_SUMMARY_LEN {
                            return Err(serde::de::Error::custom(format!(
                                "offer receiver_summary exceeds limit {MAX_OFFER_SUMMARY_LEN}"
                            )));
                        }
                        out.push(byte);
                    }
                    Ok(BoundedBytes(out))
                }
            }

            deserializer.deserialize_seq(BoundedBytesVisitor)
        }
    }

    Option::<BoundedBytes>::deserialize(deserializer).map(|opt| opt.map(|b| b.0))
}

/// Receiver's answer to [`UpdateMsg::OfferState`].
#[derive(Serialize, Deserialize, Clone, PartialEq, Eq)]
pub(crate) enum OfferDecision {
    /// Receiver already holds the exact offered `blake3` state digest.
    /// Sender skips streaming completely.
    AlreadyHave,
    /// Receiver needs the update, optionally attaching its current contract
    /// summary so a sender with a cold peer-summary cache can compute a small
    /// delta instead of streaming full state.
    WantState {
        /// Receiver's current `StateSummary` bytes, enforced at deserialization
        /// to at most [`MAX_OFFER_SUMMARY_LEN`].
        #[serde(deserialize_with = "deserialize_bounded_summary")]
        receiver_summary: Option<Vec<u8>>,
    },
}

impl fmt::Debug for OfferDecision {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AlreadyHave => f.write_str("AlreadyHave"),
            Self::WantState { receiver_summary } => f
                .debug_struct("WantState")
                .field(
                    "receiver_summary_len",
                    &receiver_summary.as_ref().map(Vec::len),
                )
                .finish(),
        }
    }
}

/// Outcome of sender-side large-stream offer negotiation.
#[derive(PartialEq, Eq)]
pub(crate) enum StreamOfferOutcome {
    /// Receiver proved via `blake3` equality that it already holds this state.
    /// Interest TTL and summary cache were updated; skip streaming.
    SkipAlreadyHave,
    /// Receiver returned a summary that yielded an empty delta (logically
    /// converged). Interest TTL was refreshed; skip streaming.
    SkipLogicallyConverged,
    /// Receiver returned a summary that yielded a small inline delta. Send this
    /// delta via the normal inline `BroadcastTo`/`BroadcastToV2` path instead
    /// of streaming full state.
    SendInlineDelta(Vec<u8>),
    /// The contract handler was too busy to compute the delta, and the state is
    /// too large to send whole instead. The receiver's summary was recorded, so
    /// it stays known to be behind.
    SkipHandlerBusy,
    /// Proceed with the normal full-state streaming path.
    ProceedStreaming,
}

impl fmt::Debug for StreamOfferOutcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SkipAlreadyHave => f.write_str("SkipAlreadyHave"),
            Self::SkipLogicallyConverged => f.write_str("SkipLogicallyConverged"),
            Self::SendInlineDelta(bytes) => f
                .debug_tuple("SendInlineDelta")
                .field(&crate::util::bounded_debug::BytesPreview(bytes))
                .finish(),
            Self::SkipHandlerBusy => f.write_str("SkipHandlerBusy"),
            Self::ProceedStreaming => f.write_str("ProceedStreaming"),
        }
    }
}

struct PendingOffer {
    peer: SocketAddr,
    key: ContractKey,
    tx: oneshot::Sender<OfferDecision>,
}

struct PendingState {
    /// `BTreeMap` keeps cancellation/drop order deterministic for DST.
    entries: BTreeMap<Transaction, PendingOffer>,
    per_peer: HashMap<SocketAddr, usize>,
}

struct InboundAdmissionState {
    active_total: usize,
    active_per_peer: HashMap<SocketAddr, usize>,
    inflight_size: usize,
    throttle: LruCache<(SocketAddr, ContractInstanceId), Instant>,
    peer_reply_window: LruCache<SocketAddr, (Instant, usize)>,
}

/// Bounded registry matching outbound `OfferState` transactions to inbound
/// `OfferResponse` replies, plus per-peer, global, interval, reply-rate, and
/// in-flight state-size admission control for inbound offers.
///
/// Uses `parking_lot::Mutex` rather than `DashMap` because global and per-peer
/// capacity checks and multi-map updates (`entries`/`per_peer` and
/// `active_total`/`active_per_peer`/`inflight_size`) must happen atomically
/// under one critical section without lock-ordering races.
pub(crate) struct StreamOfferRegistry {
    pending: Mutex<PendingState>,
    inbound: Mutex<InboundAdmissionState>,
    max_pending: usize,
    max_per_peer: usize,
    max_inbound_total: usize,
    max_inbound_per_peer: usize,
    max_inbound_inflight_size: usize,
    min_inbound_interval: Duration,
    max_inbound_replies_per_peer_per_sec: usize,
    /// Release-visible saturation counters (also logged at `info!` on
    /// power-of-two milestones so bounded-map drops are observable in release).
    outbound_cap_rejects: AtomicU64,
    inbound_reply_throttled: AtomicU64,
    inbound_admit_rejected: AtomicU64,
}

impl Default for StreamOfferRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl StreamOfferRegistry {
    pub(crate) fn new() -> Self {
        Self::with_limits(
            MAX_PENDING_STREAM_OFFERS,
            MAX_PENDING_OFFERS_PER_PEER,
            MAX_CONCURRENT_INBOUND_OFFERS,
            MAX_CONCURRENT_INBOUND_OFFERS_PER_PEER,
            MAX_INBOUND_OFFER_INFLIGHT_SIZE,
            MIN_INBOUND_OFFER_INTERVAL,
        )
    }

    pub(crate) fn with_limits(
        max_pending: usize,
        max_per_peer: usize,
        max_inbound_total: usize,
        max_inbound_per_peer: usize,
        max_inbound_inflight_size: usize,
        min_inbound_interval: Duration,
    ) -> Self {
        Self {
            pending: Mutex::new(PendingState {
                entries: BTreeMap::new(),
                per_peer: HashMap::new(),
            }),
            inbound: Mutex::new(InboundAdmissionState {
                active_total: 0,
                active_per_peer: HashMap::new(),
                inflight_size: 0,
                throttle: LruCache::sparse(
                    // infallible: INBOUND_OFFER_THROTTLE_CAPACITY is a non-zero constant
                    NonZeroUsize::new(INBOUND_OFFER_THROTTLE_CAPACITY)
                        .expect("INBOUND_OFFER_THROTTLE_CAPACITY is non-zero"),
                ),
                peer_reply_window: LruCache::sparse(
                    // infallible: INBOUND_PEER_REPLY_RATE_CAPACITY is a non-zero constant
                    NonZeroUsize::new(INBOUND_PEER_REPLY_RATE_CAPACITY)
                        .expect("INBOUND_PEER_REPLY_RATE_CAPACITY is non-zero"),
                ),
            }),
            max_pending,
            max_per_peer,
            max_inbound_total,
            max_inbound_per_peer,
            max_inbound_inflight_size,
            min_inbound_interval,
            max_inbound_replies_per_peer_per_sec: MAX_INBOUND_OFFER_REPLIES_PER_PEER_PER_SEC,
            outbound_cap_rejects: AtomicU64::new(0),
            inbound_reply_throttled: AtomicU64::new(0),
            inbound_admit_rejected: AtomicU64::new(0),
        }
    }

    /// Increment a saturation counter and log at `info!` on power-of-two counts
    /// (1, 2, 4, 8, ...) so release builds surface cap pressure without log spam.
    fn record_saturation(counter: &AtomicU64, reason: &'static str, peer: SocketAddr) {
        let count = counter.fetch_add(1, Ordering::Relaxed) + 1;
        if count.is_power_of_two() {
            tracing::info!(
                %peer,
                reason,
                count,
                "StreamOfferRegistry bounded guard saturated"
            );
        }
    }

    /// Register a pending outbound offer. Returns `None` if either the global
    /// or per-peer cap is reached or `tx_id` is already present (caller falls
    /// back to normal streaming).
    pub(crate) fn register(
        self: &Arc<Self>,
        tx_id: Transaction,
        peer: SocketAddr,
        key: ContractKey,
    ) -> Option<(PendingOfferGuard, oneshot::Receiver<OfferDecision>)> {
        let mut state = self.pending.lock();
        if state.entries.len() >= self.max_pending {
            drop(state);
            Self::record_saturation(&self.outbound_cap_rejects, "outbound_global_cap", peer);
            return None;
        }
        let peer_count = state.per_peer.get(&peer).copied().unwrap_or(0);
        if peer_count >= self.max_per_peer {
            drop(state);
            Self::record_saturation(&self.outbound_cap_rejects, "outbound_per_peer_cap", peer);
            return None;
        }
        if state.entries.contains_key(&tx_id) {
            drop(state);
            Self::record_saturation(&self.outbound_cap_rejects, "outbound_duplicate_tx", peer);
            return None;
        }
        let (tx, rx) = oneshot::channel();
        state.entries.insert(tx_id, PendingOffer { peer, key, tx });
        state.per_peer.insert(peer, peer_count + 1);
        Some((
            PendingOfferGuard {
                registry: Arc::clone(self),
                tx_id,
            },
            rx,
        ))
    }

    /// Deliver an inbound `OfferResponse` only if `from_peer` and `key` match
    /// the registered outbound offer for `tx_id`. Checks membership BEFORE
    /// cloning `decision`, so unsolicited or spoofed responses perform zero
    /// payload cloning and cannot evict legitimate pending offers.
    pub(crate) fn resolve_ref(
        &self,
        tx_id: Transaction,
        from_peer: SocketAddr,
        key: ContractKey,
        decision: &OfferDecision,
    ) -> bool {
        let pending = {
            let mut state = self.pending.lock();
            let matches = state
                .entries
                .get(&tx_id)
                .is_some_and(|entry| entry.peer == from_peer && entry.key == key);
            if !matches {
                return false;
            }
            let removed = state.entries.remove(&tx_id);
            if let Some(ref entry) = removed {
                decrement_peer_count(&mut state.per_peer, entry.peer);
            }
            removed
        };
        if let Some(entry) = pending {
            drop(entry.tx.send(decision.clone()));
            return true;
        }
        false
    }

    /// Cancel all pending outbound offers awaiting `peer` (for example on peer
    /// disconnect), waking awaiting senders immediately instead of waiting for
    /// [`STREAM_OFFER_WAIT_TIMEOUT`].
    pub(crate) fn cancel_peer(&self, peer: SocketAddr) -> usize {
        let mut state = self.pending.lock();
        let to_remove: Vec<Transaction> = state
            .entries
            .iter()
            .filter_map(|(id, entry)| (entry.peer == peer).then_some(*id))
            .collect();
        let count = to_remove.len();
        for id in to_remove {
            state.entries.remove(&id);
        }
        state.per_peer.remove(&peer);
        count
    }

    /// Check per-`(peer, contract)` interval and per-peer 1-second reply budget
    /// before emitting ANY `OfferResponse` (including fast-path unhosted
    /// replies). Returns `false` when the peer is spamming, so the caller drops
    /// the frame silently without touching the shared notification channel.
    pub(crate) fn allow_inbound_offer_reply(
        &self,
        peer: SocketAddr,
        contract_id: ContractInstanceId,
        now: Instant,
    ) -> bool {
        let mut state = self.inbound.lock();
        if let Some(last) = state.throttle.peek(&(peer, contract_id))
            && now.saturating_duration_since(*last) < self.min_inbound_interval
        {
            drop(state);
            Self::record_saturation(&self.inbound_reply_throttled, "inbound_interval", peer);
            return false;
        }
        if let Some((window_start, count)) = state.peer_reply_window.get_mut(&peer)
            && now.saturating_duration_since(*window_start) < Duration::from_secs(1)
        {
            if *count >= self.max_inbound_replies_per_peer_per_sec {
                drop(state);
                Self::record_saturation(&self.inbound_reply_throttled, "inbound_reply_rate", peer);
                return false;
            }
            *count += 1;
        } else {
            state.peer_reply_window.put(peer, (now, 1));
        }
        state.throttle.put((peer, contract_id), now);
        true
    }

    /// Admit an inbound `OfferState` handler task if global concurrency,
    /// per-peer concurrency, and estimated in-flight state size are all within
    /// bounds (call after [`Self::allow_inbound_offer_reply`] has succeeded).
    ///
    /// A state larger than the whole in-flight budget is admitted only when no
    /// state bytes are in flight, and then holds the budget alone until its
    /// permit drops. Refusing it outright made every state above
    /// [`MAX_INBOUND_OFFER_INFLIGHT_SIZE`] answer `WantState` on a cold hash
    /// cache, so its sender streamed the full state to a peer that already held
    /// it, spending the sender's per-contract broadcast budget (#5057) on a
    /// copy nobody needed (#6605). A zero-size admission is never refused for
    /// size; only summary-only queries use it (the full-state read admits at
    /// least 1 byte even when its size is unknown). While an oversize read is
    /// held, every other full-state read on the node is refused and falls back
    /// to the full stream. A read of unknown size still counts as 1 byte, so
    /// peak state-read memory is the larger of the budget and one state only
    /// for reads whose size is recorded.
    pub(crate) fn try_admit_inbound_offer(
        self: &Arc<Self>,
        peer: SocketAddr,
        estimated_state_size: usize,
    ) -> Option<InboundOfferPermit> {
        let mut state = self.inbound.lock();
        if state.active_total >= self.max_inbound_total {
            drop(state);
            Self::record_saturation(&self.inbound_admit_rejected, "inbound_global_cap", peer);
            return None;
        }
        let peer_active = state.active_per_peer.get(&peer).copied().unwrap_or(0);
        if peer_active >= self.max_inbound_per_peer {
            drop(state);
            Self::record_saturation(&self.inbound_admit_rejected, "inbound_per_peer_cap", peer);
            return None;
        }
        let over_budget = estimated_state_size > 0
            && state.inflight_size.saturating_add(estimated_state_size)
                > self.max_inbound_inflight_size;
        let oversize_alone =
            estimated_state_size > self.max_inbound_inflight_size && state.inflight_size == 0;
        if over_budget && !oversize_alone {
            drop(state);
            Self::record_saturation(&self.inbound_admit_rejected, "inbound_size_cap", peer);
            return None;
        }

        state.active_total += 1;
        state.active_per_peer.insert(peer, peer_active + 1);
        state.inflight_size = state.inflight_size.saturating_add(estimated_state_size);

        Some(InboundOfferPermit {
            registry: Arc::clone(self),
            peer,
            estimated_state_size,
        })
    }

    #[cfg(test)]
    pub(crate) fn pending_len(&self) -> usize {
        self.pending.lock().entries.len()
    }

    #[cfg(test)]
    pub(crate) fn peer_pending_len(&self, peer: SocketAddr) -> usize {
        self.pending
            .lock()
            .per_peer
            .get(&peer)
            .copied()
            .unwrap_or(0)
    }

    #[cfg(test)]
    pub(crate) fn inbound_active_len(&self) -> usize {
        self.inbound.lock().active_total
    }

    #[cfg(test)]
    pub(crate) fn inbound_inflight_size(&self) -> usize {
        self.inbound.lock().inflight_size
    }

    fn remove_if_present(&self, tx_id: &Transaction) {
        let mut state = self.pending.lock();
        if let Some(entry) = state.entries.remove(tx_id) {
            decrement_peer_count(&mut state.per_peer, entry.peer);
        }
    }

    fn release_inbound(&self, peer: SocketAddr, estimated_state_size: usize) {
        let mut state = self.inbound.lock();
        state.active_total = state.active_total.saturating_sub(1);
        decrement_peer_count(&mut state.active_per_peer, peer);
        state.inflight_size = state.inflight_size.saturating_sub(estimated_state_size);
    }
}

fn decrement_peer_count(per_peer: &mut HashMap<SocketAddr, usize>, peer: SocketAddr) {
    if let Some(count) = per_peer.get_mut(&peer) {
        if *count <= 1 {
            per_peer.remove(&peer);
        } else {
            *count -= 1;
        }
    }
}

/// RAII cleanup guard ensuring an outbound offer slot is always released on
/// drop (timeout, cancellation, or early return).
pub(crate) struct PendingOfferGuard {
    registry: Arc<StreamOfferRegistry>,
    tx_id: Transaction,
}

impl Drop for PendingOfferGuard {
    fn drop(&mut self) {
        self.registry.remove_if_present(&self.tx_id);
    }
}

/// RAII cleanup guard ensuring inbound concurrency and in-flight state size
/// reservations are always released on task exit or cancellation.
pub(crate) struct InboundOfferPermit {
    registry: Arc<StreamOfferRegistry>,
    peer: SocketAddr,
    estimated_state_size: usize,
}

impl Drop for InboundOfferPermit {
    fn drop(&mut self) {
        self.registry
            .release_inbound(self.peer, self.estimated_state_size);
    }
}

/// Pure helper computing the `blake3` digest carried in [`UpdateMsg::OfferState`].
pub(crate) fn state_blake3_hash(state_bytes: &[u8]) -> [u8; 32] {
    *blake3::hash(state_bytes).as_bytes()
}

/// Compute `blake3(state)` without stalling Tokio async worker threads on large
/// buffers (`> ASYNC_HASH_OFFLOAD_THRESHOLD`). Returns `None` if the blocking
/// worker task fails to join rather than fabricating a sentinel digest.
pub(crate) async fn hash_wrapped_state_async(state: WrappedState) -> Option<[u8; 32]> {
    if state.as_ref().len() <= ASYNC_HASH_OFFLOAD_THRESHOLD {
        return Some(state_blake3_hash(state.as_ref()));
    }
    crate::util::blocking::offload_blocking(move || state_blake3_hash(state.as_ref()))
        .await
        .ok()
}

/// Pure helper classifying a receiver's local `(stored_hash, summary)` against
/// an offered `state_hash`. Shared by production inbound handling and unit
/// tests.
pub(crate) fn classify_offer_hash(
    offered_hash: &[u8; 32],
    stored_hash: Option<&[u8; 32]>,
    local_summary: Option<&[u8]>,
) -> OfferDecision {
    match (stored_hash, local_summary) {
        (Some(hash), _) if hash == offered_hash => OfferDecision::AlreadyHave,
        (_, Some(summary)) if !summary.is_empty() && summary.len() <= MAX_OFFER_SUMMARY_LEN => {
            OfferDecision::WantState {
                receiver_summary: Some(summary.to_vec()),
            }
        }
        (Some(_), Some(_) | None) | (None, Some(_) | None) => OfferDecision::WantState {
            receiver_summary: None,
        },
    }
}

/// Test convenience wrapper hashing raw state bytes via [`classify_offer_hash`].
#[cfg(test)]
pub(crate) fn classify_offer_snapshot(
    offered_hash: &[u8; 32],
    local_snapshot: Option<(&[u8], &[u8])>,
) -> OfferDecision {
    match local_snapshot {
        Some((stored_state, local_summary)) => {
            let stored_hash = state_blake3_hash(stored_state);
            classify_offer_hash(offered_hash, Some(&stored_hash), Some(local_summary))
        }
        None => classify_offer_hash(offered_hash, None, None),
    }
}

fn send_offer_response(
    op_manager: &OpManager,
    target: SocketAddr,
    id: Transaction,
    key: ContractKey,
    decision: OfferDecision,
) {
    let reply = UpdateMsg::OfferResponse { id, key, decision };
    // Non-blocking notification send so inbound offer handling never stalls the
    // event loop or contract handler under backpressure.
    if let Err(err) = op_manager.try_notify_node_event(NodeEvent::SendNetMessage {
        target,
        msg: Box::new(NetMessage::from(reply)),
    }) {
        tracing::debug!(
            tx = %id,
            %key,
            peer = %target,
            error = %err,
            "OfferResponse dropped: node event channel full or closed"
        );
    }
}

/// Handle an inbound `UpdateMsg::OfferState` without blocking the event loop.
///
/// Fast-paths without touching the contract handler when this node does not
/// host or serve `key` or when inbound concurrency, per-peer rate, or in-flight
/// state-size caps decline admission.
pub(crate) fn handle_inbound_offer_state(
    op_manager: Arc<OpManager>,
    id: Transaction,
    key: ContractKey,
    state_hash: [u8; 32],
    sender_addr: SocketAddr,
) {
    let now = op_manager.ring.time_source.now();
    if !op_manager
        .stream_offers
        .allow_inbound_offer_reply(sender_addr, *key.id(), now)
    {
        // Spam or repeated offers within the per-(peer, contract) interval or
        // per-peer 1-second cap are dropped silently so an attacker cannot
        // flood the shared event-loop notification channel.
        return;
    }

    if !op_manager.ring.should_summarize_or_broadcast(&key) {
        send_offer_response(
            &op_manager,
            sender_addr,
            id,
            key,
            OfferDecision::WantState {
                receiver_summary: None,
            },
        );
        return;
    }

    // O(1) generation-verified BLAKE3 cache fast path:
    // - Match: reply `AlreadyHave` synchronously (zero permit, zero task spawn,
    //   zero contract-handler round-trip).
    // - Mismatch: we already know we want the state, so query only the summary
    //   (`GetSummaryQuery`, 0 full-state bytes read) to let the sender compute
    //   a small delta.
    if let Some(cached_hash) = op_manager.ring.cached_state_blake3(&key) {
        if cached_hash == state_hash {
            send_offer_response(
                &op_manager,
                sender_addr,
                id,
                key,
                OfferDecision::AlreadyHave,
            );
            return;
        }
        let Some(permit) = op_manager
            .stream_offers
            .try_admit_inbound_offer(sender_addr, 0)
        else {
            send_offer_response(
                &op_manager,
                sender_addr,
                id,
                key,
                OfferDecision::WantState {
                    receiver_summary: None,
                },
            );
            return;
        };
        drop(crate::config::GlobalExecutor::spawn(async move {
            let _permit = permit;
            let query_res = tokio::time::timeout(
                INBOUND_OFFER_HANDLER_TIMEOUT,
                op_manager.notify_contract_handler_prioritized(
                    ContractHandlerEvent::GetSummaryQuery { key },
                    Priority::NetworkRelay,
                ),
            )
            .await;
            let decision = match query_res {
                Ok(Ok(ContractHandlerEvent::GetSummaryResponse {
                    summary: Ok(local_summary),
                    ..
                })) => classify_offer_hash(&state_hash, None, Some(local_summary.as_ref())),
                Ok(Ok(ContractHandlerEvent::GetSummaryResponse {
                    summary: Err(_), ..
                }))
                | Ok(Err(_))
                | Err(_) => OfferDecision::WantState {
                    receiver_summary: None,
                },
                #[allow(
                    clippy::wildcard_enum_match_arm,
                    reason = "only GetSummaryResponse is a valid reply to GetSummaryQuery"
                )]
                Ok(Ok(_)) => OfferDecision::WantState {
                    receiver_summary: None,
                },
            };
            send_offer_response(&op_manager, sender_addr, id, key, decision);
        }));
        return;
    }

    let token_before = op_manager.ring.state_hash_token(&key);
    let estimated_size = op_manager
        .ring
        .committed_state_size(&key)
        .map_or(0, |sz| usize::try_from(sz).unwrap_or(usize::MAX));
    // This path reads the full state, so it must never take the zero-size
    // admission meant for summary-only queries, even when the size is unknown.
    let Some(permit) = op_manager
        .stream_offers
        .try_admit_inbound_offer(sender_addr, estimated_size.max(1))
    else {
        tracing::debug!(
            tx = %id,
            %key,
            peer = %sender_addr,
            estimated_size,
            "Inbound OfferState declined by concurrency/size guard; replying WantState without summary"
        );
        send_offer_response(
            &op_manager,
            sender_addr,
            id,
            key,
            OfferDecision::WantState {
                receiver_summary: None,
            },
        );
        return;
    };

    // Fire-and-forget bounded task: its wait is capped by
    // `INBOUND_OFFER_HANDLER_TIMEOUT` plus `INBOUND_OFFER_LATE_RESULT_WAIT`
    // (plus hashing), and concurrency/memory are bounded by the RAII
    // `InboundOfferPermit` moved into the task.
    drop(crate::config::GlobalExecutor::spawn(async move {
        let _permit = permit;
        let query = op_manager.notify_contract_handler_prioritized(
            ContractHandlerEvent::GetStateAndSummaryQuery { key },
            Priority::NetworkRelay,
        );
        tokio::pin!(query);
        let mut replied = false;
        let query_res = match tokio::time::timeout(INBOUND_OFFER_HANDLER_TIMEOUT, &mut query).await
        {
            Ok(res) => Ok(res),
            Err(_) => {
                // Answer before the sender's own offer timeout, then keep
                // waiting: the handler reads the state anyway, and its result
                // still warms the hash cache for later offers.
                send_offer_response(
                    &op_manager,
                    sender_addr,
                    id,
                    key,
                    OfferDecision::WantState {
                        receiver_summary: None,
                    },
                );
                replied = true;
                tokio::time::timeout(INBOUND_OFFER_LATE_RESULT_WAIT, &mut query).await
            }
        };

        let decision = match query_res {
            Ok(Ok(ContractHandlerEvent::GetStateAndSummaryResponse {
                snapshot: Ok((stored_state, local_summary)),
                ..
            })) => {
                let stored_hash = hash_wrapped_state_async(stored_state).await;
                if let Some(hash) = stored_hash
                    && op_manager.ring.should_summarize_or_broadcast(&key)
                {
                    op_manager.ring.cache_state_blake3(&key, token_before, hash);
                }
                classify_offer_hash(
                    &state_hash,
                    stored_hash.as_ref(),
                    Some(local_summary.as_ref()),
                )
            }
            Ok(Ok(ContractHandlerEvent::GetStateAndSummaryResponse {
                snapshot: Err(_), ..
            }))
            | Ok(Err(_))
            | Err(_) => OfferDecision::WantState {
                receiver_summary: None,
            },
            #[allow(
                clippy::wildcard_enum_match_arm,
                reason = "only GetStateAndSummaryResponse is a valid reply to GetStateAndSummaryQuery"
            )]
            Ok(Ok(_)) => OfferDecision::WantState {
                receiver_summary: None,
            },
        };

        if !replied {
            send_offer_response(&op_manager, sender_addr, id, key, decision);
        }
    }));
}

/// Run sender-side hash-before-send negotiation for one full-state broadcast
/// leg (`should_offer_state`, non-forced, peer at or above
/// `HASH_BEFORE_STREAM_MIN_VERSION`).
///
/// When `snapshot_token` is `Some(token)`, reuses (or populates) the token-
/// verified per-contract `blake3` cache on `Ring` so multi-peer fan-outs hash
/// the state at most once. When `None` (queued-state fallback), hashes `state`
/// directly without reading or populating the committed-state cache.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn negotiate_large_stream_offer<B: NetworkBridge>(
    bridge: &B,
    op_manager: &Arc<OpManager>,
    update_tx: Transaction,
    key: ContractKey,
    peer_addr: SocketAddr,
    peer_key: &PeerKey,
    state: &WrappedState,
    snapshot_token: Option<crate::ring::StateHashToken>,
    sent_summary: Option<&StateSummary<'static>>,
    sent_state_size: usize,
    deltas_suppressed: bool,
) -> StreamOfferOutcome {
    let Some((_guard, decision_rx)) = op_manager.stream_offers.register(update_tx, peer_addr, key)
    else {
        tracing::debug!(
            tx = %update_tx,
            contract = %key,
            peer = %peer_addr,
            "StreamOfferRegistry full; falling back to direct send"
        );
        return StreamOfferOutcome::ProceedStreaming;
    };

    let state_hash = if let Some(token) = snapshot_token
        && let Some(cached) = op_manager.ring.cached_state_blake3_for_token(&key, token)
    {
        cached
    } else {
        let Some(computed) = hash_wrapped_state_async(state.clone()).await else {
            return StreamOfferOutcome::ProceedStreaming;
        };
        if let Some(token) = snapshot_token {
            op_manager.ring.cache_state_blake3(&key, token, computed);
        }
        computed
    };
    let offer = UpdateMsg::OfferState {
        id: update_tx,
        key,
        state_hash,
        total_size: sent_state_size as u64,
    };

    // channel-safety: ok -- runs on the detached broadcast-queue worker task,
    // never on the event loop.
    if let Err(err) = bridge.send(peer_addr, NetMessage::from(offer)).await {
        tracing::debug!(
            tx = %update_tx,
            contract = %key,
            peer = %peer_addr,
            error = %err,
            "OfferState send failed; letting streaming path handle delivery failure"
        );
        return StreamOfferOutcome::ProceedStreaming;
    }

    let decision = match tokio::time::timeout(STREAM_OFFER_WAIT_TIMEOUT, decision_rx).await {
        Ok(Ok(decision)) => decision,
        Ok(Err(_)) | Err(_) => {
            tracing::debug!(
                tx = %update_tx,
                contract = %key,
                peer = %peer_addr,
                "OfferResponse timed out or cancelled; proceeding with full-state stream"
            );
            return StreamOfferOutcome::ProceedStreaming;
        }
    };

    apply_offer_decision(
        op_manager,
        update_tx,
        key,
        peer_addr,
        peer_key,
        sent_summary,
        sent_state_size,
        deltas_suppressed,
        decision,
    )
    .await
}

/// Apply a received [`OfferDecision`] on the sender side: skip streaming on
/// `AlreadyHave` or empty delta, downgrade to inline delta when a small delta
/// (`<= streaming_threshold`) is computed from `receiver_summary`, or fall back
/// to normal streaming.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn apply_offer_decision(
    op_manager: &Arc<OpManager>,
    update_tx: Transaction,
    key: ContractKey,
    peer_addr: SocketAddr,
    peer_key: &PeerKey,
    sent_summary: Option<&StateSummary<'static>>,
    sent_state_size: usize,
    deltas_suppressed: bool,
    decision: OfferDecision,
) -> StreamOfferOutcome {
    match decision {
        OfferDecision::AlreadyHave => {
            // Receiver cryptographically confirmed via 256-bit blake3 equality
            // that it already holds `state`. Refresh its interest TTL and seed
            // our cached summary of it with `sent_summary` (which describes
            // `state`) so future updates can send small deltas directly.
            op_manager
                .interest_manager
                .refresh_peer_interest(&key, peer_key);
            if let Some(summary) = sent_summary {
                let _ = op_manager.interest_manager.upsert_peer_summary_bounded(
                    &key,
                    peer_key,
                    summary.clone(),
                    SummaryPopulationSource::DigestAgreement,
                    Some(summary),
                );
            }
            tracing::debug!(
                tx = %update_tx,
                contract = %key,
                peer = %peer_addr,
                saved_bytes = sent_state_size,
                "Skipped large broadcast stream: peer already holds offered state hash"
            );
            StreamOfferOutcome::SkipAlreadyHave
        }
        OfferDecision::WantState { receiver_summary } => {
            let Some(summary_bytes) =
                receiver_summary.filter(|b| !b.is_empty() && b.len() <= MAX_OFFER_SUMMARY_LEN)
            else {
                return StreamOfferOutcome::ProceedStreaming;
            };

            let peer_summary = StateSummary::from(summary_bytes);
            let outcome = op_manager.interest_manager.upsert_peer_summary_bounded(
                &key,
                peer_key,
                peer_summary.clone(),
                SummaryPopulationSource::InterestSummary,
                sent_summary,
            );
            if matches!(outcome, SummaryPopulationOutcome::RejectedOversized) {
                return StreamOfferOutcome::ProceedStreaming;
            }

            if deltas_suppressed {
                return StreamOfferOutcome::ProceedStreaming;
            }
            let Some(ours) = sent_summary else {
                return StreamOfferOutcome::ProceedStreaming;
            };

            // Meter post-offer WASM delta computation on ExecCpuMicros so an
            // adversarial peer sending junk summaries cannot burn unmetered CPU.
            let delta_started = op_manager.ring.time_source.now();
            let delta_res = op_manager
                .interest_manager
                .compute_delta(op_manager, &key, &peer_summary, ours, sent_state_size)
                .await;
            // Before the metering: the wait was not the contract's CPU.
            if matches!(delta_res, Err(DeltaUnavailable::HandlerBusy(_)))
                && !full_state_allowed_when_handler_busy(sent_state_size)
            {
                return StreamOfferOutcome::SkipHandlerBusy;
            }
            let delta_elapsed_us = op_manager
                .ring
                .time_source
                .now()
                .saturating_duration_since(delta_started)
                .as_micros() as f64;
            op_manager.ring.report_contract_resource_usage(
                *key.id(),
                ResourceType::ExecCpuMicros,
                delta_elapsed_us,
            );

            match delta_res {
                Ok(None) => {
                    op_manager
                        .interest_manager
                        .refresh_peer_interest(&key, peer_key);
                    tracing::debug!(
                        tx = %update_tx,
                        contract = %key,
                        peer = %peer_addr,
                        saved_bytes = sent_state_size,
                        "Skipped large broadcast stream: receiver summary yielded empty delta"
                    );
                    StreamOfferOutcome::SkipLogicallyConverged
                }
                Ok(Some(delta))
                    if delta.as_ref().len() < sent_state_size
                        && !crate::operations::should_use_streaming(
                            op_manager.streaming_threshold,
                            delta.as_ref().len(),
                        ) =>
                {
                    tracing::debug!(
                        tx = %update_tx,
                        contract = %key,
                        peer = %peer_addr,
                        delta_bytes = delta.as_ref().len(),
                        full_state_bytes = sent_state_size,
                        "Downgraded large stream broadcast to inline delta via OfferResponse summary"
                    );
                    StreamOfferOutcome::SendInlineDelta(delta.into_bytes())
                }
                Ok(Some(_)) | Err(_) => StreamOfferOutcome::ProceedStreaming,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node::ConnectionError;
    use crate::operations::test_utils::make_contract_key;

    fn addr(port: u16) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], port))
    }

    type OnSendCallback = Arc<dyn Fn(SocketAddr, &NetMessage) + Send + Sync>;

    #[derive(Clone)]
    struct MockBridge {
        sent: Arc<Mutex<Vec<(SocketAddr, NetMessage)>>>,
        fail_send: bool,
        on_send: Option<OnSendCallback>,
    }

    impl NetworkBridge for MockBridge {
        async fn drop_connection(&mut self, _peer: SocketAddr) -> Result<(), ConnectionError> {
            Ok(())
        }

        async fn send(&self, target: SocketAddr, msg: NetMessage) -> Result<(), ConnectionError> {
            if self.fail_send {
                return Err(ConnectionError::SendNotCompleted(target));
            }
            if let Some(cb) = &self.on_send {
                cb(target, &msg);
            }
            self.sent.lock().push((target, msg));
            Ok(())
        }

        async fn send_stream(
            &self,
            _target_addr: SocketAddr,
            _stream_id: crate::transport::StreamId,
            _data: bytes::Bytes,
            _metadata: Option<bytes::Bytes>,
            _stream_kind: crate::node::OutboundStreamKind,
        ) -> Result<(), ConnectionError> {
            Ok(())
        }

        async fn pipe_stream(
            &self,
            _target_addr: SocketAddr,
            _outbound_stream_id: crate::transport::StreamId,
            _inbound_handle: crate::transport::IncomingStream,
            _metadata: Option<bytes::Bytes>,
            _stream_kind: crate::node::OutboundStreamKind,
        ) -> Result<(), ConnectionError> {
            Ok(())
        }
    }

    #[test]
    fn registry_rejects_spoofed_peer_and_wrong_contract_without_evicting_legit_offer() {
        let reg = Arc::new(StreamOfferRegistry::with_limits(
            8,
            4,
            4,
            2,
            MAX_INBOUND_OFFER_INFLIGHT_SIZE,
            MIN_INBOUND_OFFER_INTERVAL,
        ));
        let tx = Transaction::new::<UpdateMsg>();
        let key_a = make_contract_key(1);
        let key_b = make_contract_key(2);
        let legit_peer = addr(10_001);
        let attacker = addr(10_002);

        let (_guard, mut rx) = reg
            .register(tx, legit_peer, key_a)
            .expect("register legitimate offer");
        assert_eq!(reg.pending_len(), 1);

        // Duplicate tx_id is rejected while active.
        assert!(reg.register(tx, legit_peer, key_a).is_none());

        // Wrong peer with right tx + key must be rejected and leave entry intact.
        assert!(!reg.resolve_ref(tx, attacker, key_a, &OfferDecision::AlreadyHave));
        assert_eq!(reg.pending_len(), 1);
        assert!(rx.try_recv().is_err());

        // Right peer with wrong contract key must also be rejected.
        assert!(!reg.resolve_ref(tx, legit_peer, key_b, &OfferDecision::AlreadyHave));
        assert_eq!(reg.pending_len(), 1);
        assert!(rx.try_recv().is_err());

        // Right peer + right contract resolves cleanly and decrements counts.
        assert!(reg.resolve_ref(tx, legit_peer, key_a, &OfferDecision::AlreadyHave));
        assert_eq!(reg.pending_len(), 0);
        assert_eq!(reg.peer_pending_len(legit_peer), 0);
        assert_eq!(rx.try_recv(), Ok(OfferDecision::AlreadyHave));

        // Second resolve on same tx_id returns false cleanly.
        assert!(!reg.resolve_ref(tx, legit_peer, key_a, &OfferDecision::AlreadyHave));
    }

    #[test]
    fn registry_enforces_per_peer_and_global_caps_and_cleans_up_on_drop() {
        let reg = Arc::new(StreamOfferRegistry::with_limits(
            3,
            2,
            4,
            2,
            MAX_INBOUND_OFFER_INFLIGHT_SIZE,
            MIN_INBOUND_OFFER_INTERVAL,
        ));
        let key = make_contract_key(3);
        let p1 = addr(10_101);
        let p2 = addr(10_102);

        let g1 = reg
            .register(Transaction::new::<UpdateMsg>(), p1, key)
            .unwrap()
            .0;
        let g2 = reg
            .register(Transaction::new::<UpdateMsg>(), p1, key)
            .unwrap()
            .0;
        // Per-peer cap (2) blocks a third offer to p1, while p2 still fits.
        assert!(
            reg.register(Transaction::new::<UpdateMsg>(), p1, key)
                .is_none()
        );
        let g3 = reg
            .register(Transaction::new::<UpdateMsg>(), p2, key)
            .unwrap()
            .0;
        // Global cap (3) now blocks p2 as well.
        assert!(
            reg.register(Transaction::new::<UpdateMsg>(), p2, key)
                .is_none()
        );
        assert_eq!(reg.pending_len(), 3);
        assert_eq!(reg.peer_pending_len(p1), 2);
        assert_eq!(reg.peer_pending_len(p2), 1);

        drop(g1);
        assert_eq!(reg.pending_len(), 2);
        assert_eq!(reg.peer_pending_len(p1), 1);

        drop(g2);
        drop(g3);
        assert_eq!(reg.pending_len(), 0);
        assert_eq!(reg.peer_pending_len(p1), 0);
        assert_eq!(reg.peer_pending_len(p2), 0);
    }

    #[test]
    fn cancel_peer_wakes_only_disconnected_peer_offers() {
        let reg = Arc::new(StreamOfferRegistry::with_limits(
            8,
            4,
            4,
            2,
            MAX_INBOUND_OFFER_INFLIGHT_SIZE,
            MIN_INBOUND_OFFER_INTERVAL,
        ));
        let key = make_contract_key(4);
        let p1 = addr(10_201);
        let p2 = addr(10_202);

        let (_g1, mut rx1) = reg
            .register(Transaction::new::<UpdateMsg>(), p1, key)
            .unwrap();
        let (_g2, mut rx2) = reg
            .register(Transaction::new::<UpdateMsg>(), p2, key)
            .unwrap();

        assert_eq!(reg.cancel_peer(p1), 1);
        assert_eq!(reg.pending_len(), 1);
        assert_eq!(reg.peer_pending_len(p1), 0);
        assert_eq!(reg.peer_pending_len(p2), 1);
        assert!(matches!(
            rx1.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        ));
        assert!(matches!(
            rx2.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
    }

    #[test]
    fn inbound_admission_enforces_per_peer_global_interval_and_inflight_size() {
        let reg = Arc::new(StreamOfferRegistry::with_limits(
            8,
            4,
            3,
            2,
            1_000_000,
            Duration::from_millis(50),
        ));
        let k1 = *make_contract_key(50).id();
        let k2 = *make_contract_key(51).id();
        let p1 = addr(10_301);
        let p2 = addr(10_302);
        let t0 = Instant::now();

        // A single state > max_inbound_inflight_size is admitted only alone,
        // and holds the whole budget until released.
        let oversize = reg.try_admit_inbound_offer(p1, 1_000_001).unwrap();
        assert!(reg.try_admit_inbound_offer(p2, 1).is_none());
        assert!(reg.try_admit_inbound_offer(p2, 1_000_001).is_none());
        // A summary-only (zero-size) query reads no state and is not refused
        // for size while the oversize read holds the budget.
        let summary_only = reg.try_admit_inbound_offer(p2, 0).unwrap();
        drop(summary_only);
        drop(oversize);
        let small = reg.try_admit_inbound_offer(p2, 1).unwrap();
        assert!(
            reg.try_admit_inbound_offer(p1, 1_000_001).is_none(),
            "an oversize read must not join one already in flight"
        );
        drop(small);
        assert_eq!(reg.inbound_inflight_size(), 0);

        assert!(reg.allow_inbound_offer_reply(p1, k1, t0));
        // Same (peer, contract) inside 50ms interval is throttled.
        assert!(!reg.allow_inbound_offer_reply(p1, k1, t0 + Duration::from_millis(20)));
        // A different contract from the same peer is not blocked by k1's interval.
        assert!(reg.allow_inbound_offer_reply(p1, k2, t0 + Duration::from_millis(20)));
        // After 50ms interval elapses, (p1, k1) is allowed again.
        assert!(reg.allow_inbound_offer_reply(p1, k1, t0 + Duration::from_millis(50)));

        let g1 = reg.try_admit_inbound_offer(p1, 400_000).unwrap();
        let g2 = reg.try_admit_inbound_offer(p1, 400_000).unwrap();
        // Per-peer concurrency cap (2) rejects p1's 3rd offer.
        assert!(reg.try_admit_inbound_offer(p1, 100_000).is_none());
        // In-flight byte cap (800_000 + 250_000 > 1_000_000) rejects p2's oversized read.
        assert!(reg.try_admit_inbound_offer(p2, 250_000).is_none());
        // Smaller p2 offer fits within both caps (3rd global, 1_000_000 bytes).
        let g3 = reg.try_admit_inbound_offer(p2, 200_000).unwrap();
        assert_eq!(reg.inbound_active_len(), 3);
        assert_eq!(reg.inbound_inflight_size(), 1_000_000);
        // Global concurrency cap (3) rejects another peer.
        assert!(reg.try_admit_inbound_offer(addr(10_303), 1).is_none());

        drop(g1);
        drop(g2);
        drop(g3);
        assert_eq!(reg.inbound_active_len(), 0);
        assert_eq!(reg.inbound_inflight_size(), 0);

        // Per-peer 1-second reply cap stops unhosted-key floods silently.
        let spammer = addr(10_399);
        for i in 0..MAX_INBOUND_OFFER_REPLIES_PER_PEER_PER_SEC {
            let k = *make_contract_key((i as u8).wrapping_add(100)).id();
            assert!(
                reg.allow_inbound_offer_reply(spammer, k, t0),
                "reply {i} within 1s cap must be allowed"
            );
        }
        let extra_k = *make_contract_key(250).id();
        assert!(
            !reg.allow_inbound_offer_reply(spammer, extra_k, t0),
            "reply past MAX_INBOUND_OFFER_REPLIES_PER_PEER_PER_SEC must be silently dropped"
        );
        assert!(reg.allow_inbound_offer_reply(spammer, extra_k, t0 + Duration::from_secs(1)));
    }

    #[test]
    fn offer_decision_bincode_round_trip_and_oversized_deserialization_rejected() {
        let exact_cap = vec![0x7Au8; MAX_OFFER_SUMMARY_LEN];
        for decision in [
            OfferDecision::AlreadyHave,
            OfferDecision::WantState {
                receiver_summary: None,
            },
            OfferDecision::WantState {
                receiver_summary: Some(vec![1, 2, 3, 4]),
            },
            OfferDecision::WantState {
                receiver_summary: Some(exact_cap.clone()),
            },
        ] {
            let encoded = bincode::serialize(&decision).expect("serialize OfferDecision");
            let decoded: OfferDecision =
                bincode::deserialize(&encoded).expect("deserialize valid OfferDecision");
            assert_eq!(decoded, decision);
        }

        // Custom Debug must not dump raw summary bytes.
        let dbg = format!(
            "{:?}",
            OfferDecision::WantState {
                receiver_summary: Some(exact_cap),
            }
        );
        assert!(
            dbg.len() < 128 && dbg.contains(&MAX_OFFER_SUMMARY_LEN.to_string()),
            "Debug must report length without dumping raw bytes: {dbg}"
        );

        // Hand-crafted bincode WantState claiming MAX_OFFER_SUMMARY_LEN + 1 bytes
        // AND claiming 1 GiB must both be rejected at decode time without OOM.
        for bad_len in [(MAX_OFFER_SUMMARY_LEN as u64) + 1, 1_000_000_000u64] {
            let mut crafted = Vec::new();
            crafted.extend_from_slice(&1u32.to_le_bytes()); // WantState variant index
            crafted.push(1u8); // Option::Some
            crafted.extend_from_slice(&bad_len.to_le_bytes()); // Vec length prefix
            let res: Result<OfferDecision, _> = bincode::deserialize(&crafted);
            assert!(
                res.is_err(),
                "oversized receiver_summary length {bad_len} must be rejected at bincode decode"
            );
        }
    }

    #[test]
    fn classify_offer_snapshot_distinguishes_match_mismatch_exact_cap_and_oversized_summary() {
        let state_a = vec![0xAAu8; 80_000];
        let state_b = vec![0xBBu8; 80_000];
        let hash_a = state_blake3_hash(&state_a);
        let exact_cap_summary = vec![7u8; MAX_OFFER_SUMMARY_LEN];
        let huge_summary = vec![9u8; MAX_OFFER_SUMMARY_LEN + 1];

        assert_eq!(
            classify_offer_snapshot(&hash_a, Some((&state_a, &exact_cap_summary))),
            OfferDecision::AlreadyHave
        );
        assert_eq!(
            classify_offer_snapshot(&hash_a, Some((&state_b, &exact_cap_summary))),
            OfferDecision::WantState {
                receiver_summary: Some(exact_cap_summary),
            }
        );
        assert_eq!(
            classify_offer_snapshot(&hash_a, Some((&state_b, &huge_summary))),
            OfferDecision::WantState {
                receiver_summary: None,
            }
        );
        assert_eq!(
            classify_offer_snapshot(&hash_a, Some((&state_b, &[]))),
            OfferDecision::WantState {
                receiver_summary: None,
            }
        );
        assert_eq!(
            classify_offer_snapshot(&hash_a, None),
            OfferDecision::WantState {
                receiver_summary: None,
            }
        );
    }

    #[derive(Clone)]
    enum HandlerSnapshotBehavior {
        Ok(Vec<u8>, Vec<u8>),
        /// Like `Ok`, but the state read answers only after this delay.
        Slow(Duration, Vec<u8>, Vec<u8>),
        Err,
        Hang,
    }

    #[derive(Clone)]
    enum HandlerDeltaBehavior {
        Ok(Vec<u8>),
        Err,
    }

    async fn build_offer_test_op_manager(
        id: &str,
        snapshot_behavior: Arc<Mutex<HandlerSnapshotBehavior>>,
        delta_behavior: Arc<Mutex<HandlerDeltaBehavior>>,
    ) -> (
        Arc<OpManager>,
        crate::node::EventLoopNotificationsReceiver,
        Arc<std::sync::atomic::AtomicUsize>,
        Arc<std::sync::atomic::AtomicUsize>,
        Arc<std::sync::atomic::AtomicUsize>,
        Box<dyn std::any::Any>,
    ) {
        let config_args = crate::config::ConfigArgs {
            id: Some(id.to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        let (notifications, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, mut ch_channel, wait_for_event) =
            crate::contract::contract_handler_channel();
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
        op_manager.ring.attach_op_manager(&op_manager);

        let snapshot_queries = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let summary_queries = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let delta_queries = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let snap_q = Arc::clone(&snapshot_queries);
        let sum_q = Arc::clone(&summary_queries);
        let delta_q = Arc::clone(&delta_queries);
        let handler = tokio::spawn(async move {
            while let Ok((id, ev, _priority)) = ch_channel.recv_from_sender().await {
                #[allow(clippy::wildcard_enum_match_arm)]
                match ev {
                    ContractHandlerEvent::GetStateAndSummaryQuery { key } => {
                        snap_q.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        let behavior = snapshot_behavior.lock().clone();
                        match behavior {
                            HandlerSnapshotBehavior::Slow(delay, state, summary) => {
                                tokio::time::sleep(delay).await;
                                let resp = ContractHandlerEvent::GetStateAndSummaryResponse {
                                    key,
                                    snapshot: Ok((
                                        WrappedState::new(state),
                                        StateSummary::from(summary),
                                    )),
                                };
                                if ch_channel.send_to_sender(id, resp).await.is_err() {
                                    break;
                                }
                            }
                            HandlerSnapshotBehavior::Ok(state, summary) => {
                                let resp = ContractHandlerEvent::GetStateAndSummaryResponse {
                                    key,
                                    snapshot: Ok((
                                        WrappedState::new(state),
                                        StateSummary::from(summary),
                                    )),
                                };
                                if ch_channel.send_to_sender(id, resp).await.is_err() {
                                    break;
                                }
                            }
                            HandlerSnapshotBehavior::Err => {
                                let resp = ContractHandlerEvent::GetStateAndSummaryResponse {
                                    key,
                                    snapshot: Err(crate::contract::ExecutorError::other(
                                        crate::contract::ContractQueueFull,
                                    )),
                                };
                                if ch_channel.send_to_sender(id, resp).await.is_err() {
                                    break;
                                }
                            }
                            HandlerSnapshotBehavior::Hang => {
                                // Intentionally do not reply so INBOUND_OFFER_HANDLER_TIMEOUT fires.
                            }
                        }
                    }
                    ContractHandlerEvent::GetSummaryQuery { key } => {
                        sum_q.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        let behavior = snapshot_behavior.lock().clone();
                        match behavior {
                            HandlerSnapshotBehavior::Ok(_state, summary)
                            | HandlerSnapshotBehavior::Slow(_, _state, summary) => {
                                let resp = ContractHandlerEvent::GetSummaryResponse {
                                    key,
                                    summary: Ok(StateSummary::from(summary)),
                                };
                                if ch_channel.send_to_sender(id, resp).await.is_err() {
                                    break;
                                }
                            }
                            HandlerSnapshotBehavior::Err => {
                                let resp = ContractHandlerEvent::GetSummaryResponse {
                                    key,
                                    summary: Err(crate::contract::ExecutorError::other(
                                        crate::contract::ContractQueueFull,
                                    )),
                                };
                                if ch_channel.send_to_sender(id, resp).await.is_err() {
                                    break;
                                }
                            }
                            HandlerSnapshotBehavior::Hang => {
                                // Intentionally do not reply so INBOUND_OFFER_HANDLER_TIMEOUT fires.
                            }
                        }
                    }
                    ContractHandlerEvent::GetDeltaQuery { key, .. } => {
                        delta_q.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        let delta = match delta_behavior.lock().clone() {
                            HandlerDeltaBehavior::Ok(bytes) => {
                                Ok(freenet_stdlib::prelude::StateDelta::from(bytes))
                            }
                            HandlerDeltaBehavior::Err => {
                                Err(crate::contract::ExecutorError::other(anyhow::anyhow!(
                                    "get_state_delta failed"
                                )))
                            }
                        };
                        let resp = ContractHandlerEvent::GetDeltaResponse { key, delta };
                        if ch_channel.send_to_sender(id, resp).await.is_err() {
                            break;
                        }
                    }
                    other => panic!("unexpected handler event in stream_offer test: {other:?}"),
                }
            }
        });

        let guard: Box<dyn std::any::Any> =
            Box::new((handler, result_router_rx, task_monitor, wait_for_event));
        (
            op_manager,
            notifications,
            snapshot_queries,
            summary_queries,
            delta_queries,
            guard,
        )
    }

    async fn recv_offer_response(
        notifications: &mut crate::node::EventLoopNotificationsReceiver,
    ) -> (SocketAddr, Transaction, ContractKey, OfferDecision) {
        let ev = tokio::time::timeout(
            Duration::from_secs(3),
            notifications.notifications_receiver.recv(),
        )
        .await
        .expect("expected OfferResponse notification")
        .expect("notification channel open");
        #[allow(
            clippy::wildcard_enum_match_arm,
            reason = "test helper expects only NodeEvent::SendNetMessage(UpdateMsg::OfferResponse)"
        )]
        match ev {
            either::Either::Right(NodeEvent::SendNetMessage { target, msg }) => match *msg {
                NetMessage::V1(crate::message::NetMessageV1::Update(
                    UpdateMsg::OfferResponse { id, key, decision },
                )) => (target, id, key, decision),
                other => panic!("expected OfferResponse NetMessage, got {other:?}"),
            },
            other => panic!("expected SendNetMessage NodeEvent, got {other:?}"),
        }
    }

    /// A hosted state larger than `MAX_INBOUND_OFFER_INFLIGHT_SIZE`, offered
    /// with a matching hash on a cold cache, must be recognised as already
    /// held. Before the fix the size guard refused it and answered `WantState`,
    /// so the sender streamed the whole state (50 MB in the 2026-12-04 soak)
    /// to a peer that already had it.
    #[tokio::test]
    async fn oversize_hosted_state_with_matching_hash_answers_already_have() {
        use std::sync::atomic::Ordering;

        let state_bytes = vec![0x5au8; 4096];
        let snap_behavior = Arc::new(Mutex::new(HandlerSnapshotBehavior::Ok(
            state_bytes.clone(),
            vec![0x22u8; 32],
        )));
        let delta_behavior = Arc::new(Mutex::new(HandlerDeltaBehavior::Ok(Vec::new())));
        let (op_manager, mut notifications, snapshot_queries, _summary, _delta, _guard) =
            build_offer_test_op_manager(
                "offer-inbound-oversize",
                Arc::clone(&snap_behavior),
                delta_behavior,
            )
            .await;

        let key = make_contract_key(12);
        let recorded_size = (MAX_INBOUND_OFFER_INFLIGHT_SIZE as u64) * 3;
        let _ = op_manager.ring.host_contract(
            key,
            recorded_size,
            crate::ring::AccessType::Put,
            crate::ring::HostingCause::Other,
        );
        // `committed_state_size` (the handler's size estimate) is read from
        // the disk tracker, which the test node has no instance of.
        op_manager
            .ring
            .seed_disk_tracker_for_test([(key, recorded_size)]);
        assert!(
            op_manager.ring.committed_state_size(&key).unwrap_or(0) as usize
                > MAX_INBOUND_OFFER_INFLIGHT_SIZE,
            "the test must exercise a state above the in-flight budget"
        );

        let tx = Transaction::new::<UpdateMsg>();
        let peer = addr(18_200);
        handle_inbound_offer_state(
            Arc::clone(&op_manager),
            tx,
            key,
            state_blake3_hash(&state_bytes),
            peer,
        );
        let (to, id, got_key, decision) = recv_offer_response(&mut notifications).await;
        assert_eq!((to, id, got_key), (peer, tx, key));
        assert_eq!(decision, OfferDecision::AlreadyHave);
        assert_eq!(snapshot_queries.load(Ordering::Relaxed), 1);
        wait_for_inbound_release(&op_manager).await;

        // The read cached the hash: another peer's offer is answered without
        // reading the state again.
        let tx2 = Transaction::new::<UpdateMsg>();
        handle_inbound_offer_state(
            Arc::clone(&op_manager),
            tx2,
            key,
            state_blake3_hash(&state_bytes),
            addr(18_201),
        );
        let (_, id, _, decision) = recv_offer_response(&mut notifications).await;
        assert_eq!((id, decision), (tx2, OfferDecision::AlreadyHave));
        assert_eq!(snapshot_queries.load(Ordering::Relaxed), 1);
    }

    /// Poll until no inbound offer permit is held. The permit drops after the
    /// reply is sent, so an immediate check would race the handler task.
    async fn wait_for_inbound_release(op_manager: &Arc<OpManager>) {
        for _ in 0..1000 {
            if op_manager.stream_offers.inbound_active_len() == 0 {
                assert_eq!(op_manager.stream_offers.inbound_inflight_size(), 0);
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("inbound offer permit was never released");
    }

    /// A state read that outlasts `INBOUND_OFFER_HANDLER_TIMEOUT` is answered
    /// `WantState` on time, and its late result still caches the hash, so the
    /// next offer for the same state is `AlreadyHave` without another read.
    /// Before, the late result was dropped and every offer for a state whose
    /// read is slow (a 50 MB state) paid the read and was still streamed.
    #[tokio::test(start_paused = true)]
    async fn slow_state_read_still_warms_hash_cache_after_timely_want_state() {
        use std::sync::atomic::Ordering;

        let state_bytes = vec![0x6bu8; 4096];
        let delay = INBOUND_OFFER_HANDLER_TIMEOUT + Duration::from_millis(600);
        let snap_behavior = Arc::new(Mutex::new(HandlerSnapshotBehavior::Slow(
            delay,
            state_bytes.clone(),
            vec![0x33u8; 32],
        )));
        let delta_behavior = Arc::new(Mutex::new(HandlerDeltaBehavior::Ok(Vec::new())));
        let (op_manager, mut notifications, snapshot_queries, _summary, _delta, _guard) =
            build_offer_test_op_manager("offer-inbound-slow", snap_behavior, delta_behavior).await;
        let key = make_contract_key(13);
        let _ = op_manager.ring.host_contract(
            key,
            state_bytes.len() as u64,
            crate::ring::AccessType::Put,
            crate::ring::HostingCause::Other,
        );

        let tx = Transaction::new::<UpdateMsg>();
        handle_inbound_offer_state(
            Arc::clone(&op_manager),
            tx,
            key,
            state_blake3_hash(&state_bytes),
            addr(18_300),
        );
        let (_, id, _, decision) = recv_offer_response(&mut notifications).await;
        assert_eq!(
            (id, decision),
            (
                tx,
                OfferDecision::WantState {
                    receiver_summary: None
                }
            )
        );
        assert_eq!(
            op_manager.stream_offers.inbound_active_len(),
            1,
            "the permit stays held while the read the handler is doing finishes"
        );
        assert_eq!(
            op_manager.stream_offers.inbound_inflight_size(),
            1,
            "a full-state read of unknown size is admitted as at least 1 byte"
        );
        assert!(
            notifications.notifications_receiver.try_recv().is_err(),
            "exactly one reply per offer"
        );
        wait_for_inbound_release(&op_manager).await;
        assert!(
            notifications.notifications_receiver.try_recv().is_err(),
            "the late result must not send a second reply"
        );

        let tx2 = Transaction::new::<UpdateMsg>();
        handle_inbound_offer_state(
            Arc::clone(&op_manager),
            tx2,
            key,
            state_blake3_hash(&state_bytes),
            addr(18_301),
        );
        let (_, id, _, decision) = recv_offer_response(&mut notifications).await;
        assert_eq!((id, decision), (tx2, OfferDecision::AlreadyHave));
        assert_eq!(snapshot_queries.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn handle_inbound_offer_state_covers_match_mismatch_error_timeout_unhosted_and_caps() {
        use std::sync::atomic::Ordering;

        let state_bytes = vec![0x42u8; 80_000];
        let summary_bytes = vec![0x11u8; 32];
        let snap_behavior = Arc::new(Mutex::new(HandlerSnapshotBehavior::Ok(
            state_bytes.clone(),
            summary_bytes.clone(),
        )));
        let delta_behavior = Arc::new(Mutex::new(HandlerDeltaBehavior::Ok(Vec::new())));
        let (
            op_manager,
            mut notifications,
            snapshot_queries,
            summary_queries,
            _delta_queries,
            _guard,
        ) = build_offer_test_op_manager(
            "offer-inbound-e2e",
            Arc::clone(&snap_behavior),
            delta_behavior,
        )
        .await;

        let hosted_key = make_contract_key(10);
        let unhosted_key = make_contract_key(11);
        let _ = op_manager.ring.host_contract(
            hosted_key,
            state_bytes.len() as u64,
            crate::ring::AccessType::Put,
            crate::ring::HostingCause::Other,
        );
        let peer1 = addr(18_100);
        let peer2 = addr(18_101);
        let peer_cache_hit = addr(18_109);

        // 1. Hosted contract with cold cache and matching blake3 hash -> runs
        //    1 GetStateAndSummaryQuery, populates the O(1) BLAKE3 cache, and
        //    replies AlreadyHave. An immediate back-to-back duplicate for the
        //    same (peer, contract) is dropped silently by the throttle.
        let tx1 = Transaction::new::<UpdateMsg>();
        let state_hash = state_blake3_hash(&state_bytes);
        handle_inbound_offer_state(Arc::clone(&op_manager), tx1, hosted_key, state_hash, peer1);
        handle_inbound_offer_state(
            Arc::clone(&op_manager),
            Transaction::new::<UpdateMsg>(),
            hosted_key,
            state_hash,
            peer1,
        );
        let (to, id, key, decision) = recv_offer_response(&mut notifications).await;
        assert_eq!((to, id, key), (peer1, tx1, hosted_key));
        assert_eq!(decision, OfferDecision::AlreadyHave);
        tokio::task::yield_now().await;
        assert!(
            notifications.notifications_receiver.try_recv().is_err(),
            "throttled duplicate OfferState must be dropped silently"
        );
        assert_eq!(snapshot_queries.load(Ordering::Relaxed), 1);
        assert_eq!(summary_queries.load(Ordering::Relaxed), 0);

        // 1b. Another peer offering the SAME hash hits the O(1) BLAKE3 cache
        //     synchronously with ZERO contract handler queries.
        let tx1b = Transaction::new::<UpdateMsg>();
        handle_inbound_offer_state(
            Arc::clone(&op_manager),
            tx1b,
            hosted_key,
            state_hash,
            peer_cache_hit,
        );
        let (to, id, key, decision) = recv_offer_response(&mut notifications).await;
        assert_eq!((to, id, key), (peer_cache_hit, tx1b, hosted_key));
        assert_eq!(decision, OfferDecision::AlreadyHave);
        assert_eq!(
            snapshot_queries.load(Ordering::Relaxed),
            1,
            "cache-hit AlreadyHave must not query GetStateAndSummaryQuery"
        );
        assert_eq!(
            summary_queries.load(Ordering::Relaxed),
            0,
            "cache-hit AlreadyHave must not query GetSummaryQuery"
        );

        // 2. Hosted contract with warm cache and MISMATCHING hash -> skips
        //    GetStateAndSummaryQuery and runs only GetSummaryQuery (0 state
        //    bytes read), replying WantState with local summary.
        let tx2 = Transaction::new::<UpdateMsg>();
        handle_inbound_offer_state(
            Arc::clone(&op_manager),
            tx2,
            hosted_key,
            state_blake3_hash(b"different-state"),
            peer2,
        );
        let (to, id, key, decision) = recv_offer_response(&mut notifications).await;
        assert_eq!((to, id, key), (peer2, tx2, hosted_key));
        assert_eq!(
            decision,
            OfferDecision::WantState {
                receiver_summary: Some(summary_bytes),
            }
        );
        assert_eq!(
            snapshot_queries.load(Ordering::Relaxed),
            1,
            "cache-hit mismatch must not re-read full state"
        );
        assert_eq!(
            summary_queries.load(Ordering::Relaxed),
            1,
            "cache-hit mismatch must query GetSummaryQuery"
        );

        // 3. After `commit_state_write` invalidates the cache, a handler Err on
        //    GetStateAndSummaryQuery returns WantState(None).
        op_manager
            .ring
            .commit_state_write(&hosted_key, state_bytes.len());
        *snap_behavior.lock() = HandlerSnapshotBehavior::Err;
        let peer3 = addr(18_102);
        let tx3 = Transaction::new::<UpdateMsg>();
        handle_inbound_offer_state(
            Arc::clone(&op_manager),
            tx3,
            hosted_key,
            state_blake3_hash(&state_bytes),
            peer3,
        );
        let (to, id, key, decision) = recv_offer_response(&mut notifications).await;
        assert_eq!((to, id, key), (peer3, tx3, hosted_key));
        assert_eq!(
            decision,
            OfferDecision::WantState {
                receiver_summary: None,
            }
        );
        assert_eq!(snapshot_queries.load(Ordering::Relaxed), 2);

        // 4. Unhosted contract -> immediate WantState(None) with ZERO handler queries,
        //    and an immediate duplicate for the same (peer, unhosted_key) is dropped
        //    silently on the synchronous fast path.
        let tx4 = Transaction::new::<UpdateMsg>();
        handle_inbound_offer_state(
            Arc::clone(&op_manager),
            tx4,
            unhosted_key,
            state_hash,
            peer1,
        );
        handle_inbound_offer_state(
            Arc::clone(&op_manager),
            Transaction::new::<UpdateMsg>(),
            unhosted_key,
            state_hash,
            peer1,
        );
        let (to, id, key, decision) = recv_offer_response(&mut notifications).await;
        assert_eq!((to, id, key), (peer1, tx4, unhosted_key));
        assert_eq!(
            decision,
            OfferDecision::WantState {
                receiver_summary: None,
            }
        );
        assert!(
            notifications.notifications_receiver.try_recv().is_err(),
            "throttled duplicate unhosted OfferState must be dropped silently"
        );
        assert_eq!(
            snapshot_queries.load(Ordering::Relaxed),
            2,
            "unhosted contract must not touch the contract handler"
        );

        // 5. Saturated per-peer inbound concurrency -> immediate WantState(None), 0 queries.
        let peer4 = addr(18_103);
        let p_a = op_manager
            .stream_offers
            .try_admit_inbound_offer(peer4, 1)
            .unwrap();
        let p_b = op_manager
            .stream_offers
            .try_admit_inbound_offer(peer4, 1)
            .unwrap();
        let tx5 = Transaction::new::<UpdateMsg>();
        handle_inbound_offer_state(
            Arc::clone(&op_manager),
            tx5,
            hosted_key,
            state_blake3_hash(&state_bytes),
            peer4,
        );
        let (to, id, key, decision) = recv_offer_response(&mut notifications).await;
        assert_eq!((to, id, key), (peer4, tx5, hosted_key));
        assert_eq!(
            decision,
            OfferDecision::WantState {
                receiver_summary: None,
            }
        );
        assert_eq!(
            snapshot_queries.load(Ordering::Relaxed),
            2,
            "saturated per-peer permits must short-circuit without touching the handler"
        );
        drop(p_a);
        drop(p_b);

        // 5b. Cache-hit mismatch with saturated per-peer permits -> immediate
        //     WantState(None) with zero GetSummaryQuery calls.
        let tok_warm = op_manager.ring.state_hash_token(&hosted_key);
        op_manager
            .ring
            .cache_state_blake3(&hosted_key, tok_warm, state_hash);
        let peer_sat_mismatch = addr(18_110);
        let p_c = op_manager
            .stream_offers
            .try_admit_inbound_offer(peer_sat_mismatch, 1)
            .unwrap();
        let p_d = op_manager
            .stream_offers
            .try_admit_inbound_offer(peer_sat_mismatch, 1)
            .unwrap();
        let tx5b = Transaction::new::<UpdateMsg>();
        handle_inbound_offer_state(
            Arc::clone(&op_manager),
            tx5b,
            hosted_key,
            state_blake3_hash(b"different-state-sat"),
            peer_sat_mismatch,
        );
        let (to, id, key, decision) = recv_offer_response(&mut notifications).await;
        assert_eq!((to, id, key), (peer_sat_mismatch, tx5b, hosted_key));
        assert_eq!(
            decision,
            OfferDecision::WantState {
                receiver_summary: None,
            }
        );
        assert_eq!(
            summary_queries.load(Ordering::Relaxed),
            1,
            "saturated per-peer permits on cache-hit mismatch must not query GetSummaryQuery"
        );
        drop(p_c);
        drop(p_d);

        // 5c. Cache-hit mismatch with GetSummaryQuery Err -> WantState(None)
        //     and permit released cleanly.
        *snap_behavior.lock() = HandlerSnapshotBehavior::Err;
        let peer_err_mismatch = addr(18_111);
        let tx5c = Transaction::new::<UpdateMsg>();
        handle_inbound_offer_state(
            Arc::clone(&op_manager),
            tx5c,
            hosted_key,
            state_blake3_hash(b"different-state-err"),
            peer_err_mismatch,
        );
        let (to, id, key, decision) = recv_offer_response(&mut notifications).await;
        assert_eq!((to, id, key), (peer_err_mismatch, tx5c, hosted_key));
        assert_eq!(
            decision,
            OfferDecision::WantState {
                receiver_summary: None,
            }
        );
        assert_eq!(summary_queries.load(Ordering::Relaxed), 2);
        tokio::task::yield_now().await;
        assert_eq!(op_manager.stream_offers.inbound_active_len(), 0);
        op_manager.ring.invalidate_state_blake3(&hosted_key);

        // 6. Stalled contract handler -> INBOUND_OFFER_HANDLER_TIMEOUT fires,
        //    emits WantState(None), and releases inbound permit cleanly.
        *snap_behavior.lock() = HandlerSnapshotBehavior::Hang;
        let peer5 = addr(18_104);
        let tx6 = Transaction::new::<UpdateMsg>();
        handle_inbound_offer_state(
            Arc::clone(&op_manager),
            tx6,
            hosted_key,
            state_blake3_hash(&state_bytes),
            peer5,
        );
        let (to, id, key, decision) = recv_offer_response(&mut notifications).await;
        assert_eq!((to, id, key), (peer5, tx6, hosted_key));
        assert_eq!(
            decision,
            OfferDecision::WantState {
                receiver_summary: None,
            }
        );
        // The permit is held while the late result is awaited, and released
        // once INBOUND_OFFER_LATE_RESULT_WAIT runs out on a handler that
        // never answers.
        assert_eq!(op_manager.stream_offers.inbound_active_len(), 1);
        // Paused (current-thread runtime, shared by the handler task) for the
        // rest of this test, so the waits below cost no wall time.
        tokio::time::pause();
        tokio::time::sleep(INBOUND_OFFER_LATE_RESULT_WAIT - Duration::from_secs(1)).await;
        assert_eq!(
            op_manager.stream_offers.inbound_active_len(),
            1,
            "the permit must be held for the whole late-result wait"
        );
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(
            op_manager.stream_offers.inbound_active_len(),
            0,
            "inbound permit must be released after the late-result wait"
        );
        assert!(
            notifications.notifications_receiver.try_recv().is_err(),
            "a handler that never answers gets exactly one reply"
        );
    }

    #[tokio::test]
    async fn apply_offer_decision_covers_skip_delta_downgrade_boundaries_and_fallback() {
        use std::sync::atomic::Ordering;

        let state_bytes = vec![0x55u8; 100_000];
        let our_summary = StateSummary::from(vec![0xAAu8; 32]);
        let their_summary = vec![0xBBu8; 32];
        let snap_behavior = Arc::new(Mutex::new(HandlerSnapshotBehavior::Ok(
            state_bytes.clone(),
            our_summary.as_ref().to_vec(),
        )));
        let delta_behavior = Arc::new(Mutex::new(HandlerDeltaBehavior::Ok(vec![1u8, 2, 3, 4])));
        let (op_manager, _notifications, _snap_queries, _summary_queries, delta_queries, _guard) =
            build_offer_test_op_manager(
                "offer-sender-decision",
                snap_behavior,
                Arc::clone(&delta_behavior),
            )
            .await;

        let key = make_contract_key(20);
        let peer_addr = addr(18_200);
        let peer_key = PeerKey::from(crate::transport::TransportPublicKey::from_bytes([7u8; 32]));
        let tx = Transaction::new::<UpdateMsg>();

        // 1. AlreadyHave skips streaming and seeds our summary for the peer.
        let out = apply_offer_decision(
            &op_manager,
            tx,
            key,
            peer_addr,
            &peer_key,
            Some(&our_summary),
            state_bytes.len(),
            false,
            OfferDecision::AlreadyHave,
        )
        .await;
        assert_eq!(out, StreamOfferOutcome::SkipAlreadyHave);
        assert_eq!(
            op_manager
                .interest_manager
                .get_peer_summary(&key, &peer_key)
                .as_deref()
                .map(|s| s.to_vec()),
            Some(our_summary.as_ref().to_vec())
        );

        // 2. AlreadyHave with sent_summary: None still returns SkipAlreadyHave.
        let out = apply_offer_decision(
            &op_manager,
            tx,
            key,
            peer_addr,
            &peer_key,
            None,
            state_bytes.len(),
            false,
            OfferDecision::AlreadyHave,
        )
        .await;
        assert_eq!(out, StreamOfferOutcome::SkipAlreadyHave);

        // 3. WantState with receiver summary + small delta -> SendInlineDelta.
        *delta_behavior.lock() = HandlerDeltaBehavior::Ok(vec![9u8; 128]);
        let out = apply_offer_decision(
            &op_manager,
            tx,
            key,
            peer_addr,
            &peer_key,
            Some(&our_summary),
            state_bytes.len(),
            false,
            OfferDecision::WantState {
                receiver_summary: Some(their_summary.clone()),
            },
        )
        .await;
        assert_eq!(out, StreamOfferOutcome::SendInlineDelta(vec![9u8; 128]));
        assert_eq!(
            op_manager
                .interest_manager
                .get_peer_summary(&key, &peer_key)
                .as_deref()
                .map(|s| s.to_vec()),
            Some(their_summary.clone()),
            "WantState receiver_summary must warm the peer summary cache"
        );

        // 4. WantState with receiver summary + empty delta -> SkipLogicallyConverged.
        *delta_behavior.lock() = HandlerDeltaBehavior::Ok(Vec::new());
        let out = apply_offer_decision(
            &op_manager,
            tx,
            key,
            peer_addr,
            &peer_key,
            Some(&our_summary),
            state_bytes.len(),
            false,
            OfferDecision::WantState {
                receiver_summary: Some(vec![0xCCu8; 32]),
            },
        )
        .await;
        assert_eq!(out, StreamOfferOutcome::SkipLogicallyConverged);

        // 5. WantState with deltas_suppressed = true -> ProceedStreaming, 0 delta queries,
        //    and still warms the peer summary cache.
        let queries_before = delta_queries.load(Ordering::Relaxed);
        let suppressed_summary = vec![0xDDu8; 32];
        *delta_behavior.lock() = HandlerDeltaBehavior::Ok(vec![9u8; 64]);
        let out = apply_offer_decision(
            &op_manager,
            tx,
            key,
            peer_addr,
            &peer_key,
            Some(&our_summary),
            state_bytes.len(),
            true,
            OfferDecision::WantState {
                receiver_summary: Some(suppressed_summary.clone()),
            },
        )
        .await;
        assert_eq!(out, StreamOfferOutcome::ProceedStreaming);
        assert_eq!(
            delta_queries.load(Ordering::Relaxed),
            queries_before,
            "deltas_suppressed must skip GetDeltaQuery"
        );
        assert_eq!(
            op_manager
                .interest_manager
                .get_peer_summary(&key, &peer_key)
                .as_deref()
                .map(|s| s.to_vec()),
            Some(suppressed_summary.clone())
        );

        // 6. WantState with exact streaming_threshold delta -> SendInlineDelta
        //    (should_use_streaming is strictly > threshold).
        let exact_delta = vec![7u8; op_manager.streaming_threshold];
        *delta_behavior.lock() = HandlerDeltaBehavior::Ok(exact_delta.clone());
        let out = apply_offer_decision(
            &op_manager,
            tx,
            key,
            peer_addr,
            &peer_key,
            Some(&our_summary),
            state_bytes.len(),
            false,
            OfferDecision::WantState {
                receiver_summary: Some(vec![0xE1u8; 32]),
            },
        )
        .await;
        assert_eq!(out, StreamOfferOutcome::SendInlineDelta(exact_delta));

        // 7. WantState with streaming_threshold + 1 delta -> ProceedStreaming.
        *delta_behavior.lock() =
            HandlerDeltaBehavior::Ok(vec![8u8; op_manager.streaming_threshold + 1]);
        let out = apply_offer_decision(
            &op_manager,
            tx,
            key,
            peer_addr,
            &peer_key,
            Some(&our_summary),
            state_bytes.len(),
            false,
            OfferDecision::WantState {
                receiver_summary: Some(vec![0xEEu8; 32]),
            },
        )
        .await;
        assert_eq!(out, StreamOfferOutcome::ProceedStreaming);

        // 8. WantState when compute_delta fails (Err) -> ProceedStreaming.
        *delta_behavior.lock() = HandlerDeltaBehavior::Err;
        let out = apply_offer_decision(
            &op_manager,
            tx,
            key,
            peer_addr,
            &peer_key,
            Some(&our_summary),
            state_bytes.len(),
            false,
            OfferDecision::WantState {
                receiver_summary: Some(vec![0xEFu8; 32]),
            },
        )
        .await;
        assert_eq!(out, StreamOfferOutcome::ProceedStreaming);

        // 9. WantState with oversized (> MAX_OFFER_SUMMARY_LEN) or empty summary
        //    -> ProceedStreaming without corrupting cached summary.
        let cached_before = op_manager
            .interest_manager
            .get_peer_summary(&key, &peer_key)
            .as_deref()
            .map(|s| s.to_vec());
        for invalid in [vec![], vec![0x99u8; MAX_OFFER_SUMMARY_LEN + 1]] {
            let out = apply_offer_decision(
                &op_manager,
                tx,
                key,
                peer_addr,
                &peer_key,
                Some(&our_summary),
                state_bytes.len(),
                false,
                OfferDecision::WantState {
                    receiver_summary: Some(invalid),
                },
            )
            .await;
            assert_eq!(out, StreamOfferOutcome::ProceedStreaming);
            assert_eq!(
                op_manager
                    .interest_manager
                    .get_peer_summary(&key, &peer_key)
                    .as_deref()
                    .map(|s| s.to_vec()),
                cached_before
            );
        }

        // 10. WantState with None summary or sent_summary: None -> ProceedStreaming.
        let out = apply_offer_decision(
            &op_manager,
            tx,
            key,
            peer_addr,
            &peer_key,
            None,
            state_bytes.len(),
            false,
            OfferDecision::WantState {
                receiver_summary: Some(vec![0xF1u8; 32]),
            },
        )
        .await;
        assert_eq!(out, StreamOfferOutcome::ProceedStreaming);
        let out = apply_offer_decision(
            &op_manager,
            tx,
            key,
            peer_addr,
            &peer_key,
            Some(&our_summary),
            state_bytes.len(),
            false,
            OfferDecision::WantState {
                receiver_summary: None,
            },
        )
        .await;
        assert_eq!(out, StreamOfferOutcome::ProceedStreaming);
    }

    #[tokio::test(start_paused = true)]
    async fn negotiate_large_stream_offer_end_to_end_round_trip_timeout_cancel_and_send_err() {
        let state = WrappedState::new(vec![0x77u8; 80_000]);
        let our_summary = StateSummary::from(vec![0x22u8; 32]);
        let snap_behavior = Arc::new(Mutex::new(HandlerSnapshotBehavior::Ok(
            state.as_ref().to_vec(),
            our_summary.as_ref().to_vec(),
        )));
        let delta_behavior = Arc::new(Mutex::new(HandlerDeltaBehavior::Ok(vec![5u8; 64])));
        let (op_manager, _notifications, _snap_q, _sum_q, _delta_q, _guard) =
            build_offer_test_op_manager("offer-negotiate-e2e", snap_behavior, delta_behavior).await;

        let key = make_contract_key(30);
        let peer_addr = addr(18_300);
        let peer_key = PeerKey::from(crate::transport::TransportPublicKey::from_bytes([9u8; 32]));

        // 1. End-to-end wire round-trip: OfferState -> bincode -> OfferResponse(AlreadyHave)
        //    -> resolve_ref -> SkipAlreadyHave.
        let expected_hash = state_blake3_hash(state.as_ref());
        let om_cb = Arc::clone(&op_manager);
        let bridge_ok = MockBridge {
            sent: Arc::new(Mutex::new(Vec::new())),
            fail_send: false,
            on_send: Some(Arc::new(move |to, msg| {
                let wire = bincode::serialize(msg).expect("encode OfferState");
                let decoded: NetMessage = bincode::deserialize(&wire).expect("decode OfferState");
                if let NetMessage::V1(crate::message::NetMessageV1::Update(
                    UpdateMsg::OfferState {
                        id,
                        key,
                        state_hash,
                        ..
                    },
                )) = decoded
                {
                    assert_eq!(state_hash, expected_hash);
                    let reply_wire =
                        bincode::serialize(&NetMessage::from(UpdateMsg::OfferResponse {
                            id,
                            key,
                            decision: OfferDecision::AlreadyHave,
                        }))
                        .expect("encode OfferResponse");
                    let reply_decoded: NetMessage =
                        bincode::deserialize(&reply_wire).expect("decode OfferResponse");
                    if let NetMessage::V1(crate::message::NetMessageV1::Update(
                        UpdateMsg::OfferResponse { id, key, decision },
                    )) = reply_decoded
                    {
                        assert!(om_cb.stream_offers.resolve_ref(id, to, key, &decision));
                    }
                }
            })),
        };
        let out = negotiate_large_stream_offer(
            &bridge_ok,
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            peer_addr,
            &peer_key,
            &state,
            None,
            Some(&our_summary),
            state.size(),
            false,
        )
        .await;
        assert_eq!(out, StreamOfferOutcome::SkipAlreadyHave);
        assert_eq!(op_manager.stream_offers.pending_len(), 0);

        // 2. Timeout (2s) falls back to ProceedStreaming and cleans up RAII slot.
        let bridge_silent = MockBridge {
            sent: Arc::new(Mutex::new(Vec::new())),
            fail_send: false,
            on_send: None,
        };
        let out = negotiate_large_stream_offer(
            &bridge_silent,
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            peer_addr,
            &peer_key,
            &state,
            None,
            Some(&our_summary),
            state.size(),
            false,
        )
        .await;
        assert_eq!(out, StreamOfferOutcome::ProceedStreaming);
        assert_eq!(op_manager.stream_offers.pending_len(), 0);
        assert_eq!(bridge_silent.sent.lock().len(), 1);

        // 3. Peer disconnect (cancel_peer) wakes sender immediately without waiting 2s.
        //    Capture the paused Tokio clock inside `on_send` (after
        //    `offload_blocking` hashing completes and right before `timeout`) so
        //    background OpManager timers cannot auto-advance the virtual clock
        //    during the blocking hash thread.
        let om_cancel = Arc::clone(&op_manager);
        let sent_at: Arc<Mutex<Option<Instant>>> = Arc::new(Mutex::new(None));
        let sent_at_cb = Arc::clone(&sent_at);
        let bridge_cancel = MockBridge {
            sent: Arc::new(Mutex::new(Vec::new())),
            fail_send: false,
            on_send: Some(Arc::new(move |to, _msg| {
                *sent_at_cb.lock() = Some(Instant::now());
                assert_eq!(om_cancel.stream_offers.cancel_peer(to), 1);
            })),
        };
        let out = negotiate_large_stream_offer(
            &bridge_cancel,
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            peer_addr,
            &peer_key,
            &state,
            None,
            Some(&our_summary),
            state.size(),
            false,
        )
        .await;
        assert_eq!(out, StreamOfferOutcome::ProceedStreaming);
        let t_sent = sent_at
            .lock()
            .expect("on_send must have fired before negotiate_large_stream_offer returned");
        assert_eq!(
            t_sent.elapsed(),
            Duration::ZERO,
            "cancel_peer must wake awaiting offer immediately without advancing the 2s timer"
        );
        assert_eq!(op_manager.stream_offers.pending_len(), 0);

        // 4. Bridge send failure falls back to ProceedStreaming and releases RAII slot.
        let bridge_err = MockBridge {
            sent: Arc::new(Mutex::new(Vec::new())),
            fail_send: true,
            on_send: None,
        };
        let out = negotiate_large_stream_offer(
            &bridge_err,
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            peer_addr,
            &peer_key,
            &state,
            None,
            Some(&our_summary),
            state.size(),
            false,
        )
        .await;
        assert_eq!(out, StreamOfferOutcome::ProceedStreaming);
        assert_eq!(op_manager.stream_offers.pending_len(), 0);

        // 5. Registry per-peer cap reached -> ProceedStreaming without sending OfferState.
        let mut guards = Vec::new();
        for _ in 0..MAX_PENDING_OFFERS_PER_PEER {
            guards.push(
                op_manager
                    .stream_offers
                    .register(Transaction::new::<UpdateMsg>(), peer_addr, key)
                    .unwrap()
                    .0,
            );
        }
        let bridge_full = MockBridge {
            sent: Arc::new(Mutex::new(Vec::new())),
            fail_send: false,
            on_send: None,
        };
        let out = negotiate_large_stream_offer(
            &bridge_full,
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            peer_addr,
            &peer_key,
            &state,
            None,
            Some(&our_summary),
            state.size(),
            false,
        )
        .await;
        assert_eq!(out, StreamOfferOutcome::ProceedStreaming);
        assert!(
            bridge_full.sent.lock().is_empty(),
            "registry full must skip sending OfferState"
        );
        drop(guards);
    }

    #[test]
    fn should_offer_state_respects_8kib_floor_and_custom_streaming_threshold() {
        assert_eq!(OFFER_STATE_MIN_SIZE, 8 * 1024);
        // Default 64 KiB streaming threshold: offers start at 8 KiB.
        assert!(!should_offer_state(65_536, 0));
        assert!(!should_offer_state(65_536, 4_096));
        assert!(!should_offer_state(65_536, OFFER_STATE_MIN_SIZE - 1));
        assert!(should_offer_state(65_536, OFFER_STATE_MIN_SIZE));
        assert!(should_offer_state(65_536, 16_384));
        assert!(should_offer_state(65_536, 80_000));
        // Custom low streaming threshold (e.g. tests at 1 KiB): still offers above it.
        assert!(!should_offer_state(1_024, 1_024));
        assert!(should_offer_state(1_024, 1_025));
    }

    #[tokio::test]
    async fn state_blake3_cache_invalidation_generation_guard_and_outbound_reuse() {
        let state = WrappedState::new(vec![0xABu8; 16_384]);
        let our_summary = StateSummary::from(vec![0x33u8; 32]);
        let snap_behavior = Arc::new(Mutex::new(HandlerSnapshotBehavior::Ok(
            state.as_ref().to_vec(),
            our_summary.as_ref().to_vec(),
        )));
        let delta_behavior = Arc::new(Mutex::new(HandlerDeltaBehavior::Ok(vec![0x99u8; 16_384])));
        let (op_manager, _notifications, _snap_q, _sum_q, _delta_q, _guard) =
            build_offer_test_op_manager("offer-blake3-cache", snap_behavior, delta_behavior).await;

        let key = make_contract_key(42);
        let unhosted = make_contract_key(43);
        let _ = op_manager.ring.host_contract(
            key,
            state.size() as u64,
            crate::ring::AccessType::Put,
            crate::ring::HostingCause::Other,
        );

        let hash_v1 = state_blake3_hash(state.as_ref());
        let hash_v2 = state_blake3_hash(b"updated-state-v2");
        let sentinel_hash = state_blake3_hash(b"sentinel-cached-digest");

        // 1. Unhosted contract refuses cache insertion.
        let unhosted_tok = op_manager.ring.state_hash_token(&unhosted);
        op_manager
            .ring
            .cache_state_blake3(&unhosted, unhosted_tok, hash_v1);
        assert_eq!(op_manager.ring.cached_state_blake3(&unhosted), None);

        // 2. Hosted contract caches at current token and reads back in O(1).
        let tok0 = op_manager.ring.state_hash_token(&key);
        op_manager.ring.cache_state_blake3(&key, tok0, hash_v1);
        assert_eq!(op_manager.ring.cached_state_blake3(&key), Some(hash_v1));
        assert_eq!(
            op_manager.ring.cached_state_blake3_for_token(&key, tok0),
            Some(hash_v1)
        );

        // 2b. Zero-gen eviction TOCTOU: `record_state_removed` advances the
        //     zero-gen epoch so a stale `tok0` captured before eviction cannot
        //     re-populate the cache afterward.
        op_manager.ring.record_state_removed(&key);
        assert_eq!(op_manager.ring.cached_state_blake3(&key), None);
        op_manager.ring.cache_state_blake3(&key, tok0, hash_v1);
        assert_eq!(
            op_manager.ring.cached_state_blake3(&key),
            None,
            "stale zero-gen token captured before record_state_removed must be rejected"
        );

        // 3. `commit_state_write` bumps generation and invalidates cached hash.
        op_manager.ring.commit_state_write(&key, state.size());
        let tok1 = op_manager.ring.state_hash_token(&key);
        assert_eq!(op_manager.ring.state_generation(&key), 1);
        assert_ne!(tok1, tok0);
        assert_eq!(op_manager.ring.cached_state_blake3(&key), None);

        // 4. Stale write race: inserting with `tok0` after `commit_state_write`
        //    is ignored and cannot poison `tok1`.
        op_manager.ring.cache_state_blake3(&key, tok0, hash_v1);
        assert_eq!(op_manager.ring.cached_state_blake3(&key), None);
        op_manager.ring.cache_state_blake3(&key, tok1, hash_v2);
        assert_eq!(op_manager.ring.cached_state_blake3(&key), Some(hash_v2));

        // 4b. ABA lifecycle regression (`gen 1 -> evict/forget -> gen 0 -> re-PUT
        //     gen 1`): stale `tok1` from lifecycle 1 must NOT match or overwrite
        //     lifecycle 2 even though both have `state_generation == 1`.
        op_manager.ring.record_state_removed(&key);
        op_manager.ring.forget_state_generation(&key);
        assert_eq!(op_manager.ring.state_generation(&key), 0);
        op_manager.ring.commit_state_write(&key, state.size());
        assert_eq!(op_manager.ring.state_generation(&key), 1);
        let tok2 = op_manager.ring.state_hash_token(&key);
        assert_ne!(
            tok2, tok1,
            "re-PUT after forget must produce a distinct StateHashToken"
        );
        op_manager.ring.cache_state_blake3(&key, tok1, hash_v1);
        assert_eq!(
            op_manager.ring.cached_state_blake3(&key),
            None,
            "stale token from prior lifecycle must not poison re-PUT at gen 1"
        );

        // 5. `record_state_removed` invalidates cached hash and advances epoch.
        op_manager.ring.cache_state_blake3(&key, tok2, hash_v2);
        assert_eq!(op_manager.ring.cached_state_blake3(&key), Some(hash_v2));
        op_manager.ring.record_state_removed(&key);
        assert_eq!(op_manager.ring.cached_state_blake3(&key), None);
        let tok3 = op_manager.ring.state_hash_token(&key);
        assert_ne!(tok3, tok2);

        // 6. Outbound `negotiate_large_stream_offer` populates cache when
        //    `snapshot_token == Some(tok)`, reuses cached digest on subsequent
        //    fan-out legs, and neither reads nor populates cache when `None`.
        let peer_addr = addr(18_400);
        let peer_key = PeerKey::from(crate::transport::TransportPublicKey::from_bytes([11u8; 32]));
        let om_cb = Arc::clone(&op_manager);
        let sent_offers = Arc::new(Mutex::new(Vec::<[u8; 32]>::new()));
        let sent_offers_cb = Arc::clone(&sent_offers);
        let bridge_ok = MockBridge {
            sent: Arc::new(Mutex::new(Vec::new())),
            fail_send: false,
            on_send: Some(Arc::new(move |to, msg| {
                if let NetMessage::V1(crate::message::NetMessageV1::Update(
                    UpdateMsg::OfferState {
                        id,
                        key,
                        state_hash,
                        ..
                    },
                )) = msg
                {
                    sent_offers_cb.lock().push(*state_hash);
                    assert!(om_cb.stream_offers.resolve_ref(
                        *id,
                        to,
                        *key,
                        &OfferDecision::AlreadyHave,
                    ));
                }
            })),
        };
        let out = negotiate_large_stream_offer(
            &bridge_ok,
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            peer_addr,
            &peer_key,
            &state,
            None,
            Some(&our_summary),
            state.size(),
            false,
        )
        .await;
        assert_eq!(out, StreamOfferOutcome::SkipAlreadyHave);
        assert_eq!(
            op_manager.ring.cached_state_blake3(&key),
            None,
            "snapshot_token == None must not populate committed-state cache"
        );
        assert_eq!(*sent_offers.lock(), vec![hash_v1]);

        let out = negotiate_large_stream_offer(
            &bridge_ok,
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            peer_addr,
            &peer_key,
            &state,
            Some(tok3),
            Some(&our_summary),
            state.size(),
            false,
        )
        .await;
        assert_eq!(out, StreamOfferOutcome::SkipAlreadyHave);
        assert_eq!(
            op_manager.ring.cached_state_blake3_for_token(&key, tok3),
            Some(hash_v1),
            "snapshot_token == Some(tok3) must populate committed-state cache for reuse"
        );

        // Seed a distinct sentinel digest under `tok3` to prove:
        // (a) `Some(tok3)` reuses the cached digest without recomputing, and
        // (b) `None` ignores the populated cache and computes `hash_v1` directly.
        op_manager
            .ring
            .cache_state_blake3(&key, tok3, sentinel_hash);
        sent_offers.lock().clear();
        let out = negotiate_large_stream_offer(
            &bridge_ok,
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            peer_addr,
            &peer_key,
            &state,
            Some(tok3),
            Some(&our_summary),
            state.size(),
            false,
        )
        .await;
        assert_eq!(out, StreamOfferOutcome::SkipAlreadyHave);
        assert_eq!(
            *sent_offers.lock(),
            vec![sentinel_hash],
            "Some(tok3) must reuse the cached digest on subsequent fan-out legs"
        );

        sent_offers.lock().clear();
        let out = negotiate_large_stream_offer(
            &bridge_ok,
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            peer_addr,
            &peer_key,
            &state,
            None,
            Some(&our_summary),
            state.size(),
            false,
        )
        .await;
        assert_eq!(out, StreamOfferOutcome::SkipAlreadyHave);
        assert_eq!(
            *sent_offers.lock(),
            vec![hash_v1],
            "snapshot_token == None must not read the populated committed-state cache"
        );

        // 7. `apply_offer_decision` refuses a delta >= sent_state_size on a
        //    16 KiB full state even though the delta is <= streaming_threshold.
        let out = apply_offer_decision(
            &op_manager,
            Transaction::new::<UpdateMsg>(),
            key,
            peer_addr,
            &peer_key,
            Some(&our_summary),
            state.size(),
            false,
            OfferDecision::WantState {
                receiver_summary: Some(vec![0x44u8; 32]),
            },
        )
        .await;
        assert_eq!(
            out,
            StreamOfferOutcome::ProceedStreaming,
            "delta >= sent_state_size must not replace a smaller full state"
        );

        op_manager.ring.invalidate_state_blake3(&key);
        assert_eq!(op_manager.ring.cached_state_blake3(&key), None);
    }

    /// Source-scrape pin: `P2pConnManager::remove_connection` must cancel
    /// pending outbound hash-before-stream offers for the departed peer so
    /// senders do not sit on a 2-second timeout after disconnect.
    #[test]
    fn remove_connection_cancels_pending_stream_offers_pin() {
        const SOURCE: &str = include_str!("../../node/network_bridge/p2p_protoc.rs");
        let start = SOURCE
            .find("fn remove_connection(&mut self, addr: SocketAddr)")
            .expect("P2pConnManager::remove_connection not found");
        let end = start
            + SOURCE[start..]
                .find("\n    }\n")
                .expect("end of remove_connection not found");
        let body = &SOURCE[start..end];
        let has_code_call = body.lines().any(|line| {
            line.split("//")
                .next()
                .is_some_and(|code| code.contains("stream_offers.cancel_peer(addr)"))
        });
        assert!(
            has_code_call,
            "remove_connection must call stream_offers.cancel_peer(addr) on disconnect: {body}"
        );
    }
}
