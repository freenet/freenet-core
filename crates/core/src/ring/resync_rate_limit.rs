//! Rate limiting for the ResyncRequest/ResyncResponse full-state protocol
//! (#4861).
//!
//! ## Why
//!
//! When a delta broadcast fails to apply, the UPDATE relay emits a
//! `ResyncRequest`, and the receiver replies with a full-state `ResyncResponse`
//! that is re-merged. For a "poison" contract whose deltas fail from many
//! senders this becomes a self-sustaining full-state storm (~16 resyncs/min per
//! contract in the incident): each failure pulls a fresh full state that fails
//! again. The per-contract merge backoff (`crate::ring::merge_backoff`) stops
//! re-running the merge, but two amplification edges remain and this module
//! caps both:
//!
//! - **Emit side** (per-contract): a hard ceiling on how often *this* node emits
//!   a `ResyncRequest` for a given contract, independent of the merge outcome.
//! - **Responder side** (per `(peer, contract)`): a hard ceiling on how often
//!   this node answers a *given peer's* `ResyncRequest` for a contract. This is
//!   the mixed-version-rollout guard: a not-yet-upgraded peer that still emits
//!   unlimited `ResyncRequest`s cannot make an upgraded peer full-state-reply in
//!   a loop.
//!
//! ## Mechanism: token bucket
//!
//! Each key owns a token bucket with capacity `burst` refilling one token per
//! `refill_interval`. A check consumes one token if available (allow) or is
//! denied. This gives a small burst for a genuinely-diverged contract to resync
//! promptly, then a flat steady-state ceiling of `1 / refill_interval`.
//!
//! ## Bounded growth
//!
//! Same discipline as [`crate::ring::update_rate_limit::UpdateRateLimiter`]: a
//! [`DashMap`] with a strict [`AtomicUsize`] size cap so an attacker churning
//! keys cannot grow the map, plus a periodic TTL sweep hooked into the Ring
//! reaper.
//!
//! There is deliberately NO per-connection cleanup on peer disconnect for the
//! per-`(peer, contract)` responder map (#4864 review — declined): a
//! disconnected peer's entries simply age out via the [`CLEANUP_AGE`] TTL sweep,
//! and the total is bounded by the strict [`MAX_TRACKED_KEYS`] cap plus the
//! global per-contract cap. Under extreme `(peer, contract)` churn a NEW key at
//! capacity is denied (`check_and_record` returns `false`), which for the
//! responder means "don't send this response" — a safe, conservative outcome,
//! not a correctness bug. This matches the `UpdateRateLimiter` precedent, which
//! also relies on the TTL sweep rather than disconnect hooks.

use std::hash::Hash;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use dashmap::DashMap;
use freenet_stdlib::prelude::ContractInstanceId;
use tokio::time::Instant;

use crate::util::time_source::TimeSource;

/// Per-contract minimum interval between emitted `ResyncRequest`s. A diverged
/// contract only needs an occasional full-state pull; a storm hits this ceiling.
pub(crate) const EMIT_REFILL_INTERVAL: Duration = Duration::from_secs(60);
/// Burst of emitted `ResyncRequest`s allowed before the steady-state ceiling.
pub(crate) const EMIT_BURST: f64 = 2.0;

/// Per-`(peer, contract)` minimum interval between sent `ResyncResponse`s.
pub(crate) const RESPOND_REFILL_INTERVAL: Duration = Duration::from_secs(30);
/// Burst of full-state responses to a single peer for a contract.
pub(crate) const RESPOND_BURST: f64 = 1.0;

/// GLOBAL per-contract minimum interval between sent `ResyncResponse`s,
/// aggregated across ALL requesters (#4861). Per-`(peer, contract)` limiting
/// alone is insufficient: production saw ~45 distinct requester IPs for one
/// forked contract driving ~9,733 full-state responses in a day. This caps a
/// single contract's total resync-response cost at ≈12/min regardless of how
/// many distinct peers ask.
pub(crate) const RESPOND_GLOBAL_REFILL_INTERVAL: Duration = Duration::from_secs(5);
/// Burst of full-state responses for a contract across all requesters.
pub(crate) const RESPOND_GLOBAL_BURST: f64 = 2.0;

/// Hard cap on tracked keys (per limiter). At ~64 bytes/entry, 16 384 ≈ 1 MB.
pub(crate) const MAX_TRACKED_KEYS: usize = 16_384;

/// Idle-key cleanup age. A fully-refilled key idle this long is dropped (a fresh
/// key gets a full bucket, so dropping a recovered one loses nothing).
const CLEANUP_AGE: Duration = Duration::from_secs(5 * 60);

struct Bucket {
    tokens: f64,
    last_refill: Instant,
}

impl Bucket {
    /// Refill by elapsed-time / interval, capped at `capacity`.
    fn refill(&mut self, now: Instant, capacity: f64, interval: Duration) {
        let elapsed = now.saturating_duration_since(self.last_refill);
        let gained = elapsed.as_secs_f64() / interval.as_secs_f64();
        self.tokens = (self.tokens + gained).min(capacity);
        self.last_refill = now;
    }
}

/// Outcome of a [`TokenBucketLimiter::check_and_record_detailed`] check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BucketOutcome {
    /// A token was consumed; the event is allowed.
    Allowed,
    /// The key's bucket is empty: it is over its rate.
    RateLimited,
    /// The key is not tracked and the map has no room for it, so nothing
    /// is known about its rate. Distinct from `RateLimited` because it
    /// says nothing about THIS key — it is a statement about the map.
    Untracked,
}

/// A token-bucket rate limiter keyed by `K`. One token per key is consumed per
/// allowed event; the bucket holds up to `capacity` and refills one token per
/// `refill_interval`.
pub(crate) struct TokenBucketLimiter<K: Eq + Hash + Clone> {
    buckets: DashMap<K, Bucket>,
    size: AtomicUsize,
    max_tracked: usize,
    capacity: f64,
    refill_interval: Duration,
    time_source: Arc<dyn TimeSource + Send + Sync>,
    allowed_total: AtomicU64,
    suppressed_total: AtomicU64,
}

impl<K: Eq + Hash + Clone> TokenBucketLimiter<K> {
    pub fn new(
        time_source: Arc<dyn TimeSource + Send + Sync>,
        capacity: f64,
        refill_interval: Duration,
        max_tracked: usize,
    ) -> Self {
        let shards = if max_tracked <= 1 {
            crate::util::PER_CONN_DASHMAP_SHARDS
        } else {
            crate::util::COMPACT_DASHMAP_SHARDS
        };
        Self {
            buckets: crate::util::compact_dashmap_with_shards(shards),
            size: AtomicUsize::new(0),
            max_tracked,
            capacity,
            refill_interval,
            time_source,
            allowed_total: AtomicU64::new(0),
            suppressed_total: AtomicU64::new(0),
        }
    }

    /// Check-and-consume one token for `key`. Returns `true` when the event is
    /// allowed (a token was consumed), `false` when rate-limited or the tracking
    /// map is at capacity for a new key.
    pub fn check_and_record(&self, key: K) -> bool {
        matches!(self.check_and_record_detailed(key), BucketOutcome::Allowed)
    }

    /// [`Self::check_and_record`] without collapsing "this key is over its
    /// rate" and "the tracking map has no room for this key" into one
    /// `false`.
    ///
    /// The distinction matters to any caller whose keys are NOT
    /// attacker-chosen: for those, a full map is a sizing accident rather
    /// than evidence about the key, and refusing on it starves a
    /// newcomer for someone else's behaviour. `check_and_record` keeps
    /// the collapsed form so existing callers are unchanged.
    pub fn check_and_record_detailed(&self, key: K) -> BucketOutcome {
        let now = self.time_source.now();
        use dashmap::mapref::entry::Entry;
        match self.buckets.entry(key) {
            Entry::Occupied(mut occ) => {
                let bucket = occ.get_mut();
                bucket.refill(now, self.capacity, self.refill_interval);
                if bucket.tokens >= 1.0 {
                    bucket.tokens -= 1.0;
                    self.allowed_total.fetch_add(1, Ordering::Relaxed);
                    BucketOutcome::Allowed
                } else {
                    self.suppressed_total.fetch_add(1, Ordering::Relaxed);
                    BucketOutcome::RateLimited
                }
            }
            Entry::Vacant(vac) => {
                // Reserve a slot before inserting (strict cap, see UpdateRateLimiter).
                let prev = self.size.fetch_add(1, Ordering::Relaxed);
                if prev >= self.max_tracked {
                    self.size.fetch_sub(1, Ordering::Relaxed);
                    self.suppressed_total.fetch_add(1, Ordering::Relaxed);
                    return BucketOutcome::Untracked;
                }
                // A brand-new key starts with a full bucket and spends one token.
                vac.insert(Bucket {
                    tokens: self.capacity - 1.0,
                    last_refill: now,
                });
                self.allowed_total.fetch_add(1, Ordering::Relaxed);
                BucketOutcome::Allowed
            }
        }
    }

    /// Drop fully-refilled keys idle longer than [`CLEANUP_AGE`]. Call from the
    /// Ring reaper. A dropped key is indistinguishable from a fresh one (both get
    /// a full bucket), so this never changes behavior — only bounds memory.
    /// Retained entries are left unmutated (their `last_refill` stays the real
    /// last-use time, so the next check refills correctly).
    pub fn cleanup(&self) {
        let now = self.time_source.now();
        let capacity = self.capacity;
        let interval = self.refill_interval;
        let mut removed = 0usize;
        self.buckets.retain(|_, bucket| {
            let elapsed = now.saturating_duration_since(bucket.last_refill);
            let gained = elapsed.as_secs_f64() / interval.as_secs_f64();
            let tokens_now = (bucket.tokens + gained).min(capacity);
            let recovered = tokens_now >= capacity;
            let idle = elapsed > CLEANUP_AGE;
            if recovered && idle {
                removed += 1;
                false
            } else {
                true
            }
        });
        if removed > 0 {
            self.size.fetch_sub(removed, Ordering::Relaxed);
        }
    }

    /// Total events allowed since creation (dashboard / tests).
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn allowed_total(&self) -> u64 {
        self.allowed_total.load(Ordering::Relaxed)
    }

    /// Total events suppressed (rate-limited or capacity) since creation.
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn suppressed_total(&self) -> u64 {
        self.suppressed_total.load(Ordering::Relaxed)
    }

    /// Number of tracked keys (tests / dashboard).
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn len(&self) -> usize {
        self.buckets.len()
    }
}

/// A per-contract `ResyncRequest` emit limiter.
pub(crate) type ResyncEmitLimiter = TokenBucketLimiter<ContractInstanceId>;
/// A per-`(peer, contract)` `ResyncResponse` responder limiter.
pub(crate) type ResyncResponseLimiter = TokenBucketLimiter<(SocketAddr, ContractInstanceId)>;
/// A GLOBAL per-contract `ResyncResponse` limiter (aggregated over all peers).
pub(crate) type ResyncResponseGlobalLimiter = TokenBucketLimiter<ContractInstanceId>;

/// Build the emit-side limiter with the tuned defaults.
pub(crate) fn new_emit_limiter(
    time_source: Arc<dyn TimeSource + Send + Sync>,
) -> ResyncEmitLimiter {
    TokenBucketLimiter::new(
        time_source,
        EMIT_BURST,
        EMIT_REFILL_INTERVAL,
        MAX_TRACKED_KEYS,
    )
}

/// Build the per-`(peer, contract)` responder-side limiter with tuned defaults.
pub(crate) fn new_response_limiter(
    time_source: Arc<dyn TimeSource + Send + Sync>,
) -> ResyncResponseLimiter {
    TokenBucketLimiter::new(
        time_source,
        RESPOND_BURST,
        RESPOND_REFILL_INTERVAL,
        MAX_TRACKED_KEYS,
    )
}

/// Build the GLOBAL per-contract responder-side limiter with tuned defaults.
pub(crate) fn new_response_global_limiter(
    time_source: Arc<dyn TimeSource + Send + Sync>,
) -> ResyncResponseGlobalLimiter {
    TokenBucketLimiter::new(
        time_source,
        RESPOND_GLOBAL_BURST,
        RESPOND_GLOBAL_REFILL_INTERVAL,
        MAX_TRACKED_KEYS,
    )
}

/// TTL for an outstanding `ResyncRequest` correlation entry (#4864 round-8). One
/// [`EMIT_REFILL_INTERVAL`] (60s). This is the allowance for everything except
/// moving the response's bytes: the request's trip, the responder's state read
/// and summary call, and queueing. [`OutstandingResyncRequests::is_outstanding`]
/// uses it as is; a received response is held to [`resync_response_deadline`],
/// which adds the transfer time for the response's size (#6582).
pub(crate) const OUTSTANDING_RESYNC_TTL: Duration = Duration::from_secs(60);

/// Latest a `ResyncResponse` of `response_bytes` (state plus summary) may
/// arrive after we emitted its `ResyncRequest` and still be accepted:
/// [`OUTSTANDING_RESYNC_TTL`] plus the response's transfer time at
/// `MIN_INBOUND_STREAM_RATE_BYTES_PER_SEC` (32 KiB/s), the slowest rate the
/// transport keeps an inbound stream alive for.
///
/// A flat 60 s was shorter than the transport allows a stream: it keeps one
/// alive down to 32 KiB/s, and at least 5 minutes. The response is
/// one message, checked only once fully reassembled, and the responder's
/// uplink is shared by everything it sends (the default 1 MB/s node-wide cap
/// on regular peers). A 5.8 MB web container at the full cap takes about 6 s
/// and passed; a 42 MB state (seen in production telemetry) needs 42 s at the
/// full cap with nothing else to send, so any contention pushed it past 60 s.
/// The receiver then dropped it as unsolicited after the responder had spent
/// the upload, and the next attempt could fail the same way.
///
/// Sizing from the received length does not widen what an unsolicited sender
/// can do: a response is still accepted only against an entry WE recorded, and
/// consuming the entry on first match keeps replays dead. The number of
/// full-state merges stays bounded by our own rate-limited requests.
pub(crate) fn resync_response_deadline(response_bytes: u64) -> Duration {
    use crate::transport::peer_connection::streaming::MIN_INBOUND_STREAM_RATE_BYTES_PER_SEC;
    OUTSTANDING_RESYNC_TTL
        + Duration::from_secs(response_bytes / MIN_INBOUND_STREAM_RATE_BYTES_PER_SEC)
}

/// How long an outstanding entry is kept before
/// [`OutstandingResyncRequests::cleanup`] reaps it: the deadline for the
/// largest message the transport accepts, so the sweep never removes an entry
/// whose response could still be accepted. About 85 minutes. Entries exist only
/// for requests this node emitted, which the emit limiter holds to about one a
/// minute per contract, and a re-emit to the same peer refreshes its entry
/// rather than adding one. The busiest node in about 100 minutes of fleet
/// telemetry (2026-12-03) sent 120 resync messages, requests and responses
/// together, against the [`MAX_TRACKED_KEYS`] cap of 16,384. Should the map
/// fill anyway, [`OutstandingResyncRequests::record`] displaces an entry older
/// than [`OUTSTANDING_RESYNC_TTL`] before it refuses a new one, so keeping
/// entries this long never costs a new request its correlation.
fn outstanding_reap_age() -> Duration {
    resync_response_deadline(crate::transport::peer_connection::streaming::MAX_STREAM_TOTAL_BYTES)
}

/// Correlation map for outstanding `ResyncRequest`s (#4864 round-8, Codex P1).
///
/// A received `ResyncResponse` triggers a full-state WASM merge on the resync
/// apply path that is deliberately NOT gated by the merge-failure backoff (a
/// full-state apply is fork-flippable, so gating it there could suppress a
/// genuine heal). Without correlation, that makes the apply path an unmetered
/// DoS surface: a peer can stream or replay unsolicited `ResyncResponse`s, each
/// burning up to a full WASM budget, bypassing every emitter-side gate (the emit
/// limiter only bounds OUR requests).
///
/// This records `(contract, target_addr)` when WE emit a `ResyncRequest`; the
/// receive arm require-and-consumes a matching `(contract, source_addr)` entry
/// BEFORE the apply, dropping the response (no WASM) on no match.
/// Consume-on-first-match makes replay dead — a second copy of a solicited
/// response finds no entry.
///
/// Mixed-version safe: an old peer only ever sends a `ResyncResponse` in reply to
/// OUR `ResyncRequest`, so a legitimate response always has a matching entry
/// unless it arrived past [`resync_response_deadline`] — that corner heals via
/// anti-entropy. Bounded exactly like the limiters (strict [`MAX_TRACKED_KEYS`]
/// cap + reaper TTL sweep) so a request storm can't grow the map without bound.
pub(crate) struct OutstandingResyncRequests {
    /// `(contract, peer)` → the time we emitted the request.
    entries: DashMap<(ContractInstanceId, SocketAddr), Instant>,
    size: AtomicUsize,
    max_tracked: usize,
    ttl: Duration,
    time_source: Arc<dyn TimeSource + Send + Sync>,
}

impl OutstandingResyncRequests {
    pub fn new(time_source: Arc<dyn TimeSource + Send + Sync>) -> Self {
        Self {
            entries: crate::util::compact_dashmap(),
            size: AtomicUsize::new(0),
            max_tracked: MAX_TRACKED_KEYS,
            ttl: OUTSTANDING_RESYNC_TTL,
            time_source,
        }
    }

    /// Record that we emitted a `ResyncRequest` for `contract` to `target`.
    ///
    /// Re-emitting to the same `(contract, target)` refreshes the timestamp. At
    /// the strict cap, a brand-new key first displaces the oldest entry older
    /// than [`OUTSTANDING_RESYNC_TTL`] (#6582): entries are kept up to
    /// [`outstanding_reap_age`] only so a large response can still use them,
    /// and an entry that old is an unanswered request far more often than a
    /// response still in flight, so it must not cost a new request its
    /// correlation. If every entry is younger than that, the brand-new key is
    /// DROPPED (fail-closed): the eventual response is then treated as
    /// unsolicited, so we forgo one heal that anti-entropy recovers — never a
    /// correctness loss, and the cap keeps an attacker from growing the map by
    /// inducing our emissions. A displaced entry's late response falls back to
    /// anti-entropy the same way.
    ///
    /// Returns `true` iff the request is now CORRELATED (an entry exists). A
    /// `false` return means the strict cap rejected a brand-new key, so no
    /// entry was stored — callers that later read [`Self::is_outstanding`] as a
    /// "did it land?" signal MUST NOT treat that absence as "landed" (#4863).
    #[must_use]
    pub fn record(&self, contract: ContractInstanceId, target: SocketAddr) -> bool {
        let now = self.time_source.now();
        let key = (contract, target);
        if let Some(mut emitted) = self.entries.get_mut(&key) {
            *emitted = now;
            return true;
        }
        if self.size.load(Ordering::Relaxed) >= self.max_tracked {
            self.displace_oldest_past_ttl(now);
        }
        use dashmap::mapref::entry::Entry;
        match self.entries.entry(key) {
            Entry::Occupied(mut occ) => {
                *occ.get_mut() = now;
                true
            }
            Entry::Vacant(vac) => {
                let prev = self.size.fetch_add(1, Ordering::Relaxed);
                if prev >= self.max_tracked {
                    self.size.fetch_sub(1, Ordering::Relaxed);
                    return false;
                }
                vac.insert(now);
                true
            }
        }
    }

    /// Remove the oldest entry emitted more than [`OUTSTANDING_RESYNC_TTL`]
    /// ago, if there is one. Scans the whole map, so it is called only when
    /// the map is full, at most once per [`Self::record`], and `record` runs
    /// only for this node's own rate-limited emissions.
    fn displace_oldest_past_ttl(&self, now: Instant) {
        let ttl = self.ttl;
        let oldest = self
            .entries
            .iter()
            .filter(|e| now.saturating_duration_since(*e.value()) > ttl)
            .min_by_key(|e| *e.value())
            .map(|e| *e.key());
        // The iterator's shard locks are released before this remove.
        if let Some(key) = oldest {
            if self
                .entries
                .remove_if(&key, |_, emitted| {
                    now.saturating_duration_since(*emitted) > ttl
                })
                .is_some()
            {
                self.size.fetch_sub(1, Ordering::Relaxed);
            }
        }
    }

    /// Require-and-consume a matching outstanding entry for a received
    /// `ResyncResponse` of `response_bytes` (state plus summary) from `source`.
    /// Returns `true` iff a matching entry existed and was emitted no more than
    /// [`resync_response_deadline`]`(response_bytes)` ago — the caller may then
    /// apply the state. The entry is REMOVED on any match (expired or not), so a
    /// replay/duplicate of the same response finds nothing and is rejected.
    pub fn consume(
        &self,
        contract: ContractInstanceId,
        source: SocketAddr,
        response_bytes: u64,
    ) -> bool {
        let now = self.time_source.now();
        match self.entries.remove(&(contract, source)) {
            Some((_, emitted)) => {
                self.size.fetch_sub(1, Ordering::Relaxed);
                now.saturating_duration_since(emitted) <= resync_response_deadline(response_bytes)
            }
            None => false,
        }
    }

    /// Read-only: is there a NON-EXPIRED outstanding request for
    /// `(contract, peer)`?
    ///
    /// Unlike [`Self::consume`] this does NOT remove the entry, so the receive
    /// arm's one-shot authorization stays intact.
    ///
    /// This is the "did our `ResyncRequest` land?" signal for the queue-full
    /// resync retry (#4863). The entry is removed exactly when a matching
    /// `ResyncResponse` is accepted at the receive arm.
    ///
    /// ONLY MEANINGFUL FOR A CORRELATED REQUEST. Callers must gate on
    /// [`Self::record`] having returned `true`; for an UNCORRELATED request
    /// (brand-new key rejected by the strict cap) this returns `false`
    /// immediately and forever, which must NOT be read as "landed". A
    /// re-dispatch still heals in that case: the responder clears its cached
    /// summary of us on receiving the `ResyncRequest` itself (`node.rs`,
    /// `update_peer_summary(.., None)`), which is the #4857 heal and does not
    /// depend on our correlation record at all. Only the full-state
    /// `ResyncResponse` needs the record. Treating the cap rejection as
    /// "landed" would silently disable the retry node-wide while the map is
    /// full.
    ///
    /// So for a correlated request `false` means one of:
    ///
    /// - the response arrived and was authorized at the receive arm — the
    ///   redundant re-dispatch would only make the sender clear its summary and
    ///   ship full state again, onto a receiver whose queue was just full;
    /// - the entry expired (TTL) — unreachable inside the retry window, which
    ///   is bounded by one reservation interval well under the TTL.
    ///
    /// This deliberately keeps the bare [`OUTSTANDING_RESYNC_TTL`], while
    /// [`Self::consume`] accepts a large response for longer
    /// ([`resync_response_deadline`]). The two disagree only after 60 s, past
    /// the whole retry span (pinned below the TTL in `op_ctx_task.rs`).
    ///
    /// `true` (request still outstanding) is the case where a retry can help.
    ///
    /// Note this observes AUTHORIZATION, not application: the receive arm
    /// consumes the entry BEFORE applying the state, and the apply can still
    /// fail (including with another `ContractQueueFull`). Absence therefore
    /// means "the response arrived and we authorized it", not "the state
    /// merged".
    pub fn is_outstanding(&self, contract: ContractInstanceId, peer: SocketAddr) -> bool {
        let now = self.time_source.now();
        self.entries
            .get(&(contract, peer))
            .is_some_and(|emitted| now.saturating_duration_since(*emitted) <= self.ttl)
    }

    /// Remove all outstanding `ResyncRequest` entries for `contract` (called
    /// when a contract is evicted so in-flight `ResyncResponse`s arriving after
    /// eviction are dropped cleanly instead of failing with missing parameters).
    pub fn remove_contract(&self, contract: ContractInstanceId) {
        let mut removed = 0usize;
        self.entries.retain(|(c, _), _| {
            if *c == contract {
                removed += 1;
                false
            } else {
                true
            }
        });
        if removed > 0 {
            self.size.fetch_sub(removed, Ordering::Relaxed);
        }
    }

    /// Drop entries older than [`outstanding_reap_age`]. Call from the Ring
    /// reaper so a burst of requests whose responses never arrive cannot pin
    /// memory indefinitely.
    pub fn cleanup(&self) {
        let now = self.time_source.now();
        let ttl = outstanding_reap_age();
        let mut removed = 0usize;
        self.entries.retain(|_, emitted| {
            if now.saturating_duration_since(*emitted) > ttl {
                removed += 1;
                false
            } else {
                true
            }
        });
        if removed > 0 {
            self.size.fetch_sub(removed, Ordering::Relaxed);
        }
    }

    /// Number of tracked outstanding requests (tests / dashboard).
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn len(&self) -> usize {
        self.entries.len()
    }
}

/// Build the outstanding-request correlation map.
pub(crate) fn new_outstanding_resync_requests(
    time_source: Arc<dyn TimeSource + Send + Sync>,
) -> OutstandingResyncRequests {
    OutstandingResyncRequests::new(time_source)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::time_source::SharedMockTimeSource;

    fn mk_contract(byte: u8) -> ContractInstanceId {
        ContractInstanceId::new([byte; 32])
    }

    fn mk_peer(byte: u8) -> SocketAddr {
        SocketAddr::from(([10, 0, 0, byte], 30000 + byte as u16))
    }

    /// A response small enough that its deadline is the bare
    /// [`OUTSTANDING_RESYNC_TTL`] (under one second at 32 KiB/s).
    const SMALL_RESPONSE: u64 = 16 * 1024;

    #[test]
    fn outstanding_resync_solicited_response_consumes_and_replay_is_rejected() {
        let ts = SharedMockTimeSource::new();
        let m = new_outstanding_resync_requests(Arc::new(ts.clone()));
        let c = mk_contract(1);
        let peer = mk_peer(1);

        // No entry → an unsolicited response is rejected and applies nothing.
        assert!(
            !m.consume(c, peer, SMALL_RESPONSE),
            "a response with no outstanding request must be rejected"
        );

        // We emit a request → the response from that peer is authorized ONCE.
        assert!(m.record(c, peer), "record must correlate under the cap");
        assert_eq!(m.len(), 1);
        assert!(
            m.consume(c, peer, SMALL_RESPONSE),
            "the solicited response must be accepted"
        );
        assert_eq!(m.len(), 0, "consume must remove the entry");

        // Replay of the same response finds no entry → rejected (replay is dead).
        assert!(
            !m.consume(c, peer, SMALL_RESPONSE),
            "a replayed/duplicate response must be rejected after the first consume"
        );
    }

    /// #4863: `is_outstanding` is the queue-full retry's "did our request land?"
    /// signal. It must be READ-ONLY (leaving the receive arm's one-shot
    /// authorization intact), scoped per `(contract, peer)`, and TTL-aware — an
    /// expired entry's response would be rejected anyway, so it is not a live
    /// request.
    #[test]
    fn outstanding_resync_is_outstanding_is_read_only_and_ttl_aware() {
        let ts = SharedMockTimeSource::new();
        let m = new_outstanding_resync_requests(Arc::new(ts.clone()));
        let c = mk_contract(1);
        let peer = mk_peer(1);

        // Nothing recorded → not outstanding.
        assert!(!m.is_outstanding(c, peer));

        assert!(m.record(c, peer), "record must correlate under the cap");
        assert!(m.is_outstanding(c, peer), "a fresh record is outstanding");

        // Scoped per (contract, peer) — a different peer or contract is unrelated.
        assert!(!m.is_outstanding(c, mk_peer(2)));
        assert!(!m.is_outstanding(mk_contract(2), peer));

        // READ-ONLY: repeated checks must not remove the entry, so the receive
        // arm's require-and-consume still succeeds afterwards.
        assert!(m.is_outstanding(c, peer));
        assert_eq!(m.len(), 1, "is_outstanding must not remove the entry");
        assert!(
            m.consume(c, peer, SMALL_RESPONSE),
            "the receive arm's one-shot authorization must survive is_outstanding"
        );

        // Once consumed (the ResyncResponse landed and was applied), the request
        // is no longer outstanding — this is what makes the retry skip.
        assert!(
            !m.is_outstanding(c, peer),
            "a consumed request must read as landed so the #4863 retry skips"
        );

        // TTL-aware: an entry past the TTL is not a live request (its response
        // would be rejected as unsolicited, so re-dispatching cannot heal).
        assert!(m.record(c, peer), "record must correlate under the cap");
        ts.advance_time(OUTSTANDING_RESYNC_TTL - Duration::from_millis(1));
        assert!(
            m.is_outstanding(c, peer),
            "just under the TTL is still live"
        );
        ts.advance_time(Duration::from_millis(2));
        assert!(!m.is_outstanding(c, peer), "past the TTL is not live");
    }

    #[test]
    fn outstanding_resync_is_scoped_per_contract_and_peer() {
        let ts = SharedMockTimeSource::new();
        let m = new_outstanding_resync_requests(Arc::new(ts.clone()));
        let c = mk_contract(1);
        assert!(
            m.record(c, mk_peer(1)),
            "record must correlate under the cap"
        );
        // A response for the SAME contract from a DIFFERENT peer is unsolicited.
        assert!(!m.consume(c, mk_peer(2), SMALL_RESPONSE));
        // A response for a DIFFERENT contract from the recorded peer is unsolicited.
        assert!(!m.consume(mk_contract(2), mk_peer(1), SMALL_RESPONSE));
        // The real match still stands and consumes.
        assert!(m.consume(c, mk_peer(1), SMALL_RESPONSE));
    }

    #[test]
    fn outstanding_resync_ttl_expiry_rejects_and_cleanup_reaps() {
        let ts = SharedMockTimeSource::new();
        let m = new_outstanding_resync_requests(Arc::new(ts.clone()));
        let c = mk_contract(1);
        let peer = mk_peer(1);

        // Just UNDER the TTL → still accepted.
        assert!(m.record(c, peer), "record must correlate under the cap");
        ts.advance_time(OUTSTANDING_RESYNC_TTL - Duration::from_millis(1));
        assert!(
            m.consume(c, peer, SMALL_RESPONSE),
            "a response within the TTL must be accepted"
        );

        // Past the TTL → the stale entry is consumed-and-REJECTED.
        assert!(m.record(c, peer), "record must correlate under the cap");
        ts.advance_time(OUTSTANDING_RESYNC_TTL + Duration::from_millis(1));
        assert!(
            !m.consume(c, peer, SMALL_RESPONSE),
            "a response arriving past the TTL must be rejected as unsolicited"
        );
        assert_eq!(m.len(), 0, "a consumed (even if stale) entry is removed");

        // cleanup() reaps expired entries whose response never arrived.
        assert!(
            m.record(mk_contract(9), mk_peer(9)),
            "record must correlate under the cap"
        );
        assert_eq!(m.len(), 1);
        ts.advance_time(outstanding_reap_age() + Duration::from_secs(1));
        m.cleanup();
        assert_eq!(
            m.len(),
            0,
            "cleanup must reap entries older than the reap age"
        );
    }

    /// Production sizes for #6582, from the `interest_sync_resync_max_bytes`
    /// field of nodes' outbound-message telemetry (2026-12-03): the River UI web
    /// container, the most common large resync response, and the largest one
    /// seen in about two hours of fleet telemetry.
    const WEB_CONTAINER_RESPONSE: u64 = 5_813_104;
    const LARGEST_OBSERVED_RESPONSE: u64 = 42_351_709;
    /// Default node-wide upload cap on regular peers
    /// (`config::DEFAULT_PEER_TOTAL_BANDWIDTH_LIMIT`).
    const DEFAULT_CAP: u64 = crate::config::DEFAULT_PEER_TOTAL_BANDWIDTH_LIMIT as u64;

    /// Time to move `bytes` at `rate` bytes/s, rounded up to whole seconds.
    fn transfer(bytes: u64, rate: u64) -> Duration {
        Duration::from_secs(bytes.div_ceil(rate))
    }

    /// #6582: a solicited response is accepted for 60 s plus its transfer time
    /// at the transport's slowest stream rate, not a flat 60 s from emission.
    #[test]
    fn outstanding_resync_deadline_scales_with_response_size() {
        let ts = SharedMockTimeSource::new();
        let m = new_outstanding_resync_requests(Arc::new(ts.clone()));
        let c = mk_contract(1);
        let peer = mk_peer(1);

        // The 42 MB state when the responder gets half its default 1 MB/s cap
        // (the rest going to its other connections): 85 s of transfer. A flat
        // 60 s rejected it after the upload was spent.
        assert!(m.record(c, peer));
        ts.advance_time(transfer(LARGEST_OBSERVED_RESPONSE, DEFAULT_CAP / 2));
        assert!(
            m.consume(c, peer, LARGEST_OBSERVED_RESPONSE),
            "a 42 MB response at half the default cap must be accepted"
        );

        // The 5.8 MB web container at the transport's slowest supported stream
        // rate (WORST CASE, 32 KiB/s; 70-160 KB/s is the slowest residential
        // uplink seen): 178 s.
        assert!(m.record(c, peer));
        ts.advance_time(transfer(
            WEB_CONTAINER_RESPONSE,
            crate::transport::peer_connection::streaming::MIN_INBOUND_STREAM_RATE_BYTES_PER_SEC,
        ));
        assert!(
            m.consume(c, peer, WEB_CONTAINER_RESPONSE),
            "a web container at the transport's slowest stream rate must be accepted"
        );

        // The deadline is still a deadline: one past it is rejected and the
        // entry is gone, so a replay cannot use it either.
        assert!(m.record(c, peer));
        ts.advance_time(resync_response_deadline(WEB_CONTAINER_RESPONSE) + Duration::from_secs(1));
        assert!(
            !m.consume(c, peer, WEB_CONTAINER_RESPONSE),
            "a response past its size-based deadline must be rejected"
        );
        assert!(!m.consume(c, peer, WEB_CONTAINER_RESPONSE));

        // A small response keeps the original 60 s.
        assert_eq!(
            resync_response_deadline(SMALL_RESPONSE),
            OUTSTANDING_RESYNC_TTL
        );
    }

    /// #6582: the reaper must not remove an entry whose response could still be
    /// accepted, or a large response arriving after a sweep would be dropped
    /// as unsolicited exactly as before the fix.
    #[test]
    fn outstanding_resync_cleanup_keeps_entries_a_large_response_can_still_use() {
        let ts = SharedMockTimeSource::new();
        let m = new_outstanding_resync_requests(Arc::new(ts.clone()));
        let c = mk_contract(1);
        let peer = mk_peer(1);
        let largest = crate::transport::peer_connection::streaming::MAX_STREAM_TOTAL_BYTES;

        assert!(m.record(c, peer));
        ts.advance_time(resync_response_deadline(largest));
        m.cleanup();
        assert_eq!(
            m.len(),
            1,
            "an entry inside the largest deadline must survive the sweep"
        );
        assert!(m.consume(c, peer, largest));
    }

    #[test]
    fn outstanding_resync_is_strictly_capped() {
        let ts = SharedMockTimeSource::new();
        let m = new_outstanding_resync_requests(Arc::new(ts.clone()));
        // Fill to the cap with distinct (contract, peer) keys.
        for i in 0..MAX_TRACKED_KEYS {
            let c = ContractInstanceId::new([(i % 256) as u8; 32]);
            let peer = SocketAddr::from(([10, (i >> 16) as u8, (i >> 8) as u8, i as u8], 40000));
            assert!(m.record(c, peer), "under-cap record must correlate");
        }
        assert_eq!(m.len(), MAX_TRACKED_KEYS, "map fills to exactly the cap");
        // One more distinct key is dropped (fail-closed), not admitted.
        let overflow_c = ContractInstanceId::new([0xAB; 32]);
        let overflow_peer = SocketAddr::from(([172, 16, 0, 1], 41000));
        // #4863: the over-cap record must REPORT the rejection. This bool is what
        // stops the queue-full retry from mistaking a never-correlated request for
        // a landed one and disabling itself node-wide while the map is full.
        assert!(
            !m.record(overflow_c, overflow_peer),
            "over-cap record must report the request as UNCORRELATED so the \
             queue-full retry falls back to unconditional re-dispatch (#4863)"
        );
        assert_eq!(m.len(), MAX_TRACKED_KEYS, "over-cap insert is dropped");
        // It reads as NOT outstanding — which is exactly why the retry must not
        // gate on `is_outstanding` alone for an uncorrelated request. Assert this
        // BEFORE the mutating `consume` below so the read is unambiguous.
        assert!(!m.is_outstanding(overflow_c, overflow_peer));
        // Its response is therefore treated as unsolicited.
        assert!(!m.consume(overflow_c, overflow_peer, SMALL_RESPONSE));
    }

    /// #6582: entries now outlive the 60 s TTL (so a large response can still
    /// use them), but a full map of such old entries must not refuse a new
    /// request: the oldest one past the TTL gives way. Entries younger than the
    /// TTL are never displaced, so the cap stays strict for them.
    #[test]
    fn outstanding_resync_full_map_displaces_oldest_entry_past_ttl() {
        let ts = SharedMockTimeSource::new();
        let m = new_outstanding_resync_requests(Arc::new(ts.clone()));
        let key = |i: usize| {
            (
                ContractInstanceId::new([(i % 256) as u8; 32]),
                SocketAddr::from(([10, (i >> 16) as u8, (i >> 8) as u8, i as u8], 40000)),
            )
        };
        // The first entry is the oldest; the rest are recorded 1 s later.
        let (c0, p0) = key(0);
        assert!(m.record(c0, p0));
        ts.advance_time(Duration::from_secs(1));
        for i in 1..MAX_TRACKED_KEYS {
            let (c, p) = key(i);
            assert!(m.record(c, p));
        }
        assert_eq!(m.len(), MAX_TRACKED_KEYS);

        // Every entry is under the TTL: a new key is refused, nothing displaced.
        let new_c = ContractInstanceId::new([0xAB; 32]);
        let new_p = SocketAddr::from(([172, 16, 0, 1], 41000));
        assert!(
            !m.record(new_c, new_p),
            "a full map of live entries stays strict"
        );
        assert_eq!(m.len(), MAX_TRACKED_KEYS);

        // Past the TTL (still well inside the reap age, so cleanup keeps them):
        // the new key displaces exactly the oldest entry.
        ts.advance_time(OUTSTANDING_RESYNC_TTL);
        m.cleanup();
        assert_eq!(
            m.len(),
            MAX_TRACKED_KEYS,
            "cleanup keeps them until the reap age"
        );
        assert!(
            m.record(new_c, new_p),
            "an entry past the TTL must give way to a new request"
        );
        assert_eq!(
            m.len(),
            MAX_TRACKED_KEYS,
            "displacement keeps the map at the cap"
        );
        assert!(
            !m.consume(c0, p0, SMALL_RESPONSE),
            "the oldest entry is the one displaced"
        );
        let (c1, p1) = key(1);
        assert!(
            m.consume(c1, p1, WEB_CONTAINER_RESPONSE),
            "younger entries are kept, and a large response can still use one"
        );
        assert!(m.consume(new_c, new_p, SMALL_RESPONSE));
    }

    #[test]
    fn emit_allows_burst_then_throttles() {
        let ts = SharedMockTimeSource::new();
        let l = new_emit_limiter(Arc::new(ts.clone()));
        let c = mk_contract(1);
        // Burst of 2 allowed immediately.
        assert!(l.check_and_record(c));
        assert!(l.check_and_record(c));
        // Third within the window is throttled.
        assert!(!l.check_and_record(c));
        assert_eq!(l.allowed_total(), 2);
        assert_eq!(l.suppressed_total(), 1);
    }

    #[test]
    fn emit_refills_one_per_interval() {
        let ts = SharedMockTimeSource::new();
        let l = new_emit_limiter(Arc::new(ts.clone()));
        let c = mk_contract(1);
        // Drain the burst.
        assert!(l.check_and_record(c));
        assert!(l.check_and_record(c));
        assert!(!l.check_and_record(c));
        // After one refill interval, exactly one more is allowed.
        ts.advance_time(EMIT_REFILL_INTERVAL + Duration::from_secs(1));
        assert!(l.check_and_record(c));
        assert!(!l.check_and_record(c), "only one token refilled");
    }

    #[test]
    fn emit_flood_is_bounded_to_ceil_window_over_interval() {
        // Model of `may21_flood_pattern_is_throttled`: a flood of delta
        // failures over a 5-minute window admits at most burst + window/interval
        // ResyncRequests.
        let ts = SharedMockTimeSource::new();
        let l = new_emit_limiter(Arc::new(ts.clone()));
        let c = mk_contract(1);
        // 300 attempts, one per second (5 minutes).
        for _ in 0..300 {
            l.check_and_record(c);
            ts.advance_time(Duration::from_secs(1));
        }
        // Expected admits ≈ burst(2) + 300s/60s = 2 + 5 = 7. Allow a small band.
        let allowed = l.allowed_total();
        assert!(
            (6..=8).contains(&allowed),
            "flood over 5 min must admit ~7 ResyncRequests, got {allowed}"
        );
        assert_eq!(allowed + l.suppressed_total(), 300);
    }

    #[test]
    fn emit_different_contracts_independent() {
        let ts = SharedMockTimeSource::new();
        let l = new_emit_limiter(Arc::new(ts.clone()));
        // Each contract gets its own bucket.
        assert!(l.check_and_record(mk_contract(1)));
        assert!(l.check_and_record(mk_contract(2)));
        assert!(l.check_and_record(mk_contract(1)));
        assert!(l.check_and_record(mk_contract(2)));
        // Now both are drained.
        assert!(!l.check_and_record(mk_contract(1)));
        assert!(!l.check_and_record(mk_contract(2)));
    }

    #[test]
    fn responder_burst_one_then_throttles() {
        let ts = SharedMockTimeSource::new();
        let l = new_response_limiter(Arc::new(ts.clone()));
        let key = (mk_peer(1), mk_contract(1));
        assert!(l.check_and_record(key));
        assert!(!l.check_and_record(key), "responder burst is 1");
        ts.advance_time(RESPOND_REFILL_INTERVAL + Duration::from_secs(1));
        assert!(l.check_and_record(key));
    }

    #[test]
    fn responder_flood_from_one_peer_is_bounded() {
        // A not-yet-upgraded peer floods ResyncRequests for one contract; the
        // upgraded responder answers at most ~window/interval times.
        let ts = SharedMockTimeSource::new();
        let l = new_response_limiter(Arc::new(ts.clone()));
        let key = (mk_peer(1), mk_contract(1));
        for _ in 0..300 {
            l.check_and_record(key);
            ts.advance_time(Duration::from_secs(1));
        }
        // burst(1) + 300s/30s = 1 + 10 = 11.
        let allowed = l.allowed_total();
        assert!(
            (10..=12).contains(&allowed),
            "responder flood over 5 min must send ~11 responses, got {allowed}"
        );
    }

    #[test]
    fn global_responder_cap_bounds_across_many_distinct_peers() {
        // #4861: per-(peer, contract) limiting is insufficient — production saw
        // ~45 distinct requester IPs for one forked contract. The GLOBAL
        // per-contract limiter caps total responses regardless of requester
        // count. Simulate 45 distinct peers each requesting the SAME contract
        // once per second for 5 minutes; the global limiter (keyed by contract
        // only) admits at most burst + window/interval.
        let ts = SharedMockTimeSource::new();
        let l = new_response_global_limiter(Arc::new(ts.clone()));
        let contract = mk_contract(1);
        for _ in 0..300 {
            // 45 distinct peers hammer within the same second — all hit the one
            // per-contract bucket, so only the first with a token gets through.
            for p in 0..45u8 {
                let _ = p; // peer identity is irrelevant to the GLOBAL limiter
                l.check_and_record(contract);
            }
            ts.advance_time(Duration::from_secs(1));
        }
        // burst(2) + 300s / 5s = 2 + 60 = 62 admits, out of 300*45 = 13500 asks.
        let allowed = l.allowed_total();
        assert!(
            (60..=64).contains(&allowed),
            "global cap must bound one contract to ~62 responses over 5 min \
             regardless of requester count, got {allowed}"
        );
        assert!(
            allowed < 100,
            "global cap keeps a single forked contract well under the ~9,733/day \
             production storm, got {allowed} in 5 min"
        );
    }

    #[test]
    fn responder_different_peers_independent() {
        let ts = SharedMockTimeSource::new();
        let l = new_response_limiter(Arc::new(ts.clone()));
        let c = mk_contract(1);
        // Two peers requesting the same contract are independent.
        assert!(l.check_and_record((mk_peer(1), c)));
        assert!(l.check_and_record((mk_peer(2), c)));
        // Each is now throttled for its own pair.
        assert!(!l.check_and_record((mk_peer(1), c)));
        assert!(!l.check_and_record((mk_peer(2), c)));
    }

    #[test]
    fn tracked_keys_capped() {
        let ts = SharedMockTimeSource::new();
        let l = TokenBucketLimiter::new(Arc::new(ts.clone()), 1.0, RESPOND_REFILL_INTERVAL, 4);
        for i in 0..4u8 {
            assert!(l.check_and_record((mk_peer(i), mk_contract(i))));
        }
        assert_eq!(l.len(), 4);
        // 5th distinct key is dropped (capacity), suppressed.
        assert!(!l.check_and_record((mk_peer(99), mk_contract(99))));
        assert_eq!(l.len(), 4);
    }

    #[test]
    fn cleanup_removes_recovered_idle_keys() {
        let ts = SharedMockTimeSource::new();
        let l = new_emit_limiter(Arc::new(ts.clone()));
        l.check_and_record(mk_contract(1));
        l.check_and_record(mk_contract(2));
        assert_eq!(l.len(), 2);
        // Fully recover + idle past CLEANUP_AGE.
        ts.advance_time(CLEANUP_AGE + EMIT_REFILL_INTERVAL * 3);
        l.cleanup();
        assert_eq!(l.len(), 0, "recovered idle keys must be swept");
        assert_eq!(l.size.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn cleanup_preserves_recently_used_keys() {
        let ts = SharedMockTimeSource::new();
        let l = new_emit_limiter(Arc::new(ts.clone()));
        l.check_and_record(mk_contract(1));
        // Only a short time passes — not idle enough to sweep.
        ts.advance_time(Duration::from_secs(10));
        l.cleanup();
        assert_eq!(l.len(), 1, "recently-used key must be preserved");
    }

    #[test]
    fn outstanding_remove_contract_clears_all_peers_and_keeps_size_accurate() {
        let ts = SharedMockTimeSource::new();
        let map = new_outstanding_resync_requests(Arc::new(ts));
        let c1 = mk_contract(1);
        let c2 = mk_contract(2);
        let p1 = mk_peer(1);
        let p2 = mk_peer(2);

        assert!(map.record(c1, p1));
        assert!(map.record(c1, p2));
        assert!(map.record(c2, p1));
        assert_eq!(map.len(), 3);
        assert_eq!(map.size.load(Ordering::Relaxed), 3);

        map.remove_contract(c1);
        assert_eq!(map.len(), 1);
        assert_eq!(map.size.load(Ordering::Relaxed), 1);
        assert!(!map.is_outstanding(c1, p1));
        assert!(!map.is_outstanding(c1, p2));
        assert!(!map.consume(c1, p1, 100));
        assert!(map.is_outstanding(c2, p1));
        assert!(map.consume(c2, p1, 100));
        assert_eq!(map.len(), 0);
        assert_eq!(map.size.load(Ordering::Relaxed), 0);
    }
}
