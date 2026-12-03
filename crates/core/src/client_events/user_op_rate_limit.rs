//! Per-user operation rate limiting for HOSTED mode (#4561, P5 of #4381).
//!
//! Bounds how fast a single hosted user (one `userToken` ⇒ one [`UserId`]) can
//! issue contract operations (GET / PUT / UPDATE / SUBSCRIBE) so one visitor
//! cannot flood the node's executor and network. Over-rate requests are
//! REJECTED at the WebSocket boundary BEFORE the request is forwarded to the
//! node event loop, so a rejection costs no executor or network work; the
//! client is expected to retry shortly.
//!
//! # Why this is hosted-only
//!
//! The limiter is consulted ONLY when a connection carries a
//! [`UserSecretContext`](crate::wasm_runtime::UserSecretContext) — i.e. hosted
//! mode is on AND the connection presented a user token. Non-hosted
//! connections derive no context, so they are NEVER rate-limited: the
//! single-user node behaves byte-for-byte as before (#4381's "never break
//! single-user default" invariant). A hosted node serves its client API only
//! to connections that present a token, so every such connection is limited.
//!
//! # Server-level shared state, not a process global
//!
//! The limiter is owned as per-node server state (an `Arc` cloned into each
//! connection's request path), NOT a process-global `LazyLock`. The WS server
//! is per-node, so this naturally isolates nodes (a multi-node simulation in
//! one process never collides) while sharing one user's bucket across all of
//! that user's concurrent connections — the combined rate is what's bounded.
//!
//! # Concurrency
//!
//! `process_client_request` runs CONCURRENTLY across many WS connection tasks,
//! so the bucket must admit at most `capacity` tokens with NO check-then-act
//! race that lets two concurrent requests both pass when only one token is
//! left. Each bucket guards its `(tokens, last_refill)` pair behind a short
//! [`std::sync::Mutex`]; [`TokenBucket::try_acquire`] refills and decrements
//! inside the SAME lock, so the decision is atomic. The map itself is a
//! [`DashMap`], so distinct users never contend, and the per-bucket critical
//! section is a few arithmetic ops (no `.await`, no allocation).
//!
//! Token-bucket math (capacity = `burst`, refill = `rate` tokens/sec):
//! refill `elapsed * rate` tokens (capped at `capacity`) on each acquire, then
//! admit iff at least one whole token is available.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, TryLockError};
use std::time::Duration;

use dashmap::mapref::entry::Entry;
use tokio::time::Instant;

use crate::wasm_runtime::UserId;

/// Default sustained per-user operation rate (requests/second) in hosted mode.
/// `0` disables operation rate limiting entirely.
pub const DEFAULT_PER_USER_OP_RATE_LIMIT: u64 = 10;

/// Default per-user burst capacity (max tokens that can accumulate). A user
/// who has been idle can issue up to this many ops back-to-back before being
/// throttled to the sustained [`DEFAULT_PER_USER_OP_RATE_LIMIT`].
///
/// Set generously (500). Measured on try.freenet.org: one River page load sends
/// 135 operations in its first 1.3 s (startup delegate reads plus a
/// legacy-delegate migration sweep), and the previous default of 100 rejected 17
/// of them. The count grows with the number of rooms and legacy delegates an
/// account has, so 500 leaves ~3.7x headroom over that measurement. A
/// false-positive throttle during app load stalls the whole UI, while a larger
/// ONE-TIME burst costs little: the sustained [`DEFAULT_PER_USER_OP_RATE_LIMIT`]
/// (10/sec) is the real flood cap for one identity, and a drained bucket takes
/// `burst / rate` = 50 s of idleness to refill. The burst is per token, and a
/// fresh token starts with a full bucket, so it also sets how many ops each
/// newly minted token gets for free; that token-rotation gap exists at any
/// burst (see [`MAX_TRACKED_USERS`]) and is not closed by this limiter.
///
/// Downstream queues still bound a burst aimed at one contract: the contract
/// handler's per-contract queue (`MAX_QUEUED_PER_CONTRACT`, 100) sheds the excess
/// of a single-contract flood, while an app load spreads its ops over many
/// contracts and delegates.
pub const DEFAULT_PER_USER_OP_BURST: u64 = 500;

/// Minimum seconds between hosted-export downloads per user (export is far more
/// expensive than a single op, so it gets a separate, tighter limit). `0`
/// disables export rate limiting.
pub const DEFAULT_PER_USER_EXPORT_MIN_INTERVAL_SECS: u64 = 10;

/// Hard cap on the number of distinct users tracked in EACH per-user map
/// (`op_buckets`, `last_export`). The `userToken` is client-chosen and
/// unvalidated (`UserSecretContext::from_token` just hashes arbitrary bytes —
/// there is no registry), so an actor past the hosted gate can present an
/// unbounded number of distinct tokens. Without a cap the maps would grow
/// permanently — the limiter would be its own memory-DoS, violating the
/// repo's "cleanup must be time-bounded / no unbounded per-key collection"
/// rules. The cap is generous (a real public proxy serves far fewer concurrent
/// users than this) so legitimate traffic never triggers eviction; see
/// [`Inner::evict_op_buckets_if_needed`] for the safety property (eviction
/// never resets an actively-throttling bucket).
const MAX_TRACKED_USERS: usize = 100_000;

/// Low-water-mark divisor for eviction hysteresis. When a map exceeds its cap we
/// evict down to `cap - cap/EVICTION_HYSTERESIS_DIVISOR` (≈90% of cap) rather
/// than just back to `cap`. This is what bounds the eviction COST under a
/// new-token-churn attack: without it, a map sitting exactly at cap would run a
/// full O(n) scan on EVERY new distinct token (each insert lands at cap+1 →
/// scan → back to cap → repeat), turning a cheap request into an ~O(cap) sweep
/// — the rate-limiter would amplify CPU instead of bounding it. With the
/// low-water-mark, one sweep frees ≈cap/10 slots, so the next sweep can't
/// re-trigger until ≈cap/10 more inserts arrive; every insert in between hits
/// the cheap `len <= cap` early-return. Net: amortized O(1) eviction work per
/// insert regardless of how fast fresh tokens churn.
const EVICTION_HYSTERESIS_DIVISOR: usize = 10;

/// Minimum delay between unproductive eviction sweeps (sweeps that could not
/// reclaim down to [`eviction_low_water_mark`]). Prevents an actor who fills
/// the map with non-evictable entries from triggering an O(n) scan on every
/// subsequent fresh token.
const UNPRODUCTIVE_SWEEP_COOLDOWN: Duration = Duration::from_secs(1);

/// Given a cap, the post-eviction target size (low-water-mark): `cap - max(1, cap/10)`.
/// A single sweep evicts down to this, leaving headroom of at least 1 slot (and
/// ~10% for large caps) so subsequent inserts skip the scan.
fn eviction_low_water_mark(cap: usize) -> usize {
    cap.saturating_sub((cap / EVICTION_HYSTERESIS_DIVISOR).max(1))
}

/// Shared fallback token bucket used when `op_buckets` is saturated at its hard
/// cap and cannot evict idle entries. Lazily initializes its refill timestamp
/// on first acquire so injected clocks in tests never skew against construction
/// time.
struct OverflowTokenBucket {
    capacity: f64,
    refill_per_sec: f64,
    /// Set to `true` on the first overflow acquire so normal non-overflow
    /// bucket creation skips locking `state`.
    used: AtomicBool,
    state: Mutex<Option<BucketState>>,
}

impl OverflowTokenBucket {
    fn new(capacity: u64, refill_per_sec: u64) -> Self {
        Self {
            capacity: capacity as f64,
            refill_per_sec: refill_per_sec as f64,
            used: AtomicBool::new(false),
            state: Mutex::new(None),
        }
    }

    /// Read-only snapshot of tokens available in the overflow bucket at `now`.
    /// Returns `capacity` when overflow has never been used or has refilled to
    /// full, so newly promoted per-user buckets inherit any active overflow
    /// depletion without affecting normal operation.
    fn current_tokens(&self, now: Instant) -> f64 {
        if !self.used.load(Ordering::Acquire) {
            return self.capacity;
        }
        let guard = self.state.lock().unwrap_or_else(|p| p.into_inner());
        let Some(state) = guard.as_ref() else {
            return self.capacity;
        };
        let elapsed = now.saturating_duration_since(state.last_refill);
        if self.refill_per_sec > 0.0 {
            (state.tokens + elapsed.as_secs_f64() * self.refill_per_sec).min(self.capacity)
        } else {
            state.tokens
        }
    }

    fn try_acquire(&self, now: Instant) -> bool {
        let mut guard = self.state.lock().unwrap_or_else(|p| p.into_inner());
        let state = guard.get_or_insert_with(|| BucketState {
            tokens: self.capacity,
            last_refill: now,
            last_access: now,
        });
        let elapsed = now.saturating_duration_since(state.last_refill);
        if now > state.last_refill {
            state.last_refill = now;
        }
        if now > state.last_access {
            state.last_access = now;
        }
        if self.refill_per_sec > 0.0 {
            state.tokens =
                (state.tokens + elapsed.as_secs_f64() * self.refill_per_sec).min(self.capacity);
        }
        let admitted = if state.tokens >= 1.0 {
            state.tokens -= 1.0;
            true
        } else {
            false
        };
        self.used.store(true, Ordering::Release);
        admitted
    }
}

/// Releases accumulated slot decrements on drop so sweep slot accounting stays
/// unwind-safe while still avoiding mid-sweep refill interference.
struct ReleaseSlotsOnDrop<'a> {
    slots: &'a AtomicUsize,
    removed: usize,
}

impl Drop for ReleaseSlotsOnDrop<'_> {
    fn drop(&mut self) {
        if self.removed > 0 {
            self.slots.fetch_sub(self.removed, Ordering::Release);
        }
    }
}

/// Per-map eviction sweep state, guarded by a mutex so concurrent new-user
/// arrivals never stampede into parallel O(n) scans.
#[derive(Default)]
struct SweepState {
    /// Timestamp of the last sweep that could not reclaim down to the low-water
    /// mark. Suppresses further sweeps for [`UNPRODUCTIVE_SWEEP_COOLDOWN`].
    last_unproductive: Option<Instant>,
    /// One-shot warning flag per limiter instance when saturation routes new
    /// users into the shared overflow limiter.
    warned: bool,
}

/// RAII reservation of one entry slot in a hard-capped map. Automatically
/// releases the slot on drop unless [`Self::commit`] is called after inserting
/// into the map.
struct SlotGuard<'a> {
    slots: &'a AtomicUsize,
    committed: bool,
}

impl<'a> SlotGuard<'a> {
    fn try_reserve(slots: &'a AtomicUsize, cap: usize) -> Option<Self> {
        slots
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                (cur < cap).then_some(cur + 1)
            })
            .ok()
            .map(|_| Self {
                slots,
                committed: false,
            })
    }

    fn commit(mut self) {
        self.committed = true;
    }
}

impl Drop for SlotGuard<'_> {
    fn drop(&mut self) {
        if !self.committed {
            self.slots.fetch_sub(1, Ordering::Release);
        }
    }
}

/// A single user's token bucket. The bucket `state` is guarded by a `Mutex` so
/// refill+decrement is one atomic decision (no check-then-act race across
/// concurrent connection tasks sharing this user's bucket).
struct TokenBucket {
    /// `capacity` (= burst) and `refill_per_sec` (= sustained rate) are fixed at
    /// construction; only `state` mutates.
    capacity: f64,
    refill_per_sec: f64,
    state: Mutex<BucketState>,
}

struct BucketState {
    /// Fractional tokens currently available (≤ `capacity`).
    tokens: f64,
    /// When `tokens` was last refilled.
    last_refill: Instant,
    /// When this bucket was last touched by an acquire. Drives LRU eviction.
    last_access: Instant,
}

impl TokenBucket {
    /// Create a bucket with an explicit starting token balance (clamped to
    /// `0.0..=capacity`). Under normal operation `initial_tokens == capacity`
    /// so a brand-new user can immediately issue a full burst; during recovery
    /// from saturation while `overflow_op_bucket` is still depleted, newly
    /// promoted buckets inherit the overflow bucket's remaining balance so an
    /// overflow user cannot reset their spent allowance by being promoted.
    fn new_with_tokens(
        capacity: u64,
        refill_per_sec: u64,
        now: Instant,
        initial_tokens: f64,
    ) -> Self {
        let capacity = capacity as f64;
        Self {
            capacity,
            refill_per_sec: refill_per_sec as f64,
            state: Mutex::new(BucketState {
                tokens: initial_tokens.clamp(0.0, capacity),
                last_refill: now,
                last_access: now,
            }),
        }
    }

    /// Try to spend one token. Returns `true` if admitted, `false` if the user
    /// is over-rate. Refill and decrement happen inside one lock so the
    /// decision is atomic across concurrent callers.
    fn try_acquire(&self, now: Instant) -> bool {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        // Only advance `last_refill` and `last_access` monotonically: if a
        // concurrent caller sampled an older `now` before another thread
        // updated the bucket, overwriting `last_refill` backwards would grant
        // unearned refill tokens on the next acquire.
        let elapsed = now.saturating_duration_since(state.last_refill);
        if now > state.last_refill {
            state.last_refill = now;
        }
        if now > state.last_access {
            state.last_access = now;
        }
        if self.refill_per_sec > 0.0 {
            state.tokens =
                (state.tokens + elapsed.as_secs_f64() * self.refill_per_sec).min(self.capacity);
        }
        if state.tokens >= 1.0 {
            state.tokens -= 1.0;
            true
        } else {
            false
        }
    }

    /// A bucket is SAFE TO EVICT only when it is essentially full at `now`:
    /// i.e. the user is NOT currently being throttled. Re-creating a full
    /// bucket yields an identical full bucket, so dropping it changes nothing.
    /// A depleted (actively-throttling) bucket must NEVER be evicted: dropping
    /// it would re-create a FULL bucket and hand the flooder a fresh burst.
    ///
    /// Computed read-only without mutating `state.last_refill` or `state.tokens`
    /// so an eviction sweep carrying an older `now` snapshot can never rewind a
    /// concurrently updated bucket's refill clock.
    fn evictability(&self, now: Instant) -> (bool, Instant) {
        let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        let elapsed = now.saturating_duration_since(state.last_refill);
        let effective_tokens = if self.refill_per_sec > 0.0 {
            (state.tokens + elapsed.as_secs_f64() * self.refill_per_sec).min(self.capacity)
        } else {
            state.tokens
        };
        let safe = effective_tokens >= self.capacity - 1.0 && effective_tokens >= 1.0;
        (safe, state.last_access)
    }
}

/// Per-user operation + export rate limiter, owned as per-node server state.
///
/// Cheap to clone (`Arc` inside): cloned once into each WS connection's request
/// path and once onto the HTTP export router. All clones share the same
/// underlying maps, so a user's multiple connections share one bucket.
#[derive(Clone)]
pub(crate) struct UserOpRateLimiter {
    inner: Arc<Inner>,
}

struct Inner {
    /// Sustained op rate (tokens/sec) and burst capacity. `op_rate == 0`
    /// disables op rate limiting (every op is admitted).
    op_rate: u64,
    op_burst: u64,
    /// Per-user op token buckets, created lazily on first op from a user.
    op_buckets: crate::util::DecisionDashMap<UserId, TokenBucket>,
    /// Reserved + occupied slots in `op_buckets` (hard ceiling `<= max_tracked_users`).
    op_slots: AtomicUsize,
    /// Serializes op-bucket eviction sweeps and tracks unproductive-sweep cooldown.
    op_sweep: Mutex<SweepState>,
    /// Shared fallback op bucket used when `op_buckets` is saturated.
    overflow_op_bucket: OverflowTokenBucket,
    /// Minimum interval between exports per user; `0` disables export limiting.
    export_min_interval_secs: u64,
    /// Last successful-export instant per user. Created on first export.
    last_export: crate::util::DecisionDashMap<UserId, Instant>,
    /// Reserved + occupied slots in `last_export` (hard ceiling `<= max_tracked_users`).
    export_slots: AtomicUsize,
    /// Serializes export-map eviction sweeps and tracks unproductive-sweep cooldown.
    export_sweep: Mutex<SweepState>,
    /// Shared fallback export record `(last_user, last_time)` used when
    /// `last_export` is saturated. Recording `last_user` lets us carry that
    /// user's cooldown forward if a dedicated slot opens before `min_interval`
    /// elapses.
    overflow_last_export: Mutex<Option<(UserId, Instant)>>,
    /// Hard cap on entries in EACH per-user map. Defaults to
    /// [`MAX_TRACKED_USERS`]; lowered in tests via [`UserOpRateLimiter::with_cap`]
    /// so eviction can be exercised without inserting 100k entries.
    max_tracked_users: usize,
    /// Count of FULL eviction sweeps actually performed (past the cheap
    /// high-water and cooldown early-returns) across both maps.
    sweeps: AtomicU64,
}

impl Inner {
    /// Reclaim idle entries from `op_buckets` down to [`eviction_low_water_mark`]
    /// when the map is at its hard cap.
    ///
    /// Only essentially full buckets are eligible for eviction (see
    /// [`TokenBucket::evictability`]), so an actively-throttling user's bucket
    /// is never reset. If too few buckets are idle to reach the low-water mark,
    /// further sweeps are suppressed for [`UNPRODUCTIVE_SWEEP_COOLDOWN`] and
    /// callers that cannot reserve a per-user slot fall back to the shared
    /// `overflow_op_bucket` instead of growing the map past `max_tracked_users`.
    fn evict_op_buckets_if_needed(&self, now: Instant) {
        let mut sweep_state = match self.op_sweep.try_lock() {
            Ok(guard) => guard,
            Err(TryLockError::WouldBlock) => return,
            Err(TryLockError::Poisoned(p)) => p.into_inner(),
        };
        if self.op_slots.load(Ordering::Acquire) < self.max_tracked_users {
            return;
        }
        if let Some(last) = sweep_state.last_unproductive
            && now.saturating_duration_since(last) < UNPRODUCTIVE_SWEEP_COOLDOWN
        {
            return;
        }
        let lwm = eviction_low_water_mark(self.max_tracked_users);
        let len = self.op_buckets.len();
        if len <= lwm {
            return;
        }

        self.sweeps.fetch_add(1, Ordering::Relaxed);
        let target_removals = len - lwm;
        let mut candidates: Vec<(UserId, Instant)> = self
            .op_buckets
            .iter()
            .filter_map(|entry| {
                let (safe, last_access) = entry.value().evictability(now);
                safe.then(|| (*entry.key(), last_access))
            })
            .collect();
        candidates.sort_by_key(|(_, last_access)| *last_access);

        let mut release_guard = ReleaseSlotsOnDrop {
            slots: &self.op_slots,
            removed: 0,
        };
        for (key, _) in candidates {
            if release_guard.removed >= target_removals {
                break;
            }
            if self
                .op_buckets
                .remove_if(&key, |_, bucket| bucket.evictability(now).0)
                .is_some()
            {
                release_guard.removed += 1;
            }
        }
        let removed = release_guard.removed;
        drop(release_guard);
        if removed < target_removals {
            sweep_state.last_unproductive = Some(now);
            if !sweep_state.warned {
                sweep_state.warned = true;
                tracing::warn!(
                    tracked = self.op_buckets.len(),
                    cap = self.max_tracked_users,
                    removed,
                    target_removals,
                    "per-user op-rate map at cap with too few idle entries to \
                     evict; routing additional users through shared overflow \
                     limiter until active buckets refill"
                );
            }
        } else {
            sweep_state.last_unproductive = None;
        }
    }

    /// Reclaim stale entries from `last_export` down to [`eviction_low_water_mark`]
    /// when the map is at its hard cap. Entries older than `min_interval` are
    /// safe to drop; if too few are stale, arms [`UNPRODUCTIVE_SWEEP_COOLDOWN`]
    /// and additional users share `overflow_last_export`.
    fn evict_last_export_if_needed(&self, now: Instant, min_interval: u64) {
        let mut sweep_state = match self.export_sweep.try_lock() {
            Ok(guard) => guard,
            Err(TryLockError::WouldBlock) => return,
            Err(TryLockError::Poisoned(p)) => p.into_inner(),
        };
        if self.export_slots.load(Ordering::Acquire) < self.max_tracked_users {
            return;
        }
        if let Some(last) = sweep_state.last_unproductive
            && now.saturating_duration_since(last) < UNPRODUCTIVE_SWEEP_COOLDOWN
        {
            return;
        }
        let lwm = eviction_low_water_mark(self.max_tracked_users);
        let len = self.last_export.len();
        if len <= lwm {
            return;
        }

        self.sweeps.fetch_add(1, Ordering::Relaxed);
        let target_removals = len - lwm;
        let min = Duration::from_secs(min_interval);
        let mut candidates: Vec<(UserId, Instant)> = self
            .last_export
            .iter()
            .filter_map(|entry| {
                let last = *entry.value();
                (now.saturating_duration_since(last) >= min).then(|| (*entry.key(), last))
            })
            .collect();
        candidates.sort_by_key(|(_, last)| *last);

        let mut release_guard = ReleaseSlotsOnDrop {
            slots: &self.export_slots,
            removed: 0,
        };
        for (key, _) in candidates {
            if release_guard.removed >= target_removals {
                break;
            }
            if self
                .last_export
                .remove_if(&key, |_, last| now.saturating_duration_since(*last) >= min)
                .is_some()
            {
                release_guard.removed += 1;
            }
        }
        let removed = release_guard.removed;
        drop(release_guard);
        if removed < target_removals {
            sweep_state.last_unproductive = Some(now);
            if !sweep_state.warned {
                sweep_state.warned = true;
                tracing::warn!(
                    tracked = self.last_export.len(),
                    cap = self.max_tracked_users,
                    removed,
                    target_removals,
                    "per-user export-rate map at cap with too few stale entries \
                     to evict; routing additional users through shared overflow \
                     export limiter until intervals expire"
                );
            }
        } else {
            sweep_state.last_unproductive = None;
        }
    }

    /// Coordinate overflow fallback admission with concurrent dedicated-slot
    /// insertion by checking `last_export` while holding `overflow_last_export`
    /// (lock order: `overflow_last_export` -> `last_export` shard).
    fn try_acquire_overflow_export(&self, user: &UserId, now: Instant, min_interval: u64) -> bool {
        let mut guard = self
            .overflow_last_export
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if let Some(mut entry) = self.last_export.get_mut(user) {
            drop(guard);
            let elapsed = now.saturating_duration_since(*entry);
            return if elapsed.as_secs() >= min_interval {
                *entry = now;
                true
            } else {
                false
            };
        }
        match *guard {
            Some((_, last)) if now.saturating_duration_since(last).as_secs() < min_interval => {
                false
            }
            Some(_) | None => {
                *guard = Some((*user, now));
                true
            }
        }
    }
}

impl UserOpRateLimiter {
    /// Build a limiter from operator config. `op_rate == 0` disables op
    /// limiting; `export_min_interval_secs == 0` disables export limiting.
    pub(crate) fn new(op_rate: u64, op_burst: u64, export_min_interval_secs: u64) -> Self {
        Self::with_cap(
            op_rate,
            op_burst,
            export_min_interval_secs,
            MAX_TRACKED_USERS,
        )
    }

    /// Like [`Self::new`] but with an explicit per-map entry cap. Production
    /// always uses [`MAX_TRACKED_USERS`] via `new`; tests use a small cap so the
    /// eviction path is exercised without inserting 100k entries.
    fn with_cap(
        op_rate: u64,
        op_burst: u64,
        export_min_interval_secs: u64,
        max_tracked_users: usize,
    ) -> Self {
        // A 0 burst with a non-zero rate would reject everything (the bucket
        // could never hold a whole token). Clamp burst up to at least 1 so an
        // operator who sets only the rate still gets a working limiter.
        let op_burst = op_burst.max(1);
        Self {
            inner: Arc::new(Inner {
                op_rate,
                op_burst,
                op_buckets: crate::util::compact_decision_dashmap(),
                op_slots: AtomicUsize::new(0),
                op_sweep: Mutex::new(SweepState::default()),
                overflow_op_bucket: OverflowTokenBucket::new(op_burst, op_rate),
                export_min_interval_secs,
                last_export: crate::util::compact_decision_dashmap(),
                export_slots: AtomicUsize::new(0),
                export_sweep: Mutex::new(SweepState::default()),
                overflow_last_export: Mutex::new(None),
                max_tracked_users: max_tracked_users.max(1),
                sweeps: AtomicU64::new(0),
            }),
        }
    }

    /// `true` if op rate limiting is active (non-zero configured rate).
    pub(crate) fn op_limiting_enabled(&self) -> bool {
        self.inner.op_rate > 0
    }

    /// Try to admit one operation for `user`. Returns `true` to allow, `false`
    /// to reject (over-rate). Always allows when op limiting is disabled.
    ///
    /// Concurrency-safe: the per-bucket `Mutex` makes refill+decrement atomic,
    /// so N concurrent calls with only M < N tokens available admit exactly M.
    pub(crate) fn try_acquire_op(&self, user: &UserId) -> bool {
        self.try_acquire_op_at(user, Instant::now())
    }

    /// `try_acquire_op` with an injected clock for deterministic tests.
    pub(crate) fn try_acquire_op_at(&self, user: &UserId, now: Instant) -> bool {
        if self.inner.op_rate == 0 {
            return true;
        }
        // Fast path for already-tracked users: never touches eviction or
        // overflow, so actively-throttled users always keep their own bucket.
        if let Some(bucket) = self.inner.op_buckets.get(user) {
            return bucket.try_acquire(now);
        }
        let reservation =
            match SlotGuard::try_reserve(&self.inner.op_slots, self.inner.max_tracked_users) {
                Some(guard) => Some(guard),
                None => {
                    self.inner.evict_op_buckets_if_needed(now);
                    SlotGuard::try_reserve(&self.inner.op_slots, self.inner.max_tracked_users)
                }
            };
        let Some(reservation) = reservation else {
            // Re-check in case a concurrent call for the same user won a slot
            // while we were checking eviction.
            if let Some(bucket) = self.inner.op_buckets.get(user) {
                return bucket.try_acquire(now);
            }
            return self.inner.overflow_op_bucket.try_acquire(now);
        };
        match self.inner.op_buckets.entry(*user) {
            Entry::Occupied(occ) => {
                drop(reservation);
                occ.get().try_acquire(now)
            }
            Entry::Vacant(vac) => {
                let initial_tokens = self.inner.overflow_op_bucket.current_tokens(now);
                // Do not allocate and pin a non-evictable dedicated slot for a
                // request that would immediately be rejected while overflow is
                // still depleted below 1 token.
                if initial_tokens < 1.0 {
                    drop(reservation);
                    return false;
                }
                let bucket = vac.insert(TokenBucket::new_with_tokens(
                    self.inner.op_burst,
                    self.inner.op_rate,
                    now,
                    initial_tokens,
                ));
                reservation.commit();
                bucket.try_acquire(now)
            }
        }
    }

    /// Try to admit one export for `user`. Returns `true` to allow (and records
    /// the export time), `false` to reject (too soon since the last one).
    /// Always allows when export limiting is disabled.
    pub(crate) fn try_acquire_export(&self, user: &UserId) -> bool {
        self.try_acquire_export_at(user, Instant::now())
    }

    /// `try_acquire_export` with an injected clock for deterministic tests.
    pub(crate) fn try_acquire_export_at(&self, user: &UserId, now: Instant) -> bool {
        let min_interval = self.inner.export_min_interval_secs;
        if min_interval == 0 {
            return true;
        }
        if let Some(mut entry) = self.inner.last_export.get_mut(user) {
            let elapsed = now.saturating_duration_since(*entry);
            return if elapsed.as_secs() >= min_interval {
                *entry = now;
                true
            } else {
                false
            };
        }
        let reservation =
            match SlotGuard::try_reserve(&self.inner.export_slots, self.inner.max_tracked_users) {
                Some(guard) => Some(guard),
                None => {
                    self.inner.evict_last_export_if_needed(now, min_interval);
                    SlotGuard::try_reserve(&self.inner.export_slots, self.inner.max_tracked_users)
                }
            };
        let Some(reservation) = reservation else {
            return self
                .inner
                .try_acquire_overflow_export(user, now, min_interval);
        };
        // Hold `overflow_last_export` before acquiring the `last_export` shard
        // lock (same lock order as `try_acquire_overflow_export`) so concurrent
        // overflow and dedicated-slot calls for the same user cannot both be
        // admitted during saturation recovery.
        let overflow_guard = self
            .inner
            .overflow_last_export
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        match self.inner.last_export.entry(*user) {
            Entry::Occupied(mut occ) => {
                drop(overflow_guard);
                drop(reservation);
                let elapsed = now.saturating_duration_since(*occ.get());
                if elapsed.as_secs() >= min_interval {
                    *occ.get_mut() = now;
                    true
                } else {
                    false
                }
            }
            Entry::Vacant(vac) => {
                let recent_overflow = match *overflow_guard {
                    Some((last_user, last_time))
                        if last_user == *user
                            && now.saturating_duration_since(last_time).as_secs()
                                < min_interval =>
                    {
                        Some(last_time)
                    }
                    Some(_) | None => None,
                };
                if let Some(last_overflow) = recent_overflow {
                    vac.insert(last_overflow);
                    reservation.commit();
                    false
                } else {
                    vac.insert(now);
                    reservation.commit();
                    true
                }
            }
        }
    }

    /// Number of distinct users currently tracked (op buckets). Test-only
    /// visibility into map growth.
    #[cfg(test)]
    pub(crate) fn tracked_op_users(&self) -> usize {
        self.inner.op_buckets.len()
    }

    /// Number of distinct users currently tracked in the export-interval map.
    #[cfg(test)]
    pub(crate) fn tracked_export_users(&self) -> usize {
        self.inner.last_export.len()
    }

    /// Linearizable slot reservation counter for `op_buckets` (test-only).
    #[cfg(test)]
    pub(crate) fn reserved_op_slots(&self) -> usize {
        self.inner.op_slots.load(Ordering::Acquire)
    }

    /// Linearizable slot reservation counter for `last_export` (test-only).
    #[cfg(test)]
    pub(crate) fn reserved_export_slots(&self) -> usize {
        self.inner.export_slots.load(Ordering::Acquire)
    }

    /// Number of full eviction sweeps performed (past the cheap high-water
    /// early-return). The amortization test asserts hysteresis keeps this far
    /// below the number of inserts.
    #[cfg(test)]
    pub(crate) fn sweeps_performed(&self) -> u64 {
        self.inner.sweeps.load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// A snapshot of the configured limits, used only for constructing the limiter
/// from `WebsocketApiConfig`. Keeps the three values bundled so the call sites
/// can't transpose them.
#[derive(Clone, Copy, Debug)]
pub(crate) struct UserOpRateLimitConfig {
    pub op_rate: u64,
    pub op_burst: u64,
    pub export_min_interval_secs: u64,
}

impl UserOpRateLimitConfig {
    pub(crate) fn build(self) -> UserOpRateLimiter {
        UserOpRateLimiter::new(self.op_rate, self.op_burst, self.export_min_interval_secs)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn uid(byte: u8) -> UserId {
        UserId::new([byte; 32])
    }

    #[tokio::test(start_paused = true)]
    async fn under_rate_always_passes() {
        // rate 10/s, burst 50. At ~1 req/sec we never exhaust the bucket.
        let limiter = UserOpRateLimiter::new(10, 50, 0);
        let user = uid(1);
        let mut now = Instant::now();
        for _ in 0..200 {
            assert!(
                limiter.try_acquire_op_at(&user, now),
                "under-rate must pass"
            );
            now += std::time::Duration::from_millis(1000);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn burst_then_reject() {
        // burst = 5: 5 back-to-back ops pass, the 6th (same instant) is rejected.
        let limiter = UserOpRateLimiter::new(10, 5, 0);
        let user = uid(2);
        let now = Instant::now();
        for i in 0..5 {
            assert!(
                limiter.try_acquire_op_at(&user, now),
                "burst op {i} should pass"
            );
        }
        assert!(
            !limiter.try_acquire_op_at(&user, now),
            "op beyond burst capacity must be rejected"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn tokens_refill_over_time() {
        // burst = 5, rate = 10/s. Exhaust the burst, then advance 1s → 10 tokens
        // would refill but cap at burst (5), so 5 more pass and the 6th rejects.
        let limiter = UserOpRateLimiter::new(10, 5, 0);
        let user = uid(3);
        let t0 = Instant::now();
        for _ in 0..5 {
            assert!(limiter.try_acquire_op_at(&user, t0));
        }
        assert!(!limiter.try_acquire_op_at(&user, t0), "burst exhausted");

        // Advance 0.5s → 0.5 * 10 = 5 tokens refilled (== burst cap).
        let t1 = t0 + std::time::Duration::from_millis(500);
        for i in 0..5 {
            assert!(
                limiter.try_acquire_op_at(&user, t1),
                "refilled op {i} should pass"
            );
        }
        assert!(
            !limiter.try_acquire_op_at(&user, t1),
            "refill is capped at burst, so the 6th rejects"
        );

        // Partial refill: advance 0.1s → 1 token.
        let t2 = t1 + std::time::Duration::from_millis(100);
        assert!(limiter.try_acquire_op_at(&user, t2), "1 token refilled");
        assert!(!limiter.try_acquire_op_at(&user, t2), "only 1 refilled");
    }

    #[tokio::test(start_paused = true)]
    async fn disabled_never_limits() {
        // rate 0 disables op limiting: a flood always passes and no buckets
        // are even created.
        let limiter = UserOpRateLimiter::new(0, 50, 0);
        assert!(!limiter.op_limiting_enabled());
        let user = uid(4);
        let now = Instant::now();
        for _ in 0..10_000 {
            assert!(limiter.try_acquire_op_at(&user, now));
        }
        assert_eq!(
            limiter.tracked_op_users(),
            0,
            "disabled limiter must not allocate buckets"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn distinct_users_have_independent_buckets() {
        let limiter = UserOpRateLimiter::new(10, 3, 0);
        let a = uid(10);
        let b = uid(11);
        let now = Instant::now();
        // Exhaust A's burst.
        for _ in 0..3 {
            assert!(limiter.try_acquire_op_at(&a, now));
        }
        assert!(!limiter.try_acquire_op_at(&a, now), "A exhausted");
        // B is untouched — its bucket is full.
        for _ in 0..3 {
            assert!(limiter.try_acquire_op_at(&b, now), "B independent of A");
        }
        assert!(!limiter.try_acquire_op_at(&b, now), "B now exhausted too");
    }

    #[tokio::test(start_paused = true)]
    async fn same_user_shares_one_bucket() {
        // Two "connections" are just two call sites against the same UserId.
        // Combined they share one bucket: 3 total pass, then reject.
        let limiter = UserOpRateLimiter::new(10, 3, 0);
        let user = uid(20);
        let now = Instant::now();
        assert!(limiter.try_acquire_op_at(&user, now)); // conn 1
        assert!(limiter.try_acquire_op_at(&user, now)); // conn 2
        assert!(limiter.try_acquire_op_at(&user, now)); // conn 1
        assert!(
            !limiter.try_acquire_op_at(&user, now),
            "shared bucket: 4th rejected regardless of which connection"
        );
        assert_eq!(limiter.tracked_op_users(), 1, "one bucket for one user");
    }

    /// Concurrency: spawn N threads that hammer the SAME user's bucket at the
    /// same frozen instant; exactly `burst` may be admitted, never more. This
    /// is the over-admit race the per-bucket Mutex must prevent. Uses real
    /// threads (not the paused tokio clock) so the contention is genuine.
    #[test]
    fn concurrent_acquire_admits_at_most_burst() {
        use std::sync::Barrier;
        use std::sync::atomic::{AtomicUsize, Ordering};

        const THREADS: usize = 64;
        const BURST: u64 = 10;

        let limiter = UserOpRateLimiter::new(1_000_000, BURST, 0);
        let user = uid(99);
        // Freeze a single instant so NO refill happens during the race: the
        // only tokens available are the initial `BURST`.
        let now = Instant::now();
        let admitted = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(Barrier::new(THREADS));

        std::thread::scope(|scope| {
            for _ in 0..THREADS {
                let limiter = limiter.clone();
                let admitted = admitted.clone();
                let barrier = barrier.clone();
                scope.spawn(move || {
                    // Line everyone up so the acquires actually overlap.
                    barrier.wait();
                    // Each thread tries several times to maximize contention;
                    // the total admitted across ALL threads must still be BURST.
                    for _ in 0..4 {
                        if limiter.try_acquire_op_at(&user, now) {
                            admitted.fetch_add(1, Ordering::SeqCst);
                        }
                    }
                });
            }
        });

        assert_eq!(
            admitted.load(Ordering::SeqCst),
            BURST as usize,
            "with no refill, exactly `burst` tokens may be admitted across all \
             concurrent threads — more means a check-then-act over-admit race"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn export_min_interval_enforced() {
        // 10s min interval. First export passes; a second within 10s is rejected;
        // after 10s it passes again.
        let limiter = UserOpRateLimiter::new(10, 50, 10);
        let user = uid(30);
        let t0 = Instant::now();
        assert!(
            limiter.try_acquire_export_at(&user, t0),
            "first export passes"
        );
        assert!(
            !limiter.try_acquire_export_at(&user, t0),
            "immediate second export rejected"
        );
        let t_mid = t0 + std::time::Duration::from_secs(9);
        assert!(
            !limiter.try_acquire_export_at(&user, t_mid),
            "9s later still under the 10s interval"
        );
        let t_ok = t0 + std::time::Duration::from_secs(10);
        assert!(
            limiter.try_acquire_export_at(&user, t_ok),
            "10s later export is allowed"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn export_disabled_never_limits() {
        let limiter = UserOpRateLimiter::new(10, 50, 0);
        let user = uid(31);
        let now = Instant::now();
        for _ in 0..100 {
            assert!(
                limiter.try_acquire_export_at(&user, now),
                "export limiting disabled (0): every export passes"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn export_buckets_are_per_user() {
        let limiter = UserOpRateLimiter::new(10, 50, 10);
        let a = uid(40);
        let b = uid(41);
        let now = Instant::now();
        assert!(limiter.try_acquire_export_at(&a, now));
        assert!(!limiter.try_acquire_export_at(&a, now), "A throttled");
        assert!(
            limiter.try_acquire_export_at(&b, now),
            "B's export interval is independent of A's"
        );
    }

    /// `op_burst = 0` with a non-zero rate must NOT become a deny-all: it is
    /// clamped up to 1 so the first op of a fresh user still passes.
    #[tokio::test(start_paused = true)]
    async fn op_burst_zero_is_clamped_to_one() {
        let limiter = UserOpRateLimiter::new(10, 0, 0);
        let user = uid(50);
        let now = Instant::now();
        assert!(
            limiter.try_acquire_op_at(&user, now),
            "burst 0 must be clamped to 1 — first op passes, not deny-all"
        );
        assert!(
            !limiter.try_acquire_op_at(&user, now),
            "with clamped burst=1 the second same-instant op is rejected"
        );
    }

    /// Export interval uses whole-second granularity (`as_secs()`): 9.5s after
    /// an export is still under a 10s interval and must be rejected.
    #[tokio::test(start_paused = true)]
    async fn export_sub_second_boundary_still_rejects() {
        let limiter = UserOpRateLimiter::new(10, 50, 10);
        let user = uid(51);
        let t0 = Instant::now();
        assert!(limiter.try_acquire_export_at(&user, t0), "first export");
        let t_95 = t0 + std::time::Duration::from_millis(9_500);
        assert!(
            !limiter.try_acquire_export_at(&user, t_95),
            "9.5s < 10s interval → still rejected"
        );
        let t_10 = t0 + std::time::Duration::from_millis(10_000);
        assert!(
            limiter.try_acquire_export_at(&user, t_10),
            "exactly 10s → allowed"
        );
    }

    /// Map bound: admitting ops from many more distinct users than the cap keeps
    /// the op-bucket map at or below the cap. The evicted users are the IDLE
    /// (full) ones — so this also asserts that re-touching an old user works.
    #[tokio::test(start_paused = true)]
    async fn op_bucket_map_is_bounded() {
        // cap = 4, big burst so each user's single op leaves the bucket "full"
        // (essentially full → safe to evict). Advance time between users so
        // last_access strictly orders them for LRU.
        let limiter = UserOpRateLimiter::with_cap(1000, 1000, 0, 4);
        let mut now = Instant::now();
        for i in 0..50u8 {
            let user = uid(i);
            assert!(limiter.try_acquire_op_at(&user, now));
            now += std::time::Duration::from_millis(10);
            assert!(
                limiter.tracked_op_users() <= 4,
                "op-bucket map must never exceed the cap (was {} after user {i})",
                limiter.tracked_op_users()
            );
        }
    }

    /// Eviction MUST NOT reset an actively-throttling (depleted) bucket. With a
    /// tiny cap, a flooding user whose bucket is empty stays throttled even as
    /// many other distinct users arrive and force eviction scans — the evictor
    /// only drops the OTHER users' full/idle buckets, never the flooder's.
    #[tokio::test(start_paused = true)]
    async fn eviction_never_resets_active_flooder() {
        // cap = 2, burst = 3, rate tiny so refill is negligible over the test.
        let limiter = UserOpRateLimiter::with_cap(1, 3, 0, 2);
        let flooder = uid(200);
        let t0 = Instant::now();
        // Exhaust the flooder's bucket (burst 3), then confirm it's throttled.
        assert!(limiter.try_acquire_op_at(&flooder, t0));
        assert!(limiter.try_acquire_op_at(&flooder, t0));
        assert!(limiter.try_acquire_op_at(&flooder, t0));
        assert!(
            !limiter.try_acquire_op_at(&flooder, t0),
            "flooder is now depleted/throttled"
        );

        // Now a parade of OTHER users arrives, each forcing an eviction scan.
        // Their full buckets get evicted; the flooder's depleted bucket must not.
        let mut now = t0;
        for i in 0..40u8 {
            now += std::time::Duration::from_millis(1);
            let other = uid(i); // i never equals 200
            assert!(limiter.try_acquire_op_at(&other, now));
        }

        // The flooder, if its bucket had been evicted+recreated, would be FULL
        // again and admit. It must still be throttled (bucket preserved). Use a
        // time barely advanced so refill (rate=1/s) hasn't yielded a token.
        let t_check = now + std::time::Duration::from_millis(1);
        assert!(
            !limiter.try_acquire_op_at(&flooder, t_check),
            "eviction must NOT have reset the active flooder's depleted bucket"
        );
    }

    /// burst == 1 boundary (round-4 finding): at capacity == 1, a DEPLETED
    /// bucket has tokens == 0.0, and `tokens >= capacity - 1.0` is `0.0 >= 0.0`
    /// == true — so without the extra `tokens >= 1.0` clause in `evictability`,
    /// an actively-throttling burst==1 flooder would be classified evictable,
    /// dropped, and lazily recreated FULL → limit bypass. This test pins the fix:
    /// a depleted cap=1/burst=1 flooder stays throttled across other-user sweeps.
    ///
    /// All events share ONE frozen instant so the flooder sits at EXACTLY
    /// tokens == 0.0 (no refill) — the precise boundary the bug hit. Before the
    /// fix this FAILS (flooder evicted+recreated full → final acquire returns
    /// true); after the fix it PASSES.
    #[tokio::test(start_paused = true)]
    async fn eviction_never_resets_active_flooder_burst_one() {
        // cap = 2, burst = 1, rate 1/s (must be > 0 to enable op limiting).
        let limiter = UserOpRateLimiter::with_cap(1, 1, 0, 2);
        let flooder = uid(200);
        let t0 = Instant::now();
        // Spend the single burst token, then confirm throttled (tokens now 0.0).
        assert!(limiter.try_acquire_op_at(&flooder, t0));
        assert!(
            !limiter.try_acquire_op_at(&flooder, t0),
            "burst==1 flooder is now depleted/throttled (tokens == 0.0)"
        );

        // Parade of other users at the SAME instant t0 -> zero refill, so the
        // flooder stays at exactly tokens == 0.0 throughout the eviction sweep.
        // With cap=2 and burst=1, `other(0)` fills the second map slot (and
        // depletes its own bucket to 0.0), `other(1)` triggers one unproductive
        // sweep and spends the single overflow token, and `other(2..40)` are
        // rejected by the exhausted overflow bucket without growing the map.
        for i in 0..40u8 {
            let other = uid(i); // never 200
            let admitted = limiter.try_acquire_op_at(&other, t0);
            if i < 2 {
                assert!(admitted, "user {i} should pass (slot 2 or overflow burst)");
            } else {
                assert!(
                    !admitted,
                    "user {i} should be throttled by exhausted overflow bucket"
                );
            }
            assert!(
                limiter.tracked_op_users() <= 2,
                "map must stay within hard cap 2 (was {})",
                limiter.tracked_op_users()
            );
        }
        assert!(
            limiter.sweeps_performed() <= 1,
            "unproductive sweep cooldown must prevent per-token rescanning (sweeps={})",
            limiter.sweeps_performed()
        );

        // Still at t0 -> no refill possible. If the depleted bucket had been
        // evicted+recreated it would now be FULL and admit. It must stay throttled.
        assert!(
            !limiter.try_acquire_op_at(&flooder, t0),
            "burst==1: eviction must NOT have reset the depleted flooder's bucket"
        );
    }

    /// Export map is bounded the same way: stale (older than the interval)
    /// entries are evicted, keeping the map at or below the cap.
    #[tokio::test(start_paused = true)]
    async fn export_map_is_bounded() {
        // cap = 3, interval = 1s. Advance > interval between users so prior
        // entries are stale (safe to evict).
        let limiter = UserOpRateLimiter::with_cap(10, 50, 1, 3);
        let mut now = Instant::now();
        for i in 0..30u8 {
            let user = uid(i);
            assert!(limiter.try_acquire_export_at(&user, now));
            now += std::time::Duration::from_millis(1100); // > 1s interval
            assert!(
                limiter.tracked_export_users() <= 3,
                "export map must never exceed the cap (was {} after user {i})",
                limiter.tracked_export_users()
            );
        }
    }

    /// A 32-byte UserId from a u32, so amortization tests can mint >256 users.
    fn uid32(n: u32) -> UserId {
        let mut b = [0u8; 32];
        b[..4].copy_from_slice(&n.to_le_bytes());
        UserId::new(b)
    }

    /// AMORTIZATION (review round 3): a sustained churn of fresh tokens at the
    /// cap must NOT trigger a full O(n) eviction sweep on every insert. With the
    /// low-water-mark hysteresis, one sweep frees ≈cap/10 slots, so sweeps occur
    /// at most ~once per cap/10 inserts. Here cap=100 (LWM=90, headroom 10) and
    /// we churn 2000 fresh users: without hysteresis that would be ~1900 sweeps
    /// (one per insert past cap); with it, ~(2000-100)/10 ≈ 190. We assert a
    /// generous bound well below the per-insert figure, AND that the map stays
    /// bounded throughout.
    #[tokio::test(start_paused = true)]
    async fn eviction_is_amortized_under_token_churn() {
        let cap = 100;
        let limiter = UserOpRateLimiter::with_cap(1000, 1000, 0, cap);
        let mut now = Instant::now();
        let inserts = 2000u32;
        for i in 0..inserts {
            let user = uid32(i);
            assert!(limiter.try_acquire_op_at(&user, now));
            now += std::time::Duration::from_millis(1);
            assert!(
                limiter.tracked_op_users() <= cap,
                "map must stay bounded (<= cap) during churn; was {} at insert {i}",
                limiter.tracked_op_users()
            );
        }
        let sweeps = limiter.sweeps_performed();
        // Per-insert sweeping would be ~inserts - cap ≈ 1900. Hysteresis caps it
        // near (inserts - cap) / (cap/10) ≈ 190. Assert comfortably below the
        // per-insert figure to prove amortization without pinning exact math.
        assert!(
            sweeps <= 400,
            "hysteresis must bound sweeps far below per-insert ({sweeps} sweeps \
             over {inserts} inserts; per-insert would be ~1900)"
        );
    }

    /// Saturated op_buckets (all tracked users actively spending >= 2 ops so
    /// none are evictable): fresh tokens must NOT grow the map past `cap` or
    /// trigger an O(n) sweep per request. Additional users share the overflow
    /// bucket while existing tracked users stay isolated.
    #[tokio::test(start_paused = true)]
    async fn saturated_op_buckets_stay_hard_capped_and_bound_sweeps() {
        let cap = 16usize;
        let burst = 10u64;
        let limiter = UserOpRateLimiter::with_cap(10, burst, 0, cap);
        let t0 = Instant::now();

        // Fill all `cap` slots with non-evictable buckets (2 ops spent => 8 < 9).
        for i in 0..cap as u32 {
            let user = uid32(i);
            assert!(limiter.try_acquire_op_at(&user, t0));
            assert!(limiter.try_acquire_op_at(&user, t0));
        }
        assert_eq!(limiter.tracked_op_users(), cap);

        // Churn 500 distinct fresh tokens at t0.
        let mut overflow_admitted = 0u64;
        for i in (cap as u32)..(cap as u32 + 500) {
            let fresh = uid32(i);
            if limiter.try_acquire_op_at(&fresh, t0) {
                overflow_admitted += 1;
            }
            assert!(
                limiter.tracked_op_users() <= cap,
                "op_buckets exceeded hard cap: {} > {cap}",
                limiter.tracked_op_users()
            );
        }

        assert!(
            limiter.sweeps_performed() <= 2,
            "saturated op_buckets must not sweep on every fresh token (sweeps={})",
            limiter.sweeps_performed()
        );
        assert_eq!(
            overflow_admitted, burst,
            "shared overflow op bucket must admit exactly `burst` ops at t0"
        );
    }

    /// Saturated last_export (all tracked users exported within `min_interval`
    /// so none are stale): fresh tokens must NOT grow `last_export` past `cap`
    /// or sweep on every request, and overflow exports share one interval.
    #[tokio::test(start_paused = true)]
    async fn saturated_export_map_stays_hard_capped_and_bounds_sweeps() {
        let cap = 16usize;
        let limiter = UserOpRateLimiter::with_cap(10, 50, 10, cap);
        let t0 = Instant::now();

        for i in 0..cap as u32 {
            let user = uid32(i);
            assert!(limiter.try_acquire_export_at(&user, t0));
        }
        assert_eq!(limiter.tracked_export_users(), cap);

        let mut overflow_admitted = 0u64;
        for i in (cap as u32)..(cap as u32 + 500) {
            let fresh = uid32(i);
            if limiter.try_acquire_export_at(&fresh, t0) {
                overflow_admitted += 1;
            }
            assert!(
                limiter.tracked_export_users() <= cap,
                "last_export exceeded hard cap: {} > {cap}",
                limiter.tracked_export_users()
            );
        }

        assert!(
            limiter.sweeps_performed() <= 2,
            "saturated last_export must not sweep on every fresh token (sweeps={})",
            limiter.sweeps_performed()
        );
        assert_eq!(
            overflow_admitted, 1,
            "shared overflow export limiter must admit at most 1 export per interval at t0"
        );
    }

    /// Near-saturated op_buckets (`cap - 1` non-evictable entries plus 1
    /// rotating idle slot): an adversary rotating single-op tokens through the
    /// remaining slot must NOT trigger a full O(n) scan on every request.
    #[tokio::test(start_paused = true)]
    async fn near_saturated_op_buckets_cannot_trigger_per_request_sweeps() {
        let cap = 20usize; // LWM = 18
        let limiter = UserOpRateLimiter::with_cap(10, 10, 0, cap);
        let t0 = Instant::now();

        // Pin cap - 1 entries as non-evictable (2 ops each).
        for i in 0..(cap as u32 - 1) {
            let user = uid32(i);
            assert!(limiter.try_acquire_op_at(&user, t0));
            assert!(limiter.try_acquire_op_at(&user, t0));
        }

        // Rotate 500 fresh single-op tokens through the last slot at t0.
        for i in (cap as u32)..(cap as u32 + 500) {
            let fresh = uid32(i);
            let _ = limiter.try_acquire_op_at(&fresh, t0);
            assert!(
                limiter.tracked_op_users() <= cap,
                "op_buckets exceeded hard cap: {} > {cap}",
                limiter.tracked_op_users()
            );
        }

        assert!(
            limiter.sweeps_performed() <= 2,
            "near-saturated op_buckets must arm cooldown instead of sweeping per token (sweeps={})",
            limiter.sweeps_performed()
        );
    }

    /// Saturated op_buckets recover once cooldown elapses and existing buckets
    /// refill: idle entries are evicted and fresh users regain dedicated slots.
    #[tokio::test(start_paused = true)]
    async fn saturated_op_buckets_recover_after_cooldown_and_refill() {
        let cap = 4usize;
        let limiter = UserOpRateLimiter::with_cap(10, 5, 0, cap);
        let t0 = Instant::now();

        for i in 0..cap as u32 {
            let user = uid32(i);
            assert!(limiter.try_acquire_op_at(&user, t0));
            assert!(limiter.try_acquire_op_at(&user, t0));
        }

        // Saturate overflow bucket at t0 (burst = 5).
        for i in 100..105u32 {
            assert!(limiter.try_acquire_op_at(&uid32(i), t0));
        }
        assert!(
            !limiter.try_acquire_op_at(&uid32(106), t0),
            "overflow bucket exhausted at t0"
        );

        // Existing tracked users remain isolated and still have their remaining
        // 3 tokens at t0 even while overflow is exhausted.
        let tracked0 = uid32(0);
        for _ in 0..3 {
            assert!(
                limiter.try_acquire_op_at(&tracked0, t0),
                "tracked user must keep its own bucket while overflow is exhausted"
            );
        }
        assert!(!limiter.try_acquire_op_at(&tracked0, t0));

        // Advance past UNPRODUCTIVE_SWEEP_COOLDOWN (1s) so all tracked buckets
        // refill (1s * 10/s = 10 >= 5) and become evictable again. Verify two
        // distinct fresh users EACH get a full 5-token burst at t1 (10 ops
        // total, which a single 5-token overflow bucket cannot satisfy), and
        // confirm a new sweep ran after cooldown elapsed.
        let sweeps_before_recovery = limiter.sweeps_performed();
        let t1 = t0 + UNPRODUCTIVE_SWEEP_COOLDOWN;
        let recovered_a = uid32(500);
        let recovered_b = uid32(501);
        for _ in 0..5 {
            assert!(
                limiter.try_acquire_op_at(&recovered_a, t1),
                "recovered user A must receive its own full 5-token burst"
            );
        }
        assert!(!limiter.try_acquire_op_at(&recovered_a, t1));
        for _ in 0..5 {
            assert!(
                limiter.try_acquire_op_at(&recovered_b, t1),
                "recovered user B must also receive its own full 5-token burst"
            );
        }
        assert!(!limiter.try_acquire_op_at(&recovered_b, t1));
        assert!(
            limiter.sweeps_performed() > sweeps_before_recovery,
            "post-cooldown sweep must have executed to reclaim refilled entries"
        );
        assert_eq!(limiter.tracked_op_users(), cap);
    }

    /// Saturated export map recovers after cooldown and interval expiry.
    #[tokio::test(start_paused = true)]
    async fn saturated_export_map_recovers_after_cooldown_and_expiry() {
        let cap = 4usize;
        let limiter = UserOpRateLimiter::with_cap(10, 50, 10, cap);
        let t0 = Instant::now();

        for i in 0..cap as u32 {
            assert!(limiter.try_acquire_export_at(&uid32(i), t0));
        }
        // First overflow user passes at t0; second is rejected.
        assert!(limiter.try_acquire_export_at(&uid32(100), t0));
        assert!(!limiter.try_acquire_export_at(&uid32(101), t0));

        // Advance past the 10s export interval (which also clears the 1s sweep
        // cooldown): tracked entries become stale and are evicted on demand,
        // letting multiple distinct fresh users pass at t1 (impossible via a
        // single overflow export slot).
        let sweeps_before = limiter.sweeps_performed();
        let t1 = t0 + Duration::from_secs(10);
        assert!(limiter.try_acquire_export_at(&uid32(200), t1));
        assert!(limiter.try_acquire_export_at(&uid32(201), t1));
        assert!(limiter.sweeps_performed() > sweeps_before);
        assert!(limiter.tracked_export_users() <= cap);
    }

    /// Overflow-to-dedicated transition must preserve an export user's
    /// remaining cooldown (Codex review finding): if user B exported via
    /// overflow at t=9, and user A's slot becomes evictable at t=10, user B
    /// moving into that dedicated slot must still be rejected until t=19.
    #[tokio::test(start_paused = true)]
    async fn overflow_export_cooldown_survives_promotion_to_dedicated_slot() {
        let limiter = UserOpRateLimiter::with_cap(10, 50, 10, 1);
        let user_a = uid32(1);
        let user_b = uid32(2);
        let t0 = Instant::now();

        assert!(limiter.try_acquire_export_at(&user_a, t0));
        // At t=9, user A is still within its 10s interval (un-evictable), so
        // user B exports through the overflow limiter.
        let t9 = t0 + Duration::from_secs(9);
        assert!(limiter.try_acquire_export_at(&user_b, t9));

        // At t=10, user A's entry is stale (10s elapsed) and sweep cooldown
        // (1s since t9) has elapsed: user A is evicted and user B gets the
        // dedicated slot, but B exported only 1s ago and must be rejected.
        let t10 = t0 + Duration::from_secs(10);
        assert!(
            !limiter.try_acquire_export_at(&user_b, t10),
            "user B exported at t=9 via overflow and must remain throttled at t=10"
        );
        // At t=19 (10s after t=9), user B is allowed again.
        let t19 = t9 + Duration::from_secs(10);
        assert!(
            limiter.try_acquire_export_at(&user_b, t19),
            "user B should be admitted once 10s have elapsed since its t=9 export"
        );
    }

    /// Overflow-to-dedicated op promotion must preserve spent tokens while
    /// `overflow_op_bucket` is still depleted (Codex R2 finding): with cap=1,
    /// rate=1/s, burst=2, user A drains at t=0 and user B drains overflow at
    /// t=0.9. At t=1.9, user A becomes evictable (1.9 >= 1.0) and cooldown
    /// elapses, so user B is promoted to a dedicated slot; B must receive only
    /// the 1 token earned since t=0.9, NOT a fresh 2-token burst.
    #[tokio::test(start_paused = true)]
    async fn overflow_op_promotion_preserves_spent_tokens() {
        let limiter = UserOpRateLimiter::with_cap(1, 2, 0, 1);
        let user_a = uid32(1);
        let user_b = uid32(2);
        let t0 = Instant::now();

        // Drain incumbent A (burst = 2) at t=0.
        assert!(limiter.try_acquire_op_at(&user_a, t0));
        assert!(limiter.try_acquire_op_at(&user_a, t0));
        assert!(!limiter.try_acquire_op_at(&user_a, t0));

        // At t=0.9, A has 0.9 < 1.0 tokens (non-evictable), so B drains the
        // shared overflow bucket (2 tokens).
        let t09 = t0 + Duration::from_millis(900);
        assert!(limiter.try_acquire_op_at(&user_b, t09));
        assert!(limiter.try_acquire_op_at(&user_b, t09));
        assert!(!limiter.try_acquire_op_at(&user_b, t09));

        // At t=1.9, A has refilled 1.9 >= 1.0 (evictable) and sweep cooldown
        // (1s since t09) has elapsed: B gets promoted, inheriting the 1.0
        // refilled overflow token rather than a fresh 2-token burst.
        let t19 = t09 + Duration::from_secs(1);
        assert!(
            limiter.try_acquire_op_at(&user_b, t19),
            "promoted user B earned 1 token since t=0.9"
        );
        assert!(
            !limiter.try_acquire_op_at(&user_b, t19),
            "promotion must not grant user B a second burst token at t=1.9"
        );
    }

    /// Promotion while `overflow_op_bucket` has `< 1.0` tokens must reject
    /// WITHOUT inserting and pinning a depleted bucket in `op_buckets`.
    #[tokio::test(start_paused = true)]
    async fn rejected_promotion_while_overflow_depleted_does_not_pin_slot() {
        let limiter = UserOpRateLimiter::with_cap(1, 10, 0, 1);
        let user_a = uid32(1);
        let user_b = uid32(2);
        let user_c = uid32(3);
        let t0 = Instant::now();

        // A spends 3 ops -> tokens=7.0, needs 2.0s to reach 9.0 (evictable at t=2.0).
        for _ in 0..3 {
            assert!(limiter.try_acquire_op_at(&user_a, t0));
        }
        // At t=0.0, drain overflow (10 ops) -> unproductive sweep #1, cooldown until t=1.0.
        for _ in 0..10 {
            assert!(limiter.try_acquire_op_at(&user_b, t0));
        }
        // At t=1.5, A is still non-evictable (8.5 < 9.0) -> unproductive sweep #2,
        // cooldown until t=2.5; overflow refills 1.5 tokens, spends 1 (0.5 left).
        let t15 = t0 + Duration::from_millis(1500);
        assert!(limiter.try_acquire_op_at(&user_b, t15));
        // At t=2.4 (still in cooldown ending at t=2.5), overflow has 0.5 + 0.9 = 1.4
        // tokens -> B spends 1 token, leaving 0.4 tokens.
        let t24 = t0 + Duration::from_millis(2400);
        assert!(limiter.try_acquire_op_at(&user_b, t24));
        // At t=2.5, cooldown has elapsed, A is evictable (9.5 >= 9.0) and gets
        // evicted, and overflow has only 0.4 + 0.1 = 0.5 < 1.0 tokens.
        // C must be rejected WITHOUT pinning a slot in `op_buckets`.
        let t25 = t0 + Duration::from_millis(2500);
        assert!(
            !limiter.try_acquire_op_at(&user_c, t25),
            "C must be rejected while overflow has only 0.5 < 1.0 tokens"
        );
        assert_eq!(
            limiter.tracked_op_users(),
            0,
            "rejected promotion must not insert and pin a depleted bucket in op_buckets"
        );
        assert_eq!(
            limiter.reserved_op_slots(),
            0,
            "rejected promotion must release its slot reservation"
        );
    }

    /// Stale `now` timestamps (e.g., a concurrent caller or eviction sweep
    /// carrying an older `Instant::now()` snapshot) must never rewind
    /// `last_refill` backwards and grant unearned tokens.
    #[tokio::test(start_paused = true)]
    async fn stale_timestamp_never_rewinds_last_refill() {
        let limiter = UserOpRateLimiter::with_cap(10, 2, 0, 2);
        let user = uid32(1);
        let t0 = Instant::now();
        let t10 = t0 + Duration::from_secs(10);

        // Drain the bucket at t10.
        assert!(limiter.try_acquire_op_at(&user, t10));
        assert!(limiter.try_acquire_op_at(&user, t10));
        assert!(!limiter.try_acquire_op_at(&user, t10));

        // A stale call carrying t0 must be rejected AND must not rewind
        // `last_refill` from t10 back to t0.
        assert!(!limiter.try_acquire_op_at(&user, t0));

        // Checking again at t10 + 10ms (0.1 tokens refilled < 1.0) must still
        // reject; if `last_refill` had rewound to t0, 10s of phantom refill
        // would have refilled the entire bucket.
        assert!(
            !limiter.try_acquire_op_at(&user, t10 + Duration::from_millis(10)),
            "stale timestamp must not have rewound last_refill to grant phantom tokens"
        );
    }

    /// Overflow op bucket refills over time and overflow export interval resets
    /// after `min_interval` even while the primary maps remain saturated.
    #[tokio::test(start_paused = true)]
    async fn overflow_limiters_refill_and_reset_while_primary_maps_stay_saturated() {
        // cap=0 is clamped to 1.
        let limiter = UserOpRateLimiter::with_cap(10, 2, 10, 0);
        let pinned = uid32(1);
        let t0 = Instant::now();

        // Keep slot 1 permanently depleted/fresh across t0 and t10.
        assert!(limiter.try_acquire_op_at(&pinned, t0));
        assert!(limiter.try_acquire_op_at(&pinned, t0));
        assert!(limiter.try_acquire_export_at(&pinned, t0));
        assert_eq!(limiter.tracked_op_users(), 1);
        assert_eq!(limiter.tracked_export_users(), 1);

        // Exhaust overflow op bucket (burst 2) and overflow export at t0.
        assert!(limiter.try_acquire_op_at(&uid32(10), t0));
        assert!(limiter.try_acquire_op_at(&uid32(11), t0));
        assert!(!limiter.try_acquire_op_at(&uid32(12), t0));
        assert!(limiter.try_acquire_export_at(&uid32(10), t0));
        assert!(!limiter.try_acquire_export_at(&uid32(11), t0));

        // At t0 + 100ms, pinned is still non-evictable (1 token < 2 - 1? At
        // burst=2, tokens=1.0 == capacity-1.0, so spend 1 op on pinned first
        // to keep it at 0.0) while overflow op bucket refills 1 token.
        let t_op = t0 + Duration::from_millis(100);
        assert!(limiter.try_acquire_op_at(&pinned, t_op)); // drains pinned back to 0.0
        assert!(limiter.try_acquire_op_at(&uid32(20), t_op));
        assert!(!limiter.try_acquire_op_at(&uid32(21), t_op));
        assert_eq!(limiter.tracked_op_users(), 1);

        // At t0 + 10s, refresh pinned's export FIRST so last_export remains
        // saturated, then verify overflow_last_export admits 1 fresh export.
        let t_exp = t0 + Duration::from_secs(10);
        assert!(limiter.try_acquire_export_at(&pinned, t_exp));
        assert!(limiter.try_acquire_export_at(&uid32(30), t_exp));
        assert!(!limiter.try_acquire_export_at(&uid32(31), t_exp));
        assert_eq!(limiter.tracked_export_users(), 1);
    }

    /// Concurrency: 32 threads flooding distinct fresh users simultaneously at
    /// a tiny cap must never push either per-user map above `max_tracked_users`.
    #[test]
    fn concurrent_distinct_user_flood_respects_hard_cap() {
        use std::sync::Barrier;

        const THREADS: usize = 32;
        const CAP: usize = 8;
        const PER_THREAD: u32 = 64;

        let limiter = UserOpRateLimiter::with_cap(10, 5, 10, CAP);
        let now = Instant::now();
        let barrier = Arc::new(Barrier::new(THREADS));

        std::thread::scope(|scope| {
            for t in 0..THREADS as u32 {
                let limiter = limiter.clone();
                let barrier = barrier.clone();
                scope.spawn(move || {
                    barrier.wait();
                    for i in 0..PER_THREAD {
                        let user = uid32(t * 1000 + i);
                        let _ = limiter.try_acquire_op_at(&user, now);
                        let _ = limiter.try_acquire_op_at(&user, now);
                        let _ = limiter.try_acquire_export_at(&user, now);
                        // Assert linearizable atomic slot counters inside the
                        // concurrent loop (`DashMap::len()` is non-linearizable
                        // during concurrent cross-shard remove+insert); exact
                        // map sizes are checked after all threads join below.
                        assert!(
                            limiter.reserved_op_slots() <= CAP,
                            "op_slots exceeded cap under concurrency: {} > {CAP}",
                            limiter.reserved_op_slots()
                        );
                        assert!(
                            limiter.reserved_export_slots() <= CAP,
                            "export_slots exceeded cap under concurrency: {} > {CAP}",
                            limiter.reserved_export_slots()
                        );
                    }
                });
            }
        });

        assert!(limiter.tracked_op_users() <= CAP);
        assert!(limiter.tracked_export_users() <= CAP);
    }
}
