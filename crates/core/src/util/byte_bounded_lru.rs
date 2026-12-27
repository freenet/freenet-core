//! A count-capped LRU cache with a hard total-byte backstop.
//!
//! Extracted verbatim from `contract::executor` (where #4804 built it) so the
//! interest manager's delta cache can reuse the same primitive instead of
//! growing a second copy of the same accounting (#4805). The executor's use is
//! unchanged; see [`crate::contract::executor`]'s cache-sizing comment for how
//! that caller derives its count target and byte budget.
//!
//! The values these caches hold (`StateSummary` / `StateDelta`) are
//! CONTRACT-CONTROLLED and variable-size, so a count cap alone cannot bound RAM
//! — the "per-key collections influenced by external actors MUST be
//! size-bounded" amplification rule (#4565 OOM class). Every caller therefore
//! pairs a count target (coverage) with a byte budget (safety).

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use lru::LruCache;

/// Per-entry structural-overhead allowance (bytes) added to every value's
/// payload length when accounting for the byte budget.
///
/// Two jobs:
///   - It covers the real per-entry overhead the payload length ignores — the key
///     (`ContractKey` / `(ContractKey, u64, u64)`), the `LruCache` node's
///     prev/next pointers and boxed entry, and the map slot (~100-250 B combined).
///     Adding it on TOP of the payload makes the counted total a genuine upper
///     bound on retained RAM, so the byte budget is a true hard cap (not the
///     ~1.5x-of-budget story an un-floored weigher would give).
///   - It floors each entry's weight so even EMPTY values still count. A contract
///     legitimately returns an empty delta once a peer is current; without a
///     floor an unbounded stream of distinct zero-weight keys would never be
///     evicted and the entry count (with its uncounted overhead) would grow
///     without bound — the #4565 OOM class this budget exists to close (same
///     failure the closed PR #4794 fixed with its delta-cache floor). With the
///     floor the entry COUNT is capped at `byte_budget / CACHE_ENTRY_OVERHEAD_BYTES`.
pub(crate) const CACHE_ENTRY_OVERHEAD_BYTES: usize = 512;

/// Node-wide occupancy gauges that one or more [`ByteBoundedLruCache`]s publish
/// into, so the cache's real footprint is observable in production telemetry.
///
/// Every attached cache adds its contribution (entries, counted bytes, byte
/// budget) on attach and on every mutation, and REMOVES it on drop, so the
/// gauges always equal the sum over the caches currently alive. That makes them
/// correct whether a node holds one shared cache or several per-executor ones,
/// and keeps a replaced/dropped cache from leaving a phantom contribution.
///
/// The two eviction counters are monotonic lifetime totals, split by WHICH
/// bound forced the eviction, so an operator can tell the COUNT cap (`count_cap`
/// entries — coverage target) binding from the BYTE budget binding. Replacing a
/// key's value is not an eviction, and neither is refusing an oversized value (it
/// was never cached).
#[derive(Debug, Default)]
pub(crate) struct ByteLruGauges {
    entries: AtomicU64,
    bytes: AtomicU64,
    budget_bytes: AtomicU64,
    count_cap: AtomicU64,
    count_cap_evictions: AtomicU64,
    byte_budget_evictions: AtomicU64,
}

/// Point-in-time read of [`ByteLruGauges`]. The loads are independent, so a
/// read racing a put can be off by one entry; fine for a 5-minute gauge.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ByteLruGaugeSnapshot {
    pub entries: u64,
    pub bytes: u64,
    pub budget_bytes: u64,
    pub count_cap: u64,
    pub count_cap_evictions_total: u64,
    pub byte_budget_evictions_total: u64,
}

impl ByteLruGauges {
    pub(crate) fn snapshot(&self) -> ByteLruGaugeSnapshot {
        ByteLruGaugeSnapshot {
            entries: self.entries.load(Ordering::Relaxed),
            bytes: self.bytes.load(Ordering::Relaxed),
            budget_bytes: self.budget_bytes.load(Ordering::Relaxed),
            count_cap: self.count_cap.load(Ordering::Relaxed),
            count_cap_evictions_total: self.count_cap_evictions.load(Ordering::Relaxed),
            byte_budget_evictions_total: self.byte_budget_evictions.load(Ordering::Relaxed),
        }
    }

    /// Apply a signed change to a gauge. `fetch_sub` on a `u64` would wrap if a
    /// caller ever subtracted more than it added; the contributions here are
    /// exact (each cache removes only what it added), so this cannot underflow,
    /// but `saturating` keeps a future accounting slip from emitting 2^64.
    fn adjust(gauge: &AtomicU64, before: usize, after: usize) {
        if after >= before {
            gauge.fetch_add((after - before) as u64, Ordering::Relaxed);
        } else {
            let dec = (before - after) as u64;
            let mut current = gauge.load(Ordering::Relaxed);
            while let Err(actual) = gauge.compare_exchange_weak(
                current,
                current.saturating_sub(dec),
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                current = actual;
            }
        }
    }
}

/// A count-capped LRU cache with a hard total-byte backstop.
///
/// Wraps [`lru::LruCache`] with running byte accounting so eviction is driven by
/// EITHER bound, whichever binds first:
///
///   - the LRU's own COUNT cap (`inner.cap()`, which the caller sets for
///     coverage and may raise via [`Self::grow`] — the executor grows it to the
///     live hosted count; the interest manager leaves it at its fixed target),
///     and
///   - a fixed BYTE budget (`byte_budget`): after every insert, LRU entries are
///     popped until `total_bytes <= byte_budget`.
///
/// The values every caller stores (`StateSummary` / `StateDelta`) are
/// contract-controlled and variable-size, so the count cap ALONE cannot bound
/// RAM and the byte budget ALONE would make coverage a contract-size
/// assumption. Both together: small digests → count binds (coverage); large
/// values → bytes bind (safety). For how each caller derives its two numbers
/// see the cache-sizing comment in [`crate::contract::executor`] and the
/// delta-cache byte-backstop comment in [`crate::ring::interest`].
///
/// A single value whose accounted weight alone exceeds the whole budget is NOT
/// cached: [`Self::put`] returns early without inserting it. The values are
/// contract-controlled and can reach the WASM memory limit, so retaining even one
/// oversized entry (times every pool worker times both caches) would defeat the
/// hard cap and is a real OOM vector (#4565). This deliberately does NOT match
/// [`crate::wasm_runtime::ModuleCache`]'s "keep one oversized entry" handling:
/// that cache's values are trusted operator-supplied modules; these are not, so
/// they get no oversized exemption. Net: `total_bytes <= byte_budget` holds
/// STRICTLY after every put.
///
/// The refusal threshold is `max_entry_bytes`, which defaults to the whole
/// budget and can be lowered with [`Self::with_max_entry_bytes`]. A cache with a
/// LARGE aggregate budget (the pool-shared executor caches, #5795) sets it to the
/// old per-executor budget, so one contract emitting a tens-of-MiB value cannot
/// be admitted just because the aggregate is big enough to hold it, flushing
/// hundreds of ordinary entries.
pub(crate) struct ByteBoundedLruCache<K: std::hash::Hash + Eq, V> {
    inner: LruCache<K, V>,
    /// Running sum of every resident entry's weight
    /// (`weigh(value) + CACHE_ENTRY_OVERHEAD_BYTES`). Invariant: equals
    /// the sum over all entries.
    total_bytes: usize,
    /// Hard eviction threshold in bytes.
    byte_budget: usize,
    /// Largest counted entry weight admitted at all; `<= byte_budget`.
    max_entry_bytes: usize,
    /// Payload byte size of a value; the per-entry structural overhead is added
    /// on top in [`Self::entry_weight`].
    weigh: fn(&V) -> usize,
    /// Lifetime count of entries evicted to honor the COUNT cap.
    count_cap_evictions: u64,
    /// Lifetime count of entries evicted to honor the BYTE budget.
    byte_budget_evictions: u64,
    /// Optional node-wide gauges this cache publishes its occupancy into. See
    /// [`ByteLruGauges`]; `None` for callers that export nothing.
    gauges: Option<Arc<ByteLruGauges>>,
}

impl<K: std::hash::Hash + Eq, V> ByteBoundedLruCache<K, V> {
    pub(crate) fn new(count_cap: NonZeroUsize, byte_budget: usize, weigh: fn(&V) -> usize) -> Self {
        let byte_budget = byte_budget.max(1);
        Self {
            // Use `sparse` so caches with large nominal count caps (e.g.
            // summary/delta caches bounded primarily by bytes) grow lazily
            // instead of eagerly allocating full hash-table buckets up front.
            inner: LruCache::sparse(count_cap),
            total_bytes: 0,
            byte_budget,
            max_entry_bytes: byte_budget,
            weigh,
            count_cap_evictions: 0,
            byte_budget_evictions: 0,
            gauges: None,
        }
    }

    /// Refuse any single entry whose counted weight exceeds `max_entry_bytes`
    /// (clamped to the byte budget, never above it). See the type docs.
    pub(crate) fn with_max_entry_bytes(mut self, max_entry_bytes: usize) -> Self {
        self.max_entry_bytes = max_entry_bytes.clamp(1, self.byte_budget);
        self
    }

    /// Publish this cache's occupancy into `gauges` from now on (and its budget
    /// immediately). The contribution is removed again when the cache drops.
    pub(crate) fn with_gauges(mut self, gauges: Arc<ByteLruGauges>) -> Self {
        ByteLruGauges::adjust(&gauges.budget_bytes, 0, self.byte_budget);
        ByteLruGauges::adjust(&gauges.entries, 0, self.inner.len());
        ByteLruGauges::adjust(&gauges.bytes, 0, self.total_bytes);
        ByteLruGauges::adjust(&gauges.count_cap, 0, self.inner.cap().get());
        self.gauges = Some(gauges);
        self
    }

    /// The hard byte budget this cache enforces.
    #[cfg(test)]
    pub(crate) fn byte_budget(&self) -> usize {
        self.byte_budget
    }

    /// The largest single entry this cache admits.
    #[cfg(test)]
    pub(crate) fn max_entry_bytes(&self) -> usize {
        self.max_entry_bytes
    }

    /// Counted weight of one entry: payload length plus the per-entry structural
    /// overhead allowance (which also floors empty values above zero).
    fn entry_weight(&self, value: &V) -> usize {
        (self.weigh)(value).saturating_add(CACHE_ENTRY_OVERHEAD_BYTES)
    }

    /// Whether [`Self::put`] would keep `value` rather than refuse it as
    /// larger than one entry may be. Lets a caller that must copy a value to
    /// offer it skip the copy when the cache would discard it anyway.
    pub(crate) fn would_admit(&self, value: &V) -> bool {
        self.entry_weight(value) <= self.max_entry_bytes
    }

    /// Look up a key, marking it most-recently-used on a hit.
    pub(crate) fn get(&mut self, key: &K) -> Option<&V> {
        self.inner.get(key)
    }

    /// Look up a key without updating LRU recency.
    pub(crate) fn peek(&self, key: &K) -> Option<&V> {
        self.inner.peek(key)
    }

    /// Whether `key` is cached, without marking it as used.
    #[cfg(test)]
    pub(crate) fn contains_key(&self, key: &K) -> bool {
        self.inner.contains(key)
    }

    /// Every entry, most recently used first, without marking any as used.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.inner.iter()
    }

    /// Entries evicted so far to honor the byte budget. A value refused as too
    /// large was never cached, so it is not counted.
    pub(crate) fn byte_budget_evictions(&self) -> u64 {
        self.byte_budget_evictions
    }

    /// Remove and return the value for `key`, updating accounted byte totals
    /// and gauges if an entry was present.
    pub(crate) fn pop(&mut self, key: &K) -> Option<V> {
        let len_before = self.inner.len();
        let bytes_before = self.total_bytes;
        let removed = self.inner.pop(key)?;
        self.total_bytes = self.total_bytes.saturating_sub(self.entry_weight(&removed));
        if let Some(g) = &self.gauges {
            ByteLruGauges::adjust(&g.entries, len_before, self.inner.len());
            ByteLruGauges::adjust(&g.bytes, bytes_before, self.total_bytes);
        }
        Some(removed)
    }

    /// Insert (or replace) a value, then evict LRU entries until within the byte
    /// budget. A value whose accounted weight alone exceeds the budget is NOT
    /// cached (early return): the values are contract-controlled, so caching one
    /// would defeat the hard cap, and the caller already owns its own copy of the
    /// result, so caching buys nothing. Any pre-existing entry under the same key
    /// is left untouched (it was already within budget, so the invariant holds).
    pub(crate) fn put(&mut self, key: K, value: V) {
        let (len_before, bytes_before, count_ev_before, byte_ev_before) = (
            self.inner.len(),
            self.total_bytes,
            self.count_cap_evictions,
            self.byte_budget_evictions,
        );
        self.put_inner(key, value);
        if let Some(g) = &self.gauges {
            ByteLruGauges::adjust(&g.entries, len_before, self.inner.len());
            ByteLruGauges::adjust(&g.bytes, bytes_before, self.total_bytes);
            g.count_cap_evictions.fetch_add(
                self.count_cap_evictions - count_ev_before,
                Ordering::Relaxed,
            );
            g.byte_budget_evictions.fetch_add(
                self.byte_budget_evictions - byte_ev_before,
                Ordering::Relaxed,
            );
        }
    }

    fn put_inner(&mut self, key: K, value: V) {
        let added = self.entry_weight(&value);
        // Skip-oversized guard (#4565): a single value larger than the whole
        // budget would otherwise stay resident (the pop-loop below keeps the MRU
        // entry), leaving total_bytes > byte_budget and breaking the hard cap.
        // StateSummary/StateDelta are contract-controlled and can reach the WASM
        // memory limit, so refuse to cache such a value at all. The caller already
        // owns its result; a later cache miss simply recomputes. Result:
        // total_bytes <= byte_budget holds STRICTLY after every put.
        // `max_entry_bytes <= byte_budget`, so this also enforces the (possibly
        // tighter) per-entry cap a large shared cache sets.
        if added > self.max_entry_bytes {
            return;
        }
        // `push` returns the displaced entry: the OLD value when `key` already
        // existed, OR the LRU entry evicted to honor the COUNT cap. In BOTH cases
        // subtract its weight so the running total stays exact (a replace does not
        // grow the count, so it never also evicts — exactly one of the two).
        // `contains` (no recency update) tells a same-key REPLACE apart from a
        // count-cap EVICTION, which `push` reports identically.
        let replacing = self.inner.contains(&key);
        if let Some((_, displaced)) = self.inner.push(key, value) {
            self.total_bytes = self
                .total_bytes
                .saturating_sub(self.entry_weight(&displaced));
            if !replacing {
                self.count_cap_evictions += 1;
            }
        }
        self.total_bytes = self.total_bytes.saturating_add(added);
        // Byte backstop: pop LRU entries until within budget. With the
        // skip-oversized guard above, the just-inserted entry alone is always
        // within budget, so this converges to total_bytes <= byte_budget every
        // time. The len() > 1 guard is kept as defense-in-depth but is no longer
        // what bounds the total (no entry can alone exceed the budget now).
        while self.total_bytes > self.byte_budget && self.inner.len() > 1 {
            match self.inner.pop_lru() {
                Some((_, evicted)) => {
                    self.total_bytes = self.total_bytes.saturating_sub(self.entry_weight(&evicted));
                    self.byte_budget_evictions += 1;
                }
                None => break,
            }
        }
    }

    /// The current COUNT cap.
    pub(crate) fn cap(&self) -> NonZeroUsize {
        self.inner.cap()
    }

    /// Grow the COUNT cap. Only ever grows (callers guard on `new > cap`), so this
    /// never evicts and the byte total stays exact. A shrink WOULD evict entries
    /// via `lru::resize` WITHOUT byte accounting, drifting `total_bytes` high, so a
    /// non-growing request is made a no-op in RELEASE too (not just a debug
    /// assert): the early return below is the real guard against a future
    /// non-monotonic caller.
    pub(crate) fn grow(&mut self, cap: NonZeroUsize) {
        debug_assert!(
            cap >= self.inner.cap(),
            "ByteBoundedLruCache::grow must not shrink (would leak byte accounting)"
        );
        // Release-safe guard: a shrink (or a no-op re-grow to the same cap) must
        // not reach `lru::resize`, which would evict without updating `total_bytes`.
        if cap <= self.inner.cap() {
            return;
        }
        if let Some(g) = &self.gauges {
            ByteLruGauges::adjust(&g.count_cap, self.inner.cap().get(), cap.get());
        }
        self.inner.resize(cap);
    }

    #[cfg(test)]
    pub(crate) fn total_bytes(&self) -> usize {
        self.total_bytes
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.inner.len()
    }

    /// Total evictions for either bound.
    #[cfg(test)]
    pub(crate) fn evictions(&self) -> u64 {
        self.count_cap_evictions + self.byte_budget_evictions
    }

    #[cfg(test)]
    pub(crate) fn count_cap_evictions(&self) -> u64 {
        self.count_cap_evictions
    }
}

impl<K: std::hash::Hash + Eq, V> Drop for ByteBoundedLruCache<K, V> {
    /// Withdraw this cache's contribution from the shared gauges, so a dropped
    /// or replaced cache does not leave phantom entries/bytes/budget behind.
    /// The eviction counters are lifetime-monotonic and are deliberately kept.
    fn drop(&mut self) {
        if let Some(g) = &self.gauges {
            ByteLruGauges::adjust(&g.entries, self.inner.len(), 0);
            ByteLruGauges::adjust(&g.bytes, self.total_bytes, 0);
            ByteLruGauges::adjust(&g.budget_bytes, self.byte_budget, 0);
            ByteLruGauges::adjust(&g.count_cap, self.inner.cap().get(), 0);
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    // `&Vec<u8>` (not `&[u8]`) is required here: this is passed as a
    // `fn(&V) -> usize` to `ByteBoundedLruCache::new` with `V = Vec<u8>`,
    // and a bare fn-item's signature must match the generic parameter's
    // instantiated type exactly — `&[u8]` would not coerce.
    #[allow(
        clippy::ptr_arg,
        reason = "must match ByteBoundedLruCache<_, Vec<u8>>'s fn(&V) -> usize weigh signature exactly"
    )]
    fn vec_len(v: &Vec<u8>) -> usize {
        v.len()
    }

    /// P1 regression: a contract-controlled cache VALUE is variable-size, so the
    /// COUNT cap alone cannot bound RAM. With a huge count cap but a modest byte
    /// budget, inserting many LARGE values must keep total retained bytes under
    /// the byte budget (holding far fewer than the count cap) — otherwise a
    /// large-summary/large-delta contract could pin gigabytes and OOM the node
    /// (#4565 class). Without the byte backstop the count cap would let all 200
    /// one-MiB values (~200 MiB) stay resident.
    #[test]
    fn byte_budget_bounds_ram_for_large_values() {
        let byte_budget = 8 * 1024 * 1024; // 8 MiB
        let count_cap = NonZeroUsize::new(65_536).unwrap(); // effectively unbounded here
        let mut cache: ByteBoundedLruCache<u64, Vec<u8>> =
            ByteBoundedLruCache::new(count_cap, byte_budget, vec_len);

        // Insert 200 distinct 1-MiB values (200 MiB total if unbounded).
        for i in 0..200u64 {
            cache.put(i, vec![0u8; 1024 * 1024]);
            assert!(
                cache.total_bytes() <= byte_budget,
                "total_bytes {} exceeded byte_budget {} after insert {}",
                cache.total_bytes(),
                byte_budget,
                i
            );
        }

        // At ~1 MiB/entry an 8 MiB budget holds <= 8 entries — nowhere near the
        // 65_536 count cap. The byte backstop, not the count cap, bound the RAM.
        assert!(
            cache.len() <= 8,
            "byte budget must hold far fewer than the count cap; held {}",
            cache.len()
        );
        assert!(
            cache.total_bytes() <= byte_budget,
            "final total_bytes {} must be within byte_budget {}",
            cache.total_bytes(),
            byte_budget
        );
    }

    /// P1 skip-oversized: a value whose accounted weight alone exceeds the
    /// byte budget is NOT cached at all, so `total_bytes` stays 0 and the
    /// cache stays empty. A within-budget value inserted afterward caches
    /// normally and stays within budget. Pins the skip-oversized fix (#4565).
    #[test]
    fn oversized_value_is_not_cached() {
        let byte_budget = 8 * 1024 * 1024; // 8 MiB
        let count_cap = NonZeroUsize::new(65_536).unwrap();
        let mut cache: ByteBoundedLruCache<u64, Vec<u8>> =
            ByteBoundedLruCache::new(count_cap, byte_budget, vec_len);

        // A 16-MiB value alone exceeds the 8-MiB budget, so it must be refused.
        cache.put(1, vec![0u8; 16 * 1024 * 1024]);
        assert!(
            cache.get(&1).is_none(),
            "an over-budget value must not be cached"
        );
        assert_eq!(
            cache.len(),
            0,
            "cache must stay empty after an over-budget put"
        );
        assert_eq!(
            cache.total_bytes(),
            0,
            "total_bytes must stay 0 when nothing was cached"
        );

        // A normal-sized value still caches and stays within budget.
        cache.put(2, vec![0u8; 1024]);
        assert!(cache.get(&2).is_some(), "a within-budget value must cache");
        assert_eq!(cache.len(), 1);
        assert!(
            cache.total_bytes() <= byte_budget,
            "total_bytes {} must stay within budget {}",
            cache.total_bytes(),
            byte_budget
        );
    }

    /// The per-entry overhead floor means even ZERO-length values count toward
    /// the budget, so an unbounded stream of distinct empty-value keys cannot
    /// accumulate without bound (the empty-delta failure PR #4794 fixed). Entry
    /// count is capped at `byte_budget / CACHE_ENTRY_OVERHEAD_BYTES`.
    #[test]
    fn empty_values_stay_entry_bounded() {
        // Budget for exactly 32 entries at the overhead floor.
        let byte_budget = 32 * CACHE_ENTRY_OVERHEAD_BYTES;
        let count_cap = NonZeroUsize::new(65_536).unwrap();
        let mut cache: ByteBoundedLruCache<u64, Vec<u8>> =
            ByteBoundedLruCache::new(count_cap, byte_budget, vec_len);

        for i in 0..2000u64 {
            cache.put(i, Vec::new()); // empty value → weigh == 0, floored to overhead
        }
        assert!(
            cache.len() <= 32,
            "empty values must still be evicted at the overhead floor; held {} (expected <= 32)",
            cache.len()
        );
    }

    /// In the normal case (small values, generous budget) the COUNT cap binds —
    /// this is the coverage guarantee at the unit level. With small values that
    /// never approach the byte budget, the cache holds exactly up to its count
    /// cap and evicting-by-count keeps the byte total exact.
    #[test]
    fn count_cap_binds_for_small_values() {
        let byte_budget = 32 * 1024 * 1024; // ample
        let count_cap = NonZeroUsize::new(4).unwrap();
        let mut cache: ByteBoundedLruCache<u64, Vec<u8>> =
            ByteBoundedLruCache::new(count_cap, byte_budget, vec_len);

        for i in 0..10u64 {
            cache.put(i, vec![7u8; 8]);
        }
        assert_eq!(cache.len(), 4, "count cap must bind for small values");
        // Byte total must match the 4 resident entries exactly (each 8 + overhead).
        assert_eq!(
            cache.total_bytes(),
            4 * (8 + CACHE_ENTRY_OVERHEAD_BYTES),
            "byte accounting must stay exact across count-cap evictions"
        );
        // Only the 4 most-recently-inserted keys survive.
        for i in 0..6u64 {
            assert!(cache.get(&i).is_none(), "key {i} should have been evicted");
        }
        for i in 6..10u64 {
            assert!(cache.get(&i).is_some(), "key {i} should be resident");
        }
    }

    /// Replacing an existing key must not double-count its bytes: the running
    /// total reflects the NEW value's size, not old + new.
    #[test]
    fn replacing_a_key_keeps_byte_total_exact() {
        let mut cache: ByteBoundedLruCache<u64, Vec<u8>> =
            ByteBoundedLruCache::new(NonZeroUsize::new(16).unwrap(), 32 * 1024 * 1024, vec_len);
        cache.put(1, vec![0u8; 100]);
        cache.put(1, vec![0u8; 300]);
        assert_eq!(cache.len(), 1);
        assert_eq!(
            cache.total_bytes(),
            300 + CACHE_ENTRY_OVERHEAD_BYTES,
            "replace must account only the new value, not old + new"
        );
    }

    /// Growing the count cap must not disturb byte accounting (it never evicts).
    #[test]
    fn grow_preserves_byte_total() {
        let mut cache: ByteBoundedLruCache<u64, Vec<u8>> =
            ByteBoundedLruCache::new(NonZeroUsize::new(2).unwrap(), 32 * 1024 * 1024, vec_len);
        cache.put(1, vec![0u8; 10]);
        cache.put(2, vec![0u8; 20]);
        let before = cache.total_bytes();
        cache.grow(NonZeroUsize::new(1024).unwrap());
        assert_eq!(cache.cap().get(), 1024);
        assert_eq!(
            cache.total_bytes(),
            before,
            "grow must not change byte total"
        );
        assert_eq!(cache.len(), 2, "grow must not evict");
    }

    /// The `cap <= inner.cap()` no-shrink guard in [`Self::grow`] makes a
    /// repeated grow to the SAME cap a no-op: it returns before
    /// `lru::resize`, so no entry is evicted and byte accounting is
    /// untouched. Pins the guard that stops a non-monotonic (equal-cap)
    /// caller from corrupting `total_bytes` via an un-accounted resize
    /// eviction. An equal cap also satisfies the no-shrink `debug_assert`,
    /// so this exercises the early return without tripping it.
    #[test]
    fn grow_with_equal_cap_is_noop() {
        let count_cap = NonZeroUsize::new(4).unwrap();
        let mut cache: ByteBoundedLruCache<u64, Vec<u8>> =
            ByteBoundedLruCache::new(count_cap, 32 * 1024 * 1024, vec_len);
        cache.put(1, vec![0u8; 10]);
        cache.put(2, vec![0u8; 20]);
        cache.put(3, vec![0u8; 30]);
        let len_before = cache.len();
        let bytes_before = cache.total_bytes();
        let cap_before = cache.cap().get();

        // Grow to the SAME cap the cache already has: the `cap <= inner.cap()`
        // guard returns early (equal cap also satisfies the no-shrink
        // debug_assert), so this is a pure no-op (no resize, hence no
        // un-accounted eviction).
        cache.grow(count_cap);

        assert_eq!(cache.len(), len_before, "equal-cap grow must not evict");
        assert_eq!(
            cache.total_bytes(),
            bytes_before,
            "equal-cap grow must not change the byte total"
        );
        assert_eq!(
            cache.cap().get(),
            cap_before,
            "equal-cap grow must not change the count cap"
        );
    }

    /// Evictions are counted for BOTH bounds, and a same-key replace is not an
    /// eviction. Without the replace distinction, every summary refresh after a
    /// state change would read as cache pressure.
    #[test]
    fn evictions_count_both_bounds_but_not_replacements() {
        // Count cap 2, ample bytes: the third distinct key evicts by COUNT.
        let mut cache: ByteBoundedLruCache<u64, Vec<u8>> =
            ByteBoundedLruCache::new(NonZeroUsize::new(2).unwrap(), 32 * 1024 * 1024, vec_len);
        cache.put(1, vec![0u8; 8]);
        cache.put(1, vec![0u8; 16]); // replace
        assert_eq!(cache.evictions(), 0, "a replace is not an eviction");
        cache.put(2, vec![0u8; 8]);
        cache.put(3, vec![0u8; 8]);
        assert_eq!(cache.evictions(), 1, "count-cap eviction must be counted");
        assert_eq!(cache.count_cap_evictions(), 1);
        assert_eq!(cache.byte_budget_evictions(), 0);

        // Byte budget for exactly two 100-byte entries: the third evicts by BYTES.
        let budget = 2 * (100 + CACHE_ENTRY_OVERHEAD_BYTES);
        let mut cache: ByteBoundedLruCache<u64, Vec<u8>> =
            ByteBoundedLruCache::new(NonZeroUsize::new(1024).unwrap(), budget, vec_len);
        for i in 0..2u64 {
            cache.put(i, vec![0u8; 100]);
        }
        assert_eq!(cache.evictions(), 0, "everything fits: no eviction");
        cache.put(2, vec![0u8; 100]);
        assert_eq!(cache.evictions(), 1, "byte-budget eviction must be counted");
        assert_eq!(cache.byte_budget_evictions(), 1);
        assert_eq!(cache.count_cap_evictions(), 0);
        // An oversized value is refused, never cached, so it evicts nothing.
        cache.put(9, vec![0u8; budget]);
        assert_eq!(
            cache.evictions(),
            1,
            "an oversized refusal is not an eviction"
        );
    }

    /// The gauges equal the sum over the LIVE caches attached to them: two
    /// caches add up, and dropping one withdraws exactly its contribution while
    /// the lifetime eviction total is kept.
    #[test]
    fn gauges_sum_live_caches_and_withdraw_on_drop() {
        let gauges = Arc::new(ByteLruGauges::default());
        let budget = 4 * (10 + CACHE_ENTRY_OVERHEAD_BYTES);
        let mut a: ByteBoundedLruCache<u64, Vec<u8>> =
            ByteBoundedLruCache::new(NonZeroUsize::new(1024).unwrap(), budget, vec_len)
                .with_gauges(gauges.clone());
        let mut b: ByteBoundedLruCache<u64, Vec<u8>> =
            ByteBoundedLruCache::new(NonZeroUsize::new(1024).unwrap(), budget, vec_len)
                .with_gauges(gauges.clone());
        assert_eq!(gauges.snapshot().budget_bytes, 2 * budget as u64);
        assert_eq!(gauges.snapshot().count_cap, 2048);

        for i in 0..6u64 {
            a.put(i, vec![0u8; 10]); // 4 fit, 2 evicted
        }
        b.put(100, vec![0u8; 10]);
        b.put(100, vec![0u8; 10]); // replace: no change in entries/bytes
        let snap = gauges.snapshot();
        assert_eq!(snap.entries, (a.len() + b.len()) as u64);
        assert_eq!(snap.entries, 5);
        assert_eq!(snap.bytes, (a.total_bytes() + b.total_bytes()) as u64);
        assert_eq!(snap.byte_budget_evictions_total, 2);
        assert_eq!(snap.count_cap_evictions_total, 0);

        // Growing a cache's count cap moves the count-cap gauge with it.
        b.grow(NonZeroUsize::new(4096).unwrap());
        assert_eq!(gauges.snapshot().count_cap, 1024 + 4096);

        drop(a);
        let snap = gauges.snapshot();
        assert_eq!(snap.entries, 1, "dropping a cache withdraws its entries");
        assert_eq!(snap.bytes, b.total_bytes() as u64);
        assert_eq!(snap.budget_bytes, budget as u64);
        assert_eq!(snap.count_cap, 4096);
        assert_eq!(
            snap.byte_budget_evictions_total, 2,
            "the eviction total is lifetime"
        );

        drop(b);
        let snap = gauges.snapshot();
        assert_eq!(
            (snap.entries, snap.bytes, snap.budget_bytes, snap.count_cap),
            (0, 0, 0, 0)
        );
    }

    /// A per-entry cap below the budget refuses a value that would fit the
    /// (large) budget but exceeds the cap, without evicting anything already
    /// resident. This is what stops one contract's tens-of-MiB summary from
    /// flushing a pool-shared cache whose aggregate budget could hold it.
    #[test]
    fn max_entry_bytes_refuses_large_values_that_fit_the_budget() {
        let budget = 100 * (10 + CACHE_ENTRY_OVERHEAD_BYTES);
        let cap = 2 * (10 + CACHE_ENTRY_OVERHEAD_BYTES);
        let mut cache: ByteBoundedLruCache<u64, Vec<u8>> =
            ByteBoundedLruCache::new(NonZeroUsize::new(1024).unwrap(), budget, vec_len)
                .with_max_entry_bytes(cap);
        assert_eq!(cache.max_entry_bytes(), cap);
        for i in 0..50u64 {
            cache.put(i, vec![0u8; 10]);
        }
        let bytes_before = cache.total_bytes();

        // Fits the budget (~half of it) but exceeds the per-entry cap.
        assert!(!cache.would_admit(&vec![0u8; budget / 2]));
        cache.put(999, vec![0u8; budget / 2]);
        assert!(cache.get(&999).is_none(), "over-cap value must be refused");
        assert_eq!(cache.len(), 50, "nothing resident may be evicted");
        assert_eq!(cache.total_bytes(), bytes_before);
        assert_eq!(cache.evictions(), 0);

        // Exactly at the cap is admitted.
        assert!(cache.would_admit(&vec![0u8; cap - CACHE_ENTRY_OVERHEAD_BYTES]));
        assert!(!cache.would_admit(&vec![0u8; cap - CACHE_ENTRY_OVERHEAD_BYTES + 1]));
        cache.put(1000, vec![0u8; cap - CACHE_ENTRY_OVERHEAD_BYTES]);
        assert!(cache.get(&1000).is_some(), "an at-cap value must be cached");

        // The cap is clamped to the budget, never above it.
        let clamped: ByteBoundedLruCache<u64, Vec<u8>> =
            ByteBoundedLruCache::new(NonZeroUsize::new(4).unwrap(), 1000, vec_len)
                .with_max_entry_bytes(usize::MAX);
        assert_eq!(clamped.max_entry_bytes(), 1000);
    }

    #[test]
    fn pop_reclaims_bytes_and_updates_gauges() {
        let gauges = Arc::new(ByteLruGauges::default());
        let entry_w = 100 + CACHE_ENTRY_OVERHEAD_BYTES;
        let budget = 2 * entry_w;
        let mut cache: ByteBoundedLruCache<u64, Vec<u8>> =
            ByteBoundedLruCache::new(NonZeroUsize::new(8).unwrap(), budget, vec_len)
                .with_gauges(Arc::clone(&gauges));

        // Popping a missing key is a no-op.
        assert!(cache.pop(&99).is_none());
        assert_eq!(cache.len(), 0);
        assert_eq!(cache.total_bytes(), 0);

        cache.put(1, vec![1u8; 100]);
        cache.put(2, vec![2u8; 100]);
        assert_eq!(cache.len(), 2);
        assert_eq!(cache.total_bytes(), 2 * entry_w);
        assert_eq!(gauges.snapshot().entries, 2);
        assert_eq!(gauges.snapshot().bytes, (2 * entry_w) as u64);

        // Popping key 1 reclaims its exact weight and updates gauges.
        let popped = cache.pop(&1).expect("key 1 must be present");
        assert_eq!(popped.len(), 100);
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.total_bytes(), entry_w);
        assert_eq!(gauges.snapshot().entries, 1);
        assert_eq!(gauges.snapshot().bytes, entry_w as u64);

        // Reclaimed budget lets key 3 fit without evicting key 2.
        cache.put(3, vec![3u8; 100]);
        assert_eq!(cache.len(), 2);
        assert!(cache.get(&2).is_some(), "key 2 must not have been evicted");
        assert_eq!(cache.evictions(), 0);

        drop(cache);
        let snap = gauges.snapshot();
        assert_eq!(
            (snap.entries, snap.bytes, snap.budget_bytes, snap.count_cap),
            (0, 0, 0, 0)
        );
    }

    #[test]
    fn sparse_backing_avoids_eager_allocation_while_enforcing_cap() {
        // A huge bounded count cap (`usize::MAX / 2`, distinct from `usize::MAX`)
        // must construct immediately without eager bucket allocation. Under
        // `LruCache::new`, `hashbrown::HashMap::with_capacity` deterministically
        // panics with capacity overflow on every platform.
        let huge_cap = NonZeroUsize::new(usize::MAX / 2).unwrap();
        let mut cache: ByteBoundedLruCache<u64, Vec<u8>> =
            ByteBoundedLruCache::new(huge_cap, 4096, vec_len);
        assert_eq!(cache.inner.cap(), huge_cap);
        cache.put(1, vec![1u8; 32]);
        cache.put(2, vec![2u8; 32]);
        assert_eq!(cache.len(), 2);
        assert_eq!(cache.get(&1).map(Vec::len), Some(32));
        assert_eq!(cache.get(&2).map(Vec::len), Some(32));

        // Sparse backing must still enforce exact count-cap LRU eviction.
        let mut small = LruCache::sparse(NonZeroUsize::new(2).unwrap());
        small.put(1u64, 10u64);
        small.put(2u64, 20u64);
        assert_eq!(small.get(&1), Some(&10)); // 1 is now MRU, 2 is LRU
        let evicted = small.push(3u64, 30u64);
        assert_eq!(evicted, Some((2, 20)));
        assert_eq!(small.len(), 2);
        assert_eq!(small.cap().get(), 2);
    }

    fn cfg_pred_implies_test(pred: &str) -> bool {
        if pred == "test" {
            return true;
        }
        if let Some(all_args) = pred.strip_prefix("all(").and_then(|s| s.strip_suffix(')')) {
            let mut depth = 0usize;
            let mut start = 0usize;
            for (idx, b) in all_args.bytes().enumerate() {
                match b {
                    b'(' => depth += 1,
                    b')' => depth = depth.saturating_sub(1),
                    b',' if depth == 0 => {
                        if cfg_pred_implies_test(&all_args[start..idx]) {
                            return true;
                        }
                        start = idx + 1;
                    }
                    _ => {}
                }
            }
            return cfg_pred_implies_test(&all_args[start..]);
        }
        false
    }

    /// Return `Some(true)` for an inner test-only cfg attribute (`#![cfg(test)]`
    /// or `#![cfg(all(..., test, ...))]`), `Some(false)` for the corresponding
    /// outer attribute, and `None` for any other attribute (including
    /// `#[cfg(any(test, ...))]` and `#[cfg(not(test))]`, which compile in
    /// non-test builds).
    fn classify_cfg_test_attr(attr_no_ws: &str) -> Option<bool> {
        let (is_inner, body) = if let Some(rest) = attr_no_ws.strip_prefix("#![") {
            (true, rest.strip_suffix(']')?)
        } else {
            (false, attr_no_ws.strip_prefix("#[")?.strip_suffix(']')?)
        };
        let cfg_arg = body.strip_prefix("cfg(")?.strip_suffix(')')?;
        cfg_pred_implies_test(cfg_arg).then_some(is_inner)
    }

    /// Find the matching `]` for an attribute starting at `open_bracket` (`[`).
    fn find_attr_end(bytes: &[u8], open_bracket: usize) -> Option<usize> {
        let mut depth = 0usize;
        let mut k = open_bracket;
        while k < bytes.len() {
            match bytes[k] {
                b'[' => depth += 1,
                b']' => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 {
                        return Some(k);
                    }
                }
                _ => {}
            }
            k += 1;
        }
        None
    }

    pub(crate) fn skip_ws(bytes: &[u8], mut i: usize) -> usize {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        i
    }

    pub(crate) fn read_ident(bytes: &[u8], start: usize) -> (&str, usize) {
        let mut end = start;
        while end < bytes.len() && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_') {
            end += 1;
        }
        let s = std::str::from_utf8(&bytes[start..end]).unwrap_or("");
        (s, end)
    }

    fn skip_balanced(bytes: &[u8], open: usize, open_ch: u8, close_ch: u8) -> usize {
        let mut depth = 0usize;
        let mut k = open;
        while k < bytes.len() {
            if bytes[k] == open_ch {
                depth += 1;
            } else if bytes[k] == close_ch {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return k + 1;
                }
            }
            k += 1;
        }
        bytes.len()
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum CfgTestTargetKind {
        /// Always terminated by `;` at delimiter depth 0 (`use`, `let`, `static`, `type`, `const X`).
        SemiOnly,
        /// Item terminated by a body `{ ... }` or `;` at delimiter depth 0 (`fn`, `mod`, `struct`, `enum`, `union`, `trait`, `impl`).
        BlockOrSemi,
        /// Struct/literal field, enum variant, match arm, or expression/statement.
        MemberOrStmt,
    }

    fn classify_annotated_target(bytes: &[u8], mut k: usize) -> CfgTestTargetKind {
        // Skip stacked outer attributes (e.g. `#[allow(...)]`, `#[derive(...)]`).
        loop {
            k = skip_ws(bytes, k);
            if bytes.get(k) == Some(&b'#') {
                let after_hash = skip_ws(bytes, k + 1);
                if bytes.get(after_hash) == Some(&b'[') {
                    if let Some(end) = find_attr_end(bytes, after_hash) {
                        k = end + 1;
                        continue;
                    }
                }
            }
            break;
        }

        // Skip optional visibility (`pub`, `pub(crate)`, ...) and item modifiers.
        loop {
            k = skip_ws(bytes, k);
            let (ident, next) = read_ident(bytes, k);
            match ident {
                "pub" => {
                    k = skip_ws(bytes, next);
                    if bytes.get(k) == Some(&b'(') {
                        k = skip_balanced(bytes, k, b'(', b')');
                    }
                }
                "default" | "async" | "unsafe" => {
                    k = next;
                }
                "extern" => {
                    k = skip_ws(bytes, next);
                    // Skip optional blanked ABI string literal (e.g. `extern "C" fn`).
                    if bytes.get(k) == Some(&b'"') {
                        k += 1;
                        while k < bytes.len() && bytes[k] != b'"' {
                            k += 1;
                        }
                        if k < bytes.len() {
                            k += 1;
                        }
                    }
                }
                "const" => {
                    // Distinguish inline `const { ... }` block, `const fn` /
                    // `const unsafe fn` / `const extern fn`, and `const ITEM: T = ...;`.
                    let after_const = skip_ws(bytes, next);
                    if bytes.get(after_const) == Some(&b'{') {
                        return CfgTestTargetKind::MemberOrStmt;
                    }
                    let (kw2, _) = read_ident(bytes, after_const);
                    if matches!(kw2, "fn" | "unsafe" | "extern") {
                        k = next;
                    } else {
                        return CfgTestTargetKind::SemiOnly;
                    }
                }
                "union" => {
                    // `union` is a weak keyword: only an item when followed by a type name
                    // (`union Name { ... }`), otherwise a field/variable (`union: expr,`).
                    let after_union = skip_ws(bytes, next);
                    let (name, _) = read_ident(bytes, after_union);
                    if !name.is_empty() {
                        return CfgTestTargetKind::BlockOrSemi;
                    }
                    return CfgTestTargetKind::MemberOrStmt;
                }
                "use" | "static" | "type" | "let" => return CfgTestTargetKind::SemiOnly,
                "fn" | "mod" | "struct" | "enum" | "trait" | "impl" => {
                    return CfgTestTargetKind::BlockOrSemi;
                }
                _ => return CfgTestTargetKind::MemberOrStmt,
            }
        }
    }

    /// Strip `#[cfg(test)]` / `#[cfg(all(test, ...))]` items (and `#![cfg(test)]`
    /// inner-attributed blocks/files) from comment- and literal-stripped Rust
    /// source so production code both before and after test items, including
    /// struct/literal fields after `#[cfg(test)]` fields, is still inspected.
    pub(crate) fn strip_cfg_test_items(code: &str) -> String {
        let bytes = code.as_bytes();
        let mut out = String::with_capacity(code.len());
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == b'#' {
                let after_hash = skip_ws(bytes, i + 1);
                let open_bracket = if bytes.get(after_hash) == Some(&b'[') {
                    Some(after_hash)
                } else if bytes.get(after_hash) == Some(&b'!') {
                    let after_bang = skip_ws(bytes, after_hash + 1);
                    (bytes.get(after_bang) == Some(&b'[')).then_some(after_bang)
                } else {
                    None
                };
                if let Some(open) = open_bracket {
                    if let Some(close) = find_attr_end(bytes, open) {
                        let attr: String = code[i..=close]
                            .chars()
                            .filter(|c| !c.is_whitespace())
                            .collect();
                        if let Some(is_inner) = classify_cfg_test_attr(&attr) {
                            if is_inner {
                                // Skip the remainder of the enclosing `{ ... }` block
                                // (without consuming its closing `}`), or EOF at top level.
                                let mut j = close + 1;
                                let mut brace = 0usize;
                                while j < bytes.len() {
                                    match bytes[j] {
                                        b'{' => brace += 1,
                                        b'}' => {
                                            if brace == 0 {
                                                break;
                                            }
                                            brace -= 1;
                                        }
                                        _ => {}
                                    }
                                    j += 1;
                                }
                                i = j;
                                continue;
                            }

                            let kind = classify_annotated_target(bytes, close + 1);
                            let mut j = close + 1;
                            let mut brace = 0usize;
                            let mut paren = 0usize;
                            let mut bracket = 0usize;
                            while j < bytes.len() {
                                let at_top = brace == 0 && paren == 0 && bracket == 0;
                                match bytes[j] {
                                    b'{' => brace += 1,
                                    b'(' => paren += 1,
                                    b'[' => bracket += 1,
                                    b')' => {
                                        if paren == 0 {
                                            break;
                                        }
                                        paren -= 1;
                                    }
                                    b']' => {
                                        if bracket == 0 {
                                            break;
                                        }
                                        bracket -= 1;
                                    }
                                    b'}' => {
                                        if brace == 0 {
                                            break;
                                        }
                                        brace -= 1;
                                        if brace == 0 && paren == 0 && bracket == 0 {
                                            j += 1;
                                            match kind {
                                                CfgTestTargetKind::BlockOrSemi => break,
                                                CfgTestTargetKind::SemiOnly => continue,
                                                CfgTestTargetKind::MemberOrStmt => {
                                                    let next = skip_ws(bytes, j);
                                                    match bytes.get(next).copied() {
                                                        Some(b',') | Some(b';') => {
                                                            j = next + 1;
                                                            break;
                                                        }
                                                        Some(b'.') | Some(b'?') | Some(b'=') => {
                                                            continue;
                                                        }
                                                        _ => {
                                                            let (kw, _) = read_ident(bytes, next);
                                                            if kw == "else" {
                                                                continue;
                                                            }
                                                            break;
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                    b';' if at_top => {
                                        j += 1;
                                        break;
                                    }
                                    b',' if at_top && kind == CfgTestTargetKind::MemberOrStmt => {
                                        j += 1;
                                        break;
                                    }
                                    _ => {}
                                }
                                j += 1;
                            }
                            out.push(' ');
                            i = j;
                            continue;
                        }
                    }
                }
            }
            let ch = code[i..].chars().next().expect("valid char boundary");
            out.push(ch);
            i += ch.len_utf8();
        }
        out
    }

    /// Skip a balanced `<...>` generic argument list starting at `open`,
    /// ignoring `->` return arrows and `<`/`>` inside `{ ... }`, `(...)`, or `[...]`.
    pub(crate) fn skip_angle_generics(bytes: &[u8], open: usize) -> Option<usize> {
        let mut angle = 0usize;
        let mut brace = 0usize;
        let mut paren = 0usize;
        let mut bracket = 0usize;
        let mut k = open;
        while k < bytes.len() {
            match bytes[k] {
                b'{' => brace += 1,
                b'}' => brace = brace.saturating_sub(1),
                b'(' => paren += 1,
                b')' => paren = paren.saturating_sub(1),
                b'[' => bracket += 1,
                b']' => bracket = bracket.saturating_sub(1),
                b'<' if brace == 0 && paren == 0 && bracket == 0 => angle += 1,
                b'>' if brace == 0
                    && paren == 0
                    && bracket == 0
                    && !(k > 0 && bytes[k - 1] == b'-') =>
                {
                    angle = angle.saturating_sub(1);
                    if angle == 0 {
                        return Some(k + 1);
                    }
                }
                _ => {}
            }
            k += 1;
        }
        None
    }

    /// Return true when `ident_start` is the final type segment inside a
    /// qualified path `<[path::]LruCache[...]>::...` (as opposed to a turbofish
    /// type argument like `Wrapper::<LruCache>::new()`).
    fn is_qualified_lru_path_start(bytes: &[u8], ident_start: usize) -> bool {
        let is_ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
        let mut j = ident_start;
        loop {
            while j > 0 && bytes[j - 1].is_ascii_whitespace() {
                j -= 1;
            }
            if j >= 2 && bytes[j - 2] == b':' && bytes[j - 1] == b':' {
                j -= 2;
                while j > 0 && bytes[j - 1].is_ascii_whitespace() {
                    j -= 1;
                }
                while j > 0 && is_ident(bytes[j - 1]) {
                    j -= 1;
                }
                continue;
            }
            break;
        }
        if j == 0 || bytes[j - 1] != b'<' {
            return false;
        }
        let mut before_lt = j - 1;
        while before_lt > 0 && bytes[before_lt - 1].is_ascii_whitespace() {
            before_lt -= 1;
        }
        // Reject `Wrapper::<LruCache>::new()` (double-colon turbofish), while
        // still accepting single-colon field initializers like
        // `Self { cache: <LruCache<u64, u64>>::new(cap) }`.
        !(before_lt >= 2 && bytes[before_lt - 2] == b':' && bytes[before_lt - 1] == b':')
    }

    /// Scan `LruCache::[::<...>::]<method>` and `<[path::]LruCache[...]>::<method>`
    /// references in comment- and literal-stripped source while preserving
    /// identifier/keyword token boundaries (so `return LruCache::new(cap)` and
    /// `LruCache::new as fn(...)` are matched, while `ByteBoundedLruCache::new`
    /// and `Wrapper::<LruCache>::new` are ignored).
    fn find_lru_method_refs(prod_code: &str) -> Vec<&'static str> {
        let bytes = prod_code.as_bytes();
        let is_ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
        // Split needles so this helper cannot match itself if refactored.
        let type_name = concat!("Lru", "Cache");
        let mut hits = Vec::new();
        for (pos, _) in prod_code.match_indices(type_name) {
            let after_name = pos + type_name.len();
            if (pos > 0 && is_ident(bytes[pos - 1]))
                || (after_name < bytes.len() && is_ident(bytes[after_name]))
            {
                continue;
            }
            let mut k = skip_ws(bytes, after_name);
            // Only parse `<[path::]LruCache[...]>::` when `LruCache` is NOT
            // already followed by `::` (so `0 < LruCache::new(cap).len()` is
            // handled directly as a normal path).
            if !prod_code[k..].starts_with("::") && is_qualified_lru_path_start(bytes, pos) {
                if bytes.get(k) == Some(&b'<') {
                    let Some(next) = skip_angle_generics(bytes, k) else {
                        continue;
                    };
                    k = skip_ws(bytes, next);
                }
                if bytes.get(k) == Some(&b'>') {
                    k = skip_ws(bytes, k + 1);
                } else {
                    continue;
                }
            }
            if !prod_code[k..].starts_with("::") {
                continue;
            }
            k = skip_ws(bytes, k + 2);
            // Skip optional struct-level turbofish: `LruCache::<K, V, S>::`.
            if bytes.get(k) == Some(&b'<') {
                let Some(next) = skip_angle_generics(bytes, k) else {
                    continue;
                };
                k = skip_ws(bytes, next);
                if !prod_code[k..].starts_with("::") {
                    continue;
                }
                k = skip_ws(bytes, k + 2);
            }
            let (method, _) = read_ident(bytes, k);
            if method == concat!("n", "ew") {
                hits.push("LruCache::new");
            } else if method == concat!("with_", "hasher") {
                hits.push("LruCache::with_hasher");
            } else if method == concat!("spa", "rse") {
                hits.push("LruCache::sparse");
            }
        }
        hits
    }

    fn find_eager_lru_constructors(prod_code: &str) -> Vec<&'static str> {
        find_lru_method_refs(prod_code)
            .into_iter()
            .filter(|label| *label != "LruCache::sparse")
            .collect()
    }

    /// Crate-wide source pin: production code in `crates/core/src/` must use
    /// `LruCache::sparse(cap)` rather than eager `LruCache::new(cap)` or
    /// `LruCache::with_hasher(cap, ...)` (which preallocate full `HashMap`
    /// buckets up front even on idle peers).
    #[test]
    fn production_code_uses_sparse_lru_cache_not_eager_new() {
        // Self-check the detector on synthetic bypasses so it cannot go vacuous.
        let sample = crate::contract::source_pin_util::strip_comments_and_literals(
            r#"
            fn ok() {
                let _ = ByteBoundedLruCache::new(cap, 1, f);
                let _ = Wrapper::<LruCache>::new();
            }
            #[cfg(test)]
            mod inner_tests {
                fn allowed_in_tests() { let _ = LruCache::new(cap); }
            }
            #[cfg(all(test, feature = "simulation_tests"))]
            fn allowed_in_sim_tests() { let _ = LruCache::new(cap); }
            #[cfg(all(all(test, unix), feature = "x"))]
            fn allowed_nested_all() { let _ = LruCache::new(cap); }
            mod inner_attr_tests {
                #![cfg(test)]
                fn allowed_inner() { let _ = LruCache::new(cap); }
            }
            #[cfg(any(test, feature = "testing"))]
            fn compiled_in_testing_feature() { let _ = LruCache::new(cap); }
            #[cfg(not(test))]
            fn prod_only_fn() { let _ = LruCache::new(cap); }
            fn after_cfg_test_field() {
                let _s = Wrapper {
                    #[cfg(test)]
                    telemetry_test_counts: TelemetryTestCounts::default(),
                    dispatch: InboundDispatch {
                        c1: LruCache::sparse(cap),
                        c2: lru::LruCache::new(cap),
                    },
                    #[cfg(test)]
                    union: 1,
                    c3: LruCache::new(cap),
                    #[cfg(test)]
                    trailing_no_comma: LruCache::new(cap)
                };
                match ev {
                    #[cfg(test)]
                    Event::Test { id } => { let _ = LruCache::new(cap); }
                    Event::Prod => {}
                }
                #[cfg(test)]
                const { let _ = LruCache::new(cap); }
                let _ = LruCache::new(cap);
            }
            fn keyword_and_qualified_paths() {
                let _ = LruCache::with_hasher(cap, h);
                let _ = LruCache::<u64, u64>::new(cap);
                let _ = LruCache::<u64, [u8; { 2 > 1 }]>::new(cap);
                let _ = LruCache::<u64, u64, H>::with_hasher(cap, h);
                let _ = <LruCache<u64, u64>>::new(cap);
                let _ = Self {
                    cache: <LruCache<u64, u64>>::new(cap),
                };
                let _ = <lru::LruCache<u64, u64, H>>::with_hasher(cap, h);
                let _ = 0 < LruCache::new(cap).len();
                let _ = caps.into_iter().map(LruCache::new);
                let _ = LruCache::new as fn(NonZeroUsize) -> LruCache<u64, u64>;
                if cond {
                    return LruCache::new(cap);
                }
                loop {
                    break LruCache::new(cap);
                }
            }
            "#,
        );
        let prod_sample = strip_cfg_test_items(&sample);
        assert_eq!(
            find_lru_method_refs(&prod_sample)
                .iter()
                .filter(|&&l| l == "LruCache::sparse")
                .count(),
            1,
            "strip_cfg_test_items must not swallow production fields after #[cfg(test)] fields"
        );
        assert_eq!(
            find_eager_lru_constructors(&prod_sample),
            vec![
                "LruCache::new",         // cfg(any(test, feature = "testing"))
                "LruCache::new",         // cfg(not(test))
                "LruCache::new",         // lru::LruCache::new after cfg(test) field
                "LruCache::new",         // after cfg(test) `union: 1,` field
                "LruCache::new",         // after cfg(test) `const { ... }` block
                "LruCache::with_hasher", // LruCache::with_hasher
                "LruCache::new",         // LruCache::<u64, u64>::new
                "LruCache::new",         // LruCache::<u64, [u8; { 2 > 1 }]>::new
                "LruCache::with_hasher", // LruCache::<u64, u64, H>::with_hasher
                "LruCache::new",         // <LruCache<u64, u64>>::new
                "LruCache::new",         // Self { cache: <LruCache<u64, u64>>::new(cap) }
                "LruCache::with_hasher", // <lru::LruCache<u64, u64, H>>::with_hasher
                "LruCache::new",         // 0 < LruCache::new(cap).len()
                "LruCache::new",         // .map(LruCache::new)
                "LruCache::new",         // LruCache::new as fn(...)
                "LruCache::new",         // return LruCache::new(cap)
                "LruCache::new",         // break LruCache::new(cap)
            ],
            "detector self-check failed to catch eager constructors"
        );

        fn collect_rs_files(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
            for entry in std::fs::read_dir(dir).expect("read src dir") {
                let path = entry.expect("dir entry").path();
                if path.is_dir() {
                    collect_rs_files(&path, out);
                } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
                    out.push(path);
                }
            }
        }

        let src_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut files = Vec::new();
        collect_rs_files(&src_root, &mut files);
        assert!(
            files.len() >= 50,
            "expected at least 50 Rust source files under {}, found {}",
            src_root.display(),
            files.len()
        );

        let mut sparse_calls = 0usize;
        let mut peer_connection_sparse_calls = 0usize;
        let mut offenders = Vec::new();
        for path in files {
            let rel = path.strip_prefix(&src_root).expect("path under src_root");
            let file_name = rel.file_name().and_then(|n| n.to_str()).unwrap_or("");
            // Skip dedicated test-only modules/directories (whose parent
            // `#[cfg(test)] mod ...;` gates the whole file or directory).
            // Intentionally keep `client_events/test.rs` and `node/testing_impl.rs`
            // scanned because they are compiled into production builds.
            let in_test_dir = rel.parent().is_some_and(|parent| {
                parent.components().any(|c| {
                    let s = c.as_os_str().to_str().unwrap_or("");
                    s == "tests" || s.ends_with("_tests")
                })
            });
            if in_test_dir || file_name == "tests.rs" || file_name.ends_with("_tests.rs") {
                continue;
            }
            let raw = std::fs::read_to_string(&path).expect("read source file");
            let stripped = crate::contract::source_pin_util::strip_comments_and_literals(&raw);
            let prod = strip_cfg_test_items(&stripped);
            let refs = find_lru_method_refs(&prod);
            let file_sparse = refs.iter().filter(|&&l| l == "LruCache::sparse").count();
            sparse_calls += file_sparse;
            if rel == std::path::Path::new("transport/peer_connection.rs") {
                peer_connection_sparse_calls = file_sparse;
            }
            let hits: Vec<_> = refs
                .into_iter()
                .filter(|label| *label != "LruCache::sparse")
                .collect();
            if !hits.is_empty() {
                offenders.push(format!("{}: {:?}", rel.display(), hits));
            }
        }

        assert_eq!(
            peer_connection_sparse_calls, 2,
            "expected both production LruCache::sparse calls in transport/peer_connection.rs \
             (after the #[cfg(test)] telemetry_test_counts field) to remain visible"
        );
        assert!(
            sparse_calls >= 31,
            "expected >= 31 production LruCache::sparse calls across crates/core/src, \
             found {sparse_calls}: pin may have missed production code"
        );
        assert!(
            offenders.is_empty(),
            "production code must use LruCache::sparse(cap) instead of eager \
             LruCache::new(cap) / LruCache::with_hasher(cap, ...):\n{}",
            offenders.join("\n")
        );
    }
}
