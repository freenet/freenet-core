//! Compact `DashMap`, `DashSet`, and `DecisionDashMap` constructors.
//!
//! `dashmap`'s default shard count is `(available_parallelism() * 4).next_power_of_two()`:
//! 128 shards (~16 KiB of empty `CachePadded<RwLock<RawTable>>` slots) on a
//! 20-32 thread machine. Across ~60+ per-node maps and per-connection tables,
//! those empty shard arrays waste over 1 MiB per node (plus 16 KiB per peer
//! connection) before a single entry is inserted.
//!
//! Worse, `DecisionDashMap::default()` inherits `available_parallelism()` for
//! its shard count, which makes shard placement and iteration order vary across
//! host core counts under `simulation_tests`.
//!
//! Use these constructors everywhere in production code so shard counts stay
//! bounded in memory and deterministic across hosts:
//! - [`PER_CONN_DASHMAP_SHARDS`] (4): per-connection or single-key maps (512 B empty)
//! - [`COMPACT_DASHMAP_SHARDS`] (8): default for per-node and cold/bounded maps (1 KiB empty)
//! - [`HOT_DASHMAP_SHARDS`] (16): hot multi-task gateway maps (2 KiB empty)
//! - [`VERY_HOT_DASHMAP_SHARDS`] (32): process-global per-packet / per-log-event / WASM-host tables (4 KiB empty)

use std::borrow::Borrow;
use std::collections::hash_map::RandomState;
use std::fmt;
use std::hash::{BuildHasher, Hash};
use std::ops::Deref;

use dashmap::DashMap;

use crate::util::decision_hasher::{DecisionDashMap, DecisionHasher};

/// Shard count for per-connection or single-key maps (512 B empty).
/// Must be a power of two strictly greater than 1 (asserted by `dashmap`).
pub(crate) const PER_CONN_DASHMAP_SHARDS: usize = 4;

/// Default shard count for non-hot `DashMap` / `CompactDashSet` / `DecisionDashMap`
/// instances (1 KiB empty vs 16 KiB at 128 shards on a 20-32 thread host).
pub(crate) const COMPACT_DASHMAP_SHARDS: usize = 8;

/// Shard count for hot multi-task gateway tables (2 KiB empty).
pub(crate) const HOT_DASHMAP_SHARDS: usize = 16;

/// Shard count for process-global per-packet, per-log-event, and WASM-host
/// tables (4 KiB empty).
pub(crate) const VERY_HOT_DASHMAP_SHARDS: usize = 32;

/// Construct a `DashMap` with [`COMPACT_DASHMAP_SHARDS`] (8) shards.
#[inline]
pub(crate) fn compact_dashmap<K: Eq + Hash, V>() -> DashMap<K, V> {
    DashMap::with_shard_amount(COMPACT_DASHMAP_SHARDS)
}

/// Construct a `DashMap` with an explicit power-of-two `shards` count (`> 1`).
#[inline]
pub(crate) fn compact_dashmap_with_shards<K: Eq + Hash, V>(shards: usize) -> DashMap<K, V> {
    DashMap::with_shard_amount(shards)
}

/// Construct a `DecisionDashMap` with [`COMPACT_DASHMAP_SHARDS`] (8) fixed shards.
///
/// Fixing the shard count keeps both memory overhead low and iteration order
/// independent of host `available_parallelism()` under `simulation_tests`.
#[inline]
pub(crate) fn compact_decision_dashmap<K: Eq + Hash, V>() -> DecisionDashMap<K, V> {
    DashMap::with_hasher_and_shard_amount(DecisionHasher::default(), COMPACT_DASHMAP_SHARDS)
}

/// Construct a `DecisionDashMap` with an explicit fixed power-of-two `shards`
/// count (`> 1`) so hot gateway tables keep higher concurrency while remaining
/// deterministic across host core counts.
#[inline]
pub(crate) fn decision_dashmap_with_shards<K: Eq + Hash, V>(
    shards: usize,
) -> DecisionDashMap<K, V> {
    DashMap::with_hasher_and_shard_amount(DecisionHasher::default(), shards)
}

/// Concurrent hash set backed by `DashMap<K, (), S>` with a compact default
/// shard count.
///
/// `dashmap 6.2.1`'s `DashSet` does not expose `with_shard_amount`, so every
/// `DashSet::new()` / `DashSet::default()` allocates 128 shards (~16 KiB empty)
/// on a 20-32 thread host. `CompactDashSet` defaults to [`COMPACT_DASHMAP_SHARDS`]
/// (8 shards, ~1 KiB empty) and preserves `#[derive(Default)]` ergonomics on
/// owning structs.
pub(crate) struct CompactDashSet<K, S = RandomState> {
    inner: DashMap<K, (), S>,
}

impl<K: Eq + Hash, S: BuildHasher + Clone + Default> Default for CompactDashSet<K, S> {
    #[inline]
    fn default() -> Self {
        Self::with_hasher_and_shard_amount(S::default(), COMPACT_DASHMAP_SHARDS)
    }
}

impl<K: Eq + Hash + Clone, S: Clone> Clone for CompactDashSet<K, S> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }

    #[inline]
    fn clone_from(&mut self, source: &Self) {
        self.inner.clone_from(&source.inner);
    }
}

impl<K: Eq + Hash + fmt::Debug, S: BuildHasher + Clone> fmt::Debug for CompactDashSet<K, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut set = f.debug_set();
        for entry in self.iter() {
            set.entry(entry.key());
        }
        set.finish()
    }
}

impl<K: Eq + Hash> CompactDashSet<K, RandomState> {
    /// Create a new `CompactDashSet` with [`COMPACT_DASHMAP_SHARDS`] (8) shards.
    #[inline]
    pub(crate) fn new() -> Self {
        Self {
            inner: DashMap::with_shard_amount(COMPACT_DASHMAP_SHARDS),
        }
    }

    /// Create a new `CompactDashSet` with an explicit power-of-two shard count (`> 1`).
    #[inline]
    pub(crate) fn with_shard_amount(shard_amount: usize) -> Self {
        Self {
            inner: DashMap::with_shard_amount(shard_amount),
        }
    }
}

impl<K: Eq + Hash, S: BuildHasher + Clone> CompactDashSet<K, S> {
    /// Create a new `CompactDashSet` with a custom hasher and explicit shard count.
    #[inline]
    pub(crate) fn with_hasher_and_shard_amount(hasher: S, shard_amount: usize) -> Self {
        Self {
            inner: DashMap::with_hasher_and_shard_amount(hasher, shard_amount),
        }
    }

    /// Insert a value into the set. Returns `true` if the value was not already present.
    #[inline]
    pub(crate) fn insert(&self, value: K) -> bool {
        self.inner.insert(value, ()).is_none()
    }

    /// Remove a value from the set, returning it if it was present.
    #[inline]
    pub(crate) fn remove<Q>(&self, value: &Q) -> Option<K>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.inner.remove(value).map(|(k, ())| k)
    }

    /// Conditionally remove a value from the set if `f(&key)` returns `true`.
    #[inline]
    #[allow(dead_code)]
    pub(crate) fn remove_if<Q>(&self, value: &Q, f: impl FnOnce(&K) -> bool) -> Option<K>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.inner.remove_if(value, |k, _| f(k)).map(|(k, ())| k)
    }

    /// Returns `true` if the set contains `value`.
    #[inline]
    pub(crate) fn contains<Q>(&self, value: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.inner.contains_key(value)
    }

    /// Returns the number of elements currently in the set.
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.inner.len()
    }

    /// Returns `true` if the set contains no elements.
    #[inline]
    #[allow(dead_code)]
    pub(crate) fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    /// Removes all elements from the set.
    #[inline]
    #[allow(dead_code)]
    pub(crate) fn clear(&self) {
        self.inner.clear();
    }

    /// Retains only elements for which `f(&key)` returns `true`.
    #[inline]
    #[allow(dead_code)]
    pub(crate) fn retain(&self, mut f: impl FnMut(&K) -> bool) {
        self.inner.retain(|k, _| f(k));
    }

    /// Returns an iterator yielding shared references to keys in the set.
    #[inline]
    pub(crate) fn iter(&self) -> CompactDashSetIter<'_, K, S> {
        CompactDashSetIter {
            inner: self.inner.iter(),
        }
    }
}

/// Shared key guard yielded by [`CompactDashSet::iter`].
pub(crate) struct CompactDashSetRef<'a, K> {
    inner: dashmap::mapref::multiple::RefMulti<'a, K, ()>,
}

impl<K: Eq + Hash> CompactDashSetRef<'_, K> {
    #[inline]
    pub(crate) fn key(&self) -> &K {
        self.inner.key()
    }
}

impl<K: Eq + Hash> Deref for CompactDashSetRef<'_, K> {
    type Target = K;

    #[inline]
    fn deref(&self) -> &Self::Target {
        self.inner.key()
    }
}

/// Iterator over keys in a [`CompactDashSet`].
pub(crate) struct CompactDashSetIter<'a, K, S = RandomState> {
    inner: dashmap::iter::Iter<'a, K, (), S>,
}

impl<'a, K: Eq + Hash, S: BuildHasher + Clone> Iterator for CompactDashSetIter<'a, K, S> {
    type Item = CompactDashSetRef<'a, K>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next().map(|inner| CompactDashSetRef { inner })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compact_constructors_allocate_exact_fixed_shard_arrays() {
        use crate::util::alloc_count::live_delta;
        use std::hint::black_box;

        // Every constant must satisfy dashmap's power-of-two > 1 invariant.
        for shards in [
            PER_CONN_DASHMAP_SHARDS,
            COMPACT_DASHMAP_SHARDS,
            HOT_DASHMAP_SHARDS,
            VERY_HOT_DASHMAP_SHARDS,
        ] {
            assert!(
                shards > 1 && shards.is_power_of_two(),
                "invalid shards={shards}"
            );
        }

        // Anchor against an explicit 2-shard DashMap so every tier's exact shard
        // count (4, 8, 16, 32) is pinned regardless of host cache-line width
        // (32 B / 64 B / 128 B / 256 B) or core count.
        let (m_two, two_bytes) =
            live_delta(|| black_box(DashMap::<u64, u64>::with_shard_amount(2)));
        let (m_conn, conn_bytes) = live_delta(|| {
            black_box(compact_dashmap_with_shards::<u64, u64>(
                PER_CONN_DASHMAP_SHARDS,
            ))
        });
        let (m_default, default_bytes) = live_delta(|| black_box(compact_dashmap::<u64, u64>()));
        let (m_hot, hot_bytes) =
            live_delta(|| black_box(compact_dashmap_with_shards::<u64, u64>(HOT_DASHMAP_SHARDS)));
        let (m_vhot, vhot_bytes) = live_delta(|| {
            black_box(compact_dashmap_with_shards::<u64, u64>(
                VERY_HOT_DASHMAP_SHARDS,
            ))
        });
        let (dm, dm_bytes) = live_delta(|| black_box(compact_decision_dashmap::<u64, u64>()));
        let (dm_hot, dm_hot_bytes) =
            live_delta(|| black_box(decision_dashmap_with_shards::<u64, u64>(HOT_DASHMAP_SHARDS)));
        let (set, set_bytes) = live_delta(|| black_box(CompactDashSet::<u64>::new()));
        let (set_default, set_default_bytes) =
            live_delta(|| black_box(CompactDashSet::<u64>::default()));
        let (set_hot, set_hot_bytes) =
            live_delta(|| black_box(CompactDashSet::<u64>::with_shard_amount(HOT_DASHMAP_SHARDS)));
        let (set_cloned, set_cloned_bytes) = live_delta(|| black_box(set.clone()));
        let (set_hot_cloned, set_hot_cloned_bytes) = live_delta(|| black_box(set_hot.clone()));
        let (stream_reg, stream_reg_bytes) = live_delta(|| {
            black_box(crate::transport::peer_connection::streaming::StreamRegistry::new())
        });

        assert!(two_bytes.requested > 0);
        // Exact ratios against the 2-shard anchor prove the exact shard counts.
        assert_eq!(conn_bytes.requested, two_bytes.requested * 2); // 4 shards
        assert_eq!(default_bytes.requested, two_bytes.requested * 4); // 8 shards
        assert_eq!(hot_bytes.requested, two_bytes.requested * 8); // 16 shards
        assert_eq!(vhot_bytes.requested, two_bytes.requested * 16); // 32 shards
        assert_eq!(dm_bytes.requested, default_bytes.requested);
        assert_eq!(dm_hot_bytes.requested, hot_bytes.requested);
        assert_eq!(set_bytes.requested, default_bytes.requested);
        assert_eq!(set_default_bytes.requested, default_bytes.requested);
        assert_eq!(set_hot_bytes.requested, hot_bytes.requested);
        assert_eq!(
            set_cloned_bytes.requested, set_bytes.requested,
            "CompactDashSet::clone must preserve compact shard count"
        );
        assert_eq!(
            set_hot_cloned_bytes.requested, set_hot_bytes.requested,
            "CompactDashSet::clone must preserve non-default custom shard count"
        );
        // Per-connection StreamRegistry must stay at PER_CONN_DASHMAP_SHARDS (4 shards).
        assert_eq!(stream_reg_bytes.requested, conn_bytes.requested);

        // Keep values live across all measurements before dropping.
        drop((
            m_two,
            m_conn,
            m_default,
            m_hot,
            m_vhot,
            dm,
            dm_hot,
            set,
            set_default,
            set_hot,
            set_cloned,
            set_hot_cloned,
            stream_reg,
        ));
    }

    #[test]
    fn compact_dashset_operations_match_set_semantics() {
        let set: CompactDashSet<u64> = CompactDashSet::new();
        assert!(set.is_empty());
        assert_eq!(set.len(), 0);
        assert!(set.insert(10));
        assert!(!set.insert(10));
        assert!(set.insert(20));
        assert!(set.insert(30));
        assert_eq!(set.len(), 3);
        assert!(!set.is_empty());
        assert!(set.contains(&10));
        assert!(!set.contains(&99));

        // Verify Clone and clone_from preserve contents independently.
        let cloned = set.clone();
        assert_eq!(cloned.len(), 3);
        assert!(cloned.contains(&10) && cloned.contains(&20) && cloned.contains(&30));
        let mut target: CompactDashSet<u64> = CompactDashSet::new();
        target.insert(999);
        target.clone_from(&set);
        assert!(!target.contains(&999));
        assert_eq!(target.len(), 3);

        assert_eq!(set.remove(&20), Some(20));
        assert_eq!(set.remove(&20), None);
        assert_eq!(set.remove_if(&30, |v| *v == 999), None);
        assert!(set.contains(&30));
        assert_eq!(set.remove_if(&30, |v| *v == 30), Some(30));

        assert!(set.insert(40));
        set.retain(|v| *v >= 40);
        let collected: Vec<u64> = set.iter().map(|r| *r).collect();
        assert_eq!(collected, vec![40]);

        let dbg = format!("{set:?}");
        assert!(dbg.contains("40"), "unexpected Debug output: {dbg}");

        set.clear();
        assert!(set.is_empty());
        // Cloned copy must remain unaffected by mutations on original.
        assert_eq!(cloned.len(), 3);
    }

    const DIRECT_DASHMAP_METHODS: &[&str] = &[
        "new",
        "default",
        "with_capacity",
        "with_hasher",
        "with_capacity_and_hasher",
        "from_iter",
    ];

    const FORBIDDEN_DASHMAP_TYPES: &[(&str, &[&str])] = &[
        ("DashMap", DIRECT_DASHMAP_METHODS),
        ("DashSet", DIRECT_DASHMAP_METHODS),
        ("DecisionDashMap", DIRECT_DASHMAP_METHODS),
        ("RttRegistry", DIRECT_DASHMAP_METHODS),
        ("AttributionMeters", DIRECT_DASHMAP_METHODS),
        ("SharedContractIndex", &["default"]),
        ("SharedDelegateIndex", &["default"]),
        ("OriginContractMap", &["default"]),
        ("PendingPrompts", &["default"]),
        ("SharedInheritedOrigins", &["default"]),
        ("SharedNotifications", &["default"]),
        ("SharedSummaries", &["default"]),
        ("SharedClientCounts", &["default"]),
    ];

    /// Return forbidden default-shard DashMap/DashSet constructor labels found in
    /// comment-, literal-, and `#[cfg(test)]`-stripped production code `prod_code`.
    fn find_default_shard_dashmaps(prod_code: &str) -> Vec<String> {
        use super::super::byte_bounded_lru::tests::{read_ident, skip_angle_generics, skip_ws};

        let bytes = prod_code.as_bytes();
        let is_ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
        let mut hits = Vec::new();

        for &(ty, methods) in FORBIDDEN_DASHMAP_TYPES {
            for (pos, _) in prod_code.match_indices(ty) {
                let after_ty = pos + ty.len();
                // Require word boundaries so `CompactDashSet` does not match `DashSet`
                // and `DecisionDashMap` does not double-match `DashMap`.
                if (pos > 0 && is_ident(bytes[pos - 1]))
                    || (after_ty < bytes.len() && is_ident(bytes[after_ty]))
                {
                    continue;
                }
                let mut k = skip_ws(bytes, after_ty);

                // Handle optional generic args `<...>` (ignoring `->` arrows and nested delimiters).
                if bytes.get(k) == Some(&b'<') {
                    let Some(next) = skip_angle_generics(bytes, k) else {
                        continue;
                    };
                    k = skip_ws(bytes, next);
                }

                // Count how many enclosing wrapper angle brackets `<...>` close right
                // after `ty[...]` (e.g. `<DashMap<K, V>>::default()` has 1 outer `>`
                // with `ty` directly at the root; `<Arc<DashMap<K, V>>>::default()`
                // and `Arc::<DashMap<K, V>>::default()` have `ty` nested inside a wrapper).
                let mut wrapped_in_outer_type = false;
                let mut saw_as_default = false;
                if !prod_code[k..].starts_with("::") {
                    // Walk left across any path segments (`dashmap::DashMap`) to see
                    // whether `ty` sits immediately after a lone `<` (`<DashMap<...>>`)
                    // or nested inside an outer type (`<Arc<DashMap<...>>>` or `Arc::<DashMap<...>>`).
                    let mut left = pos;
                    loop {
                        while left > 0 && bytes[left - 1].is_ascii_whitespace() {
                            left -= 1;
                        }
                        if left >= 2 && bytes[left - 2] == b':' && bytes[left - 1] == b':' {
                            left -= 2;
                            while left > 0 && bytes[left - 1].is_ascii_whitespace() {
                                left -= 1;
                            }
                            while left > 0 && is_ident(bytes[left - 1]) {
                                left -= 1;
                            }
                            continue;
                        }
                        break;
                    }
                    let direct_qualified = if left > 0 && bytes[left - 1] == b'<' {
                        let mut before_lt = left - 1;
                        while before_lt > 0 && bytes[before_lt - 1].is_ascii_whitespace() {
                            before_lt -= 1;
                        }
                        let after_turbofish = before_lt >= 2
                            && bytes[before_lt - 2] == b':'
                            && bytes[before_lt - 1] == b':';
                        let after_wrapper_ident = before_lt > 0 && is_ident(bytes[before_lt - 1]);
                        !after_turbofish && !after_wrapper_ident
                    } else {
                        false
                    };
                    wrapped_in_outer_type = !direct_qualified;

                    // Consume closing `>` of enclosing generic wrapper(s), stopping if we
                    // reach `as [path::]Default>`.
                    while bytes.get(k) == Some(&b'>') {
                        k = skip_ws(bytes, k + 1);
                    }
                    let (kw, after_kw) = read_ident(bytes, k);
                    if kw == "as" {
                        let mut t = skip_ws(bytes, after_kw);
                        let mut last_seg = "";
                        while t < bytes.len() {
                            if prod_code[t..].starts_with("::") {
                                t = skip_ws(bytes, t + 2);
                                continue;
                            }
                            let (seg, next_t) = read_ident(bytes, t);
                            if seg.is_empty() {
                                break;
                            }
                            last_seg = seg;
                            t = skip_ws(bytes, next_t);
                        }
                        if last_seg == "Default" && bytes.get(t) == Some(&b'>') {
                            saw_as_default = true;
                            k = skip_ws(bytes, t + 1);
                        }
                    }
                }

                if !prod_code[k..].starts_with("::") {
                    continue;
                }
                k = skip_ws(bytes, k + 2);

                // Handle struct-level turbofish `DashMap::<K, V>::new()`.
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
                if saw_as_default {
                    if method == "default" {
                        hits.push(format!("<{ty} as Default>::default"));
                    }
                } else if wrapped_in_outer_type {
                    // When nested in an outer wrapper (`Arc::<DashMap<...>>::default()`,
                    // `<Arc<DashMap<...>>>::default()`), only `default` delegates to
                    // `DashMap::default()` (never flag `<Arc<DashMap<...>>>::new(...)`
                    // or `Wrapper::<DashMap<...>>::new()`).
                    if method == "default" {
                        hits.push(format!("wrapper<{ty}>::default"));
                    }
                } else if methods.contains(&method) {
                    hits.push(format!("{ty}::{method}"));
                }
            }
        }
        hits
    }

    /// Return `true` if a whitespace-stripped outer attribute requests `derive(...Default...)`
    /// (directly via `#[derive(...)]` or conditionally via `#[cfg_attr(..., derive(...))]`).
    fn attr_derives_default(attr_compact: &str) -> bool {
        fn derive_list_has_default(inner: &str) -> bool {
            inner
                .split(',')
                .any(|d| d == "Default" || d.ends_with("::Default"))
        }
        if let Some(inner) = attr_compact
            .strip_prefix("#[derive(")
            .and_then(|s| s.strip_suffix(")]"))
        {
            return derive_list_has_default(inner);
        }
        if let Some(cfg_body) = attr_compact
            .strip_prefix("#[cfg_attr(")
            .and_then(|s| s.strip_suffix(")]"))
        {
            let mut rest = cfg_body;
            while let Some(pos) = rest.find("derive(") {
                let after = &rest[pos + "derive(".len()..];
                if let Some(close) = after.find(')') {
                    if derive_list_has_default(&after[..close]) {
                        return true;
                    }
                    rest = &after[close + 1..];
                } else {
                    break;
                }
            }
        }
        false
    }

    /// Flag production `#[derive(...Default...)]` structs whose body contains a
    /// `DashMap`, `DashSet`, `DecisionDashMap`, or default-shard alias field
    /// (since derived `Default` silently allocates host-core-scaled shards).
    fn find_derive_default_dashmap_structs(prod_code: &str) -> Vec<String> {
        use super::super::byte_bounded_lru::tests::{read_ident, skip_angle_generics, skip_ws};

        let bytes = prod_code.as_bytes();
        let is_ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
        let mut hits = Vec::new();
        let mut i = 0;

        while i < bytes.len() {
            if bytes[i] == b'#' {
                let after_hash = skip_ws(bytes, i + 1);
                if bytes.get(after_hash) == Some(&b'[') {
                    // Collect all stacked outer attributes preceding an item.
                    let mut k = i;
                    let mut derives_default = false;
                    while k < bytes.len() && bytes[k] == b'#' {
                        let ah = skip_ws(bytes, k + 1);
                        if bytes.get(ah) != Some(&b'[') {
                            break;
                        }
                        let mut depth = 0usize;
                        let mut end = ah;
                        while end < bytes.len() {
                            if bytes[end] == b'[' {
                                depth += 1;
                            } else if bytes[end] == b']' {
                                depth = depth.saturating_sub(1);
                                if depth == 0 {
                                    break;
                                }
                            }
                            end += 1;
                        }
                        let attr_compact: String = prod_code[k..=end.min(bytes.len() - 1)]
                            .chars()
                            .filter(|c| !c.is_whitespace())
                            .collect();
                        if attr_derives_default(&attr_compact) {
                            derives_default = true;
                        }
                        k = skip_ws(bytes, end + 1);
                    }

                    if derives_default {
                        // Skip visibility (`pub`, `pub(crate)`, etc.) to check if this is a `struct`.
                        let mut s = k;
                        let (kw, next) = read_ident(bytes, s);
                        if kw == "pub" {
                            s = skip_ws(bytes, next);
                            if bytes.get(s) == Some(&b'(') {
                                let mut d = 0usize;
                                while s < bytes.len() {
                                    if bytes[s] == b'(' {
                                        d += 1;
                                    } else if bytes[s] == b')' {
                                        d = d.saturating_sub(1);
                                        if d == 0 {
                                            s += 1;
                                            break;
                                        }
                                    }
                                    s += 1;
                                }
                            }
                            s = skip_ws(bytes, s);
                        }
                        let (item_kw, after_item) = read_ident(bytes, s);
                        if item_kw == "struct" {
                            let name_start = skip_ws(bytes, after_item);
                            let (struct_name, after_name) = read_ident(bytes, name_start);
                            let mut body_scan = skip_ws(bytes, after_name);

                            // Skip optional generic parameter list `<...>` (handling `Fn()`,
                            // `[u8; 4]`, `const N: usize = { 4 }`, and `T = ()`).
                            if bytes.get(body_scan) == Some(&b'<') {
                                if let Some(next_pos) = skip_angle_generics(bytes, body_scan) {
                                    body_scan = skip_ws(bytes, next_pos);
                                }
                            }

                            // If a `where` clause precedes `{ ... }`, skip it while balancing
                            // `(...)`, `[...]`, `{...}`, and `<...>` inside bounds.
                            let (maybe_where, after_where) = read_ident(bytes, body_scan);
                            if maybe_where == "where" {
                                body_scan = skip_ws(bytes, after_where);
                                let mut pdepth = 0usize;
                                let mut bdepth = 0usize;
                                let mut adepth = 0usize;
                                while body_scan < bytes.len() {
                                    let b = bytes[body_scan];
                                    if pdepth == 0
                                        && bdepth == 0
                                        && adepth == 0
                                        && matches!(b, b'{' | b';')
                                    {
                                        break;
                                    }
                                    match b {
                                        b'(' => pdepth += 1,
                                        b')' => pdepth = pdepth.saturating_sub(1),
                                        b'[' => bdepth += 1,
                                        b']' => bdepth = bdepth.saturating_sub(1),
                                        b'<' => adepth += 1,
                                        b'>' if body_scan > 0 && bytes[body_scan - 1] != b'-' => {
                                            adepth = adepth.saturating_sub(1);
                                        }
                                        b'{' => {
                                            // Const-generic expr block inside a bound (`{ 4 }`).
                                            let mut d = 0usize;
                                            while body_scan < bytes.len() {
                                                if bytes[body_scan] == b'{' {
                                                    d += 1;
                                                } else if bytes[body_scan] == b'}' {
                                                    d = d.saturating_sub(1);
                                                    if d == 0 {
                                                        break;
                                                    }
                                                }
                                                body_scan += 1;
                                            }
                                        }
                                        _ => {}
                                    }
                                    body_scan += 1;
                                }
                            }

                            if let Some(&open) = bytes.get(body_scan)
                                && (open == b'{' || open == b'(')
                            {
                                let close = if open == b'{' { b'}' } else { b')' };
                                let body_start = body_scan;
                                let mut d = 0usize;
                                while body_scan < bytes.len() {
                                    if bytes[body_scan] == open {
                                        d += 1;
                                    } else if bytes[body_scan] == close {
                                        d = d.saturating_sub(1);
                                        if d == 0 {
                                            body_scan += 1;
                                            break;
                                        }
                                    }
                                    body_scan += 1;
                                }
                                let body = &prod_code[body_start..body_scan];
                                let body_bytes = body.as_bytes();
                                for &(ty, _) in FORBIDDEN_DASHMAP_TYPES {
                                    for (pos, _) in body.match_indices(ty) {
                                        let after = pos + ty.len();
                                        if (pos == 0 || !is_ident(body_bytes[pos - 1]))
                                            && (after == body_bytes.len()
                                                || !is_ident(body_bytes[after]))
                                        {
                                            hits.push(format!(
                                                "#[derive(Default)] struct {struct_name} contains {ty}"
                                            ));
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                    }
                    i = k.max(i + 1);
                    continue;
                }
            }
            i += 1;
        }
        hits
    }

    #[test]
    fn no_production_default_shard_dashmap_or_dashset_constructors() {
        use super::super::byte_bounded_lru::tests::strip_cfg_test_items;

        let strip_prod = |src: &str| {
            strip_cfg_test_items(
                &crate::contract::source_pin_util::strip_comments_and_literals(src),
            )
        };

        // Self-checks: verify every forbidden form is caught and allowed forms pass.
        for bad in [
            "fn f() { let _ = DashMap::new(); }",
            "fn f() { let _ = DashMap::from_iter([(1u8, 2u8)]); }",
            "fn f() { let _ = DashSet::from_iter([1u8]); }",
            "fn f() { let _ = <dashmap::DashMap<u8, u8>>::default(); }",
            "fn f() { let _ = <DashMap<u8, u8> as Default>::default(); }",
            "fn f() { let _ = <Arc<DashMap<u8, u8>>>::default(); }",
            "fn f() { let _ = <Arc<DashMap<u8, u8>> as Default>::default(); }",
            "fn f() { let _ = Arc::<DashMap<u8, u8>>::default(); }",
            "fn f() { let _ = Arc::<DashSet<u8>>::default(); }",
            "fn f() { let _ = Arc::<DecisionDashMap<u8, u8>>::default(); }",
            "fn f() { let _ = DashMap::<u8, fn() -> ()>::new(); }",
            "fn f() { let _ = DashMap::<u8, u8>::with_capacity(8); }",
            "static S: LazyLock<DashSet<u8>> = LazyLock::new(DashSet::new);",
            "fn f() { let _ = DecisionDashMap::new(); }",
            "fn f() { let _ = DecisionDashMap::default(); }",
            "fn f() { let _ = DecisionDashMap::<u8, u8>::default(); }",
            "fn f() { let _ = RttRegistry::new(); }",
            "fn f() { let _ = RttRegistry::default(); }",
            "fn f() { let _ = AttributionMeters::new(); }",
            "fn f() { let _ = SharedContractIndex::default(); }",
            "#[cfg(not(any(test, feature = \"foo\")))]\nfn prod_only() { let _ = DashMap::new(); }",
            "#[cfg(any(test, target_os = \"linux\"))]\nfn linux_prod() { let _ = DashMap::new(); }",
            "struct S { #[cfg(test)] f: u8 } fn after() { let _ = DashMap::new(); }",
        ] {
            let cleaned = strip_prod(bad);
            assert!(
                !find_default_shard_dashmaps(&cleaned).is_empty(),
                "guard missed forbidden constructor in: {bad}"
            );
        }

        let bad_derive = strip_prod(
            "#[derive(Debug, Default)]\nstruct Leaky { m: DashMap<u8, u8> }\n\
             #[derive(Default)]\nstruct LeakyTuple(Arc<DecisionDashMap<u8, u8>>);\n\
             #[derive(Default)]\nstruct LeakyGen<T = (), const N: usize = { 4 }> where T: Fn(u8) { t: T, m: DashMap<u8, [u8; N]> }\n\
             #[cfg_attr(feature = \"x\", derive(Default))]\nstruct LeakyCfgAttr { m: DashSet<u8> }",
        );
        assert_eq!(
            find_derive_default_dashmap_structs(&bad_derive).len(),
            4,
            "guard must catch #[derive(Default)] structs (including generics/where/cfg_attr)"
        );

        let allowed = strip_prod(
            "#[derive(Default)]\nstruct Good { s: CompactDashSet<u8> }\n\
             fn ok() {\n\
                 let _ = CompactDashSet::new();\n\
                 let _ = Wrapper::<DashMap<u8, u8>>::new();\n\
                 let _ = Wrapper::<(u8,), DashMap<u8, u8>>::new();\n\
                 let _ = Wrapper::<fn() -> u8, DashMap<u8, u8>>::new();\n\
                 let _ = <Arc<DashMap<u8, u8>>>::new(compact_dashmap());\n\
                 let _ = DashMap::with_shard_amount(8);\n\
                 let _ = DashMap::with_hasher_and_shard_amount(h, 8);\n\
             }\n\
             #[cfg(test)]\nmod t { #[derive(Default)] struct T(DashMap<u8, u8>); fn f() { let _ = DashMap::new(); } }\n\
             // DashMap::new() in comment\n\
             let s = \"DashMap::new()\";",
        );
        assert!(
            find_default_shard_dashmaps(&allowed).is_empty(),
            "false positive on allowed snippet: {:?}",
            find_default_shard_dashmaps(&allowed)
        );
        assert!(find_derive_default_dashmap_structs(&allowed).is_empty());

        let src_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut stack = vec![src_root.clone()];
        let mut violations = Vec::new();
        let mut files_scanned = 0usize;
        let mut compact_uses = 0usize;

        while let Some(dir) = stack.pop() {
            for entry in std::fs::read_dir(&dir).expect("read src dir") {
                let entry = entry.expect("dir entry");
                let path = entry.path();
                if path.is_dir() {
                    let name = entry.file_name();
                    let name = name.to_string_lossy();
                    if name == "tests" || name.ends_with("_tests") {
                        continue;
                    }
                    stack.push(path);
                    continue;
                }
                if path.extension().and_then(|e| e.to_str()) != Some("rs") {
                    continue;
                }
                let file_name = path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or_default();
                // Skip only files declared exclusively under `#[cfg(test)]`.
                if file_name == "tests.rs" || file_name.ends_with("_tests.rs") {
                    continue;
                }
                let rel = path
                    .strip_prefix(&src_root)
                    .unwrap()
                    .to_string_lossy()
                    .replace('\\', "/");
                files_scanned += 1;
                let text = std::fs::read_to_string(&path).expect("read rs file");
                let prod_code = strip_prod(&text);
                compact_uses += prod_code.matches("compact_dashmap").count()
                    + prod_code.matches("compact_decision_dashmap").count()
                    + prod_code.matches("decision_dashmap_with_shards").count()
                    + prod_code.matches("CompactDashSet::new").count()
                    + prod_code
                        .matches("CompactDashSet::with_shard_amount")
                        .count();
                for kind in find_default_shard_dashmaps(&prod_code) {
                    violations.push(format!("{rel}: {kind}"));
                }
                for kind in find_derive_default_dashmap_structs(&prod_code) {
                    violations.push(format!("{rel}: {kind}"));
                }
            }
        }

        assert!(
            files_scanned > 50,
            "expected to scan >50 production files, only scanned {files_scanned}"
        );
        assert!(
            compact_uses > 50,
            "canary: expected >50 production compact DashMap/DashSet call sites, found {compact_uses}"
        );
        assert!(
            violations.is_empty(),
            "Found production DashMap/DashSet constructors using host-core default shard count \
             (use crate::util::compact_dashmap / compact_dashmap_with_shards / \
             compact_decision_dashmap / CompactDashSet instead):\n{}",
            violations.join("\n")
        );
    }
}
