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
//! - [`VERY_HOT_DASHMAP_SHARDS`] (32): process-global per-packet / per-log-event tables (4 KiB empty)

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

/// Shard count for process-global per-packet and per-log-event tables (4 KiB empty).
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

impl<K: Eq + Hash + Clone, S: BuildHasher + Clone> Clone for CompactDashSet<K, S> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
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
    fn compact_constructors_allocate_proportional_fixed_shard_arrays() {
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

        // Measure actual heap bytes allocated for each shard tier on this thread.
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
        let (stream_reg, stream_reg_bytes) = live_delta(|| {
            black_box(crate::transport::peer_connection::streaming::StreamRegistry::new())
        });

        assert!(conn_bytes.requested > 0);
        // Exact proportionality proves each constructor passed the intended shard count
        // (4 -> 8 -> 16 -> 32 shards).
        assert_eq!(default_bytes.requested, conn_bytes.requested * 2);
        assert_eq!(hot_bytes.requested, default_bytes.requested * 2);
        assert_eq!(vhot_bytes.requested, default_bytes.requested * 4);
        assert_eq!(dm_bytes.requested, default_bytes.requested);
        assert_eq!(dm_hot_bytes.requested, hot_bytes.requested);
        assert_eq!(set_bytes.requested, default_bytes.requested);
        assert_eq!(set_default_bytes.requested, default_bytes.requested);
        assert_eq!(set_hot_bytes.requested, hot_bytes.requested);
        // Per-connection StreamRegistry must stay at PER_CONN_DASHMAP_SHARDS (<= 1 KiB).
        assert_eq!(stream_reg_bytes.requested, conn_bytes.requested);
        assert!(
            default_bytes.requested <= 2048,
            "8-shard compact DashMap should stay <= 2 KiB, got {} B",
            default_bytes.requested
        );

        // Keep values live across all measurements before dropping.
        drop((
            m_conn,
            m_default,
            m_hot,
            m_vhot,
            dm,
            dm_hot,
            set,
            set_default,
            set_hot,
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
    }

    #[test]
    fn empty_origin_contracts_reuses_single_compact_allocation() {
        let a = crate::server::client_api::empty_origin_contracts();
        let (b, alloc_bytes) = crate::util::alloc_count::allocated_by(|| {
            crate::server::client_api::empty_origin_contracts()
        });
        assert!(
            std::sync::Arc::ptr_eq(a, b),
            "empty_origin_contracts must reuse a single shared Arc instead of allocating per request"
        );
        assert_eq!(
            alloc_bytes, 0,
            "subsequent empty_origin_contracts() calls must allocate 0 bytes"
        );
        assert!(a.is_empty());
    }

    /// Strip comments, string/char literals (replacing literal bodies with spaces),
    /// and `#[cfg(...test...)]`-gated items from Rust source so the production
    /// shard-count guard scans only production code tokens.
    fn strip_comments_literals_and_test_cfgs(src: &str) -> String {
        // Step 1: replace comments and string/char literal bodies with spaces
        // while preserving newlines so line numbers and column anchors remain intact.
        let bytes = src.as_bytes();
        let mut clean = String::with_capacity(src.len());
        let mut i = 0;
        while i < bytes.len() {
            if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'/' {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
                continue;
            }
            if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
                let mut depth = 1usize;
                i += 2;
                while i < bytes.len() && depth > 0 {
                    if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
                        depth += 1;
                        i += 2;
                    } else if i + 1 < bytes.len() && bytes[i] == b'*' && bytes[i + 1] == b'/' {
                        depth -= 1;
                        i += 2;
                    } else {
                        if bytes[i] == b'\n' {
                            clean.push('\n');
                        }
                        i += 1;
                    }
                }
                clean.push(' ');
                continue;
            }
            // Raw string literal: `r`, `br`, `cr` (not preceded by ident char) + `#*` + `"`
            let prev_ident =
                i > 0 && (bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
            let raw_plen = if !prev_ident && bytes[i] == b'r' {
                Some(1)
            } else if !prev_ident
                && i + 1 < bytes.len()
                && (bytes[i] == b'b' || bytes[i] == b'c')
                && bytes[i + 1] == b'r'
            {
                Some(2)
            } else {
                None
            };
            if let Some(plen) = raw_plen {
                let mut j = i + plen;
                let mut hashes = 0usize;
                while j < bytes.len() && bytes[j] == b'#' {
                    hashes += 1;
                    j += 1;
                }
                if j < bytes.len() && bytes[j] == b'"' {
                    j += 1;
                    while j < bytes.len() {
                        if bytes[j] == b'\n' {
                            clean.push('\n');
                        }
                        if bytes[j] == b'"'
                            && j + 1 + hashes <= bytes.len()
                            && bytes[j + 1..j + 1 + hashes].iter().all(|&b| b == b'#')
                        {
                            j += 1 + hashes;
                            break;
                        }
                        j += 1;
                    }
                    clean.push_str("\"\"");
                    i = j;
                    continue;
                }
            }
            if bytes[i] == b'"' {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\n' {
                        clean.push('\n');
                    }
                    if bytes[i] == b'\\' && i + 1 < bytes.len() {
                        let next = src[i + 1..].chars().next().unwrap();
                        i += 1 + next.len_utf8();
                        continue;
                    }
                    if bytes[i] == b'"' {
                        i += 1;
                        break;
                    }
                    i += src[i..].chars().next().unwrap().len_utf8();
                }
                clean.push_str("\"\"");
                continue;
            }
            if bytes[i] == b'\'' {
                let mut j = i + 1;
                let is_char_lit = if j < bytes.len() && bytes[j] == b'\\' {
                    j += 1;
                    if j < bytes.len() {
                        j += src[j..].chars().next().unwrap().len_utf8();
                        while j < bytes.len() && bytes[j] != b'\'' && bytes[j] != b'\n' {
                            j += src[j..].chars().next().unwrap().len_utf8();
                        }
                    }
                    j < bytes.len() && bytes[j] == b'\''
                } else if j < bytes.len() && bytes[j] != b'\'' && bytes[j] != b'\n' {
                    j += src[j..].chars().next().unwrap().len_utf8();
                    j < bytes.len() && bytes[j] == b'\''
                } else {
                    false
                };
                if is_char_lit {
                    clean.push_str("''");
                    i = j + 1;
                    continue;
                }
            }
            let ch = src[i..].chars().next().unwrap();
            clean.push(ch);
            i += ch.len_utf8();
        }

        // Step 2: drop items annotated with `#[cfg(...test...)]` (excluding `not(test)`).
        let cb = clean.as_bytes();
        let mut out = String::with_capacity(clean.len());
        let mut idx = 0;
        while idx < cb.len() {
            if cb[idx] == b'#' && idx + 1 < cb.len() && cb[idx + 1] == b'[' {
                // Find balanced `]` for this attribute.
                let mut attr_end = idx + 2;
                let mut bdepth = 1usize;
                while attr_end < cb.len() && bdepth > 0 {
                    if cb[attr_end] == b'[' {
                        bdepth += 1;
                    } else if cb[attr_end] == b']' {
                        bdepth -= 1;
                    }
                    attr_end += 1;
                }
                let attr_text = &clean[idx..attr_end];
                let compact_attr: String =
                    attr_text.chars().filter(|c| !c.is_whitespace()).collect();
                let is_test_cfg = compact_attr.starts_with("#[cfg(")
                    && !compact_attr.contains("not(test)")
                    && (compact_attr == "#[cfg(test)]"
                        || compact_attr.contains("any(test,")
                        || compact_attr.contains(",test)")
                        || compact_attr.contains("all(test,"));
                if is_test_cfg {
                    // Skip any stacked attributes immediately following this #[cfg(...)].
                    let mut skip = attr_end;
                    loop {
                        while skip < cb.len() && cb[skip].is_ascii_whitespace() {
                            if cb[skip] == b'\n' {
                                out.push('\n');
                            }
                            skip += 1;
                        }
                        if skip + 1 < cb.len() && cb[skip] == b'#' && cb[skip + 1] == b'[' {
                            skip += 2;
                            let mut d = 1usize;
                            while skip < cb.len() && d > 0 {
                                if cb[skip] == b'[' {
                                    d += 1;
                                } else if cb[skip] == b']' {
                                    d -= 1;
                                } else if cb[skip] == b'\n' {
                                    out.push('\n');
                                }
                                skip += 1;
                            }
                        } else {
                            break;
                        }
                    }
                    // Skip the gated item: either up to `;`, `,` (struct field), or balanced `{ ... }`.
                    let mut pdepth = 0usize;
                    let mut adepth = 0usize;
                    while skip < cb.len() {
                        let b = cb[skip];
                        if b == b'\n' {
                            out.push('\n');
                        }
                        match b {
                            b'(' | b'[' => pdepth += 1,
                            b')' | b']' => pdepth = pdepth.saturating_sub(1),
                            b'<' => adepth += 1,
                            b'>' if skip > 0 && cb[skip - 1] != b'-' && cb[skip - 1] != b'=' => {
                                adepth = adepth.saturating_sub(1);
                            }
                            b';' | b',' if pdepth == 0 && adepth == 0 => {
                                skip += 1;
                                break;
                            }
                            b'{' if pdepth == 0 => {
                                let mut brace = 1usize;
                                skip += 1;
                                while skip < cb.len() && brace > 0 {
                                    if cb[skip] == b'\n' {
                                        out.push('\n');
                                    }
                                    if cb[skip] == b'{' {
                                        brace += 1;
                                    } else if cb[skip] == b'}' {
                                        brace -= 1;
                                    }
                                    skip += 1;
                                }
                                break;
                            }
                            _ => {}
                        }
                        skip += 1;
                    }
                    idx = skip;
                    continue;
                }
            }
            let ch = clean[idx..].chars().next().unwrap();
            out.push(ch);
            idx += ch.len_utf8();
        }
        out
    }

    /// Return `(line_number, snippet)` for every forbidden default-shard DashMap/DashSet
    /// constructor in production code `src`.
    fn find_default_shard_dashmaps(src: &str) -> Vec<(usize, String)> {
        let stripped = strip_comments_literals_and_test_cfgs(src);
        let forbidden: &[(&str, &str)] = &[
            ("DashMap", "new"),
            ("DashMap", "default"),
            ("DashMap", "with_capacity"),
            ("DashMap", "with_hasher"),
            ("DashMap", "with_capacity_and_hasher"),
            ("DashSet", "new"),
            ("DashSet", "default"),
            ("DashSet", "with_capacity"),
            ("DashSet", "with_hasher"),
            ("DashSet", "with_capacity_and_hasher"),
            ("SharedContractIndex", "default"),
            ("SharedDelegateIndex", "default"),
            ("OriginContractMap", "default"),
        ];

        // Normalize whitespace around `::` and generic turbofish `<...>::` while
        // tracking line numbers via byte offsets in `stripped`.
        let bytes = stripped.as_bytes();
        let mut hits = Vec::new();
        for &(ty, method) in forbidden {
            let mut search_from = 0;
            while let Some(rel) = stripped[search_from..].find(ty) {
                let pos = search_from + rel;
                search_from = pos + ty.len();
                // Require word boundary before `ty` so `CompactDashSet` does not match `DashSet`.
                if pos > 0 && (bytes[pos - 1].is_ascii_alphanumeric() || bytes[pos - 1] == b'_') {
                    continue;
                }
                let mut j = pos + ty.len();
                // Allow optional generic args `<...>` (and closing `>` from `<DashMap<K, V>>`).
                let skip_ws = |idx: &mut usize| {
                    while *idx < bytes.len() && bytes[*idx].is_ascii_whitespace() {
                        *idx += 1;
                    }
                };
                skip_ws(&mut j);
                if j < bytes.len() && bytes[j] == b'<' {
                    let mut depth = 1usize;
                    j += 1;
                    while j < bytes.len() && depth > 0 {
                        if bytes[j] == b'<' {
                            depth += 1;
                        } else if bytes[j] == b'>' {
                            depth -= 1;
                        }
                        j += 1;
                    }
                    skip_ws(&mut j);
                }
                if j < bytes.len() && bytes[j] == b'>' {
                    j += 1;
                    skip_ws(&mut j);
                }
                if j + 1 >= bytes.len() || bytes[j] != b':' || bytes[j + 1] != b':' {
                    continue;
                }
                j += 2;
                skip_ws(&mut j);
                // Also handle `DashMap::<K, V>::new`
                if j < bytes.len() && bytes[j] == b'<' {
                    let mut depth = 1usize;
                    j += 1;
                    while j < bytes.len() && depth > 0 {
                        if bytes[j] == b'<' {
                            depth += 1;
                        } else if bytes[j] == b'>' {
                            depth -= 1;
                        }
                        j += 1;
                    }
                    skip_ws(&mut j);
                    if j + 1 >= bytes.len() || bytes[j] != b':' || bytes[j + 1] != b':' {
                        continue;
                    }
                    j += 2;
                    skip_ws(&mut j);
                }
                if !stripped[j..].starts_with(method) {
                    continue;
                }
                let after = j + method.len();
                if after < bytes.len()
                    && (bytes[after].is_ascii_alphanumeric() || bytes[after] == b'_')
                {
                    continue;
                }
                let line = stripped[..pos].bytes().filter(|&b| b == b'\n').count() + 1;
                hits.push((line, format!("{ty}::{method}")));
            }
        }
        hits
    }

    #[test]
    fn no_production_default_shard_dashmap_or_dashset_constructors() {
        // Self-checks: verify the scanner catches every forbidden form and ignores allowed forms.
        assert_eq!(
            find_default_shard_dashmaps("let m = DashMap::new();").len(),
            1
        );
        assert_eq!(
            find_default_shard_dashmaps("let m = <dashmap::DashMap<u8, u8>>::default();").len(),
            1
        );
        assert_eq!(
            find_default_shard_dashmaps("let m = DashMap::<u8, u8>::with_capacity(8);").len(),
            1
        );
        assert_eq!(
            find_default_shard_dashmaps(
                "static S: LazyLock<DashSet<u8>> = LazyLock::new(DashSet::new);"
            )
            .len(),
            1
        );
        assert_eq!(
            find_default_shard_dashmaps("let i = SharedContractIndex::default();").len(),
            1
        );
        assert!(
            find_default_shard_dashmaps(
                "let ok = CompactDashSet::new();\n\
                 let ok2 = DashMap::with_shard_amount(8);\n\
                 #[cfg(test)]\nmod t { fn f() { let _ = DashMap::new(); } }\n\
                 // DashMap::new() in comment\n\
                 let s = \"DashMap::new()\";"
            )
            .is_empty()
        );

        let src_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut stack = vec![src_root.clone()];
        let mut violations = Vec::new();
        let mut files_scanned = 0usize;

        while let Some(dir) = stack.pop() {
            for entry in std::fs::read_dir(&dir).expect("read src dir") {
                let entry = entry.expect("dir entry");
                let path = entry.path();
                if path.is_dir() {
                    let name = entry.file_name();
                    let name = name.to_string_lossy();
                    if name == "tests" || name == "pool_tests" {
                        continue;
                    }
                    stack.push(path);
                    continue;
                }
                if path.extension().and_then(|e| e.to_str()) != Some("rs") {
                    continue;
                }
                let rel = path
                    .strip_prefix(&src_root)
                    .unwrap()
                    .to_string_lossy()
                    .replace('\\', "/");
                if rel.ends_with("/tests.rs")
                    || rel.ends_with("_tests.rs")
                    || rel == "test_utils.rs"
                    || rel == "contract/executor/mock_runtime.rs"
                    || rel == "transport/in_memory_socket.rs"
                    || rel == "node/network_bridge/in_memory.rs"
                    || rel == "ring/topology_registry.rs"
                {
                    continue;
                }
                files_scanned += 1;
                let text = std::fs::read_to_string(&path).expect("read rs file");
                for (line, kind) in find_default_shard_dashmaps(&text) {
                    violations.push(format!("{rel}:{line} ({kind})"));
                }
            }
        }

        assert!(
            files_scanned > 50,
            "expected to scan >50 production files, only scanned {files_scanned}"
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
