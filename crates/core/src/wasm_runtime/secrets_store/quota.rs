//! Per-user on-disk secret-byte quota tracking for the hosted-mode
//! inactive-user TTL and storage cap (P5 of #4381, #4561).
//!
//! The [`QuotaTracker`] is a process-global singleton (via [`USER_QUOTA_TRACKER`])
//! so all pooled `SecretsStore` instances sharing a `secrets_dir` see the same
//! per-user counters.

use std::path::{Path, PathBuf};

use dashmap::DashMap;
use freenet_stdlib::prelude::DelegateKey;

use super::user::UserId;

/// Default per-user secret-storage quota: 4 MiB of on-disk ciphertext per
/// [`UserId`], summed across every delegate that user has secrets under
/// (#4561, P5 of #4381). Bounds a single hosted visitor's disk footprint so
/// they cannot fill the node's disk. Operator-overridable via
/// `--per-user-secret-quota=BYTES` / `per-user-secret-quota` in config; `0`
/// disables enforcement entirely.
pub const DEFAULT_PER_USER_SECRET_QUOTA_BYTES: usize = 4 * 1024 * 1024;

/// Default inactivity TTL for hosted users (#4561, P5 of #4381): 30 days in
/// seconds. After this much real-calendar inactivity a hosted user's entire
/// per-user footprint is reclaimed by the background sweep, keeping a public
/// "try Freenet" node a transient demo with bounded storage. Operator-
/// overridable via `--per-user-inactive-ttl=SECS` / `per-user-inactive-ttl`
/// in config; `0` disables the sweep. Single source of truth for the in-code
/// default so the operator-facing default and the config fallback never drift.
pub const DEFAULT_PER_USER_INACTIVE_TTL_SECS: u64 = 2_592_000;

/// Maximum users reclaimed in ONE sweep pass (#4561, clock-fault blast-radius
/// guard). The reclaim is destructive, and the per-user eligibility test trusts
/// wall-clock `now`; a forward clock jump (NTP correcting a bad RTC, a date
/// misconfig, a VM restored from a skewed snapshot) would make EVERY user's age
/// suddenly exceed the TTL, so an unbounded pass could silently delete the whole
/// user base at once. Capping the pass bounds that blast radius and — paired
/// with a LOUD warn when the cap is hit — surfaces the anomaly so an operator
/// can intervene before more is lost. Sized generously: a normal idle backlog
/// (hundreds of genuinely-abandoned users) drains over a few hourly sweeps,
/// while a clock fault can never wipe more than this many users per pass. The
/// remainder is simply deferred to the next sweep (the reclaim is idempotent and
/// crash-safe, so deferral is free).
pub const MAX_RECLAIMS_PER_SWEEP: usize = 256;

/// Multiplier on the sweep interval defining the largest plausible gap between
/// two consecutive sweeps (#4561, clock-fault detector). If wall-clock `now`
/// advanced by MORE than `sweep_interval * this` since the previous sweep, the
/// clock almost certainly jumped forward (or the node was suspended/restored
/// across a long gap) rather than the interval having elapsed normally, so the
/// sweep SKIPS reclaim for that pass and warns. This catches a forward jump
/// BETWEEN sweeps before ANY delete happens, and conservatively skips a single
/// pass after legitimate long downtime (the users restamp on reconnect and the
/// next pass proceeds normally). 8× an hourly interval is 8h — comfortably above
/// jitter/missed-tick delay, well below a real multi-day skew.
pub const SWEEP_MAX_GAP_INTERVAL_MULTIPLE: u64 = 8;

/// Process-wide tracker of per-[`UserId`] on-disk secret-byte totals.
///
/// # Why this is a process-global rather than a per-store field
///
/// Each pooled `Executor<Runtime>` builds its OWN [`super::store::SecretsStore`] with its
/// own in-memory index, but they all write to the SAME `secrets_dir`. A quota
/// counter living on one store would diverge across executors exactly the way
/// the per-executor secret index did before the export fix walked the disk
/// instead (see [`super::store::SecretsStore::walk_scope_secrets_on_disk`]). So the per-user
/// totals must live in ONE structure every executor's store references. A
/// process-global `LazyLock<DashMap>` is the established pattern in this
/// subsystem for precisely this "shared across all pooled executors" need —
/// see the several `LazyLock<DashMap<...>>` statics in `native_api.rs`. The
/// `UserId` key is a globally-unique 32-byte hash, so cross-node/cross-delegate
/// collisions are impossible and a single global namespace is correct.
///
/// # Concurrency — the no-CAS safety is NON-LOCAL
///
/// Delegate execution is SERIAL: every delegate `process()` and the live
/// secret import run on the node's one delegate executor under its lock
/// (`RuntimePool`'s `PooledDelegateRunner`; before the delegate lane this was
/// the contract loop), so only one `store_secret` runs at a time node-wide
/// and the increment/decrement are never actually contended and a plain map would suffice for correctness. The per-user value
/// is held as an [`AtomicU64`](std::sync::atomic::AtomicU64) as cheap insurance
/// (and so reads never need the `DashMap` write path), but no compare-and-swap
/// is required precisely because of that serial-execution guarantee.
///
/// WARNING: this safety rests on a property OUTSIDE this module. Two things
/// would race if delegate `process()` were ever offloaded to run concurrently
/// across pooled executors:
///
/// 1. the load-then-store decrement in [`Self::sub_saturating`] (lost update),
///    and
/// 2. the check→commit gap in `store_secret` — the quota admission check reads
///    the total, then the counter is bumped only AFTER the rename, so two
///    concurrent admissions could both pass against the same pre-write total
///    and jointly exceed the limit.
///
/// If delegate execution ever becomes concurrent, BOTH the decrement and the
/// admission/commit must move to a real compare-and-swap (or a per-user lock);
/// an `AtomicU64` alone is not enough. Keep this guarantee in mind before
/// parallelizing the contract loop.
///
/// # Keying — `(secrets_dir, UserId)`, NOT `UserId` alone
///
/// The counter is keyed by the OWNING STORE's `base_path` (its `secrets_dir`)
/// PLUS the `UserId`. Pooled executors of one node all build their stores
/// against the SAME `secrets_dir`, so they still share a user's counter (the
/// shared-counter property). But two INDEPENDENT stores with DIFFERENT
/// `base_path`s — e.g. several simulated nodes in one test process, or a future
/// multi-store host — that happen to see the same hosted token (same `UserId`)
/// must NOT collide: each enforces against its OWN on-disk tree. Keying on
/// `UserId` alone made store B reuse store A's count instead of seeding against
/// B's disk, causing false rejections / under-counts. The `base_path`
/// namespaces them.
///
/// # Seeding
///
/// A user's entry is seeded LAZILY on first touch by summing their on-disk blob
/// sizes (see [`super::store::SecretsStore::seeded_user_total`]); thereafter every op is O(1).
///
/// The same structure, keyed by [`DelegateKey`] instead of [`UserId`], backs the
/// per-delegate Local-scope quota ([`LOCAL_QUOTA_TRACKER`]).
pub(super) struct QuotaTracker<K = UserId> {
    /// `(secrets_dir, K)` -> total on-disk footprint bytes that `K` holds under
    /// that store's tree. For a user: active blobs + `.keys`, across all
    /// delegates. For a Local delegate: see [`LOCAL_QUOTA_TRACKER`].
    pub(super) per_user_bytes: DashMap<(PathBuf, K), std::sync::atomic::AtomicU64>,
    /// Bumped by every invalidation. A seeding walk captures it first and
    /// inserts only if it is unchanged, so a total counted before an
    /// invalidation (and so possibly including files it deleted) is never
    /// inserted after it.
    generation: std::sync::atomic::AtomicU64,
}

impl<K: Clone + Eq + std::hash::Hash> QuotaTracker<K> {
    pub(super) fn new() -> Self {
        Self {
            per_user_bytes: crate::util::compact_dashmap(),
            generation: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// Current tracked total for `(base_path, user)`, or `None` if not yet
    /// seeded.
    pub(super) fn get(&self, base_path: &Path, user: &K) -> Option<u64> {
        // DashMap's `Borrow`-based lookup can't form a `&(PathBuf, UserId)` from
        // borrowed halves, so build the owned key. Allocation is on the
        // once-per-op quota path, not a hot inner loop.
        self.per_user_bytes
            .get(&(base_path.to_path_buf(), user.clone()))
            .map(|e| e.value().load(std::sync::atomic::Ordering::Relaxed))
    }

    /// Seed `(base_path, user)`'s tracked total to `bytes` only if absent.
    /// Idempotent: a concurrent/repeat seed leaves the existing value untouched,
    /// so a once-per-process disk walk can never clobber live accounting.
    pub(super) fn seed_if_absent(&self, base_path: &Path, user: K, bytes: u64) {
        self.per_user_bytes
            .entry((base_path.to_path_buf(), user))
            .or_insert_with(|| std::sync::atomic::AtomicU64::new(bytes));
    }

    /// The current invalidation generation; see [`Self::seed_if_unchanged`].
    pub(super) fn generation(&self) -> u64 {
        self.generation.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Seed like [`Self::seed_if_absent`], but only if no invalidation has
    /// happened since `generation` was read. Returns whether it inserted (or
    /// found) an entry.
    pub(super) fn seed_if_unchanged(
        &self,
        base_path: &Path,
        user: K,
        bytes: u64,
        generation: u64,
    ) -> bool {
        // Hold the map entry while checking, so an invalidation that bumps the
        // generation and then removes cannot interleave with the insert.
        let entry = self.per_user_bytes.entry((base_path.to_path_buf(), user));
        if self.generation() != generation {
            return false;
        }
        entry.or_insert_with(|| std::sync::atomic::AtomicU64::new(bytes));
        true
    }

    /// Add `delta` to the total (the entry MUST already be seeded).
    pub(super) fn add(&self, base_path: &Path, user: &K, delta: u64) {
        if let Some(e) = self
            .per_user_bytes
            .get(&(base_path.to_path_buf(), user.clone()))
        {
            e.value()
                .fetch_add(delta, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// Subtract `delta` from the total, saturating at 0 so a double-decrement or
    /// a removal of an untracked blob can never underflow.
    pub(super) fn sub_saturating(&self, base_path: &Path, user: &K, delta: u64) {
        if let Some(e) = self
            .per_user_bytes
            .get(&(base_path.to_path_buf(), user.clone()))
        {
            // Serial execution (one store op at a time node-wide) means this
            // load/store pair is never racing another writer; saturating_sub
            // is belt-and-suspenders against an accounting drift.
            let atomic = e.value();
            let cur = atomic.load(std::sync::atomic::Ordering::Relaxed);
            atomic.store(
                cur.saturating_sub(delta),
                std::sync::atomic::Ordering::Relaxed,
            );
        }
    }
}

impl<K: Clone + Eq + std::hash::Hash> QuotaTracker<K> {
    /// Apply a signed byte delta: positive adds, negative subtracts
    /// (saturating). A no-op for an unseeded entry.
    pub(super) fn apply_signed(&self, base_path: &Path, key: &K, delta: i128) {
        use std::cmp::Ordering;
        match delta.cmp(&0) {
            Ordering::Greater => self.add(base_path, key, delta as u64),
            Ordering::Less => self.sub_saturating(base_path, key, (-delta) as u64),
            Ordering::Equal => {}
        }
    }

    /// Drop `key`'s entry so the next admission re-seeds it from disk. Used
    /// after a write path that changes the footprint without maintaining the
    /// counter (import, restore, migration).
    pub(super) fn invalidate(&self, base_path: &Path, key: &K) {
        self.generation
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.per_user_bytes
            .remove(&(base_path.to_path_buf(), key.clone()));
    }

    /// Drop every entry under `base_path` (after a sweep that deleted files
    /// across many keys).
    pub(super) fn invalidate_all(&self, base_path: &Path) {
        self.generation
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.per_user_bytes.retain(|(p, _), _| p != base_path);
    }
}

/// The single process-wide quota tracker. Lazily initialized; shared by every
/// [`super::store::SecretsStore`] in the process (production pool executors and tests alike),
/// but namespaced per `secrets_dir` so stores over DIFFERENT trees don't collide.
pub(super) static USER_QUOTA_TRACKER: std::sync::LazyLock<QuotaTracker> =
    std::sync::LazyLock::new(QuotaTracker::new);

/// Default per-delegate quota for Local-scope ([`super::user::SecretScope::Local`])
/// secret storage: 64 MiB per delegate. Covers everything under the delegate's
/// Local directory except the hosted `users/` tree: value blobs, the `.keys`
/// enumeration registry, and `.snapshots/` history. Writes that would grow the
/// footprint past it are rejected; nothing is evicted. Operator-overridable via
/// `--local-delegate-secret-quota=BYTES` / `local-delegate-secret-quota`; `0`
/// disables enforcement.
pub const DEFAULT_LOCAL_DELEGATE_SECRET_QUOTA_BYTES: u64 = 64 * 1024 * 1024;

/// Every file in a Local delegate's footprint is charged in whole units of this
/// size (a 0-byte file costs one unit). A filesystem spends at least a block
/// and an inode per file, so charging by length alone would let a delegate
/// hold millions of tiny files inside the byte quota. At the default quota
/// this allows at most 16,384 files per delegate.
pub(super) const LOCAL_QUOTA_FILE_CHARGE_UNIT: u64 = 4096;

/// Quota charge for one file of `len` bytes: `len` rounded up to
/// [`LOCAL_QUOTA_FILE_CHARGE_UNIT`], minimum one unit.
pub(super) fn local_file_charge(len: u64) -> u64 {
    len.max(1)
        .div_ceil(LOCAL_QUOTA_FILE_CHARGE_UNIT)
        .saturating_mul(LOCAL_QUOTA_FILE_CHARGE_UNIT)
}

/// Process-wide per-delegate Local footprint counters, keyed by
/// `(secrets_dir, delegate key bytes)`. Same sharing and serial-execution reasoning as
/// [`USER_QUOTA_TRACKER`]. Seeded lazily from a disk walk of the delegate's
/// Local directory (excluding `users/`), so a restart rebuilds it from what is
/// actually on disk. `store_secret` and `remove_secret` keep it exact; every
/// other path that changes a Local footprint invalidates the entry instead.
pub(super) static LOCAL_QUOTA_TRACKER: std::sync::LazyLock<LocalQuotaTracker> =
    std::sync::LazyLock::new(|| LocalQuotaTracker(QuotaTracker::new()));

/// [`QuotaTracker`] for Local delegate footprints, addressed by the delegate's
/// key bytes (what names its directory) and not by the full `DelegateKey`: two
/// keys that differ only in code hash share one directory and so share one
/// counter.
pub(super) struct LocalQuotaTracker(QuotaTracker<[u8; 32]>);

fn dir_key(delegate: &DelegateKey) -> [u8; 32] {
    let mut out = [0u8; 32];
    let b = delegate.bytes();
    let n = b.len().min(32);
    out[..n].copy_from_slice(&b[..n]);
    out
}

impl LocalQuotaTracker {
    pub(super) fn get(&self, base_path: &Path, d: &DelegateKey) -> Option<u64> {
        self.0.get(base_path, &dir_key(d))
    }
    pub(super) fn generation(&self) -> u64 {
        self.0.generation()
    }
    pub(super) fn seed_if_unchanged(
        &self,
        base_path: &Path,
        d: DelegateKey,
        bytes: u64,
        generation: u64,
    ) -> bool {
        self.0
            .seed_if_unchanged(base_path, dir_key(&d), bytes, generation)
    }
    pub(super) fn sub_saturating(&self, base_path: &Path, d: &DelegateKey, delta: u64) {
        self.0.sub_saturating(base_path, &dir_key(d), delta);
    }
    pub(super) fn apply_signed(&self, base_path: &Path, d: &DelegateKey, delta: i128) {
        self.0.apply_signed(base_path, &dir_key(d), delta);
    }
    pub(super) fn invalidate(&self, base_path: &Path, d: &DelegateKey) {
        self.0.invalidate(base_path, &dir_key(d));
    }
    pub(super) fn invalidate_all(&self, base_path: &Path) {
        self.0.invalidate_all(base_path);
    }
}

/// Forget every Local delegate counter under `base_path`, so each re-seeds from
/// disk on its next write. Called after the snapshot sweep deletes history.
pub(crate) fn invalidate_local_quota_counters(base_path: &Path) {
    LOCAL_QUOTA_TRACKER.invalidate_all(base_path);
}

/// Apply a signed byte delta to a `(base_path, user)` footprint total: positive
/// → add, negative → saturating subtract. Used by `store_secret` to fold in the
/// value-blob delta and the `.keys`-registry delta (either can be negative on
/// an overwrite/registry-shrink). `i128` cannot overflow for any realistic
/// `u64` byte size pair.
pub(super) fn apply_signed_delta(base_path: &Path, user: &UserId, delta: i128) {
    USER_QUOTA_TRACKER.apply_signed(base_path, user, delta);
}

/// Captured under the pre-write borrow in `store_secret` and consumed after the
/// rename + `register_key` commit to update the per-user footprint counter. We
/// stat the value blob's old size and the `.keys` registry's old size BEFORE
/// the write, then re-stat the real post-write sizes to fold in exact deltas.
pub(super) struct QuotaCommit {
    pub(super) user_id: UserId,
    pub(super) old_blob_size: u64,
    pub(super) new_blob_size: u64,
    pub(super) old_keys_size: u64,
}

/// Test-only view of a `(base_path, user)`'s currently-tracked total (`None` if
/// unseeded). Lets a test observe the SHARED process-global counter directly —
/// including confirming a write through one store over a given `secrets_dir` is
/// visible to another store over the SAME dir (and isolated from a different
/// dir).
#[cfg(test)]
pub(crate) fn quota_tracked_total_for_test(base_path: &Path, user: &UserId) -> Option<u64> {
    USER_QUOTA_TRACKER.get(base_path, user)
}

/// Test-only reset of a single `(base_path, user)` tracker entry, so each quota
/// test starts from a clean slate against the process-global tracker regardless
/// of run order.
#[cfg(test)]
pub(crate) fn quota_reset_user_for_test(base_path: &Path, user: &UserId) {
    USER_QUOTA_TRACKER
        .per_user_bytes
        .remove(&(base_path.to_path_buf(), *user));
}

/// Test-only view of a delegate's tracked Local footprint (`None` if unseeded).
#[cfg(test)]
pub(crate) fn local_quota_tracked_for_test(
    base_path: &Path,
    delegate: &DelegateKey,
) -> Option<u64> {
    LOCAL_QUOTA_TRACKER.get(base_path, delegate)
}

/// Test-only reset of a delegate's Local counter, standing in for a process
/// restart (the counter is in-memory only).
#[cfg(test)]
pub(crate) fn local_quota_reset_for_test(base_path: &Path, delegate: &DelegateKey) {
    LOCAL_QUOTA_TRACKER.invalidate(base_path, delegate);
}
