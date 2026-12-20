//! Implementation of native API's exported and available in the WASM modules.

use dashmap::DashMap;
use freenet_stdlib::prelude::{
    ContractInstanceId, ContractKey, DelegateKey, SecretsId, encode_secret_key_list,
};

use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

use super::contract_store::ContractStore;
use super::delegate_store::DelegateStore;
use super::runtime::InstanceInfo;
use super::secrets_store::{
    SecretScope, SecretStoreError, SecretsStore, UserId, UserSecretContext,
};
use crate::contract::storages::Storage;

/// This is a map of starting addresses of the instance memory space.
///
/// A hackish way of having the information necessary to compute the address
/// at which bytes must be written when calling host functions from the WASM modules.
pub(super) static MEM_ADDR: LazyLock<DashMap<InstanceId, InstanceInfo>> = LazyLock::new(|| {
    crate::util::compact_dashmap_with_shards(crate::util::VERY_HOT_DASHMAP_SHARDS)
});

/// One memoised secret read: the secret's 32-byte hash (the value that names
/// its on-disk file) paired with the plaintext that hash decrypted to. See
/// [`DelegateCallEnv::secret_read_memo`].
type SecretReadMemo = Option<([u8; 32], zeroize::Zeroizing<Vec<u8>>)>;

/// Per-instance delegate call environment.
///
/// The runtime populates this before calling the delegate's `process` function.
/// Host functions for context and secret access read/write through this.
/// After `process` returns, the runtime reads back the (possibly mutated) context
/// and removes the entry.
pub(super) static DELEGATE_ENV: LazyLock<DashMap<InstanceId, DelegateEnvSlot>> =
    LazyLock::new(|| crate::util::compact_dashmap_with_shards(crate::util::HOT_DASHMAP_SHARDS));

/// Instance ids whose delegate guest MAY STILL BE EXECUTING.
///
/// This exists because `DELEGATE_ENV` cannot answer the question that actually
/// matters. `DelegateEnvGuard::drop` removes the env on EVERY exit path of
/// `exec_inbound_with_env`, including the wall-clock-timeout `Err` — and on that
/// path the guest is still running on an abandoned `spawn_blocking` thread,
/// because `JoinHandle::abort()` cannot stop a closure that has started. So
/// `DELEGATE_ENV.contains_key(id)` tests "is an env still registered", while the
/// dangerous fact is "is a guest still running". Those were the same thing only
/// while the guest could not outlive the call, which stopped being true in
/// #5480.
///
/// One `RunningInstance` id is shared by every message in a batch
/// (`delegate/interface.rs`), so without this an error-tolerant batch loop could
/// insert a second env under an id whose first guest is still live, and the two
/// threads would alias the same `SecretsStore`, `context` and
/// `secret_read_memo`. The last of those holds decrypted secret plaintext, so
/// the consequence is cross-value disclosure, not merely a panic.
///
/// LIFETIME. An entry is added on the CALLING thread before the guest closure is
/// enqueued, and removed by a guard MOVED INTO that closure. That placement is
/// deliberate and both halves matter:
///
///  - Adding it inside the closure would leave a gap. `execute_wasm_blocking`
///    reports `QueuedTimeout` when its `started` flag is false, then aborts; if
///    that abort loses the race the closure runs anyway, so a registration made
///    inside it could land AFTER the caller had already returned and the next
///    message had passed its check.
///  - Removing it by dropping a captured guard covers both outcomes without a
///    leak: if the closure runs, the guard drops when the guest finishes
///    (including on panic-unwind); if `abort()` wins and the closure is dropped
///    UNRUN, its captures drop with it and the id clears — correctly, since no
///    guest ever ran.
///
/// The registration must therefore stay captured by the closure. Moving it out,
/// or dropping it before the guest returns, silently reintroduces the hazard.
pub(super) static LIVE_DELEGATE_GUESTS: LazyLock<crate::util::CompactDashSet<InstanceId>> =
    LazyLock::new(crate::util::CompactDashSet::new);

/// Shared, in-memory cache of `DelegateContext` bytes, one entry per delegate
/// and hosted user (see [`DelegateContextStore`]).
///
/// The delegate ABI exposes `ctx.write(...)` and `ctx.read()` as a way for a
/// delegate to stash state across `process()` calls — the canonical use is a
/// permission prompt: the delegate writes its `PendingPrompt` blob during the
/// call that emits `RequestUserInput`, then reads it back when the executor
/// re-enters with the user's `UserResponse`.
///
/// The runtime's per-call context `Vec` lives only for the duration of one
/// `inbound_app_message_as` invocation, so without persistence between calls
/// every prompt round-trip would lose its pending state and the delegate
/// would hit "received UserResponse with no pending context". This cache
/// closes that gap: `inbound_app_message_as` seeds its local `Vec` from here on
/// entry and stores the (possibly-mutated) `Vec` back on exit. Cleared on
/// `UnregisterDelegate` so an unregistered delegate can't accumulate state.
///
/// Concurrency — READ THIS BEFORE RELYING ON IT. An entry is last-write-wins
/// and every run of a delegate for the same user uses it (on a node that is
/// not hosted, that is every run), so it is only safe while at most ONE
/// `process()` per delegate is in flight. That property holds today, but
/// **the runtime does not provide it**: `prepare_delegate_call` takes no
/// per-delegate lock (its mutex guards the module cache, keyed by code hash),
/// `RuntimePool::execute_delegate_request` pops an arbitrary pooled executor
/// with no per-delegate affinity, and there is no per-delegate mutex anywhere
/// in `wasm_runtime::delegate`.
///
/// It is supplied entirely by the SERIAL `contract::contract_handling` loop:
/// both executor calls (`execute_delegate_request`, and `execute_delegate_hop`
/// for inter-delegate hops) sit inside
/// `handle_delegate_with_contract_requests`, which runs on that one loop, so a
/// second call for the same delegate cannot begin until the first returns.
///
/// The consequence, spelled out because an earlier version of this comment
/// credited the runtime and would have let someone remove the real protection
/// believing it was redundant: anything that lets a delegate's round-trip span
/// two loop iterations — parking it mid-prompt, deferring a contract op —
/// breaks this invariant and must bring its own per-delegate exclusion. A
/// parked run's entry is held by its park until it resumes, so a second run
/// started meanwhile would read no context, and whatever it wrote would be
/// overwritten when the parked run's context is put back. Silent state
/// corruption, not a crash.
///
/// Wrapped in `Arc` so a `RuntimePool` of `Runtime`s shares one cache: a
/// delegate's first call might run on executor A and its `UserResponse`
/// follow-up on executor B, so per-`Runtime` storage would have the same
/// locality bug as the per-call `Vec`.
///
/// TTL: each entry stores the `Instant` it was last written. On every
/// `inbound_app_message_as` call the loader prunes entries older than
/// `DELEGATE_CONTEXT_TTL`. Without this, a `RequestUserInput` whose
/// `UserResponse` never arrives (user dismisses the prompt, app crashes,
/// network partition) leaves bytes pinned until the matching
/// `UnregisterDelegate` — which may be never for long-lived delegates. The
/// AGENTS.md GC rule requires that any cleanup-exemption be time-bounded.
pub(crate) type DelegateContextCache = Arc<DelegateContextStore>;

/// The entries of a [`DelegateContextCache`] and the byte budget that bounds
/// them.
///
/// One entry per delegate and hosted user. The user is the one the run belongs
/// to: the user whose request ran the delegate, including a delegate reached
/// by a message from another delegate during that request. It is `None` on
/// a node that is not hosted, where every run shares one entry per delegate,
/// as it shares the node's `Local` secret scope. On a hosted node every
/// delegate run belongs to a user, so no run there uses the `None` entry.
///
/// Bounded in bytes, not only by the per-entry `DelegateContext::MAX_SIZE`:
/// the number of entries grows with delegates times users, and both are
/// chosen by clients. Each entry is charged its bytes plus
/// [`CACHE_ENTRY_OVERHEAD_BYTES`], so an empty-ish entry still counts and the
/// entry count is bounded by `budget / CACHE_ENTRY_OVERHEAD_BYTES`. Over budget,
/// the oldest entries are dropped until the total is at most the budget less
/// one part in [`DELEGATE_CONTEXT_LOW_WATER_DIVISOR`]. The entry being stored is
/// the newest, so it is dropped last, and always fits on its own (checked at
/// compile time next to the budget floor). Every drop is counted and reported
/// (see [`Self::evictions`]); a dropped entry reaches its delegate as a missing
/// context. A run that parks (on a user prompt, a related fetch or a network
/// contract operation) is not exposed to this: the contract loop takes its
/// entry out of the cache for the wait ([`Self::take`]) and the park holds it,
/// counted against the park byte budget, until the run resumes. The budget is
/// shared by all users: eviction affects only whether a context is present,
/// never whose bytes a run reads.
///
/// Not [`crate::util::byte_bounded_lru::ByteBoundedLruCache`], which this
/// shares its overhead floor with: this cache also expires entries by age and
/// removes every user's entry for one delegate at once, which that cache does
/// not provide.
///
/// One mutex over the whole map. Delegate runs are serial node-wide (see
/// [`DelegateContextCache`]), so it is not contended, and it keeps the byte
/// total exact.
pub(crate) struct DelegateContextStore {
    inner: std::sync::Mutex<ContextEntries>,
    budget: usize,
    evictions: AtomicU64,
    /// Restores that replaced an entry already present (see [`Self::restore`]).
    restore_overwrites: AtomicU64,
    /// When eviction was last reported, so a cache under sustained pressure
    /// logs once a minute rather than once per store.
    last_eviction_report: std::sync::Mutex<Option<tokio::time::Instant>>,
}

#[derive(Default)]
struct ContextEntries {
    slots: std::collections::HashMap<(DelegateKey, Option<UserId>), ContextSlot>,
    /// Sum of [`ContextSlot::charge`] over `slots`.
    charged: usize,
    /// Orders slots by store, oldest first. Timestamps can tie.
    next_seq: u64,
}

struct ContextSlot {
    entry: DelegateContextEntry,
    seq: u64,
}

impl ContextSlot {
    fn charge(&self) -> usize {
        self.entry.bytes.len() + crate::util::byte_bounded_lru::CACHE_ENTRY_OVERHEAD_BYTES
    }
}

/// Fallback total-RAM estimate (1 GiB) when the OS query fails, as the park
/// registry's budget uses.
pub(crate) const DELEGATE_CONTEXT_FALLBACK_TOTAL_RAM_BYTES: usize = 1024 * 1024 * 1024;
/// Fraction of host RAM the context cache may hold. Small on purpose: on a
/// 1 GiB host the floor applies, and the floor is sized to fit what the
/// node-wide cache ceiling (`cache_byte_budgets_are_aggregate_safe`) leaves
/// room for there. A parked run's context is held in its park entry, under
/// the park budget, so this cache does not need room for parked runs.
const DELEGATE_CONTEXT_RAM_DIVISOR: usize = 1024;
/// Floor of the budget: room for up to three maximum-size contexts on any host.
const MIN_DELEGATE_CONTEXT_BYTES: usize = 1280 * 1024;
const _: () = assert!(
    MIN_DELEGATE_CONTEXT_BYTES
        >= 3 * (freenet_stdlib::prelude::DelegateContext::MAX_SIZE
            + crate::util::byte_bounded_lru::CACHE_ENTRY_OVERHEAD_BYTES),
    "the floor must hold three maximum-size contexts"
);
/// Ceiling of the budget.
const MAX_DELEGATE_CONTEXT_BYTES: usize = 32 * 1024 * 1024;
/// Over budget, entries are dropped until the total is at most the budget less
/// one part in this many, so a full cache is not sorted on every store.
const DELEGATE_CONTEXT_LOW_WATER_DIVISOR: usize = 8;
const _: () = assert!(
    freenet_stdlib::prelude::DelegateContext::MAX_SIZE
        + crate::util::byte_bounded_lru::CACHE_ENTRY_OVERHEAD_BYTES
        <= MIN_DELEGATE_CONTEXT_BYTES
            - MIN_DELEGATE_CONTEXT_BYTES / DELEGATE_CONTEXT_LOW_WATER_DIVISOR,
    "the entry being stored must fit under the low-water mark on its own"
);
/// The context-cache budget a node with `total_ram` bytes gets.
pub(crate) fn delegate_context_budget_for(total_ram: usize) -> usize {
    (total_ram / DELEGATE_CONTEXT_RAM_DIVISOR)
        .clamp(MIN_DELEGATE_CONTEXT_BYTES, MAX_DELEGATE_CONTEXT_BYTES)
}

impl DelegateContextStore {
    pub(crate) fn with_budget(budget: usize) -> Self {
        Self {
            inner: std::sync::Mutex::new(ContextEntries::default()),
            budget,
            evictions: AtomicU64::new(0),
            restore_overwrites: AtomicU64::new(0),
            last_eviction_report: std::sync::Mutex::new(None),
        }
    }

    fn entries(&self) -> std::sync::MutexGuard<'_, ContextEntries> {
        // A poisoned lock means a holder panicked mid-update; the map is still
        // a valid map, and losing a context is the worst outcome of using it.
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn key(delegate: &DelegateKey, user: Option<&UserId>) -> (DelegateKey, Option<UserId>) {
        (delegate.clone(), user.copied())
    }

    /// The context bytes `user`'s last run of `delegate` left, if any.
    pub(crate) fn get(&self, delegate: &DelegateKey, user: Option<&UserId>) -> Option<Vec<u8>> {
        self.entries()
            .slots
            .get(&Self::key(delegate, user))
            .map(|slot| slot.entry.bytes.clone())
    }

    /// Store `bytes` as `user`'s context for `delegate`, then keep the cache
    /// within its budget. Entries at or above `DelegateContext::MAX_SIZE` are
    /// dropped (removing any prior slot) so callers can never read back a
    /// context that would trip `DelegateContext::new`.
    pub(crate) fn store(&self, delegate: &DelegateKey, user: Option<&UserId>, bytes: Vec<u8>) {
        if bytes.len() >= freenet_stdlib::prelude::DelegateContext::MAX_SIZE {
            tracing::warn!(
                delegate_key = %delegate,
                bytes = bytes.len(),
                max = freenet_stdlib::prelude::DelegateContext::MAX_SIZE,
                "Refusing to cache delegate context at or above DelegateContext::MAX_SIZE"
            );
            self.remove(delegate, user);
            return;
        }
        // Charged by length, so hold no spare capacity beyond it.
        let mut bytes = bytes;
        bytes.shrink_to_fit();
        let entry = DelegateContextEntry {
            bytes,
            last_write: tokio::time::Instant::now(),
        };
        let evicted = {
            let mut entries = self.entries();
            let seq = entries.next_seq;
            entries.next_seq += 1;
            Self::insert_slot(
                &mut entries,
                Self::key(delegate, user),
                ContextSlot { entry, seq },
            );
            self.enforce_budget(&mut entries)
        };
        self.report_evictions(evicted);
    }

    fn insert_slot(
        entries: &mut ContextEntries,
        key: (DelegateKey, Option<UserId>),
        slot: ContextSlot,
    ) {
        entries.charged += slot.charge();
        if let Some(old) = entries.slots.insert(key, slot) {
            entries.charged -= old.charge();
        }
    }

    fn remove_slot(entries: &mut ContextEntries, key: &(DelegateKey, Option<UserId>)) {
        if let Some(old) = entries.slots.remove(key) {
            entries.charged -= old.charge();
        }
    }

    /// Remove `user`'s context for `delegate` and return its bytes. A run
    /// that parks takes its context out this way, so the park holds it while
    /// the run waits; see [`Self::store`] for putting it back.
    pub(crate) fn take(&self, delegate: &DelegateKey, user: Option<&UserId>) -> Option<Vec<u8>> {
        let mut entries = self.entries();
        let slot = entries.slots.remove(&Self::key(delegate, user))?;
        entries.charged -= slot.charge();
        Some(slot.entry.bytes)
    }

    /// Put back a context a parked run left (see [`Self::take`]), as
    /// [`Self::store`] does: it becomes `user`'s context for `delegate`,
    /// replacing any entry already there, so the resumed run reads the
    /// context it left. Returns whether an entry was already there.
    ///
    /// The park exclusion should make that impossible: no run of a parked
    /// delegate starts until its park ends, so nothing writes the key in
    /// between. A replaced entry therefore means a path ran the delegate
    /// during its park. It is logged at warn the first time and at debug after
    /// that, and counted.
    pub(crate) fn restore(
        &self,
        delegate: &DelegateKey,
        user: Option<&UserId>,
        bytes: Vec<u8>,
    ) -> bool {
        let present = self
            .entries()
            .slots
            .contains_key(&Self::key(delegate, user));
        if present {
            let total = self
                .restore_overwrites
                .fetch_add(1, Ordering::Relaxed)
                .saturating_add(1);
            if total == 1 {
                tracing::warn!(
                    delegate_key = %delegate,
                    "A parked run's delegate context replaced an entry written \
                     during its park. Logged once at warn; later ones at debug"
                );
            } else {
                tracing::debug!(
                    delegate_key = %delegate,
                    total,
                    "A parked run's delegate context replaced an entry written \
                     during its park"
                );
            }
        }
        self.store(delegate, user, bytes);
        present
    }

    /// Drop `user`'s context for `delegate`.
    pub(crate) fn remove(&self, delegate: &DelegateKey, user: Option<&UserId>) {
        Self::remove_slot(&mut self.entries(), &Self::key(delegate, user));
    }

    /// Drop every user's context for `delegate` (the delegate was unregistered).
    pub(crate) fn remove_delegate(&self, delegate: &DelegateKey) {
        let mut entries = self.entries();
        let keys: Vec<_> = entries
            .slots
            .keys()
            .filter(|(key, _)| key == delegate)
            .cloned()
            .collect();
        for key in keys {
            Self::remove_slot(&mut entries, &key);
        }
    }

    /// Drop entries older than `DELEGATE_CONTEXT_TTL`. Dropping only shrinks
    /// the cache, so the budget needs no enforcing here.
    pub(crate) fn prune_expired(&self) {
        let now = tokio::time::Instant::now();
        let mut entries = self.entries();
        let expired: Vec<_> = entries
            .slots
            .iter()
            .filter(|(_, slot)| now.duration_since(slot.entry.last_write) >= DELEGATE_CONTEXT_TTL)
            .map(|(key, _)| key.clone())
            .collect();
        for key in expired {
            Self::remove_slot(&mut entries, &key);
        }
    }

    /// Bytes charged across all entries (payload plus per-entry overhead).
    #[cfg(test)]
    pub(crate) fn total_bytes(&self) -> usize {
        self.entries().charged
    }

    /// Entries dropped for the budget since start.
    pub(crate) fn evictions(&self) -> u64 {
        self.evictions.load(Ordering::Relaxed)
    }

    /// Over budget, drop the oldest entries down to the low-water mark.
    /// Returns how many were dropped.
    fn enforce_budget(&self, entries: &mut ContextEntries) -> usize {
        if entries.charged <= self.budget {
            return 0;
        }
        let target = self.budget - self.budget / DELEGATE_CONTEXT_LOW_WATER_DIVISOR;
        let mut by_age: Vec<_> = entries
            .slots
            .iter()
            .map(|(key, slot)| (slot.seq, key.clone()))
            .collect();
        by_age.sort_unstable_by_key(|(seq, _)| *seq);
        let mut dropped = 0;
        for (_, key) in by_age {
            if entries.charged <= target {
                break;
            }
            Self::remove_slot(entries, &key);
            dropped += 1;
        }
        self.evictions.fetch_add(dropped as u64, Ordering::Relaxed);
        dropped
    }

    /// Report evictions visibly in release builds, at most once a minute.
    fn report_evictions(&self, dropped: usize) {
        if dropped == 0 {
            return;
        }
        let now = tokio::time::Instant::now();
        let mut last = self
            .last_eviction_report
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if last.is_some_and(|at| now.duration_since(at) < std::time::Duration::from_secs(60)) {
            return;
        }
        *last = Some(now);
        tracing::info!(
            dropped,
            total_evictions = self.evictions(),
            budget = self.budget,
            "Delegate context cache over budget: dropped contexts"
        );
    }

    /// Whether `user` has a context for `delegate`.
    #[cfg(test)]
    pub(crate) fn contains(&self, delegate: &DelegateKey, user: Option<&UserId>) -> bool {
        self.entries()
            .slots
            .contains_key(&Self::key(delegate, user))
    }

    /// Whether any user has a context for `delegate`.
    #[cfg(test)]
    pub(crate) fn contains_delegate(&self, delegate: &DelegateKey) -> bool {
        self.entries().slots.keys().any(|(key, _)| key == delegate)
    }

    /// Insert an entry as-is (its own `last_write`), for tests.
    #[cfg(test)]
    pub(crate) fn insert_for_test(
        &self,
        delegate: &DelegateKey,
        user: Option<&UserId>,
        entry: DelegateContextEntry,
    ) {
        let mut entries = self.entries();
        let seq = entries.next_seq;
        entries.next_seq += 1;
        let slot = ContextSlot { entry, seq };
        Self::insert_slot(&mut entries, Self::key(delegate, user), slot);
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.entries().slots.len()
    }
}

#[derive(Clone)]
pub(crate) struct DelegateContextEntry {
    pub bytes: Vec<u8>,
    /// Last-write timestamp for TTL eviction. `tokio::time::Instant` (not
    /// `std::time::Instant`) so test code using `tokio::time::pause` /
    /// `tokio::time::advance` can drive the eviction sweep deterministically,
    /// matching the convention used by `RealTime` in `simulation/time.rs`.
    pub last_write: tokio::time::Instant,
}

/// How long an unconsumed delegate context survives in the cache.
///
/// 10 minutes is comfortably longer than any reasonable interactive
/// `RequestUserInput → UserResponse` round-trip (the prompt itself
/// auto-denies at 60 s; users who walk away typically come back within
/// seconds-to-minutes), and shorter than the lifetime of any real
/// long-lived registered delegate, so genuine in-flight prompts never
/// expire prematurely. If a future delegate needs context to survive
/// across longer gaps, that's a sign it should persist via its own
/// secret store rather than relying on this ephemeral cache.
pub(crate) const DELEGATE_CONTEXT_TTL: std::time::Duration =
    std::time::Duration::from_secs(10 * 60);

/// A context cache whose budget is sized from this host's RAM. Read once, at
/// construction, as the park registry's budget is.
pub(crate) fn new_delegate_context_cache() -> DelegateContextCache {
    let host_ram =
        super::read_total_ram_bytes().unwrap_or(DELEGATE_CONTEXT_FALLBACK_TOTAL_RAM_BYTES);
    new_delegate_context_cache_with_memory_limit(host_ram)
}

/// A context cache whose budget is sized from an explicit `memory_limit` in
/// bytes (used by `RuntimePool::new` so desktop peers apply their memory
/// profile cap).
pub(crate) fn new_delegate_context_cache_with_memory_limit(
    memory_limit: usize,
) -> DelegateContextCache {
    Arc::new(DelegateContextStore::with_budget(
        delegate_context_budget_for(memory_limit),
    ))
}

/// Drop entries whose last write is older than `DELEGATE_CONTEXT_TTL`.
///
/// Called from `inbound_app_message_as` so eviction is amortised across normal
/// delegate activity — no background sweep task and no extra lock contention
/// when the node is idle.
pub(crate) fn prune_expired_contexts(cache: &DelegateContextCache) {
    cache.prune_expired();
}

/// One entry in a node's [`SharedInheritedOrigins`]: a child delegate's
/// inherited contracts plus TTL metadata.
///
/// Why a TTL: the map is cleaned only on `UnregisterDelegate`, which children
/// created via `create_delegate` rarely receive — they are spawned inside the
/// parent's WASM and have no lifecycle owner. Without a TTL their entries pin
/// forever, which the AGENTS.md "cleanup must be time-bounded" rule forbids.
///
/// How it expires: `last_access` is refreshed on every message delivered to the
/// delegate (a sliding idle TTL), so an active child keeps its origin. The
/// `created_at` cap drops the entry at a fixed age regardless, so an always-busy
/// entry can't be refreshed forever.
///
/// An already-registered child is never given an entry by `create_delegate`,
/// so after a restart or expiry it stays without one.
///
/// Dropping an entry never loses identity: secrets live in the SecretsStore
/// keyed by delegate key (not here) and the DEK is re-derived from the node KEK.
/// `tokio::time::Instant` mirrors [`DelegateContextEntry`].
#[derive(Clone)]
pub(crate) struct InheritedOriginsEntry {
    pub origins: Vec<ContractInstanceId>,
    /// Creation time — anchors the absolute `MAX_AGE` cap.
    pub created_at: tokio::time::Instant,
    /// Last message delivered to this delegate; drives the sliding idle TTL.
    pub last_access: tokio::time::Instant,
}

impl InheritedOriginsEntry {
    /// Fresh entry whose creation and last-access stamps are both "now".
    pub(crate) fn new(origins: Vec<ContractInstanceId>) -> Self {
        let now = tokio::time::Instant::now();
        Self {
            origins,
            created_at: now,
            last_access: now,
        }
    }
}

/// Idle TTL: drop an entry after this long with no message delivered to the
/// child. 7 days — a child messaged daily keeps its origin; one idle a full week
/// is reclaimed. The interactive WebSocket path supplies the origin fresh and
/// never reads this map, so only autonomous child messaging is affected.
pub(crate) const DELEGATE_INHERITED_ORIGINS_TTL: std::time::Duration =
    std::time::Duration::from_secs(7 * 24 * 60 * 60);

/// Absolute cap from `created_at`: drop the entry at this age no matter how
/// active, so the sliding refresh can't keep it alive forever (AGENTS.md). 30
/// days.
pub(crate) const DELEGATE_INHERITED_ORIGINS_MAX_AGE: std::time::Duration =
    std::time::Duration::from_secs(30 * 24 * 60 * 60);

/// Tracks message origins inherited by child delegates from their parent.
/// When a delegate with an origin contract creates a child, the child inherits
/// the same origin so it can interact with the same app context.
/// DelegateKey (child) → inherited origins + TTL metadata.
///
/// This is injected state, not a process-global: `Runtime` owns one and
/// `RuntimePool` clones the `Arc` into every executor, so a node's executors
/// share one map while separate nodes in the same process each get their own.
///
/// Per-node is the correct scope because this map is an **authorization**
/// input — `resolve_message_origin` reads it to decide which contract a
/// delegate message is attributed to, which in turn decides what that delegate
/// may access. A `DelegateKey` is derived from the delegate's code and params,
/// so two nodes running the same delegate code necessarily collide on the key;
/// under a `static`, one node's attestations would be visible as another's.
///
/// No production configuration reaches that: a node is a process (one
/// `RuntimePool` per node), and the simulation runner cannot create delegates
/// at all — it uses `MockWasmRuntime`, whose `execute_delegate_request` returns
/// "delegates not supported". The scope is per-node because that is what this
/// state is, not because a live cross-node leak depended on it.
///
/// What the `static` did cause is test flakiness: it made the map's contents
/// depend on whatever else shared the process, which is what made
/// `test_create_delegate_non_attested_still_counts_toward_node_limit` flaky
/// (#4813).
pub(crate) type SharedInheritedOrigins = Arc<DashMap<DelegateKey, InheritedOriginsEntry>>;

pub(crate) fn new_inherited_origins() -> SharedInheritedOrigins {
    Arc::new(crate::util::compact_dashmap())
}

/// Drop entries idle past `..._TTL` or older than `..._MAX_AGE`, measured
/// against `now`. Kept separate from `prune_expired_inherited_origins` so tests
/// can pass their own map and their own `now` — they build old timestamps by
/// adding to a base time, rather than subtracting days from `Instant::now()`,
/// which can fail on a machine that has only been running a short time (e.g. CI).
pub(crate) fn prune_inherited_origins_at(
    map: &DashMap<DelegateKey, InheritedOriginsEntry>,
    now: tokio::time::Instant,
) {
    map.retain(|_, entry| {
        now.duration_since(entry.last_access) < DELEGATE_INHERITED_ORIGINS_TTL
            && now.duration_since(entry.created_at) < DELEGATE_INHERITED_ORIGINS_MAX_AGE
    });
}

/// Sweep this node's map. Called amortised from `inbound_app_message_as` (no
/// background task). O(n) per call, but n ≤ `MAX_CREATED_DELEGATES_PER_NODE`.
pub(crate) fn prune_expired_inherited_origins(map: &SharedInheritedOrigins) {
    prune_inherited_origins_at(map, tokio::time::Instant::now());
}

/// Set one delegate's `last_access` to `now`, if it has an entry. Kept separate
/// from the global wrapper for the same testing reason as
/// [`prune_inherited_origins_at`] (a caller-supplied `now`).
pub(crate) fn touch_inherited_origin_at(
    map: &DashMap<DelegateKey, InheritedOriginsEntry>,
    delegate_key: &DelegateKey,
    now: tokio::time::Instant,
) {
    if let Some(mut entry) = map.get_mut(delegate_key) {
        entry.last_access = now;
    }
}

/// Refresh a delegate's inherited-origin liveness. Called from
/// `inbound_app_message_as` for every delivered message — including inter-delegate
/// calls that never read the inherited origin — so any still-alive child keeps
/// its origin. No-op if the delegate has no entry; still bounded by the MAX_AGE
/// cap.
pub(crate) fn touch_inherited_origin(map: &SharedInheritedOrigins, delegate_key: &DelegateKey) {
    touch_inherited_origin_at(map, delegate_key, tokio::time::Instant::now());
}

/// Per-node record of the delegates created via the `create_delegate` host
/// function. Its size enforces `MAX_CREATED_DELEGATES_PER_NODE` regardless of
/// attestation status. `UnregisterDelegate` releases a key's slot so it can be
/// reused.
///
/// It holds the keys, not a bare count, so a slot is released only for a key
/// that holds one.
///
/// Bounded by the cap: a key is recorded only after the cap check in
/// `create_delegate_sync`, so the set holds at most
/// `MAX_CREATED_DELEGATES_PER_NODE` keys plus the bounded overshoot that check
/// documents. It is not persisted: after a restart nothing is counted, exactly
/// as the count it replaces started at zero.
///
/// This is injected state, not a process-global: `Runtime` owns one and
/// `RuntimePool` clones the `Arc` into every executor, so the executors of a
/// single node share one record while separate nodes in the same process (today,
/// only the test suite) each get their own. A `static` here would make the
/// "per-node" limit a per-*process* limit, so concurrent tests observed each
/// other's creations.
///
/// In production the two coincide — a node is a process — so this scoping is a
/// no-op there; it is the correct shape for per-node state rather than a fix for
/// a live production limit bug.
pub(crate) type SharedDelegateCounter = Arc<CreatedDelegates>;

pub(crate) fn new_delegate_counter() -> SharedDelegateCounter {
    Arc::new(CreatedDelegates::default())
}

/// See [`SharedDelegateCounter`].
#[derive(Debug, Default)]
pub(crate) struct CreatedDelegates {
    keys: crate::util::CompactDashSet<DelegateKey>,
}

impl CreatedDelegates {
    /// How many created delegates currently hold a slot.
    pub(crate) fn count(&self) -> usize {
        self.keys.len()
    }

    /// Record that `key` was created. A key already recorded keeps its one
    /// slot: creating the same child twice stores one delegate.
    pub(crate) fn record(&self, key: DelegateKey) {
        self.keys.insert(key);
    }

    /// Whether `key` holds a slot.
    #[cfg(test)]
    pub(crate) fn contains(&self, key: &DelegateKey) -> bool {
        self.keys.contains(key)
    }
}

/// Release the slot `key` holds in a node's created-delegate record.
///
/// Returns whether a slot was released. `false` means `key` was not a
/// delegate this node counted: one an app registered directly, one created
/// before the last restart, or a key that was never registered.
///
/// The removal is one atomic step on the set, so two concurrent unregisters of
/// the same key (pool executors share this record) release its slot once.
pub(crate) fn release_created_delegate_slot(
    counter: &SharedDelegateCounter,
    key: &DelegateKey,
) -> bool {
    counter.keys.remove(key).is_some()
}

// Thread-local tracking of the currently-executing delegate instance ID.
// Set before a WASM process() call, cleared after. This allows the new
// context/secret host functions to find the right DelegateCallEnv without
// needing the delegate to pass an explicit ID (which requires stdlib changes).
thread_local! {
    pub(super) static CURRENT_DELEGATE_INSTANCE: std::cell::Cell<InstanceId> =
        const { std::cell::Cell::new(-1) };
}

pub(super) type InstanceId = i64;

/// The single allocator for WASM instance ids.
///
/// [`MEM_ADDR`], [`DELEGATE_ENV`] and [`CONTRACT_IO`] are process-GLOBAL maps
/// keyed by instance id, so the id namespace is process-global too: two engines
/// alive at the same time (two simulated nodes, two pooled executors, or two
/// tests running in parallel in one test binary) must never be issued the same
/// id. Every id therefore comes from this one counter, handed out by
/// [`next_instance_id`] inside `WasmEngine::create_instance` and returned in
/// the `InstanceHandle`, so no CALLER of `create_instance` can pick an id.
///
/// Scope, stated precisely: this closes the `create_instance` surface. The
/// WASM ABI is a separate id surface. Four host functions
/// (`__frnt__logger__info`, `__frnt__rand__rand_bytes`,
/// `__frnt__time__utc_now`, `__frnt__fill_buffer`) still take an instance id
/// parameter, because it is part of the guest ABI, but the host ignores it and
/// uses the instance the store recorded at guest entry
/// (`HostState::calling_instance` in `wasmtime_engine.rs`). Do not reintroduce
/// a lookup keyed by a guest-supplied id.
///
/// Nor is it a type-level guarantee. `InstanceHandle.id` is `pub(super)`, so
/// anything inside `wasm_runtime` can still construct a handle with a chosen id
/// and hand it to `drop_instance`; `delegate/test.rs` does exactly that twice,
/// harmlessly, because `process_outbound` binds the handle as `_handle` and
/// never touches these maps. What the signature closes is the `create_instance`
/// parameter, which is where every id that actually reached these maps came
/// from.
///
/// Regression this shape prevents (#4213 / #5023): `create_instance` used to
/// take a caller-supplied id, and the engine unit tests passed hand-picked ones
/// (`0..10_001`, `0..STORE_REFRESH_THRESHOLD`, `999`, ...). Their
/// `drop_instance` then removed the `MEM_ADDR` entry of a LIVE delegate or
/// contract instance in a concurrently-running test that had been issued the
/// same id here, and every host function on the victim instance began returning
/// `ERR_NOT_IN_PROCESS`, surfacing as `SecretResult(None)` from a delegate
/// secret read, or `error_code: -1` from a delegate contract call.
///
/// That needs the two tests to share a process, so it bites `cargo test`
/// (one process per test binary), which is what AGENTS.md tells contributors
/// to run and what both issues reported. CI runs `cargo nextest`, which gives
/// each test its own process, so CI was never affected.
static NEXT_INSTANCE_ID: AtomicI64 = AtomicI64::new(0);

/// Issue the next process-globally unique [`InstanceId`].
pub(super) fn next_instance_id() -> InstanceId {
    NEXT_INSTANCE_ID.fetch_add(1, Ordering::SeqCst)
}

// ---------------------------------------------------------------------------
// Contract I/O: streaming refill buffers
// ---------------------------------------------------------------------------

/// Pending data for the streaming refill pattern.
/// The host writes an initial chunk into the WASM buffer; the remainder
/// is stored here and fed to the contract on demand via `fill_buffer_impl`.
pub(super) struct PendingContractData {
    pub data: Vec<u8>,
    pub cursor: usize,
}

/// Per-instance, per-buffer pending data.
/// Key: (instance_id, buffer_builder_ptr_offset_in_wasm).
pub(super) static CONTRACT_IO: LazyLock<DashMap<(InstanceId, i64), PendingContractData>> =
    LazyLock::new(|| {
        crate::util::compact_dashmap_with_shards(crate::util::VERY_HOT_DASHMAP_SHARDS)
    });

/// Host-side fill callback. Resets buffer to position 0, copies next chunk.
///
/// Called by the contract's `StreamingBuffer::read` when the buffer is exhausted.
/// Returns the number of bytes written into the buffer, or 0 for EOF.
///
/// The builder's fields live in guest memory and the guest may have rewritten
/// them since the host created the buffer, so they are re-checked against
/// linear memory on every call. A builder that no longer describes guest-owned
/// memory is an error, which the caller turns into a trap.
pub(super) fn fill_buffer_impl(
    instance_id: InstanceId,
    buf_ptr_offset: i64,
) -> Result<u32, super::guest_mem::GuestMemoryError> {
    use freenet_stdlib::memory::WasmLinearMem;

    let Some(mut pending) = CONTRACT_IO.get_mut(&(instance_id, buf_ptr_offset)) else {
        return Ok(0); // No pending data — all data fit in the initial buffer
    };
    if pending.cursor >= pending.data.len() {
        return Ok(0); // EOF
    }
    let Some(info) = MEM_ADDR.get(&instance_id) else {
        // Reachable: after a wall-clock timeout the guest can keep running on
        // an abandoned thread while its `RunningInstance` is dropped (removing
        // the `MEM_ADDR` record) before the `CONTRACT_IO` guard clears its
        // pending input. Returning 0 would report EOF and silently truncate
        // the input, so trap the guest instead. Never panic here: this runs
        // on behalf of guest code.
        return Err(super::guest_mem::GuestMemoryError::InstanceNotRecorded { instance_id });
    };
    // SAFETY: `start_ptr` and `mem_size` come from the live wasmtime Caller's memory
    // export, refreshed by `refresh_mem_addr_from_caller` before this function is called.
    let linear_mem =
        unsafe { WasmLinearMem::new(info.start_ptr as *const u8, info.mem_size as u64) };

    let builder = super::guest_mem::check_buffer_builder(&linear_mem, buf_ptr_offset)?;
    let base = linear_mem.start_ptr as *mut u8;

    let remaining = &pending.data[pending.cursor..];
    let chunk_size = remaining.len().min(builder.capacity as usize);
    // SAFETY: `check_buffer_builder` verified that both position counters
    // (4 bytes each, 4-aligned) and the data region `[start, start + capacity)`
    // lie inside the live linear memory described by `linear_mem`, and that
    // they are disjoint from each other and from `remaining` (a host `Vec`).
    // `chunk_size <= capacity`. No guest code runs during this host call.
    unsafe {
        // Reset the read position, write the next chunk, and record its length.
        base.add(builder.last_read as usize)
            .cast::<u32>()
            .write_unaligned(0u32.to_le());
        std::ptr::copy_nonoverlapping(
            remaining.as_ptr(),
            base.add(builder.start as usize),
            chunk_size,
        );
        base.add(builder.last_write as usize)
            .cast::<u32>()
            .write_unaligned((chunk_size as u32).to_le());
    }

    pending.cursor += chunk_size;
    Ok(chunk_size as u32)
}

/// Error codes returned by host functions.
///
/// Negative values indicate errors, non-negative values are success/data.
///
/// # Error Code Ranges
///
/// - `0`: Success (or returned count/length)
/// - `-1`: Not in process context (host function called outside delegate execution)
/// - `-2`: Secret not found
/// - `-3`: Storage operation failed
/// - `-4`: Invalid parameter (e.g., negative length)
/// - `-5`: Context too large (exceeds i32::MAX)
/// - `-6`: Buffer too small (use length query functions first)
/// - `-7`: Memory bounds violation (WASM module passed invalid pointer)
///
/// # Memory Bounds Violations (`ERR_MEMORY_BOUNDS = -7`)
///
/// This error is returned when a WASM module attempts to access memory outside
/// its allocated linear memory region via host function calls. This can occur when:
///
/// - A negative offset is passed (would access before WASM memory)
/// - Pointer arithmetic overflows (offset + size exceeds usize::MAX)
/// - Access range exceeds the instance's current allocated memory size
///
/// The validation uses the live memory size (refreshed from the wasmtime Caller
/// before each host call) rather than the theoretical maximum, making the bounds
/// check as tight as the actual allocation at call time.
pub mod error_codes {
    /// Operation succeeded (or returned count/length).
    pub const SUCCESS: i32 = 0;
    /// Called outside of a process() context.
    pub const ERR_NOT_IN_PROCESS: i32 = -1;
    /// Secret not found.
    pub const ERR_SECRET_NOT_FOUND: i32 = -2;
    /// Storage operation failed.
    pub const ERR_STORAGE_FAILED: i32 = -3;
    /// Invalid parameter (e.g., negative length).
    pub const ERR_INVALID_PARAM: i32 = -4;
    /// Context too large (exceeds i32::MAX).
    pub const ERR_CONTEXT_TOO_LARGE: i32 = -5;
    /// Buffer too small to hold the secret (use get_secret_len first).
    pub const ERR_BUFFER_TOO_SMALL: i32 = -6;
    /// Memory bounds violation (pointer out of range). Returned when a WASM module
    /// attempts to access memory outside its allocated linear memory region via
    /// host function calls.
    pub const ERR_MEMORY_BOUNDS: i32 = -7;
}

/// State available to a delegate during a single `process()` call.
///
/// Created by the runtime before the WASM call and torn down after it returns.
/// Host functions access this through the global `DELEGATE_ENV` map.
pub(super) struct DelegateCallEnv {
    /// Mutable context bytes. The delegate reads/writes this via host functions.
    ///
    /// Behind a `RefCell` so that writing it needs only a SHARED reference to
    /// the env. That is not a style choice: it is what makes the identity
    /// fields below immutable at the TYPE level rather than by convention.
    ///
    /// `context_write` was the sole reason a `&mut DelegateCallEnv` ever
    /// existed (via `DELEGATE_ENV.get_mut`), and from a `&mut` to the struct
    /// every field is reachable for rebinding. A source pin forbidding
    /// `.delegate_key = ` caught assignment and nothing else — `mem::swap`,
    /// `clone_from` and `let k = &mut env.delegate_key; *k = ..` all sailed
    /// past it, which mutation review demonstrated. Enumerating rebinding
    /// forms is an open set, the same mistake as enumerating item kinds.
    ///
    /// With this cell there is no `&mut DelegateCallEnv` anywhere in the
    /// crate, so NO rebinding of any field compiles at all. See
    /// `no_mutable_borrow_of_the_call_env_exists`.
    pub(super) context: std::cell::RefCell<Vec<u8>>,
    /// Interior-mutable pointer to the runtime's SecretsStore. Valid only during
    /// the synchronous `process()` call. Uses `UnsafeCell` to make the interior
    /// mutability explicit rather than hiding it behind `#[allow(clippy::mut_from_ref)]`.
    secret_store: std::cell::UnsafeCell<*mut SecretsStore>,
    /// The delegate key, needed to scope secret access.
    ///
    /// PRIVATE, AND MUST STAY THAT WAY, and must never be reassigned after
    /// [`DelegateCallEnv::new`]. The storage read binds this identity TWICE:
    /// once in the file path (`secrets_store::store::scope_dir`) and once in
    /// the DEK the blob is authenticated under (HKDF salted with
    /// `delegate.encode()`). A [`secret_read_memo`](Self::secret_read_memo)
    /// HIT binds it ZERO times — it is a 32-byte hash comparison and a return.
    ///
    /// So before the memo existed, reassigning this mid-call self-corrected:
    /// you got the wrong path, or a Poly1305 tag that would not verify. The
    /// AEAD was the backstop. With the memo, the same edit silently returns the
    /// PREVIOUS identity's plaintext — in hosted mode, cross-tenant
    /// disclosure.
    ///
    /// What holds it is the TYPE SYSTEM, not a convention: `context` is behind
    /// a `RefCell`, so nothing needs a `&mut DelegateCallEnv`, so no field is
    /// rebindable by any means — not assignment, not `mem::swap`, not
    /// `clone_from`, not a `&mut` reborrow. Reintroducing a mutable borrow is
    /// what would reopen this, and `no_mutable_borrow_of_the_call_env_exists`
    /// is the pin over that one remaining route.
    delegate_key: DelegateKey,
    /// Optional per-user secret namespace for this call, derived ONCE at the
    /// WS connection boundary from the connection's user token (hosted mode,
    /// P2 of #4381). When `Some`, the secret host functions
    /// (`get_secret`/`set_secret`/`remove_secret`/`get_secret_len`) operate on
    /// [`SecretScope::User`] keyed by this context; when `None` they use
    /// [`SecretScope::Local`] — byte-for-byte the single-user behavior.
    ///
    /// This is OWNED (not a borrow) so the `dek_secret` it holds outlives every
    /// secret call made during this `process()` invocation. It is supplied by
    /// the runtime from the connection context and is NEVER settable from
    /// inside the WASM sandbox, a delegate message, or any request body — that
    /// is the unforgeability invariant of the per-user namespace.
    ///
    /// Like [`delegate_key`](Self::delegate_key), this must never be reassigned
    /// after construction: [`secret_read_memo`](Self::secret_read_memo) is keyed
    /// on the secret hash ALONE, which is only sound because the scope this
    /// field selects is fixed for the whole call. Held by the same mechanism:
    /// no `&mut DelegateCallEnv` exists, so nothing can rebind this either.
    /// See `no_mutable_borrow_of_the_call_env_exists`.
    user_context: Option<UserSecretContext>,
    /// Read-only pointer to the ContractStore for index lookups
    /// (ContractInstanceId → CodeHash). Valid only during synchronous process().
    contract_store: *const ContractStore,
    /// Clone of the state storage backend (ReDb), read by
    /// [`Self::local_contract_state`]. Only ever READ: no delegate host function
    /// writes contract state (that method's docs say why). ReDb is
    /// `Arc<Database>` internally, so cloning is cheap.
    state_store_db: Option<Storage>,
    /// Interior-mutable pointer to the runtime's DelegateStore. Valid only during
    /// synchronous `process()` call. Used for creating child delegates.
    delegate_store: std::cell::UnsafeCell<*mut DelegateStore>,
    /// Current delegate creation chain depth (0 for top-level calls).
    pub(super) creation_depth: u32,
    /// Number of delegates created so far in this process() call.
    pub(super) creations_this_call: std::cell::Cell<u32>,
    /// Origin contract IDs for this delegate (from parent or direct registration).
    origin_contracts: Vec<ContractInstanceId>,
    /// The owning node's created-delegate count, enforcing
    /// `MAX_CREATED_DELEGATES_PER_NODE`. See [`SharedDelegateCounter`].
    created_delegates_count: SharedDelegateCounter,
    /// The owning node's child-delegate attestation map, which a successful
    /// creation extends when the parent has origins. See
    /// [`SharedInheritedOrigins`].
    inherited_origins: SharedInheritedOrigins,
    /// Memo of the most recently read secret for THIS call: `(hash, plaintext)`.
    ///
    /// `DelegateContext::get_secret` in freenet-stdlib is a TWO-call protocol —
    /// `get_secret_len` to size the guest buffer, then `get_secret` to fill it —
    /// and each host call independently re-read the file and re-ran the whole
    /// XChaCha20-Poly1305 decrypt. Every delegate secret read therefore cost two
    /// file reads and two full AEAD passes over the plaintext to deliver one
    /// value, which for a large secret is the dominant cost of the call.
    ///
    /// The memo is per-`DelegateCallEnv`, and a `DelegateCallEnv` is built
    /// immediately before one synchronous `process()` call and dropped
    /// immediately after (see the SAFETY note below), so a plaintext never
    /// outlives the call that read it. `Zeroizing` wipes it on drop, exactly as
    /// the un-memoized `get_secret` result was wiped.
    ///
    /// Every host function that can CHANGE what a read returns clears this (see
    /// [`DelegateCallEnv::invalidate_secret_memo`]), so a stale plaintext is
    /// never served.
    ///
    /// # Residency: `has_secret` now retains a plaintext, deliberately
    ///
    /// `has_secret` answers one bit but decrypts in full (it always did). It
    /// now KEEPS that plaintext for the rest of the call, where before it was
    /// dropped and zeroized on return. This is a change in how long secret
    /// material is resident, not only in how often it is decrypted, and it is a
    /// stated tradeoff rather than an oversight:
    ///
    /// * **The delegate gains nothing.** It could call `get_secret` instead and
    ///   get the real bytes into its own linear memory — larger, longer-lived,
    ///   and not wiped by us. No privilege is added.
    /// * **The exposure that moves is the HOST's.** A one-bit existence query
    ///   now makes a full plaintext resident in node memory, which matters to a
    ///   core dump, a swapped page, or a memory-disclosure bug elsewhere in the
    ///   process.
    /// * **It cannot be avoided for free.** stdlib's `get_secret` is
    ///   `get_secret_len` -> `vec![0u8; len]` -> `get_secret` and never calls
    ///   `has_secret`, so the three-decrypt case only arises when an author
    ///   hand-writes `if ctx.has_secret(k) { ctx.get_secret(k) }` — and there
    ///   `has_secret` IS the miss that populates the memo. Not populating on a
    ///   miss would destroy exactly that 3 -> 1 saving, leaving 2 -> 1.
    ///
    /// The window is one `process()` call. That is NOMINALLY bounded by
    /// `max_execution_seconds` (5 s), but not hard-bounded: the epoch trap
    /// cannot fire inside a host call, so host time is not preemptible — see
    /// freenet-core#5594, which documents exactly that.
    ///
    /// # What is and is not wiped
    ///
    /// The PLAINTEXT half is wiped: `Zeroizing<Vec<u8>>`'s drop covers the
    /// initialized elements and `spare_capacity_mut()`, so even a truncated
    /// AEAD tag tail in the spare capacity is cleared, and the value is MOVED
    /// into the memo (no clone, no re-wrap), so exactly one copy exists at any
    /// time.
    ///
    /// The `[u8; 32]` hash half is NOT wiped — it has no `Drop` and stays in
    /// freed memory. That is correct rather than an omission: it is the
    /// secret's identifier, already on disk in the clear as the bs58 filename
    /// and enumerable through `list_secrets`. Do not describe the tuple as
    /// "zeroized"; the plaintext is.
    ///
    /// The wipe-on-drop guarantee assumes panics UNWIND. `DelegateEnvGuard`
    /// (and this field's own drop) run on the unwind path; if someone ever set
    /// `panic = "abort"` in `[profile.release]` (currently forbidden and
    /// guarded by `release_manifest_and_profile_guards`), a panic would leave
    /// the plaintext unwiped in a dying process. Noted because it is true today
    /// and would become silently false after an unrelated release-profile change.
    ///
    secret_read_memo: std::cell::RefCell<SecretReadMemo>,
    /// Set the first time a secret READ fails with an I/O error rather than the
    /// secret being absent. #5857. (A blob that reads but fails to
    /// authenticate keeps its old answer, see #6323.)
    ///
    /// A delegate cannot be trusted to tell that apart from "no such secret":
    /// every stdlib guest to date maps ANY negative return of `get_secret` /
    /// `get_secret_len` to `None`, so a new error code would be read as absence
    /// by every delegate already deployed, and those are the ones that matter
    /// (frozen predecessor generations are never rebuilt). Acting on "absent"
    /// by initialising or overwriting the secret is the data-loss shape.
    ///
    /// So the call is POISONED: the read returns `ERR_STORAGE_FAILED`, secret
    /// writes, removals and delegate creation are refused for the rest of the
    /// call, and `exec_inbound_with_env` fails the whole call once `process()`
    /// returns, so no guest can handle the code and carry on. Effects made
    /// BEFORE the failed read (an earlier `set_secret`) are not rolled back, so
    /// a retried call must be safe to repeat.
    ///
    /// Holds the first failure's text. Behind a `RefCell` like `context`, for
    /// the same reason: nothing needs a `&mut DelegateCallEnv`.
    secret_read_failure: std::cell::RefCell<Option<String>>,
}

// SAFETY: `DELEGATE_ENV` is a `static`, so its `DashMap` must be `Sync`, which
// requires `DelegateCallEnv: Send + Sync`. This type holds raw pointers into the
// `Runtime` that created it (`secret_store`, `contract_store`, `delegate_store`),
// so these two impls are the whole basis for that soundness.
//
// The justification is NOT "WASM executes synchronously on the calling thread".
// That was true when these impls were written and is FALSE since #5480: the
// guest now runs on a `spawn_blocking` worker, and on the wall-clock timeout
// path it KEEPS RUNNING after the creating thread has returned, because
// `JoinHandle::abort()` cannot stop a `spawn_blocking` closure. The argument
// below is stated for that abandoned-guest path, since it is the hard one.
//
//  1. VALIDITY IS BOUNDED BY THE GUARD, NOT BY THE CALL. The pointers address
//     fields of a `Runtime` owned by an `Executor` that the pool MOVES back into
//     its slot once the call returns (`contract/executor/runtime/pool.rs`), and
//     may drop and replace. A move alone invalidates all three. So they are
//     valid only until `DelegateEnvGuard::drop` returns; after that they may
//     dangle at any moment. Do not read this as "the `Runtime` stays put while a
//     guest can reach it" -- it does not. What makes the path safe is 2 and 4.
//
//  2. ONLY THE GUEST THREAD DEREFERENCES THEM, AND ONLY UNDER A MAP GUARD.
//     Every dereference is inside one of the four private accessors below, each
//     reached through a `Ref`/`RefMut` from `DELEGATE_ENV`. `DashMap::remove`
//     takes the shard WRITE lock, so `DelegateEnvGuard::drop` waits for any
//     in-flight host call's guard to release; every dereference therefore
//     happens-before that removal returns, which happens-before the pool moves
//     the `Runtime`.
//
//     TWO THINGS THAT WRITE LOCK DOES NOT BUY.
//
//     It does not bound EFFECTS, only pointer validity. Between the wall clock
//     firing and the removal completing, an abandoned guest can still finish a
//     host call it had already entered — a `set_secret`, a
//     `create_delegate`. Those writes land after the caller has been
//     told the call timed out. That is not unsoundness, but do not read
//     "removal bounds the dereferences" as "removal bounds what the guest did".
//
//     It is also a STALL EDGE. dashmap 6's shard lock lets a new reader in
//     while a writer is parked (pinned for `MEM_ADDR` by
//     `allowed_does_not_deadlock_behind_a_waiting_writer`), so a nested `get`
//     does not hang. The cost runs the other way: every insert and remove on
//     the shard waits for EVERY read guard on it, so a host function holding
//     a `Ref` across secret-store I/O (it must, for the pointers above) stalls
//     every `DelegateEnvGuard` install and drop on that shard for the length
//     of the I/O. Hold no other map's guard across that I/O: `MEM_ADDR` is
//     released before it (`mem_bounds`, #6881). The way to remove this
//     guard from the I/O as well is #5604. Only nested READS are safe: a
//     `get_mut`, `insert` or `remove` on a shard this thread already holds a
//     `Ref` on still deadlocks the thread against itself.
//
//     THE CREATING THREAD MUST NOT TOUCH THE ENV WHILE A GUEST MAY STILL BE
//     RUNNING. On the wall-clock-timeout path it returns with the guest still
//     live on an abandoned blocking thread, so any access it makes there is a
//     genuinely concurrent one. It makes exactly one access: the `context`
//     read-back in `delegate/execution.rs`, and that sits AFTER the `?` so it
//     runs only on the success path -- i.e. only once `execute_wasm_blocking`
//     has RECEIVED the guest's result. The job sends it only after the guest
//     closure has returned and dropped its captures, so the guest is provably
//     finished even though the multi-thread path does not join the thread (see
//     the send site in `execute_wasm_blocking`).
//
//     DO NOT MOVE IT BACK ABOVE THE `?`, and do not add a read of any other
//     field beside it. That is not a style preference: since #5593 `context` is
//     a `RefCell<Vec<u8>>` whose mutator (`context_write`) takes `DELEGATE_ENV
//     .get` -- a SHARED shard lock -- and then `borrow_mut()`. Above the `?`,
//     the read-back's `get` + `borrow()` would run concurrently with that on
//     the timeout path: a race on `RefCell`'s non-atomic borrow flag, which its
//     own runtime check cannot detect, and a use-after-free of the `Vec` buffer
//     when `to_vec()` reallocates under `clone()`.
//
//     Note how little would warn you. `RefCell<Vec<u8>>` is `!Sync`, so the
//     compiler WOULD reject this type -- except that the `Sync` impl below
//     overrides exactly that check, and neither edit site needs `unsafe`. The
//     ordering of these two lines is load-bearing and nothing but this comment
//     says so.
//
//  3. NO REFERENCE ESCAPES ITS GUARD. The four accessors are private and each is
//     `&self -> &T`, so lifetime elision ties the result to the `Ref` that
//     produced it, and nothing copies a raw pointer out. Be precise about what
//     that buys: the compiler enforces the EXTENT of the borrow, NOT its
//     exclusivity. `secret_store_mut(&self) -> &mut SecretsStore` manufactures a
//     `&mut` from a `&`, so two simultaneously-live `&mut SecretsStore` from one
//     env would compile today with no `unsafe` at the call site. Every current
//     caller holds one at a time in a statement-scoped temporary; THAT half is a
//     convention these accessors do not check.
//
//  4. NO ENV IS INSERTED UNDER AN ID WHOSE GUEST MAY STILL BE RUNNING. This is
//     what stands between the design and an aliased `&mut SecretsStore` across
//     two threads, and it needs BOTH halves:
//      - Ids are not recycled. `NEXT_INSTANCE_ID` (this module, allocated by
//        `next_instance_id`) is a monotonic `AtomicI64`, so an abandoned
//        thread's `get(&old_id)` misses
//        rather than resolving to a LATER call's env. (`fetch_add` does wrap in
//        principle. At one increment per instance that is not reachable in a
//        process lifetime, but it is an assumption, not a proof.)
//      - One id IS reused WITHIN a batch. `delegate/interface.rs` creates a
//        single `RunningInstance` and passes its id to `exec_inbound_with_env`
//        for every message, so the insert runs again under the same id per
//        message. The fail-closed check there is what makes that safe. Without
//        it, an error-tolerant batch loop would re-insert under an id whose
//        previous guest is still abandoned and running, and the two threads
//        would alias the same stores.
//
//        That check must consult `LIVE_DELEGATE_GUESTS`, not `DELEGATE_ENV`
//        alone. `DelegateEnvGuard::drop` removes the env on EVERY exit path of
//        `exec_inbound_with_env`, the wall-clock-timeout `Err` included, so
//        `DELEGATE_ENV.contains_key` is already false at the moment the caller
//        learns the call timed out — while the guest runs on. Presence of an env
//        and liveness of a guest are different facts, and only the second one is
//        dangerous.
//
// Keying instances by anything recycled (a pool slot, a code hash) breaks the
// first half of 4 and makes these impls unsound.
//
// WHY THIS LIVES ON A WRAPPER AND NOT ON `DelegateCallEnv` ITSELF. The bound
// that forces an `unsafe impl` here is narrow and purely structural:
// `DELEGATE_ENV` is a `static`, statics must be `Sync`, and `DashMap<K, V>` is
// `Sync` only when `V: Send + Sync`. Nothing in this crate ever wants to SHARE a
// `&DelegateCallEnv` between threads — every access is single-threaded under a
// map guard, per 2 above. So the impl satisfies a container's bound; it does not
// assert that the environment is safe to use concurrently, and putting it on
// `DelegateCallEnv` said the second thing while meaning the first.
//
// Confining it to `DelegateEnvSlot` leaves `DelegateCallEnv` itself `!Send` and
// `!Sync`, so any FUTURE code that tries to share or move one for some other
// reason is rejected by the compiler instead of being silently absorbed by an
// impl written for `DashMap`. Only the one storage location opts out, and it is
// the location whose safety argument is written above.
//
// This is a narrowing, not the fix. The fix is to stop holding the environment
// in a process-global map at all — move it into wasmtime's `HostState`, which
// the `Store` already owns and hands to host functions through `Caller`, which
// would delete this impl, `DELEGATE_ENV`, `CURRENT_DELEGATE_INSTANCE`,
// `LIVE_DELEGATE_GUESTS` and the whole abandoned-guest hazard class together.
// Tracked as #5604; out of scope for #5480.
//
// One correction worth recording, because the opposite is easy to assume: the
// `RefCell<Vec<u8>>` that #5593 gave `context` is NOT why this type is `!Sync`,
// and it is not what made these impls necessary. `UnsafeCell<*mut SecretsStore>`,
// `UnsafeCell<*mut DelegateStore>` and `*const ContractStore` are each `!Sync`
// on their own and all predate that PR. The `RefCell` was a fourth reason, not
// the first. This impl has been suppressing the check for far longer than the
// #5593/#5480 pair.
pub(super) struct DelegateEnvSlot(DelegateCallEnv);

impl DelegateEnvSlot {
    pub(super) fn new(env: DelegateCallEnv) -> Self {
        Self(env)
    }
}

// SAFETY: the argument in points 1-4 above, which is what makes it sound to
// reach a `DelegateCallEnv` through `DELEGATE_ENV` at all. These impls exist
// solely to meet `DashMap`'s `V: Send + Sync` bound for that `static`; they are
// NOT a claim that a `&DelegateCallEnv` may be shared across threads.
unsafe impl Send for DelegateEnvSlot {}
// SAFETY: as for `Send` directly above -- the two are one argument.
unsafe impl Sync for DelegateEnvSlot {}

impl std::ops::Deref for DelegateEnvSlot {
    type Target = DelegateCallEnv;

    fn deref(&self) -> &DelegateCallEnv {
        &self.0
    }
}

/// The delegate key of the call running as `instance`, for timeout diagnostics
/// only (river#1017). `None` if the call's env is not registered. Takes a
/// shared `DELEGATE_ENV` reference for the duration of one `to_string`. Call it
/// on the calling thread BEFORE the guest starts, never from a host function or
/// after a timeout, where it could queue behind a stuck host call's `Ref`.
pub(super) fn delegate_key_for_log(instance: InstanceId) -> Option<String> {
    DELEGATE_ENV
        .get(&instance)
        .map(|env| env.delegate_key.to_string())
}

/// Typed errors from `DelegateCallEnv` contract operations.
///
/// Replaces string-based error matching so `_impl` host functions can map
/// errors to the correct error code without fragile `contains()` checks.
#[derive(Debug)]
#[allow(dead_code)] // StorageError(String) is used for error logging via Debug
pub(super) enum DelegateEnvError {
    /// State store (ReDb) is not configured on this runtime.
    StoreNotConfigured,
    /// ReDb read/write error.
    StorageError(String),
}

/// Count one refusal in `counter` and return the new total on the 1st, 2nd, 4th,
/// 8th, ... refusal, so a guest looping on bad calls cannot flood the log.
fn count_for_rate_limited_warn(counter: &std::sync::atomic::AtomicU64) -> Option<u64> {
    let total = counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
    total.is_power_of_two().then_some(total)
}

/// Errors that can occur during delegate creation via `create_delegate_sync`.
#[derive(Debug)]
pub(super) enum DelegateCreateError {
    /// Delegate creation depth limit exceeded.
    DepthExceeded,
    /// Per-call delegate creation limit exceeded.
    CreationsExceeded,
    /// Per-node delegate creation limit exceeded.
    NodeLimitExceeded,
    /// Invalid WASM bytes (e.g., exceeds size limit).
    InvalidWasm(String),
    /// Parameters larger than `MAX_STORED_PARAMS_BYTES`.
    InvalidParams(String),
    /// Delegate store or secret store operation failed.
    StoreFailed(String),
}

impl DelegateCallEnv {
    /// Create a new call environment.
    ///
    /// # Safety
    /// The caller must ensure that `secret_store` and `contract_store` remain
    /// valid for the entire lifetime of this `DelegateCallEnv` (i.e., until it
    /// is removed from `DELEGATE_ENV`). The caller must also ensure exclusive
    /// access to the SecretsStore during this time (no other references exist).
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn new(
        context: Vec<u8>,
        secret_store: &mut SecretsStore,
        contract_store: &ContractStore,
        state_store_db: Option<Storage>,
        delegate_key: DelegateKey,
        delegate_store: &mut DelegateStore,
        creation_depth: u32,
        origin_contracts: Vec<ContractInstanceId>,
        user_context: Option<UserSecretContext>,
        created_delegates_count: SharedDelegateCounter,
        inherited_origins: SharedInheritedOrigins,
    ) -> Self {
        Self {
            context: std::cell::RefCell::new(context),
            secret_store: std::cell::UnsafeCell::new(secret_store as *mut SecretsStore),
            delegate_key,
            user_context,
            contract_store: contract_store as *const ContractStore,
            state_store_db,
            delegate_store: std::cell::UnsafeCell::new(delegate_store as *mut DelegateStore),
            creation_depth,
            creations_this_call: std::cell::Cell::new(0),
            origin_contracts,
            created_delegates_count,
            inherited_origins,
            secret_read_memo: std::cell::RefCell::new(None),
            secret_read_failure: std::cell::RefCell::new(None),
        }
    }

    /// The [`SecretScope`] for this call's secret operations.
    ///
    /// Returns [`SecretScope::User`] (borrowing the connection's
    /// [`UserSecretContext`]) when this call runs under a hosted-mode user
    /// token, else [`SecretScope::Local`]. The borrow is tied to `&self`, so
    /// the `dek_secret` is never copied out of the owned context.
    fn secret_scope(&self) -> SecretScope<'_> {
        match &self.user_context {
            Some(ctx) => ctx.scope(),
            None => SecretScope::Local,
        }
    }

    /// Access the secrets store immutably. Only safe during the synchronous process() call.
    fn secret_store(&self) -> &SecretsStore {
        // SAFETY: guaranteed by the caller of `new()` and the synchronous WASM execution model
        unsafe { &**self.secret_store.get() }
    }

    /// Access the secrets store mutably. Only safe during the synchronous process() call.
    ///
    /// # Safety invariants
    /// Interior mutability via `UnsafeCell` is safe because:
    /// 1. The Runtime holds `&mut self` when calling `process()`, ensuring exclusive access
    /// 2. WASM execution is synchronous on the calling thread (Singlepass compiler)
    /// 3. The `DelegateCallEnv` is created immediately before and destroyed immediately after
    ///    the WASM call, so no concurrent access is possible
    #[allow(clippy::mut_from_ref)]
    fn secret_store_mut(&self) -> &mut SecretsStore {
        // SAFETY: guaranteed by the caller of `new()` and the synchronous WASM execution model.
        // The Runtime holds &mut self when calling process(), ensuring exclusive access.
        unsafe { &mut **self.secret_store.get() }
    }

    /// Read `secret_id` under this call's scope and hand the plaintext to `f`,
    /// serving a repeat read of the SAME secret from [`Self::secret_read_memo`]
    /// instead of re-reading and re-decrypting it.
    ///
    /// This exists for the stdlib's `get_secret_len`-then-`get_secret` pair: the
    /// first call populates the memo, the second is served from it, so one
    /// logical read costs one file read and one AEAD pass rather than two. The
    /// decrypt is still performed exactly once per distinct secret per call, so
    /// nothing unauthenticated is ever handed to the guest — the memo holds only
    /// plaintext that already passed the Poly1305 tag check.
    ///
    /// The memo is keyed on the secret's 32-byte hash, which is what names the
    /// on-disk file, so two different keys can never share an entry. Neither
    /// the delegate identity nor the scope is part of the key, and that is only
    /// sound because BOTH are fixed for the lifetime of the
    /// `DelegateCallEnv` — see the invariant on
    /// [`delegate_key`](Self::delegate_key). A hit therefore performs no
    /// identity check at all, where the storage read it replaces performs two
    /// (path and DEK). That is the property this memo removes, and the
    /// immutability of those two fields is what puts it back.
    fn with_secret<R>(
        &self,
        secret_id: &SecretsId,
        f: impl FnOnce(&[u8]) -> R,
    ) -> Result<R, SecretStoreError> {
        {
            // The read borrow is held across `f` on THIS path but not on the
            // miss path below, where `f` runs with no borrow outstanding. That
            // asymmetry is the hazard: an `f` that touched the memo would
            // succeed on the first (miss) call and panic on the second (hit),
            // which is nastier to diagnose than a uniform panic. `f` is always
            // a local closure that copies bytes out and never re-enters, and a
            // borrow panic here would unwind out of a wasmtime host call —
            // worse than the borrow it protects. Keep `f` non-re-entrant.
            let memo = self.secret_read_memo.borrow();
            if let Some((hash, plaintext)) = memo.as_ref()
                && hash == secret_id.hash()
            {
                return Ok(f(plaintext));
            }
        }
        let plaintext = self.secret_store().get_secret_for_delegate(
            &self.delegate_key,
            secret_id,
            self.secret_scope(),
        )?;
        let out = f(&plaintext);
        *self.secret_read_memo.borrow_mut() = Some((*secret_id.hash(), plaintext));
        Ok(out)
    }

    /// Classify a failed secret read (#5857). Returns the host error code to
    /// hand the guest: `ERR_STORAGE_FAILED` for an I/O failure, in which case
    /// the call is poisoned (see the `secret_read_failure` field docs), and
    /// `ERR_SECRET_NOT_FOUND` for everything else, including a blob that fails
    /// to authenticate (#6323).
    fn classify_secret_read_error(&self, secret_id: &SecretsId, e: &SecretStoreError) -> i32 {
        // Scope: I/O failures, which are transient and retryable. A blob that
        // reads but does not authenticate is deterministic corruption or a key
        // mismatch; retrying cannot help and failing the call would leave the
        // delegate unable to run at all, so it keeps its historical answer.
        if !matches!(e, SecretStoreError::IO(_)) {
            return error_codes::ERR_SECRET_NOT_FOUND;
        }
        // Log on the transition into the poisoned state only: later calls in
        // a poisoned call are refused without touching the disk again.
        if !self.secret_reads_poisoned() {
            tracing::error!(
                delegate = %self.delegate_key,
                secret_id = %secret_id,
                error = %e,
                "secret read I/O failure (not an absent secret); poisoning this delegate call"
            );
        }
        self.secret_read_failure
            .borrow_mut()
            .get_or_insert_with(|| e.to_string());
        error_codes::ERR_STORAGE_FAILED
    }

    /// Record a failed secret-key enumeration (an I/O error reading the key
    /// registry) as a read failure of this call (#5857) and return the host
    /// error code for the guest.
    fn record_secret_enumeration_failure(&self, e: &std::io::Error) -> i32 {
        if !self.secret_reads_poisoned() {
            tracing::error!(
                delegate = %self.delegate_key,
                error = %e,
                "secret enumeration I/O failure (not an empty set); poisoning this delegate call"
            );
        }
        self.secret_read_failure
            .borrow_mut()
            .get_or_insert_with(|| format!("key registry read failed: {e}"));
        error_codes::ERR_STORAGE_FAILED
    }

    /// The first non-absence secret read failure of this call, if any.
    pub(super) fn secret_read_failure(&self) -> Option<String> {
        self.secret_read_failure.borrow().clone()
    }

    /// Whether a secret read has failed during this call (it is poisoned).
    fn secret_reads_poisoned(&self) -> bool {
        self.secret_read_failure.borrow().is_some()
    }

    /// Drop the read memo.
    ///
    /// Called by every host function that can change what a read of ANY secret
    /// returns — a write, a removal — rather than only the matching key, so a
    /// future mutation that affects more than one key cannot silently leave a
    /// stale entry behind. Clearing is unconditional (even on a failed store):
    /// after a failed write the on-disk state is not something we want to
    /// re-assert from a cached copy.
    fn invalidate_secret_memo(&self) {
        self.secret_read_memo.borrow_mut().take();
    }

    /// Access the contract store for index lookups.
    /// Only safe during the synchronous process() call.
    fn contract_store(&self) -> &ContractStore {
        // SAFETY: guaranteed by the caller of `new()` and the synchronous WASM execution model
        unsafe { &*self.contract_store }
    }
    /// Access the delegate store mutably. Only safe during the synchronous process() call.
    #[allow(clippy::mut_from_ref)]
    fn delegate_store_mut(&self) -> &mut DelegateStore {
        // SAFETY: guaranteed by the caller of `new()` and the synchronous WASM execution model.
        // The Runtime holds &mut self when calling process(), ensuring exclusive access.
        unsafe { &mut **self.delegate_store.get() }
    }

    /// Maximum WASM code size (10 MiB) accepted by `create_delegate`.
    /// Prevents a single process() call from allocating excessive host-side memory.
    pub(crate) const MAX_WASM_CODE_SIZE: usize = 10 * 1024 * 1024;

    /// Create a new delegate synchronously during process() execution.
    ///
    /// Validates resource limits, constructs a DelegateContainer from the raw WASM bytes,
    /// registers it in the delegate store and secret store, and records creator
    /// attestation for a newly created delegate.
    ///
    /// Note: WASM bytes are stored as-is. Validation is deferred to execution time
    /// (when the delegate is actually invoked). Depth tracking is per-call only — child
    /// delegates invoked later via ApplicationMessages start at depth 0.
    ///
    /// # Arguments
    /// * `wasm_bytes` - Raw WASM code bytes (wrapped into versioned DelegateContainer internally)
    /// * `params` - Parameter bytes for the new delegate
    /// * `cipher_bytes` - 32-byte field kept for wire-format compatibility.
    ///   Since #4146 the secret store DISCARDS it and derives the new
    ///   delegate's DEK from the node KEK; it is not key material and any
    ///   value works. See `SecretsStore::register_delegate`.
    /// * `nonce_bytes` - 24-byte field, discarded for the same reason.
    ///
    /// If the delegate is already registered, its key is returned and its
    /// inherited origins are left unchanged, whether or not an entry exists.
    /// After a restart or TTL expiry an already-registered child therefore has
    /// no inherited origin, and tokenless callers resolve to no origin, as
    /// after the idle TTL. The call counts toward the per-call creation limit.
    ///
    /// # Returns
    /// The new delegate's `DelegateKey` on success, or a `DelegateCreateError`.
    pub(super) fn create_delegate_sync(
        &self,
        wasm_bytes: &[u8],
        params: &[u8],
        cipher_bytes: [u8; 32],
        nonce_bytes: [u8; 24],
    ) -> Result<DelegateKey, DelegateCreateError> {
        use crate::contract::{
            MAX_CREATED_DELEGATES_PER_NODE, MAX_DELEGATE_CREATION_DEPTH,
            MAX_DELEGATE_CREATIONS_PER_CALL,
        };
        use chacha20poly1305::{KeyInit, XChaCha20Poly1305, XNonce};
        use freenet_stdlib::prelude::{
            Delegate, DelegateCode, DelegateContainer, DelegateWasmAPIVersion, Parameters,
        };

        // A failed secret read poisons the call (#5857): the guest may be
        // acting on a belief that something is absent, and a created delegate
        // is durable, while the call is about to fail and be retried.
        if self.secret_reads_poisoned() {
            return Err(DelegateCreateError::StoreFailed(
                "an earlier secret read failed in this call".to_string(),
            ));
        }

        // Check per-call creation limit
        let current = self.creations_this_call.get();
        if current >= MAX_DELEGATE_CREATIONS_PER_CALL {
            return Err(DelegateCreateError::CreationsExceeded);
        }

        // Check creation depth (per-call only; child delegates start at depth 0 when
        // invoked via ApplicationMessages in a separate process() call)
        if self.creation_depth >= MAX_DELEGATE_CREATION_DEPTH {
            return Err(DelegateCreateError::DepthExceeded);
        }

        // Check per-node creation limit (counts ALL created delegates, not just origin)
        //
        // Deliberately check-then-act: concurrent creators can all pass this
        // check and each record a key below, overshooting by at most one per
        // creator, bounded by the pool's executor count against a limit of
        // 1024, and it drains back as slots are released. A release cannot
        // under-count in return: it removes one key from a set, so it frees a
        // slot only for a key that holds one (`release_created_delegate_slot`).
        //
        // Reserving the slot here would mean releasing it again on each of the
        // three fallible paths between this check and the record (oversized
        // WASM, and the two store failures). Worth doing, but it reworks the
        // error paths of a limit-enforcing function and belongs in its own
        // change.
        if self.created_delegates_count.count() >= MAX_CREATED_DELEGATES_PER_NODE {
            return Err(DelegateCreateError::NodeLimitExceeded);
        }

        // Reject oversized WASM to prevent excessive host-side allocations
        if wasm_bytes.len() > Self::MAX_WASM_CODE_SIZE {
            return Err(DelegateCreateError::InvalidWasm(format!(
                "WASM code size {} exceeds maximum {} bytes",
                wasm_bytes.len(),
                Self::MAX_WASM_CODE_SIZE
            )));
        }

        // The parameters are written to the child's `.reg` record, and the node
        // reads that record back only up to `MAX_STORED_PARAMS_BYTES`
        // (`registered_params`), so larger parameters would be stored and
        // never usable.
        if params.len() > crate::contract::delegate_capabilities::MAX_STORED_PARAMS_BYTES {
            return Err(DelegateCreateError::InvalidParams(format!(
                "parameters size {} exceeds maximum {} bytes",
                params.len(),
                crate::contract::delegate_capabilities::MAX_STORED_PARAMS_BYTES
            )));
        }

        // Construct DelegateContainer from raw WASM bytes and params.
        // The caller provides raw WASM; we wrap it into the versioned DelegateContainer.
        let params_owned = Parameters::from(params.to_vec());
        let delegate_code = DelegateCode::from(wasm_bytes.to_vec());
        let delegate = Delegate::from((&delegate_code, &params_owned));
        let container = DelegateContainer::Wasm(DelegateWasmAPIVersion::V1(delegate));

        let child_key = container.key().clone();

        // An already-registered delegate is left exactly as it is: return its
        // key without registering again or touching its inherited origins.
        // The call still counts toward the per-call creation limit, so a guest
        // cannot loop on existing keys, but not toward the node-wide count of
        // created delegates, which holds one slot per delegate.
        // Deliberately not insert-if-absent: a missing inherited-origins entry
        // (after a restart or TTL expiry) cannot be told apart from "never
        // created by this parent", so filling it in here would let any creator
        // set the attribution of a delegate it did not create.
        if self
            .delegate_store_mut()
            .fetch_delegate(&child_key, &params_owned)
            .is_some()
        {
            self.creations_this_call.set(current + 1);
            return Ok(child_key);
        }

        // Build cipher and nonce
        let cipher = XChaCha20Poly1305::new((&cipher_bytes).into());
        let nonce = XNonce::from(nonce_bytes);

        // Register in secret store
        self.secret_store_mut()
            .register_delegate(child_key.clone(), cipher, nonce)
            .map_err(|e| DelegateCreateError::StoreFailed(e.to_string()))?;

        // Store in delegate store; rollback secret store on failure
        if let Err(e) = self.delegate_store_mut().store_delegate(container) {
            // Rollback: remove the secret store cipher we just registered
            self.secret_store_mut().remove_delegate_cipher(&child_key);
            return Err(DelegateCreateError::StoreFailed(e.to_string()));
        }

        // Increment the per-call counter and record the key in the node's
        // created-delegate set
        self.creations_this_call.set(current + 1);
        self.created_delegates_count.record(child_key.clone());

        // Propagate app attestation to child
        if !self.origin_contracts.is_empty() {
            self.inherited_origins.insert(
                child_key.clone(),
                InheritedOriginsEntry::new(self.origin_contracts.clone()),
            );
        }

        tracing::info!(
            parent = %self.delegate_key,
            child = %child_key,
            depth = self.creation_depth,
            creations = current + 1,
            "Delegate created child delegate"
        );

        Ok(child_key)
    }

    /// The state THIS NODE already holds for `instance_id`, or `None`.
    ///
    /// A local lookup, not a GET. It never reaches the network, so `None` means
    /// "this node does not hold it", not "the contract does not exist". A
    /// delegate that needs a contract's state wherever it lives emits
    /// `OutboundDelegateMsg::GetContractRequest`, which does reach the network
    /// (#5615).
    ///
    /// Exposed to WASM as `__frnt__delegate__get_contract_state(_len)`, the
    /// names freenet-stdlib's `DelegateCtx::get_contract_state` links
    /// against. The honest name lives here and should reach delegate authors
    /// through a stdlib rename, not an ABI break.
    ///
    /// This is the only contract-state host function a delegate has, on
    /// purpose. The host functions that WROTE contract state
    /// (`put_contract_state`, `update_contract_state`) and the one that
    /// subscribed were removed in #5637. The writes went straight to the raw
    /// `Storage`, bypassing the executor's `state_store.{store,update}`
    /// chokepoints, so every side effect those perform had to be re-applied by
    /// hand, and two omissions reached production: the disk-budget gate
    /// (#4683) and network propagation (#5479). A delegate writes contract
    /// state by emitting `PutContractRequest` / `UpdateContractRequest`, which
    /// go through those chokepoints. Do not add a write host function here;
    /// route the write through the message path.
    pub(super) fn local_contract_state(
        &self,
        instance_id: &ContractInstanceId,
    ) -> Result<Option<Vec<u8>>, DelegateEnvError> {
        let Some(ref db) = self.state_store_db else {
            return Err(DelegateEnvError::StoreNotConfigured);
        };

        // Look up CodeHash; return None (not error) if the instance is unknown
        let code_hash = match self.contract_store().code_hash_from_id(instance_id) {
            Some(ch) => ch,
            None => return Ok(None),
        };

        let contract_key = ContractKey::from_id_and_code(*instance_id, code_hash);

        match db.get_state_sync(&contract_key) {
            Ok(Some(wrapped_state)) => Ok(Some(wrapped_state.as_ref().to_vec())),
            Ok(None) => Ok(None),
            Err(e) => Err(DelegateEnvError::StorageError(e.to_string())),
        }
    }
}

/// Helper to get the current instance ID from the thread-local.
/// Returns -1 if not in a process() context.
fn current_instance_id() -> InstanceId {
    CURRENT_DELEGATE_INSTANCE.with(|c| c.get())
}

/// An instance's linear-memory bounds, copied out of [`MEM_ADDR`].
#[derive(Clone, Copy)]
struct MemBounds {
    start_ptr: i64,
    mem_size: usize,
}

/// Copy `id`'s linear-memory bounds out of [`MEM_ADDR`] and release the
/// shard guard at once.
///
/// Host functions must not hold a `MEM_ADDR` `Ref` across slow work (#6881).
/// The map is process-global and every insert and remove takes its shard's
/// WRITE lock, so a read guard kept across a secret-store read, an `fsync`
/// in `store_secret`, or a state-store read stalls every instance creation
/// and drop on that shard, node-wide, for as long as the disk takes.
///
/// Copying the bounds out is sound: the guard never protected the memory.
/// The linear memory belongs to the `Store` that is executing this host call
/// on this thread (`call_typed_blocking` moves the `Store` into the guest
/// job), so it cannot be freed or grown until the call returns, whether or
/// not the entry is still recorded (a guest abandoned by the wall-clock
/// backstop keeps its own `Store`). `create_delegate_impl` has
/// copied the bounds out this way since it was written.
fn mem_bounds(id: InstanceId) -> Option<MemBounds> {
    MEM_ADDR.get(&id).map(|info| MemBounds {
        start_ptr: info.start_ptr,
        mem_size: info.mem_size,
    })
}

/// Validates memory bounds and computes an unaligned byte pointer within WASM linear memory.
///
/// # Safety
/// This function validates that the byte range `[ptr, ptr + size)` lies within
/// the instance's live linear memory, has `end_offset <= isize::MAX`, does not
/// originate from a null base, and does not wrap around the host address space.
/// It checks for:
/// - Negative offsets or offsets exceeding `usize::MAX`
/// - Null linear-memory base pointers (even when `ptr > 0` or `size == 0`)
/// - Overflow when adding offset + size
/// - Access exceeding the instance's current allocated memory size or `isize::MAX`
/// - Host address wraparound across `[base + ptr, base + ptr + size)`
///
/// It intentionally returns `*mut u8` and performs NO alignment check: guest
/// offsets are untrusted and may have arbitrary byte alignment. Callers reading
/// or writing multi-byte types must cast and use `ptr::read_unaligned` /
/// `ptr::write_unaligned` (or `ptr::copy_nonoverlapping` on byte slices).
///
/// The `mem_size` parameter reflects the live memory size at the moment of the call.
/// Every host function calls `refresh_mem_addr_from_caller` before invoking this helper,
/// which reads the current memory extent directly from the wasmtime `Caller`. This
/// ensures `mem_size` is always up to date, even after `memory.grow` instructions.
/// Using the live size (rather than the engine's theoretical maximum of 256 MiB) makes
/// the bounds check as tight as possible for the current allocation.
///
/// # Arguments
/// * `ptr` - Offset from the start of WASM memory (provided by WASM module)
/// * `start_ptr` - Base address of WASM linear memory (from InstanceInfo)
/// * `size` - Size of the data to be accessed (in bytes)
/// * `mem_size` - Current live memory size in bytes (refreshed before each host call)
///
/// # Returns
/// * `Some(*mut u8)` - Valid non-null byte pointer within current memory bounds
/// * `None` - Pointer would be out of bounds, null-based, or overflow
#[inline(always)]
fn validate_and_compute_ptr(
    ptr: i64,
    start_ptr: i64,
    size: usize,
    mem_size: usize,
) -> Option<*mut u8> {
    // Reject negative offsets and offsets that do not fit in `usize` (e.g. 32-bit targets).
    let Ok(ptr_usize) = usize::try_from(ptr) else {
        tracing::trace!("Memory bounds violation: invalid offset {ptr}");
        return None;
    };

    // Convert base address to unsigned `usize` and reject null linear-memory bases:
    // a null base cannot back guest memory at any offset or length (and `from_raw_parts`,
    // `&mut *slice_from_raw_parts_mut`, and `copy_nonoverlapping` require non-null even
    // for zero-length accesses).
    let Ok(base) = usize::try_from(start_ptr as u64) else {
        tracing::trace!("Memory bounds violation: invalid base pointer {start_ptr}");
        return None;
    };
    if base == 0 {
        tracing::trace!("Memory bounds violation: null base pointer");
        return None;
    }

    // Check for overflow when adding size to offset, verify the entire range is within
    // live linear memory, and bound `end_offset <= isize::MAX` (required by Rust slice
    // and pointer-offset invariants).
    let end_offset = ptr_usize.checked_add(size)?;
    if end_offset > mem_size || end_offset > isize::MAX as usize {
        tracing::trace!(
            "Memory bounds violation: access range [{ptr_usize}, {end_offset}) exceeds current memory size {mem_size}"
        );
        return None;
    }

    // Verify the entire host byte range `[base + ptr_usize, base + end_offset)`
    // does not wrap around `usize::MAX` (and therefore cannot cross null).
    let _end_host = base.checked_add(end_offset)?;

    Some((base + ptr_usize) as *mut u8)
}

/// Emit a `tracing::warn!` that a guest can trigger, only when the budget in
/// [`log`] allows it. `$id` is the instance id the host function was called
/// with (`-1` when there is none). Every warn/error a guest can reach from a
/// host function goes through `guest_warn!` / `guest_error!`;
/// `host_diagnostics_go_through_the_budget` pins that.
macro_rules! guest_warn {
    ($id:expr, $($arg:tt)+) => {{
        if $crate::wasm_runtime::native_api::log::allowed($id) {
            tracing::warn!($($arg)+);
        }
    }};
}

/// Like [`guest_warn!`], at error level.
macro_rules! guest_error {
    ($id:expr, $($arg:tt)+) => {{
        if $crate::wasm_runtime::native_api::log::allowed($id) {
            tracing::error!($($arg)+);
        }
    }};
}

pub(super) mod log {
    use super::*;

    /// True for characters that are written in escaped form: control
    /// characters (newlines, terminal escapes), the backslash itself so the
    /// escaped form is unambiguous, and the Unicode line separators and bidi
    /// overrides that reorder or split displayed text.
    fn needs_escape(c: char) -> bool {
        c.is_control()
            || c == '\\'
            || matches!(c, '\u{2028}' | '\u{2029}' | '\u{202A}'..='\u{202E}' | '\u{2066}'..='\u{2069}')
    }

    /// Render a guest log line of at most `MAX_GUEST_ERROR_TEXT_BYTES` bytes
    /// (after escaping) plus a truncation marker. `bytes` is the raw prefix
    /// already cut to that bound; `full_len` is the length the guest asked to
    /// log.
    pub(super) fn guest_log_message(bytes: &[u8], full_len: usize) -> String {
        let mut msg = String::from_utf8_lossy(bytes).into_owned();
        let mut truncated = full_len > bytes.len();
        if truncated {
            // The cut may split a multi-byte char, which lossy decoding turns
            // into U+FFFD; drop that trailing artefact.
            while msg.ends_with('\u{FFFD}') {
                msg.pop();
            }
        }
        if msg.chars().any(needs_escape) {
            let mut escaped = String::with_capacity(msg.len() + 16);
            for c in msg.chars() {
                if needs_escape(c) {
                    escaped.extend(c.escape_default());
                } else {
                    escaped.push(c);
                }
            }
            msg = escaped;
        }
        // Escaping can expand a line, so the bound is applied last.
        let max = super::super::error::MAX_GUEST_ERROR_TEXT_BYTES;
        if msg.len() > max {
            let mut cut = max;
            while !msg.is_char_boundary(cut) {
                cut -= 1;
            }
            msg.truncate(cut);
            truncated = true;
        }
        if truncated {
            msg.push_str(&format!("... [truncated, {full_len} bytes total]"));
        }
        msg
    }

    /// Log lines one invocation may emit (all guest-triggered output counts,
    /// diagnostics included). Honest contracts log a handful of lines per
    /// call; 100 leaves two orders of magnitude of headroom. A line is at
    /// most about 1 KiB plus a short marker, so one invocation writes at most
    /// roughly 100 KiB.
    pub(crate) const MAX_LOG_LINES_PER_INVOCATION: u32 = 100;
    /// Log lines one contract or delegate may emit per window, across all
    /// invocations and executors. 200 per second is above any steady honest
    /// rate and bounds sustained output to about 200 KiB/s per contract.
    pub(super) const MAX_LOG_LINES_PER_WINDOW: u32 = 200;
    /// Log lines all contracts and delegates together may emit per window:
    /// about 2 MB/s at the line bound. The per-contract table is bounded, so
    /// a caller cycling through more contracts than it holds restarts their
    /// windows; this budget does not depend on the table.
    pub(super) const MAX_LOG_LINES_PER_WINDOW_TOTAL: u32 = 2000;
    /// A key that has emitted no more than this many lines in a window is
    /// never refused by the total budget, so noisy keys cannot silence quiet
    /// ones.
    pub(super) const FAIR_SHARE_LINES_PER_WINDOW: u32 = 20;
    /// Lines per window that fair-share lines may add on top of the total
    /// budget, once the total is spent. Together with the total this is the
    /// hard node ceiling: `MAX_LOG_LINES_PER_WINDOW_TOTAL +
    /// FAIR_SHARE_RESERVE_LINES_PER_WINDOW` lines per window however many
    /// keys are used (an evicted key restarts with a fresh fair share).
    pub(super) const FAIR_SHARE_RESERVE_LINES_PER_WINDOW: u32 = 500;
    /// Summary lines per window. Evictions and window sweeps can each
    /// produce one, so they are bounded too; counts that do not fit are added
    /// into one overflow line (itself bounded by `SUMMARY_OVERFLOW_SLACK`
    /// more lines per window).
    pub(super) const MAX_SUMMARY_LINES_PER_WINDOW: u32 = 100;
    pub(super) const SUMMARY_OVERFLOW_SLACK: u32 = 10;
    pub(super) const LOG_WINDOW: std::time::Duration = std::time::Duration::from_secs(1);
    /// Contracts tracked by the window limiter. The map is keyed by ids a
    /// peer chooses, so it is a fixed-size LRU. An evicted contract restarts
    /// with a fresh window (its pending summary is reported first).
    pub(super) const LOG_WINDOW_CAPACITY: usize = 1024;

    /// Rate state for one contract or delegate (or the total).
    #[derive(Debug)]
    pub(super) struct LogWindow {
        start: std::time::Instant,
        emitted: u32,
        suppressed: u64,
    }

    impl LogWindow {
        pub(super) fn new(now: std::time::Instant) -> Self {
            Self {
                start: now,
                emitted: 0,
                suppressed: 0,
            }
        }

        pub(super) fn emitted(&self) -> u32 {
            self.emitted
        }

        pub(super) fn suppressed(&self) -> u64 {
            self.suppressed
        }

        /// Take one line from this window's budget of `limit`, if any is
        /// left. Does not count a refusal.
        pub(super) fn take(&mut self, now: std::time::Instant, limit: u32) -> bool {
            self.roll(now);
            if self.emitted < limit {
                self.emitted += 1;
                true
            } else {
                false
            }
        }

        pub(super) fn note_suppressed(&mut self) {
            self.suppressed += 1;
        }

        /// If the window has ended, start a new one. Returns `None` when it
        /// had not ended, else the lines dropped in the ended window (if any).
        pub(super) fn roll(&mut self, now: std::time::Instant) -> Option<Option<u64>> {
            if now.saturating_duration_since(self.start) < LOG_WINDOW {
                return None;
            }
            let dropped = (self.suppressed > 0).then_some(self.suppressed);
            *self = Self::new(now);
            Some(dropped)
        }

        /// Decide one line. At most `limit` lines are emitted per window,
        /// except that a `protected` line is always emitted. Returns whether to
        /// emit, and the lines dropped in a window that just ended.
        pub(super) fn decide(
            &mut self,
            now: std::time::Instant,
            limit: u32,
            protected: bool,
        ) -> (bool, Option<u64>) {
            let summary = self.roll(now).flatten();
            let emit = protected || self.emitted < limit;
            if emit {
                self.emitted += 1;
            } else {
                self.suppressed += 1;
            }
            (emit, summary)
        }
    }

    /// Lock-free front door for a shared bucket (`*unset`, `*unrecorded`).
    /// Callers with no instance record can make millions of calls, so once the
    /// bucket's lines for the current window are used, a call returns after
    /// two atomic loads, without allocating or taking a lock.
    #[derive(Default)]
    pub(super) struct FixedBucket {
        window: std::sync::atomic::AtomicU64,
        emitted: std::sync::atomic::AtomicU32,
        suppressed: std::sync::atomic::AtomicU64,
    }

    const FIXED_UNSET: usize = 0;
    const FIXED_UNRECORDED: usize = 1;
    const FIXED_NAMES: [&str; 2] = ["*unset", "*unrecorded"];

    /// The limiter's state: per-key windows plus the total window.
    pub(super) struct LogState {
        epoch: std::time::Instant,
        fixed: [FixedBucket; 2],
        windows: std::sync::Mutex<lru::LruCache<String, LogWindow>>,
        total: std::sync::Mutex<LogWindow>,
        reserve: std::sync::Mutex<LogWindow>,
        summary_budget: std::sync::Mutex<LogWindow>,
    }

    impl LogState {
        pub(super) fn with_capacity(capacity: usize, now: std::time::Instant) -> Self {
            Self {
                epoch: now,
                fixed: Default::default(),
                windows: std::sync::Mutex::new(lru::LruCache::sparse(
                    std::num::NonZeroUsize::new(capacity).expect("non-zero"),
                )),
                total: std::sync::Mutex::new(LogWindow::new(now)),
                reserve: std::sync::Mutex::new(LogWindow::new(now)),
                summary_budget: std::sync::Mutex::new(LogWindow::new(now)),
            }
        }

        fn window_id(&self, now: std::time::Instant) -> u64 {
            now.saturating_duration_since(self.epoch).as_secs() / LOG_WINDOW.as_secs()
        }

        /// False when the shared bucket has used this window's lines: the
        /// call is dropped (and counted) without any lock or allocation.
        fn fixed_open(&self, which: usize, now: std::time::Instant) -> bool {
            use std::sync::atomic::Ordering::Relaxed;
            let b = &self.fixed[which];
            if b.window.load(Relaxed) == self.window_id(now)
                && b.emitted.load(Relaxed) >= MAX_LOG_LINES_PER_WINDOW
            {
                b.suppressed.fetch_add(1, Relaxed);
                return false;
            }
            true
        }

        /// Record a decided call against the bucket; returns the lines the
        /// front door dropped since the last call, to be reported.
        fn fixed_record(&self, which: usize, now: std::time::Instant, emitted: bool) -> u64 {
            use std::sync::atomic::Ordering::Relaxed;
            let b = &self.fixed[which];
            if b.window.swap(self.window_id(now), Relaxed) != self.window_id(now) {
                b.emitted.store(0, Relaxed);
            }
            if emitted {
                b.emitted.fetch_add(1, Relaxed);
            }
            b.suppressed.swap(0, Relaxed)
        }

        #[cfg(test)]
        pub(super) fn windows_lock_for_test(
            &self,
        ) -> std::sync::MutexGuard<'_, lru::LruCache<String, LogWindow>> {
            self.windows.lock().unwrap_or_else(|e| e.into_inner())
        }

        #[cfg(test)]
        pub(super) fn tracked_keys(&self) -> usize {
            self.windows.lock().unwrap_or_else(|e| e.into_inner()).len()
        }

        #[cfg(test)]
        pub(super) fn capacity(&self) -> usize {
            self.windows
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .cap()
                .get()
        }
    }

    /// Lines emitted in `key`'s current window of the process-wide state.
    /// For tests whose guest runs on another thread, where the thread-local
    /// log capture cannot see it.
    #[cfg(test)]
    pub(crate) fn window_emitted_for_test(key: &str) -> Option<u32> {
        LOG_STATE
            .windows
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .peek(key)
            .map(LogWindow::emitted)
    }

    static LOG_STATE: LazyLock<LogState> =
        LazyLock::new(|| LogState::with_capacity(LOG_WINDOW_CAPACITY, log_now()));

    /// The outcome of one decision: whether to emit the line, and the dropped
    /// line counts to report (`(key, lines)`; the key `*` is the total).
    #[derive(Debug, PartialEq, Eq)]
    pub(super) struct Outcome {
        pub emit: bool,
        pub summaries: Vec<(String, u64)>,
    }

    /// Per-contract decision, then the all-contracts budget. A line is
    /// emitted only when both allow it, except that a key within its fair
    /// share may use a separate reserve once the total is spent (so the node
    /// ceiling is the total plus the reserve). Any call that starts a new total
    /// window also reports every ended window's dropped count, so a key that
    /// went quiet is still reported.
    pub(super) fn decide_in(state: &LogState, now: std::time::Instant, key: &str) -> Outcome {
        let mut summaries = Vec::new();
        let mut windows = state.windows.lock().unwrap_or_else(|e| e.into_inner());
        let mut total = state.total.lock().unwrap_or_else(|e| e.into_inner());
        let mut reserve = state.reserve.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(dropped) = total.roll(now) {
            if let Some(n) = dropped {
                summaries.push(("*".to_owned(), n));
            }
            for (k, w) in windows.iter_mut() {
                if let Some(Some(n)) = w.roll(now) {
                    summaries.push((k.clone(), n));
                }
            }
        }
        if !windows.contains(key) {
            if let Some((evicted, w)) = windows.push(key.to_owned(), LogWindow::new(now)) {
                if w.suppressed() > 0 {
                    summaries.push((evicted, w.suppressed()));
                }
            }
        }
        let w = windows.get_mut(key).expect("inserted above");
        let (mut emit, summary) = w.decide(now, MAX_LOG_LINES_PER_WINDOW, false);
        if let Some(n) = summary {
            summaries.push((key.to_owned(), n));
        }
        if emit {
            let protected = w.emitted() <= FAIR_SHARE_LINES_PER_WINDOW;
            emit = total.take(now, MAX_LOG_LINES_PER_WINDOW_TOTAL)
                || (protected && reserve.take(now, FAIR_SHARE_RESERVE_LINES_PER_WINDOW));
            if !emit {
                total.note_suppressed();
            }
        }
        drop((windows, total, reserve));
        let summaries = if summaries.is_empty() {
            summaries
        } else {
            let mut budget = state
                .summary_budget
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let mut kept = Vec::new();
            let mut overflow = 0u64;
            for (k, n) in summaries {
                if budget.take(now, MAX_SUMMARY_LINES_PER_WINDOW) {
                    kept.push((k, n));
                } else {
                    overflow += n;
                }
            }
            if overflow > 0
                && budget.take(now, MAX_SUMMARY_LINES_PER_WINDOW + SUMMARY_OVERFLOW_SLACK)
            {
                kept.push(("*overflow".to_owned(), overflow));
            }
            kept
        };
        Outcome { emit, summaries }
    }

    fn report_summaries(summaries: &[(String, u64)]) {
        for (key, n) in summaries {
            tracing::info!(
                target: "contract",
                contract = %key,
                "contract log lines suppressed in the previous {}s window: {n}",
                LOG_WINDOW.as_secs()
            );
        }
    }

    /// May the guest-triggered line for instance `id` be emitted now? Charges
    /// the instance's per-invocation counter (one atomic; calls past the
    /// budget return without taking a lock), then the per-contract and total
    /// windows. `id == -1` (no instance) and ids with no record share fixed
    /// buckets.
    pub(super) fn allowed_at(state: &LogState, now: std::time::Instant, id: i64) -> bool {
        let mut exhausted_notice = false;
        let mut fixed = None;
        let key = if id == -1 {
            if !state.fixed_open(FIXED_UNSET, now) {
                return false;
            }
            fixed = Some(FIXED_UNSET);
            FIXED_NAMES[FIXED_UNSET].to_owned()
        } else {
            // A blocking `get`, not `try_get`: a caller may already hold a read
            // guard on this entry, and the map's shared lock lets a thread
            // that holds one take another even with a writer waiting
            // (pinned by `allowed_does_not_deadlock_behind_a_waiting_writer`).
            // A refused `try_get` would leave the call uncounted.
            match MEM_ADDR.get(&id) {
                Some(info) => {
                    let calls = info.value().count_log_call();
                    if calls > MAX_LOG_LINES_PER_INVOCATION + 1 {
                        return false;
                    }
                    exhausted_notice = calls == MAX_LOG_LINES_PER_INVOCATION + 1;
                    info.value().key()
                }
                None => {
                    if !state.fixed_open(FIXED_UNRECORDED, now) {
                        return false;
                    }
                    fixed = Some(FIXED_UNRECORDED);
                    FIXED_NAMES[FIXED_UNRECORDED].to_owned()
                }
            }
        };
        let outcome = decide_in(state, now, &key);
        report_summaries(&outcome.summaries);
        if let Some(which) = fixed {
            let dropped = state.fixed_record(which, now, outcome.emit);
            if dropped > 0 {
                report_summaries(&[(FIXED_NAMES[which].to_owned(), dropped)]);
            }
        }
        if exhausted_notice {
            if outcome.emit {
                tracing::info!(
                    target: "contract",
                    contract = %key,
                    "invocation log budget of {MAX_LOG_LINES_PER_INVOCATION} lines used; further lines in this invocation are dropped"
                );
            }
            return false;
        }
        outcome.emit
    }

    #[cfg(test)]
    thread_local! {
        static TEST_STATE: std::cell::RefCell<Option<std::rc::Rc<LogState>>> =
            const { std::cell::RefCell::new(None) };
    }

    /// Run `f` with this thread's host-function diagnostics drawing on a
    /// private, fresh `LogState`, so the test's counts do not depend on what
    /// other tests have drawn from the process-wide budget.
    #[cfg(test)]
    pub(crate) fn with_private_state<R>(f: impl FnOnce() -> R) -> R {
        let state = std::rc::Rc::new(LogState::with_capacity(
            LOG_WINDOW_CAPACITY,
            std::time::Instant::now(),
        ));
        TEST_STATE.with(|c| *c.borrow_mut() = Some(state));
        let r = f();
        TEST_STATE.with(|c| *c.borrow_mut() = None);
        r
    }

    /// The current time for the log budget, from the crate's time source.
    fn log_now() -> std::time::Instant {
        use crate::util::time_source::TimeSource;
        crate::util::time_source::InstantTimeSrc::new()
            .now()
            .into_std()
    }

    /// [`allowed_at`] against the process-wide state, at the current time.
    pub(crate) fn allowed(id: i64) -> bool {
        #[cfg(test)]
        if let Some(state) = TEST_STATE.with(|c| c.borrow().clone()) {
            return allowed_at(&state, log_now(), id);
        }
        allowed_at(&LOG_STATE, log_now(), id)
    }

    // TODO: this API right now is just a patch, ideally we want to impl a tracing subscriber
    // that can be used in wasm and that under the hood will just pass data to the host via
    // functions like this in a structured way
    pub(crate) fn info(id: i64, ptr: i64, len: i32) {
        info_at(&LOG_STATE, log_now(), id, ptr, len);
    }

    pub(super) fn info_at(state: &LogState, now: std::time::Instant, id: i64, ptr: i64, len: i32) {
        // Every guest-triggered line below, the diagnostics for invalid
        // arguments included, is gated by this one decision (see the
        // constants above). It is made before the message is read or built.
        if !allowed_at(state, now, id) {
            return;
        }
        if id == -1 {
            tracing::error!("freenet_log::info called with unset module id");
            return;
        }
        // No record yet is reachable from guest code (a start function runs
        // before `RunningInstance::new` records the instance), so it is an
        // ordinary refusal, not a panic.
        // Copy what is needed and release the shard guard before formatting
        // and emitting the line (#6881, see `mem_bounds`).
        let Some((key, info)) = MEM_ADDR.get(&id).map(|info| {
            (
                info.value().key(),
                MemBounds {
                    start_ptr: info.start_ptr,
                    mem_size: info.mem_size,
                },
            )
        }) else {
            tracing::debug!(
                instance_id = id,
                "freenet_log::info: instance memory not recorded"
            );
            return;
        };
        let Ok(full_len) = usize::try_from(len) else {
            tracing::warn!("Invalid negative length in freenet_log::info: {len}");
            return;
        };
        let Some(ptr) = validate_and_compute_ptr(ptr, info.start_ptr, full_len, info.mem_size)
        else {
            tracing::error!("Memory bounds violation in freenet_log::info");
            return;
        };
        // Only a bounded prefix is read: the guest picks `len`, and logging all
        // of it lets one call write up to the whole linear memory to the logs.
        let take = full_len.min(super::super::error::MAX_GUEST_ERROR_TEXT_BYTES);
        // SAFETY: `ptr` was validated by `validate_and_compute_ptr` for
        // `full_len >= take` bytes inside the instance's linear memory. The
        // slice is read as plain bytes; invalid UTF-8 is replaced lossily.
        let bytes = unsafe { std::slice::from_raw_parts(ptr, take) };
        let msg = guest_log_message(bytes, full_len);
        tracing::info!(target: "contract", contract = %key, "{msg}");
    }
}

pub(super) mod rand {
    use ::rand::{RngCore, rng};

    use super::*;

    pub(crate) fn rand_bytes(id: i64, ptr: i64, len: u32) {
        if id == -1 {
            guest_error!(
                id,
                "freenet_rand::rand_bytes called with unset module id; \
                 output buffer NOT written — caller will read uninitialized memory"
            );
            return;
        }
        // No record yet is reachable from guest code (a start function runs
        // before `RunningInstance::new` records the instance), so it is an
        // ordinary refusal, not a panic.
        let Some(info) = mem_bounds(id) else {
            tracing::debug!(
                instance_id = id,
                "freenet_rand::rand_bytes: instance memory not recorded"
            );
            return;
        };
        let Some(ptr) = validate_and_compute_ptr(ptr, info.start_ptr, len as usize, info.mem_size)
        else {
            guest_error!(id, "Memory bounds violation in freenet_rand::rand_bytes");
            return;
        };
        // SAFETY: `ptr` was validated by `validate_and_compute_ptr` to point to `len`
        // bytes within the WASM linear memory, so constructing a mutable slice is valid.
        let slice = unsafe { &mut *std::ptr::slice_from_raw_parts_mut(ptr, len as usize) };
        let mut rng = rng();
        rng.fill_bytes(slice);
    }
}

pub(super) mod time {
    use super::*;
    use chrono::{DateTime, Utc as UtcOriginal};
    use std::cell::RefCell;

    use crate::util::time_source::DynTimeSource;

    thread_local! {
        /// Overrides the wall clock handed to a contract by [`utc_now`], for this
        /// thread only. `None` — the production state — means the real clock.
        ///
        /// Contract WASM execution runs on a dedicated blocking thread (see
        /// `execute_wasm_blocking` in `engine/wasmtime_engine.rs`), never on the
        /// caller's thread, so this slot is only ever populated by that funnel
        /// carrying an override captured from the calling thread across the
        /// `spawn_blocking` boundary — never set directly from contract-call code.
        static CONTRACT_CLOCK: RefCell<Option<DynTimeSource>> = const { RefCell::new(None) };
    }

    /// The wall-clock instant a contract sees.
    ///
    /// Routed through [`DynTimeSource`] rather than calling `Utc::now()` directly
    /// so that a test CAN control what a contract believes the time to be.
    /// `.claude/rules/testing.md` requires a `TimeSource` rather than a bare
    /// `now()`; this was the one call reachable from WASM guest code that still
    /// called the real clock directly.
    ///
    /// Why it matters beyond the rule: `update_determinism` detects a
    /// clock-reading contract by calling merge twice and comparing bytes, so it
    /// only fires when an expiry boundary happens to fall inside the few hundred
    /// milliseconds between those two calls. Against a contract with hour-scale
    /// windows nothing crosses a boundary and it reads clean — so a clean verdict
    /// could not be told apart from "we did not catch it". With an injectable
    /// clock the two calls can be placed an hour apart deliberately and any
    /// clock reader is caught by construction. See #5465 and #5462.
    fn contract_now() -> DateTime<UtcOriginal> {
        // Read the override out before falling back, so the `RefCell` borrow has
        // ended by the time anything else runs.
        let overridden = CONTRACT_CLOCK.with(|slot| {
            slot.borrow()
                .as_ref()
                .map(|source| DateTime::<UtcOriginal>::from(source.system_time_now()))
        });
        overridden.unwrap_or_else(UtcOriginal::now)
    }

    /// Restores the previous contract clock when dropped.
    ///
    /// Restores the PREVIOUS value rather than clearing, so nesting is safe and an
    /// inner override cannot silently unset an outer one.
    ///
    /// **Must be dropped on the thread it was created on.** The override is a
    /// THREAD-LOCAL, so this guard is only sound when created and dropped on the
    /// same OS thread — e.g. held across synchronous calls only, never across an
    /// `.await` point on a multi-thread runtime, where tokio's work-stealing
    /// scheduler may resume the task on a different worker thread. `Drop` checks
    /// this and refuses to restore across a thread change (see below) rather
    /// than silently corrupting whichever thread's clock it lands on.
    #[must_use = "the override is reverted as soon as this guard is dropped"]
    pub(crate) struct ContractClockGuard {
        previous: Option<DynTimeSource>,
        installed_on: std::thread::ThreadId,
    }

    impl Drop for ContractClockGuard {
        fn drop(&mut self) {
            if std::thread::current().id() != self.installed_on {
                // Restoring `previous` here would write it into THIS thread's
                // slot, not the thread that installed it — corrupting whatever
                // this thread's own clock state was, while the installing
                // thread's override is never restored at all. Neither thread can
                // be made correct from here, so refuse and surface it loudly
                // instead of silently corrupting one of them.
                tracing::error!(
                    "ContractClockGuard dropped on a different thread than it was \
                     installed on — the override was NOT restored on either \
                     thread. This guard must not be held across an .await point \
                     on a multi-thread runtime."
                );
                return;
            }
            let previous = self.previous.take();
            CONTRACT_CLOCK.with(|slot| *slot.borrow_mut() = previous);
        }
    }

    /// Make contracts executed ON THIS THREAD read `source` instead of the real
    /// clock, until the returned guard drops.
    ///
    /// This is the low-level primitive `execute_wasm_blocking` uses to carry an
    /// override across the `spawn_blocking`/dedicated-thread boundary — see
    /// [`current_contract_clock_override`]. Test code should call this on
    /// whichever thread actually invokes the contract call (e.g. the test's own
    /// thread when driving a `RuntimeOracle` synchronously); the funnel then
    /// propagates it to the worker thread that runs the WASM. See
    /// [`ContractClockGuard`]'s docs for why the guard must not cross threads.
    pub(crate) fn override_contract_clock(source: DynTimeSource) -> ContractClockGuard {
        let previous = CONTRACT_CLOCK.with(|slot| slot.borrow_mut().replace(source));
        ContractClockGuard {
            previous,
            installed_on: std::thread::current().id(),
        }
    }

    /// Read this thread's current override, if any, so it can be carried across
    /// to the thread that will actually execute the contract.
    ///
    /// Contract execution deliberately runs on a different thread from the
    /// caller (`spawn_blocking` on a multi-thread runtime, a dedicated
    /// `std::thread` otherwise — `execute_wasm_blocking`, the #4441 whole-node
    /// hang fix), so a thread-local override installed on the calling thread
    /// never reaches `utc_now` on its own. `execute_wasm_blocking` calls this on
    /// the calling thread, then re-installs the result on the worker thread for
    /// the duration of that one call, so production (which never overrides)
    /// forwards `None` and pays nothing.
    pub(crate) fn current_contract_clock_override() -> Option<DynTimeSource> {
        CONTRACT_CLOCK.with(|slot| slot.borrow().clone())
    }

    pub(crate) fn utc_now(id: i64, ptr: i64) {
        if id == -1 {
            guest_error!(
                id,
                "freenet_time::utc_now called with unset module id; \
                 output buffer NOT written — caller will read uninitialized memory"
            );
            return;
        }
        // No record yet is reachable from guest code (a start function runs
        // before `RunningInstance::new` records the instance), so it is an
        // ordinary refusal, not a panic.
        let Some(info) = mem_bounds(id) else {
            tracing::debug!(
                instance_id = id,
                "freenet_time::utc_now: instance memory not recorded"
            );
            return;
        };
        let now = contract_now();
        let Some(ptr) = validate_and_compute_ptr(
            ptr,
            info.start_ptr,
            std::mem::size_of::<DateTime<UtcOriginal>>(),
            info.mem_size,
        ) else {
            guest_error!(id, "Memory bounds violation in freenet_time::utc_now");
            return;
        };
        // SAFETY: `ptr` was validated by `validate_and_compute_ptr` to point to
        // `size_of::<DateTime<UtcOriginal>>()` writable bytes within WASM linear
        // memory. Guest offsets have no alignment guarantee, so `write_unaligned`
        // is required.
        unsafe {
            ptr.cast::<DateTime<UtcOriginal>>().write_unaligned(now);
        };
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use crate::util::time_source::SharedMockTimeSource;

        /// Cheap, no-wasmtime pin for the claim in [`ContractClockGuard`]'s doc
        /// comment: nesting restores the PREVIOUS value, not `None` — an inner
        /// override cannot silently unset an outer one.
        #[test]
        fn nested_overrides_restore_in_lifo_order() {
            assert!(
                current_contract_clock_override().is_none(),
                "test thread must start with no override, or this test proves nothing"
            );

            let outer = Arc::new(SharedMockTimeSource::new()) as DynTimeSource;
            let outer_guard = override_contract_clock(Arc::clone(&outer));
            assert!(Arc::ptr_eq(
                &current_contract_clock_override().expect("outer override missing"),
                &outer
            ));

            {
                let inner = Arc::new(SharedMockTimeSource::new()) as DynTimeSource;
                let _inner_guard = override_contract_clock(Arc::clone(&inner));
                assert!(Arc::ptr_eq(
                    &current_contract_clock_override().expect("inner override missing"),
                    &inner
                ));
            } // inner guard drops here

            assert!(
                Arc::ptr_eq(
                    &current_contract_clock_override().expect("outer override was not restored"),
                    &outer
                ),
                "dropping the inner guard must restore the outer override, not clear it"
            );

            drop(outer_guard);
            assert!(
                current_contract_clock_override().is_none(),
                "dropping the outermost guard must restore the real-clock state (None)"
            );
        }

        /// A guard dropped on a different thread than it was created on must NOT
        /// restore its `previous` value into that thread's slot — doing so would
        /// silently corrupt whichever thread's clock state it lands on. Pins the
        /// refusal added to `ContractClockGuard::drop`.
        #[test]
        fn guard_dropped_on_a_different_thread_does_not_corrupt_that_threads_clock() {
            let creator_clock = Arc::new(SharedMockTimeSource::new()) as DynTimeSource;
            let guard = override_contract_clock(Arc::clone(&creator_clock));

            let other_thread_clock = Arc::new(SharedMockTimeSource::new()) as DynTimeSource;
            std::thread::spawn(move || {
                assert!(
                    current_contract_clock_override().is_none(),
                    "a fresh OS thread must start with no override"
                );
                let other_guard = override_contract_clock(Arc::clone(&other_thread_clock));

                // Drop the OTHER thread's guard here, on THIS thread — the misuse
                // this test exists to catch.
                drop(guard);

                assert!(
                    Arc::ptr_eq(
                        &current_contract_clock_override()
                            .expect("this thread's own override must survive"),
                        &other_thread_clock
                    ),
                    "a cross-thread drop must not overwrite this thread's own override"
                );
                drop(other_guard);
            })
            .join()
            .unwrap();
        }

        /// Regression test for misaligned guest pointers passed to `utc_now`:
        /// guest linear-memory offsets have no alignment guarantee, so every
        /// offset within bounds must succeed without UB/panic and write the
        /// exact `DateTime<Utc>` bytes without touching adjacent sentinel bytes.
        /// Note: under debug `ub_checks` (or Miri), an aligned `ptr::write` on
        /// misaligned offsets is caught directly; in release builds on x86_64
        /// this still pins exact byte placement and bounds enforcement.
        #[test]
        fn utc_now_writes_exact_timestamp_at_unaligned_guest_offsets() {
            use freenet_stdlib::prelude::{CodeHash, DelegateKey};

            use crate::util::time_source::TimeSource;
            use crate::wasm_runtime::runtime::{InstanceInfo, Key};

            struct MemAddrGuard(InstanceId);
            impl Drop for MemAddrGuard {
                fn drop(&mut self) {
                    MEM_ADDR.remove(&self.0);
                }
            }

            const SENTINEL: u8 = 0xAA;

            let test_id = next_instance_id();
            let mock_clock = Arc::new(SharedMockTimeSource::new());
            let expected = DateTime::<UtcOriginal>::from(mock_clock.system_time_now());
            let _clock_guard = override_contract_clock(Arc::clone(&mock_clock) as DynTimeSource);

            let size = std::mem::size_of::<DateTime<UtcOriginal>>();
            let align = std::mem::align_of::<DateTime<UtcOriginal>>();
            assert!(
                align > 1,
                "premise: DateTime<Utc> requires >1-byte alignment so misaligned offsets exist"
            );

            let mut mem = vec![SENTINEL; size + align + 8];
            let dk = DelegateKey::new([0x11; 32], CodeHash::new([0x22; 32]));
            let _mem_guard = MemAddrGuard(test_id);

            let valid_offsets: Vec<usize> = (0..=align)
                .chain(std::iter::once(mem.len() - size))
                .collect();

            for offset in valid_offsets {
                mem.fill(SENTINEL);
                // Refresh `MEM_ADDR` after `mem.fill` creates a `&mut [u8]` so
                // the exposed base pointer stays valid under Stacked/Tree Borrows.
                MEM_ADDR.insert(
                    test_id,
                    InstanceInfo::new(
                        mem.as_mut_ptr() as i64,
                        mem.len(),
                        Key::Delegate(dk.clone()),
                    ),
                );
                utc_now(test_id, offset as i64);

                // SAFETY: `offset + size <= mem.len()`, `utc_now` wrote a valid
                // `DateTime<UtcOriginal>` bit pattern into `[offset, offset + size)`,
                // and `read_unaligned` handles arbitrary byte alignment.
                let actual = unsafe {
                    mem.as_ptr()
                        .add(offset)
                        .cast::<DateTime<UtcOriginal>>()
                        .read_unaligned()
                };
                assert_eq!(actual, expected, "timestamp mismatch at offset {offset}");
                assert!(
                    mem[..offset].iter().all(|&b| b == SENTINEL),
                    "bytes before offset {offset} were clobbered"
                );
                assert!(
                    mem[offset + size..].iter().all(|&b| b == SENTINEL),
                    "bytes after offset {offset} were clobbered"
                );
            }

            // Out-of-bounds and negative offsets must leave memory untouched.
            for bad_offset in [-1i64, (mem.len() - size + 1) as i64, mem.len() as i64] {
                mem.fill(SENTINEL);
                MEM_ADDR.insert(
                    test_id,
                    InstanceInfo::new(
                        mem.as_mut_ptr() as i64,
                        mem.len(),
                        Key::Delegate(dk.clone()),
                    ),
                );
                utc_now(test_id, bad_offset);
                assert!(
                    mem.iter().all(|&b| b == SENTINEL),
                    "out-of-bounds offset {bad_offset} modified guest memory"
                );
            }
        }
    }
}

/// Host functions for delegate mutable context access.
///
/// These allow a delegate to read/write a persistent context buffer
/// that the runtime maintains across `process()` invocations within
/// a single conversation (from initial app message to final response).
///
/// These functions use the thread-local `CURRENT_DELEGATE_INSTANCE` to find
/// the right environment, so delegates don't need to pass an instance ID.
/// The WASM module just calls these with pointer/length arguments.
///
/// ## Error Codes
/// - Returns non-negative values on success (usually byte counts)
/// - Returns `ERR_NOT_IN_PROCESS` (-1) if called outside process()
/// - Returns `ERR_INVALID_PARAM` (-4) for invalid parameters (negative length)
/// - Returns `ERR_CONTEXT_TOO_LARGE` (-5) if context meets or exceeds `DelegateContext::MAX_SIZE` (or exceeds `i32::MAX` on read)
pub(super) mod delegate_context {
    use super::*;

    /// Returns the current context length in bytes.
    ///
    /// ## Returns
    /// - Non-negative: context length in bytes
    /// - `ERR_NOT_IN_PROCESS`: called outside process()
    /// - `ERR_CONTEXT_TOO_LARGE`: context exceeds i32::MAX bytes
    pub(crate) fn context_len() -> i32 {
        let id = current_instance_id();
        if id == -1 {
            guest_warn!(id, "delegate context_len called outside process()");
            return error_codes::ERR_NOT_IN_PROCESS;
        }
        let Some(env) = DELEGATE_ENV.get(&id) else {
            guest_warn!(id, "delegate call env not set for instance {id}");
            return error_codes::ERR_NOT_IN_PROCESS;
        };
        let len = env.context.borrow().len();
        if len > i32::MAX as usize {
            return error_codes::ERR_CONTEXT_TOO_LARGE;
        }
        len as i32
    }

    /// Reads the context bytes into the WASM linear memory at `ptr`.
    ///
    /// ## Returns
    /// - Non-negative: number of bytes written (min of context length and `len`)
    /// - `ERR_NOT_IN_PROCESS`: called outside process()
    /// - `ERR_INVALID_PARAM`: invalid parameter (negative length)
    pub(crate) fn context_read(ptr: i64, len: i32) -> i32 {
        let id = current_instance_id();
        if id == -1 {
            guest_warn!(id, "delegate context_read called outside process()");
            return error_codes::ERR_NOT_IN_PROCESS;
        }
        if len < 0 {
            guest_warn!(
                id,
                "delegate context_read called with negative length: {len}"
            );
            return error_codes::ERR_INVALID_PARAM;
        }
        let Some(info) = mem_bounds(id) else {
            guest_warn!(id, "instance mem space not recorded for {id}");
            return error_codes::ERR_NOT_IN_PROCESS;
        };
        let Some(env) = DELEGATE_ENV.get(&id) else {
            guest_warn!(id, "delegate call env not set for instance {id}");
            return error_codes::ERR_NOT_IN_PROCESS;
        };
        let context = env.context.borrow();
        let to_copy = context.len().min(len as usize);
        if to_copy == 0 {
            return 0;
        }
        let Some(dst) = validate_and_compute_ptr(ptr, info.start_ptr, to_copy, info.mem_size)
        else {
            guest_error!(id, "Memory bounds violation in delegate context_read");
            return error_codes::ERR_MEMORY_BOUNDS;
        };
        // SAFETY: `dst` was validated by `validate_and_compute_ptr` to be within WASM
        // linear memory bounds, and `env.context` is a valid `Vec<u8>` with at least
        // `to_copy` bytes.
        unsafe {
            std::ptr::copy_nonoverlapping(context.as_ptr(), dst, to_copy);
        }
        to_copy as i32
    }

    /// Writes `len` bytes from the WASM linear memory at `ptr` into the context,
    /// replacing any existing content.
    ///
    /// ## Returns
    /// - `SUCCESS` (0): write succeeded
    /// - `ERR_NOT_IN_PROCESS`: called outside process()
    /// - `ERR_INVALID_PARAM`: invalid parameter (negative length)
    /// - `ERR_CONTEXT_TOO_LARGE`: `len` meets or exceeds `DelegateContext::MAX_SIZE`
    pub(crate) fn context_write(ptr: i64, len: i32) -> i32 {
        let id = current_instance_id();
        if id == -1 {
            guest_warn!(id, "delegate context_write called outside process()");
            return error_codes::ERR_NOT_IN_PROCESS;
        }
        if len < 0 {
            guest_warn!(
                id,
                "delegate context_write called with negative length: {len}"
            );
            return error_codes::ERR_INVALID_PARAM;
        }
        if (len as usize) >= freenet_stdlib::prelude::DelegateContext::MAX_SIZE {
            guest_warn!(
                id,
                len,
                max = freenet_stdlib::prelude::DelegateContext::MAX_SIZE,
                "delegate context_write rejected: length meets or exceeds DelegateContext::MAX_SIZE"
            );
            return error_codes::ERR_CONTEXT_TOO_LARGE;
        }
        let Some(info) = mem_bounds(id) else {
            guest_warn!(id, "instance mem space not recorded for {id}");
            return error_codes::ERR_NOT_IN_PROCESS;
        };
        // `get`, NOT `get_mut`: see the `context` field's rustdoc. A `&mut`
        // here would put every other field — including the identity fields the
        // secret memo's soundness rests on — back within reach of rebinding.
        let Some(env) = DELEGATE_ENV.get(&id) else {
            guest_warn!(id, "delegate call env not set for instance {id}");
            return error_codes::ERR_NOT_IN_PROCESS;
        };
        if len == 0 {
            env.context.borrow_mut().clear();
            return error_codes::SUCCESS;
        }
        let Some(src) = validate_and_compute_ptr(ptr, info.start_ptr, len as usize, info.mem_size)
        else {
            guest_error!(id, "Memory bounds violation in delegate context_write");
            return error_codes::ERR_MEMORY_BOUNDS;
        };
        // SAFETY: `src` was validated by `validate_and_compute_ptr` to point to `len`
        // bytes within the WASM linear memory.
        let bytes = unsafe { std::slice::from_raw_parts(src, len as usize) };
        *env.context.borrow_mut() = bytes.to_vec();
        error_codes::SUCCESS
    }
}

/// Host functions for synchronous delegate secret access.
///
/// These eliminate the GetSecretRequest/GetSecretResponse round-trip
/// by allowing delegates to read/write secrets directly during `process()`.
///
/// Like the context functions, these use the thread-local current instance ID.
///
/// ## Error Codes
/// - Returns non-negative values on success (usually byte counts)
/// - Returns `ERR_NOT_IN_PROCESS` (-1) if called outside process()
/// - Returns `ERR_SECRET_NOT_FOUND` (-2) if secret doesn't exist
/// - Returns `ERR_STORAGE_FAILED` (-3) if storage operation failed. A secret
///   READ that fails with an I/O error (as opposed to the secret being absent)
///   also returns this, and additionally poisons the call: later
///   `set_secret` / `remove_secret` / `create_delegate` are refused and the
///   whole `process()` call fails when it returns (#5857).
/// - Returns `ERR_INVALID_PARAM` (-4) for invalid parameters (negative length)
/// - Returns `ERR_BUFFER_TOO_SMALL` (-6) if output buffer is too small
pub(super) mod delegate_secrets {
    use super::*;

    /// Get the length of a secret without retrieving its value.
    /// This allows the caller to allocate the right buffer size before calling get_secret.
    ///
    /// ## Returns
    /// - Non-negative: secret length in bytes
    /// - `ERR_NOT_IN_PROCESS`: called outside process()
    /// - `ERR_SECRET_NOT_FOUND`: secret doesn't exist
    /// - `ERR_STORAGE_FAILED`: the read failed (I/O); the call is poisoned
    /// - `ERR_INVALID_PARAM`: invalid parameter (negative key length)
    pub(crate) fn get_secret_len(key_ptr: i64, key_len: i32) -> i32 {
        let id = current_instance_id();
        if id == -1 {
            guest_warn!(id, "delegate get_secret_len called outside process()");
            return error_codes::ERR_NOT_IN_PROCESS;
        }
        if key_len < 0 {
            guest_warn!(
                id,
                "delegate get_secret_len called with negative key_len: {key_len}"
            );
            return error_codes::ERR_INVALID_PARAM;
        }
        let Some(info) = mem_bounds(id) else {
            guest_warn!(id, "instance mem space not recorded for {id}");
            return error_codes::ERR_NOT_IN_PROCESS;
        };
        let Some(env) = DELEGATE_ENV.get(&id) else {
            guest_warn!(id, "delegate call env not set for instance {id}");
            return error_codes::ERR_NOT_IN_PROCESS;
        };

        // Read the secret key from WASM memory
        let Some(key_src) =
            validate_and_compute_ptr(key_ptr, info.start_ptr, key_len as usize, info.mem_size)
        else {
            guest_error!(id, "Memory bounds violation in delegate get_secret_len");
            return error_codes::ERR_MEMORY_BOUNDS;
        };
        // SAFETY: `key_src` was validated by `validate_and_compute_ptr` to point to
        // `key_len` bytes within the WASM linear memory.
        let key_bytes = unsafe { std::slice::from_raw_parts(key_src, key_len as usize) };
        let secret_id = SecretsId::new(key_bytes.to_vec());

        // Look up the secret. The scope is `Local` for single-user nodes and
        // `User` when this call runs under a hosted-mode user token (P2 of
        // #4381). The scope comes solely from the connection-derived
        // `user_context`, never from anything the delegate can influence.
        //
        // Goes through `with_secret` so the `get_secret` that the stdlib issues
        // straight after this one is served from the memo rather than repeating
        // the read and the decrypt.
        match env.with_secret(&secret_id, |plaintext| plaintext.len()) {
            Ok(len) => {
                if len > i32::MAX as usize {
                    // Secret is larger than i32::MAX, return max representable
                    i32::MAX
                } else {
                    len as i32
                }
            }
            Err(e) => {
                tracing::debug!(
                    delegate = %env.delegate_key,
                    secret_id = %secret_id,
                    error = %e,
                    "get_secret_len: secret not found or storage error"
                );
                env.classify_secret_read_error(&secret_id, &e)
            }
        }
    }

    /// Get a secret by key. The key is read from WASM memory at `key_ptr` (length `key_len`).
    /// The secret value is written to WASM memory at `out_ptr` (max `out_len` bytes).
    ///
    /// ## Returns
    /// - Non-negative: number of bytes written
    /// - `ERR_NOT_IN_PROCESS`: called outside process()
    /// - `ERR_SECRET_NOT_FOUND`: secret doesn't exist
    /// - `ERR_STORAGE_FAILED`: the read failed (I/O); the call is poisoned
    /// - `ERR_INVALID_PARAM`: invalid parameter (negative length)
    /// - `ERR_BUFFER_TOO_SMALL`: output buffer is too small (use get_secret_len first)
    pub(crate) fn get_secret(key_ptr: i64, key_len: i32, out_ptr: i64, out_len: i32) -> i32 {
        let id = current_instance_id();
        if id == -1 {
            guest_warn!(id, "delegate get_secret called outside process()");
            return error_codes::ERR_NOT_IN_PROCESS;
        }
        if key_len < 0 || out_len < 0 {
            guest_warn!(
                id,
                "delegate get_secret called with negative lengths: key_len={key_len}, out_len={out_len}"
            );
            return error_codes::ERR_INVALID_PARAM;
        }
        let Some(info) = mem_bounds(id) else {
            guest_warn!(id, "instance mem space not recorded for {id}");
            return error_codes::ERR_NOT_IN_PROCESS;
        };
        let Some(env) = DELEGATE_ENV.get(&id) else {
            guest_warn!(id, "delegate call env not set for instance {id}");
            return error_codes::ERR_NOT_IN_PROCESS;
        };

        // Read the secret key from WASM memory
        let Some(key_src) =
            validate_and_compute_ptr(key_ptr, info.start_ptr, key_len as usize, info.mem_size)
        else {
            guest_error!(id, "Memory bounds violation in delegate get_secret (key)");
            return error_codes::ERR_MEMORY_BOUNDS;
        };
        // SAFETY: `key_src` was validated by `validate_and_compute_ptr` to point to
        // `key_len` bytes within the WASM linear memory.
        let key_bytes = unsafe { std::slice::from_raw_parts(key_src, key_len as usize) };
        let secret_id = SecretsId::new(key_bytes.to_vec());

        // Look up the secret (scope per the connection's user_context; see
        // get_secret_len). Normally a memo hit: the stdlib's `get_secret_len`
        // ran moments ago on this same key.
        match env.with_secret(&secret_id, |plaintext| {
            let secret_len = plaintext.len();
            let out_len_usize = out_len as usize;

            // Check if buffer is large enough
            if secret_len > out_len_usize {
                tracing::debug!(
                    "delegate get_secret buffer too small: need {secret_len}, have {out_len_usize}"
                );
                return error_codes::ERR_BUFFER_TOO_SMALL;
            }

            if secret_len == 0 {
                return 0;
            }

            let Some(dst) =
                validate_and_compute_ptr(out_ptr, info.start_ptr, secret_len, info.mem_size)
            else {
                guest_error!(
                    id,
                    "Memory bounds violation in delegate get_secret (output)"
                );
                return error_codes::ERR_MEMORY_BOUNDS;
            };
            // SAFETY: `dst` was validated by `validate_and_compute_ptr` to point to
            // `secret_len` bytes within WASM linear memory, and `plaintext` is a
            // valid byte slice of that length.
            //
            // Memory hygiene boundary: the host-side `plaintext` is
            // `Zeroizing<Vec<u8>>` so its allocation is wiped when
            // this function returns. The copy destination — WASM
            // linear memory inside the delegate instance — is NOT
            // wiped by us; the delegate is responsible for zeroing
            // its own buffer when done. The corresponding stdlib-
            // side `Zeroize` derive is tracked under #4137 and will
            // ship in a follow-up once a freenet-stdlib release is
            // cut for it (stdlib-first release policy).
            unsafe {
                std::ptr::copy_nonoverlapping(plaintext.as_ptr(), dst, secret_len);
            }
            secret_len as i32
        }) {
            Ok(code) => code,
            Err(e) => {
                tracing::debug!(
                    delegate = %env.delegate_key,
                    secret_id = %secret_id,
                    error = %e,
                    "get_secret: secret not found or storage error"
                );
                env.classify_secret_read_error(&secret_id, &e)
            }
        }
    }

    /// Store a secret. The key is at `key_ptr` (length `key_len`),
    /// the value is at `val_ptr` (length `val_len`).
    ///
    /// ## Returns
    /// - `SUCCESS` (0): store succeeded
    /// - `ERR_NOT_IN_PROCESS`: called outside process()
    /// - `ERR_STORAGE_FAILED`: storage operation failed, or an earlier secret
    ///   read in this call failed (the call is poisoned, #5857)
    /// - `ERR_INVALID_PARAM`: invalid parameter (negative length, a key longer
    ///   than `MAX_SECRET_KEY_BYTES`, or a value longer than
    ///   `MAX_SECRET_VALUE_BYTES` unless the key already holds a value at
    ///   least that large)
    pub(crate) fn set_secret(key_ptr: i64, key_len: i32, val_ptr: i64, val_len: i32) -> i32 {
        use crate::wasm_runtime::secrets_store::{MAX_SECRET_KEY_BYTES, MAX_SECRET_VALUE_BYTES};
        let id = current_instance_id();
        if id == -1 {
            guest_warn!(id, "delegate set_secret called outside process()");
            return error_codes::ERR_NOT_IN_PROCESS;
        }
        if key_len < 0 || val_len < 0 {
            guest_warn!(
                id,
                "delegate set_secret called with negative lengths: key_len={key_len}, val_len={val_len}"
            );
            return error_codes::ERR_INVALID_PARAM;
        }
        if key_len as usize > MAX_SECRET_KEY_BYTES {
            static REFUSED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            if let Some(total) = count_for_rate_limited_warn(&REFUSED) {
                guest_warn!(
                    id,
                    key_len,
                    max_key = MAX_SECRET_KEY_BYTES,
                    refused_total = total,
                    "delegate set_secret refused: key too long"
                );
            }
            return error_codes::ERR_INVALID_PARAM;
        }
        let Some(info) = mem_bounds(id) else {
            guest_warn!(id, "instance mem space not recorded for {id}");
            return error_codes::ERR_NOT_IN_PROCESS;
        };
        let Some(env) = DELEGATE_ENV.get(&id) else {
            guest_warn!(id, "delegate call env not set for instance {id}");
            return error_codes::ERR_NOT_IN_PROCESS;
        };

        // Read key and value from WASM memory
        let Some(key_src) =
            validate_and_compute_ptr(key_ptr, info.start_ptr, key_len as usize, info.mem_size)
        else {
            guest_error!(id, "Memory bounds violation in delegate set_secret (key)");
            return error_codes::ERR_MEMORY_BOUNDS;
        };
        // SAFETY: `key_src` was validated by `validate_and_compute_ptr` to point to
        // `key_len` bytes within the WASM linear memory.
        let key_bytes = unsafe { std::slice::from_raw_parts(key_src, key_len as usize) };
        let secret_id = SecretsId::new(key_bytes.to_vec());
        let scope = env.secret_scope();

        // A value over the cap is accepted only as a rewrite of a value that is
        // already stored at least that large (written before the cap existed),
        // so such a delegate can still update it, never grow it. The stored size
        // is estimated from the blob's file length; the quota still applies.
        if val_len as usize > MAX_SECRET_VALUE_BYTES {
            let stored =
                env.secret_store()
                    .stored_plaintext_len(&env.delegate_key, &secret_id, &scope);
            if stored.is_none_or(|stored| val_len as u64 > stored) {
                static REFUSED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
                if let Some(total) = count_for_rate_limited_warn(&REFUSED) {
                    guest_warn!(
                        id,
                        val_len,
                        max_value = MAX_SECRET_VALUE_BYTES,
                        refused_total = total,
                        "delegate set_secret refused: value too long"
                    );
                }
                return error_codes::ERR_INVALID_PARAM;
            }
        }

        let Some(val_src) =
            validate_and_compute_ptr(val_ptr, info.start_ptr, val_len as usize, info.mem_size)
        else {
            guest_error!(id, "Memory bounds violation in delegate set_secret (value)");
            return error_codes::ERR_MEMORY_BOUNDS;
        };
        // SAFETY: `val_src` was validated by `validate_and_compute_ptr` to point to
        // `val_len` bytes within the WASM linear memory.
        let value = zeroize::Zeroizing::new(
            unsafe { std::slice::from_raw_parts(val_src, val_len as usize) }.to_vec(),
        );

        if env.secret_reads_poisoned() {
            // A read failed earlier in this call and the delegate may have
            // taken it for absence; do not let it write on that belief (#5857).
            guest_error!(
                id,
                "delegate set_secret refused: an earlier secret read failed"
            );
            return error_codes::ERR_STORAGE_FAILED;
        }
        // A write changes what a read returns, so the read memo must go before
        // the store is touched at all.
        env.invalidate_secret_memo();
        match env
            .secret_store_mut()
            .store_secret(&env.delegate_key, &secret_id, scope, value)
        {
            Ok(()) => error_codes::SUCCESS,
            // Counted and logged (rate-limited) by the store; a delegate
            // retrying in a loop must not flood the log from here (#6368).
            Err(e)
                if matches!(
                    e.deref(),
                    crate::wasm_runtime::RuntimeInnerError::SecretStoreError(
                        SecretStoreError::KekMismatch
                    )
                ) =>
            {
                error_codes::ERR_STORAGE_FAILED
            }
            Err(e) => {
                // A refusal to replace a blob that does not authenticate
                // (#6323) is already counted and logged, rate-limited, by the
                // store; the guest sees the ordinary storage-failure code.
                // The same goes for a write refused by the per-delegate quota.
                if !matches!(
                    e.deref(),
                    crate::wasm_runtime::RuntimeInnerError::SecretStoreError(
                        SecretStoreError::ExistingBlobUnauthenticated(_)
                            | SecretStoreError::DelegateQuotaExceeded { .. }
                    )
                ) {
                    guest_error!(id, "delegate set_secret failed: {e}");
                }
                error_codes::ERR_STORAGE_FAILED
            }
        }
    }

    /// Check if a secret exists.
    ///
    /// ## Returns
    /// - 1: secret exists
    /// - 0: secret doesn't exist
    /// - `ERR_STORAGE_FAILED`: the read failed (I/O); the call is poisoned.
    ///   A blob that fails to authenticate still returns 0 (#6323).
    /// - `ERR_NOT_IN_PROCESS`: called outside process()
    /// - `ERR_INVALID_PARAM`: invalid parameter (negative length)
    pub(crate) fn has_secret(key_ptr: i64, key_len: i32) -> i32 {
        let id = current_instance_id();
        if id == -1 {
            guest_warn!(id, "delegate has_secret called outside process()");
            return error_codes::ERR_NOT_IN_PROCESS;
        }
        if key_len < 0 {
            guest_warn!(
                id,
                "delegate has_secret called with negative key_len: {key_len}"
            );
            return error_codes::ERR_INVALID_PARAM;
        }
        let Some(info) = mem_bounds(id) else {
            guest_warn!(id, "instance mem space not recorded for {id}");
            return error_codes::ERR_NOT_IN_PROCESS;
        };
        let Some(env) = DELEGATE_ENV.get(&id) else {
            guest_warn!(id, "delegate call env not set for instance {id}");
            return error_codes::ERR_NOT_IN_PROCESS;
        };

        let Some(key_src) =
            validate_and_compute_ptr(key_ptr, info.start_ptr, key_len as usize, info.mem_size)
        else {
            guest_error!(id, "Memory bounds violation in delegate has_secret");
            return error_codes::ERR_MEMORY_BOUNDS;
        };
        // SAFETY: `key_src` was validated by `validate_and_compute_ptr` to point to
        // `key_len` bytes within the WASM linear memory.
        let key_bytes = unsafe { std::slice::from_raw_parts(key_src, key_len as usize) };
        let secret_id = SecretsId::new(key_bytes.to_vec());

        match env.with_secret(&secret_id, |_| ()) {
            Ok(()) => 1,
            Err(e) => {
                tracing::debug!(
                    delegate = %env.delegate_key,
                    secret_id = %secret_id,
                    error = %e,
                    "has_secret: secret not found or storage error"
                );
                // 0 is "absent". A failed read must not be reported as that
                // (#5857): the negative code is read by every stdlib guest as
                // "no" too, but the poisoned call fails once process() returns.
                match env.classify_secret_read_error(&secret_id, &e) {
                    error_codes::ERR_SECRET_NOT_FOUND => 0,
                    code => code,
                }
            }
        }
    }

    /// Remove a secret by key.
    ///
    /// ## Returns
    /// - `SUCCESS` (0): remove succeeded, or the secret was already absent
    /// - `ERR_NOT_IN_PROCESS`: called outside process()
    /// - `ERR_STORAGE_FAILED`: storage operation failed, or an earlier secret
    ///   read in this call failed (the call is poisoned, #5857)
    /// - `ERR_INVALID_PARAM`: invalid parameter (negative length)
    pub(crate) fn remove_secret(key_ptr: i64, key_len: i32) -> i32 {
        let id = current_instance_id();
        if id == -1 {
            guest_warn!(id, "delegate remove_secret called outside process()");
            return error_codes::ERR_NOT_IN_PROCESS;
        }
        if key_len < 0 {
            guest_warn!(
                id,
                "delegate remove_secret called with negative key_len: {key_len}"
            );
            return error_codes::ERR_INVALID_PARAM;
        }
        let Some(info) = mem_bounds(id) else {
            guest_warn!(id, "instance mem space not recorded for {id}");
            return error_codes::ERR_NOT_IN_PROCESS;
        };
        let Some(env) = DELEGATE_ENV.get(&id) else {
            guest_warn!(id, "delegate call env not set for instance {id}");
            return error_codes::ERR_NOT_IN_PROCESS;
        };

        let Some(key_src) =
            validate_and_compute_ptr(key_ptr, info.start_ptr, key_len as usize, info.mem_size)
        else {
            guest_error!(id, "Memory bounds violation in delegate remove_secret");
            return error_codes::ERR_MEMORY_BOUNDS;
        };
        // SAFETY: `key_src` was validated by `validate_and_compute_ptr` to point to
        // `key_len` bytes within the WASM linear memory.
        let key_bytes = unsafe { std::slice::from_raw_parts(key_src, key_len as usize) };
        let secret_id = SecretsId::new(key_bytes.to_vec());

        if env.secret_reads_poisoned() {
            guest_error!(
                id,
                "delegate remove_secret refused: an earlier secret read failed"
            );
            return error_codes::ERR_STORAGE_FAILED;
        }
        let scope = env.secret_scope();
        // A removal changes what a read returns; drop the memo first.
        env.invalidate_secret_memo();
        match env
            .secret_store_mut()
            .remove_secret(&env.delegate_key, &secret_id, scope)
        {
            Ok(()) => error_codes::SUCCESS,
            // Counted and logged (rate-limited) by the store (#6368).
            Err(SecretStoreError::KekMismatch) => error_codes::ERR_STORAGE_FAILED,
            Err(e) => {
                // `SecretsStore::remove_secret` is Ok for an absent blob, so
                // any error here is a real storage failure, not absence.
                guest_error!(id,
                    delegate = %env.delegate_key,
                    secret_id = %secret_id,
                    error = %e,
                    "delegate remove_secret failed"
                );
                error_codes::ERR_STORAGE_FAILED
            }
        }
    }

    /// Read the `prefix` argument from WASM memory and return the serialized
    /// (length-prefixed) byte form of the matching stored keys for this
    /// delegate+scope. Shared by `list_secrets_len` and `list_secrets` so the
    /// length the guest allocates exactly matches the bytes it later receives.
    ///
    /// Returns `Err(error_code)` on any precondition failure; `Ok(bytes)`
    /// otherwise (an empty `bytes` means "no matching keys").
    fn collect_list_secrets(prefix_ptr: i64, prefix_len: i32) -> Result<Vec<u8>, i32> {
        let id = current_instance_id();
        if id == -1 {
            guest_warn!(id, "delegate list_secrets called outside process()");
            return Err(error_codes::ERR_NOT_IN_PROCESS);
        }
        if prefix_len < 0 {
            guest_warn!(
                id,
                "delegate list_secrets called with negative prefix_len: {prefix_len}"
            );
            return Err(error_codes::ERR_INVALID_PARAM);
        }
        let Some(info) = mem_bounds(id) else {
            guest_warn!(id, "instance mem space not recorded for {id}");
            return Err(error_codes::ERR_NOT_IN_PROCESS);
        };
        let Some(env) = DELEGATE_ENV.get(&id) else {
            guest_warn!(id, "delegate call env not set for instance {id}");
            return Err(error_codes::ERR_NOT_IN_PROCESS);
        };

        // A zero-length prefix is the "list all" case and needs no memory read.
        let prefix: Vec<u8> = if prefix_len == 0 {
            Vec::new()
        } else {
            let Some(prefix_src) = validate_and_compute_ptr(
                prefix_ptr,
                info.start_ptr,
                prefix_len as usize,
                info.mem_size,
            ) else {
                guest_error!(
                    id,
                    "Memory bounds violation in delegate list_secrets (prefix)"
                );
                return Err(error_codes::ERR_MEMORY_BOUNDS);
            };
            // SAFETY: `prefix_src` was validated by `validate_and_compute_ptr`
            // to point to `prefix_len` bytes within the WASM linear memory.
            unsafe { std::slice::from_raw_parts(prefix_src, prefix_len as usize) }.to_vec()
        };

        let keys = match env.secret_store().list_secret_keys(
            &env.delegate_key,
            env.secret_scope(),
            &prefix,
        ) {
            Ok(keys) => keys,
            // An unreadable registry is not "no secrets" (#5857): fail the
            // call like any other failed secret read.
            Err(e) => return Err(env.record_secret_enumeration_failure(&e)),
        };
        Ok(encode_secret_key_list(keys.iter().map(|k| k.as_slice())))
    }

    /// Return the byte length of the serialized key list (see
    /// `collect_list_secrets`) so the delegate can size its output buffer.
    ///
    /// ## Returns
    /// - Non-negative: serialized length in bytes (0 = no matching keys)
    /// - `ERR_NOT_IN_PROCESS`: called outside process()
    /// - `ERR_INVALID_PARAM`: negative prefix length
    pub(crate) fn list_secrets_len(prefix_ptr: i64, prefix_len: i32) -> i32 {
        match collect_list_secrets(prefix_ptr, prefix_len) {
            Ok(bytes) => {
                if bytes.len() > i32::MAX as usize {
                    i32::MAX
                } else {
                    bytes.len() as i32
                }
            }
            Err(code) => code,
        }
    }

    /// Write the serialized key list to WASM memory at `out_ptr` (max
    /// `out_len` bytes).
    ///
    /// ## Returns
    /// - Non-negative: number of bytes written
    /// - `ERR_NOT_IN_PROCESS`: called outside process()
    /// - `ERR_INVALID_PARAM`: negative length
    /// - `ERR_BUFFER_TOO_SMALL`: output buffer is too small (use
    ///   `list_secrets_len` first)
    pub(crate) fn list_secrets(
        prefix_ptr: i64,
        prefix_len: i32,
        out_ptr: i64,
        out_len: i32,
    ) -> i32 {
        if out_len < 0 {
            guest_warn!(
                current_instance_id(),
                "delegate list_secrets called with negative out_len: {out_len}"
            );
            return error_codes::ERR_INVALID_PARAM;
        }
        let bytes = match collect_list_secrets(prefix_ptr, prefix_len) {
            Ok(b) => b,
            Err(code) => return code,
        };
        if bytes.is_empty() {
            return 0;
        }
        if bytes.len() > out_len as usize {
            tracing::debug!(
                "delegate list_secrets buffer too small: need {}, have {}",
                bytes.len(),
                out_len
            );
            return error_codes::ERR_BUFFER_TOO_SMALL;
        }

        let id = current_instance_id();
        let Some(info) = mem_bounds(id) else {
            guest_warn!(id, "instance mem space not recorded for {id}");
            return error_codes::ERR_NOT_IN_PROCESS;
        };
        let Some(dst) =
            validate_and_compute_ptr(out_ptr, info.start_ptr, bytes.len(), info.mem_size)
        else {
            guest_error!(
                id,
                "Memory bounds violation in delegate list_secrets (output)"
            );
            return error_codes::ERR_MEMORY_BOUNDS;
        };
        // SAFETY: `dst` was validated by `validate_and_compute_ptr` to point to
        // `bytes.len()` bytes within WASM linear memory, and `bytes` is a valid
        // slice of that length.
        unsafe {
            std::ptr::copy_nonoverlapping(bytes.as_ptr(), dst, bytes.len());
        }
        bytes.len() as i32
    }
}

/// The `local_contract_state` host functions: a delegate's read-only view of
/// contract state THIS NODE already holds. See
/// [`DelegateCallEnv::local_contract_state`] for what it is not.
///
/// ## Usage Pattern (from WASM)
///
/// 1. Call `__frnt__delegate__get_contract_state_len(id_ptr, 32)` to get the
///    state size
/// 2. Allocate a buffer of that size
/// 3. Call `__frnt__delegate__get_contract_state(id_ptr, 32, out_ptr, out_len)`
///    to read the state
///
/// ## Error Codes
/// - Non-negative values on success (byte counts)
/// - `ERR_NOT_IN_PROCESS` (-1): called outside process()
/// - `ERR_INVALID_PARAM` (-4): invalid parameter
/// - `ERR_BUFFER_TOO_SMALL` (-6): output buffer too small
/// - `ERR_CONTRACT_NOT_FOUND` (-7): this node does not hold the contract
/// - `ERR_STORE_ERROR` (-8): internal storage error
/// - `ERR_MEMORY_BOUNDS` (-9): a pointer outside the guest's linear memory
pub(super) mod delegate_contracts {
    use super::*;
    use crate::wasm_runtime::delegate_api::contract_error_codes;

    /// Implementation of `__frnt__delegate__get_contract_state_len`.
    pub(crate) fn local_contract_state_len_impl(id_ptr: i64, id_len: i32) -> i64 {
        let id = current_instance_id();
        if id == -1 {
            guest_warn!(
                id,
                "delegate local_contract_state_len called outside process()"
            );
            return contract_error_codes::ERR_NOT_IN_PROCESS as i64;
        }
        if id_len != 32 {
            guest_warn!(
                id,
                "delegate local_contract_state_len: expected 32-byte instance ID, got {id_len}"
            );
            return contract_error_codes::ERR_INVALID_PARAM as i64;
        }
        let Some(info) = mem_bounds(id) else {
            guest_warn!(id, "instance mem space not recorded for {id}");
            return contract_error_codes::ERR_NOT_IN_PROCESS as i64;
        };
        let Some(env) = DELEGATE_ENV.get(&id) else {
            guest_warn!(id, "delegate call env not set for instance {id}");
            return contract_error_codes::ERR_NOT_IN_PROCESS as i64;
        };

        // Read the contract instance ID from WASM memory
        let Some(id_src) = validate_and_compute_ptr(id_ptr, info.start_ptr, 32, info.mem_size)
        else {
            guest_error!(
                id,
                "Memory bounds violation in delegate local_contract_state_len"
            );
            return contract_error_codes::ERR_MEMORY_BOUNDS as i64;
        };
        // SAFETY: `id_src` was validated by `validate_and_compute_ptr` to point to
        // 32 bytes within the WASM linear memory.
        let id_bytes: [u8; 32] = unsafe { std::slice::from_raw_parts(id_src, 32) }
            .try_into()
            .unwrap();
        let contract_id = ContractInstanceId::new(id_bytes);

        match env.local_contract_state(&contract_id) {
            Ok(Some(state_bytes)) => {
                tracing::debug!(
                    contract = %contract_id,
                    size = state_bytes.len(),
                    "delegate local_contract_state_len succeeded"
                );
                state_bytes.len() as i64
            }
            Ok(None) => {
                tracing::debug!(
                    contract = %contract_id,
                    "delegate local_contract_state: this node does not hold the contract"
                );
                contract_error_codes::ERR_CONTRACT_NOT_FOUND as i64
            }
            Err(e) => {
                guest_error!(id,
                    contract = %contract_id,
                    error = ?e,
                    "delegate local_contract_state: state store error"
                );
                delegate_env_error_to_code(&e)
            }
        }
    }

    /// Map a `DelegateEnvError` to the appropriate contract error code.
    pub(crate) fn delegate_env_error_to_code(err: &DelegateEnvError) -> i64 {
        match err {
            DelegateEnvError::StoreNotConfigured => contract_error_codes::ERR_STORE_ERROR as i64,
            DelegateEnvError::StorageError(_) => contract_error_codes::ERR_STORE_ERROR as i64,
        }
    }

    /// Implementation of `__frnt__delegate__get_contract_state`.
    pub(crate) fn local_contract_state_impl(
        id_ptr: i64,
        id_len: i32,
        out_ptr: i64,
        out_len: i64,
    ) -> i64 {
        let id = current_instance_id();
        if id == -1 {
            guest_warn!(id, "delegate local_contract_state called outside process()");
            return contract_error_codes::ERR_NOT_IN_PROCESS as i64;
        }
        if id_len != 32 {
            guest_warn!(
                id,
                "delegate local_contract_state: expected 32-byte instance ID, got {id_len}"
            );
            return contract_error_codes::ERR_INVALID_PARAM as i64;
        }
        if out_len < 0 {
            guest_warn!(
                id,
                "delegate local_contract_state: negative out_len={out_len}"
            );
            return contract_error_codes::ERR_INVALID_PARAM as i64;
        }
        let Some(info) = mem_bounds(id) else {
            guest_warn!(id, "instance mem space not recorded for {id}");
            return contract_error_codes::ERR_NOT_IN_PROCESS as i64;
        };
        let Some(env) = DELEGATE_ENV.get(&id) else {
            guest_warn!(id, "delegate call env not set for instance {id}");
            return contract_error_codes::ERR_NOT_IN_PROCESS as i64;
        };

        // Read the contract instance ID from WASM memory
        let Some(id_src) = validate_and_compute_ptr(id_ptr, info.start_ptr, 32, info.mem_size)
        else {
            guest_error!(
                id,
                "Memory bounds violation in delegate local_contract_state (id)"
            );
            return contract_error_codes::ERR_MEMORY_BOUNDS as i64;
        };
        // SAFETY: `id_src` was validated by `validate_and_compute_ptr` to point to
        // 32 bytes within the WASM linear memory.
        let id_bytes: [u8; 32] = unsafe { std::slice::from_raw_parts(id_src, 32) }
            .try_into()
            .unwrap();
        let contract_id = ContractInstanceId::new(id_bytes);

        match env.local_contract_state(&contract_id) {
            Ok(Some(state_bytes)) => {
                let state_len = state_bytes.len();
                let out_len_usize = out_len as usize;

                if state_len > out_len_usize {
                    tracing::debug!(
                        "delegate local_contract_state buffer too small: need {state_len}, have {out_len_usize}"
                    );
                    return contract_error_codes::ERR_BUFFER_TOO_SMALL as i64;
                }

                if state_len == 0 {
                    return 0;
                }

                let Some(dst) =
                    validate_and_compute_ptr(out_ptr, info.start_ptr, state_len, info.mem_size)
                else {
                    guest_error!(
                        id,
                        "Memory bounds violation in delegate local_contract_state (output)"
                    );
                    return contract_error_codes::ERR_MEMORY_BOUNDS as i64;
                };
                // SAFETY: `dst` was validated by `validate_and_compute_ptr` to point to
                // `state_len` bytes within WASM linear memory, and `state_bytes` is a
                // valid `Vec<u8>` of that length.
                unsafe {
                    std::ptr::copy_nonoverlapping(state_bytes.as_ptr(), dst, state_len);
                }

                tracing::debug!(
                    contract = %contract_id,
                    bytes_written = state_len,
                    "delegate local_contract_state succeeded"
                );
                state_len as i64
            }
            Ok(None) => {
                tracing::debug!(
                    contract = %contract_id,
                    "delegate local_contract_state: this node does not hold the contract"
                );
                contract_error_codes::ERR_CONTRACT_NOT_FOUND as i64
            }
            Err(e) => {
                guest_error!(id,
                    contract = %contract_id,
                    error = ?e,
                    "delegate local_contract_state: state store error"
                );
                delegate_env_error_to_code(&e)
            }
        }
    }
}

/// Host functions for delegate management (creating child delegates).
///
/// Provides the `create_delegate` host function that allows delegates to
/// spawn new delegates inline during `process()` execution.
pub(super) mod delegate_management {
    use super::*;
    use crate::wasm_runtime::delegate_api::delegate_mgmt_error_codes;

    /// Implementation of create_delegate host function.
    ///
    /// Reads WASM bytes, params, cipher, and nonce from WASM memory,
    /// calls `env.create_delegate_sync()`, and writes the resulting
    /// DelegateKey back to WASM memory.
    ///
    /// # Parameters (from WASM)
    /// * `wasm_ptr`, `wasm_len` - Pointer and length of WASM code bytes
    /// * `params_ptr`, `params_len` - Pointer and length of parameter bytes
    /// * `cipher_ptr` - Pointer to 32-byte cipher key
    /// * `nonce_ptr` - Pointer to 24-byte nonce
    /// * `out_key_ptr` - Pointer to 32-byte output buffer for delegate key hash
    /// * `out_hash_ptr` - Pointer to 32-byte output buffer for code hash
    ///
    /// # Returns
    /// 0 on success, negative error code on failure.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn create_delegate_impl(
        wasm_ptr: i64,
        wasm_len: i64,
        params_ptr: i64,
        params_len: i64,
        cipher_ptr: i64,
        nonce_ptr: i64,
        out_key_ptr: i64,
        out_hash_ptr: i64,
    ) -> i32 {
        let id = current_instance_id();
        if id == -1 {
            guest_warn!(id, "delegate create_delegate called outside process()");
            return delegate_mgmt_error_codes::ERR_NOT_IN_PROCESS;
        }

        // Validate lengths
        if wasm_len < 0 || params_len < 0 {
            guest_warn!(id, "delegate create_delegate: negative length");
            return delegate_mgmt_error_codes::ERR_INVALID_PARAM;
        }
        let wasm_len_usize = wasm_len as usize;
        let params_len_usize = params_len as usize;

        let Some(MemBounds {
            start_ptr,
            mem_size,
        }) = mem_bounds(id)
        else {
            guest_warn!(id, "instance mem space not recorded for {id}");
            return delegate_mgmt_error_codes::ERR_NOT_IN_PROCESS;
        };

        // Read WASM bytes from WASM memory
        let Some(wasm_src) =
            validate_and_compute_ptr(wasm_ptr, start_ptr, wasm_len_usize, mem_size)
        else {
            guest_error!(
                id,
                "Memory bounds violation reading WASM bytes in create_delegate"
            );
            return delegate_mgmt_error_codes::ERR_MEMORY_BOUNDS;
        };
        // SAFETY: validated by validate_and_compute_ptr
        let wasm_bytes = unsafe { std::slice::from_raw_parts(wasm_src, wasm_len_usize) };

        // Read params from WASM memory
        let params_bytes = if params_len_usize > 0 {
            let Some(params_src) =
                validate_and_compute_ptr(params_ptr, start_ptr, params_len_usize, mem_size)
            else {
                guest_error!(
                    id,
                    "Memory bounds violation reading params in create_delegate"
                );
                return delegate_mgmt_error_codes::ERR_MEMORY_BOUNDS;
            };
            // SAFETY: validated by validate_and_compute_ptr
            unsafe { std::slice::from_raw_parts(params_src, params_len_usize) }
        } else {
            &[]
        };

        // Read 32-byte cipher key
        let Some(cipher_src) = validate_and_compute_ptr(cipher_ptr, start_ptr, 32, mem_size) else {
            guest_error!(
                id,
                "Memory bounds violation reading cipher in create_delegate"
            );
            return delegate_mgmt_error_codes::ERR_MEMORY_BOUNDS;
        };
        let mut cipher_bytes = [0u8; 32];
        // SAFETY: cipher_src points to 32 validated bytes (validate_and_compute_ptr above),
        // cipher_bytes is a stack-local [u8; 32], and they do not overlap.
        unsafe { std::ptr::copy_nonoverlapping(cipher_src, cipher_bytes.as_mut_ptr(), 32) };

        // Read 24-byte nonce
        let Some(nonce_src) = validate_and_compute_ptr(nonce_ptr, start_ptr, 24, mem_size) else {
            guest_error!(
                id,
                "Memory bounds violation reading nonce in create_delegate"
            );
            return delegate_mgmt_error_codes::ERR_MEMORY_BOUNDS;
        };
        let mut nonce_bytes = [0u8; 24];
        // SAFETY: nonce_src points to 24 validated bytes (validate_and_compute_ptr above),
        // nonce_bytes is a stack-local [u8; 24], and they do not overlap.
        unsafe { std::ptr::copy_nonoverlapping(nonce_src, nonce_bytes.as_mut_ptr(), 24) };

        // Validate output buffers
        let Some(out_key_dst) = validate_and_compute_ptr(out_key_ptr, start_ptr, 32, mem_size)
        else {
            guest_error!(
                id,
                "Memory bounds violation for out_key_ptr in create_delegate"
            );
            return delegate_mgmt_error_codes::ERR_MEMORY_BOUNDS;
        };
        let Some(out_hash_dst) = validate_and_compute_ptr(out_hash_ptr, start_ptr, 32, mem_size)
        else {
            guest_error!(
                id,
                "Memory bounds violation for out_hash_ptr in create_delegate"
            );
            return delegate_mgmt_error_codes::ERR_MEMORY_BOUNDS;
        };

        // Get the delegate env and perform creation
        let Some(env) = DELEGATE_ENV.get(&id) else {
            guest_warn!(id, "delegate call env not set for instance {id}");
            return delegate_mgmt_error_codes::ERR_NOT_IN_PROCESS;
        };

        match env.create_delegate_sync(wasm_bytes, params_bytes, cipher_bytes, nonce_bytes) {
            Ok(child_key) => {
                // Write the 32-byte key hash to out_key_ptr
                let key_bytes = child_key.bytes();
                // SAFETY: out_key_dst validated above
                unsafe {
                    std::ptr::copy_nonoverlapping(key_bytes.as_ptr(), out_key_dst, 32);
                }
                // Write the 32-byte code hash to out_hash_ptr
                let code_hash_bytes = child_key.code_hash().as_ref();
                // SAFETY: out_hash_dst validated above
                unsafe {
                    std::ptr::copy_nonoverlapping(code_hash_bytes.as_ptr(), out_hash_dst, 32);
                }
                delegate_mgmt_error_codes::SUCCESS
            }
            Err(DelegateCreateError::DepthExceeded) => {
                guest_warn!(id, "delegate create_delegate: depth limit exceeded");
                delegate_mgmt_error_codes::ERR_DEPTH_EXCEEDED
            }
            Err(DelegateCreateError::CreationsExceeded) => {
                guest_warn!(
                    id,
                    "delegate create_delegate: per-call creation limit exceeded"
                );
                delegate_mgmt_error_codes::ERR_CREATIONS_EXCEEDED
            }
            Err(DelegateCreateError::NodeLimitExceeded) => {
                guest_warn!(
                    id,
                    "delegate create_delegate: per-node creation limit exceeded"
                );
                delegate_mgmt_error_codes::ERR_NODE_LIMIT_EXCEEDED
            }
            Err(DelegateCreateError::InvalidWasm(msg)) => {
                guest_error!(id, "delegate create_delegate: invalid WASM: {msg}");
                delegate_mgmt_error_codes::ERR_INVALID_WASM
            }
            Err(DelegateCreateError::InvalidParams(msg)) => {
                static REFUSED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
                if count_for_rate_limited_warn(&REFUSED).is_some() {
                    guest_warn!(id, "delegate create_delegate: invalid parameters: {msg}");
                }
                delegate_mgmt_error_codes::ERR_INVALID_PARAM
            }
            Err(DelegateCreateError::StoreFailed(msg)) => {
                guest_error!(id, "delegate create_delegate: store failed: {msg}");
                delegate_mgmt_error_codes::ERR_STORE_FAILED
            }
        }
    }
}

#[cfg(test)]
mod delegate_context_store_tests {
    use super::*;
    use crate::util::byte_bounded_lru::CACHE_ENTRY_OVERHEAD_BYTES;
    use freenet_stdlib::prelude::CodeHash;

    fn delegate(n: u8) -> DelegateKey {
        DelegateKey::new([n; 32], CodeHash::new([n; 32]))
    }

    /// Entries are kept per (delegate, user), and unregistering a delegate
    /// drops every user's entry for it and nobody else's.
    ///
    /// FALSIFY by making `remove_delegate` remove only the `None` user's
    /// entry: user A's entry survives.
    #[test]
    fn remove_delegate_drops_every_users_entry_for_that_delegate() {
        let store = DelegateContextStore::with_budget(MAX_DELEGATE_CONTEXT_BYTES);
        let a = UserId::new([0xA1; 32]);
        store.store(&delegate(1), None, vec![1]);
        store.store(&delegate(1), Some(&a), vec![2]);
        store.store(&delegate(2), Some(&a), vec![3]);

        assert_eq!(store.get(&delegate(1), None), Some(vec![1]));
        assert_eq!(store.get(&delegate(1), Some(&a)), Some(vec![2]));

        store.remove_delegate(&delegate(1));
        assert!(!store.contains_delegate(&delegate(1)));
        assert_eq!(store.get(&delegate(2), Some(&a)), Some(vec![3]));
        assert_eq!(store.len(), 1);
        assert_eq!(store.total_bytes(), 1 + CACHE_ENTRY_OVERHEAD_BYTES);
    }

    /// Every entry is charged its bytes plus the per-entry overhead, so even
    /// one-byte entries count: the entry count is bounded by the budget.
    ///
    /// FALSIFY by charging `bytes.len()` alone: every entry fits and the count
    /// assertion fails.
    #[test]
    fn tiny_entries_are_charged_their_overhead() {
        let budget = 10 * CACHE_ENTRY_OVERHEAD_BYTES;
        let store = DelegateContextStore::with_budget(budget);
        for n in 0..100u8 {
            store.store(&delegate(n), None, vec![n]);
        }
        assert!(
            store.total_bytes() <= budget,
            "total {}",
            store.total_bytes()
        );
        assert!(
            store.len() <= 10,
            "{} entries in a 10-entry budget",
            store.len()
        );
        assert_eq!(store.evictions(), 100 - store.len() as u64);
    }

    /// Over budget the store drops the oldest entries first, down to the
    /// low-water mark, and counts what it dropped.
    ///
    /// FALSIFY by removing the `enforce_budget` call from `store`: the total
    /// exceeds the budget.
    #[test]
    fn over_budget_the_oldest_entries_go_first() {
        let entry = 1000;
        let charge = entry + CACHE_ENTRY_OVERHEAD_BYTES;
        let store = DelegateContextStore::with_budget(4 * charge);
        for n in 0..5u8 {
            store.store(&delegate(n), None, vec![n; entry]);
        }
        assert_eq!(
            store.total_bytes(),
            3 * charge,
            "dropped to the low-water mark"
        );
        assert!(store.contains(&delegate(4), None), "the newest stays");
        assert!(!store.contains(&delegate(0), None), "the oldest goes");
        assert!(
            !store.contains(&delegate(1), None),
            "dropped down to low water"
        );
        assert_eq!(store.evictions(), 2);
    }

    /// A context taken out for a park is out of the cache's reach: writes past
    /// the budget by other delegates cannot drop it, and putting it back gives
    /// the run its bytes. Taking it also releases its charge.
    ///
    /// FALSIFY by leaving the entry in place in `take` (return a clone): the
    /// writes below evict it and the restored entry is missing, or the charge
    /// assertion fails.
    #[test]
    fn a_taken_context_survives_writes_past_the_budget_and_is_put_back() {
        let entry = 1000;
        let charge = entry + CACHE_ENTRY_OVERHEAD_BYTES;
        let store = DelegateContextStore::with_budget(4 * charge);
        let user = UserId::new([0xB7; 32]);
        store.store(&delegate(0), Some(&user), vec![0xAA; entry]);
        let held = store
            .take(&delegate(0), Some(&user))
            .expect("the entry is present");
        assert_eq!(
            store.total_bytes(),
            0,
            "taking an entry releases its charge"
        );
        assert!(store.take(&delegate(0), Some(&user)).is_none());

        for n in 1..=12u8 {
            store.store(&delegate(n), None, vec![n; entry]);
        }
        assert!(
            store.evictions() > 0,
            "the other writes went past the budget"
        );

        store.store(&delegate(0), Some(&user), held);
        assert_eq!(
            store.get(&delegate(0), Some(&user)),
            Some(vec![0xAA; entry]),
            "the run gets back the context it left"
        );
    }

    /// Restoring over an entry that is already present replaces it, so the
    /// resumed run reads the context it left, and reports that it replaced
    /// one. Restoring into an empty slot reports nothing.
    ///
    /// FALSIFY by making `restore` return `false` unconditionally: the first
    /// assertion fails. By dropping its `store` call: the context assertion
    /// fails.
    #[test]
    fn a_restore_over_a_present_entry_replaces_it_and_reports_it() {
        let store = DelegateContextStore::with_budget(MAX_DELEGATE_CONTEXT_BYTES);
        let user = UserId::new([0xB8; 32]);
        assert!(
            !store.restore(&delegate(1), Some(&user), b"left-at-park".to_vec()),
            "an empty slot is not a replacement"
        );
        store.store(&delegate(1), Some(&user), b"written-during-park".to_vec());
        assert!(
            store.restore(&delegate(1), Some(&user), b"left-at-park".to_vec()),
            "a present entry must be reported"
        );
        assert_eq!(
            store.get(&delegate(1), Some(&user)),
            Some(b"left-at-park".to_vec()),
            "the parked run's context replaces the entry"
        );
    }

    /// Replacing an entry makes it the newest, so a delegate that rewrites its
    /// context on every run is not dropped as the oldest by its own store.
    ///
    /// FALSIFY by keeping the replaced entry's sequence number in `store`: the
    /// replaced entry is dropped first and the survivor assertion fails.
    #[test]
    fn a_replaced_entry_becomes_the_newest() {
        let entry = 1000;
        let charge = entry + CACHE_ENTRY_OVERHEAD_BYTES;
        let store = DelegateContextStore::with_budget(3 * charge);
        for n in 0..3u8 {
            store.store(&delegate(n), None, vec![n; entry]);
        }
        store.store(&delegate(0), None, vec![0; entry]);
        store.store(&delegate(3), None, vec![3; entry]);
        assert!(
            store.contains(&delegate(0), None),
            "the replaced entry stays"
        );
        assert!(
            !store.contains(&delegate(1), None),
            "the oldest unreplaced entry goes"
        );
    }

    /// Replacing an entry, and removing one, keep the byte total exact.
    ///
    /// FALSIFY by not subtracting the replaced entry's charge in `insert_slot`:
    /// the total counts both.
    #[test]
    fn replacing_and_removing_keep_the_total_exact() {
        let store = DelegateContextStore::with_budget(MAX_DELEGATE_CONTEXT_BYTES);
        let a = UserId::new([0xD4; 32]);
        store.store(&delegate(1), Some(&a), vec![1; 100]);
        store.store(&delegate(1), Some(&a), vec![1; 40]);
        assert_eq!(store.total_bytes(), 40 + CACHE_ENTRY_OVERHEAD_BYTES);
        store.store(&delegate(2), None, vec![2; 10]);
        store.remove(&delegate(1), Some(&a));
        assert_eq!(store.total_bytes(), 10 + CACHE_ENTRY_OVERHEAD_BYTES);
        store.remove(&delegate(1), Some(&a));
        assert_eq!(store.total_bytes(), 10 + CACHE_ENTRY_OVERHEAD_BYTES);
    }

    /// Expiry drops entries older than the TTL and keeps the byte total exact.
    #[tokio::test(start_paused = true)]
    async fn expiry_drops_old_entries_and_their_charge() {
        let store = DelegateContextStore::with_budget(MAX_DELEGATE_CONTEXT_BYTES);
        let a = UserId::new([0xC3; 32]);
        store.store(&delegate(1), Some(&a), vec![1; 10]);
        tokio::time::advance(DELEGATE_CONTEXT_TTL).await;
        store.store(&delegate(2), Some(&a), vec![2; 10]);
        store.prune_expired();
        assert!(!store.contains(&delegate(1), Some(&a)));
        assert!(store.contains(&delegate(2), Some(&a)));
        assert_eq!(store.total_bytes(), 10 + CACHE_ENTRY_OVERHEAD_BYTES);
    }

    /// The budget scales with host RAM between its floor and ceiling. (That
    /// the floor holds three maximum-size contexts is a compile-time check
    /// next to the constant.)
    #[test]
    fn the_budget_is_ram_derived_and_clamped() {
        assert_eq!(delegate_context_budget_for(0), MIN_DELEGATE_CONTEXT_BYTES);
        assert_eq!(
            delegate_context_budget_for(usize::MAX),
            MAX_DELEGATE_CONTEXT_BYTES
        );
        let four_gib = 4 * 1024 * 1024 * 1024;
        assert_eq!(
            delegate_context_budget_for(four_gib),
            four_gib / DELEGATE_CONTEXT_RAM_DIVISOR
        );
    }
}

#[cfg(test)]
mod list_secrets_abi_tests {
    //! Host-side ABI validation tests for the `list_secrets` hostcall path
    //! (#4355 / #4523). These exercise ONLY the parameter-validation branches
    //! that short-circuit before any WASM linear-memory access or
    //! `DelegateCallEnv` lookup, so no real delegate WASM module is needed.
    //!
    //! The success / prefix-filter / buffer-too-small / len-vs-fill-agreement
    //! arms genuinely require a registered `MEM_ADDR` + `DELEGATE_ENV` (i.e. a
    //! live delegate instance), so they are covered at the store layer by
    //! `secrets_store::list_secret_keys_*` and left to end-to-end-through-WASM
    //! coverage (legitimately deferred: the test-delegate fixture pins the
    //! published stdlib and cannot drive the new ABI yet).

    use super::CURRENT_DELEGATE_INSTANCE;
    use super::delegate_secrets::{list_secrets, list_secrets_len};
    use super::error_codes;

    /// Set the thread-local instance id for the body of `f`, restoring -1
    /// (the "not in process" sentinel) afterwards so tests don't leak state.
    fn with_instance_id<R>(id: i64, f: impl FnOnce() -> R) -> R {
        CURRENT_DELEGATE_INSTANCE.with(|c| c.set(id));
        let r = f();
        CURRENT_DELEGATE_INSTANCE.with(|c| c.set(-1));
        r
    }

    #[test]
    fn list_secrets_negative_out_len_is_invalid_param() {
        // `out_len < 0` is rejected by `list_secrets` itself, before any
        // instance-id / memory lookup, so this holds regardless of context.
        assert_eq!(
            list_secrets(0, 0, 0, -1),
            error_codes::ERR_INVALID_PARAM,
            "negative out_len must be rejected as ERR_INVALID_PARAM"
        );
    }

    #[test]
    fn list_secrets_outside_process_is_not_in_process() {
        // Default thread-local id is -1 ("not in process"). A non-negative
        // out_len passes the first guard, then `collect_list_secrets` rejects
        // on the id == -1 check.
        with_instance_id(-1, || {
            assert_eq!(
                list_secrets(0, 0, 0, 64),
                error_codes::ERR_NOT_IN_PROCESS,
                "calling list_secrets outside process() must be ERR_NOT_IN_PROCESS"
            );
        });
    }

    #[test]
    fn list_secrets_len_outside_process_is_not_in_process() {
        with_instance_id(-1, || {
            assert_eq!(
                list_secrets_len(0, 0),
                error_codes::ERR_NOT_IN_PROCESS,
                "list_secrets_len outside process() must be ERR_NOT_IN_PROCESS"
            );
        });
    }

    #[test]
    fn list_secrets_len_negative_prefix_is_invalid_param() {
        // With a non-sentinel instance id the id==-1 guard passes, and the
        // negative prefix_len is rejected BEFORE the MEM_ADDR lookup, so no
        // registered instance memory is required to reach ERR_INVALID_PARAM.
        with_instance_id(0xABCD, || {
            assert_eq!(
                list_secrets_len(0, -1),
                error_codes::ERR_INVALID_PARAM,
                "negative prefix_len must be rejected as ERR_INVALID_PARAM"
            );
        });
    }

    #[test]
    fn list_secrets_negative_prefix_is_invalid_param() {
        // Same negative-prefix guard reached via `list_secrets` (out_len valid,
        // id non-sentinel) — `collect_list_secrets` rejects prefix_len < 0.
        with_instance_id(0xABCD, || {
            assert_eq!(
                list_secrets(0, -1, 0, 64),
                error_codes::ERR_INVALID_PARAM,
                "negative prefix_len via list_secrets must be ERR_INVALID_PARAM"
            );
        });
    }
}

#[cfg(test)]
mod secret_read_memo_tests {
    //! `DelegateContext::get_secret` in freenet-stdlib is a TWO-call protocol —
    //! `get_secret_len` to size the guest buffer, then `get_secret` to fill it.
    //! Each of those host calls used to re-read the file and re-run the whole
    //! XChaCha20-Poly1305 decrypt, so one logical read of an N-byte secret cost
    //! two file reads and 2N bytes of AEAD. `DelegateCallEnv::secret_read_memo`
    //! removes the second pass; these tests pin that it works, and — the part
    //! that can actually go wrong — that it is invalidated.

    use super::*;
    use crate::contract::storages::Storage;
    use crate::util::tests::get_temp_dir;
    use freenet_stdlib::prelude::{CodeHash, Delegate, DelegateCode, Parameters};
    use zeroize::Zeroizing;

    /// Real stores on a temp dir, mirroring `delegate_api::tests::TestEnv`.
    struct Fixture {
        _temp: tempfile::TempDir,
        contract_store: ContractStore,
        delegate_store: DelegateStore,
        secret_store: SecretsStore,
    }

    async fn fixture() -> Fixture {
        let temp = get_temp_dir();
        let db = Storage::new(temp.path()).await.unwrap();
        let contract_store =
            ContractStore::new(temp.path().join("contracts"), 10_000_000, db.clone()).unwrap();
        let delegate_store =
            DelegateStore::new(temp.path().join("delegates"), 10_000, db.clone()).unwrap();
        let secret_store =
            SecretsStore::new(temp.path().join("secrets"), Default::default(), db).unwrap();
        Fixture {
            _temp: temp,
            contract_store,
            delegate_store,
            secret_store,
        }
    }

    fn delegate_key() -> DelegateKey {
        DelegateKey::new([0u8; 32], CodeHash::new([0u8; 32]))
    }

    /// # Safety
    /// The returned env points at `f` through raw pointers, so it must be
    /// dropped before `f` is.
    unsafe fn env_of(f: &mut Fixture) -> DelegateCallEnv {
        // SAFETY: forwarded to the caller's obligation above.
        unsafe {
            DelegateCallEnv::new(
                vec![],
                &mut f.secret_store,
                &f.contract_store,
                None,
                delegate_key(),
                &mut f.delegate_store,
                0,
                vec![],
                None,
                new_delegate_counter(),
                new_inherited_origins(),
            )
        }
    }

    fn read(env: &DelegateCallEnv, id: &SecretsId) -> Vec<u8> {
        env.with_secret(id, |plaintext| plaintext.to_vec())
            .expect("secret must be readable")
    }

    /// Both halves of the memo: a repeat read is served from it, and
    /// invalidation drops it. The middle assertion is the load-bearing one — it
    /// is what makes the `invalidate_secret_memo()` calls in `set_secret` /
    /// `remove_secret` necessary rather than decorative.
    #[tokio::test]
    async fn memo_serves_a_repeat_read_and_invalidation_drops_it() {
        let mut f = fixture().await;
        let id = SecretsId::new(b"memo-key".to_vec());
        // SAFETY: `env` is dropped at the end of this test, before `f`.
        let env = unsafe { env_of(&mut f) };

        env.secret_store_mut()
            .store_secret(
                &delegate_key(),
                &id,
                SecretScope::Local,
                Zeroizing::new(b"v1".to_vec()),
            )
            .unwrap();
        assert_eq!(read(&env, &id), b"v1".to_vec());

        // Change the value underneath the memo, bypassing invalidation.
        env.secret_store_mut()
            .store_secret(
                &delegate_key(),
                &id,
                SecretScope::Local,
                Zeroizing::new(b"v2".to_vec()),
            )
            .unwrap();
        assert_eq!(
            read(&env, &id),
            b"v1".to_vec(),
            "the memo must actually serve the repeat read — if this already \
             reads v2 the memo is doing nothing and the whole change is a no-op"
        );

        env.invalidate_secret_memo();
        assert_eq!(
            read(&env, &id),
            b"v2".to_vec(),
            "invalidation must drop the memo, or a write followed by a read \
             inside one process() call would serve the pre-write plaintext"
        );
    }

    /// #5857: a failed enumeration poisons the call like a failed read, and a
    /// poisoned call cannot create a delegate (a created delegate is durable
    /// while the call is about to fail and be retried). Fails if the
    /// `create_delegate_sync` gate or the enumeration poisoning is deleted.
    #[tokio::test]
    async fn failed_enumeration_poisons_the_call_and_blocks_create_delegate() {
        let mut f = fixture().await;
        // SAFETY: `env` is dropped at the end of this test, before `f`.
        let env = unsafe { env_of(&mut f) };
        assert!(env.secret_read_failure().is_none());

        let io = std::io::Error::from_raw_os_error(5);
        assert_eq!(
            env.record_secret_enumeration_failure(&io),
            error_codes::ERR_STORAGE_FAILED
        );
        assert!(
            env.secret_read_failure()
                .is_some_and(|m| m.contains("key registry read failed")),
            "an enumeration I/O failure must poison the call"
        );

        let res = env.create_delegate_sync(&[0u8; 8], &[], [0u8; 32], [0u8; 24]);
        assert!(
            matches!(&res, Err(DelegateCreateError::StoreFailed(m)) if m.contains("earlier secret read failed")),
            "create_delegate must be refused after a failed read, got {res:?}"
        );
    }

    /// #5857, host-function layer: `list_secrets_len` / `list_secrets` over an
    /// UNREADABLE key registry must fail with `ERR_STORAGE_FAILED` and poison
    /// the call, not return 0 ("no keys"). Registers a real instance in the
    /// process-global maps (under a private id) and calls the host functions a
    /// guest would. Fails if `collect_list_secrets` swallows the error.
    #[cfg(unix)]
    #[tokio::test]
    async fn list_secrets_host_fn_fails_the_call_on_an_unreadable_registry() {
        use crate::wasm_runtime::runtime::{InstanceInfo, Key};
        const ID: i64 = 0x5857_0001;

        let mut f = fixture().await;
        let dk = delegate_key();
        f.secret_store
            .store_secret(
                &dk,
                &SecretsId::new(b"room:a".to_vec()),
                SecretScope::Local,
                Zeroizing::new(b"v".to_vec()),
            )
            .unwrap();
        let reg_path = f.secret_store.key_registry_path(&dk, &SecretScope::Local);
        let good = std::fs::read(&reg_path).unwrap();

        // SAFETY: the env is moved into `DELEGATE_ENV` and removed again before
        // `f` is dropped at the end of this test.
        let env = unsafe { env_of(&mut f) };
        MEM_ADDR.insert(ID, InstanceInfo::new(0, 0, Key::Delegate(dk.clone())));
        DELEGATE_ENV.insert(ID, DelegateEnvSlot::new(env));
        CURRENT_DELEGATE_INSTANCE.with(|c| c.set(ID));

        let healthy = delegate_secrets::list_secrets_len(0, 0);

        std::fs::remove_file(&reg_path).unwrap();
        std::fs::create_dir(&reg_path).unwrap();
        let len_res = delegate_secrets::list_secrets_len(0, 0);
        let list_res = delegate_secrets::list_secrets(0, 0, 0, 64);
        let poisoned = DELEGATE_ENV
            .get(&ID)
            .map(|e| e.secret_reads_poisoned())
            .unwrap_or(false);

        CURRENT_DELEGATE_INSTANCE.with(|c| c.set(-1));
        DELEGATE_ENV.remove(&ID);
        MEM_ADDR.remove(&ID);
        std::fs::remove_dir(&reg_path).unwrap();
        std::fs::write(&reg_path, good).unwrap();

        assert!(healthy > 0, "control: a readable registry lists its key");
        assert_eq!(len_res, error_codes::ERR_STORAGE_FAILED);
        assert_eq!(list_res, error_codes::ERR_STORAGE_FAILED);
        assert!(poisoned, "the failed enumeration must poison the call");
    }

    /// A guest looping on host calls after a disk fault produces one error
    /// line (the transition into the poisoned state), not one per call.
    #[cfg(unix)]
    #[tokio::test]
    async fn an_io_fault_is_logged_once_per_call_not_per_host_call() {
        use crate::wasm_runtime::runtime::{InstanceInfo, Key};
        const ID: i64 = 0x5857_0010;

        let mut f = fixture().await;
        let dk = delegate_key();
        f.secret_store
            .store_secret(
                &dk,
                &SecretsId::new(b"room:a".to_vec()),
                SecretScope::Local,
                Zeroizing::new(b"v".to_vec()),
            )
            .unwrap();
        let reg_path = f.secret_store.key_registry_path(&dk, &SecretScope::Local);
        let good = std::fs::read(&reg_path).unwrap();
        std::fs::remove_file(&reg_path).unwrap();
        std::fs::create_dir(&reg_path).unwrap();

        // SAFETY: the env is moved into `DELEGATE_ENV` and removed again before
        // `f` is dropped at the end of this test.
        let env = unsafe { env_of(&mut f) };
        MEM_ADDR.insert(ID, InstanceInfo::new(0, 0, Key::Delegate(dk.clone())));
        DELEGATE_ENV.insert(ID, DelegateEnvSlot::new(env));
        CURRENT_DELEGATE_INSTANCE.with(|c| c.set(ID));

        let (logs, guard) = crate::util::test_log_capture::install();
        for _ in 0..20 {
            delegate_secrets::list_secrets_len(0, 0);
        }
        drop(guard);
        let n = logs
            .lock()
            .unwrap()
            .iter()
            .filter(|l| l.contains("secret enumeration I/O failure"))
            .count();

        CURRENT_DELEGATE_INSTANCE.with(|c| c.set(-1));
        DELEGATE_ENV.remove(&ID);
        MEM_ADDR.remove(&ID);
        std::fs::remove_dir(&reg_path).unwrap();
        std::fs::write(&reg_path, good).unwrap();

        assert_eq!(n, 1);
    }

    /// `remove_secret` host fn: a store failure is `ERR_STORAGE_FAILED`, not
    /// `ERR_SECRET_NOT_FOUND`, and an absent secret is `SUCCESS` (#5857). The
    /// failure is a non-empty directory at the blob path (`remove_file` fails).
    #[cfg(unix)]
    #[tokio::test]
    async fn remove_secret_host_fn_reports_store_failure_as_storage_failed() {
        use crate::wasm_runtime::runtime::{InstanceInfo, Key};
        const ID: i64 = 0x5857_0002;

        let mut f = fixture().await;
        let dk = delegate_key();
        let key_bytes = b"k".to_vec();
        let id = SecretsId::new(key_bytes.clone());
        let blob = f
            .secret_store
            .scope_dir(&dk, &SecretScope::Local)
            .join(id.encode());
        std::fs::create_dir_all(blob.join("child")).unwrap();

        // SAFETY: the env is moved into `DELEGATE_ENV` and removed again before
        // `f` is dropped at the end of this test.
        let env = unsafe { env_of(&mut f) };
        // The guest "memory" is `key_bytes` itself: pointer 0 is its first byte.
        MEM_ADDR.insert(
            ID,
            InstanceInfo::new(
                key_bytes.as_ptr() as i64,
                key_bytes.len(),
                Key::Delegate(dk.clone()),
            ),
        );
        DELEGATE_ENV.insert(ID, DelegateEnvSlot::new(env));
        CURRENT_DELEGATE_INSTANCE.with(|c| c.set(ID));

        let failed = delegate_secrets::remove_secret(0, 1);
        std::fs::remove_dir_all(&blob).unwrap();
        let absent = delegate_secrets::remove_secret(0, 1);

        CURRENT_DELEGATE_INSTANCE.with(|c| c.set(-1));
        DELEGATE_ENV.remove(&ID);
        MEM_ADDR.remove(&ID);

        assert_eq!(failed, error_codes::ERR_STORAGE_FAILED);
        assert_eq!(
            absent,
            error_codes::SUCCESS,
            "an absent secret removes cleanly"
        );
    }

    /// `get_secret_len` host fn over an unreadable blob: `ERR_STORAGE_FAILED`
    /// and a poisoned call, while an absent secret stays `ERR_SECRET_NOT_FOUND`
    /// (#5857).
    #[cfg(unix)]
    #[tokio::test]
    async fn get_secret_len_host_fn_fails_the_call_on_an_unreadable_blob() {
        use crate::wasm_runtime::runtime::{InstanceInfo, Key};
        const ID: i64 = 0x5857_0003;

        let mut f = fixture().await;
        let dk = delegate_key();
        let key_bytes = b"k".to_vec();
        let id = SecretsId::new(key_bytes.clone());
        let blob = f
            .secret_store
            .scope_dir(&dk, &SecretScope::Local)
            .join(id.encode());
        std::fs::create_dir_all(&blob).unwrap();

        // SAFETY: the env is moved into `DELEGATE_ENV` and removed again before
        // `f` is dropped at the end of this test.
        let env = unsafe { env_of(&mut f) };
        MEM_ADDR.insert(
            ID,
            InstanceInfo::new(
                key_bytes.as_ptr() as i64,
                key_bytes.len(),
                Key::Delegate(dk.clone()),
            ),
        );
        DELEGATE_ENV.insert(ID, DelegateEnvSlot::new(env));
        CURRENT_DELEGATE_INSTANCE.with(|c| c.set(ID));

        let failed = delegate_secrets::get_secret_len(0, 1);
        let poisoned = DELEGATE_ENV
            .get(&ID)
            .map(|e| e.secret_reads_poisoned())
            .unwrap_or(false);
        std::fs::remove_dir(&blob).unwrap();
        let absent = delegate_secrets::get_secret_len(0, 1);

        CURRENT_DELEGATE_INSTANCE.with(|c| c.set(-1));
        DELEGATE_ENV.remove(&ID);
        MEM_ADDR.remove(&ID);

        assert_eq!(failed, error_codes::ERR_STORAGE_FAILED);
        assert!(poisoned, "the failed read must poison the call");
        assert_eq!(absent, error_codes::ERR_SECRET_NOT_FOUND);
    }

    /// #6368: the delegate-facing read (`with_secret`, behind `get_secret` and
    /// `has_secret`) counts a present blob that fails to authenticate. Fails if
    /// `with_secret` is changed to the uncounted `get_secret`.
    #[tokio::test]
    async fn with_secret_counts_a_corrupt_blob_as_an_auth_failure() {
        let failures = crate::wasm_runtime::secrets_store::read_failures::install_test_tracker();
        let mut f = fixture().await;
        let id = SecretsId::new(b"corrupt".to_vec());
        let blob = f
            .secret_store
            .scope_dir(&delegate_key(), &SecretScope::Local)
            .join(id.encode());
        // SAFETY: `env` is dropped at the end of this test, before `f`.
        let env = unsafe { env_of(&mut f) };
        env.secret_store_mut()
            .store_secret(
                &delegate_key(),
                &id,
                SecretScope::Local,
                Zeroizing::new(b"v".to_vec()),
            )
            .unwrap();
        // Healthy read: not counted.
        assert_eq!(read(&env, &id), b"v".to_vec());
        assert_eq!(failures.auth_total() + failures.io_total(), 0);
        env.invalidate_secret_memo();

        // Version byte, nonce and tag-sized garbage: present but unauthentic.
        let mut bogus = vec![0x01u8];
        bogus.extend_from_slice(&[0u8; 24 + 32]);
        std::fs::write(&blob, &bogus).unwrap();
        assert!(env.with_secret(&id, |_| ()).is_err());
        assert_eq!((failures.auth_total(), failures.io_total()), (1, 0));
    }

    /// Run `run` as a guest would: with a real instance registered in the
    /// process-global maps under a private id, `mem` as its linear memory
    /// (pointer 0 is its first byte), and `f`'s stores behind the env.
    fn as_guest<R>(f: &mut Fixture, id: i64, mem: &[u8], run: impl FnOnce() -> R) -> R {
        use crate::wasm_runtime::runtime::{InstanceInfo, Key};
        let dk = delegate_key();
        // SAFETY: the env is moved into `DELEGATE_ENV` and removed again below,
        // before `f` can be dropped by the caller.
        let env = unsafe { env_of(f) };
        MEM_ADDR.insert(
            id,
            InstanceInfo::new(mem.as_ptr() as i64, mem.len(), Key::Delegate(dk)),
        );
        DELEGATE_ENV.insert(id, DelegateEnvSlot::new(env));
        CURRENT_DELEGATE_INSTANCE.with(|c| c.set(id));
        let out = run();
        CURRENT_DELEGATE_INSTANCE.with(|c| c.set(-1));
        DELEGATE_ENV.remove(&id);
        MEM_ADDR.remove(&id);
        out
    }

    fn blob_path(f: &Fixture, id: &SecretsId) -> std::path::PathBuf {
        f.secret_store
            .scope_dir(&delegate_key(), &SecretScope::Local)
            .join(id.encode())
    }

    /// Flip the last byte, so the header and length stay valid and only the
    /// AEAD check rejects it. Returns the corrupted bytes.
    fn corrupt(path: &std::path::Path) -> Vec<u8> {
        let mut bytes = std::fs::read(path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        std::fs::write(path, &bytes).unwrap();
        bytes
    }

    fn put(f: &mut Fixture, key: &[u8], value: &[u8]) {
        f.secret_store
            .store_secret(
                &delegate_key(),
                &SecretsId::new(key.to_vec()),
                SecretScope::Local,
                Zeroizing::new(value.to_vec()),
            )
            .unwrap();
    }

    /// Guest memory laid out as `key | value`.
    fn kv_mem(key: &[u8], value: &[u8]) -> Vec<u8> {
        [key, value].concat()
    }

    fn host_set(key: &[u8], value: &[u8]) -> i32 {
        delegate_secrets::set_secret(0, key.len() as i32, key.len() as i64, value.len() as i32)
    }

    /// #6881: a secret host function must not hold its instance's `MEM_ADDR`
    /// shard guard across disk I/O. `MEM_ADDR` is process-global, so a guard
    /// held through a slow read or `fsync` stalls every instance creation and
    /// drop whose id hashes to that shard, node-wide, for as long as the disk
    /// takes (10-13 s was measured on a loaded host). The file the host call
    /// reads is replaced by a FIFO, so the call blocks inside its read until
    /// the prober thread releases it; while it is blocked, a write lock on the
    /// instance's own `MEM_ADDR` entry must be obtainable. Fails if any of
    /// these host functions keeps its `MEM_ADDR` `Ref` across the store call.
    ///
    /// Only READS can be blocked this way: for `set_secret` it is the read of
    /// the existing blob before the write, not the write or its `fsync`; for
    /// `remove_secret` the registry read after the unlink. The redb-backed
    /// `get_contract_state(_len)` is not exercised; it takes its bounds
    /// through the same `mem_bounds`.
    #[cfg(unix)]
    #[tokio::test]
    async fn secret_host_fns_release_mem_addr_during_disk_io() {
        type HostCall = fn(&[u8], &[u8]) -> i32;
        enum Blocked {
            Blob,
            Registry,
        }
        let cases: [(&str, Blocked, HostCall); 6] = [
            ("get_secret_len", Blocked::Blob, |k, _| {
                delegate_secrets::get_secret_len(0, k.len() as i32)
            }),
            ("get_secret", Blocked::Blob, |k, v| {
                delegate_secrets::get_secret(0, k.len() as i32, k.len() as i64, v.len() as i32)
            }),
            ("has_secret", Blocked::Blob, |k, _| {
                delegate_secrets::has_secret(0, k.len() as i32)
            }),
            ("set_secret", Blocked::Blob, host_set),
            ("list_secrets_len", Blocked::Registry, |_, _| {
                delegate_secrets::list_secrets_len(0, 0)
            }),
            // Removing a key deregisters it, which reads the key registry.
            ("remove_secret", Blocked::Registry, |k, _| {
                delegate_secrets::remove_secret(0, k.len() as i32)
            }),
        ];
        // Every case runs before anything is asserted, so a failure names
        // every host function that holds the guard, not just the first.
        let mut failures = Vec::new();
        for (i, (name, blocked, call)) in cases.into_iter().enumerate() {
            let mut f = fixture().await;
            let key = format!("fifo-{name}").into_bytes();
            let value = b"v".to_vec();
            let fifo = match blocked {
                Blocked::Blob => blob_path(&f, &SecretsId::new(key.clone())),
                Blocked::Registry => {
                    // A registry exists only once a secret was stored.
                    put(&mut f, b"other", b"x");
                    let reg = f
                        .secret_store
                        .key_registry_path(&delegate_key(), &SecretScope::Local);
                    std::fs::remove_file(&reg).unwrap();
                    reg
                }
            };
            std::fs::create_dir_all(fifo.parent().unwrap()).unwrap();
            make_fifo(&fifo);
            let id = 0x6881_0000 + i as i64;
            let prober = std::thread::spawn(move || probe_while_blocked(&fifo, id));
            let mem = kv_mem(&key, &value);
            as_guest(&mut f, id, &mem, || call(&key, &value));
            match prober.join().unwrap() {
                Probe::NeverRead => failures.push(format!("{name}: never read the FIFO")),
                Probe::NotRecorded => {
                    failures.push(format!("{name}: no MEM_ADDR entry while it ran"))
                }
                Probe::Locked => failures.push(format!(
                    "{name}: held the MEM_ADDR shard guard across disk I/O; \
                     instance creation on that shard would stall for the whole read"
                )),
                Probe::Free => {}
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[cfg(unix)]
    fn make_fifo(path: &std::path::Path) {
        use std::os::unix::ffi::OsStrExt;
        let c = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
        // SAFETY: `c` is a valid NUL-terminated path for the duration of the call.
        let rc = unsafe { libc::mkfifo(c.as_ptr(), 0o600) };
        assert_eq!(
            rc,
            0,
            "mkfifo {path:?}: {}",
            std::io::Error::last_os_error()
        );
    }

    #[cfg(unix)]
    enum Probe {
        NeverRead,
        NotRecorded,
        Locked,
        Free,
    }

    /// Wait until a reader has `fifo` open, then, while it is blocked reading,
    /// try to write-lock `MEM_ADDR`'s entry for `id`, and finally feed the
    /// reader a few bytes and EOF so it returns.
    #[cfg(unix)]
    fn probe_while_blocked(fifo: &std::path::Path, id: InstanceId) -> Probe {
        use dashmap::try_result::TryResult;
        use std::os::unix::fs::OpenOptionsExt;
        use std::time::{Duration, Instant};

        // A non-blocking write open fails with ENXIO until a reader has the
        // FIFO open, so success means the host call is inside its open or read.
        let deadline = Instant::now() + Duration::from_secs(20);
        let writer = loop {
            match std::fs::OpenOptions::new()
                .write(true)
                .custom_flags(libc::O_NONBLOCK)
                .open(fifo)
            {
                Ok(w) => break w,
                Err(e) if e.raw_os_error() == Some(libc::ENXIO) && Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(1));
                }
                Err(_) => {
                    // Give up, but never leave the host call blocked with no
                    // writer: an O_RDWR open never blocks on Linux and wakes
                    // an open already in flight.
                    let Ok(waker) = std::fs::OpenOptions::new()
                        .read(true)
                        .write(true)
                        .custom_flags(libc::O_NONBLOCK)
                        .open(fifo)
                    else {
                        return Probe::NeverRead;
                    };
                    release(fifo, waker);
                    return Probe::NeverRead;
                }
            }
        };
        // The reader cannot finish until `writer` is closed, so for the whole
        // loop it is parked in its open or read. Another test in this process may hold
        // a guard on the same shard for an instant, so only a lock that stays
        // held for the full second counts.
        let probe_deadline = Instant::now() + Duration::from_secs(1);
        let outcome = loop {
            match MEM_ADDR.try_get_mut(&id) {
                TryResult::Present(_) => break Probe::Free,
                TryResult::Absent => break Probe::NotRecorded,
                TryResult::Locked if Instant::now() >= probe_deadline => break Probe::Locked,
                TryResult::Locked => std::thread::sleep(Duration::from_millis(1)),
            }
        };
        release(fifo, writer);
        outcome
    }

    /// Unblock every reader of `fifo`, present and future, then close
    /// `writer`. The FIFO is first replaced by a regular file, so an open that
    /// arrives later reads a file instead of blocking forever with no writer;
    /// a reader that already holds the FIFO gets a few bytes, then EOF when
    /// `writer` closes. Write errors (a reader that closed early) are ignored.
    #[cfg(unix)]
    fn release(fifo: &std::path::Path, mut writer: std::fs::File) {
        use std::io::Write;
        let plain = fifo.with_extension("plain");
        std::fs::write(&plain, b"not a secret blob").unwrap();
        std::fs::rename(&plain, fifo).unwrap();
        writer.write_all(b"not a secret blob").ok();
    }

    /// #6323 headline, through the host function a delegate calls: a set over
    /// a blob that does not authenticate is refused with the ordinary
    /// storage-failure code even though the key was never read in this call,
    /// the bytes on disk are untouched, a read still reports "absent" without
    /// failing the call, and the refusal is counted. Fails if the guard in
    /// `SecretsStore::store_secret` is removed.
    #[tokio::test]
    async fn set_secret_host_fn_refuses_to_overwrite_an_undecryptable_blob() {
        let mut f = fixture().await;
        put(&mut f, b"vault-index", b"real data");
        let path = blob_path(&f, &SecretsId::new(b"vault-index".to_vec()));
        let corrupted = corrupt(&path);

        let before = crate::wasm_runtime::secrets_store::refused_unauthenticated_overwrites();
        let mem = kv_mem(b"vault-index", b"fresh empty index");
        let (set, len, poisoned) = as_guest(&mut f, 0x6323_0001, &mem, || {
            let set = host_set(b"vault-index", b"fresh empty index");
            let len = delegate_secrets::get_secret_len(0, 11);
            let poisoned = DELEGATE_ENV
                .get(&0x6323_0001)
                .map(|e| e.secret_reads_poisoned())
                .unwrap_or(true);
            (set, len, poisoned)
        });

        assert_eq!(set, error_codes::ERR_STORAGE_FAILED);
        assert_eq!(std::fs::read(&path).unwrap(), corrupted, "bytes untouched");
        assert_eq!(
            len,
            error_codes::ERR_SECRET_NOT_FOUND,
            "reads of an undecryptable blob still report absent"
        );
        assert!(!poisoned, "a corrupt blob must not fail the whole call");
        assert!(
            crate::wasm_runtime::secrets_store::refused_unauthenticated_overwrites() > before,
            "the refusal must be counted"
        );
    }

    /// `set_secret` refuses a key longer than `MAX_SECRET_KEY_BYTES` or a value
    /// longer than `MAX_SECRET_VALUE_BYTES` with `ERR_INVALID_PARAM` and stores
    /// nothing; keys and values at the limits are accepted.
    #[tokio::test]
    async fn set_secret_host_fn_bounds_key_and_value_length() {
        use crate::wasm_runtime::secrets_store::{MAX_SECRET_KEY_BYTES, MAX_SECRET_VALUE_BYTES};
        let mut f = fixture().await;
        let run = |f: &mut Fixture, key: Vec<u8>, value: Vec<u8>| {
            let mem = kv_mem(&key, &value);
            let code = as_guest(f, 0x5ec0_0001, &mem, || host_set(&key, &value));
            let stored = f
                .secret_store
                .get_secret(
                    &delegate_key(),
                    &SecretsId::new(key.clone()),
                    SecretScope::Local,
                )
                .is_ok();
            (code, stored)
        };

        let long_key = vec![b'k'; MAX_SECRET_KEY_BYTES + 1];
        assert_eq!(
            run(&mut f, long_key, b"v".to_vec()),
            (error_codes::ERR_INVALID_PARAM, false)
        );
        let max_key = vec![b'k'; MAX_SECRET_KEY_BYTES];
        assert_eq!(
            run(&mut f, max_key, b"v".to_vec()),
            (error_codes::SUCCESS, true)
        );
        let big_value = vec![0u8; MAX_SECRET_VALUE_BYTES + 1];
        assert_eq!(
            run(&mut f, b"big".to_vec(), big_value),
            (error_codes::ERR_INVALID_PARAM, false)
        );
        let max_value = vec![0u8; MAX_SECRET_VALUE_BYTES];
        assert_eq!(
            run(&mut f, b"max".to_vec(), max_value),
            (error_codes::SUCCESS, true)
        );
    }

    /// A value stored before the value cap existed can still be rewritten
    /// through `set_secret` at its stored size or smaller, but never grown, and
    /// a new key cannot take an over-cap value. Fails if the stored-size
    /// allowance is removed (the rewrites are refused) or made unconditional
    /// (the growth and the new key are accepted).
    #[tokio::test]
    async fn set_secret_host_fn_allows_rewriting_an_oversized_value_without_growth() {
        use crate::wasm_runtime::secrets_store::MAX_SECRET_VALUE_BYTES;
        let mut f = fixture().await;
        let big = MAX_SECRET_VALUE_BYTES + 1000;
        // Written directly: the store has no value cap, which is how a value
        // over the cap got there.
        put(&mut f, b"old", &vec![1u8; big]);

        let run = |f: &mut Fixture, key: &[u8], len: usize| {
            let value = vec![2u8; len];
            let mem = kv_mem(key, &value);
            as_guest(f, 0x5ec0_0002, &mem, || host_set(key, &value))
        };
        assert_eq!(run(&mut f, b"old", big), error_codes::SUCCESS, "same size");
        assert_eq!(
            run(&mut f, b"old", big - 500),
            error_codes::SUCCESS,
            "smaller, still over the cap"
        );
        assert_eq!(
            run(&mut f, b"old", big - 499),
            error_codes::ERR_INVALID_PARAM,
            "larger than what is stored now"
        );
        assert_eq!(
            run(&mut f, b"old", MAX_SECRET_VALUE_BYTES),
            error_codes::SUCCESS,
            "at the cap needs no allowance"
        );
        assert_eq!(
            run(&mut f, b"fresh", MAX_SECRET_VALUE_BYTES + 1),
            error_codes::ERR_INVALID_PARAM,
            "a new key is held to the cap"
        );
    }

    /// The warn rate limit fires on the 1st, 2nd, 4th, 8th, ... refusal only.
    #[test]
    fn rate_limited_warn_fires_on_powers_of_two_only() {
        let c = std::sync::atomic::AtomicU64::new(0);
        let fired: Vec<u64> = (1..=9)
            .filter_map(|_| super::count_for_rate_limited_warn(&c))
            .collect();
        assert_eq!(fired, vec![1, 2, 4, 8]);
    }

    /// A value stored in the pre-header format can be rewritten at its stored
    /// size, and not one byte larger. Fails if the size is read as if the blob
    /// had the current header.
    #[tokio::test]
    async fn set_secret_host_fn_rewrites_an_oversized_legacy_value_at_its_size() {
        use crate::wasm_runtime::secrets_store::MAX_SECRET_VALUE_BYTES;
        let mut f = fixture().await;
        let big = MAX_SECRET_VALUE_BYTES + 1000;
        let run = |f: &mut Fixture, key: &[u8], len: usize| {
            let value = vec![2u8; len];
            let mem = kv_mem(key, &value);
            as_guest(f, 0x5ec0_0003, &mem, || host_set(key, &value))
        };
        // Not starting with the version byte: the stored size is exact.
        f.secret_store.write_legacy_blob_for_test(
            &delegate_key(),
            &SecretsId::new(b"legacy".to_vec()),
            big,
            false,
        );
        assert_eq!(
            run(&mut f, b"legacy", big + 1),
            error_codes::ERR_INVALID_PARAM
        );
        assert_eq!(run(&mut f, b"legacy", big), error_codes::SUCCESS);
        // Starting with the version byte (1 in 256 legacy blobs): read as the
        // current format, 25 bytes small, so even a same-size rewrite is
        // refused. This restrictive reading is deliberate.
        f.secret_store.write_legacy_blob_for_test(
            &delegate_key(),
            &SecretsId::new(b"legacy-v1".to_vec()),
            big,
            true,
        );
        assert_eq!(
            run(&mut f, b"legacy-v1", big),
            error_codes::ERR_INVALID_PARAM
        );
        assert_eq!(run(&mut f, b"legacy-v1", big - 25), error_codes::SUCCESS);
    }

    /// A guest writes a key shaped like a freenet-migrate marker (which the
    /// store accepts) over its quota: it is refused like any other write, so
    /// the marker namespace is not a way around the per-delegate quota. Fails
    /// if the quota is skipped for marker-shaped keys.
    #[tokio::test]
    async fn set_secret_host_fn_refuses_marker_shaped_key_over_quota() {
        let mut f = fixture().await;
        // Room for one small secret and `.keys`, no more.
        f.secret_store.set_local_delegate_quota_for_test(2 * 4096);
        put(&mut f, b"a", b"x");
        let mut key = b"\0freenet-migrate/v1/pred-wip:".to_vec();
        key.extend_from_slice(&[7u8; 32]);
        let value = vec![1u8; 10_000];
        let mem = kv_mem(&key, &value);
        let code = as_guest(&mut f, 0x5ec0_0004, &mem, || host_set(&key, &value));
        assert_eq!(code, error_codes::ERR_STORAGE_FAILED);
        assert!(
            f.secret_store
                .get_secret(&delegate_key(), &SecretsId::new(key), SecretScope::Local)
                .is_err()
        );
    }

    /// #6323: explicit delete stays allowed on an undecryptable blob, and the
    /// fresh write after it goes through. Fails if the guard also blocks
    /// `remove_secret`.
    #[tokio::test]
    async fn remove_secret_host_fn_clears_an_undecryptable_blob_and_set_then_works() {
        let mut f = fixture().await;
        put(&mut f, b"vault-index", b"real data");
        let path = blob_path(&f, &SecretsId::new(b"vault-index".to_vec()));
        corrupt(&path);

        let mem = kv_mem(b"vault-index", b"fresh empty index");
        let (refused, removed, set, len) = as_guest(&mut f, 0x6323_0002, &mem, || {
            let refused = host_set(b"vault-index", b"fresh empty index");
            let removed = delegate_secrets::remove_secret(0, 11);
            let set = host_set(b"vault-index", b"fresh empty index");
            let len = delegate_secrets::get_secret_len(0, 11);
            (refused, removed, set, len)
        });

        assert_eq!(refused, error_codes::ERR_STORAGE_FAILED);
        assert_eq!(removed, error_codes::SUCCESS, "remove is the recovery path");
        assert_eq!(set, error_codes::SUCCESS);
        assert_eq!(len, b"fresh empty index".len() as i32);
    }

    /// #6323: the refusal is per key. Another key of the same delegate stays
    /// writable, whether it exists already or not.
    #[tokio::test]
    async fn set_secret_host_fn_other_keys_stay_writable_beside_a_corrupt_blob() {
        let mut f = fixture().await;
        put(&mut f, b"bad", b"real data");
        put(&mut f, b"good", b"old");
        corrupt(&blob_path(&f, &SecretsId::new(b"bad".to_vec())));

        let mem = kv_mem(b"good", b"new");
        let (existing, len) = as_guest(&mut f, 0x6323_0003, &mem, || {
            let set = host_set(b"good", b"new");
            (set, delegate_secrets::get_secret_len(0, 4))
        });
        assert_eq!(existing, error_codes::SUCCESS);
        assert_eq!(len, 3);

        let mem = kv_mem(b"fresh", b"x");
        let fresh = as_guest(&mut f, 0x6323_0004, &mem, || host_set(b"fresh", b"x"));
        assert_eq!(fresh, error_codes::SUCCESS);
    }

    /// #6323: an undecryptable KEY REGISTRY. Blob file names are hashes and the
    /// raw key names exist only inside the registry, so it cannot be rebuilt.
    /// The secret write itself must still go through, the damaged registry
    /// must be left exactly as found (not replaced by a one-key registry), and
    /// enumeration keeps reporting an empty list. Fails if a registry failure
    /// starts refusing, or clobbering, the value write.
    #[tokio::test]
    async fn set_secret_host_fn_with_undecryptable_registry_writes_the_secret_only() {
        let mut f = fixture().await;
        put(&mut f, b"old-room", b"v");
        let reg = f
            .secret_store
            .key_registry_path(&delegate_key(), &SecretScope::Local);
        let corrupted = corrupt(&reg);

        let mem = kv_mem(b"new-room", b"data");
        let (set, listed, read) = as_guest(&mut f, 0x6323_0005, &mem, || {
            let set = host_set(b"new-room", b"data");
            let listed = delegate_secrets::list_secrets_len(0, 0);
            let read = delegate_secrets::get_secret_len(0, 8);
            (set, listed, read)
        });

        assert_eq!(set, error_codes::SUCCESS, "the secret write goes through");
        assert_eq!(read, 4, "and is readable");
        assert_eq!(
            listed, 0,
            "enumeration still reads the damaged registry as empty"
        );
        assert_eq!(
            std::fs::read(&reg).unwrap(),
            corrupted,
            "the damaged registry is left as found, not rewritten from empty"
        );
    }

    /// #6323: `create_delegate` registers a cipher in memory and stores the
    /// delegate's code; it writes no secret blob and no registry, so it cannot
    /// overwrite an undecryptable one. Pinned so that stays true.
    #[tokio::test]
    async fn create_delegate_leaves_undecryptable_secret_data_alone() {
        let mut f = fixture().await;
        let code = [7u8; 8];
        let child = Delegate::from((
            &DelegateCode::from(code.to_vec()),
            &Parameters::from(vec![]),
        ))
        .key()
        .clone();
        let scope = f.secret_store.scope_dir(&child, &SecretScope::Local);
        std::fs::create_dir_all(&scope).unwrap();
        let blob = scope.join(SecretsId::new(b"k".to_vec()).encode());
        let registry = f
            .secret_store
            .key_registry_path(&child, &SecretScope::Local);
        let bad_blob = b"\x01not an authentic blob at all, long enough".to_vec();
        let bad_registry = b"\x01not an authentic registry either, long enough".to_vec();
        std::fs::write(&blob, &bad_blob).unwrap();
        std::fs::write(&registry, &bad_registry).unwrap();

        // SAFETY: `env` is dropped at the end of this test, before `f`.
        let env = unsafe { env_of(&mut f) };
        let created = env.create_delegate_sync(&code, &[], [0u8; 32], [0u8; 24]);
        assert!(created.is_ok(), "create_delegate: {created:?}");
        assert_eq!(std::fs::read(&blob).unwrap(), bad_blob);
        assert_eq!(std::fs::read(&registry).unwrap(), bad_registry);
    }

    /// The memo is keyed on the secret's hash. Without that check a read of a
    /// different key would be served the previous secret's bytes — a
    /// cross-secret leak inside a single `process()` call.
    #[tokio::test]
    async fn memo_is_keyed_on_the_secret_hash() {
        let mut f = fixture().await;
        let first = SecretsId::new(b"first".to_vec());
        let second = SecretsId::new(b"second".to_vec());
        // SAFETY: `env` is dropped at the end of this test, before `f`.
        let env = unsafe { env_of(&mut f) };

        for (id, body) in [(&first, &b"aaa"[..]), (&second, &b"bbbb"[..])] {
            env.secret_store_mut()
                .store_secret(
                    &delegate_key(),
                    id,
                    SecretScope::Local,
                    Zeroizing::new(body.to_vec()),
                )
                .unwrap();
        }

        assert_eq!(read(&env, &first), b"aaa".to_vec());
        assert_eq!(
            read(&env, &second),
            b"bbbb".to_vec(),
            "a read of a different key must not be served from the previous \
             key's memo entry"
        );
    }

    /// Source pin for the two call sites a behavioural test cannot reach: both
    /// mutating host functions need a live WASM instance plus the `MEM_ADDR` /
    /// `DELEGATE_ENV` globals to drive. Dropping either `invalidate_secret_memo()`
    /// call would leave a `set_secret` followed by a `get_secret` inside ONE
    /// `process()` serving the pre-write plaintext, silently, with every other
    /// test still green.
    /// A read that FAILS must not populate the memo.
    ///
    /// `with_secret` propagates the store error with `?` before the memo
    /// write, so a plaintext that never passed its Poly1305 check is never
    /// cached. Nothing held that: the stdlib short-circuits after
    /// `get_secret_len?`, so no existing test probes a failing key twice, and
    /// the mutation review confirmed that moving the cache above the `?`
    /// survives the whole suite. If it were cached, a second `has_secret` on a
    /// corrupted or wrong-DEK secret would answer 1 for a secret that cannot
    /// be decrypted.
    #[tokio::test]
    async fn a_failed_read_does_not_populate_the_memo() {
        let mut f = fixture().await;
        let missing = SecretsId::new(b"never-stored".to_vec());
        // SAFETY: `env` is dropped at the end of this test, before `f`.
        let env = unsafe { env_of(&mut f) };

        assert!(
            env.with_secret(&missing, |_| ()).is_err(),
            "reading a secret that was never stored must fail"
        );
        assert!(
            env.secret_read_memo.borrow().is_none(),
            "a failed read must leave the memo EMPTY; caching the error path \
             would let a later probe answer from a plaintext that never passed \
             its AEAD tag check"
        );

        // And the memo still works afterwards, so the assertion above is not
        // passing merely because the memo is broken.
        env.secret_store_mut()
            .store_secret(
                &delegate_key(),
                &missing,
                SecretScope::Local,
                Zeroizing::new(b"now-present".to_vec()),
            )
            .unwrap();
        assert_eq!(read(&env, &missing), b"now-present".to_vec());
        assert!(
            env.secret_read_memo.borrow().is_some(),
            "a successful read must populate the memo"
        );
    }

    /// M1: the memo's key omits the delegate identity and the scope, which is
    /// sound ONLY because both are fixed after construction.
    ///
    /// The storage read this memo replaces binds the delegate identity twice —
    /// in the file path and in the DEK the blob is authenticated under. A memo
    /// hit binds it zero times. So rebinding `delegate_key` mid-call, which
    /// before this memo self-corrected via a failed AEAD tag, would now
    /// silently return the previous identity's plaintext.
    ///
    /// The field being private stops any other module. This stops
    /// `native_api` itself, and it does so at the TYPE level rather than by
    /// scraping: with `context` behind a `RefCell`, nothing needs a
    /// `&mut DelegateCallEnv`, so no field can be rebound by ANY means.
    ///
    /// An earlier version of this pin asserted `.delegate_key = ` did not
    /// appear. Mutation review defeated it with `mem::swap`, and `clone_from`
    /// and `let k = &mut env.delegate_key; *k = ..` would have too — inside
    /// `context_write`, the exact path the pin's own doc named. Enumerating
    /// rebinding forms is an open set. This asserts the single closed fact the
    /// whole property now rests on: no mutable borrow of the env is taken.
    /// COMPILE-TIME guard (#5480 review F2): every field of `DelegateCallEnv`
    /// must be named here, so ADDING ONE IS A COMPILE ERROR.
    ///
    /// This closes the half of F2 that moving the `unsafe impl` to
    /// `DelegateEnvSlot` does NOT close, and the distinction is worth being
    /// precise about because it is easy to over-claim:
    ///
    ///  - The slot narrows the impl's REACH. `DelegateCallEnv` is itself
    ///    `!Send`/`!Sync`, so code that tries to share or move one anywhere
    ///    other than into `DELEGATE_ENV` is rejected by the compiler.
    ///  - The slot does NOT narrow what the impl BLESSES. It wraps the whole
    ///    struct, so a field added tomorrow with different thread-safety is
    ///    still covered by `unsafe impl Sync for DelegateEnvSlot` exactly as it
    ///    would have been by an impl on `DelegateCallEnv`. A comment cannot
    ///    object to that; only the compiler can.
    ///
    /// Hence the rest pattern is DELIBERATELY ABSENT. Do not "fix" this by
    /// adding `..` — that silently restores the hazard and is the one edit this
    /// test exists to prevent. When it stops compiling, the right response is to
    /// add the new field here AND revisit the numbered SAFETY argument above
    /// `DelegateEnvSlot`, deciding which of its four points the field affects.
    ///
    /// The current fields divide as follows, which is the review this forces:
    ///  - `!Sync` and load-bearing for the argument: `secret_store`,
    ///    `delegate_store` (`UnsafeCell<*mut _>`), `contract_store`
    ///    (`*const _`), `context`, `secret_read_memo` and `secret_read_failure`
    ///    (`RefCell`), `creations_this_call` (`Cell`). Seven, not three: an
    ///    earlier draft of the SAFETY block miscounted, which is exactly the
    ///    kind of slip that makes a reader stop trusting a soundness argument.
    ///  - Plain owned data, safe by construction: everything else.
    #[test]
    fn every_call_env_field_is_named_in_the_safety_argument() {
        #[allow(dead_code)]
        fn exhaustive(env: &DelegateCallEnv) {
            // NO `..` REST PATTERN. See this test's rustdoc.
            let DelegateCallEnv {
                context,
                secret_store,
                delegate_key,
                user_context,
                contract_store,
                state_store_db,
                delegate_store,
                creation_depth,
                creations_this_call,
                origin_contracts,
                created_delegates_count,
                inherited_origins,
                secret_read_memo,
                secret_read_failure,
            } = env;

            let _ = (
                context,
                secret_store,
                delegate_key,
                user_context,
                contract_store,
                state_store_db,
                delegate_store,
                creation_depth,
                creations_this_call,
                origin_contracts,
                created_delegates_count,
                inherited_origins,
                secret_read_memo,
                secret_read_failure,
            );
        }
    }

    #[test]
    fn no_mutable_borrow_of_the_call_env_exists() {
        let src = include_str!("native_api.rs");
        // Only the PRODUCTION half. This test's own message names the needle,
        // so an unbounded search would count itself and fail — the same
        // self-reference that makes a bare `split_once(anchor)` match a pin's
        // own assertion string. Bounding here is also the right semantics: the
        // property is about production code.
        let production = &src[..src
            .find("\n#[cfg(test)]")
            .expect("no #[cfg(test)] marker found; the production/test split is broken")];
        let call_sites = production.matches("DELEGATE_ENV.get_mut(").count();
        assert_eq!(
            call_sites, 0,
            "`DELEGATE_ENV.get_mut(` gives a `&mut DelegateCallEnv`, and from \
             one every field is reachable for rebinding — by assignment, \
             `mem::swap`, `clone_from` or a `&mut` reborrow. `delegate_key` and \
             `user_context` fix the delegate identity and the secret scope for \
             the whole call, and `secret_read_memo` is keyed on the secret hash \
             ALONE on that basis, so rebinding either leaves a memo entry \
             belonging to the previous identity (cross-tenant disclosure in \
             hosted mode). If you need to mutate a field, put THAT field behind \
             a cell as `context` is — do not reintroduce the mutable borrow"
        );

        // Non-vacuous: the shared form must be present, or this test would
        // pass just as well against a file that had no DELEGATE_ENV at all.
        assert!(
            production.contains("DELEGATE_ENV.get(&id)"),
            "the shared-borrow form must appear; if it does not, the search is \
             wrong and the assertion above proves nothing"
        );
    }
}

#[cfg(test)]
mod guest_log_tests {
    use super::log::guest_log_message;

    #[test]
    fn short_log_line_is_unchanged() {
        assert_eq!(guest_log_message(b"hello", 5), "hello");
    }

    #[test]
    fn oversize_log_line_is_truncated_with_marker() {
        let big = vec![b'a'; 1024];
        let out = guest_log_message(&big, 80_000_000);
        assert!(out.len() < 1100);
        assert!(out.ends_with("[truncated, 80000000 bytes total]"));
    }
}

#[cfg(test)]
mod context_write_bound_tests {
    use super::*;
    use freenet_stdlib::prelude::DelegateContext;

    #[test]
    fn context_write_rejects_at_and_above_max_size() {
        let prev = CURRENT_DELEGATE_INSTANCE.with(|cell| cell.replace(999_001));
        struct Restore(i64);
        impl Drop for Restore {
            fn drop(&mut self) {
                CURRENT_DELEGATE_INSTANCE.with(|cell| cell.set(self.0));
            }
        }
        let _restore = Restore(prev);

        assert_eq!(
            delegate_context::context_write(0, -1),
            error_codes::ERR_INVALID_PARAM
        );
        assert_ne!(
            delegate_context::context_write(0, (DelegateContext::MAX_SIZE - 1) as i32),
            error_codes::ERR_CONTEXT_TOO_LARGE,
            "MAX_SIZE - 1 must pass the size check"
        );
        assert_eq!(
            delegate_context::context_write(0, DelegateContext::MAX_SIZE as i32),
            error_codes::ERR_CONTEXT_TOO_LARGE
        );
        assert_eq!(
            delegate_context::context_write(0, DelegateContext::MAX_SIZE as i32 + 1),
            error_codes::ERR_CONTEXT_TOO_LARGE
        );
        assert_eq!(
            delegate_context::context_write(0, i32::MAX),
            error_codes::ERR_CONTEXT_TOO_LARGE
        );
    }

    #[tokio::test]
    async fn context_store_rejects_at_and_above_max_size() {
        let store = DelegateContextStore::with_budget(MIN_DELEGATE_CONTEXT_BYTES);
        let key = DelegateKey::new(
            [3u8; 32],
            freenet_stdlib::prelude::CodeHash::from_code(b"ctx-store-test"),
        );
        store.store(&key, None, vec![1u8; DelegateContext::MAX_SIZE - 1]);
        assert_eq!(
            store.get(&key, None).map(|v| v.len()),
            Some(DelegateContext::MAX_SIZE - 1)
        );
        store.store(&key, None, vec![2u8; DelegateContext::MAX_SIZE]);
        assert!(
            store.get(&key, None).is_none(),
            "storing MAX_SIZE must drop the entry"
        );
    }
}

#[cfg(test)]
mod validate_ptr_tests {
    use super::*;

    #[test]
    fn validate_and_compute_ptr_checks_null_base_bounds_and_wraparound() {
        let mut buf = [0u8; 32];
        let base = buf.as_mut_ptr() as i64;

        // Null base is rejected regardless of offset or length.
        assert!(validate_and_compute_ptr(0, 0, 0, 0).is_none());
        assert!(validate_and_compute_ptr(0, 0, 1, 16).is_none());
        assert!(validate_and_compute_ptr(1, 0, 1, 16).is_none());
        assert!(validate_and_compute_ptr(4, 0, 8, 16).is_none());

        // Negative, overflowing, and out-of-bounds offsets/sizes are rejected.
        assert!(validate_and_compute_ptr(-1, base, 1, buf.len()).is_none());
        assert!(validate_and_compute_ptr(i64::MIN, base, 0, buf.len()).is_none());
        assert!(validate_and_compute_ptr(i64::MAX, base, 0, buf.len()).is_none());
        assert!(validate_and_compute_ptr(i64::MAX, base, 1, usize::MAX).is_none());
        assert!(validate_and_compute_ptr(i64::MAX, i64::MIN + 1, 0, usize::MAX).is_none());
        assert!(validate_and_compute_ptr(0, base, usize::MAX, buf.len()).is_none());
        assert!(validate_and_compute_ptr(1, base, usize::MAX, buf.len()).is_none());
        assert!(validate_and_compute_ptr(0, base, (isize::MAX as usize) + 1, usize::MAX).is_none());
        assert!(validate_and_compute_ptr(32, base, 1, buf.len()).is_none());
        assert!(validate_and_compute_ptr(33, base, 0, buf.len()).is_none());

        // Host address wraparound across `usize::MAX` / null is rejected.
        assert!(validate_and_compute_ptr(0, -4i64, 16, 16).is_none());
        assert!(validate_and_compute_ptr(12, -10i64, 1, 32).is_none());

        // Zero-length live memory with valid non-null base allows only (0, 0).
        assert_eq!(
            validate_and_compute_ptr(0, base, 0, 0),
            Some(buf.as_mut_ptr())
        );
        assert!(validate_and_compute_ptr(0, base, 1, 0).is_none());
        assert!(validate_and_compute_ptr(1, base, 0, 0).is_none());

        // Valid boundaries: full buffer, unaligned slice to end, and zero-length at end.
        assert_eq!(
            validate_and_compute_ptr(0, base, buf.len(), buf.len()),
            Some(buf.as_mut_ptr())
        );
        assert_eq!(
            validate_and_compute_ptr(1, base, buf.len() - 1, buf.len()),
            Some(buf.as_mut_ptr().wrapping_add(1))
        );
        assert_eq!(
            validate_and_compute_ptr(buf.len() as i64, base, 0, buf.len()),
            Some(buf.as_mut_ptr().wrapping_add(buf.len()))
        );
    }

    #[test]
    fn log_info_rejects_negative_length_safely() {
        use freenet_stdlib::prelude::{CodeHash, DelegateKey};

        use crate::wasm_runtime::runtime::{InstanceInfo, Key};

        struct MemAddrGuard(InstanceId);
        impl Drop for MemAddrGuard {
            fn drop(&mut self) {
                MEM_ADDR.remove(&self.0);
            }
        }

        let test_id = next_instance_id();
        let buf = [b'x'; 16];
        let dk = DelegateKey::new([0x33; 32], CodeHash::new([0x44; 32]));
        MEM_ADDR.insert(
            test_id,
            InstanceInfo::new(buf.as_ptr() as i64, buf.len(), Key::Delegate(dk)),
        );
        let _guard = MemAddrGuard(test_id);

        log::info(test_id, 0, -1);
        log::info(test_id, 0, i32::MIN);
    }
    // ---- log budget -----------------------------------------------------

    use std::time::Instant;

    use freenet_stdlib::prelude::{CodeHash, ContractInstanceId, DelegateKey};
    use log::{
        FAIR_SHARE_LINES_PER_WINDOW, FAIR_SHARE_RESERVE_LINES_PER_WINDOW, LOG_WINDOW,
        LOG_WINDOW_CAPACITY, LogState, LogWindow, MAX_LOG_LINES_PER_INVOCATION,
        MAX_LOG_LINES_PER_WINDOW, MAX_LOG_LINES_PER_WINDOW_TOTAL, decide_in, info_at,
    };

    use crate::wasm_runtime::runtime::{InstanceInfo, Key};

    fn delegate_key(b: u8) -> Key {
        Key::Delegate(DelegateKey::new([b; 32], CodeHash::new([b; 32])))
    }

    fn contract_key(b: u8) -> Key {
        Key::Contract(ContractInstanceId::new([b; 32]))
    }

    /// Records an instance in `MEM_ADDR` over `buf` and removes it on drop.
    struct Recorded(InstanceId);
    impl Recorded {
        fn new(buf: &[u8], key: Key) -> Self {
            let id = next_instance_id();
            MEM_ADDR.insert(id, InstanceInfo::new(buf.as_ptr() as i64, buf.len(), key));
            Self(id)
        }
    }
    impl Drop for Recorded {
        fn drop(&mut self) {
            MEM_ADDR.remove(&self.0);
        }
    }

    fn captured(f: impl FnOnce()) -> Vec<String> {
        let (logs, guard) = crate::util::test_log_capture::install();
        f();
        drop(guard);
        logs.lock().unwrap().clone()
    }

    fn count(lines: &[String], needle: &str) -> usize {
        lines.iter().filter(|l| l.contains(needle)).count()
    }

    fn fresh_state(capacity: usize, t0: Instant) -> LogState {
        LogState::with_capacity(capacity, t0)
    }

    #[test]
    fn log_window_emits_at_most_budget_per_window_then_one_summary() {
        let t0 = Instant::now();
        let mut w = LogWindow::new(t0);
        let extra = 50u32;
        let emitted = (0..MAX_LOG_LINES_PER_WINDOW + extra)
            .filter(|_| w.decide(t0, MAX_LOG_LINES_PER_WINDOW, false).0)
            .count();
        assert_eq!(emitted as u32, MAX_LOG_LINES_PER_WINDOW);
        let (emit, summary) = w.decide(t0 + LOG_WINDOW, MAX_LOG_LINES_PER_WINDOW, false);
        assert!(emit);
        assert_eq!(summary, Some(u64::from(extra)));
        assert_eq!(
            w.decide(t0 + LOG_WINDOW, MAX_LOG_LINES_PER_WINDOW, false).1,
            None
        );
    }

    #[test]
    fn guest_log_message_escapes_control_and_ambiguous_characters() {
        let m = log::guest_log_message(
            "a\nWARN forged\x1b[31m\tb\\c\u{2028}\u{202e}\u{2066}d".as_bytes(),
            100,
        );
        assert!(
            !m.chars()
                .any(|c| c.is_control() || matches!(c, '\u{2028}' | '\u{202e}' | '\u{2066}')),
            "{m:?}"
        );
        assert!(m.contains("\\n") && m.contains("\\\\c"), "{m:?}");
    }

    #[test]
    fn escaped_line_is_capped_at_the_byte_budget() {
        let max = crate::wasm_runtime::error::MAX_GUEST_ERROR_TEXT_BYTES;
        // 1 KiB of newlines escapes to 2 KiB; the cap applies after escaping.
        let raw = vec![b'\n'; max];
        let m = log::guest_log_message(&raw, max);
        let marker = format!("... [truncated, {max} bytes total]");
        assert!(m.ends_with(&marker), "{m:?}");
        assert!(m.len() <= max + marker.len(), "{}", m.len());
    }

    #[test]
    fn truncation_leaves_no_stray_replacement_character() {
        let max = crate::wasm_runtime::error::MAX_GUEST_ERROR_TEXT_BYTES;
        // Three-byte chars cut mid-sequence by the raw prefix bound.
        let text = "\u{20AC}".repeat(max);
        let raw = &text.as_bytes()[..max];
        let m = log::guest_log_message(raw, text.len());
        assert!(!m.contains('\u{FFFD}'), "{m:?}");
        assert!(m.contains("[truncated"));
    }

    /// Calls `info_at` `calls` times on one recorded instance.
    fn spam_info(state: &LogState, now: Instant, id: InstanceId, calls: u32, len: i32) {
        for _ in 0..calls {
            info_at(state, now, id, 0, len);
        }
    }

    #[test]
    fn one_invocation_is_capped_for_delegates_and_contracts() {
        for (b, key) in [(0x11u8, delegate_key(0x11)), (0x12, contract_key(0x12))] {
            let probe = format!("guest-log-invocation-probe-{b}");
            let buf = probe.clone().into_bytes();
            let t0 = Instant::now();
            let state = fresh_state(LOG_WINDOW_CAPACITY, t0);
            let rec = Recorded::new(&buf, key);
            let lines = captured(|| {
                spam_info(
                    &state,
                    t0,
                    rec.0,
                    MAX_LOG_LINES_PER_INVOCATION + 50,
                    buf.len() as i32,
                )
            });
            assert_eq!(
                count(&lines, &probe) as u32,
                MAX_LOG_LINES_PER_INVOCATION,
                "key byte {b}"
            );
            assert_eq!(count(&lines, "invocation log budget"), 1);
        }
    }

    #[test]
    fn calls_past_the_invocation_budget_cost_one_counter_bump() {
        let buf = b"x".to_vec();
        let t0 = Instant::now();
        let state = fresh_state(LOG_WINDOW_CAPACITY, t0);
        let rec = Recorded::new(&buf, delegate_key(0x13));
        MEM_ADDR
            .get(&rec.0)
            .unwrap()
            .set_log_calls_for_test(MAX_LOG_LINES_PER_INVOCATION + 5);
        let lines = captured(|| spam_info(&state, t0, rec.0, 1000, 1));
        assert!(lines.is_empty(), "{lines:?}");
        // The windows were never consulted: no key is tracked.
        assert_eq!(state.tracked_keys(), 0);
    }

    #[test]
    fn invalid_argument_diagnostics_share_the_budget() {
        let buf = vec![0u8; 16];
        let t0 = Instant::now();
        let state = fresh_state(LOG_WINDOW_CAPACITY, t0);
        let rec = Recorded::new(&buf, delegate_key(0x22));
        let lines = captured(|| spam_info(&state, t0, rec.0, 1000, -1));
        let n = count(&lines, "Invalid negative length in freenet_log::info");
        assert_eq!(n as u32, MAX_LOG_LINES_PER_INVOCATION);
    }

    #[test]
    fn total_budget_bounds_output_across_many_contracts() {
        let t0 = Instant::now();
        let state = fresh_state(4, t0);
        // Each key stays within its fair share, so use more lines per key
        // than the fair share to reach the total.
        let per_key = FAIR_SHARE_LINES_PER_WINDOW + 5;
        let keys = MAX_LOG_LINES_PER_WINDOW_TOTAL / per_key + 20;
        let n = (0..keys)
            .flat_map(|k| (0..per_key).map(move |_| format!("c{k}")))
            .filter(|k| decide_in(&state, t0, k).emit)
            .count() as u32;
        assert!(n >= MAX_LOG_LINES_PER_WINDOW_TOTAL, "{n}");
        // Over the total only by fair-share lines, bounded by the reserve.
        assert!(
            n <= MAX_LOG_LINES_PER_WINDOW_TOTAL + FAIR_SHARE_RESERVE_LINES_PER_WINDOW,
            "{n}"
        );
    }

    #[test]
    fn a_quiet_key_still_logs_while_the_total_is_exhausted() {
        let t0 = Instant::now();
        let state = fresh_state(LOG_WINDOW_CAPACITY, t0);
        // Ten noisy keys at their per-key limit exhaust the total.
        for k in 0..11 {
            for _ in 0..MAX_LOG_LINES_PER_WINDOW {
                decide_in(&state, t0, &format!("noisy{k}"));
            }
        }
        // Total is spent: a key past its fair share is refused...
        let mut noisy = 0;
        for _ in 0..FAIR_SHARE_LINES_PER_WINDOW + 5 {
            noisy += u32::from(decide_in(&state, t0, "noisy-late").emit);
        }
        assert_eq!(noisy, FAIR_SHARE_LINES_PER_WINDOW);
        // ...but a quiet key is never refused within its share.
        for i in 0..FAIR_SHARE_LINES_PER_WINDOW {
            assert!(decide_in(&state, t0, "quiet").emit, "line {i}");
        }
    }

    #[test]
    fn window_table_holds_the_production_capacity_and_evicts_the_coldest() {
        let t0 = Instant::now();
        let state = LogState::with_capacity(LOG_WINDOW_CAPACITY, t0);
        assert_eq!(state.capacity(), 1024);
        decide_in(&state, t0, "hot");
        for i in 0..LOG_WINDOW_CAPACITY - 1 {
            decide_in(&state, t0, &format!("c{i}"));
            // keep "hot" recently used
            decide_in(&state, t0, "hot");
        }
        // One more distinct key evicts the coldest, never the hot one.
        decide_in(&state, t0, "newcomer");
        assert_eq!(state.tracked_keys(), LOG_WINDOW_CAPACITY);
        // "hot" kept its window: its emitted count continued (not reset).
        let before = (0..MAX_LOG_LINES_PER_WINDOW)
            .filter(|_| decide_in(&state, t0, "hot").emit)
            .count() as u32;
        assert!(before < MAX_LOG_LINES_PER_WINDOW, "hot key lost its window");
        // "c0" was the coldest: evicted, so it restarts with a fresh window.
        let fresh = (0..MAX_LOG_LINES_PER_WINDOW)
            .filter(|_| decide_in(&state, t0, "c0").emit)
            .count() as u32;
        assert_eq!(fresh, MAX_LOG_LINES_PER_WINDOW);
    }

    #[test]
    fn eviction_reports_the_evicted_keys_pending_summary() {
        let t0 = Instant::now();
        let state = fresh_state(2, t0);
        for _ in 0..MAX_LOG_LINES_PER_WINDOW + 7 {
            decide_in(&state, t0, "a");
        }
        decide_in(&state, t0, "b");
        let out = decide_in(&state, t0, "c");
        assert_eq!(out.summaries, vec![("a".to_owned(), 7)]);
    }

    #[test]
    fn a_new_window_for_any_key_reports_every_ended_window() {
        let t0 = Instant::now();
        let state = fresh_state(LOG_WINDOW_CAPACITY, t0);
        for _ in 0..MAX_LOG_LINES_PER_WINDOW + 3 {
            decide_in(&state, t0, "idle-after-burst");
        }
        // The burst key never logs again; another key's later call reports it.
        let out = decide_in(&state, t0 + LOG_WINDOW, "other");
        assert!(
            out.summaries.contains(&("idle-after-burst".to_owned(), 3)),
            "{:?}",
            out.summaries
        );
        // Reported once.
        assert!(
            decide_in(&state, t0 + LOG_WINDOW * 3, "other")
                .summaries
                .is_empty()
        );
    }

    #[test]
    fn the_total_summary_is_reported_without_an_emitting_call() {
        let t0 = Instant::now();
        let state = fresh_state(LOG_WINDOW_CAPACITY, t0);
        for k in 0..MAX_LOG_LINES_PER_WINDOW_TOTAL / MAX_LOG_LINES_PER_WINDOW + 3 {
            for _ in 0..MAX_LOG_LINES_PER_WINDOW + 30 {
                decide_in(&state, t0, &format!("k{k}"));
            }
        }
        let out = decide_in(&state, t0 + LOG_WINDOW, "later");
        assert!(out.summaries.iter().any(|(k, n)| k == "*" && *n > 0));
    }

    /// Summary emission through the real `info_at` path.
    #[test]
    fn info_reports_the_summary_when_the_next_window_starts() {
        let buf = b"summary-probe".to_vec();
        let t0 = Instant::now();
        let state = fresh_state(LOG_WINDOW_CAPACITY, t0);
        // Several short invocations so the invocation cap does not bind.
        let lines = captured(|| {
            let mut sent = 0;
            while sent < MAX_LOG_LINES_PER_WINDOW + 40 {
                let rec = Recorded::new(&buf, delegate_key(0x33));
                let n = (MAX_LOG_LINES_PER_WINDOW + 40 - sent).min(MAX_LOG_LINES_PER_INVOCATION);
                spam_info(&state, t0, rec.0, n, buf.len() as i32);
                sent += n;
            }
            let rec = Recorded::new(&buf, delegate_key(0x33));
            spam_info(&state, t0 + LOG_WINDOW, rec.0, 1, buf.len() as i32);
        });
        assert_eq!(
            count(&lines, "summary-probe") as u32,
            MAX_LOG_LINES_PER_WINDOW + 1
        );
        assert_eq!(count(&lines, "suppressed in the previous 1s window: 40"), 1);
    }

    #[test]
    fn count_log_call_saturates() {
        let info = InstanceInfo::new(1, 1, delegate_key(0x44));
        info.set_log_calls_for_test(u32::MAX - 1);
        assert_eq!(info.count_log_call(), u32::MAX);
        assert_eq!(info.count_log_call(), u32::MAX);
        assert_eq!(info.count_log_call(), u32::MAX);
    }

    // ---- every guest-triggerable host diagnostic is budgeted ------------

    #[test]
    fn looping_bad_rand_and_time_calls_are_bounded() {
        let buf = vec![0u8; 16];
        let rec = Recorded::new(&buf, delegate_key(0x51));
        let lines = captured(|| {
            log::with_private_state(|| {
                for _ in 0..1000 {
                    // Out of bounds of the 16-byte memory.
                    rand::rand_bytes(rec.0, 1 << 20, 8);
                    time::utc_now(rec.0, 1 << 20);
                }
            })
        });
        let n = count(
            &lines,
            "Memory bounds violation in freenet_rand::rand_bytes",
        ) + count(&lines, "Memory bounds violation in freenet_time::utc_now");
        assert!(n > 0);
        assert_eq!(n as u32, MAX_LOG_LINES_PER_INVOCATION);
    }

    /// Calls with no instance share one bucket.
    #[test]
    fn looping_unset_id_calls_are_bounded() {
        let lines = captured(|| {
            log::with_private_state(|| {
                for _ in 0..1000 {
                    rand::rand_bytes(-1, 0, 8);
                }
            })
        });
        let n = count(
            &lines,
            "freenet_rand::rand_bytes called with unset module id",
        );
        assert_eq!(n as u32, MAX_LOG_LINES_PER_WINDOW);
    }

    #[test]
    fn looping_pointer_validation_failures_in_delegate_functions_are_bounded() {
        let buf = vec![0u8; 16];
        let rec = Recorded::new(&buf, delegate_key(0x52));
        // A delegate env is needed to get past the env check to the pointer
        // validation; without one the call reports "env not set", which is
        // also a guest-triggerable diagnostic and must be bounded.
        let lines = captured(|| {
            log::with_private_state(|| {
                CURRENT_DELEGATE_INSTANCE.with(|c| c.set(rec.0));
                for _ in 0..1000 {
                    delegate_secrets::get_secret_len(0, -1);
                }
                CURRENT_DELEGATE_INSTANCE.with(|c| c.set(-1));
            })
        });
        let n = count(&lines, "negative key_len");
        assert!(n > 0);
        assert_eq!(n as u32, MAX_LOG_LINES_PER_INVOCATION);
    }

    #[test]
    fn looping_create_delegate_refusals_are_bounded() {
        let buf = vec![0u8; 16];
        let rec = Recorded::new(&buf, delegate_key(0x53));
        let lines = captured(|| {
            log::with_private_state(|| {
                CURRENT_DELEGATE_INSTANCE.with(|c| c.set(rec.0));
                for _ in 0..1000 {
                    delegate_management::create_delegate_impl(0, -1, 0, 0, 0, 0, 0, 0);
                }
                CURRENT_DELEGATE_INSTANCE.with(|c| c.set(-1));
            })
        });
        let n = count(&lines, "create_delegate: negative length");
        assert_eq!(n as u32, MAX_LOG_LINES_PER_INVOCATION);
    }

    #[test]
    fn looping_calls_outside_process_are_bounded() {
        let lines = captured(|| {
            log::with_private_state(|| {
                for _ in 0..1000 {
                    delegate_context::context_len();
                }
            })
        });
        let n = count(&lines, "context_len called outside process()");
        assert_eq!(n as u32, MAX_LOG_LINES_PER_WINDOW);
    }

    /// The node ceiling holds however many keys are used: fair-share lines
    /// draw on a bounded reserve, not on the key count.
    #[test]
    fn many_distinct_keys_cannot_exceed_the_node_ceiling() {
        let t0 = Instant::now();
        let state = fresh_state(LOG_WINDOW_CAPACITY, t0);
        let ceiling = MAX_LOG_LINES_PER_WINDOW_TOTAL + FAIR_SHARE_RESERVE_LINES_PER_WINDOW;
        let emitted = (0..5000)
            .flat_map(|k| (0..FAIR_SHARE_LINES_PER_WINDOW + 1).map(move |_| format!("key{k}")))
            .filter(|k| decide_in(&state, t0, k).emit)
            .count() as u32;
        assert_eq!(emitted, ceiling);
    }

    /// Callers with no instance record are dropped before any lock or
    /// allocation once the shared bucket's window is used.
    #[test]
    fn shared_buckets_drop_past_the_bound_without_locking() {
        for id in [-1i64, 987_654_321] {
            let t0 = Instant::now();
            let state = std::sync::Arc::new(fresh_state(LOG_WINDOW_CAPACITY, t0));
            let allowed = (0..MAX_LOG_LINES_PER_WINDOW + 50)
                .filter(|_| log::allowed_at(&state, t0, id))
                .count() as u32;
            assert_eq!(allowed, MAX_LOG_LINES_PER_WINDOW, "id {id}");
            // With the key table locked, further calls must still return:
            // they may not take any lock.
            let held = state.windows_lock_for_test();
            let (done, done_rx) = std::sync::mpsc::channel();
            let worker_state = state.clone();
            let worker = std::thread::spawn(move || {
                let n = (0..10_000)
                    .filter(|_| log::allowed_at(&worker_state, t0, id))
                    .count();
                done.send(n).unwrap();
            });
            let got = done_rx.recv_timeout(std::time::Duration::from_secs(10));
            if got.is_err() {
                // The worker is stuck on the lock we hold.
                std::mem::forget(held);
                panic!("calls past the bound took a lock (id {id})");
            }
            assert_eq!(got.unwrap(), 0);
            drop(held);
            worker.join().unwrap();
            // The dropped lines are reported when the next window starts.
            let lines = captured(|| {
                log::allowed_at(&state, t0 + LOG_WINDOW, id);
            });
            assert_eq!(
                count(&lines, "suppressed in the previous 1s window: 10050"),
                1,
                "id {id}: {lines:?}"
            );
        }
    }

    /// Summaries from key churn are bounded too.
    #[test]
    fn summary_lines_are_bounded_under_key_churn() {
        use log::{MAX_SUMMARY_LINES_PER_WINDOW, SUMMARY_OVERFLOW_SLACK};
        let t0 = Instant::now();
        let state = fresh_state(4, t0);
        let mut summaries = 0u32;
        for k in 0..300 {
            for _ in 0..MAX_LOG_LINES_PER_WINDOW + 1 {
                summaries += decide_in(&state, t0, &format!("churn{k}")).summaries.len() as u32;
            }
        }
        assert!(
            summaries > 0 && summaries <= MAX_SUMMARY_LINES_PER_WINDOW + SUMMARY_OVERFLOW_SLACK,
            "{summaries}"
        );
    }

    /// A reader holding a guard on an entry can still take another while a
    /// writer waits on the same shard: `allowed` must return, not deadlock.
    #[test]
    fn allowed_does_not_deadlock_behind_a_waiting_writer() {
        use std::sync::mpsc;
        let buf = vec![0u8; 8];
        let rec = Recorded::new(&buf, delegate_key(0x61));
        let id = rec.0;
        let held = MEM_ADDR.get(&id).expect("recorded");
        let (writer_started, started_rx) = mpsc::channel();
        let writer = std::thread::spawn(move || {
            writer_started.send(()).unwrap();
            // Blocks until the read guard above is dropped.
            drop(MEM_ADDR.get_mut(&id));
        });
        started_rx.recv().unwrap();
        // Give the writer time to reach its wait.
        std::thread::sleep(std::time::Duration::from_millis(100));
        let (done, done_rx) = mpsc::channel();
        let caller = std::thread::spawn(move || {
            // Same-thread reentrancy is what the host functions do; this
            // thread takes its own read guard first.
            let _g = MEM_ADDR.get(&id);
            log::with_private_state(|| log::allowed(id));
            done.send(()).unwrap();
        });
        let finished = done_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .is_ok();
        // Fail without joining: a blocked caller never releases its guard, so
        // the writer would never finish either.
        if !finished {
            // `rec`'s drop would block on the guard the stuck caller holds.
            std::mem::forget(rec);
            panic!("`allowed` blocked behind a waiting writer");
        }
        drop(held);
        writer.join().unwrap();
        caller.join().unwrap();
    }

    /// Source pin: inside the host-function code (from the `DelegateCallEnv`
    /// methods to the first test module) every `warn!`, `error!`, `info!` or
    /// `event!` invocation, however it is spelled, must be listed here with
    /// its reason, or be the budgeted `guest_warn!` / `guest_error!`. The scan
    /// matches an allowlist fragment only inside that macro's own argument
    /// list. It cannot see callees in other files (store, engine, ...): their
    /// guest-triggerable diagnostics need their own bound, e.g. the
    /// power-of-two counters in `secrets_store`.
    #[test]
    fn host_diagnostics_go_through_the_budget() {
        /// (fragment of the macro's arguments, reason it may bypass the budget)
        const ALLOWED: &[(&str, &str)] = &[
            (
                "freenet_log::info called with unset module id",
                "inside `info_at`, after the `allowed_at` decision for this call",
            ),
            (
                "Invalid negative length in freenet_log::info",
                "inside `info_at`, after the `allowed_at` decision for this call",
            ),
            (
                "Memory bounds violation in freenet_log::info",
                "inside `info_at`, after the `allowed_at` decision for this call",
            ),
            (
                "\"{msg}\"",
                "the guest log line itself, inside `info_at` after the decision",
            ),
            (
                "contract log lines suppressed in the previous",
                "the budget's own summary line, at most one per key per window",
            ),
            (
                "invocation log budget of",
                "the budget's own notice, one per invocation, itself budgeted",
            ),
            (
                "$($arg)+",
                "the bodies of `guest_warn!` / `guest_error!`, after the budget check",
            ),
            (
                "secret read I/O failure",
                "logged once, on the transition into the poisoned state",
            ),
            (
                "secret enumeration I/O failure",
                "logged once, on the transition into the poisoned state",
            ),
            (
                "Delegate created child delegate",
                "bounded by the per-call, depth and per-node creation limits",
            ),
            (
                "ContractClockGuard dropped",
                "node-internal misuse of a host-side guard, not guest-reachable",
            ),
        ];
        const LEVELS: &[&str] = &["warn", "error", "info", "event"];

        /// The text inside the delimiters that follow `at` (just past the `!`),
        /// skipping string literals. `None` if there is no delimiter.
        fn macro_args(src: &str, at: usize) -> Option<&str> {
            let rest = &src[at..];
            let open = rest.trim_start();
            let skipped = rest.len() - open.len();
            let first = open.chars().next()?;
            if !matches!(first, '(' | '[' | '{') {
                return None;
            }
            let (mut depth, mut in_str, mut escaped) = (0i32, false, false);
            for (i, c) in open.char_indices() {
                if in_str {
                    match (escaped, c) {
                        (true, _) => escaped = false,
                        (false, '\\') => escaped = true,
                        (false, '"') => in_str = false,
                        _ => {}
                    }
                    continue;
                }
                match c {
                    '"' => in_str = true,
                    '(' | '[' | '{' => depth += 1,
                    ')' | ']' | '}' => {
                        depth -= 1;
                        if depth == 0 {
                            return Some(&src[at + skipped + 1..at + skipped + i]);
                        }
                    }
                    _ => {}
                }
            }
            None
        }

        fn offenders(region: &str, allowed: &[(&str, &str)]) -> Vec<String> {
            let mut bad = Vec::new();
            for level in LEVELS {
                let needle = format!("{level}!");
                for (at, _) in region.match_indices(&needle) {
                    let line_start = region[..at].rfind('\n').map_or(0, |i| i + 1);
                    if region[line_start..at].contains("//") {
                        continue;
                    }
                    // Part of a longer identifier (`guest_warn!`): not this macro.
                    if region[..at]
                        .chars()
                        .next_back()
                        .is_some_and(|c| c.is_alphanumeric() || c == '_')
                    {
                        continue;
                    }
                    let args = macro_args(region, at + needle.len()).unwrap_or("");
                    if !allowed.iter().any(|(frag, _)| args.contains(frag)) {
                        bad.push(format!("{level}!({args:.80})"));
                    }
                }
            }
            // An import that could rename a logging macro hides later uses.
            for line in region.lines() {
                let t = line.trim_start();
                if t.starts_with("use ")
                    && (t.contains("tracing") || t.contains("log::"))
                    && LEVELS.iter().any(|l| t.contains(l))
                {
                    bad.push(t.to_owned());
                }
            }
            bad
        }

        // Self-check: every bypass form is flagged; a listed message is
        // accepted only inside the macro's own arguments.
        let forms = [
            "fn f() { tracing::warn!(\"x\"); }",
            "fn f() { tracing::error!(\"x\"); }",
            "fn f() { tracing::info!(\"x\"); }",
            "fn f() { tracing::event!(tracing::Level::WARN, \"x\"); }",
            "fn f() { log::warn!(\"x\"); }",
            "fn f() { warn!(\"x\"); }",
            "fn f() { warn!{\"x\"}; }",
            "fn f() { warn![\"x\"]; }",
            "use tracing::warn as w;\nfn f() {}",
            "use tracing::{error, info};\nfn f() {}",
            // Allowlisted text outside the arguments does not excuse it.
            "fn f() { tracing::warn!(\"x\"); let _ = \"ContractClockGuard dropped\"; }",
            "fn f() { tracing::warn!(\"x\", y = ((\"a\"))); // ContractClockGuard dropped\n}",
        ];
        for form in forms {
            assert!(
                !offenders(form, ALLOWED).is_empty(),
                "the scan missed: {form}"
            );
        }
        for ok in [
            "fn f() { tracing::error!(\"ContractClockGuard dropped on a thread\"); }",
            "fn f() { guest_warn!(id, \"x\"); guest_error!(id, \"y\"); }",
            "fn f() { // tracing::warn!(\"commented\")\n tracing::debug!(\"d\"); }",
        ] {
            assert!(offenders(ok, ALLOWED).is_empty(), "false positive: {ok}");
        }

        let src = include_str!("native_api.rs");
        let start = src
            .find("impl DelegateCallEnv {")
            .expect("host-function region start");
        let end = src
            .find("mod delegate_context_store_tests")
            .expect("host-function region end");
        assert!(start < end);
        let region = &src[start..end];
        assert!(
            region.contains("fn validate_and_compute_ptr("),
            "the region must cover the pointer validation helper"
        );
        let bad = offenders(region, ALLOWED);
        assert!(
            bad.is_empty(),
            "guest-triggerable diagnostics must use guest_warn!/guest_error!: {bad:#?}"
        );
        // The budgeted macros are actually used in the region.
        assert!(region.matches("guest_warn!(").count() > 20);
        assert!(region.matches("guest_error!(").count() > 10);
    }
}
