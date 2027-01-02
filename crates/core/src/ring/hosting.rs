//! Unified hosting and subscription management.
//!
//! # Architecture Overview
//!
//! This module manages contract hosting (which contracts a peer keeps available) and
//! subscription state (which contracts a peer is actively interested in).
//!
//! ## Key Design (2026-01 Unified Hosting Refactor)
//!
//! This module unifies the previously separate "hosting" and "GET subscription" caches
//! into a single `HostingCache` that serves as the source of truth for which contracts
//! this peer is hosting.
//!
//! 1. **Hosting ≠ automatic subscription renewal**: Hosted contracts are cached
//!    locally but only contracts with active client subscriptions, downstream
//!    subscribers, OR the `local_client_access` flag (#3769) get their
//!    subscriptions renewed. Relay-cached contracts (no local interest) serve
//!    as a recovery mechanism (last-resort data source) only.
//!
//! 2. **Subscriptions are lease-based**: Active subscriptions have a lease that expires
//!    unless renewed. Clients must re-subscribe periodically (every ~2 minutes).
//!
//! 3. **Single cache**: One `HostingCache` with byte-budget LRU and TTL protection.
//!
//! ## Data Flow
//!
//! - GET/PUT/SUBSCRIBE operations add contracts to the hosting cache
//! - Only contracts with a client subscription, a downstream subscriber or recent local access get
//!   subscription renewal via `contracts_needing_renewal()`
//! - Active subscriptions prevent eviction from the hosting cache
//! - TTL protects recently accessed contracts from premature eviction

mod cache;
pub(crate) mod decision;
mod disk_usage;
pub(crate) mod estimators;
pub(crate) mod observation;
// `pub(crate)` so `ring.rs` can re-export the reconcile controller to the node
// layer for the shadow-mode wiring (keystone step-2, #4642).
pub(crate) mod reconcile;
mod request_source;
mod subscriber_hold;

use crate::util::backoff::{ExponentialBackoff, TrackedBackoff};
use crate::util::time_source::{DynTimeSource, InstantTimeSrc, TimeSource};
#[cfg(test)]
pub(crate) use cache::DEFAULT_FANOUT_BANDWIDTH_CEILING_BYTES_PER_SEC;
#[cfg(test)]
pub(crate) use cache::DESKTOP_DEFAULT_MAX_HOSTING_DISK_BYTES;
/// Fixed per-entry resident charge; re-exported for the `Ring` wiring tests (#5647).
#[cfg(test)]
pub(crate) use cache::HOSTED_ENTRY_BYTES;
#[cfg(test)]
pub(crate) use cache::HostedContract;
pub(crate) use cache::HostingCause;
pub(crate) use cache::HostingContractScore;
pub(crate) use cache::LEGACY_FLAT_HOSTING_BUDGET_BYTES;
pub(crate) use cache::MIN_DEFAULT_HOSTING_BUDGET_BYTES;
pub(crate) use cache::default_hosting_budget_bytes;
pub(crate) use cache::hosting_memory_limit;
#[cfg(test)]
pub(crate) use cache::resident_overhead_budget_for;
#[cfg(test)]
pub(crate) use cache::total_ram_or_fallback;
pub use cache::{
    AccessType, AdmissionPolicy, DemandOrigin, EvictedInUseTeardown, RecordAccessResult,
};
pub(crate) use cache::{
    COST_RATE_MIN_WINDOW, ContractCostSnapshot, UnifiedHostingDiagnostics,
    fanout_bandwidth_ceiling_for_upload_cap,
};
pub(crate) use cache::{
    DEFAULT_HOSTING_DISK_PCT, DEFAULT_MAX_HOSTING_DISK_BYTES, DEFAULT_MAX_TIER0_HOSTED_CONTRACTS,
    DEFAULT_RESIDENT_OVERHEAD_MEM_SHARE, LEGACY_DEFAULT_MAX_HOSTING_DISK_BYTES,
    default_max_hosting_disk_bytes_for_profile,
};
pub(crate) use cache::{GENUINE_ACCESS_RECENCY_BUCKETS, READ_COUNT_HIST_BUCKETS};
use cache::{HostingCache, HostingCacheStats, ReasonRow};
pub use decision::{RESOURCE_AXIS_COUNT, ResourceAxis, SUBSCRIPTION_TIER_COUNT, SubscriptionTier};
pub(crate) use observation::{
    ForwardedGetObservation, ForwardedGetOutcome, HostingObservationSnapshot, HostingObservations,
};
pub use request_source::RequestSource;
pub(crate) use subscriber_hold::SubscriberHold;
// Re-exported (not just used internally) so the wasmtime disk-cache sizing
// tests (#5328 review) can verify headroom against the SAME aggregate
// hosting-disk budget function this module uses, rather than duplicating its
// math.
pub(crate) use cache::disk_budget_for_clamped;
use dashmap::DashMap;
#[cfg(test)]
pub(crate) use disk_usage::new_code_charge;
use disk_usage::{
    COMPILE_CACHE_PRUNE_HEADROOM_BYTES, COMPILE_CACHE_PRUNE_MIN_AGE, DiskUsageTracker,
    MIN_RUNTIME_COMPILE_CACHE_FLOOR_BYTES,
};
pub(crate) use disk_usage::{
    CompileCachePruneOutcome, DiskBudgetExceeded, DiskUsageStats, HostingDiskPaths,
};
// #5014: the wasmtime on-disk compile-cache startup sizing needs the same
// mount-availability probe and directory walk this module already uses for
// the aggregate disk budget, re-exported one level further in `ring.rs`.
pub(crate) use disk_usage::{
    available_bytes as disk_available_bytes, du_walk as disk_directory_size_bytes,
};
use freenet_stdlib::prelude::{CodeHash, ContractInstanceId, ContractKey};
use parking_lot::RwLock;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use tokio::time::Instant;

use crate::tracing::event_kind::{STATE_SIZE_BUCKET_COUNT, state_size_bucket};

/// Number of consecutive periodic disk-budget readings required before a
/// downward state-budget drop takes effect (~3 minutes at the 60 s sweep
/// cadence). Upward recoveries apply immediately so freeing disk space
/// restores hosting headroom without delay.
pub(crate) const DISK_BUDGET_SHRINK_WINDOW: usize = 3;

/// A shrinking state budget lowers the installed eviction ceiling by at most
/// `1/SHRINK_PACE_DIVISOR` of the hosted bytes per sweep (~3% a minute at the
/// 60 s cadence), so a node holding far more than its new budget sheds it over
/// tens of minutes instead of in one pass.
///
/// Why pace at all: the unified decision sheds everything above the budget in
/// one call, and a budget can drop far below what a node holds: a desktop peer
/// upgrading from the 32 GiB to the 5 GiB default cap, or an operator lowering
/// `--max-hosting-disk`. Shedding thousands of copies at once is the #6527
/// incident shape (v0.2.172 evicted ~75% of desktop peers' hosted contracts in
/// one sweep). The decision still picks the victims, so the order is unchanged:
/// lowest-value unsubscribed contracts first, subscribed ones only as a last
/// resort on hard overflow.
pub(crate) const SHRINK_PACE_DIVISOR: u64 = 32;

/// Smallest per-sweep step of a paced shrink (128 MiB), so a small excess is
/// shed promptly rather than approached asymptotically.
pub(crate) const SHRINK_PACE_MIN_STEP_BYTES: u64 = 128 * 1024 * 1024;

/// Free space on the data-dir mount below which a cap-driven shrink is no
/// longer paced at its usual rate (1 GiB): with the disk this full, freeing
/// space slowly could let it fill, so it sheds what the disk is short of this
/// floor, at least one pace step, per sweep ([`short_disk_state_budget`]).
pub(crate) const SHRINK_PACE_MIN_FREE_DISK_BYTES: u64 = 1024 * 1024 * 1024;

/// Room over the disk budget that pre-write admission allows while the data-dir
/// mount has at least [`SHRINK_PACE_MIN_FREE_DISK_BYTES`] free (64 MiB, above
/// the 50 MiB state size limit so any single state fits).
///
/// Without it a node whose state has filled its budget refuses every fresh PUT,
/// growing UPDATE and new code blob, its own client's included: eviction sheds
/// down to the budget, the gate refuses anything that would pass it, and nothing
/// evicts to make room for a refused write. With it the write lands and the next
/// eviction sheds the lowest-value copies instead. During a paced shrink it is
/// measured from current usage; it stays below [`SHRINK_PACE_MIN_STEP_BYTES`],
/// so the shrink still converges under a constant writer.
pub(crate) const WRITE_ADMISSION_HEADROOM_BYTES: u64 = 64 * 1024 * 1024;

// A paced shrink converges under a constant writer only while the admission
// headroom re-based at each recompute is smaller than the step shed per sweep,
// and the shed bytes have been deleted by then (see the admission comment in
// `recompute_effective_budget` for when deletion lags).
const _: () = assert!(WRITE_ADMISSION_HEADROOM_BYTES < SHRINK_PACE_MIN_STEP_BYTES);

// Any single state must fit in the headroom (#4868). With at least
// `SHRINK_PACE_MIN_FREE_DISK_BYTES` free, once the sweep's evictions have been
// reclaimed and on-disk usage is back within the disk budget, a full-state
// repair of a refused growth then fits, though other writes can still take the
// room first. A larger state limit or a smaller headroom would leave a contract
// whose growth can never be repaired on a node at its budget.
const _: () = assert!(crate::wasm_runtime::MAX_STATE_SIZE as u64 <= WRITE_ADMISSION_HEADROOM_BYTES);

/// The state budget to install this sweep: `target`, raised so that at most
/// one pace step of hosted state is shed per sweep when `target` is below what
/// the node holds.
///
/// Unpaced when the target already covers the hosted bytes (nothing to shed)
/// or when `pace` is false. Callers pace only a shrink a configured cap drives
/// ([`shrink_may_be_paced`]): a budget that dropped because free disk shrank
/// is shed at once, as before pacing existed.
pub(crate) fn paced_state_budget(target: u64, current_bytes: u64, pace: bool) -> u64 {
    if !pace || target >= current_bytes {
        return target;
    }
    let step = (current_bytes / SHRINK_PACE_DIVISOR).max(SHRINK_PACE_MIN_STEP_BYTES);
    target.max(current_bytes.saturating_sub(step))
}

/// The Tier-0 (unsubscribed) hosted-contract count ceiling to install this
/// sweep: `target`, raised so that at most `ceil(current_tier0_count / SHRINK_PACE_DIVISOR)`
/// (~3%) of the unsubscribed contracts are shed per sweep when a node holds
/// more than `target` (an upgrading node above `DEFAULT_MAX_TIER0_HOSTED_CONTRACTS`,
/// or a node whose subscriptions expired en masse).
///
/// Reuses [`SHRINK_PACE_DIVISOR`] (32) from #6729: a 30,000-contract node
/// steps down to 8,192 over ~42 sweeps (~42 minutes at the 60 s cadence),
/// lowest-value unsubscribed copies first. `div_ceil` guarantees at least one
/// contract of progress per sweep so the shrink always converges cleanly.
pub(crate) fn paced_tier0_count_cap(target: u64, current_tier0_count: u64) -> u64 {
    if target >= current_tier0_count {
        return target;
    }
    let step = current_tier0_count.div_ceil(SHRINK_PACE_DIVISOR);
    target.max(current_tier0_count.saturating_sub(step))
}

/// The state budget to install when a configured cap binds but the mount has
/// less than [`SHRINK_PACE_MIN_FREE_DISK_BYTES`] free: shed what the disk is
/// short of that floor, and at least one pace step, but not the whole excess
/// over the cap. A single low reading (a large download, an OS update) would
/// otherwise turn a paced shrink into a bulk shed of the remaining excess;
/// this way a dip costs at most one step plus the shortfall, and the shrink
/// stays paced while the disk keeps falling short.
pub(crate) fn short_disk_state_budget(target: u64, current_bytes: u64, available: u64) -> u64 {
    let shortfall = SHRINK_PACE_MIN_FREE_DISK_BYTES.saturating_sub(available);
    let step = (current_bytes / SHRINK_PACE_DIVISOR)
        .max(SHRINK_PACE_MIN_STEP_BYTES)
        .max(shortfall);
    target.max(current_bytes.saturating_sub(step))
}

/// The most that writes may bring disk use to: `base`, plus
/// [`WRITE_ADMISSION_HEADROOM_BYTES`] while the mount has room.
fn write_gate_bytes(base: u64, available: u64) -> u64 {
    if available >= SHRINK_PACE_MIN_FREE_DISK_BYTES {
        base.saturating_add(WRITE_ADMISSION_HEADROOM_BYTES)
    } else {
        base
    }
}

/// What compiled modules, code that no hosted contract uses, and a reserve take
/// off the disk budget. The rest is for state and the code of hosted contracts.
///
/// The reserve keeps room for writes while free disk is short and the write gate
/// is the budget itself ([`write_gate_bytes`]).
fn disk_used_beside_hosting(
    stats: &DiskUsageStats,
    known_code: u64,
    disk_budget: u64,
    keep_reserve: bool,
) -> u64 {
    let reserve = if keep_reserve {
        (disk_budget / SHRINK_PACE_DIVISOR).min(WRITE_ADMISSION_HEADROOM_BYTES)
    } else {
        0
    };
    stats
        .wasm_bytes
        .saturating_sub(known_code)
        .saturating_add(stats.compile_cache_bytes)
        .saturating_add(reserve)
}

/// Whether evicting contracts can bring disk use under the write gate.
///
/// It cannot if what stays by then reaches the gate on its own: the `kept` bytes
/// of hosted contracts, of the `held` ones now, code that no hosted contract uses,
/// and the part of the compile cache that is never pruned. `known_code` is the code
/// of hosted contracts, and that which awaits deletion.
fn eviction_makes_room(
    stats: &DiskUsageStats,
    known_code: u64,
    kept: u64,
    held: u64,
    disk_budget: u64,
    available: u64,
) -> bool {
    let stays = stats
        .wasm_bytes
        .saturating_sub(known_code)
        .saturating_add(
            stats
                .compile_cache_bytes
                .min(MIN_RUNTIME_COMPILE_CACHE_FLOOR_BYTES),
        )
        .saturating_add(kept);
    let available = available.saturating_add(held.saturating_sub(kept));
    stays < write_gate_bytes(disk_budget, available)
}

/// Whether a shrink of the state budget may be paced: only when a configured
/// cap (`max-hosting-disk` or `max-hosting-storage`) is what binds, and the
/// mount still has at least [`SHRINK_PACE_MIN_FREE_DISK_BYTES`] free. When the
/// percentage of free disk binds instead, the disk is what is short, and the
/// excess is shed at once.
pub(crate) fn shrink_may_be_paced(cap_binds: bool, available: u64) -> bool {
    cap_binds && available >= SHRINK_PACE_MIN_FREE_DISK_BYTES
}

/// [`HostingManager::startup_hold_target`] value meaning no hold is active.
const NO_STARTUP_HOLD: u64 = u64::MAX;

/// How long a restored set is kept whole after startup before any paced
/// shrink starts: one subscription lease. Tier comes only from live
/// subscriptions. At restart the only ones are the delegate subscriptions
/// restored for contracts this node hosts, which `contract::delegate_restore`
/// re-registers before the event loop runs (#6733). Without this grace the
/// shrink would rank every other contract the user was subscribed to as
/// unsubscribed, often with no recorded reads, and shed them among the first.
/// Within a lease, the user's client and downstream subscribers re-register.
///
/// It applies to every restored set, not only one above its configured cap:
/// a set below the cap can still be above the state budget once code and the
/// compile cache are subtracted from the disk cap. A write during the grace
/// still evicts at the held budget (one contract per write at most, ranked
/// by whatever subscriptions have re-registered so far); the grace defers the
/// bulk shed, not that.
///
/// One lease is a heuristic: a client that stays closed past it never
/// re-registers, and its contracts then rank as unsubscribed.
pub(crate) const STARTUP_SHRINK_GRACE: Duration = SUBSCRIPTION_LEASE_DURATION;

/// Startup guard for a paced shrink: when the state restored from storage
/// exceeds the configured budget (a desktop peer upgrading to the lower default
/// cap, or an operator lowering it), hold the budget at what was restored.
///
/// Without this, the first write before the first sweep tick runs the unified
/// eviction against the configured budget and sheds the whole excess at once,
/// which is exactly what [`paced_state_budget`] exists to prevent.
///
/// Returns the configured budget when it held, for
/// [`HostingManager::startup_hold_target`]: the next disk recompute takes over
/// and paces from there, and if none runs (sqlite builds, a tracker that never
/// seeds) the sweep paces back down to this target itself, so the hold always
/// ends.
fn hold_restored_state_until_paced<T: TimeSource>(cache: &mut HostingCache<T>) -> Option<u64> {
    let restored = cache.current_bytes();
    let configured = cache.budget_bytes();
    if restored <= configured {
        return None;
    }
    tracing::info!(
        restored_bytes = restored,
        configured_budget_bytes = configured,
        "Hosted state restored from storage exceeds the configured budget; \
         shedding the excess gradually, lowest-value contracts first"
    );
    cache.set_budget_bytes(restored);
    Some(configured)
}

/// Maximum Tier-0 count cap that runtime bulk subscription-drop holds may
/// install: `MAX_CACHED_INTEREST_HASHES_PER_PEER` (16,384). Startup restore
/// still holds whatever pre-upgrade set was on disk (e.g. 30,000), while
/// runtime holds cannot be inflated past the protocol digest cliff by
/// subscribe/unsubscribe churn.
const MAX_RUNTIME_TIER0_HOLD_CAP: u64 = super::interest::MAX_CACHED_INTEREST_HASHES_PER_PEER as u64;

/// Startup guard for a paced Tier-0 count shrink: when the contracts restored
/// from storage exceed `target_cap` (an upgrading node that held > 8,192
/// contracts before the Tier-0 bound existed), hold the installed count cap at
/// the restored count so the first write before the first sweep does not bulk-
/// shed the excess, and so subscriptions can re-register during
/// [`STARTUP_SHRINK_GRACE`].
fn hold_restored_tier0_count_until_paced<T: TimeSource>(
    cache: &mut HostingCache<T>,
    target_cap: u64,
) {
    let restored = cache.len() as u64;
    if restored <= target_cap {
        return;
    }
    tracing::info!(
        restored_contracts = restored,
        tier0_count_cap = target_cap,
        "Hosted contract count restored from storage exceeds the Tier-0 count bound; \
         shedding excess unsubscribed contracts gradually, lowest-value contracts first"
    );
    cache.set_tier0_count_cap(restored);
}

/// Sliding-window `max` filter that debounces downward disk-driven state-budget
/// drops while passing initial startup sizing and upward recoveries through
/// immediately.
///
/// Using `max(last N readings)` rather than a simple "consecutive drops"
/// counter prevents a slow background free-disk drift from priming the counter
/// so that a single transient dip triggers immediate bulk eviction.
#[derive(Debug, Default)]
struct DiskBudgetDebounce {
    window: Option<[u64; DISK_BUDGET_SHRINK_WINDOW]>,
    cursor: usize,
    installed: u64,
}

impl DiskBudgetDebounce {
    fn observe(&mut self, proposed: u64) -> u64 {
        match &mut self.window {
            None => {
                self.window = Some([proposed; DISK_BUDGET_SHRINK_WINDOW]);
                self.cursor = 0;
                self.installed = proposed;
                proposed
            }
            Some(w) => {
                if proposed >= self.installed {
                    *w = [proposed; DISK_BUDGET_SHRINK_WINDOW];
                    self.cursor = 0;
                    self.installed = proposed;
                    proposed
                } else {
                    w[self.cursor] = proposed;
                    self.cursor = (self.cursor + 1) % DISK_BUDGET_SHRINK_WINDOW;
                    let debounced = w
                        .iter()
                        .copied()
                        .max()
                        .unwrap_or(proposed)
                        .min(self.installed);
                    self.installed = debounced;
                    debounced
                }
            }
        }
    }

    fn peek_if_observed(&self, proposed: u64) -> u64 {
        let Some(mut w) = self.window else {
            return proposed;
        };
        if proposed >= self.installed {
            return proposed;
        }
        w[self.cursor] = proposed;
        w.iter()
            .copied()
            .max()
            .unwrap_or(proposed)
            .min(self.installed)
    }
}

/// Current cost-eviction eligibility by state-size bucket. Class order is
/// `[eligible_zero_demand, subscribed, recent_unsubscribed]`.
pub(crate) struct CostEligibilityStats {
    pub counts: [[u64; STATE_SIZE_BUCKET_COUNT]; 3],
    pub bytes: [[u64; STATE_SIZE_BUCKET_COUNT]; 3],
    /// Per cost axis × state-size bucket maxima for every attributed contract.
    pub max_attributed_rate: [[f64; STATE_SIZE_BUCKET_COUNT]; 3],
    /// Same maxima restricted to cost-eviction-eligible zero-demand contracts.
    pub max_eligible_rate: [[f64; STATE_SIZE_BUCKET_COUNT]; 3],
}
use tracing::{debug, info};

use super::interest::PeerKey;

// =============================================================================
// Constants
// =============================================================================

/// Renewal interval for subscriptions.
/// Clients should renew subscriptions at this interval to prevent expiry.
pub const SUBSCRIPTION_RENEWAL_INTERVAL: Duration = Duration::from_secs(120); // 2 minutes

/// Multiplier for lease duration relative to renewal interval.
/// Gives this many renewal attempts before subscription expires.
pub const LEASE_RENEWAL_MULTIPLIER: u32 = 4;

/// Subscription lease duration.
/// Subscriptions automatically expire after this duration unless renewed.
/// Computed as LEASE_RENEWAL_MULTIPLIER × SUBSCRIPTION_RENEWAL_INTERVAL.
pub const SUBSCRIPTION_LEASE_DURATION: Duration =
    Duration::from_secs(SUBSCRIPTION_RENEWAL_INTERVAL.as_secs() * LEASE_RENEWAL_MULTIPLIER as u64); // 8 minutes

/// Initial backoff duration for subscription retries.
const INITIAL_SUBSCRIPTION_BACKOFF: Duration = Duration::from_secs(15);

/// Maximum backoff duration for subscription retries.
///
/// Computed as 1/4 of SUBSCRIPTION_LEASE_DURATION so that a contract in
/// max-backoff always retries well before its subscription expires.
const MAX_SUBSCRIPTION_BACKOFF: Duration =
    Duration::from_secs(SUBSCRIPTION_LEASE_DURATION.as_secs() / 4); // 2 minutes

/// Maximum number of tracked subscription backoff entries.
const MAX_SUBSCRIPTION_BACKOFF_ENTRIES: usize = 4096;

/// Maximum number of downstream peer subscribers per contract.
/// Prevents network-level subscription amplification attacks.
const MAX_DOWNSTREAM_SUBSCRIBERS_PER_CONTRACT: usize = 512;

/// Maximum one-shot repair-fetch attempts for a phantom in-use contract
/// (`contract_in_use` via downstream subscribers, but NO stored state — the
/// #4612 transit-relay leak) before the phantom registration is dropped
/// rather than kept as a persistent stateless "host".
const MAX_PHANTOM_REPAIR_ATTEMPTS: u32 = 3;

/// Minimum spacing between repair-fetch attempts for the same phantom
/// contract. Derived from [`crate::config::OPERATION_TTL`] (the sub-op GET's
/// own per-attempt ceiling) so a retry is never issued while the previous
/// fire-and-forget fetch could still be in flight.
const PHANTOM_REPAIR_COOLDOWN: Duration = crate::config::OPERATION_TTL;

/// Absolute-age bound for the exhausted-phantom exemption (review Fix C /
/// ring.md "Cleanup Exemptions Must Be Bounded"). A phantom whose
/// downstream keeps renewing (so the Fix-6 downstream-expiry prune never fires)
/// but whose state stays unfetchable past this age is dropped, so it cannot be a
/// permanent GC blind spot + advertised dead-end. Four subscription leases (~32
/// min) is well past the 8-min lease — several renewal cycles of genuine
/// repair-fetch attempts must fail first. This drop is SAFE and NON-CYCLING
/// (unlike the original #4770 Drop): a re-registration goes through
/// `finalize_host_subscribe` (fetch-first), so if the state is still unfetchable
/// it registers NOTHING and the phantom cannot re-form.
const PHANTOM_ABSOLUTE_MAX_AGE: Duration =
    Duration::from_secs(SUBSCRIPTION_LEASE_DURATION.as_secs() * 4); // ~32 minutes

// =============================================================================
// Result Types
// =============================================================================

/// Per-contract repair-fetch attempt tracking for phantom in-use contracts.
/// See [`HostingManager::reconcile_phantom_in_use`].
#[derive(Debug, Clone, Copy)]
struct PhantomRepairEntry {
    attempts: u32,
    last_attempt: Instant,
    /// When this phantom was first observed (TimeSource). Drives the
    /// absolute-age drop (`PHANTOM_ABSOLUTE_MAX_AGE`, review Fix C) — an
    /// exhausted phantom whose downstream keeps renewing is dropped once its age
    /// exceeds the bound, so the exemption is time-bounded (ring.md).
    first_seen: Instant,
}

/// Action emitted by [`HostingManager::reconcile_phantom_in_use`] for one
/// phantom (in-use, stateless) contract. The driver in
/// `Ring::recover_orphaned_subscriptions` applies it: `Fetch` spawns a
/// fire-and-forget sub-op GET (`start_sub_op_get`); `Drop` removes the
/// downstream registration (via [`HostingManager::drop_phantom_downstream`]) and
/// collapses upstream.
///
/// The `Drop` variant here is NOT the #4770 cycling drop (that was neutralized in
/// step 10 §1c). It is the review-Fix-C absolute-age-bounded drop: it fires ONLY
/// after `PHANTOM_ABSOLUTE_MAX_AGE`, and it is non-cycling because a
/// re-registration must go through `finalize_host_subscribe` (fetch-first), which
/// registers NOTHING while the state stays unfetchable — so the phantom cannot
/// re-form. It re-satisfies the ring.md time-bounded-exemption rule that the
/// pure Fix-6 downstream-expiry prune leaves open when the downstream keeps
/// renewing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PhantomRepair {
    /// Launch a one-shot state repair fetch for the contract.
    Fetch(ContractKey),
    /// Repair attempts exhausted AND the phantom is older than
    /// `PHANTOM_ABSOLUTE_MAX_AGE` — drop the stale downstream registration.
    Drop(ContractKey),
}

/// Why this node is holding a contract it hosts, RIGHT NOW.
///
/// Not to be confused with `HostingCause` (`hosting/cache.rs`), which is the
/// other half of the same question and answers a different tense: `HostingCause`
/// is provenance AT ADMISSION, counted once at the branch that begins hosting
/// and never revised (`host_begin` in `router.rs`), while `HostingReason` is
/// current DEMAND, re-derived from live subscription state on every collection.
/// A contract admitted as `TransitGet` becomes `LocalClient` the moment a local
/// client subscribes; its `HostingCause` stays `TransitGet` forever. The two
/// deliberately overlap in one place only — [`HostingReason::Restored`] reads
/// the same "reloaded at startup" provenance `HostingCause::StartupRestore`
/// counts, because a restored contract genuinely has no current demand signal
/// to classify by.
///
/// This is a PARTITION, not a set of flags: the classifier in
/// [`HostingManager::hosted_by_reason`] evaluates the variants in declaration
/// order and assigns each hosted contract to the FIRST one that matches, so
/// the per-reason counts sum to the hosting-cache size and the per-reason
/// bytes sum to its used bytes. That is the whole point — the underlying
/// signals overlap (a contract can be locally accessed AND have downstream
/// subscribers), and an overlapping breakdown makes `sum by (reason)` lie.
///
/// Ordering is strongest-claim-first: a reason further down the list only
/// applies when every reason above it is absent. `LocalClient` outranks
/// `Downstream` for the same reason eviction does (`local_and_downstream_counts`
/// — this node's own user beats forwarded demand), and everything outranks
/// `Routed`, which is the residual "no demand signal at all" bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostingReason {
    /// A local client (WebSocket/HTTP) holds a subscription. This node's own
    /// user wants the contract.
    LocalClient,
    /// A downstream peer subscribes to us for this contract — we are a relay
    /// in someone else's update mesh.
    Downstream,
    /// We hold an unexpired network subscription but nothing local or
    /// downstream reads it: hosted on the network's behalf.
    Subscribed,
    /// No subscription of any kind, but a local client GET/PUT touched it
    /// RECENTLY (within `SUBSCRIPTION_LEASE_DURATION`). The read-only /
    /// PUT-only local-demand class (River UI containers and friends).
    ///
    /// Gated on recency, not on the sticky `local_client_access` flag, which is
    /// set once and never cleared: classifying on the flag would make this
    /// bucket monotonically absorb every contract a client ever touched over a
    /// node's uptime, and would disagree with the hosting policy — which
    /// consults `has_recent_local_client_access` (see `cache.rs`'s
    /// `local_client_access_age_gate_expires` for a test of the divergence).
    ///
    /// Reading this post-restart: `load_persisted_entry_with_demand` stamps
    /// `local_client_last_access = Some(now)` for every entry persisted with
    /// `local_client_access`, so for one `SUBSCRIPTION_LEASE_DURATION` after
    /// boot this bucket holds that whole cohort without any access having
    /// happened this run, and `restored` correspondingly under-reports. The
    /// partition stays sound and this agrees with the policy signal, but a
    /// spike here just after a restart is reloaded state rather than live
    /// client demand.
    LocalAccess,
    /// Was in use and no longer is (`abandoned_at`) — the eviction candidate
    /// pool. Distinguished from `Routed` because a rising `abandoned` count is
    /// churn, while a rising `routed` count is ordinary transit caching.
    Abandoned,
    /// Reloaded from persisted hosting metadata at startup and not read since
    /// (`!seeded_this_run && read_count == 0`), the
    /// `HostingCause::StartupRestore` cohort viewed from the demand side.
    ///
    /// Both halves are load-bearing. `seeded_this_run` is written at exactly
    /// two sites — the not-cached insert branch of `record_access` (true) and
    /// `load_persisted_entry_with_demand` (false) — and never by the
    /// existing-entry refresh branch. Classifying on it alone would make this
    /// bucket permanent for the process lifetime: since every node restarts,
    /// `restored` would absorb the whole persisted hosted set while `routed`
    /// only ever counted contracts admitted since boot, so live transit demand
    /// would read fleet-wide as bulk reload. `read_count` IS reset by the
    /// reload, so it supplies the "since" the name claims.
    ///
    /// Residual, deliberately left: `read_count` counts GET/SUBSCRIBE only, so
    /// a reloaded contract that is exclusively written to — a routed PUT with
    /// no subscriber and no local client — stays here. That is a far narrower
    /// case than the one above (which caught every restored contract serving
    /// any traffic at all), and the obvious write-side twin is not usable:
    /// `write_generation` is assigned from a caller-supplied snapshot on every
    /// refresh rather than counted, so `== 0` does not mean "unwritten".
    ///
    /// Separate from `Routed` because the restore path resets `abandoned_at`
    /// to `None` (`cache.rs::load_persisted_entry_with_demand`): without this
    /// bucket a restart silently empties `abandoned` into `routed`, and every
    /// restored contract would be reported as having "arrived through a routed
    /// GET/PUT", which is false. A bulk reload must not read as live demand.
    Restored,
    /// Residual: arrived through a routed GET/PUT and never acquired any
    /// demand signal.
    Routed,
}

impl HostingReason {
    /// Every variant, in classifier (and export) order.
    pub const ALL: [HostingReason; 7] = [
        HostingReason::LocalClient,
        HostingReason::Downstream,
        HostingReason::Subscribed,
        HostingReason::LocalAccess,
        HostingReason::Abandoned,
        HostingReason::Restored,
        HostingReason::Routed,
    ];

    /// Index into [`HostingReasonStats`]'s per-reason arrays.
    ///
    /// An exhaustive match rather than `self as usize`, because those arrays
    /// are sized by [`Self::ALL`] and `ALL` is hand-maintained. A new variant
    /// that nobody adds to `ALL` would leave the arrays one short while
    /// `self as usize` cheerfully produced the out-of-range index — and that
    /// index is read inside an OTel observable callback, where a panic kills
    /// the `PeriodicReader` thread and silently stops EVERY metric for the
    /// process lifetime. The compiler stops you here instead.
    ///
    /// **If you are adding a variant: add it to [`Self::ALL`] as well.** The
    /// const assertion below catches an `ALL` that is out of order or has a
    /// duplicate, but it cannot see a variant that was never listed.
    const fn index(self) -> usize {
        match self {
            HostingReason::LocalClient => 0,
            HostingReason::Downstream => 1,
            HostingReason::Subscribed => 2,
            HostingReason::LocalAccess => 3,
            HostingReason::Abandoned => 4,
            HostingReason::Restored => 5,
            HostingReason::Routed => 6,
        }
    }

    /// Stable attribute value. These strings are a metrics contract — a
    /// collector-side dashboard filters on them, so renaming one silently
    /// empties a panel. Add variants rather than repurposing these.
    pub fn as_str(self) -> &'static str {
        match self {
            HostingReason::LocalClient => "local_client",
            HostingReason::Downstream => "downstream",
            HostingReason::Subscribed => "subscribed",
            HostingReason::LocalAccess => "local_access",
            HostingReason::Abandoned => "abandoned",
            HostingReason::Restored => "restored",
            HostingReason::Routed => "routed",
        }
    }
}

/// `ALL` must be in index order, complete, and free of duplicates — every
/// element of the per-reason arrays is addressed through it.
const _: () = {
    let mut i = 0;
    while i < HostingReason::ALL.len() {
        assert!(
            HostingReason::ALL[i].index() == i,
            "HostingReason::ALL must list every variant exactly once, in index order"
        );
        i += 1;
    }
};

/// Hosted-contract count and state bytes per [`HostingReason`], indexed by
/// [`HostingReason::index`]. Both arrays partition the hosting cache (see
/// [`HostingReason`]), so `counts.iter().sum()` is the hosted-contract count
/// and `bytes.iter().sum()` is the cache's used bytes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HostingReasonStats {
    counts: [u64; HostingReason::ALL.len()],
    bytes: [u64; HostingReason::ALL.len()],
}

impl HostingReasonStats {
    /// Contracts held for `reason`.
    pub fn count(&self, reason: HostingReason) -> u64 {
        self.counts[reason.index()]
    }

    /// Contract state bytes held for `reason`.
    pub fn bytes(&self, reason: HostingReason) -> u64 {
        self.bytes[reason.index()]
    }
}

/// Result of adding a client subscription.
#[derive(Debug)]
pub struct AddClientSubscriptionResult {
    /// Whether this was the first client for this contract.
    pub is_first_client: bool,
    /// The registering request's claim on the subscription, or `None` when an
    /// earlier request already established it, so this one has nothing to undo
    /// if it fails. See [`LocalSubscribers::tentative`].
    pub(crate) attempt: Option<SubscribeAttemptId>,
}

/// One client request trying to establish a subscription. Never reused, so a
/// request that ends after its client unsubscribed and subscribed again cannot
/// undo the newer subscription.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SubscribeAttemptId(u64);

/// Outcome of an `add_downstream_subscriber` call. The variant
/// distinguishes "the peer was newly added" from "the peer was already
/// tracked and this call refreshed its lease timestamp".
///
/// Governance no longer reacts to these on a per-event basis: benefit
/// is a live snapshot read each reaper tick from
/// `downstream_subscriber_count`, so a renewal merely extends a lease
/// the snapshot already counts. The variant is retained because callers
/// still distinguish accept-vs-reject and new-vs-renewal for
/// subscription bookkeeping and telemetry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AddSubscriberOutcome {
    /// Peer is now tracked for this contract; was not before.
    NewAdd,
    /// Peer was already tracked; this call refreshed the lease
    /// timestamp.
    Renewal,
    /// Per-contract subscriber cap reached; this is a new peer that
    /// was rejected. Equivalent to the old `false` return.
    Rejected,
}

impl AddSubscriberOutcome {
    /// True when the peer is now tracked (either newly added or
    /// renewed). Preserves the pre-Sybil-fix `bool` semantics for
    /// callers that only care "was the registration accepted".
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn was_accepted(self) -> bool {
        matches!(self, Self::NewAdd | Self::Renewal)
    }
}

/// Most recently disconnected clients remembered by [`DisconnectedClients`].
/// Far more than the requests that can be in flight for clients that have just
/// gone; when it is full the oldest entry is forgotten.
const MAX_REMEMBERED_DISCONNECTED_CLIENTS: usize = 65_536;

/// Bounded FIFO set of client ids whose disconnect was swept.
#[derive(Default)]
struct DisconnectedClients {
    order: std::collections::VecDeque<crate::client_events::ClientId>,
    members: HashSet<crate::client_events::ClientId>,
}

impl DisconnectedClients {
    fn insert(&mut self, client_id: crate::client_events::ClientId) {
        if !self.members.insert(client_id) {
            return;
        }
        self.order.push_back(client_id);
        while self.order.len() > MAX_REMEMBERED_DISCONNECTED_CLIENTS {
            if let Some(oldest) = self.order.pop_front() {
                self.members.remove(&oldest);
            }
        }
    }
}

/// Result of removing all subscriptions for a disconnected client.
#[derive(Debug)]
pub struct ClientDisconnectResult {
    /// All contracts where this client had a subscription and whose full key
    /// could be resolved (for the upstream-teardown check).
    pub affected_contracts: Vec<ContractKey>,
    /// Contracts whose clients' interest refcount the client handed back as
    /// their last WebSocket client: the caller must release each exactly once
    /// (`InterestManager::remove_local_client`).
    pub released_interests: Vec<ContractKey>,
}

/// Result of removing one client's subscription to one contract.
#[derive(Debug)]
pub struct ClientUnsubscribeResult {
    /// Whether the client held a subscription to the contract.
    pub was_subscribed: bool,
    /// The contract's full key, when it was subscribed and the key could be
    /// resolved (for the upstream-teardown check).
    pub contract: Option<ContractKey>,
    /// The clients' interest refcount, when this client was the contract's
    /// last WebSocket client and it was held: the caller must release it
    /// exactly once.
    pub released_interest: Option<ContractKey>,
}

/// What [`HostingManager::remove_client_from_contracts`] removed.
struct ClientRemoval {
    removed: usize,
    affected_contracts: Vec<ContractKey>,
    released_interests: Vec<ContractKey>,
}

/// Result of subscribing to a contract.
#[derive(Debug)]
#[allow(dead_code)] // Fields available for future telemetry/diagnostics
pub struct SubscribeResult {
    /// Whether this is a new subscription (vs renewal).
    pub is_new: bool,
    /// When the subscription will expire.
    pub expires_at: Instant,
}

/// Result of a hosting-cache over-budget/expiry sweep
/// ([`HostingManager::sweep_expired_hosting`]).
#[derive(Debug, Default)]
pub struct HostingSweepResult {
    /// `(ContractKey, write_generation)` pairs the caller reclaims from disk.
    pub expired: Vec<(ContractKey, u64)>,
    /// Subscription state torn down for any still-in-use victim shed as a last
    /// resort, so the caller can replay the removals against the
    /// `InterestManager` (PR #4734 Fix 1). Empty in the common (zero-subscriber)
    /// sweep.
    pub evicted_in_use_teardown: Vec<EvictedInUseTeardown>,
}

/// Lease-tracked active subscription state.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SubscriptionLease {
    /// First successful subscribe — preserved across renewals so the
    /// dashboard can show continuous subscription duration.
    pub subscribed_since: Instant,
    /// When the lease expires unless renewed.
    pub expires_at: Instant,
    /// Most recent state update observed (for dashboard display).
    pub last_updated: Option<Instant>,
    /// The lease is PROVISIONAL: it was answered through the bootstrap-gateway
    /// fallback of an empty-ring node, and a gateway that does not hold us as
    /// a ring connection cannot register us as its downstream subscriber, so
    /// no UPDATE reaches us through it (#2524). `contracts_needing_renewal`
    /// renews a provisional lease early, through the ring (the renewal loop
    /// only runs with a ring connection), instead of waiting for it to near
    /// expiry.
    ///
    /// The mark persists until a genuine repair: a `Subscribed` from an
    /// upstream reached over the ring, or a root-satisfied renewal (a root has
    /// no upstream). It is deliberately NOT aged out: other paths keep the
    /// lease alive (`ring.subscribe` from a forwarded host-formation, on every
    /// downstream renewal), so an aged-out mark would leave a lease that never
    /// gets an UPDATE and never re-subscribes upstream. Its cost is bounded by
    /// cadence instead: see `provisional_attempted_at`. The mark does go with
    /// the lease if every retry fails until it expires (local hits no longer
    /// extend it); the contract is then due as an unleased one.
    pub provisional: bool,
    /// When the renewal loop last considered this provisional lease. A
    /// provisional lease is due early at most once per
    /// [`PROVISIONAL_RETRY_INTERVAL`], so an outcome that does not repair it
    /// (a failure, a reconcile-gate suppression, a local completion) cannot
    /// re-arm it on every tick. `None` = not yet considered: due at once.
    pub provisional_attempted_at: Option<Instant>,
}

/// How often the renewal loop retries an unrepaired provisional lease (see
/// [`SubscriptionLease::provisional`]). The first attempt is immediate; after
/// that the lease is due at most every 120 s, where an ordinary lease is due
/// about every 6 minutes (near expiry of its 8-minute lease), so an unrepaired
/// provisional lease costs up to ~3x an ordinary one until repaired. Set to
/// [`SUBSCRIPTION_RENEWAL_INTERVAL`], the nominal client renewal cadence: a
/// lease that gets no UPDATEs should retry well inside the ~6 minutes, and the
/// extra renewals are further bounded by the loop's per-tick cap and the
/// half-batch provisional cap.
pub(crate) const PROVISIONAL_RETRY_INTERVAL: Duration = SUBSCRIPTION_RENEWAL_INTERVAL;

/// Whether a provisional lease is due for its early renewal at `now`.
fn provisional_renewal_due(lease: &SubscriptionLease, now: Instant) -> bool {
    lease.provisional
        && lease
            .provisional_attempted_at
            .is_none_or(|at| now.saturating_duration_since(at) >= PROVISIONAL_RETRY_INTERVAL)
}

/// Public dashboard snapshot of one subscribed contract.
///
/// Durations are computed inside `HostingManager` so the dashboard does
/// not need to hold a `tokio::time::Instant` reference.
#[derive(Debug, Clone)]
pub struct SubscribedContractSnapshot {
    pub key: ContractKey,
    /// Seconds since the subscription was first established (preserved across renewals).
    pub subscribed_secs: u64,
    /// Seconds since the most recent observed state update, if any.
    pub last_updated_secs: Option<u64>,
    /// Whether this node is genuinely receiving updates for this contract —
    /// the real freshness signal ([`HostingManager::is_receiving_updates`]).
    /// `is_hosting` is NOT a freshness signal (a hosting-cache copy can go
    /// stale after its subscription lapses); only an active network/client
    /// subscription guarantees the cached state is kept current (PR #3699).
    pub is_receiving_updates: bool,
    /// Whether real demand pins this contract: a local client subscription or
    /// a registered downstream subscriber ([`HostingManager::contract_in_use`]).
    /// Distinguishes contracts held for actual demand from network-only
    /// subscriptions with no local/downstream reader.
    pub in_use: bool,
}

// =============================================================================
// HostingManager
// =============================================================================

/// The local subscribers of one contract: WebSocket clients, plus the number
/// of delegates on this node holding a subscription to it (#4669).
///
/// `len()` and `is_empty()` count BOTH, which is the point: a delegate is a
/// local client for demand purposes. Only the WebSocket half is addressable by
/// `ClientId`, because only it is removed by a client disconnect. The delegate
/// half is a count, not a set of keys: it is written only by
/// [`HostingManager::add_delegate_subscription`] and
/// [`HostingManager::remove_delegate_subscription`] (or its batch form
/// `remove_delegate_subscriptions`), which the delegate
/// interest hold calls when it is recorded and when it is released
/// (`contract::record_delegate_demand`), so the count always equals the number
/// of holds this node has outstanding for the contract.
#[derive(Debug, Default)]
pub(crate) struct LocalSubscribers {
    clients: HashSet<crate::client_events::ClientId>,
    delegates: usize,
    /// The one `InterestManager` local-client refcount held on behalf of
    /// `clients`, with the full key it was taken under (#6685).
    ///
    /// Client interest is held per CONTRACT, not per subscribe op: a completed
    /// client-style subscribe takes it only while a client is registered and it
    /// is not already held ([`HostingManager::take_client_interest`]), and the
    /// last client to leave hands it back for release. Counting it per op, as
    /// before, let a client that subscribed twice, unsubscribed before its op
    /// completed, or unsubscribed after a failed subscribe leak a refcount or
    /// release one it never took (another holder's). Delegate subscriptions
    /// take their own refcounts and are not covered here.
    client_interest: Option<ContractKey>,
    /// Clients in `clients` whose subscription no request has established yet,
    /// each with its requests still trying. The listener is registered before
    /// the request runs, so a client is here from its first registration until
    /// one request succeeds (the entry goes, and the subscription stays until
    /// the client ends it) or the last one fails (the subscription is removed,
    /// which frees its slots). An entry goes with its client, and holds one id
    /// per request in flight, so it needs no cap of its own.
    tentative: HashMap<crate::client_events::ClientId, Vec<SubscribeAttemptId>>,
}

impl LocalSubscribers {
    /// WebSocket clients plus delegates.
    pub(crate) fn len(&self) -> usize {
        self.clients.len() + self.delegates
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.clients.is_empty() && self.delegates == 0
    }
}

/// Why a node counts as receiving updates for a contract (see
/// [`HostingManager::receiving_updates_source`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReceivingUpdatesSource {
    /// Age of the live network subscription lease (since its first subscribe,
    /// preserved across renewals), or `None` when there is no live lease.
    pub lease_age: Option<Duration>,
    /// Time until the live lease expires unless renewed.
    pub lease_remaining: Option<Duration>,
    /// The live lease is provisional (empty-ring bootstrap-gateway answer).
    pub lease_provisional: bool,
    /// Local WebSocket clients subscribed to the contract.
    pub local_clients: usize,
    /// Local delegate subscriptions, counted as local demand (#4669).
    pub local_delegates: usize,
}

impl ReceivingUpdatesSource {
    pub(crate) fn is_receiving(&self) -> bool {
        self.lease_age.is_some() || self.local_clients + self.local_delegates > 0
    }

    /// Which condition fired: a network lease, local demand, both, or neither.
    pub(crate) fn label(&self) -> &'static str {
        match (
            self.lease_age.is_some(),
            self.local_clients + self.local_delegates > 0,
        ) {
            (true, true) => "lease_and_local_subscription",
            (true, false) => "subscription_lease",
            (false, true) => "local_subscription",
            (false, false) => "none",
        }
    }
}

/// Minimum interval between debounced redb `last_access_ms` metadata refreshes
/// on hot local-cache reads (`touch_hosting`, `mark_local_client_access`).
/// Keeps persisted idle age accurate across restarts without redb write
/// amplification on high-frequency local reads.
const METADATA_ACCESS_PERSIST_INTERVAL: Duration = Duration::from_secs(5 * 60);

/// Maximum number of per-contract `blake3` digests retained in
/// [`HostingManager::state_blake3_cache`]. Each entry is ~64 bytes (under 1 MiB
/// total at capacity) and covers far more contracts than any single node hosts.
pub(crate) const STATE_BLAKE3_CACHE_CAPACITY: usize = 8_192;

/// Opaque monotonic coherence token for [`HostingManager::state_blake3_cache`].
///
/// Pairs a contract's `state_generation` write counter with a monotonic
/// lifecycle epoch so distinct lifecycles (such as `gen 1 -> evict/forget ->
/// gen 0 -> re-PUT -> gen 1` or `gen 0 -> evict`) can never share a token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StateHashToken {
    write_gen: u64,
    epoch: u64,
}

/// Growth refusals counted by [`HostingManager::admit_state_update`] (#4868).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct RefusedGrowthCounts {
    /// Every refusal, hosted or not.
    pub total: u64,
    /// The refusals whose contract was in the hosting cache.
    pub hosted: u64,
}

/// What a remote peer wanted hosted here when there was no room for it.
#[derive(Clone, Copy)]
struct DeclinedRemoteDemand {
    /// State and parameters.
    size_bytes: u64,
    code: CodeHash,
    code_bytes: u64,
    at: Instant,
}

/// Contracts [`HostingManager::has_room_for_remote_host`] remembers the declined
/// size of.
const REMOTE_DEMAND_DECLINES_REMEMBERED: usize = 1024;

/// How long such a size is believed. A requester may have been told `Subscribed`
/// before the decline and comes back when its lease nears its end, so the memory
/// must outlast a lease. Not much longer: the size comes from a peer's reply
/// that was not validated, and must not turn subscribers away for long.
const REMOTE_DEMAND_DECLINE_MEMORY: Duration = Duration::from_secs(
    SUBSCRIPTION_LEASE_DURATION.as_secs() + SUBSCRIPTION_RENEWAL_INTERVAL.as_secs(),
);

/// Manages contract hosting and subscription state.
///
/// # Subscription Model
///
/// Subscriptions are lease-based with automatic expiry:
/// - `subscribe()` creates or renews a subscription with a lease
/// - Subscriptions expire after `SUBSCRIPTION_LEASE_DURATION` (8 minutes)
/// - Clients must call `renew_subscription()` every `SUBSCRIPTION_RENEWAL_INTERVAL` (2 minutes)
/// - Expired subscriptions are removed by `expire_stale_subscriptions()`
///
/// # Hosting Model
///
/// Contracts are hosted based on access patterns:
/// - GET, PUT, SUBSCRIBE operations add contracts to the hosting cache
/// - Contracts with client or active subscriptions get renewal
/// - Active subscriptions and client subscriptions prevent eviction
/// - TTL protects recently accessed contracts from premature eviction
pub(crate) struct HostingManager {
    /// Active subscriptions with lease state and dashboard telemetry.
    /// Holds the lease expiry plus enough history (subscribed_since,
    /// last_updated) for the local-peer dashboard to render this map
    /// directly without a parallel mirror.
    active_subscriptions: crate::util::DecisionDashMap<ContractKey, SubscriptionLease>,

    /// Contracts a LOCAL client is subscribed to: a WebSocket client, or a
    /// delegate running on this node (#4669). Ranks the contract in the local
    /// tier of the eviction order and makes it `contract_in_use`.
    ///
    /// A delegate counts here because it acts on the user's behalf, so its
    /// subscription is treated exactly like any other client's (Ian,
    /// 2026-10-11). Both kinds live in ONE map so every reader of local demand
    /// (`contract_in_use`, the eviction key, renewal, governance benefit, the
    /// in-use set) counts them identically by construction; a second map would
    /// have to be mirrored into each reader, and the next reader added would
    /// silently miss it.
    client_subscriptions: DashMap<ContractInstanceId, LocalSubscribers>,

    /// Source of [`SubscribeAttemptId`]s.
    next_subscribe_attempt: AtomicU64,

    /// Clients whose `Disconnect` has already been swept. A request from such a
    /// client can still be in flight (client requests run as independent
    /// tasks), and without this record it would register its subscription
    /// after the sweep and keep the slot forever (ANT-2026-VCHSBVO6).
    disconnected_clients: parking_lot::Mutex<DisconnectedClients>,

    /// Unified hosting cache with byte-budget demand-ordered eviction ("fuel
    /// gauge") and TTL protection. This is the single source of truth for which
    /// contracts we're hosting.
    ///
    /// The cache's clock is the same injectable [`DynTimeSource`] as
    /// `time_source` below, so subscription-lease time and cache-eviction TTL
    /// share one clock. Production installs `Arc<InstantTimeSrc>`; sims can
    /// inject a controllable clock (see `with_time_source`).
    hosting_cache: RwLock<HostingCache<DynTimeSource>>,

    /// Local-client GET hit-rate counters (#4642 A3 instrumentation). Driven by
    /// the actual serve-vs-forward DECISION in the client GET handler
    /// (`client_events`), not by cache membership: `local_get_serves` counts
    /// client GETs answered from local hosted state; `local_get_forwards` counts
    /// those routed to the network. The collector derives the hit-rate as
    /// `serves / (serves + forwards)`. Monotonic per-node scalars.
    local_get_serves: AtomicU64,
    local_get_forwards: AtomicU64,
    /// Relayed SUBSCRIBEs that registered no downstream subscriber, by cause
    /// (`UnadmittedCause`), at most one per request. Monotonic per-node
    /// scalars, visible in release builds.
    subscribe_unadmitted: [AtomicU64; crate::operations::subscribe::UnadmittedCause::COUNT],
    /// On-disk size of contracts recently declined under
    /// [`AdmissionPolicy::RemoteDemand`], and when. A relay asked to subscribe
    /// to one learns from it, before it answers, that it cannot host it.
    remote_demand_declines:
        parking_lot::Mutex<lru::LruCache<ContractInstanceId, DeclinedRemoteDemand>>,
    /// Subscription leases that expired while something still depended on them
    /// (#5564). Until the contract is re-subscribed its upstream sends it no
    /// UPDATEs. Monotonic per-node scalar.
    subscription_leases_lapsed: AtomicU64,
    /// Eligible renewals a tick left for the next one because its batch or
    /// its channel headroom ran out (#5564). Monotonic per-node scalar.
    subscription_renewals_deferred: AtomicU64,
    /// Local `UpdateNotification` delivery outcomes (#4681). PER-NODE, not
    /// process-global: the simulation harness runs many nodes as tasks inside
    /// ONE process, so a `static` counter here would report the aggregate
    /// across every simulated node and silently defeat the per-node rate signal
    /// these exist to give — in exactly the environment this class of bug is
    /// diagnosed in.
    notifications_dropped_channel_full: AtomicU64,
    notifications_dropped_channel_closed: AtomicU64,
    notifications_no_local_subscriber: AtomicU64,

    /// Downstream peers subscribed to contracts we host, with lease timestamps.
    /// Drives `should_unsubscribe_upstream()` decisions.
    ///
    /// Must be kept in sync with `InterestManager::interested_peers`
    /// (see `InterestManager` docs for the dual-tracking relationship).
    downstream_subscribers:
        crate::util::DecisionDashMap<ContractKey, crate::util::DecisionHashMap<PeerKey, Instant>>,

    /// Time source for downstream subscriber lease tracking.
    ///
    /// Injectable (see `with_time_source`): production uses
    /// `Arc<InstantTimeSrc>`; sims can inject a controllable clock so TTL /
    /// eviction is deterministic. Shared (same `Arc`) with `hosting_cache`.
    time_source: DynTimeSource,

    /// Contracts with subscription requests currently in-flight.
    pending_subscription_requests: crate::util::CompactDashSet<ContractKey>,

    /// Exponential backoff state for subscription retries.
    subscription_backoff: RwLock<TrackedBackoff<ContractKey>>,

    /// Storage reference for persisting/removing hosting metadata.
    /// Set after executor creation via `set_storage()`.
    #[cfg(feature = "redb")]
    storage: RwLock<Option<crate::contract::storages::Storage>>,
    #[cfg(all(feature = "sqlite", not(feature = "redb")))]
    storage: RwLock<Option<crate::contract::storages::Storage>>,

    /// Monotonic per-contract state-write generation counter.
    ///
    /// Bumped at every persistent state write in the executor
    /// (`state_store.store` / `state_store.update`). Captured atomically
    /// when an `EvictContract` is enqueued (`HostedContract.write_generation`,
    /// recorded under the hosting-cache write lock) and re-checked at
    /// deletion time in `RuntimePool::remove_contract`. If the captured
    /// generation no longer matches the current value, a state write
    /// occurred between eviction and deletion (e.g. a PUT/UPDATE
    /// re-hosted the contract) and the disk reclamation must be skipped
    /// — the freshly-PUT state would otherwise be deleted.
    ///
    /// See `RuntimePool::remove_contract` and `EvictContract` for the
    /// race this token closes (the driver-side `host_contract` re-mark
    /// of a freshly-PUT contract runs after `PutQuery.await` returns,
    /// so the existing `is_hosting_contract` check is not sufficient).
    /// Tracks `(write_generation, lifecycle_epoch)` per contract.
    ///
    /// `write_generation` starts at 1 on the first write and restarts at 1
    /// after `forget_state_generation` (preserving `EvictContract` and
    /// `test_state_generation_lifecycle` semantics). `lifecycle_epoch` is
    /// drawn from `next_state_lifecycle_epoch` on first insert and advanced on
    /// `invalidate_state_blake3` / `record_state_removed` so two lifecycles
    /// can never share a [`StateHashToken`].
    state_generation: DashMap<ContractKey, (u64, u64)>,

    /// Monotonic allocator for per-contract `lifecycle_epoch` values stored in
    /// `state_generation`. Starts at 1 so non-zero epochs never collide with
    /// initial `zero_gen_invalidation_epoch`.
    next_state_lifecycle_epoch: AtomicU64,

    /// Monotonic epoch stamped onto [`StateHashToken`] for contracts not yet
    /// present in `state_generation` (`write_gen == 0`, e.g. disk-loaded on
    /// restart or `MockRuntime` writes). Incremented on `forget_state_generation`
    /// and on `invalidate_state_blake3` for zero-gen contracts so a concurrent
    /// eviction or mock write invalidates any in-flight zero-gen hash without
    /// affecting live `write_gen >= 1` entries of unrelated contracts.
    zero_gen_invalidation_epoch: AtomicU64,

    /// Bounded O(1) LRU cache mapping `ContractInstanceId` -> `(StateHashToken, blake3_hash)`
    /// for committed contract states. Invalidated on every `bump_state_generation`,
    /// `forget_state_generation`, `record_state_removed`, and `invalidate_state_blake3`,
    /// and verified against the live [`StateHashToken`] under this mutex on both
    /// reads and writes so stale async hashes can never poison a newer write.
    ///
    /// Lock ordering: ALWAYS acquire `state_blake3_cache` BEFORE touching
    /// `state_generation` (never acquire `state_blake3_cache` while holding a
    /// `state_generation` DashMap shard guard), and NEVER acquire
    /// `hosting_cache`, subscription locks, or `disk_tracker` while holding
    /// `state_blake3_cache`.
    state_blake3_cache:
        parking_lot::Mutex<lru::LruCache<ContractInstanceId, (StateHashToken, [u8; 32])>>,

    /// Retry queue for contracts whose `EvictContract` could not be
    /// completed at the original eviction time. Maps contract key →
    /// `expected_generation` captured when the original `EvictContract`
    /// event was emitted.
    ///
    /// Two skip points add entries here (both close narrow disk-leak
    /// edge cases — see PR #4212 review round 7):
    ///
    /// 1. **Queue-full drop**: when the handler's control lane (#3333) or
    ///    the per-contract fair queue refuses an `EvictContract` event
    ///    (queue-full), the hosting-cache entry is already gone so no
    ///    later sweep would re-emit. The pending entry lets the periodic
    ///    sweep retry.
    /// 2. **In-use-then-subscriber-expires**: when
    ///    `RuntimePool::remove_contract` skips reclamation because
    ///    `contract_in_use` is true (a subscriber appeared between
    ///    eviction and processing), the contract is gone from the
    ///    hosting cache. When that subscriber later expires no cache
    ///    entry remains to emit another eviction — the pending entry
    ///    lets the periodic sweep retry once `contract_in_use`
    ///    becomes false.
    ///
    /// Entries are removed by `pending_reclamation_remove` after a
    /// successful disk reclamation. The map is monotonically draining
    /// under steady load — bounded by the contracts the node has ever
    /// stored. The pending entries are a *retry queue* for
    /// reclamation, NOT a *block* on reclamation, so they do not
    /// constitute an unbounded cleanup exemption (AGENTS.md cleanup
    /// rule): the on-disk state stays until the retry succeeds.
    ///
    /// Behind an `Arc` so the periodic sweep snapshot can iterate
    /// without re-entering the `HostingManager` borrow.
    pending_reclamation: std::sync::Arc<crate::util::DecisionDashMap<ContractKey, u64>>,

    /// Repair-fetch attempt tracking for phantom in-use contracts (#4612):
    /// contract is `contract_in_use` via downstream subscribers but holds NO
    /// stored state (the transit-relay leak). Keyed per contract with the
    /// attempt count and the time of the last attempt; entries are removed as
    /// soon as state appears (repair succeeded) or when the phantom is
    /// dropped after [`MAX_PHANTOM_REPAIR_ATTEMPTS`]. Level-triggered against
    /// the state store by [`Self::reconcile_phantom_in_use`], so the map is
    /// bounded by the number of concurrently-phantom contracts.
    phantom_repair: DashMap<ContractKey, PhantomRepairEntry>,

    /// Aggregate on-disk usage accounting (#4683): hosted state + WASM blobs +
    /// wasmtime compile cache. `None` until [`Self::configure_disk_tracker`]
    /// installs it with the node's real paths (done once at startup alongside
    /// `set_storage`, since `with_time_source` has no path access). Now drives
    /// both the eviction floor (`min(ram, disk)`, via
    /// [`Self::recompute_effective_budget`]) and the pre-write admission gate
    /// ([`Self::admit_state_write`]), wired in #4702. Behind an
    /// `RwLock` for the same late-binding reason as `storage`.
    disk_tracker: RwLock<Option<DiskUsageTracker>>,

    /// Configured state-storage upper cap (the resolved `max-hosting-disk`,
    /// per profile, or an explicit `--max-hosting-storage`).
    /// Preserved separately from the ceiling installed in the hosting cache, which
    /// [`Self::recompute_effective_budget`] lowers and raises with the disk.
    state_budget_cap_bytes: AtomicU64,

    /// Fraction of Freenet-reachable disk capacity (`used + free`) the disk
    /// budget is sized at (#4683). Defaults to
    /// [`cache::DEFAULT_HOSTING_DISK_PCT`]; overridden from config at startup via
    /// [`Self::configure_disk_budget`]. Stored as bits so it lives in an
    /// `AtomicU64` (the recompute reads it off the sweep task without a lock).
    disk_pct_bits: AtomicU64,

    /// Hard upper clamp (bytes) for the disk budget (#4683), the `--max-hosting-disk`
    /// override, resolved per profile by `ConfigArgs::build` and installed by
    /// [`Self::configure_disk_budget`]. [`cache::DEFAULT_MAX_HOSTING_DISK_BYTES`]
    /// only until then.
    max_hosting_disk_bytes: AtomicU64,

    /// Last aggregate disk budget computed by [`Self::recompute_effective_budget`]
    /// (#4683). The dashboard reads this.
    disk_budget_bytes: AtomicU64,

    /// Ceiling the pre-write admission gates (state writes, growing UPDATEs,
    /// new code blobs) check against (admission live since #4702). The disk
    /// budget plus [`WRITE_ADMISSION_HEADROOM_BYTES`] while the mount has room,
    /// measured from current usage during a paced shrink; the disk budget
    /// itself when free disk is short.
    write_admission_budget_bytes: AtomicU64,
    /// Growing UPDATEs and re-PUT merges refused by
    /// [`Self::admit_state_update`] (#4868) whose contract was in the hosting
    /// cache when refused: copies this node serves, so the ones that can go
    /// stale. Repeats included. Nothing else acts on a refusal: this count is
    /// how an operator sees a node whose copies cannot take their next UPDATE
    /// or heal. New-contract PUTs refused by [`Self::admit_state_write`] are
    /// not counted here.
    refused_growth_hosted: AtomicU64,
    /// The same refusals for contracts that were not in the hosting cache.
    /// Kept disjoint from [`Self::refused_growth_hosted`], each refusal
    /// bumping exactly one, so every exported series reads one monotonic
    /// atomic and the total (their sum) can never read below the hosted part.
    refused_growth_unhosted: AtomicU64,

    /// Target hard ceiling on unsubscribed (Tier 0) hosted contracts
    /// ([`DEFAULT_MAX_TIER0_HOSTED_CONTRACTS`] = 8,192 in production).
    /// Stored separately from `hosting_cache.tier0_count_cap` so an over-bound
    /// node can hold its restored count through [`STARTUP_SHRINK_GRACE`] and
    /// pace down toward this target one [`SHRINK_PACE_DIVISOR`] step per sweep.
    tier0_count_cap: AtomicU64,

    /// Budget the startup hold ([`hold_restored_state_until_paced`]) deferred,
    /// or [`NO_STARTUP_HOLD`] when no hold is active (not 0: a configured
    /// budget of 0 is a real target). Cleared by the first disk recompute;
    /// until then the sweep paces the budget back down to it.
    startup_hold_target: AtomicU64,

    /// End of the startup grace ([`STARTUP_SHRINK_GRACE`]): until then a paced
    /// shrink of a restored set sheds nothing, so subscriptions can re-register
    /// before the shrink ranks contracts. `None` when no hold started.
    startup_grace_until: parking_lot::Mutex<Option<tokio::time::Instant>>,

    /// Sliding-window downward debounce for the disk-derived state eviction
    /// budget so transient host free-disk dips do not immediately bulk-evict
    /// hosted contracts.
    disk_budget_debounce: parking_lot::Mutex<DiskBudgetDebounce>,
    /// Whether a disk write was refused since the last budget recompute. The
    /// compile cache is then pruned to make room (#5652).
    write_refused: AtomicBool,

    /// Bounded in-memory collector for per-contract eviction observations and
    /// forwarded-GET outcome observations (#6636).
    observations: parking_lot::Mutex<HostingObservations>,

    /// Independent lock for the monotone PAV `P_alt(d)` estimator (#6636).
    /// Keeping `alt_retrievability` separate from `hosting_cache` avoids taking
    /// `hosting_cache.write()` on every unhosted forwarded GET and prevents
    /// stale-snapshot overwrites across concurrent GET relays.
    alt_retrievability: RwLock<estimators::AltRetrievabilityEstimator>,

    /// Bounds how many samples each requesting host adds to
    /// `alt_retrievability`.
    outcome_sample_limiter: super::resync_rate_limit::TokenBucketLimiter<RequestSource>,
}

impl HostingManager {
    /// Construct a `HostingManager` on the production wall-clock time source
    /// ([`InstantTimeSrc`]). Equivalent to
    /// `with_time_source(budget_bytes, Arc::new(InstantTimeSrc::new()))`.
    pub fn new(budget_bytes: u64) -> Self {
        Self::with_time_source(budget_bytes, std::sync::Arc::new(InstantTimeSrc::new()))
    }

    /// Construct a `HostingManager` on an explicit, injectable time source.
    ///
    /// Production calls [`new`](Self::new) (wall clock). Simulation tests inject
    /// a controllable clock (e.g. `SharedMockTimeSource`) so subscription-lease
    /// expiry and hosting-cache TTL/eviction advance deterministically under
    /// test control rather than wall time. The same `Arc` drives both the
    /// downstream-lease clock and the cache clock.
    pub fn with_time_source(budget_bytes: u64, time_source: DynTimeSource) -> Self {
        let outcome_sample_limiter =
            request_source::new_outcome_sample_limiter(time_source.clone());
        let backoff_config =
            ExponentialBackoff::new(INITIAL_SUBSCRIPTION_BACKOFF, MAX_SUBSCRIPTION_BACKOFF);
        Self {
            active_subscriptions: crate::util::decision_dashmap_with_shards(
                crate::util::HOT_DASHMAP_SHARDS,
            ),
            client_subscriptions: crate::util::compact_dashmap(),
            next_subscribe_attempt: AtomicU64::new(0),
            disconnected_clients: Default::default(),
            hosting_cache: RwLock::new(HostingCache::new(budget_bytes, time_source.clone())),
            local_get_serves: AtomicU64::new(0),
            local_get_forwards: AtomicU64::new(0),
            subscribe_unadmitted: [const { AtomicU64::new(0) };
                crate::operations::subscribe::UnadmittedCause::COUNT],
            remote_demand_declines: parking_lot::Mutex::new(lru::LruCache::sparse(
                const {
                    match std::num::NonZeroUsize::new(REMOTE_DEMAND_DECLINES_REMEMBERED) {
                        Some(n) => n,
                        None => panic!("REMOTE_DEMAND_DECLINES_REMEMBERED must be non-zero"),
                    }
                },
            )),
            subscription_leases_lapsed: AtomicU64::new(0),
            subscription_renewals_deferred: AtomicU64::new(0),
            notifications_dropped_channel_full: AtomicU64::new(0),
            notifications_dropped_channel_closed: AtomicU64::new(0),
            notifications_no_local_subscriber: AtomicU64::new(0),
            downstream_subscribers: crate::util::decision_dashmap_with_shards(
                crate::util::HOT_DASHMAP_SHARDS,
            ),
            time_source,
            pending_subscription_requests: crate::util::CompactDashSet::new(),
            subscription_backoff: RwLock::new(TrackedBackoff::new(
                backoff_config,
                MAX_SUBSCRIPTION_BACKOFF_ENTRIES,
            )),
            storage: RwLock::new(None),
            state_generation: crate::util::compact_dashmap_with_shards(
                crate::util::HOT_DASHMAP_SHARDS,
            ),
            next_state_lifecycle_epoch: AtomicU64::new(1),
            zero_gen_invalidation_epoch: AtomicU64::new(0),
            state_blake3_cache: parking_lot::Mutex::new(lru::LruCache::sparse(
                const {
                    match std::num::NonZeroUsize::new(STATE_BLAKE3_CACHE_CAPACITY) {
                        Some(n) => n,
                        None => panic!("STATE_BLAKE3_CACHE_CAPACITY must be non-zero"),
                    }
                },
            )),
            pending_reclamation: std::sync::Arc::new(crate::util::compact_decision_dashmap()),
            phantom_repair: crate::util::compact_dashmap(),
            disk_tracker: RwLock::new(None),
            state_budget_cap_bytes: AtomicU64::new(budget_bytes),
            disk_pct_bits: AtomicU64::new(DEFAULT_HOSTING_DISK_PCT.to_bits()),
            max_hosting_disk_bytes: AtomicU64::new(DEFAULT_MAX_HOSTING_DISK_BYTES),
            disk_budget_bytes: AtomicU64::new(u64::MAX),
            write_admission_budget_bytes: AtomicU64::new(u64::MAX),
            refused_growth_hosted: AtomicU64::new(0),
            refused_growth_unhosted: AtomicU64::new(0),
            tier0_count_cap: AtomicU64::new(DEFAULT_MAX_TIER0_HOSTED_CONTRACTS),
            startup_hold_target: AtomicU64::new(NO_STARTUP_HOLD),
            startup_grace_until: parking_lot::Mutex::new(None),
            disk_budget_debounce: parking_lot::Mutex::new(DiskBudgetDebounce::default()),
            write_refused: AtomicBool::new(false),
            observations: parking_lot::Mutex::new(HostingObservations::new()),
            alt_retrievability: RwLock::new(estimators::AltRetrievabilityEstimator::new()),
            outcome_sample_limiter,
        }
    }

    // =========================================================================
    // State-Write Generation Token
    // =========================================================================

    /// Atomically increment the state-write generation for `key` and return
    /// the new value. Called by the executor after every successful state
    /// write (`state_store.store` / `state_store.update`) — see the chokepoint
    /// comment in `Executor::commit_state_update` and the per-call-site
    /// callouts in `contract/executor/runtime.rs`.
    pub(crate) fn bump_state_generation(&self, key: &ContractKey) -> u64 {
        use dashmap::mapref::entry::Entry;
        let mut cache = self.state_blake3_cache.lock();
        let next = match self.state_generation.entry(*key) {
            Entry::Occupied(mut e) => {
                let next = e.get().0.saturating_add(1);
                e.get_mut().0 = next;
                next
            }
            Entry::Vacant(e) => {
                let epoch = self
                    .next_state_lifecycle_epoch
                    .fetch_add(1, Ordering::AcqRel);
                e.insert((1, epoch));
                1
            }
        };
        cache.pop(key.id());
        next
    }

    /// Read the current state-write generation for `key` (0 if never written).
    pub(crate) fn state_generation(&self, key: &ContractKey) -> u64 {
        self.state_generation
            .get(key)
            .map(|v| v.value().0)
            .unwrap_or(0)
    }

    /// Capture the current monotonic [`StateHashToken`] for `key`.
    pub(crate) fn state_hash_token(&self, key: &ContractKey) -> StateHashToken {
        match self.state_generation.get(key) {
            Some(v) => StateHashToken {
                write_gen: v.value().0,
                epoch: v.value().1,
            },
            None => StateHashToken {
                write_gen: 0,
                epoch: self.zero_gen_invalidation_epoch.load(Ordering::Acquire),
            },
        }
    }

    /// Remove the generation entry for `key`. Called after a successful disk
    /// reclamation so the map does not grow unbounded.
    pub(crate) fn forget_state_generation(&self, key: &ContractKey) {
        let mut cache = self.state_blake3_cache.lock();
        self.state_generation.remove(key);
        self.zero_gen_invalidation_epoch
            .fetch_add(1, Ordering::AcqRel);
        cache.pop(key.id());
    }

    /// Look up the cached 256-bit `blake3` digest for `key` if it matches the
    /// current [`StateHashToken`]. Drops and ignores any stale entry.
    pub(crate) fn cached_state_blake3(&self, key: &ContractKey) -> Option<[u8; 32]> {
        let mut cache = self.state_blake3_cache.lock();
        let live_token = self.state_hash_token(key);
        let entry = cache.get(key.id()).copied()?;
        if entry.0 == live_token {
            Some(entry.1)
        } else {
            cache.pop(key.id());
            None
        }
    }

    /// Look up the cached 256-bit `blake3` digest for `key` only if both the
    /// live [`StateHashToken`] and the cached entry match `expected_token`.
    pub(crate) fn cached_state_blake3_for_token(
        &self,
        key: &ContractKey,
        expected_token: StateHashToken,
    ) -> Option<[u8; 32]> {
        let mut cache = self.state_blake3_cache.lock();
        let live_token = self.state_hash_token(key);
        if live_token != expected_token {
            return None;
        }
        let entry = cache.get(key.id()).copied()?;
        if entry.0 == expected_token {
            Some(entry.1)
        } else {
            cache.pop(key.id());
            None
        }
    }

    /// Insert a `blake3` digest for `key` captured at `expected_token`.
    ///
    /// No-op if the contract is no longer hosted or in use, or if a concurrent
    /// state write, eviction, or invalidation moved [`StateHashToken`] past
    /// `expected_token`.
    pub(crate) fn cache_state_blake3(
        &self,
        key: &ContractKey,
        expected_token: StateHashToken,
        hash: [u8; 32],
    ) {
        // Check hosting/in-use before taking `state_blake3_cache` so we preserve
        // strict lock ordering (never nest hosting/subscription locks inside it).
        if !self.is_hosting_contract(key) && !self.contract_in_use(key) {
            return;
        }
        let mut cache = self.state_blake3_cache.lock();
        if self.state_hash_token(key) == expected_token {
            cache.put(*key.id(), (expected_token, hash));
        }
    }

    /// Remove any cached `blake3` digest for `key` and advance its hash-cache
    /// epoch (without mutating `write_gen`), preventing any in-flight async hash
    /// captured before this invalidation from populating the cache afterward.
    pub(crate) fn invalidate_state_blake3(&self, key: &ContractKey) {
        let mut cache = self.state_blake3_cache.lock();
        if let Some(mut entry) = self.state_generation.get_mut(key) {
            entry.value_mut().1 = self
                .next_state_lifecycle_epoch
                .fetch_add(1, Ordering::AcqRel);
        } else {
            self.zero_gen_invalidation_epoch
                .fetch_add(1, Ordering::AcqRel);
        }
        cache.pop(key.id());
    }

    /// Update the hosting-cache snapshot of `key`'s state-write generation
    /// to `new_gen`. Paired with `bump_state_generation` at every state-write
    /// chokepoint (the executor's PUT/UPDATE paths) so a
    /// later eviction's snapshot reflects the current generation and the
    /// deletion-time guard in `RuntimePool::remove_contract` does not
    /// permanently skip reclamation after an UPDATE-then-evict. No-op when
    /// the entry is not currently cached. See
    /// `HostingCache::refresh_entry_generation`.
    #[cfg(test)]
    pub(crate) fn refresh_cache_generation(&self, key: &ContractKey, new_gen: u64) {
        self.hosting_cache
            .write()
            .refresh_entry_generation(key, new_gen);
    }

    /// Refresh both the write generation and the size of `key`'s hosting-cache
    /// entry under ONE write lock, so a concurrent reader never sees the new
    /// generation with the old size. See `refresh_cache_generation` and
    /// `refresh_cache_size`.
    pub(crate) fn refresh_cache_after_write(
        &self,
        key: &ContractKey,
        new_gen: u64,
        size_bytes: u64,
    ) {
        // State plus parameters (see `params_size`); read before taking the
        // cache lock so the tracker lock never nests inside it.
        let cost_bytes = size_bytes.saturating_add(self.params_size(key));
        let mut cache = self.hosting_cache.write();
        cache.refresh_entry_generation(key, new_gen);
        cache.refresh_entry_size(key, cost_bytes);
    }

    /// Update the hosting-cache size of `key` to the state size just written.
    /// Paired with `refresh_cache_generation` at every state-write chokepoint
    /// so a contract that grows (or shrinks) through UPDATE is charged to the
    /// hosting budget what is actually stored, not its PUT/GET-time size.
    /// Byte accounting only: no recency stamp, and nothing is evicted here.
    /// No-op when the entry is not currently cached. See
    /// `HostingCache::refresh_entry_size`.
    #[cfg(test)]
    pub(crate) fn refresh_cache_size(&self, key: &ContractKey, size_bytes: u64) {
        self.hosting_cache
            .write()
            .refresh_entry_size(key, size_bytes);
    }

    /// Set the storage reference for persisting hosting metadata.
    /// Must be called after executor creation.
    pub fn set_storage(&self, storage: crate::contract::storages::Storage) {
        *self.storage.write() = Some(storage);
    }

    /// Drop the storage reference so its redb `Database` clone is released.
    /// Called on node shutdown to help free the on-disk file lock (issue #4401).
    pub(crate) fn clear_storage(&self) {
        *self.storage.write() = None;
    }

    // =========================================================================
    // Disk-usage accounting (#4683)
    // =========================================================================

    /// Install the aggregate disk-usage tracker with the node's real paths.
    /// Called once at startup (alongside `set_storage`), since `with_time_source`
    /// has no path access. The tracker starts unseeded; see
    /// [`Self::seed_disk_tracker_if_absent`].
    pub(crate) fn configure_disk_tracker(&self, paths: HostingDiskPaths) {
        *self.disk_tracker.write() = Some(DiskUsageTracker::new(paths));
    }

    /// Install the operator-configured disk-budget sizing knobs (#4683): the
    /// fraction of Freenet-reachable disk capacity and the hard cap. Called once
    /// at startup alongside [`Self::configure_disk_tracker`] (the config is only
    /// reachable there). If never called, the defaults set in the ctor apply.
    pub(crate) fn configure_disk_budget(&self, disk_pct: f64, max_hosting_disk: u64) {
        self.disk_pct_bits
            .store(disk_pct.to_bits(), Ordering::Relaxed);
        self.max_hosting_disk_bytes
            .store(max_hosting_disk, Ordering::Relaxed);
    }

    /// Reclaim oldest-used wasmtime compile-cache artifacts BEFORE a sustained
    /// disk-budget drop squeezes hosted contract state or wedges pre-write
    /// disk admission (#6636 tight-disk follow-up).
    ///
    /// Runs inside `offload_blocking` on the periodic maintenance tick. Only
    /// prunes when:
    /// 1. The disk tracker is seeded and `compile_cache_bytes` exceeds
    ///    [`MIN_RUNTIME_COMPILE_CACHE_FLOOR_BYTES`] (32 MiB);
    /// 2. The disk ceiling (not an explicit smaller `--max-hosting-storage`)
    ///    is what constrains the state budget;
    /// 3. The downward shrink is confirmed by the `DiskBudgetDebounce` window
    ///    (note: the initial post-startup tick with `window == None` is
    ///    un-debounced, matching `recompute_effective_budget`) AND either:
    ///    - state squeeze: `projected_debounced < target_state` (existing
    ///      hosted state up to `configured_state_cap` would be evicted), OR
    ///    - admission wedge: `projected_debounced <= raw_effective`, and
    ///      either `stats.total_bytes >= admission_budget` (the disk budget,
    ///      plus [`WRITE_ADMISSION_HEADROOM_BYTES`] while the mount has room)
    ///      or a write was refused since the last recompute (#5652). This
    ///      includes `current_state <= 16 MiB` with `raw_state_ceiling` at
    ///      `MIN_STATE_DISK_FLOOR_BYTES`.
    ///
    /// Targets `min(compile_cache - (shortfall + headroom), disk_budget / 4)`
    /// strictly floored at `MIN_RUNTIME_COMPILE_CACHE_FLOOR_BYTES` (32 MiB),
    /// matching `#5328`'s startup 1/4 disk-budget allowance.
    ///
    /// Lock ordering: reads `disk_tracker` and drops it BEFORE taking
    /// `hosting_cache.read()` or `disk_budget_debounce.lock()`, then re-acquires
    /// `disk_tracker.read()` only for the prune itself.
    pub(crate) fn reclaim_compile_cache_before_budget_shrink(
        &self,
        available: u64,
    ) -> CompileCachePruneOutcome {
        // Wall-clock `SystemTime::now()` is intentional here because the age
        // guards compare against real filesystem mtimes on disk (not a
        // simulated `TimeSource`); `_at` provides the deterministic test seam.
        self.reclaim_compile_cache_before_budget_shrink_at(available, std::time::SystemTime::now())
    }

    pub(crate) fn reclaim_compile_cache_before_budget_shrink_at(
        &self,
        available: u64,
        now: std::time::SystemTime,
    ) -> CompileCachePruneOutcome {
        // Snapshot disk stats and drop `disk_tracker.read()` before taking any
        // other lock so lock ordering stays strictly flat and matches
        // `recompute_effective_budget`.
        let stats = {
            let guard = self.disk_tracker.read();
            let Some(tracker) = guard.as_ref() else {
                return CompileCachePruneOutcome::default();
            };
            if !tracker.is_seeded() {
                return CompileCachePruneOutcome::default();
            }
            tracker.stats()
        };
        if stats.compile_cache_bytes <= MIN_RUNTIME_COMPILE_CACHE_FLOOR_BYTES {
            return CompileCachePruneOutcome::default();
        }

        let pct = f64::from_bits(self.disk_pct_bits.load(Ordering::Relaxed));
        let cap = self.max_hosting_disk_bytes.load(Ordering::Relaxed);
        let configured_state_cap = self.state_budget_cap_bytes.load(Ordering::Relaxed);
        let disk_budget = disk_budget_for_clamped(
            stats.total_bytes,
            available,
            pct,
            MIN_DEFAULT_HOSTING_BUDGET_BYTES,
            cap,
        );
        let (hosted_state, hosted_code, unhosted_code) = {
            let cache = self.hosting_cache.read();
            (
                cache.current_bytes(),
                cache.code_bytes(),
                cache.unhosted_code_bytes(),
            )
        };
        let beside_hosting = disk_used_beside_hosting(
            &stats,
            hosted_code.saturating_add(unhosted_code),
            disk_budget,
            self.keeps_write_reserve(available),
        );
        let unfloored_ceiling = disk_budget.saturating_sub(beside_hosting);
        let floor = cache::MIN_STATE_DISK_FLOOR_BYTES.min(disk_budget);

        // If an explicit operator `--max-hosting-storage` cap is smaller than
        // the unfloored disk headroom, pruning the compile cache cannot raise
        // `effective` or relieve disk admission. Using the unfloored headroom
        // ensures even `--max-hosting-storage <= 16 MiB` still unwedges
        // `admit_state_write` when `non_state_disk >= disk_budget`.
        if unfloored_ceiling >= configured_state_cap.saturating_add(hosted_code) {
            return CompileCachePruneOutcome::default();
        }

        let raw_effective = unfloored_ceiling.max(floor);
        let current_state = hosted_state.max(stats.state_bytes);
        // Never prune compile cache to defend hosted state above an explicit
        // smaller `--max-hosting-storage` cap (that state will be shed anyway).
        let target_held = current_state
            .min(configured_state_cap)
            .saturating_add(hosted_code);
        let projected_debounced = self
            .disk_budget_debounce
            .lock()
            .peek_if_observed(raw_effective);

        let confirmed_state_squeeze = projected_debounced < target_held;
        let admission_budget = if available >= SHRINK_PACE_MIN_FREE_DISK_BYTES {
            disk_budget.saturating_add(WRITE_ADMISSION_HEADROOM_BYTES)
        } else {
            disk_budget
        };
        // A refused write is a wedge even below the gate: the write that does
        // not fit may be the only one arriving (#5652).
        let confirmed_admission_wedge = (stats.total_bytes >= admission_budget
            || self.write_refused.load(Ordering::Relaxed))
            && projected_debounced <= raw_effective;
        if !confirmed_state_squeeze && !confirmed_admission_wedge {
            return CompileCachePruneOutcome::default();
        }

        // Compute target compile-cache size: free enough for `target_held`
        // plus hysteresis headroom, and also bring the cache within #5328's
        // `disk_budget / 4` allowance so a reloadable cache cannot starve new
        // hosting admission on a tight disk, strictly floored at 32 MiB.
        let required_total = target_held.saturating_add(beside_hosting);
        let shortfall = required_total.saturating_sub(disk_budget);
        let state_relief_target = stats
            .compile_cache_bytes
            .saturating_sub(shortfall.saturating_add(COMPILE_CACHE_PRUNE_HEADROOM_BYTES));
        let quarter_allowance =
            disk_budget / crate::wasm_runtime::CONFIGURED_DISK_BUDGET_ALLOWANCE_DIVISOR;
        let target_compile_cache = state_relief_target
            .min(quarter_allowance)
            .max(MIN_RUNTIME_COMPILE_CACHE_FLOOR_BYTES);
        if stats.compile_cache_bytes <= target_compile_cache {
            return CompileCachePruneOutcome::default();
        }

        let (outcome, new_compile_cache_bytes) = {
            let guard = self.disk_tracker.read();
            let Some(tracker) = guard.as_ref() else {
                return CompileCachePruneOutcome::default();
            };
            let outcome = tracker.prune_compile_cache_to(
                target_compile_cache,
                MIN_RUNTIME_COMPILE_CACHE_FLOOR_BYTES,
                COMPILE_CACHE_PRUNE_MIN_AGE,
                now,
            );
            (outcome, tracker.stats().compile_cache_bytes)
        };
        if outcome.bytes_freed > 0 {
            tracing::info!(
                files_removed = outcome.files_removed,
                bytes_freed = outcome.bytes_freed,
                skipped_recent = outcome.skipped_recent,
                target_compile_cache_bytes = target_compile_cache,
                new_compile_cache_bytes,
                disk_budget_bytes = disk_budget,
                "Reclaimed wasmtime compile cache under sustained tight disk before shrinking state budget"
            );
        }
        outcome
    }

    /// Recompute the ceilings for hosted contracts, state and code, from the disk
    /// budget and install them (#4683, #5652, #6636). Returns the part left for
    /// state.
    ///
    /// Updates the disk budget and the pre-write admission ceiling
    /// (`write_admission_budget_bytes`: the budget plus
    /// [`WRITE_ADMISSION_HEADROOM_BYTES`] while the mount has room, see the
    /// body) immediately on every tick so a filling disk stops accepting new
    /// growth right away,
    /// while debouncing downward drops of the eviction ceiling across
    /// [`DISK_BUDGET_SHRINK_WINDOW`] consecutive readings (3 ticks / ~3 min) so
    /// transient host free-disk dips do not bulk-evict hosted contracts. Initial
    /// post-seed sizing and upward recoveries apply immediately.
    pub(crate) fn recompute_effective_budget(&self, available: u64) -> Option<u64> {
        let stats = self.disk_usage_stats()?;
        let used = stats.total_bytes;
        self.write_refused.store(false, Ordering::Relaxed);
        let pct = f64::from_bits(self.disk_pct_bits.load(Ordering::Relaxed));
        let cap = self.max_hosting_disk_bytes.load(Ordering::Relaxed);
        let configured_state_cap = self.state_budget_cap_bytes.load(Ordering::Relaxed);
        let disk_budget =
            disk_budget_for_clamped(used, available, pct, MIN_DEFAULT_HOSTING_BUDGET_BYTES, cap);
        let (hosted_code, unhosted_code, own_floor) = {
            let cache = self.hosting_cache.read();
            (
                cache.code_bytes(),
                cache.unhosted_code_bytes(),
                cache.own_clients_floor(|key| self.local_and_downstream_counts(key)),
            )
        };
        // Retain a minimum 16 MiB floor (capped by `disk_budget`) so a tight disk
        // full of compiled modules and orphaned code never collapses the hard
        // `DiskBytes` ceiling to `0` and wipes the node.
        let floor = cache::MIN_STATE_DISK_FLOOR_BYTES.min(disk_budget);
        let raw_ceiling = disk_budget
            .saturating_sub(disk_used_beside_hosting(
                &stats,
                hosted_code.saturating_add(unhosted_code),
                disk_budget,
                self.keeps_write_reserve(available),
            ))
            .max(floor);
        let ceiling = self
            .disk_budget_debounce
            .lock()
            .observe(raw_ceiling)
            .max(own_floor);
        // A configured cap binds when the disk budget hit `max-hosting-disk`
        // or `max-hosting-storage` is below what the disk would allow. Only
        // then is a shrink paced; a free-disk-driven drop is shed at once.
        // Except where code leaves state no more than the floor: the write gate
        // keeps that excess from growing, so there is no hurry.
        let cap_binds = disk_budget >= cap
            || configured_state_cap <= raw_ceiling.saturating_sub(hosted_code).max(floor);
        let code_fills_disk = hosted_code > 0 && raw_ceiling < hosted_code.saturating_add(floor);
        let may_pace = cap_binds || code_fills_disk;
        let pace = shrink_may_be_paced(may_pace, available);
        // A recompute supersedes the startup hold, but not its grace: within
        // it, a paced shrink keeps everything held (pacing already requires
        // free disk, so a node short of disk still sheds what the disk needs,
        // but not contracts for their code).
        self.startup_hold_target
            .store(NO_STARTUP_HOLD, Ordering::Relaxed);
        let in_grace = (pace || code_fills_disk) && self.in_startup_grace();
        let install = |target: u64, held: u64| {
            if in_grace {
                target.max(held)
            } else if may_pace && !pace {
                // A cap binds but free disk is short: shed what the disk
                // needs, not the whole cap excess.
                short_disk_state_budget(target, held, available)
            } else {
                paced_state_budget(target, held, pace)
            }
        };
        let (installed, over_target) = {
            let mut cache = self.hosting_cache.write();
            let state = cache.current_bytes();
            let held = state.saturating_add(cache.code_bytes());
            // Contracts are not evicted for room that this cannot make. What is
            // held does not grow for it: the write gate stays at the budget.
            let ceiling = if eviction_makes_room(
                &stats,
                hosted_code.saturating_add(unhosted_code),
                floor.max(own_floor),
                held,
                disk_budget,
                available,
            ) {
                ceiling
            } else {
                ceiling.max(held)
            };
            cache.set_disk_ceilings(install(ceiling, held), install(configured_state_cap, state));
            (
                cache.budget_bytes(),
                held > ceiling || state > configured_state_cap,
            )
        };
        // Admission. Eviction keeps state at its budget, so a gate at the
        // disk budget itself would refuse every write once state fills it, and
        // nothing evicts to make room for a refused write. While the mount has
        // room, admit [`WRITE_ADMISSION_HEADROOM_BYTES`] past the budget: the
        // write lands and eviction sheds the lowest-value copies at the next
        // write or sweep. Total use overshoots the budget by at most one
        // headroom per recompute, and by more only while the debounce delays
        // a lower budget (growing code on a node at its cap). During a paced
        // shrink the node holds more than the budget, so the headroom is
        // measured from current usage, re-based at every recompute (each
        // maintenance tick runs the sweep, then this recompute, so every
        // re-base follows a shed) and smaller than the pace step, so the
        // shrink still converges. Usage is the tracker's
        // total, which still counts bytes a sweep just evicted until their
        // deletion runs; a base of the hosted bytes alone would refuse every
        // write in that window. If deletion stalls, usage can climb one
        // headroom per recompute, until free disk falls under
        // [`SHRINK_PACE_MIN_FREE_DISK_BYTES`] and the gate snaps back to the
        // budget. Keyed on the held bytes, not on
        // `installed > ceiling`: the last step installs the target itself
        // while the node still holds more than it until that sweep sheds the
        // remainder. With free disk short the gate is the budget itself, and
        // eviction leaves a reserve below it (`disk_used_beside_hosting`).
        let shrinking = pace && over_target;
        let base = if shrinking {
            disk_budget.max(used)
        } else {
            disk_budget
        };
        let write_admission_budget = write_gate_bytes(base, available);
        self.disk_budget_bytes.store(disk_budget, Ordering::Relaxed);
        self.write_admission_budget_bytes
            .store(write_admission_budget, Ordering::Relaxed);
        Some(installed)
    }

    /// Bound disk writes from startup on, once the tracker is seeded, instead of
    /// from the first sweep's [`Self::recompute_effective_budget`] over a minute
    /// later. Installs the write gate only: the state budget is left alone, so
    /// nothing is evicted before subscriptions had time to re-register.
    ///
    /// A node with free disk that already holds more than its budget gets the
    /// headroom on top of what it holds, as during a paced shrink.
    pub(crate) fn install_startup_write_gate(&self, available: u64) {
        let used = {
            let guard = self.disk_tracker.read();
            match guard.as_ref() {
                Some(tracker) if tracker.is_seeded() => tracker.total_bytes(),
                _ => return,
            }
        };
        let disk_budget = disk_budget_for_clamped(
            used,
            available,
            f64::from_bits(self.disk_pct_bits.load(Ordering::Relaxed)),
            MIN_DEFAULT_HOSTING_BUDGET_BYTES,
            self.max_hosting_disk_bytes.load(Ordering::Relaxed),
        );
        let base = if available >= SHRINK_PACE_MIN_FREE_DISK_BYTES {
            disk_budget.max(used)
        } else {
            disk_budget
        };
        self.disk_budget_bytes.store(disk_budget, Ordering::Relaxed);
        self.write_admission_budget_bytes
            .store(write_gate_bytes(base, available), Ordering::Relaxed);
    }

    /// Whether this node does not know yet how much disk it uses, because
    /// reading its stored contracts failed at startup. The sweep retries. Until
    /// then no disk limit holds, so transit offers are declined. Everything else
    /// is still stored: this node's own clients' writes, and what peers ask this
    /// node itself to host.
    ///
    /// Never true without redb, where the tracker is never seeded.
    fn disk_usage_unknown(&self) -> bool {
        cfg!(feature = "redb")
            && self
                .disk_tracker
                .read()
                .as_ref()
                .is_some_and(|tracker| !tracker.is_seeded())
    }

    /// Deprecated no-op retained for 2 releases while `--hosting-mem-share` is
    /// retired (#6636). Logs a one-time deprecation warning if a non-default
    /// value was supplied; resident memory sizing always uses
    /// [`DEFAULT_RESIDENT_OVERHEAD_MEM_SHARE`] of [`hosting_memory_limit`].
    pub(crate) fn configure_resident_overhead_mem_share(&self, mem_share: f64) {
        if !mem_share.is_finite()
            || (mem_share - cache::DEFAULT_RESIDENT_OVERHEAD_MEM_SHARE).abs() > 1e-9
        {
            tracing::warn!(
                hosting_mem_share = mem_share,
                default_share = cache::DEFAULT_RESIDENT_OVERHEAD_MEM_SHARE,
                "--hosting-mem-share is deprecated and ignored (#6636); resident hosting \
                 memory ceiling is sized automatically at 1/8 of the host/cgroup memory limit"
            );
        }
    }

    /// Install the reader for the bytes the interest manager holds per hosted
    /// contract (neighbour summaries), so the resident-overhead axis charges
    /// what is actually stored (#5647). Called by `Ring::attach_op_manager`.
    pub(crate) fn set_interest_bytes_provider(&self, provider: cache::InterestBytesProvider) {
        self.hosting_cache
            .write()
            .set_interest_bytes_provider(provider);
    }

    /// Recompute the resident-overhead memory ceiling from `total_ram` and
    /// [`DEFAULT_RESIDENT_OVERHEAD_MEM_SHARE`] (#5647, #6636).
    pub(crate) fn recompute_resident_overhead_budget(&self, total_ram: u64) -> u64 {
        let budget = cache::resident_overhead_budget_for(
            total_ram,
            cache::DEFAULT_RESIDENT_OVERHEAD_MEM_SHARE,
        );
        self.hosting_cache
            .write()
            .set_resident_overhead_budget_bytes(budget);
        budget
    }

    /// Update the unified solver's broadcast fan-out bandwidth ceiling from the
    /// node's live upload bandwidth cap (`LiveBandwidthControl` / startup config).
    pub(crate) fn set_fanout_bandwidth_ceiling(&self, upload_cap_bytes_per_sec: Option<u64>) {
        let ceiling = fanout_bandwidth_ceiling_for_upload_cap(upload_cap_bytes_per_sec);
        self.hosting_cache
            .write()
            .set_fanout_bandwidth_ceiling(ceiling);
    }

    /// Snapshot `(HostingCacheStats, tier0_contract_count, UnifiedHostingDiagnostics)`
    /// under a single `hosting_cache.read()` guard so telemetry and dashboard
    /// snapshots cannot observe torn reads (`tier0_contract_count > contract_count`
    /// or mismatched shadow prices vs eviction totals).
    pub(crate) fn hosting_telemetry_snapshot(
        &self,
    ) -> (HostingCacheStats, u64, UnifiedHostingDiagnostics) {
        let (alt_samples, alt_skill) = {
            let est = self.alt_retrievability.read();
            (est.sample_count(), est.brier_skill())
        };
        let cache = self.hosting_cache.read();
        let stats = cache.stats();
        let tier0_contract_count = cache.count_tier0(|key| self.local_and_downstream_counts(key));
        let mut diag = cache.unified_diagnostics();
        diag.alt_retrievability_samples = alt_samples;
        diag.alt_retrievability_skill = alt_skill;
        (stats, tier0_contract_count, diag)
    }

    /// Snapshot unified solver diagnostics (shadow prices, ceilings, skill, priors).
    pub(crate) fn unified_diagnostics(&self) -> UnifiedHostingDiagnostics {
        let (alt_samples, alt_skill) = {
            let est = self.alt_retrievability.read();
            (est.sample_count(), est.brier_skill())
        };
        let mut diag = self.hosting_cache.read().unified_diagnostics();
        diag.alt_retrievability_samples = alt_samples;
        diag.alt_retrievability_skill = alt_skill;
        diag
    }

    /// O(1) monotonic count of declined passive transit offers (no ring-buffer clones).
    pub(crate) fn offer_declined_total(&self) -> u64 {
        self.observations.lock().offer_declined_total()
    }

    /// Pre-write admission gate for a state write (#4683, live since #4702): reject the write
    /// if replacing `key`'s tracked state size with `new_size` would push
    /// aggregate on-disk usage past the write admission budget (the disk
    /// budget plus [`WRITE_ADMISSION_HEADROOM_BYTES`] while the mount has room,
    /// measured from usage during a paced shrink). Read-only; the
    /// `+delta` is applied later by [`Self::record_state_write`] on the post-write
    /// success path.
    ///
    /// No-op admit (`Ok`) when the tracker is absent or unseeded. A node seeds it
    /// before it takes requests (`Ring::bound_disk_writes_at_startup`), so it is
    /// unseeded only while reading the stored contracts fails.
    #[cfg(test)]
    pub(crate) fn admit_state_write(
        &self,
        key: &ContractKey,
        new_size: u64,
    ) -> Result<(), DiskBudgetExceeded> {
        self.admit_contract_write_inner(key, new_size, None)
    }

    /// [`Self::admit_state_write`] for a new contract's store, charging its
    /// parameters as well as its state (invariant 3's hard `DiskBytes` axis).
    pub(crate) fn admit_contract_write(
        &self,
        key: &ContractKey,
        state_size: u64,
        params_size: u64,
    ) -> Result<(), DiskBudgetExceeded> {
        self.admit_contract_write_inner(key, state_size, Some(params_size))
    }

    fn admit_contract_write_inner(
        &self,
        key: &ContractKey,
        state_size: u64,
        params_size: Option<u64>,
    ) -> Result<(), DiskBudgetExceeded> {
        let guard = self.disk_tracker.read();
        let Some(tracker) = guard.as_ref() else {
            return Ok(());
        };
        if !tracker.is_seeded() {
            return Ok(());
        }
        let budget = self.write_admission_budget_bytes.load(Ordering::Relaxed);
        self.note_refusal(tracker.admit_contract_write(key, state_size, params_size, budget))
    }

    /// Record a new contract's stored parameter size in the disk tracker, on
    /// the post-write success path. Removed again by
    /// [`Self::record_state_removed`]. No-op when the tracker is absent.
    pub(crate) fn record_params_write(&self, key: &ContractKey, size: u64) {
        if let Some(tracker) = self.disk_tracker.read().as_ref() {
            tracker.record_params_write(key, size);
        }
    }

    /// `key`'s stored parameter size as recorded by the disk tracker, or 0.
    ///
    /// Added to the state size wherever this manager hands a size to the
    /// hosting cache, so a contract's `DiskBytes` cost in the unified decision
    /// (`decision.rs`, built in `HostingCache::build_decision_items`) is
    /// everything it holds on disk: state plus parameters (invariant 3's hard
    /// `DiskBytes` axis). The persisted hosting metadata keeps the state size
    /// alone, since the disk tracker's seed reads it as state.
    pub(crate) fn params_size(&self, key: &ContractKey) -> u64 {
        self.disk_tracker
            .read()
            .as_ref()
            .and_then(|tracker| tracker.params_size(key))
            .unwrap_or(0)
    }

    /// Test-only: remove `key` from the hosting cache, leaving its state and
    /// its disk-tracker entries alone (an evicted contract awaiting reclaim).
    #[cfg(test)]
    pub(crate) fn remove_from_cache_for_test(&self, key: &ContractKey) {
        self.hosting_cache.write().remove_entry_for_test(key);
    }

    /// Whether this node holds `key`'s parameters on disk, as far as the disk
    /// tracker knows: an entry is recorded when parameters are written or
    /// restored and released only when the contract's storage is removed. A
    /// synchronous stand-in for "stored on this node" that, unlike hosting-cache
    /// membership, still holds for a contract evicted from the cache whose state
    /// has not been reclaimed yet. False before the tracker exists, and for a
    /// contract whose parameters were restored with size 0 or whose size read
    /// failed on restore (neither can be oversized).
    pub(crate) fn has_persisted_params(&self, key: &ContractKey) -> bool {
        self.disk_tracker
            .read()
            .as_ref()
            .is_some_and(|tracker| tracker.has_params_entry(key))
    }

    /// Remember that a disk admission was refused (#5652).
    fn note_refusal(
        &self,
        verdict: Result<(), DiskBudgetExceeded>,
    ) -> Result<(), DiskBudgetExceeded> {
        if verdict.is_err() {
            self.write_refused.store(true, Ordering::Relaxed);
        }
        verdict
    }

    /// Pre-write admission gate for a state **UPDATE** to an already-hosted
    /// contract (#4683 growth-only rule, live since #4702). Unlike [`Self::admit_state_write`]
    /// (fresh PUT), a shrinking or size-holding UPDATE (`new_size <= old`) is
    /// admitted unconditionally — even when the aggregate is over budget —
    /// because an UPDATE mutates an already-counted footprint and rejecting it
    /// would stall CRDT convergence without freeing any bytes. Only genuine
    /// growth is subjected to the aggregate bound. No-op admit when the tracker
    /// is absent or unseeded, same as [`Self::admit_state_write`].
    ///
    /// A refusal is counted (#4868) in [`Self::refused_growth_counts`], as
    /// hosted or unhosted by a hosting-cache read just after the verdict (a
    /// contract evicted or admitted in between gets the other label). A
    /// refused relayed UPDATE is dropped and, while the local copy exists, the
    /// full-state heal that would repair it goes through this same gate. With
    /// at least [`SHRINK_PACE_MIN_FREE_DISK_BYTES`] free, the heal fits once
    /// the sweep's evictions are deleted and on-disk usage is back within the
    /// disk budget, because any single state's growth fits in the write
    /// headroom. Until then it is refused: evicted state whose deletion is
    /// deferred or fails still counts here. With less free disk the gate is
    /// the budget itself and eviction keeps 1/32 of it free, so a heal whose growth
    /// exceeds the room the sweep leaves is refused on every tick and the copy
    /// stays stale (#4868, open). A shrinking or size-holding write is admitted
    /// and not counted.
    pub(crate) fn admit_state_update(
        &self,
        key: &ContractKey,
        new_size: u64,
    ) -> Result<(), DiskBudgetExceeded> {
        let guard = self.disk_tracker.read();
        let Some(tracker) = guard.as_ref() else {
            return Ok(());
        };
        if !tracker.is_seeded() {
            return Ok(());
        }
        let budget = self.write_admission_budget_bytes.load(Ordering::Relaxed);
        let verdict = self.note_refusal(tracker.admit_state_update(key, new_size, budget));
        // Release the tracker before the hosting-cache read below.
        drop(guard);
        if verdict.is_err() {
            let counter = if self.is_hosting_contract(key) {
                &self.refused_growth_hosted
            } else {
                &self.refused_growth_unhosted
            };
            counter.fetch_add(1, Ordering::Relaxed);
        }
        verdict
    }

    /// Refused growth so far, as one consistent pair: each atomic is read
    /// once, so `hosted <= total` always holds and both are monotonic.
    pub(crate) fn refused_growth_counts(&self) -> RefusedGrowthCounts {
        let hosted = self.refused_growth_hosted.load(Ordering::Relaxed);
        let unhosted = self.refused_growth_unhosted.load(Ordering::Relaxed);
        RefusedGrowthCounts {
            total: hosted.saturating_add(unhosted),
            hosted,
        }
    }

    /// Pre-write admission gate for a newly-stored (deduped) WASM code blob
    /// (#4683, live since #4702): reject if charging `blob_len` on top of current aggregate
    /// usage would exceed the disk budget. Caller invokes this ONLY for a blob
    /// that is not already on disk (a re-PUT of existing code adds nothing).
    /// No-op admit when the tracker is absent or unseeded, same as
    /// [`Self::admit_state_write`].
    #[cfg(test)]
    pub(crate) fn admit_wasm_write(&self, blob_len: u64) -> Result<(), DiskBudgetExceeded> {
        self.admit_new_code(blob_len, false)
    }

    /// [`Self::admit_wasm_write`]; code that is `compiled` already, from an
    /// earlier attempt to store it, needs room for the blob only.
    pub(crate) fn admit_new_code(
        &self,
        blob_len: u64,
        compiled: bool,
    ) -> Result<(), DiskBudgetExceeded> {
        let guard = self.disk_tracker.read();
        let Some(tracker) = guard.as_ref() else {
            return Ok(());
        };
        if !tracker.is_seeded() {
            return Ok(());
        }
        let budget = self.write_admission_budget_bytes.load(Ordering::Relaxed);
        self.note_refusal(tracker.admit_new_code(blob_len, compiled, budget))
    }

    /// The current aggregate disk budget the admission gate checks against
    /// (#4683). `u64::MAX` until startup (or, if that fails, the first sweep that
    /// can) installs a real value.
    ///
    /// Also read by the dashboard's "Demand-driven eviction" panel
    /// (`Ring::dashboard_hosting_snapshot`, follow-up to #4683/#4702) to
    /// surface disk usage next to the RAM budget: `u64::MAX` maps to `None`
    /// there so an unseeded/not-yet-recomputed budget reads as "measuring…"
    /// instead of a nonsensical astronomical byte count.
    pub(crate) fn disk_budget_bytes(&self) -> u64 {
        self.disk_budget_bytes.load(Ordering::Relaxed)
    }

    /// Seed the disk tracker, summing the true on-disk state total from redb
    /// rows. No-op if the tracker is absent or already seeded. Runs OUTSIDE any
    /// cache write lock and off the async threads: at startup, and again from
    /// each 60s sweep in case that failed.
    ///
    /// The state seed is intentionally fail-loud on I/O error (a too-low seed
    /// would defeat the admission gate): a read failure leaves the
    /// tracker UNSEEDED so the next tick retries, rather than committing an
    /// under-count.
    #[cfg(feature = "redb")]
    pub(crate) fn seed_disk_tracker_if_absent(&self) {
        use freenet_stdlib::prelude::{CodeHash, ContractInstanceId, ContractKey};

        {
            let guard = self.disk_tracker.read();
            match guard.as_ref() {
                Some(t) if t.is_seeded() => return,
                Some(_) => {}
                None => return,
            }
        }

        // Read the exact per-contract state sizes from redb before taking the
        // tracker lock, so no storage I/O happens under it.
        let rows = {
            let storage = self.storage.read();
            let Some(storage) = storage.as_ref() else {
                return;
            };
            match storage.load_all_hosting_metadata() {
                Ok(entries) => entries,
                Err(e) => {
                    // Fail-loud: leave the tracker unseeded so the next sweep
                    // retries rather than seeding from an under-count.
                    tracing::warn!(error = %e, "disk tracker seed deferred: failed to read hosting metadata");
                    return;
                }
            }
        };

        let state_rows = rows.into_iter().filter_map(|(key_bytes, metadata)| {
            if key_bytes.len() != 32 {
                return None;
            }
            let mut id = [0u8; 32];
            id.copy_from_slice(&key_bytes);
            let key = ContractKey::from_id_and_code(
                ContractInstanceId::new(id),
                CodeHash::new(metadata.code_hash),
            );
            Some((key, metadata.size_bytes))
        });

        if let Some(tracker) = self.disk_tracker.read().as_ref() {
            tracker.seed(state_rows);
        }
    }

    /// The size of `key`'s state at its last committed write, from the disk
    /// tracker. `None` before the tracker is installed or when no write or
    /// seed has recorded it.
    pub(crate) fn committed_state_size(&self, key: &ContractKey) -> Option<u64> {
        self.disk_tracker
            .read()
            .as_ref()
            .and_then(|tracker| tracker.committed_state_size(key))
    }

    /// Apply a state-write delta to the disk tracker at a state-write chokepoint.
    /// Wired from `Ring::commit_state_write` (the single infallible post-write
    /// funnel for all four executor chokepoints), so
    /// the counter only moves after the bytes actually landed.
    ///
    /// Calls through even when the tracker is not yet seeded (only skipping when
    /// absent). An unseeded write buffers its post-write size into the tracker's
    /// per-key map so the seed picks it up instead of dropping it — this is
    /// what closes the seed/write TOCTOU (a write racing the seed's
    /// redb snapshot would otherwise permanently under-count that key). See
    /// [`DiskUsageTracker::record_state_write`].
    pub(crate) fn record_state_write(&self, key: &ContractKey, new_size: u64) {
        if let Some(tracker) = self.disk_tracker.read().as_ref() {
            tracker.record_state_write(key, new_size);
        }
    }

    /// Subtract a contract's state contribution from the disk tracker on
    /// eviction/reclamation. Wired from the reclaim path. No-op when the tracker
    /// is absent. Like [`Self::record_state_write`], calls through even while
    /// unseeded so the per-key buffer stays consistent with the seed.
    pub(crate) fn record_state_removed(&self, key: &ContractKey) {
        self.invalidate_state_blake3(key);
        if let Some(tracker) = self.disk_tracker.read().as_ref() {
            tracker.record_state_removed(key);
        }
    }

    /// Charge a newly-written (deduped) WASM code blob to the disk tracker on the
    /// post-store success path (#4683). Live-accounts wasm between 60s du-walks
    /// so a burst of distinct-code PUTs can't overrun the budget within a sweep
    /// window, and so the state gate on the same PUT sees the wasm just stored.
    /// No-op when the tracker is absent. Caller charges exactly once per
    /// newly-written blob (dedup handled at the call site via `fetch_contract_code`).
    pub(crate) fn record_wasm_write(&self, blob_len: u64) {
        if let Some(tracker) = self.disk_tracker.read().as_ref() {
            tracker.record_wasm_write(blob_len);
        }
    }

    /// Subtract a WASM code blob's contribution from the disk tracker on contract
    /// removal (#4683). Mirror of [`Self::record_wasm_write`]. No-op when the
    /// tracker is absent.
    pub(crate) fn record_wasm_removed(&self, blob_len: u64) {
        if let Some(tracker) = self.disk_tracker.read().as_ref() {
            tracker.record_wasm_removed(blob_len);
        }
    }

    /// Release the assumed compiled size that [`Self::record_wasm_write`]
    /// charged for code that then failed to compile.
    pub(crate) fn release_uncompiled_code(&self, blob_len: u64) {
        if let Some(tracker) = self.disk_tracker.read().as_ref() {
            tracker.release_uncompiled_code(blob_len);
        }
    }

    /// Free bytes on the data-dir mount (the `available` term the disk budget
    /// sizes against, #4683). `None` when the tracker is absent or the platform
    /// query fails; the sweep caller falls back to `u64::MAX`.
    pub(crate) fn disk_available_bytes(&self) -> Option<u64> {
        self.disk_tracker.read().as_ref()?.available_bytes()
    }

    /// Re-walk the WASM-blob and compile-cache totals, plus the database
    /// directory and webapp cache that are measured for reporting only (#5007).
    /// Called on the telemetry cadence (the 60s sweep) since all four are
    /// `du`-measured, not delta-tracked. Pinned by
    /// `refresh_disk_usage_measures_database_and_webapp_cache`.
    pub(crate) fn refresh_disk_usage(&self) {
        self.survey_code();
        if let Some(tracker) = self.disk_tracker.read().as_ref() {
            tracker.refresh_wasm();
            tracker.refresh_compile_cache();
            tracker.refresh_db_file();
            tracker.refresh_webapp_cache();
        }
    }

    /// Read the sizes of hosted codes that are not known yet, and whether code
    /// that no hosted contract uses is gone. One `stat` per code, so it runs with
    /// the disk walk, off the async threads, and before it: code deleted in
    /// between must not count as code that nobody uses.
    fn survey_code(&self) {
        let codes = self.hosting_cache.read().codes_to_survey();
        if codes.is_empty() || self.disk_tracker.read().is_none() {
            return;
        }
        let sizes = codes
            .into_iter()
            .map(|code| (code, self.code_size(&code)))
            .collect();
        self.hosting_cache.write().note_code_survey(sizes);
    }

    /// The size of `code` on disk, 0 if it is not there or no tracker is set up.
    pub(crate) fn code_size(&self, code: &CodeHash) -> u64 {
        self.disk_tracker
            .read()
            .as_ref()
            .map_or(0, |tracker| tracker.wasm_blob_bytes(code))
    }

    /// Whether [`disk_used_beside_hosting`] includes the reserve: with free disk
    /// short, but not while restored contracts still look unsubscribed.
    fn keeps_write_reserve(&self, available: u64) -> bool {
        available < SHRINK_PACE_MIN_FREE_DISK_BYTES && !self.in_startup_grace()
    }

    /// Snapshot the disk-usage gauges for per-node telemetry, or `None` before
    /// the tracker is configured/seeded (early startup). Aggregate scalars only.
    pub(crate) fn disk_usage_stats(&self) -> Option<DiskUsageStats> {
        let guard = self.disk_tracker.read();
        let tracker = guard.as_ref()?;
        if !tracker.is_seeded() {
            return None;
        }
        Some(tracker.stats())
    }

    /// Count and state bytes of hosted contracts, partitioned by WHY each one
    /// is held (see [`HostingReason`]). Fixed cardinality — seven buckets, no
    /// contract identity survives the walk — so it is safe to export as
    /// metric attributes.
    ///
    /// One O(hosted) pass under the hosting-cache read lock. The subscription
    /// lookups inside the closure read only the `client_subscriptions` /
    /// `downstream_subscribers` / `active_subscriptions` DashMaps, never the
    /// hosting cache, so there is no re-lock — the same discipline
    /// [`Self::cost_eligibility_stats`] relies on.
    pub(crate) fn hosted_by_reason(&self) -> HostingReasonStats {
        let mut stats = HostingReasonStats::default();
        self.hosting_cache.read().for_each_reason_row(|row| {
            let ReasonRow {
                key,
                size_bytes,
                recent_local_client_access,
                abandoned,
                seeded_this_run,
                read_count,
            } = row;
            let (local, downstream) = self.local_and_downstream_counts(key);
            let reason = if local > 0 {
                HostingReason::LocalClient
            } else if downstream > 0 {
                HostingReason::Downstream
            } else if self.is_subscribed(key) {
                HostingReason::Subscribed
            } else if recent_local_client_access {
                HostingReason::LocalAccess
            } else if abandoned {
                HostingReason::Abandoned
            } else if !seeded_this_run && read_count == 0 {
                HostingReason::Restored
            } else {
                HostingReason::Routed
            };
            let bucket = reason.index();
            stats.counts[bucket] = stats.counts[bucket].saturating_add(1);
            stats.bytes[bucket] = stats.bytes[bucket].saturating_add(size_bytes);
        });
        stats
    }

    pub(crate) fn cost_eligibility_stats(
        &self,
        cost_snapshot: &ContractCostSnapshot,
    ) -> CostEligibilityStats {
        let mut counts = [[0u64; STATE_SIZE_BUCKET_COUNT]; 3];
        let mut bytes = [[0u64; STATE_SIZE_BUCKET_COUNT]; 3];
        let mut max_attributed_rate = [[0.0f64; STATE_SIZE_BUCKET_COUNT]; 3];
        let mut max_eligible_rate = [[0.0f64; STATE_SIZE_BUCKET_COUNT]; 3];
        self.hosting_cache
            .read()
            .for_each_cost_eligibility_row(|key, size, recently_accessed| {
                let (local, downstream) = self.local_and_downstream_counts(key);
                let class = if local + downstream > 0 {
                    1
                } else if recently_accessed {
                    2
                } else {
                    0
                };
                let bucket = state_size_bucket(size);
                counts[class][bucket] = counts[class][bucket].saturating_add(1);
                bytes[class][bucket] = bytes[class][bucket].saturating_add(size);
                for (axis_index, rate) in cost_snapshot.rates_for(key.id()).into_iter().enumerate()
                {
                    if rate.is_finite() && rate > 0.0 {
                        max_attributed_rate[axis_index][bucket] =
                            max_attributed_rate[axis_index][bucket].max(rate);
                        if class == 0 {
                            max_eligible_rate[axis_index][bucket] =
                                max_eligible_rate[axis_index][bucket].max(rate);
                        }
                    }
                }
            });
        CostEligibilityStats {
            counts,
            bytes,
            max_attributed_rate,
            max_eligible_rate,
        }
    }

    /// Test-only: install a disk tracker on nonexistent paths (so the du-walks
    /// contribute 0 and the free-space read returns `None`) and seed its state
    /// counter from `rows`. Lets `recompute_effective_budget` be driven with a
    /// known `used` and an injected `available`, no filesystem required.
    #[cfg(test)]
    pub(crate) fn seed_disk_tracker_for_test<I>(&self, rows: I)
    where
        I: IntoIterator<Item = (ContractKey, u64)>,
    {
        self.configure_disk_tracker(HostingDiskPaths {
            contracts_dir: std::path::PathBuf::from("/nonexistent/contracts"),
            wasmtime_cache_dir: std::path::PathBuf::from("/nonexistent/cache"),
            db_dir: std::path::PathBuf::from("/nonexistent/db"),
            webapp_cache_dir: std::path::PathBuf::from("/nonexistent/webapp"),
        });
        self.seed_configured_disk_tracker_for_test(rows);
    }

    /// Test-only: seed the ALREADY-configured disk tracker, leaving its paths
    /// alone, so a test can point the tracker at real temp dirs.
    #[cfg(test)]
    pub(crate) fn seed_configured_disk_tracker_for_test<I>(&self, rows: I)
    where
        I: IntoIterator<Item = (ContractKey, u64)>,
    {
        if let Some(tracker) = self.disk_tracker.read().as_ref() {
            tracker.seed(rows);
        }
    }

    /// Test-only: install a measured database-directory size on the configured
    /// tracker. See `DiskUsageTracker::set_db_file_bytes_for_test`.
    #[cfg(test)]
    pub(crate) fn set_db_file_bytes_for_test(&self, bytes: u64) {
        if let Some(tracker) = self.disk_tracker.read().as_ref() {
            tracker.set_db_file_bytes_for_test(bytes);
        }
    }

    /// Test-only: install a measured webapp-cache size on the configured
    /// tracker.
    #[cfg(test)]
    pub(crate) fn set_webapp_cache_bytes_for_test(&self, bytes: u64) {
        if let Some(tracker) = self.disk_tracker.read().as_ref() {
            tracker.set_webapp_cache_bytes_for_test(bytes);
        }
    }

    // =========================================================================
    // Pending Reclamation Retry Queue
    // =========================================================================

    /// Add `key` to the pending-reclamation retry queue, recording the
    /// `expected_generation` captured at the original `EvictContract`
    /// emission time. If `key` is already present, replaces the entry —
    /// the most recent attempt's generation is the relevant one for the
    /// retry, and over-writing avoids unbounded growth from repeated
    /// add calls on the same key.
    ///
    /// See `pending_reclamation` field docs for the two skip points
    /// that feed this queue.
    pub(crate) fn pending_reclamation_add(&self, key: ContractKey, expected_generation: u64) {
        self.pending_reclamation.insert(key, expected_generation);
    }

    /// Remove `key` from the pending-reclamation queue. Called after a
    /// successful disk reclamation so the queue drains under steady
    /// load.
    pub(crate) fn pending_reclamation_remove(&self, key: &ContractKey) {
        self.pending_reclamation.remove(key);
    }

    /// Snapshot every pending reclamation entry as an owned vector so
    /// the periodic sweep can iterate without holding any DashMap
    /// shard guard.
    pub(crate) fn pending_reclamation_snapshot(&self) -> Vec<(ContractKey, u64)> {
        self.pending_reclamation
            .iter()
            .map(|entry| (*entry.key(), *entry.value()))
            .collect()
    }

    /// Number of contracts currently in the pending-reclamation queue
    /// (used in tests and diagnostics).
    #[cfg(test)]
    pub(crate) fn pending_reclamation_len(&self) -> usize {
        self.pending_reclamation.len()
    }

    // =========================================================================
    // Subscription Management (Lease-Based)
    // =========================================================================

    /// Subscribe to a contract with a lease.
    ///
    /// Creates a new subscription or renews an existing one. The subscription
    /// will expire after `SUBSCRIPTION_LEASE_DURATION` unless renewed.
    /// `subscribed_since` is preserved on renewal so the dashboard reports
    /// the continuous subscription duration, not the most recent renewal.
    pub fn subscribe(&self, contract: ContractKey) -> SubscribeResult {
        use dashmap::mapref::entry::Entry;
        let now = self.time_source.now();
        let expires_at = now + SUBSCRIPTION_LEASE_DURATION;
        let is_new = match self.active_subscriptions.entry(contract) {
            Entry::Occupied(mut e) => {
                // Renewal: advance the lease but DELIBERATELY preserve
                // `subscribed_since` (continuous duration) and
                // `last_updated` (most-recent UPDATE timestamp).
                e.get_mut().expires_at = expires_at;
                false
            }
            Entry::Vacant(e) => {
                e.insert(SubscriptionLease {
                    subscribed_since: now,
                    expires_at,
                    last_updated: None,
                    provisional: false,
                    provisional_attempted_at: None,
                });
                true
            }
        };

        debug!(
            %contract,
            is_new,
            expires_in_secs = SUBSCRIPTION_LEASE_DURATION.as_secs(),
            "subscribe: {} subscription",
            if is_new { "created" } else { "renewed" }
        );

        SubscribeResult { is_new, expires_at }
    }

    /// Record whether the subscription to `contract` was last answered through
    /// the bootstrap-gateway fallback (see [`SubscriptionLease::provisional`]).
    /// Marking an already-provisional lease keeps its retry cadence, so a
    /// repeated bootstrap answer cannot make it due again early; clearing
    /// resets both. No-op without a lease.
    pub fn set_subscription_provisional(&self, contract: &ContractKey, provisional: bool) {
        if let Some(mut entry) = self.active_subscriptions.get_mut(contract) {
            if !provisional {
                entry.provisional_attempted_at = None;
            }
            entry.provisional = provisional;
        }
    }

    /// Whether the subscription to `contract` is provisional (see
    /// [`SubscriptionLease::provisional`]).
    pub fn is_subscription_provisional(&self, contract: &ContractKey) -> bool {
        self.active_subscriptions
            .get(contract)
            .is_some_and(|lease| lease.provisional)
    }

    /// When the renewal loop last considered the provisional lease for
    /// `contract` (test observability for the retry cadence).
    #[cfg(test)]
    pub(crate) fn provisional_attempted_at(&self, contract: &ContractKey) -> Option<Instant> {
        self.active_subscriptions
            .get(contract)
            .and_then(|lease| lease.provisional_attempted_at)
    }

    /// The renewal loop is considering the provisional lease for `contract`
    /// now: it is not due early again before [`PROVISIONAL_RETRY_INTERVAL`].
    /// No-op for a lease that is not provisional.
    pub fn record_provisional_renewal_attempt(&self, contract: &ContractKey) {
        let now = self.time_source.now();
        if let Some(mut entry) = self.active_subscriptions.get_mut(contract)
            && entry.provisional
        {
            entry.provisional_attempted_at = Some(now);
        }
    }

    /// Renew an existing subscription.
    ///
    /// Extends the lease by `SUBSCRIPTION_LEASE_DURATION` from now.
    /// Returns `true` if the subscription existed and was renewed.
    #[allow(dead_code)] // Used in tests, may be used for explicit renewal in future
    pub fn renew_subscription(&self, contract: &ContractKey) -> bool {
        if let Some(mut entry) = self.active_subscriptions.get_mut(contract) {
            entry.expires_at = self.time_source.now() + SUBSCRIPTION_LEASE_DURATION;
            debug!(%contract, "renew_subscription: lease extended");
            true
        } else {
            debug!(%contract, "renew_subscription: no active subscription to renew");
            false
        }
    }

    /// Unsubscribe from a contract.
    ///
    /// Removes the active subscription. The contract may still be hosted
    /// (in the hosting cache) until evicted by LRU.
    pub fn unsubscribe(&self, contract: &ContractKey) {
        if self.active_subscriptions.remove(contract).is_some() {
            debug!(%contract, "unsubscribe: removed active subscription");
        }
    }

    /// Drop a lingering upstream lease for a zero-subscriber evicted contract
    /// while `hosting_cache.write()` is held.
    ///
    /// Lock order: `hosting_cache` -> `active_subscriptions` shard ->
    /// (`client_subscriptions` shard, dropped) -> (`downstream_subscribers`
    /// shard, dropped). Evaluating `!self.contract_in_use(contract)` inside
    /// `DashMap::remove_if` serializes against concurrent `subscribe` calls on
    /// the same shard so a subscriber that registered and then subscribed
    /// cannot lose its lease.
    fn unsubscribe_if_unused_under_cache_lock(&self, contract: &ContractKey) {
        if self
            .active_subscriptions
            .remove_if(contract, |_, _| !self.contract_in_use(contract))
            .is_some()
        {
            debug!(%contract, "unsubscribe: removed active subscription on eviction");
        }
    }

    /// Check if we have an active (non-expired) subscription to a contract.
    pub fn is_subscribed(&self, contract: &ContractKey) -> bool {
        self.active_subscriptions
            .get(contract)
            .map(|lease| lease.expires_at > self.time_source.now())
            .unwrap_or(false)
    }

    /// When the contract's subscription lease expires, or `None` without one.
    pub(crate) fn subscription_expires_at(&self, contract: &ContractKey) -> Option<Instant> {
        self.active_subscriptions
            .get(contract)
            .map(|lease| lease.expires_at)
    }

    /// Get all contracts with active subscriptions.
    pub fn get_subscribed_contracts(&self) -> Vec<ContractKey> {
        let now = self.time_source.now();
        let mut contracts: Vec<ContractKey> = self
            .active_subscriptions
            .iter()
            .filter(|entry| entry.value().expires_at > now)
            .map(|entry| *entry.key())
            .collect();
        // Sort for deterministic ordering (critical for simulation tests)
        contracts.sort_by(|a, b| a.id().as_bytes().cmp(b.id().as_bytes()));
        contracts
    }

    /// Up to `max_matches` currently-subscribed (non-expired) `ContractKey`s
    /// whose instance-id is in `wanted`, examining AT MOST `scan_cap` active
    /// subscription entries.
    ///
    /// Single pass, UNSORTED, no full-set materialization — unlike
    /// [`Self::get_subscribed_contracts`] (which allocates the whole set and
    /// sorts it, O(S log S)). The reconcile connection-drop shadow (keystone
    /// step-2, #4642) uses this so one co-host disconnect can't burst into an
    /// O(S log S) scan on a near-key gateway with a large subscribed set: BOTH
    /// the scan (`scan_cap`) and the match/build count (`max_matches`) are
    /// hard-bounded. A subscribed set larger than `scan_cap` is SAMPLED rather
    /// than fully enumerated — an acceptable slight undercount for a one-sided
    /// diagnostic counter (DashMap iteration order is unspecified, so the sample
    /// is arbitrary, not adversarially controllable). Returning the `ContractKey`
    /// directly also avoids reconstructing it from the reverse index's bare
    /// `ContractInstanceId` (no instance-id → `ContractKey` index exists in this
    /// crate — every resolver scans, as the comment at `ring.rs` ~895 notes).
    pub(crate) fn subscribed_keys_in(
        &self,
        wanted: &HashSet<ContractInstanceId>,
        scan_cap: usize,
        max_matches: usize,
    ) -> Vec<ContractKey> {
        let now = self.time_source.now();
        let mut out = Vec::new();
        // `.take(scan_cap)` bounds the entries EXAMINED (the scan); the inner
        // break bounds the MATCHES kept (the expensive build count downstream).
        for entry in self.active_subscriptions.iter().take(scan_cap) {
            if out.len() >= max_matches {
                break;
            }
            if entry.value().expires_at > now && wanted.contains(entry.key().id()) {
                out.push(*entry.key());
            }
        }
        out
    }

    /// Snapshot of every active subscription for the local-peer dashboard.
    ///
    /// Reads directly from the canonical lease map (no parallel
    /// mirror). The earlier `network_status::subscribed_contracts`
    /// mirror silently drifted when SUBSCRIBE migrated to its driver
    /// and lost its recording hook.
    pub fn dashboard_subscription_snapshot(&self) -> Vec<SubscribedContractSnapshot> {
        let now = self.time_source.now();
        // Phase 1: collect the lease data while iterating `active_subscriptions`.
        // Do NOT call `is_receiving_updates`/`is_subscribed` in here — they
        // re-`.get()` `active_subscriptions`, which would deadlock against the
        // shard guard this `.iter()` holds when the key hashes to the same
        // shard. Compute the freshness/demand booleans in phase 2, after the
        // iterator's guards are released.
        let leases: Vec<(ContractKey, u64, Option<u64>)> = self
            .active_subscriptions
            .iter()
            .filter(|entry| entry.value().expires_at > now)
            .map(|entry| {
                let lease = *entry.value();
                (
                    *entry.key(),
                    now.saturating_duration_since(lease.subscribed_since)
                        .as_secs(),
                    lease
                        .last_updated
                        .map(|t| now.saturating_duration_since(t).as_secs()),
                )
            })
            .collect();
        // Phase 2: iterator guards are dropped; the per-key lookups are now safe.
        let mut snapshot: Vec<SubscribedContractSnapshot> = leases
            .into_iter()
            .map(
                |(key, subscribed_secs, last_updated_secs)| SubscribedContractSnapshot {
                    key,
                    subscribed_secs,
                    last_updated_secs,
                    is_receiving_updates: self.is_receiving_updates(&key),
                    in_use: self.contract_in_use(&key),
                },
            )
            .collect();
        // Most recently updated first; never-updated entries fall to the
        // end. Ties on `last_updated_secs` (including the (None, None)
        // case) break by key bytes so the dashboard renders a stable
        // order across refreshes — DashMap iteration order would
        // otherwise leak through and reshuffle rows on every poll.
        snapshot.sort_by(|a, b| {
            let primary = match (a.last_updated_secs, b.last_updated_secs) {
                (Some(a_secs), Some(b_secs)) => a_secs.cmp(&b_secs),
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => std::cmp::Ordering::Equal,
            };
            primary.then_with(|| a.key.id().as_bytes().cmp(b.key.id().as_bytes()))
        });
        snapshot
    }

    /// Record that a state update was observed for `contract`.
    ///
    /// Updates the dashboard "last seen update" timestamp. No-op if we
    /// are not currently subscribed.
    pub fn record_contract_update(&self, contract: &ContractKey) {
        if let Some(mut entry) = self.active_subscriptions.get_mut(contract) {
            entry.last_updated = Some(self.time_source.now());
        }
    }

    /// Expire stale subscriptions and return the contracts that were expired.
    ///
    /// Should be called periodically by a background task.
    /// Force-expire a contract's subscription so it gets renewed through the
    /// current best route on the next recovery cycle. Used when a new closer
    /// connection has been established (not just initiated).
    pub fn force_subscription_renewal(&self, contract: &ContractKey) {
        if self.active_subscriptions.remove(contract).is_some() {
            tracing::info!(
                %contract,
                "force_subscription_renewal: expired subscription to trigger re-route"
            );
        }
    }

    pub fn expire_stale_subscriptions(&self) -> Vec<ContractKey> {
        let now = self.time_source.now();
        let mut expired = Vec::new();

        // Collect expired subscriptions
        self.active_subscriptions.retain(|contract, lease| {
            if lease.expires_at <= now {
                expired.push(*contract);
                false
            } else {
                true
            }
        });

        if !expired.is_empty() {
            info!(
                expired_count = expired.len(),
                "expire_stale_subscriptions: expired stale subscriptions"
            );
        }

        expired
    }

    /// Get the number of active subscriptions.
    #[allow(dead_code)] // Used in tests, may be used for metrics in future
    pub fn active_subscription_count(&self) -> usize {
        let now = self.time_source.now();
        self.active_subscriptions
            .iter()
            .filter(|entry| entry.value().expires_at > now)
            .count()
    }

    // =========================================================================
    // Client Subscription Management
    // =========================================================================

    /// Register a client subscription for a contract (WebSocket client subscribed).
    pub fn add_client_subscription(
        &self,
        instance_id: &ContractInstanceId,
        client_id: crate::client_events::ClientId,
    ) -> AddClientSubscriptionResult {
        // Hold `hosting_cache.write()` across the map mutation and
        // `clear_abandonment_by_instance_id` (canonical lock order:
        // `hosting_cache` -> `client_subscriptions`) so concurrent
        // unsubscribes cannot leave `tier0_was_subscribed` stale.
        let (is_first_client, is_new_for_client, attempt) = {
            let mut cache = self.hosting_cache.write();
            let mut entry = self.client_subscriptions.entry(*instance_id).or_default();
            // "First" WebSocket client: `hosting_started` telemetry keys on this,
            // and delegates do not emit it, so a delegate already holding the
            // contract must not suppress it.
            let is_first_client = entry.clients.is_empty();
            // Idempotent re-subscribe (same client + same contract) no
            // longer needs special handling for governance: benefit is a
            // live snapshot of this client set's size, so a duplicate insert
            // into the set is a no-op and cannot inflate the count.
            let is_new_for_client = entry.clients.insert(client_id);
            let attempt = if is_new_for_client || entry.tentative.contains_key(&client_id) {
                let id =
                    SubscribeAttemptId(self.next_subscribe_attempt.fetch_add(1, Ordering::Relaxed));
                entry.tentative.entry(client_id).or_default().push(id);
                Some(id)
            } else {
                None
            };
            drop(entry);
            if is_new_for_client {
                cache.clear_abandonment_by_instance_id(instance_id);
            }
            (is_first_client, is_new_for_client, attempt)
        };
        debug!(
            contract = %instance_id,
            %client_id,
            is_first_client,
            is_new_for_client,
            "add_client_subscription: registered"
        );
        AddClientSubscriptionResult {
            is_first_client,
            attempt,
        }
    }

    /// A request succeeded: its client's subscription now stays until the
    /// client ends it, whatever becomes of the client's other requests. A no-op
    /// if the client has left since.
    pub(crate) fn establish_client_subscription(
        &self,
        instance_id: &ContractInstanceId,
        client_id: crate::client_events::ClientId,
        attempt: SubscribeAttemptId,
    ) {
        if let Some(mut entry) = self.client_subscriptions.get_mut(instance_id) {
            if entry
                .tentative
                .get(&client_id)
                .is_some_and(|attempts| attempts.contains(&attempt))
            {
                entry.tentative.remove(&client_id);
            }
        }
    }

    /// A request failed. Returns whether its client's subscription must now be
    /// removed: no request established it and none is still trying.
    ///
    /// The caller removes it under the client's subscription-change lock, which
    /// it must already hold here, so a new registration cannot land in between.
    /// Repeating the call repeats the answer.
    pub(crate) fn abandon_subscribe_attempt(
        &self,
        instance_id: &ContractInstanceId,
        client_id: crate::client_events::ClientId,
        attempt: SubscribeAttemptId,
    ) -> bool {
        let Some(mut entry) = self.client_subscriptions.get_mut(instance_id) else {
            return false;
        };
        let Some(attempts) = entry.tentative.get_mut(&client_id) else {
            return false;
        };
        attempts.retain(|id| *id != attempt);
        attempts.is_empty()
    }

    /// Take the clients' interest refcount for `key` if a WebSocket client is
    /// registered for it and the refcount is not already held (see
    /// [`LocalSubscribers::client_interest`]).
    ///
    /// `add` takes the refcount (`InterestManager::add_local_client`) and is
    /// called while the contract's entry is locked, so a concurrent removal of
    /// the last client cannot hand back a refcount before it has been taken.
    /// Returns `add`'s result when it ran, `None` when nothing was taken: no
    /// client is registered (it unsubscribed or disconnected before the
    /// subscribe completed, or it never registered), or the clients already
    /// hold it. The hold is recorded even when `add` returns `false` (the node
    /// was already interested): the refcount was still counted.
    pub fn take_client_interest(
        &self,
        key: &ContractKey,
        add: impl FnOnce(&ContractKey) -> bool,
    ) -> Option<bool> {
        let mut entry = self.client_subscriptions.get_mut(key.id())?;
        if entry.clients.is_empty() || entry.client_interest.is_some() {
            return None;
        }
        let became_interested = add(key);
        entry.client_interest = Some(*key);
        Some(became_interested)
    }

    /// Remove a client subscription.
    /// Returns true if this was the last client subscription for this contract.
    ///
    /// Test-only: it discards the clients' interest refcount the last client
    /// hands back. Production removes through
    /// [`Self::remove_client_from_contracts`], which returns it for release.
    #[cfg(test)]
    pub fn remove_client_subscription(
        &self,
        instance_id: &ContractInstanceId,
        client_id: crate::client_events::ClientId,
    ) -> bool {
        self.remove_client_subscription_releasing(instance_id, client_id)
            .0
    }

    /// Remove a client subscription. Returns whether it was the last local
    /// subscription for the contract, and the clients' interest refcount when
    /// this was the last WebSocket client (the caller must release it).
    fn remove_client_subscription_releasing(
        &self,
        instance_id: &ContractInstanceId,
        client_id: crate::client_events::ClientId,
    ) -> (bool, Option<ContractKey>) {
        let mut no_more_subscriptions = false;
        let mut released_interest = None;

        if let Some(mut clients) = self.client_subscriptions.get_mut(instance_id) {
            clients.clients.remove(&client_id);
            clients.tentative.remove(&client_id);
            if clients.clients.is_empty() {
                released_interest = clients.client_interest.take();
            }
            // `is_empty` counts delegates too, so a contract a delegate still
            // holds keeps its entry when its last WebSocket client leaves.
            if clients.is_empty() {
                no_more_subscriptions = true;
            }
        }

        if no_more_subscriptions {
            // Conditional: a delegate subscription landing after the guard was
            // dropped must not be deleted with the entry.
            self.client_subscriptions
                .remove_if(instance_id, |_, subscribers| subscribers.is_empty());
        }

        debug!(
            contract = %instance_id,
            %client_id,
            no_more_subscriptions,
            released_interest = released_interest.is_some(),
            "remove_client_subscription: removed"
        );

        (no_more_subscriptions, released_interest)
    }

    /// Whether `client_id` is registered for the contract.
    pub(crate) fn is_client_subscribed(
        &self,
        instance_id: &ContractInstanceId,
        client_id: crate::client_events::ClientId,
    ) -> bool {
        self.client_subscriptions
            .get(instance_id)
            .is_some_and(|entry| entry.clients.contains(&client_id))
    }

    /// Whether no request has established `client_id`'s subscription yet.
    #[cfg(test)]
    pub(crate) fn is_client_subscription_tentative(
        &self,
        instance_id: &ContractInstanceId,
        client_id: crate::client_events::ClientId,
    ) -> bool {
        self.client_subscriptions
            .get(instance_id)
            .is_some_and(|entry| entry.tentative.contains_key(&client_id))
    }

    /// Check if there are any local subscriptions for a contract: a WebSocket
    /// client or a delegate on this node (#4669).
    pub fn has_client_subscriptions(&self, instance_id: &ContractInstanceId) -> bool {
        self.client_subscriptions
            .get(instance_id)
            .map(|clients| !clients.is_empty())
            .unwrap_or(false)
    }

    /// Register one delegate subscription to `contract` as local demand
    /// (#4669): from here on the contract counts exactly as if a WebSocket
    /// client were subscribed to it.
    ///
    /// Called only by `contract::record_delegate_demand`, paired one-for-one
    /// with the delegate interest hold it records; the hold's release calls
    /// [`Self::remove_delegate_subscription`], or
    /// [`Self::remove_delegate_subscriptions`] when `UnregisterDelegate`
    /// discharges a delegate's holds together. Not idempotent, deliberately: it
    /// counts holds, and a node holds at most one per `(contract, delegate)`.
    pub(crate) fn add_delegate_subscription(&self, contract: &ContractKey) {
        let delegates = {
            let mut cache = self.hosting_cache.write();
            let delegates = {
                let mut entry = self.client_subscriptions.entry(*contract.id()).or_default();
                entry.delegates += 1;
                entry.delegates
            };
            cache.clear_abandonment(contract);
            delegates
        };
        debug!(
            contract = %contract,
            delegates,
            "add_delegate_subscription: registered"
        );
    }

    /// Release one delegate subscription registered by
    /// [`Self::add_delegate_subscription`]. Saturates at zero, so a release
    /// that finds nothing (an eviction teardown already cleared the entry) is a
    /// no-op.
    ///
    /// A caller releasing several contracts in a row (`UnregisterDelegate`, up
    /// to `MAX_CONTRACT_SUBSCRIPTIONS_PER_DELEGATE`) must not loop over this
    /// method: use [`Self::remove_delegate_subscriptions`], which holds the
    /// Tier-0 ceiling once for the whole batch (#6745).
    pub(crate) fn remove_delegate_subscription(&self, contract: &ContractKey) {
        // One contract is a batch of one: it drops at most one contract into
        // Tier 0, so the `> 1` threshold in the batch path never raises
        // `tier0_count_cap` for it. Sharing one body keeps the two from drifting.
        self.remove_delegate_subscriptions(std::slice::from_ref(contract));
    }

    /// Release a batch of delegate subscriptions, each registered by
    /// [`Self::add_delegate_subscription`], as ONE hosting event (#6745).
    ///
    /// Does what releasing each contract singly would, except that the Tier-0
    /// count ceiling is held once for the whole batch when more than one hosted
    /// contract became unsubscribed, the same as
    /// `remove_client_from_all_subscriptions` and
    /// `expire_stale_downstream_subscribers`. Without the hold, an
    /// `UnregisterDelegate` on a node at its Tier-0 bound drops every contract
    /// the delegate held into Tier 0 together and the next sweep sheds the
    /// excess unpaced (the cliff #6737's batch hold prevents).
    ///
    /// `hosting_cache.write()` is held from the first release to the hold, so
    /// no concurrent writer can shed the newly unsubscribed excess before the
    /// ceiling is raised. Lock order is `hosting_cache` -> `client_subscriptions`
    /// / `downstream_subscribers`, as in the other batch paths.
    pub(crate) fn remove_delegate_subscriptions(&self, contracts: &[ContractKey]) {
        if contracts.is_empty()
            || !contracts.iter().any(|c| {
                self.client_subscriptions
                    .get(c.id())
                    .is_some_and(|e| e.delegates > 0)
            })
        {
            return;
        }
        let mut to_persist = Vec::new();
        {
            let mut cache = self.hosting_cache.write();
            let mut hosted_newly_unsubscribed = 0usize;
            for contract in contracts {
                let became_empty = match self.client_subscriptions.get_mut(contract.id()) {
                    Some(mut entry) if entry.delegates > 0 => {
                        entry.delegates -= 1;
                        entry.is_empty()
                    }
                    Some(_) | None => continue,
                };
                if became_empty {
                    self.client_subscriptions
                        .remove_if(contract.id(), |_, subscribers| subscribers.is_empty());
                }
                debug!(
                    contract = %contract,
                    became_empty,
                    "remove_delegate_subscriptions: released"
                );
                if became_empty && !self.contract_in_use(contract) && cache.contains(contract) {
                    hosted_newly_unsubscribed += 1;
                    let had_entry = cache
                        .get(contract)
                        .is_some_and(|e| e.abandoned_at.is_none());
                    cache.record_abandonment(contract);
                    if had_entry {
                        cache.take_access_persist_due(contract, Duration::ZERO);
                        to_persist.push(*contract);
                    }
                }
            }
            if hosted_newly_unsubscribed > 1 {
                self.hold_excess_tier0_count_locked(&mut cache);
            }
        }
        for contract in &to_persist {
            self.persist_last_access_ms(contract, None, None);
        }
    }

    /// Whether `client_id`'s disconnect has been swept already, so a
    /// subscription registered for it now would never be cleaned up.
    pub fn is_client_disconnected(&self, client_id: crate::client_events::ClientId) -> bool {
        self.disconnected_clients
            .lock()
            .members
            .contains(&client_id)
    }

    /// Remove a client from ALL its subscriptions (used when client disconnects).
    pub fn remove_client_from_all_subscriptions(
        &self,
        client_id: crate::client_events::ClientId,
    ) -> ClientDisconnectResult {
        // Record the disconnect BEFORE sweeping. A registration that lands
        // after the sweep checks this record (`is_client_disconnected`) and
        // undoes itself; one that landed before it is found by the sweep.
        self.disconnected_clients.lock().insert(client_id);

        let removal = self.remove_client_from_contracts(client_id, None);

        debug!(
            %client_id,
            affected_count = removal.affected_contracts.len(),
            released_interests = removal.released_interests.len(),
            "remove_client_from_all_subscriptions: removed"
        );

        ClientDisconnectResult {
            affected_contracts: removal.affected_contracts,
            released_interests: removal.released_interests,
        }
    }

    /// Remove one client's subscription to one contract, leaving the client's
    /// other subscriptions and every other subscriber untouched (a client's
    /// `ContractRequest::Unsubscribe`).
    ///
    /// Does the same per-contract bookkeeping as
    /// [`Self::remove_client_from_all_subscriptions`], through the same code,
    /// but does not record the client as disconnected.
    pub fn remove_client_from_contract(
        &self,
        instance_id: &ContractInstanceId,
        client_id: crate::client_events::ClientId,
    ) -> ClientUnsubscribeResult {
        let removal = self.remove_client_from_contracts(client_id, Some(instance_id));
        let result = ClientUnsubscribeResult {
            was_subscribed: removal.removed > 0,
            contract: removal.affected_contracts.into_iter().next(),
            released_interest: removal.released_interests.into_iter().next(),
        };
        debug!(
            contract = %instance_id,
            %client_id,
            was_subscribed = result.was_subscribed,
            resolved_key = result.contract.is_some(),
            "remove_client_from_contract: removed"
        );
        result
    }

    /// Remove `client_id` from the subscriptions it holds, all of them or only
    /// `only`'s, and do the hosting bookkeeping for each contract that leaves
    /// with no local demand (abandonment, last-access persistence, Tier-0 hold).
    ///
    /// Returns how many subscriptions were removed, the full keys of the
    /// affected contracts that could be resolved (for the upstream-teardown
    /// check), and the clients' interest refcounts handed back for release.
    fn remove_client_from_contracts(
        &self,
        client_id: crate::client_events::ClientId,
        only: Option<&ContractInstanceId>,
    ) -> ClientRemoval {
        let holds = |id: &ContractInstanceId, subs: &LocalSubscribers| {
            only.is_none_or(|only| only == id) && subs.clients.contains(&client_id)
        };

        let mut removed = 0usize;
        let mut affected_contracts = Vec::new();
        let mut released_interests = Vec::new();
        let mut to_persist = Vec::new();

        // Fast read-only pre-check: avoid taking the exclusive `hosting_cache.write()`
        // lock when this client holds no matching subscription at all.
        let has_any = match only {
            Some(id) => self
                .client_subscriptions
                .get(id)
                .is_some_and(|entry| holds(id, entry.value())),
            None => self
                .client_subscriptions
                .iter()
                .any(|entry| holds(entry.key(), entry.value())),
        };
        if has_any {
            // Hold `hosting_cache.write()` across the batch subscription
            // removal, in-memory abandonment, and Tier-0 cap hold (strictly
            // obeying lock order: `hosting_cache` -> `active_subscriptions` ->
            // `client_subscriptions` / `downstream_subscribers`). This prevents
            // a concurrent write from bulk-shedding newly-unsubscribed excess
            // mid-loop.
            let mut cache = self.hosting_cache.write();

            // Find all matching contracts where this client is subscribed
            // (sorted for deterministic output order).
            let mut instance_ids_with_client: Vec<ContractInstanceId> = match only {
                Some(id) => self
                    .client_subscriptions
                    .get(id)
                    .filter(|entry| holds(id, entry.value()))
                    .map(|_| vec![*id])
                    .unwrap_or_default(),
                None => self
                    .client_subscriptions
                    .iter()
                    .filter(|entry| holds(entry.key(), entry.value()))
                    .map(|entry| *entry.key())
                    .collect(),
            };
            instance_ids_with_client.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));

            if !instance_ids_with_client.is_empty() {
                removed = instance_ids_with_client.len();
                for instance_id in &instance_ids_with_client {
                    let (_, released) =
                        self.remove_client_subscription_releasing(instance_id, client_id);
                    released_interests.extend(released);
                }

                // Resolve full `ContractKey`s only for the client's affected
                // instance IDs (bounded by `instance_ids_with_client.len()`,
                // stopping early once every ID is matched).
                let wanted: std::collections::HashSet<ContractInstanceId> =
                    instance_ids_with_client.iter().copied().collect();
                // A released interest carries the key it was taken under, so a
                // contract whose subscription lease and cached copy are both
                // gone still resolves.
                let mut key_by_id: std::collections::HashMap<ContractInstanceId, ContractKey> =
                    released_interests
                        .iter()
                        .map(|key: &ContractKey| (*key.id(), *key))
                        .collect();
                for entry in self.active_subscriptions.iter() {
                    if key_by_id.len() == wanted.len() {
                        break;
                    }
                    let id = *entry.key().id();
                    if wanted.contains(&id) {
                        key_by_id.entry(id).or_insert(*entry.key());
                        if key_by_id.len() == wanted.len() {
                            break;
                        }
                    }
                }
                if key_by_id.len() < wanted.len() {
                    for key in cache.iter() {
                        let id = *key.id();
                        if wanted.contains(&id) {
                            key_by_id.entry(id).or_insert(key);
                            if key_by_id.len() == wanted.len() {
                                break;
                            }
                        }
                    }
                }

                let mut hosted_newly_unsubscribed = 0usize;
                for instance_id in instance_ids_with_client {
                    if let Some(contract) = key_by_id.get(&instance_id).copied() {
                        if !self.contract_in_use(&contract) && cache.contains(&contract) {
                            hosted_newly_unsubscribed += 1;
                            let had_entry = cache
                                .get(&contract)
                                .is_some_and(|e| e.abandoned_at.is_none());
                            cache.record_abandonment(&contract);
                            if had_entry {
                                cache.take_access_persist_due(&contract, Duration::ZERO);
                                to_persist.push(contract);
                            }
                        }
                        affected_contracts.push(contract);
                    }
                }

                if hosted_newly_unsubscribed > 1 {
                    self.hold_excess_tier0_count_locked(&mut cache);
                }
            }
        }

        for contract in &to_persist {
            self.persist_last_access_ms(contract, None, None);
        }

        ClientRemoval {
            removed,
            affected_contracts,
            released_interests,
        }
    }

    // =========================================================================
    // Downstream Subscriber Tracking
    // =========================================================================

    /// Record that a downstream peer is subscribed to a contract we host.
    ///
    /// Returns `AddSubscriberOutcome` so callers can distinguish a
    /// genuine NewAdd (counts as fresh demand for governance scoring)
    /// from a Renewal (lease-extension only — must NOT count as fresh
    /// demand, otherwise a peer churning subscriptions every 2 minutes
    /// would pad a contract's `benefit_score` by `0.1 × 30 = 3.0` per
    /// hour, the Sybil-resistance equivalent of 30 distinct subscribers
    /// for a single rotating peer). See `Ring::add_downstream_subscriber`
    /// for the caller-side gating.
    #[cfg(test)] // The unchecked insert: tests only; production uses `_if_hosted`.
    pub fn add_downstream_subscriber(
        &self,
        contract: &ContractKey,
        peer: PeerKey,
    ) -> AddSubscriberOutcome {
        let mut cache = self.hosting_cache.write();
        let mut entry = self.downstream_subscribers.entry(*contract).or_default();
        let is_new = !entry.contains_key(&peer);
        if is_new && entry.len() >= MAX_DOWNSTREAM_SUBSCRIBERS_PER_CONTRACT {
            tracing::warn!(
                contract = %contract,
                limit = MAX_DOWNSTREAM_SUBSCRIBERS_PER_CONTRACT,
                "Downstream subscriber limit reached, rejecting peer"
            );
            return AddSubscriberOutcome::Rejected;
        }
        entry.insert(peer, self.time_source.now());
        drop(entry);
        if is_new {
            cache.clear_abandonment(contract);
            AddSubscriberOutcome::NewAdd
        } else {
            AddSubscriberOutcome::Renewal
        }
    }

    /// [`Self::add_downstream_subscriber`], but only while `contract` is in the
    /// hosting cache; returns `None` (registering nothing) otherwise. The check
    /// and the insert happen under the hosting-cache write lock, which eviction
    /// also takes, so a contract cannot be evicted between them.
    pub fn add_downstream_subscriber_if_hosted(
        &self,
        contract: &ContractKey,
        peer: PeerKey,
    ) -> Option<AddSubscriberOutcome> {
        // A renewal (the peer is already tracked) only needs the cache read
        // lock: holding it excludes eviction, which takes the write lock, and
        // renewals are the common case.
        {
            let cache = self.hosting_cache.read();
            if !cache.contains(contract) {
                return None;
            }
            if let Some(mut peers) = self.downstream_subscribers.get_mut(contract) {
                if let Some(lease) = peers.get_mut(&peer) {
                    *lease = self.time_source.now();
                    return Some(AddSubscriberOutcome::Renewal);
                }
            }
        }
        let mut cache = self.hosting_cache.write();
        if !cache.contains(contract) {
            return None;
        }
        let mut entry = self.downstream_subscribers.entry(*contract).or_default();
        let is_new = !entry.contains_key(&peer);
        if is_new && entry.len() >= MAX_DOWNSTREAM_SUBSCRIBERS_PER_CONTRACT {
            tracing::warn!(
                contract = %contract,
                limit = MAX_DOWNSTREAM_SUBSCRIBERS_PER_CONTRACT,
                "Downstream subscriber limit reached, rejecting peer"
            );
            return Some(AddSubscriberOutcome::Rejected);
        }
        entry.insert(peer, self.time_source.now());
        drop(entry);
        Some(if is_new {
            cache.clear_abandonment(contract);
            AddSubscriberOutcome::NewAdd
        } else {
            AddSubscriberOutcome::Renewal
        })
    }

    /// Renew a downstream peer's subscription lease.
    /// Returns false if the peer is not currently tracked.
    #[allow(dead_code)] // Only used in tests
    pub fn renew_downstream_subscriber(&self, contract: &ContractKey, peer: &PeerKey) -> bool {
        if let Some(mut peers) = self.downstream_subscribers.get_mut(contract) {
            if peers.contains_key(peer) {
                peers.insert(peer.clone(), self.time_source.now());
                return true;
            }
        }
        false
    }

    /// Remove a downstream peer's subscription for a contract.
    /// Returns true if the peer was found and removed.
    pub fn remove_downstream_subscriber(&self, contract: &ContractKey, peer: &PeerKey) -> bool {
        if !self
            .downstream_subscribers
            .get(contract)
            .is_some_and(|peers| peers.contains_key(peer))
        {
            return false;
        }
        let (removed, persist) = {
            let mut cache = self.hosting_cache.write();
            let removed = if let Some(mut peers) = self.downstream_subscribers.get_mut(contract) {
                peers.remove(peer).is_some()
            } else {
                false
            };
            let persist = if removed {
                // Remove the map entry if no peers remain
                self.downstream_subscribers
                    .remove_if(contract, |_, peers| peers.is_empty());
                // If the contract has just transitioned to no-longer-in-use, record
                // abandonment while holding `hosting_cache.write()` so a concurrent
                // subscribe cannot interleave. A single remote Unsubscribe drops at
                // most one contract, so it never creates a bulk-eviction cliff and
                // does not raise `tier0_count_cap`.
                self.maybe_record_abandonment_in_memory_locked(&mut cache, contract)
            } else {
                false
            };
            (removed, persist)
        };
        if persist {
            self.persist_last_access_ms(contract, None, None);
        }
        removed
    }

    /// Check whether any downstream peers are subscribed to this contract.
    pub fn has_downstream_subscribers(&self, contract: &ContractKey) -> bool {
        self.downstream_subscribers
            .get(contract)
            .is_some_and(|peers| !peers.is_empty())
    }

    /// Lease-valid downstream subscriber peer keys for `contract`.
    ///
    /// Returns the `PeerKey`s of downstream peers whose subscription lease is
    /// still active (renewed within `SUBSCRIPTION_LEASE_DURATION`), WITHOUT
    /// mutating the map — mirrors the read-only lease check in
    /// [`downstream_subscriber_count`](Self::downstream_subscriber_count) /
    /// `expire_stale_downstream_subscribers`, so a contract whose leases have all
    /// gone stale (but not yet been swept) reports none.
    ///
    /// Used by the reconcile input-builder (keystone step-2, #4642) to apply the
    /// piece-D **strictly-farther** filter: a downstream subscriber counts as
    /// live demand only if it is farther from the contract key than this peer
    /// (the closer/upstream one is excluded, so mutual co-hosts cannot perpetuate
    /// each other's leases). This accessor returns the raw lease-valid set; the
    /// caller resolves each peer's location and applies the distance filter.
    pub(crate) fn downstream_subscriber_peers(&self, contract: &ContractKey) -> Vec<PeerKey> {
        let now = self.time_source.now();
        self.downstream_subscribers
            .get(contract)
            .map(|peers| {
                peers
                    .iter()
                    .filter(|(_, last_renewed)| {
                        now.duration_since(**last_renewed) < SUBSCRIPTION_LEASE_DURATION
                    })
                    .map(|(peer, _)| peer.clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Whether something still depends on this node hosting `contract` — a
    /// live local client subscription or a downstream peer subscriber. Used
    /// to gate hosting-cache eviction reclamation: a contract that is in
    /// use must NOT have its on-disk state/code deleted.
    ///
    /// **Why `is_subscribed` (this node's own upstream subscription) is NOT
    /// included.** It would seem natural to also exempt contracts the node
    /// is actively subscribed to. But `contract_in_use` now *gates* renewal:
    /// `contracts_needing_renewal` section 1 renews a soon-to-expire lease
    /// only while `contract_in_use` is true. If `is_subscribed` counted as
    /// in-use, a subscribed contract would renew its own lease, which keeps
    /// the subscription alive, which keeps `is_subscribed` (and therefore
    /// `contract_in_use`) true — a self-renewing loop with no external
    /// demand. That is exactly the #3763 renewal storm the interest gate
    /// exists to stop, reintroduced through the back door; the exemption
    /// would also be effectively unbounded, blocking reclamation
    /// indefinitely, which violates the cleanup-exemption rule in `AGENTS.md`
    /// (exemptions must be bounded). Local-client subscriptions and
    /// downstream subscribers represent real external demand: WebSocket client
    /// subscriptions expire on disconnect; downstream subscribers expire via
    /// `expire_stale_downstream_subscribers` after `SUBSCRIPTION_LEASE_DURATION`
    /// without renewal.
    ///
    /// A delegate's subscription counts as a local client's (#4669) and is NOT
    /// time-bounded yet: it ends on `UnregisterDelegate`, contract removal,
    /// notification-channel close, the per-delegate cap
    /// (`MAX_CONTRACT_SUBSCRIPTIONS_PER_DELEGATE`) or subscriber-primary
    /// eviction, and an inactivity horizon is the unbuilt sleep/wake half of
    /// #4669. It is still not an eviction exemption: it orders the contract in
    /// the local tier, and an over-budget node sheds it as a last resort
    /// (`sync_interest_for_evicted_in_use` then releases it).
    ///
    /// The narrow case "subscribed but no local interest" is handled by the
    /// orphaned upstream subscription lapsing, not by carrying an unbounded GC
    /// exemption here: a lease is renewed only for demand, and the hosting
    /// sweep retracts the advertisement on the first pass after the lease ends
    /// (`InterestManager::reconcile_with_hosting`, #5782).
    pub fn contract_in_use(&self, contract: &ContractKey) -> bool {
        self.has_client_subscriptions(contract.id()) || self.has_downstream_subscribers(contract)
    }

    /// The instance ids of every contract [`contract_in_use`](Self::contract_in_use)
    /// currently holds true for, i.e. the exact same two demand sources that
    /// method counts.
    ///
    /// Exists because the compiled-module cache is keyed by CODE hash rather
    /// than by contract instance (#5268), so its interest predicate has to ask
    /// "is ANY in-use contract running this code?" — a question no per-key
    /// lookup can answer. Enumerating the (small) in-use set and mapping it
    /// through the contract store's instance index is far cheaper than scanning
    /// the whole index. See `RuntimePool`'s `InUseCodeHashes`.
    pub(crate) fn in_use_contract_ids(&self) -> Vec<ContractInstanceId> {
        let mut ids: Vec<ContractInstanceId> = self
            .client_subscriptions
            .iter()
            .filter(|entry| !entry.value().is_empty())
            .map(|entry| *entry.key())
            .collect();
        ids.extend(
            self.downstream_subscribers
                .iter()
                .filter(|entry| !entry.value().is_empty())
                .map(|entry| *entry.key().id()),
        );
        ids
    }

    /// The SPLIT genuine-demand counts pinning `contract`:
    /// `(local_client_subscriptions, downstream_subscribers)`, where a local
    /// subscription is a WebSocket client's or a delegate's (#4669). This is the
    /// subscriber-primary eviction key (#4642, Ian's confirmed ordering): the
    /// cache orders victims ascending by `(local, downstream, recency_seq, key)`,
    /// so a contract THIS node's own client is subscribed to (local >= 1) is
    /// evicted LAST. Aligned with [`contract_in_use`](Self::contract_in_use) BY
    /// CONSTRUCTION — it counts the exact same two sources, so `local + downstream
    /// == 0` iff `!contract_in_use(k)`, keeping retention and the collapse/renewal
    /// decision in agreement (per the piece-D source). Counts ALL downstream
    /// entries (no lease filter, matching `has_downstream_subscribers`) so the
    /// count equals `contract_in_use` exactly; the periodic
    /// `expire_stale_downstream_subscribers` sweep keeps the map fresh.
    pub(crate) fn local_and_downstream_counts(&self, contract: &ContractKey) -> (usize, usize) {
        let local = self
            .client_subscriptions
            .get(contract.id())
            .map(|c| c.len())
            .unwrap_or(0);
        let downstream = self
            .downstream_subscribers
            .get(contract)
            .map(|peers| peers.len())
            .unwrap_or(0);
        (local, downstream)
    }

    /// Keep `contract` from being evicted as unsubscribed until the returned
    /// hold is dropped (at most [`subscriber_hold::SUBSCRIBER_HOLD_MAX`]), while
    /// a relayed SUBSCRIBE fetches it and records its subscriber. `None` when
    /// too many contracts are held already.
    pub(crate) fn hold_for_subscriber(
        &self,
        contract: &ContractInstanceId,
    ) -> Option<SubscriberHold> {
        let holds = self.hosting_cache.read().subscriber_holds().clone();
        holds.acquire(*contract, self.time_source.now())
    }

    #[cfg(test)]
    pub(crate) fn subscriber_hold_count(&self) -> usize {
        self.hosting_cache.read().subscriber_holds().len()
    }

    /// Complete a subscriber-primary eviction that shed a still-in-use contract
    /// (#4642, invariant 3): drop every subscription record that keeps
    /// `contract_in_use(key)` true, so the disk-reclamation funnel
    /// (`reclaim_evicted_contract` → `RuntimePool::remove_contract`) actually
    /// frees the on-disk state instead of skipping it forever. Called ONLY for
    /// the `evicted_in_use` subset (victims that were subscribed at eviction-
    /// decision time), so a zero-subscriber eviction is untouched and — crucially
    /// — a contract that gained a fresh subscriber AFTER it was evicted as
    /// zero-subscriber is NOT torn down here (the re-host / re-subscribe guards in
    /// `RuntimePool::remove_contract` handle that race).
    ///
    /// Clears, in order:
    /// - `downstream_subscribers[key]` — the peer subscription leases. Downstream
    ///   re-home, when demand persists, happens through the interest-gated
    ///   renewal loop (ring-routed via `k_closest_potentially_hosting`), NOT from
    ///   here — this PR builds no proactive re-home signal.
    /// - `client_subscriptions[key.id()]` — local WebSocket client subscriptions.
    ///   Delegate subscriptions in the same entry are left for the consumer,
    ///   which releases their interest holds (see
    ///   [`EvictedInUseTeardown::delegate_subscription_count`]); after that
    ///   release the entry is gone too.
    ///   Under the fewest-`(local, downstream)` ordering a contract with LOCAL
    ///   subscriptions is only ever a victim in the all-local-subscribed extreme
    ///   (every eligible contract carries a local subscriber and the peer is still
    ///   over budget), so this is a no-op in the common case and, in that extreme,
    ///   silently STRANDS the local client. That is the accepted last-resort
    ///   behavior — there is deliberately no client-notification surface (out of
    ///   scope; see hosting-invariants invariant 3).
    /// - the active upstream subscription lease (`unsubscribe`), so
    ///   `contracts_needing_renewal` section 1 (active-subscription renewal, gated
    ///   on `contract_in_use`) does not immediately re-drive the torn-down
    ///   contract; clearing `client_subscriptions` likewise stops section 2
    ///   (client-subscription re-subscribe) from re-driving it.
    ///
    /// Returns the removed subscription state so the eviction CONSUMER can
    /// replay the identical removals against the `InterestManager` (which lives
    /// on `OpManager`, not here) via
    /// [`InterestManager::remove_evicted_in_use`](crate::ring::interest::InterestManager::remove_evicted_in_use);
    /// otherwise ghost `interested_peers` / `peer_contracts` / local-client
    /// refcount entries survive and mis-target UPDATE broadcasts /
    /// inflate upstream interest counts (PR #4734 Fix 1). See
    /// [`EvictedInUseTeardown`].
    ///
    /// Idempotent and safe to call on an already-clean key (each removal is a
    /// no-op when absent).
    fn teardown_evicted_in_use_contract(&self, key: &ContractKey) -> EvictedInUseTeardown {
        let downstream_peers: Vec<PeerKey> = self
            .downstream_subscribers
            .remove(key)
            .map(|(_, peers)| peers.into_keys().collect())
            .unwrap_or_default();
        // WebSocket clients are removed here. Delegate subscriptions are NOT:
        // each is backed by a delegate interest hold, and the consumer releases
        // this node's holds on the contract
        // (`operations::sync_interest_for_evicted_in_use`), which decrements
        // this count through `remove_delegate_subscription` and the
        // `InterestManager` refcount together, one decrement per hold. So the
        // count and the holds cannot drift apart, which zeroing the count here
        // would allow. What is NOT protected: a delegate subscribe that records
        // a hold between this teardown and the consumer's release loses it to
        // that release (its demand is shed with the contract, consistently);
        // one whose increment lands before the release and whose hold lands
        // after keeps both, so the contract stays in use with no cached copy
        // until that delegate's subscription ends. Both windows are inside one
        // task's eviction handling. A wider window of the same shape: a
        // delegate subscribing through the local-state branch after the
        // eviction but before the (fire-and-forget) reclamation registers
        // demand for a contract with state on disk and no cache entry, so it
        // is in use, not rankable for eviction, and its reclamation is
        // re-queued until that delegate's subscription ends. The same
        // client-subscription-only shape `phantom_in_use_count` already
        // describes for WebSocket clients, bounded per delegate by
        // `MAX_CONTRACT_SUBSCRIPTIONS_PER_DELEGATE`.
        // The WebSocket clients hold one interest refcount between them
        // (`LocalSubscribers::client_interest`), so that is what the consumer
        // releases, not one per client.
        let (client_count, client_interest_count, delegate_subscription_count) =
            match self.client_subscriptions.get_mut(key.id()) {
                Some(mut subscribers) => {
                    let clients = std::mem::take(&mut subscribers.clients).len();
                    subscribers.tentative.clear();
                    let interest = usize::from(subscribers.client_interest.take().is_some());
                    (clients, interest, subscribers.delegates)
                }
                None => (0, 0, 0),
            };
        self.client_subscriptions
            .remove_if(key.id(), |_, subscribers| subscribers.is_empty());
        // Drop our own upstream lease too (same as the sweep loop's belt-and-
        // suspenders `ring.unsubscribe`), so renewal section 1 won't re-drive it.
        self.unsubscribe(key);
        let had_downstream = !downstream_peers.is_empty();
        let had_client = client_count > 0;
        if had_downstream || had_client || delegate_subscription_count > 0 {
            debug!(
                contract = %key,
                had_downstream,
                had_client,
                delegate_subscription_count,
                "Tore down subscription state for a subscriber-primary eviction \
                 (#4642 invariant 3); disk reclamation can now proceed"
            );
        }
        EvictedInUseTeardown {
            key: *key,
            downstream_peers,
            client_interest_count,
            delegate_subscription_count,
        }
    }

    /// Hook called from every code path that removes an "in-use" signal
    /// (client subscription, downstream subscriber, or stale-expiry of
    /// either). If the contract has just transitioned to no-longer-in-use,
    /// record abandonment in the hosting cache: `record_abandonment` resets the
    /// entry's recency to the current frontier at termination, so under the next
    /// over-budget sweep the formerly-subscribed contract sorts LAST (freshest
    /// recency) and survives longest — it is NOT evicted first. This stops it
    /// being shed for an old last-read it accrued while parked in the
    /// subscription tier (see `record_abandonment` /
    /// `record_abandonment_resets_recency_at_subscription_termination`).
    ///
    /// Idle persistence is preserved: this changes eviction *order*, not
    /// eviction *eligibility*. A contract with no budget pressure on it
    /// stays cached regardless.
    ///
    /// Record abandonment in `cache` when `contract` is no longer in use,
    /// returning whether `last_access_ms` persistence is needed after the lock
    /// is released.
    ///
    /// Callers must already hold `hosting_cache.write()` across both their
    /// subscription-map mutation and this check, with any DashMap guard dropped
    /// beforehand (canonical lock order: `hosting_cache` -> subscription maps).
    fn maybe_record_abandonment_in_memory_locked(
        &self,
        cache: &mut HostingCache<DynTimeSource>,
        contract: &ContractKey,
    ) -> bool {
        if self.contract_in_use(contract) {
            return false;
        }
        let had_entry = cache
            .get(contract)
            .is_some_and(|e| e.abandoned_at.is_none());
        cache.record_abandonment(contract);
        if had_entry {
            cache.take_access_persist_due(contract, Duration::ZERO);
        }
        had_entry
    }

    /// Persist a refreshed `last_access_ms` (and optional `access_type` /
    /// `local_client_access` flag) into redb `HOSTING_METADATA_TABLE` so
    /// restarts preserve accurate idle age for local-cache reads, local-client
    /// accesses, and subscription abandonments.
    fn persist_last_access_ms(
        &self,
        key: &ContractKey,
        access_type_override: Option<u8>,
        local_client_access: Option<bool>,
    ) {
        if let Some(storage) = self.storage.read().as_ref() {
            #[cfg(feature = "redb")]
            {
                if let Ok(Some(mut metadata)) = storage.get_hosting_metadata(key) {
                    let now_ms = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_millis() as u64;
                    metadata.last_access_ms = now_ms;
                    if let Some(at) = access_type_override {
                        metadata.access_type = at;
                    }
                    if let Some(true) = local_client_access {
                        metadata.local_client_access = true;
                    }
                    if let Err(e) = storage.store_hosting_metadata(key, metadata) {
                        tracing::warn!(
                            contract = %key,
                            error = %e,
                            "Failed to persist refreshed hosting metadata access timestamp"
                        );
                    }
                }
            }
            #[cfg(all(feature = "sqlite", not(feature = "redb")))]
            {
                let _ = (key, access_type_override, local_client_access, storage);
            }
        }
    }

    /// Remove downstream subscribers whose leases have expired.
    /// Returns each affected contract paired with the number of expired peers.
    pub fn expire_stale_downstream_subscribers(&self) -> Vec<(ContractKey, usize)> {
        if self.downstream_subscribers.is_empty() {
            return Vec::new();
        }
        let now = self.time_source.now();

        // Read-only pre-scan: avoid acquiring `hosting_cache.write()` on quiet
        // 30 s maintenance ticks when zero downstream leases have expired.
        let candidate_keys: Vec<ContractKey> = self
            .downstream_subscribers
            .iter()
            .filter(|entry| {
                entry.value().values().any(|last_renewed| {
                    now.duration_since(*last_renewed) >= SUBSCRIPTION_LEASE_DURATION
                })
            })
            .map(|entry| *entry.key())
            .collect();
        if candidate_keys.is_empty() {
            return Vec::new();
        }

        let mut expired_counts = Vec::new();
        let mut to_persist = Vec::new();

        // Hold `hosting_cache.write()` across batch lease expiry, in-memory
        // abandonment, and Tier-0 cap hold (strictly obeying lock order:
        // `hosting_cache` -> `downstream_subscribers`). This prevents a
        // concurrent write from bulk-shedding newly-unsubscribed excess
        // mid-loop before the hold is installed.
        {
            let mut cache = self.hosting_cache.write();
            let mut hosted_newly_unsubscribed = 0usize;
            for key in candidate_keys {
                let became_empty =
                    if let Some(mut peers) = self.downstream_subscribers.get_mut(&key) {
                        let before = peers.len();
                        peers.retain(|_, last_renewed| {
                            now.duration_since(*last_renewed) < SUBSCRIPTION_LEASE_DURATION
                        });
                        let expired = before - peers.len();
                        if expired > 0 {
                            expired_counts.push((key, expired));
                        }
                        let empty = peers.is_empty();
                        if empty {
                            drop(peers);
                            self.downstream_subscribers
                                .remove_if(&key, |_, peers| peers.is_empty());
                        }
                        empty
                    } else {
                        false
                    };
                if became_empty && !self.contract_in_use(&key) && cache.contains(&key) {
                    hosted_newly_unsubscribed += 1;
                    let had_entry = cache.get(&key).is_some_and(|e| e.abandoned_at.is_none());
                    cache.record_abandonment(&key);
                    if had_entry {
                        cache.take_access_persist_due(&key, Duration::ZERO);
                        to_persist.push(key);
                    }
                }
            }

            if hosted_newly_unsubscribed > 1 {
                self.hold_excess_tier0_count_locked(&mut cache);
            }
        }

        for key in &to_persist {
            self.persist_last_access_ms(key, None, None);
        }

        expired_counts
    }

    /// Check if a contract has no local clients and no downstream subscribers,
    /// meaning we can safely unsubscribe upstream.
    pub fn should_unsubscribe_upstream(&self, contract: &ContractKey) -> bool {
        if self.has_client_subscriptions(contract.id()) {
            return false;
        }
        !self.has_downstream_subscribers(contract)
    }

    /// Count of phantom in-use contracts: contracts registered as in-use via a
    /// downstream subscriber whose state is NOT present on disk
    /// (`contract_in_use && !contract_state_present`). This is the step-10 §1d
    /// falsifier — after the register-after-state fix (a hop registers a
    /// downstream only once it holds state) it should read 0. A nonzero value
    /// means a hop registered demand it cannot serve (the #4404/#4612 phantom).
    ///
    /// redb-scoped by construction: `contract_state_present` is
    /// conservative-true on sqlite, before the storage handle is set, and on
    /// store errors, so this reads 0 on those backends regardless (matching the
    /// #4610/#4612 gate's own scoping).
    ///
    /// Scans only `downstream_subscribers` (the dominant relay phantom source,
    /// gen a/d, keyed by full `ContractKey`). Client-subscription-only phantoms
    /// (gen b/c) are keyed by instance id with no full-key index and cannot be
    /// state-checked here, so they are OUT OF SCOPE for this gauge; cleaning up a
    /// client-subscription-only phantom left by a dead-end GET/PUT is DEFERRED to
    /// a future PR (the up-front client subscription currently lingers until the
    /// client disconnects).
    pub(crate) fn phantom_in_use_count(&self) -> u64 {
        // Collect keys before calling `contract_state_present` (which acquires
        // `storage.read()`) so no `downstream_subscribers` shard guard is ever
        // held across `storage` (matching `in_use_unhosted_count` below).
        let keys: Vec<ContractKey> = self
            .downstream_subscribers
            .iter()
            .map(|entry| *entry.key())
            .collect();
        keys.iter()
            .filter(|key| !self.contract_state_present(key))
            .count() as u64
    }

    /// Number of contracts that have a downstream subscriber but are not in
    /// the hosting cache. A node registers a downstream subscriber only for a
    /// contract it hosts, so this should read 0 (modulo the instant between a
    /// concurrent eviction and its teardown). Keys are collected before the
    /// cache lock is taken so no `downstream_subscribers` shard guard is held
    /// across it.
    pub fn in_use_unhosted_count(&self) -> u64 {
        let keys: Vec<ContractKey> = self
            .downstream_subscribers
            .iter()
            .map(|entry| *entry.key())
            .collect();
        let cache = self.hosting_cache.read();
        keys.iter().filter(|key| !cache.contains(key)).count() as u64
    }

    /// Reconcile the downstream-driven in-use set against the state store
    /// (#4612 root fix, option b): enforce `in-use ⇒ has-state` as a repaired
    /// invariant rather than a persistent violation.
    ///
    /// A downstream subscriber registered on a node that never fetched the
    /// contract's state (update forwarding needed the registration, so it was
    /// not skipped; registration now follows the fetch and the hosting
    /// admission, see `register_downstream_subscriber_if_hosted`) made `contract_in_use` true
    /// with nothing on disk: a "phantom host" that is advertised to neighbors
    /// (GET dead-ends, #4404) and — before the #4610/#4611 gate — stormed the
    /// summarize loop. This sweep turns each phantom into one of:
    ///
    /// - [`PhantomRepair::Fetch`]: launch a one-shot sub-op GET so the state
    ///   is actually fetched/stored and the node becomes a real host. Bounded
    ///   by `max_fetches` per sweep, [`PHANTOM_REPAIR_COOLDOWN`] between
    ///   attempts per contract (never overlapping an in-flight fetch), and
    ///   [`MAX_PHANTOM_REPAIR_ATTEMPTS`] total (bound the producer — the
    ///   #4440/#4610 storms both came from unbounded producers).
    ///
    /// Once `MAX_PHANTOM_REPAIR_ATTEMPTS` fetches fail, the sweep STOPS fetching
    /// for that contract. The #4770 *cycling* Drop stays NEUTRALIZED (step 10
    /// §1c): with the register-after-state fix a genuine phantom is
    /// unrepresentable, so an immediate drop would only churn. But the exemption
    /// is time-bounded (ring.md): a phantom whose downstream keeps RENEWING never
    /// hits the Fix-6 downstream-expiry prune, so once it is older than
    /// [`PHANTOM_ABSOLUTE_MAX_AGE`] the sweep emits a [`PhantomRepair::Drop`]
    /// (review Fix C). That drop is safe and non-cycling because a
    /// re-registration must go through `finalize_host_subscribe` (fetch-first),
    /// which registers NOTHING while the state stays unfetchable. Below the age
    /// bound the sweep survives as a rollout net for phantoms left by pre-upgrade
    /// peers; the downstream peer's own lease expiry / renewal may re-root it.
    ///
    /// Decisions are level-triggered against the state store: a contract
    /// whose state appears (this sweep's fetch, an inbound UPDATE auto-fetch,
    /// a PUT...) has its tracking cleared on the next pass, whatever wrote it.
    /// Contracts with a subscription request in flight are skipped — that
    /// flow fetches the contract itself. Client-subscription-only phantoms
    /// are not scanned: `client_subscriptions` is keyed by instance id (no
    /// key index exists) and an active client subscribe already fetches
    /// state; the dominant phantom source is the relay's downstream map.
    ///
    /// Conservative by construction: `contract_state_present` returns `true`
    /// on the sqlite backend, pre-`set_storage`, and on store errors, so no
    /// phantom is flagged (and nothing is fetched or dropped) unless a real
    /// redb store answered "absent".
    pub(crate) fn reconcile_phantom_in_use(&self, max_fetches: usize) -> Vec<PhantomRepair> {
        let now = self.time_source.now();
        let mut actions = Vec::new();
        let mut fetches = 0usize;

        let keys: Vec<ContractKey> = self
            .downstream_subscribers
            .iter()
            .map(|entry| *entry.key())
            .collect();

        // Fix 6 (step 10 §1c follow-up): prune phantom_repair tracking for keys
        // that are no longer downstream-registered. This sweep only visits
        // downstream_subscribers, so once an exhausted phantom's downstream
        // subscription expires/unsubscribes the key is never revisited again —
        // without this its phantom_repair entry would leak forever (one permanent
        // per-node entry per exhausted phantom, violating the time-bounded
        // cleanup-exemption rule). Pruning against the current downstream snapshot
        // keeps the tracking existence-bounded. Uses the snapshot (not a live
        // downstream_subscribers lock), so no cross-DashMap guard is held during
        // the retain — a phantom_repair key is created only for a key in the
        // snapshot, so any key absent from it is genuinely orphaned.
        {
            let downstream: std::collections::HashSet<ContractKey> = keys.iter().copied().collect();
            self.phantom_repair
                .retain(|key, _| downstream.contains(key));
        }

        for key in keys {
            if self.contract_state_present(&key) {
                // Invariant holds (or repair succeeded) — clear any tracking.
                self.phantom_repair.remove(&key);
                continue;
            }
            if self.pending_subscription_requests.contains(&key) {
                continue;
            }

            use dashmap::mapref::entry::Entry;
            match self.phantom_repair.entry(key) {
                Entry::Occupied(mut e) => {
                    if e.get().attempts >= MAX_PHANTOM_REPAIR_ATTEMPTS {
                        // Repair attempts exhausted. The #4770 cycling Drop stays
                        // NEUTRALIZED for the common case (step 10 §1c): with the
                        // register-after-state fix a genuine phantom is
                        // unrepresentable, so an immediate drop would only churn.
                        // BUT the exemption must be time-bounded (ring.md): a
                        // phantom whose downstream keeps RENEWING never hits the
                        // Fix-6 downstream-expiry prune, so once it is older than
                        // PHANTOM_ABSOLUTE_MAX_AGE we DROP it (review Fix C). This
                        // is safe and non-cycling because a re-registration goes
                        // through finalize_host_subscribe (fetch-first) — while the
                        // state stays unfetchable it registers NOTHING, so the
                        // phantom cannot re-form.
                        if now.duration_since(e.get().first_seen) >= PHANTOM_ABSOLUTE_MAX_AGE {
                            e.remove();
                            actions.push(PhantomRepair::Drop(key));
                        }
                        // Under the absolute-age bound: STOP fetching, do not drop
                        // (the downstream's own lease expiry / renewal may re-root
                        // it, or a later fetch could still succeed).
                        continue;
                    }
                    let entry = e.get_mut();
                    if now.duration_since(entry.last_attempt) < PHANTOM_REPAIR_COOLDOWN {
                        continue;
                    }
                    if fetches < max_fetches {
                        entry.attempts += 1;
                        entry.last_attempt = now;
                        fetches += 1;
                        actions.push(PhantomRepair::Fetch(key));
                    }
                }
                Entry::Vacant(slot) => {
                    if fetches < max_fetches {
                        slot.insert(PhantomRepairEntry {
                            attempts: 1,
                            last_attempt: now,
                            first_seen: now,
                        });
                        fetches += 1;
                        actions.push(PhantomRepair::Fetch(key));
                    }
                }
            }
        }

        actions
    }

    /// Drop the downstream-subscriber registration for an
    /// absolute-age-exhausted phantom contract (review Fix C — the state stayed
    /// unfetchable past `PHANTOM_ABSOLUTE_MAX_AGE` while the downstream kept
    /// renewing). Returns the number of removed subscriber entries so the caller
    /// can decrement the interest manager symmetrically (one
    /// `remove_downstream_subscriber` per entry), then collapse upstream.
    /// Non-cycling: a re-registration must go through `finalize_host_subscribe`
    /// (fetch-first), which registers nothing while state is unfetchable.
    pub(crate) fn drop_phantom_downstream(&self, key: &ContractKey) -> usize {
        let (removed, persist) = {
            let mut cache = self.hosting_cache.write();
            let removed = self
                .downstream_subscribers
                .remove(key)
                .map(|(_, peers)| peers.len())
                .unwrap_or(0);
            let persist = if removed > 0 {
                // Same as lease expiry: the contract may have just transitioned to
                // no-longer-in-use. Hold `hosting_cache.write()` across removal and
                // abandonment so concurrent subscribes cannot interleave.
                self.maybe_record_abandonment_in_memory_locked(&mut cache, key)
            } else {
                false
            };
            (removed, persist)
        };
        if persist {
            self.persist_last_access_ms(key, None, None);
        }
        self.phantom_repair.remove(key);
        removed
    }

    // =========================================================================
    // Hosting Cache Management
    // =========================================================================

    /// Record that a local-client GET was answered from local hosted state (a
    /// hit). Counted at the actual serve decision in the client GET handler, not
    /// by cache membership, so the hit-rate metric reflects real serves. (#4642 A3)
    pub(crate) fn record_local_get_serve(&self) {
        self.local_get_serves.fetch_add(1, Ordering::Relaxed);
    }

    /// Record a local `UpdateNotification` dropped by a FULL subscriber channel
    /// (#4681). The subscriber's cached summary is invalidated at the same
    /// time, so the next update resyncs it with full state; a sustained nonzero
    /// rate means a client is not draining fast enough.
    pub(crate) fn record_notification_dropped_channel_full(&self) {
        self.notifications_dropped_channel_full
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Record a local `UpdateNotification` dropped by a CLOSED subscriber
    /// channel (#4681). The subscriber is unregistered at that point.
    pub(crate) fn record_notification_dropped_channel_closed(&self) {
        self.notifications_dropped_channel_closed
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Record a committed update that found NO local subscriber (#4681/#5040).
    /// Normal for contracts hosted on the network's behalf; counted because
    /// logging it per occurrence produced 22k lines/day and its `debug!` is
    /// compiled out of release builds.
    pub(crate) fn record_notification_no_local_subscriber(&self) {
        self.notifications_no_local_subscriber
            .fetch_add(1, Ordering::Relaxed);
    }

    /// `(dropped_channel_full, dropped_channel_closed, no_local_subscriber)`
    /// for this node.
    pub(crate) fn notification_delivery_counts(&self) -> (u64, u64, u64) {
        (
            self.notifications_dropped_channel_full
                .load(Ordering::Relaxed),
            self.notifications_dropped_channel_closed
                .load(Ordering::Relaxed),
            self.notifications_no_local_subscriber
                .load(Ordering::Relaxed),
        )
    }

    /// Record that a local-client GET was routed to the network (a miss/forward).
    /// Counterpart to [`record_local_get_serve`](Self::record_local_get_serve).
    pub(crate) fn record_local_get_forward(&self) {
        self.local_get_forwards.fetch_add(1, Ordering::Relaxed);
    }

    /// Record a relayed SUBSCRIBE that registered no downstream subscriber,
    /// under its cause.
    pub(crate) fn record_subscribe_unadmitted(
        &self,
        cause: crate::operations::subscribe::UnadmittedCause,
    ) {
        self.subscribe_unadmitted[cause.index()].fetch_add(1, Ordering::Relaxed);
    }

    /// Monotonic counts of such SUBSCRIBEs: `[lane overload, cannot host,
    /// evicted during registration, no room]`.
    pub(crate) fn subscribe_unadmitted_totals(
        &self,
    ) -> [u64; crate::operations::subscribe::UnadmittedCause::COUNT] {
        std::array::from_fn(|i| self.subscribe_unadmitted[i].load(Ordering::Relaxed))
    }

    /// Add `count` leases that expired while still in demand (#5564) and
    /// return the new total.
    pub(crate) fn record_subscription_leases_lapsed(&self, count: u64) -> u64 {
        self.subscription_leases_lapsed
            .fetch_add(count, Ordering::Relaxed)
            + count
    }

    /// Monotonic count of leases that expired while still in demand.
    pub(crate) fn subscription_leases_lapsed_total(&self) -> u64 {
        self.subscription_leases_lapsed.load(Ordering::Relaxed)
    }

    /// Add `count` eligible renewals one tick left for the next (#5564).
    pub(crate) fn record_subscription_renewals_deferred(&self, count: u64) {
        self.subscription_renewals_deferred
            .fetch_add(count, Ordering::Relaxed);
    }

    /// Monotonic count of eligible renewals left for a later tick. One left
    /// over by several ticks counts once per tick.
    pub(crate) fn subscription_renewals_deferred_total(&self) -> u64 {
        self.subscription_renewals_deferred.load(Ordering::Relaxed)
    }

    /// Monotonic count of local-client GETs served from local hosted state.
    pub(crate) fn local_get_serves(&self) -> u64 {
        self.local_get_serves.load(Ordering::Relaxed)
    }

    /// Monotonic count of local-client GETs routed to the network.
    pub(crate) fn local_get_forwards(&self) -> u64 {
        self.local_get_forwards.load(Ordering::Relaxed)
    }

    /// Whether a passive transit [`AdmissionPolicy::Offer`] for a not-yet-hosted
    /// `key` must be declined during [`STARTUP_SHRINK_GRACE`] on a node holding
    /// a restored set above its Tier-0 count bound.
    ///
    /// Restored contracts whose last persisted access was `AccessType::Put`
    /// (including active rooms written by UPDATE churn) restore with zero reads
    /// and positive idle age (`lambda < cold_start_rate`), so incoming transit
    /// offers would otherwise outscore and evict not-yet-resubscribed user
    /// contracts during the 8-minute grace window.
    fn should_decline_transit_offer_during_grace<T: TimeSource>(
        &self,
        cache: &HostingCache<T>,
        key: &ContractKey,
    ) -> bool {
        if cache.contains(key) || !self.in_startup_grace() {
            return false;
        }
        let target_tier0 = self.tier0_count_cap.load(Ordering::Relaxed);
        cache.tier0_count_cap() > target_tier0
    }

    /// Pre-check whether a transit [`AdmissionPolicy::Offer`] for `(key, size_bytes)`
    /// should be admitted under the unified 6-axis decision (#4735, #6636).
    pub fn would_admit_offer(
        &self,
        key: &ContractKey,
        size_bytes: u64,
        code_bytes: u64,
        own_location: Option<super::Location>,
    ) -> bool {
        let disk_usage_unknown = self.disk_usage_unknown();
        let cache = self.hosting_cache.read();
        if disk_usage_unknown && !cache.contains(key) {
            return false;
        }
        if self.should_decline_transit_offer_during_grace(&cache, key) {
            return false;
        }
        cache.would_admit_offer(
            key,
            size_bytes,
            code_bytes,
            own_location,
            &|k: &ContractKey| self.local_and_downstream_counts(k),
        )
    }

    /// Pre-check whether `(key, size_bytes)` can be admitted under
    /// [`AdmissionPolicy::RemoteDemand`].
    pub fn would_admit_remote_demand(
        &self,
        key: &ContractKey,
        size_bytes: u64,
        code_bytes: u64,
    ) -> bool {
        let cache = self.hosting_cache.read();
        cache.contains(key)
            || cache.would_admit_remote_demand(key, size_bytes, code_bytes, &|k: &ContractKey| {
                self.local_and_downstream_counts(k)
            })
    }

    /// Remember, for [`Self::has_room_for_remote_host`], that a fetch or a
    /// subscribe for a peer was declined at this size. Not called for a PUT,
    /// whose sender chooses the size.
    pub fn note_remote_host_declined(&self, key: &ContractKey, size_bytes: u64, code_bytes: u64) {
        let declined = DeclinedRemoteDemand {
            size_bytes,
            code: *key.code_hash(),
            code_bytes,
            at: self.time_source.now(),
        };
        self.remote_demand_declines.lock().put(*key.id(), declined);
    }

    /// A store of `key` for a peer failed for want of `related`. If that one has
    /// no room here, neither has `key`, which cannot be hosted without it.
    pub fn note_remote_host_lacks_related(&self, key: &ContractKey, related: &ContractInstanceId) {
        if self.has_room_for_remote_host(related) {
            return;
        }
        let mut declines = self.remote_demand_declines.lock();
        if let Some(declined) = declines.peek(related).copied() {
            declines.put(*key.id(), declined);
        }
    }

    /// Whether this node could become a host of `id` for a remote peer, as far
    /// as it can tell without the state: it hosts it already, one of its own
    /// clients wants it, or there is room beside the subscribed contracts for
    /// the size it was last declined at (or for an empty state, if it was not
    /// declined in the last [`REMOTE_DEMAND_DECLINE_MEMORY`]).
    pub fn has_room_for_remote_host(&self, id: &ContractInstanceId) -> bool {
        if self.has_client_subscriptions(id) {
            return true;
        }
        let now = self.time_source.now();
        let (size_bytes, code, code_bytes) = self
            .remote_demand_declines
            .lock()
            .peek(id)
            .filter(|d| now.saturating_duration_since(d.at) < REMOTE_DEMAND_DECLINE_MEMORY)
            .map_or((0, CodeHash::new([0u8; 32]), 0), |d| {
                (d.size_bytes, d.code, d.code_bytes)
            });
        // `ContractKey` equality and hashing use the instance id alone.
        self.would_admit_remote_demand(
            &ContractKey::from_id_and_code(*id, code),
            size_bytes,
            code_bytes,
        )
    }

    /// Record a transit hosting offer or remote demand declined before local
    /// storage (#6636).
    pub(crate) fn record_offer_declined(&self) {
        self.observations.lock().record_offer_declined();
    }

    /// Record a forwarded GET outcome observed at the GET relay boundary (#6636)
    /// and atomically update the online monotone PAV `P_alt(d)` estimator for
    /// `!was_hosted` forwards without contending on `hosting_cache.write()`.
    ///
    /// `source` is the host that sent the request. Outcomes beyond its share
    /// (see [`request_source`]) are observed but not learned from.
    pub(crate) fn record_forwarded_get_outcome(
        &self,
        source: RequestSource,
        ring_distance: f64,
        was_hosted: bool,
        outcome: ForwardedGetOutcome,
    ) {
        let clamped_distance = if ring_distance.is_finite() {
            ring_distance.clamp(0.0, 0.5)
        } else {
            0.5
        };
        {
            let mut obs = self.observations.lock();
            obs.record_forwarded_get(ForwardedGetObservation {
                ring_distance: clamped_distance,
                was_hosted,
                outcome,
            });
        }
        if !was_hosted && self.outcome_sample_limiter.check_and_record(source) {
            self.alt_retrievability
                .write()
                .observe_unhosted(clamped_distance, outcome);
        }
    }

    /// Forget requesting hosts that have been idle. Called by the Ring reaper.
    pub(crate) fn cleanup_outcome_sample_limiter(&self) {
        self.outcome_sample_limiter.cleanup();
    }

    /// Forwarded-GET outcomes not learned from since start, because their
    /// requesting host had used up its share or the limiter had no room for it.
    pub(crate) fn outcome_samples_skipped(&self) -> u64 {
        self.outcome_sample_limiter.suppressed_total()
    }

    /// Snapshot bounded hosting eviction and forwarding observations (#6636).
    pub(crate) fn observation_snapshot(&self) -> HostingObservationSnapshot {
        self.observations.lock().snapshot()
    }

    #[cfg(test)]
    pub(crate) fn set_hosting_budget_for_test(&self, budget_bytes: u64) {
        self.hosting_cache.write().set_budget_for_test(budget_bytes);
    }

    #[cfg(test)]
    pub(crate) fn hosted_entry_for_test(&self, key: &ContractKey) -> Option<HostedContract> {
        self.hosting_cache.read().get(key).cloned()
    }

    /// Record a contract access in the hosting cache under
    /// [`AdmissionPolicy::Unconditional`].
    ///
    /// This is the test wrapper over [`Self::record_contract_access_with_policy`],
    /// deriving `DemandOrigin` from `(cause, access_type)` and passing `None`
    /// for `own_location`.
    #[cfg(test)]
    pub fn record_contract_access(
        &self,
        key: ContractKey,
        size_bytes: u64,
        access_type: AccessType,
        cause: HostingCause,
    ) -> RecordAccessResult {
        let origin = DemandOrigin::from_cause_and_access(cause, access_type);
        self.record_contract_access_with_policy(
            key,
            size_bytes,
            access_type,
            cause,
            origin,
            AdmissionPolicy::Unconditional,
            None,
        )
    }

    /// Record a contract access in the hosting cache with explicit
    /// [`HostingCause`], [`DemandOrigin`], [`AdmissionPolicy`], and optional
    /// own ring location for eviction-distance telemetry (#4735, #6636).
    ///
    /// Returns a `RecordAccessResult` containing `admitted`, `is_new`, and
    /// `(ContractKey, write_generation)` pairs for contracts evicted to make
    /// room (the generation snapshot is carried through `EvictContract` and
    /// re-checked at deletion time). Automatically persists hosting metadata
    /// for the accessed contract and removes persisted metadata for evicted
    /// contracts.
    ///
    /// `cause` is the hosting attribution (see [`HostingCause`]); it is passed
    /// straight through to the cache, which counts it only if this access
    /// actually begins hosting.
    #[allow(clippy::too_many_arguments)]
    pub fn record_contract_access_with_policy(
        &self,
        key: ContractKey,
        size_bytes: u64,
        access_type: AccessType,
        cause: HostingCause,
        origin: DemandOrigin,
        policy: AdmissionPolicy,
        own_location: Option<super::Location>,
    ) -> RecordAccessResult {
        let current_generation = self.state_generation(&key);
        // The hosting cache charges state plus parameters (see `params_size`);
        // `size_bytes` itself (the state size) is what is persisted below.
        // Read before taking the cache lock so the tracker lock never nests
        // inside it.
        let cache_size_bytes = size_bytes.saturating_add(self.params_size(&key));

        // So is the size of code that is new to the cache.
        let code = *key.code_hash();
        let needs_code_size = self.hosting_cache.read().needs_code_size(&key);
        let new_code = needs_code_size.then(|| self.code_size(&code));

        let mut result = {
            let mut cache = self.hosting_cache.write();
            if let Some(code_bytes) = new_code {
                cache.note_code_size(code, code_bytes);
            }
            if matches!(policy, AdmissionPolicy::Offer)
                && self.should_decline_transit_offer_during_grace(&cache, &key)
            {
                drop(cache);
                self.observations.lock().record_offer_declined();
                return RecordAccessResult {
                    admitted: false,
                    is_new: false,
                    evicted: Vec::new(),
                    evicted_in_use: Vec::new(),
                    evicted_in_use_teardown: Vec::new(),
                    eviction_observations: Vec::new(),
                };
            }
            let result = cache.record_access_with_policy(
                key,
                cache_size_bytes,
                access_type,
                current_generation,
                cause,
                origin,
                policy,
                own_location,
                |k: &ContractKey| self.local_and_downstream_counts(k),
            );
            if result.admitted {
                // Hold the hosting_cache write guard across `active_subscriptions.remove_if`
                // so a concurrent re-host or post-eviction SUBSCRIBE cannot race with
                // dropping zero-subscriber pre-eviction leases.
                if result.evicted_in_use.is_empty() {
                    for (evicted_key, _) in &result.evicted {
                        self.unsubscribe_if_unused_under_cache_lock(evicted_key);
                    }
                } else {
                    let in_use_set: HashSet<&ContractKey> = result.evicted_in_use.iter().collect();
                    for (evicted_key, _) in &result.evicted {
                        if !in_use_set.contains(evicted_key) {
                            self.unsubscribe_if_unused_under_cache_lock(evicted_key);
                        }
                    }
                }
            }
            drop(cache);
            result
        };

        if !result.admitted {
            self.observations.lock().record_offer_declined();
            return result;
        }

        if !result.eviction_observations.is_empty() {
            {
                let mut obs_guard = self.observations.lock();
                for ((evicted_key, _), obs) in result
                    .evicted
                    .iter()
                    .zip(result.eviction_observations.iter_mut())
                {
                    if let Some(my_loc) = own_location {
                        obs.ring_distance =
                            Some(my_loc.distance(super::Location::from(evicted_key)).as_f64());
                    }
                    obs_guard.record_eviction(*obs);
                }
            }
            for obs in &result.eviction_observations {
                emit_eviction_observation(obs);
            }
        }

        result.evicted_in_use_teardown = result
            .evicted_in_use
            .iter()
            .map(|evicted_key| self.teardown_evicted_in_use_contract(evicted_key))
            .collect();

        // Persist hosting metadata for the accessed contract
        if let Some(storage) = self.storage.read().as_ref() {
            #[cfg(feature = "redb")]
            {
                use crate::contract::storages::HostingMetadata;
                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64;
                let access_type_u8 = match access_type {
                    AccessType::Get => 0,
                    AccessType::Put => 1,
                    AccessType::Subscribe => 2,
                };
                let code_hash: [u8; 32] = **key.code_hash();
                let local_client = self.hosting_cache.read().has_local_client_access(&key);
                let metadata = HostingMetadata::new(
                    now_ms,
                    access_type_u8,
                    size_bytes,
                    code_hash,
                    local_client,
                );
                if let Err(e) = storage.store_hosting_metadata(&key, metadata) {
                    tracing::warn!(
                        contract = %key,
                        error = %e,
                        "Failed to persist hosting metadata for accessed contract"
                    );
                }
            }
            #[cfg(all(feature = "sqlite", not(feature = "redb")))]
            {
                tracing::trace!(
                    contract = %key,
                    "Sqlite hosting metadata update deferred to state store"
                );
            }

            // Clean up persisted metadata for evicted contracts
            for (evicted_key, _generation) in &result.evicted {
                #[cfg(feature = "redb")]
                {
                    if let Err(e) = storage.remove_hosting_metadata(evicted_key) {
                        tracing::warn!(
                            contract = %evicted_key,
                            error = %e,
                            "Failed to remove persisted hosting metadata for evicted contract"
                        );
                    }
                }
                #[cfg(all(feature = "sqlite", not(feature = "redb")))]
                {
                    tracing::debug!(
                        contract = %evicted_key,
                        "Evicted contract - sqlite metadata cleanup deferred"
                    );
                }
            }
        }

        result
    }

    /// Check if a contract is in the hosting cache.
    pub fn is_hosting_contract(&self, key: &ContractKey) -> bool {
        self.hosting_cache.read().contains(key)
    }

    /// Whether this node has STORED STATE for `key` in the contract state
    /// store (on disk), as opposed to merely tracking it in an in-memory
    /// cache or subscriber map.
    ///
    /// This is the load-bearing distinction for the #4610 summarize/broadcast
    /// gate. A contract can be marked hosted (`is_hosting_contract`) or be
    /// `contract_in_use` (a downstream subscriber renewing an inbound relay
    /// SUBSCRIBE) WITHOUT its state ever having been fetched and stored — the
    /// "phantom" (interested-but-stateless) contracts of #4440. Summarizing or
    /// broadcasting such a contract is pointless: there is nothing to
    /// summarize, every attempt fails with "Contract state not found in
    /// store", and at scale the periodic interest-sync/broadcast loops fire
    /// ~70-80 of these per second — the #4610 CPU/memory storm.
    ///
    /// Reads the state store directly so the answer is correct in the cases
    /// the in-memory caches get wrong:
    /// - a cache-hosted contract whose state was never stored → absent (skip);
    /// - an evicted-but-in-use contract whose state is still on disk
    ///   (`evict_over_budget` retains `contract_in_use` entries, and
    ///   `reclaim_evicted_contract` only deletes state once NOT in use) →
    ///   present, so it KEEPS summarizing/broadcasting (no regression). This
    ///   is exactly why the gate must NOT key on `is_hosting_contract`, which
    ///   reads only the in-memory hosting cache.
    ///
    /// Cheap: on redb `get_state_size` answers from an in-memory index of the
    /// STATE table, kept in step with every state write. (Asking the table
    /// itself reads the whole state, however large.)
    /// It runs per-hosted-contract per-heartbeat, but REPLACES a far more
    /// expensive failing round-trip (a `GetSummaryQuery` on the serial
    /// contract-handling loop → full fetch → `MissingContract`) for every
    /// phantom contract, so it is a net reduction in work.
    ///
    /// Conservative on uncertainty: an unset storage handle (pre-startup) or a
    /// transient store error returns `true` (treat as present) so a real
    /// hosted contract is never wrongly dropped from interest-sync repair. The
    /// sqlite backend has no cheap *synchronous* existence check, so it also
    /// returns `true`, preserving pre-#4610 behavior; the storm is a
    /// redb-production phenomenon.
    pub fn contract_state_present(&self, key: &ContractKey) -> bool {
        #[cfg(feature = "redb")]
        {
            if let Some(storage) = self.storage.read().as_ref() {
                return match storage.get_state_size(key) {
                    Ok(size) => size.is_some(),
                    Err(e) => {
                        // debug!, not warn!: this runs per-hosted-contract
                        // per-heartbeat, so a persistent store error would itself
                        // log-storm (~1000/heartbeat) — the same failure class
                        // #4610 fixes. Assume present so a real hosted contract is
                        // never dropped from interest-sync on a transient error.
                        tracing::debug!(
                            contract = %key,
                            error = %e,
                            "state-presence check failed; assuming present"
                        );
                        true
                    }
                };
            }
        }
        #[cfg(not(feature = "redb"))]
        {
            // No cheap synchronous existence check on this backend; preserve
            // pre-#4610 behavior. Touch `key` so it is not flagged unused.
            let _ = key;
        }
        true
    }

    /// Async existence probe for the ResyncResponse responder (#4864 round-5 P1).
    /// The sync [`Self::contract_state_present`] only has a redb fast-path, so on
    /// a SQLite build (`--no-default-features --features sqlite`) it returns
    /// `true` for every key — reopening the responder limiter-map key-flood hole
    /// there. This async variant keeps the redb SYNC fast-path (an in-memory
    /// lookup, no `.await`) and adds a REAL SQLite existence probe via the async
    /// `get_state_size` (`SELECT LENGTH(state) … WHERE contract = ?`), so a bogus
    /// key is rejected before it can consume a limiter slot on EITHER backend.
    /// Conservative on error / no-storage: returns `true` (assume present) so a
    /// genuinely-hosted contract is never wrongly refused a resync response.
    pub(crate) async fn contract_state_present_async(&self, key: &ContractKey) -> bool {
        #[cfg(feature = "redb")]
        {
            // redb: the synchronous lookup is answered from memory, no await.
            self.contract_state_present(key)
        }
        #[cfg(all(feature = "sqlite", not(feature = "redb")))]
        {
            // Clone the pool handle out of the (sync parking_lot) guard so the
            // `.await` below never holds a lock across an await point.
            let storage = self.storage.read().as_ref().cloned();
            match storage {
                Some(storage) => match storage.get_state_size(key).await {
                    Ok(size) => size.is_some(),
                    Err(e) => {
                        tracing::debug!(
                            contract = %key,
                            error = %e,
                            "sqlite state-presence check failed; assuming present"
                        );
                        true
                    }
                },
                None => true,
            }
        }
        #[cfg(not(any(feature = "redb", feature = "sqlite")))]
        {
            let _ = key;
            true
        }
    }

    /// The composed #4610 gate: summarize / broadcast a contract's state ONLY
    /// when we host or actively serve it AND we actually hold its state:
    /// `(is_hosting_contract || contract_in_use) && contract_state_present`.
    ///
    /// SINGLE SOURCE OF TRUTH for the gate, called by both
    /// `node::summary_if_hosted_or_in_use` (periodic interest-sync) and
    /// `broadcast_queue::should_broadcast_contract` (broadcast fan-out). Keeping
    /// the predicate in one place means the two paths cannot drift, and an
    /// `&&`→`||` miswire (which would let a phantom pass and re-open the storm)
    /// is caught by ONE behavioural test
    /// (`summarize_gate_skips_stateless_phantom_keeps_stateful_4610`) rather than
    /// needing one per call site.
    ///
    /// `contract_state_present` asks the state store (on redb, its in-memory
    /// index of stored states). That is intentional and net-cheaper than the
    /// pre-#4610 behavior (it replaces a failing full-fetch round-trip on the
    /// serial contract-handling loop). Do NOT replace it with a
    /// hosting-cache check: that would reintroduce the evicted-but-on-disk
    /// regression (a contract whose state is still on disk but no longer in the
    /// cache must keep summarizing/broadcasting).
    pub fn should_summarize_or_broadcast(&self, key: &ContractKey) -> bool {
        (self.is_hosting_contract(key) || self.contract_in_use(key))
            && self.contract_state_present(key)
    }

    /// Get all hosted contract keys.
    pub fn hosting_contract_keys(&self) -> Vec<ContractKey> {
        self.hosting_cache.read().iter().collect()
    }

    /// Get the bytes the hosting cache charges a hosted contract: its state
    /// plus its stored parameters (see [`Self::params_size`]).
    pub fn hosting_contract_size(&self, key: &ContractKey) -> u64 {
        self.hosting_cache
            .read()
            .get(key)
            .map(|c| c.size_bytes)
            .unwrap_or(0)
    }

    /// Get the number of contracts in the hosting cache.
    pub fn hosting_contracts_count(&self) -> usize {
        self.hosting_cache.read().len()
    }

    /// Get the configured byte-budget of the hosting cache.
    #[cfg(test)]
    pub(crate) fn hosting_budget_bytes(&self) -> u64 {
        self.hosting_cache.read().budget_bytes()
    }

    /// Get the installed resident-overhead budget (#5333, #5647). Also sizes
    /// the per-peer summary share (`Ring::sweep_expired_hosting`, #5781).
    pub(crate) fn resident_overhead_budget_bytes(&self) -> u64 {
        self.hosting_cache.read().resident_overhead_budget_bytes()
    }

    /// Snapshot the hosting cache's aggregate resource gauges (budget, current
    /// bytes, contract count, budget-triggered eviction count) under a single
    /// read lock (tests; production callers use [`Self::hosting_telemetry_snapshot`]).
    #[cfg(test)]
    pub(crate) fn hosting_cache_stats(&self) -> HostingCacheStats {
        self.hosting_cache.read().stats()
    }

    /// Per-contract eviction rows for the local-peer dashboard, ordered
    /// ascending by unified net score `B_i - sum_r p_r * C_{i,r}`.
    pub(crate) fn dashboard_hosting_scores(
        &self,
        own_location: Option<super::Location>,
    ) -> Vec<HostingContractScore> {
        self.hosting_cache
            .read()
            .eviction_ordered_scores(own_location, |key| self.contract_in_use(key))
    }

    /// Whether the over-budget sweep would evict `score`'s contract in the
    /// COMMON case — NOT [`contract_in_use`](Self::contract_in_use).
    ///
    /// The dashboard uses this to badge the "next to evict" contract: the raw
    /// lowest-keep-score row can be an entry the sweep would not pick first
    /// (ordered last because a local client / downstream subscriber makes it
    /// in-use), so badging it unconditionally would mislabel a still-wanted
    /// contract. There is no longer a `min_ttl` age gate (dropped 2026-07-08), so
    /// eligibility reduces to "not in use".
    ///
    /// NOTE (subscriber-primary rework, #4642): under the split-ordering model an
    /// in-use contract is no longer hard-pinned — it is ordered LAST and IS shed
    /// as a last resort when nothing with fewer subscribers is eligible and the
    /// peer is still over budget. This badge deliberately reflects the common,
    /// non-last-resort case (in-use = not the next victim); it does not surface the
    /// all-subscribed-extreme last-resort shed. A dashboard that wants to show the
    /// true last-resort victim would drop the `!contract_in_use` term.
    ///
    /// Deadlock-safe by construction: `score` is already-collected owned data
    /// (the `hosting_cache` read guard was released when
    /// [`dashboard_hosting_scores`](Self::dashboard_hosting_scores) returned),
    /// and `contract_in_use` reads only the subscription maps — never the
    /// hosting cache — so there is no lock held across this call.
    pub(crate) fn is_eviction_eligible(&self, score: &HostingContractScore) -> bool {
        !self.contract_in_use(&score.key)
    }

    /// Check if we should continue hosting a contract.
    ///
    /// Returns true if:
    /// - We have an active subscription, OR
    /// - We have client subscriptions, OR
    /// - The contract is in our hosting cache
    #[cfg(test)]
    pub fn should_host(&self, contract: &ContractKey) -> bool {
        self.is_subscribed(contract)
            || self.has_client_subscriptions(contract.id())
            || self.is_hosting_contract(contract)
    }

    /// Check if this node is actively receiving updates for a contract.
    ///
    /// Returns true only if we have an active network subscription or local
    /// client subscriptions — conditions that guarantee our cached state is
    /// kept fresh. Unlike [`should_host()`](Self::should_host), this excludes
    /// the hosting LRU cache, which can retain contracts after their
    /// subscriptions expire (leaving stale state).
    pub fn is_receiving_updates(&self, contract: &ContractKey) -> bool {
        self.is_subscribed(contract) || self.has_client_subscriptions(contract.id())
    }

    /// Which of the conditions behind [`Self::is_receiving_updates`] hold, for
    /// diagnostics. Read-only: [`Self::is_receiving_updates`] does not use it,
    /// so its behaviour is unchanged. `is_receiving()` on the result agrees with
    /// it (pinned by `receiving_updates_source_agrees_with_is_receiving_updates`).
    pub(crate) fn receiving_updates_source(
        &self,
        contract: &ContractKey,
    ) -> ReceivingUpdatesSource {
        let now = self.time_source.now();
        let lease = self
            .active_subscriptions
            .get(contract)
            .filter(|lease| lease.expires_at > now)
            .map(|lease| {
                (
                    now.saturating_duration_since(lease.subscribed_since),
                    lease.expires_at.saturating_duration_since(now),
                    lease.provisional,
                )
            });
        let (local_clients, local_delegates) = self
            .client_subscriptions
            .get(contract.id())
            .map(|s| (s.clients.len(), s.delegates))
            .unwrap_or((0, 0));
        ReceivingUpdatesSource {
            lease_age: lease.map(|l| l.0),
            lease_remaining: lease.map(|l| l.1),
            lease_provisional: lease.is_some_and(|l| l.2),
            local_clients,
            local_delegates,
        }
    }

    /// Mark a contract as accessed by a local client (HTTP/WebSocket).
    ///
    /// Only contracts with this flag get subscription renewal and trusted
    /// local-cache serving. Persists to disk so it survives restarts.
    pub fn mark_local_client_access(&self, key: &ContractKey) {
        let (already_set, persist_due) = {
            let mut cache = self.hosting_cache.write();
            let already_set = cache.has_local_client_access(key);
            cache.mark_local_client_access(key);
            let persist_due = if !already_set {
                cache.take_access_persist_due(key, Duration::ZERO);
                true
            } else {
                cache.take_access_persist_due(key, METADATA_ACCESS_PERSIST_INTERVAL)
            };
            (already_set, persist_due)
        };

        if persist_due {
            self.persist_last_access_ms(key, None, Some(true));
        }

        if !already_set {
            debug!(%key, "Marked contract as locally accessed by client");
        }
    }

    /// Check if a contract was accessed by a local client.
    ///
    /// Test-only since serve-DURING (#4642 R3 piece C) removed the production
    /// caller (the originator GET gate). The underlying flag is still maintained
    /// (`mark_local_client_access`) and consulted via the recency variant
    /// (`has_recent_local_client_access`), which the reconcile renewal path uses;
    /// this plain accessor survives only for the hosting unit tests.
    #[cfg(test)]
    pub fn has_local_client_access(&self, key: &ContractKey) -> bool {
        self.hosting_cache.read().has_local_client_access(key)
    }

    /// Whether a local client GET or PUT touched this contract within the renewal
    /// age gate (`SUBSCRIPTION_LEASE_DURATION`) — real, time-bounded local demand
    /// that is NOT a subscription. This is the exact signal
    /// `contracts_needing_renewal()` branch 3 uses to keep a read-only / PUT-only
    /// contract (River UI container, web/UI containers) renewed in the update mesh
    /// (`hosting-invariants.md` invariant 3: reads/PUTs are permanent demand). The
    /// reconcile input-builder ORs it into `contract_in_use` so the P6 renewal /
    /// collapse gate does not drop such a contract's lease.
    pub fn has_recent_local_client_access(&self, key: &ContractKey) -> bool {
        self.hosting_cache
            .read()
            .has_recent_local_client_access(key, SUBSCRIPTION_LEASE_DURATION)
    }

    /// Touch a contract in the hosting cache (refresh recency and read count
    /// without inserting).
    ///
    /// Called when a user GET serves a hosted contract from local cache.
    pub fn touch_hosting(&self, key: &ContractKey) {
        let persist_due = {
            let mut cache = self.hosting_cache.write();
            cache.touch_with_tier(key, || self.local_and_downstream_counts(key));
            cache.take_access_persist_due(key, METADATA_ACCESS_PERSIST_INTERVAL)
        };
        // Debounced redb persistence of genuine local-cache GET timestamps so
        // hot locally-read contracts keep accurate idle age across restarts.
        if persist_due {
            self.persist_last_access_ms(key, Some(0), None);
        }
    }

    /// Sweep for over-budget entries in the hosting cache.
    ///
    /// Under normal (`AtCapacity`) pressure victims are chosen subscriber-primary
    /// (#4642, invariant 3): ascending `(local_subscription_count,
    /// downstream_subscriber_count, recency_seq, key)`, using the same split
    /// `local_and_downstream_counts` closure `record_contract_access` passes, so
    /// all eviction paths agree. A subscribed contract is ordered LAST and shed
    /// only as a last resort (when nothing with fewer subscribers is eligible and
    /// the peer is still over budget) — it is NOT hard-pinned, the change from the
    /// shipped #4720 code. When such a still-in-use victim IS shed, its
    /// subscription state is torn down here (via `teardown_evicted_in_use_contract`)
    /// so `contract_in_use` is false before the caller reclaims it and the on-disk
    /// state is actually freed. The `Overflow` pressure (which ALSO pierces the
    /// op-scoped backstop) is intentionally unwired in production (see
    /// `cache::MemoryPressure`).
    /// Downstream subscriber leases are otherwise time-bounded: stale entries are
    /// removed by `expire_stale_downstream_subscribers()` (called periodically)
    /// after `SUBSCRIPTION_LEASE_DURATION` without renewal.
    /// Automatically removes persisted metadata for expired contracts.
    ///
    /// Returns a [`HostingSweepResult`]: the `(ContractKey, write_generation)`
    /// reclaim pairs — the generation captured atomically under the hosting-cache
    /// write lock travels with the `EvictContract` event so the deletion-time
    /// guard can detect a re-host race — plus, for any still-in-use victim shed
    /// as a last resort, the subscription state torn down so the caller can sync
    /// the `InterestManager` (PR #4734 Fix 1).
    // No-axes convenience wrapper (the pure byte sweep). Production always
    // goes through `Ring::sweep_expired_hosting`, which supplies the cost
    // axes to `sweep_expired_hosting_with_cost`; this wrapper is retained for
    // tests exercising the no-cost degradation path.
    /// Convenience sweep with empty ongoing cost rates (used by tests).
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn sweep_expired_hosting(&self) -> HostingSweepResult {
        self.sweep_expired_hosting_unified(&ContractCostSnapshot::default(), None)
    }

    /// Exact count of currently hosted Tier-0 (unsubscribed) contracts.
    #[cfg(test)]
    pub(crate) fn tier0_contract_count(&self) -> u64 {
        self.hosting_cache
            .read()
            .count_tier0(|key| self.local_and_downstream_counts(key))
    }

    /// Test/sim helper: override the target Tier-0 count bound. When
    /// `hold_existing` is true, holds the currently hosted Tier-0 count and
    /// starts [`STARTUP_SHRINK_GRACE`] just like an upgraded node restoring
    /// an over-bound set from storage; when false, installs `cap` immediately.
    pub(crate) fn configure_tier0_count_cap_for_test(&self, cap: u64, hold_existing: bool) {
        self.tier0_count_cap.store(cap, Ordering::Relaxed);
        let mut cache = self.hosting_cache.write();
        if hold_existing {
            let current_tier0 = cache.count_tier0(|key| self.local_and_downstream_counts(key));
            cache.set_tier0_count_cap(current_tier0.max(cap));
            *self.startup_grace_until.lock() = Some(self.time_source.now() + STARTUP_SHRINK_GRACE);
        } else {
            cache.set_tier0_count_cap(cap);
        }
    }

    /// If a batch of subscription expirations, a client disconnect, or a batch
    /// delegate unregistration (`remove_delegate_subscriptions`) pushed
    /// Tier-0 count above the installed ceiling, raise the installed ceiling up
    /// to `min(current_tier0, MAX_RUNTIME_TIER0_HOLD_CAP)` so a mid-minute
    /// write does not bulk-shed the newly-unsubscribed excess before the next
    /// 60 s sweep paces it down, while never letting runtime churn inflate the
    /// cap past `MAX_CACHED_INTEREST_HASHES_PER_PEER` (16,384).
    ///
    /// Called with `hosting_cache.write()` already held so no concurrent writer
    /// can observe newly-unsubscribed contracts before the hold is installed.
    fn hold_excess_tier0_count_locked<T: TimeSource>(&self, cache: &mut HostingCache<T>) {
        let installed = cache.tier0_count_cap();
        if (cache.len() as u64) <= installed {
            return;
        }
        let current_tier0 = cache.count_tier0(|key| self.local_and_downstream_counts(key));
        let capped = current_tier0.min(MAX_RUNTIME_TIER0_HOLD_CAP);
        if capped > installed {
            cache.set_tier0_count_cap(capped);
        }
    }

    /// Start the [`STARTUP_SHRINK_GRACE`] for the restored set and, when it is
    /// above its configured budget or Tier-0 count bound, the startup hold,
    /// recording the budget the hold deferred (so the sweep can end the hold
    /// when no disk recompute runs). Both loaders call this; keeping it in one
    /// place is what lets the redb behavioural tests cover the sqlite loader too.
    fn hold_restored_state<T: TimeSource>(&self, cache: &mut HostingCache<T>) {
        if let Some(target) = hold_restored_state_until_paced(cache) {
            self.startup_hold_target.store(target, Ordering::Relaxed);
        }
        hold_restored_tier0_count_until_paced(cache, self.tier0_count_cap.load(Ordering::Relaxed));
        *self.startup_grace_until.lock() = Some(self.time_source.now() + STARTUP_SHRINK_GRACE);
    }

    /// Whether a restored set is still within [`STARTUP_SHRINK_GRACE`].
    fn in_startup_grace(&self) -> bool {
        let until = *self.startup_grace_until.lock();
        until.is_some_and(|until| self.time_source.now() < until)
    }

    /// End the startup grace now, for tests that check pacing itself.
    #[cfg(test)]
    pub(crate) fn end_startup_grace_for_test(&self) {
        *self.startup_grace_until.lock() = None;
    }

    /// Step the installed Tier-0 count ceiling down toward `self.tier0_count_cap`
    /// by at most one pace step per sweep (`ceil(tier0_count / 32)`).
    ///
    /// During [`STARTUP_SHRINK_GRACE`], never sheds restored contracts, but
    /// tightens the installed ceiling as subscriptions re-register so new
    /// transit offers cannot backfill the freed-up excess above `target`.
    fn pace_tier0_count_cap<T: TimeSource>(&self, cache: &mut HostingCache<T>) {
        let target = self.tier0_count_cap.load(Ordering::Relaxed);
        let installed = cache.tier0_count_cap();
        // When `installed <= target`, both branches below collapse to `target`
        // for every `current_tier0` (`target.min(c).max(target) == target` and
        // `paced_tier0_count_cap(target, c.min(installed)) == target`). Skip
        // the O(N) `count_tier0` scan on steady-state subscribed-heavy nodes.
        if installed <= target {
            if installed < target {
                cache.set_tier0_count_cap(target);
            }
            return;
        }
        let current_tier0 = cache.count_tier0(|key| self.local_and_downstream_counts(key));
        // Clamp `current_tier0` by `installed` in both branches so a sweep can
        // only step `installed` downward (or up to `target` if `target` was
        // raised), never back up above `MAX_RUNTIME_TIER0_HOLD_CAP` or above
        // `target` after single-contract unsubscribes.
        let next = if self.in_startup_grace() {
            installed.min(current_tier0).max(target)
        } else {
            paced_tier0_count_cap(target, current_tier0.min(installed))
        };
        cache.set_tier0_count_cap(next);
    }

    /// Step a startup hold ([`hold_restored_state_until_paced`]) down toward
    /// the budget it deferred, one pace step per sweep, and clear it once the
    /// held bytes fit. A no-op once a disk recompute has run (it clears the
    /// hold and paces from its own target), so this only matters when no
    /// recompute ever runs: a sqlite build, or a tracker that never seeds.
    /// It does not read free disk: on that path there is no disk tracker to
    /// read it from, so it always paces.
    fn pace_down_startup_hold<T: TimeSource>(&self, cache: &mut HostingCache<T>) {
        let target = self.startup_hold_target.load(Ordering::Relaxed);
        if target == NO_STARTUP_HOLD || self.in_startup_grace() {
            return;
        }
        let held = cache.current_bytes();
        if held <= target {
            cache.set_budget_bytes(target);
            self.startup_hold_target
                .store(NO_STARTUP_HOLD, Ordering::Relaxed);
            return;
        }
        cache.set_budget_bytes(paced_state_budget(target, held, true));
    }

    /// Unified periodic hosting sweep (#6636): refreshes neighbour summary
    /// bytes, updates per-contract ongoing cost rates and empirical-Bayes
    /// read-rate priors, runs the single 6-axis Lagrangian dual eviction solver,
    /// cleans zero-subscriber leases atomically under the cache write lock,
    /// tears down any last-resort subscribed victims, and removes persisted
    /// metadata.
    pub fn sweep_expired_hosting_unified(
        &self,
        cost_snapshot: &ContractCostSnapshot,
        own_location: Option<super::Location>,
    ) -> HostingSweepResult {
        // Sync the latest `P_alt(d)` snapshot before taking `hosting_cache.write()`
        // so the two locks are never nested.
        let alt_snapshot = self.alt_retrievability.read().clone();
        let evicted = {
            let mut cache_guard = self.hosting_cache.write();
            self.pace_down_startup_hold(&mut cache_guard);
            self.pace_tier0_count_cap(&mut cache_guard);
            cache_guard.set_alt_retrievability(alt_snapshot);
            let evicted = cache_guard.sweep_unified(
                |key| self.local_and_downstream_counts(key),
                cost_snapshot,
                own_location,
            );
            for e in &evicted {
                if !e.was_in_use {
                    self.unsubscribe_if_unused_under_cache_lock(&e.key);
                }
            }
            drop(cache_guard);
            evicted
        };

        // Tear down subscription state for any still-in-use victim BEFORE the
        // caller reclaims it, so `contract_in_use` is false when the reclaim gate
        // checks it and the disk state is actually freed (the memory-teardown the
        // shipped #4720 code was missing). Then strip to the `(key, generation)`
        // reclaim list the caller (`ring.rs` maintenance loop) already consumes.
        // Collect each teardown so the caller can replay the removals against the
        // `InterestManager` (which lives on `OpManager`, not here).
        let mut evicted_in_use_teardown = Vec::new();
        if !evicted.is_empty() {
            let mut sweep_obs = Vec::with_capacity(evicted.len());
            {
                let mut obs_guard = self.observations.lock();
                for e in &evicted {
                    let mut obs = e.observation;
                    if let Some(my_loc) = own_location {
                        obs.ring_distance =
                            Some(my_loc.distance(super::Location::from(&e.key)).as_f64());
                    }
                    obs_guard.record_eviction(obs);
                    sweep_obs.push(obs);
                }
            }
            for obs in &sweep_obs {
                emit_eviction_observation(obs);
            }
        }
        let expired: Vec<(ContractKey, u64)> = evicted
            .iter()
            .map(|e| {
                if e.was_in_use {
                    evicted_in_use_teardown.push(self.teardown_evicted_in_use_contract(&e.key));
                }
                (e.key, e.write_generation)
            })
            .collect();

        // Clean up persisted metadata for expired contracts, skipping any key
        // concurrently re-hosted after `hosting_cache.write()` was dropped.
        if !expired.is_empty() {
            if let Some(storage) = self.storage.read().as_ref() {
                for (expired_key, _generation) in &expired {
                    if self.is_hosting_contract(expired_key) {
                        continue;
                    }
                    #[cfg(feature = "redb")]
                    {
                        if let Err(e) = storage.remove_hosting_metadata(expired_key) {
                            tracing::warn!(
                                contract = %expired_key,
                                error = %e,
                                "Failed to remove persisted hosting metadata for expired contract"
                            );
                        }
                    }
                    #[cfg(all(feature = "sqlite", not(feature = "redb")))]
                    {
                        tracing::debug!(
                            contract = %expired_key,
                            "Expired contract - sqlite metadata cleanup deferred"
                        );
                    }
                }
            }
        }

        HostingSweepResult {
            expired,
            evicted_in_use_teardown,
        }
    }

    // =========================================================================
    // Subscription Retry Management (Backoff)
    // =========================================================================

    /// Check if a subscription request can be made for a contract.
    /// Returns false if request is already pending or in backoff period.
    pub fn can_request_subscription(&self, contract: &ContractKey) -> bool {
        if self.pending_subscription_requests.contains(contract) {
            return false;
        }
        !self.subscription_backoff.read().is_in_backoff(contract)
    }

    /// Mark a subscription request as in-flight, claiming the pending slot.
    /// Returns true if THIS call claimed the slot (the contract was not already
    /// pending), false if another caller already holds the claim.
    ///
    /// The claim is atomic: `DashSet::insert` returns true iff the value was
    /// newly inserted, so the check-and-claim is a single locked operation. A
    /// separate `contains()` then `insert()` would leave a TOCTOU window where
    /// two concurrent callers (the ~30s renewal loop and the connection-drop
    /// prompt re-root, #4642 piece F) could both observe "not pending" and each
    /// believe it owns the claim. Callers own the pending slot on a true return
    /// and are responsible for clearing it via `complete_subscription_request`.
    pub fn mark_subscription_pending(&self, contract: ContractKey) -> bool {
        self.pending_subscription_requests.insert(contract)
    }

    /// Mark a subscription request as completed.
    /// If success is false, applies exponential backoff.
    pub fn complete_subscription_request(&self, contract: &ContractKey, success: bool) {
        self.pending_subscription_requests.remove(contract);
        if success {
            self.subscription_backoff.write().record_success(contract);
        } else {
            self.subscription_backoff.write().record_failure(*contract);
        }
    }

    // =========================================================================
    // Introspection / Telemetry
    // =========================================================================

    /// Get subscription state for all contracts (for telemetry).
    ///
    /// Returns: (contract, has_client_subscription, is_active_subscription, expires_at)
    pub fn get_subscription_states(&self) -> Vec<(ContractKey, bool, bool, Option<Instant>)> {
        let now = self.time_source.now();
        let mut states: Vec<_> = self
            .active_subscriptions
            .iter()
            .map(|entry| {
                let contract = *entry.key();
                let expires_at = entry.value().expires_at;
                let is_active = expires_at > now;
                let has_client = self.has_client_subscriptions(contract.id());
                (contract, has_client, is_active, Some(expires_at))
            })
            .collect();
        // Sort by contract key for deterministic ordering (critical for simulation tests)
        states.sort_by(|(a, _, _, _), (b, _, _, _)| a.id().as_bytes().cmp(b.id().as_bytes()));
        states
    }

    /// Get contracts that need subscription renewal.
    ///
    /// Returns contracts where:
    /// - We have an active subscription that will expire soon, or is
    ///   provisional and due for its early retry (see
    ///   [`SubscriptionLease::provisional`]), OR
    /// - We have client subscriptions but no active network subscription, OR
    /// - We host it, a local client read or wrote it recently, and we have no
    ///   active network subscription, OR
    /// - We host it, a downstream peer holds a live subscription lease with us,
    ///   and we have no active network subscription
    ///
    /// Hosted contracts without active interest (no client subscriptions,
    /// no downstream subscribers) are intentionally NOT renewed, to avoid
    /// subscription accumulation. There is no last-resort PUT for a contract
    /// lost from near its key: a holder with demand re-places it through its
    /// own subscribe, which the first closer peer answers by pulling the state
    /// back from it (design §5d(b), #5846,
    /// `operations::subscribe::op_ctx_task::recover_from_stranded_requester`).
    pub fn contracts_needing_renewal(&self) -> Vec<ContractKey> {
        let now = self.time_source.now();
        let renewal_threshold = now + SUBSCRIPTION_RENEWAL_INTERVAL;

        // Use HashSet for O(1) deduplication instead of O(n) Vec::contains
        let mut needs_renewal_set = HashSet::new();

        // 1. Contracts with soon-to-expire subscriptions AND active demand.
        //
        //    The `contract_in_use` gate is load-bearing (demand-driven-hosting
        //    design §5a / §7). A subscribed host renews its lease only while
        //    something still depends on it hosting the contract: a local client,
        //    or a registered downstream subscriber. Both are time-bounded
        //    (clients disconnect, downstream registrations lease-expire), so when
        //    demand fades the peer stops renewing, its lease lapses, and the
        //    chain collapses inward toward the key. Without this gate every
        //    subscribed host self-renews forever regardless of interest, so live
        //    subscriptions grow with accumulated cache rather than active demand
        //    — the #3763 renewal storm. The eviction budget (piece A) does NOT
        //    bound this: an in-use, actively-subscribed contract is
        //    eviction-exempt AND self-renewing, so the storm set is exactly the
        //    set the budget may not touch.
        //
        // Collect and sort for deterministic iteration order
        //
        //    A PROVISIONAL lease (answered through the bootstrap gateway, which
        //    could not register us, #2524) is due early, under the same
        //    `contract_in_use` gate: at once, then at most once per
        //    PROVISIONAL_RETRY_INTERVAL until repaired. The renewal loop runs
        //    only with a ring connection, so this re-subscribes through the ring
        //    as soon as the node has one, at the loop's own rate cap.
        let mut active_subs: Vec<_> = self
            .active_subscriptions
            .iter()
            .map(|entry| {
                (
                    *entry.key(),
                    entry.value().expires_at,
                    provisional_renewal_due(entry.value(), now),
                )
            })
            .collect();
        active_subs.sort_by(|(a, _, _), (b, _, _)| a.id().as_bytes().cmp(b.id().as_bytes()));

        for (key, expires_at, provisional) in active_subs {
            // `contract_in_use` reads only the client-subscription and
            // downstream-subscriber maps (never `hosting_cache`), and `active_subs`
            // is already materialized above, so no active_subscriptions shard guard
            // is held across this call.
            let due = provisional || expires_at <= renewal_threshold;
            if due && expires_at > now && self.contract_in_use(&key) {
                needs_renewal_set.insert(key);
            }
        }

        // 2. Contracts with client subscriptions but no active network subscription
        // Collect and sort for deterministic iteration order
        let mut client_instance_ids: Vec<_> =
            self.client_subscriptions.iter().map(|e| *e.key()).collect();
        client_instance_ids.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));

        for instance_id in client_instance_ids {
            // Find if we have an active subscription for this contract
            let has_active = self
                .active_subscriptions
                .iter()
                .any(|sub| sub.key().id() == &instance_id && sub.value().expires_at > now);
            if !has_active {
                // Need to find the ContractKey - check hosting cache.
                // Materialize the lookup into an owned value before the read
                // guard's scope ends so we don't hold the lock across the
                // hash insertion (clippy: `significant_drop_in_scrutinee`).
                let contract = self
                    .hosting_cache
                    .read()
                    .iter()
                    .find(|k| k.id() == &instance_id);
                if let Some(contract) = contract {
                    needs_renewal_set.insert(contract);
                }
            }
        }

        // 3. Locally-accessed hosted contracts without active subscription.
        // Only contracts recently marked by local clients are renewed (#3769);
        // relay-cached contracts are excluded to prevent storms (#3763).
        // The age gate (SUBSCRIPTION_LEASE_DURATION) ensures contracts stop
        // being renewed if the local user hasn't accessed them recently,
        // satisfying the cleanup exemption rule (AGENTS.md).
        {
            let cache = self.hosting_cache.read();
            let now = self.time_source.now();
            for key in cache.iter() {
                if cache.has_recent_local_client_access(&key, SUBSCRIPTION_LEASE_DURATION)
                    && !self
                        .active_subscriptions
                        .get(&key)
                        .map(|e| e.expires_at > now)
                        .unwrap_or(false)
                {
                    needs_renewal_set.insert(key);
                }
            }
        }

        // 4. Hosted contracts with a live downstream subscriber but no active
        // subscription: the lease lapsed, or `force_subscription_renewal`
        // removed it to re-route. Branch 1 sees only live leases, so without
        // this a host whose only demand is downstream is not renewed until a
        // downstream happens to subscribe again.
        // Bounded like branch 1 (#3763): a downstream registration is itself a
        // lease, checked here so an expired one not yet swept does not count.
        // Collect first: eviction reads `downstream_subscribers` while holding
        // `hosting_cache`, so never take the cache lock under a shard guard.
        let downstream_held: Vec<ContractKey> = self
            .downstream_subscribers
            .iter()
            .filter(|entry| {
                entry.value().values().any(|last_renewed| {
                    now.duration_since(*last_renewed) < SUBSCRIPTION_LEASE_DURATION
                })
            })
            .map(|entry| *entry.key())
            .collect();
        let unleased: Vec<ContractKey> = downstream_held
            .into_iter()
            .filter(|key| !self.is_subscribed(key))
            .collect();
        if !unleased.is_empty() {
            let cache = self.hosting_cache.read();
            needs_renewal_set.extend(unleased.into_iter().filter(|key| cache.contains(key)));
        }

        // Convert set to vec and sort for deterministic return order
        let mut result: Vec<ContractKey> = needs_renewal_set.into_iter().collect();
        result.sort_by(|a, b| a.id().as_bytes().cmp(b.id().as_bytes()));
        result
    }

    // =========================================================================
    // Topology Snapshot (for telemetry/visualization)
    // =========================================================================

    /// Generate a topology snapshot for this peer.
    ///
    /// In the simplified lease-based model (2026-01 refactor), we don't track
    /// upstream/downstream relationships. The snapshot shows which contracts
    /// we're hosting and which have client subscriptions.
    #[allow(dead_code)] // Called from Ring methods that may be behind feature gates
    pub fn generate_topology_snapshot(
        &self,
        peer_addr: std::net::SocketAddr,
        location: f64,
    ) -> super::topology_registry::TopologySnapshot {
        use super::topology_registry::{ContractSubscription, TopologySnapshot};

        let mut snapshot = TopologySnapshot::new(peer_addr, location);
        let now = self.time_source.now();

        // Record the raw set of keys that are in `active_subscriptions` right
        // now. This is used by regression tests to detect whether a peer
        // installed a subscription lease — e.g. the relay-pollution bug fixed
        // alongside this field where every forwarder on a SUBSCRIBE response
        // path was unconditionally adding itself to active_subscriptions,
        // causing feedback-loop renewal. Must be populated BEFORE the merged
        // `contracts` map below, which hides active_subscriptions entries
        // behind hosting cache presence when both exist.
        for entry in self.active_subscriptions.iter() {
            if entry.value().expires_at > now {
                snapshot.active_subscription_keys.insert(*entry.key().id());
            }
        }

        // Add all hosted contracts
        // Collect and sort for deterministic iteration order
        let hosting_cache = self.hosting_cache.read();
        let mut hosted_contracts: Vec<_> = hosting_cache.iter().collect();
        hosted_contracts.sort_by(|a, b| a.id().as_bytes().cmp(b.id().as_bytes()));

        for contract_key in hosted_contracts {
            let has_client_subscriptions =
                self.client_subscriptions.contains_key(contract_key.id());

            snapshot.set_contract(
                *contract_key.id(),
                ContractSubscription {
                    contract_key,
                    upstream: None,     // No upstream tracking in lease-based model
                    downstream: vec![], // No downstream tracking in lease-based model
                    is_hosting: true,
                    has_client_subscriptions,
                },
            );
        }

        // Add subscribed contracts that might not be in hosting cache yet
        // Collect and sort for deterministic iteration order
        let mut active_subs: Vec<_> = self
            .active_subscriptions
            .iter()
            .map(|entry| (*entry.key(), entry.value().expires_at))
            .collect();
        active_subs.sort_by(|(a, _), (b, _)| a.id().as_bytes().cmp(b.id().as_bytes()));

        for (contract_key, expires_at) in active_subs {
            if expires_at > now && !hosting_cache.contains(&contract_key) {
                let has_client_subscriptions =
                    self.client_subscriptions.contains_key(contract_key.id());

                snapshot.set_contract(
                    *contract_key.id(),
                    ContractSubscription {
                        contract_key,
                        upstream: None,
                        downstream: vec![],
                        is_hosting: false,
                        has_client_subscriptions,
                    },
                );
            }
        }

        // Use GlobalSimulationTime for deterministic timestamps in simulation tests
        snapshot.timestamp_nanos =
            crate::config::GlobalSimulationTime::current_time_ms() * 1_000_000;

        snapshot
    }
}

// =============================================================================
// Persistence Methods
// =============================================================================

impl HostingManager {
    /// Load hosting metadata from storage during startup.
    ///
    /// This restores the hosting cache from persisted data, allowing the peer
    /// to continue hosting contracts after a restart without losing LRU state.
    ///
    /// Also migrates legacy contracts that have state but no hosting metadata.
    /// This is critical for network upgrades - without migration, all peers would
    /// "forget" legacy contracts after upgrading.
    ///
    /// # Arguments
    /// * `storage` - The storage backend (ReDb or SqlitePool)
    /// * `code_hash_lookup` - Function to look up CodeHash from ContractInstanceId.
    ///   Uses ContractStore which has the id->code_hash mapping.
    ///
    /// # Returns
    /// The number of contracts loaded from storage (including migrated legacy contracts).
    #[cfg(feature = "redb")]
    pub fn load_from_storage<F>(
        &self,
        storage: &crate::contract::storages::Storage,
        code_hash_lookup: F,
    ) -> Result<usize, redb::Error>
    where
        F: Fn(&ContractInstanceId) -> Option<freenet_stdlib::prelude::CodeHash>,
    {
        use freenet_stdlib::prelude::{CodeHash, ContractInstanceId, ContractKey};
        use std::collections::HashSet;

        let metadata_entries = storage.load_all_hosting_metadata()?;
        // Stored parameter sizes, so each restored contract is charged its
        // parameters as well as its state (see `params_size`). A read failure
        // charges state only until the contract's next write, and is logged.
        let params_sizes = storage.load_all_params_sizes().unwrap_or_else(|e| {
            tracing::warn!(error = %e, "Failed to read contract parameter sizes on restore");
            std::collections::HashMap::new()
        });
        let mut restored_params: Vec<(ContractKey, u64)> = Vec::new();
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;

        let mut cache = self.hosting_cache.write();
        let mut loaded = 0;

        // Track which instance IDs we've loaded (for legacy detection)
        let mut loaded_instance_ids: HashSet<[u8; 32]> = HashSet::new();

        for (key_bytes, metadata) in metadata_entries {
            // Reconstruct ContractKey from instance ID bytes and code hash from metadata
            // key_bytes contains the ContractInstanceId (32 bytes)
            // metadata.code_hash contains the CodeHash (32 bytes)
            if key_bytes.len() == 32 {
                let mut instance_id_bytes = [0u8; 32];
                instance_id_bytes.copy_from_slice(&key_bytes);
                loaded_instance_ids.insert(instance_id_bytes);
                let instance_id = ContractInstanceId::new(instance_id_bytes);
                // #4978: prefer the contract store's instance->code row over the
                // hash persisted in this row. The persisted hash is whatever key
                // reached `StateStorage::store`, and a pre-fix binary could put a
                // WRONG one there: local-mode UPDATE wrote the client's key
                // verbatim, so `fdev update`'s all-zero placeholder landed here.
                // Restoring that gives a hosting-cache key whose code half is
                // zeros, and the row stays wrong across every subsequent
                // restart. (`ContractStore::remove_contract` resolves the code
                // hash from its own index, so eviction still reclaims the real
                // `.wasm`.) Resolving here repairs that corpus in place; the
                // persisted hash remains the fallback for an instance the
                // contract store has no row for.
                let code_hash = code_hash_lookup(&instance_id)
                    .unwrap_or_else(|| CodeHash::new(metadata.code_hash));
                let key = ContractKey::from_id_and_code(instance_id, code_hash);

                let access_type = match metadata.access_type {
                    1 => cache::AccessType::Put,
                    2 => cache::AccessType::Subscribe,
                    _ => cache::AccessType::Get,
                };

                // Calculate age from persisted timestamp
                let age_ms = now_ms.saturating_sub(metadata.last_access_ms);
                let age = std::time::Duration::from_millis(age_ms);

                let params_bytes = params_sizes.get(&instance_id_bytes).copied().unwrap_or(0);
                if params_bytes > 0 {
                    restored_params.push((key, params_bytes));
                }
                cache.load_persisted_entry(
                    key,
                    metadata.size_bytes.saturating_add(params_bytes),
                    access_type,
                    age,
                    metadata.local_client_access,
                );
                loaded += 1;
            }
        }

        // Migrate legacy contracts: contracts in states table but without hosting metadata
        // This ensures the network doesn't "forget" contracts after upgrading
        let all_state_keys = storage.iter_all_state_keys().unwrap_or_default();
        let mut migrated = 0;
        let mut migration_failures = 0;

        for key_bytes in all_state_keys {
            if key_bytes.len() != 32 {
                continue;
            }

            let mut instance_id_bytes = [0u8; 32];
            instance_id_bytes.copy_from_slice(&key_bytes);

            // Skip if already loaded with metadata
            if loaded_instance_ids.contains(&instance_id_bytes) {
                continue;
            }

            // Legacy contract: has state but no hosting metadata
            let instance_id = ContractInstanceId::new(instance_id_bytes);

            // Look up code_hash from ContractStore
            if let Some(code_hash) = code_hash_lookup(&instance_id) {
                let key = ContractKey::from_id_and_code(instance_id, code_hash);

                // Get state size for the hosting cache
                let size_bytes = storage.get_state_size(&key).unwrap_or(Some(0)).unwrap_or(0);

                let params_bytes = params_sizes.get(&instance_id_bytes).copied().unwrap_or(0);
                if params_bytes > 0 {
                    restored_params.push((key, params_bytes));
                }
                // Legacy contracts don't have local_client_access info
                cache.load_persisted_entry(
                    key,
                    size_bytes.saturating_add(params_bytes),
                    cache::AccessType::Get,
                    std::time::Duration::ZERO,
                    false,
                );

                // Persist hosting metadata so future restarts don't need migration
                let code_hash_bytes: [u8; 32] = *code_hash;
                let metadata = crate::contract::storages::HostingMetadata::new(
                    now_ms,
                    0, // GET access type
                    size_bytes,
                    code_hash_bytes,
                    false,
                );
                if let Err(e) = storage.store_hosting_metadata(&key, metadata) {
                    tracing::warn!(
                        contract = %key,
                        error = %e,
                        "Failed to persist hosting metadata for migrated legacy contract"
                    );
                }

                migrated += 1;
            } else {
                // ContractStore doesn't know about this contract
                // This shouldn't happen normally - means WASM code is missing
                migration_failures += 1;
                tracing::warn!(
                    instance_id = %instance_id,
                    "Legacy contract has state but no WASM code - cannot migrate"
                );
            }
        }

        let total_loaded = loaded + migrated;
        self.hold_restored_state(&mut cache);
        // The compaction marker's held baseline is a sum of state sizes only
        // (the metadata `size_bytes` column), so leave the parameters charged
        // to the cache out of the figure compared against it.
        let restored_params_total: u64 = restored_params
            .iter()
            .fold(0u64, |acc, (_, size)| acc.saturating_add(*size));
        let restored_bytes = cache.current_bytes().saturating_sub(restored_params_total);
        drop(cache);
        // Buffer the restored parameter sizes in the disk tracker (outside the
        // cache lock); the lazy seed sums them into the aggregate.
        for (key, size) in restored_params {
            self.record_params_write(&key, size);
        }

        // Raise any lowered compaction-marker held baseline up to
        // `restored_bytes` (an O(1) read-only no-op in steady state when the
        // stored baseline is already >= `restored_bytes` or absent). Calling
        // unconditionally (not only when `migrated > 0`) both recovers after a
        // crash between persisting migrated rows and updating the marker and
        // keeps the baseline accurate if hosted state grew inside the 1.25x
        // regrowth window before a later trim (#5853).
        if let Err(e) = storage.raise_compaction_marker_held_bytes(restored_bytes) {
            tracing::warn!(
                error = %e,
                migrated_legacy = migrated,
                restored_bytes,
                "Failed to raise compaction marker held baseline after loading hosted state"
            );
        }

        if migrated > 0 || migration_failures > 0 {
            tracing::info!(
                loaded_with_metadata = loaded,
                migrated_legacy = migrated,
                migration_failures = migration_failures,
                total_contracts = total_loaded,
                total_bytes = restored_bytes,
                "Loaded hosting cache from storage (with legacy migration)"
            );
        } else {
            tracing::info!(
                loaded_contracts = total_loaded,
                total_bytes = restored_bytes,
                "Loaded hosting cache from storage"
            );
        }

        Ok(total_loaded)
    }

    /// Load hosting metadata from storage during startup (sqlite version).
    ///
    /// Also migrates legacy contracts that have state but no hosting metadata.
    #[cfg(all(feature = "sqlite", not(feature = "redb")))]
    pub async fn load_from_storage<F>(
        &self,
        storage: &crate::contract::storages::Storage,
        code_hash_lookup: F,
    ) -> Result<usize, crate::contract::storages::sqlite::SqlDbError>
    where
        F: Fn(&ContractInstanceId) -> Option<freenet_stdlib::prelude::CodeHash>,
    {
        use freenet_stdlib::prelude::{CodeHash, ContractInstanceId, ContractKey};
        use std::collections::HashSet;

        let metadata_entries = storage.load_all_hosting_metadata().await?;
        // Stored parameter sizes, so each restored contract is charged its
        // parameters as well as its state (see `params_size`). A read failure
        // charges state only until the contract's next write, and is logged.
        let params_sizes = storage.load_all_params_sizes().await.unwrap_or_else(|e| {
            tracing::warn!(error = %e, "Failed to read contract parameter sizes on restore");
            std::collections::HashMap::new()
        });
        let mut restored_params: Vec<(ContractKey, u64)> = Vec::new();
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;

        let mut cache = self.hosting_cache.write();
        let mut loaded = 0;

        // Track which instance IDs we've loaded (for legacy detection)
        let mut loaded_instance_ids: HashSet<[u8; 32]> = HashSet::new();

        for (key_bytes, metadata) in metadata_entries {
            // Reconstruct ContractKey from instance ID bytes and code hash from metadata
            // key_bytes contains the ContractInstanceId (32 bytes)
            // metadata.code_hash contains the CodeHash (32 bytes)
            if key_bytes.len() == 32 {
                let mut instance_id_bytes = [0u8; 32];
                instance_id_bytes.copy_from_slice(&key_bytes);
                loaded_instance_ids.insert(instance_id_bytes);
                let instance_id = ContractInstanceId::new(instance_id_bytes);
                // #4978: prefer the contract store's instance->code row over the
                // hash persisted in this row. The persisted hash is whatever key
                // reached `StateStorage::store`, and a pre-fix binary could put a
                // WRONG one there: local-mode UPDATE wrote the client's key
                // verbatim, so `fdev update`'s all-zero placeholder landed here.
                // Restoring that gives a hosting-cache key whose code half is
                // zeros, and the row stays wrong across every subsequent
                // restart. (`ContractStore::remove_contract` resolves the code
                // hash from its own index, so eviction still reclaims the real
                // `.wasm`.) Resolving here repairs that corpus in place; the
                // persisted hash remains the fallback for an instance the
                // contract store has no row for.
                let code_hash = code_hash_lookup(&instance_id)
                    .unwrap_or_else(|| CodeHash::new(metadata.code_hash));
                let key = ContractKey::from_id_and_code(instance_id, code_hash);

                let access_type = match metadata.access_type {
                    1 => cache::AccessType::Put,
                    2 => cache::AccessType::Subscribe,
                    _ => cache::AccessType::Get,
                };

                // Calculate age from persisted timestamp
                let age_ms = now_ms.saturating_sub(metadata.last_access_ms);
                let age = std::time::Duration::from_millis(age_ms);

                let params_bytes = params_sizes.get(&instance_id_bytes).copied().unwrap_or(0);
                if params_bytes > 0 {
                    restored_params.push((key, params_bytes));
                }
                cache.load_persisted_entry(
                    key,
                    metadata.size_bytes.saturating_add(params_bytes),
                    access_type,
                    age,
                    metadata.local_client_access,
                );
                loaded += 1;
            }
        }

        // Migrate legacy contracts: contracts in states table but without hosting metadata
        let all_state_keys = storage.iter_all_state_keys().await.unwrap_or_default();
        let mut migrated = 0;
        let mut migration_failures = 0;

        for key_bytes in all_state_keys {
            if key_bytes.len() != 32 {
                continue;
            }

            let mut instance_id_bytes = [0u8; 32];
            instance_id_bytes.copy_from_slice(&key_bytes);

            // Skip if already loaded with metadata
            if loaded_instance_ids.contains(&instance_id_bytes) {
                continue;
            }

            // Legacy contract: has state but no hosting metadata
            let instance_id = ContractInstanceId::new(instance_id_bytes);

            // Look up code_hash from ContractStore
            if let Some(code_hash) = code_hash_lookup(&instance_id) {
                let key = ContractKey::from_id_and_code(instance_id, code_hash);

                // Get state size for the hosting cache
                let size_bytes = storage
                    .get_state_size(&key)
                    .await
                    .unwrap_or(Some(0))
                    .unwrap_or(0);

                let params_bytes = params_sizes.get(&instance_id_bytes).copied().unwrap_or(0);
                if params_bytes > 0 {
                    restored_params.push((key, params_bytes));
                }
                cache.load_persisted_entry(
                    key,
                    size_bytes.saturating_add(params_bytes),
                    cache::AccessType::Get,
                    std::time::Duration::ZERO,
                    false,
                );

                // Persist hosting metadata so future restarts don't need migration
                let code_hash_bytes: [u8; 32] = *code_hash;
                let metadata = crate::contract::storages::sqlite::HostingMetadata::new(
                    now_ms,
                    0, // GET access type
                    size_bytes,
                    code_hash_bytes,
                    false,
                );
                if let Err(e) = storage.store_hosting_metadata(&key, metadata).await {
                    tracing::warn!(
                        contract = %key,
                        error = %e,
                        "Failed to persist hosting metadata for migrated legacy contract"
                    );
                }

                migrated += 1;
            } else {
                migration_failures += 1;
                tracing::warn!(
                    instance_id = %instance_id,
                    "Legacy contract has state but no WASM code - cannot migrate"
                );
            }
        }

        let total_loaded = loaded + migrated;
        self.hold_restored_state(&mut cache);
        let restored_bytes = cache.current_bytes();
        drop(cache);
        // Buffer the restored parameter sizes in the disk tracker (outside the
        // cache lock); the lazy seed sums them into the aggregate.
        for (key, size) in restored_params {
            self.record_params_write(&key, size);
        }

        if migrated > 0 || migration_failures > 0 {
            tracing::info!(
                loaded_with_metadata = loaded,
                migrated_legacy = migrated,
                migration_failures = migration_failures,
                total_contracts = total_loaded,
                total_bytes = restored_bytes,
                "Loaded hosting cache from storage (with legacy migration)"
            );
        } else {
            tracing::info!(
                loaded_contracts = total_loaded,
                total_bytes = restored_bytes,
                "Loaded hosting cache from storage"
            );
        }

        Ok(total_loaded)
    }
}

impl Default for HostingManager {
    fn default() -> Self {
        Self::new(default_hosting_budget_bytes())
    }
}

// =============================================================================
// Tests
// =============================================================================

/// Emit a structured, privacy-conscious per-contract eviction event (#6636).
/// Uses a 4-byte key prefix (never the full contract key) so operators and
/// offline replay tools can analyze eviction distance, age, demand, and reason.
fn emit_eviction_observation(obs: &observation::EvictionObservation) {
    tracing::info!(
        target: "freenet::hosting::eviction",
        key_prefix = format_args!(
            "{:02x}{:02x}{:02x}{:02x}",
            obs.key_prefix[0], obs.key_prefix[1], obs.key_prefix[2], obs.key_prefix[3]
        ),
        reason = obs.reason.as_str(),
        ring_distance = ?obs.ring_distance,
        age_secs = obs.age_secs,
        state_bytes = obs.size_bytes,
        client_read_count = obs.client_read_count,
        transit_read_count = obs.transit_read_count,
        local_subscribers = obs.local_subs,
        downstream_subscribers = obs.downstream_subs,
        "hosting_eviction_event"
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use freenet_stdlib::prelude::CodeHash;

    /// Fixed 1 GiB budget for the behavioral tests below. The production default
    /// is now RAM-scaled (capability-relative, #4642 A2); these tests
    /// deliberately pin a large, deterministic budget so eviction is driven only
    /// by the sizes they set, independent of the test host's real RAM.
    const DEFAULT_HOSTING_BUDGET_BYTES: u64 = 1024 * 1024 * 1024;

    fn make_contract_key(seed: u8) -> ContractKey {
        ContractKey::from_id_and_code(
            ContractInstanceId::new([seed; 32]),
            CodeHash::new([seed.wrapping_add(1); 32]),
        )
    }

    /// End-to-end through the PRODUCTION entry point (`record_contract_access`,
    /// which `Ring::host_contract` delegates to): the caller's cause reaches the
    /// exported stats, and only a real hosting BEGIN moves it.
    ///
    /// The manager layer is where the attribution could most plausibly be lost —
    /// it re-shapes the result (teardown lists, demand training, metadata
    /// persistence) between the caller and the cache. This asserts the pass-
    /// through survives all of that.
    ///
    /// Mutation verified to FAIL: replacing the forwarded `cause` with a
    /// constant, and deleting the increment in the cache's insert branch.
    #[tokio::test]
    async fn record_contract_access_reports_hosting_begins_by_cause() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let relayed = make_contract_key(1);
        let fetched = make_contract_key(2);

        manager.record_contract_access(relayed, 100, AccessType::Put, HostingCause::TransitPut);
        // A repeat PUT of the same contract: recency refresh, NOT a new hosting
        // decision — the counter must not move.
        manager.record_contract_access(relayed, 100, AccessType::Put, HostingCause::TransitPut);
        manager.record_contract_access(fetched, 100, AccessType::Get, HostingCause::SubOpGet);

        let stats = manager.hosting_cache_stats();
        assert_eq!(
            stats.hosting_begins[HostingCause::TransitPut.index()],
            1,
            "two PUTs of one contract are ONE hosting begin; a 2 here means the \
             counter fires on refresh and is really counting writes"
        );
        assert_eq!(
            stats.hosting_begins[HostingCause::SubOpGet.index()],
            1,
            "a subscribe-fetch / auto-fetch travels the ordinary GET driver — \
             this row is the only thing that separates it from a client GET"
        );
        assert_eq!(
            stats.hosting_begins[HostingCause::ClientGet.index()],
            0,
            "no caller named ClientGet"
        );
        assert_eq!(
            stats.hosting_begins[HostingCause::Other.index()],
            0,
            "a production path must never lose its attribution"
        );
        assert_eq!(
            stats.hosting_begins.iter().sum::<u64>(),
            stats.contract_count,
            "with no evictions, begins and the hosted set agree"
        );
    }

    #[tokio::test]
    async fn test_subscribe_creates_new_subscription() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(1);

        let result = manager.subscribe(contract);

        assert!(result.is_new);
        assert!(manager.is_subscribed(&contract));
    }

    /// THE cost-aware-eviction discriminator (#4861), at the manager level:
    /// under cost pressure — with the byte budget nowhere near exceeded (the
    /// exact shape of the production storm: a 121-byte zero-subscriber
    /// contract holding ~58% of the gateway's broadcast capacity, never
    /// evicted because the sweep was byte-gated) — the sweep sheds the
    /// zero-subscriber cost offender, while a SUBSCRIBED contract holding an
    /// equally dominant cost share is untouched. The victim flows through the
    /// standard [`HostingSweepResult::expired`] funnel (the same list the
    /// ring maintenance task feeds to `unregister_local_hosting` →
    /// Unified cost-axis sweep (#6636): a zero-subscriber contract whose
    /// sustained CPU rate pushes the node over `DEFAULT_UPDATE_CPU_CEILING_MICROS_PER_SEC`
    /// is shed, while a subscribed contract (Tier 1/2) is protected ahead of
    /// Tier 0 unsubscribed items. Removing the subscriber drops it to Tier 0 so
    /// the next sweep sheds it if CPU remains over ceiling.
    #[tokio::test]
    async fn cost_pressure_sweep_evicts_zero_subscriber_offender_not_subscribed() {
        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let manager = HostingManager::with_time_source(
            DEFAULT_HOSTING_BUDGET_BYTES,
            std::sync::Arc::new(clock.clone()),
        );
        let junk = make_contract_key(1);
        let hot_subscribed = make_contract_key(2);
        manager.record_contract_access(junk, 121, AccessType::Put, HostingCause::Other);
        manager.record_contract_access(hot_subscribed, 121, AccessType::Put, HostingCause::Other);
        manager.add_downstream_subscriber(&hot_subscribed, make_peer_key(10));

        // Combined CPU (160k + 150k = 310k us/s) exceeds the 250k us/s ceiling.
        // Shedding `junk` alone brings CPU to 150k <= 250k, so `hot_subscribed`
        // survives as Tier 1 (downstream-subscribed).
        let snapshot = ContractCostSnapshot {
            total_cpu_us_per_sec: 310_000.0,
            per_contract_cpu: [(*junk.id(), 160_000.0), (*hot_subscribed.id(), 150_000.0)]
                .into_iter()
                .collect(),
            ..Default::default()
        };

        let result = manager.sweep_expired_hosting_unified(&snapshot, None);
        let expired_keys: Vec<ContractKey> = result.expired.iter().map(|(k, _)| *k).collect();
        assert_eq!(
            expired_keys,
            vec![junk],
            "the zero-subscriber cost offender is shed; the subscribed contract stays in Tier 1"
        );
        assert!(
            result.evicted_in_use_teardown.is_empty(),
            "zero-subscriber cost victims need no in-use teardown"
        );
        assert!(!manager.is_hosting_contract(&junk));
        assert!(manager.is_hosting_contract(&hot_subscribed));

        // Under unchanged residual load (150k <= 250k), nothing else is shed.
        let residual = ContractCostSnapshot {
            total_cpu_us_per_sec: 150_000.0,
            per_contract_cpu: [(*hot_subscribed.id(), 150_000.0)].into_iter().collect(),
            ..Default::default()
        };
        let again = manager.sweep_expired_hosting_unified(&residual, None);
        assert!(again.expired.is_empty());
        assert!(manager.is_hosting_contract(&hot_subscribed));

        // Protection follows the subscriber: once the downstream subscriber
        // leaves and the contract alone exceeds the CPU ceiling, it becomes a
        // Tier 0 victim and is shed.
        manager.remove_downstream_subscriber(&hot_subscribed, &make_peer_key(10));
        let over_alone = ContractCostSnapshot {
            total_cpu_us_per_sec: 300_000.0,
            per_contract_cpu: [(*hot_subscribed.id(), 300_000.0)].into_iter().collect(),
            ..Default::default()
        };
        let after_unsub = manager.sweep_expired_hosting_unified(&over_alone, None);
        let after_keys: Vec<ContractKey> = after_unsub.expired.iter().map(|(k, _)| *k).collect();
        assert_eq!(after_keys, vec![hot_subscribed]);
        assert!(!manager.is_hosting_contract(&hot_subscribed));
    }

    /// STORM-FREQUENCY integration test (#4861, #6636): drive the real
    /// production tiny-payload update storm through `Meter`, read unfiltered
    /// rates via `contract_cost_rates_unfiltered_multi`, and run
    /// `sweep_expired_hosting_unified`.
    ///
    /// Verifies:
    /// 1. The byte axis stays well below the 10 MiB/s ceiling, while the
    ///    message-rate axis sees the real storm rate (~36 msgs/s > 25 msgs/s).
    /// 2. The zero-read storm contract (`junk`) is shed while a genuinely read
    ///    moderate-rate contract (`read_hot`) and a single large-state burst
    ///    amortized over the 5-minute window (`burst`) survive.
    #[tokio::test]
    async fn storm_frequency_profile_crosses_cost_trigger_through_real_meter() {
        use crate::topology::meter::{AttributionSource, Meter, ResourceType};

        let meter = Meter::new_with_window_size(100);
        let t0 = Instant::now();
        let junk = make_contract_key(1);
        let read_hot = make_contract_key(2);
        let burst = make_contract_key(3);

        // 10 minutes of tiny-payload storm on `junk` (~36 msgs/s, 121 B each),
        // plus a modest-rate genuinely read contract (`read_hot`, ~12 msgs/s).
        for i in 0..375u64 {
            let at = t0 + Duration::from_millis(1600 * i);
            meter.report(
                &AttributionSource::Contract(*junk.id()),
                ResourceType::BroadcastMessagesSent,
                58.0,
                at,
            );
            meter.report(
                &AttributionSource::Contract(*junk.id()),
                ResourceType::BroadcastFanoutCost,
                121.0 * 58.0,
                at,
            );
            meter.report(
                &AttributionSource::Contract(*read_hot.id()),
                ResourceType::BroadcastMessagesSent,
                19.0,
                at,
            );
            meter.report(
                &AttributionSource::Contract(*read_hot.id()),
                ResourceType::BroadcastFanoutCost,
                121.0 * 19.0,
                at,
            );
        }
        let now = t0 + Duration::from_secs(600);
        // Single large-state fan-out burst (5 MB x 30 targets = 150 MB once,
        // amortized over 300s to ~500 KB/s << 10 MiB/s ceiling).
        meter.report(
            &AttributionSource::Contract(*burst.id()),
            ResourceType::BroadcastMessagesSent,
            30.0,
            now - Duration::from_secs(1),
        );
        meter.report(
            &AttributionSource::Contract(*burst.id()),
            ResourceType::BroadcastFanoutCost,
            5.0 * 1024.0 * 1024.0 * 30.0,
            now - Duration::from_secs(1),
        );

        let rates = meter.contract_cost_rates_unfiltered_multi(
            &[
                ResourceType::ExecCpuMicros,
                ResourceType::BroadcastFanoutCost,
                ResourceType::BroadcastMessagesSent,
            ],
            now,
            cache::COST_RATE_MIN_WINDOW,
        );
        let [cpu, fanout, msgs]: [_; 3] = rates.try_into().expect("3 axes requested");

        let junk_byte_rate = fanout.1.get(junk.id()).copied().unwrap_or(0.0);
        assert!(
            junk_byte_rate < cache::DEFAULT_FANOUT_BANDWIDTH_CEILING_BYTES_PER_SEC / 100.0,
            "tiny-payload storm must be tiny on the byte axis (got {junk_byte_rate} B/s)"
        );
        let junk_msg_rate = msgs.1.get(junk.id()).copied().unwrap_or(0.0);
        assert!(
            junk_msg_rate > cache::DEFAULT_UPDATE_MSG_RATE_CEILING_PER_SEC,
            "saturated-buffer rate must see the ~36 msgs/s storm, got {junk_msg_rate}/s"
        );

        let snapshot = ContractCostSnapshot {
            total_cpu_us_per_sec: cpu.0,
            total_fanout_bw_bytes_per_sec: fanout.0,
            total_update_msgs_per_sec: msgs.0,
            per_contract_cpu: cpu.1,
            per_contract_fanout_bw: fanout.1,
            per_contract_update_msgs: msgs.1,
        };

        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let manager = HostingManager::with_time_source(
            DEFAULT_HOSTING_BUDGET_BYTES,
            std::sync::Arc::new(clock.clone()),
        );
        manager.record_contract_access(junk, 121, AccessType::Put, HostingCause::Other);
        manager.record_contract_access(read_hot, 121, AccessType::Put, HostingCause::Other);
        manager.record_contract_access(
            burst,
            5 * 1024 * 1024,
            AccessType::Put,
            HostingCause::Other,
        );
        // Genuine GET reads raise `read_hot`'s marginal value well above `junk`.
        for _ in 0..5 {
            manager.record_contract_access(read_hot, 121, AccessType::Get, HostingCause::Other);
        }

        let result = manager.sweep_expired_hosting_unified(&snapshot, None);
        let expired_keys: Vec<ContractKey> = result.expired.iter().map(|(k, _)| *k).collect();
        assert_eq!(
            expired_keys,
            vec![junk],
            "the zero-read update storm must be shed so total msg rate drops back below ceiling"
        );
        assert!(result.evicted_in_use_teardown.is_empty());
        assert!(!manager.is_hosting_contract(&junk));
        assert!(
            manager.is_hosting_contract(&read_hot),
            "the genuinely read contract must survive once the storm is shed"
        );
        assert!(
            manager.is_hosting_contract(&burst),
            "a single amortized fan-out burst below ceiling must survive"
        );
    }

    /// Fast-cadence (0.5s) zero-read update storm is shed end-to-end through
    /// `Meter::contract_cost_rates_unfiltered_multi` and the unified sweep.
    #[tokio::test]
    async fn fast_cadence_storm_is_shed_through_real_sweep() {
        use crate::topology::meter::{AttributionSource, Meter, ResourceType};

        let meter = Meter::new_with_window_size(100);
        let t0 = Instant::now();
        let fast_junk = make_contract_key(1);

        for i in 0..800u64 {
            meter.report(
                &AttributionSource::Contract(*fast_junk.id()),
                ResourceType::BroadcastMessagesSent,
                58.0,
                t0 + Duration::from_millis(500 * i),
            );
        }
        let now = t0 + Duration::from_millis(500 * 799) + Duration::from_secs(1);

        let rates = meter.contract_cost_rates_unfiltered_multi(
            &[
                ResourceType::ExecCpuMicros,
                ResourceType::BroadcastFanoutCost,
                ResourceType::BroadcastMessagesSent,
            ],
            now,
            cache::COST_RATE_MIN_WINDOW,
        );
        let [cpu, fanout, msgs]: [_; 3] = rates.try_into().expect("3 axes requested");
        let rate = msgs.1.get(fast_junk.id()).copied().unwrap_or(0.0);
        assert!(
            rate > cache::DEFAULT_UPDATE_MSG_RATE_CEILING_PER_SEC,
            "0.5s-cadence storm must exceed message-rate ceiling (got {rate}/s)"
        );

        let snapshot = ContractCostSnapshot {
            total_cpu_us_per_sec: cpu.0,
            total_fanout_bw_bytes_per_sec: fanout.0,
            total_update_msgs_per_sec: msgs.0,
            per_contract_cpu: cpu.1,
            per_contract_fanout_bw: fanout.1,
            per_contract_update_msgs: msgs.1,
        };

        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let manager = HostingManager::with_time_source(
            DEFAULT_HOSTING_BUDGET_BYTES,
            std::sync::Arc::new(clock.clone()),
        );
        manager.record_contract_access(fast_junk, 121, AccessType::Put, HostingCause::Other);

        let result = manager.sweep_expired_hosting_unified(&snapshot, None);
        let expired_keys: Vec<ContractKey> = result.expired.iter().map(|(k, _)| *k).collect();
        assert_eq!(
            expired_keys,
            vec![fast_junk],
            "the fast-cadence zero-demand storm must be shed end-to-end"
        );
        assert!(!manager.is_hosting_contract(&fast_junk));
    }

    /// Zero slack eviction (#6636): with empty ongoing costs and slack on disk
    /// and resident memory, `sweep_expired_hosting()` evicts nothing.
    #[tokio::test]
    async fn sweep_without_cost_axes_never_cost_evicts() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let junk = make_contract_key(1);
        manager.record_contract_access(junk, 121, AccessType::Put, HostingCause::Other);
        let result = manager.sweep_expired_hosting();
        assert!(result.expired.is_empty());
        assert!(manager.is_hosting_contract(&junk));
        assert_eq!(manager.hosting_cache_stats().budget_evictions_total, 0);
    }

    /// `subscribed_keys_in` (the bounded connection-drop-shadow lookup, #4642)
    /// returns only subscribed matches, and both caps hard-bound the work.
    #[test]
    fn subscribed_keys_in_matches_and_bounds() {
        use std::collections::HashSet;
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        for seed in 1..=6u8 {
            manager.subscribe(make_contract_key(seed));
        }
        // wanted = instance-ids of two subscribed contracts + one we never
        // subscribed to (seed 99).
        let wanted: HashSet<ContractInstanceId> = [
            *make_contract_key(2).id(),
            *make_contract_key(4).id(),
            *make_contract_key(99).id(),
        ]
        .into_iter()
        .collect();

        // Generous caps: exactly the two subscribed matches (99 excluded).
        let mut got = manager.subscribed_keys_in(&wanted, 1024, 32);
        got.sort_by(|a, b| a.id().as_bytes().cmp(b.id().as_bytes()));
        assert_eq!(got, vec![make_contract_key(2), make_contract_key(4)]);

        // `max_matches` caps the result (bounds the expensive build count).
        assert_eq!(manager.subscribed_keys_in(&wanted, 1024, 1).len(), 1);

        // `scan_cap` bounds the scan itself: examine zero entries → find none.
        assert!(manager.subscribed_keys_in(&wanted, 0, 32).is_empty());
    }

    /// `subscribed_keys_in` excludes expired leases (same freshness semantics as
    /// `get_subscribed_contracts`), driven purely by the injected clock.
    #[tokio::test]
    async fn subscribed_keys_in_excludes_expired_leases() {
        use std::collections::HashSet;
        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let manager = HostingManager::with_time_source(
            DEFAULT_HOSTING_BUDGET_BYTES,
            std::sync::Arc::new(clock.clone()),
        );
        let contract = make_contract_key(7);
        manager.subscribe(contract);
        let wanted: HashSet<ContractInstanceId> = [*contract.id()].into_iter().collect();
        assert_eq!(
            manager.subscribed_keys_in(&wanted, 1024, 32),
            vec![contract],
            "a fresh lease is matched"
        );

        clock.advance_time(SUBSCRIPTION_LEASE_DURATION + Duration::from_secs(1));
        assert!(
            manager.subscribed_keys_in(&wanted, 1024, 32).is_empty(),
            "an expired lease must not be matched"
        );
    }

    /// The injected time source (`with_time_source`) drives the manager's
    /// clock: subscription-lease expiry crosses `SUBSCRIPTION_LEASE_DURATION`
    /// purely by advancing the injected clock, with no wall time passing. This
    /// is the manager-level primitive that unblocks deterministic eviction/TTL
    /// simulations (#4642 piece A) — production hardcoded `InstantTimeSrc`, so a
    /// sim could not fast-forward the 8-minute gate.
    #[tokio::test]
    async fn test_with_time_source_lease_expiry_follows_injected_clock() {
        use crate::util::time_source::SharedMockTimeSource;

        let clock = SharedMockTimeSource::new();
        let manager = HostingManager::with_time_source(
            DEFAULT_HOSTING_BUDGET_BYTES,
            std::sync::Arc::new(clock.clone()),
        );
        let contract = make_contract_key(1);

        manager.subscribe(contract);
        assert!(
            manager.is_subscribed(&contract),
            "a fresh lease should be active"
        );

        // Advance the injected clock to just before the lease boundary.
        clock.advance_time(SUBSCRIPTION_LEASE_DURATION - Duration::from_secs(1));
        assert!(
            manager.is_subscribed(&contract),
            "lease should still be active one second before expiry"
        );

        // Cross the lease boundary purely via the injected clock.
        clock.advance_time(Duration::from_secs(2));
        assert!(
            !manager.is_subscribed(&contract),
            "lease should expire once the injected clock passes SUBSCRIPTION_LEASE_DURATION"
        );
    }

    #[tokio::test]
    async fn test_new_uses_configured_budget() {
        let custom_budget = 256 * 1024 * 1024_u64;
        let manager = HostingManager::new(custom_budget);
        assert_eq!(
            manager.hosting_budget_bytes(),
            custom_budget,
            "HostingManager::new should pass the budget through to the cache"
        );

        // The default constructor uses the in-code default, which is now
        // RAM-scaled (#4642 A2) rather than the fixed test constant — assert
        // against the production default fn so this doesn't flake on a
        // low-memory / cgroup-limited CI host (Codex #4644 review).
        let default_manager = HostingManager::default();
        assert_eq!(
            default_manager.hosting_budget_bytes(),
            default_hosting_budget_bytes()
        );
    }

    /// Local-client GET hit-rate counters (#4642 A3) are driven by explicit
    /// serve/forward signals from the client GET handler, not by cache
    /// membership, and accumulate monotonically per node.
    #[test]
    fn test_local_get_hit_rate_counters() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        assert_eq!(manager.local_get_serves(), 0);
        assert_eq!(manager.local_get_forwards(), 0);

        manager.record_local_get_serve();
        manager.record_local_get_serve();
        manager.record_local_get_forward();

        assert_eq!(manager.local_get_serves(), 2, "two local serves recorded");
        assert_eq!(manager.local_get_forwards(), 1, "one forward recorded");
    }

    #[tokio::test]
    async fn test_subscribe_renews_existing() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(1);

        let first = manager.subscribe(contract);
        let second = manager.subscribe(contract);

        assert!(first.is_new);
        assert!(!second.is_new);
        assert!(second.expires_at >= first.expires_at);
    }

    #[tokio::test]
    async fn test_unsubscribe_removes_subscription() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(1);

        manager.subscribe(contract);
        assert!(manager.is_subscribed(&contract));

        manager.unsubscribe(&contract);
        assert!(!manager.is_subscribed(&contract));
    }

    #[tokio::test]
    async fn test_renew_subscription() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(1);

        // Renew non-existent subscription fails
        assert!(!manager.renew_subscription(&contract));

        // Subscribe then renew succeeds
        manager.subscribe(contract);
        assert!(manager.renew_subscription(&contract));
    }

    #[tokio::test]
    async fn test_get_subscribed_contracts() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let c1 = make_contract_key(1);
        let c2 = make_contract_key(2);
        let c3 = make_contract_key(3);

        manager.subscribe(c1);
        manager.subscribe(c2);
        manager.subscribe(c3);
        manager.unsubscribe(&c2);

        let subscribed = manager.get_subscribed_contracts();
        assert_eq!(subscribed.len(), 2);
        assert!(subscribed.contains(&c1));
        assert!(!subscribed.contains(&c2));
        assert!(subscribed.contains(&c3));
    }

    /// Pin: `subscribe(...)` must be visible in
    /// `dashboard_subscription_snapshot()` immediately. The
    /// previous parallel `network_status` mirror silently drifted
    /// after the SUBSCRIBE migration (PR #3806 → #3981).
    #[tokio::test]
    async fn dashboard_snapshot_reflects_active_subscriptions() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let c1 = make_contract_key(1);
        let c2 = make_contract_key(2);

        // Empty before any subscription.
        assert!(manager.dashboard_subscription_snapshot().is_empty());

        // Subscribing makes the contract visible to the dashboard.
        manager.subscribe(c1);
        let snap = manager.dashboard_subscription_snapshot();
        assert_eq!(snap.len(), 1);
        assert_eq!(snap[0].key, c1);
        assert!(snap[0].last_updated_secs.is_none());

        // record_contract_update populates last_updated_secs.
        manager.record_contract_update(&c1);
        let snap = manager.dashboard_subscription_snapshot();
        assert!(snap[0].last_updated_secs.is_some());

        // Multiple subscriptions are reflected.
        manager.subscribe(c2);
        let snap = manager.dashboard_subscription_snapshot();
        assert_eq!(snap.len(), 2);

        // Unsubscribe removes the entry.
        manager.unsubscribe(&c1);
        let snap = manager.dashboard_subscription_snapshot();
        assert_eq!(snap.len(), 1);
        assert_eq!(snap[0].key, c2);

        // record_contract_update on a non-subscribed contract is a no-op
        // (matches the legacy network_status::record_contract_updated
        // semantics, which silently dropped updates for unknown keys).
        manager.record_contract_update(&c1);
        let snap = manager.dashboard_subscription_snapshot();
        assert_eq!(snap.len(), 1);
        assert!(snap.iter().all(|s| s.key != c1));
    }

    /// Sort order of `dashboard_subscription_snapshot()` must be
    /// deterministic — DashMap iteration order would otherwise leak
    /// through to the rendered dashboard, reshuffling rows on every
    /// 5-second poll. Ties (including `None`/`None` for never-updated
    /// entries) must break by contract-key bytes.
    #[tokio::test]
    async fn dashboard_snapshot_sort_is_deterministic_on_ties() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        // Three contracts with distinct, ordered key-byte prefixes
        // (`make_contract_key(seed)` writes `[seed; 32]` into the
        // ContractInstanceId, so seeds 0x10/0x40/0xF0 sort low/mid/high).
        let low = make_contract_key(0x10);
        let mid = make_contract_key(0x40);
        let high = make_contract_key(0xF0);

        // Subscribe all three, then drive `last_updated` to the same
        // wall-clock timestamp for `low` and `high`. `mid` stays
        // never-updated, so it must sort to the end.
        manager.subscribe(low);
        manager.subscribe(mid);
        manager.subscribe(high);
        manager.record_contract_update(&high);
        manager.record_contract_update(&low);

        let snap = manager.dashboard_subscription_snapshot();
        assert_eq!(snap.len(), 3);
        // `low` and `high` share `last_updated_secs` (both 0 immediately
        // after `record_contract_update`); the byte-key tie-break must
        // place `low` before `high`. `mid` (never updated) goes last.
        assert_eq!(
            snap.iter().map(|s| s.key).collect::<Vec<_>>(),
            vec![low, high, mid],
            "snapshot must be ordered (low, high, mid); got {:?}",
            snap.iter().map(|s| s.key).collect::<Vec<_>>()
        );

        // Re-poll: the order MUST be the same. (Pre-fix: DashMap
        // iteration order would shuffle on every call.)
        for _ in 0..5 {
            let again = manager.dashboard_subscription_snapshot();
            assert_eq!(
                again.iter().map(|s| s.key).collect::<Vec<_>>(),
                vec![low, high, mid],
                "repeated snapshots must be byte-stable"
            );
        }
    }

    /// Subscription renewal must not reset `subscribed_since`, otherwise
    /// the dashboard's "subscribed for X seconds" reading would flip back
    /// to ~0 every renewal interval (2 min) for every River user.
    #[tokio::test]
    async fn dashboard_snapshot_preserves_subscribed_since_across_renewals() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let c = make_contract_key(1);

        let read_lease = || {
            *manager
                .active_subscriptions
                .get(&c)
                .expect("subscription must exist")
        };

        manager.subscribe(c);
        let initial = read_lease();

        manager.subscribe(c);
        let renewed = read_lease();

        assert_eq!(
            renewed.subscribed_since, initial.subscribed_since,
            "subscribed_since must be preserved across renewals"
        );
        assert!(
            renewed.expires_at >= initial.expires_at,
            "expires_at must monotonically advance on renewal"
        );
    }

    #[tokio::test]
    async fn test_active_subscription_count() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);

        assert_eq!(manager.active_subscription_count(), 0);

        manager.subscribe(make_contract_key(1));
        manager.subscribe(make_contract_key(2));
        assert_eq!(manager.active_subscription_count(), 2);

        manager.unsubscribe(&make_contract_key(1));
        assert_eq!(manager.active_subscription_count(), 1);
    }

    #[test]
    fn test_client_subscription_basic() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let instance_id = ContractInstanceId::new([1; 32]);
        let client_id = crate::client_events::ClientId::next();

        let result = manager.add_client_subscription(&instance_id, client_id);
        assert!(result.is_first_client);
        assert!(manager.has_client_subscriptions(&instance_id));

        let is_last = manager.remove_client_subscription(&instance_id, client_id);
        assert!(is_last);
        assert!(!manager.has_client_subscriptions(&instance_id));
    }

    #[test]
    fn test_client_subscription_multiple_clients() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let instance_id = ContractInstanceId::new([1; 32]);
        let client1 = crate::client_events::ClientId::next();
        let client2 = crate::client_events::ClientId::next();

        let r1 = manager.add_client_subscription(&instance_id, client1);
        let r2 = manager.add_client_subscription(&instance_id, client2);

        assert!(r1.is_first_client);
        assert!(!r2.is_first_client);

        let is_last1 = manager.remove_client_subscription(&instance_id, client1);
        assert!(!is_last1); // client2 still subscribed

        let is_last2 = manager.remove_client_subscription(&instance_id, client2);
        assert!(is_last2);
    }

    /// ANT-2026-VCHSBVO6: the sweep records the client, and the record is a
    /// bounded FIFO so a flood of connections cannot grow it without limit.
    #[test]
    fn sweep_records_the_client_and_the_record_is_bounded() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let first = crate::client_events::ClientId::next();
        assert!(!manager.is_client_disconnected(first));
        manager.remove_client_from_all_subscriptions(first);
        assert!(manager.is_client_disconnected(first));

        for _ in 0..MAX_REMEMBERED_DISCONNECTED_CLIENTS {
            manager.remove_client_from_all_subscriptions(crate::client_events::ClientId::next());
        }
        assert!(
            !manager.is_client_disconnected(first),
            "the oldest record is forgotten once the bound is reached"
        );
        let last = crate::client_events::ClientId::next();
        manager.remove_client_from_all_subscriptions(last);
        assert!(manager.is_client_disconnected(last));
        assert_eq!(
            manager.disconnected_clients.lock().members.len(),
            MAX_REMEMBERED_DISCONNECTED_CLIENTS
        );
    }

    #[test]
    fn test_hosting_cache_basic() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let key = make_contract_key(1);

        assert!(!manager.is_hosting_contract(&key));
        assert_eq!(manager.hosting_contracts_count(), 0);

        manager.record_contract_access(key, 1000, AccessType::Put, HostingCause::Other);

        assert!(manager.is_hosting_contract(&key));
        assert_eq!(manager.hosting_contracts_count(), 1);
    }

    #[test]
    fn test_subscription_backoff() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(1);

        // Initially can request
        assert!(manager.can_request_subscription(&contract));

        // Mark pending
        assert!(manager.mark_subscription_pending(contract));

        // Can't request while pending
        assert!(!manager.can_request_subscription(&contract));

        // Complete with failure
        manager.complete_subscription_request(&contract, false);

        // Now in backoff - can't request immediately
        assert!(!manager.can_request_subscription(&contract));
    }

    #[test]
    fn test_should_host() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(1);

        // Not hosting initially
        assert!(!manager.should_host(&contract));

        // Add to hosting cache
        manager.record_contract_access(contract, 1000, AccessType::Put, HostingCause::Other);
        assert!(manager.should_host(&contract));
    }

    /// Regression test for #3546: hosted-only contracts must NOT be in the
    /// renewal list. Including them caused subscription storms (#3763 incident).
    #[test]
    fn test_hosted_contract_not_in_renewal_after_restart() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(42);
        manager.record_contract_access(contract, 1000, AccessType::Get, HostingCause::Other);
        assert!(manager.is_hosting_contract(&contract));
        assert!(
            manager.contracts_needing_renewal().is_empty(),
            "Hosted-only contract must NOT be in renewal list"
        );
    }

    /// Regression test for #3340: is_receiving_updates must return false when
    /// a contract is only in the hosting LRU cache (no active subscription).
    #[test]
    fn test_is_receiving_updates_excludes_hosting_cache_only() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(1);

        // Not receiving updates initially
        assert!(!manager.is_receiving_updates(&contract));

        // Add to hosting cache only — should_host true, is_receiving_updates false
        manager.record_contract_access(contract, 1000, AccessType::Put, HostingCause::Other);
        assert!(manager.should_host(&contract));
        assert!(
            !manager.is_receiving_updates(&contract),
            "Hosting cache alone should NOT count as receiving updates"
        );

        // Add active subscription — now is_receiving_updates should be true
        manager.subscribe(contract);
        assert!(manager.is_receiving_updates(&contract));
    }

    /// `receiving_updates_source` is a diagnostic view of `is_receiving_updates`
    /// and must agree with it in every state.
    #[test]
    fn receiving_updates_source_agrees_with_is_receiving_updates() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(1);
        let check = |m: &HostingManager, label: &str| {
            let src = m.receiving_updates_source(&contract);
            assert_eq!(
                src.is_receiving(),
                m.is_receiving_updates(&contract),
                "{label}"
            );
            src
        };
        assert_eq!(check(&manager, "idle").label(), "none");
        manager.record_contract_access(contract, 1000, AccessType::Put, HostingCause::Other);
        assert_eq!(check(&manager, "cache only").label(), "none");
        manager.subscribe(contract);
        let src = check(&manager, "lease");
        assert_eq!(src.label(), "subscription_lease");
        assert!(src.lease_age.is_some() && src.lease_remaining.is_some());
        let client_id = crate::client_events::ClientId::next();
        manager.add_client_subscription(contract.id(), client_id);
        assert_eq!(
            check(&manager, "both").label(),
            "lease_and_local_subscription"
        );
        let other = make_contract_key(2);
        manager.add_client_subscription(other.id(), crate::client_events::ClientId::next());
        let src = manager.receiving_updates_source(&other);
        assert_eq!(src.label(), "local_subscription");
        assert_eq!(src.local_clients, 1);
        assert!(manager.is_receiving_updates(&other));
    }

    /// Regression test for #3340: is_receiving_updates with client subscriptions.
    #[test]
    fn test_is_receiving_updates_with_client_subscription() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(1);
        let client_id = crate::client_events::ClientId::next();

        assert!(!manager.is_receiving_updates(&contract));

        manager.add_client_subscription(contract.id(), client_id);
        assert!(manager.is_receiving_updates(&contract));
    }

    /// Characterizes the dashboard subscription snapshot: it must carry the
    /// per-contract freshness (`is_receiving_updates`) and demand (`in_use`)
    /// signals with the correct values.
    ///
    /// NOTE: this asserts the two-phase snapshot's OUTPUT, not deadlock-safety.
    /// The same-shard DashMap re-lock the two-phase split avoids
    /// (`is_receiving_updates` re-`.get()`s `active_subscriptions`) is prevented
    /// BY CONSTRUCTION — phase 2 runs only after the iterator's shard guards
    /// drop. It does NOT manifest in this single-threaded, no-concurrent-writer
    /// test: a re-inlined same-shard read would still pass here. The guard
    /// against re-inlining is the load-bearing comment in
    /// `dashboard_subscription_snapshot`, not this test.
    #[test]
    fn dashboard_subscription_snapshot_reports_freshness_and_demand() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        // Network subscription only: receiving updates, but no local/downstream demand.
        let network_only = make_contract_key(1);
        manager.subscribe(network_only);
        // Network + client subscription: receiving updates AND in use.
        let in_use = make_contract_key(2);
        manager.subscribe(in_use);
        manager.add_client_subscription(in_use.id(), crate::client_events::ClientId::next());

        let snap = manager.dashboard_subscription_snapshot();
        let net = snap
            .iter()
            .find(|c| c.key == network_only)
            .expect("network-only subscription present");
        assert!(
            net.is_receiving_updates,
            "an active network subscription is receiving updates"
        );
        assert!(
            !net.in_use,
            "a network-only subscription has no local/downstream demand"
        );
        let used = snap
            .iter()
            .find(|c| c.key == in_use)
            .expect("in-use subscription present");
        assert!(used.is_receiving_updates);
        assert!(used.in_use, "a client subscription is real demand → in_use");
    }

    /// `hosted_by_reason` must PARTITION the hosting cache: one bucket per
    /// contract, counts summing to the cache size and bytes to its used bytes.
    /// The classification is priority-ordered, so each case below is set up
    /// with every HIGHER-priority signal deliberately absent — a contract with
    /// both a local client subscription and downstream subscribers must land in
    /// `local_client` only, never be counted twice.
    #[test]
    fn hosted_by_reason_partitions_the_hosting_cache() {
        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let manager = HostingManager::with_time_source(
            DEFAULT_HOSTING_BUDGET_BYTES,
            std::sync::Arc::new(clock.clone()),
        );

        // Empty cache: every bucket zero (a real datapoint, not absence).
        let empty = manager.hosted_by_reason();
        for reason in HostingReason::ALL {
            assert_eq!(empty.count(reason), 0, "{reason:?} on an empty cache");
            assert_eq!(empty.bytes(reason), 0, "{reason:?} on an empty cache");
        }

        // One contract per reason, distinct sizes so a mis-bucketed contract
        // shows up in the bytes assertions too.
        let local_client = make_contract_key(1);
        let downstream = make_contract_key(2);
        let subscribed = make_contract_key(3);
        let local_access = make_contract_key(4);
        let abandoned = make_contract_key(5);
        let routed = make_contract_key(6);
        for (key, size) in [
            (local_client, 100),
            (downstream, 200),
            (subscribed, 400),
            (local_access, 800),
            (abandoned, 1_600),
            (routed, 3_200),
        ] {
            manager.record_contract_access(key, size, AccessType::Get, HostingCause::Other);
        }

        // `local_client` ALSO gets a downstream subscriber and a network
        // subscription: priority must keep it in exactly one bucket.
        manager.add_client_subscription(local_client.id(), crate::client_events::ClientId::next());
        manager.add_downstream_subscriber(&local_client, make_peer_key(10));
        manager.subscribe(local_client);

        // `downstream` also holds a network subscription — downstream wins.
        manager.add_downstream_subscriber(&downstream, make_peer_key(11));
        manager.subscribe(downstream);

        manager.subscribe(subscribed);
        manager.mark_local_client_access(&local_access);

        // Abandonment is a transition, not a flag: subscribe a downstream peer
        // and take it away again.
        manager.add_downstream_subscriber(&abandoned, make_peer_key(12));
        manager.remove_downstream_subscriber(&abandoned, &make_peer_key(12));

        // `routed` gets nothing beyond the GET that seeded it.

        // `restored` arrives the way a restart delivers it: reloaded from
        // persisted metadata, so `abandoned_at` is reset to None and
        // `seeded_this_run` is false. Without its own bucket this lands in
        // `routed` and claims to have "arrived through a routed GET/PUT".
        let restored = make_contract_key(7);
        {
            let mut cache = manager.hosting_cache.write();
            cache.load_persisted_entry(
                restored,
                6_400,
                AccessType::Get,
                std::time::Duration::from_secs(10),
                false,
            );
        }

        let stats = manager.hosted_by_reason();
        for (reason, size) in [
            (HostingReason::LocalClient, 100),
            (HostingReason::Downstream, 200),
            (HostingReason::Subscribed, 400),
            (HostingReason::LocalAccess, 800),
            (HostingReason::Abandoned, 1_600),
            (HostingReason::Restored, 6_400),
            (HostingReason::Routed, 3_200),
        ] {
            assert_eq!(stats.count(reason), 1, "{reason:?} count");
            assert_eq!(stats.bytes(reason), size, "{reason:?} bytes");
        }

        // The partition property itself — what makes `sum by (reason)` valid.
        let total_count: u64 = HostingReason::ALL.iter().map(|r| stats.count(*r)).sum();
        let total_bytes: u64 = HostingReason::ALL.iter().map(|r| stats.bytes(*r)).sum();
        let cache = manager.hosting_cache_stats();
        assert_eq!(total_count, cache.contract_count, "counts must partition");
        assert_eq!(total_bytes, cache.current_bytes, "bytes must partition");

        // The `local_access` bucket is age-gated on the same window the
        // hosting policy uses. Classifying on the sticky `local_client_access`
        // flag instead would hold this contract here for the node's whole
        // uptime while the policy had long since stopped counting it.
        clock.advance_time(SUBSCRIPTION_LEASE_DURATION + std::time::Duration::from_secs(1));
        assert!(
            !manager.has_recent_local_client_access(&local_access),
            "the policy signal must have expired, or this assertion proves nothing"
        );
        let aged = manager.hosted_by_reason();
        assert_eq!(
            aged.count(HostingReason::LocalAccess),
            0,
            "a stale local access must leave the local_access bucket"
        );
        assert!(
            aged.count(HostingReason::Routed) > stats.count(HostingReason::Routed),
            "and fall through to the residual bucket"
        );
        // The network subscription's lease expires on the same clock, so the
        // exact residual count is not pinned here — only that nothing was lost.
        let aged_total: u64 = HostingReason::ALL.iter().map(|r| aged.count(*r)).sum();
        assert_eq!(aged_total, cache.contract_count, "still a partition");
    }

    /// `Restored` means "reloaded and not read since", so a restored contract
    /// that goes on to serve routed traffic must leave the bucket.
    ///
    /// Classifying on `!seeded_this_run` alone made it sticky for the process
    /// lifetime: nothing ever sets that flag back once an entry exists, so
    /// after any restart `restored` kept the entire persisted hosted set and
    /// `freenet.node.contracts.hosted{reason="routed"}` read near zero
    /// fleet-wide. The partition test does not catch it because it asserts
    /// immediately after loading and never drives an access through.
    #[test]
    fn a_restored_contract_that_serves_traffic_moves_to_routed() {
        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let manager = HostingManager::with_time_source(
            DEFAULT_HOSTING_BUDGET_BYTES,
            std::sync::Arc::new(clock.clone()),
        );

        let key = make_contract_key(1);
        {
            let mut cache = manager.hosting_cache.write();
            cache.load_persisted_entry(
                key,
                6_400,
                AccessType::Get,
                std::time::Duration::from_secs(10),
                false,
            );
        }
        let restored = manager.hosted_by_reason();
        assert_eq!(
            restored.count(HostingReason::Restored),
            1,
            "a freshly reloaded, unread contract is restored"
        );

        // One routed GET, carrying no demand signal of its own — the only
        // thing that changes is that this run has now read it.
        manager.record_contract_access(key, 6_400, AccessType::Get, HostingCause::Other);

        let after = manager.hosted_by_reason();
        assert_eq!(
            after.count(HostingReason::Restored),
            0,
            "a restored contract that has served a read is no longer untouched"
        );
        assert_eq!(
            after.count(HostingReason::Routed),
            1,
            "it is ordinary transit hosting now, which is what routed counts"
        );
        assert_eq!(
            after.bytes(HostingReason::Routed),
            6_400,
            "bytes must move with the count, not be double-counted or dropped"
        );
    }

    /// `is_eviction_eligible` gates the dashboard's "next to evict" badge on the
    /// sweep skip filter, which since 2026-07-08 is `!contract_in_use` ONLY (the
    /// `min_ttl` age gate was dropped — invariant 3). A freshly-accessed, not-in-
    /// use contract is now eligible (the change: it is no longer protected by a
    /// cold-start floor), while an in-use contract reads as NOT eligible so the
    /// badge does not mislabel it.
    #[test]
    fn dashboard_is_eviction_eligible_matches_sweep_skip_filter() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);

        // A freshly-accessed contract with nothing pinning it is ELIGIBLE — there
        // is no longer a `min_ttl` cold-start floor to protect it.
        let evictable = make_contract_key(2);
        let pinned = make_contract_key(3);
        manager.record_contract_access(evictable, 100, AccessType::Get, HostingCause::Other);
        manager.record_contract_access(pinned, 100, AccessType::Get, HostingCause::Other);
        // Pin `pinned` with a local client subscription → contract_in_use true.
        let client = crate::client_events::ClientId::next();
        manager.add_client_subscription(pinned.id(), client);
        assert!(manager.contract_in_use(&pinned));
        assert!(!manager.contract_in_use(&evictable));

        let scores = manager.dashboard_hosting_scores(None);
        let ev = scores
            .iter()
            .find(|s| s.key == evictable)
            .expect("evictable contract present");
        let pin = scores
            .iter()
            .find(|s| s.key == pinned)
            .expect("pinned contract present");
        assert!(
            manager.is_eviction_eligible(ev),
            "fresh and not in use → eligible (the real next victim; no TTL floor)"
        );
        assert!(
            !manager.is_eviction_eligible(pin),
            "in use → NOT eligible (sweep skips it)"
        );
    }

    #[test]
    fn test_contracts_needing_renewal_excludes_hosted_only() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(1);

        // Add to hosting cache (simulating GET operation)
        manager.record_contract_access(contract, 1000, AccessType::Get, HostingCause::Other);

        // Hosted-only contracts should NOT be renewed -- subscribing to all
        // hosted contracts causes subscription storms (#3546). The local
        // cache shortcut (#3761) handles same-session freshness, and the
        // subscription piggyback (#3762) handles post-GET subscription.
        let needs_renewal = manager.contracts_needing_renewal();
        assert!(
            !needs_renewal.contains(&contract),
            "Hosted-only contract should NOT be in renewal list"
        );
    }

    /// #2524: a provisional lease (answered by a non-ring upstream) is due for
    /// renewal at once, but only under the same `contract_in_use` gate as a
    /// near-expiry lease (the #3763 storm guard). A fresh non-provisional lease
    /// is not due; clearing the flag makes the provisional one not due either.
    #[test]
    fn provisional_lease_is_due_at_once_while_in_use() {
        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let manager = HostingManager::with_time_source(
            DEFAULT_HOSTING_BUDGET_BYTES,
            std::sync::Arc::new(clock.clone()),
        );
        let provisional = make_contract_key(1);
        let ordinary = make_contract_key(2);
        for key in [provisional, ordinary] {
            manager.subscribe(key);
        }
        manager.set_subscription_provisional(&provisional, true);
        assert!(manager.is_subscription_provisional(&provisional));
        assert!(
            manager.contracts_needing_renewal().is_empty(),
            "not in use: a provisional lease must not self-renew"
        );

        for key in [provisional, ordinary] {
            manager.add_client_subscription(key.id(), crate::client_events::ClientId::next());
        }
        assert_eq!(manager.contracts_needing_renewal(), vec![provisional]);

        manager.set_subscription_provisional(&provisional, false);
        assert!(manager.contracts_needing_renewal().is_empty());
    }

    /// #2524: an unrepaired provisional lease is due early at most once per
    /// PROVISIONAL_RETRY_INTERVAL after the renewal loop considers it, and the
    /// mark never ages out: a lease kept alive by other `subscribe()` calls
    /// (a forwarded host-formation refreshes it on every downstream renewal)
    /// keeps being retried at the cadence for as long as it stays unrepaired.
    /// Re-marking does not reset the cadence; a repair (clear) does.
    #[test]
    fn provisional_lease_retries_at_the_cadence_until_repaired() {
        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let manager = HostingManager::with_time_source(
            DEFAULT_HOSTING_BUDGET_BYTES,
            std::sync::Arc::new(clock.clone()),
        );
        let key = make_contract_key(1);
        let start = clock.current_time();
        manager.subscribe(key);
        manager.add_client_subscription(key.id(), crate::client_events::ClientId::next());
        manager.set_subscription_provisional(&key, true);
        assert_eq!(manager.contracts_needing_renewal(), vec![key]);

        let step = Duration::from_secs(1);
        for round in 0..6 {
            manager.record_provisional_renewal_attempt(&key);
            manager.set_subscription_provisional(&key, true);
            clock.advance_time(PROVISIONAL_RETRY_INTERVAL - step);
            manager.subscribe(key);
            assert!(
                manager.contracts_needing_renewal().is_empty(),
                "round {round}: not due again before the retry interval"
            );
            clock.advance_time(step);
            manager.subscribe(key);
            assert_eq!(
                manager.contracts_needing_renewal(),
                vec![key],
                "round {round}: due again at the retry interval, the mark never ages out"
            );
        }
        assert!(
            clock.current_time() - start > SUBSCRIPTION_LEASE_DURATION,
            "the rounds outlast a lease duration (where a TTL used to drop the mark)"
        );

        manager.record_provisional_renewal_attempt(&key);
        manager.set_subscription_provisional(&key, false);
        manager.set_subscription_provisional(&key, true);
        assert_eq!(
            manager.contracts_needing_renewal(),
            vec![key],
            "a repair resets the cadence; a later bootstrap answer is due at once"
        );
    }

    /// A host whose only demand is a downstream subscriber must be due for
    /// renewal once its own lease is gone, whether it was removed to re-route
    /// (`force_subscription_renewal`) or lapsed. Nothing else renews it: it has
    /// no live lease, no client and no local access. Without a live downstream
    /// lease, or without hosting the contract, it stays excluded (#3763).
    #[test]
    fn downstream_only_host_without_live_lease_is_due_for_renewal() {
        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let manager = HostingManager::with_time_source(
            DEFAULT_HOSTING_BUDGET_BYTES,
            std::sync::Arc::new(clock.clone()),
        );
        let host = |key: ContractKey| {
            manager.record_contract_access(key, 1000, AccessType::Get, HostingCause::Other);
        };
        let forced = make_contract_key(1);
        let lapsed = make_contract_key(2);
        let unhosted = make_contract_key(3);
        let no_downstream = make_contract_key(4);
        for key in [forced, lapsed, no_downstream] {
            host(key);
        }
        for key in [forced, lapsed, unhosted, no_downstream] {
            manager.subscribe(key);
        }
        for key in [forced, lapsed, unhosted] {
            manager.add_downstream_subscriber(&key, make_peer_key(9));
        }
        assert!(
            manager.contracts_needing_renewal().is_empty(),
            "fresh leases are not due"
        );

        for key in [forced, unhosted, no_downstream] {
            manager.force_subscription_renewal(&key);
        }
        assert_eq!(
            manager.contracts_needing_renewal(),
            vec![forced],
            "only the hosted contract with a downstream and no lease is due"
        );

        // The downstream renews at +5 min; our own lease lapses at +8 min.
        clock.advance_time(Duration::from_secs(5 * 60));
        manager.add_downstream_subscriber(&lapsed, make_peer_key(9));
        clock.advance_time(Duration::from_secs(3 * 60 + 1));
        // Not yet swept: an expired lease is not a live one.
        assert_eq!(
            manager.contracts_needing_renewal(),
            vec![lapsed],
            "due as soon as the lease has expired; `forced` lost its downstream lease"
        );
        assert_eq!(manager.expire_stale_subscriptions(), vec![lapsed]);
        assert_eq!(manager.contracts_needing_renewal(), vec![lapsed]);

        // The downstream registration is itself a lease, so the demand ends.
        clock.advance_time(Duration::from_secs(5 * 60));
        assert!(
            manager.contracts_needing_renewal().is_empty(),
            "an expired downstream lease is not demand, even before the sweep"
        );
    }

    // Removed: test_contracts_needing_renewal_includes_hosted was added in #3763
    // but caused subscription storms. Hosted-only contracts must NOT be renewed.
    // The exclusion test (test_contracts_needing_renewal_excludes_hosted_only)
    // covers the correct behavior.

    /// Regression: a node that merely relays a SUBSCRIBE response for some
    /// other peer must NOT end up with the contract in its own
    /// `active_subscriptions`, and consequently must NOT appear in
    /// `contracts_needing_renewal()`.
    ///
    /// Before the fix to `operations::subscribe::SubscribeMsgResult::Subscribed`,
    /// every relay on a SUBSCRIBE response path called `ring.subscribe(*key)`
    /// unconditionally. That installed a lease in `active_subscriptions`,
    /// which `contracts_needing_renewal()` path #1 would then pick up every
    /// ~2 minutes and spawn a fresh subscribe for — routing through new
    /// relays that *also* installed leases, compounding with each cycle.
    /// The feedback loop shows up as the 85+ phantom contracts observed on
    /// the `technic` peer's local dashboard (see commit message).
    ///
    /// This test models the post-fix relay state as "contract has a
    /// downstream subscriber registered, but no `subscribe()` lease", which
    /// is what the SUBSCRIBE Response relay branch now does. The assertion
    /// is that such a relay does not get recruited into the renewal cycle.
    #[test]
    fn test_relay_downstream_only_not_in_renewal() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(77);
        let downstream = make_peer_key(42);

        // Relay state: we've accepted a downstream subscriber for the
        // contract, but we have not called `subscribe()` on our own behalf
        // (we're just forwarding Updates for someone else) and we have no
        // local client expressing interest.
        assert!(
            manager
                .add_downstream_subscriber(&contract, downstream.clone())
                .was_accepted()
        );

        // Invariant 1: we did not install a self-subscription lease.
        assert!(
            !manager.is_subscribed(&contract),
            "Relay must not have an active subscription lease just from \
             registering a downstream subscriber"
        );
        assert!(
            manager.get_subscribed_contracts().is_empty(),
            "active_subscriptions must be empty on a pure-relay peer"
        );

        // Invariant 2: the contract is not in the renewal set. This is the
        // load-bearing property: if the relay were in `active_subscriptions`,
        // `contracts_needing_renewal()` path #1 (expiring active leases)
        // would pick it up and spawn a new subscribe, recruiting more
        // relays. A downstream registration alone must NOT trigger renewal for
        // a contract this node does not host. (A host with a live downstream
        // is renewed: downstream_only_host_without_live_lease_is_due_for_renewal.)
        let needs_renewal = manager.contracts_needing_renewal();
        assert!(
            !needs_renewal.contains(&contract),
            "Pure-relay peer must not appear in contracts_needing_renewal \
             (relay-subscription feedback loop regression, see \
             subscribe.rs::SubscribeMsgResult::Subscribed)"
        );

        // Invariant 3: downstream registration still works as intended —
        // the relay holds the downstream peer so UPDATE broadcasts can be
        // forwarded. This is the *correct* mechanism for a relay to receive
        // and propagate updates, without inflating subscription trees.
        assert!(manager.has_downstream_subscribers(&contract));
    }

    // Superseded: startup revalidation window removed in #3546 to prevent
    // subscription accumulation storms. Hosted-only contracts are no longer
    // proactively renewed at startup. Replaced by test_hosted_contracts_not_renewed_at_scale.
    #[ignore]
    #[test]
    fn test_hosted_contract_renewed_despite_no_interest() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(42);
        manager.record_contract_access(contract, 1000, AccessType::Get, HostingCause::Other);
        assert!(manager.is_hosting_contract(&contract));
        // Before #3546: contracts_needing_renewal() included this during startup window
        // After #3546: hosted-only contracts are never included
        let renewals = manager.contracts_needing_renewal();
        assert!(
            !renewals.contains(&contract),
            "Hosted contract should NOT be in renewal list (startup window removed in #3546)"
        );
    }

    // Superseded: startup revalidation window removed in #3546.
    // Hosted contracts loaded from disk are no longer auto-subscribed on startup.
    #[ignore]
    #[test]
    fn test_startup_revalidation_includes_hosted_contracts() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(1);
        manager.record_contract_access(contract, 1000, AccessType::Get, HostingCause::Other);
        // Before #3546: during startup window, this would be in renewal list
        // After #3546: hosted-only contracts are never renewed
        let needs_renewal = manager.contracts_needing_renewal();
        assert!(
            !needs_renewal.contains(&contract),
            "Hosted contract should NOT be in renewal list (startup window removed in #3546)"
        );
    }

    // Superseded: startup revalidation window removed in #3546.
    #[ignore]
    #[test]
    fn test_startup_revalidation_skips_already_subscribed() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(1);
        manager.record_contract_access(contract, 1000, AccessType::Get, HostingCause::Other);
        manager.subscribe(contract);
        let needs_renewal = manager.contracts_needing_renewal();
        assert!(
            !needs_renewal.contains(&contract),
            "Already-subscribed contract should not be in renewal list"
        );
    }

    // Superseded: startup revalidation window removed in #3546.
    #[ignore]
    #[test]
    fn test_startup_revalidation_window_expires() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(1);
        manager.record_contract_access(contract, 1000, AccessType::Get, HostingCause::Other);
        let needs_renewal = manager.contracts_needing_renewal();
        assert!(
            !needs_renewal.contains(&contract),
            "Hosted-only contract should NOT be in renewal list"
        );
    }

    // Superseded: startup revalidation window removed in #3546.
    #[ignore]
    #[test]
    fn test_startup_revalidation_multiple_contracts() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract_a = make_contract_key(1);
        let contract_b = make_contract_key(2);
        let contract_c = make_contract_key(3);
        manager.record_contract_access(contract_a, 1000, AccessType::Get, HostingCause::Other);
        manager.record_contract_access(contract_b, 1000, AccessType::Get, HostingCause::Other);
        manager.record_contract_access(contract_c, 1000, AccessType::Get, HostingCause::Other);
        manager.subscribe(contract_b);
        let client_id = crate::client_events::ClientId::next();
        manager.add_client_subscription(contract_c.id(), client_id);
        let needs_renewal = manager.contracts_needing_renewal();
        // Before #3546: contract_a would be included by startup window
        // After #3546: only contract_c (client subscription) is included
        assert!(
            !needs_renewal.contains(&contract_a),
            "Hosted-only contract_a should NOT be included (startup window removed)"
        );
        assert!(
            !needs_renewal.contains(&contract_b),
            "Subscribed contract_b should be excluded (not expiring soon)"
        );
        assert!(
            needs_renewal.contains(&contract_c),
            "Client-subscribed contract_c should be included"
        );
    }

    /// Verify that hosted contracts are included in renewal and the renewal
    /// system handles scale (200 hosted contracts). Leaving them out of the set
    /// is what prevents subscription storms (#3763); the per-tick batch limit
    /// (`Ring::MAX_RECOVERY_ATTEMPTS_PER_INTERVAL`) only bounds the burst.
    #[test]
    fn test_hosted_contracts_not_renewed_at_scale() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);

        // Simulate 200 relay-cached contracts loaded from disk
        for i in 0..200u8 {
            let contract = make_contract_key(i);
            manager.record_contract_access(contract, 1000, AccessType::Get, HostingCause::Other);
        }
        assert_eq!(manager.hosting_contracts_count(), 200);

        // None should appear in renewal list -- subscribing to all hosted
        // contracts causes subscription storms (#3546, confirmed in #3763).
        let needs_renewal = manager.contracts_needing_renewal();
        assert!(
            needs_renewal.is_empty(),
            "200 hosted-only contracts should NOT be in renewal list, found {}",
            needs_renewal.len()
        );

        // Subscribe to exactly 2 (simulating River client)
        let client_id = crate::client_events::ClientId::next();
        let contract_a = make_contract_key(42);
        let contract_b = make_contract_key(99);
        manager.add_client_subscription(contract_a.id(), client_id);
        manager.add_client_subscription(contract_b.id(), client_id);

        // Only those 2 should need renewal
        let needs_renewal = manager.contracts_needing_renewal();
        assert_eq!(
            needs_renewal.len(),
            2,
            "Only 2 client-subscribed contracts should need renewal, found {}",
            needs_renewal.len()
        );
        assert!(needs_renewal.contains(&contract_a));
        assert!(needs_renewal.contains(&contract_b));
    }

    /// Validates that backoff constants are internally consistent.
    ///
    /// MAX_SUBSCRIPTION_BACKOFF must be shorter than SUBSCRIPTION_LEASE_DURATION,
    /// otherwise a contract at maximum backoff will have its subscription expire
    /// before the next retry — causing permanent subscription loss that only
    /// recovers when the orphan recovery sweep picks it up (up to 30s later).
    ///
    /// This test would have caught the original bug where MAX_SUBSCRIPTION_BACKOFF
    /// was 600s (10 min) but SUBSCRIPTION_LEASE_DURATION was only 480s (8 min).
    #[test]
    fn test_backoff_shorter_than_lease() {
        assert!(
            MAX_SUBSCRIPTION_BACKOFF < SUBSCRIPTION_LEASE_DURATION,
            "MAX_SUBSCRIPTION_BACKOFF ({:?}) must be shorter than \
             SUBSCRIPTION_LEASE_DURATION ({:?}), otherwise subscriptions \
             expire before retry",
            MAX_SUBSCRIPTION_BACKOFF,
            SUBSCRIPTION_LEASE_DURATION
        );
    }

    /// Validates that the full backoff sequence never exceeds the lease duration.
    /// Even after many consecutive failures, no single backoff delay should be
    /// long enough to let the subscription expire.
    #[test]
    fn test_backoff_sequence_within_lease() {
        let backoff =
            ExponentialBackoff::new(INITIAL_SUBSCRIPTION_BACKOFF, MAX_SUBSCRIPTION_BACKOFF);
        // Check delays for up to 10 consecutive failures
        for failures in 1..=10 {
            let delay = backoff.delay_for_failures(failures);
            assert!(
                delay < SUBSCRIPTION_LEASE_DURATION,
                "Backoff delay after {} failures ({:?}) exceeds lease ({:?})",
                failures,
                delay,
                SUBSCRIPTION_LEASE_DURATION
            );
        }
    }

    fn make_peer_key(seed: u8) -> PeerKey {
        PeerKey(crate::transport::TransportPublicKey::from_bytes([seed; 32]))
    }

    /// Test that should_unsubscribe_upstream returns true when contract is not
    /// tracked (simulates "contract not found" early return in the Unsubscribe handler).
    #[test]
    fn test_should_unsubscribe_upstream_unknown_contract() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let unknown_contract = make_contract_key(99);

        // Contract never added to any tracking structure
        assert!(
            manager.should_unsubscribe_upstream(&unknown_contract),
            "Unknown contract with no clients and no downstream should return true"
        );
        assert!(!manager.has_downstream_subscribers(&unknown_contract));
        assert!(!manager.has_client_subscriptions(unknown_contract.id()));
    }

    #[test]
    fn test_should_unsubscribe_upstream() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(1);
        let peer = make_peer_key(10);
        let client_id = crate::client_events::ClientId::next();

        // No clients, no downstream -> should unsubscribe
        assert!(manager.should_unsubscribe_upstream(&contract));

        // Add downstream subscriber -> should NOT unsubscribe
        manager.add_downstream_subscriber(&contract, peer.clone());
        assert!(!manager.should_unsubscribe_upstream(&contract));

        // Remove downstream -> should unsubscribe again
        manager.remove_downstream_subscriber(&contract, &peer);
        assert!(manager.should_unsubscribe_upstream(&contract));

        // Add client subscription -> should NOT unsubscribe
        manager.add_client_subscription(contract.id(), client_id);
        assert!(!manager.should_unsubscribe_upstream(&contract));
    }

    // =========================================================================
    // Upstream Unsubscribe Decision Logic Tests
    // =========================================================================

    /// Simulate chain propagation: downstream peer unsubscribes, node checks
    /// whether it should propagate the unsubscribe upstream.
    ///
    /// Scenario: A -> B -> C (subscription tree). C unsubscribes from B.
    /// B has no other downstream subscribers and no local clients, so B
    /// should propagate the unsubscribe to A.
    #[test]
    fn test_chain_propagation_single_downstream() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(10);
        let downstream_c = make_peer_key(30);

        // B is hosting the contract with C as the only downstream subscriber
        manager.subscribe(contract);
        manager.add_downstream_subscriber(&contract, downstream_c.clone());

        // C unsubscribes from B
        assert!(manager.remove_downstream_subscriber(&contract, &downstream_c));

        // B has no local clients and no remaining downstream -> should propagate
        assert!(
            manager.should_unsubscribe_upstream(&contract),
            "Node with no clients and no downstream should propagate unsubscribe upstream"
        );
    }

    /// Scenario: A -> B, C -> B. C unsubscribes, but A is still subscribed.
    /// B should NOT propagate upstream because A remains as a downstream subscriber.
    #[test]
    fn test_no_propagation_with_remaining_downstream() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(10);
        let downstream_a = make_peer_key(10);
        let downstream_c = make_peer_key(30);

        // B hosts contract with both A and C as downstream subscribers
        manager.subscribe(contract);
        manager.add_downstream_subscriber(&contract, downstream_a.clone());
        manager.add_downstream_subscriber(&contract, downstream_c.clone());

        // C unsubscribes
        assert!(manager.remove_downstream_subscriber(&contract, &downstream_c));

        // A is still subscribed -> should NOT propagate
        assert!(
            !manager.should_unsubscribe_upstream(&contract),
            "Node with remaining downstream should NOT propagate unsubscribe"
        );
    }

    /// Scenario: Local client still interested even after all downstream peers leave.
    /// Node should NOT propagate upstream because a local WebSocket client is subscribed.
    #[test]
    fn test_no_propagation_with_local_client() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(10);
        let downstream_peer = make_peer_key(10);
        let client_id = crate::client_events::ClientId::next();

        // Node has both a downstream subscriber and a local client
        manager.subscribe(contract);
        manager.add_downstream_subscriber(&contract, downstream_peer.clone());
        manager.add_client_subscription(contract.id(), client_id);

        // Downstream peer unsubscribes
        assert!(manager.remove_downstream_subscriber(&contract, &downstream_peer));

        // Local client still subscribed -> should NOT propagate
        assert!(
            !manager.should_unsubscribe_upstream(&contract),
            "Node with local client should NOT propagate unsubscribe even if downstream is empty"
        );
    }

    /// Simulate client disconnect: when a WebSocket client disconnects, check
    /// that affected contracts can be identified and the unsubscribe decision
    /// is correct.
    #[test]
    fn test_client_disconnect_triggers_unsubscribe_decision() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(10);
        let client_id = crate::client_events::ClientId::next();

        // Client subscribes to a contract (no downstream peers)
        manager.subscribe(contract);
        manager.add_client_subscription(contract.id(), client_id);

        // Client should prevent unsubscribe
        assert!(!manager.should_unsubscribe_upstream(&contract));

        // Client disconnects
        let result = manager.remove_client_from_all_subscriptions(client_id);
        assert_eq!(
            result.affected_contracts.len(),
            1,
            "Disconnect should report the affected contract"
        );
        assert_eq!(result.affected_contracts[0], contract);

        // Now with no client and no downstream -> should unsubscribe
        assert!(
            manager.should_unsubscribe_upstream(&contract),
            "After client disconnect with no downstream, should propagate unsubscribe"
        );
    }

    /// Simulate client disconnect with multiple contracts: only contracts with
    /// no remaining interest should trigger the unsubscribe decision.
    #[test]
    fn test_client_disconnect_partial_unsubscribe() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract_a = make_contract_key(10);
        let contract_b = make_contract_key(20);
        let client_id = crate::client_events::ClientId::next();
        let downstream_peer = make_peer_key(50);

        // Client subscribes to both contracts
        manager.subscribe(contract_a);
        manager.subscribe(contract_b);
        manager.add_client_subscription(contract_a.id(), client_id);
        manager.add_client_subscription(contract_b.id(), client_id);

        // contract_b also has a downstream subscriber
        manager.add_downstream_subscriber(&contract_b, downstream_peer.clone());

        // Client disconnects
        let result = manager.remove_client_from_all_subscriptions(client_id);
        assert_eq!(result.affected_contracts.len(), 2);

        // contract_a: no client, no downstream -> should unsubscribe
        assert!(
            manager.should_unsubscribe_upstream(&contract_a),
            "Contract with no remaining interest should trigger unsubscribe"
        );

        // contract_b: no client, but has downstream -> should NOT unsubscribe
        assert!(
            !manager.should_unsubscribe_upstream(&contract_b),
            "Contract with downstream subscribers should NOT trigger unsubscribe"
        );
    }

    /// A client's single-contract unsubscribe (#6685) removes that one
    /// subscription, reports it, and leaves the client's other contracts and
    /// other clients alone, without marking the client disconnected.
    #[test]
    fn test_client_unsubscribe_removes_one_contract_only() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract_a = make_contract_key(10);
        let contract_b = make_contract_key(20);
        let client = crate::client_events::ClientId::next();
        let other = crate::client_events::ClientId::next();

        manager.subscribe(contract_a);
        manager.subscribe(contract_b);
        manager.add_client_subscription(contract_a.id(), client);
        manager.add_client_subscription(contract_b.id(), client);
        manager.add_client_subscription(contract_b.id(), other);

        // A: the client is the only local subscriber.
        let result = manager.remove_client_from_contract(contract_a.id(), client);
        assert!(result.was_subscribed);
        assert_eq!(result.contract, Some(contract_a));
        assert!(!manager.has_client_subscriptions(contract_a.id()));
        assert!(
            manager.should_unsubscribe_upstream(&contract_a),
            "no local or downstream interest remains in A"
        );
        assert!(
            manager
                .client_subscriptions
                .get(contract_b.id())
                .is_some_and(|s| s.clients.contains(&client)),
            "the client's other subscription is untouched"
        );
        assert!(
            !manager.is_client_disconnected(client),
            "an unsubscribe is not a disconnect"
        );

        // A again: nothing to remove, and no key to release interest for.
        let again = manager.remove_client_from_contract(contract_a.id(), client);
        assert!(!again.was_subscribed);
        assert_eq!(again.contract, None);

        // B: another client still holds it, so it stays in use.
        let result = manager.remove_client_from_contract(contract_b.id(), client);
        assert!(result.was_subscribed);
        assert_eq!(result.contract, Some(contract_b));
        assert!(manager.has_client_subscriptions(contract_b.id()));
        assert!(!manager.should_unsubscribe_upstream(&contract_b));
    }

    /// The WebSocket clients hold one interest refcount per contract between
    /// them: taken only while a client is registered and not already held,
    /// handed back by the last client to leave and by no one else (#6685).
    #[test]
    fn client_interest_is_held_once_per_contract_and_released_by_the_last_client() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(30);
        let first = crate::client_events::ClientId::next();
        let second = crate::client_events::ClientId::next();
        let mut takes = 0;
        let mut take = |manager: &HostingManager| {
            manager.take_client_interest(&contract, |_| {
                takes += 1;
                true
            })
        };

        // A subscribe completing with no registered client (it unsubscribed
        // or disconnected first, or never registered) takes nothing.
        assert_eq!(take(&manager), None);

        manager.add_client_subscription(contract.id(), first);
        assert_eq!(take(&manager), Some(true));
        // A second completion (the same client subscribing again, or another
        // client) takes nothing more.
        manager.add_client_subscription(contract.id(), second);
        assert_eq!(take(&manager), None);
        assert_eq!(take(&manager), None);
        assert_eq!(takes, 1, "one refcount for the contract, not one per op");

        let not_last = manager.remove_client_from_contract(contract.id(), first);
        assert!(not_last.was_subscribed);
        assert_eq!(
            not_last.released_interest, None,
            "a client that is not the last must not release the clients' refcount"
        );

        let last = manager.remove_client_from_contract(contract.id(), second);
        assert_eq!(last.released_interest, Some(contract));
        assert_eq!(
            last.contract,
            Some(contract),
            "the released interest's key resolves the contract even with no \
             lease and no cached copy"
        );

        let again = manager.remove_client_from_contract(contract.id(), second);
        assert_eq!(again.released_interest, None, "released exactly once");
    }

    /// A client whose interest was never taken (its subscribe failed or had
    /// not completed) hands nothing back, so it cannot release a refcount
    /// another holder took.
    #[test]
    fn client_without_taken_interest_releases_nothing() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(31);
        let client = crate::client_events::ClientId::next();
        manager.subscribe(contract);
        manager.add_client_subscription(contract.id(), client);

        let result = manager.remove_client_from_contract(contract.id(), client);
        assert!(result.was_subscribed);
        assert_eq!(result.contract, Some(contract));
        assert_eq!(result.released_interest, None);
    }

    /// An eviction teardown of a contract several clients hold hands back the
    /// clients' single refcount, not one per client, and leaves nothing for a
    /// later removal to release a second time (#6685).
    #[test]
    fn eviction_teardown_hands_back_the_clients_single_interest() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(33);
        let first = crate::client_events::ClientId::next();
        let second = crate::client_events::ClientId::next();
        manager.add_client_subscription(contract.id(), first);
        manager.add_client_subscription(contract.id(), second);
        assert_eq!(
            manager.take_client_interest(&contract, |_| true),
            Some(true)
        );

        let teardown = manager.teardown_evicted_in_use_contract(&contract);
        assert_eq!(
            teardown.client_interest_count, 1,
            "two clients hold one refcount between them"
        );
        assert_eq!(
            manager.take_client_interest(&contract, |_| true),
            None,
            "no client is left to take a refcount for"
        );
        let later = manager.remove_client_from_contract(contract.id(), first);
        assert_eq!(
            later.released_interest, None,
            "the teardown already handed the refcount back"
        );
    }

    /// A disconnect hands back the clients' refcount for every contract the
    /// client was the last WebSocket client of, and only those.
    #[test]
    fn disconnect_releases_client_interest_only_where_it_was_the_last_client() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let alone = make_contract_key(32);
        let shared = make_contract_key(33);
        let client = crate::client_events::ClientId::next();
        let other = crate::client_events::ClientId::next();
        manager.add_client_subscription(alone.id(), client);
        manager.add_client_subscription(shared.id(), client);
        manager.add_client_subscription(shared.id(), other);
        assert!(manager.take_client_interest(&alone, |_| true).is_some());
        assert!(manager.take_client_interest(&shared, |_| true).is_some());

        let result = manager.remove_client_from_all_subscriptions(client);
        assert_eq!(result.released_interests, vec![alone]);
        assert!(result.affected_contracts.contains(&alone));
    }

    /// Simulate downstream subscriber expiry triggering unsubscribe decisions.
    /// Uses manual timestamp manipulation via DashMap to simulate time passing.
    #[test]
    fn test_expire_downstream_triggers_unsubscribe_decision() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(10);
        let peer = make_peer_key(10);

        // Add a downstream subscriber
        manager.subscribe(contract);
        manager.add_downstream_subscriber(&contract, peer.clone());

        // Not expired yet -> should NOT unsubscribe
        assert!(!manager.should_unsubscribe_upstream(&contract));

        // Manually set the subscriber's lease to the past
        if let Some(mut peers) = manager.downstream_subscribers.get_mut(&contract) {
            peers.insert(
                peer.clone(),
                Instant::now() - SUBSCRIPTION_LEASE_DURATION - Duration::from_secs(1),
            );
        }

        // Run expiry sweep
        let expired = manager.expire_stale_downstream_subscribers();
        assert_eq!(
            expired.len(),
            1,
            "Should detect one contract with expired downstream"
        );
        assert_eq!(expired[0].0, contract);
        assert_eq!(expired[0].1, 1, "One peer should have expired");

        // Now should unsubscribe (no client, no downstream)
        assert!(
            manager.should_unsubscribe_upstream(&contract),
            "After all downstream subscribers expire, should propagate unsubscribe"
        );
    }

    /// Partial expiry: some downstream subscribers expire but others remain.
    /// Should NOT trigger unsubscribe.
    #[test]
    fn test_partial_downstream_expiry_no_unsubscribe() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(10);
        let stale_peer = make_peer_key(10);
        let fresh_peer = make_peer_key(20);

        // Add two downstream subscribers
        manager.subscribe(contract);
        manager.add_downstream_subscriber(&contract, stale_peer.clone());
        manager.add_downstream_subscriber(&contract, fresh_peer.clone());

        // Make one subscriber stale
        if let Some(mut peers) = manager.downstream_subscribers.get_mut(&contract) {
            peers.insert(
                stale_peer,
                Instant::now() - SUBSCRIPTION_LEASE_DURATION - Duration::from_secs(1),
            );
        }

        // Run expiry sweep - one stale peer expired but fresh peer remains
        let expired = manager.expire_stale_downstream_subscribers();
        assert_eq!(expired.len(), 1, "One contract had expired peers");
        assert_eq!(expired[0].0, contract);
        assert_eq!(expired[0].1, 1, "One peer should have expired");

        // fresh_peer still present -> should NOT unsubscribe
        assert!(
            !manager.should_unsubscribe_upstream(&contract),
            "Contract with remaining downstream should NOT trigger unsubscribe"
        );
    }

    // =========================================================================
    // Governance Beneficiary-Count Accessor Tests
    // =========================================================================
    //
    // These tests pin `downstream_subscriber_count` and
    // `local_client_count`, the live-beneficiary accessors governance
    // reads each reaper tick. Time is controlled deterministically by
    // inserting explicit `tokio::time::Instant` lease timestamps into
    // `downstream_subscribers` (the same technique the expiry-sweep
    // tests above use) — under `#[tokio::test(start_paused = true)]`
    // tokio's `Instant` clock is frozen, so a timestamp computed as
    // `Instant::now() - D` is observed exactly `D` in the past by the
    // read inside the accessor.

    // =========================================================================
    // Unsubscribe Handler Logic Tests
    // =========================================================================

    fn make_interest_manager() -> crate::ring::interest::InterestManager<InstantTimeSrc> {
        crate::ring::interest::InterestManager::new(InstantTimeSrc::new())
    }

    /// Contract found + peer resolved → removes both tracking structures,
    /// triggers upstream unsubscribe propagation.
    #[test]
    fn test_unsubscribe_handler_contract_found_peer_resolved() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let interest = make_interest_manager();
        let contract = make_contract_key(1);
        let peer = make_peer_key(10);

        manager.add_downstream_subscriber(&contract, peer.clone());
        interest.register_peer_interest(&contract, peer.clone(), None, true);
        assert!(!manager.should_unsubscribe_upstream(&contract));

        manager.remove_downstream_subscriber(&contract, &peer);
        interest.remove_peer_interest(&contract, &peer);

        assert!(!manager.has_downstream_subscribers(&contract));
        assert!(manager.should_unsubscribe_upstream(&contract));
    }

    /// Removing an unknown peer is a noop; existing entries remain intact.
    #[test]
    fn test_unsubscribe_handler_unknown_peer_is_noop() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(2);
        let known_peer = make_peer_key(20);
        let unknown_peer = make_peer_key(99);

        manager.add_downstream_subscriber(&contract, known_peer.clone());

        assert!(!manager.remove_downstream_subscriber(&contract, &unknown_peer));
        assert!(manager.has_downstream_subscribers(&contract));
        assert!(!manager.should_unsubscribe_upstream(&contract));
    }

    // ----------------------------------------------------------------------
    // contract_in_use — the eviction-reclamation gate.
    //
    // `operations::reclaim_evicted_contract` MUST NOT emit an EvictContract
    // event (which would delete the contract's state/code from disk) for a
    // contract that is still in use. `contract_in_use` is that gate.
    // ----------------------------------------------------------------------

    /// A freshly-evicted contract with no client or downstream subscribers is
    /// NOT in use — reclamation may proceed.
    #[test]
    fn test_contract_in_use_false_when_no_subscribers() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(1);
        assert!(
            !manager.contract_in_use(&contract),
            "a contract with no subscribers must not be considered in use"
        );
    }

    /// A contract with a live client subscription IS in use — the gate must
    /// keep its on-disk storage.
    #[test]
    fn test_contract_in_use_true_with_client_subscription() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(2);
        let client = crate::client_events::ClientId::next();

        manager.add_client_subscription(contract.id(), client);
        assert!(
            manager.contract_in_use(&contract),
            "a contract with a client subscription must be considered in use"
        );

        // After the last client unsubscribes, the contract is reclaimable.
        manager.remove_client_subscription(contract.id(), client);
        assert!(
            !manager.contract_in_use(&contract),
            "contract must become reclaimable once its last client unsubscribes"
        );
    }

    /// A contract with a downstream peer subscriber IS in use.
    #[test]
    fn test_contract_in_use_true_with_downstream_subscriber() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(3);
        let peer = make_peer_key(7);

        manager.add_downstream_subscriber(&contract, peer.clone());
        assert!(
            manager.contract_in_use(&contract),
            "a contract with a downstream subscriber must be considered in use"
        );

        manager.remove_downstream_subscriber(&contract, &peer);
        assert!(
            !manager.contract_in_use(&contract),
            "contract must become reclaimable once its last downstream subscriber leaves"
        );
    }

    /// A contract with ONLY an active upstream network subscription (no
    /// local client, no downstream subscriber) is NOT in use for
    /// reclamation purposes. Documented in `contract_in_use`'s rustdoc:
    /// `contracts_needing_renewal` section 1 now gates renewal on
    /// `contract_in_use`, so including `is_subscribed` here would make a
    /// subscribed contract renew its own lease indefinitely — a self-renewing
    /// loop and an effectively unbounded GC exemption (AGENTS.md
    /// cleanup-exemption rule). Local-client subscriptions and downstream-peer
    /// subscribers are both time-bounded and remain in the predicate.
    #[test]
    fn test_contract_in_use_excludes_network_subscription_only() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(4);

        assert!(!manager.has_client_subscriptions(contract.id()));
        assert!(!manager.has_downstream_subscribers(&contract));
        assert!(!manager.contract_in_use(&contract));

        // Establishing an upstream network subscription alone must NOT
        // make the contract appear in-use, because the renewal machinery
        // would keep extending the lease forever.
        manager.subscribe(contract);
        assert!(manager.is_subscribed(&contract));
        assert!(
            !manager.contract_in_use(&contract),
            "an active upstream network subscription alone must NOT block \
             reclamation (the renewal machinery would keep it alive \
             unboundedly — see contract_in_use rustdoc)"
        );

        manager.unsubscribe(&contract);
        assert!(!manager.contract_in_use(&contract));
    }

    /// Behavioural regression for the #4473 UPDATE auto-fetch gate.
    ///
    /// On the `AutoFetchReason::InboundRelay` path,
    /// `OpManager::try_auto_fetch_contract` self-heal-fetches a contract only
    /// when `self.ring.contract_in_use(key)` — i.e. a local client or a
    /// downstream peer subscriber depends on it. (The `Originator` path is
    /// demand-driven and bypasses this gate; see `AutoFetchReason`.) Before the
    /// gate, an inbound UPDATE/broadcast for a phantom-interest contract (the
    /// #4404 placement-migration after-effect: stale interest with no
    /// subscriber) spawned a `fetch_contract` sub-op every time the 5-minute
    /// cooldown lapsed — the residual #4473 churn. This drives the predicate
    /// the gate keys on through real subscription registration/teardown and
    /// asserts the decision the gate makes at each step:
    ///   phantom (no subscriber)            → gate skips  (would NOT auto-fetch)
    ///   live local client                  → gate passes (WOULD auto-fetch)
    ///   live downstream subscriber         → gate passes (WOULD auto-fetch)
    ///   upstream network subscription only → gate skips  (would NOT auto-fetch)
    /// and that teardown returns the decision to "skip", so the gate re-arms
    /// only while a real subscriber exists.
    #[test]
    fn auto_fetch_gate_skips_phantom_contracts_and_passes_served_ones() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);

        // Phantom: interest carried with no subscriber of any kind. The gate
        // (`!contract_in_use`) skips it — no auto-fetch sub-op spawned, which is
        // the whole point of the #4473 fix.
        let phantom = make_contract_key(40);
        assert!(
            !manager.contract_in_use(&phantom),
            "phantom contract (no subscriber) MUST be gated out of auto-fetch (#4473)"
        );

        // A live local client makes the contract genuinely needed → gate passes.
        let client_served = make_contract_key(41);
        let client = crate::client_events::ClientId::next();
        manager.add_client_subscription(client_served.id(), client);
        assert!(
            manager.contract_in_use(&client_served),
            "a contract with a live local-client subscription MUST pass the \
             auto-fetch gate so genuinely-needed state still self-heals"
        );
        // Teardown re-arms the skip: once the client leaves, the contract is
        // phantom again and must NOT keep auto-fetching.
        manager.remove_client_subscription(client_served.id(), client);
        assert!(
            !manager.contract_in_use(&client_served),
            "auto-fetch gate must re-close once the last client unsubscribes"
        );

        // A downstream peer subscriber likewise makes the fetch legitimate.
        let downstream_served = make_contract_key(42);
        let peer = make_peer_key(9);
        manager.add_downstream_subscriber(&downstream_served, peer.clone());
        assert!(
            manager.contract_in_use(&downstream_served),
            "a contract with a downstream subscriber MUST pass the auto-fetch gate"
        );
        manager.remove_downstream_subscriber(&downstream_served, &peer);
        assert!(
            !manager.contract_in_use(&downstream_served),
            "auto-fetch gate must re-close once the last downstream subscriber leaves"
        );

        // An upstream network subscription ALONE is deliberately excluded: it
        // renews its lease unboundedly (see `contract_in_use` rustdoc) and is
        // meant to be torn down, not kept alive by self-heal fetches. So a
        // contract we are merely network-subscribed to stays gated out.
        let upstream_only = make_contract_key(43);
        manager.subscribe(upstream_only);
        assert!(manager.is_subscribed(&upstream_only));
        assert!(
            !manager.contract_in_use(&upstream_only),
            "an upstream-network-subscription-only contract MUST stay gated out \
             of auto-fetch (#4473): keeping it would re-introduce the phantom churn"
        );
        manager.unsubscribe(&upstream_only);
    }

    /// Behavioural regression for the #4610 summarize/broadcast storm.
    ///
    /// The inbound relay-SUBSCRIBE / placement-migration path marks a contract
    /// `contract_in_use` (a downstream-subscriber renewal) WITHOUT its state
    /// ever being fetched/stored — a "phantom" (interested-but-stateless)
    /// contract (#4440). Before #4610 the summarize gate
    /// (`is_hosting_contract || contract_in_use`) and the broadcast gate
    /// `should_broadcast_contract` both passed such a contract, so the periodic
    /// interest-sync / broadcast loops called `summarize_contract_state` for it
    /// every heartbeat — a full fetch that always failed "Contract state not
    /// found in store" (~70-80/sec at scale; CPU pegged, memory to the 2G cap).
    ///
    /// The fix adds a `contract_state_present` (actual on-disk state) term,
    /// composed with the host-or-serve check in the single
    /// `should_summarize_or_broadcast` predicate that BOTH gate call sites use.
    /// This drives the exact storm signature through real subscriber
    /// registration + a real redb state store and asserts the COMPOSED gate
    /// decision (not just the leaf signals) for each case:
    ///   - a phantom (in_use, no stored state) → the OLD `(is_hosting||in_use)`
    ///     predicate is TRUE but the composed gate is FALSE → SKIPPED;
    ///   - a stateful in-use contract → composed gate TRUE → summarized/broadcast;
    ///   - an evicted-but-on-disk contract (state present, NOT in the hosting
    ///     cache, in_use) → composed gate TRUE → still summarized — the
    ///     regression the state-STORE check prevents (keying on
    ///     `is_hosting_contract`, i.e. cache membership, would wrongly drop it).
    ///
    /// Asserting the COMPOSED predicate (not the individual leaf signals) is what
    /// makes this test catch an `&&`→`||` miswire in
    /// `should_summarize_or_broadcast`: with `||`, the phantom (in_use but
    /// stateless) would pass and this test fails. Verified by flipping the
    /// operator. A leaf-only assertion would NOT catch that.
    #[cfg(feature = "redb")]
    #[tokio::test]
    async fn summarize_gate_skips_stateless_phantom_keeps_stateful_4610() {
        use freenet_stdlib::prelude::WrappedState;

        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);

        // Real redb state store, like production.
        let temp_dir = tempfile::TempDir::new().unwrap();
        let storage = crate::contract::storages::ReDb::new(temp_dir.path())
            .await
            .unwrap();

        let peer = make_peer_key(7);

        // Phantom: a remote peer relay-subscribed (downstream subscriber) but
        // we NEVER fetched/stored its state.
        let phantom = make_contract_key(70);
        manager.add_downstream_subscriber(&phantom, peer.clone());

        // Stateful: state actually stored AND in use.
        let stateful = make_contract_key(71);
        storage
            .store_state_sync(&stateful, WrappedState::new(vec![1, 2, 3, 4]))
            .unwrap();
        manager.add_downstream_subscriber(&stateful, peer.clone());

        // Evicted-but-on-disk: state stored, in use, but NOT in the hosting
        // cache (never `host_contract`-ed). The gate must NOT skip this one —
        // keying on `is_hosting_contract` (cache membership) would wrongly drop
        // it, so this is the regression the state-store check prevents.
        let evicted_on_disk = make_contract_key(72);
        storage
            .store_state_sync(&evicted_on_disk, WrappedState::new(vec![9, 9, 9]))
            .unwrap();
        manager.add_downstream_subscriber(&evicted_on_disk, peer.clone());

        manager.set_storage(storage);

        // Preconditions documenting the storm signature: the OLD predicate
        // (is_hosting || in_use) is TRUE for the phantom — that is exactly why
        // it stormed before the fix — yet it has no stored state.
        assert!(
            manager.contract_in_use(&phantom),
            "phantom must look in-use (downstream subscriber) — the pre-#4610 \
             gate would have summarized it every heartbeat"
        );
        assert!(
            !manager.contract_state_present(&phantom),
            "phantom precondition: no stored state"
        );
        assert!(
            !manager.is_hosting_contract(&evicted_on_disk),
            "evicted precondition: not in the hosting cache"
        );
        assert!(
            manager.contract_state_present(&evicted_on_disk),
            "evicted precondition: state still on disk"
        );

        // The actual gate decision (composed predicate, shared by both call
        // sites). Asserting THIS — not the leaf signals — is what catches an
        // `&&`→`||` miswire: with `||`, the phantom would pass.
        assert!(
            !manager.should_summarize_or_broadcast(&phantom),
            "#4610: a phantom (in_use but stateless) contract MUST be gated OUT \
             of summarize/broadcast. If this fails after an edit, check for an \
             `&&`→`||` miswire in should_summarize_or_broadcast."
        );
        assert!(
            manager.should_summarize_or_broadcast(&stateful),
            "a hosted/in-use contract WITH stored state MUST be summarized/broadcast"
        );
        assert!(
            manager.should_summarize_or_broadcast(&evicted_on_disk),
            "#4610 regression guard: an evicted-but-on-disk contract (state on \
             disk, in_use, NOT in the hosting cache) MUST stay summarized — the \
             gate reads the state STORE, not the hosting cache"
        );
    }

    /// #4610 fallback: with NO storage handle set (the pre-startup window, before
    /// `set_storage`), `contract_state_present` MUST return `true` (assume
    /// present). A refactor that returned `false` here would drop EVERY contract
    /// from summarize/broadcast during the startup window. So the composed gate
    /// reduces to the pre-#4610 `(is_hosting || in_use)` behavior until storage
    /// is attached.
    #[test]
    fn contract_state_present_assumes_present_without_storage_handle() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let key = make_contract_key(80);
        assert!(
            manager.contract_state_present(&key),
            "without a storage handle, contract_state_present must assume present \
             so startup-window contracts are not all dropped"
        );
        // And the composed gate still passes for an in-use contract pre-storage.
        let peer = make_peer_key(8);
        manager.add_downstream_subscriber(&key, peer);
        assert!(
            manager.should_summarize_or_broadcast(&key),
            "pre-storage, the gate must fall back to (is_hosting || in_use)"
        );
    }

    // NOTE: no sqlite-backend fallback test. The sqlite store has no cheap
    // *synchronous* existence check, so `contract_state_present` returns `true`
    // there (the `#[cfg(not(feature = "redb"))]` branch, preserving pre-#4610
    // behavior). A `#[cfg(all(feature = "sqlite", not(feature = "redb")))]` test
    // would never run: the sqlite backend does not compile on main (unrelated
    // pre-existing errors, e.g. missing `get_user_secrets_index`) and there is
    // no sqlite CI lane, so such a test would be unverifiable dead code.

    /// Behavioural regression for #4612 (phantom-hosting root cause) as
    /// AMENDED by step 10 §1c (#4770 Drop arm neutralized): the reconcile sweep
    /// enforces `in-use ⇒ has-state` by REPAIR-fetching a downstream-registered
    /// contract with no stored state (bounded one-shot per cooldown window), and
    /// after `MAX_PHANTOM_REPAIR_ATTEMPTS` failures it STOPS — it does NOT drop
    /// the registration (that cycling Drop arm was removed because
    /// register-after-state makes a genuine phantom unrepresentable, so dropping
    /// would only churn). Covers all transitions through a real redb store and
    /// the injected clock:
    ///   - phantom (downstream, stateless) → `Fetch`, exactly once per
    ///     cooldown window (a retry never overlaps the in-flight fetch);
    ///   - attempts exhausted → NO action, and the downstream registration is
    ///     retained (`contract_in_use` stays true — never dropped);
    ///   - repair success (state appears between passes, whatever wrote it)
    ///     → tracking cleared, no further fetches, contract keeps its
    ///     downstream subscribers;
    ///   - a stateful in-use contract is never flagged.
    #[cfg(feature = "redb")]
    #[tokio::test]
    async fn phantom_in_use_reconcile_fetches_then_stops_no_drop_4612() {
        use freenet_stdlib::prelude::WrappedState;

        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let manager = HostingManager::with_time_source(
            DEFAULT_HOSTING_BUDGET_BYTES,
            std::sync::Arc::new(clock.clone()),
        );

        let temp_dir = tempfile::TempDir::new().unwrap();
        let storage = crate::contract::storages::ReDb::new(temp_dir.path())
            .await
            .unwrap();
        // Keep a handle to write state mid-test (repair-success case).
        let store_handle = storage.clone();

        let peer = make_peer_key(7);

        // Phantom: relay-registered downstream subscriber, state never fetched.
        let phantom = make_contract_key(70);
        manager.add_downstream_subscriber(&phantom, peer.clone());

        // Stateful in-use contract: must never be flagged.
        let stateful = make_contract_key(71);
        storage
            .store_state_sync(&stateful, WrappedState::new(vec![1, 2, 3]))
            .unwrap();
        manager.add_downstream_subscriber(&stateful, peer.clone());

        manager.set_storage(storage);

        assert!(
            manager.contract_in_use(&phantom) && !manager.contract_state_present(&phantom),
            "phantom precondition: in-use with no stored state (#4612)"
        );

        // Attempt 1, then nothing until the cooldown elapses.
        assert_eq!(
            manager.reconcile_phantom_in_use(8),
            vec![PhantomRepair::Fetch(phantom)],
            "a phantom gets a repair fetch; the stateful contract is not flagged"
        );
        assert!(
            manager.reconcile_phantom_in_use(8).is_empty(),
            "within the cooldown no second fetch is issued (never overlap the \
             in-flight sub-op GET)"
        );

        // Attempts 2 and 3, one per cooldown window.
        for attempt in 2..=MAX_PHANTOM_REPAIR_ATTEMPTS {
            clock.advance_time(PHANTOM_REPAIR_COOLDOWN + Duration::from_secs(1));
            assert_eq!(
                manager.reconcile_phantom_in_use(8),
                vec![PhantomRepair::Fetch(phantom)],
                "attempt {attempt} fires after the cooldown"
            );
        }

        // Attempts exhausted → the sweep STOPS (no Drop — step 10 §1c). The
        // downstream registration is RETAINED, so `contract_in_use` stays true;
        // the sweep never churns a registration it can't repair.
        clock.advance_time(PHANTOM_REPAIR_COOLDOWN + Duration::from_secs(1));
        assert!(
            manager.reconcile_phantom_in_use(8).is_empty(),
            "after MAX_PHANTOM_REPAIR_ATTEMPTS failed fetches the sweep emits \
             nothing — the #4770 cycling Drop arm is neutralized"
        );
        assert!(
            manager.contract_in_use(&phantom),
            "the downstream registration is retained (never dropped) — step 10 §1c"
        );
        assert!(
            manager.reconcile_phantom_in_use(8).is_empty(),
            "still nothing on the next pass — exhausted, but not dropped"
        );

        // Repair-success path: state appears (here via a direct store write,
        // in production via the sub-op GET / an UPDATE auto-fetch / a PUT)
        // after the first attempt → tracking cleared, no more fetches, and
        // the contract keeps its downstream subscribers.
        let repaired = make_contract_key(72);
        manager.add_downstream_subscriber(&repaired, peer.clone());
        assert_eq!(
            manager.reconcile_phantom_in_use(8),
            vec![PhantomRepair::Fetch(repaired)]
        );
        store_handle
            .store_state_sync(&repaired, WrappedState::new(vec![9, 9]))
            .unwrap();
        clock.advance_time(PHANTOM_REPAIR_COOLDOWN + Duration::from_secs(1));
        assert!(
            manager.reconcile_phantom_in_use(8).is_empty(),
            "once state is present the contract is no longer a phantom"
        );
        assert!(
            manager.contract_in_use(&repaired),
            "a repaired contract keeps its downstream subscribers (now a real host)"
        );

        // The stateful contract was never touched throughout.
        assert!(manager.contract_in_use(&stateful));
    }

    /// Fix 6 regression: neutralizing the #4770 Drop arm means an exhausted
    /// phantom's `phantom_repair` entry is retained after attempts run out. Since
    /// `reconcile_phantom_in_use` only visits `downstream_subscribers`, once that
    /// phantom's downstream subscription later expires the key would never be
    /// revisited and its tracking entry would leak permanently. The sweep must
    /// prune `phantom_repair` entries whose key is no longer downstream-registered.
    #[cfg(feature = "redb")]
    #[tokio::test]
    async fn exhausted_phantom_repair_pruned_when_downstream_expires() {
        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let manager = HostingManager::with_time_source(
            DEFAULT_HOSTING_BUDGET_BYTES,
            std::sync::Arc::new(clock.clone()),
        );
        let temp_dir = tempfile::TempDir::new().unwrap();
        let storage = crate::contract::storages::ReDb::new(temp_dir.path())
            .await
            .unwrap();
        manager.set_storage(storage);

        let peer = make_peer_key(13);
        let phantom = make_contract_key(90);
        manager.add_downstream_subscriber(&phantom, peer.clone());

        // Exhaust the repair attempts (leaves a phantom_repair entry at MAX).
        assert_eq!(
            manager.reconcile_phantom_in_use(8),
            vec![PhantomRepair::Fetch(phantom)]
        );
        for attempt in 2..=MAX_PHANTOM_REPAIR_ATTEMPTS {
            clock.advance_time(PHANTOM_REPAIR_COOLDOWN + Duration::from_secs(1));
            assert_eq!(
                manager.reconcile_phantom_in_use(8),
                vec![PhantomRepair::Fetch(phantom)],
                "attempt {attempt}"
            );
        }
        clock.advance_time(PHANTOM_REPAIR_COOLDOWN + Duration::from_secs(1));
        assert!(
            manager.reconcile_phantom_in_use(8).is_empty(),
            "attempts exhausted → sweep stops"
        );
        assert!(
            manager.phantom_repair.get(&phantom).is_some(),
            "precondition: the exhausted phantom_repair entry is still tracked"
        );

        // The downstream subscription expires (peer unsubscribed / lease lapsed).
        manager.downstream_subscribers.remove(&phantom);
        assert!(!manager.contract_in_use(&phantom));

        // The next sweep must prune the now-orphaned phantom_repair entry.
        assert!(manager.reconcile_phantom_in_use(8).is_empty());
        assert!(
            manager.phantom_repair.get(&phantom).is_none(),
            "phantom_repair entry must be pruned once the downstream expired (Fix 6) — \
             no permanent per-node leak"
        );

        // Belt-and-suspenders: a later re-registration of the SAME key starts a
        // FRESH repair cycle (attempts=1 → Fetch), proving the exhausted entry
        // did not leak and leave the key stuck-exhausted.
        manager.add_downstream_subscriber(&phantom, peer);
        clock.advance_time(PHANTOM_REPAIR_COOLDOWN + Duration::from_secs(1));
        assert_eq!(
            manager.reconcile_phantom_in_use(8),
            vec![PhantomRepair::Fetch(phantom)],
            "a re-registered downstream starts a fresh repair cycle, not stuck-exhausted"
        );
    }

    /// Fix C regression: the Fix-6 prune only fires when the downstream EXPIRES.
    /// A phantom whose downstream keeps RENEWING (lease refreshable) would
    /// otherwise be a permanent GC blind spot + advertised dead-end. The
    /// exhausted-phantom exemption is now absolute-age-bounded: once the phantom
    /// exceeds `PHANTOM_ABSOLUTE_MAX_AGE` the sweep DROPS it, even though its
    /// downstream is still registered. Non-cycling because a re-registration goes
    /// through `finalize_host_subscribe` (fetch-first).
    #[cfg(feature = "redb")]
    #[tokio::test]
    async fn exhausted_phantom_dropped_after_absolute_age_bound() {
        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let manager = HostingManager::with_time_source(
            DEFAULT_HOSTING_BUDGET_BYTES,
            std::sync::Arc::new(clock.clone()),
        );
        let temp_dir = tempfile::TempDir::new().unwrap();
        let storage = crate::contract::storages::ReDb::new(temp_dir.path())
            .await
            .unwrap();
        manager.set_storage(storage);

        let peer = make_peer_key(14);
        let phantom = make_contract_key(91);
        manager.add_downstream_subscriber(&phantom, peer.clone());

        // Exhaust the repair attempts (~4 × 60s, well under the 32-min bound).
        assert_eq!(
            manager.reconcile_phantom_in_use(8),
            vec![PhantomRepair::Fetch(phantom)]
        );
        for _ in 2..=MAX_PHANTOM_REPAIR_ATTEMPTS {
            clock.advance_time(PHANTOM_REPAIR_COOLDOWN + Duration::from_secs(1));
            assert_eq!(
                manager.reconcile_phantom_in_use(8),
                vec![PhantomRepair::Fetch(phantom)]
            );
        }
        clock.advance_time(PHANTOM_REPAIR_COOLDOWN + Duration::from_secs(1));
        // Exhausted but still YOUNG: NOT dropped (the downstream keeps renewing so
        // the Fix-6 downstream-expiry prune never fires).
        assert!(
            manager.reconcile_phantom_in_use(8).is_empty(),
            "a young exhausted phantom is not dropped (only fetching stops)"
        );
        assert!(manager.contract_in_use(&phantom));

        // The downstream keeps renewing (refresh its lease) so it never expires.
        manager.add_downstream_subscriber(&phantom, peer);
        // Age crosses the absolute bound.
        clock.advance_time(PHANTOM_ABSOLUTE_MAX_AGE + Duration::from_secs(1));
        assert_eq!(
            manager.reconcile_phantom_in_use(8),
            vec![PhantomRepair::Drop(phantom)],
            "an exhausted phantom older than PHANTOM_ABSOLUTE_MAX_AGE is dropped even while \
             its downstream keeps renewing (review Fix C — the exemption is time-bounded)"
        );
        // Applying the drop clears contract_in_use and removes the tracking.
        assert_eq!(manager.drop_phantom_downstream(&phantom), 1);
        assert!(
            !manager.contract_in_use(&phantom),
            "dropping the aged phantom clears contract_in_use"
        );
        assert!(manager.phantom_repair.get(&phantom).is_none());
    }

    /// Behavioural regression for the step-10 §1d phantom falsifier gauge:
    /// `phantom_in_use_count` reports the number of contracts registered as
    /// in-use via a downstream subscriber with NO state on disk
    /// (`contract_in_use && !contract_state_present`). This is the counter that
    /// should read 0 in production after the register-after-state fix.
    ///
    /// A stateless downstream registration (the pre-fix relay phantom) is
    /// counted; once state lands it is not; a stateful downstream host is never
    /// counted; and a client-subscription-only stateless contract is deliberately
    /// NOT counted (no full-key index — those phantoms are OUT OF SCOPE for this
    /// gauge; their cleanup is deferred to a future PR).
    #[cfg(feature = "redb")]
    #[tokio::test]
    async fn phantom_in_use_count_flags_stateless_downstream_only() {
        use freenet_stdlib::prelude::WrappedState;

        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let temp_dir = tempfile::TempDir::new().unwrap();
        let storage = crate::contract::storages::ReDb::new(temp_dir.path())
            .await
            .unwrap();
        let store_handle = storage.clone();
        manager.set_storage(storage);

        let peer = make_peer_key(11);

        assert_eq!(
            manager.phantom_in_use_count(),
            0,
            "no registrations → no phantoms"
        );

        // Stateless downstream registration = the pre-fix relay phantom.
        let phantom = make_contract_key(80);
        manager.add_downstream_subscriber(&phantom, peer.clone());
        assert!(manager.contract_in_use(&phantom) && !manager.contract_state_present(&phantom));
        assert_eq!(
            manager.phantom_in_use_count(),
            1,
            "a downstream registration with no state on disk is a phantom"
        );

        // Stateful downstream host is never a phantom.
        let stateful = make_contract_key(81);
        store_handle
            .store_state_sync(&stateful, WrappedState::new(vec![1, 2, 3]))
            .unwrap();
        manager.add_downstream_subscriber(&stateful, peer.clone());
        assert_eq!(
            manager.phantom_in_use_count(),
            1,
            "a stateful downstream host is not counted; only the stateless one is"
        );

        // Once state lands for the phantom (repair fetch / UPDATE / PUT), the
        // falsifier drops back to 0 — this is what the fix must achieve in prod.
        store_handle
            .store_state_sync(&phantom, WrappedState::new(vec![4, 5]))
            .unwrap();
        assert_eq!(
            manager.phantom_in_use_count(),
            0,
            "once state is present the contract is no longer a phantom"
        );

        // A client-subscription-only stateless contract is in-use but is NOT
        // counted by this gauge (it is keyed by instance id with no full-key
        // index; those phantoms are out of scope and their cleanup is deferred).
        let client_only = make_contract_key(82);
        manager.add_client_subscription(client_only.id(), crate::client_events::ClientId::next());
        assert!(
            manager.contract_in_use(&client_only) && !manager.contract_state_present(&client_only)
        );
        assert_eq!(
            manager.phantom_in_use_count(),
            0,
            "client-subscription-only phantoms are out of scope for this gauge"
        );
    }

    /// The hosting cache charges a contract its recorded parameters as well
    /// as its state, both when a write is recorded as an access and when a
    /// later write refreshes the entry's size (invariant 3's `DiskBytes` axis).
    #[test]
    fn hosting_cache_size_includes_recorded_params() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        manager.seed_disk_tracker_for_test(std::iter::empty());
        let key = make_contract_key(94);
        manager.record_params_write(&key, 100);

        manager.record_contract_access(key, 50, AccessType::Put, HostingCause::TransitPut);
        assert_eq!(manager.hosting_contract_size(&key), 150);

        manager.refresh_cache_after_write(&key, 1, 60);
        assert_eq!(manager.hosting_contract_size(&key), 160);
    }

    /// A restored contract is charged its stored parameters as well as its
    /// state: in the hosting cache's per-contract size (the `DiskBytes` cost)
    /// and in the disk tracker's aggregate once it is seeded. Covers both the
    /// metadata row and the legacy (no metadata) migration branch.
    #[cfg(feature = "redb")]
    #[tokio::test]
    async fn load_from_storage_charges_stored_params() {
        use crate::wasm_runtime::StateStorage;
        use freenet_stdlib::prelude::{Parameters, WrappedState};

        let temp_dir = tempfile::TempDir::new().unwrap();
        let storage = crate::contract::storages::ReDb::new(temp_dir.path())
            .await
            .unwrap();

        let with_meta = make_contract_key(92);
        let legacy = make_contract_key(93);
        storage
            .store_state_sync(&with_meta, WrappedState::new(vec![0x11; 500]))
            .unwrap();
        storage
            .store_hosting_metadata(
                &with_meta,
                crate::contract::storages::HostingMetadata::new(
                    1_700_000_000_000,
                    1,
                    500,
                    **with_meta.code_hash(),
                    false,
                ),
            )
            .unwrap();
        storage
            .store_params(with_meta, Parameters::from(vec![1u8; 300]))
            .await
            .unwrap();
        storage
            .store_state_sync(&legacy, WrappedState::new(vec![0x22; 200]))
            .unwrap();
        storage
            .store_params(legacy, Parameters::from(vec![2u8; 70]))
            .await
            .unwrap();

        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        manager.configure_disk_tracker(HostingDiskPaths {
            contracts_dir: std::path::PathBuf::from("/nonexistent/contracts"),
            wasmtime_cache_dir: std::path::PathBuf::from("/nonexistent/cache"),
            db_dir: std::path::PathBuf::from("/nonexistent/db"),
            webapp_cache_dir: std::path::PathBuf::from("/nonexistent/webapp"),
        });
        let loaded = manager
            .load_from_storage(&storage, |id| {
                if *id == *with_meta.id() {
                    Some(*with_meta.code_hash())
                } else if *id == *legacy.id() {
                    Some(*legacy.code_hash())
                } else {
                    None
                }
            })
            .unwrap();
        assert_eq!(loaded, 2);
        assert_eq!(manager.hosting_contract_size(&with_meta), 800);
        assert_eq!(manager.hosting_contract_size(&legacy), 270);

        manager.seed_configured_disk_tracker_for_test([(with_meta, 500), (legacy, 200)]);
        let stats = manager.disk_usage_stats().expect("tracker configured");
        assert_eq!(stats.params_bytes, 370);
        assert_eq!(stats.state_bytes, 700);
        assert_eq!(stats.total_bytes, 1_070);

        manager.record_state_removed(&with_meta);
        assert_eq!(
            manager.disk_usage_stats().expect("tracker").params_bytes,
            70,
            "removal releases that contract's parameters"
        );
    }

    /// Regression for #5853 startup ordering: if a node crashed between
    /// synchronous `HOSTING_METADATA_TABLE` removal and async `STATE_TABLE`
    /// deletion, `ReDb::new` may have refreshed `settled_held_bytes` down to
    /// the remaining metadata sum on `NotWorthwhile` before `load_from_storage`
    /// resurrected those rows. Migrating them back must raise the marker's
    /// held baseline so later real eviction still lifts the marker.
    #[cfg(feature = "redb")]
    #[tokio::test]
    async fn load_from_storage_raises_compaction_marker_held_bytes_when_migrating() {
        use freenet_stdlib::prelude::WrappedState;

        let temp_dir = tempfile::TempDir::new().unwrap();
        let storage = crate::contract::storages::ReDb::new(temp_dir.path())
            .await
            .unwrap();

        let kept = make_contract_key(90);
        let resurrected = make_contract_key(91);

        // `kept` has both state and metadata (500 bytes).
        storage
            .store_state_sync(&kept, WrappedState::new(vec![0x11; 500]))
            .unwrap();
        storage
            .store_hosting_metadata(
                &kept,
                crate::contract::storages::HostingMetadata::new(
                    1_700_000_000_000,
                    1,
                    500,
                    **kept.code_hash(),
                    false,
                ),
            )
            .unwrap();

        // `resurrected` still has state (1500 bytes) but lost its metadata row
        // before a crash.
        storage
            .store_state_sync(&resurrected, WrappedState::new(vec![0x22; 1500]))
            .unwrap();

        // Simulate `ReDb::new` having refreshed the marker down to 500 bytes.
        storage.test_set_compaction_marker(20_000, Some(500));

        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let loaded = manager
            .load_from_storage(&storage, |id| {
                if *id == *resurrected.id() {
                    Some(*resurrected.code_hash())
                } else if *id == *kept.id() {
                    Some(*kept.code_hash())
                } else {
                    None
                }
            })
            .unwrap();
        assert_eq!(loaded, 2);
        assert_eq!(
            storage.test_compaction_marker_held_bytes(),
            Some(2_000),
            "migrating resurrected rows must raise settled_held_bytes to restored total"
        );

        // Steady-state restart (`migrated == 0`) with a lowered marker must
        // also self-heal (e.g. crash after persisting migrated rows, or growth
        // within the 1.25x regrowth window followed by restart).
        storage.test_set_compaction_marker(20_000, Some(800));
        let manager2 = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let loaded2 = manager2
            .load_from_storage(&storage, |id| {
                if *id == *resurrected.id() {
                    Some(*resurrected.code_hash())
                } else if *id == *kept.id() {
                    Some(*kept.code_hash())
                } else {
                    None
                }
            })
            .unwrap();
        assert_eq!(loaded2, 2);
        assert_eq!(
            storage.test_compaction_marker_held_bytes(),
            Some(2_000),
            "even with migrated == 0, load_from_storage must raise a stale lower settled_held_bytes"
        );
    }

    /// #4612 producer bound: `max_fetches` caps the fetches emitted per sweep
    /// (the #4440/#4610 lesson — never an unbounded producer). Contracts left
    /// over are NOT counted as attempts and get picked up by a later sweep.
    #[cfg(feature = "redb")]
    #[tokio::test]
    async fn phantom_reconcile_bounds_fetches_per_sweep_4612() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let temp_dir = tempfile::TempDir::new().unwrap();
        let storage = crate::contract::storages::ReDb::new(temp_dir.path())
            .await
            .unwrap();
        manager.set_storage(storage);

        let peer = make_peer_key(9);
        for i in 0..5u8 {
            manager.add_downstream_subscriber(&make_contract_key(100 + i), peer.clone());
        }

        let first = manager.reconcile_phantom_in_use(2);
        assert_eq!(first.len(), 2, "sweep emits at most max_fetches fetches");
        // The remaining phantoms are untracked (no attempt burned) and the
        // next sweep picks them up immediately — no cooldown applies to a
        // contract that never got its fetch.
        let second = manager.reconcile_phantom_in_use(8);
        assert_eq!(
            second.len(),
            3,
            "later sweeps pick up the leftover phantoms without burning attempts"
        );
        assert!(
            first
                .iter()
                .chain(second.iter())
                .all(|a| matches!(a, PhantomRepair::Fetch(_))),
            "all emitted actions are fetches on the first pass over fresh phantoms"
        );
    }

    /// Generation flow through `HostingManager`: bumping the state
    /// generation BEFORE `record_contract_access` makes the captured
    /// generation match; subsequently bumping the generation simulates
    /// a write that raced ahead of an `EvictContract`, and the captured
    /// snapshot on the evicted entry is now stale (less than current).
    ///
    /// This is the load-bearing flow the `RuntimePool::remove_contract`
    /// generation-mismatch guard relies on. PR #4212 review round C.
    #[test]
    fn test_record_contract_access_captures_then_diverges_from_current_generation() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        // Tiny cache, zero TTL: any insert past the first immediately
        // evicts the previous entry.
        {
            let mut cache = manager.hosting_cache.write();
            *cache = cache::HostingCache::new(
                100,
                std::sync::Arc::new(crate::util::time_source::InstantTimeSrc::new()),
            );
        }

        let key = make_contract_key(1);
        let trigger = make_contract_key(2);

        // Simulate three state writes before the hosting record.
        assert_eq!(manager.bump_state_generation(&key), 1);
        assert_eq!(manager.bump_state_generation(&key), 2);
        assert_eq!(manager.bump_state_generation(&key), 3);
        assert_eq!(manager.state_generation(&key), 3);

        // Recording the access captures the current generation (3).
        manager.record_contract_access(key, 100, AccessType::Get, HostingCause::Other);

        // Simulate a state write that races ahead of `EvictContract`.
        let new_generation = manager.bump_state_generation(&key);
        assert_eq!(new_generation, 4);

        // Now evict the entry by inserting `trigger`; the captured
        // generation on the evicted tuple must be the snapshot taken at
        // `record_contract_access` time (3), NOT the current value (4).
        // `RuntimePool::remove_contract` will compare this captured
        // value (3) against the current `state_generation` (4) and
        // SKIP the on-disk reclamation, closing the re-host race.
        let result =
            manager.record_contract_access(trigger, 100, AccessType::Get, HostingCause::Other);
        assert_eq!(
            result.evicted,
            vec![(key, 3)],
            "evicted tuple must carry the generation captured atomically \
             when the entry was inserted, NOT the current generation"
        );
        assert_eq!(
            manager.state_generation(&key),
            4,
            "current generation must reflect the most recent write"
        );
        assert_ne!(
            result.evicted[0].1,
            manager.state_generation(&key),
            "the mismatch between captured and current is exactly what \
             `RuntimePool::remove_contract` keys off to skip reclamation"
        );
    }

    /// Without `refresh_cache_generation`, a hosted contract that receives
    /// a subsequent state write (UPDATE or re-PUT) has its `state_generation`
    /// advance while the cached `write_generation` snapshot stays at the
    /// `record_contract_access`-time value. Later, when this contract is
    /// evicted (LRU pressure, expiry sweep, etc.), the `EvictContract` event
    /// carries the stale snapshot. The deletion-time guard in
    /// `RuntimePool::remove_contract` compares the snapshot against the
    /// current generation and — seeing a mismatch — skips reclamation.
    /// Result: every UPDATE-then-evict leaks the on-disk state and code blob.
    ///
    /// The fix is to call `refresh_cache_generation` paired with every
    /// `bump_state_generation` so the snapshot tracks the counter. This
    /// test asserts the refresh updates the snapshot, so the
    /// subsequently-evicted entry carries the current generation rather
    /// than the stale one.
    ///
    /// Regression test for PR #4212 review round D (skeptical r3 #2).
    #[test]
    fn test_record_access_refresh_updates_write_generation() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        // Tiny cache, zero TTL so the next insert evicts immediately.
        {
            let mut cache = manager.hosting_cache.write();
            *cache = cache::HostingCache::new(
                100,
                std::sync::Arc::new(crate::util::time_source::InstantTimeSrc::new()),
            );
        }

        let key = make_contract_key(1);
        let trigger = make_contract_key(2);

        // Initial write + hosting record: snapshot captures generation 1.
        let new_gen = manager.bump_state_generation(&key);
        assert_eq!(new_gen, 1);
        manager.refresh_cache_generation(&key, new_gen);
        manager.record_contract_access(key, 100, AccessType::Get, HostingCause::Other);

        // Simulate an UPDATE that bumps the counter to 2 AND refreshes
        // the cached snapshot — this is the bump+refresh pair installed
        // at every state-write chokepoint.
        let new_gen = manager.bump_state_generation(&key);
        assert_eq!(new_gen, 2);
        manager.refresh_cache_generation(&key, new_gen);

        // Now force eviction. With the refresh, the evicted tuple should
        // carry the post-UPDATE generation (2). Without the refresh, it
        // would carry the stale snapshot (1), and `RuntimePool::remove_contract`
        // would see a mismatch against the current generation (2) and
        // SKIP reclamation — leaking the on-disk state forever.
        let result =
            manager.record_contract_access(trigger, 100, AccessType::Get, HostingCause::Other);
        assert_eq!(
            result.evicted,
            vec![(key, 2)],
            "evicted tuple must carry the refreshed generation (post-UPDATE), \
             not the stale snapshot from initial record_contract_access"
        );
        assert_eq!(
            result.evicted[0].1,
            manager.state_generation(&key),
            "with bump+refresh in lock-step, the evicted snapshot matches \
             the current generation — deletion-time guard would proceed \
             with reclamation rather than skipping it"
        );
    }

    /// `refresh_cache_generation` is a no-op when the entry is not in the
    /// cache: if the contract was evicted between bump and refresh, the
    /// `EvictContract` already carried the pre-bump snapshot and the
    /// deletion-time guard will skip on that narrower mismatch. The
    /// no-op behavior is intentional — see the comment on
    /// `HostingCache::refresh_entry_generation`.
    #[test]
    fn test_refresh_cache_generation_is_noop_when_entry_absent() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let key = make_contract_key(99);

        // The contract is not in the hosting cache. The bump+refresh
        // pair runs from a state-write chokepoint, but the entry was
        // already evicted in a prior eviction wave. The refresh must
        // simply do nothing — not panic, not insert.
        let new_gen = manager.bump_state_generation(&key);
        manager.refresh_cache_generation(&key, new_gen);
        assert!(
            !manager.hosting_cache.read().contains(&key),
            "refresh must not insert a phantom entry for an absent contract"
        );
    }

    /// Without `refresh_cache_size`, a hosted contract whose state grows
    /// through UPDATE stays charged the size `record_contract_access` was
    /// given at PUT/GET time (the UPDATE paths must not call it: it stamps
    /// recency). `current_bytes` then under-counts what is stored, the cache
    /// never goes over budget, and the sweep that enforces the hosting budget
    /// evicts nothing while UPDATEs fill the disk.
    ///
    /// The fix is to call `refresh_cache_size` paired with
    /// `refresh_cache_generation` at every state-write chokepoint. This test
    /// asserts the refresh re-charges the entries and that the next sweep
    /// then sheds the overage.
    #[test]
    fn test_refresh_cache_size_charges_update_growth_to_budget() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        {
            let mut cache = manager.hosting_cache.write();
            *cache = cache::HostingCache::new(
                1000,
                std::sync::Arc::new(crate::util::time_source::InstantTimeSrc::new()),
            );
        }

        // Three contracts hosted with 1-byte states: far under budget.
        let keys = [
            make_contract_key(1),
            make_contract_key(2),
            make_contract_key(3),
        ];
        for key in keys {
            manager.record_contract_access(key, 1, AccessType::Put, HostingCause::Other);
        }
        assert_eq!(manager.hosting_cache_stats().current_bytes, 3);

        // Simulate one UPDATE per contract that grows its state to 600
        // bytes. The refresh is byte accounting only: it evicts nothing.
        for key in &keys {
            manager.refresh_cache_size(key, 600);
        }
        let stats = manager.hosting_cache_stats();
        assert_eq!(stats.current_bytes, 1800);
        assert_eq!(stats.contract_count, 3);

        // The sweep now sees the cache over budget and sheds down to it.
        // Without the refresh `current_bytes` would still read 3 and nothing
        // would be evicted.
        let swept = manager.sweep_expired_hosting();
        assert_eq!(
            swept.expired.len(),
            2,
            "sweep must evict the contracts that UPDATE grew over budget"
        );
        let stats = manager.hosting_cache_stats();
        assert_eq!(stats.current_bytes, 600);
        assert_eq!(stats.contract_count, 1);
    }

    /// `refresh_cache_size` is a no-op when the entry is not in the cache:
    /// a state write for a contract this node does not host must not insert
    /// a phantom entry or charge bytes to the hosting budget.
    #[test]
    fn test_refresh_cache_size_is_noop_when_entry_absent() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let key = make_contract_key(99);

        manager.refresh_cache_size(&key, 4096);
        assert!(
            !manager.hosting_cache.read().contains(&key),
            "refresh must not insert a phantom entry for an absent contract"
        );
        assert_eq!(manager.hosting_cache_stats().current_bytes, 0);
    }

    /// `bump_state_generation` is monotonic and starts at 1 on first
    /// bump (`state_generation` returns 0 for never-seen contracts).
    /// `forget_state_generation` returns the entry to the absent state
    /// so the next bump restarts at 1.
    #[test]
    fn test_state_generation_lifecycle() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let key = make_contract_key(42);

        assert_eq!(
            manager.state_generation(&key),
            0,
            "never-seen contract reads as generation 0"
        );

        assert_eq!(manager.bump_state_generation(&key), 1);
        assert_eq!(manager.bump_state_generation(&key), 2);
        assert_eq!(manager.bump_state_generation(&key), 3);
        assert_eq!(manager.state_generation(&key), 3);

        manager.forget_state_generation(&key);
        assert_eq!(
            manager.state_generation(&key),
            0,
            "after forget, generation reads as 0 again"
        );
        assert_eq!(
            manager.bump_state_generation(&key),
            1,
            "after forget, next bump restarts at 1"
        );
    }

    /// `record_contract_access`: an in-use (locally-subscribed) contract is
    /// ordered LAST, so while a zero-subscriber contract is available to shed it
    /// is NOT the victim — the subscribed contract survives WITHOUT being torn
    /// down. Once its subscription is removed it becomes an ordinary zero-
    /// subscriber contract and is evicted normally. (The in-use signal here is a
    /// local client subscription, the LAST-evicted dimension of the
    /// subscriber-primary ordering; see `contract_in_use`'s rustdoc for why an
    /// upstream network subscription alone is excluded.) The complementary
    /// last-resort case — an in-use contract that IS shed and torn down — is
    /// covered by `record_contract_access_sheds_and_tears_down_only_subscribed`.
    #[test]
    fn test_record_contract_access_orders_in_use_last() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        // Override with a tiny cache and ZERO TTL so every entry is instantly
        // eviction-eligible — ordering is then the only thing in play.
        {
            let mut cache = manager.hosting_cache.write();
            *cache = cache::HostingCache::new(
                200, // room for ~2 contracts at 100 bytes
                std::sync::Arc::new(crate::util::time_source::InstantTimeSrc::new()),
            );
        }

        let in_use = make_contract_key(1);
        let filler = make_contract_key(2);
        let trigger = make_contract_key(3);

        // `in_use` is the oldest LRU entry but has a local client subscription.
        let client = crate::client_events::ClientId::next();
        manager.add_client_subscription(in_use.id(), client);
        assert!(manager.contract_in_use(&in_use));

        manager.record_contract_access(in_use, 100, AccessType::Get, HostingCause::Other);
        manager.record_contract_access(filler, 100, AccessType::Get, HostingCause::Other);

        // Inserting `trigger` puts the cache over budget. A naive LRU would evict
        // `in_use` (oldest) — but it is locally subscribed so it is ordered LAST,
        // and one eviction of the zero-subscriber `filler` is enough.
        let result =
            manager.record_contract_access(trigger, 100, AccessType::Get, HostingCause::Other);
        assert_eq!(
            result.evicted,
            vec![(filler, 0)],
            "the zero-subscriber contract is shed; the locally-subscribed one is \
             ordered last and survives"
        );
        assert!(
            result.evicted_in_use.is_empty(),
            "no in-use contract was shed, so nothing was torn down"
        );
        assert!(manager.is_hosting_contract(&in_use));
        assert!(!manager.is_hosting_contract(&filler));
        // `in_use`'s subscription is intact — it was NOT torn down.
        assert!(manager.contract_in_use(&in_use));

        // Drop the client subscription: `in_use` is now an ordinary zero-
        // subscriber contract.
        manager.remove_client_subscription(in_use.id(), client);
        assert!(!manager.contract_in_use(&in_use));

        let result =
            manager.record_contract_access(filler, 100, AccessType::Get, HostingCause::Other);
        assert!(
            result.evicted.iter().any(|(k, _)| *k == in_use),
            "once the subscription is removed the contract is evicted normally \
             when the cache is over budget"
        );
        assert!(!manager.is_hosting_contract(&in_use));
    }

    /// LOAD-BEARING (#4642, invariant 3): when the cache is over budget and EVERY
    /// hosted contract is subscribed, `record_contract_access` sheds the fewest-
    /// `(local, downstream)`-subscriber one AND tears down its subscription state
    /// so `contract_in_use` flips to false — the memory-teardown the shipped
    /// #4720 code was missing (there, the entry vanished from the cache but the
    /// subscription lingered, so `reclaim_evicted_contract` skipped the disk
    /// delete forever). Verifies fewest-downstream-first among equal-local
    /// contracts, and that ONLY the shed contract is torn down.
    #[test]
    fn record_contract_access_sheds_and_tears_down_only_subscribed() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        // Tiny cache, ZERO TTL so every entry is instantly eligible (no min_ttl
        // grace masking the shed).
        {
            let mut cache = manager.hosting_cache.write();
            *cache = cache::HostingCache::new(
                200, // room for ~2 contracts at 100 bytes
                std::sync::Arc::new(crate::util::time_source::InstantTimeSrc::new()),
            );
        }

        let few = make_contract_key(1); // 1 downstream subscriber — shed first
        let many = make_contract_key(2); // 3 downstream subscribers — survives
        let trigger = make_contract_key(3); // 2 downstream subscribers

        // Every contract is subscribed (downstream peers); none is zero-subscriber.
        let p_few = make_peer_key(10);
        let p_many: Vec<_> = (0..3).map(|i| make_peer_key(20 + i)).collect();
        let p_trigger: Vec<_> = (0..2).map(|i| make_peer_key(30 + i)).collect();
        manager.add_downstream_subscriber(&few, p_few.clone());
        for p in &p_many {
            manager.add_downstream_subscriber(&many, p.clone());
        }
        for p in &p_trigger {
            manager.add_downstream_subscriber(&trigger, p.clone());
        }

        manager.record_contract_access(few, 100, AccessType::Get, HostingCause::Other);
        manager.record_contract_access(many, 100, AccessType::Get, HostingCause::Other);
        assert!(manager.contract_in_use(&few));
        assert!(manager.contract_in_use(&many));

        // Insert `trigger` over budget. Nothing is zero-subscriber, so the fewest-
        // downstream contract `few` (1 sub) is shed as the last resort ahead of
        // `many` (3 subs).
        let result =
            manager.record_contract_access(trigger, 100, AccessType::Get, HostingCause::Other);
        assert_eq!(
            result.evicted,
            vec![(few, 0)],
            "with only subscribed contracts, the fewest-downstream one is shed"
        );
        assert_eq!(
            result.evicted_in_use,
            vec![few],
            "the shed subscribed contract is reported for teardown"
        );

        // THE LOAD-BEARING ASSERTION: the shed contract's subscription state was
        // torn down, so `contract_in_use` is now false and the reclaim gate
        // (`reclaim_evicted_contract` / `RuntimePool::remove_contract`) will
        // proceed to free the disk state instead of skipping it forever.
        assert!(
            !manager.contract_in_use(&few),
            "the shed contract must be torn down so contract_in_use is false and \
             disk reclamation proceeds (the memory-teardown #4720 lacked)"
        );
        assert!(!manager.has_downstream_subscribers(&few));
        assert!(!manager.is_hosting_contract(&few));

        // The surviving contract keeps its subscription intact — only the victim
        // was torn down.
        assert!(
            manager.contract_in_use(&many),
            "the surviving subscribed contract must NOT be torn down"
        );
        assert!(manager.has_downstream_subscribers(&many));
        assert!(manager.is_hosting_contract(&many));
    }

    /// A torn-down subscriber-primary eviction must NOT be immediately re-driven
    /// by `contracts_needing_renewal` (#4642 teardown correctness). In the all-
    /// local-subscribed extreme the victim's client subscription AND its upstream
    /// lease are cleared, so neither renewal section 1 (active-subscription, gated
    /// on `contract_in_use`) nor section 2 (client-subscription re-subscribe)
    /// re-selects it — otherwise the teardown would be undone one tick later and
    /// the contract would re-fetch/re-host, defeating the eviction.
    #[test]
    fn torn_down_eviction_not_redriven_by_contracts_needing_renewal() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        // Tiny cache, ZERO TTL so every entry is instantly eligible.
        {
            let mut cache = manager.hosting_cache.write();
            *cache = cache::HostingCache::new(
                200,
                std::sync::Arc::new(crate::util::time_source::InstantTimeSrc::new()),
            );
        }

        let victim = make_contract_key(1);
        let keep = make_contract_key(2);
        let trigger = make_contract_key(3);

        // The all-LOCAL extreme: every contract has a local client subscription
        // AND an upstream subscription lease (so both renewal sections are live).
        let client = crate::client_events::ClientId::next();
        for k in [&victim, &keep, &trigger] {
            manager.add_client_subscription(k.id(), client);
            manager.subscribe(*k);
        }

        manager.record_contract_access(victim, 100, AccessType::Get, HostingCause::Other);
        manager.record_contract_access(keep, 100, AccessType::Get, HostingCause::Other);
        assert!(manager.contract_in_use(&victim));

        // Insert `trigger` over budget. Every contract is locally subscribed
        // (local = 1), so ties break by least-recent GET → `victim` (accessed
        // first) is shed as the last resort and torn down.
        let result =
            manager.record_contract_access(trigger, 100, AccessType::Get, HostingCause::Other);
        assert_eq!(
            result.evicted_in_use,
            vec![victim],
            "the local victim is torn down"
        );
        assert!(
            !manager.contract_in_use(&victim),
            "victim's local subscription + lease were cleared"
        );
        assert!(
            !manager.is_subscribed(&victim),
            "victim's upstream lease was dropped"
        );

        // THE REGRESSION ASSERTION: renewal must not re-select the torn-down
        // victim. The still-subscribed `keep` (and `trigger`) may appear, but
        // `victim` must not — otherwise the next renewal tick would re-fetch it.
        let renewal = manager.contracts_needing_renewal();
        assert!(
            !renewal.contains(&victim),
            "a torn-down eviction must not be re-driven by contracts_needing_renewal, \
             got {renewal:?}"
        );
    }

    #[test]
    fn zero_subscriber_insert_eviction_drops_upstream_lease() {
        for access_type in [AccessType::Get, AccessType::Put] {
            let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
            {
                let mut cache = manager.hosting_cache.write();
                *cache = cache::HostingCache::new(
                    200,
                    std::sync::Arc::new(crate::util::time_source::InstantTimeSrc::new()),
                );
            }

            let victim = make_contract_key(10);
            let pinned = make_contract_key(11);
            let trigger = make_contract_key(12);

            // Victim has a live upstream lease but zero local/downstream subscribers.
            manager.record_contract_access(victim, 100, AccessType::Put, HostingCause::Other);
            manager.subscribe(victim);
            assert!(manager.is_hosting_contract(&victim));
            assert!(!manager.contract_in_use(&victim));
            assert!(manager.is_subscribed(&victim));
            assert!(manager.is_receiving_updates(&victim));

            // Pinned sibling has a local client subscription and an upstream lease.
            let client = crate::client_events::ClientId::next();
            manager.record_contract_access(pinned, 100, AccessType::Get, HostingCause::Other);
            manager.add_client_subscription(pinned.id(), client);
            manager.subscribe(pinned);

            // Insert trigger over budget: zero-subscriber victim is evicted, pinned stays.
            let result =
                manager.record_contract_access(trigger, 100, access_type, HostingCause::Other);
            assert!(
                result.evicted.iter().any(|(k, _)| *k == victim),
                "{access_type:?}: expected zero-subscriber victim to be evicted, got {:?}",
                result.evicted
            );
            assert!(
                result.evicted_in_use.is_empty(),
                "{access_type:?}: zero-subscriber victim must not be marked evicted_in_use"
            );
            assert!(
                !manager.is_hosting_contract(&victim),
                "{access_type:?}: evicted victim must leave the hosting cache"
            );
            assert!(
                !manager.is_subscribed(&victim),
                "{access_type:?}: insert eviction must drop the victim's upstream lease immediately"
            );
            assert!(
                !manager.is_receiving_updates(&victim),
                "{access_type:?}: evicted zero-subscriber victim must stop reporting is_receiving_updates"
            );
            assert!(
                manager.is_hosting_contract(&pinned) && manager.is_subscribed(&pinned),
                "{access_type:?}: surviving in-use contract must keep its lease"
            );
        }

        // Sweep eviction of a zero-subscriber leased contract must also drop its
        // upstream lease inside HostingManager without waiting for caller cleanup.
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        {
            let mut cache = manager.hosting_cache.write();
            *cache = cache::HostingCache::new(
                200,
                std::sync::Arc::new(crate::util::time_source::InstantTimeSrc::new()),
            );
        }
        let victim = make_contract_key(20);
        let survivor = make_contract_key(21);
        let client = crate::client_events::ClientId::next();
        manager.record_contract_access(victim, 100, AccessType::Put, HostingCause::Other);
        manager.subscribe(victim);
        manager.record_contract_access(survivor, 100, AccessType::Get, HostingCause::Other);
        manager.add_client_subscription(survivor.id(), client);
        manager.subscribe(survivor);
        // Push over budget via state write growth so sweep_expired_hosting_with_cost_and_idle evicts victim.
        manager.refresh_cache_after_write(&survivor, 1, 150);

        let swept = manager.sweep_expired_hosting_unified(&ContractCostSnapshot::default(), None);
        assert!(
            swept.expired.iter().any(|(k, _)| *k == victim),
            "sweep must evict zero-subscriber victim, got {:?}",
            swept.expired
        );
        assert!(
            swept.evicted_in_use_teardown.is_empty(),
            "zero-subscriber sweep victim must take the zero-subscriber lease-drop path, not \
             teardown_evicted_in_use_contract"
        );
        assert!(
            !manager.is_hosting_contract(&victim),
            "sweep-evicted victim must leave the hosting cache"
        );
        assert!(
            !manager.is_subscribed(&victim),
            "sweep eviction must drop the victim's upstream lease immediately"
        );
        assert!(
            !manager.is_receiving_updates(&victim),
            "sweep-evicted zero-subscriber victim must stop reporting is_receiving_updates"
        );
        assert!(
            manager.is_hosting_contract(&survivor) && manager.is_subscribed(&survivor),
            "surviving in-use contract must keep its lease after sweep"
        );
    }

    #[test]
    fn eviction_lease_drop_preserves_rehosted_or_in_use_contracts() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        {
            let mut cache = manager.hosting_cache.write();
            *cache = cache::HostingCache::new(
                200,
                std::sync::Arc::new(crate::util::time_source::InstantTimeSrc::new()),
            );
        }

        // (1) Unhosted contract with a local WebSocket client subscriber:
        // atomic `remove_if` guard preserves its lease.
        let client_in_use = make_contract_key(31);
        let client = crate::client_events::ClientId::next();
        manager.add_client_subscription(client_in_use.id(), client);
        manager.subscribe(client_in_use);
        assert!(!manager.is_hosting_contract(&client_in_use));
        assert!(manager.contract_in_use(&client_in_use));
        manager.unsubscribe_if_unused_under_cache_lock(&client_in_use);
        assert!(
            manager.is_subscribed(&client_in_use),
            "a client-subscribed contract must keep its upstream lease"
        );

        // (2) Unhosted contract with a delegate subscriber (#4669):
        // atomic `remove_if` guard preserves its lease.
        let delegate_in_use = make_contract_key(32);
        manager.add_delegate_subscription(&delegate_in_use);
        manager.subscribe(delegate_in_use);
        assert!(!manager.is_hosting_contract(&delegate_in_use));
        assert!(manager.contract_in_use(&delegate_in_use));
        manager.unsubscribe_if_unused_under_cache_lock(&delegate_in_use);
        assert!(
            manager.is_subscribed(&delegate_in_use),
            "a delegate-subscribed contract must keep its upstream lease"
        );

        // (3) Unhosted contract with a downstream subscriber:
        // atomic `remove_if` guard preserves its lease.
        let downstream_in_use = make_contract_key(33);
        let peer = crate::ring::interest::PeerKey(
            crate::transport::TransportPublicKey::from_bytes([8u8; 32]),
        );
        assert!(!matches!(
            manager.add_downstream_subscriber(&downstream_in_use, peer),
            AddSubscriberOutcome::Rejected
        ));
        manager.subscribe(downstream_in_use);
        assert!(!manager.is_hosting_contract(&downstream_in_use));
        assert!(manager.contract_in_use(&downstream_in_use));
        manager.unsubscribe_if_unused_under_cache_lock(&downstream_in_use);
        assert!(
            manager.is_subscribed(&downstream_in_use),
            "a downstream-subscribed contract must keep its upstream lease"
        );

        // (4) Evicted zero-subscriber contract: drops its lease.
        let evicted_unused = make_contract_key(34);
        manager.subscribe(evicted_unused);
        assert!(!manager.is_hosting_contract(&evicted_unused));
        assert!(!manager.contract_in_use(&evicted_unused));
        manager.unsubscribe_if_unused_under_cache_lock(&evicted_unused);
        assert!(
            !manager.is_subscribed(&evicted_unused),
            "an evicted zero-subscriber contract must lose its upstream lease"
        );

        // (5) Re-hosted zero-subscriber contract: once re-hosted, an unrelated
        // non-evicting access or sweep leaves its lease intact.
        let rehosted = make_contract_key(35);
        manager.record_contract_access(rehosted, 100, AccessType::Put, HostingCause::Other);
        manager.subscribe(rehosted);
        assert!(manager.is_hosting_contract(&rehosted));
        assert!(!manager.contract_in_use(&rehosted));
        let swept = manager.sweep_expired_hosting_unified(&ContractCostSnapshot::default(), None);
        assert!(swept.expired.is_empty());
        assert!(
            manager.is_hosting_contract(&rehosted) && manager.is_subscribed(&rehosted),
            "a hosted contract that is not evicted must keep its upstream lease"
        );
    }

    /// #4669: a delegate subscription is a LOCAL subscription, counted exactly
    /// like a WebSocket client's by every reader of local demand: the
    /// in-use gate, the eviction key, the in-use set, renewal, the
    /// unsubscribe-upstream decision, freshness and governance benefit. One
    /// delegate and one client on two contracts must read identically.
    #[test]
    fn a_delegate_subscription_counts_exactly_like_a_client_subscription() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let by_delegate = make_contract_key(1);
        let by_client = make_contract_key(2);
        let client = crate::client_events::ClientId::next();
        // Renewal section 2 re-subscribes only contracts in the hosting cache.
        for key in [by_delegate, by_client] {
            manager.record_contract_access(key, 100, AccessType::Get, HostingCause::Other);
        }
        manager.add_delegate_subscription(&by_delegate);
        manager.add_client_subscription(by_client.id(), client);

        let in_use = manager.in_use_contract_ids();
        let renewal = manager.contracts_needing_renewal();
        for key in [&by_delegate, &by_client] {
            assert!(manager.contract_in_use(key));
            assert!(manager.has_client_subscriptions(key.id()));
            assert_eq!(manager.local_and_downstream_counts(key), (1, 0));
            assert!(in_use.contains(key.id()));
            assert!(
                renewal.iter().any(|k| k.id() == key.id()),
                "local demand with no network subscription must be renewed"
            );
            assert!(!manager.should_unsubscribe_upstream(key));
            assert!(manager.is_receiving_updates(key));
        }

        // A delegate and a client on the SAME contract are two local
        // subscribers, and either one alone keeps it in use.
        manager.add_client_subscription(by_delegate.id(), client);
        assert_eq!(manager.local_and_downstream_counts(&by_delegate), (2, 0));
        manager.remove_client_subscription(by_delegate.id(), client);
        assert!(
            manager.contract_in_use(&by_delegate),
            "the last WebSocket client leaving must not drop a delegate's demand"
        );

        manager.remove_delegate_subscription(&by_delegate);
        assert!(!manager.contract_in_use(&by_delegate));
        assert_eq!(manager.local_and_downstream_counts(&by_delegate), (0, 0));
        assert!(!manager.in_use_contract_ids().contains(by_delegate.id()));
        // Releasing what is not held is a no-op, never an underflow.
        manager.remove_delegate_subscription(&by_delegate);
        assert_eq!(manager.local_and_downstream_counts(&by_delegate), (0, 0));
    }

    /// #4669 + hosting invariant 3: a contract held only by a delegate ranks in
    /// the LOCAL tier of the eviction order, so a zero-subscriber contract is
    /// shed before it even when the delegate's contract is least recent; and it
    /// is NOT pinned, so in the all-locally-subscribed extreme it is shed as the
    /// last resort like any other locally subscribed contract (least recent
    /// first), its teardown reports the delegate subscription, and once the
    /// consumer releases the delegate's hold it is no longer in use.
    #[test]
    fn a_delegate_only_contract_ranks_local_and_is_evicted_only_as_last_resort() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        {
            let mut cache = manager.hosting_cache.write();
            *cache = cache::HostingCache::new(
                200, // room for 2 contracts at 100 bytes
                std::sync::Arc::new(crate::util::time_source::InstantTimeSrc::new()),
            );
        }
        let delegated = make_contract_key(1);
        let unsubscribed = make_contract_key(2);
        let client_a = make_contract_key(3);
        let client_b = make_contract_key(4);
        let client = crate::client_events::ClientId::next();
        manager.add_delegate_subscription(&delegated);
        manager.add_client_subscription(client_a.id(), client);
        manager.add_client_subscription(client_b.id(), client);

        // `delegated` is the LEAST recent; `unsubscribed` is more recent.
        manager.record_contract_access(delegated, 100, AccessType::Get, HostingCause::Other);
        manager.record_contract_access(unsubscribed, 100, AccessType::Get, HostingCause::Other);
        let result =
            manager.record_contract_access(client_a, 100, AccessType::Get, HostingCause::Other);
        assert_eq!(
            result.evicted,
            vec![(unsubscribed, 0)],
            "the zero-subscriber contract is shed first even though the \
             delegate-held one is less recent: the delegate's subscription ranks \
             it in the local tier"
        );
        assert!(result.evicted_in_use_teardown.is_empty());
        assert!(manager.is_hosting_contract(&delegated));

        // Every held contract is now locally subscribed, and the next arrival
        // puts the node over budget. Ties break by recency, so the delegate's
        // contract, least recent, is the last-resort victim.
        let result =
            manager.record_contract_access(client_b, 100, AccessType::Get, HostingCause::Other);
        assert_eq!(
            result.evicted,
            vec![(delegated, 0)],
            "a delegate subscription orders its contract last, it does not pin \
             it: with nothing lower-ranked left, it is shed"
        );
        assert_eq!(result.evicted_in_use, vec![delegated]);
        let teardown = result
            .evicted_in_use_teardown
            .iter()
            .find(|t| t.key == delegated)
            .expect("the shed delegate-held contract is torn down");
        assert_eq!(teardown.client_interest_count, 0);
        assert_eq!(
            teardown.delegate_subscription_count, 1,
            "the teardown must report the delegate subscription so the consumer \
             releases its hold"
        );
        assert!(!manager.is_hosting_contract(&delegated));
        assert!(!manager.is_subscribed(&delegated));

        // What the consumer's hold release does
        // (`operations::sync_interest_for_evicted_in_use`).
        manager.remove_delegate_subscription(&delegated);
        assert!(
            !manager.contract_in_use(&delegated),
            "after the hold is released the shed contract is not in use, so \
             disk reclamation proceeds"
        );
        assert!(
            !manager
                .contracts_needing_renewal()
                .iter()
                .any(|k| k.id() == delegated.id()),
            "a shed delegate-held contract must not be re-driven by renewal"
        );
        assert!(manager.contract_in_use(&client_a));
        assert!(manager.contract_in_use(&client_b));
    }

    /// #4669: a contract held only by a delegate is NOT a cost-eviction
    /// candidate, exactly as a client-subscribed one is not (invariant 3:
    /// cost candidacy requires no local subscription). Mirrors
    /// `cost_pressure_sweep_evicts_zero_subscriber_offender_not_subscribed`
    /// with the subscriber being a delegate.
    #[tokio::test]
    async fn cost_pressure_sweep_does_not_evict_a_delegate_held_contract() {
        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let manager = HostingManager::with_time_source(
            DEFAULT_HOSTING_BUDGET_BYTES,
            std::sync::Arc::new(clock.clone()),
        );
        let junk = make_contract_key(1);
        let delegated = make_contract_key(2);
        manager.record_contract_access(junk, 121, AccessType::Put, HostingCause::Other);
        manager.record_contract_access(delegated, 121, AccessType::Put, HostingCause::Other);
        manager.add_delegate_subscription(&delegated);

        // Combined CPU (150k + 160k = 310k us/s) exceeds 250k ceiling.
        // Shedding Tier 0 `junk` drops CPU to 160k <= 250k so Tier 2 `delegated` survives.
        let snapshot = ContractCostSnapshot {
            total_cpu_us_per_sec: 310_000.0,
            per_contract_cpu: [(*junk.id(), 150_000.0), (*delegated.id(), 160_000.0)]
                .into_iter()
                .collect(),
            ..Default::default()
        };
        let result = manager.sweep_expired_hosting_unified(&snapshot, None);
        let expired_keys: Vec<ContractKey> = result.expired.iter().map(|(k, _)| *k).collect();
        assert_eq!(
            expired_keys,
            vec![junk],
            "the delegate-held contract sits in Tier 2, so Tier 0 `junk` is shed first"
        );
        assert!(manager.is_hosting_contract(&delegated));

        // Once the delegate's subscription is removed and the contract alone
        // exceeds the CPU ceiling, it is shed as a Tier 0 item.
        manager.remove_delegate_subscription(&delegated);
        let over_alone = ContractCostSnapshot {
            total_cpu_us_per_sec: 300_000.0,
            per_contract_cpu: [(*delegated.id(), 300_000.0)].into_iter().collect(),
            ..Default::default()
        };
        let again = manager.sweep_expired_hosting_unified(&over_alone, None);
        assert!(
            again.expired.iter().any(|(k, _)| *k == delegated),
            "once the delegate's subscription is gone it is an ordinary Tier 0 cost candidate"
        );
    }

    /// Removing from an untracked contract is a noop; other contracts unaffected.
    #[test]
    fn test_unsubscribe_handler_unknown_contract_is_noop() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let known_contract = make_contract_key(3);
        let unknown_contract = make_contract_key(99);
        let peer = make_peer_key(30);

        manager.add_downstream_subscriber(&known_contract, peer.clone());

        assert!(!manager.remove_downstream_subscriber(&unknown_contract, &peer));
        assert!(manager.has_downstream_subscribers(&known_contract));
        assert!(!manager.has_downstream_subscribers(&unknown_contract));
    }

    /// `downstream_subscribers` is authoritative for unsubscribe decisions,
    /// independent of `InterestManager` state.
    #[test]
    fn test_unsubscribe_dual_tracking_authority() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let interest = make_interest_manager();
        let contract = make_contract_key(4);
        let peer = make_peer_key(40);

        manager.add_downstream_subscriber(&contract, peer.clone());
        interest.register_peer_interest(&contract, peer.clone(), None, true);

        manager.remove_downstream_subscriber(&contract, &peer);

        assert!(manager.should_unsubscribe_upstream(&contract));
        // InterestManager still tracks the peer — independent of unsubscribe decision
        assert!(interest.remove_peer_interest(&contract, &peer));
    }

    /// A hosted contract with downstream subscribers is ordered LAST, so when a
    /// zero-subscriber contract is available to shed it is NOT evicted (one
    /// eviction of the zero-subscriber contract is enough to get back under
    /// budget). This is the common case; it is NOT a hard pin — see
    /// `evict_all_subscribed_sheds_fewest_as_last_resort` (cache tests) for the
    /// last-resort shed when EVERY contract is subscribed. Without ordering
    /// subscribed contracts last, interior peers would drop hosting → stop
    /// renewal → lose upstream subscription → downstream subscribers lose their feed.
    ///
    /// This test operates at the HostingCache level so it can seed both entries
    /// and verify the subscriber-primary ordering directly.
    #[test]
    fn test_zero_sub_evicted_before_downstream_subscribed() {
        use crate::ring::hosting::cache::HostingCache;
        use crate::util::time_source::SharedMockTimeSource;

        let time = SharedMockTimeSource::new();
        // Seed both under a generous budget (no auto-evict; distinct recency), then
        // tighten to 150 so 2x100-byte entries are over budget for the sweep. (No
        // `min_ttl` floor since 2026-07-08, so record_access sheds to budget
        // immediately — the "both resident over budget" state needs a budget shrink.)
        let mut cache = HostingCache::new(100_000, time.clone());

        let subscribed = make_contract_key(1);
        let zero_sub = make_contract_key(2);

        cache.record_access(subscribed, 100, AccessType::Get, 0, |_| (0, 0));
        cache.record_access(zero_sub, 100, AccessType::Get, 0, |_| (0, 0));
        cache.set_budget_for_test(150);
        assert_eq!(cache.current_bytes(), 200); // over budget

        // `subscribed` has a downstream subscriber; `zero_sub` has none. Under
        // subscriber-primary ordering the zero-subscriber one sheds first, and one
        // eviction is enough — so the subscribed one survives (ordered last).
        let evicted = cache.sweep_unified(
            |k| (0, (*k == subscribed) as usize),
            &ContractCostSnapshot::default(),
            None,
        );

        assert!(
            !evicted.iter().any(|e| e.key == subscribed),
            "the subscribed contract is ordered last; it survives while a \
             zero-subscriber one can be shed"
        );
        assert!(
            evicted.iter().any(|e| e.key == zero_sub),
            "the zero-subscriber contract is evicted first when over budget"
        );
        assert!(cache.contains(&subscribed));
    }

    /// A hosted contract with NO subscribers and NO clients IS evictable when the
    /// cache is over budget — there is no `min_ttl` floor (dropped 2026-07-08), so
    /// the sweep sheds it immediately.
    ///
    /// Uses HostingCache with MockTimeSrc.
    #[test]
    fn test_no_subscribers_allows_eviction() {
        use crate::ring::hosting::cache::HostingCache;
        use crate::util::time_source::SharedMockTimeSource;

        let time = SharedMockTimeSource::new();
        // Budget of 80 bytes, entry is 100 → over budget immediately.
        let mut cache = HostingCache::new(80, time.clone());

        let contract = make_contract_key(100);
        // The insert can't self-evict the just-inserted contract (op-scoped
        // backstop), so it is resident but over budget.
        cache.record_access(contract, 100, AccessType::Get, 0, |_| (0, 0));
        assert!(cache.contains(&contract));

        // A sweep (no op-protected key) sheds the zero-subscriber contract at once
        // — no TTL wait.
        let evicted = cache.sweep_unified(|_| (0, 0), &ContractCostSnapshot::default(), None);
        assert!(
            evicted.iter().any(|e| e.key == contract),
            "an over-budget contract with no subscribers is evicted (no min_ttl floor)"
        );
        assert!(!cache.contains(&contract));
    }

    // =========================================================================
    // Downstream Subscriber Limit Tests
    // =========================================================================

    fn hosted_manager_with_clock(
        seed: u8,
    ) -> (
        HostingManager,
        crate::util::time_source::SharedMockTimeSource,
        ContractKey,
    ) {
        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let manager = HostingManager::with_time_source(
            DEFAULT_HOSTING_BUDGET_BYTES,
            std::sync::Arc::new(clock.clone()),
        );
        let contract = make_contract_key(seed);
        manager.record_contract_access(contract, 100, AccessType::Get, HostingCause::Other);
        (manager, clock, contract)
    }

    /// Host `key` as a relayed SUBSCRIBE's body fetch does.
    fn admit_fetched(manager: &HostingManager, key: ContractKey) -> Vec<ContractKey> {
        manager
            .record_contract_access_with_policy(
                key,
                100,
                AccessType::Get,
                HostingCause::SubOpGet,
                super::DemandOrigin::RepairSubOp,
                super::AdmissionPolicy::Unconditional,
                None,
            )
            .evicted
            .into_iter()
            .map(|(evicted, _)| evicted)
            .collect()
    }

    /// The periodic sweep spares a held contract too.
    #[test]
    fn sweeps_spare_a_held_contract() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        manager.configure_tier0_count_cap_for_test(10, false);
        let held = make_contract_key(1);
        for seed in 1..=4 {
            admit_fetched(&manager, make_contract_key(seed));
        }
        let hold = manager.hold_for_subscriber(held.id()).expect("room");
        assert_eq!(manager.tier0_contract_count(), 3);

        manager.configure_tier0_count_cap_for_test(1, false);
        let swept = manager.sweep_expired_hosting();
        assert_eq!(swept.expired.len(), 2);
        assert!(manager.is_hosting_contract(&held));

        drop(hold);
        manager.configure_tier0_count_cap_for_test(0, false);
        manager.sweep_expired_hosting();
        assert!(!manager.is_hosting_contract(&held), "control: evictable");
    }

    /// A node at its limit of unsubscribed contracts relays a burst of
    /// SUBSCRIBEs. Each contract is fetched well before its subscriber is
    /// recorded, and none may be evicted in between by the others' fetches.
    /// The control run without holds shows that the scenario evicts some.
    #[test]
    fn held_contracts_outlive_a_subscribe_burst_until_their_subscribers_are_recorded() {
        for hold in [false, true] {
            let clock = crate::util::time_source::SharedMockTimeSource::new();
            let manager = HostingManager::with_time_source(
                DEFAULT_HOSTING_BUDGET_BYTES,
                std::sync::Arc::new(clock.clone()),
            );
            manager.configure_tier0_count_cap_for_test(20, false);
            for seed in 0..20 {
                // Read once more, so each is worth more than an unread fetch.
                let old = make_contract_key(seed);
                manager.record_contract_access(old, 100, AccessType::Get, HostingCause::ClientGet);
                manager.touch_hosting(&old);
            }

            let burst: Vec<ContractKey> = (100..150).map(make_contract_key).collect();
            let mut holds = Vec::new();
            for key in &burst {
                if hold {
                    holds.push(manager.hold_for_subscriber(key.id()).expect("room"));
                }
                admit_fetched(&manager, *key);
                clock.advance_time(Duration::from_millis(20));
            }
            let recorded = burst
                .iter()
                .filter(|key| {
                    manager
                        .add_downstream_subscriber_if_hosted(key, make_peer_key(1))
                        .is_some()
                })
                .count();
            drop(holds);

            if hold {
                assert_eq!(recorded, burst.len(), "every subscriber is recorded");
                assert_eq!(
                    manager.tier0_contract_count(),
                    20,
                    "and nothing older was evicted for them"
                );
            } else {
                assert!(recorded < burst.len(), "control: the burst evicts its own");
            }
        }
    }

    /// A hold only delays eviction. Once it is dropped, or has reached its time
    /// limit, a contract that gained no subscriber is evicted like any other,
    /// and while it lasts the contract is not in use.
    #[test]
    fn a_contract_is_evictable_again_after_its_hold_ends() {
        for expire in [false, true] {
            let clock = crate::util::time_source::SharedMockTimeSource::new();
            let manager = HostingManager::with_time_source(
                DEFAULT_HOSTING_BUDGET_BYTES,
                std::sync::Arc::new(clock.clone()),
            );
            manager.configure_tier0_count_cap_for_test(1, false);
            let held = make_contract_key(1);
            let hold = manager.hold_for_subscriber(held.id()).expect("room");
            admit_fetched(&manager, held);
            assert!(!manager.contract_in_use(&held), "a hold registers nothing");
            assert_eq!(manager.local_and_downstream_counts(&held), (0, 0));
            assert!(admit_fetched(&manager, make_contract_key(2)).is_empty());

            let _still_held = if expire {
                clock.advance_time(super::subscriber_hold::SUBSCRIBER_HOLD_MAX);
                Some(hold)
            } else {
                drop(hold);
                None
            };
            admit_fetched(&manager, make_contract_key(3));
            assert!(!manager.is_hosting_contract(&held), "expire={expire}");
        }
    }
    /// Out of disk budget, a held contract goes before one with a subscriber,
    /// and as what it is: a contract without subscribers. Reporting it as in use
    /// would tear down a subscriber recorded since.
    #[test]
    fn a_held_contract_evicted_as_a_last_resort_is_not_reported_in_use() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        *manager.hosting_cache.write() = cache::HostingCache::new(
            200, // room for 2 contracts of 100 bytes
            std::sync::Arc::new(crate::util::time_source::InstantTimeSrc::new()),
        );
        let subscribed = make_contract_key(1);
        let held = make_contract_key(2);
        let trigger = make_contract_key(3);
        manager.add_downstream_subscriber(&subscribed, make_peer_key(1));
        manager.add_downstream_subscriber(&trigger, make_peer_key(2));
        let _hold = manager.hold_for_subscriber(held.id()).expect("room");
        // The subscribed one is the older, so only its subscriber saves it.
        admit_fetched(&manager, subscribed);
        admit_fetched(&manager, held);

        let result =
            manager.record_contract_access(trigger, 100, AccessType::Get, HostingCause::Other);
        assert_eq!(result.evicted.len(), 1);
        assert_eq!(result.evicted[0].0, held);
        assert!(result.evicted_in_use.is_empty());
        assert!(result.evicted_in_use_teardown.is_empty());
        assert_eq!(result.eviction_observations[0].downstream_subs, 0);
        let stats = manager.hosting_cache.read().stats();
        assert_eq!(stats.subscribed_evictions_total, 0);
    }

    /// The hosted-only insert registers nothing for a contract that is not in
    /// the hosting cache.
    #[test]
    fn add_downstream_subscriber_if_hosted_refuses_an_unhosted_contract() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(70);
        assert!(
            manager
                .add_downstream_subscriber_if_hosted(&contract, make_peer_key(1))
                .is_none()
        );
        assert!(!manager.has_downstream_subscribers(&contract));
    }

    /// A renewal of a tracked peer returns `Renewal` and refreshes its lease.
    #[test]
    fn add_downstream_subscriber_if_hosted_renewal_refreshes_the_lease() {
        let (manager, clock, contract) = hosted_manager_with_clock(71);
        let peer = make_peer_key(2);
        assert_eq!(
            manager.add_downstream_subscriber_if_hosted(&contract, peer.clone()),
            Some(AddSubscriberOutcome::NewAdd)
        );
        let first = manager.downstream_subscribers.get(&contract).unwrap()[&peer];
        clock.advance_time(Duration::from_secs(60));
        assert_eq!(
            manager.add_downstream_subscriber_if_hosted(&contract, peer.clone()),
            Some(AddSubscriberOutcome::Renewal)
        );
        let second = manager.downstream_subscribers.get(&contract).unwrap()[&peer];
        assert!(second > first, "the renewal must refresh the lease");
        assert_eq!(
            manager.downstream_subscribers.get(&contract).unwrap().len(),
            1
        );
    }

    /// At the per-contract cap a new peer is rejected, while an already
    /// tracked peer still renews.
    #[test]
    fn add_downstream_subscriber_if_hosted_enforces_the_cap() {
        let (manager, _clock, contract) = hosted_manager_with_clock(72);
        let peer_for = |i: usize| {
            PeerKey(crate::transport::TransportPublicKey::from_bytes({
                let mut bytes = [0u8; 32];
                bytes[0] = (i & 0xFF) as u8;
                bytes[1] = ((i >> 8) & 0xFF) as u8;
                bytes
            }))
        };
        for i in 0..MAX_DOWNSTREAM_SUBSCRIBERS_PER_CONTRACT {
            assert_eq!(
                manager.add_downstream_subscriber_if_hosted(&contract, peer_for(i)),
                Some(AddSubscriberOutcome::NewAdd),
                "peer {i} is within the cap"
            );
        }
        assert_eq!(
            manager.add_downstream_subscriber_if_hosted(
                &contract,
                peer_for(MAX_DOWNSTREAM_SUBSCRIBERS_PER_CONTRACT)
            ),
            Some(AddSubscriberOutcome::Rejected)
        );
        assert_eq!(
            manager.downstream_subscribers.get(&contract).unwrap().len(),
            MAX_DOWNSTREAM_SUBSCRIBERS_PER_CONTRACT
        );
        assert_eq!(
            manager.add_downstream_subscriber_if_hosted(&contract, peer_for(0)),
            Some(AddSubscriberOutcome::Renewal),
            "a tracked peer still renews at the cap"
        );
    }

    /// A new subscriber clears the abandonment marker; a renewal does not
    /// need to.
    #[test]
    fn add_downstream_subscriber_if_hosted_new_add_clears_abandonment() {
        let (manager, _clock, contract) = hosted_manager_with_clock(73);
        let first = make_peer_key(3);
        manager.add_downstream_subscriber_if_hosted(&contract, first.clone());
        assert!(manager.remove_downstream_subscriber(&contract, &first));
        assert!(
            manager
                .hosted_entry_for_test(&contract)
                .expect("hosted")
                .abandoned_at
                .is_some(),
            "precondition: losing the last subscriber records abandonment"
        );
        assert_eq!(
            manager.add_downstream_subscriber_if_hosted(&contract, make_peer_key(4)),
            Some(AddSubscriberOutcome::NewAdd)
        );
        assert!(
            manager
                .hosted_entry_for_test(&contract)
                .expect("hosted")
                .abandoned_at
                .is_none(),
            "a new subscriber re-enters active subscription"
        );
    }

    #[test]
    fn test_downstream_subscriber_limit_enforced() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(50);

        // Use a small limit for testing to avoid issues with peer key generation.
        // We test the limit logic by adding peers up to the constant and verifying rejection.
        let limit = MAX_DOWNSTREAM_SUBSCRIBERS_PER_CONTRACT;

        // Add `limit` peers — all should succeed
        let mut peers = Vec::with_capacity(limit);
        for i in 0..limit {
            let peer = PeerKey(crate::transport::TransportPublicKey::from_bytes({
                let mut bytes = [0u8; 32];
                // Encode index across 3 bytes for safety
                bytes[0] = (i & 0xFF) as u8;
                bytes[1] = ((i >> 8) & 0xFF) as u8;
                bytes[2] = ((i >> 16) & 0xFF) as u8;
                bytes
            }));
            peers.push(peer.clone());
            let result = manager
                .add_downstream_subscriber(&contract, peer)
                .was_accepted();
            assert!(
                result,
                "Downstream subscriber {i} should succeed within limit (count before: {i})"
            );
        }

        // Verify the actual count
        let actual_count = manager
            .downstream_subscribers
            .get(&contract)
            .map(|e| e.len())
            .unwrap_or(0);
        assert_eq!(
            actual_count, limit,
            "Should have exactly {limit} entries, got {actual_count}"
        );

        // The next new peer (with completely different bytes) should be rejected
        let extra_peer = PeerKey(crate::transport::TransportPublicKey::from_bytes([0xAA; 32]));
        // Verify it's not in the set
        let is_new = !manager
            .downstream_subscribers
            .get(&contract)
            .map(|e| e.contains_key(&extra_peer))
            .unwrap_or(false);
        assert!(is_new, "Extra peer should not already be in the set");

        let outcome = manager.add_downstream_subscriber(&contract, extra_peer);
        assert_eq!(
            outcome,
            AddSubscriberOutcome::Rejected,
            "Downstream subscriber beyond limit should return Rejected (count was {actual_count})"
        );
        assert!(
            !outcome.was_accepted(),
            "Rejected must NOT count as accepted"
        );
    }

    /// `add_downstream_subscriber` MUST distinguish a genuine new add
    /// from a renewal. Governance no longer consumes this distinction
    /// (benefit is a live snapshot of the current lease-valid subscriber
    /// set, so renewals cannot inflate it), but subscription bookkeeping
    /// and telemetry still rely on knowing whether a registration added
    /// a new peer or merely refreshed an existing lease.
    #[test]
    fn add_downstream_subscriber_distinguishes_new_add_from_renewal() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(1);
        let peer = make_peer_key(2);

        // First call: NewAdd.
        assert_eq!(
            manager.add_downstream_subscriber(&contract, peer.clone()),
            AddSubscriberOutcome::NewAdd,
            "first registration of a peer must be NewAdd"
        );

        // Second call with the same peer: Renewal, not NewAdd.
        assert_eq!(
            manager.add_downstream_subscriber(&contract, peer.clone()),
            AddSubscriberOutcome::Renewal,
            "repeated registration of the same peer must be Renewal, not NewAdd"
        );

        // Third call also Renewal — no escalation back to NewAdd.
        assert_eq!(
            manager.add_downstream_subscriber(&contract, peer),
            AddSubscriberOutcome::Renewal,
        );
    }

    #[test]
    fn test_downstream_subscriber_existing_peer_can_renew_at_limit() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(51);

        // Fill up to the limit
        let first_peer = make_peer_key(1);
        manager.add_downstream_subscriber(&contract, first_peer.clone());

        for i in 1..MAX_DOWNSTREAM_SUBSCRIBERS_PER_CONTRACT {
            let peer = PeerKey(crate::transport::TransportPublicKey::from_bytes({
                let mut bytes = [0u8; 32];
                bytes[0] = (i & 0xFF) as u8;
                bytes[1] = ((i >> 8) & 0xFF) as u8;
                bytes
            }));
            manager.add_downstream_subscriber(&contract, peer);
        }

        // Existing peer can still renew (re-insert updates the timestamp).
        // Post-Sybil-fix: this returns Renewal, not NewAdd — pin both
        // facts so a regression flips the demand-ingest gate the wrong way.
        let outcome = manager.add_downstream_subscriber(&contract, first_peer);
        assert_eq!(
            outcome,
            AddSubscriberOutcome::Renewal,
            "Existing peer at limit should return Renewal (not NewAdd or Rejected)"
        );
        assert!(outcome.was_accepted(), "Renewal must count as accepted");
    }

    // =========================================================================
    // Regression tests for #3469: downstream_subscriber_count leak
    // =========================================================================

    /// Regression test: expire_stale_downstream_subscribers must return the
    /// count of expired peers so the interest manager can be decremented.
    #[test]
    fn test_expire_returns_expired_count_for_interest_sync() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let interest = make_interest_manager();
        let contract = make_contract_key(90);
        let peer_a = make_peer_key(90);
        let peer_b = make_peer_key(91);

        // Register two downstream subscribers in both managers
        manager.add_downstream_subscriber(&contract, peer_a.clone());
        interest.add_downstream_subscriber(&contract);
        manager.add_downstream_subscriber(&contract, peer_b.clone());
        interest.add_downstream_subscriber(&contract);

        // Verify interest manager tracks 2 downstream
        let count = interest.with_local_interest(&contract, |li| li.downstream_subscriber_count);
        assert_eq!(count, 2);

        // Make both stale
        if let Some(mut peers) = manager.downstream_subscribers.get_mut(&contract) {
            let stale = Instant::now() - SUBSCRIPTION_LEASE_DURATION - Duration::from_secs(1);
            peers.insert(peer_a, stale);
            peers.insert(peer_b, stale);
        }

        // Expire and sync interest manager (mimics ring.rs TTL expiry path)
        let expired = manager.expire_stale_downstream_subscribers();
        assert_eq!(expired.len(), 1);
        let (expired_contract, expired_count) = &expired[0];
        assert_eq!(*expired_contract, contract);
        assert_eq!(*expired_count, 2);

        for _ in 0..*expired_count {
            interest.remove_downstream_subscriber(expired_contract);
        }

        // Interest manager should now show 0 downstream
        assert!(
            !interest.has_local_interest(&contract),
            "downstream_subscriber_count should be 0 after syncing with TTL expiry"
        );
    }

    // =========================================================================
    // Local Client Access Tests (#3769)
    // =========================================================================

    /// Core test for #3769: locally-accessed contracts should be included in
    /// renewal, but relay-cached contracts should NOT.
    #[test]
    fn test_local_client_access_enables_renewal() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let local_contract = make_contract_key(1);
        let relay_contract = make_contract_key(2);

        // Both contracts get hosted via GET
        manager.record_contract_access(local_contract, 1000, AccessType::Get, HostingCause::Other);
        manager.record_contract_access(relay_contract, 1000, AccessType::Get, HostingCause::Other);

        // Only the local one gets marked as locally accessed
        manager.mark_local_client_access(&local_contract);

        let needs_renewal = manager.contracts_needing_renewal();

        assert!(
            needs_renewal.contains(&local_contract),
            "Locally-accessed contract should be in renewal list"
        );
        assert!(
            !needs_renewal.contains(&relay_contract),
            "Relay-cached contract should NOT be in renewal list"
        );
    }

    #[test]
    fn cost_eligibility_stats_separate_zero_demand_subscribed_and_recent_by_size() {
        use crate::util::time_source::SharedMockTimeSource;

        let clock = SharedMockTimeSource::new();
        let manager = HostingManager::with_time_source(
            DEFAULT_HOSTING_BUDGET_BYTES,
            std::sync::Arc::new(clock.clone()),
        );
        let eligible = make_contract_key(11);
        let subscribed = make_contract_key(12);
        let recent = make_contract_key(13);
        let eligible_size = 100;
        let subscribed_size = 3 * 1024 * 1024;
        let recent_size = 4 * 1024 * 1024;

        manager.record_contract_access(
            eligible,
            eligible_size,
            AccessType::Get,
            HostingCause::Other,
        );
        manager.record_contract_access(
            subscribed,
            subscribed_size,
            AccessType::Get,
            HostingCause::Other,
        );
        manager.record_contract_access(recent, recent_size, AccessType::Get, HostingCause::Other);
        manager.add_downstream_subscriber(&subscribed, make_peer_key(12));

        clock.advance_time(COST_RATE_MIN_WINDOW + Duration::from_secs(1));
        manager.mark_local_client_access(&recent);

        let snapshot = ContractCostSnapshot {
            total_cpu_us_per_sec: 60.0,
            per_contract_cpu: [(*eligible.id(), 10.0), (*subscribed.id(), 50.0)]
                .into_iter()
                .collect(),
            ..Default::default()
        };
        let stats = manager.cost_eligibility_stats(&snapshot);
        assert_eq!(stats.counts[0][state_size_bucket(eligible_size)], 1);
        assert_eq!(
            stats.bytes[0][state_size_bucket(eligible_size)],
            eligible_size
        );
        assert_eq!(stats.counts[1][state_size_bucket(subscribed_size)], 1);
        assert_eq!(
            stats.bytes[1][state_size_bucket(subscribed_size)],
            subscribed_size
        );
        assert_eq!(stats.counts[2][state_size_bucket(recent_size)], 1);
        assert_eq!(stats.bytes[2][state_size_bucket(recent_size)], recent_size);
        assert_eq!(
            stats.max_eligible_rate[0][state_size_bucket(eligible_size)],
            10.0
        );
        assert_eq!(
            stats.max_eligible_rate[0][state_size_bucket(subscribed_size)],
            0.0
        );
        assert_eq!(
            stats.max_attributed_rate[0][state_size_bucket(subscribed_size)],
            50.0
        );
    }

    /// Relay-only contracts at scale should not cause subscription storms.
    /// Regression test for #3763/#3765 (the subscription storm incident).
    #[test]
    fn test_relay_cached_contracts_not_renewed_at_scale() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);

        // Simulate 200 relay-cached contracts (no local_client_access)
        for i in 0..200u8 {
            let contract = make_contract_key(i);
            manager.record_contract_access(contract, 1000, AccessType::Get, HostingCause::Other);
        }

        // Mark only 2 as locally accessed (simulating River user)
        let local_a = make_contract_key(42);
        let local_b = make_contract_key(99);
        manager.mark_local_client_access(&local_a);
        manager.mark_local_client_access(&local_b);

        let needs_renewal = manager.contracts_needing_renewal();
        assert_eq!(
            needs_renewal.len(),
            2,
            "Only 2 locally-accessed contracts should need renewal, found {}",
            needs_renewal.len()
        );
        assert!(needs_renewal.contains(&local_a));
        assert!(needs_renewal.contains(&local_b));
    }

    /// Locally-accessed contracts with active subscriptions should not be
    /// double-counted in the renewal list.
    #[test]
    fn test_local_client_access_with_active_subscription_no_duplicate() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(1);

        manager.record_contract_access(contract, 1000, AccessType::Get, HostingCause::Other);
        manager.mark_local_client_access(&contract);
        manager.subscribe(contract);

        let needs_renewal = manager.contracts_needing_renewal();
        // The contract has an active subscription that isn't expiring yet,
        // and local_client_access. It should not appear (subscription is fresh).
        assert!(
            !needs_renewal.contains(&contract),
            "Contract with fresh active subscription should not need renewal"
        );
    }

    /// Marking and querying unknown contracts should be no-ops (no panic).
    #[test]
    fn test_local_client_access_unknown_contract() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(1);

        assert!(!manager.has_local_client_access(&contract));
        manager.mark_local_client_access(&contract); // no-op, not in cache
        assert!(!manager.has_local_client_access(&contract));
    }

    /// The local_client_access flag should be sticky -- once set, it should
    /// persist even after the contract's access type changes.
    #[test]
    fn test_local_client_access_sticky_across_access_type_changes() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(1);

        manager.record_contract_access(contract, 1000, AccessType::Get, HostingCause::Other);
        manager.mark_local_client_access(&contract);
        assert!(manager.has_local_client_access(&contract));

        // Refresh via a relay PUT -- should NOT clear the local flag
        manager.record_contract_access(contract, 1000, AccessType::Put, HostingCause::Other);
        assert!(
            manager.has_local_client_access(&contract),
            "local_client_access should persist across access type changes"
        );
    }

    /// Simulate restart: contracts loaded from disk with local_client_access
    /// should appear in contracts_needing_renewal().
    #[test]
    fn test_local_client_access_survives_restart_via_load() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);

        // Simulate loading from disk with local_client_access=true
        {
            let mut cache = manager.hosting_cache.write();
            cache.load_persisted_entry(
                make_contract_key(1),
                1000,
                cache::AccessType::Get,
                std::time::Duration::from_secs(10),
                true, // locally accessed before restart
            );
            cache.load_persisted_entry(
                make_contract_key(2),
                1000,
                cache::AccessType::Get,
                std::time::Duration::from_secs(10),
                false, // relay-cached
            );
        }

        let needs_renewal = manager.contracts_needing_renewal();
        assert!(
            needs_renewal.contains(&make_contract_key(1)),
            "Locally-accessed contract loaded from disk should be renewed"
        );
        assert!(
            !needs_renewal.contains(&make_contract_key(2)),
            "Relay-cached contract loaded from disk should NOT be renewed"
        );
    }

    /// When a locally-accessed contract is evicted and re-added via relay,
    /// the local_client_access flag should be cleared (relay doesn't set it).
    #[test]
    fn test_eviction_clears_local_client_access() {
        // Small budget to force eviction
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        // Override with a tiny cache
        {
            let mut cache = manager.hosting_cache.write();
            *cache = cache::HostingCache::new(
                200, // tiny budget: room for ~2 contracts at 100 bytes
                std::sync::Arc::new(crate::util::time_source::InstantTimeSrc::new()),
            );
        }

        let contract_a = make_contract_key(1);
        let contract_b = make_contract_key(2);
        let contract_c = make_contract_key(3);

        // Add A (locally accessed) and B
        manager.record_contract_access(contract_a, 100, AccessType::Get, HostingCause::Other);
        manager.mark_local_client_access(&contract_a);
        manager.record_contract_access(contract_b, 100, AccessType::Get, HostingCause::Other);

        assert!(manager.has_local_client_access(&contract_a));

        // Add C -- should evict A (oldest in LRU)
        manager.record_contract_access(contract_c, 100, AccessType::Get, HostingCause::Other);
        assert!(
            !manager.is_hosting_contract(&contract_a),
            "contract_a should have been evicted"
        );

        // Re-add A via relay (no mark_local_client_access)
        manager.record_contract_access(contract_a, 100, AccessType::Get, HostingCause::Other);
        assert!(
            !manager.has_local_client_access(&contract_a),
            "Re-added via relay should NOT have local_client_access"
        );

        // After local client re-accesses, flag is restored
        manager.mark_local_client_access(&contract_a);
        assert!(manager.has_local_client_access(&contract_a));
    }

    // =========================================================================
    // Pending Reclamation Retry Queue (PR #4212 review round 7)
    //
    // The queue catches two narrow disk-leak edge cases — fair-queue
    // rejection of `EvictContract`, and the `contract_in_use` skip in
    // `RuntimePool::remove_contract` — where an `EvictContract` event
    // is dropped before reclamation runs but the hosting-cache entry is
    // already gone. The queue is drained by the periodic sweep, which
    // re-emits `EvictContract` via `reclaim_evicted_contract`.
    //
    // End-to-end coverage of the periodic sweep retry path (which
    // requires a wired `OpManager`) is intentionally deferred —
    // constructing a `RuntimePool` is too heavy for a unit test (see
    // the note on `remove_contract_tests` in
    // `contract/executor/runtime.rs`). These tests cover the manager-
    // level API the sweep relies on.
    // =========================================================================

    /// Basic API: add → snapshot reflects the entry; remove → snapshot
    /// becomes empty. The snapshot returns owned tuples (no lock held
    /// across iteration), which is the property the periodic sweep
    /// relies on.
    #[test]
    fn test_pending_reclamation_add_remove_snapshot() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let key_a = make_contract_key(1);
        let key_b = make_contract_key(2);

        assert_eq!(manager.pending_reclamation_len(), 0);
        assert!(manager.pending_reclamation_snapshot().is_empty());

        manager.pending_reclamation_add(key_a, 7);
        manager.pending_reclamation_add(key_b, 13);
        assert_eq!(manager.pending_reclamation_len(), 2);

        let mut snapshot = manager.pending_reclamation_snapshot();
        snapshot.sort_by(|a, b| a.0.id().as_bytes().cmp(b.0.id().as_bytes()));
        assert_eq!(snapshot, vec![(key_a, 7), (key_b, 13)]);

        // Re-adding the same key replaces the generation. This matters
        // for the queue-full skip point: if multiple eviction events
        // for the same key race the queue, the most recent generation
        // is the relevant one for the retry.
        manager.pending_reclamation_add(key_a, 99);
        let snapshot = manager.pending_reclamation_snapshot();
        let gen_a = snapshot
            .iter()
            .find(|(k, _)| *k == key_a)
            .map(|(_, g)| *g)
            .expect("key_a still present");
        assert_eq!(gen_a, 99, "re-add must replace the generation");

        manager.pending_reclamation_remove(&key_a);
        assert_eq!(manager.pending_reclamation_len(), 1);
        let remaining = manager.pending_reclamation_snapshot();
        assert_eq!(remaining, vec![(key_b, 13)]);

        manager.pending_reclamation_remove(&key_b);
        assert_eq!(manager.pending_reclamation_len(), 0);

        // Removing a key that is not present is a no-op (matters because
        // the success path in `RuntimePool::remove_contract` calls
        // `pending_reclamation_remove` unconditionally — the queue must
        // tolerate non-pending keys).
        manager.pending_reclamation_remove(&key_a);
        assert_eq!(manager.pending_reclamation_len(), 0);
    }

    /// Simulate the `contract_in_use` skip path: an EvictContract event
    /// could not complete because a subscriber appeared between
    /// eviction and processing. The pending entry survives subsequent
    /// snapshots so the periodic sweep can keep retrying; once the
    /// subscriber expires the snapshot still contains the entry and a
    /// successful retry would call `pending_reclamation_remove` to
    /// clear it.
    ///
    /// This is the manager-level invariant; end-to-end coverage of the
    /// sweep loop calling `reclaim_evicted_contract` for each entry
    /// (which requires a wired `OpManager`) is deferred — see the
    /// module-level test note.
    #[test]
    fn test_pending_reclamation_survives_in_use_skip_and_retries() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(42);
        let client = crate::client_events::ClientId::next();
        let captured_generation = 5u64;

        // Step 1: a client subscription means `contract_in_use` is true.
        // In production this is the state `RuntimePool::remove_contract`
        // observes when it hits the in-use skip and adds the key to the
        // pending queue.
        manager.add_client_subscription(contract.id(), client);
        assert!(manager.contract_in_use(&contract));
        manager.pending_reclamation_add(contract, captured_generation);
        assert_eq!(manager.pending_reclamation_len(), 1);

        // Step 2: the periodic sweep snapshots the queue. The entry is
        // returned with its captured generation intact, and the queue
        // state is unchanged (the sweep does not consume entries —
        // `reclaim_evicted_contract`'s `contract_in_use` gate filters
        // them, and successful retries call `pending_reclamation_remove`
        // explicitly).
        let snapshot = manager.pending_reclamation_snapshot();
        assert_eq!(snapshot, vec![(contract, captured_generation)]);
        assert_eq!(
            manager.pending_reclamation_len(),
            1,
            "snapshot must NOT drain the queue — entries stay until \
             explicit removal so the sweep can keep retrying until \
             `contract_in_use` becomes false"
        );

        // Step 3: subscriber leaves; `contract_in_use` becomes false.
        // The next sweep would route this through
        // `reclaim_evicted_contract`, which (with the gate now open)
        // emits a fresh `EvictContract`. On successful reclamation,
        // `RuntimePool::remove_contract` calls
        // `pending_reclamation_remove`. We model the successful retry
        // here by calling `pending_reclamation_remove` directly.
        manager.remove_client_subscription(contract.id(), client);
        assert!(!manager.contract_in_use(&contract));
        // The sweep would re-snapshot at this point and route through
        // reclaim_evicted_contract — model the successful path.
        manager.pending_reclamation_remove(&contract);
        assert_eq!(manager.pending_reclamation_len(), 0);
        assert!(manager.pending_reclamation_snapshot().is_empty());
    }

    /// Generation-mismatch + not-in-cache → keep pending and update its
    /// captured generation to the current one. Models the
    /// `RuntimePool::remove_contract` branch added in PR #4212 review
    /// round 8: an evicted-then-in-use-then-UPDATEd contract must keep
    /// its retry entry, otherwise the on-disk storage leaks once the
    /// subscriber later expires (UPDATE does not call `host_contract`,
    /// so the cache cannot emit another `EvictContract`).
    #[test]
    fn test_pending_reclamation_kept_on_generation_mismatch_when_not_hosted() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(0xA1);

        // Initial state: contract has been written 5 times (gen=5), was
        // evicted with `expected_generation=5`, and queued for retry
        // because a subscriber was still attached at the time.
        for _ in 0..5 {
            manager.bump_state_generation(&contract);
        }
        let captured_generation = manager.state_generation(&contract);
        assert_eq!(captured_generation, 5);
        manager.pending_reclamation_add(contract, captured_generation);

        // Simulate UPDATEs while the contract is still evicted (not in
        // cache): `state_generation` advances past the captured value.
        // UPDATE does not call `host_contract`, so the cache stays
        // empty.
        manager.bump_state_generation(&contract);
        manager.bump_state_generation(&contract);
        manager.bump_state_generation(&contract);
        let current_generation = manager.state_generation(&contract);
        assert_eq!(current_generation, captured_generation + 3);

        // Precondition: the contract is NOT in the hosting cache.
        assert!(!manager.is_hosting_contract(&contract));

        // The `RuntimePool::remove_contract` generation-mismatch +
        // not-hosted branch upserts the pending entry to the current
        // generation. Model that here via `pending_reclamation_add`.
        manager.pending_reclamation_add(contract, current_generation);

        let snapshot = manager.pending_reclamation_snapshot();
        assert_eq!(
            snapshot,
            vec![(contract, current_generation)],
            "pending entry must survive the generation mismatch AND its \
             expected_generation must advance to the current generation"
        );
    }

    /// Generation-mismatch + IS-in-cache → clear pending. Models the
    /// other half of the new branch: when the contract is back in the
    /// hosting cache (a PUT re-hosted it), the cache owns subsequent
    /// re-eviction and a stale pending entry would only produce
    /// spurious sweep retries.
    #[test]
    fn test_pending_reclamation_cleared_on_generation_mismatch_when_hosted() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(0xA2);

        // Queue a stale pending entry.
        let captured_generation = 7u64;
        manager.pending_reclamation_add(contract, captured_generation);
        assert_eq!(manager.pending_reclamation_len(), 1);

        // Simulate a PUT that re-hosted: bump generation AND add to
        // the hosting cache (record_contract_access ≈ what
        // `host_contract` does in production).
        manager.bump_state_generation(&contract);
        manager.record_contract_access(contract, 128, AccessType::Put, HostingCause::Other);
        assert!(manager.is_hosting_contract(&contract));

        // The `RuntimePool::remove_contract` generation-mismatch +
        // is-hosting branch removes the pending entry. Model that here.
        manager.pending_reclamation_remove(&contract);
        assert_eq!(
            manager.pending_reclamation_len(),
            0,
            "pending entry must be cleared once the cache owns the contract \
             again — leaving it would let the sweep emit `EvictContract` \
             events that all bail at the `is_hosting_contract` check"
        );
    }

    // =========================================================================
    // Subscription-maintenance decision functions (#3367 Gap 2)
    //
    // Direct unit coverage for the three decision functions that drive
    // subscription maintenance. The named incidents in each test are the
    // failures these assertions would have caught: #3347 (hosting collapse),
    // #3360 (GET 94% fail / stale cache), and the #3363/#3763 subscription
    // storms. The existing tests above cover the happy paths; these lock the
    // boundary case that each incident actually hit — an *expired* lease that
    // still physically sits in `active_subscriptions` (the cache outlives the
    // lease), plus the hosted-without-clients framing of the storm.
    // =========================================================================

    /// `should_unsubscribe_upstream()` must return `false` for a contract we
    /// are hosting that still has a downstream subscriber, even though no
    /// *local* client is attached. The #3347 hosting collapse came from
    /// dropping the upstream lease for exactly this shape — a relay hosting a
    /// contract on behalf of downstream peers, with no local WebSocket client
    /// of its own. Tearing that down severs the only path keeping the relay's
    /// hosted state fresh for those downstream peers.
    #[test]
    fn test_should_unsubscribe_upstream_false_when_hosted_without_local_clients() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(0xC0);
        let downstream = make_peer_key(7);

        // We host the contract (in the LRU cache) and serve a downstream
        // subscriber, but no local client is subscribed.
        //
        // NOTE: the record_contract_access()/subscribe() calls model a
        // realistic hosting relay but are INCIDENTAL to this decision —
        // should_unsubscribe_upstream() reads only has_client_subscriptions()
        // + has_downstream_subscribers(), never the hosting cache or the lease
        // map. The decision keys solely off the downstream-subscriber map here.
        manager.record_contract_access(contract, 1000, AccessType::Get, HostingCause::Other);
        manager.subscribe(contract);
        assert!(
            manager
                .add_downstream_subscriber(&contract, downstream.clone())
                .was_accepted()
        );

        // Precondition: hosted, with a downstream subscriber, no local client.
        assert!(manager.is_hosting_contract(&contract));
        assert!(manager.has_downstream_subscribers(&contract));
        assert!(
            !manager.has_client_subscriptions(contract.id()),
            "test precondition: no local client subscription"
        );

        // The downstream subscriber alone must hold the upstream lease open.
        assert!(
            !manager.should_unsubscribe_upstream(&contract),
            "hosted contract serving downstream peers must NOT unsubscribe \
             upstream just because no local client is attached (#3347 \
             hosting collapse)"
        );

        // Lock the other early-return branch: a local client subscription also
        // yields false, independent of the downstream map.
        let bare = make_contract_key(0xC1);
        let client_id = crate::client_events::ClientId::next();
        manager.add_client_subscription(bare.id(), client_id);
        assert!(
            !manager.has_downstream_subscribers(&bare),
            "test precondition: no downstream subscriber for the bare contract"
        );
        assert!(
            !manager.should_unsubscribe_upstream(&bare),
            "a local client subscription alone must hold the upstream lease \
             open (has_client_subscriptions early-return branch)"
        );
    }

    /// `is_receiving_updates()` must distinguish an *active* network
    /// subscription from a *stale* hosting-cache entry whose lease has already
    /// expired. An expired lease can still physically sit in
    /// `active_subscriptions` until `expire_stale_subscriptions()` sweeps it,
    /// and the contract typically remains in the hosting cache the whole time.
    /// If `is_receiving_updates()` keyed off mere map membership it would
    /// report a contract as fresh while no UPDATE stream is actually arriving
    /// — the #3360 "serving 94%-stale state" failure mode.
    #[test]
    fn test_is_receiving_updates_false_for_expired_lease_stale_cache() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let contract = make_contract_key(0x33);

        // Contract is in the hosting cache (durable fallback) ...
        manager.record_contract_access(contract, 1000, AccessType::Get, HostingCause::Other);
        assert!(manager.is_hosting_contract(&contract));

        // ... and an active, non-expired subscription reads as receiving.
        manager.subscribe(contract);
        assert!(
            manager.is_receiving_updates(&contract),
            "an active lease must count as receiving updates"
        );

        // Force the lease into the past (same idiom as
        // test_expire_downstream_triggers_unsubscribe_decision: directly
        // backdate the private map to model time passing without a real
        // sleep). The entry is still present in `active_subscriptions`.
        if let Some(mut lease) = manager.active_subscriptions.get_mut(&contract) {
            lease.expires_at = Instant::now() - Duration::from_secs(1);
        }

        // Even though the cache entry survives and the lease row is still in
        // the map, an expired lease must NOT count as receiving updates.
        assert!(
            !manager.is_receiving_updates(&contract),
            "expired lease + warm cache must read as NOT receiving updates \
             (stale-cache distinction, #3360)"
        );
        // And the warm cache alone must never resurrect the signal.
        assert!(
            manager.is_hosting_contract(&contract),
            "test precondition: contract still hosted in the LRU cache"
        );
    }

    /// `contracts_needing_renewal()` must stay bounded by *active interest*,
    /// not by the size of the hosting cache. Purely-cached contracts — those
    /// with no live subscription, no client, and no recent local-client
    /// access — must NOT be counted, including the boundary case of a contract
    /// whose lease has already expired but still occupies `active_subscriptions`.
    ///
    /// This is the bound that the #3363/#3763 368-contract storm violated:
    /// renewing every cached contract makes the renewal set grow with the
    /// cache (unbounded) instead of with the handful of genuinely-subscribed
    /// contracts. It ties to the AGENTS.md GC rule — the only cache-derived
    /// entries that may be renewed are time-bounded by recent local-client
    /// access (`SUBSCRIPTION_LEASE_DURATION`); an expired lease grants no such
    /// exemption.
    #[test]
    fn test_contracts_needing_renewal_bounded_by_active_interest() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);

        // 50 purely-cached contracts (e.g. relay-cached from GETs) — no
        // subscription, no client, no local-client access.
        for i in 0..50u8 {
            manager.record_contract_access(
                make_contract_key(i),
                1000,
                AccessType::Get,
                HostingCause::Other,
            );
        }
        assert_eq!(manager.hosting_contracts_count(), 50);
        assert!(
            manager.contracts_needing_renewal().is_empty(),
            "purely-cached contracts must NOT need renewal — the set must be \
             bounded by active interest, not cache size (#3763 storm)"
        );

        // Branch-1 control set. All three carry a lease in `active_subscriptions`;
        // what distinguishes them is (a) which side of `now` the lease sits on and
        // (b) whether the contract has active demand (the demand-driven-hosting
        // §5a `contract_in_use` renewal gate: a live client OR downstream
        // subscriber).
        //
        // - `within_window`: lease expires inside the renewal window and in the
        //   future (now < expires_at <= now + SUBSCRIPTION_RENEWAL_INTERVAL), AND
        //   it has a downstream subscriber (active interest). Branch 1 returns it,
        //   so it MUST be counted — it pins the `expires_at > now` lower-bound
        //   guard AND the `contract_in_use` gate together. Without it the
        //   expired-lease assertion alone is inert: a fresh `subscribe()` lease is
        //   now + 8min (excluded by the window's upper bound) and 0xE0 isn't in
        //   the 0..50 cache for Branch 2, so the expired-lease guard could be
        //   deleted with the test still passing.
        // - `no_interest`: an identical within-window lease but with NO client and
        //   NO downstream subscriber. Under the interest gate it must NOT be
        //   counted: an un-demanded subscription LAPSES instead of self-renewing.
        //   This is the #3763 bound (renewal tracks active demand, not accumulated
        //   leases) and is what collapses a chain once demand ends.
        // - `expired`: lease is in the past. It must NOT be counted, otherwise the
        //   renewal set would refill itself from stale leases (the AGENTS.md
        //   time-bounded GC rule — an expired lease grants no renewal exemption).
        let within_window = make_contract_key(0xA0);
        manager.subscribe(within_window);
        manager.add_downstream_subscriber(&within_window, make_peer_key(0xA1));
        if let Some(mut lease) = manager.active_subscriptions.get_mut(&within_window) {
            lease.expires_at = Instant::now() + Duration::from_secs(30);
        }
        let no_interest = make_contract_key(0xB0);
        manager.subscribe(no_interest);
        if let Some(mut lease) = manager.active_subscriptions.get_mut(&no_interest) {
            lease.expires_at = Instant::now() + Duration::from_secs(30);
        }
        let expired = make_contract_key(0xE0);
        manager.record_contract_access(expired, 1000, AccessType::Get, HostingCause::Other);
        manager.subscribe(expired);
        if let Some(mut lease) = manager.active_subscriptions.get_mut(&expired) {
            lease.expires_at = Instant::now() - Duration::from_secs(1);
        }
        let within_window_renewal = manager.contracts_needing_renewal();
        assert!(
            within_window_renewal.contains(&within_window),
            "a within-window lease WITH active downstream interest MUST be counted \
             (Branch 1 `expires_at > now` guard + `contract_in_use` gate)"
        );
        assert!(
            !within_window_renewal.contains(&no_interest),
            "a within-window lease with NO client and NO downstream subscriber must \
             NOT be counted — an un-demanded subscription lapses instead of \
             self-renewing (#3763 interest-gated renewal bound)"
        );
        assert!(
            !within_window_renewal.contains(&expired),
            "a contract with an expired lease must NOT be counted as needing \
             renewal (expired leases grant no renewal exemption — AGENTS.md \
             time-bounded GC rule)"
        );

        // Now add genuine interest: two client subscriptions. The renewal set
        // grows by exactly two and no more — it tracks interest, not cache.
        // want_a(3)/want_b(9) are intentionally chosen from the cached 0..50
        // set so Branch 2 can resolve their instance_id back to a ContractKey
        // via the hosting_cache lookup (line ~1390).
        let client_id = crate::client_events::ClientId::next();
        let want_a = make_contract_key(3);
        let want_b = make_contract_key(9);
        manager.add_client_subscription(want_a.id(), client_id);
        manager.add_client_subscription(want_b.id(), client_id);

        let needs_renewal = manager.contracts_needing_renewal();
        // Exactly three: the two client-subscribed contracts plus the
        // within-window lease — never the 51 cached-only / expired ones.
        assert_eq!(
            needs_renewal.len(),
            3,
            "renewal set must contain exactly the two client-subscribed \
             contracts and the within-window lease, not the 51 cached ones; \
             found {}",
            needs_renewal.len()
        );
        assert!(needs_renewal.contains(&want_a));
        assert!(needs_renewal.contains(&want_b));
        assert!(needs_renewal.contains(&within_window));
    }

    /// Regression for the interest-gated §1 renewal predicate (#3763): a live
    /// active lease is renewed **iff** the contract is `contract_in_use` — a
    /// live client subscription OR a downstream subscriber. This pins that the
    /// gate does NOT false-lapse a demanded contract, and that a demand-less
    /// lease correctly lapses:
    ///
    ///  - **No false-lapse for demand-backed contracts.** Every WS-client
    ///    subscribe entry point (a plain SUBSCRIBE and a GET-with-`subscribe:true`)
    ///    registers `client_subscriptions` via the listener-registration handler
    ///    (`ring.add_client_subscription`) — which is exactly the map
    ///    `contract_in_use` reads. So a genuinely client-subscribed contract's
    ///    lease is always selected by §1. A chain host is renewed via its
    ///    downstream subscriber.
    ///  - **A bare lease with no demand LAPSES, correctly.**
    ///    `run_executor_subscribe` installs an `active_subscriptions` lease but
    ///    registers interest only in the InterestManager (`add_local_client`),
    ///    NOT `client_subscriptions`. With no accompanying WS-client subscription
    ///    or downstream (a PUT/seed with no ongoing interest), the lease is NOT
    ///    renewed and lapses. Per design §1 a PUT only *seeds* a contract and is
    ///    not demand, so an idle seed must evaporate — this is the intended
    ///    behavior, not a false-lapse. Any real demand behind an executor
    ///    subscribe is the WS client that PUT/subscribed, tracked separately in
    ///    `client_subscriptions`.
    #[test]
    fn test_active_lease_renewed_iff_contract_in_use() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        // Move a lease into the renewal window (§1 only considers soon-to-expire
        // leases; a fresh `subscribe()` lease is now+8min, outside the window).
        let into_window = |m: &HostingManager, key: &ContractKey| {
            if let Some(mut lease) = m.active_subscriptions.get_mut(key) {
                lease.expires_at = Instant::now() + Duration::from_secs(30);
            }
        };

        // (a) Bare lease — the `run_executor_subscribe` / PUT-seed shape: an
        //     active lease with no client subscription and no downstream. Must
        //     NOT be renewed → lapses.
        let seed = make_contract_key(1);
        manager.subscribe(seed);
        into_window(&manager, &seed);
        assert!(!manager.contract_in_use(&seed));
        assert!(
            !manager.contracts_needing_renewal().contains(&seed),
            "a bare active lease with no client subscription and no downstream (a \
             PUT / executor seed) must NOT be renewed — it lapses (design §1: a \
             seed is not demand)"
        );

        // (b) Demand-backed by a client subscription — the WS-subscribe entry
        //     point populates this via `add_client_subscription`. Must be renewed.
        let client_backed = make_contract_key(2);
        manager.subscribe(client_backed);
        into_window(&manager, &client_backed);
        let client_id = crate::client_events::ClientId::next();
        manager.add_client_subscription(client_backed.id(), client_id);
        assert!(manager.contract_in_use(&client_backed));
        assert!(
            manager.contracts_needing_renewal().contains(&client_backed),
            "a client-subscribed contract's lease MUST be renewed — no false-lapse \
             for a demand-backed subscription"
        );

        // (c) Demand-backed by a downstream subscriber — a chain host. Must be
        //     renewed.
        let downstream_backed = make_contract_key(3);
        manager.subscribe(downstream_backed);
        into_window(&manager, &downstream_backed);
        manager.add_downstream_subscriber(&downstream_backed, make_peer_key(7));
        assert!(manager.contract_in_use(&downstream_backed));
        assert!(
            manager
                .contracts_needing_renewal()
                .contains(&downstream_backed),
            "a chain host (downstream subscriber) lease MUST be renewed"
        );

        // (d) Removing the client subscription makes the once-demanded lease
        //     lapse — the collapse trigger.
        manager.remove_client_subscription(client_backed.id(), client_id);
        assert!(!manager.contract_in_use(&client_backed));
        assert!(
            !manager.contracts_needing_renewal().contains(&client_backed),
            "once the client subscription is gone the lease is no longer renewed \
             and lapses (chain collapse on interest loss)"
        );
    }

    // --- Eviction floor: effective = min(ram_budget, disk_budget) (#4683) ---

    /// When disk is the tighter resource, the recompute lowers the cache budget
    /// to the disk budget; when RAM is tighter, the RAM budget wins; when equal,
    /// either (the shared value) is installed. Drives `recompute_effective_budget`
    /// with a known `used` and an injected `available`, no filesystem.
    #[test]
    fn recompute_installs_min_of_ram_and_disk() {
        const MIB: u64 = 1024 * 1024;
        const GIB: u64 = 1024 * 1024 * 1024;

        // RAM budget = 4 GiB (ctor). pct = 0.5.
        let manager = HostingManager::new(4 * GIB);
        manager.configure_disk_budget(0.5, DEFAULT_MAX_HOSTING_DISK_BYTES);
        // Seed disk `used` = 2 GiB.
        manager.seed_disk_tracker_for_test([(make_contract_key(1), 2 * GIB)]);

        // Case DISK WINS: available small → disk_budget = 0.5*(2+2)=2 GiB < 4 GiB RAM.
        let eff = manager
            .recompute_effective_budget(2 * GIB)
            .expect("seeded → recompute runs");
        assert_eq!(eff, 2 * GIB, "disk is tighter → disk budget wins");
        assert_eq!(manager.hosting_budget_bytes(), 2 * GIB);

        // Case RAM WINS: available huge → disk_budget clamps to cap (32 GiB) > 4
        // GiB RAM, so RAM floor wins.
        let eff = manager
            .recompute_effective_budget(u64::MAX)
            .expect("seeded → recompute runs");
        assert_eq!(eff, 4 * GIB, "RAM is tighter → RAM budget wins");
        assert_eq!(manager.hosting_budget_bytes(), 4 * GIB);

        // Case EQUAL: choose available so disk_budget == RAM budget exactly.
        // 0.5*(used=2 GiB + available) = 4 GiB → available = 6 GiB.
        let eff = manager
            .recompute_effective_budget(6 * GIB)
            .expect("seeded → recompute runs");
        assert_eq!(eff, 4 * GIB, "equal budgets install the shared value");
        assert_eq!(manager.hosting_budget_bytes(), 4 * GIB);

        // Below the MIN floor: a tiny disk budget can never drop below the 128
        // MiB floor even when RAM is also small.
        let small = HostingManager::new(64 * MIB);
        small.configure_disk_budget(0.5, DEFAULT_MAX_HOSTING_DISK_BYTES);
        small.seed_disk_tracker_for_test(std::iter::empty());
        let eff = small.recompute_effective_budget(0).expect("seeded");
        assert_eq!(
            eff,
            64 * MIB,
            "RAM budget (64 MiB) is below the disk MIN floor and wins as the min"
        );
    }

    /// `--max-hosting-storage` is how an operator contributes disk to the
    /// network, and this pins the two properties that make it safe to use for
    /// that (#5647).
    ///
    /// 1. An explicit value far ABOVE the RAM-scaled default's 1 GiB clamp
    ///    survives the 60s recompute, bounded only by the disk budget — and the
    ///    disk cap still caps it, which is why the
    ///    help text tells an operator to keep the state budget below the disk
    ///    budget rather than assume the flag alone is the limit.
    /// 2. Raising it does NOT move the contract-COUNT limit, in either
    ///    direction. That budget is derived from `total_ram` alone, because
    ///    per-contract resident memory is the real RAM cost (~0.8 MiB/contract
    ///    measured across 714 production peers in #5647), whereas contract state
    ///    lives on disk. A regression that fed the configured state budget into
    ///    it could SHRINK it (subtracting 20 GiB of "state" from RAM would floor
    ///    a disk donor's count budget and evict everything it hosts) or GROW it
    ///    (over-granting contracts its memory cannot hold). Checked on both the
    ///    live-signal path and the structural path, because with live signals
    ///    present `min()` can pick the live term and mask a change in the
    ///    structural one.
    #[test]
    fn explicit_state_budget_above_ram_clamp_survives_recompute() {
        const GIB: u64 = 1024 * 1024 * 1024;

        // (1a) A 20 GiB contribution with the disk cap raised to 64 GiB and a
        // roomy disk: disk_budget = min(0.5 * (1 + 200) GiB, 64 GiB) = 64 GiB,
        // so the operator's 20 GiB is what binds.
        let donor = HostingManager::new(20 * GIB);
        donor.configure_disk_budget(0.5, 64 * GIB);
        donor.seed_disk_tracker_for_test([(make_contract_key(1), GIB)]);
        let eff = donor
            .recompute_effective_budget(200 * GIB)
            .expect("seeded → recompute runs");
        assert_eq!(
            eff,
            20 * GIB,
            "an explicit state budget must survive the recompute unclamped"
        );
        assert!(
            eff > LEGACY_FLAT_HOSTING_BUDGET_BYTES,
            "explicit state budget above the legacy 1 GiB flat budget survives recompute"
        );
        assert_eq!(donor.hosting_budget_bytes(), 20 * GIB);

        // (1b) The same kind of contribution under the DEFAULT disk cap is
        // capped at the 32 GiB server default disk cap: the disk budget, not
        // the state flag, is the limit.
        let capped = HostingManager::new(100 * GIB);
        capped.configure_disk_budget(0.5, DEFAULT_MAX_HOSTING_DISK_BYTES);
        capped.seed_disk_tracker_for_test([(make_contract_key(2), GIB)]);
        let eff = capped
            .recompute_effective_budget(500 * GIB)
            .expect("seeded → recompute runs");
        assert_eq!(
            eff, DEFAULT_MAX_HOSTING_DISK_BYTES,
            "without raising --max-hosting-disk, the 32 GiB disk cap binds"
        );

        // (2) The resident-overhead (RAM) budget is identical whether the node
        // contributes 1 GiB or 20 GiB of state: it depends only on the memory
        // limit and the share.
        let total_ram = 4 * GIB;
        let default_node = HostingManager::new(GIB);
        assert_eq!(
            donor.recompute_resident_overhead_budget(total_ram),
            default_node.recompute_resident_overhead_budget(total_ram),
            "contributing more disk must not change the RAM-derived resident budget"
        );
        assert!(
            default_node.recompute_resident_overhead_budget(total_ram)
                > cache::MIN_RESIDENT_OVERHEAD_BUDGET_BYTES,
            "test shape must keep the budget off its floor, or equality proves nothing"
        );
    }

    /// An unseeded (or absent) tracker makes the recompute a no-op: the cache
    /// keeps its RAM budget until the first seed, so early startup never installs
    /// a bogus zero/under-counted floor.
    #[test]
    fn recompute_is_noop_until_seeded() {
        const GIB: u64 = 1024 * 1024 * 1024;
        let manager = HostingManager::new(GIB);

        // No tracker configured at all → None, budget untouched.
        assert_eq!(manager.recompute_effective_budget(0), None);
        assert_eq!(manager.hosting_budget_bytes(), GIB);

        // Tracker configured but NOT seeded → still None.
        manager.configure_disk_tracker(HostingDiskPaths {
            contracts_dir: std::path::PathBuf::from("/nonexistent/contracts"),
            wasmtime_cache_dir: std::path::PathBuf::from("/nonexistent/cache"),
            db_dir: std::path::PathBuf::from("/nonexistent/db"),
            webapp_cache_dir: std::path::PathBuf::from("/nonexistent/webapp"),
        });
        assert_eq!(manager.recompute_effective_budget(0), None);
        assert_eq!(manager.hosting_budget_bytes(), GIB);
    }

    /// `#5652`: `recompute_effective_budget` subtracts non-state disk usage
    /// (`wasm_bytes + compile_cache_bytes`) from `disk_budget` so there is no
    /// dead-band where `DiskUsageTracker::admit_state_write` rejects new writes
    /// before the state-byte eviction ceiling triggers.
    #[test]
    fn recompute_subtracts_non_state_disk_eliminating_dead_band() {
        const MIB: u64 = 1024 * 1024;
        const GIB: u64 = 1024 * 1024 * 1024;

        let tmp = tempfile::tempdir().expect("tempdir");
        let contracts_dir = tmp.path().join("contracts");
        let cache_dir = tmp.path().join("cache");
        let db_dir = tmp.path().join("db");
        let webapp_dir = tmp.path().join("webapp");
        std::fs::create_dir_all(&contracts_dir).unwrap();
        std::fs::create_dir_all(&cache_dir).unwrap();
        std::fs::write(contracts_dir.join("a.wasm"), vec![0u8; 4 * MIB as usize]).unwrap();
        std::fs::write(cache_dir.join("a.cwasm"), vec![0u8; 6 * MIB as usize]).unwrap();

        let manager = HostingManager::new(DEFAULT_MAX_HOSTING_DISK_BYTES);
        manager.configure_disk_budget(0.5, DEFAULT_MAX_HOSTING_DISK_BYTES);
        manager.configure_disk_tracker(HostingDiskPaths {
            contracts_dir,
            wasmtime_cache_dir: cache_dir,
            db_dir,
            webapp_cache_dir: webapp_dir,
        });
        manager.seed_configured_disk_tracker_for_test([(make_contract_key(1), 100 * MIB)]);
        let stats = manager.disk_usage_stats().expect("seeded");
        let non_state = stats.wasm_bytes + stats.compile_cache_bytes;
        assert!(
            non_state >= 10 * MIB,
            "precondition: non-state disk usage must be nonzero, got {non_state}"
        );

        let available = GIB;
        let eff = manager
            .recompute_effective_budget(available)
            .expect("seeded recompute");
        let disk_budget = manager.disk_budget_bytes();
        assert_eq!(
            eff,
            disk_budget.saturating_sub(non_state),
            "effective state budget must equal disk_budget - (wasm_bytes + compile_cache_bytes)"
        );
        // Any state total <= eff must pass admit_state_write. Admission then
        // allows exactly WRITE_ADMISSION_HEADROOM_BYTES more (the mount has
        // 1 GiB free), which the next eviction sheds back to eff, and refuses
        // one byte past that.
        let headroom = eff.saturating_sub(stats.state_bytes);
        assert!(
            manager
                .admit_state_write(&make_contract_key(2), headroom)
                .is_ok(),
            "a write that fits within effective state budget must not be rejected by admit_state_write"
        );
        assert!(
            manager
                .admit_state_write(
                    &make_contract_key(2),
                    headroom + WRITE_ADMISSION_HEADROOM_BYTES
                )
                .is_ok(),
            "admission allows the write headroom past the budget"
        );
        assert!(
            manager
                .admit_state_write(
                    &make_contract_key(2),
                    headroom + WRITE_ADMISSION_HEADROOM_BYTES + 1
                )
                .is_err(),
            "one byte past budget + write headroom is refused"
        );

        // Explicit `--max-hosting-storage` smaller than `disk_budget - non_state` still caps `eff`.
        let capped_mgr = HostingManager::new(100 * MIB);
        capped_mgr.configure_disk_budget(0.5, DEFAULT_MAX_HOSTING_DISK_BYTES);
        capped_mgr.seed_disk_tracker_for_test([(make_contract_key(3), 50 * MIB)]);
        assert_eq!(capped_mgr.recompute_effective_budget(GIB), Some(100 * MIB));

        // Pathological `non_state >= disk_budget` retains MIN_STATE_DISK_FLOOR_BYTES
        // rather than collapsing `DiskBytes` ceiling to 0 and wiping Tier 2 local subs.
        let tiny_tmp = tempfile::tempdir().expect("tiny tempdir");
        let c_dir = tiny_tmp.path().join("contracts");
        let w_dir = tiny_tmp.path().join("cache");
        std::fs::create_dir_all(&c_dir).unwrap();
        std::fs::create_dir_all(&w_dir).unwrap();
        std::fs::write(c_dir.join("big.wasm"), vec![0u8; 130 * MIB as usize]).unwrap();
        let tight = HostingManager::new(DEFAULT_MAX_HOSTING_DISK_BYTES);
        tight.configure_disk_budget(0.5, MIN_DEFAULT_HOSTING_BUDGET_BYTES);
        tight.configure_disk_tracker(HostingDiskPaths {
            contracts_dir: c_dir,
            wasmtime_cache_dir: w_dir,
            db_dir: tiny_tmp.path().join("db"),
            webapp_cache_dir: tiny_tmp.path().join("webapp"),
        });
        tight.seed_configured_disk_tracker_for_test(std::iter::empty());
        let tight_eff = tight.recompute_effective_budget(0).expect("seeded");
        assert_eq!(
            tight_eff,
            cache::MIN_STATE_DISK_FLOOR_BYTES,
            "excess non-state disk must floor state ceiling at MIN_STATE_DISK_FLOOR_BYTES instead of 0"
        );
    }

    /// Transient free-disk dips (1 or 2 ticks, even immediately following slow
    /// downward drift) must not drop the installed state eviction budget, while
    /// `disk_budget_bytes` (which the pre-write admission gate builds on)
    /// immediately reflects the tighter disk and upward recoveries take effect
    /// immediately.
    #[test]
    fn downward_disk_budget_shrink_debounces_transient_dips_and_drift() {
        const MIB: u64 = 1024 * 1024;
        const GIB: u64 = 1024 * 1024 * 1024;

        let manager = HostingManager::new(DEFAULT_MAX_HOSTING_DISK_BYTES);
        manager.configure_disk_budget(0.5, DEFAULT_MAX_HOSTING_DISK_BYTES);
        manager.seed_disk_tracker_for_test([(make_contract_key(1), 200 * MIB)]);

        // Startup baseline: 0.5 * (200 MiB + 1800 MiB) = 1000 MiB installed immediately.
        assert_eq!(
            manager.recompute_effective_budget(1800 * MIB),
            Some(1000 * MIB)
        );
        assert_eq!(manager.disk_budget_bytes(), 1000 * MIB);

        // Two ticks of slight downward drift (990 MiB, 980 MiB) followed by a
        // sudden 1-tick free-disk blip (0 available -> 128 MiB floor): max-of-3
        // keeps installed budget at 990 MiB (not 128 MiB!), while admission gate
        // tightens immediately to 128 MiB.
        assert_eq!(
            manager.recompute_effective_budget(1780 * MIB),
            Some(1000 * MIB)
        );
        assert_eq!(
            manager.recompute_effective_budget(1760 * MIB),
            Some(1000 * MIB)
        );
        assert_eq!(manager.recompute_effective_budget(0), Some(990 * MIB));
        assert_eq!(
            manager.disk_budget_bytes(),
            MIN_DEFAULT_HOSTING_BUDGET_BYTES,
            "admission gate must tighten immediately even while eviction budget debounces"
        );

        // Upward recovery on the next tick applies immediately and resets window.
        assert_eq!(
            manager.recompute_effective_budget(4 * GIB),
            Some(2 * GIB + 100 * MIB)
        );

        // Genuine sustained tight disk (3 consecutive ticks at available = 0)
        // confirms the downward drop on the 3rd tick.
        let high = manager.hosting_budget_bytes();
        assert_eq!(manager.recompute_effective_budget(0), Some(high));
        assert_eq!(manager.recompute_effective_budget(0), Some(high));
        assert_eq!(
            manager.recompute_effective_budget(0),
            // Less the reserve of 1/32 kept for writes while free disk is short.
            Some(MIN_DEFAULT_HOSTING_BUDGET_BYTES / 32 * 31),
            "3 consecutive low readings must confirm the downward budget shrink"
        );
    }

    /// Direct unit tests for `DiskBudgetDebounce`: ring-buffer wrap across >3
    /// downward steps, equality reset, and partial recovery below `installed`.
    #[test]
    fn disk_budget_debounce_ring_wrap_and_partial_recovery() {
        let mut d = DiskBudgetDebounce::default();
        assert_eq!(d.observe(1000), 1000);

        // Ring-buffer wrap across 5 varying downward readings:
        // [1000,1000,1000] -> push 800 => [800,1000,1000] max 1000
        assert_eq!(d.observe(800), 1000);
        // push 600 => [800,600,1000] max 1000
        assert_eq!(d.observe(600), 1000);
        // push 400 => [800,600,400] max 800
        assert_eq!(d.observe(400), 800);
        // wrap cursor to 0: push 300 => [300,600,400] max 600
        assert_eq!(d.observe(300), 600);
        // push 200 => [300,200,400] max 400
        assert_eq!(d.observe(200), 400);

        // Equality boundary (`proposed == installed`) resets the full window.
        assert_eq!(d.observe(400), 400);
        assert_eq!(d.observe(100), 400);
        assert_eq!(d.observe(100), 400);

        // Partial recovery below `installed` (250 < 400) lands in the newest
        // slot, installs 250, and still requires 3 subsequent lower ticks to
        // drop below 250.
        assert_eq!(d.observe(250), 250);
        assert_eq!(d.observe(50), 250);
        assert_eq!(d.observe(50), 250);
        assert_eq!(d.observe(50), 50);
    }

    /// Under sustained tight disk where a large wasmtime compile cache squeezes
    /// hosted state, `reclaim_compile_cache_before_budget_shrink` must prune
    /// oldest compile-cache files first (down to >= 32 MiB floor), preserving
    /// hosted contract state without triggering evictions and restoring
    /// `admit_state_write` headroom.
    #[test]
    fn sustained_tight_disk_reclaims_compile_cache_before_squeezing_state() {
        const MIB: u64 = 1024 * 1024;

        let tmp = tempfile::tempdir().expect("tempdir");
        let contracts_dir = tmp.path().join("contracts");
        let cache_dir = tmp.path().join("wasmtime-cache");
        let modules_dir = cache_dir.join("modules").join("wasmtime-48.0.10");
        std::fs::create_dir_all(&contracts_dir).unwrap();
        std::fs::create_dir_all(&modules_dir).unwrap();

        let now = std::time::SystemTime::now();
        let mk_sparse = |path: &std::path::Path, bytes: u64, age_secs: u64| {
            let f = std::fs::File::create(path).unwrap();
            f.set_len(bytes).unwrap();
            f.set_modified(now - std::time::Duration::from_secs(age_secs))
                .unwrap();
        };

        // 20 MiB of WASM blobs + 80 MiB of compile cache (10 x 8 MiB sparse aged artifacts)
        // + 80 MiB of hosted state => total 180 MiB.
        mk_sparse(&contracts_dir.join("blob.wasm"), 20 * MIB, 3600);
        for i in 0..10u8 {
            let p = modules_dir.join(format!("modhash{i:02}"));
            mk_sparse(&p, 8 * MIB, 3600 - u64::from(i) * 60);
        }

        let manager = HostingManager::new(DEFAULT_MAX_HOSTING_DISK_BYTES);
        manager.configure_disk_budget(0.5, DEFAULT_MAX_HOSTING_DISK_BYTES);
        manager.configure_disk_tracker(HostingDiskPaths {
            contracts_dir,
            wasmtime_cache_dir: cache_dir,
            db_dir: tmp.path().join("db"),
            webapp_cache_dir: tmp.path().join("webapp"),
        });
        let k1 = make_contract_key(1);
        manager.record_contract_access(k1, 80 * MIB, AccessType::Put, HostingCause::Other);
        manager.seed_configured_disk_tracker_for_test([(k1, 80 * MIB)]);

        // Initial roomy disk: available = 820 MiB -> disk_budget = 500 MiB -> state_ceiling = 400 MiB,
        // less the reserve of 1/32 kept for writes while free disk is short.
        let initial = manager.recompute_effective_budget(820 * MIB).unwrap();
        assert_eq!(initial, 400 * MIB - 500 * MIB / 32);

        // Disk tightens: available = 100 MiB -> disk_budget = 0.5 * (180 + 100) = 140 MiB.
        // Without reclaiming compile cache (80 MiB) + wasm (20 MiB) = 100 MiB,
        // state ceiling would drop to 40 MiB (< 80 MiB hosted state, forcing eviction!).
        // Ticks 1 and 2 are inside the debounce window: neither cache nor state is touched,
        // while `admit_state_write` already rejects new writes (`180 > 140`).
        for _ in 0..2 {
            let pruned = manager.reclaim_compile_cache_before_budget_shrink_at(100 * MIB, now);
            assert_eq!(
                pruned.files_removed, 0,
                "transient ticks must not prune cache"
            );
            assert_eq!(manager.recompute_effective_budget(100 * MIB), Some(initial));
            assert!(
                manager
                    .admit_state_write(&make_contract_key(2), MIB)
                    .is_err(),
                "admission gate must reject growth immediately during tight disk"
            );
        }

        // Tick 3 confirms sustained tight disk: compile cache is reclaimed FIRST
        // down to `min(state_relief, disk_budget / 4 = 35 MiB)` -> 32 MiB floor (freeing 48 MiB),
        // raising state ceiling from 40 MiB to 140 - (20 + 32) = 88 MiB >= 80 MiB hosted state!
        let pruned = manager.reclaim_compile_cache_before_budget_shrink_at(100 * MIB, now);
        assert!(
            pruned.files_removed > 0 && pruned.bytes_freed >= 40 * MIB,
            "confirmed tight disk must reclaim compile cache first, got {pruned:?}"
        );
        let post_stats = manager.disk_usage_stats().unwrap();
        assert!(
            post_stats.compile_cache_bytes >= MIN_RUNTIME_COMPILE_CACHE_FLOOR_BYTES,
            "runtime reclaim must preserve the 32 MiB compile-cache floor, got {}",
            post_stats.compile_cache_bytes
        );

        let post_eff = manager
            .recompute_effective_budget(100 * MIB + pruned.bytes_freed)
            .unwrap();
        assert!(
            post_eff >= 80 * MIB,
            "after compile-cache reclaim, hosted state (80 MiB) must fit without eviction, got {post_eff}"
        );
        assert!(
            manager
                .admit_state_write(&make_contract_key(2), 4 * MIB)
                .is_ok(),
            "after compile-cache reclaim, new state writes must admit again"
        );
        let swept = manager.sweep_expired_hosting_unified(&ContractCostSnapshot::default(), None);
        assert!(
            swept.expired.is_empty(),
            "zero hosted contracts should be evicted after compile-cache reclaim"
        );
    }

    /// On a node with free disk, admission runs [`WRITE_ADMISSION_HEADROOM_BYTES`]
    /// past the disk budget, so a node inside that headroom is not wedged and
    /// must keep its compile cache. Just past it, the cache is pruned.
    #[test]
    fn compile_cache_prune_waits_for_the_admission_headroom() {
        const MIB: u64 = 1024 * 1024;
        const GIB: u64 = 1024 * MIB;
        let cap = 256 * MIB;
        let available = 2 * GIB;
        let run = |compile_cache: u64| -> u64 {
            let tmp = tempfile::tempdir().expect("tempdir");
            let contracts_dir = tmp.path().join("contracts");
            let cache_dir = tmp.path().join("wasmtime-cache");
            let modules_dir = cache_dir.join("modules").join("wasmtime-48.0.10");
            std::fs::create_dir_all(&contracts_dir).unwrap();
            std::fs::create_dir_all(&modules_dir).unwrap();
            let now = std::time::SystemTime::now();
            let mk_sparse = |path: &std::path::Path, bytes: u64| {
                let f = std::fs::File::create(path).unwrap();
                f.set_len(bytes).unwrap();
                f.set_modified(now - std::time::Duration::from_secs(3600))
                    .unwrap();
            };
            mk_sparse(&contracts_dir.join("blob.wasm"), 20 * MIB);
            for i in 0..(compile_cache / (8 * MIB)) {
                mk_sparse(&modules_dir.join(format!("headroommod{i:03}")), 8 * MIB);
            }
            let manager = HostingManager::new(DEFAULT_MAX_HOSTING_DISK_BYTES);
            manager.configure_disk_budget(0.5, cap);
            manager.configure_disk_tracker(HostingDiskPaths {
                contracts_dir,
                wasmtime_cache_dir: cache_dir,
                db_dir: tmp.path().join("db"),
                webapp_cache_dir: tmp.path().join("webapp"),
            });
            let k1 = make_contract_key(1);
            manager.record_contract_access(k1, 10 * MIB, AccessType::Put, HostingCause::Other);
            manager.seed_configured_disk_tracker_for_test([(k1, 10 * MIB)]);
            manager.recompute_effective_budget(available);
            let mut removed = 0;
            for _ in 0..4 {
                removed += manager
                    .reclaim_compile_cache_before_budget_shrink_at(available, now)
                    .files_removed;
                manager.recompute_effective_budget(available);
            }
            removed
        };
        // 10 MiB state + 20 MiB code + 240 MiB cache = 270 MiB: over the
        // 256 MiB budget, inside the headroom.
        assert_eq!(run(240 * MIB), 0, "inside the headroom nothing is wedged");
        // 10 + 20 + 320 = 350 MiB: past budget + headroom (320 MiB).
        assert!(run(320 * MIB) > 0, "past the headroom the cache is pruned");
    }

    /// Big-Picture #1 / Skeptical #3 regression: when `current_state <= 16 MiB`
    /// (`MIN_STATE_DISK_FLOOR_BYTES`) and an oversized compile cache pushes
    /// `total_bytes > disk_budget`, clamping `raw_state_ceiling` to 16 MiB must
    /// NOT suppress compile-cache reclamation and leave `admit_state_write`
    /// permanently wedged.
    #[test]
    fn tight_disk_with_small_state_and_oversized_compile_cache_unwedges_admission() {
        const MIB: u64 = 1024 * 1024;

        let tmp = tempfile::tempdir().expect("tempdir");
        let contracts_dir = tmp.path().join("contracts");
        let cache_dir = tmp.path().join("wasmtime-cache");
        let modules_dir = cache_dir.join("modules").join("wasmtime-48.0.10");
        std::fs::create_dir_all(&contracts_dir).unwrap();
        std::fs::create_dir_all(&modules_dir).unwrap();

        let now = std::time::SystemTime::now();
        let mk_sparse = |path: &std::path::Path, bytes: u64, age_secs: u64| {
            let f = std::fs::File::create(path).unwrap();
            f.set_len(bytes).unwrap();
            f.set_modified(now - std::time::Duration::from_secs(age_secs))
                .unwrap();
        };

        // 10 MiB state (<= 16 MiB floor!) + 20 MiB wasm + 120 MiB compile cache = 150 MiB total.
        mk_sparse(&contracts_dir.join("blob.wasm"), 20 * MIB, 3600);
        for i in 0..15u8 {
            mk_sparse(
                &modules_dir.join(format!("wedgemod{i:02}")),
                8 * MIB,
                3600 - u64::from(i) * 60,
            );
        }

        let manager = HostingManager::new(DEFAULT_MAX_HOSTING_DISK_BYTES);
        manager.configure_disk_budget(0.5, DEFAULT_MAX_HOSTING_DISK_BYTES);
        manager.configure_disk_tracker(HostingDiskPaths {
            contracts_dir,
            wasmtime_cache_dir: cache_dir,
            db_dir: tmp.path().join("db"),
            webapp_cache_dir: tmp.path().join("webapp"),
        });
        let k1 = make_contract_key(1);
        manager.record_contract_access(k1, 10 * MIB, AccessType::Put, HostingCause::Other);
        manager.seed_configured_disk_tracker_for_test([(k1, 10 * MIB)]);

        // Roomy baseline first: available = 850 MiB -> disk_budget = 500 MiB.
        assert_eq!(
            manager.recompute_effective_budget(850 * MIB),
            Some(360 * MIB - 500 * MIB / 32)
        );

        // Free space drops to 50 MiB: disk_budget = clamp(0.5 * 200, 128, 32 GiB) = 128 MiB.
        // total = 150 MiB > 128 MiB -> admission is wedged, while raw_state_ceiling hits 16 MiB >= 10 MiB!
        for _ in 0..2 {
            assert_eq!(
                manager
                    .reclaim_compile_cache_before_budget_shrink_at(50 * MIB, now)
                    .files_removed,
                0
            );
            manager.recompute_effective_budget(50 * MIB);
        }
        assert!(
            manager
                .admit_state_write(&make_contract_key(2), MIB)
                .is_err(),
            "precondition: admission must be wedged before compile-cache reclaim"
        );

        // Tick 3 confirms sustained wedge -> reclaims compile cache down to 32 MiB floor
        // and immediately unblocks `admit_state_write`.
        let pruned = manager.reclaim_compile_cache_before_budget_shrink_at(50 * MIB, now);
        assert!(
            pruned.files_removed > 0 && pruned.bytes_freed >= 80 * MIB,
            "confirmed admission wedge with state <= 16 MiB must reclaim compile cache, got {pruned:?}"
        );
        manager.recompute_effective_budget(50 * MIB + pruned.bytes_freed);
        assert!(
            manager
                .admit_state_write(&make_contract_key(2), 10 * MIB)
                .is_ok(),
            "admit_state_write must unblock after compile-cache reclaim"
        );
    }

    /// Decisive test for `COMPILE_CACHE_PRUNE_HEADROOM_BYTES` (Testing #3):
    /// chooses a disk budget large enough that `disk_budget / 4` (250 MiB) does
    /// NOT bind while `state_relief_target = compile_cache - (shortfall + 16 MiB)`
    /// DOES bind strictly above the 32 MiB floor; zeroing the headroom fails.
    #[test]
    fn compile_cache_reclaim_trims_hysteresis_headroom_beyond_exact_shortfall() {
        const MIB: u64 = 1024 * 1024;

        let tmp = tempfile::tempdir().expect("tempdir");
        let contracts_dir = tmp.path().join("contracts");
        let cache_dir = tmp.path().join("wasmtime-cache");
        let modules_dir = cache_dir.join("modules").join("wasmtime-48.0.10");
        std::fs::create_dir_all(&contracts_dir).unwrap();
        std::fs::create_dir_all(&modules_dir).unwrap();

        let now = std::time::SystemTime::now();
        let mk_sparse = |path: &std::path::Path, bytes: u64, age_secs: u64| {
            let f = std::fs::File::create(path).unwrap();
            f.set_len(bytes).unwrap();
            f.set_modified(now - std::time::Duration::from_secs(age_secs))
                .unwrap();
        };

        // 880 MiB state + 20 MiB wasm + 120 MiB compile cache (30 x 4 MiB) = 1020 MiB total.
        // At available = 980 MiB -> disk_budget = 0.5 * 2000 = 1000 MiB:
        // - shortfall = 1020 - 1000 = 20 MiB
        // - quarter_allowance = 1000 / 4 = 250 MiB (does NOT bind on 120 MiB cache!)
        // - state_relief_target = 120 - (20 + 16) = 84 MiB (strictly > 32 MiB floor)
        // Must free >= 36 MiB (shortfall + 16 MiB headroom), NOT just 20 MiB.
        mk_sparse(&contracts_dir.join("blob.wasm"), 20 * MIB, 3600);
        for i in 0..30u8 {
            mk_sparse(
                &modules_dir.join(format!("hrmod{i:02}")),
                4 * MIB,
                3600 - u64::from(i) * 60,
            );
        }

        let manager = HostingManager::new(DEFAULT_MAX_HOSTING_DISK_BYTES);
        manager.configure_disk_budget(0.5, DEFAULT_MAX_HOSTING_DISK_BYTES);
        manager.configure_disk_tracker(HostingDiskPaths {
            contracts_dir,
            wasmtime_cache_dir: cache_dir,
            db_dir: tmp.path().join("db"),
            webapp_cache_dir: tmp.path().join("webapp"),
        });
        let k1 = make_contract_key(7);
        manager.record_contract_access(k1, 880 * MIB, AccessType::Put, HostingCause::Other);
        manager.seed_configured_disk_tracker_for_test([(k1, 880 * MIB)]);

        // First startup tick directly at available = 980 MiB (un-debounced):
        let pruned = manager.reclaim_compile_cache_before_budget_shrink_at(980 * MIB, now);
        assert!(
            pruned.bytes_freed >= 20 * MIB + COMPILE_CACHE_PRUNE_HEADROOM_BYTES,
            "must free shortfall (20 MiB) + headroom (16 MiB), got {} MiB",
            pruned.bytes_freed / MIB
        );
    }

    /// Non-vacuous regression (Testing #1): an explicit small `--max-hosting-storage`
    /// cap must never cause runtime compile-cache pruning EVEN WHEN `shortfall > 0`
    /// (`unfloored_state_ceiling >= configured_state_cap`, so removing that guard would
    /// prune the cache and fail this test).
    #[test]
    fn explicit_small_state_cap_never_prunes_compile_cache() {
        const MIB: u64 = 1024 * 1024;

        let tmp = tempfile::tempdir().expect("tempdir");
        let cache_dir = tmp.path().join("wasmtime-cache");
        let modules_dir = cache_dir.join("modules").join("wasmtime-48.0.10");
        std::fs::create_dir_all(&modules_dir).unwrap();
        let now = std::time::SystemTime::now();
        for i in 0..10u8 {
            let p = modules_dir.join(format!("capmod{i:02}"));
            let f = std::fs::File::create(&p).unwrap();
            f.set_len(8 * MIB).unwrap();
            f.set_modified(now - std::time::Duration::from_secs(3600))
                .unwrap();
        }

        // Explicit 32 MiB state cap, 80 MiB current state, 80 MiB compile cache,
        // available = 120 MiB -> total = 160 MiB, disk_budget = 0.5*(160+120) = 140 MiB.
        // `unfloored_state_ceiling = 140 - 80 = 60 MiB >= configured_state_cap (32 MiB)`,
        // while `shortfall = 160 - 140 = 20 MiB > 0`! Removing the explicit-cap guard
        // would prune the compile cache and fail this assertion.
        let manager = HostingManager::new(32 * MIB);
        manager.configure_disk_budget(0.5, DEFAULT_MAX_HOSTING_DISK_BYTES);
        manager.configure_disk_tracker(HostingDiskPaths {
            contracts_dir: tmp.path().join("contracts"),
            wasmtime_cache_dir: cache_dir,
            db_dir: tmp.path().join("db"),
            webapp_cache_dir: tmp.path().join("webapp"),
        });
        let k1 = make_contract_key(9);
        manager.record_contract_access(k1, 80 * MIB, AccessType::Put, HostingCause::Other);
        manager.seed_configured_disk_tracker_for_test([(k1, 80 * MIB)]);

        let pruned = manager.reclaim_compile_cache_before_budget_shrink_at(120 * MIB, now);
        assert_eq!(
            pruned.files_removed, 0,
            "explicit --max-hosting-storage cap must not trigger compile-cache pruning"
        );
    }

    fn test_source(host: u8) -> RequestSource {
        RequestSource::of(std::net::SocketAddr::from(([203, 0, 113, host], 1000)))
    }

    /// A manager that has learned from 200 hosts, ten outcomes each, over ten
    /// minutes: GETs near this node mostly fail elsewhere, far ones succeed.
    fn manager_with_learned_retrievability() -> (
        HostingManager,
        crate::util::time_source::SharedMockTimeSource,
    ) {
        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let manager = HostingManager::with_time_source(
            DEFAULT_HOSTING_BUDGET_BYTES,
            std::sync::Arc::new(clock.clone()),
        );
        for round in 0..10u32 {
            for host in 0..200u8 {
                let n = round * 200 + u32::from(host);
                let distance = [0.001, 0.01, 0.05, 0.1, 0.2, 0.3, 0.4, 0.49][(n % 8) as usize];
                let found = f64::from(n / 8 % 10) < 10.0 * (0.2 + 1.5 * distance);
                let outcome = if found {
                    ForwardedGetOutcome::Found
                } else {
                    ForwardedGetOutcome::NotFound
                };
                manager.record_forwarded_get_outcome(test_source(host), distance, false, outcome);
            }
            clock.advance_time(Duration::from_secs(60));
        }
        assert_eq!(
            manager.unified_diagnostics().alt_retrievability_samples,
            2000,
            "ordinary traffic must not be limited"
        );
        (manager, clock)
    }

    /// What this node learns reflects its peers as a whole: a busy one moves the
    /// estimate little, in either direction, while many moving together do.
    #[test]
    fn one_busy_host_barely_moves_alt_retrievability() {
        for (distance, outcome) in [
            (0.001, ForwardedGetOutcome::Found),
            (0.45, ForwardedGetOutcome::NotFound),
        ] {
            let (manager, clock) = manager_with_learned_retrievability();
            let before = manager.alt_retrievability.read().loss_weight(0.0);
            for _ in 0..3000 {
                manager.record_forwarded_get_outcome(test_source(250), distance, false, outcome);
                clock.advance_time(Duration::from_millis(100));
            }
            let after = manager.alt_retrievability.read().loss_weight(0.0);
            assert!(
                (after - before).abs() < 0.1,
                "one host moved loss_weight(0) from {before} to {after}"
            );
        }

        let (manager, _clock) = manager_with_learned_retrievability();
        let before = manager.alt_retrievability.read().loss_weight(0.0);
        for i in 0..3000u32 {
            manager.record_forwarded_get_outcome(
                test_source((i % 200) as u8),
                0.001,
                false,
                ForwardedGetOutcome::Found,
            );
        }
        let after = manager.alt_retrievability.read().loss_weight(0.0);
        assert!(
            before - after > 0.3,
            "a change seen by many hosts must still be learned: {before} to {after}"
        );
    }

    /// On a node that has learned nothing yet, one host's burst does not replace
    /// the cold-start curve.
    #[test]
    fn one_busy_host_does_not_replace_the_cold_start_curve() {
        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let manager = HostingManager::with_time_source(
            DEFAULT_HOSTING_BUDGET_BYTES,
            std::sync::Arc::new(clock.clone()),
        );
        let before = manager.alt_retrievability.read().loss_weight(0.0);
        for _ in 0..3000 {
            manager.record_forwarded_get_outcome(
                test_source(1),
                0.001,
                false,
                ForwardedGetOutcome::Found,
            );
        }
        assert_eq!(manager.alt_retrievability.read().loss_weight(0.0), before);
        assert_eq!(manager.unified_diagnostics().alt_retrievability_samples, 10);
        assert_eq!(manager.outcome_samples_skipped(), 2990);
    }

    /// A host earns one more sample a minute, and outcomes for contracts hosted
    /// here, which are never learned from, do not use up its share.
    #[test]
    fn outcome_samples_refill_and_hosted_outcomes_are_free() {
        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let manager = HostingManager::with_time_source(
            DEFAULT_HOSTING_BUDGET_BYTES,
            std::sync::Arc::new(clock.clone()),
        );
        let samples_after = |count: usize, was_hosted: bool| {
            for _ in 0..count {
                manager.record_forwarded_get_outcome(
                    test_source(1),
                    0.2,
                    was_hosted,
                    ForwardedGetOutcome::Found,
                );
            }
            manager.unified_diagnostics().alt_retrievability_samples
        };
        assert_eq!(samples_after(100, true), 0);
        assert_eq!(samples_after(100, false), 10);
        clock.advance_time(Duration::from_secs(59));
        assert_eq!(samples_after(5, false), 10);
        clock.advance_time(Duration::from_secs(2));
        assert_eq!(samples_after(5, false), 11);
    }

    /// Source pin: the ring reaper loop calls the cleanup tested below.
    #[test]
    fn the_reaper_loop_cleans_up_the_outcome_sample_limiter() {
        let src = include_str!("../ring.rs");
        let start = src
            .find("async fn periodic_ring_cleanup_loop(")
            .expect("periodic cleanup loop exists");
        let body = &src[start..];
        let body = &body[..body.find("\n    }\n").expect("reaper loop end")];
        assert!(
            body.lines()
                .any(|l| l.trim() == "ring.hosting_manager.cleanup_outcome_sample_limiter();"),
            "the reaper loop must clean up the outcome sample limiter"
        );
    }

    /// The reaper forgets idle hosts, so the map does not fill up over time.
    #[test]
    fn idle_hosts_are_forgotten_by_the_outcome_sample_limiter() {
        let (manager, clock) = manager_with_learned_retrievability();
        assert_eq!(manager.outcome_sample_limiter.len(), 200);
        clock.advance_time(Duration::from_secs(60 * 60));
        manager.cleanup_outcome_sample_limiter();
        assert_eq!(manager.outcome_sample_limiter.len(), 0);
    }

    /// `#6636`: `record_forwarded_get_outcome` feeds `!was_hosted` outcomes into
    /// `AltRetrievabilityEstimator` (`P_alt(d)`) atomically without touching
    /// `hosting_cache.write()`, while `was_hosted == true` does not.
    #[test]
    fn record_forwarded_get_outcome_feeds_alt_retrievability_only_when_unhosted() {
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        for _ in 0..10 {
            manager.record_forwarded_get_outcome(
                test_source(0),
                0.05,
                true,
                ForwardedGetOutcome::Found,
            );
        }
        assert_eq!(
            manager.unified_diagnostics().alt_retrievability_samples,
            0,
            "hosted forwarded GETs must not feed P_alt(d)"
        );

        for i in 0..60u64 {
            let (d, outcome) = if i % 2 == 0 {
                (0.003, ForwardedGetOutcome::NotFound)
            } else {
                (0.45, ForwardedGetOutcome::Found)
            };
            manager.record_forwarded_get_outcome(test_source(i as u8 % 10), d, false, outcome);
        }
        let diag = manager.unified_diagnostics();
        assert_eq!(diag.alt_retrievability_samples, 60);
        assert!(
            diag.alt_retrievability_skill.is_some_and(|s| s > 0.2),
            "P_alt(d) skill should be positive after 60 separable unhosted forwards: {:?}",
            diag.alt_retrievability_skill
        );
    }

    /// `#6636` / `#4903` burst protection: a dense 2-second burst of 100
    /// dispatches (both cold and after a 3-minute keep-alive trickle) is
    /// measured via the 60 x 5s `TimeBucketWindow` over >= 150s with zero
    /// burst amplification, so the contract is NOT falsely evicted or poisoned
    /// into `PostEvictionCostHistory`.
    #[tokio::test]
    async fn short_100_sample_burst_is_amortized_not_evicted_through_real_meter() {
        use crate::topology::meter::{AttributionSource, Meter, ResourceType};

        let meter = Meter::new_with_window_size(100);
        let t0 = Instant::now();
        let cold_burster = make_contract_key(77);
        let trickle_burster = make_contract_key(78);

        // Trickle: 1 msg every 20s for 180s (9 msgs total -> active_span = 180s >= 150s),
        // followed by a 2s 100-msg catch-up burst (total 109 msgs over 182s = ~0.60 msgs/s).
        for step in 0..9u64 {
            meter.report(
                &AttributionSource::Contract(*trickle_burster.id()),
                ResourceType::BroadcastMessagesSent,
                1.0,
                t0 + Duration::from_secs(20 * step),
            );
        }
        let burst_start = t0 + Duration::from_secs(180);
        for i in 0..100u64 {
            let at = burst_start + Duration::from_millis(20 * i);
            meter.report(
                &AttributionSource::Contract(*cold_burster.id()),
                ResourceType::BroadcastMessagesSent,
                1.0,
                at,
            );
            meter.report(
                &AttributionSource::Contract(*trickle_burster.id()),
                ResourceType::BroadcastMessagesSent,
                1.0,
                at,
            );
        }
        let now = burst_start + Duration::from_secs(2);
        let rates = meter.contract_cost_rates_unfiltered_multi(
            &[
                ResourceType::ExecCpuMicros,
                ResourceType::BroadcastFanoutCost,
                ResourceType::BroadcastMessagesSent,
            ],
            now,
            cache::COST_RATE_MIN_WINDOW,
        );
        let [cpu, fanout, msgs]: [_; 3] = rates.try_into().expect("3 axes");
        let cold_rate = msgs.1.get(cold_burster.id()).copied().unwrap_or(0.0);
        let trickle_rate = msgs.1.get(trickle_burster.id()).copied().unwrap_or(0.0);
        assert!(
            (0.25..1.0).contains(&cold_rate),
            "cold 100-msg 2s burst must read ~0.33 msgs/s, got {cold_rate}/s"
        );
        assert!(
            (0.50..1.0).contains(&trickle_rate),
            "trickle-then-burst (109 msgs over 182s) must read ~0.60 msgs/s (not 50 msgs/s!), got {trickle_rate}/s"
        );
        let snapshot = ContractCostSnapshot {
            total_cpu_us_per_sec: cpu.0,
            total_fanout_bw_bytes_per_sec: fanout.0,
            total_update_msgs_per_sec: msgs.0,
            per_contract_cpu: cpu.1,
            per_contract_fanout_bw: fanout.1,
            per_contract_update_msgs: msgs.1,
        };
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        manager.record_contract_access(cold_burster, 121, AccessType::Put, HostingCause::Other);
        manager.record_contract_access(trickle_burster, 121, AccessType::Put, HostingCause::Other);
        let swept = manager.sweep_expired_hosting_unified(&snapshot, None);
        assert!(
            swept.expired.is_empty(),
            "neither cold burst nor trickle-then-burst may be evicted"
        );
        assert!(manager.is_hosting_contract(&cold_burster));
        assert!(manager.is_hosting_contract(&trickle_burster));
    }

    /// `#6636` Codex P2 regression: six unsubscribed contracts steadily sending
    /// 5 msgs/s each (each below the legacy `#4861` 10 msgs/s single-contract
    /// floor, totaling 30 msgs/s > 25 msgs/s ceiling) must be measured at their
    /// true ~5 msgs/s each via `TimeBucketWindow` and shed down to <= 25 msgs/s.
    #[tokio::test]
    async fn sustained_sub_floor_multi_contract_traffic_exceeding_ceiling_is_shed() {
        use crate::topology::meter::{AttributionSource, Meter, ResourceType};

        let meter = Meter::new_with_window_size(100);
        let t0 = Instant::now();
        let manager = HostingManager::new(DEFAULT_HOSTING_BUDGET_BYTES);
        let keys: Vec<ContractKey> = (1..=6u8).map(make_contract_key).collect();
        for &k in &keys {
            manager.record_contract_access(k, 121, AccessType::Put, HostingCause::Other);
        }

        // 200 seconds of steady 5 msgs/s per contract (1 msg every 200ms = 1000 samples).
        for step in 0..1000u64 {
            let at = t0 + Duration::from_millis(200 * step);
            for &k in &keys {
                meter.report(
                    &AttributionSource::Contract(*k.id()),
                    ResourceType::BroadcastMessagesSent,
                    1.0,
                    at,
                );
            }
        }
        let now = t0 + Duration::from_secs(200);
        let rates = meter.contract_cost_rates_unfiltered_multi(
            &[
                ResourceType::ExecCpuMicros,
                ResourceType::BroadcastFanoutCost,
                ResourceType::BroadcastMessagesSent,
            ],
            now,
            cache::COST_RATE_MIN_WINDOW,
        );
        let [cpu, fanout, msgs]: [_; 3] = rates.try_into().expect("3 axes");
        assert!(
            msgs.0 > cache::DEFAULT_UPDATE_MSG_RATE_CEILING_PER_SEC,
            "six sustained 5 msgs/s contracts must total ~30 msgs/s > 25, got {}",
            msgs.0
        );
        let snapshot = ContractCostSnapshot {
            total_cpu_us_per_sec: cpu.0,
            total_fanout_bw_bytes_per_sec: fanout.0,
            total_update_msgs_per_sec: msgs.0,
            per_contract_cpu: cpu.1,
            per_contract_fanout_bw: fanout.1,
            per_contract_update_msgs: msgs.1,
        };
        let swept = manager.sweep_expired_hosting_unified(&snapshot, None);
        assert_eq!(
            swept.expired.len(),
            1,
            "shedding 1 of 6 five-msg/s contracts brings total to ~25 msgs/s"
        );
    }

    /// End-to-end wiring for the resident-overhead budget (#5333, #5647, #6636):
    /// `--hosting-mem-share` is now a deprecated no-op (retained for 2 releases);
    /// `recompute_resident_overhead_budget` always installs
    /// `resident_overhead_budget_for(total_ram, DEFAULT_RESIDENT_OVERHEAD_MEM_SHARE)`.
    #[test]
    fn configure_and_recompute_resident_overhead_installs_the_pure_formula_result() {
        const GIB: u64 = 1024 * 1024 * 1024;
        let manager = HostingManager::new(4 * GIB);
        assert!(
            manager.resident_overhead_budget_bytes() >= cache::MIN_RESIDENT_OVERHEAD_BUDGET_BYTES
        );

        let total_ram = 64 * GIB;
        manager.configure_resident_overhead_mem_share(0.3);
        let installed = manager.recompute_resident_overhead_budget(total_ram);
        let expected = cache::resident_overhead_budget_for(
            total_ram,
            cache::DEFAULT_RESIDENT_OVERHEAD_MEM_SHARE,
        );
        assert_eq!(installed, expected);
        assert_eq!(manager.resident_overhead_budget_bytes(), expected);

        // Deprecated flag values do not alter the automatic 1/8 memory ceiling.
        manager.configure_resident_overhead_mem_share(0.05);
        assert_eq!(
            manager.recompute_resident_overhead_budget(total_ram),
            expected
        );
    }

    /// End to end from the memory limit to how many contracts a node keeps
    /// (#5647, #6636): a 2 GiB limit installs a 256 MiB budget at 1/8 RAM, and
    /// the unified solver enforces the resident memory ceiling immediately on
    /// sweep (no legacy 150s debounce or #6635 rate cap). In production on
    /// hosts with at least 1 GiB of RAM, `Tier0ContractCount` (8,192) binds
    /// ahead of resident memory for unsubscribed tiny contracts, leaving
    /// resident memory to bound subscribed sets and neighbour summary overhead;
    /// this test lifts the Tier-0 count cap to isolate the resident-memory
    /// ceiling directly.
    #[test]
    fn memory_limit_sets_how_many_tiny_contracts_are_kept() {
        const GIB: u64 = 1024 * 1024 * 1024;
        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let manager = HostingManager::with_time_source(GIB, std::sync::Arc::new(clock.clone()));
        // Isolate the resident-memory axis: `kept` (32,768) exceeds the 8,192
        // Tier-0 count bound, which would otherwise pace this unsubscribed set
        // down before testing the 256 MiB resident-memory ceiling directly.
        manager.configure_tier0_count_cap_for_test(u64::MAX, false);
        let installed = manager.recompute_resident_overhead_budget(2 * GIB);
        assert_eq!(installed, 256 * 1024 * 1024);

        let kept = (installed / cache::HOSTED_ENTRY_BYTES) as u32;
        assert_eq!(kept, 32_768);
        // Bulk-load `kept + 40` entries without triggering inline admission eviction
        // so the test decisively verifies that `sweep_expired_hosting()` sheds
        // all 40 excess entries in a single pass (no debounce or rate cap).
        {
            let mut cache = manager.hosting_cache.write();
            for i in 0..kept + 40 {
                cache.load_persisted_entry(
                    make_key_u32(i),
                    1,
                    AccessType::Put,
                    Duration::from_secs(60),
                    false,
                );
            }
        }
        assert_eq!(
            manager.hosting_contracts_count(),
            kept as usize + 40,
            "precondition: all kept + 40 entries must be resident before the sweep runs"
        );
        let swept = manager.sweep_expired_hosting();
        assert_eq!(swept.expired.len(), 40);
        assert_eq!(manager.hosting_contracts_count(), kept as usize);
    }

    /// On a host with no cgroup memory limit the budget comes from physical
    /// RAM, and if no memory figure can be read at all it falls back to a
    /// 1 GiB limit (#5647).
    #[test]
    fn uncapped_and_unreadable_memory_limits_size_the_budget() {
        const GIB: usize = 1024 * 1024 * 1024;
        use crate::wasm_runtime::combine_ram_limits;
        let share = cache::DEFAULT_RESIDENT_OVERHEAD_MEM_SHARE;
        // No cgroup limit: physical RAM (16 GiB) sets a 2 GiB budget.
        let uncapped = total_ram_or_fallback(combine_ram_limits(Some(16 * GIB), None));
        assert_eq!(uncapped, 16 * GIB as u64);
        assert_eq!(
            cache::resident_overhead_budget_for(uncapped, share),
            2 * GIB as u64
        );
        // A cgroup limit below physical RAM wins.
        assert_eq!(
            combine_ram_limits(Some(16 * GIB), Some(2 * GIB)),
            Some(2 * GIB)
        );
        // Nothing readable: 1 GiB, so a 128 MiB budget.
        let unreadable = total_ram_or_fallback(combine_ram_limits(None, None));
        assert_eq!(unreadable, GIB as u64);
        assert_eq!(
            cache::resident_overhead_budget_for(unreadable, share),
            128 * 1024 * 1024
        );
    }

    /// The interest-bytes provider installed through the manager (what
    /// `Ring::attach_op_manager` does in production) must reach the cache's
    /// counted bytes on the next sweep (#5647).
    #[test]
    fn interest_bytes_provider_reaches_the_hosting_cache() {
        const GIB: u64 = 1024 * 1024 * 1024;
        let manager = HostingManager::new(GIB);
        manager.set_interest_bytes_provider(std::sync::Arc::new(|_: &ContractKey| 5_000));
        for i in 0..3u32 {
            manager.record_contract_access(
                make_key_u32(i),
                1,
                AccessType::Get,
                HostingCause::Other,
            );
        }
        let _ = manager.sweep_expired_hosting();
        assert_eq!(
            manager.hosting_cache_stats().resident_overhead_bytes,
            3 * (cache::HOSTED_ENTRY_BYTES + 5_000)
        );
    }

    /// A key-maker with a wider seed space than `make_contract_key` (`u8`,
    /// 256 max): the resident-overhead test below needs well over 256
    /// distinct contracts. Mirrors `cache::tests::make_key_u32`.
    fn make_key_u32(seed: u32) -> ContractKey {
        let mut id_bytes = [0u8; 32];
        id_bytes[..4].copy_from_slice(&seed.to_le_bytes());
        let mut code_bytes = [0u8; 32];
        code_bytes[..4].copy_from_slice(&seed.wrapping_add(1).to_le_bytes());
        ContractKey::from_id_and_code(ContractInstanceId::new(id_bytes), CodeHash::new(code_bytes))
    }

    /// The recompute takes the cache write lock only for the O(1) `set_disk_ceilings`, so
    /// it cannot deadlock against a concurrent `record_access_with_demand` (which
    /// also takes the cache write lock). Interleave many recomputes with many
    /// cache accesses from another thread and require completion.
    #[test]
    fn recompute_does_not_deadlock_against_cache_writes() {
        use std::sync::Arc;
        const GIB: u64 = 1024 * 1024 * 1024;

        let manager = Arc::new(HostingManager::new(4 * GIB));
        manager.configure_disk_budget(0.5, DEFAULT_MAX_HOSTING_DISK_BYTES);
        manager.seed_disk_tracker_for_test([(make_contract_key(1), GIB)]);

        let m2 = manager.clone();
        let writer = std::thread::spawn(move || {
            for i in 0..500u64 {
                // record_contract_access takes the hosting_cache write lock.
                m2.record_contract_access(
                    make_contract_key((i % 250) as u8),
                    i % 4096,
                    AccessType::Get,
                    HostingCause::Other,
                );
            }
        });

        for i in 0..500u64 {
            // Alternate the injected available so the installed floor varies,
            // exercising the set_budget_bytes path each iteration.
            let available = (i % 8) * GIB;
            manager.recompute_effective_budget(available);
        }
        writer
            .join()
            .expect("writer thread must not deadlock/panic");

        // Sanity: after the storm the cache budget is a valid min(ram, disk).
        let b = manager.hosting_budget_bytes();
        assert!(b <= 4 * GIB, "effective budget never exceeds the RAM floor");
    }

    // --- Admission gate: HostingManager level (#4683, live since #4702) --------

    /// Before the first recompute the aggregate disk budget is `u64::MAX` and the
    /// tracker may be unseeded, so the gate admits everything — early-startup
    /// writes are never spuriously rejected.
    #[test]
    fn admit_is_noop_before_recompute_and_seed() {
        let manager = HostingManager::new(1024 * 1024 * 1024);
        // No tracker at all → admit.
        assert!(
            manager
                .admit_state_write(&make_contract_key(1), 999)
                .is_ok()
        );
        assert!(manager.admit_wasm_write(999).is_ok());
        // Tracker seeded but no recompute yet → disk_budget_bytes is u64::MAX,
        // so still admit even a huge write.
        manager.seed_disk_tracker_for_test(std::iter::empty());
        assert_eq!(manager.disk_budget_bytes(), u64::MAX);
        assert!(
            manager
                .admit_state_write(&make_contract_key(1), u64::MAX / 2)
                .is_ok()
        );
    }

    /// `Ring` copies each `DiskUsageStats` gauge into two places: the
    /// `RouterSnapshot` telemetry fields and the dashboard `HostingSnapshot`.
    /// The fields share types, so a swapped pair (the database size reported
    /// as state, say) compiles and passes every test that sets the struct
    /// fields directly. Building a `Ring` here is not practical, so this pins
    /// the assignment text. Comments are stripped first, so a commented-out
    /// assignment does not satisfy it, and whitespace is stripped so a rustfmt
    /// re-wrap cannot rot it. The scrape is cross-file (`ring.rs`), so it
    /// cannot match its own needles.
    #[test]
    fn ring_copies_each_disk_gauge_into_its_own_field() {
        let ring = strip_comments_and_whitespace(include_str!("../ring.rs"));
        for (telemetry_field, dashboard_field, gauge) in [
            (
                "hosting_disk_state_bytes",
                "disk_state_bytes",
                "state_bytes",
            ),
            ("hosting_disk_db_bytes", "disk_db_bytes", "db_file_bytes"),
            ("hosting_disk_wasm_bytes", "disk_wasm_bytes", "wasm_bytes"),
            (
                "hosting_disk_compile_cache_bytes",
                "disk_compile_cache_bytes",
                "compile_cache_bytes",
            ),
            (
                "hosting_disk_webapp_cache_bytes",
                "disk_webapp_cache_bytes",
                "webapp_cache_bytes",
            ),
            (
                "hosting_disk_total_bytes",
                "disk_total_bytes",
                "total_bytes",
            ),
        ] {
            // The two reported gauges are already `Option` (None until first
            // measured); the others are wrapped here.
            let reported = matches!(gauge, "db_file_bytes" | "webapp_cache_bytes");
            let telemetry = if reported {
                format!("snapshot.{telemetry_field}=disk.{gauge};")
            } else {
                format!("snapshot.{telemetry_field}=Some(disk.{gauge});")
            };
            assert_eq!(
                ring.matches(&telemetry).count(),
                1,
                "ring.rs must set `{telemetry_field}` from `{gauge}` exactly once"
            );
            let dashboard = if reported {
                format!("let{dashboard_field}=disk.and_then(|d|d.{gauge});")
            } else {
                format!("let{dashboard_field}=disk.map(|d|d.{gauge});")
            };
            assert_eq!(
                ring.matches(&dashboard).count(),
                1,
                "ring.rs must derive `{dashboard_field}` from `{gauge}` exactly once"
            );
        }
    }

    /// `src` with `//` line comments removed first, then `/* */` block
    /// comments, then all whitespace. Line comments go first so a `/*` inside
    /// one (`/// contracts_dir/*.wasm`) cannot open a block that swallows code.
    /// String literals are not special-cased, and an unterminated `/*` drops
    /// the rest of the file. Either can only remove text, which turns a
    /// presence check red. An exactly-once count could in principle be satisfied
    /// if a second, wrong occurrence were hidden behind a `"//"` or `"/*"` in
    /// a string literal; `ring.rs` has `"//"` literals only in its test code,
    /// where no needle sits. Do not use
    /// this for an ABSENCE check, which removed text would satisfy.
    fn strip_comments_and_whitespace(src: &str) -> String {
        let no_line: String = src
            .lines()
            .map(|line| line.split("//").next().unwrap_or(""))
            .collect::<Vec<_>>()
            .join("\n");
        let mut no_block = String::with_capacity(no_line.len());
        let mut rest = no_line.as_str();
        while let Some(start) = rest.find("/*") {
            no_block.push_str(&rest[..start]);
            rest = match rest[start..].find("*/") {
                Some(end) => &rest[start + end + 2..],
                None => "",
            };
        }
        no_block.push_str(rest);
        no_block.chars().filter(|c| !c.is_whitespace()).collect()
    }

    // --- Dashboard disk-usage panel population (follow-up to #4683/#4702) ----
    //
    // `Ring::dashboard_hosting_snapshot` maps `disk_usage_stats()` and
    // `disk_budget_bytes()` straight into `HostingSnapshot`'s `Option<u64>`
    // disk fields (`None` while unseeded / not yet recomputed). These tests
    // exercise the two `HostingManager` accessors the mapping reads, so a
    // regression in the seeded/unseeded gate is caught at the source rather
    // than only through the heavier `Ring`-level plumbing.

    /// No tracker configured at all (mirrors a node with hosting disabled or
    /// very early startup before `configure_disk_tracker` runs): both
    /// accessors report the "not yet meaningful" values the dashboard maps to
    /// `None` — `disk_usage_stats()` is `None` and `disk_budget_bytes()` is
    /// `u64::MAX`.
    #[test]
    fn dashboard_disk_fields_absent_without_tracker() {
        let manager = HostingManager::new(1024 * 1024 * 1024);
        assert!(
            manager.disk_usage_stats().is_none(),
            "no tracker configured → disk_usage_stats must be None"
        );
        assert_eq!(
            manager.disk_budget_bytes(),
            u64::MAX,
            "no recompute has run → disk_budget_bytes stays u64::MAX"
        );
    }

    /// The sweep must re-measure the database directory and webapp cache, not
    /// only the two budgeted gauges. Pins the CALL SITE in
    /// `refresh_disk_usage`: deleting either new refresh leaves the tracker's
    /// own tests green and makes the reported gauge freeze at its seed value.
    #[test]
    fn refresh_disk_usage_measures_database_and_webapp_cache() {
        use std::io::Write;
        const CHUNK: usize = 64 * 1024;

        // Pseudo-random content so transparent compression cannot collapse
        // the fixture's allocation.
        fn write_file(path: &std::path::Path, len: usize) {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            let mut state: u32 = 0x9E37_79B9;
            let bytes: Vec<u8> = (0..len)
                .map(|_| {
                    state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                    (state >> 24) as u8
                })
                .collect();
            std::fs::File::create(path)
                .unwrap()
                .write_all(&bytes)
                .unwrap();
        }
        fn alloc(path: &std::path::Path) -> u64 {
            let meta = std::fs::metadata(path).unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                meta.blocks() * 512
            }
            #[cfg(not(unix))]
            {
                meta.len()
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let contracts = dir.path().join("contracts");
        let wasmtime = dir.path().join("wasmtime");
        let db = dir.path().join("db");
        let webapp = dir.path().join("webapp");
        let wasm_file = contracts.join("aaaa.wasm");
        let cache_file = wasmtime.join("mod.cache");
        let db_file = db.join("db");
        let webapp_file = webapp.join("aaaa").join("index.html");

        write_file(&wasm_file, CHUNK);
        write_file(&cache_file, 2 * CHUNK);
        write_file(&db_file, 3 * CHUNK);
        write_file(&webapp_file, 4 * CHUNK);

        let manager = HostingManager::new(1024 * 1024 * 1024);
        manager.configure_disk_tracker(HostingDiskPaths {
            contracts_dir: contracts.clone(),
            wasmtime_cache_dir: wasmtime.clone(),
            db_dir: db.clone(),
            webapp_cache_dir: webapp.clone(),
        });
        manager.seed_configured_disk_tracker_for_test([(make_contract_key(1), 100)]);
        let seeded = manager.disk_usage_stats().expect("seeded");

        // Everything grows after the seed by whole 64 KiB chunks, so the growth
        // is visible to an allocation-based walk on any block size. Only a
        // re-measure can see it.
        write_file(&wasm_file, 11 * CHUNK);
        write_file(&cache_file, 22 * CHUNK);
        write_file(&db_file, 33 * CHUNK);
        write_file(&webapp_file, 44 * CHUNK);
        let (dbf, web) = (alloc(&db_file), alloc(&webapp_file));
        assert!(
            Some(dbf) > seeded.db_file_bytes && Some(web) > seeded.webapp_cache_bytes,
            "every reported gauge must actually grow, or a dropped refresh would \
             be invisible"
        );

        manager.refresh_disk_usage();

        let stats = manager.disk_usage_stats().expect("seeded");
        assert_eq!(
            stats.db_file_bytes,
            Some(dbf),
            "the sweep must re-measure the db"
        );
        assert_eq!(
            stats.webapp_cache_bytes,
            Some(web),
            "the sweep must re-measure the webapp cache"
        );
        // Budgeted gauges count apparent length, unchanged by #5007.
        assert_eq!(stats.wasm_bytes, 11 * CHUNK as u64);
        assert_eq!(stats.compile_cache_bytes, 22 * CHUNK as u64);
        assert_eq!(stats.total_bytes, 100 + 33 * CHUNK as u64);
    }

    /// The eviction floor and the published disk budget do not move when the
    /// measured database directory grows: it is reported, not budgeted (#5853).
    /// 40 GiB is past the 32 GiB cap, so charging it in the budget's basis
    /// would raise the budget, and charging it against the budget would
    /// collapse it; either changes the asserted values.
    #[test]
    fn measured_db_size_does_not_change_the_eviction_budget() {
        const GIB: u64 = 1024 * 1024 * 1024;
        let available = 10 * GIB;
        let rows = [(make_contract_key(1), 3 * GIB)];

        let blind = HostingManager::new(64 * GIB);
        blind.seed_disk_tracker_for_test(rows);
        let blind_effective = blind.recompute_effective_budget(available);

        let measured = HostingManager::new(64 * GIB);
        measured.seed_disk_tracker_for_test(rows);
        measured.set_db_file_bytes_for_test(40 * GIB);
        measured.set_webapp_cache_bytes_for_test(20 * GIB);
        let measured_effective = measured.recompute_effective_budget(available);

        assert!(blind_effective.is_some());
        assert_eq!(measured_effective, blind_effective);
        assert_eq!(measured.disk_budget_bytes(), blind.disk_budget_bytes());
        assert_eq!(
            measured.hosting_budget_bytes(),
            blind.hosting_budget_bytes()
        );
        // And the inputs really were different, so the equality is not vacuous.
        assert_eq!(
            measured.disk_usage_stats().unwrap().db_file_bytes,
            Some(40 * GIB)
        );
        assert_eq!(
            measured.disk_usage_stats().unwrap().webapp_cache_bytes,
            Some(20 * GIB)
        );
        // Linear region, not a clamp: 0.5 * (3 + 10) GiB.
        assert_eq!(blind.disk_budget_bytes(), 13 * GIB / 2);
    }

    /// Tracker configured but not yet seeded (the window between
    /// `configure_disk_tracker` and the first successful `seed`): still
    /// `None` / `u64::MAX` — an in-flight seed must not leak a
    /// zero-initialized (misleadingly "empty") snapshot to the dashboard.
    #[test]
    fn dashboard_disk_fields_absent_while_unseeded() {
        let manager = HostingManager::new(1024 * 1024 * 1024);
        manager.configure_disk_tracker(HostingDiskPaths {
            contracts_dir: std::path::PathBuf::from("/nonexistent/contracts"),
            wasmtime_cache_dir: std::path::PathBuf::from("/nonexistent/cache"),
            db_dir: std::path::PathBuf::from("/nonexistent/db"),
            webapp_cache_dir: std::path::PathBuf::from("/nonexistent/webapp"),
        });
        assert!(
            manager.disk_usage_stats().is_none(),
            "configured-but-unseeded tracker → disk_usage_stats must stay None"
        );
        assert_eq!(manager.disk_budget_bytes(), u64::MAX);
    }

    /// Once seeded, `disk_usage_stats()` reports `Some` with the exact
    /// component breakdown (state/wasm/compile-cache/total) the dashboard
    /// renders. `disk_budget_bytes()` stays `u64::MAX` (→ `None`-mapped)
    /// until `recompute_effective_budget` has ALSO run — seeding alone does
    /// not install a budget.
    #[test]
    fn dashboard_disk_usage_populated_after_seed_budget_after_recompute() {
        const MIB: u64 = 1024 * 1024;
        let manager = HostingManager::new(64 * 1024 * MIB);
        manager.seed_disk_tracker_for_test([
            (make_contract_key(1), 100 * MIB),
            (make_contract_key(2), 50 * MIB),
        ]);

        let stats = manager
            .disk_usage_stats()
            .expect("seeded tracker → Some usage stats");
        assert_eq!(stats.state_bytes, 150 * MIB);
        assert_eq!(stats.total_bytes, 150 * MIB);
        // Seeding alone (no recompute) leaves the budget unset.
        assert_eq!(
            manager.disk_budget_bytes(),
            u64::MAX,
            "budget stays u64::MAX until recompute_effective_budget runs"
        );

        manager.configure_disk_budget(0.5, DEFAULT_MAX_HOSTING_DISK_BYTES);
        manager
            .recompute_effective_budget(150 * MIB)
            .expect("seeded → recompute installs a budget");
        let budget = manager.disk_budget_bytes();
        assert_ne!(
            budget,
            u64::MAX,
            "after recompute the dashboard must see a real (non-MAX) budget"
        );
    }

    /// After a recompute installs a real aggregate disk budget, the gate enforces
    /// it: a projected-over-budget write rejects, a projected-at-budget write
    /// admits. Drives a known `used` + injected `available` so the disk budget is
    /// deterministic (no filesystem).
    #[test]
    fn admit_enforces_recomputed_disk_budget() {
        const MIB: u64 = 1024 * 1024;
        const GIB: u64 = 1024 * 1024 * 1024;
        // RAM budget huge so the effective floor never masks the disk budget.
        let manager = HostingManager::new(64 * GIB);
        manager.configure_disk_budget(0.5, DEFAULT_MAX_HOSTING_DISK_BYTES);
        // Seed used = 200 MiB across one key.
        manager.seed_disk_tracker_for_test([(make_contract_key(1), 200 * MIB)]);
        // available = 200 MiB → disk_budget = 0.5*(200+200) MiB = 200 MiB, but
        // the MIN floor (128 MiB) is below that so the raw 200 MiB stands.
        let budget = manager
            .recompute_effective_budget(200 * MIB)
            .map(|_| manager.disk_budget_bytes())
            .expect("seeded → recompute runs");
        assert_eq!(budget, 200 * MIB, "disk budget = pct*(used+available)");

        // Current used = 200 MiB. A fresh PUT of key(2) sized so projected ==
        // budget admits: projected = 200 + new == 200 MiB → new = 0 admits; new
        // that makes projected exactly budget is the boundary. Use headroom = 0.
        // A write of 0 extra bytes trivially admits.
        assert!(manager.admit_state_write(&make_contract_key(2), 0).is_ok());
        // Any positive fresh write pushes projected over the (already-at) budget.
        let err = manager
            .admit_state_write(&make_contract_key(2), 1)
            .expect_err("projected 200MiB+1 > budget 200MiB rejects");
        assert_eq!(err.projected_bytes, 200 * MIB + 1);
        assert_eq!(err.budget_bytes, 200 * MIB);

        // An UPDATE that shrinks key(1) always admits (delta <= 0), even at the
        // budget ceiling.
        assert!(
            manager
                .admit_state_write(&make_contract_key(1), 100 * MIB)
                .is_ok()
        );
    }

    /// A rejected admit must not mutate the tracker (deferred-delta discipline):
    /// the counter only moves on the post-write success path via
    /// `record_state_write`, so a rejected write leaves no phantom bytes.
    #[test]
    fn rejected_admit_does_not_change_tracked_bytes() {
        const MIB: u64 = 1024 * 1024;
        let manager = HostingManager::new(64 * 1024 * MIB);
        manager.configure_disk_budget(0.5, DEFAULT_MAX_HOSTING_DISK_BYTES);
        manager.seed_disk_tracker_for_test([(make_contract_key(1), 200 * MIB)]);
        manager.recompute_effective_budget(200 * MIB);
        let before = manager
            .disk_usage_stats()
            .expect("tracker present")
            .state_bytes;
        assert!(
            manager.admit_state_write(&make_contract_key(2), 1).is_err(),
            "the write under test must be rejected for this assertion to be meaningful"
        );
        let after = manager
            .disk_usage_stats()
            .expect("tracker present")
            .state_bytes;
        assert_eq!(before, after, "rejected admit must not move state_bytes");
        assert_eq!(before, 200 * MIB);
    }

    /// #4683 finding #1 regression: on a disk-constrained node the aggregate can
    /// legitimately sit OVER the disk budget (disk_budget = clamp(0.5*(used+avail),
    /// MIN, MAX) can be < used when free space is scarce). In that state a
    /// shrinking or size-holding UPDATE must still be admitted — the hard PUT gate
    /// (`admit_state_write`) would reject it, stalling CRDT convergence, but the
    /// growth-only UPDATE gate (`admit_state_update`) admits it. Only genuine
    /// growth stays bounded.
    #[test]
    fn admit_state_update_shrinking_over_budget_admits() {
        const MIB: u64 = 1024 * 1024;
        const GIB: u64 = 1024 * 1024 * 1024;
        let manager = HostingManager::new(64 * GIB);
        manager.configure_disk_budget(0.5, DEFAULT_MAX_HOSTING_DISK_BYTES);
        // Seed used = 400 MiB across two keys.
        manager.seed_disk_tracker_for_test([
            (make_contract_key(1), 200 * MIB),
            (make_contract_key(2), 200 * MIB),
        ]);
        // available small so disk_budget = 0.5*(400+0) = 200 MiB but the MIN
        // floor (128 MiB) is below that → 200 MiB installed, while used = 400 MiB.
        // The node is now OVER budget (400 > 200).
        manager.recompute_effective_budget(0);
        let budget = manager.disk_budget_bytes();
        assert!(
            manager.disk_usage_stats().unwrap().total_bytes > budget,
            "test precondition: node must be over budget (used {} > budget {budget})",
            manager.disk_usage_stats().unwrap().total_bytes
        );

        // Hard PUT gate rejects a shrinking write of key(1) to 100 MiB
        // (projected = 400 − 200 + 100 = 300 MiB > 200 MiB budget)...
        assert!(
            manager
                .admit_state_write(&make_contract_key(1), 100 * MIB)
                .is_err(),
            "hard gate would reject the shrink and stall convergence"
        );
        // ...but the growth-only UPDATE gate admits it (delta = 100 − 200 <= 0).
        assert!(
            manager
                .admit_state_update(&make_contract_key(1), 100 * MIB)
                .is_ok(),
            "shrinking UPDATE must admit even over budget (convergence safety)"
        );
        // A size-holding UPDATE (delta == 0) also admits over budget.
        assert!(
            manager
                .admit_state_update(&make_contract_key(1), 200 * MIB)
                .is_ok()
        );
        // Genuine growth of key(1) beyond its current size is still bounded.
        assert!(
            manager
                .admit_state_update(&make_contract_key(1), 300 * MIB)
                .is_err(),
            "growth over budget must still reject"
        );
    }
}

#[cfg(all(test, feature = "redb"))]
mod restore_code_hash_repair_tests {
    //! freenet/freenet-core#4978, the durable half.
    //!
    //! `StateStorage::store` persists whatever `key.code_hash()` it is handed
    //! into the hosting-metadata row (`storages/redb.rs`, `storages/sqlite.rs`),
    //! and `load_from_storage` rebuilds the `ContractKey` from it on restart.
    //! A pre-fix binary could put a WRONG hash there — local-mode UPDATE wrote
    //! the client's key verbatim, so `fdev update`'s all-zero placeholder
    //! landed in the row. Restoring that verbatim gives a hosting-cache key
    //! whose code half is zeros, and the bad row survives every subsequent
    //! restart. (`ContractStore::remove_contract` resolves the code hash from
    //! its own index, so eviction reclaims the real `.wasm` either way.)
    //!
    //! So the load path must prefer the contract store's instance->code row.
    //! These tests are the guard for that, and they need no WASM engine: the
    //! resolver is just the closure `load_from_storage` already takes.

    use freenet_stdlib::prelude::{CodeHash, ContractInstanceId, ContractKey, WrappedState};

    use super::HostingManager;
    use crate::contract::storages::Storage;
    use crate::wasm_runtime::StateStorage;

    const REAL_CODE_HASH: [u8; 32] = [0xAB; 32];

    async fn storage_with_row(dir: &tempfile::TempDir, key: ContractKey) -> Storage {
        let storage = Storage::new(dir.path()).await.expect("create storage");
        // Goes through the production write, so the test cannot drift from how
        // the row is actually produced.
        storage
            .store(key, WrappedState::new(vec![1u8; 8]))
            .await
            .expect("store state + hosting metadata");
        storage
    }

    fn instance() -> ContractInstanceId {
        ContractInstanceId::new([0x11; 32])
    }

    /// A row written by a pre-fix binary carries an all-zero code hash. The
    /// contract store knows the real one, so the load must use it.
    #[tokio::test]
    async fn load_prefers_the_contract_index_over_a_placeholder_row() {
        let dir = crate::util::tests::get_temp_dir();
        let placeholder = ContractKey::from_id_and_code(instance(), CodeHash::new([0u8; 32]));
        let storage = storage_with_row(&dir, placeholder).await;

        let manager = HostingManager::new(10_000_000);
        manager
            .load_from_storage(&storage, |id| {
                (*id == instance()).then(|| CodeHash::new(REAL_CODE_HASH))
            })
            .expect("load must succeed");

        let restored = manager
            .hosting_contract_keys()
            .into_iter()
            .find(|k| *k.id() == instance())
            .expect("the row must be restored");
        assert_eq!(
            restored.code_hash(),
            &CodeHash::new(REAL_CODE_HASH),
            "the persisted placeholder must be repaired from the contract index, \
             or the restored hosting-cache key keeps an all-zero code hash"
        );
    }

    /// The fallback must survive: an instance the contract store has no row for
    /// keeps the persisted hash rather than being dropped or zeroed.
    #[tokio::test]
    async fn load_falls_back_to_the_persisted_hash_when_unresolvable() {
        let dir = crate::util::tests::get_temp_dir();
        let persisted = ContractKey::from_id_and_code(instance(), CodeHash::new(REAL_CODE_HASH));
        let storage = storage_with_row(&dir, persisted).await;

        let manager = HostingManager::new(10_000_000);
        manager
            .load_from_storage(&storage, |_| None)
            .expect("load must succeed");

        let restored = manager
            .hosting_contract_keys()
            .into_iter()
            .find(|k| *k.id() == instance())
            .expect("the row must still be restored when nothing resolves it");
        assert_eq!(
            restored.code_hash(),
            &CodeHash::new(REAL_CODE_HASH),
            "an unresolvable instance must keep its persisted hash"
        );
    }

    #[tokio::test]
    async fn touch_mark_local_and_abandonment_persist_refreshed_last_access_ms() {
        let dir = crate::util::tests::get_temp_dir();
        let storage = crate::contract::storages::Storage::new(dir.path())
            .await
            .expect("open storage");
        let time = crate::util::time_source::SharedMockTimeSource::new();
        let manager =
            HostingManager::with_time_source(10_000_000, std::sync::Arc::new(time.clone()));
        manager.set_storage(storage.clone());

        let key = ContractKey::from_id_and_code(instance(), CodeHash::new(REAL_CODE_HASH));
        // Seed an old persisted timestamp (well past IDLE_CONTRACT_TTL) and reload it.
        let old_ms = 1_000u64;
        storage
            .store_hosting_metadata(
                &key,
                crate::contract::storages::HostingMetadata::new(
                    old_ms,
                    1,
                    256,
                    REAL_CODE_HASH,
                    false,
                ),
            )
            .expect("seed old metadata");
        manager
            .load_from_storage(&storage, |_| None)
            .expect("load persisted entry");

        // 1. Local-cache GET (`touch_hosting`) persists a fresh `last_access_ms`
        //    and sets `access_type = 0` (Get).
        manager.touch_hosting(&key);
        let after_touch = storage
            .get_hosting_metadata(&key)
            .expect("read after touch")
            .expect("row present");
        assert!(
            after_touch.last_access_ms > old_ms,
            "touch_hosting must persist refreshed last_access_ms"
        );
        assert_eq!(after_touch.access_type, 0);

        // 2. Re-seed an old timestamp, advance past METADATA_ACCESS_PERSIST_INTERVAL,
        //    and verify `mark_local_client_access` refreshes `last_access_ms` even
        //    on repeat calls after `local_client_access` is already true.
        manager.mark_local_client_access(&key);
        storage
            .store_hosting_metadata(
                &key,
                crate::contract::storages::HostingMetadata::new(
                    old_ms,
                    0,
                    256,
                    REAL_CODE_HASH,
                    true,
                ),
            )
            .expect("re-seed old metadata");
        time.advance_time(super::METADATA_ACCESS_PERSIST_INTERVAL);
        manager.mark_local_client_access(&key);
        let after_local = storage
            .get_hosting_metadata(&key)
            .expect("read after repeat mark_local_client_access")
            .expect("row present");
        assert!(
            after_local.last_access_ms > old_ms,
            "repeat mark_local_client_access after interval must refresh last_access_ms"
        );
        assert!(after_local.local_client_access);

        // 3. Re-subscription clears `abandoned_at`, and root-hosted local-client
        //    disconnect (no `active_subscriptions` row) records abandonment AND
        //    persists refreshed `last_access_ms`.
        let client_id = crate::client_events::ClientId::next();
        manager.add_client_subscription(key.id(), client_id);
        storage
            .store_hosting_metadata(
                &key,
                crate::contract::storages::HostingMetadata::new(
                    old_ms,
                    0,
                    256,
                    REAL_CODE_HASH,
                    true,
                ),
            )
            .expect("re-seed old metadata before disconnect");
        time.advance_time(std::time::Duration::from_secs(3600));
        let disconnect = manager.remove_client_from_all_subscriptions(client_id);
        assert_eq!(
            disconnect.affected_contracts,
            vec![key],
            "root-hosted contract without active_subscriptions must still resolve via hosting_cache"
        );
        let first_abandoned = manager
            .hosting_cache
            .read()
            .get(&key)
            .expect("still hosted")
            .abandoned_at;
        assert!(first_abandoned.is_some());
        let after_abandon = storage
            .get_hosting_metadata(&key)
            .expect("read after abandonment")
            .expect("row present");
        assert!(
            after_abandon.last_access_ms > old_ms,
            "abandonment must persist fresh last_access_ms"
        );

        // Re-subscribing via a downstream peer clears `abandoned_at`, so a later
        // departure stamps a fresh `abandoned_at` instead of reusing the old one.
        let peer =
            crate::ring::PeerKey::from(crate::transport::TransportPublicKey::from_bytes([9u8; 32]));
        let _ = manager.add_downstream_subscriber(&key, peer.clone());
        assert!(
            manager
                .hosting_cache
                .read()
                .get(&key)
                .expect("still hosted")
                .abandoned_at
                .is_none(),
            "re-subscription must clear abandoned_at"
        );
        time.advance_time(std::time::Duration::from_secs(7200));
        manager.remove_downstream_subscriber(&key, &peer);
        let second_abandoned = manager
            .hosting_cache
            .read()
            .get(&key)
            .expect("still hosted")
            .abandoned_at;
        assert!(
            second_abandoned > first_abandoned,
            "subsequent abandonment must stamp a fresh abandoned_at"
        );
    }

    #[test]
    fn offer_declined_and_eviction_observations_are_recorded() {
        use crate::ring::{AccessType, AdmissionPolicy, DemandOrigin, HostingCause, Location};

        let manager = HostingManager::new(100);
        let sub_key = ContractKey::from_id_and_code(
            ContractInstanceId::new([0xA1; 32]),
            CodeHash::new([0xB1; 32]),
        );
        let offer_key = ContractKey::from_id_and_code(
            ContractInstanceId::new([0xA2; 32]),
            CodeHash::new([0xB2; 32]),
        );

        let client_id = crate::client_events::ClientId::next();
        manager.add_client_subscription(sub_key.id(), client_id);
        let inserted = manager.record_contract_access_with_policy(
            sub_key,
            100,
            AccessType::Get,
            HostingCause::ClientGet,
            DemandOrigin::ClientGet,
            AdmissionPolicy::Unconditional,
            Some(Location::new(0.25)),
        );
        assert!(inserted.admitted);

        assert!(!manager.would_admit_offer(&offer_key, 100, 0, Some(Location::new(0.25))));
        let declined = manager.record_contract_access_with_policy(
            offer_key,
            100,
            AccessType::Get,
            HostingCause::TransitGet,
            DemandOrigin::TransitGet,
            AdmissionPolicy::Offer,
            Some(Location::new(0.25)),
        );
        assert!(!declined.admitted);
        assert!(manager.is_hosting_contract(&sub_key));
        assert!(!manager.is_hosting_contract(&offer_key));

        let snap = manager.observation_snapshot();
        assert_eq!(snap.offer_declined_total, 1);
        assert!(snap.recent_evictions.is_empty());

        // Now release subscription: an equal-size fresh transit offer must still
        // not thrash an already-read incumbent (unified marginal-value gate),
        // while an unconditional insert evicts the unsubscribed incumbent and
        // records an eviction observation with `ring_distance`.
        manager.remove_client_from_all_subscriptions(client_id);
        let declined_vs_read = manager.record_contract_access_with_policy(
            offer_key,
            100,
            AccessType::Get,
            HostingCause::TransitGet,
            DemandOrigin::TransitGet,
            AdmissionPolicy::Offer,
            Some(Location::new(0.25)),
        );
        assert!(!declined_vs_read.admitted);
        let admitted = manager.record_contract_access_with_policy(
            offer_key,
            100,
            AccessType::Get,
            HostingCause::ClientGet,
            DemandOrigin::ClientGet,
            AdmissionPolicy::Unconditional,
            Some(Location::new(0.25)),
        );
        assert!(admitted.admitted);
        let snap2 = manager.observation_snapshot();
        assert_eq!(snap2.recent_evictions.len(), 1);
        assert_eq!(snap2.recent_evictions[0].key_prefix, [0xA1; 4]);
        assert!(snap2.recent_evictions[0].ring_distance.is_some());
    }

    /// #6636: periodic unified sweeps record bounded eviction observations with
    /// populated `ring_distance` and the dominant binding `ResourceAxis` reason
    /// (`UpdateCpuMicrosPerSec` and `DiskBytes`) when `own_location` is supplied.
    #[test]
    fn sweep_evictions_record_observations_with_ring_distance() {
        use crate::ring::{AccessType, AdmissionPolicy, DemandOrigin, HostingCause, Location};

        let time = crate::util::time_source::SharedMockTimeSource::new();
        let manager =
            HostingManager::with_time_source(1_000_000, std::sync::Arc::new(time.clone()));
        let own_loc = Location::new(0.25);

        let cost_key = ContractKey::from_id_and_code(
            ContractInstanceId::new([0xC2; 32]),
            CodeHash::new([0xD2; 32]),
        );
        let budget_key = ContractKey::from_id_and_code(
            ContractInstanceId::new([0xC3; 32]),
            CodeHash::new([0xD3; 32]),
        );

        for (k, size) in [(cost_key, 100u64), (budget_key, 100u64)] {
            manager.record_contract_access_with_policy(
                k,
                size,
                AccessType::Put,
                HostingCause::TransitPut,
                DemandOrigin::TransitPut,
                AdmissionPolicy::Unconditional,
                Some(own_loc),
            );
        }

        // 1. CPU storm on `cost_key` above the 250k us/s ceiling triggers an
        //    UpdateCpuMicrosPerSec eviction.
        let cost_snapshot = super::cache::ContractCostSnapshot {
            total_cpu_us_per_sec: 400_000.0,
            per_contract_cpu: [(*cost_key.id(), 400_000.0)].into_iter().collect(),
            ..Default::default()
        };
        let sweep1 = manager.sweep_expired_hosting_unified(&cost_snapshot, Some(own_loc));
        assert!(sweep1.expired.iter().any(|(k, _)| *k == cost_key));

        // 2. Shrink disk state budget below `budget_key`'s size so the unified
        //    sweep evicts `budget_key` with dominant axis `DiskBytes`.
        manager.set_hosting_budget_for_test(50);
        let sweep2 = manager.sweep_expired_hosting_unified(
            &super::cache::ContractCostSnapshot::default(),
            Some(own_loc),
        );
        assert!(sweep2.expired.iter().any(|(k, _)| *k == budget_key));

        let snap = manager.observation_snapshot();
        assert_eq!(snap.recent_evictions.len(), 2);
        for obs in &snap.recent_evictions {
            assert!(
                obs.ring_distance.is_some(),
                "sweep eviction observation must carry ring_distance when own_location is known: {obs:?}"
            );
        }
        assert_eq!(
            snap.evictions_by_reason
                [super::observation::EvictionObservationReason::UpdateCpuMicrosPerSec.index()],
            1
        );
        assert_eq!(
            snap.evictions_by_reason
                [super::observation::EvictionObservationReason::DiskBytes.index()],
            1
        );
    }
}

/// A node whose hosted state is far above its budget, the shape of a desktop
/// peer upgrading from the 32 GiB to the 5 GiB default disk cap, must shed the
/// excess a pace step per sweep, never in one pass, lowest value first, and
/// keep its own subscriptions and its write path working throughout.
///
/// Scaled down (1 GiB cap, 4000 MiB restored) so it runs quickly; the pacing
/// arithmetic is the production one.
#[cfg(all(test, feature = "redb"))]
mod shrink_pacing_tests {
    use freenet_stdlib::prelude::{CodeHash, ContractInstanceId, ContractKey};

    use super::{
        AccessType, HostingCause, HostingManager, SHRINK_PACE_DIVISOR,
        SHRINK_PACE_MIN_FREE_DISK_BYTES, SHRINK_PACE_MIN_STEP_BYTES, STARTUP_SHRINK_GRACE,
        WRITE_ADMISSION_HEADROOM_BYTES, paced_state_budget, short_disk_state_budget,
        shrink_may_be_paced,
    };
    use crate::contract::storages::{HostingMetadata, Storage};

    const MIB: u64 = 1024 * 1024;
    const GIB: u64 = 1024 * MIB;
    const CONTRACT_BYTES: u64 = 10 * MIB;
    const CODE: [u8; 32] = [0xCD; 32];

    fn key(i: u32) -> ContractKey {
        let mut id = [0u8; 32];
        id[..4].copy_from_slice(&i.to_be_bytes());
        id[31] = 0x5A;
        ContractKey::from_id_and_code(ContractInstanceId::new(id), CodeHash::new(CODE))
    }

    fn held_bytes(manager: &HostingManager) -> u64 {
        manager
            .hosting_contract_keys()
            .iter()
            .map(|k| manager.hosting_contract_size(k))
            .sum()
    }

    /// A node restored with `count` contracts of [`CONTRACT_BYTES`] against a
    /// configured state and disk cap of `cap`, as a restart after the upgrade
    /// builds it: the cap from config, the hosted set from the persisted
    /// hosting metadata via the production `load_from_storage`.
    async fn restored_node(dir: &tempfile::TempDir, count: u32, cap: u64) -> HostingManager {
        restored_node_with_caps(dir, count, cap, cap).await
    }

    /// Storage holding `count` hosted contracts of [`CONTRACT_BYTES`], key `i`
    /// accessed `i` seconds ago, so a higher index ranks lower.
    async fn restored_storage(dir: &tempfile::TempDir, count: u32) -> Storage {
        let storage = Storage::new(dir.path()).await.expect("create storage");
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        for i in 0..count {
            // Distinct ages so recency differs across contracts.
            let meta =
                HostingMetadata::new(now_ms - u64::from(i) * 1000, 0, CONTRACT_BYTES, CODE, false);
            storage
                .store_hosting_metadata(&key(i), meta)
                .expect("store hosting metadata");
        }
        storage
    }

    /// As [`restored_node`], with the state cap (`max-hosting-storage`) and
    /// the disk cap (`max-hosting-disk`) set separately.
    async fn restored_node_with_caps(
        dir: &tempfile::TempDir,
        count: u32,
        state_cap: u64,
        disk_cap: u64,
    ) -> HostingManager {
        let storage = restored_storage(dir, count).await;
        let manager = HostingManager::new(state_cap);
        manager.configure_disk_budget(0.5, disk_cap);
        manager
            .load_from_storage(&storage, |_| Some(CodeHash::new(CODE)))
            .expect("load must succeed");
        // These tests check the pacing itself; the grace before it has its
        // own test.
        manager.end_startup_grace_for_test();
        manager
    }

    /// Recompute once with plenty of free disk and assert the installed budget
    /// is one pace step down from the restored bytes, not the target.
    fn assert_first_recompute_is_paced(manager: &HostingManager, target: u64, why: &str) {
        manager.seed_disk_tracker_for_test(
            manager
                .hosting_contract_keys()
                .into_iter()
                .map(|k| (k, CONTRACT_BYTES)),
        );
        let held = held_bytes(manager);
        let installed = manager
            .recompute_effective_budget(100 * GIB)
            .expect("seeded tracker");
        assert_eq!(
            installed,
            paced_state_budget(target, held, true),
            "{why}: the shrink must be paced (installed {installed}, target {target}, held {held})"
        );
        assert!(installed > target, "{why}: one step, not the whole excess");
    }

    /// `max-hosting-storage` alone binds: the disk budget (half of about
    /// 104 GiB) is far under a 1 TiB disk cap, so only the state cap makes
    /// this a cap-driven shrink.
    #[tokio::test]
    async fn a_shrink_driven_by_the_state_cap_alone_is_paced() {
        let dir = crate::util::tests::get_temp_dir();
        let manager = restored_node_with_caps(&dir, 400, GIB, 1024 * GIB).await;
        assert_first_recompute_is_paced(&manager, GIB, "state cap binds, disk cap does not");
    }

    /// `max-hosting-disk` alone binds: the state cap (1 TiB) is far above the
    /// disk-derived state ceiling, so only the disk cap makes this a
    /// cap-driven shrink.
    #[tokio::test]
    async fn a_shrink_driven_by_the_disk_cap_alone_is_paced() {
        let dir = crate::util::tests::get_temp_dir();
        let manager = restored_node_with_caps(&dir, 400, 1024 * GIB, GIB).await;
        assert_first_recompute_is_paced(&manager, GIB, "disk cap binds, state cap does not");
    }

    /// Both production loaders (redb and sqlite) must hold a restored set
    /// above its budget, or a write before the first sweep sheds the excess
    /// in one pass. The sqlite build does not run this module, so pin the call
    /// in both loader bodies from the source. The call is one helper that
    /// also records the hold and starts the grace, so the behavioural tests of
    /// the redb loader cover what the sqlite loader runs.
    #[test]
    fn both_loaders_hold_a_restored_set_above_its_budget() {
        let src = include_str!("hosting.rs");
        // Production code only: stop at this module, so the pin cannot match
        // its own literals below.
        let prod = &src[..src
            .find("mod shrink_pacing_tests {")
            .expect("this module is in hosting.rs")];
        let sig = "    pub fn load_from_storage<F>(";
        let async_sig = "    pub async fn load_from_storage<F>(";
        let call = "self.hold_restored_state(&mut cache);";
        let mut bodies = 0;
        for start in prod
            .match_indices(sig)
            .chain(prod.match_indices(async_sig))
            .map(|(i, _)| i)
        {
            let body = &prod[start..];
            let end = body
                .find("\n    }\n")
                .expect("a method body ends with a closing brace at method indent");
            let body = &body[..end];
            let called = body.lines().any(|l| l.trim_start().starts_with(call));
            assert!(
                called,
                "a load_from_storage body does not hold restored state:\n{body}"
            );
            bodies += 1;
        }
        assert_eq!(bodies, 2, "expected the redb and the sqlite loader");
    }

    /// At restart no subscription is live yet, and tier comes only from live
    /// subscriptions, so a shrink starting at once would rank the contracts
    /// the user was subscribed to as unsubscribed and shed them among the
    /// first. A restored set is kept whole for one subscription lease; the
    /// subscriptions re-register within it, and the shrink that follows keeps
    /// them.
    #[tokio::test]
    async fn a_restored_set_is_kept_whole_until_subscriptions_can_re_register() {
        let dir = crate::util::tests::get_temp_dir();
        let count = 400u32;
        let cap = GIB;
        let storage = restored_storage(&dir, count).await;
        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let manager = HostingManager::with_time_source(cap, std::sync::Arc::new(clock.clone()));
        manager.configure_disk_budget(0.5, cap);
        manager
            .load_from_storage(&storage, |_| Some(CodeHash::new(CODE)))
            .expect("load must succeed");
        manager.seed_disk_tracker_for_test(
            manager
                .hosting_contract_keys()
                .into_iter()
                .map(|k| (k, CONTRACT_BYTES)),
        );
        let restored = held_bytes(&manager);
        // The oldest contracts rank lowest: shed first without the grace.
        let subscribed: Vec<ContractKey> = (count - 20..count).map(key).collect();
        let tick = std::time::Duration::from_secs(60);
        let grace_ticks = STARTUP_SHRINK_GRACE.as_secs() / tick.as_secs();
        for t in 1..grace_ticks {
            clock.advance_time(tick);
            if t == 3 {
                // The user's client comes back a few minutes after restart.
                for k in &subscribed {
                    manager.add_client_subscription(k.id(), crate::client_events::ClientId::next());
                }
            }
            manager
                .recompute_effective_budget(100 * GIB)
                .expect("seeded tracker");
            manager.sweep_expired_hosting();
            assert_eq!(
                held_bytes(&manager),
                restored,
                "nothing may be shed within the grace (minute {t})"
            );
        }

        clock.advance_time(2 * tick);
        let mut sweeps = 0;
        while held_bytes(&manager) > cap {
            sweeps += 1;
            assert!(sweeps <= 120, "the shrink did not converge after the grace");
            let before = held_bytes(&manager);
            let installed = manager
                .recompute_effective_budget(100 * GIB)
                .expect("seeded tracker");
            assert!(installed < before, "after the grace the shrink proceeds");
            let held_before: std::collections::HashSet<ContractKey> =
                manager.hosting_contract_keys().into_iter().collect();
            manager.sweep_expired_hosting();
            let held_after: std::collections::HashSet<ContractKey> =
                manager.hosting_contract_keys().into_iter().collect();
            for gone in held_before.difference(&held_after) {
                manager.record_state_removed(gone);
            }
            let step = (before / SHRINK_PACE_DIVISOR).max(SHRINK_PACE_MIN_STEP_BYTES);
            assert!(
                before - held_bytes(&manager) <= step + CONTRACT_BYTES,
                "sweep {sweeps} shed more than one pace step"
            );
        }
        for k in &subscribed {
            assert!(
                manager.is_hosting_contract(k),
                "a subscription that re-registered within the grace must be kept"
            );
        }
    }

    /// A node restored on a mock clock, with the startup grace still running.
    async fn restored_node_on_clock(
        dir: &tempfile::TempDir,
        count: u32,
        state_cap: u64,
        disk_cap: u64,
    ) -> (
        HostingManager,
        crate::util::time_source::SharedMockTimeSource,
    ) {
        let storage = restored_storage(dir, count).await;
        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let manager =
            HostingManager::with_time_source(state_cap, std::sync::Arc::new(clock.clone()));
        manager.configure_disk_budget(0.5, disk_cap);
        manager
            .load_from_storage(&storage, |_| Some(CodeHash::new(CODE)))
            .expect("load must succeed");
        (manager, clock)
    }

    /// With no disk recompute (a sqlite build, or a tracker that never seeds)
    /// only the sweep ends the startup hold, and it too must wait out the
    /// grace before it sheds.
    #[tokio::test]
    async fn a_sweep_alone_keeps_a_restored_set_whole_during_the_grace() {
        let dir = crate::util::tests::get_temp_dir();
        let cap = GIB;
        let (manager, clock) = restored_node_on_clock(&dir, 400, cap, cap).await;
        let restored = held_bytes(&manager);
        let tick = std::time::Duration::from_secs(60);
        for t in 1..STARTUP_SHRINK_GRACE.as_secs() / tick.as_secs() {
            clock.advance_time(tick);
            manager.sweep_expired_hosting();
            assert_eq!(
                held_bytes(&manager),
                restored,
                "a sweep shed within the grace (minute {t})"
            );
        }
        clock.advance_time(2 * tick);
        manager.sweep_expired_hosting();
        let after = held_bytes(&manager);
        let step = (restored / SHRINK_PACE_DIVISOR).max(SHRINK_PACE_MIN_STEP_BYTES);
        assert!(
            after < restored,
            "after the grace the sweep paces the hold down"
        );
        assert!(
            restored - after <= step + CONTRACT_BYTES,
            "after the grace the sweep sheds one pace step, not the excess"
        );
    }

    /// The grace defers a paced shrink only. A node short of free disk is
    /// not paced, so the grace must not hold its excess either.
    #[tokio::test]
    async fn a_node_short_of_disk_sheds_during_the_grace() {
        let dir = crate::util::tests::get_temp_dir();
        let cap = GIB;
        let (manager, _clock) = restored_node_on_clock(&dir, 400, cap, cap).await;
        manager.seed_disk_tracker_for_test(
            manager
                .hosting_contract_keys()
                .into_iter()
                .map(|k| (k, CONTRACT_BYTES)),
        );
        let restored = held_bytes(&manager);
        let installed = manager
            .recompute_effective_budget(SHRINK_PACE_MIN_FREE_DISK_BYTES - 1)
            .expect("seeded tracker");
        assert_eq!(
            installed,
            short_disk_state_budget(cap, restored, SHRINK_PACE_MIN_FREE_DISK_BYTES - 1),
            "a disk-short node held its excess through the grace"
        );
        assert!(installed < restored);
        manager.sweep_expired_hosting();
        assert!(
            held_bytes(&manager) <= installed,
            "the disk's share goes at once"
        );
    }

    /// A set restored under its configured cap can still be above its state
    /// budget once code is subtracted from the disk cap. It gets the grace
    /// too: without it the first recompute starts shedding before any
    /// subscription has re-registered.
    #[tokio::test]
    async fn a_restored_set_under_its_cap_but_over_its_state_budget_gets_the_grace() {
        let dir = crate::util::tests::get_temp_dir();
        let count = 100u32;
        let cap = GIB;
        let (manager, clock) = restored_node_on_clock(&dir, count, cap, cap).await;
        let restored = held_bytes(&manager);
        assert!(
            restored <= cap,
            "the restored set is within the configured cap"
        );
        manager.seed_disk_tracker_for_test(
            manager
                .hosting_contract_keys()
                .into_iter()
                .map(|k| (k, CONTRACT_BYTES)),
        );
        // Code on disk lowers the state budget below what was restored.
        manager.record_wasm_write(200 * MIB);
        let tick = std::time::Duration::from_secs(60);
        for t in 1..STARTUP_SHRINK_GRACE.as_secs() / tick.as_secs() {
            clock.advance_time(tick);
            manager
                .recompute_effective_budget(100 * GIB)
                .expect("seeded tracker");
            manager.sweep_expired_hosting();
            assert_eq!(
                held_bytes(&manager),
                restored,
                "nothing may be shed within the grace (minute {t})"
            );
        }
        clock.advance_time(2 * tick);
        let installed = manager
            .recompute_effective_budget(100 * GIB)
            .expect("seeded tracker");
        assert!(installed < restored, "after the grace the shrink starts");
        manager.sweep_expired_hosting();
        assert!(held_bytes(&manager) < restored);
    }

    /// The pace step is computed from what is held, so a second recompute
    /// before any sweep installs the same budget, not a second step down.
    #[tokio::test]
    async fn a_recompute_without_a_sweep_does_not_step_twice() {
        let dir = crate::util::tests::get_temp_dir();
        let manager = restored_node(&dir, 400, GIB).await;
        manager.seed_disk_tracker_for_test(
            manager
                .hosting_contract_keys()
                .into_iter()
                .map(|k| (k, CONTRACT_BYTES)),
        );
        let first = manager.recompute_effective_budget(100 * GIB);
        let second = manager.recompute_effective_budget(100 * GIB);
        assert!(first.is_some());
        assert_eq!(first, second, "two recomputes with no sweep stepped twice");
    }

    #[test]
    fn paced_state_budget_steps_down_and_passes_through_when_not_paced() {
        // Nothing to shed: the target passes through.
        assert_eq!(paced_state_budget(5 * GIB, 4 * GIB, true), 5 * GIB);
        assert_eq!(paced_state_budget(5 * GIB, 5 * GIB, true), 5 * GIB);
        // 20 GiB held against 5 GiB: one step of 20/32 GiB.
        let held = 20 * GIB;
        assert_eq!(
            paced_state_budget(5 * GIB, held, true),
            held - held / SHRINK_PACE_DIVISOR
        );
        // Exactly where the proportional step meets the minimum step.
        let at_min = SHRINK_PACE_MIN_STEP_BYTES * SHRINK_PACE_DIVISOR;
        assert_eq!(
            paced_state_budget(MIB, at_min, true),
            at_min - SHRINK_PACE_MIN_STEP_BYTES
        );
        // A small excess goes by the minimum step, not approached forever.
        assert_eq!(
            paced_state_budget(GIB, GIB + MIB, true),
            GIB,
            "an excess under one minimum step goes in one sweep"
        );
        assert_eq!(paced_state_budget(GIB - 1, GIB, true), GIB - 1);
        assert_eq!(
            paced_state_budget(MIB, 2 * GIB, true),
            2 * GIB - SHRINK_PACE_MIN_STEP_BYTES
        );
        // Held below one minimum step with a zero target: no underflow.
        assert_eq!(paced_state_budget(0, 64 * MIB, true), 0);
        // Not paced: the target is installed as is.
        assert_eq!(paced_state_budget(5 * GIB, held, false), 5 * GIB);
    }

    #[test]
    fn short_disk_state_budget_sheds_the_shortfall_and_at_least_one_step() {
        let floor = SHRINK_PACE_MIN_FREE_DISK_BYTES;
        let held = 20 * GIB;
        // Just under the floor: one proportional step.
        assert_eq!(
            short_disk_state_budget(5 * GIB, held, floor - 1),
            held - held / SHRINK_PACE_DIVISOR
        );
        // A shortfall larger than the step: the shortfall.
        assert_eq!(short_disk_state_budget(5 * GIB, held, 0), held - floor);
        // Never below the target.
        assert_eq!(short_disk_state_budget(19 * GIB, held, 0), 19 * GIB);
        // Nothing to shed: the target passes through.
        assert_eq!(short_disk_state_budget(5 * GIB, 4 * GIB, 0), 5 * GIB);
        // Small held set: the minimum step, no underflow.
        assert_eq!(short_disk_state_budget(0, 64 * MIB, floor - 1), 0);
    }

    #[test]
    fn only_a_cap_driven_shrink_with_free_disk_is_paced() {
        assert!(shrink_may_be_paced(true, 100 * GIB));
        assert!(shrink_may_be_paced(true, SHRINK_PACE_MIN_FREE_DISK_BYTES));
        assert!(
            !shrink_may_be_paced(true, SHRINK_PACE_MIN_FREE_DISK_BYTES - 1),
            "a disk this full is freed at once even when a cap binds"
        );
        assert!(
            !shrink_may_be_paced(false, 100 * GIB),
            "a drop caused by free disk shrinking is never paced"
        );
    }

    #[tokio::test]
    async fn a_restored_set_within_the_cap_does_not_hold_the_budget() {
        let dir = crate::util::tests::get_temp_dir();
        let manager = restored_node(&dir, 50, GIB).await;
        assert_eq!(held_bytes(&manager), 50 * CONTRACT_BYTES);
        assert_eq!(manager.hosting_budget_bytes(), GIB);
    }

    /// Without a disk recompute (a sqlite build, where the tracker is never
    /// seeded, or a redb tracker whose seeding keeps failing) the startup hold
    /// must still end: the sweep paces the budget down to the configured cap.
    #[tokio::test]
    async fn the_startup_hold_ends_even_when_the_disk_budget_is_never_recomputed() {
        let dir = crate::util::tests::get_temp_dir();
        let cap = GIB;
        let manager = restored_node(&dir, 400, cap).await;
        assert!(manager.hosting_budget_bytes() > cap, "the hold is active");
        let mut sweeps = 0;
        while held_bytes(&manager) > cap {
            sweeps += 1;
            assert!(sweeps <= 120, "the hold never released");
            let before = held_bytes(&manager);
            manager.sweep_expired_hosting();
            let after = held_bytes(&manager);
            let step = (before / SHRINK_PACE_DIVISOR).max(SHRINK_PACE_MIN_STEP_BYTES);
            assert!(after < before, "sweep {sweeps} made no progress");
            assert!(
                before - after <= step + CONTRACT_BYTES,
                "sweep {sweeps} shed {} bytes, more than one pace step ({step})",
                before - after
            );
        }
        assert!(sweeps >= 5, "a 4x excess must be paced, took {sweeps}");
        manager.sweep_expired_hosting();
        assert_eq!(
            manager.hosting_budget_bytes(),
            cap,
            "once the excess is gone the configured budget is back"
        );
    }

    #[tokio::test]
    async fn an_upgraded_node_over_its_new_cap_sheds_gradually_and_keeps_subscriptions() {
        let dir = crate::util::tests::get_temp_dir();
        let count = 400u32;
        let cap = GIB;
        let manager = restored_node(&dir, count, cap).await;
        let restored = held_bytes(&manager);
        assert_eq!(restored, u64::from(count) * CONTRACT_BYTES);
        assert_eq!(
            manager.hosting_budget_bytes(),
            restored,
            "startup must hold the budget at the restored bytes until the first sweep paces it"
        );

        // A write before the first sweep must not trigger the bulk shed.
        let early = manager.record_contract_access(
            key(10_000),
            MIB,
            AccessType::Put,
            HostingCause::ClientPut,
        );
        assert!(
            early.evicted.len() <= 1,
            "a write before the first sweep evicted {} contracts at once",
            early.evicted.len()
        );

        // The user's own subscriptions: 20 contracts, 200 MiB, under the cap.
        let subscribed: Vec<ContractKey> = (0..20).map(|i| key(i * 20)).collect();
        for k in &subscribed {
            manager.add_client_subscription(k.id(), crate::client_events::ClientId::next());
        }

        manager.seed_disk_tracker_for_test(
            manager
                .hosting_contract_keys()
                .into_iter()
                .map(|k| (k, CONTRACT_BYTES)),
        );
        let available = 100 * GIB;
        let mut sweeps = 0;
        loop {
            let before = held_bytes(&manager);
            if before <= cap {
                break;
            }
            sweeps += 1;
            assert!(
                sweeps <= 120,
                "the shrink did not converge, still {before} bytes"
            );
            manager
                .recompute_effective_budget(available)
                .expect("seeded tracker");
            // Writes keep working mid-shrink: admission is against current
            // usage plus headroom, not the cap the node is still above.
            assert!(
                manager.admit_state_write(&key(20_000), MIB).is_ok(),
                "a fresh PUT must be admitted while the shrink is paced (sweep {sweeps})"
            );
            assert!(
                manager
                    .admit_state_write(&key(20_001), WRITE_ADMISSION_HEADROOM_BYTES + MIB)
                    .is_err(),
                "admission while shrinking is bounded by the headroom (sweep {sweeps})"
            );
            // New contract code too: a PUT or GET of a contract whose code is
            // not stored yet must not fail for the whole shrink.
            assert!(
                manager.admit_wasm_write(MIB).is_ok(),
                "a new code blob must be admitted while the shrink is paced (sweep {sweeps})"
            );
            assert!(
                manager
                    .admit_wasm_write(WRITE_ADMISSION_HEADROOM_BYTES + MIB)
                    .is_err(),
                "code admission while shrinking is bounded by the headroom (sweep {sweeps})"
            );
            let held_before: std::collections::HashSet<ContractKey> =
                manager.hosting_contract_keys().into_iter().collect();
            manager.sweep_expired_hosting();
            // Production reclaims an evicted contract's disk state, which the
            // disk tracker then stops counting; do the same here so the next
            // recompute sees what is actually still on disk.
            let held_after: std::collections::HashSet<ContractKey> =
                manager.hosting_contract_keys().into_iter().collect();
            for gone in held_before.difference(&held_after) {
                manager.record_state_removed(gone);
            }
            let after = held_bytes(&manager);
            let step = (before / SHRINK_PACE_DIVISOR).max(SHRINK_PACE_MIN_STEP_BYTES);
            assert!(
                before - after <= step + CONTRACT_BYTES,
                "sweep {sweeps} shed {} bytes, more than one pace step ({step})",
                before - after
            );
            assert!(after < before, "sweep {sweeps} made no progress");
            for k in &subscribed {
                assert!(
                    manager.is_hosting_contract(k),
                    "a locally subscribed contract was shed while unsubscribed ones remained"
                );
            }
        }
        assert!(
            sweeps >= 5,
            "a 4x excess must take several sweeps, took {sweeps}"
        );
        // Once the shrink is done the node sits at its cap, where it must
        // still take new writes (see the test below for why), and admission
        // must be back on the budget, not on usage from the shrink.
        let installed = manager
            .recompute_effective_budget(available)
            .expect("seeded tracker");
        assert_eq!(installed, cap, "the shrink is over: the cap is installed");
        assert!(
            manager
                .admit_state_write(&key(20_002), CONTRACT_BYTES)
                .is_ok(),
            "a node that finished its shrink must still admit a fresh PUT"
        );
        let room = (cap + WRITE_ADMISSION_HEADROOM_BYTES).saturating_sub(held_bytes(&manager));
        assert!(
            manager.admit_state_write(&key(20_003), room + 1).is_err(),
            "after the shrink admission is the budget plus headroom again"
        );
    }

    /// A node whose state has filled its budget must still take new writes,
    /// its own client's included, and shed lower-value copies for them.
    /// Without admission headroom the gate refused anything that would pass
    /// the budget and nothing evicted to make room, so every fresh PUT,
    /// growing UPDATE and new code blob failed once a cap bound.
    #[tokio::test]
    async fn a_node_full_to_its_cap_admits_a_write_and_sheds_an_unsubscribed_copy() {
        let dir = crate::util::tests::get_temp_dir();
        let cap = GIB;
        // 102 contracts of 10 MiB: 1020 MiB held, 4 MiB under the cap.
        let manager = restored_node(&dir, 102, cap).await;
        manager.seed_disk_tracker_for_test(
            manager
                .hosting_contract_keys()
                .into_iter()
                .map(|k| (k, CONTRACT_BYTES)),
        );
        let installed = manager
            .recompute_effective_budget(100 * GIB)
            .expect("seeded tracker");
        assert_eq!(installed, cap, "not shrinking: the cap is installed");
        let before: std::collections::HashSet<ContractKey> =
            manager.hosting_contract_keys().into_iter().collect();

        // The user's own PUT of a new contract, with new code.
        let mine = key(30_000);
        assert!(
            manager.admit_wasm_write(MIB).is_ok(),
            "new contract code must be admitted at the cap"
        );
        assert!(
            manager.admit_state_write(&mine, CONTRACT_BYTES).is_ok(),
            "a fresh PUT must be admitted at the cap"
        );
        assert!(
            manager
                .admit_state_write(&mine, 2 * WRITE_ADMISSION_HEADROOM_BYTES)
                .is_err(),
            "admission past the cap is bounded by the headroom"
        );
        // A growing UPDATE to a hosted contract shares the gate: growth
        // within the headroom lands, growth past it is refused. 16 MiB of
        // growth is past the 4 MiB left under the cap, so only the headroom
        // admits it.
        let hosted = *before.iter().next().expect("a hosted contract");
        assert!(
            manager
                .admit_state_update(&hosted, CONTRACT_BYTES + 16 * MIB)
                .is_ok(),
            "a growing UPDATE must be admitted at the cap"
        );
        assert!(
            manager
                .admit_state_update(&hosted, CONTRACT_BYTES + 2 * WRITE_ADMISSION_HEADROOM_BYTES)
                .is_err(),
            "UPDATE growth past the cap is bounded by the headroom"
        );
        manager.record_contract_access(
            mine,
            CONTRACT_BYTES,
            AccessType::Put,
            HostingCause::ClientPut,
        );
        manager.add_client_subscription(mine.id(), crate::client_events::ClientId::next());
        manager.record_state_write(&mine, CONTRACT_BYTES);
        manager.sweep_expired_hosting();

        assert!(
            manager.is_hosting_contract(&mine),
            "the user's own contract must be kept"
        );
        assert!(held_bytes(&manager) <= cap, "the cap still holds");
        let after: std::collections::HashSet<ContractKey> =
            manager.hosting_contract_keys().into_iter().collect();
        assert!(
            before.difference(&after).next().is_some(),
            "an unsubscribed copy must have been shed to make room"
        );
    }

    /// #5652: code blobs and the compile cache count against the disk budget
    /// at admission, so they must lower the eviction ceiling too. Here hosted
    /// state alone is under the disk budget while state + code + cache is far
    /// over it. An eviction ceiling that ignored code and cache would shed
    /// nothing and every new write would be refused for good.
    #[tokio::test]
    async fn code_and_cache_over_the_disk_budget_evict_state_until_writes_are_admitted() {
        let dir = crate::util::tests::get_temp_dir();
        let wasm = 100 * MIB;
        let cache = 200 * MIB;
        let manager =
            restored_node_with_caps(&dir, 50, 8 * GIB, super::DEFAULT_MAX_HOSTING_DISK_BYTES).await;
        manager.configure_disk_budget(0.25, super::DEFAULT_MAX_HOSTING_DISK_BYTES);

        let disk = tempfile::tempdir().expect("tempdir");
        let contracts_dir = disk.path().join("contracts");
        let cache_dir = disk.path().join("cache");
        for (parent, name, len) in [
            (&contracts_dir, "code.wasm", wasm),
            (&cache_dir, "code.cwasm", cache),
        ] {
            std::fs::create_dir_all(parent).expect("create dir");
            std::fs::File::create(parent.join(name))
                .and_then(|file| file.set_len(len))
                .expect("create file");
        }
        manager.configure_disk_tracker(super::HostingDiskPaths {
            contracts_dir,
            wasmtime_cache_dir: cache_dir,
            db_dir: disk.path().join("db"),
            webapp_cache_dir: disk.path().join("webapp"),
        });
        manager.seed_configured_disk_tracker_for_test(
            manager
                .hosting_contract_keys()
                .into_iter()
                .map(|k| (k, CONTRACT_BYTES)),
        );
        let stats = manager.disk_usage_stats().expect("seeded");
        assert_eq!(
            (
                stats.state_bytes,
                stats.wasm_bytes,
                stats.compile_cache_bytes
            ),
            (500 * MIB, wasm, cache)
        );

        // 25% of (800 MiB used + 1600 MiB free) is a 600 MiB disk budget:
        // above the 500 MiB of state, well below the 800 MiB in use.
        let available = 1600 * MIB;
        let installed = manager
            .recompute_effective_budget(available)
            .expect("seeded tracker");
        let new_key = key(50_000);
        assert!(
            manager.admit_state_write(&new_key, CONTRACT_BYTES).is_err(),
            "precondition: the node starts out refusing writes"
        );

        let before: std::collections::HashSet<ContractKey> =
            manager.hosting_contract_keys().into_iter().collect();
        manager.sweep_expired_hosting();
        let after: std::collections::HashSet<ContractKey> =
            manager.hosting_contract_keys().into_iter().collect();
        // Production reclaims an evicted contract's state, which the tracker
        // then stops counting and the mount gets back as free space.
        let mut freed = 0;
        for gone in before.difference(&after) {
            manager.record_state_removed(gone);
            freed += CONTRACT_BYTES;
        }
        assert!(held_bytes(&manager) <= installed);

        manager
            .recompute_effective_budget(available + freed)
            .expect("seeded tracker");
        assert!(
            manager.admit_state_write(&new_key, CONTRACT_BYTES).is_ok(),
            "a fresh PUT must be admitted once eviction has made room"
        );
        let kept = *after.iter().next().expect("some state is still hosted");
        assert!(
            manager
                .admit_state_update(&kept, CONTRACT_BYTES + MIB)
                .is_ok(),
            "a growing UPDATE must be admitted once eviction has made room"
        );
        assert_eq!(installed, 600 * MIB - wasm - cache);
    }

    /// #5652: a write can be refused while the total is still just under the
    /// admission ceiling and state is under its floor, so nothing is evicted.
    /// The refusal alone must then prune the compile cache.
    #[test]
    fn a_refused_write_prunes_the_compile_cache_below_the_admission_ceiling() {
        assert_refusal_prunes_the_compile_cache(|manager| {
            manager.admit_state_write(&key(2), 10 * MIB).is_ok()
        });
    }

    /// The same for a growing UPDATE, which has its own admission gate: a node
    /// that only receives updates must free the cache too (#4868).
    #[test]
    fn a_refused_growing_update_prunes_the_compile_cache_below_the_admission_ceiling() {
        assert_refusal_prunes_the_compile_cache(|manager| {
            manager.admit_state_update(&key(1), 20 * MIB).is_ok()
        });
    }

    /// `admit` attempts a 10 MiB write on a node holding a 10 MiB `key(1)`.
    fn assert_refusal_prunes_the_compile_cache(admit: impl Fn(&HostingManager) -> bool) {
        let disk = tempfile::tempdir().expect("tempdir");
        let contracts_dir = disk.path().join("contracts");
        let cache_dir = disk.path().join("cache");
        let modules_dir = cache_dir.join("modules").join("wasmtime-48.0.10");
        std::fs::create_dir_all(&contracts_dir).expect("create dir");
        std::fs::create_dir_all(&modules_dir).expect("create dir");
        let file = |path: std::path::PathBuf, len| {
            std::fs::File::create(path)
                .and_then(|file| file.set_len(len))
                .expect("create file");
        };
        file(contracts_dir.join("code.wasm"), 150 * MIB);
        for i in 0..10 {
            file(modules_dir.join(format!("mod-{i}")), 10 * MIB);
        }
        let manager = HostingManager::new(GIB);
        manager.configure_disk_budget(0.5, 200 * MIB);
        manager.configure_disk_tracker(super::HostingDiskPaths {
            contracts_dir,
            wasmtime_cache_dir: cache_dir,
            db_dir: disk.path().join("db"),
            webapp_cache_dir: disk.path().join("webapp"),
        });
        manager.seed_configured_disk_tracker_for_test([(key(1), 10 * MIB)]);
        let available = 100 * GIB;
        manager
            .recompute_effective_budget(available)
            .expect("seeded tracker");
        let later = std::time::SystemTime::now() + std::time::Duration::from_secs(24 * 3600);
        let prune = || manager.reclaim_compile_cache_before_budget_shrink_at(available, later);
        assert_eq!(
            prune().bytes_freed,
            0,
            "260 MiB is under the 264 MiB ceiling"
        );

        assert!(!admit(&manager));
        assert!(prune().bytes_freed > 0);
        assert!(admit(&manager));
    }

    /// Where `ContractStore` keeps the code of `key`.
    fn blob_path(contracts_dir: &std::path::Path, key: &ContractKey) -> std::path::PathBuf {
        contracts_dir
            .join(key.code_hash().encode())
            .with_extension("wasm")
    }

    /// A node past its startup grace with a 128 MiB disk budget. Each contract
    /// has 1 MiB of code of its own, except the `sharing` ones.
    struct CodeHeavy {
        contracts: u32,
        /// How many of `contracts`, counted from the first, have a client.
        subscribed: u32,
        /// How many of the next ones have a downstream subscriber.
        peer_subscribed: u32,
        /// Further contracts that share one code of `shared_code` bytes.
        sharing: u32,
        shared_code: u64,
        /// State of each contract without a client. The others have 1 KiB.
        state: u64,
        /// Code that no contract uses.
        orphaned: u64,
        /// Compiled modules, of 1 MiB each.
        compile_cache: u64,
        /// Whether they were used just now, so that none can be pruned.
        modules_in_use: bool,
        /// Free disk at the start. Under 1 GiB, admission is the budget itself.
        available: u64,
    }

    impl Default for CodeHeavy {
        fn default() -> Self {
            Self {
                contracts: 150,
                subscribed: 0,
                peer_subscribed: 0,
                sharing: 0,
                shared_code: 150 * MIB,
                state: 1024,
                orphaned: 0,
                compile_cache: 0,
                modules_in_use: false,
                available: 500 * MIB,
            }
        }
    }

    /// The downstream subscriber of `peer_subscribed` contracts.
    fn peer() -> crate::ring::PeerKey {
        crate::ring::PeerKey(crate::transport::TransportPublicKey::from_bytes([7; 32]))
    }

    struct CodeHeavyNode {
        manager: HostingManager,
        contracts_dir: std::path::PathBuf,
        available: u64,
        /// Contracts shed whose code is still on disk, oldest first.
        undeleted: Vec<ContractKey>,
        /// How many of `undeleted` stay there: their code is never deleted.
        stuck: usize,
        /// Delete shed code after the tick's disk walk instead of before it.
        /// Production does either, since deletion is asynchronous.
        deletes_late: bool,
        /// Subscriptions are renewed for every contract shed whose code is still
        /// on disk, and for these before their code can be deleted.
        comes_back: Option<Vec<ContractKey>>,
        /// Contracts from `store_small_contracts` so far.
        small_stored: u32,
        _dirs: (tempfile::TempDir, tempfile::TempDir),
    }

    impl CodeHeavy {
        async fn node(self) -> CodeHeavyNode {
            let total = self.contracts + self.sharing;
            let contract = |i: u32| {
                let mut code = [0xCD; 32];
                code[..4].copy_from_slice(&i.min(self.contracts).to_be_bytes());
                ContractKey::from_id_and_code(*key(i).id(), CodeHash::new(code))
            };
            let state = |i: u32| {
                if i < self.subscribed {
                    1024
                } else {
                    self.state
                }
            };
            let db = tempfile::tempdir().expect("tempdir");
            let storage = Storage::new(db.path()).await.expect("create storage");
            let disk = tempfile::tempdir().expect("tempdir");
            let contracts_dir = disk.path().join("contracts");
            let cache_dir = disk.path().join("cache");
            let modules_dir = cache_dir.join("modules").join("compiler");
            for dir in [&contracts_dir, &modules_dir] {
                std::fs::create_dir_all(dir).expect("create dir");
            }
            let file = |path: std::path::PathBuf, len| {
                std::fs::File::create(path)
                    .and_then(|file| file.set_len(len))
                    .expect("create file");
            };
            file(contracts_dir.join("orphan.wasm"), self.orphaned);
            let mut last_used = std::time::SystemTime::now();
            if !self.modules_in_use {
                last_used -= std::time::Duration::from_secs(3600);
            }
            for i in 0..self.compile_cache / MIB {
                let module = modules_dir.join(format!("module{i}"));
                file(module.clone(), MIB);
                std::fs::File::options()
                    .write(true)
                    .open(module)
                    .and_then(|file| file.set_modified(last_used))
                    .expect("set mtime");
            }
            for i in 0..total {
                let code = **contract(i).code_hash();
                storage
                    .store_hosting_metadata(
                        &contract(i),
                        HostingMetadata::new(0, 0, state(i), code, false),
                    )
                    .expect("store hosting metadata");
                let len = if i < self.contracts {
                    MIB
                } else {
                    self.shared_code
                };
                file(blob_path(&contracts_dir, &contract(i)), len);
            }
            let manager = HostingManager::new(GIB);
            manager.configure_disk_budget(0.5, 128 * MIB);
            manager
                .load_from_storage(&storage, |id| {
                    (0..total)
                        .map(contract)
                        .find(|key| key.id() == id)
                        .map(|key| *key.code_hash())
                })
                .expect("load must succeed");
            manager.configure_disk_tracker(super::HostingDiskPaths {
                contracts_dir: contracts_dir.clone(),
                wasmtime_cache_dir: cache_dir,
                db_dir: disk.path().join("db"),
                webapp_cache_dir: disk.path().join("webapp"),
            });
            manager
                .seed_configured_disk_tracker_for_test((0..total).map(|i| (contract(i), state(i))));
            for i in 0..self.subscribed {
                manager.add_client_subscription(
                    contract(i).id(),
                    crate::client_events::ClientId::next(),
                );
            }
            for i in self.subscribed..self.subscribed + self.peer_subscribed {
                manager.add_downstream_subscriber(&contract(i), peer());
            }
            manager.end_startup_grace_for_test();
            CodeHeavyNode {
                manager,
                contracts_dir,
                available: self.available,
                undeleted: Vec::new(),
                stuck: 0,
                deletes_late: false,
                comes_back: None,
                small_stored: 0,
                _dirs: (db, disk),
            }
        }
    }

    impl CodeHeavyNode {
        /// Attempt to store 1 MiB of new code, which needs 3 MiB of room with its
        /// assumed compiled size.
        fn admits(&self) -> bool {
            self.manager.admit_wasm_write(MIB).is_ok()
        }

        fn delete_shed_code(&mut self) {
            let stuck = self.stuck.min(self.undeleted.len());
            for gone in self.undeleted.split_off(stuck) {
                let hosted = self.manager.hosting_contract_keys();
                let blob = blob_path(&self.contracts_dir, &gone);
                // It may have been shed twice, or be hosted again.
                if let Ok(meta) = std::fs::metadata(&blob)
                    && !hosted.iter().any(|key| key.code_hash() == gone.code_hash())
                {
                    std::fs::remove_file(blob).expect("remove blob");
                    self.available += meta.len();
                }
            }
        }

        /// Host `count` new unsubscribed contracts, each with a code of 1 KiB.
        fn store_small_contracts(&mut self, count: u32) {
            for _ in 0..count {
                self.small_stored += 1;
                let mut code = [0xEF; 32];
                code[..4].copy_from_slice(&self.small_stored.to_be_bytes());
                let id = key(100_000 + self.small_stored);
                let contract = ContractKey::from_id_and_code(*id.id(), CodeHash::new(code));
                if self.manager.admit_wasm_write(1024).is_err() {
                    continue;
                }
                std::fs::File::create(blob_path(&self.contracts_dir, &contract))
                    .and_then(|file| file.set_len(1024))
                    .expect("create blob");
                self.host(&contract);
            }
        }

        fn subscribe_again(&mut self, contract: &ContractKey) {
            self.host(contract);
            self.manager.add_downstream_subscriber(contract, peer());
        }

        fn host(&mut self, contract: &ContractKey) {
            let evicted = self.manager.record_contract_access_with_policy(
                *contract,
                1024,
                super::AccessType::Get,
                super::HostingCause::SubOpGet,
                super::DemandOrigin::RepairSubOp,
                super::AdmissionPolicy::Unconditional,
                None,
            );
            self.manager.record_state_write(contract, 1024);
            for (gone, _) in evicted.evicted {
                self.manager.record_state_removed(&gone);
                self.undeleted.push(gone);
            }
        }

        /// Maintenance ticks in production order. Returns how many contracts
        /// they shed.
        fn run(&mut self, ticks: usize) -> usize {
            let mut total = 0;
            for _ in 0..ticks {
                let shed = self.manager.sweep_expired_hosting().expired;
                total += shed.len();
                for (gone, _) in &shed {
                    self.manager.record_state_removed(gone);
                    self.undeleted.push(*gone);
                    if self.comes_back.iter().flatten().any(|key| key == gone) {
                        self.subscribe_again(gone);
                    }
                }
                if !self.deletes_late {
                    self.delete_shed_code();
                }
                self.manager.refresh_disk_usage();
                self.available += self
                    .manager
                    .reclaim_compile_cache_before_budget_shrink(self.available)
                    .bytes_freed;
                self.manager
                    .recompute_effective_budget(self.available)
                    .expect("seeded tracker");
                self.delete_shed_code();
                if self.comes_back.is_some() {
                    for (gone, _) in &shed {
                        if blob_path(&self.contracts_dir, gone).exists() {
                            self.subscribe_again(gone);
                        }
                    }
                }
            }
            total
        }

        /// [`Self::run`] with writes before each tick: one of 1 MiB, and one
        /// that can never fit.
        fn run_with_writes(&mut self, ticks: usize) -> usize {
            (0..ticks)
                .map(|_| {
                    self.admits();
                    let _never_fits = self.manager.admit_wasm_write(GIB);
                    self.run(1)
                })
                .sum()
        }
    }

    /// The other side of that limit: shedding every unsubscribed contract makes
    /// just enough room, so it must happen.
    #[tokio::test]
    async fn contracts_are_shed_when_their_code_makes_just_enough_room() {
        for deletes_late in [false, true] {
            for (case, spec, all) in [
                (
                    "short free disk",
                    CodeHeavy {
                        subscribed: 124,
                        ..Default::default()
                    },
                    26,
                ),
                (
                    "ample free disk",
                    CodeHeavy {
                        contracts: 200,
                        subscribed: 188,
                        available: 100 * GIB,
                        ..Default::default()
                    },
                    12,
                ),
                (
                    "free disk that shedding itself makes ample",
                    CodeHeavy {
                        contracts: 200,
                        subscribed: 188,
                        available: GIB - 10 * MIB,
                        ..Default::default()
                    },
                    12,
                ),
            ] {
                let mut node = spec.node().await;
                node.deletes_late = deletes_late;
                assert_eq!(node.run_with_writes(60), all, "{case}");
                assert!(node.admits(), "{case}");
            }
        }
    }

    /// The state of contracts that would be shed goes with them, so it must not
    /// count as staying: 114 MiB of subscribed code leaves room for 3 MiB, but
    /// not beside the 14 MiB of state the other contracts hold now.
    #[tokio::test]
    async fn state_that_shedding_frees_counts_as_room() {
        let mut node = CodeHeavy {
            contracts: 134,
            subscribed: 114,
            state: 700 * 1024,
            ..Default::default()
        }
        .node()
        .await;
        assert!(node.run_with_writes(40) > 0);
        assert!(node.admits());
    }

    /// Writes are bounded from startup on, without evicting anything: before the
    /// first sweep.
    #[tokio::test]
    async fn writes_are_bounded_before_the_first_sweep() {
        // 150 MiB held, over the 128 MiB budget. With free disk the headroom is
        // measured from what is held.
        for (available, room) in [(500 * MIB, 0), (100 * GIB, WRITE_ADMISSION_HEADROOM_BYTES)] {
            let node = CodeHeavy::default().node().await;
            let manager = &node.manager;
            let new = key(9_999);
            assert!(
                manager.admit_state_write(&new, 100 * GIB).is_ok(),
                "control: no limit yet"
            );
            let budget = manager.hosting_cache.read().budget_bytes();
            manager.install_startup_write_gate(available);
            assert_eq!(
                manager.admit_state_write(&new, room.max(MIB)).is_ok(),
                room > 0
            );
            assert!(manager.admit_state_write(&new, room + MIB).is_err());
            assert_eq!(manager.hosting_cache.read().budget_bytes(), budget);
            assert_eq!(manager.hosting_contract_keys().len(), 150);
        }
    }

    /// While the node cannot tell how much disk it uses, it takes no copies it
    /// only passes on, but its own clients can still write.
    #[tokio::test]
    async fn transit_offers_are_declined_while_disk_use_is_unknown() {
        let dir = crate::util::tests::get_temp_dir();
        let manager = restored_node(&dir, 1, GIB).await;
        let new = key(9_999);
        manager.end_startup_grace_for_test();
        assert!(manager.would_admit_offer(&new, 1024, 0, None), "control");
        let paths = |name: &str| dir.path().join(name);
        manager.configure_disk_tracker(super::HostingDiskPaths {
            contracts_dir: paths("contracts"),
            wasmtime_cache_dir: paths("cache"),
            db_dir: paths("db"),
            webapp_cache_dir: paths("webapp"),
        });
        assert!(!manager.would_admit_offer(&new, 1024, 0, None));
        assert!(manager.would_admit_offer(&key(0), 1024, 0, None), "hosted");
        assert!(manager.admit_state_write(&new, 1024).is_ok());
        manager.seed_configured_disk_tracker_for_test([(key(0), CONTRACT_BYTES)]);
        assert!(manager.would_admit_offer(&new, 1024, 0, None));
    }

    /// Contracts with downstream subscribers are shed down to the budget too.
    /// They are no longer in use then, so that their files can be deleted.
    #[tokio::test]
    async fn subscribed_code_is_shed_to_fit_the_budget() {
        for available in [500 * MIB, 100 * GIB] {
            let mut node = CodeHeavy {
                contracts: 210,
                peer_subscribed: 210,
                available,
                ..Default::default()
            }
            .node()
            .await;
            node.run(1);
            // With free disk, the gate leaves headroom above what is held.
            assert_eq!(node.admits(), available > GIB, "precondition");
            assert!(node.run_with_writes(60) > 0);
            assert!(node.admits());
            let in_use = (0..210)
                .filter(|i| {
                    node.manager.has_client_subscriptions(key(*i).id())
                        || node.manager.has_downstream_subscribers(&key(*i))
                })
                .count();
            assert_eq!(in_use, node.manager.hosting_contract_keys().len());
            assert_eq!(node.run_with_writes(10), 0, "no more than needed");
        }
    }

    /// What this node's own clients subscribe to stays, and unsubscribed code goes
    /// before code that peers subscribe to.
    #[tokio::test]
    async fn code_that_peers_subscribe_to_is_shed_after_unsubscribed_and_never_own_code() {
        // Shedding all 26 unsubscribed contracts makes just enough room, but the
        // last batch of 3 may take peers' contracts too.
        for (subscribed, peer_subscribed, deletes_late, peers_shed) in [
            (40, 84, false, 0..=2),
            (40, 84, true, 0..=2),
            (60, 90, false, 25..=27),
        ] {
            let mut node = CodeHeavy {
                subscribed,
                peer_subscribed,
                ..Default::default()
            }
            .node()
            .await;
            node.deletes_late = deletes_late;
            assert!(node.run_with_writes(60) > 0);
            assert!(node.admits());
            let shed = |range: std::ops::Range<u32>| {
                range
                    .filter(|i| !node.manager.is_hosting_contract(&key(*i)))
                    .count()
            };
            assert_eq!(shed(0..subscribed), 0);
            let peers = subscribed..subscribed + peer_subscribed;
            assert!(
                peers_shed.contains(&shed(peers.clone())),
                "{subscribed} own, {peer_subscribed} peers, deletes late: {deletes_late}: \
                 {} shed",
                shed(peers)
            );
        }
    }

    /// Contracts that return as soon as they are evicted, as when their subscriber
    /// renews, do not stop the node from getting under its budget: neither if many
    /// share a code, nor if some return before the code is deleted.
    #[tokio::test]
    async fn writes_fit_although_evicted_contracts_return() {
        for (case, spec) in [
            (
                "a large shared code besides many others",
                CodeHeavy {
                    contracts: 77,
                    subscribed: 10,
                    peer_subscribed: 107,
                    sharing: 40,
                    shared_code: 60 * MIB,
                    ..Default::default()
                },
            ),
            (
                "code that is shared more than a batch is large",
                CodeHeavy {
                    contracts: 20,
                    subscribed: 20,
                    peer_subscribed: 200,
                    sharing: 200,
                    shared_code: 110 * MIB,
                    ..Default::default()
                },
            ),
        ] {
            let (own, first_shared) = (spec.subscribed, spec.contracts);
            for returns_at_once in [false, true] {
                if returns_at_once && spec.contracts == own {
                    continue; // Nothing else could be shed.
                }
                for deletes_late in [false, true] {
                    let mut node = CodeHeavy { ..spec }.node().await;
                    node.deletes_late = deletes_late;
                    // More than a batch, so that they could take up all of it.
                    let mut returning = node.manager.hosting_contract_keys();
                    returning.retain(|contract| {
                        returns_at_once
                            && (first_shared..first_shared + 10)
                                .any(|i| contract.id() == key(i).id())
                    });
                    node.comes_back = Some(returning);
                    node.run(1);
                    assert!(!node.admits(), "precondition: writes are refused");
                    let case = format!("{case}, {returns_at_once}, {deletes_late}");
                    assert!(
                        (0..60).any(|_| {
                            node.run_with_writes(1);
                            node.admits()
                        }),
                        "{case}"
                    );
                    for i in 0..own {
                        assert!(node.manager.is_hosting_contract(&key(i)), "{case}");
                    }
                }
            }
        }
    }

    /// A steady trickle of new contracts with little code does not take the place
    /// of the large codes that have to go.
    #[tokio::test]
    async fn large_codes_go_although_small_contracts_keep_arriving() {
        for (case, spec) in [
            (
                "subscribed large codes",
                CodeHeavy {
                    contracts: 126,
                    peer_subscribed: 126,
                    ..Default::default()
                },
            ),
            (
                "two unsubscribed contracts share a large code",
                CodeHeavy {
                    contracts: 26,
                    subscribed: 26,
                    sharing: 2,
                    shared_code: 100 * MIB,
                    ..Default::default()
                },
            ),
        ] {
            for small in [4, 40] {
                let own = spec.subscribed;
                let mut node = CodeHeavy { ..spec }.node().await;
                node.run(1);
                assert!(!node.admits(), "precondition: writes are refused, {case}");
                assert!(
                    (0..60).any(|_| {
                        node.store_small_contracts(small);
                        node.run_with_writes(1);
                        node.admits()
                    }),
                    "{case}, {small} small ones a minute"
                );
                assert!((0..own).all(|i| node.manager.is_hosting_contract(&key(i))));
            }
        }
    }

    /// Compiled modules in use cannot be pruned. The compile cache then stays
    /// over its floor, and code must be shed all the same.
    #[tokio::test]
    async fn code_is_shed_when_the_compile_cache_stays_over_its_floor() {
        for (contracts, compile_cache) in [(92, 35 * MIB), (60, 70 * MIB)] {
            for peer_subscribed in [0, contracts] {
                let mut node = CodeHeavy {
                    contracts,
                    peer_subscribed,
                    compile_cache,
                    modules_in_use: true,
                    ..Default::default()
                }
                .node()
                .await;
                node.run(1);
                assert!(!node.admits(), "precondition: writes are refused");
                assert!(node.run_with_writes(20) > 0);
                assert!(node.admits(), "{contracts} contracts");
            }
        }
    }

    /// Modules in use are pruned once the contracts that use them are gone, so they
    /// are no reason to keep contracts.
    #[tokio::test]
    async fn compiled_modules_in_use_do_not_keep_contracts() {
        let mut node = CodeHeavy {
            contracts: 30,
            compile_cache: 120 * MIB,
            modules_in_use: true,
            ..Default::default()
        }
        .node()
        .await;
        assert!(node.run(10) > 0);
    }

    /// Compiled modules that nothing uses are pruned before contracts go.
    #[tokio::test]
    async fn unused_compiled_modules_go_before_contracts() {
        let mut node = CodeHeavy {
            contracts: 79,
            compile_cache: 100 * MIB,
            ..Default::default()
        }
        .node()
        .await;
        assert_eq!(node.run_with_writes(10), 0);
        assert!(node.admits());
    }

    /// Charging code moves no limit: a node whose state, code and compiled
    /// modules fit its disk budget evicts nothing after an upgrade.
    #[tokio::test]
    async fn a_node_with_room_evicts_nothing_for_its_code() {
        for (available, contracts) in [(500 * MIB, 91), (100 * GIB, 95)] {
            for peer_subscribed in [0, contracts] {
                let mut node = CodeHeavy {
                    contracts,
                    peer_subscribed,
                    compile_cache: 32 * MIB,
                    available,
                    ..Default::default()
                }
                .node()
                .await;
                assert_eq!(node.run(10), 0, "{contracts} contracts");
            }
        }
    }

    /// A node that holds far more code than its budget loses at most a pace step
    /// of 128 MiB a minute, and nothing before subscriptions had time to
    /// re-register.
    #[tokio::test]
    async fn a_node_far_over_its_budget_sheds_code_gradually() {
        // The last budget is a share of the disk, not a configured cap.
        for (available, pct, cap) in [
            (500 * MIB, 0.5, 128 * MIB),
            (100 * GIB, 0.5, 128 * MIB),
            (100 * GIB, 0.00125, 100 * GIB),
        ] {
            let mut node = CodeHeavy {
                contracts: 600,
                available,
                ..Default::default()
            }
            .node()
            .await;
            node.manager.configure_disk_budget(pct, cap);
            *node.manager.startup_grace_until.lock() =
                Some(node.manager.time_source.now() + super::STARTUP_SHRINK_GRACE);
            assert_eq!(node.run(10), 0, "startup grace");
            node.manager.end_startup_grace_for_test();
            let mut shed = Vec::new();
            for _ in 0..10 {
                shed.push(node.run(1));
            }
            // With free disk short, a step is what the disk lacks of 1 GiB.
            if available > GIB {
                assert!(shed.iter().all(|&n| n <= 129), "{shed:?}");
            }
            let kept = node.manager.hosting_contract_keys().len();
            assert!((120..=129).contains(&kept), "{kept} kept, {shed:?}");
            assert!(node.admits());
        }
    }

    /// Admitting a contract does not cost this node's own clients theirs for its
    /// code: its client subscribes only after it is stored.
    #[tokio::test]
    async fn a_new_contract_does_not_displace_own_clients_contracts() {
        for (own, code) in [(128, MIB), (100, 28 * MIB), (100, 10 * MIB)] {
            let mut node = CodeHeavy {
                contracts: own,
                subscribed: own,
                available: 100 * GIB,
                ..Default::default()
            }
            .node()
            .await;
            node.run(2);
            assert!(node.manager.admit_new_code(code, true).is_ok());
            let new = key(9_999);
            std::fs::File::create(blob_path(&node.contracts_dir, &new))
                .and_then(|file| file.set_len(code))
                .expect("create blob");
            node.host(&new);
            node.manager
                .add_client_subscription(new.id(), crate::client_events::ClientId::next());
            node.run(5);
            assert!((0..own).all(|i| node.manager.is_hosting_contract(&key(i))));
            assert!(node.manager.is_hosting_contract(&new));
        }
    }

    /// Contracts without state or parameters go with the code they share.
    #[tokio::test]
    async fn empty_contracts_do_not_keep_code_that_has_to_go() {
        for state in [0, 1024] {
            let mut node = CodeHeavy {
                contracts: 36,
                subscribed: 26,
                peer_subscribed: 11, // The last of them shares the large code.
                sharing: 2,
                shared_code: 100 * MIB,
                state,
                ..Default::default()
            }
            .node()
            .await;
            assert_eq!(node.run(5), 2);
            assert!((0..36).all(|i| node.manager.is_hosting_contract(&key(i))));
            assert!(node.admits());
        }
    }

    /// The room kept for writes while free disk is short is made only after the
    /// startup grace.
    #[tokio::test]
    async fn the_write_reserve_waits_for_the_startup_grace() {
        let mut node = CodeHeavy {
            contracts: 10,
            state: 11 * MIB + 600 * 1024,
            ..Default::default()
        }
        .node()
        .await;
        *node.manager.startup_grace_until.lock() =
            Some(node.manager.time_source.now() + super::STARTUP_SHRINK_GRACE);
        assert_eq!(node.run(5), 0, "126 MiB fit the budget of 128 MiB");
        node.manager.end_startup_grace_for_test();
        assert_eq!(node.run(5), 1);
        assert!(node.admits());
    }

    /// Before the first budget recompute the ceiling is for state alone.
    #[tokio::test]
    async fn code_is_not_charged_before_the_first_recompute() {
        let mut node = CodeHeavy::default().node().await;
        node.manager.set_hosting_budget_for_test(10 * MIB);
        node.manager.refresh_disk_usage();
        assert_eq!(node.manager.hosting_cache.read().code_bytes(), 150 * MIB);
        assert!(node.manager.sweep_expired_hosting().expired.is_empty());
        node.run(2);
        assert!(node.manager.hosting_contract_keys().len() < 150, "control");
    }

    /// A contract declined for its code is remembered with that code's size.
    #[tokio::test]
    async fn a_declined_contract_has_no_room_until_its_code_fits() {
        let mut node = CodeHeavy {
            contracts: 100,
            peer_subscribed: 100,
            ..Default::default()
        }
        .node()
        .await;
        node.run(2);
        let (large, small) = (key(9_998), key(9_999));
        assert_eq!(node.manager.code_size(key(9_999).code_hash()), 0);
        node.manager.note_remote_host_declined(&large, 1, 30 * MIB);
        node.manager.note_remote_host_declined(&small, 1, 10 * MIB);
        assert!(!node.manager.has_room_for_remote_host(large.id()));
        assert!(node.manager.has_room_for_remote_host(small.id()));
        node.manager.configure_disk_budget(0.5, 256 * MIB);
        node.run(1);
        assert!(node.manager.has_room_for_remote_host(large.id()));
    }

    /// A dip in free disk of under three minutes costs no contract.
    #[tokio::test]
    async fn a_passing_disk_dip_sheds_no_code() {
        let mut node = CodeHeavy {
            contracts: 200,
            available: 100 * GIB,
            ..Default::default()
        }
        .node()
        .await;
        node.manager.configure_disk_budget(0.5, 256 * MIB);
        assert_eq!(node.run(3), 0);
        node.manager.configure_disk_budget(0.5, 128 * MIB);
        assert_eq!(node.run(2), 0);
        node.manager.configure_disk_budget(0.5, 256 * MIB);
        assert_eq!(node.run(3), 0);
        node.manager.configure_disk_budget(0.5, 128 * MIB);
        assert!(node.run(4) > 0);
    }

    /// This node's own clients' code stays even if it alone is over the budget.
    /// Writes are refused then.
    #[tokio::test]
    async fn own_code_over_the_budget_stays_and_keeps_writes_out() {
        for available in [500 * MIB, 100 * GIB] {
            let mut node = CodeHeavy {
                contracts: 220,
                subscribed: 200,
                available,
                ..Default::default()
            }
            .node()
            .await;
            node.run_with_writes(10);
            assert!((0..200).all(|i| node.manager.is_hosting_contract(&key(i))));
            assert!(!node.admits());
        }
    }

    /// Evicted code that has yet to be deleted must not evict more contracts,
    /// unless it stays for so long that it will never be deleted.
    #[tokio::test]
    async fn undeleted_code_costs_other_contracts_only_after_a_day() {
        let mut node = CodeHeavy::default().node().await;
        node.stuck = usize::MAX;
        let first = node.run(super::cache::UNHOSTED_CODE_MAX_SURVEYS as usize - 5);
        assert!((26..=27).contains(&first), "{first} shed");
        assert!(!node.admits());

        node.stuck = 5;
        let more = node.run(20);
        assert!((5..=6).contains(&more), "{more} shed");
        assert!(node.admits());
    }

    /// Contracts stay if evicting them all would not bring disk use under the
    /// write gate, and go if it would.
    #[tokio::test]
    async fn contracts_are_evicted_only_if_that_can_make_room() {
        // The last ones have 50 own contracts, or compiled modules of which 32 MiB
        // are never pruned.
        for (available, contracts, orphaned, subscribed, compile_cache, makes_room) in [
            (500 * MIB, 60, 140 * MIB, 0, 0, false),
            (500 * MIB, 60, 115 * MIB, 0, 0, false),
            (500 * MIB, 60, 108 * MIB, 0, 0, true),
            (100 * GIB, 100, 220 * MIB, 0, 0, false),
            (100 * GIB, 100, 170 * MIB, 0, 0, true),
            (500 * MIB, 100, 80 * MIB, 50, 0, false),
            (500 * MIB, 100, 70 * MIB, 50, 0, true),
            (500 * MIB, 60, 85 * MIB, 0, 32 * MIB, false),
            (500 * MIB, 60, 75 * MIB, 0, 60 * MIB, true),
        ] {
            for peer_subscribed in [0, contracts - subscribed] {
                let mut node = CodeHeavy {
                    contracts,
                    subscribed,
                    peer_subscribed,
                    orphaned,
                    compile_cache,
                    available,
                    ..Default::default()
                }
                .node()
                .await;
                let case = format!(
                    "{} MiB beside {contracts} contracts, {subscribed} own, {} modules",
                    orphaned / MIB,
                    compile_cache / MIB
                );
                assert_eq!(node.run_with_writes(60) > 0, makes_room, "{case}");
                assert_eq!(node.admits(), makes_room, "{case}");
            }
        }
    }

    /// A node that keeps its contracts although it is over its budget does not
    /// admit writes past the gate for it.
    #[tokio::test]
    async fn keeping_contracts_over_the_budget_does_not_raise_the_write_gate() {
        let mut node = CodeHeavy {
            contracts: 100,
            orphaned: 220 * MIB,
            available: 100 * GIB,
            ..Default::default()
        }
        .node()
        .await;
        for _ in 0..10 {
            node.store_small_contracts(40);
            node.run(1);
        }
        let gate = node
            .manager
            .write_admission_budget_bytes
            .load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!(gate, 128 * MIB + WRITE_ADMISSION_HEADROOM_BYTES);
        assert!(!node.admits());
        // The orphaned code goes, as at a restart: then there is room again.
        std::fs::remove_file(node.contracts_dir.join("orphan.wasm")).expect("remove");
        node.run(5);
        assert!(node.admits());
    }

    /// #4868: on a node held at its disk budget, contracts that keep growing
    /// must converge. Growth lands within the write headroom until the
    /// headroom is used up; the next growing UPDATE is refused and, being a
    /// relayed UPDATE, dropped. The repair is a full-state resync of the same
    /// size, which goes through the same gate. Once the maintenance tick has
    /// shed lower-value copies AND their deletion has reached the disk
    /// tracker, that repair must be admitted. Before the headroom (#6650) the
    /// gate sat at the budget and eviction held state at the budget, so the
    /// repair was refused at every tick and the copy stayed stale.
    ///
    /// Scope: this holds only while the mount has
    /// [`SHRINK_PACE_MIN_FREE_DISK_BYTES`] free. Below that the gate is the
    /// budget itself and a repair larger than the slack the sweep leaves is
    /// refused on every tick.
    ///
    /// Every state stays within `MAX_STATE_SIZE`, which the executor checks
    /// before this gate, so one contract cannot use the whole headroom: the
    /// refusal needs several contracts growing within one sweep interval.
    #[tokio::test]
    async fn a_refused_growth_heals_after_the_next_sweep_on_a_node_at_its_cap() {
        let dir = crate::util::tests::get_temp_dir();
        let cap = GIB;
        let available = 100 * GIB;
        let max_state = crate::wasm_runtime::MAX_STATE_SIZE as u64;
        // Each grown state is under the executor's size limit.
        let grown = max_state - 10 * MIB;
        // 102 contracts of 10 MiB: 1020 MiB held, 4 MiB under the cap.
        let manager = restored_node(&dir, 102, cap).await;
        manager.seed_disk_tracker_for_test(
            manager
                .hosting_contract_keys()
                .into_iter()
                .map(|k| (k, CONTRACT_BYTES)),
        );
        assert_eq!(
            manager.recompute_effective_budget(available),
            Some(cap),
            "not shrinking: the cap is installed"
        );

        // Mid-ranked contracts this node's client subscribes to, so the sweep
        // must shed unsubscribed copies rather than them (recency alone would
        // not keep a mid-ranked contract).
        let growing: Vec<ContractKey> = (50..55).map(key).collect();
        for k in &growing {
            assert!(manager.is_hosting_contract(k));
            manager.add_client_subscription(k.id(), crate::client_events::ClientId::next());
        }

        // What `Ring::commit_state_write` does after an admitted UPDATE.
        let commit = |k: &ContractKey, size: u64| {
            let generation = manager.bump_state_generation(k);
            manager.refresh_cache_after_write(k, generation, size);
            manager.record_state_write(k, size);
        };

        // Grow one contract after another until the gate refuses one: 4 MiB
        // of slack plus 64 MiB of headroom admits two growths of 30 MiB.
        let mut admitted = 0;
        let refused = growing
            .iter()
            .copied()
            .find(|k| {
                if manager.admit_state_update(k, grown).is_ok() {
                    commit(k, grown);
                    admitted += 1;
                    false
                } else {
                    true
                }
            })
            .expect("the gate must refuse growth once the headroom is used");
        assert_eq!(
            admitted, 2,
            "a node at its cap admits growth up to the write headroom"
        );
        assert_eq!(manager.refused_growth_counts().hosted, 1);
        let refused_before_heal = manager.refused_growth_counts().total;

        // The maintenance tick sheds copies to bring state back to the cap.
        let swept = manager.sweep_expired_hosting();
        assert!(
            !swept.expired.is_empty(),
            "the sweep must shed copies to bring state back to the cap"
        );
        for (evicted, _) in &swept.expired {
            assert!(
                !growing.contains(evicted),
                "a subscribed contract must be kept"
            );
        }
        manager
            .recompute_effective_budget(available)
            .expect("seeded tracker");
        // Reclamation runs on the executor after the sweep, so until it
        // completes the evicted bytes still count and a repair waits.
        assert!(
            manager.admit_state_update(&refused, grown).is_err(),
            "before the evicted bytes are deleted the repair is still refused"
        );
        let refused_before_heal = refused_before_heal + 1;

        // Reclamation deletes the evicted state.
        for (evicted, _) in &swept.expired {
            manager.record_state_removed(evicted);
        }

        // The repair: a full-state resync carrying the refused state.
        assert!(
            manager.admit_state_update(&refused, grown).is_ok(),
            "the heal for a refused growth must be admitted once eviction is reclaimed"
        );
        assert_eq!(
            manager.refused_growth_counts().total,
            refused_before_heal,
            "the admitted heal must not be counted as refused"
        );
        commit(&refused, grown);
        manager.sweep_expired_hosting();
        for k in &growing {
            assert!(manager.is_hosting_contract(k));
        }
        assert_eq!(manager.hosting_contract_size(&refused), grown);
        assert!(held_bytes(&manager) <= cap, "the cap still holds");
    }

    /// A refused growth is counted once in the total, and also in the hosted
    /// subset only when the contract is in the hosting cache. An admitted
    /// write (a shrink) is counted in neither (#4868).
    #[tokio::test]
    async fn refused_growth_counts_split_by_whether_the_contract_is_hosted() {
        let dir = crate::util::tests::get_temp_dir();
        let cap = GIB;
        let manager = restored_node(&dir, 2, cap).await;
        manager.seed_disk_tracker_for_test(
            manager
                .hosting_contract_keys()
                .into_iter()
                .map(|k| (k, CONTRACT_BYTES)),
        );
        manager
            .recompute_effective_budget(100 * GIB)
            .expect("seeded tracker");
        let hosted = manager.hosting_contract_keys()[0];
        let unhosted = key(40_000);
        assert!(!manager.is_hosting_contract(&unhosted));
        let too_big = cap + 2 * WRITE_ADMISSION_HEADROOM_BYTES;
        assert_eq!(manager.refused_growth_counts().total, 0);
        assert_eq!(manager.refused_growth_counts().hosted, 0);

        assert!(manager.admit_state_update(&hosted, too_big).is_err());
        assert_eq!(manager.refused_growth_counts().total, 1);
        assert_eq!(manager.refused_growth_counts().hosted, 1);

        assert!(manager.admit_state_update(&unhosted, too_big).is_err());
        assert_eq!(manager.refused_growth_counts().total, 2);
        assert_eq!(
            manager.refused_growth_counts().hosted,
            1,
            "an unhosted contract must not count as hosted"
        );

        assert!(
            manager
                .admit_state_update(&hosted, CONTRACT_BYTES / 2)
                .is_ok()
        );
        assert_eq!(
            manager.refused_growth_counts().total,
            2,
            "a shrink is not counted"
        );
        assert_eq!(manager.refused_growth_counts().hosted, 1);
    }

    /// A cap-driven shrink on a node whose free disk dips under the pacing
    /// floor sheds what the disk needs, not the whole excess: one low reading
    /// must not turn a paced shrink into a bulk shed. Admission is not
    /// relaxed while the disk is short.
    #[tokio::test]
    async fn a_node_short_of_free_disk_sheds_what_the_disk_needs() {
        let dir = crate::util::tests::get_temp_dir();
        let cap = GIB;
        let manager = restored_node(&dir, 400, cap).await;
        manager.seed_disk_tracker_for_test(
            manager
                .hosting_contract_keys()
                .into_iter()
                .map(|k| (k, CONTRACT_BYTES)),
        );
        let held = held_bytes(&manager);
        let installed = manager
            .recompute_effective_budget(SHRINK_PACE_MIN_FREE_DISK_BYTES - 1)
            .expect("seeded tracker");
        assert_eq!(
            installed,
            paced_state_budget(cap, held, true),
            "a dip just under the floor sheds one pace step, not the excess"
        );
        // A disk with nothing free sheds its whole 1 GiB shortfall at once.
        let installed = manager
            .recompute_effective_budget(0)
            .expect("seeded tracker");
        assert!(installed > cap, "still not the whole excess");
        assert!(
            held - installed >= SHRINK_PACE_MIN_FREE_DISK_BYTES,
            "a full disk sheds at least what it is short of"
        );
        assert!(
            manager.admit_state_write(&key(20_000), MIB).is_err(),
            "a full disk must not relax admission"
        );
        assert!(manager.admit_wasm_write(MIB).is_err(), "nor code admission");
        manager.sweep_expired_hosting();
        assert!(held_bytes(&manager) <= installed);
    }

    /// A budget that drops because free disk shrank (the percentage binds, not
    /// a configured cap) is shed at once, as before pacing existed, and does
    /// not relax admission: the disk is what is short.
    #[tokio::test]
    async fn a_drop_caused_by_free_disk_is_not_paced() {
        let dir = crate::util::tests::get_temp_dir();
        let cap = 100 * GIB;
        let manager = restored_node(&dir, 400, cap).await;
        manager.seed_disk_tracker_for_test(
            manager
                .hosting_contract_keys()
                .into_iter()
                .map(|k| (k, CONTRACT_BYTES)),
        );
        // 4000 MiB used, 2 GiB free: the disk budget is half of ~6 GiB, far
        // under the 100 GiB cap, and free disk is above the pacing floor.
        let installed = manager
            .recompute_effective_budget(2 * GIB)
            .expect("seeded tracker");
        let held = held_bytes(&manager);
        assert!(installed < held);
        assert!(
            held - installed > held / SHRINK_PACE_DIVISOR,
            "a free-disk drop must be installed whole, not one pace step"
        );
        assert!(
            manager.admit_state_write(&key(20_000), MIB).is_err(),
            "a free-disk drop is not paced, so admission is not measured from \
             current usage: the node is above its budget plus headroom"
        );
        manager.sweep_expired_hosting();
        assert!(held_bytes(&manager) <= installed);
    }

    #[test]
    fn paced_tier0_count_cap_converges_gradually_from_30k_to_8192() {
        let target = super::DEFAULT_MAX_TIER0_HOSTED_CONTRACTS;
        assert_eq!(target, 8_192);
        assert_eq!(super::paced_tier0_count_cap(target, target), target);
        assert_eq!(super::paced_tier0_count_cap(target, target - 1), target);
        // Small counts < SHRINK_PACE_DIVISOR must still step down by 1 via div_ceil.
        assert_eq!(super::paced_tier0_count_cap(0, 1), 0);
        assert_eq!(super::paced_tier0_count_cap(0, 31), 30);

        let mut cur = 30_000u64;
        let mut steps = 0u32;
        while cur > target {
            steps += 1;
            assert!(steps <= 100, "30k -> 8192 must converge cleanly");
            let next = super::paced_tier0_count_cap(target, cur);
            assert!(next < cur, "must make strict progress at step {steps}");
            assert!(next >= target, "must never undershoot target");
            assert!(
                cur - next <= cur.div_ceil(SHRINK_PACE_DIVISOR),
                "step {steps} shed too many contracts ({cur} -> {next})"
            );
            cur = next;
        }
        assert_eq!(cur, target);
        assert!(
            (35..=50).contains(&steps),
            "expected ~42 sweeps from 30k to 8192, took {steps}"
        );
    }

    /// A node restored from storage over its Tier-0 count bound holds its
    /// restored set during `STARTUP_SHRINK_GRACE` (tightening as subscriptions
    /// re-register so transit offers cannot backfill), then paces down
    /// gradually one `SHRINK_PACE_DIVISOR` step per sweep while keeping all
    /// subscribed contracts untouched.
    #[tokio::test]
    async fn restored_over_tier0_count_bound_waits_for_grace_then_paces_down() {
        let dir = crate::util::tests::get_temp_dir();
        let restored_total = 64u32;
        let target_cap = 16u64;
        let storage = restored_storage(&dir, restored_total).await;
        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let manager =
            HostingManager::with_time_source(100 * GIB, std::sync::Arc::new(clock.clone()));
        manager.configure_tier0_count_cap_for_test(target_cap, false);
        manager
            .load_from_storage(&storage, |_| Some(CodeHash::new(CODE)))
            .expect("load must succeed");

        assert_eq!(manager.hosting_cache_stats().contract_count, 64);
        assert_eq!(
            manager.hosting_cache_stats().tier0_count_cap,
            64,
            "load_from_storage must hold the restored count above target_cap"
        );

        // Oldest 8 contracts (indices 56..64) rank lowest; re-subscribe them
        // during the startup grace so they must survive the shrink.
        let subscribed: Vec<ContractKey> = (56..64).map(key).collect();
        let tick = std::time::Duration::from_secs(60);
        let grace_ticks = STARTUP_SHRINK_GRACE.as_secs() / tick.as_secs();
        for t in 1..grace_ticks {
            clock.advance_time(tick);
            if t == 3 {
                for k in &subscribed {
                    manager.add_client_subscription(k.id(), crate::client_events::ClientId::next());
                }
            }
            manager.sweep_expired_hosting();
            assert_eq!(
                manager.hosting_cache_stats().contract_count,
                64,
                "nothing may be shed during startup grace (minute {t})"
            );
            if t >= 3 {
                assert_eq!(
                    manager.hosting_cache_stats().tier0_count_cap,
                    56,
                    "installed Tier-0 cap must tighten as subscriptions re-register"
                );
            }
        }

        // Advance past startup grace: Tier-0 count must pace down from 56 to 16
        // across multiple sweeps, never shedding more than ceil(cur/32) per sweep.
        clock.advance_time(2 * tick);
        let mut sweeps = 0u32;
        let mut saw_positive_shadow_price = false;
        while manager.tier0_contract_count() > target_cap {
            sweeps += 1;
            assert!(sweeps <= 80, "Tier-0 paced shrink must converge");
            let before = manager.tier0_contract_count();
            let max_step = before.div_ceil(SHRINK_PACE_DIVISOR);
            clock.advance_time(tick);
            manager.sweep_expired_hosting();
            let after = manager.tier0_contract_count();
            assert!(
                after < before,
                "sweep {sweeps} must make progress ({before} -> {after})"
            );
            assert!(
                before - after <= max_step,
                "sweep {sweeps} shed {} > pace step {max_step}",
                before - after
            );
            if manager.unified_diagnostics().shadow_prices
                [super::ResourceAxis::Tier0ContractCount.index()]
                > 0.0
            {
                saw_positive_shadow_price = true;
            }
        }

        assert!(
            sweeps >= 15,
            "56 -> 16 must come down gradually across many sweeps, not one cliff (took {sweeps})"
        );
        assert!(
            saw_positive_shadow_price,
            "Tier0ContractCount shadow price must be positive during the shrink"
        );
        assert_eq!(manager.tier0_contract_count(), target_cap);
        assert_eq!(manager.hosting_cache_stats().tier0_count_cap, target_cap);
        assert_eq!(
            manager.hosting_cache_stats().contract_count,
            target_cap + subscribed.len() as u64,
            "all subscribed contracts must remain hosted alongside the Tier-0 cap"
        );
        for k in &subscribed {
            assert!(manager.is_hosting_contract(k));
        }

        let stats = manager.hosting_cache_stats();
        assert_eq!(stats.tier0_count_evictions_total, 40); // 56 - 16
        assert_eq!(stats.evictions_tier0_total, 40);
        assert_eq!(stats.evictions_tier1_total, 0);
        assert_eq!(stats.evictions_tier2_total, 0);
        assert_eq!(stats.subscribed_evictions_total, 0);

        // One more sweep at steady state resets shadow price to 0.0 and evicts nothing.
        clock.advance_time(tick);
        let settled = manager.sweep_expired_hosting();
        assert!(settled.expired.is_empty());
        assert_eq!(
            manager.unified_diagnostics().shadow_prices
                [super::ResourceAxis::Tier0ContractCount.index()],
            0.0
        );
    }

    /// When a large batch of subscribed contracts all lose their last subscriber
    /// at once (lease expiry or client disconnect), the newly-unsubscribed
    /// excess is held so a mid-minute write does not bulk-shed it, and
    /// subsequent sweeps pace it down gradually.
    #[test]
    fn mass_client_disconnect_over_tier0_bound_paces_down_gradually() {
        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let manager =
            HostingManager::with_time_source(100 * GIB, std::sync::Arc::new(clock.clone()));
        let target_cap = 10u64;
        manager.configure_tier0_count_cap_for_test(target_cap, false);

        let client = crate::client_events::ClientId::next();
        for i in 0..40u32 {
            let k = key(i);
            manager.add_client_subscription(k.id(), client);
            manager.record_contract_access(k, 1024, AccessType::Put, HostingCause::ClientPut);
        }
        assert_eq!(manager.hosting_cache_stats().contract_count, 40);
        assert_eq!(manager.tier0_contract_count(), 0);

        // Client disconnects: all 40 contracts become Tier 0 at once.
        let disconnected = manager.remove_client_from_all_subscriptions(client);
        assert_eq!(disconnected.affected_contracts.len(), 40);
        assert_eq!(manager.tier0_contract_count(), 40);
        assert_eq!(
            manager.hosting_cache_stats().tier0_count_cap,
            40,
            "mass disconnect must hold excess Tier-0 count until paced"
        );

        // A mid-minute write sheds at most 1 contract, never the entire excess of 30.
        manager.record_contract_access(key(999), 1024, AccessType::Put, HostingCause::ClientPut);
        assert_eq!(manager.tier0_contract_count(), 40);

        // Subsequent sweeps pace down gradually to target_cap.
        let mut sweeps = 0u32;
        while manager.tier0_contract_count() > target_cap {
            sweeps += 1;
            assert!(sweeps <= 60);
            let before = manager.tier0_contract_count();
            manager.sweep_expired_hosting();
            let after = manager.tier0_contract_count();
            assert!(before - after <= before.div_ceil(SHRINK_PACE_DIVISOR));
        }
        assert!(sweeps >= 15);
        assert_eq!(manager.tier0_contract_count(), target_cap);
    }

    /// When a large batch of downstream subscriber leases expire together in
    /// `expire_stale_downstream_subscribers`, the newly-unsubscribed excess is
    /// held immediately (before any mid-minute write can bulk-shed it) and
    /// subsequent sweeps pace it down gradually.
    #[test]
    fn mass_downstream_lease_expiry_over_tier0_bound_paces_down_gradually() {
        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let manager =
            HostingManager::with_time_source(100 * GIB, std::sync::Arc::new(clock.clone()));
        let target_cap = 10u64;
        manager.configure_tier0_count_cap_for_test(target_cap, false);

        let downstream_peer = crate::ring::interest::PeerKey(
            crate::transport::TransportKeypair::new().public().clone(),
        );
        for i in 0..40u32 {
            let k = key(i);
            manager.record_contract_access(k, 1024, AccessType::Put, HostingCause::ClientPut);
            let outcome = manager.add_downstream_subscriber(&k, downstream_peer.clone());
            assert_eq!(outcome, super::AddSubscriberOutcome::NewAdd);
        }
        assert_eq!(manager.hosting_cache_stats().contract_count, 40);
        assert_eq!(manager.tier0_contract_count(), 0);

        // Advance past SUBSCRIPTION_LEASE_DURATION so all 40 downstream leases expire at once.
        clock.advance_time(super::SUBSCRIPTION_LEASE_DURATION + std::time::Duration::from_secs(1));
        let expired = manager.expire_stale_downstream_subscribers();
        assert_eq!(expired.len(), 40);
        assert_eq!(manager.tier0_contract_count(), 40);
        assert_eq!(
            manager.hosting_cache_stats().tier0_count_cap,
            40,
            "mass downstream lease expiry must hold excess Tier-0 count until paced"
        );

        // A mid-minute write sheds at most 1 contract, never the entire excess of 30.
        manager.record_contract_access(key(999), 1024, AccessType::Put, HostingCause::ClientPut);
        assert_eq!(manager.tier0_contract_count(), 40);

        // Subsequent sweeps pace down gradually to target_cap.
        let mut sweeps = 0u32;
        while manager.tier0_contract_count() > target_cap {
            sweeps += 1;
            assert!(sweeps <= 60);
            let before = manager.tier0_contract_count();
            manager.sweep_expired_hosting();
            let after = manager.tier0_contract_count();
            assert!(after < before);
            assert!(before - after <= before.div_ceil(SHRINK_PACE_DIVISOR));
        }
        assert!(sweeps >= 15);
        assert_eq!(manager.tier0_contract_count(), target_cap);
    }

    /// During `STARTUP_SHRINK_GRACE` on a node restored above its Tier-0 count
    /// bound with aged `AccessType::Put` entries (`lambda < cold_start_rate`),
    /// passive transit `AdmissionPolicy::Offer`s for unhosted contracts must be
    /// declined by `should_decline_transit_offer_during_grace` (without the
    /// guard, `evaluate_offer` would admit them and displace restored contracts).
    /// Meanwhile refreshing an already-hosted key and `AdmissionPolicy::Unconditional`
    /// writes still succeed during grace, and once `STARTUP_SHRINK_GRACE` ends
    /// (even while still over `target_cap`), fresh `Offer`s resume displacing
    /// colder aged `AccessType::Put` incumbents.
    #[tokio::test]
    async fn passive_transit_offer_is_declined_during_startup_grace_on_over_bound_node() {
        let dir = crate::util::tests::get_temp_dir();
        let restored_total = 32u32;
        let target_cap = 16u64;
        // Seed aged `AccessType::Put` (access_type = 1) entries so every restored
        // incumbent has zero reads and positive idle age (`lambda < cold_start_rate`).
        // Without `should_decline_transit_offer_during_grace`, `evaluate_offer`
        // would admit a fresh transit Offer and evict one of these contracts.
        let storage = Storage::new(dir.path()).await.expect("create storage");
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        for i in 0..restored_total {
            let meta = HostingMetadata::new(
                now_ms - (3600 + u64::from(i)) * 1000,
                1, // AccessType::Put
                CONTRACT_BYTES,
                CODE,
                false,
            );
            storage
                .store_hosting_metadata(&key(i), meta)
                .expect("store hosting metadata");
        }

        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let manager =
            HostingManager::with_time_source(100 * GIB, std::sync::Arc::new(clock.clone()));
        manager.configure_tier0_count_cap_for_test(target_cap, false);
        manager
            .load_from_storage(&storage, |_| Some(CodeHash::new(CODE)))
            .expect("load must succeed");

        assert_eq!(manager.tier0_contract_count(), 32);
        assert_eq!(manager.hosting_cache_stats().tier0_count_cap, 32);

        // 1. During startup grace, unhosted Offer is declined despite beating aged Put incumbents.
        let transit_new = key(500);
        assert!(
            !manager.would_admit_offer(&transit_new, 1024, 0, None),
            "would_admit_offer must decline unhosted transit offers during startup grace while over Tier-0 bound"
        );
        let offer_res = manager.record_contract_access_with_policy(
            transit_new,
            1024,
            AccessType::Put,
            HostingCause::TransitPut,
            crate::ring::hosting::cache::DemandOrigin::TransitPut,
            super::AdmissionPolicy::Offer,
            None,
        );
        assert!(
            !offer_res.admitted,
            "record_contract_access_with_policy(Offer) must decline during startup grace"
        );
        assert!(offer_res.evicted.is_empty());
        assert!(!manager.is_hosting_contract(&transit_new));
        assert_eq!(manager.tier0_contract_count(), 32);
        assert_eq!(manager.offer_declined_total(), 1);

        // 2. Refreshing an already-hosted restored contract via Offer still succeeds without eviction.
        let existing = key(0);
        assert!(manager.would_admit_offer(&existing, 1024, 0, None));
        let refresh_res = manager.record_contract_access_with_policy(
            existing,
            1024,
            AccessType::Get,
            HostingCause::TransitGet,
            crate::ring::hosting::cache::DemandOrigin::TransitGet,
            super::AdmissionPolicy::Offer,
            None,
        );
        assert!(refresh_res.admitted);
        assert!(refresh_res.evicted.is_empty());
        assert_eq!(manager.offer_declined_total(), 1);

        // 3. An Unconditional write (ClientPut) during grace is still admitted
        //    and evicts at most 1 contract (never the whole excess of 16).
        let uncond_new = key(501);
        let uncond_res = manager.record_contract_access_with_policy(
            uncond_new,
            1024,
            AccessType::Put,
            HostingCause::ClientPut,
            crate::ring::hosting::cache::DemandOrigin::ClientPut,
            super::AdmissionPolicy::Unconditional,
            None,
        );
        assert!(uncond_res.admitted);
        assert_eq!(uncond_res.evicted.len(), 1);
        assert_eq!(manager.tier0_contract_count(), 32);

        // 4. Once STARTUP_SHRINK_GRACE ends while still over `target_cap`,
        //    a fresh Offer IS admitted and displaces an aged Put incumbent
        //    (proving `!in_startup_grace()` gates the grace-only guard and that
        //    the aged Put incumbents genuinely had `lambda < cold_start_rate`).
        clock.advance_time(STARTUP_SHRINK_GRACE + std::time::Duration::from_secs(1));
        assert!(
            manager.hosting_cache_stats().tier0_count_cap > target_cap,
            "still holding over target_cap before sweeps finish"
        );
        assert!(
            manager.would_admit_offer(&transit_new, 1024, 0, None),
            "after startup grace expires, fresh Offer must outscore aged restored Put incumbents"
        );
        let post_grace_res = manager.record_contract_access_with_policy(
            transit_new,
            1024,
            AccessType::Put,
            HostingCause::TransitPut,
            crate::ring::hosting::cache::DemandOrigin::TransitPut,
            super::AdmissionPolicy::Offer,
            None,
        );
        assert!(post_grace_res.admitted);
        assert_eq!(post_grace_res.evicted.len(), 1);
        assert!(manager.is_hosting_contract(&transit_new));

        // 5. Separately verify grace clamping when re-subscribing drops Tier-0 below target_cap.
        let dir2 = crate::util::tests::get_temp_dir();
        let storage2 = restored_storage(&dir2, restored_total).await;
        let clock2 = crate::util::time_source::SharedMockTimeSource::new();
        let manager2 =
            HostingManager::with_time_source(100 * GIB, std::sync::Arc::new(clock2.clone()));
        manager2.configure_tier0_count_cap_for_test(target_cap, false);
        manager2
            .load_from_storage(&storage2, |_| Some(CodeHash::new(CODE)))
            .expect("load must succeed");
        let client = crate::client_events::ClientId::next();
        for i in 0..20u32 {
            manager2.add_client_subscription(key(i).id(), client);
        }
        clock2.advance_time(std::time::Duration::from_secs(60));
        manager2.sweep_expired_hosting();
        assert_eq!(manager2.tier0_contract_count(), 12);
        assert_eq!(manager2.hosting_cache_stats().tier0_count_cap, target_cap);
        assert!(manager2.would_admit_offer(&transit_new, 1024, 0, None));

        // 6. Verify `installed.min(current_tier0)` on the grace branch: after
        //    tightening from 32 -> 24 during grace, single unsubscribes pushing
        //    `current_tier0` to 26 must NOT re-inflate `installed` back to 26
        //    on the next grace sweep.
        let dir3 = crate::util::tests::get_temp_dir();
        let storage3 = restored_storage(&dir3, restored_total).await;
        let clock3 = crate::util::time_source::SharedMockTimeSource::new();
        let manager3 =
            HostingManager::with_time_source(100 * GIB, std::sync::Arc::new(clock3.clone()));
        manager3.configure_tier0_count_cap_for_test(target_cap, false);
        manager3
            .load_from_storage(&storage3, |_| Some(CodeHash::new(CODE)))
            .expect("load must succeed");
        let peer3 = crate::ring::interest::PeerKey(
            crate::transport::TransportKeypair::new().public().clone(),
        );
        for i in 0..8u32 {
            manager3.add_downstream_subscriber(&key(i), peer3.clone());
        }
        clock3.advance_time(std::time::Duration::from_secs(60));
        manager3.sweep_expired_hosting();
        assert_eq!(manager3.hosting_cache_stats().tier0_count_cap, 24);
        assert!(manager3.remove_downstream_subscriber(&key(0), &peer3));
        assert!(manager3.remove_downstream_subscriber(&key(1), &peer3));
        assert_eq!(manager3.tier0_contract_count(), 26);
        clock3.advance_time(std::time::Duration::from_secs(60));
        manager3.sweep_expired_hosting();
        assert_eq!(
            manager3.hosting_cache_stats().tier0_count_cap,
            24,
            "grace-branch sweep must clamp by `installed` and never re-inflate after tightening"
        );
    }

    /// Single-contract unsubscribes (`remove_downstream_subscriber`,
    /// `remove_delegate_subscription`, and 1-contract batch disconnect / lease
    /// expiry) must NOT raise `tier0_count_cap` either immediately or on the
    /// following sweep, so remote subscribe/unsubscribe churn cannot inflate
    /// the cap past `target_cap`.
    #[test]
    fn single_unsubscribe_does_not_inflate_tier0_count_cap() {
        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let manager =
            HostingManager::with_time_source(100 * GIB, std::sync::Arc::new(clock.clone()));
        let target_cap = 10u64;
        manager.configure_tier0_count_cap_for_test(target_cap, false);

        // Fill to target_cap with Tier-0 contracts.
        for i in 0..10u32 {
            manager.record_contract_access(key(i), 1024, AccessType::Put, HostingCause::ClientPut);
        }
        assert_eq!(manager.tier0_contract_count(), 10);
        assert_eq!(manager.hosting_cache_stats().tier0_count_cap, target_cap);

        // Register 5 downstream-subscribed contracts BEFORE inserting so total
        // hosted climbs to 15 (10 Tier-0 + 5 Tier-1). Then unsubscribe each one
        // individually: Tier-0 count rises strictly above target_cap (11..=15)
        // while `tier0_count_cap` must stay pinned at target_cap.
        let peer = crate::ring::interest::PeerKey(
            crate::transport::TransportKeypair::new().public().clone(),
        );
        for i in 10..15u32 {
            let k = key(i);
            assert_eq!(
                manager.add_downstream_subscriber(&k, peer.clone()),
                super::AddSubscriberOutcome::NewAdd
            );
            manager.record_contract_access(k, 1024, AccessType::Put, HostingCause::ClientPut);
        }
        assert_eq!(manager.hosting_cache_stats().contract_count, 15);
        assert_eq!(manager.tier0_contract_count(), 10);

        for (step, i) in (10..15u32).enumerate() {
            let k = key(i);
            assert!(manager.remove_downstream_subscriber(&k, &peer));
            assert_eq!(
                manager.tier0_contract_count(),
                10 + step as u64 + 1,
                "unsubscribing must genuinely push Tier-0 count above target_cap"
            );
            assert_eq!(
                manager.hosting_cache_stats().tier0_count_cap,
                target_cap,
                "single downstream unsubscribe must not inflate tier0_count_cap"
            );
        }
        // The following sweep must NOT inflate `tier0_count_cap` up to 14; it
        // must keep `installed == target_cap` and shed the 5 excess copies.
        manager.sweep_expired_hosting();
        assert_eq!(manager.hosting_cache_stats().tier0_count_cap, target_cap);
        assert_eq!(manager.tier0_contract_count(), target_cap);

        // Single delegate unsubscribe pushing Tier-0 to 11 > 10 must also not inflate.
        let k_del = key(20);
        manager.add_delegate_subscription(&k_del);
        manager.record_contract_access(k_del, 1024, AccessType::Put, HostingCause::ClientPut);
        manager.remove_delegate_subscription(&k_del);
        assert_eq!(manager.tier0_contract_count(), 11);
        assert_eq!(
            manager.hosting_cache_stats().tier0_count_cap,
            target_cap,
            "single delegate unsubscribe must not inflate tier0_count_cap"
        );
        manager.sweep_expired_hosting();
        assert_eq!(manager.hosting_cache_stats().tier0_count_cap, target_cap);
        assert_eq!(manager.tier0_contract_count(), target_cap);

        // 1-contract batch client disconnect (`hosted_newly_unsubscribed == 1`)
        // must not inflate `tier0_count_cap`.
        let solo_client = crate::client_events::ClientId::next();
        let k_cli = key(21);
        manager.add_client_subscription(k_cli.id(), solo_client);
        manager.record_contract_access(k_cli, 1024, AccessType::Put, HostingCause::ClientPut);
        manager.remove_client_from_all_subscriptions(solo_client);
        assert_eq!(manager.tier0_contract_count(), 11);
        assert_eq!(manager.hosting_cache_stats().tier0_count_cap, target_cap);
        manager.sweep_expired_hosting();
        assert_eq!(manager.hosting_cache_stats().tier0_count_cap, target_cap);
        assert_eq!(manager.tier0_contract_count(), target_cap);

        // 1-contract batch downstream lease expiry (`hosted_newly_unsubscribed == 1`)
        // must not inflate `tier0_count_cap`.
        let k_exp = key(22);
        manager.add_downstream_subscriber(&k_exp, peer.clone());
        manager.record_contract_access(k_exp, 1024, AccessType::Put, HostingCause::ClientPut);
        clock.advance_time(super::SUBSCRIPTION_LEASE_DURATION + std::time::Duration::from_secs(1));
        assert_eq!(manager.expire_stale_downstream_subscribers().len(), 1);
        assert_eq!(manager.tier0_contract_count(), 11);
        assert_eq!(manager.hosting_cache_stats().tier0_count_cap, target_cap);
        manager.sweep_expired_hosting();
        assert_eq!(manager.hosting_cache_stats().tier0_count_cap, target_cap);
        assert_eq!(manager.tier0_contract_count(), target_cap);
    }

    /// #6745: a batch delegate release that drops more than one hosted
    /// contract into Tier 0 holds the ceiling once, like a client disconnect;
    /// a batch that drops only one does not (no inflation past the target).
    #[test]
    fn batch_delegate_release_holds_tier0_ceiling_only_for_multiple_contracts() {
        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let manager = HostingManager::with_time_source(100 * GIB, std::sync::Arc::new(clock));
        let target_cap = 4u64;
        let peer = crate::ring::interest::PeerKey(
            crate::transport::TransportKeypair::new().public().clone(),
        );

        let host_delegate_subscribed = |range: std::ops::Range<u32>| -> Vec<ContractKey> {
            manager.configure_tier0_count_cap_for_test(u64::MAX, false);
            let keys: Vec<_> = range.map(key).collect();
            for k in &keys {
                manager.add_delegate_subscription(k);
                manager.record_contract_access(*k, 1, AccessType::Put, HostingCause::ClientPut);
            }
            manager.configure_tier0_count_cap_for_test(target_cap, false);
            keys
        };

        // Pre-fill Tier 0 to `target_cap` so every non-hold assertion below runs
        // strictly above `target_cap` (where `hold_excess_tier0_count_locked`
        // would raise the cap if the `> 1`, `None => continue`, `contract_in_use`,
        // or `cache.contains` guards were missing).
        manager.configure_tier0_count_cap_for_test(target_cap, false);
        let pre_tier0: Vec<_> = (200..204u32).map(key).collect();
        for k in &pre_tier0 {
            manager.record_contract_access(*k, 1, AccessType::Put, HostingCause::ClientPut);
        }
        assert_eq!(manager.tier0_contract_count(), target_cap);

        // One contract above bound: no hold, entry removed, and abandonment is recorded.
        let one = host_delegate_subscribed(0..1);
        manager.remove_delegate_subscriptions(&one);
        assert!(!manager.client_subscriptions.contains_key(one[0].id()));
        assert_eq!(manager.tier0_contract_count(), target_cap + 1);
        assert_eq!(manager.hosting_cache_stats().tier0_count_cap, target_cap);
        assert!(
            manager
                .hosting_cache
                .read()
                .get(&one[0])
                .unwrap()
                .abandoned_at
                .is_some()
        );

        // Empty batch while above bound: a no-op.
        manager.remove_delegate_subscriptions(&[]);
        assert_eq!(manager.hosting_cache_stats().tier0_count_cap, target_cap);

        // Exact boundary (`hosted_newly_unsubscribed == 2`): raises the ceiling.
        let two = host_delegate_subscribed(2..4);
        let tier0_before_two = manager.tier0_contract_count();
        manager.remove_delegate_subscriptions(&two);
        assert_eq!(manager.tier0_contract_count(), tier0_before_two + 2);
        assert_eq!(
            manager.hosting_cache_stats().tier0_count_cap,
            tier0_before_two + 2
        );
        for k in &two {
            assert!(!manager.client_subscriptions.contains_key(k.id()));
            assert!(
                manager
                    .hosting_cache
                    .read()
                    .get(k)
                    .unwrap()
                    .abandoned_at
                    .is_some()
            );
        }

        // Many contracts: ceiling held at the new Tier-0 count, nothing shed
        // yet, and the sweep steps it down by one pace step, not to the target.
        let many = host_delegate_subscribed(10..30);
        manager.remove_delegate_subscriptions(&many);
        let tier0 = manager.tier0_contract_count();
        assert_eq!(tier0, tier0_before_two + 2 + 20);
        assert_eq!(manager.hosting_cache_stats().tier0_count_cap, tier0);
        assert!(many.iter().all(|k| !manager.contract_in_use(k)));
        assert!(
            many.iter()
                .all(|k| !manager.client_subscriptions.contains_key(k.id()))
        );
        manager.sweep_expired_hosting();
        let paced = super::paced_tier0_count_cap(target_cap, tier0);
        assert!(paced > target_cap);
        assert_eq!(manager.hosting_cache_stats().tier0_count_cap, paced);
        assert_eq!(manager.tier0_contract_count(), paced);

        // A contract another delegate still subscribes to is not unsubscribed,
        // so it is neither counted for the hold nor marked abandoned.
        let shared = host_delegate_subscribed(40..42);
        let tier0_before = manager.tier0_contract_count();
        assert!(tier0_before > target_cap);
        manager.add_delegate_subscription(&shared[0]);
        manager.remove_delegate_subscriptions(&shared);
        assert!(manager.contract_in_use(&shared[0]));
        assert!(!manager.contract_in_use(&shared[1]));
        assert!(
            manager
                .hosting_cache
                .read()
                .get(&shared[0])
                .unwrap()
                .abandoned_at
                .is_none()
        );
        assert!(
            manager
                .hosting_cache
                .read()
                .get(&shared[1])
                .unwrap()
                .abandoned_at
                .is_some()
        );
        assert_eq!(manager.hosting_cache_stats().tier0_count_cap, target_cap);
        assert_eq!(manager.tier0_contract_count(), tier0_before + 1);

        // A 2-key batch where one contract still has a downstream subscriber
        // (`became_empty == true` but `contract_in_use == true`): only 1 became
        // unsubscribed, so no hold and no abandonment on the downstream-backed key.
        let ds_pair = host_delegate_subscribed(50..52);
        assert_eq!(
            manager.add_downstream_subscriber(&ds_pair[0], peer),
            super::AddSubscriberOutcome::NewAdd
        );
        let tier0_before_ds = manager.tier0_contract_count();
        manager.remove_delegate_subscriptions(&ds_pair);
        assert!(manager.contract_in_use(&ds_pair[0]));
        assert!(!manager.contract_in_use(&ds_pair[1]));
        assert!(
            manager
                .hosting_cache
                .read()
                .get(&ds_pair[0])
                .unwrap()
                .abandoned_at
                .is_none()
        );
        assert!(
            manager
                .hosting_cache
                .read()
                .get(&ds_pair[1])
                .unwrap()
                .abandoned_at
                .is_some()
        );
        assert_eq!(manager.hosting_cache_stats().tier0_count_cap, target_cap);
        assert_eq!(manager.tier0_contract_count(), tier0_before_ds + 1);

        // A 2-key batch where one key is subscribed in `client_subscriptions`
        // but not hosted (`!cache.contains`): only 1 hosted contract became
        // unsubscribed, so no hold.
        let hosted_one = host_delegate_subscribed(60..61);
        let unhosted = key(61);
        manager.add_delegate_subscription(&unhosted);
        let tier0_before_uh = manager.tier0_contract_count();
        manager.remove_delegate_subscriptions(&[unhosted, hosted_one[0]]);
        assert!(!manager.contract_in_use(&unhosted));
        assert!(!manager.contract_in_use(&hosted_one[0]));
        assert_eq!(manager.hosting_cache_stats().tier0_count_cap, target_cap);
        assert_eq!(manager.tier0_contract_count(), tier0_before_uh + 1);

        // A hosted Tier-0 key with NO subscription entry is skipped (`None => continue`),
        // not counted alongside `shared[0]` (which actually becomes Tier 0 here).
        let hosted_no_sub = hosted_one[0];
        assert!(manager.is_hosting_contract(&hosted_no_sub));
        let tier0_before_ghost = manager.tier0_contract_count();
        manager.remove_delegate_subscriptions(&[hosted_no_sub, shared[0]]);
        assert!(!manager.contract_in_use(&shared[0]));
        assert!(
            manager
                .hosting_cache
                .read()
                .get(&shared[0])
                .unwrap()
                .abandoned_at
                .is_some()
        );
        assert_eq!(manager.tier0_contract_count(), tier0_before_ghost + 1);
        assert_eq!(manager.hosting_cache_stats().tier0_count_cap, target_cap);

        // Duplicate keys in one slice for a single-delegate contract count once,
        // not twice, so no hold.
        let dup = host_delegate_subscribed(70..71);
        let tier0_before_dup = manager.tier0_contract_count();
        manager.remove_delegate_subscriptions(&[dup[0], dup[0]]);
        assert!(!manager.contract_in_use(&dup[0]));
        assert_eq!(manager.tier0_contract_count(), tier0_before_dup + 1);
        assert_eq!(manager.hosting_cache_stats().tier0_count_cap, target_cap);

        // Co-resident WebSocket client + 1 delegate on `ws_pair[0]`: releasing
        // both leaves `ws_pair[0]` in use (not abandoned), counts only `ws_pair[1]`
        // (no hold), and a saturated follow-up delegate release is a strict no-op.
        let ws_pair = host_delegate_subscribed(72..74);
        let ws_client = crate::client_events::ClientId::next();
        manager.add_client_subscription(ws_pair[0].id(), ws_client);
        let tier0_before_ws = manager.tier0_contract_count();
        manager.remove_delegate_subscriptions(&ws_pair);
        assert!(manager.contract_in_use(&ws_pair[0]));
        assert!(manager.client_subscriptions.contains_key(ws_pair[0].id()));
        assert!(!manager.client_subscriptions.contains_key(ws_pair[1].id()));
        assert!(
            manager
                .hosting_cache
                .read()
                .get(&ws_pair[0])
                .unwrap()
                .abandoned_at
                .is_none()
        );
        assert!(!manager.contract_in_use(&ws_pair[1]));
        assert_eq!(manager.tier0_contract_count(), tier0_before_ws + 1);
        assert_eq!(manager.hosting_cache_stats().tier0_count_cap, target_cap);
        // Bypass the pre-check by pairing WS-only `ws_pair[0]` (`delegates == 0`)
        // with a live 1-delegate contract so the inner `Some(_) => continue` arm
        // runs directly without underflow or double-counting.
        let extra = host_delegate_subscribed(74..75);
        manager.remove_delegate_subscriptions(&[ws_pair[0], extra[0]]);
        assert!(manager.contract_in_use(&ws_pair[0]));
        assert!(manager.client_subscriptions.contains_key(ws_pair[0].id()));
        assert!(!manager.contract_in_use(&extra[0]));
        assert!(!manager.client_subscriptions.contains_key(extra[0].id()));
        assert_eq!(manager.tier0_contract_count(), tier0_before_ws + 2);
        assert_eq!(manager.hosting_cache_stats().tier0_count_cap, target_cap);
    }

    /// Runtime batch subscription drops that push Tier-0 count past
    /// `MAX_RUNTIME_TIER0_HOLD_CAP` (16,384 = `MAX_CACHED_INTEREST_HASHES_PER_PEER`)
    /// must clamp the temporary hold at 16,384, and the following sweep must
    /// step DOWN from 16,384 rather than jumping back up to the raw Tier-0 count.
    /// Conversely, if a startup restore already held a larger cap (> 16,384),
    /// a runtime batch drop must not shrink that startup hold prematurely.
    #[test]
    fn runtime_batch_hold_clamps_at_digest_limit_and_sweep_never_raises_cap() {
        let clock = crate::util::time_source::SharedMockTimeSource::new();
        let manager =
            HostingManager::with_time_source(100 * GIB, std::sync::Arc::new(clock.clone()));
        // Lift resident memory ceiling so only `Tier0ContractCount` binds on 16,500 tiny contracts.
        manager.recompute_resident_overhead_budget(64 * GIB);
        let target_cap = super::DEFAULT_MAX_TIER0_HOSTED_CONTRACTS;
        assert_eq!(target_cap, 8_192);
        let max_hold = super::MAX_RUNTIME_TIER0_HOLD_CAP;
        assert_eq!(max_hold, 16_384);

        let total = 16_500u32;
        let client = crate::client_events::ClientId::next();
        // Lift cap during setup so inserting 16,500 subscribed entries takes O(1)
        // per insert in debug builds, then install the real target_cap (8,192)
        // before triggering the mass client disconnect.
        manager.configure_tier0_count_cap_for_test(u64::MAX, false);
        for i in 0..total {
            let k = key(i);
            manager.add_client_subscription(k.id(), client);
            manager.record_contract_access(k, 1, AccessType::Put, HostingCause::ClientPut);
        }
        manager.configure_tier0_count_cap_for_test(target_cap, false);
        assert_eq!(manager.tier0_contract_count(), 0);
        assert_eq!(manager.hosting_cache_stats().tier0_count_cap, target_cap);

        // Mass disconnect drops all 16,500 contracts into Tier 0 at once:
        // runtime hold must clamp at 16,384 (not 16,500).
        manager.remove_client_from_all_subscriptions(client);
        assert_eq!(manager.tier0_contract_count(), u64::from(total));
        assert_eq!(
            manager.hosting_cache_stats().tier0_count_cap,
            max_hold,
            "runtime batch drop must clamp temporary Tier-0 hold at MAX_RUNTIME_TIER0_HOLD_CAP"
        );

        // Next sweep must pace DOWN from 16,384 (16384 - ceil(16384/32) = 15872),
        // never jumping back up toward 16,500.
        let expected_after_first_sweep = super::paced_tier0_count_cap(target_cap, max_hold);
        assert_eq!(expected_after_first_sweep, 15_872);
        manager.sweep_expired_hosting();
        assert_eq!(
            manager.hosting_cache_stats().tier0_count_cap,
            expected_after_first_sweep,
            "pace_tier0_count_cap must never raise installed cap above MAX_RUNTIME_TIER0_HOLD_CAP"
        );
        assert_eq!(manager.tier0_contract_count(), expected_after_first_sweep);

        // Verify a runtime batch drop does NOT lower an already-higher startup
        // hold (> 16,384) even when `cache.len() > installed` (non-vacuous:
        // forces `hold_excess_tier0_count_locked` past its `len <= installed`
        // guard so only `if capped > installed` preserves `16_450`).
        let c2 = crate::client_events::ClientId::next();
        manager.configure_tier0_count_cap_for_test(u64::MAX, false);
        // Add 600 more subscribed contracts so total = 15,872 + 600 = 16,472 > 16,450.
        for i in total..(total + 600) {
            let k = key(i);
            manager.add_client_subscription(k.id(), c2);
            manager.record_contract_access(k, 1, AccessType::Put, HostingCause::ClientPut);
        }
        manager.configure_tier0_count_cap_for_test(target_cap, false);
        manager.hosting_cache.write().set_tier0_count_cap(16_450);
        assert!(manager.hosting_cache_stats().contract_count > 16_450);
        manager.remove_client_from_all_subscriptions(c2);
        assert_eq!(
            manager.hosting_cache_stats().tier0_count_cap,
            16_450,
            "runtime batch drop must never shrink an existing higher startup hold when cache.len() > installed"
        );
    }
    /// When a client leaves, by unsubscribing or by its contract's eviction,
    /// its requests in flight lose their say: they neither establish nor remove
    /// what it subscribes to next, even while another subscriber keeps the
    /// contract's entry alive.
    #[test]
    fn requests_of_a_client_that_left_do_not_affect_its_next_subscription() {
        for evicted in [false, true] {
            let manager = HostingManager::new(10_000_000);
            let key = key(778);
            let id = key.id();
            let client = crate::client_events::ClientId::next();
            manager.add_delegate_subscription(&key);
            let old = manager.add_client_subscription(id, client).attempt.unwrap();
            if evicted {
                manager.teardown_evicted_in_use_contract(&key);
            } else {
                manager.remove_client_from_contract(id, client);
            }
            assert!(!manager.is_client_subscription_tentative(id, client));

            let new = manager.add_client_subscription(id, client).attempt.unwrap();
            manager.establish_client_subscription(id, client, old);
            assert!(manager.is_client_subscription_tentative(id, client));
            assert!(!manager.abandon_subscribe_attempt(id, client, old));
            assert!(manager.abandon_subscribe_attempt(id, client, new));
        }
    }

    #[test]
    fn concurrent_subscription_transitions_keep_tier0_was_subscribed_in_sync() {
        let manager = HostingManager::new(10_000_000);
        let key = key(777);
        assert!(
            manager
                .record_contract_access(key, 100, AccessType::Get, HostingCause::TransitGet)
                .admitted
        );

        let client_id = crate::client_events::ClientId::next();
        let peer = crate::ring::interest::PeerKey(
            crate::transport::TransportKeypair::new().public().clone(),
        );

        std::thread::scope(|s| {
            let m = &manager;
            s.spawn(move || {
                for _ in 0..300 {
                    m.add_client_subscription(key.id(), client_id);
                    let _ = m.remove_client_from_contract(key.id(), client_id);
                }
            });
            s.spawn(move || {
                for _ in 0..300 {
                    m.add_delegate_subscription(&key);
                    m.remove_delegate_subscription(&key);
                }
            });
            s.spawn(move || {
                for _ in 0..300 {
                    let _ = m.add_downstream_subscriber_if_hosted(&key, peer.clone());
                    let _ = m.remove_downstream_subscriber(&key, &peer);
                }
            });
            s.spawn(move || {
                for _ in 0..400 {
                    let cache = m.hosting_cache.read();
                    let in_use = m.contract_in_use(&key);
                    let was_sub = cache
                        .get(&key)
                        .expect("contract remains hosted")
                        .tier0_was_subscribed;
                    assert_eq!(
                        was_sub, in_use,
                        "tier0_was_subscribed ({was_sub}) diverged from contract_in_use ({in_use})"
                    );
                }
            });
        });

        let cache = manager.hosting_cache.read();
        let in_use = manager.contract_in_use(&key);
        let entry = cache.get(&key).expect("contract remains hosted");
        assert_eq!(entry.tier0_was_subscribed, in_use);
        assert!(!in_use);
    }
}
