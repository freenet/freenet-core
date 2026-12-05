//! Unified hosting cache for contract state caching.
//!
//! This module implements a byte-budget aware, **demand-ordered** ("fuel
//! gauge") cache with TTL protection for hosted contracts. It unifies the
//! previously separate `SeedingCache` (now called hosting cache) and
//! `GetSubscriptionCache` into a single source of truth for which contracts a
//! peer is hosting.
//!
//! # Design Principles
//!
//! 1. **Single source of truth**: All hosted contracts are tracked in one cache
//! 2. **Subscriber-primary eviction** (freenet/freenet-core#4642, subscriber-
//!    primary rework): when over budget the eviction victim is chosen by
//!    ascending `(local_subscription_count, downstream_subscriber_count,
//!    recency_seq, key_bytes)` — the FEWEST-subscriber contract first (local
//!    subscriptions weighed ahead of downstream), ties broken by least-recent
//!    **real GET or PUT access** (`recency_seq`), then a deterministic key-byte
//!    tiebreak. The split
//!    `(local, downstream)` counts are supplied by the caller (`HostingManager`)
//!    via the same closure that used to be `should_retain`; they count genuine
//!    demand (local client subscriptions + downstream subscribers) and sum to
//!    `0` exactly when the contract is NOT `contract_in_use`. Subscriber count
//!    is the ORDERING, NOT a hard pin: under NORMAL over-budget operation
//!    ([`MemoryPressure::AtCapacity`]) a subscribed contract is ordered LAST and
//!    survives while any contract with fewer subscribers is eligible, but when
//!    the peer is still over budget and nothing fewer-subscriber is eligible the
//!    fewest-subscriber contract IS shed as a last resort — including a
//!    subscribed one (its subscription state is then torn down; see
//!    [`RecordAccessResult::evicted_in_use_teardown`]). This is the change from
//!    the shipped #4720 code, which hard-pinned every subscribed contract. There
//!    is **no `min_ttl` cold-start floor** (dropped 2026-07-08): a real GET or
//!    PUT resets an entry's `recency_seq`, so a freshly-accessed contract is
//!    protected simply by being the most-recently-accessed under the recency
//!    ordering, and a fresh PUT protects itself at PUT time without waiting for a
//!    first read. The OOM valve ([`MemoryPressure::Overflow`], trigger unwired)
//!    now differs from `AtCapacity` only in that it pierces the op-scoped backstop
//!    (evicting even a contract with an in-flight op) to survive genuine RAM
//!    overflow.
//! 3. **Subscription renewal**: All hosted contracts get subscription renewal
//! 4. **Access type tracking**: Records how contract was accessed (GET/PUT/SUBSCRIBE).
//!    A real GET or PUT (genuine client access) resets `recency_seq`; SUBSCRIBE
//!    and automatic subscription-renewal traffic do NOT, so renewal cannot keep a
//!    contract artificially fresh (invariant 3, decision 2026-07-08).
//!
//! ## Demoted (telemetry-only) demand machinery
//!
//! `keep_score`, `eviction_floor`, `predicted_demand` and `record_abandonment`
//! (the Greedy-Dual + proximity-prior demand estimator, pieces A3/#4650/#4688)
//! are **retained but no longer drive eviction**. `predicted_demand` is still
//! TRAINED, but as of #4830 it is no longer DISPLAYED: the dashboard rendered
//! it as an eviction ranking it never governed, so it and `keep_score` were
//! dropped from the dashboard-facing projections. They survive on
//! `HostedContract` only, driving the `eviction_floor` ratchet, and are
//! scheduled for deletion in a follow-up once the subscriber-primary policy is
//! field-validated. Eviction reads NONE of them; it orders by subscriber count and
//! real GET/PUT recency (see principle 2). `predicted_demand` is still supplied by
//! the caller (`HostingManager`, which owns the proximity-prior estimator and
//! the peer's own ring location — see [`super::demand`]) purely so the
//! estimator keeps training and the dashboard column stays populated.

// NAMING LANDMINE: "cache" throughout this module means HOSTING, not a lesser
// cache tier. A peer stores a contract because a GET or PUT routed through it, and
// a routed GET/PUT is a demand signal, so the peer HOSTS the contract (holds
// WASM+state, kept fresh in the update mesh) until LRU eviction. There is no cache
// tier. This naming confuses humans and LLMs; slated to be renamed to hosting-* in
// a follow-up refactor AFTER 0.2.94 (deferred to avoid conflicting with the
// in-flight eviction rewrite of this file). See .claude/rules/hosting-invariants.md
// terminology + epic #4642.

use freenet_stdlib::prelude::{ContractInstanceId, ContractKey};
use std::time::Duration;
use tokio::time::Instant;

use super::demand::NEUTRAL_DEMAND;
use crate::ring::interest::PeerKey;
use crate::tracing::event_kind::{STATE_SIZE_BUCKET_COUNT, state_size_bucket};
use crate::util::time_source::TimeSource;
use crate::wasm_runtime::read_total_ram_bytes;

/// Lower clamp for the RAM-scaled default hosting budget (128 MiB).
///
/// Even a genuinely tiny host should still be able to host a useful amount of
/// contract state. The budget tracks on-disk **state** bytes (not RSS), so this
/// floor is a disk allowance, not a memory reservation.
pub const MIN_DEFAULT_HOSTING_BUDGET_BYTES: u64 = 128 * 1024 * 1024;

/// Upper clamp for the RAM-scaled default hosting budget (1 GiB).
///
/// Equal to the historical flat default, on purpose: a host with ample RAM
/// (>= 8 GiB at the current divisor) resolves to exactly the previous 1 GiB
/// budget and sees NO behavior change. Only memory-constrained hosts get a
/// smaller, proportional budget. This makes the capability-relative default a
/// pure "small boxes get less" change (addresses #4565, gateway RSS -> OOM on
/// small boxes) rather than a budget increase for anyone.
pub const MAX_DEFAULT_HOSTING_BUDGET_BYTES: u64 = 1024 * 1024 * 1024;

/// The pre-A2 flat hosting budget (1 GiB) that older releases auto-persisted
/// into `config.toml` as `max-hosting-storage = 1073741824`.
///
/// Used ONLY as the one-time upgrade-migration sentinel in
/// `config::ConfigArgs::build`: a persisted value exactly equal to this is
/// treated as the old auto-derived default (NOT an explicit operator choice) and
/// re-derived from live RAM, so a small box that upgrades from a pre-A2 release
/// stops carrying the pinned 1 GiB (#4565). Deliberately a SEPARATE constant
/// from [`MAX_DEFAULT_HOSTING_BUDGET_BYTES`] even though they share a value
/// today: the migration sentinel must stay 1 GiB even if the clamp ceiling
/// later changes.
pub const LEGACY_FLAT_HOSTING_BUDGET_BYTES: u64 = 1024 * 1024 * 1024;

/// Fraction of total system RAM used to size the default hosting budget: 1/8.
///
/// Mirrors the module cache's `DEFAULT_MODULE_CACHE_RAM_DIVISOR`. The divisor —
/// NOT the `MAX` ceiling — is the small-box protection (#4441): the fix that
/// replaced the flat budget must itself never OOM a small box, so the budget
/// scales DOWN with RAM below the ceiling instead of being a fixed
/// count/constant. 1/8 leaves the other 7/8 of RAM for the rest of the node
/// (state store, module caches, transport buffers, WASM arenas, the OS).
const DEFAULT_HOSTING_BUDGET_RAM_DIVISOR: u64 = 8;

/// Fallback total-RAM estimate (1 GiB) when the OS query fails. Conservative:
/// at 1 GiB the divisor yields 128 MiB (the floor), so an unknown-RAM host gets
/// the smallest sane budget rather than the max.
const FALLBACK_TOTAL_RAM_BYTES: u64 = 1024 * 1024 * 1024;

/// Default hosting-storage budget, scaled to the memory the node may use.
///
/// Replaces the historical flat 1 GiB default. Returns
/// `clamp(total_ram / DEFAULT_HOSTING_BUDGET_RAM_DIVISOR,
/// MIN_DEFAULT_HOSTING_BUDGET_BYTES, MAX_DEFAULT_HOSTING_BUDGET_BYTES)`
/// (currently `clamp(total_ram / 8, 128 MiB, 1 GiB)`), where `total_ram` is
/// `min(host RAM, cgroup limit)` from the SAME single source
/// [`crate::wasm_runtime::read_total_ram_bytes`] that sizes the module cache and
/// the A1 resource-utilization telemetry — so the node has one notion of "how
/// much memory do I have".
///
/// This is the single source of truth for the default budget: the operator-
/// facing `config::default_max_hosting_storage()` resolves to it (re-exported
/// via `ring::hosting`). The operator override
/// (`--max-hosting-storage` / `max_hosting_storage` config / env) always wins
/// when explicitly set; only this DEFAULT is RAM-scaled.
///
/// The budget tracks hosted contract **state** bytes only. WASM code blobs and
/// ReDb/SQLite database overhead are additional and not counted against it, so
/// this is not a hard bound on total on-disk usage.
pub fn default_hosting_budget_bytes() -> u64 {
    let total_ram = read_total_ram_bytes()
        .map(|v| v as u64)
        .unwrap_or(FALLBACK_TOTAL_RAM_BYTES);
    budget_for_ram(total_ram)
}

/// Pure clamp math behind [`default_hosting_budget_bytes`], split out so the
/// small-box / large-box boundary behavior is unit-testable without depending
/// on the test host's real RAM. Returns the hosting-cache byte budget for a
/// host with `total_ram` bytes of usable memory.
///
/// `pub(crate)` (re-exported test-only as `ring::hosting_budget_for_ram`) so the
/// wasmtime on-disk compile-cache sizing can pin the invariant that the compile
/// cache never exceeds the contract state it accelerates — see
/// `wasm_runtime::runtime::wasmtime_cache_size_for_ram`.
pub(crate) fn budget_for_ram(total_ram: u64) -> u64 {
    (total_ram / DEFAULT_HOSTING_BUDGET_RAM_DIVISOR).clamp(
        MIN_DEFAULT_HOSTING_BUDGET_BYTES,
        MAX_DEFAULT_HOSTING_BUDGET_BYTES,
    )
}

/// Reports the bytes held for one hosted contract outside the hosting cache
/// itself (neighbour summaries); see `HostingCache::interest_bytes_provider`.
pub(crate) type InterestBytesProvider = std::sync::Arc<dyn Fn(&ContractKey) -> u64 + Send + Sync>;

// =============================================================================
// Resident-overhead budget: the memory a hosted contract holds (#5325, #5647)
// =============================================================================
//
// `budget_bytes` above bounds hosted contract STATE bytes, which live on disk.
// This second axis bounds the memory hosting holds per contract in RAM, so the
// hosted set is one memory consumer with its own byte limit, like every other
// cache (`contract::executor::declared_cache_ceiling`).
//
// The figure is COUNTED, not estimated (#5647). It is the bytes the node
// actually holds to keep each hosted contract current: every neighbour summary
// the interest manager stores for it (`InterestManager::resident_bytes_for`,
// read through the provider installed by `HostingManager`) plus a fixed,
// measured charge per hosted entry ([`HOSTED_ENTRY_BYTES`]). A neighbour's
// summary is part of the cost of hosting: a host needs it to send that
// neighbour the right update, so when these bytes exceed the budget the
// response is to stop hosting whole contracts, never to trim a hosted
// contract's summaries (hosting-invariants invariant 1).
//
// The #5325 design multiplied the contract count by a flat 1 MiB and compared
// that against a budget derived by subtracting the estimate from measured RSS.
// Fleet telemetry (#5647, 2026-10-01) showed no stable per-contract cost
// (within one peer it ranged from -0.5 to +2.8 MiB per contract), and whenever
// the estimate exceeded the whole process the subtraction removed the node's
// real usage from the budget. 73% of peers were evicting on that axis at a
// median 20% of their memory limit.
//
// This is composed into the SAME `evict_over_budget` decision as the
// state-byte budget: not an admission gate, not an OOM valve, not a pin
// (`.claude/rules/hosting-invariants.md` invariant 3: eviction is ONE
// demand-ordered decision). The same `victim_order` (subscriber-primary, then
// GET/PUT recency) picks the victim whichever axis triggered the sweep.

/// Fixed bytes charged per hosted contract, on top of the summary bytes the
/// interest manager reports for it: 8 KiB, measured.
///
/// A hosted contract holds fixed-size entries in about a dozen per-contract
/// maps besides this cache's own (interest bookkeeping, governance scores,
/// disk-usage tracking, state generation, propagation stats, delta
/// compatibility, neighbour hosting). A jemalloc heap profile of a user peer
/// hosting 508 contracts (#5647, 2026-10-01) put the heap that grows with the
/// hosted count at about 10 KB per contract, of which about 4 KB was neighbour
/// summaries (charged separately) and about 6 KB everything else. The same
/// profile showed jemalloc resident at 1.22 times allocated bytes, so the
/// fixed part is about 7.3 KB resident, rounded up to 8 KiB.
///
/// This charge is what bounds the number of hosted contracts whose state and
/// summaries are tiny: at the default share of a 2 GiB limit (256 MiB) it
/// allows 32,768 such contracts, where the pre-#5647 flat 1 MiB estimate
/// allowed 508.
pub(crate) const HOSTED_ENTRY_BYTES: u64 = 8 * 1024;

/// Lower clamp for the resident-overhead budget (64 MiB), equal to the
/// contract module cache's floor (`wasm_runtime::MIN_DEFAULT_MODULE_CACHE_BUDGET_BYTES`)
/// so the smallest node gets the same minimum for both. A minimum-viability
/// guarantee, not a resource cap.
pub const MIN_RESIDENT_OVERHEAD_BUDGET_BYTES: u64 = 64 * 1024 * 1024;

/// Default share of the node's memory (`read_total_ram_bytes`, which honours a
/// cgroup or systemd `MemoryMax` limit) that hosted contracts may hold in RAM:
/// 1/8, the same divisor the module cache, the state-byte hosting budget and
/// the wasmtime compile cache use. Operator-overridable with
/// `--hosting-mem-share`.
pub const DEFAULT_RESIDENT_OVERHEAD_MEM_SHARE: f64 = 0.125;

/// Default resident-overhead budget for this host: [`resident_overhead_budget_for`]
/// applied to the live memory limit and the default share. Construction-time
/// value only; `super::HostingManager::recompute_resident_overhead_budget`
/// installs the configured share on the periodic sweep.
pub fn default_resident_overhead_budget_bytes() -> u64 {
    resident_overhead_budget_for(
        total_ram_or_fallback(read_total_ram_bytes()),
        DEFAULT_RESIDENT_OVERHEAD_MEM_SHARE,
    )
}

/// The memory limit the resident budget is sized from: what
/// `read_total_ram_bytes` reported, or [`FALLBACK_TOTAL_RAM_BYTES`] (1 GiB)
/// if it could not read anything.
pub(crate) fn total_ram_or_fallback(read: Option<usize>) -> u64 {
    read.map(|v| v as u64).unwrap_or(FALLBACK_TOTAL_RAM_BYTES)
}

/// The memory limit the hosting resident-overhead budget is sized from on
/// EVERY node: the host/cgroup limit itself ([`total_ram_or_fallback`] of
/// `read_total_ram_bytes`), never the [`crate::config::MemoryProfile`] cap.
///
/// Do NOT route this through `MemoryProfile::effective_memory_limit*`. The
/// desktop profile's 512 MiB cap exists to keep RELOADABLE caches small (module
/// caches, page cache, summary/delta caches): evicting from those costs a disk
/// read. This budget is different in kind: it bounds how many contracts the
/// peer hosts, and evicting from it drops the copy from the network. #6527
/// applied the desktop cap here, which put every desktop peer at the 64 MiB
/// floor and made them evict most of what they hosted on upgrade to v0.2.172.
/// An operator who wants a smaller hosting footprint sets
/// `--hosting-mem-share`; one who wants a larger one raises it.
pub(crate) fn hosting_memory_limit() -> u64 {
    total_ram_or_fallback(read_total_ram_bytes())
}

/// Resident-overhead budget for a node whose memory limit is `total_ram`:
/// `mem_share` of it, at least [`MIN_RESIDENT_OVERHEAD_BUDGET_BYTES`].
///
/// Sized from the limit alone, like every other RAM-scaled budget, so it does
/// not move with transient memory pressure (the moving-target concern in #5334
/// no longer applies). A non-finite or negative share collapses to 0 and the
/// floor applies; a share above 1 is clamped to 1.
pub(crate) fn resident_overhead_budget_for(total_ram: u64, mem_share: f64) -> u64 {
    let mem_share = if mem_share.is_finite() {
        mem_share.clamp(0.0, 1.0)
    } else {
        0.0
    };
    ((total_ram as f64 * mem_share) as u64).max(MIN_RESIDENT_OVERHEAD_BUDGET_BYTES)
}

/// Minimum CONTINUOUS breach duration required before resident-overhead
/// pressure contributes to the eviction decision (#5325 PR review, Must-Fix
/// #1): the raw over-budget reading must persist for at least half of this
/// window (see [`HostingCache::resident_overhead_over_budget`]) — i.e. 150s
/// at the current value — before eviction acts on it.
///
/// Set equal to [`COST_RATE_MIN_WINDOW`] (the #4861 cost-pressure precedent
/// this mirrors) for a first cut, but declared as its OWN constant rather
/// than a reference to that one: the two gate different quantities (a
/// per-contract rate vs. a per-node byte total) and tuning one should not
/// silently retune the other. The byte total is re-read from the interest
/// manager on every 60s hosting sweep (see
/// [`HostingCache::refresh_interest_bytes`]), so a breach must be seen on at
/// least three consecutive sweeps before it arms: a burst of incoming
/// summaries that is gone by the next sweep cannot trigger eviction, and a
/// persistent overage is still addressed within a few minutes.
pub(crate) const RESIDENT_OVERHEAD_SUSTAINED_WINDOW: Duration = Duration::from_secs(300);

/// Default fraction of the disk capacity *available to Freenet* used to size the
/// aggregate disk budget (#4683): 50%. Sized against `used + free` (capacity the
/// node can actually reach), NOT a naive live free-space read that shrinks as it
/// fills. Operator-overridable via `--hosting-disk-pct`.
pub const DEFAULT_HOSTING_DISK_PCT: f64 = 0.5;

/// Default hard upper clamp for the aggregate disk budget (#4683): 32 GiB.
///
/// Distinct from [`MAX_DEFAULT_HOSTING_BUDGET_BYTES`] (the 1 GiB RAM-scaled
/// ceiling) on purpose: a disk budget legitimately dwarfs the RAM budget on a
/// host with a large data disk, so this cap is far higher. Operator-overridable
/// via `--max-hosting-disk`; the shared MIN floor is
/// [`MIN_DEFAULT_HOSTING_BUDGET_BYTES`] so even a tiny disk still gets a usable
/// allowance.
pub const DEFAULT_MAX_HOSTING_DISK_BYTES: u64 = 32 * 1024 * 1024 * 1024;

/// Pure clamp math for the aggregate disk budget (#4683), the disk analogue of
/// [`budget_for_ram`]. Split out with no filesystem dependency so the
/// zero/huge/overflow boundary behavior is unit-testable without a real disk.
///
/// Returns `clamp(pct * (freenet_used + available), MIN, max_hosting_disk)`,
/// where the basis is the disk capacity *reachable by Freenet* (bytes it already
/// occupies plus bytes still free on the same mount), NOT a bare free-space read.
/// Anchoring on `used + available` keeps the budget stable as the disk fills
/// (a naive free-space basis would shrink the budget toward zero exactly when
/// the node needs the eviction floor most).
///
/// `pct` is clamped to `[0.0, 1.0]` and non-finite / negative values collapse to
/// `0.0`, so a mis-set config can only ever produce a valid budget. All fixed-
/// point conversion saturates rather than wrapping, so a huge `used + available`
/// cannot overflow into a small budget.
///
// Default-bound convenience entry: the live recompute path (#4702) uses
// `disk_budget_for_clamped` with the operator cap, so this constant-bound form
// stays test-only.
#[allow(dead_code)]
pub fn disk_budget_for(freenet_used: u64, available: u64, pct: f64) -> u64 {
    disk_budget_for_clamped(
        freenet_used,
        available,
        pct,
        MIN_DEFAULT_HOSTING_BUDGET_BYTES,
        DEFAULT_MAX_HOSTING_DISK_BYTES,
    )
}

/// [`disk_budget_for`] with explicit MIN/MAX clamp bounds, so the operator
/// override (`--max-hosting-disk`) can supply the ceiling. Kept separate from
/// the constant-bound wrapper so the pure math has one implementation.
pub fn disk_budget_for_clamped(
    freenet_used: u64,
    available: u64,
    pct: f64,
    min_bytes: u64,
    max_bytes: u64,
) -> u64 {
    // A non-finite or negative pct is meaningless — collapse to 0 (which the
    // clamp then lifts to the MIN floor), never NaN-propagate into the budget.
    let pct = if pct.is_finite() {
        pct.clamp(0.0, 1.0)
    } else {
        0.0
    };
    let basis = freenet_used.saturating_add(available);
    // f64 has 52 bits of mantissa; a basis above 2^52 loses precision but the
    // result is clamped to `max_bytes` anyway, so the loss is immaterial.
    let raw = (basis as f64) * pct;
    // Saturating fixed-point conversion: a raw value beyond u64::MAX (only
    // reachable via precision noise near the top of the range) clamps down
    // rather than wrapping. `as u64` on a non-finite/negative f64 is 0 in Rust,
    // but `raw` is already non-negative and finite here.
    let budget = if raw >= u64::MAX as f64 {
        u64::MAX
    } else {
        raw as u64
    };
    // If the operator set max below min, MIN wins (a usable floor beats an
    // inconsistent zero cap): clamp lower bound last.
    budget.min(max_bytes).max(min_bytes)
}

/// Point-in-time hosting-cache resource gauges for per-node telemetry.
///
/// Aggregate scalars only (never per-contract), emitted on the existing
/// `RouterSnapshot` cadence so the capability-relative budget's behavior is
/// observable in production (design principle: instrumentation is horizontal —
/// see `docs/design/hosting-eviction.md`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HostingCacheStats {
    /// Configured byte budget (the RAM-scaled default, or the operator override).
    pub budget_bytes: u64,
    /// Current tracked contract-state bytes. The occupancy (utilization) ratio
    /// is `current_bytes / budget_bytes`; headroom is `1 - that`. The collector
    /// derives whichever it wants from these two raw scalars.
    pub current_bytes: u64,
    /// Number of contracts currently in the hosting cache.
    pub contract_count: u64,
    /// Monotonic count of contracts evicted specifically because the cache was
    /// over budget. The collector differences it across the cadence to derive a
    /// budget-triggered eviction rate.
    pub budget_evictions_total: u64,
    /// Monotonic count of over-budget evictions whose victim had been READ
    /// (GET/SUBSCRIBE) more than once during its residency (`read_count >= 2`,
    /// i.e. genuine repeat demand, not a one-off seed). Under a well-calibrated
    /// demand-ordered policy this stays near zero — evicting a repeatedly-requested
    /// contract is the #4338 miscalibration symptom (a real-demand contract
    /// evicted ahead of junk). A rising rate here (differenced against
    /// [`Self::budget_evictions_total`]) is the alarm that the demand estimate
    /// is mis-ordering the working set.
    pub evictions_of_recently_read_total: u64,
    /// Monotonic count of over-budget evictions whose victim was a genuine
    /// fresh-THIS-run PUT seed evicted before any read — `read_count == 0 &&
    /// seeded_this_run` (a live `record_access` insert, NOT a reload from
    /// persistence). This is the field falsifier for the "a PUT seeds a contract
    /// but does NOT count as read-demand" design decision
    /// (freenet/freenet-core#4642): if seeds are routinely evicted before their
    /// first reader, the demand-driven policy is discarding fresh content before
    /// it can be found. Differenced against [`Self::budget_evictions_total`] this
    /// gives the fraction of evictions that killed an unread seed. Disjoint from
    /// [`Self::evictions_of_recently_read_total`] (`read_count >= 2`): the
    /// `read_count == 1` band is counted by neither.
    ///
    /// The `seeded_this_run` restriction is load-bearing: a restart reloads the
    /// whole persisted hosted set with `read_count` reset to 0 and `inserted_at`
    /// reset to `now`, so a long-hosted, previously-read contract shed in the
    /// post-load over-budget burst would otherwise masquerade as an unread seed
    /// dying at age ≈ 0 — a false positive for this exact alarm on every restart.
    /// See [`HostedContract::seeded_this_run`].
    pub evicted_unread_total: u64,
    /// Running sum, in whole seconds, of the age-at-eviction (`now - inserted_at`)
    /// of every eviction counted by [`Self::evicted_unread_total`]. Mean unread-
    /// seed lifetime = this / `evicted_unread_total`; carried as a sum (not a
    /// pre-divided mean) so the collector can difference both across the snapshot
    /// cadence and recover the windowed mean. Answers "HOW YOUNG do seeds die?" —
    /// a small mean means seeds are evicted almost immediately after the PUT.
    pub evicted_unread_age_secs_sum: u64,
    /// Monotonic count of OOM-valve evictions — any eviction performed under
    /// [`MemoryPressure::Overflow`] (counted by pressure, so a concurrent
    /// subscription change cannot perturb it). Under Overflow the sweep sheds
    /// fewest-subscriber-first and pierces the in-use pin, so these MAY be
    /// subscribed contracts shed to avoid OOM. The Overflow trigger is
    /// intentionally unwired in production (see [`MemoryPressure`]), so this
    /// stays 0 in the field today; once the RSS trigger is plumbed, a nonzero
    /// differenced rate is the alarm that the node is shedding to avoid OOM.
    pub oom_valve_evictions_total: u64,
    /// Monotonic count of over-budget evictions whose victim still had ≥1
    /// subscriber (local client OR downstream peer) at eviction-decision time —
    /// i.e. a SUBSCRIBED contract shed by the subscriber-primary ordering
    /// (#4642, invariant 3). Counted by the captured `(local + downstream)`
    /// count, regardless of pressure, so it covers BOTH the normal AtCapacity
    /// last-resort shed (nothing zero-subscriber eligible) AND the Overflow
    /// valve. This is the FIELD FALSIFIER for the single riskiest new behavior
    /// in the subscriber-primary rework: shedding a subscribed contract. Unlike
    /// [`Self::oom_valve_evictions_total`] (which stays 0 until the Overflow
    /// trigger is wired), this can go nonzero the moment the eviction rework
    /// ships, so a rising differenced rate here is the signal to check whether
    /// budgets are too tight / demand is churning subscribed contracts.
    pub subscribed_evictions_total: u64,
    /// Monotonic count of COST-PRESSURE evictions (cost-aware eviction,
    /// #4861): zero-demand contracts shed because their attributed update-work
    /// cost (WASM CPU / broadcast fan-out) dominated the node's total on a
    /// cost axis, independently of the byte budget. Disjoint from
    /// [`Self::budget_evictions_total`] (byte-budget-triggered evictions
    /// only). The field falsifier for the cost trigger: a nonzero differenced
    /// rate means the node is actively shedding cost offenders; a runaway rate
    /// means the floors / share threshold are miscalibrated and churning cheap
    /// contracts.
    pub cost_evictions_total: u64,
    /// Monotonic count of idle-TTL evictions: zero-subscriber contracts that
    /// have had no access for at least [`IDLE_CONTRACT_TTL`] and have at least
    /// [`MIN_CLOSER_CO_HOSTS_FOR_IDLE_EVICTION`] strictly closer neighbors
    /// continuously connected for at least
    /// [`MIN_CO_HOST_CONNECTION_AGE_FOR_IDLE_EVICTION`] across
    /// [`IDLE_QUORUM_CONFIRMATION_WINDOW`], shed independently of
    /// byte/resident pressure (disjoint from [`Self::budget_evictions_total`]).
    pub idle_ttl_evictions_total: u64,
    /// Resident-overhead budget (bytes, #5325/#5647): the memory hosted
    /// contracts may hold in RAM, `--hosting-mem-share` of the node's memory
    /// limit. Compare against [`Self::resident_overhead_bytes`] the same way
    /// [`Self::budget_bytes`] is compared against [`Self::current_bytes`].
    pub resident_overhead_budget_bytes: u64,
    /// Bytes hosted contracts currently hold in RAM (#5647): neighbour
    /// summaries plus a fixed per-entry charge, counted from what is stored,
    /// as of the last sweep. See [`HostingCache::resident_overhead_bytes`].
    pub resident_overhead_bytes: u64,
    /// Monotonic count of evictions where resident-overhead pressure was
    /// active at decision time (#5325). See
    /// [`HostingCache::resident_overhead_evictions_total`] for the exact
    /// semantics (may overlap with [`Self::budget_evictions_total`]).
    pub resident_overhead_evictions_total: u64,
    /// Monotonic count of eviction passes that stopped while still over the
    /// resident-overhead budget because the per-window rate cap was spent
    /// (#6632). A pass, not a contract: a node paced through a large budget drop
    /// counts one per arrival or sweep until it is back under budget. Nonzero
    /// and climbing means the resident budget fell well below what the peer
    /// hosts; see [`MAX_RESIDENT_NET_EVICTIONS_PER_WINDOW`].
    pub resident_overhead_eviction_deferrals_total: u64,
    /// Monotonic sum of the resident bytes CHARGED to contracts at the moment
    /// resident-overhead pressure evicted them (#5647): what the accounting
    /// stopped counting, not a measurement of memory released. The
    /// neighbour-record part is freed later, when #5782's reconciliation drops
    /// the records of a contract that is neither hosted nor in use, and bytes
    /// that arrived since the last sweep were never charged.
    pub resident_overhead_evicted_charged_bytes_total: u64,
    /// Monotonic eviction victims by reason × state-size bucket. Reason order:
    /// byte-budget zero-demand, byte-budget in-use, cost pressure. Idle-TTL
    /// evictions are tracked separately in [`Self::idle_ttl_evictions_total`]
    /// to keep this 3-row wire/telemetry matrix unchanged.
    pub eviction_victim_counts: [[u64; STATE_SIZE_BUCKET_COUNT]; 3],
    pub eviction_victim_bytes: [[u64; STATE_SIZE_BUCKET_COUNT]; 3],
    /// Monotonic count of times this peer BEGAN hosting a contract, attributed
    /// by [`HostingCause`] (array order is [`HostingCause::ALL`]). Only a
    /// transition into hosting is counted — a refresh of an already-hosted
    /// contract is not — because the question these answer is "why is this peer
    /// hosting this contract", which a refresh does not re-decide. Incremented
    /// at the two branches that actually insert (see [`HostingCause`]), never
    /// re-derived from cache sizes. Aggregate, fixed-cardinality: no
    /// per-contract or per-peer labels.
    pub hosting_begins: [u64; HostingCause::COUNT],
    /// Point-in-time distribution of `read_count` across the CURRENTLY hosted
    /// set (buckets: 0, 1, 2-3, 4-9, 10-99, >=100 — see
    /// [`READ_COUNT_HIST_UPPER_BOUNDS`]). `read_count` is half the demand signal
    /// the subscriber-primary eviction ranking is built on, and until now it
    /// reached only this node's own local HTML dashboard: no `send_event` call
    /// site touched it, so the fleet-wide shape of the signal the policy depends
    /// on was unobservable. A gauge, not a counter — do NOT difference it.
    pub read_count_hist: [u64; READ_COUNT_HIST_BUCKETS],
    /// Point-in-time distribution of `last_genuine_access` AGE across the
    /// currently hosted set. Bucket 0 is "within [`COST_RATE_MIN_WINDOW`]" — the
    /// share of the hosted set that cost-pressure eviction currently treats as
    /// recently-accessed — then <20 min, <2 h, older, and finally "never
    /// genuinely accessed" (`None`). The other half of the demand signal, same
    /// invisibility as [`Self::read_count_hist`]. A gauge, not a counter.
    pub genuine_access_recency: [u64; GENUINE_ACCESS_RECENCY_BUCKETS],
}

/// Per-contract Greedy-Dual priority row for the local-peer dashboard.
///
/// A dashboard/telemetry row for one hosted contract. Collected under a
/// single cache read lock by [`HostingCache::eviction_ordered_scores`].
///
/// **`keep_score` and `predicted_demand` do NOT govern retention.** They are
/// the demoted, telemetry-only Greedy-Dual estimator (see the "Demoted
/// (telemetry-only) demand machinery" section in this module's docs); eviction
/// reads neither. Real eviction ordering is [`victim_order`], ascending
/// `(local_subscription_count, downstream_subscriber_count, recency_seq,
/// key_bytes)` — of which only `recency_seq` is carried here, because the
/// subscriber counts are computed transiently during the sweep and the cache
/// cannot see them. Present the row accordingly: `recency_seq` is the field
/// that actually explains this row's position.
#[derive(Debug, Clone, Copy)]
pub(crate) struct HostingContractScore {
    pub key: ContractKey,
    //
    // `keep_score` / `predicted_demand` deliberately absent from this
    // projection. `HostedContract` still carries them — they drive the
    // Greedy-Dual `eviction_floor` ratchet — but nothing consumed the copies
    // on this row once the dashboard stopped rendering them as an eviction
    // ranking they never governed (#4830). Re-add only alongside a consumer
    // that presents them as telemetry.
    //
    /// Per-contract memory cost (state bytes).
    pub size_bytes: u64,
    /// Read accesses (GET/SUBSCRIBE) observed over this entry's residency.
    pub read_count: u32,
    /// The entry's eviction recency clock — a per-run monotonic sequence, and
    /// the eviction recency tiebreak (subscriber-primary rework, #4642). The
    /// cache orders zero-subscriber eviction candidates ascending by this.
    ///
    /// Set by a real GET or PUT (genuine client access), and ALSO by
    /// [`HostingCache::record_abandonment`] when the contract loses its last
    /// subscriber — a deliberate grace period, so a formerly-subscribed
    /// contract is not evicted on a stale read accrued while it sat in the
    /// subscription tier. It is therefore NOT a pure last-access time, and the
    /// dashboard must not label it as one. SUBSCRIBE / renewal traffic does
    /// NOT bump it.
    pub recency_seq: u64,
}

/// Type of access that adds/refreshes a contract in the hosting cache.
///
/// Only certain operations should refresh the LRU position to prevent manipulation:
/// - GET: User requesting the contract
/// - PUT: User writing new state
/// - SUBSCRIBE: User subscribing to updates
///
/// UPDATE is explicitly excluded because contract creators control when updates happen,
/// which could be abused to keep contracts cached indefinitely.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccessType {
    Get,
    Put,
    /// Used in tests and reserved for future use when explicit SUBSCRIBE triggers hosting
    #[cfg_attr(not(test), allow(dead_code))]
    Subscribe,
}

/// One hosted row, reduced to what the hosting-REASON classifier needs (see
/// [`HostingCache::for_each_reason_row`] and `HostingManager::hosted_by_reason`).
///
/// A struct rather than `&HostedContract` so the age-gated signals are derived
/// against the cache's own time source, and so the classifier cannot reach a
/// field it has no business classifying on.
pub(crate) struct ReasonRow<'a> {
    pub key: &'a ContractKey,
    pub size_bytes: u64,
    /// A local client GET/PUT within `SUBSCRIPTION_LEASE_DURATION` — the same
    /// age-gated signal the hosting policy consults
    /// (`has_recent_local_client_access`), NOT the sticky `local_client_access`
    /// flag, which is set once and never cleared.
    pub recent_local_client_access: bool,
    pub abandoned: bool,
    /// False for an entry reloaded from persisted metadata at startup, i.e.
    /// exactly the [`HostingCause::StartupRestore`] cohort.
    pub seeded_this_run: bool,
    /// Reads observed THIS run. Reset to 0 by a reload, so paired with
    /// `seeded_this_run` it distinguishes a restored entry nothing has asked
    /// for yet from one that has since served routed traffic.
    pub read_count: u32,
}

/// WHY this peer began hosting a contract — the attribution that
/// [`AccessType`] is structurally unable to carry.
///
/// Answers a DIFFERENT question from `HostingReason` (`ring/hosting.rs`), and
/// the two are easy to conflate: this one is provenance AT ADMISSION, counted
/// once at the branch that begins hosting and never revised (exported as
/// `host_begin`, `router.rs`); `HostingReason` is CURRENT demand, re-derived
/// from live subscription state on every metrics collection (exported as
/// `freenet.node.contracts.hosted`). A contract admitted here as `TransitGet`
/// becomes `HostingReason::LocalClient` the moment a local client subscribes,
/// while its cause stays `TransitGet` forever.
///
/// `AccessType` says only GET-vs-PUT, which cannot separate a contract this
/// node's OWN client asked for from one that merely transited it on a routed
/// GET/PUT return path. That distinction is the entire question every hosting
/// policy decision rests on ("why is this peer hosting this contract"), and
/// before this enum nothing recorded it: `EventKind` had no hosting variant and
/// `network_status` had only a `hosted_contracts` gauge.
///
/// Counted ONLY at the branch that actually begins hosting — the insert arm of
/// [`HostingCache::record_access_with_demand`] and the insert in
/// [`HostingCache::load_persisted_entry_with_demand`] — never re-derived by a
/// caller from `is_new` or from cache-size arithmetic (the
/// `.claude/rules/bug-prevention-patterns.md` "metric describing a decision"
/// rule; three wrong counts in a row came from re-derivation).
///
/// Fixed cardinality, no per-contract or per-peer labels: the whole array is
/// [`COUNT`](Self::COUNT) counters wide, exported as one aggregate row.
///
/// NAMING: the two forwarding variants are `Transit*`, NOT `Relay*`.
/// `.claude/rules/hosting-invariants.md` records that "relay" is a fossil of the
/// hollow-relay firefight against #3763 and says outright: do not name new code
/// `relay`. Forwarding a request toward its key is ROUTING, not a persistent
/// role — which is exactly what these two variants mean.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HostingCause {
    /// A GET this node itself originated: either its own client's GET
    /// (`is_client_requester`, stored on the client driver's return path) or a
    /// node-internal loopback GET, which dispatch routes through the SAME
    /// forwarding driver with `upstream_addr = own_addr` (see
    /// `get/op_ctx_task.rs::relay_get_hosting_cause`). Both are this node's own
    /// demand; neither is transit.
    ClientGet = 0,
    /// The GET return-path store on a node that was merely FORWARDING someone
    /// else's GET — transit, not local demand.
    TransitGet = 1,
    /// A sub-operation GET: subscribe-fetch (`operations/subscribe.rs` spawns a
    /// sub-op GET when it must fetch state before subscribing), related-contract
    /// auto-fetch, phantom repair. Structurally indistinguishable from a plain
    /// GET without this attribution, because it travels the same driver.
    SubOpGet = 2,
    /// A PUT this node's own client originated (originator loopback).
    ClientPut = 3,
    /// The every-hop PUT store on a node forwarding someone else's PUT.
    TransitPut = 4,
    /// Restored from the persisted hosting metadata at startup — NOT a fresh
    /// hosting decision at all. Kept separate so a restart's bulk reload cannot
    /// masquerade as live demand (the same confound `seeded_this_run` exists to
    /// keep out of the unread-seed falsifier).
    StartupRestore = 5,
    /// No cause was supplied. Reached only by the neutral-demand test wrapper
    /// [`HostingCache::record_access`]; every production hosting path passes a
    /// real cause. A NONZERO value in the field therefore means a production
    /// path began hosting without attribution — read it as a leak detector for
    /// this enum, not as a real category.
    Other = 6,
}

impl HostingCause {
    /// Every variant, in discriminant order. This is the exported array order
    /// for `NetworkEfficiencyV1::host_begin`; appending is safe, reordering is
    /// not (it silently relabels historical series). RENAMING a variant is also
    /// safe — the wire carries positions, not names. Pinned by
    /// `hosting_cause_all_is_in_discriminant_order`.
    pub(crate) const ALL: [HostingCause; 7] = [
        HostingCause::ClientGet,
        HostingCause::TransitGet,
        HostingCause::SubOpGet,
        HostingCause::ClientPut,
        HostingCause::TransitPut,
        HostingCause::StartupRestore,
        HostingCause::Other,
    ];

    pub(crate) const COUNT: usize = Self::ALL.len();

    #[inline]
    pub(crate) const fn index(self) -> usize {
        self as usize
    }
}

/// Upper bounds (inclusive) of the first `READ_COUNT_HIST_BUCKETS - 1` buckets
/// of the hosted-set `read_count` histogram; the final bucket is the overflow
/// bin. Log-ish spacing: 0 (never read), 1, 2-3, 4-9, 10-99, >=100.
pub(crate) const READ_COUNT_HIST_UPPER_BOUNDS: [u32; 5] = [0, 1, 3, 9, 99];

/// Width of the hosted-set `read_count` histogram
/// (`READ_COUNT_HIST_UPPER_BOUNDS` plus the overflow bin).
pub(crate) const READ_COUNT_HIST_BUCKETS: usize = READ_COUNT_HIST_UPPER_BOUNDS.len() + 1;

/// Width of the hosted-set `last_genuine_access` recency histogram. Buckets, in
/// order: within [`COST_RATE_MIN_WINDOW`] (the cost window), <20 min, <2 h,
/// older, and finally "never genuinely accessed since it was hosted/reloaded"
/// (`last_genuine_access == None`).
pub(crate) const GENUINE_ACCESS_RECENCY_BUCKETS: usize = 5;

/// Bucket index for a hosted contract's `read_count`.
fn read_count_bucket(read_count: u32) -> usize {
    READ_COUNT_HIST_UPPER_BOUNDS
        .iter()
        .position(|bound| read_count <= *bound)
        .unwrap_or(READ_COUNT_HIST_BUCKETS - 1)
}

/// Bucket index for a hosted contract's `last_genuine_access` age. `None` (never
/// genuinely accessed) lands in the final bucket.
fn genuine_access_recency_bucket(age: Option<Duration>) -> usize {
    match age {
        None => GENUINE_ACCESS_RECENCY_BUCKETS - 1,
        Some(age) if age < COST_RATE_MIN_WINDOW => 0,
        Some(age) if age < Duration::from_secs(20 * 60) => 1,
        Some(age) if age < Duration::from_secs(2 * 60 * 60) => 2,
        Some(_) => 3,
    }
}

/// Coarse memory-pressure state handed to the over-budget eviction sweep, which
/// implements invariant 3's ONE demand-ordered eviction decision. Kept minimal
/// because the eviction sweep only runs once
/// the byte budget is already exceeded, so it only needs to distinguish "at
/// capacity" from "genuine RAM overflow".
///
/// # There is ONE eviction ordering; the two variants only differ on the op-scoped backstop
///
/// Since the subscriber-primary eviction rework (#4642, Ian's confirmed model)
/// BOTH variants shed the fewest-`(local, downstream)`-subscriber contract using
/// the same [`victim_order`] — a subscribed contract is NOT hard-pinned under
/// either, and there is no `min_ttl` cold-start floor (dropped 2026-07-08). The
/// only difference is the op-scoped backstop:
///
/// - [`Self::AtCapacity`] never evicts the `protected` key (the contract whose
///   in-flight access triggered this sweep — the op-scoped backstop guard;
///   invariant 3, decision 2026-07-08). This is what production passes.
/// - [`Self::Overflow`] pierces that backstop, so a node at genuine RAM-overflow
///   can shed even a contract with an in-flight op to survive. This is "a corner
///   of the same eviction, not a separate valve" (hosting-invariants Resolved
///   decisions); it is NOT a second ranking.
///
/// The `Overflow` (backstop-pierce) TRIGGER is intentionally UNWIRED in
/// production: it needs a genuine RSS/A1 resource signal, which is NOT plumbed.
/// Production callers (`HostingManager::sweep_expired_hosting`,
/// `record_contract_access`) pass [`Self::AtCapacity`] unconditionally. Note
/// that — unlike the shipped #4720 code — AtCapacity CAN now shed a subscribed
/// contract (as a last resort), so shedding subscribed contracts is live in the
/// field; only the op-backstop PIERCE remains gated behind the unwired trigger.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryPressure {
    /// Over the byte budget but not at genuine RAM-overflow risk. Every entry is
    /// eligible EXCEPT the op-scoped `protected` key; victims are chosen fewest-
    /// `(local, downstream)`-subscriber first, so a subscribed contract is ordered
    /// LAST and shed only as a last resort (when nothing with fewer subscribers is
    /// eligible and the peer is still over budget). This is the value production
    /// always passes.
    AtCapacity,
    /// Genuine RAM overflow: the same fewest-subscriber ordering, but ALSO
    /// pierces the op-scoped backstop so a contract with an in-flight op can be
    /// shed to survive OOM. NOTHING produces this value in production yet.
    ///
    /// `dead_code`-allowed in non-test builds ON PURPOSE: the backstop-pierce
    /// trigger (a genuine RSS/A1 resource signal) is intentionally unwired, so
    /// only the mechanism unit tests construct `Overflow`. Remove the allow when
    /// the trigger is plumbed in a later, separately-validated step.
    ///
    /// Subscription-state teardown for a shed subscribed contract is handled the
    /// SAME way as the AtCapacity last-resort shed: the `was_in_use` flag on the
    /// returned [`EvictedContract`] drives
    /// `HostingManager::teardown_evicted_in_use_contract`, so a valve eviction is
    /// not "undone in practice" by phantom demand. When the trigger is wired,
    /// prefer ranking by the LEASE-FILTERED downstream count
    /// (`HostingManager::downstream_subscriber_peers`) rather than the unfiltered
    /// map length, so stale-unswept leases don't mis-rank real demand.
    #[cfg_attr(not(test), allow(dead_code))]
    Overflow,
}

/// Result of recording a contract access in the hosting cache.
#[derive(Debug)]
pub struct RecordAccessResult {
    /// Whether this contract was newly added (vs. refreshed existing)
    pub is_new: bool,
    /// Contracts that were evicted to make room, paired with the
    /// state-write generation captured atomically under the hosting
    /// cache's write lock. Carried through `EvictContract` so the
    /// deletion-time guard in `RuntimePool::remove_contract` can detect
    /// a re-host that occurred between eviction and disk reclamation.
    pub evicted: Vec<(ContractKey, u64)>,
    /// Subset of [`Self::evicted`] whose victim still had ≥1 subscriber (a
    /// local client subscription OR a downstream peer subscriber) at the
    /// eviction-decision instant — i.e. `contract_in_use` was true for it.
    ///
    /// Under the subscriber-primary ordering (#4642, invariant 3) an
    /// over-budget peer sheds the fewest-`(local, downstream)`-subscriber
    /// contract, which — when nothing zero-subscriber is eligible — is a
    /// SUBSCRIBED contract. The `HostingManager` MUST tear down that
    /// contract's subscription state (see
    /// `HostingManager::teardown_evicted_in_use_contract`) so
    /// `contract_in_use` flips to false BEFORE `reclaim_evicted_contract`
    /// runs; otherwise the reclaim gate skips the deletion forever and the
    /// eviction frees the cache entry but not the on-disk state (the drift
    /// the shipped #4720 code carried). Captured atomically with the
    /// eviction decision to avoid a racy post-hoc `contract_in_use` re-read.
    pub evicted_in_use: Vec<ContractKey>,
    /// The subscription state that `HostingManager::teardown_evicted_in_use_contract`
    /// actually removed for each [`Self::evicted_in_use`] victim (one entry per
    /// key). Populated by the `HostingManager` AFTER `evicted_in_use` drives the
    /// teardown (empty at the cache layer, which decides the eviction but does
    /// not own the subscription maps or the peer identities). The eviction
    /// CONSUMER replays these removals against the `InterestManager` (which
    /// lives on `OpManager`, not `HostingManager`) via
    /// [`InterestManager::remove_evicted_in_use`](crate::ring::interest::InterestManager::remove_evicted_in_use)
    /// so no ghost `interested_peers` / `peer_contracts` / `local_client_count`
    /// entry survives to mis-target UPDATE broadcasts or inflate upstream
    /// interest counts (PR #4734 Fix 1).
    pub evicted_in_use_teardown: Vec<EvictedInUseTeardown>,
    /// Observed read-rate training sample (reads/second) for the accessed
    /// contract, or `None` when no meaningful rate is available (a seed/PUT, a
    /// brand-new entry, or a read with zero residency). `HostingManager` pairs
    /// this with the contract's ring distance and feeds it to the proximity
    /// prior (`super::demand::ProximityPrior`). Purely a training signal — it
    /// never affects THIS access's `keep_score`.
    pub observed_read_rate: Option<f64>,
}

/// The subscription state `HostingManager::teardown_evicted_in_use_contract`
/// removed from the hosting maps for a single subscriber-primary eviction that
/// shed a still-in-use contract. Carries exactly what the eviction consumer
/// needs to replay against the `InterestManager` (per-peer downstream removals +
/// a per-contract local-client count) so the two managers stay in sync. See
/// [`RecordAccessResult::evicted_in_use_teardown`] and
/// [`InterestManager::remove_evicted_in_use`](crate::ring::interest::InterestManager::remove_evicted_in_use).
#[derive(Debug, Clone)]
pub struct EvictedInUseTeardown {
    /// The evicted contract.
    pub key: ContractKey,
    /// Downstream peer leases removed from `downstream_subscribers[key]`. The
    /// consumer replays `remove_peer_interest(&key, peer)` +
    /// `remove_downstream_subscriber(&key)` per peer (the
    /// `handle_unsubscribe_inbound` pair).
    pub downstream_peers: Vec<PeerKey>,
    /// Number of local WebSocket client subscriptions removed from
    /// `client_subscriptions[key.id()]`. The consumer replays
    /// `remove_local_client(&key)` once per client (the client-disconnect path).
    pub local_client_count: usize,
    /// Number of delegate subscriptions this node held on the contract
    /// (#4669). Unlike the two fields above these were NOT removed by the
    /// teardown: each is backed by a delegate interest hold, and the consumer
    /// releases this node's holds for the contract
    /// (`operations::sync_interest_for_evicted_in_use`). The release decrements
    /// both the hosting-side count and the `InterestManager` refcount, so
    /// `contract_in_use` is false before reclamation, exactly as for a client.
    pub delegate_subscription_count: usize,
}

/// A single contract evicted by the over-budget sweep, with the metadata the
/// `HostingManager` needs to (a) drive disk reclamation and (b) — for a
/// subscriber-primary eviction that shed a still-in-use contract — tear down
/// the subscription state pinning it. See [`RecordAccessResult::evicted_in_use`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EvictedContract {
    /// The evicted contract's key.
    pub key: ContractKey,
    /// State-write generation snapshot captured atomically with the eviction
    /// decision; carried through `EvictContract` for the deletion-time re-host
    /// guard in `RuntimePool::remove_contract`.
    pub write_generation: u64,
    /// `true` iff the victim had ≥1 subscriber (local client OR downstream peer)
    /// at eviction-decision time — the flag the manager keys its subscription
    /// teardown on. Zero-subscriber evictions leave this `false` (nothing to
    /// tear down; `contract_in_use` is already false for them).
    pub was_in_use: bool,
}

/// Metadata about a hosted contract.
#[derive(Debug, Clone)]
pub struct HostedContract {
    /// Size of the contract state in bytes
    pub size_bytes: u64,
    /// Interest bytes (neighbour summaries) charged to this entry at the last
    /// [`HostingCache::refresh_interest_bytes`], 0 until the first refresh
    /// after it was hosted (#5647). Evicting the entry subtracts exactly this
    /// from the cached total, so the total never drifts from what was charged.
    pub interest_bytes: u64,
    /// Last time this contract was accessed (via GET/PUT/SUBSCRIBE). Used as the
    /// restart-reload recency tiebreak (`finalize_loading`) and to age-gate local-
    /// client renewal; it no longer gates eviction eligibility (the `min_ttl` floor
    /// was dropped 2026-07-08 — see [`Self::recency_seq`]).
    pub last_accessed: Instant,
    /// Monotonic access sequence number stamped on every access (insert / read /
    /// seed / touch).
    ///
    /// UNUSED, pending deletion: it was the old eviction tiebreak, which the
    /// subscriber-primary rework (#4642) replaced with [`Self::recency_seq`]
    /// (real-GET recency). No production reader remains (only a `#[cfg(test)]`
    /// assertion via the `get()` accessor keeps it from tripping dead-code). It
    /// is still maintained here to avoid churning the write sites in this PR;
    /// slated for removal with the rest of the demoted machinery once
    /// subscriber-primary is field-validated. Do NOT add new readers.
    pub last_access_seq: u64,
    /// Monotonic access sequence at this entry's most recent **real GET or PUT
    /// access** (genuine client access) — the eviction recency tiebreak among
    /// equal-`(local, downstream)`-subscriber candidates (subscriber-primary
    /// rework, #4642; GET-or-PUT extension 2026-07-08).
    ///
    /// Stamped (to the shared `access_seq` value) by an `AccessType::Get` or
    /// `AccessType::Put` access, by `touch_with_demand` (a local-cache GET serve),
    /// and — reset to the current frontier — at subscription TERMINATION
    /// (`record_abandonment`, so a formerly-subscribed contract is not instantly
    /// evicted for an old last-read accrued while it sat in the subscription tier).
    /// It is deliberately NOT bumped by SUBSCRIBE (a subscription, not a read/
    /// write), by subscription RENEWAL traffic, or by a restart reload — so that
    /// "recently accessed by a client" means exactly that. Without excluding
    /// renewal traffic, every subscribed contract would stay equally "fresh" and
    /// the tiebreak would be useless.
    ///
    /// A never-accessed entry (a fresh SUBSCRIBE-only seed, or a restart-reloaded
    /// entry) has `recency_seq == 0`, so among zero-subscriber candidates it sorts
    /// to evict first. A fresh PUT resets `recency_seq` at PUT time, so it is
    /// protected by being the most-recently-accessed without any `min_ttl` floor
    /// (dropped 2026-07-08).
    pub recency_seq: u64,
    /// Wall-clock instant of this entry's most recent **genuine GET/PUT
    /// access** — the same events that stamp [`Self::recency_seq`], recorded
    /// as a TIME so the cost-pressure eviction candidacy (cost-aware
    /// eviction, #4861) can ask "was this contract genuinely read or written
    /// within the cost window?" (`recency_seq` is an ordering, not a clock,
    /// so it cannot answer that). Stamped by GET/PUT in `record_access*`, by
    /// `touch_with_demand` (local-serve GET), and at subscription TERMINATION
    /// (`record_abandonment` — the recency clock starts there, invariant 3),
    /// mirroring `recency_seq` exactly. NOT stamped by SUBSCRIBE, renewal, or
    /// UPDATE traffic — a storm contract whose only activity is its own
    /// update churn stays cost-evictable, while a genuinely-read zero-
    /// subscriber contract (the River UI-container class invariant 3
    /// protects) is not a cost candidate. `None` = never genuinely accessed
    /// this run (SUBSCRIBE-only seeds, restart reloads).
    pub last_genuine_access: Option<Instant>,
    /// Demand-ordered (Greedy-Dual) priority: `eviction_floor + predicted_demand` captured at the
    /// last read-demand refresh (or at insert). The over-budget walk evicts the
    /// entry with the lowest `keep_score` (ties broken by `last_accessed`). A
    /// read (GET/SUBSCRIBE) recomputes this against the CURRENT `eviction_floor`,
    /// so recently-requested contracts sit at the frontier while never-requested
    /// ones fall behind as the floor ratchets up. See the module docs.
    pub keep_score: f64,
    /// Per-contract read-demand estimate (reads/second) from the proximity-prior
    /// estimator, supplied by the caller at insert / read-refresh. Stored so a
    /// `touch` (which has no estimator access) can recompute `keep_score` from
    /// the current floor without recomputing the prior. For A3 this is the
    /// proximity prior only; A4 blends it toward the contract's own observed
    /// read rate.
    pub predicted_demand: f64,
    /// Number of read accesses (GET/SUBSCRIBE, including `touch`) observed over
    /// this entry's residency. A PUT is a SEED, not a read, so it does not
    /// increment this. Drives (a) the observed-rate training sample fed back to
    /// the proximity prior (`read_count / residency`) and (b) the
    /// `evictions_of_recently_read` miscalibration counter (`>= 2` = genuine
    /// repeat demand).
    ///
    /// Note: a single client GET of a hosted-but-stale contract can bump this
    /// twice — once via `touch` (the pre-decision TTL refresh in the client GET
    /// handler) and once via the network refetch's `record_access(Get)`. This is
    /// a bounded (2x) over-count on the stale-refetch path only; it slightly
    /// inflates the trained rate and can make `evictions_of_recently_read` fire
    /// for a contract read just once. Both are soft, directional signals, so the
    /// inaccuracy is accepted rather than deduplicated (which would require
    /// threading GET-request identity through both paths).
    pub read_count: u32,
    /// When this entry was first inserted. Used with `read_count` to derive an
    /// observed read-rate training sample for the proximity prior.
    pub inserted_at: Instant,
    /// Whether this entry was inserted fresh during THIS process run (a live
    /// `record_access`), as opposed to reloaded from persisted state at startup
    /// (`load_persisted_entry_with_demand`).
    ///
    /// Sole purpose: keep the PUT-durability `evicted_unread_total` falsifier
    /// honest across restarts. A reload resets `read_count` to 0 and
    /// `inserted_at` to `now` for the ENTIRE persisted hosted set, so a
    /// long-hosted, previously-read contract looks identical to a brand-new
    /// unread seed (`read_count == 0`, age ≈ 0) the moment it is reloaded. Since
    /// load does not evict but the node is frequently over budget afterwards, the
    /// first `record_access` sheds a burst of the oldest reloaded entries — which
    /// would otherwise register as a false "unread seeds die instantly" spike on
    /// every restart (and restarts are frequent under the auto-update cadence).
    /// Gating the unread-seed counter on `read_count == 0 && seeded_this_run`
    /// excludes reloaded entries from the falsifier. Keying on
    /// `access_type == Put` is NOT sufficient: a reloaded entry whose last
    /// pre-restart access was a PUT still has `access_type == Put`.
    pub seeded_this_run: bool,
    /// Type of the last access
    pub access_type: AccessType,
    /// Whether a local client (HTTP/WebSocket) accessed this contract.
    /// Only flagged contracts get subscription renewal and local-cache serving.
    pub local_client_access: bool,
    /// When the local client last accessed this contract. Age-gates the renewal:
    /// contracts not accessed locally within SUBSCRIPTION_LEASE_DURATION stop
    /// being renewed (AGENTS.md cleanup exemption rule). None = never locally accessed.
    pub local_client_last_access: Option<Instant>,
    /// State-write generation observed when this entry was inserted or
    /// refreshed. Captured atomically under the hosting cache's write
    /// lock — passed in by `HostingManager::record_contract_access` from
    /// `Ring::state_generation`. Carried through `EvictContract` and
    /// re-checked at deletion time to close the re-host race. See
    /// `RecordAccessResult.evicted` and `RuntimePool::remove_contract`.
    pub write_generation: u64,
    /// When this contract transitioned from "in use" to "no longer in use"
    /// (last subscriber / client / downstream subscriber went away). `Some`
    /// means the entry is now a recently-abandoned eviction candidate;
    /// `None` means the entry has never been abandoned, or has been
    /// re-accessed since its last abandonment.
    ///
    /// The abandonment hook drops the entry's `keep_score` to the current
    /// `eviction_floor` (stripping its demand credit) so that under budget
    /// pressure it is evicted before still-active entries, whose `keep_score` is
    /// `floor + demand`. The proximity prior (`predict`) is strictly positive, so
    /// an active entry sorts strictly above an abandoned one at the floor; a
    /// zero-demand tie is unreachable through the estimator (it could only arise
    /// from an explicit zero handed in by a caller). Once past TTL,
    /// `evict_over_budget` picks the lowest `keep_score` first. Refreshing the
    /// entry via a read (`record_access` / `touch`) clears this field and
    /// restores its `keep_score` to `floor + predicted_demand`.
    ///
    /// Idle contracts with no subscribers but recent demand are NOT
    /// affected: they keep their earned `keep_score`. Only entries that
    /// were actively in use and then lost all in-use signals get their
    /// demand credit stripped, since their recency would otherwise keep
    /// them ahead despite no longer mattering.
    ///
    /// Read by [`Self::idle_age`] so an abandoned contract gets a full
    /// [`IDLE_CONTRACT_TTL`] grace window after its last subscriber leaves,
    /// and retained for the governance dashboard (PR #4270) so an operator can
    /// see how long ago a flagged contract was last actively used.
    pub abandoned_at: Option<Instant>,
    /// Unrepresentable pre-restart idle age carried over from persistence when
    /// `now.checked_sub(last_access_age)` underflows (e.g. fresh container boot
    /// or `MockTimeSource` starting at `t = 0`). Zeroed on any live access,
    /// touch, local-client access, re-subscription, or abandonment.
    pub persisted_idle_overflow: Duration,
    /// Monotonic timestamp when this entry's `last_access_ms` was last flushed
    /// to disk storage during this process run. Used by `HostingManager` to
    /// debounce redb metadata writes on hot local-cache reads (`touch_hosting`,
    /// `mark_local_client_access`) while keeping persisted idle age accurate
    /// across restarts.
    pub last_persisted_access: Option<Instant>,
    /// Monotonic timestamp when idle-TTL eviction first observed a qualifying
    /// closer-co-host quorum for this entry (`None` until first observed,
    /// cleared on any access, subscription, or sweep where quorum is lost).
    /// Eviction occurs only once quorum persists across
    /// [`IDLE_QUORUM_CONFIRMATION_WINDOW`] (> `INTEREST_HEARTBEAT_INTERVAL`).
    pub idle_quorum_first_seen: Option<Instant>,
}

impl HostedContract {
    /// Time elapsed since this contract's latest access or abandonment event,
    /// preserving any pre-restart `persisted_idle_overflow`.
    pub(crate) fn idle_age(&self, now: Instant) -> Duration {
        let mut latest = self.last_accessed;
        if let Some(t) = self.last_genuine_access {
            latest = latest.max(t);
        }
        if let Some(t) = self.abandoned_at {
            latest = latest.max(t);
        }
        now.saturating_duration_since(latest)
            .saturating_add(self.persisted_idle_overflow)
    }

    /// Time elapsed since this contract's most recent genuine GET/PUT access
    /// (or subscription abandonment), preserving any pre-restart
    /// `persisted_idle_overflow` when `checked_sub` underflowed at reload.
    pub(crate) fn genuine_access_age(&self, now: Instant) -> Option<Duration> {
        self.last_genuine_access.map(|at| {
            now.saturating_duration_since(at)
                .saturating_add(self.persisted_idle_overflow)
        })
    }
}

/// Unified hosting cache with a byte-budget and subscriber-primary eviction.
///
/// This cache maintains contracts that this peer is "hosting" - keeping available
/// for the network. The cache has:
/// - Byte budget: Large contracts consume more budget. The budget is measured
///   in tracked contract **state** bytes only; WASM code blobs and database
///   overhead are not counted against it.
/// - Subscriber-primary eviction: when over budget the victim is chosen by
///   ascending `(local_subscription_count, downstream_subscriber_count,
///   recency_seq, key_bytes)` (see [`victim_order`] and the module docs). There
///   is no `min_ttl` cold-start floor (dropped 2026-07-08); a fresh contract is
///   protected by being the most-recently-accessed under the recency ordering.
///
/// # Subscription Renewal
///
/// ALL contracts in this cache should have their subscriptions renewed automatically.
/// This is the key fix for the bug where GET-triggered subscriptions weren't being renewed.
// NAMING LANDMINE: "cache" here = HOSTING, not a lesser tier. Entries are contracts
// this peer HOSTS (WASM+state, kept fresh in the update mesh) because a GET/PUT
// routed through it, and a routed GET/PUT is demand. No cache tier exists; to be
// renamed hosting-* after 0.2.94. See .claude/rules/hosting-invariants.md + #4642.
pub struct HostingCache<T: TimeSource> {
    /// Maximum bytes to use for cached contracts
    budget_bytes: u64,
    /// Current total bytes used
    current_bytes: u64,
    /// Contract metadata indexed by key. Eviction order is derived from each
    /// entry's subscriber counts + `recency_seq` (via [`victim_order`]), not from
    /// a separate LRU list, so there is no second structure to keep in sync.
    contracts: crate::util::DecisionHashMap<ContractKey, HostedContract>,
    /// Monotonic access counter. Incremented on every access (insert / read /
    /// seed / touch) and stamped onto the entry's `last_access_seq`, giving an
    /// exact least-recently-accessed tiebreak for eviction that is independent
    /// of mock-clock granularity.
    access_seq: u64,
    /// Greedy-Dual aging value. Monotonically non-decreasing:
    /// each over-budget eviction ratchets it up to the evicted contract's
    /// `keep_score`. A read refreshes the read contract's `keep_score` to
    /// `eviction_floor + predicted_demand`, so the floor is the moving frontier
    /// that separates still-wanted contracts from stale ones. Measured in
    /// cache-contention units, not wall-clock.
    eviction_floor: f64,
    /// Monotonic count of contracts evicted because the cache was over
    /// budget on EITHER axis: the state-byte budget (`current_bytes >
    /// budget_bytes`) or, since #5325, the counted resident-overhead bytes
    /// (sustained over `resident_overhead_budget_bytes` — see
    /// [`HostingCache::resident_overhead_over_budget`]). Only
    /// `evict_over_budget` increments it, so it counts over-budget-triggered
    /// evictions specifically (not TTL sweeps that found nothing over
    /// budget, and not [`Self::evict_cost_pressure`]'s zero-demand cost
    /// evictions, tracked separately by
    /// [`Self::cost_evictions_total`]). To isolate the resident-overhead-
    /// driven subset specifically, see
    /// [`Self::resident_overhead_evictions_total`] (a subset, not disjoint —
    /// a single eviction can be counted by both when both axes are over
    /// budget at once). Exposed via [`HostingCache::stats`] for per-node
    /// telemetry.
    budget_evictions_total: u64,
    /// Monotonic count of over-budget evictions whose victim had `read_count >= 2`
    /// (genuine repeat demand). The #4338 miscalibration signal — see
    /// [`HostingCacheStats::evictions_of_recently_read_total`].
    evictions_of_recently_read_total: u64,
    /// Monotonic count of over-budget evictions whose victim had `read_count == 0`
    /// (an unread seed). The PUT-durability field falsifier — see
    /// [`HostingCacheStats::evicted_unread_total`].
    evicted_unread_total: u64,
    /// Running sum (whole seconds) of the age-at-eviction of unread-seed evictions.
    /// See [`HostingCacheStats::evicted_unread_age_secs_sum`].
    evicted_unread_age_secs_sum: u64,
    /// Monotonic count of evictions performed by the OOM valve — i.e. any
    /// eviction under [`MemoryPressure::Overflow`], counted by PRESSURE (not by
    /// the victim's subscriber count) so a concurrent subscription change can
    /// never perturb it. Under Overflow the sweep sheds fewest-subscriber-first
    /// and pierces the in-use pin, so these evictions MAY be subscribed
    /// contracts (real demand) shed to avoid OOM. Because the Overflow trigger is
    /// intentionally unwired in production (see [`MemoryPressure`]), this stays 0
    /// in the field today; it is exercised only by the valve-mechanism unit tests
    /// and, once the RSS trigger is plumbed, becomes the alarm for how often the
    /// node is shedding to avoid OOM.
    oom_valve_evictions_total: u64,
    /// Monotonic count of over-budget evictions whose victim was SUBSCRIBED
    /// (`local + downstream >= 1`) at eviction-decision time — the field
    /// falsifier for shedding a subscribed contract. Counted by the captured
    /// subscriber count regardless of pressure (covers the normal AtCapacity
    /// last-resort shed AND the Overflow valve). See
    /// [`HostingCacheStats::subscribed_evictions_total`].
    subscribed_evictions_total: u64,
    /// Monotonic count of cost-pressure evictions (cost-aware eviction,
    /// #4861). Only [`Self::evict_cost_pressure`] increments it. See
    /// [`HostingCacheStats::cost_evictions_total`].
    cost_evictions_total: u64,
    /// Monotonic count of idle-TTL evictions. Only [`Self::evict_idle_ttl`]
    /// increments it. See [`HostingCacheStats::idle_ttl_evictions_total`].
    idle_ttl_evictions_total: u64,
    /// When this `HostingCache` instance was constructed. Used to enforce
    /// [`IDLE_EVICTION_STARTUP_GRACE`] so restarted nodes do not shed persisted
    /// contracts before peer connections, subscriptions, and `NeighborHosting`
    /// views settle.
    created_at: Instant,
    /// Memory budget for what hosted contracts hold in RAM (#5325, #5647):
    /// the resident-overhead pressure axis, composed into the same
    /// over-budget decision as `budget_bytes`. Defaults to
    /// [`default_resident_overhead_budget_bytes`] at construction;
    /// test-settable via [`Self::set_resident_overhead_budget_bytes`].
    resident_overhead_budget_bytes: u64,
    /// Sum of [`Self::interest_bytes_provider`] over the hosted set, as of the
    /// last [`Self::refresh_interest_bytes`] (each sweep), minus the bytes of
    /// any contract evicted since. Cached because summing it walks the whole
    /// hosted set, which is too much for the per-access path.
    interest_bytes_total: u64,
    /// Bytes the interest manager holds for one contract (its neighbours'
    /// summaries plus their entries): `InterestManager::resident_bytes_for`,
    /// installed by `HostingManager`. `None` until installed (and in unit
    /// tests that do not install one), which counts as 0.
    interest_bytes_provider: Option<InterestBytesProvider>,
    /// Monotonic count of evictions where resident-overhead pressure
    /// (`resident_overhead_bytes() > resident_overhead_budget_bytes`)
    /// was active at decision time (#5325). May overlap with
    /// [`Self::budget_evictions_total`] when both axes are simultaneously over
    /// budget — this is a diagnostic overlay, not a disjoint reason code. The
    /// field falsifier for this axis: nonzero on a peer means the memory
    /// hosted contracts hold, not just state bytes, is shaping retention. See
    /// [`HostingCacheStats::resident_overhead_evictions_total`].
    resident_overhead_evictions_total: u64,
    /// See [`HostingCacheStats::resident_overhead_eviction_deferrals_total`].
    resident_overhead_eviction_deferrals_total: u64,
    /// Current window of the resident-only eviction rate cap (#6632); `None`
    /// until the first resident-only eviction decision.
    resident_eviction_window: Option<ResidentEvictionWindow>,
    /// Monotonic sum of the resident bytes charged to contracts evicted while
    /// resident-overhead pressure was active (#5647): [`HOSTED_ENTRY_BYTES`]
    /// plus the entry's charged interest bytes, per victim. See
    /// [`HostingCacheStats::resident_overhead_evicted_charged_bytes_total`].
    resident_overhead_evicted_charged_bytes_total: u64,
    /// Wall-clock timestamp of when the resident-overhead bytes FIRST
    /// crossed [`Self::resident_overhead_budget_bytes`], continuously (#5325
    /// PR review, Must-Fix #1). `None` whenever the raw reading is at or
    /// under budget. This is what makes resident-overhead pressure a
    /// SUSTAINED trigger — mirroring the #4861 cost-pressure precedent
    /// (`.claude/rules/hosting-invariants.md` invariant 3: "a single burst
    /// never triggers... sustained across at least half the cost window") —
    /// rather than a bare instantaneous comparison, so a burst of incoming
    /// summaries does not shed contracts on the first sweep that sees it. See [`Self::resident_overhead_over_budget`].
    resident_overhead_breach_since: Option<Instant>,
    eviction_victim_counts: [[u64; STATE_SIZE_BUCKET_COUNT]; 3],
    eviction_victim_bytes: [[u64; STATE_SIZE_BUCKET_COUNT]; 3],
    /// Monotonic hosting-BEGIN counts by [`HostingCause`]. Incremented ONLY by
    /// the two insert branches (`record_access_with_demand`'s not-cached arm and
    /// `load_persisted_entry_with_demand`'s insert), so it counts transitions
    /// into hosting and nothing else. See
    /// [`HostingCacheStats::hosting_begins`].
    hosting_begins: [u64; HostingCause::COUNT],
    /// Contracts recently evicted by [`Self::evict_cost_pressure`], mapped to
    /// their eviction timestamp. Passive `TransitGet` caching checks this map
    /// to avoid immediately re-admitting a zero-subscriber storm contract,
    /// while genuine local demand (`ClientGet`, PUT, SUBSCRIBE) clears the
    /// entry on insert. Bounded by [`MAX_COST_EVICTION_QUARANTINE_ENTRIES`] and
    /// [`COST_EVICTION_QUARANTINE_TTL`].
    cost_eviction_quarantine: crate::util::DecisionHashMap<ContractInstanceId, Instant>,
    /// Time source for testability
    time_source: T,
}

/// The canonical eviction **victim ordering** (subscriber-primary, #4642).
///
/// Given the four ranking components of two hosted-contract candidates —
/// `local_subscription_count`, `downstream_subscriber_count`, `recency_seq`,
/// and the `ContractKey` — returns the [`Ordering`](std::cmp::Ordering) that
/// sorts them ascending by
/// `(local_subscription_count, downstream_subscriber_count, recency_seq, key_bytes)`:
///
/// 1. fewest **local client subscriptions** first — a contract THIS node's own
///    client is subscribed to is evicted LAST (Ian's confirmed ordering, #4642);
/// 2. then fewest **downstream subscribers** (forwarded demand);
/// 3. then lowest **eviction recency** (`recency_seq`, a tiebreak — NOT a
///    primary key). That clock is set by a real GET or PUT, and also by
///    [`HostingCache::record_abandonment`] at subscription termination;
///    subscription-renewal traffic must not refresh it;
/// 4. then contract-key bytes as a final deterministic tiebreak.
///
/// The candidate that sorts FIRST under this order is the one evicted first. A
/// locally-subscribed contract is ordered LAST but NOT absolutely pinned: in the
/// extreme where every eligible contract carries a local subscription and the
/// peer is still over budget, the lowest-recency local one IS the victim
/// (accepted last resort — see [`HostingCache::evict_over_budget`] and
/// hosting-invariants invariant 3).
///
/// This is the single reusable entry point for eviction ranking:
/// [`HostingCache::evict_over_budget`] sorts victims with it. Do NOT re-add
/// distance to this key — its causal pull on demand already flows through the
/// subscriber counts via keyward routing gravity, and byte-only / distance-based
/// eviction are the anti-patterns the hosting-invariants rule exists to keep out
/// (see `.claude/rules/hosting-invariants.md`).
pub(crate) fn victim_order(
    a: (usize, usize, u64, &ContractKey),
    b: (usize, usize, u64, &ContractKey),
) -> std::cmp::Ordering {
    let (a_local, a_down, a_seq, a_key) = a;
    let (b_local, b_down, b_seq, b_key) = b;
    a_local
        .cmp(&b_local)
        .then_with(|| a_down.cmp(&b_down))
        .then_with(|| a_seq.cmp(&b_seq))
        .then_with(|| a_key.as_bytes().cmp(b_key.as_bytes()))
}

// =============================================================================
// Cost-pressure eviction (cost-aware eviction, #4861)
// =============================================================================
//
// The byte budget above measures on-disk STATE bytes only, so a tiny contract
// that burns the node's update-work capacity (WASM CPU on every apply and
// every per-target send, per-message overhead on every broadcast) never
// creates eviction pressure: the #4861 storm contract was 121 bytes of state
// holding ~58% of a gateway's broadcast capacity with ZERO subscribers, and
// the byte-gated sweep never ran. Cost pressure closes that gap: the periodic
// sweep additionally reads the per-contract attributed cost rates from the
// topology meter — `ExecCpuMicros` (apply + probe + per-target
// summarize/delta WASM), `BroadcastFanoutCost` (the actual per-send payload
// bytes put on the wire, charged on real delivery only — the uplink-volume
// dimension), and `BroadcastMessagesSent` (per-peer send COUNT,
// the per-send-overhead dimension and the load-bearing storm signal: a
// tiny-payload high-frequency storm is invisible in bytes but reads its true
// message rate here) — and, when the node's total update-work on an axis is
// above a modest absolute floor AND some zero-demand contract holds more than
// [`COST_SHARE_THRESHOLD`] of it, sheds that contract, even while comfortably
// under the byte budget.
//
// The trigger is deliberately SCALE-FREE (a share of the node's own observed
// work, not an absolute capacity number) so day one needs no per-hardware
// calibration; the absolute floors only keep an idle node from evicting the
// one contract that does any work at all. Two guards keep it honest:
// SUSTAINED pressure (the meter read admits a contract into candidacy only
// once its true windowed rate has stayed at or above the axis floor
// continuously for at least half the cost window, so neither a below-floor
// keep-alive trickle nor a single large fan-out burst can mass-evict — see
// `Meter::contract_cost_rates`) and
// the saturated-buffer true-rate fix (a full sample ring divides by its
// actual span, so a sustained high-frequency storm's real rate is
// representable instead of being count-truncated below the floor).
//
// Candidacy is restricted to ZERO-DEMAND contracts in invariant 3's full
// sense: `local_subs == 0 && downstream_subs == 0` AND no genuine GET/PUT
// within the cost window AND no local-client access within the reconciliation
// renewal lease (`SUBSCRIPTION_LEASE_DURATION` — so the cost sweep never sheds
// a contract the renewal loop still leases, including for one lease window
// after a restart) AND `attributed_cost > 0`. A SUBSCRIBED contract is
// NEVER a cost-eviction candidate, and neither is an actively-read one (the
// never-subscribed-but-read River UI-container class) — the subscriber-
// primary tiers of [`victim_order`] are not reordered by cost (cost breaks
// ties only WITHIN the zero-demand tier), and the #4296 "River room evicted
// for being popular" false positive is unreachable by construction, not
// merely unlikely. A storm contract stays evictable because its only
// activity is its own UPDATE churn, which never counts as genuine access.
// See `.claude/rules/hosting-invariants.md` invariant 3.

/// Share of the node's total attributed update-work on one cost axis above
/// which a single zero-demand contract is considered a cost offender. The
/// scale-free half of the cost-pressure trigger.
pub(crate) const COST_SHARE_THRESHOLD: f64 = 0.25;

/// Absolute floor for the node-total `ExecCpuMicros` rate (µs of WASM
/// `update_state` execution per second) below which the CPU axis never
/// triggers cost pressure. 50_000 µs/s = 5% of one core spent applying
/// contract updates, sustained across the meter window — a node doing less
/// update work than that is not under CPU pressure regardless of shares.
/// Day-one calibration; the scale-free share above is the primary signal.
pub(crate) const EXEC_CPU_PRESSURE_FLOOR_MICROS_PER_SEC: f64 = 50_000.0;

/// Absolute floor for the node-total `BroadcastFanoutCost` rate (payload
/// bytes × target count per second) below which the fan-out axis never
/// triggers cost pressure. 128 KiB/s of intended fan-out egress (~1 Mbit/s)
/// is a modest but real share of a small peer's uplink. Day-one calibration;
/// the scale-free share above is the primary signal.
pub(crate) const BROADCAST_FANOUT_PRESSURE_FLOOR_BYTES_PER_SEC: f64 = 128.0 * 1024.0;

/// Absolute floor for the node-total `BroadcastMessagesSent` rate (per-peer
/// broadcast messages per second) below which the message-COUNT axis never
/// triggers cost pressure.
///
/// This axis is the load-bearing storm signal (#4861): the observed
/// production profile — a 121-byte contract fanning to ~58 co-hosts at
/// ~36 per-peer sends/s, sustained — reads as only ~4 KB/s on the byte axis
/// (~30x under its floor) while dominating the gateway's real broadcast
/// capacity through per-send overhead (syscall/encryption/queue work +
/// per-target summarize WASM). Counted as MESSAGES it reads as its true
/// ~36/s, comfortably over this floor. Calibration: 10 msgs/s sustained
/// across the 5-min window = 3000 sends of overhead — real load on any
/// hardware — while a lightly-used legitimate contract (a chat room fanning
/// a few updates a minute to a handful of peers) stays well under 1/s.
pub(crate) const BROADCAST_MESSAGES_PRESSURE_FLOOR_PER_SEC: f64 = 10.0;

/// Minimum averaging window for the cost-rate reads feeding the trigger.
/// A lone burst (one big fan-out reported moments before the sweep) is
/// amortized over at least this window instead of the meter's 1-second
/// clamp, so only load SUSTAINED across the window registers as pressure.
/// See `RunningAverage::windowed_rate`.
pub(crate) const COST_RATE_MIN_WINDOW: Duration = Duration::from_secs(300);

/// How long a contract shed by [`HostingCache::evict_cost_pressure`] is
/// quarantined against passive `TransitGet` re-admission. Direct client demand
/// (`ClientGet`), PUTs, and active subscriptions bypass and clear the entry.
pub(crate) const COST_EVICTION_QUARANTINE_TTL: Duration = Duration::from_secs(30 * 60);

/// Hard upper bound on entries retained in `cost_eviction_quarantine`.
pub(crate) const MAX_COST_EVICTION_QUARANTINE_ENTRIES: usize = 1024;

/// Node-level attributed-cost snapshot for ONE cost axis, handed to the
/// sweep by the caller (`Ring` reads the topology meter — see
/// `Ring::hosting_cost_pressure_axes`; this module never touches the meter).
#[derive(Debug, Clone)]
pub(crate) struct CostAxisPressure {
    /// Axis name for logs/telemetry (e.g. `"exec_cpu_micros_per_sec"`).
    pub axis: &'static str,
    /// Node-total attributed rate across ALL contracts (axis units per
    /// second), the denominator of the share test.
    pub total_rate: f64,
    /// Absolute floor: at or below this total the axis never triggers.
    pub floor: f64,
    /// Per-contract attributed rates (axis units per second). Contracts
    /// absent from the map have zero attributed cost. Pre-filtered by the
    /// meter read to SUSTAINED sources only: a contract appears here only once
    /// its true windowed rate has stayed at or above the axis floor
    /// continuously for at least half the cost window (a >60s report-silence
    /// gap-resets the run), so neither a below-floor keep-alive trickle nor a
    /// single large burst is ever a candidate. A deliberate metering limit: a
    /// source reporting fewer than one sample per 60s on an axis never counts
    /// as sustained on it (a real storm's cadence is far denser, and the byte
    /// budget backstops slow-large profiles). Every positive-rate contract
    /// still counts in [`Self::total_rate`].
    pub rates: std::collections::HashMap<freenet_stdlib::prelude::ContractInstanceId, f64>,
}

/// Assemble the three cost-pressure axes from `(total_rate, per_contract)`
/// meter reads, binding each to its floor constant. Shared by
/// `Ring::hosting_cost_pressure_axes` (production) and the storm-frequency
/// integration test, so the test exercises the same axis assembly the sweep
/// uses.
pub(crate) type ContractCostRead = (
    f64,
    std::collections::HashMap<freenet_stdlib::prelude::ContractInstanceId, f64>,
);

pub(crate) fn build_cost_axes(
    exec_cpu: ContractCostRead,
    fanout_bytes: ContractCostRead,
    messages: ContractCostRead,
) -> Vec<CostAxisPressure> {
    vec![
        CostAxisPressure {
            axis: "exec_cpu_micros_per_sec",
            total_rate: exec_cpu.0,
            floor: EXEC_CPU_PRESSURE_FLOOR_MICROS_PER_SEC,
            rates: exec_cpu.1,
        },
        CostAxisPressure {
            axis: "broadcast_fanout_bytes_per_sec",
            total_rate: fanout_bytes.0,
            floor: BROADCAST_FANOUT_PRESSURE_FLOOR_BYTES_PER_SEC,
            rates: fanout_bytes.1,
        },
        CostAxisPressure {
            axis: "broadcast_messages_per_sec",
            total_rate: messages.0,
            floor: BROADCAST_MESSAGES_PRESSURE_FLOOR_PER_SEC,
            rates: messages.1,
        },
    ]
}

/// The cost-eviction candidacy predicate: only a contract with ZERO demand
/// may be shed by cost pressure, where zero demand means no local client
/// subscriptions AND no downstream subscribers AND no recent demand
/// (`recently_accessed == false` — the caller passes true for a genuine
/// GET/PUT within the cost window OR a local-client access within the
/// reconciliation renewal lease; see [`HostingCache::evict_cost_pressure`]) —
/// matching invariant 3's demand definition, which includes reads. A
/// subscribed contract is
/// NEVER a candidate, and neither is an actively-read/written one (the
/// never-subscribed-but-read River UI-container class invariant 3 protects) —
/// by construction, not by ranking — so cost pressure cannot reorder the
/// subscriber-primary tiers of [`victim_order`] and cannot touch read-hot
/// contracts. A storm contract stays evictable because its only activity is
/// its own UPDATE churn, which deliberately never counts as genuine access.
/// The rate must also be strictly positive (cost pressure is not a generic
/// zero-subscriber purge). NaN-safe: a NaN rate fails `> 0.0`.
pub(crate) fn cost_eviction_candidate(
    local_subs: usize,
    downstream_subs: usize,
    attributed_rate: f64,
    recently_accessed: bool,
) -> bool {
    local_subs == 0 && downstream_subs == 0 && !recently_accessed && attributed_rate > 0.0
}

// =============================================================================
// Idle-contract TTL eviction
// =============================================================================

/// Minimum idle age (7 days) without GET, PUT, SUBSCRIBE, live local-client
/// access, or subscription abandonment before a zero-subscriber contract is
/// eligible for proactive idle-TTL eviction.
///
/// Seven days clears normal human lulls (weekends, short trips, and low-traffic
/// read-only sites) while still allowing long-lived transit nodes and gateways
/// to shed genuinely dormant contracts.
pub(crate) const IDLE_CONTRACT_TTL: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// Post-startup grace window (15 minutes, 3x `INTEREST_HEARTBEAT_INTERVAL`)
/// during which [`HostingCache::evict_idle_ttl`] does not evict any contract,
/// giving restarted nodes time to re-establish connections, local client
/// subscriptions, and `NeighborHosting` views.
///
/// Note: in production sweeps, [`MIN_CO_HOST_CONNECTION_AGE_FOR_IDLE_EVICTION`]
/// (6 hours) imposes an additional floor after restart before any neighbor can
/// satisfy closer-co-host quorum. This shorter grace remains a defense-in-depth
/// guard inside `HostingCache` itself.
pub(crate) const IDLE_EVICTION_STARTUP_GRACE: Duration = Duration::from_secs(15 * 60);

/// Minimum number of strictly closer connected co-hosts advertising the
/// contract before this peer may shed it via idle-TTL eviction.
///
/// Using strict ring-proximity `(distance, pub_key)` comparison forms a strict
/// total order: two peers can never mutually count each other as closer
/// co-hosts, and the 2 closest hosting replicas remain durable anchors while
/// farther transit/relay peers cleanly shed idle contracts.
pub(crate) const MIN_CLOSER_CO_HOSTS_FOR_IDLE_EVICTION: usize = 2;

/// Minimum continuous connection age (6 hours) a strictly closer neighbor must
/// maintain with this peer before it may count toward
/// [`MIN_CLOSER_CO_HOSTS_FOR_IDLE_EVICTION`].
///
/// Prevents transient nodes (laptops or short desktop sessions that overlap
/// online for a few minutes) from triggering always-on servers and gateways to
/// delete their copies of an idle contract.
pub(crate) const MIN_CO_HOST_CONNECTION_AGE_FOR_IDLE_EVICTION: Duration =
    Duration::from_secs(6 * 60 * 60);

/// Maximum contracts evicted by [`HostingCache::evict_idle_ttl_confirmed`] in
/// a single 60-second sweep, preventing bulk post-uptime/restart expiry storms
/// from flooding redb deletes, `HostingAnnounce` retractions, or
/// `ChangeInterests`.
pub(crate) const MAX_IDLE_EVICTIONS_PER_SWEEP: usize = 64;

/// Most contracts that resident-overhead pressure ALONE may shed per
/// [`RESIDENT_EVICTION_WINDOW`], NET of the contracts this peer began hosting
/// in the same window (#6632).
///
/// Without a cap, a drop in the resident-overhead budget is applied in one
/// pass: v0.2.172 (#6527) dropped desktop budgets to their 64 MiB floor and
/// the largest holders deleted 4k-30k hosted copies each within minutes of
/// upgrading. Paced at 64 a minute, a 30k-contract drop takes about eight
/// hours, long enough for the post-release hosting-capacity check to see it.
///
/// Net of admissions, because `evict_over_budget` also runs on every arrival
/// (`host_contract`): an eviction-only cap would let a peer admitting more than
/// 64 contracts a minute grow without bound while over budget. Offsetting
/// admissions keeps steady-state churn unthrottled and paces only the backlog.
///
/// Evictions where the state-byte (disk) axis is also over budget are not
/// capped, so disk use stays bounded, and neither is the
/// [`MemoryPressure::Overflow`] valve.
///
/// Consequences to keep in view:
/// - The hosted set shrinks by up to the cap NET per window whatever the
///   arrival rate: each arrival is offset by one eviction on top of the base
///   allowance. So a backlog of B excess contracts takes about
///   `B / MAX_RESIDENT_NET_EVICTIONS_PER_WINDOW` windows (30k: about eight
///   hours), and the peer stays over its resident budget for that long.
/// - Windows are fixed, not sliding, so up to twice the cap can go in quick
///   succession across a window boundary.
/// - Resident growth from neighbour summaries (`interest_bytes`) has no
///   matching admission, so shedding for it is paced too. That memory is
///   bounded by the summary trim, not by this cap.
///
/// Interim safeguard, not retention policy: it paces a shed without judging
/// whether the shed is warranted. Remove it when the resident-overhead proxy
/// stops driving eviction (the hosting-retention redesign, #6636).
pub(crate) const MAX_RESIDENT_NET_EVICTIONS_PER_WINDOW: u64 = 64;

/// Window over which [`MAX_RESIDENT_NET_EVICTIONS_PER_WINDOW`] applies. Measured
/// in elapsed time, never in passes: `evict_over_budget` runs on every arrival
/// as well as on the periodic sweep, so a per-pass cap would not bound the rate.
pub(crate) const RESIDENT_EVICTION_WINDOW: Duration = Duration::from_secs(60);

/// Accounting for the current [`RESIDENT_EVICTION_WINDOW`] (#6632).
#[derive(Clone, Copy, Debug)]
struct ResidentEvictionWindow {
    start: Instant,
    /// Total hosting begins (all causes) when the window opened; admissions in
    /// the window are the difference from the current total.
    begins_at_start: u64,
    /// Resident-only evictions taken in this window.
    evicted: u64,
    /// Whether this window has already logged that the cap paused eviction.
    /// Arrivals keep re-entering the eviction pass while the peer is over
    /// budget, so without this the pause line would be written per arrival.
    pause_logged: bool,
}

/// Minimum continuous duration (6 minutes, strictly longer than the 5-minute
/// `INTEREST_HEARTBEAT_INTERVAL` full-set `NeighborHosting` refresh) over which
/// an idle contract must retain its closer-co-host quorum before idle-TTL
/// eviction deletes it.
///
/// If a closer co-host pressure-evicted the contract and its retraction packet
/// was dropped, the 5-minute heartbeat full-set replacement clears the stale
/// advertisement before this window elapses, preventing deletion of the last
/// surviving replica on a stale view.
pub(crate) const IDLE_QUORUM_CONFIRMATION_WINDOW: Duration = Duration::from_secs(6 * 60);

impl<T: TimeSource> HostingCache<T> {
    /// Create a new hosting cache with the given byte budget.
    ///
    /// The resident-overhead budget (#5325) is NOT threaded through this
    /// constructor's signature — deliberately, to avoid churning every one of
    /// this type's call sites for a first cut. It is resolved internally from
    /// live RAM via [`default_resident_overhead_budget_bytes`], the same
    /// `min(host RAM, cgroup limit)` basis `budget_bytes`'s caller uses for
    /// the state-byte default. Tests that need a specific (typically tiny)
    /// resident-overhead budget call [`Self::set_resident_overhead_budget_bytes`]
    /// after construction, mirroring [`Self::set_budget_for_test`]. An
    /// operator override (e.g. a future `--max-hosting-resident-overhead`)
    /// would thread through the same way `--max-hosting-storage` does today —
    /// left as a follow-up unless field data shows the default needs tuning.
    pub fn new(budget_bytes: u64, time_source: T) -> Self {
        let created_at = time_source.now();
        Self {
            budget_bytes,
            current_bytes: 0,
            contracts: Default::default(),
            access_seq: 0,
            eviction_floor: 0.0,
            budget_evictions_total: 0,
            evictions_of_recently_read_total: 0,
            evicted_unread_total: 0,
            evicted_unread_age_secs_sum: 0,
            oom_valve_evictions_total: 0,
            subscribed_evictions_total: 0,
            cost_evictions_total: 0,
            idle_ttl_evictions_total: 0,
            created_at,
            resident_overhead_budget_bytes: default_resident_overhead_budget_bytes(),
            interest_bytes_total: 0,
            interest_bytes_provider: None,
            resident_overhead_evictions_total: 0,
            resident_overhead_eviction_deferrals_total: 0,
            resident_eviction_window: None,
            resident_overhead_evicted_charged_bytes_total: 0,
            resident_overhead_breach_since: None,
            eviction_victim_counts: [[0; STATE_SIZE_BUCKET_COUNT]; 3],
            eviction_victim_bytes: [[0; STATE_SIZE_BUCKET_COUNT]; 3],
            hosting_begins: [0; HostingCause::COUNT],
            cost_eviction_quarantine: Default::default(),
            time_source,
        }
    }

    /// Record a cost-pressure eviction in the bounded quarantine map so passive
    /// `TransitGet` relays do not immediately re-admit the shed contract.
    fn record_cost_eviction_quarantine(&mut self, id: ContractInstanceId, now: Instant) {
        if self.cost_eviction_quarantine.len() >= MAX_COST_EVICTION_QUARANTINE_ENTRIES
            && !self.cost_eviction_quarantine.contains_key(&id)
        {
            self.cost_eviction_quarantine
                .retain(|_, at| now.saturating_duration_since(*at) < COST_EVICTION_QUARANTINE_TTL);
            if self.cost_eviction_quarantine.len() >= MAX_COST_EVICTION_QUARANTINE_ENTRIES {
                if let Some(oldest) = self
                    .cost_eviction_quarantine
                    .iter()
                    .min_by(|(a_id, a_at), (b_id, b_at)| {
                        a_at.cmp(b_at)
                            .then_with(|| a_id.as_bytes().cmp(b_id.as_bytes()))
                    })
                    .map(|(k, _)| *k)
                {
                    self.cost_eviction_quarantine.remove(&oldest);
                }
            }
        }
        self.cost_eviction_quarantine.insert(id, now);
    }

    /// Whether `id` was recently shed by [`Self::evict_cost_pressure`] and is
    /// still within [`COST_EVICTION_QUARANTINE_TTL`].
    pub fn is_cost_eviction_quarantined(&self, id: &ContractInstanceId) -> bool {
        let now = self.time_source.now();
        self.cost_eviction_quarantine
            .get(id)
            .is_some_and(|at| now.saturating_duration_since(*at) < COST_EVICTION_QUARANTINE_TTL)
    }

    /// Record that this peer BEGAN hosting a contract, attributed to `cause`.
    ///
    /// Deliberately private and deliberately tiny: the only callers are the two
    /// branches that actually insert into `contracts`. Keeping the increment
    /// adjacent to the insert (rather than at a caller that inspects
    /// `is_new`, or that diffs `len()` before/after) is what stops the counter
    /// from silently absorbing refreshes — the failure mode
    /// `.claude/rules/bug-prevention-patterns.md` records for decision metrics.
    #[inline]
    fn note_hosting_begin(&mut self, cause: HostingCause) {
        self.hosting_begins[cause.index()] = self.hosting_begins[cause.index()].saturating_add(1);
    }

    /// Next monotonic access sequence number, stamped onto an entry on every
    /// access to give an exact least-recently-accessed eviction tiebreak.
    fn next_seq(&mut self) -> u64 {
        self.access_seq = self.access_seq.saturating_add(1);
        self.access_seq
    }

    fn record_eviction_victim(&mut self, reason: usize, size_bytes: u64) {
        let bucket = state_size_bucket(size_bytes);
        self.eviction_victim_counts[reason][bucket] =
            self.eviction_victim_counts[reason][bucket].saturating_add(1);
        self.eviction_victim_bytes[reason][bucket] =
            self.eviction_victim_bytes[reason][bucket].saturating_add(size_bytes);
    }

    /// Evict contracts while the cache is over budget, choosing victims
    /// **subscriber-primary**: ascending `(local_subscription_count,
    /// downstream_subscriber_count, recency_seq, key_bytes)` — fewest LOCAL
    /// client subscriptions first, then fewest downstream subscribers, then
    /// least-recent real GET, then a deterministic key-byte tiebreak (#4642
    /// subscriber-primary rework; Ian's confirmed ordering).
    ///
    /// `subscriber_counts(key)` is the caller's genuine-demand split
    /// `(local_client_subscriptions, downstream_subscribers)`; their sum is `0`
    /// exactly when the contract is NOT `contract_in_use`. There is NO `min_ttl`
    /// cold-start floor (dropped 2026-07-08); every entry is eligible, with a
    /// single op-scoped exception governed by `pressure`:
    ///
    /// - [`MemoryPressure::AtCapacity`] (the production value): every entry is
    ///   eligible EXCEPT `protected` — the op-scoped backstop guard. `protected`
    ///   is the contract whose in-flight access triggered this sweep (the just-
    ///   inserted key on the `record_access` path). Skipping it replaces the old
    ///   `min_ttl` age-0 guarantee that "the entry a call just inserted cannot be
    ///   evicted by that same call", so `host_contract` still guarantees the
    ///   contract is hosted on return. It is a backstop, not a pin: the just-
    ///   accessed key also has the highest `recency_seq`, so `victim_order` already
    ///   sorts it LAST — the skip only bites on an already-broken peer (invariant
    ///   3, decision 2026-07-08). Subscriber count is NOT a filter — it is the
    ///   ORDERING. A subscribed contract is ordered LAST but is NOT hard-pinned:
    ///   when nothing with fewer subscribers is eligible and the peer is still over
    ///   budget, the fewest-`(local, downstream)` subscribed contract IS evicted
    ///   (the accepted last resort). This is the change from the shipped #4720
    ///   code, which hard-filtered `subs == 0` (a hard pin).
    /// - [`MemoryPressure::Overflow`] (genuine-RAM-overflow corner — trigger
    ///   UNWIRED in production, see [`MemoryPressure`]): ALL entries are eligible,
    ///   INCLUDING `protected` (the op-scoped backstop is pierced), so the
    ///   fewest-subscriber contract is shed even out from under an in-flight op to
    ///   survive OOM. Not a separate ranking — the SAME `victim_order` — just a
    ///   wider eligibility set (hosting-invariants: "a corner of the same
    ///   eviction, not a separate valve").
    ///
    /// Any eviction whose victim was subscribed (`local + downstream >= 1` at
    /// decision time) increments [`Self::subscribed_evictions_total`] (the field
    /// falsifier) and is flagged `was_in_use` in the returned [`EvictedContract`]
    /// so the manager tears down its subscription state. Overflow-pressure
    /// evictions additionally increment [`Self::oom_valve_evictions_total`].
    ///
    /// Eviction stops as soon as both axes are back within budget, or, when
    /// resident overhead is the only axis over budget under
    /// [`MemoryPressure::AtCapacity`], when the per-window rate cap is spent
    /// ([`MAX_RESIDENT_NET_EVICTIONS_PER_WINDOW`], #6632): the ranking is the
    /// same, only paced. Returns the evicted contracts; the generation is
    /// captured atomically under the cache's write lock so the `EvictContract` deletion-time guard can detect a re-host
    /// that races with this eviction (see `RuntimePool::remove_contract`).
    ///
    /// do NOT revert to byte-only / recency-only LRU as the PRIMARY key — see
    /// hosting-invariants (byte-only eviction anti-pattern). Subscriber count is
    /// the demand-authorization signal: a subscribed contract is real demand and
    /// is shed only as a last resort. Real GET/PUT recency is a tiebreak among
    /// equal-subscriber contracts, not the primary key.
    fn evict_over_budget<G>(
        &mut self,
        subscriber_counts: &G,
        pressure: MemoryPressure,
        protected: Option<&ContractKey>,
    ) -> Vec<EvictedContract>
    where
        G: Fn(&ContractKey) -> (usize, usize),
    {
        // "Over budget" is true if EITHER the state-byte budget OR the
        // counted resident-overhead bytes (#5325, #5647) are exceeded — two
        // independent axes feeding the SAME eviction decision, not two
        // separate mechanisms. `resident_overhead_over_budget()` is O(1)
        // (the cached byte total against a stored budget), so this early
        // return stays cheap on the common in-budget path.
        if self.current_bytes <= self.budget_bytes && !self.resident_overhead_over_budget() {
            return Vec::new();
        }

        // Rate cap on resident-only evictions (#6632). Only the resident axis is
        // over budget here (the state-byte axis is within it), so if this
        // window's allowance is spent there is nothing this pass may do. Return
        // before the sweep-entry log below: a node paced through a large budget
        // drop stays over budget for hours, and that line would otherwise fire
        // on every arrival.
        let rate_capped = matches!(pressure, MemoryPressure::AtCapacity);
        let cap_now = self.time_source.now();
        if rate_capped
            && self.current_bytes <= self.budget_bytes
            && self.resident_eviction_allowance(cap_now) == 0
        {
            self.resident_overhead_eviction_deferrals_total = self
                .resident_overhead_eviction_deferrals_total
                .saturating_add(1);
            return Vec::new();
        }
        // While a window's allowance has been spent and its pause logged, every
        // arrival still re-enters this pass (its own admission adds one to the
        // allowance, so it evicts one victim). Those passes are routine pacing,
        // not news: keep them out of the log so an hours-long paced shed costs
        // a bounded number of lines per window rather than several per arrival.
        let paced_quietly = rate_capped
            && self.current_bytes <= self.budget_bytes
            && self
                .resident_eviction_window
                .is_some_and(|w| w.pause_logged);
        // Set when the rate cap, not the budget, ended this pass; suppresses the
        // op-scoped backstop warning below, which would otherwise read every
        // paced arrival as the pathological case.
        let mut stopped_by_rate_cap = false;

        // Visibility for the axis this run actually triggered on (#5325):
        // the hosting cache previously logged neither its budget nor its
        // current usage at any level, so an OOM investigation had no signal
        // to start from short of ad hoc field measurement. Only logged when
        // eviction actually runs (not on every no-op periodic sweep), so this
        // does not spam logs during normal in-budget operation.
        //
        // `info!`, NOT `debug!` (PR review Must-Fix #2): this crate builds
        // with `release_max_level_info` (`crates/core/Cargo.toml`), which
        // statically strips `debug!`/`trace!` out of release binaries
        // entirely — a `debug!` here would never appear on a deployed node,
        // silently reopening the exact observability gap #5325 complained
        // about. Existing precedent for a real, deployed-visible eviction
        // signal in this file is `warn!` (e.g. the cost-pressure eviction
        // line below); `info!` is the right level here since this fires once
        // per SWEEP (not once per evicted contract), so a chronically
        // over-budget node logs at most once per periodic-sweep cadence
        // (`CLEANUP_INTERVAL`, currently 5s), not a line per contract.
        if !paced_quietly {
            tracing::info!(
                current_bytes = self.current_bytes,
                budget_bytes = self.budget_bytes,
                contract_count = self.contracts.len(),
                resident_overhead_bytes = self.resident_overhead_bytes(),
                resident_overhead_budget_bytes = self.resident_overhead_budget_bytes,
                "hosting cache over budget; running eviction sweep"
            );
        }

        // Collect eviction-eligible entries with their ordering keys, then evict
        // lowest-priority first until back under budget (or until the resident
        // rate cap pauses a resident-only shed, #6632). O(n log n) per
        // over-budget event; n is the hosted-contract count (hundreds to ~1k),
        // and this only runs when actually over budget.
        //
        // Eligibility (no `min_ttl` floor since 2026-07-08 — every entry is
        // eligible) with one op-scoped exception:
        // - AtCapacity: skip the `protected` key (the op-scoped backstop guard).
        //   Subscriber count is the ORDERING, not a filter — a subscribed contract
        //   is ordered last but still eligible, so it is shed as a last resort when
        //   nothing zero-subscriber is eligible.
        // - Overflow (genuine-overflow corner): every entry, INCLUDING protected —
        //   pierce the op backstop to survive genuine RAM overflow.
        //
        // `subscriber_counts(key)` reads the unlocked subscription DashMaps, so
        // it is evaluated EXACTLY ONCE per entry here and reused for the (local,
        // downstream) sort key. Evaluating it once also fixes the captured
        // `was_in_use` flag atomically with the decision, so the manager's teardown
        // targets exactly the contracts this sweep decided to shed while in use (no
        // racy post-hoc `contract_in_use` re-read).
        let mut candidates: Vec<(ContractKey, usize, usize, u64)> = self
            .contracts
            .iter()
            .filter_map(|(key, entry)| {
                let eligible = match pressure {
                    // Op-scoped backstop: never evict the contract whose in-flight
                    // access triggered this sweep. Only trips on an already-broken
                    // peer because `protected` also has the highest recency_seq.
                    //
                    // KNOWN invariant-3 divergence (tracked in #4735, deferred): in
                    // the corner where the cache is at budget and EVERY incumbent is
                    // subscribed, excluding a zero-subscriber `protected` newcomer
                    // from the candidate set forces the victim to be a subscribed
                    // incumbent — the INVERSE of invariant 3's emergent refusal,
                    // which says the fewest-subscriber contract (the newcomer) is the
                    // one that should be refused, never displacing a 2+-subscriber
                    // incumbent. The correct fix needs `host_contract` to signal
                    // "served but not retained" so a zero-subscriber op doesn't have
                    // to be protected here; until then this is left as-is (comment
                    // only, no behavior change) — see #4735.
                    MemoryPressure::AtCapacity => protected != Some(key),
                    MemoryPressure::Overflow => true,
                };
                if !eligible {
                    return None;
                }
                let (local, downstream) = subscriber_counts(key);
                Some((*key, local, downstream, entry.recency_seq))
            })
            .collect();

        // Ascending by local subscriptions (fewest first), then downstream
        // subscribers, then recency_seq (least-recently real-GET first), then
        // contract-key bytes as a final deterministic tiebreak. `victim_order`
        // is the canonical ranking (Ian's confirmed ordering, #4642).
        candidates.sort_by(|a, b| victim_order((a.1, a.2, a.3, &a.0), (b.1, b.2, b.3, &b.0)));

        // Only used by the unread-seed age falsifier below.
        let now = self.time_source.now();
        let mut evicted = Vec::new();
        for (key, local, downstream, _seq) in candidates {
            // Stop as soon as BOTH axes clear (#5325): a resident-overhead-only
            // sweep must keep evicting past the point where state bytes alone
            // would already look fine, and vice versa.
            if self.current_bytes <= self.budget_bytes && !self.resident_overhead_over_budget() {
                break; // back under budget on both axes, stop evicting
            }
            // Captured BEFORE removal: the resident-overhead bytes drop once
            // this victim is removed, so whether resident pressure was the
            // reason THIS victim was shed must be read against the
            // pre-removal total. Same reasoning for the state-byte axis,
            // captured alongside for the per-victim log line below.
            let resident_pressure_active = self.resident_overhead_over_budget();
            let state_byte_pressure_active = self.current_bytes > self.budget_bytes;
            // Only an eviction that resident pressure ALONE is driving counts
            // against the rate cap (#6632); disk-budget evictions stay uncapped.
            let resident_only =
                rate_capped && resident_pressure_active && !state_byte_pressure_active;
            if resident_only && self.resident_eviction_allowance(cap_now) == 0 {
                self.resident_overhead_eviction_deferrals_total = self
                    .resident_overhead_eviction_deferrals_total
                    .saturating_add(1);
                // At most once per window: arrivals offset by an eviction reach
                // this point on every pass while the peer is over budget.
                let first_pause = self
                    .resident_eviction_window
                    .as_mut()
                    .is_some_and(|w| !std::mem::replace(&mut w.pause_logged, true));
                if first_pause {
                    tracing::info!(
                        contract_count = self.contracts.len(),
                        resident_overhead_bytes = self.resident_overhead_bytes(),
                        resident_overhead_budget_bytes = self.resident_overhead_budget_bytes,
                        window_secs = RESIDENT_EVICTION_WINDOW.as_secs(),
                        max_net_evictions = MAX_RESIDENT_NET_EVICTIONS_PER_WINDOW,
                        "resident-overhead eviction paused by the per-window rate cap (#6632); \
                         the peer stays over its resident budget until later windows"
                    );
                }
                stopped_by_rate_cap = true;
                break;
            }
            if let Some(entry) = self.contracts.remove(&key) {
                if resident_only {
                    if let Some(window) = self.resident_eviction_window.as_mut() {
                        window.evicted = window.evicted.saturating_add(1);
                    }
                }
                let was_in_use = local + downstream > 0;
                self.current_bytes = self.current_bytes.saturating_sub(entry.size_bytes);
                self.interest_bytes_total = self
                    .interest_bytes_total
                    .saturating_sub(entry.interest_bytes);
                self.budget_evictions_total = self.budget_evictions_total.saturating_add(1);
                if resident_pressure_active {
                    self.resident_overhead_evictions_total =
                        self.resident_overhead_evictions_total.saturating_add(1);
                    self.resident_overhead_evicted_charged_bytes_total = self
                        .resident_overhead_evicted_charged_bytes_total
                        .saturating_add(HOSTED_ENTRY_BYTES.saturating_add(entry.interest_bytes));
                    // Per-eviction observability for the resident-overhead axis
                    // specifically (#5325 PR review — Ian's soak-test concern):
                    // Must-Fix #1 controls HOW FAST evictions happen; this line
                    // is what lets a human watching the upcoming soak tests
                    // (nova try.freenet.org + framework) judge WHETHER they were
                    // the right contracts — spot-check that this axis is
                    // shedding zero/low-demand contracts, not ones other peers
                    // or users still depend on. The existing subscriber-primary
                    // `victim_order` is what actually protects demanded
                    // contracts; this line is purely so that protection is
                    // externally verifiable, not just trusted. `info!`, not
                    // `debug!` — same `release_max_level_info` release-strip
                    // trap as Must-Fix #2 (see the sweep-entry log above).
                    let last_genuine_access_secs_ago = entry
                        .last_genuine_access
                        .map(|at| now.saturating_duration_since(at).as_secs());
                    // A subscribed victim is logged even while pacing quietly:
                    // shedding real demand is exactly what this line exists to
                    // make visible.
                    if !paced_quietly || was_in_use {
                        tracing::info!(
                            contract = %key,
                            local_subscriptions = local,
                            downstream_subscribers = downstream,
                            read_count = entry.read_count,
                            last_genuine_access_secs_ago,
                            state_bytes = entry.size_bytes,
                            interest_bytes = entry.interest_bytes,
                            state_byte_pressure_also_active = state_byte_pressure_active,
                            "resident-overhead pressure evicted a contract (#5325) — \
                             local_subscriptions/downstream_subscribers should be 0 \
                             and last_genuine_access_secs_ago should be large (or \
                             absent = never accessed this run) for this to be a \
                             correct, low-demand victim"
                        );
                    }
                }
                self.record_eviction_victim(usize::from(was_in_use), entry.size_bytes);
                // Field falsifier for the single riskiest new behavior: shedding a
                // subscribed contract. Counted by the captured subscriber split
                // (not by pressure), so it covers the normal AtCapacity last-resort
                // shed AND the Overflow valve. The `was_in_use` flag on the
                // returned tuple drives the manager's subscription teardown.
                if was_in_use {
                    self.subscribed_evictions_total =
                        self.subscribed_evictions_total.saturating_add(1);
                }
                // Count OOM-valve evictions by PRESSURE (any eviction under
                // Overflow), not by the victim's subscriber count. Gating on
                // `pressure == Overflow` is airtight: it cannot be perturbed by a
                // concurrent subscription change, so the "stays 0 in the field
                // while the Overflow trigger is unwired" guarantee holds by
                // construction. (Overflow's only remaining special power is
                // piercing the op-scoped backstop; AtCapacity already sheds
                // subscribed contracts, tracked by `subscribed_evictions_total`.)
                if matches!(pressure, MemoryPressure::Overflow) {
                    self.oom_valve_evictions_total =
                        self.oom_valve_evictions_total.saturating_add(1);
                }
                if entry.read_count >= 2 {
                    self.evictions_of_recently_read_total =
                        self.evictions_of_recently_read_total.saturating_add(1);
                }
                if entry.read_count == 0 && entry.seeded_this_run {
                    // A genuine fresh-this-run PUT seed evicted before its first
                    // reader — the PUT-durability falsifier. Record it and its
                    // age (bounded by `budget_evictions_total`, the shared
                    // denominator) so the field can tell whether seeds die young.
                    // `seeded_this_run` excludes reloaded entries, whose restart
                    // reset of read_count/inserted_at would otherwise fake an
                    // "unread seeds die instantly" spike on every restart.
                    self.evicted_unread_total = self.evicted_unread_total.saturating_add(1);
                    let age_secs = now.saturating_duration_since(entry.inserted_at).as_secs();
                    self.evicted_unread_age_secs_sum =
                        self.evicted_unread_age_secs_sum.saturating_add(age_secs);
                }
                // Greedy-Dual aging: ratchet the demoted `eviction_floor`
                // telemetry up to the victim's `keep_score` (never down). This is
                // retained for telemetry continuity only — eviction no longer
                // orders by keep_score/floor (see the module + evict_over_budget
                // docs); it is scheduled for deletion with the rest of the demand
                // machinery once subscriber-primary is field-validated (#4642).
                if entry.keep_score > self.eviction_floor {
                    self.eviction_floor = entry.keep_score;
                }
                evicted.push(EvictedContract {
                    key,
                    write_generation: entry.write_generation,
                    was_in_use,
                });
            }
        }

        // Op-scoped backstop tripwire (invariant 3, decision 2026-07-08): under
        // AtCapacity we refused to evict `protected` (the op-scoped guard). If that
        // refusal leaves us still over budget with `protected` still resident, the
        // peer is in the corner the invariant calls out — a recency-reset contract
        // we would otherwise have to evict mid-op. On a healthy peer this never
        // fires: `protected` sorts LAST by recency, so everything else evicts first
        // and clears the budget before we would reach it. It CAN fire on an already-
        // over-capacity peer (e.g. a just-inserted contract larger than the whole
        // budget); genuine RAM overflow arrives as `Overflow`, which pierces the
        // backstop. Not a `debug_assert!`: the "contract larger than budget" corner
        // is legitimate (the old `min_ttl` age-0 gate left the same state silently),
        // so we surface it as a warning rather than panicking debug builds.
        if self.current_bytes > self.budget_bytes || self.resident_overhead_over_budget() {
            if let Some(protected_key) = protected {
                if matches!(pressure, MemoryPressure::AtCapacity)
                    && !stopped_by_rate_cap
                    && self.contracts.contains_key(protected_key)
                {
                    tracing::warn!(
                        contract = %protected_key,
                        current_bytes = self.current_bytes,
                        budget_bytes = self.budget_bytes,
                        resident_overhead_bytes = self.resident_overhead_bytes(),
                        resident_overhead_budget_bytes = self.resident_overhead_budget_bytes,
                        over_by = self.current_bytes.saturating_sub(self.budget_bytes),
                        "op-scoped backstop kept an in-flight contract while still over \
                         budget (pathological — a genuine RAM-overflow signal would pierce \
                         this via Overflow)",
                    );
                }
            }
        }

        evicted
    }

    /// Record an access to a contract, adding or refreshing it in the cache.
    ///
    /// If the contract is already cached, this refreshes its LRU position and timestamp.
    /// If not cached, this adds it and evicts old contracts if necessary.
    ///
    /// Returns a `RecordAccessResult` containing:
    /// - `is_new`: Whether this contract was newly added (vs. refreshed existing)
    /// - `evicted`: `(ContractKey, write_generation)` pairs for contracts
    ///   evicted to make room. The generation is captured atomically under
    ///   the cache's write lock so the `EvictContract` deletion-time guard
    ///   can detect a re-host that occurred after this call returned.
    ///
    /// The entry this call just inserted is passed to `evict_over_budget` as the
    /// op-scoped `protected` key, so it can never be evicted by the same call
    /// (replacing the old `min_ttl` age-0 guarantee, now that `min_ttl` is gone).
    /// It also carries the highest `recency_seq`, so it sorts LAST regardless.
    /// Subscriber count ORDERS victims, it does not pin them: a contract with
    /// `subscriber_count(key) >= 1` (an active client subscription or downstream
    /// subscriber) is evicted LAST and survives while any contract with fewer
    /// subscribers is eligible, but when the cache is still over budget and nothing
    /// fewer-subscriber is eligible, the fewest-subscriber contract IS shed as a
    /// last resort — even a subscribed one. When that happens the returned
    /// `EvictedContract::was_in_use` flag is set so the caller tears down the
    /// subscription state and reclaims the on-disk state (see
    /// `HostingManager::teardown_evicted_in_use_contract`). This is the change
    /// from the shipped #4720 code, which hard-pinned subscribed contracts. The
    /// OOM valve ([`MemoryPressure::Overflow`], trigger unwired) adds only one
    /// extra power: it ALSO pierces the op-scoped backstop; a fresh insert always
    /// uses `AtCapacity`.
    ///
    /// `write_generation` is the current state-write generation for this
    /// contract (from `HostingManager::state_generation`). It is stored on
    /// the freshly-inserted/refreshed `HostedContract` so that when this
    /// entry is later evicted, its `write_generation` snapshot travels
    /// with the `EvictContract` event and is compared against the
    /// then-current generation at deletion time.
    // Neutral-demand convenience wrapper. Production always goes through
    // `record_access_with_demand` (the `HostingManager` supplies the
    // proximity-prior estimate AND the real `HostingCause`), so in a non-test
    // build this wrapper is unused; it is retained for callers/tests that have
    // no demand estimate. Hosting begins through it are attributed
    // `HostingCause::Other` — see that variant's doc: a nonzero `Other` in the
    // field means a production path lost its attribution.
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn record_access<G>(
        &mut self,
        key: ContractKey,
        size_bytes: u64,
        access_type: AccessType,
        write_generation: u64,
        subscriber_counts: G,
    ) -> RecordAccessResult
    where
        G: Fn(&ContractKey) -> (usize, usize),
    {
        // Neutral demand: the demoted proximity-prior term (telemetry only). The
        // eviction order is subscriber-primary + real-GET recency regardless.
        // This wrapper is used by callers that have no demand estimate (and by
        // the cache's own unit tests); `HostingManager` uses
        // `record_access_with_demand` to supply the proximity-prior estimate.
        self.record_access_with_demand(
            key,
            size_bytes,
            access_type,
            write_generation,
            NEUTRAL_DEMAND,
            HostingCause::Other,
            subscriber_counts,
        )
    }

    /// Like [`record_access`](Self::record_access) but with an explicit
    /// `predicted_demand` for the demoted (telemetry-only) demand estimate.
    ///
    /// Semantics by access kind:
    /// - **New entry (any kind):** inserted with the caller's `predicted_demand`
    ///   (telemetry). A GET/SUBSCRIBE counts as one read (`read_count = 1`); a
    ///   PUT is a SEED (`read_count = 0`). A GET or PUT (genuine client access)
    ///   stamps `recency_seq`; a SUBSCRIBE-only seed leaves it at 0.
    /// - **Existing entry, GET (real read):** stamp `recency_seq` to the
    ///   current frontier (this is the eviction recency refresh), bump
    ///   `read_count`, clear any abandonment, refresh the telemetry
    ///   `keep_score`. Returns an `observed_read_rate` training sample.
    /// - **Existing entry, SUBSCRIBE:** counts as a read for `read_count` /
    ///   telemetry, but does NOT stamp `recency_seq` — a subscription is not a
    ///   GET/PUT, so it must not refresh eviction recency (renewal traffic would
    ///   otherwise keep every subscribed contract equally fresh).
    /// - **Existing entry, PUT (seed only):** refresh recency-of-access/size/
    ///   generation, the stored `predicted_demand`, AND `recency_seq` (a PUT is
    ///   genuine client access — invariant 3, decision 2026-07-08), but no read
    ///   count and no `keep_score` refresh (a PUT is a write, not a read).
    ///
    /// `cause` is the hosting ATTRIBUTION (see [`HostingCause`]) and is consumed
    /// on the not-cached branch only, where it counts a hosting BEGIN. It has no
    /// effect on eviction, retention, or any returned value: this is
    /// observability, never policy.
    // 8 parameters: this is the single hosting-record chokepoint, and each
    // argument is an independent input the cache cannot derive (identity, size,
    // access kind, write generation, demand prior, attribution, subscriber
    // lookup). Bundling them into a struct would only move the same fields
    // behind one more name at every call site.
    #[allow(clippy::too_many_arguments)]
    pub fn record_access_with_demand<G>(
        &mut self,
        key: ContractKey,
        size_bytes: u64,
        access_type: AccessType,
        write_generation: u64,
        predicted_demand: f64,
        cause: HostingCause,
        subscriber_counts: G,
    ) -> RecordAccessResult
    where
        G: Fn(&ContractKey) -> (usize, usize),
    {
        let now = self.time_source.now();
        let seq = self.next_seq();
        let is_read = matches!(access_type, AccessType::Get | AccessType::Subscribe);
        // A real GET or PUT (genuine client access) refreshes the eviction recency
        // key (invariant 3, decision 2026-07-08). SUBSCRIBE / renewal traffic does
        // NOT, so it can't keep a contract artificially fresh.
        let resets_recency = matches!(access_type, AccessType::Get | AccessType::Put);

        if let Some(existing) = self.contracts.get_mut(&key) {
            // Already cached - update size if changed
            if existing.size_bytes != size_bytes {
                // Adjust byte accounting: add new size, subtract old size
                self.current_bytes = self
                    .current_bytes
                    .saturating_add(size_bytes)
                    .saturating_sub(existing.size_bytes);
                existing.size_bytes = size_bytes;
            }
            existing.last_accessed = now;
            existing.persisted_idle_overflow = Duration::ZERO;
            existing.last_persisted_access = Some(now);
            existing.idle_quorum_first_seen = None;
            existing.last_access_seq = seq;
            existing.access_type = access_type;
            // Refresh the generation snapshot: a re-access is a fresh
            // "I'm hosting this state" assertion, so its captured generation
            // should track the current state-write generation.
            existing.write_generation = write_generation;
            // Keep the stored demand estimate current so a later `touch`
            // (which has no estimator access) refreshes against the latest prior.
            existing.predicted_demand = predicted_demand;

            // A real GET or PUT refreshes the eviction recency key (a PUT is
            // genuine client access; SUBSCRIBE/renewal does not). The
            // wall-clock twin (`last_genuine_access`) feeds the cost-eviction
            // recency guard (#4861).
            if resets_recency {
                existing.recency_seq = seq;
                existing.last_genuine_access = Some(now);
            }

            let observed_read_rate = if is_read {
                // Read (GET/SUBSCRIBE): count it, clear any abandoned marker,
                // and refresh the demoted telemetry keep_score.
                existing.read_count = existing.read_count.saturating_add(1);
                existing.abandoned_at = None;
                existing.keep_score = self.eviction_floor + predicted_demand;
                Self::rate_sample(existing.read_count, now, existing.inserted_at)
            } else {
                // Seed (PUT) on an existing entry: recency already refreshed above
                // (genuine client access), but no read count and no telemetry
                // keep_score refresh (a PUT is a write, not a read).
                None
            };

            RecordAccessResult {
                is_new: false,
                evicted: Vec::new(),
                evicted_in_use: Vec::new(),
                // Filled by `HostingManager::record_contract_access` after the
                // teardown loop; empty here (refresh path evicts nothing).
                evicted_in_use_teardown: Vec::new(),
                observed_read_rate,
            }
        } else {
            // Not cached - insert the new entry first, then evict over-budget
            // entries. The new entry is passed to `evict_over_budget` as the
            // op-scoped `protected` key, so it is never evicted by this call
            // (under AtCapacity, which a fresh insert always uses) — the backstop
            // that replaces the old `min_ttl` age-0 guarantee.
            let contract = HostedContract {
                size_bytes,
                interest_bytes: 0,
                last_accessed: now,
                last_access_seq: seq,
                // A real GET or PUT (genuine client access) seeds the eviction
                // recency key at the current frontier; a SUBSCRIBE-only seed starts
                // at 0 (never client-accessed), so it sorts to evict first among
                // zero-subscriber entries.
                recency_seq: if resets_recency { seq } else { 0 },
                last_genuine_access: resets_recency.then_some(now),
                keep_score: self.eviction_floor + predicted_demand,
                predicted_demand,
                read_count: if is_read { 1 } else { 0 },
                inserted_at: now,
                // Fresh insert this run: a genuine live PUT/GET seed, so it is
                // eligible for the unread-seed falsifier (gated on read_count==0).
                seeded_this_run: true,
                access_type,
                local_client_access: false,
                local_client_last_access: None,
                write_generation,
                abandoned_at: None,
                persisted_idle_overflow: Duration::ZERO,
                last_persisted_access: Some(now),
                idle_quorum_first_seen: None,
            };
            self.contracts.insert(key, contract);
            self.cost_eviction_quarantine.remove(key.id());
            self.current_bytes = self.current_bytes.saturating_add(size_bytes);
            // THIS is the branch that begins hosting — the same branch that sets
            // `is_new = true` below. Counting here rather than at a caller is the
            // point: a caller-side increment would have to re-test `is_new`, and
            // the recurring regression is exactly that the re-test drifts (or is
            // dropped) and the counter starts including refreshes.
            self.note_hosting_begin(cause);

            // A fresh insert always evicts under AtCapacity: an insert never
            // constitutes genuine RAM overflow, so it must not pierce the op-scoped
            // backstop. The just-inserted `key` is the `protected` key, so this
            // call can never evict the contract it just added.
            //
            // KNOWN invariant-3 divergence (tracked in #4735, deferred): passing the
            // zero-subscriber newcomer as `protected` means that, when the cache is
            // at budget and every incumbent is subscribed, admitting this newcomer
            // sheds a subscribed incumbent — the inverse of invariant 3's emergent
            // refusal (the fewest-subscriber contract, i.e. the newcomer, should be
            // the one refused). The proper fix needs `host_contract` to distinguish
            // "served but not retained"; comment-only for now — see the matching note
            // on the `protected` skip in `evict_over_budget`.
            let evicted =
                self.evict_over_budget(&subscriber_counts, MemoryPressure::AtCapacity, Some(&key));

            // Split into the (key, generation) reclaim list (unchanged external
            // contract) and the in-use subset the manager must tear down. Under
            // the subscriber-primary ordering a fresh insert CAN now shed a
            // subscribed contract as a last resort, so `evicted_in_use` is no
            // longer always empty here.
            let evicted_in_use: Vec<ContractKey> = evicted
                .iter()
                .filter(|e| e.was_in_use)
                .map(|e| e.key)
                .collect();
            let evicted = evicted
                .into_iter()
                .map(|e| (e.key, e.write_generation))
                .collect();

            RecordAccessResult {
                is_new: true,
                evicted,
                evicted_in_use,
                // Filled by `HostingManager::record_contract_access` from the
                // teardown loop (this layer knows WHICH keys are in-use but not
                // the peer identities / client counts the manager tears down).
                evicted_in_use_teardown: Vec::new(),
                observed_read_rate: None,
            }
        }
    }

    /// Derive an observed read-rate (reads/second) sample from a contract's
    /// read count and residency. `None` when residency is non-positive (no
    /// elapsed time to divide by). Residency is floored at one second so a burst
    /// of quick reads can't produce an unbounded spike that would dominate the
    /// proximity-prior fit.
    fn rate_sample(read_count: u32, now: Instant, inserted_at: Instant) -> Option<f64> {
        let residency = now.saturating_duration_since(inserted_at);
        if residency.is_zero() {
            return None;
        }
        let residency_secs = residency.as_secs_f64().max(1.0);
        Some(read_count as f64 / residency_secs)
    }

    /// Mark a contract as accessed by a local client (HTTP/WebSocket).
    /// No-op if the contract is not in the cache.
    pub fn mark_local_client_access(&mut self, key: &ContractKey) {
        if let Some(existing) = self.contracts.get_mut(key) {
            let now = self.time_source.now();
            existing.local_client_access = true;
            existing.local_client_last_access = Some(now);
            existing.last_accessed = now;
            existing.persisted_idle_overflow = Duration::ZERO;
            existing.idle_quorum_first_seen = None;
        }
    }

    /// Look up the full [`ContractKey`] for a hosted `instance_id`.
    pub(crate) fn find_key_by_instance_id(
        &self,
        instance_id: &freenet_stdlib::prelude::ContractInstanceId,
    ) -> Option<ContractKey> {
        self.contracts
            .keys()
            .find(|k| k.id() == instance_id)
            .copied()
    }

    /// Clear any abandonment marker, persisted idle overflow, and pending
    /// idle-TTL quorum timer when a contract re-enters active subscription so
    /// the next subscriber departure starts a fresh post-abandonment TTL.
    pub(crate) fn clear_abandonment(&mut self, key: &ContractKey) {
        if let Some(existing) = self.contracts.get_mut(key) {
            existing.abandoned_at = None;
            existing.persisted_idle_overflow = Duration::ZERO;
            existing.idle_quorum_first_seen = None;
        }
    }

    /// Clear abandonment state for the hosted contract matching `instance_id`.
    pub(crate) fn clear_abandonment_by_instance_id(
        &mut self,
        instance_id: &freenet_stdlib::prelude::ContractInstanceId,
    ) {
        if let Some(key) = self.find_key_by_instance_id(instance_id) {
            self.clear_abandonment(&key);
        }
    }

    /// Return `true` (and advance `last_persisted_access` to `now`) when `key`
    /// is hosted and has not had its `last_access_ms` persisted within
    /// `min_interval`.
    pub(crate) fn take_access_persist_due(
        &mut self,
        key: &ContractKey,
        min_interval: Duration,
    ) -> bool {
        let now = self.time_source.now();
        let Some(existing) = self.contracts.get_mut(key) else {
            return false;
        };
        let due = existing
            .last_persisted_access
            .is_none_or(|t| now.saturating_duration_since(t) >= min_interval);
        if due {
            existing.last_persisted_access = Some(now);
        }
        due
    }

    /// Check if a contract was accessed by a local client.
    pub fn has_local_client_access(&self, key: &ContractKey) -> bool {
        self.contracts
            .get(key)
            .map(|c| c.local_client_access)
            .unwrap_or(false)
    }

    /// Check if a contract was accessed by a local client within the given duration.
    /// Returns false if never locally accessed or if the access is too old.
    pub fn has_recent_local_client_access(
        &self,
        key: &ContractKey,
        max_age: std::time::Duration,
    ) -> bool {
        let now = self.time_source.now();
        self.contracts
            .get(key)
            .and_then(|c| c.local_client_last_access)
            .map(|t| now.saturating_duration_since(t) < max_age)
            .unwrap_or(false)
    }

    /// Touch/refresh a contract's demand without adding it if missing, using an
    /// explicit freshly-derived `predicted_demand` (the proximity-prior estimate
    /// for this contract's ring distance).
    ///
    /// Called when a user GET serves a hosted contract from local cache — the
    /// dominant read path for hot contracts. This is read-demand: it refreshes
    /// the TTL clock, updates the stored demand estimate to `predicted_demand`,
    /// floats the contract's `keep_score` back to the frontier
    /// (`eviction_floor + predicted_demand`), counts the read, and clears any
    /// abandonment — so actively requested contracts stay in the cache.
    ///
    /// Refreshing the stored estimate (rather than reusing the old one) is what
    /// lets a **restart-loaded entry** — inserted at `NEUTRAL_DEMAND` by
    /// `load_persisted_entry` because this peer's location was unknown at load —
    /// pick up the distance prior on its first local-serve read, exactly as
    /// `record_access_with_demand` already does for the network-refetch path.
    /// Without this, a persisted entry served only from local cache would sit at
    /// neutral demand indefinitely and the cold-start distance prior would never
    /// reach it (the restart-drift this fix closes).
    ///
    /// Returns the observed read-rate training sample (`read_count / residency`)
    /// the same way `record_access_with_demand` does, so the caller
    /// (`HostingManager::touch_hosting`) can feed the proximity prior from the
    /// local-serve path too — otherwise the prior would train only on network
    /// refetches and stay blind to the reads A3 is meant to model. `None` when
    /// the contract is absent or residency is zero.
    pub fn touch_with_demand(&mut self, key: &ContractKey, predicted_demand: f64) -> Option<f64> {
        let floor = self.eviction_floor;
        let seq = self.next_seq();
        let now = self.time_source.now();
        if let Some(existing) = self.contracts.get_mut(key) {
            existing.last_accessed = now;
            existing.persisted_idle_overflow = Duration::ZERO;
            existing.idle_quorum_first_seen = None;
            existing.last_access_seq = seq;
            // A touch is a local-cache GET serve — a real GET read, so it
            // refreshes the eviction recency key (unlike SUBSCRIBE/renewal)
            // and the wall-clock cost-eviction recency guard (#4861).
            existing.recency_seq = seq;
            existing.last_genuine_access = Some(now);
            existing.read_count = existing.read_count.saturating_add(1);
            // A fresh touch is evidence of demand — clear any abandoned marker,
            // refresh the stored demand estimate to the caller's freshly-derived
            // prior, and float the demoted telemetry keep_score to the frontier.
            existing.abandoned_at = None;
            existing.predicted_demand = predicted_demand;
            existing.keep_score = floor + predicted_demand;
            Self::rate_sample(existing.read_count, now, existing.inserted_at)
        } else {
            None
        }
    }

    /// Neutral-path convenience wrapper over
    /// [`touch_with_demand`](Self::touch_with_demand) that reuses the entry's
    /// STORED demand estimate (no fresh prior). Production goes through
    /// `touch_with_demand` (the `HostingManager` supplies the proximity-prior
    /// estimate); this wrapper serves the cache's own unit tests and any caller
    /// that has no estimator handy.
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn touch(&mut self, key: &ContractKey) -> Option<f64> {
        let stored = self.contracts.get(key)?.predicted_demand;
        self.touch_with_demand(key, stored)
    }

    /// Mark `key` as recently abandoned and **reset its recency clock** as the
    /// contract enters the zero-subscriber tier.
    ///
    /// Called by `HostingManager` when a contract transitions from "in
    /// use" (has subscribers / clients / downstream peers) to "no longer
    /// in use" — the moment its `contract_in_use` predicate flips from
    /// `true` to `false`, i.e. subscription TERMINATION.
    ///
    /// # Recency reset at termination (invariant 3, decision 2026-07-08)
    ///
    /// While a contract is subscribed its eviction rank is dominated by its
    /// `(local, downstream)` subscriber counts, and its `recency_seq` (a GET/PUT
    /// tiebreak) is NOT refreshed by subscription-renewal traffic. So the moment
    /// the last subscription terminates and the contract drops into the zero-
    /// subscriber tier, its `recency_seq` could be arbitrarily stale (an old read
    /// from before it was subscribed), which would make it the instant eviction
    /// victim. To avoid that, termination resets `recency_seq` to the current
    /// frontier — the recency clock "starts" at termination, so a formerly-
    /// subscribed contract competes on equal footing with freshly-accessed
    /// zero-subscriber copies rather than being punished for an old last-read it
    /// accrued while parked in the subscription tier.
    ///
    /// The demoted telemetry `keep_score` is also dropped to the current
    /// `eviction_floor`; that field no longer drives eviction (see the module
    /// docs) and is retained only for the dashboard.
    ///
    /// No-op when `key` is absent (already evicted). Idempotent: only the FIRST
    /// abandonment (the actual termination) resets recency / marks the timestamp;
    /// a repeat call on an already-abandoned entry leaves it intact. A later
    /// re-subscription clears `abandoned_at` (via `record_access` / `touch`), so a
    /// second termination resets recency again — the correct behavior.
    ///
    /// Network forgetfulness is preserved for budget pressure: this method does
    /// **not** evict the contract immediately; it resets recency and starts the
    /// post-abandonment [`IDLE_CONTRACT_TTL`] grace window.
    pub fn record_abandonment(&mut self, key: &ContractKey) {
        let floor = self.eviction_floor;
        // Only the first abandonment (the termination transition) acts. Decide
        // before taking the &mut borrow so we can allocate a fresh recency seq.
        let is_termination = self
            .contracts
            .get(key)
            .is_some_and(|e| e.abandoned_at.is_none());
        if !is_termination {
            return;
        }
        let seq = self.next_seq();
        let now = self.time_source.now();
        if let Some(existing) = self.contracts.get_mut(key) {
            existing.abandoned_at = Some(now);
            existing.persisted_idle_overflow = Duration::ZERO;
            existing.idle_quorum_first_seen = None;
            // Reset the recency clock at termination (see the doc above) so the
            // formerly-subscribed contract is not instantly evicted for an old
            // last-read accrued while it sat in the subscription tier. The
            // wall-clock twin gives the same grace against COST eviction
            // (#4861): a just-unsubscribed contract gets one cost window
            // before its update-work cost can make it a candidate.
            existing.recency_seq = seq;
            existing.last_genuine_access = Some(now);
            // Strip demand credit (demoted telemetry only): drop keep_score to
            // the frontier.
            existing.keep_score = floor;
        }
    }

    /// Update the cached `write_generation` snapshot for `key` to `new_gen`.
    ///
    /// Called paired with `HostingManager::bump_state_generation` from
    /// every state-write chokepoint (the executor's PUT/UPDATE paths).
    /// Without this refresh, an UPDATE (or re-PUT) to an
    /// already-hosted contract would leave the cached snapshot stuck at
    /// its `record_access`-time value while the `state_generation` counter
    /// kept advancing; a later eviction would carry the stale snapshot,
    /// the deletion-time generation guard in
    /// `RuntimePool::remove_contract` would see a mismatch, and disk
    /// reclamation would be permanently skipped — leaking the on-disk
    /// state and code blob.
    ///
    /// No-op when `key` is not in the cache: if the contract has been
    /// evicted between the bump and this refresh, the `EvictContract`
    /// already carried the pre-bump snapshot and the deletion-time guard
    /// will skip on the mismatch. That residual leak is narrower than
    /// the "permanent leak on every UPDATE" failure mode this method
    /// closes — see the call-site comment in `runtime.rs`.
    pub fn refresh_entry_generation(&mut self, key: &ContractKey, new_gen: u64) {
        if let Some(existing) = self.contracts.get_mut(key) {
            existing.write_generation = new_gen;
        }
    }

    /// Update the cached `size_bytes` for `key` to the size of the state
    /// that was just written.
    ///
    /// Called paired with [`Self::refresh_entry_generation`] from every
    /// state-write chokepoint (the executor's PUT/UPDATE paths).
    /// `record_access` sets `size_bytes` on PUT and GET only, and the UPDATE
    /// paths must not call it (it stamps recency). Without this refresh a
    /// contract that grows through UPDATE stays charged its PUT-time size:
    /// `current_bytes` under-counts what is stored, `evict_over_budget`
    /// never fires, and the hosting budget stops bounding on-disk state.
    ///
    /// Byte accounting only: no recency, access type or read count is
    /// touched, so an UPDATE still cannot refresh a contract's eviction
    /// order. Like [`Self::set_budget_bytes`] this does NOT itself evict —
    /// the next `evict_over_budget` (on sweep or cache insert) sheds any
    /// overage. No-op when `key` is not in the cache.
    pub fn refresh_entry_size(&mut self, key: &ContractKey, size_bytes: u64) {
        if let Some(existing) = self.contracts.get_mut(key) {
            if existing.size_bytes != size_bytes {
                // Adjust byte accounting: add new size, subtract old size
                self.current_bytes = self
                    .current_bytes
                    .saturating_add(size_bytes)
                    .saturating_sub(existing.size_bytes);
                existing.size_bytes = size_bytes;
            }
        }
    }

    /// Check if a contract is in the cache.
    pub fn contains(&self, key: &ContractKey) -> bool {
        self.contracts.contains_key(key)
    }

    /// Get metadata about a hosted contract.
    #[allow(dead_code)] // Public API for introspection
    pub fn get(&self, key: &ContractKey) -> Option<&HostedContract> {
        self.contracts.get(key)
    }

    /// Get the current number of hosted contracts.
    pub fn len(&self) -> usize {
        self.contracts.len()
    }

    /// Check if the cache is empty.
    #[allow(dead_code)] // Public API for introspection
    pub fn is_empty(&self) -> bool {
        self.contracts.is_empty()
    }

    /// Get the current bytes used.
    #[allow(dead_code)] // Public API for introspection
    pub fn current_bytes(&self) -> u64 {
        self.current_bytes
    }

    /// Get the budget in bytes.
    #[allow(dead_code)] // Public API for introspection
    pub fn budget_bytes(&self) -> u64 {
        self.budget_bytes
    }

    /// Test-only: shrink/grow the byte budget after construction WITHOUT running
    /// eviction. Lets a test seed several entries at a generous budget (so they
    /// get distinct `recency_seq` without the insert path auto-evicting), then
    /// tighten the budget and observe a subsequent sweep. Needed since dropping
    /// `min_ttl` (2026-07-08) means the insert path now sheds down to budget
    /// immediately, so "sit over budget with everything present" is only
    /// reachable by growing the resident set under a large budget then shrinking.
    #[cfg(test)]
    pub fn set_budget_for_test(&mut self, budget_bytes: u64) {
        self.budget_bytes = budget_bytes;
    }

    /// Overwrite the byte budget (#4683 eviction floor). The ONLY writer after
    /// the constructor: the 60s recompute sets this to
    /// `min(ram_budget, disk_budget)` so the existing Greedy-Dual over-budget
    /// walk sheds the least-valuable contracts down to the tighter of the two
    /// resource floors. O(1) and does NOT itself evict — the next
    /// `evict_over_budget` (on sweep or cache insert) enforces the new value.
    pub(crate) fn set_budget_bytes(&mut self, budget_bytes: u64) {
        self.budget_bytes = budget_bytes;
    }

    /// Get the resident-overhead budget in bytes (#5325).
    #[allow(dead_code)] // Public API for introspection
    pub fn resident_overhead_budget_bytes(&self) -> u64 {
        self.resident_overhead_budget_bytes
    }

    /// Overwrite the resident-overhead budget (#5325). Mirrors
    /// [`Self::set_budget_bytes`]: O(1), does not itself evict — the next
    /// `evict_over_budget` (on sweep or cache insert) enforces the new value.
    /// The production default (installed at construction) is
    /// [`default_resident_overhead_budget_bytes`]; this setter exists for
    /// tests that need a small, deterministic value instead of whatever the
    /// test host's live RAM resolves to, and for a future operator override.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn set_resident_overhead_budget_bytes(&mut self, budget_bytes: u64) {
        self.resident_overhead_budget_bytes = budget_bytes;
    }

    /// Bytes hosted contracts hold in RAM (#5647): a fixed
    /// [`HOSTED_ENTRY_BYTES`] per hosted entry plus the neighbour-summary bytes
    /// the interest manager reports for them, as of the last
    /// [`Self::refresh_interest_bytes`]. Counted from what is stored, not
    /// estimated; see the section comment above [`HOSTED_ENTRY_BYTES`].
    pub(crate) fn resident_overhead_bytes(&self) -> u64 {
        (self.contracts.len() as u64)
            .saturating_mul(HOSTED_ENTRY_BYTES)
            .saturating_add(self.interest_bytes_total)
    }

    /// Install the per-contract interest-bytes reader (#5647). Called once by
    /// `HostingManager` when the interest manager becomes reachable.
    pub(crate) fn set_interest_bytes_provider(&mut self, provider: InterestBytesProvider) {
        self.interest_bytes_provider = Some(provider);
    }

    /// Re-read every hosted entry's interest bytes from the provider and
    /// re-sum [`Self::interest_bytes_total`] (#5647). Run at the start of every
    /// hosting sweep (60s), so summaries that arrive between sweeps are charged
    /// within one interval, and a newly hosted contract counts only its
    /// [`HOSTED_ENTRY_BYTES`] until then. O(hosted contracts x their neighbour
    /// records) map reads under the hosting-cache write lock: about 1 to 5 ms
    /// at 5k contracts, acceptable once a minute, too much for the access path.
    ///
    /// Lock order: the provider takes `InterestManager::interested_peers` read
    /// guards while this cache's write lock is held. That is safe because the
    /// interest manager never calls into the hosting manager, so no path takes
    /// the two in the opposite order. A provider that did call back into
    /// hosting would deadlock here.
    pub(crate) fn refresh_interest_bytes(&mut self) {
        let mut total = 0u64;
        for (key, entry) in self.contracts.iter_mut() {
            entry.interest_bytes = self.interest_bytes_provider.as_ref().map_or(0, |f| f(key));
            total = total.saturating_add(entry.interest_bytes);
        }
        self.interest_bytes_total = total;
    }

    /// Raw, instantaneous "are the resident-overhead bytes over their budget
    /// right now" reading (#5325) — no debounce. Used only to drive the
    /// SUSTAINED gate below and to report point-in-time state (the dashboard
    /// tile, tripwire logging); never used directly to decide whether to
    /// evict — see [`Self::resident_overhead_over_budget`].
    fn resident_overhead_raw_over_budget(&self) -> bool {
        self.resident_overhead_bytes() > self.resident_overhead_budget_bytes
    }

    /// Resident-only evictions still allowed in the current
    /// [`RESIDENT_EVICTION_WINDOW`] (#6632): [`MAX_RESIDENT_NET_EVICTIONS_PER_WINDOW`]
    /// plus the contracts this peer began hosting in the window, minus the
    /// resident-only evictions already taken. Opens a new window when the
    /// current one has elapsed (or none exists yet).
    fn resident_eviction_allowance(&mut self, now: Instant) -> u64 {
        let begins = self
            .hosting_begins
            .iter()
            .fold(0u64, |acc, n| acc.saturating_add(*n));
        let window = match self.resident_eviction_window {
            Some(w) if now.saturating_duration_since(w.start) < RESIDENT_EVICTION_WINDOW => w,
            _ => {
                let w = ResidentEvictionWindow {
                    start: now,
                    begins_at_start: begins,
                    evicted: 0,
                    pause_logged: false,
                };
                self.resident_eviction_window = Some(w);
                w
            }
        };
        MAX_RESIDENT_NET_EVICTIONS_PER_WINDOW
            .saturating_add(begins.saturating_sub(window.begins_at_start))
            .saturating_sub(window.evicted)
    }

    /// Whether resident-overhead pressure is SUSTAINED enough to act as an
    /// eviction trigger (#5325 PR review, Must-Fix #1) — the second half of
    /// `evict_over_budget`'s "am I over budget" predicate, alongside
    /// `current_bytes > budget_bytes`.
    ///
    /// Mirrors the #4861 cost-pressure precedent
    /// (`.claude/rules/hosting-invariants.md` invariant 3: "SUSTAINED
    /// pressure... a single burst never triggers... continuously for at
    /// least half the cost window") applied to a per-NODE scalar (the
    /// resident-overhead bytes) rather than a per-contract rate: the raw
    /// reading must stay continuously over budget for at least
    /// [`RESIDENT_OVERHEAD_SUSTAINED_WINDOW`]`/2` before this axis
    /// contributes eviction pressure. `resident_overhead_breach_since`
    /// records when the CURRENT continuous breach started; it resets to
    /// `None` the instant the raw reading dips back to or under budget
    /// (an eviction bringing the bytes back down "cures" the breach, exactly
    /// like the raw check would).
    ///
    /// This is a per-node scalar debounce, not a per-contract rate sample
    /// like the cost axes'. The byte total is sampled: it is re-read from the
    /// interest manager once per sweep, and neighbours' summaries can arrive
    /// in bursts (a reconnect, an InterestSync round). The debounce stops one
    /// such burst from shedding contracts, and gives a peer upgrading into a
    /// large hosted set a grace window before this axis evicts anything.
    ///
    /// `&mut self`: every call site is already inside `evict_over_budget`
    /// (`&mut self`), so recording the breach timer here — rather than as a
    /// separate "observe" step some caller could forget — keeps the state
    /// machine's only writer next to its only reader.
    fn resident_overhead_over_budget(&mut self) -> bool {
        let raw = self.resident_overhead_raw_over_budget();
        if !raw {
            self.resident_overhead_breach_since = None;
            return false;
        }
        let now = self.time_source.now();
        let since = *self.resident_overhead_breach_since.get_or_insert(now);
        now.saturating_duration_since(since) >= RESIDENT_OVERHEAD_SUSTAINED_WINDOW / 2
    }

    /// Snapshot the cache's aggregate resource gauges under a single read for
    /// per-node telemetry. See [`HostingCacheStats`].
    pub fn stats(&self) -> HostingCacheStats {
        // Demand-signal gauges (`read_count` / `last_genuine_access`): bucketed
        // here, under the same read that produces the resource gauges, so the
        // exported shape can never disagree with the hosted set it describes.
        // Aggregate only — the per-contract identities never leave this loop.
        let now = self.time_source.now();
        let mut read_count_hist = [0_u64; READ_COUNT_HIST_BUCKETS];
        let mut genuine_access_recency = [0_u64; GENUINE_ACCESS_RECENCY_BUCKETS];
        for entry in self.contracts.values() {
            let read_bucket = read_count_bucket(entry.read_count);
            read_count_hist[read_bucket] = read_count_hist[read_bucket].saturating_add(1);
            let recency_bucket = genuine_access_recency_bucket(entry.genuine_access_age(now));
            genuine_access_recency[recency_bucket] =
                genuine_access_recency[recency_bucket].saturating_add(1);
        }
        HostingCacheStats {
            hosting_begins: self.hosting_begins,
            read_count_hist,
            genuine_access_recency,
            budget_bytes: self.budget_bytes,
            current_bytes: self.current_bytes,
            contract_count: self.contracts.len() as u64,
            budget_evictions_total: self.budget_evictions_total,
            subscribed_evictions_total: self.subscribed_evictions_total,
            cost_evictions_total: self.cost_evictions_total,
            idle_ttl_evictions_total: self.idle_ttl_evictions_total,
            eviction_victim_counts: self.eviction_victim_counts,
            eviction_victim_bytes: self.eviction_victim_bytes,
            evictions_of_recently_read_total: self.evictions_of_recently_read_total,
            evicted_unread_total: self.evicted_unread_total,
            evicted_unread_age_secs_sum: self.evicted_unread_age_secs_sum,
            oom_valve_evictions_total: self.oom_valve_evictions_total,
            resident_overhead_budget_bytes: self.resident_overhead_budget_bytes,
            resident_overhead_bytes: self.resident_overhead_bytes(),
            resident_overhead_evictions_total: self.resident_overhead_evictions_total,
            resident_overhead_eviction_deferrals_total: self
                .resident_overhead_eviction_deferrals_total,
            resident_overhead_evicted_charged_bytes_total: self
                .resident_overhead_evicted_charged_bytes_total,
        }
    }

    /// Current hosted rows for fixed-cardinality cost-eviction eligibility
    /// telemetry. Contract identities stay local and are aggregated by the
    /// hosting manager before export.
    pub(crate) fn for_each_cost_eligibility_row(
        &self,
        mut visit: impl FnMut(&ContractKey, u64, bool),
    ) {
        let now = self.time_source.now();
        for (key, entry) in &self.contracts {
            let recently_accessed = entry
                .genuine_access_age(now)
                .is_some_and(|age| age < COST_RATE_MIN_WINDOW)
                || entry.local_client_last_access.is_some_and(|at| {
                    now.saturating_duration_since(at) < super::SUBSCRIPTION_LEASE_DURATION
                });
            visit(key, entry.size_bytes, recently_accessed);
        }
    }

    /// Current hosted rows for the fixed-cardinality hosting-REASON telemetry
    /// (`HostingManager::hosted_by_reason`). Same contract-identity discipline
    /// as [`Self::for_each_cost_eligibility_row`]: keys are visible to the
    /// manager's classifier (which needs them to look up subscription state)
    /// but are aggregated away before anything is exported.
    ///
    /// The age gate on local client access is applied HERE rather than in the
    /// classifier, for the same reason `for_each_cost_eligibility_row` derives
    /// `recently_accessed` here: the time source lives on the cache, and a
    /// classifier reading the raw sticky flag would disagree with the hosting
    /// policy (see [`ReasonRow::recent_local_client_access`]).
    pub(crate) fn for_each_reason_row(&self, mut visit: impl FnMut(ReasonRow<'_>)) {
        let now = self.time_source.now();
        for (key, entry) in &self.contracts {
            visit(ReasonRow {
                key,
                size_bytes: entry.size_bytes,
                recent_local_client_access: entry.local_client_last_access.is_some_and(|at| {
                    now.saturating_duration_since(at) < super::SUBSCRIPTION_LEASE_DURATION
                }),
                abandoned: entry.abandoned_at.is_some(),
                seeded_this_run: entry.seeded_this_run,
                read_count: entry.read_count,
            });
        }
    }

    /// Per-contract rows for the local dashboard, in the cache-side EVICTION
    /// order: ascending `(recency_seq, key)` — least-recent eviction-recency
    /// first, the same order [`Self::keys_eviction_order`] uses. (That clock is
    /// set by a real GET/PUT *and* by subscription termination, so it is not a
    /// pure last-read time — see [`HostingContractScore::recency_seq`].) This reflects the order
    /// among the ZERO-subscriber candidate set the over-budget sweep would evict
    /// under `AtCapacity` (the production pressure); the subscriber-count pin is
    /// applied by the manager via `is_eviction_eligible`, so the front of the
    /// vec is the next zero-subscriber victim under budget pressure.
    ///
    /// Rows carry `size_bytes`, `read_count` and `recency_seq` only — the
    /// demoted telemetry scores are deliberately not projected here.
    pub(crate) fn eviction_ordered_scores(&self) -> Vec<HostingContractScore> {
        let mut rows: Vec<HostingContractScore> = self
            .contracts
            .iter()
            .map(|(k, v)| HostingContractScore {
                key: *k,
                size_bytes: v.size_bytes,
                read_count: v.read_count,
                recency_seq: v.recency_seq,
            })
            .collect();
        rows.sort_by(|a, b| {
            a.recency_seq
                .cmp(&b.recency_seq)
                .then_with(|| a.key.as_bytes().cmp(b.key.as_bytes()))
        });
        rows
    }

    /// Get all hosted contract keys in the cache-side EVICTION order — ascending
    /// `(recency_seq, key)`, i.e. the least-recently real-GET-read contract
    /// first. This is the order among the zero-subscriber candidate set under
    /// `AtCapacity`; the subscriber-count primary key and pin are applied by the
    /// caller (`HostingManager`), which the cache cannot see here.
    #[cfg(test)]
    pub fn keys_eviction_order(&self) -> Vec<ContractKey> {
        let mut entries: Vec<_> = self
            .contracts
            .iter()
            .map(|(k, v)| (*k, v.recency_seq))
            .collect();
        entries.sort_by(|a, b| {
            a.1.cmp(&b.1)
                .then_with(|| a.0.as_bytes().cmp(b.0.as_bytes()))
        });
        entries.into_iter().map(|(k, _)| k).collect()
    }

    /// The current Greedy-Dual aging value (the eviction floor). Test-only
    /// introspection for the eviction-floor ratchet.
    #[cfg(test)]
    pub fn eviction_floor(&self) -> f64 {
        self.eviction_floor
    }

    /// Iterate over all hosted contract keys.
    pub fn iter(&self) -> impl Iterator<Item = ContractKey> + '_ {
        self.contracts.keys().cloned()
    }

    /// Sweep for evictable contracts when the cache is over budget, at a given
    /// [`MemoryPressure`].
    ///
    /// Only evicts when `current_bytes > budget_bytes` OR the counted
    /// resident-overhead bytes have been SUSTAINED over their own budget
    /// (#5325 — see [`HostingCache::resident_overhead_over_budget`]); the two
    /// axes feed the SAME decision, not two separate mechanisms. Victims are
    /// chosen subscriber-primary — ascending
    /// `(local_subscription_count, downstream_subscriber_count, recency_seq, key)` —
    /// with eligibility governed by `pressure`:
    /// - [`MemoryPressure::AtCapacity`] (production): every entry is eligible (no
    ///   `min_ttl` floor). Subscriber count is the ORDERING, not a filter — a
    ///   subscribed contract is ordered last but shed as a last resort when nothing
    ///   zero-subscriber is eligible.
    /// - [`MemoryPressure::Overflow`]: the genuine-overflow corner — ALSO pierces
    ///   the op-scoped backstop. The trigger is UNWIRED in production (see
    ///   [`MemoryPressure`]).
    ///
    /// The periodic sweep has no single triggering access, so it passes NO
    /// op-scoped `protected` key: in-flight-op contracts are protected only by
    /// their fresh `recency_seq` (they sort last), not by a per-sweep skip.
    ///
    /// `subscriber_counts(key)` is the caller's genuine-demand split
    /// `(local_client_subscriptions, downstream_subscribers)`; their sum is `0`
    /// iff not `contract_in_use`.
    ///
    /// Returns [`EvictedContract`]s: each carries the write-generation snapshot
    /// (carried through `EvictContract` for the deletion-time re-host guard) and
    /// the `was_in_use` flag the manager keys its subscription teardown on.
    #[cfg(test)]
    pub fn sweep_expired<G>(
        &mut self,
        subscriber_counts: G,
        pressure: MemoryPressure,
    ) -> Vec<EvictedContract>
    where
        G: Fn(&ContractKey) -> (usize, usize),
    {
        self.refresh_interest_bytes();
        self.evict_over_budget(&subscriber_counts, pressure, None)
    }

    /// Periodic sweep combining interest-byte refresh, confirmed idle-TTL
    /// eviction (shedding guaranteed-replicated idle contracts BEFORE touching
    /// unreplicated or newer contracts), and over-budget eviction under a
    /// single cache write lock.
    pub fn sweep_expired_with_idle_confirmed<G>(
        &mut self,
        subscriber_counts: G,
        pressure: MemoryPressure,
        idle_quorum_met: &std::collections::HashSet<ContractKey>,
    ) -> Vec<EvictedContract>
    where
        G: Fn(&ContractKey) -> (usize, usize),
    {
        self.refresh_interest_bytes();
        let mut evicted = self.evict_idle_ttl_confirmed(&subscriber_counts, idle_quorum_met);
        evicted.extend(self.evict_over_budget(&subscriber_counts, pressure, None));
        evicted
    }

    /// Cost-pressure eviction (cost-aware eviction, #4861): shed zero-demand
    /// contracts whose attributed update-work cost dominates the node's total
    /// on a cost axis — even while UNDER the byte budget (this is what forces
    /// the sweep to act when byte pressure never materializes; see the module
    /// section "Cost-pressure eviction").
    ///
    /// Per axis, when `total_rate > floor`, the candidates are the hosted
    /// contracts satisfying [`cost_eviction_candidate`] (zero local
    /// subscriptions AND zero downstream subscribers AND no recent demand —
    /// neither a genuine GET/PUT within the cost window nor a local-client
    /// access within the reconciliation renewal lease — AND strictly positive
    /// attributed rate) whose rate exceeds [`COST_SHARE_THRESHOLD`] ×
    /// `total_rate`.
    /// Candidates are shed in DESCENDING attributed-rate order (contract-key
    /// bytes as a deterministic tiebreak); the deficit is covered exactly when
    /// no remaining zero-demand contract holds more than the threshold share
    /// of the axis total, i.e. every super-threshold offender is shed. Shares
    /// are computed against the PRE-eviction total, so the decision is a
    /// single deterministic pass, not a feedback loop. A contract shed by an
    /// earlier axis is naturally absent from later axes' candidate sets.
    ///
    /// The subscriber-primary tiers are untouched by construction: a contract
    /// with ANY subscriber fails candidacy outright, so `was_in_use` is
    /// `false` for every returned victim and the caller's in-use teardown is
    /// a no-op. Recency is READ here (the `last_genuine_access` /
    /// `local_client_last_access` candidacy guards) but never REFRESHED (an
    /// UPDATE-storm contract deliberately accrues no recency — cache.rs
    /// recency-stamping semantics unchanged); the in-flight-op races this
    /// opens are the same ones the periodic byte sweep already has, closed
    /// downstream by the `write_generation` re-host guard and the
    /// `contract_in_use` re-check in `RuntimePool::remove_contract`.
    ///
    /// `subscriber_counts(key)` is the caller's genuine-demand split, read
    /// once per candidate and captured atomically with the decision (same
    /// discipline as [`Self::evict_over_budget`]).
    pub fn evict_cost_pressure<G>(
        &mut self,
        subscriber_counts: &G,
        axes: &[CostAxisPressure],
    ) -> Vec<EvictedContract>
    where
        G: Fn(&ContractKey) -> (usize, usize),
    {
        let now = self.time_source.now();
        self.cost_eviction_quarantine
            .retain(|_, at| now.saturating_duration_since(*at) < COST_EVICTION_QUARANTINE_TTL);
        let mut evicted = Vec::new();
        for axis in axes {
            // NaN-safe: a NaN/zero/sub-floor total never triggers the axis.
            if axis.total_rate.is_nan() || axis.total_rate <= axis.floor {
                continue;
            }
            let share_cutoff = COST_SHARE_THRESHOLD * axis.total_rate;
            let mut offenders: Vec<(ContractKey, f64)> = self
                .contracts
                .iter()
                .filter_map(|(key, entry)| {
                    let rate = axis.rates.get(key.id()).copied().unwrap_or(0.0);
                    // Cheap, highly-selective gate FIRST (#4903 review perf):
                    // only a contract whose attributed rate exceeds the share
                    // cutoff can ever be a victim, so short-circuit BEFORE the
                    // two DashMap `subscriber_counts` gets and the recency
                    // check. This filter runs under the hosting write lock on
                    // every sweep where any axis is over its floor (a busy
                    // gateway: always), across every hosted contract, so paying
                    // the subscriber lookup only for the handful over the cutoff
                    // matters. `rate <= cutoff` rejects rate == 0 and negatives;
                    // a NaN rate (defensive: meter math) is not <= cutoff so it
                    // falls through here, but `cost_eviction_candidate` then
                    // rejects it (its `attributed_rate > 0.0` is false for NaN).
                    if rate <= share_cutoff {
                        return None;
                    }
                    let (local, downstream) = subscriber_counts(key);
                    // Recent demand by the SAME definition the rest of the
                    // system honors (review Fix 1 / invariant 3), so cost
                    // eviction can never shed a contract reconciliation
                    // still leases (an evict → re-lease churn loop):
                    //
                    // 1. A genuine GET/PUT within the cost window
                    //    (`last_genuine_access`) — read/write demand.
                    //    UPDATE churn never stamps it, so a storm contract
                    //    cannot protect itself.
                    // 2. A LOCAL-CLIENT access within the renewal lease
                    //    (`local_client_last_access` <
                    //    `SUBSCRIPTION_LEASE_DURATION`) — the exact signal
                    //    `contracts_needing_renewal` branch 3 renews on.
                    //    This covers both the 5–8-minute tail after a local
                    //    access (the lease outlives the cost window) and the
                    //    restart window: a reload stamps
                    //    `local_client_last_access = now` for locally-
                    //    accessed contracts while `last_genuine_access`
                    //    restarts at `None`, so without this clause the cost
                    //    sweep could evict a contract the reconcile loop was
                    //    still renewing.
                    let recently_accessed = entry
                        .genuine_access_age(now)
                        .is_some_and(|age| age < COST_RATE_MIN_WINDOW)
                        || entry.local_client_last_access.is_some_and(|at| {
                            now.saturating_duration_since(at) < super::SUBSCRIPTION_LEASE_DURATION
                        });
                    cost_eviction_candidate(local, downstream, rate, recently_accessed)
                        .then_some((*key, rate))
                })
                .collect();
            // Descending by attributed rate; key bytes break exact-rate ties
            // deterministically.
            offenders.sort_by(|a, b| {
                b.1.partial_cmp(&a.1)
                    .unwrap_or(std::cmp::Ordering::Equal)
                    .then_with(|| a.0.as_bytes().cmp(b.0.as_bytes()))
            });
            for (key, rate) in offenders {
                if let Some(entry) = self.contracts.remove(&key) {
                    self.current_bytes = self.current_bytes.saturating_sub(entry.size_bytes);
                    self.interest_bytes_total = self
                        .interest_bytes_total
                        .saturating_sub(entry.interest_bytes);
                    self.cost_evictions_total = self.cost_evictions_total.saturating_add(1);
                    self.record_eviction_victim(2, entry.size_bytes);
                    self.record_cost_eviction_quarantine(*key.id(), now);
                    // Operator-facing: this is the storm diagnosis surfacing in
                    // the field. read_count is logged (not gated on) so the
                    // field can tell whether cost eviction is hitting contracts
                    // with genuine read demand.
                    tracing::warn!(
                        contract = %key,
                        axis = axis.axis,
                        attributed_rate = rate,
                        node_total_rate = axis.total_rate,
                        share = rate / axis.total_rate,
                        read_count = entry.read_count,
                        state_bytes = entry.size_bytes,
                        "cost-pressure eviction: shedding zero-subscriber contract \
                         dominating this node's attributed update-work (#4861)"
                    );
                    evicted.push(EvictedContract {
                        key,
                        write_generation: entry.write_generation,
                        // Candidacy requires (local, downstream) == (0, 0) at
                        // decision time, so the victim was NOT in use.
                        was_in_use: false,
                    });
                }
            }
        }
        evicted
    }

    /// Phase 1 (read-only) candidate scan for proactive idle-TTL eviction.
    ///
    /// Returns all currently hosted contracts past [`IDLE_CONTRACT_TTL`] with
    /// `(0, 0)` subscribers and an expired local-client renewal lease, sorted
    /// oldest-idle first (deterministic key-byte tiebreak). Runs under a brief
    /// `hosting_cache.read()` lock so the caller can evaluate closer-co-host
    /// quorum outside `hosting_cache.write()`.
    pub(crate) fn idle_ttl_candidates<G>(&self, subscriber_counts: &G) -> Vec<ContractKey>
    where
        G: Fn(&ContractKey) -> (usize, usize),
    {
        let now = self.time_source.now();
        if now.saturating_duration_since(self.created_at) < IDLE_EVICTION_STARTUP_GRACE {
            return Vec::new();
        }
        let mut candidates: Vec<(ContractKey, Duration)> = self
            .contracts
            .iter()
            .filter_map(|(key, entry)| {
                let idle_age = entry.idle_age(now);
                if idle_age < IDLE_CONTRACT_TTL {
                    return None;
                }
                if entry.local_client_last_access.is_some_and(|at| {
                    now.saturating_duration_since(at) < super::SUBSCRIPTION_LEASE_DURATION
                }) {
                    return None;
                }
                let (local, downstream) = subscriber_counts(key);
                if local > 0 || downstream > 0 {
                    return None;
                }
                Some((*key, idle_age))
            })
            .collect();
        candidates.sort_by(|a, b| {
            b.1.cmp(&a.1)
                .then_with(|| a.0.as_bytes().cmp(b.0.as_bytes()))
        });
        candidates.into_iter().map(|(key, _)| key).collect()
    }

    /// Phase 3 (atomic write-lock) idle-TTL eviction using a pre-computed set
    /// `quorum_met` of candidate keys currently advertising `>= 2` strictly
    /// closer co-hosts continuously connected for at least
    /// [`MIN_CO_HOST_CONNECTION_AGE_FOR_IDLE_EVICTION`].
    ///
    /// Safety guards:
    /// 1. Post-startup grace ([`IDLE_EVICTION_STARTUP_GRACE`]): never evicts
    ///    before peer connections, local subscriptions, and `NeighborHosting`
    ///    views have settled after startup.
    /// 2. Zero active subscribers (`subscriber_counts(key) == (0, 0)`) and no
    ///    active post-restart local-client renewal lease, atomically
    ///    re-verified under `hosting_cache.write()`.
    /// 3. Quorum confirmation window ([`IDLE_QUORUM_CONFIRMATION_WINDOW`] = 6m,
    ///    strictly exceeding the 5-minute `INTEREST_HEARTBEAT_INTERVAL` full-set
    ///    refresh): the first sweep observing quorum records
    ///    `idle_quorum_first_seen = Some(now)`; only once quorum persists across
    ///    the full confirmation window is the contract evicted. Any sweep where
    ///    quorum drops or activity resumes resets `idle_quorum_first_seen`.
    /// 4. Per-sweep rate cap ([`MAX_IDLE_EVICTIONS_PER_SWEEP`] = 64), evicted
    ///    oldest-idle first with deterministic key-byte tiebreak.
    pub fn evict_idle_ttl_confirmed<G>(
        &mut self,
        subscriber_counts: &G,
        quorum_met: &std::collections::HashSet<ContractKey>,
    ) -> Vec<EvictedContract>
    where
        G: Fn(&ContractKey) -> (usize, usize),
    {
        let now = self.time_source.now();
        if now.saturating_duration_since(self.created_at) < IDLE_EVICTION_STARTUP_GRACE {
            return Vec::new();
        }

        let mut ready: Vec<(ContractKey, Duration)> = Vec::new();
        for (key, entry) in self.contracts.iter_mut() {
            if !quorum_met.contains(key) {
                entry.idle_quorum_first_seen = None;
                continue;
            }
            let idle_age = entry.idle_age(now);
            let lease_active = entry.local_client_last_access.is_some_and(|at| {
                now.saturating_duration_since(at) < super::SUBSCRIPTION_LEASE_DURATION
            });
            let (local, downstream) = subscriber_counts(key);
            if idle_age < IDLE_CONTRACT_TTL || lease_active || local > 0 || downstream > 0 {
                entry.idle_quorum_first_seen = None;
                continue;
            }
            let first_seen = *entry.idle_quorum_first_seen.get_or_insert(now);
            if now.saturating_duration_since(first_seen) >= IDLE_QUORUM_CONFIRMATION_WINDOW {
                ready.push((*key, idle_age));
            }
        }

        if ready.is_empty() {
            return Vec::new();
        }

        // Oldest idle first, deterministic key-byte tiebreak.
        ready.sort_by(|a, b| {
            b.1.cmp(&a.1)
                .then_with(|| a.0.as_bytes().cmp(b.0.as_bytes()))
        });
        ready.truncate(MAX_IDLE_EVICTIONS_PER_SWEEP);

        let mut evicted = Vec::with_capacity(ready.len());
        for (key, idle_age) in ready {
            if let Some(entry) = self.contracts.remove(&key) {
                self.current_bytes = self.current_bytes.saturating_sub(entry.size_bytes);
                self.interest_bytes_total = self
                    .interest_bytes_total
                    .saturating_sub(entry.interest_bytes);
                self.idle_ttl_evictions_total = self.idle_ttl_evictions_total.saturating_add(1);
                tracing::info!(
                    contract = %key,
                    idle_secs = idle_age.as_secs(),
                    state_bytes = entry.size_bytes,
                    read_count = entry.read_count,
                    "idle-TTL eviction: shedding zero-subscriber idle contract after confirmed closer co-host quorum"
                );
                evicted.push(EvictedContract {
                    key,
                    write_generation: entry.write_generation,
                    was_in_use: false,
                });
            }
        }
        evicted
    }

    /// Convenience wrapper over [`Self::idle_ttl_candidates`] and
    /// [`Self::evict_idle_ttl_confirmed`] for cache-level unit tests.
    #[cfg(test)]
    pub fn evict_idle_ttl<G, C>(
        &mut self,
        subscriber_counts: &G,
        closer_co_hosts: &C,
    ) -> Vec<EvictedContract>
    where
        G: Fn(&ContractKey) -> (usize, usize),
        C: Fn(&ContractKey) -> usize,
    {
        let quorum_met: std::collections::HashSet<ContractKey> = self
            .idle_ttl_candidates(subscriber_counts)
            .into_iter()
            .filter(|k| closer_co_hosts(k) >= MIN_CLOSER_CO_HOSTS_FOR_IDLE_EVICTION)
            .collect();
        self.evict_idle_ttl_confirmed(subscriber_counts, &quorum_met)
    }

    /// Load a contract entry from persisted data during startup, using an
    /// explicit cold `predicted_demand`.
    ///
    /// Unlike `record_access`, this uses a pre-computed last_accessed time
    /// and doesn't evict other contracts (we may be over budget after loading).
    ///
    /// A restart-loaded entry has no per-contract read evidence for this run, so
    /// the **distance prior is its correct cold estimate** — the same estimate a
    /// fresh contract at that ring distance would receive. The caller
    /// (`HostingManager`) passes `predict(distance)` when this peer's own location
    /// is already known at load, and `NEUTRAL_DEMAND` otherwise. At a cold
    /// restart the location is typically not yet known, so this resolves to
    /// neutral and the prior is applied lazily on the entry's first read
    /// (`touch_with_demand` / `record_access_with_demand`); once the location is
    /// known it seeds the prior at load directly.
    ///
    /// # Arguments
    /// * `key` - The contract key
    /// * `size_bytes` - Size of the contract state
    /// * `access_type` - How the contract was last accessed (GET/PUT/SUBSCRIBE)
    /// * `last_access_age` - How long ago the contract was last accessed
    /// * `local_client_access` - Whether a local client accessed it pre-restart
    /// * `predicted_demand` - Cold demand estimate (the distance prior, or
    ///   `NEUTRAL_DEMAND` when this peer's location is unknown at load)
    pub fn load_persisted_entry_with_demand(
        &mut self,
        key: ContractKey,
        size_bytes: u64,
        access_type: AccessType,
        last_access_age: Duration,
        local_client_access: bool,
        predicted_demand: f64,
    ) {
        // Skip if already loaded (shouldn't happen, but defensive)
        if self.contracts.contains_key(&key) {
            return;
        }

        // Calculate the last_accessed time from age, preserving any overflow
        // when `last_access_age` exceeds monotonic uptime (e.g. fresh container
        // boot or `MockTimeSource` at t=0) so idle-TTL tracking stays accurate.
        let now = self.time_source.now();
        let (last_accessed, persisted_idle_overflow) = match now.checked_sub(last_access_age) {
            Some(ts) => (ts, Duration::ZERO),
            None => (now, last_access_age),
        };

        // Locally-accessed contracts loaded from disk get one renewal window
        // (set to "now") so they can re-establish subscriptions after restart.
        // If the user doesn't access them again, the age gate expires naturally.
        let local_client_last_access = if local_client_access { Some(now) } else { None };

        let contract = HostedContract {
            size_bytes,
            interest_bytes: 0,
            last_accessed,
            // Assigned a proper order by `finalize_loading` once all entries are
            // loaded (sorted by persisted recency). Temporary 0 until then.
            last_access_seq: 0,
            // `recency_seq` is a per-run monotonic SEQUENCE number, not a
            // timestamp, so there is no meaningful pre-restart value to restore:
            // reloaded entries stay at 0 ("never GET-read since restart") and are
            // NOT re-stamped by `finalize_loading`. `last_accessed` (from the
            // persisted age) carries the recency ordering instead; a live GET
            // after restart re-stamps `recency_seq` to a true value. See
            // `finalize_loading`.
            recency_seq: 0,
            // Restore the genuine-access recency across restart for the
            // cost-eviction guard (#4903 review round-3 Fix 5, narrowed by the
            // round-3-final review). `last_genuine_access` is a TIMESTAMP and the
            // persisted row records the last ACCESS TYPE, so a contract GET-read
            // within `COST_RATE_MIN_WINDOW` before restart keeps its
            // cost-eviction protection (invariant 3: a real GET resets recency)
            // instead of being immediately cost-evictable.
            //
            // ONLY `AccessType::Get` is restored, NOT `Put`. On sqlite builds
            // `StateStorage::store` stamps `access_type = Put` on every state
            // write (and even on redb, an initial PUT seed is stored with Put
            // before any read). Keeping Put un-restored preserves invariant 3
            // against pure-UPDATE storm contracts across restarts; `Get` (0) is
            // only written by genuine read paths (`record_contract_access` and
            // `touch_hosting`). SUBSCRIBE is not genuine access either -> None.
            last_genuine_access: match access_type {
                AccessType::Get => Some(last_accessed),
                AccessType::Put | AccessType::Subscribe => None,
            },
            // Loaded entries start at the caller-supplied cold demand (the
            // distance prior when this peer's location is known at load, else
            // neutral). The first live read re-scores against the current prior.
            // `last_accessed` (from the persisted age) is the tiebreak, so among
            // equal scores the oldest evicts first — the same recency ordering
            // the old LRU load path produced.
            keep_score: self.eviction_floor + predicted_demand,
            predicted_demand,
            // Reads observed this run start at zero; the persisted access_type
            // reflects the last pre-restart access, not this run's read count.
            read_count: 0,
            inserted_at: now,
            // Reloaded from persistence, NOT seeded this run: excluded from the
            // unread-seed falsifier so a restart's reset read_count/inserted_at
            // cannot masquerade as fresh unread seeds dying young.
            seeded_this_run: false,
            access_type,
            local_client_access,
            local_client_last_access,
            // Generation 0 = "no observed writes since restart". The
            // executor will bump on the next state write, so a re-PUT
            // after restart will cleanly close the race window against
            // any concurrent eviction.
            write_generation: 0,
            // Persisted entries start un-abandoned; an abandonment
            // transition would be re-observed by the running node if
            // subscribers fail to re-attach after restart.
            abandoned_at: None,
            persisted_idle_overflow,
            last_persisted_access: None,
            idle_quorum_first_seen: None,
        };

        self.contracts.insert(key, contract);
        self.cost_eviction_quarantine.remove(key.id());
        self.current_bytes = self.current_bytes.saturating_add(size_bytes);
        // Counted HERE, past the `contains_key` early-return above, so a
        // duplicate load is not counted as a second begin. The four
        // `HostingManager` call sites cannot make that distinction — the
        // early-return is invisible to them — which is precisely why the
        // increment does not live there.
        self.note_hosting_begin(HostingCause::StartupRestore);
    }

    /// Neutral-demand convenience wrapper over
    /// [`load_persisted_entry_with_demand`](Self::load_persisted_entry_with_demand).
    /// Production goes through the `_with_demand` form (the `HostingManager`
    /// supplies the distance prior when its own location is known at load); this
    /// wrapper serves callers/tests that have no demand estimate.
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn load_persisted_entry(
        &mut self,
        key: ContractKey,
        size_bytes: u64,
        access_type: AccessType,
        last_access_age: Duration,
        local_client_access: bool,
    ) {
        self.load_persisted_entry_with_demand(
            key,
            size_bytes,
            access_type,
            last_access_age,
            local_client_access,
            NEUTRAL_DEMAND,
        )
    }

    /// Finalize bulk loading: assign each loaded entry a general access sequence
    /// (`last_access_seq`) in persisted-recency order, advancing the running
    /// access counter past the assigned range so subsequent live accesses keep
    /// sorting after loaded entries.
    ///
    /// It deliberately does NOT stamp `recency_seq` (the eviction recency key):
    /// persistence records only a generic LAST-ACCESS time, which does not
    /// distinguish a real GET from a PUT/SUBSCRIBE, so stamping `recency_seq`
    /// from it would FABRICATE real-GET recency — a never-GET-read PUT seed
    /// persisted just before restart would then out-survive an entry that had
    /// genuine GET demand. Instead every reloaded entry keeps `recency_seq == 0`
    /// (treated as "never GET-read since restart"); a live GET after restart
    /// re-stamps it to a real value. Reloaded entries therefore tie at the front
    /// of the eviction order (0), broken by key bytes, until a real GET lifts
    /// them out — the conservative, non-fabricating choice.
    ///
    /// Call this after `load_persisted_entry` calls are complete.
    pub fn finalize_loading(&mut self) {
        let now = self.time_source.now();
        let mut entries: Vec<_> = self
            .contracts
            .iter()
            .map(|(k, v)| (*k, v.idle_age(now)))
            .collect();
        // Largest idle_age (oldest) first so `last_access_seq` preserves true
        // persisted recency even when `checked_sub` underflowed at reload.
        entries.sort_by(|a, b| {
            b.1.cmp(&a.1)
                .then_with(|| a.0.as_bytes().cmp(b.0.as_bytes()))
        });

        for (key, _) in entries {
            let seq = self.next_seq();
            if let Some(entry) = self.contracts.get_mut(&key) {
                entry.last_access_seq = seq;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::time_source::SharedMockTimeSource;
    use freenet_stdlib::prelude::{CodeHash, ContractInstanceId};

    fn make_key(seed: u8) -> ContractKey {
        ContractKey::from_id_and_code(
            ContractInstanceId::new([seed; 32]),
            CodeHash::new([seed.wrapping_add(1); 32]),
        )
    }

    fn make_cache(budget: u64) -> (HostingCache<SharedMockTimeSource>, SharedMockTimeSource) {
        let time_source = SharedMockTimeSource::new();
        let cache = HostingCache::new(budget, time_source.clone());
        (cache, time_source)
    }

    /// Hosting-begin count for one cause, read through the exported stats.
    fn begins(cache: &HostingCache<SharedMockTimeSource>, cause: HostingCause) -> u64 {
        cache.stats().hosting_begins[cause.index()]
    }

    /// This file's source with the test module cut off, so a source pin cannot
    /// match its own needle in a test's string literal.
    fn production_source() -> &'static str {
        const FULL: &str = include_str!("cache.rs");
        // Anchor on the module header, NOT a bare `#[cfg(test)]`: several
        // test-only methods inside the production `impl` carry that attribute,
        // and cutting at the first one would hide most of the file from every
        // pin below (silently, while still passing).
        let cutoff = FULL
            .find("\n#[cfg(test)]\nmod tests {")
            .expect("file must end with a `#[cfg(test)] mod tests` block");
        &FULL[..cutoff]
    }

    /// `HostingCause::ALL` is the EXPORT ORDER of `NetworkEfficiencyV1::host_begin`
    /// and `index()` is the discriminant used to address the counter array. If
    /// they ever disagree, every historical series is silently relabelled: the
    /// dashboards keep drawing, the numbers stay plausible, and "client GET" now
    /// means something else.
    ///
    /// Nothing else checks this — `ALL` is hand-written next to the discriminants,
    /// which is exactly the kind of hand-maintained parallel list that drifts when
    /// a variant is inserted rather than appended.
    #[test]
    fn hosting_cause_all_is_in_discriminant_order() {
        for (i, cause) in HostingCause::ALL.iter().enumerate() {
            assert_eq!(
                cause.index(),
                i,
                "HostingCause::ALL[{i}] is {cause:?}, whose discriminant is {}. \
                 ALL must stay in discriminant order: it is the exported row \
                 order, so a mismatch relabels historical telemetry series \
                 rather than failing loudly.",
                cause.index(),
            );
        }
        assert_eq!(
            HostingCause::COUNT,
            HostingCause::ALL.len(),
            "COUNT is the counter-array width and must equal ALL's length"
        );
    }

    /// Exactly two branches insert into `contracts`, and each one attributes the
    /// hosting begin it just made.
    ///
    /// The counter's whole design is that it is incremented AT the branch that
    /// decides, never re-derived by a caller (`.claude/rules/bug-prevention-patterns.md`).
    /// That only holds while the set of deciding branches is the set that counts:
    /// a third insert added later would begin hosting without attribution, and the
    /// symptom is a counter that is quietly LOW while still rising — the failure
    /// mode that terminates investigation rather than starting one.
    #[test]
    fn every_hosting_insert_site_records_its_cause() {
        let src = production_source();
        let sites: Vec<usize> = src
            .match_indices("self.contracts.insert(")
            .map(|(i, _)| i)
            .collect();
        assert_eq!(
            sites.len(),
            2,
            "expected exactly two `self.contracts.insert(` sites (the \
             record_access_with_demand insert arm and the \
             load_persisted_entry_with_demand insert); found {}. A new insert \
             begins hosting, so it must also call note_hosting_begin — update \
             this pin deliberately once it does.",
            sites.len(),
        );
        for (idx, site) in sites.into_iter().enumerate() {
            let window = &src[site..(site + 900).min(src.len())];
            assert!(
                window.contains("self.note_hosting_begin("),
                "insert site #{idx} must be followed by a \
                 `self.note_hosting_begin(..)` call attributing the hosting \
                 begin it just made. Window: {window}"
            );
        }
    }

    /// The counter must fire ONLY on the transition into hosting, and must land
    /// in the row the caller named.
    ///
    /// # Why the refresh half is the load-bearing half
    ///
    /// The regression this guards is not "the counter is missing" (loud, and any
    /// smoke test finds it) but "the counter is wired to a site that also fires
    /// on refresh" — which yields a plausible, monotonically-rising, WRONG
    /// number. A hot contract re-PUT every few seconds would dominate
    /// `hosting_begins` while beginning hosting exactly once, and the answer to
    /// "why is this peer hosting this contract" would silently become "how often
    /// is it written". So the second access below is not a nicety: an assertion
    /// that only checks the first access passes under precisely the mutation
    /// that matters.
    ///
    /// Mutations verified to FAIL this test:
    /// 1. delete the `note_hosting_begin(cause)` call in the insert branch;
    /// 2. move it above the `if let Some(existing)` so it also counts refreshes
    ///    (caught by the `== 1` after the repeat access, not by the first);
    /// 3. attribute a constant cause instead of the caller's.
    #[test]
    fn hosting_begin_counts_the_insert_only_and_by_cause() {
        let (mut cache, _) = make_cache(10_000);
        let relayed = make_key(1);
        let client = make_key(2);

        cache.record_access_with_demand(
            relayed,
            100,
            AccessType::Put,
            0,
            NEUTRAL_DEMAND,
            HostingCause::TransitPut,
            |_| (0, 0),
        );
        assert_eq!(begins(&cache, HostingCause::TransitPut), 1);

        // Same contract again: a REFRESH, not a new hosting decision. The whole
        // point of the counter is that this does not move it.
        cache.record_access_with_demand(
            relayed,
            100,
            AccessType::Put,
            0,
            NEUTRAL_DEMAND,
            HostingCause::TransitPut,
            |_| (0, 0),
        );
        // ... and again through a DIFFERENT cause, which must not open a second
        // row for a contract that is already hosted.
        cache.record_access_with_demand(
            relayed,
            100,
            AccessType::Get,
            0,
            NEUTRAL_DEMAND,
            HostingCause::ClientGet,
            |_| (0, 0),
        );
        assert_eq!(
            begins(&cache, HostingCause::TransitPut),
            1,
            "a refresh of an already-hosted contract is not a hosting BEGIN — if \
             this reads 2, the increment fires on the refresh path too and the \
             counter is measuring write frequency, not hosting decisions"
        );
        assert_eq!(
            begins(&cache, HostingCause::ClientGet),
            0,
            "a refresh must not open a row for its cause either"
        );

        // A genuinely new contract, attributed to the cause its caller named.
        cache.record_access_with_demand(
            client,
            100,
            AccessType::Get,
            0,
            NEUTRAL_DEMAND,
            HostingCause::ClientGet,
            |_| (0, 0),
        );
        assert_eq!(begins(&cache, HostingCause::ClientGet), 1);
        assert_eq!(begins(&cache, HostingCause::TransitPut), 1);

        // Nothing leaked into the rows nobody named.
        for cause in [
            HostingCause::TransitGet,
            HostingCause::SubOpGet,
            HostingCause::ClientPut,
            HostingCause::StartupRestore,
            HostingCause::Other,
        ] {
            assert_eq!(begins(&cache, cause), 0, "unexpected count in {cause:?}");
        }
    }

    /// A restart's bulk reload is counted, counted ONCE per contract, and never
    /// as live demand. The duplicate load is the reason the increment lives past
    /// `load_persisted_entry_with_demand`'s `contains_key` early-return rather
    /// than at the four `HostingManager` call sites, which cannot see it.
    #[test]
    fn startup_restore_counted_once_per_contract_and_never_as_live_demand() {
        let (mut cache, _) = make_cache(10_000);
        let key = make_key(7);

        cache.load_persisted_entry(key, 100, AccessType::Get, Duration::from_secs(30), false);
        cache.load_persisted_entry(key, 100, AccessType::Get, Duration::from_secs(30), false);

        assert_eq!(
            begins(&cache, HostingCause::StartupRestore),
            1,
            "a duplicate load short-circuits and must not count a second begin"
        );
        for cause in [
            HostingCause::ClientGet,
            HostingCause::TransitGet,
            HostingCause::SubOpGet,
            HostingCause::ClientPut,
            HostingCause::TransitPut,
            HostingCause::Other,
        ] {
            assert_eq!(
                begins(&cache, cause),
                0,
                "a reload is not live demand; {cause:?} must stay 0"
            );
        }
    }

    /// The two demand-signal gauges describe the CURRENTLY hosted set: reads
    /// bucketed by `read_count`, recency bucketed by `last_genuine_access` age.
    #[test]
    fn demand_signal_gauges_bucket_the_hosted_set() {
        let (mut cache, time) = make_cache(10_000);

        // never read, and (after the advance below) genuinely accessed long ago
        let seeded = make_key(1);
        cache.record_access_with_demand(
            seeded,
            100,
            AccessType::Put,
            0,
            NEUTRAL_DEMAND,
            HostingCause::TransitPut,
            |_| (0, 0),
        );
        // A SUBSCRIBE-only entry never stamps `last_genuine_access` at all.
        let subscribed_only = make_key(2);
        cache.record_access_with_demand(
            subscribed_only,
            100,
            AccessType::Subscribe,
            0,
            NEUTRAL_DEMAND,
            HostingCause::SubOpGet,
            |_| (0, 0),
        );

        time.advance_time(COST_RATE_MIN_WINDOW + Duration::from_secs(1));

        // read four times => read_count 4 (bucket 3: 4-9) and genuinely accessed
        // inside the cost window (bucket 0).
        let hot = make_key(3);
        for _ in 0..4 {
            cache.record_access_with_demand(
                hot,
                100,
                AccessType::Get,
                0,
                NEUTRAL_DEMAND,
                HostingCause::ClientGet,
                |_| (0, 0),
            );
        }

        let stats = cache.stats();
        assert_eq!(
            stats.read_count_hist,
            // 0 reads: seeded; 1 read: subscribed_only (SUBSCRIBE counts as a
            // read for read_count); 4-9 reads: hot.
            [1, 1, 0, 1, 0, 0],
            "read_count histogram must describe the hosted set"
        );
        assert_eq!(
            stats.genuine_access_recency,
            // within the cost window: hot; >= cost window but < 20 min: seeded
            // (a PUT stamps genuine access); never: subscribed_only.
            [1, 1, 0, 0, 1],
            "genuine-access recency histogram must describe the hosted set"
        );
        assert_eq!(
            stats.read_count_hist.iter().sum::<u64>(),
            stats.contract_count,
            "every hosted contract lands in exactly one read bucket"
        );
        assert_eq!(
            stats.genuine_access_recency.iter().sum::<u64>(),
            stats.contract_count,
            "every hosted contract lands in exactly one recency bucket"
        );
    }

    /// The exported gauges are a snapshot of the CURRENT hosted set, so an
    /// evicted contract leaves them — while the monotonic begin counter keeps
    /// its record of the decision that hosted it. Guards against someone
    /// "simplifying" the histograms into monotonic counters, which would make
    /// them un-interpretable as a distribution.
    #[test]
    fn demand_signal_gauges_follow_eviction_but_begins_do_not() {
        let (mut cache, _) = make_cache(100);
        let first = make_key(1);
        let second = make_key(2);

        cache.record_access_with_demand(
            first,
            100,
            AccessType::Get,
            0,
            NEUTRAL_DEMAND,
            HostingCause::ClientGet,
            |_| (0, 0),
        );
        // Budget is exactly one contract wide, so this insert sheds `first`.
        let result = cache.record_access_with_demand(
            second,
            100,
            AccessType::Get,
            0,
            NEUTRAL_DEMAND,
            HostingCause::TransitGet,
            |_| (0, 0),
        );
        assert_eq!(
            result.evicted,
            vec![(first, 0)],
            "premise: `first` was shed"
        );

        let stats = cache.stats();
        assert_eq!(stats.contract_count, 1);
        assert_eq!(
            stats.read_count_hist.iter().sum::<u64>(),
            1,
            "the gauge tracks the live hosted set, not everything ever hosted"
        );
        assert_eq!(
            stats.hosting_begins[HostingCause::ClientGet.index()],
            1,
            "the begin counter is monotonic: eviction does not un-decide the \
             hosting that happened"
        );
        assert_eq!(stats.hosting_begins[HostingCause::TransitGet.index()], 1);
    }

    /// Project the `(key, write_generation)` reclaim pairs out of a
    /// `sweep_expired` result so the ordering/eviction assertions can compare
    /// against a plain `Vec<(ContractKey, u64)>` (the `was_in_use` flag is
    /// asserted separately where it matters).
    fn evicted_pairs(evicted: &[EvictedContract]) -> Vec<(ContractKey, u64)> {
        evicted
            .iter()
            .map(|e| (e.key, e.write_generation))
            .collect()
    }

    #[test]
    fn victim_order_is_local_then_downstream_then_get_recency_then_key() {
        use std::cmp::Ordering;
        let k1 = make_key(1);
        let k2 = make_key(2);

        // 1. Fewer LOCAL client subscriptions ranks FIRST (evicted first), even
        //    against MORE downstream subscribers, a more-recent GET, and a smaller
        //    key on the other side. A locally-subscribed contract is evicted LAST.
        assert_eq!(
            victim_order((0, 99, 999, &k2), (1, 0, 0, &k1)),
            Ordering::Less,
            "fewer local subscriptions must rank ahead of everything else"
        );

        // 2. Equal local count: fewer DOWNSTREAM subscribers ranks first, even
        //    against a more-recent GET / smaller key on the other side.
        assert_eq!(
            victim_order((1, 0, 999, &k2), (1, 3, 0, &k1)),
            Ordering::Less,
            "with equal local count, fewer downstream subscribers ranks first"
        );

        // 3. Equal local AND downstream: least-recent real GET (smaller
        //    recency_seq) ranks first.
        assert_eq!(
            victim_order((2, 2, 5, &k1), (2, 2, 6, &k2)),
            Ordering::Less,
            "with equal subscriber counts, least-recent GET ranks first"
        );

        // 4. Equal subscribers AND GET recency: smaller key bytes break the tie
        //    deterministically.
        let (small, large) = if k1.as_bytes() < k2.as_bytes() {
            (&k1, &k2)
        } else {
            (&k2, &k1)
        };
        assert_eq!(
            victim_order((3, 1, 7, small), (3, 1, 7, large)),
            Ordering::Less,
            "equal subscriber counts + GET recency fall back to key-byte order"
        );

        // Reflexive: identical ranking components compare Equal.
        assert_eq!(
            victim_order((1, 1, 1, &k1), (1, 1, 1, &k1)),
            Ordering::Equal
        );
    }

    // =========================================================================
    // Cost-pressure eviction (cost-aware eviction, #4861)
    // =========================================================================

    /// The candidacy predicate: ONLY zero-demand contracts — no local
    /// subscriptions, no downstream subscribers, AND no genuine GET/PUT
    /// within the cost window (invariant 3 counts reads as demand) — with
    /// strictly positive attributed cost are cost-eviction candidates. Any
    /// subscriber OR recent genuine access makes a contract non-candidate by
    /// construction.
    #[test]
    fn cost_eviction_candidate_requires_zero_demand_and_nonzero_cost() {
        // The one shape that qualifies.
        assert!(cost_eviction_candidate(0, 0, 1.0, false));
        // A local client subscription protects, regardless of cost.
        assert!(!cost_eviction_candidate(1, 0, f64::MAX, false));
        // A downstream subscriber protects, regardless of cost.
        assert!(!cost_eviction_candidate(0, 1, f64::MAX, false));
        assert!(!cost_eviction_candidate(2, 3, 100.0, false));
        // A genuine GET/PUT within the cost window protects, regardless of
        // cost — the read-but-never-subscribed class (River UI container)
        // invariant 3 says must be retained.
        assert!(!cost_eviction_candidate(0, 0, f64::MAX, true));
        assert!(!cost_eviction_candidate(1, 1, f64::MAX, true));
        // Zero-demand but no attributed cost: not a candidate (nothing to
        // shed — cost pressure must never become a generic zero-sub purge).
        assert!(!cost_eviction_candidate(0, 0, 0.0, false));
        // Negative / NaN rates (defensive: meter math) are not cost.
        assert!(!cost_eviction_candidate(0, 0, -1.0, false));
        assert!(!cost_eviction_candidate(0, 0, f64::NAN, false));
    }

    /// Helper: one cost axis with the given total/floor and per-contract
    /// rates.
    fn cost_axis(total_rate: f64, floor: f64, rates: &[(&ContractKey, f64)]) -> CostAxisPressure {
        CostAxisPressure {
            axis: "test_axis",
            total_rate,
            floor,
            rates: rates.iter().map(|(k, r)| (*k.id(), *r)).collect(),
        }
    }

    /// The discriminator at the cache level: under cost pressure — while
    /// comfortably UNDER the byte budget — the zero-subscriber contract
    /// dominating the axis is shed, while a SUBSCRIBED contract holding an
    /// equally dominant share is untouched (candidacy, not ranking, protects
    /// it).
    #[test]
    fn evict_cost_pressure_sheds_zero_demand_offender_never_subscribed() {
        let (mut cache, clock) = make_cache(1024 * 1024);
        let junk = make_key(1);
        let subscribed = make_key(2);
        let quiet = make_key(3);
        // Tiny states: byte budget is nowhere near exceeded (the #4861 shape).
        cache.record_access(junk, 121, AccessType::Put, 7, |_| (0, 0));
        cache.record_access(subscribed, 121, AccessType::Put, 3, |_| (0, 0));
        cache.record_access(quiet, 121, AccessType::Put, 1, |_| (0, 0));
        assert!(cache.stats().current_bytes < cache.stats().budget_bytes);
        // Age the PUT-seed genuine-access stamps past the cost window: the
        // storm has run for a long time with no further genuine GET/PUT.
        clock.advance_time(COST_RATE_MIN_WINDOW + Duration::from_secs(1));

        // junk holds 58% of the axis total with zero subscribers; the
        // subscribed contract holds 40% with a downstream subscriber; quiet
        // does no attributable work.
        let axes = [cost_axis(
            100_000.0,
            50_000.0,
            &[(&junk, 58_000.0), (&subscribed, 40_000.0)],
        )];
        let counts = |key: &ContractKey| if *key == subscribed { (0, 1) } else { (0, 0) };
        let evicted = cache.evict_cost_pressure(&counts, &axes);

        assert_eq!(evicted.len(), 1, "exactly the dominant zero-sub offender");
        assert_eq!(evicted[0].key, junk);
        assert_eq!(
            evicted[0].write_generation, 7,
            "generation snapshot travels with the eviction for the re-host guard"
        );
        assert!(
            !evicted[0].was_in_use,
            "cost victims are zero-demand by construction"
        );
        assert!(cache.get(&subscribed).is_some(), "subscribed survives");
        assert!(cache.get(&quiet).is_some(), "no-cost contract survives");
        assert!(cache.get(&junk).is_none());
        let stats = cache.stats();
        assert_eq!(stats.cost_evictions_total, 1);
        assert_eq!(stats.eviction_victim_counts[2][state_size_bucket(121)], 1);
        assert_eq!(stats.eviction_victim_bytes[2][state_size_bucket(121)], 121);
        assert_eq!(
            stats.budget_evictions_total, 0,
            "cost evictions must not masquerade as byte-budget evictions"
        );
        assert_eq!(
            stats.current_bytes,
            2 * 121,
            "byte accounting reflects the shed entry"
        );
    }

    /// A genuine GET/PUT within the cost window protects a ZERO-subscriber
    /// contract from cost eviction (invariant 3: reads are demand — the
    /// never-subscribed-but-read River UI-container class), and the
    /// protection expires once the access ages past the window. UPDATE churn
    /// gets no such protection: it never stamps `last_genuine_access`.
    #[test]
    fn evict_cost_pressure_recent_genuine_access_protects() {
        let (mut cache, clock) = make_cache(1024 * 1024);
        let read_hot = make_key(1);
        cache.record_access(read_hot, 121, AccessType::Put, 1, |_| (0, 0));
        clock.advance_time(COST_RATE_MIN_WINDOW + Duration::from_secs(1));
        // A genuine GET just now (the local-serve `touch` path — a real read).
        cache.touch(&read_hot);

        let axes = [cost_axis(100_000.0, 50_000.0, &[(&read_hot, 90_000.0)])];
        let evicted = cache.evict_cost_pressure(&|_: &ContractKey| (0, 0), &axes);
        assert!(
            evicted.is_empty(),
            "a genuinely-read zero-subscriber contract must not be a cost victim"
        );
        assert!(cache.get(&read_hot).is_some());

        // The same contract with the same cost IS shed once the read ages
        // past the cost window — proving the gate is the recent access.
        clock.advance_time(COST_RATE_MIN_WINDOW + Duration::from_secs(1));
        let evicted = cache.evict_cost_pressure(&|_: &ContractKey| (0, 0), &axes);
        assert_eq!(evicted.len(), 1);
        assert_eq!(evicted[0].key, read_hot);
    }

    /// #4903 review Fix 1 (repeat-PUT facet), cache level: a repeat PUT to an
    /// ALREADY-hosted contract refreshes `last_genuine_access`, so a
    /// write-only publisher PUTting continuously is never a cost-eviction
    /// candidate — and the protection still expires once the PUTs stop.
    /// (The production wiring — `relay_put_store_locally` calling
    /// `host_contract` outside its `!was_hosting` gate — is pinned by
    /// `relay_put_store_locally_stamps_recency_on_repeat_put` in
    /// `operations/put/op_ctx_task.rs`.)
    #[test]
    fn evict_cost_pressure_repeat_put_refreshes_protection() {
        let (mut cache, clock) = make_cache(1024 * 1024);
        let publisher = make_key(1);
        cache.record_access(publisher, 121, AccessType::Put, 1, |_| (0, 0));
        // Long past the cost window since first host…
        clock.advance_time(COST_RATE_MIN_WINDOW + Duration::from_secs(1));
        // …but the publisher keeps PUTting (the refresh path: the entry is
        // already hosted, so this is `record_access` on an existing entry).
        cache.record_access(publisher, 121, AccessType::Put, 2, |_| (0, 0));

        let axes = [cost_axis(100_000.0, 50_000.0, &[(&publisher, 90_000.0)])];
        let evicted = cache.evict_cost_pressure(&|_: &ContractKey| (0, 0), &axes);
        assert!(
            evicted.is_empty(),
            "a repeat PUT is genuine client access (invariant 3) — the \
             write-only publisher must not be cost-evicted into a churn loop"
        );
        assert!(cache.get(&publisher).is_some());

        // Once the PUTs stop for a full cost window the protection lapses.
        clock.advance_time(COST_RATE_MIN_WINDOW + Duration::from_secs(1));
        let evicted = cache.evict_cost_pressure(&|_: &ContractKey| (0, 0), &axes);
        assert_eq!(evicted.len(), 1);
        assert_eq!(evicted[0].key, publisher);
    }

    /// #4903 review Fix 1 (local-lease facet): a local-client access within
    /// the reconciliation renewal lease (`SUBSCRIPTION_LEASE_DURATION`, 8 min
    /// — LONGER than the 5-min cost window) protects from cost eviction, so
    /// the sweep can never shed a contract `contracts_needing_renewal` is
    /// still renewing (the minutes-5-to-8 churn window).
    #[test]
    fn evict_cost_pressure_local_client_lease_protects() {
        use crate::ring::hosting::SUBSCRIPTION_LEASE_DURATION;
        let (mut cache, clock) = make_cache(1024 * 1024);
        let local = make_key(1);
        cache.record_access(local, 121, AccessType::Put, 1, |_| (0, 0));
        clock.advance_time(COST_RATE_MIN_WINDOW + Duration::from_secs(1));
        // Local client touches it now (GET via the HTTP/WS gateway path).
        cache.mark_local_client_access(&local);
        // Advance PAST the cost window but WITHIN the renewal lease: the
        // genuine-access stamp is stale, the local lease is not.
        clock.advance_time(COST_RATE_MIN_WINDOW + Duration::from_secs(1));
        assert!(cache.has_recent_local_client_access(&local, SUBSCRIPTION_LEASE_DURATION));

        let axes = [cost_axis(100_000.0, 50_000.0, &[(&local, 90_000.0)])];
        let evicted = cache.evict_cost_pressure(&|_: &ContractKey| (0, 0), &axes);
        assert!(
            evicted.is_empty(),
            "a contract inside the local-client renewal lease must not be a \
             cost victim (reconciliation still leases it — invariant 3)"
        );

        // Once the lease lapses too, the contract is shed.
        clock.advance_time(SUBSCRIPTION_LEASE_DURATION);
        let evicted = cache.evict_cost_pressure(&|_: &ContractKey| (0, 0), &axes);
        assert_eq!(evicted.len(), 1);
        assert_eq!(evicted[0].key, local);
    }

    /// #4903 review Fix 1 (restart facet): a restart reload seeds
    /// `local_client_last_access = now` for locally-accessed contracts (one
    /// renewal window to re-establish subscriptions). Cost candidacy must honor
    /// that lease — without it the sweep evicts a just-reloaded contract
    /// reconciliation is about to renew (~2.5 min churn after every restart). A
    /// reloaded contract with NO pre-restart local access gets no such grace.
    /// Here the pre-restart access is 1h old (stale past the cost window), so
    /// the round-3 Fix-5 genuine-access restore does not protect either entry —
    /// only the local-client lease does. (The recent-access facet of Fix 5 is
    /// covered by `evict_cost_pressure_restart_restores_recent_genuine_access`.)
    #[test]
    fn evict_cost_pressure_restart_local_lease_protects() {
        use crate::ring::hosting::SUBSCRIPTION_LEASE_DURATION;
        let (mut cache, clock) = make_cache(1024 * 1024);
        let local = make_key(1);
        let unloved = make_key(2);
        cache.load_persisted_entry(
            local,
            121,
            AccessType::Get,
            Duration::from_secs(3600),
            true, // locally accessed pre-restart → lease seeded at load
        );
        cache.load_persisted_entry(
            unloved,
            121,
            AccessType::Put,
            Duration::from_secs(3600),
            false,
        );
        cache.finalize_loading();

        let axes = [cost_axis(
            100_000.0,
            50_000.0,
            &[(&local, 40_000.0), (&unloved, 40_000.0)],
        )];
        let evicted = cache.evict_cost_pressure(&|_: &ContractKey| (0, 0), &axes);
        let keys: Vec<ContractKey> = evicted.iter().map(|e| e.key).collect();
        assert_eq!(
            keys,
            vec![unloved],
            "post-restart: the locally-leased reload survives, the never-\
             locally-accessed one is shed"
        );
        assert!(cache.get(&local).is_some());

        // The restart grace is time-bounded: one renewal lease, then the
        // reloaded contract competes like anything else.
        clock.advance_time(SUBSCRIPTION_LEASE_DURATION + Duration::from_secs(1));
        let evicted = cache.evict_cost_pressure(&|_: &ContractKey| (0, 0), &axes);
        assert_eq!(evicted.len(), 1);
        assert_eq!(evicted[0].key, local);
    }

    /// #4903 review round-3 Fix 5: a restart reload RESTORES
    /// `last_genuine_access` from the persisted last-access age for a GET
    /// access type, so a contract genuinely READ within the cost window before
    /// restart keeps its cost-eviction protection across the restart
    /// (invariant 3), even with NO local-client access. A SUBSCRIBE reload is
    /// not genuine access and gets no such protection. (PUT reloads are also NOT
    /// restored — see `evict_cost_pressure_restart_does_not_restore_put_reload`
    /// for why, since the persistence layer stamps Put on every UPDATE write.)
    /// Before Fix 5 the loader hard-coded `last_genuine_access = None`, so a
    /// network-GET-read (non-local) contract was immediately cost-evictable
    /// after every restart.
    #[test]
    fn evict_cost_pressure_restart_restores_recent_genuine_access() {
        let (mut cache, clock) = make_cache(1024 * 1024);
        let recent_get = make_key(1);
        let recent_sub = make_key(2);
        // Both last accessed 60s before restart (well within the 300s cost
        // window); NEITHER locally accessed, so only the genuine-access restore
        // can protect them.
        cache.load_persisted_entry(
            recent_get,
            121,
            AccessType::Get,
            Duration::from_secs(60),
            false,
        );
        cache.load_persisted_entry(
            recent_sub,
            121,
            AccessType::Subscribe,
            Duration::from_secs(60),
            false,
        );
        cache.finalize_loading();

        let axes = [cost_axis(
            100_000.0,
            50_000.0,
            &[(&recent_get, 40_000.0), (&recent_sub, 40_000.0)],
        )];
        let evicted = cache.evict_cost_pressure(&|_: &ContractKey| (0, 0), &axes);
        let keys: Vec<ContractKey> = evicted.iter().map(|e| e.key).collect();
        assert_eq!(
            keys,
            vec![recent_sub],
            "post-restart: a recently GET-read contract keeps its restored \
             genuine-access cost protection; a SUBSCRIBE reload (not genuine \
             access) does not"
        );
        assert!(cache.get(&recent_get).is_some());

        // The restored protection is time-bounded: once the pre-restart access
        // ages past the cost window, the GET reload competes like anything else.
        clock.advance_time(COST_RATE_MIN_WINDOW);
        let evicted = cache.evict_cost_pressure(&|_: &ContractKey| (0, 0), &axes);
        assert_eq!(evicted.len(), 1);
        assert_eq!(evicted[0].key, recent_get);
    }

    /// #4903 review round-3-final: a reload whose persisted `access_type` is PUT
    /// must NOT restore `last_genuine_access`, so a zero-demand UPDATE-storm
    /// contract stays a cost-eviction candidate after restart. This is the
    /// storm-relevant guard: `StateStorage::store` (redb + sqlite) stamps
    /// `access_type = Put` on EVERY state write, and `StateStore::update` (the
    /// UPDATE merge path) goes through `store`, so ordinary UPDATE churn persists
    /// `Put`. If the loader restored `Put`, a pure-UPDATE storm contract would be
    /// shielded from cost eviction for a full cost window after every restart
    /// (indefinitely under crash/restart cycles) — reintroducing the invariant-3
    /// violation "a contract's own UPDATE churn never counts as genuine access"
    /// through persistence. A recent GET reload right beside it is still
    /// protected (the narrowing keeps genuine reads safe).
    #[test]
    fn evict_cost_pressure_restart_does_not_restore_put_reload() {
        let (mut cache, _clock) = make_cache(1024 * 1024);
        let update_storm = make_key(1); // last persisted access_type = Put
        let genuine_get = make_key(2); // last persisted access_type = Get
        // Both last written/read 1s before restart — as recent as possible, so
        // if a stale `Put` were restored it WOULD be protected. Neither is
        // locally accessed. The storm contract's `Put` comes from UPDATE churn
        // via `store`, not a genuine PUT — indistinguishable in the persisted
        // metadata, which is exactly why `Put` is not restored.
        cache.load_persisted_entry(
            update_storm,
            121,
            AccessType::Put,
            Duration::from_secs(1),
            false,
        );
        cache.load_persisted_entry(
            genuine_get,
            121,
            AccessType::Get,
            Duration::from_secs(1),
            false,
        );
        cache.finalize_loading();

        let axes = [cost_axis(
            100_000.0,
            50_000.0,
            &[(&update_storm, 40_000.0), (&genuine_get, 40_000.0)],
        )];
        let evicted = cache.evict_cost_pressure(&|_: &ContractKey| (0, 0), &axes);
        let keys: Vec<ContractKey> = evicted.iter().map(|e| e.key).collect();
        assert_eq!(
            keys,
            vec![update_storm],
            "post-restart: a PUT reload (indistinguishable from UPDATE-storm \
             churn in the persisted metadata) is NOT protected and stays a cost \
             candidate; a genuine GET reload beside it IS protected"
        );
        assert!(cache.get(&genuine_get).is_some());
    }

    /// Exact-25%-share boundary: a contract holding EXACTLY the threshold
    /// share of the axis total is NOT shed (the share test is strict `>`);
    /// epsilon above it IS.
    #[test]
    fn evict_cost_pressure_exact_share_boundary_not_shed() {
        let (mut cache, clock) = make_cache(1024 * 1024);
        let boundary = make_key(1);
        cache.record_access(boundary, 121, AccessType::Put, 1, |_| (0, 0));
        clock.advance_time(COST_RATE_MIN_WINDOW + Duration::from_secs(1));

        // rate == 0.25 × total exactly: NOT an offender.
        let at_threshold = [cost_axis(100_000.0, 50_000.0, &[(&boundary, 25_000.0)])];
        assert!(
            cache
                .evict_cost_pressure(&|_: &ContractKey| (0, 0), &at_threshold)
                .is_empty(),
            "exactly the 25% share must NOT trigger (strict >)"
        );
        assert!(cache.get(&boundary).is_some());

        // Strictly above the threshold: shed.
        let above = [cost_axis(100_000.0, 50_000.0, &[(&boundary, 25_000.1)])];
        let evicted = cache.evict_cost_pressure(&|_: &ContractKey| (0, 0), &above);
        assert_eq!(evicted.len(), 1);
        assert_eq!(evicted[0].key, boundary);
    }

    /// A LOCAL client subscription protects exactly like a downstream one.
    #[test]
    fn evict_cost_pressure_local_subscription_protects() {
        let (mut cache, clock) = make_cache(1024 * 1024);
        let hot = make_key(1);
        cache.record_access(hot, 121, AccessType::Put, 1, |_| (0, 0));
        clock.advance_time(COST_RATE_MIN_WINDOW + Duration::from_secs(1));
        let axes = [cost_axis(100_000.0, 50_000.0, &[(&hot, 90_000.0)])];
        let evicted = cache.evict_cost_pressure(&|_: &ContractKey| (1, 0), &axes);
        assert!(
            evicted.is_empty(),
            "a locally-subscribed contract is never a cost victim"
        );
        assert!(cache.get(&hot).is_some());
    }

    /// The absolute floor gates the axis: a node doing little total update
    /// work never cost-evicts, even at a 100% share.
    #[test]
    fn evict_cost_pressure_respects_absolute_floor() {
        let (mut cache, clock) = make_cache(1024 * 1024);
        let only = make_key(1);
        cache.record_access(only, 121, AccessType::Put, 1, |_| (0, 0));
        clock.advance_time(COST_RATE_MIN_WINDOW + Duration::from_secs(1));
        // Total below the floor: the lone contract holds 100% of not-much.
        let axes = [cost_axis(10_000.0, 50_000.0, &[(&only, 10_000.0)])];
        let evicted = cache.evict_cost_pressure(&|_: &ContractKey| (0, 0), &axes);
        assert!(
            evicted.is_empty(),
            "sub-floor totals never trigger cost pressure"
        );
        // Exactly AT the floor also does not trigger (strict >).
        let axes = [cost_axis(50_000.0, 50_000.0, &[(&only, 50_000.0)])];
        assert!(
            cache
                .evict_cost_pressure(&|_: &ContractKey| (0, 0), &axes)
                .is_empty()
        );
        assert_eq!(cache.stats().cost_evictions_total, 0);
    }

    /// The share threshold gates candidacy: many small zero-sub contracts
    /// none of which dominates are all retained.
    #[test]
    fn evict_cost_pressure_respects_share_threshold() {
        let (mut cache, clock) = make_cache(1024 * 1024);
        let a = make_key(1);
        let b = make_key(2);
        cache.record_access(a, 121, AccessType::Put, 1, |_| (0, 0));
        cache.record_access(b, 121, AccessType::Put, 1, |_| (0, 0));
        clock.advance_time(COST_RATE_MIN_WINDOW + Duration::from_secs(1));
        // Each holds 20% — above the floor in total, but no single offender
        // exceeds the 25% share.
        let axes = [cost_axis(
            100_000.0,
            50_000.0,
            &[(&a, 20_000.0), (&b, 20_000.0)],
        )];
        let evicted = cache.evict_cost_pressure(&|_: &ContractKey| (0, 0), &axes);
        assert!(
            evicted.is_empty(),
            "no single contract dominates → no eviction"
        );
    }

    /// Multiple super-threshold offenders are shed in descending-rate order
    /// (the deficit is covered when every super-threshold offender is gone),
    /// and a second axis naturally skips contracts already shed by the first.
    #[test]
    fn evict_cost_pressure_sheds_all_super_threshold_offenders_descending() {
        let (mut cache, clock) = make_cache(1024 * 1024);
        let big = make_key(1);
        let bigger = make_key(2);
        let small = make_key(3);
        cache.record_access(big, 121, AccessType::Put, 1, |_| (0, 0));
        cache.record_access(bigger, 121, AccessType::Put, 2, |_| (0, 0));
        cache.record_access(small, 121, AccessType::Put, 3, |_| (0, 0));
        clock.advance_time(COST_RATE_MIN_WINDOW + Duration::from_secs(1));
        let axes = [
            cost_axis(
                100_000.0,
                50_000.0,
                &[(&big, 30_000.0), (&bigger, 45_000.0), (&small, 10_000.0)],
            ),
            // Second axis where an already-shed contract also dominates: it
            // is gone from the hosted set, so only itself would qualify and
            // nothing double-evicts.
            cost_axis(2_000_000.0, 131_072.0, &[(&bigger, 1_900_000.0)]),
        ];
        let evicted = cache.evict_cost_pressure(&|_: &ContractKey| (0, 0), &axes);
        let keys: Vec<ContractKey> = evicted.iter().map(|e| e.key).collect();
        assert_eq!(
            keys,
            vec![bigger, big],
            "descending attributed-rate order; sub-threshold contract retained; \
             no double-eviction across axes"
        );
        assert!(cache.get(&small).is_some());
        assert_eq!(cache.stats().cost_evictions_total, 2);
    }

    #[test]
    fn test_empty_cache() {
        let (cache, _) = make_cache(1000);
        assert!(cache.is_empty());
        assert_eq!(cache.len(), 0);
        assert_eq!(cache.current_bytes(), 0);
        assert!(!cache.contains(&make_key(1)));
    }

    #[test]
    fn test_add_single_contract() {
        let (mut cache, _) = make_cache(1000);
        let key = make_key(1);

        let result = cache.record_access(key, 100, AccessType::Get, 0, |_| (0, 0));

        assert!(result.is_new);
        assert!(result.evicted.is_empty());
        assert!(cache.contains(&key));
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.current_bytes(), 100);

        let info = cache.get(&key).unwrap();
        assert_eq!(info.size_bytes, 100);
        assert_eq!(info.access_type, AccessType::Get);
    }

    #[test]
    fn test_refresh_existing_contract() {
        let (mut cache, time) = make_cache(1000);
        let key = make_key(1);

        // First access
        cache.record_access(key, 100, AccessType::Get, 0, |_| (0, 0));
        let first_access = cache.get(&key).unwrap().last_accessed;

        // Advance time and access again
        time.advance_time(Duration::from_secs(10));
        cache.record_access(key, 100, AccessType::Put, 0, |_| (0, 0));

        // Should still be one contract, but updated
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.current_bytes(), 100);

        let info = cache.get(&key).unwrap();
        assert_eq!(info.access_type, AccessType::Put);
        assert!(info.last_accessed > first_access);
    }

    /// Over budget, eviction happens IMMEDIATELY — there is no `min_ttl` floor
    /// (dropped 2026-07-08). Adding a third entry that pushes over budget sheds the
    /// least-recently-accessed entry at once; the just-inserted entry is protected.
    /// (The former `test_lru_eviction_respects_ttl` / `test_lru_eviction_after_ttl`
    /// pair, which asserted min_ttl grace then post-TTL eviction, was collapsed into
    /// this single no-floor pin.)
    #[test]
    fn test_over_budget_evicts_least_recent_no_min_ttl_floor() {
        // Cache with max 200 bytes.
        let (mut cache, _time) = make_cache(200);
        let key1 = make_key(1);
        let key2 = make_key(2);
        let key3 = make_key(3);

        // Add two entries (fits exactly, no eviction).
        cache.record_access(key1, 100, AccessType::Get, 0, |_| (0, 0));
        cache.record_access(key2, 100, AccessType::Get, 0, |_| (0, 0));
        assert_eq!(cache.current_bytes(), 200);

        // Add third entry - immediately evicts key1 (oldest); no TTL wait.
        let result = cache.record_access(key3, 100, AccessType::Get, 0, |_| (0, 0));
        assert!(result.is_new);
        assert_eq!(result.evicted, vec![(key1, 0)]);
        assert_eq!(cache.len(), 2);
        assert!(!cache.contains(&key1));
        assert!(cache.contains(&key2));
        assert!(cache.contains(&key3));
    }

    #[test]
    fn test_access_refreshes_lru_position() {
        let (mut cache, time) = make_cache(200);
        let key1 = make_key(1);
        let key2 = make_key(2);
        let key3 = make_key(3);

        // Add two contracts
        cache.record_access(key1, 100, AccessType::Get, 0, |_| (0, 0));
        cache.record_access(key2, 100, AccessType::Get, 0, |_| (0, 0));

        // GET key1 again - a real GET refreshes the eviction recency position,
        // so it becomes the LAST eviction candidate; key2 is now first.
        cache.record_access(key1, 100, AccessType::Get, 0, |_| (0, 0));

        // Eviction order (least-worthy first) should now be [key2, key1]
        let order = cache.keys_eviction_order();
        assert_eq!(order, vec![key2, key1]);

        // Advance past TTL and add key3 - should evict key2 (now oldest)
        time.advance_time(Duration::from_secs(61));
        let result = cache.record_access(key3, 100, AccessType::Get, 0, |_| (0, 0));

        assert_eq!(result.evicted, vec![(key2, 0)]);
        assert!(cache.contains(&key1));
        assert!(!cache.contains(&key2));
        assert!(cache.contains(&key3));
    }

    #[test]
    fn test_touch_refreshes_ttl() {
        let (mut cache, time) = make_cache(200);
        let key1 = make_key(1);
        let key2 = make_key(2);
        let key3 = make_key(3);

        // Add two entries
        cache.record_access(key1, 100, AccessType::Get, 0, |_| (0, 0));
        cache.record_access(key2, 100, AccessType::Get, 0, |_| (0, 0));

        // Advance time by 50 seconds
        time.advance_time(Duration::from_secs(50));

        // Touch key1 (simulating UPDATE received)
        cache.touch(&key1);

        // Advance another 15 seconds (key1 now at 15s, key2 at 65s)
        time.advance_time(Duration::from_secs(15));

        // Add key3 - should evict key2 (past TTL), NOT key1 (recently touched)
        let result = cache.record_access(key3, 100, AccessType::Get, 0, |_| (0, 0));

        assert_eq!(
            result.evicted,
            vec![(key2, 0)],
            "Should evict key2 which is past TTL"
        );
        assert!(
            cache.contains(&key1),
            "key1 should remain (touched recently)"
        );
        assert!(cache.contains(&key3));
    }

    #[test]
    fn test_large_contract_evicts_multiple() {
        let (mut cache, time) = make_cache(300);

        let small1 = make_key(1);
        let small2 = make_key(2);
        let small3 = make_key(3);
        let large = make_key(4);

        // Add three small contracts
        cache.record_access(small1, 100, AccessType::Get, 0, |_| (0, 0));
        cache.record_access(small2, 100, AccessType::Get, 0, |_| (0, 0));
        cache.record_access(small3, 100, AccessType::Get, 0, |_| (0, 0));
        assert_eq!(cache.current_bytes(), 300);

        // Advance past TTL
        time.advance_time(Duration::from_secs(61));

        // Add one large contract - should evict two small ones
        let result = cache.record_access(large, 200, AccessType::Put, 0, |_| (0, 0));

        assert_eq!(result.evicted.len(), 2);
        assert_eq!(result.evicted[0], (small1, 0)); // Oldest first
        assert_eq!(result.evicted[1], (small2, 0));
        assert!(!cache.contains(&small1));
        assert!(!cache.contains(&small2));
        assert!(cache.contains(&small3));
        assert!(cache.contains(&large));
    }

    #[test]
    fn test_sweep_expired() {
        // Seed three entries under a generous budget (no auto-evict), then tighten
        // so the cache sits over budget for the sweep. (There is no `min_ttl` floor
        // since 2026-07-08, so record_access sheds to budget immediately — the
        // "3 resident over budget" state is only reachable via a budget shrink.)
        let (mut cache, _time) = make_cache(100_000);
        let key1 = make_key(1);
        let key2 = make_key(2);
        let key3 = make_key(3);

        cache.record_access(key1, 100, AccessType::Get, 0, |_| (0, 0)); // recency: oldest
        cache.record_access(key2, 100, AccessType::Get, 0, |_| (0, 0));
        cache.record_access(key3, 100, AccessType::Get, 0, |_| (0, 0));
        cache.set_budget_for_test(200);
        assert_eq!(cache.len(), 3);
        assert_eq!(cache.current_bytes(), 300);

        // Sweep evicts the least-recently-accessed entry (key1) to get back under
        // budget.
        let evicted = cache.sweep_expired(|_| (0, 0), MemoryPressure::AtCapacity);
        assert_eq!(evicted_pairs(&evicted), vec![(key1, 0)]);
        assert_eq!(cache.current_bytes(), 200);
    }

    #[test]
    fn test_sweep_orders_subscribed_last() {
        // Seed three entries under a generous budget (distinct recency), then
        // tighten so the sweep runs over budget.
        let (mut cache, _time) = make_cache(100_000);
        let key1 = make_key(1);
        let key2 = make_key(2);
        let key3 = make_key(3);

        cache.record_access(key1, 100, AccessType::Get, 0, |_| (0, 0));
        cache.record_access(key2, 100, AccessType::Get, 0, |_| (0, 0));
        cache.record_access(key3, 100, AccessType::Get, 0, |_| (0, 0));
        cache.set_budget_for_test(200);

        // Sweep with a subscriber count that makes key1 subscribed (downstream).
        // Under subscriber-primary ordering it sorts LAST, so the zero-subscriber
        // key2 is shed first — one eviction is enough to get back under budget, so
        // key1 survives (ordered last, not hard-pinned).
        let evicted =
            cache.sweep_expired(|k| (0, (*k == key1) as usize), MemoryPressure::AtCapacity);

        // key1 (subscribed) survives, key2 (zero-subscriber) evicted to get under budget
        assert_eq!(evicted_pairs(&evicted), vec![(key2, 0)]);
        assert!(cache.contains(&key1));
        assert!(!cache.contains(&key2));
        assert!(cache.contains(&key3));
        assert_eq!(cache.current_bytes(), 200);
    }

    /// `record_access` orders subscribed contracts LAST: over budget past TTL,
    /// the subscribed entry survives while a zero-subscriber past-TTL entry is
    /// shed instead (one eviction is enough to get back under budget). It is NOT
    /// a hard pin — see `evict_all_subscribed_sheds_fewest_as_last_resort` for
    /// the last-resort shed when EVERY contract is subscribed.
    #[test]
    fn test_record_access_orders_subscribed_last() {
        let (mut cache, time) = make_cache(200);
        let retained = make_key(1);
        let evictable = make_key(2);
        let trigger = make_key(3);

        // Fill the cache: `retained` (oldest) then `evictable`.
        cache.record_access(retained, 100, AccessType::Get, 0, |_| (0, 0));
        cache.record_access(evictable, 100, AccessType::Get, 0, |_| (0, 0));
        assert_eq!(cache.current_bytes(), 200);

        // Advance past TTL so both existing entries are eviction-eligible.
        time.advance_time(Duration::from_secs(61));

        // Insert a third entry, over budget. `retained` is the oldest, so a
        // naive LRU eviction would drop it first — but it is subscribed
        // (downstream), so under subscriber-primary ordering it sorts LAST and the
        // zero-subscriber `evictable` is shed first. One eviction is enough, so
        // `retained` survives (ordered last, not hard-pinned).
        let result = cache.record_access(trigger, 100, AccessType::Get, 0, |k| {
            (0, (*k == retained) as usize)
        });

        assert_eq!(
            result.evicted,
            vec![(evictable, 0)],
            "the subscribed contract is ordered last; the zero-subscriber \
             past-TTL contract must be evicted instead"
        );
        assert!(
            cache.contains(&retained),
            "subscribed contract survives while a zero-subscriber one can be shed"
        );
        assert!(!cache.contains(&evictable));
        assert!(cache.contains(&trigger));
    }

    /// The contract inserted by `record_access` is the op-scoped `protected` key,
    /// so it is never evicted by the same call even when the insert pushes over
    /// budget — the backstop that replaces the old `min_ttl` age-0 guarantee (now
    /// that `min_ttl` is dropped, 2026-07-08). It is also the most-recently-
    /// accessed, so it sorts last regardless.
    #[test]
    fn test_record_access_never_evicts_the_new_entry() {
        let (mut cache, _time) = make_cache(100);
        let first = make_key(1);
        let second = make_key(2);

        cache.record_access(first, 100, AccessType::Get, 0, |_| (0, 0));

        // Inserting `second` puts the cache over budget; `first` (older, zero-
        // subscriber) is evicted, but the just-inserted `second` (the op-protected
        // key) must survive.
        let result = cache.record_access(second, 100, AccessType::Get, 0, |_| (0, 0));
        assert_eq!(result.evicted, vec![(first, 0)]);
        assert!(cache.contains(&second));
        assert!(!cache.contains(&first));
    }

    #[test]
    fn test_touch_non_existent_is_no_op() {
        let (mut cache, _) = make_cache(1000);
        let key = make_key(1);

        // Touch a key that doesn't exist
        cache.touch(&key);

        // Should remain empty
        assert!(cache.is_empty());
        assert!(!cache.contains(&key));
    }

    #[test]
    fn test_access_types() {
        let (mut cache, _) = make_cache(1000);
        let key = make_key(1);

        // Test each access type is recorded correctly
        cache.record_access(key, 100, AccessType::Get, 0, |_| (0, 0));
        assert_eq!(cache.get(&key).unwrap().access_type, AccessType::Get);

        cache.record_access(key, 100, AccessType::Put, 0, |_| (0, 0));
        assert_eq!(cache.get(&key).unwrap().access_type, AccessType::Put);

        cache.record_access(key, 100, AccessType::Subscribe, 0, |_| (0, 0));
        assert_eq!(cache.get(&key).unwrap().access_type, AccessType::Subscribe);
    }

    #[test]
    fn test_contract_size_change() {
        let (mut cache, _) = make_cache(1000);
        let key = make_key(1);

        // Add contract with initial size
        cache.record_access(key, 100, AccessType::Get, 0, |_| (0, 0));
        assert_eq!(cache.current_bytes(), 100);
        assert_eq!(cache.get(&key).unwrap().size_bytes, 100);

        // Contract state grows
        cache.record_access(key, 200, AccessType::Put, 0, |_| (0, 0));
        assert_eq!(cache.current_bytes(), 200);
        assert_eq!(cache.get(&key).unwrap().size_bytes, 200);

        // Contract state shrinks
        cache.record_access(key, 150, AccessType::Put, 0, |_| (0, 0));
        assert_eq!(cache.current_bytes(), 150);
        assert_eq!(cache.get(&key).unwrap().size_bytes, 150);
    }

    /// An UPDATE re-charges an already-hosted entry through
    /// `refresh_entry_size`, not `record_access`. Size and `current_bytes`
    /// follow the stored state; recency, access type, read count and the
    /// generation snapshot stay as the last real access left them.
    #[test]
    fn test_refresh_entry_size_adjusts_bytes_only() {
        let (mut cache, time) = make_cache(1000);
        let key = make_key(1);
        let other = make_key(2);

        cache.record_access(key, 100, AccessType::Get, 7, |_| (0, 0));
        cache.record_access(other, 50, AccessType::Get, 0, |_| (0, 0));
        let before = cache.get(&key).unwrap().clone();
        time.advance_time(Duration::from_secs(60));

        // Contract state grows through an UPDATE
        cache.refresh_entry_size(&key, 400);
        assert_eq!(cache.current_bytes(), 450);
        let after = cache.get(&key).unwrap();
        assert_eq!(after.size_bytes, 400);
        assert_eq!(after.recency_seq, before.recency_seq);
        assert_eq!(after.last_access_seq, before.last_access_seq);
        assert_eq!(after.last_accessed, before.last_accessed);
        assert_eq!(after.last_genuine_access, before.last_genuine_access);
        assert_eq!(after.access_type, before.access_type);
        assert_eq!(after.read_count, before.read_count);
        assert_eq!(after.write_generation, 7);

        // Contract state shrinks through an UPDATE
        cache.refresh_entry_size(&key, 10);
        assert_eq!(cache.current_bytes(), 60);
        assert_eq!(cache.get(&key).unwrap().size_bytes, 10);

        // Not hosted: no phantom entry, nothing charged
        let absent = make_key(3);
        cache.refresh_entry_size(&absent, 500);
        assert!(!cache.contains(&absent));
        assert_eq!(cache.current_bytes(), 60);
        assert_eq!(cache.len(), 2);
    }

    /// Contracts hosted small and then grown through UPDATE count toward the
    /// byte budget, so the next sweep sheds the overage. Before
    /// `refresh_entry_size` they stayed charged their PUT-time size,
    /// `current_bytes` never crossed the budget and the sweep evicted nothing
    /// however much state the UPDATEs had stored.
    #[test]
    fn test_sweep_evicts_contracts_grown_by_update() {
        let (mut cache, _time) = make_cache(1000);
        let keys = [make_key(1), make_key(2), make_key(3), make_key(4)];

        for key in keys {
            cache.record_access(key, 1, AccessType::Put, 0, |_| (0, 0)); // recency: keys[0] oldest
        }
        assert_eq!(cache.current_bytes(), 4);

        // One UPDATE per contract grows its state to 400 bytes. The refresh
        // itself evicts nothing.
        for key in &keys {
            cache.refresh_entry_size(key, 400);
        }
        assert_eq!(cache.len(), 4);
        assert_eq!(cache.current_bytes(), 1600);

        // Sweep sheds least-recently-accessed entries until back under budget.
        let evicted = cache.sweep_expired(|_| (0, 0), MemoryPressure::AtCapacity);
        assert_eq!(evicted_pairs(&evicted), vec![(keys[0], 0), (keys[1], 0)]);
        assert!(cache.contains(&keys[2]));
        assert!(cache.contains(&keys[3]));
        assert_eq!(cache.current_bytes(), 800);
    }

    #[test]
    fn test_iter_returns_all_hosted_keys() {
        let (mut cache, _) = make_cache(1000);

        // Empty cache yields no keys
        assert_eq!(cache.iter().count(), 0);

        let key1 = make_key(1);
        let key2 = make_key(2);
        let key3 = make_key(3);

        cache.record_access(key1, 100, AccessType::Get, 0, |_| (0, 0));
        cache.record_access(key2, 100, AccessType::Put, 0, |_| (0, 0));
        cache.record_access(key3, 100, AccessType::Subscribe, 0, |_| (0, 0));

        let keys: Vec<ContractKey> = cache.iter().collect();
        assert_eq!(keys.len(), 3);
        assert!(keys.contains(&key1));
        assert!(keys.contains(&key2));
        assert!(keys.contains(&key3));
    }

    /// `record_access` MUST capture the supplied `write_generation` on
    /// the inserted entry AND surface it on the `RecordAccessResult.evicted`
    /// tuple when that entry is later evicted by a subsequent
    /// `record_access`. This is the load-bearing flow for the
    /// EvictContract re-host race fix — `RuntimePool::remove_contract`
    /// compares this captured generation against the then-current
    /// generation to decide whether a write raced ahead of the eviction.
    /// Regression test for PR #4212 review round C.
    #[test]
    fn test_record_access_carries_write_generation_through_eviction() {
        let (mut cache, time) = make_cache(100);
        let evicted_key = make_key(1);
        let trigger_key = make_key(2);

        // Insert `evicted_key` with a specific captured generation.
        let captured_generation: u64 = 0xABCD_EF42;
        let first = cache.record_access(
            evicted_key,
            100,
            AccessType::Get,
            captured_generation,
            |_| (0, 0),
        );
        assert!(first.evicted.is_empty(), "first insert evicts nothing");
        assert_eq!(
            cache
                .get(&evicted_key)
                .expect("just inserted")
                .write_generation,
            captured_generation,
            "captured generation must be stored on the HostedContract entry"
        );

        // Advance past TTL and trigger an over-budget insert; this must
        // evict `evicted_key` and emit the captured generation alongside
        // it on the result tuple.
        time.advance_time(Duration::from_secs(61));
        let result = cache.record_access(
            trigger_key,
            100,
            AccessType::Get,
            999, // trigger's own generation is irrelevant to the eviction
            |_| (0, 0),
        );
        assert_eq!(
            result.evicted,
            vec![(evicted_key, captured_generation)],
            "evicted tuple must carry the generation captured atomically \
             when the evicted entry was inserted"
        );
    }

    /// Re-accessing an existing entry refreshes its captured generation.
    ///
    /// Rationale: a re-access (GET/PUT/SUBSCRIBE) is a fresh "I'm
    /// hosting this state" assertion. If a state write bumped the
    /// generation between the original insert and the refresh, the
    /// refresh must adopt the new generation so a later eviction
    /// captures the correct generation snapshot.
    #[test]
    fn test_record_access_refresh_updates_write_generation() {
        let (mut cache, _) = make_cache(1000);
        let key = make_key(7);

        cache.record_access(key, 100, AccessType::Get, 1, |_| (0, 0));
        assert_eq!(cache.get(&key).unwrap().write_generation, 1);

        // Refresh with a higher generation (simulates a state write that
        // bumped the generation between the original insert and a later
        // GET/PUT/SUBSCRIBE re-access).
        cache.record_access(key, 100, AccessType::Put, 5, |_| (0, 0));
        assert_eq!(
            cache.get(&key).unwrap().write_generation,
            5,
            "re-access must refresh the captured generation snapshot"
        );
    }

    /// Age gate: has_recent_local_client_access returns false after the
    /// max_age window expires. This is the TTL enforcement for the cleanup
    /// exemption rule (AGENTS.md).
    #[test]
    fn test_local_client_access_age_gate_expiry() {
        let lease = Duration::from_secs(480); // SUBSCRIPTION_LEASE_DURATION
        let (mut cache, time) = make_cache(10000);
        let key = make_key(1);

        cache.record_access(key, 100, AccessType::Get, 0, |_| (0, 0));
        cache.mark_local_client_access(&key);

        // Immediately after marking: recent access is true
        assert!(cache.has_local_client_access(&key));
        assert!(cache.has_recent_local_client_access(&key, lease));

        // Advance time just under the lease -- still recent
        time.advance_time(lease - Duration::from_secs(1));
        assert!(cache.has_recent_local_client_access(&key, lease));

        // Advance past the lease -- no longer recent
        time.advance_time(Duration::from_secs(2));
        assert!(
            !cache.has_recent_local_client_access(&key, lease),
            "Contract should exit renewal after lease expires"
        );

        // The flag itself is still set (sticky)
        assert!(
            cache.has_local_client_access(&key),
            "Flag should remain sticky even after age gate expires"
        );

        // Re-marking refreshes the timestamp
        cache.mark_local_client_access(&key);
        assert!(
            cache.has_recent_local_client_access(&key, lease),
            "Re-marking should refresh the age gate"
        );
    }

    #[test]
    fn eviction_ordered_scores_matches_key_order_and_carries_fields() {
        // The dashboard reads `eviction_ordered_scores` (production) to render
        // piece A's demand-driven eviction. It must yield the same order as the
        // test-only `keys_eviction_order` and carry each entry's score fields.
        let (mut cache, _) = make_cache(10_000);
        let key1 = make_key(1);
        let key2 = make_key(2);
        let key3 = make_key(3);
        cache.record_access(key1, 111, AccessType::Get, 0, |_| (0, 0));
        cache.record_access(key2, 222, AccessType::Get, 0, |_| (0, 0));
        cache.record_access(key3, 333, AccessType::Get, 0, |_| (0, 0));

        let scores = cache.eviction_ordered_scores();
        let score_keys: Vec<_> = scores.iter().map(|s| s.key).collect();
        assert_eq!(
            score_keys,
            cache.keys_eviction_order(),
            "eviction_ordered_scores must use the same order as keys_eviction_order"
        );
        for s in &scores {
            let entry = cache.get(&s.key).expect("scored key is in the cache");
            assert_eq!(s.size_bytes, entry.size_bytes);
            assert_eq!(s.read_count, entry.read_count);
            assert_eq!(s.recency_seq, entry.recency_seq);
        }
    }

    // The former `eviction_ordered_scores_flags_past_min_ttl_after_ttl_elapses`
    // test was DELETED: it exercised the `past_min_ttl` age gate, which no longer
    // exists (the `min_ttl` cold-start floor was dropped 2026-07-08 — invariant 3).
    // Dashboard eviction-eligibility is now "not in use" only; that half is
    // covered by `HostingManager::is_eviction_eligible` tests in hosting.rs.

    // --- Recently-abandoned priority (demand-credit strip) ---

    // Superseded by subscriber-primary eviction rework (#4642, PR-1): eviction
    // now orders by (subscriber_count, real-GET recency); demand/distance/
    // abandonment no longer drive eviction order. Retained as historical
    // documentation of the demoted demand machinery.
    #[ignore]
    #[test]
    fn test_record_abandonment_moves_entry_to_eviction_front() {
        let (mut cache, _) = make_cache(1000);
        let key1 = make_key(1);
        let key2 = make_key(2);
        let key3 = make_key(3);

        // Equal (neutral) demand -> equal keep_score; eviction order is by
        // access sequence: key1, key2, key3.
        cache.record_access(key1, 100, AccessType::Get, 0, |_| (0, 0));
        cache.record_access(key2, 100, AccessType::Get, 0, |_| (0, 0));
        cache.record_access(key3, 100, AccessType::Get, 0, |_| (0, 0));
        assert_eq!(cache.keys_eviction_order(), vec![key1, key2, key3]);

        // Abandon key3 — the most recently used — and its keep_score drops to
        // the floor (below the still-credited key1/key2), so it jumps to the
        // FRONT of the eviction order so budget pressure sees it first.
        cache.record_abandonment(&key3);
        assert_eq!(cache.keys_eviction_order(), vec![key3, key1, key2]);

        let info = cache.get(&key3).unwrap();
        assert!(
            info.abandoned_at.is_some(),
            "Abandonment must record a timestamp"
        );
        assert_eq!(
            info.keep_score,
            cache.eviction_floor(),
            "abandonment must strip demand credit to the floor"
        );
    }

    /// Decision 3 (invariant 3, 2026-07-08): the recency clock starts at
    /// subscription TERMINATION. `record_abandonment` (the termination hook) resets
    /// the contract's `recency_seq` to the current frontier, so a formerly-
    /// subscribed contract is NOT instantly evicted for an old last-read it accrued
    /// while parked in the subscription tier. Here `subscribed` has the OLDEST GET
    /// recency, but after termination it becomes the newest and survives; the
    /// genuinely-oldest zero-subscriber contract is the victim instead.
    #[test]
    fn record_abandonment_resets_recency_at_subscription_termination() {
        let (mut cache, _time) = make_cache(300); // 3x100-byte entries fit
        let subscribed = make_key(1);
        let older = make_key(2);
        let newer = make_key(3);
        let trigger = make_key(4);

        // Recency order after the GETs: subscribed < older < newer.
        cache.record_access(subscribed, 100, AccessType::Get, 0, |_| (0, 0));
        cache.record_access(older, 100, AccessType::Get, 0, |_| (0, 0));
        cache.record_access(newer, 100, AccessType::Get, 0, |_| (0, 0));

        // The subscription on `subscribed` terminates → recency reset to newest.
        cache.record_abandonment(&subscribed);
        assert!(
            cache.get(&subscribed).unwrap().recency_seq > cache.get(&newer).unwrap().recency_seq,
            "termination must reset recency to the frontier (newer than everything else)"
        );

        // Insert `trigger` over budget: the victim is the genuinely least-recent
        // zero-subscriber contract (`older`), NOT the formerly-subscribed one.
        let result = cache.record_access(trigger, 100, AccessType::Get, 0, |_| (0, 0));
        assert_eq!(
            result.evicted,
            vec![(older, 0)],
            "the least-recent zero-subscriber contract is shed; termination protected `subscribed`"
        );
        assert!(
            cache.contains(&subscribed),
            "the formerly-subscribed contract survived: termination reset its recency"
        );
        assert!(!cache.contains(&older));
    }

    #[test]
    fn test_record_abandonment_is_idempotent() {
        let (mut cache, time) = make_cache(1000);
        let key = make_key(1);
        cache.record_access(key, 100, AccessType::Get, 0, |_| (0, 0));

        cache.record_abandonment(&key);
        let first = cache.get(&key).unwrap().abandoned_at;
        assert!(first.is_some());

        time.advance_time(Duration::from_secs(5));
        cache.record_abandonment(&key);
        let second = cache.get(&key).unwrap().abandoned_at;

        // First abandonment timestamp wins — we want to time-from the
        // moment use ended, not from later re-marks.
        assert_eq!(first, second);
    }

    #[test]
    fn test_record_abandonment_missing_key_is_noop() {
        let (mut cache, _) = make_cache(1000);
        let key = make_key(42);
        // Should not panic, should not insert anything.
        cache.record_abandonment(&key);
        assert!(!cache.contains(&key));
        assert_eq!(cache.len(), 0);
    }

    #[test]
    fn test_record_access_clears_abandoned_marker() {
        let (mut cache, _) = make_cache(1000);
        let key = make_key(1);
        cache.record_access(key, 100, AccessType::Get, 0, |_| (0, 0));
        cache.record_abandonment(&key);
        assert!(cache.get(&key).unwrap().abandoned_at.is_some());

        // Fresh access — a re-subscribe or re-GET — clears the marker
        // and returns the entry to the LRU tail.
        cache.record_access(key, 100, AccessType::Get, 0, |_| (0, 0));
        assert!(
            cache.get(&key).unwrap().abandoned_at.is_none(),
            "record_access must clear abandoned_at"
        );
    }

    #[test]
    fn test_touch_clears_abandoned_marker() {
        let (mut cache, _) = make_cache(1000);
        let key = make_key(1);
        cache.record_access(key, 100, AccessType::Get, 0, |_| (0, 0));
        cache.record_abandonment(&key);

        cache.touch(&key);
        assert!(
            cache.get(&key).unwrap().abandoned_at.is_none(),
            "touch must clear abandoned_at"
        );
    }

    // Superseded by subscriber-primary eviction rework (#4642, PR-1): eviction
    // now orders by (subscriber_count, real-GET recency); demand/distance/
    // abandonment no longer drive eviction order. Retained as historical
    // documentation of the demoted demand machinery.
    #[ignore]
    #[test]
    fn test_abandoned_entry_evicted_before_active_under_pressure() {
        // Two entries, 100 bytes each, budget 200. Adding a third
        // pushes the cache 100 bytes over budget. Both existing entries
        // are past TTL. Without the abandonment bump key1 (oldest)
        // evicts; with the bump key2 (abandoned-and-bumped) evicts
        // even though key1 is older.
        let (mut cache, time) = make_cache(200);
        let key1 = make_key(1);
        let key2 = make_key(2);
        let key3 = make_key(3);

        cache.record_access(key1, 100, AccessType::Get, 0, |_| (0, 0));
        cache.record_access(key2, 100, AccessType::Get, 0, |_| (0, 0));

        // key2 is abandoned (latest in use, just lost its subscribers).
        cache.record_abandonment(&key2);

        // Both past TTL.
        time.advance_time(Duration::from_secs(61));

        // Insert key3: now over budget, must evict one. The abandoned
        // bucket means key2 goes first, even though key1 is the older
        // entry by `last_accessed`.
        let result = cache.record_access(key3, 100, AccessType::Get, 0, |_| (0, 0));
        assert!(result.is_new);
        assert_eq!(
            result.evicted,
            vec![(key2, 0)],
            "abandoned entry must evict first"
        );
        assert!(cache.contains(&key1));
        assert!(!cache.contains(&key2));
        assert!(cache.contains(&key3));
    }

    #[test]
    fn test_idle_persistence_preserved_when_under_pressure() {
        // Two entries, 100 bytes each, budget 1000. No pressure at all.
        // Abandoning an entry MUST NOT evict it — the network's
        // persistence-beyond-active-demand property only yields to
        // disk pressure, never to abandonment alone.
        let (mut cache, time) = make_cache(1000);
        let key1 = make_key(1);
        let key2 = make_key(2);

        cache.record_access(key1, 100, AccessType::Get, 0, |_| (0, 0));
        cache.record_access(key2, 100, AccessType::Get, 0, |_| (0, 0));

        cache.record_abandonment(&key2);
        time.advance_time(Duration::from_secs(3600));

        // No budget pressure → sweep_expired evicts nothing, abandoned
        // or otherwise.
        let evicted = cache.sweep_expired(|_| (0, 0), MemoryPressure::AtCapacity);
        assert!(evicted.is_empty(), "no pressure → no eviction");
        assert!(cache.contains(&key1));
        assert!(cache.contains(&key2));
    }

    // --- Capability-relative default budget + telemetry (A2) ---

    const MIB: u64 = 1024 * 1024;
    const GIB: u64 = 1024 * 1024 * 1024;

    /// The default budget scales with the memory the node may use, clamped to a
    /// sane floor/ceiling: `clamp(total_ram / 8, 128 MiB, 1 GiB)`.
    #[test]
    fn budget_for_ram_scales_and_clamps() {
        // Tiny box: total_ram / 8 is below the floor -> clamped up to MIN.
        assert_eq!(budget_for_ram(512 * MIB), MIN_DEFAULT_HOSTING_BUDGET_BYTES);
        assert_eq!(budget_for_ram(GIB), MIN_DEFAULT_HOSTING_BUDGET_BYTES);

        // Mid-range boxes scale linearly with RAM. The #4565 target: a 2 GiB VM
        // gets 256 MiB, far below the old flat 1 GiB, so it stops accumulating
        // hosted state toward OOM.
        assert_eq!(budget_for_ram(2 * GIB), 256 * MIB);
        assert_eq!(budget_for_ram(4 * GIB), 512 * MIB);

        // Ample-RAM box (>= 8 GiB) hits the ceiling, which equals the historical
        // flat default, so large gateways see NO change.
        assert_eq!(budget_for_ram(8 * GIB), MAX_DEFAULT_HOSTING_BUDGET_BYTES);
        assert_eq!(budget_for_ram(128 * GIB), MAX_DEFAULT_HOSTING_BUDGET_BYTES);
    }

    /// #4441 shape guard: the budget is RAM-SCALED, not a fixed count/constant.
    /// The old fixed >1024-contract cap was removed because it thrashed/OOM'd;
    /// the replacement budget must vary with RAM in the scaling band, and a
    /// memory-constrained box must get strictly LESS than a large one (and less
    /// than the old flat 1 GiB default).
    #[test]
    fn budget_for_ram_is_ram_scaled_not_fixed() {
        let small = budget_for_ram(2 * GIB);
        let large = budget_for_ram(6 * GIB);
        assert!(
            small < large,
            "budget must vary with RAM within the band, got small={small} large={large}"
        );
        assert!(
            small < MAX_DEFAULT_HOSTING_BUDGET_BYTES,
            "a memory-constrained box must get less than the old flat 1 GiB default"
        );
        // Genuinely a function of RAM, not a constant: distinct in-band inputs
        // give distinct budgets.
        assert_ne!(budget_for_ram(2 * GIB), budget_for_ram(3 * GIB));
        assert_ne!(budget_for_ram(3 * GIB), budget_for_ram(4 * GIB));
    }

    // --- Resident-overhead budget (#5325, counted since #5647) ---

    /// The budget is the configured share of the memory limit: 1/8 of the
    /// shipped 2 GiB `MemoryMax` is 256 MiB, and of nova's 125 GiB is 15.6 GiB.
    #[test]
    fn resident_overhead_budget_is_the_configured_share_of_the_limit() {
        assert_eq!(
            resident_overhead_budget_for(2 * GIB, DEFAULT_RESIDENT_OVERHEAD_MEM_SHARE),
            256 * 1024 * 1024
        );
        assert_eq!(
            resident_overhead_budget_for(125 * GIB, DEFAULT_RESIDENT_OVERHEAD_MEM_SHARE),
            125 * GIB / 8
        );
        assert_eq!(resident_overhead_budget_for(2 * GIB, 0.5), GIB);
    }

    /// A tiny host still gets the floor: 1/8 of 256 MiB is 32 MiB.
    #[test]
    fn resident_overhead_budget_floors_on_tiny_hosts() {
        assert_eq!(
            resident_overhead_budget_for(256 * 1024 * 1024, DEFAULT_RESIDENT_OVERHEAD_MEM_SHARE),
            MIN_RESIDENT_OVERHEAD_BUDGET_BYTES
        );
        assert_eq!(
            resident_overhead_budget_for(0, DEFAULT_RESIDENT_OVERHEAD_MEM_SHARE),
            MIN_RESIDENT_OVERHEAD_BUDGET_BYTES
        );
    }

    /// A non-finite (including +inf) or negative share collapses to the floor;
    /// a finite share above 1 is clamped to the whole limit. Never
    /// NaN-propagates into the budget.
    #[test]
    fn resident_overhead_budget_sanitizes_out_of_range_mem_share() {
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -1.0, 0.0] {
            assert_eq!(
                resident_overhead_budget_for(2 * GIB, bad),
                MIN_RESIDENT_OVERHEAD_BUDGET_BYTES,
                "share {bad} must collapse to the floor"
            );
        }
        assert_eq!(resident_overhead_budget_for(2 * GIB, 7.0), 2 * GIB);
    }

    /// Whole-node composition at the shipped shapes: every declared cache
    /// ceiling plus the hosting budget must leave at least a quarter of the
    /// memory limit for the fixed runtime (binary, thread stacks, allocator
    /// overhead). Profiled on a 2 GiB peer on 2026-10-01 (#5647), that fixed
    /// part was ~200 MiB, about 10% of the limit.
    #[test]
    fn declared_caches_plus_hosting_budget_leave_room_for_the_runtime() {
        const MAX_POOL_SIZE: usize = 16;
        for (label, limit) in [
            ("1 GiB VPS", GIB),
            ("2 GiB peer", 2 * GIB),
            ("4 GiB host", 4 * GIB),
            ("8 GiB host", 8 * GIB),
            ("gateway", 7_600 * 1024 * 1024),
        ] {
            for pool_size in [1, 4, MAX_POOL_SIZE] {
                let caches =
                    crate::contract::declared_cache_ceiling(limit as usize, pool_size) as u64;
                let hosting =
                    resident_overhead_budget_for(limit, DEFAULT_RESIDENT_OVERHEAD_MEM_SHARE);
                // QUIC, data on or off (#5940 buffer budget): the larger of
                // every connection a data path at the connection cap, and
                // every connection a shadow path at the default limit.
                let transport =
                    crate::transport::quic::config::quic_memory_ceiling(limit as usize) as u64;
                assert!(
                    caches + hosting + transport <= limit / 4 * 3,
                    "{label} with {pool_size} workers: caches {caches} + hosting {hosting} \
                     + QUIC transport {transport} must stay within 75% of {limit}"
                );
            }
        }
    }

    /// The desktop profile's envelope covers its reloadable caches and QUIC
    /// transport only. The hosting resident-overhead budget is sized from the
    /// real memory limit on every profile (`hosting_memory_limit`), so it is
    /// not checked against the 512 MiB desktop cap. The aggregate-safety test
    /// above covers desktop only indirectly: it checks server rows, and each
    /// desktop term (caches, QUIC, hosting) is at most the server term at the
    /// same memory limit.
    #[test]
    fn desktop_profile_caches_stay_within_envelope() {
        let limit = crate::config::DESKTOP_MEMORY_LIMIT_BYTES as u64;
        let pool_size = crate::config::DESKTOP_MAX_RUNTIME_POOL_SIZE;
        let caches = crate::contract::declared_cache_ceiling(limit as usize, pool_size) as u64;
        let transport = crate::transport::quic::config::quic_memory_ceiling(
            crate::config::DESKTOP_QUIC_MEMORY_LIMIT_BYTES,
        ) as u64;
        assert!(
            caches <= 286 * MIB,
            "desktop caches ({caches}) must stay within 286 MiB"
        );
        assert!(
            caches + transport <= 556 * MIB,
            "desktop caches ({caches}) + QUIC transport ({transport}) must stay within 556 MiB"
        );
    }

    /// #5647 regression, in onlyabrak's production shape: 1,627 hosted
    /// contracts that share one module and whose summaries are small, with a
    /// ~1.66 GB resident budget. The old count axis charged 1 MiB each
    /// (1,706 MB) while the whole process used 577 MB, and evicted thousands of
    /// contracts. Counted, the same set holds a few hundred KB plus its
    /// summaries and must not be evicted.
    #[test]
    fn many_contracts_with_small_summaries_are_not_evicted() {
        let (mut cache, clock) = make_cache(GIB);
        cache.set_resident_overhead_budget_bytes(1_659_983_872);
        let summary_bytes = 4 * 1024; // a few neighbours' small summaries
        cache.set_interest_bytes_provider(std::sync::Arc::new(move |_| summary_bytes));
        for i in 0..1627u32 {
            cache.record_access(make_key_u32(i), 16 * 1024, AccessType::Put, 1, |_| (0, 0));
        }
        clock.advance_time(RESIDENT_OVERHEAD_SUSTAINED_WINDOW);
        let evicted = cache.sweep_expired(|_: &ContractKey| (0, 0), MemoryPressure::AtCapacity);
        assert!(
            evicted.is_empty(),
            "nothing is over budget, nothing may be evicted"
        );
        let stats = cache.stats();
        assert_eq!(stats.contract_count, 1627);
        assert_eq!(stats.resident_overhead_evictions_total, 0);
        assert_eq!(
            stats.resident_overhead_bytes,
            1627 * (HOSTED_ENTRY_BYTES + summary_bytes)
        );
    }

    /// The counted bytes, not the contract count, decide: contracts whose
    /// neighbours hold large summaries are what push the node over, and the
    /// sweep stops as soon as the evicted contracts' bytes bring it back under.
    #[test]
    fn interest_bytes_drive_resident_eviction_and_stop_at_budget() {
        let (mut cache, clock) = make_cache(GIB);
        let heavy = 1024 * 1024; // 1 MiB of neighbour summaries
        // Keys 0..4 are heavy, 4..20 are light; budget fits 2 heavy + all light.
        let budget = 2 * heavy + 20 * (HOSTED_ENTRY_BYTES + 10);
        cache.set_resident_overhead_budget_bytes(budget);
        cache.set_interest_bytes_provider(std::sync::Arc::new(move |key: &ContractKey| {
            let seed = u32::from_le_bytes(key.id().as_bytes()[..4].try_into().unwrap());
            if seed < 4 { heavy } else { 10 }
        }));
        for i in 0..20u32 {
            cache.record_access(make_key_u32(i), 10, AccessType::Put, 1, |_| (0, 0));
        }
        // The provider's bytes are charged at the next sweep, then the breach
        // has to be sustained before it evicts.
        let first = cache.sweep_expired(|_: &ContractKey| (0, 0), MemoryPressure::AtCapacity);
        assert!(first.is_empty(), "an instantaneous breach must not evict");
        assert!(cache.stats().resident_overhead_bytes > budget);
        clock.advance_time(RESIDENT_OVERHEAD_SUSTAINED_WINDOW / 2 + Duration::from_secs(1));
        let evicted = cache.sweep_expired(|_: &ContractKey| (0, 0), MemoryPressure::AtCapacity);
        let stats = cache.stats();
        assert!(
            stats.resident_overhead_bytes <= budget,
            "the sweep must bring counted bytes back under budget"
        );
        // Victim order is recency (all zero-demand): keys 0..=k go first. The
        // first two evictions are heavy and already bring it under, so exactly
        // two go, not every contract.
        assert_eq!(
            evicted.len(),
            2,
            "eviction must stop once back under budget"
        );
        assert_eq!(stats.contract_count, 18);
    }

    /// Review finding (#5779): between sweeps the provider's live value can fall
    /// (a neighbour disconnects). Eviction must subtract what was CHARGED at the
    /// last refresh, or a stale-high total makes one run shed far more contracts
    /// than the overage it was trying to clear.
    #[test]
    fn eviction_subtracts_charged_bytes_not_the_current_provider_value() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU64, Ordering};
        let (mut cache, clock) = make_cache(GIB);
        let per_contract = Arc::new(AtomicU64::new(1024 * 1024));
        let reader = per_contract.clone();
        cache.set_interest_bytes_provider(Arc::new(move |_| reader.load(Ordering::Relaxed)));
        // Budget fits 18 of 20 contracts at 1 MiB each.
        cache.set_resident_overhead_budget_bytes(18 * (1024 * 1024 + HOSTED_ENTRY_BYTES));
        for i in 0..20u32 {
            cache.record_access(make_key_u32(i), 10, AccessType::Put, 1, |_| (0, 0));
        }
        assert!(
            cache
                .sweep_expired(|_: &ContractKey| (0, 0), MemoryPressure::AtCapacity)
                .is_empty()
        );
        // The live value collapses before the sustained breach is acted on.
        per_contract.store(0, Ordering::Relaxed);
        clock.advance_time(RESIDENT_OVERHEAD_SUSTAINED_WINDOW / 2 + Duration::from_secs(1));
        // An access-triggered eviction (no refresh) must shed exactly what the
        // charged total is over by. The newcomer adds its entry charge, so the
        // cache holds 20 charged contracts plus one entry against a budget of
        // 18: two evictions leave it one entry charge over, and a third clears
        // it, leaving 17 old contracts and the protected newcomer.
        cache.record_access(make_key_u32(1000), 10, AccessType::Put, 1, |_| (0, 0));
        let stats = cache.stats();
        assert_eq!(
            stats.contract_count, 18,
            "subtracting the live value (0) instead of the charged 1 MiB would \
             have shed nearly every contract"
        );
        assert_eq!(stats.budget_evictions_total, 3);
        assert_eq!(stats.resident_overhead_evictions_total, 3);
        assert_eq!(
            stats.resident_overhead_evicted_charged_bytes_total,
            3 * (1024 * 1024 + HOSTED_ENTRY_BYTES),
            "the freed-bytes counter records what was charged to each victim"
        );
        assert_eq!(
            stats.resident_overhead_bytes,
            17 * (1024 * 1024 + HOSTED_ENTRY_BYTES) + HOSTED_ENTRY_BYTES
        );
    }

    /// Cost-pressure eviction removes the victim's charged interest bytes from
    /// the resident total, like the over-budget path (#5647).
    #[test]
    fn cost_eviction_subtracts_charged_interest_bytes() {
        let (mut cache, clock) = make_cache(GIB);
        let per_contract = 1024 * 1024;
        cache.set_interest_bytes_provider(std::sync::Arc::new(move |_| per_contract));
        let junk = make_key(1);
        let quiet = make_key(2);
        cache.record_access(junk, 10, AccessType::Put, 1, |_| (0, 0));
        cache.record_access(quiet, 10, AccessType::Put, 1, |_| (0, 0));
        cache.refresh_interest_bytes();
        assert_eq!(
            cache.stats().resident_overhead_bytes,
            2 * (HOSTED_ENTRY_BYTES + per_contract)
        );
        clock.advance_time(COST_RATE_MIN_WINDOW + Duration::from_secs(1));
        let axes = [cost_axis(100_000.0, 50_000.0, &[(&junk, 90_000.0)])];
        let evicted = cache.evict_cost_pressure(&|_: &ContractKey| (0, 0), &axes);
        assert_eq!(evicted.len(), 1);
        let stats = cache.stats();
        assert_eq!(
            stats.resident_overhead_bytes,
            HOSTED_ENTRY_BYTES + per_contract
        );
        assert_eq!(
            stats.resident_overhead_evicted_charged_bytes_total, 0,
            "a cost eviction is not a resident-overhead eviction"
        );
    }

    /// A contract hosted and evicted between two sweeps was never refreshed,
    /// so it was charged only its entry. Evicting it must subtract that and
    /// nothing more, leaving the other contracts' charges intact, and the next
    /// refresh must re-sum to exactly what the provider reports (#5647).
    #[test]
    fn contract_hosted_and_evicted_between_sweeps_keeps_the_total_exact() {
        let (mut cache, _clock) = make_cache(100);
        let per_contract = 1024 * 1024;
        cache.set_interest_bytes_provider(std::sync::Arc::new(move |_| per_contract));
        let a = make_key(1);
        let b = make_key(2);
        let x = make_key(3);
        let y = make_key(4);
        cache.record_access(a, 10, AccessType::Put, 1, |_| (0, 0));
        cache.record_access(b, 10, AccessType::Put, 1, |_| (0, 0));
        cache.refresh_interest_bytes();
        // X arrives after the refresh, so it is charged its entry only.
        cache.record_access(x, 10, AccessType::Put, 1, |_| (0, 0));
        assert_eq!(
            cache.stats().resident_overhead_bytes,
            2 * (HOSTED_ENTRY_BYTES + per_contract) + HOSTED_ENTRY_BYTES
        );
        // Y pushes state bytes over the 100-byte budget. A and B have a
        // downstream subscriber, so X is the zero-demand victim.
        let counts = |key: &ContractKey| {
            if *key == a || *key == b {
                (0, 1)
            } else {
                (0, 0)
            }
        };
        let evicted = cache
            .record_access(y, 75, AccessType::Put, 1, counts)
            .evicted;
        assert_eq!(evicted.iter().map(|(k, _)| *k).collect::<Vec<_>>(), vec![x]);
        assert_eq!(
            cache.stats().resident_overhead_bytes,
            2 * (HOSTED_ENTRY_BYTES + per_contract) + HOSTED_ENTRY_BYTES,
            "X's eviction subtracts its entry charge only; Y adds its entry"
        );
        cache.refresh_interest_bytes();
        assert_eq!(
            cache.stats().resident_overhead_bytes,
            3 * (HOSTED_ENTRY_BYTES + per_contract)
        );
    }

    /// Without a provider (unit tests, or before the op manager attaches) the
    /// interest bytes are zero, so only the fixed per-entry charge counts.
    #[test]
    fn resident_overhead_without_provider_counts_entries_only() {
        let (mut cache, _clock) = make_cache(GIB);
        for i in 0..3u32 {
            cache.record_access(make_key_u32(i), 10, AccessType::Put, 1, |_| (0, 0));
        }
        cache.refresh_interest_bytes();
        assert_eq!(
            cache.stats().resident_overhead_bytes,
            3 * HOSTED_ENTRY_BYTES
        );
    }

    /// A key-maker with a wider seed space than [`make_key`] (`u8`, 256 max):
    /// the resident-overhead tests below need well over 256 distinct
    /// contracts to exceed a small resident budget.
    fn make_key_u32(seed: u32) -> ContractKey {
        let mut id_bytes = [0u8; 32];
        id_bytes[..4].copy_from_slice(&seed.to_le_bytes());
        let mut code_bytes = [0u8; 32];
        code_bytes[..4].copy_from_slice(&seed.wrapping_add(1).to_le_bytes());
        ContractKey::from_id_and_code(ContractInstanceId::new(id_bytes), CodeHash::new(code_bytes))
    }

    /// The core #5325 regression test: a peer hosting many contracts with
    /// NEGLIGIBLE state bytes each must still come under eviction pressure
    /// once `hosted_contract_count * HOSTED_ENTRY_BYTES`
    /// exceeds the resident-overhead budget — even though the state-byte
    /// budget alone is nowhere close to binding. This is exactly the
    /// framework-peer shape from the issue: 1,057 contracts, negligible state
    /// bytes each, ~1 GB of resident overhead no budget accounted for.
    #[test]
    fn resident_overhead_pressure_evicts_even_when_state_bytes_are_negligible() {
        // A generous 1 GiB state-byte budget: with 10-byte contracts this
        // axis could hold over 100 million entries and will never bind.
        let (mut cache, clock) = make_cache(GIB);
        cache.set_resident_overhead_budget_bytes(10 * HOSTED_ENTRY_BYTES);

        for i in 0..15u32 {
            let key = make_key_u32(i);
            cache.record_access(key, 10, AccessType::Put, 1, |_| (0, 0));
        }
        assert_eq!(
            cache.stats().contract_count,
            15,
            "the sustained gate (#5325 Must-Fix #1) must not act on an \
             instantaneous breach — nothing evicts yet"
        );

        // Advance past the sustained-breach requirement and re-trigger via the
        // PERIODIC sweep (not another insert) — the real post-deploy path.
        clock.advance_time(RESIDENT_OVERHEAD_SUSTAINED_WINDOW / 2 + Duration::from_secs(1));
        let evicted = cache.sweep_expired(|_: &ContractKey| (0, 0), MemoryPressure::AtCapacity);
        assert!(
            !evicted.is_empty(),
            "once sustained past the window, the periodic sweep must evict"
        );

        let stats = cache.stats();
        assert_eq!(
            stats.contract_count, 10,
            "resident-overhead pressure must cap the hosted set at the budget's \
             contract-count equivalent even though state bytes are negligible"
        );
        assert!(
            stats.current_bytes < stats.budget_bytes,
            "the state-byte budget alone would say this cache is nowhere near \
             over budget (current={}, budget={})",
            stats.current_bytes,
            stats.budget_bytes
        );
        assert!(
            stats.resident_overhead_evictions_total > 0,
            "eviction must be attributable to resident-overhead pressure"
        );
        assert_eq!(
            stats.resident_overhead_evictions_total, stats.budget_evictions_total,
            "every eviction in this scenario was resident-pressure-driven \
             (the byte budget never bound)"
        );
        assert_eq!(stats.resident_overhead_bytes, 10 * HOSTED_ENTRY_BYTES);
    }

    /// Fill a cache with `n` zero-subscriber contracts under a resident budget
    /// of `budget_entries` hosted entries, then let the breach become sustained
    /// so the next pass may evict. Nothing evicts during the fill: the
    /// sustained-breach gate holds the resident axis back.
    fn over_resident_budget(
        n: u32,
        budget_entries: u64,
    ) -> (HostingCache<SharedMockTimeSource>, SharedMockTimeSource) {
        let (mut cache, clock) = make_cache(GIB);
        cache.set_resident_overhead_budget_bytes(budget_entries * HOSTED_ENTRY_BYTES);
        for i in 0..n {
            cache.record_access(make_key_u32(i), 10, AccessType::Put, 1, |_| (0, 0));
        }
        assert_eq!(cache.len(), n as usize, "the fill must not evict");
        clock.advance_time(RESIDENT_OVERHEAD_SUSTAINED_WINDOW / 2 + Duration::from_secs(1));
        (cache, clock)
    }

    /// #6632 regression: a resident budget that drops far below the hosted set
    /// is shed at most [`MAX_RESIDENT_NET_EVICTIONS_PER_WINDOW`] per
    /// [`RESIDENT_EVICTION_WINDOW`], not in one pass. Before the cap, v0.2.172's
    /// budget drop deleted up to 30k hosted copies per peer in a single sweep.
    #[test]
    fn resident_budget_drop_is_shed_at_the_capped_rate_not_in_one_pass() {
        let cap = MAX_RESIDENT_NET_EVICTIONS_PER_WINDOW as usize;
        let (mut cache, clock) = over_resident_budget(200, 10);

        let first = cache.sweep_expired(|_: &ContractKey| (0, 0), MemoryPressure::AtCapacity);
        assert_eq!(first.len(), cap, "one window sheds exactly the cap");
        assert_eq!(cache.len(), 200 - cap);
        assert_eq!(cache.stats().resident_overhead_evictions_total, cap as u64);
        assert_eq!(
            cache.stats().resident_overhead_eviction_deferrals_total,
            1,
            "the pass that spent the allowance while still over budget is counted"
        );

        // Same window: the allowance is spent, so a further pass sheds nothing
        // and is counted as deferred.
        clock.advance_time(RESIDENT_EVICTION_WINDOW - Duration::from_secs(1));
        let second = cache.sweep_expired(|_: &ContractKey| (0, 0), MemoryPressure::AtCapacity);
        assert!(
            second.is_empty(),
            "no more evictions inside the spent window"
        );
        assert_eq!(cache.stats().resident_overhead_eviction_deferrals_total, 2);

        // Next window: another `cap`.
        clock.advance_time(Duration::from_secs(1));
        let third = cache.sweep_expired(|_: &ContractKey| (0, 0), MemoryPressure::AtCapacity);
        assert_eq!(third.len(), cap);
        assert_eq!(cache.len(), 200 - 2 * cap);

        // Eventually back to the budget, and the paced passes stop there.
        for _ in 0..4 {
            clock.advance_time(RESIDENT_EVICTION_WINDOW);
            cache.sweep_expired(|_: &ContractKey| (0, 0), MemoryPressure::AtCapacity);
        }
        assert_eq!(cache.len(), 10, "pacing delays the shed, never prevents it");
        let deferrals = cache.stats().resident_overhead_eviction_deferrals_total;
        clock.advance_time(RESIDENT_EVICTION_WINDOW);
        cache.sweep_expired(|_: &ContractKey| (0, 0), MemoryPressure::AtCapacity);
        assert_eq!(
            cache.stats().resident_overhead_eviction_deferrals_total,
            deferrals,
            "an in-budget pass is not a deferral"
        );
    }

    /// #6632: the cap is NET of admissions. `evict_over_budget` also runs on
    /// every arrival, so an eviction-only cap would let a node that keeps
    /// admitting grow without bound while over its resident budget. Arrivals
    /// inside a spent window must each be offset by an eviction.
    #[test]
    fn resident_rate_cap_offsets_admissions_so_the_hosted_set_cannot_grow() {
        let cap = MAX_RESIDENT_NET_EVICTIONS_PER_WINDOW as usize;
        let (mut cache, _clock) = over_resident_budget(200, 10);
        cache.sweep_expired(|_: &ContractKey| (0, 0), MemoryPressure::AtCapacity);
        assert_eq!(cache.len(), 200 - cap, "allowance spent for this window");

        let deferrals = cache.stats().resident_overhead_eviction_deferrals_total;
        for i in 1000..1100u32 {
            cache.record_access(make_key_u32(i), 10, AccessType::Put, 1, |_| (0, 0));
        }
        assert_eq!(
            cache.len(),
            200 - cap,
            "100 arrivals in a spent window must each be offset by an eviction"
        );
        assert_eq!(
            cache.stats().resident_overhead_eviction_deferrals_total,
            deferrals + 100,
            "each arrival's pass stops at the cap while still over budget"
        );
    }

    /// #6632: within one window, arrivals interleaved with periodic sweeps
    /// still leave the set exactly one cap smaller. Each arrival adds one to
    /// the allowance and takes one victim, so the backlog drains at the cap
    /// whatever the arrival rate (it is not held flat while arrivals continue).
    #[test]
    fn arrivals_interleaved_with_sweeps_drain_the_cap_net_per_window() {
        let cap = MAX_RESIDENT_NET_EVICTIONS_PER_WINDOW as usize;
        let (mut cache, clock) = over_resident_budget(200, 10);
        // Open the window first, so every arrival below falls inside it and is
        // credited (an arrival that itself opens a window is counted in the
        // window's starting total, an off-by-one with no practical effect).
        assert_eq!(
            cache.resident_eviction_allowance(clock.now()),
            MAX_RESIDENT_NET_EVICTIONS_PER_WINDOW
        );
        for round in 0..10u32 {
            for j in 0..10u32 {
                cache.record_access(
                    make_key_u32(1000 + round * 10 + j),
                    10,
                    AccessType::Put,
                    1,
                    |_| (0, 0),
                );
            }
            cache.sweep_expired(|_: &ContractKey| (0, 0), MemoryPressure::AtCapacity);
            clock.advance_time(Duration::from_secs(5));
        }
        assert_eq!(
            cache.len(),
            200 - cap,
            "100 arrivals and 10 sweeps inside one window: net shrink is exactly the cap"
        );
    }

    /// #6632: an hours-long paced shed must not log on every arrival. Once a
    /// window's pause has been logged, arrivals (each offset by one eviction)
    /// emit no sweep-entry line, no per-victim line, and no op-scoped backstop
    /// warning, which would misreport routine pacing as the pathological case.
    #[test]
    fn paced_arrivals_do_not_log_per_arrival() {
        let (mut cache, clock) = over_resident_budget(200, 10);
        let count =
            |logs: &[String], needle: &str| logs.iter().filter(|l| l.contains(needle)).count();
        let noisy = |l: &String| {
            l.contains("running eviction sweep")
                || l.contains("resident-overhead pressure evicted")
                || l.contains("op-scoped backstop")
                || l.contains("paused by the per-window rate cap")
        };

        let (logs, guard) = crate::util::test_log_capture::install();

        // Positive control: the first pass of a window is NOT quiet, so the
        // capture must see its lines. Without this, a blind capture or a
        // reworded message would let the quiet assertion below pass vacuously.
        cache.sweep_expired(|_: &ContractKey| (0, 0), MemoryPressure::AtCapacity);
        let after_first = {
            let l = logs.lock().unwrap();
            assert_eq!(count(&l, "running eviction sweep"), 1, "captured: {l:?}");
            assert_eq!(count(&l, "paused by the per-window rate cap"), 1);
            assert_eq!(
                count(&l, "resident-overhead pressure evicted"),
                MAX_RESIDENT_NET_EVICTIONS_PER_WINDOW as usize
            );
            l.len()
        };

        // Paced arrivals in the spent window: each is offset by one eviction
        // and logs nothing.
        for i in 1000..1020u32 {
            cache.record_access(make_key_u32(i), 10, AccessType::Put, 1, |_| (0, 0));
        }
        assert_eq!(
            cache.len(),
            200 - MAX_RESIDENT_NET_EVICTIONS_PER_WINDOW as usize
        );
        let after_arrivals = {
            let l = logs.lock().unwrap();
            let quiet: Vec<_> = l[after_first..].iter().filter(|x| noisy(x)).collect();
            assert!(
                quiet.is_empty(),
                "20 paced arrivals logged {} eviction lines: {quiet:?}",
                quiet.len()
            );
            l.len()
        };

        // The next window logs its pause again, exactly once.
        clock.advance_time(RESIDENT_EVICTION_WINDOW);
        cache.sweep_expired(|_: &ContractKey| (0, 0), MemoryPressure::AtCapacity);
        drop(guard);
        let l = logs.lock().unwrap();
        assert_eq!(
            count(&l[after_arrivals..], "paused by the per-window rate cap"),
            1,
            "a new window logs its pause once"
        );
    }

    /// #6632: quiet pacing never hides the shedding of a SUBSCRIBED contract.
    /// When only subscribed incumbents remain, each paced arrival sheds a
    /// subscribed incumbent, and that per-victim line must still be logged.
    #[test]
    fn paced_shedding_of_a_subscribed_contract_is_still_logged() {
        // Incumbents (keys 0..200) carry a local subscription; arrivals do not.
        let counts = |k: &ContractKey| {
            if (0..200u32).any(|i| make_key_u32(i) == *k) {
                (1, 0)
            } else {
                (0, 0)
            }
        };
        let (mut cache, _clock) = over_resident_budget(200, 10);
        cache.sweep_expired(counts, MemoryPressure::AtCapacity);
        assert!(
            cache
                .resident_eviction_window
                .is_some_and(|w| w.pause_logged)
        );

        let (logs, guard) = crate::util::test_log_capture::install();
        // The arrival is protected, so its one-victim allowance falls on a
        // subscribed incumbent.
        cache.record_access(make_key_u32(1000), 10, AccessType::Put, 1, counts);
        drop(guard);
        assert_eq!(
            cache.stats().subscribed_evictions_total,
            MAX_RESIDENT_NET_EVICTIONS_PER_WINDOW + 1
        );
        let l = logs.lock().unwrap();
        let victim_lines: Vec<_> = l
            .iter()
            .filter(|x| x.contains("resident-overhead pressure evicted"))
            .collect();
        assert_eq!(victim_lines.len(), 1, "captured: {l:?}");
        assert!(victim_lines[0].contains("local_subscriptions=1"));
    }

    /// #6632: the pause log fires once per window, and a new window may log
    /// it again.
    #[test]
    fn pause_log_flag_resets_when_the_window_rolls_over() {
        let (mut cache, clock) = over_resident_budget(200, 10);
        cache.sweep_expired(|_: &ContractKey| (0, 0), MemoryPressure::AtCapacity);
        assert!(
            cache
                .resident_eviction_window
                .is_some_and(|w| w.pause_logged)
        );
        clock.advance_time(RESIDENT_EVICTION_WINDOW);
        assert_eq!(
            cache.resident_eviction_allowance(clock.now()),
            MAX_RESIDENT_NET_EVICTIONS_PER_WINDOW
        );
        assert!(
            cache
                .resident_eviction_window
                .is_some_and(|w| !w.pause_logged),
            "a fresh window has not logged its pause yet"
        );
    }

    /// #6632: admissions credit only the window they happened in. Arrivals in
    /// one window must not enlarge the next window's allowance.
    #[test]
    fn admissions_do_not_carry_into_the_next_window() {
        let cap = MAX_RESIDENT_NET_EVICTIONS_PER_WINDOW as usize;
        let (mut cache, clock) = over_resident_budget(200, 10);
        cache.sweep_expired(|_: &ContractKey| (0, 0), MemoryPressure::AtCapacity);
        for i in 1000..1005u32 {
            cache.record_access(make_key_u32(i), 10, AccessType::Put, 1, |_| (0, 0));
        }
        assert_eq!(cache.len(), 200 - cap);

        clock.advance_time(RESIDENT_EVICTION_WINDOW);
        let next = cache.sweep_expired(|_: &ContractKey| (0, 0), MemoryPressure::AtCapacity);
        assert_eq!(
            next.len(),
            cap,
            "the new window allows exactly the cap, not the cap plus last window's arrivals"
        );
    }

    /// #6632: the `Overflow` valve is not rate-capped. A resident-only breach
    /// under `Overflow` is shed to the budget in one pass, even with the
    /// window's allowance spent.
    #[test]
    fn overflow_pressure_is_not_rate_capped() {
        let cap = MAX_RESIDENT_NET_EVICTIONS_PER_WINDOW as usize;
        let (mut cache, _clock) = over_resident_budget(200, 10);
        cache.sweep_expired(|_: &ContractKey| (0, 0), MemoryPressure::AtCapacity);
        assert_eq!(cache.len(), 200 - cap, "allowance spent");
        let evicted = cache.sweep_expired(|_: &ContractKey| (0, 0), MemoryPressure::Overflow);
        assert_eq!(evicted.len(), 200 - cap - 10);
        assert_eq!(cache.len(), 10);
    }

    /// #6632: only evictions that resident pressure ALONE drives are capped.
    /// When the state-byte (disk) budget is also exceeded, eviction is not
    /// paced, so disk use stays bounded.
    #[test]
    fn state_byte_pressure_is_not_rate_capped() {
        let (mut cache, _clock) = over_resident_budget(200, 10);
        // 10-byte contracts: a 1,000-byte state budget holds 100 of them.
        cache.set_budget_bytes(1_000);
        let evicted = cache.sweep_expired(|_: &ContractKey| (0, 0), MemoryPressure::AtCapacity);
        // 100 uncapped disk-driven evictions, then a full resident-only window
        // (disk evictions must not be charged to it).
        assert_eq!(
            evicted.len(),
            100 + MAX_RESIDENT_NET_EVICTIONS_PER_WINDOW as usize,
            "disk evictions are uncapped and not charged to the resident window"
        );
        assert!(cache.stats().current_bytes <= 1_000);
    }

    /// Negative/boundary counterpart: resident overhead sitting exactly AT
    /// the budget must not evict (mirrors
    /// `evict_cost_pressure_exact_share_boundary_not_shed`'s boundary
    /// discipline for the cost axes).
    #[test]
    fn resident_overhead_at_budget_does_not_evict() {
        let (mut cache, _clock) = make_cache(GIB);
        cache.set_resident_overhead_budget_bytes(5 * HOSTED_ENTRY_BYTES);

        for i in 0..5u32 {
            let key = make_key_u32(i);
            cache.record_access(key, 10, AccessType::Put, 1, |_| (0, 0));
        }

        let stats = cache.stats();
        assert_eq!(
            stats.contract_count, 5,
            "exactly at budget: nothing evicted"
        );
        assert_eq!(stats.resident_overhead_evictions_total, 0);
        assert_eq!(stats.resident_overhead_bytes, 5 * HOSTED_ENTRY_BYTES);
    }

    /// Resident-overhead pressure must respect the SAME subscriber-primary
    /// victim ordering as byte-budget eviction (hosting-invariants invariant
    /// 3) — a locally-subscribed contract survives while zero-subscriber
    /// contracts are still eligible, even though it is numerically the
    /// oldest (would be first evicted under plain LRU/insertion order).
    #[test]
    fn resident_overhead_pressure_respects_subscriber_primary_ordering() {
        let (mut cache, clock) = make_cache(GIB);
        cache.set_resident_overhead_budget_bytes(3 * HOSTED_ENTRY_BYTES);

        let subscribed = make_key_u32(999);
        let counts = move |k: &ContractKey| if *k == subscribed { (1, 0) } else { (0, 0) };

        // Insert the locally-subscribed contract FIRST (oldest recency) so a
        // plain recency/LRU policy would evict it before anything else.
        cache.record_access(subscribed, 10, AccessType::Put, 1, counts);
        for i in 0..8u32 {
            let key = make_key_u32(i);
            cache.record_access(key, 10, AccessType::Put, 1, counts);
        }

        // Sustained gate (#5325 Must-Fix #1): nothing evicts on the
        // instantaneous breach; advance past the window and re-sweep.
        clock.advance_time(RESIDENT_OVERHEAD_SUSTAINED_WINDOW / 2 + Duration::from_secs(1));
        cache.sweep_expired(counts, MemoryPressure::AtCapacity);

        assert!(
            cache.get(&subscribed).is_some(),
            "a locally-subscribed contract must survive resident-overhead \
             pressure while zero-subscriber contracts are still eligible \
             (same victim_order as byte-budget eviction)"
        );
        assert_eq!(cache.stats().contract_count, 3);
    }

    /// Resident-overhead pressure must also be enforced by the PERIODIC sweep,
    /// not only at insertion time — this is the real-world path #5325
    /// describes: `load_persisted_entry` (bulk startup reload) deliberately
    /// does NOT evict ("we may be over budget after loading" — see its doc),
    /// so a peer restarting with more hosted contracts than its
    /// resident-overhead budget allows sits over budget until the next
    /// `sweep_expired`.
    #[test]
    fn resident_overhead_pressure_is_enforced_by_periodic_sweep_after_bulk_load() {
        let (mut cache, clock) = make_cache(GIB);
        for i in 0..20u32 {
            let key = make_key_u32(i);
            cache.load_persisted_entry(key, 10, AccessType::Get, Duration::from_secs(0), false);
        }
        cache.finalize_loading();
        assert_eq!(
            cache.stats().contract_count,
            20,
            "bulk load does not evict, by design"
        );

        cache.set_resident_overhead_budget_bytes(5 * HOSTED_ENTRY_BYTES);

        // First sweep after restart: observes the breach (starts the
        // sustained-breach timer) but must NOT evict yet (#5325 Must-Fix #1)
        // — this is the exact post-upgrade instant the review flagged as
        // dangerous without a sustained gate.
        let first_sweep = cache.sweep_expired(|_: &ContractKey| (0, 0), MemoryPressure::AtCapacity);
        assert!(
            first_sweep.is_empty(),
            "a freshly-observed breach must not evict on the very first \
             post-restart sweep"
        );
        assert_eq!(cache.stats().contract_count, 20);

        // Advance past the sustained window; the NEXT periodic sweep (5s
        // cadence in production — see CLEANUP_INTERVAL) now acts.
        clock.advance_time(RESIDENT_OVERHEAD_SUSTAINED_WINDOW / 2 + Duration::from_secs(1));
        let evicted = cache.sweep_expired(|_: &ContractKey| (0, 0), MemoryPressure::AtCapacity);

        assert!(
            !evicted.is_empty(),
            "the periodic sweep must shed down to the resident-overhead budget \
             once the breach has been sustained"
        );
        assert_eq!(cache.stats().contract_count, 5);
    }

    /// Dedicated regression test for the review's own concrete numbers
    /// (256 MiB resident budget; framework hosts 1,057 contracts, ~1 GiB
    /// attributed overhead): without the sustained gate, the very first
    /// sweep post-deploy would shed ~76% of the hosted set in one pass.
    /// Confirms that specific, previously-verified-dangerous scenario is now
    /// throttled. The 256 MiB figure is a direct fixture value (the field
    /// scenario this test pins), not derived from
    /// [`resident_overhead_budget_for`] — that function's own composition is
    /// covered by its dedicated tests below (#5333).
    #[test]
    fn resident_overhead_pressure_does_not_mass_evict_on_first_sweep_at_framework_scale() {
        let (mut cache, clock) = make_cache(GIB);
        // 256 hosted entries' worth, with no summaries (no provider).
        cache.set_resident_overhead_budget_bytes(256 * HOSTED_ENTRY_BYTES);

        for i in 0..1057u32 {
            let key = make_key_u32(i);
            cache.load_persisted_entry(key, 10, AccessType::Get, Duration::from_secs(0), false);
        }
        cache.finalize_loading();
        assert_eq!(cache.stats().contract_count, 1057);

        // The dangerous instant: the very first sweep immediately after
        // restart/deploy, with zero elapsed sustained time.
        let first_sweep = cache.sweep_expired(|_: &ContractKey| (0, 0), MemoryPressure::AtCapacity);
        assert!(
            first_sweep.is_empty(),
            "must NOT mass-evict ~76% of the hosted set on the very first \
             post-deploy sweep — this is exactly what the sustained gate exists \
             to prevent"
        );
        assert_eq!(cache.stats().contract_count, 1057);

        // Confirm the axis is not simply inert: given enough sustained time,
        // it does eventually shed down to the budget (256 entries). Since #6632
        // it does so at the capped rate, one window at a time, not in one pass.
        clock.advance_time(RESIDENT_OVERHEAD_SUSTAINED_WINDOW / 2 + Duration::from_secs(1));
        cache.sweep_expired(|_: &ContractKey| (0, 0), MemoryPressure::AtCapacity);
        assert_eq!(
            cache.stats().contract_count,
            1057 - MAX_RESIDENT_NET_EVICTIONS_PER_WINDOW,
            "the first sustained sweep sheds one window's cap, not the whole excess"
        );
        let windows_needed = (1057 - 256_u64).div_ceil(MAX_RESIDENT_NET_EVICTIONS_PER_WINDOW);
        for _ in 1..windows_needed {
            clock.advance_time(RESIDENT_EVICTION_WINDOW);
            cache.sweep_expired(|_: &ContractKey| (0, 0), MemoryPressure::AtCapacity);
        }
        assert_eq!(cache.stats().contract_count, 256);
    }

    /// PR review Should-Fix #5: both budget axes bound AT ONCE, at DIFFERENT
    /// contract-count targets (byte budget looser at 6 contracts, resident-
    /// overhead budget stricter at 5) — proves the compound `&&` stop
    /// condition, not an early exit once either axis alone clears, AND that
    /// the SUSTAINED gate applies independently per axis: an unsustained
    /// resident breach must not block byte-driven eviction (which has no
    /// sustained gate), and once sustained it must drive ADDITIONAL eviction
    /// beyond what byte pressure alone already achieved.
    #[test]
    fn both_budget_axes_bind_simultaneously() {
        let (mut cache, clock) = make_cache(60); // byte budget: 6 contracts @ 10 bytes
        cache.set_resident_overhead_budget_bytes(5 * HOSTED_ENTRY_BYTES);

        for i in 0..8u32 {
            let key = make_key_u32(i);
            cache.load_persisted_entry(key, 10, AccessType::Get, Duration::from_secs(0), false);
        }
        cache.finalize_loading();
        assert_eq!(cache.stats().contract_count, 8);

        // Sweep 1: byte pressure has NO sustained gate, so it acts
        // immediately; resident pressure is freshly observed this call (not
        // yet sustained) and must contribute nothing.
        let sweep1 = cache.sweep_expired(|_: &ContractKey| (0, 0), MemoryPressure::AtCapacity);
        assert_eq!(sweep1.len(), 2);
        assert_eq!(
            cache.stats().contract_count,
            6,
            "byte pressure alone (no sustain gate) evicts down to its own \
             6-contract target"
        );
        assert_eq!(
            cache.stats().resident_overhead_evictions_total,
            0,
            "none of sweep 1's evictions were resident-sustained yet"
        );

        // Sweep 2, after the resident breach has been sustained: byte
        // pressure is ALREADY satisfied (6 contracts = 60 bytes = budget),
        // but resident pressure (still over its own 5-contract budget) must
        // drive exactly ONE more eviction.
        clock.advance_time(RESIDENT_OVERHEAD_SUSTAINED_WINDOW / 2 + Duration::from_secs(1));
        let sweep2 = cache.sweep_expired(|_: &ContractKey| (0, 0), MemoryPressure::AtCapacity);
        assert_eq!(
            sweep2.len(),
            1,
            "exactly one more eviction, driven by the now-sustained resident axis"
        );

        let stats = cache.stats();
        assert_eq!(stats.contract_count, 5);
        assert_eq!(
            stats.resident_overhead_evictions_total, 1,
            "exactly the sweep-2 eviction is attributed to sustained resident pressure"
        );
        assert_eq!(
            stats.budget_evictions_total, 3,
            "3 total evictions across both sweeps (2 byte-driven + 1 resident-driven)"
        );
    }

    // --- Aggregate disk budget sizing (#4683) ---

    /// `disk_budget_for` clamps at both ends and scales linearly in between.
    #[test]
    fn disk_budget_for_scales_and_clamps() {
        // pct * (used + avail) below the MIN floor clamps up.
        assert_eq!(
            disk_budget_for(0, 100 * MIB, 0.5),
            MIN_DEFAULT_HOSTING_BUDGET_BYTES,
            "50 MiB budget is below the 128 MiB floor"
        );
        // Mid-range scales linearly: 0.5 * (used=4 GiB + avail=4 GiB) = 4 GiB.
        assert_eq!(disk_budget_for(4 * GIB, 4 * GIB, 0.5), 4 * GIB);
        // used counts toward the basis, not just free space.
        assert_eq!(disk_budget_for(2 * GIB, 0, 0.5), GIB);
        // Above the MAX cap clamps down.
        assert_eq!(
            disk_budget_for(200 * GIB, 200 * GIB, 0.5),
            DEFAULT_MAX_HOSTING_DISK_BYTES,
            "200 GiB budget is above the 32 GiB cap"
        );
    }

    /// pct=0 and pct=1 are the degenerate endpoints; both stay within the clamp.
    #[test]
    fn disk_budget_for_pct_endpoints() {
        // pct=0 → 0, clamped up to MIN.
        assert_eq!(
            disk_budget_for(10 * GIB, 10 * GIB, 0.0),
            MIN_DEFAULT_HOSTING_BUDGET_BYTES
        );
        // pct=1 → full basis, clamped down to MAX when the basis is large.
        assert_eq!(
            disk_budget_for(100 * GIB, 0, 1.0),
            DEFAULT_MAX_HOSTING_DISK_BYTES
        );
        // pct=1 with a small in-band basis passes through unclamped.
        assert_eq!(disk_budget_for(GIB, GIB, 1.0), 2 * GIB);
    }

    /// Zero free / zero used degenerate inputs never panic and honor the floor.
    #[test]
    fn disk_budget_for_zero_and_huge_free() {
        // Everything zero → MIN floor.
        assert_eq!(disk_budget_for(0, 0, 0.5), MIN_DEFAULT_HOSTING_BUDGET_BYTES);
        // Huge free (the `available_bytes` MAX-fallback case) does NOT overflow;
        // it clamps to the MAX cap.
        assert_eq!(
            disk_budget_for(0, u64::MAX, 0.5),
            DEFAULT_MAX_HOSTING_DISK_BYTES
        );
    }

    /// A non-finite / out-of-range pct collapses to a valid budget rather than
    /// propagating NaN or a nonsense value into the eviction floor.
    #[test]
    fn disk_budget_for_rejects_bad_pct() {
        // NaN / infinity → 0 → clamped up to MIN.
        assert_eq!(
            disk_budget_for(10 * GIB, 10 * GIB, f64::NAN),
            MIN_DEFAULT_HOSTING_BUDGET_BYTES
        );
        assert_eq!(
            disk_budget_for(10 * GIB, 10 * GIB, f64::INFINITY),
            MIN_DEFAULT_HOSTING_BUDGET_BYTES
        );
        // Negative pct clamps to 0 → MIN.
        assert_eq!(
            disk_budget_for(10 * GIB, 10 * GIB, -1.0),
            MIN_DEFAULT_HOSTING_BUDGET_BYTES
        );
        // pct > 1 clamps to 1.0 (full basis), then to MAX.
        assert_eq!(
            disk_budget_for(100 * GIB, 0, 5.0),
            DEFAULT_MAX_HOSTING_DISK_BYTES
        );
    }

    /// Saturating fixed-point: `used + available` overflow saturates the basis
    /// at `u64::MAX` (never wraps to a tiny basis), then the pct+clamp bound it.
    #[test]
    fn disk_budget_for_saturating_overflow() {
        // used + avail overflows u64 → basis saturates at u64::MAX, budget
        // clamps to the MAX cap rather than wrapping to something small.
        assert_eq!(
            disk_budget_for(u64::MAX, u64::MAX, 0.5),
            DEFAULT_MAX_HOSTING_DISK_BYTES
        );
    }

    /// Explicit clamp bounds (the operator `--max-hosting-disk` override) win,
    /// and an inconsistent max<min still yields the usable MIN floor (never 0).
    #[test]
    fn disk_budget_for_clamped_honors_explicit_bounds() {
        // Custom max below the computed value clamps down to it.
        assert_eq!(
            disk_budget_for_clamped(4 * GIB, 4 * GIB, 0.5, MIN_DEFAULT_HOSTING_BUDGET_BYTES, GIB),
            GIB
        );
        // max < min → MIN floor wins (no panic, no zero cap).
        assert_eq!(
            disk_budget_for_clamped(100 * GIB, 0, 0.5, 512 * MIB, 128 * MIB),
            512 * MIB
        );
    }

    /// The real resolved default always lands within the documented clamp,
    /// whatever RAM the test host has.
    #[test]
    fn default_hosting_budget_within_clamp() {
        let b = default_hosting_budget_bytes();
        assert!(
            (MIN_DEFAULT_HOSTING_BUDGET_BYTES..=MAX_DEFAULT_HOSTING_BUDGET_BYTES).contains(&b),
            "default {b} must be within [{}, {}]",
            MIN_DEFAULT_HOSTING_BUDGET_BYTES,
            MAX_DEFAULT_HOSTING_BUDGET_BYTES,
        );
    }

    /// The budget-triggered eviction counter increments once per over-budget
    /// eviction and is surfaced via `stats()`; a no-pressure (under-budget) cache
    /// leaves it untouched. This is the telemetry A2 ships to observe its own
    /// eviction rate. (There is no `min_ttl` floor since 2026-07-08, so an over-
    /// budget insert evicts — and counts — immediately.)
    #[test]
    fn test_budget_eviction_counter_tracks_over_budget_evictions() {
        let (mut cache, _time) = make_cache(200);
        let key1 = make_key(1);
        let key2 = make_key(2);
        let key3 = make_key(3);
        let key4 = make_key(4);

        // Under budget: no eviction, counter untouched.
        cache.record_access(key1, 100, AccessType::Get, 0, |_| (0, 0));
        cache.record_access(key2, 100, AccessType::Get, 0, |_| (0, 0));
        assert_eq!(cache.stats().budget_evictions_total, 0);

        // Over budget: the insert immediately sheds the oldest (key1) → counter 1.
        let result = cache.record_access(key3, 100, AccessType::Get, 0, |_| (0, 0));
        assert_eq!(result.evicted, vec![(key1, 0)]);
        assert_eq!(
            cache.stats().budget_evictions_total,
            1,
            "an over-budget insert counts one budget eviction (no min_ttl grace)"
        );

        // A further over-budget insert sheds key2 → counter 2.
        let result = cache.record_access(key4, 100, AccessType::Get, 0, |_| (0, 0));
        assert_eq!(result.evicted, vec![(key2, 0)]);
        let stats = cache.stats();
        assert_eq!(stats.budget_evictions_total, 2);
        assert_eq!(stats.eviction_victim_counts[0][state_size_bucket(100)], 2);
        assert_eq!(stats.eviction_victim_bytes[0][state_size_bucket(100)], 200);
        assert_eq!(stats.current_bytes, 200);
        assert_eq!(stats.contract_count, 2);
        assert_eq!(stats.budget_bytes, 200);

        // No pressure now (at budget): the counter is unchanged.
        let evicted = cache.sweep_expired(|_| (0, 0), MemoryPressure::AtCapacity);
        assert!(evicted.is_empty(), "at budget -> no further eviction");
        assert_eq!(
            cache.stats().budget_evictions_total,
            2,
            "counter must not advance with no budget pressure"
        );
    }

    /// The unread-seed eviction counter (PUT-durability falsifier) increments
    /// only when a `read_count == 0` victim (a PUT seed never GET/SUBSCRIBEd) is
    /// evicted over budget, and records its age-at-eviction. A victim that was
    /// read even once must NOT count as an unread seed.
    #[test]
    fn test_evicted_unread_counts_only_never_read_seeds() {
        // Budget 100 bytes: only one 100-byte entry fits, so each insert past
        // TTL evicts the resident one.
        let (mut cache, time) = make_cache(100);
        let key1 = make_key(1);
        let key2 = make_key(2);
        let key3 = make_key(3);

        // Seed key1 via PUT (read_count == 0 — an unread seed).
        cache.record_access(key1, 100, AccessType::Put, 0, |_| (0, 0));
        assert_eq!(cache.stats().evicted_unread_total, 0);

        // Past TTL, insert key2 (also a seed). key1 is evicted: never read, so
        // it counts as an unread-seed eviction and its age (~61s) is recorded.
        time.advance_time(Duration::from_secs(61));
        let result = cache.record_access(key2, 100, AccessType::Put, 0, |_| (0, 0));
        assert_eq!(result.evicted, vec![(key1, 0)]);
        let stats = cache.stats();
        assert_eq!(stats.budget_evictions_total, 1);
        assert_eq!(stats.evicted_unread_total, 1, "an unread seed was evicted");
        assert_eq!(
            stats.evicted_unread_age_secs_sum, 61,
            "age-at-eviction of the unread seed is recorded"
        );

        // Read key2 once (GET) so read_count == 1 — no longer an unread seed.
        cache.record_access(key2, 100, AccessType::Get, 0, |_| (0, 0));

        // Past TTL, insert key3 to evict key2. key2 was read once, so it is
        // neither an unread seed nor a recently-read (>=2) victim: the unread
        // counter and age sum both hold.
        time.advance_time(Duration::from_secs(61));
        let result = cache.record_access(key3, 100, AccessType::Get, 0, |_| (0, 0));
        assert_eq!(result.evicted, vec![(key2, 0)]);
        let stats = cache.stats();
        assert_eq!(stats.budget_evictions_total, 2);
        assert_eq!(
            stats.evicted_unread_total, 1,
            "a victim read at least once must NOT count as an unread seed"
        );
        assert_eq!(
            stats.evicted_unread_age_secs_sum, 61,
            "age sum unchanged when the eviction is not an unread seed"
        );
    }

    /// A reloaded (persisted) entry with `read_count == 0` must NOT count as an
    /// unread seed when evicted. Restart pollution regression: a restart resets
    /// `read_count` to 0 and `inserted_at` to `now` for the WHOLE persisted set,
    /// then the post-load over-budget burst sheds the oldest reloaded entries —
    /// which, without the `seeded_this_run` gate, would fake an "unread seeds die
    /// instantly" spike (age ≈ 0) on every restart, a false positive for the very
    /// alarm this counter raises. Restarts are frequent under auto-update.
    #[test]
    fn test_reloaded_entry_eviction_does_not_count_as_unread_seed() {
        // Budget 100 bytes: one 100-byte entry fits.
        let (mut cache, _time) = make_cache(100);
        let key1 = make_key(1);
        let key2 = make_key(2);

        // Reload key1 from persistence with read_count 0 — the exact shape of a
        // long-hosted entry after a restart resets its counters. (A PUT was its
        // last pre-restart access, so access_type == Put, proving the counter
        // cannot key on access_type instead of the explicit marker.) A reloaded
        // entry has recency_seq 0, so it is the first eviction candidate.
        cache.load_persisted_entry(key1, 100, AccessType::Put, Duration::from_secs(1), false);
        cache.finalize_loading();
        assert!(cache.contains(&key1));
        assert_eq!(cache.stats().evicted_unread_total, 0);

        // A fresh insert (key2, the op-protected key) pushes over budget and sheds
        // the reloaded key1 (the post-load burst) — no `min_ttl` wait needed.
        let result = cache.record_access(key2, 100, AccessType::Get, 0, |_| (0, 0));
        assert_eq!(
            result.evicted,
            vec![(key1, 0)],
            "the reloaded entry is evicted in the post-load over-budget burst"
        );
        let stats = cache.stats();
        assert_eq!(stats.budget_evictions_total, 1, "it WAS evicted");
        assert_eq!(
            stats.evicted_unread_total, 0,
            "a reloaded entry (not seeded this run) must NOT count as an unread seed"
        );
        assert_eq!(
            stats.evicted_unread_age_secs_sum, 0,
            "no age is recorded for a reloaded (non-unread-seed) eviction"
        );
    }

    /// Restart must NOT fabricate real-GET recency (#4642 review fix): a reloaded
    /// entry keeps `recency_seq == 0` regardless of its persisted access type,
    /// because persistence records only a generic last-ACCESS time and cannot
    /// distinguish a real GET from a PUT/SUBSCRIBE. Stamping `recency_seq` from
    /// last-access order would let a never-GET-read PUT seed out-survive an entry
    /// with genuine GET demand after a restart.
    #[test]
    fn reloaded_entry_has_zero_get_recency_regardless_of_access_type() {
        let (mut cache, _) = make_cache(10_000);
        let put_seed = make_key(1);
        let subscribed = make_key(2);

        // Both reloaded from persistence with different pre-restart access types
        // and different persisted recency (so finalize_loading's last_access_seq
        // ordering differs) — neither may fabricate a nonzero recency_seq.
        cache.load_persisted_entry(
            put_seed,
            100,
            AccessType::Put,
            Duration::from_secs(30),
            false,
        );
        cache.load_persisted_entry(
            subscribed,
            100,
            AccessType::Subscribe,
            Duration::from_secs(10),
            false,
        );
        cache.finalize_loading();

        assert_eq!(
            cache.get(&put_seed).unwrap().recency_seq,
            0,
            "a reloaded PUT entry must have recency_seq == 0 (never GET-read since restart)"
        );
        assert_eq!(
            cache.get(&subscribed).unwrap().recency_seq,
            0,
            "a reloaded SUBSCRIBE entry must also have recency_seq == 0"
        );

        // A real GET after restart re-stamps it to a genuine (nonzero) value,
        // lifting it out of the never-GET-read front of the eviction order.
        cache.record_access(put_seed, 100, AccessType::Get, 0, |_| (0, 0));
        assert!(
            cache.get(&put_seed).unwrap().recency_seq > 0,
            "a real GET after restart must re-stamp recency_seq to a real value"
        );
    }

    // --- Demand-ordered (Greedy-Dual) eviction (A3) ---

    /// `keep_score` is `eviction_floor + predicted_demand` on insert, and a read
    /// refreshes it to the CURRENT floor + demand. Since the floor only rises,
    /// a repeatedly-read contract's keep_score climbs while an untouched one's
    /// stays put.
    #[test]
    fn fuel_gauge_keep_score_set_on_insert_and_refreshed_on_read() {
        let (mut cache, _) = make_cache(10_000);
        let key = make_key(1);

        // Insert at floor 0 with demand 3.0 -> keep_score 3.0.
        cache.record_access_with_demand(
            key,
            100,
            AccessType::Get,
            0,
            3.0,
            HostingCause::Other,
            |_| (0, 0),
        );
        assert_eq!(cache.get(&key).unwrap().keep_score, 3.0);
        assert_eq!(cache.get(&key).unwrap().predicted_demand, 3.0);
        assert_eq!(cache.get(&key).unwrap().read_count, 1);

        // A read with a new demand estimate refreshes keep_score = floor + demand.
        cache.record_access_with_demand(
            key,
            100,
            AccessType::Get,
            0,
            5.0,
            HostingCause::Other,
            |_| (0, 0),
        );
        assert_eq!(cache.get(&key).unwrap().keep_score, 5.0);
        assert_eq!(cache.get(&key).unwrap().read_count, 2);
    }

    /// Pure demand-ordering: a higher-demand contract survives even when a
    /// lower-demand one was inserted MORE recently — demand beats recency.
    // Superseded by subscriber-primary eviction rework (#4642, PR-1): eviction
    // now orders by (subscriber_count, real-GET recency); demand/distance/
    // abandonment no longer drive eviction order. Retained as historical
    // documentation of the demoted demand machinery.
    #[ignore]
    #[test]
    fn fuel_gauge_evicts_lowest_demand_not_lru() {
        let (mut cache, time) = make_cache(200);
        let high = make_key(1);
        let low = make_key(2);
        let trigger = make_key(3);

        // `high` inserted first (older) with strong demand; `low` inserted after
        // with weak demand. A recency-only (LRU) policy would evict `high`.
        cache.record_access_with_demand(
            high,
            100,
            AccessType::Get,
            0,
            10.0,
            HostingCause::Other,
            |_| (0, 0),
        );
        cache.record_access_with_demand(
            low,
            100,
            AccessType::Get,
            0,
            1.0,
            HostingCause::Other,
            |_| (0, 0),
        );
        assert_eq!(cache.current_bytes(), 200);

        time.advance_time(Duration::from_secs(61));

        // Over-budget insert must evict the LOWEST keep_score (`low`), not the
        // oldest (`high`).
        let result = cache.record_access_with_demand(
            trigger,
            100,
            AccessType::Get,
            0,
            1.0,
            HostingCause::Other,
            |_| (0, 0),
        );
        assert_eq!(
            result.evicted,
            vec![(low, 0)],
            "lowest-demand contract must evict, not the least-recently-used one"
        );
        assert!(cache.contains(&high), "high-demand contract must survive");
        assert!(!cache.contains(&low));
    }

    /// Cold-start ordering: with ZERO observed samples, two contracts at
    /// different ring distances are separated purely by the analytic distance
    /// prior, so under budget pressure the NEAR-key contract out-survives the
    /// FAR-key one. This pins the intended cold-start eviction ordering that the
    /// distance prior exists to produce (the restart-drift / under-retention fix)
    /// AND documents the accepted demand-blind tradeoff behaviorally: because
    /// neither contract has any per-contract read evidence yet (A4 is deferred),
    /// a FAR-but-GET-hot contract could likewise be out-scored by an unread NEAR
    /// one once past `min_ttl` — bounded by `min_ttl`, resolved when A4 lands.
    // Superseded by subscriber-primary eviction rework (#4642, PR-1): eviction
    // now orders by (subscriber_count, real-GET recency); demand/distance/
    // abandonment no longer drive eviction order. Retained as historical
    // documentation of the demoted demand machinery.
    #[ignore]
    #[test]
    fn fuel_gauge_cold_start_keeps_near_key_over_far_key() {
        // The demand values come straight from the cold estimator (no samples),
        // so this exercises the real distance prior rather than hand-picked
        // magic numbers.
        let prior = super::super::demand::ProximityPrior::new();
        assert_eq!(prior.len(), 0, "cold estimator has no samples");
        let near_demand = prior.predict(0.02); // near this peer's key
        let far_demand = prior.predict(0.45); // far from the key
        assert!(
            near_demand > far_demand,
            "cold distance prior must slope down: near={near_demand}, far={far_demand}"
        );

        // Budget for exactly two 100-byte contracts.
        let (mut cache, time) = make_cache(200);
        let near = make_key(1);
        let far = make_key(2);
        let trigger = make_key(3);

        // Insert both cold (zero samples), scored only by the distance prior.
        cache.record_access_with_demand(
            near,
            100,
            AccessType::Get,
            0,
            near_demand,
            HostingCause::Other,
            |_| (0, 0),
        );
        cache.record_access_with_demand(
            far,
            100,
            AccessType::Get,
            0,
            far_demand,
            HostingCause::Other,
            |_| (0, 0),
        );
        assert_eq!(cache.current_bytes(), 200);
        assert!(
            cache.get(&near).unwrap().keep_score > cache.get(&far).unwrap().keep_score,
            "near-key contract must carry more cold demand credit than far-key"
        );

        // Age both past min_ttl so they are eviction-eligible; the trigger is
        // age-0 and cannot be evicted by its own insert.
        time.advance_time(Duration::from_secs(61));

        let result = cache.record_access_with_demand(
            trigger,
            100,
            AccessType::Get,
            0,
            NEUTRAL_DEMAND,
            HostingCause::Other,
            |_| (0, 0),
        );
        assert_eq!(
            result.evicted,
            vec![(far, 0)],
            "cold start must evict the FAR-key contract (lower distance prior) first"
        );
        assert!(
            cache.contains(&near),
            "the NEAR-key contract out-survives the FAR-key one at cold start"
        );
        assert!(!cache.contains(&far));
    }

    /// The #4338 check at the cache level, written to actually DISCRIMINATE
    /// demand-ordering from recency: a repeatedly-read HIGH-demand contract (a
    /// River room) survives eviction against a NEWER low-demand junk contract
    /// even though the room is past TTL and is the *least-recently-accessed* of
    /// the two. Byte-LRU-with-TTL evicts the oldest past-TTL entry, so it would
    /// evict the room here — this test fails under that policy and passes only
    /// because eviction is ordered by `keep_score` (demand), not recency.
    ///
    /// Note the discrimination comes from NON-UNIFORM demand, not the floor
    /// alone: with uniform demand `keep_score = eviction_floor_at_last_refresh +
    /// constant` is monotone in refresh time (the floor only rises), i.e.
    /// identical to LRU ordering. The Greedy-Dual floor supplies aging, but the
    /// demand term is what lets an older contract outrank a newer one.
    // Superseded by subscriber-primary eviction rework (#4642, PR-1): eviction
    // now orders by (subscriber_count, real-GET recency); demand/distance/
    // abandonment no longer drive eviction order. Retained as historical
    // documentation of the demoted demand machinery.
    //
    // Specifically, the #4338 "a repeatedly-read contract survives junk" guard
    // is INTENTIONALLY removed, not accidentally dropped (Ian, 2026-07):
    // frequency protection for UNSUBSCRIBED contracts is gone — the tiebreak is
    // RECENCY-ONLY (time since the last real GET), with no per-contract
    // read-frequency signal. In the demand-driven model, real demand is
    // expressed by SUBSCRIBING, which pins the contract; a "heavily-read but
    // never-subscribed" contract is transient-by-design cruft, so it is not
    // protected against eviction by re-reads alone. See
    // docs/design/demand-driven-hosting.md §9 (Piece A).
    #[ignore]
    #[test]
    fn fuel_gauge_keeps_repeatedly_read_contract_over_junk() {
        // Budget for two 100-byte contracts.
        let (mut cache, time) = make_cache(200);
        let room = make_key(1); // the "River room": repeatedly read, high demand
        let junk = make_key(2); // never re-read, low demand, inserted LATER
        let trigger = make_key(3);

        // Seed the room with strong demand, then read it repeatedly (simulating
        // recurring GETs). These reads are the room's LAST accesses.
        cache.record_access_with_demand(
            room,
            100,
            AccessType::Get,
            0,
            10.0,
            HostingCause::Other,
            |_| (0, 0),
        );
        for _ in 0..3 {
            time.advance_time(Duration::from_secs(5));
            cache.touch(&room);
        }

        // Junk arrives AFTER the room's last read, so junk is the more-recently-
        // accessed entry — and carries weak demand.
        time.advance_time(Duration::from_secs(5));
        cache.record_access_with_demand(
            junk,
            100,
            AccessType::Get,
            0,
            1.0,
            HostingCause::Other,
            |_| (0, 0),
        );

        // Advance so BOTH are past TTL and eviction-eligible; the room, last read
        // 5s before junk, is the least-recently-accessed of the two.
        time.advance_time(Duration::from_secs(61));

        // Make the discrimination explicit and checked, not just asserted in
        // prose: the room is LRU-older yet carries more demand credit.
        let room_entry = cache.get(&room).expect("room hosted");
        let junk_entry = cache.get(&junk).expect("junk hosted");
        assert!(
            room_entry.last_access_seq < junk_entry.last_access_seq,
            "room must be the least-recently-accessed of the two, so recency \
             alone (byte-LRU) would evict it first"
        );
        assert!(
            room_entry.keep_score > junk_entry.keep_score,
            "room must carry more demand credit than junk ({} vs {})",
            room_entry.keep_score,
            junk_entry.keep_score,
        );

        // Over-budget insert: the fuel gauge evicts the lowest keep_score (junk).
        // Byte-LRU-with-TTL would instead evict the room (the oldest past-TTL
        // entry) — so this assertion is what fails under a recency-only policy.
        let result = cache.record_access_with_demand(
            trigger,
            100,
            AccessType::Get,
            0,
            1.0,
            HostingCause::Other,
            |_| (0, 0),
        );
        assert_eq!(
            result.evicted,
            vec![(junk, 0)],
            "low-demand junk must evict, NOT the older-but-high-demand room"
        );
        assert!(
            cache.contains(&room),
            "the repeatedly-read high-demand room survives even though it is the \
             least-recently-accessed past-TTL entry (byte-LRU would have evicted it)"
        );
        assert!(!cache.contains(&junk));
        // The room (read_count >= 2) was never a victim, so no repeat-demand
        // eviction is recorded (junk, read once, does not count).
        assert_eq!(
            cache.stats().evictions_of_recently_read_total,
            0,
            "a repeatedly-read contract must never be evicted (no miscalibration)"
        );
    }

    /// The `eviction_floor` ratchets up to each evicted contract's `keep_score`
    /// and never decreases (Greedy-Dual aging).
    #[test]
    fn eviction_floor_ratchets_up_on_eviction() {
        let (mut cache, time) = make_cache(100);
        assert_eq!(cache.eviction_floor(), 0.0);

        // Insert a demand-7 contract, let it age, then evict it via an
        // over-budget insert; the floor must climb to 7.
        let a = make_key(1);
        cache.record_access_with_demand(
            a,
            100,
            AccessType::Get,
            0,
            7.0,
            HostingCause::Other,
            |_| (0, 0),
        );
        time.advance_time(Duration::from_secs(61));
        let b = make_key(2);
        let r = cache.record_access_with_demand(
            b,
            100,
            AccessType::Get,
            0,
            2.0,
            HostingCause::Other,
            |_| (0, 0),
        );
        assert_eq!(r.evicted, vec![(a, 0)]);
        assert_eq!(
            cache.eviction_floor(),
            7.0,
            "floor ratchets to evicted score"
        );

        // b's keep_score was floor(0)+2 = 2 at insert; a later eviction of a
        // lower-scored victim must not drop the floor below 7.
        time.advance_time(Duration::from_secs(61));
        let c = make_key(3);
        let r = cache.record_access_with_demand(
            c,
            100,
            AccessType::Get,
            0,
            1.0,
            HostingCause::Other,
            |_| (0, 0),
        );
        assert_eq!(r.evicted, vec![(b, 0)], "b (keep_score 2) evicts");
        assert_eq!(
            cache.eviction_floor(),
            7.0,
            "floor must not drop below its high-water mark"
        );
    }

    /// A PUT is a SEED, not read-demand: on an existing entry it must NOT bump
    /// `read_count` or refresh `keep_score` to the frontier, so a repeatedly-PUT
    /// contract cannot outrank a repeatedly-GET one.
    #[test]
    fn put_seeds_but_earns_no_read_demand_credit() {
        let (mut cache, _) = make_cache(10_000);
        let key = make_key(1);

        // Seed via PUT: keep_score = floor(0) + demand, read_count 0.
        cache.record_access_with_demand(
            key,
            100,
            AccessType::Put,
            0,
            2.0,
            HostingCause::Other,
            |_| (0, 0),
        );
        assert_eq!(cache.get(&key).unwrap().read_count, 0, "PUT is not a read");
        let seed_score = cache.get(&key).unwrap().keep_score;
        assert_eq!(seed_score, 2.0);

        // Manually raise the floor by evicting something else would be indirect;
        // instead assert that a re-PUT does NOT refresh keep_score or read_count.
        cache.record_access_with_demand(
            key,
            100,
            AccessType::Put,
            0,
            9.0,
            HostingCause::Other,
            |_| (0, 0),
        );
        assert_eq!(
            cache.get(&key).unwrap().read_count,
            0,
            "re-PUT must not count as a read"
        );
        assert_eq!(
            cache.get(&key).unwrap().keep_score,
            seed_score,
            "re-PUT (seed) must not refresh keep_score to the frontier"
        );

        // A GET, by contrast, IS read-demand and refreshes both.
        cache.record_access_with_demand(
            key,
            100,
            AccessType::Get,
            0,
            9.0,
            HostingCause::Other,
            |_| (0, 0),
        );
        assert_eq!(cache.get(&key).unwrap().read_count, 1);
        assert_eq!(cache.get(&key).unwrap().keep_score, 9.0);
    }

    /// The recently-read eviction counter fires only for victims with genuine
    /// repeat demand (`read_count >= 2`), not one-off seeds.
    #[test]
    fn evictions_of_recently_read_counts_only_repeat_demand() {
        let (mut cache, time) = make_cache(100);

        // A contract read twice (repeat demand), then forced out by junk.
        let read_twice = make_key(1);
        cache.record_access(read_twice, 100, AccessType::Get, 0, |_| (0, 0));
        cache.touch(&read_twice); // second read -> read_count 2
        time.advance_time(Duration::from_secs(61));
        // Evict it by inserting a higher-demand junk (so read_twice is the victim).
        let junk = make_key(2);
        let r = cache.record_access_with_demand(
            junk,
            100,
            AccessType::Get,
            0,
            5.0,
            HostingCause::Other,
            |_| (0, 0),
        );
        assert_eq!(r.evicted, vec![(read_twice, 0)]);
        assert_eq!(
            cache.stats().evictions_of_recently_read_total,
            1,
            "evicting a twice-read contract is a miscalibration signal"
        );

        // Now evict the junk seed (read_count 1) -> must NOT increment.
        time.advance_time(Duration::from_secs(61));
        let seed = make_key(3);
        // junk currently has demand 5 (>seed's), so make the new one higher.
        let r = cache.record_access_with_demand(
            seed,
            100,
            AccessType::Get,
            0,
            9.0,
            HostingCause::Other,
            |_| (0, 0),
        );
        assert_eq!(r.evicted, vec![(junk, 0)], "junk (read once) evicts");
        assert_eq!(
            cache.stats().evictions_of_recently_read_total,
            1,
            "a one-off seed eviction must not count as recently-read"
        );
    }

    /// A subscribed contract is ordered LAST, so when only ONE eviction is needed
    /// to get back under budget a zero-subscriber contract is shed and the
    /// subscribed one survives — even though its `keep_score` is the lowest and it
    /// is past TTL. (Subscriber-primary ordering dominates demand ordering; the
    /// subscribed contract is NOT hard-pinned — see
    /// `evict_all_subscribed_sheds_fewest_as_last_resort` for the last-resort shed.)
    #[test]
    fn subscribed_contract_ordered_last_survives_while_zero_sub_evicted() {
        let (mut cache, time) = make_cache(200);
        let subscribed = make_key(1); // lowest demand, but subscribed
        let other = make_key(2);
        let trigger = make_key(3);

        cache.record_access_with_demand(
            subscribed,
            100,
            AccessType::Get,
            0,
            0.1,
            HostingCause::Other,
            |_| (0, 0),
        );
        cache.record_access_with_demand(
            other,
            100,
            AccessType::Get,
            0,
            5.0,
            HostingCause::Other,
            |_| (0, 0),
        );
        time.advance_time(Duration::from_secs(61));

        // Over budget by one entry: `subscribed` has the lowest keep_score and a
        // naive demand order would evict it first, but it is downstream-subscribed
        // so it sorts LAST — the zero-subscriber `other` is shed instead.
        let result = cache.record_access_with_demand(
            trigger,
            100,
            AccessType::Get,
            0,
            5.0,
            HostingCause::Other,
            |k| (0, (*k == subscribed) as usize),
        );
        assert_eq!(
            result.evicted,
            vec![(other, 0)],
            "the subscribed contract is ordered last; the zero-subscriber one sheds"
        );
        assert_eq!(
            result.evicted_in_use,
            Vec::<ContractKey>::new(),
            "no in-use contract was shed here, so nothing needs subscription teardown"
        );
        assert!(cache.contains(&subscribed));
        assert!(!cache.contains(&other));
    }

    // --- Subscriber-primary eviction (#4642, PR-1) ---

    /// Under normal (AtCapacity) over-budget pressure the zero-subscriber contract
    /// is shed before the subscribed one (subscriber-primary ordering). The
    /// subscribed contract is ordered LAST, not hard-pinned.
    #[test]
    fn evict_normal_drops_zero_sub_before_subscribed() {
        let (mut cache, time) = make_cache(200);
        let a = make_key(1);
        let b = make_key(2);
        let c = make_key(3);

        // A is subscribed (downstream); B is zero-subscriber.
        let subs = |k: &ContractKey| (0, usize::from(*k == a));
        cache.record_access(a, 100, AccessType::Get, 0, subs);
        cache.record_access(b, 100, AccessType::Get, 0, subs);
        assert_eq!(cache.current_bytes(), 200);

        // Past TTL, insert C over budget. Both A and B are eligible (past TTL),
        // but B (zero-subscriber) sorts ahead of A (subscribed), so B is the
        // victim and one eviction is enough — A survives, ordered last.
        time.advance_time(Duration::from_secs(61));
        let result = cache.record_access(c, 100, AccessType::Get, 0, subs);
        assert_eq!(
            result.evicted,
            vec![(b, 0)],
            "the zero-subscriber contract sheds before the subscribed one"
        );
        assert!(cache.contains(&a), "subscribed A survives (ordered last)");
        assert!(cache.contains(&c));
        assert!(!cache.contains(&b));
    }

    /// A real GET OR PUT (genuine client access) refreshes the eviction recency
    /// key (invariant 3, decision 2026-07-08); SUBSCRIBE / renewal does NOT. This
    /// discriminates both facts at once: `a` is re-PUT (must float to newest, so
    /// it survives) while `b` is only re-SUBSCRIBEd (must stay stale, so it is the
    /// victim). Without the PUT-refresh, `a` (the oldest GET) would be the victim
    /// instead — so this fails under a GET-only recency rule.
    #[test]
    fn real_get_and_put_refresh_recency_subscribe_does_not() {
        let (mut cache, _time) = make_cache(300);
        let a = make_key(1);
        let b = make_key(2);
        let c = make_key(3);
        let d = make_key(4);

        // Recency order after the initial GETs: A < B < C (A oldest).
        cache.record_access(a, 100, AccessType::Get, 0, |_| (0, 0));
        cache.record_access(b, 100, AccessType::Get, 0, |_| (0, 0));
        cache.record_access(c, 100, AccessType::Get, 0, |_| (0, 0));

        // A PUT on A refreshes A's recency (genuine client access) → A becomes
        // NEWEST. A SUBSCRIBE on B must NOT refresh B → B stays at its GET recency,
        // so B is now the least-recently-accessed entry.
        cache.record_access(a, 100, AccessType::Put, 0, |_| (0, 0));
        cache.record_access(b, 100, AccessType::Subscribe, 0, |_| (0, 0));

        let result = cache.record_access(d, 100, AccessType::Get, 0, |_| (0, 0));
        assert_eq!(
            result.evicted,
            vec![(b, 0)],
            "B is evicted: SUBSCRIBE did not refresh recency, but A's PUT did (A survives)"
        );
        assert!(cache.contains(&a), "A survives: its PUT refreshed recency");
        assert!(!cache.contains(&b));
        assert!(cache.contains(&c));
        assert!(cache.contains(&d));
    }

    /// A real GET refreshes the eviction recency key, floating the read entry to
    /// the newest position so a different (now least-recent) entry evicts.
    #[test]
    fn real_get_refreshes_recency() {
        let (mut cache, time) = make_cache(300);
        let a = make_key(1);
        let b = make_key(2);
        let c = make_key(3);
        let d = make_key(4);

        cache.record_access(a, 100, AccessType::Get, 0, |_| (0, 0));
        cache.record_access(b, 100, AccessType::Get, 0, |_| (0, 0));
        cache.record_access(c, 100, AccessType::Get, 0, |_| (0, 0));

        // A real GET on A makes A the newest, leaving B least-recently-GET.
        cache.record_access(a, 100, AccessType::Get, 0, |_| (0, 0));

        time.advance_time(Duration::from_secs(61));
        let result = cache.record_access(d, 100, AccessType::Get, 0, |_| (0, 0));
        assert_eq!(
            result.evicted,
            vec![(b, 0)],
            "B is evicted: A's real GET made A newest, leaving B least-recent"
        );
        assert!(cache.contains(&a));
        assert!(!cache.contains(&b));
        assert!(cache.contains(&c));
        assert!(cache.contains(&d));
    }

    /// The Overflow-pressure sweep sheds the FEWEST-subscriber contract first and
    /// bumps both the OOM-valve counter and the subscribed-eviction counter. (With
    /// `min_ttl` dropped 2026-07-08 there is no cold-start floor to pierce;
    /// Overflow's only remaining distinct power is piercing the op-scoped backstop,
    /// which a periodic sweep never sets — so here it behaves like AtCapacity
    /// except for the OOM-valve counter.)
    #[test]
    fn oom_valve_sheds_fewest_subscriber() {
        // Seed under a generous budget so the inserts don't auto-evict, then
        // tighten so both are resident and over budget for the sweep.
        let (mut cache, _time) = make_cache(100_000);
        let a = make_key(1);
        let b = make_key(2);

        // A has more downstream subscribers than B; both are subscribed.
        let subs = |k: &ContractKey| if *k == a { (0, 2) } else { (0, 1) };
        cache.record_access(a, 100, AccessType::Get, 0, subs);
        cache.record_access(b, 100, AccessType::Get, 0, subs);
        cache.set_budget_for_test(100);
        assert!(cache.contains(&a));
        assert!(cache.contains(&b));
        assert_eq!(cache.current_bytes(), 200, "200 bytes over the 100 budget");

        // The Overflow sweep sheds the FEWEST-subscriber contract (B, 1 sub) before
        // A (2 subs), bumping both counters.
        let evicted = cache.sweep_expired(subs, MemoryPressure::Overflow);
        assert_eq!(
            evicted_pairs(&evicted),
            vec![(b, 0)],
            "fewest-subscriber contract sheds first"
        );
        assert!(
            evicted.iter().all(|e| e.was_in_use),
            "the shed contract was subscribed, so it is flagged in-use for teardown"
        );
        assert!(cache.contains(&a), "the more-subscribed contract survives");
        assert!(!cache.contains(&b));
        assert_eq!(cache.stats().oom_valve_evictions_total, 1);
        assert_eq!(
            cache.stats().subscribed_evictions_total,
            1,
            "shedding a subscribed contract bumps the subscribed-eviction falsifier"
        );
    }

    /// With equal subscriber counts, the Overflow sweep tiebreaks by least-recent
    /// real GET/PUT.
    #[test]
    fn oom_valve_equal_subscribers_sheds_least_recent_get() {
        // Seed under a generous budget (distinct recency: A older than B), then
        // tighten so both are resident and over budget for the sweep.
        let (mut cache, _time) = make_cache(100_000);
        let a = make_key(1);
        let b = make_key(2);

        cache.record_access(a, 100, AccessType::Get, 0, |_| (0, 1)); // recency: A older
        cache.record_access(b, 100, AccessType::Get, 0, |_| (0, 1)); // recency: B newer
        cache.set_budget_for_test(100);
        assert_eq!(cache.current_bytes(), 200);

        let evicted = cache.sweep_expired(|_| (0, 1), MemoryPressure::Overflow);
        assert_eq!(
            evicted_pairs(&evicted),
            vec![(a, 0)],
            "with equal subscribers, the least-recently-accessed contract (A) sheds"
        );
        assert!(!cache.contains(&a));
        assert!(cache.contains(&b));
        assert_eq!(cache.stats().oom_valve_evictions_total, 1);
    }

    /// A normal AtCapacity eviction of a zero-subscriber contract must NOT touch
    /// EITHER the OOM-valve counter (Overflow-pressure only) or the
    /// subscribed-eviction counter (in-use victims only).
    #[test]
    fn oom_valve_counter_zero_under_normal_atcapacity() {
        let (mut cache, _time) = make_cache(100);
        let a = make_key(1);
        let b = make_key(2);

        cache.record_access(a, 100, AccessType::Get, 0, |_| (0, 0));
        // Inserting B (the op-protected key) over budget evicts the older, zero-
        // subscriber A under AtCapacity — no `min_ttl` wait needed.
        let result = cache.record_access(b, 100, AccessType::Get, 0, |_| (0, 0));
        assert_eq!(result.evicted, vec![(a, 0)]);
        assert!(
            result.evicted_in_use.is_empty(),
            "a zero-subscriber eviction needs no subscription teardown"
        );
        assert_eq!(
            cache.stats().oom_valve_evictions_total,
            0,
            "a normal zero-subscriber eviction must not touch the OOM-valve counter"
        );
        assert_eq!(
            cache.stats().subscribed_evictions_total,
            0,
            "a zero-subscriber eviction must not touch the subscribed-eviction counter"
        );
    }

    /// A fresh PUT resets `recency_seq` (invariant 3, decision 2026-07-08), so it
    /// is protected by being the most-recently-accessed — NO `min_ttl` floor
    /// needed. It out-survives an OLDER contract and is never evicted by its own
    /// insert (the op-scoped backstop). This is what `min_ttl`'s cold-start grace
    /// used to provide, now delivered by recency instead.
    #[test]
    fn fresh_put_protected_by_recency_not_min_ttl() {
        let (mut cache, _time) = make_cache(100);
        let old = make_key(1);
        let seed = make_key(2);

        // An older GET, then a fresh zero-subscriber PUT seed. Budget fits one.
        cache.record_access(old, 100, AccessType::Get, 0, |_| (0, 0)); // recency: older
        let result = cache.record_access(seed, 100, AccessType::Put, 0, |_| (0, 0));

        // The fresh PUT seed (newest recency + op-protected) survives; the OLDER
        // contract is shed. Under a GET-only recency rule the seed would have
        // recency 0 and be the victim instead — so this pins the PUT-refresh.
        assert_eq!(
            result.evicted,
            vec![(old, 0)],
            "the fresh PUT out-survives the older contract by recency"
        );
        assert!(
            cache.contains(&seed),
            "a fresh PUT is protected by its recency + the op-scoped backstop"
        );
        assert!(!cache.contains(&old));
    }

    /// LAST RESORT (Ian's confirmed ordering, #4642): when EVERY eligible contract
    /// is subscribed and the peer is still over budget, the fewest-`(local,
    /// downstream)`-subscriber one IS shed under normal AtCapacity pressure (no
    /// hard pin), and is flagged `was_in_use` so the manager tears down its
    /// subscription state. Also checks fewest-LOCAL-first: a downstream-only
    /// contract is shed before a local-client one.
    #[test]
    fn evict_all_subscribed_sheds_fewest_as_last_resort() {
        let (mut cache, time) = make_cache(200);
        let local_sub = make_key(1); // (local=1, downstream=0) — evicted LAST
        let downstream_sub = make_key(2); // (local=0, downstream=5) — evicted first
        let trigger = make_key(3);

        // Every contract is subscribed; NONE is zero-subscriber.
        let subs = |k: &ContractKey| {
            if *k == local_sub {
                (1, 0)
            } else if *k == downstream_sub {
                (0, 5)
            } else {
                (0, 1) // trigger: one downstream subscriber
            }
        };
        cache.record_access(local_sub, 100, AccessType::Get, 0, subs);
        cache.record_access(downstream_sub, 100, AccessType::Get, 0, subs);
        assert_eq!(cache.current_bytes(), 200);

        // Age both past min_ttl so they are eligible, then insert `trigger` over
        // budget. Nothing is zero-subscriber, so the fewest-`(local, downstream)`
        // contract — `downstream_sub` (0, 5) sorts ahead of `local_sub` (1, 0) —
        // is shed as the last resort, NOT hard-pinned.
        time.advance_time(Duration::from_secs(61));
        let result = cache.record_access(trigger, 100, AccessType::Get, 0, subs);
        assert_eq!(
            result.evicted,
            vec![(downstream_sub, 0)],
            "with only subscribed contracts, the fewest-LOCAL (then fewest-\
             downstream) one is shed — the local-client contract is evicted last"
        );
        assert_eq!(
            result.evicted_in_use,
            vec![downstream_sub],
            "the shed subscribed contract is flagged in-use for teardown"
        );
        assert!(
            cache.contains(&local_sub),
            "the local-client contract survives (ordered last)"
        );
        assert!(!cache.contains(&downstream_sub));
        assert_eq!(
            cache.stats().subscribed_evictions_total,
            1,
            "shedding a subscribed contract bumps the falsifier under AtCapacity"
        );
        assert_eq!(
            cache.stats().oom_valve_evictions_total,
            0,
            "AtCapacity last-resort shed is NOT an OOM-valve eviction"
        );
    }

    #[test]
    fn evict_idle_ttl_sheds_expired_zero_sub_contract_under_budget_with_closer_quorum() {
        assert_eq!(IDLE_CONTRACT_TTL, Duration::from_secs(7 * 24 * 60 * 60));
        assert_eq!(
            MIN_CO_HOST_CONNECTION_AGE_FOR_IDLE_EVICTION,
            Duration::from_secs(6 * 60 * 60)
        );
        let (mut cache, time) = make_cache(10_000);
        let key = make_key(1);
        cache.record_access(key, 500, AccessType::Put, 9, |_| (0, 0));
        cache.set_interest_bytes_provider(std::sync::Arc::new(|_| 128));
        cache.refresh_interest_bytes();
        assert_eq!(cache.current_bytes(), 500);
        assert_eq!(cache.interest_bytes_total, 128);

        // 24h idle (well below the 7-day TTL) must not evict or arm quorum.
        time.advance_time(Duration::from_secs(24 * 3600));
        assert!(cache.evict_idle_ttl(&|_| (0, 0), &|_| 2).is_empty());
        assert!(cache.get(&key).unwrap().idle_quorum_first_seen.is_none());

        // Just before IDLE_CONTRACT_TTL: still not evicted and quorum not armed.
        time.advance_time(IDLE_CONTRACT_TTL - Duration::from_secs(24 * 3600 + 1));
        assert!(cache.evict_idle_ttl(&|_| (0, 0), &|_| 2).is_empty());
        assert!(cache.get(&key).unwrap().idle_quorum_first_seen.is_none());

        // First sweep at == IDLE_CONTRACT_TTL arms quorum confirmation window
        // without evicting yet (guards against stale NeighborHosting views).
        time.advance_time(Duration::from_secs(1));
        assert!(cache.evict_idle_ttl(&|_| (0, 0), &|_| 2).is_empty());
        assert!(cache.contains(&key));

        // Just before IDLE_QUORUM_CONFIRMATION_WINDOW elapses: still retained.
        time.advance_time(IDLE_QUORUM_CONFIRMATION_WINDOW - Duration::from_secs(1));
        assert!(cache.evict_idle_ttl(&|_| (0, 0), &|_| 2).is_empty());

        // Quorum sustained across IDLE_QUORUM_CONFIRMATION_WINDOW: evicted
        // even though 500 << 10_000 budget.
        time.advance_time(Duration::from_secs(1));
        let evicted = cache.evict_idle_ttl(&|_| (0, 0), &|_| 2);
        assert_eq!(evicted.len(), 1);
        assert_eq!(evicted[0].key, key);
        assert_eq!(evicted[0].write_generation, 9);
        assert!(!evicted[0].was_in_use);
        assert!(!cache.contains(&key));
        assert_eq!(cache.current_bytes(), 0);
        assert_eq!(cache.interest_bytes_total, 0);
        let stats = cache.stats();
        assert_eq!(stats.idle_ttl_evictions_total, 1);
        assert_eq!(stats.budget_evictions_total, 0);
        assert_eq!(stats.cost_evictions_total, 0);
    }

    #[test]
    fn evict_idle_ttl_respects_startup_grace_and_quorum_confirmation_reset() {
        let (mut cache, time) = make_cache(10_000);
        let key = make_key(2);
        // Persisted contract already past IDLE_CONTRACT_TTL when loaded at startup (t=0).
        cache.load_persisted_entry_with_demand(
            key,
            256,
            AccessType::Put,
            IDLE_CONTRACT_TTL + Duration::from_secs(24 * 3600),
            false,
            NEUTRAL_DEMAND,
        );

        // Before IDLE_EVICTION_STARTUP_GRACE: zero evictions and quorum not armed.
        time.advance_time(IDLE_EVICTION_STARTUP_GRACE - Duration::from_secs(1));
        assert!(
            cache.evict_idle_ttl(&|_| (0, 0), &|_| 3).is_empty(),
            "startup grace must block idle eviction of persisted entries"
        );

        // At == IDLE_EVICTION_STARTUP_GRACE: arms quorum timer (does not evict yet).
        time.advance_time(Duration::from_secs(1));
        assert!(cache.evict_idle_ttl(&|_| (0, 0), &|_| 3).is_empty());

        // Losing quorum mid-window resets the confirmation timer.
        time.advance_time(IDLE_QUORUM_CONFIRMATION_WINDOW - Duration::from_secs(10));
        assert!(cache.evict_idle_ttl(&|_| (0, 0), &|_| 1).is_empty());
        // Re-acquiring quorum restarts the full confirmation window.
        time.advance_time(Duration::from_secs(20));
        assert!(
            cache.evict_idle_ttl(&|_| (0, 0), &|_| 3).is_empty(),
            "quorum drop must reset IDLE_QUORUM_CONFIRMATION_WINDOW"
        );

        time.advance_time(IDLE_QUORUM_CONFIRMATION_WINDOW);
        let evicted = cache.evict_idle_ttl(&|_| (0, 0), &|_| 3);
        assert_eq!(evicted.len(), 1);
        assert_eq!(evicted[0].key, key);
    }

    #[test]
    fn evict_idle_ttl_requires_closer_co_host_quorum() {
        let (mut cache, time) = make_cache(10_000);
        let key = make_key(3);
        cache.record_access(key, 256, AccessType::Put, 1, |_| (0, 0));
        time.advance_time(IDLE_CONTRACT_TTL + Duration::from_secs(60));

        assert!(cache.evict_idle_ttl(&|_| (0, 0), &|_| 0).is_empty());
        assert!(cache.evict_idle_ttl(&|_| (0, 0), &|_| 1).is_empty());
        assert!(cache.contains(&key));

        assert!(cache.evict_idle_ttl(&|_| (0, 0), &|_| 2).is_empty());
        time.advance_time(IDLE_QUORUM_CONFIRMATION_WINDOW);
        let evicted = cache.evict_idle_ttl(&|_| (0, 0), &|_| 2);
        assert_eq!(evicted.len(), 1);
        assert_eq!(evicted[0].key, key);
    }

    #[test]
    fn evict_idle_ttl_protects_subscribers_recent_activity_and_overflow_resets() {
        let (mut cache, time) = make_cache(100_000);
        let k_local_sub = make_key(10);
        let k_down_sub = make_key(11);
        let k_touched = make_key(12);
        let k_reput = make_key(13);
        let k_local_client = make_key(14);
        let k_abandoned = make_key(15);
        let k_idle = make_key(16);

        // Load every key past IDLE_CONTRACT_TTL so each refresh path
        // MUST zero `persisted_idle_overflow` (not just bump `last_accessed`).
        for k in [
            k_local_sub,
            k_down_sub,
            k_touched,
            k_reput,
            k_local_client,
            k_abandoned,
            k_idle,
        ] {
            cache.load_persisted_entry_with_demand(
                k,
                100,
                AccessType::Put,
                IDLE_CONTRACT_TTL + Duration::from_secs(24 * 3600),
                false,
                NEUTRAL_DEMAND,
            );
        }

        // Advance past startup grace, refresh each protected variant.
        time.advance_time(IDLE_EVICTION_STARTUP_GRACE);
        cache.touch(&k_touched);
        cache.record_access(k_reput, 100, AccessType::Put, 2, |_| (0, 0));
        cache.mark_local_client_access(&k_local_client);
        cache.record_abandonment(&k_abandoned);

        // Advance half TTL (still < IDLE_CONTRACT_TTL for refreshed entries).
        time.advance_time(IDLE_CONTRACT_TTL / 2);

        let subs = |k: &ContractKey| {
            if *k == k_local_sub {
                (1, 0)
            } else if *k == k_down_sub {
                (0, 1)
            } else {
                (0, 0)
            }
        };
        assert!(cache.evict_idle_ttl(&subs, &|_| 3).is_empty());
        time.advance_time(IDLE_QUORUM_CONFIRMATION_WINDOW);
        let evicted = cache.evict_idle_ttl(&subs, &|_| 3);
        assert_eq!(
            evicted.iter().map(|e| e.key).collect::<Vec<_>>(),
            vec![k_idle],
            "only the truly idle zero-subscriber contract may be evicted; all overflow-reset paths must protect"
        );
    }

    #[test]
    fn evict_idle_ttl_caps_per_sweep_oldest_first_reversed_keys_and_equal_age_tiebreak() {
        let (mut cache, time) = make_cache(1_000_000);
        // Reverse key bytes relative to insert order (make_key(200 - i)) so
        // sorting by key bytes alone fails and proves primary age-descending sort.
        let mut keys = Vec::new();
        for i in 0..80u8 {
            let k = make_key(200 - i);
            cache.record_access(k, 100, AccessType::Put, 1, |_| (0, 0));
            keys.push(k);
            time.advance_time(Duration::from_secs(1));
        }
        time.advance_time(IDLE_CONTRACT_TTL + Duration::from_secs(10));

        // Arm quorum, then confirm across IDLE_QUORUM_CONFIRMATION_WINDOW.
        assert!(cache.evict_idle_ttl(&|_| (0, 0), &|_| 2).is_empty());
        time.advance_time(IDLE_QUORUM_CONFIRMATION_WINDOW);

        let first = cache.evict_idle_ttl(&|_| (0, 0), &|_| 2);
        assert_eq!(first.len(), MAX_IDLE_EVICTIONS_PER_SWEEP);
        assert_eq!(
            first.iter().map(|e| e.key).collect::<Vec<_>>(),
            keys[..MAX_IDLE_EVICTIONS_PER_SWEEP].to_vec(),
            "oldest 64 keys must evict first even though their key bytes are largest"
        );
        assert_eq!(cache.len(), 80 - MAX_IDLE_EVICTIONS_PER_SWEEP);

        let second = cache.evict_idle_ttl(&|_| (0, 0), &|_| 2);
        assert_eq!(second.len(), 80 - MAX_IDLE_EVICTIONS_PER_SWEEP);
        assert_eq!(
            second.iter().map(|e| e.key).collect::<Vec<_>>(),
            keys[MAX_IDLE_EVICTIONS_PER_SWEEP..].to_vec()
        );
        assert_eq!(cache.len(), 0);
        assert_eq!(cache.stats().idle_ttl_evictions_total, 80);

        // Equal-age deterministic key-byte tiebreak and truncation at 64.
        let mut tied_keys: Vec<ContractKey> = (0..70u8).map(|i| make_key(220 - i)).collect();
        for &k in &tied_keys {
            // Insert all at the exact same timestamp (no time advance between inserts).
            cache.record_access(k, 100, AccessType::Put, 1, |_| (0, 0));
        }
        tied_keys.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
        time.advance_time(IDLE_CONTRACT_TTL);
        assert!(cache.evict_idle_ttl(&|_| (0, 0), &|_| 2).is_empty());
        time.advance_time(IDLE_QUORUM_CONFIRMATION_WINDOW);
        let tied_first = cache.evict_idle_ttl(&|_| (0, 0), &|_| 2);
        assert_eq!(tied_first.len(), MAX_IDLE_EVICTIONS_PER_SWEEP);
        assert_eq!(
            tied_first.iter().map(|e| e.key).collect::<Vec<_>>(),
            tied_keys[..MAX_IDLE_EVICTIONS_PER_SWEEP].to_vec(),
            "equal-age candidates must tiebreak deterministically by ascending key bytes"
        );
    }

    #[test]
    fn evict_idle_ttl_local_client_lease_partial_overflow_and_non_overflow_reload() {
        let (mut cache, time) = make_cache(10_000);

        // 1. Partial overflow (< IDLE_CONTRACT_TTL) accumulates with live time.
        let k_partial = make_key(24);
        cache.load_persisted_entry_with_demand(
            k_partial,
            128,
            AccessType::Put,
            IDLE_CONTRACT_TTL - Duration::from_secs(3600),
            false,
            NEUTRAL_DEMAND,
        );
        time.advance_time(Duration::from_secs(3599));
        assert!(cache.evict_idle_ttl(&|_| (0, 0), &|_| 2).is_empty());
        time.advance_time(Duration::from_secs(1));
        // Arms quorum at == IDLE_CONTRACT_TTL.
        assert!(cache.evict_idle_ttl(&|_| (0, 0), &|_| 2).is_empty());
        time.advance_time(IDLE_QUORUM_CONFIRMATION_WINDOW);
        assert_eq!(
            cache
                .evict_idle_ttl(&|_| (0, 0), &|_| 2)
                .into_iter()
                .map(|e| e.key)
                .collect::<Vec<_>>(),
            vec![k_partial]
        );

        // 2. Reloaded local_client_access=true entry loaded AFTER startup grace
        //    is protected for SUBSCRIPTION_LEASE_DURATION (8m) and eligible once
        //    the 8m lease expires (proving lines checking local_client_last_access).
        let k_reloaded_local = make_key(25);
        cache.load_persisted_entry_with_demand(
            k_reloaded_local,
            128,
            AccessType::Get,
            IDLE_CONTRACT_TTL + Duration::from_secs(6 * 3600),
            true,
            NEUTRAL_DEMAND,
        );
        time.advance_time(
            crate::ring::hosting::SUBSCRIPTION_LEASE_DURATION - Duration::from_secs(1),
        );
        assert!(
            cache.evict_idle_ttl(&|_| (0, 0), &|_| 2).is_empty(),
            "active post-reload local-client lease must block idle eviction"
        );
        assert!(
            cache
                .get(&k_reloaded_local)
                .unwrap()
                .idle_quorum_first_seen
                .is_none()
        );
        time.advance_time(Duration::from_secs(1));
        // Lease expired -> arms quorum now.
        assert!(cache.evict_idle_ttl(&|_| (0, 0), &|_| 2).is_empty());
        assert!(
            cache
                .get(&k_reloaded_local)
                .unwrap()
                .idle_quorum_first_seen
                .is_some()
        );
        time.advance_time(IDLE_QUORUM_CONFIRMATION_WINDOW);
        let evicted = cache.evict_idle_ttl(&|_| (0, 0), &|_| 2);
        assert_eq!(evicted.len(), 1);
        assert_eq!(evicted[0].key, k_reloaded_local);

        // 3. Non-overflowing reload (`now.checked_sub(age) == Some(ts)`):
        //    advance clock past IDLE_CONTRACT_TTL + 6h uptime first so `checked_sub` succeeds.
        time.advance_time(IDLE_CONTRACT_TTL + Duration::from_secs(6 * 3600));
        let k_no_overflow = make_key(26);
        cache.load_persisted_entry_with_demand(
            k_no_overflow,
            128,
            AccessType::Put,
            IDLE_CONTRACT_TTL + Duration::from_secs(3600),
            false,
            NEUTRAL_DEMAND,
        );
        assert_eq!(
            cache.get(&k_no_overflow).unwrap().persisted_idle_overflow,
            Duration::ZERO
        );
        assert!(cache.evict_idle_ttl(&|_| (0, 0), &|_| 2).is_empty());
        time.advance_time(IDLE_QUORUM_CONFIRMATION_WINDOW);
        let evicted = cache.evict_idle_ttl(&|_| (0, 0), &|_| 2);
        assert_eq!(evicted.len(), 1);
        assert_eq!(evicted[0].key, k_no_overflow);

        // 4. Live `mark_local_client_access` protects for full IDLE_CONTRACT_TTL
        //    and evicts once IDLE_CONTRACT_TTL + confirmation window elapses.
        let k_live_local = make_key(27);
        cache.load_persisted_entry_with_demand(
            k_live_local,
            128,
            AccessType::Get,
            IDLE_CONTRACT_TTL + Duration::from_secs(6 * 3600),
            true,
            NEUTRAL_DEMAND,
        );
        cache.mark_local_client_access(&k_live_local);
        time.advance_time(IDLE_CONTRACT_TTL - Duration::from_secs(1));
        assert!(cache.evict_idle_ttl(&|_| (0, 0), &|_| 2).is_empty());
        time.advance_time(Duration::from_secs(1));
        assert!(cache.evict_idle_ttl(&|_| (0, 0), &|_| 2).is_empty());
        time.advance_time(IDLE_QUORUM_CONFIRMATION_WINDOW);
        let evicted = cache.evict_idle_ttl(&|_| (0, 0), &|_| 2);
        assert_eq!(evicted.len(), 1);
        assert_eq!(evicted[0].key, k_live_local);
    }

    #[test]
    fn cost_eviction_quarantine_ttl_clear_and_cap() {
        let time = SharedMockTimeSource::new();
        let mut cache = HostingCache::new(1024 * 1024, time.clone());
        let k = make_key(77);

        // Admit, age past COST_RATE_MIN_WINDOW, and cost-evict.
        cache.record_access(k, 128, AccessType::Get, 0, |_| (0, 0));
        time.advance_time(COST_RATE_MIN_WINDOW + Duration::from_secs(1));
        let mut rates = std::collections::HashMap::new();
        rates.insert(*k.id(), 20.0);
        let axes = [CostAxisPressure {
            axis: "broadcast_messages_per_sec",
            total_rate: 22.0,
            floor: BROADCAST_MESSAGES_PRESSURE_FLOOR_PER_SEC,
            rates,
        }];
        let evicted = cache.evict_cost_pressure(&|_| (0, 0), &axes);
        assert_eq!(evicted.len(), 1);
        assert!(cache.is_cost_eviction_quarantined(k.id()));

        // Re-admitting clears the quarantine immediately.
        cache.record_access(k, 128, AccessType::Get, 0, |_| (0, 0));
        assert!(!cache.is_cost_eviction_quarantined(k.id()));

        // Evict again and verify TTL expiry.
        time.advance_time(COST_RATE_MIN_WINDOW + Duration::from_secs(1));
        let evicted = cache.evict_cost_pressure(&|_| (0, 0), &axes);
        assert_eq!(evicted.len(), 1);
        assert!(cache.is_cost_eviction_quarantined(k.id()));
        time.advance_time(COST_EVICTION_QUARANTINE_TTL - Duration::from_secs(1));
        assert!(cache.is_cost_eviction_quarantined(k.id()));
        time.advance_time(Duration::from_secs(1));
        assert!(!cache.is_cost_eviction_quarantined(k.id()));
        // Running evict_cost_pressure sweeps expired entries from the backing map.
        let _ = cache.evict_cost_pressure(&|_| (0, 0), &[]);
        assert!(
            cache.cost_eviction_quarantine.is_empty(),
            "evict_cost_pressure must prune expired quarantine entries"
        );

        // Cap bound: equal-timestamp entries use deterministic key-byte tiebreak,
        // and re-inserting an already-quarantined key at cap does not evict others.
        let same_ts = time.now();
        for i in 0..MAX_COST_EVICTION_QUARANTINE_ENTRIES {
            let mut bytes = [0u8; 32];
            bytes[..4].copy_from_slice(&(i as u32).to_be_bytes());
            cache.record_cost_eviction_quarantine(ContractInstanceId::new(bytes), same_ts);
        }
        assert_eq!(
            cache.cost_eviction_quarantine.len(),
            MAX_COST_EVICTION_QUARANTINE_ENTRIES
        );
        // Re-inserting an existing key refreshes its timestamp without displacing anything.
        let existing_id = ContractInstanceId::new([0u8; 32]);
        time.advance_time(Duration::from_secs(1));
        cache.record_cost_eviction_quarantine(existing_id, time.now());
        assert_eq!(
            cache.cost_eviction_quarantine.len(),
            MAX_COST_EVICTION_QUARANTINE_ENTRIES
        );
        // Inserting one more new key at cap displaces the deterministically lowest
        // key among the oldest-timestamp entries (id = 1, since id = 0 was refreshed).
        let mut id_one_bytes = [0u8; 32];
        id_one_bytes[..4].copy_from_slice(&1u32.to_be_bytes());
        let id_one = ContractInstanceId::new(id_one_bytes);
        let overflow_id = ContractInstanceId::new([0xFF; 32]);
        cache.record_cost_eviction_quarantine(overflow_id, time.now());
        assert_eq!(
            cache.cost_eviction_quarantine.len(),
            MAX_COST_EVICTION_QUARANTINE_ENTRIES
        );
        assert!(cache.is_cost_eviction_quarantined(&existing_id));
        assert!(!cache.is_cost_eviction_quarantined(&id_one));
        assert!(cache.is_cost_eviction_quarantined(&overflow_id));

        // Once the earlier entries expire, inserting a new key at cap prunes expired
        // entries rather than displacing live entries.
        time.advance_time(COST_EVICTION_QUARANTINE_TTL);
        let fresh_id = ContractInstanceId::new([0xEE; 32]);
        cache.record_cost_eviction_quarantine(fresh_id, time.now());
        assert_eq!(cache.cost_eviction_quarantine.len(), 1);
        assert!(cache.is_cost_eviction_quarantined(&fresh_id));
    }
}
