//! Unified resource-aware hosting cache for contract state hosting (#6636).
//!
//! This module maintains the single source of truth for which contracts this
//! peer hosts and runs the single unified multi-resource hosting decision
//! ([`super::decision`], [`super::estimators`]):
//!
//! 1. **Single optimization decision**: maximizes expected retrievability
//!    value `B_i = lambda_i * (1 - P_alt(d_i))` subject to 6 resource ceilings
//!    (disk bytes of state and code, resident memory overhead, update CPU rate, broadcast
//!    fan-out bandwidth rate, broadcast update message rate, and Tier-0
//!    unsubscribed hosted-contract count).
//! 2. **Subscription-first tiering**: unsubscribed contracts (Tier 0) are always
//!    evicted before downstream-subscribed contracts (Tier 1), which are always
//!    evicted before locally-subscribed contracts (Tier 2). Passive transit
//!    [`AdmissionPolicy::Offer`] can only displace strictly lower-value Tier 0
//!    incumbents (never Tier 1 or Tier 2, fixing `#4735`), and
//!    [`AdmissionPolicy::RemoteDemand`] any Tier 0 incumbent.
//! 3. **Zero slack eviction**: when all 6 resource ceilings are satisfied, all
//!    shadow prices are `0.0` and zero contracts are evicted.
//! 4. **Disk-sized budget**: contract state and code live on disk, so their
//!    default budget tracks available disk capacity (less compile-cache usage,
//!    closing `#5652`), each code being charged once, while in-RAM hosting overhead is bounded
//!    separately by the resident-overhead memory axis (`#5647`).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use freenet_stdlib::prelude::{CodeHash, ContractInstanceId, ContractKey};
use tokio::time::Instant;

use super::decision::{
    DecisionItem, PostEvictionCostHistory, RESOURCE_AXIS_COUNT, ResourceAxis, ResourceVec,
    SUBSCRIPTION_TIER_COUNT, SubscriptionTier, evaluate_offer, item_net_score, plan_evictions,
    sanitize_resource_vec, share_code, within_capacities,
};
use super::estimators::{AltRetrievabilityEstimator, ReadRatePriors, ReadRateState};
use super::observation::{EvictionObservation, EvictionObservationReason};
use super::request_source::{RecentTransitSources, RequestSource};
use super::subscriber_hold::SubscriberHolds;
use crate::ring::Location;
use crate::ring::interest::PeerKey;
use crate::tracing::event_kind::{STATE_SIZE_BUCKET_COUNT, state_size_bucket};
use crate::util::time_source::TimeSource;
use crate::wasm_runtime::read_total_ram_bytes;

/// Default hard ceiling on unsubscribed (Tier 0) hosted contracts, derived as
/// half of [`crate::ring::interest::MAX_CACHED_INTEREST_HASHES_PER_PEER`]
/// (`16,384 / 2 = 8,192`).
///
/// Sits strictly below both protocol cliffs:
/// - `MAX_CACHED_INTEREST_HASHES_PER_PEER` (`16,384`): above this, peers drop
///   our cached interest-hash set and every digest heartbeat falls back to a
///   full `InterestsRequest` exchange. Leaving half the digest table as
///   headroom accommodates subscribed (Tier 1/2) contracts without tripping
///   that cliff.
/// - `MAX_ADVERTISED_CONTRACTS_PER_NEIGHBOR` (`65,536`): above this, neighbors
///   truncate our host advertisements.
///
/// Subscribed (Tier 1/2) copies are never counted against this axis and never
/// evicted by it.
pub const DEFAULT_MAX_TIER0_HOSTED_CONTRACTS: u64 =
    (crate::ring::interest::MAX_CACHED_INTEREST_HASHES_PER_PEER / 2) as u64;

const _: () = assert!(
    DEFAULT_MAX_TIER0_HOSTED_CONTRACTS == 8_192,
    "Tier-0 count bound should be 8,192 (half of the 16,384-hash digest cliff)"
);
const _: () = assert!(
    (DEFAULT_MAX_TIER0_HOSTED_CONTRACTS as usize)
        < crate::ring::interest::MAX_CACHED_INTEREST_HASHES_PER_PEER,
    "Tier-0 count bound must stay below the 16,384-hash digest cliff"
);
const _: () = assert!(
    (DEFAULT_MAX_TIER0_HOSTED_CONTRACTS as usize)
        < crate::node::neighbor_hosting::MAX_ADVERTISED_CONTRACTS_PER_NEIGHBOR,
    "Tier-0 count bound must stay below the 65,536 advertisement cap"
);

/// Lower clamp for the default hosting disk budget (128 MiB).
///
/// Even a disk-constrained host should still be able to host a useful amount
/// of contract state.
pub const MIN_DEFAULT_HOSTING_BUDGET_BYTES: u64 = 128 * 1024 * 1024;

/// The pre-A2 flat hosting budget (1 GiB) that older releases auto-persisted
/// into `config.toml` as `max-hosting-storage = 1073741824`.
///
/// Used ONLY as the one-time upgrade-migration sentinel in
/// `config::ConfigArgs::build`: a persisted file value equal to this is treated
/// as the old auto-derived default rather than an explicit operator choice so
/// upgrading nodes adopt the disk-sized default.
pub const LEGACY_FLAT_HOSTING_BUDGET_BYTES: u64 = 1024 * 1024 * 1024;

/// Fallback total-RAM estimate (1 GiB) when the OS query fails.
const FALLBACK_TOTAL_RAM_BYTES: u64 = 1024 * 1024 * 1024;

/// Default fraction of the disk capacity reachable by Freenet (`used + free`)
/// used to size the aggregate disk budget (#4683): 50%. Operator-overridable
/// via `--hosting-disk-pct`.
pub const DEFAULT_HOSTING_DISK_PCT: f64 = 0.5;

/// Default hard upper clamp for the aggregate disk budget (#4683) on a
/// gateway or hosted-mode server (`MemoryProfile::Server`): 32 GiB.
/// Operator-overridable via `--max-hosting-disk`.
///
/// Through 0.2.174 this was the default for EVERY node, and `config.toml`
/// persists `max-hosting-disk`, so every install from that era carries this
/// value; see [`LEGACY_DEFAULT_MAX_HOSTING_DISK_BYTES`].
pub const DEFAULT_MAX_HOSTING_DISK_BYTES: u64 = 32 * 1024 * 1024 * 1024;

/// Default hard upper clamp for the aggregate disk budget on a background
/// desktop peer (`MemoryProfile::Desktop`): 5 GiB.
///
/// A desktop peer shares a user's own disk, and 32 GiB of contract state is
/// enough to alarm someone who installed Freenet to chat. Dedicated gateways
/// and hosted servers keep [`DEFAULT_MAX_HOSTING_DISK_BYTES`]: their operators
/// provisioned the disk to serve the network. Operator-overridable via
/// `--max-hosting-disk`. The 50%-of-reachable-disk share still applies below
/// this cap.
pub const DESKTOP_DEFAULT_MAX_HOSTING_DISK_BYTES: u64 = 5 * 1024 * 1024 * 1024;

/// The `max-hosting-disk` value every node auto-persisted before the desktop
/// default dropped to [`DESKTOP_DEFAULT_MAX_HOSTING_DISK_BYTES`] (32 GiB, the
/// default since #4702).
///
/// Used ONLY as an upgrade-migration sentinel in `config::ConfigArgs::build`:
/// a persisted file value equal to this on a desktop peer is treated as the
/// old auto-written default, not an operator choice, so upgrading desktop
/// peers adopt the new default. Kept separate from
/// [`DEFAULT_MAX_HOSTING_DISK_BYTES`] so the sentinel stays put if the server
/// default ever moves.
pub const LEGACY_DEFAULT_MAX_HOSTING_DISK_BYTES: u64 = 32 * 1024 * 1024 * 1024;

/// Default aggregate disk-budget cap for a node with the given memory profile.
pub(crate) const fn default_max_hosting_disk_bytes_for_profile(
    profile: crate::config::MemoryProfile,
) -> u64 {
    match profile {
        crate::config::MemoryProfile::Desktop => DESKTOP_DEFAULT_MAX_HOSTING_DISK_BYTES,
        crate::config::MemoryProfile::Server => DEFAULT_MAX_HOSTING_DISK_BYTES,
    }
}

/// Least room `recompute_effective_budget` leaves hosted contracts when the
/// compile cache and code that none of them uses approach or exceed the disk
/// budget, and that the state of this node's own clients' contracts keeps when
/// their code does: 16 MiB (capped by the disk budget itself). Prevents a tight
/// disk from collapsing the hard `DiskBytes` ceiling to `0` and wiping
/// locally-subscribed Tier 2 contracts.
pub(crate) const MIN_STATE_DISK_FLOOR_BYTES: u64 = 16 * 1024 * 1024;

/// Default hosting state-storage ceiling before disk-tracker seeding (#6636).
///
/// Contract state lives on disk, not in RAM (in-RAM overhead is governed by the
/// resident-overhead memory axis). When no explicit `--max-hosting-storage` cap
/// is set, `HostingManager::recompute_effective_budget` sizes the live state
/// budget directly to what contract code and the compile cache leave of the disk
/// budget (`#5652`), up to the node's `max-hosting-disk`. This value is only the
/// serde fallback for `max-hosting-storage` and the budget before
/// `configure_disk_budget` runs; `ConfigArgs::build` resolves the real default
/// per profile ([`default_max_hosting_disk_bytes_for_profile`]).
pub fn default_hosting_budget_bytes() -> u64 {
    DEFAULT_MAX_HOSTING_DISK_BYTES
}

/// Reports the bytes held for one hosted contract outside the hosting cache
/// itself (neighbour summaries); see `HostingCache::interest_bytes_provider`.
pub(crate) type InterestBytesProvider = std::sync::Arc<dyn Fn(&ContractKey) -> u64 + Send + Sync>;

// =============================================================================
// Resident-overhead memory axis (#5325, #5647, #6636)
// =============================================================================

/// Fixed resident memory charged per hosted contract on top of neighbour
/// summary bytes reported by `InterestManager`: 8 KiB, measured via jemalloc
/// heap profiling (#5647).
pub(crate) const HOSTED_ENTRY_BYTES: u64 = 8 * 1024;

/// Lower clamp for the resident-overhead memory budget (64 MiB), matching the
/// contract module cache floor.
pub const MIN_RESIDENT_OVERHEAD_BUDGET_BYTES: u64 = 64 * 1024 * 1024;

/// Default share of the node's memory limit (`read_total_ram_bytes`, cgroup-
/// aware and never capped by the desktop memory profile) that hosted contracts
/// may hold in RAM: 1/8.
pub const DEFAULT_RESIDENT_OVERHEAD_MEM_SHARE: f64 = 0.125;

/// Default resident-overhead memory ceiling for this host.
pub fn default_resident_overhead_budget_bytes() -> u64 {
    resident_overhead_budget_for(
        total_ram_or_fallback(read_total_ram_bytes()),
        DEFAULT_RESIDENT_OVERHEAD_MEM_SHARE,
    )
}

/// The memory limit the resident budget is sized from: what
/// `read_total_ram_bytes` reported, or [`FALLBACK_TOTAL_RAM_BYTES`] (1 GiB).
pub(crate) fn total_ram_or_fallback(read: Option<usize>) -> u64 {
    read.map(|v| v as u64).unwrap_or(FALLBACK_TOTAL_RAM_BYTES)
}

/// The memory limit hosting sizes its resident-overhead axis from on every
/// node: the host/cgroup limit itself, never the desktop `MemoryProfile` cap
/// (which applies to reloadable caches only, not hosted network state, #6527).
pub(crate) fn hosting_memory_limit() -> u64 {
    total_ram_or_fallback(read_total_ram_bytes())
}

/// Resident-overhead memory ceiling for a node whose memory limit is
/// `total_ram`: `mem_share` of it, floored at
/// [`MIN_RESIDENT_OVERHEAD_BUDGET_BYTES`].
pub(crate) fn resident_overhead_budget_for(total_ram: u64, mem_share: f64) -> u64 {
    let mem_share = if mem_share.is_finite() {
        mem_share.clamp(0.0, 1.0)
    } else {
        0.0
    };
    ((total_ram as f64 * mem_share) as u64).max(MIN_RESIDENT_OVERHEAD_BUDGET_BYTES)
}

// =============================================================================
// Ongoing resource-rate ceilings for the unified 6-axis solver (#6636)
// =============================================================================

/// Minimum averaging window for per-contract cost-rate reads from the topology
/// meter (5 minutes). Amortizes isolated bursts while keeping sustained update
/// storms visible to the unified solver.
pub(crate) const COST_RATE_MIN_WINDOW: Duration = Duration::from_secs(300);

/// Default sustained WASM update-execution CPU ceiling (250,000 us/s = 25% of
/// one CPU core). Normal contracts stay orders of magnitude below this ceiling
/// (`p_cpu = 0.0`, zero slack eviction), while runaway update storms drive
/// `p_cpu > 0` and are shed cleanly by the unified solver.
pub(crate) const DEFAULT_UPDATE_CPU_CEILING_MICROS_PER_SEC: f64 = 250_000.0;

/// Default sustained broadcast fan-out bandwidth ceiling when no upload cap is
/// configured (10 MiB/s).
pub(crate) const DEFAULT_FANOUT_BANDWIDTH_CEILING_BYTES_PER_SEC: f64 = 10.0 * 1024.0 * 1024.0;

/// Lower floor for the broadcast fan-out bandwidth ceiling derived from a live
/// upload cap (128 KiB/s), ensuring low-cap peers keep modest update fan-out
/// headroom.
pub(crate) const MIN_FANOUT_BANDWIDTH_CEILING_BYTES_PER_SEC: f64 = 128.0 * 1024.0;

/// Default sustained broadcast update message-rate ceiling (25 msgs/s).
/// Normal chat/state contracts run well under 1 msg/s, while a tiny-payload
/// high-frequency update storm (e.g. `#4861`'s 36 msgs/s storm) exceeds this
/// ceiling and is priced out by the unified solver without any share heuristic.
pub(crate) const DEFAULT_UPDATE_MSG_RATE_CEILING_PER_SEC: f64 = 25.0;

/// Derive the hosting fan-out bandwidth ceiling from the node's live upload
/// bandwidth cap (`LiveBandwidthControl` / `GlobalBandwidthManager`).
///
/// When an upload cap is configured, contract update fan-out gets 50% of the
/// live upload cap (floored at [`MIN_FANOUT_BANDWIDTH_CEILING_BYTES_PER_SEC`]).
/// When upload bandwidth is unlimited (`None` or `Some(0)`), falls back to
/// [`DEFAULT_FANOUT_BANDWIDTH_CEILING_BYTES_PER_SEC`].
pub(crate) fn fanout_bandwidth_ceiling_for_upload_cap(
    upload_cap_bytes_per_sec: Option<u64>,
) -> f64 {
    match upload_cap_bytes_per_sec {
        Some(cap) if cap > 0 => (cap as f64 * 0.5).max(MIN_FANOUT_BANDWIDTH_CEILING_BYTES_PER_SEC),
        _ => DEFAULT_FANOUT_BANDWIDTH_CEILING_BYTES_PER_SEC,
    }
}

/// Snapshot of per-contract ongoing cost rates read from the topology meter
/// (`ExecCpuMicros`, `BroadcastFanoutCost`, `BroadcastMessagesSent`) and passed
/// into each unified periodic hosting sweep.
#[derive(Debug, Clone, Default)]
pub(crate) struct ContractCostSnapshot {
    pub total_cpu_us_per_sec: f64,
    pub total_fanout_bw_bytes_per_sec: f64,
    pub total_update_msgs_per_sec: f64,
    pub per_contract_cpu: HashMap<ContractInstanceId, f64>,
    pub per_contract_fanout_bw: HashMap<ContractInstanceId, f64>,
    pub per_contract_update_msgs: HashMap<ContractInstanceId, f64>,
}

impl ContractCostSnapshot {
    /// Look up `[cpu_us_per_sec, fanout_bw_bytes_per_sec, update_msgs_per_sec]`
    /// for one contract instance ID, sanitizing non-finite or negative readings.
    pub fn rates_for(&self, id: &ContractInstanceId) -> [f64; 3] {
        let clean = |v: Option<&f64>| {
            v.copied()
                .filter(|x| x.is_finite() && *x > 0.0)
                .unwrap_or(0.0)
        };
        [
            clean(self.per_contract_cpu.get(id)),
            clean(self.per_contract_fanout_bw.get(id)),
            clean(self.per_contract_update_msgs.get(id)),
        ]
    }
}

/// Point-in-time unified solver diagnostics for OTel gauges, dashboard, and tests.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct UnifiedHostingDiagnostics {
    /// Latest Lagrangian dual shadow prices `[disk, mem, cpu, bw, msgs, tier0_count]`.
    pub shadow_prices: ResourceVec,
    /// Active 6-axis resource ceilings `[disk, mem, cpu, bw, msgs, tier0_count]`.
    pub capacities: ResourceVec,
    /// Latest aggregate ongoing cost rates `[cpu_us/s, bw_B/s, msgs/s]`.
    pub cost_usage: [f64; 3],
    /// Monotonic evictions attributed to each dominant `ResourceAxis`.
    pub evictions_by_axis: [u64; RESOURCE_AXIS_COUNT],
    /// Monotonic evictions partitioned by victim `SubscriptionTier`
    /// `[Unsubscribed, DownstreamSubscribed, LocalSubscribed]`.
    pub evictions_by_tier: [u64; SUBSCRIPTION_TIER_COUNT],
    /// Number of `!was_hosted` forwarded-GET samples seen by `P_alt(d)`.
    pub alt_retrievability_samples: u64,
    /// Prequential Brier skill score of `P_alt(d)` (`None` until enough samples).
    pub alt_retrievability_skill: Option<f64>,
    /// Current empirical-Bayes read-rate priors.
    pub read_rate_priors: ReadRatePriors,
    /// Entries currently retained in the bounded post-eviction cost history.
    pub post_eviction_cost_entries: usize,
}

/// Pure clamp math for the aggregate disk budget (#4683).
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

/// [`disk_budget_for`] with explicit MIN/MAX clamp bounds.
pub fn disk_budget_for_clamped(
    freenet_used: u64,
    available: u64,
    pct: f64,
    min_bytes: u64,
    max_bytes: u64,
) -> u64 {
    let pct = if pct.is_finite() {
        pct.clamp(0.0, 1.0)
    } else {
        0.0
    };
    let basis = freenet_used.saturating_add(available);
    let raw = (basis as f64) * pct;
    let budget = if raw >= u64::MAX as f64 {
        u64::MAX
    } else {
        raw as u64
    };
    budget.min(max_bytes).max(min_bytes)
}

/// Point-in-time hosting-cache aggregate resource gauges for per-node telemetry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HostingCacheStats {
    /// Active state-byte budget (disk-sized default minus non-state disk usage,
    /// or explicit `--max-hosting-storage` capped by available state disk headroom).
    pub budget_bytes: u64,
    /// Current tracked contract-state bytes.
    pub current_bytes: u64,
    /// Number of contracts currently in the hosting cache.
    pub contract_count: u64,
    /// Monotonic count of all unified hosting evictions across all 6 resource axes.
    pub budget_evictions_total: u64,
    /// Monotonic count of evictions whose victim had `read_count >= 2`.
    pub evictions_of_recently_read_total: u64,
    /// Monotonic count of evictions whose victim was a fresh-this-run unread seed
    /// (`read_count == 0 && seeded_this_run`).
    pub evicted_unread_total: u64,
    /// Running sum (whole seconds) of age-at-eviction for `evicted_unread_total`.
    pub evicted_unread_age_secs_sum: u64,
    /// Monotonic count of evictions whose victim still had >= 1 subscriber.
    pub subscribed_evictions_total: u64,
    /// Resident-overhead memory ceiling (bytes, `#5647`).
    pub resident_overhead_budget_bytes: u64,
    /// Counted resident-overhead memory currently held by hosted contracts (bytes).
    pub resident_overhead_bytes: u64,
    /// Currently installed Tier-0 (unsubscribed) hosted-contract count ceiling.
    pub tier0_count_cap: u64,
    /// Monotonic evictions driven by `ResourceAxis::Tier0ContractCount`.
    pub tier0_count_evictions_total: u64,
    /// Monotonic evictions whose victim was Tier 0 (`Unsubscribed`).
    pub evictions_tier0_total: u64,
    /// Monotonic evictions whose victim was Tier 1 (`DownstreamSubscribed`).
    pub evictions_tier1_total: u64,
    /// Monotonic evictions whose victim was Tier 2 (`LocalSubscribed`).
    pub evictions_tier2_total: u64,
    /// Monotonic evictions partitioned by dominant binding [`ResourceAxis`].
    pub evictions_by_axis: [u64; RESOURCE_AXIS_COUNT],
    /// Monotonic eviction victims by reason row x state-size bucket.
    /// Rows: `0` = unsubscribed disk/memory/Tier-0 count, `1` = subscribed, `2` = ongoing cost axis.
    pub eviction_victim_counts: [[u64; STATE_SIZE_BUCKET_COUNT]; 3],
    pub eviction_victim_bytes: [[u64; STATE_SIZE_BUCKET_COUNT]; 3],
    /// Monotonic hosting-BEGIN counts attributed by [`HostingCause`].
    pub hosting_begins: [u64; HostingCause::COUNT],
    /// Point-in-time distribution of `read_count` across the hosted set.
    pub read_count_hist: [u64; READ_COUNT_HIST_BUCKETS],
    /// Point-in-time distribution of `last_genuine_access` age across the hosted set.
    pub genuine_access_recency: [u64; GENUINE_ACCESS_RECENCY_BUCKETS],
}

/// Per-contract eviction-order row for the local-peer dashboard.
#[derive(Debug, Clone, Copy)]
pub(crate) struct HostingContractScore {
    pub key: ContractKey,
    /// Per-contract state size in bytes.
    pub size_bytes: u64,
    /// Read accesses (GET/SUBSCRIBE) observed over this entry's residency.
    pub read_count: u32,
    /// Per-run monotonic recency tiebreak sequence.
    pub recency_seq: u64,
    /// Unified net score `B_i - sum_r p_r * C_{i,r}` under current shadow prices.
    pub net_score: f64,
}

/// Type of access that adds or refreshes a contract in the hosting cache.
///
/// UPDATE is explicitly excluded so contract authors cannot keep contracts
/// artificially fresh by spamming state updates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccessType {
    Get,
    Put,
    /// Used in tests and explicit SUBSCRIBE hosting admissions.
    #[cfg_attr(not(test), allow(dead_code))]
    Subscribe,
}

/// One hosted row reduced to what `HostingManager::hosted_by_reason` needs.
pub(crate) struct ReasonRow<'a> {
    pub key: &'a ContractKey,
    pub size_bytes: u64,
    pub recent_local_client_access: bool,
    pub abandoned: bool,
    pub seeded_this_run: bool,
    pub read_count: u32,
}

/// Provenance at hosting admission (`host_begin` counter in `router.rs`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HostingCause {
    ClientGet = 0,
    TransitGet = 1,
    SubOpGet = 2,
    ClientPut = 3,
    TransitPut = 4,
    StartupRestore = 5,
    Other = 6,
}

impl HostingCause {
    /// Every variant in discriminant order (exported array order for wire stats).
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

/// Upper bounds (inclusive) for the hosted-set `read_count` histogram.
pub(crate) const READ_COUNT_HIST_UPPER_BOUNDS: [u32; 5] = [0, 1, 3, 9, 99];
pub(crate) const READ_COUNT_HIST_BUCKETS: usize = READ_COUNT_HIST_UPPER_BOUNDS.len() + 1;

/// Width of the hosted-set `last_genuine_access` recency histogram.
pub(crate) const GENUINE_ACCESS_RECENCY_BUCKETS: usize = 5;

fn read_count_bucket(read_count: u32) -> usize {
    READ_COUNT_HIST_UPPER_BOUNDS
        .iter()
        .position(|bound| read_count <= *bound)
        .unwrap_or(READ_COUNT_HIST_BUCKETS - 1)
}

fn genuine_access_recency_bucket(age: Option<Duration>) -> usize {
    match age {
        None => GENUINE_ACCESS_RECENCY_BUCKETS - 1,
        Some(age) if age < COST_RATE_MIN_WINDOW => 0,
        Some(age) if age < Duration::from_secs(20 * 60) => 1,
        Some(age) if age < Duration::from_secs(2 * 60 * 60) => 2,
        Some(_) => 3,
    }
}

/// One INFO line per contract this node starts hosting, the counterpart of
/// `hosting_eviction_event`. #5809: a contract with no subscribers was evicted
/// on the update-rate axis and hosted again seconds later, about once a minute
/// for ten hours on gw2, and no log said which path re-admitted it. `cause`,
/// `origin` and `policy` name that path. Same 4-byte key prefix as the
/// eviction event, never the full key. `remembered_msgs_s` is the decayed
/// update rate remembered from an earlier eviction (0 if none).
#[allow(clippy::too_many_arguments)]
fn emit_admission_event(
    key: &ContractKey,
    cause: HostingCause,
    origin: DemandOrigin,
    policy: AdmissionPolicy,
    size_bytes: u64,
    remembered_msgs_s: f64,
    local_subs: usize,
    downstream_subs: usize,
    evicted_count: usize,
) {
    let p = EvictionObservation::key_prefix(key);
    tracing::info!(
        target: "freenet::hosting::admission",
        key_prefix = format_args!("{:02x}{:02x}{:02x}{:02x}", p[0], p[1], p[2], p[3]),
        cause = ?cause,
        origin = ?origin.without_source(),
        policy = ?policy,
        state_bytes = size_bytes,
        remembered_msgs_s,
        local_subscribers = local_subs,
        downstream_subscribers = downstream_subs,
        evicted_count,
        "hosting_admission_event"
    );
}

/// How far a hosting admission may go to make room for a contract (#6636).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AdmissionPolicy {
    /// Always admit the contract, evicting subscribed contracts if nothing else
    /// makes room. Only for this node's own demand: its clients and delegates,
    /// its own repairs, and contracts already in use here.
    #[default]
    Unconditional,
    /// Demand a remote peer caused (a relayed SUBSCRIBE or GET+subscribe, a
    /// fetch made for a peer, the last hop of a relayed PUT): admit if it fits
    /// or if evicting unsubscribed (Tier 0) contracts, whatever their value,
    /// makes room. Declined otherwise: it never displaces a subscribed contract.
    RemoteDemand,
    /// Transit offer: admit only if slack headroom exists or strictly lower-value
    /// unsubscribed (Tier 0) incumbents can make room. Never displaces a
    /// subscribed incumbent (#4735).
    Offer,
}

/// Origin of a hosting access or demand signal, separating local client and
/// delegate reads from transit reads and non-read internal/subscribe fetches (#6636).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DemandOrigin {
    ClientGet,
    DelegateGet,
    TransitGet,
    /// A [`Self::TransitGet`] from a known host. Its repeated reads of one
    /// contract count once per window in the contract's read rate.
    TransitGetFrom(RequestSource),
    ClientPut,
    TransitPut,
    Subscribe,
    /// A fetch this node makes for itself: repair, its own client's SUBSCRIBE or
    /// UPDATE, related state for its own client's write.
    RepairSubOp,
    /// The same kind of fetch, made because of a remote peer's request. Counted
    /// like [`Self::RepairSubOp`], but admitted under
    /// [`AdmissionPolicy::RemoteDemand`].
    RemoteSubOp,
    Other,
}

impl DemandOrigin {
    /// Derive a default `DemandOrigin` from the `(HostingCause, AccessType)` pair.
    pub const fn from_cause_and_access(cause: HostingCause, access_type: AccessType) -> Self {
        match (access_type, cause) {
            (
                AccessType::Subscribe,
                HostingCause::ClientGet
                | HostingCause::TransitGet
                | HostingCause::SubOpGet
                | HostingCause::ClientPut
                | HostingCause::TransitPut
                | HostingCause::StartupRestore
                | HostingCause::Other,
            ) => Self::Subscribe,
            (AccessType::Get, HostingCause::ClientGet) => Self::ClientGet,
            (AccessType::Get, HostingCause::TransitGet) => Self::TransitGet,
            (AccessType::Get, HostingCause::SubOpGet) => Self::RepairSubOp,
            (
                AccessType::Get,
                HostingCause::ClientPut
                | HostingCause::TransitPut
                | HostingCause::StartupRestore
                | HostingCause::Other,
            ) => Self::Other,
            (AccessType::Put, HostingCause::ClientPut) => Self::ClientPut,
            (AccessType::Put, HostingCause::TransitPut) => Self::TransitPut,
            (
                AccessType::Put,
                HostingCause::ClientGet
                | HostingCause::TransitGet
                | HostingCause::SubOpGet
                | HostingCause::StartupRestore
                | HostingCause::Other,
            ) => Self::Other,
        }
    }

    /// This origin without the host it came from, for logs: the admission log
    /// names the path that admitted a contract, not who asked for it.
    const fn without_source(self) -> Self {
        if let Self::TransitGetFrom(_) = self {
            Self::TransitGet
        } else {
            self
        }
    }

    #[inline]
    pub const fn is_client_read(self) -> bool {
        matches!(self, Self::ClientGet | Self::DelegateGet)
    }

    #[inline]
    pub const fn is_transit_read(self) -> bool {
        matches!(self, Self::TransitGet | Self::TransitGetFrom(_))
    }

    /// Whether this origin counts as a genuine client/transit access that
    /// refreshes `recency_seq` and `last_genuine_access`.
    #[inline]
    pub const fn is_genuine_access(self, access_type: AccessType) -> bool {
        match self {
            Self::ClientGet
            | Self::DelegateGet
            | Self::TransitGet
            | Self::TransitGetFrom(_)
            | Self::ClientPut
            | Self::TransitPut => true,
            Self::Subscribe | Self::RepairSubOp | Self::RemoteSubOp => false,
            Self::Other => matches!(access_type, AccessType::Get | AccessType::Put),
        }
    }
}

/// Result of recording a contract access in the hosting cache.
#[derive(Debug)]
pub struct RecordAccessResult {
    /// Whether this contract is hosted after this call (`false` iff an
    /// [`AdmissionPolicy::Offer`] was declined).
    pub admitted: bool,
    /// Whether this contract was newly added (vs. refreshed existing or declined).
    pub is_new: bool,
    /// Contracts evicted to make room, paired with their write generation.
    pub evicted: Vec<(ContractKey, u64)>,
    /// Subset of `evicted` whose victim still had >= 1 subscriber at eviction time.
    pub evicted_in_use: Vec<ContractKey>,
    /// Subscription state removed by `HostingManager` for `evicted_in_use` victims.
    pub evicted_in_use_teardown: Vec<EvictedInUseTeardown>,
    /// Bounded per-contract eviction observations captured under the cache lock.
    pub eviction_observations: Vec<EvictionObservation>,
}

/// Subscription state removed for a still-in-use contract evicted as a last resort.
#[derive(Debug, Clone)]
pub struct EvictedInUseTeardown {
    pub key: ContractKey,
    pub downstream_peers: Vec<PeerKey>,
    /// Local-client interest refcounts to release: the one the WebSocket
    /// clients held between them, if any (0 or 1).
    pub client_interest_count: usize,
    pub delegate_subscription_count: usize,
}

/// Single contract evicted by the unified hosting decision.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct EvictedContract {
    pub key: ContractKey,
    pub write_generation: u64,
    pub was_in_use: bool,
    pub observation: EvictionObservation,
}

/// Metadata tracked for one hosted contract.
#[derive(Debug, Clone)]
pub struct HostedContract {
    /// Size of the contract state in bytes.
    pub size_bytes: u64,
    /// Neighbour summary bytes charged to this entry as of the last sweep.
    pub interest_bytes: u64,
    /// Latest ongoing cost rates `[cpu_us/s, fanout_bw_B/s, update_msgs/s]`
    /// observed on the most recent periodic sweep.
    pub last_cost_rates: [f64; 3],
    /// Discounted Gamma-Poisson read-rate estimator state (`H = 4d`).
    pub read_rate: ReadRateState,
    /// Post-admission Tier-0 read-rate state (`H = 4d`), excluding the initial
    /// admission read (and pre-restart restored counts) as well as reads/exposure
    /// while subscribed, so online MoM priors fit true Tier-0 post-admission demand
    /// without a `1 / lifetime` churn treadmill or floating-point subtraction drift.
    pub tier0_post_admission_rate: ReadRateState,
    /// Timestamp when `read_rate` was last decayed/updated.
    pub read_rate_updated_at: Instant,
    /// Timestamp when `tier0_post_admission_rate` was last decayed/updated.
    pub tier0_rate_updated_at: Instant,
    /// Whether this entry was subscribed (`Tier 1/2`) during `[tier0_rate_updated_at, now]`,
    /// so elapsed intervals are attributed to the tier actually occupied.
    pub tier0_was_subscribed: bool,
    /// Last time this contract was accessed (GET/PUT/SUBSCRIBE).
    pub last_accessed: Instant,
    /// Monotonic access sequence used as deterministic tiebreak on equal net score.
    pub recency_seq: u64,
    /// Wall-clock instant of most recent genuine GET/PUT access.
    pub last_genuine_access: Option<Instant>,
    /// Total read accesses observed over residency in this run.
    pub read_count: u32,
    /// Genuine local client and delegate GET reads observed over residency.
    pub client_read_count: u32,
    /// Genuine forwarded transit GET reads observed over residency.
    pub transit_read_count: u32,
    /// Hosts whose transit reads were recently counted in `read_rate` and
    /// `tier0_post_admission_rate`. `transit_read_count` counts every read.
    pub recent_transit_sources: RecentTransitSources,
    /// Most recent local client or delegate GET instant in this run.
    pub last_client_read: Option<Instant>,
    /// Most recent forwarded transit GET instant in this run.
    pub last_transit_read: Option<Instant>,
    /// Insertion timestamp in this run.
    pub inserted_at: Instant,
    /// True for live inserts in this run; false for startup restores.
    pub seeded_this_run: bool,
    /// Type of the last access.
    pub access_type: AccessType,
    /// Sticky flag indicating a local client accessed this contract.
    pub local_client_access: bool,
    /// Timestamp of most recent local client access (age-gates renewal).
    pub local_client_last_access: Option<Instant>,
    /// State-write generation captured for the `EvictContract` deletion guard.
    pub write_generation: u64,
    /// Timestamp when the contract lost its last subscriber (`None` if active or re-read).
    pub abandoned_at: Option<Instant>,
    /// Unrepresentable pre-restart idle age when `now.checked_sub(age)` underflowed.
    pub persisted_idle_overflow: Duration,
    /// Monotonic timestamp when `last_access_ms` was last flushed to persistence.
    pub last_persisted_access: Option<Instant>,
}

impl HostedContract {
    /// Time elapsed since this contract's most recent genuine GET/PUT access,
    /// preserving any pre-restart `persisted_idle_overflow`.
    pub(crate) fn genuine_access_age(&self, now: Instant) -> Option<Duration> {
        self.last_genuine_access.map(|at| {
            now.saturating_duration_since(at)
                .saturating_add(self.persisted_idle_overflow)
        })
    }

    /// Advance `tier0_post_admission_rate` across `[self.tier0_rate_updated_at, now]`
    /// using `self.tier0_was_subscribed` (the tier held during that elapsed interval),
    /// apply any read at `now` only if `!is_subscribed_now`, and record the new tier.
    pub(crate) fn advance_tier0_rate(
        &mut self,
        now: Instant,
        is_subscribed_now: bool,
        client_read: bool,
        transit_read: bool,
    ) {
        let dt = now.saturating_duration_since(self.tier0_rate_updated_at);
        if self.tier0_was_subscribed {
            self.tier0_post_admission_rate = self.tier0_post_admission_rate.decayed_existing(dt);
            if !is_subscribed_now && (client_read || transit_read) {
                self.tier0_post_admission_rate
                    .observe(Duration::ZERO, client_read, transit_read);
            }
        } else {
            let c = !is_subscribed_now && client_read;
            let t = !is_subscribed_now && transit_read;
            self.tier0_post_admission_rate.observe(dt, c, t);
        }
        self.tier0_rate_updated_at = now;
        self.tier0_was_subscribed = is_subscribed_now;
    }
}

/// The tier eviction, admission and the Tier-0 count rank `key` in, given its
/// `(local, downstream)` subscriber counts. An unsubscribed contract with a live
/// [`SubscriberHolds`] entry ranks as downstream-subscribed. Its counts stay 0,
/// so it is still shed before any contract that has a subscriber.
fn eviction_tier(
    holds: &SubscriberHolds,
    now: Instant,
    key: &ContractKey,
    (local, downstream): (usize, usize),
) -> SubscriptionTier {
    let tier = SubscriptionTier::from_counts(local, downstream);
    if tier == SubscriptionTier::Unsubscribed && holds.is_held(key.id(), now) {
        SubscriptionTier::DownstreamSubscribed
    } else {
        tier
    }
}

/// Hosted contracts that evaluating transit offers may scan per second. On a full
/// node each evaluation ranks every hosted contract: about 7 ms for 8,192 of them
/// in an optimized build, so this is about a tenth of a core. Busy gateways at
/// that count evaluate less than one offer per second (December 2026); this
/// allows 16.
const OFFER_SCAN_PER_SEC: f64 = 131_072.0;

/// Unused scan allowance a node can save up, in seconds.
const OFFER_SCAN_BURST_SECS: f64 = 4.0;

/// What a transit offer was judged against. A PUT relay asks twice in a row.
#[derive(Clone, Copy, PartialEq)]
struct OfferQuestion {
    key: ContractKey,
    size_bytes: u64,
    contracts: usize,
    access_seq: u64,
    capacities: ResourceVec,
}

/// Token bucket for [`OFFER_SCAN_PER_SEC`], and the last evaluation it paid for.
struct OfferScanAllowance {
    available: f64,
    updated: Instant,
    last: Option<(OfferQuestion, Instant, bool)>,
}

impl OfferScanAllowance {
    const CAPACITY: f64 = OFFER_SCAN_PER_SEC * OFFER_SCAN_BURST_SECS;

    /// The answer to the same question, asked within the last second.
    fn repeated(&self, question: &OfferQuestion, now: Instant) -> Option<bool> {
        self.last
            .filter(|(last, at, _)| {
                last == question && now.saturating_duration_since(*at) < Duration::from_secs(1)
            })
            .map(|(_, _, admitted)| admitted)
    }

    fn try_take(&mut self, contracts: usize, now: Instant) -> bool {
        let elapsed = now.saturating_duration_since(self.updated).as_secs_f64();
        self.updated = now;
        self.available = (self.available + elapsed * OFFER_SCAN_PER_SEC).min(Self::CAPACITY);
        // A node hosting more than the capacity can still evaluate offers.
        let needed = (contracts as f64).min(Self::CAPACITY);
        let allowed = needed <= self.available;
        if allowed {
            self.available -= needed;
        }
        allowed
    }
}

/// Code that hosted contracts use.
#[derive(Default)]
struct HostedCode {
    /// Size on disk, 0 until it was measured.
    bytes: u64,
    contracts: usize,
}

/// Code on disk that no hosted contract uses, though it is about to be deleted
/// (its last contract was evicted) or hosted.
struct UnhostedCode {
    bytes: u64,
    /// Surveys that found it still on disk.
    surveys: u32,
}

/// Surveys, one a minute, for which code that no hosted contract uses is left out
/// of the hosting ceiling while it awaits deletion. Afterwards it counts like any
/// other file that takes up the disk budget.
pub(crate) const UNHOSTED_CODE_MAX_SURVEYS: u32 = 24 * 60;

/// Unified resource-aware hosting cache.
pub struct HostingCache<T: TimeSource> {
    /// Contracts a relayed SUBSCRIBE is still recording a subscriber for; see
    /// [`eviction_tier`].
    subscriber_holds: Arc<SubscriberHolds>,
    /// Maximum bytes on disk of contract state and parameters, and of the code of
    /// hosted contracts once `charges_code` is set (Axis 0: `DiskBytes`).
    disk_ceiling_bytes: u64,
    /// Maximum bytes of state and parameters alone (`--max-hosting-storage`).
    state_cap_bytes: u64,
    /// Set with the first ceiling that allows for code. Until then the ceiling is
    /// for state alone, and charging code to it would evict restored contracts.
    charges_code: bool,
    /// The codes of `contracts`, and the sum of their sizes.
    code: HashMap<CodeHash, HostedCode>,
    code_bytes: u64,
    /// Counted by the write gate, which goes by what is on disk, but not here.
    unhosted_code: HashMap<CodeHash, UnhostedCode>,
    /// Current tracked contract state bytes.
    current_bytes: u64,
    /// Hosted contract entries indexed by key.
    contracts: crate::util::DecisionHashMap<ContractKey, HostedContract>,
    /// Monotonic access sequence for deterministic tiebreaking.
    access_seq: u64,
    /// Total unified evictions across all 6 resource axes.
    budget_evictions_total: u64,
    /// Evictions whose victim had `read_count >= 2`.
    evictions_of_recently_read_total: u64,
    /// Evictions whose victim was an unread seed (`read_count == 0 && seeded_this_run`).
    evicted_unread_total: u64,
    /// Sum of age-at-eviction (secs) for `evicted_unread_total`.
    evicted_unread_age_secs_sum: u64,
    /// Evictions whose victim still had >= 1 subscriber.
    subscribed_evictions_total: u64,
    /// Resident-overhead memory ceiling (Axis 1: `ResidentMemBytes`).
    resident_overhead_budget_bytes: u64,
    /// Cached sum of neighbour summary bytes across hosted entries.
    interest_bytes_total: u64,
    /// Provider callback returning neighbour summary bytes per hosted contract.
    interest_bytes_provider: Option<InterestBytesProvider>,
    /// Ongoing resource-rate ceilings `[cpu_us/s, fanout_bw_B/s, update_msgs/s]`.
    cost_capacities: [f64; 3],
    /// Incrementally maintained sum of `entry.last_cost_rates` across hosted
    /// entries so slack admissions and sweeps return in O(1) without scanning
    /// the full cache. Recomputed exactly on every `sweep_unified`.
    tracked_cost_totals: [f64; 3],
    /// Latest aggregate ongoing cost usage `[cpu_us/s, fanout_bw_B/s, update_msgs/s]`.
    last_cost_usage: [f64; 3],
    /// Installed Tier-0 (unsubscribed) hosted-contract count ceiling (Axis 5).
    tier0_count_cap: u64,
    /// Latest Lagrangian dual shadow prices across the 6 axes.
    last_shadow_prices: ResourceVec,
    /// Monotonic evictions partitioned by dominant binding `ResourceAxis`.
    evictions_by_axis: [u64; RESOURCE_AXIS_COUNT],
    /// Monotonic evictions partitioned by victim `SubscriptionTier`.
    evictions_by_tier: [u64; SUBSCRIPTION_TIER_COUNT],
    /// Empirical-Bayes Gamma priors for read-rate estimation.
    read_rate_priors: ReadRatePriors,
    /// Monotone PAV estimator for `P_alt(d) = P(GET succeeds | !hosted, d)`.
    alt_retrievability: AltRetrievabilityEstimator,
    /// Bounded LRU of ongoing cost rates for recently evicted contracts.
    post_eviction_costs: PostEvictionCostHistory,
    /// Eviction victim matrix (3 reason rows x state-size buckets).
    eviction_victim_counts: [[u64; STATE_SIZE_BUCKET_COUNT]; 3],
    eviction_victim_bytes: [[u64; STATE_SIZE_BUCKET_COUNT]; 3],
    /// Monotonic hosting-BEGIN counts attributed by [`HostingCause`].
    hosting_begins: [u64; HostingCause::COUNT],
    offer_scans: parking_lot::Mutex<OfferScanAllowance>,
    /// Injectable time source for deterministic testing.
    time_source: T,
}

impl<T: TimeSource> HostingCache<T> {
    /// Create a new hosting cache with the given disk state budget.
    pub fn new(budget_bytes: u64, time_source: T) -> Self {
        Self {
            disk_ceiling_bytes: budget_bytes,
            state_cap_bytes: u64::MAX,
            charges_code: false,
            code: HashMap::new(),
            code_bytes: 0,
            unhosted_code: HashMap::new(),
            current_bytes: 0,
            contracts: Default::default(),
            access_seq: 0,
            budget_evictions_total: 0,
            evictions_of_recently_read_total: 0,
            evicted_unread_total: 0,
            evicted_unread_age_secs_sum: 0,
            subscribed_evictions_total: 0,
            resident_overhead_budget_bytes: default_resident_overhead_budget_bytes(),
            interest_bytes_total: 0,
            interest_bytes_provider: None,
            cost_capacities: [
                DEFAULT_UPDATE_CPU_CEILING_MICROS_PER_SEC,
                DEFAULT_FANOUT_BANDWIDTH_CEILING_BYTES_PER_SEC,
                DEFAULT_UPDATE_MSG_RATE_CEILING_PER_SEC,
            ],
            tracked_cost_totals: [0.0; 3],
            last_cost_usage: [0.0; 3],
            tier0_count_cap: DEFAULT_MAX_TIER0_HOSTED_CONTRACTS,
            subscriber_holds: Default::default(),
            last_shadow_prices: [0.0; RESOURCE_AXIS_COUNT],
            evictions_by_axis: [0; RESOURCE_AXIS_COUNT],
            evictions_by_tier: [0; SUBSCRIPTION_TIER_COUNT],
            read_rate_priors: ReadRatePriors::default(),
            alt_retrievability: AltRetrievabilityEstimator::new(),
            post_eviction_costs: PostEvictionCostHistory::new(),
            eviction_victim_counts: [[0; STATE_SIZE_BUCKET_COUNT]; 3],
            eviction_victim_bytes: [[0; STATE_SIZE_BUCKET_COUNT]; 3],
            hosting_begins: [0; HostingCause::COUNT],
            offer_scans: parking_lot::Mutex::new(OfferScanAllowance {
                available: OfferScanAllowance::CAPACITY,
                updated: time_source.now(),
                last: None,
            }),
            time_source,
        }
    }

    /// The holds [`eviction_tier`] reads, for taking new ones.
    pub(super) fn subscriber_holds(&self) -> &Arc<SubscriberHolds> {
        &self.subscriber_holds
    }

    #[inline]
    fn note_hosting_begin(&mut self, cause: HostingCause) {
        self.hosting_begins[cause.index()] = self.hosting_begins[cause.index()].saturating_add(1);
    }

    fn next_seq(&mut self) -> u64 {
        self.access_seq = self.access_seq.saturating_add(1);
        self.access_seq
    }

    fn record_eviction_victim(&mut self, reason_row: usize, size_bytes: u64) {
        let bucket = state_size_bucket(size_bytes);
        self.eviction_victim_counts[reason_row][bucket] =
            self.eviction_victim_counts[reason_row][bucket].saturating_add(1);
        self.eviction_victim_bytes[reason_row][bucket] =
            self.eviction_victim_bytes[reason_row][bucket].saturating_add(size_bytes);
    }

    /// 6-axis capacity vector `[disk, resident_mem, cpu_us/s, fanout_bw_B/s, update_msgs/s, tier0_count]`.
    #[inline]
    fn capacities_vec(&self) -> ResourceVec {
        [
            self.disk_ceiling_bytes as f64,
            self.resident_overhead_budget_bytes as f64,
            self.cost_capacities[0],
            self.cost_capacities[1],
            self.cost_capacities[2],
            self.tier0_count_cap as f64,
        ]
    }

    /// Ring distance from `own_location` to `key`, defaulting to neutral midpoint
    /// `0.25` when own location is unavailable.
    #[inline]
    fn ring_distance(own_location: Option<Location>, key: &ContractKey) -> f64 {
        own_location
            .map(|loc| loc.distance(Location::from(key)).as_f64())
            .unwrap_or(0.25)
    }

    /// Update the 3 ongoing cost-rate ceilings `[cpu_us/s, fanout_bw_B/s, update_msgs/s]`.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn set_cost_capacities(
        &mut self,
        cpu_us_per_sec: f64,
        fanout_bw_bytes_per_sec: f64,
        update_msgs_per_sec: f64,
    ) {
        self.cost_capacities = [
            if cpu_us_per_sec.is_finite() && cpu_us_per_sec >= 0.0 {
                cpu_us_per_sec
            } else {
                DEFAULT_UPDATE_CPU_CEILING_MICROS_PER_SEC
            },
            if fanout_bw_bytes_per_sec.is_finite() && fanout_bw_bytes_per_sec >= 0.0 {
                fanout_bw_bytes_per_sec
            } else {
                DEFAULT_FANOUT_BANDWIDTH_CEILING_BYTES_PER_SEC
            },
            if update_msgs_per_sec.is_finite() && update_msgs_per_sec >= 0.0 {
                update_msgs_per_sec
            } else {
                DEFAULT_UPDATE_MSG_RATE_CEILING_PER_SEC
            },
        ];
    }

    /// Update the fan-out bandwidth ceiling when `LiveBandwidthControl` changes.
    pub(crate) fn set_fanout_bandwidth_ceiling(&mut self, bytes_per_sec: f64) {
        if bytes_per_sec.is_finite() && bytes_per_sec >= 0.0 {
            self.cost_capacities[1] = bytes_per_sec;
        }
    }

    /// Replace the cached `AltRetrievabilityEstimator` snapshot (synced from
    /// `HostingManager`'s independent lock on sweeps so forwarded GETs never
    /// contend on `hosting_cache.write()`).
    pub(crate) fn set_alt_retrievability(&mut self, estimator: AltRetrievabilityEstimator) {
        self.alt_retrievability = estimator;
    }

    /// Snapshot unified solver diagnostics (shadow prices, ceilings, skill, priors).
    pub(crate) fn unified_diagnostics(&self) -> UnifiedHostingDiagnostics {
        UnifiedHostingDiagnostics {
            shadow_prices: self.last_shadow_prices,
            capacities: self.capacities_vec(),
            cost_usage: self.last_cost_usage,
            evictions_by_axis: self.evictions_by_axis,
            evictions_by_tier: self.evictions_by_tier,
            alt_retrievability_samples: self.alt_retrievability.sample_count(),
            alt_retrievability_skill: self.alt_retrievability.brier_skill(),
            read_rate_priors: self.read_rate_priors,
            post_eviction_cost_entries: self.post_eviction_costs.len(),
        }
    }

    /// Size of all hosted code, each counted once, as far as it was measured.
    pub(crate) fn code_bytes(&self) -> u64 {
        self.code_bytes
    }

    /// Size of the code on disk that is about to be deleted or hosted.
    pub(crate) fn unhosted_code_bytes(&self) -> u64 {
        self.unhosted_code
            .values()
            .filter(|code| code.surveys < UNHOSTED_CODE_MAX_SURVEYS)
            .map(|code| code.bytes)
            .sum()
    }

    /// The part of hosted code that counts against the disk ceiling.
    fn charged_code_bytes(&self) -> u64 {
        if self.charges_code {
            self.code_bytes
        } else {
            0
        }
    }

    /// What hosting a contract with `code` adds to the code charged: nothing if
    /// the code is here already. `offered` is its size if it is not on disk yet.
    fn new_code_bytes(&self, code: &CodeHash, offered: u64) -> u64 {
        if !self.charges_code || self.code.contains_key(code) {
            return 0;
        }
        self.unhosted_code.get(code).map_or(offered, |c| c.bytes)
    }

    /// Whether hosting `key` needs [`Self::note_code_size`] for its code first.
    pub(crate) fn needs_code_size(&self, key: &ContractKey) -> bool {
        !self.contracts.contains_key(key)
            && !self.unhosted_code.contains_key(key.code_hash())
            && self.code.get(key.code_hash()).is_none_or(|c| c.bytes == 0)
    }

    /// Codes whose size on disk the next survey has to read: hosted ones not
    /// measured yet, and all that should be gone soon.
    pub(crate) fn codes_to_survey(&self) -> Vec<CodeHash> {
        let unmeasured = self.code.iter().filter(|(_, code)| code.bytes == 0);
        unmeasured
            .map(|(code, _)| *code)
            .chain(self.unhosted_code.keys().copied())
            .collect()
    }

    /// Record the size on disk (0 if absent) of codes from
    /// [`Self::codes_to_survey`].
    pub(crate) fn note_code_survey(&mut self, sizes: Vec<(CodeHash, u64)>) {
        for (code, bytes) in sizes {
            if let Some(unhosted) = self.unhosted_code.get_mut(&code) {
                unhosted.surveys = unhosted.surveys.saturating_add(1);
                if bytes == 0 {
                    self.unhosted_code.remove(&code);
                }
            } else if self.code.contains_key(&code) {
                self.note_code_size(code, bytes);
            }
        }
    }

    /// Record the size of a code on disk, before a contract that uses it is
    /// hosted. Code never changes, so its size does not either.
    pub(crate) fn note_code_size(&mut self, code: CodeHash, bytes: u64) {
        if bytes == 0 {
            return;
        }
        match self.code.get_mut(&code) {
            Some(hosted) if hosted.bytes == 0 => {
                hosted.bytes = bytes;
                self.code_bytes = self.code_bytes.saturating_add(bytes);
            }
            Some(_) => {}
            None => {
                self.unhosted_code
                    .entry(code)
                    .or_insert(UnhostedCode { bytes, surveys: 0 });
            }
        }
    }

    fn add_code_user(&mut self, code: CodeHash) {
        self.code.entry(code).or_default().contracts += 1;
        if let Some(known) = self.unhosted_code.remove(&code) {
            self.note_code_size(code, known.bytes);
        }
    }

    fn remove_code_user(&mut self, code: CodeHash) {
        let Some(hosted) = self.code.get_mut(&code) else {
            return;
        };
        hosted.contracts = hosted.contracts.saturating_sub(1);
        if hosted.contracts == 0 {
            let bytes = hosted.bytes;
            self.code.remove(&code);
            self.code_bytes = self.code_bytes.saturating_sub(bytes);
            self.note_code_size(code, bytes);
        }
    }

    /// The codes that `own` contracts use, their size, and the state and
    /// parameters of those contracts.
    fn code_and_state_of<'a>(
        &self,
        own: impl Iterator<Item = &'a ContractKey>,
    ) -> (HashSet<CodeHash>, u64, u64) {
        let mut codes = HashSet::new();
        let (mut code_bytes, mut state_bytes) = (0u64, 0u64);
        for key in own {
            let code = *key.code_hash();
            if codes.insert(code) {
                code_bytes = code_bytes.saturating_add(self.code.get(&code).map_or(0, |c| c.bytes));
            }
            let state = self.contracts.get(key).map_or(0, |entry| entry.size_bytes);
            state_bytes = state_bytes.saturating_add(state);
        }
        (codes, code_bytes, state_bytes)
    }

    /// What the disk ceiling must leave this node's own clients: the code they
    /// use, which is never evicted for its size, and their state up to
    /// [`MIN_STATE_DISK_FLOOR_BYTES`].
    pub(crate) fn own_clients_floor<G>(&self, subscriber_counts: G) -> u64
    where
        G: Fn(&ContractKey) -> (usize, usize),
    {
        if self.code_bytes == 0 {
            return 0;
        }
        let own = self
            .contracts
            .keys()
            .filter(|key| subscriber_counts(key).0 > 0);
        let (_, code, state) = self.code_and_state_of(own);
        if code == 0 {
            return 0;
        }
        code.saturating_add(state.min(MIN_STATE_DISK_FLOOR_BYTES))
    }

    /// Charge `items` for their code and return the disk capacity they compete
    /// for. Code that this node's own clients use is charged to nobody: it takes
    /// its room off the ceiling, but no contract is evicted for it. At the least,
    /// the state of their contracts, and of the one being `admitted`, stays up to
    /// [`MIN_STATE_DISK_FLOOR_BYTES`].
    fn charge_code_to(&self, items: &mut [DecisionItem], admitted: Option<&ContractKey>) -> f64 {
        let own = items
            .iter()
            .filter(|item| item.tier == SubscriptionTier::LocalSubscribed)
            .map(|item| &item.key);
        let (own_codes, own_code, own_state) = self.code_and_state_of(own);
        for item in items.iter_mut() {
            let code = item.key.code_hash();
            if !own_codes.contains(code) {
                item.code_bytes = self.code.get(code).map_or(0.0, |c| c.bytes as f64);
            }
        }
        share_code(items);
        let mut left = self.disk_ceiling_bytes.saturating_sub(own_code);
        if own_code > 0 {
            let counted = |key: &ContractKey| {
                items
                    .iter()
                    .any(|i| i.key == *key && i.tier == SubscriptionTier::LocalSubscribed)
            };
            let admitted_state = admitted
                .filter(|key| !counted(key))
                .and_then(|key| self.contracts.get(key))
                .map_or(0, |entry| entry.size_bytes);
            let state = own_state.saturating_add(admitted_state);
            left = left.max(state.min(MIN_STATE_DISK_FLOOR_BYTES));
        }
        left as f64
    }

    /// Build `DecisionItem` inputs for all currently hosted contracts, without
    /// their code ([`Self::charge_code_to`]).
    fn build_decision_items<G>(
        &self,
        now: Instant,
        own_location: Option<Location>,
        subscriber_counts: &G,
        protected: Option<&ContractKey>,
        protect_subscribed: bool,
    ) -> (Vec<DecisionItem>, HashMap<ContractKey, (usize, usize)>)
    where
        G: Fn(&ContractKey) -> (usize, usize),
    {
        let mut items = Vec::with_capacity(self.contracts.len());
        let mut sub_snapshot = HashMap::with_capacity(self.contracts.len());
        for (key, entry) in &self.contracts {
            let (local, downstream) = subscriber_counts(key);
            sub_snapshot.insert(*key, (local, downstream));
            let tier = eviction_tier(&self.subscriber_holds, now, key, (local, downstream));
            let dt = now.saturating_duration_since(entry.read_rate_updated_at);
            let lambda = entry
                .read_rate
                .expected_read_rate_per_sec(dt, &self.read_rate_priors);
            let dist = Self::ring_distance(own_location, key);
            let loss_weight = self.alt_retrievability.loss_weight(dist);
            let benefit = lambda * loss_weight;
            let resident_bytes = HOSTED_ENTRY_BYTES.saturating_add(entry.interest_bytes);
            let tier0_slot_cost = if tier == SubscriptionTier::Unsubscribed {
                1.0
            } else {
                0.0
            };
            // `size_bytes` is the contract's state PLUS its parameters (the
            // hosting manager adds them; see `HostingManager::params_size`),
            // so the hard `DiskBytes` axis (invariant 3) charges everything the
            // contract holds on disk.
            let costs = sanitize_resource_vec([
                entry.size_bytes as f64,
                resident_bytes as f64,
                entry.last_cost_rates[0],
                entry.last_cost_rates[1],
                entry.last_cost_rates[2],
                tier0_slot_cost,
            ]);
            let is_protected = protected == Some(key)
                || (protect_subscribed && tier != SubscriptionTier::Unsubscribed);
            items.push(DecisionItem {
                key: *key,
                tier,
                local_sub_count: local,
                downstream_sub_count: downstream,
                benefit,
                costs,
                code_bytes: 0.0,
                code_share: 0.0,
                protected: is_protected,
                tiebreak_recency_seq: entry.recency_seq,
            });
        }
        (items, sub_snapshot)
    }

    /// O(1) check whether every finite capacity ceiling currently has headroom
    /// (allowing `run_unified_eviction` to skip building `DecisionItem`s and
    /// scanning the hosted set in the common slack case).
    ///
    /// Uses `self.contracts.len()` as a conservative upper bound on the Tier-0
    /// count: whenever total hosted contracts fit within `tier0_count_cap`,
    /// Tier-0 count is guaranteed to fit too. Nodes hosting more than
    /// `tier0_count_cap` total contracts fall through to the exact per-tier
    /// count in `plan_evictions`.
    #[inline]
    fn aggregate_within_capacities(&self, disk_bytes: u64, capacities: &ResourceVec) -> bool {
        let usage = [
            disk_bytes as f64,
            self.resident_overhead_bytes() as f64,
            self.tracked_cost_totals[0],
            self.tracked_cost_totals[1],
            self.tracked_cost_totals[2],
            self.contracts.len() as f64,
        ];
        within_capacities(&usage, capacities)
    }

    /// Run the single unified 6-axis eviction solver and execute selected evictions.
    ///
    /// The disk axis has two ceilings: one for everything hosted, code included,
    /// and `--max-hosting-storage` for state and parameters alone. The second gets
    /// a decision of its own if the first leaves too much state, since evicting a
    /// contract for its code does little for it.
    fn run_unified_eviction<G>(
        &mut self,
        subscriber_counts: &G,
        own_location: Option<Location>,
        protected: Option<&ContractKey>,
        allow_evict_subscribed: bool,
    ) -> Vec<EvictedContract>
    where
        G: Fn(&ContractKey) -> (usize, usize),
    {
        let mut evicted = Vec::new();
        for for_state_cap in [false, true] {
            if for_state_cap && self.current_bytes <= self.state_cap_bytes {
                continue;
            }
            evicted.extend(self.evict_to_ceilings(
                subscriber_counts,
                own_location,
                protected,
                allow_evict_subscribed,
                for_state_cap,
            ));
        }
        evicted
    }

    fn evict_to_ceilings<G>(
        &mut self,
        subscriber_counts: &G,
        own_location: Option<Location>,
        protected: Option<&ContractKey>,
        allow_evict_subscribed: bool,
        for_state_cap: bool,
    ) -> Vec<EvictedContract>
    where
        G: Fn(&ContractKey) -> (usize, usize),
    {
        let mut capacities = self.capacities_vec();
        let mut disk_bytes = self.current_bytes;
        if for_state_cap {
            capacities[ResourceAxis::DiskBytes.index()] = self.state_cap_bytes as f64;
        } else {
            disk_bytes = disk_bytes.saturating_add(self.charged_code_bytes());
        }
        if self.aggregate_within_capacities(disk_bytes, &capacities) {
            self.last_shadow_prices = [0.0; RESOURCE_AXIS_COUNT];
            return Vec::new();
        }
        // When only the conservative `contracts.len()` Tier-0 proxy tripped
        // (e.g. a subscribed-heavy node holding >8,192 total contracts with
        // ample Tier-0 headroom), check exact Tier-0 count before paying for
        // `build_decision_items` allocations and `exp()` calls.
        let non_tier0_usage = [
            disk_bytes as f64,
            self.resident_overhead_bytes() as f64,
            self.tracked_cost_totals[0],
            self.tracked_cost_totals[1],
            self.tracked_cost_totals[2],
            0.0,
        ];
        if within_capacities(&non_tier0_usage, &capacities) {
            let tier0_cap = capacities[ResourceAxis::Tier0ContractCount.index()];
            if !tier0_cap.is_finite()
                || tier0_cap < 0.0
                || (self.count_tier0(subscriber_counts) as f64) <= tier0_cap
            {
                self.last_shadow_prices = [0.0; RESOURCE_AXIS_COUNT];
                return Vec::new();
            }
        }
        let now = self.time_source.now();
        let (mut items, sub_snapshot) = self.build_decision_items(
            now,
            own_location,
            subscriber_counts,
            protected,
            !allow_evict_subscribed,
        );
        if self.charges_code && !for_state_cap {
            capacities[ResourceAxis::DiskBytes.index()] =
                self.charge_code_to(&mut items, protected);
        }
        let plan = plan_evictions(&items, &capacities);
        self.last_shadow_prices = plan.shadow_prices;

        if plan.victims.is_empty() {
            return Vec::new();
        }

        macro_rules! emit_shedding_log {
            ($level:ident) => {
                tracing::$level!(
                    current_bytes = self.current_bytes,
                    code_bytes = self.charged_code_bytes(),
                    disk_ceiling_bytes = self.disk_ceiling_bytes,
                    state_cap_bytes = self.state_cap_bytes,
                    contract_count = self.contracts.len(),
                    tier0_count_cap = self.tier0_count_cap,
                    resident_overhead_bytes = self.resident_overhead_bytes(),
                    resident_overhead_budget_bytes = self.resident_overhead_budget_bytes,
                    victim_count = plan.victims.len(),
                    shadow_disk = plan.shadow_prices[ResourceAxis::DiskBytes.index()],
                    shadow_mem = plan.shadow_prices[ResourceAxis::ResidentMemBytes.index()],
                    shadow_cpu = plan.shadow_prices[ResourceAxis::UpdateCpuMicrosPerSec.index()],
                    shadow_bw =
                        plan.shadow_prices[ResourceAxis::FanoutBandwidthBytesPerSec.index()],
                    shadow_msgs = plan.shadow_prices[ResourceAxis::UpdateMsgRatePerSec.index()],
                    shadow_tier0_count =
                        plan.shadow_prices[ResourceAxis::Tier0ContractCount.index()],
                    "unified hosting decision shedding contracts under resource pressure"
                );
            };
        }
        if protected.is_some() && plan.victims.len() == 1 {
            emit_shedding_log!(debug);
        } else {
            emit_shedding_log!(info);
        }

        let evicted = self.evict_victims(plan.victims, &sub_snapshot, own_location, now);

        // Tripwire when op-scoped backstop keeps an oversized in-flight contract
        // while still over disk or memory budget.
        if let Some(protected_key) = protected {
            let disk_bytes = self.current_bytes.saturating_add(self.charged_code_bytes());
            if (disk_bytes > self.disk_ceiling_bytes
                || self.resident_overhead_bytes() > self.resident_overhead_budget_bytes)
                && self.contracts.contains_key(protected_key)
            {
                tracing::warn!(
                    contract = %protected_key,
                    disk_bytes,
                    disk_ceiling_bytes = self.disk_ceiling_bytes,
                    resident_overhead_bytes = self.resident_overhead_bytes(),
                    resident_overhead_budget_bytes = self.resident_overhead_budget_bytes,
                    "op-scoped backstop kept an in-flight contract while still over budget"
                );
            }
        }

        evicted
    }

    /// Remove `victims` from the cache, with the accounting every eviction
    /// shares. `sub_snapshot` holds each victim's (local, downstream) counts,
    /// which decide `was_in_use` and the statistics: a contract that only had a
    /// hold has no subscription to tear down.
    fn evict_victims(
        &mut self,
        victims: Vec<(ContractKey, ResourceAxis)>,
        sub_snapshot: &HashMap<ContractKey, (usize, usize)>,
        own_location: Option<Location>,
        now: Instant,
    ) -> Vec<EvictedContract> {
        let mut evicted = Vec::with_capacity(victims.len());
        for (key, dom_axis) in victims {
            let Some(entry) = self.contracts.remove(&key) else {
                continue;
            };
            self.remove_code_user(*key.code_hash());
            let (local, downstream) = sub_snapshot.get(&key).copied().unwrap_or((0, 0));
            let victim_tier = SubscriptionTier::from_counts(local, downstream);
            let was_in_use = victim_tier != SubscriptionTier::Unsubscribed;

            self.current_bytes = self.current_bytes.saturating_sub(entry.size_bytes);
            self.interest_bytes_total = self
                .interest_bytes_total
                .saturating_sub(entry.interest_bytes);
            for (tot, &rate) in self
                .tracked_cost_totals
                .iter_mut()
                .zip(&entry.last_cost_rates)
            {
                *tot = (*tot - rate.max(0.0)).max(0.0);
            }

            // Remember ongoing cost rates in bounded post-eviction history so a
            // high-cost storm contract re-offered on transit is priced honestly.
            self.post_eviction_costs.record(
                *key.id(),
                now,
                entry.last_cost_rates[0],
                entry.last_cost_rates[1],
                entry.last_cost_rates[2],
            );

            self.budget_evictions_total = self.budget_evictions_total.saturating_add(1);
            self.evictions_by_axis[dom_axis.index()] =
                self.evictions_by_axis[dom_axis.index()].saturating_add(1);
            self.evictions_by_tier[victim_tier.index()] =
                self.evictions_by_tier[victim_tier.index()].saturating_add(1);

            let victim_row = if was_in_use {
                1
            } else if matches!(
                dom_axis,
                ResourceAxis::UpdateCpuMicrosPerSec
                    | ResourceAxis::FanoutBandwidthBytesPerSec
                    | ResourceAxis::UpdateMsgRatePerSec
            ) {
                2
            } else {
                0
            };
            self.record_eviction_victim(victim_row, entry.size_bytes);

            if was_in_use {
                self.subscribed_evictions_total = self.subscribed_evictions_total.saturating_add(1);
            }
            if entry.read_count >= 2 {
                self.evictions_of_recently_read_total =
                    self.evictions_of_recently_read_total.saturating_add(1);
            }
            let age_secs = now.saturating_duration_since(entry.inserted_at).as_secs();
            if entry.read_count == 0 && entry.seeded_this_run {
                self.evicted_unread_total = self.evicted_unread_total.saturating_add(1);
                self.evicted_unread_age_secs_sum =
                    self.evicted_unread_age_secs_sum.saturating_add(age_secs);
            }

            let observation = EvictionObservation {
                key_prefix: EvictionObservation::key_prefix(&key),
                ring_distance: own_location.map(|loc| loc.distance(Location::from(&key)).as_f64()),
                reason: EvictionObservationReason::from_axis(dom_axis),
                size_bytes: entry.size_bytes,
                age_secs,
                read_count: entry.read_count,
                client_read_count: entry.client_read_count,
                transit_read_count: entry.transit_read_count,
                local_subs: local.min(u16::MAX as usize) as u16,
                downstream_subs: downstream.min(u16::MAX as usize) as u16,
            };
            evicted.push(EvictedContract {
                key,
                write_generation: entry.write_generation,
                was_in_use,
                observation,
            });
        }
        evicted
    }

    /// Pre-check whether a passive transit [`AdmissionPolicy::Offer`] for
    /// `(key, size_bytes)` should be admitted under the unified 6-axis solver
    /// without displacing any subscribed incumbent or equal-or-higher-value
    /// Tier 0 incumbent (#4735, #6636). `code_bytes` is the size of its code, which
    /// counts only if no hosted contract uses the same.
    ///
    /// Uses an O(1) single-item ceiling guard and an O(1) aggregate slack fast
    /// path, so with slack on every axis nothing is scanned or allocated (that
    /// path counts all contracts towards the Tier-0 count bound).
    /// Without slack, at most [`OFFER_SCAN_PER_SEC`] goes into evaluating offers,
    /// and those beyond it are declined: they are optional copies.
    pub fn would_admit_offer<G>(
        &self,
        key: &ContractKey,
        size_bytes: u64,
        code_bytes: u64,
        own_location: Option<Location>,
        subscriber_counts: &G,
    ) -> bool
    where
        G: Fn(&ContractKey) -> (usize, usize),
    {
        let new_code = self.new_code_bytes(key.code_hash(), code_bytes);
        if let Some(verdict) = self.offer_verdict_without_ranking(key, size_bytes, new_code) {
            return verdict;
        }
        let now = self.time_source.now();
        let question = OfferQuestion {
            key: *key,
            size_bytes,
            contracts: self.contracts.len(),
            access_seq: self.access_seq,
            capacities: self.capacities_vec(),
        };
        {
            let mut scans = self.offer_scans.lock();
            if let Some(admitted) = scans.repeated(&question, now) {
                return admitted;
            }
            if !scans.try_take(self.contracts.len(), now) {
                return false;
            }
        }
        let admitted = self.rank_offer(key, size_bytes, new_code, own_location, subscriber_counts);
        self.offer_scans.lock().last = Some((question, now, admitted));
        admitted
    }

    /// [`Self::would_admit_offer`] for an offer whose state is stored already.
    /// Its evaluation is not limited (again), which would waste that work.
    fn still_admits_offer<G>(
        &self,
        key: &ContractKey,
        size_bytes: u64,
        own_location: Option<Location>,
        subscriber_counts: &G,
    ) -> bool
    where
        G: Fn(&ContractKey) -> (usize, usize),
    {
        let new_code = self.new_code_bytes(key.code_hash(), 0);
        self.offer_verdict_without_ranking(key, size_bytes, new_code)
            .unwrap_or_else(|| {
                self.rank_offer(key, size_bytes, new_code, own_location, subscriber_counts)
            })
    }

    fn offer_costs(&self, key: &ContractKey, size_bytes: u64, now: Instant) -> ResourceVec {
        let (prev_cpu, prev_bw, prev_msgs) = self.post_eviction_costs.lookup_decayed(key.id(), now);
        sanitize_resource_vec([
            size_bytes as f64,
            HOSTED_ENTRY_BYTES as f64,
            prev_cpu,
            prev_bw,
            prev_msgs,
            1.0,
        ])
    }

    /// The verdict on an offer if O(1) checks settle it: hosted already, too
    /// large, or within slack.
    fn offer_verdict_without_ranking(
        &self,
        key: &ContractKey,
        size_bytes: u64,
        new_code: u64,
    ) -> Option<bool> {
        if self.contracts.contains_key(key) {
            return Some(true);
        }
        let capacities = self.capacities_vec();
        if size_bytes > self.state_cap_bytes {
            return Some(false);
        }
        let mut cand_costs = self.offer_costs(key, size_bytes, self.time_source.now());
        cand_costs[ResourceAxis::DiskBytes.index()] += new_code as f64;

        // O(1) §5.4 single-item feasibility guard.
        for (&cap, &cost) in capacities.iter().zip(&cand_costs) {
            if cap.is_finite() && cap >= 0.0 && cost > cap {
                return Some(false);
            }
        }

        // O(1) slack fast path: if aggregate usage + candidate fits on all hard
        // axes (using `self.contracts.len()` as a conservative upper bound on
        // Tier-0 count) and every soft axis where `candidate` has positive cost,
        // admit immediately without allocating or scanning the hosted set.
        let disk_ok = !capacities[0].is_finite()
            || capacities[0] < 0.0
            || (self.current_bytes as f64 + self.charged_code_bytes() as f64 + cand_costs[0])
                <= capacities[0];
        let state_ok = self.current_bytes.saturating_add(size_bytes) <= self.state_cap_bytes;
        let mem_ok = !capacities[1].is_finite()
            || capacities[1] < 0.0
            || (self.resident_overhead_bytes() as f64 + cand_costs[1]) <= capacities[1];
        let soft_ok = (0..3).all(|i| {
            let c = cand_costs[i + 2];
            let cap = capacities[i + 2];
            c <= 0.0 || !cap.is_finite() || cap < 0.0 || (self.tracked_cost_totals[i] + c) <= cap
        });
        let tier0_count_ok = !capacities[ResourceAxis::Tier0ContractCount.index()].is_finite()
            || capacities[ResourceAxis::Tier0ContractCount.index()] < 0.0
            || (self.contracts.len() as f64 + cand_costs[ResourceAxis::Tier0ContractCount.index()])
                <= capacities[ResourceAxis::Tier0ContractCount.index()];
        if disk_ok && state_ok && mem_ok && soft_ok && tier0_count_ok {
            return Some(true);
        }
        None
    }

    fn rank_offer<G>(
        &self,
        key: &ContractKey,
        size_bytes: u64,
        new_code: u64,
        own_location: Option<Location>,
        subscriber_counts: &G,
    ) -> bool
    where
        G: Fn(&ContractKey) -> (usize, usize),
    {
        let now = self.time_source.now();
        let mut capacities = self.capacities_vec();
        let cand_costs = self.offer_costs(key, size_bytes, now);
        let (mut incumbents, _) =
            self.build_decision_items(now, own_location, subscriber_counts, None, false);

        let dist = Self::ring_distance(own_location, key);
        let cold_lambda = ReadRateState::cold_start_rate_per_sec(&self.read_rate_priors);
        let benefit = cold_lambda * self.alt_retrievability.loss_weight(dist);
        let mut candidate = DecisionItem {
            key: *key,
            tier: SubscriptionTier::Unsubscribed,
            local_sub_count: 0,
            downstream_sub_count: 0,
            benefit,
            costs: cand_costs,
            code_bytes: 0.0,
            code_share: 0.0,
            protected: false,
            tiebreak_recency_seq: self.access_seq.saturating_add(1),
        };
        // `--max-hosting-storage` limits state alone, so judge without code first.
        let disk = ResourceAxis::DiskBytes.index();
        if self.current_bytes.saturating_add(size_bytes) > self.state_cap_bytes {
            capacities[disk] = self.state_cap_bytes as f64;
            if !evaluate_offer(&incumbents, &candidate, &capacities) {
                return false;
            }
            capacities[disk] = self.disk_ceiling_bytes as f64;
        }
        if self.charges_code {
            capacities[disk] = self.charge_code_to(&mut incumbents, None);
            candidate.code_bytes = new_code as f64;
            candidate.code_share = new_code as f64;
        }
        evaluate_offer(&incumbents, &candidate, &capacities)
    }

    /// Whether a not-yet-hosted contract of `size_bytes` fits under
    /// [`AdmissionPolicy::RemoteDemand`]: beside every subscribed contract, on
    /// the axes that could otherwise evict one. The other axes only ever shed
    /// unsubscribed contracts, so they never decline. `code_bytes` is the size of
    /// the contract's code, which needs room unless a contract that stays has it.
    pub fn would_admit_remote_demand<G>(
        &self,
        key: &ContractKey,
        size_bytes: u64,
        code_bytes: u64,
        subscriber_counts: &G,
    ) -> bool
    where
        G: Fn(&ContractKey) -> (usize, usize),
    {
        let fits = |bytes: u64, code: u64, resident: u64| {
            let bytes = bytes.saturating_add(size_bytes);
            bytes <= self.state_cap_bytes
                && bytes.saturating_add(code) <= self.disk_ceiling_bytes
                && resident.saturating_add(HOSTED_ENTRY_BYTES)
                    <= self.resident_overhead_budget_bytes
        };
        let code = key.code_hash();
        let all_code = self
            .charged_code_bytes()
            .saturating_add(self.new_code_bytes(code, code_bytes));
        if fits(self.current_bytes, all_code, self.resident_overhead_bytes()) {
            return true;
        }
        let now = self.time_source.now();
        let (mut bytes, mut resident) = (0u64, 0u64);
        let mut kept_code: HashMap<CodeHash, u64> = HashMap::new();
        if self.charges_code {
            let size = match self.code.get(code) {
                Some(hosted) => hosted.bytes,
                None => self.new_code_bytes(code, code_bytes),
            };
            kept_code.insert(*code, size);
        }
        for (key, entry) in &self.contracts {
            if eviction_tier(&self.subscriber_holds, now, key, subscriber_counts(key))
                != SubscriptionTier::Unsubscribed
            {
                bytes = bytes.saturating_add(entry.size_bytes);
                if self.charges_code {
                    let code = key.code_hash();
                    kept_code.insert(*code, self.code.get(code).map_or(0, |c| c.bytes));
                }
                resident = resident
                    .saturating_add(HOSTED_ENTRY_BYTES)
                    .saturating_add(entry.interest_bytes);
            }
        }
        fits(bytes, kept_code.values().sum(), resident)
    }

    /// Test-only convenience wrapper with neutral cause and unconditional admission.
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
        self.record_access_with_cause(
            key,
            size_bytes,
            access_type,
            write_generation,
            HostingCause::Other,
            subscriber_counts,
        )
    }

    /// Record an access with explicit [`HostingCause`] under
    /// [`AdmissionPolicy::Unconditional`].
    pub fn record_access_with_cause<G>(
        &mut self,
        key: ContractKey,
        size_bytes: u64,
        access_type: AccessType,
        write_generation: u64,
        cause: HostingCause,
        subscriber_counts: G,
    ) -> RecordAccessResult
    where
        G: Fn(&ContractKey) -> (usize, usize),
    {
        let origin = DemandOrigin::from_cause_and_access(cause, access_type);
        self.record_access_with_policy(
            key,
            size_bytes,
            access_type,
            write_generation,
            cause,
            origin,
            AdmissionPolicy::Unconditional,
            None,
            subscriber_counts,
        )
    }

    /// Record a contract access with explicit [`HostingCause`], [`DemandOrigin`],
    /// [`AdmissionPolicy`], and optional `own_location` (#4735, #6636).
    #[allow(clippy::too_many_arguments)]
    pub fn record_access_with_policy<G>(
        &mut self,
        key: ContractKey,
        size_bytes: u64,
        access_type: AccessType,
        write_generation: u64,
        cause: HostingCause,
        origin: DemandOrigin,
        policy: AdmissionPolicy,
        own_location: Option<Location>,
        subscriber_counts: G,
    ) -> RecordAccessResult
    where
        G: Fn(&ContractKey) -> (usize, usize),
    {
        let now = self.time_source.now();
        let seq = self.next_seq();
        let is_read = matches!(access_type, AccessType::Get | AccessType::Subscribe)
            && !matches!(
                origin,
                DemandOrigin::RepairSubOp | DemandOrigin::RemoteSubOp
            );
        let resets_recency = origin.is_genuine_access(access_type);
        let is_client_read = origin.is_client_read();
        let is_transit_read = origin.is_transit_read();

        if let Some(existing) = self.contracts.get_mut(&key) {
            if existing.size_bytes != size_bytes {
                self.current_bytes = self
                    .current_bytes
                    .saturating_add(size_bytes)
                    .saturating_sub(existing.size_bytes);
                existing.size_bytes = size_bytes;
            }
            let is_subscribed_now =
                eviction_tier(&self.subscriber_holds, now, &key, subscriber_counts(&key))
                    != SubscriptionTier::Unsubscribed;
            let dt = now.saturating_duration_since(existing.read_rate_updated_at);
            let rate_transit_read = if let DemandOrigin::TransitGetFrom(source) = origin {
                existing.recent_transit_sources.count(source, now)
            } else {
                is_transit_read
            };
            existing
                .read_rate
                .observe(dt, is_client_read, rate_transit_read);
            existing.read_rate_updated_at = now;
            existing.advance_tier0_rate(now, is_subscribed_now, is_client_read, rate_transit_read);
            existing.last_accessed = now;
            existing.persisted_idle_overflow = Duration::ZERO;
            existing.last_persisted_access = Some(now);
            existing.access_type = access_type;
            existing.write_generation = write_generation;

            if resets_recency {
                existing.recency_seq = seq;
                existing.last_genuine_access = Some(now);
            }
            if is_read {
                existing.read_count = existing.read_count.saturating_add(1);
                existing.abandoned_at = None;
            }
            if is_client_read {
                existing.client_read_count = existing.client_read_count.saturating_add(1);
                existing.last_client_read = Some(now);
            } else if is_transit_read {
                existing.transit_read_count = existing.transit_read_count.saturating_add(1);
                existing.last_transit_read = Some(now);
            }

            RecordAccessResult {
                admitted: true,
                is_new: false,
                evicted: Vec::new(),
                evicted_in_use: Vec::new(),
                evicted_in_use_teardown: Vec::new(),
                eviction_observations: Vec::new(),
            }
        } else {
            let admitted = match policy {
                AdmissionPolicy::Unconditional => true,
                AdmissionPolicy::RemoteDemand => {
                    self.would_admit_remote_demand(&key, size_bytes, 0, &subscriber_counts)
                }
                AdmissionPolicy::Offer => {
                    self.still_admits_offer(&key, size_bytes, own_location, &subscriber_counts)
                }
            };
            if !admitted {
                return RecordAccessResult {
                    admitted: false,
                    is_new: false,
                    evicted: Vec::new(),
                    evicted_in_use: Vec::new(),
                    evicted_in_use_teardown: Vec::new(),
                    eviction_observations: Vec::new(),
                };
            }

            // Preserve decayed remembered ongoing costs from PostEvictionCostHistory
            // so `run_unified_eviction` sees the same resource vector that
            // `would_admit_offer` priced and enforces any needed displacement
            // immediately instead of waiting for the next 60s sweep.
            let (prev_cpu, prev_bw, prev_msgs) =
                self.post_eviction_costs.lookup_decayed(key.id(), now);
            let initial_cost_rates = [prev_cpu, prev_bw, prev_msgs];

            let is_subscribed_new =
                eviction_tier(&self.subscriber_holds, now, &key, subscriber_counts(&key))
                    != SubscriptionTier::Unsubscribed;
            let mut read_rate = ReadRateState::new();
            read_rate.observe(Duration::ZERO, is_client_read, is_transit_read);
            let mut recent_transit_sources = RecentTransitSources::default();
            if let DemandOrigin::TransitGetFrom(source) = origin {
                recent_transit_sources.count(source, now);
            }
            let contract = HostedContract {
                size_bytes,
                interest_bytes: 0,
                last_cost_rates: initial_cost_rates,
                read_rate,
                tier0_post_admission_rate: ReadRateState::new(),
                read_rate_updated_at: now,
                tier0_rate_updated_at: now,
                tier0_was_subscribed: is_subscribed_new,
                last_accessed: now,
                recency_seq: if resets_recency { seq } else { 0 },
                last_genuine_access: resets_recency.then_some(now),
                read_count: if is_read { 1 } else { 0 },
                client_read_count: if is_client_read { 1 } else { 0 },
                transit_read_count: if is_transit_read { 1 } else { 0 },
                recent_transit_sources,
                last_client_read: is_client_read.then_some(now),
                last_transit_read: is_transit_read.then_some(now),
                inserted_at: now,
                seeded_this_run: true,
                access_type,
                local_client_access: false,
                local_client_last_access: None,
                write_generation,
                abandoned_at: None,
                persisted_idle_overflow: Duration::ZERO,
                last_persisted_access: Some(now),
            };
            self.contracts.insert(key, contract);
            self.add_code_user(*key.code_hash());
            self.post_eviction_costs.remove(key.id());
            self.current_bytes = self.current_bytes.saturating_add(size_bytes);
            for (tot, &rate) in self.tracked_cost_totals.iter_mut().zip(&initial_cost_rates) {
                *tot += rate.max(0.0);
            }
            self.note_hosting_begin(cause);

            let allow_evict_subscribed = matches!(policy, AdmissionPolicy::Unconditional);
            let evicted = self.run_unified_eviction(
                &subscriber_counts,
                own_location,
                Some(&key),
                allow_evict_subscribed,
            );

            let (local_subs, downstream_subs) = subscriber_counts(&key);
            emit_admission_event(
                &key,
                cause,
                origin,
                policy,
                size_bytes,
                initial_cost_rates[2],
                local_subs,
                downstream_subs,
                evicted.len(),
            );

            let evicted_in_use: Vec<ContractKey> = evicted
                .iter()
                .filter(|e| e.was_in_use)
                .map(|e| e.key)
                .collect();
            let eviction_observations: Vec<EvictionObservation> =
                evicted.iter().map(|e| e.observation).collect();
            let evicted = evicted
                .into_iter()
                .map(|e| (e.key, e.write_generation))
                .collect();

            RecordAccessResult {
                admitted: true,
                is_new: true,
                evicted,
                evicted_in_use,
                evicted_in_use_teardown: Vec::new(),
                eviction_observations,
            }
        }
    }

    /// Periodic unified hosting sweep: refreshes neighbour summary bytes,
    /// ingests per-contract ongoing cost rates from the topology meter,
    /// updates empirical-Bayes read-rate priors via online MoM, prunes stale
    /// post-eviction cost history, and runs the single unified 6-axis solver.
    pub fn sweep_unified<G>(
        &mut self,
        subscriber_counts: G,
        cost_snapshot: &ContractCostSnapshot,
        own_location: Option<Location>,
    ) -> Vec<EvictedContract>
    where
        G: Fn(&ContractKey) -> (usize, usize),
    {
        self.refresh_interest_bytes();
        let now = self.time_source.now();

        self.last_cost_usage = [
            cost_snapshot.total_cpu_us_per_sec.max(0.0),
            cost_snapshot.total_fanout_bw_bytes_per_sec.max(0.0),
            cost_snapshot.total_update_msgs_per_sec.max(0.0),
        ];

        let mut exact_cost_totals = [0.0; 3];
        for (key, entry) in self.contracts.iter_mut() {
            let rates = cost_snapshot.rates_for(key.id());
            entry.last_cost_rates = rates;
            for (tot, &r) in exact_cost_totals.iter_mut().zip(&rates) {
                *tot += r;
            }
        }
        self.tracked_cost_totals = exact_cost_totals;

        // Fit empirical-Bayes priors only across Tier-0 (unsubscribed) contracts
        // using post-admission reads: subscribed contracts are pinned and carry
        // subscriber-driven traffic, while initial admission reads at t=0 would
        // otherwise drive cold_lambda ~= 1 / mean_age and cause 1-for-1 Tier-0 churn.
        // Advance every entry's Tier-0 post-admission rate to `now` according to
        // the tier it occupied since `tier0_rate_updated_at`, then fit MoM priors
        // over currently Tier-0 entries only.
        self.read_rate_priors =
            ReadRatePriors::fit_online_mom(self.contracts.iter_mut().filter_map(|(key, e)| {
                let is_subscribed_now =
                    eviction_tier(&self.subscriber_holds, now, key, subscriber_counts(key))
                        != SubscriptionTier::Unsubscribed;
                e.advance_tier0_rate(now, is_subscribed_now, false, false);
                (!is_subscribed_now).then_some((
                    e.tier0_post_admission_rate.discounted_client_reads,
                    e.tier0_post_admission_rate.discounted_transit_reads,
                    e.tier0_post_admission_rate.discounted_exposure_secs,
                ))
            }));

        self.post_eviction_costs
            .prune_older_than(now, Duration::from_secs(30 * 24 * 3600));

        self.run_unified_eviction(&subscriber_counts, own_location, None, true)
    }

    /// Mark a contract as accessed by a local client (HTTP/WebSocket).
    pub fn mark_local_client_access(&mut self, key: &ContractKey) {
        if let Some(existing) = self.contracts.get_mut(key) {
            let now = self.time_source.now();
            existing.local_client_access = true;
            existing.local_client_last_access = Some(now);
            existing.last_accessed = now;
            existing.persisted_idle_overflow = Duration::ZERO;
        }
    }

    /// Look up the full [`ContractKey`] for a hosted `instance_id`.
    pub(crate) fn find_key_by_instance_id(
        &self,
        instance_id: &ContractInstanceId,
    ) -> Option<ContractKey> {
        self.contracts
            .keys()
            .find(|k| k.id() == instance_id)
            .copied()
    }

    /// Clear any abandonment marker when a contract re-enters active subscription.
    pub(crate) fn clear_abandonment(&mut self, key: &ContractKey) {
        let now = self.time_source.now();
        if let Some(existing) = self.contracts.get_mut(key) {
            existing.advance_tier0_rate(now, true, false, false);
            existing.abandoned_at = None;
            existing.persisted_idle_overflow = Duration::ZERO;
        }
    }

    /// Clear abandonment state for the hosted contract matching `instance_id`.
    pub(crate) fn clear_abandonment_by_instance_id(&mut self, instance_id: &ContractInstanceId) {
        if let Some(key) = self.find_key_by_instance_id(instance_id) {
            self.clear_abandonment(&key);
        }
    }

    /// Return `true` (and advance `last_persisted_access`) when `key` is hosted
    /// and due for a debounced `last_access_ms` metadata flush.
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

    /// Check if a contract was accessed by a local client within `max_age`.
    pub fn has_recent_local_client_access(&self, key: &ContractKey, max_age: Duration) -> bool {
        let now = self.time_source.now();
        self.contracts
            .get(key)
            .and_then(|c| c.local_client_last_access)
            .map(|t| now.saturating_duration_since(t) < max_age)
            .unwrap_or(false)
    }

    /// Touch a contract when served to a local client from local hosted state.
    #[cfg(test)]
    pub fn touch(&mut self, key: &ContractKey) {
        let was_sub = self
            .contracts
            .get(key)
            .is_some_and(|e| e.tier0_was_subscribed);
        self.touch_with_tier(key, || (0, usize::from(was_sub)));
    }

    /// Touch a contract when served to a local client, reading its
    /// `(local, downstream)` counts under the hosting cache lock and advancing
    /// Tier-0 post-admission rate stats.
    pub(crate) fn touch_with_tier(
        &mut self,
        key: &ContractKey,
        subscriber_counts: impl FnOnce() -> (usize, usize),
    ) {
        let seq = self.next_seq();
        let now = self.time_source.now();
        if let Some(existing) = self.contracts.get_mut(key) {
            let is_subscribed_now =
                eviction_tier(&self.subscriber_holds, now, key, subscriber_counts())
                    != SubscriptionTier::Unsubscribed;
            let dt = now.saturating_duration_since(existing.read_rate_updated_at);
            existing.read_rate.observe(dt, true, false);
            existing.read_rate_updated_at = now;
            existing.advance_tier0_rate(now, is_subscribed_now, true, false);
            existing.last_accessed = now;
            existing.persisted_idle_overflow = Duration::ZERO;
            existing.recency_seq = seq;
            existing.last_genuine_access = Some(now);
            existing.read_count = existing.read_count.saturating_add(1);
            existing.client_read_count = existing.client_read_count.saturating_add(1);
            existing.last_client_read = Some(now);
            existing.abandoned_at = None;
        }
    }

    /// Mark `key` as abandoned when its last subscriber leaves and reset its
    /// recency tiebreak sequence without fabricating a fake `last_genuine_access`.
    pub fn record_abandonment(&mut self, key: &ContractKey) {
        let now = self.time_source.now();
        let needs_abandon = {
            let Some(existing) = self.contracts.get_mut(key) else {
                return;
            };
            existing.advance_tier0_rate(now, false, false, false);
            existing.abandoned_at.is_none()
        };
        if !needs_abandon {
            return;
        }
        let seq = self.next_seq();
        if let Some(existing) = self.contracts.get_mut(key) {
            existing.abandoned_at = Some(now);
            existing.persisted_idle_overflow = Duration::ZERO;
            existing.recency_seq = seq;
        }
    }

    /// Update the cached `write_generation` snapshot for `key`.
    pub fn refresh_entry_generation(&mut self, key: &ContractKey, new_gen: u64) {
        if let Some(existing) = self.contracts.get_mut(key) {
            existing.write_generation = new_gen;
        }
    }

    /// Update the cached `size_bytes` for `key` (byte accounting only).
    pub fn refresh_entry_size(&mut self, key: &ContractKey, size_bytes: u64) {
        if let Some(existing) = self.contracts.get_mut(key) {
            if existing.size_bytes != size_bytes {
                self.current_bytes = self
                    .current_bytes
                    .saturating_add(size_bytes)
                    .saturating_sub(existing.size_bytes);
                existing.size_bytes = size_bytes;
            }
        }
    }

    /// Test-only: drop `key`'s cache entry alone, as an eviction does before the
    /// contract's disk storage is reclaimed.
    #[cfg(test)]
    pub(crate) fn remove_entry_for_test(&mut self, key: &ContractKey) {
        if let Some((key, entry)) = self.contracts.remove_entry(key) {
            self.remove_code_user(*key.code_hash());
            self.current_bytes = self.current_bytes.saturating_sub(entry.size_bytes);
        }
    }

    /// Check if a contract is hosted.
    pub fn contains(&self, key: &ContractKey) -> bool {
        self.contracts.contains_key(key)
    }

    /// Get metadata about a hosted contract.
    #[allow(dead_code)]
    pub fn get(&self, key: &ContractKey) -> Option<&HostedContract> {
        self.contracts.get(key)
    }

    /// Get the current number of hosted contracts.
    pub fn len(&self) -> usize {
        self.contracts.len()
    }

    /// Check if the cache is empty.
    #[allow(dead_code)]
    pub fn is_empty(&self) -> bool {
        self.contracts.is_empty()
    }

    /// Get the current state bytes used.
    #[allow(dead_code)]
    pub fn current_bytes(&self) -> u64 {
        self.current_bytes
    }

    /// The most state and parameters may take up beside the hosted code.
    pub fn budget_bytes(&self) -> u64 {
        self.disk_ceiling_bytes
            .saturating_sub(self.charged_code_bytes())
            .min(self.state_cap_bytes)
    }

    /// Test-only setter for the state budget without immediate eviction.
    #[cfg(test)]
    pub fn set_budget_for_test(&mut self, budget_bytes: u64) {
        self.disk_ceiling_bytes = budget_bytes;
    }

    /// Overwrite the budget while no disk measurement sizes it (the startup hold).
    pub(crate) fn set_budget_bytes(&mut self, budget_bytes: u64) {
        self.disk_ceiling_bytes = budget_bytes;
    }

    /// Install the ceilings for everything hosted, code included, and for state
    /// alone (called by `recompute_effective_budget`).
    pub(crate) fn set_disk_ceilings(&mut self, with_code: u64, state_cap: u64) {
        self.disk_ceiling_bytes = with_code;
        self.state_cap_bytes = state_cap;
        self.charges_code = true;
    }

    /// Currently installed Tier-0 (unsubscribed) hosted-contract count ceiling.
    pub(crate) fn tier0_count_cap(&self) -> u64 {
        self.tier0_count_cap
    }

    /// Overwrite the installed Tier-0 (unsubscribed) hosted-contract count ceiling.
    pub(crate) fn set_tier0_count_cap(&mut self, cap: u64) {
        self.tier0_count_cap = cap;
    }

    /// Exact count of currently hosted Tier-0 (unsubscribed) contracts.
    pub(crate) fn count_tier0<G>(&self, subscriber_counts: G) -> u64
    where
        G: Fn(&ContractKey) -> (usize, usize),
    {
        let now = self.time_source.now();
        self.contracts
            .keys()
            .filter(|k| {
                eviction_tier(&self.subscriber_holds, now, k, subscriber_counts(k))
                    == SubscriptionTier::Unsubscribed
            })
            .count() as u64
    }

    /// Get the resident-overhead memory budget in bytes.
    #[allow(dead_code)]
    pub fn resident_overhead_budget_bytes(&self) -> u64 {
        self.resident_overhead_budget_bytes
    }

    /// Overwrite the resident-overhead memory budget.
    pub(crate) fn set_resident_overhead_budget_bytes(&mut self, budget_bytes: u64) {
        self.resident_overhead_budget_bytes = budget_bytes;
    }

    /// Counted resident-overhead memory held by hosted contracts in RAM.
    pub(crate) fn resident_overhead_bytes(&self) -> u64 {
        (self.contracts.len() as u64)
            .saturating_mul(HOSTED_ENTRY_BYTES)
            .saturating_add(self.interest_bytes_total)
    }

    /// Install the per-contract neighbour-summary bytes provider.
    pub(crate) fn set_interest_bytes_provider(&mut self, provider: InterestBytesProvider) {
        self.interest_bytes_provider = Some(provider);
    }

    /// Refresh every hosted entry's neighbour summary bytes from the provider.
    pub(crate) fn refresh_interest_bytes(&mut self) {
        let mut total = 0u64;
        for (key, entry) in self.contracts.iter_mut() {
            entry.interest_bytes = self.interest_bytes_provider.as_ref().map_or(0, |f| f(key));
            total = total.saturating_add(entry.interest_bytes);
        }
        self.interest_bytes_total = total;
    }

    /// Snapshot aggregate resource gauges under a single read.
    pub fn stats(&self) -> HostingCacheStats {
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
            budget_bytes: self.budget_bytes(),
            current_bytes: self.current_bytes,
            contract_count: self.contracts.len() as u64,
            budget_evictions_total: self.budget_evictions_total,
            subscribed_evictions_total: self.subscribed_evictions_total,
            tier0_count_cap: self.tier0_count_cap,
            tier0_count_evictions_total: self.evictions_by_axis
                [ResourceAxis::Tier0ContractCount.index()],
            evictions_tier0_total: self.evictions_by_tier[SubscriptionTier::Unsubscribed.index()],
            evictions_tier1_total: self.evictions_by_tier
                [SubscriptionTier::DownstreamSubscribed.index()],
            evictions_tier2_total: self.evictions_by_tier
                [SubscriptionTier::LocalSubscribed.index()],
            evictions_by_axis: self.evictions_by_axis,
            eviction_victim_counts: self.eviction_victim_counts,
            eviction_victim_bytes: self.eviction_victim_bytes,
            evictions_of_recently_read_total: self.evictions_of_recently_read_total,
            evicted_unread_total: self.evicted_unread_total,
            evicted_unread_age_secs_sum: self.evicted_unread_age_secs_sum,
            resident_overhead_budget_bytes: self.resident_overhead_budget_bytes,
            resident_overhead_bytes: self.resident_overhead_bytes(),
        }
    }

    /// Current hosted rows for fixed-cardinality hosting-cost telemetry.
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

    /// Current hosted rows for the fixed-cardinality hosting-REASON telemetry.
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

    /// Per-contract rows for the local dashboard ordered ascending by unified
    /// net score `B_i - sum_r p_r * effective_cost(r, i)` (with `recency_seq`
    /// and key-bytes tiebreaks) so the front row matches the unified decision's
    /// next victim within the unsubscribed tier.
    pub(crate) fn eviction_ordered_scores<F>(
        &self,
        own_location: Option<Location>,
        is_subscribed: F,
    ) -> Vec<HostingContractScore>
    where
        F: Fn(&ContractKey) -> bool,
    {
        let now = self.time_source.now();
        // Contracts per code and tier: the strongest tier shares it, as in
        // `decision::share_code`.
        let mut code_users: HashMap<CodeHash, [u64; 2]> = HashMap::new();
        for key in self.contracts.keys() {
            code_users.entry(*key.code_hash()).or_default()[usize::from(is_subscribed(key))] += 1;
        }
        let code_share = |key: &ContractKey, subscribed: bool| {
            let bytes = self.code.get(key.code_hash()).map_or(0, |c| c.bytes);
            match code_users.get(key.code_hash()) {
                Some(&[_, users]) if self.charges_code && subscribed && users > 0 => bytes / users,
                Some(&[users, 0]) if self.charges_code && users > 0 => bytes / users,
                _ => 0,
            }
        };
        let mut rows: Vec<HostingContractScore> = self
            .contracts
            .iter()
            .map(|(k, v)| {
                let dt = now.saturating_duration_since(v.read_rate_updated_at);
                let lambda = v
                    .read_rate
                    .expected_read_rate_per_sec(dt, &self.read_rate_priors);
                let dist = Self::ring_distance(own_location, k);
                let benefit = lambda * self.alt_retrievability.loss_weight(dist);
                let resident_bytes = HOSTED_ENTRY_BYTES.saturating_add(v.interest_bytes);
                let subscribed = is_subscribed(k);
                let tier0_count_cost = if subscribed { 0.0 } else { 1.0 };
                let costs = sanitize_resource_vec([
                    v.size_bytes.saturating_add(code_share(k, subscribed)) as f64,
                    resident_bytes as f64,
                    v.last_cost_rates[0],
                    v.last_cost_rates[1],
                    v.last_cost_rates[2],
                    tier0_count_cost,
                ]);
                let net_score = item_net_score(benefit, &costs, &self.last_shadow_prices);
                HostingContractScore {
                    key: *k,
                    size_bytes: v.size_bytes,
                    read_count: v.read_count,
                    recency_seq: v.recency_seq,
                    net_score,
                }
            })
            .collect();
        rows.sort_by(|a, b| {
            a.net_score
                .total_cmp(&b.net_score)
                .then_with(|| a.recency_seq.cmp(&b.recency_seq))
                .then_with(|| a.key.as_bytes().cmp(b.key.as_bytes()))
        });
        rows
    }

    /// Iterate over all hosted contract keys.
    pub fn iter(&self) -> impl Iterator<Item = ContractKey> + '_ {
        self.contracts.keys().cloned()
    }

    /// Load a contract entry from persisted metadata during startup without evicting.
    pub fn load_persisted_entry(
        &mut self,
        key: ContractKey,
        size_bytes: u64,
        access_type: AccessType,
        last_access_age: Duration,
        local_client_access: bool,
    ) {
        if self.contracts.contains_key(&key) {
            return;
        }

        let now = self.time_source.now();
        let (last_accessed, persisted_idle_overflow) = match now.checked_sub(last_access_age) {
            Some(ts) => (ts, Duration::ZERO),
            None => (now, last_access_age),
        };
        let local_client_last_access = if local_client_access { Some(now) } else { None };
        let restored_reads = if matches!(access_type, AccessType::Get) {
            1
        } else {
            0
        };

        let restored_read_rate = ReadRateState::from_restored(restored_reads, last_access_age);
        let contract = HostedContract {
            size_bytes,
            interest_bytes: 0,
            last_cost_rates: [0.0; 3],
            read_rate: restored_read_rate,
            tier0_post_admission_rate: ReadRateState::new(),
            read_rate_updated_at: now,
            tier0_rate_updated_at: now,
            tier0_was_subscribed: false,
            last_accessed,
            recency_seq: 0,
            last_genuine_access: match access_type {
                AccessType::Get => Some(last_accessed),
                AccessType::Put | AccessType::Subscribe => None,
            },
            read_count: 0,
            client_read_count: 0,
            transit_read_count: 0,
            recent_transit_sources: RecentTransitSources::default(),
            last_client_read: None,
            last_transit_read: None,
            inserted_at: now,
            seeded_this_run: false,
            access_type,
            local_client_access,
            local_client_last_access,
            write_generation: 0,
            abandoned_at: None,
            persisted_idle_overflow,
            last_persisted_access: None,
        };

        self.contracts.insert(key, contract);
        self.add_code_user(*key.code_hash());
        self.post_eviction_costs.remove(key.id());
        self.current_bytes = self.current_bytes.saturating_add(size_bytes);
        self.note_hosting_begin(HostingCause::StartupRestore);
    }
}

#[cfg(test)]
mod tests {
    use super::super::request_source::TRANSIT_READ_WINDOW;
    use super::*;
    use crate::util::time_source::SharedMockTimeSource;
    use freenet_stdlib::prelude::{CodeHash, ContractInstanceId};

    const MIB: u64 = 1024 * 1024;
    const GIB: u64 = 1024 * 1024 * 1024;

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
    /// Without slack every offer ranks all hosted contracts, so offers beyond
    /// the scan allowance are declined unranked, until time restores it.
    #[test]
    fn offers_beyond_the_scan_allowance_are_declined_until_it_recovers() {
        const HOSTED: u32 = 4096;
        let (mut cache, time) = make_cache(u64::from(HOSTED) * 10);
        for i in 0..HOSTED {
            let mut id = [0xEE; 32];
            id[..4].copy_from_slice(&i.to_be_bytes());
            let key = ContractKey::from_id_and_code(ContractInstanceId::new(id), CodeHash::new(id));
            let long_idle = Duration::from_secs(400 * 24 * 3600);
            cache.load_persisted_entry(key, 10, AccessType::Get, long_idle, false);
        }
        let admitted = |cache: &HostingCache<_>, tries: usize| {
            // Different contracts, so that no offer repeats the one before.
            (0..tries as u8)
                .filter(|i| cache.would_admit_offer(&make_key(*i), 10, 0, None, &|_| (0, 0)))
                .count()
        };
        let burst = (OfferScanAllowance::CAPACITY / f64::from(HOSTED)) as usize;
        assert_eq!(admitted(&cache, burst + 5), burst);
        time.advance_time(Duration::from_secs(1));
        let per_second = (OFFER_SCAN_PER_SEC / f64::from(HOSTED)) as usize;
        assert_eq!(admitted(&cache, per_second + 5), per_second);
    }

    /// A node that holds as many unsubscribed contracts as it may, with room to
    /// spare otherwise, must not visit them all for offers beyond the allowance.
    #[test]
    fn offers_beyond_the_scan_allowance_scan_nothing_at_the_count_limit() {
        const HOSTED: u32 = 4096;
        let (mut cache, _time) = make_cache(1 << 30);
        for i in 0..HOSTED {
            let mut id = [0xEE; 32];
            id[..4].copy_from_slice(&i.to_be_bytes());
            let key = ContractKey::from_id_and_code(ContractInstanceId::new(id), CodeHash::new(id));
            cache.load_persisted_entry(key, 10, AccessType::Get, Duration::ZERO, false);
        }
        cache.tier0_count_cap = u64::from(HOSTED);
        let visited = std::cell::Cell::new(0);
        let offer = |seed: u8| {
            visited.set(0);
            cache.would_admit_offer(&make_key(seed), 10, 0, None, &|_| {
                visited.set(visited.get() + 1);
                (0, 0)
            });
            visited.get()
        };
        let burst = (OfferScanAllowance::CAPACITY / f64::from(HOSTED)) as u8;
        assert!((0..burst).all(|seed| offer(seed) > 0), "control");
        assert!((burst..burst + 5).all(|seed| offer(seed) == 0));
    }

    /// A stored offer is checked again when it is recorded. That must not need
    /// allowance, or offers arriving faster than it recovers would be stored and
    /// then dropped. Nor must asking twice about the same offer.
    #[test]
    fn an_offer_uses_the_scan_allowance_once() {
        const HOSTED: u32 = 4096;
        let (mut cache, _time) = make_cache(u64::from(HOSTED) * 10);
        for i in 0..HOSTED {
            let mut id = [0xEE; 32];
            id[..4].copy_from_slice(&i.to_be_bytes());
            let key = ContractKey::from_id_and_code(ContractInstanceId::new(id), CodeHash::new(id));
            let long_idle = Duration::from_secs(400 * 24 * 3600);
            cache.load_persisted_entry(key, 10, AccessType::Get, long_idle, false);
        }
        let burst = (OfferScanAllowance::CAPACITY / f64::from(HOSTED)) as usize;
        let mut admitted = 0;
        for i in 0..=burst as u8 {
            let mut id = [0xAA; 32];
            id[0] = i;
            let offer =
                ContractKey::from_id_and_code(ContractInstanceId::new(id), CodeHash::new(id));
            if !cache.would_admit_offer(&offer, 10, 0, None, &|_| (0, 0)) {
                continue;
            }
            assert!(cache.would_admit_offer(&offer, 10, 0, None, &|_| (0, 0)));
            let recorded = cache.record_access_with_policy(
                offer,
                10,
                AccessType::Get,
                1,
                HostingCause::TransitGet,
                DemandOrigin::TransitGet,
                AdmissionPolicy::Offer,
                None,
                |_| (0, 0),
            );
            assert!(recorded.admitted, "offer {i} was stored for nothing");
            admitted += 1;
        }
        assert_eq!(admitted, burst);
    }

    fn begins(cache: &HostingCache<SharedMockTimeSource>, cause: HostingCause) -> u64 {
        cache.stats().hosting_begins[cause.index()]
    }

    fn production_source() -> &'static str {
        const FULL: &str = include_str!("cache.rs");
        let cutoff = FULL
            .find("\n#[cfg(test)]\nmod tests {")
            .expect("file must end with a `#[cfg(test)] mod tests` block");
        &FULL[..cutoff]
    }

    #[test]
    fn hosting_cause_all_is_in_discriminant_order() {
        for (i, cause) in HostingCause::ALL.iter().enumerate() {
            assert_eq!(cause.index(), i);
        }
        assert_eq!(HostingCause::COUNT, HostingCause::ALL.len());
    }

    #[test]
    fn every_hosting_insert_site_records_its_cause() {
        let src = production_source();
        let inserts = src.matches("self.contracts.insert(").count();
        let begins = src.matches("self.note_hosting_begin(").count();
        assert_eq!(
            inserts, begins,
            "every `self.contracts.insert(` must pair with `self.note_hosting_begin(`"
        );
        assert_eq!(inserts, 2);
    }

    #[test]
    fn hosting_begin_counts_the_insert_only_and_by_cause() {
        let (mut cache, _) = make_cache(10_000);
        let k1 = make_key(1);
        let k2 = make_key(2);

        cache.record_access_with_cause(
            k1,
            100,
            AccessType::Get,
            1,
            HostingCause::ClientGet,
            |_| (0, 0),
        );
        cache.record_access_with_cause(
            k1,
            100,
            AccessType::Get,
            1,
            HostingCause::TransitGet,
            |_| (0, 0),
        );
        cache.record_access_with_cause(
            k2,
            100,
            AccessType::Put,
            1,
            HostingCause::TransitPut,
            |_| (0, 0),
        );

        assert_eq!(begins(&cache, HostingCause::ClientGet), 1);
        assert_eq!(begins(&cache, HostingCause::TransitGet), 0);
        assert_eq!(begins(&cache, HostingCause::TransitPut), 1);
    }

    #[test]
    fn startup_restore_counted_once_per_contract_and_never_as_live_demand() {
        let (mut cache, _) = make_cache(10_000);
        let k1 = make_key(1);
        cache.load_persisted_entry(k1, 100, AccessType::Put, Duration::from_secs(60), false);
        cache.load_persisted_entry(k1, 100, AccessType::Put, Duration::from_secs(60), false);
        assert_eq!(begins(&cache, HostingCause::StartupRestore), 1);
        assert_eq!(begins(&cache, HostingCause::ClientPut), 0);
        assert!(!cache.get(&k1).unwrap().seeded_this_run);
    }

    #[test]
    fn zero_slack_eviction_never_evicts_even_after_long_idle() {
        let (mut cache, time) = make_cache(10_000);
        let k1 = make_key(1);
        let k2 = make_key(2);
        cache.record_access(k1, 100, AccessType::Put, 1, |_| (0, 0));
        cache.record_access(k2, 100, AccessType::Put, 1, |_| (0, 0));
        cache.record_abandonment(&k1);

        // Advance 30 days with ample headroom across all 6 axes: zero evictions.
        time.advance_time(Duration::from_secs(30 * 24 * 3600));
        let evicted = cache.sweep_unified(|_| (0, 0), &ContractCostSnapshot::default(), None);
        assert!(evicted.is_empty(), "zero slack eviction invariant");
        assert_eq!(cache.len(), 2);
        assert_eq!(
            cache.unified_diagnostics().shadow_prices,
            [0.0; RESOURCE_AXIS_COUNT]
        );
    }

    #[test]
    fn subscription_tier_ordering_protects_local_and_downstream_over_unsubscribed() {
        let (mut cache, _) = make_cache(1200);
        let local_key = make_key(1);
        let down_key = make_key(2);
        let unsub_key = make_key(3);

        // Give the unsubscribed contract many reads so its raw benefit is much higher.
        cache.record_access_with_cause(
            local_key,
            400,
            AccessType::Put,
            1,
            HostingCause::ClientPut,
            |k| if *k == local_key { (1, 0) } else { (0, 0) },
        );
        cache.record_access_with_cause(
            down_key,
            400,
            AccessType::Put,
            1,
            HostingCause::TransitPut,
            |k| {
                if *k == local_key {
                    (1, 0)
                } else if *k == down_key {
                    (0, 1)
                } else {
                    (0, 0)
                }
            },
        );
        cache.record_access_with_cause(
            unsub_key,
            400,
            AccessType::Get,
            1,
            HostingCause::ClientGet,
            |k| {
                if *k == local_key {
                    (1, 0)
                } else if *k == down_key {
                    (0, 1)
                } else {
                    (0, 0)
                }
            },
        );
        for _ in 0..10 {
            cache.touch(&unsub_key);
        }

        // Now tighten budget to 800 so one 400-byte contract must go on sweep.
        cache.set_budget_for_test(800);
        let evicted = cache.sweep_unified(
            |k| {
                if *k == local_key {
                    (1, 0)
                } else if *k == down_key {
                    (0, 1)
                } else {
                    (0, 0)
                }
            },
            &ContractCostSnapshot::default(),
            None,
        );
        assert_eq!(evicted.len(), 1);
        assert_eq!(
            evicted[0].key, unsub_key,
            "Tier 0 must be evicted before Tier 1/2"
        );
        assert!(cache.contains(&local_key));
        assert!(cache.contains(&down_key));
    }

    #[test]
    fn unified_solver_evicts_unread_before_frequently_read_under_disk_pressure() {
        let (mut cache, time) = make_cache(1000);
        let hot = make_key(1);
        let cold = make_key(2);

        cache.record_access_with_cause(
            hot,
            400,
            AccessType::Get,
            1,
            HostingCause::ClientGet,
            |_| (0, 0),
        );
        for _ in 0..5 {
            time.advance_time(Duration::from_secs(60));
            cache.touch(&hot);
        }
        cache.record_access_with_cause(
            cold,
            400,
            AccessType::Put,
            1,
            HostingCause::TransitPut,
            |_| (0, 0),
        );

        // Insert a third 400-byte contract (protected during insert): cold must go, hot survives.
        let fresh = make_key(3);
        let res = cache.record_access_with_cause(
            fresh,
            400,
            AccessType::Put,
            1,
            HostingCause::ClientPut,
            |_| (0, 0),
        );
        assert!(res.admitted);
        assert_eq!(res.evicted.len(), 1);
        assert_eq!(res.evicted[0].0, cold);
        assert!(cache.contains(&hot));
        assert!(cache.contains(&fresh));
    }

    /// `RemoteDemand` takes the place of an unsubscribed contract of any value,
    /// never of a subscribed one: with only subscribed contracts in the way it
    /// is declined and evicts nothing. `Unconditional` still evicts one.
    #[test]
    fn remote_demand_evicts_unsubscribed_contracts_but_never_a_subscribed_one() {
        let (mut cache, _) = make_cache(100);
        let (local, downstream, cold) = (make_key(1), make_key(2), make_key(3));
        let counts = |k: &ContractKey| {
            if *k == make_key(1) {
                (1, 0)
            } else if *k == make_key(2) {
                (0, 1)
            } else {
                (0, 0)
            }
        };
        for (key, size) in [(local, 40), (downstream, 40), (cold, 20)] {
            cache.record_access_with_cause(
                key,
                size,
                AccessType::Get,
                1,
                HostingCause::ClientGet,
                counts,
            );
        }
        let mut admit = |key, size, policy| {
            let res = cache.record_access_with_policy(
                key,
                size,
                AccessType::Get,
                1,
                HostingCause::SubOpGet,
                DemandOrigin::RemoteSubOp,
                policy,
                None,
                counts,
            );
            let evicted: Vec<_> = res.evicted.iter().map(|(k, _)| *k).collect();
            (res.admitted, evicted)
        };

        // Would need a subscribed contract's space.
        assert_eq!(
            admit(make_key(4), 21, AdmissionPolicy::RemoteDemand),
            (false, vec![])
        );
        // Fits in the unsubscribed contract's space, which a client has read.
        assert_eq!(
            admit(make_key(5), 20, AdmissionPolicy::RemoteDemand),
            (true, vec![cold])
        );
        let (admitted, evicted) = admit(make_key(6), 60, AdmissionPolicy::Unconditional);
        assert!(admitted);
        assert!(evicted.contains(&downstream), "{evicted:?}");
    }

    /// The same on the resident-memory axis, the other one that can evict a
    /// subscribed contract.
    #[test]
    fn remote_demand_keeps_subscribed_contracts_at_the_resident_memory_limit() {
        let (mut cache, _) = make_cache(100 * MIB);
        cache.set_resident_overhead_budget_bytes(2 * HOSTED_ENTRY_BYTES);
        let (subscribed, cold) = (make_key(1), make_key(2));
        let one_subscribed = |k: &ContractKey| (usize::from(*k == make_key(1)), 0);
        let both_subscribed = |_: &ContractKey| (1, 0);
        for key in [subscribed, cold] {
            cache.record_access(key, 10, AccessType::Get, 1, one_subscribed);
        }
        assert!(!cache.would_admit_remote_demand(&make_key(99), 10, 0, &both_subscribed));
        assert!(cache.would_admit_remote_demand(&make_key(99), 10, 0, &one_subscribed));
        let res = cache.record_access_with_policy(
            make_key(3),
            10,
            AccessType::Get,
            1,
            HostingCause::SubOpGet,
            DemandOrigin::RemoteSubOp,
            AdmissionPolicy::RemoteDemand,
            None,
            one_subscribed,
        );
        assert!(res.admitted);
        assert_eq!(
            res.evicted.iter().map(|(k, _)| *k).collect::<Vec<_>>(),
            vec![cold]
        );
    }

    #[test]
    fn unified_solver_evicts_cost_storm_and_post_eviction_history_blocks_reoffer() {
        let (mut cache, _) = make_cache(100 * MIB);
        cache.set_cost_capacities(250_000.0, 10.0 * 1024.0 * 1024.0, 25.0);

        let quiet = make_key(1);
        let storm = make_key(2);
        cache.record_access_with_cause(
            quiet,
            4096,
            AccessType::Get,
            1,
            HostingCause::ClientGet,
            |_| (0, 0),
        );
        cache.record_access_with_cause(
            storm,
            128,
            AccessType::Put,
            1,
            HostingCause::TransitPut,
            |_| (0, 0),
        );

        // Storm sends 40 msgs/s (> 25 msgs/s ceiling), quiet sends 0.1 msgs/s.
        let mut snap = ContractCostSnapshot {
            total_update_msgs_per_sec: 40.1,
            ..Default::default()
        };
        snap.per_contract_update_msgs.insert(*quiet.id(), 0.1);
        snap.per_contract_update_msgs.insert(*storm.id(), 40.0);

        let evicted = cache.sweep_unified(|_| (0, 0), &snap, None);
        assert_eq!(evicted.len(), 1);
        assert_eq!(evicted[0].key, storm, "storm contract must be shed");
        assert_eq!(
            evicted[0].observation.reason,
            EvictionObservationReason::UpdateMsgRatePerSec
        );
        assert!(cache.contains(&quiet));
        assert_eq!(cache.unified_diagnostics().post_eviction_cost_entries, 1);

        // Immediate passive transit re-offer of the storm contract sees its
        // remembered 40 msgs/s cost (> 25 ceiling) and declines cleanly without
        // needing any binary quarantine!
        assert!(
            !cache.would_admit_offer(&storm, 128, 0, None, &|_| (0, 0)),
            "remembered post-eviction storm cost must decline immediate transit re-offer"
        );
        let reoffer = cache.record_access_with_policy(
            storm,
            128,
            AccessType::Get,
            2,
            HostingCause::TransitGet,
            DemandOrigin::TransitGet,
            AdmissionPolicy::Offer,
            None,
            |_| (0, 0),
        );
        assert!(!reoffer.admitted);

        // Local unconditional demand can still re-admit and clears the history.
        let local = cache.record_access_with_policy(
            storm,
            128,
            AccessType::Get,
            2,
            HostingCause::ClientGet,
            DemandOrigin::ClientGet,
            AdmissionPolicy::Unconditional,
            None,
            |_| (0, 0),
        );
        assert!(local.admitted);
        assert_eq!(cache.unified_diagnostics().post_eviction_cost_entries, 0);
    }

    #[test]
    fn resident_memory_ceiling_enforced_directly_without_debounce_or_rate_cap() {
        let (mut cache, _) = make_cache(GIB);
        cache.set_resident_overhead_budget_bytes(3 * HOSTED_ENTRY_BYTES);

        for i in 1..=5u8 {
            cache.record_access(make_key(i), 100, AccessType::Put, 1, |_| (0, 0));
        }
        assert!(
            cache.resident_overhead_bytes() <= 3 * HOSTED_ENTRY_BYTES,
            "resident memory ceiling must bind immediately without 150s debounce or rate cap"
        );
        assert_eq!(cache.len(), 3);
        assert!(cache.stats().evictions_by_axis[ResourceAxis::ResidentMemBytes.index()] >= 2);
    }

    #[test]
    fn offer_policy_declines_without_displacing_subscribed_incumbents() {
        let (mut cache, _) = make_cache(1000);
        let sub = make_key(1);
        let offer = make_key(2);

        cache.record_access_with_cause(
            sub,
            900,
            AccessType::Get,
            1,
            HostingCause::ClientGet,
            |k| {
                if *k == sub { (1, 0) } else { (0, 0) }
            },
        );

        assert!(!cache.would_admit_offer(&offer, 200, 0, None, &|k| {
            if *k == sub { (1, 0) } else { (0, 0) }
        }));

        let res = cache.record_access_with_policy(
            offer,
            200,
            AccessType::Put,
            1,
            HostingCause::TransitPut,
            DemandOrigin::TransitPut,
            AdmissionPolicy::Offer,
            None,
            |k| if *k == sub { (1, 0) } else { (0, 0) },
        );
        assert!(!res.admitted);
        assert!(cache.contains(&sub));
        assert!(!cache.contains(&offer));
    }

    /// #5809: every new admission logs, at INFO (release builds keep it), the
    /// path that admitted it: cause, origin and policy. A re-admission of a
    /// contract that is already hosted logs nothing, and neither does a
    /// declined offer.
    #[test]
    fn a_new_admission_logs_its_cause_origin_and_policy_at_info() {
        // Order-independent capture (#4927): `TestLogger` loses this callsite
        // when another test thread reaches it first.
        let (logs, guard) = crate::util::test_log_capture::install();
        let (mut cache, _) = make_cache(GIB);
        let key = make_key(77);

        let admit = |cache: &mut HostingCache<SharedMockTimeSource>| {
            cache.record_access_with_policy(
                key,
                100,
                AccessType::Put,
                1,
                HostingCause::TransitPut,
                // Distinct from the cause, so swapped arguments fail.
                DemandOrigin::RepairSubOp,
                AdmissionPolicy::Unconditional,
                None,
                |_| (0, 0),
            )
        };
        assert!(admit(&mut cache).is_new);
        assert!(!admit(&mut cache).is_new);
        drop(guard);

        let captured = logs.lock().unwrap();
        let lines: Vec<&String> = captured
            .iter()
            .filter(|l| l.contains("hosting_admission_event"))
            .collect();
        assert_eq!(
            lines.len(),
            1,
            "one line for the admission, none for the access to an already-hosted \
             contract: {captured:?}"
        );
        let line = lines[0];
        assert!(line.starts_with("INFO"), "{line}");
        for field in [
            "cause=TransitPut",
            "origin=RepairSubOp",
            "policy=Unconditional",
            "local_subscribers=0",
            "downstream_subscribers=0",
            "key_prefix=4d4d4d4d",
        ] {
            assert!(line.contains(field), "missing {field}: {line}");
        }
    }

    /// The admission line names the path, not the host that asked.
    #[test]
    fn a_transit_admission_logs_no_requesting_host() {
        let (logs, guard) = crate::util::test_log_capture::install();
        let (mut cache, _) = make_cache(GIB);
        let source = RequestSource::of("203.0.113.7:1000".parse().unwrap());
        cache.record_access_with_policy(
            make_key(78),
            100,
            AccessType::Get,
            1,
            HostingCause::TransitGet,
            DemandOrigin::TransitGetFrom(source),
            AdmissionPolicy::Unconditional,
            None,
            |_| (0, 0),
        );
        drop(guard);

        let captured = logs.lock().unwrap();
        let line = captured
            .iter()
            .find(|l| l.contains("hosting_admission_event"))
            .expect("an admission line");
        assert!(line.contains("origin=TransitGet "), "{line}");
    }

    /// #5809: a declined offer stores nothing, so it logs no admission. The
    /// incumbent's own admission line proves the capture works.
    #[test]
    fn a_declined_offer_logs_no_admission() {
        let (logs, guard) = crate::util::test_log_capture::install();
        let (mut cache, _) = make_cache(1000);
        let sub = make_key(1);
        let offer = make_key(2);
        let subscribers = |k: &ContractKey| if *k == sub { (1, 0) } else { (0, 0) };
        cache.record_access_with_cause(
            sub,
            900,
            AccessType::Get,
            1,
            HostingCause::ClientGet,
            subscribers,
        );
        let res = cache.record_access_with_policy(
            offer,
            200,
            AccessType::Put,
            1,
            HostingCause::TransitPut,
            DemandOrigin::TransitPut,
            AdmissionPolicy::Offer,
            None,
            subscribers,
        );
        drop(guard);
        assert!(!res.admitted);

        let captured = logs.lock().unwrap();
        let admissions: Vec<&String> = captured
            .iter()
            .filter(|l| l.contains("hosting_admission_event"))
            .collect();
        assert!(
            admissions.iter().any(|l| l.contains("key_prefix=01010101")),
            "the incumbent's admission is logged: {captured:?}"
        );
        assert!(
            !admissions.iter().any(|l| l.contains("key_prefix=02020202")),
            "a declined offer logs no admission: {captured:?}"
        );
    }

    #[test]
    fn refresh_entry_size_and_sweep_evict_grown_contract() {
        let (mut cache, _) = make_cache(1000);
        let k1 = make_key(1);
        let k2 = make_key(2);
        cache.record_access(k1, 400, AccessType::Put, 1, |_| (0, 0));
        cache.record_access(k2, 400, AccessType::Put, 1, |_| (0, 0));

        // Grow k2 past budget via UPDATE accounting refresh.
        cache.refresh_entry_size(&k2, 800);
        assert_eq!(cache.current_bytes(), 1200);
        let evicted = cache.sweep_unified(|_| (0, 0), &ContractCostSnapshot::default(), None);
        assert_eq!(evicted.len(), 1);
        assert!(cache.current_bytes() <= 1000);
    }

    /// The read rate reflects how many hosts want a contract, not how often one
    /// of them asks.
    #[test]
    fn repeated_transit_reads_from_one_host_count_once_per_window() {
        fn read(cache: &mut HostingCache<SharedMockTimeSource>, addr: &str) {
            cache.record_access_with_policy(
                make_key(1),
                200,
                AccessType::Get,
                1,
                HostingCause::TransitGet,
                DemandOrigin::TransitGetFrom(RequestSource::of(addr.parse().unwrap())),
                AdmissionPolicy::Unconditional,
                None,
                |_| (0, 0),
            );
        }
        fn rates(cache: &HostingCache<SharedMockTimeSource>) -> (f64, f64) {
            let entry = cache.get(&make_key(1)).unwrap();
            (
                entry.read_rate.discounted_transit_reads,
                entry.tier0_post_admission_rate.discounted_transit_reads,
            )
        }
        let (mut cache, clock) = make_cache(10_000);

        // The first read admits the contract, which the post-admission rate
        // leaves out by design.
        for _ in 0..1000 {
            read(&mut cache, "203.0.113.7:1000");
        }
        assert_eq!(rates(&cache), (1.0, 0.0));

        // The same host from another port, then another host.
        read(&mut cache, "203.0.113.7:2000");
        assert_eq!(rates(&cache), (1.0, 0.0));
        read(&mut cache, "203.0.113.8:1000");
        assert_eq!(rates(&cache), (2.0, 1.0));

        // Repeats still refresh recency and the raw counters.
        clock.advance_time(Duration::from_secs(60));
        let before = cache.get(&make_key(1)).unwrap().recency_seq;
        read(&mut cache, "203.0.113.7:1000");
        let entry = cache.get(&make_key(1)).unwrap();
        assert_eq!(entry.transit_read_count, 1003);
        assert!(entry.recency_seq > before);
        assert_eq!(entry.last_genuine_access, Some(clock.current_time()));
        assert!(rates(&cache).0 < 2.0);

        clock.advance_time(TRANSIT_READ_WINDOW);
        read(&mut cache, "203.0.113.7:1000");
        assert!(rates(&cache).0 > 2.9, "counts again after the window");
        assert!(rates(&cache).1 > 1.9, "counts again after the window");
    }

    #[test]
    fn demand_origin_separates_client_and_transit_read_counts() {
        let (mut cache, _) = make_cache(10_000);
        let k = make_key(1);
        cache.record_access_with_policy(
            k,
            200,
            AccessType::Get,
            1,
            HostingCause::ClientGet,
            DemandOrigin::ClientGet,
            AdmissionPolicy::Unconditional,
            None,
            |_| (0, 0),
        );
        cache.record_access_with_policy(
            k,
            200,
            AccessType::Get,
            1,
            HostingCause::TransitGet,
            DemandOrigin::TransitGet,
            AdmissionPolicy::Offer,
            None,
            |_| (0, 0),
        );
        cache.record_access_with_policy(
            k,
            200,
            AccessType::Get,
            1,
            HostingCause::SubOpGet,
            DemandOrigin::RepairSubOp,
            AdmissionPolicy::Unconditional,
            None,
            |_| (0, 0),
        );

        let entry = cache.get(&k).unwrap();
        assert_eq!(entry.client_read_count, 1);
        assert_eq!(entry.transit_read_count, 1);
        assert_eq!(
            entry.read_count, 2,
            "RepairSubOp must not inflate read_count"
        );
    }

    #[test]
    fn resident_overhead_budget_scales_floors_and_sanitizes() {
        assert_eq!(
            resident_overhead_budget_for(2 * GIB, DEFAULT_RESIDENT_OVERHEAD_MEM_SHARE),
            256 * MIB
        );
        assert_eq!(
            resident_overhead_budget_for(256 * MIB, DEFAULT_RESIDENT_OVERHEAD_MEM_SHARE),
            MIN_RESIDENT_OVERHEAD_BUDGET_BYTES
        );
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -1.0, 0.0] {
            assert_eq!(
                resident_overhead_budget_for(2 * GIB, bad),
                MIN_RESIDENT_OVERHEAD_BUDGET_BYTES
            );
        }
        assert_eq!(resident_overhead_budget_for(2 * GIB, 7.0), 2 * GIB);
    }

    #[test]
    fn declared_caches_plus_hosting_budget_leave_room_for_the_runtime() {
        const MAX_POOL_SIZE: usize = 16;
        for (label, limit) in [
            ("1 GiB VPS", GIB),
            ("2 GiB peer", 2 * GIB),
            ("4 GiB host", 4 * GIB),
            ("8 GiB host", 8 * GIB),
            ("gateway", 7_600 * MIB),
        ] {
            for pool_size in [1, 4, MAX_POOL_SIZE] {
                let caches =
                    crate::contract::declared_cache_ceiling(limit as usize, pool_size) as u64;
                let hosting =
                    resident_overhead_budget_for(limit, DEFAULT_RESIDENT_OVERHEAD_MEM_SHARE);
                let transport =
                    crate::transport::quic::config::quic_memory_ceiling(limit as usize) as u64;
                assert!(
                    caches + hosting + transport <= limit / 4 * 3,
                    "{label} with {pool_size} workers: caches {caches} + hosting {hosting} \
                     + QUIC transport {transport} must stay within 75% of {limit}"
                );
                // Short-lived, so outside the 75%, but a node full of client
                // uploads must still have room to run.
                #[cfg(feature = "websocket")]
                {
                    let uploads =
                        crate::client_events::chunk_reassembly::chunk_reassembly_budget_for(
                            limit as usize,
                        ) as u64;
                    assert!(
                        caches + hosting + transport + uploads <= limit / 8 * 7,
                        "{label} with {pool_size} workers: unfinished chunked requests \
                         ({uploads}) must leave an eighth of {limit} free"
                    );
                }
            }
        }
    }

    #[test]
    fn desktop_profile_caches_stay_within_envelope() {
        let limit = crate::config::DESKTOP_MEMORY_LIMIT_BYTES as u64;
        let pool_size = crate::config::DESKTOP_MAX_RUNTIME_POOL_SIZE;
        let caches = crate::contract::declared_cache_ceiling(limit as usize, pool_size) as u64;
        let transport = crate::transport::quic::config::quic_memory_ceiling(
            crate::config::DESKTOP_QUIC_MEMORY_LIMIT_BYTES,
        ) as u64;
        assert!(caches <= 286 * MIB);
        assert!(caches + transport <= 556 * MIB);
    }

    #[test]
    fn disk_budget_for_clamped_scales_clamps_and_sanitizes() {
        assert_eq!(
            disk_budget_for(0, 100 * MIB, DEFAULT_HOSTING_DISK_PCT),
            MIN_DEFAULT_HOSTING_BUDGET_BYTES
        );
        assert_eq!(
            disk_budget_for(0, 10 * GIB, DEFAULT_HOSTING_DISK_PCT),
            5 * GIB
        );
        assert_eq!(
            disk_budget_for(0, 200 * GIB, DEFAULT_HOSTING_DISK_PCT),
            DEFAULT_MAX_HOSTING_DISK_BYTES
        );
        assert_eq!(
            disk_budget_for(0, 10 * GIB, f64::NAN),
            MIN_DEFAULT_HOSTING_BUDGET_BYTES
        );
        assert_eq!(
            disk_budget_for_clamped(0, 100 * GIB, 0.5, 64 * MIB, 4 * GIB),
            4 * GIB
        );
    }

    #[test]
    fn fanout_bandwidth_ceiling_tracks_live_upload_cap() {
        assert_eq!(
            fanout_bandwidth_ceiling_for_upload_cap(None),
            DEFAULT_FANOUT_BANDWIDTH_CEILING_BYTES_PER_SEC
        );
        assert_eq!(
            fanout_bandwidth_ceiling_for_upload_cap(Some(0)),
            DEFAULT_FANOUT_BANDWIDTH_CEILING_BYTES_PER_SEC
        );
        assert_eq!(
            fanout_bandwidth_ceiling_for_upload_cap(Some(1_000_000)),
            500_000.0
        );
        assert_eq!(
            fanout_bandwidth_ceiling_for_upload_cap(Some(100_000)),
            MIN_FANOUT_BANDWIDTH_CEILING_BYTES_PER_SEC
        );
    }

    #[test]
    fn record_abandonment_is_idempotent_and_preserves_last_genuine_access() {
        let (mut cache, time) = make_cache(10_000);
        let k = make_key(1);
        cache.record_access(k, 100, AccessType::Get, 1, |_| (0, 0));
        let orig_genuine = cache.get(&k).unwrap().last_genuine_access;

        time.advance_time(Duration::from_secs(10));
        cache.record_abandonment(&k);
        let first_abandoned = cache.get(&k).unwrap().abandoned_at;
        assert!(first_abandoned.is_some());
        assert_eq!(cache.get(&k).unwrap().last_genuine_access, orig_genuine);

        time.advance_time(Duration::from_secs(10));
        cache.record_abandonment(&k);
        assert_eq!(cache.get(&k).unwrap().abandoned_at, first_abandoned);

        cache.touch(&k);
        assert!(cache.get(&k).unwrap().abandoned_at.is_none());
    }

    /// `#5779` regression: eviction subtracts the entry's cached charged
    /// `interest_bytes` rather than re-reading a live provider whose value may
    /// have changed between sweeps.
    #[test]
    fn eviction_subtracts_charged_bytes_not_the_current_provider_value() {
        use std::sync::atomic::{AtomicU64, Ordering};
        let (mut cache, _) = make_cache(1000);
        let live_summary = std::sync::Arc::new(AtomicU64::new(5_000));
        let reader = std::sync::Arc::clone(&live_summary);
        cache.set_interest_bytes_provider(std::sync::Arc::new(move |_| {
            reader.load(Ordering::Relaxed)
        }));

        let k1 = make_key(1);
        let k2 = make_key(2);
        cache.record_access(k1, 400, AccessType::Put, 1, |_| (0, 0));
        cache.record_access(k2, 400, AccessType::Get, 1, |_| (0, 0));
        let _ = cache.sweep_unified(|_| (0, 0), &ContractCostSnapshot::default(), None);
        assert_eq!(
            cache.resident_overhead_bytes(),
            2 * (HOSTED_ENTRY_BYTES + 5_000)
        );

        // Provider value drops to 0 before eviction; eviction must subtract the
        // 5_000 that was charged to k1, keeping total exact for k2.
        live_summary.store(0, Ordering::Relaxed);
        cache.set_budget_for_test(500);
        let evicted = cache.sweep_unified(|_| (0, 0), &ContractCostSnapshot::default(), None);
        assert_eq!(evicted.len(), 1);
        assert_eq!(evicted[0].key, k1);
        assert_eq!(cache.resident_overhead_bytes(), HOSTED_ENTRY_BYTES);
    }

    #[test]
    fn interest_bytes_drive_resident_eviction_and_stop_at_budget() {
        let (mut cache, _) = make_cache(10_000_000);
        cache.set_resident_overhead_budget_bytes(3 * (HOSTED_ENTRY_BYTES + 10_000));
        cache.set_interest_bytes_provider(std::sync::Arc::new(|_| 10_000));

        for i in 1..=5u8 {
            cache.record_access(make_key(i), 100, AccessType::Put, 1, |_| (0, 0));
        }
        let evicted = cache.sweep_unified(|_| (0, 0), &ContractCostSnapshot::default(), None);
        assert_eq!(evicted.len(), 2);
        assert_eq!(cache.len(), 3);
        assert!(cache.resident_overhead_bytes() <= cache.resident_overhead_budget_bytes());
    }

    #[test]
    fn op_scoped_backstop_never_evicts_the_just_inserted_entry() {
        let (mut cache, _) = make_cache(500);
        let existing = make_key(1);
        let oversized = make_key(2);
        cache.record_access(existing, 200, AccessType::Put, 1, |_| (0, 0));

        // Insert a 1000-byte entry into a 500-byte cache: `existing` is shed,
        // but `oversized` is protected during its own op.
        let res = cache.record_access(oversized, 1000, AccessType::Put, 42, |_| (0, 0));
        assert!(res.admitted);
        assert!(cache.contains(&oversized));
        assert!(!cache.contains(&existing));
        assert_eq!(res.evicted, vec![(existing, 1)]);
    }

    #[test]
    fn write_generation_and_size_changes_propagate_through_refresh_and_eviction() {
        let (mut cache, _) = make_cache(1000);
        let k1 = make_key(1);
        let k2 = make_key(2);
        cache.record_access(k1, 400, AccessType::Put, 10, |_| (0, 0));
        cache.record_access(k1, 600, AccessType::Put, 17, |_| (0, 0));
        assert_eq!(cache.current_bytes(), 600);
        assert_eq!(cache.get(&k1).unwrap().write_generation, 17);

        // Shrink back to 500.
        cache.record_access(k1, 500, AccessType::Put, 18, |_| (0, 0));
        assert_eq!(cache.current_bytes(), 500);

        // Evict k1 by inserting k2 (600 bytes) into 1000-byte cache -> generation 18 returned.
        let res = cache.record_access(k2, 600, AccessType::Put, 1, |_| (0, 0));
        assert_eq!(res.evicted, vec![(k1, 18)]);
        assert_eq!(cache.current_bytes(), 600);
    }

    #[test]
    fn local_client_access_age_gate_expiry_boundary() {
        let (mut cache, time) = make_cache(10_000);
        let k = make_key(1);
        cache.record_access(k, 100, AccessType::Get, 1, |_| (0, 0));
        assert!(!cache.has_recent_local_client_access(&k, Duration::from_secs(60)));

        cache.mark_local_client_access(&k);
        assert!(cache.has_local_client_access(&k));
        assert!(cache.has_recent_local_client_access(&k, Duration::from_secs(60)));

        time.advance_time(Duration::from_secs(59));
        assert!(cache.has_recent_local_client_access(&k, Duration::from_secs(60)));

        time.advance_time(Duration::from_secs(1));
        assert!(!cache.has_recent_local_client_access(&k, Duration::from_secs(60)));
    }

    #[test]
    fn demand_signal_gauges_eviction_counters_and_ordered_scores_track_live_state() {
        let (mut cache, time) = make_cache(1000);
        let unread_seed = make_key(1);
        let read_twice = make_key(2);
        let reloaded = make_key(3);

        cache.record_access_with_cause(
            unread_seed,
            300,
            AccessType::Put,
            1,
            HostingCause::TransitPut,
            |_| (0, 0),
        );
        cache.record_access_with_cause(
            read_twice,
            300,
            AccessType::Get,
            1,
            HostingCause::ClientGet,
            |_| (0, 0),
        );
        cache.touch(&read_twice);
        cache.load_persisted_entry(
            reloaded,
            300,
            AccessType::Put,
            Duration::from_secs(600),
            false,
        );

        time.advance_time(Duration::from_secs(120));
        let stats_before = cache.stats();
        assert_eq!(stats_before.contract_count, 3);
        assert_eq!(
            stats_before.hosting_begins[HostingCause::TransitPut.index()],
            1
        );
        assert_eq!(
            stats_before.hosting_begins[HostingCause::ClientGet.index()],
            1
        );
        assert!(stats_before.read_count_hist[0] >= 2);
        assert_eq!(stats_before.read_count_hist[2], 1);

        // Shrink budget to force eviction of unread_seed + reloaded first (both read_count == 0).
        cache.set_budget_for_test(350);
        let evicted = cache.sweep_unified(|_| (0, 0), &ContractCostSnapshot::default(), None);
        assert_eq!(evicted.len(), 2);
        let stats_after = cache.stats();
        assert_eq!(
            stats_after.evicted_unread_total, 1,
            "only seeded_this_run unread counts"
        );
        assert!(stats_after.evicted_unread_age_secs_sum >= 120);
        assert_eq!(stats_after.evictions_of_recently_read_total, 0);
        assert!(cache.contains(&read_twice));

        // Now shrink budget to 100 to evict `read_twice` (subscribed=1 -> subscribed_evictions_total).
        cache.set_budget_for_test(100);
        let evicted2 = cache.sweep_unified(|_| (1, 0), &ContractCostSnapshot::default(), None);
        assert_eq!(evicted2.len(), 1);
        let stats_final = cache.stats();
        assert_eq!(stats_final.subscribed_evictions_total, 1);
        assert_eq!(stats_final.evictions_of_recently_read_total, 1);
        assert!(stats_final.eviction_victim_counts[1].iter().sum::<u64>() >= 1);

        // Verify `eviction_ordered_scores` sorts lowest unified net score first.
        cache.set_budget_for_test(10_000);
        let low = make_key(10);
        let high = make_key(11);
        cache.record_access(low, 200, AccessType::Put, 1, |_| (0, 0));
        cache.record_access(high, 200, AccessType::Get, 1, |_| (0, 0));
        cache.touch(&high);
        let scores = cache.eviction_ordered_scores(None, |_| false);
        assert_eq!(scores.len(), 2);
        assert_eq!(scores[0].key, low);
        assert_eq!(scores[1].key, high);

        // Under active Tier-0 count shadow price, a subscribed row's displayed
        // net_score must NOT be penalized by `-shadow_prices[Tier0ContractCount]`.
        cache.set_tier0_count_cap(1);
        let t0_extra = make_key(12);
        cache.record_access(t0_extra, 200, AccessType::Put, 1, |k| {
            ((*k == low) as usize, 0)
        });
        let p_tier0 =
            cache.unified_diagnostics().shadow_prices[ResourceAxis::Tier0ContractCount.index()];
        assert!(p_tier0 > 0.0, "expected positive Tier-0 shadow price");
        let scores_unsub = cache.eviction_ordered_scores(None, |_| false);
        let scores_sub = cache.eviction_ordered_scores(None, |k| *k == low);
        let low_as_unsub = scores_unsub
            .iter()
            .find(|r| r.key == low)
            .unwrap()
            .net_score;
        let low_as_sub = scores_sub.iter().find(|r| r.key == low).unwrap().net_score;
        assert!(
            low_as_sub > low_as_unsub,
            "subscribed row must have zero Tier-0 count cost in eviction_ordered_scores \
             (sub={low_as_sub}, unsub={low_as_unsub}, p_tier0={p_tier0})"
        );
    }

    /// `#6646` regression: `AdmissionPolicy::Offer` checks resident overhead,
    /// rejects oversized single offers, refreshes already-hosted entries, and
    /// `RepairSubOp` preserves `abandoned_at`.
    #[test]
    fn offer_admission_respects_resident_overhead_oversized_refresh_and_repair_abandonment() {
        let (mut cache, _) = make_cache(100_000);
        cache.set_resident_overhead_budget_bytes(HOSTED_ENTRY_BYTES);

        let sub = make_key(1);
        let offer = make_key(2);
        cache.record_access(sub, 100, AccessType::Get, 1, |k| ((*k == sub) as usize, 0));

        // Resident memory is full with subscribed `sub`: passive Offer declines.
        assert!(!cache.would_admit_offer(&offer, 100, 0, None, &|k| ((*k == sub) as usize, 0)));
        // Oversized single offer (> disk budget) declines even with ample RAM.
        cache.set_resident_overhead_budget_bytes(100 * HOSTED_ENTRY_BYTES);
        assert!(!cache.would_admit_offer(&offer, 200_000, 0, None, &|_| (0, 0)));
        // Refreshing an already-hosted key via Offer is always admitted.
        let refresh = cache.record_access_with_policy(
            sub,
            100,
            AccessType::Get,
            2,
            HostingCause::TransitGet,
            DemandOrigin::TransitGet,
            AdmissionPolicy::Offer,
            None,
            |_| (1, 0),
        );
        assert!(refresh.admitted && !refresh.is_new);

        // RepairSubOp must NOT clear `abandoned_at`.
        cache.record_abandonment(&sub);
        assert!(cache.get(&sub).unwrap().abandoned_at.is_some());
        cache.record_access_with_policy(
            sub,
            100,
            AccessType::Get,
            3,
            HostingCause::SubOpGet,
            DemandOrigin::RepairSubOp,
            AdmissionPolicy::Unconditional,
            None,
            |_| (0, 0),
        );
        assert!(
            cache.get(&sub).unwrap().abandoned_at.is_some(),
            "RepairSubOp must preserve abandoned_at"
        );
    }

    /// Codex P2 regression: when a recently cost-evicted contract is re-admitted
    /// while its decayed post-eviction cost is still positive (below single-item
    /// ceiling), its entry starts with that decayed cost so `run_unified_eviction`
    /// enforces cost-axis displacement immediately instead of waiting 60s.
    #[test]
    fn re_admitted_offer_preserves_remembered_cost_for_immediate_eviction() {
        let (mut cache, time) = make_cache(10_000);
        let a = make_key(1);
        let b = make_key(2);
        cache.record_access(a, 100, AccessType::Put, 1, |_| (0, 0));
        // Evict `a` at 40 msgs/s (> 25 ceiling) so PostEvictionCostHistory records 40 msgs/s.
        let mut snap = ContractCostSnapshot {
            total_update_msgs_per_sec: 40.0,
            ..Default::default()
        };
        snap.per_contract_update_msgs.insert(*a.id(), 40.0);
        let evicted = cache.sweep_unified(|_| (0, 0), &snap, None);
        assert_eq!(evicted.len(), 1);
        assert_eq!(evicted[0].key, a);

        // Advance 2 half-lives (8 days): `a`'s remembered cost decays to 10 msgs/s (<= 25).
        time.advance_time(Duration::from_secs(8 * 24 * 3600));
        // Host `b` with 20 msgs/s (within 25 ceiling alone).
        cache.record_access(b, 100, AccessType::Put, 1, |_| (0, 0));
        let mut snap_b = ContractCostSnapshot {
            total_update_msgs_per_sec: 20.0,
            ..Default::default()
        };
        snap_b.per_contract_update_msgs.insert(*b.id(), 20.0);
        let _ = cache.sweep_unified(|_| (0, 0), &snap_b, None);
        assert!(cache.contains(&b));

        // Re-admit `a` unconditionally: its initial `last_cost_rates[2]` must be
        // ~10 msgs/s (not 0.0), so `10 + 20 = 30 > 25` immediately sheds `b`!
        let res = cache.record_access_with_policy(
            a,
            100,
            AccessType::Get,
            2,
            HostingCause::ClientGet,
            DemandOrigin::ClientGet,
            AdmissionPolicy::Unconditional,
            None,
            |_| (0, 0),
        );
        assert!(res.admitted);
        assert!(
            res.evicted.iter().any(|(k, _)| *k == b),
            "preserving remembered cost (10 msgs/s) alongside b (20 msgs/s) must shed b immediately"
        );
        assert!(cache.get(&a).unwrap().last_cost_rates[2] > 9.0);
    }

    #[test]
    fn decayed_post_eviction_cost_allows_transit_re_offer_after_half_lives() {
        let (mut cache, time) = make_cache(10_000);
        let storm = make_key(1);
        cache.record_access(storm, 100, AccessType::Put, 1, |_| (0, 0));
        let mut snap = ContractCostSnapshot {
            total_update_msgs_per_sec: 40.0,
            ..Default::default()
        };
        snap.per_contract_update_msgs.insert(*storm.id(), 40.0);
        let _ = cache.sweep_unified(|_| (0, 0), &snap, None);
        assert!(!cache.contains(&storm));
        assert!(!cache.would_admit_offer(&storm, 100, 0, None, &|_| (0, 0)));

        // After 1 half-life (4 days), 40 -> 20 msgs/s <= 25 ceiling: re-offer admitted under slack.
        time.advance_time(Duration::from_secs(4 * 24 * 3600));
        assert!(cache.would_admit_offer(&storm, 100, 0, None, &|_| (0, 0)));
    }

    #[test]
    fn tier0_count_bound_enforces_unsubscribed_only_and_tracks_victim_tiers() {
        let (mut cache, _time) = make_cache(10_000_000);
        cache.set_tier0_count_cap(2);

        // Four subscribed contracts (2 local, 2 downstream) must NOT count
        // against the Tier-0 bound of 2 and must never be evicted by it.
        let sub_local_a = make_key(1);
        let sub_local_b = make_key(2);
        let sub_down_a = make_key(3);
        let sub_down_b = make_key(4);
        let subs = |k: &ContractKey| -> (usize, usize) {
            if *k == sub_local_a || *k == sub_local_b {
                (1, 0)
            } else if *k == sub_down_a || *k == sub_down_b {
                (0, 1)
            } else {
                (0, 0)
            }
        };
        for k in [sub_local_a, sub_local_b, sub_down_a, sub_down_b] {
            let res = cache.record_access(k, 100, AccessType::Put, 1, subs);
            assert!(res.admitted && res.evicted.is_empty());
        }

        // Two Tier-0 contracts fit cleanly under cap=2 (even though total len=6 > 2).
        let t0_hot = make_key(10);
        let t0_warm = make_key(11);
        assert!(cache.would_admit_offer(&t0_hot, 100, 0, None, &subs));
        cache.record_access(t0_hot, 100, AccessType::Get, 1, subs);
        cache.touch(&t0_hot);
        cache.touch(&t0_hot);
        assert!(cache.would_admit_offer(&t0_warm, 100, 0, None, &subs));
        cache.record_access(t0_warm, 100, AccessType::Get, 1, subs);
        cache.touch(&t0_warm);

        assert_eq!(cache.len(), 6);
        assert_eq!(cache.count_tier0(subs), 2);
        assert_eq!(cache.stats().tier0_count_evictions_total, 0);

        // At cap=2, a cold transit Offer (0 reads) cannot beat either read incumbent.
        let t0_cold_offer = make_key(12);
        assert!(
            !cache.would_admit_offer(&t0_cold_offer, 100, 0, None, &subs),
            "cold transit offer must be declined when Tier-0 count is at cap with hotter incumbents"
        );

        // An Unconditional Tier-0 insert sheds the weaker Tier-0 incumbent (`t0_warm`),
        // keeping `t0_hot` and all 4 subscribed contracts intact.
        let t0_uncond = make_key(13);
        let res = cache.record_access(t0_uncond, 100, AccessType::Put, 1, subs);
        assert!(res.admitted);
        assert_eq!(res.evicted.len(), 1);
        assert_eq!(res.evicted[0].0, t0_warm);
        assert_eq!(
            res.eviction_observations[0].reason,
            EvictionObservationReason::Tier0ContractCount
        );
        assert_eq!(cache.count_tier0(subs), 2);
        for k in [
            sub_local_a,
            sub_local_b,
            sub_down_a,
            sub_down_b,
            t0_hot,
            t0_uncond,
        ] {
            assert!(cache.contains(&k));
        }

        let stats = cache.stats();
        assert_eq!(stats.tier0_count_evictions_total, 1);
        assert_eq!(stats.evictions_tier0_total, 1);
        assert_eq!(stats.evictions_tier1_total, 0);
        assert_eq!(stats.evictions_tier2_total, 0);
        assert_eq!(
            stats.eviction_victim_counts[0].iter().sum::<u64>(),
            1,
            "Tier0ContractCount eviction must attribute to victim row 0"
        );
        assert!(
            cache.unified_diagnostics().shadow_prices[ResourceAxis::Tier0ContractCount.index()]
                > 0.0
        );

        // Now force hard DiskBytes overflow to evict 1 downstream-subscribed (Tier 1)
        // and 1 local-subscribed (Tier 2) contract, verifying all 3 victim tiers
        // are counted separately and sum to `budget_evictions_total`.
        // Currently 6 contracts x 100 bytes = 600 bytes (2 Tier 0, 2 Tier 1, 2 Tier 2).
        // Set disk cap to 100 bytes -> sheds 2 Tier 0, 2 Tier 1, and 1 Tier 2.
        cache.set_budget_for_test(100);
        let evicted = cache.sweep_unified(subs, &ContractCostSnapshot::default(), None);
        assert_eq!(evicted.len(), 5);
        let final_stats = cache.stats();
        assert_eq!(final_stats.evictions_tier0_total, 3); // 1 from Tier0Count + 2 from Disk
        assert_eq!(final_stats.evictions_tier1_total, 2);
        assert_eq!(final_stats.evictions_tier2_total, 1);
        assert_eq!(
            final_stats.evictions_tier0_total
                + final_stats.evictions_tier1_total
                + final_stats.evictions_tier2_total,
            final_stats.budget_evictions_total
        );
        assert_eq!(
            final_stats.evictions_tier1_total + final_stats.evictions_tier2_total,
            final_stats.subscribed_evictions_total
        );
        assert_eq!(final_stats.tier0_count_evictions_total, 1);
    }

    #[test]
    fn tier0_count_bound_offer_admission_declines_weaker_and_displaces_on_strictly_stronger() {
        let (mut cache, time) = make_cache(10_000_000);
        cache.set_tier0_count_cap(2);
        let no_subs = |_: &ContractKey| (0usize, 0usize);

        // Two incumbents: one read (`warm`), one unread PUT (`cold_incumbent`).
        let warm = make_key(1);
        let cold_incumbent = make_key(2);
        cache.record_access(warm, 100, AccessType::Get, 1, no_subs);
        cache.touch(&warm);
        cache.record_access(cold_incumbent, 100, AccessType::Put, 1, no_subs);
        assert_eq!(cache.count_tier0(no_subs), 2);

        // Before any exposure elapses, `cold_incumbent` has rate == cold_lambda
        // (tie) and `warm` is strictly hotter, so a fresh Offer must be declined.
        let declined_key = make_key(4);
        let declined = cache.record_access_with_policy(
            declined_key,
            100,
            AccessType::Put,
            1,
            HostingCause::TransitPut,
            DemandOrigin::TransitPut,
            AdmissionPolicy::Offer,
            None,
            no_subs,
        );
        assert!(
            !declined.admitted,
            "tied/weaker Offer at Tier-0 cap must be declined"
        );
        assert!(declined.evicted.is_empty());
        assert!(!cache.contains(&declined_key));
        assert_eq!(cache.count_tier0(no_subs), 2);
        assert_eq!(cache.stats().tier0_count_evictions_total, 0);

        // Once `cold_incumbent` ages with zero reads, its empirical-Bayes read
        // rate drops strictly below `cold_lambda`, while `warm` stays hotter.
        // A fresh Offer must now be admitted and displace `cold_incumbent`,
        // keeping Tier-0 count at cap=2.
        time.advance_time(Duration::from_secs(3600));
        cache.touch(&warm);

        let stronger_key = make_key(5);
        let admitted = cache.record_access_with_policy(
            stronger_key,
            100,
            AccessType::Get,
            1,
            HostingCause::TransitGet,
            DemandOrigin::TransitGet,
            AdmissionPolicy::Offer,
            None,
            no_subs,
        );
        assert!(
            admitted.admitted,
            "fresh Offer must displace aged unread Tier-0 incumbent below cold_lambda"
        );
        assert_eq!(admitted.evicted.len(), 1);
        assert_eq!(admitted.evicted[0].0, cold_incumbent);
        assert_eq!(
            admitted.eviction_observations[0].reason,
            EvictionObservationReason::Tier0ContractCount
        );
        assert!(cache.contains(&stronger_key));
        assert!(cache.contains(&warm));
        assert!(!cache.contains(&cold_incumbent));
        assert_eq!(cache.count_tier0(no_subs), 2);
        assert_eq!(cache.stats().tier0_count_evictions_total, 1);
        assert_eq!(cache.stats().evictions_tier0_total, 1);
    }

    fn make_key_u16(seed: u16) -> ContractKey {
        let mut id = [0u8; 32];
        id[0..2].copy_from_slice(&seed.to_le_bytes());
        let mut code = [1u8; 32];
        code[0..2].copy_from_slice(&seed.to_le_bytes());
        ContractKey::from_id_and_code(ContractInstanceId::new(id), CodeHash::new(code))
    }

    #[test]
    fn tier0_churn_does_not_evict_1read_incumbent_via_mom_treadmill_or_subscribed_inflation() {
        let (mut cache, time) = make_cache(100_000_000);
        cache.set_tier0_count_cap(2048);

        // 128 subscribed contracts (Tier 1/2) with heavy read traffic (including one
        // that later loses its subscriber) must not inflate Tier-0 cold_start_rate_per_sec.
        let unsubscribed_later = make_key_u16(1);
        let sub_keys: std::collections::HashSet<ContractKey> =
            (1..=128u16).map(make_key_u16).collect();
        let active_subs = |k: &ContractKey| -> (usize, usize) {
            if sub_keys.contains(k) { (1, 0) } else { (0, 0) }
        };
        for &sk in &sub_keys {
            cache.record_access_with_policy(
                sk,
                100,
                AccessType::Get,
                1,
                HostingCause::ClientGet,
                DemandOrigin::ClientGet,
                AdmissionPolicy::Unconditional,
                None,
                active_subs,
            );
            for _ in 0..80 {
                cache.record_access_with_policy(
                    sk,
                    100,
                    AccessType::Get,
                    1,
                    HostingCause::TransitGet,
                    DemandOrigin::TransitGet,
                    AdmissionPolicy::Unconditional,
                    None,
                    active_subs,
                );
            }
        }

        // Now drop the subscriber on `unsubscribed_later` and fill the 2048-slot
        // Tier-0 pool with staggered ages across 72 hours (1 admission read each).
        // Without excluding admission reads, younger entries create a 1/age
        // treadmill whose cold_lambda beats the oldest 72h 1-read incumbents.
        let subs = |k: &ContractKey| -> (usize, usize) {
            if *k != unsubscribed_later && sub_keys.contains(k) {
                (1, 0)
            } else {
                (0, 0)
            }
        };
        for batch in 0..32u16 {
            for j in 0..64u16 {
                let idx = batch * 64 + j;
                if idx == 0 {
                    // Slot 0 is occupied by `unsubscribed_later` (now Tier 0).
                    continue;
                }
                let k = make_key_u16(1000 + idx);
                let res = cache.record_access_with_policy(
                    k,
                    100,
                    AccessType::Get,
                    1,
                    HostingCause::TransitGet,
                    DemandOrigin::TransitGet,
                    AdmissionPolicy::Offer,
                    None,
                    subs,
                );
                assert!(res.admitted);
            }
            if batch < 31 {
                time.advance_time(Duration::from_secs(72 * 3600 / 31));
            }
        }
        assert_eq!(cache.count_tier0(subs), 2048);

        let evicted = cache.sweep_unified(subs, &ContractCostSnapshot::default(), None);
        assert!(evicted.is_empty());
        assert_eq!(
            cache.unified_diagnostics().read_rate_priors,
            ReadRatePriors::default(),
            "zero post-admission Tier-0 reads must keep default priors even with staggered ages and unsubscribed ex-Tier-1 history"
        );

        let cold_offer = make_key_u16(9999);
        let offer_res = cache.record_access_with_policy(
            cold_offer,
            100,
            AccessType::Get,
            1,
            HostingCause::TransitGet,
            DemandOrigin::TransitGet,
            AdmissionPolicy::Offer,
            None,
            subs,
        );
        assert!(
            !offer_res.admitted,
            "cold TransitGet offer must not displace 72h-old 1-read Tier-0 incumbent (priors={:?})",
            cache.unified_diagnostics().read_rate_priors
        );
        assert_eq!(cache.stats().tier0_count_evictions_total, 0);
    }

    #[test]
    fn tier0_post_admission_rate_stays_zero_across_non_read_accesses_and_restore() {
        let (mut cache, time) = make_cache(100_000_000);
        let no_subs = |_: &ContractKey| -> (usize, usize) { (0, 0) };

        // Live TransitGet admission followed by non-read Put accesses across time
        // must keep tier0_post_admission_rate identically 0.0 (no float drift).
        let live_key = make_key_u16(42);
        cache.record_access_with_policy(
            live_key,
            100,
            AccessType::Get,
            1,
            HostingCause::TransitGet,
            DemandOrigin::TransitGet,
            AdmissionPolicy::Unconditional,
            None,
            no_subs,
        );
        time.advance_time(Duration::from_secs(5 * 3600));
        cache.record_access_with_policy(
            live_key,
            100,
            AccessType::Put,
            2,
            HostingCause::TransitPut,
            DemandOrigin::TransitPut,
            AdmissionPolicy::Unconditional,
            None,
            no_subs,
        );
        time.advance_time(Duration::from_secs(12 * 3600));
        let entry = cache.contracts.get(&live_key).expect("live entry");
        assert_eq!(entry.tier0_rate_updated_at, entry.read_rate_updated_at);
        let decayed = entry
            .tier0_post_admission_rate
            .decayed(Duration::from_secs(12 * 3600));
        assert_eq!(decayed.discounted_client_reads, 0.0);
        assert_eq!(decayed.discounted_transit_reads, 0.0);
        assert!(decayed.discounted_exposure_secs > 0.0);

        // Restored Get contract starts post-admission stats at zero so pre-restart
        // history neither inflates nor dilutes post-restore MoM priors.
        let restored_key = make_key_u16(43);
        cache.load_persisted_entry(
            restored_key,
            100,
            AccessType::Get,
            Duration::from_secs(3600),
            false,
        );
        let restored = cache.contracts.get(&restored_key).expect("restored entry");
        assert_eq!(restored.tier0_post_admission_rate, ReadRateState::new());
    }

    #[test]
    fn tier0_rate_accounts_exposure_to_interval_tier_across_subscription_transitions() {
        let (mut cache, time) = make_cache(100_000_000);
        let k = make_key_u16(77);

        // 1. Admit as Tier 0 at t=0, then observe 2h Tier-0 exposure and 1 transit read.
        cache.record_access_with_policy(
            k,
            100,
            AccessType::Get,
            1,
            HostingCause::TransitGet,
            DemandOrigin::TransitGet,
            AdmissionPolicy::Unconditional,
            None,
            |_| (0, 0),
        );
        let dt_2h = Duration::from_secs(2 * 3600);
        time.advance_time(dt_2h);
        cache.record_access_with_policy(
            k,
            100,
            AccessType::Get,
            1,
            HostingCause::TransitGet,
            DemandOrigin::TransitGet,
            AdmissionPolicy::Unconditional,
            None,
            |_| (0, 0),
        );

        let mut expected = ReadRateState::new();
        expected.observe(dt_2h, false, true);
        let entry = cache.contracts.get(&k).expect("entry");
        assert!(
            (entry.tier0_post_admission_rate.discounted_transit_reads
                - expected.discounted_transit_reads)
                .abs()
                < 1e-12
        );
        assert!(
            (entry.tier0_post_admission_rate.discounted_exposure_secs
                - expected.discounted_exposure_secs)
                .abs()
                < 1e-9
        );

        // 2. Stay Tier-0 for another 12h, then subscribe (`clear_abandonment`):
        // the 12h Tier-0 exposure MUST be preserved rather than discarded.
        let dt_12h = Duration::from_secs(12 * 3600);
        time.advance_time(dt_12h);
        cache.clear_abandonment(&k);
        expected.observe(dt_12h, false, false);
        let entry = cache.contracts.get(&k).expect("entry");
        assert!(entry.tier0_was_subscribed);
        assert_eq!(entry.tier0_rate_updated_at, time.now());
        assert!(
            (entry.tier0_post_admission_rate.discounted_exposure_secs
                - expected.discounted_exposure_secs)
                .abs()
                < 1e-9
        );

        // 3. While subscribed for 4 days, `touch_with_tier` and `sweep_unified`
        // must decay existing Tier-0 stats without adding subscribed exposure or reads.
        let dt_2d = Duration::from_secs(2 * 24 * 3600);
        time.advance_time(dt_2d);
        cache.touch_with_tier(&k, || (0, 1));
        expected = expected.decayed_existing(dt_2d);

        time.advance_time(dt_2d);
        let _ = cache.sweep_unified(|_| (1, 0), &ContractCostSnapshot::default(), None);
        expected = expected.decayed_existing(dt_2d);
        let entry = cache.contracts.get(&k).expect("entry");
        assert_eq!(entry.tier0_rate_updated_at, time.now());
        assert!((entry.tier0_post_admission_rate.discounted_client_reads - 0.0).abs() < 1e-12);
        assert!(
            (entry.tier0_post_admission_rate.discounted_transit_reads
                - expected.discounted_transit_reads)
                .abs()
                < 1e-12
        );
        assert!(
            (entry.tier0_post_admission_rate.discounted_exposure_secs
                - expected.discounted_exposure_secs)
                .abs()
                < 1e-9
        );

        // 4. Stay subscribed 1 more day, then unsubscribe (`record_abandonment`):
        // that 1 subscribed day must NOT be added as Tier-0 exposure.
        let dt_1d = Duration::from_secs(24 * 3600);
        time.advance_time(dt_1d);
        cache.record_abandonment(&k);
        expected = expected.decayed_existing(dt_1d);
        let entry = cache.contracts.get(&k).expect("entry");
        assert!(!entry.tier0_was_subscribed);
        assert_eq!(entry.tier0_rate_updated_at, time.now());
        assert!(
            (entry.tier0_post_admission_rate.discounted_exposure_secs
                - expected.discounted_exposure_secs)
                .abs()
                < 1e-9
        );

        // 5. Advance 6h back in Tier-0, exercise `touch_with_tier(..., || (0, 0))` directly,
        // then run `sweep_unified` and verify exact timestamp and exposure/read state.
        let dt_6h = Duration::from_secs(6 * 3600);
        time.advance_time(dt_6h);
        cache.touch_with_tier(&k, || (0, 0));
        expected.observe(dt_6h, true, false);
        let _ = cache.sweep_unified(|_| (0, 0), &ContractCostSnapshot::default(), None);
        let entry = cache.contracts.get(&k).expect("entry");
        assert_eq!(entry.tier0_rate_updated_at, time.now());
        assert!(
            (entry.tier0_post_admission_rate.discounted_client_reads
                - expected.discounted_client_reads)
                .abs()
                < 1e-12
        );
        assert!(
            (entry.tier0_post_admission_rate.discounted_transit_reads
                - expected.discounted_transit_reads)
                .abs()
                < 1e-12
        );
        assert!(
            (entry.tier0_post_admission_rate.discounted_exposure_secs
                - expected.discounted_exposure_secs)
                .abs()
                < 1e-9
        );
    }

    /// `--max-hosting-storage` limits state, so what exceeds it is taken from
    /// the contracts with much state, not from those with much code.
    #[test]
    fn the_state_cap_does_not_count_code() {
        let (mut cache, _time) = make_cache(1 << 30);
        let (coded, stateful) = (make_key(1), make_key(2));
        cache.set_disk_ceilings(1 << 30, 100);
        for (key, state, code) in [(coded, 10, 1_000), (stateful, 80, 10)] {
            cache.note_code_size(*key.code_hash(), code);
            cache.record_access(key, state, AccessType::Get, 0, |_| (0, 0));
        }
        assert_eq!(cache.len(), 2);
        assert_eq!(cache.budget_bytes(), 100);
        assert!(!cache.would_admit_offer(&make_key(3), 101, 0, None, &|_| (0, 0)));
        assert!(!cache.would_admit_remote_demand(&make_key(3), 20, 0, &|_| (1, 0)));
        assert!(cache.would_admit_remote_demand(&make_key(3), 10, 5_000, &|_| (1, 0)));

        cache.set_disk_ceilings(1 << 30, 80);
        let evicted = cache.sweep_unified(|_| (0, 0), &ContractCostSnapshot::default(), None);
        assert_eq!(
            evicted.iter().map(|e| e.key).collect::<Vec<_>>(),
            [stateful]
        );
        assert_eq!(
            (cache.code_bytes(), cache.unhosted_code_bytes()),
            (1_000, 10)
        );
    }

    /// An offer needs room for its code, unless a hosted contract uses the same,
    /// and for its state under `--max-hosting-storage`.
    #[test]
    fn an_offer_needs_room_for_new_code_and_for_its_state() {
        let (mut cache, _time) = make_cache(1 << 30);
        let subscribed = make_key(1);
        cache.set_disk_ceilings(1_000, 100);
        cache.note_code_size(*subscribed.code_hash(), 400);
        cache.record_access(subscribed, 50, AccessType::Get, 0, |_| (0, 1));
        let subs = |key: &ContractKey| (0, usize::from(*key == subscribed));
        let shares_code = ContractKey::from_id_and_code(
            ContractInstanceId::new([77; 32]),
            *subscribed.code_hash(),
        );
        assert!(cache.would_admit_offer(&make_key(3), 10, 540, None, &subs));
        assert!(!cache.would_admit_offer(&make_key(3), 10, 541, None, &subs));
        assert!(cache.would_admit_offer(&shares_code, 50, 5_000, None, &subs));
        assert!(!cache.would_admit_offer(&shares_code, 51, 5_000, None, &subs));

        for (key, code, admitted) in [(make_key(3), 541, false), (shares_code, 0, true)] {
            cache.note_code_size(*key.code_hash(), code);
            let recorded = cache.record_access_with_policy(
                key,
                10,
                AccessType::Get,
                0,
                HostingCause::TransitGet,
                DemandOrigin::from_cause_and_access(HostingCause::TransitGet, AccessType::Get),
                AdmissionPolicy::Offer,
                None,
                subs,
            );
            assert_eq!(recorded.admitted, admitted);
        }
    }

    /// Code that outlived its surveys stays known as such, also when a contract
    /// that uses it is offered again.
    #[test]
    fn code_that_outlived_its_surveys_is_not_awaited_again() {
        let (mut cache, _time) = make_cache(1 << 30);
        let code = *make_key(1).code_hash();
        cache.note_code_size(code, 400);
        for _ in 0..UNHOSTED_CODE_MAX_SURVEYS {
            assert_eq!(cache.unhosted_code_bytes(), 400);
            cache.note_code_survey(vec![(code, 400)]);
        }
        cache.note_code_size(code, 400);
        assert_eq!(cache.unhosted_code_bytes(), 0);

        cache.note_code_survey(vec![(code, 0)]);
        assert!(cache.codes_to_survey().is_empty());
    }

    /// The state of a contract being admitted that this node's client already
    /// subscribes to counts once in what the ceiling leaves own clients.
    #[test]
    fn an_admitted_own_contract_counts_once() {
        let (mut cache, time) = make_cache(1 << 30);
        let (own, new) = (make_key(1), make_key(2));
        cache.set_disk_ceilings(1_000, u64::MAX);
        cache.note_code_size(*own.code_hash(), 2_000);
        for (key, state) in [(own, 30), (new, 7)] {
            cache.record_access_with_policy(
                key,
                state,
                AccessType::Get,
                0,
                HostingCause::TransitGet,
                DemandOrigin::TransitGet,
                AdmissionPolicy::Unconditional,
                None,
                |_| (1, 0),
            );
        }
        assert_eq!(cache.len(), 2);
        for (new_subscribers, admitted, capacity) in [
            (0, None, 30.0),
            (0, Some(&new), 37.0),
            (1, Some(&new), 37.0),
            (1, Some(&own), 37.0),
        ] {
            let counts = |key: &ContractKey| (if *key == new { new_subscribers } else { 1 }, 0);
            let (mut items, _) =
                cache.build_decision_items(time.now(), None, &counts, admitted, false);
            assert_eq!(cache.charge_code_to(&mut items, admitted), capacity);
        }
    }

    /// A peer's contract needs room for its code beside the subscribed ones,
    /// unless one of those uses the same.
    #[test]
    fn remote_demand_needs_room_for_new_code() {
        let (mut cache, _time) = make_cache(1 << 30);
        let (subscribed, idle) = (make_key(1), make_key(2));
        cache.set_disk_ceilings(1_000, u64::MAX);
        for key in [subscribed, idle] {
            cache.note_code_size(*key.code_hash(), 400);
            cache.record_access(key, 10, AccessType::Get, 0, |_| (0, 0));
        }
        let subs = |key: &ContractKey| (0, usize::from(*key == subscribed));
        let with_code_of = |key: &ContractKey| {
            ContractKey::from_id_and_code(ContractInstanceId::new([77; 32]), *key.code_hash())
        };
        assert!(cache.would_admit_remote_demand(&make_key(3), 10, 580, &subs));
        assert!(!cache.would_admit_remote_demand(&make_key(3), 10, 581, &subs));
        assert!(cache.would_admit_remote_demand(&with_code_of(&subscribed), 590, 400, &subs));
        assert!(cache.would_admit_remote_demand(&with_code_of(&idle), 190, 400, &subs));
        assert!(!cache.would_admit_remote_demand(&with_code_of(&idle), 191, 400, &subs));
    }
}
