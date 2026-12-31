//! Unified resource-aware hosting decision solver (#6636).
//!
//! Replaces the previous patchwork of separate eviction triggers (byte-budget
//! LRU, 150s-debounced resident-overhead rate-capped eviction, 7-day idle-TTL
//! with closer-co-host quorum, `#4861` cost-pressure eviction + quarantine, and
//! the OOM valve) with ONE unified multi-resource optimization decision:
//!
//! - **Objective**: minimize expected retrievability loss
//!   `B_i = lambda_i * (1 - P_alt(d_i))` subject to 6 resource constraints:
//!   disk bytes (state and code), resident memory overhead, update CPU rate, fan-out
//!   bandwidth rate, update message rate, and Tier-0 (unsubscribed) hosted
//!   contract count.
//! - **Subscription-first tiering**: unsubscribed contracts (Tier 0) are always
//!   evicted before downstream-subscribed contracts (Tier 1), which are always
//!   evicted before locally-subscribed contracts (Tier 2). Passive transit
//!   `AdmissionPolicy::Offer` can ONLY displace Tier 0 incumbents (never Tier 1
//!   or Tier 2, fixing `#4735`). Subscribed copies (Tier 1/2) are never counted
//!   against the Tier-0 count bound and never evicted by it.
//! - **Zero slack eviction**: when all 6 resource ceilings are satisfied, all
//!   shadow prices `p_r = 0.0` and ZERO contracts are evicted.
//! - **Lagrangian dual**: 8-pass coordinate ascent computes non-negative shadow
//!   prices `p_r >= 0` across all tight constraints, ranking candidates by
//!   ascending net value `score_i = B_i - sum_r p_r * C_{i,r}` with a
//!   deterministic key-byte tiebreak.
//! - **Bounded post-eviction cost history**: remembers recently evicted
//!   contracts' ongoing CPU/bandwidth/message costs (LRU cap 1024, 4-day decay)
//!   so high-cost storm contracts re-offered via transit GET/PUT are priced at
//!   their true resource cost instead of zero.

use std::cmp::Ordering;
use std::collections::{HashMap, VecDeque};
use std::time::Duration;

use freenet_stdlib::prelude::{CodeHash, ContractInstanceId, ContractKey};
use tokio::time::Instant;

use crate::ring::hosting::estimators::READ_RATE_DECAY_PER_SEC;

/// Number of resource constraints managed by the unified hosting decision.
pub const RESOURCE_AXIS_COUNT: usize = 6;

/// Number of subscription priority tiers (`Unsubscribed`, `DownstreamSubscribed`, `LocalSubscribed`).
pub const SUBSCRIPTION_TIER_COUNT: usize = 3;

/// Number of coordinate-ascent passes for Lagrangian dual shadow prices.
pub const DUAL_SOLVER_PASSES: usize = 8;

/// Maximum contracts retained in the bounded post-eviction cost history LRU.
pub const MAX_POST_EVICTION_COST_HISTORY: usize = 1024;

/// Minimum fraction of a soft ongoing cost-rate ceiling reserved for Tier 0
/// (unsubscribed) contracts when subscribed (Tier 1/2) contracts alone saturate
/// that soft axis. Prevents a single busy subscribed room on a gateway or
/// low-cap peer from shrinking Tier 0's soft headroom to zero, wiping quiet
/// near-key Tier 0 contracts, or blocking zero-cost transit offers.
pub const TIER0_SOFT_HEADROOM_FLOOR_FRAC: f64 = 0.20;

/// Resource axes: disk bytes, resident memory, update CPU, fanout BW, update msgs, Tier-0 count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(usize)]
pub enum ResourceAxis {
    /// On-disk footprint (bytes): state, parameters and a share of the code.
    DiskBytes = 0,
    /// Resident in-memory hosting overhead (`HOSTED_ENTRY_BYTES + interest_bytes`).
    ResidentMemBytes = 1,
    /// Sustained update execution CPU rate (microseconds / sec).
    UpdateCpuMicrosPerSec = 2,
    /// Sustained broadcast fan-out bandwidth rate (bytes / sec).
    FanoutBandwidthBytesPerSec = 3,
    /// Sustained broadcast update message rate (messages / sec).
    UpdateMsgRatePerSec = 4,
    /// Hard bound on the number of unsubscribed (Tier 0) hosted contracts,
    /// derived from protocol digest/advertisement limits. Subscribed (Tier 1/2)
    /// copies are never counted against this axis and never evicted by it.
    Tier0ContractCount = 5,
}

impl ResourceAxis {
    /// All 6 resource axes in index order.
    pub const ALL: [Self; RESOURCE_AXIS_COUNT] = [
        Self::DiskBytes,
        Self::ResidentMemBytes,
        Self::UpdateCpuMicrosPerSec,
        Self::FanoutBandwidthBytesPerSec,
        Self::UpdateMsgRatePerSec,
        Self::Tier0ContractCount,
    ];

    /// Numeric index into `[f64; RESOURCE_AXIS_COUNT]`.
    #[inline]
    pub const fn index(self) -> usize {
        self as usize
    }

    /// Whether this axis is a hard ceiling (`DiskBytes`, `ResidentMemBytes`,
    /// `Tier0ContractCount`) without the 20% soft-axis Tier-0 headroom floor.
    /// Soft ongoing cost-rate axes (`UpdateCpuMicrosPerSec`,
    /// `FanoutBandwidthBytesPerSec`, `UpdateMsgRatePerSec`) reserve
    /// [`TIER0_SOFT_HEADROOM_FLOOR_FRAC`] for Tier 0 when subscribed contracts
    /// saturate the soft ceiling.
    #[inline]
    pub const fn is_hard_capacity(self) -> bool {
        matches!(
            self,
            Self::DiskBytes | Self::ResidentMemBytes | Self::Tier0ContractCount
        )
    }

    /// Whether overflow on this axis may evict subscribed (Tier 1/2) contracts
    /// as a last resort (`DiskBytes` and `ResidentMemBytes` only). Both the
    /// soft ongoing cost-rate axes and the Tier-0 count bound shed only
    /// unsubscribed (Tier 0) contracts.
    #[inline]
    pub const fn can_evict_subscribed(self) -> bool {
        matches!(self, Self::DiskBytes | Self::ResidentMemBytes)
    }

    /// Whether subscribed (Tier 1/2) contracts consume capacity on this axis.
    /// False for `Tier0ContractCount`, which bounds unsubscribed contracts
    /// independently of how many contracts have active subscriptions.
    #[inline]
    pub const fn counts_subscribed(self) -> bool {
        !matches!(self, Self::Tier0ContractCount)
    }

    /// Stable label for telemetry and logs.
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DiskBytes => "disk_bytes",
            Self::ResidentMemBytes => "resident_mem_bytes",
            Self::UpdateCpuMicrosPerSec => "update_cpu_us_s",
            Self::FanoutBandwidthBytesPerSec => "fanout_bw_bytes_s",
            Self::UpdateMsgRatePerSec => "update_msgs_s",
            Self::Tier0ContractCount => "tier0_contract_count",
        }
    }
}

/// 6-axis resource usage or capacity vector.
pub type ResourceVec = [f64; RESOURCE_AXIS_COUNT];

/// Subscription priority tier (higher tier is strictly more protected).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum SubscriptionTier {
    /// No local client subscriptions and no downstream subscribers.
    Unsubscribed = 0,
    /// No local client subscriptions, at least one downstream peer subscriber.
    DownstreamSubscribed = 1,
    /// At least one local client subscription on this node.
    LocalSubscribed = 2,
}

impl SubscriptionTier {
    /// All 3 tiers in ascending protection order.
    pub const ALL: [Self; SUBSCRIPTION_TIER_COUNT] = [
        Self::Unsubscribed,
        Self::DownstreamSubscribed,
        Self::LocalSubscribed,
    ];

    /// Classify a contract from `(local_subs, downstream_subs)`.
    #[inline]
    pub const fn from_counts(local_subs: usize, downstream_subs: usize) -> Self {
        if local_subs > 0 {
            Self::LocalSubscribed
        } else if downstream_subs > 0 {
            Self::DownstreamSubscribed
        } else {
            Self::Unsubscribed
        }
    }

    /// Numeric index into `[u64; SUBSCRIPTION_TIER_COUNT]`.
    #[inline]
    pub const fn index(self) -> usize {
        self as usize
    }

    /// Stable label for telemetry and logs.
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unsubscribed => "unsubscribed",
            Self::DownstreamSubscribed => "downstream_subscribed",
            Self::LocalSubscribed => "local_subscribed",
        }
    }
}

/// One hosted contract candidate fed into the unified decision solver.
#[derive(Debug, Clone)]
pub struct DecisionItem {
    /// Contract key (also provides deterministic byte tiebreak).
    pub key: ContractKey,
    /// Subscription priority tier.
    pub tier: SubscriptionTier,
    /// Local client + delegate subscriber count for intra-tier ordering
    /// (strictly outranks `downstream_sub_count` for Sybil resistance).
    pub local_sub_count: usize,
    /// Downstream peer subscriber count for intra-tier ordering.
    pub downstream_sub_count: usize,
    /// Expected retrievability loss if evicted (`lambda_i * (1 - P_alt(d_i))`).
    pub benefit: f64,
    /// 6-axis resource cost vector `C_{i,r}`, without the contract's code.
    pub costs: ResourceVec,
    /// Size of the contract's code, or 0 if it is not to be charged to anyone.
    pub code_bytes: f64,
    /// The part of `code_bytes` that counts as this contract's cost on the
    /// `DiskBytes` axis; set by [`share_code`].
    pub code_share: f64,
    /// Whether this item is protected by the op-scoped backstop (currently
    /// being admitted/served in the triggering operation).
    pub protected: bool,
    /// Secondary deterministic tiebreak (least-recently-accessed first) used
    /// only when two items have identical `(tier, local_sub_count, downstream_sub_count, net_score)`.
    pub tiebreak_recency_seq: u64,
}

/// Output of the unified eviction solver.
#[derive(Debug, Clone, Default)]
pub struct EvictionPlan {
    /// Keys selected for eviction in exact victim order, paired with the
    /// dominant binding resource axis that drove each eviction.
    pub victims: Vec<(ContractKey, ResourceAxis)>,
    /// Final Lagrangian dual shadow prices `p_r >= 0`.
    pub shadow_prices: ResourceVec,
}

/// Sanitize a resource vector (replacing non-finite or negative entries with `0.0`).
#[inline]
pub fn sanitize_resource_vec(v: ResourceVec) -> ResourceVec {
    let mut out = [0.0; RESOURCE_AXIS_COUNT];
    for r in 0..RESOURCE_AXIS_COUNT {
        if v[r].is_finite() && v[r] > 0.0 {
            out[r] = v[r];
        }
    }
    out
}

/// Charge each code once: split evenly among the contracts of the strongest tier
/// that uses it, where contracts protected in this decision are the strongest.
/// The others are charged nothing for it, since evicting them does not free it.
///
/// Shares are whole bytes, rounded down, so that their sum is exact and never
/// more than the code.
pub fn share_code(items: &mut [DecisionItem]) {
    let strength = |item: &DecisionItem| (item.protected, item.tier);
    let mut users: HashMap<CodeHash, ((bool, SubscriptionTier), usize)> = HashMap::new();
    for item in items.iter().filter(|item| item.code_bytes > 0.0) {
        let (strongest, count) = users
            .entry(*item.key.code_hash())
            .or_insert((strength(item), 0));
        match strength(item).cmp(strongest) {
            Ordering::Greater => (*strongest, *count) = (strength(item), 1),
            Ordering::Equal => *count += 1,
            Ordering::Less => {}
        }
    }
    for item in items {
        item.code_share = match users.get(item.key.code_hash()) {
            Some((strongest, count)) if strength(item) == *strongest => {
                (item.code_bytes / *count as f64).floor()
            }
            _ => 0.0,
        };
    }
}

/// Which codes are still in use while a decision evicts contracts one by one.
/// A code takes up disk until the last contract that uses it goes.
struct CodeInUse {
    /// Per code, the contracts left that use it and what they were charged.
    codes: HashMap<CodeHash, (usize, f64)>,
    /// What is charged for all codes still in use.
    charged: f64,
}

impl CodeInUse {
    fn new<'a>(items: impl IntoIterator<Item = &'a DecisionItem>) -> Self {
        let mut codes = HashMap::new();
        let mut total = 0.0;
        for item in items {
            let (users, charged) = codes.entry(*item.key.code_hash()).or_insert((0, 0.0));
            *users += 1;
            *charged += item.code_share;
            total += item.code_share;
        }
        Self {
            codes,
            charged: total,
        }
    }

    /// Evict `item`. Returns the code bytes that frees.
    fn release(&mut self, item: &DecisionItem) -> f64 {
        let Some((users, charged)) = self.codes.get_mut(item.key.code_hash()) else {
            return 0.0;
        };
        *users = users.saturating_sub(1);
        if *users > 0 {
            return 0.0;
        }
        self.charged -= *charged;
        *charged
    }

    /// Undo the eviction of `item` if its code is still in use.
    fn rejoin(&mut self, item: &DecisionItem) -> bool {
        match self.codes.get_mut(item.key.code_hash()) {
            Some((users, _)) if *users > 0 => {
                *users += 1;
                true
            }
            _ => false,
        }
    }
}

/// Effective cost of `item` on `axis`: [`cost_without_code`], plus its share of
/// its code on the `DiskBytes` axis.
#[inline]
fn effective_cost(axis: ResourceAxis, item: &DecisionItem) -> f64 {
    let code = match axis {
        ResourceAxis::DiskBytes => item.code_share,
        ResourceAxis::ResidentMemBytes
        | ResourceAxis::UpdateCpuMicrosPerSec
        | ResourceAxis::FanoutBandwidthBytesPerSec
        | ResourceAxis::UpdateMsgRatePerSec
        | ResourceAxis::Tier0ContractCount => 0.0,
    };
    cost_without_code(axis, item) + code
}

/// `0.0` for subscribed items on axes that never count subscribed copies
/// (`Tier0ContractCount`), sanitized non-negative otherwise.
#[inline]
fn cost_without_code(axis: ResourceAxis, item: &DecisionItem) -> f64 {
    if !axis.counts_subscribed() && item.tier != SubscriptionTier::Unsubscribed {
        return 0.0;
    }
    let c = item.costs[axis.index()];
    if c.is_finite() && c > 0.0 { c } else { 0.0 }
}

/// Compute aggregate resource usage across `items`.
pub fn total_usage(items: &[DecisionItem]) -> ResourceVec {
    let mut sum = [0.0; RESOURCE_AXIS_COUNT];
    for item in items {
        for axis in ResourceAxis::ALL {
            sum[axis.index()] += effective_cost(axis, item);
        }
    }
    sum
}

/// Effective capacity available to Tier 0 (unsubscribed) contracts on `axis`
/// after accounting for `pinned_usage` (Tier 1/2 + protected items).
///
/// For hard capacity ceilings (`DiskBytes`, `ResidentMemBytes`,
/// `Tier0ContractCount`), pinned usage consumes real storage/memory/slots
/// directly (`(cap - pinned_usage).max(0.0)`), with `Tier0ContractCount`
/// counting only protected Tier-0 items because subscribed items have
/// `effective_cost == 0.0`. For soft ongoing cost-rate ceilings
/// (`UpdateCpuMicrosPerSec`, `FanoutBandwidthBytesPerSec`,
/// `UpdateMsgRatePerSec`), Tier 1/2 contracts are exempt from soft eviction,
/// so Tier 0 retains at least `TIER0_SOFT_HEADROOM_FLOOR_FRAC * cap` of
/// headroom. That way a busy subscribed River room cannot collapse Tier 0's
/// soft budget to zero and wipe unrelated low-rate Tier 0 contracts.
#[inline]
pub fn tier0_axis_capacity(axis: ResourceAxis, cap: f64, pinned_usage: f64) -> f64 {
    if !cap.is_finite() || cap < 0.0 {
        return cap;
    }
    let rem = (cap - pinned_usage.max(0.0)).max(0.0);
    if axis.is_hard_capacity() {
        rem
    } else {
        rem.max(cap * TIER0_SOFT_HEADROOM_FLOOR_FRAC)
    }
}

/// Whether every finite non-negative capacity constraint is satisfied.
/// Unconstrained axes are represented by `f64::INFINITY` (or negative values).
#[inline]
pub fn within_capacities(usage: &ResourceVec, capacities: &ResourceVec) -> bool {
    for (&used, &cap) in usage.iter().zip(capacities) {
        if cap.is_finite() && cap >= 0.0 && used > cap {
            return false;
        }
    }
    true
}

/// Solve non-negative Lagrangian dual shadow prices `p_r >= 0` over `items`
/// using [`DUAL_SOLVER_PASSES`] passes of exact 1D coordinate ascent.
///
/// For each axis `r` with finite non-negative capacity `Cap_r`:
/// given other prices `p_{-r}`, item `i` with `C_{i,r} > 0` has residual net
/// value `rem_i = B_i - sum_{k != r} p_k * C_{i,k}` and break-even price
/// `ratio_i = rem_i / C_{i,r}`. Sorting active items by descending `ratio_i`,
/// the minimum `p_r >= 0` that keeps total `C_{i,r} <= Cap_r` is the break-even
/// ratio of the first item that pushes cumulative usage over `Cap_r` (clamped at
/// `0.0` when all positive-residual items already fit).
pub fn solve_dual_prices(items: &[DecisionItem], capacities: &ResourceVec) -> ResourceVec {
    let usage = total_usage(items);
    if within_capacities(&usage, capacities) {
        return [0.0; RESOURCE_AXIS_COUNT];
    }

    let mut prices = [0.0; RESOURCE_AXIS_COUNT];
    let mut ratios: Vec<(f64, f64)> = Vec::with_capacity(items.len());

    for _pass in 0..DUAL_SOLVER_PASSES {
        let mut changed = false;
        for axis in ResourceAxis::ALL {
            let r = axis.index();
            let cap = capacities[r];
            if !cap.is_finite() || cap < 0.0 || usage[r] <= cap {
                prices[r] = 0.0;
                continue;
            }
            ratios.clear();
            let mut protected_use = 0.0;
            for item in items {
                let c_r = effective_cost(axis, item);
                if c_r <= 0.0 {
                    continue;
                }
                if item.protected {
                    protected_use += c_r;
                    continue;
                }
                let mut other_cost = 0.0;
                for other_axis in ResourceAxis::ALL {
                    let k = other_axis.index();
                    let price_k = prices[k];
                    let cost_k = effective_cost(other_axis, item);
                    if k != r && price_k > 0.0 && cost_k > 0.0 {
                        let term = price_k * cost_k;
                        if term.is_finite() {
                            other_cost += term;
                        }
                    }
                }
                let rem = if item.benefit.is_finite() {
                    item.benefit - other_cost
                } else {
                    0.0
                };
                if rem > 0.0 {
                    let ratio = rem / c_r;
                    if ratio.is_finite() {
                        ratios.push((ratio, c_r));
                    }
                }
            }
            let avail = (cap - protected_use).max(0.0);
            ratios.sort_by(|a, b| b.0.total_cmp(&a.0));
            let mut acc = 0.0;
            let mut new_price = 0.0;
            for &(ratio, c_r) in &ratios {
                if acc + c_r <= avail {
                    acc += c_r;
                } else {
                    new_price = ratio.max(0.0);
                    break;
                }
            }
            if !new_price.is_finite() {
                new_price = 0.0;
            }
            if (new_price - prices[r]).abs() > 1e-12 * (1.0 + prices[r].abs()) {
                changed = true;
            }
            prices[r] = new_price;
        }
        if !changed {
            break;
        }
    }

    prices
}

/// Net score `B_i - sum_r p_r * effective_cost(r, item)` for an item under
/// shadow prices `p`, ensuring axes that never count subscribed copies
/// (`Tier0ContractCount`) contribute `0.0` for Tier 1/2 items even if a direct
/// caller populated a non-zero raw cost.
#[inline]
fn item_effective_net_score(item: &DecisionItem, prices: &ResourceVec) -> f64 {
    let b = if item.benefit.is_finite() {
        item.benefit
    } else {
        0.0
    };
    let mut penalty = 0.0;
    for axis in ResourceAxis::ALL {
        let price = prices[axis.index()];
        let cost = effective_cost(axis, item);
        if price.is_finite() && price > 0.0 && cost > 0.0 {
            let term = price * cost;
            if term.is_finite() {
                penalty += term;
            }
        }
    }
    b - penalty
}

/// Net score `B_i - sum_r p_r * C_{i,r}` for an item under shadow prices `p`.
/// Skips zero factors so `0.0 * inf` can never form `NaN`.
#[inline]
pub fn item_net_score(benefit: f64, costs: &ResourceVec, prices: &ResourceVec) -> f64 {
    let b = if benefit.is_finite() { benefit } else { 0.0 };
    let mut penalty = 0.0;
    for (&price, &cost) in prices.iter().zip(costs) {
        if price.is_finite() && price > 0.0 && cost.is_finite() && cost > 0.0 {
            let term = price * cost;
            if term.is_finite() {
                penalty += term;
            }
        }
    }
    b - penalty
}

/// Plan evictions to bring `items` within `capacities`.
///
/// Guarantees:
/// 1. **Zero slack eviction**: if all hard ceilings are satisfied across all
///    items and all soft ceilings are satisfied for Tier 0 against
///    [`tier0_axis_capacity`], returns an empty victim list and zero shadow
///    prices.
/// 2. **Op-scoped backstop**: never evicts an item with `protected == true`.
/// 3. **Subscription-first tiering**: evicts strictly in ascending
///    `(tier, local_sub_count, downstream_sub_count, score_i, tiebreak_recency_seq, key_bytes)`
///    order so Tier 0 (unsubscribed) is always exhausted before Tier 1
///    (downstream-subscribed), and Tier 1 before Tier 2 (locally-subscribed).
/// 4. **Soft-axis and Tier-0-count protection for subscribed contracts**:
///    Tier 1/2 contracts are only evicted as a last resort on hard physical
///    capacity axes (`DiskBytes`, `ResidentMemBytes`), never for soft ongoing
///    cost-rate axes or `Tier0ContractCount`.
/// 5. **Targeted shedding**: only evicts an item if it actually relieves at
///    least one currently overloaded axis it is permitted to relieve.
/// 6. **Shared code**: a code counts as freed only once every contract that
///    uses it is a victim. Victims whose code stays are spared again if the
///    others make enough room without them.
/// 7. **Own clients**: locally-subscribed contracts (Tier 2) are not evicted
///    for code. On the `DiskBytes` axis they go only if state and parameters
///    alone exceed the capacity, so not for the code of a contract that is just
///    being admitted.
pub fn plan_evictions(items: &[DecisionItem], capacities: &ResourceVec) -> EvictionPlan {
    let mut total_use = total_usage(items);
    let mut tier0_use = [0.0; RESOURCE_AXIS_COUNT];
    let mut pinned_use = [0.0; RESOURCE_AXIS_COUNT];
    for item in items {
        if item.tier == SubscriptionTier::Unsubscribed && !item.protected {
            for axis in ResourceAxis::ALL {
                tier0_use[axis.index()] += effective_cost(axis, item);
            }
        } else {
            for axis in ResourceAxis::ALL {
                pinned_use[axis.index()] += effective_cost(axis, item);
            }
        }
    }

    let mut tier0_caps = *capacities;
    for axis in ResourceAxis::ALL {
        let r = axis.index();
        tier0_caps[r] = tier0_axis_capacity(axis, capacities[r], pinned_use[r]);
    }

    let any_hard_physical_over = ResourceAxis::ALL.iter().any(|axis| {
        if !axis.can_evict_subscribed() {
            return false;
        }
        let r = axis.index();
        let cap = capacities[r];
        cap.is_finite() && cap >= 0.0 && total_use[r] > cap
    });
    let any_tier0_only_over = ResourceAxis::ALL.iter().any(|axis| {
        if axis.can_evict_subscribed() {
            return false;
        }
        let r = axis.index();
        let cap = tier0_caps[r];
        cap.is_finite() && cap >= 0.0 && tier0_use[r] > cap
    });
    if !any_hard_physical_over && !any_tier0_only_over {
        return EvictionPlan::default();
    }

    let tier0_items: Vec<DecisionItem> = items
        .iter()
        .filter(|i| i.tier == SubscriptionTier::Unsubscribed && !i.protected)
        .cloned()
        .collect();
    let tier0_can_resolve_hard = ResourceAxis::ALL.iter().all(|axis| {
        if !axis.can_evict_subscribed() {
            return true;
        }
        let r = axis.index();
        let cap = capacities[r];
        !cap.is_finite() || cap < 0.0 || pinned_use[r] <= cap
    });
    let shadow_prices = if tier0_can_resolve_hard {
        solve_dual_prices(&tier0_items, &tier0_caps)
    } else {
        // Hard-capacity overflow involving subscribed Tier 1/2 items: price ONLY
        // the hard physical axes over the non-Tier-0 items (Tier 0 items are
        // shed unconditionally before Tier 1/2, and Tier 1/2 are exempt from
        // soft ongoing cost axes and the Tier-0 count bound).
        let mut hard_only_caps = [f64::INFINITY; RESOURCE_AXIS_COUNT];
        for axis in ResourceAxis::ALL {
            if axis.can_evict_subscribed() {
                hard_only_caps[axis.index()] = capacities[axis.index()];
            }
        }
        let non_tier0_items: Vec<DecisionItem> = items
            .iter()
            .filter(|i| i.tier != SubscriptionTier::Unsubscribed || i.protected)
            .cloned()
            .collect();
        solve_dual_prices(&non_tier0_items, &hard_only_caps)
    };

    // Rank all non-protected candidates deterministically.
    let mut ranked: Vec<usize> = items
        .iter()
        .enumerate()
        .filter_map(|(idx, item)| (!item.protected).then_some(idx))
        .collect();

    ranked.sort_by(|&a_idx, &b_idx| {
        let a = &items[a_idx];
        let b = &items[b_idx];
        let score_a = item_effective_net_score(a, &shadow_prices);
        let score_b = item_effective_net_score(b, &shadow_prices);
        a.tier
            .cmp(&b.tier)
            .then_with(|| a.local_sub_count.cmp(&b.local_sub_count))
            .then_with(|| a.downstream_sub_count.cmp(&b.downstream_sub_count))
            .then_with(|| score_a.total_cmp(&score_b))
            .then_with(|| a.tiebreak_recency_seq.cmp(&b.tiebreak_recency_seq))
            .then_with(|| a.key.as_bytes().cmp(b.key.as_bytes()))
    });

    let mut code_in_use = CodeInUse::new(items);
    let mut victims: Vec<(usize, ResourceAxis)> = Vec::new();
    for idx in ranked {
        let item = &items[idx];
        let is_subscribed = item.tier != SubscriptionTier::Unsubscribed;
        // Find the dominant overloaded axis that this item is permitted to relieve.
        let mut dom: Option<(ResourceAxis, f64)> = None;
        for axis in ResourceAxis::ALL {
            let r = axis.index();
            let on_disk = axis == ResourceAxis::DiskBytes;
            // A contract that takes no disk itself can still keep a code there
            // that is charged to a stronger tier.
            let holds_code = on_disk && item.code_bytes > 0.0;
            if effective_cost(axis, item) <= 0.0 && !holds_code {
                continue;
            }
            if axis.can_evict_subscribed() {
                let cap = capacities[r];
                let used = if on_disk && item.tier == SubscriptionTier::LocalSubscribed {
                    total_use[r] - code_in_use.charged
                } else {
                    total_use[r]
                };
                if cap.is_finite() && cap >= 0.0 && used > cap {
                    let ratio = (used - cap) / cap.max(1.0);
                    if dom.is_none_or(|(_, best)| ratio > best) {
                        dom = Some((axis, ratio));
                    }
                }
            } else if !is_subscribed {
                let cap = tier0_caps[r];
                if cap.is_finite() && cap >= 0.0 && tier0_use[r] > cap {
                    // Normalize excess against the axis's real capacity
                    // `capacities[r]` (matching the hard physical branch above),
                    // so pinned/protected usage reducing `tier0_caps[r]` does not
                    // inflate `Tier0ContractCount` or soft-axis overload ratios
                    // above a simultaneously tied physical ceiling (e.g. the
                    // 64 MiB resident-memory floor == 8,192 * 8 KiB).
                    let ratio = (tier0_use[r] - cap) / capacities[r].max(1.0);
                    if dom.is_none_or(|(_, best)| ratio > best) {
                        dom = Some((axis, ratio));
                    }
                }
            }
        }
        let Some((dom_axis, _)) = dom else {
            continue;
        };
        for axis in ResourceAxis::ALL {
            let r = axis.index();
            let cost = cost_without_code(axis, item);
            total_use[r] = (total_use[r] - cost).max(0.0);
            if !is_subscribed {
                tier0_use[r] = (tier0_use[r] - cost).max(0.0);
            }
        }
        let disk = ResourceAxis::DiskBytes.index();
        total_use[disk] = (total_use[disk] - code_in_use.release(item)).max(0.0);
        victims.push((idx, dom_axis));
    }

    // Strongest first, spare victims whose code stays for other contracts.
    let all_fit = |total: &ResourceVec, tier0: &ResourceVec| {
        ResourceAxis::ALL.iter().all(|axis| {
            let r = axis.index();
            let (used, cap) = if axis.can_evict_subscribed() {
                (total[r], capacities[r])
            } else {
                (tier0[r], tier0_caps[r])
            };
            !cap.is_finite() || cap < 0.0 || used <= cap
        })
    };
    for pos in (0..victims.len()).rev() {
        let item = &items[victims[pos].0];
        if item.code_bytes <= 0.0 {
            continue;
        }
        let (mut total, mut tier0) = (total_use, tier0_use);
        for axis in ResourceAxis::ALL {
            let cost = cost_without_code(axis, item);
            total[axis.index()] += cost;
            if item.tier == SubscriptionTier::Unsubscribed {
                tier0[axis.index()] += cost;
            }
        }
        if all_fit(&total, &tier0) && code_in_use.rejoin(item) {
            (total_use, tier0_use) = (total, tier0);
            victims.remove(pos);
        }
    }

    EvictionPlan {
        victims: victims
            .into_iter()
            .map(|(idx, axis)| (items[idx].key, axis))
            .collect(),
        shadow_prices,
    }
}

/// Evaluate whether a passive transit `AdmissionPolicy::Offer` for `candidate`
/// should be admitted without displacing any subscribed incumbent (Tier 1 or 2)
/// or any equal-or-higher-value Tier 0 incumbent (#4735, #6636).
///
/// Enforces:
/// 1. **§5.4 single-item ceiling guard**: decline if `candidate.costs[r] > cap[r]`
///    on any finite non-negative axis.
/// 2. **Slack fast path**: admit immediately if all hard axes fit within `cap`
///    and every soft axis where `candidate.costs[r] > 0.0` fits within
///    [`tier0_axis_capacity`]. A zero-cost candidate on a soft axis is never
///    blocked by already-overloaded soft-axis traffic.
/// 3. **Unsubscribed-only headroom**: decline if evicting ALL Tier 0 incumbents
///    still cannot fit `candidate` on hard axes (never displaces Tier 1/2!) or
///    if `candidate`'s own positive soft cost exceeds `tier0_axis_capacity`.
/// 4. **Marginal value test**: when eviction of Tier 0 incumbents is required,
///    solve dual prices across Tier 0 + `candidate` and admit ONLY if evicting
///    Tier 0 incumbents with strictly lower net score (`score < cand_score`)
///    makes room on every hard axis and every soft axis with positive candidate
///    cost, preventing churn loops on ties or weaker offers.
pub fn evaluate_offer(
    incumbents: &[DecisionItem],
    candidate: &DecisionItem,
    capacities: &ResourceVec,
) -> bool {
    // Its share is all of a new code, and nothing of one that is here already.
    let mut cand_costs = sanitize_resource_vec(candidate.costs);
    cand_costs[ResourceAxis::DiskBytes.index()] += candidate.code_share;

    // 1. Single-item feasibility guard (§5.4).
    for (&cap, &cost) in capacities.iter().zip(&cand_costs) {
        if cap.is_finite() && cap >= 0.0 && cost > cap {
            return false;
        }
    }

    let mut pinned_usage = [0.0; RESOURCE_AXIS_COUNT];
    let mut tier0_usage = [0.0; RESOURCE_AXIS_COUNT];
    for item in incumbents {
        if item.tier != SubscriptionTier::Unsubscribed || item.protected {
            for axis in ResourceAxis::ALL {
                pinned_usage[axis.index()] += effective_cost(axis, item);
            }
        } else {
            for axis in ResourceAxis::ALL {
                tier0_usage[axis.index()] += effective_cost(axis, item);
            }
        }
    }

    let mut adj_cap = *capacities;
    for axis in ResourceAxis::ALL {
        let r = axis.index();
        adj_cap[r] = tier0_axis_capacity(axis, capacities[r], pinned_usage[r]);
    }

    let offer_fits = |tier0_plus_cand: &ResourceVec| -> bool {
        for axis in ResourceAxis::ALL {
            let r = axis.index();
            let cap = adj_cap[r];
            if !cap.is_finite() || cap < 0.0 {
                continue;
            }
            // A zero-cost candidate on a soft cost-rate axis cannot worsen that
            // axis, so never let pre-existing soft traffic block it.
            if !axis.is_hard_capacity() && cand_costs[r] <= 0.0 {
                continue;
            }
            if tier0_plus_cand[r] > cap {
                return false;
            }
        }
        true
    };

    // 2. Slack fast path: fits without evicting anything.
    let mut projected_tier0 = tier0_usage;
    for (proj, &cost) in projected_tier0.iter_mut().zip(&cand_costs) {
        *proj += cost;
    }
    // Check pinned hard capacity directly (in case pinned items already exceed hard cap).
    let pinned_hard_ok = ResourceAxis::ALL.iter().all(|axis| {
        if !axis.is_hard_capacity() {
            return true;
        }
        let r = axis.index();
        let cap = capacities[r];
        !cap.is_finite() || cap < 0.0 || pinned_usage[r] + cand_costs[r] <= cap
    });
    if !pinned_hard_ok {
        return false;
    }
    if offer_fits(&projected_tier0) {
        return true;
    }

    // 3. Unsubscribed-only headroom: evicting ALL Tier 0 incumbents must fit candidate.
    if !offer_fits(&cand_costs) {
        return false;
    }

    // 4. Solve dual prices over Tier 0 incumbents + candidate and check whether
    //    evicting strictly weaker Tier 0 incumbents (`score < cand_score`)
    //    satisfies all applicable ceilings.
    let mut tier0_plus: Vec<DecisionItem> = incumbents
        .iter()
        .filter(|i| i.tier == SubscriptionTier::Unsubscribed && !i.protected)
        .cloned()
        .collect();
    let mut cand = candidate.clone();
    cand.costs = cand_costs;
    cand.code_share = 0.0;
    cand.tier = SubscriptionTier::Unsubscribed;
    cand.local_sub_count = 0;
    cand.downstream_sub_count = 0;
    cand.protected = false;
    tier0_plus.push(cand);

    let prices = solve_dual_prices(&tier0_plus, &adj_cap);
    let cand_score = item_net_score(candidate.benefit, &cand_costs, &prices);

    let mut rem_usage = projected_tier0;
    let mut weaker: Vec<&DecisionItem> = tier0_plus[..tier0_plus.len() - 1]
        .iter()
        .filter(|i| item_effective_net_score(i, &prices) < cand_score)
        .collect();
    weaker.sort_by(|a, b| {
        let sa = item_effective_net_score(a, &prices);
        let sb = item_effective_net_score(b, &prices);
        sa.total_cmp(&sb)
            .then_with(|| a.tiebreak_recency_seq.cmp(&b.tiebreak_recency_seq))
            .then_with(|| a.key.as_bytes().cmp(b.key.as_bytes()))
    });
    // Counts the candidate, so that code it shares with the victims stays.
    let mut code_in_use = CodeInUse::new(&tier0_plus);
    for victim in weaker {
        if offer_fits(&rem_usage) {
            return true;
        }
        for axis in ResourceAxis::ALL {
            let r = axis.index();
            rem_usage[r] = (rem_usage[r] - cost_without_code(axis, victim)).max(0.0);
        }
        let disk = ResourceAxis::DiskBytes.index();
        rem_usage[disk] = (rem_usage[disk] - code_in_use.release(victim)).max(0.0);
    }
    offer_fits(&rem_usage)
}

/// Bounded LRU memory of ongoing cost rates `(cpu_us/s, fanout_bw/s, msgs/s)`
/// observed for recently evicted contracts (#6636).
///
/// Replaces the binary `#4861` quarantine: if a high-cost storm contract is
/// evicted and immediately re-offered on a transit path, `evaluate_offer` sees
/// its decayed prior cost vector instead of treating it as zero-cost.
#[derive(Debug, Clone)]
pub struct PostEvictionCostHistory {
    entries: VecDeque<EvictedCostRecord>,
}

#[derive(Debug, Clone, Copy)]
struct EvictedCostRecord {
    id: ContractInstanceId,
    evicted_at: Instant,
    cpu_us_per_sec: f64,
    fanout_bw_bytes_per_sec: f64,
    msg_rate_per_sec: f64,
}

impl Default for PostEvictionCostHistory {
    fn default() -> Self {
        Self::new()
    }
}

impl PostEvictionCostHistory {
    /// Empty bounded history.
    pub fn new() -> Self {
        Self {
            entries: VecDeque::new(),
        }
    }

    /// Record ongoing cost rates for an evicted contract (ignoring all-zero
    /// cost contracts so storm history is not diluted by quiet evictions).
    pub fn record(
        &mut self,
        id: ContractInstanceId,
        now: Instant,
        cpu_us_per_sec: f64,
        fanout_bw_bytes_per_sec: f64,
        msg_rate_per_sec: f64,
    ) {
        let cpu = if cpu_us_per_sec.is_finite() && cpu_us_per_sec > 0.0 {
            cpu_us_per_sec
        } else {
            0.0
        };
        let bw = if fanout_bw_bytes_per_sec.is_finite() && fanout_bw_bytes_per_sec > 0.0 {
            fanout_bw_bytes_per_sec
        } else {
            0.0
        };
        let msgs = if msg_rate_per_sec.is_finite() && msg_rate_per_sec > 0.0 {
            msg_rate_per_sec
        } else {
            0.0
        };
        if cpu == 0.0 && bw == 0.0 && msgs == 0.0 {
            return;
        }
        if let Some(pos) = self.entries.iter().position(|e| e.id == id) {
            self.entries.remove(pos);
        }
        if self.entries.len() >= MAX_POST_EVICTION_COST_HISTORY {
            self.entries.pop_front();
        }
        self.entries.push_back(EvictedCostRecord {
            id,
            evicted_at: now,
            cpu_us_per_sec: cpu,
            fanout_bw_bytes_per_sec: bw,
            msg_rate_per_sec: msgs,
        });
    }

    /// Look up decayed remembered cost rates `(cpu_us/s, fanout_bw/s, msgs/s)`
    /// for `id` at `now` (half-life = `H = 4 days`). Returns `(0.0, 0.0, 0.0)`
    /// if absent or decayed below negligible epsilon.
    pub fn lookup_decayed(&self, id: &ContractInstanceId, now: Instant) -> (f64, f64, f64) {
        let Some(rec) = self.entries.iter().rev().find(|e| e.id == *id) else {
            return (0.0, 0.0, 0.0);
        };
        let dt = now.saturating_duration_since(rec.evicted_at).as_secs_f64();
        let w = (-READ_RATE_DECAY_PER_SEC * dt).exp();
        if w < 1e-4 {
            return (0.0, 0.0, 0.0);
        }
        (
            rec.cpu_us_per_sec * w,
            rec.fanout_bw_bytes_per_sec * w,
            rec.msg_rate_per_sec * w,
        )
    }

    /// Drop any remembered entry once the contract is admitted again (live
    /// meters take over).
    pub fn remove(&mut self, id: &ContractInstanceId) {
        if let Some(pos) = self.entries.iter().position(|e| e.id == *id) {
            self.entries.remove(pos);
        }
    }

    /// Prune entries older than `max_age`.
    pub fn prune_older_than(&mut self, now: Instant, max_age: Duration) {
        self.entries
            .retain(|e| now.saturating_duration_since(e.evicted_at) <= max_age);
    }

    /// Current entry count.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether the history is empty.
    #[allow(dead_code)]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use freenet_stdlib::prelude::CodeHash;

    fn key(id_byte: u8) -> ContractKey {
        ContractKey::from_id_and_code(
            ContractInstanceId::new([id_byte; 32]),
            CodeHash::new([id_byte.wrapping_add(1); 32]),
        )
    }

    fn item(id: u8, tier: SubscriptionTier, benefit: f64, costs5: [f64; 5]) -> DecisionItem {
        let (local_sub_count, downstream_sub_count) = match tier {
            SubscriptionTier::Unsubscribed => (0, 0),
            SubscriptionTier::DownstreamSubscribed => (0, 1),
            SubscriptionTier::LocalSubscribed => (1, 0),
        };
        let tier0_count = if tier == SubscriptionTier::Unsubscribed {
            1.0
        } else {
            0.0
        };
        DecisionItem {
            key: key(id),
            tier,
            local_sub_count,
            downstream_sub_count,
            benefit,
            costs: [
                costs5[0],
                costs5[1],
                costs5[2],
                costs5[3],
                costs5[4],
                tier0_count,
            ],
            code_bytes: 0.0,
            code_share: 0.0,
            protected: false,
            tiebreak_recency_seq: 0,
        }
    }

    fn caps5(c: [f64; 5]) -> ResourceVec {
        [c[0], c[1], c[2], c[3], c[4], f64::INFINITY]
    }

    /// `item` with a code of `code_bytes` identified by `code`.
    fn coded(id: u8, tier: SubscriptionTier, benefit: f64, code: u8, bytes: f64) -> DecisionItem {
        let mut coded = item(id, tier, benefit, [1.0, 0.0, 0.0, 0.0, 0.0]);
        coded.key = ContractKey::from_id_and_code(
            ContractInstanceId::new([id; 32]),
            CodeHash::new([code; 32]),
        );
        coded.code_bytes = bytes;
        coded
    }

    fn victims_within(disk: f64, items: &mut [DecisionItem]) -> Vec<ContractKey> {
        share_code(items);
        let inf = f64::INFINITY;
        let plan = plan_evictions(items, &caps5([disk, inf, inf, inf, inf]));
        plan.victims.into_iter().map(|(key, _)| key).collect()
    }

    #[test]
    fn a_code_is_charged_once_to_its_strongest_users() {
        use SubscriptionTier::*;
        let mut items = [
            coded(1, Unsubscribed, 1.0, 9, 100.0),
            coded(2, DownstreamSubscribed, 1.0, 9, 100.0),
            coded(3, DownstreamSubscribed, 1.0, 9, 100.0),
            coded(4, Unsubscribed, 1.0, 8, 30.0),
        ];
        share_code(&mut items);
        assert_eq!(
            items.each_ref().map(|i| i.code_share),
            [0.0, 50.0, 50.0, 30.0]
        );
        assert_eq!(total_usage(&items)[0], 134.0);

        // Protected in this decision, so evicting the others frees nothing.
        items[0].protected = true;
        share_code(&mut items);
        assert_eq!(
            items.each_ref().map(|i| i.code_share),
            [100.0, 0.0, 0.0, 30.0]
        );
    }

    #[test]
    fn shared_code_is_freed_with_its_last_user() {
        use SubscriptionTier::*;
        let shared = |id| coded(id, Unsubscribed, 1.0, 9, 90.0);
        let mut items = [shared(1), shared(2), shared(3)];
        assert_eq!(victims_within(50.0, &mut items).len(), 3);
        assert_eq!(victims_within(92.0, &mut items).len(), 1, "state is enough");
        assert!(victims_within(93.0, &mut items).is_empty());
    }

    /// Copies whose code stays, because another contract keeps it, are evicted
    /// only if their state is needed.
    #[test]
    fn copies_whose_code_stays_are_spared() {
        use SubscriptionTier::*;
        let mut items = [
            coded(1, Unsubscribed, 0.1, 9, 90.0),
            coded(2, Unsubscribed, 0.1, 9, 90.0),
            coded(3, Unsubscribed, 1000.0, 9, 90.0),
            coded(4, Unsubscribed, 100.0, 8, 60.0),
        ];
        assert_eq!(victims_within(100.0, &mut items), [items[3].key]);
    }

    /// A contract without state or parameters has no cost of its own on disk, but
    /// the code it shares is freed only if it goes too.
    #[test]
    fn an_empty_contract_goes_with_the_code_it_shares() {
        use SubscriptionTier::*;
        let mut empty = coded(1, Unsubscribed, 1.0, 9, 90.0);
        empty.costs[0] = 0.0;
        let mut items = [
            empty,
            coded(2, DownstreamSubscribed, 1.0, 9, 90.0),
            coded(3, LocalSubscribed, 1.0, 7, 0.0),
        ];
        let both = [items[0].key, items[1].key];
        assert_eq!(victims_within(60.0, &mut items), both);
        assert!(victims_within(92.0, &mut items).is_empty());

        // Spared if its code stays anyway.
        items[1].protected = true;
        items[2] = coded(3, DownstreamSubscribed, 1.0, 8, 5.0);
        assert_eq!(victims_within(92.0, &mut items), [items[2].key]);
    }

    #[test]
    fn own_clients_contracts_do_not_go_for_code_being_admitted() {
        use SubscriptionTier::*;
        let mut incoming = coded(1, Unsubscribed, 1.0, 9, 90.0);
        incoming.protected = true;
        let own = |id| coded(id, LocalSubscribed, 1.0, id, 0.0);
        let mut items = [
            incoming,
            coded(2, Unsubscribed, 1.0, 8, 9.0),
            own(3),
            own(4),
        ];
        assert_eq!(victims_within(50.0, &mut items), [items[1].key]);
        assert_eq!(victims_within(2.0, &mut items).len(), 2, "for their state");
    }

    #[test]
    fn an_offer_is_charged_for_its_code_only_if_it_is_new() {
        use SubscriptionTier::*;
        let inf = f64::INFINITY;
        let mut hosted = [coded(1, DownstreamSubscribed, 1.0, 9, 90.0)];
        share_code(&mut hosted);
        let offer = |code, share| DecisionItem {
            code_share: share,
            ..coded(2, Unsubscribed, 1.0, code, share)
        };
        let caps = caps5([100.0, inf, inf, inf, inf]);
        assert!(evaluate_offer(&hosted, &offer(9, 0.0), &caps));
        assert!(evaluate_offer(&hosted, &offer(8, 8.0), &caps));
        assert!(!evaluate_offer(&hosted, &offer(8, 9.0), &caps));

        // Evicting the only other user of its code would not free that code.
        let mut weak = [coded(1, Unsubscribed, 0.0, 9, 99.0)];
        share_code(&mut weak);
        let caps = caps5([99.0, inf, inf, inf, inf]);
        assert!(!evaluate_offer(&weak, &offer(9, 0.0), &caps));
        assert!(evaluate_offer(&weak, &offer(8, 50.0), &caps));
    }

    #[test]
    fn zero_slack_evictions_when_all_capacities_have_headroom() {
        let caps = caps5([1000.0, 1000.0, 1000.0, 1000.0, 1000.0]);
        let items = vec![
            item(
                1,
                SubscriptionTier::Unsubscribed,
                0.001,
                [100.0, 10.0, 0.0, 0.0, 0.0],
            ),
            item(
                2,
                SubscriptionTier::Unsubscribed,
                0.002,
                [200.0, 10.0, 0.0, 0.0, 0.0],
            ),
        ];
        let plan = plan_evictions(&items, &caps);
        assert!(plan.victims.is_empty(), "must never evict under slack");
        assert_eq!(plan.shadow_prices, [0.0; RESOURCE_AXIS_COUNT]);
    }

    #[test]
    fn subscription_tier_ordering_protects_subscribed_over_high_benefit_unsubscribed() {
        let caps = caps5([100.0, 1000.0, 1000.0, 1000.0, 1000.0]);
        let items = vec![
            item(
                1,
                SubscriptionTier::LocalSubscribed,
                0.0001,
                [60.0, 10.0, 0.0, 0.0, 0.0],
            ),
            item(
                2,
                SubscriptionTier::DownstreamSubscribed,
                0.0002,
                [40.0, 10.0, 0.0, 0.0, 0.0],
            ),
            item(
                3,
                SubscriptionTier::Unsubscribed,
                100.0,
                [50.0, 10.0, 0.0, 0.0, 0.0],
            ),
        ];
        let plan = plan_evictions(&items, &caps);
        assert_eq!(plan.victims.len(), 1);
        assert_eq!(plan.victims[0].0, key(3));
        assert_eq!(plan.victims[0].1, ResourceAxis::DiskBytes);
    }

    #[test]
    fn dual_prices_prefer_evicting_low_value_per_cpu_storm_over_quiet_valuable_contracts() {
        // CPU ceiling is 100 us/s; disk has huge slack.
        let caps = caps5([100_000.0, 100_000.0, 100.0, 100_000.0, 100_000.0]);
        let items = vec![
            // Quiet contract with modest benefit and 10 us/s CPU.
            item(
                1,
                SubscriptionTier::Unsubscribed,
                5.0,
                [1000.0, 100.0, 10.0, 0.0, 0.0],
            ),
            // Quiet contract with modest benefit and 10 us/s CPU.
            item(
                2,
                SubscriptionTier::Unsubscribed,
                4.0,
                [1000.0, 100.0, 10.0, 0.0, 0.0],
            ),
            // Storm contract with 120 us/s CPU and low benefit.
            item(
                3,
                SubscriptionTier::Unsubscribed,
                1.0,
                [100.0, 100.0, 120.0, 0.0, 0.0],
            ),
        ];
        let plan = plan_evictions(&items, &caps);
        assert_eq!(plan.victims.len(), 1);
        assert_eq!(
            plan.victims[0].0,
            key(3),
            "CPU storm contract must be evicted first"
        );
        assert_eq!(plan.victims[0].1, ResourceAxis::UpdateCpuMicrosPerSec);
        assert!(plan.shadow_prices[ResourceAxis::UpdateCpuMicrosPerSec.index()] > 0.0);
        assert_eq!(plan.shadow_prices[ResourceAxis::DiskBytes.index()], 0.0);
    }

    #[test]
    fn evaluate_offer_never_displaces_subscribed_or_higher_value_unsubscribed() {
        let caps = caps5([100.0, 1000.0, 1000.0, 1000.0, 1000.0]);

        // Subscribed incumbent fills disk: even a high-benefit offer declines.
        let sub_only = vec![item(
            1,
            SubscriptionTier::LocalSubscribed,
            0.01,
            [100.0, 10.0, 0.0, 0.0, 0.0],
        )];
        let strong_offer = item(
            2,
            SubscriptionTier::Unsubscribed,
            999.0,
            [50.0, 10.0, 0.0, 0.0, 0.0],
        );
        assert!(!evaluate_offer(&sub_only, &strong_offer, &caps));

        // High-value Tier 0 incumbent fills disk: weaker offer declines, stronger offer admits.
        let tier0_only = vec![item(
            1,
            SubscriptionTier::Unsubscribed,
            10.0,
            [100.0, 10.0, 0.0, 0.0, 0.0],
        )];
        let weak_offer = item(
            3,
            SubscriptionTier::Unsubscribed,
            2.0,
            [100.0, 10.0, 0.0, 0.0, 0.0],
        );
        assert!(!evaluate_offer(&tier0_only, &weak_offer, &caps));
        let better_offer = item(
            4,
            SubscriptionTier::Unsubscribed,
            25.0,
            [100.0, 10.0, 0.0, 0.0, 0.0],
        );
        assert!(evaluate_offer(&tier0_only, &better_offer, &caps));

        // Oversized single offer (> cap) always declines (§5.4).
        let huge = item(
            5,
            SubscriptionTier::Unsubscribed,
            1000.0,
            [101.0, 10.0, 0.0, 0.0, 0.0],
        );
        assert!(!evaluate_offer(&[], &huge, &caps));
    }

    #[test]
    fn post_eviction_cost_history_is_bounded_and_decays() {
        let t0 = Instant::now();
        let mut hist = PostEvictionCostHistory::new();
        for i in 0..(MAX_POST_EVICTION_COST_HISTORY + 16) {
            let mut bytes = [0u8; 32];
            bytes[..8].copy_from_slice(&(i as u64).to_le_bytes());
            hist.record(ContractInstanceId::new(bytes), t0, 50_000.0, 10_000.0, 5.0);
        }
        assert_eq!(hist.len(), MAX_POST_EVICTION_COST_HISTORY);

        let id = ContractInstanceId::new([0xAA; 32]);
        hist.record(id, t0, 100.0, 200.0, 4.0);
        let (c0, b0, m0) = hist.lookup_decayed(&id, t0);
        assert!((c0 - 100.0).abs() < 1e-9);
        assert!((b0 - 200.0).abs() < 1e-9);
        assert!((m0 - 4.0).abs() < 1e-9);

        // After one 4-day half-life, costs halve.
        let t1 = t0 + Duration::from_secs(4 * 24 * 3600);
        let (c1, b1, m1) = hist.lookup_decayed(&id, t1);
        assert!((c1 - 50.0).abs() < 1e-6);
        assert!((b1 - 100.0).abs() < 1e-6);
        assert!((m1 - 2.0).abs() < 1e-6);
    }

    #[test]
    fn soft_cost_axes_never_evict_subscribed_items_while_hard_axes_do_as_last_resort() {
        let caps = caps5([100.0, 1000.0, 100.0, 1000.0, 25.0]);
        let subscribed_busy = item(
            1,
            SubscriptionTier::DownstreamSubscribed,
            1.0,
            [50.0, 10.0, 200.0, 0.0, 40.0],
        );
        let unsub_storm = item(
            2,
            SubscriptionTier::Unsubscribed,
            1.0,
            [20.0, 10.0, 200.0, 0.0, 40.0],
        );

        // Soft cost axes (CPU and msg rate) shed Tier 0 `unsub_storm` but never
        // shed Tier 1 `subscribed_busy`, even though `subscribed_busy` alone exceeds 25 msgs/s.
        let plan = plan_evictions(&[subscribed_busy.clone(), unsub_storm], &caps);
        assert_eq!(plan.victims.len(), 1);
        assert_eq!(plan.victims[0].0, key(2));
        assert!(!plan.victims[0].1.is_hard_capacity());

        // Hard capacity axis (`DiskBytes`) still sheds Tier 1 as a last resort when
        // disk genuinely overflows even with only subscribed items.
        let subscribed_big = item(
            3,
            SubscriptionTier::DownstreamSubscribed,
            0.5,
            [80.0, 10.0, 0.0, 0.0, 0.0],
        );
        let hard_plan = plan_evictions(&[subscribed_busy, subscribed_big], &caps);
        assert_eq!(hard_plan.victims.len(), 1);
        assert_eq!(hard_plan.victims[0].1, ResourceAxis::DiskBytes);
    }

    #[test]
    fn soft_axis_saturation_by_subscribed_allows_zero_cost_offers_and_protects_quiet_tier0() {
        // Gateway/desktop scenario: a busy subscribed River room emits 40 msgs/s
        // (> 25 msgs/s ceiling). Tier 0 retains a 20% headroom floor (5 msgs/s).
        let caps = caps5([1000.0, 1000.0, 250_000.0, 10_000_000.0, 25.0]);
        let busy_sub = item(
            1,
            SubscriptionTier::DownstreamSubscribed,
            1.0,
            [100.0, 10.0, 0.0, 0.0, 40.0],
        );
        let quiet_tier0 = item(
            2,
            SubscriptionTier::Unsubscribed,
            5.0,
            [100.0, 10.0, 0.0, 0.0, 0.01],
        );
        let storm_tier0 = item(
            3,
            SubscriptionTier::Unsubscribed,
            0.5,
            [100.0, 10.0, 0.0, 0.0, 36.0],
        );

        // `plan_evictions` sheds `storm_tier0` while preserving BOTH `busy_sub`
        // AND `quiet_tier0` (0.01 <= 5.0 Tier 0 floor).
        let plan = plan_evictions(&[busy_sub.clone(), quiet_tier0.clone(), storm_tier0], &caps);
        assert_eq!(plan.victims.len(), 1);
        assert_eq!(plan.victims[0].0, key(3));
        assert_eq!(plan.victims[0].1, ResourceAxis::UpdateMsgRatePerSec);

        // With only `busy_sub` and `quiet_tier0`, zero evictions occur.
        let idle_plan = plan_evictions(&[busy_sub.clone(), quiet_tier0.clone()], &caps);
        assert!(idle_plan.victims.is_empty());
        assert_eq!(idle_plan.shadow_prices, [0.0; RESOURCE_AXIS_COUNT]);

        // Zero-cost passive transit offer MUST be admitted even while `busy_sub`
        // exceeds the 25 msgs/s soft ceiling!
        let quiet_offer = item(
            4,
            SubscriptionTier::Unsubscribed,
            0.1,
            [50.0, 10.0, 0.0, 0.0, 0.0],
        );
        assert!(
            evaluate_offer(
                &[busy_sub.clone(), quiet_tier0.clone()],
                &quiet_offer,
                &caps
            ),
            "zero-cost transit offer must not be blocked by subscribed soft-axis saturation"
        );

        // A storm re-offer (10 msgs/s > 5 msgs/s Tier 0 floor) is still declined.
        let storm_offer = item(
            5,
            SubscriptionTier::Unsubscribed,
            100.0,
            [50.0, 10.0, 0.0, 0.0, 10.0],
        );
        assert!(
            !evaluate_offer(&[busy_sub, quiet_tier0], &storm_offer, &caps),
            "storm re-offer exceeding Tier 0 soft headroom must be declined"
        );
    }

    #[test]
    fn multi_axis_simultaneous_binding_prices_both_disk_and_cpu() {
        // Disk cap = 100, CPU cap = 100. Both bind simultaneously across 3 items:
        // - disk_hog: low benefit/disk (1.0 / 90)
        // - cpu_hog: low benefit/cpu (1.0 / 90)
        // - balanced: high benefit (20.0), fits within both caps (50 disk, 50 cpu)
        let caps = caps5([100.0, 1000.0, 100.0, 1000.0, 1000.0]);
        let disk_hog = item(
            1,
            SubscriptionTier::Unsubscribed,
            1.0,
            [90.0, 10.0, 5.0, 0.0, 0.0],
        );
        let cpu_hog = item(
            2,
            SubscriptionTier::Unsubscribed,
            1.0,
            [5.0, 10.0, 90.0, 0.0, 0.0],
        );
        let balanced = item(
            3,
            SubscriptionTier::Unsubscribed,
            20.0,
            [50.0, 10.0, 50.0, 0.0, 0.0],
        );
        let plan = plan_evictions(&[disk_hog, cpu_hog, balanced], &caps);
        assert!(plan.shadow_prices[ResourceAxis::DiskBytes.index()] > 0.0);
        assert!(plan.shadow_prices[ResourceAxis::UpdateCpuMicrosPerSec.index()] > 0.0);
        let victim_keys: Vec<ContractKey> = plan.victims.iter().map(|(k, _)| *k).collect();
        assert!(victim_keys.contains(&key(1)));
        assert!(victim_keys.contains(&key(2)));
        assert!(
            !victim_keys.contains(&key(3)),
            "balanced high-value item must survive"
        );
    }

    #[test]
    fn local_subscribed_outranks_downstream_and_prevents_sybil_inversion() {
        let caps = caps5([100.0, 1000.0, 1000.0, 1000.0, 1000.0]);
        // Tier 2 with 2 local subs vs Tier 2 with 1 local + 50 downstream subs:
        // local_sub_count strictly outranks downstream_sub_count.
        let mut two_local = item(
            1,
            SubscriptionTier::LocalSubscribed,
            1.0,
            [60.0, 10.0, 0.0, 0.0, 0.0],
        );
        two_local.local_sub_count = 2;
        two_local.downstream_sub_count = 0;

        let mut one_local_many_down = item(
            2,
            SubscriptionTier::LocalSubscribed,
            10.0,
            [60.0, 10.0, 0.0, 0.0, 0.0],
        );
        one_local_many_down.local_sub_count = 1;
        one_local_many_down.downstream_sub_count = 50;

        let plan = plan_evictions(&[two_local.clone(), one_local_many_down.clone()], &caps);
        assert_eq!(plan.victims.len(), 1);
        assert_eq!(
            plan.victims[0].0,
            key(2),
            "1 local + 50 downstream must be shed before 2 local (Sybil resistance)"
        );

        // Tier 1 (downstream-only) is shed before Tier 2 (local).
        let mut down_many = item(
            3,
            SubscriptionTier::DownstreamSubscribed,
            100.0,
            [60.0, 10.0, 0.0, 0.0, 0.0],
        );
        down_many.downstream_sub_count = 100;
        let plan2 = plan_evictions(&[one_local_many_down, down_many], &caps);
        assert_eq!(plan2.victims.len(), 1);
        assert_eq!(plan2.victims[0].0, key(3));
    }

    #[test]
    fn solve_dual_prices_handles_zero_cap_zero_benefit_and_subnormal_costs_without_nan() {
        let caps = caps5([0.0, 1000.0, 100.0, 1000.0, 1000.0]);
        let subnormal = item(
            1,
            SubscriptionTier::Unsubscribed,
            1e300,
            [1e-310, 10.0, 1e-310, 0.0, 0.0],
        );
        let zero_ben = item(
            2,
            SubscriptionTier::Unsubscribed,
            0.0,
            [50.0, 10.0, 50.0, 0.0, 0.0],
        );
        let prices = solve_dual_prices(&[subnormal.clone(), zero_ben.clone()], &caps);
        for p in prices {
            assert!(
                p.is_finite() && p >= 0.0,
                "shadow price must be finite >= 0, got {p}"
            );
        }
        assert!(item_net_score(subnormal.benefit, &subnormal.costs, &prices).is_finite());
        assert!(item_net_score(zero_ben.benefit, &zero_ben.costs, &prices).is_finite());
    }

    #[test]
    fn evaluate_offer_declines_equal_score_ties_and_sanitizes_non_finite_costs() {
        let caps = caps5([100.0, 1000.0, 1000.0, 1000.0, 1000.0]);
        let incumbent = item(
            1,
            SubscriptionTier::Unsubscribed,
            10.0,
            [100.0, 10.0, 0.0, 0.0, 0.0],
        );
        // Exact tie must decline (anti-churn).
        let tied = item(
            2,
            SubscriptionTier::Unsubscribed,
            10.0,
            [100.0, 10.0, 0.0, 0.0, 0.0],
        );
        assert!(!evaluate_offer(
            std::slice::from_ref(&incumbent),
            &tied,
            &caps
        ));

        // Non-finite/negative costs on candidate are sanitized to 0.0 (admits under slack).
        let weird_offer = item(
            3,
            SubscriptionTier::Unsubscribed,
            5.0,
            [50.0, f64::NAN, -5.0, f64::INFINITY, 0.0],
        );
        assert!(evaluate_offer(&[], &weird_offer, &caps));
    }

    #[test]
    fn post_eviction_cost_history_handles_zero_nan_duplicates_remove_and_prune() {
        let t0 = Instant::now();
        let mut hist = PostEvictionCostHistory::new();
        let id = ContractInstanceId::new([0xBB; 32]);
        // All-zero / NaN / negative entries are ignored.
        hist.record(id, t0, 0.0, -5.0, f64::NAN);
        assert!(hist.is_empty());

        // Duplicate refreshes existing entry rather than duplicating.
        hist.record(id, t0, 10.0, 20.0, 5.0);
        hist.record(id, t0 + Duration::from_secs(10), 40.0, 50.0, 8.0);
        assert_eq!(hist.len(), 1);
        assert_eq!(
            hist.lookup_decayed(&id, t0 + Duration::from_secs(10)),
            (40.0, 50.0, 8.0)
        );

        // After 60 days (15 half-lives -> w < 1e-4), lookup returns zeros.
        assert_eq!(
            hist.lookup_decayed(&id, t0 + Duration::from_secs(60 * 24 * 3600)),
            (0.0, 0.0, 0.0)
        );

        // Prune older than 1 day drops the entry.
        hist.prune_older_than(
            t0 + Duration::from_secs(2 * 24 * 3600),
            Duration::from_secs(24 * 3600),
        );
        assert!(hist.is_empty());

        // Explicit remove clears the entry.
        hist.record(id, t0, 10.0, 0.0, 0.0);
        hist.remove(&id);
        assert!(hist.is_empty());
    }

    #[test]
    fn hard_overflow_among_subscribed_items_is_not_distorted_by_soft_cost_axes() {
        let caps = caps5([100.0, 1000.0, 250_000.0, 10_000_000.0, 25.0]);
        // Both items are Tier 1 (DownstreamSubscribed) and together exceed Disk (10 + 95 > 100).
        // `high_val_busy` has huge benefit (100), tiny Disk (10), and high soft msg rate (40 > 25).
        // `low_val_big` has tiny benefit (1), huge Disk (95), and 0 msg rate.
        // Because Tier 1/2 are exempt from soft axes, hard-axis pricing must shed `low_val_big`.
        let high_val_busy = item(
            1,
            SubscriptionTier::DownstreamSubscribed,
            100.0,
            [10.0, 10.0, 0.0, 0.0, 40.0],
        );
        let low_val_big = item(
            2,
            SubscriptionTier::DownstreamSubscribed,
            1.0,
            [95.0, 10.0, 0.0, 0.0, 0.0],
        );
        let plan = plan_evictions(&[high_val_busy, low_val_big], &caps);
        assert_eq!(plan.victims.len(), 1);
        assert_eq!(
            plan.victims[0].0,
            key(2),
            "soft msg rate must not distort hard Disk ranking among subscribed items"
        );
        assert_eq!(plan.victims[0].1, ResourceAxis::DiskBytes);
        assert_eq!(
            plan.shadow_prices[ResourceAxis::UpdateMsgRatePerSec.index()],
            0.0
        );
    }

    #[test]
    fn hard_overflow_among_subscribed_items_is_not_distorted_by_tier0_memory_usage() {
        let caps = caps5([100.0, 100.0, f64::INFINITY, f64::INFINITY, f64::INFINITY]);
        // Tier 0 uses huge ResidentMem (1000 > 100), while the two Tier 1 items
        // fit ResidentMem (5 + 50 = 55 <= 100) and only overflow Disk (60 + 50 = 110 > 100).
        // Because Tier 0 is shed unconditionally before Tier 1, its memory usage must
        // not inflate `shadow_prices[ResidentMemBytes]` and distort Tier 1 Disk ranking:
        // item A has lower benefit/Disk (10/60) than item B (10/50), so A must be shed.
        let tier0_mem_hog = item(
            1,
            SubscriptionTier::Unsubscribed,
            1000.0,
            [1.0, 1000.0, 0.0, 0.0, 0.0],
        );
        let tier1_a = item(
            2,
            SubscriptionTier::DownstreamSubscribed,
            10.0,
            [60.0, 5.0, 0.0, 0.0, 0.0],
        );
        let tier1_b = item(
            3,
            SubscriptionTier::DownstreamSubscribed,
            10.0,
            [50.0, 50.0, 0.0, 0.0, 0.0],
        );
        let plan = plan_evictions(&[tier0_mem_hog, tier1_a, tier1_b], &caps);
        assert_eq!(
            plan.shadow_prices[ResourceAxis::ResidentMemBytes.index()],
            0.0,
            "Tier 0 memory usage must not inflate shadow price for subscribed items"
        );
        assert_eq!(plan.victims.len(), 2);
        assert_eq!(plan.victims[0].0, key(1));
        assert_eq!(
            plan.victims[1].0,
            key(2),
            "among Tier 1 items under Disk-only overflow, lower benefit/Disk (key 2) must be shed"
        );
        assert_eq!(plan.victims[1].1, ResourceAxis::DiskBytes);
    }

    #[test]
    fn tier0_count_bound_sheds_lowest_value_unsubscribed_and_never_counts_subscribed() {
        let caps = [1e9, 1e9, 1e9, 1e9, 1e9, 2.0];
        // Four subscribed items (even with explicit 1.0 in slot 5) must NOT count
        // toward the Tier-0 cap of 2 and must NEVER be evicted by it.
        let mut sub_local_1 = item(
            1,
            SubscriptionTier::LocalSubscribed,
            0.001,
            [10.0, 10.0, 0.0, 0.0, 0.0],
        );
        sub_local_1.costs[ResourceAxis::Tier0ContractCount.index()] = 1.0;
        let mut sub_local_2 = item(
            2,
            SubscriptionTier::LocalSubscribed,
            0.001,
            [10.0, 10.0, 0.0, 0.0, 0.0],
        );
        sub_local_2.costs[ResourceAxis::Tier0ContractCount.index()] = 1.0;
        let mut sub_down_1 = item(
            3,
            SubscriptionTier::DownstreamSubscribed,
            0.001,
            [10.0, 10.0, 0.0, 0.0, 0.0],
        );
        sub_down_1.costs[ResourceAxis::Tier0ContractCount.index()] = 1.0;
        let mut sub_down_2 = item(
            4,
            SubscriptionTier::DownstreamSubscribed,
            0.001,
            [10.0, 10.0, 0.0, 0.0, 0.0],
        );
        sub_down_2.costs[ResourceAxis::Tier0ContractCount.index()] = 1.0;

        // Two Tier-0 items fit exactly within cap 2: zero evictions, zero shadow prices.
        let t0_hi = item(
            10,
            SubscriptionTier::Unsubscribed,
            20.0,
            [10.0, 10.0, 0.0, 0.0, 0.0],
        );
        let t0_mid = item(
            11,
            SubscriptionTier::Unsubscribed,
            10.0,
            [10.0, 10.0, 0.0, 0.0, 0.0],
        );
        let under = plan_evictions(
            &[
                sub_local_1.clone(),
                sub_local_2.clone(),
                sub_down_1.clone(),
                sub_down_2.clone(),
                t0_hi.clone(),
                t0_mid.clone(),
            ],
            &caps,
        );
        assert!(
            under.victims.is_empty(),
            "subscribed items must not count toward Tier-0 cap"
        );
        assert_eq!(under.shadow_prices, [0.0; RESOURCE_AXIS_COUNT]);

        // Adding two lower-value Tier-0 items (4 Tier-0 > cap 2) sheds only the two lowest-value Tier-0 items.
        let t0_low = item(
            12,
            SubscriptionTier::Unsubscribed,
            1.0,
            [10.0, 10.0, 0.0, 0.0, 0.0],
        );
        let t0_med_low = item(
            13,
            SubscriptionTier::Unsubscribed,
            5.0,
            [10.0, 10.0, 0.0, 0.0, 0.0],
        );
        let over = plan_evictions(
            &[
                sub_local_1,
                sub_local_2,
                sub_down_1,
                sub_down_2,
                t0_hi,
                t0_mid,
                t0_low,
                t0_med_low,
            ],
            &caps,
        );
        assert_eq!(over.victims.len(), 2);
        assert_eq!(over.victims[0], (key(12), ResourceAxis::Tier0ContractCount));
        assert_eq!(over.victims[1], (key(13), ResourceAxis::Tier0ContractCount));
        assert!(over.shadow_prices[ResourceAxis::Tier0ContractCount.index()] > 0.0);
        assert_eq!(over.shadow_prices[ResourceAxis::DiskBytes.index()], 0.0);
    }

    #[test]
    fn tier0_count_bound_protected_tier0_counts_and_offers_compete_against_tier0_only() {
        let caps = [1e9, 1e9, 1e9, 1e9, 1e9, 2.0];
        let sub_1 = item(
            1,
            SubscriptionTier::LocalSubscribed,
            0.001,
            [10.0, 10.0, 0.0, 0.0, 0.0],
        );
        let sub_2 = item(
            2,
            SubscriptionTier::DownstreamSubscribed,
            0.001,
            [10.0, 10.0, 0.0, 0.0, 0.0],
        );
        let sub_3 = item(
            3,
            SubscriptionTier::LocalSubscribed,
            0.001,
            [10.0, 10.0, 0.0, 0.0, 0.0],
        );
        let t0_a = item(
            10,
            SubscriptionTier::Unsubscribed,
            10.0,
            [10.0, 10.0, 0.0, 0.0, 0.0],
        );
        let t0_b = item(
            11,
            SubscriptionTier::Unsubscribed,
            20.0,
            [10.0, 10.0, 0.0, 0.0, 0.0],
        );

        // Protected Tier-0 item (just admitted) consumes 1 of the 2 slots, so 1 unprotected Tier-0 is evicted.
        let mut t0_new = item(
            12,
            SubscriptionTier::Unsubscribed,
            1.0,
            [10.0, 10.0, 0.0, 0.0, 0.0],
        );
        t0_new.protected = true;
        let plan = plan_evictions(
            &[
                sub_1.clone(),
                sub_2.clone(),
                sub_3.clone(),
                t0_a.clone(),
                t0_b.clone(),
                t0_new,
            ],
            &caps,
        );
        assert_eq!(
            plan.victims,
            vec![(key(10), ResourceAxis::Tier0ContractCount)]
        );

        // At cap=2 with 3 subscribed + 2 Tier-0 incumbents:
        // weaker or equal offer declines; strictly stronger offer admits.
        let incumbents = vec![sub_1.clone(), sub_2.clone(), sub_3.clone(), t0_a, t0_b];
        let weak_offer = item(
            20,
            SubscriptionTier::Unsubscribed,
            5.0,
            [10.0, 10.0, 0.0, 0.0, 0.0],
        );
        let tied_offer = item(
            21,
            SubscriptionTier::Unsubscribed,
            10.0,
            [10.0, 10.0, 0.0, 0.0, 0.0],
        );
        let strong_offer = item(
            22,
            SubscriptionTier::Unsubscribed,
            15.0,
            [10.0, 10.0, 0.0, 0.0, 0.0],
        );
        assert!(!evaluate_offer(&incumbents, &weak_offer, &caps));
        assert!(!evaluate_offer(&incumbents, &tied_offer, &caps));
        assert!(evaluate_offer(&incumbents, &strong_offer, &caps));

        // With 3 subscribed items and only 1 Tier-0 item (slack on Tier-0 count), even a tiny offer admits.
        let slack_incumbents = vec![
            sub_1,
            sub_2,
            sub_3,
            item(
                10,
                SubscriptionTier::Unsubscribed,
                100.0,
                [10.0, 10.0, 0.0, 0.0, 0.0],
            ),
        ];
        let tiny_offer = item(
            23,
            SubscriptionTier::Unsubscribed,
            0.001,
            [10.0, 10.0, 0.0, 0.0, 0.0],
        );
        assert!(evaluate_offer(&slack_incumbents, &tiny_offer, &caps));
    }

    #[test]
    fn tier0_count_cap_zero_never_evicts_subscribed_and_declines_offers() {
        let caps = [1e9, 1e9, 1e9, 1e9, 1e9, 0.0];
        let sub = item(
            1,
            SubscriptionTier::LocalSubscribed,
            0.001,
            [10.0, 10.0, 0.0, 0.0, 0.0],
        );
        let t0 = item(
            2,
            SubscriptionTier::Unsubscribed,
            100.0,
            [10.0, 10.0, 0.0, 0.0, 0.0],
        );
        let plan = plan_evictions(&[sub.clone(), t0], &caps);
        assert_eq!(
            plan.victims,
            vec![(key(2), ResourceAxis::Tier0ContractCount)]
        );
        let offer = item(
            3,
            SubscriptionTier::Unsubscribed,
            1000.0,
            [10.0, 10.0, 0.0, 0.0, 0.0],
        );
        assert!(!evaluate_offer(&[sub], &offer, &caps));
    }

    #[test]
    fn tier0_count_bound_has_no_soft_headroom_floor_and_never_evicts_subscribed_under_protected_overflow()
     {
        // Mutation guard 1 (`is_hard_capacity` must include `Tier0ContractCount`):
        // With cap=5 and 5 protected Tier-0 items, remaining capacity is 0 (NO 20%
        // soft headroom floor of 1.0). The 1 unprotected Tier-0 item must be evicted
        // and any new transit offer must be declined.
        let caps = [1e9, 1e9, 1e9, 1e9, 1e9, 5.0];
        let mut items: Vec<DecisionItem> = (1..=5u8)
            .map(|i| {
                let mut it = item(
                    i,
                    SubscriptionTier::Unsubscribed,
                    10.0,
                    [10.0, 10.0, 0.0, 0.0, 0.0],
                );
                it.protected = true;
                it
            })
            .collect();
        items.push(item(
            6,
            SubscriptionTier::Unsubscribed,
            100.0,
            [10.0, 10.0, 0.0, 0.0, 0.0],
        ));
        let plan = plan_evictions(&items, &caps);
        assert_eq!(
            plan.victims,
            vec![(key(6), ResourceAxis::Tier0ContractCount)],
            "Tier0ContractCount must not get a 20% soft headroom floor"
        );
        let offer = item(
            7,
            SubscriptionTier::Unsubscribed,
            1000.0,
            [10.0, 10.0, 0.0, 0.0, 0.0],
        );
        assert!(
            !evaluate_offer(&items[..5], &offer, &caps),
            "transit offer must decline when protected Tier-0 items saturate Tier0ContractCount"
        );

        // Mutation guard 2 (`can_evict_subscribed` must exclude `Tier0ContractCount`):
        // With cap=1, 2 protected Tier-0 items (pinned_use > cap), 2 unprotected Tier-0
        // items, and 2 subscribed items: both unprotected Tier-0 items are evicted in
        // ascending benefit order with positive Tier0ContractCount shadow price, and
        // subscribed items are untouched.
        let tight_caps = [1e9, 1e9, 1e9, 1e9, 1e9, 1.0];
        let mut p1 = item(
            10,
            SubscriptionTier::Unsubscribed,
            5.0,
            [10.0, 10.0, 0.0, 0.0, 0.0],
        );
        p1.protected = true;
        let mut p2 = item(
            11,
            SubscriptionTier::Unsubscribed,
            5.0,
            [10.0, 10.0, 0.0, 0.0, 0.0],
        );
        p2.protected = true;
        let u_low = item(
            12,
            SubscriptionTier::Unsubscribed,
            1.0,
            [10.0, 10.0, 0.0, 0.0, 0.0],
        );
        let u_hi = item(
            13,
            SubscriptionTier::Unsubscribed,
            20.0,
            [10.0, 10.0, 0.0, 0.0, 0.0],
        );
        let sub_1 = item(
            14,
            SubscriptionTier::DownstreamSubscribed,
            0.01,
            [10.0, 10.0, 0.0, 0.0, 0.0],
        );
        let sub_2 = item(
            15,
            SubscriptionTier::LocalSubscribed,
            0.01,
            [10.0, 10.0, 0.0, 0.0, 0.0],
        );
        let plan2 = plan_evictions(&[p1, p2, u_hi, u_low, sub_1, sub_2], &tight_caps);
        assert_eq!(
            plan2.victims,
            vec![
                (key(12), ResourceAxis::Tier0ContractCount),
                (key(13), ResourceAxis::Tier0ContractCount),
            ],
            "unprotected Tier-0 items must be shed in ascending score order while subscribed items stay protected"
        );
        assert!(
            plan2.shadow_prices[ResourceAxis::Tier0ContractCount.index()] > 0.0,
            "Tier0ContractCount shadow price must stay positive when Tier 0 is over cap"
        );
    }

    #[test]
    fn tier0_count_and_disk_simultaneous_binding_and_subscribed_disk_overflow() {
        // Simultaneous binding of DiskBytes (100) and Tier0ContractCount (2):
        // - big_low: 90 disk, benefit 2.0 (poor benefit/disk)
        // - tiny_low: 5 disk, benefit 0.5 (poor benefit/slot)
        // - balanced_a: 45 disk, benefit 20.0
        // - balanced_b: 45 disk, benefit 15.0
        let caps = [100.0, 1e9, 1e9, 1e9, 1e9, 2.0];
        let big_low = item(
            1,
            SubscriptionTier::Unsubscribed,
            2.0,
            [90.0, 10.0, 0.0, 0.0, 0.0],
        );
        let tiny_low = item(
            2,
            SubscriptionTier::Unsubscribed,
            0.5,
            [5.0, 10.0, 0.0, 0.0, 0.0],
        );
        let balanced_a = item(
            3,
            SubscriptionTier::Unsubscribed,
            20.0,
            [45.0, 10.0, 0.0, 0.0, 0.0],
        );
        let balanced_b = item(
            4,
            SubscriptionTier::Unsubscribed,
            15.0,
            [45.0, 10.0, 0.0, 0.0, 0.0],
        );
        let plan = plan_evictions(&[big_low, tiny_low, balanced_a, balanced_b], &caps);
        assert!(plan.shadow_prices[ResourceAxis::DiskBytes.index()] > 0.0);
        assert!(plan.shadow_prices[ResourceAxis::Tier0ContractCount.index()] > 0.0);
        let victim_keys: Vec<ContractKey> = plan.victims.iter().map(|(k, _)| *k).collect();
        assert_eq!(victim_keys.len(), 2);
        assert!(victim_keys.contains(&key(1)));
        assert!(victim_keys.contains(&key(2)));
        assert!(!victim_keys.contains(&key(3)));
        assert!(!victim_keys.contains(&key(4)));

        // Hard DiskBytes overflow into subscribed items while Tier0ContractCount is finite:
        // Tier-0 count shadow price must stay 0.0 so it never distorts Tier-1 Disk ranking.
        let sub_caps = [100.0, 1e9, 1e9, 1e9, 1e9, 1.0];
        let t0 = item(
            10,
            SubscriptionTier::Unsubscribed,
            1000.0,
            [1.0, 10.0, 0.0, 0.0, 0.0],
        );
        let t1_worse = item(
            11,
            SubscriptionTier::DownstreamSubscribed,
            10.0,
            [60.0, 10.0, 0.0, 0.0, 0.0],
        );
        let t1_better = item(
            12,
            SubscriptionTier::DownstreamSubscribed,
            10.0,
            [50.0, 10.0, 0.0, 0.0, 0.0],
        );
        let sub_plan = plan_evictions(&[t0, t1_worse, t1_better], &sub_caps);
        assert_eq!(
            sub_plan.shadow_prices[ResourceAxis::Tier0ContractCount.index()],
            0.0
        );
        assert_eq!(sub_plan.victims.len(), 2);
        assert_eq!(sub_plan.victims[0].0, key(10));
        assert_eq!(sub_plan.victims[1], (key(11), ResourceAxis::DiskBytes));
    }

    #[test]
    fn simultaneous_mem_and_tier0_tie_with_protected_insert_attributes_to_resident_mem() {
        // Reproduces the 64 MiB resident-memory floor (8,192 * 8 KiB) tied with
        // `Tier0ContractCount` (8,192) on a protected insert (`pinned_use = 1`).
        // Normalizing both axes against `capacities[r]` gives an exact tie
        // (`1 / N == 1 / N`), so physical `ResidentMemBytes` wins attribution
        // rather than `Tier0ContractCount` winning via `1 / (N - 1) > 1 / N`.
        const ENTRY_BYTES: f64 = 8192.0;
        let caps = [1e12, 4.0 * ENTRY_BYTES, 1e9, 1e9, 1e9, 4.0];
        let mut items: Vec<DecisionItem> = (1..=4u8)
            .map(|id| {
                item(
                    id,
                    SubscriptionTier::Unsubscribed,
                    f64::from(id) * 10.0,
                    [10.0, ENTRY_BYTES, 0.0, 0.0, 0.0],
                )
            })
            .collect();
        let mut protected_new = item(
            5,
            SubscriptionTier::Unsubscribed,
            1.0,
            [10.0, ENTRY_BYTES, 0.0, 0.0, 0.0],
        );
        protected_new.protected = true;
        items.push(protected_new);

        let plan = plan_evictions(&items, &caps);
        assert_eq!(plan.victims.len(), 1);
        assert_eq!(
            plan.victims[0],
            (key(1), ResourceAxis::ResidentMemBytes),
            "exact tie between ResidentMemBytes and Tier0ContractCount must attribute to ResidentMemBytes"
        );
    }
}
