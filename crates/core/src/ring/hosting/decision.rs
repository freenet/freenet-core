//! Unified resource-aware hosting decision solver (#6636).
//!
//! Replaces the previous patchwork of separate eviction triggers (byte-budget
//! LRU, 150s-debounced resident-overhead rate-capped eviction, 7-day idle-TTL
//! with closer-co-host quorum, `#4861` cost-pressure eviction + quarantine, and
//! the OOM valve) with ONE unified multi-resource optimization decision:
//!
//! - **Objective**: minimize expected retrievability loss
//!   `B_i = lambda_i * (1 - P_alt(d_i))` subject to 5 resource constraints:
//!   disk/state bytes, resident memory overhead, update CPU rate, fan-out
//!   bandwidth rate, and update message rate.
//! - **Subscription-first tiering**: unsubscribed contracts (Tier 0) are always
//!   evicted before downstream-subscribed contracts (Tier 1), which are always
//!   evicted before locally-subscribed contracts (Tier 2). Passive transit
//!   `AdmissionPolicy::Offer` can ONLY displace Tier 0 incumbents (never Tier 1
//!   or Tier 2, fixing `#4735`).
//! - **Zero slack eviction**: when all 5 resource ceilings are satisfied, all
//!   shadow prices `p_r = 0.0` and ZERO contracts are evicted.
//! - **Lagrangian dual**: 8-pass coordinate ascent computes non-negative shadow
//!   prices `p_r >= 0` across all tight constraints, ranking candidates by
//!   ascending net value `score_i = B_i - sum_r p_r * C_{i,r}` with a
//!   deterministic key-byte tiebreak.
//! - **Bounded post-eviction cost history**: remembers recently evicted
//!   contracts' ongoing CPU/bandwidth/message costs (LRU cap 1024, 4-day decay)
//!   so high-cost storm contracts re-offered via transit GET/PUT are priced at
//!   their true resource cost instead of zero.

use std::collections::VecDeque;
use std::time::Duration;

use freenet_stdlib::prelude::{ContractInstanceId, ContractKey};
use tokio::time::Instant;

use crate::ring::hosting::estimators::READ_RATE_DECAY_PER_SEC;

/// Number of resource constraints managed by the unified hosting decision.
pub const RESOURCE_AXIS_COUNT: usize = 5;

/// Number of coordinate-ascent passes for Lagrangian dual shadow prices.
pub const DUAL_SOLVER_PASSES: usize = 8;

/// Maximum contracts retained in the bounded post-eviction cost history LRU.
pub const MAX_POST_EVICTION_COST_HISTORY: usize = 1024;

/// Number of resource axes: disk bytes, resident memory, update CPU, fanout BW, update msgs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(usize)]
pub enum ResourceAxis {
    /// On-disk state footprint (bytes).
    DiskBytes = 0,
    /// Resident in-memory hosting overhead (`HOSTED_ENTRY_BYTES + interest_bytes`).
    ResidentMemBytes = 1,
    /// Sustained update execution CPU rate (microseconds / sec).
    UpdateCpuMicrosPerSec = 2,
    /// Sustained broadcast fan-out bandwidth rate (bytes / sec).
    FanoutBandwidthBytesPerSec = 3,
    /// Sustained broadcast update message rate (messages / sec).
    UpdateMsgRatePerSec = 4,
}

impl ResourceAxis {
    /// All 5 resource axes in index order.
    pub const ALL: [Self; RESOURCE_AXIS_COUNT] = [
        Self::DiskBytes,
        Self::ResidentMemBytes,
        Self::UpdateCpuMicrosPerSec,
        Self::FanoutBandwidthBytesPerSec,
        Self::UpdateMsgRatePerSec,
    ];

    /// Numeric index into `[f64; RESOURCE_AXIS_COUNT]`.
    #[inline]
    pub const fn index(self) -> usize {
        self as usize
    }

    /// Whether this axis is a hard physical storage/memory capacity ceiling
    /// (`DiskBytes`, `ResidentMemBytes`) where subscribed (Tier 1/2) items can
    /// be shed as a last resort to prevent OOM or disk exhaustion. Soft ongoing
    /// cost-rate axes (`UpdateCpuMicrosPerSec`, `FanoutBandwidthBytesPerSec`,
    /// `UpdateMsgRatePerSec`) only shed Tier 0 (unsubscribed) contracts so
    /// active local or downstream subscriptions are never dropped by an
    /// update-rate ceiling.
    #[inline]
    pub const fn is_hard_capacity(self) -> bool {
        matches!(self, Self::DiskBytes | Self::ResidentMemBytes)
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
        }
    }
}

/// 5-axis resource usage or capacity vector.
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
}

/// One hosted contract candidate fed into the unified decision solver.
#[derive(Debug, Clone)]
pub struct DecisionItem {
    /// Contract key (also provides deterministic byte tiebreak).
    pub key: ContractKey,
    /// Subscription priority tier.
    pub tier: SubscriptionTier,
    /// Total subscriber count (`local + downstream`) for intra-tier ordering.
    pub sub_count: usize,
    /// Expected retrievability loss if evicted (`lambda_i * (1 - P_alt(d_i))`).
    pub benefit: f64,
    /// 5-axis resource cost vector `C_{i,r}`.
    pub costs: ResourceVec,
    /// Whether this item is protected by the op-scoped backstop (currently
    /// being admitted/served in the triggering operation).
    pub protected: bool,
    /// Secondary deterministic tiebreak (least-recently-accessed first) used
    /// only when two items have identical `(tier, sub_count, net_score)`.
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

/// Compute aggregate resource usage across `items`.
pub fn total_usage(items: &[DecisionItem]) -> ResourceVec {
    let mut sum = [0.0; RESOURCE_AXIS_COUNT];
    for item in items {
        for (slot, &cost) in sum.iter_mut().zip(&item.costs) {
            *slot += cost.max(0.0);
        }
    }
    sum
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
/// For each axis `r` with finite positive capacity `Cap_r`:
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
        for (r, &cap) in capacities.iter().enumerate() {
            if !cap.is_finite() || cap < 0.0 {
                prices[r] = 0.0;
                continue;
            }
            ratios.clear();
            let mut protected_use = 0.0;
            for item in items {
                let c_r = item.costs[r];
                if !c_r.is_finite() || c_r <= 0.0 {
                    continue;
                }
                if item.protected {
                    protected_use += c_r;
                    continue;
                }
                let mut other_cost = 0.0;
                for (k, (&price_k, &cost_k)) in prices.iter().zip(&item.costs).enumerate() {
                    if k != r {
                        other_cost += price_k * cost_k;
                    }
                }
                let rem = item.benefit - other_cost;
                if rem > 0.0 {
                    ratios.push((rem / c_r, c_r));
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

/// Net score `B_i - sum_r p_r * C_{i,r}` for an item under shadow prices `p`.
#[inline]
pub fn item_net_score(benefit: f64, costs: &ResourceVec, prices: &ResourceVec) -> f64 {
    let mut penalty = 0.0;
    for (&price, &cost) in prices.iter().zip(costs) {
        penalty += price * cost;
    }
    benefit - penalty
}

/// Plan evictions to bring `items` within `capacities`.
///
/// Guarantees:
/// 1. **Zero slack eviction**: if all finite positive constraints are already
///    satisfied, returns an empty victim list and zero shadow prices.
/// 2. **Op-scoped backstop**: never evicts an item with `protected == true`.
/// 3. **Subscription-first tiering**: evicts strictly in ascending
///    `(tier, sub_count, score_i, key_bytes)` order so Tier 0 (unsubscribed)
///    is always exhausted before Tier 1 (downstream-subscribed), and Tier 1
///    before Tier 2 (locally-subscribed).
/// 4. **Targeted shedding**: only evicts an item if it actually contributes
///    non-zero usage to at least one currently overloaded axis, stopping the
///    instant all constraints are satisfied.
pub fn plan_evictions(items: &[DecisionItem], capacities: &ResourceVec) -> EvictionPlan {
    let mut usage = total_usage(items);
    if within_capacities(&usage, capacities) {
        return EvictionPlan::default();
    }

    // Solve shadow prices over Tier 0 when Tier 0 alone can resolve all hard
    // capacity overloads (Tier 1/2 are never shed for soft cost-rate axes, so
    // their usage reduces the capacity available to Tier 0 on every axis).
    // Only solve across the full set when hard disk/memory capacity overflows
    // even after shedding all Tier 0 items.
    let tier0_items: Vec<DecisionItem> = items
        .iter()
        .filter(|i| i.tier == SubscriptionTier::Unsubscribed || i.protected)
        .cloned()
        .collect();
    let tier0_reducible: ResourceVec = {
        let mut red = [0.0; RESOURCE_AXIS_COUNT];
        for i in items {
            if i.tier == SubscriptionTier::Unsubscribed && !i.protected {
                for (slot, &cost) in red.iter_mut().zip(&i.costs) {
                    *slot += cost.max(0.0);
                }
            }
        }
        red
    };
    let tier0_can_resolve_hard = ResourceAxis::ALL.iter().all(|axis| {
        if !axis.is_hard_capacity() {
            return true;
        }
        let r = axis.index();
        let cap = capacities[r];
        !cap.is_finite() || cap < 0.0 || usage[r] - tier0_reducible[r] <= cap
    });
    let shadow_prices = if tier0_can_resolve_hard {
        // Adjust capacities for non-Tier-0 fixed usage so Tier 0 prices are exact.
        let mut adj_cap = *capacities;
        for i in items {
            if i.tier != SubscriptionTier::Unsubscribed && !i.protected {
                for (cap_slot, &cost) in adj_cap.iter_mut().zip(&i.costs) {
                    if cap_slot.is_finite() && *cap_slot >= 0.0 {
                        *cap_slot = (*cap_slot - cost.max(0.0)).max(0.0);
                    }
                }
            }
        }
        solve_dual_prices(&tier0_items, &adj_cap)
    } else {
        solve_dual_prices(items, capacities)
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
        let score_a = item_net_score(a.benefit, &a.costs, &shadow_prices);
        let score_b = item_net_score(b.benefit, &b.costs, &shadow_prices);
        a.tier
            .cmp(&b.tier)
            .then_with(|| a.sub_count.cmp(&b.sub_count))
            .then_with(|| score_a.total_cmp(&score_b))
            .then_with(|| a.tiebreak_recency_seq.cmp(&b.tiebreak_recency_seq))
            .then_with(|| a.key.as_bytes().cmp(b.key.as_bytes()))
    });

    let mut victims = Vec::new();
    for idx in ranked {
        let item = &items[idx];
        let is_subscribed = item.tier != SubscriptionTier::Unsubscribed;
        // Find the dominant overloaded axis that this item is permitted to relieve.
        let mut dom: Option<(ResourceAxis, f64)> = None;
        for axis in ResourceAxis::ALL {
            if is_subscribed && !axis.is_hard_capacity() {
                continue;
            }
            let r = axis.index();
            let cap = capacities[r];
            if cap.is_finite() && cap >= 0.0 && usage[r] > cap && item.costs[r] > 0.0 {
                let ratio = (usage[r] - cap) / cap.max(1.0);
                if dom.is_none_or(|(_, best)| ratio > best) {
                    dom = Some((axis, ratio));
                }
            }
        }
        let Some((dom_axis, _)) = dom else {
            continue;
        };
        for (used, &cost) in usage.iter_mut().zip(&item.costs) {
            *used = (*used - cost.max(0.0)).max(0.0);
        }
        victims.push((item.key, dom_axis));
    }

    EvictionPlan {
        victims,
        shadow_prices,
    }
}

/// Evaluate whether a passive transit `AdmissionPolicy::Offer` for `candidate`
/// should be admitted without displacing any subscribed incumbent (Tier 1 or 2)
/// or any strictly higher-value Tier 0 incumbent (#4735, #6636).
///
/// Enforces:
/// 1. **§5.4 single-item ceiling guard**: decline if `candidate.costs[r] > cap[r]`
///    on any finite positive axis.
/// 2. **Slack fast path**: admit immediately if `usage + candidate.costs <= cap`
///    on every finite positive axis.
/// 3. **Unsubscribed-only headroom**: decline if evicting ALL Tier 0 incumbents
///    still cannot fit `candidate` (never displaces subscribed Tier 1/2!).
/// 4. **Marginal value test**: when eviction of Tier 0 incumbents is required,
///    solve dual prices across Tier 0 + `candidate` and admit ONLY if `candidate`
///    strictly beats the Tier 0 victims needed to make room (or ties with lower
///    cost), preventing churn loops where low-value offers thrash higher-value
///    incumbents.
pub fn evaluate_offer(
    incumbents: &[DecisionItem],
    candidate: &DecisionItem,
    capacities: &ResourceVec,
) -> bool {
    // 1. Single-item feasibility guard (§5.4).
    for (&cap, &cost) in capacities.iter().zip(&candidate.costs) {
        if cap.is_finite() && cap >= 0.0 && cost > cap {
            return false;
        }
    }

    // 2. Slack fast path: fits without evicting anything.
    let mut projected = total_usage(incumbents);
    for (proj, &cost) in projected.iter_mut().zip(&candidate.costs) {
        *proj += cost.max(0.0);
    }
    if within_capacities(&projected, capacities) {
        return true;
    }

    // 3. Verify subscribed (Tier 1/2) usage + candidate fits within every axis.
    let mut pinned_usage = candidate.costs;
    for item in incumbents {
        if item.tier != SubscriptionTier::Unsubscribed || item.protected {
            for (slot, &cost) in pinned_usage.iter_mut().zip(&item.costs) {
                *slot += cost.max(0.0);
            }
        }
    }
    if !within_capacities(&pinned_usage, capacities) {
        return false;
    }

    // 4. Solve dual prices over Tier 0 incumbents + candidate (against remaining
    //    capacity after subscribed/protected incumbents) and check whether the
    //    candidate would survive the unified ranking without displacing higher-
    //    value Tier 0 incumbents.
    let mut adj_cap = *capacities;
    let mut tier0_plus = Vec::with_capacity(incumbents.len() + 1);
    for item in incumbents {
        if item.tier != SubscriptionTier::Unsubscribed || item.protected {
            for (cap_slot, &cost) in adj_cap.iter_mut().zip(&item.costs) {
                if cap_slot.is_finite() && *cap_slot >= 0.0 {
                    *cap_slot = (*cap_slot - cost.max(0.0)).max(0.0);
                }
            }
        } else {
            tier0_plus.push(item.clone());
        }
    }
    let mut cand = candidate.clone();
    cand.tier = SubscriptionTier::Unsubscribed;
    cand.protected = false;
    tier0_plus.push(cand);

    let prices = solve_dual_prices(&tier0_plus, &adj_cap);
    let cand_score = item_net_score(candidate.benefit, &candidate.costs, &prices);

    // Simulate evicting Tier 0 incumbents with score < cand_score (strictly
    // weaker than the offer). Admit iff doing so brings all axes within `adj_cap`.
    let mut rem_usage = total_usage(&tier0_plus);
    let mut weaker: Vec<&DecisionItem> = tier0_plus[..tier0_plus.len() - 1]
        .iter()
        .filter(|i| item_net_score(i.benefit, &i.costs, &prices) < cand_score)
        .collect();
    weaker.sort_by(|a, b| {
        let sa = item_net_score(a.benefit, &a.costs, &prices);
        let sb = item_net_score(b.benefit, &b.costs, &prices);
        sa.total_cmp(&sb)
            .then_with(|| a.key.as_bytes().cmp(b.key.as_bytes()))
    });
    for victim in weaker {
        if within_capacities(&rem_usage, &adj_cap) {
            return true;
        }
        for (rem, &cost) in rem_usage.iter_mut().zip(&victim.costs) {
            *rem = (*rem - cost.max(0.0)).max(0.0);
        }
    }
    within_capacities(&rem_usage, &adj_cap)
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

    fn item(id: u8, tier: SubscriptionTier, benefit: f64, costs: ResourceVec) -> DecisionItem {
        DecisionItem {
            key: key(id),
            tier,
            sub_count: match tier {
                SubscriptionTier::Unsubscribed => 0,
                SubscriptionTier::DownstreamSubscribed => 1,
                SubscriptionTier::LocalSubscribed => 1,
            },
            benefit,
            costs,
            protected: false,
            tiebreak_recency_seq: 0,
        }
    }

    #[test]
    fn zero_slack_evictions_when_all_capacities_have_headroom() {
        let caps = [1000.0, 1000.0, 1000.0, 1000.0, 1000.0];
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
        let caps = [100.0, 1000.0, 1000.0, 1000.0, 1000.0];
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
        let caps = [100_000.0, 100_000.0, 100.0, 100_000.0, 100_000.0];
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
        let caps = [100.0, 1000.0, 1000.0, 1000.0, 1000.0];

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
        let caps = [100.0, 1000.0, 100.0, 1000.0, 25.0];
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
}
