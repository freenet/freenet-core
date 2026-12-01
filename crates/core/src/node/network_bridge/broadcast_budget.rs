//! Per-contract outbound broadcast byte budget (#5057).
//!
//! Any third-party WASM contract can impose unbounded outbound broadcast cost
//! on its co-hosts, either accidentally (broken `get_state_delta`, non-converging
//! merge, or frequently republished multi-MB web containers) or deliberately.
//! Cost-pressure eviction (#4861) only acts on zero-demand contracts so it
//! cannot break live subscribed apps.
//!
//! This module enforces a non-destructive per-contract token bucket on actual
//! wire broadcast bytes, independent of subscriber count and independent of
//! whether the contract labels its payload a delta or full state:
//!
//! - When a contract has credit (`tokens >= 0`), its queued legs send normally.
//! - When a contract commits bytes to the wire, its bucket is debited by the
//!   exact wire length (`tokens` may go negative down to `-MAX_DEBT_BYTES` so
//!   a legitimate state larger than the burst never deadlocks).
//! - While `tokens < 0`, `BroadcastQueue::pop_ready` skips that contract's legs
//!   without blocking healthy contracts in the same lane. Because
//!   `BroadcastQueue` holds at most one pending entry per `(contract, peer)`,
//!   any newer updates arriving while deferred overwrite the queued state in
//!   place (`SkipSuperseded`) and coalesce automatically into a single send
//!   once tokens refill.
//! - When a contract has spent over half its burst (`tokens < burst / 2`), at
//!   most one un-debited leg is admitted in flight at a time so a contract
//!   crossing zero cannot launch a full lane's worth of concurrent sends before
//!   the first leg debits its wire bytes.

#![cfg_attr(feature = "simulation_tests", allow(dead_code))]

#[cfg(test)]
use std::sync::atomic::AtomicBool;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use dashmap::DashMap;
use freenet_stdlib::prelude::ContractInstanceId;
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::transport::global_bandwidth::GlobalBandwidthManager;
use crate::util::time_source::DynTimeSource;

/// Default sustained per-contract broadcast ceiling: 4 KiB/s (~14.7 MB/h,
/// ~350 MB/day per contract per node). Offline simulation over 51,791 live
/// `(peer, contract)` series showed 0% throttling on active chat rooms while
/// pacing runaway multi-MB contracts that accounted for >60% of broadcast bytes.
pub(crate) const DEFAULT_CONTRACT_BUDGET_BYTES_PER_SEC: f64 = 4.0 * 1024.0;

/// Default per-contract burst capacity: 2 MiB. Absorbs normal interactive
/// spikes and full-state syncs for medium contracts with zero added delay.
pub(crate) const DEFAULT_CONTRACT_BURST_BYTES: f64 = 2.0 * 1024.0 * 1024.0;

/// Maximum share of a node's configured upload cap (#6375 / #6465) that any
/// single contract's sustained broadcast budget may claim.
pub(crate) const NODE_CAP_SINGLE_CONTRACT_SHARE: f64 = 0.20;

/// Hard lower floor on sustained per-contract rate (512 B/s) so a low upload
/// cap can never divide by zero or freeze convergence.
pub(crate) const MIN_CONTRACT_BUDGET_BYTES_PER_SEC: f64 = 512.0;

/// Ratio of burst capacity (in seconds of sustained rate) when scaling burst
/// down proportionally with a lower node upload cap: 512s * 4 KiB/s = 2 MiB.
const BURST_SECONDS: f64 = DEFAULT_CONTRACT_BURST_BYTES / DEFAULT_CONTRACT_BUDGET_BYTES_PER_SEC;

/// Hard ceiling on negative token debt per contract (50 MiB, matching
/// `MAX_STATE_SIZE`). Prevents unbounded debt accumulation while still letting
/// any valid single state send once its bucket reaches zero.
const MAX_DEBT_BYTES: f64 = 50.0 * 1024.0 * 1024.0;

/// Cap on the sleep duration returned to `drain_lane` for a paced contract.
/// Ensures that raising or clearing the node's live upload cap in the
/// dashboard takes effect within a few seconds without cross-module notify
/// plumbing.
pub(crate) const MAX_WAKE_POLL_INTERVAL: Duration = Duration::from_secs(5);

/// Lower bound on any non-ready wait duration so sub-millisecond floating-point
/// rounding can never return `Duration::ZERO` and busy-spin `drain_lane`.
const MIN_NONZERO_WAIT: Duration = Duration::from_millis(1);

/// Prune fully-refilled idle buckets once the map reaches this size.
const PRUNE_AT: usize = 1024;

/// Hard ceiling on tracked contracts in the budget map (AGENTS.md GC rule).
const MAX_TRACKED: usize = 4096;

#[derive(Debug)]
struct ContractBucket {
    tokens: f64,
    last_refill: Instant,
    in_flight: u32,
    paced: bool,
}

impl ContractBucket {
    fn new(burst: f64, now: Instant) -> Self {
        Self {
            tokens: burst,
            last_refill: now,
            in_flight: 0,
            paced: false,
        }
    }

    fn refill(&mut self, now: Instant, rate_bps: f64, burst: f64) {
        let elapsed = now
            .saturating_duration_since(self.last_refill)
            .as_secs_f64();
        if elapsed > 0.0 {
            self.tokens = (self.tokens + elapsed * rate_bps).min(burst);
            self.last_refill = now;
        } else if self.tokens > burst {
            self.tokens = burst;
        }
    }
}

/// Outcome of checking whether a contract may dispatch another broadcast leg.
pub(crate) enum BudgetDecision {
    /// Contract has budget credit; carry the RAII claim into the send task and
    /// commit actual wire bytes once handed to the transport.
    Ready(BudgetClaim),
    /// Contract's bucket is in debt (`tokens < 0`). `wake_in` is clamped to
    /// `[MIN_NONZERO_WAIT, MAX_WAKE_POLL_INTERVAL]`. `newly_paced` is `true`
    /// only on the first deferral of a pacing episode so telemetry counts
    /// episodes rather than every queue scan.
    Deferred {
        wake_in: Duration,
        newly_paced: bool,
    },
    /// Contract is below half burst and already has an un-debited leg probing;
    /// wait for that leg's [`BudgetClaim`] to commit or drop (which wakes both
    /// lanes).
    InFlightSerialized,
}

/// Per-contract outbound broadcast byte budget shared by `OpManager` and
/// `BroadcastQueue`.
pub(crate) struct BroadcastBudget {
    buckets: DashMap<ContractInstanceId, ContractBucket>,
    time_source: DynTimeSource,
    global_bandwidth: OnceLock<Arc<GlobalBandwidthManager>>,
    default_rate_bps: f64,
    default_burst_bytes: f64,
    prune_at: AtomicUsize,
    untracked_total: AtomicU64,
    #[cfg(test)]
    disabled: AtomicBool,
}

impl BroadcastBudget {
    pub(crate) fn new(time_source: DynTimeSource) -> Self {
        Self::with_limits(
            time_source,
            DEFAULT_CONTRACT_BUDGET_BYTES_PER_SEC,
            DEFAULT_CONTRACT_BURST_BYTES,
        )
    }

    pub(crate) fn with_limits(
        time_source: DynTimeSource,
        default_rate_bps: f64,
        default_burst_bytes: f64,
    ) -> Self {
        Self {
            buckets: DashMap::new(),
            time_source,
            global_bandwidth: OnceLock::new(),
            default_rate_bps: default_rate_bps.max(MIN_CONTRACT_BUDGET_BYTES_PER_SEC),
            default_burst_bytes: default_burst_bytes.max(1.0),
            prune_at: AtomicUsize::new(PRUNE_AT),
            untracked_total: AtomicU64::new(0),
            #[cfg(test)]
            disabled: AtomicBool::new(false),
        }
    }

    /// Wire the node's live `GlobalBandwidthManager` so per-contract ceilings
    /// scale down automatically whenever the operator sets an upload cap.
    pub(crate) fn attach_global_bandwidth(&self, manager: Arc<GlobalBandwidthManager>) {
        drop(self.global_bandwidth.set(manager));
    }

    /// Disable budget pacing in synthetic unit/lane-bound tests that
    /// intentionally blast hundreds of MiB on a single contract.
    #[cfg(test)]
    pub(crate) fn disable_for_test(&self) {
        self.disabled.store(true, Ordering::Relaxed);
    }

    /// Effective `(rate_bps, burst_bytes)` given the node's current live
    /// upload cap. Lock-free (`AtomicUsize::load`).
    pub(crate) fn effective_limits(&self) -> (f64, f64) {
        let rate = match self
            .global_bandwidth
            .get()
            .and_then(|mgr| mgr.effective_total_limit())
        {
            Some(cap_bps) => (cap_bps as f64 * NODE_CAP_SINGLE_CONTRACT_SHARE)
                .min(self.default_rate_bps)
                .max(MIN_CONTRACT_BUDGET_BYTES_PER_SEC),
            None => self.default_rate_bps,
        };
        let burst = self.default_burst_bytes.min(rate * BURST_SECONDS).max(1.0);
        (rate, burst)
    }

    /// Fast read-only check used by `QueueState::evict_oldest` to identify
    /// entries belonging to a contract currently paced by its byte budget.
    pub(crate) fn is_deferred(&self, contract: &ContractInstanceId) -> bool {
        #[cfg(test)]
        if self.disabled.load(Ordering::Relaxed) {
            return false;
        }
        let Some(entry) = self.buckets.get(contract) else {
            return false;
        };
        let (rate, burst) = self.effective_limits();
        let now = self.time_source.now();
        let elapsed = now
            .saturating_duration_since(entry.last_refill)
            .as_secs_f64();
        let projected = (entry.tokens + elapsed * rate).min(burst);
        projected < 0.0
    }

    /// Try to admit one broadcast leg for `contract`.
    pub(crate) fn try_acquire(
        self: &Arc<Self>,
        contract: &ContractInstanceId,
        notify_small: &Arc<Notify>,
        notify_large: &Arc<Notify>,
    ) -> BudgetDecision {
        #[cfg(test)]
        if self.disabled.load(Ordering::Relaxed) {
            return BudgetDecision::Ready(BudgetClaim::noop(
                Arc::clone(self),
                *contract,
                Arc::clone(notify_small),
                Arc::clone(notify_large),
            ));
        }

        let now = self.time_source.now();
        let (rate, burst) = self.effective_limits();

        if self.buckets.len() >= self.prune_at.load(Ordering::Relaxed)
            && !self.buckets.contains_key(contract)
        {
            self.prune(now, rate, burst);
            let survivors = self.buckets.len();
            self.prune_at.store(
                (survivors * 2).clamp(PRUNE_AT, MAX_TRACKED),
                Ordering::Relaxed,
            );
        }

        if self.buckets.len() >= MAX_TRACKED && !self.buckets.contains_key(contract) {
            let total = self.untracked_total.fetch_add(1, Ordering::Relaxed) + 1;
            if total.is_power_of_two() {
                tracing::info!(
                    tracked = MAX_TRACKED,
                    untracked_total = total,
                    "Broadcast budget table full: admitting untracked contract leg (#5057)"
                );
            }
            return BudgetDecision::Ready(BudgetClaim::noop(
                Arc::clone(self),
                *contract,
                Arc::clone(notify_small),
                Arc::clone(notify_large),
            ));
        }

        let mut bucket = self
            .buckets
            .entry(*contract)
            .or_insert_with(|| ContractBucket::new(burst, now));
        bucket.refill(now, rate, burst);

        if bucket.tokens < 0.0 {
            let deficit = -bucket.tokens;
            let raw_wait = Duration::from_secs_f64((deficit / rate).max(0.0));
            let wake_in = raw_wait.clamp(MIN_NONZERO_WAIT, MAX_WAKE_POLL_INTERVAL);
            let newly_paced = !bucket.paced;
            bucket.paced = true;
            return BudgetDecision::Deferred {
                wake_in,
                newly_paced,
            };
        }

        if bucket.tokens < burst * 0.5 && bucket.in_flight >= 1 {
            return BudgetDecision::InFlightSerialized;
        }

        bucket.in_flight = bucket.in_flight.saturating_add(1);
        bucket.paced = false;
        drop(bucket);

        BudgetDecision::Ready(BudgetClaim {
            budget: Arc::clone(self),
            contract: *contract,
            notify_small: Arc::clone(notify_small),
            notify_large: Arc::clone(notify_large),
            active: true,
        })
    }

    fn finish_claim(&self, contract: &ContractInstanceId, wire_bytes: Option<usize>) -> bool {
        let now = self.time_source.now();
        let (rate, burst) = self.effective_limits();
        let mut wake_waiting = false;
        if let Some(mut bucket) = self.buckets.get_mut(contract) {
            bucket.refill(now, rate, burst);
            bucket.in_flight = bucket.in_flight.saturating_sub(1);
            if let Some(bytes) = wire_bytes {
                bucket.tokens = (bucket.tokens - bytes as f64).max(-MAX_DEBT_BYTES);
            }
            if bucket.tokens >= 0.0 {
                wake_waiting = true;
            }
        }
        wake_waiting
    }

    fn prune(&self, now: Instant, rate: f64, burst: f64) {
        self.buckets.retain(|_, b| {
            if b.in_flight > 0 {
                return true;
            }
            let elapsed = now.saturating_duration_since(b.last_refill).as_secs_f64();
            let projected = b.tokens + elapsed * rate;
            projected < burst
        });
    }

    #[cfg(test)]
    pub(crate) fn tracked(&self) -> usize {
        self.buckets.len()
    }

    #[cfg(test)]
    pub(crate) fn tokens_for_test(&self, contract: &ContractInstanceId) -> Option<f64> {
        let now = self.time_source.now();
        let (rate, burst) = self.effective_limits();
        self.buckets.get(contract).map(|b| {
            let elapsed = now.saturating_duration_since(b.last_refill).as_secs_f64();
            (b.tokens + elapsed * rate).min(burst)
        })
    }
}

/// RAII claim for an admitted broadcast leg.
///
/// Call [`Self::commit_wire_bytes`] when bytes are actually handed to the
/// transport. Dropping without committing (e.g. converged skip, `OfferState`
/// `SkipAlreadyHave`, send failure before wire commit, or task abort) releases
/// `in_flight` with zero bytes debited and wakes any serialized sibling legs.
pub(crate) struct BudgetClaim {
    budget: Arc<BroadcastBudget>,
    contract: ContractInstanceId,
    notify_small: Arc<Notify>,
    notify_large: Arc<Notify>,
    active: bool,
}

impl BudgetClaim {
    #[cfg(test)]
    pub(crate) fn noop_for_test() -> Self {
        let clock: DynTimeSource = Arc::new(crate::util::time_source::InstantTimeSrc::new());
        Self::noop(
            Arc::new(BroadcastBudget::new(clock)),
            ContractInstanceId::new([0u8; 32]),
            Arc::new(Notify::new()),
            Arc::new(Notify::new()),
        )
    }

    fn noop(
        budget: Arc<BroadcastBudget>,
        contract: ContractInstanceId,
        notify_small: Arc<Notify>,
        notify_large: Arc<Notify>,
    ) -> Self {
        Self {
            budget,
            contract,
            notify_small,
            notify_large,
            active: false,
        }
    }

    pub(crate) fn commit_wire_bytes(mut self, bytes: usize) {
        if !self.active {
            return;
        }
        self.active = false;
        if self.budget.finish_claim(&self.contract, Some(bytes)) {
            self.notify_small.notify_one();
            self.notify_large.notify_one();
        }
    }
}

impl Drop for BudgetClaim {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        self.active = false;
        if self.budget.finish_claim(&self.contract, None) {
            self.notify_small.notify_one();
            self.notify_large.notify_one();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::time_source::SharedMockTimeSource;

    fn cid(seed: u8) -> ContractInstanceId {
        ContractInstanceId::new([seed; 32])
    }

    fn notifies() -> (Arc<Notify>, Arc<Notify>) {
        (Arc::new(Notify::new()), Arc::new(Notify::new()))
    }

    #[test]
    fn healthy_small_delta_contract_never_throttles_and_runs_concurrently() {
        let clock = SharedMockTimeSource::new();
        let budget = Arc::new(BroadcastBudget::new(Arc::new(clock)));
        let (ns, nl) = notifies();
        let c = cid(1);

        // 12 concurrent 1.5 KiB deltas (River-scale) all admitted concurrently.
        let mut claims = Vec::new();
        for _ in 0..12 {
            match budget.try_acquire(&c, &ns, &nl) {
                BudgetDecision::Ready(claim) => claims.push(claim),
                BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                    panic!("healthy contract with full burst must not be throttled");
                }
            }
        }
        for claim in claims {
            claim.commit_wire_bytes(1500);
        }
        assert!(!budget.is_deferred(&c));
        let rem = budget.tokens_for_test(&c).unwrap();
        assert!(rem > DEFAULT_CONTRACT_BURST_BYTES - 20_000.0);
    }

    #[test]
    fn heavy_contract_defers_after_burst_and_recovers_without_deadlock() {
        let clock = SharedMockTimeSource::new();
        let budget = Arc::new(BroadcastBudget::with_limits(
            Arc::new(clock.clone()),
            4096.0,
            8192.0,
        ));
        let (ns, nl) = notifies();
        let c = cid(2);

        // Single 20 KiB send (> 8 KiB burst!) is admitted when tokens >= 0,
        // leaving -12 KiB deficit (3 seconds at 4 KiB/s).
        let claim = match budget.try_acquire(&c, &ns, &nl) {
            BudgetDecision::Ready(c) => c,
            BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                panic!("initial send must be admitted")
            }
        };
        claim.commit_wire_bytes(20 * 1024);
        assert!(budget.is_deferred(&c));

        // First deferred check reports newly_paced = true, wake_in = 3s.
        match budget.try_acquire(&c, &ns, &nl) {
            BudgetDecision::Deferred {
                wake_in,
                newly_paced,
            } => {
                assert!(
                    newly_paced,
                    "first deferral of episode must flag newly_paced"
                );
                assert_eq!(wake_in, Duration::from_secs(3));
            }
            BudgetDecision::Ready(_) | BudgetDecision::InFlightSerialized => {
                panic!("expected Deferred while in debt")
            }
        }

        // Second check in same pacing episode reports newly_paced = false.
        match budget.try_acquire(&c, &ns, &nl) {
            BudgetDecision::Deferred { newly_paced, .. } => {
                assert!(!newly_paced, "repeat scan must not re-flag newly_paced");
            }
            BudgetDecision::Ready(_) | BudgetDecision::InFlightSerialized => {
                panic!("expected Deferred while still in debt")
            }
        }

        // Advance 3s: bucket refills to 0.0 -> contract is admitted again (no deadlock).
        clock.advance_time(Duration::from_secs(3));
        assert!(!budget.is_deferred(&c));
        match budget.try_acquire(&c, &ns, &nl) {
            BudgetDecision::Ready(claim) => {
                // Dropping without committing leaves tokens at 0.0 (no debit).
                drop(claim);
            }
            BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                panic!("contract must recover once tokens refill to 0")
            }
        }
        assert!(!budget.is_deferred(&c));
    }

    #[test]
    fn serializes_in_flight_legs_below_half_burst_and_wakes_on_drop() {
        let clock = SharedMockTimeSource::new();
        let budget = Arc::new(BroadcastBudget::with_limits(
            Arc::new(clock),
            4096.0,
            10_000.0,
        ));
        let (ns, nl) = notifies();
        let c = cid(3);

        // Drain 6000 B so tokens = 4000 B (< half burst = 5000 B).
        let first = match budget.try_acquire(&c, &ns, &nl) {
            BudgetDecision::Ready(c) => c,
            BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                panic!("first send ready")
            }
        };
        first.commit_wire_bytes(6000);

        // Next leg is admitted (in_flight becomes 1).
        let probe = match budget.try_acquire(&c, &ns, &nl) {
            BudgetDecision::Ready(c) => c,
            BudgetDecision::Deferred { .. } | BudgetDecision::InFlightSerialized => {
                panic!("probe leg should be admitted")
            }
        };
        // Concurrent second leg is serialized while probe is un-debited.
        assert!(matches!(
            budget.try_acquire(&c, &ns, &nl),
            BudgetDecision::InFlightSerialized
        ));

        // Dropping probe undebited (e.g. converged skip) allows the next leg immediately.
        drop(probe);
        assert!(matches!(
            budget.try_acquire(&c, &ns, &nl),
            BudgetDecision::Ready(_)
        ));
    }

    #[test]
    fn scales_with_live_global_bandwidth_cap_and_clamps_wake_interval() {
        let clock = SharedMockTimeSource::new();
        let budget = Arc::new(BroadcastBudget::new(Arc::new(clock)));
        let mgr = Arc::new(GlobalBandwidthManager::new(0, None));
        budget.attach_global_bandwidth(Arc::clone(&mgr));

        // Uncapped -> default 4 KiB/s, 2 MiB burst.
        let (rate, burst) = budget.effective_limits();
        assert_eq!(rate, DEFAULT_CONTRACT_BUDGET_BYTES_PER_SEC);
        assert_eq!(burst, DEFAULT_CONTRACT_BURST_BYTES);

        // Live cap 10,000 B/s -> 20% = 2,000 B/s, burst scaled proportionally.
        mgr.set_total_limit(10_000);
        let (rate_capped, burst_capped) = budget.effective_limits();
        assert_eq!(rate_capped, 2_000.0);
        assert_eq!(burst_capped, 2_000.0 * BURST_SECONDS);

        // Very large deficit clamps wake_in to MAX_WAKE_POLL_INTERVAL (5s).
        let (ns, nl) = notifies();
        let c = cid(4);
        if let BudgetDecision::Ready(claim) = budget.try_acquire(&c, &ns, &nl) {
            claim.commit_wire_bytes(10 * 1024 * 1024);
        }
        match budget.try_acquire(&c, &ns, &nl) {
            BudgetDecision::Deferred { wake_in, .. } => {
                assert_eq!(wake_in, MAX_WAKE_POLL_INTERVAL);
            }
            BudgetDecision::Ready(_) | BudgetDecision::InFlightSerialized => {
                panic!("expected clamped Deferred wake")
            }
        }

        // Clearing live cap restores 4 KiB/s immediately.
        mgr.set_total_limit(0);
        assert_eq!(
            budget.effective_limits().0,
            DEFAULT_CONTRACT_BUDGET_BYTES_PER_SEC
        );
    }

    #[test]
    fn prunes_fully_refilled_idle_buckets() {
        let clock = SharedMockTimeSource::new();
        let budget = Arc::new(BroadcastBudget::with_limits(
            Arc::new(clock.clone()),
            4096.0,
            4096.0,
        ));
        let (ns, nl) = notifies();
        // Insert exactly PRUNE_AT entries (below prune trigger during the loop),
        // then advance past full refill so the very next insert crosses PRUNE_AT
        // and sweeps all idle refilled buckets.
        for i in 0..PRUNE_AT {
            let mut bytes = [0u8; 32];
            bytes[..4].copy_from_slice(&(i as u32).to_le_bytes());
            let c = ContractInstanceId::new(bytes);
            if let BudgetDecision::Ready(claim) = budget.try_acquire(&c, &ns, &nl) {
                claim.commit_wire_bytes(100);
            }
        }
        assert_eq!(budget.tracked(), PRUNE_AT);
        // Advance past full refill (1s refills 4096 B) and trigger prune on next insert.
        clock.advance_time(Duration::from_secs(2));
        let trigger = cid(0xFF);
        let _ = budget.try_acquire(&trigger, &ns, &nl);
        assert_eq!(
            budget.tracked(),
            1,
            "fully refilled idle buckets must be pruned"
        );
    }
}
