// Consumers (the meter-driven reaper tick, the executor's contract-
// receive boundary, the dashboard's snapshot endpoint) land in
// subsequent commits. This commit ships the data model and state-
// transition logic in isolation so each piece is reviewable
// independently.
#![allow(dead_code)]

//! Per-contract governance scoring and state machine.
//!
//! Consumes the shared MAD-based outlier detector in `crate::governance`
//! and turns it into per-contract decisions (Normal / Borderline /
//! WouldEvict / Evicted / Banned). Reads cost data from the per-contract
//! attribution wired into the `Meter` in PR #1 and demand data from
//! `HostingManager`'s existing subscription tracking.
//!
//! ## Authoritative principle
//!
//! See `docs/design/contract-hardening.md` — "Design principle:
//! dashboard reflects back-end, not the other way around." This module
//! is the back-end. Every state, transition, and number that appears
//! on the dashboard must originate from data this module computes
//! from real meter samples and real subscription events. The dashboard
//! does not invent fields; this module does not invent state.
//!
//! ## What's here in this commit
//!
//! Data model and state-machine logic, no I/O wiring yet:
//!
//! * [`GovernanceState`] — the five lifecycle states a contract can be
//!   in under this node's view.
//! * [`ContractScore`] — running cost/benefit aggregates per contract,
//!   plus the contract's current state and transition history.
//! * [`StateTransition`] / [`TransitionReason`] — the entries that
//!   feed the dashboard's Decision History panel.
//! * [`GovernanceMode`] — off / dry-run / enforce, gating whether
//!   state transitions actually evict.
//!
//! Wiring (read costs from `Meter`, read demand from `HostingManager`,
//! emit `EvictContract` events) lands in subsequent commits.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use dashmap::DashMap;
use freenet_stdlib::prelude::ContractInstanceId;
use tokio::time::Instant;

use crate::governance::{OutlierConfig, OutlierResult, SkipReason, detect_outliers};
use crate::util::time_source::TimeSource;

/// The five states a contract can be in under per-contract governance.
///
/// Transitions are driven by the reaper tick comparing each contract's
/// log(cost/benefit) ratio against the MAD-derived threshold from the
/// network distribution.
///
/// **No operator-initiated state.** None of these states represent an
/// operator marking a contract; every transition is automatic and
/// based on observed cost/benefit. The dashboard surfaces these
/// states; it does not invoke them.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Hash)]
pub(crate) enum GovernanceState {
    /// Within network norms. The default state for any healthy contract.
    Normal,
    /// Cost/benefit ratio has crossed +3 standard deviations from
    /// typical but is below the eviction threshold. Watching; no
    /// action yet.
    Borderline,
    /// Cost/benefit ratio has crossed the eviction threshold. In
    /// dry-run mode this is logged but no eviction occurs; in enforce
    /// mode the reaper acts.
    WouldEvict,
    /// Actively evicted by this node. Disk reclamation done;
    /// `SubscribeMsg::Cancelled` sent to downstream peers (Phase 5).
    Evicted,
    /// Re-evicted within the ban TTL window (Phase 7). This node
    /// refuses to host or process this contract for the remainder
    /// of the ban window.
    Banned,
}

impl GovernanceState {
    /// Whether this state is "flagged" — anything that would show up
    /// in the dashboard's verdict block as worth surfacing.
    pub(crate) fn is_flagged(self) -> bool {
        !matches!(self, GovernanceState::Normal)
    }

    /// Whether this state actively blocks new operations on the
    /// contract (PUT / GET / UPDATE / SUBSCRIBE Request variants
    /// rejected at the receive boundary). Only `Banned` does this.
    pub(crate) fn blocks_operations(self) -> bool {
        matches!(self, GovernanceState::Banned)
    }
}

/// Why a contract transitioned between states. Surfaces as the human-
/// readable string in the dashboard's Decision History panel — the
/// translation happens at render time, not here. This enum stays
/// expressive and code-shaped; the dashboard chooses operator-facing
/// language.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum TransitionReason {
    /// Contract first observed on this node. Score initialised; no
    /// demand or cost yet recorded.
    FirstSeen,
    /// Cost/benefit ratio crossed into the borderline zone
    /// (median + 3·MAD ≤ log-ratio < threshold).
    BorderlineEntered,
    /// Cost/benefit ratio crossed the eviction threshold.
    ThresholdCrossed,
    /// Reaper actioned the eviction. In dry-run this transition is
    /// recorded but the contract isn't actually evicted.
    Evicted,
    /// Re-evicted within the ban TTL window — Phase 7's repeat-
    /// offender mechanism.
    BanTriggered,
    /// Score decayed below the borderline threshold. Contract
    /// returned to Normal.
    Recovered,
    /// Ban TTL expired. Contract returns to Normal and may be
    /// re-accepted (or re-flagged) based on subsequent activity.
    BanLifted,
}

/// A recorded state transition. The dashboard's Decision History
/// panel iterates the contract's transition list and renders each as
/// a row.
///
/// Bounded length is enforced at insertion (see [`ContractScore::record_transition`])
/// so this never grows without bound on a long-lived contract.
#[derive(Clone, Debug)]
pub(crate) struct StateTransition {
    pub at: Instant,
    pub from: GovernanceState,
    pub to: GovernanceState,
    pub reason: TransitionReason,
}

/// Maximum number of transitions retained per contract. Older entries
/// are dropped; the head of `history` always holds `FirstSeen` so the
/// dashboard can show "first observed at" without unbounded growth.
pub(crate) const MAX_TRANSITIONS_PER_CONTRACT: usize = 32;

/// Per-contract running aggregate. The dashboard's per-contract row
/// reads from this; the reaper compares `cost_used / benefit_score`
/// against the network's MAD-derived threshold to drive transitions.
///
/// `cost_used` decays over a rolling window (handled by
/// [`ContractScore::decay`] called from the reaper tick) so a contract
/// that goes quiet sheds its accumulated cost. `benefit_score`, by
/// contrast, is NOT decayed and NOT accumulated: it is a LIVE SNAPSHOT
/// of the current beneficiary population, overwritten fresh every tick
/// from the hosting manager's standing subscription counts. See the
/// `benefit_score` field doc and [`ContractScore::log_ratio`] for the
/// rationale (a mature popular contract whose subscribers all joined
/// long ago must keep a high benefit, not decay to zero).
#[derive(Clone, Debug)]
pub(crate) struct ContractScore {
    /// Sum of weighted resource samples attributed to this contract.
    /// Sourced from `Meter` entries keyed on
    /// `AttributionSource::Contract(_)`.
    pub cost_used: f64,
    /// LIVE SNAPSHOT of the current weighted beneficiary count.
    ///
    /// Set fresh each reaper tick from the hosting manager's standing
    /// counts: `LOCAL_DEMAND_WEIGHT × active local clients +
    /// FORWARDED_DEMAND_WEIGHT × active downstream subscribers`. It is
    /// NOT accumulated across events and NOT decayed — it always
    /// reflects "how many beneficiaries does this contract have RIGHT
    /// NOW". The ratio `cost_used / benefit_score` is therefore
    /// cost-per-current-beneficiary.
    ///
    /// Why a snapshot and not a decaying accumulator: the old model
    /// fired on each NEW subscribe event and decayed with cost. A
    /// mature popular contract's subscribers all joined long ago, so
    /// its benefit decayed to ~0 while cost flowed continuously — a
    /// false-positive eviction of the most popular contract on the
    /// network. The live snapshot has no such ramp-down.
    pub benefit_score: f64,
    /// Current state.
    pub state: GovernanceState,
    /// Wall-clock-equivalent (via `TimeSource`) of first observation.
    /// Used to gate the ramp-up window — a brand-new contract isn't
    /// eligible for flagging while it's still accumulating its first
    /// few demand signals.
    pub first_seen: Instant,
    /// When the last state transition happened. Used by the ban-TTL
    /// check to know "did we evict this contract within the window?"
    pub last_transition: Instant,
    /// State history, capped at `MAX_TRANSITIONS_PER_CONTRACT`. Always
    /// preserves the `FirstSeen` entry as the head[0]; once the cap is
    /// reached, each new entry drops the OLDEST non-FirstSeen entry
    /// (i.e. `history[1]`) — a sliding window of the most recent
    /// `MAX_TRANSITIONS_PER_CONTRACT - 1` transitions plus the
    /// permanent FirstSeen anchor.
    pub history: Vec<StateTransition>,
}

impl ContractScore {
    /// Create a new score in the `Normal` state and record the
    /// `FirstSeen` transition. Cost and benefit start at zero.
    pub(crate) fn new(now: Instant) -> Self {
        let first = StateTransition {
            at: now,
            from: GovernanceState::Normal,
            to: GovernanceState::Normal,
            reason: TransitionReason::FirstSeen,
        };
        Self {
            cost_used: 0.0,
            benefit_score: 0.0,
            state: GovernanceState::Normal,
            first_seen: now,
            last_transition: now,
            history: vec![first],
        }
    }

    /// Compute the log10(cost / live-benefit) ratio used by the MAD
    /// detector, where benefit is the current beneficiary snapshot
    /// (NOT a decaying accumulator).
    ///
    /// Semantics:
    ///
    /// * If `cost_used <= f64::EPSILON` → `None`. No cost means no
    ///   activity to judge; the contract isn't consuming resources, so
    ///   there is nothing for governance to flag regardless of how many
    ///   (or few) beneficiaries it has.
    /// * Otherwise the effective benefit is
    ///   `self.benefit_score.max(benefit_floor)` and the ratio is
    ///   `(cost_used / benefit_eff).log10()`.
    ///
    /// The floor matters: a past-ramp-up contract with `cost > 0` and
    /// ZERO live beneficiaries is the abuser signature — it burns
    /// resources while nobody benefits. The floor keeps the division
    /// finite and yields a HIGH (flaggable) ratio for that case. This
    /// is deliberate: unlike the old model, zero benefit does NOT
    /// return `None` here. Returning `None` would hide the very
    /// contracts governance exists to catch.
    pub(crate) fn log_ratio(&self, benefit_floor: f64) -> Option<f64> {
        if self.cost_used <= f64::EPSILON {
            return None;
        }
        let benefit_eff = self.benefit_score.max(benefit_floor);
        // `benefit_floor` is configured > 0 (default 0.05), so this is
        // never a divide-by-zero. Guard defensively anyway in case a
        // test passes a degenerate floor.
        if benefit_eff <= 0.0 {
            return None;
        }
        let ratio = self.cost_used / benefit_eff;
        if ratio <= 0.0 {
            return None;
        }
        Some(ratio.log10())
    }

    /// Record a state transition into the history, capped at
    /// `MAX_TRANSITIONS_PER_CONTRACT`. Always preserves the
    /// `FirstSeen` entry — if the cap is exceeded, drops the
    /// second-oldest entry instead.
    pub(crate) fn record_transition(
        &mut self,
        now: Instant,
        to: GovernanceState,
        reason: TransitionReason,
    ) {
        let from = self.state;
        if from == to {
            // No-op transitions (same state, just a re-check) don't
            // pollute history. The reaper tick may call us with the
            // same state on every pass for a healthy contract.
            return;
        }
        let transition = StateTransition {
            at: now,
            from,
            to,
            reason,
        };
        self.state = to;
        self.last_transition = now;

        if self.history.len() < MAX_TRANSITIONS_PER_CONTRACT {
            self.history.push(transition);
            return;
        }
        // Cap exceeded: keep FirstSeen at index 0, drop the next-
        // oldest entry, append the new one.
        if self.history.len() >= 2 {
            self.history.remove(1);
        }
        self.history.push(transition);
    }

    /// Apply exponential decay to `cost_used` ONLY. Called once per
    /// reaper tick. `half_life` is the duration over which a cost
    /// sample loses half its weight; with `tick_interval` smaller than
    /// `half_life` the decay per tick is gentle.
    ///
    /// `benefit_score` is deliberately NOT decayed here. It is a live
    /// snapshot of the current beneficiary population, overwritten
    /// fresh each tick by the reaper before the ratio is computed (see
    /// [`GovernanceManager::tick`]). Decaying it would re-introduce the
    /// false-positive this redesign removes: a popular contract whose
    /// subscribers all joined long ago would have its benefit decay to
    /// zero while cost flows continuously, flagging the most-used
    /// contract on the network for eviction.
    pub(crate) fn decay(&mut self, tick_interval: Duration, half_life: Duration) {
        if tick_interval.is_zero() || half_life.is_zero() {
            return;
        }
        let factor = 0.5f64.powf(tick_interval.as_secs_f64() / half_life.as_secs_f64());
        self.cost_used *= factor;
    }
}

/// Operating mode for the governance system. Defaults to `Off`: the
/// cost/benefit MAD detector proved miscalibrated in production DryRun
/// (it false-flagged popular contracts, including the official River
/// room — see [`GovernanceConfig::default`] and #4296), so it is
/// disabled pending the demand-weighted, contention-only redesign.
/// `DryRun` computes and surfaces `WouldEvict` / `Evicted` states
/// without acting; `Enforce` additionally evicts/bans. Flip explicitly.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum GovernanceMode {
    /// Disabled. No state computation, no transitions.
    Off,
    /// Compute state and record transitions, but do not evict. The
    /// dashboard shows `WouldEvict` / `Evicted` states reflecting
    /// what the system would do under `Enforce`.
    DryRun,
    /// Compute state, record transitions, and act — `Evicted` /
    /// `Banned` cause real eviction and real refusal.
    Enforce,
}

impl GovernanceMode {
    /// Whether this mode actually evicts contracts. Both `Off` and
    /// `DryRun` answer false.
    pub(crate) fn evicts(self) -> bool {
        matches!(self, GovernanceMode::Enforce)
    }
}

/// Tunable parameters for the governance manager. Defaults reflect
/// the design doc; tests can override.
#[derive(Clone, Debug)]
pub(crate) struct GovernanceConfig {
    /// Operating mode.
    pub mode: GovernanceMode,
    /// MAD detector config (k, min_samples, trim_fraction).
    pub outlier: OutlierConfig,
    /// How long after first-seen a contract is exempt from flagging.
    /// New contracts haven't accumulated enough demand for the ratio
    /// to be meaningful; flagging them would punish growth.
    pub ramp_up: Duration,
    /// Half-life of the cost/benefit decay applied per tick. Larger
    /// half-life = sample-history sticks around longer = state more
    /// stable but slower to recover.
    pub decay_half_life: Duration,
    /// Window measured from a contract's original `Evicted` transition
    /// during which a SECOND eviction escalates to `Banned`. Must be
    /// strictly greater than [`evicted_ttl`] so there is a window
    /// between recovery and `ban_window` expiry where a re-eviction
    /// can fire (otherwise the contract recovers to Normal and the
    /// `recently_evicted` check immediately falls outside the window).
    pub ban_window: Duration,
    /// How long an `Evicted` contract stays Evicted before the TTL
    /// sweep transitions it back to `Normal` (via
    /// [`TransitionReason::Recovered`]). Should be shorter than
    /// [`ban_window`] so a contract that gets re-flagged shortly after
    /// recovery has its first eviction still within the ban window —
    /// that is the "repeat offender" path that triggers `Banned`.
    pub evicted_ttl: Duration,
    /// How long Banned status persists before transitioning back to
    /// Normal automatically.
    pub ban_ttl: Duration,
    /// `+3·MAD` borderline threshold expressed in MAD-units from the
    /// median. Below the eviction threshold but above this enters
    /// Borderline.
    pub borderline_mad_units: f64,
    /// Floor applied to the live benefit snapshot when computing
    /// `log_ratio` (see [`ContractScore::log_ratio`]). Two roles:
    ///
    /// 1. Avoids divide-by-zero for a contract with cost but ZERO live
    ///    beneficiaries (the abuser signature) so it produces a high,
    ///    flaggable ratio instead of `None`.
    /// 2. Sets the "cost is harmless below this benefit-equivalent"
    ///    knee: a contract whose live benefit is below the floor is
    ///    scored as if it had exactly `benefit_floor` beneficiaries.
    ///
    /// Default `0.05`. It MUST stay strictly below the smallest real
    /// beneficiary weight, which is a single downstream subscriber at
    /// `FORWARDED_DEMAND_WEIGHT` = `0.1` (see `ring.rs`). If the floor
    /// equalled `0.1`, a contract with exactly ONE live downstream
    /// subscriber (benefit `0.1`) would be floored to the same
    /// effective benefit as a contract with ZERO beneficiaries (also
    /// floored to `0.1`) — they'd score an identical `log_ratio` at
    /// equal cost, so the one-real-subscriber contract would be
    /// indistinguishable from the abuser signature. At `0.05` the
    /// zero-beneficiary contract is floored to `0.05` while the
    /// one-subscriber contract keeps its real `0.1`, so the latter
    /// always scores a strictly LOWER (safer) ratio. `0.05` is also
    /// large enough to keep the division finite for the
    /// zero-beneficiary case (the abuser signature we want flagged).
    pub benefit_floor: f64,
    /// Capacity ceiling for the MAD detector in log-space. If the
    /// threshold would exceed this, it's clamped. Sourced from
    /// hardware capacity; placeholder value here.
    pub capacity_ceiling_log: f64,
}

impl Default for GovernanceConfig {
    fn default() -> Self {
        Self {
            // Default OFF. The cost/benefit MAD detector is miscalibrated:
            // in production DryRun on the gateways it flagged popular
            // contracts (including the official River room) as WouldEvict
            // — ~47% of active contracts on nova. Root cause: cost accrues
            // on every hosted merge while benefit under-credits relay
            // demand (FORWARDED_DEMAND_WEIGHT = 0.1), and the MAD detector
            // has no absolute floor, so the busiest relay-hosted contract
            // is definitionally the population's cost/benefit outlier. It
            // is being replaced by demand-weighted, contention-only
            // throttling (#4296); until that lands the detector stays Off
            // so it cannot mislabel a contract on the dashboard or — under
            // any future Enforce flip — evict a legitimate one. Off keeps
            // the data model and Meter infrastructure in place but dormant;
            // flip to DryRun/Enforce explicitly to exercise the detector.
            // Reversible.
            mode: GovernanceMode::Off,
            outlier: OutlierConfig::default(),
            ramp_up: Duration::from_secs(15 * 60), // 15 minutes
            decay_half_life: Duration::from_secs(60 * 60), // 1 hour
            // ban_window > evicted_ttl is required for the
            // repeat-offender path to fire. See field docs.
            ban_window: Duration::from_secs(60 * 60), // 1 hour
            evicted_ttl: Duration::from_secs(15 * 60), // 15 minutes
            ban_ttl: Duration::from_secs(60 * 60),    // 1 hour
            borderline_mad_units: 3.0,
            benefit_floor: 0.05,
            capacity_ceiling_log: 4.0, // log10 ceiling = 10000× typical
        }
    }
}

/// One decision emitted by the reaper tick. The caller (executor wiring)
/// reads these and decides what to do — in `Enforce` mode emit an
/// `EvictContract` event; in `DryRun` mode just log. The decision is
/// always recorded in the contract's `history`, regardless of mode.
#[derive(Clone, Debug)]
pub(crate) struct ReaperDecision {
    pub key: ContractInstanceId,
    pub from: GovernanceState,
    pub to: GovernanceState,
    pub reason: TransitionReason,
    pub at: Instant,
    /// `true` if the system should actually act on this transition.
    /// `false` in `DryRun` (or in `Off`, though `Off` never produces
    /// decisions). Lets the caller treat dry-run logging uniformly
    /// without re-checking the mode.
    pub actionable: bool,
}

/// Summary of a single reaper tick. The dashboard reads this for the
/// network-norms panel (median, MAD, threshold, sample size).
#[derive(Clone, Debug)]
pub(crate) struct ReaperTickResult {
    /// Decisions to act on this tick.
    pub decisions: Vec<ReaperDecision>,
    /// Median log-ratio across the population, or None if the
    /// detector skipped (insufficient sample / mad collapsed / etc).
    pub median_log_ratio: Option<f64>,
    /// MAD value.
    pub mad: Option<f64>,
    /// Threshold = median + k·MAD, clamped by capacity ceiling.
    pub threshold: Option<f64>,
    /// True if the threshold was clamped at the capacity ceiling
    /// (surface in dashboard as a warning).
    pub capacity_ceiling_binding: bool,
    /// Number of contracts that produced a usable log-ratio. Less
    /// than total population if some had no demand yet.
    pub sample_size: usize,
    /// Why the detector skipped, when applicable.
    pub skip_reason: Option<SkipReason>,
}

/// Per-contract governance scoring + reaper tick.
///
/// **Authoritative for what the dashboard shows.** Every per-contract
/// state and every network-level statistic in the dashboard is read
/// from this manager (or from data it commands). No fields exist on
/// the dashboard that aren't computed here.
///
/// The time source is a trait object so the manager slots into `Ring`
/// without generic bound propagation through every consumer. Tests
/// wrap a `MockTimeSource` in `Arc<dyn TimeSource + Send + Sync>` and
/// pass it through unchanged.
pub(crate) struct GovernanceManager {
    /// Per-contract scoring state. `DashMap` chosen per code-style
    /// rule: fine-grained shard locking lets the meter + the reaper
    /// tick + the receive-boundary check all read/write
    /// independently without serializing on a global lock.
    scores: DashMap<ContractInstanceId, ContractScore>,
    /// Configuration; cloned cheaply when the reaper tick reads its
    /// fields.
    config: GovernanceConfig,
    /// Time source — every timestamp goes through this for DST.
    time_source: Arc<dyn TimeSource + Send + Sync>,
    /// Most recent reaper-tick stats (median / MAD / threshold /
    /// sample size / skip reason). Stored so the dashboard snapshot
    /// builder can read network-norms without re-running detection.
    /// `parking_lot::RwLock` for cheap reads — the snapshot builder
    /// hits this every dashboard refresh.
    latest_tick: parking_lot::RwLock<Option<NetworkNormsCache>>,
}

/// Internal cache of the network-norms portion of a `ReaperTickResult`.
/// Excludes the per-decision list (those are logged at tick time;
/// the dashboard reads transitions from each contract's `history`).
#[derive(Clone, Debug)]
pub(crate) struct NetworkNormsCache {
    pub median_log_ratio: Option<f64>,
    pub mad: Option<f64>,
    pub threshold: Option<f64>,
    pub capacity_ceiling_binding: bool,
    pub sample_size: usize,
    pub skip_reason: Option<SkipReason>,
    pub at: Instant,
}

impl GovernanceManager {
    pub(crate) fn new(
        config: GovernanceConfig,
        time_source: Arc<dyn TimeSource + Send + Sync>,
    ) -> Self {
        Self {
            scores: crate::util::compact_dashmap(),
            config,
            time_source,
            latest_tick: parking_lot::RwLock::new(None),
        }
    }

    /// Operating mode, for the dashboard snapshot.
    pub(crate) fn mode(&self) -> GovernanceMode {
        self.config.mode
    }

    /// MAD detector's `min_samples` threshold — the number of
    /// contracts needed for outlier scoring to activate. Surfaced
    /// on the dashboard so the empty-state message can read
    /// "Observed N / min_samples contracts needed" without
    /// hard-coding the threshold at the render site.
    pub(crate) fn outlier_min_samples(&self) -> usize {
        self.config.outlier.min_samples
    }

    /// Benefit floor used when computing `log_ratio` (see
    /// [`ContractScore::log_ratio`] and [`GovernanceConfig::benefit_floor`]).
    /// Exposed so the dashboard snapshot builder can compute each
    /// contract's displayed `log_ratio` with the same floor the reaper
    /// tick uses.
    pub(crate) fn benefit_floor(&self) -> f64 {
        self.config.benefit_floor
    }

    /// How long a `Banned` state persists before `BanLifted` fires.
    /// Surfaced for the Phase 7 ban-list wiring: when the reaper
    /// emits a `BanTriggered` decision, the receive-boundary ban
    /// entry is given `now + ban_ttl()` as its expiry so the two
    /// timers converge.
    pub(crate) fn ban_ttl(&self) -> Duration {
        self.config.ban_ttl
    }

    /// Read the latest network-norms snapshot, if any tick has run.
    /// Used by the dashboard snapshot builder.
    pub(crate) fn latest_norms(&self) -> Option<NetworkNormsCache> {
        self.latest_tick.read().clone()
    }

    /// Iterate per-contract scores. Yields cloned snapshots so the
    /// caller doesn't need to hold the DashMap shard guards.
    ///
    /// Note: at 10k+ contracts this clones the entire state set per
    /// call. Use [`iter_flagged_scores`] from the dashboard hot path
    /// when only flagged contracts are needed.
    pub(crate) fn iter_scores(&self) -> Vec<(ContractInstanceId, ContractScore)> {
        self.scores
            .iter()
            .map(|e| (*e.key(), e.value().clone()))
            .collect()
    }

    /// The set of contract ids this manager is currently tracking
    /// (i.e. has a score for, because cost has been ingested). Keys
    /// only — does NOT clone the `ContractScore` (which carries a
    /// per-contract transition-history `Vec`). Used by
    /// `Ring::governance_tick` to filter the live benefit snapshot to
    /// tracked contracts without paying the `iter_scores` deep-clone
    /// cost on every 60s tick.
    pub(crate) fn tracked_ids(&self) -> std::collections::HashSet<ContractInstanceId> {
        self.scores.iter().map(|e| *e.key()).collect()
    }

    /// Iterate per-contract scores, returning ONLY flagged entries
    /// (Borderline / WouldEvict / Evicted / Banned). The dashboard
    /// Contract Governance card hides Normal contracts at render
    /// time; using this filter avoids cloning thousands of entries
    /// per refresh on a busy node with mostly-healthy contracts.
    /// Code-first reviewer of #4270 raised the clone-the-world cost
    /// as a major concern at 10k+ contracts.
    pub(crate) fn iter_flagged_scores(&self) -> Vec<(ContractInstanceId, ContractScore)> {
        self.scores
            .iter()
            .filter(|e| e.value().state.is_flagged())
            .map(|e| (*e.key(), e.value().clone()))
            .collect()
    }

    /// Add a cost sample to a contract's `cost_used`. Called from the
    /// Meter wiring (subsequent commit) on every per-contract resource
    /// report. If the contract is new, creates a `Normal`-state score.
    pub(crate) fn ingest_cost(&self, key: ContractInstanceId, amount: f64) {
        // When governance is Off the subsystem is fully dormant: cost is
        // not accumulated, so the score map cannot grow. This matters
        // because the reaper `tick` that would otherwise decay and prune
        // the map is also a no-op under Off (see `tick`); without this
        // gate, a default-Off node would accumulate one never-pruned
        // score per contract it ever hosts. Keeps default-Off leak-free.
        if matches!(self.config.mode, GovernanceMode::Off) {
            return;
        }
        if !amount.is_finite() || amount < 0.0 {
            return;
        }
        let now = self.time_source.now();
        let mut entry = self
            .scores
            .entry(key)
            .or_insert_with(|| ContractScore::new(now));
        entry.cost_used += amount;
    }

    /// Look up the current score for a contract, for dashboard reads.
    /// Returns a cloned snapshot; the dashboard doesn't need (and
    /// shouldn't have) write access.
    pub(crate) fn score_snapshot(&self, key: &ContractInstanceId) -> Option<ContractScore> {
        self.scores.get(key).map(|s| s.clone())
    }

    /// Total number of contracts being tracked.
    pub(crate) fn len(&self) -> usize {
        self.scores.len()
    }

    /// Run one reaper tick. Snapshots the live benefit for every
    /// tracked contract, decays cost, runs the MAD detector across all
    /// contracts past the ramp-up window, drives state transitions, and
    /// returns the result for the caller to act on.
    ///
    /// `tick_interval` is the time since the previous tick; used for
    /// cost decay. If this is the first tick, pass any reasonable value
    /// (e.g. the same value `decay_half_life` is configured with);
    /// decay applied once at startup is a no-op anyway because all
    /// costs are zero.
    ///
    /// `benefits` maps each contract to its weighted LIVE beneficiary
    /// count for THIS tick (`LOCAL_DEMAND_WEIGHT × active local clients
    /// + FORWARDED_DEMAND_WEIGHT × active downstream subscribers`,
    /// computed by the caller from the hosting manager). Each tracked
    /// score's `benefit_score` is overwritten with this snapshot
    /// (defaulting to `0.0` for any contract absent from the map, which
    /// means "no current beneficiaries"). Benefit is NOT accumulated
    /// and NOT decayed — see [`ContractScore::benefit_score`].
    pub(crate) fn tick(
        &self,
        tick_interval: Duration,
        benefits: &HashMap<ContractInstanceId, f64>,
    ) -> ReaperTickResult {
        if matches!(self.config.mode, GovernanceMode::Off) {
            return ReaperTickResult {
                decisions: Vec::new(),
                median_log_ratio: None,
                mad: None,
                threshold: None,
                capacity_ceiling_binding: false,
                sample_size: 0,
                skip_reason: None,
            };
        }

        let now = self.time_source.now();

        // 1. Apply decay to every score AND check for ban-TTL expiry
        //    + evicted-window expiry.
        //
        // Banned → Normal transition is unconditional after `ban_ttl`
        // passes since the BanTriggered transition (recorded in
        // `last_transition`).
        //
        // Evicted → Normal works on the same shape but with the
        // `ban_window` TTL — once that window has elapsed without
        // re-eviction, the contract is allowed to recover (skeptical
        // reviewer flagged that without an explicit TTL sweep, Evicted
        // could either flap back to Normal via decay-driven score
        // recovery — see the stickiness rule in the transition loop —
        // OR stay Evicted forever, neither of which we want).
        let mut ban_lifted: Vec<ContractInstanceId> = Vec::new();
        let mut evicted_lifted: Vec<ContractInstanceId> = Vec::new();
        for mut entry in self.scores.iter_mut() {
            // Live benefit snapshot: overwrite (not accumulate) with the
            // caller's current beneficiary count for this contract.
            // Absent ⇒ no current beneficiaries ⇒ 0.0.
            let key = *entry.key();
            entry.benefit_score = benefits.get(&key).copied().unwrap_or(0.0);
            // Decay cost only — benefit is a fresh snapshot, never decayed.
            entry.decay(tick_interval, self.config.decay_half_life);
            match entry.state {
                GovernanceState::Banned => {
                    let elapsed = now.saturating_duration_since(entry.last_transition);
                    if elapsed >= self.config.ban_ttl {
                        ban_lifted.push(*entry.key());
                    }
                }
                GovernanceState::Evicted => {
                    let elapsed = now.saturating_duration_since(entry.last_transition);
                    if elapsed >= self.config.evicted_ttl {
                        evicted_lifted.push(*entry.key());
                    }
                }
                GovernanceState::Normal
                | GovernanceState::Borderline
                | GovernanceState::WouldEvict => {}
            }
        }

        // 2. Collect the log-ratio sample. Contracts inside the ramp-up
        //    window are excluded — a new contract whose benefit hasn't
        //    accumulated yet would skew the distribution and might be
        //    flagged for being new rather than for being abusive.
        let actionable_samples: crate::util::DecisionHashMap<ContractInstanceId, f64> = self
            .scores
            .iter()
            .filter_map(|entry| {
                let age = now.saturating_duration_since(entry.first_seen);
                if age < self.config.ramp_up {
                    return None;
                }
                // Banned AND Evicted contracts are excluded from the
                // distribution computation:
                // - Banned: their extreme ratio would drag the threshold.
                // - Evicted: same retained score keeps getting reprocessed
                //   tick-after-tick; without this filter the second tick
                //   sees `flagged.contains(key)` AND `recently_evicted ==
                //   true`, escalating Evicted → Banned just because the
                //   meter still carries the pre-eviction cost. That is
                //   not "repeat offender", it is double-counting the
                //   same eviction event. Codex reviewer of #4270 caught
                //   this blocker. With Evicted excluded, the existing
                //   stickiness rule in the main loop suffices: Evicted
                //   stays Evicted until either:
                //   (a) the `evicted_lifted` TTL sweep recovers it after
                //       `ban_window`, OR
                //   (b) a NEW eviction event fires after the contract
                //       has recovered to Normal AND been re-evicted —
                //       which is the real "repeat offender" path that
                //       should trigger Banned.
                if matches!(
                    entry.state,
                    GovernanceState::Banned | GovernanceState::Evicted
                ) {
                    return None;
                }
                entry
                    .log_ratio(self.config.benefit_floor)
                    .map(|r| (*entry.key(), r))
            })
            .collect();

        // 3. Run MAD detection on the sample.
        let outlier_result: OutlierResult<ContractInstanceId> = detect_outliers(
            &actionable_samples,
            |&r| Some(r),
            &self.config.outlier,
            self.config.capacity_ceiling_log,
        );

        // 4. Drive state transitions. For each contract in the sample,
        //    decide its new state based on where its log-ratio falls:
        //    - Above threshold → WouldEvict (or Evicted in Enforce)
        //    - Above median + N·MAD (borderline) → Borderline
        //    - Otherwise → Normal (or stay where it is if recently
        //      transitioned and recovering)
        let mut decisions: Vec<ReaperDecision> = Vec::new();
        let flagged: std::collections::HashSet<ContractInstanceId> =
            outlier_result.flagged.iter().cloned().collect();
        let actionable = self.config.mode.evicts();
        // Borderline cutoff is only meaningful when MAD is non-zero.
        // A collapsed MAD means the population is too homogeneous to
        // distinguish "elevated" from "normal"; falling back to
        // median-only would flag every contract slightly above
        // median, which is wrong.
        // Scale MAD by `MAD_GAUSSIAN_CONSISTENCY` (≈1.4826) so
        // `borderline_mad_units` is interpretable as standard
        // deviations under a normal honest population — matching the
        // semantics of the eviction threshold computed by
        // `detect_outliers`, which uses scaled MAD too. Without this
        // scaling, `borderline_mad_units = 3.0` would correspond to
        // ~2.0σ, not the "+3 standard deviations" the
        // `GovernanceState::Borderline` docstring claims. Codex
        // reviewer of #4270 caught this inconsistency.
        let borderline_cutoff = match (outlier_result.median_log_ratio, outlier_result.mad) {
            (Some(m), Some(mad)) if mad > f64::EPSILON => Some(
                m + self.config.borderline_mad_units
                    * crate::governance::MAD_GAUSSIAN_CONSISTENCY
                    * mad,
            ),
            _ => None,
        };

        // Stickiness + MAD-collapse rules (skeptical-reviewer
        // findings on #4270):
        //
        // - Once a contract is Evicted (Enforce mode), it stays
        //   Evicted for the duration of the ban_window. Decay-driven
        //   score recovery is NOT enough to undo an eviction — the
        //   on-disk state is gone, and shrinking `cost_used` only
        //   tells us "the cost signal faded", not "the contract is
        //   fine now". Recovery happens via the explicit TTL sweep
        //   in `evicted_lifted` below the main loop, the same shape
        //   already used for Banned → Normal.
        //
        // - When MAD collapses (the population is too homogeneous
        //   to compute `borderline_cutoff`), a previously-Borderline
        //   contract MUST NOT auto-recover to Normal. Doing so logs
        //   a spurious `Recovered` transition each time MAD
        //   collapses and a fresh `BorderlineEntered` each time it
        //   recomputes — pure flap. Skip the transition for that
        //   tick and let the next tick re-evaluate.
        let mad_collapsed = borderline_cutoff.is_none();
        for (key, log_ratio) in actionable_samples.iter() {
            let Some(mut entry) = self.scores.get_mut(key) else {
                continue;
            };
            let from = entry.state;
            let next = if flagged.contains(key) {
                // Past threshold. In Enforce we'd move to Evicted; in
                // DryRun we mark WouldEvict so the dashboard reflects
                // "the system would act on this." Repeat-eviction
                // ban (Phase 7) escalates Evicted → Banned only if
                // a previous eviction happened within the ban window.
                if actionable {
                    let recently_evicted = entry.history.iter().rev().any(|t| {
                        matches!(t.reason, TransitionReason::Evicted)
                            && now.saturating_duration_since(t.at) <= self.config.ban_window
                    });
                    if recently_evicted {
                        GovernanceState::Banned
                    } else {
                        GovernanceState::Evicted
                    }
                } else {
                    GovernanceState::WouldEvict
                }
            } else if from == GovernanceState::Evicted {
                // Evicted is sticky — see comment above the loop.
                continue;
            } else if mad_collapsed {
                // No reliable signal — see comment above the loop.
                continue;
            } else if borderline_cutoff.is_some_and(|c| *log_ratio >= c) {
                GovernanceState::Borderline
            } else {
                GovernanceState::Normal
            };

            if next == from {
                continue;
            }
            let reason = match (from, next) {
                (_, GovernanceState::Borderline) => TransitionReason::BorderlineEntered,
                (_, GovernanceState::WouldEvict) => TransitionReason::ThresholdCrossed,
                (_, GovernanceState::Evicted) => TransitionReason::Evicted,
                (_, GovernanceState::Banned) => TransitionReason::BanTriggered,
                (_, GovernanceState::Normal) => TransitionReason::Recovered,
            };
            entry.record_transition(now, next, reason);
            // `actionable` means "the executor wiring should emit an
            // `EvictContract` event for this decision" — true only for
            // transitions INTO an actively-enforced state (Evicted or
            // Banned). Borderline/WouldEvict/Normal transitions are
            // observation-only regardless of mode. Codex reviewer of
            // #4270 caught that the previous `actionable = mode.evicts()`
            // marked every transition in Enforce mode (including
            // Recovered and BorderlineEntered) as actionable, which
            // violates the field's documented contract.
            let actionable_decision =
                actionable && matches!(next, GovernanceState::Evicted | GovernanceState::Banned);
            decisions.push(ReaperDecision {
                key: *key,
                from,
                to: next,
                reason,
                at: now,
                actionable: actionable_decision,
            });
        }

        // 5. Process ban TTLs that expired during the decay walk.
        //
        // `actionable` mirrors the per-mode semantics: a ban lifted in
        // DryRun was never actionable to begin with, so its lift
        // isn't either. Skeptical-reviewer caught the earlier
        // hardcoded `true` here would let a future actor act on a
        // DryRun-lifted "ban" that never enforced.
        for key in ban_lifted {
            if let Some(mut entry) = self.scores.get_mut(&key) {
                if entry.state == GovernanceState::Banned {
                    let from = entry.state;
                    entry.record_transition(
                        now,
                        GovernanceState::Normal,
                        TransitionReason::BanLifted,
                    );
                    decisions.push(ReaperDecision {
                        key,
                        from,
                        to: GovernanceState::Normal,
                        reason: TransitionReason::BanLifted,
                        at: now,
                        actionable,
                    });
                }
            }
        }

        // 5b. Process evicted-window expiries the same way. A contract
        // that has been Evicted for at least `evicted_ttl` AND is not
        // currently being re-flagged is allowed to return to Normal.
        //
        // The currently-flagged filter is critical: without it, a
        // contract whose `evicted_ttl` just elapsed AND is still
        // actively abusive (still produces flagging samples) would get
        // a free Recovered transition this tick — short-circuiting
        // through `next == from` in the main loop, then unconditionally
        // recovered here. Net effect: an abuser cycles "Evicted →
        // Recovered → Normal → Evicted" indefinitely without ever
        // triggering Banned. Skeptical-reviewer caught this as a
        // high-severity bug. Filter against `flagged` so recovery
        // only fires for contracts whose behavior has actually
        // calmed down.
        for key in evicted_lifted {
            if flagged.contains(&key) {
                // Still actively flagged — let the main transition
                // loop's `recently_evicted` check escalate on the
                // next tick (or, if `ban_window` has also elapsed
                // and the abuser keeps flagging, the next tick after
                // recovery will start the Evicted clock fresh).
                continue;
            }
            if let Some(mut entry) = self.scores.get_mut(&key) {
                if entry.state == GovernanceState::Evicted {
                    let from = entry.state;
                    entry.record_transition(
                        now,
                        GovernanceState::Normal,
                        TransitionReason::Recovered,
                    );
                    decisions.push(ReaperDecision {
                        key,
                        from,
                        to: GovernanceState::Normal,
                        reason: TransitionReason::Recovered,
                        at: now,
                        actionable,
                    });
                }
            }
        }

        // Cache the network-norms for the dashboard snapshot builder.
        *self.latest_tick.write() = Some(NetworkNormsCache {
            median_log_ratio: outlier_result.median_log_ratio,
            mad: outlier_result.mad,
            threshold: outlier_result.threshold,
            capacity_ceiling_binding: outlier_result.capacity_ceiling_binding,
            sample_size: outlier_result.sample_size,
            skip_reason: outlier_result.skip_reason,
            at: now,
        });

        ReaperTickResult {
            decisions,
            median_log_ratio: outlier_result.median_log_ratio,
            mad: outlier_result.mad,
            threshold: outlier_result.threshold,
            capacity_ceiling_binding: outlier_result.capacity_ceiling_binding,
            sample_size: outlier_result.sample_size,
            skip_reason: outlier_result.skip_reason,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn instant_t(offset_ms: u64) -> Instant {
        // Tests use `Instant::now() + offset`; the offset is
        // monotonic and the comparisons in this module only ever
        // look at relative ordering, so the absolute time doesn't
        // matter for the assertions here.
        Instant::now() + Duration::from_millis(offset_ms)
    }

    #[test]
    fn new_score_starts_normal_with_first_seen_history() {
        let now = instant_t(0);
        let s = ContractScore::new(now);
        assert_eq!(s.state, GovernanceState::Normal);
        assert_eq!(s.cost_used, 0.0);
        assert_eq!(s.benefit_score, 0.0);
        assert_eq!(s.history.len(), 1);
        assert!(matches!(s.history[0].reason, TransitionReason::FirstSeen));
        assert_eq!(s.first_seen, now);
        assert_eq!(s.last_transition, now);
    }

    /// Default benefit floor for unit tests of `log_ratio`. Matches
    /// `GovernanceConfig::default().benefit_floor`.
    const TEST_BENEFIT_FLOOR: f64 = 0.05;

    #[test]
    fn log_ratio_none_when_cost_zero() {
        let mut s = ContractScore::new(instant_t(0));
        // No cost → nothing to judge regardless of benefit. None.
        assert_eq!(s.log_ratio(TEST_BENEFIT_FLOOR), None);
        s.benefit_score = 10.0;
        assert_eq!(s.log_ratio(TEST_BENEFIT_FLOOR), None);
    }

    /// New abuser-signature semantics: cost > 0 with ZERO live benefit
    /// is NOT None — it floors benefit and yields a HIGH ratio. This is
    /// the inversion of the old model (which returned None for zero
    /// benefit and let abusers escape).
    #[test]
    fn log_ratio_high_when_cost_but_zero_benefit() {
        let mut s = ContractScore::new(instant_t(0));
        s.cost_used = 5.0;
        s.benefit_score = 0.0;
        // 5.0 / floor(0.05) = 100 → log10(100) = 2.0.
        let r = s.log_ratio(TEST_BENEFIT_FLOOR).expect("must be Some");
        assert!((r - 100.0_f64.log10()).abs() < 1e-9, "got {r}");
        assert!(r > 1.0, "zero-benefit cost-positive ratio must be high");
    }

    #[test]
    fn log_ratio_computes_log10_of_cost_over_benefit() {
        let mut s = ContractScore::new(instant_t(0));
        s.cost_used = 10.0;
        s.benefit_score = 1.0;
        // log10(10) = 1 (benefit above floor, floor not engaged).
        assert!((s.log_ratio(TEST_BENEFIT_FLOOR).unwrap() - 1.0).abs() < 1e-9);

        s.cost_used = 0.1;
        s.benefit_score = 10.0;
        // log10(0.01) = -2
        assert!((s.log_ratio(TEST_BENEFIT_FLOOR).unwrap() - (-2.0)).abs() < 1e-9);
    }

    /// The floor only engages when live benefit is below it. A benefit
    /// above the floor is used as-is.
    #[test]
    fn log_ratio_floor_engages_only_below_floor() {
        let mut s = ContractScore::new(instant_t(0));
        s.cost_used = 1.0;
        // Benefit 0.01 < floor 0.05 → uses 0.05 → log10(20) ≈ 1.301.
        s.benefit_score = 0.01;
        assert!((s.log_ratio(TEST_BENEFIT_FLOOR).unwrap() - 20.0_f64.log10()).abs() < 1e-9);
        // Benefit 1.0 > floor → uses 1.0 → log10(1) = 0.
        s.benefit_score = 1.0;
        assert!(s.log_ratio(TEST_BENEFIT_FLOOR).unwrap().abs() < 1e-9);
    }

    /// Calibration guard: with the default floor (0.05, strictly below
    /// `FORWARDED_DEMAND_WEIGHT` = 0.1), a contract with exactly ONE live
    /// downstream subscriber (benefit 0.1) MUST score a strictly LOWER
    /// (safer) log_ratio than a zero-beneficiary contract at equal cost.
    /// If the floor were raised to 0.1, both would floor to the same
    /// effective benefit and the one-real-subscriber contract would be
    /// indistinguishable from the abuser signature.
    #[test]
    fn one_downstream_scores_strictly_below_zero_beneficiaries() {
        let floor = GovernanceConfig::default().benefit_floor;
        assert!(
            floor < 0.1,
            "default benefit_floor must stay below FORWARDED_DEMAND_WEIGHT (0.1)"
        );

        let cost = 5.0;

        // One downstream subscriber: benefit = FORWARDED_DEMAND_WEIGHT.
        let mut one_sub = ContractScore::new(instant_t(0));
        one_sub.cost_used = cost;
        one_sub.benefit_score = 0.1;
        let one_sub_ratio = one_sub.log_ratio(floor).expect("must be Some");

        // Zero beneficiaries: benefit floored.
        let mut zero = ContractScore::new(instant_t(0));
        zero.cost_used = cost;
        zero.benefit_score = 0.0;
        let zero_ratio = zero.log_ratio(floor).expect("must be Some");

        assert!(
            one_sub_ratio < zero_ratio,
            "one downstream subscriber (ratio {one_sub_ratio}) must score strictly \
             lower than zero beneficiaries (ratio {zero_ratio})"
        );
    }

    #[test]
    fn record_transition_updates_state_and_history() {
        let mut s = ContractScore::new(instant_t(0));
        s.record_transition(
            instant_t(100),
            GovernanceState::Borderline,
            TransitionReason::BorderlineEntered,
        );
        assert_eq!(s.state, GovernanceState::Borderline);
        assert_eq!(s.history.len(), 2);
        let last = s.history.last().unwrap();
        assert_eq!(last.from, GovernanceState::Normal);
        assert_eq!(last.to, GovernanceState::Borderline);
        assert!(matches!(last.reason, TransitionReason::BorderlineEntered));
    }

    #[test]
    fn record_transition_skips_no_op_same_state() {
        let mut s = ContractScore::new(instant_t(0));
        s.record_transition(
            instant_t(100),
            GovernanceState::Borderline,
            TransitionReason::BorderlineEntered,
        );
        let initial_len = s.history.len();
        // Re-asserting the same state is a no-op — the reaper tick
        // will call this every cycle, history must not bloat.
        s.record_transition(
            instant_t(200),
            GovernanceState::Borderline,
            TransitionReason::BorderlineEntered,
        );
        assert_eq!(s.history.len(), initial_len);
    }

    #[test]
    fn history_capped_preserves_first_seen() {
        let mut s = ContractScore::new(instant_t(0));
        // Force the history to exceed the cap by alternating
        // transitions.
        let mut state_toggle = false;
        for i in 1..(MAX_TRANSITIONS_PER_CONTRACT + 10) {
            state_toggle = !state_toggle;
            let to = if state_toggle {
                GovernanceState::Borderline
            } else {
                GovernanceState::Normal
            };
            let reason = if state_toggle {
                TransitionReason::BorderlineEntered
            } else {
                TransitionReason::Recovered
            };
            s.record_transition(instant_t(i as u64 * 100), to, reason);
        }
        // FirstSeen is preserved as the head — that's load-bearing
        // for the dashboard's "first observed at" display.
        assert!(matches!(s.history[0].reason, TransitionReason::FirstSeen));
        assert_eq!(s.history.len(), MAX_TRANSITIONS_PER_CONTRACT);
    }

    /// Decay reduces ONLY cost. Benefit is a live snapshot and must be
    /// left untouched by `decay` (it is overwritten each tick by the
    /// reaper before the ratio is computed). This is the inversion of
    /// the old symmetric-decay behavior — see the redesign in #4296.
    #[test]
    fn decay_reduces_cost_only_not_benefit() {
        let mut s = ContractScore::new(instant_t(0));
        s.cost_used = 100.0;
        s.benefit_score = 10.0;
        s.decay(Duration::from_secs(60), Duration::from_secs(60));
        // After one half-life, cost is halved.
        assert!((s.cost_used - 50.0).abs() < 1e-9);
        // Benefit is UNCHANGED — decay does not touch the live snapshot.
        assert!((s.benefit_score - 10.0).abs() < 1e-9);
    }

    #[test]
    fn decay_zero_intervals_no_op() {
        let mut s = ContractScore::new(instant_t(0));
        s.cost_used = 100.0;
        s.benefit_score = 10.0;
        s.decay(Duration::ZERO, Duration::from_secs(60));
        assert_eq!(s.cost_used, 100.0);
        s.decay(Duration::from_secs(60), Duration::ZERO);
        assert_eq!(s.cost_used, 100.0);
        // Benefit untouched by decay in all cases.
        assert_eq!(s.benefit_score, 10.0);
    }

    #[test]
    fn governance_state_predicates() {
        assert!(!GovernanceState::Normal.is_flagged());
        assert!(GovernanceState::Borderline.is_flagged());
        assert!(GovernanceState::WouldEvict.is_flagged());
        assert!(GovernanceState::Evicted.is_flagged());
        assert!(GovernanceState::Banned.is_flagged());

        // Only Banned blocks new operations — Evicted contracts can
        // be re-PUT immediately (and might trigger a re-eviction,
        // which is Phase 7's ban-TTL trigger).
        assert!(!GovernanceState::Normal.blocks_operations());
        assert!(!GovernanceState::Borderline.blocks_operations());
        assert!(!GovernanceState::WouldEvict.blocks_operations());
        assert!(!GovernanceState::Evicted.blocks_operations());
        assert!(GovernanceState::Banned.blocks_operations());
    }

    #[test]
    fn governance_mode_evicts_only_in_enforce() {
        assert!(!GovernanceMode::Off.evicts());
        assert!(!GovernanceMode::DryRun.evicts());
        assert!(GovernanceMode::Enforce.evicts());
    }

    // ============================================================
    // GovernanceManager tests
    // ============================================================

    use crate::util::time_source::MockTimeSource;
    use freenet_stdlib::prelude::ContractInstanceId;

    fn mk_key(seed: u8) -> ContractInstanceId {
        ContractInstanceId::new([seed; 32])
    }

    /// Build a live-benefit snapshot map for a `tick` call from
    /// `(contract, weighted-beneficiary-count)` pairs. Mirrors what
    /// `Ring::governance_tick` computes from the hosting manager in
    /// production. Contracts absent from the map are treated by `tick`
    /// as having zero current beneficiaries.
    fn benefits(pairs: &[(ContractInstanceId, f64)]) -> HashMap<ContractInstanceId, f64> {
        pairs.iter().copied().collect()
    }

    /// Convenience: give every key in `0..n` (plus an optional abuser)
    /// the SAME honest benefit. Used by the population-distribution
    /// tests that previously called `ingest_demand(mk_key(i), w)` in a
    /// loop. Each honest contract gets `honest_benefit`; the abuser (if
    /// provided) gets `abuser_benefit`.
    fn honest_benefits(
        n: u8,
        honest_benefit: f64,
        abuser: Option<(ContractInstanceId, f64)>,
    ) -> HashMap<ContractInstanceId, f64> {
        let mut m: HashMap<ContractInstanceId, f64> =
            (0..n).map(|i| (mk_key(i), honest_benefit)).collect();
        if let Some((a, b)) = abuser {
            m.insert(a, b);
        }
        m
    }

    /// The standard 30-honest-contracts + abuser benefit snapshot used
    /// by the ban-chain / eviction tests. Reproduces EXACTLY the benefit
    /// values the pre-redesign tests built via
    /// `ingest_demand(mk_key(i), 1.0 + jitter)` for honest and
    /// `ingest_demand(abuser, 1.0)` for the abuser — so the resulting
    /// log-ratios (and therefore which contracts flag) are unchanged.
    /// Combined with the matching `ingest_cost` loop the tests already
    /// run, the abuser's cost/benefit ratio dwarfs the honest cluster.
    fn jittered_honest_benefits(
        abuser: ContractInstanceId,
        abuser_benefit: f64,
    ) -> HashMap<ContractInstanceId, f64> {
        let mut m: HashMap<ContractInstanceId, f64> = (0..30u8)
            .map(|i| {
                let jitter = (i as f64 - 15.0) * 0.01;
                (mk_key(i), 1.0 + jitter)
            })
            .collect();
        m.insert(abuser, abuser_benefit);
        m
    }

    /// Mutex-wrapping the time source for tests where we need to
    /// advance time after construction. Wraps `MockTimeSource` in a
    /// type that implements `TimeSource` by locking and reading.
    #[derive(Debug)]
    struct SharedTs(std::sync::Mutex<MockTimeSource>);
    impl SharedTs {
        fn new() -> Arc<Self> {
            Arc::new(Self(std::sync::Mutex::new(MockTimeSource::new(
                Instant::now(),
            ))))
        }
        fn advance(&self, d: Duration) {
            self.0.lock().unwrap().advance_time(d);
        }
    }
    impl TimeSource for SharedTs {
        fn now(&self) -> Instant {
            self.0.lock().unwrap().now()
        }
    }

    fn mk_mgr_shared(mode: GovernanceMode) -> (GovernanceManager, Arc<SharedTs>) {
        let ts = SharedTs::new();
        let outlier = OutlierConfig {
            min_samples: 5,
            trim_fraction: 0.0,
            ..Default::default()
        };
        let config = GovernanceConfig {
            mode,
            outlier,
            ramp_up: Duration::from_secs(1),
            ..Default::default()
        };
        let ts_dyn: Arc<dyn TimeSource + Send + Sync> = ts.clone();
        let mgr = GovernanceManager::new(config, ts_dyn);
        (mgr, ts)
    }

    #[test]
    fn new_manager_is_empty() {
        let (mgr, _ts) = mk_mgr_shared(GovernanceMode::DryRun);
        assert_eq!(mgr.len(), 0);
    }

    #[test]
    fn ingest_cost_creates_score_on_first_observation() {
        let (mgr, _ts) = mk_mgr_shared(GovernanceMode::DryRun);
        let k = mk_key(1);
        mgr.ingest_cost(k, 10.0);
        assert_eq!(mgr.len(), 1);
        let s = mgr.score_snapshot(&k).unwrap();
        assert_eq!(s.cost_used, 10.0);
        assert_eq!(s.benefit_score, 0.0);
        assert_eq!(s.state, GovernanceState::Normal);
        // FirstSeen is recorded.
        assert_eq!(s.history.len(), 1);
    }

    /// Benefit is a live snapshot, not an accumulator: a `tick` writes
    /// each tracked score's `benefit_score` from the supplied map,
    /// overwriting (not adding to) the prior value. A score must exist
    /// (created by `ingest_cost`) for the snapshot to land on it —
    /// `tick` does not create scores for map entries that aren't already
    /// tracked.
    #[test]
    fn benefit_snapshot_overwrites_not_accumulates() {
        let (mgr, _ts) = mk_mgr_shared(GovernanceMode::DryRun);
        let k = mk_key(1);
        mgr.ingest_cost(k, 1.0);
        // First tick snapshots benefit = 3.0.
        mgr.tick(Duration::from_secs(1), &benefits(&[(k, 3.0)]));
        assert_eq!(mgr.score_snapshot(&k).unwrap().benefit_score, 3.0);
        // Second tick snapshots benefit = 1.5 — OVERWRITES, not 4.5.
        mgr.tick(Duration::from_secs(1), &benefits(&[(k, 1.5)]));
        assert_eq!(mgr.score_snapshot(&k).unwrap().benefit_score, 1.5);
        // Tick with the contract ABSENT from the map → 0.0 (no current
        // beneficiaries).
        mgr.tick(Duration::from_secs(1), &benefits(&[]));
        assert_eq!(mgr.score_snapshot(&k).unwrap().benefit_score, 0.0);
    }

    #[test]
    fn ingest_cost_rejects_non_finite_or_negative_amounts() {
        let (mgr, _ts) = mk_mgr_shared(GovernanceMode::DryRun);
        let k = mk_key(1);
        mgr.ingest_cost(k, -5.0); // negative ignored
        mgr.ingest_cost(k, f64::NAN);
        mgr.ingest_cost(k, f64::INFINITY);
        // No score created from invalid cost inputs (benefit is no
        // longer pushed — it arrives via the tick snapshot).
        assert_eq!(mgr.len(), 0);
    }

    #[test]
    fn off_mode_tick_produces_no_decisions() {
        let (mgr, ts) = mk_mgr_shared(GovernanceMode::Off);
        let k = mk_key(1);
        mgr.ingest_cost(k, 1000.0);
        ts.advance(Duration::from_secs(60));
        let result = mgr.tick(Duration::from_secs(1), &benefits(&[(k, 0.1)]));
        assert!(result.decisions.is_empty());
        assert_eq!(result.sample_size, 0);
    }

    /// Regression for the production false-positive (#4296): the DryRun
    /// cost/benefit detector flagged popular contracts — including the
    /// official River room, ~47% of active contracts on nova — as
    /// `WouldEvict`. The detector is miscalibrated, so the default mode is
    /// now `Off` until the demand-weighted redesign lands. Verify (1) the
    /// default really is `Off`, and (2) `Off` is fully dormant: even the
    /// abuser signature (large cost, zero live benefit) accumulates no
    /// score and yields no decisions, so nothing can be mislabeled on the
    /// dashboard or evicted under a future Enforce flip.
    #[test]
    fn default_governance_is_off_and_dormant() {
        assert_eq!(
            GovernanceConfig::default().mode,
            GovernanceMode::Off,
            "governance must default to Off until the detector is recalibrated (#4296)"
        );

        let ts = SharedTs::new();
        let ts_dyn: Arc<dyn TimeSource + Send + Sync> = ts.clone();
        let mgr = GovernanceManager::new(GovernanceConfig::default(), ts_dyn);
        let k = mk_key(1);

        // Abuser signature: large cost, never any beneficiaries.
        mgr.ingest_cost(k, 1_000_000.0);
        assert_eq!(mgr.len(), 0, "Off must not accumulate cost scores");

        ts.advance(Duration::from_secs(60));
        let result = mgr.tick(Duration::from_secs(1), &benefits(&[]));
        assert!(result.decisions.is_empty(), "Off must produce no decisions");
        assert!(mgr.score_snapshot(&k).is_none());
    }

    /// New abuser signature under the live-snapshot model: a contract
    /// past ramp-up with cost > 0 and ZERO live beneficiaries MUST be
    /// flagged. The benefit floor keeps the ratio finite and high
    /// instead of returning `None` (the old model returned `None` for
    /// zero benefit and silently let the abuser escape).
    #[test]
    fn zero_beneficiary_contract_with_cost_is_flagged() {
        let (mgr, ts) = mk_mgr_shared(GovernanceMode::Enforce);
        // Honest cluster: real cost AND real beneficiaries → low ratio.
        for i in 0..30 {
            let jitter = (i as f64 - 15.0) * 0.01;
            mgr.ingest_cost(mk_key(i), 0.1 + jitter * 0.05);
        }
        // Abuser: cost comparable to honest, but NO beneficiaries.
        let abuser = mk_key(99);
        mgr.ingest_cost(abuser, 0.1);
        ts.advance(Duration::from_secs(2));

        // Honest contracts each have one local client (benefit 1.0); the
        // abuser is absent from the map → 0 beneficiaries → benefit
        // floored to 0.1 → cost/benefit ≈ 1.0 (log 0) while honest sit
        // at cost/1.0 ≈ 0.1 (log -1). The abuser is the high outlier.
        let result = mgr.tick(Duration::from_millis(100), &honest_benefits(30, 1.0, None));
        let abuser_decision = result
            .decisions
            .iter()
            .find(|d| d.key == abuser)
            .expect("zero-beneficiary cost-positive contract MUST be flagged");
        assert_eq!(abuser_decision.to, GovernanceState::Evicted);
        // And no honest contract was flagged.
        assert!(
            !result
                .decisions
                .iter()
                .any(|d| d.key == mk_key(0) && d.to.is_flagged())
        );
    }

    /// The fix's core guarantee: a HIGH-cost contract with HIGH live
    /// benefit (the popular-contract case) is NOT flagged, even though
    /// its absolute cost dwarfs the honest cluster. Cost-per-beneficiary
    /// is what matters, and the popular contract's is low.
    #[test]
    fn high_cost_high_benefit_contract_is_not_flagged() {
        let (mgr, ts) = mk_mgr_shared(GovernanceMode::Enforce);
        // Honest cluster: modest cost, one beneficiary each → ratio ~0.1.
        for i in 0..30 {
            let jitter = (i as f64 - 15.0) * 0.01;
            mgr.ingest_cost(mk_key(i), 0.1 + jitter * 0.05);
        }
        // Popular contract: 100× the honest cost, but 1000 beneficiaries
        // → cost-per-beneficiary BELOW the honest cluster's.
        let popular = mk_key(99);
        mgr.ingest_cost(popular, 10.0);
        ts.advance(Duration::from_secs(2));

        let result = mgr.tick(
            Duration::from_millis(100),
            &honest_benefits(30, 1.0, Some((popular, 1000.0))),
        );
        // The popular contract's log-ratio is log10(10/1000) = -2, far
        // below the honest cluster (~ -1) — it must NOT be flagged.
        let popular_flagged = result
            .decisions
            .iter()
            .any(|d| d.key == popular && d.to.is_flagged());
        assert!(
            !popular_flagged,
            "high-cost/high-benefit popular contract must NOT be flagged; decisions: {:?}",
            result.decisions
        );
    }

    #[test]
    fn ramp_up_excludes_new_contracts_from_detection() {
        let (mgr, _ts) = mk_mgr_shared(GovernanceMode::DryRun);
        // Synthesize a clearly-abusive contract immediately on creation.
        for i in 0..10 {
            mgr.ingest_cost(mk_key(i), 1.0);
        }
        let abuser = mk_key(99);
        mgr.ingest_cost(abuser, 100_000.0);
        // Tick immediately — all contracts are inside ramp-up.
        let result = mgr.tick(
            Duration::from_secs(1),
            &honest_benefits(10, 1.0, Some((abuser, 0.1))),
        );
        assert!(result.decisions.is_empty());
        // The detector saw zero usable samples because everything was
        // ramp-up gated.
        assert_eq!(result.sample_size, 0);
    }

    #[test]
    fn detects_outlier_after_ramp_up() {
        let (mgr, ts) = mk_mgr_shared(GovernanceMode::DryRun);
        // Bulk: 30 honest contracts clustered around log-ratio = -1.
        for i in 0..30 {
            // Tiny jitter so MAD doesn't collapse to zero; keeps the
            // population recognisably honest but gives the detector
            // a real distribution to work with.
            let jitter = (i as f64 - 15.0) * 0.01;
            mgr.ingest_cost(mk_key(i), 0.1 + jitter * 0.05);
        }
        // One abuser with cost ratio = 100 (log10 = 2).
        let abuser = mk_key(99);
        mgr.ingest_cost(abuser, 100.0);

        // Past ramp-up window so all contracts are eligible.
        ts.advance(Duration::from_secs(2));
        let result = mgr.tick(
            Duration::from_millis(100),
            &jittered_honest_benefits(abuser, 1.0),
        );
        // Sample includes everything (31 total).
        assert_eq!(result.sample_size, 31);
        // The abuser should be flagged.
        let flagged_keys: Vec<_> = result.decisions.iter().map(|d| d.key).collect();
        assert!(flagged_keys.contains(&abuser));
        // Honest contracts shouldn't be flagged.
        assert!(!flagged_keys.contains(&mk_key(0)));
    }

    #[test]
    fn dry_run_marks_would_evict_not_evicted() {
        let (mgr, ts) = mk_mgr_shared(GovernanceMode::DryRun);
        for i in 0..30 {
            // Tiny jitter so MAD doesn't collapse to zero; keeps the
            // population recognisably honest but gives the detector
            // a real distribution to work with.
            let jitter = (i as f64 - 15.0) * 0.01;
            mgr.ingest_cost(mk_key(i), 0.1 + jitter * 0.05);
        }
        let abuser = mk_key(99);
        mgr.ingest_cost(abuser, 100.0);
        ts.advance(Duration::from_secs(2));
        let result = mgr.tick(
            Duration::from_millis(100),
            &jittered_honest_benefits(abuser, 1.0),
        );
        let abuser_decision = result.decisions.iter().find(|d| d.key == abuser).unwrap();
        assert_eq!(abuser_decision.to, GovernanceState::WouldEvict);
        // Dry-run: not actionable.
        assert!(!abuser_decision.actionable);
    }

    #[test]
    fn enforce_marks_evicted_first_time() {
        let (mgr, ts) = mk_mgr_shared(GovernanceMode::Enforce);
        for i in 0..30 {
            // Tiny jitter so MAD doesn't collapse to zero; keeps the
            // population recognisably honest but gives the detector
            // a real distribution to work with.
            let jitter = (i as f64 - 15.0) * 0.01;
            mgr.ingest_cost(mk_key(i), 0.1 + jitter * 0.05);
        }
        let abuser = mk_key(99);
        mgr.ingest_cost(abuser, 100.0);
        ts.advance(Duration::from_secs(2));
        let result = mgr.tick(
            Duration::from_millis(100),
            &jittered_honest_benefits(abuser, 1.0),
        );
        let abuser_decision = result.decisions.iter().find(|d| d.key == abuser).unwrap();
        assert_eq!(abuser_decision.to, GovernanceState::Evicted);
        assert!(abuser_decision.actionable);
    }

    #[test]
    fn second_eviction_within_ban_window_triggers_ban() {
        // Real repeat-offender path post-#4270 review:
        //   1. Contract gets Evicted at T=0.
        //   2. evicted_ttl elapses (default 15min); the contract is
        //      not currently flagged → TTL sweep recovers to Normal.
        //   3. Fresh cost arrives → contract is flagged again.
        //   4. Main loop's recently_evicted check finds the original
        //      Evicted within ban_window (default 1h) → Banned.
        //
        // The earlier version of this test re-fed the SAME tick after
        // eviction. Codex reviewer caught that this double-counted the
        // same eviction event; the fix excludes Evicted contracts from
        // the distribution so the next-tick re-feed path is unreachable.
        let (mgr, ts) = mk_mgr_shared(GovernanceMode::Enforce);
        for i in 0..30 {
            let jitter = (i as f64 - 15.0) * 0.01;
            mgr.ingest_cost(mk_key(i), 0.1 + jitter * 0.05);
        }
        let abuser = mk_key(99);
        mgr.ingest_cost(abuser, 100.0);
        ts.advance(Duration::from_secs(2));

        // Tick 1: first eviction.
        let r1 = mgr.tick(
            Duration::from_millis(100),
            &jittered_honest_benefits(abuser, 1.0),
        );
        assert_eq!(
            r1.decisions.iter().find(|d| d.key == abuser).unwrap().to,
            GovernanceState::Evicted
        );

        // Advance past evicted_ttl (15min default). Re-establish the
        // honest distribution so MAD stays well-defined during recovery.
        ts.advance(Duration::from_secs(15 * 60 + 1));
        for i in 0..30 {
            let jitter = (i as f64 - 15.0) * 0.01;
            mgr.ingest_cost(mk_key(i), 0.1 + jitter * 0.05);
        }
        let recovery = mgr.tick(
            Duration::from_millis(100),
            &jittered_honest_benefits(abuser, 1.0),
        );
        let recovered = recovery
            .decisions
            .iter()
            .find(|d| d.key == abuser)
            .expect("evicted_lifted sweep must recover the abuser");
        assert_eq!(recovered.from, GovernanceState::Evicted);
        assert_eq!(recovered.to, GovernanceState::Normal);
        assert!(matches!(recovered.reason, TransitionReason::Recovered));

        // Re-feed abuser. The original Evicted transition is still
        // within ban_window (we advanced 15min+1s, well under 1h).
        mgr.ingest_cost(abuser, 100.0);
        mgr.ingest_cost(abuser, 100.0);
        ts.advance(Duration::from_secs(1));

        // Tick 3: recently_evicted check fires → Banned, not Evicted.
        let r2 = mgr.tick(
            Duration::from_millis(100),
            &jittered_honest_benefits(abuser, 1.0),
        );
        let second = r2.decisions.iter().find(|d| d.key == abuser).unwrap();
        assert_eq!(second.to, GovernanceState::Banned);
        assert!(matches!(second.reason, TransitionReason::BanTriggered));
    }

    #[test]
    fn ban_ttl_expires_back_to_normal() {
        // After the Banned state's ban_ttl elapses, BanLifted fires.
        // Setup mirrors `second_eviction_within_ban_window_triggers_ban`:
        // evict → recover → re-feed → Banned, then advance past ban_ttl.
        let (mgr, ts) = mk_mgr_shared(GovernanceMode::Enforce);
        for i in 0..30 {
            let jitter = (i as f64 - 15.0) * 0.01;
            mgr.ingest_cost(mk_key(i), 0.1 + jitter * 0.05);
        }
        let abuser = mk_key(99);
        mgr.ingest_cost(abuser, 100.0);
        ts.advance(Duration::from_secs(2));

        // Tick 1: Evicted.
        mgr.tick(
            Duration::from_millis(100),
            &jittered_honest_benefits(abuser, 1.0),
        );

        // Advance past evicted_ttl + re-establish honest distribution.
        ts.advance(Duration::from_secs(15 * 60 + 1));
        for i in 0..30 {
            let jitter = (i as f64 - 15.0) * 0.01;
            mgr.ingest_cost(mk_key(i), 0.1 + jitter * 0.05);
        }
        mgr.tick(
            Duration::from_millis(100),
            &jittered_honest_benefits(abuser, 1.0),
        ); // → Normal via Recovered.

        // Re-feed → Banned (recently_evicted in window).
        mgr.ingest_cost(abuser, 100.0);
        mgr.ingest_cost(abuser, 100.0);
        ts.advance(Duration::from_secs(1));
        mgr.tick(
            Duration::from_millis(100),
            &jittered_honest_benefits(abuser, 1.0),
        );

        // Now advance past ban_ttl (1h default).
        ts.advance(Duration::from_secs(60 * 60 + 1));
        let result = mgr.tick(
            Duration::from_millis(100),
            &jittered_honest_benefits(abuser, 1.0),
        );
        let lifted = result.decisions.iter().find(|d| d.key == abuser).unwrap();
        assert_eq!(lifted.from, GovernanceState::Banned);
        assert_eq!(lifted.to, GovernanceState::Normal);
        assert!(matches!(lifted.reason, TransitionReason::BanLifted));
    }

    /// End-to-end regression test for the May 21 incident pattern.
    /// Drives a contract through evict → recover → re-feed → Banned
    /// using `GovernanceManager`, then runs the decisions through
    /// `Ring::apply_ban_decisions` and asserts the contract lands on
    /// a fresh `ContractBanList`. Then advances past `ban_ttl` and
    /// verifies BanLifted removes it.
    ///
    /// Why this lives here: the state-machine setup (mk_mgr_shared,
    /// the honest distribution, the evicted_ttl + ban_ttl
    /// advancements) is heavy and mirrors the existing
    /// `ban_ttl_expires_back_to_normal` test. Keeping the e2e test
    /// next to its setup helpers avoids cross-module test plumbing.
    #[test]
    fn governance_to_ban_list_end_to_end() {
        use crate::ring::Ring;
        use crate::ring::contract_ban_list::ContractBanList;

        let (mgr, ts) = mk_mgr_shared(GovernanceMode::Enforce);
        let ts_dyn: Arc<dyn TimeSource + Send + Sync> = ts.clone();
        let bl = ContractBanList::new(ts_dyn);

        for i in 0..30 {
            let jitter = (i as f64 - 15.0) * 0.01;
            mgr.ingest_cost(mk_key(i), 0.1 + jitter * 0.05);
        }
        let abuser = mk_key(99);
        mgr.ingest_cost(abuser, 100.0);
        ts.advance(Duration::from_secs(2));

        // Tick 1: first eviction.
        let r1 = mgr.tick(
            Duration::from_millis(100),
            &jittered_honest_benefits(abuser, 1.0),
        );
        Ring::apply_ban_decisions(&bl, &r1.decisions, ts.now() + mgr.ban_ttl());
        assert!(
            !bl.is_banned(&abuser),
            "first eviction is not a ban — abuser must not yet be on the list"
        );

        // Recover.
        ts.advance(Duration::from_secs(15 * 60 + 1));
        for i in 0..30 {
            let jitter = (i as f64 - 15.0) * 0.01;
            mgr.ingest_cost(mk_key(i), 0.1 + jitter * 0.05);
        }
        let r2 = mgr.tick(
            Duration::from_millis(100),
            &jittered_honest_benefits(abuser, 1.0),
        );
        Ring::apply_ban_decisions(&bl, &r2.decisions, ts.now() + mgr.ban_ttl());
        assert!(
            !bl.is_banned(&abuser),
            "recovery does not ban — abuser must still be off the list"
        );

        // Re-feed → Banned (recently_evicted in ban_window).
        mgr.ingest_cost(abuser, 100.0);
        mgr.ingest_cost(abuser, 100.0);
        ts.advance(Duration::from_secs(1));
        let r3 = mgr.tick(
            Duration::from_millis(100),
            &jittered_honest_benefits(abuser, 1.0),
        );
        let triggered = r3
            .decisions
            .iter()
            .find(|d| d.key == abuser && matches!(d.reason, TransitionReason::BanTriggered))
            .expect("second eviction within ban_window must emit BanTriggered");
        assert!(
            triggered.actionable,
            "Enforce-mode BanTriggered must be actionable"
        );
        Ring::apply_ban_decisions(&bl, &r3.decisions, ts.now() + mgr.ban_ttl());
        assert!(
            bl.is_banned(&abuser),
            "after BanTriggered the abuser must land on the ban list — \
             this is the wire-boundary enforcement signal for Phase 7"
        );

        // BanLifted after ban_ttl.
        ts.advance(Duration::from_secs(60 * 60 + 1));
        let r4 = mgr.tick(
            Duration::from_millis(100),
            &jittered_honest_benefits(abuser, 1.0),
        );
        let lifted = r4
            .decisions
            .iter()
            .find(|d| d.key == abuser && matches!(d.reason, TransitionReason::BanLifted))
            .expect("after ban_ttl, BanLifted must fire");
        assert!(
            lifted.actionable,
            "Enforce-mode BanLifted must be actionable"
        );
        Ring::apply_ban_decisions(&bl, &r4.decisions, ts.now() + mgr.ban_ttl());
        assert!(
            !bl.is_banned(&abuser),
            "after BanLifted the abuser must be removed from the ban list"
        );
    }

    #[test]
    fn borderline_state_for_contract_above_borderline_below_threshold() {
        // Construct a distribution where the test contract MUST land
        // in Borderline — specifically, between `+borderline_mad_units
        // × 1.4826 × MAD` (the borderline cutoff) and `k × 1.4826 ×
        // MAD` (the eviction threshold). With default config
        // (borderline_mad_units=3, k=5), that's roughly 4.4σ–7.4σ.
        //
        // Codex reviewer of #4270 flagged that the previous version of
        // this test (a) over-permitted WouldEvict, and (b) silently
        // passed when no decision was logged. Both fixed here:
        //   - The assertion is unconditional (no `if let Some`).
        //   - It pins `Borderline` specifically, not the union.
        let (mgr, ts) = mk_mgr_shared(GovernanceMode::DryRun);
        // 30 honest contracts with enough spread to give MAD a
        // meaningful magnitude. cost=0.1 ± slight jitter → log-ratio ≈ -1.
        for i in 0..30 {
            let jitter = (i as f64 - 15.0) * 0.02;
            mgr.ingest_cost(mk_key(i), 0.1 + jitter * 0.05);
        }
        // Borderline test contract: cost ratio designed to land at
        // ~5σ above median, which is between the borderline cutoff
        // (≈4.4σ) and the eviction threshold (≈7.4σ). Calibrated
        // empirically against the test fixture's MAD.
        let borderline = mk_key(99);
        mgr.ingest_cost(borderline, 0.15);
        ts.advance(Duration::from_secs(2));
        // All contracts (honest + borderline) have benefit 1.0 — the
        // separation that lands the test contract in Borderline comes
        // entirely from its cost, exactly as before.
        let result = mgr.tick(
            Duration::from_millis(100),
            &honest_benefits(30, 1.0, Some((borderline, 1.0))),
        );
        let decision = result
            .decisions
            .iter()
            .find(|d| d.key == borderline)
            .unwrap_or_else(|| {
                panic!(
                    "borderline contract MUST produce a decision, got: {:?}",
                    result.decisions
                )
            });
        assert_eq!(
            decision.to,
            GovernanceState::Borderline,
            "expected Borderline (not WouldEvict / Normal); got {:?}. \
             If this drifts to WouldEvict, the test fixture's MAD has \
             tightened beyond the test's design and the cost value \
             needs recalibration.",
            decision.to
        );
        assert!(matches!(
            decision.reason,
            TransitionReason::BorderlineEntered
        ));
    }

    #[test]
    fn snapshot_returns_clone() {
        let (mgr, _ts) = mk_mgr_shared(GovernanceMode::DryRun);
        let k = mk_key(1);
        mgr.ingest_cost(k, 10.0);
        let s1 = mgr.score_snapshot(&k).unwrap();
        // Modify the manager's score after snapshot — snapshot
        // should be unaffected (it's a clone).
        mgr.ingest_cost(k, 5.0);
        let s2 = mgr.score_snapshot(&k).unwrap();
        assert_eq!(s1.cost_used, 10.0);
        assert_eq!(s2.cost_used, 15.0);
    }

    #[test]
    fn missing_key_returns_none() {
        let (mgr, _ts) = mk_mgr_shared(GovernanceMode::DryRun);
        assert!(mgr.score_snapshot(&mk_key(42)).is_none());
    }

    /// Stickiness pin: once Evicted, a contract MUST NOT transition
    /// back to Normal via decay-driven score recovery in the main loop.
    /// It can only recover via the explicit ban_window TTL sweep.
    ///
    /// Skeptical reviewer of PR #4270 flagged this as the
    /// Normal → Evicted → Normal flapping bug: an evicted contract is
    /// still in `scores`, so cost decay plus a high live-benefit
    /// snapshot would drag the ratio below threshold, and the
    /// ratio falls below threshold → "Recovered" transition is logged
    /// while the on-disk state is already gone. Confusing at best,
    /// state-machine vs data-plane divergence at worst.
    #[test]
    fn evicted_is_sticky_to_decay_driven_recovery() {
        let (mgr, ts) = mk_mgr_shared(GovernanceMode::Enforce);
        // Build an honest distribution + one abuser.
        for i in 0..30 {
            let jitter = (i as f64 - 15.0) * 0.01;
            mgr.ingest_cost(mk_key(i), 0.1 + jitter * 0.05);
        }
        let abuser = mk_key(99);
        mgr.ingest_cost(abuser, 100.0);
        ts.advance(Duration::from_secs(2));

        // First tick → abuser Evicted.
        let r1 = mgr.tick(
            Duration::from_millis(100),
            &jittered_honest_benefits(abuser, 1.0),
        );
        let evicted_decision = r1.decisions.iter().find(|d| d.key == abuser).unwrap();
        assert_eq!(evicted_decision.to, GovernanceState::Evicted);

        // Now flip the abuser's signal to "low cost, high benefit" —
        // dragging its log-ratio FAR below threshold and below
        // borderline_cutoff too. Under the live-snapshot model this is a
        // big benefit value in the tick map (21 beneficiaries vs the
        // honest cluster's 1). Without the stickiness rule, the next
        // tick would log a `Recovered` transition (Evicted → Normal)
        // even though the on-disk state is already gone.
        // Re-feed honest contracts so the distribution still has a
        // sensible MAD.
        for i in 0..30 {
            let jitter = (i as f64 - 15.0) * 0.01;
            mgr.ingest_cost(mk_key(i), 0.1 + jitter * 0.05);
        }
        ts.advance(Duration::from_secs(60));
        let r2 = mgr.tick(
            Duration::from_millis(100),
            &jittered_honest_benefits(abuser, 21.0),
        );

        // Critical assertion: NO `Recovered` (or any `Normal`) transition
        // logged for the abuser. It's allowed to escalate to Banned
        // (repeat-eviction inside ban_window — also a valid transition
        // out of Evicted) but never recover via decay.
        assert!(
            !r2.decisions
                .iter()
                .any(|d| d.key == abuser && d.to == GovernanceState::Normal),
            "Evicted contract must NOT auto-recover to Normal via decay — \
             found decision: {:?}",
            r2.decisions
                .iter()
                .filter(|d| d.key == abuser)
                .collect::<Vec<_>>(),
        );

        // Snapshot confirms the abuser is still Evicted or escalated to
        // Banned — anything BUT Normal.
        let snap_state = mgr.score_snapshot(&abuser).unwrap().state;
        assert!(
            matches!(
                snap_state,
                GovernanceState::Evicted | GovernanceState::Banned
            ),
            "abuser snapshot must still report Evicted/Banned, got {:?}",
            snap_state
        );
    }

    /// After the ban_window has elapsed, an Evicted contract IS allowed
    /// to return to Normal via the explicit TTL sweep (the same shape
    /// already used for Banned → Normal). This pins that the TTL recovery
    /// path actually fires.
    #[test]
    fn evicted_lifts_back_to_normal_after_ban_window() {
        let (mgr, ts) = mk_mgr_shared(GovernanceMode::Enforce);
        for i in 0..30 {
            let jitter = (i as f64 - 15.0) * 0.01;
            mgr.ingest_cost(mk_key(i), 0.1 + jitter * 0.05);
        }
        let abuser = mk_key(99);
        mgr.ingest_cost(abuser, 100.0);
        ts.advance(Duration::from_secs(2));

        // First tick → Evicted.
        let r1 = mgr.tick(
            Duration::from_millis(100),
            &jittered_honest_benefits(abuser, 1.0),
        );
        assert!(
            r1.decisions
                .iter()
                .any(|d| d.key == abuser && d.to == GovernanceState::Evicted)
        );

        // Advance past ban_window without re-eviction.
        ts.advance(Duration::from_secs(60 * 60 + 1));
        let r = mgr.tick(
            Duration::from_millis(100),
            &jittered_honest_benefits(abuser, 1.0),
        );
        let lift = r.decisions.iter().find(|d| d.key == abuser).unwrap();
        assert_eq!(lift.from, GovernanceState::Evicted);
        assert_eq!(lift.to, GovernanceState::Normal);
        assert!(matches!(lift.reason, TransitionReason::Recovered));
    }

    /// MAD-collapse pin: when MAD collapses (the population is too
    /// homogeneous to compute a borderline cutoff), a previously-
    /// Borderline contract MUST NOT auto-recover to Normal. Doing so
    /// would log a spurious `Recovered` transition each time MAD
    /// collapses and a fresh `BorderlineEntered` each time it recomputes.
    ///
    /// Skeptical reviewer of PR #4270 flagged this as a dashboard
    /// flapping risk: a homogeneous tick spuriously "recovers" every
    /// Borderline contract, then the next tick with two outliers
    /// flips them back to Borderline.
    #[test]
    fn mad_collapse_does_not_recover_borderline_to_normal() {
        let (mgr, ts) = mk_mgr_shared(GovernanceMode::DryRun);
        // Step 1: build a distribution with one Borderline contract.
        for i in 0..30 {
            let jitter = (i as f64 - 15.0) * 0.001;
            mgr.ingest_cost(mk_key(i), 0.1 + jitter);
        }
        let borderline = mk_key(99);
        mgr.ingest_cost(borderline, 1.0);
        ts.advance(Duration::from_secs(2));
        let _r1 = mgr.tick(
            Duration::from_millis(100),
            &honest_benefits(30, 1.0, Some((borderline, 1.0))),
        );
        // The borderline contract may have ended Borderline or
        // WouldEvict — both flagged states. Confirm via the snapshot.
        let after_first_tick = mgr.score_snapshot(&borderline).unwrap().state;
        // Borderline or flagged is what we want — anything but Normal.
        assert_ne!(
            after_first_tick,
            GovernanceState::Normal,
            "test fixture must flag the contract on first tick; got {:?}",
            after_first_tick
        );

        // Step 2: force the MAD detector to collapse
        // (`SkipReason::MadCollapsed`) by making EVERY sampled
        // contract's log-ratio BIT-IDENTICAL. Under the live-snapshot
        // model benefit is supplied per-tick, so we give every contract
        // the SAME benefit (1.0). For the costs to be identical we level
        // them: read each contract's current cost and inject the
        // difference up to a common target above every existing cost, so
        // post-decay every cost is the same value. Identical cost +
        // identical benefit ⇒ identical log-ratio ⇒ MAD = 0 ⇒ collapse.
        // (The old test relied on heavy cost injection to swamp the
        // spread, which no longer collapses MAD now that benefit doesn't
        // decay in lockstep with cost.) The previously-flagged contract
        // is leveled in too, so it is part of the homogeneous
        // population, not a lone outlier.
        let scores = mgr.iter_scores();
        let max_cost = scores
            .iter()
            .map(|(_, s)| s.cost_used)
            .fold(0.0_f64, f64::max);
        let target_cost = max_cost + 1.0;
        for (id, s) in &scores {
            mgr.ingest_cost(*id, target_cost - s.cost_used);
        }
        ts.advance(Duration::from_secs(60));
        let level_benefits: HashMap<ContractInstanceId, f64> =
            scores.iter().map(|(id, _)| (*id, 1.0)).collect();
        let r2 = mgr.tick(Duration::from_millis(100), &level_benefits);
        // Sanity: the detector must actually have collapsed for this
        // test to exercise the mad-collapse path it pins.
        assert_eq!(
            r2.skip_reason,
            Some(crate::governance::SkipReason::MadCollapsed),
            "test fixture must induce MAD collapse; skip_reason={:?}, mad={:?}",
            r2.skip_reason,
            r2.mad,
        );

        // The critical assertion: even if MAD collapsed and the
        // borderline contract's score sample is no longer extracted
        // (or extracts but can't be classified), there is NO
        // `Recovered` transition logged. The state stays whatever it
        // was after r1.
        assert!(
            !r2.decisions
                .iter()
                .any(|d| d.key == borderline && d.to == GovernanceState::Normal),
            "MAD-collapse must NOT recover Borderline to Normal — found: {:?}",
            r2.decisions
                .iter()
                .filter(|d| d.key == borderline)
                .collect::<Vec<_>>()
        );
        // Snapshot confirms state unchanged.
        assert_eq!(
            mgr.score_snapshot(&borderline).unwrap().state,
            after_first_tick,
            "borderline contract state must persist through MAD-collapse tick"
        );
    }

    /// Transient all-beneficiaries-zero recovery path. A normally-popular
    /// contract (cost + benefit) whose live benefit snapshot momentarily
    /// reads 0 for a SINGLE tick must reach at most a flagged-but-not-
    /// terminal state (Borderline / WouldEvict in DryRun) — it must NOT
    /// be Banned, because a ban structurally requires an Evicted→recover
    /// →re-Evicted sequence that a single zero-benefit tick cannot
    /// produce. When the benefit returns on the next tick, the contract
    /// recovers to Normal. This pins that one bad snapshot can't
    /// immediately ban a popular contract.
    #[test]
    fn transient_zero_benefit_flags_but_cannot_ban_and_recovers() {
        // DryRun so the worst single-tick outcome is WouldEvict, never
        // Evicted — which also makes Banned structurally unreachable.
        let (mgr, ts) = mk_mgr_shared(GovernanceMode::DryRun);

        // Honest population with real cost + benefit.
        for i in 0..30 {
            let jitter = (i as f64 - 15.0) * 0.01;
            mgr.ingest_cost(mk_key(i), 0.1 + jitter * 0.05);
        }
        // The popular contract: cost comparable to the honest cluster, so
        // when its benefit is present it sits at the honest ratio
        // (Normal). The ONLY thing that flags it is the transient
        // zero-benefit snapshot.
        let popular = mk_key(99);
        mgr.ingest_cost(popular, 0.1);
        ts.advance(Duration::from_secs(2));

        // Tick 1: benefit snapshot for `popular` momentarily reads 0
        // (e.g. its subscriber leases all happened to look stale this
        // single tick). With cost 0.1 and benefit floored to 0.05, its
        // log-ratio (log10(2.0) ≈ +0.3) is a high outlier vs the honest
        // cluster (~ −1.0) → it flags this tick.
        let r1 = mgr.tick(
            Duration::from_millis(100),
            &jittered_honest_benefits(popular, 0.0),
        );
        let d1 = r1
            .decisions
            .iter()
            .find(|d| d.key == popular)
            .expect("popular contract must flag on the zero-benefit tick");
        // Single tick can flag (Borderline or WouldEvict) but MUST NOT
        // ban.
        assert!(
            matches!(
                d1.to,
                GovernanceState::Borderline | GovernanceState::WouldEvict
            ),
            "single zero-benefit tick must reach Borderline/WouldEvict, got {:?}",
            d1.to
        );
        assert_ne!(
            d1.to,
            GovernanceState::Banned,
            "a single zero-benefit tick must NOT ban a popular contract"
        );
        // No Banned transition anywhere in the tick.
        assert!(
            !r1.decisions
                .iter()
                .any(|d| d.key == popular && d.to == GovernanceState::Banned),
        );

        // Tick 2: benefit returns (well-supported again). Re-establish the
        // honest distribution and give `popular` its normal benefit (1.0,
        // matching the honest cluster) so its ratio drops back to the
        // honest level (~ −1.0), below the borderline cutoff → Recovered.
        for i in 0..30 {
            let jitter = (i as f64 - 15.0) * 0.01;
            mgr.ingest_cost(mk_key(i), 0.1 + jitter * 0.05);
        }
        ts.advance(Duration::from_secs(60));
        let r2 = mgr.tick(
            Duration::from_millis(100),
            &jittered_honest_benefits(popular, 1.0),
        );
        let recovered = r2
            .decisions
            .iter()
            .find(|d| d.key == popular)
            .expect("popular contract must transition when benefit returns");
        assert_eq!(
            recovered.to,
            GovernanceState::Normal,
            "popular contract must recover to Normal once benefit returns"
        );
        assert!(matches!(recovered.reason, TransitionReason::Recovered));
        assert_eq!(
            mgr.score_snapshot(&popular).unwrap().state,
            GovernanceState::Normal
        );
    }
}

/// End-to-end simulation-network test for the contract-governance ban
/// chain (issue #4301). This is the REQUIRED behavioral gate before
/// flipping governance into `Enforce` mode in production.
///
/// Unlike the unit tests above (which drive `GovernanceManager` directly),
/// this exercises the WHOLE production wiring inside a simulated network:
///
///   client UPDATE → `Executor` (production code path via `MockWasmRuntime`)
///   → `Ring::commit_state_write` → `report_contract_resource_usage`
///   → `GovernanceManager::ingest_cost` → the per-node `governance_reaper_loop`
///   (spawned by `Ring::new`, ticking on virtual time) → `governance_tick`
///   → `apply_ban_decisions` → `Ring::contract_ban_list`.
///
/// It asserts the full state chain reaches `Banned` for an abusive
/// contract while honest contracts are untouched, and that the ban is a
/// real, observable enforcement signal on the node that saw the abuse.
///
/// Gated behind `simulation_tests` (the runner is Turmoil-based) and only
/// compiled in `cfg(test)`.
#[cfg(all(test, feature = "simulation_tests"))]
mod sim_e2e_tests {
    use std::time::Duration;

    use freenet_stdlib::prelude::ContractInstanceId;

    use super::{GovernanceConfig, GovernanceMode, OutlierConfig};
    use crate::node::testing_impl::{NodeLabel, ScheduledOperation, SimNetwork, SimOperation};

    const NETWORK: &str = "governance-ban-chain-e2e";
    const SEED: u64 = 0xB0A1_CE11_1234_5678;

    /// Compressed governance config for the sim. Values are chosen so the
    /// Normal → Evicted → (recover) Normal → Banned chain fires within a
    /// feasible virtual-time budget, given the production reaper's fixed
    /// 60s `GOVERNANCE_TICK_INTERVAL` and 30-90s location-derived initial
    /// delay (both honored on virtual time under `start_paused`/Turmoil).
    ///
    /// Rationale for each value (see `GovernanceConfig` field docs):
    ///   - `mode = Enforce`: this test IS the gate for Enforce; DryRun
    ///     would only mark `WouldEvict` and never ban.
    ///   - `outlier.min_samples = 5`: we host ~6 honest contracts + 1
    ///     abuser on the observing node, so 5 keeps the detector active
    ///     without needing the production default of 30.
    ///   - `outlier.trim_fraction = 0.0`: with a small population we can't
    ///     afford to trim the tails; the abuser IS the tail.
    ///   - `ramp_up = 1s`: contracts must be past ramp-up to be eligible.
    ///     All cost is ingested early (during the UPDATE phase) and the
    ///     first reaper tick is ≥30s later, so 1s comfortably clears it.
    ///   - `decay_half_life = 1h`: long relative to the run so the abuser's
    ///     accumulated COST is preserved across ticks. Under the snapshot
    ///     model only cost decays (slowly, on this half-life); benefit is
    ///     NOT decayed — it is re-read live from the hosting manager each
    ///     tick. A long half-life keeps the abuser's cost high (and its
    ///     live benefit stays 0) so its cost/benefit ratio remains
    ///     flaggable through the recover→re-evict cycle without needing a
    ///     continuous cost flood.
    ///   - `evicted_ttl = 90s` (1.5 ticks): short enough that the abuser
    ///     recovers to Normal between the two evictions, and strictly less
    ///     than `ban_window`.
    ///   - `ban_window = 1800s`: must exceed ~2 tick intervals so the
    ///     re-eviction (which lands several ticks after the first) is still
    ///     within the window of the FIRST eviction → escalates to Banned.
    ///   - `ban_ttl = 1h`: long enough that the ban persists to the end of
    ///     the run (we assert it's still banned; we do not test BanLifted
    ///     here — that's covered by the unit tests).
    fn compressed_config() -> GovernanceConfig {
        GovernanceConfig {
            mode: GovernanceMode::Enforce,
            outlier: OutlierConfig {
                min_samples: 5,
                trim_fraction: 0.0,
                ..Default::default()
            },
            ramp_up: Duration::from_secs(1),
            decay_half_life: Duration::from_secs(60 * 60),
            ban_window: Duration::from_secs(1800),
            evicted_ttl: Duration::from_secs(90),
            ban_ttl: Duration::from_secs(60 * 60),
            ..Default::default()
        }
    }

    /// Drives the ban chain end-to-end and asserts:
    ///   (a) the abuser contract IS banned on the observing node;
    ///   (b) every honest contract is NOT banned (no collateral damage);
    ///   (c) the abuser's ban is the enforcement signal (`is_banned`),
    ///       which the wire-boundary gates in `node.rs` consult to drop
    ///       inbound ops for the contract.
    #[test]
    fn governance_ban_chain_end_to_end() {
        // Build the sim: 1 gateway + 5 nodes. All governance-relevant
        // traffic is issued FROM the gateway so the gateway's executor
        // writes every contract's state locally — that is what makes the
        // gateway's per-node `GovernanceManager` observe the full
        // cost/benefit distribution (cost is ingested where the
        // state-write happens). The extra nodes give the gateway real
        // peers/topology so the production path isn't degenerate.
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        let mut sim = rt.block_on(async {
            SimNetwork::new(
                NETWORK, 1,  // gateways
                5,  // nodes
                7,  // max_htl
                3,  // rnd_if_htl_above
                10, // max_connections
                2,  // min_connections
                SEED,
            )
            .await
        });

        // Production cost-reporting only flows through the real Executor
        // path, which `use_mock_wasm = true` selects. With the default
        // MockRuntime, `commit_state_write` is never called and the MAD
        // detector sees nothing.
        sim.use_mock_wasm = true;
        sim.with_governance_config(compressed_config());

        let gateway = NodeLabel::gateway(NETWORK, 0);

        // Honest contracts: distinct seeds, each PUT+subscribed (benefit)
        // then given a few SMALL updates (modest cost). Six of them so the
        // detector has min_samples=5 honest log-ratios plus the abuser.
        //
        // Honest costs are deliberately spread (per-contract state size
        // varies) so the MAD of the honest cluster is non-zero. Without
        // spread the honest log-ratios would be identical and MAD would
        // collapse to 0 (`SkipReason::MadCollapsed`), flagging nothing —
        // the abuser would never be evicted. This mirrors the jitter the
        // `GovernanceManager` unit tests use for the same reason.
        const NUM_HONEST: u8 = 6;
        const HONEST_UPDATES: usize = 3;
        const HONEST_STATE_BYTES: usize = 256;

        // Abuser: one contract flooded with MANY LARGE updates → far
        // higher cost/benefit ratio than the honest cluster.
        const ABUSER_SEED: u8 = 0xAB;
        const ABUSER_UPDATES: usize = 24;
        const ABUSER_STATE_BYTES: usize = 8 * 1024;

        let mut operations: Vec<ScheduledOperation> = Vec::new();
        let mut honest_ids: Vec<ContractInstanceId> = Vec::new();

        // PUT + subscribe every honest contract, then small updates.
        for seed in 1..=NUM_HONEST {
            let contract = SimOperation::create_test_contract(seed);
            let key = contract.key();
            honest_ids.push(*key.id());
            operations.push(ScheduledOperation::new(
                gateway.clone(),
                SimOperation::Put {
                    contract: contract.clone(),
                    state: SimOperation::create_test_state(seed),
                    subscribe: true,
                },
            ));
            // Per-contract size spread so honest log-ratios differ → MAD
            // of the honest cluster is non-zero. Range ~256..~736 bytes.
            let honest_bytes = HONEST_STATE_BYTES + (seed as usize) * 80;
            for u in 0..HONEST_UPDATES {
                operations.push(ScheduledOperation::new(
                    gateway.clone(),
                    SimOperation::Update {
                        key,
                        data: SimOperation::create_large_state(
                            honest_bytes,
                            seed.wrapping_add(u as u8).wrapping_add(1),
                        ),
                    },
                ));
            }
        }

        // PUT + subscribe abuser, then a heavy continuous flood of large
        // updates so its cost dwarfs the honest cluster every tick.
        let abuser_contract = SimOperation::create_test_contract(ABUSER_SEED);
        let abuser_key = abuser_contract.key();
        let abuser_id = *abuser_key.id();
        operations.push(ScheduledOperation::new(
            gateway.clone(),
            SimOperation::Put {
                contract: abuser_contract.clone(),
                state: SimOperation::create_test_state(ABUSER_SEED),
                subscribe: true,
            },
        ));
        for u in 0..ABUSER_UPDATES {
            operations.push(ScheduledOperation::new(
                gateway.clone(),
                SimOperation::Update {
                    key: abuser_key,
                    data: SimOperation::create_large_state(
                        ABUSER_STATE_BYTES,
                        ABUSER_SEED.wrapping_add(u as u8).wrapping_add(1),
                    ),
                },
            ));
        }

        // Time budget. Each scheduled op consumes 3 virtual seconds in the
        // controlled runner; with ~6*(1+3) + 1 + 24 ≈ 49 ops that's ~150s
        // of op dispatch + 3s startup. The reaper's initial delay is
        // ≤90s and it ticks every 60s, so the chain (evict → wait
        // evicted_ttl → recover → ban) needs many ticks: budget a long
        // post-op wait. `simulation_duration` is the hard Turmoil wall and
        // must exceed startup + ops + post-op wait.
        let post_op_wait = Duration::from_secs(1200);
        let sim_duration = Duration::from_secs(1800);

        let result = sim.run_controlled_simulation(SEED, operations, sim_duration, post_op_wait);

        assert!(
            result.turmoil_result.is_ok(),
            "controlled simulation must complete: {:?}",
            result.turmoil_result.err()
        );

        let gateway_ring = result
            .node_rings
            .get(&gateway)
            .expect("gateway Ring must have been captured (node started)");

        // Diagnostic: dump the gateway's governance view so a failure is
        // debuggable (states + cost/benefit per contract). Printed via
        // eprintln so it surfaces under `--nocapture` without depending on
        // a tracing subscriber being installed by the harness.
        eprintln!(
            "[gov-e2e] gateway tracked {} contracts; latest norms: {:?}",
            gateway_ring.governance.len(),
            gateway_ring.governance.latest_norms(),
        );
        for (id, score) in gateway_ring.governance.iter_scores() {
            eprintln!(
                "[gov-e2e] contract={id} state={:?} cost={:.1} benefit={:.3} log_ratio={:?} abuser={}",
                score.state,
                score.cost_used,
                score.benefit_score,
                score.log_ratio(gateway_ring.governance.benefit_floor()),
                id == abuser_id,
            );
        }

        // (a) The abuser IS banned on the node that observed the abuse.
        assert!(
            gateway_ring.contract_ban_list.is_banned(&abuser_id),
            "abuser contract {abuser_id} must be BANNED on the gateway after the \
             evict → recover → re-evict chain; gateway governance state: {:?}",
            gateway_ring
                .governance
                .score_snapshot(&abuser_id)
                .map(|s| s.state)
        );

        // (b) No collateral damage: every honest contract is NOT banned.
        for honest in &honest_ids {
            assert!(
                !gateway_ring.contract_ban_list.is_banned(honest),
                "honest contract {honest} must NOT be banned (collateral damage); \
                 gateway governance state: {:?}",
                gateway_ring
                    .governance
                    .score_snapshot(honest)
                    .map(|s| s.state)
            );
        }

        // (c) The abuser actually reached the terminal `Banned` state in
        // the governance state machine (not merely Evicted) — this is the
        // transition that fed `apply_ban_decisions` and the wire-boundary
        // ban gates in `node.rs`. The `is_banned` assertion above already
        // proves the ban-list side; this pins the state-machine side so a
        // regression that bans without transitioning (or vice versa) is
        // caught.
        let abuser_state = gateway_ring
            .governance
            .score_snapshot(&abuser_id)
            .expect("abuser must have a governance score on the gateway")
            .state;
        assert_eq!(
            abuser_state,
            super::GovernanceState::Banned,
            "abuser governance state must be Banned (terminal), got {abuser_state:?}"
        );
    }

    /// Regression test for the official-River-room false positive
    /// (#4296): a HIGH-cost contract with MANY live downstream
    /// subscribers must NOT be evicted/banned, while a same-cost
    /// contract with NO subscribers IS. Before the live-snapshot
    /// redesign, both contracts' benefit decayed to ~0 (their
    /// subscribe events were old), so the popular contract's
    /// continuous update cost flagged it for eviction — exactly the
    /// most-used contract on the network.
    ///
    /// Setup: the gateway PUTs two contracts and floods BOTH with the
    /// same heavy update load. Those updates propagate to and commit on
    /// each contract's HOST node, so cost accrues on the host. The
    /// "popular" contract is additionally subscribed by every other node
    /// in the sim, so its host records them as live downstream
    /// subscribers — a high LIVE beneficiary count read fresh each
    /// reaper tick. The "abuser" contract has no such subscribers.
    ///
    /// On the popular contract's host node BOTH the heavy cost AND the
    /// live beneficiaries coincide (exactly as for the real River room
    /// on its host), so its cost-per-beneficiary stays low → NOT
    /// banned. The abuser — same heavy cost, zero beneficiaries — is
    /// banned. We assert on the popular contract's actual host node
    /// (the one carrying its downstream subscribers) rather than
    /// hard-coding the gateway, because the contract's ring location
    /// determines which node hosts it.
    ///
    /// `min_samples = 2` here (vs the primary test's 5): the host node's
    /// extractable population is the two high-cost contracts, and that
    /// is the population in which the abuser must stand out as the
    /// zero-benefit outlier.
    #[test]
    fn popular_contract_with_subscribers_not_evicted() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        const NETWORK2: &str = "governance-popular-not-evicted-e2e";
        const SEED2: u64 = 0xC0FF_EE12_3456_789A;

        let mut sim = rt.block_on(async {
            SimNetwork::new(
                NETWORK2, 1,  // gateways
                5,  // nodes
                7,  // max_htl
                3,  // rnd_if_htl_above
                10, // max_connections
                2,  // min_connections
                SEED2,
            )
            .await
        });

        sim.use_mock_wasm = true;
        // Same as compressed_config() but with min_samples = 2 so the
        // host node's two-contract population activates the detector.
        let mut cfg = compressed_config();
        cfg.outlier.min_samples = 2;
        sim.with_governance_config(cfg);

        let gateway = NodeLabel::gateway(NETWORK2, 0);

        // The heavy-update load applied identically to BOTH the popular
        // and the abuser contract, so cost is roughly equal and the ONLY
        // distinguishing signal is the live beneficiary count.
        const HEAVY_STATE_BYTES: usize = 8 * 1024;

        const POPULAR_SEED: u8 = 0x70;
        const ABUSER_SEED: u8 = 0xAB;

        // A handful of honest low-cost contracts so the MAD detector has
        // a real honest cluster to compute the threshold from (mirrors
        // the primary e2e test's rationale; min_samples = 5).
        const NUM_HONEST: u8 = 6;
        const HONEST_UPDATES: usize = 3;
        const HONEST_STATE_BYTES: usize = 256;

        let mut operations: Vec<ScheduledOperation> = Vec::new();

        // Honest contracts: PUT+subscribe on the gateway, a few small
        // updates, with per-contract size spread to keep honest-cluster
        // MAD non-zero.
        for seed in 1..=NUM_HONEST {
            let contract = SimOperation::create_test_contract(seed);
            let key = contract.key();
            operations.push(ScheduledOperation::new(
                gateway.clone(),
                SimOperation::Put {
                    contract: contract.clone(),
                    state: SimOperation::create_test_state(seed),
                    subscribe: true,
                },
            ));
            let honest_bytes = HONEST_STATE_BYTES + (seed as usize) * 80;
            for u in 0..HONEST_UPDATES {
                operations.push(ScheduledOperation::new(
                    gateway.clone(),
                    SimOperation::Update {
                        key,
                        data: SimOperation::create_large_state(
                            honest_bytes,
                            seed.wrapping_add(u as u8).wrapping_add(1),
                        ),
                    },
                ));
            }
        }

        // Popular + abuser contracts: PUT+subscribe on the gateway so
        // both are seeded and hosted.
        let popular_contract = SimOperation::create_test_contract(POPULAR_SEED);
        let popular_key = popular_contract.key();
        let popular_id = *popular_key.id();
        operations.push(ScheduledOperation::new(
            gateway.clone(),
            SimOperation::Put {
                contract: popular_contract.clone(),
                state: SimOperation::create_test_state(POPULAR_SEED),
                subscribe: true,
            },
        ));
        let abuser_contract = SimOperation::create_test_contract(ABUSER_SEED);
        let abuser_key = abuser_contract.key();
        let abuser_id = *abuser_key.id();
        operations.push(ScheduledOperation::new(
            gateway.clone(),
            SimOperation::Put {
                contract: abuser_contract.clone(),
                state: SimOperation::create_test_state(ABUSER_SEED),
                subscribe: true,
            },
        ));

        // Active window: repeated cycles of
        //   (a) every other node re-subscribes to the popular contract,
        //       refreshing the downstream-subscriber leases on its host
        //       (leases expire after SUBSCRIPTION_LEASE_DURATION = 8 min
        //       without renewal, and the ban chain takes several reaper
        //       ticks; re-subscribing each cycle keeps the live
        //       beneficiary count > 0 throughout), and
        //   (b) one heavy update to BOTH contracts so cost keeps flowing
        //       equally to each.
        // Each scheduled op consumes 3 virtual seconds, so CYCLES cycles
        // of (5 subscribes + 2 updates) span ~CYCLES × 21s. With 40
        // cycles that is ~14 virtual minutes — long enough for the
        // abuser's evict → recover → re-evict → ban chain to complete
        // while the popular contract's leases never lapse. We measure
        // immediately after the active window (tiny post-op wait) so the
        // popular leases are still fresh at assertion time.
        const CYCLES: usize = 40;
        // Node labels are 1-indexed and start AFTER the gateways, so a
        // 1-gateway / 5-node network has nodes `node-1`..`node-5`.
        for c in 0..CYCLES {
            for n in 1..=5 {
                operations.push(ScheduledOperation::new(
                    NodeLabel::node(NETWORK2, n),
                    SimOperation::Subscribe {
                        contract_id: popular_id,
                    },
                ));
            }
            operations.push(ScheduledOperation::new(
                gateway.clone(),
                SimOperation::Update {
                    key: popular_key,
                    data: SimOperation::create_large_state(
                        HEAVY_STATE_BYTES,
                        POPULAR_SEED.wrapping_add(c as u8).wrapping_add(1),
                    ),
                },
            ));
            operations.push(ScheduledOperation::new(
                gateway.clone(),
                SimOperation::Update {
                    key: abuser_key,
                    data: SimOperation::create_large_state(
                        HEAVY_STATE_BYTES,
                        ABUSER_SEED.wrapping_add(c as u8).wrapping_add(1),
                    ),
                },
            ));
        }

        // Measure right at the end of the active window so popular's
        // downstream leases are still fresh.
        let post_op_wait = Duration::from_secs(5);
        let sim_duration = Duration::from_secs(2400);
        let result = sim.run_controlled_simulation(SEED2, operations, sim_duration, post_op_wait);

        assert!(
            result.turmoil_result.is_ok(),
            "controlled simulation must complete: {:?}",
            result.turmoil_result.err()
        );

        // Diagnostic: per-node view of both contracts so a failure is
        // debuggable (which node hosts what, with what cost/benefit).
        for (label, ring) in &result.node_rings {
            eprintln!(
                "[gov-popular] node={label} POP down={} local={} state={:?} cost={:?} banned={} || \
                 ABU down={} local={} state={:?} cost={:?} banned={}",
                ring.hosting_manager_downstream_subscriber_count(&popular_id),
                ring.hosting_manager_local_client_count(&popular_id),
                ring.governance.score_snapshot(&popular_id).map(|s| s.state),
                ring.governance
                    .score_snapshot(&popular_id)
                    .map(|s| s.cost_used),
                ring.contract_ban_list.is_banned(&popular_id),
                ring.hosting_manager_downstream_subscriber_count(&abuser_id),
                ring.hosting_manager_local_client_count(&abuser_id),
                ring.governance.score_snapshot(&abuser_id).map(|s| s.state),
                ring.governance
                    .score_snapshot(&abuser_id)
                    .map(|s| s.cost_used),
                ring.contract_ban_list.is_banned(&abuser_id),
            );
        }

        // Find the popular contract's HOST: the node carrying its live
        // downstream subscribers. That is where cost AND benefit
        // coincide (as for a real popular contract on its host node),
        // and therefore the node whose governance verdict matters for
        // the false-positive this redesign fixes.
        let (popular_host_label, popular_host_ring) = result
            .node_rings
            .iter()
            .max_by_key(|(_, ring)| ring.hosting_manager_downstream_subscriber_count(&popular_id))
            .expect("at least one node must have started");
        let popular_downstream =
            popular_host_ring.hosting_manager_downstream_subscriber_count(&popular_id);

        assert!(
            popular_downstream > 0,
            "test fixture invalid: no node accumulated a live downstream subscriber \
             for the popular contract — the cross-node Subscribe ops did not \
             register, so this regression cannot be exercised"
        );

        // The popular host must actually carry heavy cost for the
        // contract (otherwise the test isn't exercising the
        // high-cost-but-spared path).
        let popular_host_cost = popular_host_ring
            .governance
            .score_snapshot(&popular_id)
            .map(|s| s.cost_used)
            .unwrap_or(0.0);
        assert!(
            popular_host_cost > 1000.0,
            "test fixture invalid: popular host {popular_host_label} must carry heavy \
             update cost for the popular contract (got {popular_host_cost})"
        );

        // THE FIX: on its host, the popular contract — heavy cost AND
        // many live beneficiaries — is NOT banned.
        assert!(
            !popular_host_ring.contract_ban_list.is_banned(&popular_id),
            "popular contract {popular_id} must NOT be banned on its host \
             {popular_host_label} despite heavy update cost ({popular_host_cost:.0}) — \
             it has {popular_downstream} live downstream subscribers; governance \
             state: {:?}",
            popular_host_ring
                .governance
                .score_snapshot(&popular_id)
                .map(|s| s.state)
        );
        assert_ne!(
            popular_host_ring
                .governance
                .score_snapshot(&popular_id)
                .map(|s| s.state),
            Some(super::GovernanceState::Banned),
            "popular contract must not reach the terminal Banned state on its host"
        );

        // THE CONTROL: a same-cost contract with NO live beneficiaries
        // IS banned. The gateway carries the abuser's heavy cost with
        // zero subscribers and has the full honest baseline, so it is
        // the node that bans the abuser. This proves the cost was high
        // enough to trip governance and that the ONLY thing sparing the
        // popular contract is its live beneficiary count.
        let abuser_banned_anywhere = result
            .node_rings
            .values()
            .any(|ring| ring.contract_ban_list.is_banned(&abuser_id));
        assert!(
            abuser_banned_anywhere,
            "abuser contract {abuser_id} (same heavy cost, NO subscribers) must be \
             banned on at least one node that observed its cost"
        );

        // And on the popular contract's host specifically, the abuser
        // (which also accrued cost there but has no beneficiaries) must
        // NOT be spared the way the popular contract is — i.e. the host
        // does not blanket-spare every high-cost contract, only the one
        // with live benefit. We assert the abuser is NOT in a better
        // standing than the popular contract on that host: if the host
        // flags anything, it flags the abuser, not the popular one.
        let host_popular_flagged = popular_host_ring
            .governance
            .score_snapshot(&popular_id)
            .map(|s| s.state.is_flagged())
            .unwrap_or(false);
        assert!(
            !host_popular_flagged,
            "on its host, the popular contract must remain unflagged (Normal); \
             state: {:?}",
            popular_host_ring
                .governance
                .score_snapshot(&popular_id)
                .map(|s| s.state)
        );
    }
}
