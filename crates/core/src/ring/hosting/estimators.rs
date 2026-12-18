//! Online statistical estimators for the unified hosting decision (#6636).
//!
//! Two components derive a contract's expected retrievability loss if evicted:
//!
//! 1. **Discounted Gamma-Poisson read-rate estimator** ([`ReadRateState`],
//!    [`ReadRatePriors`]): tracks exponentially discounted client/delegate and
//!    transit read rates with half-life `H = 4 days` (balancing multi-day
//!    untouched durability against churn adaptation). Online negative-binomial
//!    method-of-moments (MoM) estimates empirical-Bayes prior strength from the
//!    hosted set, shrinking smoothly toward shipped cold-start priors when sample
//!    size is small or variance is degenerate.
//!
//! 2. **Monotone PAV alternative-retrievability estimator**
//!    ([`AltRetrievabilityEstimator`]): fits a monotone non-decreasing curve
//!    `P_alt(d) = P(GET succeeds | !hosted locally, ring_distance = d)` from
//!    unbiased `!was_hosted` forwarded-GET observations using the shared
//!    linear-time weighted PAV solver (`crate::router::PavCurve`) and evaluates
//!    prequential Brier skill via `crate::router::SkillTracker`.

use std::time::Duration;

use crate::ring::hosting::observation::{
    DISTANCE_BUCKET_COUNT, DISTANCE_BUCKET_UPPER_BOUNDS, ForwardedGetOutcome,
};
use crate::router::{PavBlock, PavCurve, SkillTracker};

/// Exponential discount half-life for read-rate estimation (4 days in seconds).
pub const READ_RATE_HALF_LIFE_SECS: f64 = 4.0 * 24.0 * 3600.0;

/// Exponential decay constant `ln(2) / H` in `1 / seconds`.
pub const READ_RATE_DECAY_PER_SEC: f64 = std::f64::consts::LN_2 / READ_RATE_HALF_LIFE_SECS;

/// Discounted effective horizon `1 / decay = H / ln(2)` (~5.77 days) in seconds.
pub const READ_RATE_EFFECTIVE_HORIZON_SECS: f64 = 1.0 / READ_RATE_DECAY_PER_SEC;

/// Shipped cold-start Gamma prior shape for local client+delegate reads.
pub const DEFAULT_CLIENT_PRIOR_ALPHA: f64 = 0.25;
/// Shipped cold-start Gamma prior exposure (4 days in seconds) for local client+delegate reads.
pub const DEFAULT_CLIENT_PRIOR_BETA_SECS: f64 = 4.0 * 24.0 * 3600.0;

/// Shipped cold-start Gamma prior shape for forwarded transit reads.
pub const DEFAULT_TRANSIT_PRIOR_ALPHA: f64 = 0.35;
/// Shipped cold-start Gamma prior exposure (3 days in seconds) for forwarded transit reads.
pub const DEFAULT_TRANSIT_PRIOR_BETA_SECS: f64 = 3.0 * 24.0 * 3600.0;

/// Minimum hosted-set contracts before online MoM prior adaptation blends in.
const MIN_CONTRACTS_FOR_MOM_PRIOR: usize = 16;

/// Prior pseudo-count weight (in contracts) anchoring online MoM prior estimates
/// to the shipped cold-start priors so small or sparse caches remain stable.
const MOM_PRIOR_SHRINKAGE_CONTRACTS: f64 = 32.0;

/// Bounds on online-adapted Gamma prior shape `alpha_0`.
const MIN_PRIOR_ALPHA: f64 = 0.05;
const MAX_PRIOR_ALPHA: f64 = 4.0;

/// Bounds on online-adapted Gamma prior exposure `beta_0` (1 day to 30 days).
const MIN_PRIOR_BETA_SECS: f64 = 24.0 * 3600.0;
const MAX_PRIOR_BETA_SECS: f64 = 30.0 * 24.0 * 3600.0;

/// Minimum `!was_hosted` forwarded-GET samples before PAV overrides cold-start prior.
pub const MIN_ALT_RETRIEVABILITY_SAMPLES: u64 = 24;

/// Prior pseudo-count per distance bucket anchoring `P_alt(d)` to the monotone
/// cold-start curve when empirical observations in a bucket are sparse.
const ALT_PRIOR_PSEUDO_COUNT_PER_BUCKET: f64 = 6.0;

/// Lower/upper probability clamps so `1 - P_alt(d)` never vanishes or explodes.
const MIN_ALT_RETRIEVABILITY_PROB: f64 = 0.02;
const MAX_ALT_RETRIEVABILITY_PROB: f64 = 0.98;

/// Midpoints of the 8 fixed ring-distance buckets (`DISTANCE_BUCKET_UPPER_BOUNDS`).
const DISTANCE_BUCKET_MIDPOINTS: [f64; DISTANCE_BUCKET_COUNT] = [
    0.0025, // (0.000, 0.005]
    0.0100, // (0.005, 0.015]
    0.0225, // (0.015, 0.030]
    0.0450, // (0.030, 0.060]
    0.0800, // (0.060, 0.100]
    0.1500, // (0.100, 0.200]
    0.2750, // (0.200, 0.350]
    0.4250, // (0.350, 0.500]
];

/// Empirical-Bayes Gamma(`alpha`, `beta`) priors for client and transit read rates
/// (rates in reads per second, exposure `beta` in seconds).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ReadRatePriors {
    /// Gamma shape parameter for client + delegate reads.
    pub client_alpha: f64,
    /// Gamma rate (exposure in seconds) parameter for client + delegate reads.
    pub client_beta_secs: f64,
    /// Gamma shape parameter for forwarded transit reads.
    pub transit_alpha: f64,
    /// Gamma rate (exposure in seconds) parameter for forwarded transit reads.
    pub transit_beta_secs: f64,
}

impl Default for ReadRatePriors {
    fn default() -> Self {
        Self {
            client_alpha: DEFAULT_CLIENT_PRIOR_ALPHA,
            client_beta_secs: DEFAULT_CLIENT_PRIOR_BETA_SECS,
            transit_alpha: DEFAULT_TRANSIT_PRIOR_ALPHA,
            transit_beta_secs: DEFAULT_TRANSIT_PRIOR_BETA_SECS,
        }
    }
}

impl ReadRatePriors {
    /// Fit online Negative-Binomial method-of-moments (MoM) Gamma priors across
    /// the current hosted set, shrinking smoothly toward [`Self::default`].
    ///
    /// Each observation is `(discounted_client_reads, discounted_transit_reads,
    /// discounted_exposure_secs)` from a hosted contract.
    pub fn fit_online_mom(samples: impl Iterator<Item = (f64, f64, f64)>) -> Self {
        let mut client_obs: Vec<(f64, f64)> = Vec::new();
        let mut transit_obs: Vec<(f64, f64)> = Vec::new();
        for (c_reads, t_reads, exposure) in samples {
            if exposure.is_finite() && exposure > 1.0 {
                if c_reads.is_finite() && c_reads >= 0.0 {
                    client_obs.push((c_reads, exposure));
                }
                if t_reads.is_finite() && t_reads >= 0.0 {
                    transit_obs.push((t_reads, exposure));
                }
            }
        }
        let defaults = Self::default();
        let (client_alpha, client_beta_secs) = fit_single_channel_mom(
            &client_obs,
            defaults.client_alpha,
            defaults.client_beta_secs,
        );
        let (transit_alpha, transit_beta_secs) = fit_single_channel_mom(
            &transit_obs,
            defaults.transit_alpha,
            defaults.transit_beta_secs,
        );
        Self {
            client_alpha,
            client_beta_secs,
            transit_alpha,
            transit_beta_secs,
        }
    }
}

/// Method-of-moments estimator for a Gamma-Poisson (Negative Binomial) mixture
/// with heterogeneous exposures `t_i`, shrunk toward `(default_alpha, default_beta)`.
///
/// For `Y_i | lambda_i ~ Poisson(lambda_i * t_i)` and `lambda_i ~ Gamma(alpha, beta)`:
/// - `E[Y_i] = mu * t_i` where `mu = alpha / beta`
/// - `Var(Y_i) = mu * t_i + (mu^2 / alpha) * t_i^2`
///
/// Hence `mu_hat = sum(Y_i) / sum(t_i)` and
/// `overdisp = sum((Y_i - mu_hat * t_i)^2 - mu_hat * t_i) / sum(t_i^2)` estimates
/// `Var(lambda) = mu^2 / alpha`, yielding `alpha_hat = mu_hat^2 / overdisp` and
/// `beta_hat = alpha_hat / mu_hat`.
fn fit_single_channel_mom(obs: &[(f64, f64)], default_alpha: f64, default_beta: f64) -> (f64, f64) {
    let n = obs.len();
    if n < MIN_CONTRACTS_FOR_MOM_PRIOR {
        return (default_alpha, default_beta);
    }
    let mut sum_y = 0.0;
    let mut sum_t = 0.0;
    let mut sum_t2 = 0.0;
    for &(y, t) in obs {
        sum_y += y;
        sum_t += t;
        sum_t2 += t * t;
    }
    if sum_t <= 0.0 || sum_t2 <= 0.0 || sum_y <= 1e-12 {
        return (default_alpha, default_beta);
    }
    let mu_hat = sum_y / sum_t;
    let mut excess_var_num = 0.0;
    for &(y, t) in obs {
        let expected = mu_hat * t;
        let diff = y - expected;
        // For an exponentially discounted Poisson sum with half-life H,
        // Var(Y | lambda) = lambda * (1 - exp(-2*d*T)) / (2*d) <= E[Y | lambda],
        // with variance factor `1 - 0.5 * d * t` (exact in terms of `t = (1 - e^{-dT})/d`).
        let var_factor = (1.0 - 0.5 * READ_RATE_DECAY_PER_SEC * t).clamp(0.5, 1.0);
        excess_var_num += diff * diff - expected * var_factor;
    }
    let var_lambda = excess_var_num / sum_t2;
    let raw_alpha = if var_lambda > 1e-18 {
        (mu_hat * mu_hat / var_lambda).clamp(MIN_PRIOR_ALPHA, MAX_PRIOR_ALPHA)
    } else {
        default_alpha
    };
    let unclamped_beta = raw_alpha / mu_hat;
    let raw_beta = unclamped_beta.clamp(MIN_PRIOR_BETA_SECS, MAX_PRIOR_BETA_SECS);
    // Scale raw_alpha down when raw_beta hits MAX_PRIOR_BETA_SECS (quiet caches)
    // so raw_alpha / raw_beta preserves mu_hat down to MIN_PRIOR_ALPHA / MAX_PRIOR_BETA_SECS.
    // Never scale raw_alpha upward when raw_beta hits MIN_PRIOR_BETA_SECS: heavy-tailed
    // hot-key outliers have low raw_alpha and high mu_hat, and raising raw_alpha toward
    // MAX_PRIOR_ALPHA would impute hot-key demand to every cold offer.
    let raw_alpha = if unclamped_beta > MAX_PRIOR_BETA_SECS {
        (mu_hat * raw_beta).clamp(MIN_PRIOR_ALPHA, raw_alpha)
    } else {
        raw_alpha
    };

    let w = (n as f64) / (n as f64 + MOM_PRIOR_SHRINKAGE_CONTRACTS);
    let alpha = ((1.0 - w) * default_alpha + w * raw_alpha).clamp(MIN_PRIOR_ALPHA, MAX_PRIOR_ALPHA);
    let beta =
        ((1.0 - w) * default_beta + w * raw_beta).clamp(MIN_PRIOR_BETA_SECS, MAX_PRIOR_BETA_SECS);
    (alpha, beta)
}

/// Per-contract discounted Gamma-Poisson read-rate sufficient statistics.
///
/// Tracks exponentially decayed client+delegate read counts, transit read
/// counts, and effective exposure time (in seconds) with half-life `H = 4d`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ReadRateState {
    /// Discounted count of local client + delegate reads.
    pub discounted_client_reads: f64,
    /// Discounted count of forwarded transit reads.
    pub discounted_transit_reads: f64,
    /// Discounted exposure window in seconds (bounded by `1 / decay`).
    pub discounted_exposure_secs: f64,
}

impl Default for ReadRateState {
    fn default() -> Self {
        Self::new()
    }
}

impl ReadRateState {
    /// Fresh contract with zero discounted reads and zero exposure.
    pub const fn new() -> Self {
        Self {
            discounted_client_reads: 0.0,
            discounted_transit_reads: 0.0,
            discounted_exposure_secs: 0.0,
        }
    }

    /// Seed from persisted startup metadata `(read_count, age)` conservatively.
    pub fn from_restored(read_count: u32, age: Duration) -> Self {
        let dt = age.as_secs_f64().max(0.0);
        let decay = (-READ_RATE_DECAY_PER_SEC * dt).exp();
        let exposure = (1.0 - decay) * READ_RATE_EFFECTIVE_HORIZON_SECS;
        // Persisted metadata does not distinguish client vs transit reads; split
        // evenly after discounting by age.
        let decayed_reads = (read_count as f64) * decay.sqrt();
        Self {
            discounted_client_reads: 0.5 * decayed_reads,
            discounted_transit_reads: 0.5 * decayed_reads,
            discounted_exposure_secs: exposure,
        }
    }

    /// Decay counts and existing exposure by `dt` without adding new exposure
    /// (used while a contract is subscribed so subscribed time does not inflate
    /// zero-read Tier-0 exposure).
    pub fn decayed_existing(&self, dt: Duration) -> Self {
        let dt_secs = dt.as_secs_f64();
        if !dt_secs.is_finite() || dt_secs <= 0.0 {
            return *self;
        }
        let w = (-READ_RATE_DECAY_PER_SEC * dt_secs).exp();
        Self {
            discounted_client_reads: self.discounted_client_reads * w,
            discounted_transit_reads: self.discounted_transit_reads * w,
            discounted_exposure_secs: self.discounted_exposure_secs * w,
        }
    }

    /// Advance the discounted statistics by elapsed time `dt` without mutating `self`.
    pub fn decayed(&self, dt: Duration) -> Self {
        let dt_secs = dt.as_secs_f64();
        if !dt_secs.is_finite() || dt_secs <= 0.0 {
            return *self;
        }
        let w = (-READ_RATE_DECAY_PER_SEC * dt_secs).exp();
        let gained_exposure = (1.0 - w) * READ_RATE_EFFECTIVE_HORIZON_SECS;
        Self {
            discounted_client_reads: self.discounted_client_reads * w,
            discounted_transit_reads: self.discounted_transit_reads * w,
            discounted_exposure_secs: (self.discounted_exposure_secs * w + gained_exposure)
                .min(READ_RATE_EFFECTIVE_HORIZON_SECS),
        }
    }

    /// Decay in place by `dt` and optionally add one client or transit read.
    pub fn observe(&mut self, dt: Duration, client_read: bool, transit_read: bool) {
        *self = self.decayed(dt);
        if client_read {
            self.discounted_client_reads += 1.0;
        }
        if transit_read {
            self.discounted_transit_reads += 1.0;
        }
    }

    /// Posterior mean total read rate `E[lambda_client + lambda_transit]` (reads/sec)
    /// evaluated after `dt` elapsed since last update.
    pub fn expected_read_rate_per_sec(&self, dt: Duration, priors: &ReadRatePriors) -> f64 {
        let s = self.decayed(dt);
        let client_rate = (priors.client_alpha + s.discounted_client_reads)
            / (priors.client_beta_secs + s.discounted_exposure_secs);
        let transit_rate = (priors.transit_alpha + s.discounted_transit_reads)
            / (priors.transit_beta_secs + s.discounted_exposure_secs);
        (client_rate + transit_rate).max(0.0)
    }

    /// Posterior mean read rate for a brand-new contract offered before any reads.
    pub fn cold_start_rate_per_sec(priors: &ReadRatePriors) -> f64 {
        (priors.client_alpha / priors.client_beta_secs)
            + (priors.transit_alpha / priors.transit_beta_secs)
    }
}

/// Monotone cold-start prior `P_prior(d)` for alternative retrievability.
///
/// Smoothly increases from `0.15` at `d = 0.0` (this node is right on the key,
/// so evicting hurts most) to `0.85` at `d = 0.5` (far from key; closer home
/// nodes hold the contract).
#[inline]
pub fn cold_start_alt_retrievability(distance: f64) -> f64 {
    let d = if distance.is_finite() {
        distance.clamp(0.0, 0.5)
    } else {
        0.5
    };
    // Concave ramp: rises rapidly once outside the local neighborhood (d > 0.05).
    let frac = (d / 0.5).sqrt();
    (0.15 + 0.70 * frac).clamp(MIN_ALT_RETRIEVABILITY_PROB, MAX_ALT_RETRIEVABILITY_PROB)
}

/// Exponential forgetting factor applied to bucket aggregates on each new
/// unhosted forwarded-GET sample (~1,000-sample effective window) so long-lived
/// gateways adapt smoothly to topology or churn regime changes.
pub const ALT_BUCKET_FORGETTING_FACTOR: f64 = 0.999;

/// Monotone non-decreasing PAV estimator for `P_alt(d) = P(GET succeeds | !hosted, d)`
/// with prequential Brier skill tracking via `crate::router::SkillTracker`.
///
/// Owns its own 8 exponentially decaying `(found_weight, total_weight)` distance
/// buckets so updates are atomic without external snapshot races.
#[derive(Debug, Clone)]
pub struct AltRetrievabilityEstimator {
    /// Decaying `(found_weight, total_weight)` aggregates per distance bucket.
    buckets: [(f64, f64); DISTANCE_BUCKET_COUNT],
    /// Latest monotone PAV curve fitted from distance-bucket aggregates.
    curve: Option<PavCurve>,
    /// Total `!was_hosted` observations seen.
    sample_count: u64,
    /// Prequential Brier skill tracker (updated once PAV is active).
    skill: SkillTracker,
}

impl Default for AltRetrievabilityEstimator {
    fn default() -> Self {
        Self::new()
    }
}

impl AltRetrievabilityEstimator {
    /// Construct a cold-start estimator with no empirical curve yet.
    pub fn new() -> Self {
        Self {
            buckets: [(0.0, 0.0); DISTANCE_BUCKET_COUNT],
            curve: None,
            sample_count: 0,
            skill: SkillTracker::new(),
        }
    }

    /// Raw PAV curve prediction (before any negative-skill shrinkage toward
    /// the cold-start prior), clamped to `[0.02, 0.98]`.
    fn predict_pav_raw(&self, d: f64) -> Option<f64> {
        self.curve
            .as_ref()
            .and_then(|c| c.value(d))
            .map(|v| v.clamp(MIN_ALT_RETRIEVABILITY_PROB, MAX_ALT_RETRIEVABILITY_PROB))
    }

    /// Predict `P_alt(d) = P(GET succeeds | !hosted locally, ring_distance = d)`
    /// clamped to `[0.02, 0.98]`.
    pub fn predict(&self, distance: f64) -> f64 {
        let d = if distance.is_finite() {
            distance.clamp(0.0, 0.5)
        } else {
            0.5
        };
        let prior = cold_start_alt_retrievability(d);
        if self.sample_count < MIN_ALT_RETRIEVABILITY_SAMPLES {
            return prior;
        }
        // If prequential skill is strictly negative once PAV is active,
        // shrink halfway back to the monotone cold-start prior rather than
        // trusting a miscalibrated curve.
        let blend = match self.skill.skill() {
            Some(s) if s < 0.0 => 0.5,
            _ => 1.0,
        };
        match self.predict_pav_raw(d) {
            Some(val) => ((1.0 - blend) * prior + blend * val)
                .clamp(MIN_ALT_RETRIEVABILITY_PROB, MAX_ALT_RETRIEVABILITY_PROB),
            None => prior,
        }
    }

    /// Expected retrievability loss `1 - P_alt(d)` if this node drops the contract.
    #[inline]
    pub fn loss_weight(&self, distance: f64) -> f64 {
        const OUTER_BLEND_START_DIST: f64 = DISTANCE_BUCKET_UPPER_BOUNDS[3]; // 0.06
        const OUTER_PRIOR_FLOOR_MAX_WEIGHT: f64 = 0.25;

        let d = if distance.is_finite() {
            distance.clamp(0.0, 0.5)
        } else {
            0.5
        };
        let p_local = self.predict(d);
        // Outer-ring (`d > 0.06`) `!was_hosted` forwarded-GET misses often reflect
        // unroutable or nonexistent keys rather than local sole-copy risk, which can
        // pull monotone PAV into a flat plateau across `[0.06, 0.50]`. Gently blend
        // in up to 25% of the cold-start prior floor outside `0.06` so `loss_weight(d)`
        // remains monotone non-increasing (and strictly decreasing where the prior
        // exceeds `p_local`) without overriding strong empirical demand signals.
        let outer_weight = OUTER_PRIOR_FLOOR_MAX_WEIGHT
            * ((d - OUTER_BLEND_START_DIST) / (0.5 - OUTER_BLEND_START_DIST)).clamp(0.0, 1.0);
        let p_eff = ((1.0 - outer_weight) * p_local
            + outer_weight * p_local.max(cold_start_alt_retrievability(d)))
        .clamp(MIN_ALT_RETRIEVABILITY_PROB, MAX_ALT_RETRIEVABILITY_PROB);
        (1.0 - p_eff).clamp(
            1.0 - MAX_ALT_RETRIEVABILITY_PROB,
            1.0 - MIN_ALT_RETRIEVABILITY_PROB,
        )
    }

    /// Record one `!was_hosted` forwarded-GET outcome atomically: scores the
    /// active PAV curve prequentially once warm (`sample_count >=
    /// MIN_ALT_RETRIEVABILITY_SAMPLES`), updates the exponentially decaying
    /// distance bucket weights, and refits the monotone PAV curve.
    pub fn observe_unhosted(&mut self, distance: f64, outcome: ForwardedGetOutcome) {
        let d = if distance.is_finite() {
            distance.clamp(0.0, 0.5)
        } else {
            0.5
        };
        let actual = if matches!(outcome, ForwardedGetOutcome::Found) {
            1.0
        } else {
            0.0
        };
        // Score the active PAV curve only after warmup so cold-start prior
        // errors cannot contaminate PAV's prequential skill tracker.
        if self.sample_count >= MIN_ALT_RETRIEVABILITY_SAMPLES
            && let Some(pred) = self.predict_pav_raw(d)
        {
            self.skill.record(pred, actual);
        }
        for (found, total) in &mut self.buckets {
            *found *= ALT_BUCKET_FORGETTING_FACTOR;
            *total *= ALT_BUCKET_FORGETTING_FACTOR;
        }
        let idx = DISTANCE_BUCKET_UPPER_BOUNDS
            .iter()
            .position(|&ub| d <= ub)
            .unwrap_or(DISTANCE_BUCKET_COUNT - 1);
        self.buckets[idx].1 += 1.0;
        if matches!(outcome, ForwardedGetOutcome::Found) {
            self.buckets[idx].0 += 1.0;
        }
        self.sample_count = self.sample_count.saturating_add(1);
        self.refit_internal();
    }

    fn refit_internal(&mut self) {
        let mut blocks = Vec::with_capacity(DISTANCE_BUCKET_COUNT);
        for (idx, &(found, total)) in self.buckets.iter().enumerate() {
            let x = DISTANCE_BUCKET_MIDPOINTS[idx];
            let prior_p = cold_start_alt_retrievability(x);
            let prior_w = ALT_PRIOR_PSEUDO_COUNT_PER_BUCKET;
            let w = prior_w + total;
            let y = (prior_w * prior_p + found) / w;
            blocks.push(PavBlock { x, y, w });
        }
        // Midpoints are strictly ascending, so no equal-x tie ordering is needed.
        debug_assert!(DISTANCE_BUCKET_UPPER_BOUNDS.windows(2).all(|w| w[0] < w[1]));
        self.curve = PavCurve::pav(blocks.into_iter(), true).map(|c| c.with_flat_ends(true));
    }

    /// Number of `!was_hosted` observations folded into the current curve.
    pub fn sample_count(&self) -> u64 {
        self.sample_count
    }

    /// Prequential Brier skill score (`1 - Brier / climatology`), if defined.
    pub fn brier_skill(&self) -> Option<f64> {
        self.skill.skill()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn discounted_read_rate_decays_with_4_day_half_life() {
        let priors = ReadRatePriors::default();
        let mut state = ReadRateState::new();
        state.observe(Duration::ZERO, true, false);
        assert!((state.discounted_client_reads - 1.0).abs() < 1e-12);

        let after_half_life = state.decayed(Duration::from_secs(4 * 24 * 3600));
        assert!(
            (after_half_life.discounted_client_reads - 0.5).abs() < 1e-6,
            "client reads must halve after 4 days: {}",
            after_half_life.discounted_client_reads
        );
        assert!(after_half_life.discounted_exposure_secs > 0.0);

        let r_now = state.expected_read_rate_per_sec(Duration::ZERO, &priors);
        let r_later = state.expected_read_rate_per_sec(Duration::from_secs(4 * 24 * 3600), &priors);
        assert!(r_now > r_later, "rate must decrease after 4 idle days");
    }

    #[test]
    fn online_mom_prior_falls_back_on_small_sets_and_adapts_on_large_sets() {
        let defaults = ReadRatePriors::default();
        let small = ReadRatePriors::fit_online_mom([(1.0, 0.0, 3600.0)].into_iter());
        assert_eq!(small, defaults);

        // Overdispersed large sample: 40 contracts with mixed rates.
        let mut samples = Vec::new();
        for i in 0..40 {
            let c = if i % 4 == 0 { 20.0 } else { 0.0 };
            let t = if i % 5 == 0 { 10.0 } else { 1.0 };
            samples.push((c, t, 86_400.0));
        }
        let fitted = ReadRatePriors::fit_online_mom(samples.into_iter());
        assert!(fitted.client_alpha >= MIN_PRIOR_ALPHA && fitted.client_alpha <= MAX_PRIOR_ALPHA);
        assert!(
            fitted.client_beta_secs >= MIN_PRIOR_BETA_SECS
                && fitted.client_beta_secs <= MAX_PRIOR_BETA_SECS
        );
        assert!(fitted != defaults, "large sample must adapt priors online");
    }

    #[test]
    fn alt_retrievability_pav_is_monotone_and_tracks_prequential_skill() {
        let mut est = AltRetrievabilityEstimator::new();

        // Cold-start curve is monotone increasing in distance and sanitizes extremes.
        assert!(est.predict(0.002) < est.predict(0.45));
        assert!(est.loss_weight(0.002) > est.loss_weight(0.45));
        assert!(
            (MIN_ALT_RETRIEVABILITY_PROB..=MAX_ALT_RETRIEVABILITY_PROB)
                .contains(&cold_start_alt_retrievability(f64::NAN))
        );
        assert!(
            (MIN_ALT_RETRIEVABILITY_PROB..=MAX_ALT_RETRIEVABILITY_PROB)
                .contains(&cold_start_alt_retrievability(-1.0))
        );
        assert!(
            (MIN_ALT_RETRIEVABILITY_PROB..=MAX_ALT_RETRIEVABILITY_PROB)
                .contains(&cold_start_alt_retrievability(1.0))
        );

        // Warmup cutoff: first 23 samples stay on exact cold-start prior and
        // MUST NOT contaminate SkillTracker (`brier_skill()` stays `None`).
        for step in 0..(MIN_ALT_RETRIEVABILITY_SAMPLES - 1) {
            let (d, found) = if step % 2 == 0 {
                (0.003, false)
            } else {
                (0.45, true)
            };
            let outcome = if found {
                ForwardedGetOutcome::Found
            } else {
                ForwardedGetOutcome::NotFound
            };
            est.observe_unhosted(d, outcome);
        }
        assert_eq!(est.sample_count(), MIN_ALT_RETRIEVABILITY_SAMPLES - 1);
        assert_eq!(est.predict(0.003), cold_start_alt_retrievability(0.003));
        assert_eq!(
            est.brier_skill(),
            None,
            "cold-start warmup samples must not record into SkillTracker"
        );

        // Feed through 100 observations with true P_alt increasing with distance (0.05 near, 0.95 far).
        for step in (MIN_ALT_RETRIEVABILITY_SAMPLES - 1)..100u64 {
            let (d, found) = if step % 2 == 0 {
                (0.003, step % 20 == 0)
            } else {
                (0.45, step % 20 != 1)
            };
            let outcome = if found {
                ForwardedGetOutcome::Found
            } else {
                ForwardedGetOutcome::NotFound
            };
            est.observe_unhosted(d, outcome);
        }

        assert_eq!(est.sample_count(), 100);
        // Curve must remain monotone non-decreasing across the full [0, 0.5] domain.
        let mut prev = 0.0;
        for step in 0..=50 {
            let d = (step as f64) * 0.01;
            let p = est.predict(d);
            assert!(
                p >= prev - 1e-12,
                "P_alt({d}) = {p} dropped below previous {prev}"
            );
            assert!((MIN_ALT_RETRIEVABILITY_PROB..=MAX_ALT_RETRIEVABILITY_PROB).contains(&p));
            prev = p;
        }
        assert!(est.predict(0.003) < 0.35);
        assert!(est.predict(0.45) > 0.70);
        assert!(
            est.brier_skill().is_some_and(|s| s > 0.2),
            "prequential Brier skill should be strongly positive on separable data: {:?}",
            est.brier_skill()
        );
    }

    #[test]
    fn alt_retrievability_negative_skill_blends_toward_prior() {
        let mut est = AltRetrievabilityEstimator::new();
        // Warm up with strongly separated buckets: near=0.0, far=1.0.
        for i in 0..MIN_ALT_RETRIEVABILITY_SAMPLES {
            let (d, outcome) = if i % 2 == 0 {
                (0.003, ForwardedGetOutcome::NotFound)
            } else {
                (0.45, ForwardedGetOutcome::Found)
            };
            est.observe_unhosted(d, outcome);
        }
        // Now invert outcomes abruptly to drive prequential Brier skill < 0.
        for i in 0..30u64 {
            let (d, outcome) = if i % 2 == 0 {
                (0.003, ForwardedGetOutcome::Found)
            } else {
                (0.45, ForwardedGetOutcome::NotFound)
            };
            est.observe_unhosted(d, outcome);
        }
        assert!(
            est.brier_skill().is_some_and(|s| s < 0.0),
            "inverted regime must produce negative skill: {:?}",
            est.brier_skill()
        );
        let raw = est.predict_pav_raw(0.003).expect("curve present");
        let prior = cold_start_alt_retrievability(0.003);
        let expected_blend = (0.5 * prior + 0.5 * raw)
            .clamp(MIN_ALT_RETRIEVABILITY_PROB, MAX_ALT_RETRIEVABILITY_PROB);
        assert!(
            (est.predict(0.003) - expected_blend).abs() < 1e-12,
            "negative skill must blend 50/50 toward cold-start prior"
        );
    }

    #[test]
    fn read_rate_from_restored_and_mom_prior_boundaries() {
        // Restored state with 0 reads vs nonzero reads at age=0 and multi-day age.
        let r0 = ReadRateState::from_restored(0, Duration::from_secs(3600));
        assert_eq!(r0.discounted_client_reads, 0.0);
        assert!(r0.discounted_exposure_secs > 0.0);
        assert!(r0.discounted_exposure_secs <= READ_RATE_EFFECTIVE_HORIZON_SECS);

        let r_hot_fresh = ReadRateState::from_restored(4, Duration::ZERO);
        let r_hot_old = ReadRateState::from_restored(4, Duration::from_secs(4 * 24 * 3600));
        // Midpoint discount `decay.sqrt()` over 1 half-life yields `sqrt(0.5) ≈ 0.7071`.
        assert!(
            (r_hot_old.discounted_client_reads
                - r_hot_fresh.discounted_client_reads * 0.5_f64.sqrt())
            .abs()
                < 1e-9
        );

        // MoM prior boundaries: n = 15 returns exact defaults; n = 16 engages adaptation.
        let defaults = ReadRatePriors::default();
        let fifteen = (0..15).map(|i| ((i as f64) * 2.0, 0.0, 3600.0));
        assert_eq!(ReadRatePriors::fit_online_mom(fifteen), defaults);

        // All-zero reads and NaN/short-exposure entries fall back cleanly to defaults.
        let zeros = (0..30).map(|_| (0.0, 0.0, 3600.0));
        assert_eq!(ReadRatePriors::fit_online_mom(zeros), defaults);
        let garbage = (0..30).map(|_| (f64::NAN, -1.0, 0.5));
        assert_eq!(ReadRatePriors::fit_online_mom(garbage), defaults);

        // Underdispersed constant-rate sample stays finite and within bounds.
        let constant = (0..32).map(|_| (5.0, 5.0, 3600.0));
        let fitted_const = ReadRatePriors::fit_online_mom(constant);
        assert!(fitted_const.client_alpha.is_finite());
        assert!(fitted_const.client_beta_secs.is_finite());
    }

    #[test]
    fn fit_online_mom_preserves_mean_when_beta_clamped_to_max() {
        // Quiet cache: 512 contracts with very low read rate mu_hat = 2e-8/s and
        // zero overdispersion, so raw_alpha falls back to default_alpha (0.35)
        // and raw_alpha / mu_hat = 1.75e7s > MAX_PRIOR_BETA_SECS (2.592e6s).
        // Clamping raw_beta down to MAX_PRIOR_BETA_SECS without scaling raw_alpha
        // leaves raw_alpha / raw_beta = 1.35e-7/s (6.75x above mu_hat!).
        let exposure = 1_000_000.0;
        let samples = (0..512).map(|_| (0.0, 0.02, exposure));
        let fitted = ReadRatePriors::fit_online_mom(samples);
        let mu_hat = 0.02 / exposure; // 2e-8/s
        let defaults = ReadRatePriors::default();
        let default_transit_mu = defaults.transit_alpha / defaults.transit_beta_secs;
        let w = 512.0 / (512.0 + MOM_PRIOR_SHRINKAGE_CONTRACTS);
        let expected_shrunk_mu = (1.0 - w) * default_transit_mu + w * mu_hat;
        let actual_transit_mu = fitted.transit_alpha / fitted.transit_beta_secs;
        assert!(
            actual_transit_mu <= expected_shrunk_mu * 1.25,
            "clamping beta to MAX_PRIOR_BETA_SECS must not inflate transit cold rate: actual={actual_transit_mu:.3e}, expected<={:.3e}",
            expected_shrunk_mu * 1.25
        );
    }

    #[test]
    fn alt_retrievability_loss_weight_preserves_outer_locality_under_far_bucket_misses() {
        // Simulate gw2 empirical forwarded-GET distribution: rising P_alt in
        // buckets 0..4, then dropping in buckets 6..7 (d > 0.20), which pulls
        // monotone PAV into a flat plateau across [0.06, 0.50].
        let mut est = AltRetrievabilityEstimator::new();
        let bucket_rates = [
            (0.0025, 0.06),
            (0.0100, 0.09),
            (0.0225, 0.30),
            (0.0450, 0.40),
            (0.0800, 0.51),
            (0.1500, 0.51),
            (0.2750, 0.37),
            (0.4250, 0.10),
        ];
        for round in 0..80 {
            for &(d, rate) in &bucket_rates {
                let threshold = (rate * 100.0) as usize;
                let outcome = if (round * 17) % 100 < threshold {
                    ForwardedGetOutcome::Found
                } else {
                    ForwardedGetOutcome::NotFound
                };
                est.observe_unhosted(d, outcome);
            }
        }
        assert!(
            est.loss_weight(0.0025) > est.loss_weight(0.08),
            "inner loss_weight must exceed mid-ring loss_weight"
        );
        assert!(
            est.brier_skill().is_none_or(|s| s >= 0.0),
            "test fixture must keep non-negative skill so PAV curve is active: {:?}",
            est.brier_skill()
        );
        assert!(
            (est.loss_weight(0.03) - (1.0 - est.predict(0.03))).abs() < 1e-12,
            "d <= 0.06 must match 1 - predict(d) unchanged"
        );
        assert!(
            est.loss_weight(0.08) > est.loss_weight(0.28)
                && est.loss_weight(0.28) > est.loss_weight(0.45),
            "outer-ring misses must not flatten loss_weight across [0.06, 0.50]: lw(0.08)={:.4}, lw(0.28)={:.4}, lw(0.45)={:.4}",
            est.loss_weight(0.08),
            est.loss_weight(0.28),
            est.loss_weight(0.45),
        );
        assert!(
            est.loss_weight(0.45) > 0.40,
            "outer floor blend must preserve empirical demand signal instead of crushing far loss_weight: lw(0.45)={:.4}",
            est.loss_weight(0.45)
        );
    }

    #[test]
    fn fit_online_mom_does_not_inflate_cold_rate_under_hot_key_outliers() {
        // 8192 Tier-0 contracts at hour 12: 8176 quiet (0 post-admission reads)
        // and 16 hot outliers with 1024 transit reads in hour 1 (decayed ~920 at hour 12).
        // Clamping raw_beta up to MIN_PRIOR_BETA_SECS (24h) must NOT raise raw_alpha
        // above the heavy-tailed MoM shape, otherwise cold offers would beat 12h 1-read incumbents.
        let dt_11h = Duration::from_secs(11 * 3600);
        let dt_12h = Duration::from_secs(12 * 3600);
        let mut quiet = ReadRateState::new();
        quiet.observe(dt_12h, false, false);
        let mut hot = ReadRateState::new();
        for _ in 0..1024 {
            hot.observe(Duration::from_secs(3), false, true);
        }
        let hot = hot.decayed(dt_11h);

        let samples = (0..8176)
            .map(|_| (0.0, 0.0, quiet.discounted_exposure_secs))
            .chain((0..16).map(|_| {
                (
                    0.0,
                    hot.discounted_transit_reads,
                    hot.discounted_exposure_secs,
                )
            }));
        let fitted = ReadRatePriors::fit_online_mom(samples);
        assert!(
            fitted.transit_beta_secs >= MIN_PRIOR_BETA_SECS - 1e-6,
            "transit_beta_secs must respect 24h minimum floor: {}",
            fitted.transit_beta_secs
        );

        let cold_rate = ReadRateState::cold_start_rate_per_sec(&fitted);
        let mut incumbent = ReadRateState::new();
        incumbent.observe(Duration::ZERO, false, true);
        let incumbent_12h = incumbent.expected_read_rate_per_sec(dt_12h, &fitted);
        assert!(
            cold_rate < incumbent_12h,
            "hot-key outliers must not raise cold_rate ({cold_rate:.3e}) above 12h 1-read incumbent ({incumbent_12h:.3e}); priors={fitted:?}"
        );
    }
}
