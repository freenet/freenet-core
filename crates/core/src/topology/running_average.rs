use crate::topology::constants::{RATE_SAMPLE_MAX_SPAN, RATE_WINDOW};
use crate::topology::rate::Rate;
use std::collections::VecDeque;
use std::time::Duration;
use tokio::time::Instant;

/// Maximum silence between two samples that still counts as ONE continuous
/// run of activity for the cost-eviction sustained gate (#4861 / #4903 review
/// BLOCKER). A source reporting at least this often is treated as
/// continuously active, so [`RunningAverage::windowed_rate`]'s `activity_span`
/// keeps growing; a gap longer than this restarts the run (so two separated
/// bursts never sum into a false "sustained", and an old-first-sample source
/// followed by a fresh burst is not sustained). It is deliberately
/// buffer-CAPACITY-independent: the previous sustained signal (span of the
/// count-bounded sample buffer) INVERTED against high-frequency storms — a
/// buffer of `max_samples` at a fast cadence spans only a few tens of seconds
/// and could never reach `min_window / 2`, so the fastest (worst) storms were
/// permanently exempted from candidacy. ~min_window/5 for the 300 s cost
/// window; a genuinely-storming contract fans out far more often than once a
/// minute, so 60 s of cost-stream silence means the storm has paused.
pub(crate) const SUSTAINED_ACTIVITY_MAX_GAP: Duration = Duration::from_secs(60);

/// Above-floor sustained-run configuration for legacy `#4861` unit tests.
#[cfg(test)]
#[derive(Clone, Copy, Debug)]
struct CostSustainedConfig {
    /// Axis floor (units/sec). A run counts as "above floor" for as long as
    /// the true windowed rate stays at or above this.
    floor: f64,
    /// Window the above-floor rate is measured over at insert time. MUST be
    /// the same window the reader passes to [`RunningAverage::windowed_rate`]
    /// (`COST_RATE_MIN_WINDOW`) so the insert-time detection and the read-time
    /// rate agree on which samples are in scope.
    window: Duration,
}

/// Number of fixed-width buckets in [`TimeBucketWindow`] (60 x 5s = 300s).
const TIME_BUCKET_COUNT: usize = 60;
/// Width of each bucket in [`TimeBucketWindow`] (5 seconds).
const TIME_BUCKET_SECS: u64 = 5;

/// Fixed-width O(1)-insert sliding time-bucket accumulator (60 x 5s = 300s) for
/// contract cost-rate axes (#6636).
///
/// Unlike the 100-sample count-bounded `VecDeque`, this never drops samples
/// during dense or sustained high-cadence traffic, so:
/// - sustained sub-floor multi-contract traffic (e.g. 6 contracts x 5 msgs/s)
///   reads its exact rate without count truncation;
/// - both cold bursts and trickle-then-burst workloads read exact volume over
///   `>= min_window / 2` with zero 150x burst amplification;
/// - inserts are O(1) with no per-insert O(100) buffer scan.
#[derive(Clone, Debug)]
struct TimeBucketWindow {
    anchor: Option<Instant>,
    head_slot: u64,
    buckets: [f64; TIME_BUCKET_COUNT],
}

impl TimeBucketWindow {
    fn new() -> Self {
        Self {
            anchor: None,
            head_slot: 0,
            buckets: [0.0; TIME_BUCKET_COUNT],
        }
    }

    fn slot_for(&self, anchor: Instant, t: Instant) -> u64 {
        t.saturating_duration_since(anchor).as_secs() / TIME_BUCKET_SECS
    }

    fn advance_to(&mut self, slot: u64) {
        if slot <= self.head_slot {
            return;
        }
        let delta = slot - self.head_slot;
        if delta >= TIME_BUCKET_COUNT as u64 {
            self.buckets = [0.0; TIME_BUCKET_COUNT];
        } else {
            for s in (self.head_slot + 1)..=slot {
                self.buckets[(s as usize) % TIME_BUCKET_COUNT] = 0.0;
            }
        }
        self.head_slot = slot;
    }

    fn record(&mut self, now: Instant, value: f64) {
        if !value.is_finite() || value <= 0.0 {
            return;
        }
        let anchor = *self.anchor.get_or_insert(now);
        if now < anchor {
            return;
        }
        let slot = self.slot_for(anchor, now);
        self.advance_to(slot);
        // Only record samples within the current ring horizon.
        if self.head_slot.saturating_sub(slot) < TIME_BUCKET_COUNT as u64 {
            self.buckets[(slot as usize) % TIME_BUCKET_COUNT] += value;
        }
    }

    fn sum_within(&self, now: Instant, window: Duration) -> f64 {
        let Some(anchor) = self.anchor else {
            return 0.0;
        };
        if now < anchor {
            return 0.0;
        }
        let now_slot = self.slot_for(anchor, now);
        let window_slots =
            (window.as_secs().div_ceil(TIME_BUCKET_SECS)).clamp(1, TIME_BUCKET_COUNT as u64);
        let oldest_slot = now_slot.saturating_sub(window_slots - 1);
        if self.head_slot < oldest_slot {
            return 0.0;
        }
        let ring_oldest = self
            .head_slot
            .saturating_sub((TIME_BUCKET_COUNT - 1) as u64);
        let start = oldest_slot.max(ring_oldest);
        let end = self.head_slot.min(now_slot);
        let mut sum = 0.0;
        for s in start..=end {
            sum += self.buckets[(s as usize) % TIME_BUCKET_COUNT];
        }
        sum
    }
}

#[derive(Clone, Debug)]
pub(crate) struct RunningAverage {
    max_samples: usize,
    samples: VecDeque<(Instant, f64)>,
    total_sample_count: usize,
    /// Start of the current continuous run of SAMPLING activity (gap-reset on
    /// a silence longer than [`SUSTAINED_ACTIVITY_MAX_GAP`]).
    activity_start: Option<Instant>,
    /// Fixed-width sliding time-bucket accumulator populated for contract cost
    /// axes so unified cost-rate reads have zero count truncation and zero
    /// burst amplification (#6636).
    time_buckets: Option<Box<TimeBucketWindow>>,
    /// Above-floor sustained-run config for legacy `#4861` unit tests.
    #[cfg(test)]
    cost_sustained: Option<CostSustainedConfig>,
    /// Start of the current continuous ABOVE-FLOOR run (used in legacy tests).
    #[cfg(test)]
    above_floor_start: Option<Instant>,
}

impl RunningAverage {
    pub fn new(max_samples: usize) -> Self {
        RunningAverage {
            max_samples,
            samples: VecDeque::with_capacity(max_samples),
            total_sample_count: 0,
            activity_start: None,
            time_buckets: None,
            #[cfg(test)]
            cost_sustained: None,
            #[cfg(test)]
            above_floor_start: None,
        }
    }

    /// Construct a `RunningAverage` configured for a contract cost axis with
    /// an O(1) fixed-width [`TimeBucketWindow`] accumulator (#6636).
    pub(crate) fn new_cost_sustained(
        max_samples: usize,
        #[allow(unused_variables)] floor: f64,
        #[allow(unused_variables)] window: Duration,
    ) -> Self {
        RunningAverage {
            time_buckets: Some(Box::new(TimeBucketWindow::new())),
            #[cfg(test)]
            cost_sustained: Some(CostSustainedConfig { floor, window }),
            ..Self::new(max_samples)
        }
    }

    pub(crate) fn insert_with_time(&mut self, now: Instant, value: f64) {
        // Continuous-activity tracking for the cost-eviction sustained gate
        // (#4861): a gap longer than SUSTAINED_ACTIVITY_MAX_GAP since the last
        // sample (or the very first sample) starts a fresh run. This is
        // computed from the last sample time BEFORE the push below, and is
        // independent of the count-bounded buffer, so a fast storm whose old
        // samples are evicted still remembers when its run began.
        let gap_restart = match self.samples.back() {
            Some((last_sample_time, _)) => {
                debug_assert!(now >= *last_sample_time);
                now.saturating_duration_since(*last_sample_time) > SUSTAINED_ACTIVITY_MAX_GAP
            }
            None => true,
        };
        if gap_restart || self.activity_start.is_none() {
            self.activity_start = Some(now);
        }

        self.total_sample_count += 1;
        if self.samples.len() >= self.max_samples {
            self.samples.pop_front();
        }
        self.samples.push_back((now, value));

        if let Some(buckets) = self.time_buckets.as_mut() {
            buckets.record(now, value);
        }

        // Legacy `#4861` per-insert above-floor scan is only needed by unit tests;
        // production uses the O(1) `TimeBucketWindow` above (#6636).
        #[cfg(test)]
        if let Some(cfg) = self.cost_sustained {
            // Same gap-reset as `activity_start`: a >SUSTAINED_ACTIVITY_MAX_GAP
            // silence breaks the run, so a dense burst after a long quiet
            // cannot inherit an earlier above-floor run. (`gap_restart` was
            // computed from the last sample time BEFORE the push above.)
            if gap_restart {
                self.above_floor_start = None;
            }
            // True (undiluted) windowed rate at `now`: the in-window sum over
            // its ACTUAL span. Deliberately NOT diluted by `window` the way
            // `windowed_rate`'s MAGNITUDE reading is: that dilution exists to
            // stop a lone burst from reading a huge instantaneous rate, but the
            // boolean above-floor RUN already rejects lone bursts by run LENGTH
            // (a single dense burst's run is only its own few seconds). Diluting
            // here would instead impose a spurious warm-up — a genuine fast
            // storm reads below floor until ~half the buffer fills — that
            // shortens its sustained run below the bar and stops it nominating
            // (regressing the fast-storm guarantee). The true delivery rate is
            // the correct "is this source above the floor" signal; the run
            // length is the correct "is it sustained" signal.
            let above_floor = self
                .windowed_scan(now, cfg.window)
                .map(|scan| {
                    let span = now
                        .saturating_duration_since(scan.oldest)
                        .max(Duration::from_secs(1));
                    Rate::new(scan.recent_sum, span).per_second() >= cfg.floor
                })
                .unwrap_or(false);
            if above_floor {
                // Open the run at the first above-floor sample; keep the
                // earlier start once the run is already open.
                self.above_floor_start.get_or_insert(now);
            } else {
                self.above_floor_start = None;
            }
        }
    }

    /// Mean rate over the last [`RATE_WINDOW`], or since the oldest retained
    /// sample if that is more recent: zero for a source that was silent all that
    /// time, `None` only for one that never reported.
    ///
    /// A sample stands for the time from its timestamp to the next sample, at
    /// most [`RATE_SAMPLE_MAX_SPAN`]. One that began before the window counts
    /// for the part of that time inside it, so a steady load reads the same
    /// wherever the window's edge falls between two samples.
    pub(crate) fn get_rate_at_time(&self, now: Instant) -> Option<Rate> {
        const MINIMUM_TIME_WINDOW: Duration = Duration::from_secs(1);
        let (oldest, _) = self.samples.front()?;
        let mut sum = 0.0;
        let mut samples = self.samples.iter().peekable();
        while let Some((at, value)) = samples.next() {
            let before_window = now
                .saturating_duration_since(*at)
                .saturating_sub(RATE_WINDOW);
            let share = if before_window.is_zero() {
                1.0
            } else {
                let span = samples.peek().map_or(RATE_SAMPLE_MAX_SPAN, |(next, _)| {
                    next.saturating_duration_since(*at)
                        .min(RATE_SAMPLE_MAX_SPAN)
                });
                if before_window >= span {
                    continue;
                }
                1.0 - before_window.as_secs_f64() / span.as_secs_f64()
            };
            sum += value * share;
        }
        let divisor = now
            .saturating_duration_since(*oldest)
            .clamp(MINIMUM_TIME_WINDOW, RATE_WINDOW);
        Some(Rate::new(sum, divisor))
    }

    /// Cost-axis rate read for the cost-pressure eviction trigger
    /// (cost-aware eviction, #4861). Differs from [`Self::get_rate_at_time`]
    /// in three load-bearing ways:
    ///
    /// 1. **Only samples within the last `min_window` participate**, a window
    ///    the caller chooses (the time-bound, review Fix 3). The sample buffer
    ///    is COUNT-bounded, so without this a source that stormed and then went
    ///    quiet would keep reading its stale high rate for as long as the
    ///    buffer happened to retain the old samples — feeding both the eviction
    ///    candidacy and the node-total denominator minutes after the activity
    ///    stopped. The cost rate is defined as "attributed work within the last
    ///    `min_window`", so a quiet source decays: partially at first (stale
    ///    samples drop out of the sum), and to `None` once every retained
    ///    sample is older than `min_window`.
    /// 2. **Sparse samples are diluted by `min_window`** instead of the
    ///    1-second clamp: a single large sample reported moments before the
    ///    read would otherwise produce an enormous instantaneous rate
    ///    (`value / 1s`), making a lone broadcast look like a sustained
    ///    storm to an EVICTION decision.
    /// 3. **A fully-recent saturated buffer divides by its ACTUAL span**,
    ///    not the minimum window: the ring buffer keeps at most
    ///    `max_samples` samples, so a sustained high-frequency storm's
    ///    retained samples may span only a few tens of seconds — dividing
    ///    that sum by `min_window` would cap the representable rate at
    ///    `max_samples × avg_value / min_window`, silently under-reading the
    ///    exact storm profile the trigger exists to catch (a full buffer
    ///    whose EVERY sample is recent proves the activity filled the whole
    ///    retained span, so its sum/span is the true rate — no dilution
    ///    needed). If any retained sample was excluded by the time-bound,
    ///    the remaining recent subset no longer proves saturation density
    ///    and the diluted (`min_window`) divisor applies. Burst protection
    ///    for the saturated case comes from [`WindowedRate::activity_span`]:
    ///    the caller requires a sustained continuous run before acting.
    pub(crate) fn windowed_rate(&self, now: Instant, min_window: Duration) -> Option<WindowedRate> {
        let scan = self.windowed_scan(now, min_window)?;
        let since_oldest = now.saturating_duration_since(scan.oldest);
        // "Saturated" (true-rate) reading requires the full buffer AND no
        // time-excluded sample: only then does the buffer prove continuous
        // activity across its span (see [`WindowScan`] and rustdoc point 3).
        let divisor = if scan.saturated {
            since_oldest.max(Duration::from_secs(1))
        } else {
            since_oldest.max(min_window).max(Duration::from_secs(1))
        };
        // Sustained-activity signal. For a COST-configured average this is the
        // ABOVE-FLOOR run (`above_floor_start`, tracked at insert time): the
        // run counts only while the true windowed rate stays >= the axis
        // floor, so a below-floor keep-alive trickle that merely keeps SAMPLING
        // continuous is NOT sustained (#4861 Codex round-3). For every other
        // average it is the sample-continuity run (`activity_start`, #4903
        // review BLOCKER), unchanged: the length of the current continuous
        // run, buffer-CAPACITY-independent so a fast storm whose count-bounded
        // buffer spans only tens of seconds is still recognized as sustained.
        // A single burst (short run) can't reach the caller's `min_window / 2`
        // bar, and a >SUSTAINED_ACTIVITY_MAX_GAP silence restarts the run.
        //
        // A run only counts as CURRENT if the newest sample is itself recent
        // (within SUSTAINED_ACTIVITY_MAX_GAP of `now`): a source that stormed
        // and then fell silent is no longer sustained, so it drops out of
        // candidacy after one gap of silence (well before its samples fully
        // age out of `min_window` and its rate decays to zero), rather than
        // lingering as a candidate on the strength of a run that has ended.
        #[cfg(test)]
        let run_start = if self.cost_sustained.is_some() {
            self.above_floor_start
        } else {
            self.activity_start
        };
        #[cfg(not(test))]
        let run_start = self.activity_start;
        let currently_active =
            now.saturating_duration_since(scan.newest) <= SUSTAINED_ACTIVITY_MAX_GAP;
        let activity_span = match run_start {
            Some(start) if currently_active => scan.newest.saturating_duration_since(start),
            _ => Duration::ZERO,
        };
        Some(WindowedRate {
            rate: Rate::new(scan.recent_sum, divisor),
            recent_sum: scan.recent_sum,
            activity_span,
        })
    }

    /// Exact count-truncation-free windowed rate for the unified hosting solver
    /// (#6636).
    ///
    /// Uses [`TimeBucketWindow`] (60 x 5s = 300s) when enabled, dividing the
    /// exact volume within `[max(anchor, now - min_window), now]` by the
    /// matching elapsed span `now.saturating_duration_since(anchor).min(min_window)`
    /// once a continuous sampling run has lasted at least `min_window / 2`, and
    /// by `min_window` otherwise. This prevents burst amplification (cold bursts
    /// and trickle-then-burst alike), sub-floor count truncation, and
    /// post-gap denominator skew.
    pub(crate) fn time_bucketed_rate(&self, now: Instant, min_window: Duration) -> f64 {
        let Some(buckets) = self.time_buckets.as_ref() else {
            return self
                .windowed_rate(now, min_window)
                .map(|w| w.recent_sum / min_window.as_secs_f64().max(1.0))
                .unwrap_or(0.0);
        };
        let bucket_horizon = Duration::from_secs(TIME_BUCKET_COUNT as u64 * TIME_BUCKET_SECS);
        let effective_window =
            min_window.clamp(Duration::from_secs(TIME_BUCKET_SECS), bucket_horizon);
        let sum = buckets.sum_within(now, effective_window);
        if !sum.is_finite() || sum <= 0.0 {
            return 0.0;
        }
        let newest = self.samples.back().map(|(t, _)| *t);
        let currently_active =
            newest.is_some_and(|t| now.saturating_duration_since(t) <= SUSTAINED_ACTIVITY_MAX_GAP);
        let active_span = match (self.activity_start, newest) {
            (Some(start), Some(newest)) if currently_active => {
                newest.saturating_duration_since(start)
            }
            _ => Duration::ZERO,
        };
        let half_window = effective_window / 2;
        let divisor_secs = if active_span >= half_window {
            let elapsed_since_anchor = buckets
                .anchor
                .map(|anchor| now.saturating_duration_since(anchor))
                .unwrap_or(effective_window);
            elapsed_since_anchor
                .min(effective_window)
                .max(half_window)
                .as_secs_f64()
                .max(1.0)
        } else {
            effective_window.as_secs_f64().max(1.0)
        };
        sum / divisor_secs
    }

    /// Shared count-and-time-bounded scan behind BOTH the read-time
    /// [`Self::windowed_rate`] and the insert-time above-floor check. Sums the
    /// samples within `window` of `now`, reporting the recent span endpoints
    /// and whether the retained buffer is SATURATED (full AND no sample was
    /// excluded by the time-bound — only then does it prove continuous activity
    /// across its span; see `windowed_rate` rustdoc point 3). Returns `None`
    /// when no sample lies within the window. Extracted so the two callers
    /// cannot diverge on the time-bound / saturation determination — the
    /// divisor POLICY differs by purpose (see the insert-time comment) but the
    /// scan is identical (#4861 Codex round-3).
    fn windowed_scan(&self, now: Instant, window: Duration) -> Option<WindowScan> {
        // Samples are appended in time order, so scanning the whole (small,
        // count-bounded) buffer is cheap and needs no index math.
        let mut recent_sum = 0.0_f64;
        let mut oldest_recent: Option<Instant> = None;
        let mut newest_recent: Option<Instant> = None;
        let mut excluded_any = false;
        for (at, value) in &self.samples {
            if now.saturating_duration_since(*at) > window {
                excluded_any = true;
                continue;
            }
            if oldest_recent.is_none() {
                oldest_recent = Some(*at);
            }
            newest_recent = Some(*at);
            recent_sum += value;
        }
        // Every retained sample is stale (or the buffer is empty): the source
        // has done no attributable work within the window.
        let oldest = oldest_recent?;
        let newest = newest_recent.expect("newest set whenever oldest is");
        Some(WindowScan {
            recent_sum,
            oldest,
            newest,
            saturated: self.samples.len() >= self.max_samples && !excluded_any,
        })
    }
}

/// In-window scan ingredients shared by [`RunningAverage::windowed_rate`] and
/// the insert-time above-floor check (#4861 Codex round-3).
struct WindowScan {
    /// Sum of the sample values within the window.
    recent_sum: f64,
    /// Oldest in-window sample time.
    oldest: Instant,
    /// Newest in-window sample time.
    newest: Instant,
    /// The buffer is full AND no retained sample was excluded by the
    /// time-bound (so its `sum / span` is the true rate).
    saturated: bool,
}

/// Result of [`RunningAverage::windowed_rate`]: the min-window-aware rate
/// plus the length of the current continuous activity run (the
/// sustained-pressure input for the cost-eviction trigger, #4861).
pub(crate) struct WindowedRate {
    #[cfg_attr(not(test), allow(dead_code))]
    pub rate: Rate,
    pub recent_sum: f64,
    #[cfg_attr(not(test), allow(dead_code))]
    pub activity_span: Duration,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_insert() {
        let max_samples = 3;
        let mut running_avg = RunningAverage::new(max_samples);
        let now = Instant::now();
        let sum = |avg: &RunningAverage| avg.samples.iter().map(|(_, v)| v).sum::<f64>();

        running_avg.insert_with_time(now, 2.0);
        assert_eq!(running_avg.samples.len(), 1);
        assert_eq!(sum(&running_avg), 2.0);

        running_avg.insert_with_time(now + Duration::from_secs(1), 4.0);
        assert_eq!(running_avg.samples.len(), 2);
        assert_eq!(sum(&running_avg), 6.0);

        running_avg.insert_with_time(now + Duration::from_secs(2), 6.0);
        assert_eq!(running_avg.samples.len(), 3);
        assert_eq!(sum(&running_avg), 12.0);

        // Test that the oldest value is removed when max_samples is exceeded
        running_avg.insert_with_time(now + Duration::from_secs(3), 8.0);
        assert_eq!(running_avg.samples.len(), 3);
        assert_eq!(sum(&running_avg), 18.0);
    }

    /// Direct coverage for the cost-axis read (`windowed_rate`, #4861):
    /// empty buffer, single-sample dilution, saturated true-rate,
    /// unsaturated dilution, the continuity-tracked `activity_span` sustained
    /// signal (#4903 review BLOCKER), and the review-Fix-3 time-bound.
    mod windowed_rate {
        use super::*;

        const MIN_WINDOW: Duration = Duration::from_secs(300);

        #[test]
        fn empty_buffer_returns_none() {
            let avg = RunningAverage::new(3);
            assert!(avg.windowed_rate(Instant::now(), MIN_WINDOW).is_none());
        }

        /// A lone sample moments before the read is diluted over the whole
        /// `min_window` (never `value / ~1s`), and its activity span is zero
        /// — a burst can neither read high nor look sustained.
        #[test]
        fn single_sample_is_diluted_by_min_window() {
            let mut avg = RunningAverage::new(100);
            let now = Instant::now();
            avg.insert_with_time(now - Duration::from_secs(1), 3_000.0);
            let windowed = avg.windowed_rate(now, MIN_WINDOW).unwrap();
            assert!((windowed.rate.per_second() - 3_000.0 / 300.0).abs() < 1e-9);
            assert_eq!(windowed.activity_span, Duration::ZERO);
        }

        /// A saturated buffer whose every sample is recent reads its TRUE
        /// rate over `now − oldest_retained` — the count-truncation fix that
        /// makes the #4861 storm profile representable. The `activity_span`
        /// spans the whole continuous run (from the FIRST sample, which the
        /// count-bounded buffer has since evicted), not just the retained
        /// samples — the BLOCKER fix.
        #[test]
        fn saturated_recent_buffer_divides_by_actual_span() {
            let mut avg = RunningAverage::new(3);
            let t0 = Instant::now();
            for i in 0..5u64 {
                avg.insert_with_time(t0 + Duration::from_secs(10 * i), 100.0);
            }
            // Retained samples: t0+20/+30/+40; read 10s after the last. Rate
            // divides by the retained span (30s); activity_span covers the
            // whole run from t0 (the evicted first sample) to the newest (40s).
            let now = t0 + Duration::from_secs(50);
            let windowed = avg.windowed_rate(now, MIN_WINDOW).unwrap();
            assert!((windowed.rate.per_second() - 300.0 / 30.0).abs() < 1e-9);
            assert_eq!(windowed.activity_span, Duration::from_secs(40));
        }

        /// An unsaturated buffer is diluted by `min_window` even when its
        /// samples span less: sparse reporting cannot read a high rate. Two
        /// samples 60s apart are one continuous run (gap ≤ the max gap), so
        /// the activity span is the full 60s.
        #[test]
        fn unsaturated_buffer_is_diluted_by_min_window() {
            let mut avg = RunningAverage::new(100);
            let t0 = Instant::now();
            avg.insert_with_time(t0, 600.0);
            avg.insert_with_time(t0 + Duration::from_secs(60), 600.0);
            let now = t0 + Duration::from_secs(70);
            let windowed = avg.windowed_rate(now, MIN_WINDOW).unwrap();
            assert!((windowed.rate.per_second() - 1_200.0 / 300.0).abs() < 1e-9);
            assert_eq!(windowed.activity_span, Duration::from_secs(60));
        }

        /// The sustained signal is the length of the CURRENT continuous run,
        /// not the lifetime span (#4903 review BLOCKER + Fix 2): an old
        /// first-ever sample followed by a fresh burst yields a SMALL activity
        /// span, because the >`SUSTAINED_ACTIVITY_MAX_GAP` silence restarts
        /// the run at the burst.
        #[test]
        fn old_first_sample_then_burst_has_small_activity_span() {
            let mut avg = RunningAverage::new(100);
            let t0 = Instant::now();
            // First-ever sample, 10 minutes before the read.
            avg.insert_with_time(t0, 1.0);
            // A 60-second buffer-saturating flurry just before the read
            // (120 samples: the old sample is pushed out of the buffer).
            let burst_start = t0 + Duration::from_secs(540);
            for i in 0..120u64 {
                avg.insert_with_time(burst_start + Duration::from_millis(500 * i), 58.0);
            }
            let now = t0 + Duration::from_secs(601);
            let windowed = avg.windowed_rate(now, MIN_WINDOW).unwrap();
            assert!(
                windowed.activity_span < Duration::from_secs(60),
                "a 60s flurry after a long silence must not look sustained: span {:?}",
                windowed.activity_span
            );
        }

        /// Same shape but the burst does NOT saturate the buffer, so the old
        /// sample is still RETAINED — the continuity gap-reset must still
        /// restart the run at the burst (activity span small), and the
        /// time-bound (review Fix 3) excludes the stale sample from the SUM.
        #[test]
        fn old_retained_sample_does_not_stretch_activity_span() {
            let mut avg = RunningAverage::new(100);
            let t0 = Instant::now();
            avg.insert_with_time(t0, 1.0);
            let burst_start = t0 + Duration::from_secs(560);
            for i in 0..40u64 {
                avg.insert_with_time(burst_start + Duration::from_secs(i), 58.0);
            }
            let now = t0 + Duration::from_secs(601);
            let windowed = avg.windowed_rate(now, MIN_WINDOW).unwrap();
            assert!(
                windowed.activity_span < Duration::from_secs(60),
                "the stale first sample must not stretch the run: {:?}",
                windowed.activity_span
            );
            // The stale sample is also excluded from the SUM.
            assert!((windowed.rate.per_second() - (40.0 * 58.0) / 300.0).abs() < 1e-9);
        }

        /// The BLOCKER regression: a high-frequency storm — whose
        /// count-bounded buffer spans only a few tens of seconds, far under
        /// `min_window / 2` — is nonetheless SUSTAINED, because `activity_span`
        /// tracks the continuous run (from `activity_start`), not the buffer
        /// span. Before the fix this storm read a tiny "retained span" and was
        /// permanently exempt from candidacy.
        #[test]
        fn fast_storm_activity_span_reaches_sustained_bar() {
            let mut avg = RunningAverage::new(100);
            let t0 = Instant::now();
            // 0.5s cadence for 200s continuous: the 100-sample buffer spans
            // only ~50s (< min_window/2 = 150s), but the run is 200s.
            for i in 0..400u64 {
                avg.insert_with_time(t0 + Duration::from_millis(500 * i), 58.0);
            }
            let last = t0 + Duration::from_millis(500 * 399);
            let windowed = avg
                .windowed_rate(last + Duration::from_secs(1), MIN_WINDOW)
                .unwrap();
            assert!(
                windowed.activity_span >= MIN_WINDOW / 2,
                "a continuous fast storm must be sustained regardless of buffer \
                 span: activity_span {:?}",
                windowed.activity_span
            );
        }

        /// A source that stormed and then fell silent drops out of the
        /// sustained signal after one `SUSTAINED_ACTIVITY_MAX_GAP` of silence
        /// (activity_span → 0), well before its samples age out — so it stops
        /// being a candidate promptly even while its rate is still decaying.
        #[test]
        fn silent_source_activity_span_collapses_after_gap() {
            let mut avg = RunningAverage::new(100);
            let t0 = Instant::now();
            for i in 0..150u64 {
                avg.insert_with_time(t0 + Duration::from_millis(1600 * i), 58.0);
            }
            let storm_end = t0 + Duration::from_millis(1600 * 149);
            // Live: sustained.
            let live = avg
                .windowed_rate(storm_end + Duration::from_secs(1), MIN_WINDOW)
                .unwrap();
            assert!(live.activity_span >= MIN_WINDOW / 2);
            // After a gap longer than the max gap but within min_window: the
            // rate is still positive but the run is no longer current.
            let stale = avg
                .windowed_rate(
                    storm_end + SUSTAINED_ACTIVITY_MAX_GAP + Duration::from_secs(1),
                    MIN_WINDOW,
                )
                .unwrap();
            assert!(stale.rate.per_second() > 0.0);
            assert_eq!(
                stale.activity_span,
                Duration::ZERO,
                "a source silent longer than the max gap is not currently sustained"
            );
        }

        /// The time-bound (review Fix 3): a source that stops reporting
        /// decays — stale samples drop out of the sum, and once EVERY
        /// retained sample is older than `min_window` the read is `None` —
        /// instead of holding its stale storm rate for as long as the
        /// count-bounded buffer retains the samples.
        #[test]
        fn quiet_source_decays_to_none_within_min_window() {
            let mut avg = RunningAverage::new(100);
            let t0 = Instant::now();
            // A saturating storm: 150 samples at 1.6s cadence (~158s span).
            for i in 0..150u64 {
                avg.insert_with_time(t0 + Duration::from_millis(1600 * i), 58.0);
            }
            let storm_end = t0 + Duration::from_millis(1600 * 149);

            // Read DURING the storm: the true rate (all samples recent).
            let live = avg
                .windowed_rate(storm_end + Duration::from_secs(1), MIN_WINDOW)
                .unwrap();
            assert!(
                live.rate.per_second() > 30.0,
                "an active storm must read its true rate, got {}",
                live.rate.per_second()
            );

            // 180s of silence: the oldest samples have aged past the
            // window, so the sum shrinks AND the diluted divisor applies —
            // the rate must have decayed well below the live reading.
            let partly_stale = avg
                .windowed_rate(storm_end + Duration::from_secs(180), MIN_WINDOW)
                .unwrap();
            assert!(
                partly_stale.rate.per_second() < live.rate.per_second() / 2.0,
                "a quiet source must decay, got {}",
                partly_stale.rate.per_second()
            );

            // Once every sample is stale, the source reads None.
            assert!(
                avg.windowed_rate(storm_end + MIN_WINDOW + Duration::from_secs(1), MIN_WINDOW)
                    .is_none(),
                "a source quiet for a full min_window must read None"
            );
        }

        // --- above-floor sustained-run tracking (#4861 Codex round-3) ---
        // These use the cost-configured constructor; the tests above use the
        // plain `new` (non-cost) path, which keeps the `activity_start`
        // sample-continuity signal unchanged.

        const FLOOR: f64 = 10.0;

        /// A below-floor keep-alive trickle (0.1/sample every 30s — under the
        /// 60s gap so SAMPLING stays continuous) followed by ONE dense burst is
        /// NOT sustained above-floor: the above-floor run opens only mid-burst
        /// and spans a few seconds, far under `min_window / 2`. This is the
        /// Codex round-3 scenario: `activity_start` alone (sampling continuity)
        /// would report ~180s here.
        #[test]
        fn cost_trickle_then_single_burst_run_is_short() {
            let mut avg = RunningAverage::new_cost_sustained(100, FLOOR, MIN_WINDOW);
            let t0 = Instant::now();
            let mut t = Duration::ZERO;
            while t <= Duration::from_secs(180) {
                avg.insert_with_time(t0 + t, 0.1);
                t += Duration::from_secs(30);
            }
            let burst_start = t0 + Duration::from_secs(181);
            for i in 0..120u64 {
                avg.insert_with_time(burst_start + Duration::from_millis(25 * i), 58.0);
            }
            let now = burst_start + Duration::from_secs(4);
            let windowed = avg.windowed_rate(now, MIN_WINDOW).unwrap();
            assert!(
                windowed.activity_span < MIN_WINDOW / 2,
                "a below-floor trickle then one burst is not sustained \
                 above-floor: span {:?}",
                windowed.activity_span
            );
        }

        /// The counterpart: the SAME dense cadence sustained ABOVE the floor for
        /// longer than `min_window / 2` IS sustained. At 1.4s cadence (58/sample
        /// ≈ 41/s, above the floor) the run reaches the bar over its FULL length
        /// — the above-floor detection uses the true delivery rate, so there is
        /// no diluted warm-up (the naive "reuse windowed_rate's diluted divisor"
        /// approach reads below floor for ~71s and would push this 200s run's
        /// sustained span below the 150s bar).
        #[test]
        fn cost_sustained_above_floor_reaches_bar_without_warmup_penalty() {
            let mut avg = RunningAverage::new_cost_sustained(100, FLOOR, MIN_WINDOW);
            let t0 = Instant::now();
            // i in 0..143 at 1.4s cadence → last sample at 142 × 1.4 = 198.8s.
            let n = 143u64;
            for i in 0..n {
                avg.insert_with_time(t0 + Duration::from_millis(1400 * i), 58.0);
            }
            let last = t0 + Duration::from_millis(1400 * (n - 1));
            let windowed = avg
                .windowed_rate(last + Duration::from_secs(1), MIN_WINDOW)
                .unwrap();
            assert!(
                windowed.activity_span >= MIN_WINDOW / 2,
                "a 1.4s-cadence above-floor storm must be sustained over its \
                 full run (no warm-up penalty): span {:?}",
                windowed.activity_span
            );
        }

        /// A source SAMPLING continuously (every 5s, never a gap) but whose true
        /// rate stays below the floor (1.0 per 5s = 0.2/s ≪ 10/s) never opens
        /// the above-floor run, so it is never sustained no matter how long it
        /// runs — cost-sustainedness is above-FLOOR cost, not mere sampling.
        #[test]
        fn cost_continuous_below_floor_source_never_sustained() {
            let mut avg = RunningAverage::new_cost_sustained(100, FLOOR, MIN_WINDOW);
            let t0 = Instant::now();
            let mut t = Duration::ZERO;
            while t <= Duration::from_secs(400) {
                avg.insert_with_time(t0 + t, 1.0);
                t += Duration::from_secs(5);
            }
            let now = t0 + Duration::from_secs(401);
            let windowed = avg.windowed_rate(now, MIN_WINDOW).unwrap();
            assert_eq!(
                windowed.activity_span,
                Duration::ZERO,
                "a continuously-sampling but below-floor source is never \
                 sustained above-floor"
            );
        }

        /// The gap-reset applies to the above-floor run too: a sustained
        /// above-floor storm, then a >`SUSTAINED_ACTIVITY_MAX_GAP` silence, then
        /// a short fresh storm — the run restarts at the second storm, so its
        /// span is only its own length (preserving the round-2 gap-reset).
        #[test]
        fn cost_gap_reset_restarts_above_floor_run() {
            let mut avg = RunningAverage::new_cost_sustained(100, FLOOR, MIN_WINDOW);
            let t0 = Instant::now();
            let mut t = Duration::ZERO;
            while t <= Duration::from_secs(200) {
                avg.insert_with_time(t0 + t, 58.0);
                t += Duration::from_millis(1600);
            }
            let resume = t0 + Duration::from_secs(200) + Duration::from_secs(90);
            let mut t2 = Duration::ZERO;
            while t2 <= Duration::from_secs(30) {
                avg.insert_with_time(resume + t2, 58.0);
                t2 += Duration::from_millis(1600);
            }
            let now = resume + Duration::from_secs(31);
            let windowed = avg.windowed_rate(now, MIN_WINDOW).unwrap();
            assert!(
                windowed.activity_span < MIN_WINDOW / 2,
                "the >max-gap silence restarts the above-floor run at the second \
                 storm: span {:?}",
                windowed.activity_span
            );
        }
    }

    #[test]
    fn test_per_second_measurement() {
        let max_samples = 3;
        let mut running_avg = RunningAverage::new(max_samples);
        let now = Instant::now();

        // Test with no samples
        assert!(running_avg.get_rate_at_time(now).is_none());

        // Test with one sample
        running_avg.insert_with_time(now, 2.0);
        assert_eq!(
            running_avg
                .get_rate_at_time(now + Duration::from_secs(1))
                .unwrap()
                .per_second(),
            2.0
        );

        // Test with multiple samples
        running_avg.insert_with_time(now + Duration::from_secs(1), 4.0);
        running_avg.insert_with_time(now + Duration::from_secs(2), 6.0);
        assert_eq!(
            running_avg
                .get_rate_at_time(now + Duration::from_secs(3))
                .unwrap()
                .per_second(),
            4.0
        );

        // Test with max_samples exceeded
        running_avg.insert_with_time(now + Duration::from_secs(3), 8.0);
        assert_eq!(
            running_avg
                .get_rate_at_time(now + Duration::from_secs(4))
                .unwrap()
                .per_second(),
            6.0
        );
    }

    /// A steady load must read the same wherever the window's edge falls, for
    /// both tick lengths of the maintenance loop and with late ticks.
    #[test]
    fn steady_rate_does_not_depend_on_sample_timing() {
        for tick_ms in [5_000, 59_900, 60_000, 60_100, 61_000] {
            let tick = Duration::from_millis(tick_ms);
            let mut avg = RunningAverage::new(100);
            let mut at = Instant::now();
            for n in 1..=300 {
                avg.insert_with_time(at, 1_000.0 * tick.as_secs_f64());
                at += tick;
                let rate = avg.get_rate_at_time(at).unwrap().per_second();
                assert!(
                    (rate - 1_000.0).abs() < 5.0,
                    "{rate} B/s after {n} ticks of {tick:?}"
                );
            }
        }
    }

    #[test]
    fn rate_counts_only_the_part_of_a_sample_inside_the_window() {
        let t0 = Instant::now();
        let rate = |avg: &RunningAverage, secs| {
            avg.get_rate_at_time(t0 + Duration::from_secs(secs))
                .map(|rate| rate.per_second())
        };
        let window = RATE_WINDOW.as_secs();
        let mut avg = RunningAverage::new(100);
        avg.insert_with_time(t0, 30_000.0);

        // Alone, it covers the longest span a sample can.
        assert_eq!(rate(&avg, 60), Some(500.0));
        assert_eq!(rate(&avg, window), Some(100.0));
        assert_eq!(rate(&avg, window + 15), Some(75.0));
        assert_eq!(rate(&avg, window + 60), Some(0.0));
        assert_eq!(rate(&avg, 100 * window), Some(0.0));

        // The next sample ends it sooner.
        avg.insert_with_time(t0 + Duration::from_secs(20), 0.0);
        assert_eq!(rate(&avg, window + 15), Some(25.0));
        assert_eq!(rate(&avg, window + 20), Some(0.0));
    }

    /// After a silence, a fresh sample is averaged over the whole window, not
    /// over its own short age: the source is known to have sent nothing before.
    #[test]
    fn burst_after_silence_is_averaged_over_the_window() {
        let t0 = Instant::now();
        let mut avg = RunningAverage::new(100);
        avg.insert_with_time(t0, 1_000_000.0);
        let burst = t0 + RATE_WINDOW * 3;
        avg.insert_with_time(burst, 30_000.0);
        let rate = avg
            .get_rate_at_time(burst + Duration::from_secs(1))
            .unwrap();
        assert_eq!(rate.per_second(), 30_000.0 / RATE_WINDOW.as_secs_f64());
    }

    #[test]
    fn time_bucketed_rate_handles_steady_burst_gap_and_wrap() {
        const MIN_WINDOW: Duration = Duration::from_secs(300);
        let t0 = Instant::now();

        // 1. Steady 5 msgs/s for 200s (1000 samples > max_samples=100) reads exact 5.0 msgs/s.
        let mut steady = RunningAverage::new_cost_sustained(100, 10.0, MIN_WINDOW);
        for step in 0..1000u64 {
            steady.insert_with_time(t0 + Duration::from_millis(200 * step), 1.0);
        }
        let r_steady = steady.time_bucketed_rate(t0 + Duration::from_secs(200), MIN_WINDOW);
        assert!(
            (r_steady - 5.0).abs() < 1e-6,
            "expected exact 5.0 msgs/s over 200s, got {r_steady}"
        );

        // 2. Ring wrap-around past 300s drops older buckets cleanly and still reads ~5.0 msgs/s.
        for step in 1000..2500u64 {
            steady.insert_with_time(t0 + Duration::from_millis(200 * step), 1.0);
        }
        let r_wrapped = steady.time_bucketed_rate(t0 + Duration::from_secs(500), MIN_WINDOW);
        assert!(
            (4.8..=5.01).contains(&r_wrapped),
            "wrapped 300s window should read ~5.0 msgs/s, got {r_wrapped}"
        );

        // 3. Old burst (500 msgs at t=0) + 70s silence + 160s run of 5 msgs/s (800 msgs)
        // must divide by the matching 230s span from anchor, NOT the post-gap 160s span.
        let mut gapped = RunningAverage::new_cost_sustained(100, 10.0, MIN_WINDOW);
        gapped.insert_with_time(t0, 500.0);
        for step in 0..800u64 {
            gapped.insert_with_time(
                t0 + Duration::from_secs(70) + Duration::from_millis(200 * step),
                1.0,
            );
        }
        let r_gapped = gapped.time_bucketed_rate(t0 + Duration::from_secs(230), MIN_WINDOW);
        let expected_gapped = 1300.0 / 230.0;
        assert!(
            (r_gapped - expected_gapped).abs() < 0.05,
            "expected ~{expected_gapped:.3} msgs/s over 230s anchor span, got {r_gapped}"
        );

        // 4. Full decay after >300s of silence returns 0.0.
        assert_eq!(
            gapped.time_bucketed_rate(t0 + Duration::from_secs(600), MIN_WINDOW),
            0.0
        );
    }
}
