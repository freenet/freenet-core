//! Lab candidate (#6641): a loss classifier in front of Cubic that passes a
//! loss to Cubic only when the packets lost were sent at a higher window than
//! the packets delivered around them.
//!
//! Congestion loss falls on the packets sent while the sender was overrunning
//! the bottleneck, so it concentrates at the top of the window. Random loss is
//! independent of the sending rate. Each recent packet is a sample: the
//! window the controller had when the packet was sent (the pacer sends at
//! `window * 1.25 / rtt`, so this is the send rate up to the RTT), labelled
//! lost or delivered. At each congestion event a one-sided Mann-Whitney U
//! test asks whether the lost samples rank above the delivered ones. If they
//! do, the event goes to Cubic; if not, it is excused.
//!
//! Needs exact per-packet loss: the lab's patched quinn-proto calls
//! `Controller::on_packet_lost` once per lost packet. Upstream quinn reports
//! only the newest lost packet of a batch.
//!
//! Defaults are conservative: too little evidence (fewer than
//! `RANK_MIN_LOST` lost or 16 delivered samples), a loss share above
//! `RANK_LOSS_CEILING`, or persistent congestion all pass the loss to Cubic.

use std::any::Any;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use quinn::congestion::{Controller, ControllerMetrics};

/// Samples kept (lost and delivered together), newest last.
pub static RANK_SAMPLES: AtomicU64 = AtomicU64::new(384);
/// Lost samples needed before the test may excuse anything.
pub static RANK_MIN_LOST: AtomicU64 = AtomicU64::new(4);
/// One-sided critical z, in thousandths (1645: p < 0.05).
pub static RANK_Z_MILLI: AtomicU64 = AtomicU64::new(1645);
/// A loss share among the samples above this many thousandths always passes.
pub static RANK_LOSS_CEILING: AtomicU64 = AtomicU64::new(250);
/// With too little evidence: 0 passes the loss to Cubic, 1 excuses it unless
/// the loss share is over the ceiling (a slow-start overshoot loses a burst).
pub static RANK_NO_EVIDENCE_EXCUSE: AtomicU64 = AtomicU64::new(0);

/// Send events kept for the window lookup.
const SENDS_KEPT: usize = 8192;
const MIN_DELIVERED: usize = 16;

/// What [`RankGate`] did with a congestion event, as an index into the lab's
/// `GATE_COUNTS` (`gate_persist`, `gate_share`, `gate_queue`, `gate_ignored`
/// in the lab output): persistent congestion, too little evidence or loss
/// share over the ceiling, a significant test, excused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RankVerdict {
    Persistent = 0,
    NoEvidence = 1,
    Significant = 2,
    Excused = 3,
}

#[derive(Debug, Clone, Copy)]
struct Sample {
    window: u64,
    lost: bool,
}

pub(crate) struct RankGate {
    inner: Box<dyn Controller>,
    /// `(send time, window at that send)`, ascending by time.
    sends: VecDeque<(Instant, u64)>,
    samples: VecDeque<Sample>,
    mtu: u16,
}

impl RankGate {
    pub(crate) fn new(inner: Box<dyn Controller>, mtu: u16) -> Self {
        Self {
            mtu,
            inner,
            sends: VecDeque::new(),
            samples: VecDeque::new(),
        }
    }

    fn window_at(&self, sent: Instant) -> Option<u64> {
        let i = self.sends.partition_point(|(t, _)| *t < sent);
        match self.sends.get(i) {
            Some((t, w)) if *t == sent => Some(*w),
            _ => None,
        }
    }

    fn sample(&mut self, sent: Instant, lost: bool) {
        let Some(window) = self.window_at(sent) else {
            return;
        };
        self.samples.push_back(Sample { window, lost });
        let cap = RANK_SAMPLES.load(Ordering::Relaxed).max(32) as usize;
        while self.samples.len() > cap {
            self.samples.pop_front();
        }
    }

    pub(crate) fn judge(&self, persistent: bool) -> RankVerdict {
        if persistent {
            return RankVerdict::Persistent;
        }
        let lost = self.samples.iter().filter(|s| s.lost).count();
        let delivered = self.samples.len() - lost;
        let over_ceiling = lost as u64 * 1000
            > RANK_LOSS_CEILING.load(Ordering::Relaxed) * self.samples.len().max(1) as u64;
        if lost < RANK_MIN_LOST.load(Ordering::Relaxed) as usize || delivered < MIN_DELIVERED {
            if RANK_NO_EVIDENCE_EXCUSE.load(Ordering::Relaxed) == 1 && !over_ceiling {
                return RankVerdict::Excused;
            }
            return RankVerdict::NoEvidence;
        }
        if over_ceiling {
            return RankVerdict::NoEvidence;
        }
        let z = mann_whitney_z(self.samples.iter().map(|s| (s.window, s.lost)));
        if z * 1000.0 > RANK_Z_MILLI.load(Ordering::Relaxed) as f64 {
            RankVerdict::Significant
        } else {
            RankVerdict::Excused
        }
    }
}

/// One-sided Mann-Whitney z for "the `true` group ranks above the `false`
/// group", with mid-ranks for ties, the tie-corrected variance and a
/// continuity correction. 0 when either group is empty or every value ties.
pub(crate) fn mann_whitney_z(values: impl Iterator<Item = (u64, bool)>) -> f64 {
    let mut v: Vec<(u64, bool)> = values.collect();
    v.sort_unstable_by_key(|(x, _)| *x);
    let n = v.len() as f64;
    let (mut rank_sum, mut n1, mut ties) = (0.0f64, 0.0f64, 0.0f64);
    let mut i = 0;
    while i < v.len() {
        let mut j = i;
        while j < v.len() && v[j].0 == v[i].0 {
            j += 1;
        }
        let mid = (i + j + 1) as f64 / 2.0;
        let t = (j - i) as f64;
        ties += t * t * t - t;
        for item in &v[i..j] {
            if item.1 {
                rank_sum += mid;
                n1 += 1.0;
            }
        }
        i = j;
    }
    let n2 = n - n1;
    if n1 == 0.0 || n2 == 0.0 {
        return 0.0;
    }
    let u = rank_sum - n1 * (n1 + 1.0) / 2.0;
    let mean = n1 * n2 / 2.0;
    let var = n1 * n2 / 12.0 * ((n + 1.0) - ties / (n * (n - 1.0)));
    if var <= 0.0 {
        return 0.0;
    }
    (u - mean - 0.5) / var.sqrt()
}

impl Controller for RankGate {
    fn on_sent(&mut self, now: Instant, bytes: u64, last_packet_number: u64) {
        let window = self.inner.window();
        if self.sends.back().is_none_or(|(t, _)| *t < now) {
            self.sends.push_back((now, window));
            if self.sends.len() > SENDS_KEPT {
                self.sends.pop_front();
            }
        }
        self.inner.on_sent(now, bytes, last_packet_number);
    }

    fn on_ack(
        &mut self,
        now: Instant,
        sent: Instant,
        bytes: u64,
        app_limited: bool,
        rtt: &quinn_proto::RttEstimator,
    ) {
        self.sample(sent, false);
        self.inner.on_ack(now, sent, bytes, app_limited, rtt);
    }

    fn on_end_acks(
        &mut self,
        now: Instant,
        in_flight: u64,
        app_limited: bool,
        largest_packet_num_acked: Option<u64>,
    ) {
        self.inner
            .on_end_acks(now, in_flight, app_limited, largest_packet_num_acked);
    }

    fn on_congestion_event(
        &mut self,
        now: Instant,
        sent: Instant,
        is_persistent_congestion: bool,
        lost_bytes: u64,
    ) {
        // API-only approximation of per-packet loss: `lost_bytes / mtu`
        // lost samples at the window the newest lost packet was sent at.
        for _ in 0..lost_bytes.div_ceil(u64::from(self.mtu.max(1))).max(1) {
            self.sample(sent, true);
        }
        let verdict = self.judge(is_persistent_congestion);
        super::lab::GATE_COUNTS[verdict as usize].fetch_add(1, Ordering::Relaxed);
        if verdict != RankVerdict::Excused {
            self.inner
                .on_congestion_event(now, sent, is_persistent_congestion, lost_bytes);
        }
    }

    fn on_mtu_update(&mut self, new_mtu: u16) {
        self.mtu = new_mtu;
        self.inner.on_mtu_update(new_mtu);
    }

    fn window(&self) -> u64 {
        self.inner.window()
    }

    fn metrics(&self) -> ControllerMetrics {
        self.inner.metrics()
    }

    fn clone_box(&self) -> Box<dyn Controller> {
        Box::new(Self {
            inner: self.inner.clone_box(),
            sends: self.sends.clone(),
            samples: self.samples.clone(),
            mtu: self.mtu,
        })
    }

    fn initial_window(&self) -> u64 {
        self.inner.initial_window()
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mann_whitney_separates_a_shift_from_no_shift() {
        // Lost all at the top: strongly significant.
        let shifted = (0..100u64).map(|w| (w, w >= 95));
        assert!(mann_whitney_z(shifted) > 3.0);
        // Lost spread evenly through the range: not significant.
        let spread = (0..100u64).map(|w| (w, w % 20 == 7));
        assert!(mann_whitney_z(spread).abs() < 1.0);
        // Lost all at the bottom: negative, never passes a one-sided test.
        let low = (0..100u64).map(|w| (w, w < 5));
        assert!(mann_whitney_z(low) < -3.0);
        // Degenerate inputs.
        assert_eq!(mann_whitney_z((0..10u64).map(|w| (w, false))), 0.0);
        assert_eq!(
            mann_whitney_z(
                std::iter::repeat_n((5u64, true), 3).chain(std::iter::repeat_n((5u64, false), 3))
            ),
            0.0
        );
    }
}
