//! Lab candidate (#6641): a loss filter in front of Cubic that subtracts a
//! measured random-loss floor, with the rank test as a veto for policers.
//!
//! Built on the freenet-quinn API alone: per-packet sends and acknowledgements
//! plus quinn's per-event `(newest lost send time, lost bytes)`.
//!
//! # Mechanism
//!
//! 1. **Windowed minimum RTT** over [`WINDOW_S`] seconds (1 s chunks), never
//!    an all-time minimum.
//! 2. **Rounds**: sends are bucketed by send time into rounds one smoothed RTT
//!    wide. Each acknowledgement adds an RTT sample to the round its packet
//!    was sent in, and each loss event adds lost packets to the round of its
//!    newest lost packet. A round is judged once it is [`FINAL_LAG_RTTS`]
//!    smoothed RTTs old, so its losses have been detected.
//! 3. **Empty-queue round**: the round's median RTT is within `thr` of the
//!    lowest round median in the last [`WINDOW_S`] seconds, where
//!    `thr = clamp(min_rtt * THR_FRAC, THR_MIN, THR_MAX)`. Comparing round
//!    medians with each other (not with a minimum sample) cancels steady
//!    jitter. The cap sits below CoDel's 5 ms target so a CoDel queue at
//!    target reads as a queue.
//! 4. **`p0`**: the loss rate over empty-queue rounds only, an exponentially
//!    forgotten ratio of lost to sent packets ([`DECAY_PERMILLE`] per empty
//!    round). Zero until [`MIN_PKTS`] effective packets have been seen,
//!    capped at [`CEIL_PERMILLE`], and zero when no empty round has been
//!    judged for [`STALE_S`] seconds.
//! 5. **Budget**: per round, a loss event is excused up to
//!    `p0 * sent + z * sqrt(p0 * sent)` packets; the rest goes to Cubic as a
//!    congestion event with the excess bytes.
//! 6. **Policer veto**: the rank test (Mann-Whitney, lost against delivered
//!    packets by the window they were sent at). A significant result
//!    (z >= [`VETO_Z_MILLI`]) sets `p0` to 0 and holds it there for
//!    [`VETO_HOLD_S`] seconds, discarding the accumulated rounds.
//!
//! 7. **Queue-correlation cap** (`update_qcorr`): a rank test of loss against
//!    the round median RTT over the window. When loss is significantly more
//!    frequent in higher-RTT rounds (z >= [`QCORR_Z_MILLI`]) `p0` is capped at
//!    the loss rate of the lowest-RTT [`QLOW_PERMILLE`] of packets, or zero if
//!    those hold fewer than [`MIN_PKTS`] packets. Random loss is independent of
//!    RTT, so it passes; AQM and drop-tail drops cluster in queued rounds.
//!
//! The worst case is Cubic on a path with `p0 * sent + margin` less loss.

use std::any::Any;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use quinn::congestion::{Controller, ControllerMetrics};

use super::rank_gate::mann_whitney_z;

pub static WINDOW_S: AtomicU64 = AtomicU64::new(10);
pub static THR_MIN_US: AtomicU64 = AtomicU64::new(2000);
pub static THR_MAX_US: AtomicU64 = AtomicU64::new(4000);
pub static THR_FRAC_PERMILLE: AtomicU64 = AtomicU64::new(50);
pub static EMPTY_FRAC_PERMILLE: AtomicU64 = AtomicU64::new(250);
pub static MIN_ROUND_SAMPLES: AtomicU64 = AtomicU64::new(4);
pub static DECAY_PERMILLE: AtomicU64 = AtomicU64::new(970);
pub static MIN_PKTS: AtomicU64 = AtomicU64::new(100);
pub static CEIL_PERMILLE: AtomicU64 = AtomicU64::new(60);
pub static Z_MILLI: AtomicU64 = AtomicU64::new(3000);
pub static STALE_S: AtomicU64 = AtomicU64::new(10);
pub static FINAL_LAG_RTTS: AtomicU64 = AtomicU64::new(2);
pub static VETO_Z_MILLI: AtomicU64 = AtomicU64::new(3500);
pub static VETO_HOLD_S: AtomicU64 = AtomicU64::new(20);
pub static VETO_MIN_LOST: AtomicU64 = AtomicU64::new(8);
pub static VETO_SAMPLES: AtomicU64 = AtomicU64::new(384);
/// 1 disables the veto (lab ablation).
pub static VETO_OFF: AtomicU64 = AtomicU64::new(0);
/// 1 prints each judged round to stderr (lab diagnosis).
/// Queue-correlation test: z (x1000) at which loss is judged to follow the round RTT.
pub static QCORR_Z_MILLI: AtomicU64 = AtomicU64::new(3000);
/// Share of packets (per mille) in the lowest-RTT rounds used as the capped floor.
pub static QLOW_PERMILLE: AtomicU64 = AtomicU64::new(250);
/// 1 disables the queue-correlation cap.
pub static QCORR_OFF: AtomicU64 = AtomicU64::new(0);
/// 1: excuse a loss only when its own round already looks empty-queue (variant b).
pub static EXCUSE_EMPTY_ONLY: AtomicU64 = AtomicU64::new(0);
pub static DEBUG: AtomicU64 = AtomicU64::new(0);

/// Knobs by name, for `LAB_FG_<NAME>` in the lab.
pub static KNOBS: [(&str, &AtomicU64); 22] = [
    ("DEBUG", &DEBUG),
    ("WINDOW_S", &WINDOW_S),
    ("THR_MIN_US", &THR_MIN_US),
    ("THR_MAX_US", &THR_MAX_US),
    ("THR_FRAC_PERMILLE", &THR_FRAC_PERMILLE),
    ("EMPTY_FRAC_PERMILLE", &EMPTY_FRAC_PERMILLE),
    ("MIN_ROUND_SAMPLES", &MIN_ROUND_SAMPLES),
    ("DECAY_PERMILLE", &DECAY_PERMILLE),
    ("MIN_PKTS", &MIN_PKTS),
    ("CEIL_PERMILLE", &CEIL_PERMILLE),
    ("Z_MILLI", &Z_MILLI),
    ("STALE_S", &STALE_S),
    ("FINAL_LAG_RTTS", &FINAL_LAG_RTTS),
    ("VETO_Z_MILLI", &VETO_Z_MILLI),
    ("VETO_HOLD_S", &VETO_HOLD_S),
    ("VETO_MIN_LOST", &VETO_MIN_LOST),
    ("VETO_SAMPLES", &VETO_SAMPLES),
    ("VETO_OFF", &VETO_OFF),
    ("QCORR_Z_MILLI", &QCORR_Z_MILLI),
    ("QLOW_PERMILLE", &QLOW_PERMILLE),
    ("QCORR_OFF", &QCORR_OFF),
    ("EXCUSE_EMPTY_ONLY", &EXCUSE_EMPTY_ONLY),
];

/// Decision counts: 0 passed (persistent, ECN, unknown round), 1 excused in
/// full, 2 partly excused (excess passed), 3 passed with no budget, 4 veto
/// triggers, 5 empty rounds judged, 6 busy rounds judged, 7 `p0` in parts
/// per million at the last event (a gauge, not a count).
pub static FG_COUNTS: [AtomicU64; 8] = [const { AtomicU64::new(0) }; 8];

fn knob(k: &AtomicU64) -> u64 {
    k.load(Ordering::Relaxed)
}

fn bump(i: usize) {
    FG_COUNTS[i].fetch_add(1, Ordering::Relaxed);
}

const MAX_ROUNDS: usize = 256;
const MAX_ROUND_SAMPLES: usize = 512;
const SENDS_KEPT: usize = 8192;
const MIN_ROUND_WIDTH: Duration = Duration::from_millis(10);

#[derive(Clone, Debug)]
struct Round {
    start: Instant,
    width: Duration,
    sent: u32,
    acked: u32,
    /// RTT samples of this round in microseconds (first `MAX_ROUND_SAMPLES`).
    rtts: Vec<u32>,
    lost: u32,
    excused: u32,
    judged: bool,
}

#[derive(Clone, Copy)]
struct Sample {
    window: u64,
    lost: bool,
}

pub(crate) struct FloorGate {
    inner: Box<dyn Controller>,
    mtu: u16,
    srtt: Option<Duration>,
    /// 1 s chunks of the minimum RTT, oldest first.
    min_chunks: VecDeque<(Instant, Duration)>,
    /// `(judged at, median RTT in microseconds)` of recent rounds.
    medians: VecDeque<(Instant, u32)>,
    rounds: VecDeque<Round>,
    /// Exponentially forgotten packets sent and lost over empty rounds.
    e_sent: f64,
    e_lost: f64,
    last_empty: Option<Instant>,
    veto_until: Option<Instant>,
    /// `(judged at, round median RTT us, sent, lost)` of rounds in the window.
    hist: VecDeque<(Instant, u32, u32, u32)>,
    /// `(loss follows round RTT, loss rate of the lowest-RTT rounds, packets in them)`.
    qcorr: Option<(bool, f64, f64)>,
    avg_pkt: f64,
    sends: VecDeque<(Instant, u64)>,
    samples: VecDeque<Sample>,
}

impl FloorGate {
    pub(crate) fn new(inner: Box<dyn Controller>, mtu: u16) -> Self {
        Self {
            inner,
            mtu,
            srtt: None,
            min_chunks: VecDeque::new(),
            medians: VecDeque::new(),
            rounds: VecDeque::new(),
            e_sent: 0.0,
            e_lost: 0.0,
            last_empty: None,
            veto_until: None,
            hist: VecDeque::new(),
            qcorr: None,
            avg_pkt: f64::from(mtu),
            sends: VecDeque::new(),
            samples: VecDeque::new(),
        }
    }

    fn min_rtt(&self) -> Option<Duration> {
        self.min_chunks.iter().map(|(_, m)| *m).min()
    }

    fn note_rtt(&mut self, now: Instant, sample: Duration) {
        let window = Duration::from_secs(knob(&WINDOW_S).max(1));
        while self
            .min_chunks
            .front()
            .is_some_and(|(t, _)| now.saturating_duration_since(*t) > window)
        {
            self.min_chunks.pop_front();
        }
        match self.min_chunks.back_mut() {
            Some((t, m)) if now.saturating_duration_since(*t) < Duration::from_secs(1) => {
                *m = (*m).min(sample);
            }
            _ => self.min_chunks.push_back((now, sample)),
        }
    }

    fn threshold(&self, min_rtt: Duration) -> Duration {
        let frac = min_rtt * knob(&THR_FRAC_PERMILLE) as u32 / 1000;
        frac.clamp(
            Duration::from_micros(knob(&THR_MIN_US)),
            Duration::from_micros(knob(&THR_MAX_US)),
        )
    }

    fn round_index(&self, sent: Instant) -> Option<usize> {
        let i = self.rounds.partition_point(|r| r.start <= sent);
        let i = i.checked_sub(1)?;
        let r = &self.rounds[i];
        (sent < r.start + r.width).then_some(i)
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
        let cap = knob(&VETO_SAMPLES).max(32) as usize;
        while self.samples.len() > cap {
            self.samples.pop_front();
        }
    }

    /// Judge every round old enough that its losses have been reported.
    fn judge_rounds(&mut self, now: Instant) {
        let Some(srtt) = self.srtt else { return };
        let lag = srtt * knob(&FINAL_LAG_RTTS).max(1) as u32;
        let decay = knob(&DECAY_PERMILLE).min(1000) as f64 / 1000.0;
        let min_samples = knob(&MIN_ROUND_SAMPLES) as u32;
        let min_rtt_thr = self
            .min_chunks
            .iter()
            .map(|(_, m)| *m)
            .min()
            .map_or(Duration::from_micros(knob(&THR_MIN_US)), |m| {
                self.threshold(m)
            });
        let mut folded_empty = false;
        for r in self.rounds.iter_mut() {
            if r.judged {
                continue;
            }
            if now < r.start + r.width + lag {
                break;
            }
            r.judged = true;
            let enough = r.acked >= min_samples && !r.rtts.is_empty();
            let median = if enough {
                let mid = r.rtts.len() / 2;
                *r.rtts.select_nth_unstable(mid).1
            } else {
                0
            };
            // The reference is the lowest round median over the window, this
            // round included, so a steady jitter floor moves it with the
            // round's own median and cancels.
            let window = Duration::from_secs(knob(&WINDOW_S).max(1));
            while self
                .medians
                .front()
                .is_some_and(|(t, _)| now.saturating_duration_since(*t) > window)
            {
                self.medians.pop_front();
            }
            if enough {
                self.medians.push_back((now, median));
                self.hist.push_back((now, median, r.sent, r.lost));
            }
            while self
                .hist
                .front()
                .is_some_and(|(t, ..)| now.saturating_duration_since(*t) > window)
            {
                self.hist.pop_front();
            }
            let ref_median = self.medians.iter().map(|(_, m)| *m).min().unwrap_or(median);
            let thr = min_rtt_thr.as_micros() as u32;
            if knob(&DEBUG) == 1 {
                eprintln!(
                    "FGDBG sent={} acked={} med={} ref={} lost={}",
                    r.sent, r.acked, median, ref_median, r.lost
                );
            }
            let empty = enough && median <= ref_median.saturating_add(thr);
            if empty {
                self.e_sent = self.e_sent * decay + f64::from(r.sent);
                self.e_lost = self.e_lost * decay + f64::from(r.lost);
                folded_empty = true;
                bump(5);
            } else {
                bump(6);
            }
        }
        if folded_empty {
            self.last_empty = Some(now);
        }
        self.update_qcorr();
        while self.rounds.len() > MAX_ROUNDS && self.rounds.front().is_some_and(|r| r.judged) {
            self.rounds.pop_front();
        }
    }

    /// Test whether loss follows the round RTT (a queue is dropping) and, if so,
    /// measure the loss rate of the lowest-RTT rounds alone. Random loss does
    /// not depend on the RTT, so it passes unchanged; AQM and drop-tail drops
    /// cluster in rounds the queue has raised, even when jitter blurs the
    /// empty-queue classification.
    fn update_qcorr(&mut self) {
        if knob(&QCORR_OFF) == 1 || self.hist.len() < 8 {
            self.qcorr = None;
            return;
        }
        let total_sent: u64 = self.hist.iter().map(|(_, _, s, _)| u64::from(*s)).sum();
        let total_lost: u64 = self.hist.iter().map(|(_, _, _, l)| u64::from(*l)).sum();
        if total_lost < knob(&VETO_MIN_LOST) {
            self.qcorr = None;
            return;
        }
        // Rank test on packets, scaled down to about 1500 samples by error diffusion.
        let k = (total_sent as f64 / 1500.0).max(1.0);
        let (mut carry_l, mut carry_d) = (0.0f64, 0.0f64);
        let mut samples: Vec<(u64, bool)> = Vec::new();
        for (_, med, sent, lost) in &self.hist {
            let l = f64::from(*lost);
            let d = f64::from(sent.saturating_sub(*lost));
            carry_l += l / k;
            carry_d += d / k;
            let (nl, nd) = (carry_l.floor(), carry_d.floor());
            carry_l -= nl;
            carry_d -= nd;
            samples.extend(std::iter::repeat_n((u64::from(*med), true), nl as usize));
            samples.extend(std::iter::repeat_n((u64::from(*med), false), nd as usize));
        }
        let lost_n = samples.iter().filter(|s| s.1).count();
        if (lost_n as u64) < 4 || samples.len() - lost_n < 16 {
            self.qcorr = None;
            return;
        }
        let z = mann_whitney_z(samples.into_iter());
        let correlated = z * 1000.0 >= knob(&QCORR_Z_MILLI) as f64;
        // Loss rate over the lowest-RTT rounds holding QLOW_PERMILLE of the packets.
        let mut by_med: Vec<(u32, u32, u32)> =
            self.hist.iter().map(|(_, m, s, l)| (*m, *s, *l)).collect();
        by_med.sort_unstable();
        let want = total_sent as f64 * knob(&QLOW_PERMILLE).min(1000) as f64 / 1000.0;
        let (mut s_sum, mut l_sum) = (0.0f64, 0.0f64);
        for (_, s, l) in by_med {
            if s_sum >= want {
                break;
            }
            s_sum += f64::from(s);
            l_sum += f64::from(l);
        }
        self.qcorr = Some((correlated, l_sum / s_sum.max(1.0), s_sum));
    }

    /// Whether round `i` already looks empty-queue on the RTT samples seen so
    /// far (its losses are reported before it is judged).
    fn round_looks_empty(&self, i: usize) -> bool {
        let r = &self.rounds[i];
        if r.rtts.len() < knob(&MIN_ROUND_SAMPLES) as usize {
            return false;
        }
        let mut v = r.rtts.clone();
        let mid = v.len() / 2;
        let median = *v.select_nth_unstable(mid).1;
        let ref_median = self
            .medians
            .iter()
            .map(|(_, m)| *m)
            .min()
            .map_or(median, |m| m.min(median));
        let thr = self
            .min_rtt()
            .map_or(knob(&THR_MIN_US), |m| self.threshold(m).as_micros() as u64)
            as u32;
        median <= ref_median.saturating_add(thr)
    }

    /// The random-loss floor, 0 when unknown, vetoed or stale.
    fn p0(&self, now: Instant) -> f64 {
        if self.veto_until.is_some_and(|t| now < t) {
            return 0.0;
        }
        let fresh = self.last_empty.is_some_and(|t| {
            now.saturating_duration_since(t) <= Duration::from_secs(knob(&STALE_S))
        });
        if !fresh || self.e_sent < knob(&MIN_PKTS) as f64 {
            return 0.0;
        }
        let mut p = (self.e_lost / self.e_sent).min(knob(&CEIL_PERMILLE) as f64 / 1000.0);
        if let Some((true, p_low, n_low)) = self.qcorr {
            // Loss follows the queue: only the lowest-RTT rounds may set the floor.
            p = if n_low >= knob(&MIN_PKTS) as f64 {
                p.min(p_low)
            } else {
                0.0
            };
        }
        p
    }

    /// Run the rank test over the recent samples; on a significant result
    /// hold `p0` at zero.
    fn check_veto(&mut self, now: Instant) {
        if knob(&VETO_OFF) == 1 {
            return;
        }
        let lost = self.samples.iter().filter(|s| s.lost).count();
        let delivered = self.samples.len() - lost;
        if (lost as u64) < knob(&VETO_MIN_LOST) || delivered < 16 {
            return;
        }
        let z = mann_whitney_z(self.samples.iter().map(|s| (s.window, s.lost)));
        if z * 1000.0 >= knob(&VETO_Z_MILLI) as f64 {
            let fresh = !self.veto_until.is_some_and(|t| now < t);
            self.veto_until = Some(now + Duration::from_secs(knob(&VETO_HOLD_S)));
            self.e_sent = 0.0;
            self.e_lost = 0.0;
            self.last_empty = None;
            if fresh {
                bump(4);
            }
        }
    }
}

impl Controller for FloorGate {
    fn on_sent(&mut self, now: Instant, bytes: u64, last_packet_number: u64) {
        self.avg_pkt += (bytes as f64 - self.avg_pkt) / 32.0;
        let width = self
            .srtt
            .unwrap_or(Duration::from_millis(100))
            .max(MIN_ROUND_WIDTH);
        match self.rounds.back_mut() {
            Some(r) if now < r.start + r.width => r.sent += 1,
            _ => self.rounds.push_back(Round {
                start: now,
                width,
                sent: 1,
                acked: 0,
                rtts: Vec::new(),
                lost: 0,
                excused: 0,
                judged: false,
            }),
        }
        if self.sends.back().is_none_or(|(t, _)| *t < now) {
            self.sends.push_back((now, self.inner.window()));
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
        self.srtt = Some(rtt.get());
        let sample = now.saturating_duration_since(sent);
        self.note_rtt(now, sample);
        if let Some(i) = self.round_index(sent) {
            let r = &mut self.rounds[i];
            r.acked += 1;
            if r.rtts.len() < MAX_ROUND_SAMPLES {
                r.rtts
                    .push(sample.as_micros().min(u128::from(u32::MAX)) as u32);
            }
        }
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
        self.judge_rounds(now);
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
        self.judge_rounds(now);
        let pass = |this: &mut Self, bytes: u64| {
            this.inner
                .on_congestion_event(now, sent, is_persistent_congestion, bytes);
        };
        let Some(i) = self.round_index(sent).filter(|_| lost_bytes > 0) else {
            bump(0);
            return pass(self, lost_bytes);
        };
        let lost = ((lost_bytes as f64 / self.avg_pkt.max(1.0)).round() as u32).max(1);
        self.rounds[i].lost += lost;
        for _ in 0..lost {
            self.sample(sent, true);
        }
        self.check_veto(now);
        let p0 = self.p0(now);
        FG_COUNTS[7].store((p0 * 1e6) as u64, Ordering::Relaxed);
        if is_persistent_congestion {
            bump(0);
            return pass(self, lost_bytes);
        }
        let p0 = if knob(&EXCUSE_EMPTY_ONLY) == 1 && !self.round_looks_empty(i) {
            0.0
        } else {
            p0
        };
        let r = &mut self.rounds[i];
        let mean = p0 * f64::from(r.sent);
        let allowance = if p0 > 0.0 {
            mean + (knob(&Z_MILLI) as f64 / 1000.0) * mean.sqrt()
        } else {
            0.0
        };
        let remaining = (allowance - f64::from(r.excused)).max(0.0).floor() as u32;
        let excuse = remaining.min(lost);
        r.excused += excuse;
        let excess = lost - excuse;
        if knob(&DEBUG) == 2 {
            eprintln!(
                "FGEV lost={lost} p0={p0:.4} rsent={} allowance={allowance:.2} excuse={excuse} cwnd={} esent={:.0}",
                r.sent,
                self.inner.window(),
                self.e_sent
            );
        }
        if excess == 0 {
            bump(1);
            return;
        }
        bump(if excuse > 0 { 2 } else { 3 });
        let bytes = (f64::from(excess) * self.avg_pkt) as u64;
        pass(self, bytes.max(1));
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
            mtu: self.mtu,
            srtt: self.srtt,
            min_chunks: self.min_chunks.clone(),
            medians: self.medians.clone(),
            rounds: self.rounds.clone(),
            e_sent: self.e_sent,
            e_lost: self.e_lost,
            last_empty: self.last_empty,
            veto_until: self.veto_until,
            hist: self.hist.clone(),
            qcorr: self.qcorr,
            avg_pkt: self.avg_pkt,
            sends: self.sends.clone(),
            samples: self.samples.clone(),
        })
    }

    fn initial_window(&self) -> u64 {
        self.inner.initial_window()
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}
