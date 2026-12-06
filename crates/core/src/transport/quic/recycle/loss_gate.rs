//! A loss gate in front of Cubic: a loss counts as congestion only when the
//! path shows a queue, or when too much is being lost to ignore.
//!
//! # Why
//!
//! Cubic takes every loss as congestion and cuts its window by 30%. Home
//! peers lose packets for other reasons (Wi-Fi, cheap routers, mobile links):
//! telemetry on the UDP transport put a third of home nodes above 5%
//! retransmitted. Under 5% random loss Cubic's window collapses to a few
//! datagrams, and a QUIC path moves an 8 MiB message in minutes, or not at
//! all within the deadlines, where the UDP transport takes seconds. The UDP
//! transport is to be removed, so QUIC alone has to deliver under that loss.
//!
//! # How
//!
//! A drop-tail bottleneck drops a packet when its queue is full, so a loss
//! from congestion comes with the round trip above its minimum by the
//! queue's delay. A random loss comes with no queue. So [`LossGate`] passes a
//! loss to Cubic only when:
//!
//! - quinn declares persistent congestion (always passed), or
//! - it is an ECN congestion mark (quinn reports it with no lost bytes;
//!   the node's socket does not read ECN today, so none arrive), or
//! - the queue it estimates is at least [`queue_threshold`]: a tenth of the
//!   minimum RTT ([`QUEUE_FRACTION`]), at least [`QUEUE_FLOOR`], or
//! - the smoothed share of bytes lost per round trip is at least
//!   [`LOSS_SHARE_CEILING`] (a policer, or a path too lossy to push), or
//! - there is no RTT sample yet.
//!
//! Otherwise the loss is ignored: quinn still retransmits the data, and the
//! window stays where it was.
//!
//! The queue is judged at the time the lost packet was sent: the smallest RTT
//! of the packets sent within [`NEAR_WINDOW_FRACTION`] of an RTT of it (at
//! least [`NEAR_WINDOW_MIN`]), less the smallest RTT seen on the connection.
//! A queue that overflowed delayed the packets sent just before and after
//! the one it dropped; a random loss leaves its neighbours with whatever
//! queue there was, usually none. Jitter only adds delay, so the minimum
//! over the neighbours filters it. When no neighbour's RTT is known (a
//! packet sent more than [`SEND_BUCKETS`] buckets ago), the smallest RTT
//! over this round trip and the last one stands in.
//!
//! An earlier version judged every loss by that round minimum alone. A queue
//! that fills and drains each round (one flow on a shallow buffer) has a low
//! minimum, so its overflow losses read as random and the flow kept up to a
//! fifth of what it sent being dropped (e5b-9 lab).
//!
//! ## Delayed acknowledgements
//!
//! An RTT sample is the time from send to acknowledgement, so it includes
//! however long the peer held the acknowledgement. A quinn peer acknowledges
//! at once when a second ack-eliciting packet is pending, or one arrives out
//! of order, and otherwise when its `max_ack_delay` timer fires
//! ([`MAX_ACK_DELAY`], 25 ms). quinn's controller interface does not pass the
//! delay the peer reports. A lone packet's sample can so be 25 ms over the
//! path's RTT, more than the threshold on any path under 250 ms, and on
//! sparse traffic every loss read as a queue (#6183: 96% of losses on a
//! simulated path sending one packet a second).
//!
//! Of two consecutive packets that arrive within `max_ack_delay` of each
//! other, the peer acknowledged at least one at once: if the first was still
//! pending when the second arrived, the second made two; if it was not, it
//! was acknowledged as the second of two (its timer cannot have fired before
//! the next packet came). So when the packets near a loss include two sent
//! within [`PAIR_GAP`] of each other, a pair, their smallest RTT holds no
//! acknowledgement delay and is used as measured. When they include no pair,
//! [`MAX_ACK_DELAY`] is taken off it: a lower bound on the queue. Such a
//! connection sent no two packets within 20 ms of each other around the
//! loss, so it is application-limited, not building the queue; the loss
//! share ceiling and persistent congestion still apply to it.
//!
//! ## The minimum RTT
//!
//! The minimum is the smallest sample over the last [`MIN_RTT_WINDOW`]
//! (30 s). A minimum kept for the connection's life made a later rise of the
//! base RTT (a route change, or a daily shift) read as a queue on every loss
//! for the rest of the connection, which can live for hours (#6183: a 14 ms
//! rise on a 126 ms path turned 99% of losses into `queue`).
//!
//! A windowed minimum can absorb a queue that stands for the whole window.
//! It cannot absorb Cubic's own: a Cubic cut lowers the window by 30%, so the
//! trough of each sawtooth is about 30% of the round trip below its peak,
//! against a threshold of 10%, and at Freenet's windows (a 1 MB/s cap and
//! RTTs up to 800 ms) an epoch is under about 10 s, a third of the window. A
//! queue another sender holds constant for 30 s or more is absorbed: losses
//! into it then read as random, and the loss-share ceiling and persistent
//! congestion are what bound the gate there, as on a queue shallower than the
//! threshold (`a_standing_queue_longer_than_the_window_is_bounded_by_the_share`
//! in the tests). BBR keeps a 10 s minimum because it drains the queue every
//! 10 s to measure it; this gate does not, so its window is longer.
//!
//! # What this does to other traffic
//!
//! On a drop-tail queue deeper than the threshold, an overflow loss comes
//! with the queue full, so it passes: with no random loss the controller is
//! exactly Cubic and fills the buffer as Cubic does. With random loss too,
//! the random losses taken while the queue is below the threshold are
//! ignored, so it holds more of the link than Cubic would. On a queue
//! shallower than the threshold a congestion loss looks random; the
//! loss-share ceiling is then what stops it, and a competing loss-based flow
//! keeps less of the link than next to Cubic.
//!
//! The figures cited here were measured with the `quic_lab_cold` and
//! `quic_lab_burst` benches (`crates/core/benches/transport/quic_lab.rs` on
//! the `lab/quic-cold-start` branch, "e5b-9 lab"); the tables are in PR
//! #6185 and issue #6183, which keep them if the branch goes.
//!
//! # Telemetry
//!
//! Every verdict is counted per connection ([`GateVerdicts`]) and reported
//! node-wide by the path's report as `quic_gate_loss_<verdict>`, with
//! `quic_gate_ended_queue_<bucket>` counting ended paths by the share of
//! their losses passed as a queue (`transport::metrics::quic_data`). The
//! queue estimate behind each `queue` and `ignored` verdict is counted too,
//! as a multiple of the threshold, with whether it was judged from samples no
//! pair vouched for or from the round minimum (`quic_gate_est_<label>`).

use std::any::Any;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use quinn::congestion::{Controller, ControllerMetrics};

/// The queue delay, as a fraction of the minimum RTT, at which a loss counts
/// as congestion.
pub(crate) const QUEUE_FRACTION: f64 = 0.1;

/// The smallest queue delay threshold, for short paths where a tenth of the
/// RTT is within timer and scheduling noise.
///
/// There is deliberately no largest: a ceiling of 3 ms let the gate see
/// shallow queues on long paths, but 10 ms of jitter then read as a queue and
/// the gate passed random losses, so an 8 MiB message at 5% loss took as long
/// as with plain Cubic (e5b-9 lab).
pub(crate) const QUEUE_FLOOR: Duration = Duration::from_millis(2);

/// The smoothed share of bytes lost per round trip at which every loss
/// counts, queue or not.
pub(crate) const LOSS_SHARE_CEILING: f64 = 0.25;

/// A round trip's loss share enters the smoothed share only when at least
/// this many bytes were acknowledged or lost in it: in a small window one
/// loss is a large share (2 of 8 is 25%). A smaller round's bytes carry into
/// the next round.
const SHARE_MIN_BYTES: u64 = 16 * 1200;

/// The weight of a new round trip's share in the smoothed share.
const SHARE_GAIN: f64 = 0.25;

/// The round length before the first RTT sample.
const DEFAULT_ROUND: Duration = Duration::from_millis(100);

/// A lost packet's neighbours are the packets sent within this fraction of
/// the smoothed RTT of it, either side.
const NEAR_WINDOW_FRACTION: u32 = 4;

/// ... and never less than this.
const NEAR_WINDOW_MIN: Duration = Duration::from_millis(5);

/// RTT samples are kept as the smallest per span of send times, each span an
/// eighth of the smoothed RTT (at least [`BUCKET_MIN`]), for the last this
/// many spans: about four round trips, more than quinn takes to declare a
/// loss (9/8 of an RTT, or a probe timeout).
const SEND_BUCKETS: usize = 32;

/// The shortest span of send times one bucket covers.
const BUCKET_MIN: Duration = Duration::from_millis(1);

/// How long an RTT sample can stand as the minimum. Long enough that Cubic's
/// own sawtooth cannot be absorbed into it (each cut lowers the window, and
/// so the queue, by 30%, and at Freenet's windows a Cubic epoch is under
/// about 10 s), short enough that a path whose base RTT rose is judged by
/// its new base within a minute (see the module docs).
pub(crate) const MIN_RTT_WINDOW: Duration = Duration::from_secs(30);

/// The minimum is kept per slot of this length within [`MIN_RTT_WINDOW`].
const MIN_RTT_SLOT: Duration = Duration::from_secs(5);

/// The most a peer holds an acknowledgement for a lone packet: its
/// `max_ack_delay` transport parameter. Every Freenet peer runs quinn's
/// default (`quic::config` sets none).
pub(crate) const MAX_ACK_DELAY: Duration = Duration::from_millis(25);

/// Two packets sent within this of each other are a pair: the peer
/// acknowledges at least one of them at once (see the module docs). Less
/// than [`MAX_ACK_DELAY`] by a margin for jitter between their arrivals.
pub(crate) const PAIR_GAP: Duration = Duration::from_millis(20);

/// The queue delay at which a loss counts as congestion on a path whose
/// minimum RTT is `min_rtt`.
pub(crate) fn queue_threshold(min_rtt: Duration) -> Duration {
    min_rtt.mul_f64(QUEUE_FRACTION).max(QUEUE_FLOOR)
}

/// Why a loss was passed to the inner controller, or that it was not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Verdict {
    /// quinn declared persistent congestion.
    Persistent,
    /// An ECN congestion mark (quinn reports it with no lost bytes): a
    /// router's own congestion signal, never random loss.
    Ecn,
    /// The smoothed loss share is at or above [`LOSS_SHARE_CEILING`].
    LossShare,
    /// The queue estimate is at or above [`queue_threshold`].
    Queue,
    /// No RTT sample yet, so no queue estimate.
    NoSample,
    /// None of the above: the loss is taken as random and ignored.
    Ignored,
}

impl Verdict {
    /// Every verdict, in the order of [`VERDICT_LABELS`].
    pub(crate) const ALL: [Verdict; GATE_VERDICTS] = [
        Verdict::Queue,
        Verdict::LossShare,
        Verdict::Persistent,
        Verdict::Ecn,
        Verdict::NoSample,
        Verdict::Ignored,
    ];

    fn index(self) -> usize {
        match self {
            Verdict::Queue => 0,
            Verdict::LossShare => 1,
            Verdict::Persistent => 2,
            Verdict::Ecn => 3,
            Verdict::NoSample => 4,
            Verdict::Ignored => 5,
        }
    }
}

/// The telemetry labels of the verdicts (`quic_gate_loss_<label>`), in the
/// order of [`Verdict::ALL`].
pub(crate) const VERDICT_LABELS: [&str; GATE_VERDICTS] = [
    "queue",
    "share",
    "persistent",
    "ecn",
    "no_sample",
    "ignored",
];

/// The number of verdicts.
pub(crate) const GATE_VERDICTS: usize = 6;

/// The labels of the queue-estimate counts (`quic_gate_est_<label>`), in
/// counter order: the estimate behind each `queue` and `ignored` verdict as
/// a multiple of the threshold (`lt_0_25x` to `ge_4x`, one bucket per
/// verdict, so they sum to those two verdicts; `lt_2x`, `lt_4x` and `ge_4x` are exactly
/// the `queue` ones), then `sparse` (judged with [`MAX_ACK_DELAY`] taken
/// off, no pair near) and `round` (judged by the round minimum, no span
/// near), each a subset of the buckets' total.
pub(crate) const ESTIMATE_LABELS: [&str; GATE_ESTIMATES] = [
    "lt_0_25x", "lt_0_5x", "lt_1x", "lt_2x", "lt_4x", "ge_4x", "sparse", "round",
];

/// The number of queue-estimate counts.
pub(crate) const GATE_ESTIMATES: usize = 8;

/// The upper bounds (exclusive) of the ratio buckets in [`ESTIMATE_LABELS`];
/// the last bucket has none.
const ESTIMATE_BOUNDS: [f64; 5] = [0.25, 0.5, 1.0, 2.0, 4.0];
const ESTIMATE_SPARSE: usize = ESTIMATE_BOUNDS.len() + 1;
const ESTIMATE_ROUND: usize = ESTIMATE_SPARSE + 1;
const _: () = assert!(ESTIMATE_ROUND + 1 == GATE_ESTIMATES);

/// The number of counters [`GateVerdicts::read`] returns: the verdicts, then
/// the queue-estimate counts.
pub(crate) const GATE_COUNTERS: usize = GATE_VERDICTS + GATE_ESTIMATES;

/// The ratio bucket of an estimate.
pub(crate) fn estimate_bucket(ratio: f64) -> usize {
    ESTIMATE_BOUNDS
        .iter()
        .position(|bound| ratio < *bound)
        .unwrap_or(ESTIMATE_BOUNDS.len())
}

/// A connection's congestion events by the gate's verdict, and the queue
/// estimates behind them, since the connection started. Shared by the gate
/// and its clones (quinn's `Connection::congestion_state`), so the path's
/// report reads the live counts (`recycle::PathReport`,
/// `quic_gate_loss_<verdict>`, `quic_gate_est_<label>`).
#[derive(Debug, Default)]
pub(crate) struct GateVerdicts([AtomicU64; GATE_COUNTERS]);

impl GateVerdicts {
    fn record(&self, verdict: Verdict, estimate: Option<Estimate>) {
        self.0[verdict.index()].fetch_add(1, Ordering::Relaxed);
        if let Some(estimate) = estimate {
            let at = |i: usize| &self.0[GATE_VERDICTS + i];
            at(estimate_bucket(estimate.ratio)).fetch_add(1, Ordering::Relaxed);
            if estimate.sparse {
                at(ESTIMATE_SPARSE).fetch_add(1, Ordering::Relaxed);
            }
            if estimate.round {
                at(ESTIMATE_ROUND).fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// The counts so far: the verdicts in the order of [`Verdict::ALL`], then
    /// the estimates in the order of [`ESTIMATE_LABELS`].
    pub(crate) fn read(&self) -> [u64; GATE_COUNTERS] {
        std::array::from_fn(|i| self.0[i].load(Ordering::Relaxed))
    }
}

/// A window of the smallest RTT samples: the minimum over the last
/// [`MIN_RTT_WINDOW`], kept as the minimum of each [`MIN_RTT_SLOT`]. A slot
/// is dropped only a window after the next slot began, so a connection idle
/// for longer than the window keeps its last minimum, and the first window of
/// samples after the idle spell is judged against it (a base that rose
/// meanwhile then reads as a queue for that window: the gate falls back to
/// Cubic, the safe side, rather than absorbing the first burst's queue).
#[derive(Debug, Clone, Default)]
struct MinWindow {
    /// (start, smallest sample since), oldest first.
    slots: VecDeque<(Instant, Duration)>,
}

impl MinWindow {
    fn update(&mut self, now: Instant, sample: Duration) {
        match self.slots.back_mut() {
            Some((start, min)) if now.saturating_duration_since(*start) < MIN_RTT_SLOT => {
                *min = (*min).min(sample);
            }
            _ => self.slots.push_back((now, sample)),
        }
        // A slot stands until a window after the next one began: under steady
        // traffic that is a window and a slot, and after an idle spell the
        // minimum from before it judges the first window of the next burst.
        while self
            .slots
            .get(1)
            .is_some_and(|(next, _)| now.saturating_duration_since(*next) >= MIN_RTT_WINDOW)
        {
            self.slots.pop_front();
        }
    }

    fn get(&self) -> Option<Duration> {
        self.slots.iter().map(|(_, min)| *min).min()
    }
}

/// The smallest RTT of the packets sent in one span of send times.
#[derive(Debug, Clone, Copy)]
struct Span {
    start: Instant,
    end: Instant,
    /// The smallest RTT of the packets acknowledged from this span.
    rtt: Duration,
    /// The first and last send times among them.
    first: Instant,
    last: Instant,
    /// Two of them were sent within [`PAIR_GAP`] of each other, so the
    /// smallest RTT here holds no delayed acknowledgement (see the module
    /// docs).
    paired: bool,
    /// The first packet of this span was sent within [`PAIR_GAP`] of the last
    /// one of the span before: the two together are a pair.
    pairs_prev: bool,
}

impl Span {
    fn new(sent: Instant, width: Duration, sample: Duration, prev: Option<&Span>) -> Self {
        Self {
            start: sent,
            end: sent + width,
            rtt: sample,
            first: sent,
            last: sent,
            paired: false,
            pairs_prev: prev.is_some_and(|p| sent.saturating_duration_since(p.last) < PAIR_GAP),
        }
    }

    fn add(&mut self, sent: Instant, sample: Duration) {
        let gap = if sent < self.first {
            self.first - sent
        } else if sent > self.last {
            sent - self.last
        } else {
            (sent - self.first).min(self.last - sent)
        };
        self.paired |= gap < PAIR_GAP;
        self.first = self.first.min(sent);
        self.last = self.last.max(sent);
        self.rtt = self.rtt.min(sample);
    }
}

/// The smallest RTT of some packets, and whether two of them were a pair
/// (sent within [`PAIR_GAP`] of each other).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Near {
    rtt: Duration,
    paired: bool,
}

impl Near {
    fn with(self, other: Near) -> Near {
        Near {
            rtt: self.rtt.min(other.rtt),
            paired: self.paired || other.paired,
        }
    }

    /// The RTT with the peer's acknowledgement delay taken out: as measured
    /// when a pair vouches for it, else less the most the peer may have held
    /// the acknowledgement ([`MAX_ACK_DELAY`]).
    fn without_ack_delay(self) -> Duration {
        if self.paired {
            self.rtt
        } else {
            self.rtt.saturating_sub(MAX_ACK_DELAY)
        }
    }
}

/// What a verdict on a loss was judged from, for telemetry
/// ([`GateVerdicts`]): the queue estimate against the threshold, and where
/// the estimate came from.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Estimate {
    /// The queue estimate over the threshold.
    pub(crate) ratio: f64,
    /// No pair vouched for the samples, so [`MAX_ACK_DELAY`] was taken off.
    pub(crate) sparse: bool,
    /// No span near the lost packet was kept, so the round minimum judged.
    pub(crate) round: bool,
}

/// The gate's state, apart from the controller it wraps.
#[derive(Debug, Clone, Default)]
pub(crate) struct GateState {
    min_rtt: MinWindow,
    srtt: Option<Duration>,
    round_min: Option<Near>,
    last_round_min: Option<Near>,
    round_start: Option<Instant>,
    round_acked: u64,
    round_lost: u64,
    share: f64,
    /// The smallest RTT of the packets sent in each recent span of send
    /// times, oldest first. In `queue_at` a span covers up to the next span's
    /// start, but at most a smoothed RTT past its own end. With the
    /// quarter-RTT neighbour window that lets a span judge a lost packet sent
    /// up to about 1.25 smoothed RTTs after the span's end (1.4 after its
    /// start), so after a longer idle gap a span from before the gap does not
    /// judge a loss after it. Ending each span at its own end instead left
    /// gaps between spans that a lost packet's neighbours often fell into:
    /// 8 MiB at 5% loss with 30 ms of jitter at 300 ms took over 15 s in 7 of
    /// 46 lab runs, against 2 of 32 with this rule.
    sends: VecDeque<Span>,
    /// Losses passed to the inner controller, and ignored.
    pub(crate) passed: u64,
    pub(crate) ignored: u64,
}

impl GateState {
    /// An acknowledgement of `bytes` sent at `sent`, with quinn's smoothed
    /// RTT `srtt`.
    pub(crate) fn on_ack(&mut self, now: Instant, sent: Instant, bytes: u64, srtt: Duration) {
        let sample = now.saturating_duration_since(sent);
        self.min_rtt.update(now, sample);
        self.srtt = Some(srtt);
        self.roll(now);
        let paired = self.record_send(sent, sample);
        let near = Near {
            rtt: sample,
            paired,
        };
        self.round_min = Some(self.round_min.map_or(near, |m| m.with(near)));
        self.round_acked += bytes;
    }

    /// A loss of `lost_bytes`, the last of them sent at `sent`; returns
    /// whether it counts as congestion.
    #[cfg(test)]
    pub(crate) fn on_loss(
        &mut self,
        now: Instant,
        sent: Instant,
        lost_bytes: u64,
        persistent: bool,
    ) -> Verdict {
        self.on_loss_judged(now, sent, lost_bytes, persistent).0
    }

    /// [`Self::on_loss`], with what the verdict was judged from when it was
    /// judged by the queue (`Queue` or `Ignored`).
    pub(crate) fn on_loss_judged(
        &mut self,
        now: Instant,
        sent: Instant,
        lost_bytes: u64,
        persistent: bool,
    ) -> (Verdict, Option<Estimate>) {
        self.roll(now);
        self.round_lost += lost_bytes;
        let judged = self.judge(sent, lost_bytes, persistent);
        if judged.0 == Verdict::Ignored {
            self.ignored += 1;
        } else {
            self.passed += 1;
        }
        judged
    }

    /// The smallest RTT over the last [`MIN_RTT_WINDOW`].
    pub(crate) fn min_rtt(&self) -> Option<Duration> {
        self.min_rtt.get()
    }

    /// The queue the path shows: the smallest RTT sample over this round and
    /// the last, without the peer's acknowledgement delay, less the minimum
    /// RTT.
    #[cfg(test)]
    pub(crate) fn queue(&self) -> Option<Duration> {
        Some(
            self.near_round()?
                .without_ack_delay()
                .saturating_sub(self.min_rtt()?),
        )
    }

    fn near_round(&self) -> Option<Near> {
        match (self.round_min, self.last_round_min) {
            (Some(a), Some(b)) => Some(a.with(b)),
            (a, b) => a.or(b),
        }
    }

    /// The queue around `sent`: the smallest RTT of the packets sent near it
    /// (see the module docs), without the peer's acknowledgement delay, less
    /// the minimum RTT. `None` when no span near it is kept.
    #[cfg(test)]
    pub(crate) fn queue_at(&self, sent: Instant) -> Option<Duration> {
        Some(
            self.near_at(sent)?
                .without_ack_delay()
                .saturating_sub(self.min_rtt()?),
        )
    }

    fn near_at(&self, sent: Instant) -> Option<Near> {
        let srtt = self.srtt?;
        let window = (srtt / NEAR_WINDOW_FRACTION).max(NEAR_WINDOW_MIN);
        let (from, to) = (sent.checked_sub(window).unwrap_or(sent), sent + window);
        let mut near: Option<Near> = None;
        let mut prev_near = false;
        for (i, span) in self.sends.iter().enumerate() {
            // A span covers up to the next one, but never more than a
            // smoothed RTT past its own end. With the neighbour window, a
            // loss sent up to about 1.25 smoothed RTTs after the span's end
            // can still be judged by it, so it does not reach across a
            // longer idle gap.
            let reach = span.end + srtt;
            let end = self
                .sends
                .get(i + 1)
                .map_or(reach, |next| next.start.min(reach));
            let is_near = span.start <= to && end > from;
            if is_near {
                let this = Near {
                    rtt: span.rtt,
                    paired: span.paired || (span.pairs_prev && prev_near),
                };
                near = Some(near.map_or(this, |n| n.with(this)));
            }
            prev_near = is_near;
        }
        near
    }

    /// Keep `sample` as the RTT of a packet sent at `sent`; returns whether
    /// the span it went to holds a pair.
    fn record_send(&mut self, sent: Instant, sample: Duration) -> bool {
        let width = self
            .srtt
            .map_or(BUCKET_MIN, |srtt| (srtt / 8).max(BUCKET_MIN));
        match self.sends.back_mut() {
            Some(span) if sent >= span.start && sent < span.end => {
                span.add(sent, sample);
                span.paired
            }
            Some(span) if sent < span.start => {
                // Acknowledged out of order: the span it was sent in, if kept.
                match self
                    .sends
                    .iter_mut()
                    .rev()
                    .find(|s| s.start <= sent && sent < s.end)
                {
                    Some(span) => {
                        span.add(sent, sample);
                        span.paired
                    }
                    None => false,
                }
            }
            _ => {
                if self.sends.len() == SEND_BUCKETS {
                    self.sends.pop_front();
                }
                let span = Span::new(sent, width, sample, self.sends.back());
                let paired = span.pairs_prev;
                self.sends.push_back(span);
                paired
            }
        }
    }

    /// The smoothed share of bytes lost per round trip.
    #[cfg(test)]
    pub(crate) fn loss_share(&self) -> f64 {
        self.share
    }

    fn judge(
        &self,
        sent: Instant,
        lost_bytes: u64,
        persistent: bool,
    ) -> (Verdict, Option<Estimate>) {
        if persistent {
            return (Verdict::Persistent, None);
        }
        if lost_bytes == 0 {
            return (Verdict::Ecn, None);
        }
        if self.share >= LOSS_SHARE_CEILING {
            return (Verdict::LossShare, None);
        }
        let (near, round) = match self.near_at(sent) {
            Some(near) => (Some(near), false),
            None => (self.near_round(), true),
        };
        let (Some(near), Some(min_rtt)) = (near, self.min_rtt()) else {
            return (Verdict::NoSample, None);
        };
        let queue = near.without_ack_delay().saturating_sub(min_rtt);
        let threshold = queue_threshold(min_rtt);
        let estimate = Estimate {
            ratio: queue.as_secs_f64() / threshold.as_secs_f64(),
            sparse: !near.paired,
            round,
        };
        let verdict = if queue >= threshold {
            Verdict::Queue
        } else {
            Verdict::Ignored
        };
        (verdict, Some(estimate))
    }

    /// Start a new round once a smoothed RTT has passed since this one began.
    fn roll(&mut self, now: Instant) {
        let round = self.srtt.unwrap_or(DEFAULT_ROUND);
        if let Some(start) = self.round_start {
            if now.saturating_duration_since(start) < round {
                return;
            }
        }
        // Bytes of a round too small to judge carry into the next, so the
        // share keeps moving when the window is small: a share above the
        // ceiling would otherwise never come down once Cubic's window fell
        // below [`SHARE_MIN_BYTES`].
        let total = self.round_acked + self.round_lost;
        if total >= SHARE_MIN_BYTES {
            let share = self.round_lost as f64 / total as f64;
            self.share = (1.0 - SHARE_GAIN) * self.share + SHARE_GAIN * share;
            self.round_acked = 0;
            self.round_lost = 0;
        }
        self.round_start = Some(now);
        if self.round_min.is_some() {
            self.last_round_min = self.round_min.take();
        }
    }
}

/// A controller that passes losses to `inner` only through the gate (see the
/// module docs). Everything else is `inner`'s.
pub(crate) struct LossGate {
    inner: Box<dyn Controller>,
    pub(crate) state: GateState,
    verdicts: Arc<GateVerdicts>,
}

impl LossGate {
    pub(crate) fn new(inner: Box<dyn Controller>) -> Self {
        Self {
            inner,
            state: GateState::default(),
            verdicts: Arc::default(),
        }
    }

    /// The connection's verdict counts, shared with every clone.
    pub(crate) fn verdicts(&self) -> Arc<GateVerdicts> {
        self.verdicts.clone()
    }

    /// Whether the controller inside is a `C`.
    #[cfg(test)]
    pub(crate) fn wraps<C: Controller + 'static>(&self) -> bool {
        let inner: &dyn Any = &*self.inner.clone_box().into_any();
        inner.is::<C>()
    }
}

impl Controller for LossGate {
    fn on_sent(&mut self, now: Instant, bytes: u64, last_packet_number: u64) {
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
        self.state.on_ack(now, sent, bytes, rtt.get());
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
        let (verdict, estimate) =
            self.state
                .on_loss_judged(now, sent, lost_bytes, is_persistent_congestion);
        self.verdicts.record(verdict, estimate);
        if verdict != Verdict::Ignored {
            self.inner
                .on_congestion_event(now, sent, is_persistent_congestion, lost_bytes);
        }
    }

    fn on_mtu_update(&mut self, new_mtu: u16) {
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
            state: self.state.clone(),
            verdicts: self.verdicts.clone(),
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
mod tests;
