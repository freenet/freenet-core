//! FloorGate: a loss filter in front of Cubic that does not pass the path's
//! measured random-loss floor to Cubic as congestion (#6641).
//!
//! # Why
//!
//! Cubic takes every loss as congestion. A home path that drops 2% of packets
//! at random keeps Cubic's window at a few datagrams, so an 8 MiB transfer at
//! 50 ms RTT took 42 s in the lab (5%: 69 s). The production loss gate
//! ([`super::loss_gate::LossGate`]) ignores a loss when it sees no queue, which
//! is fast without jitter but loses its gain under 10 ms of jitter, takes about
//! 80% of a shared CoDel link and lets a policer drop 21% of what it sends.
//! FloorGate measures how much loss the path has with an empty queue and
//! excuses only that much, so its worst case is Cubic on a path with
//! `p0 * sent + margin` less loss.
//!
//! # Mechanism
//!
//! Built on the freenet-quinn `Controller` API alone: per-packet sends and
//! acknowledgements, plus quinn's per-event `(newest lost send time, lost
//! bytes)`. There is no per-packet loss callback.
//!
//! 1. **Rounds**: sends are bucketed by send time into rounds one smoothed RTT
//!    wide (at least [`MIN_ROUND_WIDTH`]). Each acknowledgement adds an RTT
//!    sample to the round its packet was sent in, and each loss event adds
//!    its lost bytes to the round of its newest lost packet. Sent and lost
//!    are counted in bytes and read as full-size datagrams (bytes / MTU), so
//!    loss and sent share one unit: quinn reports lost bytes of
//!    ack-eliciting packets only, and a small ACK-only datagram, which
//!    quinn also passes to `on_sent`, adds only its own bytes to the sent
//!    side rather than a whole packet. A round is judged once it is
//!    [`FINAL_LAG_RTTS`] smoothed RTTs past its end, so its losses have been
//!    detected, and only inside `on_end_acks` or a congestion event, never
//!    in the middle of a batch of acknowledgements.
//! 2. **Empty-queue round**: at least [`MIN_ROUND_SAMPLES`] RTT samples, and
//!    the round's median RTT within `thr` of the lowest round median judged in
//!    the last [`WINDOW`], where `thr = clamp(min_rtt * THR_FRAC_PERMILLE /
//!    1000, THR_MIN, THR_MAX)` and `min_rtt` is the windowed minimum sample
//!    (1 s chunks over [`WINDOW`]). Comparing round medians with each other,
//!    not with a minimum sample, cancels steady jitter. [`THR_MAX`] is below
//!    CoDel's 5 ms target, so a CoDel queue at its target reads as a queue.
//!    The median must also be within [`LONG_SLACK`] of the lowest round
//!    median judged in the last [`LONG_WINDOW`] (5 minutes): a queue that
//!    builds and then stays flat for longer than [`WINDOW`] (a drop-tail
//!    buffer another flow keeps full) would otherwise become the windowed
//!    reference, and its overflow drops would read as random loss. The long
//!    reference forgets too, so a lasting rise in the base RTT (a route
//!    change, Wi-Fi to cellular) stops every round reading busy once
//!    [`LONG_WINDOW`] has passed; until then such a connection runs as
//!    Cubic, as the loss gate does after the same rise. A queue that stays
//!    flat for longer than [`LONG_WINDOW`], or that already stands when the
//!    connection starts, has no lower median to compare with and is not
//!    detected (see the `a_queue_standing_from_the_start_is_not_detected`
//!    test): its overflow drops then set `p0`, at most [`CEIL_PERMILLE`].
//! 3. **`p0`**: lost over sent packets in empty-queue rounds only, forgotten
//!    by [`DECAY_PERMILLE`] per empty round. Zero until [`MIN_PKTS`]
//!    (forgotten) packets have been seen, capped at [`CEIL_PERMILLE`], and
//!    zero when no empty round has been judged for [`STALE`]. The totals
//!    start again from zero when an empty round follows a gap longer than
//!    [`STALE`] (idle, or a path change), and nothing is folded while the
//!    policer veto holds.
//! 4. **Budget**: per round, losses are excused up to
//!    `p0 * sent + Z * sqrt(p0 * sent)` packets ([`Z_MILLI`]); the rest goes
//!    to Cubic as a congestion event of the unexcused share of the lost
//!    bytes. Cubic cuts its window once per recovery period whatever the
//!    byte count, so any excess at all is a full Cubic decrease: "partial"
//!    means part of the event was counted against the budget, not that
//!    Cubic responds in proportion. In
//!    a small round the margin is a large share (2 of 10 at `p0` 6%); a
//!    tighter `2 * p0 * sent + 1` cap was measured and rejected (it doubled
//!    completion time at 2% random loss in the lab, and still allowed 2 of
//!    10). Persistent congestion, an event with no lost
//!    bytes (an ECN mark) and a loss in a round no longer kept always pass
//!    untouched.
//! 5. **Policer veto**: a one-sided Mann-Whitney test of lost against
//!    delivered packets by the window they were sent at, over the last
//!    [`VETO_SAMPLES`]. A policer drops what is sent above its rate, so its
//!    losses sit at the top of the window. At z >= [`VETO_Z_MILLI`] `p0` is
//!    held at zero for [`VETO_HOLD`] and the empty-round totals are cleared.
//! 6. **Queue-correlation cap**: a Mann-Whitney test of loss against the round
//!    median RTT over the rounds of the window. Random loss does not depend on
//!    the RTT; AQM and drop-tail drops cluster in rounds the queue has raised,
//!    even when jitter blurs the empty-queue test. At z >= [`QCORR_Z_MILLI`]
//!    `p0` is capped at the loss rate of the lowest-RTT [`QLOW_PERMILLE`] of
//!    packets, or zero if those hold fewer than [`MIN_PKTS`]. In the lab this
//!    took the excused queue drops on CoDel plus jitter from 14-34 per run to
//!    0-13. "Excuse only in rounds that already look empty" was tried in its
//!    place and removed the whole gain under jitter: do not substitute it.
//!
//! Every decision is counted per connection ([`FloorCounts`]) and reported per
//! transfer and per node, with `p0` as of the latest judged round or loss
//! event.
//!
//! # Memory
//!
//! Per connection: [`SENDS_KEPT`] send records (16 bytes each), at most
//! [`MAX_ROUNDS_KEPT`] rounds (RTT samples are freed when a round is judged,
//! an unjudged round keeps at most [`MAX_ROUND_SAMPLES`], and all unjudged
//! rounds together at most [`MAX_HELD_SAMPLES`]), at most [`MAX_HISTORY`]
//! judged-round medians, [`VETO_SAMPLES`] veto samples and the chunks of the
//! long reference: [`FLOOR_GATE_STATE_BYTES`] at most, allocator rounding
//! included. The queue-correlation test and the veto also build short-lived
//! vectors while they run (tens of KB), freed before the call returns and
//! not counted in that bound.
//!
//! A node runs at most [`FloorSlots`] FloorGates at once, a pool sized from
//! its QUIC connection cap and `quic-floor-gate-percent`
//! ([`floor_slots_for`]) and paid for out of the QUIC buffer budget
//! (`quic::config::quic_window_budget_for`). A connection selected for
//! FloorGate that finds the pool empty runs the loss gate instead.
//!
//! The constants are those of the lab candidate measured in #6641 (runs4,
//! the queue-correlation cap), plus [`LONG_WINDOW`]. Changing one needs the
//! lab matrix rerun (`scripts/lab_floor_matrix.sh` on the `lab/floor-gate`
//! branch) and the regression rows (`scripts/lab_floor_regression.sh` on the
//! `lab/floor-gate-regression-v2` branch, with this file copied in).

use std::any::Any;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use quinn::congestion::{Controller, ControllerMetrics};

/// The share of connections, in percent, that run FloorGate when
/// `quic-floor-gate-percent` is not set.
pub(crate) const DEFAULT_ROLLOUT_PERCENT: u8 = 10;

/// How far back the minimum RTT, the round medians and the queue-correlation
/// history reach.
pub(crate) const WINDOW: Duration = Duration::from_secs(10);
/// Lowest empty-queue threshold.
pub(crate) const THR_MIN: Duration = Duration::from_millis(2);
/// Highest empty-queue threshold: below CoDel's 5 ms target.
pub(crate) const THR_MAX: Duration = Duration::from_millis(4);
/// Empty-queue threshold as a share of the minimum RTT, per mille.
pub(crate) const THR_FRAC_PERMILLE: u32 = 50;
/// RTT samples a round needs to be judged empty.
pub(crate) const MIN_ROUND_SAMPLES: u32 = 4;
/// What an empty round keeps of the earlier totals, per mille.
pub(crate) const DECAY_PERMILLE: u32 = 970;
/// Packets (after forgetting) before `p0` is used; also the fewest packets
/// in the lowest-RTT rounds for the queue-correlation cap to keep `p0`.
pub(crate) const MIN_PKTS: f64 = 100.0;
/// Highest `p0`, per mille.
pub(crate) const CEIL_PERMILLE: u32 = 60;
/// Margin over the expected random losses, in standard deviations, x1000.
pub(crate) const Z_MILLI: u32 = 3000;
/// `p0` is zero once no empty round has been judged for this long.
pub(crate) const STALE: Duration = Duration::from_secs(10);
/// A round is judged this many smoothed RTTs after it ends.
pub(crate) const FINAL_LAG_RTTS: u32 = 2;
/// Policer veto threshold, z x1000.
pub(crate) const VETO_Z_MILLI: u32 = 3500;
/// How long a veto holds `p0` at zero.
pub(crate) const VETO_HOLD: Duration = Duration::from_secs(20);
/// Lost samples (veto) or lost packets (queue correlation) a test needs.
pub(crate) const MIN_LOST: usize = 8;
/// Delivered samples the veto needs.
const VETO_MIN_DELIVERED: usize = 16;
/// Veto samples kept, lost and delivered together.
pub(crate) const VETO_SAMPLES: usize = 384;
/// Queue-correlation threshold, z x1000.
pub(crate) const QCORR_Z_MILLI: u32 = 3000;
/// Rounds the queue-correlation test needs.
const QCORR_MIN_ROUNDS: usize = 8;
/// Share of packets in the lowest-RTT rounds that sets the capped floor, per
/// mille.
pub(crate) const QLOW_PERMILLE: u32 = 250;
/// The queue-correlation test runs on about this many packet samples (scaled
/// down by error diffusion).
const QCORR_SAMPLES: f64 = 1500.0;

/// Narrowest round.
pub(crate) const MIN_ROUND_WIDTH: Duration = Duration::from_millis(10);
/// Round width before the first RTT sample.
const FIRST_ROUND_WIDTH: Duration = Duration::from_millis(100);
/// Judged rounds kept; older judged rounds are dropped.
const MAX_ROUNDS: usize = 256;
/// Rounds kept whether judged or not: a round that was never judged (no
/// acknowledgement or loss event came after it for a long time) is dropped
/// past this.
pub(crate) const MAX_ROUNDS_KEPT: usize = 2 * MAX_ROUNDS;
/// RTT samples kept per round.
pub(crate) const MAX_ROUND_SAMPLES: usize = 512;
/// Send records kept for the veto's window lookup.
pub(crate) const SENDS_KEPT: usize = 8192;
/// Judged round medians (and queue-correlation rows) kept within [`WINDOW`]:
/// a round is at least [`MIN_ROUND_WIDTH`] wide, so [`WINDOW`] holds at most
/// 1000 judged rounds.
pub(crate) const MAX_HISTORY: usize = 1024;
const _: () = assert!(
    MAX_HISTORY as u128 * MIN_ROUND_WIDTH.as_nanos() >= WINDOW.as_nanos(),
    "the history must hold a whole window of the narrowest rounds"
);

/// A round reads as empty only if its median is within this of the lowest
/// round median judged in the last [`LONG_WINDOW`]. Above `THR_MAX` so
/// steady jitter, which moves every round median together, still cancels,
/// and below the queueing a buffer someone else keeps full usually adds; a
/// standing queue under it still reads as empty.
pub(crate) const LONG_SLACK: Duration = Duration::from_millis(10);

/// How long the reference for [`LONG_SLACK`] remembers a round median. Long
/// against [`WINDOW`], so a queue has to stand flat for this long before it
/// becomes the reference; short against a connection's life, so a lasting
/// rise in the base RTT stops every round reading busy after it (a
/// remembered median is dropped between this and this plus [`LONG_CHUNK`]
/// after it was judged).
pub(crate) const LONG_WINDOW: Duration = Duration::from_secs(300);
/// The long reference keeps one minimum per chunk this long.
pub(crate) const LONG_CHUNK: Duration = Duration::from_secs(15);
/// Long-reference chunks kept: a whole [`LONG_WINDOW`] and the one being
/// filled.
const LONG_CHUNKS_KEPT: usize = (LONG_WINDOW.as_secs() / LONG_CHUNK.as_secs()) as usize + 1;

/// RTT samples all unjudged rounds may hold together; past it a sample is
/// not kept. Samples arrive only with acknowledgements, each batch of which
/// judges every round past the lag, so normally only the rounds within
/// [`FINAL_LAG_RTTS`] plus one round wide of the latest acknowledgement hold
/// any: about four rounds, a quarter of this, when the RTT is steady. The
/// cap makes the bound hold whatever the RTT does between rounds.
pub(crate) const MAX_HELD_SAMPLES: usize = 4 * (FINAL_LAG_RTTS as usize + 2) * MAX_ROUND_SAMPLES;

/// A bound on one controller's own state, not counting the controller it
/// wraps. Each queue is popped before it is pushed past its length, so its
/// allocation stays at the next power of two of that length; a round's
/// sample vector may be up to twice its length.
pub(crate) const FLOOR_GATE_STATE_BYTES: usize = SENDS_KEPT.next_power_of_two()
    * std::mem::size_of::<(u64, u64)>()
    + MAX_ROUNDS_KEPT.next_power_of_two() * std::mem::size_of::<Round>()
    + 2 * MAX_HELD_SAMPLES * std::mem::size_of::<u32>()
    + MAX_HISTORY.next_power_of_two()
        * (std::mem::size_of::<(Instant, u32)>() + std::mem::size_of::<HistRow>())
    + VETO_SAMPLES.next_power_of_two() * std::mem::size_of::<Sample>()
    + MIN_CHUNKS_KEPT.next_power_of_two() * std::mem::size_of::<(Instant, Duration)>()
    + LONG_CHUNKS_KEPT.next_power_of_two() * std::mem::size_of::<(Instant, u32)>();

/// 1 s chunks of the minimum RTT kept: [`WINDOW`] of them and the one being
/// filled.
const MIN_CHUNKS_KEPT: usize = WINDOW.as_secs() as usize + 1;

/// The telemetry labels of [`FloorCounts`] (`quic_floor_<label>`, and
/// `floor_<label>` in a transfer's `gate_verdicts`), in index order.
pub(crate) const FLOOR_LABELS: [&str; FLOOR_COUNTS] = [
    "excused",
    "partial",
    "passed",
    "untouched",
    "veto",
    "qcorr_cap",
    "empty_rounds",
    "busy_rounds",
];

/// The number of [`FloorCounts`] counters.
pub(crate) const FLOOR_COUNTS: usize = 8;

/// What FloorGate did, counted where it decided.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FloorEvent {
    /// A loss event excused in full: nothing reached Cubic.
    Excused = 0,
    /// Part excused, the rest passed to Cubic.
    Partial = 1,
    /// No budget left: passed to Cubic whole.
    Passed = 2,
    /// Passed to Cubic untouched without consulting the budget: persistent
    /// congestion, an ECN mark (no lost bytes) or a round no longer kept.
    Untouched = 3,
    /// The policer veto fired (counted once per hold, not per renewal).
    Veto = 4,
    /// The queue-correlation cap lowered `p0` for a loss event.
    QcorrCap = 5,
    /// A round judged with an empty queue.
    EmptyRound = 6,
    /// A round judged with a queue (or too few samples).
    BusyRound = 7,
}

/// A connection's FloorGate decisions since it started, and `p0` at the
/// latest loss event. Shared by the controller and its clones (quinn's
/// `Connection::congestion_state`), so the path's report and a transfer's
/// telemetry read the live counts.
#[derive(Debug, Default)]
pub(crate) struct FloorCounts {
    counts: [AtomicU64; FLOOR_COUNTS],
    p0_ppm: AtomicU64,
}

impl FloorCounts {
    fn record(&self, event: FloorEvent) {
        self.counts[event as usize].fetch_add(1, Ordering::Relaxed);
        FG_COUNTS[event as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// The counts so far, in the order of [`FLOOR_LABELS`].
    pub(crate) fn read(&self) -> [u64; FLOOR_COUNTS] {
        std::array::from_fn(|i| self.counts[i].load(Ordering::Relaxed))
    }

    /// `p0` as of the latest judged round or loss event, in parts per
    /// million.
    pub(crate) fn p0_ppm(&self) -> u64 {
        self.p0_ppm.load(Ordering::Relaxed)
    }
}

/// The node's pool of FloorGate slots: at most [`Self::capacity`] FloorGates
/// hold state at once, so their memory is bounded by the pool, not by the
/// number of connections. A connection selected for FloorGate that finds no
/// slot runs the loss gate and is counted ([`Self::refused`]).
#[derive(Debug)]
pub(crate) struct FloorSlots {
    capacity: usize,
    used: AtomicUsize,
    refused: AtomicU64,
}

/// One FloorGate's place in [`FloorSlots`], given back when the last clone
/// of that FloorGate is dropped (it lives in the shared state).
#[derive(Debug)]
pub(crate) struct FloorSlot(Arc<FloorSlots>);

impl Drop for FloorSlot {
    fn drop(&mut self) {
        self.0.used.fetch_sub(1, Ordering::AcqRel);
    }
}

impl FloorSlots {
    pub(crate) fn new(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            capacity,
            used: AtomicUsize::new(0),
            refused: AtomicU64::new(0),
        })
    }

    /// A slot, or `None` (counted) when all are taken.
    pub(crate) fn try_take(self: &Arc<Self>) -> Option<FloorSlot> {
        let taken = self
            .used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                (used < self.capacity).then_some(used + 1)
            })
            .is_ok();
        if taken {
            Some(FloorSlot(self.clone()))
        } else {
            self.refused.fetch_add(1, Ordering::Relaxed);
            None
        }
    }

    pub(crate) fn capacity(&self) -> usize {
        self.capacity
    }

    #[cfg(test)]
    pub(crate) fn in_use(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }

    /// Connections selected for FloorGate that found the pool empty.
    #[cfg(test)]
    pub(crate) fn refused(&self) -> u64 {
        self.refused.load(Ordering::Relaxed)
    }
}

/// The FloorGate slots of a node whose QUIC connection cap is `cap` and that
/// selects `percent` of its connections: none at 0, otherwise twice the
/// expected number of selected connections at the cap (the hash spreads
/// them, so the share at any moment varies), and never more than the cap.
pub(crate) fn floor_slots_for(cap: usize, percent: u8) -> usize {
    if percent == 0 {
        return 0;
    }
    let expected = (cap * usize::from(percent.min(100))).div_ceil(100);
    (2 * expected).min(cap)
}

#[derive(Clone, Debug)]
struct Round {
    start: Instant,
    width: Duration,
    /// Bytes of every datagram sent in the round, ACK-only ones included
    /// (quinn does not say which those are; they are small).
    sent_bytes: u64,
    /// Acknowledged packets: quinn acknowledges ack-eliciting packets only.
    acked: u32,
    /// RTT samples in microseconds (the first [`MAX_ROUND_SAMPLES`]); freed
    /// when the round is judged.
    rtts: Vec<u32>,
    /// Lost and excused, in full-size datagrams (bytes / MTU).
    lost: f64,
    excused: f64,
    judged: bool,
}

#[derive(Clone, Copy, Debug)]
struct Sample {
    window: u64,
    lost: bool,
}

/// A judged round for the queue-correlation test.
#[derive(Clone, Copy, Debug)]
struct HistRow {
    at: Instant,
    median_us: u32,
    /// In full-size datagrams, as [`Round::lost`].
    sent: f32,
    lost: f32,
}

/// The result of the queue-correlation test.
#[derive(Clone, Copy, Debug)]
struct Qcorr {
    correlated: bool,
    /// Loss rate of the lowest-RTT rounds holding [`QLOW_PERMILLE`] of the
    /// packets.
    low_rate: f64,
    /// Packets in those rounds.
    low_packets: f64,
}

/// FloorGate around `inner` (Cubic). See the module docs.
///
/// Its clones (quinn's `Connection::congestion_state`, read on every budget
/// tick and acknowledgement sample) share the state rather than copy it: the
/// history is up to [`FLOOR_GATE_STATE_BYTES`], and only quinn's own instance is ever
/// driven.
pub(crate) struct FloorGate {
    inner: Box<dyn Controller>,
    state: Arc<Mutex<FloorState>>,
    counts: Arc<FloorCounts>,
}

/// FloorGate's state and decisions, apart from the controller it wraps, so
/// tests can drive it without quinn's `RttEstimator` (which only quinn
/// builds).
pub(crate) struct FloorState {
    counts: Arc<FloorCounts>,
    /// Send times are kept as nanoseconds since this.
    base: Instant,
    srtt: Option<Duration>,
    /// 1 s chunks of the minimum RTT sample, oldest first.
    min_chunks: VecDeque<(Instant, Duration)>,
    /// `(judged at, median RTT in microseconds)` of judged rounds.
    medians: VecDeque<(Instant, u32)>,
    /// `(chunk start, lowest round median judged in it)`, in microseconds,
    /// over the last [`LONG_WINDOW`], oldest first.
    long_mins: VecDeque<(Instant, u32)>,
    rounds: VecDeque<Round>,
    /// The rounds before this index are judged: rounds are judged oldest
    /// first, so the judged ones are always a prefix.
    judged_prefix: usize,
    /// RTT samples held by unjudged rounds ([`MAX_HELD_SAMPLES`]).
    held_samples: usize,
    /// Forgotten packets sent and lost over empty rounds.
    e_sent: f64,
    e_lost: f64,
    /// The end of the newest empty round folded into the totals (a round is
    /// judged `FINAL_LAG_RTTS` after it ends, so `p0` goes stale that much
    /// sooner than `STALE` after the last empty round is judged).
    last_empty: Option<Instant>,
    veto_until: Option<Instant>,
    hist: VecDeque<HistRow>,
    qcorr: Option<Qcorr>,
    /// The largest datagram, in bytes: the unit sent and lost are counted in.
    mtu: f64,
    /// `(send time as nanoseconds since base, Cubic's window then)`.
    sends: VecDeque<(u64, u64)>,
    samples: VecDeque<Sample>,
    /// The pool place this FloorGate holds; `None` in estimator tests.
    _slot: Option<FloorSlot>,
}

impl FloorGate {
    pub(crate) fn new(inner: Box<dyn Controller>, now: Instant, mtu: u16, slot: FloorSlot) -> Self {
        let mut state = FloorState::new(now, mtu);
        state._slot = Some(slot);
        Self {
            inner,
            counts: state.counts.clone(),
            state: Arc::new(Mutex::new(state)),
        }
    }

    /// The decision counts every clone shares.
    pub(crate) fn counts(&self) -> Arc<FloorCounts> {
        self.counts.clone()
    }
}

impl FloorState {
    pub(crate) fn new(now: Instant, mtu: u16) -> Self {
        Self {
            counts: Arc::default(),
            base: now,
            srtt: None,
            min_chunks: VecDeque::new(),
            medians: VecDeque::new(),
            long_mins: VecDeque::new(),
            rounds: VecDeque::new(),
            judged_prefix: 0,
            held_samples: 0,
            e_sent: 0.0,
            e_lost: 0.0,
            last_empty: None,
            veto_until: None,
            hist: VecDeque::new(),
            qcorr: None,
            mtu: f64::from(mtu.max(1)),
            sends: VecDeque::new(),
            samples: VecDeque::new(),
            _slot: None,
        }
    }

    /// The decision counts.
    #[cfg(test)]
    pub(crate) fn counts(&self) -> &FloorCounts {
        &self.counts
    }

    fn offset(&self, t: Instant) -> u64 {
        u64::try_from(t.saturating_duration_since(self.base).as_nanos()).unwrap_or(u64::MAX)
    }

    fn note_rtt(&mut self, now: Instant, sample: Duration) {
        while self
            .min_chunks
            .front()
            .is_some_and(|(t, _)| now.saturating_duration_since(*t) > WINDOW)
        {
            self.min_chunks.pop_front();
        }
        match self.min_chunks.back_mut() {
            Some((t, m)) if now.saturating_duration_since(*t) < Duration::from_secs(1) => {
                *m = (*m).min(sample);
            }
            _ => {
                if self.min_chunks.len() >= MIN_CHUNKS_KEPT {
                    self.min_chunks.pop_front();
                }
                self.min_chunks.push_back((now, sample));
            }
        }
    }

    /// Remember a judged round's median in the long reference.
    fn note_long(&mut self, now: Instant, median: u32) {
        while self
            .long_mins
            .front()
            .is_some_and(|(t, _)| now.saturating_duration_since(*t) > LONG_WINDOW)
        {
            self.long_mins.pop_front();
        }
        match self.long_mins.back_mut() {
            Some((t, m)) if now.saturating_duration_since(*t) < LONG_CHUNK => {
                *m = (*m).min(median);
            }
            _ => {
                if self.long_mins.len() >= LONG_CHUNKS_KEPT {
                    self.long_mins.pop_front();
                }
                self.long_mins.push_back((now, median));
            }
        }
    }

    fn threshold(min_rtt: Duration) -> Duration {
        (min_rtt * THR_FRAC_PERMILLE / 1000).clamp(THR_MIN, THR_MAX)
    }

    fn round_index(&self, sent: Instant) -> Option<usize> {
        let i = self.rounds.partition_point(|r| r.start <= sent);
        let i = i.checked_sub(1)?;
        let r = &self.rounds[i];
        (sent < r.start + r.width).then_some(i)
    }

    fn window_at(&self, sent: Instant) -> Option<u64> {
        let at = self.offset(sent);
        let i = self.sends.partition_point(|(t, _)| *t < at);
        match self.sends.get(i) {
            Some((t, w)) if *t == at => Some(*w),
            _ => None,
        }
    }

    fn sample(&mut self, sent: Instant, lost: bool) {
        let Some(window) = self.window_at(sent) else {
            return;
        };
        if self.samples.len() >= VETO_SAMPLES {
            self.samples.pop_front();
        }
        self.samples.push_back(Sample { window, lost });
    }

    fn vetoed(&self, now: Instant) -> bool {
        self.veto_until.is_some_and(|t| now < t)
    }

    /// Judge every round old enough that its losses have been reported.
    fn judge_rounds(&mut self, now: Instant) {
        let Some(srtt) = self.srtt else { return };
        let lag = srtt * FINAL_LAG_RTTS;
        let decay = f64::from(DECAY_PERMILLE) / 1000.0;
        let thr = self
            .min_chunks
            .iter()
            .map(|(_, m)| *m)
            .min()
            .map_or(THR_MIN, Self::threshold);
        let thr_us = u32::try_from(thr.as_micros()).unwrap_or(u32::MAX);
        let long_slack_us = u32::try_from(LONG_SLACK.as_micros()).unwrap_or(u32::MAX);
        let vetoed = self.vetoed(now);
        let mut judged_any = false;
        while self.judged_prefix < self.rounds.len() {
            let r = &mut self.rounds[self.judged_prefix];
            debug_assert!(!r.judged, "the judged rounds are a prefix");
            if now < r.start + r.width + lag {
                break;
            }
            self.judged_prefix += 1;
            r.judged = true;
            judged_any = true;
            let mut rtts = std::mem::take(&mut r.rtts);
            self.held_samples = self.held_samples.saturating_sub(rtts.len());
            let enough = r.acked >= MIN_ROUND_SAMPLES && !rtts.is_empty();
            let median = if enough {
                let mid = rtts.len() / 2;
                *rtts.select_nth_unstable(mid).1
            } else {
                0
            };
            let (sent, lost) = (r.sent_bytes as f64 / self.mtu, r.lost);
            let ended = r.start + r.width;
            // The reference is the lowest round median over the window, this
            // round included, so a steady jitter floor moves it with the
            // round's own median and cancels.
            while self
                .medians
                .front()
                .is_some_and(|(t, _)| now.saturating_duration_since(*t) > WINDOW)
            {
                self.medians.pop_front();
            }
            while self
                .hist
                .front()
                .is_some_and(|row| now.saturating_duration_since(row.at) > WINDOW)
            {
                self.hist.pop_front();
            }
            if enough {
                if self.medians.len() >= MAX_HISTORY {
                    self.medians.pop_front();
                }
                if self.hist.len() >= MAX_HISTORY {
                    self.hist.pop_front();
                }
                self.medians.push_back((now, median));
                self.hist.push_back(HistRow {
                    at: now,
                    median_us: median,
                    sent: sent as f32,
                    lost: lost as f32,
                });
                self.note_long(now, median);
            }
            let ref_median = self.medians.iter().map(|(_, m)| *m).min().unwrap_or(median);
            // A queue that stays flat past the window becomes the windowed
            // reference; the long reference still sees it for LONG_WINDOW.
            let long_ref = self
                .long_mins
                .iter()
                .map(|(_, m)| *m)
                .min()
                .unwrap_or(median);
            let empty = enough
                && median <= ref_median.saturating_add(thr_us)
                && median <= long_ref.saturating_add(long_slack_us);
            if empty {
                self.counts.record(FloorEvent::EmptyRound);
                // A veto has just cleared the totals and says the loss is
                // not random: nothing is learned while it holds.
                if !vetoed {
                    // After idle or a path change, start again rather than
                    // revive totals measured on another path. Measured
                    // between the rounds' own end times, so rounds from
                    // before a gap that are judged after it still count
                    // with the totals they belong to.
                    if self
                        .last_empty
                        .is_none_or(|t| ended.saturating_duration_since(t) > STALE)
                    {
                        self.e_sent = 0.0;
                        self.e_lost = 0.0;
                    }
                    self.e_sent = self.e_sent * decay + sent;
                    self.e_lost = self.e_lost * decay + lost;
                    self.last_empty = Some(self.last_empty.map_or(ended, |t| t.max(ended)));
                }
            } else {
                self.counts.record(FloorEvent::BusyRound);
            }
        }
        // The history changes only when a round is judged.
        if judged_any {
            self.update_qcorr();
            let (p0, _) = self.p0(now);
            self.counts
                .p0_ppm
                .store((p0 * 1e6) as u64, Ordering::Relaxed);
        }
        while self.rounds.len() > MAX_ROUNDS && self.judged_prefix > 0 {
            self.rounds.pop_front();
            self.judged_prefix -= 1;
        }
    }

    /// Test whether loss follows the round RTT (a queue is dropping) and
    /// measure the loss rate of the lowest-RTT rounds.
    fn update_qcorr(&mut self) {
        self.qcorr = None;
        if self.hist.len() < QCORR_MIN_ROUNDS {
            return;
        }
        let total_sent: f64 = self.hist.iter().map(|row| f64::from(row.sent)).sum();
        let total_lost: f64 = self.hist.iter().map(|row| f64::from(row.lost)).sum();
        if total_lost < MIN_LOST as f64 {
            return;
        }
        // The rank test on packets, scaled to about QCORR_SAMPLES samples by
        // error diffusion so its cost does not grow with the send rate.
        let k = (total_sent / QCORR_SAMPLES).max(1.0);
        let (mut carry_l, mut carry_d) = (0.0f64, 0.0f64);
        let mut samples: Vec<(u64, bool)> = Vec::new();
        for row in &self.hist {
            carry_l += f64::from(row.lost) / k;
            carry_d += f64::from((row.sent - row.lost).max(0.0)) / k;
            let (nl, nd) = (carry_l.floor(), carry_d.floor());
            carry_l -= nl;
            carry_d -= nd;
            let m = u64::from(row.median_us);
            samples.extend(std::iter::repeat_n((m, true), nl as usize));
            samples.extend(std::iter::repeat_n((m, false), nd as usize));
        }
        let lost_n = samples.iter().filter(|s| s.1).count();
        if lost_n < 4 || samples.len() - lost_n < 16 {
            return;
        }
        let z = mann_whitney_z(samples.into_iter());
        let correlated = z * 1000.0 >= f64::from(QCORR_Z_MILLI);
        let mut by_median: Vec<(u32, f32, f32)> = self
            .hist
            .iter()
            .map(|row| (row.median_us, row.sent, row.lost))
            .collect();
        by_median.sort_unstable_by_key(|row| row.0);
        let want = total_sent * f64::from(QLOW_PERMILLE) / 1000.0;
        let (mut s_sum, mut l_sum) = (0.0f64, 0.0f64);
        for (_, s, l) in by_median {
            if s_sum >= want {
                break;
            }
            s_sum += f64::from(s);
            l_sum += f64::from(l);
        }
        self.qcorr = Some(Qcorr {
            correlated,
            low_rate: l_sum / s_sum.max(1.0),
            low_packets: s_sum,
        });
    }

    /// The random-loss floor: 0 when unknown, vetoed or stale. The second
    /// value says whether the queue-correlation cap lowered it.
    fn p0(&self, now: Instant) -> (f64, bool) {
        if self.vetoed(now) {
            return (0.0, false);
        }
        let fresh = self
            .last_empty
            .is_some_and(|t| now.saturating_duration_since(t) <= STALE);
        if !fresh || self.e_sent < MIN_PKTS {
            return (0.0, false);
        }
        let p = (self.e_lost / self.e_sent).min(f64::from(CEIL_PERMILLE) / 1000.0);
        match self.qcorr {
            Some(Qcorr {
                correlated: true,
                low_rate,
                low_packets,
            }) => {
                // Loss follows the queue: only the lowest-RTT rounds may set
                // the floor.
                let capped = if low_packets >= MIN_PKTS {
                    p.min(low_rate)
                } else {
                    0.0
                };
                (capped, capped < p)
            }
            _ => (p, false),
        }
    }

    /// Run the rank test over the recent samples; on a significant result
    /// hold `p0` at zero.
    fn check_veto(&mut self, now: Instant) {
        let lost = self.samples.iter().filter(|s| s.lost).count();
        let delivered = self.samples.len() - lost;
        if lost < MIN_LOST || delivered < VETO_MIN_DELIVERED {
            return;
        }
        let z = mann_whitney_z(self.samples.iter().map(|s| (s.window, s.lost)));
        if z * 1000.0 >= f64::from(VETO_Z_MILLI) {
            let fresh = self.veto_until.is_none_or(|t| now >= t);
            self.veto_until = Some(now + VETO_HOLD);
            self.e_sent = 0.0;
            self.e_lost = 0.0;
            self.last_empty = None;
            if fresh {
                self.counts.record(FloorEvent::Veto);
            }
        }
    }

    /// The current floor estimate, for tests.
    #[cfg(test)]
    pub(crate) fn p0_at(&self, now: Instant) -> f64 {
        self.p0(now).0
    }

    /// Whether the policer veto holds `p0` at zero at `now`, for tests.
    #[cfg(test)]
    pub(crate) fn vetoed_at(&self, now: Instant) -> bool {
        self.vetoed(now)
    }

    /// Whether the queue-correlation test reads loss as following the RTT,
    /// for tests.
    #[cfg(test)]
    pub(crate) fn queue_correlated(&self) -> bool {
        self.qcorr.is_some_and(|q| q.correlated)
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

impl FloorState {
    /// A datagram of `bytes` sent at `now`, with the wrapped controller's
    /// window `window`.
    pub(crate) fn on_sent(&mut self, now: Instant, bytes: u64, window: u64) {
        let width = self.srtt.unwrap_or(FIRST_ROUND_WIDTH).max(MIN_ROUND_WIDTH);
        match self.rounds.back_mut() {
            Some(r) if now < r.start + r.width => {
                r.sent_bytes = r.sent_bytes.saturating_add(bytes);
            }
            _ => {
                // A round never judged (nothing came back for it) is dropped
                // past the hard bound; its losses then pass untouched.
                if self.rounds.len() >= MAX_ROUNDS_KEPT
                    && let Some(old) = self.rounds.pop_front()
                {
                    self.held_samples = self.held_samples.saturating_sub(old.rtts.len());
                    self.judged_prefix = self.judged_prefix.saturating_sub(1);
                }
                self.rounds.push_back(Round {
                    start: now,
                    width,
                    sent_bytes: bytes,
                    acked: 0,
                    rtts: Vec::new(),
                    lost: 0.0,
                    excused: 0.0,
                    judged: false,
                });
            }
        }
        let at = self.offset(now);
        if self.sends.back().is_none_or(|(t, _)| *t < at) {
            if self.sends.len() >= SENDS_KEPT {
                self.sends.pop_front();
            }
            self.sends.push_back((at, window));
        }
    }

    /// A datagram sent at `sent` acknowledged at `now`, with quinn's
    /// smoothed RTT `srtt`.
    pub(crate) fn on_ack(&mut self, now: Instant, sent: Instant, srtt: Duration) {
        self.srtt = Some(srtt);
        let sample = now.saturating_duration_since(sent);
        self.note_rtt(now, sample);
        if let Some(i) = self.round_index(sent) {
            let r = &mut self.rounds[i];
            r.acked = r.acked.saturating_add(1);
            if !r.judged && r.rtts.len() < MAX_ROUND_SAMPLES && self.held_samples < MAX_HELD_SAMPLES
            {
                r.rtts
                    .push(u32::try_from(sample.as_micros()).unwrap_or(u32::MAX));
                self.held_samples += 1;
            }
        }
        self.sample(sent, false);
    }

    /// The end of a batch of acknowledgements.
    pub(crate) fn on_end_acks(&mut self, now: Instant) {
        self.judge_rounds(now);
    }

    /// A congestion event: the bytes to pass on to the wrapped controller,
    /// or `None` when the whole event is excused.
    pub(crate) fn on_loss(
        &mut self,
        now: Instant,
        sent: Instant,
        is_persistent_congestion: bool,
        lost_bytes: u64,
    ) -> Option<u64> {
        self.judge_rounds(now);
        let Some(i) = self.round_index(sent).filter(|_| lost_bytes > 0) else {
            self.counts.record(FloorEvent::Untouched);
            return Some(lost_bytes);
        };
        // In full-size datagrams: quinn reports lost bytes of ack-eliciting
        // packets only, so a lost MTU datagram is one whatever was sent
        // before it.
        let lost = lost_bytes as f64 / self.mtu;
        self.rounds[i].lost += lost;
        // Sampled once per lost packet (estimated, at least one), at the
        // newest lost packet's window: the API reports no more. More than the
        // samples kept would only be dropped again. At most VETO_SAMPLES by
        // the clamp.
        let lost_samples = lost.round().clamp(1.0, VETO_SAMPLES as f64) as usize;
        for _ in 0..lost_samples {
            self.sample(sent, true);
        }
        self.check_veto(now);
        let (p0, capped) = self.p0(now);
        self.counts
            .p0_ppm
            .store((p0 * 1e6) as u64, Ordering::Relaxed);
        if capped {
            self.counts.record(FloorEvent::QcorrCap);
        }
        if is_persistent_congestion {
            self.counts.record(FloorEvent::Untouched);
            return Some(lost_bytes);
        }
        let mtu = self.mtu;
        let r = &mut self.rounds[i];
        let mean = p0 * r.sent_bytes as f64 / mtu;
        let allowance = if p0 > 0.0 {
            mean + f64::from(Z_MILLI) / 1000.0 * mean.sqrt()
        } else {
            0.0
        };
        // Whole datagrams of the budget left; never negative.
        let remaining = (allowance - r.excused).floor().max(0.0);
        let excuse = remaining.min(lost);
        r.excused += excuse;
        if excuse >= lost {
            self.counts.record(FloorEvent::Excused);
            return None;
        }
        if excuse <= 0.0 {
            self.counts.record(FloorEvent::Passed);
            return Some(lost_bytes);
        }
        self.counts.record(FloorEvent::Partial);
        // The unexcused share of the lost bytes, at least one byte and at
        // most all of them (excuse < lost here).
        let excess = (lost_bytes as f64 * (lost - excuse) / lost).ceil() as u64;
        Some(excess.clamp(1, lost_bytes))
    }
}

impl Controller for FloorGate {
    fn on_sent(&mut self, now: Instant, bytes: u64, last_packet_number: u64) {
        let window = self.inner.window();
        if FG_MODE.load(Ordering::Relaxed) != 2 {
            self.state.lock().on_sent(now, bytes, window);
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
        if FG_MODE.load(Ordering::Relaxed) != 2 {
            self.state.lock().on_ack(now, sent, rtt.get());
        }
        self.inner.on_ack(now, sent, bytes, app_limited, rtt);
    }

    fn on_end_acks(
        &mut self,
        now: Instant,
        in_flight: u64,
        app_limited: bool,
        largest_packet_num_acked: Option<u64>,
    ) {
        if FG_MODE.load(Ordering::Relaxed) != 2 {
            self.state.lock().on_end_acks(now);
        }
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
        let mode = FG_MODE.load(Ordering::Relaxed);
        let pass = if mode == 2 {
            Some(lost_bytes)
        } else {
            let p = self
                .state
                .lock()
                .on_loss(now, sent, is_persistent_congestion, lost_bytes);
            if mode == 1 { Some(lost_bytes) } else { p }
        };
        if let Some(bytes) = pass {
            self.inner
                .on_congestion_event(now, sent, is_persistent_congestion, bytes);
        }
    }

    fn on_mtu_update(&mut self, new_mtu: u16) {
        self.state.lock().mtu = f64::from(new_mtu.max(1));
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
            counts: self.counts.clone(),
        })
    }

    fn initial_window(&self) -> u64 {
        self.inner.initial_window()
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

/// Lab only: every connection's counts summed, read by the bench.
pub(crate) static FG_COUNTS: [AtomicU64; FLOOR_COUNTS] =
    [const { AtomicU64::new(0) }; FLOOR_COUNTS];
/// Lab only: no knobs in the production port.
pub(crate) static FG_MODE: AtomicU64 = AtomicU64::new(0);
/// Lab only: `LAB_FG_MODE` 0 = production, 1 = estimator runs but every loss
/// passes whole, 2 = estimator skipped (a pure wrapper).
pub(crate) static KNOBS: [(&str, &AtomicU64); 1] = [("MODE", &FG_MODE)];

#[cfg(test)]
mod tests;
