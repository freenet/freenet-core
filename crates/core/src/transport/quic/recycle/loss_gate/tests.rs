use std::time::{Duration, Instant};

use super::{
    ESTIMATE_LABELS, Estimate, GATE_VERDICTS, GateState, GateVerdicts, LOSS_SHARE_CEILING,
    MAX_ACK_DELAY, MIN_RTT_SLOT, MIN_RTT_WINDOW, PAIR_GAP, QUEUE_FLOOR, SEND_BUCKETS, Verdict,
    estimate_bucket, queue_threshold,
};

const MS: Duration = Duration::from_millis(1);

/// Feed `gate` `rounds` round trips of `per_round` acknowledged datagrams
/// on a path of `rtt`, each sample `rtt + queue`, from `start`. Returns the
/// time the next round would start and the send time of the last datagram.
fn steady(
    gate: &mut GateState,
    start: Instant,
    rtt: Duration,
    queue: Duration,
    rounds: u32,
    per_round: u32,
) -> (Instant, Instant) {
    let mut now = start;
    let mut last = start;
    for _ in 0..rounds {
        for i in 0..per_round {
            let at = now + rtt.mul_f64(f64::from(i) / f64::from(per_round));
            let sample = rtt + queue;
            gate.on_ack(at + sample, at, 1200, sample);
            last = at;
        }
        now += rtt + queue;
    }
    (now, last)
}

#[test]
fn the_threshold_is_a_tenth_of_the_rtt_with_a_floor() {
    assert_eq!(queue_threshold(5 * MS), QUEUE_FLOOR);
    assert_eq!(queue_threshold(25 * MS), Duration::from_micros(2500));
    assert_eq!(queue_threshold(800 * MS), 80 * MS);
}

/// The threshold for the 100 ms paths below.
const THRESHOLD_100: Duration = Duration::from_millis(10);

#[test]
fn a_loss_with_no_queue_is_ignored() {
    let mut gate = GateState::default();
    let (now, last) = steady(&mut gate, Instant::now(), 100 * MS, Duration::ZERO, 4, 40);
    assert_eq!(gate.queue_at(last), Some(Duration::ZERO));
    assert_eq!(gate.on_loss(now, last, 1200, false), Verdict::Ignored);
    assert_eq!((gate.passed, gate.ignored), (0, 1));
}

#[test]
fn a_loss_with_a_standing_queue_counts() {
    let mut gate = GateState::default();
    // The minimum is set by the first rounds with no queue, then a queue of
    // 10 ms builds (a tenth of the path's RTT).
    let (now, _) = steady(&mut gate, Instant::now(), 100 * MS, Duration::ZERO, 2, 40);
    let (now, last) = steady(&mut gate, now, 100 * MS, THRESHOLD_100, 3, 40);
    assert_eq!(gate.queue_at(last), Some(THRESHOLD_100));
    assert_eq!(gate.on_loss(now, last, 1200, false), Verdict::Queue);
    assert_eq!((gate.passed, gate.ignored), (1, 0));
}

#[test]
fn a_queue_just_below_the_threshold_does_not_count() {
    let mut gate = GateState::default();
    let (now, _) = steady(&mut gate, Instant::now(), 100 * MS, Duration::ZERO, 2, 40);
    let (now, last) = steady(&mut gate, now, 100 * MS, THRESHOLD_100 - MS / 10, 3, 40);
    assert_eq!(gate.on_loss(now, last, 1200, false), Verdict::Ignored);
}

/// One flow on a shallow buffer fills it and drains it every round: the
/// smallest RTT of the round shows no queue, but the packets sent next to
/// the one the full queue dropped were delayed by it. Judged at the lost
/// packet's send time, the loss counts; judged by the round minimum, as the
/// first version of the gate did, it read as random.
#[test]
fn a_loss_where_an_oscillating_queue_peaked_counts() {
    let mut gate = GateState::default();
    let rtt = 100 * MS;
    let step = rtt / 40;
    let start = Instant::now();
    let (mut peak_sent, mut trough_sent) = (start, start);
    // A datagram every 2.5 ms for 8 round trips. The queue rises from 0 to
    // 20 ms over one round trip and drains over the next, the sawtooth of
    // one Cubic flow on a buffer it overflows at the top.
    for n in 0..320u32 {
        let at = start + step * n;
        let phase = n % 80;
        let rising = if phase < 40 { phase } else { 80 - phase };
        let queue = (20 * MS) * rising / 40;
        gate.on_ack(at + rtt + queue, at, 1200, rtt + 10 * MS);
        if phase == 40 {
            peak_sent = at;
        }
        if phase == 0 {
            trough_sent = at;
        }
    }
    let now = start + step * 320 + rtt;
    assert!(
        gate.queue() < Some(QUEUE_FLOOR),
        "the round minimum shows no queue: {:?}",
        gate.queue()
    );
    assert!(gate.queue_at(peak_sent) >= Some(THRESHOLD_100));
    assert_eq!(gate.on_loss(now, peak_sent, 1200, false), Verdict::Queue);
    // A loss where the same queue was empty is still random.
    assert_eq!(gate.queue_at(trough_sent), Some(Duration::ZERO));
    assert_eq!(
        gate.on_loss(now, trough_sent, 1200, false),
        Verdict::Ignored
    );
}

/// Jitter raises some samples, not all: the smallest RTT near the lost
/// packet is the one the gate reads, so random delay on a path with no
/// queue does not read as a queue.
#[test]
fn jitter_on_some_samples_is_not_a_queue() {
    let mut gate = GateState::default();
    let mut now = Instant::now();
    let rtt = 50 * MS;
    let mut sends = Vec::new();
    for round in 0..6u32 {
        for i in 0..40u32 {
            let at = now + rtt.mul_f64(f64::from(i) / 40.0);
            // Most samples carry 0 to 30 ms of jitter; every fourth none.
            let jitter = if (i + round) % 4 == 0 {
                Duration::ZERO
            } else {
                MS * ((i * 7 + round * 13) % 30)
            };
            gate.on_ack(at + rtt + jitter, at, 1200, rtt + 15 * MS);
            sends.push(at);
        }
        now += rtt + 15 * MS;
    }
    for &sent in &sends[sends.len() - 80..] {
        assert_eq!(gate.queue_at(sent), Some(Duration::ZERO), "{sent:?}");
    }
    assert_eq!(
        gate.on_loss(now, sends[sends.len() - 1], 1200, false),
        Verdict::Ignored
    );
}

/// A lost packet sent before every span the gate keeps is judged by the
/// round minimum instead.
#[test]
fn a_loss_older_than_the_kept_spans_falls_back_to_the_round_minimum() {
    let mut gate = GateState::default();
    let start = Instant::now();
    let (now, _) = steady(&mut gate, start, 100 * MS, Duration::ZERO, 2, 40);
    let (now, _) = steady(&mut gate, now, 100 * MS, THRESHOLD_100, 8, 40);
    assert_eq!(gate.sends.len(), SEND_BUCKETS, "the spans are bounded");
    assert_eq!(gate.queue_at(start), None);
    assert_eq!(gate.on_loss(now, start, 1200, false), Verdict::Queue);
}

/// An acknowledgement that arrives out of order lowers the span its packet
/// was sent in, not the newest one.
#[test]
fn an_out_of_order_acknowledgement_goes_to_its_own_span() {
    let mut gate = GateState::default();
    let rtt = 80 * MS;
    let (now, _) = steady(&mut gate, Instant::now(), rtt, Duration::ZERO, 2, 40);
    let (now, _) = steady(&mut gate, now, rtt, 10 * MS, 3, 40);
    let early = now - 2 * rtt;
    let before = gate.queue_at(early);
    gate.on_ack(early + rtt, early, 1200, rtt);
    assert!(gate.queue_at(early) < before, "{before:?}");
    assert_eq!(gate.sends.back().map(|s| s.rtt), Some(rtt + 10 * MS));
}

/// A span ends where it was made to end, not where the next begins: after
/// an idle gap, the newest span from before the gap does not cover a packet
/// sent after it, so a lost packet of a new burst into a queue is not judged
/// by the RTTs of before the gap.
#[test]
fn a_span_from_before_an_idle_gap_does_not_cover_a_later_loss() {
    let mut gate = GateState::default();
    let rtt = 100 * MS;
    let (now, last) = steady(&mut gate, Instant::now(), rtt, Duration::ZERO, 4, 40);
    let resumed = now + Duration::from_secs(2);
    assert_eq!(gate.queue_at(last), Some(Duration::ZERO));
    assert_eq!(gate.queue_at(resumed), None, "no span covers the new burst");
    // The new burst's first acknowledged packets show a queue; one sent
    // between them is lost.
    for i in 0..10u32 {
        let at = resumed + MS * (2 * i);
        gate.on_ack(at + rtt + THRESHOLD_100, at, 1200, rtt);
    }
    assert_eq!(
        gate.on_loss(resumed + rtt * 2, resumed + 5 * MS, 1200, false),
        Verdict::Queue
    );
}

/// ... while a short gap, under a smoothed RTT, stays covered by the span
/// before it, so a loss in it is still judged by its neighbours.
#[test]
fn a_span_covers_a_gap_shorter_than_a_round_trip() {
    let mut gate = GateState::default();
    let rtt = 100 * MS;
    let (now, _) = steady(&mut gate, Instant::now(), rtt, Duration::ZERO, 4, 40);
    assert_eq!(gate.queue_at(now + 40 * MS), Some(Duration::ZERO));
    assert_eq!(gate.queue_at(now + 3 * rtt), None);
}

/// A span reaches at most a smoothed RTT past its own end, and a loss's
/// neighbours are within a quarter RTT of it, so a span covers a lost packet
/// sent up to about 1.25 to 1.4 smoothed RTTs after the span began. A loss
/// in a burst that starts 1.5 RTTs after the last send before an idle spell
/// is judged by the new burst's RTTs only.
#[test]
fn a_span_does_not_reach_a_loss_one_and_a_half_round_trips_later() {
    let mut gate = GateState::default();
    let rtt = 100 * MS;
    let (_, last) = steady(&mut gate, Instant::now(), rtt, Duration::ZERO, 4, 40);
    let resumed = last + rtt.mul_f64(1.5);
    assert_eq!(
        gate.queue_at(resumed + 5 * MS),
        None,
        "the old span reaches the loss"
    );
    for i in 0..10u32 {
        let at = resumed + MS * (2 * i);
        gate.on_ack(at + rtt + THRESHOLD_100, at, 1200, rtt);
    }
    assert_eq!(
        gate.on_loss(resumed + rtt * 2, resumed + 5 * MS, 1200, false),
        Verdict::Queue
    );
}

/// An ECN congestion mark (quinn passes it with no lost bytes) always
/// reaches Cubic, with no queue and a low loss share.
#[test]
fn an_ecn_mark_always_counts() {
    let mut gate = GateState::default();
    let (now, last) = steady(&mut gate, Instant::now(), 100 * MS, Duration::ZERO, 4, 40);
    assert_eq!(gate.queue_at(last), Some(Duration::ZERO));
    assert_eq!(gate.on_loss(now, last, 0, false), Verdict::Ecn);
    assert_eq!(gate.on_loss(now, last, 1200, false), Verdict::Ignored);
}

#[test]
fn persistent_congestion_always_counts() {
    let mut gate = GateState::default();
    let (now, last) = steady(&mut gate, Instant::now(), 100 * MS, Duration::ZERO, 4, 40);
    assert_eq!(gate.on_loss(now, last, 1200, true), Verdict::Persistent);
}

#[test]
fn a_loss_before_any_rtt_sample_counts() {
    let mut gate = GateState::default();
    let now = Instant::now();
    assert_eq!(gate.on_loss(now, now, 1200, false), Verdict::NoSample);
}

/// A path losing a quarter of what it sends is pushed too hard, or
/// policed, whatever the queue says: every loss then counts.
#[test]
fn a_heavy_loss_share_counts_with_no_queue() {
    let mut gate = GateState::default();
    let rtt = 100 * MS;
    let mut now = Instant::now();
    let mut verdicts = Vec::new();
    for _ in 0..12 {
        for i in 0..30u32 {
            let at = now + rtt.mul_f64(f64::from(i) / 30.0);
            gate.on_ack(at + rtt, at, 1200, rtt);
        }
        // 15 datagrams lost against 30 acknowledged: a third.
        for _ in 0..15 {
            verdicts.push(gate.on_loss(now + rtt, now, 1200, false));
        }
        now += rtt;
    }
    assert!(
        gate.loss_share() >= LOSS_SHARE_CEILING,
        "{}",
        gate.loss_share()
    );
    assert_eq!(verdicts.last(), Some(&Verdict::LossShare));
    assert_eq!(verdicts.first(), Some(&Verdict::Ignored));
}

/// 15% random loss stays below the share ceiling, so it stays ignored.
#[test]
fn fifteen_percent_loss_stays_under_the_share_ceiling() {
    let mut gate = GateState::default();
    let rtt = 100 * MS;
    let mut now = Instant::now();
    for _ in 0..40 {
        for i in 0..85u32 {
            let at = now + rtt.mul_f64(f64::from(i) / 85.0);
            gate.on_ack(at + rtt, at, 1200, rtt);
        }
        for _ in 0..15 {
            assert_eq!(gate.on_loss(now + rtt, now, 1200, false), Verdict::Ignored);
        }
        now += rtt;
    }
    assert!(
        (gate.loss_share() - 0.15).abs() < 0.02,
        "{}",
        gate.loss_share()
    );
}

/// A round with too few datagrams does not move the share on its own: one
/// loss in a window of 8 is not a 12% loss rate.
#[test]
fn small_rounds_do_not_move_the_loss_share() {
    let mut gate = GateState::default();
    let rtt = 100 * MS;
    let now = Instant::now();
    for i in 0..7u32 {
        let at = now + rtt.mul_f64(f64::from(i) / 7.0);
        gate.on_ack(at + rtt, at, 1200, rtt);
    }
    gate.on_loss(now + rtt, now, 1200, false);
    // The next round starts: 8 datagrams are too few to judge.
    gate.on_ack(now + 2 * rtt + MS, now + rtt, 1200, rtt);
    assert_eq!(gate.loss_share(), 0.0);
}

/// Small rounds add up: their datagrams carry into the next round until
/// there are enough to judge. Otherwise a share that once crossed the
/// ceiling would stay there once Cubic's window is below 16 datagrams,
/// every loss would keep counting, and the window could not grow back (the
/// 4-flow, 8 KiB queue, 5% loss row in the e5b-9 lab took as long as plain
/// Cubic).
#[test]
fn a_high_share_decays_through_small_rounds() {
    let mut gate = GateState::default();
    let rtt = 100 * MS;
    let mut now = Instant::now();
    // Push the share over the ceiling: a third lost, 45 datagrams a round.
    for _ in 0..12 {
        for i in 0..30u32 {
            let at = now + rtt.mul_f64(f64::from(i) / 30.0);
            gate.on_ack(at + rtt, at, 1200, rtt);
        }
        gate.on_loss(now + rtt, now, 15 * 1200, false);
        now += rtt;
    }
    assert!(gate.loss_share() >= LOSS_SHARE_CEILING);
    // The window collapsed: 4 datagrams a round, none lost.
    for _ in 0..80 {
        for i in 0..4u32 {
            let at = now + rtt.mul_f64(f64::from(i) / 4.0);
            gate.on_ack(at + rtt, at, 1200, rtt);
        }
        now += rtt;
    }
    assert!(
        gate.loss_share() < LOSS_SHARE_CEILING,
        "{}",
        gate.loss_share()
    );
    assert_eq!(gate.on_loss(now, now - rtt, 1200, false), Verdict::Ignored);
}

/// A route that grows longer reads as a queue until the old minimum leaves
/// the window, so for up to [`MIN_RTT_WINDOW`] the gate passes every loss:
/// it falls back to Cubic, not to ignoring congestion
/// (`a_risen_base_rtt_is_the_minimum_once_the_window_passes` for after).
#[test]
fn a_longer_route_falls_back_to_passing_losses() {
    let mut gate = GateState::default();
    let (now, _) = steady(&mut gate, Instant::now(), 50 * MS, Duration::ZERO, 3, 40);
    let (now, last) = steady(&mut gate, now, 80 * MS, Duration::ZERO, 3, 40);
    assert_eq!(gate.on_loss(now, last, 1200, false), Verdict::Queue);
}

// ---------------------------------------------------------------------------
// Field cases from #6183. A model of a quinn connection around the gate: the
// receiver acknowledges at once when a second ack-eliciting packet is
// pending or one arrives out of order, otherwise when its 25 ms
// `max_ack_delay` timer fires; the sender declares a packet lost three
// packets behind an acknowledged one or 9/8 of an RTT after it was sent, and
// passes quinn's smoothed RTT (the acknowledgement delay taken out) to the
// gate. The model drives `GateState` only, not the controller, so it counts
// verdicts, as the standalone harness in the issue did.
// ---------------------------------------------------------------------------

/// A deterministic generator (xorshift64).
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> f64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) as f64 / (1u64 << 53) as f64
    }

    fn exp(&mut self, mean: f64) -> f64 {
        -mean * (1.0 - self.next()).ln()
    }
}

/// One packet of a scenario, times in milliseconds.
#[derive(Clone, Copy)]
struct Pkt {
    sent: f64,
    lost: bool,
    /// One-way delay to the receiver.
    fwd: f64,
}

/// Verdict counts of a run: (queue, ignored, other).
#[derive(Debug, Default, Clone, Copy)]
struct Counts {
    queue: u64,
    ignored: u64,
    other: u64,
}

impl Counts {
    fn queue_share(&self) -> f64 {
        let total = (self.queue + self.ignored + self.other).max(1);
        self.queue as f64 / total as f64
    }
}

/// Run `pkts` through the model with a reverse delay of `rev` ms, counting
/// the verdicts on losses whose packet was sent at or after `count_from` ms.
fn run(pkts: &[Pkt], rev: f64, count_from: f64) -> Counts {
    const ACK_DELAY: f64 = 25.0;
    let base = Instant::now();
    let at = |ms: f64| base + Duration::from_micros((ms * 1000.0) as u64);
    // Arrivals in order (a FIFO link: no reordering).
    let mut arrivals: Vec<(f64, usize)> = pkts
        .iter()
        .enumerate()
        .filter(|(_, p)| !p.lost)
        .map(|(i, p)| (p.sent + p.fwd, i))
        .collect();
    let mut last = 0.0f64;
    for a in arrivals.iter_mut() {
        a.0 = a.0.max(last);
        last = a.0;
    }
    // The receiver: (time the ACK reaches the sender, last arrival covered,
    // time the receiver held the largest before acknowledging).
    let mut acks: Vec<(f64, usize, f64)> = Vec::new();
    let mut pending: Option<(f64, usize)> = None; // first unacked arrival
    let mut largest_seen: Option<usize> = None;
    for (n, &(t, i)) in arrivals.iter().enumerate() {
        if let Some((first, _)) = pending {
            if t > first + ACK_DELAY {
                // The timer fired before this packet arrived.
                let prev = arrivals[n - 1].0;
                acks.push((first + ACK_DELAY + rev, n - 1, first + ACK_DELAY - prev));
                pending = None;
            }
        }
        let out_of_order = largest_seen.is_some_and(|l| i != l + 1);
        largest_seen = Some(i);
        if pending.is_some() || out_of_order {
            acks.push((t + rev, n, 0.0));
            pending = None;
        } else {
            pending = Some((t, n));
        }
    }
    if let Some((first, n)) = pending {
        let prev = arrivals[n].0;
        acks.push((
            first + ACK_DELAY + rev,
            arrivals.len() - 1,
            first + ACK_DELAY - prev,
        ));
    }
    // The sender.
    let mut gate = GateState::default();
    let mut counts = Counts::default();
    let mut acked = vec![false; pkts.len()];
    let mut declared = vec![false; pkts.len()];
    let mut fed = vec![false; pkts.len()];
    let mut srtt: Option<f64> = None;
    let mut next_arr = 0usize;
    let mut lowest = 0usize;
    for &(tack, upto, hold) in &acks {
        let mut largest = 0usize;
        let mut latest = 0.0;
        while next_arr <= upto {
            let (_, i) = arrivals[next_arr];
            next_arr += 1;
            acked[i] = true;
            largest = i;
            latest = tack - pkts[i].sent;
        }
        // quinn's estimator: one sample per ACK, from the largest, less the
        // reported delay.
        let adjusted = (latest - hold).max(1.0);
        srtt = Some(srtt.map_or(adjusted, |s| 0.875 * s + 0.125 * adjusted));
        let srtt_ms = srtt.unwrap_or(adjusted);
        let srtt_now = Duration::from_micros((srtt_ms * 1000.0) as u64);
        for i in lowest..=largest {
            if acked[i] && !fed[i] {
                fed[i] = true;
                gate.on_ack(at(tack), at(pkts[i].sent), 1200, srtt_now);
            }
        }
        let threshold = 1.125 * srtt_ms.max(latest);
        let mut last_lost: Option<usize> = None;
        let mut bytes = 0;
        for i in lowest..largest {
            if acked[i] || declared[i] {
                continue;
            }
            if i + 3 <= largest || pkts[i].sent <= tack - threshold {
                declared[i] = true;
                last_lost = Some(i);
                bytes += 1200;
            }
        }
        while lowest < largest && (acked[lowest] || declared[lowest]) {
            lowest += 1;
        }
        if let Some(i) = last_lost {
            let verdict = gate.on_loss(at(tack), at(pkts[i].sent), bytes, false);
            if pkts[i].sent >= count_from {
                match verdict {
                    Verdict::Queue => counts.queue += 1,
                    Verdict::Ignored => counts.ignored += 1,
                    _ => counts.other += 1,
                }
            }
        }
    }
    counts
}

/// Build a scenario: groups of `burst` packets 0.2 ms apart, the groups
/// `gap` ms apart, until `n` packets; each packet's extra forward delay and
/// loss from `link(rng, send time)`.
fn scenario(
    rng: &mut Rng,
    n: usize,
    owd: f64,
    gap: &mut dyn FnMut(&mut Rng) -> f64,
    burst: &mut dyn FnMut(&mut Rng) -> usize,
    link: &mut dyn FnMut(&mut Rng, f64) -> (f64, bool),
) -> Vec<Pkt> {
    let mut t = 0.0;
    let mut pkts = Vec::with_capacity(n);
    while pkts.len() < n {
        t += gap(rng);
        for k in 0..burst(rng) {
            let sent = t + k as f64 * 0.2;
            let (extra, lost) = link(rng, sent);
            pkts.push(Pkt {
                sent,
                lost,
                fwd: owd + extra,
            });
        }
    }
    pkts
}

fn random_loss(p: f64) -> impl FnMut(&mut Rng, f64) -> (f64, bool) {
    move |rng: &mut Rng, _| (0.0, rng.next() < p)
}

/// #6183 case A: one lone packet a second, 80 ms RTT, no jitter, 1.5% random
/// loss. Every lone packet's acknowledgement waits out the peer's 25 ms
/// timer, more than the 8 ms threshold, so the gate read 96% of these losses
/// as a queue.
#[test]
fn sparse_lone_packets_delayed_acks_are_not_a_queue() {
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let pkts = scenario(
        &mut rng,
        60_000,
        40.0,
        &mut |r| r.exp(1000.0),
        &mut |_| 1,
        &mut random_loss(0.015),
    );
    let counts = run(&pkts, 40.0, 0.0);
    assert!(counts.ignored > 500, "{counts:?}");
    assert!(counts.queue_share() < 0.02, "{counts:?}");
}

/// #6183 case J: 70% lone packets, 30% three-packet messages, about one a
/// second (the gate read 22% as a queue).
#[test]
fn a_sparse_mix_of_lone_packets_and_messages_is_not_a_queue() {
    let mut rng = Rng(0x2545_F491_4F6C_DD1D);
    let pkts = scenario(
        &mut rng,
        60_000,
        40.0,
        &mut |r| r.exp(1000.0),
        &mut |r| if r.next() < 0.3 { 3 } else { 1 },
        &mut random_loss(0.015),
    );
    let counts = run(&pkts, 40.0, 0.0);
    assert!(counts.ignored > 500, "{counts:?}");
    assert!(counts.queue_share() < 0.02, "{counts:?}");
}

/// #6183 case I: bulk at 70 packets a second, 2% random loss, and the path's
/// base RTT rises from 126 to 140 ms after the first minute. With the
/// minimum kept for the connection's life every later loss read as a queue
/// (99%). Once the window has passed, the new base is the minimum.
#[test]
fn a_risen_base_rtt_is_the_minimum_once_the_window_passes() {
    let mut rng = Rng(0xD1B5_4A32_D192_ED03);
    let rise_at = 60_000.0;
    let pkts = scenario(
        &mut rng,
        60_000,
        63.0,
        &mut |_| 14.3,
        &mut |_| 1,
        &mut |r, t| (if t > rise_at { 14.0 } else { 0.0 }, r.next() < 0.02),
    );
    let settled = rise_at + 140.0 + (MIN_RTT_WINDOW + MIN_RTT_SLOT).as_secs_f64() * 1000.0;
    let counts = run(&pkts, 63.0, settled);
    assert!(counts.ignored > 500, "{counts:?}");
    assert!(counts.queue_share() < 0.02, "{counts:?}");
}

/// #6183 cases D and E: bulk at 70 packets a second, 140 ms RTT, 2% random
/// loss with no jitter or 3 ms of mean jitter: ignored, as before.
#[test]
fn independent_loss_with_small_jitter_stays_ignored() {
    for (seed, mean_jitter) in [(0xA076_1D64_78BD_642F, 0.0), (0xE703_7ED1_A0B4_28DB, 3.0)] {
        let mut rng = Rng(seed);
        let pkts = scenario(
            &mut rng,
            60_000,
            70.0,
            &mut |_| 14.3,
            &mut |_| 1,
            &mut |r, _| {
                let extra = if mean_jitter > 0.0 {
                    r.exp(mean_jitter)
                } else {
                    0.0
                };
                (extra, r.next() < 0.02)
            },
        );
        let counts = run(&pkts, 70.0, 0.0);
        assert!(counts.ignored > 500, "{mean_jitter}: {counts:?}");
        assert!(counts.queue_share() < 0.01, "{mean_jitter}: {counts:?}");
    }
}

/// #6183 case H: loss that comes with delay (bad spells of about 150 ms
/// every 2 s that add 30 ms and drop 30%), not from a queue the flow built.
/// Delay magnitude cannot tell this from an overflow, so most of these losses
/// still pass; the delay-independent signal in #6183 is for this case. Pinned
/// so a change in it is seen.
#[test]
fn loss_that_comes_with_delay_still_reads_as_a_queue() {
    let mut rng = Rng(0x8EBC_6AF0_9C88_C6E3);
    let (mut bad_until, mut next_bad) = (-1.0f64, 500.0f64);
    let pkts = scenario(
        &mut rng,
        60_000,
        70.0,
        &mut |_| 14.3,
        &mut |_| 1,
        &mut |r, t| {
            if t >= next_bad {
                bad_until = t + r.exp(150.0);
                next_bad = bad_until + r.exp(2000.0);
            }
            if t < bad_until {
                (30.0, r.next() < 0.30)
            } else {
                (0.0, false)
            }
        },
    );
    let counts = run(&pkts, 70.0, 0.0);
    assert!(counts.queue_share() > 0.5, "{counts:?}");
}

/// A queue the flow builds still counts: bulk at 600 packets a second, a
/// queue rising 0 to 40 ms over 2 s and dropping the packets sent at its top
/// (an overflow), then draining.
#[test]
fn overflow_at_the_top_of_a_queue_counts() {
    let mut rng = Rng(0x94D0_49BB_1331_11EB);
    let pkts = scenario(
        &mut rng,
        60_000,
        50.0,
        &mut |_| 1.67,
        &mut |_| 1,
        &mut |r, t| {
            let phase = t % 4000.0;
            let queue = if phase < 2000.0 {
                40.0 * phase / 2000.0
            } else {
                40.0 * (4000.0 - phase) / 2000.0
            };
            let overflow = (1950.0..2000.0).contains(&phase) && r.next() < 0.2;
            (queue, overflow)
        },
    );
    let counts = run(&pkts, 50.0, 0.0);
    assert!(counts.queue > 50, "{counts:?}");
    assert!(counts.queue_share() > 0.9, "{counts:?}");
}

// ---------------------------------------------------------------------------
// The windowed minimum and the delayed-acknowledgement rule, directly.
// ---------------------------------------------------------------------------

/// A connection that sends nothing for longer than the window keeps its
/// last minimum: the gate still judges, rather than passing every loss as
/// `no_sample`, and the next queue is measured against the old base.
#[test]
fn an_idle_connection_keeps_its_minimum() {
    let mut gate = GateState::default();
    let rtt = 100 * MS;
    let (now, _) = steady(&mut gate, Instant::now(), rtt, Duration::ZERO, 4, 40);
    let later = now + 3 * MIN_RTT_WINDOW;
    let (now, last) = steady(&mut gate, later, rtt, 2 * THRESHOLD_100, 1, 40);
    assert_eq!(gate.min_rtt(), Some(rtt));
    assert_eq!(gate.on_loss(now, last, 1200, false), Verdict::Queue);
}

/// Cubic's own sawtooth is not absorbed into the windowed minimum: each cut
/// drains the queue by about 30% of the round trip, so every trough within
/// the window keeps the minimum near the base, and the overflow at each peak
/// still counts, for many windows.
#[test]
fn cubics_own_sawtooth_is_not_absorbed() {
    let mut gate = GateState::default();
    let rtt = 100 * MS;
    let start = Instant::now();
    let step = 5 * MS;
    // 8 s epochs for 120 s: the queue climbs from 10 ms (the trough a cut
    // leaves) to 45 ms (full), where the buffer overflows.
    let epoch = 1600u32;
    let mut verdicts = Vec::new();
    for n in 0..(15 * epoch) {
        let at = start + step * n;
        let phase = n % epoch;
        let queue = 10 * MS + (35 * MS) * phase / epoch;
        gate.on_ack(at + rtt + queue, at, 1200, rtt + queue);
        if phase == epoch - 2 {
            let lost = at - step;
            verdicts.push(gate.on_loss(at + rtt + queue, lost, 1200, false));
        }
    }
    assert_eq!(verdicts.len(), 15);
    assert!(
        verdicts.iter().all(|v| *v == Verdict::Queue),
        "{verdicts:?}"
    );
    assert!(
        gate.min_rtt() <= Some(rtt + 11 * MS),
        "{:?}",
        gate.min_rtt()
    );
}

/// The case the window does give up: a queue another sender holds constant
/// for longer than the window becomes the minimum, so losses into it read as
/// random. What bounds the gate there is the loss share: once a quarter of
/// what it sends is lost, every loss passes again.
#[test]
fn a_standing_queue_longer_than_the_window_is_bounded_by_the_share() {
    let mut gate = GateState::default();
    let rtt = 100 * MS;
    let standing = 40 * MS;
    let (mut now, _) = steady(&mut gate, Instant::now(), rtt, Duration::ZERO, 4, 40);
    // The queue stands for twice the window, with a few losses: passed while
    // the old minimum is in the window, then ignored.
    let mut early = None;
    let mut late = None;
    let rounds = (2 * MIN_RTT_WINDOW.as_millis() / 140) as u32;
    for round in 0..rounds {
        let (next, last) = steady(&mut gate, now, rtt, standing, 1, 40);
        now = next;
        let verdict = gate.on_loss(now, last, 1200, false);
        if round == 2 {
            early = Some(verdict);
        }
        late = Some(verdict);
    }
    assert_eq!(early, Some(Verdict::Queue));
    assert_eq!(late, Some(Verdict::Ignored));
    assert_eq!(gate.min_rtt(), Some(rtt + standing));
    // Now a third of each round is lost: the share crosses the ceiling and
    // every loss passes.
    let mut verdicts = Vec::new();
    for _ in 0..12 {
        let (next, last) = steady(&mut gate, now, rtt, standing, 1, 30);
        now = next;
        verdicts.push(gate.on_loss(now, last, 15 * 1200, false));
    }
    assert!(
        gate.loss_share() >= LOSS_SHARE_CEILING,
        "{}",
        gate.loss_share()
    );
    assert_eq!(verdicts.last(), Some(&Verdict::LossShare));
}

/// Packets sent more than [`PAIR_GAP`] apart: each acknowledgement may have
/// waited out the peer's timer, so a sample up to [`MAX_ACK_DELAY`] over the
/// minimum is not taken as a queue.
#[test]
fn a_lone_packets_acknowledgement_delay_is_not_a_queue() {
    let mut gate = GateState::default();
    let rtt = 80 * MS;
    let start = Instant::now();
    // A pair sets the minimum.
    gate.on_ack(start + rtt, start, 1200, rtt);
    gate.on_ack(start + MS + rtt, start + MS, 1200, rtt);
    // Then lone packets a second apart, each acknowledged 25 ms late.
    let mut now = start;
    let mut last = start;
    for i in 1..20u32 {
        last = start + Duration::from_secs(u64::from(i));
        now = last + rtt + MAX_ACK_DELAY;
        gate.on_ack(now, last, 1200, rtt);
    }
    let lost = last + 10 * MS;
    assert_eq!(gate.queue_at(lost), Some(Duration::ZERO));
    assert_eq!(gate.on_loss(now + rtt, lost, 1200, false), Verdict::Ignored);
}

/// ... but a queue larger than the timer still shows through it: the lower
/// bound left after taking [`MAX_ACK_DELAY`] off is over the threshold.
#[test]
fn a_large_queue_on_sparse_traffic_still_counts() {
    let mut gate = GateState::default();
    let rtt = 100 * MS;
    let start = Instant::now();
    gate.on_ack(start + rtt, start, 1200, rtt);
    gate.on_ack(start + MS + rtt, start + MS, 1200, rtt);
    let queue = MAX_ACK_DELAY + 2 * THRESHOLD_100;
    let mut now = start;
    let mut last = start;
    for i in 1..20u32 {
        last = start + Duration::from_millis(u64::from(i) * 500);
        now = last + rtt + queue;
        gate.on_ack(now, last, 1200, rtt);
    }
    assert_eq!(gate.queue_at(last), Some(2 * THRESHOLD_100));
    assert_eq!(gate.on_loss(now, last, 1200, false), Verdict::Queue);
}

/// Two packets sent within [`PAIR_GAP`] of each other vouch for their
/// smallest RTT: the peer acknowledged one of them at once, so a queue they
/// show counts in full, also when the pair straddles two spans.
#[test]
fn a_pair_vouches_for_its_samples_across_spans() {
    let rtt = 100 * MS;
    let start = Instant::now();
    for gap in [PAIR_GAP - MS, 19 * MS / 2] {
        let mut gate = GateState::default();
        gate.on_ack(start + rtt, start, 1200, rtt);
        gate.on_ack(start + MS + rtt, start + MS, 1200, rtt);
        // A queue of 1.5 thresholds, under MAX_ACK_DELAY: only a pair can
        // show it.
        let queue = THRESHOLD_100 + THRESHOLD_100 / 2;
        let a = start + Duration::from_secs(2);
        let b = a + gap;
        gate.on_ack(a + rtt + queue, a, 1200, rtt);
        gate.on_ack(b + rtt + queue, b, 1200, rtt);
        assert_eq!(gate.queue_at(a), Some(queue), "gap {gap:?}");
        assert_eq!(
            gate.on_loss(b + rtt + queue, a + gap / 2, 1200, false),
            Verdict::Queue,
            "gap {gap:?}"
        );
    }
    // Further apart than the pair gap, the same samples are lone.
    let mut gate = GateState::default();
    gate.on_ack(start + rtt, start, 1200, rtt);
    gate.on_ack(start + MS + rtt, start + MS, 1200, rtt);
    let queue = THRESHOLD_100 + THRESHOLD_100 / 2;
    let a = start + Duration::from_secs(2);
    let b = a + PAIR_GAP + MS;
    gate.on_ack(a + rtt + queue, a, 1200, rtt);
    gate.on_ack(b + rtt + queue, b, 1200, rtt);
    assert_eq!(gate.queue_at(a), Some(Duration::ZERO));
}

/// The estimate is reported for the verdicts judged by the queue, and only
/// for them; each lands in one ratio bucket, so the buckets sum to the
/// `queue` and `ignored` verdicts and the buckets from 1x up are exactly the
/// `queue` ones.
#[test]
fn the_estimate_is_counted_for_queue_and_ignored_verdicts() {
    assert_eq!(estimate_bucket(0.0), 0);
    assert_eq!(estimate_bucket(0.25), 1, "0.25 is not under 0.25");
    assert_eq!(estimate_bucket(0.99), 2);
    assert_eq!(estimate_bucket(1.0), 3, "the threshold itself is a queue");
    assert_eq!(estimate_bucket(3.99), 4);
    assert_eq!(estimate_bucket(4.0), 5);
    assert_eq!(estimate_bucket(1e9), 5);

    let mut gate = GateState::default();
    let start = Instant::now();
    let rtt = 100 * MS;
    let (now, last) = steady(&mut gate, start, rtt, Duration::ZERO, 4, 40);
    let counts = GateVerdicts::default();
    let mut record = |judged: (Verdict, Option<Estimate>)| counts.record(judged.0, judged.1);
    let ignored = gate.on_loss_judged(now, last, 1200, false);
    assert_eq!(ignored.0, Verdict::Ignored);
    let estimate = ignored.1.expect("judged by the queue");
    assert!(!estimate.sparse && !estimate.round, "{estimate:?}");
    record(ignored);
    record(gate.on_loss_judged(now, last, 1200, true));
    record(gate.on_loss_judged(now, last, 0, false));
    assert_eq!(gate.on_loss_judged(now, last, 1200, true).1, None);
    let (now, last) = steady(&mut gate, now, rtt, 3 * THRESHOLD_100, 3, 40);
    let queue = gate.on_loss_judged(now, last, 1200, false);
    assert_eq!(queue.0, Verdict::Queue);
    record(queue);
    // A loss older than every span: judged by the round minimum.
    let round = gate.on_loss_judged(now, start, 1200, false);
    assert!(round.1.is_some_and(|e| e.round), "{round:?}");
    record(round);

    let read = counts.read();
    let (verdicts, estimates) = read.split_at(GATE_VERDICTS);
    assert_eq!(ESTIMATE_LABELS.len(), estimates.len());
    let buckets: u64 = estimates[..6].iter().sum();
    assert_eq!(buckets, verdicts[0] + verdicts[5], "{read:?}");
    assert_eq!(estimates[3..6].iter().sum::<u64>(), verdicts[0], "{read:?}");
    assert_eq!(estimates[7], 1, "one judged by the round minimum");
}
