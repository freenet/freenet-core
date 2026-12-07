//! FloorGate's estimator on synthetic acknowledgement and loss streams.
//!
//! Each scenario test names the mechanism it depends on; each was checked by
//! disabling that mechanism and watching the test fail (see the commit that
//! added them).

use std::time::{Duration, Instant};

use super::{
    FLOOR_COUNTS, FLOOR_GATE_STATE_BYTES, FLOOR_LABELS, FloorEvent, FloorState, MAX_ROUNDS_KEPT,
    mann_whitney_z,
};

const MS: Duration = Duration::from_millis(1);
const MTU: u16 = 1200;

/// A small deterministic generator (xorshift64*), so each scenario is one
/// fixed stream.
struct Rng(u64);

impl Rng {
    fn unit(&mut self) -> f64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        (self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 11) as f64 / (1u64 << 53) as f64
    }

    fn chance(&mut self, p: f64) -> bool {
        self.unit() < p
    }
}

/// One datagram's fate, decided by the scenario.
struct Fate {
    /// Queueing and jitter on top of the base RTT.
    extra: Duration,
    lost: bool,
}

/// Run `rounds` round trips of `per_round` datagrams over a path of base RTT
/// `rtt`. `window(round)` is the window reported at each send, and
/// `fate(round, rng)` decides each datagram. Acknowledgements arrive at
/// `sent + rtt + extra` (each followed by the end of its batch), and losses
/// are declared `9/8` of an RTT after the send, as quinn's time threshold
/// would. Returns the state, the end time, and the loss events' outcomes
/// (`true` when anything was passed on).
fn run(
    seed: u64,
    rtt: Duration,
    rounds: u32,
    per_round: u32,
    window: impl Fn(u32) -> u64,
    mut fate: impl FnMut(u32, &mut Rng) -> Fate,
) -> (FloorState, Instant) {
    let mut rng = Rng(seed);
    let start = Instant::now();
    let mut state = FloorState::new(start, MTU);
    // (time, sent, Some(extra) = ack, None = loss)
    let mut events: Vec<(Instant, Instant, Option<Duration>)> = Vec::new();
    let step = rtt / per_round;
    let mut sends: Vec<(Instant, u64)> = Vec::new();
    for round in 0..rounds {
        for i in 0..per_round {
            let at = start + rtt * round + step * i;
            sends.push((at, window(round)));
            let f = fate(round, &mut rng);
            if f.lost {
                events.push((at + rtt * 9 / 8, at, None));
            } else {
                events.push((at + rtt + f.extra, at, Some(f.extra)));
            }
        }
    }
    events.sort_by_key(|(t, ..)| *t);
    let mut next_send = 0;
    let srtt = rtt;
    let mut end = start;
    for (t, sent, ack) in events {
        while next_send < sends.len() && sends[next_send].0 <= t {
            let (at, w) = sends[next_send];
            state.on_sent(at, u64::from(MTU), w);
            next_send += 1;
        }
        match ack {
            Some(_) => {
                state.on_ack(t, sent, srtt);
                state.on_end_acks(t);
            }
            None => {
                state.on_loss(t, sent, false, u64::from(MTU));
            }
        }
        end = t;
    }
    (state, end)
}

fn count(state: &FloorState, event: FloorEvent) -> u64 {
    state.counts().read()[event as usize]
}

fn flat(_: u32) -> u64 {
    100_000
}

/// Random loss only, no queue and no jitter: `p0` converges on the loss rate
/// and most loss events are excused. Depends on the empty-round estimate and
/// the per-round budget.
#[test]
fn random_loss_alone_is_measured_and_excused() {
    let (state, end) = run(1, 50 * MS, 400, 100, flat, |_, rng| Fate {
        extra: Duration::ZERO,
        lost: rng.chance(0.02),
    });
    let p0 = state.p0_at(end);
    assert!((0.012..0.03).contains(&p0), "p0 {p0}");
    let excused = count(&state, FloorEvent::Excused);
    let passed = count(&state, FloorEvent::Passed) + count(&state, FloorEvent::Partial);
    assert!(
        excused > 4 * passed,
        "excused {excused}, passed {passed}: {:?}",
        state.counts().read()
    );
    assert_eq!(count(&state, FloorEvent::Veto), 0);
    assert!(!state.queue_correlated());
}

/// A clean path: no loss, so `p0` stays 0 and a lone loss goes to Cubic.
#[test]
fn a_clean_path_keeps_p0_at_zero_and_passes_a_loss() {
    let (mut state, end) = run(2, 50 * MS, 200, 100, flat, |_, _| Fate {
        extra: Duration::ZERO,
        lost: false,
    });
    assert_eq!(state.p0_at(end), 0.0);
    assert!(count(&state, FloorEvent::EmptyRound) > 100);
    // A loss in the latest round: nothing to excuse it with.
    let sent = end - 60 * MS;
    assert_eq!(
        state.on_loss(end, sent, false, u64::from(MTU)),
        Some(u64::from(MTU))
    );
    assert_eq!(count(&state, FloorEvent::Passed), 1);
    assert_eq!(count(&state, FloorEvent::Excused), 0);
}

/// A policer drops what is sent above its rate: losses fall on the packets
/// sent at the top of the window. With some random loss as well, `p0` would
/// be well above zero; the veto holds it at zero. Depends on the policer veto.
#[test]
fn a_policer_trips_the_veto_and_holds_p0_at_zero() {
    // The window saws from 40 to 120 datagrams over 20 rounds; above 100 a
    // policer drops a third of what is sent, and 1% is lost at random.
    let window = |round: u32| (40 + (round % 20) * 4) as u64 * u64::from(MTU);
    let (state, end) = run(3, 50 * MS, 400, 100, window, |round, rng| {
        let w = 40 + (round % 20) * 4;
        Fate {
            extra: Duration::ZERO,
            lost: (w > 100 && rng.chance(0.33)) || rng.chance(0.01),
        }
    });
    assert!(state.vetoed_at(end), "{:?}", state.counts().read());
    assert!(count(&state, FloorEvent::Veto) >= 1);
    assert_eq!(state.p0_at(end), 0.0);
}

/// An AQM drops more the longer its queue: the queue moves from round to
/// round, and every round stays within the empty-queue threshold, so without
/// the queue-correlation cap the drops read as a random floor. Depends on
/// the queue-correlation cap.
#[test]
fn queue_correlated_loss_is_capped_to_the_lowest_rtt_rounds() {
    // Base RTT 50 ms (threshold 2.5 ms). Each round's queue is 0 to 2.4 ms,
    // and a datagram is dropped with a probability that rises with it, from
    // 0 at no queue to 8% at 2.4 ms.
    let queue = |round: u32| Duration::from_micros(u64::from((round * 7919) % 13) * 200);
    let (state, end) = run(4, 50 * MS, 400, 100, flat, |round, rng| {
        let q = queue(round);
        Fate {
            extra: q,
            lost: rng.chance(q.as_secs_f64() / 0.0024 * 0.08),
        }
    });
    assert!(state.queue_correlated(), "{:?}", state.counts().read());
    assert!(count(&state, FloorEvent::QcorrCap) > 0);
    let p0 = state.p0_at(end);
    assert!(p0 < 0.01, "p0 {p0}");
}

/// Up to 10 ms of jitter on every sample, with 2% random loss and no queue:
/// the round medians move together, so the rounds still read as empty and
/// `p0` survives. Depends on judging round medians against each other rather
/// than against the minimum sample.
#[test]
fn jitter_with_random_loss_keeps_the_floor() {
    let (state, end) = run(5, 50 * MS, 400, 100, flat, |_, rng| Fate {
        extra: Duration::from_secs_f64(rng.unit() * 0.010),
        lost: rng.chance(0.02),
    });
    let p0 = state.p0_at(end);
    assert!((0.01..0.03).contains(&p0), "p0 {p0}");
    assert!(!state.queue_correlated());
    assert!(count(&state, FloorEvent::Excused) > count(&state, FloorEvent::Passed));
}

/// Persistent congestion, an ECN mark (no lost bytes) and a loss from a round
/// no longer kept always reach Cubic whole, whatever `p0` is.
#[test]
fn persistent_congestion_and_unknown_losses_always_pass_whole() {
    let (mut state, end) = run(6, 50 * MS, 400, 100, flat, |_, rng| Fate {
        extra: Duration::ZERO,
        lost: rng.chance(0.03),
    });
    assert!(state.p0_at(end) > 0.01);
    let sent = end - 60 * MS;
    assert_eq!(state.on_loss(end, sent, true, 5 * 1200), Some(5 * 1200));
    assert_eq!(state.on_loss(end, sent, false, 0), Some(0));
    let long_ago = end - Duration::from_secs(3600);
    assert_eq!(state.on_loss(end, long_ago, false, 1200), Some(1200));
    assert_eq!(count(&state, FloorEvent::Untouched), 3);
}

/// What a round may excuse is bounded: past `p0 * sent + 3 * sqrt(p0 * sent)`
/// in one round every further loss passes.
#[test]
fn a_round_excuses_no_more_than_its_budget() {
    let (mut state, end) = run(7, 50 * MS, 400, 100, flat, |_, rng| Fate {
        extra: Duration::ZERO,
        lost: rng.chance(0.02),
    });
    let p0 = state.p0_at(end);
    assert!(p0 > 0.01);
    // A fresh round of 100 sends, then a burst of 30 single losses in it.
    let base = end + 10 * MS;
    for i in 0..100u32 {
        state.on_sent(base + MS * i / 4, u64::from(MTU), 100_000);
    }
    let budget = (p0 * 100.0 + 3.0 * (p0 * 100.0).sqrt()).floor() as u32;
    let mut excused = 0;
    for i in 0..30u32 {
        if state
            .on_loss(base + 30 * MS, base + MS * i / 4, false, u64::from(MTU))
            .is_none()
        {
            excused += 1;
        }
    }
    assert!(excused <= budget, "excused {excused}, budget {budget}");
    assert!(excused >= 1);
}

/// With nothing ever acknowledged, the rounds kept stay bounded.
#[test]
fn rounds_stay_bounded_when_nothing_comes_back() {
    let start = Instant::now();
    let mut state = FloorState::new(start, MTU);
    for i in 0..100_000u32 {
        state.on_sent(start + MS * i, u64::from(MTU), 100_000);
    }
    assert!(state.rounds.len() <= MAX_ROUNDS_KEPT);
    assert!(state.sends.len() <= super::SENDS_KEPT);
    // The bound the module doc states, in bytes: well under the per-connection
    // QUIC charge's largest terms.
    const { assert!(FLOOR_GATE_STATE_BYTES < 512 * 1024) };
}

#[test]
fn every_count_has_a_label() {
    assert_eq!(FLOOR_LABELS.len(), FLOOR_COUNTS);
    for (i, event) in [
        FloorEvent::Excused,
        FloorEvent::Partial,
        FloorEvent::Passed,
        FloorEvent::Untouched,
        FloorEvent::Veto,
        FloorEvent::QcorrCap,
        FloorEvent::EmptyRound,
        FloorEvent::BusyRound,
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(event as usize, i);
    }
}

#[test]
fn mann_whitney_separates_a_shift_from_no_shift() {
    let shifted = (0..100u64).map(|w| (w, w >= 95));
    assert!(mann_whitney_z(shifted) > 3.0);
    let spread = (0..100u64).map(|w| (w, w % 20 == 7));
    assert!(mann_whitney_z(spread).abs() < 1.0);
    let low = (0..100u64).map(|w| (w, w < 5));
    assert!(mann_whitney_z(low) < -3.0);
    assert_eq!(mann_whitney_z((0..10u64).map(|w| (w, false))), 0.0);
    assert_eq!(
        mann_whitney_z(
            std::iter::repeat_n((5u64, true), 3).chain(std::iter::repeat_n((5u64, false), 3))
        ),
        0.0
    );
}
