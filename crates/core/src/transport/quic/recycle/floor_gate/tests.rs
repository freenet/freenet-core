//! FloorGate's estimator on synthetic acknowledgement and loss streams.
//!
//! Each scenario test names the mechanism it depends on; each was checked by
//! disabling that mechanism and watching the test fail (see the commit that
//! added them).

use std::time::{Duration, Instant};

use super::{
    CEIL_PERMILLE, FLOOR_COUNTS, FLOOR_GATE_STATE_BYTES, FLOOR_LABELS, FloorEvent, FloorGate,
    FloorSlots, FloorState, MAX_HELD_SAMPLES, MAX_ROUNDS_KEPT, MIN_PKTS, STALE, VETO_HOLD,
    floor_slots_for, mann_whitney_z,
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
/// would. Returns the state and the end time.
fn run(
    seed: u64,
    rtt: Duration,
    rounds: u32,
    per_round: u32,
    window: impl Fn(u32) -> u64,
    fate: impl FnMut(u32, &mut Rng) -> Fate,
) -> (FloorState, Instant) {
    let start = Instant::now();
    let mut state = FloorState::new(start, MTU);
    let end = drive(
        &mut state, start, seed, rtt, rounds, per_round, window, fate,
    )
    .end;
    (state, end)
}

/// What [`drive`] did.
struct Driven {
    end: Instant,
    /// Loss events reported (`on_loss` calls).
    loss_events: u64,
}

/// [`run`] on an existing `state`, with the first send at `start`.
#[allow(clippy::too_many_arguments)]
fn drive(
    state: &mut FloorState,
    start: Instant,
    seed: u64,
    rtt: Duration,
    rounds: u32,
    per_round: u32,
    window: impl Fn(u32) -> u64,
    mut fate: impl FnMut(u32, &mut Rng) -> Fate,
) -> Driven {
    let mut rng = Rng(seed);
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
    let mut loss_events = 0;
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
                loss_events += 1;
            }
        }
        end = t;
    }
    Driven { end, loss_events }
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
    let mean = p0 * 100.0;
    let budget = (mean + 3.0 * mean.sqrt()).floor() as u32;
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

/// The datagrams that `drive` sends per round in the scenarios below.
const PER_ROUND: u32 = 100;

/// A drop-tail buffer that another flow fills and then keeps full: the path
/// runs at its base RTT for 100 rounds, then every round sits 30 ms higher
/// and the buffer's overflow drops 4% of what is sent, for long past the
/// 10 s window. The windowed reference becomes the full queue, so without
/// the long reference those rounds read as empty and the overflow drops
/// become a 4% floor. Depends on `LONG_SLACK` against the lowest round
/// median ever judged.
#[test]
fn a_queue_that_builds_and_stays_flat_is_not_read_as_empty() {
    let rtt = 50 * MS;
    let start = Instant::now();
    for loss in [0.03, 0.06] {
        let mut state = FloorState::new(start, MTU);
        let base = drive(&mut state, start, 21, rtt, 100, PER_ROUND, flat, |_, _| {
            Fate {
                extra: Duration::ZERO,
                lost: false,
            }
        });
        let queued = drive(
            &mut state,
            base.end + rtt,
            22,
            rtt,
            600,
            PER_ROUND,
            flat,
            |_, rng| Fate {
                extra: 30 * MS,
                lost: rng.chance(loss),
            },
        );
        assert_eq!(state.p0_at(queued.end), 0.0, "loss {loss}");
        assert_eq!(
            count(&state, FloorEvent::Excused) + count(&state, FloorEvent::Partial),
            0,
            "loss {loss}: {:?}",
            state.counts().read()
        );
        assert!(
            count(&state, FloorEvent::BusyRound) > 500,
            "loss {loss}: {:?}",
            state.counts().read()
        );
    }
}

/// The base RTT rises by 40 ms for good (a route change) on a path with 2%
/// random loss, lasting more than 6 minutes. The
/// long reference never forgets the old base, so every round keeps reading
/// busy and nothing is excused: the same as the production loss gate after
/// such a rise, and the price of never reading another flow's full buffer as
/// an empty queue. Depends on the long reference never forgetting.
#[test]
fn a_lasting_rtt_rise_is_not_learned() {
    let start = Instant::now();
    let mut state = FloorState::new(start, MTU);
    let per_round = 50;
    let lossy = |_: u32, rng: &mut Rng| Fate {
        extra: Duration::ZERO,
        lost: rng.chance(0.02),
    };
    let before = drive(&mut state, start, 41, 50 * MS, 400, per_round, flat, lossy);
    assert!(state.p0_at(before.end) > 0.01, "premise: a floor before");
    // The old floor lingers for `STALE` (10 s) after the rise.
    let lingering = drive(
        &mut state,
        before.end + 90 * MS,
        42,
        90 * MS,
        150,
        per_round,
        flat,
        lossy,
    );
    assert!(
        lingering.end.saturating_duration_since(before.end) > STALE,
        "premise: past STALE"
    );
    let excused_before = count(&state, FloorEvent::Excused);
    // More than 6 minutes on the longer route (4200 rounds of 90 ms).
    let after = drive(
        &mut state,
        lingering.end + 90 * MS,
        43,
        90 * MS,
        4200,
        per_round,
        flat,
        lossy,
    );
    assert!(
        after.end.saturating_duration_since(before.end) > Duration::from_secs(360),
        "premise: longer than six minutes"
    );
    assert_eq!(state.p0_at(after.end), 0.0, "no floor on the new base");
    assert_eq!(
        count(&state, FloorEvent::Excused),
        excused_before,
        "nothing excused on the new base: {:?}",
        state.counts().read()
    );
    assert!(
        count(&state, FloorEvent::BusyRound) > 4000,
        "{:?}",
        state.counts().read()
    );
}

/// The same flat queue, standing before the connection starts: there is no
/// lower round median to compare with, so its overflow drops read as random
/// loss and `p0` rises to their rate (capped at `CEIL_PERMILLE`). Nothing in
/// the RTTs this connection sees tells such a queue from an empty one, and
/// the drops of a full drop-tail buffer fall on packets in proportion to
/// what each flow sends, as random loss does. This pins the known residual:
/// the budget still passes the excess over `p0`, and Cubic responds to it.
#[test]
fn a_queue_standing_from_the_start_is_not_detected() {
    let (state, end) = run(23, 50 * MS, 600, PER_ROUND, flat, |_, rng| Fate {
        extra: 30 * MS,
        lost: rng.chance(0.04),
    });
    let p0 = state.p0_at(end);
    assert!((0.025..=0.06).contains(&p0), "p0 {p0}");
    assert!(p0 <= f64::from(CEIL_PERMILLE) / 1000.0);
}

/// A small round excuses exactly its three-sigma margin, no more and no
/// less: at `p0` 5% and 20 sent that is 4 of 20 (20%). A tighter cap
/// (`2 * p0 * sent + 1`, 3 of 20 here) was measured in the lab and doubled
/// completion time at 2% random loss, so the margin is kept on purpose; a
/// cap added later turns this red and has to be argued again.
#[test]
fn a_small_round_excuses_exactly_its_margin() {
    let (mut state, end) = run(24, 50 * MS, 400, PER_ROUND, flat, |_, rng| Fate {
        extra: Duration::ZERO,
        lost: rng.chance(0.05),
    });
    let p0 = state.p0_at(end);
    assert!((0.04..0.06).contains(&p0), "p0 {p0}");
    let base = end + 10 * MS;
    for i in 0..20u32 {
        state.on_sent(base + MS * i, u64::from(MTU), 100_000);
    }
    let mut excused = 0;
    let mut used = None;
    for i in 0..20u32 {
        if state
            .on_loss(base + 30 * MS, base + MS * i, false, u64::from(MTU))
            .is_none()
        {
            excused += 1;
        }
        // The p0 the round's budget was taken from (as of the first loss).
        used.get_or_insert(state.counts().p0_ppm() as f64 / 1e6);
    }
    let used = used.expect("a loss");
    let mean = used * 20.0;
    let margin = (mean + 3.0 * mean.sqrt()).floor() as u32;
    let capped = (2.0 * mean + 1.0).floor() as u32;
    assert!(capped < margin, "premise: {capped} < {margin}, p0 {used}");
    assert_eq!(excused, margin, "p0 {used} (measured {p0})");
}

/// After a quiet spell longer than `STALE` (idle, or a new path), the
/// totals start again: a clean path after the spell measures `p0` 0 at once
/// rather than reviving the old path's 3%. Depends on the reset.
#[test]
fn totals_start_again_after_a_stale_spell() {
    let rtt = 50 * MS;
    let start = Instant::now();
    let mut state = FloorState::new(start, MTU);
    let lossy = drive(
        &mut state,
        start,
        25,
        rtt,
        400,
        PER_ROUND,
        flat,
        |_, rng| Fate {
            extra: Duration::ZERO,
            lost: rng.chance(0.03),
        },
    );
    assert!(state.p0_at(lossy.end) > 0.02);
    let resume = lossy.end + STALE + Duration::from_secs(5);
    let clean = drive(&mut state, resume, 26, rtt, 8, PER_ROUND, flat, |_, _| {
        Fate {
            extra: Duration::ZERO,
            lost: false,
        }
    });
    assert!(state.e_sent >= MIN_PKTS, "e_sent {}", state.e_sent);
    assert_eq!(state.e_lost, 0.0);
    assert_eq!(state.p0_at(clean.end), 0.0);
}

/// A policer trips the veto, then the path turns clean with random loss:
/// nothing is folded while the veto holds, so the totals are empty when it
/// ends, and only rounds judged after it ends count. The veto ends after
/// `VETO_HOLD`, and `p0` is then measured again. Depends on not folding
/// during the hold, and on the hold ending.
#[test]
fn nothing_is_learned_while_the_veto_holds_and_the_veto_ends() {
    let rtt = 50 * MS;
    let window = |round: u32| (40 + (round % 20) * 4) as u64 * u64::from(MTU);
    let start = Instant::now();
    let mut state = FloorState::new(start, MTU);
    let policed = drive(
        &mut state,
        start,
        27,
        rtt,
        400,
        PER_ROUND,
        window,
        |round, rng| {
            let w = 40 + (round % 20) * 4;
            Fate {
                extra: Duration::ZERO,
                lost: (w > 100 && rng.chance(0.33)) || rng.chance(0.01),
            }
        },
    );
    assert!(state.vetoed_at(policed.end));
    let until = state.veto_until.expect("a veto");
    // Random loss only, flat window, while the veto still holds.
    let held_rounds = ((until - policed.end).as_millis() / rtt.as_millis()) as u32 - 4;
    let held = drive(
        &mut state,
        policed.end,
        28,
        rtt,
        held_rounds,
        PER_ROUND,
        flat,
        |_, rng| Fate {
            extra: Duration::ZERO,
            lost: rng.chance(0.02),
        },
    );
    assert!(state.vetoed_at(held.end), "still within the hold");
    assert_eq!(state.e_sent, 0.0, "nothing folded during the hold");
    assert_eq!(state.p0_at(held.end), 0.0);
    // Past the hold, the same path is measured again.
    let after = drive(
        &mut state,
        held.end + rtt,
        29,
        rtt,
        400,
        PER_ROUND,
        flat,
        |_, rng| Fate {
            extra: Duration::ZERO,
            lost: rng.chance(0.02),
        },
    );
    assert!(!state.vetoed_at(after.end));
    assert!(until <= after.end && until >= policed.end + VETO_HOLD - 10 * rtt);
    let p0 = state.p0_at(after.end);
    assert!((0.01..0.03).contains(&p0), "p0 {p0}");
}

/// `p0` is 0 until `MIN_PKTS` packets have been folded, then follows the
/// loss rate.
#[test]
fn p0_waits_for_min_pkts() {
    let rtt = 50 * MS;
    let start = Instant::now();
    let mut state = FloorState::new(start, MTU);
    let mut end = start;
    let mut saw_zero_with_some = false;
    for chunk in 0..40u32 {
        let d = drive(
            &mut state,
            end + rtt,
            30 + u64::from(chunk),
            rtt,
            1,
            10,
            flat,
            |_, rng| Fate {
                extra: Duration::ZERO,
                lost: rng.chance(0.05),
            },
        );
        end = d.end;
        if state.e_sent > 0.0 && state.e_sent < MIN_PKTS {
            assert_eq!(state.p0_at(end), 0.0, "e_sent {}", state.e_sent);
            saw_zero_with_some = state.e_lost > 0.0 || saw_zero_with_some;
        }
    }
    assert!(saw_zero_with_some, "premise: losses folded below MIN_PKTS");
    assert!(state.e_sent >= MIN_PKTS);
    assert!(state.p0_at(end) > 0.0);
}

/// `p0` never exceeds `CEIL_PERMILLE`, whatever the random loss rate.
#[test]
fn p0_is_capped_at_the_ceiling() {
    let (state, end) = run(31, 50 * MS, 400, PER_ROUND, flat, |_, rng| Fate {
        extra: Duration::ZERO,
        lost: rng.chance(0.20),
    });
    assert!(!state.vetoed_at(end));
    assert_eq!(state.p0_at(end), f64::from(CEIL_PERMILLE) / 1000.0);
}

/// 10 ms of jitter with 5% random loss: `p0` survives, as at 2%.
#[test]
fn jitter_with_five_percent_random_loss_keeps_the_floor() {
    let (state, end) = run(32, 50 * MS, 400, PER_ROUND, flat, |_, rng| Fate {
        extra: Duration::from_secs_f64(rng.unit() * 0.010),
        lost: rng.chance(0.05),
    });
    let p0 = state.p0_at(end);
    assert!((0.035..0.065).contains(&p0), "p0 {p0}");
    assert!(!state.queue_correlated());
    assert!(count(&state, FloorEvent::Excused) > count(&state, FloorEvent::Passed));
}

/// Every loss event is counted exactly once in the first four counts, which
/// the telemetry docs say sum to the congestion events.
#[test]
fn the_first_four_counts_sum_to_the_loss_events() {
    for (seed, loss, extra) in [(33, 0.02, 0.0), (34, 0.05, 0.010), (35, 0.0, 0.0)] {
        let start = Instant::now();
        let mut state = FloorState::new(start, MTU);
        let d = drive(
            &mut state,
            start,
            seed,
            50 * MS,
            300,
            PER_ROUND,
            flat,
            |_, rng| Fate {
                extra: Duration::from_secs_f64(rng.unit() * extra),
                lost: rng.chance(loss),
            },
        );
        let c = state.counts().read();
        assert_eq!(c[..4].iter().sum::<u64>(), d.loss_events, "{c:?}");
    }
}

/// The RTT samples held by unjudged rounds stay within `MAX_HELD_SAMPLES`
/// even when the smoothed RTT jumps so far that nothing is judged for a
/// long time.
#[test]
fn held_samples_stay_bounded_when_the_rtt_jumps() {
    let start = Instant::now();
    let mut state = FloorState::new(start, MTU);
    // Narrow rounds at a 10 ms RTT, then every send acknowledged with a
    // smoothed RTT of 100 s, so no round is old enough to judge.
    state.on_ack(start, start, 10 * MS);
    let mut sent = Vec::new();
    for i in 0..200_000u32 {
        let at = start + Duration::from_micros(u64::from(i) * 20);
        state.on_sent(at, u64::from(MTU), 100_000);
        sent.push(at);
    }
    let now = start + Duration::from_secs(5);
    for at in sent {
        state.on_ack(now, at, Duration::from_secs(100));
    }
    state.on_end_acks(now);
    let held: usize = state.rounds.iter().map(|r| r.rtts.len()).sum();
    assert!(held <= MAX_HELD_SAMPLES, "held {held}");
    assert_eq!(held, state.held_samples);
    assert!(
        held >= MAX_HELD_SAMPLES / 2,
        "premise: the cap binds, {held}"
    );
}

/// The pool: none at 0, twice the expected share otherwise, never above the
/// cap; slots come back when the holder is dropped, and a refusal is counted.
#[test]
fn the_slot_pool_bounds_floor_gates_and_counts_refusals() {
    assert_eq!(floor_slots_for(48, 0), 0);
    assert_eq!(floor_slots_for(48, 10), 10);
    assert_eq!(floor_slots_for(48, 100), 48);
    assert_eq!(floor_slots_for(48, 60), 48);
    assert_eq!(floor_slots_for(0, 10), 0);
    let pool = FloorSlots::new(2);
    let a = pool.try_take().expect("one");
    let b = pool.try_take().expect("two");
    assert!(pool.try_take().is_none());
    assert_eq!((pool.in_use(), pool.refused()), (2, 1));
    drop(a);
    let c = pool.try_take().expect("a freed slot");
    drop((b, c));
    assert_eq!(pool.in_use(), 0);
}

/// Through the `Controller` trait: clones share the state, counts and slot
/// (the slot comes back only when the last clone is dropped), an excused
/// event never reaches Cubic, and an event above the budget does.
#[test]
fn the_controller_shares_state_across_clones_and_filters_through_the_trait() {
    use quinn::congestion::{Controller, ControllerFactory};
    let start = Instant::now();
    let pool = FloorSlots::new(1);
    let cubic = std::sync::Arc::new(quinn::congestion::CubicConfig::default()).build(start, MTU);
    let initial = cubic.window();
    let gate = FloorGate::new(cubic, start, MTU, pool.try_take().expect("a slot"));
    let counts = gate.counts();
    let mut quinns: Box<dyn Controller> = Box::new(gate);
    let clone = quinns.clone_box();
    let read_back = clone
        .clone_box()
        .into_any()
        .downcast::<FloorGate>()
        .expect("a FloorGate");
    assert!(std::sync::Arc::ptr_eq(&read_back.counts(), &counts));
    assert!(std::sync::Arc::ptr_eq(&read_back.state, &{
        let any = quinns.clone_box().into_any();
        any.downcast::<FloorGate>()
            .expect("a FloorGate")
            .state
            .clone()
    }));
    // Teach the shared state a 2% floor directly (the trait's `on_ack` needs
    // quinn's RTT estimator, which only quinn builds).
    let end = drive(
        &mut read_back.state.lock(),
        start,
        36,
        50 * MS,
        400,
        PER_ROUND,
        flat,
        |_, rng| Fate {
            extra: Duration::ZERO,
            lost: rng.chance(0.02),
        },
    )
    .end;
    let base = end + 10 * MS;
    for i in 0..100u32 {
        quinns.on_sent(base + MS * i / 4, u64::from(MTU), u64::from(i));
    }
    let before = counts.read();
    quinns.on_congestion_event(base + 30 * MS, base, false, u64::from(MTU));
    assert_eq!(
        quinns.window(),
        initial,
        "an excused loss leaves Cubic alone"
    );
    assert_eq!(
        counts.read()[FloorEvent::Excused as usize],
        before[FloorEvent::Excused as usize] + 1
    );
    // Persistent congestion passes whole through the trait.
    quinns.on_congestion_event(base + 40 * MS, base + MS, true, 4 * u64::from(MTU));
    assert!(quinns.window() < initial, "Cubic took the congestion event");
    drop(quinns);
    drop(read_back);
    assert_eq!(pool.in_use(), 1, "a clone still holds the slot");
    drop(clone);
    assert_eq!(pool.in_use(), 0, "the last clone gave it back");
}

/// `floor_selected`: nothing at 0, everything at 100 and above, the same
/// answer for the same inputs, an IPv4-mapped IPv6 address the same as the
/// IPv4 address, and close to the asked share over many addresses.
#[test]
fn floor_selection_follows_the_percent() {
    use super::super::floor_selected;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    // A fixed key, so the share over these addresses is one fixed number
    // (an unseeded key made the 2-point tolerance a 4-sigma bound, a small
    // chance of failing on any run).
    let own = {
        let _seed = crate::config::GlobalRng::seed_guard(0x0F10_0A5E);
        crate::transport::TransportKeypair::new().public().clone()
    };
    let addr = |i: u32| {
        SocketAddr::new(
            IpAddr::V4(Ipv4Addr::from(0x0a00_0000 + i)),
            40_000 + (i % 1000) as u16,
        )
    };
    let n = 10_000u32;
    for i in 0..n {
        assert!(!floor_selected(&own, addr(i), 0));
        assert!(floor_selected(&own, addr(i), 100));
        assert!(floor_selected(&own, addr(i), 255));
        assert_eq!(
            floor_selected(&own, addr(i), 37),
            floor_selected(&own, addr(i), 37)
        );
    }
    for percent in [10u8, 50] {
        let chosen = (0..n)
            .filter(|i| floor_selected(&own, addr(*i), percent))
            .count();
        let share = chosen as f64 / f64::from(n);
        let want = f64::from(percent) / 100.0;
        assert!((share - want).abs() <= 0.02, "{percent}%: {chosen} of {n}");
    }
    let mut both = 0;
    for i in 0..1000u32 {
        let v4 = addr(i);
        let IpAddr::V4(ip) = v4.ip() else {
            unreachable!()
        };
        let mapped = SocketAddr::new(IpAddr::V6(ip.to_ipv6_mapped()), v4.port());
        assert_eq!(
            floor_selected(&own, v4, 10),
            floor_selected(&own, mapped, 10),
            "{v4} vs {mapped}"
        );
        both += usize::from(floor_selected(&own, v4, 10));
    }
    assert!(both > 0, "premise: some of them are selected");
}

/// The factory builds FloorGate while the pool has a slot, and the loss gate
/// once it is empty (the refusal counted); `CappedCubic` reports which.
#[test]
fn the_factory_falls_back_to_the_loss_gate_when_the_pool_is_empty() {
    use super::super::{CappedCubic, CappedCubicFactory, LossFilter};
    use quinn::congestion::ControllerFactory;
    let pool = FloorSlots::new(1);
    let factory = std::sync::Arc::new(CappedCubicFactory::with_filter(
        Default::default(),
        LossFilter::Floor(pool.clone()),
    ));
    let build = || {
        factory
            .clone()
            .build(Instant::now(), MTU)
            .into_any()
            .downcast::<CappedCubic>()
            .expect("CappedCubic")
    };
    let first = build();
    assert_eq!(first.controller_name(), "cubic_floor");
    assert!(first.floor_counts().is_some());
    assert!(first.gate_verdicts().is_none());
    let second = build();
    assert_eq!(second.controller_name(), "cubic_gate");
    assert!(second.floor_counts().is_none());
    assert!(second.gate_verdicts().is_some());
    assert_eq!((pool.in_use(), pool.refused()), (1, 1));
    drop(first);
    assert_eq!(pool.in_use(), 0);
    assert_eq!(build().controller_name(), "cubic_floor");
}

/// A receive-heavy spell: hundreds of ACK-only datagrams (quinn passes them
/// to `on_sent`, never to `on_ack` or as lost bytes), then one lost
/// full-size datagram. It counts as one lost packet and one veto sample,
/// not as its bytes over the average datagram sent. Depends on counting
/// loss and sent in full-size datagrams rather than an average of what
/// `on_sent` saw.
#[test]
fn one_lost_datagram_after_ack_only_sends_counts_as_one_packet() {
    let (mut state, end) = run(44, 50 * MS, 400, PER_ROUND, flat, |_, rng| Fate {
        extra: Duration::ZERO,
        lost: rng.chance(0.02),
    });
    assert!(state.p0_at(end) > 0.01, "premise: a floor");
    let base = end + 10 * MS;
    for i in 0..400u32 {
        state.on_sent(
            base + Duration::from_micros(u64::from(i) * 100),
            50,
            100_000,
        );
    }
    let send_at = base + 45 * MS;
    state.on_sent(send_at, u64::from(MTU), 100_000);
    let now = send_at + 60 * MS;
    // Judge first, as `on_loss` does, so the round's index stays put; and
    // start the veto window empty, so what the loss adds is all there is.
    state.judge_rounds(now);
    state.samples.clear();
    let round = state.round_index(send_at).expect("the round");
    let lost_before = state.rounds[round].lost;
    let passed = state.on_loss(now, send_at, false, u64::from(MTU));
    let added = state.rounds[round].lost - lost_before;
    assert!((added - 1.0).abs() < 1e-9, "one packet, counted {added}");
    let lost: Vec<bool> = state.samples.iter().map(|x| x.lost).collect();
    assert_eq!(lost, vec![true], "one veto sample");
    // The round sent 400 x 50 B of ACK-only datagrams and one full one:
    // about 17.7 full-size datagrams, so at p0 2% its budget excuses one.
    assert_eq!(passed, None, "{:?}", state.counts().read());
}

/// Losses are fractional datagrams (bytes over the MTU) against a budget of
/// whole datagrams: one MTU and a 300 B tail, then a 900 B loss, are 2.0
/// datagrams together and fit a budget of 2 (the round's allowance, `mean +
/// 3 sigma`, is just over 2 here). Flooring what was left after each loss
/// refused the second, whose 0.75 left under one datagram, and cut Cubic
/// for it. Depends on flooring the allowance rather than the difference.
#[test]
fn a_datagram_and_a_tail_fit_a_budget_of_two() {
    let (mut state, end) = run(61, 50 * MS, 400, PER_ROUND, flat, |_, rng| Fate {
        extra: Duration::ZERO,
        lost: rng.chance(0.05),
    });
    let p0 = state.p0_at(end);
    assert!((0.04..0.06).contains(&p0), "p0 {p0}");
    // The smallest round whose allowance reaches 2 datagrams.
    let allowance = |n: u32| {
        let mean = p0 * f64::from(n);
        mean + 3.0 * mean.sqrt()
    };
    let n = (1..100u32).find(|&n| allowance(n) >= 2.0).expect("a round");
    assert!(allowance(n) < 2.25, "premise: {} at {n}", allowance(n));
    let base = end + 10 * MS;
    for i in 0..n {
        state.on_sent(base + MS * i, u64::from(MTU), 100_000);
    }
    let (partial, passed) = (
        count(&state, FloorEvent::Partial),
        count(&state, FloorEvent::Passed),
    );
    let first = state.on_loss(base + 30 * MS, base, false, u64::from(MTU) + 300);
    assert_eq!(
        first,
        None,
        "1.25 datagrams fit: {:?}",
        state.counts().read()
    );
    let second = state.on_loss(base + 31 * MS, base + MS, false, 900);
    assert_eq!(second, None, "0.75 more fits: {:?}", state.counts().read());
    assert_eq!(count(&state, FloorEvent::Partial), partial, "no partial");
    assert_eq!(count(&state, FloorEvent::Passed), passed, "no pass");
}

/// The MTU changes in the middle of a round: sent datagrams are counted at
/// the MTU in force when they were sent, so 5 full datagrams at 1200 B and 5
/// at 600 B are 10 datagrams (not 15, as all 9000 B over the new MTU would
/// say). Depends on `sent` being kept in datagram units at send time.
#[test]
fn an_mtu_change_mid_round_counts_each_send_at_its_own_mtu() {
    use quinn::congestion::{Controller, ControllerFactory};
    let start = Instant::now();
    let pool = FloorSlots::new(1);
    let cubic = std::sync::Arc::new(quinn::congestion::CubicConfig::default()).build(start, MTU);
    let mut gate = FloorGate::new(cubic, start, MTU, pool.try_take().expect("a slot"));
    let base = start + Duration::from_secs(1);
    for i in 0..5u32 {
        gate.on_sent(base + MS * i, u64::from(MTU), u64::from(i));
    }
    gate.on_mtu_update(600);
    for i in 5..10u32 {
        gate.on_sent(base + MS * i, 600, u64::from(i));
    }
    let state = gate.state.lock();
    assert_eq!(state.rounds.len(), 1, "one round");
    let sent = state.rounds[0].sent;
    assert!((sent - 10.0).abs() < 1e-9, "sent {sent}");
}
