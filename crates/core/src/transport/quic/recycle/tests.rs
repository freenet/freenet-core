//! Tests for [`super::AckWatch`], [`super::CappedCubic`] and the recycle
//! constants. The guards on a live path are tested in `path::tests`.

use super::*;

const SEC: u64 = 1_000_000_000;

/// A reading of [`CapHolds`] with no cap.
const NO_CAP: CapHoldReading = CapHoldReading {
    holds: 0,
    held_now: false,
    validity: Duration::ZERO,
    longest_wait: Duration::ZERO,
};

/// The ticks of the window (`window / tick`), and the tick a window
/// started at tick `start` closes at.
fn closes_at(start: u64) -> u64 {
    start + ACK_WATCH_WINDOW.as_secs() / ACK_WATCH_TICK.as_secs()
}

/// The tick at which the dark-path rule closes a spell that started at
/// tick `start`, with a send every tick and no round trip known, as a
/// literal: the window (10 s, 5 ticks) ends at `start + 5`, the first
/// post-window send is seen at `start + 6`, the second round at `start + 7`,
/// and its grace (one tick, the least) ends at `start + 8`.
fn dark_closes_at(start: u64) -> u64 {
    start + 8
}

/// What one sample reads, in the units `AckSample::synthetic` takes.
#[derive(Clone, Copy)]
struct Reading {
    acked: u64,
    /// Batches of acknowledgements; [`reading`] makes it `acked` (every
    /// `on_ack` comes in a batch), [`Reading::batches`] sets it.
    batches: u64,
    outstanding: u64,
    sent: u64,
    received: u64,
    /// Hold events of the egress cap and whether it holds a QUIC transmit
    /// now ([`Reading::cap_held`]); a hold stays valid for `cap_validity`
    /// with no new event (an hour unless a test sets it).
    cap_holds: u64,
    cap_held_now: bool,
    cap_validity: Duration,
    /// The credit watch's readings ([`Reading::credit`]).
    credit: Credit,
    /// quinn's smoothed round trip ([`Reading::rtt`]); zero if unknown.
    rtt: Duration,
}

/// What the credit watch reads ([`CreditWatch`]), all 0 unless a test sets
/// them.
#[derive(Clone, Copy, Default)]
struct Credit {
    acked_bytes: u64,
    congestion_limited_batches: u64,
    blocked: u64,
    stream_frames: u64,
    writers: usize,
}

const fn reading(acked: u64, outstanding: u64, sent: u64, received: u64) -> Reading {
    Reading {
        acked,
        batches: acked,
        cap_holds: 0,
        cap_held_now: false,
        cap_validity: Duration::from_secs(3600),
        credit: Credit {
            acked_bytes: 0,
            congestion_limited_batches: 0,
            blocked: 0,
            stream_frames: 0,
            writers: 0,
        },
        outstanding,
        sent,
        received,
        rtt: Duration::ZERO,
    }
}

impl Reading {
    /// The same reading with `batches` batches of acknowledgements.
    const fn batches(self, batches: u64) -> Self {
        Self { batches, ..self }
    }

    /// The same reading with the egress cap holding a QUIC transmit, held
    /// `holds` times so far.
    const fn cap_held(self, holds: u64) -> Self {
        Self {
            cap_holds: holds,
            cap_held_now: true,
            ..self
        }
    }

    /// The same reading with holds valid for `validity` with no new event.
    const fn cap_validity(self, validity: Duration) -> Self {
        Self {
            cap_validity: validity,
            ..self
        }
    }

    /// The same reading with `holds` hold events so far and none held now.
    const fn cap_events(self, holds: u64) -> Self {
        Self {
            cap_holds: holds,
            cap_held_now: false,
            ..self
        }
    }

    /// The same reading with these credit-watch readings.
    const fn credit(self, credit: Credit) -> Self {
        Self { credit, ..self }
    }

    /// The same reading with quinn's smoothed round trip at `rtt`.
    const fn rtt(self, rtt: Duration) -> Self {
        Self { rtt, ..self }
    }

    /// The same reading with no transmit held now.
    const fn released(self) -> Self {
        Self {
            cap_held_now: false,
            ..self
        }
    }
}

/// Feed a watch one sample per `ACK_WATCH_TICK`, from tick 1 to `ticks`
/// (tick 0 is the first sample); the first tick at which it said close.
fn run(ticks: u64, at: impl FnMut(u64) -> Reading) -> Option<u64> {
    run_why(ticks, at).map(|(tick, _)| tick)
}

/// [`run`], with why the watch said close.
fn run_why(ticks: u64, mut at: impl FnMut(u64) -> Reading) -> Option<(u64, Stall)> {
    let record = Arc::default();
    let sample = |r: Reading| {
        AckSample::synthetic(
            &record,
            r.acked,
            r.batches,
            r.outstanding,
            r.sent,
            r.received,
            CapHoldReading {
                holds: r.cap_holds,
                held_now: r.cap_held_now,
                validity: r.cap_validity,
                longest_wait: Duration::ZERO,
            },
        )
        .with_credit(
            r.credit.acked_bytes,
            r.credit.congestion_limited_batches,
            r.credit.blocked,
            r.credit.stream_frames,
            r.credit.writers,
        )
        .with_rtt(r.rtt)
    };
    let mut watch = AckWatch::new(ACK_WATCH_WINDOW, sample(at(0)), false);
    (1..=ticks).find_map(|tick| {
        watch
            .observe(tick * ACK_WATCH_TICK.as_secs() * SEC, sample(at(tick)))
            .then(|| (tick, watch.stall().expect("a reason")))
    })
}

/// [`run_why`] on a watch observing for `quic_dark_episode_<label>`, on a path
/// that carries data or not; also the dark-episode counts once the watch is
/// dropped (`DARK_EPISODE_LABELS` order).
fn run_observed(
    ticks: u64,
    carries_data: bool,
    at: impl FnMut(u64) -> Reading,
) -> (Option<(u64, Stall)>, Vec<u64>) {
    let (closed, snapshot) = run_observed_snapshot(ticks, carries_data, at);
    (closed, snapshot.dark_episodes)
}

/// [`run_observed`], with the whole snapshot of the node's QUIC data counts.
fn run_observed_snapshot(
    ticks: u64,
    carries_data: bool,
    at: impl FnMut(u64) -> Reading,
) -> (
    Option<(u64, Stall)>,
    crate::transport::metrics::QuicDataSnapshot,
) {
    run_observed_snapshot_with(ticks, carries_data, false, at)
}

/// [`run_observed_snapshot`] on a path that has a UDP session to fall back to,
/// or not (the `udp_fallback` of `AckWatch::new`).
fn run_observed_snapshot_with(
    ticks: u64,
    carries_data: bool,
    udp_fallback: bool,
    mut at: impl FnMut(u64) -> Reading,
) -> (
    Option<(u64, Stall)>,
    crate::transport::metrics::QuicDataSnapshot,
) {
    let counters: &'static crate::transport::metrics::QuicDataCounters =
        Box::leak(Box::new(crate::transport::metrics::QuicDataCounters::new()));
    let record = Arc::default();
    let sample = |r: Reading| {
        AckSample::synthetic(
            &record,
            r.acked,
            r.batches,
            r.outstanding,
            r.sent,
            r.received,
            CapHoldReading {
                holds: r.cap_holds,
                held_now: r.cap_held_now,
                validity: r.cap_validity,
                longest_wait: Duration::ZERO,
            },
        )
    };
    let flag = Arc::new(std::sync::atomic::AtomicBool::new(carries_data));
    let mut watch =
        AckWatch::new(ACK_WATCH_WINDOW, sample(at(0)), udp_fallback).observing(flag, counters);
    let closed = (1..=ticks).find_map(|tick| {
        watch
            .observe(tick * ACK_WATCH_TICK.as_secs() * SEC, sample(at(tick)))
            .then(|| (tick, watch.stall().expect("a reason")))
    });
    drop(watch);
    (closed, counters.snapshot(true))
}

/// A dark episode on a path that carries data is counted in the carried
/// family as well, by the same decision; one on a path that carries none is
/// not. Both a closed episode and one that recovered.
#[test]
fn a_dark_episode_on_a_data_path_is_also_counted_as_carried() {
    let spell = |t: u64| reading(5, 1200, 10 + t.min(15), 100 + t.saturating_sub(15));
    let (_, shadow) = run_observed_snapshot(40, false, spell);
    assert_eq!(shadow.dark_episodes, vec![0, 0, 0, 1, 0, 0, 0, 0]);
    assert_eq!(shadow.carried_dark_episodes, vec![0; 8]);
    let (_, data) = run_observed_snapshot(40, true, spell);
    assert_eq!(data.dark_episodes, vec![0, 0, 0, 0, 0, 0, 0, 1]);
    assert_eq!(data.carried_dark_episodes, data.dark_episodes);
    let short = |t: u64| reading(5, 1200, 10 + t.min(2), 100 + t.saturating_sub(2));
    let (_, data) = run_observed_snapshot(10, true, short);
    assert_eq!(data.carried_dark_episodes, vec![1, 0, 0, 0, 0, 0, 0, 0]);
}

/// A dark spell of 30 s (sends from tick 1, the peer heard from again at tick
/// 16) on a path that carries no data is not closed and is counted to its end:
/// 30 s, in `recovered_lt_120s`. On a path that carries data (and, as a watch
/// built with `udp_fallback` false is, has no UDP session) the dark-path rule
/// closes it at the window, counted `closed_at_window`.
#[test]
fn a_path_without_data_counts_a_dark_spell_to_its_end() {
    let spell = |t: u64| reading(5, 1200, 10 + t.min(15), 100 + t.saturating_sub(15));
    let (closed, counts) = run_observed(40, false, spell);
    assert_eq!(closed, None, "a path that carries no data is not closed");
    assert_eq!(counts, vec![0, 0, 0, 1, 0, 0, 0, 0]);
    let (closed, counts) = run_observed(40, true, spell);
    assert_eq!(closed, Some((dark_closes_at(1), Stall::Dark)));
    assert_eq!(counts, vec![0, 0, 0, 0, 0, 0, 0, 1]);
}

/// On a data path with a UDP session the dark rule does not close
/// (`DARK_CLOSES_WITH_UDP`): a spell that stays dark for 150 s (past quinn's
/// 120 s idle timeout, which ends such a path in production) is never closed,
/// is counted once as a would-close, and runs to its end, `unrecovered`. The
/// same spell on a path with no UDP session (a native path) still closes at
/// the window.
#[test]
fn a_data_path_with_udp_is_not_closed_dark_and_counts_the_close_once() {
    let dark = |t: u64| reading(5, 1200, 10 + t, 100);
    let ticks = 150 / ACK_WATCH_TICK.as_secs();
    let (closed, snap) = run_observed_snapshot_with(ticks, true, true, dark);
    assert_eq!(
        closed, None,
        "a path with UDP is not closed by the dark rule"
    );
    assert_eq!(snap.stall_would_close[Stall::Dark.index()], 1);
    assert_eq!(snap.stall_closes[Stall::Dark.index()], 0);
    assert_eq!(snap.carried_dark_episodes, vec![0, 0, 0, 0, 0, 1, 0, 0]);
    let (closed, snap) = run_observed_snapshot_with(ticks, true, false, dark);
    assert_eq!(closed, Some((dark_closes_at(1), Stall::Dark)));
    assert_eq!(snap.stall_would_close[Stall::Dark.index()], 0);
}

/// The watch publishes whether the dark rule would have closed the path in the
/// episode in progress, for the stall close (`route`): on a path with a UDP
/// session, set at the sample the rule would have closed at
/// (`dark_closes_at`), kept while the episode lasts, cleared when the peer is
/// heard again. A path whose peer keeps sending (a one-way break: only this
/// side's packets are lost) never sets it, so the stall close stays available
/// there.
#[test]
fn the_watch_publishes_that_the_dark_rule_would_have_closed() {
    let record = Arc::default();
    let sample = |r: Reading| {
        AckSample::synthetic(
            &record,
            r.acked,
            r.batches,
            r.outstanding,
            r.sent,
            r.received,
            NO_CAP,
        )
    };
    let run = |at: &dyn Fn(u64) -> Reading, ticks: u64| {
        let flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut watch =
            AckWatch::new(ACK_WATCH_WINDOW, sample(at(0)), true).publishing_dark(flag.clone());
        (1..=ticks)
            .map(|tick| {
                let closed = watch.observe(tick * ACK_WATCH_TICK.as_secs() * SEC, sample(at(tick)));
                assert!(!closed, "a path with UDP is not closed dark");
                let published = flag.load(std::sync::atomic::Ordering::Acquire);
                assert_eq!(published, watch.would_have_closed_dark());
                published
            })
            .collect::<Vec<_>>()
    };
    // Sends at ticks 1-20, the peer heard again at tick 21.
    let dark = |t: u64| reading(5, 1200, 10 + t.min(20), 100 + t.saturating_sub(20));
    let seen = run(&dark, 23);
    let expected: Vec<bool> = (1..=23u64)
        .map(|t| t >= dark_closes_at(1) && t <= 20)
        .collect();
    assert_eq!(seen, expected);
    // This side's sends go unanswered, the peer keeps sending.
    let one_way = |t: u64| reading(5, 1200, 10 + t, 100 + t);
    assert!(run(&one_way, 4).iter().all(|set| !set));
}

/// The watch publishes the last sample of a dark episode that has lasted at
/// least the window (10 s), on the caller's clock, for the strike check
/// (`path::StrikeCheck`): from the sample the episode reaches the window to
/// the sample that ends it (the peer heard again at tick 21); nothing for a
/// spell shorter than the window, or while the peer keeps sending.
#[test]
fn the_watch_publishes_the_last_sample_of_a_long_dark_episode() {
    let record = Arc::default();
    let sample = |r: Reading| {
        AckSample::synthetic(
            &record,
            r.acked,
            r.batches,
            r.outstanding,
            r.sent,
            r.received,
            NO_CAP,
        )
    };
    let run = |at: &dyn Fn(u64) -> Reading, ticks: u64| {
        let published = Arc::new(AtomicU64::new(0));
        let mut watch = AckWatch::new(ACK_WATCH_WINDOW, sample(at(0)), true)
            .publishing_long_dark(published.clone());
        (1..=ticks)
            .map(|tick| {
                watch.observe(tick * ACK_WATCH_TICK.as_secs() * SEC, sample(at(tick)));
                published.load(Ordering::Acquire) / SEC
            })
            .collect::<Vec<_>>()
    };
    // Sends at ticks 1-20 (from 2 s), the peer heard again at tick 21: the
    // episode starts at tick 1 and reaches 10 s at tick 6 (12 s).
    let dark = |t: u64| reading(5, 1200, 10 + t.min(20), 100 + t.saturating_sub(20));
    let expected: Vec<u64> = (1..=23u64)
        .map(|t| match t {
            ..=5 => 0,
            6..=21 => 2 * t,
            _ => 42,
        })
        .collect();
    assert_eq!(run(&dark, 23), expected);
    // A 6 s spell: never long.
    let brief = |t: u64| reading(5, 1200, 10 + t.min(3), 100 + t.saturating_sub(3));
    assert!(run(&brief, 8).iter().all(|at| *at == 0));
    // This side's sends unanswered while the peer keeps sending: not dark.
    let heard = |t: u64| reading(5, 1200, 10 + t, 100 + t);
    assert!(run(&heard, 4).iter().all(|at| *at == 0));
}

/// On a data path with a UDP session, an outage of 90 s (sends from tick 1,
/// the peer heard again at tick 46), longer than the dark rule's close, is
/// survived: counted once as a would-close and then as recovered in under
/// 120 s. A second dark episode later counts its own would-close.
#[test]
fn a_data_path_with_udp_survives_a_long_outage_and_counts_each_episode() {
    let spell = |t: u64| reading(5, 1200, 10 + t.min(45), 100 + t.saturating_sub(45));
    let (closed, snap) = run_observed_snapshot_with(60, true, true, spell);
    assert_eq!(closed, None);
    assert_eq!(snap.stall_would_close[Stall::Dark.index()], 1);
    assert_eq!(snap.carried_dark_episodes, vec![0, 0, 0, 1, 0, 0, 0, 0]);
    // Two spells of 90 s, heard from between them.
    let twice = |t: u64| {
        if t <= 46 {
            reading(5, 1200, 10 + t.min(45), 100 + t.saturating_sub(45))
        } else {
            let u = t - 46;
            reading(5, 1200, 56 + u.min(45), 101 + u.saturating_sub(45))
        }
    };
    let (closed, snap) = run_observed_snapshot_with(100, true, true, twice);
    assert_eq!(closed, None);
    assert_eq!(snap.stall_would_close[Stall::Dark.index()], 2);
}

/// Short spells land in the short buckets (4 s and 8 s, read at the ticks),
/// and one still going when the watch ends is `unrecovered`.
#[test]
fn dark_spells_are_counted_by_how_long_they_lasted() {
    // Sends at ticks 1-2, heard from again at tick 3: 4 s.
    let (_, counts) = run_observed(10, false, |t| {
        reading(5, 1200, 10 + t.min(2), 100 + t.saturating_sub(2))
    });
    assert_eq!(counts, vec![1, 0, 0, 0, 0, 0, 0, 0]);
    // Sends at ticks 1-4, heard from again at tick 5: 8 s.
    let (_, counts) = run_observed(10, false, |t| {
        reading(5, 1200, 10 + t.min(4), 100 + t.saturating_sub(4))
    });
    assert_eq!(counts, vec![0, 1, 0, 0, 0, 0, 0, 0]);
    // Dark to the end of the watch.
    let (closed, counts) = run_observed(30, false, |t| reading(5, 1200, 10 + t, 100));
    assert_eq!(closed, None);
    assert_eq!(counts, vec![0, 0, 0, 0, 0, 1, 0, 0]);
}

/// A dark spell that the egress cap interrupts (it holds this side's sends
/// from tick 3) ends there, counted `cap_held`: whether the peer is dark can
/// no longer be told, and the episode is not dropped uncounted.
#[test]
fn a_dark_spell_ended_by_a_cap_hold_is_counted_cap_held() {
    let (closed, counts) = run_observed(10, false, |t| {
        let reading = reading(5, 1200, 10 + t, 100);
        if t >= 3 {
            reading.cap_held(t - 2)
        } else {
            reading
        }
    });
    assert_eq!(closed, None);
    assert_eq!(counts, vec![0, 0, 0, 0, 0, 0, 1, 0]);
}

/// Feed a watch the readings `at(i)` taken at `times[i]` seconds; the first
/// index at which it said close, and why.
fn run_at(times: &[u64], mut at: impl FnMut(usize) -> Reading) -> Option<(usize, Stall)> {
    let record = Arc::default();
    let sample = |r: Reading| {
        AckSample::synthetic(
            &record,
            r.acked,
            r.batches,
            r.outstanding,
            r.sent,
            r.received,
            NO_CAP,
        )
    };
    let mut watch = AckWatch::new(ACK_WATCH_WINDOW, sample(at(0)), false);
    (1..times.len()).find_map(|i| {
        watch
            .observe(times[i] * SEC, sample(at(i)))
            .then(|| (i, watch.stall().expect("a reason")))
    })
}

/// This side's runtime stalls for 30 s between two samples (a late tick, or
/// a suspended host) while a send is outstanding on a live path: the late
/// sample counts as one tick, so the path is not closed as dark, and the
/// peer's acknowledgement at the next sample ends the spell. A path that
/// stays dark after the stall still closes, a window of samples later.
#[test]
fn a_stall_of_this_sides_runtime_does_not_close_the_path() {
    // Samples every 2 s, then one 30 s late, then every 2 s again.
    let times: Vec<u64> = (0..=3)
        .map(|i| 2 * i)
        .chain((0..=20).map(|i| 36 + 2 * i))
        .collect();
    // Sends at every sample from index 1, acknowledged at index 8 (42 s,
    // 16 s on the watch's clock). Read on the raw clock, the window would be
    // over at the first sample after the stall, the two post-window rounds
    // seen at indexes 5 and 6, and the path closed at index 7, before the
    // acknowledgement.
    let recovered = run_at(&times, |i| {
        if i >= 8 {
            reading(6, 0, 18, 100 + i as u64)
        } else {
            reading(5, 1200, 10 + i as u64, 100)
        }
    });
    assert_eq!(recovered, None, "a stall of our own is not darkness");
    // Dark from index 1 to the end: the stall counts as one tick (index 4 is
    // 8 s on the watch's clock), so the window ends at index 6 (12 s), the
    // post-window rounds are seen at indexes 7 and 8, and the close comes at
    // index 9, not at the first samples after the stall.
    let dark = run_at(&times, |i| reading(5, 1200, 10 + i as u64, 100));
    assert_eq!(dark, Some((9, Stall::Dark)));
}

/// A send at tick 1, never acknowledged, while the peer sends every tick:
/// closed exactly a window after tick 1, not a tick earlier.
#[test]
fn an_unacknowledged_send_while_the_peer_sends_closes_after_the_window() {
    let closed = run(100, |t| reading(5, 0, 10 + t.min(1), 100 + t));
    assert_eq!(closed, Some(closes_at(1)));
}

/// Fix for the review's finding 3: an acknowledgement at tick 3 that leaves
/// packets outstanding starts the window there, with nothing new sent after
/// it; the peer then acknowledges nothing more while it keeps sending.
/// Closed a window after tick 3.
#[test]
fn packets_left_outstanding_by_an_acknowledgement_close_after_the_window() {
    let closed = run(100, |t| {
        let acked = if t >= 3 { 6 } else { 5 };
        reading(acked, 1200, 10, 100 + t)
    });
    assert_eq!(closed, Some(closes_at(3)));
}

/// quinn's probe backoff on an 800 ms path whose peer only acknowledges:
/// after the last acknowledgement this side sends only at its probes (here
/// at 2, 6, 14 and 30 s: ticks 1, 3, 7 and 15), and nothing comes back until
/// a probe is answered. The path is dark past the window (tick 6). The
/// probe at 14 s is the first round sent after the window; whether it met
/// an outage or was lost to tail losses (15%: a lost probe pair, or the
/// peer's acknowledgement of it), one round is not enough to close. The
/// second round, at 30 s, is answered at 32 s, inside its grace (three round
/// trips, 2.4 s): not closed. Answered at 14 s's round instead (16 s): not
/// closed either. Never answered: closed at the first sample past the
/// second round's grace, 34 s (tick 17).
#[test]
fn a_dark_spell_survives_a_lost_post_window_probe_round() {
    let rtt = Duration::from_millis(800);
    let sent = |t: u64| {
        10 + u64::from(t >= 1) + u64::from(t >= 3) + u64::from(t >= 7) + u64::from(t >= 15)
    };
    let watch = |answered_at: Option<u64>| {
        let record = Arc::default();
        let sample = |t: u64| {
            let (acked, outstanding, received) = if answered_at.is_some_and(|at| t >= at) {
                (6, 0, 101)
            } else {
                (5, 1200, 100)
            };
            AckSample::synthetic(
                &record,
                acked,
                acked,
                outstanding,
                sent(t),
                received,
                NO_CAP,
            )
            .with_rtt(rtt)
        };
        let mut watch = AckWatch::new(ACK_WATCH_WINDOW, sample(0), false);
        (1..=40u64).find_map(|t| {
            watch
                .observe(t * 2 * SEC, sample(t))
                .then(|| (t, watch.stall().expect("a reason")))
        })
    };
    assert_eq!(watch(Some(16)), None, "the second round answered");
    assert_eq!(watch(Some(8)), None, "the first round answered");
    assert_eq!(watch(None), Some((17, Stall::Dark)));
}

/// An acknowledgement that leaves nothing outstanding, with nothing sent
/// after it: no window, however long the peer sends.
#[test]
fn an_acknowledgement_of_everything_starts_no_window() {
    let closed = run(100, |t| {
        let acked = if t >= 3 { 6 } else { 5 };
        reading(acked, 0, 10 + t.min(2), 100 + t)
    });
    assert_eq!(closed, None);
}

/// The peer silent throughout while this side keeps sending and nothing is
/// acknowledged: a dark path, closed once a send made after the window has
/// gone unanswered for its grace ([`dark_closes_at`]), without waiting for
/// quinn's idle timeout.
#[test]
fn a_silent_peer_with_sends_outstanding_is_a_dark_path() {
    assert_eq!(
        run_why(100, |t| reading(5, 1200, 10 + t, 100)),
        Some((dark_closes_at(1), Stall::Dark))
    );
}

/// One sample with nothing from the peer inside the window does not end it
/// (its packets may arrive with gaps longer than a tick); two in a row do,
/// and the next send then starts a new window.
#[test]
fn two_samples_in_a_row_with_nothing_from_the_peer_end_the_window() {
    // Sends every tick; nothing from the peer at tick 4 only.
    let closed = run(100, |t| {
        let received = if t >= 4 { 99 + t } else { 100 + t };
        reading(5, 0, 10 + t, received)
    });
    assert_eq!(closed, Some(closes_at(1)));
    // Nothing from the peer at ticks 4 and 5: the window ends at 5, and
    // the send at tick 6 starts the next one. The dark-path window those two
    // silent samples start ends when the peer is heard again.
    let closed = run_why(100, |t| {
        let received = match t {
            0..=3 => 100 + t,
            4 | 5 => 103,
            _ => 98 + t,
        };
        reading(5, 0, 10 + t, received)
    });
    assert_eq!(closed, Some((closes_at(6), Stall::NotAcknowledging)));
}

/// Review finding (second round): a window started by an acknowledgement
/// that left bytes outstanding ends when quinn later declares those bytes
/// lost, with nothing sent since. Without that, a node that mostly receives
/// and whose last ack-eliciting packet is lost would be closed while the
/// peer keeps sending.
#[test]
fn a_window_ends_when_its_outstanding_bytes_are_declared_lost() {
    let closed = run(100, |t| {
        let acked = if t >= 3 { 6 } else { 5 };
        let outstanding = if t >= 5 { 0 } else { 1200 };
        reading(acked, outstanding, 10, 100 + t)
    });
    assert_eq!(closed, None);
}

/// A send made after the latest batch of acknowledgements stays
/// outstanding while quinn's loss timer declares the bytes left from that
/// batch lost, with no new batch (the timer declares loss only below the
/// largest acknowledged packet, so not the send): the window goes on and
/// closes.
#[test]
fn a_send_after_the_latest_acknowledgement_keeps_the_window_open() {
    let closed = run(100, |t| {
        let outstanding = if t >= 4 { 0 } else { 1200 };
        reading(5, outstanding, 10 + t.min(1), 100 + t)
    });
    assert_eq!(closed, Some(closes_at(1)));
}

/// Review finding (third round): a batch of acknowledgements with no
/// `on_ack` (the peer acknowledged only this side's acknowledgement-only
/// packets) runs quinn's loss detection, which may declare the latched send
/// lost. Such a batch clears the latch, and with nothing left in flight the
/// window ends: no close while the peer keeps sending.
#[test]
fn a_batch_without_new_acknowledgements_clears_a_latched_send() {
    let closed = run(100, |t| {
        // A send at tick 1, never acknowledged; at tick 3 a batch that
        // acknowledges only acknowledgement-only packets and leaves nothing
        // in flight.
        let batches = if t >= 3 { 6 } else { 5 };
        reading(5, 0, 10 + t.min(1), 100 + t).batches(batches)
    });
    assert_eq!(closed, None);
}

/// Review finding (fourth round): quinn counts a transmit's frames when it
/// builds it, and a saturated egress cap can hold it longer than the
/// window. A send at tick 1 whose transmit the cap holds from tick 1 to
/// tick 9, while the peer sends every tick and acknowledges nothing (its
/// acknowledgement cannot come before the send leaves): no close while
/// held, and the latch is gone afterwards.
#[test]
fn a_send_held_by_the_egress_cap_starts_no_window() {
    let closed = run(40, |t| {
        let r = reading(5, 0, 10 + t.min(1), 100 + t).cap_held(1);
        if (1..=9).contains(&t) {
            r
        } else {
            r.released()
        }
    });
    assert_eq!(closed, None);
}

/// A hold that starts and ends between two samples is seen through the
/// hold events (`holds` goes from 0 to 1 while `held_now` stays false): the
/// send latched at tick 1 may be the transmit that waited, so the window
/// and the latch end, and with nothing sent since there is no close.
#[test]
fn a_hold_between_two_samples_ends_the_window() {
    let closed = run(40, |t| {
        let r = reading(5, 0, 10 + t.min(1), 100 + t);
        if t >= 3 { r.cap_events(1) } else { r }
    });
    assert_eq!(closed, None);
}

/// A hold reported with no new event for longer than its validity was left
/// by a connection that ended (its poller is never polled again), and stops
/// pausing the watch: a send after that starts a window that closes.
#[test]
fn a_hold_past_its_validity_no_longer_pauses_the_watch() {
    let closed = run(40, |t| {
        // Held from the start with one event, valid for 4 s; first seen at
        // tick 1 (2 s), so live through tick 3 (6 s) and stale from tick 4.
        // Sends from tick 5 on, the peer sending every tick.
        reading(5, 0, 10 + t.saturating_sub(4), 100 + t)
            .cap_held(1)
            .cap_validity(Duration::from_secs(4))
    });
    assert_eq!(closed, Some(closes_at(5)));
}

/// An outage in both directions longer than the window, with this side's
/// probes unacknowledged, is a dark path: closed a window after the first
/// probe. One shorter than the window is not: after it, packets still
/// outstanding but nothing new sent and nothing acknowledged (the probe
/// timer is backed off), while the peer sends every tick, start no window,
/// and the probe at tick 30 is acknowledged at tick 31.
#[test]
fn only_an_outage_longer_than_the_window_closes() {
    let long = run_why(200, |t| reading(5, 1200, 10 + t.min(15), 100));
    assert_eq!(long, Some((dark_closes_at(1), Stall::Dark)));
    let closed = run(200, |t| match t {
        // The outage, shorter than the window: probes, nothing from the
        // peer.
        0..=3 => reading(5, 1200, 10 + t, 100),
        // Recovered: the peer sends every tick, nothing of ours moves.
        4..=29 => reading(5, 1200, 13, 100 + t),
        // The backed-off probe, then its acknowledgement.
        30 => reading(5, 1200, 14, 100 + t),
        _ => reading(6, 0, 14, 100 + t),
    });
    assert_eq!(closed, None);
}

/// An acknowledgement in the sample the close would have come at prevents
/// it. A peer that acknowledges something within every window is never
/// closed: the guard is a conformance check, not a liveness check.
#[test]
fn an_acknowledgement_at_the_closing_tick_prevents_the_close() {
    // The acknowledgement leaves packets outstanding, so it is the
    // acknowledgement itself, not an empty flight, that holds the close off.
    let at_close = closes_at(1);
    let closed = run(at_close, |t| {
        let (acked, outstanding) = if t >= at_close { (6, 1200) } else { (5, 0) };
        reading(acked, outstanding, 10 + t, 100 + t)
    });
    assert_eq!(closed, None);
    // And a peer acknowledging once every window, sends throughout.
    let closed = run(1000, |t| reading(5 + t / closes_at(0), 0, 10 + t, 100 + t));
    assert_eq!(closed, None);
}

/// Nothing sent: idle, never closed, however much the peer sends.
#[test]
fn an_idle_path_is_never_closed() {
    assert_eq!(run(1000, |t| reading(5, 0, 10, 100 + t)), None);
}

/// A keepalive every 15 s, acknowledged one round trip (here up to 9 s)
/// later, with the peer sending every tick: never closed.
#[test]
fn a_slow_conforming_peer_is_never_closed() {
    for rtt in [1, 3, 9] {
        let closed = run(1000, |tick| {
            let t = tick * ACK_WATCH_TICK.as_secs();
            let pings = t / 15 + 1;
            let acked = t.saturating_sub(rtt) / 15 + u64::from(t >= rtt);
            let outstanding = if acked < pings { 50 } else { 0 };
            reading(acked, outstanding, pings, t)
        });
        assert_eq!(closed, None, "rtt {rtt} s");
    }
}

/// A busy conforming peer: sends and acknowledgements every tick, with
/// packets always outstanding: never closed.
#[test]
fn a_busy_conforming_peer_is_never_closed() {
    assert_eq!(run(1000, |t| reading(t * 7, 30_000, t * 9, t * 11)), None);
}

/// A new controller (a new record) ends the window, like an
/// acknowledgement with nothing known to be outstanding.
#[test]
fn a_new_controller_restarts_the_window() {
    let first: Arc<Mutex<AckState>> = Arc::default();
    let second: Arc<Mutex<AckState>> = Arc::default();
    let s = |record, sent, received| AckSample::synthetic(record, 0, 0, 0, sent, received, NO_CAP);
    let mut watch = AckWatch::new(ACK_WATCH_WINDOW, s(&first, 0, 0), false);
    assert!(!watch.observe(2 * SEC, s(&first, 1, 1)));
    assert!(!watch.observe(4 * SEC, s(&second, 2, 2)));
    assert!(!watch.observe(6 * SEC, s(&second, 3, 3)));
    for at in [8, 10, 12, 14] {
        assert!(!watch.observe(at * SEC, s(&second, at, at)));
    }
    assert!(watch.observe(16 * SEC, s(&second, 16, 16)));
}

/// Every frame kind except ACK and CONNECTION_CLOSE counts as
/// ack-eliciting; every kind counts as received.
#[test]
fn ack_and_close_frames_are_not_ack_eliciting() {
    let mut frames = FrameStats::default();
    frames.acks = 1000;
    frames.connection_close = 7;
    assert_eq!(ack_eliciting_frames(&frames), 0);
    assert_eq!(frames_received(&frames), 1007);
    frames.ping = 1;
    frames.stream = 2;
    frames.max_streams_uni = 3;
    frames.handshake_done = 4;
    assert_eq!(ack_eliciting_frames(&frames), 10);
    assert_eq!(frames_received(&frames), 1017);
}

/// The values the node runs with, written out, and the relation the window
/// logic needs (several samples per window).
#[test]
fn the_production_values_are_pinned() {
    assert_eq!(SEND_ABORT_LIMIT, 4096);
    assert_eq!(ACK_WATCH_WINDOW, Duration::from_secs(10));
    assert_eq!(ACK_WATCH_TICK, Duration::from_secs(2));
    assert!(ACK_WATCH_WINDOW > 2 * ACK_WATCH_TICK);
    // The liveness rules' values, as literals: the tests that take their
    // windows from these constants stay green if one changes, so the change
    // must show up here.
    assert_eq!(DARK_GRACE_MAX, Duration::from_secs(10));
    assert_eq!(FLOOR_RATE_BYTES_PER_SEC, 32 * 1024);
    assert_eq!(CREDIT_LIMITED_MIN, Duration::from_secs(4));
    assert_eq!(CREDIT_FLOOR_RTT_MAX, Duration::from_secs(4));
    assert_eq!(credit_floor_rate(Duration::from_secs(4)), 16 * 1024);
    assert_eq!(STREAM_CREDIT_WINDOW, Duration::from_secs(60));
    assert_eq!(STREAM_CREDIT_FREED, 9);
    assert_eq!(ACK_WAIT_EXPIRY_LIMIT, 3);
    assert_eq!(DARK_CLOSE_MAX, Duration::from_secs(75));
    assert!(dark_close_bound(Duration::from_millis(800)) <= DARK_CLOSE_MAX);
    assert_eq!(ACK_WAIT_EXPIRY_WINDOW, Duration::from_secs(30 * 60));
    assert_eq!(super::super::path::SHORT_ACK_WAIT, Duration::from_secs(150));
    const { assert!(!DARK_CLOSES_WITH_UDP) };
    assert_eq!(UDP_PATH_DARK_END_MAX, Duration::from_secs(120));
    // The bound is quinn's idle timeout in production.
    assert_eq!(
        crate::simulation::TimeSource::connection_idle_timeout(&crate::simulation::RealTime::new()),
        UDP_PATH_DARK_END_MAX
    );
    assert_eq!(
        crate::transport::peer_connection::streaming::MIN_INBOUND_STREAM_RATE_BYTES_PER_SEC,
        32 * 1024
    );
    assert_eq!(
        super::super::path::inbound::STREAM_AGE_LIMIT,
        Duration::from_secs(2 * 60 * 60)
    );
    assert_eq!(
        super::super::path::QuicPathLimits::DEFAULT.max_send_aborts,
        SEND_ABORT_LIMIT
    );
}

/// One call into a controller, with comparable arguments.
#[derive(Debug, Clone, PartialEq)]
enum Call {
    OnSent(Instant, u64, u64),
    OnAck(Instant, Instant, u64, bool, Duration, Duration),
    OnEndAcks(Instant, u64, bool, Option<u64>),
    OnCongestionEvent(Instant, Instant, bool, u64),
    OnMtuUpdate(u16),
    Window,
    Metrics,
    CloneBox,
    InitialWindow,
}

/// A controller that logs every call and forwards it to `inner`.
struct Recorder {
    log: Arc<Mutex<Vec<Call>>>,
    inner: Box<dyn Controller>,
}

impl Recorder {
    fn wrap(log: &Arc<Mutex<Vec<Call>>>, inner: Box<dyn Controller>) -> Box<dyn Controller> {
        Box::new(Self {
            log: log.clone(),
            inner,
        })
    }

    fn push(&self, call: Call) {
        self.log.lock().push(call);
    }
}

impl Controller for Recorder {
    fn on_sent(&mut self, now: Instant, bytes: u64, last_packet_number: u64) {
        self.push(Call::OnSent(now, bytes, last_packet_number));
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
        self.push(Call::OnAck(
            now,
            sent,
            bytes,
            app_limited,
            rtt.get(),
            rtt.min(),
        ));
        self.inner.on_ack(now, sent, bytes, app_limited, rtt);
    }

    fn on_end_acks(
        &mut self,
        now: Instant,
        in_flight: u64,
        app_limited: bool,
        largest_packet_num_acked: Option<u64>,
    ) {
        self.push(Call::OnEndAcks(
            now,
            in_flight,
            app_limited,
            largest_packet_num_acked,
        ));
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
        self.push(Call::OnCongestionEvent(
            now,
            sent,
            is_persistent_congestion,
            lost_bytes,
        ));
        self.inner
            .on_congestion_event(now, sent, is_persistent_congestion, lost_bytes);
    }

    fn on_mtu_update(&mut self, new_mtu: u16) {
        self.push(Call::OnMtuUpdate(new_mtu));
        self.inner.on_mtu_update(new_mtu);
    }

    fn window(&self) -> u64 {
        self.push(Call::Window);
        self.inner.window()
    }

    fn metrics(&self) -> ControllerMetrics {
        self.push(Call::Metrics);
        self.inner.metrics()
    }

    fn clone_box(&self) -> Box<dyn Controller> {
        self.push(Call::CloneBox);
        Box::new(Self {
            log: self.log.clone(),
            inner: self.inner.clone_box(),
        })
    }

    fn initial_window(&self) -> u64 {
        self.push(Call::InitialWindow);
        self.inner.initial_window()
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

/// `outer` (a [`Recorder`] around an [`CappedCubic`] around a [`Recorder`]
/// around Cubic) and its two logs, and the `CappedCubic`'s record.
struct Stack {
    outer: Box<dyn Controller>,
    outer_log: Arc<Mutex<Vec<Call>>>,
    inner_log: Arc<Mutex<Vec<Call>>>,
}

impl Stack {
    fn new(now: Instant) -> Self {
        let outer_log = Arc::default();
        let inner_log = Arc::default();
        let cubic = Arc::new(quinn::congestion::CubicConfig::default()).build(now, 1200);
        let counting = Box::new(CappedCubic::new(
            Recorder::wrap(&inner_log, cubic),
            QuicRateLimit::default(),
            1200,
        ));
        Self {
            outer: Recorder::wrap(&outer_log, counting),
            outer_log,
            inner_log,
        }
    }

    /// Every call reached `inner` exactly as it reached the `CappedCubic`.
    /// `clone_box` is not compared: the `CappedCubic` clones its inner too.
    /// Nor is the order of `window` reads: the `CappedCubic` also reads its
    /// inner's window itself (the window at each batch, for transfer
    /// telemetry), so the inner sees at least every `window` the outer got.
    fn assert_forwarded(&self) {
        let calls = |log: &Arc<Mutex<Vec<Call>>>| -> Vec<Call> {
            log.lock()
                .iter()
                .filter(|call| **call != Call::CloneBox && **call != Call::Window)
                .cloned()
                .collect()
        };
        let windows = |log: &Arc<Mutex<Vec<Call>>>| {
            log.lock()
                .iter()
                .filter(|call| **call == Call::Window)
                .count()
        };
        let outer = calls(&self.outer_log);
        assert!(!outer.is_empty());
        assert_eq!(outer, calls(&self.inner_log));
        assert!(windows(&self.inner_log) >= windows(&self.outer_log));
    }
}

/// The `CappedCubic` record inside a controller built by [`Stack`].
fn record_of(outer: &dyn Controller) -> Arc<Mutex<AckState>> {
    let recorder = outer
        .clone_box()
        .into_any()
        .downcast::<Recorder>()
        .expect("the outer recorder");
    recorder
        .inner
        .into_any()
        .downcast::<CappedCubic>()
        .expect("the CappedCubic")
        .state
}

/// Every method an `CappedCubic` gets is forwarded to its inner controller
/// once, with the same arguments, and returns what the inner returns; a
/// clone shares the record. (`on_ack` needs quinn's `RttEstimator`, which
/// only quinn builds: see the next test.)
#[test]
fn ack_counting_forwards_every_call_unchanged() {
    let now = Instant::now();
    let later = now + Duration::from_millis(30);
    let mut stack = Stack::new(now);
    let c = &mut stack.outer;
    c.on_sent(now, 1200, 7);
    c.on_end_acks(later, 2400, true, Some(7));
    c.on_congestion_event(later, now, false, 1200);
    c.on_mtu_update(1200);
    let window = c.window();
    let metrics = c.metrics();
    let initial = c.initial_window();
    // The stack here wraps quinn's default Cubic, not the node's factory, so
    // this checks forwarding, not the initial window the node uses.
    let reference = Arc::new(quinn::congestion::CubicConfig::default()).build(now, 1200);
    assert_eq!(initial, reference.initial_window());
    assert!(window > 0 && metrics.congestion_window == window);
    stack.assert_forwarded();

    let record = record_of(stack.outer.as_ref());
    assert_eq!(
        *record.lock(),
        AckState {
            acked: 0,
            batches: 1,
            in_flight_after_acks: 2400,
            lost_since_acks: 1200,
            last_batch_app_limited: true,
            // The window at the batch, before the congestion event lowered it.
            window_sum: initial,
            ..AckState::default()
        }
    );
    assert_eq!(record.lock().outstanding_after_acks(), 1200);
    let clone = stack.outer.clone_box();
    assert!(Arc::ptr_eq(&record, &record_of(clone.as_ref())));
    // A new batch of acknowledgements resets the losses counted since.
    stack.outer.on_end_acks(later, 0, false, Some(8));
    assert_eq!(record.lock().outstanding_after_acks(), 0);
}

/// On a live quinn-proto connection, every call quinn makes reaches the
/// inner controller unchanged, `on_ack` included, and the record counts
/// each `on_ack` once.
#[test]
fn ack_counting_forwards_quinns_calls_and_counts_each_ack() {
    use super::super::memory_tests::{connected_pair_with, transfer_one_stream};

    struct StackFactory {
        outer_log: Arc<Mutex<Vec<Call>>>,
        inner_log: Arc<Mutex<Vec<Call>>>,
    }
    impl ControllerFactory for StackFactory {
        fn build(self: Arc<Self>, now: Instant, mtu: u16) -> Box<dyn Controller> {
            let mut cubic = quinn::congestion::CubicConfig::default();
            cubic.initial_window(1 << 30);
            let counting = Box::new(CappedCubic::new(
                Recorder::wrap(&self.inner_log, Arc::new(cubic).build(now, mtu)),
                QuicRateLimit::default(),
                mtu,
            ));
            Recorder::wrap(&self.outer_log, counting)
        }
    }
    let outer_log = Arc::default();
    let inner_log = Arc::default();
    let factory = Arc::new(StackFactory {
        outer_log: Arc::clone(&outer_log),
        inner_log: Arc::clone(&inner_log),
    });
    let (mut receiver, mut sender, now) = connected_pair_with(factory);
    let now = transfer_one_stream(&mut receiver, &mut sender, now, 64 * 1024);
    // A transfer back, so the stack also handles batches while receiving.
    transfer_one_stream(&mut sender, &mut receiver, now, 64 * 1024);
    let stack = Stack {
        outer: sender.conn().congestion_state().clone_box(),
        outer_log,
        inner_log,
    };
    stack.assert_forwarded();
    let acks = stack
        .outer_log
        .lock()
        .iter()
        .filter(|call| matches!(call, Call::OnAck(..)))
        .count();
    assert!(acks > 0, "the transfer was acknowledged");
    let record = *record_of(stack.outer.as_ref()).lock();
    assert_eq!(record.acked, acks as u64);
    // Every batch is counted. (A batch with no `on_ack`, which acknowledges
    // only acknowledgement-only packets, is not produced on demand here:
    // each packet this side sends while receiving also carries a
    // flow-control frame. The latch rule for it is pinned by
    // `a_batch_without_new_acknowledgements_clears_a_latched_send`.)
    let log = stack.outer_log.lock().clone();
    let batches = log
        .iter()
        .filter(|call| matches!(call, Call::OnEndAcks(..)))
        .count();
    assert_eq!(record.batches, batches as u64);
}

/// The names of the `fn`s declared directly in the `{ ... }` block that
/// starts at the first `{` after `start` in `source`.
fn fn_names_in_block(source: &str, start: &str) -> Vec<String> {
    let at = source
        .find(start)
        .unwrap_or_else(|| panic!("`{start}` not found"));
    let open = at + source[at..].find('{').expect("a block");
    let mut depth = 0usize;
    let mut names = Vec::new();
    let body = &source[open..];
    let mut end = None;
    for (i, c) in body.char_indices() {
        match c {
            '{' => depth += 1,
            '}' => {
                depth -= 1;
                if depth == 0 {
                    end = Some(i);
                    break;
                }
            }
            _ => {}
        }
        if depth == 1 && body[i..].starts_with("fn ") {
            let rest = &body[i + 3..];
            let name: String = rest
                .chars()
                .take_while(|c| c.is_alphanumeric() || *c == '_')
                .collect();
            names.push(name);
        }
    }
    assert!(end.is_some(), "`{start}`: the block does not end");
    names.sort();
    names
}

/// The `congestion.rs` of the quinn-proto this crate links, or a reason it
/// was not found. Two ways, both offline, so a runner without network does
/// not wait:
/// 1. `cargo metadata --offline --filter-platform <host>`: freenet's own
///    resolved `quinn_proto` dependency. Without the filter, cargo needs the
///    crates of every platform, and a CI cache holds only the host's.
/// 2. The registry sources under `$CARGO_HOME` for the quinn-proto version
///    locked in `Cargo.lock`.
fn quinn_proto_congestion_rs() -> Result<std::path::PathBuf, String> {
    let manifest = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml");
    let metadata_error = match quinn_proto_from_metadata(manifest) {
        Ok(source) => return Ok(source),
        Err(error) => error,
    };
    quinn_proto_from_registry().map_err(|registry_error| {
        format!("cargo metadata: {metadata_error}; registry: {registry_error}")
    })
}

/// [`quinn_proto_congestion_rs`], way 1.
fn quinn_proto_from_metadata(manifest: &str) -> Result<std::path::PathBuf, String> {
    let rustc = std::env::var("RUSTC").unwrap_or_else(|_| "rustc".to_string());
    let version = std::process::Command::new(&rustc)
        .arg("-vV")
        .output()
        .map_err(|error| format!("run {rustc} -vV: {error}"))?;
    let host = String::from_utf8_lossy(&version.stdout)
        .lines()
        .find_map(|line| line.strip_prefix("host: ").map(str::to_string))
        .ok_or("no host triple in rustc -vV")?;
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
    let output = std::process::Command::new(&cargo)
        .args([
            "metadata",
            "--format-version",
            "1",
            "--locked",
            "--offline",
            "--filter-platform",
            &host,
            "--manifest-path",
            manifest,
        ])
        .output()
        .map_err(|error| format!("run cargo metadata: {error}"))?;
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).into_owned());
    }
    let metadata: serde_json::Value =
        serde_json::from_slice(&output.stdout).map_err(|error| error.to_string())?;
    let packages = metadata["packages"].as_array().ok_or("no packages")?;
    let freenet = packages
        .iter()
        .find(|package| {
            package["name"] == "freenet"
                && package["manifest_path"].as_str().is_some_and(|path| {
                    std::path::Path::new(path) == std::path::Path::new(manifest)
                })
        })
        .ok_or("this crate is not in cargo metadata")?;
    let node = metadata["resolve"]["nodes"]
        .as_array()
        .ok_or("no resolve graph")?
        .iter()
        .find(|node| node["id"] == freenet["id"])
        .ok_or("this crate is not in the resolve graph")?;
    let quinn_proto = node["deps"]
        .as_array()
        .ok_or("no deps")?
        .iter()
        .find(|dep| dep["name"] == "quinn_proto")
        .ok_or("quinn_proto is not among this crate's dependencies")?["pkg"]
        .clone();
    let manifest_path = packages
        .iter()
        .find(|package| package["id"] == quinn_proto)
        .and_then(|package| package["manifest_path"].as_str())
        .ok_or("no manifest path for quinn-proto")?;
    let source = std::path::Path::new(manifest_path)
        .parent()
        .ok_or("quinn-proto's manifest has no directory")?
        .join("src/congestion.rs");
    if source.is_file() {
        Ok(source)
    } else {
        Err(format!("{} is not on disk", source.display()))
    }
}

/// [`quinn_proto_congestion_rs`], way 2.
fn quinn_proto_from_registry() -> Result<std::path::PathBuf, String> {
    let lock = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/../../Cargo.lock"))
        .map_err(|error| format!("read Cargo.lock: {error}"))?;
    let marker = "name = \"freenet-quinn-proto\"\nversion = \"";
    let mut versions = lock.match_indices(marker).map(|(at, _)| {
        let rest = &lock[at + marker.len()..];
        rest[..rest.find('"').unwrap_or(0)].to_string()
    });
    let version = versions
        .next()
        .ok_or("freenet-quinn-proto is not in Cargo.lock")?;
    if versions.next().is_some() {
        return Err("Cargo.lock holds more than one freenet-quinn-proto".to_string());
    }
    let cargo_home = std::env::var("CARGO_HOME")
        .or_else(|_| std::env::var("HOME").map(|home| format!("{home}/.cargo")))
        .map_err(|_| "neither CARGO_HOME nor HOME is set".to_string())?;
    let registry = std::path::Path::new(&cargo_home).join("registry/src");
    std::fs::read_dir(&registry)
        .map_err(|error| format!("{}: {error}", registry.display()))?
        .filter_map(Result::ok)
        .map(|index| {
            index
                .path()
                .join(format!("freenet-quinn-proto-{version}/src/congestion.rs"))
        })
        .find(|path| path.is_file())
        .ok_or_else(|| {
            format!(
                "freenet-quinn-proto {version} is not under {}",
                registry.display()
            )
        })
}

/// Pin: `impl Controller for CappedCubic` implements every method of the
/// linked quinn-proto's `Controller` trait. A method quinn adds with a
/// default body would otherwise run quinn's default instead of reaching
/// Cubic (and, for an acknowledgement method, the record), and nothing else
/// would fail. Fails if the quinn-proto source cannot be found.
#[test]
fn ack_counting_implements_every_controller_method() {
    let source = quinn_proto_congestion_rs().unwrap_or_else(|error| panic!("{error}"));
    let quinn = std::fs::read_to_string(&source).expect("read congestion.rs");
    let trait_methods = fn_names_in_block(&quinn, "pub trait Controller");
    let ours = fn_names_in_block(
        include_str!("../recycle.rs"),
        "impl Controller for CappedCubic",
    );
    assert!(trait_methods.len() >= 10, "{trait_methods:?}");
    assert_eq!(ours, trait_methods);
}

/// Pin: each timed tick of a path's report passes the path's smoothed RTT, the
/// bytes it sent since the last report, the milliseconds since it and whether
/// it carries data to the
/// per-path gauges (`quic_srtt_<bucket>`, `quic_tx_bps_<bucket>`), and the final
/// report, which has no clock, does not. Deleting the call, or passing another
/// RTT, leaves every unit test of the gauges green while the fleet reads 0.
#[test]
fn a_timed_report_feeds_the_per_path_gauges() {
    let code: String = include_str!("../recycle.rs")
        .lines()
        .map(|line| line.split_once("//").map_or(line, |(code, _)| code))
        .collect::<Vec<_>>()
        .join("\n");
    let start = code
        .find("fn report(&mut self, now: Option<u64>)")
        .expect("PathReport::report not found");
    let (body, _) = code[start..]
        .split_once("\n    }\n")
        .expect("could not locate the end of PathReport::report");
    let body: String = body.chars().filter(|c| !c.is_whitespace()).collect();
    assert!(
        body.contains("iflet Some(now)=now{".replace(' ', "").as_str())
            && body.contains("tick_ms=Some(ms);"),
        "the timed tick must record the milliseconds it covers"
    );
    assert!(
        body.contains(
            "iflet Some(ms)=tick_ms{self.node.record_path_rates(&mutself.window,stats.path.rtt,sent,ms,carrying);}"
                .replace(' ', "")
                .as_str()
        ),
        "a timed report must pass the path's rtt, sent bytes and ms to record_path_rates"
    );
}

/// Each report is the change since the last one, sent and received kept apart,
/// and the next is taken from the state it hands back; a count that went down
/// reports 0.
#[test]
fn udp_bytes_report_the_change_since_the_last_report() {
    let at = |sent, received| UdpBytes { sent, received };
    let start = at(10, 20);
    let (next, sent, received) = start.step(at(15, 50));
    assert_eq!((sent, received), (5, 30));
    assert_eq!(next, at(15, 50));
    let (next, sent, received) = next.step(at(115, 51));
    assert_eq!(
        (sent, received),
        (100, 1),
        "from the last report, not the start"
    );
    let (_, sent, received) = next.step(at(100, 51));
    assert_eq!((sent, received), (0, 0));
}

/// Each loss report is the change since the last one, field by field, and the
/// next is taken from the state it hands back; a count that went down reports 0.
#[test]
fn path_loss_reports_the_change_since_the_last_report() {
    let at = |sent, lost, bytes, events| PathLoss {
        sent_packets: sent,
        lost_packets: lost,
        lost_bytes: bytes,
        congestion_events: events,
    };
    let (next, delta) = at(100, 2, 2400, 1).step(at(350, 5, 6000, 3));
    assert_eq!(delta, at(250, 3, 3600, 2));
    assert_eq!(next, at(350, 5, 6000, 3));
    let (_, delta) = next.step(at(360, 4, 6000, 3));
    assert_eq!(
        delta,
        at(10, 0, 0, 0),
        "from the last report, not the start"
    );
}

/// A busy conforming peer's reading at tick `t` (acknowledgements, sends and
/// frames from the peer every tick), with credit-watch readings `credit`: the
/// other rules never close it, so only the credit rule can.
fn busy(t: u64, credit: Credit) -> Reading {
    reading(t * 7, 30_000, t * 9, t * 11).credit(credit)
}

/// Bytes the floor rate gives in one tick.
const FLOOR_PER_TICK: u64 = FLOOR_RATE_BYTES_PER_SEC * 2;

/// A send blocked by the peer's credit, with nothing more streamed and
/// almost nothing acknowledged: closed as soon as it has waited
/// `CREDIT_LIMITED_MIN`, two intervals after the blocked frame was first
/// seen (that first interval is not counted: it began at the first sample,
/// whose time is unknown). A credit raise for another stream (MAX_STREAM_DATA the blocked
/// send cannot use) sends no STREAM frame, so it changes nothing here.
#[test]
fn a_send_starved_of_credit_closes() {
    let closed = run_why(100, |t| {
        busy(
            t,
            Credit {
                acked_bytes: 100 * t,
                blocked: u64::from(t >= 1),
                stream_frames: 50,
                writers: 1,
                ..Credit::default()
            },
        )
    });
    assert_eq!(closed, Some((3, Stall::CreditStarved)));
}

/// A peer that raises its credit in tiny steps: each step lets the blocked
/// send write a little (STREAM frames) and block again at the new limit (a
/// new blocked frame), so every interval still counts, and the bytes
/// acknowledged stay under the floor rate: closed.
#[test]
fn credit_raised_in_tiny_steps_still_closes() {
    let closed = run_why(100, |t| {
        busy(
            t,
            Credit {
                acked_bytes: 4 * 1024 * t,
                blocked: t,
                stream_frames: 50 + 3 * t,
                writers: 1,
                ..Credit::default()
            },
        )
    });
    assert_eq!(closed, Some((3, Stall::CreditStarved)));
}

/// Blocked frames every tick, but every interval also has a batch of
/// acknowledgements while quinn had data its congestion window held back: a
/// path limited by its congestion window, a shared uplink (40 busy
/// connections on 1 MB/s, about 25 KiB/s each, under the floor rate) or a
/// backlog is not waiting on the peer, and is never closed.
#[test]
fn a_congestion_limited_path_under_the_floor_rate_is_never_closed() {
    let closed = run(1000, |t| {
        busy(
            t,
            Credit {
                acked_bytes: 50 * 1024 * t,
                congestion_limited_batches: t,
                blocked: t,
                stream_frames: 50 + 40 * t,
                writers: 3,
            },
        )
    });
    assert_eq!(closed, None);
}

/// Waiting on the peer's credit every interval, with the acknowledged rate at
/// the floor rate or above: never closed. Just under it: closed.
#[test]
fn the_floor_rate_is_the_bound() {
    let at = |per_tick: u64| {
        run(1000, move |t| {
            busy(
                t,
                Credit {
                    acked_bytes: per_tick * t,
                    blocked: t,
                    stream_frames: 50 + 40 * t,
                    writers: 1,
                    ..Credit::default()
                },
            )
        })
    };
    assert_eq!(at(FLOOR_PER_TICK), None);
    assert_eq!(at(2 * FLOOR_PER_TICK), None);
    assert_eq!(at(FLOOR_PER_TICK - 1), Some(3));
}

/// A blocked frame from a send that has since ended (nothing writing) does
/// not keep the path counted as waiting: never closed, however idle.
#[test]
fn a_blocked_frame_from_an_ended_send_does_not_count() {
    let closed = run(1000, |t| {
        busy(
            t,
            Credit {
                blocked: 1,
                stream_frames: 50,
                writers: usize::from(t <= 1),
                ..Credit::default()
            },
        )
    });
    assert_eq!(closed, None);
}

/// A send blocked once, then given credit it uses (STREAM frames, no new
/// blocked frame), then waiting on a slow source with little acknowledged:
/// the wait is not the peer's, never closed.
#[test]
fn a_send_waiting_on_its_source_after_a_credit_raise_is_not_starved() {
    let closed = run(1000, |t| {
        busy(
            t,
            Credit {
                acked_bytes: 100 * t,
                blocked: u64::from(t >= 1),
                stream_frames: 50 + u64::from(t >= 2),
                writers: 1,
                ..Credit::default()
            },
        )
    });
    assert_eq!(closed, None);
}

/// While the egress cap holds this connection's transmits, waiting is this
/// side's back-pressure: never closed by the credit rule.
#[test]
fn a_send_held_by_the_egress_cap_is_not_starved() {
    let closed = run(100, |t| {
        busy(
            t,
            Credit {
                blocked: t,
                stream_frames: 50,
                writers: 1,
                ..Credit::default()
            },
        )
        .cap_held(t)
    });
    assert_eq!(closed, None);
}

/// A send blocked by the peer's credit on a path delivering at twice the
/// floor rate, through an outage in both directions of 3 s or 6 s (no
/// acknowledgement and nothing acknowledged meanwhile, a loss spell the
/// dark rule tolerates): the intervals with no acknowledgement say nothing
/// about credit and are not counted, so the path is not closed as
/// credit-starved. Counting them would have closed it.
#[test]
fn a_credit_blocked_send_through_a_short_outage_is_not_starved() {
    for outage_ticks in [1u64, 3] {
        // Delivery stops after tick 4 for `outage_ticks` ticks.
        let delivered = |t: u64| {
            let live = if t <= 4 {
                t
            } else if t <= 4 + outage_ticks {
                4
            } else {
                t - outage_ticks
            };
            2 * FLOOR_PER_TICK * live
        };
        let closed = run(40, |t| {
            let live = t <= 4 || t > 4 + outage_ticks;
            let acks = if live { t * 7 } else { 28 };
            reading(acks, 30_000, t * 9, if live { t * 11 } else { 44 }).credit(Credit {
                acked_bytes: delivered(t),
                blocked: t,
                stream_frames: 50 + t,
                writers: 1,
                ..Credit::default()
            })
        });
        assert_eq!(closed, None, "a {} s outage", 2 * outage_ticks);
    }
}

/// A send blocked by the peer's credit with everything it sent acknowledged
/// ("settled": nothing outstanding) and then no acknowledgement at all, as
/// when the peer withholds credit and this side has nothing more it may
/// send: such intervals count only once they fill the window, as the dark
/// rule's outage must, so a quiet spell of 4 or 6 s is not closed and one
/// that lasts the window is, as credit-starved.
#[test]
fn a_settled_credit_wait_closes_only_when_it_fills_the_window() {
    let quiet_after = 3u64;
    let at = |quiet_ticks: u64| {
        run_why(40, move |t| {
            let quiet = t > quiet_after && t <= quiet_after + quiet_ticks;
            let live = if t <= quiet_after {
                t
            } else if quiet {
                quiet_after
            } else {
                t - quiet_ticks
            };
            reading(live * 7, 0, 10 + live, 100 + live).credit(Credit {
                acked_bytes: 2 * FLOOR_PER_TICK * live,
                blocked: live,
                stream_frames: 50 + live,
                writers: 1,
                ..Credit::default()
            })
        })
    };
    assert_eq!(at(2), None, "a 4 s quiet spell");
    assert_eq!(at(3), None, "a 6 s quiet spell");
    assert_eq!(at(30), Some((quiet_after + 5, Stall::CreditStarved)));
}

/// A send blocked by the peer's credit whose last batch of acknowledgements
/// left nothing in flight, and which then sends (its blocked frame, say)
/// just before an outage: that send is outstanding though no batch counts
/// it, so the silence that follows is not "settled" waiting and the credit
/// rule does not count it; whether the peer is reachable is the dark rule's.
/// Counted as settled, the path would close as credit-starved at the
/// window.
#[test]
fn a_send_after_the_last_batch_is_not_settled_waiting() {
    let closed = run_why(40, |t| {
        let live = t.min(3);
        reading(live * 7, 0, 10 + t.min(4), 100 + live).credit(Credit {
            acked_bytes: 2 * FLOOR_PER_TICK * live,
            blocked: live,
            stream_frames: 50 + live,
            writers: 1,
            ..Credit::default()
        })
    });
    assert!(
        !matches!(closed, Some((_, Stall::CreditStarved))),
        "{closed:?}"
    );
}

/// This side's runtime stalls for 16 s (quinn's driver with it, so nothing
/// moves) in the middle of a credit-limited transfer delivering at twice the
/// floor: the late sample counts as one tick on the watch's clock, so the
/// stall does not read as 16 s of waiting with one window acknowledged.
#[test]
fn a_stall_of_this_sides_runtime_does_not_starve_the_credit_rule() {
    let times: Vec<u64> = (0..=4)
        .map(|i| 2 * i)
        .chain((0..=20).map(|i| 24 + 2 * i))
        .collect();
    let record = Arc::default();
    let sample = |i: u64| {
        AckSample::synthetic(&record, i * 7, i * 7, 30_000, i * 9, i * 11, NO_CAP).with_credit(
            2 * FLOOR_PER_TICK * i,
            0,
            i,
            50 + i,
            1,
        )
    };
    let mut watch = AckWatch::new(ACK_WATCH_WINDOW, sample(0), false);
    let closed = (1..times.len()).find_map(|i| {
        watch
            .observe(times[i] * SEC, sample(i as u64))
            .then(|| (i, watch.stall().expect("a reason")))
    });
    assert_eq!(closed, None);
}

/// The floor follows the round trip: at a 3 s round trip an honest receiver
/// with the smallest window (64 KiB) returns 64 KiB per round trip, about
/// 21.8 KB/s, under the 32 KiB/s floor, and is not closed; the floor at that
/// round trip is 64 KiB / 3 s. A peer cannot lower it further by acknowledging
/// later: past `CREDIT_FLOOR_RTT_MAX` (4 s) the floor stays at 16 KiB/s, so a
/// path delivering at 12 KiB/s on a claimed 8 s round trip is closed.
#[test]
fn the_credit_floor_follows_the_round_trip_up_to_its_cap() {
    assert_eq!(credit_floor_rate(Duration::ZERO), FLOOR_RATE_BYTES_PER_SEC);
    assert_eq!(
        credit_floor_rate(Duration::from_secs(1)),
        FLOOR_RATE_BYTES_PER_SEC
    );
    assert_eq!(credit_floor_rate(Duration::from_secs(4)), 16 * 1024);
    assert_eq!(credit_floor_rate(Duration::from_secs(8)), 16 * 1024);
    let at = |rtt: Duration, rate: u64| {
        run_why(100, move |t| {
            busy(
                t,
                Credit {
                    acked_bytes: rate * 2 * t,
                    blocked: t,
                    stream_frames: 50 + t,
                    writers: 1,
                    ..Credit::default()
                },
            )
            .rtt(rtt)
        })
    };
    let far = 64 * 1024 / 3;
    assert_eq!(at(Duration::from_secs(3), far + 512), None);
    assert_eq!(
        at(Duration::from_secs(1), far + 512),
        Some((3, Stall::CreditStarved))
    );
    assert_eq!(
        at(Duration::from_secs(8), 12 * 1024),
        Some((3, Stall::CreditStarved))
    );
}

/// Feed a watch a busy conforming peer's readings (the other rules never
/// close it), one every 2 s, with stream-credit readings `at(t)`: (sends
/// waiting for stream credit, streams ended, streams opened).
/// The first tick at which it closed, and why.
fn run_stream_credit(ticks: u64, at: impl Fn(u64) -> (usize, u64, u64)) -> Option<(u64, Stall)> {
    let record = Arc::default();
    let sample = |t: u64| {
        let (waiting, acked, opened) = at(t);
        AckSample::synthetic(&record, t * 7, t * 7, 30_000, t * 9, t * 11, NO_CAP)
            .with_stream_credit(waiting, acked, opened)
    };
    let mut watch = AckWatch::new(ACK_WATCH_WINDOW, sample(0), false);
    (1..=ticks).find_map(|t| {
        watch
            .observe(t * 2 * SEC, sample(t))
            .then(|| (t, watch.stall().expect("a reason")))
    })
}

/// The stream-credit rule, with literal times (ticks are 2 s). 16 streams
/// opened, all in flight; from tick 1 (2 s) a send waits and nothing more
/// opens, and the 16 streams are wholly acknowledged at tick 2, more than
/// the 9 an honest peer needs before it grants credit.
/// - Still withheld at 62 s (tick 31, the spell 60 s old): closed.
/// - A stream opens at 60 s (tick 30, the spell 58 s old): the grant ends
///   the spell; one every 29 ticks never closes.
/// - Only 8 acknowledged during the spell (of 16 in flight): not closed.
/// - The send gives up at 10 s and none waits again: no demand in the last
///   20 s at 62 s, not closed.
/// - A send seen waiting only every third sample (it waits 2 s and goes on
///   UDP): the spell survives the gaps, closed at 62 s.
/// - Everything was acknowledged before the spell began (nothing in flight,
///   the peer holds the slots): closed at 62 s.
#[test]
fn a_peer_that_withholds_stream_credit_is_closed() {
    let acked = |t: u64| if t >= 2 { 16 } else { 0 };
    assert_eq!(
        run_stream_credit(200, |t| (usize::from(t >= 1), acked(t), 16)),
        Some((31, Stall::StreamCreditWithheld))
    );
    assert_eq!(
        run_stream_credit(200, |t| (
            usize::from(t >= 1),
            acked(t) + 16 * (t / 30),
            16 + t / 30
        )),
        None,
        "a grant every 60 s"
    );
    assert_eq!(
        run_stream_credit(200, |t| (
            usize::from(t >= 1),
            if t >= 2 { 8 } else { 0 },
            16
        )),
        None,
        "fewer freed than an honest peer needs"
    );
    assert_eq!(
        run_stream_credit(200, |t| (usize::from((1..=5).contains(&t)), acked(t), 16)),
        None,
        "no demand left"
    );
    assert_eq!(
        run_stream_credit(200, |t| (usize::from(t % 3 == 1), acked(t), 16)),
        Some((31, Stall::StreamCreditWithheld)),
        "a waiter now and then"
    );
    assert_eq!(
        run_stream_credit(200, |t| (usize::from(t >= 1), 16, 16)),
        Some((31, Stall::StreamCreditWithheld)),
        "all ended before the spell"
    );
    // One stream the peer stopped long before (ended, so not live), then 16
    // live ones that all end at tick 2: still closed at 62 s.
    assert_eq!(
        run_stream_credit(200, |t| (
            usize::from(t >= 1),
            if t >= 2 { 17 } else { 1 },
            17
        )),
        Some((31, Stall::StreamCreditWithheld)),
        "a stream stopped before the spell is not live"
    );
    // A waiter at ticks 1-5, then none for 70 s, then one at tick 40: the
    // first spell ended 20 s after its last waiter, so the one at tick 40
    // starts a new spell and closes nothing at once.
    assert_eq!(
        run_stream_credit(60, |t| (
            usize::from((1..=5).contains(&t) || t == 40),
            acked(t),
            16
        )),
        None,
        "a spell with no waiter for 20 s is over"
    );
}

/// A peer that withholds a small limit (4 streams): only 4 of this side's
/// streams opened, and all 4 in flight when the spell began were wholly
/// acknowledged during it, which is every one there was: closed at 62 s.
/// With one of them not acknowledged it is not.
#[test]
fn a_peer_that_withholds_a_small_stream_limit_is_closed() {
    assert_eq!(
        run_stream_credit(200, |t| (
            usize::from(t >= 1),
            if t >= 2 { 4 } else { 0 },
            4
        )),
        Some((31, Stall::StreamCreditWithheld))
    );
    assert_eq!(
        run_stream_credit(200, |t| (
            usize::from(t >= 1),
            if t >= 2 { 3 } else { 0 },
            4
        )),
        None
    );
}

/// Feed a watch a busy conforming peer's readings (acknowledgements every
/// tick, so no other rule closes it), one at each of `times` (seconds), with
/// `expiries(i)` ack waits run out so far, on a path with a UDP session or
/// not (the `udp_fallback` of `AckWatch::new`); the indices at which the ack-wait
/// expiry rule would have closed the path, and the index at which anything
/// closed it, where the run stops.
fn run_expiries(
    times: &[u64],
    expiries: impl Fn(usize) -> u64,
    udp_fallback: bool,
) -> (Vec<usize>, Option<usize>) {
    let record = Arc::default();
    let sample = |i: usize| {
        let t = i as u64;
        AckSample::synthetic(&record, t * 7, t * 7, 30_000, t * 9, t * 11, NO_CAP)
            .with_ack_wait_expiries(expiries(i))
    };
    let mut watch = AckWatch::new(ACK_WATCH_WINDOW, sample(0), udp_fallback);
    let mut would = Vec::new();
    for (i, time) in times.iter().enumerate().skip(1) {
        let before = watch.would_close();
        if watch.observe(time * SEC, sample(i)) {
            assert_eq!(watch.stall(), Some(Stall::AckWaitsExpired));
            return (would, Some(i));
        }
        if watch.would_close() > before {
            would.push(i);
        }
    }
    (would, None)
}

/// The ack-wait expiry rule, with literal times, on a peer that acknowledges
/// everything else at every sample (acknowledgements never reset it). On a
/// path with a UDP session it only observes
/// (`ACK_WAITS_EXPIRED_CLOSES_WITH_UDP`): the path is never closed, and a
/// would-close is counted:
/// - three expiries at 2, 10 and 20 min: at the third;
/// - three at once: at that sample;
/// - six at 2, 4, 6, 8, 10 and 12 min: at the third and the sixth (each count
///   starts the window afresh);
/// - two, then a third 31 min after the first: the first has left the 30 min
///   window, so only two count, none;
/// - two only: none.
///
/// On a path with no UDP session (a native connection's) the same cases
/// close the path at the sample the would-close was counted at, and none
/// that counted none.
#[test]
fn ack_wait_expiries_within_the_window_close_only_a_path_without_udp() {
    const _: () = assert!(
        !ACK_WAITS_EXPIRED_CLOSES_WITH_UDP,
        "the rule only observes on a path with UDP"
    );
    // Samples every 2 s for 40 min.
    let times: Vec<u64> = (0..=1200).map(|i| 2 * i).collect();
    let at = |minutes: u64| (minutes * 60 / 2) as usize;
    let counted =
        |marks: Vec<usize>| move |i: usize| marks.iter().filter(|&&m| i >= m).count() as u64;
    type Expiries<'a> = Box<dyn Fn(usize) -> u64 + 'a>;
    let cases: Vec<(Expiries<'_>, Vec<usize>)> = vec![
        (Box::new(counted(vec![at(2), at(10), at(20)])), vec![at(20)]),
        (Box::new(|i| if i >= at(5) { 3 } else { 0 }), vec![at(5)]),
        (
            Box::new(counted((1..=6).map(|m| at(2 * m)).collect())),
            vec![at(6), at(12)],
        ),
        (Box::new(counted(vec![at(2), at(10), at(33)])), vec![]),
        (Box::new(counted(vec![at(2), at(10)])), vec![]),
    ];
    for (expiries, would) in &cases {
        assert_eq!(
            run_expiries(&times, expiries, true),
            (would.clone(), None),
            "with UDP: {would:?}"
        );
        assert_eq!(
            run_expiries(&times, expiries, false),
            (Vec::new(), would.first().copied()),
            "without UDP: {would:?}"
        );
    }
}

/// Three late ends within 30 min are a would-close under `late_ends` on a path
/// with a UDP session (`LATE_ENDS_CLOSES_WITH_UDP` is false), the window
/// starting afresh, and that path is never closed; on a path without one the
/// third closes it, under `late_ends`. Two, or a third past the window, count
/// none and close nothing.
#[test]
fn late_ends_within_the_window_would_close_with_udp_and_close_without() {
    const _: () = assert!(!LATE_ENDS_CLOSES_WITH_UDP);
    const _: () = assert!(!LATE_ENDS_CLOSE_NATIVE, "the rule ships dark");
    let times: Vec<u64> = (0..=1200).map(|i| 2 * i).collect();
    let at = |minutes: u64| (minutes * 60 / 2) as usize;
    let counted =
        |marks: Vec<usize>| move |i: usize| marks.iter().filter(|&&m| i >= m).count() as u64;
    // (would-close samples, the sample the watch closed at and why).
    let run = |late: &dyn Fn(usize) -> u64, udp_fallback: bool, enforcing: bool| {
        let record = Arc::default();
        let sample = |i: usize| {
            let t = i as u64;
            AckSample::synthetic(&record, t * 7, t * 7, 30_000, t * 9, t * 11, NO_CAP)
                .with_late_ends(late(i))
        };
        let mut watch =
            AckWatch::new(ACK_WATCH_WINDOW, sample(0), udp_fallback).closing_late_ends(enforcing);
        let mut would = Vec::new();
        for (i, time) in times.iter().enumerate().skip(1) {
            let before = watch.late_would_close();
            if watch.observe(time * SEC, sample(i)) {
                assert_eq!(watch.would_close(), 0, "not counted as ack-wait expiries");
                return (would, Some((i, watch.stall())));
            }
            if watch.late_would_close() > before {
                would.push(i);
            }
        }
        assert_eq!(watch.would_close(), 0, "not counted as ack-wait expiries");
        (would, None)
    };
    type Late = Box<dyn Fn(usize) -> u64>;
    let cases: Vec<(Late, Vec<usize>)> = vec![
        (Box::new(counted(vec![at(2), at(10), at(20)])), vec![at(20)]),
        (
            Box::new(counted((1..=6).map(|m| at(2 * m)).collect())),
            vec![at(6), at(12)],
        ),
        (Box::new(counted(vec![at(2), at(10), at(33)])), vec![]),
        (Box::new(counted(vec![at(2), at(10)])), vec![]),
    ];
    for (late, would) in &cases {
        assert_eq!(
            run(late, true, true),
            (would.clone(), None),
            "with UDP: {would:?}"
        );
        // As shipped (`LATE_ENDS_CLOSE_NATIVE` false): a native path counts
        // the same would-closes and is never closed.
        assert_eq!(
            run(late, false, false),
            (would.clone(), None),
            "native, rule dark: {would:?}"
        );
        let (_, closed) = run(late, false, true);
        assert_eq!(
            closed,
            would.first().map(|&i| (i, Some(Stall::LateEnds))),
            "without UDP: {would:?}"
        );
    }
}

/// The late-end rule counts episodes, not ends (`LATE_END_EPISODE_GAP`): any
/// number of late ends seen within a minute of the last counted one are the
/// same episode, so one event that leaves many sends' ends late together (a
/// loss burst, an outage onset: up to 48 permits and 64 Shorts wait) is one
/// strike and cannot close a path. Three episodes more than a minute apart,
/// within 30 min, do.
#[test]
fn a_burst_of_late_ends_is_one_episode() {
    let times: Vec<u64> = (0..=900).map(|i| 2 * i).collect();
    let at = |seconds: u64| (seconds / 2) as usize;
    let counted =
        |marks: Vec<usize>| move |i: usize| marks.iter().filter(|&&m| i >= m).count() as u64;
    let run = |late: &dyn Fn(usize) -> u64| {
        let record = Arc::default();
        let sample = |i: usize| {
            let t = i as u64;
            AckSample::synthetic(&record, t * 7, t * 7, 30_000, t * 9, t * 11, NO_CAP)
                .with_late_ends(late(i))
        };
        let mut watch = AckWatch::new(ACK_WATCH_WINDOW, sample(0), false).closing_late_ends(true);
        for (i, time) in times.iter().enumerate().skip(1) {
            if watch.observe(time * SEC, sample(i)) {
                return Some((i, watch.stall()));
            }
        }
        None
    };
    // 112 late ends (every permit and Short) in one sample: no close.
    assert_eq!(run(&|i| if i >= at(100) { 112 } else { 0 }), None);
    // Three ends in successive samples, then three more within a minute: still
    // one episode.
    assert_eq!(
        run(&counted(vec![
            at(100),
            at(102),
            at(104),
            at(120),
            at(130),
            at(158)
        ])),
        None
    );
    // The gap is pinned at 60 s, `>=`: late ends at 100, 160 and 220 s are three
    // episodes (close at 220); at 100, 158 and 216 s the second is 58 s after
    // the first, so it is the same episode and only two count.
    assert_eq!(
        run(&counted(vec![at(100), at(160), at(220)])),
        Some((at(220), Some(Stall::LateEnds)))
    );
    assert_eq!(run(&counted(vec![at(100), at(158), at(216)])), None);
    // A late end at every sample for minutes is one strike a minute: closes
    // at the third, two minutes after the first.
    assert_eq!(
        run(&|i| if i >= at(100) {
            (i - at(100)) as u64 + 1
        } else {
            0
        }),
        Some((at(220), Some(Stall::LateEnds)))
    );
    assert_eq!(LATE_END_EPISODE_GAP, Duration::from_secs(60));
    // Three episodes a minute and a bit apart, each with a burst: the third
    // closes.
    let burst = |from: usize| move |i: usize| if i >= from { 50 } else { 0 };
    let (b1, b2, b3) = (burst(at(100)), burst(at(170)), burst(at(240)));
    assert_eq!(
        run(&|i| b1(i) + b2(i) + b3(i)),
        Some((at(240), Some(Stall::LateEnds)))
    );
    // Two episodes do not.
    assert_eq!(run(&|i| b1(i) + b2(i)), None);
}

/// An observe-only would-close empties the strike window, but not the episode
/// boundary: late ends at 100, 160, 220, 222, 282 and 342 s are five episodes
/// (220 and 222 are one), so there is ONE would-close (at 220), not two, which
/// the field's would-close rate would otherwise overstate. A burst of samples
/// straight after a would-close is part of the same episode.
#[test]
fn a_would_close_reset_does_not_split_an_episode() {
    let times: Vec<u64> = (0..=300).map(|i| 2 * i).collect();
    let at = |seconds: u64| (seconds / 2) as usize;
    let run = |late: &dyn Fn(usize) -> u64| {
        let record = Arc::default();
        let sample = |i: usize| {
            let t = i as u64;
            AckSample::synthetic(&record, t * 7, t * 7, 30_000, t * 9, t * 11, NO_CAP)
                .with_late_ends(late(i))
        };
        let mut watch = AckWatch::new(ACK_WATCH_WINDOW, sample(0), true);
        let mut would = Vec::new();
        for (i, time) in times.iter().enumerate().skip(1) {
            let before = watch.late_would_close();
            assert!(
                !watch.observe(time * SEC, sample(i)),
                "a UDP path is not closed"
            );
            if watch.late_would_close() > before {
                would.push(i);
            }
        }
        would
    };
    let marks =
        |marks: Vec<usize>| move |i: usize| marks.iter().filter(|&&m| i >= m).count() as u64;
    assert_eq!(
        run(&marks(vec![
            at(100),
            at(160),
            at(220),
            at(222),
            at(282),
            at(342)
        ])),
        vec![at(220)]
    );
    // A late end at every sample from 100 s: one episode a minute, so a
    // would-close every three minutes (220, 400, 580 s).
    assert_eq!(
        run(&|i| if i >= at(100) {
            (i - at(100)) as u64 + 1
        } else {
            0
        }),
        vec![at(220), at(400), at(580)]
    );
}

/// The labels `quic_stall_close_<label>` counts under are the stalls'
/// labels, in their index order, so a close is counted under its own name.
#[test]
fn stall_close_labels_follow_the_stalls() {
    for stall in [
        Stall::NotAcknowledging,
        Stall::Dark,
        Stall::CreditStarved,
        Stall::StreamCreditWithheld,
        Stall::AckWaitsExpired,
        Stall::LateEnds,
    ] {
        assert_eq!(
            crate::transport::metrics::STALL_CLOSE_LABELS[stall.index()],
            stall.label()
        );
    }
}

/// The egress cap holds for most of each window and releases for one
/// interval in five: only the released intervals can count, 2 s of every
/// 10 s, under `CREDIT_LIMITED_MIN`, so the send is never closed, though it
/// is blocked and almost nothing is acknowledged throughout. Counting the
/// held intervals too would close it at the first released sample.
#[test]
fn a_send_held_by_the_egress_cap_for_part_of_the_window_is_not_starved() {
    let held = |t: u64| t % 5 != 0;
    let closed = run(100, |t| {
        let reading = busy(
            t,
            Credit {
                acked_bytes: 100 * t,
                blocked: t,
                stream_frames: 50,
                writers: 1,
                ..Credit::default()
            },
        );
        // Hold events so far, unchanged at a released sample.
        let holds = (1..=t).filter(|&i| held(i)).count() as u64;
        if held(t) {
            reading.cap_held(holds)
        } else {
            Reading {
                cap_holds: holds,
                ..reading
            }
        }
    });
    assert_eq!(closed, None);
}

/// One interval with a block is under `CREDIT_LIMITED_MIN` (the block may
/// have come at its end): a send that blocks once, as an honest one may on
/// the connection's small first window, and then streams as credit comes,
/// with little acknowledged by then, is never closed.
#[test]
fn a_single_block_then_streaming_is_not_starved() {
    let closed = run(100, |t| {
        busy(
            t,
            Credit {
                acked_bytes: if t <= 2 { 0 } else { 2 * FLOOR_PER_TICK * t },
                blocked: u64::from(t >= 2),
                stream_frames: if t <= 2 { 50 } else { 50 + t },
                writers: 1,
                ..Credit::default()
            },
        )
    });
    assert_eq!(closed, None);
}

/// A peer that raises its credit in one interval and lets the send block in
/// the next, over and over, with little acknowledged: every other interval
/// counts, and it is closed once two have.
#[test]
fn credit_raised_every_other_interval_still_closes() {
    let closed = run_why(100, |t| {
        busy(
            t,
            Credit {
                acked_bytes: 1024 * t,
                blocked: t.div_ceil(2),
                stream_frames: 50 + t / 2,
                writers: 1,
                ..Credit::default()
            },
        )
    });
    assert!(
        matches!(closed, Some((tick, Stall::CreditStarved)) if tick <= 5),
        "{closed:?}"
    );
}

#[test]
fn stall_close_message_distinguishes_native_and_udp_fallback() {
    let no_fallback_msg = stall_close_message(false);
    assert!(
        !no_fallback_msg.contains("falling back"),
        "non-fallback stall close message must not claim UDP fallback: {no_fallback_msg}"
    );
    assert!(
        no_fallback_msg.contains("no UDP fallback") && no_fallback_msg.contains("closing the path"),
        "non-fallback stall close message must clearly state no UDP fallback: {no_fallback_msg}"
    );

    let udp_msg = stall_close_message(true);
    assert!(
        udp_msg.contains("UDP") && udp_msg.contains("falling back"),
        "UDP-backed stall close message must mention UDP fallback: {udp_msg}"
    );
}

/// A transfer's window watch sees the lowest window at any batch of
/// acknowledgements while it is held, a dropped watch frees its slot, and
/// past `WINDOW_WATCHERS` concurrent watches a new one gets none rather than
/// displacing another transfer's. The running counts a transfer takes deltas
/// of move with each batch.
#[test]
fn window_watches_track_the_lowest_window_and_free_their_slots() {
    let now = Instant::now();
    let cubic = Arc::new(quinn::congestion::CubicConfig::default()).build(now, 1200);
    let mut capped = CappedCubic::new(cubic, QuicRateLimit::default(), 1200);
    let progress = capped.ack_progress();
    let start = capped.window();
    let watch = progress.watch_window(start).expect("a free slot");
    assert_eq!(watch.low(), start);
    let before = progress.counts();
    capped.on_congestion_event(now, now, false, 1200);
    let lowered = capped.window();
    assert!(lowered < start, "a congestion event lowers Cubic's window");
    capped.on_end_acks(now, 0, false, Some(1));
    assert_eq!(watch.low(), lowered);
    let after = progress.counts();
    assert_eq!(after.batches - before.batches, 1);
    assert_eq!(
        after.congestion_limited_batches - before.congestion_limited_batches,
        1
    );
    assert_eq!(after.window_sum - before.window_sum, lowered);
    capped.on_end_acks(now, 0, true, Some(2));
    assert_eq!(
        progress.counts().congestion_limited_batches,
        after.congestion_limited_batches
    );

    let mut held: Vec<_> = (1..WINDOW_WATCHERS)
        .map(|_| progress.watch_window(start).expect("a free slot"))
        .collect();
    assert!(
        progress.watch_window(start).is_none(),
        "every slot is taken"
    );
    drop(watch);
    let reused = progress
        .watch_window(start)
        .expect("the dropped watch's slot");
    assert_eq!(
        reused.low(),
        start,
        "a reused slot starts from its own window"
    );
    held.clear();
    assert!(progress.watch_window(start).is_some());
}
