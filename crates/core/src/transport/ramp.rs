//! The gateway restart join ramp, shared by every path that admits a join.
//!
//! When a gateway restarts, every peer that was connected to it reconnects at
//! once, which overwhelms the inbound buffers and can cascade into a
//! non-recovering overflow loop (#3207, #3210). The ramp limits how many joins
//! the gateway admits per second after it starts:
//! - phase 1 (0-30 s): at most 5 per second
//! - phase 2 (30 s-2 min): at most 20 per second
//! - phase 3 (after 2 min): no ramp limit
//!
//! One [`RestartRamp`] is built where a gateway's UDP listener is bound and is
//! handed to both the UDP listener (`connection_handler`) and the QUIC
//! endpoint's native admission (`quic::admission`), including to an endpoint
//! the node rebuilds, so the two paths spend one budget and a join that is
//! refused on one path and retried on the other does not get a second one.
//!
//! A UDP intro takes a slot before anything has validated its source, so,
//! while native joins are asking for slots (one did in the last two windows),
//! UDP may take at most half of each window ([`udp_share`], rounded up so
//! phase 1's 5 a second still lets UDP in). Validated native joins can use
//! every slot UDP leaves. A gateway nobody joins natively keeps the whole ramp
//! for UDP. The total never exceeds the ramp.

use std::sync::Arc;
use std::time::Duration;

use crate::simulation::{TimeSource, VirtualTime};

pub(crate) const GW_RAMP_PHASE1_DURATION: Duration = Duration::from_secs(30);
pub(crate) const GW_RAMP_PHASE2_DURATION: Duration = Duration::from_secs(120);
pub(crate) const GW_RAMP_PHASE1_RATE: u64 = 5;
pub(crate) const GW_RAMP_PHASE2_RATE: u64 = 20;

const WINDOW_NANOS: u64 = 1_000_000_000;

/// How long after a native join asked for a slot the native share stays
/// reserved: two windows, so a join that was refused in one is still waiting
/// for the next.
const NATIVE_ASKING_FOR: u64 = 2 * WINDOW_NANOS;

/// The most joins per second a gateway admits `elapsed_nanos` after it
/// started, `None` once the ramp is over.
pub(crate) fn gw_ramp_rate(elapsed_nanos: u64) -> Option<u64> {
    if elapsed_nanos < GW_RAMP_PHASE1_DURATION.as_nanos() as u64 {
        Some(GW_RAMP_PHASE1_RATE)
    } else if elapsed_nanos < GW_RAMP_PHASE2_DURATION.as_nanos() as u64 {
        Some(GW_RAMP_PHASE2_RATE)
    } else {
        None
    }
}

struct Window {
    /// Start of the current one-second window, in nanoseconds since the
    /// ramp started.
    start: u64,
    /// Joins admitted in it, from either path.
    count: u64,
    /// How many of those were UDP intros.
    udp_count: u64,
    /// When a native join last asked for a slot (granted or not), in
    /// nanoseconds since the ramp started; `None` if none has.
    last_native_ask: Option<u64>,
}

/// The most of a window's `rate` slots UDP intros may take: half, rounded up.
/// UDP intros are not validated when they take a slot, so they may not use up
/// the window and leave validated native joins with none.
pub(crate) fn udp_share(rate: u64) -> u64 {
    rate.div_ceil(2)
}

/// One slot taken from the ramp. Give it back with [`RestartRamp::refund`]
/// only if the join it was taken for never started.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RampSlot {
    /// The window it was taken in; `None` if the ramp was over.
    window: Option<u64>,
}

/// The restart ramp's clock, window and count, behind one lock.
pub(crate) struct RestartRamp {
    /// Nanoseconds since the gateway started; see [`Self::new`].
    elapsed: Box<dyn Fn() -> u64 + Send + Sync>,
    window: parking_lot::Mutex<Window>,
}

impl std::fmt::Debug for RestartRamp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RestartRamp").finish_non_exhaustive()
    }
}

impl RestartRamp {
    /// A ramp starting now. Its clock is the larger of the real clock's
    /// elapsed time and `virtual_clock`'s (when a simulation registered one
    /// for the node), so it advances with whichever clock the run is driven
    /// on: a simulation driven by `VirtualTime` must not wait on real time,
    /// and a run driven in real time must still reset its window every
    /// second. Both elapsed terms are monotonic, so the larger is too. In
    /// production there is no virtual clock and this is real elapsed time.
    pub(crate) fn new<T: TimeSource>(real: T, virtual_clock: Option<VirtualTime>) -> Arc<Self> {
        let real_start = real.now_nanos();
        let virtual_start = virtual_clock.as_ref().map(VirtualTime::now_nanos);
        Self::with_clock(move || {
            let real_elapsed = real.now_nanos().saturating_sub(real_start);
            let virtual_elapsed = match (&virtual_clock, virtual_start) {
                (Some(clock), Some(start)) => clock.now_nanos().saturating_sub(start),
                _ => 0,
            };
            real_elapsed.max(virtual_elapsed)
        })
    }

    /// A ramp whose elapsed time (nanoseconds since the gateway started) is
    /// read from `elapsed`.
    pub(crate) fn with_clock(elapsed: impl Fn() -> u64 + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            elapsed: Box::new(elapsed),
            window: parking_lot::Mutex::new(Window {
                start: 0,
                count: 0,
                udp_count: 0,
                last_native_ask: None,
            }),
        })
    }

    /// A ramp that is already over (tests that exercise the endpoint, not
    /// the restart).
    #[cfg(test)]
    pub(crate) fn already_over() -> Arc<Self> {
        Self::with_clock(|| GW_RAMP_PHASE2_DURATION.as_nanos() as u64)
    }

    /// Nanoseconds since the gateway started.
    pub(crate) fn elapsed_nanos(&self) -> u64 {
        (self.elapsed)()
    }

    /// The most joins per second admitted now, `None` once the ramp is over.
    pub(crate) fn current_rate(&self) -> Option<u64> {
        gw_ramp_rate(self.elapsed_nanos())
    }

    /// Take a slot for one validated native join, or `Err(())` when this
    /// second's slots are spent. Always succeeds, taking nothing, once the
    /// ramp is over.
    pub(crate) fn try_admit_native(&self) -> Result<RampSlot, ()> {
        self.try_admit(false)
    }

    /// Take a slot for one UDP intro: like [`Self::try_admit_native`], but
    /// UDP may hold at most [`udp_share`] of a window's slots.
    pub(crate) fn try_admit_udp(&self) -> Result<RampSlot, ()> {
        self.try_admit(true)
    }

    fn try_admit(&self, udp: bool) -> Result<RampSlot, ()> {
        let now = self.elapsed_nanos();
        let Some(max_rate) = gw_ramp_rate(now) else {
            return Ok(RampSlot { window: None });
        };
        let mut window = self.window.lock();
        if now.saturating_sub(window.start) >= WINDOW_NANOS {
            window.start = now;
            window.count = 0;
            window.udp_count = 0;
        }
        if !udp {
            window.last_native_ask = Some(now);
        }
        // UDP is held to its share only while native joins are asking: a
        // gateway nobody joins natively keeps the whole ramp for UDP.
        let native_asking = window
            .last_native_ask
            .is_some_and(|at| now.saturating_sub(at) < NATIVE_ASKING_FOR);
        let udp_capped = udp && native_asking && window.udp_count >= udp_share(max_rate);
        if window.count >= max_rate || udp_capped {
            return Err(());
        }
        window.count += 1;
        if udp {
            window.udp_count += 1;
        }
        Ok(RampSlot {
            window: Some(window.start),
        })
    }

    /// Give back a native `slot`, only if its window is still the current
    /// one: a slot of an earlier window frees nothing in this one. UDP slots
    /// are never given back.
    pub(crate) fn refund(&self, slot: RampSlot) {
        let Some(started) = slot.window else {
            return;
        };
        let mut window = self.window.lock();
        if window.start == started {
            window.count = window.count.saturating_sub(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    const SECOND: u64 = 1_000_000_000;

    fn ramp() -> (Arc<AtomicU64>, Arc<RestartRamp>) {
        let now = Arc::new(AtomicU64::new(0));
        let reader = now.clone();
        (
            now,
            RestartRamp::with_clock(move || reader.load(Ordering::Relaxed)),
        )
    }

    /// The ramp admits 5 a second for 30 s, 20 a second to 2 min, then all.
    /// The totals are literals, so the test needs no second implementation.
    #[test]
    fn native_alone_gets_150_by_30s_and_1950_by_2min_then_everything() {
        let (now, ramp) = ramp();
        let mut admitted = 0u64;
        let (mut at_30s, mut at_120s) = (0, 0);
        for tick in 0..=1300u64 {
            now.store(tick * SECOND / 10, Ordering::Relaxed);
            if tick == 300 {
                at_30s = admitted;
            }
            if tick == 1200 {
                at_120s = admitted;
            }
            for _ in 0..40 {
                if ramp.try_admit_native().is_ok() {
                    admitted += 1;
                }
            }
        }
        assert_eq!(at_30s, 150, "first 30 seconds");
        assert_eq!(at_120s, 1950, "first 2 minutes");
        assert_eq!(admitted - at_120s, 101 * 40, "no ramp limit afterwards");
    }

    /// While no native join has asked for a slot, UDP may use the whole
    /// ramp: a gateway nobody joins natively loses nothing.
    #[test]
    fn udp_alone_gets_the_whole_ramp_while_no_native_join_asks() {
        let (now, ramp) = ramp();
        let (mut at_30s, mut udp) = (0, 0u64);
        for tick in 0..=300u64 {
            now.store(tick * SECOND / 10, Ordering::Relaxed);
            if tick == 300 {
                at_30s = udp;
            }
            for _ in 0..40 {
                if ramp.try_admit_udp().is_ok() {
                    udp += 1;
                }
            }
        }
        assert_eq!(at_30s, 150, "the whole ramp for 30 s");
    }

    /// Once native joins ask, UDP stops at its share of each window: 3 of 5
    /// in phase 1, 10 of 20 in phase 2.
    #[test]
    fn udp_stops_at_its_share_while_native_joins_ask() {
        assert_eq!(udp_share(5), 3);
        assert_eq!(udp_share(20), 10);
        let (now, ramp) = ramp();
        let _ = ramp.try_admit_native();
        let (mut at_30s, mut at_120s, mut udp) = (0, 0, 0u64);
        for tick in 1..=1250u64 {
            now.store(tick * SECOND / 10, Ordering::Relaxed);
            if tick == 300 {
                at_30s = udp;
            }
            if tick == 1200 {
                at_120s = udp;
            }
            // A native join asks once a second, taking a slot when one is left.
            if tick % 10 == 0 {
                let _ = ramp.try_admit_native();
            }
            for _ in 0..40 {
                if ramp.try_admit_udp().is_ok() {
                    udp += 1;
                }
            }
        }
        assert!(at_30s <= 90, "at most 3 a second for 30 s: {at_30s}");
        assert!(at_120s <= 90 + 900, "at most 10 a second after: {at_120s}");
        assert!(at_30s >= 80, "UDP still gets its share: {at_30s}");
    }

    /// After UDP has used its share, validated native joins still get the
    /// rest of the window, and together they never exceed the ramp.
    #[test]
    fn native_keeps_the_rest_of_the_window_after_udp_used_its_share() {
        let (now, ramp) = ramp();
        for second in 0..120u64 {
            now.store(second * SECOND, Ordering::Relaxed);
            let rate = gw_ramp_rate(second * SECOND).expect("in the ramp");
            // One native ask first, so UDP is held to its share.
            let first = u64::from(ramp.try_admit_native().is_ok());
            let udp = (0..100).filter(|_| ramp.try_admit_udp().is_ok()).count() as u64;
            let native =
                first + (0..100).filter(|_| ramp.try_admit_native().is_ok()).count() as u64;
            assert_eq!(udp, udp_share(rate).min(rate - first), "second {second}");
            assert_eq!(native, rate - udp, "second {second}: native keeps the rest");
            assert_eq!(udp + native, rate, "second {second}: the total is the ramp");
            assert!(udp <= udp_share(rate), "second {second}");
        }
    }

    #[test]
    fn a_refund_frees_a_slot_only_in_its_own_window() {
        let (now, ramp) = ramp();
        let slots: Vec<_> = (0..5)
            .map(|_| ramp.try_admit_native().expect("slot"))
            .collect();
        assert!(ramp.try_admit_native().is_err());
        ramp.refund(slots[0]);
        assert!(ramp.try_admit_native().is_ok(), "same window: freed");
        assert!(ramp.try_admit_native().is_err());
        // The next window: a refund of an earlier window's slot frees nothing.
        now.store(SECOND, Ordering::Relaxed);
        let fresh: Vec<_> = (0..5)
            .map(|_| ramp.try_admit_native().expect("slot"))
            .collect();
        ramp.refund(slots[1]);
        assert!(
            ramp.try_admit_native().is_err(),
            "an old window's refund is void"
        );
        drop(fresh);
    }

    #[test]
    fn a_slot_taken_after_the_ramp_has_nothing_to_refund() {
        let (now, ramp) = ramp();
        now.store(130 * SECOND, Ordering::Relaxed);
        let slot = ramp.try_admit_native().expect("no ramp limit");
        ramp.refund(slot);
        for _ in 0..100 {
            assert!(ramp.try_admit_native().is_ok());
        }
    }
}
