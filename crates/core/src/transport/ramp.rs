//! The gateway restart join ramp: a limit on how many joins a gateway admits
//! per second after it starts, so that every peer that was connected to a
//! restarted gateway reconnecting at once does not overwhelm it (#3207,
//! #3210):
//! - phase 1 (0-30 s): at most 5 per second
//! - phase 2 (30 s-2 min): at most 20 per second
//! - phase 3 (after 2 min): no ramp limit
//!
//! Each join path has its own ramp: the UDP path's is the
//! `GatewayConnectionRateLimiter` in `connection_handler`, which starts when
//! the UDP listener is built; native admission's (`quic::admission`) is a
//! [`RestartRamp`] that starts at bind and is reused by every endpoint the
//! node rebuilds. A gateway that admits joins on both paths can
//! therefore admit up to twice the ramp (10 per second, then 40) during the
//! ramp. The two paths do not share a budget on purpose: one path's joins
//! (UDP intros are not validated when they take a slot) could otherwise use
//! up the other's.
//!
//! When UDP is removed, the UDP limiter and its ramp are deleted; the native
//! ramp stays.

use std::sync::Arc;
use std::time::Duration;

use crate::simulation::TimeSource;

pub(crate) const GW_RAMP_PHASE1_DURATION: Duration = Duration::from_secs(30);
pub(crate) const GW_RAMP_PHASE2_DURATION: Duration = Duration::from_secs(120);
pub(crate) const GW_RAMP_PHASE1_RATE: u64 = 5;
pub(crate) const GW_RAMP_PHASE2_RATE: u64 = 20;

const WINDOW_NANOS: u64 = 1_000_000_000;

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
    count: u64,
}

/// One slot taken from a ramp. Give it back with [`RestartRamp::refund`]
/// only if the join it was taken for never started.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RampSlot {
    /// The window it was taken in; `None` if the ramp was over.
    window: Option<u64>,
}

/// A restart ramp's clock and one-second window.
pub(crate) struct RestartRamp {
    /// Nanoseconds since the ramp started.
    elapsed: Box<dyn Fn() -> u64 + Send + Sync>,
    window: parking_lot::Mutex<Window>,
}

impl RestartRamp {
    /// A ramp starting now that reads only `clock`: native admission's, so
    /// that when a simulation drives it on `VirtualTime` the ramp follows that
    /// clock alone, as `Admission` does, and a seeded run repeats.
    pub(crate) fn on<T: TimeSource>(clock: T) -> Arc<Self> {
        let start = clock.now_nanos();
        Self::with_clock(move || clock.now_nanos().saturating_sub(start))
    }

    /// A ramp whose elapsed time (nanoseconds since it started) is read from
    /// `elapsed`.
    pub(crate) fn with_clock(elapsed: impl Fn() -> u64 + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            elapsed: Box::new(elapsed),
            window: parking_lot::Mutex::new(Window { start: 0, count: 0 }),
        })
    }

    /// A ramp that is already over (tests that exercise something else).
    #[cfg(test)]
    pub(crate) fn already_over() -> Arc<Self> {
        Self::with_clock(|| GW_RAMP_PHASE2_DURATION.as_nanos() as u64)
    }

    /// Take a slot for one join, or `Err(())` when this second's slots are
    /// spent. Always succeeds, taking nothing, once the ramp is over.
    pub(crate) fn try_admit(&self) -> Result<RampSlot, ()> {
        let now = (self.elapsed)();
        let Some(max_rate) = gw_ramp_rate(now) else {
            return Ok(RampSlot { window: None });
        };
        let mut window = self.window.lock();
        if now.saturating_sub(window.start) >= WINDOW_NANOS {
            window.start = now;
            window.count = 0;
        }
        if window.count >= max_rate {
            return Err(());
        }
        window.count += 1;
        Ok(RampSlot {
            window: Some(window.start),
        })
    }

    /// Give back `slot`, only if its window is still the current one: a slot
    /// of an earlier window frees nothing in this one.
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
    use crate::simulation::VirtualTime;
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

    /// 5 a second for 30 s, 20 a second to 2 min, then everything. The totals
    /// are literals, so the test needs no second implementation.
    #[test]
    fn admits_150_by_30s_and_1950_by_2min_then_everything() {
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
                if ramp.try_admit().is_ok() {
                    admitted += 1;
                }
            }
        }
        assert_eq!(at_30s, 150, "first 30 seconds");
        assert_eq!(at_120s, 1950, "first 2 minutes");
        assert_eq!(admitted - at_120s, 101 * 40, "no ramp limit afterwards");
    }

    /// A ramp on a virtual clock follows that clock alone: wall time passing
    /// does not reset its window, and virtual time passing does.
    #[test]
    fn a_ramp_on_a_virtual_clock_ignores_wall_time() {
        let clock = VirtualTime::new();
        let ramp = RestartRamp::on(clock.clone());
        for _ in 0..5 {
            ramp.try_admit().expect("slot");
        }
        std::thread::sleep(Duration::from_millis(1_100));
        assert!(ramp.try_admit().is_err(), "wall time did not move it");
        clock.advance(Duration::from_secs(1));
        assert!(ramp.try_admit().is_ok(), "virtual time did");
    }

    #[test]
    fn a_refund_frees_a_slot_only_in_its_own_window() {
        let (now, ramp) = ramp();
        let slots: Vec<_> = (0..5).map(|_| ramp.try_admit().expect("slot")).collect();
        assert!(ramp.try_admit().is_err());
        ramp.refund(slots[0]);
        assert!(ramp.try_admit().is_ok(), "same window: freed");
        assert!(ramp.try_admit().is_err());
        // The next window: a refund of an earlier window's slot frees nothing.
        now.store(SECOND, Ordering::Relaxed);
        let fresh: Vec<_> = (0..5).map(|_| ramp.try_admit().expect("slot")).collect();
        ramp.refund(slots[1]);
        assert!(ramp.try_admit().is_err(), "an old window's refund is void");
        drop(fresh);
    }

    #[test]
    fn a_slot_taken_after_the_ramp_has_nothing_to_refund() {
        let (now, ramp) = ramp();
        now.store(130 * SECOND, Ordering::Relaxed);
        let slot = ramp.try_admit().expect("no ramp limit");
        ramp.refund(slot);
        for _ in 0..100 {
            assert!(ramp.try_admit().is_ok());
        }
    }
}
