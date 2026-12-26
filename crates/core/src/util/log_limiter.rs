//! Rate limit for a log line that outside events can trigger at will.
//!
//! A refusal that a client meets again on every retry must stay visible in a
//! release build (a silent refusal cannot be diagnosed) without writing a line
//! per retry. A [`LogLimiter`] lets a few lines through per interval and counts
//! the ones it held back, so the next line can say how many there were.

use std::sync::Mutex;
use std::time::Duration;

use tokio::time::Instant;

use super::time_source::{InstantTimeSrc, TimeSource};

struct LimiterState {
    tokens: u32,
    last_refill: Option<Instant>,
    suppressed: u64,
}

/// Token bucket with a suppressed-line counter. Use one per log line, as a
/// `static`: a shared one lets a common line hide a rare one.
pub(crate) struct LogLimiter {
    burst: u32,
    refill: Duration,
    state: Mutex<LimiterState>,
}

impl LogLimiter {
    /// Admits `burst` lines back to back, then one more per `refill`.
    pub(crate) const fn new(burst: u32, refill: Duration) -> Self {
        Self {
            burst,
            refill,
            state: Mutex::new(LimiterState {
                tokens: burst,
                last_refill: None,
                suppressed: 0,
            }),
        }
    }

    /// At most one line a minute.
    pub(crate) const fn once_a_minute() -> Self {
        Self::new(1, Duration::from_secs(60))
    }

    /// [`Self::admit`] at the current time.
    pub(crate) fn permit(&self) -> Option<u64> {
        self.admit(InstantTimeSrc::new().now())
    }

    /// `Some(n)` admits one line, `n` being the lines refused since the last
    /// admitted one; `None` refuses it and counts it. Time is passed in so
    /// tests can drive it without sleeping.
    pub(crate) fn admit(&self, now: Instant) -> Option<u64> {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        match st.last_refill {
            // A full bucket has no refill in progress: the timer starts when
            // the first token is taken, not at some earlier quiet moment.
            Some(last) if st.tokens < self.burst => {
                let elapsed = now.saturating_duration_since(last);
                let intervals = elapsed.as_nanos() / self.refill.as_nanos().max(1);
                if intervals > 0 {
                    let add = u32::try_from(intervals).unwrap_or(u32::MAX);
                    st.tokens = st.tokens.saturating_add(add).min(self.burst);
                    st.last_refill = Some(if st.tokens == self.burst {
                        now
                    } else {
                        // Keep the remainder so slow refill is not lost to
                        // rounding. `add` < burst here, so no overflow.
                        last + self.refill * add
                    });
                }
            }
            _ => st.last_refill = Some(now),
        }
        if st.tokens == 0 {
            st.suppressed += 1;
            return None;
        }
        st.tokens -= 1;
        Some(std::mem::take(&mut st.suppressed))
    }

    /// Forget earlier lines, so a test of a `static` limiter does not depend
    /// on which tests ran before it. Only log-capturing tests need it, and
    /// those need the `trace` feature.
    #[cfg(all(test, feature = "trace"))]
    pub(crate) fn reset(&self) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        *st = LimiterState {
            tokens: self.burst,
            last_refill: None,
            suppressed: 0,
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_line_per_interval_and_the_next_one_counts_the_rest() {
        const MINUTE: Duration = Duration::from_secs(60);
        let limiter = LogLimiter::once_a_minute();
        let t0 = Instant::now();
        assert_eq!(limiter.admit(t0), Some(0), "the first is written");
        for ms in [0, 1, 59_999] {
            assert_eq!(limiter.admit(t0 + Duration::from_millis(ms)), None);
        }
        assert_eq!(limiter.admit(t0 + MINUTE), Some(3));
        assert_eq!(limiter.admit(t0 + MINUTE), None);
        assert_eq!(limiter.admit(t0 + MINUTE * 5), Some(1));
        assert_eq!(
            limiter.admit(t0 + MINUTE * 6),
            Some(0),
            "the count restarts after each line"
        );
    }
}
