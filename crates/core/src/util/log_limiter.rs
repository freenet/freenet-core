//! Rate limit for a log line that outside clients can trigger at will.
//!
//! A refusal that a client meets again on every retry must stay visible in a
//! release build (a silent refusal cannot be diagnosed) without writing a line
//! per retry. A [`LogLimiter`] lets one line through per [`INTERVAL`] and
//! counts the ones it held back, so the next line can say how many there were.

use std::sync::Mutex;
use std::time::Duration;

use tokio::time::Instant;

use super::time_source::{InstantTimeSrc, TimeSource};

/// At most one line per this long.
const INTERVAL: Duration = Duration::from_secs(60);

/// One per log line, as a `static`.
pub(crate) struct LogLimiter(Mutex<State>);

struct State {
    last: Option<Instant>,
    suppressed: u64,
}

impl LogLimiter {
    pub(crate) const fn new() -> Self {
        Self(Mutex::new(State {
            last: None,
            suppressed: 0,
        }))
    }

    /// `Some(n)` when the caller should write its line now, `n` being how many
    /// were held back since the last one. `None` holds this one back.
    pub(crate) fn permit(&self) -> Option<u64> {
        self.permit_at(InstantTimeSrc::new().now())
    }

    fn permit_at(&self, now: Instant) -> Option<u64> {
        // The state is two plain values, valid whatever a panicking holder did.
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if state
            .last
            .is_some_and(|last| now.saturating_duration_since(last) < INTERVAL)
        {
            state.suppressed += 1;
            return None;
        }
        state.last = Some(now);
        Some(std::mem::take(&mut state.suppressed))
    }

    /// Forget earlier lines, so a test of a `static` limiter does not depend
    /// on which tests ran before it.
    #[cfg(test)]
    pub(crate) fn reset(&self) {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        *state = State {
            last: None,
            suppressed: 0,
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_line_per_interval_and_the_next_one_counts_the_rest() {
        let limiter = LogLimiter::new();
        let t0 = Instant::now();
        assert_eq!(limiter.permit_at(t0), Some(0), "the first is written");
        for ms in [0, 1, 59_999] {
            assert_eq!(limiter.permit_at(t0 + Duration::from_millis(ms)), None);
        }
        assert_eq!(limiter.permit_at(t0 + INTERVAL), Some(3));
        assert_eq!(limiter.permit_at(t0 + INTERVAL), None);
        assert_eq!(limiter.permit_at(t0 + INTERVAL * 5), Some(1));
        assert_eq!(
            limiter.permit_at(t0 + INTERVAL * 6),
            Some(0),
            "the count restarts after each line"
        );
    }
}
