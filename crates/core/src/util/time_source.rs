#![forbid(unsafe_code)]

use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::time::Instant;

pub trait TimeSource: std::fmt::Debug {
    fn now(&self) -> Instant;

    /// Returns the current wall-clock time as `SystemTime`.
    ///
    /// Unlike `now()` which returns a monotonic `Instant` (resets on restart),
    /// this method provides wall-clock time that survives process restarts.
    /// Used by persistence layers (e.g., `PeerCache`) that need to timestamp
    /// entries for cross-restart expiry.
    ///
    /// The default implementation delegates to `SystemTime::now()`.
    /// Test implementations can return a controllable value for determinism.
    fn system_time_now(&self) -> SystemTime {
        SystemTime::now()
    }
}

/// A boxed, shareable time source. Production wires this as
/// `Arc::new(InstantTimeSrc::new())`; simulation tests can inject a
/// controllable [`SharedMockTimeSource`] instead so TTL/eviction decisions are
/// deterministic. See `HostingManager::with_time_source` and
/// `NodeConfig::hosting_time_source_override`.
pub type DynTimeSource = Arc<dyn TimeSource + Send + Sync>;

// Allow an `Arc`-wrapped time source (including the `dyn` form above) to be used
// wherever a `TimeSource` is expected — e.g. as the generic parameter of
// `HostingCache<T: TimeSource>`. Without this blanket impl the injected
// `Arc<dyn TimeSource + Send + Sync>` could not drive the hosting cache.
impl<T: TimeSource + ?Sized> TimeSource for Arc<T> {
    fn now(&self) -> Instant {
        (**self).now()
    }

    fn system_time_now(&self) -> SystemTime {
        (**self).system_time_now()
    }
}

/// A simple time source that returns the current time using `Instant::now()`.
#[derive(Clone, Copy, Debug)]
pub struct InstantTimeSrc(());

impl InstantTimeSrc {
    pub fn new() -> Self {
        InstantTimeSrc(())
    }
}

impl TimeSource for InstantTimeSrc {
    fn now(&self) -> Instant {
        Instant::now()
    }
}

// Implement simulation::TimeSource for backward compatibility with InstantTimeSrc.
// NOTE: This is currently unused since InstantTimeSrc is only used with the old
// TimeSource trait (not simulation::TimeSource). We keep this implementation for
// potential future use and to ensure InstantTimeSrc could be used with components
// that expect simulation::TimeSource. The commented-out implementation is preserved
// for reference if this ever needs to be enabled.
//
// In the future, if InstantTimeSrc needs to be used with simulation::TimeSource,
// this implementation would need to be fixed to use a proper epoch (like RealTime
// does) instead of `Instant::now().elapsed()` which always returns ~0.
/*
impl crate::simulation::TimeSource for InstantTimeSrc {
    fn now_nanos(&self) -> u64 {
        // Would need to use an epoch like RealTime does
        // Currently this is buggy and would return ~0
        let elapsed = Instant::now().elapsed();
        elapsed.as_nanos() as u64
    }

    fn sleep(&self, duration: Duration) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
        Box::pin(tokio::time::sleep(duration))
    }

    fn sleep_until(&self, deadline_nanos: u64) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
        let now = Instant::now().elapsed().as_nanos() as u64;
        if deadline_nanos <= now {
            Box::pin(std::future::ready(()))
        } else {
            let duration = Duration::from_nanos(deadline_nanos - now);
            Box::pin(tokio::time::sleep(duration))
        }
    }

    fn timeout<F, T>(
        &self,
        duration: Duration,
        future: F,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<T>> + Send>>
    where
        F: std::future::Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        Box::pin(async move { tokio::time::timeout(duration, future).await.ok() })
    }
}
*/

/// Fixed, deterministic base wall-clock time for all mock time sources.
fn mock_system_epoch() -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000)
}

#[cfg(test)]
#[derive(Clone, Debug)]
pub struct MockTimeSource {
    start_instant: Instant,
    current_instant: Instant,
    system_time_epoch: SystemTime,
}

#[cfg(test)]
impl MockTimeSource {
    pub fn new(start_instant: Instant) -> Self {
        MockTimeSource {
            start_instant,
            current_instant: start_instant,
            system_time_epoch: mock_system_epoch(),
        }
    }

    pub fn advance_time(&mut self, duration: Duration) {
        self.current_instant += duration;
    }
}

#[cfg(test)]
impl TimeSource for MockTimeSource {
    fn now(&self) -> Instant {
        self.current_instant
    }

    fn system_time_now(&self) -> SystemTime {
        let elapsed = self.current_instant.duration_since(self.start_instant);
        self.system_time_epoch + elapsed
    }
}

/// A shared, externally-controllable mock time source.
///
/// Unlike `MockTimeSource`, this variant uses `Arc<Mutex<Duration>>` internally,
/// allowing multiple clones to share the same underlying time. This enables tests
/// to advance time after creating a component that holds a clone of the time source.
///
/// Available in all builds (not just `#[cfg(test)]`) because the simulation
/// harness owns one to drive deterministic TTL/eviction: it is injected into a
/// node's `HostingManager` via `NodeConfig::hosting_time_source_override`, and
/// advanced from the sim's controlled-event dispatch (see
/// `SimOperation::AdvanceHostingClock`). Production never constructs one — it
/// always uses [`InstantTimeSrc`].
///
/// # Example
/// ```ignore
/// let time_source = SharedMockTimeSource::new();
/// let component = Component::new(time_source.clone());
///
/// // Advance time after component creation
/// time_source.advance_time(Duration::from_secs(60));
///
/// // Component now sees the advanced time
/// component.do_something_time_dependent();
/// ```
#[derive(Clone, Debug)]
pub struct SharedMockTimeSource {
    /// The epoch when time started (used as baseline for elapsed calculations)
    epoch: Instant,
    /// Current elapsed time from the epoch
    elapsed: Arc<std::sync::Mutex<Duration>>,
    /// Wall-clock epoch for `system_time_now()` (defaults to UNIX_EPOCH + 1_000_000s)
    system_time_epoch: SystemTime,
}

impl SharedMockTimeSource {
    /// Create a new shared mock time source starting at zero elapsed time.
    pub fn new() -> Self {
        Self {
            epoch: Instant::now(),
            elapsed: Arc::new(std::sync::Mutex::new(Duration::ZERO)),
            system_time_epoch: mock_system_epoch(),
        }
    }

    /// Create a new shared mock time source with a specific initial elapsed time.
    #[allow(dead_code)] // Utility for future test expansion
    pub fn with_instant(start: Instant) -> Self {
        Self {
            epoch: start,
            elapsed: Arc::new(std::sync::Mutex::new(Duration::ZERO)),
            system_time_epoch: mock_system_epoch(),
        }
    }

    /// Advance the shared time by the given duration.
    ///
    /// All clones of this time source will see the advanced time.
    pub fn advance_time(&self, duration: Duration) {
        let mut guard = self.elapsed.lock().unwrap();
        *guard += duration;
    }

    /// Get the current time value (for assertions).
    #[allow(dead_code)] // Utility for future test expansion
    pub fn current_time(&self) -> Instant {
        self.epoch + *self.elapsed.lock().unwrap()
    }
}

impl Default for SharedMockTimeSource {
    fn default() -> Self {
        Self::new()
    }
}

impl TimeSource for SharedMockTimeSource {
    fn now(&self) -> Instant {
        self.epoch + *self.elapsed.lock().unwrap()
    }

    fn system_time_now(&self) -> SystemTime {
        self.system_time_epoch + *self.elapsed.lock().unwrap()
    }
}

impl crate::simulation::TimeSource for SharedMockTimeSource {
    fn now_nanos(&self) -> u64 {
        let elapsed = *self.elapsed.lock().unwrap();
        elapsed.as_nanos() as u64
    }

    fn sleep(
        &self,
        _duration: Duration,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
        // For testing with SharedMockTimeSource, we need to manually advance time
        // This is a simplified implementation that doesn't actually sleep
        // Tests using SharedMockTimeSource should call advance_time() manually
        Box::pin(async move {
            // Sleeping is a no-op in SharedMockTimeSource - tests must advance time manually
        })
    }

    fn sleep_until(
        &self,
        _deadline_nanos: u64,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
        // Similar to sleep - tests must advance time manually
        Box::pin(async move {
            // Tests must advance time manually to trigger this deadline
        })
    }

    fn timeout<F, T>(
        &self,
        _duration: Duration,
        future: F,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<T>> + Send>>
    where
        F: std::future::Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        // For tests with SharedMockTimeSource, timeout is non-functional
        // Tests should not rely on timeout behavior with this mock
        Box::pin(async move { Some(future.await) })
    }
}

#[cfg(test)]
pub mod tests {
    use super::*;

    /// Strips `//` line comments and nested `/* ... */` block comments while
    /// preserving string literals, raw string literals, char literals, and newlines.
    fn strip_rust_comments(src: &str) -> String {
        let bytes = src.as_bytes();
        let len = bytes.len();
        let mut out = String::with_capacity(len);
        let mut i = 0;

        while i < len {
            if bytes[i] == b'/' && i + 1 < len && bytes[i + 1] == b'/' {
                i += 2;
                while i < len && bytes[i] != b'\n' {
                    i += 1;
                }
                continue;
            }
            if bytes[i] == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
                out.push(' ');
                i += 2;
                let mut depth = 1usize;
                while i < len && depth > 0 {
                    if bytes[i] == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
                        depth += 1;
                        i += 2;
                    } else if bytes[i] == b'*' && i + 1 < len && bytes[i + 1] == b'/' {
                        depth -= 1;
                        i += 2;
                    } else {
                        if bytes[i] == b'\n' {
                            out.push('\n');
                        }
                        i += 1;
                    }
                }
                continue;
            }
            if let Some(end) = match_string_or_char_literal(src, i) {
                out.push_str(&src[i..end]);
                i = end;
                continue;
            }
            let ch = src[i..].chars().next().expect("valid utf-8 boundary");
            out.push(ch);
            i += ch.len_utf8();
        }
        out
    }

    /// If `src[start..]` starts a normal string, raw string, or char literal,
    /// returns the byte index immediately past its closing delimiter.
    fn match_string_or_char_literal(src: &str, start: usize) -> Option<usize> {
        let bytes = src.as_bytes();
        let len = bytes.len();

        // Normal string literal: "..."
        if bytes[start] == b'"' {
            let mut i = start + 1;
            while i < len {
                if bytes[i] == b'\\' {
                    i += 2;
                } else if bytes[i] == b'"' {
                    return Some(i + 1);
                } else {
                    i += 1;
                }
            }
            return Some(len);
        }

        // Raw string literal: r"...", r#"..."#, etc. (not preceded by an identifier char)
        if bytes[start] == b'r'
            && (start == 0
                || !(bytes[start - 1].is_ascii_alphanumeric() || bytes[start - 1] == b'_'))
        {
            let mut hashes = 0usize;
            let mut j = start + 1;
            while j < len && bytes[j] == b'#' {
                hashes += 1;
                j += 1;
            }
            if j < len && bytes[j] == b'"' {
                j += 1;
                while j < len {
                    if bytes[j] == b'"'
                        && j + 1 + hashes <= len
                        && bytes[j + 1..j + 1 + hashes].iter().all(|&b| b == b'#')
                    {
                        return Some(j + 1 + hashes);
                    }
                    j += 1;
                }
                return Some(len);
            }
        }

        // Char literal: 'a', '\'', '\u{...}' (distinguished from lifetimes like 'static)
        if bytes[start] == b'\'' && start + 1 < len {
            if bytes[start + 1] == b'\\' {
                let mut i = start + 2;
                if i < len {
                    i += 1; // skip escaped char
                }
                while i < len && bytes[i] != b'\'' {
                    i += 1;
                }
                if i < len {
                    return Some(i + 1);
                }
            } else {
                let mut chars = src[start + 1..].chars();
                if let Some(ch) = chars.next() {
                    let close = start + 1 + ch.len_utf8();
                    if close < len && bytes[close] == b'\'' {
                        return Some(close + 1);
                    }
                }
            }
        }

        None
    }

    /// Returns all comment-stripped code outside the `mod tests { ... }` block
    /// (both before and after it), using literal-aware brace matching.
    fn non_test_module_code(src: &str) -> String {
        let stripped = strip_rust_comments(src);
        let mut offset = 0usize;
        let mut mod_start = None;
        let mut open_brace = None;

        for line in stripped.split_inclusive('\n') {
            let trimmed = line.trim();
            if trimmed == "pub mod tests {" || trimmed == "mod tests {" {
                mod_start = Some(offset);
                let rel_brace = line.find('{').expect("matched line contains `{`");
                open_brace = Some(offset + rel_brace);
                break;
            }
            offset += line.len();
        }

        let mod_start =
            mod_start.expect("failed to locate `mod tests {` boundary in time_source.rs");
        let open_brace = open_brace.expect("open brace offset set with mod_start");

        let bytes = stripped.as_bytes();
        let len = bytes.len();
        let mut i = open_brace + 1;
        let mut depth = 1usize;
        while i < len && depth > 0 {
            if let Some(end) = match_string_or_char_literal(&stripped, i) {
                i = end;
                continue;
            }
            match bytes[i] {
                b'{' => depth += 1,
                b'}' => depth -= 1,
                _ => {}
            }
            i += 1;
        }
        assert_eq!(
            depth, 0,
            "unbalanced braces while scanning `mod tests` in time_source.rs"
        );

        format!("{}\n{}", &stripped[..mod_start], &stripped[i..])
    }

    #[test]
    fn time_source_forbids_unsafe_and_omits_unsound_cached_clock() {
        let src = include_str!("time_source.rs");
        let prod_code = non_test_module_code(src);

        assert!(
            prod_code.contains("pub struct InstantTimeSrc"),
            "production region did not span InstantTimeSrc"
        );
        assert!(
            prod_code.contains("pub struct SharedMockTimeSource"),
            "production region did not span SharedMockTimeSource"
        );

        assert!(
            prod_code
                .lines()
                .any(|line| line.trim() == "#![forbid(unsafe_code)]"),
            "time_source.rs must retain `#![forbid(unsafe_code)]` to prevent unsafe clock regressions (#5883)"
        );

        for forbidden in [
            "CachingSystemTimeSrc",
            "GLOBAL_TIME_STATE",
            "UPDATE_CACHED_TIME_EVERY",
            "AtomicPtr",
        ] {
            assert!(
                !prod_code.contains(forbidden),
                "unsound dead cached clock symbol `{forbidden}` must not exist in time_source.rs (#5883)"
            );
        }
    }

    #[test]
    fn instant_time_src_and_dyn_arc_are_monotonic_and_thread_safe() {
        let clock: DynTimeSource = Arc::new(InstantTimeSrc::new());

        std::thread::scope(|scope| {
            for _ in 0..4 {
                let clock = Arc::clone(&clock);
                scope.spawn(move || {
                    let mut prev = clock.now();
                    for _ in 0..256 {
                        let next = clock.now();
                        assert!(next >= prev, "InstantTimeSrc moved backwards");
                        prev = next;
                    }
                    assert!(
                        clock.system_time_now() >= SystemTime::UNIX_EPOCH,
                        "InstantTimeSrc wall clock should be at or after UNIX_EPOCH"
                    );
                });
            }
        });

        let mock = SharedMockTimeSource::new();
        let dyn_mock: DynTimeSource = Arc::new(mock.clone());
        let t0 = dyn_mock.now();
        let wall0 = dyn_mock.system_time_now();
        let step = Duration::from_secs(42);
        mock.advance_time(step);
        assert_eq!(dyn_mock.now().duration_since(t0), step);
        assert_eq!(
            dyn_mock
                .system_time_now()
                .duration_since(wall0)
                .expect("mock wall clock advanced"),
            step
        );
    }
}
