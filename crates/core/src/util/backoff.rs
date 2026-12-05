//! Unified exponential backoff utilities.
//!
//! This module provides reusable backoff primitives to avoid duplicating
//! exponential backoff logic throughout the codebase.
//!
//! # Components
//!
//! - [`ExponentialBackoff`]: Stateless delay calculator for simple retry scenarios
//! - [`TrackedBackoff`]: Per-key backoff tracker with automatic eviction
//!
//! # Example
//!
//! ```ignore
//! use std::time::Duration;
//! use crate::util::backoff::{ExponentialBackoff, TrackedBackoff};
//!
//! // Simple delay calculation
//! let backoff = ExponentialBackoff::new(
//!     Duration::from_secs(1),
//!     Duration::from_secs(60),
//! );
//! assert_eq!(backoff.delay(0), Duration::from_secs(1));
//! assert_eq!(backoff.delay(1), Duration::from_secs(2));
//! assert_eq!(backoff.delay(2), Duration::from_secs(4));
//!
//! // Per-key tracking
//! let mut tracker: TrackedBackoff<String> = TrackedBackoff::new(backoff, 100);
//! tracker.record_failure("peer1".to_string());
//! assert!(tracker.is_in_backoff(&"peer1".to_string()));
//! ```

use std::hash::Hash;
use std::time::Duration;
use tokio::time::Instant;

use crate::config::GlobalRng;

/// Stateless exponential backoff delay calculator.
///
/// Computes delays using the formula: `base * 2^attempt`, capped at `max`.
/// This is useful for simple retry loops where you don't need to track
/// per-target state.
///
/// # Formula
///
/// For attempt `n` (0-indexed):
/// - Attempt 0: `base`
/// - Attempt 1: `base * 2`
/// - Attempt 2: `base * 4`
/// - ...
/// - Capped at `max`
#[derive(Debug, Clone)]
pub struct ExponentialBackoff {
    /// Base delay (delay for first attempt, i.e., attempt 0)
    base: Duration,
    /// Maximum delay (cap)
    max: Duration,
}

impl ExponentialBackoff {
    /// Create a new exponential backoff calculator.
    ///
    /// # Arguments
    /// - `base`: Initial delay (for attempt 0)
    /// - `max`: Maximum delay cap
    pub const fn new(base: Duration, max: Duration) -> Self {
        Self { base, max }
    }

    /// Calculate the delay for a given attempt number (0-indexed).
    ///
    /// Returns `base * 2^attempt`, capped at `max`.
    #[inline]
    pub fn delay(&self, attempt: u32) -> Duration {
        // Cap exponent to avoid overflow (2^10 = 1024 is plenty)
        let exponent = attempt.min(10);
        let multiplier = 1u64 << exponent;
        let delay = self.base.saturating_mul(multiplier as u32);

        if delay > self.max { self.max } else { delay }
    }

    /// Calculate the delay for a given failure count (1-indexed).
    ///
    /// This is a convenience method that treats failure count as 1-indexed,
    /// so first failure (count=1) returns `base`, second (count=2) returns `base * 2`, etc.
    ///
    /// Returns `base * 2^(failures - 1)`, capped at `max`.
    /// Returns `Duration::ZERO` if `failures == 0`.
    #[inline]
    pub fn delay_for_failures(&self, failures: u32) -> Duration {
        if failures == 0 {
            return Duration::ZERO;
        }
        self.delay(failures - 1)
    }

    /// Get the base delay.
    #[inline]
    #[allow(dead_code)]
    pub fn base(&self) -> Duration {
        self.base
    }

    /// Get the maximum delay.
    #[inline]
    pub fn max(&self) -> Duration {
        self.max
    }
}

impl Default for ExponentialBackoff {
    /// Default backoff: 5 seconds base, 5 minutes max.
    fn default() -> Self {
        Self {
            base: Duration::from_secs(5),
            max: Duration::from_secs(300),
        }
    }
}

/// State for a single backoff entry.
#[derive(Debug, Clone)]
struct BackoffEntry {
    /// Number of consecutive failures
    consecutive_failures: u32,
    /// When the last failure occurred
    last_failure: Instant,
    /// When retry is allowed
    retry_after: Instant,
}

/// Per-key backoff tracker with automatic LRU eviction.
///
/// Tracks backoff state for multiple keys (e.g., peer addresses, locations).
/// When a key experiences failures, it enters a backoff period during which
/// `is_in_backoff()` returns true. Success clears the backoff.
///
/// # Type Parameter
///
/// `K` is the key type used to identify targets. Common choices:
/// - `SocketAddr` for per-peer tracking
/// - `Location` or bucket type for per-location tracking
/// - `ContractKey` for per-contract tracking
///
/// # Eviction
///
/// When the number of tracked entries exceeds `max_entries`, the oldest
/// entries (by `last_failure` time) are evicted.
#[derive(Debug)]
pub struct TrackedBackoff<K: Eq + Hash> {
    /// Backoff state per key
    entries: crate::util::DecisionHashMap<K, BackoffEntry>,
    /// Backoff configuration
    config: ExponentialBackoff,
    /// Maximum number of entries before LRU eviction
    max_entries: usize,
}

impl<K: Eq + Hash + Clone> TrackedBackoff<K> {
    /// Create a new tracked backoff with the given configuration.
    pub fn new(config: ExponentialBackoff, max_entries: usize) -> Self {
        Self {
            entries: Default::default(),
            config,
            max_entries,
        }
    }

    /// Create a tracked backoff with default configuration.
    ///
    /// Uses 5-second base, 5-minute max, and 256 max entries.
    pub fn with_defaults() -> Self {
        Self::new(ExponentialBackoff::default(), 256)
    }

    /// Check if a key is currently in backoff.
    ///
    /// Returns `true` if retry should be delayed, `false` if retry is allowed.
    pub fn is_in_backoff(&self, key: &K) -> bool {
        if let Some(entry) = self.entries.get(key) {
            Instant::now() < entry.retry_after
        } else {
            false
        }
    }

    /// Get the remaining backoff duration for a key, if any.
    ///
    /// Returns `Some(duration)` if key is in backoff, `None` otherwise.
    pub fn remaining_backoff(&self, key: &K) -> Option<Duration> {
        self.entries.get(key).and_then(|entry| {
            let now = Instant::now();
            if now < entry.retry_after {
                Some(entry.retry_after - now)
            } else {
                None
            }
        })
    }

    /// Record a failure for a key.
    ///
    /// Increments the failure count and calculates the next retry time.
    /// Applies ±20% random jitter to the delay to prevent synchronized retries
    /// (thundering herd).
    pub fn record_failure(&mut self, key: K) {
        let now = Instant::now();

        let consecutive_failures = {
            let entry = self.entries.entry(key.clone()).or_insert(BackoffEntry {
                consecutive_failures: 0,
                last_failure: now,
                retry_after: now,
            });
            entry.consecutive_failures = entry.consecutive_failures.saturating_add(1);
            entry.last_failure = now;
            entry.consecutive_failures
        };

        let backoff = self.config.delay_for_failures(consecutive_failures);
        // Apply ±20% jitter to prevent thundering herd (per code-style rules).
        // GlobalRng is used so jitter is reproducible in seeded simulation tests.
        let jitter_factor: f64 = GlobalRng::random_range(0.8_f64..=1.2_f64);
        let jittered_backoff = backoff.mul_f64(jitter_factor);

        if let Some(entry) = self.entries.get_mut(&key) {
            entry.retry_after = now + jittered_backoff;
        }

        tracing::debug!(
            failures = consecutive_failures,
            backoff_ms = jittered_backoff.as_millis() as u64,
            "Backoff recorded for key"
        );

        self.evict_if_needed();
    }

    /// Record a fixed, non-escalating short backoff for a key.
    ///
    /// Unlike [`record_failure`](Self::record_failure), this does NOT increment
    /// the consecutive-failure counter, so repeated calls always apply the same
    /// `delay` (plus ±20% jitter) rather than escalating toward the exponential
    /// cap. Use this when a failure should briefly throttle retries WITHOUT
    /// signalling that the target is persistently bad — e.g. a capacity
    /// `Rejected` received while still under `min_connections`, where escalating
    /// the per-location backoff would trap the under-connected node (#4362).
    ///
    /// If the key already has a longer `retry_after` pending, it is left
    /// untouched (we never shorten an existing, more pessimistic backoff).
    ///
    /// Time-boundedness (AGENTS.md): this is a *throttle*, not a GC exemption.
    /// The entry self-expires `delay` (~seconds) after the last call, and
    /// `cleanup_expired` evicts entries past `retry_after`; `last_failure` only
    /// feeds LRU eviction, never an indefinite exemption from cleanup. A target
    /// that keeps getting rejected is *supposed* to keep the short throttle —
    /// it is cleared the moment a connection succeeds (`record_success`) and is
    /// capacity-bounded by the tracker's LRU (`max_entries`). So there is no
    /// permanently-refreshable blind spot to absolute-age-bound here.
    pub fn record_short_backoff(&mut self, key: K, delay: Duration) {
        let now = Instant::now();
        // ±20% jitter to avoid synchronized retries (thundering herd); seeded
        // GlobalRng keeps this reproducible in simulation.
        let jitter_factor: f64 = GlobalRng::random_range(0.8_f64..=1.2_f64);
        let jittered = delay.mul_f64(jitter_factor);
        let entry = self.entries.entry(key).or_insert(BackoffEntry {
            consecutive_failures: 0,
            last_failure: now,
            retry_after: now,
        });
        entry.last_failure = now;
        // Never shorten an already-longer backoff (e.g. an earlier escalating
        // failure on the same bucket).
        entry.retry_after = entry.retry_after.max(now + jittered);
        self.evict_if_needed();
    }

    /// Record a success for a key.
    ///
    /// Clears the backoff state for that key.
    pub fn record_success(&mut self, key: &K) {
        if self.entries.remove(key).is_some() {
            tracing::debug!("Backoff cleared for key");
        }
    }

    /// Clear any active retry window on success while halving the accumulated
    /// failure count (removing the entry once it reaches 0).
    ///
    /// Healthy requests proceed immediately (`remaining_backoff` returns
    /// `None`), while an intermittent-success client cannot reset a long
    /// failure streak back to the base delay on a single response.
    pub fn record_success_with_decay(&mut self, key: &K) {
        if let Some(entry) = self.entries.get_mut(key) {
            let decayed = entry.consecutive_failures / 2;
            if decayed == 0 {
                self.entries.remove(key);
                tracing::debug!("Backoff cleared for key");
            } else {
                entry.consecutive_failures = decayed;
                entry.retry_after = Instant::now();
                tracing::debug!(
                    remaining_failures = decayed,
                    "Backoff window cleared and failure count decayed on success"
                );
            }
        }
    }

    /// Get the consecutive failure count for a key.
    ///
    /// Returns 0 if the key has no recorded failures.
    pub fn failure_count(&self, key: &K) -> u32 {
        self.entries
            .get(key)
            .map(|e| e.consecutive_failures)
            .unwrap_or(0)
    }

    /// Conservative cleanup: removes entries that are **both** past their retry
    /// time **and** have been stale for longer than the max backoff duration.
    ///
    /// This two-condition policy retains recently-unblocked entries for a grace
    /// period (up to `max` duration after the last failure), which preserves the
    /// failure counter in case the same key fails again shortly after backoff
    /// expires. Use this when you want the accumulated failure count to persist
    /// across consecutive failure→backoff→retry cycles.
    ///
    /// See also [`remove_expired_entries`](Self::remove_expired_entries) for a
    /// more aggressive single-condition cleanup.
    pub fn cleanup_expired(&mut self) {
        let now = Instant::now();
        let max_stale = self.config.max();

        self.entries.retain(|_, entry| {
            let is_past_retry = now >= entry.retry_after;
            let is_stale = now.duration_since(entry.last_failure) > max_stale;
            !(is_past_retry && is_stale)
        });
    }

    /// Cleanup that measures staleness from the END of the retry window rather
    /// than from the last failure: an entry is removed only once `max` has
    /// passed since its `retry_after`.
    ///
    /// [`cleanup_expired`](Self::cleanup_expired) measures from `last_failure`,
    /// so a key whose delay has reached `max` (plus jitter) loses its failure
    /// history the moment the delay ends, and the next failure restarts from
    /// the first delay. This variant keeps the history for a whole `max` after
    /// the key may be retried, so a key that keeps failing keeps escalating.
    #[cfg(any(test, target_os = "linux"))] // its only caller is the Linux compile worker
    pub fn cleanup_after_retry_grace(&mut self) {
        let now = Instant::now();
        let grace = self.config.max();
        self.entries
            .retain(|_, entry| now <= entry.retry_after + grace);
    }

    /// Remove all tracked entries, resetting backoff state entirely.
    pub fn clear(&mut self) {
        self.entries.clear();
    }

    /// Get the number of tracked entries.
    #[allow(dead_code)]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Check if there are no tracked entries.
    #[allow(dead_code)]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Evict oldest entries if we exceed max_entries.
    fn evict_if_needed(&mut self) {
        while self.entries.len() > self.max_entries {
            let oldest = self
                .entries
                .iter()
                .min_by_key(|(_, entry)| entry.last_failure)
                .map(|(k, _)| k.clone());

            if let Some(key) = oldest {
                self.entries.remove(&key);
            } else {
                break;
            }
        }
    }

    /// Returns all keys currently in backoff (i.e., retry time has not elapsed).
    pub fn keys_in_backoff(&self) -> Vec<K> {
        let now = Instant::now();
        self.entries
            .iter()
            .filter(|(_, e)| now < e.retry_after)
            .map(|(k, _)| k.clone())
            .collect()
    }

    /// Aggressive cleanup: removes any entry whose retry window has passed,
    /// regardless of how recently the last failure was recorded.
    ///
    /// This resets the failure counter for removed keys; the next call to
    /// [`record_failure`](Self::record_failure) for those keys will restart
    /// from count=1. Use this when an expired backoff means the address
    /// should be treated as a fresh candidate (e.g., NAT failed-address cache).
    ///
    /// Contrast with [`cleanup_expired`](Self::cleanup_expired), which uses a
    /// two-condition policy that keeps recently-unblocked entries longer.
    ///
    /// Returns the number of entries removed.
    pub fn remove_expired_entries(&mut self) -> usize {
        let now = Instant::now();
        let before = self.entries.len();
        self.entries.retain(|_, e| now < e.retry_after);
        before - self.entries.len()
    }

    /// Get a reference to the backoff configuration.
    pub fn config(&self) -> &ExponentialBackoff {
        &self.config
    }

    /// Override the retry_after instant for a specific key (test-only).
    ///
    /// Used in tests to simulate time passage without actually sleeping.
    #[cfg(test)]
    pub fn set_retry_after(&mut self, key: &K, retry_after: Instant) {
        if let Some(entry) = self.entries.get_mut(key) {
            entry.retry_after = retry_after;
        }
    }
}

impl<K: Eq + Hash + Clone> Default for TrackedBackoff<K> {
    fn default() -> Self {
        Self::with_defaults()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_exponential_delay_zero_indexed() {
        let backoff = ExponentialBackoff::new(Duration::from_secs(1), Duration::from_secs(60));

        // 0-indexed: delay(n) = base * 2^n
        assert_eq!(backoff.delay(0), Duration::from_secs(1)); // 1 * 2^0 = 1
        assert_eq!(backoff.delay(1), Duration::from_secs(2)); // 1 * 2^1 = 2
        assert_eq!(backoff.delay(2), Duration::from_secs(4)); // 1 * 2^2 = 4
        assert_eq!(backoff.delay(3), Duration::from_secs(8)); // 1 * 2^3 = 8
        assert_eq!(backoff.delay(4), Duration::from_secs(16)); // 1 * 2^4 = 16
        assert_eq!(backoff.delay(5), Duration::from_secs(32)); // 1 * 2^5 = 32
        assert_eq!(backoff.delay(6), Duration::from_secs(60)); // capped at max
    }

    #[test]
    fn test_delay_for_failures_one_indexed() {
        let backoff = ExponentialBackoff::new(Duration::from_secs(1), Duration::from_secs(300));

        // 1-indexed: delay_for_failures(n) = base * 2^(n-1)
        assert_eq!(backoff.delay_for_failures(0), Duration::ZERO);
        assert_eq!(backoff.delay_for_failures(1), Duration::from_secs(1)); // 1 * 2^0 = 1
        assert_eq!(backoff.delay_for_failures(2), Duration::from_secs(2)); // 1 * 2^1 = 2
        assert_eq!(backoff.delay_for_failures(3), Duration::from_secs(4)); // 1 * 2^2 = 4
        assert_eq!(backoff.delay_for_failures(4), Duration::from_secs(8)); // 1 * 2^3 = 8
    }

    #[test]
    fn test_backoff_capped_at_max() {
        let backoff = ExponentialBackoff::new(Duration::from_secs(10), Duration::from_secs(60));

        // 10 * 2^6 = 640, but should be capped at 60
        assert_eq!(backoff.delay(6), Duration::from_secs(60));
        assert_eq!(backoff.delay(10), Duration::from_secs(60));
        assert_eq!(backoff.delay(100), Duration::from_secs(60));
    }

    #[test]
    fn test_tracked_backoff_not_in_backoff_initially() {
        let tracker: TrackedBackoff<String> = TrackedBackoff::with_defaults();
        assert!(!tracker.is_in_backoff(&"test".to_string()));
    }

    #[test]
    fn test_tracked_backoff_after_failure() {
        let mut tracker: TrackedBackoff<String> = TrackedBackoff::with_defaults();
        let key = "test".to_string();

        tracker.record_failure(key.clone());
        assert!(tracker.is_in_backoff(&key));
        assert_eq!(tracker.failure_count(&key), 1);
    }

    #[test]
    fn test_tracked_backoff_cleared_on_success() {
        let mut tracker: TrackedBackoff<String> = TrackedBackoff::with_defaults();
        let key = "test".to_string();

        tracker.record_failure(key.clone());
        assert!(tracker.is_in_backoff(&key));

        tracker.record_success(&key);
        assert!(!tracker.is_in_backoff(&key));
        assert_eq!(tracker.failure_count(&key), 0);
    }

    #[test]
    fn test_record_short_backoff_does_not_escalate() {
        // #4362: record_short_backoff applies a fixed delay without touching
        // the consecutive-failure counter, so repeated calls never escalate.
        let config = ExponentialBackoff::new(Duration::from_secs(30), Duration::from_secs(600));
        let mut tracker: TrackedBackoff<String> = TrackedBackoff::new(config, 100);
        let key = "test".to_string();

        for _ in 0..5 {
            tracker.record_short_backoff(key.clone(), Duration::from_secs(3));
        }
        assert_eq!(
            tracker.failure_count(&key),
            0,
            "short backoff must not increment the escalating failure count"
        );
        assert!(tracker.is_in_backoff(&key));
        // Remaining stays near the 3s short delay (±20% jitter ⇒ 2.4–3.6s),
        // nowhere near the 30s escalating base.
        let remaining = tracker.remaining_backoff(&key).expect("in backoff");
        assert!(
            remaining <= Duration::from_secs(5),
            "short backoff should stay near 3s, got {remaining:?}"
        );
    }

    #[test]
    fn test_record_short_backoff_never_shortens_longer() {
        // The `.max()` in record_short_backoff must never pull an existing,
        // longer retry_after earlier (#4362).
        let config = ExponentialBackoff::new(Duration::from_secs(30), Duration::from_secs(600));
        let mut tracker: TrackedBackoff<String> = TrackedBackoff::new(config, 100);
        let key = "test".to_string();

        // An escalating failure sets ~30s (±20% ⇒ 24–36s).
        tracker.record_failure(key.clone());
        let long = tracker.remaining_backoff(&key).expect("in backoff");
        assert!(
            long > Duration::from_secs(20),
            "expected ~30s, got {long:?}"
        );

        // A 3s short backoff must NOT shorten it.
        tracker.record_short_backoff(key.clone(), Duration::from_secs(3));
        let after = tracker.remaining_backoff(&key).expect("still in backoff");
        assert!(
            after > Duration::from_secs(10),
            "short backoff wrongly shortened {long:?} to {after:?}"
        );
    }

    #[test]
    fn test_tracked_backoff_consecutive_failures() {
        let config = ExponentialBackoff::new(Duration::from_secs(1), Duration::from_secs(300));
        let mut tracker: TrackedBackoff<String> = TrackedBackoff::new(config, 100);
        let key = "test".to_string();

        tracker.record_failure(key.clone());
        assert_eq!(tracker.failure_count(&key), 1);

        tracker.record_failure(key.clone());
        assert_eq!(tracker.failure_count(&key), 2);

        tracker.record_failure(key.clone());
        assert_eq!(tracker.failure_count(&key), 3);
    }

    #[test]
    fn test_tracked_backoff_eviction() {
        let config = ExponentialBackoff::new(Duration::from_secs(1), Duration::from_secs(300));
        let mut tracker: TrackedBackoff<u32> = TrackedBackoff::new(config, 5);

        // Add 10 entries
        for i in 0..10 {
            tracker.record_failure(i);
        }

        // Should have at most 5
        assert!(tracker.len() <= 5);
    }

    #[test]
    fn test_different_keys_tracked_separately() {
        let mut tracker: TrackedBackoff<String> = TrackedBackoff::with_defaults();

        tracker.record_failure("key1".to_string());

        assert!(tracker.is_in_backoff(&"key1".to_string()));
        assert!(!tracker.is_in_backoff(&"key2".to_string()));
    }

    #[test]
    fn cleanup_after_retry_grace_keeps_history_for_a_max_after_retry() {
        let max = Duration::from_secs(300);
        let config = ExponentialBackoff::new(Duration::from_secs(10), max);
        let mut tracker: TrackedBackoff<u32> = TrackedBackoff::new(config, 16);
        tracker.record_failure(1);
        tracker.record_failure(2);
        let now = Instant::now();
        // Key 1: retry window ended a minute ago. Key 2: ended over `max` ago.
        tracker.set_retry_after(&1, now - Duration::from_secs(60));
        tracker.set_retry_after(&2, now - max - Duration::from_secs(5));
        tracker.cleanup_after_retry_grace();
        assert_eq!(tracker.failure_count(&1), 1, "within the grace: kept");
        assert_eq!(tracker.failure_count(&2), 0, "past the grace: forgotten");
    }

    #[test]
    fn cleanup_expired_behaviour_is_unchanged() {
        // Stale is measured from the last failure, which is just now here, so a
        // key whose retry window has ended is still kept.
        let config = ExponentialBackoff::new(Duration::from_secs(10), Duration::from_secs(300));
        let mut tracker: TrackedBackoff<u32> = TrackedBackoff::new(config, 16);
        tracker.record_failure(1);
        tracker.set_retry_after(&1, Instant::now() - Duration::from_secs(1));
        tracker.cleanup_expired();
        assert_eq!(tracker.failure_count(&1), 1);
    }

    #[test]
    fn test_remaining_backoff() {
        let config = ExponentialBackoff::new(Duration::from_secs(10), Duration::from_secs(300));
        let mut tracker: TrackedBackoff<String> = TrackedBackoff::new(config, 100);
        let key = "test".to_string();

        // No backoff initially
        assert!(tracker.remaining_backoff(&key).is_none());

        // After failure, should have remaining backoff (with ±20% jitter).
        // Use set_retry_after to inject a deterministic value, avoiding
        // clock-dependent assertions.
        tracker.record_failure(key.clone());
        // Inject a known retry_after 10 seconds from now
        tracker.set_retry_after(&key, Instant::now() + Duration::from_secs(10));
        let remaining = tracker.remaining_backoff(&key);
        assert!(remaining.is_some());
        // Should be close to 10s; allow 1s for execution time
        assert!(remaining.unwrap() <= Duration::from_secs(10));
        assert!(remaining.unwrap() >= Duration::from_secs(9));
    }

    #[test]
    fn test_keys_in_backoff_stable_across_consecutive_calls() {
        // Core invariant: jitter is applied once at write time, so two consecutive
        // reads must always agree on which keys are blocked.
        let config = ExponentialBackoff::new(Duration::from_secs(300), Duration::from_secs(3600));
        let mut tracker: TrackedBackoff<u32> = TrackedBackoff::new(config, 64);

        tracker.record_failure(1u32);
        tracker.record_failure(2u32);

        let first = tracker.keys_in_backoff();
        let second = tracker.keys_in_backoff();

        let mut first_sorted = first.clone();
        first_sorted.sort();
        let mut second_sorted = second.clone();
        second_sorted.sort();

        assert_eq!(
            first_sorted, second_sorted,
            "keys_in_backoff must return identical results on consecutive calls"
        );
        assert!(first_sorted.contains(&1u32));
        assert!(first_sorted.contains(&2u32));
    }

    #[test]
    fn test_remove_expired_entries_count() {
        let config = ExponentialBackoff::new(Duration::from_secs(300), Duration::from_secs(3600));
        let mut tracker: TrackedBackoff<u32> = TrackedBackoff::new(config, 64);

        tracker.record_failure(1u32);
        tracker.record_failure(2u32);
        tracker.record_failure(3u32);

        // Force entries 1 and 2 to be expired
        tracker.set_retry_after(&1u32, Instant::now() - Duration::from_secs(1));
        tracker.set_retry_after(&2u32, Instant::now() - Duration::from_secs(1));
        // Entry 3 stays in the future

        let removed = tracker.remove_expired_entries();
        assert_eq!(removed, 2);
        assert_eq!(tracker.len(), 1);
        assert!(!tracker.is_in_backoff(&1u32));
        assert!(!tracker.is_in_backoff(&2u32));
        assert!(tracker.is_in_backoff(&3u32));
    }

    #[tokio::test(start_paused = true)]
    async fn test_record_success_with_decay_halves_and_removes() {
        let config = ExponentialBackoff::new(Duration::from_millis(100), Duration::from_secs(30));
        let mut tracker: TrackedBackoff<u32> = TrackedBackoff::new(config, 16);

        // No-op on unknown key.
        tracker.record_success_with_decay(&99);
        assert_eq!(tracker.len(), 0);
        assert_eq!(tracker.failure_count(&99), 0);

        // Build a streak of 6 failures.
        for _ in 0..6 {
            tracker.record_failure(1);
        }
        assert_eq!(tracker.failure_count(&1), 6);
        assert!(tracker.remaining_backoff(&1).is_some());

        // First success immediately clears active retry window while halving 6 -> 3.
        tracker.record_success_with_decay(&1);
        assert!(tracker.remaining_backoff(&1).is_none());
        assert_eq!(tracker.failure_count(&1), 3);
        assert_eq!(tracker.len(), 1);

        // Subsequent successes halve 3 -> 1 -> 0 (removed).
        tracker.record_success_with_decay(&1);
        assert_eq!(tracker.failure_count(&1), 1);
        assert_eq!(tracker.len(), 1);

        tracker.record_success_with_decay(&1);
        assert_eq!(tracker.failure_count(&1), 0);
        assert_eq!(tracker.len(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn test_cleanup_expired_retains_grace_then_evicts() {
        let config = ExponentialBackoff::new(Duration::from_millis(100), Duration::from_secs(5));
        let mut tracker: TrackedBackoff<u32> = TrackedBackoff::new(config, 16);

        tracker.record_failure(1);
        assert_eq!(tracker.len(), 1);

        // Past retry_after (~120ms) but within max_stale (5s): entry is retained
        // so consecutive failures still escalate if the next probe fails.
        tokio::time::advance(Duration::from_secs(1)).await;
        tracker.cleanup_expired();
        assert_eq!(tracker.len(), 1);
        assert_eq!(tracker.failure_count(&1), 1);

        // Past both retry_after and max_stale (5s): entry is evicted cleanly.
        tokio::time::advance(Duration::from_secs(5)).await;
        tracker.cleanup_expired();
        assert_eq!(tracker.len(), 0);
        assert_eq!(tracker.failure_count(&1), 0);
    }
}
