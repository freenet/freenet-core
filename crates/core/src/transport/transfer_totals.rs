//! Persisted daily and monthly transfer totals for the local dashboard (#6375).
//!
//! Stores one entry per local calendar day (`YYYY-MM-DD`) in
//! `<data_dir>/transfer_totals.json`, pruned to the last 62 days so the file
//! stays under ~2 KB. Owned per node (`Arc<SharedTransferTotals>`), fed by the
//! 1 Hz `bandwidth_history` sampler reading `TRANSPORT_METRICS` under the
//! totals lock, and flushed atomically via `spawn_blocking` at most once every
//! 60 seconds when dirty and once on graceful node shutdown.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use chrono::{Datelike, Local, NaiveDate};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use super::TRANSPORT_METRICS;
use crate::simulation::{RealTime, TimeSource};

/// Number of calendar days retained on disk (covers current + previous month).
const RETENTION_DAYS: i64 = 62;

/// Minimum interval between background disk flushes while running.
const FLUSH_INTERVAL: Duration = Duration::from_secs(60);

/// Interval between retention-pruning passes when transfer counters are idle.
const PRUNE_INTERVAL: Duration = Duration::from_secs(3600);

const SCHEMA_VERSION: u32 = 1;

static FLUSH_TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Daily upload/download byte counts for a single calendar date.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct DayTotals {
    pub uploaded: u64,
    pub downloaded: u64,
}

/// Persisted on-disk representation (`transfer_totals.json`).
#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedTransferTotals {
    version: u32,
    days: BTreeMap<String, DayTotals>,
}

/// Dashboard-facing summary of today's and this month's transfer volume.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TransferTotalsSnapshot {
    /// Bytes uploaded during the current local calendar day.
    pub today_uploaded: u64,
    /// Bytes downloaded during the current local calendar day.
    pub today_downloaded: u64,
    /// Bytes uploaded during the current local calendar month.
    pub month_uploaded: u64,
    /// Bytes downloaded during the current local calendar month.
    pub month_downloaded: u64,
}

#[derive(Debug, Default)]
struct TransferTotalsInner {
    days: BTreeMap<NaiveDate, DayTotals>,
    last_sent: Option<u64>,
    last_received: Option<u64>,
    dirty: bool,
    path: Option<PathBuf>,
    last_flush_at: Option<Duration>,
    last_pruned_at: Option<Duration>,
}

impl TransferTotalsInner {
    fn load_from_disk(path: &Path) -> BTreeMap<NaiveDate, DayTotals> {
        let content = match std::fs::read_to_string(path) {
            Ok(c) => c,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return BTreeMap::new(),
            Err(e) => {
                tracing::warn!(path = %path.display(), error = %e, "Failed to read transfer_totals.json; starting fresh");
                return BTreeMap::new();
            }
        };
        let parsed: PersistedTransferTotals = match serde_json::from_str(&content) {
            Ok(p) => p,
            Err(e) => {
                tracing::warn!(path = %path.display(), error = %e, "Failed to parse transfer_totals.json; starting fresh");
                return BTreeMap::new();
            }
        };
        if parsed.version != SCHEMA_VERSION {
            tracing::warn!(
                path = %path.display(),
                version = parsed.version,
                "Unsupported transfer_totals.json schema version; starting fresh"
            );
            return BTreeMap::new();
        }
        let mut days = BTreeMap::new();
        for (date_str, totals) in parsed.days {
            if let Ok(date) = NaiveDate::parse_from_str(&date_str, "%Y-%m-%d") {
                days.insert(date, totals);
            }
        }
        days
    }

    fn prune(&mut self, today: NaiveDate) {
        let cutoff = today - chrono::Duration::days(RETENTION_DAYS);
        let before = self.days.len();
        self.days.retain(|&date, _| date >= cutoff);
        if self.days.len() != before {
            self.dirty = true;
        }
    }

    fn record_at(&mut self, today: NaiveDate, cumulative_sent: u64, cumulative_received: u64) {
        let (delta_up, delta_down) = match (self.last_sent, self.last_received) {
            (Some(prev_sent), Some(prev_recv)) => {
                let up = cumulative_sent.saturating_sub(prev_sent);
                let down = cumulative_received.saturating_sub(prev_recv);
                (up, down)
            }
            _ => (0, 0),
        };
        self.last_sent = Some(cumulative_sent);
        self.last_received = Some(cumulative_received);

        if delta_up > 0 || delta_down > 0 {
            let entry = self.days.entry(today).or_default();
            entry.uploaded = entry.uploaded.saturating_add(delta_up);
            entry.downloaded = entry.downloaded.saturating_add(delta_down);
            self.dirty = true;
        }
        self.prune(today);
    }

    fn snapshot_at(&self, today: NaiveDate) -> TransferTotalsSnapshot {
        let today_totals = self.days.get(&today).copied().unwrap_or_default();
        let mut month_uploaded: u64 = 0;
        let mut month_downloaded: u64 = 0;
        for (&date, totals) in &self.days {
            if date.year() == today.year() && date.month() == today.month() {
                month_uploaded = month_uploaded.saturating_add(totals.uploaded);
                month_downloaded = month_downloaded.saturating_add(totals.downloaded);
            }
        }
        TransferTotalsSnapshot {
            today_uploaded: today_totals.uploaded,
            today_downloaded: today_totals.downloaded,
            month_uploaded,
            month_downloaded,
        }
    }

    fn serialize_snapshot(&self) -> PersistedTransferTotals {
        let days = self
            .days
            .iter()
            .map(|(date, &totals)| (date.format("%Y-%m-%d").to_string(), totals))
            .collect();
        PersistedTransferTotals {
            version: SCHEMA_VERSION,
            days,
        }
    }

    fn take_flush_payload(
        &mut self,
        now: Duration,
        force: bool,
    ) -> Option<(PathBuf, PersistedTransferTotals)> {
        if !self.dirty {
            return None;
        }
        let path = self.path.clone()?;
        if !force
            && self
                .last_flush_at
                .is_some_and(|last| now.saturating_sub(last) < FLUSH_INTERVAL)
        {
            return None;
        }
        self.dirty = false;
        self.last_flush_at = Some(now);
        Some((path, self.serialize_snapshot()))
    }
}

fn write_atomic_json(path: &Path, payload: &PersistedTransferTotals) -> std::io::Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_vec_pretty(payload)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    let seq = FLUSH_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_path = path.with_extension(format!("{}.{}.json.tmp", std::process::id(), seq));
    let write_res = (|| -> std::io::Result<()> {
        let mut file = File::create(&tmp_path)?;
        file.write_all(&json)?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&tmp_path, path)?;
        Ok(())
    })();
    if write_res.is_err()
        && let Err(rm_err) = std::fs::remove_file(&tmp_path)
        && rm_err.kind() != std::io::ErrorKind::NotFound
    {
        tracing::debug!(path = %tmp_path.display(), error = %rm_err, "Failed to clean up temp transfer_totals file");
    }
    write_res
}

#[derive(Default)]
struct FlushSlot {
    /// Set once graceful shutdown starts so no new periodic flush can spawn
    /// after `flush_async` drains in-flight work.
    closed: bool,
    handle: Option<tokio::task::JoinHandle<()>>,
}

/// Per-node daily/monthly transfer totals store with serialized async disk persistence.
pub(crate) struct SharedTransferTotals<T: TimeSource = RealTime> {
    clock: T,
    inner: Mutex<TransferTotalsInner>,
    /// Serializes disk writes so an older periodic flush can never rename over
    /// a newer shutdown flush.
    io_lock: Arc<Mutex<()>>,
    /// Tracks the single in-flight background flush task and shutdown state so
    /// periodic flushes never overlap and none can spawn once shutdown begins.
    in_flight_flush: Mutex<FlushSlot>,
}

impl SharedTransferTotals<RealTime> {
    /// Load persisted daily totals from `path` on a blocking thread and seed
    /// the counter baseline from the supplied cumulative counters.
    ///
    /// Calendar day/month boundaries use local wall-clock time (`Local::now()`)
    /// because "Today" and "This month" are user-facing dashboard totals;
    /// flush-interval throttling uses `TimeSource` so tests drive it
    /// deterministically via `VirtualTime`.
    pub(crate) async fn load_async(
        path: PathBuf,
        initial_sent: u64,
        initial_received: u64,
    ) -> Arc<Self> {
        let load_path = path.clone();
        let days = match tokio::task::spawn_blocking(move || {
            let today = Local::now().date_naive();
            let mut days = TransferTotalsInner::load_from_disk(&load_path);
            let cutoff = today - chrono::Duration::days(RETENTION_DAYS);
            days.retain(|&date, _| date >= cutoff);
            days
        })
        .await
        {
            Ok(days) => days,
            Err(e) => {
                tracing::warn!(error = %e, "Transfer totals loader task failed; starting fresh");
                BTreeMap::new()
            }
        };

        let clock = RealTime::new();
        let now = clock.now();
        Arc::new(Self {
            clock,
            inner: Mutex::new(TransferTotalsInner {
                days,
                last_sent: Some(initial_sent),
                last_received: Some(initial_received),
                dirty: false,
                path: Some(path),
                last_flush_at: Some(now),
                last_pruned_at: Some(now),
            }),
            io_lock: Arc::new(Mutex::new(())),
            in_flight_flush: Mutex::new(FlushSlot::default()),
        })
    }
}

impl<T: TimeSource + Send + Sync + 'static> SharedTransferTotals<T> {
    #[cfg(test)]
    fn new_with_clock(
        path: Option<PathBuf>,
        clock: T,
        initial_sent: u64,
        initial_received: u64,
    ) -> Arc<Self> {
        let days = path
            .as_deref()
            .map(TransferTotalsInner::load_from_disk)
            .unwrap_or_default();
        let now = clock.now();
        Arc::new(Self {
            clock,
            inner: Mutex::new(TransferTotalsInner {
                days,
                last_sent: Some(initial_sent),
                last_received: Some(initial_received),
                dirty: false,
                path,
                last_flush_at: Some(now),
                last_pruned_at: Some(now),
            }),
            io_lock: Arc::new(Mutex::new(())),
            in_flight_flush: Mutex::new(FlushSlot::default()),
        })
    }

    /// Read cumulative counters from `TRANSPORT_METRICS` under the lock and
    /// schedule a non-overlapping `spawn_blocking` flush when due.
    pub(crate) fn record_sample_from_metrics(self: &Arc<Self>) {
        self.record_sample_with(|| {
            (
                TRANSPORT_METRICS.cumulative_bytes_sent(),
                TRANSPORT_METRICS.cumulative_bytes_received(),
            )
        });
    }

    fn record_sample_with(self: &Arc<Self>, read: impl Fn() -> (u64, u64)) {
        self.record_sample_with_date(read, || Local::now().date_naive());
    }

    fn record_sample_with_date(
        self: &Arc<Self>,
        read: impl Fn() -> (u64, u64),
        today_fn: impl FnOnce() -> NaiveDate,
    ) {
        // Fast path for an idle node: read counters under `inner` lock; if
        // counters have not changed, no disk flush is due, and retention
        // pruning ran within `PRUNE_INTERVAL`, return without calling
        // `Local::now()` or acquiring `in_flight_flush`.
        let now = self.clock.now();
        let (needs_record, needs_flush_check) = {
            let inner = self.inner.lock();
            let (sent, received) = read();
            let counters_changed =
                inner.last_sent != Some(sent) || inner.last_received != Some(received);
            let prune_due = inner
                .last_pruned_at
                .is_none_or(|t| now.saturating_sub(t) >= PRUNE_INTERVAL);
            let flush_due = inner.dirty
                && inner.path.is_some()
                && inner
                    .last_flush_at
                    .is_none_or(|last| now.saturating_sub(last) >= FLUSH_INTERVAL);
            (counters_changed || prune_due, flush_due)
        };
        if !needs_record && !needs_flush_check {
            return;
        }

        // Wall-clock local date for user-facing calendar day/month rollovers;
        // flush throttling below uses `self.clock` (`TimeSource`).
        let today = needs_record.then(today_fn);
        let mut slot = self.in_flight_flush.lock();
        if slot.closed {
            return;
        }
        if slot.handle.as_ref().is_some_and(|h| h.is_finished()) {
            slot.handle = None;
        }
        let flush = {
            let mut inner = self.inner.lock();
            if let Some(today) = today {
                // Re-read under `inner` lock so concurrent callers can never
                // record a stale counter reading after a newer one.
                let (sent, received) = read();
                inner.record_at(today, sent, received);
                inner.last_pruned_at = Some(now);
            }
            if slot.handle.is_some() {
                None
            } else {
                inner.take_flush_payload(now, false)
            }
        };

        // Hold `slot` across `spawn_blocking` (after releasing `inner`) so
        // `flush_async()` cannot miss a handle between `take_flush_payload`
        // and storing the `JoinHandle`.
        if let Some((path, payload)) = flush {
            let this = Arc::clone(self);
            let io_lock = Arc::clone(&self.io_lock);
            let handle = tokio::task::spawn_blocking(move || {
                let _io_guard = io_lock.lock();
                if let Err(e) = write_atomic_json(&path, &payload) {
                    tracing::warn!(
                        path = %path.display(),
                        error = %e,
                        "Failed to persist transfer_totals.json; will retry"
                    );
                    this.mark_dirty();
                }
            });
            slot.handle = Some(handle);
        }
    }

    fn mark_dirty(&self) {
        self.inner.lock().dirty = true;
    }

    /// Close periodic flushing, await any in-flight periodic flush, then
    /// force-flush any remaining dirty totals via `spawn_blocking` (called on
    /// graceful node shutdown).
    pub(crate) async fn flush_async(self: &Arc<Self>) {
        let pending = {
            let mut slot = self.in_flight_flush.lock();
            slot.closed = true;
            slot.handle.take()
        };
        if let Some(handle) = pending
            && let Err(join_err) = handle.await
        {
            tracing::warn!(error = %join_err, "In-flight transfer_totals flush task failed");
        }
        let flush = {
            let mut inner = self.inner.lock();
            inner.take_flush_payload(self.clock.now(), true)
        };
        if let Some((path, payload)) = flush {
            let this = Arc::clone(self);
            let io_lock = Arc::clone(&self.io_lock);
            if let Err(join_err) = tokio::task::spawn_blocking(move || {
                let _io_guard = io_lock.lock();
                if let Err(e) = write_atomic_json(&path, &payload) {
                    tracing::warn!(
                        path = %path.display(),
                        error = %e,
                        "Failed to flush transfer_totals.json on shutdown"
                    );
                    this.mark_dirty();
                }
            })
            .await
            {
                tracing::warn!(error = %join_err, "Shutdown transfer_totals flush task failed");
            }
        }
    }

    /// Current today + this-month totals for the dashboard snapshot.
    pub(crate) fn snapshot(&self) -> TransferTotalsSnapshot {
        let today = Local::now().date_naive();
        self.inner.lock().snapshot_at(today)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::simulation::VirtualTime;

    fn date(y: i32, m: u32, d: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(y, m, d).unwrap()
    }

    #[test]
    fn records_deltas_rolls_over_day_and_month_and_prunes_old_entries() {
        let mut state = TransferTotalsInner::default();
        let old = date(2026, 1, 1);
        let prev_month = date(2026, 3, 31);
        let day1 = date(2026, 4, 1);
        let day2 = date(2026, 4, 2);

        state.days.insert(
            old,
            DayTotals {
                uploaded: 999,
                downloaded: 999,
            },
        );
        // Baseline read sets starting counters without double-counting.
        state.record_at(prev_month, 1_000, 2_000);
        assert_eq!(
            state.snapshot_at(prev_month),
            TransferTotalsSnapshot::default()
        );

        // Traffic on March 31.
        state.record_at(prev_month, 1_500, 2_700);
        let snap_mar = state.snapshot_at(prev_month);
        assert_eq!(snap_mar.today_uploaded, 500);
        assert_eq!(snap_mar.today_downloaded, 700);
        assert_eq!(snap_mar.month_uploaded, 500);
        assert_eq!(snap_mar.month_downloaded, 700);
        // Old Jan 1 entry (>62 days before March 31) is pruned.
        assert!(!state.days.contains_key(&old));

        // Rollover into April 1: month resets to April totals only.
        state.record_at(day1, 2_500, 3_200);
        let snap_apr1 = state.snapshot_at(day1);
        assert_eq!(snap_apr1.today_uploaded, 1_000);
        assert_eq!(snap_apr1.today_downloaded, 500);
        assert_eq!(snap_apr1.month_uploaded, 1_000);
        assert_eq!(snap_apr1.month_downloaded, 500);

        // Next day in April: today resets, month accumulates April 1 + April 2.
        state.record_at(day2, 3_000, 3_600);
        let snap_apr2 = state.snapshot_at(day2);
        assert_eq!(snap_apr2.today_uploaded, 500);
        assert_eq!(snap_apr2.today_downloaded, 400);
        assert_eq!(snap_apr2.month_uploaded, 1_500);
        assert_eq!(snap_apr2.month_downloaded, 900);

        // Counter reset (decreasing reading) never underflows or inflates totals.
        state.record_at(day2, 100, 100);
        assert_eq!(state.snapshot_at(day2), snap_apr2);
    }

    #[tokio::test]
    async fn atomic_persistence_round_trips_throttles_flushes_and_recovers_from_corrupt_or_bad_version()
     {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("transfer_totals.json");

        let vt = VirtualTime::new();
        let store = SharedTransferTotals::new_with_clock(Some(path.clone()), vt.clone(), 100, 200);
        store.record_sample_with(|| (1_100, 2_200));

        // Before 60s elapsed, periodic flush is throttled so file does not exist yet.
        assert!(!path.exists(), "flush must be throttled before 60s");

        // Advance past FLUSH_INTERVAL (60s): next sample triggers periodic flush.
        vt.advance(FLUSH_INTERVAL + Duration::from_secs(1));
        store.record_sample_with(|| (1_600, 2_700));
        store.flush_async().await;
        assert!(path.exists(), "periodic/shutdown flush must persist file");

        let reloaded = SharedTransferTotals::load_async(path.clone(), 0, 0).await;
        let snap = reloaded.snapshot();
        assert_eq!(snap.today_uploaded, 1_500);
        assert_eq!(snap.today_downloaded, 2_500);
        assert_eq!(snap.month_uploaded, 1_500);
        assert_eq!(snap.month_downloaded, 2_500);

        // Unsupported schema version gracefully starts fresh.
        std::fs::write(&path, r#"{"version":99,"days":{}}"#).unwrap();
        let wrong_ver = SharedTransferTotals::load_async(path.clone(), 0, 0).await;
        assert_eq!(wrong_ver.snapshot(), TransferTotalsSnapshot::default());

        // Corrupt JSON gracefully starts fresh instead of panicking.
        std::fs::write(&path, "{not valid json").unwrap();
        let recovered = SharedTransferTotals::load_async(path, 0, 0).await;
        assert_eq!(recovered.snapshot(), TransferTotalsSnapshot::default());
    }

    #[tokio::test]
    async fn failed_flush_keeps_self_dirty_and_cleans_up_temp_file() {
        let dir = tempfile::tempdir().unwrap();
        // Pointing path at a subdirectory inside `dir` causes rename to fail
        // while keeping the temp file strictly scoped to this test's TempDir.
        let bad_path = dir.path().join("blocked");
        std::fs::create_dir(&bad_path).unwrap();
        let vt = VirtualTime::new();
        let store = SharedTransferTotals::new_with_clock(Some(bad_path), vt.clone(), 0, 0);
        store.record_sample_with(|| (500, 600));
        store.flush_async().await;

        assert!(
            store.inner.lock().dirty,
            "failed flush must re-mark this instance dirty for retry"
        );
        // Verify no leftover *.json.tmp files remain in `dir`.
        let tmp_count = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().ends_with(".json.tmp"))
            .count();
        assert_eq!(tmp_count, 0, "failed flush must not leak temp files");
    }

    #[tokio::test]
    async fn idle_samples_skip_local_date_lookup_until_change_or_prune_interval() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("transfer_totals.json");
        let vt = VirtualTime::new();
        let store = SharedTransferTotals::new_with_clock(Some(path.clone()), vt.clone(), 100, 200);

        // Seed an old entry that should only be pruned once PRUNE_INTERVAL passes.
        let old = date(2025, 1, 1);
        store.inner.lock().days.insert(
            old,
            DayTotals {
                uploaded: 10,
                downloaded: 20,
            },
        );

        let mut date_calls = 0usize;
        // Repeated idle ticks before PRUNE_INTERVAL must never invoke today_fn.
        for _ in 0..10 {
            vt.advance(Duration::from_secs(1));
            store.record_sample_with_date(
                || (100, 200),
                || {
                    date_calls += 1;
                    date(2026, 4, 1)
                },
            );
        }
        assert_eq!(
            date_calls, 0,
            "idle ticks within PRUNE_INTERVAL must skip wall-clock date lookup"
        );
        assert!(store.inner.lock().days.contains_key(&old));

        // Counter change triggers date lookup once and marks state dirty.
        store.record_sample_with_date(
            || (150, 200),
            || {
                date_calls += 1;
                date(2026, 4, 1)
            },
        );
        assert_eq!(date_calls, 1);
        assert!(!store.inner.lock().days.contains_key(&old));

        // Idle tick after FLUSH_INTERVAL flushes dirty state without a date lookup.
        vt.advance(FLUSH_INTERVAL + Duration::from_secs(1));
        store.record_sample_with_date(
            || (150, 200),
            || {
                date_calls += 1;
                date(2026, 4, 1)
            },
        );
        assert_eq!(
            date_calls, 1,
            "flushing previously dirtied totals on an idle tick must not call today_fn"
        );
        // Verify the periodic flush handle was actually scheduled by the idle tick
        // itself (do NOT rely on `flush_async()`, which force-flushes unconditionally).
        let periodic_handle = store
            .in_flight_flush
            .lock()
            .handle
            .take()
            .expect("idle tick past FLUSH_INTERVAL must schedule periodic flush");
        assert!(
            !store.inner.lock().dirty,
            "scheduled periodic flush must clear dirty flag"
        );
        periodic_handle.await.unwrap();
        assert!(
            path.exists(),
            "periodic flush scheduled on idle tick must persist transfer_totals.json"
        );
        store.flush_async().await;

        // Re-insert an expired date on a fresh store and advance past PRUNE_INTERVAL
        // with unchanged counters: pruning must still run once per PRUNE_INTERVAL
        // and then reset `last_pruned_at` so subsequent idle ticks skip date lookup.
        let vt2 = VirtualTime::new();
        let store2 = SharedTransferTotals::new_with_clock(None, vt2.clone(), 50, 50);
        store2.inner.lock().days.insert(
            old,
            DayTotals {
                uploaded: 1,
                downloaded: 1,
            },
        );
        let mut prune_date_calls = 0usize;
        vt2.advance(PRUNE_INTERVAL);
        store2.record_sample_with_date(
            || (50, 50),
            || {
                prune_date_calls += 1;
                date(2026, 4, 1)
            },
        );
        assert_eq!(prune_date_calls, 1);
        assert!(
            !store2.inner.lock().days.contains_key(&old),
            "expired days must be pruned once PRUNE_INTERVAL elapses even while idle"
        );
        vt2.advance(Duration::from_secs(1));
        store2.record_sample_with_date(
            || (50, 50),
            || {
                prune_date_calls += 1;
                date(2026, 4, 1)
            },
        );
        assert_eq!(
            prune_date_calls, 1,
            "idle tick immediately after pruning must not call today_fn again"
        );
    }
}
