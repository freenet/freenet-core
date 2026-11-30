//! Persisted daily and monthly transfer totals for the local dashboard (#6375).
//!
//! Stores one entry per local calendar day (`YYYY-MM-DD`) in
//! `<data_dir>/transfer_totals.json`, pruned to the last 62 days so the file
//! stays under ~2 KB. Fed by the existing 1 Hz `bandwidth_history` sampler
//! using `saturating_sub` deltas on `TRANSPORT_METRICS` cumulative counters,
//! flushed atomically at most once every 60 seconds when dirty and once on
//! graceful node shutdown.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use chrono::{Datelike, Local, NaiveDate};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

/// Number of calendar days retained on disk (covers current + previous month).
const RETENTION_DAYS: i64 = 62;

/// Minimum interval between background disk flushes while running.
const FLUSH_INTERVAL: Duration = Duration::from_secs(60);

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
    pub today_uploaded: u64,
    pub today_downloaded: u64,
    pub month_uploaded: u64,
    pub month_downloaded: u64,
}

#[derive(Debug, Default)]
struct TransferTotalsInner {
    days: BTreeMap<NaiveDate, DayTotals>,
    last_sent: Option<u64>,
    last_received: Option<u64>,
    dirty: bool,
    path: Option<PathBuf>,
    last_flush_at: Option<Instant>,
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
                let up = if cumulative_sent >= prev_sent {
                    cumulative_sent - prev_sent
                } else {
                    0
                };
                let down = if cumulative_received >= prev_recv {
                    cumulative_received - prev_recv
                } else {
                    0
                };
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
        now: Instant,
        force: bool,
    ) -> Option<(PathBuf, PersistedTransferTotals)> {
        if !self.dirty {
            return None;
        }
        let path = self.path.clone()?;
        if !force
            && self
                .last_flush_at
                .is_some_and(|last| now.saturating_duration_since(last) < FLUSH_INTERVAL)
        {
            return None;
        }
        self.dirty = false;
        self.last_flush_at = Some(now);
        Some((path, self.serialize_snapshot()))
    }
}

fn write_atomic_json(path: &Path, payload: &PersistedTransferTotals) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_vec_pretty(payload)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    let seq = FLUSH_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_path = path.with_extension(format!("{}.{}.json.tmp", std::process::id(), seq));
    let mut file = File::create(&tmp_path)?;
    file.write_all(&json)?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&tmp_path, path)?;
    Ok(())
}

/// Process-wide transfer totals store, mirroring `BANDWIDTH_HISTORY`.
pub(crate) struct SharedTransferTotals {
    inner: Mutex<TransferTotalsInner>,
}

impl SharedTransferTotals {
    fn new() -> Self {
        Self {
            inner: Mutex::new(TransferTotalsInner::default()),
        }
    }

    /// Initialize persistence at `path`, load any existing daily records, and
    /// seed the counter baseline from current `TRANSPORT_METRICS`.
    pub(crate) fn init(&self, path: PathBuf, initial_sent: u64, initial_received: u64) {
        let today = Local::now().date_naive();
        let mut days = TransferTotalsInner::load_from_disk(&path);
        let cutoff = today - chrono::Duration::days(RETENTION_DAYS);
        days.retain(|&date, _| date >= cutoff);

        let mut inner = self.inner.lock();
        inner.days = days;
        inner.last_sent = Some(initial_sent);
        inner.last_received = Some(initial_received);
        inner.dirty = false;
        inner.path = Some(path);
        inner.last_flush_at = Some(Instant::now());
    }

    /// Record a 1 Hz cumulative counter reading and return an optional flush
    /// payload if the 60s persistence cadence is due.
    pub(crate) fn record_sample(&self, cumulative_sent: u64, cumulative_received: u64) {
        let today = Local::now().date_naive();
        let now = Instant::now();
        let flush = {
            let mut inner = self.inner.lock();
            inner.record_at(today, cumulative_sent, cumulative_received);
            inner.take_flush_payload(now, false)
        };
        if let Some((path, payload)) = flush {
            // Write on a blocking thread so the 1 Hz sampler never stalls on disk I/O.
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn_blocking(move || {
                    if let Err(e) = write_atomic_json(&path, &payload) {
                        tracing::warn!(
                            path = %path.display(),
                            error = %e,
                            "Failed to persist transfer_totals.json; will retry"
                        );
                        TRANSFER_TOTALS.mark_dirty();
                    }
                });
            } else if let Err(e) = write_atomic_json(&path, &payload) {
                tracing::warn!(
                    path = %path.display(),
                    error = %e,
                    "Failed to persist transfer_totals.json; will retry"
                );
                self.mark_dirty();
            }
        }
    }

    fn mark_dirty(&self) {
        self.inner.lock().dirty = true;
    }

    /// Force-flush any unsaved daily totals synchronously (called on graceful
    /// node shutdown).
    pub(crate) fn flush_now(&self) {
        let flush = {
            let mut inner = self.inner.lock();
            inner.take_flush_payload(Instant::now(), true)
        };
        if let Some((path, payload)) = flush
            && let Err(e) = write_atomic_json(&path, &payload)
        {
            tracing::warn!(
                path = %path.display(),
                error = %e,
                "Failed to flush transfer_totals.json on shutdown"
            );
            self.mark_dirty();
        }
    }

    /// Current today + this-month totals for the dashboard snapshot.
    pub(crate) fn snapshot(&self) -> TransferTotalsSnapshot {
        let today = Local::now().date_naive();
        self.inner.lock().snapshot_at(today)
    }
}

pub(crate) static TRANSFER_TOTALS: LazyLock<SharedTransferTotals> =
    LazyLock::new(SharedTransferTotals::new);

#[cfg(test)]
mod tests {
    use super::*;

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

    #[test]
    fn atomic_persistence_round_trips_and_recovers_from_corrupt_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("transfer_totals.json");

        let store = SharedTransferTotals::new();
        store.init(path.clone(), 100, 200);
        store.record_sample(1_100, 2_200);
        store.flush_now();

        let reloaded = SharedTransferTotals::new();
        reloaded.init(path.clone(), 0, 0);
        let snap = reloaded.snapshot();
        assert_eq!(snap.today_uploaded, 1_000);
        assert_eq!(snap.today_downloaded, 2_000);
        assert_eq!(snap.month_uploaded, 1_000);
        assert_eq!(snap.month_downloaded, 2_000);

        // Corrupt JSON gracefully starts fresh instead of panicking.
        std::fs::write(&path, "{not valid json").unwrap();
        let recovered = SharedTransferTotals::new();
        recovered.init(path, 0, 0);
        assert_eq!(recovered.snapshot(), TransferTotalsSnapshot::default());
    }
}
