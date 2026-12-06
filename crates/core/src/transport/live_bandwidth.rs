//! Live upload bandwidth cap controller (#6375).
//!
//! Coordinates atomic runtime updates across:
//! 1. Persistent `config.toml` (`total_bandwidth_limit`, patched atomically first
//!    so disk and live transport state stay consistent on I/O failure).
//! 2. `GlobalBandwidthManager` (lock-free `AtomicUsize` for per-connection UDP
//!    and QUIC pacing).
//! 3. `EgressCap` (lock-free `AtomicU64` node-wide egress bucket on the bound
//!    `DemuxSocket`, waking any sleeping admission waiters when disabling or
//!    raising the rate).

use std::path::PathBuf;
use std::sync::Arc;

use parking_lot::Mutex;

use super::egress_cap::{EgressCap, MIN_CAP_PER_CONNECTION, cap_below_floor};
use super::global_bandwidth::GlobalBandwidthManager;

/// Lowest allowed live upload cap (10 KB/s). Below this, control traffic
/// (keepalives, ACKs, handshakes) starves connections.
pub(crate) const MIN_LIVE_CAP_BYTES_PER_SEC: u64 = 10_000;

/// Highest allowed live upload cap (10 GB/s).
pub(crate) const MAX_LIVE_CAP_BYTES_PER_SEC: u64 = 10_000_000_000;

/// Snapshot of the node's live upload cap configuration for the dashboard and
/// HTTP API responses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LiveBandwidthState {
    /// Current upload cap in bytes/sec, or `None` when unlimited.
    pub upload_cap_bytes_per_sec: Option<u64>,
    /// Recommended minimum cap in bytes/sec for this node's `max_connections`
    /// (`MIN_CAP_PER_CONNECTION * max_connections`).
    pub recommended_min_bytes_per_sec: usize,
}

/// Errors returned when validating or persisting a live upload cap change.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum LiveBandwidthError {
    #[error("upload cap {requested} bytes/sec is out of allowed range ({min}..={max} bytes/sec)")]
    OutOfBounds { requested: u64, min: u64, max: u64 },
    #[error("failed to persist bandwidth setting to config.toml: {0}")]
    PersistFailed(String),
}

/// Callback notified when the live upload bandwidth cap changes.
pub(crate) type BandwidthLimitListener = Arc<dyn Fn(Option<u64>) + Send + Sync>;

/// Per-node controller for reading and updating the upload bandwidth cap live.
pub(crate) struct LiveBandwidthControl {
    global_bandwidth: Arc<GlobalBandwidthManager>,
    /// Lightweight lock guarding the attached `EgressCap` pointer and live
    /// rate synchronization. Never held across disk I/O or waiter wakeups in
    /// `set_limit`, so `attach_egress_cap` on an async startup task never
    /// blocks on `config.toml` fsync.
    egress_cap: Mutex<Option<Arc<EgressCap>>>,
    /// Optional listener notified with the normalized live upload cap
    /// (`Some(bytes_per_sec)` or `None` for unlimited) so `TopologyManager`
    /// and the unified hosting solver stay in sync with live cap changes (#6636).
    limit_listener: Mutex<Option<BandwidthLimitListener>>,
    config_path: Option<PathBuf>,
    max_connections: usize,
    min_per_connection: usize,
    /// Serializes `config.toml` writes and in-memory updates so concurrent
    /// requests cannot leave disk and transport out of sync.
    persist_lock: Mutex<()>,
}

impl LiveBandwidthControl {
    pub(crate) fn new(
        global_bandwidth: Arc<GlobalBandwidthManager>,
        config_path: Option<PathBuf>,
        max_connections: usize,
        min_per_connection: usize,
    ) -> Self {
        Self {
            global_bandwidth,
            egress_cap: Mutex::new(None),
            limit_listener: Mutex::new(None),
            config_path,
            max_connections,
            min_per_connection,
            persist_lock: Mutex::new(()),
        }
    }

    /// Attach a callback notified whenever the live upload bandwidth cap is
    /// updated, and immediately invoke it with the current effective limit so
    /// downstream controllers (`TopologyManager`, unified hosting solver)
    /// start in sync (#6636).
    ///
    /// Serializes under `persist_lock` against [`Self::set_limit`] so a
    /// concurrent cap update can never deliver callbacks out of order.
    pub(crate) fn attach_limit_listener(&self, listener: BandwidthLimitListener) {
        let _persist_guard = self.persist_lock.lock();
        let current = self
            .global_bandwidth
            .effective_total_limit()
            .map(|v| v as u64);
        *self.limit_listener.lock() = Some(Arc::clone(&listener));
        listener(current);
    }

    /// Attach the socket's shared `EgressCap` once the UDP listener binds,
    /// syncing its rate to the current `GlobalBandwidthManager` limit under
    /// `egress_cap`'s short lock so no concurrent update can be lost between
    /// bind and attach and startup never blocks on `config.toml` disk I/O.
    pub(crate) fn attach_egress_cap(&self, cap: Arc<EgressCap>) {
        let mut slot = self.egress_cap.lock();
        let current = self.global_bandwidth.total_limit() as u64;
        // Brand-new cap has zero waiters, so `set_rate` is lock-free / ns-scale.
        cap.set_rate(current);
        *slot = Some(cap);
    }

    /// Current live bandwidth state for dashboard rendering and API replies.
    pub(crate) fn snapshot(&self) -> LiveBandwidthState {
        LiveBandwidthState {
            upload_cap_bytes_per_sec: self
                .global_bandwidth
                .effective_total_limit()
                .map(|v| v as u64),
            recommended_min_bytes_per_sec: MIN_CAP_PER_CONNECTION
                .saturating_mul(self.max_connections),
        }
    }

    /// Validate, persist to `config.toml`, and apply a new upload cap live.
    ///
    /// `None` or `Some(0)` removes the cap (unlimited) and persists
    /// `total_bandwidth_limit = 0` so the unlimited choice survives restarts
    /// instead of falling back to the 1 MB/s peer default (#6045). Callers on
    /// async tasks should run this via `tokio::task::spawn_blocking` because
    /// persisting `config.toml` performs blocking fsync + rename I/O.
    pub(crate) fn set_limit(
        &self,
        requested: Option<u64>,
    ) -> Result<LiveBandwidthState, LiveBandwidthError> {
        let normalized = requested.filter(|&bytes| bytes > 0);
        if let Some(bytes) = normalized {
            let max_allowed = MAX_LIVE_CAP_BYTES_PER_SEC.min(usize::MAX as u64);
            if bytes < MIN_LIVE_CAP_BYTES_PER_SEC || bytes > max_allowed {
                return Err(LiveBandwidthError::OutOfBounds {
                    requested: bytes,
                    min: MIN_LIVE_CAP_BYTES_PER_SEC,
                    max: max_allowed,
                });
            }
        }

        let _persist_guard = self.persist_lock.lock();

        if let Some(path) = &self.config_path {
            crate::config::persist_total_bandwidth_limit(path, normalized)
                .map_err(|e| LiveBandwidthError::PersistFailed(e.to_string()))?;
        }

        let raw_u64 = normalized.unwrap_or(0);
        let raw_usize = raw_u64 as usize;
        // Clone the cap handle under the short lock, then drop the lock before
        // `cap.set_rate` (which may wake queued admission wakers).
        let cap = {
            let slot = self.egress_cap.lock();
            self.global_bandwidth.clear_per_connection_limit();
            self.global_bandwidth.set_total_limit(raw_usize);
            slot.clone()
        };
        if let Some(cap) = cap {
            cap.set_rate(raw_u64);
        }
        let listener = self.limit_listener.lock().clone();
        if let Some(listener) = listener {
            listener(normalized);
        }

        if raw_usize == 0 {
            tracing::info!("Live upload bandwidth cap disabled (unlimited)");
        } else {
            tracing::info!(
                total_bandwidth_limit = raw_usize,
                min_bandwidth_per_connection = self.min_per_connection.min(raw_usize),
                "Live upload bandwidth cap updated"
            );
            if let Some(floor) = cap_below_floor(raw_usize, self.max_connections) {
                tracing::warn!(
                    total_bandwidth_limit = raw_usize,
                    max_connections = self.max_connections,
                    recommended_minimum = floor,
                    "Live upload cap is low for max_connections; control traffic may use most of it"
                );
            }
        }

        Ok(self.snapshot())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::simulation::VirtualTime;

    #[test]
    fn set_limit_updates_manager_egress_cap_and_config_atomically() {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("config.toml");
        std::fs::write(
            &config_path,
            "mode = \"network\"\nmax_connections = 64\nbandwidth-limit = 500000\ntotal-bandwidth-limit = 999999\n",
        )
        .unwrap();

        let vt = VirtualTime::new();
        let gbm = Arc::new(GlobalBandwidthManager::new(0, Some(1_000_000)));
        let cap = Arc::new(EgressCap::new_live(0, vt));
        let ctrl = LiveBandwidthControl::new(gbm.clone(), Some(config_path.clone()), 64, 1_000_000);
        ctrl.attach_egress_cap(cap.clone());

        assert_eq!(ctrl.snapshot().upload_cap_bytes_per_sec, None);
        assert!(!cap.is_enabled());

        // Enable a 500 KB/s cap.
        let state = ctrl.set_limit(Some(500_000)).unwrap();
        assert_eq!(state.upload_cap_bytes_per_sec, Some(500_000));
        assert_eq!(gbm.total_limit(), 500_000);
        assert_eq!(gbm.min_per_connection(), 500_000);
        assert!(cap.is_enabled());
        assert_eq!(cap.rate_bytes_per_sec(), 500_000);

        let disk = std::fs::read_to_string(&config_path).unwrap();
        let parsed: toml::Table = toml::from_str(&disk).unwrap();
        assert_eq!(parsed["mode"].as_str(), Some("network"));
        assert_eq!(parsed["max_connections"].as_integer(), Some(64));
        assert_eq!(parsed["total_bandwidth_limit"].as_integer(), Some(500_000));
        assert!(!parsed.contains_key("total-bandwidth-limit"));
        assert!(!parsed.contains_key("bandwidth_limit"));
        assert!(!parsed.contains_key("bandwidth-limit"));
        assert!(gbm.is_per_connection_limit_cleared());

        // Disable cap (Some(0) normalizes to None).
        let state = ctrl.set_limit(Some(0)).unwrap();
        assert_eq!(state.upload_cap_bytes_per_sec, None);
        assert_eq!(gbm.total_limit(), 0);
        assert_eq!(gbm.effective_total_limit(), None);
        assert_eq!(gbm.min_per_connection(), 1_000_000);
        assert!(!cap.is_enabled());

        let disk = std::fs::read_to_string(&config_path).unwrap();
        let parsed: toml::Table = toml::from_str(&disk).unwrap();
        assert_eq!(parsed["total_bandwidth_limit"].as_integer(), Some(0));
        assert!(!parsed.contains_key("total-bandwidth-limit"));
        assert_eq!(parsed["max_connections"].as_integer(), Some(64));
    }

    #[test]
    fn set_limit_rejects_out_of_bounds_without_mutating() {
        let vt = VirtualTime::new();
        let gbm = Arc::new(GlobalBandwidthManager::new(1_000_000, Some(1_000_000)));
        let cap = Arc::new(EgressCap::new_live(1_000_000, vt));
        let ctrl = LiveBandwidthControl::new(gbm.clone(), None, 64, 1_000_000);
        ctrl.attach_egress_cap(cap.clone());

        assert!(matches!(
            ctrl.set_limit(Some(9_999)),
            Err(LiveBandwidthError::OutOfBounds { .. })
        ));
        assert!(matches!(
            ctrl.set_limit(Some(MAX_LIVE_CAP_BYTES_PER_SEC + 1)),
            Err(LiveBandwidthError::OutOfBounds { .. })
        ));
        assert_eq!(gbm.total_limit(), 1_000_000);
        assert_eq!(cap.rate_bytes_per_sec(), 1_000_000);
    }

    #[test]
    fn attach_egress_cap_syncs_limit_changed_before_attach() {
        let vt = VirtualTime::new();
        let gbm = Arc::new(GlobalBandwidthManager::new(0, Some(1_000_000)));
        let ctrl = LiveBandwidthControl::new(gbm.clone(), None, 64, 1_000_000);
        ctrl.set_limit(Some(250_000)).unwrap();

        let cap = Arc::new(EgressCap::new_live(0, vt));
        ctrl.attach_egress_cap(cap.clone());
        assert!(cap.is_enabled());
        assert_eq!(cap.rate_bytes_per_sec(), 250_000);
    }

    #[test]
    fn persist_failure_leaves_live_transport_state_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        // Point config_path at a directory so reading/renaming fails.
        let bad_path = dir.path().to_path_buf();
        let vt = VirtualTime::new();
        let gbm = Arc::new(GlobalBandwidthManager::new(1_000_000, Some(1_000_000)));
        let cap = Arc::new(EgressCap::new_live(1_000_000, vt));
        let ctrl = LiveBandwidthControl::new(gbm.clone(), Some(bad_path), 64, 1_000_000);
        ctrl.attach_egress_cap(cap.clone());

        assert!(matches!(
            ctrl.set_limit(Some(250_000)),
            Err(LiveBandwidthError::PersistFailed(_))
        ));
        assert_eq!(gbm.total_limit(), 1_000_000);
        assert_eq!(cap.rate_bytes_per_sec(), 1_000_000);
    }

    #[test]
    fn concurrent_set_limit_and_attach_keep_disk_and_live_state_in_sync() {
        use std::thread;

        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("config.toml");
        std::fs::write(&config_path, "mode = \"network\"\nmax_connections = 64\n").unwrap();

        let vt = VirtualTime::new();
        let gbm = Arc::new(GlobalBandwidthManager::new(0, Some(1_000_000)));
        let cap = Arc::new(EgressCap::new_live(0, vt));
        let ctrl = Arc::new(LiveBandwidthControl::new(
            Arc::clone(&gbm),
            Some(config_path.clone()),
            64,
            1_000_000,
        ));

        let mut threads = Vec::new();
        for tid in 0..4u64 {
            let ctrl = Arc::clone(&ctrl);
            threads.push(thread::spawn(move || {
                let seq = [
                    Some(250_000 + tid * 10_000),
                    Some(500_000 + tid * 10_000),
                    None,
                ];
                for i in 0..12 {
                    ctrl.set_limit(seq[i % seq.len()])
                        .expect("concurrent set_limit must succeed");
                }
            }));
        }
        // Race attach_egress_cap right alongside concurrent set_limit writes.
        {
            let ctrl = Arc::clone(&ctrl);
            let cap = Arc::clone(&cap);
            threads.push(thread::spawn(move || {
                ctrl.attach_egress_cap(cap);
            }));
        }

        for t in threads {
            t.join().expect("thread must not panic");
        }

        // Disk, GlobalBandwidthManager, and EgressCap must all agree on the
        // exact same final rate, and `total_bandwidth_limit` must be persisted
        // as an explicit integer (0 when unlimited, never omitted).
        let disk = std::fs::read_to_string(&config_path).unwrap();
        let parsed: toml::Table = toml::from_str(&disk).unwrap();
        let raw_disk = parsed
            .get("total_bandwidth_limit")
            .and_then(|v| v.as_integer())
            .expect("total_bandwidth_limit must be persisted as an integer");
        let disk_limit = (raw_disk > 0).then_some(raw_disk as u64);
        let live_limit = ctrl.snapshot().upload_cap_bytes_per_sec;
        assert_eq!(
            disk_limit, live_limit,
            "config.toml must match live snapshot"
        );
        assert_eq!(
            gbm.effective_total_limit().map(|v| v as u64),
            live_limit,
            "GlobalBandwidthManager must match live snapshot"
        );
        assert_eq!(
            cap.is_enabled().then_some(cap.rate_bytes_per_sec()),
            live_limit,
            "EgressCap must match live snapshot"
        );
    }

    #[test]
    fn attach_limit_listener_syncs_initial_cap_skips_failed_persist_and_serializes_concurrent_updates()
     {
        use std::sync::Mutex as StdMutex;
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("config.toml");
        std::fs::write(&config_path, "mode = \"network\"\nmax_connections = 64\n").unwrap();

        // 1. Pre-existing non-zero cap is delivered immediately on attach.
        let gbm = Arc::new(GlobalBandwidthManager::new(2_000_000, Some(1_000_000)));
        let ctrl = Arc::new(LiveBandwidthControl::new(
            gbm.clone(),
            Some(config_path.clone()),
            64,
            1_000_000,
        ));
        let seen = Arc::new(StdMutex::new(Vec::<Option<u64>>::new()));
        let seen_cb = Arc::clone(&seen);
        ctrl.attach_limit_listener(Arc::new(move |cap| {
            seen_cb.lock().unwrap().push(cap);
        }));
        assert_eq!(*seen.lock().unwrap(), vec![Some(2_000_000)]);

        // 2. Persist failure does NOT notify the listener.
        let bad_dir = dir.path().join("missing").join("config.toml");
        let ctrl_bad = LiveBandwidthControl::new(gbm.clone(), Some(bad_dir), 64, 1_000_000);
        let bad_seen = Arc::new(StdMutex::new(Vec::<Option<u64>>::new()));
        let bad_cb = Arc::clone(&bad_seen);
        ctrl_bad.attach_limit_listener(Arc::new(move |cap| {
            bad_cb.lock().unwrap().push(cap);
        }));
        bad_seen.lock().unwrap().clear();
        assert!(ctrl_bad.set_limit(Some(500_000)).is_err());
        assert!(bad_seen.lock().unwrap().is_empty());

        // 3. Concurrent `set_limit` + `attach_limit_listener` finish with the
        //    listener's last observed value matching the live snapshot.
        let final_seen = Arc::new(StdMutex::new(None::<Option<u64>>));
        let mut threads = Vec::new();
        for tid in 0..4 {
            let ctrl = Arc::clone(&ctrl);
            threads.push(std::thread::spawn(move || {
                let seq = if tid % 2 == 0 {
                    [Some(600_000), None, Some(900_000)]
                } else {
                    [None, Some(750_000), Some(1_200_000)]
                };
                for i in 0..9 {
                    ctrl.set_limit(seq[i % seq.len()]).expect("set_limit ok");
                }
            }));
        }
        {
            let ctrl = Arc::clone(&ctrl);
            let final_seen = Arc::clone(&final_seen);
            threads.push(std::thread::spawn(move || {
                ctrl.attach_limit_listener(Arc::new(move |cap| {
                    *final_seen.lock().unwrap() = Some(cap);
                }));
            }));
        }
        for t in threads {
            t.join().expect("thread ok");
        }
        let live_limit = ctrl.snapshot().upload_cap_bytes_per_sec;
        assert_eq!(
            *final_seen.lock().unwrap(),
            Some(live_limit),
            "listener's final observed cap must match the live snapshot"
        );
    }
}
