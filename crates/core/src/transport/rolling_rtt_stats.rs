//! Rolling per-peer RTT statistics for shadow telemetry.
//!
//! This module implements Phase 1 of the outer-loop rate controller RFC
//! (issue #4074): per-connection rolling RTT windows that an aggregator
//! reads once per second to compute cross-connection inflation.
//!
//! The structure tracks two sliding windows of RTT samples per peer:
//!
//! - `BASELINE_WINDOW` (5 min): the minimum RTT across this window is used
//!   as the "uncongested baseline" for that peer.
//! - `RECENT_WINDOW` (10 s): the median RTT across this window is the
//!   "current" RTT estimate, robust to a few outlier samples.
//!
//! `inflation = recent_median - baseline_min` is the per-peer signal. The
//! cross-peer median of these is the controller's contention signal, but
//! this module deliberately stops at exposing the per-peer numbers; no
//! decisions are taken here.
//!
//! Phase 1 is observation only; nothing in this file feeds back into the
//! congestion controller.

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use dashmap::DashMap;

use super::shadow_stats::{SHADOW_ROLLUP_WINDOW_SECS, WindowedStat};
use crate::simulation::TimeSource;

/// Baseline window for the rolling minimum RTT. The RFC uses 5 min as a
/// starting guess; the actual value should be revisited once Phase 1
/// telemetry shows how stable real paths are.
const BASELINE_WINDOW: Duration = Duration::from_secs(300);

/// Recent window for the rolling median RTT. Matches the RFC's "median
/// RTT over last 10 s" definition.
const RECENT_WINDOW: Duration = Duration::from_secs(10);

/// Hard upper bound on stored samples per peer. Memory cost is
/// `MAX_SAMPLES * 16 bytes` worst case (~512 KB at the cap). When this
/// cap is reached the oldest samples are dropped, so the effective
/// baseline window shrinks below `BASELINE_WINDOW` for busy peers:
/// at S samples/sec sustained, coverage is `min(BASELINE_WINDOW,
/// MAX_SAMPLES / S)` seconds. A peer pushing 100 RTT samples/sec
/// retains roughly the most recent 5-min window; a peer pushing
/// 1000 samples/sec only covers the last ~30 s.
///
/// Phase 1 accepts this graceful degradation: the snapshot still
/// returns a meaningful min/median, just over a shorter effective
/// window. A future iteration can add per-second binning to keep the
/// full baseline window at any sample rate (tracked in #4074).
const MAX_SAMPLES: usize = 32_768;

/// Snapshot of one peer's rolling RTT state. Cheap to copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RttSnapshot {
    /// Minimum RTT observed in the baseline window. `None` if the window
    /// has no samples yet.
    pub baseline_min: Option<Duration>,
    /// Median RTT in the recent window. `None` if the recent window has
    /// no samples.
    pub recent_median: Option<Duration>,
    /// Inflation = `recent_median - baseline_min`, saturating at zero.
    /// `None` if either input is `None`.
    pub inflation: Option<Duration>,
    /// Count of samples in the baseline window after pruning.
    pub baseline_samples: usize,
    /// Count of samples in the recent window.
    pub recent_samples: usize,
}

pub(crate) struct RollingRttStats<T: TimeSource> {
    time_source: T,
    inner: parking_lot::Mutex<Inner>,
}

struct Inner {
    /// (timestamp_nanos, rtt_nanos) in ascending timestamp order.
    /// Front is oldest.
    samples: VecDeque<(u64, u64)>,
}

impl<T: TimeSource> RollingRttStats<T> {
    pub(crate) fn new(time_source: T) -> Self {
        Self {
            time_source,
            inner: parking_lot::Mutex::new(Inner {
                samples: VecDeque::with_capacity(1024),
            }),
        }
    }

    /// Record one RTT sample using the embedded time source for the
    /// timestamp. Called from the ACK-processing site once per ACK that
    /// produced a non-retransmitted RTT measurement.
    pub(crate) fn record(&self, rtt: Duration) {
        let rtt_nanos = rtt.as_nanos().min(u64::MAX as u128) as u64;

        let mut inner = self.inner.lock();
        // Read time inside the lock so the per-deque ascending-order
        // invariant cannot be violated by two concurrent recorders
        // racing between `now_nanos()` and `push_back`. (Without this,
        // the front-pruning loop can stop early on an out-of-order
        // entry and leave genuinely stale samples in the deque.)
        let now_nanos = self.time_source.now_nanos();
        let cutoff = now_nanos.saturating_sub(BASELINE_WINDOW.as_nanos() as u64);
        inner.samples.push_back((now_nanos, rtt_nanos));

        // Drop samples older than the baseline window.
        while let Some(&(ts, _)) = inner.samples.front() {
            if ts < cutoff {
                inner.samples.pop_front();
            } else {
                break;
            }
        }
        // Enforce the hard memory cap.
        while inner.samples.len() > MAX_SAMPLES {
            inner.samples.pop_front();
        }
    }

    /// Take a snapshot of the rolling statistics. Returns `None` if the
    /// baseline window has no samples.
    ///
    /// This is the only read API. Both the cross-connection aggregator
    /// (1 Hz) and any debug introspection go through it. Acquires the
    /// mutex once and computes both window summaries in a single pass.
    pub(crate) fn snapshot(&self) -> Option<RttSnapshot> {
        let now_nanos = self.time_source.now_nanos();
        let baseline_cutoff = now_nanos.saturating_sub(BASELINE_WINDOW.as_nanos() as u64);
        let recent_cutoff = now_nanos.saturating_sub(RECENT_WINDOW.as_nanos() as u64);

        let inner = self.inner.lock();
        if inner.samples.is_empty() {
            return None;
        }

        let mut baseline_min: Option<u64> = None;
        let mut baseline_samples = 0usize;
        let mut recent: Vec<u64> = Vec::new();
        for &(ts, rtt) in inner.samples.iter() {
            if ts < baseline_cutoff {
                continue;
            }
            baseline_samples += 1;
            baseline_min = Some(match baseline_min {
                Some(m) => m.min(rtt),
                None => rtt,
            });
            if ts >= recent_cutoff {
                recent.push(rtt);
            }
        }
        if baseline_samples == 0 {
            return None;
        }

        let recent_samples = recent.len();
        let recent_median = if recent.is_empty() {
            None
        } else {
            recent.sort_unstable();
            // Upper-middle for even-length windows; matches the RFC's
            // "median RTT over last 10 s" wording and is robust to a
            // single low outlier.
            Some(Duration::from_nanos(recent[recent.len() / 2]))
        };

        let baseline_min_dur = baseline_min.map(Duration::from_nanos);
        let inflation = match (baseline_min_dur, recent_median) {
            (Some(b), Some(r)) => Some(r.saturating_sub(b)),
            _ => None,
        };

        Some(RttSnapshot {
            baseline_min: baseline_min_dur,
            recent_median,
            inflation,
            baseline_samples,
            recent_samples,
        })
    }

    /// Number of samples currently retained. Test-only; production reads
    /// go through `snapshot`.
    #[cfg(test)]
    pub(crate) fn stored_samples(&self) -> usize {
        self.inner.lock().samples.len()
    }
}

/// Type-erased view over a per-peer RTT stats source. Lets the global
/// registry hold `RollingRttStats<T>` for arbitrary `T: TimeSource`
/// without leaking the type parameter to the aggregator.
pub(crate) trait RttSnapshotProvider: Send + Sync {
    fn snapshot(&self) -> Option<RttSnapshot>;
}

impl<T: TimeSource> RttSnapshotProvider for RollingRttStats<T> {
    fn snapshot(&self) -> Option<RttSnapshot> {
        Self::snapshot(self)
    }
}

/// Map from peer address to its RTT stats source. Named so the pure
/// aggregation helpers below can be pointed at either the process-global
/// registry or, in tests, a caller-owned instance.
pub(crate) type RttRegistry = DashMap<SocketAddr, Arc<dyn RttSnapshotProvider>>;

/// Process-wide registry of per-peer rolling RTT stats. Populated by
/// `RollingRttStatsHandle::new` on connection establishment and pruned
/// when the handle drops. The cross-connection aggregator reads this
/// registry once per second; nothing in the controller path writes to
/// it.
pub(crate) static SHADOW_RTT_REGISTRY: LazyLock<RttRegistry> =
    LazyLock::new(crate::util::compact_dashmap);

/// RAII handle that owns a peer's `RollingRttStats` and registers it
/// with the global shadow registry for the lifetime of the connection.
///
/// On drop the entry is removed *only* if the registry still points at
/// this exact `Arc`, otherwise a newer connection to the same address
/// has already replaced our entry and we leave it alone.
pub(crate) struct RollingRttStatsHandle<T: TimeSource> {
    stats: Arc<RollingRttStats<T>>,
    erased: Arc<dyn RttSnapshotProvider>,
    gauge: Arc<ConnRttGauge>,
    remote_addr: SocketAddr,
}

impl<T: TimeSource> RollingRttStatsHandle<T> {
    pub(crate) fn new(remote_addr: SocketAddr, time_source: T) -> Self {
        let stats = Arc::new(RollingRttStats::new(time_source));
        let erased: Arc<dyn RttSnapshotProvider> = stats.clone();
        SHADOW_RTT_REGISTRY.insert(remote_addr, erased.clone());
        let gauge = Arc::new(ConnRttGauge::default());
        CONN_RTT_REGISTRY.insert(remote_addr, gauge.clone());
        Self {
            stats,
            erased,
            gauge,
            remote_addr,
        }
    }

    /// Record a data-ACK RTT sample (non-retransmitted packet).
    pub(crate) fn record(&self, rtt: Duration) {
        self.stats.record(rtt);
        self.gauge.record_min(rtt);
    }

    /// Publish the connection's current smoothed RTT (the sent-packet
    /// tracker's RFC 6298 SRTT) for the telemetry snapshot.
    pub(crate) fn publish_srtt(&self, srtt: Duration) {
        self.gauge.publish_ack_srtt(srtt);
    }

    /// Record a keep-alive ping/pong RTT sample.
    pub(crate) fn record_keepalive(&self, rtt: Duration) {
        self.gauge.record_keepalive(rtt);
    }

    /// The connection's smoothed RTT as published to its gauge (the
    /// data-ACK or keep-alive SRTT, whichever was updated last), or `None`
    /// before the first sample. Telemetry only.
    pub(crate) fn srtt(&self) -> Option<Duration> {
        self.gauge.read().0.map(Duration::from_micros)
    }

    /// This connection's per-connection RTT gauge (tests only).
    #[cfg(test)]
    pub(crate) fn gauge(&self) -> &ConnRttGauge {
        &self.gauge
    }
}

impl<T: TimeSource> Drop for RollingRttStatsHandle<T> {
    fn drop(&mut self) {
        SHADOW_RTT_REGISTRY.remove_if(&self.remote_addr, |_, current| {
            Arc::ptr_eq(current, &self.erased)
        });
        CONN_RTT_REGISTRY.remove_if(&self.remote_addr, |_, current| {
            Arc::ptr_eq(current, &self.gauge)
        });
    }
}

/// Per-connection RTT summary for the periodic `transport_snapshot`.
///
/// Holds one current value per connection so the snapshot can report a
/// distribution ACROSS connections (p50/p90/max) rather than a node-wide
/// average of samples, which a single chatty connection dominates.
/// Observation only: written with relaxed atomics from the recv loop, read
/// only by the telemetry snapshot, never by the data path. `0` means "no
/// sample yet" for every field.
#[derive(Debug, Default)]
pub(crate) struct ConnRttGauge {
    /// SRTT from the sent-packet tracker (data-ACK samples), microseconds.
    ack_srtt_us: std::sync::atomic::AtomicU64,
    /// SRTT smoothed from keep-alive ping/pong samples with the same RFC 6298
    /// alpha (1/8), microseconds. Used when there is no data-ACK SRTT.
    keepalive_srtt_us: std::sync::atomic::AtomicU64,
    /// Minimum over data-ACK and keep-alive samples, microseconds.
    min_rtt_us: std::sync::atomic::AtomicU64,
    /// Update sequence: each SRTT write takes the next value, and the source
    /// written last wins in [`Self::read`]. Without it a data-ACK SRTT from a
    /// burst long ago would outrank the fresh keep-alive SRTT of a connection
    /// that has since gone quiet.
    seq: std::sync::atomic::AtomicU64,
    ack_srtt_seq: std::sync::atomic::AtomicU64,
    keepalive_srtt_seq: std::sync::atomic::AtomicU64,
}

impl ConnRttGauge {
    fn to_us(rtt: Duration) -> u64 {
        // Clamp to >= 1us so a real sub-microsecond sample is not read back
        // as the "no sample" 0.
        (rtt.as_micros().min(u64::MAX as u128) as u64).max(1)
    }

    fn record_min(&self, rtt: Duration) {
        use std::sync::atomic::Ordering;
        let us = Self::to_us(rtt);
        // 0 = unset, so fetch_min alone would never move off it.
        self.min_rtt_us
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                (cur == 0 || us < cur).then_some(us)
            })
            .ok();
    }

    fn next_seq(&self) -> u64 {
        self.seq.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1
    }

    fn publish_ack_srtt(&self, srtt: Duration) {
        use std::sync::atomic::Ordering;
        self.ack_srtt_us.store(Self::to_us(srtt), Ordering::Relaxed);
        self.ack_srtt_seq.store(self.next_seq(), Ordering::Relaxed);
    }

    fn record_keepalive(&self, rtt: Duration) {
        use std::sync::atomic::Ordering;
        self.record_min(rtt);
        let us = Self::to_us(rtt);
        // Single writer (the connection's recv loop), so load+store is fine.
        let cur = self.keepalive_srtt_us.load(Ordering::Relaxed);
        let next = if cur == 0 {
            us
        } else {
            // SRTT = 7/8 SRTT + 1/8 R (RFC 6298 alpha)
            (cur.saturating_mul(7).saturating_add(us) / 8).max(1)
        };
        self.keepalive_srtt_us.store(next, Ordering::Relaxed);
        self.keepalive_srtt_seq
            .store(self.next_seq(), Ordering::Relaxed);
    }

    /// `(srtt_us, min_rtt_us)`, each `None` until sampled. The SRTT is from
    /// whichever source (data ACKs or keep-alives) was updated most recently.
    pub(crate) fn read(&self) -> (Option<u64>, Option<u64>) {
        use std::sync::atomic::Ordering;
        let nz = |v: u64| (v != 0).then_some(v);
        let ack = nz(self.ack_srtt_us.load(Ordering::Relaxed));
        let keepalive = nz(self.keepalive_srtt_us.load(Ordering::Relaxed));
        let srtt = match (ack, keepalive) {
            (Some(a), Some(k)) => {
                if self.ack_srtt_seq.load(Ordering::Relaxed)
                    >= self.keepalive_srtt_seq.load(Ordering::Relaxed)
                {
                    Some(a)
                } else {
                    Some(k)
                }
            }
            (a, k) => a.or(k),
        };
        (srtt, nz(self.min_rtt_us.load(Ordering::Relaxed)))
    }
}

/// Process-wide registry of live connections' [`ConnRttGauge`]s, maintained
/// by `RollingRttStatsHandle` exactly like [`SHADOW_RTT_REGISTRY`]. Read only
/// by the telemetry snapshot.
pub(crate) static CONN_RTT_REGISTRY: LazyLock<DashMap<SocketAddr, Arc<ConnRttGauge>>> =
    LazyLock::new(crate::util::compact_dashmap);

/// Per-connection RTT distribution across every live connection. Allocates
/// two small vectors; called once per telemetry snapshot / dashboard read.
pub(crate) fn live_connection_rtt_distribution() -> super::metrics::ConnRttDistribution {
    let mut srtt = Vec::with_capacity(CONN_RTT_REGISTRY.len());
    let mut min_rtt = Vec::with_capacity(CONN_RTT_REGISTRY.len());
    for entry in CONN_RTT_REGISTRY.iter() {
        let (s, m) = entry.value().read();
        srtt.extend(s);
        min_rtt.extend(m);
    }
    super::metrics::ConnRttDistribution::from_samples(srtt, min_rtt)
}

/// Snapshot every live per-peer entry of `registry`. Skips peers whose
/// baseline window is still empty.
///
/// Takes the registry as a parameter so the aggregation logic can be
/// exercised against a caller-owned instance. Tests MUST use this form
/// rather than aggregating over the process-global registry: any test
/// that builds a `RemoteConnection` registers a peer there, so an
/// aggregate computed over the global map depends on which other tests
/// happen to be in flight. See `cross_connection_median_inflation`.
fn snapshot_registry(registry: &RttRegistry) -> Vec<(SocketAddr, RttSnapshot)> {
    registry
        .iter()
        .filter_map(|kv| kv.value().snapshot().map(|s| (*kv.key(), s)))
        .collect()
}

/// Snapshot every live per-peer entry of the process-global registry.
/// Skips peers whose baseline window is still empty.
pub(crate) fn registry_snapshot() -> Vec<(SocketAddr, RttSnapshot)> {
    snapshot_registry(&SHADOW_RTT_REGISTRY)
}

/// Cross-connection median RTT inflation across all live peers with a
/// `recent_median` (i.e. peers that have sent recent traffic). Returns
/// `None` if no peer has a defined inflation, which is the case at cold
/// start or on a fully idle node.
///
/// The median (not mean) is used so a single peer with a routing event
/// or a genuinely contended path cannot push the signal on its own,
/// guarding the RFC's "self-fulfilling re-route" trap. **Caveat:** at
/// small N (`recent.len() <= 2`) the upper-middle pick collapses to
/// "the worse of the two" and the robustness claim no longer holds.
/// Any future controller built on this must require `recent.len() >= 3`
/// before treating the result as a contention signal. Phase 1 only
/// logs the value, so the small-N case is documentation, not a bug.
#[cfg(test)]
pub(crate) fn cross_connection_median_inflation() -> Option<Duration> {
    median_inflation_in(&SHADOW_RTT_REGISTRY)
}

/// Cross-peer median inflation over `registry`. Peers with no defined
/// inflation (no recent samples, so no `recent_median`) are skipped
/// entirely rather than counted as zero.
///
/// Parameterised over the registry so tests can assert an exact median
/// against an instance they own. **Do not write a test that asserts a
/// value returned by aggregating over `SHADOW_RTT_REGISTRY`.** That map
/// is process-global and every `RemoteConnection` registers into it
/// (including the fixtures in `peer_connection.rs` and
/// `connection_handler.rs`, whose steady RTTs yield `Some(ZERO)`), so
/// the input set depends on which other tests are running concurrently.
///
/// An inequality is NOT a safe way to tolerate that cross-talk here,
/// which is the trap this signature exists to remove: **a median is not
/// monotone under added zeros.** One 70 ms peer plus two zero-inflation
/// peers sorts to `[0, 0, 70ms]`, and the upper-middle pick at index
/// `len / 2` = 1 is `0` — so `median > ZERO` fails. (A max would have
/// been monotone and safe; a median is not.) The only claims that
/// survive cross-talk on the global map are monotone ones such as
/// `is_some()`.
#[cfg(test)]
fn median_inflation_in(registry: &RttRegistry) -> Option<Duration> {
    let snap = snapshot_registry(registry);
    median_inflation_from_snapshot(&snap)
}

/// Compute the cross-peer median inflation from an already-captured registry
/// snapshot, avoiding a second lock/allocation pass over `SHADOW_RTT_REGISTRY`.
fn median_inflation_from_snapshot(snap: &[(SocketAddr, RttSnapshot)]) -> Option<Duration> {
    let mut inflations: Vec<u64> = snap
        .iter()
        .filter_map(|(_, s)| s.inflation.map(|d| d.as_nanos() as u64))
        .collect();
    if inflations.is_empty() {
        return None;
    }
    inflations.sort_unstable();
    Some(Duration::from_nanos(inflations[inflations.len() / 2]))
}

/// Period at which the aggregator wakes up to log a snapshot of the
/// cross-connection signal. The RFC controller would consult the same
/// signal at this cadence; Phase 1 just emits it as telemetry.
#[cfg(test)]
const AGGREGATOR_INTERVAL: Duration = Duration::from_secs(1);

/// Stateful 1 Hz cross-connection RTT rollup driver.
///
/// Driven by the coalesced 1 Hz `telemetry_and_bandwidth_sampler` task in
/// `p2p_impl.rs` so the node does not wake a separate timer task per telemetry
/// stream.
#[derive(Default)]
pub(crate) struct RttAggregator {
    window: RttWindow,
}

impl RttAggregator {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Advance one 1 Hz tick, emitting and resetting the rollup window every
    /// [`SHADOW_ROLLUP_WINDOW_SECS`] ticks.
    pub(crate) fn tick(&mut self, local_peer_id: &crate::tracing::telemetry::TelemetryPeerId) {
        // Sample the cross-connection signal at 1 Hz (also emits the
        // local-only per-peer TRACE mirror), but only push a sample when
        // the node actually has peers, preserving the original
        // "no peers -> no signal" semantic across the rollup window.
        if let Some(sample) = sample_aggregate() {
            self.window.record(sample);
        }
        self.window.ticks += 1;
        if self.window.ticks >= SHADOW_ROLLUP_WINDOW_SECS {
            emit_aggregate_rollup(&local_peer_id.get(), &self.window);
            self.window = RttWindow::default();
        }
    }
}

/// Spawn the cross-connection aggregator task in isolation for unit tests.
/// Production nodes drive [`RttAggregator`] from the coalesced 1 Hz sampler in
/// `node/p2p_impl.rs`.
#[cfg(test)]
pub(crate) fn spawn_aggregator(
    local_peer_id: crate::tracing::telemetry::TelemetryPeerId,
    monitor: &crate::node::background_task_monitor::BackgroundTaskMonitor,
) {
    let handle = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(AGGREGATOR_INTERVAL);
        // The first tick fires immediately; skip it so the first
        // emission is one period in, when there is at least one
        // sample to report.
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await;
        let mut aggregator = RttAggregator::new();
        loop {
            ticker.tick().await;
            aggregator.tick(&local_peer_id);
        }
    });
    monitor.register("shadow_rtt_aggregator", handle);
}

/// One 1 Hz sample of the cross-connection RTT aggregate.
struct RttSample {
    active_peers: u64,
    peers_with_recent: u64,
    median_inflation_us: Option<u64>,
}

/// Windowed rollup accumulator for the `shadow_rtt_aggregate` stream.
#[derive(Default)]
struct RttWindow {
    /// Total 1 Hz ticks elapsed in this window (including no-peer ticks),
    /// used only to decide when the [`SHADOW_ROLLUP_WINDOW_SECS`] window closes.
    ticks: u32,
    /// Ticks that actually contributed a sample (node had ≥1 peer).
    samples: u32,
    active_peers: WindowedStat,
    peers_with_recent: WindowedStat,
    median_inflation_us: WindowedStat,
}

impl RttWindow {
    fn record(&mut self, sample: RttSample) {
        self.samples += 1;
        self.active_peers.record(sample.active_peers);
        self.peers_with_recent.record(sample.peers_with_recent);
        self.median_inflation_us
            .record_opt(sample.median_inflation_us);
    }
}

/// Take one 1 Hz sample of the cross-connection RTT signal, emitting the
/// local-only per-peer TRACE mirror as a side effect. Returns `None` when the
/// node has no peers (nothing to report), preserving the original semantic
/// that an isolated node emits no `shadow_rtt_aggregate` telemetry.
fn sample_aggregate() -> Option<RttSample> {
    let snap = registry_snapshot();
    let active_peers = snap.len();
    if active_peers == 0 {
        return None;
    }
    let peers_with_recent = snap
        .iter()
        .filter(|(_, s)| s.recent_median.is_some())
        .count();
    let median_inflation_us = median_inflation_from_snapshot(&snap).map(|d| d.as_micros() as u64);
    // Per-peer detail at trace so dashboards can reconstruct the full
    // picture without paying for it in every release log.
    for (addr, s) in &snap {
        tracing::trace!(
            target: "freenet::transport::shadow_rtt",
            peer = %addr,
            baseline_min_us = s.baseline_min.map(|d| d.as_micros() as u64),
            recent_median_us = s.recent_median.map(|d| d.as_micros() as u64),
            inflation_us = s.inflation.map(|d| d.as_micros() as u64),
            baseline_samples = s.baseline_samples,
            recent_samples = s.recent_samples,
            "shadow_rtt_per_peer"
        );
    }
    Some(RttSample {
        active_peers: active_peers as u64,
        peers_with_recent: peers_with_recent as u64,
        median_inflation_us,
    })
}

/// Emit one `shadow_rtt_aggregate` rollup covering the closed window. Skips
/// emission entirely when the node had no peers for the whole window (no
/// samples), mirroring the original per-tick short-circuit.
///
/// `median_inflation_us` keeps the window mean under its original name (the
/// value existing consumers read); `*_p50` (median of the per-second medians)
/// and `*_max` (worst-second inflation) are the additive distribution fields
/// the #4074 floor analysis consumes. `active_peers` / `peers_with_recent`
/// carry the window mean.
///
/// The local `tracing::debug!` mirror stays at DEBUG on purpose: at INFO it was
/// the third-largest contributor to the #4251 / #4272 log-volume regression
/// (~3,600 lines/hour per node), and `release_max_level_info` compiles DEBUG
/// out of release builds entirely. The OTLP path below
/// (`send_standalone_event_with_peer_id`) is independent of the tracing
/// level, so the central-collector feed survives regardless; `local_peer_id`
/// rides as an OTLP attribute so the collector can disaggregate per node.
fn emit_aggregate_rollup(local_peer_id: &str, window: &RttWindow) {
    if window.samples == 0 {
        return;
    }
    let payload = aggregate_rollup_json(window);
    // Record the Option<u64> means directly (NOT via `?`): tracing's
    // `Value for Option<T>` renders `Some(6)` as the bare number `6` and omits
    // the field for `None`, matching the OTLP path's number-or-null. The `?`
    // Debug sigil would instead emit the literal `Some(6)`, which breaks
    // structured local-log parsers.
    tracing::debug!(
        target: "freenet::transport::shadow_rtt",
        active_peers = window.active_peers.mean(),
        peers_with_recent = window.peers_with_recent.mean(),
        median_inflation_us = window.median_inflation_us.mean(),
        window_secs = SHADOW_ROLLUP_WINDOW_SECS,
        "shadow_rtt_aggregate"
    );
    // Mirror the aggregate to the central OTLP collector tagged with
    // the local peer id so the collector can disaggregate per node.
    // The tracing event above lands only in per-node file logs; this
    // call surfaces the same numbers in the freenet telemetry
    // dashboard so the 2-4 week observation horizon is queryable
    // without manual log scraping.
    crate::tracing::telemetry::send_standalone_event_with_peer_id(
        "shadow_rtt_aggregate",
        local_peer_id,
        payload,
    );
}

/// Build the `shadow_rtt_aggregate` rollup JSON. Pure so the schema (compat
/// field = window mean, additive `*_p50` / `*_max` distribution fields) is
/// unit-testable without the telemetry sender.
///
/// Design note (#4314): the per-tick `median_inflation_us` samples are
/// intentionally rolled up here into the window mean / p50 / max — the central
/// collector receives one summary per window, not the raw 1 Hz series. The
/// stubbed #4314 controller-replay would want the per-tick RTT series, but it
/// is deferred, and when it lands it will use its own dedicated opt-in per-tick
/// capture path rather than reviving the raw stream through this central
/// rollup. Do NOT re-expand this into a per-tick emitter to serve #4314.
fn aggregate_rollup_json(window: &RttWindow) -> serde_json::Value {
    serde_json::json!({
        "active_peers": window.active_peers.mean(),
        "peers_with_recent": window.peers_with_recent.mean(),
        "median_inflation_us": window.median_inflation_us.mean(),
        "median_inflation_us_p50": window.median_inflation_us.p50(),
        "median_inflation_us_max": window.median_inflation_us.max(),
        "window_secs": SHADOW_ROLLUP_WINDOW_SECS,
        "samples": window.samples,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::simulation::VirtualTime;

    fn dur_ms(ms: u64) -> Duration {
        Duration::from_millis(ms)
    }

    fn new_stats() -> (VirtualTime, RollingRttStats<VirtualTime>) {
        let ts = VirtualTime::new();
        let stats = RollingRttStats::new(ts.clone());
        (ts, stats)
    }

    #[test]
    fn empty_snapshot_is_none() {
        let (_ts, stats) = new_stats();
        assert!(stats.snapshot().is_none());
    }

    #[test]
    fn baseline_min_tracks_minimum() {
        let (ts, stats) = new_stats();
        for ms in [50u64, 80, 40, 60, 100] {
            stats.record(dur_ms(ms));
            ts.advance(Duration::from_millis(100));
        }
        let snap = stats.snapshot().expect("snapshot");
        assert_eq!(snap.baseline_min, Some(dur_ms(40)));
    }

    #[test]
    fn samples_older_than_baseline_window_are_dropped() {
        let (ts, stats) = new_stats();
        // Old sample with a very low RTT, should be evicted before we
        // measure baseline.
        stats.record(dur_ms(10));
        // Advance past the baseline window.
        ts.advance(BASELINE_WINDOW + Duration::from_secs(1));
        // Fresh samples after the window.
        for ms in [80u64, 90, 100] {
            stats.record(dur_ms(ms));
            ts.advance(Duration::from_millis(100));
        }
        let snap = stats.snapshot().expect("snapshot");
        assert_eq!(
            snap.baseline_min,
            Some(dur_ms(80)),
            "the 10 ms outlier should have aged out"
        );
        assert_eq!(snap.baseline_samples, 3);
    }

    #[test]
    fn recent_median_uses_only_last_ten_seconds() {
        let (ts, stats) = new_stats();
        // Old samples (well outside the 10s recent window).
        for ms in [40u64, 45, 50] {
            stats.record(dur_ms(ms));
            ts.advance(Duration::from_millis(100));
        }
        ts.advance(Duration::from_secs(60));
        // Recent burst.
        for ms in [120u64, 130, 140] {
            stats.record(dur_ms(ms));
            ts.advance(Duration::from_millis(100));
        }
        let snap = stats.snapshot().expect("snapshot");
        assert_eq!(snap.recent_median, Some(dur_ms(130)));
        assert_eq!(snap.recent_samples, 3);
        // Baseline window still sees the old low samples.
        assert_eq!(snap.baseline_min, Some(dur_ms(40)));
    }

    #[test]
    fn inflation_is_recent_minus_baseline() {
        let (ts, stats) = new_stats();
        // Establish a clean baseline.
        for _ in 0..5 {
            stats.record(dur_ms(50));
            ts.advance(Duration::from_millis(200));
        }
        // 30s later, inflate.
        ts.advance(Duration::from_secs(30));
        for _ in 0..5 {
            stats.record(dur_ms(150));
            ts.advance(Duration::from_millis(200));
        }
        let snap = stats.snapshot().expect("snapshot");
        assert_eq!(snap.baseline_min, Some(dur_ms(50)));
        assert_eq!(snap.recent_median, Some(dur_ms(150)));
        assert_eq!(snap.inflation, Some(dur_ms(100)));
    }

    #[test]
    fn inflation_saturates_at_zero_when_recent_below_baseline() {
        // After a baseline window of bad RTTs the path improves; recent
        // is *better* than baseline. inflation must not go negative
        // (Duration cannot represent negatives), saturating_sub gives 0.
        let (ts, stats) = new_stats();
        for _ in 0..5 {
            stats.record(dur_ms(200));
            ts.advance(Duration::from_millis(200));
        }
        ts.advance(Duration::from_secs(30));
        for _ in 0..5 {
            stats.record(dur_ms(50));
            ts.advance(Duration::from_millis(200));
        }
        let snap = stats.snapshot().expect("snapshot");
        assert_eq!(snap.inflation, Some(Duration::ZERO));
    }

    #[test]
    fn recent_window_can_be_empty_while_baseline_has_samples() {
        let (ts, stats) = new_stats();
        for ms in [40u64, 45, 50] {
            stats.record(dur_ms(ms));
            ts.advance(Duration::from_millis(100));
        }
        // Push past the 10s recent window but stay within baseline.
        ts.advance(Duration::from_secs(60));
        let snap = stats.snapshot().expect("snapshot");
        assert_eq!(snap.recent_median, None);
        assert!(snap.baseline_min.is_some());
        assert_eq!(snap.inflation, None);
    }

    #[test]
    fn memory_cap_drops_oldest_samples_first() {
        let (ts, stats) = new_stats();
        // Record more than the cap, spaced so none age out via the time
        // window, pruning here is purely from the MAX_SAMPLES cap.
        // Use a tight cadence so all fit inside BASELINE_WINDOW.
        let total = MAX_SAMPLES + 50;
        // Mark the first 10 with a distinctly low RTT so we can prove
        // they were the ones evicted.
        for i in 0..total {
            let rtt = if i < 10 { dur_ms(10) } else { dur_ms(100) };
            stats.record(rtt);
            // Stay well inside the 5min window.
            ts.advance(Duration::from_micros(100));
        }
        assert_eq!(stats.stored_samples(), MAX_SAMPLES);
        let snap = stats.snapshot().expect("snapshot");
        assert_eq!(
            snap.baseline_min,
            Some(dur_ms(100)),
            "the early dur_ms(10) samples should have been evicted by the cap"
        );
    }

    #[test]
    fn snapshot_returns_none_if_only_pre_baseline_samples_remain() {
        let (ts, stats) = new_stats();
        stats.record(dur_ms(50));
        // Advance past the baseline window without recording anything new.
        ts.advance(BASELINE_WINDOW + Duration::from_secs(1));
        // No new sample to trigger eviction of the stale entry, but
        // snapshot must still ignore it.
        let snap = stats.snapshot();
        assert!(
            snap.is_none(),
            "stale-only samples should not yield a snapshot"
        );
    }

    // Registry / handle tests use a unique IP per test. That keeps
    // ADDR-SCOPED assertions ("my addr is/isn't present") sound on the
    // process-global SHADOW_RTT_REGISTRY even when one process runs
    // several of them, because no other test claims the same key.
    //
    // A unique addr does NOT make an AGGREGATE assertion sound: a
    // median/mean/count over the whole registry still sees every other
    // live entry, including the zero-inflation peers that any
    // `RemoteConnection` fixture registers. Aggregate assertions belong
    // on a test-local `RttRegistry` via `median_inflation_in` — see the
    // rustdoc on that function.

    fn unique_addr(octet: u8, port: u16) -> SocketAddr {
        use std::net::Ipv4Addr;
        SocketAddr::new(Ipv4Addr::new(192, 0, 2, octet).into(), port)
    }

    /// Build a test-local registry holding one peer per
    /// `(baseline_ms, recent_ms)` pair. Each peer ends up with
    /// `inflation == recent_ms - baseline_ms` (pass equal values for a
    /// zero-inflation peer). All peers share one `VirtualTime` so they
    /// see the same window boundaries.
    fn registry_with_inflations(pairs: &[(u64, u64)]) -> RttRegistry {
        let ts = VirtualTime::new();
        let peers: Vec<Arc<RollingRttStats<VirtualTime>>> = pairs
            .iter()
            .map(|_| Arc::new(RollingRttStats::new(ts.clone())))
            .collect();
        // Establish each peer's baseline at t=0.
        for (peer, (baseline_ms, _)) in peers.iter().zip(pairs) {
            for _ in 0..3 {
                peer.record(dur_ms(*baseline_ms));
            }
        }
        // Past the 10s recent window, still inside the 5min baseline, so
        // the baseline samples set `baseline_min` and only what follows
        // counts toward `recent_median`.
        ts.advance(Duration::from_secs(30));
        for (peer, (_, recent_ms)) in peers.iter().zip(pairs) {
            for _ in 0..5 {
                peer.record(dur_ms(*recent_ms));
            }
        }
        let registry = RttRegistry::new();
        for (i, peer) in peers.into_iter().enumerate() {
            let erased: Arc<dyn RttSnapshotProvider> = peer;
            registry.insert(unique_addr(100 + i as u8, 51000 + i as u16), erased);
        }
        registry
    }

    #[test]
    fn handle_registers_and_deregisters() {
        let addr = unique_addr(1, 50001);
        let ts = VirtualTime::new();
        let handle = RollingRttStatsHandle::new(addr, ts.clone());
        assert!(SHADOW_RTT_REGISTRY.contains_key(&addr));

        // Snapshot through the registry returns None until samples land.
        let pre = registry_snapshot();
        assert!(pre.iter().all(|(a, _)| *a != addr));

        handle.record(dur_ms(50));
        ts.advance(Duration::from_millis(200));
        handle.record(dur_ms(60));

        let mid = registry_snapshot();
        assert!(mid.iter().any(|(a, _)| *a == addr));

        drop(handle);
        assert!(!SHADOW_RTT_REGISTRY.contains_key(&addr));
    }

    #[test]
    fn drop_does_not_remove_replacement_entry() {
        // Models a reconnect: the second handle takes over the slot
        // before the first handle is dropped. The first handle's drop
        // must NOT evict the second handle's registration.
        let addr = unique_addr(2, 50002);
        let ts = VirtualTime::new();
        let h1 = RollingRttStatsHandle::new(addr, ts.clone());
        let h2 = RollingRttStatsHandle::new(addr, ts.clone());

        // The registry now points at h2.
        assert!(SHADOW_RTT_REGISTRY.contains_key(&addr));
        drop(h1);
        assert!(
            SHADOW_RTT_REGISTRY.contains_key(&addr),
            "h1's drop must not evict h2"
        );
        drop(h2);
        assert!(!SHADOW_RTT_REGISTRY.contains_key(&addr));
    }

    #[test]
    fn cross_connection_median_is_robust_to_one_outlier() {
        // Three peers near baseline; one badly inflated. The outlier
        // must not drive the signal.
        //
        // Runs against a test-local registry so this asserts the EXACT
        // median through the real production helper. The previous
        // version filtered the global registry to its own addresses and
        // then re-implemented the median in the test, which could only
        // ever prove the test agreed with itself.
        let registry = registry_with_inflations(&[(50, 55), (50, 55), (50, 55), (50, 500)]);
        // Inflations are [5, 5, 5, 450] ms; sorted, index len/2 = 2 is 5 ms.
        assert_eq!(
            median_inflation_in(&registry),
            Some(dur_ms(5)),
            "the 500ms outlier must not pull the median off baseline"
        );
    }

    /// Cross-peer median takes the upper-middle value, matching the
    /// per-peer `recent_median` convention.
    #[test]
    fn median_inflation_takes_upper_middle_across_peers() {
        // Odd count: [5, 20, 70] ms, index 3/2 = 1 -> 20 ms.
        let registry = registry_with_inflations(&[(50, 55), (50, 70), (50, 120)]);
        assert_eq!(median_inflation_in(&registry), Some(dur_ms(20)));

        // Even count: [5, 70] ms, index 2/2 = 1 -> 70 ms (upper-middle,
        // not the mean and not the lower-middle).
        let registry = registry_with_inflations(&[(50, 55), (50, 120)]);
        assert_eq!(median_inflation_in(&registry), Some(dur_ms(70)));
    }

    /// A peer that is registered but has no recent samples has no
    /// defined inflation, and must contribute NOTHING — not a zero.
    ///
    /// This is the property the old global-registry assertion got wrong
    /// in the opposite direction: zeros in the input really do drag the
    /// median down (see the test below), so it matters that absent
    /// inflation never becomes a zero in the first place.
    #[test]
    fn median_inflation_ignores_peers_with_no_recent_samples() {
        let ts = VirtualTime::new();
        let quiet = Arc::new(RollingRttStats::new(ts.clone()));
        let active = Arc::new(RollingRttStats::new(ts.clone()));
        for _ in 0..3 {
            quiet.record(dur_ms(50));
            active.record(dur_ms(50));
        }
        // Past the recent window: `quiet` goes silent (recent_median
        // None -> inflation None), `active` keeps sending.
        ts.advance(Duration::from_secs(30));
        for _ in 0..5 {
            active.record(dur_ms(120));
        }

        let registry = RttRegistry::new();
        let quiet_erased: Arc<dyn RttSnapshotProvider> = quiet;
        let active_erased: Arc<dyn RttSnapshotProvider> = active;
        registry.insert(unique_addr(120, 51200), quiet_erased);
        registry.insert(unique_addr(121, 51201), active_erased);

        // Only `active` has a defined inflation, so the median is its
        // 70ms. Were `quiet` counted as zero, [0, 70] would yield 70 by
        // luck of the upper-middle pick, so assert the skip directly too.
        assert_eq!(median_inflation_in(&registry), Some(dur_ms(70)));
        assert_eq!(
            snapshot_registry(&registry)
                .iter()
                .filter(|(_, s)| s.inflation.is_some())
                .count(),
            1,
            "the silent peer must have no defined inflation at all"
        );
    }

    /// Regression pin for the reasoning error this module's tests used to
    /// make: **a median is not monotone under added zeros**, so an
    /// inequality assertion does NOT tolerate cross-talk from other
    /// peers. Adding two zero-inflation peers to one 70ms peer moves the
    /// median DOWN to zero.
    ///
    /// Zero-inflation peers are not hypothetical: every steady-RTT
    /// `RemoteConnection` fixture in `peer_connection.rs` /
    /// `connection_handler.rs` registers one in the process-global
    /// registry, which is why an aggregate assertion over that map was
    /// only ever sound under per-process isolation.
    #[test]
    fn median_inflation_is_dragged_to_zero_by_zero_inflation_peers() {
        let registry = registry_with_inflations(&[(50, 50), (50, 50), (50, 120)]);
        // Inflations [0, 0, 70] ms; sorted, index 3/2 = 1 is 0.
        assert_eq!(
            median_inflation_in(&registry),
            Some(Duration::ZERO),
            "two zero-inflation peers must be able to drag the median to zero"
        );
    }

    #[test]
    fn median_inflation_is_none_for_an_empty_registry() {
        assert_eq!(median_inflation_in(&RttRegistry::new()), None);
    }

    /// The public entry point must actually read the process-global
    /// `SHADOW_RTT_REGISTRY`, so that the aggregator sees real peers.
    /// Exact-median coverage lives in the `median_inflation_in` tests
    /// above, against a registry those tests own.
    ///
    /// This asserts only `is_some()`, and that is deliberate rather than
    /// lazy. The global registry is shared with every other test that
    /// builds a `RemoteConnection`, so its contents are not ours to
    /// control; `is_some()` is the strongest claim that stays true under
    /// that cross-talk, because it IS monotone under added entries — a
    /// concurrent peer can only add an inflation to the vector, never
    /// remove ours, and a non-empty vector always yields `Some`. It is
    /// still a real assertion: it fails if the delegation stops reading
    /// the global registry.
    ///
    /// Do NOT strengthen this to `median > ZERO`. That was the previous
    /// assertion and it is unsound for the reason pinned by
    /// `median_inflation_is_dragged_to_zero_by_zero_inflation_peers`: a
    /// median is not monotone under added zeros, so two concurrently
    /// registered steady-RTT peers turn `[70ms]` into `[0, 0, 70ms]`,
    /// whose upper-middle pick is `0`. It passed under `cargo nextest`
    /// (a process per test) and failed under plain `cargo test`.
    /// `>= ZERO` is not the fix either — `inflation` is a
    /// `saturating_sub`, so that assertion cannot fail at all.
    #[test]
    fn cross_connection_median_reads_the_process_global_registry() {
        let ts = VirtualTime::new();
        let addr = unique_addr(30, 50300);
        let h = RollingRttStatsHandle::new(addr, ts.clone());
        for _ in 0..3 {
            h.record(dur_ms(50));
        }
        ts.advance(Duration::from_secs(30));
        for _ in 0..5 {
            h.record(dur_ms(120));
        }
        assert!(
            cross_connection_median_inflation().is_some(),
            "our peer has a defined inflation, so the global read must yield Some"
        );
        drop(h);
    }

    /// Boundary check: a sample exactly at `now - BASELINE_WINDOW` is
    /// pruned (the comparison is `ts < cutoff`, strict less-than). One
    /// at `now - BASELINE_WINDOW + 1ns` survives.
    #[test]
    fn baseline_boundary_is_strict_less_than() {
        let (ts, stats) = new_stats();
        // First sample is at t=0.
        stats.record(dur_ms(50));
        // Advance to exactly the window edge: now = BASELINE_WINDOW,
        // cutoff = BASELINE_WINDOW.saturating_sub(BASELINE_WINDOW) = 0.
        // Sample timestamp 0 < cutoff 0 is false, so it survives.
        ts.advance(BASELINE_WINDOW);
        stats.record(dur_ms(80));
        let snap = stats.snapshot().expect("snapshot");
        assert_eq!(
            snap.baseline_samples, 2,
            "sample at exact window edge survives"
        );
        // One nanosecond past the edge evicts the first sample.
        ts.advance(Duration::from_nanos(1));
        stats.record(dur_ms(90));
        let snap = stats.snapshot().expect("snapshot");
        assert_eq!(snap.baseline_samples, 2, "first sample now aged out");
        assert_eq!(snap.baseline_min, Some(dur_ms(80)));
    }

    /// Even-length recent window: pin the upper-middle convention so a
    /// future refactor that drifts to lower-middle is caught.
    #[test]
    fn recent_median_picks_upper_middle_for_even_length() {
        let (ts, stats) = new_stats();
        for ms in [40u64, 50, 60, 70] {
            stats.record(dur_ms(ms));
            ts.advance(Duration::from_millis(100));
        }
        let snap = stats.snapshot().expect("snapshot");
        // Sorted recent = [40, 50, 60, 70]; upper-middle = index 2 = 60ms.
        assert_eq!(snap.recent_median, Some(dur_ms(60)));
    }

    #[test]
    fn aggregate_rollup_json_keeps_median_field_and_adds_distribution() {
        let mut window = RttWindow::default();
        window.record(RttSample {
            active_peers: 5,
            peers_with_recent: 3,
            median_inflation_us: Some(100),
        });
        window.record(RttSample {
            active_peers: 7,
            peers_with_recent: 5,
            median_inflation_us: Some(300),
        });
        let json = aggregate_rollup_json(&window);
        // Compat: original fields carry the window MEAN.
        assert_eq!(json["active_peers"], 6);
        assert_eq!(json["peers_with_recent"], 4);
        assert_eq!(json["median_inflation_us"], 200);
        // Additive distribution fields (upper-middle median of [100,300] =
        // sorted[len/2] = sorted[1] = 300).
        assert_eq!(json["median_inflation_us_p50"], 300);
        assert_eq!(json["median_inflation_us_max"], 300);
        assert_eq!(json["window_secs"], SHADOW_ROLLUP_WINDOW_SECS);
        assert_eq!(json["samples"], 2);
    }

    #[test]
    fn aggregate_rollup_json_median_is_null_when_never_measured() {
        // A window where every tick had peers but no inflation sample yet:
        // the median field (and its distribution companions) must stay null,
        // exactly as the pre-rollup emitter reported a null median.
        let mut window = RttWindow::default();
        window.record(RttSample {
            active_peers: 2,
            peers_with_recent: 0,
            median_inflation_us: None,
        });
        let json = aggregate_rollup_json(&window);
        assert_eq!(json["active_peers"], 2);
        assert!(json["median_inflation_us"].is_null());
        assert!(json["median_inflation_us_p50"].is_null());
        assert!(json["median_inflation_us_max"].is_null());
        assert_eq!(json["samples"], 1);
    }

    /// `spawn_aggregator` must produce a task that samples the
    /// `shadow_rtt_aggregate` signal on its 1Hz cadence (emitting a rollup
    /// once per `SHADOW_ROLLUP_WINDOW_SECS`) and survives across multiple
    /// ticks. Uses paused tokio time so the test is deterministic and
    /// finishes in microseconds. A regression that (a) returns before
    /// spawning, (b) panics inside the loop, or (c) breaks the OTLP
    /// `send_standalone_event` mirror by holding it inside a blocking call
    /// would be caught here.
    #[tokio::test(start_paused = true)]
    async fn aggregator_emits_periodically() {
        use crate::node::background_task_monitor::BackgroundTaskMonitor;

        let monitor = BackgroundTaskMonitor::new();
        spawn_aggregator(
            crate::tracing::telemetry::TelemetryPeerId::fixed("test-peer"),
            &monitor,
        );

        // Register a peer so sample_aggregate has something to
        // report (active_peers == 0 short-circuits).
        let ts = VirtualTime::new();
        let addr = unique_addr(40, 50400);
        let h = RollingRttStatsHandle::new(addr, ts.clone());
        h.record(dur_ms(50));

        // Advance a few 1 Hz sample intervals (the first tick is skipped).
        // No rollup is emitted here — a rollup needs SHADOW_ROLLUP_WINDOW_SECS
        // (30) samples; this test only exercises the sample loop and asserts
        // the task survives across ticks. The full sample→emit→reset cycle is
        // covered by `aggregator_survives_full_window_cycle`.
        tokio::time::advance(AGGREGATOR_INTERVAL * 3 + Duration::from_millis(100)).await;
        // Yield so the spawned task runs.
        tokio::task::yield_now().await;

        // Aggregator stays alive: the monitor's wait_for_any_exit
        // future must not be ready (no task has exited).
        let exit = monitor.wait_for_any_exit();
        tokio::pin!(exit);
        let still_running = tokio::time::timeout(Duration::from_millis(50), &mut exit)
            .await
            .is_err();
        assert!(
            still_running,
            "aggregator task should still be alive after a few ticks"
        );

        drop(h);
    }

    /// Drive the aggregator through a FULL rollup window so the live
    /// record → `is_full` → emit → reset cycle actually executes (the shorter
    /// `aggregator_emits_periodically` stops well before the window closes).
    /// The OTLP send is a no-op in unit tests (no `TELEMETRY_SENDER` registered),
    /// so this asserts the cycle runs and the task survives the window boundary
    /// + reset without panicking, rather than inspecting output. The emit-skip
    /// branch (`emit_aggregate_rollup` returns early when `window.samples == 0`)
    /// is pinned deterministically at the window level by the identical guard in
    /// `reference_ping::tests::rollup_is_skipped_when_no_valid_measurements`;
    /// this test does not register a peer, so on an unpolluted process-global
    /// registry it also takes that skip branch, but the survival assertion holds
    /// regardless of concurrent tests' registry state.
    #[tokio::test(start_paused = true)]
    async fn aggregator_survives_full_window_cycle() {
        use crate::node::background_task_monitor::BackgroundTaskMonitor;

        let monitor = BackgroundTaskMonitor::new();
        spawn_aggregator(
            crate::tracing::telemetry::TelemetryPeerId::fixed("test-peer"),
            &monitor,
        );

        // Advance past a full window plus a few samples into the next one, so
        // the loop hits `is_full`, emits (skipped: no samples), resets, and
        // keeps going. Yield repeatedly so the spawned task drains every
        // past-due tick.
        tokio::time::advance(
            AGGREGATOR_INTERVAL * (SHADOW_ROLLUP_WINDOW_SECS + 3) + Duration::from_millis(100),
        )
        .await;
        for _ in 0..5 {
            tokio::task::yield_now().await;
        }

        let exit = monitor.wait_for_any_exit();
        tokio::pin!(exit);
        let still_running = tokio::time::timeout(Duration::from_millis(50), &mut exit)
            .await
            .is_err();
        assert!(
            still_running,
            "aggregator must survive a full window emit+reset cycle"
        );
    }

    /// Source-level pin for the `"shadow_rtt_aggregate"` local file-log
    /// mirror. Fires at the 1 Hz aggregator cadence — at INFO that was
    /// ~3,600 lines/hour on every node, the third-largest contributor to
    /// the post-#4252 log volume regression (see #4251 follow-up PR).
    /// The OTLP telemetry path (`send_standalone_event` immediately below
    /// the `tracing!` call) is unaffected by the level; only the local-
    /// file mirror is gated.
    ///
    /// Anchored on the *closest* preceding `tracing::` macro via `rfind`
    /// (rather than a byte window) so the assertion can't false-pass if
    /// a refactor introduces another tracing macro nearby.
    #[test]
    fn shadow_rtt_aggregate_logs_at_debug_pin_test() {
        let src = include_str!("rolling_rtt_stats.rs");
        // `"shadow_rtt_aggregate"` appears multiple times in the file
        // (tracing event message, OTLP event name, doc comment, this
        // comment). `find()` returns the first byte position, which is
        // the tracing event message — the site we want to pin.
        let needle = "\"shadow_rtt_aggregate\"";
        let idx = src
            .find(needle)
            .expect("shadow_rtt_aggregate log message must still exist in source");
        let preceding = &src[..idx];
        let macro_idx = preceding
            .rfind("tracing::")
            .expect("a tracing macro must precede the shadow_rtt_aggregate log site");
        let line_start = preceding[..macro_idx].rfind('\n').map_or(0, |n| n + 1);
        let line_prefix = &preceding[line_start..macro_idx];
        assert!(
            line_prefix.chars().all(char::is_whitespace),
            "rfind matched `tracing::` inside a string literal or comment, \
             not a macro invocation. Prefix on its line: {line_prefix:?}"
        );
        let after_macro = &preceding[macro_idx + "tracing::".len()..];
        let macro_name = after_macro.split('!').next().unwrap_or("");
        let tail = &preceding[preceding.len().saturating_sub(200)..];
        assert_eq!(
            macro_name, "debug",
            "shadow_rtt_aggregate local-log mirror must be at DEBUG \
             (closest preceding macro is `tracing::{macro_name}!`). \
             Re-promotion to INFO/WARN restores the #4251 / #4272 1Hz-heartbeat regression. \
             (The OTLP send_standalone_event call below is unaffected by the log level.)\n\
             Preceding source (last 200 bytes):\n{tail}"
        );
    }

    /// The freshest SRTT source wins: a stale data-ACK SRTT must not outrank
    /// a newer keep-alive SRTT, and vice versa.
    #[test]
    fn conn_rtt_gauge_prefers_most_recent_source() {
        let g = ConnRttGauge::default();
        assert_eq!(g.read(), (None, None));
        g.publish_ack_srtt(Duration::from_millis(200));
        assert_eq!(g.read().0, Some(200_000));
        g.record_keepalive(Duration::from_millis(30));
        assert_eq!(g.read().0, Some(30_000), "newer keep-alive SRTT wins");
        g.publish_ack_srtt(Duration::from_millis(100));
        assert_eq!(g.read().0, Some(100_000), "newer ack SRTT wins");
        assert_eq!(g.read().1, Some(30_000), "min RTT spans both sources");
    }

    /// The per-connection gauge registry follows the connection: a newer
    /// connection to the same address replaces the entry, dropping the old
    /// handle leaves the new entry alone, and dropping the last one empties it.
    #[test]
    fn conn_rtt_registry_lifecycle() {
        let addr: SocketAddr = "198.51.100.77:41234".parse().unwrap();
        let ts = crate::simulation::VirtualTime::new();
        let first = RollingRttStatsHandle::new(addr, ts.clone());
        assert!(
            CONN_RTT_REGISTRY
                .get(&addr)
                .is_some_and(|e| Arc::ptr_eq(e.value(), &first.gauge))
        );
        let second = RollingRttStatsHandle::new(addr, ts.clone());
        assert!(
            CONN_RTT_REGISTRY
                .get(&addr)
                .is_some_and(|e| Arc::ptr_eq(e.value(), &second.gauge))
        );
        drop(first);
        assert!(
            CONN_RTT_REGISTRY
                .get(&addr)
                .is_some_and(|e| Arc::ptr_eq(e.value(), &second.gauge)),
            "dropping the replaced handle must not remove the live entry"
        );
        second.record_keepalive(Duration::from_millis(12));
        assert_eq!(second.gauge().read(), (Some(12_000), Some(12_000)));
        drop(second);
        assert!(
            CONN_RTT_REGISTRY.get(&addr).is_none(),
            "entry must go with the connection"
        );
    }

    #[test]
    fn sample_aggregate_computes_median_from_single_snapshot() {
        let src = include_str!("rolling_rtt_stats.rs");
        let (prod, _) = src
            .split_once("\n#[cfg(test)]\nmod tests")
            .expect("rolling_rtt_stats.rs must contain tests module");
        let start = prod
            .find("fn sample_aggregate()")
            .expect("sample_aggregate missing");
        let end = start
            + prod[start..]
                .find("\n}\n")
                .expect("sample_aggregate end missing");
        // Strip line comments so commented-out calls cannot satisfy or spoof the pin.
        let body: String = prod[start..end]
            .lines()
            .map(|line| line.split_once("//").map_or(line, |(code, _)| code))
            .collect::<Vec<_>>()
            .join("\n");
        let total_snapshots =
            body.matches("registry_snapshot(").count() + body.matches("snapshot_registry(").count();
        assert_eq!(
            total_snapshots, 1,
            "sample_aggregate must snapshot SHADOW_RTT_REGISTRY exactly once"
        );
        assert!(
            body.contains("median_inflation_from_snapshot(&snap)"),
            "sample_aggregate must reuse its single snapshot for median inflation"
        );
        assert!(
            !body.contains("cross_connection_median_inflation("),
            "sample_aggregate must not take a second SHADOW_RTT_REGISTRY snapshot"
        );
    }
}
