//! Network connection status tracking for the node dashboard.
//!
//! Surfaces diagnostic information (version mismatches, NAT traversal failures,
//! peer connections, subscriptions, operation stats, etc.) so the HTTP homepage
//! and connecting page can show actionable diagnostics.

use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, LazyLock, OnceLock, RwLock};
use std::time::{Duration, Instant};

use crate::ring::reconcile::ReconcileActionDivergence;
use crate::ring::{PeerKeyLocation, SubscribedContractSnapshot};
use crate::router::Router;
use crate::transport::metrics::{TRANSPORT_METRICS, TransportSnapshot};

static NETWORK_STATUS: OnceLock<Arc<RwLock<NetworkStatus>>> = OnceLock::new();

/// The tracker this thread should use: the process-global one, or, in a test
/// that opened a [`ScopedStatus`], that test's own.
#[cfg(not(test))]
fn status_cell() -> Option<Arc<RwLock<NetworkStatus>>> {
    NETWORK_STATUS.get().cloned()
}

#[cfg(test)]
fn status_cell() -> Option<Arc<RwLock<NetworkStatus>>> {
    match TEST_SCOPE.with(|c| c.borrow().clone()) {
        Some(scoped) => scoped,
        None => NETWORK_STATUS.get().cloned(),
    }
}

#[cfg(test)]
thread_local! {
    /// `None`: no scope, use the global. `Some(None)`: a scope with no `init()`
    /// yet. `Some(Some(_))`: the scope's own tracker.
    static TEST_SCOPE: std::cell::RefCell<Option<Option<Arc<RwLock<NetworkStatus>>>>> =
        const { std::cell::RefCell::new(None) };
}

/// Gives the calling test thread a private `NetworkStatus`: every function in
/// this module called on this thread reads and writes it instead of the
/// process-global tracker, until the guard drops (#6365).
///
/// The global is written by any test that drives code reaching
/// `record_peer_connected`, `init` and the like (ring, connection lifecycle,
/// node start), and most of those do not hold [`TEST_GLOBAL_STATE_LOCK`], so a
/// test that needs exact state cannot get it from the lock alone. Only for
/// tests that stay on one thread: work done on another thread still reaches
/// the global.
#[cfg(test)]
pub(crate) struct ScopedStatus {
    _not_send: std::marker::PhantomData<*const ()>,
}

#[cfg(test)]
impl ScopedStatus {
    pub(crate) fn new() -> Self {
        TEST_SCOPE.with(|c| *c.borrow_mut() = Some(None));
        Self {
            _not_send: std::marker::PhantomData,
        }
    }
}

#[cfg(test)]
impl Drop for ScopedStatus {
    fn drop(&mut self) {
        TEST_SCOPE.with(|c| *c.borrow_mut() = None);
    }
}

/// Takes [`TEST_GLOBAL_STATE_LOCK`], recovering from poison. A test that
/// panics while holding it must fail alone: with `.unwrap()` every later test
/// failed on the `PoisonError` and one failure read as 25 (#6365).
#[cfg(test)]
pub(crate) fn lock_global_state_for_test() -> std::sync::MutexGuard<'static, ()> {
    TEST_GLOBAL_STATE_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

static ROUTER: OnceLock<Arc<parking_lot::RwLock<Router>>> = OnceLock::new();

/// Provider returning the current dashboard view of subscribed contracts.
///
/// In production this closure captures the node's `Arc<Ring>` and calls
/// `Ring::dashboard_subscription_snapshot()`; tests can register an
/// arbitrary closure to pin the wiring without constructing a Ring.
pub type SubscriptionProvider =
    Arc<dyn Fn() -> Vec<SubscribedContractSnapshot> + Send + Sync + 'static>;

/// Provider for live ring-level stats (connection count, hosted contracts).
pub type RingStatsProvider = Arc<dyn Fn() -> RingStatsSnapshot + Send + Sync + 'static>;

/// Provider for the contract ban-list snapshot (#4302). Same pattern as
/// `GovernanceProvider`: registered at node startup, replaceable for
/// multi-node test harnesses, read by `get_snapshot` on every dashboard
/// request. In production the closure captures `Arc<Ring>` and calls
/// `Ring::dashboard_ban_list_snapshot()`, which reads the canonical
/// `Ring::contract_ban_list` directly — no mirrored counter to rot.
pub type BanListProvider = Arc<dyn Fn() -> BanListSnapshot + Send + Sync + 'static>;

/// Provider for the demand-driven hosting snapshot (#4642). Same pattern as
/// the other providers: registered at node startup, replaceable for
/// multi-node test harnesses, read by `get_snapshot` on every dashboard
/// request. In production the closure captures `Arc<Ring>` and calls
/// `Ring::dashboard_hosting_snapshot()`, which reads the canonical hosting
/// cache.
///
/// Retention is governed by the subscriber-primary sweep (`victim_order`).
/// The demoted telemetry-only estimator (`keep_score` / `predicted_demand`)
/// is deliberately not carried on these rows.
pub type HostingProvider = Arc<dyn Fn() -> HostingSnapshot + Send + Sync + 'static>;

/// Snapshot of ring-level statistics exposed to the dashboard.
#[derive(Debug, Clone, Default)]
pub struct RingStatsSnapshot {
    /// Number of active ring connections.
    pub connection_count: u32,
    /// Number of contracts this node is currently hosting.
    pub hosted_contracts: u32,
    /// Short base58 Peer ID (12-byte prefix) — how other nodes see this peer.
    pub peer_id: String,
    /// Base58-encoded full 32-byte X25519 public key.
    pub own_pub_key: String,
    /// Total relayed UPDATEs accepted by the per-(sender, contract) rate
    /// limiter since startup (see `ring::update_rate_limit`).
    pub updates_accepted: u64,
    /// Total relayed UPDATEs dropped because the per-(sender, contract)
    /// rate exceeded the limit. Some are normal on a busy node; a fast rise
    /// means legitimate traffic may be getting dropped.
    pub updates_rate_limited: u64,
    /// Total relayed UPDATEs dropped because the limiter's tracking map
    /// was at capacity (`MAX_TRACKED_PAIRS`) and eviction could not free
    /// a slot. Since #4981 this means the map is full *and* contended;
    /// ordinary saturation shows up in `updates_capacity_evicted`.
    pub updates_capacity_dropped: u64,
    /// Total tracked `(sender, contract)` pairs evicted to admit new
    /// ones at capacity. This is the saturation signal: a busy node
    /// relaying for more pairs than `MAX_TRACKED_PAIRS` shows this
    /// climbing while `updates_capacity_dropped` stays flat, and no
    /// legitimate UPDATE is dropped for it.
    pub updates_capacity_evicted: u64,
    /// Total relayed UPDATEs dropped because the sending peer was over
    /// its budget for introducing brand-new `(sender, contract)` pairs.
    /// This is the fresh-contract-id churn signal: unlike the counters
    /// above it never counts a peer's traffic for contracts already
    /// being tracked, so a non-zero value really does mean one peer is
    /// presenting unfamiliar contract ids faster than the budget allows.
    pub updates_sender_budget_dropped: u64,
    /// Total relayed UPDATEs admitted for a brand-new pair WITHOUT a
    /// budget check, because the per-sender budget's own map was full.
    /// Should be zero. A non-zero value means the budget map is
    /// undersized for this node's peer churn, so those senders are not
    /// actually being bounded — the safety valve is firing.
    pub updates_sender_budget_unmetered: u64,
    /// Total co-host broadcasts dropped because their contract was over this
    /// node's per-contract merge budget (#6190,
    /// `ring::contract_merge_budget`). Non-zero means some contract is
    /// changing faster than any healthy contract measured, typically one whose
    /// merge never settles.
    pub updates_merge_budget_dropped: u64,
    /// Broadcasts admitted WITHOUT a merge-budget check because the budget's
    /// map was full. Should be zero; non-zero means the map is undersized for
    /// the number of contracts this node holds.
    pub updates_merge_budget_unmetered: u64,
    /// Broken-invariant detections that started, restarted or escalated a
    /// flag (`ring::broken_invariants`). Diagnostic only since #6190: a flag
    /// no longer changes how the contract is handled.
    pub broken_invariant_detections: u64,
    /// Nearest-neighbor ring lattice completeness (the "is greedy routing's base
    /// lattice present" signal). `lattice_has_successor` / `_predecessor` are
    /// whether this peer currently HOLDS (a side is FILLED with) its
    /// closest-higher / closest-lower connected ring neighbor; a peer with BOTH
    /// `true` has a complete both-sides lattice, and the collector aggregates the
    /// fraction of such peers.
    ///
    /// CAVEAT — filled != tight: a held edge may still be LOOSE (the exact
    /// nearest is an unconnected peer between two adjacent peers), so the
    /// both-sides-filled fraction OVERSTATES exact-nearest coverage. A peer
    /// cannot locally determine tightness (that is what the route-to-self probe
    /// discovers), so it is not reported as a boolean; compare the `_distance`
    /// fields across peers to gauge looseness. The `_distance` fields are the
    /// ring distance to each held edge (None when unheld). Read from the live
    /// connection set — no mirrored counter to rot.
    pub lattice_has_successor: bool,
    pub lattice_has_predecessor: bool,
    pub lattice_successor_distance: Option<f64>,
    pub lattice_predecessor_distance: Option<f64>,
    /// Discovery health (route-to-self probe). `lattice_probes_issued` counts
    /// probes FIRED since startup; `lattice_probe_improvements` counts observed
    /// lattice IMPROVEMENTS (a side filled or an edge tightened toward the true
    /// nearest). The two are counted INDEPENDENTLY (an improvement lands a few
    /// maintenance ticks after the probe that caused it, as the CONNECT completes
    /// asynchronously), so the ratio is a convergence-health gauge, not a strict
    /// per-probe success rate. A healthy peer converges to a tight both-sides
    /// lattice and the improvement rate falls toward zero.
    pub lattice_probes_issued: u64,
    pub lattice_probe_improvements: u64,
    /// IPv6-only nodes this gateway serves outside the ring, and whether this
    /// node is such a leaf itself (#7074).
    pub leaves_served: u32,
    pub is_leaf: bool,
}

/// The scalars this module owns directly, for the OTel metrics callbacks.
///
/// Deliberately NOT [`get_snapshot`]: that builds per-peer and per-contract
/// vectors and formats failure HTML, and the SDK has no batch-callback API in
/// 0.32 — every observable instrument gets its own callback, so the exporter
/// would pay that cost once per instrument per collection cycle.
#[derive(Debug, Clone, Default)]
pub(crate) struct OtelStatusScalars {
    pub connection_attempts: u32,
    pub op_stats: OperationStats,
    /// Bootstrap-acceptance-churn counters (#4787). Sourced from the same
    /// `NETWORK_STATUS` lock as the fields above, so it rides this existing
    /// scalar source rather than a new provider.
    pub bootstrap_transient_registered: u64,
    pub bootstrap_transient_expired: u64,
    pub bootstrap_transient_source_refusals: u64,
    pub bootstrap_transient_evictions: u64,
    pub bootstrap_promoted_to_ring: u64,
    pub bootstrap_time_to_min_connections: Option<Duration>,
    /// Time from process start to this node's FIRST ring connection (#5858).
    pub bootstrap_time_to_first_ring_connection: Option<Duration>,
    pub bootstrap_connect_attempts_before_first_connection: u64,
    pub bootstrap_startup_rounds_connect_issued_gateway: u64,
    pub bootstrap_startup_rounds_connect_issued_routed: u64,
    pub bootstrap_startup_rounds_backoff_blocked: u64,
    pub bootstrap_startup_rounds_no_target: u64,
}

/// Read this module's own scalars, or `None` before [`init`] has run.
///
/// One accessor per SOURCE, not one snapshot over all of them. An observable
/// instrument that skips a collection cycle exports nothing, which reads as
/// "not known yet", while a zero is a real datapoint —
/// `freenet.ring.connections = 0` before the ring provider registers is
/// indistinguishable from a node that has lost every connection. But that
/// decision has to be per-source: an earlier version `?`-chained all of them
/// into one snapshot, so an unregistered ring provider silently zeroed the
/// queue metrics too, which do not depend on it at all.
pub(crate) fn otel_status_scalars() -> Option<OtelStatusScalars> {
    let status = status_cell()?;
    // Poison tolerance matches the writers in this module, which already keep
    // going field-by-field. Propagating it instead would make every metric
    // sourced here vanish permanently, silently, for the process's life.
    let status = status.read().unwrap_or_else(|poisoned| {
        POISON_REPORTED.call_once(|| {
            tracing::warn!(
                "network status lock is poisoned; metrics continue against \
                 the last consistent state"
            )
        });
        poisoned.into_inner()
    });
    let b = &status.bootstrap_churn_stats;
    Some(OtelStatusScalars {
        connection_attempts: status.connection_attempts,
        op_stats: status.op_stats.clone(),
        bootstrap_transient_registered: b.transient_registered,
        bootstrap_transient_expired: b.transient_expired,
        bootstrap_transient_source_refusals: b.transient_source_refusals,
        bootstrap_transient_evictions: b.transient_evictions,
        bootstrap_promoted_to_ring: b.promoted_to_ring,
        bootstrap_time_to_min_connections: b.time_to_min_connections,
        bootstrap_time_to_first_ring_connection: b.time_to_first_ring_connection,
        bootstrap_connect_attempts_before_first_connection: b
            .connect_attempts_before_first_connection,
        bootstrap_startup_rounds_connect_issued_gateway: b.startup_rounds_connect_issued_gateway,
        bootstrap_startup_rounds_connect_issued_routed: b.startup_rounds_connect_issued_routed,
        bootstrap_startup_rounds_backoff_blocked: b.startup_rounds_backoff_blocked,
        bootstrap_startup_rounds_no_target: b.startup_rounds_no_target,
    })
}

/// Logged at most once — a poisoned lock stays poisoned, so this would
/// otherwise fire on every collection cycle forever.
static POISON_REPORTED: std::sync::Once = std::sync::Once::new();

/// Live ring stats, or `None` before the provider is registered.
pub(crate) fn otel_ring_stats() -> Option<RingStatsSnapshot> {
    RING_STATS_PROVIDER
        .read()
        .as_ref()
        .map(|provider| provider())
}

/// Hosted contracts partitioned by why they are held, or `None` before the
/// provider is registered.
///
/// Its own accessor, read by exactly the two gauges that need it: this is an
/// O(hosted) walk under the hosting-cache read lock, and folding it into a
/// shared snapshot ran it once per observable callback — eighteen times a
/// cycle to serve two of them.
pub(crate) fn otel_hosting_reasons() -> Option<crate::ring::HostingReasonStats> {
    HOSTING_REASON_PROVIDER
        .read()
        .as_ref()
        .map(|provider| provider())
}

/// Source of the per-reason hosted-contract breakdown
/// (`Ring::hosted_by_reason`). OTel-only; see [`otel_hosting_reasons`].
pub type HostingReasonProvider =
    Arc<dyn Fn() -> crate::ring::HostingReasonStats + Send + Sync + 'static>;

static HOSTING_REASON_PROVIDER: parking_lot::RwLock<Option<HostingReasonProvider>> =
    parking_lot::RwLock::new(None);

/// Register the hosting-reason data source. Replaces any previously-registered
/// provider.
pub fn set_hosting_reason_provider(provider: HostingReasonProvider) {
    *HOSTING_REASON_PROVIDER.write() = Some(provider);
}

/// Unified hosting decision scalars exported via OTel observable gauges (#4009, #6636).
#[derive(Debug, Clone, Copy, Default)]
pub struct OtelUnifiedHostingSnapshot {
    pub shadow_prices: [f64; crate::ring::RESOURCE_AXIS_COUNT],
    pub evictions_by_axis: [u64; crate::ring::RESOURCE_AXIS_COUNT],
    pub evictions_by_tier: [u64; crate::ring::SUBSCRIPTION_TIER_COUNT],
    pub offer_declined_total: u64,
    /// Growth refusals by the hosting disk gate (#4868), read as one
    /// consistent pair so `hosted <= total`.
    pub refused_growth: crate::ring::RefusedGrowthCounts,
    pub alt_retrievability_samples: u64,
    /// Observations `P_alt(d)` skipped because their requesting host had used
    /// up its share, or too many hosts were being tracked to add it.
    pub alt_retrievability_skipped: u64,
    pub alt_retrievability_skill: Option<f64>,
}

/// Source of unified hosting solver diagnostics for OTel observable gauges.
pub type UnifiedHostingProvider =
    Arc<dyn Fn() -> OtelUnifiedHostingSnapshot + Send + Sync + 'static>;

static UNIFIED_HOSTING_PROVIDER: parking_lot::RwLock<Option<UnifiedHostingProvider>> =
    parking_lot::RwLock::new(None);

/// Register the unified hosting OTel data source (#4009, #6636).
pub fn set_unified_hosting_provider(provider: UnifiedHostingProvider) {
    *UNIFIED_HOSTING_PROVIDER.write() = Some(provider);
}

/// Live unified hosting solver scalars for OTel observable callbacks.
pub(crate) fn otel_unified_hosting() -> Option<OtelUnifiedHostingSnapshot> {
    UNIFIED_HOSTING_PROVIDER
        .read()
        .as_ref()
        .map(|provider| provider())
}

/// The auto-update summary the `freenet` binary reads from its state
/// directory at startup (#5975), sent once to the telemetry collector as the
/// `auto_update_state` event. The library does not read the updater's files
/// itself: they belong to the binary.
static AUTO_UPDATE_STATE: parking_lot::RwLock<Option<serde_json::Value>> =
    parking_lot::RwLock::new(None);

/// Record this node's auto-update summary for the `auto_update_state`
/// telemetry event. Call before the node is built; replaces any earlier value.
/// The state is read once at startup, so a hold set during this run shows in
/// telemetry only after the next restart.
pub fn set_auto_update_state(state: serde_json::Value) {
    *AUTO_UPDATE_STATE.write() = Some(state);
}

pub(crate) fn auto_update_state() -> Option<serde_json::Value> {
    AUTO_UPDATE_STATE.read().clone()
}

/// Set when compile isolation is on but cannot run (the startup probe failed):
/// the node compiles contract code without a bounded worker process, and
/// telemetry says so.
static COMPILE_ISOLATION_DEGRADED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Whether the operator chose the compile isolation mode, rather than the node
/// running the default. The status page warns about a degraded mode only when
/// it was chosen.
static COMPILE_ISOLATION_EXPLICIT: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

#[cfg(target_os = "linux")]
pub(crate) fn set_compile_isolation_degraded(degraded: bool, explicit: bool) {
    COMPILE_ISOLATION_EXPLICIT.store(explicit, std::sync::atomic::Ordering::Relaxed);
    COMPILE_ISOLATION_DEGRADED.store(degraded, std::sync::atomic::Ordering::Relaxed);
}

pub(crate) fn compile_isolation_degraded() -> bool {
    COMPILE_ISOLATION_DEGRADED.load(std::sync::atomic::Ordering::Relaxed)
}

pub(crate) fn compile_isolation_explicit() -> bool {
    COMPILE_ISOLATION_EXPLICIT.load(std::sync::atomic::Ordering::Relaxed)
}

/// Set while compile isolation is running but compiles are being refused
/// transiently for want of memory headroom under the service limit. Distinct from
/// [`COMPILE_ISOLATION_DEGRADED`]: nothing is compiled unchecked.
static COMPILE_ISOLATION_REFUSING_FOR_MEMORY: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

#[cfg(target_os = "linux")]
pub(crate) fn set_compile_isolation_refusing_for_memory(refusing: bool) {
    COMPILE_ISOLATION_REFUSING_FOR_MEMORY.store(refusing, std::sync::atomic::Ordering::Relaxed);
}

pub(crate) fn compile_isolation_refusing_for_memory() -> bool {
    COMPILE_ISOLATION_REFUSING_FOR_MEMORY.load(std::sync::atomic::Ordering::Relaxed)
}

static RING_STATS_PROVIDER: parking_lot::RwLock<Option<RingStatsProvider>> =
    parking_lot::RwLock::new(None);

/// Register the dashboard's ring-stats data source.
pub fn set_ring_stats_provider(provider: RingStatsProvider) {
    *RING_STATS_PROVIDER.write() = Some(provider);
}

#[cfg(test)]
pub(crate) fn clear_ring_stats_provider() {
    *RING_STATS_PROVIDER.write() = None;
}

static BAN_LIST_PROVIDER: parking_lot::RwLock<Option<BanListProvider>> =
    parking_lot::RwLock::new(None);

/// Register the dashboard's contract-ban-list data source (#4302).
/// Replaces any previously-registered provider so multi-node in-process
/// harnesses can re-wire to the current node.
pub fn set_ban_list_provider(provider: BanListProvider) {
    *BAN_LIST_PROVIDER.write() = Some(provider);
}

/// Snapshot of the live upload cap configuration for the local dashboard (#6375).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BandwidthControlSnapshot {
    /// Active upload cap in bytes/sec, or `None` when unlimited.
    pub upload_cap_bytes_per_sec: Option<u64>,
    /// Recommended minimum cap in bytes/sec for this node's `max_connections`.
    pub recommended_min_bytes_per_sec: usize,
    /// True when the node has a live bandwidth controller wired.
    pub configurable: bool,
}

/// Closure returning the live upload cap state for the dashboard.
pub type BandwidthControlProvider =
    std::sync::Arc<dyn Fn() -> BandwidthControlSnapshot + Send + Sync>;

static BANDWIDTH_CONTROL_PROVIDER: parking_lot::RwLock<Option<BandwidthControlProvider>> =
    parking_lot::RwLock::new(None);

/// Register the dashboard's live upload cap data source (#6375).
pub fn set_bandwidth_control_provider(provider: BandwidthControlProvider) {
    *BANDWIDTH_CONTROL_PROVIDER.write() = Some(provider);
}

/// Snapshot of the node's telemetry opt-in state for the local dashboard (#6516).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TelemetryControlSnapshot {
    /// Whether telemetry is active in this running process.
    pub running_enabled: bool,
    /// Saved `telemetry-enabled` value in `config.toml`.
    pub saved_enabled: bool,
    /// Whether the user has already answered or dismissed the one-time prompt.
    pub prompted: bool,
    /// True when `saved_enabled != running_enabled` (a restart is needed).
    pub restart_required: bool,
    /// True when a CLI flag or `FREENET_TELEMETRY_ENABLED` env var overrides
    /// `config.toml` for this process.
    pub overridden_by_cli_or_env: bool,
    /// True when the node has a telemetry controller wired.
    pub configurable: bool,
}

/// Closure returning the telemetry opt-in state for the dashboard.
pub type TelemetryControlProvider =
    std::sync::Arc<dyn Fn() -> TelemetryControlSnapshot + Send + Sync>;

// Process-wide provider matching BANDWIDTH_CONTROL_PROVIDER and
// TRANSFER_TOTALS_PROVIDER (in multi-node test processes the last registered
// node wins; HTTP mutations still route per-node via ExportOpManagerHandle).
static TELEMETRY_CONTROL_PROVIDER: parking_lot::RwLock<Option<TelemetryControlProvider>> =
    parking_lot::RwLock::new(None);

/// Register the dashboard's telemetry control data source (#6516).
pub fn set_telemetry_control_provider(provider: TelemetryControlProvider) {
    *TELEMETRY_CONTROL_PROVIDER.write() = Some(provider);
}

/// Closure returning the persisted daily/monthly transfer totals for the dashboard.
pub type TransferTotalsProvider = std::sync::Arc<
    dyn Fn() -> crate::transport::transfer_totals::TransferTotalsSnapshot + Send + Sync,
>;

static TRANSFER_TOTALS_PROVIDER: parking_lot::RwLock<Option<TransferTotalsProvider>> =
    parking_lot::RwLock::new(None);

/// Register the dashboard's daily/monthly transfer totals data source (#6375).
pub fn set_transfer_totals_provider(provider: TransferTotalsProvider) {
    *TRANSFER_TOTALS_PROVIDER.write() = Some(provider);
}

static HOSTING_PROVIDER: parking_lot::RwLock<Option<HostingProvider>> =
    parking_lot::RwLock::new(None);

/// Register the dashboard's demand-driven hosting data source (piece A,
/// #4642). Replaces any previously-registered provider so multi-node
/// in-process harnesses can re-wire to the current node.
pub fn set_hosting_provider(provider: HostingProvider) {
    *HOSTING_PROVIDER.write() = Some(provider);
}

/// Replaceable storage for the subscription provider. Wrapped in a
/// `RwLock<Option<…>>` rather than `OnceLock` so multi-node in-process
/// harnesses can re-wire the dashboard to the live node — and so a
/// repeated wiring is loud (replaces the previous provider) rather than
/// silently retaining the first one set, which is precisely the
/// silent-mirror failure mode this refactor exists to remove.
static SUBSCRIPTION_PROVIDER: parking_lot::RwLock<Option<SubscriptionProvider>> =
    parking_lot::RwLock::new(None);

/// Store a reference to the Router for the dashboard.
pub fn set_router(router: Arc<parking_lot::RwLock<Router>>) {
    // OnceLock::set returns Err if already initialized; this is expected on repeated calls
    #[allow(clippy::let_underscore_must_use)]
    let _ = ROUTER.set(router);
}

/// Get the Router reference (if set).
pub(crate) fn get_router() -> Option<Arc<parking_lot::RwLock<Router>>> {
    ROUTER.get().cloned()
}

/// Register the dashboard's subscription data source. Replaces any
/// previously-registered provider so multi-node in-process harnesses
/// can re-wire to the current node.
pub fn set_subscription_provider(provider: SubscriptionProvider) {
    *SUBSCRIPTION_PROVIDER.write() = Some(provider);
}

/// Clear the subscription provider. Used by tests; not called from
/// production.
#[cfg(test)]
pub(crate) fn clear_subscription_provider() {
    *SUBSCRIPTION_PROVIDER.write() = None;
}

/// Tracked network connection status for diagnostic display.
pub struct NetworkStatus {
    pub gateway_failures: Vec<GatewayFailure>,
    pub connection_attempts: u32,
    pub listening_port: u16,
    /// The node listens on one specific IPv6 address ([`record_listening_ip`]).
    pub listens_on_ipv6_only: bool,
    pub started_at: Instant,
    /// Known gateway addresses for detecting gateway-only connections.
    pub gateway_addresses: HashSet<SocketAddr>,
    /// Active peer connections.
    pub connected_peers: Vec<ConnectedPeer>,
    /// When the current spell without any peer-to-peer connection began, as
    /// far as the gateway-only warning is concerned. Set when the node first
    /// becomes gateway-only (connected, every connection a gateway); cleared
    /// when it gains a peer-to-peer connection.
    ///
    /// Maintained by [`NetworkStatus::refresh_gateway_only_since`], which
    /// every mutation of `connected_peers` must call. Kept as its own
    /// timestamp because no property of the current connections can stand in
    /// for it: the age of the oldest connection is too old when a long-lived
    /// gateway link outlives the last peer, and too young when a gateway link
    /// is re-established.
    ///
    /// It SURVIVES a drop to zero connections, because a real reconnect is a
    /// disconnect followed by a connect: clearing it there would let a
    /// firewalled node whose one gateway link flaps stay "still joining"
    /// forever. It is restarted only if the node then stays disconnected for
    /// longer than the grace itself (see [`Self::gateway_only_outage_since`]),
    /// so a node that has been offline for a long stretch is treated as
    /// joining afresh. (Time spent suspended does not count: `Instant` is a
    /// monotonic clock that stops during sleep, so what is measured is the
    /// disconnected time while awake.)
    pub gateway_only_since: Option<Instant>,
    /// When the node dropped to zero connections while
    /// [`Self::gateway_only_since`] was set. `None` while connected.
    pub gateway_only_outage_since: Option<Instant>,
    /// Freenet version string.
    pub version: String,
    /// This node's ring location.
    pub own_location: Option<f64>,
    /// This node's externally observed address (as seen by peers).
    pub external_address: Option<SocketAddr>,
    /// Operation counters.
    pub op_stats: OperationStats,
    /// NAT traversal counters.
    pub nat_stats: NatStats,
    /// Terminal advertisement-consult counters (hosting redesign piece C).
    pub terminal_consult_stats: TerminalConsultStats,
    /// Eviction-retraction emission counters (#5059).
    pub hosting_retraction_stats: HostingRetractionStats,
    /// Streamed-transfer abort counters (large-contract failure isolation).
    pub stream_abort_stats: StreamAbortStats,
    /// Relayed-operation counters (routing/hosting attribution).
    pub relayed_op_stats: RelayedOpStats,
    /// Connect-event emission counters (firehose-retirement precursor).
    pub connect_emit_stats: ConnectEmitStats,
    /// Computed-upstream vs. stored-`is_upstream`-flag divergence counters
    /// (hosting redesign piece D, #4642 / #4671).
    pub upstream_divergence_stats: UpstreamDivergenceStats,
    /// Reconcile-controller SHADOW comparison counters, split PER SITE (hosting
    /// redesign keystone step-2, #4642). The FLIP is site-by-site, so each
    /// site's divergence must be separately gate-able — a single global tally
    /// would be dominated by the renewal set size and hide the other signals.
    ///
    /// `collapse`, `renewal`, `inbound_unsubscribe`, and `connection_drop` are
    /// the flipped reconcile-driven sites.
    pub reconcile_shadow_collapse: ReconcileShadowStats,
    pub reconcile_shadow_renewal: ReconcileShadowStats,
    pub reconcile_shadow_inbound_unsubscribe: ReconcileShadowStats,
    pub reconcile_shadow_connection_drop: ReconcileShadowStats,
    /// Bootstrap-acceptance-churn counters (#4787). See [`BootstrapChurnStats`].
    pub bootstrap_churn_stats: BootstrapChurnStats,
}

/// Bootstrap-acceptance-churn counters (issue #4787): a restarted node's
/// connection to a gateway lingers as transient, its TTL elapses,
/// and (if the onward CONNECT never promotes it) the underlying transport is
/// later reaped as a zombie by a separate, uninstrumented sweep — cycling the
/// joiner through repeated reconnects before it acquires real peers. These
/// counters are the "instrumentation before a fix" step the issue calls for:
/// they don't change acceptance behavior, only make the churn rate and the
/// time-to-bootstrap legible in production telemetry.
///
/// `transient_registered` / `transient_expired` / `promoted_to_ring` are
/// ACCEPTOR-side, monotonic lifetime totals, recorded at the four sites in
/// `p2p_protoc/connection_lifecycle.rs` that own the transient lifecycle. A
/// sustained high `transient_expired` : `promoted_to_ring` ratio is the churn
/// signature reported in the issue.
///
/// They are still not a clean partition of `transient_registered`: the #3113
/// recovery path (a slow CONNECT that completes after the transient TTL
/// elapsed, `handle_connect_peer`) increments BOTH
/// `transient_expired` (the TTL elapsed unpromoted) AND `promoted_to_ring` (it
/// promoted anyway) for the SAME connection. So `transient_expired +
/// promoted_to_ring` can exceed `transient_registered`, and a connection that
/// recovers this way is indistinguishable in these counters from one that is
/// genuinely lost and later reaped as a zombie (the zombie-reap sweep itself,
/// `p2p_protoc.rs`'s `drop_zombie_connection`, is not instrumented here) —
/// both increment `transient_expired` exactly once. Read the ratio as a churn
/// signal, not a strict recovered-vs-lost accounting.
///
/// The remaining fields are JOINER-side, recorded by `initial_join_procedure`
/// in `operations/connect.rs`. `time_to_min_connections` is set at most once
/// per process (the first time `open_connections()` reaches
/// `min_connections`), measured from [`mark_process_start`]; `None` means this
/// node has NOT bootstrapped yet, which is a distinct state from "no data" —
/// the exporter publishes `freenet.bootstrap.completed` as a 0/1 gauge so a
/// permanently-stuck joiner is visible rather than absent.
///
/// The four `startup_rounds_*` counters partition every below-threshold
/// iteration of the join loop by what that iteration actually DID, and stop
/// at the process's first real bootstrap (a later transient dip below
/// `min_connections` is ordinary post-startup churn, not startup). Splitting
/// them is what keeps them from degrading into a process-uptime proxy: a node
/// stuck below `min_connections` forever increments SOMETHING every ~4s no
/// matter how the counter is shaped, so the informative quantity is which one:
///
/// - `connect_issued_gateway` — dialled gateways this node was not yet
///   connected to. Ordinary bootstrap; a healthy joiner's first rounds.
/// - `connect_issued_routed` — every gateway transport was already up and the
///   node was still more than `gateways.len()` connections short, so CONNECTs
///   were routed THROUGH the connected gateways toward gap locations.
///   **This is the series that moves during the #4787 stall.** With
///   `min_connections = 25` and the 1–3 gateways a real deployment has, a
///   joiner whose gateway transports are up but which acquires no real peers
///   takes this branch on every round, for the whole multi-minute stall.
/// - `backoff_blocked` — issued nothing because every candidate gateway was
///   in exponential backoff.
/// - `no_target` — issued nothing for any other reason. Principally: all
///   gateways connected AND the node is within `gateways.len()` of the
///   threshold, so the routed-CONNECT branch above does not apply and the
///   round deliberately waits. This is NOT the #4787 acceptance-churn
///   signature — an earlier revision of this instrumentation documented it as
///   such, which would have had an operator watching a series that reads flat
///   zero for the entire stall. But do not read it as merely quiet either: a
///   node parked at, say, 24 of 25 connections matches this condition on
///   every round forever, so sustained growth here is its own kind of stall —
///   a joiner that has stopped issuing anything a few connections short of
///   the threshold.
///
/// ## Reading the routed counter
///
/// Sustained `connect_issued_routed` growth while `time_to_min_connections`
/// stays `None` (exported as `freenet.bootstrap.completed = 0`) identifies **a
/// joiner that never bootstrapped**. That is NECESSARY for the #4787 stall but
/// not SUFFICIENT, and the difference matters operationally: a network with
/// fewer than `min_connections` reachable peers, a node behind restrictive
/// NAT, and a node whose peers keep refusing for capacity all match the pair
/// permanently and identically. An alert built on it alone fires forever on
/// every node of a small network, gets muted, and then the real stall is
/// invisible — the same defect this instrumentation exists to fix, one level
/// up.
///
/// **The discriminator is `transient_registered` / `transient_expired` /
/// `promoted_to_ring`**, documented above. A high `transient_expired` :
/// `promoted_to_ring` ratio alongside climbing `connect_issued_routed` is
/// acceptance churn — connections are being made and lost, which is #4787.
/// Churn near zero with `connect_issued_routed` climbing means the CONNECTs
/// are simply not finding acceptable peers: too few peers, or unreachable
/// ones. Same routed counter, different fix.
///
/// Quantifying "sustained", so the guidance is implementable without
/// re-deriving it from this loop: a round takes `BASE_WAIT_SECS * 3` plus 0–2s
/// of jitter once the node holds any connection, so a joiner stuck in this
/// branch emits on the order of 900 routed rounds per hour, without bound. A
/// healthy joiner emits a few tens of them over the first minute or two and
/// then stops, because reaching `min_connections` ends the counting. More than
/// a few minutes of continued growth is the threshold worth alerting on.
#[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
pub struct BootstrapChurnStats {
    /// Counts transient tracking entries actually inserted, not call-site
    /// visits: the recording site branches on whether `try_register_transient`
    /// inserted a NEW entry, so a budget-exhausted refusal (nothing inserted)
    /// and a re-registration of an already-tracked address (nothing new
    /// inserted) do not inflate it.
    pub transient_registered: u64,
    /// Transient registrations whose TTL elapsed before the connection was
    /// promoted, whether it was still open then or had already closed.
    pub transient_expired: u64,
    /// Transient registrations refused because the address's source (IPv4
    /// address or IPv6 /64) already held its share of the budget.
    pub transient_source_refusals: u64,
    /// Unpromoted connections closed to admit a newcomer at the transient
    /// budget.
    pub transient_evictions: u64,
    /// Counts promotions the ring actually accepted — both promotion call
    /// sites gate on `Ring::add_connection`'s reported `added`, so a
    /// cap-rejected promotion attempt is not counted as a promotion.
    pub promoted_to_ring: u64,
    pub time_to_min_connections: Option<Duration>,
    /// Time from [`mark_process_start`] to the first moment this node held a
    /// ring connection (the first accepted `Ring::add_connection_reporting`),
    /// set at most once per process (#5858). Later drops back to zero
    /// connections do not reset it. `None` means no ring connection yet.
    /// Unlike `time_to_min_connections` this is not gated on reaching
    /// `min_connections`, so it isolates slow *first* contact from slow
    /// fill-out.
    pub time_to_first_ring_connection: Option<Duration>,
    /// Number of join CONNECTs (`join_ring_request` calls that reached the
    /// point of issuing a CONNECT: cached-peer reconnects, the join loop's
    /// gateway dials, and the zero-connection maintenance retry) issued before
    /// the first ring connection. NOT counted: the gateway version probe,
    /// lattice-probe CONNECTs and ring-acquisition CONNECTs (none of which is
    /// an attempt to get a first connection), `join_ring_request` calls
    /// refused before issuing (`UnwantedConnection`), and anything on a
    /// gateway node. Frozen once `time_to_first_ring_connection` is set, so it
    /// counts attempts and not process uptime. The attempt that produces the
    /// first connection is included (it was issued before the connection
    /// existed); attempts issued after that moment are not.
    pub connect_attempts_before_first_connection: u64,
    /// Below-threshold join-loop rounds that dialled gateways this node was
    /// not yet connected to.
    pub startup_rounds_connect_issued_gateway: u64,
    /// Below-threshold join-loop rounds that routed CONNECTs through
    /// already-connected gateways because every gateway transport was already
    /// up. Sustained growth with `time_to_min_connections == None` means this
    /// joiner never bootstrapped; the `transient_*` / `promoted_to_ring` ratio
    /// is what separates #4787 acceptance churn from simply having too few
    /// acceptable peers. See [`BootstrapChurnStats`].
    pub startup_rounds_connect_issued_routed: u64,
    /// Below-threshold join-loop rounds that issued nothing because every
    /// candidate gateway was in exponential backoff.
    pub startup_rounds_backoff_blocked: u64,
    /// Below-threshold join-loop rounds that issued nothing for any other
    /// reason — principally: every gateway is connected AND the node is within
    /// `gateways.len()` of the threshold, so the routed-CONNECT branch does
    /// not apply and the round deliberately waits for handshakes or pending
    /// reservations. Not the #4787 acceptance-churn signature (see
    /// `startup_rounds_connect_issued_routed`), but not benign either:
    /// sustained growth means a joiner parked a few connections short of the
    /// threshold and no longer issuing anything.
    pub startup_rounds_no_target: u64,
}

/// Why one below-bootstrap-threshold round of `initial_join_procedure` did or
/// did not issue CONNECTs (#4787). See [`BootstrapChurnStats`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartupRoundOutcome {
    /// CONNECTs were issued to gateways this node is not yet connected to.
    ConnectIssuedGateway,
    /// CONNECTs were routed through already-connected gateways toward gap
    /// locations, because every gateway transport is already up. The #4787
    /// stall signature — see [`BootstrapChurnStats`].
    ConnectIssuedRouted,
    /// Nothing issued: every candidate gateway was in exponential backoff.
    BackoffBlocked,
    /// Nothing issued for any other reason.
    NoTarget,
}

/// Per-node counters measuring how often the demand-driven-hosting **computed
/// upstream** (`Ring::most_keyward_hosting_neighbor`) disagrees with the stored
/// `is_upstream` interest flag at the site that still consults the flag
/// (`OpManager::send_unsubscribe_upstream`).
///
/// The reconcile-core keystone (#4642 piece D) replaces the stored flag — which
/// drifts under interest-sync gossip (#4671) — with the computed upstream. This
/// first, behavior-preserving step computes upstream in parallel and records
/// whether the two agree, so the flag's real-world drift rate is legible in
/// production telemetry (via `router_snapshot`) before the flag is deleted. The
/// stored flag still drives the actual decision; these counters observe only.
#[derive(Default)]
pub struct UpstreamDivergenceStats {
    /// Times the computed upstream was compared against the stored `is_upstream`
    /// flag (the denominator — one per `send_unsubscribe_upstream` call).
    pub comparisons: u64,
    /// Of those, the times the computed upstream DISAGREED with the stored flag
    /// (different peer, or one `Some`/the other `None`).
    pub divergences: u64,
}

/// Which decision site a reconcile shadow comparison came from. The FLIP is
/// site-by-site, so the counters are split per site (keystone step-2, #4642).
///
/// `Collapse` / `Renewal` are the maintenance sites; `InboundUnsubscribe` and
/// `ConnectionDrop` are single-aspect edge sites.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReconcileShadowSite {
    /// The interest-gated collapse. **FLIPPED (keystone P6, #4642):** the collapse
    /// DECISION is now DRIVEN by `OpManager::reconcile_wants_collapse` at the three
    /// teardown sites (maintenance-loop downstream-expiry, client-disconnect,
    /// inbound-unsubscribe), replacing the legacy ANY-downstream
    /// `Ring::should_unsubscribe_upstream`. The counter is retained but repurposed:
    /// `comparisons` counts collapse-gate decisions and `divergences`/`collapse`
    /// count the times the driven strict-farther gate DISAGREED with that legacy
    /// predicate — the "collapse diff" ship-gate falsifier (~0% in v0.2.93 shadow),
    /// not a shadow divergence. Recorded in `reconcile_wants_collapse`.
    Collapse,
    /// The subscription-renewal set (`Ring::contracts_needing_renewal`, driven
    /// by the recovery loop). **FLIPPED (keystone sub-task 3, #4642):** this site
    /// no longer records a shadow — it DRIVES (`OpManager::reconcile_wants_renewal`
    /// gates the renewal spawn). The counter is retained but its meaning shifted:
    /// `comparisons` now counts renewal-gate decisions, one per due contract per
    /// tick (before #5564, at most one batch per tick), and `divergences`/`renew`
    /// count the times the STRICT-farther interest gate SUPPRESSED a renewal the
    /// old ANY-downstream set would have done — the "renewal tracks active demand,
    /// not cache size" ship-gate falsifier (design §5a / #3763), not a divergence.
    Renewal,
    /// A downstream peer unsubscribed (`subscribe::handle_unsubscribe_inbound`):
    /// did that leave us not-in-use (strict-farther), i.e. should the controller
    /// tear down? **FLIPPED (keystone P6, #4642):** this collapse decision now
    /// DRIVES via `reconcile_wants_collapse` (passed this `site`). The counter is
    /// retained but repurposed like `Collapse`: it measures how often the driven
    /// strict-farther gate DISAGREED with the legacy `should_unsubscribe_upstream`
    /// predicate at THIS site (~0.00% in v0.2.93 shadow), not a shadow divergence.
    InboundUnsubscribe,
    /// A ring connection dropped (`OpManager::on_ring_connection_lost`): DRIVES a
    /// storm-safe PROMPT re-root via `reconcile_wants_reroot` /
    /// `spawn_prompt_reroots` (#4642 piece F flip). The counter is retained but
    /// repurposed like `Collapse`/`InboundUnsubscribe`: every drop-affected in-use
    /// candidate evaluated bumps the denominator and a driven prompt re-root sets
    /// `reroot_search`, so this reads as "of N candidates, K drove a prompt
    /// re-root", not a shadow divergence. Focused on `ReRootSearch`.
    ConnectionDrop,
}

/// Per-node counters for the reconcile-controller SHADOW comparison AT ONE SITE
/// (hosting redesign keystone step-2, #4642).
///
/// At each on-`main` hosting decision site the shadow wiring builds a
/// `ReconcileInputs` snapshot, computes what the pure `reconcile` controller
/// WOULD do, and compares it — BY SET MEMBERSHIP — to what the current code
/// actually does. These counters aggregate that comparison so the controller's
/// real-world divergence from today's scattered decisions is legible in
/// production telemetry (via `router_snapshot`) BEFORE any decision is flipped
/// to the controller. The current code still drives every decision; these
/// observe only. Held once PER SITE (`ReconcileShadowSite`) because the flip is
/// site-by-site and each site must be separately gate-able.
///
/// Volume-conscious: the decision sites increment these local counters
/// in-process (NO per-event telemetry emission); only the aggregate totals are
/// exported on the periodic snapshot cadence.
///
/// The per-action counters are SYMMETRIC-DIFFERENCE tallies: each counts the
/// comparisons in which that action was present in exactly one of the
/// {reconcile, actual} sets. Several classes diverge BY DESIGN and are field
/// evidence of the gap the keystone closes, NOT a health alarm — read them as
/// the reconcile-vs-today delta:
/// - `retract` / `reroot_search`: no on-`main` driver retracts on teardown or
///   re-roots on upstream loss.
/// - `renew` / `subscribe` / `unsubscribe`: the controller's strict
///   downstream-demand gate and lease-aware `Renew`-vs-`Subscribe` split
///   legitimately disagree with today's ANY-downstream, renew-everything path.
/// - `announce`: a subscribed, state-present, not-yet-advertised host.
///
/// RENEWAL-site reading: the recorded "actual" is what production did THIS TICK,
/// so a contract the loop SKIPPED or DEFERRED (banned, spam-backoff, already
/// pending) records `{}`. A `renew` / `subscribe` diff therefore also counts
/// contracts the controller would keep alive but production merely deferred this
/// tick — the intended per-tick reading, not a bug.
///
/// `retract_diffs` CAVEAT: `is_advertised`
/// (`NeighborHostingManager::is_hosted_locally`) IS cleared in production, by the
/// eviction funnel (`operations::retract_advertisement_for_evicted_contract`, and
/// the reclamation-side `on_contract_unhosted` behind it). What no on-`main`
/// driver does is retract on COLLAPSE/RENEWAL teardown — the sites these stats
/// shadow-compare — so a nonzero `retract_diffs` reflects that missing
/// site-local retraction, as intended, not a live-advertisement leak.
#[derive(Default, Clone, Copy)]
pub struct ReconcileShadowStats {
    /// Total shadow comparisons performed at this site (the denominator — one
    /// per decision site invocation).
    pub comparisons: u64,
    /// Of those, the comparisons whose reconcile action set differed from the
    /// actual behavior's set in ANY action class.
    pub divergences: u64,
    /// Per-action symmetric-difference tallies (action present in exactly one of
    /// the {reconcile, actual} sets).
    pub subscribe_diffs: u64,
    pub renew_diffs: u64,
    pub unsubscribe_diffs: u64,
    pub collapse_diffs: u64,
    pub announce_diffs: u64,
    pub retract_diffs: u64,
    pub reroot_search_diffs: u64,
}

/// Per-node counters for the terminal advertisement consult (invariant 5:
/// "findability is routing + on-demand advertisement").
///
/// A GET/SUBSCRIBE that routes to a terminus (closest peer it can reach,
/// can't route closer) consults the host-advertisements its neighbors sent
/// before returning NotFound. These scalars measure whether that consult
/// actually closes dead-ends. Per-node aggregate only — no per-contract
/// breakdown.
#[derive(Default)]
pub struct TerminalConsultStats {
    /// A terminus consulted its neighbor advertisements (one per terminus).
    pub attempts: u64,
    /// The consult found at least one advertised host to forward to.
    pub hits: u64,
    /// A consult forward resolved the request to Found/Subscribed.
    pub resolved_found: u64,
    /// A consult ran but the request still ended NotFound.
    pub still_not_found: u64,
}

/// Eviction-retraction emission counters (#5059).
///
/// The retraction that stops co-hosts fanning updates at an evicted contract is
/// emitted best-effort on the cap-2048 node-event channel, and the drop is logged
/// at `debug` — which is compiled out in release builds. A dropped retraction is
/// self-healing (the ~5-min full-set re-request replays `my_contracts`), but a
/// node under exactly the broadcast storm #5059 describes is when that channel is
/// most likely to be full, so without these the field cannot tell a slow heal from
/// a failed fix. Monotonic lifetime totals; the collector differences them.
#[derive(Default)]
pub struct HostingRetractionStats {
    /// Eviction retractions handed to the node-event channel.
    pub emitted: u64,
    /// Eviction retractions dropped because that channel refused them. Healed by
    /// the next interest-heartbeat full-set re-request; a sustained nonzero rate
    /// means evicted contracts stay advertised for up to one heartbeat interval.
    pub dropped: u64,
}

/// Delegate lane (`contract::delegate_lane`) and inter-delegate delivery
/// counters. Each is a client-visible loss that is otherwise only a log line:
/// a request the lane refused (its intake was full), a delegate run that
/// panicked on the lane (caught; the lane carries on), the lane task itself
/// dying (every later request falls back to the loop for the rest of the
/// process), and an inter-delegate message the hop dropped because its
/// target was mid-round-trip. Monotonic
/// lifetime totals; the collector differences them. Plain atomics rather
/// than fields under the `NETWORK_STATUS` lock: they are bumped once per
/// refused request, i.e. at flood rate, and must not take a global write lock
/// each time. Process-global, so in-process multi-node simulations share them
/// (they are telemetry only).
static DELEGATE_LANE_REFUSED: AtomicU64 = AtomicU64::new(0);
static DELEGATE_LANE_PANICS: AtomicU64 = AtomicU64::new(0);
static DELEGATE_LANE_DEATHS: AtomicU64 = AtomicU64::new(0);
static INTER_DELEGATE_DROPPED: AtomicU64 = AtomicU64::new(0);

/// Streamed-transfer (> 64 KB `streaming_threshold`) abort counters, aggregated
/// per-node so the large-contract failure class (~50% of large fetches were
/// failing) is legible in central telemetry WITHOUT a per-fragment or
/// per-transfer event stream. Recorded at the receiver stream-assembly abort
/// sites (transport `StreamHandle::assemble` for inactivity/cancelled; the GET
/// originator's `assemble_and_cache_stream` for claim-timeout/deserialize) and
/// the sender cwnd-wait abort site; read into `RouterSnapshotInfo` on the
/// existing snapshot cadence. All monotonic lifetime totals (the collector
/// differences them across the cadence). The `frac_*` fields are a
/// fragment-progress histogram bumped ONCE per receiver abort, bucketing how far
/// the transfer got before dying — the WHERE signal.
#[derive(Default)]
pub struct StreamAbortStats {
    /// Receiver aborts: no fragment arrived within the inactivity window.
    /// Recorded in transport `StreamHandle::assemble`, so this AGGREGATES across
    /// GET + PUT + UPDATE inbound streams (any op that assembles a streamed
    /// transfer), not GET fetches alone.
    pub recv_inactivity: u64,
    /// Receiver aborts: stream cancelled / connection closed mid-transfer.
    /// Like `recv_inactivity`, recorded in transport `StreamHandle::assemble`
    /// and therefore AGGREGATED across GET + PUT + UPDATE inbound streams.
    pub recv_cancelled: u64,
    /// Receiver aborts: the stream's bytes arrived below its minimum progress
    /// rate. Like `recv_inactivity`, recorded in transport
    /// `StreamHandle::assemble` and AGGREGATED across GET + PUT + UPDATE.
    pub recv_below_min_rate: u64,
    /// Receiver aborts: no inbound stream was ever claimed (claim timed out).
    /// GET-fetch-only: recorded in the GET originator's
    /// `assemble_and_cache_stream`, so PUT/UPDATE streams are not included.
    pub recv_claim_timeout: u64,
    /// Receiver aborts: bytes fully received but payload failed to deserialize
    /// or was structurally invalid (key mismatch / missing state).
    /// GET-fetch-only, same site as `recv_claim_timeout`.
    pub recv_deserialize: u64,
    /// Sender aborts: cwnd-wait timed out (ACKs stopped arriving) — the stream
    /// was failed rather than blocking the connection forever.
    pub send_cwnd: u64,
    /// Fragment-progress histogram, one bump per receiver abort: 0% received.
    pub frac_0: u64,
    /// Fragment-progress histogram: 100% received but still aborted (payload /
    /// deserialize failure after full receipt).
    pub frac_1: u64,
    /// Fragment-progress histogram: (0%, 50%) received.
    pub frac_lt50: u64,
    /// Fragment-progress histogram: [50%, 90%) received.
    pub frac_50_90: u64,
    /// Fragment-progress histogram: [90%, 100%) received.
    pub frac_ge90: u64,
}

/// Immutable copy of [`StreamAbortStats`] returned by [`stream_abort_counts`]
/// for the `Ring` snapshot task to mirror onto `RouterSnapshotInfo`.
#[derive(Clone, Copy, Default)]
pub struct StreamAbortSnapshot {
    pub recv_inactivity: u64,
    pub recv_cancelled: u64,
    pub recv_below_min_rate: u64,
    pub recv_claim_timeout: u64,
    pub recv_deserialize: u64,
    pub send_cwnd: u64,
    pub frac_0: u64,
    pub frac_1: u64,
    pub frac_lt50: u64,
    pub frac_50_90: u64,
    pub frac_ge90: u64,
}

/// Count of operations this node RELAYED (forwarded a request one hop toward its
/// key, as a routing intermediary — not the client originator). One increment
/// per relay-driver entry. Per-node monotonic totals for routing/hosting
/// attribution on the snapshot cadence; the collector differences them to see
/// how much traffic a peer relays vs. originates.
#[derive(Default)]
pub struct RelayedOpStats {
    pub gets: u64,
    pub puts: u64,
    pub subscribes: u64,
    pub updates: u64,
}

/// Count of connect telemetry events this node EMITTED to the collector, added
/// so the per-event `connect_connected` / `connect_rejected` stream can
/// eventually be replaced by these aggregate snapshot counters. Since #6707,
/// `accepts_emitted` counts newly established ring connections (`connect_connected`)
/// rather than `ConnectMsg::Response` messages, so it drops across that release
/// boundary. The per-event emission is NOT retired yet (a downstream dashboard
/// still consumes it; see the `TODO(follow-up)` at the increment site). Per-node
/// monotonic totals.
#[derive(Default)]
pub struct ConnectEmitStats {
    pub accepts_emitted: u64,
    pub rejects_emitted: u64,
}

/// A connected peer with metadata.
pub struct ConnectedPeer {
    pub address: SocketAddr,
    pub is_gateway: bool,
    pub location: Option<f64>,
    pub connected_since: Instant,
    pub peer_key_location: Option<PeerKeyLocation>,
}

/// Counters for each operation type: (success, failure).
#[derive(Debug, Clone, Default)]
pub struct OperationStats {
    pub gets: (u32, u32),
    pub puts: (u32, u32),
    pub updates: (u32, u32),
    pub subscribes: (u32, u32),
    /// Count of broadcast updates received via subscription streaming.
    /// These are push-based and don't have success/failure semantics.
    pub updates_received: u32,
    /// Summary-first PUT (#4642 step 3-bis): count + bytes shipped for the
    /// full-state case: no holder found, or a holder whose delta was about as
    /// large as the state (#6675). Full state ships hop-by-hop via the
    /// existing `PutMsg::Request` path. See [`record_put_bytes`].
    pub put_probe_new_contract: (u32, u64),
    /// Summary-first PUT: count + bytes shipped for the existing-mesh case
    /// (holder found; only a `StateDelta` ships via `ProbeReconcile`). See
    /// [`record_put_bytes`].
    pub put_probe_existing_mesh_delta: (u32, u64),
}

/// Which path a summary-first PUT took (#4642 step 3-bis telemetry). See
/// [`record_put_bytes`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PutProbeCase {
    /// Full state ships hop-by-hop via the existing `PutMsg::Request` path:
    /// no holder was found along the probe route, or the holder's delta was
    /// about as large as the state (#6675).
    NewContract,
    /// A holder was found — only a `StateDelta` ships via `ProbeReconcile`.
    ExistingMeshDelta,
}

/// Maximum number of recent NAT attempts to track for rolling trend.
const NAT_RECENT_WINDOW: usize = 20;

/// NAT traversal attempt counters with rolling trend.
#[derive(Default)]
pub struct NatStats {
    pub attempts: u32,
    pub successes: u32,
    /// Recent NAT attempt results (bounded to last NAT_RECENT_WINDOW).
    /// `true` = success, `false` = failure.
    recent: VecDeque<bool>,
}

impl NatStats {
    /// Record a NAT attempt and update the rolling window.
    pub fn record(&mut self, success: bool) {
        self.attempts = self.attempts.saturating_add(1);
        if success {
            self.successes = self.successes.saturating_add(1);
        }
        if self.recent.len() >= NAT_RECENT_WINDOW {
            self.recent.pop_front();
        }
        self.recent.push_back(success);
    }

    /// Number of recent attempts in the rolling window.
    pub fn recent_attempts(&self) -> u32 {
        self.recent.len() as u32
    }

    /// Number of recent successes in the rolling window.
    pub fn recent_successes(&self) -> u32 {
        self.recent.iter().filter(|&&s| s).count() as u32
    }
}

/// Operation type for recording results and per-operation routing telemetry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[cfg_attr(test, derive(arbitrary::Arbitrary))]
pub enum OpType {
    Get,
    Put,
    Update,
    Subscribe,
}

impl OpType {
    pub fn as_str(&self) -> &'static str {
        match self {
            OpType::Get => "GET",
            OpType::Put => "PUT",
            OpType::Update => "UPDATE",
            OpType::Subscribe => "SUBSCRIBE",
        }
    }
}

impl std::fmt::Display for OpType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A recorded failure when connecting to a gateway.
pub struct GatewayFailure {
    pub address: SocketAddr,
    pub reason: FailureReason,
}

/// Classified reason for a gateway connection failure.
pub enum FailureReason {
    /// Protocol version mismatch between local node and gateway.
    VersionMismatch { local: String, gateway: String },
    /// NAT traversal failed (max connection attempts reached).
    NatTraversalFailed,
    /// Connection timed out.
    Timeout,
    /// This computer has no route to the address, so nothing was sent.
    NetworkUnreachable(String),
    /// Other transport-level failure.
    Other(String),
}

/// Initialize the global network status tracker.
///
/// `listening_port` is the node's UDP port, or 0 for a node that has none
/// because it never joins the network (`freenet local`).
///
/// In production `init()` runs exactly once, at node startup, on one of the
/// two mutually-exclusive bring-up paths (`run_local_node` or `run_node`),
/// so the first call installs the tracker. If it is called again — which in
/// practice only happens in this module's own unit tests, each of which
/// re-initializes the global with its own port/version — the new status is
/// written **in place** into the existing `RwLock` rather than dropped.
///
/// The previous implementation relied on `OnceLock::set`, which is
/// first-write-wins: a second `init()` silently became a no-op. Because the
/// `OnceLock` outlives any single test (it is process-global and cannot be
/// reset by the `TEST_GLOBAL_STATE_LOCK` the tests serialize on), every test
/// running after the first `init()` inherited the first test's
/// `NetworkStatus` — wrong version, leaked gateway failures, leaked op stats.
/// That made the test outcomes order-dependent: they passed in isolation but
/// failed intermittently under parallel execution. Overwriting in place makes
/// `init()` deterministically reset the tracker on every call.
///
/// This refreshes only the `NetworkStatus` value. The separately-registered
/// providers (`SUBSCRIPTION_PROVIDER`, `GOVERNANCE_PROVIDER`,
/// `RING_STATS_PROVIDER`, `ROUTER`) live in their own statics with their own
/// replace-on-set semantics and are intentionally left untouched here.
pub fn init(listening_port: u16, gateway_addrs: HashSet<SocketAddr>, version: String) {
    // Pin the process-start anchor if `main` didn't (library embeddings), so
    // the #4787 bootstrap-latency metric is measured from node start at worst
    // rather than from the moment the threshold happened to be crossed.
    mark_process_start();
    let status = NetworkStatus {
        gateway_failures: Vec::new(),
        connection_attempts: 0,
        listening_port,
        listens_on_ipv6_only: false,
        started_at: Instant::now(),
        gateway_addresses: gateway_addrs,
        connected_peers: Vec::new(),
        gateway_only_since: None,
        gateway_only_outage_since: None,
        version,
        own_location: None,
        external_address: None,
        op_stats: OperationStats::default(),
        nat_stats: NatStats::default(),
        terminal_consult_stats: TerminalConsultStats::default(),
        hosting_retraction_stats: HostingRetractionStats::default(),
        stream_abort_stats: StreamAbortStats::default(),
        relayed_op_stats: RelayedOpStats::default(),
        connect_emit_stats: ConnectEmitStats::default(),
        upstream_divergence_stats: UpstreamDivergenceStats::default(),
        reconcile_shadow_collapse: ReconcileShadowStats::default(),
        reconcile_shadow_renewal: ReconcileShadowStats::default(),
        reconcile_shadow_inbound_unsubscribe: ReconcileShadowStats::default(),
        reconcile_shadow_connection_drop: ReconcileShadowStats::default(),
        bootstrap_churn_stats: BootstrapChurnStats::default(),
    };
    #[cfg(test)]
    if TEST_SCOPE.with(|c| c.borrow().is_some()) {
        TEST_SCOPE.with(|c| *c.borrow_mut() = Some(Some(Arc::new(RwLock::new(status)))));
        return;
    }
    match NETWORK_STATUS.get() {
        // Already initialized: overwrite the existing tracker in place so
        // repeated `init()` calls are idempotent-overwrite rather than no-ops.
        Some(existing) => {
            if let Ok(mut guard) = existing.write() {
                *guard = status;
            }
        }
        // First call: install the tracker. A concurrent first-init race (two
        // threads both observing `None`) cannot occur in production — `init()`
        // is called exactly once, on a single linear startup path — and is
        // serialized by `TEST_GLOBAL_STATE_LOCK` in tests. If it ever did
        // occur, `set` picks exactly one winner and the loser's status (freshly
        // built, with no accumulated failures/peers/stats) is dropped. That is
        // the one window where the "every call overwrites" contract would not
        // hold, but it is unreachable by construction, so we don't pay to
        // recover the loser's value here.
        None => {
            #[allow(clippy::let_underscore_must_use)]
            let _ = NETWORK_STATUS.set(Arc::new(RwLock::new(status)));
        }
    }
}

/// Record the address the node listens on. A socket on a specific IPv6 address
/// cannot send to IPv4 whatever the computer can do, so "no route" to a gateway
/// is then no sign that the computer lacks IPv4.
pub(crate) fn record_listening_ip(ip: std::net::IpAddr) {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            s.listens_on_ipv6_only = ip.is_ipv6() && !ip.is_unspecified();
        }
    }
}

/// Check if an address is a known gateway.
pub fn is_known_gateway(addr: &SocketAddr) -> bool {
    status_cell().is_some_and(|s| {
        s.read()
            .is_ok_and(|status| status.gateway_addresses.contains(addr))
    })
}

/// How many of the most recent connection failures are kept, to bound memory.
pub const MAX_RECORDED_FAILURES: usize = 20;

/// Record a gateway connection failure with a classified reason.
pub fn record_gateway_failure(address: SocketAddr, reason: FailureReason) {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            s.connection_attempts = s.connection_attempts.saturating_add(1);
            // Track NAT failures
            if matches!(reason, FailureReason::NatTraversalFailed) {
                s.nat_stats.record(false);
            }
            s.gateway_failures.push(GatewayFailure { address, reason });
            if s.gateway_failures.len() > MAX_RECORDED_FAILURES {
                s.gateway_failures.remove(0);
            }
        }
    }
}

impl NetworkStatus {
    /// No peers, every gateway address is IPv4, and the last dial to each one
    /// dialled found no route: this computer has no IPv4 connection, so its
    /// firewall and router ports are beside the point (#3666).
    fn needs_missing_ipv4(&self) -> bool {
        let is_ipv4 = |addr: &SocketAddr| crate::transport::normalize_mapped_addr(*addr).is_ipv4();
        if self.listens_on_ipv6_only
            || !self.connected_peers.is_empty()
            || !self.gateway_addresses.iter().all(is_ipv4)
        {
            return false;
        }
        // Oldest first, so the last insert for an address is its latest dial.
        let unreachable: HashMap<SocketAddr, bool> = self
            .gateway_failures
            .iter()
            .filter(|f| self.gateway_addresses.contains(&f.address))
            .map(|f| {
                let no_route = matches!(f.reason, FailureReason::NetworkUnreachable(_));
                (f.address, no_route)
            })
            .collect();
        !unreachable.is_empty() && unreachable.values().all(|no_route| *no_route)
    }

    /// Bring [`Self::gateway_only_since`] in line with `connected_peers`.
    /// Call after every change to that list.
    fn refresh_gateway_only_since(&mut self, now: Instant) {
        if self.connected_peers.iter().any(|p| !p.is_gateway) {
            // A peer-to-peer connection: not gateway-only, nothing to time.
            self.gateway_only_since = None;
            self.gateway_only_outage_since = None;
        } else if self.connected_peers.is_empty() {
            // Disconnected. Keep the anchor and note when the outage began.
            if self.gateway_only_since.is_some() && self.gateway_only_outage_since.is_none() {
                self.gateway_only_outage_since = Some(now);
            }
        } else {
            // Gateway-only. A long outage in between starts the grace over; a
            // short one (a reconnect) does not.
            let long_outage = self.gateway_only_outage_since.is_some_and(|since| {
                now.saturating_duration_since(since).as_secs() >= GATEWAY_ONLY_GRACE_SECS
            });
            if self.gateway_only_since.is_none() || long_outage {
                self.gateway_only_since = Some(now);
            }
            self.gateway_only_outage_since = None;
        }
    }
}

/// Record a successful peer connection.
pub fn record_peer_connected(
    addr: SocketAddr,
    location: Option<f64>,
    peer_key_location: Option<PeerKeyLocation>,
) {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            // Remove any existing entry for this address
            s.connected_peers.retain(|p| p.address != addr);
            let is_gateway = s.gateway_addresses.contains(&addr);
            s.connected_peers.push(ConnectedPeer {
                address: addr,
                is_gateway,
                location,
                connected_since: Instant::now(),
                peer_key_location,
            });
            s.refresh_gateway_only_since(Instant::now());
            s.gateway_failures.clear();
        }
    }
}

/// Record a peer disconnection.
pub fn record_peer_disconnected(addr: SocketAddr) {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            s.connected_peers.retain(|p| p.address != addr);
            s.refresh_gateway_only_since(Instant::now());
        }
    }
    // Free the per-peer metrics slot so the bounded table doesn't accumulate
    // stale entries across the lifetime of long-running gateways. LRU
    // eviction in `record_per_peer` is the safety net; this is the
    // best-effort eager cleanup.
    TRANSPORT_METRICS.remove_peer(addr);
}

/// Record an operation result for the dashboard "Operations" panel.
///
/// # Required call sites
///
/// This is a manually-mirrored counter: every code path that delivers a
/// terminal client-visible op result MUST call this exactly once with
/// the matching outcome. Forgetting a call site silently rots the
/// counter (issue #4009 / #4010 prior incidents). Current writers:
///
/// - `operations/get/op_ctx_task.rs` `Done` arm (client-initiated GET;
///   success flag from `host_result.is_ok()`), its `Exhausted` arm
///   (records a failure — exhaustion publishes `NotFound`, having
///   delivered no state), AND `deliver_outcome`'s `InfrastructureError`
///   arm (records a failure — the `Unexpected`/`InfraError` terminal
///   outcomes publish a synthesized client `Err`). GET cannot fold the
///   success/exhaustion arms into an outcome-shape classifier the way
///   PUT/UPDATE do: a dead-end publishes `Ok(HostResponse::…NotFound)`,
///   so `matches!(Publish(Ok(_)))` would score it as a success (#4828).
/// - `operations/put/op_ctx_task.rs::deliver_outcome` (client-initiated
///   PUT; covers all `DriverOutcome` variants).
/// - `operations/subscribe/op_ctx_task.rs::deliver_outcome` (client-
///   initiated SUBSCRIBE; covers all `DriverOutcome` variants).
/// - `operations/update/op_ctx_task.rs::deliver_outcome` (client-
///   initiated UPDATE; covers all `DriverOutcome` variants).
///
/// `node.rs::report_result` is NOT a writer: the legacy `OpEnum` /
/// mediator path is gone (see `crates/core/CLAUDE.md`), every op runs a
/// task-per-tx driver, and its `Ok` branch has nothing left to report.
/// It was listed here until #4828 — a stale entry on the very doc this
/// section points auditors at.
///
/// Prefer the `deliver_outcome` funnel shape where the driver's outcome
/// type can express failure: it is the one that did NOT rot. Recording
/// in individual driver arms is how #4828 regrew #4009/#4010 on PUT —
/// the success arms carried a hardcoded `true` and every failure arm was
/// simply forgotten, making `op_stats.puts.1` unreachable. Each op's
/// call site is pinned by a source-scrape test in its `op_ctx_task.rs`
/// test module; those pins are the CI gate against the next migration
/// silently dropping the call.
///
/// Internal-only operations are intentionally NOT recorded; counting
/// them would inflate the user-facing counter with background traffic
/// (renewals fire every 2 minutes per active subscription, sub-op
/// SUBSCRIBE fires once per PUT/GET completion). Specifically:
///
/// - `operations/subscribe/op_ctx_task.rs::run_renewal_subscribe`
///   (subscription renewal driver, called from
///   `ring::connection_maintenance`).
/// - `operations/subscribe/op_ctx_task.rs::run_executor_subscribe`
///   (executor auto-subscribe, called from
///   `contract::executor::runtime`).
/// - Sub-operation SUBSCRIBE spawned by PUT/GET via
///   `Transaction::new_child_of` (gated in
///   `subscribe::op_ctx_task::deliver_outcome` by
///   `!client_tx.is_sub_operation()`).
/// - Sub-operation GET spawned by subscribe / executor
///   (`get::op_ctx_task::start_sub_op_get` returns through a oneshot
///   and never publishes via `result_router_tx`).
///
/// Audit: `grep -rn "record_op_result" crates/core/src/operations/`
/// must show coverage for every op type with a driver.
pub fn record_op_result(op_type: OpType, success: bool) {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            let counter = match op_type {
                OpType::Get => &mut s.op_stats.gets,
                OpType::Put => &mut s.op_stats.puts,
                OpType::Update => &mut s.op_stats.updates,
                OpType::Subscribe => &mut s.op_stats.subscribes,
            };
            if success {
                counter.0 = counter.0.saturating_add(1);
            } else {
                counter.1 = counter.1.saturating_add(1);
            }
        }
    }
}

/// Record a broadcast update that was received and actually changed local
/// state.
///
/// # Required call sites
///
/// Manually-mirrored counter. BOTH broadcast-apply drivers in
/// `operations/update/op_ctx_task.rs` must call this, each after its
/// `if !changed` early-return (a no-op re-broadcast is not a received
/// update):
///
/// - `drive_relay_broadcast_to` (`BroadcastTo` — every payload BELOW
///   `streaming_threshold`, i.e. the ordinary small-delta case).
/// - `drive_relay_broadcast_to_streaming` (`BroadcastToStreaming` —
///   payloads at/above the threshold, default 64 KB).
///
/// Until #4828 only the streaming twin recorded, so ordinary small deltas
/// — the normal River case — were invisible and an actively-receiving
/// subscriber showed 0 (`server/home_page/cards.rs` renders
/// `updates_received` as the ONLY UPDATE number for subscriber nodes).
/// Pinned by `both_broadcast_drivers_record_update_received`.
///
/// Distinct from [`record_relayed_update`], which counts relayed UPDATE
/// *requests* toward the key (`relayed_op_stats`) and deliberately does
/// NOT count broadcast fan-out.
pub fn record_update_received() {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            s.op_stats.updates_received = s.op_stats.updates_received.saturating_add(1);
        }
    }
}

/// Record a summary-first PUT probe outcome for the dashboard "Operations"
/// panel (#4642 step 3-bis falsifier): which path the originator took
/// (`case`) and how many bytes that path actually shipped.
///
/// Single call site: `operations::put::op_ctx_task::record_put_probe_outcome`,
/// which also feeds the matching `GlobalTestMetrics` counter from the same
/// call so the two cannot drift. The test counters split `NewContract` into
/// no-holder and large-delta (#6675); the dashboard bucket is their sum (see
/// `.claude/rules/bug-prevention-patterns.md`: manually-mirrored counters).
pub fn record_put_bytes(case: PutProbeCase, bytes: u64) {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            let counter = match case {
                PutProbeCase::NewContract => &mut s.op_stats.put_probe_new_contract,
                PutProbeCase::ExistingMeshDelta => &mut s.op_stats.put_probe_existing_mesh_delta,
            };
            counter.0 = counter.0.saturating_add(1);
            counter.1 = counter.1.saturating_add(bytes);
        }
    }
}

/// Record that a routing terminus consulted its neighbor advertisements
/// (hosting redesign piece C). One increment per terminus, regardless of
/// how many advertised hosts it then tries.
pub fn record_terminal_consult_attempt() {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            s.terminal_consult_stats.attempts = s.terminal_consult_stats.attempts.saturating_add(1);
        }
    }
}

/// Record that a consult found at least one advertised host to forward to.
pub fn record_terminal_consult_hit() {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            s.terminal_consult_stats.hits = s.terminal_consult_stats.hits.saturating_add(1);
        }
    }
}

/// Record that a consult forward resolved the request to Found/Subscribed.
pub fn record_terminal_consult_resolved_found() {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            s.terminal_consult_stats.resolved_found =
                s.terminal_consult_stats.resolved_found.saturating_add(1);
        }
    }
}

/// Record that a consult ran but the request still ended NotFound.
pub fn record_terminal_consult_still_not_found() {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            s.terminal_consult_stats.still_not_found =
                s.terminal_consult_stats.still_not_found.saturating_add(1);
        }
    }
}

/// Read the current terminal advertisement-consult counters (hosting redesign
/// piece C, #4646) for export to the `router_snapshot` telemetry event (#4658).
///
/// Returns `(attempts, hits, resolved_found, still_not_found)` — the four
/// per-node monotonic aggregates recorded by the consult sites — or `None`
/// before the `NETWORK_STATUS` singleton is initialized. `Ring` polls this on
/// the snapshot cadence and copies the values onto `RouterSnapshotInfo` so the
/// production findability baseline (dead-end decomposition) is legible in
/// central telemetry, not just the internal singleton / sim-only metrics.
pub fn terminal_consult_counts() -> Option<(u64, u64, u64, u64)> {
    let status = status_cell()?;
    let s = status.read().ok()?;
    let c = &s.terminal_consult_stats;
    Some((c.attempts, c.hits, c.resolved_found, c.still_not_found))
}

/// Record one eviction retraction accepted by the node-event channel (#5059).
pub fn record_hosting_retraction_emitted() {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            s.hosting_retraction_stats.emitted =
                s.hosting_retraction_stats.emitted.saturating_add(1);
        }
    }
}

/// Record one eviction retraction the node-event channel refused (#5059). The
/// interest-heartbeat full-set re-request heals it within one interval; a
/// sustained rate here means evicted contracts stay advertised that long.
pub fn record_hosting_retraction_dropped() {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            s.hosting_retraction_stats.dropped =
                s.hosting_retraction_stats.dropped.saturating_add(1);
        }
    }
}

/// Record one client delegate request the delegate lane refused; returns the
/// running total.
pub fn record_delegate_lane_refusal() -> u64 {
    DELEGATE_LANE_REFUSED.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1
}

/// Record one delegate run that panicked on the delegate lane (caught).
pub fn record_delegate_lane_panic() {
    DELEGATE_LANE_PANICS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
}

/// Record the delegate lane task exiting on a panic outside a run.
pub fn record_delegate_lane_death() {
    DELEGATE_LANE_DEATHS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
}

/// The lane-death total, readable before the singleton is initialized.
#[cfg(test)]
pub(crate) fn delegate_lane_deaths_total() -> u64 {
    DELEGATE_LANE_DEATHS.load(std::sync::atomic::Ordering::Relaxed)
}

/// Record one inter-delegate message dropped because its target was
/// mid-round-trip.
pub fn record_inter_delegate_dropped() {
    INTER_DELEGATE_DROPPED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
}

/// `(requests_refused, lane_panics, lane_deaths, inter_delegate_dropped)`
/// for the snapshot cadence; `None` before the singleton is initialized,
/// like its siblings.
pub fn delegate_lane_counts() -> Option<(u64, u64, u64, u64)> {
    status_cell()?;
    let load = |c: &AtomicU64| c.load(std::sync::atomic::Ordering::Relaxed);
    Some((
        load(&DELEGATE_LANE_REFUSED),
        load(&DELEGATE_LANE_PANICS),
        load(&DELEGATE_LANE_DEATHS),
        load(&INTER_DELEGATE_DROPPED),
    ))
}

/// `(emitted, dropped)` eviction-retraction totals for the snapshot cadence.
pub fn hosting_retraction_counts() -> Option<(u64, u64)> {
    let status = status_cell()?;
    let s = status.read().ok()?;
    let c = &s.hosting_retraction_stats;
    Some((c.emitted, c.dropped))
}

/// Bump the fragment-progress histogram bucket for one receiver abort.
/// `received`/`total` come from the stream handle; `None` (no handle, e.g. a
/// claim timeout) counts as 0% (`frac_0`).
fn bump_stream_frac(stats: &mut StreamAbortStats, received: Option<u32>, total: Option<u32>) {
    match (received, total) {
        (Some(r), Some(t)) if t > 0 => {
            if r == 0 {
                stats.frac_0 = stats.frac_0.saturating_add(1);
            } else if r >= t {
                stats.frac_1 = stats.frac_1.saturating_add(1);
            } else {
                // Integer-only bucketing avoids float rounding at the edges.
                let pct = (r as u64) * 100 / (t as u64);
                if pct < 50 {
                    stats.frac_lt50 = stats.frac_lt50.saturating_add(1);
                } else if pct < 90 {
                    stats.frac_50_90 = stats.frac_50_90.saturating_add(1);
                } else {
                    stats.frac_ge90 = stats.frac_ge90.saturating_add(1);
                }
            }
        }
        // No usable fragment counts (claim timeout, or total unknown): treat as
        // zero progress so every abort lands in exactly one bucket.
        _ => stats.frac_0 = stats.frac_0.saturating_add(1),
    }
}

/// Record a receiver stream-assembly abort: no fragment arrived within the
/// inactivity window. Called from the transport `StreamHandle::assemble` site
/// (covers both the GET originator and relay receive paths).
pub fn record_stream_recv_abort_inactivity(received: Option<u32>, total: Option<u32>) {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            s.stream_abort_stats.recv_inactivity =
                s.stream_abort_stats.recv_inactivity.saturating_add(1);
            bump_stream_frac(&mut s.stream_abort_stats, received, total);
        }
    }
}

/// Record a receiver stream-assembly abort: the stream was cancelled or the
/// connection closed mid-transfer.
pub fn record_stream_recv_abort_cancelled(received: Option<u32>, total: Option<u32>) {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            s.stream_abort_stats.recv_cancelled =
                s.stream_abort_stats.recv_cancelled.saturating_add(1);
            bump_stream_frac(&mut s.stream_abort_stats, received, total);
        }
    }
}

/// Record a receiver stream-assembly abort: the stream's bytes arrived below
/// its minimum progress rate. Called from the transport
/// `StreamHandle::assemble` site, like the inactivity abort, so it counts
/// once per consumer that assembled the stream (a stream read only through
/// a pipe is not counted); the per-stream decision count is the transport's
/// `EvictedBelowRate`.
pub fn record_stream_recv_abort_below_min_rate(received: Option<u32>, total: Option<u32>) {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            s.stream_abort_stats.recv_below_min_rate =
                s.stream_abort_stats.recv_below_min_rate.saturating_add(1);
            bump_stream_frac(&mut s.stream_abort_stats, received, total);
        }
    }
}

/// Record a receiver stream abort: no inbound stream was ever claimed (the
/// claim timed out); zero fragments observed.
pub fn record_stream_recv_abort_claim_timeout() {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            s.stream_abort_stats.recv_claim_timeout =
                s.stream_abort_stats.recv_claim_timeout.saturating_add(1);
            bump_stream_frac(&mut s.stream_abort_stats, None, None);
        }
    }
}

/// Record a receiver stream abort: all bytes arrived but the payload failed to
/// deserialize or was structurally invalid (key mismatch / missing state).
pub fn record_stream_recv_abort_deserialize(received: Option<u32>, total: Option<u32>) {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            s.stream_abort_stats.recv_deserialize =
                s.stream_abort_stats.recv_deserialize.saturating_add(1);
            bump_stream_frac(&mut s.stream_abort_stats, received, total);
        }
    }
}

/// Record a sender stream abort: cwnd-wait timed out (ACKs stopped arriving) and
/// the stream was failed rather than blocking the connection.
pub fn record_stream_send_abort_cwnd() {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            s.stream_abort_stats.send_cwnd = s.stream_abort_stats.send_cwnd.saturating_add(1);
        }
    }
}

/// Read the current streamed-transfer abort counters for export to the
/// `router_snapshot` telemetry event. `None` before the singleton is
/// initialized (i.e. always populated in production snapshots).
pub fn stream_abort_counts() -> Option<StreamAbortSnapshot> {
    let status = status_cell()?;
    let s = status.read().ok()?;
    let a = &s.stream_abort_stats;
    Some(StreamAbortSnapshot {
        recv_inactivity: a.recv_inactivity,
        recv_cancelled: a.recv_cancelled,
        recv_below_min_rate: a.recv_below_min_rate,
        recv_claim_timeout: a.recv_claim_timeout,
        recv_deserialize: a.recv_deserialize,
        send_cwnd: a.send_cwnd,
        frac_0: a.frac_0,
        frac_1: a.frac_1,
        frac_lt50: a.frac_lt50,
        frac_50_90: a.frac_50_90,
        frac_ge90: a.frac_ge90,
    })
}

/// Record that this node relayed (forwarded one hop) a GET request.
pub fn record_relayed_get() {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            s.relayed_op_stats.gets = s.relayed_op_stats.gets.saturating_add(1);
        }
    }
}

/// Record that this node relayed (forwarded one hop) a PUT request.
pub fn record_relayed_put() {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            s.relayed_op_stats.puts = s.relayed_op_stats.puts.saturating_add(1);
        }
    }
}

/// Record that this node relayed (forwarded one hop) a SUBSCRIBE request.
pub fn record_relayed_subscribe() {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            s.relayed_op_stats.subscribes = s.relayed_op_stats.subscribes.saturating_add(1);
        }
    }
}

/// Record that this node relayed (forwarded one hop) an UPDATE *request*
/// toward the contract key. Counts both `UpdateMsg::RequestUpdate` and its
/// large-payload variant `RequestUpdateStreaming` (the same logical relayed
/// request). Does NOT count `BroadcastTo` / `BroadcastToStreaming`: those are
/// update-mesh fan-out to interested co-hosts, not a request relayed one hop
/// toward the key, and counting them would conflate relay volume with fan-out
/// volume (one update -> N broadcasts).
pub fn record_relayed_update() {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            s.relayed_op_stats.updates = s.relayed_op_stats.updates.saturating_add(1);
        }
    }
}

/// Read the current relayed-operation counters for export to `router_snapshot`.
/// Returns `(gets, puts, subscribes, updates)` or `None` before the singleton
/// is initialized.
pub fn relayed_op_counts() -> Option<(u64, u64, u64, u64)> {
    let status = status_cell()?;
    let s = status.read().ok()?;
    let r = &s.relayed_op_stats;
    Some((r.gets, r.puts, r.subscribes, r.updates))
}

/// Record that a `connect_connected` telemetry event (a newly established ring
/// connection since #6707) was emitted to the collector.
pub fn record_connect_accept_emitted() {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            s.connect_emit_stats.accepts_emitted =
                s.connect_emit_stats.accepts_emitted.saturating_add(1);
        }
    }
}

/// Record that a `connect_rejected` telemetry event was emitted to the
/// collector (aggregate precursor to retiring the per-event firehose).
pub fn record_connect_reject_emitted() {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            s.connect_emit_stats.rejects_emitted =
                s.connect_emit_stats.rejects_emitted.saturating_add(1);
        }
    }
}

/// Read the current connect-event emission counters for export to
/// `router_snapshot`. Returns `(accepts_emitted, rejects_emitted)` or `None`
/// before the singleton is initialized.
pub fn connect_emit_counts() -> Option<(u64, u64)> {
    let status = status_cell()?;
    let s = status.read().ok()?;
    let c = &s.connect_emit_stats;
    Some((c.accepts_emitted, c.rejects_emitted))
}

/// Record that a gateway-side connection was registered as transient (not
/// yet added to ring topology) — issue #4787 instrumentation. Called from
/// the "Registered transient connection" site in
/// `p2p_protoc/connection_lifecycle.rs`.
pub fn record_bootstrap_transient_registered() {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            s.bootstrap_churn_stats.transient_registered = s
                .bootstrap_churn_stats
                .transient_registered
                .saturating_add(1);
        }
    }
}

/// Record that a transient connection's TTL elapsed before the onward
/// CONNECT promoted it — issue #4787 instrumentation. Counted whether the
/// connection is still open (it keeps its budget slot until it is promoted or
/// closed) or had already closed, as before slots were held. Called from the
/// "Transient connection past its TTL" site in
/// `p2p_protoc/connection_lifecycle.rs`.
pub fn record_bootstrap_transient_expired() {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            s.bootstrap_churn_stats.transient_expired =
                s.bootstrap_churn_stats.transient_expired.saturating_add(1);
        }
    }
}

/// Record that a transient registration was refused for its source's share
/// of the budget. Called from `ConnectionManager::register_transient`.
pub fn record_transient_source_refused() {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            s.bootstrap_churn_stats.transient_source_refusals = s
                .bootstrap_churn_stats
                .transient_source_refusals
                .saturating_add(1);
        }
    }
}

/// Record that an unpromoted connection was closed to admit a newcomer at the
/// transient budget. Called from `ConnectionManager::record_transient_eviction`.
pub fn record_transient_evicted() {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            s.bootstrap_churn_stats.transient_evictions = s
                .bootstrap_churn_stats
                .transient_evictions
                .saturating_add(1);
        }
    }
}

/// Record that a connection was promoted from transient to ring topology —
/// issue #4787 instrumentation. Called from the "connect_peer: promoted to
/// ring" site in `p2p_protoc/connection_lifecycle.rs`.
pub fn record_bootstrap_promoted_to_ring() {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            s.bootstrap_churn_stats.promoted_to_ring =
                s.bootstrap_churn_stats.promoted_to_ring.saturating_add(1);
        }
    }
}

/// Process-start anchor for the bootstrap-latency metric (#4787).
///
/// `Instant` has no "process start" constructor, so this is the earliest
/// instant the process is able to take. The `freenet` binary forces it on the
/// first line of `main` (via [`crate::mark_process_start`]), which makes
/// `freenet.bootstrap.time_to_min_connections_seconds` literally
/// time-from-process-start for real nodes — including config load, storage
/// open and every other startup step that can delay CONNECT. Anything
/// embedding the node as a library and never calling it gets the anchor
/// lazily at first touch, which [`init`] forces, i.e. node start rather than
/// process start.
static PROCESS_START: LazyLock<Instant> = LazyLock::new(Instant::now);

/// Pin the process-start anchor to *now*. Call as early as possible in
/// `main`; see [`PROCESS_START`].
pub fn mark_process_start() {
    LazyLock::force(&PROCESS_START);
}

/// Elapsed time since the process-start anchor (see [`PROCESS_START`]).
pub fn since_process_start() -> Duration {
    PROCESS_START.elapsed()
}

/// Record that this process has first reached `min_connections`, measured from
/// the [`PROCESS_START`] anchor (issue #4787 instrumentation, joiner-side).
///
/// Taking the elapsed time here rather than from a caller-supplied clock is
/// the point: the caller's own clock necessarily starts after the cached-peer
/// fast-reconnect path and after all node startup, so a successful cached
/// reconnect would report ~0s for a bootstrap that really took seconds.
///
/// Idempotent: only the first call per process has any effect, so a wobble
/// around the threshold does not overwrite the real bootstrap latency.
pub fn record_bootstrap_min_connections_reached() {
    if simulated_node() {
        return;
    }
    let elapsed = since_process_start();
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            if s.bootstrap_churn_stats.time_to_min_connections.is_none() {
                s.bootstrap_churn_stats.time_to_min_connections = Some(elapsed);
            }
        }
    }
}

/// Record that this process now holds its first ring connection (issue #5858
/// instrumentation), measured from the [`PROCESS_START`] anchor like
/// [`record_bootstrap_min_connections_reached`].
///
/// Called from every successful ring add on a non-gateway node (the caller
/// gates on `Ring::is_gateway`: a gateway's "first connection" is whenever a
/// joiner happens to dial it, which says nothing about join latency). Only the
/// first call per process has any effect, and once it is set later calls take
/// only the shared read lock. Not reset when connections later drop to zero: a
/// node that loses everything and rejoins is a reconnect, not a slow first
/// join.
pub fn record_bootstrap_first_ring_connection() {
    if simulated_node() {
        return;
    }
    let Some(status) = status_cell() else {
        return;
    };
    if status.read().is_ok_and(|s| {
        s.bootstrap_churn_stats
            .time_to_first_ring_connection
            .is_some()
    }) {
        return;
    }
    let elapsed = since_process_start();
    if let Ok(mut s) = status.write() {
        if s.bootstrap_churn_stats
            .time_to_first_ring_connection
            .is_none()
        {
            s.bootstrap_churn_stats.time_to_first_ring_connection = Some(elapsed);
        }
    }
}

/// Record one join CONNECT attempt (issue #5858 instrumentation): called from
/// `join_ring_request` just before it issues the CONNECT, on non-gateway nodes
/// only. Counted only until the first ring connection is recorded, so the
/// total is the number of attempts it took to get a first connection; once
/// that is set, calls take only the shared read lock.
pub fn record_bootstrap_connect_attempt() {
    if simulated_node() {
        return;
    }
    let Some(status) = status_cell() else {
        return;
    };
    if status.read().is_ok_and(|s| {
        s.bootstrap_churn_stats
            .time_to_first_ring_connection
            .is_some()
    }) {
        return;
    }
    if let Ok(mut s) = status.write() {
        let b = &mut s.bootstrap_churn_stats;
        if b.time_to_first_ring_connection.is_none() {
            b.connect_attempts_before_first_connection =
                b.connect_attempts_before_first_connection.saturating_add(1);
        }
    }
}

/// Whether the caller runs on a simulation thread (one with a current
/// simulation network name). The bootstrap figures and the external address
/// here describe this process's one real node; under plain `cargo test` the
/// in-lib simulations' nodes share the process and would otherwise write
/// them, breaking the tests that assert on them (#5858).
fn simulated_node() -> bool {
    crate::ring::topology_registry::get_current_network_name().is_some()
}

/// Record one below-threshold round of `initial_join_procedure`, classified by
/// what that round actually did (issue #4787 instrumentation, joiner-side).
/// See [`BootstrapChurnStats`] for why the classification is the measurement.
///
/// Not recorded for a simulated node (a thread with a current simulation
/// network name): the singleton describes this process's one real node, and
/// the join loops of simulations sharing a test process otherwise land in it,
/// which broke the `startup_rounds_*` tests under plain `cargo test`.
pub fn record_bootstrap_startup_round(outcome: StartupRoundOutcome) {
    if simulated_node() {
        return;
    }
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            let b = &mut s.bootstrap_churn_stats;
            let slot = match outcome {
                StartupRoundOutcome::ConnectIssuedGateway => {
                    &mut b.startup_rounds_connect_issued_gateway
                }
                StartupRoundOutcome::ConnectIssuedRouted => {
                    &mut b.startup_rounds_connect_issued_routed
                }
                StartupRoundOutcome::BackoffBlocked => &mut b.startup_rounds_backoff_blocked,
                StartupRoundOutcome::NoTarget => &mut b.startup_rounds_no_target,
            };
            *slot = slot.saturating_add(1);
        }
    }
}

/// Read the current bootstrap-churn counters for export to `router_snapshot`
/// (issue #4787). `None` before the singleton is initialized — which is what
/// distinguishes "no data" from a node that has simply never bootstrapped
/// (present, with `time_to_min_connections: None`).
pub fn bootstrap_churn_counts() -> Option<BootstrapChurnStats> {
    let status = status_cell()?;
    let s = status.read().ok()?;
    Some(s.bootstrap_churn_stats)
}

/// Count of this node's active connections that are to gateways (the
/// NAT-stranded fingerprint — a peer stuck on gateways only). Read from the
/// authoritative tracked `connected_peers` list. `None` before the singleton is
/// initialized.
pub fn connections_to_gateways() -> Option<u64> {
    let status = status_cell()?;
    let s = status.read().ok()?;
    Some(s.connected_peers.iter().filter(|p| p.is_gateway).count() as u64)
}

/// Record one computed-upstream vs. stored-`is_upstream`-flag comparison
/// (hosting redesign piece D, #4642 / #4671). Increments the `comparisons`
/// denominator every call and the `divergences` numerator when `diverged`.
///
/// Called from `OpManager::send_unsubscribe_upstream`, the site that still
/// consults the stored flag: it computes the upstream in parallel via
/// `Ring::most_keyward_hosting_neighbor` and reports whether the two disagree.
/// Behavior-preserving — the stored flag still drives the decision; this only
/// measures the flag's drift so it is legible in production telemetry before the
/// reconcile-core keystone deletes the flag.
pub fn record_upstream_divergence_comparison(diverged: bool) {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            s.upstream_divergence_stats.comparisons =
                s.upstream_divergence_stats.comparisons.saturating_add(1);
            if diverged {
                s.upstream_divergence_stats.divergences =
                    s.upstream_divergence_stats.divergences.saturating_add(1);
            }
        }
    }
}

/// Read the current computed-upstream vs. stored-flag divergence counters
/// (piece D, #4642 / #4671) for export to the `router_snapshot` telemetry event.
///
/// Returns `(comparisons, divergences)` — the per-node monotonic totals — or
/// `None` before the `NETWORK_STATUS` singleton is initialized. `Ring` polls this
/// on the snapshot cadence and copies the values onto `RouterSnapshotInfo` so the
/// stored-flag drift rate is visible in central telemetry, not just the internal
/// singleton, giving field evidence for the flag's removal.
pub fn upstream_divergence_counts() -> Option<(u64, u64)> {
    let status = status_cell()?;
    let s = status.read().ok()?;
    let d = &s.upstream_divergence_stats;
    Some((d.comparisons, d.divergences))
}

/// Record one reconcile-controller SHADOW comparison AT `site` (keystone
/// step-2, #4642).
///
/// Increments that site's `comparisons` denominator every call, its
/// `divergences` numerator when the reconcile action set differed from the
/// actual behavior's set in any action class, and each per-action tally whose
/// class was in the symmetric difference. Behavior-preserving — the current code
/// drives the decision; this only measures how far the controller WOULD diverge,
/// so the gap is legible in production telemetry ahead of the site-by-site flip.
pub fn record_reconcile_shadow_comparison(
    site: ReconcileShadowSite,
    divergence: ReconcileActionDivergence,
) {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            let r = match site {
                ReconcileShadowSite::Collapse => &mut s.reconcile_shadow_collapse,
                ReconcileShadowSite::Renewal => &mut s.reconcile_shadow_renewal,
                ReconcileShadowSite::InboundUnsubscribe => {
                    &mut s.reconcile_shadow_inbound_unsubscribe
                }
                ReconcileShadowSite::ConnectionDrop => &mut s.reconcile_shadow_connection_drop,
            };
            r.comparisons = r.comparisons.saturating_add(1);
            if divergence.any() {
                r.divergences = r.divergences.saturating_add(1);
            }
            if divergence.subscribe {
                r.subscribe_diffs = r.subscribe_diffs.saturating_add(1);
            }
            if divergence.renew {
                r.renew_diffs = r.renew_diffs.saturating_add(1);
            }
            if divergence.unsubscribe {
                r.unsubscribe_diffs = r.unsubscribe_diffs.saturating_add(1);
            }
            if divergence.collapse {
                r.collapse_diffs = r.collapse_diffs.saturating_add(1);
            }
            if divergence.announce {
                r.announce_diffs = r.announce_diffs.saturating_add(1);
            }
            if divergence.retract {
                r.retract_diffs = r.retract_diffs.saturating_add(1);
            }
            if divergence.reroot_search {
                r.reroot_search_diffs = r.reroot_search_diffs.saturating_add(1);
            }
        }
    }
}

/// A copy of all per-site reconcile-controller SHADOW counters, for export to
/// the `router_snapshot` telemetry event (keystone step-2, #4642).
#[derive(Clone, Copy)]
pub struct ReconcileShadowSnapshot {
    pub collapse: ReconcileShadowStats,
    pub renewal: ReconcileShadowStats,
    pub inbound_unsubscribe: ReconcileShadowStats,
    pub connection_drop: ReconcileShadowStats,
}

/// Read the per-site reconcile-controller SHADOW counters (keystone step-2,
/// #4642) for export to the `router_snapshot` telemetry event. Returns copies of
/// the per-node monotonic totals for every site, or `None` before the
/// `NETWORK_STATUS` singleton is initialized. `Ring` polls this on the snapshot
/// cadence and copies the values onto `RouterSnapshotInfo`.
pub fn reconcile_shadow_counts() -> Option<ReconcileShadowSnapshot> {
    let status = status_cell()?;
    let s = status.read().ok()?;
    Some(ReconcileShadowSnapshot {
        collapse: s.reconcile_shadow_collapse,
        renewal: s.reconcile_shadow_renewal,
        inbound_unsubscribe: s.reconcile_shadow_inbound_unsubscribe,
        connection_drop: s.reconcile_shadow_connection_drop,
    })
}

/// Record a NAT traversal attempt.
pub fn record_nat_attempt(success: bool) {
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            s.nat_stats.record(success);
        }
    }
}

/// Set this node's ring location.
pub fn set_own_location(location: f64) {
    if simulated_node() {
        return;
    }
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            s.own_location = Some(location);
        }
    }
}

/// Set this node's externally observed address (as reported by peers).
pub fn set_external_address(addr: SocketAddr) {
    // Not for a simulated node: an in-lib simulation's nodes would otherwise
    // overwrite this process's address and race
    // `test_set_own_addr_atomic_with_network_status`.
    if simulated_node() {
        return;
    }
    if let Some(status) = status_cell() {
        if let Ok(mut s) = status.write() {
            s.external_address = Some(addr);
        }
    }
}

/// Read this node's externally observed address.
///
/// Test-only accessor: production code reads `external_address` via
/// [`get_snapshot`]. Used by the `set_own_addr` TOCTOU regression test in
/// `connection_manager.rs` to verify `own_addr` and `external_address` stay
/// consistent under concurrent writers (issue #4172).
#[cfg(test)]
pub(crate) fn external_address() -> Option<SocketAddr> {
    status_cell().and_then(|status| status.read().ok().and_then(|s| s.external_address))
}

/// Process-wide serialization lock for tests that read or write the shared
/// `NETWORK_STATUS` global (directly, or indirectly via `set_external_address`
/// / `set_own_addr` / `try_set_own_addr`).
///
/// `NETWORK_STATUS` is process-global. Under `cargo test` (the project's
/// documented pre-commit command — see AGENTS.md) the whole lib-test binary
/// runs in ONE process with tests executing concurrently, so any two tests
/// touching this global race each other. CI's `cargo nextest` happens to mask
/// the race by giving every test its own process, but `cargo test` does not.
///
/// Every test in this crate that touches `NETWORK_STATUS` MUST acquire this
/// lock for its whole body, so the writes/reads are serialized under both
/// `cargo test` and `cargo nextest`. This lives at crate scope (not inside a
/// `mod tests`) precisely so tests in *other* modules — notably the
/// `set_own_addr` TOCTOU regression test in `connection_manager.rs` — can
/// share the exact same lock.
#[cfg(test)]
pub(crate) static TEST_GLOBAL_STATE_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

// --- Snapshot types for rendering ---

/// Snapshot of the current network status for rendering.
pub struct NetworkStatusSnapshot {
    pub failures: Vec<FailureSnapshot>,
    pub connection_attempts: u32,
    pub open_connections: u32,
    pub elapsed_secs: u64,
    pub listening_port: u16,
    pub version: String,
    pub own_location: Option<f64>,
    /// This node's externally observed address (as seen by peers).
    pub external_address: Option<SocketAddr>,
    pub peers: Vec<PeerSnapshot>,
    pub contracts: Vec<ContractSnapshot>,
    pub op_stats: OpStatsSnapshot,
    pub nat_stats: NatStatsSnapshot,
    /// True if every connection is to a gateway (no peer-to-peer connections)
    /// AND that has held for longer than [`GATEWAY_ONLY_GRACE_SECS`].
    ///
    /// The raw "all my peers are gateways" fact is deliberately not exposed:
    /// it is true of every node for a while after it joins, since a node's
    /// first connection is always a gateway, and rendering it as a warning
    /// told every new user their firewall was at fault.
    pub gateway_only_persisting: bool,
    /// No peers because every known gateway has only an IPv4 address and this
    /// computer has no IPv4 connection.
    pub needs_missing_ipv4: bool,
    /// Cumulative bytes uploaded (lifetime, never reset).
    pub bytes_uploaded: u64,
    /// Cumulative bytes downloaded (lifetime, never reset).
    pub bytes_downloaded: u64,
    /// Persisted calendar-day and calendar-month transfer totals (#6375).
    pub transfer_totals: crate::transport::transfer_totals::TransferTotalsSnapshot,
    /// Live upload bandwidth cap state for the local dashboard (#6375).
    pub bandwidth_control: BandwidthControlSnapshot,
    /// Telemetry opt-in state for the local dashboard (#6516).
    pub telemetry_control: TelemetryControlSnapshot,
    /// Upload and download rates over the last minute, oldest first, from
    /// the 1 Hz sampler of the two counters above. At most
    /// `bandwidth_history::MAX_SAMPLES` entries.
    pub bandwidth_history: Vec<crate::transport::bandwidth_history::RateSample>,
    /// Overall node health level for the "everything looks good" indicator.
    pub health: HealthLevel,
    /// Live ring-level statistics: connection count, hosted contracts.
    pub ring_stats: RingStatsSnapshot,
    /// Contract-handler fair-queue occupancy (#4917). Read from the queue's own
    /// gauge at snapshot time rather than mirrored into `NetworkStatus`, so it
    /// cannot drift from the canonical value the way a hand-maintained counter
    /// does (`.claude/rules/bug-prevention-patterns.md`, #4009 / #4010).
    pub fair_queue: crate::contract::FairQueueStats,
    /// Period transport metrics (current values, not reset on read).
    pub transport_snapshot: TransportSnapshot,
    /// How long ago the period counters in `transport_snapshot` were last
    /// reset. `None` (always, with telemetry off) means never: they cover the
    /// time since the node started, like `bytes_uploaded`.
    pub transport_period_age: Option<Duration>,
    /// Contract ban list (Phase 7, #4302). Drives the "N contracts on
    /// ban list" tile and the per-entry list in the dashboard's ban-list
    /// card. Read from the canonical `Ring::contract_ban_list` via the
    /// provider closure — no mirrored counter to rot. Empty when nothing
    /// is banned (the common case).
    pub ban_list: BanListSnapshot,
    /// Demand-driven hosting state (#4642): the capability-relative budgets
    /// plus the per-contract rows the subscriber-primary eviction sweep
    /// orders. Drives the "Demand-driven eviction" card. Read from the
    /// canonical hosting cache via the provider closure — no mirrored counter.
    pub hosting: HostingSnapshot,
    /// Contract-compile isolation is on but not running (the startup probe
    /// failed); contract code is compiled without the worker's limits.
    pub compile_isolation_degraded: bool,
    /// Whether the operator chose the compile isolation mode. A degraded
    /// default is not shown as a warning on the status page.
    pub compile_isolation_explicit: bool,
    /// Compile isolation is running, but compiles are being refused transiently
    /// because too little memory is left under the service limit.
    pub compile_isolation_refusing_for_memory: bool,
}

/// Snapshot of the contract ban list for the dashboard (#4302).
///
/// Carries only data the canonical `Ring::contract_ban_list` already
/// exposes: the live count, the per-entry list (key + reason + time
/// remaining), and the cumulative capacity-rejection counter. There is
/// no mirrored state — `get_snapshot` rebuilds this on every dashboard
/// request from the provider closure.
#[derive(Debug, Clone, Default)]
pub struct BanListSnapshot {
    /// Number of currently-banned contracts (`ContractBanList::len`).
    /// Drives the count tile.
    pub count: usize,
    /// Total bans rejected because the list was at `MAX_BANNED_CONTRACTS`
    /// capacity. A non-zero value tells operators the cap is being hit.
    pub capacity_rejected_total: u64,
    /// One entry per currently-banned contract.
    pub entries: Vec<BanListEntry>,
}

/// One row of [`BanListSnapshot`]: a banned contract, why it was banned,
/// and how long until the ban lifts.
#[derive(Debug, Clone)]
pub struct BanListEntry {
    /// `ContractInstanceId.to_string()` — the same string the dashboard's
    /// other contract panels render.
    pub instance_id: String,
    /// Why the contract is banned: governance-automatic vs operator-driven.
    pub reason: BanReasonSnapshot,
    /// Seconds until the ban automatically lifts (`expires_at - now`,
    /// clamped at zero). Rendered as a human-readable "Ns" / "Nm" string.
    pub expires_in_secs: u64,
}

/// Public mirror of the `pub(crate)` `ring::contract_ban_list::BanReason`,
/// so the snapshot stays decoupled from the ring-internal enum.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BanReasonSnapshot {
    /// Auto-flipped by the governance reaper after `BanTriggered`.
    AutoMad,
    /// Operator-driven via the CLI / config flag (#4274).
    Operator,
}

/// Overall health verdict for the node, synthesized from multiple signals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HealthLevel {
    /// Node has peer-to-peer connections and things are working.
    Healthy,
    /// Connected but degraded: still gateway-only after the joining grace
    /// period, or every NAT attempt failing over a meaningful sample.
    Degraded,
    /// Still joining: no connections yet, or connected only to gateways and
    /// still within [`GATEWAY_ONLY_GRACE_SECS`].
    Connecting,
    /// No connections after extended time, or version mismatch.
    Trouble,
}

/// A snapshot of a single failure for display.
pub struct FailureSnapshot {
    pub address: SocketAddr,
    pub reason_html: String,
}

/// Snapshot of a connected peer.
pub struct PeerSnapshot {
    pub address: SocketAddr,
    pub is_gateway: bool,
    pub location: Option<f64>,
    pub connected_secs: u64,
    pub peer_key_location: Option<PeerKeyLocation>,
    /// Cumulative bytes sent to this peer.
    pub bytes_sent: u64,
    /// Cumulative bytes received from this peer.
    pub bytes_received: u64,
}

/// Snapshot of a subscribed contract.
pub struct ContractSnapshot {
    pub key_short: String,
    pub key_full: String,
    /// `ContractKey.id().to_string()` — the 32-byte instance id.
    ///
    /// Surfaced so the dashboard can cross-reference this contract against
    /// `GovernanceSnapshot`, which is keyed by
    /// `ContractInstanceId::to_string()`.
    ///
    /// NOT distinct from `key_full`, despite what this comment claimed until
    /// 2026-08-21. `impl Display for ContractKey` delegates to
    /// `self.instance` and `ContractKey::id()` returns `&self.instance`, so
    /// `key.to_string()` and `key.id().to_string()` produce the SAME string
    /// and the code-hash half reaches neither. The old wording ("Distinct
    /// from `key_full` which carries the full ContractKey encoding") sent
    /// three separate readers of the contract detail page down the same wrong
    /// path — twice as a reported blocking bug, once as a fix for a case that
    /// cannot occur.
    ///
    /// The field still earns its place: it states the intent explicitly, and
    /// it keeps working if the Display impl ever changes. That equality is
    /// pinned by `contract_key_display_equals_its_instance_id` in
    /// `server/home_page.rs`, which fails if it stops holding.
    pub instance_id: String,
    pub subscribed_secs: u64,
    pub last_updated_secs: Option<u64>,
    /// Whether this node is genuinely receiving updates for the contract —
    /// the real per-contract freshness signal (`is_hosting` is NOT; only an
    /// active subscription keeps the cache fresh, PR #3699).
    pub is_receiving_updates: bool,
    /// Whether real demand pins the contract (local client subscription or a
    /// registered downstream subscriber).
    pub in_use: bool,
}

/// Snapshot of the demand-driven hosting cache (#4642) for the local-peer
/// dashboard: the capability-relative budgets plus the per-contract rows.
/// Retention is governed by the subscriber-primary sweep
/// (`ring/hosting/cache.rs::victim_order`) — fewest subscribers first, local
/// above downstream, `recency_seq` breaking ties. Default (all zeros, no
/// contracts) when the node hosts nothing yet or the provider is unset.
#[derive(Default, Clone)]
pub struct HostingSnapshot {
    /// Configured RAM-scaled byte budget for hosted contract state.
    pub budget_bytes: u64,
    /// Bytes currently used by hosted contract state. Headroom = budget - used.
    pub used_bytes: u64,
    /// Number of contracts currently in the hosting cache.
    pub contract_count: u64,
    /// Monotonic count of contracts evicted specifically for being over budget.
    pub budget_evictions_total: u64,
    /// Over-budget evictions whose victim had genuine repeat demand (read >= 2
    /// times). Should stay near zero; a rising value means the demand estimate
    /// is mis-ordering the working set (the #4338 miscalibration symptom).
    pub evictions_of_recently_read_total: u64,
    /// Per-contract Greedy-Dual rows in EVICTION order (the next victim under
    /// budget pressure is first). May be truncated by the renderer; the full
    /// count is `contract_count`.
    pub contracts: Vec<HostedContractEntry>,
    /// Aggregate on-disk bytes used by persisted contract state
    /// (`DiskUsageTracker::stats().state_bytes`, #4683). `None` until the
    /// disk tracker is configured and seeded (early startup) — distinct from
    /// `Some(0)`, which means seeded-and-empty.
    pub disk_state_bytes: Option<u64>,
    /// Allocated size of the storage backend's database directory (#5007).
    /// `disk_db_bytes - disk_state_bytes` is the database's dead space plus its
    /// overhead and any migration backup beside it. `None` until first measured.
    /// Reported only: NOT part of `disk_total_bytes` (#5853). Same seeded-gate
    /// semantics as `disk_state_bytes`.
    pub disk_db_bytes: Option<u64>,
    /// Aggregate on-disk bytes used by `*.wasm` code blobs. Same
    /// seeded-gate semantics as `disk_state_bytes`.
    pub disk_wasm_bytes: Option<u64>,
    /// Aggregate on-disk bytes used by the wasmtime compile cache. Same
    /// seeded-gate semantics as `disk_state_bytes`.
    pub disk_compile_cache_bytes: Option<u64>,
    /// Allocated size of the unpacked-webapp cache (#5007). Reported only: NOT
    /// part of `disk_total_bytes` (#5853). Same seeded-gate semantics.
    pub disk_webapp_cache_bytes: Option<u64>,
    /// Sum of `disk_state_bytes` + `disk_wasm_bytes` + `disk_compile_cache_bytes`
    /// plus stored contract parameters, which have no separate field — the
    /// aggregate the disk budget bounds. Same seeded-gate semantics.
    pub disk_total_bytes: Option<u64>,
    /// The aggregate disk budget the admission gate checks projected writes
    /// against (`HostingManager::disk_budget_bytes`, #4702). `None` while it
    /// is still `u64::MAX` — i.e. before the first 60s recompute installs a
    /// real value — so the panel can distinguish "not yet computed" from a
    /// genuine (if enormous) budget.
    pub disk_budget_bytes: Option<u64>,
    /// Resident-overhead budget (bytes, #5325/#5647): the memory hosted
    /// contracts may hold in RAM, `--hosting-mem-share` of the node's memory
    /// limit. A pressure axis independent of `budget_bytes`/`used_bytes`,
    /// which cover contract STATE bytes on disk. See
    /// `.claude/rules/hosting-invariants.md` invariant 3.
    pub resident_overhead_budget_bytes: u64,
    /// Bytes hosted contracts currently hold in RAM (#5647).
    pub resident_overhead_bytes: u64,
    /// Installed Tier-0 (unsubscribed) hosted-contract count ceiling.
    pub tier0_count_cap: u64,
    /// Current count of unsubscribed (Tier 0) hosted contracts.
    pub tier0_contract_count: u64,
    /// Monotonic evictions partitioned by dominant binding resource axis (#6636).
    pub evictions_by_axis: [u64; crate::ring::RESOURCE_AXIS_COUNT],
    /// Monotonic evictions partitioned by victim subscription tier
    /// `[Unsubscribed, DownstreamSubscribed, LocalSubscribed]`.
    pub evictions_by_tier: [u64; crate::ring::SUBSCRIPTION_TIER_COUNT],
    /// Latest Lagrangian dual shadow prices `[disk, mem, cpu, bw, msgs, tier0_count]` (#6636).
    pub shadow_prices: [f64; crate::ring::RESOURCE_AXIS_COUNT],
    /// Cumulative declined passive transit hosting offers (#4735, #6636).
    pub offer_declined_total: u64,
    /// Number of `!was_hosted` forwarded-GET samples seen by `P_alt(d)` (#6636).
    pub alt_retrievability_samples: u64,
    /// Prequential Brier skill score of `P_alt(d)` (`None` until warmed up).
    pub alt_retrievability_skill: Option<f64>,
}

/// One hosted contract's demand-driven eviction row for the dashboard.
#[derive(Clone)]
pub struct HostedContractEntry {
    /// Full contract-key string.
    pub key_full: String,
    /// Truncated key for display.
    pub key_short: String,
    //
    // `keep_score` / `predicted_demand` deliberately absent. They are the
    // demoted telemetry-only Greedy-Dual estimator, which eviction does not
    // read (see the "Demoted (telemetry-only) demand machinery" section of
    // `ring/hosting/cache.rs`). The dashboard was their only consumer, and it
    // presented them as the eviction ranking — describing a mechanism retired
    // by the subscriber-primary rework, while the rows were really ordered by
    // `recency_seq` (#4830). They remain on the cache-side
    // `HostingContractScore`; do NOT re-add them here without a consumer that
    // labels them as telemetry.
    //
    /// Per-contract memory cost (state bytes).
    pub size_bytes: u64,
    /// Read accesses (GET/SUBSCRIBE) observed over this entry's residency.
    pub read_count: u32,
    /// The entry's eviction recency clock — a per-run monotonic sequence.
    ///
    /// Reset by a real GET or PUT, and ALSO by `record_abandonment` when the
    /// contract loses its last subscriber (a deliberate grace period, so a
    /// just-unsubscribed contract is not evicted on a stale read accrued while
    /// it sat in the subscription tier). It is therefore NOT purely a
    /// last-access time, and must not be labelled as one.
    ///
    /// This is the field the cache actually sorts these rows by, and the only
    /// real eviction-ranking input available on the dashboard — the subscriber
    /// counts that outrank it are computed transiently during the sweep and
    /// are not carried in the snapshot. Rendered so the table is ordered by a
    /// column the reader can see.
    pub recency_seq: u64,
    /// Whether the over-budget sweep would actually consider this contract for
    /// eviction: NOT pinned by demand (`contract_in_use`). There is no longer a
    /// `min_ttl` age gate (dropped 2026-07-08). The renderer badges "next to
    /// evict" on the first eligible row, NOT the raw lowest-keep-score row — an
    /// in-use low-score contract is ordered last by the real sweep, so badging it
    /// would mislead the operator.
    pub eviction_eligible: bool,
}

/// Snapshot of operation stats. Each tuple is `(success_count, failure_count)`.
#[derive(Default)]
pub struct OpStatsSnapshot {
    pub gets: (u32, u32),
    pub puts: (u32, u32),
    pub updates: (u32, u32),
    pub subscribes: (u32, u32),
    /// Broadcast updates received via subscription streaming.
    pub updates_received: u32,
}

impl OpStatsSnapshot {
    /// Total number of operations (successes + failures across all types).
    pub fn total(&self) -> u32 {
        let sum = |pair: (u32, u32)| pair.0.saturating_add(pair.1);
        sum(self.gets)
            .saturating_add(sum(self.puts))
            .saturating_add(sum(self.updates))
            .saturating_add(sum(self.subscribes))
            .saturating_add(self.updates_received)
    }
}

/// Snapshot of NAT stats with rolling trend.
#[derive(Default)]
pub struct NatStatsSnapshot {
    pub attempts: u32,
    pub successes: u32,
    /// Recent attempts in the rolling window.
    pub recent_attempts: u32,
    /// Recent successes in the rolling window.
    pub recent_successes: u32,
}

/// NAT traversal attempts needed before "every one failed" is read as a
/// blocked port.
///
/// Individual hole-punch attempts fail routinely on a healthy node (the
/// failure list on the same page labels them "normal"), so a node whose first
/// attempt or two happened to fail used to be told, in red, "0/1 successful —
/// Port may be blocked". Below this the counts are shown without a verdict.
pub const NAT_MIN_ATTEMPTS_FOR_VERDICT: u32 = 5;

/// How long a node may be connected only to gateways before the dashboard
/// treats it as a reachability problem rather than a node still joining.
///
/// Every node is gateway-only from its first connection until its first
/// peer-to-peer one, and with no grace the dashboard greeted every fresh start
/// with an amber banner and "Firewall likely blocking incoming connections".
/// The same applies to a node that loses its last peer: it gets this long to
/// find another before being told its firewall is at fault.
///
/// Two minutes is a judgement, not a measurement. It is long enough that a
/// node joining normally is not warned, and short enough that a genuinely
/// unreachable node is told within one look at the page. Measuring the real
/// time-to-first-peer distribution is tracked in #5770.
pub const GATEWAY_ONLY_GRACE_SECS: u64 = 120;

impl NatStatsSnapshot {
    /// Every NAT traversal attempt has failed, over enough attempts for that
    /// to mean something. The one place this judgement is made: the health
    /// level, the status card, the favicon and the tab title all read it.
    pub fn looks_blocked(&self) -> bool {
        self.attempts >= NAT_MIN_ATTEMPTS_FOR_VERDICT && self.successes == 0
    }
}

/// Whether a node that became gateway-only at `since` has been that way long
/// enough, as of `now`, to warn about.
fn gateway_only_is_persisting(since: Option<Instant>, now: Instant) -> bool {
    since.is_some_and(|since| {
        now.saturating_duration_since(since).as_secs() >= GATEWAY_ONLY_GRACE_SECS
    })
}

/// Get a snapshot of the current network status for the dashboard.
pub fn get_snapshot() -> Option<NetworkStatusSnapshot> {
    snapshot_at(Instant::now())
}

/// [`get_snapshot`] as of `now`. Split out so a test can ask what the
/// dashboard shows some time from now without sleeping or constructing an
/// `Instant` in the past (which can underflow on a freshly booted machine).
pub(crate) fn snapshot_at(now: Instant) -> Option<NetworkStatusSnapshot> {
    let status = status_cell()?;
    // Call every registered provider BEFORE taking the NETWORK_STATUS read
    // guard. Providers lock ring/connection state (e.g. the ring-stats provider
    // takes `ConnectionManager::own_addr`), while `set_own_addr` holds that
    // lock and then takes the NETWORK_STATUS write lock. Calling them under
    // the guard is a lock-order inversion that deadlocks the node.
    // Read subscribed contracts from the registered provider, which in
    // production points at the canonical lease map in `HostingManager`.
    // Sort order is set inside the provider (most recently updated first;
    // never-updated entries fall to the end with a deterministic key
    // tie-break).
    let contracts: Vec<ContractSnapshot> = SUBSCRIPTION_PROVIDER
        .read()
        .as_ref()
        .map(|provider| {
            provider()
                .into_iter()
                .map(|c| {
                    let key_full = c.key.to_string();
                    let instance_id = c.key.id().to_string();
                    // Use char boundary for safe truncation (contract keys
                    // are base58/ASCII, but be defensive against future
                    // encoding changes).
                    let key_short = if key_full.chars().count() > 12 {
                        let trunc: String = key_full.chars().take(12).collect();
                        format!("{trunc}...")
                    } else {
                        key_full.clone()
                    };
                    ContractSnapshot {
                        key_short,
                        key_full,
                        instance_id,
                        subscribed_secs: c.subscribed_secs,
                        last_updated_secs: c.last_updated_secs,
                        is_receiving_updates: c.is_receiving_updates,
                        in_use: c.in_use,
                    }
                })
                .collect()
        })
        .unwrap_or_default();

    let ring_stats = RING_STATS_PROVIDER
        .read()
        .as_ref()
        .map(|provider| provider())
        .unwrap_or_default();

    let ban_list = BAN_LIST_PROVIDER
        .read()
        .as_ref()
        .map(|provider| provider())
        .unwrap_or_default();
    let hosting = HOSTING_PROVIDER
        .read()
        .as_ref()
        .map(|provider| provider())
        .unwrap_or_default();

    let s = status.read().ok()?;

    let has_version_mismatch = s
        .gateway_failures
        .iter()
        .any(|f| matches!(f.reason, FailureReason::VersionMismatch { .. }));
    let needs_missing_ipv4 = s.needs_missing_ipv4();
    let failures = s
        .gateway_failures
        .iter()
        .map(|f| FailureSnapshot {
            address: f.address,
            reason_html: match &f.reason {
                FailureReason::VersionMismatch { local, gateway } => {
                    version_mismatch_html(local, gateway)
                }
                FailureReason::NatTraversalFailed => {
                    let has_peer_connections = s.connected_peers.iter().any(|p| !p.is_gateway);
                    if has_peer_connections {
                        "<strong>NAT traversal failed</strong>: Could not connect to this \
                         peer. This is normal — not all NAT traversal attempts succeed."
                            .to_string()
                    } else if !s.connected_peers.is_empty() {
                        // Connected, but only to gateways. "Can't reach
                        // gateway" would be false here, and one failed attempt
                        // is not yet evidence of a blocked port.
                        format!(
                            "<strong>NAT traversal failed</strong>: Could not connect to \
                             this peer. If no peer connections succeed, check that UDP \
                             port <code>{}</code> is open in your firewall.",
                            s.listening_port
                        )
                    } else if has_version_mismatch || needs_missing_ipv4 {
                        // The banner gives the cause and the fix; advice about
                        // the port here would compete with it.
                        "<strong>NAT traversal failed</strong>: Can't reach gateway.".to_string()
                    } else {
                        format!(
                            "<strong>NAT traversal failed</strong>: Can't reach gateway. \
                             Check that UDP port <code>{}</code> is open in your firewall.",
                            s.listening_port
                        )
                    }
                }
                FailureReason::Timeout => {
                    "<strong>Connection timed out</strong>: Gateway did not respond.".to_string()
                }
                FailureReason::NetworkUnreachable(msg) | FailureReason::Other(msg) => {
                    format!("<strong>Connection failed</strong>: {}", html_escape(msg))
                }
            },
        })
        .collect();

    // Get per-peer transfer stats from transport metrics
    let per_peer_metrics: HashMap<SocketAddr, (u64, u64)> = TRANSPORT_METRICS
        .per_peer_snapshot()
        .into_iter()
        .map(|(addr, sent, recv)| (addr, (sent, recv)))
        .collect();

    let peers: Vec<PeerSnapshot> = s
        .connected_peers
        .iter()
        .map(|p| {
            let (sent, recv) = per_peer_metrics.get(&p.address).copied().unwrap_or((0, 0));
            PeerSnapshot {
                address: p.address,
                is_gateway: p.is_gateway,
                location: p.location,
                connected_secs: now.saturating_duration_since(p.connected_since).as_secs(),
                peer_key_location: p.peer_key_location.clone(),
                bytes_sent: sent,
                bytes_received: recv,
            }
        })
        .collect();

    let open_connections = peers.len() as u32;
    let gateway_only = open_connections > 0 && peers.iter().all(|p| p.is_gateway);
    let gateway_only_persisting =
        gateway_only && gateway_only_is_persisting(s.gateway_only_since, now);

    let elapsed_secs = now.saturating_duration_since(s.started_at).as_secs();
    let nat_stats = NatStatsSnapshot {
        attempts: s.nat_stats.attempts,
        successes: s.nat_stats.successes,
        recent_attempts: s.nat_stats.recent_attempts(),
        recent_successes: s.nat_stats.recent_successes(),
    };

    let health = if has_version_mismatch || (open_connections == 0 && elapsed_secs > 60) {
        HealthLevel::Trouble
    } else if open_connections == 0 {
        HealthLevel::Connecting
    } else if gateway_only_persisting || nat_stats.looks_blocked() {
        HealthLevel::Degraded
    } else if gateway_only {
        // Connected to a gateway and nothing else yet, within the grace: the
        // node is still joining. Not a problem, but not "connected to N
        // peers" either, since it has no peer-to-peer connection.
        HealthLevel::Connecting
    } else {
        HealthLevel::Healthy
    };

    let bytes_uploaded = TRANSPORT_METRICS.cumulative_bytes_sent();
    let bytes_downloaded = TRANSPORT_METRICS.cumulative_bytes_received();

    // Age first: see `period_age` for why the order matters.
    let transport_period_age = TRANSPORT_METRICS.period_age();
    let transport_snapshot = TRANSPORT_METRICS.read_snapshot();

    Some(NetworkStatusSnapshot {
        failures,
        connection_attempts: s.connection_attempts,
        open_connections,
        elapsed_secs,
        listening_port: s.listening_port,
        version: s.version.clone(),
        own_location: s.own_location,
        external_address: s.external_address,
        peers,
        contracts,
        op_stats: OpStatsSnapshot {
            gets: s.op_stats.gets,
            puts: s.op_stats.puts,
            updates: s.op_stats.updates,
            subscribes: s.op_stats.subscribes,
            updates_received: s.op_stats.updates_received,
        },
        nat_stats,
        gateway_only_persisting,
        needs_missing_ipv4,
        bytes_uploaded,
        bytes_downloaded,
        transfer_totals: TRANSFER_TOTALS_PROVIDER
            .read()
            .as_ref()
            .map(|p| p())
            .unwrap_or_default(),
        bandwidth_control: BANDWIDTH_CONTROL_PROVIDER
            .read()
            .as_ref()
            .map(|p| p())
            .unwrap_or_default(),
        telemetry_control: TELEMETRY_CONTROL_PROVIDER
            .read()
            .as_ref()
            .map(|p| p())
            .unwrap_or_default(),
        // Aged against the sampler's own clock, not `now`: the history is
        // timestamped by that clock, so a test passing a future `now` still
        // sees ages as of the present.
        bandwidth_history: crate::transport::bandwidth_history::BANDWIDTH_HISTORY.recent(),
        health,
        ring_stats,
        transport_snapshot,
        transport_period_age,
        ban_list,
        hosting,
        compile_isolation_degraded: compile_isolation_degraded(),
        compile_isolation_explicit: compile_isolation_explicit(),
        compile_isolation_refusing_for_memory: compile_isolation_refusing_for_memory(),
        // Read straight from the queue's gauge — no provider registration and
        // no mirrored counter to keep in sync (#4917).
        fair_queue: crate::contract::fair_queue_stats(),
    })
}

/// Longest peer-supplied version text that is logged or displayed.
const MAX_PEER_VERSION_TEXT_LEN: usize = 64;

/// True when `s` is a well-formed version string (pre-release and build
/// suffixes allowed) of bounded length, the only kind that may be placed into
/// a suggested install command.
fn is_well_formed_version(s: &str) -> bool {
    s.len() <= MAX_PEER_VERSION_TEXT_LEN && semver::Version::parse(s).is_ok()
}

/// Dashboard text for a version mismatch. The install command is only offered
/// when both versions are well-formed.
fn version_mismatch_html(local: &str, gateway: &str) -> String {
    if !(is_well_formed_version(local) && is_well_formed_version(gateway)) {
        return "<strong>Version mismatch</strong>: the gateway reported a version \
                this node could not read. Freenet normally updates itself; to update now, \
                run <code>freenet update</code>, or download the latest from \
                <a href=\"https://freenet.org/\">freenet.org</a>."
            .to_string();
    }
    let local = html_escape(local);
    let gateway = html_escape(gateway);
    format!(
        "<strong>Version mismatch</strong>: Your version: <code>{local}</code> \
         — Gateway requires: <code>{gateway}</code><br>\
         Freenet normally updates itself. To update now, run <code>freenet update</code>, \
         or download the latest from <a href=\"https://freenet.org/\">freenet.org</a>.<br>\
         If you built Freenet from source: <code>cargo install --force freenet --version {gateway}</code>"
    )
}

/// Classify a ConnectionError::TransportError string into a FailureReason.
pub fn classify_transport_error(error_msg: &str) -> FailureReason {
    if error_msg.contains("Version incompatibility") {
        // Parse versions from the TransportError::ProtocolVersionMismatch Display output:
        // "Version incompatibility with gateway\n  Your client version: {actual}\n  Gateway version: {expected}\n..."
        let local = error_msg
            .split("Your client version:")
            .nth(1)
            .and_then(|s| s.split('\n').next())
            .map(|s| s.trim().to_string())
            .unwrap_or_default();
        let gateway = error_msg
            .split("Gateway version:")
            .nth(1)
            .and_then(|s| s.split('\n').next())
            .map(|s| s.trim().to_string())
            .unwrap_or_default();
        if is_well_formed_version(&local) && is_well_formed_version(&gateway) {
            // "Update required" is only true when the remote is NEWER. The
            // transport layer already sends an older peer's refusal as a
            // different error, so this is a second guard: the banner must
            // never tell the user to install a version older than their own.
            let remote_is_newer = match (
                semver::Version::parse(&local),
                semver::Version::parse(&gateway),
            ) {
                (Ok(l), Ok(g)) => g > l,
                _ => false,
            };
            if remote_is_newer {
                FailureReason::VersionMismatch { local, gateway }
            } else {
                FailureReason::Other(format!(
                    "peer runs an incompatible version {gateway} (this node runs {local})"
                ))
            }
        } else {
            FailureReason::Other("version mismatch (version text not recognised)".to_string())
        }
    } else if error_msg.contains("max connection attempts reached") {
        FailureReason::NatTraversalFailed
    } else if error_msg.ends_with(&std::io::ErrorKind::NetworkUnreachable.to_string()) {
        // The kind of a failed handshake send, last in `UdpErrorKind::SendFailed`'s text.
        FailureReason::NetworkUnreachable(error_msg.to_string())
    } else {
        FailureReason::Other(error_msg.to_string())
    }
}

/// Minimal HTML escaping for untrusted error messages.
pub(crate) fn html_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

/// Format seconds as a human-readable relative time string.
pub(crate) fn format_duration(secs: u64) -> String {
    if secs < 60 {
        format!("{secs}s")
    } else if secs < 3600 {
        let m = secs / 60;
        let s = secs % 60;
        if s == 0 {
            format!("{m}m")
        } else {
            format!("{m}m {s}s")
        }
    } else {
        let h = secs / 3600;
        let m = (secs % 3600) / 60;
        if m == 0 {
            format!("{h}h")
        } else {
            format!("{h}h {m}m")
        }
    }
}

/// Format seconds as a human-readable "ago" string.
pub(crate) fn format_ago(secs: u64) -> String {
    if secs < 5 {
        "just now".to_string()
    } else {
        format!("{} ago", format_duration(secs))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{IpAddr, Ipv4Addr};

    // Tests that touch the shared NETWORK_STATUS global must hold the
    // crate-wide [`TEST_GLOBAL_STATE_LOCK`] (via `lock_global_state_for_test`,
    // which survives poison) to prevent interleaving with other tests running
    // in parallel. Tests that need exact state and stay on one thread also
    // open a `ScopedStatus`, because plenty of tests write the global without
    // holding the lock (#6365).

    #[test]
    fn test_classify_version_mismatch() {
        let msg = "Version incompatibility with gateway\n  Your client version: 0.1.133\n  Gateway version: 0.1.135\n  \n  To fix this, update your Freenet client:\n    cargo install --force freenet --version 0.1.135";
        let reason = classify_transport_error(msg);
        match reason {
            FailureReason::VersionMismatch { local, gateway } => {
                assert_eq!(local, "0.1.133");
                assert_eq!(gateway, "0.1.135");
            }
            FailureReason::NatTraversalFailed
            | FailureReason::Timeout
            | FailureReason::NetworkUnreachable(_)
            | FailureReason::Other(_) => panic!("Expected VersionMismatch"),
        }
    }

    /// The classifier parses the real Display text of a transport version
    /// mismatch, not a copy of it, so rewording that text fails here.
    #[test]
    fn test_classify_the_real_version_mismatch_text() {
        let error = crate::transport::TransportError::ProtocolVersionMismatch {
            expected: "0.2.150".into(),
            actual: "0.2.149".into(),
        };
        let message = crate::node::network_bridge::ConnectionError::from(error).to_string();
        match classify_transport_error(&message) {
            FailureReason::VersionMismatch { local, gateway } => {
                assert_eq!(local, "0.2.149");
                assert_eq!(gateway, "0.2.150");
            }
            FailureReason::NatTraversalFailed
            | FailureReason::Timeout
            | FailureReason::NetworkUnreachable(_)
            | FailureReason::Other(_) => panic!("expected VersionMismatch from {message:?}"),
        }
    }

    #[test]
    fn test_classify_version_mismatch_rejects_unrecognised_text() {
        let msg = "Version incompatibility with gateway\n  Your client version: 0.1.133\n  Gateway version: 0.1.135 --git https://example.invalid/x\n  \n";
        assert!(matches!(
            classify_transport_error(msg),
            FailureReason::Other(_)
        ));
        let msg = "Version incompatibility with gateway\n  Your client version: 0.1.133\n  Gateway version: \n";
        assert!(matches!(
            classify_transport_error(msg),
            FailureReason::Other(_)
        ));
    }

    #[test]
    fn test_version_mismatch_html_leads_with_self_update_not_cargo() {
        let html = version_mismatch_html("0.1.133", "0.1.135");
        let update = html.find("freenet update").expect("names `freenet update`");
        let cargo = html
            .find("cargo install")
            .expect("keeps the source-build note");
        assert!(update < cargo, "{html}");
        assert!(html.contains("normally updates itself"), "{html}");
        assert!(html.contains("https://freenet.org/"), "{html}");
        assert!(html.contains("built Freenet from source"), "{html}");

        let unreadable = version_mismatch_html("0.1.133", "not a version");
        assert!(unreadable.contains("freenet update"), "{unreadable}");
    }

    #[test]
    fn test_protocol_version_mismatch_text_points_to_self_update() {
        let msg = crate::transport::TransportError::ProtocolVersionMismatch {
            expected: "0.1.135".to_string(),
            actual: "0.1.133".to_string(),
        }
        .to_string();
        assert!(msg.contains("freenet update"), "{msg}");
        assert!(msg.contains("https://freenet.org/"), "{msg}");
        assert!(msg.contains("If you built Freenet from source"), "{msg}");
        assert!(!msg.contains("cargo install --force"), "{msg}");
        // The dashboard parses the leading lines of this text; keep them intact.
        match classify_transport_error(&msg) {
            FailureReason::VersionMismatch { local, gateway } => {
                assert_eq!((local.as_str(), gateway.as_str()), ("0.1.133", "0.1.135"));
            }
            FailureReason::NatTraversalFailed
            | FailureReason::Timeout
            | FailureReason::NetworkUnreachable(_)
            | FailureReason::Other(_) => panic!("expected VersionMismatch"),
        }
    }

    #[test]
    fn test_version_mismatch_html_omits_command_for_unrecognised_text() {
        let html = version_mismatch_html("0.1.133", "1.0.0 --git https://example.invalid/x");
        assert!(!html.contains("cargo install"));
        assert!(!html.contains("example.invalid"));
    }

    #[test]
    fn test_classify_version_mismatch_accepts_prerelease_and_rejects_overlong() {
        let msg = "Version incompatibility with gateway\n  Your client version: 0.1.133\n  Gateway version: 1.2.3-rc.1+b5\n  \n";
        match classify_transport_error(msg) {
            FailureReason::VersionMismatch { gateway, .. } => assert_eq!(gateway, "1.2.3-rc.1+b5"),
            FailureReason::NatTraversalFailed
            | FailureReason::Timeout
            | FailureReason::NetworkUnreachable(_)
            | FailureReason::Other(_) => panic!("expected VersionMismatch"),
        }
        let html = version_mismatch_html("0.1.133", "1.2.3-rc.1+b5");
        assert!(html.contains("cargo install --force freenet --version 1.2.3-rc.1+b5"));

        let long = format!("1.2.3-{}", "a".repeat(100));
        let msg = format!(
            "Version incompatibility with gateway\n  Your client version: 0.1.133\n  Gateway version: {long}\n  \n"
        );
        assert!(matches!(
            classify_transport_error(&msg),
            FailureReason::Other(_)
        ));
        assert!(!version_mismatch_html("0.1.133", &long).contains("cargo install"));
    }

    #[test]
    fn test_classify_nat_traversal() {
        let msg = "failed while establishing connection, reason: max connection attempts reached";
        let reason = classify_transport_error(msg);
        assert!(matches!(reason, FailureReason::NatTraversalFailed));
    }

    #[test]
    fn test_classify_other() {
        let msg = "some unknown error";
        let reason = classify_transport_error(msg);
        assert!(matches!(reason, FailureReason::Other(_)));
    }

    #[test]
    fn test_snapshot_without_init_returns_none() {
        // Without calling init(), get_snapshot returns None (in a fresh process).
        // Can't reliably test since OnceLock is global, but the function handles it.
        let _ = get_snapshot();
    }

    #[test]
    fn test_html_escape() {
        assert_eq!(html_escape("<script>"), "&lt;script&gt;");
        assert_eq!(html_escape("a&b"), "a&amp;b");
    }

    /// End-to-end for #4658: the terminal-consult record sites must feed the
    /// `terminal_consult_counts()` getter that `Ring` polls for the
    /// `router_snapshot` telemetry export. `init()` resets the counters, each
    /// `record_*` bumps its own field, and the getter returns them in
    /// `(attempts, hits, resolved_found, still_not_found)` order — so a wiring
    /// mistake (wrong field, dropped increment, transposed getter tuple) fails
    /// here rather than silently emitting zeros in production.
    #[test]
    fn terminal_consult_counts_reflect_recorded_events() {
        let _lock = lock_global_state_for_test();
        let _scope = ScopedStatus::new();
        // Fresh singleton state for a deterministic baseline (init overwrites
        // the process-global tracker in place, zeroing the consult counters).
        init(31337, HashSet::new(), "test".to_string());

        assert_eq!(
            terminal_consult_counts(),
            Some((0, 0, 0, 0)),
            "counters start at zero after init"
        );

        // Distinct counts per field so a transposition can't pass.
        record_terminal_consult_attempt();
        record_terminal_consult_attempt();
        record_terminal_consult_attempt();
        record_terminal_consult_hit();
        record_terminal_consult_hit();
        record_terminal_consult_resolved_found();
        record_terminal_consult_still_not_found();
        record_terminal_consult_still_not_found();
        record_terminal_consult_still_not_found();
        record_terminal_consult_still_not_found();

        assert_eq!(
            terminal_consult_counts(),
            Some((3, 2, 1, 4)),
            "getter returns (attempts, hits, resolved_found, still_not_found)"
        );
    }

    /// End-to-end for piece D (#4642 / #4671): the divergence record site must
    /// feed the `upstream_divergence_counts()` getter that `Ring` polls for the
    /// `router_snapshot` export. `comparisons` bumps every call, `divergences`
    /// only when `diverged`, and the getter returns them in
    /// `(comparisons, divergences)` order — so a dropped increment or transposed
    /// tuple fails here rather than silently emitting zeros in production.
    #[test]
    fn upstream_divergence_counts_reflect_recorded_events() {
        let _lock = lock_global_state_for_test();
        let _scope = ScopedStatus::new();
        // Fresh singleton state for a deterministic baseline (init overwrites
        // the process-global tracker in place, zeroing the counters).
        init(31337, HashSet::new(), "test".to_string());

        assert_eq!(
            upstream_divergence_counts(),
            Some((0, 0)),
            "counters start at zero after init"
        );

        // 5 comparisons, 2 of them divergent → distinct so a transposition fails.
        record_upstream_divergence_comparison(false);
        record_upstream_divergence_comparison(true);
        record_upstream_divergence_comparison(false);
        record_upstream_divergence_comparison(true);
        record_upstream_divergence_comparison(false);

        assert_eq!(
            upstream_divergence_counts(),
            Some((5, 2)),
            "getter returns (comparisons, divergences); every call bumps comparisons, \
             only diverged calls bump divergences"
        );
    }

    /// A simulated node's observed address stays out of the process singleton,
    /// which describes this process's one real node.
    #[test]
    fn simulated_node_external_address_is_not_recorded() {
        let _lock = lock_global_state_for_test();
        let _scope = ScopedStatus::new();
        init(31339, HashSet::new(), "test".to_string());
        let real: SocketAddr = "127.0.0.1:31339".parse().unwrap();
        set_external_address(real);
        crate::ring::topology_registry::set_current_network_name("status-isolation-addr");
        set_external_address("127.0.0.1:31340".parse().unwrap());
        crate::ring::topology_registry::clear_current_network_name();
        assert_eq!(external_address(), Some(real));
    }

    /// A simulated node's ring location stays out of the process singleton too.
    #[test]
    fn simulated_node_own_location_is_not_recorded() {
        let _lock = lock_global_state_for_test();
        let _scope = ScopedStatus::new();
        init(31340, HashSet::new(), "test".to_string());
        set_own_location(0.25);
        crate::ring::topology_registry::set_current_network_name("status-isolation-loc");
        set_own_location(0.75);
        crate::ring::topology_registry::clear_current_network_name();
        let snapshot = get_snapshot().expect("status initialized");
        assert_eq!(snapshot.own_location, Some(0.25));
    }

    /// A simulated node's join attempts, first ring connection and reaching
    /// min_connections stay out of the process singleton too.
    #[test]
    fn simulated_node_join_latency_is_not_recorded() {
        let _lock = lock_global_state_for_test();
        let _scope = ScopedStatus::new();
        init(31341, HashSet::new(), "test".to_string());
        crate::ring::topology_registry::set_current_network_name("status-isolation-join");
        record_bootstrap_connect_attempt();
        record_bootstrap_first_ring_connection();
        record_bootstrap_min_connections_reached();
        crate::ring::topology_registry::clear_current_network_name();
        let counts = bootstrap_churn_counts().expect("initialized");
        assert_eq!(counts.connect_attempts_before_first_connection, 0);
        assert_eq!(counts.time_to_first_ring_connection, None);
        assert_eq!(counts.time_to_min_connections, None);
    }

    /// A simulated node's join rounds stay out of the process singleton, so a
    /// simulation sharing the test process cannot add rounds to the
    /// `startup_rounds_*` tests' counts.
    #[test]
    fn simulated_node_startup_rounds_are_not_recorded() {
        let _lock = lock_global_state_for_test();
        let _scope = ScopedStatus::new();
        init(31338, HashSet::new(), "test".to_string());
        crate::ring::topology_registry::set_current_network_name("status-isolation");
        record_bootstrap_startup_round(StartupRoundOutcome::ConnectIssuedRouted);
        crate::ring::topology_registry::clear_current_network_name();
        let counts = bootstrap_churn_counts().expect("initialized");
        assert_eq!(counts.startup_rounds_connect_issued_routed, 0);
        record_bootstrap_startup_round(StartupRoundOutcome::ConnectIssuedRouted);
        let counts = bootstrap_churn_counts().expect("initialized");
        assert_eq!(counts.startup_rounds_connect_issued_routed, 1);
    }

    /// End-to-end for the bootstrap-acceptance-churn counters (#4787): each
    /// record function must feed the `bootstrap_churn_counts()` getter that
    /// `Ring` polls for the `router_snapshot` export. Distinct counts per
    /// field so a transposition can't pass; `time_to_min_connections` is
    /// asserted idempotent (only the FIRST call has effect).
    #[test]
    fn bootstrap_churn_counts_reflect_recorded_events() {
        let _lock = lock_global_state_for_test();
        let _scope = ScopedStatus::new();
        // Fresh singleton state for a deterministic baseline (init overwrites
        // the process-global tracker in place, zeroing the counters).
        init(31337, HashSet::new(), "test".to_string());

        assert_eq!(
            bootstrap_churn_counts(),
            Some(BootstrapChurnStats::default()),
            "counters start at zero/None after init"
        );

        record_bootstrap_transient_registered();
        record_bootstrap_transient_registered();
        record_bootstrap_transient_registered();
        record_bootstrap_transient_expired();
        record_bootstrap_transient_expired();
        record_transient_source_refused();
        record_transient_evicted();
        record_transient_evicted();
        record_bootstrap_promoted_to_ring();
        record_bootstrap_startup_round(StartupRoundOutcome::ConnectIssuedGateway);
        record_bootstrap_startup_round(StartupRoundOutcome::ConnectIssuedGateway);
        record_bootstrap_startup_round(StartupRoundOutcome::ConnectIssuedGateway);
        record_bootstrap_startup_round(StartupRoundOutcome::ConnectIssuedGateway);
        record_bootstrap_startup_round(StartupRoundOutcome::ConnectIssuedRouted);
        record_bootstrap_startup_round(StartupRoundOutcome::ConnectIssuedRouted);
        record_bootstrap_startup_round(StartupRoundOutcome::ConnectIssuedRouted);
        record_bootstrap_startup_round(StartupRoundOutcome::ConnectIssuedRouted);
        record_bootstrap_startup_round(StartupRoundOutcome::ConnectIssuedRouted);
        record_bootstrap_startup_round(StartupRoundOutcome::BackoffBlocked);
        record_bootstrap_startup_round(StartupRoundOutcome::BackoffBlocked);
        record_bootstrap_startup_round(StartupRoundOutcome::NoTarget);

        // Not yet bootstrapped: the getter must distinguish this from
        // "no data" — it returns `Some(..)` with a `None` latency.
        let before = bootstrap_churn_counts().expect("singleton is initialized");
        assert_eq!(
            before.time_to_min_connections, None,
            "time_to_min_connections is None until min_connections is reached"
        );

        record_bootstrap_min_connections_reached();
        let first = bootstrap_churn_counts()
            .expect("singleton is initialized")
            .time_to_min_connections
            .expect("recorded on the first call");
        // A second call must NOT overwrite the first — the real bootstrap
        // latency, not the latest wobble around the threshold.
        record_bootstrap_min_connections_reached();

        assert_eq!(
            bootstrap_churn_counts(),
            Some(BootstrapChurnStats {
                transient_registered: 3,
                transient_expired: 2,
                transient_source_refusals: 1,
                transient_evictions: 2,
                promoted_to_ring: 1,
                time_to_min_connections: Some(first),
                time_to_first_ring_connection: None,
                connect_attempts_before_first_connection: 0,
                startup_rounds_connect_issued_gateway: 4,
                startup_rounds_connect_issued_routed: 5,
                startup_rounds_backoff_blocked: 2,
                startup_rounds_no_target: 1,
            }),
            "each record function must feed its own field, and \
             time-to-min-connections is set on the FIRST call only"
        );
    }

    /// The bootstrap-latency clock must run from the process-start anchor, not
    /// from the moment the threshold is crossed — otherwise a fast cached-peer
    /// reconnect reports ~0s for a bootstrap that really took the whole
    /// startup. Pins that `record_bootstrap_min_connections_reached` reads
    /// [`since_process_start`] rather than starting a fresh clock.
    #[test]
    fn bootstrap_latency_measures_from_process_start_anchor() {
        let _lock = lock_global_state_for_test();
        let _scope = ScopedStatus::new();
        init(31338, HashSet::new(), "test".to_string());
        // The anchor is process-global and was forced no later than the first
        // `init()` in this test binary, so real elapsed time has accrued.
        let before = since_process_start();
        record_bootstrap_min_connections_reached();
        let recorded = bootstrap_churn_counts()
            .expect("singleton is initialized")
            .time_to_min_connections
            .expect("recorded");
        assert!(
            recorded >= before,
            "recorded latency {recorded:?} must be measured from the \
             process-start anchor (>= {before:?} observed just before the call), \
             not from a clock started at the call site"
        );
    }

    /// First-ring-connection latency (#5858): set exactly once, on the first
    /// call, measured from the process-start anchor; later calls (every new
    /// connection, including a rejoin after dropping to zero) never move it.
    /// The attempt counter counts up to that moment and then freezes, and both
    /// reach the OTEL scalar source that feeds the gauges.
    #[test]
    fn first_ring_connection_is_recorded_once_from_process_start() {
        let _lock = lock_global_state_for_test();
        let _scope = ScopedStatus::new();
        init(31339, HashSet::new(), "test".to_string());

        let b = bootstrap_churn_counts().expect("singleton is initialized");
        assert_eq!(b.time_to_first_ring_connection, None);
        assert_eq!(b.connect_attempts_before_first_connection, 0);

        record_bootstrap_connect_attempt();
        record_bootstrap_connect_attempt();
        record_bootstrap_connect_attempt();
        let b = bootstrap_churn_counts().expect("singleton is initialized");
        assert_eq!(
            b.connect_attempts_before_first_connection, 3,
            "each attempt before the first connection is counted"
        );
        assert_eq!(
            b.time_to_first_ring_connection, None,
            "attempts alone must not mark a connection"
        );

        // Real elapsed time has accrued on the process-global anchor; the
        // value must be measured from it, not from a clock started at the call.
        let before = since_process_start();
        record_bootstrap_first_ring_connection();
        let first = bootstrap_churn_counts()
            .expect("singleton is initialized")
            .time_to_first_ring_connection
            .expect("recorded on the first call");
        assert!(
            first >= before,
            "recorded {first:?} must be measured from the process-start anchor \
             (>= {before:?} observed just before the call)"
        );

        // A later connection (e.g. after a drop to zero and a rejoin) must not
        // overwrite it, and attempts after it are not "before the first".
        std::thread::sleep(Duration::from_millis(5));
        record_bootstrap_first_ring_connection();
        record_bootstrap_connect_attempt();
        let b = bootstrap_churn_counts().expect("singleton is initialized");
        assert_eq!(
            b.time_to_first_ring_connection,
            Some(first),
            "the first-connection latency is set once and never reset"
        );
        assert_eq!(
            b.connect_attempts_before_first_connection, 3,
            "the attempt count freezes at the first connection"
        );

        let scalars = otel_status_scalars().expect("singleton is initialized");
        assert_eq!(scalars.bootstrap_time_to_first_ring_connection, Some(first));
        assert_eq!(
            scalars.bootstrap_connect_attempts_before_first_connection, 3,
            "the OTEL scalar source must carry both fields"
        );
    }

    /// End-to-end for the per-site reconcile-controller SHADOW counters (keystone
    /// step-2, #4642): the record site must feed the `reconcile_shadow_counts()`
    /// getter that `Ring` polls for the `router_snapshot` export. `comparisons`
    /// bumps every call, `divergences` only when any action class diverged, each
    /// per-action tally bumps only when that class is in the symmetric
    /// difference, and — crucially — the two SITES are tallied INDEPENDENTLY (a
    /// collapse-site record must not bleed into the renewal-site counters). So a
    /// dropped increment, a mis-wired per-action field, or a crossed site fails
    /// here rather than silently emitting zeros in production.
    #[test]
    fn reconcile_shadow_counts_reflect_recorded_events() {
        use ReconcileShadowSite::*;
        let _lock = lock_global_state_for_test();
        let _scope = ScopedStatus::new();
        init(31337, HashSet::new(), "test".to_string());

        let z = reconcile_shadow_counts().expect("counters present after init");
        assert_eq!(
            (
                z.collapse.comparisons,
                z.renewal.comparisons,
                z.inbound_unsubscribe.comparisons,
                z.connection_drop.comparisons,
            ),
            (0, 0, 0, 0),
            "all sites start at zero after init"
        );

        // Collapse site: 2 comparisons, 1 diverging (retract-only gap).
        record_reconcile_shadow_comparison(Collapse, ReconcileActionDivergence::default());
        record_reconcile_shadow_comparison(
            Collapse,
            ReconcileActionDivergence {
                retract: true,
                ..Default::default()
            },
        );
        // Renewal site: 1 comparison, diverging (not-subscribed → Subscribe+Renew).
        record_reconcile_shadow_comparison(
            Renewal,
            ReconcileActionDivergence {
                subscribe: true,
                renew: true,
                ..Default::default()
            },
        );
        // Connection-drop site (an EDGE site): 1 comparison, diverging (reroot).
        record_reconcile_shadow_comparison(
            ConnectionDrop,
            ReconcileActionDivergence {
                reroot_search: true,
                ..Default::default()
            },
        );

        let c = reconcile_shadow_counts().expect("counters present");

        // Collapse site tallies only the collapse-site records.
        assert_eq!(c.collapse.comparisons, 2, "collapse site: every call bumps");
        assert_eq!(
            c.collapse.divergences, 1,
            "collapse site: one diverging call"
        );
        assert_eq!(c.collapse.retract_diffs, 1);
        assert_eq!(c.collapse.subscribe_diffs, 0);

        // Renewal site is independent — the collapse records must not bleed in.
        assert_eq!(
            c.renewal.comparisons, 1,
            "renewal site independent of collapse"
        );
        assert_eq!(c.renewal.subscribe_diffs, 1);
        assert_eq!(c.renewal.renew_diffs, 1);
        assert_eq!(c.renewal.retract_diffs, 0);

        // Connection-drop site is independent of the maintenance sites.
        assert_eq!(c.connection_drop.comparisons, 1);
        assert_eq!(c.connection_drop.reroot_search_diffs, 1);
        assert_eq!(c.connection_drop.renew_diffs, 0);
        // Sites never touched stay zero.
        assert_eq!(c.inbound_unsubscribe.comparisons, 0);
    }

    #[test]
    fn test_failure_snapshot_rendering() {
        let _lock = lock_global_state_for_test();
        let _scope = ScopedStatus::new();
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(1, 2, 3, 4)), 31337);

        // Test version mismatch rendering
        let reason = FailureReason::VersionMismatch {
            local: "0.1.1".to_string(),
            gateway: "0.1.2".to_string(),
        };
        init(31338, HashSet::new(), "0.1.0".to_string());
        record_gateway_failure(addr, reason);
        let snap = get_snapshot().unwrap();
        assert_eq!(snap.failures.len(), 1);
        assert!(snap.failures[0].reason_html.contains("Version mismatch"));
        assert!(snap.failures[0].reason_html.contains("0.1.1"));
    }

    fn status_addr(last: u8) -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 9, 8, last)), 31337)
    }

    fn connect_peer(addr: SocketAddr) {
        record_peer_connected(addr, None, None);
    }

    /// #3666: the page blames missing IPv4 only when that is what the dials
    /// found: no peers, only IPv4 gateways, and no route at the last dial to
    /// each. The error text is the transport's own.
    #[test]
    fn missing_ipv4_is_reported_only_when_every_gateway_needs_it() {
        let _lock = lock_global_state_for_test();
        let _scope = ScopedStatus::new();
        let (a, b) = (status_addr(1), status_addr(2));
        let v6: SocketAddr = "[2001:db8::1]:31337".parse().unwrap();
        let no_route = |addr| {
            let kind = std::io::ErrorKind::NetworkUnreachable;
            let error = crate::transport::TransportError::send_failed(addr, kind);
            let reason = classify_transport_error(&error.to_string());
            assert!(matches!(reason, FailureReason::NetworkUnreachable(_)));
            record_gateway_failure(addr, reason);
        };
        let reported = || get_snapshot().unwrap().needs_missing_ipv4;
        let start = |gateways: &[SocketAddr]| {
            init(
                31337,
                gateways.iter().copied().collect(),
                "0.2.164".to_string(),
            )
        };

        start(&[a, b]);
        assert!(!reported(), "nothing dialled yet");
        no_route(a);
        assert!(reported());
        record_gateway_failure(b, FailureReason::NatTraversalFailed);
        assert!(!reported(), "b was sent packets, so IPv4 works");
        no_route(b);
        assert!(reported(), "the last dial to each counts");
        connect_peer(a);
        assert!(!reported(), "connected");

        start(&[a, v6]);
        no_route(a);
        assert!(!reported(), "a gateway has IPv6, so IPv4 is not needed");

        start(&[a]);
        no_route(b);
        assert!(!reported(), "b is not a gateway");

        for (ip, expected) in [("::1", false), ("::", true), ("0.0.0.0", true)] {
            start(&[a]);
            record_listening_ip(ip.parse().unwrap());
            no_route(a);
            assert_eq!(reported(), expected, "listening on {ip}");
        }
    }

    /// Regression: an older peer refusing a node on the latest release was
    /// recorded as a version mismatch, so the dashboard said "update
    /// required" and offered a downgrade command.
    #[test]
    fn older_peer_refusal_is_not_a_version_mismatch() {
        let error = crate::transport::TransportError::PeerVersionOutdated {
            peer_version: "0.2.117".into(),
        };
        let message = crate::node::network_bridge::ConnectionError::from(error).to_string();
        assert!(!matches!(
            classify_transport_error(&message),
            FailureReason::VersionMismatch { .. }
        ));
        // Second guard: even the legacy mismatch text is not a mismatch when
        // the remote is older than us.
        let legacy = "Version incompatibility with gateway\n  Your client version: 0.2.164\n  Gateway version: 0.2.117\n  \n";
        match classify_transport_error(legacy) {
            FailureReason::Other(m) => assert!(m.contains("0.2.117")),
            FailureReason::VersionMismatch { .. }
            | FailureReason::NatTraversalFailed
            | FailureReason::NetworkUnreachable(_)
            | FailureReason::Timeout => panic!("older peer must not be a VersionMismatch"),
        }
    }

    #[test]
    fn newer_peer_requiring_update_is_still_a_version_mismatch() {
        let error = crate::transport::TransportError::ProtocolVersionMismatch {
            expected: "0.2.170".into(),
            actual: "0.2.164".into(),
        };
        let message = crate::node::network_bridge::ConnectionError::from(error).to_string();
        match classify_transport_error(&message) {
            FailureReason::VersionMismatch { local, gateway } => {
                assert_eq!(local, "0.2.164");
                assert_eq!(gateway, "0.2.170");
            }
            FailureReason::NatTraversalFailed
            | FailureReason::Timeout
            | FailureReason::NetworkUnreachable(_)
            | FailureReason::Other(_) => panic!("expected VersionMismatch from {message:?}"),
        }
    }

    #[test]
    fn older_peer_refusal_does_not_make_connected_node_trouble() {
        let _lock = lock_global_state_for_test();
        init(31340, HashSet::new(), "0.2.164".to_string());
        connect_peer(status_addr(1));
        // The real Display text of both errors an older peer's refusal can
        // arrive as: the dedicated variant, and the legacy mismatch text with
        // the remote older than us (the classifier guard).
        let refusals = [
            crate::transport::TransportError::PeerVersionOutdated {
                peer_version: "0.2.117".into(),
            },
            crate::transport::TransportError::ProtocolVersionMismatch {
                expected: "0.2.117".into(),
                actual: "0.2.164".into(),
            },
        ];
        for refusal in refusals {
            record_gateway_failure(
                status_addr(2),
                classify_transport_error(&refusal.to_string()),
            );
            let snap = get_snapshot().unwrap();
            assert_ne!(snap.health, HealthLevel::Trouble);
            assert!(!snap.failures[0].reason_html.contains("Version mismatch"));
            assert!(!snap.failures[0].reason_html.contains("cargo install"));
        }
    }

    #[test]
    fn test_format_duration() {
        assert_eq!(format_duration(0), "0s");
        assert_eq!(format_duration(45), "45s");
        assert_eq!(format_duration(60), "1m");
        assert_eq!(format_duration(90), "1m 30s");
        assert_eq!(format_duration(3600), "1h");
        assert_eq!(format_duration(3660), "1h 1m");
        assert_eq!(format_duration(7200), "2h");
    }

    #[test]
    fn test_format_ago() {
        assert_eq!(format_ago(2), "just now");
        assert_eq!(format_ago(30), "30s ago");
        assert_eq!(format_ago(120), "2m ago");
    }

    #[test]
    fn test_gateway_only_detection() {
        let _lock = lock_global_state_for_test();
        let _scope = ScopedStatus::new();
        let gw_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(5, 9, 111, 215)), 31337);
        let peer_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1)), 12345);
        init(31339, HashSet::new(), "0.1.148".to_string());

        let status = status_cell().unwrap();

        // Gateway-only: one gateway peer connected
        {
            let mut s = status.write().unwrap();
            s.gateway_addresses.insert(gw_addr);
            s.connected_peers.clear();
            s.gateway_failures.clear();
            s.connected_peers.push(ConnectedPeer {
                address: gw_addr,
                is_gateway: true,
                location: Some(0.5),
                connected_since: Instant::now(),
                peer_key_location: None,
            });
            s.gateway_only_since = None;
            s.gateway_only_outage_since = None;
            s.refresh_gateway_only_since(Instant::now());
        }
        // Read past the joining grace, where gateway-only counts as persisting.
        let later = Instant::now() + Duration::from_secs(GATEWAY_ONLY_GRACE_SECS + 5);
        let snap = snapshot_at(later).unwrap();
        assert!(snap.gateway_only_persisting);

        // Not gateway-only: add a non-gateway peer
        {
            let mut s = status.write().unwrap();
            s.connected_peers.push(ConnectedPeer {
                address: peer_addr,
                is_gateway: false,
                location: Some(0.3),
                connected_since: Instant::now(),
                peer_key_location: None,
            });
            s.refresh_gateway_only_since(Instant::now());
        }
        let snap = snapshot_at(later).unwrap();
        assert!(!snap.gateway_only_persisting);

        // Back to gateway-only: remove non-gateway peer
        {
            let mut s = status.write().unwrap();
            s.connected_peers.retain(|p| p.address != peer_addr);
            s.refresh_gateway_only_since(Instant::now());
        }
        // Gateway-only again, but only just: the grace restarts.
        assert!(!get_snapshot().unwrap().gateway_only_persisting);
        let snap = snapshot_at(later).unwrap();
        assert!(snap.gateway_only_persisting);

        // Cleanup
        {
            let mut s = status.write().unwrap();
            s.connected_peers.clear();
            s.refresh_gateway_only_since(Instant::now());
        }
    }

    #[test]
    fn test_op_stats_recording() {
        let _lock = lock_global_state_for_test();
        let _scope = ScopedStatus::new();
        init(31340, HashSet::new(), "0.1.148".to_string());

        // Reset op stats to avoid interference from other tests
        if let Some(status) = status_cell() {
            let mut s = status.write().unwrap();
            s.op_stats = OperationStats::default();
        }

        record_op_result(OpType::Get, true);
        record_op_result(OpType::Get, true);
        record_op_result(OpType::Get, false);
        record_op_result(OpType::Put, true);
        // Issue #4010: SUBSCRIBE / UPDATE counters were stuck at
        // zero because the drivers stopped recording outcomes.
        // Cover both op types and both outcomes (success + failure) so
        // the per-op tabulation is pinned end to end. The two
        // `OpType::Update, true` calls are intentional, not a copy
        // paste: we want the success counter to assert `2`, paired
        // with one failure for `1`.
        record_op_result(OpType::Subscribe, true);
        record_op_result(OpType::Subscribe, false);
        record_op_result(OpType::Update, true);
        record_op_result(OpType::Update, true);
        record_op_result(OpType::Update, false);

        let snap = get_snapshot().unwrap();
        assert_eq!(snap.op_stats.gets, (2, 1));
        assert_eq!(snap.op_stats.puts, (1, 0));
        assert_eq!(snap.op_stats.subscribes, (1, 1));
        assert_eq!(snap.op_stats.updates, (2, 1));
    }

    #[test]
    fn test_subscription_tracking_no_provider_wired() {
        // With no provider registered, `get_snapshot()` reports zero
        // subscribed contracts (rather than panicking).
        let _lock = lock_global_state_for_test();
        let _scope = ScopedStatus::new();
        init(31341, HashSet::new(), "0.1.148".to_string());
        clear_subscription_provider();
        let snap = get_snapshot().unwrap();
        assert!(snap.contracts.is_empty());
    }

    /// Regression test for the dashboard "Subscribed Contracts" panel.
    ///
    /// Pins the production wiring: when the subscription provider is
    /// registered and yields contracts, `get_snapshot().contracts`
    /// renders them with the same field shape (`key_short`, `key_full`,
    /// `subscribed_secs`, `last_updated_secs`) the dashboard template
    /// expects. The bug this PR fixed was a silent break in this
    /// path after the SUBSCRIBE migration stopped invoking the
    /// legacy mirror — without an end-to-end test, the same break
    /// could happen at the `set_subscription_provider` seam in a
    /// future refactor.
    #[test]
    fn test_subscription_provider_wired_renders_contracts() {
        use freenet_stdlib::prelude::{ContractCode, ContractInstanceId, ContractKey};

        let _lock = lock_global_state_for_test();
        let _scope = ScopedStatus::new();
        init(31350, HashSet::new(), "0.1.148".to_string());

        // Two contracts with deterministic keys; the base58 encoding is
        // long enough to exercise the >12-char truncation path.
        let code_hash = *ContractCode::from(vec![0u8; 32]).hash();
        let key_a = ContractKey::from_id_and_code(ContractInstanceId::new([0xAA; 32]), code_hash);
        let key_b = ContractKey::from_id_and_code(ContractInstanceId::new([0xBB; 32]), code_hash);
        let snapshot = vec![
            crate::ring::SubscribedContractSnapshot {
                key: key_a,
                subscribed_secs: 30,
                last_updated_secs: Some(5),
                is_receiving_updates: true,
                in_use: true,
            },
            crate::ring::SubscribedContractSnapshot {
                key: key_b,
                subscribed_secs: 30,
                last_updated_secs: None,
                is_receiving_updates: true,
                in_use: true,
            },
        ];
        set_subscription_provider(Arc::new(move || snapshot.clone()));

        let snap = get_snapshot().unwrap();
        assert_eq!(snap.contracts.len(), 2);
        assert_eq!(snap.contracts[0].key_full, key_a.to_string());
        assert_eq!(snap.contracts[0].subscribed_secs, 30);
        assert_eq!(snap.contracts[0].last_updated_secs, Some(5));
        // key_short should be truncated to the first 12 chars + ellipsis
        // for any base58-encoded ContractKey.
        assert!(snap.contracts[0].key_short.ends_with("..."));
        assert_eq!(snap.contracts[0].key_short.chars().count(), 15);

        // Replacing the provider must take effect immediately — the
        // OnceLock-style "first set wins" pattern would silently fail
        // multi-node test harnesses, exactly the failure mode this
        // refactor exists to remove.
        set_subscription_provider(Arc::new(Vec::new));
        let snap = get_snapshot().unwrap();
        assert!(snap.contracts.is_empty());

        clear_subscription_provider();
    }

    /// A node that has just connected to its first gateway is joining, not
    /// degraded. Only once that state has outlasted the grace period is it a
    /// reachability problem.
    #[test]
    fn gateway_only_is_degraded_only_after_the_joining_grace() {
        let _lock = lock_global_state_for_test();
        let _scope = ScopedStatus::new();
        let gw_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(5, 9, 111, 215)), 31337);
        let peer_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 9)), 12345);
        init(31346, HashSet::new(), "0.1.148".to_string());
        {
            let cell = status_cell().unwrap();
            let mut s = cell.write().unwrap();
            s.gateway_addresses.insert(gw_addr);
            s.connected_peers.clear();
            s.gateway_only_since = None;
            s.gateway_only_outage_since = None;
            s.gateway_failures.clear();
            s.nat_stats = NatStats::default();
        }
        let just_short = Duration::from_secs(GATEWAY_ONLY_GRACE_SECS - 1);
        let past_grace = Duration::from_secs(GATEWAY_ONLY_GRACE_SECS + 5);

        // Freshly connected to a gateway: joining, not a problem.
        let before_join = Instant::now();
        record_peer_connected(gw_addr, None, None);
        let joined = Instant::now();
        let snap = get_snapshot().unwrap();
        assert!(!snap.gateway_only_persisting);
        assert_eq!(snap.health, HealthLevel::Connecting);
        let snap = snapshot_at(before_join + just_short).unwrap();
        assert!(!snap.gateway_only_persisting);

        // Still gateway-only past the grace period: now it is a problem.
        let snap = snapshot_at(joined + past_grace).unwrap();
        assert!(snap.gateway_only_persisting);
        assert_eq!(snap.health, HealthLevel::Degraded);

        // Recording the gateway connection again must NOT restart the grace.
        // This happens in production without a disconnect in between (the
        // connection is recorded when the transport inserts it and again when
        // it is promoted into the ring), and the anchor is when the node
        // became gateway-only, not the age of any one connection record.
        // Asked at exactly the grace after `joined`, which is only satisfied
        // if the anchor is still at or before `joined`: an anchor moved to the
        // reconnect would be a moment short.
        record_peer_connected(gw_addr, None, None);
        assert!(
            snapshot_at(joined + Duration::from_secs(GATEWAY_ONLY_GRACE_SECS))
                .unwrap()
                .gateway_only_persisting
        );

        // A peer-to-peer connection clears it...
        record_peer_connected(peer_addr, None, None);
        let snap = snapshot_at(joined + past_grace).unwrap();
        assert!(!snap.gateway_only_persisting);
        assert_eq!(snap.health, HealthLevel::Healthy);

        // ...and losing that peer starts a NEW grace, even though the gateway
        // connection is by now long-lived. A node gets time to find another
        // peer before it is told its firewall is at fault.
        let before_loss = Instant::now();
        record_peer_disconnected(peer_addr);
        let lost_peer = Instant::now();
        let snap = snapshot_at(before_loss + just_short).unwrap();
        assert!(!snap.gateway_only_persisting);
        assert_eq!(snap.health, HealthLevel::Connecting);
        assert!(
            snapshot_at(lost_peer + past_grace)
                .unwrap()
                .gateway_only_persisting
        );

        record_peer_disconnected(gw_addr);
        assert!(
            !snapshot_at(lost_peer + past_grace)
                .unwrap()
                .gateway_only_persisting,
            "with no connections the node is not gateway-only, whatever the anchor says"
        );
    }

    /// A real reconnect is a disconnect followed by a connect. It must not
    /// restart the grace, or a firewalled node whose one gateway link flaps
    /// would be "still joining" forever; but an outage longer than the grace
    /// is a fresh start, so a node back from a long time offline is not warned
    /// at once.
    #[test]
    fn gateway_only_grace_survives_a_reconnect_but_not_a_long_outage() {
        let _lock = lock_global_state_for_test();
        let _scope = ScopedStatus::new();
        let gw_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(5, 9, 111, 215)), 31337);
        init(31348, HashSet::new(), "0.1.148".to_string());
        let status = status_cell().unwrap();
        let secs = Duration::from_secs;
        let t0 = Instant::now();
        // Drive the state machine at chosen instants. `record_peer_*` stamp
        // `Instant::now()`, so the list is edited directly and the refresh is
        // called with the time under test.
        let set_gateway_connected = |connected: bool, at: Instant| {
            let mut s = status.write().unwrap();
            s.gateway_addresses.insert(gw_addr);
            s.connected_peers.clear();
            if connected {
                s.connected_peers.push(ConnectedPeer {
                    address: gw_addr,
                    is_gateway: true,
                    location: None,
                    connected_since: at,
                    peer_key_location: None,
                });
            }
            s.refresh_gateway_only_since(at);
        };
        {
            let mut s = status.write().unwrap();
            s.connected_peers.clear();
            s.gateway_only_since = None;
            s.gateway_only_outage_since = None;
            s.gateway_failures.clear();
            s.nat_stats = NatStats::default();
        }
        let persisting = |at: Instant| snapshot_at(at).unwrap().gateway_only_persisting;

        // Gateway link flaps every 50s: up at 0, down at 50, up at 60, down at
        // 110, up at 115. No single connection lives long enough to reach the
        // grace, but the node has had no peer since t0.
        set_gateway_connected(true, t0);
        set_gateway_connected(false, t0 + secs(50));
        set_gateway_connected(true, t0 + secs(60));
        set_gateway_connected(false, t0 + secs(110));
        set_gateway_connected(true, t0 + secs(115));
        assert!(!persisting(t0 + secs(GATEWAY_ONLY_GRACE_SECS - 1)));
        assert!(
            persisting(t0 + secs(GATEWAY_ONLY_GRACE_SECS)),
            "a flapping gateway link must not keep restarting the grace"
        );

        // Now the node goes dark for longer than the grace, then reconnects.
        // That is a fresh join: the grace starts over from the reconnect.
        let down = t0 + secs(200);
        set_gateway_connected(false, down);
        let back = down + secs(GATEWAY_ONLY_GRACE_SECS + 30);
        set_gateway_connected(true, back);
        assert!(
            !persisting(back + secs(GATEWAY_ONLY_GRACE_SECS - 1)),
            "after a long outage the node gets the joining grace again"
        );
        assert!(persisting(back + secs(GATEWAY_ONLY_GRACE_SECS)));

        // The outage boundary: exactly the grace counts as long, one second
        // less does not.
        let reset_to_gateway_only_at = |at: Instant| {
            let mut s = status.write().unwrap();
            s.gateway_only_since = None;
            s.gateway_only_outage_since = None;
            drop(s);
            set_gateway_connected(true, at);
        };
        let t1 = back + secs(1_000);
        reset_to_gateway_only_at(t1);
        set_gateway_connected(false, t1 + secs(10));
        set_gateway_connected(true, t1 + secs(10 + GATEWAY_ONLY_GRACE_SECS - 1));
        assert!(
            persisting(t1 + secs(GATEWAY_ONLY_GRACE_SECS)),
            "an outage one second short of the grace is a reconnect, not a fresh start"
        );
        let t2 = t1 + secs(1_000);
        reset_to_gateway_only_at(t2);
        set_gateway_connected(false, t2 + secs(10));
        let back2 = t2 + secs(10 + GATEWAY_ONLY_GRACE_SECS);
        set_gateway_connected(true, back2);
        assert!(
            !persisting(back2 + secs(GATEWAY_ONLY_GRACE_SECS - 1)),
            "an outage of exactly the grace is a fresh start"
        );

        // Gateway-only, then a peer, then nothing, then gateway-only again: the
        // peer ended the old spell, so the new one starts at the reconnect.
        let t3 = t2 + secs(1_000);
        reset_to_gateway_only_at(t3);
        {
            let mut s = status.write().unwrap();
            s.connected_peers.push(ConnectedPeer {
                address: SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 10)), 1),
                is_gateway: false,
                location: None,
                connected_since: t3 + secs(20),
                peer_key_location: None,
            });
            s.refresh_gateway_only_since(t3 + secs(20));
            assert!(s.gateway_only_since.is_none());
        }
        set_gateway_connected(false, t3 + secs(30));
        assert!(
            status.read().unwrap().gateway_only_outage_since.is_none(),
            "an outage with no gateway-only spell running has nothing to time"
        );
        set_gateway_connected(true, t3 + secs(40));
        assert!(!persisting(t3 + secs(40 + GATEWAY_ONLY_GRACE_SECS - 1)));
        assert!(persisting(t3 + secs(40 + GATEWAY_ONLY_GRACE_SECS)));

        set_gateway_connected(false, t3 + secs(500));
        let mut s = status.write().unwrap();
        s.gateway_only_since = None;
        s.gateway_only_outage_since = None;
    }

    /// Single NAT traversal attempts fail routinely, so a node is not
    /// "degraded" until every attempt has failed over a real sample.
    #[test]
    fn nat_failures_degrade_health_only_over_a_real_sample() {
        let blocked = |attempts, successes| {
            NatStatsSnapshot {
                attempts,
                successes,
                ..Default::default()
            }
            .looks_blocked()
        };
        assert!(!blocked(0, 0));
        assert!(!blocked(1, 0));
        assert!(!blocked(NAT_MIN_ATTEMPTS_FOR_VERDICT - 1, 0));
        assert!(blocked(NAT_MIN_ATTEMPTS_FOR_VERDICT, 0));
        assert!(!blocked(NAT_MIN_ATTEMPTS_FOR_VERDICT * 10, 1));

        let _lock = lock_global_state_for_test();
        let _scope = ScopedStatus::new();
        let peer_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 7)), 12345);
        init(31347, HashSet::new(), "0.1.148".to_string());
        let status = status_cell().unwrap();
        {
            let mut s = status.write().unwrap();
            s.connected_peers.clear();
            s.gateway_failures.clear();
            s.nat_stats = NatStats::default();
            s.connected_peers.push(ConnectedPeer {
                address: peer_addr,
                is_gateway: false,
                location: Some(0.3),
                connected_since: Instant::now(),
                peer_key_location: None,
            });
        }

        record_nat_attempt(false);
        assert_eq!(get_snapshot().unwrap().health, HealthLevel::Healthy);

        for _ in 1..NAT_MIN_ATTEMPTS_FOR_VERDICT {
            record_nat_attempt(false);
        }
        assert_eq!(get_snapshot().unwrap().health, HealthLevel::Degraded);

        let mut s = status.write().unwrap();
        s.connected_peers.clear();
        s.nat_stats = NatStats::default();
    }

    #[test]
    fn test_nat_stats() {
        let _lock = lock_global_state_for_test();
        let _scope = ScopedStatus::new();
        init(31342, HashSet::new(), "0.1.148".to_string());

        // Reset NAT stats to avoid interference from other tests
        if let Some(status) = status_cell() {
            let mut s = status.write().unwrap();
            s.nat_stats = NatStats::default();
        }

        record_nat_attempt(true);
        record_nat_attempt(false);
        record_nat_attempt(false);

        let snap = get_snapshot().unwrap();
        assert_eq!(snap.nat_stats.attempts, 3);
        assert_eq!(snap.nat_stats.successes, 1);
    }

    /// The dashboard picks the period it prints above the transport numbers
    /// from this field, so the snapshot must carry the live value. Only marks
    /// the reset: a real `take_snapshot` would zero counters other tests read.
    #[test]
    fn snapshot_carries_the_age_of_the_transport_counters() {
        let _lock = lock_global_state_for_test();
        let _scope = ScopedStatus::new();
        init(31342, HashSet::new(), "0.1.148".to_string());

        TRANSPORT_METRICS.mark_period_reset();
        assert!(get_snapshot().unwrap().transport_period_age.is_some());
    }

    #[test]
    fn test_nat_failure_no_peers_shows_firewall_message() {
        let _lock = lock_global_state_for_test();
        let _scope = ScopedStatus::new();
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(1, 2, 3, 4)), 31337);
        init(31343, HashSet::new(), "0.1.148".to_string());

        // Ensure clean state: no peers, no failures
        if let Some(status) = status_cell() {
            let mut s = status.write().unwrap();
            s.connected_peers.clear();
            s.gateway_failures.clear();
        }

        record_gateway_failure(addr, FailureReason::NatTraversalFailed);
        let snap = get_snapshot().unwrap();

        let html = &snap.failures.last().unwrap().reason_html;
        assert!(html.contains("NAT traversal failed"));
        assert!(html.contains("Check that UDP port"));
        assert!(html.contains("open in your firewall"));
    }

    #[test]
    fn test_nat_failure_with_peer_connections_shows_benign_message() {
        let _lock = lock_global_state_for_test();
        let _scope = ScopedStatus::new();
        let peer_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1)), 12345);
        let fail_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 31337);
        init(31344, HashSet::new(), "0.1.148".to_string());

        // Ensure clean state
        if let Some(status) = status_cell() {
            let mut s = status.write().unwrap();
            s.connected_peers.clear();
            s.gateway_failures.clear();
        }

        // Connect a non-gateway peer, then record a NAT failure to a different peer
        record_peer_connected(peer_addr, Some(0.5), None);
        record_gateway_failure(fail_addr, FailureReason::NatTraversalFailed);
        let snap = get_snapshot().unwrap();

        let html = &snap.failures.last().unwrap().reason_html;
        assert!(html.contains("NAT traversal failed"));
        assert!(html.contains("This is normal"));
        assert!(!html.contains("firewall"));

        // Cleanup
        record_peer_disconnected(peer_addr);
    }

    #[test]
    fn test_nat_failure_with_only_gateway_connections_shows_firewall_message() {
        let _lock = lock_global_state_for_test();
        let _scope = ScopedStatus::new();
        let gw_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(5, 9, 111, 215)), 31337);
        let fail_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 31337);
        init(31345, HashSet::new(), "0.1.148".to_string());

        // Register gateway and ensure clean state
        if let Some(status) = status_cell() {
            let mut s = status.write().unwrap();
            s.gateway_addresses.insert(gw_addr);
            s.connected_peers.clear();
            s.gateway_failures.clear();
        }

        // Connect only a gateway peer, then record NAT failure
        record_peer_connected(gw_addr, None, None);
        record_gateway_failure(fail_addr, FailureReason::NatTraversalFailed);
        let snap = get_snapshot().unwrap();

        // With only gateway connections, should still show firewall warning
        let html = &snap.failures.last().unwrap().reason_html;
        assert!(html.contains("NAT traversal failed"));
        assert!(html.contains("firewall"));
        assert!(!html.contains("This is normal"));
        // But it must not claim the gateway is unreachable: this node is
        // connected to one.
        assert!(
            !html.contains("Can't reach gateway"),
            "a node connected to a gateway must not be told it can't reach one — got: {html}"
        );

        // Cleanup
        record_peer_disconnected(gw_addr);
    }

    #[test]
    fn test_nat_stats_rolling_window() {
        let mut nat = NatStats::default();

        // Record 10 successes then 15 failures (25 total)
        for _ in 0..10 {
            nat.record(true);
        }
        for _ in 0..15 {
            nat.record(false);
        }

        // Lifetime counters track everything
        assert_eq!(nat.attempts, 25);
        assert_eq!(nat.successes, 10);

        // Rolling window only keeps last 20 (5 successes + 15 failures)
        assert_eq!(nat.recent_attempts(), 20);
        assert_eq!(nat.recent_successes(), 5);
    }

    #[test]
    fn test_record_peer_connected_updates_location() {
        let _lock = lock_global_state_for_test();
        let _scope = ScopedStatus::new();
        let peer_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 9999);
        init(31339, HashSet::new(), "0.1.148".to_string());

        // First call with no location (as handle_successful_connection does initially)
        record_peer_connected(peer_addr, None, None);
        let snap = get_snapshot().unwrap();
        let peer = snap.peers.iter().find(|p| p.address == peer_addr).unwrap();
        assert_eq!(peer.location, None);

        // Second call with location (as connect_peer promotion path now does)
        record_peer_connected(peer_addr, Some(0.42), None);
        let snap = get_snapshot().unwrap();
        let peer = snap.peers.iter().find(|p| p.address == peer_addr).unwrap();
        assert_eq!(peer.location, Some(0.42));

        // Cleanup
        record_peer_disconnected(peer_addr);
    }

    #[test]
    fn test_nat_stats_rolling_window_all_failures() {
        let mut nat = NatStats::default();
        for _ in 0..25 {
            nat.record(false);
        }
        assert_eq!(nat.recent_attempts(), 20);
        assert_eq!(nat.recent_successes(), 0);
    }

    /// Regression: `init()` must seed the global so `get_snapshot()`
    /// returns `Some(...)` immediately — without this, the dashboard
    /// shows "Starting up…" forever in local mode (#3507 / PR #4297).
    #[test]
    fn init_populates_snapshot() {
        let _lock = lock_global_state_for_test();
        let _scope = ScopedStatus::new();
        init(31337, HashSet::new(), "0.1.0-test".to_string());
        let snap = get_snapshot();
        assert!(snap.is_some(), "snapshot should be Some after init");
        let s = snap.unwrap();
        assert_eq!(s.version, "0.1.0-test");
        assert_eq!(s.listening_port, 31337);
        assert_eq!(s.open_connections, 0);
    }

    /// #6365: a test inside a `ScopedStatus` must not see writes that other
    /// threads make to the process-global tracker without holding the test
    /// lock (as ring, connection-lifecycle and node-start tests do).
    #[test]
    fn scoped_status_ignores_unlocked_writers_on_other_threads() {
        // The lock keeps this test's own global writes away from the locked
        // tests that read the global.
        let _lock = lock_global_state_for_test();
        let _scope = ScopedStatus::new();
        init(31350, HashSet::new(), "scoped".to_string());
        let peer = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 7, 7)), 7777);
        // Another thread has no scope, so these go to the global tracker (a
        // no-op if nothing has initialised it yet).
        std::thread::spawn(move || {
            init(31351, HashSet::new(), "global-intruder".to_string());
            record_peer_connected(peer, None, None);
            record_peer_disconnected(peer);
            record_peer_connected(peer, None, None);
        })
        .join()
        .unwrap();
        let snap = get_snapshot().unwrap();
        assert_eq!(snap.version, "scoped");
        assert_eq!(snap.listening_port, 31350);
        assert!(snap.peers.is_empty());
    }

    /// Regression: a second `init()` must overwrite the global tracker in
    /// place rather than no-op.
    ///
    /// The original implementation used `OnceLock::set` (first-write-wins),
    /// so once any test initialized the process-global `NETWORK_STATUS`,
    /// every later `init()` was silently dropped. The version/port/failures
    /// from the first call leaked into every subsequent test, making the
    /// whole module order-dependent and intermittently failing under
    /// parallel execution. This test pins the fix deterministically: it
    /// initializes twice, with a recorded failure between the calls, and
    /// asserts the second call's values fully replace the first's.
    #[test]
    fn init_overwrites_existing_global() {
        const CHILD_ENV: &str = "FREENET_INIT_OVERWRITE_CHILD";
        const CHILD_TEST: &str = "node::network_status::tests::init_overwrites_existing_global";

        // The subject is the process-global tracker itself, so a scoped
        // tracker would test the wrong thing, and the lock does not exclude
        // the node-start tests that call `init` without it (#6365). Run the
        // body in a child process of its own, where nothing else runs.
        if std::env::var_os(CHILD_ENV).is_none() {
            // Re-exec the running image: after a concurrent rebuild replaces
            // the test binary, Linux current_exe() reports "<path> (deleted)".
            let exe = if cfg!(target_os = "linux") {
                std::path::PathBuf::from("/proc/self/exe")
            } else {
                std::env::current_exe().expect("test binary path")
            };
            let output = std::process::Command::new(exe)
                .args(["--exact", "--test-threads=1", "--nocapture", CHILD_TEST])
                .env(CHILD_ENV, "1")
                .output()
                .expect("re-exec the test binary");
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                output.status.success(),
                "child run of {CHILD_TEST} failed.\nstdout:\n{stdout}\nstderr:\n{stderr}",
            );
            // libtest exits 0 when its filter matches nothing; fail closed on
            // a rename.
            assert!(
                stdout.contains("1 passed"),
                "the child must actually have run {CHILD_TEST}; if this test was \
                 renamed, update CHILD_TEST.\nstdout:\n{stdout}\nstderr:\n{stderr}",
            );
            return;
        }

        // First initialization, then dirty the state so we can prove the
        // second init() resets it (not just changes scalar fields).
        init(40001, HashSet::new(), "first-version".to_string());
        record_gateway_failure(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(1, 2, 3, 4)), 31337),
            FailureReason::Timeout,
        );
        let first = get_snapshot().unwrap();
        assert_eq!(first.version, "first-version");
        assert_eq!(first.listening_port, 40001);
        assert_eq!(
            first.failures.len(),
            1,
            "failure recorded against the first tracker"
        );

        // Second initialization with different values must take effect
        // immediately and reset the accumulated state.
        init(40002, HashSet::new(), "second-version".to_string());
        let second = get_snapshot().unwrap();
        assert_eq!(
            second.version, "second-version",
            "second init() version must win (first-write-wins would keep `first-version`)"
        );
        assert_eq!(second.listening_port, 40002);
        assert!(
            second.failures.is_empty(),
            "second init() must reset accumulated gateway failures"
        );
    }

    /// Registered RingStatsProvider must surface in `snap.ring_stats`,
    /// replacing the provider must take effect immediately, and the
    /// no-provider default is all-zeros.
    #[test]
    fn ring_stats_provider_round_trip() {
        let _lock = lock_global_state_for_test();
        let _scope = ScopedStatus::new();
        // Use the same init as other tests in this module.
        init(31337, HashSet::new(), "0.1.0-test".to_string());

        // 1. No provider — default.
        let snap = get_snapshot().unwrap();
        assert_eq!(snap.ring_stats.connection_count, 0);
        assert!(snap.ring_stats.own_pub_key.is_empty());

        // 2. Register provider.
        set_ring_stats_provider(Arc::new(|| RingStatsSnapshot {
            connection_count: 42,
            hosted_contracts: 7,
            peer_id: "abc".to_string(),
            own_pub_key: "test-key".to_string(),
            updates_accepted: 1000,
            updates_rate_limited: 13,
            updates_capacity_dropped: 2,
            ..Default::default()
        }));
        let snap = get_snapshot().unwrap();
        assert_eq!(snap.ring_stats.connection_count, 42);
        assert_eq!(snap.ring_stats.peer_id, "abc");
        assert_eq!(snap.ring_stats.own_pub_key, "test-key");
        assert_eq!(snap.ring_stats.updates_accepted, 1000);
        assert_eq!(snap.ring_stats.updates_rate_limited, 13);
        assert_eq!(snap.ring_stats.updates_capacity_dropped, 2);

        // 3. Replace provider — must take effect immediately.
        set_ring_stats_provider(Arc::new(|| RingStatsSnapshot {
            connection_count: 99,
            hosted_contracts: 1,
            peer_id: "xyz".to_string(),
            own_pub_key: "new-key".to_string(),
            ..Default::default()
        }));
        let snap = get_snapshot().unwrap();
        assert_eq!(snap.ring_stats.connection_count, 99);
        assert_eq!(snap.ring_stats.peer_id, "xyz");
        assert_eq!(snap.ring_stats.own_pub_key, "new-key");

        // 4. Clean up.
        clear_ring_stats_provider();
    }

    /// The ring-stats provider locks `ConnectionManager::own_addr`, while
    /// `set_own_addr` holds `own_addr` and then takes the NETWORK_STATUS write
    /// lock. A snapshot that calls providers while holding the NETWORK_STATUS
    /// read guard therefore deadlocks against it. `own` stands in for
    /// `own_addr`; under the old ordering this test hangs.
    #[test]
    fn snapshot_does_not_call_providers_under_status_lock() {
        let _lock = lock_global_state_for_test();
        init(31340, HashSet::new(), "test".to_string());

        let own = Arc::new(parking_lot::Mutex::new(()));
        let provider_own = own.clone();
        set_ring_stats_provider(Arc::new(move || {
            let _g = provider_own.lock();
            RingStatsSnapshot::default()
        }));

        let (held_tx, held_rx) = std::sync::mpsc::channel();
        let writer_own = own.clone();
        let writer = std::thread::spawn(move || {
            let _g = writer_own.lock();
            held_tx.send(()).unwrap();
            std::thread::sleep(Duration::from_millis(300));
            set_external_address("127.0.0.1:31340".parse().unwrap());
        });
        held_rx.recv().unwrap();

        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let reader = std::thread::spawn(move || {
            let _ = get_snapshot();
            done_tx.send(()).unwrap();
        });
        let finished = done_rx.recv_timeout(Duration::from_secs(10)).is_ok();
        clear_ring_stats_provider();
        assert!(finished, "snapshot deadlocked against set_external_address");
        reader.join().unwrap();
        writer.join().unwrap();
    }
}
