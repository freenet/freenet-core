//! Subscription topology registry for simulation testing.
//!
//! This module provides a global registry for subscription topology snapshots,
//! enabling SimNetwork to validate subscription tree structure during tests.
//!
//! # Usage
//!
//! Nodes register their subscription state using `register_topology_snapshot()`.
//! SimNetwork queries the registry using `get_topology_snapshot()` or
//! `get_all_topology_snapshots()` to validate topology correctness.
//!
//! # Thread Safety
//!
//! The registry uses `DashMap` for thread-safe access without explicit locking.
//! Multiple nodes can register snapshots concurrently.

use dashmap::DashMap;
use freenet_stdlib::prelude::{ContractInstanceId, ContractKey};
use std::{
    cell::RefCell,
    collections::{HashMap, HashSet},
    net::SocketAddr,
    sync::LazyLock,
};

/// Global registry for subscription topology snapshots.
/// Key: (network_name, peer_address)
/// Value: TopologySnapshot for that peer
static TOPOLOGY_REGISTRY: LazyLock<DashMap<(String, SocketAddr), TopologySnapshot>> =
    LazyLock::new(crate::util::compact_dashmap);

// Thread-local current network name: allows parallel simulation tests.
thread_local! {
    static CURRENT_NETWORK_NAME: RefCell<Option<String>> = const { RefCell::new(None) };
}

/// Set the current simulation network name (thread-local).
/// Called by SimNetwork before starting nodes.
pub fn set_current_network_name(name: &str) {
    CURRENT_NETWORK_NAME.with(|n| *n.borrow_mut() = Some(name.to_string()));
}

/// Get the current simulation network name (thread-local).
/// Returns None if not in a simulation context.
pub fn get_current_network_name() -> Option<String> {
    CURRENT_NETWORK_NAME.with(|n| n.borrow().clone())
}

/// Clear the current simulation network name (thread-local).
/// Called when SimNetwork is dropped or test ends.
pub fn clear_current_network_name() {
    CURRENT_NETWORK_NAME.with(|n| *n.borrow_mut() = None);
}

/// A snapshot of a peer's subscription topology for a contract.
#[derive(Debug, Clone)]
pub struct ContractSubscription {
    /// The contract key
    pub contract_key: ContractKey,
    /// The upstream peer (if any) - where we receive updates from
    pub upstream: Option<SocketAddr>,
    /// Downstream peers - peers that receive updates from us
    pub downstream: Vec<SocketAddr>,
    /// Whether we're hosting this contract (have it cached)
    pub is_hosting: bool,
    /// Whether we have local client subscriptions for this contract
    pub has_client_subscriptions: bool,
}

/// One peer's place in a contract's subscription tree (#6579).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubscriptionLink {
    /// Downstream subscribers registered here.
    pub downstream: usize,
    /// Upstream peers recorded for the contract.
    pub upstream: usize,
    /// Whether the renewal loop's gate (`reconcile_wants_renewal`) would renew
    /// this peer's lease toward the key.
    pub renews_toward_key: bool,
    /// Whether this peer is the contract's subscription root.
    pub is_root: bool,
    /// Whether this peer holds a live subscription lease.
    pub subscribed: bool,
}

/// A snapshot of a peer's complete subscription topology.
#[derive(Debug, Clone)]
pub struct TopologySnapshot {
    /// The peer's socket address
    pub peer_addr: SocketAddr,
    /// The peer's ring location (for proximity analysis)
    pub location: f64,
    /// Subscriptions per contract
    pub contracts: HashMap<ContractInstanceId, ContractSubscription>,
    /// Keys present in this peer's `HostingManager::active_subscriptions` map.
    ///
    /// Unlike the `contracts` map (which is merged with the hosting cache and
    /// may hide active-subscription presence behind `is_hosting=true`), this
    /// field is a direct projection of `active_subscriptions` with no merge.
    /// Tests that need to detect whether a peer installed a subscription
    /// lease — as opposed to merely caching the contract — should read this.
    pub active_subscription_keys: HashSet<ContractInstanceId>,
    /// Timestamp when this snapshot was taken (for staleness detection)
    pub timestamp_nanos: u64,
    /// The peer's current established ring-connection count at snapshot time.
    ///
    /// Stamped by the snapshot registration sites (which hold the live
    /// `ConnectionManager`), not by `generate_topology_snapshot` (which runs on
    /// the `HostingManager` and has no connection view). `0` when unstamped.
    /// Used as a join/`peer_ready` progress signal — unlike snapshot *presence*
    /// (gated only on `get_own_addr()`, which is the bind address and set
    /// early), a non-zero connection count means the peer has completed at least
    /// one handshake and can originate operations. See
    /// `SimNetwork::wait_for_join_convergence_before_ops`.
    pub connection_count: usize,
    /// Contracts this peer keeps neighbour interest records for although it
    /// neither hosts nor uses them and has no local interest in them (#5780).
    /// Stamped by the registration sites; `None` when the `OpManager` was not
    /// attached at snapshot time. See `Ring::orphan_interest_contract_count`.
    pub orphan_interest_contracts: Option<usize>,
    /// Contracts whose neighbour records this peer's interest reconciliation
    /// has dropped since startup (#5780). `None` when the `OpManager` was not
    /// attached at snapshot time.
    pub reconcile_contracts_dropped: Option<u64>,
    /// Contracts this peer still advertises to co-hosts although it neither
    /// hosts nor uses them and holds no live lease toward them (#5782). `None`
    /// when the `OpManager` was not attached at snapshot time. See
    /// `Ring::stale_advertisement_count`.
    pub stale_advertisements: Option<usize>,
    /// This peer's place in each snapshotted contract's subscription tree,
    /// read from its live `OpManager` (#6579). Empty when the `OpManager` was
    /// not attached at snapshot time.
    pub subscription_links: HashMap<ContractInstanceId, SubscriptionLink>,
}

impl TopologySnapshot {
    /// Create a new empty topology snapshot for a peer.
    pub fn new(peer_addr: SocketAddr, location: f64) -> Self {
        Self {
            peer_addr,
            location,
            contracts: HashMap::new(),
            active_subscription_keys: HashSet::new(),
            timestamp_nanos: 0,
            connection_count: 0,
            orphan_interest_contracts: None,
            reconcile_contracts_dropped: None,
            stale_advertisements: None,
            subscription_links: HashMap::new(),
        }
    }

    /// Add or update a contract subscription.
    pub fn set_contract(
        &mut self,
        contract_id: ContractInstanceId,
        subscription: ContractSubscription,
    ) {
        self.contracts.insert(contract_id, subscription);
    }

    /// Get the subscription for a contract.
    pub fn get_contract(&self, contract_id: &ContractInstanceId) -> Option<&ContractSubscription> {
        self.contracts.get(contract_id)
    }

    /// Check if this peer has an upstream for a contract.
    pub fn has_upstream(&self, contract_id: &ContractInstanceId) -> bool {
        self.contracts
            .get(contract_id)
            .map(|s| s.upstream.is_some())
            .unwrap_or(false)
    }

    /// Check if this peer is hosting a contract.
    pub fn is_hosting(&self, contract_id: &ContractInstanceId) -> bool {
        self.contracts
            .get(contract_id)
            .map(|s| s.is_hosting)
            .unwrap_or(false)
    }
}

/// Register a topology snapshot for a peer in a network.
pub fn register_topology_snapshot(network_name: &str, snapshot: TopologySnapshot) {
    let key = (network_name.to_string(), snapshot.peer_addr);
    TOPOLOGY_REGISTRY.insert(key, snapshot);
}

/// Get the topology snapshot for a specific peer in a network.
pub fn get_topology_snapshot(
    network_name: &str,
    peer_addr: &SocketAddr,
) -> Option<TopologySnapshot> {
    let key = (network_name.to_string(), *peer_addr);
    TOPOLOGY_REGISTRY.get(&key).map(|r| r.value().clone())
}

/// Get all topology snapshots for a network.
pub fn get_all_topology_snapshots(network_name: &str) -> Vec<TopologySnapshot> {
    let mut snapshots: Vec<_> = TOPOLOGY_REGISTRY
        .iter()
        .filter(|entry| entry.key().0 == network_name)
        .map(|entry| (entry.key().1, entry.value().clone()))
        .collect();
    // Sort by socket address for deterministic ordering (critical for simulation tests)
    snapshots.sort_by(|a, b| {
        let addr_a = format!("{}", a.0);
        let addr_b = format!("{}", b.0);
        addr_a.cmp(&addr_b)
    });
    snapshots
        .into_iter()
        .map(|(_, snapshot)| snapshot)
        .collect()
}

/// Clear all topology snapshots for a network.
pub fn clear_topology_snapshots(network_name: &str) {
    TOPOLOGY_REGISTRY.retain(|key, _| key.0 != network_name);
}

/// Clear all topology snapshots (for test cleanup).
pub fn clear_all_topology_snapshots() {
    TOPOLOGY_REGISTRY.clear();
}

// ============================================================================
// Renewal-metrics registry (#4440 proposal 1 — simulation-test observability)
// ============================================================================
//
// The subscription renewal storm (#4440) is invisible to the captured
// `NetLogMessage` event stream: `is_renewal` is not recorded on the logged
// subscribe events, and the `subscription_renewal_outcome` telemetry is
// fire-and-forget to the remote collector. To assert the storm signature (and
// its absence after the fix) deterministically in `run_simulation_direct`
// tests, the renewal driver publishes a tiny per-node counter into this global
// registry whenever a simulation network name is set (the same `thread_local`
// gating the topology snapshots use). Production builds running outside a
// simulation never set a network name, so this registry stays empty and the
// `record_*` calls are cheap no-ops.

/// Per-node subscription-renewal counters for one simulation network.
///
/// Cumulative lifetime totals, keyed by `(network_name, peer_address)`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RenewalMetrics {
    /// Renewal cycles that sent (or attempted to send) a wire `Subscribe`
    /// request because the node is NOT the body-holding subscription root.
    /// Before the #4440 fix, a body-holding root falls into this bucket too —
    /// every such attempt routes greedily toward the contract, dead-ends, and
    /// is retried: the storm.
    pub wire_attempts: u64,
    /// Renewal cycles short-circuited by the root-satisfied path (#4440
    /// proposal 1): the node is the body-holding subscription root, so it
    /// satisfies the renewal locally and sends no wire request.
    pub terminus_satisfied: u64,
    /// Largest number of renewal tasks this node spawned in ANY single 30s
    /// recovery cycle (the per-cycle batch size, `attempted`). This is the
    /// direct, deterministic measurement of the production renewal rate cap:
    /// `recover_orphaned_subscriptions` breaks its spawn loop once `attempted`
    /// reaches `MAX_RECOVERY_ATTEMPTS_PER_INTERVAL` (10), so under the cap this
    /// value can never exceed 10 no matter how many contracts are eligible. A
    /// migration-at-scale test asserts `max_cycle_batch <= 10` per node as the
    /// regression guard for the cap (#4601); if the cap were removed, a node
    /// with N > 10 simultaneously-eligible contracts would record N here.
    pub max_cycle_batch: u64,
    /// Largest number of PROMPT re-root subscribes this node spawned in response
    /// to ANY single connection-drop event (#4642 piece F). This is the
    /// deterministic measurement of the re-root storm cap: `spawn_prompt_reroots`
    /// caps its spawns at `MAX_PROMPT_REROOTS_PER_DROP`, so however many contracts
    /// routed through the dropped peer, this value can never exceed that cap. The
    /// re-root-storm falsifier asserts `max_reroot_batch <= MAX_PROMPT_REROOTS_PER_DROP`
    /// per node; without the cap, dropping a hub that co-hosted N of a peer's
    /// in-use contracts would record N here (the thundering-herd the #3763
    /// hollow-relay firefight fought).
    pub max_reroot_batch: u64,
    /// Stranded-holder recoveries this node completed (#5846, design §5d(b)):
    /// it received a subscribe from a holder, found no host beyond it, pulled
    /// the state back from the holder and became a host.
    pub stranded_recoveries: u64,
    /// Stranded-holder recoveries this node passed the gate for but refused
    /// because a token bucket was empty.
    pub stranded_recoveries_rate_limited: u64,
    /// Stranded-holder recoveries refused for a reason other than an empty
    /// token bucket: a busy fetch slot (all taken, or this requester or
    /// contract already fetching) or a pair in its failed-fetch backoff.
    pub stranded_recoveries_refused_busy: u64,
}

static RENEWAL_METRICS_REGISTRY: LazyLock<DashMap<(String, SocketAddr), RenewalMetrics>> =
    LazyLock::new(crate::util::compact_dashmap);

/// Record that a renewal cycle sent (or attempted) a wire subscribe request.
/// No-op outside a simulation context (no current network name).
pub fn record_renewal_wire_attempt(peer_addr: SocketAddr) {
    if let Some(network_name) = get_current_network_name() {
        RENEWAL_METRICS_REGISTRY
            .entry((network_name, peer_addr))
            .or_default()
            .wire_attempts += 1;
    }
}

/// Record that a renewal cycle short-circuited via the root-satisfied path.
/// No-op outside a simulation context (no current network name).
pub fn record_renewal_terminus_satisfied(peer_addr: SocketAddr) {
    if let Some(network_name) = get_current_network_name() {
        RENEWAL_METRICS_REGISTRY
            .entry((network_name, peer_addr))
            .or_default()
            .terminus_satisfied += 1;
    }
}

/// Record the number of renewal tasks spawned in one 30s recovery cycle (the
/// per-cycle batch size), keeping the per-node running maximum. No-op outside a
/// simulation context (no current network name). Used by the migration-at-scale
/// test to assert the production renewal rate cap holds per node (#4601).
pub fn record_renewal_cycle_batch(peer_addr: SocketAddr, batch_size: u64) {
    if let Some(network_name) = get_current_network_name() {
        let mut entry = RENEWAL_METRICS_REGISTRY
            .entry((network_name, peer_addr))
            .or_default();
        if batch_size > entry.max_cycle_batch {
            entry.max_cycle_batch = batch_size;
        }
    }
}

/// Record the number of PROMPT re-root subscribes spawned in response to ONE
/// connection-drop event (#4642 piece F), keeping the per-node running maximum.
/// No-op outside a simulation context (no current network name). Used by the
/// re-root-storm falsifier to assert the per-drop re-root cap holds per node.
pub fn record_reroot_batch(peer_addr: SocketAddr, batch_size: u64) {
    if let Some(network_name) = get_current_network_name() {
        let mut entry = RENEWAL_METRICS_REGISTRY
            .entry((network_name, peer_addr))
            .or_default();
        if batch_size > entry.max_reroot_batch {
            entry.max_reroot_batch = batch_size;
        }
    }
}

/// Record a completed stranded-holder recovery (#5846). No-op outside a
/// simulation context (no current network name).
pub fn record_stranded_recovery(peer_addr: SocketAddr) {
    if let Some(network_name) = get_current_network_name() {
        RENEWAL_METRICS_REGISTRY
            .entry((network_name, peer_addr))
            .or_default()
            .stranded_recoveries += 1;
    }
}

/// Record a stranded-holder recovery refused by the receiving-side limits
/// (#5846), under its cause: an empty token bucket, or anything that is not a
/// rate (a busy slot, or a pair in its failed-fetch backoff). No-op outside a
/// simulation context (no current network name).
pub fn record_stranded_recovery_refused(
    peer_addr: SocketAddr,
    refusal: crate::ring::stranded_recovery::Refusal,
) {
    use crate::ring::stranded_recovery::Refusal;
    if let Some(network_name) = get_current_network_name() {
        let mut entry = RENEWAL_METRICS_REGISTRY
            .entry((network_name, peer_addr))
            .or_default();
        match refusal {
            Refusal::RateLimited => entry.stranded_recoveries_rate_limited += 1,
            Refusal::SlotsBusy
            | Refusal::RequesterBusy
            | Refusal::ContractBusy
            | Refusal::RecentlyFailed
            | Refusal::AlreadyFetching => entry.stranded_recoveries_refused_busy += 1,
        }
    }
}

/// Get the renewal metrics for a specific peer in a network.
pub fn get_renewal_metrics(network_name: &str, peer_addr: &SocketAddr) -> Option<RenewalMetrics> {
    RENEWAL_METRICS_REGISTRY
        .get(&(network_name.to_string(), *peer_addr))
        .map(|r| *r.value())
}

/// Snapshot all per-peer renewal metrics for a network into an owned map.
///
/// Used by `run_controlled_simulation` to capture the metrics BEFORE
/// `SimNetwork::Drop` clears the registry, mirroring how it captures topology
/// snapshots — the simulation consumes `self`, so its `Drop` (which calls
/// [`clear_renewal_metrics`]) runs before control returns to the test.
pub fn get_all_renewal_metrics(network_name: &str) -> HashMap<SocketAddr, RenewalMetrics> {
    RENEWAL_METRICS_REGISTRY
        .iter()
        .filter(|entry| entry.key().0 == network_name)
        .map(|entry| (entry.key().1, *entry.value()))
        .collect()
}

/// Sum the renewal metrics across all peers in a network.
pub fn aggregate_renewal_metrics(network_name: &str) -> RenewalMetrics {
    RENEWAL_METRICS_REGISTRY
        .iter()
        .filter(|entry| entry.key().0 == network_name)
        .fold(RenewalMetrics::default(), |mut acc, entry| {
            acc.wire_attempts += entry.value().wire_attempts;
            acc.terminus_satisfied += entry.value().terminus_satisfied;
            // Aggregate as the max across peers (it is a per-node peak, not a
            // count), so the aggregate stays meaningful as "worst single-cycle
            // batch any node reached".
            acc.max_cycle_batch = acc.max_cycle_batch.max(entry.value().max_cycle_batch);
            acc.max_reroot_batch = acc.max_reroot_batch.max(entry.value().max_reroot_batch);
            acc
        })
}

/// Clear renewal metrics for a network (for test cleanup).
pub fn clear_renewal_metrics(network_name: &str) {
    RENEWAL_METRICS_REGISTRY.retain(|key, _| key.0 != network_name);
}

/// Per-peer count of WASM `summarize_state` invocations — the summary-cache
/// SLOW-path work that the state-hash-keyed cache exists to elide (#4440 /
/// #4473, and the every-hop-placement summarize-storm falsifier, spec step 8).
///
/// Key: (network_name, peer_address). Value: monotonic count of times the peer
/// actually ran the WASM `summarize_state` (a cache MISS), i.e. the expensive
/// work whose per-heartbeat, per-neighbor multiplication was the #4440 storm.
/// A cache HIT does NOT increment this, so under the working cache the count
/// scales with the contract STATE-CHANGE rate, NOT with hosted-set size or
/// neighbor overlap. That "flat vs hosted-set size" property is the every-hop
/// placement falsifier: if this count grows with the number of shared hosted
/// contracts (or the number of neighbors), the cache is not covering every-hop
/// load and the storm has re-armed.
static SUMMARIZE_METRICS_REGISTRY: LazyLock<DashMap<(String, SocketAddr), u64>> =
    LazyLock::new(crate::util::compact_dashmap);

/// Record one WASM `summarize_state` invocation (a summary-cache SLOW-path
/// miss) for `peer_addr`. No-op outside a simulation context (no current
/// network name), so this is free on production nodes — the counter exists only
/// to let sim falsifiers assert the summary cache bounds every-hop summarize
/// load. MUST be called from the contract-handling loop thread (where the
/// simulation sets the network-name thread-local), NOT inside a `spawn_blocking`
/// closure, or the thread-local will be unset and the record silently dropped.
pub fn record_summarize_wasm_call(peer_addr: SocketAddr) {
    if let Some(network_name) = get_current_network_name() {
        *SUMMARIZE_METRICS_REGISTRY
            .entry((network_name, peer_addr))
            .or_default() += 1;
    }
}

/// Snapshot all per-peer WASM-summarize counts for a network into an owned map.
///
/// Used by `run_controlled_simulation` to capture the counts BEFORE
/// `SimNetwork::Drop` clears the registry, mirroring how renewal metrics and
/// topology snapshots are captured.
pub fn get_all_summarize_wasm_calls(network_name: &str) -> HashMap<SocketAddr, u64> {
    SUMMARIZE_METRICS_REGISTRY
        .iter()
        .filter(|entry| entry.key().0 == network_name)
        .map(|entry| (entry.key().1, *entry.value()))
        .collect()
}

/// Clear WASM-summarize counts for a network (for test cleanup).
pub fn clear_summarize_metrics(network_name: &str) {
    SUMMARIZE_METRICS_REGISTRY.retain(|key, _| key.0 != network_name);
}

/// What one node's zombie-transport sweep concluded about one remote transport
/// over a simulation run (#5654). Only transports that were zombies by AGE are
/// recorded: those are the ones whose fate depends on recent requests.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ZombieSweepObservation {
    /// Sweeps that found this transport never promoted and old enough to be a
    /// zombie by age.
    pub past_age_threshold: u64,
    /// Of those, sweeps that kept it because its remote sent a request recently
    /// and it was within the link-use caps.
    pub kept_for_link_use: u64,
}

/// Key: (network_name, sweeping node address, remote transport address).
static ZOMBIE_SWEEP_REGISTRY: LazyLock<
    DashMap<(String, SocketAddr, SocketAddr), ZombieSweepObservation>,
> = LazyLock::new(crate::util::compact_dashmap);

/// Record one sweep's verdicts for transports that were zombies by age, as
/// `(remote, kept_for_link_use)` pairs. The network name is read once, and on a
/// production node (no current network name) `verdicts` is never iterated, so
/// nothing the caller computes lazily inside it runs.
pub fn record_zombie_sweep_verdicts(
    sweeper: SocketAddr,
    verdicts: impl IntoIterator<Item = (SocketAddr, bool)>,
) {
    let Some(network_name) = get_current_network_name() else {
        return;
    };
    for (remote, kept_for_link_use) in verdicts {
        let mut entry = ZOMBIE_SWEEP_REGISTRY
            .entry((network_name.clone(), sweeper, remote))
            .or_default();
        entry.past_age_threshold += 1;
        if kept_for_link_use {
            entry.kept_for_link_use += 1;
        }
    }
}

/// Snapshot all zombie-sweep observations for a network, keyed by
/// (sweeping node address, remote transport address).
#[cfg(any(test, feature = "testing"))]
pub fn get_all_zombie_sweep_observations(
    network_name: &str,
) -> HashMap<(SocketAddr, SocketAddr), ZombieSweepObservation> {
    ZOMBIE_SWEEP_REGISTRY
        .iter()
        .filter(|entry| entry.key().0 == network_name)
        .map(|entry| ((entry.key().1, entry.key().2), *entry.value()))
        .collect()
}

/// Clear zombie-sweep observations for a network (for test cleanup).
pub fn clear_zombie_sweep_observations(network_name: &str) {
    ZOMBIE_SWEEP_REGISTRY.retain(|key, _| key.0 != network_name);
}

/// Result of topology validation.
#[derive(Debug, Default)]
pub struct TopologyValidationResult {
    /// Bidirectional cycles detected (pairs of peers)
    pub bidirectional_cycles: Vec<(SocketAddr, SocketAddr)>,
    /// Orphan hosters (peers hosting without upstream or downstream)
    pub orphan_hosters: Vec<(SocketAddr, ContractInstanceId)>,
    /// Disconnected upstream (hosters with downstream but no upstream, not a source)
    /// These are problematic because downstream peers depend on them but they can't receive updates
    pub disconnected_upstream: Vec<(SocketAddr, ContractInstanceId)>,
    /// Unreachable hosters (hosters that can't receive updates from source)
    pub unreachable_hosters: Vec<(SocketAddr, ContractInstanceId)>,
    /// Proximity violations (upstream is farther from contract than downstream)
    pub proximity_violations: Vec<ProximityViolation>,
    /// Total number of issues found
    pub issue_count: usize,
}

impl TopologyValidationResult {
    /// Check if the topology is healthy (no issues).
    pub fn is_healthy(&self) -> bool {
        self.issue_count == 0
    }
}

/// A proximity violation in upstream selection.
#[derive(Debug, Clone)]
pub struct ProximityViolation {
    pub contract_id: ContractInstanceId,
    pub downstream_addr: SocketAddr,
    pub upstream_addr: SocketAddr,
    pub downstream_location: f64,
    pub upstream_location: f64,
    pub contract_location: f64,
}

/// Validate the subscription topology for a contract across all peers in a network.
///
/// This function checks for:
/// - Bidirectional cycles that create isolated islands
/// - Orphan hosters without recovery paths
/// - Unreachable hosters that can't receive updates
/// - Proximity violations in upstream selection
pub fn validate_topology(
    network_name: &str,
    contract_id: &ContractInstanceId,
    contract_location: f64,
) -> TopologyValidationResult {
    let snapshots = get_all_topology_snapshots(network_name);
    validate_topology_from_snapshots(&snapshots, contract_id, contract_location)
}

/// Validates the subscription topology for a contract from provided snapshots.
///
/// Use this variant when you have captured snapshots and the global registry
/// may have been cleared (e.g., after SimNetwork::Drop).
///
/// Same validation as `validate_topology` but operates on the provided snapshots
/// instead of fetching from the global registry.
pub fn validate_topology_from_snapshots(
    snapshots: &[TopologySnapshot],
    contract_id: &ContractInstanceId,
    contract_location: f64,
) -> TopologyValidationResult {
    let mut result = TopologyValidationResult::default();

    // Build a map of peer -> (upstream, downstream) for this contract
    let mut subscription_graph: HashMap<SocketAddr, (Option<SocketAddr>, Vec<SocketAddr>)> =
        HashMap::new();
    let mut peer_locations: HashMap<SocketAddr, f64> = HashMap::new();
    let mut hosters: HashSet<SocketAddr> = HashSet::new();

    for snapshot in snapshots {
        peer_locations.insert(snapshot.peer_addr, snapshot.location);

        if let Some(sub) = snapshot.contracts.get(contract_id) {
            subscription_graph.insert(snapshot.peer_addr, (sub.upstream, sub.downstream.clone()));

            if sub.is_hosting {
                hosters.insert(snapshot.peer_addr);
            }
        }
    }

    // Check for bidirectional cycles
    for (&peer, (upstream, _)) in &subscription_graph {
        if let Some(upstream_addr) = upstream {
            // Check if the upstream also has us as their upstream (bidirectional)
            if let Some((their_upstream, _)) = subscription_graph.get(upstream_addr) {
                if their_upstream == &Some(peer) {
                    // Found a bidirectional cycle
                    let pair = if peer < *upstream_addr {
                        (peer, *upstream_addr)
                    } else {
                        (*upstream_addr, peer)
                    };
                    if !result.bidirectional_cycles.contains(&pair) {
                        result.bidirectional_cycles.push(pair);
                        result.issue_count += 1;
                    }
                }
            }
        }
    }

    // Source detection threshold: peers within 5% of ring distance to contract are considered sources
    const SOURCE_THRESHOLD: f64 = 0.05;

    // Check if any hoster is within SOURCE_THRESHOLD (a "proper" source)
    let has_proper_source = hosters.iter().any(|hoster| {
        peer_locations
            .get(hoster)
            .map(|loc| ring_distance(*loc, contract_location) < SOURCE_THRESHOLD)
            .unwrap_or(false)
    });

    // Find de-facto sources: when no peer is within SOURCE_THRESHOLD,
    // any hoster that is acting as a tree root (no upstream, has downstream) is a valid source.
    // This is important for Issue #2755 - topology should still be valid even without a "proper" source.
    let de_facto_sources: HashSet<SocketAddr> = if has_proper_source {
        HashSet::new()
    } else {
        // Find all hosters that are acting as tree roots (no upstream but has downstream)
        hosters
            .iter()
            .filter(|hoster| {
                subscription_graph
                    .get(*hoster)
                    .map(|(upstream, downstream)| upstream.is_none() && !downstream.is_empty())
                    .unwrap_or(false)
            })
            .copied()
            .collect()
    };

    // Check for orphan hosters and disconnected upstream
    for &hoster in &hosters {
        if let Some((upstream, downstream)) = subscription_graph.get(&hoster) {
            // Check if hoster is close to contract location (is source)
            // Use ring_distance for consistent wrap-around handling
            let is_proper_source = peer_locations
                .get(&hoster)
                .map(|loc| ring_distance(*loc, contract_location) < SOURCE_THRESHOLD)
                .unwrap_or(false);

            // Also check if this is a de-facto source (acting as tree root when no proper source exists)
            let is_de_facto_source = de_facto_sources.contains(&hoster);

            let is_source = is_proper_source || is_de_facto_source;

            // Orphan if: not source, no upstream, no downstream
            if !is_source && upstream.is_none() && downstream.is_empty() {
                result.orphan_hosters.push((hoster, *contract_id));
                result.issue_count += 1;
            }

            // Disconnected upstream: has downstream but no upstream (not a source)
            // This is problematic because downstream peers depend on us but we can't receive updates
            if !is_source && upstream.is_none() && !downstream.is_empty() {
                result.disconnected_upstream.push((hoster, *contract_id));
                result.issue_count += 1;
            }
        }
    }

    // Check for proximity violations
    for (&peer, (upstream, _)) in &subscription_graph {
        if let Some(upstream_addr) = upstream {
            let peer_loc = peer_locations.get(&peer).copied().unwrap_or(0.0);
            let upstream_loc = peer_locations.get(upstream_addr).copied().unwrap_or(0.0);

            let peer_dist = ring_distance(peer_loc, contract_location);
            let upstream_dist = ring_distance(upstream_loc, contract_location);

            // Upstream should be closer to contract than downstream (with tolerance)
            if upstream_dist > peer_dist + 0.1 {
                result.proximity_violations.push(ProximityViolation {
                    contract_id: *contract_id,
                    downstream_addr: peer,
                    upstream_addr: *upstream_addr,
                    downstream_location: peer_loc,
                    upstream_location: upstream_loc,
                    contract_location,
                });
                result.issue_count += 1;
            }
        }
    }

    // Check for unreachable hosters using BFS from source
    // Use ring_distance for consistent wrap-around handling
    let source_candidates: Vec<_> = peer_locations
        .iter()
        .filter(|(_, loc)| ring_distance(**loc, contract_location) < SOURCE_THRESHOLD)
        .map(|(addr, _)| *addr)
        .collect();

    if !source_candidates.is_empty() {
        let mut reachable: HashSet<SocketAddr> = HashSet::new();
        let mut to_visit: Vec<SocketAddr> = source_candidates;

        while let Some(peer) = to_visit.pop() {
            if reachable.insert(peer) {
                if let Some((_, downstream)) = subscription_graph.get(&peer) {
                    to_visit.extend(downstream.iter().copied());
                }
            }
        }

        for &hoster in &hosters {
            if !reachable.contains(&hoster) {
                result.unreachable_hosters.push((hoster, *contract_id));
                result.issue_count += 1;
            }
        }
    }

    result
}

/// Calculate distance on the ring (handles wrap-around).
fn ring_distance(a: f64, b: f64) -> f64 {
    let diff = (a - b).abs();
    diff.min(1.0 - diff)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_contract_id(seed: u8) -> ContractInstanceId {
        ContractInstanceId::new([seed; 32])
    }

    fn make_contract_key(seed: u8) -> ContractKey {
        use freenet_stdlib::prelude::CodeHash;
        ContractKey::from_id_and_code(
            ContractInstanceId::new([seed; 32]),
            CodeHash::new([seed.wrapping_add(1); 32]),
        )
    }

    #[test]
    fn test_bidirectional_cycle_detection() {
        let network = "test-bidirectional";
        clear_topology_snapshots(network);

        let peer_a: SocketAddr = "10.0.1.1:5000".parse().unwrap();
        let peer_b: SocketAddr = "10.0.2.1:5000".parse().unwrap();
        let contract_id = make_contract_id(1);
        let contract_key = make_contract_key(1);

        // Create bidirectional cycle: A → B and B → A
        let mut snap_a = TopologySnapshot::new(peer_a, 0.3);
        snap_a.set_contract(
            contract_id,
            ContractSubscription {
                contract_key,
                upstream: Some(peer_b),
                downstream: vec![peer_b], // B is also downstream
                is_hosting: true,
                has_client_subscriptions: false,
            },
        );

        let mut snap_b = TopologySnapshot::new(peer_b, 0.4);
        snap_b.set_contract(
            contract_id,
            ContractSubscription {
                contract_key,
                upstream: Some(peer_a),
                downstream: vec![peer_a], // A is also downstream
                is_hosting: true,
                has_client_subscriptions: false,
            },
        );

        register_topology_snapshot(network, snap_a);
        register_topology_snapshot(network, snap_b);

        let result = validate_topology(network, &contract_id, 0.5);
        assert!(
            !result.bidirectional_cycles.is_empty(),
            "Should detect bidirectional cycle"
        );

        clear_topology_snapshots(network);
    }

    #[test]
    fn test_orphan_hoster_detection() {
        let network = "test-orphan";
        clear_topology_snapshots(network);

        let peer: SocketAddr = "10.0.1.1:5000".parse().unwrap();
        let contract_id = make_contract_id(1);
        let contract_key = make_contract_key(1);

        // Create orphan hoster: hosting but no upstream, no downstream
        let mut snap = TopologySnapshot::new(peer, 0.3);
        snap.set_contract(
            contract_id,
            ContractSubscription {
                contract_key,
                upstream: None,
                downstream: vec![],
                is_hosting: true,
                has_client_subscriptions: false,
            },
        );

        register_topology_snapshot(network, snap);

        let result = validate_topology(network, &contract_id, 0.5);
        assert!(
            !result.orphan_hosters.is_empty(),
            "Should detect orphan hoster"
        );

        clear_topology_snapshots(network);
    }

    #[test]
    fn test_de_facto_source_single_hoster() {
        // Issue #2755: When no peer is within SOURCE_THRESHOLD, a single hoster
        // acting as tree root (has downstream, no upstream) should be recognized
        // as a valid de-facto source, NOT flagged as disconnected upstream.
        let network = "test-de-facto-source";
        clear_topology_snapshots(network);

        let peer: SocketAddr = "10.0.1.1:5000".parse().unwrap();
        let downstream_peer: SocketAddr = "10.0.2.1:5000".parse().unwrap();
        let contract_id = make_contract_id(1);
        let contract_key = make_contract_key(1);

        // Single hoster acting as tree root: no upstream, has downstream
        // Location 0.3, contract at 0.5, distance = 0.2 (> 0.05 threshold, not a proper source)
        // But it's the only hoster and acting as root, so it's a valid de-facto source
        let mut snap = TopologySnapshot::new(peer, 0.3);
        snap.set_contract(
            contract_id,
            ContractSubscription {
                contract_key,
                upstream: None,
                downstream: vec![downstream_peer],
                is_hosting: true,
                has_client_subscriptions: false,
            },
        );

        register_topology_snapshot(network, snap);

        let result = validate_topology(network, &contract_id, 0.5);
        assert!(
            result.disconnected_upstream.is_empty(),
            "Single hoster acting as tree root should be valid de-facto source, not disconnected"
        );
        assert!(result.is_healthy(), "Topology should be healthy");

        clear_topology_snapshots(network);
    }

    #[test]
    fn test_disconnected_upstream_with_proper_source() {
        // When a proper source EXISTS (within threshold), other hosters acting
        // as root (no upstream, has downstream) ARE disconnected upstreams.
        let network = "test-disconnected-with-source";
        clear_topology_snapshots(network);

        let source_peer: SocketAddr = "10.0.1.1:5000".parse().unwrap();
        let disconnected_peer: SocketAddr = "10.0.2.1:5000".parse().unwrap();
        let downstream_peer: SocketAddr = "10.0.3.1:5000".parse().unwrap();
        let contract_id = make_contract_id(1);
        let contract_key = make_contract_key(1);

        // Proper source: within threshold (location 0.52, contract at 0.5, distance = 0.02)
        let mut source_snap = TopologySnapshot::new(source_peer, 0.52);
        source_snap.set_contract(
            contract_id,
            ContractSubscription {
                contract_key,
                upstream: None,
                downstream: vec![],
                is_hosting: true,
                has_client_subscriptions: false,
            },
        );

        // Disconnected peer: not a source (location 0.3, distance = 0.2), but acting as root
        let mut disconnected_snap = TopologySnapshot::new(disconnected_peer, 0.3);
        disconnected_snap.set_contract(
            contract_id,
            ContractSubscription {
                contract_key,
                upstream: None,
                downstream: vec![downstream_peer], // Has downstream but no upstream
                is_hosting: true,
                has_client_subscriptions: false,
            },
        );

        register_topology_snapshot(network, source_snap);
        register_topology_snapshot(network, disconnected_snap);

        let result = validate_topology(network, &contract_id, 0.5);
        assert!(
            !result.disconnected_upstream.is_empty(),
            "Should detect disconnected upstream when proper source exists"
        );

        clear_topology_snapshots(network);
    }

    #[test]
    fn test_ring_distance_wrap_around() {
        let network = "test-wrap-around";
        clear_topology_snapshots(network);

        let peer: SocketAddr = "10.0.1.1:5000".parse().unwrap();
        let contract_id = make_contract_id(1);
        let contract_key = make_contract_key(1);

        // Contract at location 0.02, peer at location 0.99
        // Ring distance should be 0.03 (through wrap-around), not 0.97
        // This peer should be considered a source (within 0.05 threshold)
        let mut snap = TopologySnapshot::new(peer, 0.99);
        snap.set_contract(
            contract_id,
            ContractSubscription {
                contract_key,
                upstream: None,
                downstream: vec![],
                is_hosting: true,
                has_client_subscriptions: false,
            },
        );

        register_topology_snapshot(network, snap);

        // Contract location at 0.02 - peer at 0.99 is within 0.05 ring distance
        let result = validate_topology(network, &contract_id, 0.02);
        assert!(
            result.orphan_hosters.is_empty(),
            "Peer at 0.99 should be considered source for contract at 0.02 (ring distance 0.03)"
        );
        assert!(
            result.disconnected_upstream.is_empty(),
            "Peer at 0.99 should be considered source, not disconnected upstream"
        );

        clear_topology_snapshots(network);
    }

    #[test]
    fn test_source_hoster_not_orphan() {
        let network = "test-source-not-orphan";
        clear_topology_snapshots(network);

        let peer: SocketAddr = "10.0.1.1:5000".parse().unwrap();
        let contract_id = make_contract_id(1);
        let contract_key = make_contract_key(1);

        // Peer at same location as contract (0.5) - should be considered source
        let mut snap = TopologySnapshot::new(peer, 0.5);
        snap.set_contract(
            contract_id,
            ContractSubscription {
                contract_key,
                upstream: None,
                downstream: vec![], // No upstream, no downstream - but it's a source
                is_hosting: true,
                has_client_subscriptions: false,
            },
        );

        register_topology_snapshot(network, snap);

        let result = validate_topology(network, &contract_id, 0.5);
        assert!(
            result.orphan_hosters.is_empty(),
            "Source hoster should not be flagged as orphan"
        );

        clear_topology_snapshots(network);
    }

    #[test]
    fn test_proximity_violation_detection() {
        let network = "test-proximity-violation";
        clear_topology_snapshots(network);

        let peer: SocketAddr = "10.0.1.1:5000".parse().unwrap();
        let upstream_peer: SocketAddr = "10.0.2.1:5000".parse().unwrap();
        let contract_id = make_contract_id(1);
        let contract_key = make_contract_key(1);

        // Contract at 0.5
        // Downstream peer at 0.45 (distance 0.05 from contract)
        // Upstream peer at 0.8 (distance 0.3 from contract)
        // Violation: upstream is farther from contract than downstream
        let mut snap_downstream = TopologySnapshot::new(peer, 0.45);
        snap_downstream.set_contract(
            contract_id,
            ContractSubscription {
                contract_key,
                upstream: Some(upstream_peer),
                downstream: vec![],
                is_hosting: true,
                has_client_subscriptions: false,
            },
        );

        let mut snap_upstream = TopologySnapshot::new(upstream_peer, 0.8);
        snap_upstream.set_contract(
            contract_id,
            ContractSubscription {
                contract_key,
                upstream: None,
                downstream: vec![peer],
                is_hosting: true,
                has_client_subscriptions: false,
            },
        );

        register_topology_snapshot(network, snap_downstream);
        register_topology_snapshot(network, snap_upstream);

        let result = validate_topology(network, &contract_id, 0.5);
        assert!(
            !result.proximity_violations.is_empty(),
            "Should detect proximity violation when upstream is farther from contract than downstream"
        );

        // Verify the violation details
        let violation = &result.proximity_violations[0];
        assert_eq!(violation.downstream_addr, peer);
        assert_eq!(violation.upstream_addr, upstream_peer);

        clear_topology_snapshots(network);
    }

    #[test]
    fn test_unreachable_hoster_detection() {
        let network = "test-unreachable";
        clear_topology_snapshots(network);

        let source_peer: SocketAddr = "10.0.1.1:5000".parse().unwrap();
        let reachable_peer: SocketAddr = "10.0.2.1:5000".parse().unwrap();
        let unreachable_peer: SocketAddr = "10.0.3.1:5000".parse().unwrap();
        let contract_id = make_contract_id(1);
        let contract_key = make_contract_key(1);

        // Contract at 0.5
        // Source peer at 0.5 (is source, distance 0)
        // Reachable peer at 0.6 (connected to source as downstream)
        // Unreachable peer at 0.7 (not connected to anyone)

        let mut snap_source = TopologySnapshot::new(source_peer, 0.5);
        snap_source.set_contract(
            contract_id,
            ContractSubscription {
                contract_key,
                upstream: None,
                downstream: vec![reachable_peer],
                is_hosting: true,
                has_client_subscriptions: false,
            },
        );

        let mut snap_reachable = TopologySnapshot::new(reachable_peer, 0.6);
        snap_reachable.set_contract(
            contract_id,
            ContractSubscription {
                contract_key,
                upstream: Some(source_peer),
                downstream: vec![],
                is_hosting: true,
                has_client_subscriptions: false,
            },
        );

        // Unreachable peer - no upstream connection, not a source
        let mut snap_unreachable = TopologySnapshot::new(unreachable_peer, 0.7);
        snap_unreachable.set_contract(
            contract_id,
            ContractSubscription {
                contract_key,
                upstream: None, // No upstream!
                downstream: vec![],
                is_hosting: true,
                has_client_subscriptions: false,
            },
        );

        register_topology_snapshot(network, snap_source);
        register_topology_snapshot(network, snap_reachable);
        register_topology_snapshot(network, snap_unreachable);

        let result = validate_topology(network, &contract_id, 0.5);
        assert!(
            !result.unreachable_hosters.is_empty(),
            "Should detect unreachable hoster"
        );
        assert!(
            result
                .unreachable_hosters
                .iter()
                .any(|(addr, _)| *addr == unreachable_peer),
            "Unreachable peer should be in the list"
        );

        clear_topology_snapshots(network);
    }

    #[test]
    fn test_healthy_topology_no_issues() {
        let network = "test-healthy";
        clear_topology_snapshots(network);

        let source_peer: SocketAddr = "10.0.1.1:5000".parse().unwrap();
        let downstream_peer: SocketAddr = "10.0.2.1:5000".parse().unwrap();
        let contract_id = make_contract_id(1);
        let contract_key = make_contract_key(1);

        // Healthy topology: source → downstream (correct direction)
        // Contract at 0.5, source at 0.5 (is source), downstream at 0.6
        let mut snap_source = TopologySnapshot::new(source_peer, 0.5);
        snap_source.set_contract(
            contract_id,
            ContractSubscription {
                contract_key,
                upstream: None,
                downstream: vec![downstream_peer],
                is_hosting: true,
                has_client_subscriptions: false,
            },
        );

        let mut snap_downstream = TopologySnapshot::new(downstream_peer, 0.6);
        snap_downstream.set_contract(
            contract_id,
            ContractSubscription {
                contract_key,
                upstream: Some(source_peer),
                downstream: vec![],
                is_hosting: true,
                has_client_subscriptions: false,
            },
        );

        register_topology_snapshot(network, snap_source);
        register_topology_snapshot(network, snap_downstream);

        let result = validate_topology(network, &contract_id, 0.5);
        assert!(
            result.is_healthy(),
            "Healthy topology should have no issues, got: cycles={}, orphans={}, disconnected={}, unreachable={}, proximity={}",
            result.bidirectional_cycles.len(),
            result.orphan_hosters.len(),
            result.disconnected_upstream.len(),
            result.unreachable_hosters.len(),
            result.proximity_violations.len()
        );

        clear_topology_snapshots(network);
    }

    /// Tests detection of mutual downstream relationships (Issue #2773).
    ///
    /// This scenario occurs when two peers race to subscribe and both add
    /// each other as downstream before either can establish an upstream.
    ///
    /// ## Scenario
    ///
    /// - Peer A: downstream=[B], upstream=None
    /// - Peer B: downstream=[A], upstream=None
    ///
    /// Both have each other as downstream, but neither has an upstream.
    /// This blocks both from receiving updates from the contract source.
    ///
    /// ## Current Behavior (Limitation)
    ///
    /// When no proper source exists (both peers are far from contract location),
    /// the validation logic treats ANY peer with (no upstream, has downstream)
    /// as a valid "de-facto source". This means mutual downstream relationships
    /// are NOT detected when no proper source exists nearby.
    ///
    /// ## When It IS Detected
    ///
    /// When a proper source EXISTS (peer within SOURCE_THRESHOLD), mutual
    /// downstream peers are correctly flagged as `disconnected_upstream`.
    /// This test uses a proper source to demonstrate detection.
    #[test]
    fn test_mutual_downstream_detection_with_proper_source_issue_2773() {
        let network = "test-mutual-downstream-with-source";
        clear_topology_snapshots(network);

        let source_peer: SocketAddr = "10.0.0.1:5000".parse().unwrap();
        let peer_a: SocketAddr = "10.0.1.1:5000".parse().unwrap();
        let peer_b: SocketAddr = "10.0.2.1:5000".parse().unwrap();
        let contract_id = make_contract_id(1);
        let contract_key = make_contract_key(1);

        // Proper source: within threshold (location 0.51, contract at 0.5, distance = 0.01)
        let mut snap_source = TopologySnapshot::new(source_peer, 0.51);
        snap_source.set_contract(
            contract_id,
            ContractSubscription {
                contract_key,
                upstream: None,
                downstream: vec![], // Source with no subscribers yet
                is_hosting: true,
                has_client_subscriptions: false,
            },
        );

        // Create mutual downstream: A has B as downstream, B has A as downstream
        // Neither has upstream. Both are far from contract (not sources).
        // Location 0.2 and 0.3, contract at 0.5:
        // - A distance: 0.3 > SOURCE_THRESHOLD (0.05)
        // - B distance: 0.2 > SOURCE_THRESHOLD (0.05)

        let mut snap_a = TopologySnapshot::new(peer_a, 0.2);
        snap_a.set_contract(
            contract_id,
            ContractSubscription {
                contract_key,
                upstream: None,           // No upstream!
                downstream: vec![peer_b], // B is downstream
                is_hosting: true,
                has_client_subscriptions: false,
            },
        );

        let mut snap_b = TopologySnapshot::new(peer_b, 0.3);
        snap_b.set_contract(
            contract_id,
            ContractSubscription {
                contract_key,
                upstream: None,           // No upstream!
                downstream: vec![peer_a], // A is downstream
                is_hosting: true,
                has_client_subscriptions: false,
            },
        );

        register_topology_snapshot(network, snap_source);
        register_topology_snapshot(network, snap_a);
        register_topology_snapshot(network, snap_b);

        let result = validate_topology(network, &contract_id, 0.5);

        // With a proper source, both A and B should be flagged as disconnected_upstream
        // (has downstream but no upstream, and not a source since proper source exists)
        assert_eq!(
            result.disconnected_upstream.len(),
            2,
            "Both peers should be flagged as disconnected upstream when proper source exists, found: {:?}",
            result.disconnected_upstream
        );

        // Verify both peers are in the disconnected list
        let disconnected_addrs: Vec<_> = result
            .disconnected_upstream
            .iter()
            .map(|(a, _)| *a)
            .collect();
        assert!(
            disconnected_addrs.contains(&peer_a),
            "Peer A should be in disconnected_upstream"
        );
        assert!(
            disconnected_addrs.contains(&peer_b),
            "Peer B should be in disconnected_upstream"
        );

        // This is NOT a bidirectional cycle (which requires mutual UPSTREAM)
        assert!(
            result.bidirectional_cycles.is_empty(),
            "Mutual downstream is not a bidirectional cycle (no upstream established)"
        );

        // The topology is NOT healthy
        assert!(
            !result.is_healthy(),
            "Mutual downstream should be flagged as unhealthy"
        );

        clear_topology_snapshots(network);
    }

    /// Tests that mutual downstream WITHOUT a proper source is NOT currently detected.
    ///
    /// This is a KNOWN LIMITATION. When no peer is within SOURCE_THRESHOLD, the
    /// validation treats any peer with (no upstream, has downstream) as a valid
    /// "de-facto source" for Issue #2755. But with mutual downstream, BOTH peers
    /// qualify as de-facto sources, so neither is flagged.
    ///
    /// ## Future Work
    ///
    /// The validation should detect when multiple "de-facto sources" reference
    /// each other's downstream, as this creates an isolated loop rather than
    /// a valid tree rooted at a source. This would require checking if de-facto
    /// sources form a connected component with no external upstream.
    #[test]
    fn test_mutual_downstream_without_source_not_detected_limitation() {
        let network = "test-mutual-downstream-no-source";
        clear_topology_snapshots(network);

        let peer_a: SocketAddr = "10.0.1.1:5000".parse().unwrap();
        let peer_b: SocketAddr = "10.0.2.1:5000".parse().unwrap();
        let contract_id = make_contract_id(1);
        let contract_key = make_contract_key(1);

        // Create mutual downstream: A has B as downstream, B has A as downstream
        // Neither has upstream. NO proper source exists.
        let mut snap_a = TopologySnapshot::new(peer_a, 0.2);
        snap_a.set_contract(
            contract_id,
            ContractSubscription {
                contract_key,
                upstream: None,
                downstream: vec![peer_b],
                is_hosting: true,
                has_client_subscriptions: false,
            },
        );

        let mut snap_b = TopologySnapshot::new(peer_b, 0.3);
        snap_b.set_contract(
            contract_id,
            ContractSubscription {
                contract_key,
                upstream: None,
                downstream: vec![peer_a],
                is_hosting: true,
                has_client_subscriptions: false,
            },
        );

        register_topology_snapshot(network, snap_a);
        register_topology_snapshot(network, snap_b);

        let result = validate_topology(network, &contract_id, 0.5);

        // KNOWN LIMITATION: Both peers are treated as valid de-facto sources
        // because no proper source exists and both have (no upstream, has downstream).
        // This means mutual downstream is NOT detected in this scenario.
        assert!(
            result.disconnected_upstream.is_empty(),
            "KNOWN LIMITATION: Mutual downstream without proper source is not detected"
        );

        // The topology appears healthy but is actually broken
        // (updates from neither peer can reach an actual source)
        assert!(
            result.is_healthy(),
            "KNOWN LIMITATION: Mutual downstream appears healthy when no source exists"
        );

        clear_topology_snapshots(network);
    }
}
