//! # Topology Management
//!
//! This module manages peer connection decisions: when to add connections, when to remove them,
//! and whether to accept incoming connection requests.
//!
//! ## Connection Target Selection
//!
//! A Kleinberg 1/d distance distribution is uniform in log-distance, so the goal is
//! connection distances that cover log-distance space evenly. The primary mechanism is
//! **gap-based targeting**: aim at the center of the largest gap in the node's current
//! connection distances in log-distance space. This makes target selection adaptive:
//! nodes converge to the 1/d distribution faster by actively seeking the most deficient
//! distance range. See `small_world_rand::gap_target_directional`, which analyzes the
//! clockwise and counter-clockwise half-rings independently.
//!
//! [`TopologyManager::adjust_topology`] picks targets as follows:
//!
//! - Below `DENSITY_SELECTION_THRESHOLD` (5) connections and below `min_connections`:
//!   own location first, then evenly spaced ring locations (`bootstrap_target_locations`).
//! - Otherwise `sample_targets` is used. Its first target is always a directional gap
//!   target. When several targets are requested at once (below min_connections), the
//!   rest alternate with random Kleinberg 1/d samples (`small_world_rand::kleinberg_target`,
//!   inverse CDF `d = d_min * (d_max/d_min)^U`), which route along different paths and
//!   discover peers the gap targets would miss. Steady-state growth requests one target,
//!   so it is always a gap target.
//! - Topology swaps target the largest directional gap.
//!
//! Random Kleinberg sampling is also the fallback inside `gap_target_directional` when
//! there are no in-range connection distances. When own location is unknown, targets
//! are uniformly random.
//!
//! `operations::connect::join_ring_request` (gateway joins, cached-peer reconnects, the
//! startup loop) targets separately: own location (with jitter) below 3 connections, then
//! the non-directional `small_world_rand::gap_target`.
//!
//! ## When to Add/Remove/Swap
//!
//! - Below `min_connections` → add connections
//! - At/above `min_connections`, resource usage < 50% → add connections
//! - At/above `min_connections`, resource usage > 90% → remove connections
//! - Above `max_connections` → remove connections
//! - Whenever not removing and not resource-constrained → consider topology swap
//!
//! Resource usage is the mean over the last 5 minutes (`RATE_WINDOW`).
//!
//! ## Topology Swaps
//!
//! When at steady state (resource usage 50-90%), the manager checks whether
//! replacing a connection would improve the Kleinberg distribution. The swap
//! probability is proportional to how much the largest gap in log-distance space
//! exceeds the expected gap for an ideal distribution (`ln(k)/k` for k connections).
//! This makes swaps self-limiting: frequent when topology is poor, rare when it's
//! good. The connection to drop is the one with the lowest composite score
//! of normalized routing value and topology importance.
//!
//! ## Accepting Incoming Connections
//!
//! All inbound connection candidates are scored by the **Kleinberg gap score**: the
//! candidate's minimum distance to its nearest neighbor in log-distance space.
//! Candidates that fill the largest gap in the distribution score highest. See
//! `small_world_rand::kleinberg_score`.
//!
//! Connection acceptance uses non-directional scoring because directional (CW/CCW)
//! analysis during bootstrap has too few data points per side. Directional awareness
//! is applied later during steady-state topology management (swaps, pruning).
//!
//! Two acceptance policies use this score:
//!
//! 1. **Below min_connections** (`should_accept` in connection_manager): Probabilistic
//!    acceptance, `accept_prob = floor + gap_score`, where the floor slides from 0.9 at
//!    `KLEINBERG_FILTER_MIN_CONNECTIONS` down to 0.3 as the node approaches
//!    min_connections. This shapes the distribution during bootstrap without blocking it.
//!
//! 2. **At/above min_connections**: The gap score is fed into the [`ConnectionEvaluator`]
//!    which rate-limits acceptance by picking the best candidate from recent arrivals.
//!
//! Below `KLEINBERG_FILTER_MIN_CONNECTIONS` (3), all connections are accepted
//! unconditionally to avoid blocking initial bootstrap. Independently of the gap score,
//! a candidate that would become a new per-side nearest ring neighbor is admitted by the
//! nearest-neighbor lattice exception (see `ConnectionManager::should_accept`).
//!
//! ## Removing Connections
//!
//! When resource usage is high or over max_connections, peers are scored by a
//! composite metric that balances routing usefulness and topological importance:
//!
//! 1. **Routing value**: `request_count / bandwidth_used` (how useful the peer
//!    is for routing relative to its cost)
//! 2. **Topology value**: `removal_gap / expected_gap` (how big a gap would
//!    removing this peer create, normalized so 1.0 = average)
//! 3. **Composite**: `routing_value + β * topology_value` — the peer with the
//!    lowest composite score is pruned first
//! 4. **Guard**: peers whose removal would create a gap > 2× expected are
//!    never pruned (topology-critical protection)
//! 5. **Fallback**: if no peer qualifies via the composite score, the peer
//!    with the lowest topology value is removed

use crate::{message::TransactionType, ring::Location};
use connection_evaluator::ConnectionEvaluator;
use meter::Meter;
use outbound_request_counter::OutboundRequestCounter;
use request_density_tracker::{CachedDensityMap, RequestDensityTracker};
use std::cmp::Ordering;
use std::collections::BTreeMap;
use tokio::time::Instant;
use tracing::{Level, debug, event, info, span, trace, warn};

pub mod connection_evaluator;
mod constants;
pub(crate) mod meter;
pub(crate) mod outbound_request_counter;
pub(crate) mod rate;
pub mod request_density_tracker;
pub(crate) mod running_average;
pub(crate) mod small_world_rand;

use crate::ring::{Connection, PeerKeyLocation};
use crate::topology::meter::{
    ATTRIBUTION_SOURCE_TTL, AttributionSource, MAX_ATTRIBUTION_SOURCES, ResourceType,
};
use crate::topology::rate::{Rate, RateProportion};
use constants::*;
use request_density_tracker::DensityMapError;

/// When an attribution source was first and last heard from.
#[derive(Debug, Clone, Copy)]
struct SourceTimes {
    /// Earliest report. Decides whether the source is still ramping up.
    created: Instant,
    /// Latest report. Decides whether the source is idle and can be evicted.
    last_reported: Instant,
}

impl SourceTimes {
    fn new(at_time: Instant) -> Self {
        Self {
            created: at_time,
            last_reported: at_time,
        }
    }
}

/// Manages peer connection topology: adding, removing, and evaluating connections.
///
/// New connection targets come from [`Self::adjust_topology`]: during bootstrap, the
/// peer's own location plus evenly spaced ring locations; after that, gap-based targets
/// in log-distance space, sometimes mixed with random Kleinberg 1/d samples (see the
/// module docs).
///
/// The manager uses a [`ConnectionEvaluator`] to evaluate whether an incoming
/// connection candidate's Kleinberg gap score beats the other candidates seen within
/// a time window. The [`RequestDensityTracker`] still records request targets, but
/// the density map it produces is only consumed by tests; it does not influence
/// targeting or acceptance.
pub(crate) struct TopologyManager {
    limits: Limits,
    default_max_upstream_bandwidth: Rate,
    meter: Meter,
    source_creation_times: BTreeMap<AttributionSource, SourceTimes>,
    slow_connection_evaluator: ConnectionEvaluator,
    fast_connection_evaluator: ConnectionEvaluator,
    request_density_tracker: RequestDensityTracker,
    pub(crate) outbound_request_counter: OutboundRequestCounter,
    /// Must be updated when new neighbors are discovered.
    cached_density_map: CachedDensityMap,
    connection_acquisition_strategy: ConnectionAcquisitionStrategy,
    /// Connections that have been lossy for a while (`ring::link_quality`),
    /// worst first, set by the maintenance loop before each `adjust_topology`.
    /// Preferred as the victim when a drop or swap happens for its own
    /// reasons; loss alone never starts one. Empty when most of the node's
    /// links are lossy, since the loss is then its own link.
    ///
    /// A replacement started for loss alone is deliberately not done: it
    /// would aim at the lossy peer's own location, the CONNECT would usually
    /// end at that same peer, and the peer would be replaced again on every
    /// interval. Routing already steers traffic off it (`Router::loss_cost`).
    lossy_peers: Vec<std::net::SocketAddr>,
    /// Where the loss decisions are counted (telemetry).
    link_quality: Option<std::sync::Arc<crate::ring::link_quality::LinkQuality>>,
}

impl TopologyManager {
    /// Create a new TopologyManager specifying the peer's own Location
    pub(crate) fn new(limits: Limits) -> Self {
        let default_max_upstream_bandwidth = limits.max_upstream_bandwidth;
        TopologyManager {
            meter: Meter::new_with_window_size(100),
            limits,
            default_max_upstream_bandwidth,
            source_creation_times: BTreeMap::new(),
            slow_connection_evaluator: ConnectionEvaluator::new(
                SLOW_CONNECTION_EVALUATOR_WINDOW_DURATION,
            ),
            fast_connection_evaluator: ConnectionEvaluator::new(
                FAST_CONNECTION_EVALUATOR_WINDOW_DURATION,
            ),
            request_density_tracker: RequestDensityTracker::new(
                REQUEST_DENSITY_TRACKER_WINDOW_SIZE,
            ),
            cached_density_map: CachedDensityMap::new(),
            outbound_request_counter: OutboundRequestCounter::new(
                OUTBOUND_REQUEST_COUNTER_WINDOW_SIZE,
            ),
            connection_acquisition_strategy: ConnectionAcquisitionStrategy::Fast,
            lossy_peers: Vec::new(),
            link_quality: None,
        }
    }

    /// Count loss decisions in `quality`'s counters.
    pub(crate) fn set_link_quality(
        &mut self,
        quality: std::sync::Arc<crate::ring::link_quality::LinkQuality>,
    ) {
        self.link_quality = Some(quality);
    }

    /// The connections that are persistently lossy now, worst first
    /// (`LossView::persistently_lossy`: empty when the loss is the node's
    /// own).
    pub(crate) fn set_lossy_peers(&mut self, lossy: Vec<std::net::SocketAddr>) {
        self.lossy_peers = lossy;
    }

    #[cfg(test)]
    pub(crate) fn lossy_peers_for_test(&self) -> &[std::net::SocketAddr] {
        &self.lossy_peers
    }

    fn is_lossy(&self, peer: &PeerKeyLocation) -> bool {
        is_lossy(&self.lossy_peers, peer)
    }

    /// Count a victim choice the lossy preference changed: `chosen` is lossy
    /// and is not the peer `unpreferred` (the choice without the preference).
    fn count_lossy_victim(&self, chosen: &PeerKeyLocation, unpreferred: Option<&PeerKeyLocation>) {
        if self.is_lossy(chosen) && unpreferred != Some(chosen) {
            if let Some(quality) = &self.link_quality {
                quality
                    .decisions
                    .lossy_victims
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
    }

    pub(crate) fn refresh_cache(
        &mut self,
        neighbor_locations: &BTreeMap<Location, Vec<Connection>>,
    ) -> Result<(), DensityMapError> {
        self.cached_density_map
            .set(&self.request_density_tracker, neighbor_locations)?;
        Ok(())
    }

    /// Record a request and the location it's targeting
    pub(crate) fn record_request(
        &mut self,
        recipient: PeerKeyLocation,
        target: Location,
        request_type: TransactionType,
    ) {
        debug!(
            request_type = %request_type,
            recipient = %recipient,
            target_location = %target,
            "Recording request sent to peer"
        );

        self.request_density_tracker.sample(target);
        self.outbound_request_counter.record_request(recipient);
    }

    /// Evaluate a pre-computed score through the connection evaluator.
    ///
    /// Used by `should_accept` to feed the Kleinberg gap score through the
    /// same windowed comparison mechanism that rate-limits connection acceptance.
    ///
    /// `candidate` identifies the peer asking: its retry replaces its earlier
    /// score instead of competing with it (see [`ConnectionEvaluator`]).
    pub(crate) fn evaluate_new_connection_with_score(
        &mut self,
        candidate: std::net::SocketAddr,
        score: f64,
        current_time: Instant,
    ) -> bool {
        match self.connection_acquisition_strategy {
            ConnectionAcquisitionStrategy::Slow => {
                self.fast_connection_evaluator
                    .record_only_with_current_time(candidate, score, current_time);
                self.slow_connection_evaluator
                    .record_and_eval_with_current_time(candidate, score, current_time)
            }
            ConnectionAcquisitionStrategy::Fast => {
                self.slow_connection_evaluator
                    .record_only_with_current_time(candidate, score, current_time);
                self.fast_connection_evaluator
                    .record_and_eval_with_current_time(candidate, score, current_time)
            }
        }
    }

    #[cfg(test)]
    /// Get the ideal location for a new connection based on current neighbors and request density
    fn get_best_candidate_location(
        &self,
        this_peer_location: &Location,
    ) -> Result<Location, DensityMapError> {
        let density_map = self
            .cached_density_map
            .get()
            .ok_or(DensityMapError::EmptyNeighbors)?;

        let best_location = match density_map.get_max_density() {
            Ok(location) => {
                debug!(location = %location, "Max density found");
                location
            }
            Err(_) => {
                debug!(
                    fallback_location = %this_peer_location,
                    "An error occurred while getting max density, falling back to random location"
                );
                *this_peer_location
            }
        };
        Ok(best_location)
    }

    #[cfg(test)]
    pub(self) fn update_limits(&mut self, limits: Limits) {
        self.limits = limits;
    }

    /// Whether the nearest-neighbor ring lattice retention exemption is ACTIVE
    /// for this peer: the flag is set AND `max_connections` clears the
    /// minimum-degree floor ([`crate::ring::NN_LATTICE_MIN_MAX_CONNECTIONS`]).
    /// Mirrors `ConnectionManager::nn_lattice_active` (same gate, this side's
    /// budget), so the retention exemption is active exactly when the acceptance
    /// clause and discovery probe are. Passed into the free-function
    /// `protected_nearest_neighbors` / `select_fallback_peer_to_drop` so the
    /// score-based swap/prune paths never protect a lattice edge when the feature
    /// is gated off (e.g. the sparse-`max_connections` broad simulation suite).
    fn nn_lattice_active(&self) -> bool {
        crate::ring::nn_lattice_active_for(self.limits.max_connections)
    }

    /// Report the use of a resource with multiple attribution sources, splitting the usage
    /// evenly between the sources.
    /// This should be done in the lowest-level functions that consume the resource, taking
    /// an AttributionMeter as a parameter. This will be useful for contracts with multiple
    /// subscribers - where the responsibility should be split evenly among the subscribers.
    #[allow(dead_code)] // todo: maybe use this
    pub(crate) fn report_split_resource_usage(
        &mut self,
        attributions: &[AttributionSource],
        resource: ResourceType,
        value: f64,
        at_time: Instant,
    ) {
        let split_value = value / attributions.len() as f64;
        for attribution in attributions {
            self.report_resource_usage(attribution, resource, split_value, at_time);
        }
    }

    /// Bound peer-attributed resource state to the set of live peers.
    ///
    /// Drops `source_creation_times` and meter entries for every
    /// `AttributionSource::Peer` whose `PeerKeyLocation` is not in `live`.
    /// Contract/Delegate sources are untouched HERE because their lifecycle
    /// is not tied to the live-connection set; instead they (and any peer
    /// entries that outlive a missed prune) are bounded at insertion time by
    /// [`Self::bound_source_creation_times`], mirroring the meter's own
    /// TTL + cap eviction. Called once per maintenance tick by the bandwidth
    /// bridge so `source_creation_times` (which `extrapolated_usage`
    /// iterates every tick) does not grow without bound as peers churn
    /// (#3453 review).
    pub(crate) fn retain_peer_sources(
        &mut self,
        live: &std::collections::HashSet<PeerKeyLocation>,
    ) {
        self.source_creation_times.retain(|source, _| match source {
            AttributionSource::Peer(peer) => live.contains(peer),
            // Enumerated explicitly (not `_`) so a future AttributionSource
            // variant must consciously decide its retention policy here.
            // Non-peer sources are bounded by `bound_source_creation_times`,
            // not by this live-set prune.
            AttributionSource::Delegate(_) | AttributionSource::Contract(_) => true,
        });
        self.meter.retain_peer_sources(live);
    }

    /// Size-bound `source_creation_times` before inserting a brand-new source.
    ///
    /// `source_creation_times` is keyed by `AttributionSource` — the same
    /// externally-influenced keyspace as the meter's `attribution_meters` —
    /// and `retain_peer_sources` only ever prunes `Peer` entries, so
    /// Contract/Delegate sources would otherwise accumulate one entry per
    /// distinct source ever reported (and `extrapolated_usage` iterates the
    /// whole map every maintenance tick). Per `.claude/rules/code-style.md`
    /// it must be size-bounded at insertion time, and per the AGENTS.md GC
    /// rule the exemption from the live-peer prune must be time-bounded.
    ///
    /// Two phases, both keyed on the last report and sharing the meter's
    /// constants, so the two maps expire a source on the same schedule (at the
    /// cap they may pick different victims among equally old last reports):
    ///
    /// 1. Drop every entry whose last report is older than
    ///    [`ATTRIBUTION_SOURCE_TTL`].
    /// 2. If still at [`MAX_ATTRIBUTION_SOURCES`], evict the single
    ///    least-recently-reported entry so the new source can be inserted.
    ///
    /// Never evict by creation time: a long-connected peer would be dropped
    /// while still reporting, then re-created as brand new by its next report,
    /// which exempts it from load shedding for [`SOURCE_RAMP_UP_DURATION`].
    fn bound_source_creation_times(&mut self, now: Instant) {
        // Phase 1: TTL prune.
        self.source_creation_times.retain(|_, times| {
            now.saturating_duration_since(times.last_reported) < ATTRIBUTION_SOURCE_TTL
        });

        if self.source_creation_times.len() < MAX_ATTRIBUTION_SOURCES {
            return;
        }

        // Phase 2: evict the single least-recently-reported entry.
        if let Some(oldest) = self
            .source_creation_times
            .iter()
            .min_by_key(|(_, times)| times.last_reported)
            .map(|(source, _)| source.clone())
        {
            self.source_creation_times.remove(&oldest);
        }
    }

    pub(crate) fn report_resource_usage(
        &mut self,
        attribution: &AttributionSource,
        resource: ResourceType,
        amount: f64,
        at_time: Instant,
    ) {
        if let Some(times) = self.source_creation_times.get_mut(attribution) {
            times.created = times.created.min(at_time);
            times.last_reported = times.last_reported.max(at_time);
        } else {
            // Bound the map BEFORE inserting a brand-new source so the cap is
            // enforced at insertion time. Reporting against an existing
            // source never grows the map, so this scan is skipped on the hot
            // path (matching `Meter::report`).
            self.bound_source_creation_times(at_time);
            self.source_creation_times
                .insert(attribution.clone(), SourceTimes::new(at_time));
        }

        self.meter.report(attribution, resource, amount, at_time);
    }

    /// When `source` was first reported, if it is still tracked. Test-only.
    #[cfg(test)]
    pub(crate) fn source_creation_time_for_test(
        &self,
        source: &AttributionSource,
    ) -> Option<Instant> {
        self.source_creation_times
            .get(source)
            .map(|times| times.created)
    }

    /// Outbound requests recorded for `peer` in the counter's window. Test-only.
    #[cfg(test)]
    pub(crate) fn outbound_request_count_for_test(&self, peer: &PeerKeyLocation) -> usize {
        self.outbound_request_counter.get_request_count(peer)
    }

    /// Record an outbound request to a peer, along with the target Location of that request
    pub(crate) fn report_outbound_request(&mut self, peer: PeerKeyLocation, target: Location) {
        self.request_density_tracker.sample(target);
        self.outbound_request_counter.record_request(peer);
    }

    /// Calculate total usage for a resource type extrapolating usage for resources that
    /// are younger than [SOURCE_RAMP_UP_DURATION]
    fn extrapolated_usage(&mut self, resource_type: &ResourceType, now: Instant) -> Usage {
        let function_span = span!(Level::DEBUG, "extrapolated_usage_function");
        let _enter = function_span.enter();

        let mut total_usage: Rate = Rate::new_per_second(0.0);
        let mut usage_per_source: BTreeMap<AttributionSource, Rate> = BTreeMap::new();

        // Step 1: Collect data
        let collect_data_span = span!(Level::DEBUG, "collect_data");
        let _collect_data_guard = collect_data_span.enter();
        debug!("Collecting data from source_creation_times");
        let mut usage_data = Vec::new();
        for (source, times) in self.source_creation_times.iter() {
            // Skip sources that cannot contribute to this resource type —
            // e.g. Contract sources never produce bandwidth samples. Without
            // this filter, the ramping-up branch below synthesizes a
            // non-zero rate via the network-wide P50 estimator even for
            // a source that has produced zero samples of the requested
            // resource, inflating total_usage and driving spurious
            // connection-removal decisions. See `AttributionSource::contributes_to`.
            if !source.contributes_to(resource_type) {
                continue;
            }
            let ramping_up = now.duration_since(times.created) <= SOURCE_RAMP_UP_DURATION;
            debug!(
                "Source: {:?}, Creation time: {:?}, Ramping up: {}",
                source, times.created, ramping_up
            );
            usage_data.push((source.clone(), ramping_up));
        }
        drop(_collect_data_guard);

        // Step 2: Process data
        let process_data_span = span!(Level::DEBUG, "process_data");
        let _process_data_guard = process_data_span.enter();
        debug!("Processing data for usage calculation");
        for (source, ramping_up) in usage_data {
            let usage_rate: Option<Rate> = if ramping_up {
                debug!("Source {:?} is ramping up", source);
                self.meter.get_adjusted_usage_rate(resource_type, now)
            } else {
                debug!("Source {:?} is not ramping up", source);
                self.attributed_usage_rate(&source, resource_type, now)
            };
            debug!("Usage rate for source {:?}: {:?}", source, usage_rate);
            total_usage += usage_rate.unwrap_or(Rate::new_per_second(0.0));
            usage_per_source.insert(source, usage_rate.unwrap_or(Rate::new_per_second(0.0)));
        }
        drop(_process_data_guard);

        debug!("Total usage: {:?}", total_usage);
        debug!("Usage per source: {:?}", usage_per_source);

        Usage {
            total: total_usage,
            per_source: usage_per_source,
        }
    }

    pub(crate) fn attributed_usage_rate(
        &mut self,
        source: &AttributionSource,
        resource_type: &ResourceType,
        now: Instant,
    ) -> Option<Rate> {
        self.meter.attributed_usage_rate(source, resource_type, now)
    }

    /// Unfiltered multi-axis per-contract cost-rate read for the unified hosting
    /// decision (#6636).
    pub(crate) fn contract_cost_rates_unfiltered_multi(
        &self,
        resources: &[ResourceType],
        now: Instant,
        min_window: std::time::Duration,
    ) -> Vec<(
        f64,
        std::collections::HashMap<freenet_stdlib::prelude::ContractInstanceId, f64>,
    )> {
        self.meter
            .contract_cost_rates_unfiltered_multi(resources, now, min_window)
    }

    /// Update the upstream bandwidth limit live when the operator changes
    /// `LiveBandwidthControl` (#6636).
    pub(crate) fn update_upstream_bandwidth_limit(&mut self, bytes_per_sec: Option<u64>) {
        let rate = match bytes_per_sec {
            Some(bytes) if bytes > 0 => Rate::new_per_second(bytes as f64),
            _ => self.default_max_upstream_bandwidth,
        };
        self.limits.max_upstream_bandwidth = rate;
    }

    #[cfg(test)]
    pub(crate) fn max_upstream_bandwidth_per_sec(&self) -> f64 {
        self.limits.max_upstream_bandwidth.per_second()
    }

    /// Determine whether to add or remove connections based on current connection
    /// count and resource usage.
    ///
    /// When adding connections, targets are selected using gap-based targeting:
    /// the center of the largest gap in the node's connection distribution in
    /// log-distance space (see `small_world_rand::gap_target_directional`),
    /// alternated with random Kleinberg samples by `sample_targets` when several
    /// targets are requested. Below `DENSITY_SELECTION_THRESHOLD` connections (and
    /// below min_connections), bootstrap targets are used instead
    /// (`bootstrap_target_locations`). When own location is unknown, random targets
    /// are used as fallback.
    ///
    /// `neighbors` is every ring connection and `idle_neighbors` those that a
    /// swap may replace (the caller leaves out peers with recent traffic,
    /// unless every peer has some).
    /// Removal always works from `neighbors`: a peer it cannot place on the
    /// ring has no protection and only a default score, so leaving busy peers
    /// out would make the nearest or a topology-critical one a likely victim.
    /// Swaps and new targets look only at `idle_neighbors`.
    pub(crate) fn adjust_topology(
        &mut self,
        neighbors: &BTreeMap<Location, Vec<Connection>>,
        idle_neighbors: &BTreeMap<Location, Vec<Connection>>,
        my_location: &Option<Location>,
        at_time: Instant,
        current_connections: usize,
    ) -> TopologyAdjustment {
        // Below min_connections: add connections to reach the minimum.
        if current_connections < self.limits.min_connections {
            let needed = self.limits.min_connections - current_connections;

            // With 5+ connections, use gap-based targeting mixed with random
            // Kleinberg samples (see sample_targets)
            if current_connections >= DENSITY_SELECTION_THRESHOLD {
                let locations = Self::sample_targets(my_location, idle_neighbors, needed);
                return TopologyAdjustment::AddConnections(locations);
            }

            let locations = bootstrap_target_locations(my_location, current_connections, needed);

            #[cfg(debug_assertions)]
            if current_connections == 0 {
                thread_local! {
                    static LAST_LOG: std::cell::RefCell<Instant> = std::cell::RefCell::new(Instant::now());
                }
                if LAST_LOG.with(|last_log| {
                    last_log.borrow().elapsed() > std::time::Duration::from_secs(10)
                }) {
                    LAST_LOG.with(|last_log| {
                        tracing::trace!(
                            minimum_num_peers_hard_limit = self.limits.min_connections,
                            num_peers = current_connections,
                            to_add = needed,
                            "Bootstrap: adding first connection at own location"
                        );
                        *last_log.borrow_mut() = Instant::now();
                    });
                }
            }

            return TopologyAdjustment::AddConnections(locations);
        }

        // At/above min_connections: use resource usage to decide.
        let increase_usage_if_below: RateProportion =
            RateProportion::new(MINIMUM_DESIRED_RESOURCE_USAGE_PROPORTION);
        let decrease_usage_if_above: RateProportion =
            RateProportion::new(MAXIMUM_DESIRED_RESOURCE_USAGE_PROPORTION);

        let (resource_type, usage_proportion) = self.calculate_usage_proportion(at_time);
        let overloaded = usage_proportion > decrease_usage_if_above;

        // Track whether we should suppress topology swaps. Swaps should NOT
        // fire when resource usage is high and we're pinned at min_connections
        // (Codex review catch: don't churn connections under load).
        let mut suppress_swap = false;

        let adjustment: anyhow::Result<TopologyAdjustment> = if current_connections
            > self.limits.max_connections
        {
            debug!(
                current_connections,
                max_connections = self.limits.max_connections,
                "Above max connections, removing"
            );
            self.update_connection_acquisition_strategy(ConnectionAcquisitionStrategy::Slow);
            Ok(self.select_connections_to_remove(
                &resource_type,
                overloaded,
                at_time,
                my_location,
                neighbors,
            ))
        } else if usage_proportion < increase_usage_if_below {
            // Cap growth: low bandwidth above this threshold likely reflects low
            // demand (few contract operations), not insufficient connections.
            let low_usage_cap = ((self.limits.min_connections as f64
                * LOW_USAGE_CONNECTION_GROWTH_FACTOR) as usize)
                .min(self.limits.max_connections);
            if current_connections >= low_usage_cap {
                debug!(
                    current_connections,
                    low_usage_cap,
                    "Resource usage low but at low-usage connection cap — not adding"
                );
                Ok(TopologyAdjustment::NoChange)
            } else {
                debug!(
                    resource_type = ?resource_type,
                    usage_proportion = ?usage_proportion,
                    current_connections,
                    low_usage_cap,
                    "Resource usage below threshold, adding connection"
                );
                self.update_connection_acquisition_strategy(ConnectionAcquisitionStrategy::Fast);
                let locations = Self::sample_targets(my_location, idle_neighbors, 1);
                Ok(TopologyAdjustment::AddConnections(locations))
            }
        } else if overloaded {
            if current_connections <= self.limits.min_connections {
                debug!(
                    current_connections,
                    min_connections = self.limits.min_connections,
                    "Resource usage high but at min_connections — not removing"
                );
                suppress_swap = true;
                Ok(TopologyAdjustment::NoChange)
            } else {
                debug!(
                    resource_type = ?resource_type,
                    usage_proportion = ?usage_proportion,
                    "Resource usage above threshold, removing connection"
                );
                Ok(self.select_connections_to_remove(
                    &resource_type,
                    overloaded,
                    at_time,
                    my_location,
                    neighbors,
                ))
            }
        } else {
            Ok(TopologyAdjustment::NoChange)
        };

        // Enforce max-connections cap: if we're still over after the main logic,
        // use fallback removal (drop the least topologically important peer).
        if current_connections > self.limits.max_connections {
            let mut adj = adjustment.unwrap_or(TopologyAdjustment::NoChange);
            if matches!(adj, TopologyAdjustment::NoChange) {
                if let Some(peer) = select_fallback_peer_to_drop(
                    self.nn_lattice_active(),
                    neighbors,
                    my_location,
                    &self.lossy_peers,
                ) {
                    let unpreferred = select_fallback_peer_to_drop(
                        self.nn_lattice_active(),
                        neighbors,
                        my_location,
                        &[],
                    );
                    self.count_lossy_victim(&peer, unpreferred.as_ref());
                    info!(
                        current_connections,
                        max_connections = self.limits.max_connections,
                        peer = %peer,
                        "Enforcing max-connections cap via fallback removal"
                    );
                    adj = TopologyAdjustment::RemoveConnections(vec![peer]);
                } else {
                    warn!(
                        current_connections,
                        max_connections = self.limits.max_connections,
                        "Over capacity but no removable peer found"
                    );
                }
            }
            return adj;
        }

        let adj = adjustment.unwrap_or(TopologyAdjustment::NoChange);

        // Topology swap: when not removing connections and not under resource
        // pressure at min_connections, check whether replacing the least-routed
        // connection would improve the Kleinberg distribution. The swap's own
        // min_connections guard (in maybe_swap_connection) prevents swaps during
        // bootstrap. When the main logic returns AddConnections, the swap can
        // override it — the node already has min_connections so the swap's
        // topology improvement is more valuable than growing beyond min.
        if !suppress_swap && !matches!(adj, TopologyAdjustment::RemoveConnections(_)) {
            let swap = self.maybe_swap_connection(my_location, idle_neighbors, current_connections);
            if !matches!(swap, TopologyAdjustment::NoChange) {
                return swap;
            }
        }

        adj
    }

    /// Sample `count` target locations using a mix of gap-based and random
    /// Kleinberg targeting to balance distribution quality with exploration.
    ///
    /// Pure gap-based targeting converges: the same gap repeatedly produces
    /// the same terminus peer (already connected), wasting CONNECT attempts.
    /// To break this cycle, every other target uses random Kleinberg 1/d
    /// sampling, which discovers new peers via different routing paths.
    ///
    /// Gap-based targets insert synthetic neighbors so subsequent gap targets
    /// shift to different gaps rather than clustering.
    ///
    /// Falls back to pure random Kleinberg 1/d sampling when own location
    /// is unknown or there are no existing connections.
    fn sample_targets(
        my_location: &Option<Location>,
        neighbor_locations: &BTreeMap<Location, Vec<Connection>>,
        count: usize,
    ) -> Vec<Location> {
        match my_location {
            Some(loc) => {
                let mut signed_distances: Vec<f64> = neighbor_locations
                    .keys()
                    .map(|nloc| loc.signed_distance(*nloc))
                    .collect();
                let mut targets = Vec::with_capacity(count);
                for i in 0..count {
                    // Alternate between gap-based and random Kleinberg targets.
                    // Gap-based fills the largest distribution hole; random
                    // Kleinberg explores diverse routing paths to find new peers
                    // that gap targeting misses (because the gap's terminus peer
                    // is already connected).
                    let target = if i % 2 == 0 {
                        let t = small_world_rand::gap_target_directional(*loc, &signed_distances);
                        // Insert synthetic neighbor to shift next gap target
                        signed_distances.push(loc.signed_distance(t));
                        t
                    } else {
                        small_world_rand::kleinberg_target(*loc)
                    };
                    targets.push(target);
                }
                targets
            }
            None => (0..count).map(|_| Location::random()).collect(),
        }
    }

    fn calculate_usage_proportion(&mut self, at_time: Instant) -> (ResourceType, RateProportion) {
        let mut usage_rate_per_type = BTreeMap::new();
        for resource_type in ResourceType::all() {
            let usage = self.extrapolated_usage(&resource_type, at_time);
            let proportion = usage.total.proportion_of(&self.limits.get(&resource_type));
            usage_rate_per_type.insert(resource_type, proportion);
        }

        let max_usage_rate = usage_rate_per_type
            .iter()
            .max_by(|(_, a), (_, b)| a.partial_cmp(b).unwrap_or(Ordering::Equal))
            .unwrap();

        (*max_usage_rate.0, *max_usage_rate.1)
    }

    fn update_connection_acquisition_strategy(
        &mut self,
        new_strategy: ConnectionAcquisitionStrategy,
    ) {
        self.connection_acquisition_strategy = new_strategy;
    }

    /// The peer to drop, judged by its use of `resource_type`. `overloaded` says
    /// that the node uses too much of it. A peer that uses none is then no
    /// candidate, since dropping it would relieve nothing. When there are only
    /// too many connections, such a peer is a good one to drop, but a leaf,
    /// which has traffic without being one of `neighbor_locations`, is not.
    fn select_connections_to_remove(
        &mut self,
        resource_type: &ResourceType,
        overloaded: bool,
        at_time: Instant,
        my_location: &Option<Location>,
        neighbor_locations: &BTreeMap<Location, Vec<Connection>>,
    ) -> TopologyAdjustment {
        let function_span = span!(Level::INFO, "remove_connections");
        let _enter = function_span.enter();

        // Collect all signed connection distances for directional topology scoring.
        let all_signed_distances: Vec<f64> = match my_location {
            Some(my_loc) => neighbor_locations
                .keys()
                .map(|nloc| my_loc.signed_distance(*nloc))
                .collect(),
            None => Vec::new(),
        };

        // Never shed a guaranteed nearest-neighbor lattice edge to relieve
        // resource pressure (mechanism 4). Match protected candidates by signed
        // distance (bijective with the neighbor Location for a fixed own
        // location). This path only runs above min_connections, so at least one
        // non-lattice candidate always remains. The exemption is gated on the
        // lattice being ACTIVE for this peer's budget (below the minimum-degree
        // floor it is empty, so the score paths behave exactly as pre-lattice).
        let nn_active = self.nn_lattice_active();
        let protected_signed: Vec<f64> = match my_location {
            Some(my_loc) => protected_nearest_neighbors(nn_active, my_location, neighbor_locations)
                .iter()
                .map(|loc| my_loc.signed_distance(*loc))
                .collect(),
            None => Vec::new(),
        };
        let is_protected = |sd: Option<f64>| -> bool {
            matches!(sd, Some(d) if protected_signed.iter().any(|p| (p - d).abs() < 1e-12))
        };

        // Build a peer-location index for O(1) lookup (avoids O(N²) scan).
        // Stores (signed_distance, peers_at_same_location) for each peer.
        let peer_to_loc_info: std::collections::HashMap<PeerKeyLocation, (f64, usize)> =
            match my_location {
                Some(my_loc) => neighbor_locations
                    .iter()
                    .flat_map(|(loc, conns)| {
                        let signed_dist = my_loc.signed_distance(*loc);
                        let count = conns.len();
                        conns
                            .iter()
                            .map(move |c| (c.location.clone(), (signed_dist, count)))
                    })
                    .collect(),
                None => std::collections::HashMap::new(),
            };

        // Pass 1: collect candidates with raw routing values and signed distances.
        struct Candidate {
            peer: PeerKeyLocation,
            routing_value: f64,
            peer_signed_distance: Option<f64>,
            peers_at_location: usize,
        }
        let mut candidates = Vec::new();

        for (source, source_usage) in self.meter.get_usage_rates(resource_type, at_time) {
            if overloaded && source_usage.per_second() <= 0.0 {
                continue;
            }
            if let Some(times) = self.source_creation_times.get(&source) {
                if at_time.duration_since(times.created) <= SOURCE_RAMP_UP_DURATION {
                    continue;
                }
            } else {
                continue;
            }

            if let AttributionSource::Peer(peer) = source {
                let is_neighbor = my_location.is_none() || peer_to_loc_info.contains_key(&peer);
                if !overloaded && !is_neighbor {
                    continue;
                }
                let request_count = self.outbound_request_counter.get_request_count(&peer) as f64;
                let per_sec = source_usage.per_second();
                // Guard against NaN/Inf when bandwidth is zero.
                let routing_value = if per_sec > 0.0 {
                    request_count / per_sec
                } else {
                    0.0
                };
                let (peer_signed_distance, peers_at_location) = match peer_to_loc_info.get(&peer) {
                    Some(&(sd, count)) => (Some(sd), count),
                    None => (None, 1),
                };

                candidates.push(Candidate {
                    peer,
                    routing_value,
                    peer_signed_distance,
                    peers_at_location,
                });
            }
        }

        // Normalize routing values to [0, 1] so they're comparable with topology_value.
        let max_routing = candidates
            .iter()
            .map(|c| c.routing_value)
            .fold(0.0_f64, f64::max);

        // Pass 2: compute composite scores with normalized routing values.
        // A persistently lossy peer goes first whatever its score (the guards
        // above and below still apply to it): `(clean, score)` is the order.
        let mut worst: Option<(PeerKeyLocation, (bool, f64))> = None;
        // The same choice without the lossy preference, to count only the
        // choices the preference changed.
        let mut worst_unpreferred: Option<(PeerKeyLocation, f64)> = None;

        for c in &candidates {
            // Skip guaranteed lattice edges (mechanism 4).
            if is_protected(c.peer_signed_distance) {
                continue;
            }
            let normalized_routing = if max_routing > 0.0 {
                c.routing_value / max_routing
            } else {
                0.0
            };

            let effective_value = match c.peer_signed_distance {
                Some(signed_dist) => {
                    match composite_score(
                        normalized_routing,
                        signed_dist,
                        &all_signed_distances,
                        c.peers_at_location,
                    ) {
                        Some(score) => score,
                        None => {
                            // Topology-critical — skip
                            continue;
                        }
                    }
                }
                // No own location or peer not found — use normalized routing
                // with default topology (1.0)
                None => normalized_routing + TOPOLOGY_WEIGHT,
            };

            event!(
                Level::DEBUG,
                routing_value = c.routing_value,
                normalized_routing,
                effective_value,
                peer = ?c.peer,
            );

            if worst_unpreferred
                .as_ref()
                .is_none_or(|(_, v)| effective_value.total_cmp(v) == Ordering::Less)
            {
                worst_unpreferred = Some((c.peer.clone(), effective_value));
            }
            let key = (!self.is_lossy(&c.peer), effective_value);
            if let Some((_, worst_key)) = worst {
                if key.0.cmp(&worst_key.0).then(key.1.total_cmp(&worst_key.1)) == Ordering::Less {
                    worst = Some((c.peer.clone(), key));
                }
            } else {
                worst = Some((c.peer.clone(), key));
            }
        }

        if let Some((peer, _)) = worst {
            event!(Level::INFO, action = "Recommend peer for removal", peer = ?peer);
            self.count_lossy_victim(&peer, worst_unpreferred.as_ref().map(|(p, _)| p));
            TopologyAdjustment::RemoveConnections(vec![peer])
        } else if !candidates.is_empty() {
            // All candidates were topology-critical, but we're under resource
            // pressure and must shed load. Fall back to least-topology-important.
            event!(Level::WARN, "All peers topology-critical, using fallback");
            match select_fallback_peer_to_drop(
                nn_active,
                neighbor_locations,
                my_location,
                &self.lossy_peers,
            ) {
                Some(peer) => {
                    let unpreferred = select_fallback_peer_to_drop(
                        nn_active,
                        neighbor_locations,
                        my_location,
                        &[],
                    );
                    self.count_lossy_victim(&peer, unpreferred.as_ref());
                    TopologyAdjustment::RemoveConnections(vec![peer])
                }
                None => TopologyAdjustment::NoChange,
            }
        } else {
            event!(Level::WARN, "Couldn't find a suitable peer to remove");
            TopologyAdjustment::NoChange
        }
    }

    /// Probabilistically decide whether to swap a connection to improve topology.
    ///
    /// Computes the largest gap in the current connection distribution in
    /// log-distance space, compares it to the expected gap for an ideal
    /// Kleinberg distribution, and triggers a swap with probability
    /// proportional to the excess. The connection to drop is the one with
    /// the lowest composite score of normalized routing value and topology
    /// importance, respecting the topology guard for critical connections.
    fn maybe_swap_connection(
        &self,
        my_location: &Option<Location>,
        neighbor_locations: &BTreeMap<Location, Vec<Connection>>,
        current_connections: usize,
    ) -> TopologyAdjustment {
        if current_connections < self.limits.min_connections {
            return TopologyAdjustment::NoChange;
        }

        let Some(&my_loc) = my_location.as_ref() else {
            return TopologyAdjustment::NoChange;
        };

        let signed_distances: Vec<f64> = neighbor_locations
            .keys()
            .map(|nloc| my_loc.signed_distance(*nloc))
            .collect();

        let (largest_gap, side_count) =
            small_world_rand::largest_gap_size_directional(&signed_distances);

        // Expected largest gap for k uniform points on [0,1]: ~ln(k)/k.
        // side_count is the point count on the side that produced the worst gap.
        // When a side is empty (count=0, gap=1.0), we use a very small expected gap
        // to ensure a swap is triggered.
        let expected_gap = if side_count == 0 {
            EXPECTED_GAP_FLOOR
        } else {
            let k = side_count as f64;
            k.ln().max(EXPECTED_GAP_FLOOR) / k
        };

        // Swap probability proportional to how much the gap exceeds expected.
        // When gap == expected: excess = 0, no swap.
        // When gap == 2x expected: excess = 1.0, swap at MAX_SWAP_PROB_PER_TICK.
        let excess = ((largest_gap / expected_gap) - 1.0).clamp(0.0, 1.0);
        let swap_prob = excess * MAX_SWAP_PROB_PER_TICK;

        if swap_prob <= 0.0 {
            return TopologyAdjustment::NoChange;
        }

        let roll: f64 = crate::config::GlobalRng::random_range(0.0..1.0);
        if roll >= swap_prob {
            trace!(
                largest_gap,
                expected_gap, excess, swap_prob, roll, "Topology swap check: not triggered"
            );
            return TopologyAdjustment::NoChange;
        }

        // Never swap away a guaranteed nearest-neighbor lattice edge
        // (mechanism 4). Gated on the lattice being active for this peer's budget
        // (empty below the minimum-degree floor).
        let protected =
            protected_nearest_neighbors(self.nn_lattice_active(), my_location, neighbor_locations);

        // Collect raw routing values for normalization.
        // Note: uses raw request count (not requests/bandwidth like the removal path)
        // because swap decisions care about routing utility, not bandwidth cost.
        // Both paths normalize to [0,1] so the ranking within each is correct.
        let peers_with_routing: Vec<_> = neighbor_locations
            .iter()
            .filter(|(loc, _)| !protected.contains(loc))
            .flat_map(|(loc, conns)| {
                let count = conns.len();
                conns.iter().map(move |conn| (loc, conn, count))
            })
            .map(|(loc, conn, count)| {
                let peer_signed_dist = my_loc.signed_distance(*loc);
                let routing_value = self
                    .outbound_request_counter
                    .get_request_count(&conn.location) as f64;
                (
                    conn.location.clone(),
                    peer_signed_dist,
                    routing_value,
                    count,
                )
            })
            .collect();

        let max_routing = peers_with_routing
            .iter()
            .map(|(_, _, rv, _)| *rv)
            .fold(0.0_f64, f64::max);

        // Find the best peer to drop: lowest composite score of normalized
        // routing value and topology importance, respecting the topology guard.
        let remove = peers_with_routing
            .into_iter()
            .filter_map(|(peer, peer_signed_dist, routing_value, peers_at_loc)| {
                let normalized = if max_routing > 0.0 {
                    routing_value / max_routing
                } else {
                    0.0
                };
                let score = composite_score(
                    normalized,
                    peer_signed_dist,
                    &signed_distances,
                    peers_at_loc,
                )?;
                // A persistently lossy peer is swapped first.
                Some(((!self.is_lossy(&peer), score), peer))
            })
            .collect::<Vec<_>>();
        // The same choice without the lossy preference, to count only the
        // choices the preference changed.
        let unpreferred = remove
            .iter()
            .min_by(|((_, a), _), ((_, b), _)| a.partial_cmp(b).unwrap_or(Ordering::Equal))
            .map(|(_, peer)| peer.clone());
        let remove = remove
            .into_iter()
            .min_by(|((clean_a, a), _), ((clean_b, b), _)| {
                clean_a
                    .cmp(clean_b)
                    .then(a.partial_cmp(b).unwrap_or(Ordering::Equal))
            })
            .map(|(_, peer)| peer);

        let Some(remove) = remove else {
            return TopologyAdjustment::NoChange;
        };
        self.count_lossy_victim(&remove, unpreferred.as_ref());

        // Target the largest gap for the replacement connection.
        let add_location = small_world_rand::gap_target_directional(my_loc, &signed_distances);

        info!(
            largest_gap,
            expected_gap,
            excess,
            swap_prob,
            remove_peer = %remove,
            add_target = %add_location,
            "Topology swap triggered: replacing least-routed peer with gap-targeted connection"
        );

        TopologyAdjustment::SwapConnection {
            remove,
            add_location,
        }
    }
}

/// Select target locations for bootstrap (0 to DENSITY_SELECTION_THRESHOLD-1 connections).
///
/// - **0 connections**: single target at own location (or random if unknown).
/// - **1..DENSITY_SELECTION_THRESHOLD-1**: own location + evenly spaced ring targets.
///   Distinct locations ensure all targets survive BTreeSet deduplication in the caller.
fn bootstrap_target_locations(
    my_location: &Option<Location>,
    current_connections: usize,
    needed: usize,
) -> Vec<Location> {
    debug_assert!(current_connections < DENSITY_SELECTION_THRESHOLD);

    if current_connections == 0 {
        // First connection targets own location to help clustering
        return match my_location {
            Some(location) => vec![*location],
            None => vec![Location::random()],
        };
    }

    // Spread targets: first at own location, rest evenly spaced around the ring
    match my_location {
        Some(location) => {
            let mut locations = Vec::with_capacity(needed);
            locations.push(*location);
            for i in 1..needed {
                let offset = i as f64 / needed as f64;
                locations.push(Location::new_rounded(location.as_f64() + offset));
            }
            locations
        }
        None => (0..needed).map(|_| Location::random()).collect(),
    }
}

/// Compute the topology value for a peer given its signed distance and the full
/// set of signed connection distances. Returns `None` if the peer is topology-critical
/// (removal would create a gap > `TOPOLOGY_PROTECTION_THRESHOLD` times expected).
///
/// Uses directional (CW/CCW) gap analysis: the removal gap is computed only on
/// the peer's own half-ring, giving an accurate measure of its importance to
/// that side's Kleinberg distribution.
///
/// `peers_at_same_location`: how many connections share this peer's Location.
/// If > 1, removing this peer doesn't change the topology (others still cover it),
/// so the topology value is 0.0 (most prunable from topology perspective).
fn topology_value(
    peer_signed_distance: f64,
    all_signed_distances: &[f64],
    peers_at_same_location: usize,
) -> Option<f64> {
    let k = all_signed_distances.len();
    if k < 3 {
        return Some(1.0);
    }
    // If other peers share this location, removing this one doesn't change topology.
    if peers_at_same_location > 1 {
        return Some(0.0);
    }
    let (gap, same_side_count) =
        small_world_rand::removal_gap_directional(peer_signed_distance, all_signed_distances);
    // Directional removal gap is computed on one half-ring (CW or CCW).
    // Use the actual count on that side, not k/2, to handle skewed distributions.
    // Removing one of k_side peers merges two adjacent gaps:
    // expected removal gap = 2/(k_side + 1).
    let k_side = (same_side_count as f64).max(1.0);
    let expected_gap = 2.0 / (k_side + 1.0);
    let value = gap / expected_gap;
    if value > TOPOLOGY_PROTECTION_THRESHOLD {
        None // topology-critical
    } else {
        Some(value)
    }
}

/// Compute the composite pruning score for a peer: lower = more likely to prune.
///
/// `normalized_routing` should be in [0, 1] (divided by max routing value among peers).
/// `peer_signed_distance`: signed distance to the peer (positive=CW, negative=CCW).
/// `all_signed_distances`: signed distances to all neighbors.
/// `peers_at_same_location`: how many connections share this peer's Location.
/// Returns `None` if the peer is topology-critical and should not be pruned.
fn composite_score(
    normalized_routing: f64,
    peer_signed_distance: f64,
    all_signed_distances: &[f64],
    peers_at_same_location: usize,
) -> Option<f64> {
    let topo = topology_value(
        peer_signed_distance,
        all_signed_distances,
        peers_at_same_location,
    )?;
    Some(normalized_routing + TOPOLOGY_WEIGHT * topo)
}

/// The (up to two) nearest-neighbor lattice edges this peer must not shed:
/// its ring-closest connected neighbor on the SUCCESSOR side (higher location,
/// wrapping) and on the PREDECESSOR side (lower location, wrapping). These are
/// the guaranteed base-lattice edges (mechanism 4 — retention exemption); the
/// remaining connections are ordinary long links, freely prunable/swappable.
///
/// Derived on demand from the live connection set (not tracked as separate
/// state), so exactly one edge per side is ever protected and a superseded
/// former-nearest is automatically demoted to the long-link pool. Empty when
/// the lattice is inactive (`nn_active == false` — the flag is off, e.g. the
/// test control arm, OR this peer's `max_connections` is below the minimum-degree
/// floor), own location is unknown, or there are no neighbors. `nn_active` is the
/// full activation gate computed by the caller from its own `max_connections`
/// (`TopologyManager::nn_lattice_active`).
///
/// F2 (MEDIUM, known limitation — follow-up, not fixed here): protection is keyed
/// by `Location`, and `Location` is address-masked (a whole IPv4 /24 or IPv6 /48
/// collapses to one `Location`). So when two DISTINCT peers happen to share the
/// masked per-side-nearest `Location`, BOTH are exempted from score-based
/// swap/prune, not just the single edge. Narrowing to the specific edge peer is
/// NOT cheap here: the entire topology score/swap/prune layer is `Location`-keyed
/// (the candidate filters, `is_protected`, and the fallback drop all compare on
/// `Location`, and the "edge" is fundamentally a routing `Location`, not a peer
/// identity), and threading per-connection identity through all of them is a
/// larger, riskier change on a high-risk surface. The over-protection is bounded
/// and rare (only peers colliding on a /24-/48 mask, which are already ring-close)
/// and is a topology-efficiency nit, not a correctness or eclipse-cost change —
/// the exemption still only removes score-based swap, never liveness eviction.
fn protected_nearest_neighbors(
    nn_active: bool,
    my_location: &Option<Location>,
    neighbor_locations: &BTreeMap<Location, Vec<Connection>>,
) -> Vec<Location> {
    if !nn_active {
        return Vec::new();
    }
    let Some(my_loc) = *my_location else {
        return Vec::new();
    };
    let mut protected = Vec::with_capacity(2);
    for successor_side in [true, false] {
        let nearest = neighbor_locations
            .keys()
            .filter(|loc| {
                let sd = my_loc.signed_distance(**loc);
                sd != 0.0 && (sd > 0.0) == successor_side
            })
            .min_by(|a, b| {
                my_loc
                    .signed_distance(**a)
                    .abs()
                    .total_cmp(&my_loc.signed_distance(**b).abs())
            })
            .copied();
        if let Some(loc) = nearest {
            protected.push(loc);
        }
    }
    protected
}

fn is_lossy(lossy: &[std::net::SocketAddr], peer: &PeerKeyLocation) -> bool {
    !lossy.is_empty() && peer.socket_addr().is_some_and(|addr| lossy.contains(&addr))
}

/// Select the least topologically important peer to drop as a fallback.
///
/// Computes the removal gap for each peer and picks the one whose removal
/// creates the smallest gap (least important topologically). Falls back to
/// an arbitrary peer if own location is unknown.
fn select_fallback_peer_to_drop(
    nn_active: bool,
    neighbor_locations: &BTreeMap<Location, Vec<Connection>>,
    my_location: &Option<Location>,
    lossy: &[std::net::SocketAddr],
) -> Option<PeerKeyLocation> {
    let Some(my_loc) = my_location else {
        // No own location — fall back to arbitrary peer
        return neighbor_locations
            .values()
            .flatten()
            .next()
            .map(|conn| conn.location.clone());
    };

    let all_signed_distances: Vec<f64> = neighbor_locations
        .keys()
        .map(|nloc| my_loc.signed_distance(*nloc))
        .collect();

    // Prefer not to drop a guaranteed nearest-neighbor lattice edge
    // (mechanism 4). This is the last-resort over-max enforcement path, so
    // SAFETY takes priority over the exemption: if every connection is a
    // protected lattice edge (a degenerate tiny-max config), fall back to the
    // unfiltered set rather than leaving the node permanently over max.
    let protected = protected_nearest_neighbors(nn_active, my_location, neighbor_locations);
    let pick_least_important = |exclude_protected: bool| -> Option<PeerKeyLocation> {
        neighbor_locations
            .iter()
            .filter(|(loc, _)| !exclude_protected || !protected.contains(loc))
            .flat_map(|(loc, conns)| conns.iter().map(move |conn| (loc, conn)))
            .min_by(|(loc_a, conn_a), (loc_b, conn_b)| {
                let (gap_a, _) = small_world_rand::removal_gap_directional(
                    my_loc.signed_distance(**loc_a),
                    &all_signed_distances,
                );
                let (gap_b, _) = small_world_rand::removal_gap_directional(
                    my_loc.signed_distance(**loc_b),
                    &all_signed_distances,
                );
                // A persistently lossy peer goes first.
                (!is_lossy(lossy, &conn_a.location))
                    .cmp(&!is_lossy(lossy, &conn_b.location))
                    .then(gap_a.partial_cmp(&gap_b).unwrap_or(Ordering::Equal))
            })
            .map(|(_, conn)| conn.location.clone())
    };
    pick_least_important(true).or_else(|| pick_least_important(false))
}

#[derive(PartialEq, Debug, Clone, Copy)]
pub(crate) enum ConnectionAcquisitionStrategy {
    /// Acquire new connections slowly, be picky
    Slow,

    /// Acquire new connections aggressively, be less picky
    Fast,
}

#[cfg(test)]
mod tests {
    /// Runs the clustered-requests scenario and returns
    /// `(best_candidate_location, best_density_location)`.
    fn run_topology_scenario() -> (Location, Location) {
        const NUM_REQUESTS: usize = 5_000;
        let mut topology_manager = TopologyManager::new(Limits {
            max_upstream_bandwidth: Rate::new_per_second(1000.0),
            max_downstream_bandwidth: Rate::new_per_second(1000.0),
            min_connections: 5,
            max_connections: 200,
        });
        let mut current_neighbors = std::collections::BTreeMap::new();

        // Insert neighbors from 0.0 to 0.9
        for i in 0..10 {
            current_neighbors.insert(Location::new(i as f64 / 10.0), vec![]);
        }

        let this_peer_location = Location::new(0.39);

        // Simulate a bunch of random requests clustered around 0.35
        for _ in 0..NUM_REQUESTS {
            let requested_location = random_location(&random_location(&this_peer_location));
            // todo: Is PeerKeyLocation unimportant for this test?
            topology_manager.record_request(
                PeerKeyLocation::random(),
                requested_location,
                TransactionType::Get,
            );
        }

        topology_manager
            .cached_density_map
            .set(
                &topology_manager.request_density_tracker,
                &current_neighbors,
            )
            .unwrap();

        let best_candidate_location = topology_manager
            .get_best_candidate_location(&this_peer_location)
            .unwrap();

        // Find the location with the highest density score across 0.0 to 1.0
        let mut best_score = 0.0;
        let mut best_location = Location::new(0.0);
        for i in 0..100 {
            let candidate_location = Location::new(i as f64 / 100.0);
            let score = topology_manager
                .cached_density_map
                .get()
                .unwrap()
                .get_density_at(candidate_location)
                .unwrap();
            if score > best_score {
                best_score = score;
                best_location = candidate_location;
            }
        }
        (best_candidate_location, best_location)
    }

    /// Seed for `test_topology`. The scenario below is a statistical test over random
    /// request locations, so it must run from a fixed seed to be deterministic.
    const TOPOLOGY_TEST_SEED: u64 = 0x70B0_0001;

    /// Seed that makes the unseeded version of `test_topology` fail (found by sweeping
    /// seeds 0..40_000; 14 of them fail, ~0.035%).
    const TOPOLOGY_TIE_BREAK_SEED: u64 = 4069;

    #[test]
    fn test_topology() {
        // The requests are centred on 0.39, just below the 0.4 neighbor. A sample is
        // attributed to its nearest neighbor, so the neighbors at 0.3, 0.4 and 0.5 get
        // counts c3, c4, c5 and the two candidate midpoints score c3 + c4 (0.35) and
        // c4 + c5 (0.45). 0.35 wins exactly when c3 > c5, i.e. when more samples fall
        // more than 0.04 below the peer than more than 0.06 above it. That holds in
        // expectation but not for every draw, so the RNG has to be seeded.
        let _guard = GlobalRng::seed_guard(TOPOLOGY_TEST_SEED);
        let (best_candidate_location, best_location) = run_topology_scenario();

        // Should be half way between 0.3 and 0.4, the pair of neighbors that attracted
        // the most requests.
        assert_eq!(best_candidate_location, Location::new(0.35));

        // Best location should be 0.4 as that is closest to 0.39 which is the peer's location and
        // the request epicenter
        assert_eq!(best_location, Location::new(0.4));
    }

    /// Regression test for the `test_topology` flake: the scenario must be a pure function
    /// of the seed, and the tail draw that used to fail (c5 > c3, so the 0.45 midpoint
    /// wins) must reproduce exactly instead of appearing at random.
    #[test]
    fn test_topology_scenario_is_deterministic_for_a_fixed_seed() {
        for seed in [TOPOLOGY_TEST_SEED, TOPOLOGY_TIE_BREAK_SEED] {
            let first = GlobalRng::scoped_seed(seed, run_topology_scenario);
            let second = GlobalRng::scoped_seed(seed, run_topology_scenario);
            assert_eq!(first, second, "scenario diverged for seed {seed}");
        }
        assert_eq!(
            GlobalRng::scoped_seed(TOPOLOGY_TIE_BREAK_SEED, run_topology_scenario),
            (Location::new(0.45), Location::new(0.4)),
            "the seed that reproduces the original flake no longer does"
        );
    }

    /// Generates a random location that is close to the current peer location with a small
    /// world distribution.
    fn random_location(this_peer_location: &Location) -> Location {
        use crate::config::GlobalRng;
        tracing::debug!("Generating random location");
        let distance = small_world_rand::test_utils::random_link_distance(Distance::new(0.001));
        let location_f64 = if GlobalRng::random_bool(0.5) {
            this_peer_location.as_f64() - distance.as_f64()
        } else {
            this_peer_location.as_f64() + distance.as_f64()
        };
        let location_f64 = location_f64.rem_euclid(1.0);
        Location::new(location_f64)
    }

    use super::*;
    use crate::config::GlobalRng;
    use crate::ring::Distance;
    use std::time::Duration;

    /// Restores the per-thread nearest-neighbor lattice overrides to their
    /// production defaults (flag ON, floor-bypass OFF) on drop — even on panic —
    /// so a lattice test that calls `set_nn_lattice_enabled` cannot leak the
    /// floor-bypass to a later test on the SAME thread under plain `cargo test`
    /// (nextest is process-isolated, but `cargo test` reuses threads).
    /// `set_nn_lattice_enabled(true)` also force-activates (bypasses the
    /// minimum-degree floor), so the guard clears that explicitly rather than
    /// relying on a bare `set_nn_lattice_enabled(true)` cleanup that would itself
    /// leak force-active ON. Mirrors `NnLatticeTestGuard` in
    /// `tests/simulation_integration.rs`.
    struct NnLatticeOverrideGuard;
    impl Drop for NnLatticeOverrideGuard {
        fn drop(&mut self) {
            crate::ring::set_nn_lattice_enabled(true);
            crate::ring::set_nn_lattice_force_active(false);
        }
    }

    #[test_log::test]
    fn test_resource_manager_report() {
        // Create a TopologyManager with arbitrary limits
        let limits = Limits {
            max_upstream_bandwidth: Rate::new_per_second(1000.0),
            max_downstream_bandwidth: Rate::new_per_second(1000.0),
            max_connections: 200,
            min_connections: 5,
        };
        let mut resource_manager = TopologyManager::new(limits);

        // Report some usage and test that the total and attributed usage are updated
        let attribution = AttributionSource::Peer(PeerKeyLocation::random());
        let now = Instant::now();
        resource_manager.report_resource_usage(
            &attribution,
            ResourceType::InboundBandwidthBytes,
            100.0,
            now,
        );
        assert_eq!(
            resource_manager
                .meter
                .attributed_usage_rate(&attribution, &ResourceType::InboundBandwidthBytes, now)
                .unwrap()
                .per_second(),
            100.0
        );
    }

    fn test_limits() -> Limits {
        Limits {
            max_upstream_bandwidth: Rate::new_per_second(1000.0),
            max_downstream_bandwidth: Rate::new_per_second(1000.0),
            max_connections: 200,
            min_connections: 5,
        }
    }

    /// `evaluate_new_connection_with_score` must name the candidate to BOTH
    /// evaluators: the active one compares, the other only records. A retry
    /// after the strategy switches is compared with what the now-active
    /// evaluator recorded while it was inactive, so a wrong address recorded
    /// there would make the candidate tie with its own entry and be refused.
    #[test]
    fn a_retry_after_a_strategy_switch_is_not_refused_by_its_own_entry() {
        let mut topo = TopologyManager::new(test_limits());
        let a: std::net::SocketAddr = "10.0.0.1:1".parse().unwrap();
        let b: std::net::SocketAddr = "10.0.0.2:1".parse().unwrap();
        let start = Instant::now();
        // Fast (the default): `a` sets a high bar in both windows.
        assert!(topo.evaluate_new_connection_with_score(a, 0.9, start));
        // `a` ages out of the 60 s fast window; `b` is accepted and recorded
        // in the slow window too.
        assert!(topo.evaluate_new_connection_with_score(b, 0.5, start + Duration::from_secs(200)));
        // Slow now. `a` (t=0) has aged out of the 5 min slow window, `b`'s
        // own entry (t=200) has not: `b`'s retry is compared with nobody.
        topo.update_connection_acquisition_strategy(ConnectionAcquisitionStrategy::Slow);
        assert!(
            topo.evaluate_new_connection_with_score(b, 0.5, start + Duration::from_secs(310)),
            "the retry must not tie with its own entry in the slow window"
        );
        // A different candidate with the same score still loses to `b`.
        let c: std::net::SocketAddr = "10.0.0.3:1".parse().unwrap();
        assert!(!topo.evaluate_new_connection_with_score(c, 0.5, start + Duration::from_secs(311)));
    }

    /// Encode a u32 into a distinct `ContractInstanceId` so we can mint more
    /// than 256 distinct sources (a single `[byte; 32]` only yields 256).
    fn contract_source_n(i: u32) -> AttributionSource {
        use freenet_stdlib::prelude::ContractInstanceId;
        let mut bytes = [0u8; 32];
        bytes[0..4].copy_from_slice(&i.to_le_bytes());
        AttributionSource::Contract(ContractInstanceId::new(bytes))
    }

    /// MAJOR #1 regression: `source_creation_times` must be size-bounded.
    /// `retain_peer_sources` only prunes `Peer` entries, so without an
    /// insertion-time bound Contract sources accumulate forever (and
    /// `extrapolated_usage` iterates the whole map every tick). Filling past
    /// the cap with fresh sources (TTL never fires) must hold the map at the
    /// cap, evicting the oldest entry rather than growing.
    #[test_log::test]
    fn source_creation_times_bounded_by_cap() {
        let mut topo = TopologyManager::new(test_limits());
        let base = Instant::now();

        for i in 0..MAX_ATTRIBUTION_SOURCES {
            let at = base + Duration::from_millis(i as u64);
            topo.report_resource_usage(
                &contract_source_n(i as u32),
                ResourceType::StateBytesWritten,
                1.0,
                at,
            );
        }
        assert_eq!(topo.source_creation_times.len(), MAX_ATTRIBUTION_SOURCES);

        // One more fresh source: oldest (i == 0) must be evicted, not grow.
        let oldest = contract_source_n(0);
        let newcomer = contract_source_n(MAX_ATTRIBUTION_SOURCES as u32);
        let at = base + Duration::from_millis(MAX_ATTRIBUTION_SOURCES as u64);
        topo.report_resource_usage(&newcomer, ResourceType::StateBytesWritten, 1.0, at);

        assert_eq!(topo.source_creation_times.len(), MAX_ATTRIBUTION_SOURCES);
        assert!(!topo.source_creation_times.contains_key(&oldest));
        assert!(topo.source_creation_times.contains_key(&newcomer));
    }

    /// MAJOR #1 / combined-phase: an entry in `source_creation_times` older
    /// than the TTL is dropped the next time a NEW source is inserted, even
    /// when the map is nowhere near the cap.
    #[test_log::test]
    fn source_creation_times_ttl_evicts_stale_entry() {
        let mut topo = TopologyManager::new(test_limits());
        let t0 = Instant::now();
        let stale = contract_source_n(1);
        topo.report_resource_usage(&stale, ResourceType::StateBytesWritten, 1.0, t0);
        assert_eq!(topo.source_creation_times.len(), 1);

        let later = t0 + ATTRIBUTION_SOURCE_TTL + Duration::from_secs(1);
        let fresh = contract_source_n(2);
        topo.report_resource_usage(&fresh, ResourceType::StateBytesWritten, 1.0, later);

        assert!(!topo.source_creation_times.contains_key(&stale));
        assert!(topo.source_creation_times.contains_key(&fresh));
        assert_eq!(topo.source_creation_times.len(), 1);
    }

    /// A source that keeps reporting must outlive the TTL with its original
    /// creation time, however old it is. Evicting it by creation time made the
    /// next report re-create it as brand new, back inside the ramp-up window.
    #[test_log::test]
    fn ttl_eviction_spares_an_old_but_active_source() {
        let mut topo = TopologyManager::new(test_limits());
        let t0 = Instant::now();
        let active = contract_source_n(1);
        let idle = contract_source_n(2);
        let report = |topo: &mut TopologyManager, source: &AttributionSource, at| {
            topo.report_resource_usage(source, ResourceType::StateBytesWritten, 1.0, at);
        };
        report(&mut topo, &active, t0);
        report(&mut topo, &idle, t0);

        let last_report = t0 + ATTRIBUTION_SOURCE_TTL;
        report(&mut topo, &active, last_report);
        // A late sample with an older timestamp must not make it look idle.
        // (Another resource: each one's own samples must arrive in order.)
        topo.report_resource_usage(
            &active,
            ResourceType::InboundBandwidthBytes,
            1.0,
            t0 + Duration::from_secs(1),
        );
        // One second short of the TTL after its last report: still active.
        let now = last_report + ATTRIBUTION_SOURCE_TTL - Duration::from_secs(1);
        report(&mut topo, &contract_source_n(3), now);

        assert_eq!(topo.source_creation_time_for_test(&active), Some(t0));
        assert_eq!(topo.source_creation_time_for_test(&idle), None);

        // Exactly the TTL after its last report it has gone idle and goes too.
        report(
            &mut topo,
            &contract_source_n(4),
            last_report + ATTRIBUTION_SOURCE_TTL,
        );
        assert_eq!(topo.source_creation_time_for_test(&active), None);
    }

    /// At the cap, the victim is the source that has been silent longest, not
    /// the one that was created first.
    #[test_log::test]
    fn cap_eviction_spares_an_old_but_active_source() {
        let mut topo = TopologyManager::new(test_limits());
        let base = Instant::now();
        let at = |ms: usize| base + Duration::from_millis(ms as u64);
        let mut report = |i: usize, at: Instant| {
            topo.report_resource_usage(
                &contract_source_n(i as u32),
                ResourceType::StateBytesWritten,
                1.0,
                at,
            );
        };

        for i in 0..MAX_ATTRIBUTION_SOURCES {
            report(i, at(i));
        }
        // The first source is the oldest, but it is still reporting.
        report(0, at(MAX_ATTRIBUTION_SOURCES));
        report(MAX_ATTRIBUTION_SOURCES, at(MAX_ATTRIBUTION_SOURCES + 1));

        assert_eq!(topo.source_creation_times.len(), MAX_ATTRIBUTION_SOURCES);
        assert_eq!(
            topo.source_creation_time_for_test(&contract_source_n(0)),
            Some(base)
        );
        assert_eq!(
            topo.source_creation_time_for_test(&contract_source_n(1)),
            None
        );
    }

    /// Regression test for the contract-hardening review (PR #4260):
    /// reporting `AttributionSource::Contract` MUST NOT inflate the
    /// topology's perceived bandwidth usage. Pre-fix, `extrapolated_usage`
    /// iterated every entry in `source_creation_times` (now including
    /// Contract sources) and synthesized a non-zero rate via the
    /// network-wide P50 estimator for any source within the 5-min
    /// ramp-up window, regardless of whether that source had ever
    /// produced a bandwidth sample. The skeptical-reviewer flagged
    /// this as a production-risk regression: every state UPDATE on a
    /// popular contract would have looked like a fresh bandwidth-emitting
    /// source, driving `adjust_topology` into bandwidth-overload mode
    /// and removing connections unnecessarily.
    #[test_log::test]
    fn contract_source_does_not_pollute_bandwidth_extrapolation() {
        use freenet_stdlib::prelude::ContractInstanceId;
        let limits = Limits {
            max_upstream_bandwidth: Rate::new_per_second(1000.0),
            max_downstream_bandwidth: Rate::new_per_second(1000.0),
            max_connections: 200,
            min_connections: 5,
        };
        let mut topo = TopologyManager::new(limits);
        let now = Instant::now();

        // Baseline: with no sources reported, extrapolated bandwidth is zero.
        let baseline = topo.extrapolated_usage(&ResourceType::InboundBandwidthBytes, now);
        assert_eq!(baseline.total.per_second(), 0.0);

        // Report a contract source that has produced zero bandwidth.
        let contract_id = ContractInstanceId::new([7u8; 32]);
        topo.report_resource_usage(
            &AttributionSource::Contract(contract_id),
            ResourceType::StateBytesWritten,
            42.0,
            now,
        );

        // The contract source is now in source_creation_times within the
        // ramp-up window. Pre-fix, the next bandwidth extrapolation would
        // have invented a P50 bandwidth rate for it. Post-fix, the
        // contributes_to filter skips Contract sources for bandwidth.
        let polluted = topo.extrapolated_usage(&ResourceType::InboundBandwidthBytes, now);
        assert_eq!(
            polluted.total.per_second(),
            0.0,
            "Contract source must NOT contribute to bandwidth extrapolation. \
             total_usage = {:?}",
            polluted.total
        );

        // Sanity: the contract source DOES show up in its own resource type.
        let contract_resource = topo.extrapolated_usage(&ResourceType::StateBytesWritten, now);
        assert!(
            contract_resource
                .per_source
                .contains_key(&AttributionSource::Contract(contract_id)),
            "Contract source must still contribute to its own resource types"
        );
    }

    #[test_log::test]
    fn test_remove_connections() {
        let mut resource_manager = setup_topology_manager(1000.0);
        // Need 6+ peers because the removal guard prevents dropping below min_connections (5).
        // With 6 peers: current_connections=6 > min_connections=5, so removal is allowed.
        let peers = generate_random_peers(6);
        // Total bw usage will be way higher than the limit of 1000
        let bw_usage_by_peer = vec![1000, 1100, 1200, 2000, 1600, 1300];
        // Usage from before the ramp-up until now, so that it is measured and current
        let report_time = Instant::now();
        report_resource_usage(
            &mut resource_manager,
            &peers,
            &bw_usage_by_peer,
            report_time,
        );
        let requests_per_peer = vec![20, 19, 18, 9, 9, 15];
        report_outbound_requests(&mut resource_manager, &peers, &requests_per_peer);
        let worst_ix = find_worst_peer(&peers, &bw_usage_by_peer, &requests_per_peer);
        assert_eq!(worst_ix, 3);
        let worst_peer = &peers[worst_ix];
        let mut neighbor_locations = BTreeMap::new();
        for peer in &peers {
            neighbor_locations.insert(peer.location().unwrap(), vec![]);
        }

        let adjustment = resource_manager.adjust_topology(
            &neighbor_locations,
            &neighbor_locations,
            &None,
            Instant::now(),
            peers.len(),
        );
        match adjustment {
            TopologyAdjustment::RemoveConnections(peers) => {
                assert_eq!(peers.len(), 1);
                assert_eq!(peers[0], *worst_peer);
            }
            TopologyAdjustment::AddConnections(_)
            | TopologyAdjustment::NoChange
            | TopologyAdjustment::SwapConnection { .. } => {
                panic!("Expected to remove a peer, adjustment was {adjustment:?}")
            }
        }
    }

    #[test_log::test]
    fn test_add_connections() {
        let mut resource_manager = setup_topology_manager(1000.0);
        // Generate 5 peers with locations specified in a vec!
        let peers: Vec<PeerKeyLocation> = generate_random_peers(5);

        // Total bw usage will be way lower than MINIMUM_DESIRED_RESOURCE_USAGE_PROPORTION, triggering
        // the TopologyManager to add a connection
        let bw_usage_by_peer = vec![10, 20, 30, 25, 30];
        // Usage from before the ramp-up until now, so that it is measured and current
        let report_time = Instant::now();
        report_resource_usage(
            &mut resource_manager,
            &peers,
            &bw_usage_by_peer,
            report_time,
        );
        let requests_per_peer = vec![20, 19, 18, 9, 9];
        report_outbound_requests(&mut resource_manager, &peers, &requests_per_peer);

        let mut neighbor_locations = BTreeMap::new();
        for peer in &peers {
            neighbor_locations.insert(peer.location().unwrap(), vec![]);
        }

        let adjustment = resource_manager.adjust_topology(
            &neighbor_locations,
            &neighbor_locations,
            &None,
            Instant::now(),
            peers.len(),
        );

        match adjustment {
            TopologyAdjustment::AddConnections(locations) => {
                assert_eq!(locations.len(), 1);
            }
            TopologyAdjustment::RemoveConnections(_)
            | TopologyAdjustment::NoChange
            | TopologyAdjustment::SwapConnection { .. } => {
                panic!("Expected to add a connection, adjustment was {adjustment:?}")
            }
        }
    }

    // Test with no adjustment because the usage is within acceptable bounds
    #[test_log::test]
    fn test_no_adjustment() {
        let mut resource_manager = setup_topology_manager(1000.0);
        let peers = generate_random_peers(5);
        // Total bw usage 750/1000 = 75%, within the 50-90% "no change" band
        let bw_usage_by_peer = vec![150, 200, 100, 100, 200];
        // Usage from before the ramp-up until now, so that it is measured and current
        let report_time = Instant::now();
        report_resource_usage(
            &mut resource_manager,
            &peers,
            &bw_usage_by_peer,
            report_time,
        );
        let requests_per_peer = vec![20, 19, 18, 9, 9];
        report_outbound_requests(&mut resource_manager, &peers, &requests_per_peer);

        let mut neighbor_locations = BTreeMap::new();
        for peer in &peers {
            neighbor_locations.insert(peer.location().unwrap(), vec![]);
        }

        let adjustment = resource_manager.adjust_topology(
            &neighbor_locations,
            &neighbor_locations,
            &None,
            report_time,
            peers.len(),
        );

        match adjustment {
            TopologyAdjustment::NoChange => {}
            TopologyAdjustment::AddConnections(_)
            | TopologyAdjustment::RemoveConnections(_)
            | TopologyAdjustment::SwapConnection { .. } => {
                panic!("Expected no adjustment, adjustment was {adjustment:?}")
            }
        }
    }

    // Test that connections are never removed when at or below min_connections,
    // even when resource usage is high. This prevents topology destabilization
    // in small networks where every connection is critical.
    #[test_log::test]
    fn test_no_removal_at_min_connections() {
        // Use min_connections = 5 to test the inner guard in the removal branch.
        let limits = Limits {
            max_upstream_bandwidth: Rate::new_per_second(100000.0),
            max_downstream_bandwidth: Rate::new_per_second(1000.0),
            max_connections: 200,
            min_connections: 5,
        };
        let mut resource_manager = TopologyManager::new(limits);
        let peers = generate_random_peers(5);
        // Very high bandwidth usage (way above the 90% threshold)
        let bw_usage_by_peer = vec![2000, 2000, 2000, 2000, 2000];
        let report_time = Instant::now();
        report_resource_usage(
            &mut resource_manager,
            &peers,
            &bw_usage_by_peer,
            report_time,
        );
        let requests_per_peer = vec![5, 5, 5, 5, 5];
        report_outbound_requests(&mut resource_manager, &peers, &requests_per_peer);

        let mut neighbor_locations = BTreeMap::new();
        for peer in &peers {
            neighbor_locations.insert(peer.location().unwrap(), vec![]);
        }

        // At min_connections (5) with 5 connections:
        // - current(5) >= min(5), enters resource evaluation
        // - High usage triggers removal branch
        // - Inner guard: current(5) <= min(5) → NoChange (not removal)
        let adjustment = resource_manager.adjust_topology(
            &neighbor_locations,
            &neighbor_locations,
            &None,
            Instant::now(),
            5, // exactly at min_connections
        );
        assert!(
            !matches!(adjustment, TopologyAdjustment::RemoveConnections(_)),
            "Should not remove connections when at min_connections, got {adjustment:?}"
        );

        // Below min_connections should add, not remove
        let adjustment = resource_manager.adjust_topology(
            &neighbor_locations,
            &neighbor_locations,
            &None,
            Instant::now(),
            3, // below min_connections
        );
        match adjustment {
            TopologyAdjustment::AddConnections(_) => {}
            TopologyAdjustment::RemoveConnections(_)
            | TopologyAdjustment::NoChange
            | TopologyAdjustment::SwapConnection { .. } => {
                panic!("Expected AddConnections when below min, got {adjustment:?}")
            }
        }

        // With 6 connections and min=5: passes threshold, enters resource eval.
        // Since current(6) > min(5), the inner guard allows removal.
        let adjustment = resource_manager.adjust_topology(
            &neighbor_locations,
            &neighbor_locations,
            &None,
            Instant::now(),
            6, // above min_connections
        );
        assert!(
            matches!(adjustment, TopologyAdjustment::RemoveConnections(_)),
            "Should allow removal when above min_connections, got {adjustment:?}"
        );
    }

    // Test with no peers: bootstrap should target own location
    #[test_log::test]
    fn test_no_peers() {
        let mut resource_manager = setup_topology_manager(1000.0);
        let neighbor_locations = BTreeMap::new();
        let my_location = Location::new(0.5);

        let adjustment = resource_manager.adjust_topology(
            &neighbor_locations,
            &neighbor_locations,
            &Some(my_location),
            Instant::now(),
            0,
        );

        match adjustment {
            TopologyAdjustment::AddConnections(v) => {
                // Zero connections: bootstrap returns single target at own location
                assert_eq!(v.len(), 1);
                assert_eq!(
                    v[0], my_location,
                    "First bootstrap target should be own location"
                );
            }
            TopologyAdjustment::RemoveConnections(_)
            | TopologyAdjustment::NoChange
            | TopologyAdjustment::SwapConnection { .. } => {
                panic!("Expected AddConnections, but was: {adjustment:?}")
            }
        }
    }

    // Test that resource-based addition uses gap-based targets biased toward own location.
    #[test_log::test]
    fn test_resource_based_add_uses_gap_targets() {
        let _guard = crate::config::GlobalRng::seed_guard(0xBEEF_CAFE);
        let mut resource_manager = setup_topology_manager(1000.0);
        let peers: Vec<PeerKeyLocation> = generate_random_peers(6);
        // Low bandwidth to trigger "add connections" path
        let bw_usage_by_peer = vec![5, 5, 5, 5, 5, 5];
        let report_time = Instant::now();
        report_resource_usage(
            &mut resource_manager,
            &peers,
            &bw_usage_by_peer,
            report_time,
        );
        let mut neighbor_locations = BTreeMap::new();
        for peer in &peers {
            neighbor_locations.insert(peer.location().unwrap(), vec![]);
        }

        let my_location = peers[0].location().unwrap();
        let mut close_count = 0;
        let trials = 20;
        for _ in 0..trials {
            let adjustment = resource_manager.adjust_topology(
                &neighbor_locations,
                &neighbor_locations,
                &Some(my_location),
                Instant::now(),
                peers.len(),
            );

            match adjustment {
                TopologyAdjustment::AddConnections(locations) => {
                    assert_eq!(locations.len(), 1);
                    let dist_to_me = my_location.distance(locations[0]).as_f64();
                    if dist_to_me < 0.3 {
                        close_count += 1;
                    }
                }
                TopologyAdjustment::RemoveConnections(_)
                | TopologyAdjustment::NoChange
                | TopologyAdjustment::SwapConnection { .. } => {
                    panic!("Expected AddConnections, got {adjustment:?}")
                }
            }
        }
        // Kleinberg 1/d should produce mostly close targets
        assert!(
            close_count > trials / 2,
            "Expected most targets near my_location, got {close_count}/{trials} close"
        );
    }

    fn setup_topology_manager(max_downstream_rate: f64) -> TopologyManager {
        let limits = Limits {
            // This won't be used
            max_upstream_bandwidth: Rate::new_per_second(100000.0),
            max_downstream_bandwidth: Rate::new_per_second(max_downstream_rate),
            max_connections: 200,
            min_connections: 5,
        };
        TopologyManager::new(limits)
    }

    fn generate_random_peers(num_peers: usize) -> Vec<PeerKeyLocation> {
        let mut peers: Vec<PeerKeyLocation> =
            (0..num_peers).map(|_| PeerKeyLocation::random()).collect();
        // Sort by location so tests can make index-based assumptions about location ordering
        peers.sort_by(|a, b| {
            a.location()
                .unwrap()
                .partial_cmp(&b.location().unwrap())
                .unwrap()
        });
        peers
    }

    fn report_resource_usage(
        resource_manager: &mut TopologyManager,
        peers: &[PeerKeyLocation],
        bw_usage_by_peer: &[usize],
        up_to_time: Instant,
    ) {
        for (i, peer) in peers.iter().enumerate() {
            // Report usage for the last 10 minutes, which is 2X longer than the ramp-up time
            for seconds in 1..600 {
                let report_time = up_to_time - Duration::from_secs(600 - seconds);
                tracing::trace!(
                    "Reporting {} bytes of inbound bandwidth for peer {:?} at {:?}",
                    bw_usage_by_peer[i],
                    peer,
                    report_time
                );
                resource_manager.report_resource_usage(
                    &AttributionSource::Peer(peer.clone()),
                    ResourceType::InboundBandwidthBytes,
                    bw_usage_by_peer[i] as f64,
                    report_time,
                );
            }
        }
    }

    fn report_outbound_requests(
        resource_manager: &mut TopologyManager,
        peers: &[PeerKeyLocation],
        requests_per_peer: &[usize],
    ) {
        for (i, requests) in requests_per_peer.iter().enumerate() {
            for _ in 0..*requests {
                // For simplicity we'll just assume that the target location of the request is the
                // neighboring peer's own location
                resource_manager
                    .report_outbound_request(peers[i].clone(), peers[i].location().unwrap());
            }
        }
    }

    fn find_worst_peer(
        peers: &[PeerKeyLocation],
        bw_usage_by_peer: &[usize],
        requests_per_peer: &[usize],
    ) -> usize {
        let mut values = vec![];
        for ix in 0..peers.len() {
            let peer = peers[ix].clone();
            let value = requests_per_peer[ix] as f64 / bw_usage_by_peer[ix] as f64;
            values.push(value);
            debug!(
                "Peer {:?} has value {}/{} = {}",
                peer, requests_per_peer[ix], bw_usage_by_peer[ix], value
            );
        }
        let mut worst_ix = 0;
        for (ix, value) in values.iter().enumerate() {
            if *value < values[worst_ix] {
                worst_ix = ix;
            }
        }
        worst_ix
    }

    #[test]
    fn test_update_limits() {
        let limits = Limits {
            max_upstream_bandwidth: Rate::new_per_second(1000.0),
            max_downstream_bandwidth: Rate::new_per_second(1000.0),
            max_connections: 200,
            min_connections: 5,
        };
        let mut topology_manager = TopologyManager::new(limits);

        let new_limits = Limits {
            max_upstream_bandwidth: Rate::new_per_second(2000.0),
            max_downstream_bandwidth: Rate::new_per_second(2000.0),
            max_connections: 200,
            min_connections: 5,
        };
        topology_manager.update_limits(new_limits);

        assert_eq!(
            topology_manager.limits.max_upstream_bandwidth,
            Rate::new_per_second(2000.0)
        );
        assert_eq!(
            topology_manager.limits.max_downstream_bandwidth,
            Rate::new_per_second(2000.0)
        );
    }

    // Test that below DENSITY_SELECTION_THRESHOLD, bootstrap targets are evenly spaced.
    #[test_log::test]
    fn test_below_threshold_uses_bootstrap_targets() {
        let limits = Limits {
            max_upstream_bandwidth: Rate::new_per_second(1000.0),
            max_downstream_bandwidth: Rate::new_per_second(1000.0),
            max_connections: 200,
            min_connections: 25,
        };
        let mut topology_manager = TopologyManager::new(limits);

        let mut neighbor_locations = BTreeMap::new();
        let peer = PeerKeyLocation::random();
        neighbor_locations.insert(peer.location().unwrap(), vec![]);

        let my_location = Location::new(0.5);
        let adjustment = topology_manager.adjust_topology(
            &neighbor_locations,
            &neighbor_locations,
            &Some(my_location),
            Instant::now(),
            1,
        );

        match adjustment {
            TopologyAdjustment::AddConnections(locations) => {
                // Should request 24 more connections to reach min of 25
                assert_eq!(locations.len(), 24);

                // First target should be own location
                assert_eq!(locations[0], my_location);

                // All locations must be distinct
                let as_set: std::collections::BTreeSet<Location> =
                    locations.iter().copied().collect();
                assert_eq!(
                    as_set.len(),
                    locations.len(),
                    "All bootstrap targets must be distinct"
                );
            }
            TopologyAdjustment::RemoveConnections(_)
            | TopologyAdjustment::NoChange
            | TopologyAdjustment::SwapConnection { .. } => {
                panic!("Expected AddConnections, got {adjustment:?}")
            }
        }
    }

    // Test that at/above DENSITY_SELECTION_THRESHOLD, Kleinberg targets are used.
    #[test_log::test]
    fn test_above_threshold_uses_kleinberg_targets() {
        let _guard = crate::config::GlobalRng::seed_guard(0xBEEF_CAFE);
        let limits = Limits {
            max_upstream_bandwidth: Rate::new_per_second(1000.0),
            max_downstream_bandwidth: Rate::new_per_second(1000.0),
            max_connections: 200,
            min_connections: 25,
        };
        let mut topology_manager = TopologyManager::new(limits);

        let mut neighbor_locations = BTreeMap::new();
        for _ in 0..5 {
            let peer = PeerKeyLocation::random();
            neighbor_locations.insert(peer.location().unwrap(), vec![]);
        }

        let my_location = Location::new(0.5);
        let adjustment = topology_manager.adjust_topology(
            &neighbor_locations,
            &neighbor_locations,
            &Some(my_location),
            Instant::now(),
            5, // at DENSITY_SELECTION_THRESHOLD
        );

        match adjustment {
            TopologyAdjustment::AddConnections(locations) => {
                // Should request 20 more connections to reach min of 25
                assert_eq!(locations.len(), 20);

                // Kleinberg 1/d bias: majority should be short-distance
                let short_count = locations
                    .iter()
                    .filter(|loc| my_location.distance(**loc).as_f64() < 0.1)
                    .count();
                assert!(
                    short_count > locations.len() / 3,
                    "Expected short-distance bias, got {short_count}/{} close",
                    locations.len()
                );
            }
            TopologyAdjustment::RemoveConnections(_)
            | TopologyAdjustment::NoChange
            | TopologyAdjustment::SwapConnection { .. } => {
                panic!("Expected AddConnections, got {adjustment:?}")
            }
        }
    }

    // Test that needing 1 more connection below threshold produces a bootstrap target.
    #[test_log::test]
    fn test_single_bootstrap_target() {
        let limits = Limits {
            max_upstream_bandwidth: Rate::new_per_second(1000.0),
            max_downstream_bandwidth: Rate::new_per_second(1000.0),
            max_connections: 200,
            min_connections: 5,
        };
        let mut topology_manager = TopologyManager::new(limits);

        let mut neighbor_locations = BTreeMap::new();
        for _ in 0..4 {
            let peer = PeerKeyLocation::random();
            neighbor_locations.insert(peer.location().unwrap(), vec![]);
        }

        let my_location = Location::new(0.25);
        let adjustment = topology_manager.adjust_topology(
            &neighbor_locations,
            &neighbor_locations,
            &Some(my_location),
            Instant::now(),
            4,
        );

        match adjustment {
            TopologyAdjustment::AddConnections(locations) => {
                // 4 connections, need 1 more: bootstrap returns own location
                assert_eq!(locations.len(), 1);
                assert_eq!(locations[0], my_location);
            }
            TopologyAdjustment::RemoveConnections(_)
            | TopologyAdjustment::NoChange
            | TopologyAdjustment::SwapConnection { .. } => {
                panic!("Expected AddConnections, got {adjustment:?}")
            }
        }
    }

    // Test that bootstrap targets wrap correctly near the ring boundary (1.0 wraps to 0.0).
    #[test_log::test]
    fn test_bootstrap_targets_wrap_near_boundary() {
        let limits = Limits {
            max_upstream_bandwidth: Rate::new_per_second(1000.0),
            max_downstream_bandwidth: Rate::new_per_second(1000.0),
            max_connections: 200,
            min_connections: 5,
        };
        let mut topology_manager = TopologyManager::new(limits);

        let mut neighbor_locations = BTreeMap::new();
        let peer = PeerKeyLocation::random();
        neighbor_locations.insert(peer.location().unwrap(), vec![]);

        let my_location = Location::new(0.9);
        let adjustment = topology_manager.adjust_topology(
            &neighbor_locations,
            &neighbor_locations,
            &Some(my_location),
            Instant::now(),
            1,
        );

        match adjustment {
            TopologyAdjustment::AddConnections(locations) => {
                // All locations must be valid (in [0, 1)) and distinct
                for loc in &locations {
                    let v = loc.as_f64();
                    assert!(
                        (0.0..1.0).contains(&v),
                        "Location {v} outside valid ring range [0, 1)"
                    );
                }
                let as_set: std::collections::BTreeSet<Location> =
                    locations.iter().copied().collect();
                assert_eq!(
                    as_set.len(),
                    locations.len(),
                    "All bootstrap targets must be distinct even when wrapping"
                );
            }
            TopologyAdjustment::RemoveConnections(_)
            | TopologyAdjustment::NoChange
            | TopologyAdjustment::SwapConnection { .. } => {
                panic!("Expected AddConnections, got {adjustment:?}")
            }
        }
    }

    // Test that when no location is known, we fall back to random locations
    #[test_log::test]
    fn test_no_location_falls_back_to_random() {
        let limits = Limits {
            max_upstream_bandwidth: Rate::new_per_second(1000.0),
            max_downstream_bandwidth: Rate::new_per_second(1000.0),
            max_connections: 200,
            min_connections: 25,
        };
        let mut topology_manager = TopologyManager::new(limits);

        let mut neighbor_locations = BTreeMap::new();
        let peer = PeerKeyLocation::random();
        neighbor_locations.insert(peer.location().unwrap(), vec![]);

        let adjustment = topology_manager.adjust_topology(
            &neighbor_locations,
            &neighbor_locations,
            &None,
            Instant::now(),
            1,
        );

        match adjustment {
            TopologyAdjustment::AddConnections(locations) => {
                assert_eq!(locations.len(), 24);

                // Random locations should produce diverse values
                let unique_locations: std::collections::HashSet<_> = locations.iter().collect();
                assert!(
                    unique_locations.len() > 1,
                    "Random fallback should produce diverse locations, got {} unique out of {}",
                    unique_locations.len(),
                    locations.len()
                );
            }
            TopologyAdjustment::RemoveConnections(_)
            | TopologyAdjustment::NoChange
            | TopologyAdjustment::SwapConnection { .. } => {
                panic!("Expected AddConnections, got {adjustment:?}")
            }
        }
    }

    #[test]
    fn test_bootstrap_zero_connections_with_location() {
        let my_loc = Location::new(0.4);
        let locations = bootstrap_target_locations(&Some(my_loc), 0, 5);
        assert_eq!(
            locations.len(),
            1,
            "Zero connections should produce exactly one target"
        );
        assert_eq!(locations[0], my_loc, "Should target own location");
    }

    #[test]
    fn test_bootstrap_zero_connections_without_location() {
        let locations = bootstrap_target_locations(&None, 0, 5);
        assert_eq!(
            locations.len(),
            1,
            "Zero connections should produce exactly one target"
        );
    }

    #[test]
    fn test_bootstrap_few_connections_with_location() {
        let my_loc = Location::new(0.2);
        let needed = 4;
        let locations = bootstrap_target_locations(&Some(my_loc), 1, needed);
        assert_eq!(locations.len(), needed);

        // First target should be own location
        assert_eq!(locations[0], my_loc);

        // All targets should be distinct
        let unique: std::collections::HashSet<_> = locations.iter().collect();
        assert_eq!(
            unique.len(),
            needed,
            "All bootstrap targets should be distinct"
        );

        // Targets should be evenly spaced (offsets 0/4, 1/4, 2/4, 3/4)
        for (i, loc) in locations.iter().enumerate().skip(1) {
            let expected_offset = i as f64 / needed as f64;
            let expected = Location::new_rounded(my_loc.as_f64() + expected_offset);
            assert_eq!(*loc, expected, "Target {i} should be evenly spaced");
        }
    }

    #[test]
    fn test_bootstrap_few_connections_without_location() {
        let needed = 3;
        let locations = bootstrap_target_locations(&None, 2, needed);
        assert_eq!(locations.len(), needed);

        // All should be random but valid locations
        let unique: std::collections::HashSet<_> = locations.iter().collect();
        assert!(
            unique.len() > 1,
            "Random locations should generally be distinct"
        );
    }

    /// Test that topology swaps trigger when connections are clustered
    /// (large gap deviation) and don't trigger when well-distributed.
    #[test_log::test]
    fn test_topology_swap_triggers_on_clustered_connections() {
        let _guard = crate::config::GlobalRng::seed_guard(0xABCD_1234);
        let limits = Limits {
            max_upstream_bandwidth: Rate::new_per_second(100000.0),
            max_downstream_bandwidth: Rate::new_per_second(100000.0),
            max_connections: 200,
            min_connections: 10,
        };
        let mut tm = TopologyManager::new(limits);

        // Create 10 peers all clustered at very similar short distances from us.
        // This creates a huge gap in the long-distance part of log-space,
        // which should trigger swaps.
        let my_location = Location::new(0.5);
        let mut neighbor_locations: BTreeMap<Location, Vec<Connection>> = BTreeMap::new();
        for i in 0..10 {
            // All within distance 0.02 of us — heavily clustered
            let offset = 0.01 + (i as f64 * 0.001);
            let loc = Location::new(my_location.as_f64() + offset);
            let peer = PeerKeyLocation::random();
            tm.outbound_request_counter.record_request(peer.clone());
            neighbor_locations
                .entry(loc)
                .or_default()
                .push(Connection::new(peer));
        }

        // Test maybe_swap_connection directly (bypasses resource meter).
        // Swaps are allowed at min_connections because the caller (connection_maintenance)
        // defers the drop until the replacement connects, preventing undershoot.
        let mut swap_count = 0;
        let trials = 100;
        for _ in 0..trials {
            let adjustment = tm.maybe_swap_connection(&Some(my_location), &neighbor_locations, 10);
            if matches!(adjustment, TopologyAdjustment::SwapConnection { .. }) {
                swap_count += 1;
            }
        }
        assert!(
            swap_count > 0,
            "Expected at least one swap with clustered connections, got 0/{trials}"
        );
        // With max 10% probability per tick and a large gap, expect roughly 5-15 swaps
        assert!(
            swap_count < trials / 2,
            "Too many swaps ({swap_count}/{trials}) — probability should be capped"
        );
    }

    /// Test that topology swaps don't trigger when connections are well-distributed.
    #[test_log::test]
    fn test_topology_swap_no_trigger_when_well_distributed() {
        let _guard = crate::config::GlobalRng::seed_guard(0x600D_7090);
        let limits = Limits {
            max_upstream_bandwidth: Rate::new_per_second(100000.0),
            max_downstream_bandwidth: Rate::new_per_second(100000.0),
            max_connections: 200,
            min_connections: 10,
        };
        let mut tm = TopologyManager::new(limits);

        // Create 10 peers evenly distributed in log-distance space on BOTH sides.
        let my_location = Location::new(0.5);
        let d_at = |u: f64| 0.001_f64 * (0.5_f64 / 0.001).powf(u); // D_MIN_TARGET * (D_MAX/D_MIN_TARGET)^u
        let mut neighbor_locations: BTreeMap<Location, Vec<Connection>> = BTreeMap::new();
        for i in 0..10 {
            let u = (i as f64 + 0.5) / 5.0; // 5 evenly spaced per side
            let dist = d_at(u.min(0.999)); // clamp for safety
            // Alternate CW and CCW
            let sign = if i % 2 == 0 { 1.0 } else { -1.0 };
            let loc = Location::new_rounded(my_location.as_f64() + sign * dist);
            let peer = PeerKeyLocation::random();
            tm.outbound_request_counter.record_request(peer.clone());
            neighbor_locations
                .entry(loc)
                .or_default()
                .push(Connection::new(peer));
        }

        // Test maybe_swap_connection directly — with well-distributed connections,
        // largest gap ≈ expected gap, so swap probability should be near zero.
        let mut swap_count = 0;
        let trials = 100;
        for _ in 0..trials {
            let adjustment = tm.maybe_swap_connection(&Some(my_location), &neighbor_locations, 10);
            if matches!(adjustment, TopologyAdjustment::SwapConnection { .. }) {
                swap_count += 1;
            }
        }
        assert!(
            swap_count <= 3,
            "Well-distributed topology should rarely trigger swaps, got {swap_count}/{trials}"
        );
    }

    /// Test that the swap selects the lowest-composite-score peer for removal.
    /// A peer with zero routing and low topology value should be dropped,
    /// NOT a topology-critical peer even if it also has low routing.
    #[test_log::test]
    fn test_topology_swap_removes_least_valuable_composite() {
        let _guard = crate::config::GlobalRng::seed_guard(0x1EA5_70FE);
        let limits = Limits {
            max_upstream_bandwidth: Rate::new_per_second(100000.0),
            max_downstream_bandwidth: Rate::new_per_second(100000.0),
            max_connections: 200,
            min_connections: 5,
        };
        let mut tm = TopologyManager::new(limits);

        let my_location = Location::new(0.5);
        let mut neighbor_locations: BTreeMap<Location, Vec<Connection>> = BTreeMap::new();

        // Create 6 clustered peers. Give most of them high request counts
        // but one peer gets zero requests.
        let mut least_routed_peer = None;
        for i in 0..6 {
            let loc = Location::new(my_location.as_f64() + 0.01 + (i as f64 * 0.001));
            let peer = PeerKeyLocation::random();
            if i == 3 {
                // This peer gets no requests — should be the drop candidate
                // (clustered peers all have similar topology value, so routing
                // value breaks the tie)
                least_routed_peer = Some(peer.clone());
            } else {
                // Give other peers many requests
                for _ in 0..50 {
                    tm.outbound_request_counter.record_request(peer.clone());
                }
            }
            neighbor_locations
                .entry(loc)
                .or_default()
                .push(Connection::new(peer));
        }

        // Test maybe_swap_connection directly.
        let expected_drop = least_routed_peer.unwrap();
        let mut found_swap = false;
        for _ in 0..200 {
            let adjustment = tm.maybe_swap_connection(&Some(my_location), &neighbor_locations, 6);
            if let TopologyAdjustment::SwapConnection { remove, .. } = adjustment {
                assert_eq!(
                    remove, expected_drop,
                    "Should drop the peer with lowest composite score"
                );
                found_swap = true;
                break;
            }
        }
        assert!(found_swap, "Should have triggered a swap within 200 trials");
    }

    /// Verify swaps fire at exactly min_connections (boundary condition).
    /// The `<=` guard was changed to `<` because the caller defers the drop
    /// until the replacement connects, so the node never undershoots.
    #[test_log::test]
    fn test_topology_swap_works_at_exactly_min_connections() {
        let _guard = crate::config::GlobalRng::seed_guard(0xDEAD_BEEF);
        let limits = Limits {
            max_upstream_bandwidth: Rate::new_per_second(100000.0),
            max_downstream_bandwidth: Rate::new_per_second(100000.0),
            max_connections: 200,
            min_connections: 10,
        };
        let mut tm = TopologyManager::new(limits);

        let my_location = Location::new(0.5);
        let mut neighbor_locations: BTreeMap<Location, Vec<Connection>> = BTreeMap::new();
        for i in 0..10 {
            let offset = 0.01 + (i as f64 * 0.001);
            let loc = Location::new(my_location.as_f64() + offset);
            let peer = PeerKeyLocation::random();
            tm.outbound_request_counter.record_request(peer.clone());
            neighbor_locations
                .entry(loc)
                .or_default()
                .push(Connection::new(peer));
        }

        // At exactly min_connections (10 == 10), swaps should still fire.
        let mut swap_count = 0;
        let trials = 100;
        for _ in 0..trials {
            let adjustment = tm.maybe_swap_connection(&Some(my_location), &neighbor_locations, 10);
            if matches!(adjustment, TopologyAdjustment::SwapConnection { .. }) {
                swap_count += 1;
            }
        }
        assert!(
            swap_count > 0,
            "Swaps must work at exactly min_connections (got 0/{trials})"
        );

        // Below min_connections, swaps should NOT fire.
        let mut swap_below = 0;
        for _ in 0..trials {
            let adjustment = tm.maybe_swap_connection(&Some(my_location), &neighbor_locations, 9);
            if matches!(adjustment, TopologyAdjustment::SwapConnection { .. }) {
                swap_below += 1;
            }
        }
        assert_eq!(
            swap_below, 0,
            "Swaps must not fire below min_connections (got {swap_below}/{trials})"
        );
    }

    /// Test that topology-critical connections are protected from pruning.
    ///
    /// Scenario: 6 peers, 5 clustered at similar short distances and 1 isolated
    /// at a unique long distance. The isolated peer has zero routing value but
    /// high topology value (its removal would create a huge gap). The pruning
    /// logic should NOT select it for removal.
    #[test_log::test]
    fn test_topology_protection_prevents_pruning_critical_connection() {
        let _guard = crate::config::GlobalRng::seed_guard(0x7090_CAFE);
        let mut resource_manager = setup_topology_manager(1000.0);
        let my_location = Location::new(0.5);

        // 5 clustered peers at short distances on CW side,
        // plus 3 CCW peers for directional balance
        let mut peers = Vec::new();
        let mut neighbor_locations: BTreeMap<Location, Vec<Connection>> = BTreeMap::new();
        for i in 0..5 {
            let loc = Location::new(my_location.as_f64() + 0.01 + (i as f64 * 0.002));
            let peer = PeerKeyLocation::random();
            neighbor_locations
                .entry(loc)
                .or_default()
                .push(Connection::new(peer.clone()));
            peers.push(peer);
        }

        // 1 isolated peer at a long distance CW — this fills a critical gap
        let isolated_loc = Location::new(my_location.as_f64() + 0.4);
        let isolated_peer = PeerKeyLocation::random();
        neighbor_locations
            .entry(isolated_loc)
            .or_default()
            .push(Connection::new(isolated_peer.clone()));
        peers.push(isolated_peer.clone());

        // 3 CCW peers for directional balance (so the test focuses on CW critical peer)
        for i in 0..3 {
            let loc = Location::new_rounded(my_location.as_f64() - 0.05 - (i as f64 * 0.1));
            let peer = PeerKeyLocation::random();
            neighbor_locations
                .entry(loc)
                .or_default()
                .push(Connection::new(peer.clone()));
            peers.push(peer);
        }

        // Give all peers high bandwidth usage
        let report_time = Instant::now();
        let bw_usage = vec![2000, 2000, 2000, 2000, 2000, 2000, 2000, 2000, 2000];
        report_resource_usage(&mut resource_manager, &peers, &bw_usage, report_time);

        // Give the clustered peers moderate routing; give isolated peer ZERO routing.
        // Without topology protection, the isolated peer would be pruned (worst
        // value-per-bandwidth). With protection, it should be kept.
        // CCW peers get moderate routing too.
        let requests = vec![10, 10, 10, 10, 10, 0, 10, 10, 10];
        report_outbound_requests(&mut resource_manager, &peers, &requests);

        let adjustment = resource_manager.adjust_topology(
            &neighbor_locations,
            &neighbor_locations,
            &Some(my_location),
            Instant::now(),
            peers.len(),
        );

        match &adjustment {
            TopologyAdjustment::RemoveConnections(removed) => {
                assert_eq!(removed.len(), 1);
                // The removed peer should NOT be the isolated one
                assert_ne!(
                    removed[0], isolated_peer,
                    "Should not prune topology-critical peer (isolated at long distance)"
                );
            }
            other @ TopologyAdjustment::AddConnections(_)
            | other @ TopologyAdjustment::SwapConnection { .. }
            | other @ TopologyAdjustment::NoChange => {
                panic!("Expected RemoveConnections under resource pressure, got {other:?}");
            }
        }
    }

    // --- Direct unit tests for topology_value and composite_score ---

    #[test]
    fn test_topology_value_few_connections_returns_default() {
        // With fewer than 3 connections, topology_value returns 1.0 (average)
        assert_eq!(topology_value(0.1, &[0.1, 0.2], 1), Some(1.0));
        assert_eq!(topology_value(0.1, &[0.1], 1), Some(1.0));
        assert_eq!(topology_value(0.1, &[], 1), Some(1.0));
    }

    #[test]
    fn test_topology_value_collocated_peers_returns_zero() {
        // When multiple peers share a location, removing one doesn't change
        // topology — topology_value should be 0.0.
        let distances = [0.01, 0.05, 0.1, 0.2];
        assert_eq!(topology_value(0.01, &distances, 2), Some(0.0));
        assert_eq!(topology_value(0.1, &distances, 3), Some(0.0));
    }

    #[test]
    fn test_topology_value_critical_peer_returns_none() {
        // Tests use signed distances: positive = CW, negative = CCW.
        // With directional analysis, removal_gap only looks at the peer's own side.
        let d_at = |u: f64| 0.001_f64 * 500.0_f64.powf(u);

        // 4 points split across sides: 2 CW + 2 CCW, well-spaced.
        // Removing any one shouldn't be critical (its side still has 1 peer).
        let distances = [d_at(0.2), d_at(0.8), -d_at(0.2), -d_at(0.8)];
        assert!(topology_value(d_at(0.2), &distances, 1).is_some());

        // 4 points: 3 clustered CW + 1 isolated CW at far end.
        // The isolated peer is the sole coverage of the far CW range.
        // On its CW side: 4 points, removing the isolated one creates
        // a gap from 0.03 to 1.0 = 0.97 in log-space.
        // Per-side k_per_side = 4/2 = 2, expected = 2/3 = 0.667,
        // value = 0.97/0.667 = 1.45. Not critical with 4 total.
        // With 6 total (3 CW + 3 CCW), k_per_side = 3, expected = 2/4 = 0.5,
        // value = 0.97/0.5 = 1.94. Still not quite > 2.0.
        // With 8 total (4 CW + 4 CCW), k_per_side = 4, expected = 2/5 = 0.4,
        // value = 0.97/0.4 = 2.425 > 2.0 — critical!
        let distances2 = [
            d_at(0.01),
            d_at(0.02),
            d_at(0.03),
            d_at(0.95),
            -d_at(0.1),
            -d_at(0.3),
            -d_at(0.6),
            -d_at(0.9),
        ];
        assert!(topology_value(d_at(0.95), &distances2, 1).is_none());
    }

    #[test]
    fn test_composite_score_returns_none_for_critical() {
        let d_at = |u: f64| 0.001_f64 * 500.0_f64.powf(u);
        // Same setup as topology_value critical test above
        let distances = [
            d_at(0.01),
            d_at(0.02),
            d_at(0.03),
            d_at(0.95),
            -d_at(0.1),
            -d_at(0.3),
            -d_at(0.6),
            -d_at(0.9),
        ];

        // Critical peer → None regardless of routing value
        assert!(composite_score(1.0, d_at(0.95), &distances, 1).is_none());
        assert!(composite_score(0.0, d_at(0.95), &distances, 1).is_none());
    }

    #[test]
    fn test_composite_score_balances_routing_and_topology() {
        let d_at = |u: f64| 0.001_f64 * 500.0_f64.powf(u);

        // 4 evenly-spaced points in log-space
        let distances = [d_at(0.2), d_at(0.4), d_at(0.6), d_at(0.8)];

        // High routing, average topology
        let score_high_routing = composite_score(1.0, d_at(0.4), &distances, 1).unwrap();
        // Low routing, average topology
        let score_low_routing = composite_score(0.0, d_at(0.4), &distances, 1).unwrap();

        // Higher routing value → higher composite score (less likely to prune)
        assert!(
            score_high_routing > score_low_routing,
            "High routing ({score_high_routing}) should score higher than low ({score_low_routing})"
        );

        // Both components should contribute meaningfully (not just routing-dominated)
        let diff = score_high_routing - score_low_routing;
        assert!(
            diff <= 1.0 + f64::EPSILON,
            "Routing component should be at most 1.0, got diff={diff}"
        );
    }

    /// Test that the fallback removal picks the least topologically important
    /// peer rather than the most distant.
    #[test]
    fn test_fallback_peer_to_drop_uses_topology() {
        let my_loc = Location::new(0.5);

        // Create three peers:
        // - A distant peer that is the ONLY long-range connection (topology-critical)
        // - Two close peers that are redundant with each other
        let mut neighbor_locations = BTreeMap::new();

        // Two very close peers (redundant with each other)
        let close_loc_1 = Location::new(0.51);
        let close_loc_2 = Location::new(0.512);
        let close_peer_1 = PeerKeyLocation::random();
        let close_peer_2 = PeerKeyLocation::random();

        // One distant peer (unique long-range link)
        let far_loc = Location::new(0.9);
        let far_peer = PeerKeyLocation::random();

        neighbor_locations.insert(close_loc_1, vec![Connection::new(close_peer_1.clone())]);
        neighbor_locations.insert(close_loc_2, vec![Connection::new(close_peer_2.clone())]);
        neighbor_locations.insert(far_loc, vec![Connection::new(far_peer.clone())]);

        // Pure topology-fallback test, orthogonal to the lattice: pass
        // nn_active=false so it exercises the unfiltered least-important selection
        // (its pre-lattice semantics).
        let dropped = select_fallback_peer_to_drop(false, &neighbor_locations, &Some(my_loc), &[]);
        let dropped = dropped.expect("Should select a peer to drop");

        // The old logic would drop the most distant (far_peer).
        // The new logic should drop one of the close, redundant peers.
        assert_ne!(
            dropped, far_peer,
            "Should NOT drop the distant peer (topology-critical unique long-range link)"
        );
    }

    // ============ nearest-neighbor lattice retention (mechanism 4) ============

    /// `protected_nearest_neighbors` returns EXACTLY the per-side nearest edge
    /// (successor + predecessor), never the farther neighbors on either side.
    #[test_log::test]
    fn protected_nearest_neighbors_returns_per_side_nearest() {
        let _nn_guard = NnLatticeOverrideGuard;
        crate::ring::set_nn_lattice_enabled(true);
        let my_loc = Location::new(0.5);
        let succ_near = Location::new(0.52);
        let succ_far = Location::new(0.60);
        let pred_near = Location::new(0.48);
        let pred_far = Location::new(0.40);
        let mut nb = BTreeMap::new();
        for l in [succ_near, succ_far, pred_near, pred_far] {
            nb.insert(l, vec![Connection::new(PeerKeyLocation::random())]);
        }
        let protected = protected_nearest_neighbors(true, &Some(my_loc), &nb);
        assert_eq!(
            protected.len(),
            2,
            "exactly two edges (one per side) protected"
        );
        assert!(
            protected.contains(&succ_near) && protected.contains(&pred_near),
            "must protect the per-side NEAREST edges: {protected:?}"
        );
        assert!(
            !protected.contains(&succ_far) && !protected.contains(&pred_far),
            "must NOT protect the farther per-side neighbors: {protected:?}"
        );
    }

    /// Over-max last-resort SAFETY (rule-review Info): when EVERY remaining
    /// connection is a protected per-side nearest lattice edge, the fallback drop
    /// must still return a victim (the unfiltered `.or_else` branch) rather than
    /// None — otherwise a node could sit permanently over max. Degenerate
    /// tiny-config case, reachable in practice only via the test-only force-active
    /// override (production gates the lattice at `max_connections >= 25`, so being
    /// over max with <= 2 total connections cannot happen there), but it guards a
    /// real safety property. Without the `.or_else(|| pick_least_important(false))`
    /// fallback this returns None and the caller cannot shed down to max.
    #[test_log::test]
    fn fallback_drop_returns_victim_when_all_connections_are_protected() {
        let _nn_guard = NnLatticeOverrideGuard;
        crate::ring::set_nn_lattice_enabled(true);
        let my_loc = Location::new(0.5);
        // Exactly one connection per side, each the per-side nearest, so BOTH are
        // protected lattice edges and the protected-excluding filter yields nothing.
        let succ = Location::new(0.52);
        let pred = Location::new(0.48);
        let succ_peer = PeerKeyLocation::random();
        let pred_peer = PeerKeyLocation::random();
        let mut nb = BTreeMap::new();
        nb.insert(succ, vec![Connection::new(succ_peer.clone())]);
        nb.insert(pred, vec![Connection::new(pred_peer.clone())]);

        // Precondition: both edges are protected, so `pick_least_important(true)`
        // (exclude-protected) has no candidate and must fall through.
        let protected = protected_nearest_neighbors(true, &Some(my_loc), &nb);
        assert_eq!(protected.len(), 2, "both edges protected: {protected:?}");
        assert!(protected.contains(&succ) && protected.contains(&pred));

        // The safety fallback must still yield a victim (never None) so the node
        // does not stay permanently over max.
        let dropped = select_fallback_peer_to_drop(true, &nb, &Some(my_loc), &[])
            .expect("all-protected fallback must still return a victim, not None");
        assert!(
            dropped == succ_peer || dropped == pred_peer,
            "the fallback victim must be one of the (only) connections: {dropped:?}"
        );
    }

    /// The exemption is gated by the lattice flag: disabled → the activation gate
    /// (`nn_lattice_active_for`) is false → nothing protected (stock behavior).
    /// `_nn_guard` restores the thread to the production default on drop.
    #[test_log::test]
    fn protected_nearest_neighbors_empty_when_lattice_disabled() {
        let _nn_guard = NnLatticeOverrideGuard;
        crate::ring::set_nn_lattice_enabled(false);
        let my_loc = Location::new(0.5);
        let mut nb = BTreeMap::new();
        nb.insert(
            Location::new(0.52),
            vec![Connection::new(PeerKeyLocation::random())],
        );
        // Production-scale budget, so the gate tracks the flag: disabled → false.
        let nn_active = crate::ring::nn_lattice_active_for(200);
        assert!(protected_nearest_neighbors(nn_active, &Some(my_loc), &nb).is_empty());
    }

    /// The score-based fallback drop never selects a per-side nearest lattice
    /// edge, even in a setup where those edges are the least topologically
    /// important (redundant with a near-duplicate) and would otherwise be prime
    /// drop candidates. With the lattice OFF the exemption is empty and the
    /// fallback's result comes from the FULL candidate set (including the nearest
    /// edges) — this pair of checks shows the exemption is what spares them.
    #[test_log::test]
    fn score_fallback_never_drops_lattice_edge() {
        let _nn_guard = NnLatticeOverrideGuard;
        let my_loc = Location::new(0.5);
        // Nearest edge on each side is redundant (has a near-duplicate), so its
        // removal makes a tiny gap — a prime least-important drop candidate.
        let succ_near = Location::new(0.505);
        let succ_dup = Location::new(0.506);
        let pred_near = Location::new(0.495);
        let pred_dup = Location::new(0.494);
        let far = Location::new(0.9);
        let succ_near_peer = PeerKeyLocation::random();
        let pred_near_peer = PeerKeyLocation::random();
        let mut nb = BTreeMap::new();
        nb.insert(succ_near, vec![Connection::new(succ_near_peer.clone())]);
        nb.insert(succ_dup, vec![Connection::new(PeerKeyLocation::random())]);
        nb.insert(pred_near, vec![Connection::new(pred_near_peer.clone())]);
        nb.insert(pred_dup, vec![Connection::new(PeerKeyLocation::random())]);
        nb.insert(far, vec![Connection::new(PeerKeyLocation::random())]);

        // Exemption ON: the nearest edges are removed from the candidate set, so
        // the drop is one of the non-protected peers.
        crate::ring::set_nn_lattice_enabled(true);
        let protected = protected_nearest_neighbors(true, &Some(my_loc), &nb);
        assert!(
            protected.contains(&succ_near) && protected.contains(&pred_near),
            "the nearest per-side edges must be the protected set: {protected:?}"
        );
        let dropped = select_fallback_peer_to_drop(true, &nb, &Some(my_loc), &[])
            .expect("must select a droppable peer");
        assert_ne!(
            dropped, succ_near_peer,
            "must NOT drop the nearest successor (protected lattice edge)"
        );
        assert_ne!(
            dropped, pred_near_peer,
            "must NOT drop the nearest predecessor (protected lattice edge)"
        );

        // Exemption OFF: nothing is protected, so the full set (including the
        // nearest edges) is in play — proving the ON result was the exemption's
        // doing, not an unrelated property of the setup.
        crate::ring::set_nn_lattice_enabled(false);
        assert!(
            protected_nearest_neighbors(
                crate::ring::nn_lattice_active_for(200),
                &Some(my_loc),
                &nb
            )
            .is_empty(),
            "lattice OFF must protect nothing"
        );
        // `_nn_guard` restores the production default on drop (even on panic).
    }

    /// The score-based topology SWAP (`maybe_swap_connection`) never selects a
    /// per-side nearest lattice edge as the drop victim, even when that edge is
    /// the least-valuable candidate (zero routing) and would otherwise be the
    /// natural drop. Covers the swap-path exemption (the fallback-drop path is
    /// covered by `score_fallback_never_drops_lattice_edge`).
    #[test_log::test]
    fn maybe_swap_connection_never_swaps_lattice_edge() {
        let _guard = crate::config::GlobalRng::seed_guard(0x5A1D_C0DE);
        let _nn_guard = NnLatticeOverrideGuard;
        crate::ring::set_nn_lattice_enabled(true);
        let limits = Limits {
            max_upstream_bandwidth: Rate::new_per_second(100000.0),
            max_downstream_bandwidth: Rate::new_per_second(100000.0),
            max_connections: 200,
            min_connections: 5,
        };
        let mut tm = TopologyManager::new(limits);
        let my_location = Location::new(0.5);

        // Per-side NEAREST edges (protected), each with ZERO routing so they are
        // the least-valuable and would be the natural swap victims absent the
        // exemption.
        let succ_near = Location::new(0.502);
        let pred_near = Location::new(0.498);
        let succ_near_peer = PeerKeyLocation::random();
        let pred_near_peer = PeerKeyLocation::random();
        let mut nb: BTreeMap<Location, Vec<Connection>> = BTreeMap::new();
        nb.insert(succ_near, vec![Connection::new(succ_near_peer.clone())]);
        nb.insert(pred_near, vec![Connection::new(pred_near_peer.clone())]);
        // Non-protected clustered peers with high routing (kept), plus one
        // non-protected redundant low-routing peer that is the intended victim.
        for off in [0.010_f64, 0.012, 0.014, -0.010, -0.012] {
            let loc = Location::new_rounded(my_location.as_f64() + off);
            let peer = PeerKeyLocation::random();
            for _ in 0..50 {
                tm.outbound_request_counter.record_request(peer.clone());
            }
            nb.entry(loc).or_default().push(Connection::new(peer));
        }
        let redundant = Location::new_rounded(my_location.as_f64() + 0.0141);
        nb.entry(redundant)
            .or_default()
            .push(Connection::new(PeerKeyLocation::random()));

        let protected = protected_nearest_neighbors(true, &Some(my_location), &nb);
        assert!(
            protected.contains(&succ_near) && protected.contains(&pred_near),
            "the per-side nearest edges must be protected: {protected:?}"
        );

        let n = nb.values().map(|v| v.len()).sum::<usize>();
        let mut saw_swap = false;
        for _ in 0..400 {
            if let TopologyAdjustment::SwapConnection { remove, .. } =
                tm.maybe_swap_connection(&Some(my_location), &nb, n)
            {
                saw_swap = true;
                assert_ne!(
                    remove, succ_near_peer,
                    "swap must NOT drop the protected nearest successor"
                );
                assert_ne!(
                    remove, pred_near_peer,
                    "swap must NOT drop the protected nearest predecessor"
                );
            }
        }
        assert!(
            saw_swap,
            "expected the clustered topology to trigger a swap"
        );
    }

    /// The resource-pressure removal path (`select_connections_to_remove`) never
    /// selects a per-side nearest lattice edge, even when that edge is the
    /// least-valuable candidate. Covers the third exemption site (the swap path
    /// and the fallback-drop path are covered by the two tests above).
    #[test_log::test]
    fn select_connections_to_remove_never_drops_lattice_edge() {
        let _nn_guard = NnLatticeOverrideGuard;
        crate::ring::set_nn_lattice_enabled(true);
        let limits = Limits {
            max_upstream_bandwidth: Rate::new_per_second(100000.0),
            max_downstream_bandwidth: Rate::new_per_second(100000.0),
            max_connections: 200,
            min_connections: 5,
        };
        let mut tm = TopologyManager::new(limits);
        let my_location = Location::new(0.5);

        // Build peers at chosen key locations; the nearest per-side edges are the
        // protected lattice edges. Give the protected edges the LOWEST routing
        // usage so, absent the exemption, they would be the removal victims.
        let succ_near = Location::new(0.502);
        let pred_near = Location::new(0.498);
        let succ_near_peer = PeerKeyLocation::random();
        let pred_near_peer = PeerKeyLocation::random();
        // Non-protected farther peers (high usage → kept).
        let far_a = (Location::new(0.520), PeerKeyLocation::random());
        let far_b = (Location::new(0.480), PeerKeyLocation::random());
        let far_c = (Location::new(0.540), PeerKeyLocation::random());

        let mut nb: BTreeMap<Location, Vec<Connection>> = BTreeMap::new();
        for (loc, peer) in [
            (succ_near, succ_near_peer.clone()),
            (pred_near, pred_near_peer.clone()),
            far_a.clone(),
            far_b.clone(),
            far_c.clone(),
        ] {
            nb.entry(loc).or_default().push(Connection::new(peer));
        }

        let protected = protected_nearest_neighbors(true, &Some(my_location), &nb);
        assert!(
            protected.contains(&succ_near) && protected.contains(&pred_near),
            "per-side nearest edges must be protected: {protected:?}"
        );

        // Report inbound-bandwidth usage: protected edges get tiny usage (most
        // prunable by routing_value), the farther peers get large usage.
        let at_time = Instant::now();
        let created = at_time - SOURCE_RAMP_UP_DURATION - Duration::from_secs(30);
        for (peer, amount) in [
            (&succ_near_peer, 1.0_f64),
            (&pred_near_peer, 1.0),
            (&far_a.1, 5000.0),
            (&far_b.1, 5000.0),
            (&far_c.1, 5000.0),
        ] {
            let src = AttributionSource::Peer(peer.clone());
            for seconds in 1..600u64 {
                let t = at_time - Duration::from_secs(600 - seconds);
                tm.meter
                    .report(&src, ResourceType::InboundBandwidthBytes, amount, t);
            }
            // Backdate the source creation time out of the ramp-up window.
            tm.source_creation_times
                .insert(src, SourceTimes::new(created));
        }
        // Give the protected peers essentially no routing usefulness and the
        // far peers plenty, so the composite score ranks the protected edges as
        // least valuable (they'd be dropped absent the exemption).
        tm.outbound_request_counter
            .record_request(succ_near_peer.clone());
        for peer in [&far_a.1, &far_b.1, &far_c.1] {
            for _ in 0..100 {
                tm.outbound_request_counter.record_request(peer.clone());
            }
        }

        let adj = tm.select_connections_to_remove(
            &ResourceType::InboundBandwidthBytes,
            true,
            at_time,
            &Some(my_location),
            &nb,
        );
        // Assert the outcome IS a removal (not `NoChange`): under this resource
        // pressure the method must shed load, and pinning the variant is what
        // stops the test from passing vacuously if a future refactor makes it
        // return `NoChange` (the protected-edge check would then never run).
        let TopologyAdjustment::RemoveConnections(peers) = adj else {
            panic!(
                "expected RemoveConnections under resource pressure, got {adj:?}; \
                 a NoChange here would make the protected-edge assertions vacuous"
            );
        };
        assert!(
            !peers.is_empty(),
            "resource pressure must remove at least one peer"
        );
        for p in &peers {
            assert_ne!(
                *p, succ_near_peer,
                "removal must NOT drop the protected nearest successor"
            );
            assert_ne!(
                *p, pred_near_peer,
                "removal must NOT drop the protected nearest predecessor"
            );
        }
    }

    /// Regression test for #3630: low bandwidth should not trigger connection
    /// growth when the peer already has enough connections. In a low-activity
    /// network, bandwidth is always below 50% regardless of connection count,
    /// so the "add connections" heuristic fires every tick, generating ~90%
    /// of all network traffic as wasted CONNECT operations.
    #[test_log::test]
    fn test_low_usage_cap_prevents_excessive_connects() {
        let limits = Limits {
            max_upstream_bandwidth: Rate::new_per_second(100000.0),
            max_downstream_bandwidth: Rate::new_per_second(1000.0),
            max_connections: 200,
            min_connections: 10,
        };
        let mut resource_manager = TopologyManager::new(limits);
        let peers = generate_random_peers(20);
        // Very low bandwidth — below 50% threshold
        let bw_usage_by_peer: Vec<usize> = vec![5; 20];
        let report_time = Instant::now();
        report_resource_usage(
            &mut resource_manager,
            &peers,
            &bw_usage_by_peer,
            report_time,
        );
        let requests_per_peer: Vec<usize> = vec![1; 20];
        report_outbound_requests(&mut resource_manager, &peers, &requests_per_peer);

        let mut neighbor_locations = BTreeMap::new();
        for peer in &peers {
            neighbor_locations.insert(peer.location().unwrap(), vec![]);
        }

        // At 15 connections (min=10, cap=20): below cap, should still add
        let adjustment = resource_manager.adjust_topology(
            &neighbor_locations,
            &neighbor_locations,
            &None,
            Instant::now(),
            15,
        );
        assert!(
            matches!(adjustment, TopologyAdjustment::AddConnections(_)),
            "Should add connections when below low-usage cap, got {adjustment:?}"
        );

        // At 20 connections (= cap = min*2): should NOT add
        let adjustment = resource_manager.adjust_topology(
            &neighbor_locations,
            &neighbor_locations,
            &None,
            Instant::now(),
            20,
        );
        assert!(
            matches!(adjustment, TopologyAdjustment::NoChange),
            "Should not add connections at low-usage cap, got {adjustment:?}"
        );

        // At 25 connections (above cap): should NOT add
        let adjustment = resource_manager.adjust_topology(
            &neighbor_locations,
            &neighbor_locations,
            &None,
            Instant::now(),
            25,
        );
        assert!(
            matches!(adjustment, TopologyAdjustment::NoChange),
            "Should not add connections above low-usage cap, got {adjustment:?}"
        );
    }

    // ============ loss-aware replacement (`ring::link_quality`) ============

    fn loss_manager(min: usize, max: usize) -> TopologyManager {
        TopologyManager::new(Limits {
            max_upstream_bandwidth: Rate::new_per_second(1_000_000.0),
            max_downstream_bandwidth: Rate::new_per_second(1_000_000.0),
            min_connections: min,
            max_connections: max,
        })
    }

    const RING_OFFSETS: [f64; 10] = [
        0.01, -0.01, 0.03, -0.04, 0.08, -0.12, 0.17, -0.22, 0.3, -0.41,
    ];

    fn at(my_loc: Location, offset: f64) -> Location {
        Location::new_rounded(my_loc.as_f64() + offset)
    }

    /// Ten connections around `my_loc` at [`RING_OFFSETS`]: the per-side
    /// nearest at +-0.01, the rest farther out, one per location.
    fn ring_of_ten(my_loc: Location) -> BTreeMap<Location, Vec<Connection>> {
        RING_OFFSETS
            .iter()
            .map(|offset| {
                (
                    at(my_loc, *offset),
                    vec![Connection::new(PeerKeyLocation::random())],
                )
            })
            .collect()
    }

    fn peer_at(
        nb: &BTreeMap<Location, Vec<Connection>>,
        loc: Location,
    ) -> (PeerKeyLocation, std::net::SocketAddr) {
        let peer = nb[&loc][0].location.clone();
        let addr = peer.socket_addr().expect("random peers have an address");
        (peer, addr)
    }

    fn lossy_victims(quality: &crate::ring::link_quality::LinkQuality) -> u64 {
        quality
            .decisions
            .lossy_victims
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Loss alone never starts a replacement. A replacement aimed at the lossy
    /// peer's own location would usually reconnect to that same peer, and
    /// would repeat on every interval: twelve hours of maintenance ticks with
    /// one persistently lossy long link never yield a swap that removes it
    /// and targets its location. (The Kleinberg swap may still pick it as its
    /// victim, aimed at the largest gap; that is allowed.)
    #[test_log::test]
    fn loss_alone_starts_no_replacement_toward_the_lossy_peers_location() {
        let _guard = crate::config::GlobalRng::seed_guard(0x6663_0001);
        let _nn_guard = NnLatticeOverrideGuard;
        crate::ring::set_nn_lattice_enabled(true);
        let my_loc = Location::new(0.5);
        let nb = ring_of_ten(my_loc);
        let far = at(my_loc, 0.17);
        let (lossy_peer, lossy_addr) = peer_at(&nb, far);
        let mut tm = loss_manager(5, 64);
        tm.set_lossy_peers(vec![lossy_addr]);
        let t0 = Instant::now();
        for tick in 0..(12 * 60) {
            if let TopologyAdjustment::SwapConnection {
                remove,
                add_location,
            } = tm.adjust_topology(
                &nb,
                &nb,
                &Some(my_loc),
                t0 + Duration::from_secs(60 * tick),
                10,
            ) {
                assert!(
                    !(remove == lossy_peer && add_location == far),
                    "tick {tick}: a replacement toward the lossy peer's own location"
                );
            }
        }
    }

    /// `count_lossy_victim` counts a choice only when the lossy preference
    /// changed it: the chosen peer is lossy AND is not what the same decision
    /// picks without the preference.
    #[test_log::test]
    fn a_lossy_victim_is_counted_only_when_the_preference_changed_the_choice() {
        let quality = std::sync::Arc::new(crate::ring::link_quality::LinkQuality::new());
        let mut tm = loss_manager(5, 64);
        tm.set_link_quality(quality.clone());
        let lossy = PeerKeyLocation::random();
        let clean = PeerKeyLocation::random();
        tm.set_lossy_peers(vec![lossy.socket_addr().expect("an address")]);
        tm.count_lossy_victim(&lossy, Some(&lossy));
        assert_eq!(lossy_victims(&quality), 0, "the preference changed nothing");
        tm.count_lossy_victim(&clean, Some(&clean));
        tm.count_lossy_victim(&clean, Some(&lossy));
        assert_eq!(
            lossy_victims(&quality),
            0,
            "a clean victim is never counted"
        );
        tm.count_lossy_victim(&lossy, Some(&clean));
        assert_eq!(lossy_victims(&quality), 1);
        tm.count_lossy_victim(&lossy, None);
        assert_eq!(lossy_victims(&quality), 2);
    }

    /// The Kleinberg swap (`maybe_swap_connection`) takes a persistently lossy
    /// non-protected peer as its victim ahead of the peer it would otherwise
    /// drop, and counts it; when the lossy peer is the one it would drop
    /// anyway, nothing is counted.
    #[test_log::test]
    fn the_swap_victim_prefers_a_lossy_peer() {
        let _guard = crate::config::GlobalRng::seed_guard(0x6663_0002);
        let _nn_guard = NnLatticeOverrideGuard;
        crate::ring::set_nn_lattice_enabled(true);
        let my_loc = Location::new(0.5);
        // The clustered layout of `maybe_swap_connection_never_swaps_lattice_edge`,
        // which reliably triggers a swap.
        let mut nb: BTreeMap<Location, Vec<Connection>> = BTreeMap::new();
        let mut busy = Vec::new();
        for loc in [Location::new(0.502), Location::new(0.498)] {
            nb.insert(loc, vec![Connection::new(PeerKeyLocation::random())]);
        }
        for off in [0.010_f64, 0.012, 0.014, -0.010, -0.012] {
            let peer = PeerKeyLocation::random();
            busy.push(peer.clone());
            nb.entry(Location::new_rounded(my_loc.as_f64() + off))
                .or_default()
                .push(Connection::new(peer));
        }
        nb.entry(Location::new_rounded(my_loc.as_f64() + 0.0141))
            .or_default()
            .push(Connection::new(PeerKeyLocation::random()));
        let n = nb.values().map(|v| v.len()).sum::<usize>();
        let manager = |lossy: Vec<std::net::SocketAddr>| {
            let quality = std::sync::Arc::new(crate::ring::link_quality::LinkQuality::new());
            let mut tm = loss_manager(5, 200);
            for peer in &busy {
                for _ in 0..50 {
                    tm.outbound_request_counter.record_request(peer.clone());
                }
            }
            tm.set_link_quality(quality.clone());
            tm.set_lossy_peers(lossy);
            (tm, quality)
        };
        let first_swap_victim = |tm: &TopologyManager| {
            (0..400)
                .find_map(|_| match tm.maybe_swap_connection(&Some(my_loc), &nb, n) {
                    TopologyAdjustment::SwapConnection { remove, .. } => Some(remove),
                    TopologyAdjustment::AddConnections(_)
                    | TopologyAdjustment::RemoveConnections(_)
                    | TopologyAdjustment::NoChange => None,
                })
                .expect("the clustered layout triggers a swap")
        };

        let (tm, _) = manager(Vec::new());
        let natural = first_swap_victim(&tm);
        let target = busy
            .iter()
            .find(|peer| **peer != natural)
            .expect("five busy peers")
            .clone();

        let (tm, quality) = manager(vec![target.socket_addr().expect("an address")]);
        assert_eq!(first_swap_victim(&tm), target, "the lossy peer is swapped");
        assert_eq!(lossy_victims(&quality), 1);

        let (tm, quality) = manager(vec![natural.socket_addr().expect("an address")]);
        assert_eq!(first_swap_victim(&tm), natural);
        assert_eq!(
            lossy_victims(&quality),
            0,
            "the preference did not change the choice"
        );
    }

    /// The resource-pressure removal (`select_connections_to_remove`) takes a
    /// persistently lossy non-protected peer ahead of the peer it would
    /// otherwise remove, and counts it only then.
    #[test_log::test]
    fn the_pressure_removal_prefers_a_lossy_peer() {
        let _nn_guard = NnLatticeOverrideGuard;
        crate::ring::set_nn_lattice_enabled(true);
        let my_loc = Location::new(0.5);
        let peers: Vec<(Location, PeerKeyLocation)> = [0.502, 0.498, 0.520, 0.480, 0.540]
            .into_iter()
            .map(|loc| (Location::new(loc), PeerKeyLocation::random()))
            .collect();
        let mut nb: BTreeMap<Location, Vec<Connection>> = BTreeMap::new();
        for (loc, peer) in &peers {
            nb.entry(*loc)
                .or_default()
                .push(Connection::new(peer.clone()));
        }
        let at_time = Instant::now();
        let remove_with = |lossy: Vec<std::net::SocketAddr>| {
            let quality = std::sync::Arc::new(crate::ring::link_quality::LinkQuality::new());
            let mut tm = loss_manager(5, 200);
            tm.set_link_quality(quality.clone());
            tm.set_lossy_peers(lossy);
            let created = at_time - SOURCE_RAMP_UP_DURATION - Duration::from_secs(30);
            for (i, (_, peer)) in peers.iter().enumerate() {
                let src = AttributionSource::Peer(peer.clone());
                // Distinct usage, so the choice without loss is well defined.
                let amount = 1000.0 * (i + 1) as f64;
                for seconds in 1..600u64 {
                    let t = at_time - Duration::from_secs(600 - seconds);
                    tm.meter
                        .report(&src, ResourceType::InboundBandwidthBytes, amount, t);
                }
                tm.source_creation_times
                    .insert(src, SourceTimes::new(created));
            }
            let adj = tm.select_connections_to_remove(
                &ResourceType::InboundBandwidthBytes,
                true,
                at_time,
                &Some(my_loc),
                &nb,
            );
            let TopologyAdjustment::RemoveConnections(removed) = adj else {
                panic!("expected a removal under resource pressure, got {adj:?}");
            };
            (removed[0].clone(), lossy_victims(&quality))
        };
        let (natural, counted) = remove_with(Vec::new());
        assert_eq!(counted, 0);
        let other = peers[2..]
            .iter()
            .map(|(_, peer)| peer)
            .find(|peer| **peer != natural)
            .expect("three removable peers")
            .clone();
        assert_eq!(
            remove_with(vec![other.socket_addr().expect("an address")]),
            (other, 1),
            "the lossy peer is removed, and counted"
        );
        assert_eq!(
            remove_with(vec![natural.socket_addr().expect("an address")]),
            (natural, 0),
            "the preference did not change the choice"
        );
    }

    /// Over `max_connections`, `adjust_topology`'s fallback drop takes the
    /// lossy peer and counts it; when the peer it takes anyway is the lossy
    /// one, it is not counted.
    #[test_log::test]
    fn the_over_max_drop_prefers_a_lossy_peer_and_counts_it() {
        let _nn_guard = NnLatticeOverrideGuard;
        crate::ring::set_nn_lattice_enabled(true);
        let my_loc = Location::new(0.5);
        let nb = ring_of_ten(my_loc);
        let clean = select_fallback_peer_to_drop(true, &nb, &Some(my_loc), &[]).expect("a victim");
        let (far_peer, far) = [-0.41, 0.3]
            .into_iter()
            .map(|offset| peer_at(&nb, at(my_loc, offset)))
            .find(|(peer, _)| *peer != clean)
            .expect("two candidates, one clean choice");
        let quality = std::sync::Arc::new(crate::ring::link_quality::LinkQuality::new());
        let mut tm = loss_manager(5, 8);
        tm.set_link_quality(quality.clone());
        tm.set_lossy_peers(vec![far]);
        match tm.adjust_topology(&nb, &nb, &Some(my_loc), Instant::now(), 10) {
            TopologyAdjustment::RemoveConnections(peers) => assert_eq!(peers, vec![far_peer]),
            other @ (TopologyAdjustment::AddConnections(_)
            | TopologyAdjustment::SwapConnection { .. }
            | TopologyAdjustment::NoChange) => panic!("expected the over-max drop, got {other:?}"),
        }
        assert_eq!(lossy_victims(&quality), 1);

        // The peer the drop takes anyway is the lossy one: dropped, not
        // counted, since the preference changed nothing.
        let clean_addr = clean.socket_addr().expect("an address");
        let quality = std::sync::Arc::new(crate::ring::link_quality::LinkQuality::new());
        let mut tm = loss_manager(5, 8);
        tm.set_link_quality(quality.clone());
        tm.set_lossy_peers(vec![clean_addr]);
        match tm.adjust_topology(&nb, &nb, &Some(my_loc), Instant::now(), 10) {
            TopologyAdjustment::RemoveConnections(peers) => assert_eq!(peers, vec![clean]),
            other @ (TopologyAdjustment::AddConnections(_)
            | TopologyAdjustment::SwapConnection { .. }
            | TopologyAdjustment::NoChange) => panic!("expected the over-max drop, got {other:?}"),
        }
        assert_eq!(lossy_victims(&quality), 0);
    }

    /// The over-max fallback drop takes a persistently lossy peer ahead of a
    /// cleaner one that would leave a smaller gap, but a lossy protected edge
    /// changes nothing.
    #[test_log::test]
    fn the_fallback_drop_prefers_a_lossy_peer_but_not_a_protected_one() {
        let my_loc = Location::new(0.5);
        let nb = ring_of_ten(my_loc);
        let clean = select_fallback_peer_to_drop(true, &nb, &Some(my_loc), &[]).expect("a victim");
        // A long link that the clean choice did not pick.
        let (far_peer, far) = [-0.41, 0.3]
            .into_iter()
            .map(|offset| peer_at(&nb, at(my_loc, offset)))
            .find(|(peer, _)| *peer != clean)
            .expect("two candidates, one clean choice");
        let lossy =
            select_fallback_peer_to_drop(true, &nb, &Some(my_loc), &[far]).expect("a victim");
        assert_eq!(lossy, far_peer);

        let (_, nearest) = peer_at(&nb, at(my_loc, 0.01));
        let dropped =
            select_fallback_peer_to_drop(true, &nb, &Some(my_loc), &[nearest]).expect("a victim");
        assert_eq!(dropped, clean, "a lossy protected edge is not preferred");
    }
}

#[derive(Debug, Clone)]
pub(crate) enum TopologyAdjustment {
    AddConnections(Vec<Location>),
    RemoveConnections(Vec<PeerKeyLocation>),
    /// Replace the least-routed connection with a new one targeting the largest gap.
    /// This allows the topology to converge toward the ideal Kleinberg distribution
    /// even after reaching the target connection count.
    SwapConnection {
        remove: PeerKeyLocation,
        add_location: Location,
    },
    NoChange,
}

struct Usage {
    total: Rate,
    #[allow(unused)]
    per_source: BTreeMap<AttributionSource, Rate>,
}

pub(crate) struct Limits {
    pub max_upstream_bandwidth: Rate,
    pub max_downstream_bandwidth: Rate,
    pub min_connections: usize,
    pub max_connections: usize,
}

impl Limits {
    pub fn get(&self, resource_type: &ResourceType) -> Rate {
        match resource_type {
            ResourceType::OutboundBandwidthBytes => self.max_upstream_bandwidth,
            ResourceType::InboundBandwidthBytes => self.max_downstream_bandwidth,
            // Non-bandwidth resource types (CPU / fuel / state / fanout
            // — added for contract governance) have no `Limits` ceiling.
            // They are tracked by the meter but not gated here. This
            // arm exists so the match stays exhaustive; in practice
            // these variants never reach this function because
            // `ResourceType::all()` (the iterator that drives capacity
            // decisions) returns only the bandwidth variants. Reaching
            // here would indicate a future code change forgot to update
            // `Limits`; surface that via panic rather than a silent
            // INFINITY sentinel.
            ResourceType::ExecCpuMicros
            | ResourceType::ExecFuelUnits
            | ResourceType::StateBytesWritten
            | ResourceType::BroadcastFanoutCost
            | ResourceType::BroadcastMessagesSent => {
                unreachable!(
                    "Limits::get called for non-bandwidth resource {:?} — \
                     these are tracked but not bandwidth-rate-limited",
                    resource_type
                )
            }
        }
    }
}
