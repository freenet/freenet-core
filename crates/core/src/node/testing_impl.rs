//! Simulation network implementation for testing Freenet nodes.
//!
//! This module provides `SimNetwork`, a fully in-memory simulation framework for testing
//! Freenet's peer-to-peer network behavior. It enables deterministic testing of complex
//! distributed scenarios without real network I/O.
//!
//! # Key Components
//!
//! - [`SimNetwork`]: The main simulation controller that manages virtual nodes
//! - [`NodeLabel`]: Identifies nodes in the simulation (gateways and regular nodes)
//! - [`FaultConfig`]: Configures fault injection (message loss, partitions, latency)
//! - [`VirtualTime`]: Controls deterministic time progression
//!
//! # Features
//!
//! - **Deterministic execution**: All randomness is seeded for reproducible tests
//! - **Fault injection**: Simulate message loss, network partitions, and node crashes
//! - **Virtual time**: Control time progression for testing time-dependent behavior
//! - **Node lifecycle**: Crash and restart nodes while preserving identity
//! - **Network-scoped state**: Each simulation is isolated from others
//!
//! # Example
//!
//! ```ignore
//! use freenet::dev_tool::SimNetwork;
//! use freenet::simulation::FaultConfig;
//!
//! // Create a 3-node network with 1 gateway
//! let mut sim = SimNetwork::new(
//!     "my-test",
//!     1,  // gateways
//!     2,  // regular nodes
//!     7,  // ring_max_htl
//!     3,  // rnd_if_htl_above
//!     10, // max_connections
//!     2,  // min_connections
//!     42, // seed for determinism
//! ).await;
//!
//! // Start the network
//! let handles = sim.start_with_rand_gen::<rand::rngs::SmallRng>(42, 1, 1).await;
//!
//! // Inject 10% message loss
//! sim.with_fault_injection(FaultConfig::builder()
//!     .message_loss_rate(0.1)
//!     .build());
//!
//! // Advance virtual time to trigger pending message deliveries
//! sim.advance_time(Duration::from_millis(100));
//! ```
//!
//! # Network Isolation
//!
//! Each `SimNetwork` instance is identified by its name and maintains isolated state.
//! This allows running multiple independent simulations in parallel tests without
//! interference. The fault injection state is automatically cleaned up when the
//! simulation is dropped.
//!
//! # Thread Safety
//!
//! The simulation is thread-safe and can be used with `#[tokio::test]` multi-threaded
//! test configurations. Internal state is protected by appropriate synchronization
//! primitives.

use freenet_stdlib::prelude::*;
use futures::Future;
use rand::prelude::IndexedRandom;
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    net::{Ipv6Addr, SocketAddr},
    num::NonZeroUsize,
    pin::Pin,
    sync::Arc,
    time::Duration,
};
use tokio::sync::{broadcast, mpsc, watch};
use tracing::info;

#[cfg(feature = "trace-ot")]
use crate::tracing::CombinedRegister;
use crate::{
    client_events::test::{MemoryEventsGen, RandomEventGenerator},
    config::{ConfigArgs, GlobalExecutor, GlobalRng},
    dev_tool::TransportKeypair,
    node::{InitPeerNode, NetEventRegister, NodeConfig},
    ring::{ConnectionManager, Distance, Location, PeerKeyLocation},
    simulation::{FaultConfig, VirtualTime},
    tracing::TestEventListener,
    transport::{
        TransportPublicKey,
        in_memory_socket::{register_network_time_source, unregister_network_time_source},
    },
};

mod in_memory;
mod network;
#[cfg(any(test, feature = "testing", feature = "simulation_tests"))]
pub mod turmoil_runner;

pub use self::network::{NetworkPeer, PeerMessage, PeerStatus};
#[cfg(any(test, feature = "testing", feature = "simulation_tests"))]
pub use self::turmoil_runner::{TurmoilConfig, TurmoilResult, run_turmoil_simulation};

pub(crate) type EventId = u32;

/// A controlled operation to execute on a specific node during simulation.
///
/// `SimOperation` allows tests to specify exact operations instead of relying
/// on random event generation. This enables precise testing of specific scenarios
/// like subscription topology formation.
///
/// # Usage
///
/// ```ignore
/// use freenet::dev_tool::{SimNetwork, SimOperation, NodeLabel};
///
/// let mut sim = SimNetwork::new("test", 1, 3, ...).await;
///
/// // Create a contract and have specific nodes subscribe
/// let contract = SimOperation::create_test_contract(42);
/// let operations = vec![
///     (NodeLabel::gateway("test", 0), SimOperation::Put {
///         contract: contract.clone(),
///         state: vec![1, 2, 3],
///         subscribe: true,
///     }),
///     (NodeLabel::node("test", 0), SimOperation::Subscribe {
///         contract_id: *contract.key().id(),
///     }),
/// ];
///
/// let handles = sim.start_with_controlled_events(operations).await;
/// ```
#[derive(Clone, Debug)]
pub enum SimOperation {
    /// PUT a new contract with initial state.
    Put {
        /// The contract container (code + parameters)
        contract: ContractContainer,
        /// Initial state bytes
        state: Vec<u8>,
        /// Whether to subscribe to updates after PUT
        subscribe: bool,
    },
    /// GET a contract's current state.
    Get {
        /// The contract instance ID to retrieve
        contract_id: ContractInstanceId,
        /// Whether to return the contract code
        return_contract_code: bool,
        /// Whether to subscribe to updates after GET
        subscribe: bool,
    },
    /// SUBSCRIBE to a contract's updates.
    Subscribe {
        /// The contract instance ID to subscribe to
        contract_id: ContractInstanceId,
    },
    /// UPDATE a contract's state.
    Update {
        /// The contract key to update
        key: ContractKey,
        /// New state data
        data: Vec<u8>,
    },
    /// Seed a contract into a node's local store WITHOUT network propagation.
    ///
    /// Unlike `Put`, this does not trigger a network PUT operation — the
    /// contract is only stored in the target node's `MockStateStorage`.
    /// This is useful for setting up test scenarios where specific nodes
    /// must have (or not have) a contract before subscribe/get operations.
    ///
    /// Example: seed only on gateway, then subscribe from other nodes.
    /// The subscribe will go through the network because other nodes lack
    /// the contract, and relay peers will forward (generating ForwardingAck).
    SeedContract {
        /// The contract container (code + parameters)
        contract: ContractContainer,
        /// Initial state bytes
        state: Vec<u8>,
    },
    /// Seed a contract into a node's local store AND register the node as
    /// genuinely HOSTING it (state + `host_contract` + active subscription),
    /// without any network propagation.
    ///
    /// Unlike [`SeedContract`](Self::SeedContract) — which only writes the raw
    /// state/params into `MockStateStorage` — this routes the contract through
    /// the node's startup `append_contracts` path with `subscription = true`,
    /// so `ring.is_hosting_contract` / `ring.hosting_contract_keys` report it.
    /// That is what makes the node a valid migration source: the
    /// placement-migration trigger only nudges contracts the node actually
    /// hosts. Use this when a test needs a node to be the authoritative holder
    /// of a contract that was never PUT through the network (e.g. reproducing
    /// the GET-dead-end placement gap, #4404).
    SeedHostedContract {
        /// The contract container (code + parameters)
        contract: ContractContainer,
        /// Initial state bytes
        state: Vec<u8>,
    },
    /// Seed a **demandless every-hop copy** into a node's local store: state
    /// present, `is_hosting_contract` true, `has_local_interest` true, but NO
    /// subscription (`is_receiving_updates` false) and NO prior local client
    /// access.
    ///
    /// This is the state a production every-hop GET/PUT store leaves on a RELAY
    /// hop (`get`/`put` `op_ctx_task` call `register_local_hosting` without
    /// `ring.subscribe` and, on a non-originator hop, without
    /// `mark_local_client_access`). Unlike
    /// [`SeedHostedContract`](Self::SeedHostedContract) — which registers an
    /// active subscription, so the pre-serve-DURING gate already served it — a
    /// demandless copy is exactly what the pre-serve-DURING originator gate
    /// (`is_hosting && has_local_client_access`) would REFUSE to serve, forcing
    /// a whole GET through the network for a copy the node already held fresh.
    /// Use this to exercise serve-DURING (#4642 R3 piece C): a connected node
    /// holding a demandless copy must answer a GET from its local copy instead
    /// of going dark on the network.
    SeedDemandlessCopy {
        /// The contract container (code + parameters)
        contract: ContractContainer,
        /// Initial state bytes
        state: Vec<u8>,
    },
    /// Simulate a client disconnecting from this node.
    ///
    /// Emits `ClientRequest::Disconnect` through the same
    /// `MemoryEventsGen` → `client_event_handling` path the real
    /// WebSocket client takes, so the node runs
    /// `remove_client_from_all_subscriptions`,
    /// `should_unsubscribe_upstream`, and `send_unsubscribe_upstream`
    /// — producing `UnsubscribeSent` / `UnsubscribeReceived` telemetry
    /// that can be asserted on.
    ///
    /// This targets `ClientId::FIRST`, which is the client id used by
    /// every other `SimOperation` in the same node, so subscriptions
    /// issued earlier by this operation's node are the ones cleaned up.
    Disconnect,
    /// Advance the sim's controllable hosting clock by `duration`, in-order
    /// with the surrounding events.
    ///
    /// Requires [`SimNetwork::enable_hosting_time_control`]; the clock is shared
    /// by every node, so the `node` on the [`ScheduledOperation`] is only a
    /// sequencing placeholder (advancement is global). Use this to jump past the
    /// hosting-cache TTL gate deterministically so a subsequent access triggers
    /// demand-driven eviction — without running minutes of virtual time
    /// (#4642 piece A). Handled specially by `run_controlled_simulation`
    /// (it is not a client request).
    AdvanceHostingClock {
        /// How far to advance the shared hosting clock.
        duration: Duration,
    },
    /// Crash the target node mid-run by blocking all its inbound/outbound
    /// messages via the per-network fault injector, in-order with the
    /// surrounding events.
    ///
    /// This is a SILENT crash (message-blocking, like the churn driver's
    /// soft-crash): the node's transport is not torn down, so peers detect the
    /// loss on their own routing-health cadence rather than an immediate
    /// transport-close. It lets a test remove a specific peer at a scripted
    /// point (e.g. to observe re-routing / re-subscription). Handled specially
    /// by `run_controlled_simulation` (it is not a client request).
    CrashNode,
    /// Recover a previously [`CrashNode`](Self::CrashNode)-crashed node mid-run,
    /// un-blocking its inbound/outbound messages via the per-network fault
    /// injector, in-order with the surrounding events.
    ///
    /// The inverse of [`CrashNode`](Self::CrashNode): the node was never torn
    /// down (message-blocking crash), so recovering simply lets its traffic flow
    /// again. Use it to reconnect a node after it has deliberately missed some
    /// traffic (e.g. an update fan-out), so a test can observe it re-converge via
    /// anti-entropy. Handled specially by `run_controlled_simulation` (it is not
    /// a client request).
    RecoverNode,
    /// Have the scheduled node send `InterestMessage::SummaryRequest` for
    /// `key` to `to`, through `NodeEvent::SendInterestMessage`, in-order with
    /// the surrounding events. The peer answers with a full-bytes `Summaries`,
    /// which the sender runs through its usual staleness check and heal.
    /// Handled specially by `run_controlled_simulation` (it is not a client
    /// request).
    SendSummaryRequest {
        /// The contract whose summary is requested.
        key: ContractKey,
        /// The peer asked for its summary.
        to: NodeLabel,
    },
    /// Stop the inline-leg fault seam dropping legs for `key`
    /// (`dev_tool::inline_leg_fault_injection::lift`), in-order with the
    /// surrounding events. The `node` on the [`ScheduledOperation`] is only a
    /// sequencing placeholder. Handled specially by `run_controlled_simulation`.
    LiftInlineLegFault {
        /// The contract whose rules are removed.
        key: ContractKey,
    },
}

impl SimOperation {
    /// Creates a deterministic test contract from a seed.
    ///
    /// The contract code and parameters are derived from the seed,
    /// making it reproducible across test runs.
    pub fn create_test_contract(seed: u8) -> ContractContainer {
        let mut code_bytes = vec![0u8; 32];
        let mut params_bytes = vec![0u8; 16];

        // Fill with deterministic bytes based on seed
        for (i, byte) in code_bytes.iter_mut().enumerate() {
            *byte = seed.wrapping_add(i as u8);
        }
        for (i, byte) in params_bytes.iter_mut().enumerate() {
            *byte = seed.wrapping_add(i as u8).wrapping_mul(2);
        }

        let code = ContractCode::from(code_bytes);
        let params = Parameters::from(params_bytes);
        ContractWasmAPIVersion::V1(WrappedContract::new(code.into(), params)).into()
    }

    /// Creates a large deterministic state for streaming tests.
    ///
    /// `size_bytes` controls total state size (use > streaming_threshold to trigger streaming).
    /// The content is deterministic based on `seed` for reproducibility.
    pub fn create_large_state(size_bytes: usize, seed: u8) -> Vec<u8> {
        let mut state = Vec::with_capacity(size_bytes);
        for i in 0..size_bytes {
            state.push(seed.wrapping_add((i % 256) as u8).wrapping_mul(3));
        }
        state
    }

    /// Creates a deterministic test state from a seed.
    pub fn create_test_state(seed: u8) -> Vec<u8> {
        let mut state_bytes = vec![0u8; 64];
        for (i, byte) in state_bytes.iter_mut().enumerate() {
            *byte = seed.wrapping_add(i as u8).wrapping_mul(3);
        }
        state_bytes
    }

    /// Creates a CRDT-mode test state with version prefix.
    ///
    /// Format: [version: u64 LE][64 bytes of data]
    ///
    /// Use this with `register_crdt_contract()` to test version-aware delta handling.
    /// The CRDT mode enables testing of PR #2763's summary caching fix by:
    /// - Using version-aware summaries (version + hash)
    /// - Computing version-specific deltas
    /// - Failing delta application when versions don't match
    pub fn create_crdt_state(version: u64, seed: u8) -> Vec<u8> {
        // State must be > 80 bytes for delta to be "efficient"
        // (efficiency check: summary_size * 2 < state_size, where summary = 40 bytes)
        // Using 128 bytes of data for total state size of 136 bytes
        let mut state_bytes = Vec::with_capacity(8 + 128);
        // Add version prefix
        state_bytes.extend_from_slice(&version.to_le_bytes());
        // Add data (128 bytes to make delta efficient)
        for i in 0..128u8 {
            state_bytes.push(seed.wrapping_add(i).wrapping_mul(3));
        }
        state_bytes
    }

    /// Converts this operation to a ClientRequest.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn into_client_request(self) -> freenet_stdlib::client_api::ClientRequest<'static> {
        use freenet_stdlib::client_api::{ClientRequest, ContractRequest};

        match self {
            SimOperation::Put {
                contract,
                state,
                subscribe,
            } => ClientRequest::ContractOp(ContractRequest::Put {
                contract,
                state: WrappedState::new(state),
                related_contracts: RelatedContracts::new(),
                subscribe,
                blocking_subscribe: false,
            }),
            SimOperation::Get {
                contract_id,
                return_contract_code,
                subscribe,
            } => ClientRequest::ContractOp(ContractRequest::Get {
                key: contract_id,
                return_contract_code,
                subscribe,
                blocking_subscribe: false,
            }),
            SimOperation::Subscribe { contract_id } => {
                ClientRequest::ContractOp(ContractRequest::Subscribe {
                    key: contract_id,
                    summary: None,
                })
            }
            SimOperation::Update { key, data } => {
                ClientRequest::ContractOp(ContractRequest::Update {
                    key,
                    data: UpdateData::State(State::from(data)),
                })
            }
            SimOperation::SeedContract { .. } => {
                panic!(
                    "SeedContract is not a client request — it must be handled \
                     by run_controlled_simulation before event dispatch"
                )
            }
            SimOperation::SeedHostedContract { .. } => {
                panic!(
                    "SeedHostedContract is not a client request — it must be handled \
                     by run_controlled_simulation before event dispatch"
                )
            }
            SimOperation::SeedDemandlessCopy { .. } => {
                panic!(
                    "SeedDemandlessCopy is not a client request — it must be handled \
                     by run_controlled_simulation before event dispatch"
                )
            }
            SimOperation::AdvanceHostingClock { .. } => {
                panic!(
                    "AdvanceHostingClock is not a client request — it must be handled \
                     by run_controlled_simulation during event dispatch"
                )
            }
            SimOperation::SendSummaryRequest { .. } | SimOperation::LiftInlineLegFault { .. } => {
                panic!(
                    "SendSummaryRequest/LiftInlineLegFault are not client requests — they \
                     must be handled by run_controlled_simulation during event dispatch"
                )
            }
            SimOperation::CrashNode => {
                panic!(
                    "CrashNode is not a client request — it must be handled \
                     by run_controlled_simulation during event dispatch"
                )
            }
            SimOperation::RecoverNode => {
                panic!(
                    "RecoverNode is not a client request — it must be handled \
                     by run_controlled_simulation during event dispatch"
                )
            }
            SimOperation::Disconnect => ClientRequest::Disconnect { cause: None },
        }
    }
}

/// A scheduled operation for controlled event simulation.
#[derive(Clone, Debug)]
pub struct ScheduledOperation {
    /// Which node should execute this operation
    pub node: NodeLabel,
    /// The operation to execute
    pub operation: SimOperation,
}

impl ScheduledOperation {
    /// Create a new scheduled operation.
    pub fn new(node: NodeLabel, operation: SimOperation) -> Self {
        Self { node, operation }
    }
}

/// Steps turmoil to the end of the run, as `turmoil::Sim::run` does, and moves
/// the network's `VirtualTime` to turmoil's elapsed time after every step, the way
/// the direct runner's time driver follows tokio's clock.
///
/// Two differences from `Sim::run`: it steps once even with no client registered
/// (`run` returns at once then, and `step` reports the run finished after one
/// tick), and VirtualTime trails each host's tokio clock by up to one tick, since
/// it moves after the step (1 ms at turmoil's default tick; deterministic).
///
/// The node tasks run on turmoil's clock, but some parts of a node read the
/// network's `VirtualTime` instead: each QUIC endpoint and path (quinn's timers,
/// the path's send deadlines and ack watch, `get_socket_virtual_time`), and the
/// fault injector's time-based rules. Without this the clock stayed at zero for
/// the whole run, so none of those timers ever fired and a rule starting after
/// zero never applied.
#[cfg(any(test, feature = "testing", feature = "simulation_tests"))]
pub(crate) fn run_turmoil_on_virtual_time(
    sim: &mut turmoil::Sim<'_>,
    time: &VirtualTime,
) -> turmoil::Result {
    loop {
        let finished = sim.step()?;
        time.advance_to(u64::try_from(sim.elapsed().as_nanos()).unwrap_or(u64::MAX));
        if finished {
            return Ok(());
        }
    }
}

/// Packet-delivery decision consulted by every `SimulationSocket` of a
/// `SimNetwork`. `SimNetwork::new` installs it for the network
/// (`init_default_fault_injection`), so every runner and every manual start
/// path applies the network's faults (#6496).
///
/// It looks up the network's CURRENT fault injector on every datagram, so a
/// config set with `with_fault_injection` after `SimNetwork::new` applies. It
/// DROPS a packet whose source or destination is a crashed node (counted in
/// `stats.messages_dropped_crash`), one blocked by an active partition
/// (`stats.messages_dropped_partition`), one lost to `message_loss_rate`
/// (`stats.messages_dropped_loss`), or one lost to either end's own lossy link
/// (`node_loss_rates`, `stats.messages_dropped_node_loss`). The loss draws use
/// the injector's own seeded RNG and are made only when a rate applies, so a
/// network with no loss configured keeps its exact trajectory. A packet that passes every
/// drop rule (including the QUIC rules below) is delayed by a latency drawn
/// from `latency_range` (counted in `stats.messages_queued` and
/// `stats.total_latency_nanos`), drawn from the same RNG and only when a
/// range is set. Nothing here may panic: it runs with the injector lock held,
/// and a panic would poison it for every later datagram. Every packet it sees is counted in
/// `stats.messages_sent`. See #4642 piece F, #4694 and #6496.
///
/// It also drops a QUIC-class datagram a `QuicDatagramDrop` rule matches
/// (counted in `stats.messages_dropped_quic_datagram`): a rule is only there
/// because a test added one (`SimNetwork::drop_quic_datagrams_between`).
#[cfg(any(test, feature = "testing"))]
fn fault_injection_delivery_decision(
    network_name: &str,
    from: SocketAddr,
    to: SocketAddr,
    datagram: &[u8],
) -> crate::transport::in_memory_socket::PacketDeliveryDecision {
    use crate::transport::in_memory_socket::PacketDeliveryDecision;
    if let Some(injector) = crate::node::network_bridge::get_fault_injector(network_name) {
        let mut inj = injector.lock().unwrap();
        inj.stats.messages_sent += 1;
        if inj.config.is_crashed(&from) || inj.config.is_crashed(&to) {
            inj.stats.messages_dropped_crash += 1;
            return PacketDeliveryDecision::Drop;
        }
        // Partitions are time-scoped (start/heal), so use this network's
        // VirtualTime as the current time; without VirtualTime a partition
        // cannot be evaluated deterministically, so treat it as inactive.
        {
            use crate::simulation::TimeSource;
            if let Some(now) = inj.virtual_time.as_ref().map(|vt| vt.now_nanos()) {
                if inj.config.is_partitioned(&from, &to, now) {
                    inj.stats.messages_dropped_partition += 1;
                    return PacketDeliveryDecision::Drop;
                }
            }
        }
        // `should_drop_message` draws only when the rate is above zero.
        if inj.config.should_drop_message(&inj.rng) {
            inj.stats.messages_dropped_loss += 1;
            return PacketDeliveryDecision::Drop;
        }
        // Per-node loss draws only when either end has a rate.
        if inj.config.should_drop_for_node_loss(&from, &to, &inj.rng) {
            inj.stats.messages_dropped_node_loss += 1;
            return PacketDeliveryDecision::Drop;
        }
        if !inj.config.quic_datagram_drops.is_empty() || !inj.quic_datagram_cuts.is_empty() {
            use crate::simulation::TimeSource;
            // `drop_quic_datagrams_between` and `with_fault_injection` give
            // an injector with rules a VirtualTime. One replaced by hand
            // without it has the rules inactive, as a partition is.
            let now = inj.virtual_time.as_ref().map(|vt| vt.now_nanos());
            if now.is_none() {
                // Process-wide: the first such network in the process warns,
                // later ones do not.
                static WARNED: std::sync::atomic::AtomicBool =
                    std::sync::atomic::AtomicBool::new(false);
                if !WARNED.swap(true, std::sync::atomic::Ordering::Relaxed) {
                    tracing::warn!(
                        network = network_name,
                        "QUIC datagram drop rules are inactive: the fault injector has no VirtualTime"
                    );
                }
            }
            if let Some(now) = now {
                // Every cut sees the datagram, so each one's count stays true.
                let cut = inj
                    .quic_datagram_cuts
                    .iter_mut()
                    .fold(false, |dropped, (cut, seen)| {
                        cut.drops(seen, &from, &to, datagram, now) | dropped
                    });
                if cut || inj.config.drops_quic_datagram(&from, &to, datagram, now) {
                    inj.stats.messages_dropped_quic_datagram += 1;
                    return PacketDeliveryDecision::Drop;
                }
            }
        }
        // One-way latency from `latency_range`, drawn per delivered datagram
        // (after every drop rule, so a dropped datagram is not counted as
        // delayed) and only when a range is set. It adds to any
        // class-specific delay below.
        let latency = inj
            .config
            .generate_latency(&inj.rng)
            .unwrap_or(Duration::ZERO);
        // Only a nonzero latency delays a datagram, so only it is counted;
        // the mean is over the same datagrams.
        if !latency.is_zero() {
            inj.stats.messages_queued += 1;
            inj.stats.total_latency_nanos = inj
                .stats
                .total_latency_nanos
                .saturating_add(u64::try_from(latency.as_nanos()).unwrap_or(u64::MAX));
        }
        if let Some(delay) = inj.quic_datagram_delay {
            use crate::transport::demux::classify;
            use crate::transport::metrics::DemuxClass;
            if classify(datagram) == DemuxClass::Quic {
                return PacketDeliveryDecision::DelayedDelivery(delay.saturating_add(latency));
            }
        }
        if let Some(delay) = inj.udp_intro_delay {
            if crate::transport::demux::is_legacy_intro(datagram) {
                return PacketDeliveryDecision::DelayedDelivery(delay.saturating_add(latency));
            }
        }
        if !latency.is_zero() {
            return PacketDeliveryDecision::DelayedDelivery(latency);
        }
    }
    PacketDeliveryDecision::Deliver
}

/// Result of a controlled simulation, including topology snapshots.
///
/// This struct captures the simulation result along with topology snapshots
/// taken at the end of the simulation (before cleanup). This allows tests
/// to validate subscription topology after the simulation completes.
#[cfg(any(test, feature = "testing", feature = "simulation_tests"))]
pub struct ControlledSimulationResult {
    /// The Turmoil simulation result
    pub turmoil_result: turmoil::Result,
    /// Topology snapshots captured at the end of simulation
    pub topology_snapshots: Vec<crate::ring::topology_registry::TopologySnapshot>,
    /// Shared storage handles for each node, keyed by NodeLabel.
    /// These are clones of the Arc-backed storages passed into Turmoil,
    /// so they reflect all state stored during the simulation.
    pub node_storages: HashMap<NodeLabel, crate::wasm_runtime::MockStateStorage>,
    /// Live `Arc<Ring>` for each node that started, keyed by NodeLabel.
    /// Captured via the `shared_ring` slots so governance sim tests can
    /// read `ring.contract_ban_list.is_banned(..)` after the simulation
    /// (the `SimNetwork` itself is consumed by `run_controlled_simulation`).
    /// Only present under `cfg(test)`/`testing`.
    ///
    /// `allow(dead_code)`: read only by the `cfg(test)` governance e2e
    /// module, so non-test builds with the `testing` feature see it unused.
    #[cfg(any(test, feature = "testing"))]
    #[allow(dead_code)]
    pub(crate) node_rings: HashMap<NodeLabel, Arc<crate::ring::Ring>>,
    /// Per-peer subscription-renewal metrics captured at the end of the
    /// simulation, keyed by socket address. Captured here (before the
    /// `SimNetwork` is dropped, which clears the registry) so renewal-storm
    /// tests can read `wire_attempts` / `terminus_satisfied` after the run
    /// returns. See `crate::ring::topology_registry::RenewalMetrics` (#4440).
    pub renewal_metrics:
        HashMap<std::net::SocketAddr, crate::ring::topology_registry::RenewalMetrics>,
    /// Number of packets DROPPED because their source or destination was a
    /// crashed node (`SimOperation::CrashNode`), captured from the fault
    /// injector's `stats.messages_dropped_crash` before the `SimNetwork` is
    /// dropped. A discriminating signal that a scripted crash actually took
    /// effect: it is `> 0` only if a crash was scheduled AND real traffic
    /// to/from the crashed node was subsequently blocked. `0` when no crash was
    /// scheduled. See #4642 piece F.
    pub crash_packets_dropped: u64,
    /// Per-peer count of WASM `summarize_state` invocations (summary-cache
    /// SLOW-path misses) captured at the end of the run, keyed by socket
    /// address. Captured here (before the `SimNetwork` is dropped, which clears
    /// the registry) so the every-hop-placement summarize-storm falsifier can
    /// assert this stays flat as the hosted set / neighbor overlap grows. A
    /// cache hit does NOT increment, so a working cache keeps this proportional
    /// to the state-change rate, not to hosted-set size. See
    /// `crate::ring::topology_registry::record_summarize_wasm_call` (#4440, spec
    /// step 8).
    pub summarize_wasm_calls: HashMap<std::net::SocketAddr, u64>,
    /// Zombie-transport sweep observations, keyed by (sweeping node address,
    /// remote transport address), captured before the registry is cleared.
    /// See `crate::ring::topology_registry::ZombieSweepObservation` (#5654).
    pub zombie_sweep_observations: HashMap<
        (std::net::SocketAddr, std::net::SocketAddr),
        crate::ring::topology_registry::ZombieSweepObservation,
    >,
    /// How the join-convergence barrier ended, when the test asked for one
    /// (`wait_for_join_convergence_before_ops`); `None` otherwise. Lets a test
    /// fail when its operations started against a partly-formed network
    /// instead of only logging it.
    pub join_convergence: Option<JoinConvergence>,
    /// How the link barrier ended, when the test asked for one
    /// (`wait_for_links_before_ops`); `None` otherwise.
    pub link_wait: Option<LinkWait>,
    /// Ring-connection counts recorded at the virtual times the test asked
    /// for (`with_connection_count_probes`), in time order; empty otherwise.
    pub connection_count_probes: Vec<ConnectionCountProbe>,
}

/// Every started node's established ring-connection count at one virtual time
/// of a controlled simulation. A node that has not started yet (no live Ring)
/// is absent from `counts`.
#[cfg(any(test, feature = "testing", feature = "simulation_tests"))]
#[derive(Debug, Clone)]
pub struct ConnectionCountProbe {
    /// Virtual time since the simulation started.
    pub at: Duration,
    pub counts: HashMap<NodeLabel, usize>,
}

/// How a controlled simulation's link barrier ended.
#[cfg(any(test, feature = "testing", feature = "simulation_tests"))]
#[derive(Debug, Clone)]
pub struct LinkWait {
    /// Virtual time the barrier waited.
    pub waited: Duration,
    /// Links still missing when it ended; empty when every link formed, in
    /// which case the scheduled operations ran.
    pub missing: Vec<(NodeLabel, NodeLabel)>,
}

#[cfg(any(test, feature = "testing", feature = "simulation_tests"))]
impl LinkWait {
    /// Panics naming the missing links unless every link formed.
    #[track_caller]
    pub fn assert_formed(&self) {
        assert!(
            self.missing.is_empty(),
            "precondition: these ring links did not form within {:?}, so no \
             operation ran: {}",
            self.waited,
            self.missing
                .iter()
                .map(|(a, b)| format!("{a} <-> {b}"))
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
}

/// How a controlled simulation's join-convergence barrier ended.
#[cfg(any(test, feature = "testing", feature = "simulation_tests"))]
#[derive(Debug, Clone, Copy)]
pub struct JoinConvergence {
    /// Whether the target fraction of peers had joined before the cap.
    pub reached: bool,
    /// Virtual time the barrier waited (after the client's initial 3 s).
    pub waited: Duration,
    /// Peers joined when the barrier ended, and the target.
    pub joined: usize,
    pub target: usize,
}

#[cfg(any(test, feature = "testing"))]
impl ControlledSimulationResult {
    /// Whether `label`'s node was hosting `key` in its live Ring at the end of
    /// the simulation.
    ///
    /// Reads the per-node `Ring` captured via the `shared_ring` slots, so it
    /// reflects `ring.is_hosting_contract` exactly (not a storage proxy). Used
    /// by placement/migration tests to assert a contract has migrated onto a
    /// given peer. Returns `false` if the node never started or never published
    /// its Ring.
    pub fn is_node_hosting(&self, label: &NodeLabel, key: &ContractKey) -> bool {
        self.node_rings
            .get(label)
            .is_some_and(|ring| ring.is_hosting_contract(key))
    }

    /// `label`'s established ring-connection count at the end of the run, read
    /// from its live Ring, or `None` if the node never published its Ring.
    pub fn node_connection_count(&self, label: &NodeLabel) -> Option<usize> {
        self.node_rings
            .get(label)
            .map(|ring| ring.connection_manager.connection_count())
    }

    /// `(failures, successes)` route events ingested by `label`'s router over
    /// the whole run, or `None` if the node never published its Ring (#5657).
    /// Cumulative, unlike the router's 500-event estimator windows.
    pub fn node_route_outcome_totals(&self, label: &NodeLabel) -> Option<(u64, u64)> {
        self.node_rings.get(label).map(|ring| {
            let totals = ring.router.read().outcome_totals();
            (totals.failures, totals.successes)
        })
    }

    /// `(not_found, timeout, send_failure)` route failure labels `label`'s
    /// node fed its router, by cause, or `None` if the node never published
    /// its Ring (#5657).
    pub fn node_route_failure_causes(&self, label: &NodeLabel) -> Option<(u64, u64, u64)> {
        self.node_rings
            .get(label)
            .map(|ring| ring.route_failure_cause_counts())
    }

    /// Ambiguous NotFounds `label`'s node dropped untrained, or `None` if the
    /// node never published its Ring (#5657).
    pub fn node_untrained_not_founds(&self, label: &NodeLabel) -> Option<u64> {
        self.node_rings
            .get(label)
            .map(|ring| ring.untrained_not_found_count())
    }

    /// `(failures, successes)` route events summed over every node's router
    /// (#5657). See [`Self::node_route_outcome_totals`].
    pub fn aggregate_route_outcome_totals(&self) -> (u64, u64) {
        self.node_rings
            .values()
            .map(|ring| ring.router.read().outcome_totals())
            .fold((0, 0), |(f, s), t| (f + t.failures, s + t.successes))
    }

    /// The protocol version `label`'s node had recorded for the peer at `addr`
    /// at the end of the run, or `None` if it never learned one (#5161).
    ///
    /// Reads the same `ConnectionManager` mirror the production emission gates
    /// read, so it answers the question those gates ask rather than a proxy for
    /// it. `None` when the node never published its Ring.
    pub fn node_recorded_remote_version(
        &self,
        label: &NodeLabel,
        addr: SocketAddr,
    ) -> Option<(u8, u8, u16)> {
        self.node_rings
            .get(label)
            .and_then(|ring| ring.connection_manager.remote_version(addr))
    }

    /// Whether `label`'s node would emit the hash-first summary encoding to the
    /// peer at `addr` — i.e. whether that link passes the version gate (#4965).
    ///
    /// The end-to-end consequence of #5161 on a node->gateway link: before the
    /// version-carrying ack this could never be true from the node's side, so
    /// the node answered every anti-entropy exchange with full summary bytes.
    /// `false` when the node never published its Ring.
    pub fn node_supports_hash_first_summaries(&self, label: &NodeLabel, addr: SocketAddr) -> bool {
        self.node_rings
            .get(label)
            .is_some_and(|ring| ring.connection_manager.supports_hash_first_summaries(addr))
    }

    /// Number of contracts `label`'s node held in its hosting cache at the end
    /// of the run (its "cache size"). Returns 0 if the node never published its
    /// Ring. See [`Ring::hosting_contracts_count`](crate::ring::Ring::hosting_contracts_count).
    pub fn node_hosting_count(&self, label: &NodeLabel) -> usize {
        self.node_rings
            .get(label)
            .map(|ring| ring.hosting_contracts_count())
            .unwrap_or(0)
    }

    /// Hosting snapshot for `label`'s node at the end of the run (`None` when
    /// the node never published its Ring).
    pub fn node_hosting_snapshot(
        &self,
        label: &NodeLabel,
    ) -> Option<crate::node::network_status::HostingSnapshot> {
        self.node_rings
            .get(label)
            .map(|ring| ring.dashboard_hosting_snapshot())
    }

    /// Number of contracts `label`'s node had a downstream subscriber for while
    /// not hosting them, at the end of the run (0 is correct). `None` when the
    /// node never published its Ring. See
    /// [`Ring::in_use_unhosted_count`](crate::ring::Ring::in_use_unhosted_count).
    pub fn node_in_use_unhosted_count(&self, label: &NodeLabel) -> Option<u64> {
        self.node_rings
            .get(label)
            .map(|ring| ring.in_use_unhosted_count())
    }

    /// Number of active network subscription leases `label`'s node held at the
    /// end of the run. Returns 0 if the node never published its Ring. See
    /// [`Ring::active_subscription_count`](crate::ring::Ring::active_subscription_count).
    pub fn node_subscription_count(&self, label: &NodeLabel) -> usize {
        self.node_rings
            .get(label)
            .map(|ring| ring.active_subscription_count())
            .unwrap_or(0)
    }

    /// Number of contracts `label`'s node had *real demand* for (local client
    /// or downstream subscriber, EXCLUDING cache-only hosting) at the end of the
    /// run. This is the denominator for the #3763 no-storm assertion — see
    /// [`Ring::active_demand_count`](crate::ring::Ring::active_demand_count).
    ///
    /// Returns `None` when the count is UNMEASURABLE — the node never published
    /// its Ring, or its `OpManager` was detached (startup/shutdown). A no-storm
    /// assertion MUST distinguish `None` (unmeasurable) from `Some(0)`
    /// ("attached, genuinely no demand"): treating a torn-down node's `None` as
    /// `0` would let a real storm read as "no demand" and pass falsely. Callers
    /// that only log can `{:?}` it; callers that assert should handle `None`
    /// explicitly (e.g. skip the node, or fail if a measurement was required).
    pub fn node_active_demand_count(&self, label: &NodeLabel) -> Option<usize> {
        self.node_rings
            .get(label)
            .and_then(|ring| ring.active_demand_count())
    }

    /// Number of upstream peers `label`'s node recorded for `key` (its parents
    /// in the subscription tree) at the end of the run. Used by re-subscribe
    /// tests (#4642 piece F) to assert a KNOWN subscriber→upstream edge. See
    /// [`Ring::upstream_interest_count`](crate::ring::Ring::upstream_interest_count).
    ///
    /// Returns `None` when unmeasurable (node never published its Ring, or its
    /// `OpManager` was detached) — distinct from `Some(0)` ("attached, no
    /// upstream edge recorded"). A piece-F re-root assertion must not read a
    /// detached node's `None` as "edge gone".
    pub fn node_upstream_count(&self, label: &NodeLabel, key: &ContractKey) -> Option<usize> {
        self.node_rings
            .get(label)
            .and_then(|ring| ring.upstream_interest_count(key))
    }

    /// Labels of every node whose live Ring was captured (started and published
    /// its Ring). Handy for iterating per-node assertions.
    pub fn captured_node_labels(&self) -> Vec<NodeLabel> {
        self.node_rings.keys().cloned().collect()
    }

    /// Number of open ring connections `label`'s node held at the end of the run.
    /// Returns 0 if the node never published its Ring. Used by the serve-DURING
    /// falsifier to confirm the serving node was CONNECTED (so a local serve is
    /// attributable to serve-DURING interest, not the isolated-node fallback).
    pub fn node_open_connections(&self, label: &NodeLabel) -> usize {
        self.node_rings
            .get(label)
            .map(|ring| ring.open_connections())
            .unwrap_or(0)
    }

    /// Ring locations (as `f64`) of `label`'s connected neighbors at the end of
    /// the run, read from the captured live `Ring`'s connection manager. Empty
    /// if the node never published its Ring. Used by the nearest-neighbor
    /// findability experiment to premise-check that the guaranteed
    /// successor/predecessor edges actually formed. Only present under
    /// `cfg(test)`/`testing`.
    #[cfg(any(test, feature = "testing"))]
    pub fn node_neighbor_locations(&self, label: &NodeLabel) -> Vec<f64> {
        self.node_rings
            .get(label)
            .map(|ring| {
                ring.connection_manager
                    .get_connections_by_location()
                    .keys()
                    .map(|loc| loc.as_f64())
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Whether `label`'s node held a ring connection to `other`'s address at
    /// the end of the run. `false` if either node is unknown or never
    /// published its Ring.
    #[cfg(any(test, feature = "testing"))]
    pub fn node_is_connected_to(&self, label: &NodeLabel, other: &NodeLabel) -> bool {
        let Some(addr) = self
            .node_rings
            .get(other)
            .and_then(|ring| ring.connection_manager.get_own_addr())
        else {
            return false;
        };
        self.node_rings
            .get(label)
            .is_some_and(|ring| ring.connection_manager.get_peer_by_addr(addr).is_some())
    }

    /// Timeout route-failure labels `label`'s node recorded as the originator
    /// of an operation, excluding those it recorded while relaying other
    /// nodes' operations. `None` if the node never published its Ring (#5660).
    #[cfg(any(test, feature = "testing"))]
    pub fn node_originator_route_timeouts(&self, label: &NodeLabel) -> Option<u64> {
        self.node_rings
            .get(label)
            .map(|ring| ring.originator_route_timeout_count())
    }

    /// Whether `label`'s node counted recent local client access for `key` at
    /// the end of the run (the demand signal a GET or PUT by its own client
    /// sets). Returns `false` if the node never published its Ring. Used to
    /// check that a fetch with no client behind it did not manufacture local
    /// demand (#5846).
    pub fn node_has_recent_local_client_access(
        &self,
        label: &NodeLabel,
        key: &ContractKey,
    ) -> bool {
        self.node_rings
            .get(label)
            .is_some_and(|ring| ring.has_recent_local_client_access(key))
    }

    /// Whether `label`'s node was actively receiving updates for `key` (has a
    /// live network/client subscription keeping the copy fresh) at the end of the
    /// run. Returns `false` if the node never published its Ring. The serve-DURING
    /// falsifier asserts this is `false` for a demandless copy, so the local serve
    /// is attributable to `has_local_interest`, not an active subscription.
    pub fn node_is_receiving_updates(&self, label: &NodeLabel, key: &ContractKey) -> bool {
        self.node_rings
            .get(label)
            .is_some_and(|ring| ring.is_receiving_updates(key))
    }

    /// Number of client GETs `label`'s node answered from local hosted state (A3
    /// serve-DURING hit counter). Returns 0 if the node never published its Ring.
    /// See [`Ring::local_get_serves`](crate::ring::Ring::local_get_serves).
    pub fn node_local_get_serves(&self, label: &NodeLabel) -> u64 {
        self.node_rings
            .get(label)
            .map(|ring| ring.local_get_serves())
            .unwrap_or(0)
    }

    /// Number of client GETs `label`'s node routed to the network (A3 forward/miss
    /// counter). Returns 0 if the node never published its Ring. The serve-DURING
    /// falsifier asserts this stays 0 for a demandless-copy GET (never went dark).
    /// See [`Ring::local_get_forwards`](crate::ring::Ring::local_get_forwards).
    pub fn node_local_get_forwards(&self, label: &NodeLabel) -> u64 {
        self.node_rings
            .get(label)
            .map(|ring| ring.local_get_forwards())
            .unwrap_or(0)
    }

    /// Subscription-renewal metrics for the peer at `addr` (captured before the
    /// `SimNetwork` was dropped). Returns `RenewalMetrics::default()` (all zero)
    /// if the peer recorded no renewal activity. See #4440.
    pub fn renewal_metrics_for(
        &self,
        addr: &std::net::SocketAddr,
    ) -> crate::ring::topology_registry::RenewalMetrics {
        self.renewal_metrics.get(addr).copied().unwrap_or_default()
    }

    /// Sum of the renewal metrics across every peer in the simulation. See #4440.
    pub fn aggregate_renewal_metrics(&self) -> crate::ring::topology_registry::RenewalMetrics {
        self.renewal_metrics.values().fold(
            crate::ring::topology_registry::RenewalMetrics::default(),
            |mut acc, m| {
                acc.wire_attempts += m.wire_attempts;
                acc.terminus_satisfied += m.terminus_satisfied;
                // Per-node peak → aggregate as the max across peers.
                acc.max_cycle_batch = acc.max_cycle_batch.max(m.max_cycle_batch);
                acc.max_reroot_batch = acc.max_reroot_batch.max(m.max_reroot_batch);
                acc
            },
        )
    }

    /// Number of packets dropped because a `SimOperation::CrashNode` marked
    /// their source or destination crashed. `> 0` proves a scripted crash
    /// actually blocked real traffic (discriminating signal for piece-F crash
    /// tests); `0` when no crash was scheduled. See #4642 piece F.
    pub fn crash_packets_dropped(&self) -> u64 {
        self.crash_packets_dropped
    }

    /// WASM `summarize_state` invocations (summary-cache misses) recorded for
    /// the peer at `addr`. `0` if the peer ran none. See #4440 / spec step 8.
    pub fn summarize_wasm_calls_for(&self, addr: &std::net::SocketAddr) -> u64 {
        self.summarize_wasm_calls.get(addr).copied().unwrap_or(0)
    }

    /// Total WASM `summarize_state` invocations across every peer in the run.
    ///
    /// This is the every-hop summarize-storm falsifier's primary signal: it must
    /// stay proportional to the contract STATE-CHANGE count, NOT to hosted-set
    /// size or neighbor overlap. If it grows with the number of shared hosted
    /// contracts × neighbors, the state-hash summary cache is not covering
    /// every-hop load and the #4440 storm has re-armed.
    pub fn total_summarize_wasm_calls(&self) -> u64 {
        self.summarize_wasm_calls.values().copied().sum()
    }

    /// How many times `sweeper`'s zombie sweep found the transport from `remote`
    /// never promoted to its ring and old enough to be a zombie by age, and how
    /// many of those times it kept the transport because `remote` had sent a
    /// request recently. `(0, 0)` if never. See #5654.
    pub fn zombie_sweep_counts(
        &self,
        sweeper: std::net::SocketAddr,
        remote: std::net::SocketAddr,
    ) -> (u64, u64) {
        self.zombie_sweep_observations
            .get(&(sweeper, remote))
            .map(|o| (o.past_age_threshold, o.kept_for_link_use))
            .unwrap_or((0, 0))
    }

    /// The single peer's peak WASM-summarize count — the worst per-node
    /// summarize load any peer bore during the run.
    pub fn max_summarize_wasm_calls(&self) -> u64 {
        self.summarize_wasm_calls
            .values()
            .copied()
            .max()
            .unwrap_or(0)
    }
}

#[derive(PartialEq, Eq, Hash, Clone, PartialOrd, Ord, Debug)]
pub struct NodeLabel(Arc<str>);

impl NodeLabel {
    /// Creates a gateway label for a network.
    pub fn gateway(network_name: &str, id: usize) -> Self {
        Self(format!("{network_name}-gateway-{id}").into())
    }

    /// Creates a regular node label for a network.
    pub fn node(network_name: &str, id: usize) -> Self {
        Self(format!("{network_name}-node-{id}").into())
    }

    /// Returns true if this is a gateway label.
    pub fn is_gateway(&self) -> bool {
        self.role() == Some("gateway")
    }

    /// Returns true if this is a regular node label.
    pub fn is_node(&self) -> bool {
        self.role() == Some("node")
    }

    /// The role segment of `{network_name}-{gateway|node}-{id}` (or of
    /// `{gateway|node}-{id}`): the one before the numeric id. Read from the
    /// end, so a network name that itself contains "-gateway-" or "-node-"
    /// does not change any label's role.
    fn role(&self) -> Option<&str> {
        let mut parts = self.0.rsplitn(3, '-');
        let id = parts.next()?;
        id.parse::<usize>().ok()?;
        parts.next()
    }

    pub fn number(&self) -> usize {
        // Label format is "{network_name}-{gateway|node}-{id}"
        // The number is always the last part after the final '-'
        self.0
            .rsplit('-')
            .next()
            .expect("should have a number part")
            .parse::<usize>()
            .expect("last part should be a number")
    }
}

impl std::fmt::Display for NodeLabel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::ops::Deref for NodeLabel {
    type Target = str;

    fn deref(&self) -> &Self::Target {
        self.0.deref()
    }
}

impl<'a> From<&'a str> for NodeLabel {
    fn from(value: &'a str) -> Self {
        assert!(value.starts_with("gateway-") || value.starts_with("node-"));
        let mut parts = value.split('-');
        assert!(parts.next().is_some());
        assert!(
            parts
                .next()
                .map(|s| s.parse::<u16>())
                .transpose()
                .expect("should be an u16")
                .is_some()
        );
        assert!(parts.next().is_none());
        Self(value.to_string().into())
    }
}

#[derive(Clone)]
pub(crate) struct GatewayConfig {
    #[allow(dead_code)]
    label: NodeLabel,
    peer_key_location: PeerKeyLocation,
    location: Location,
}

/// Summary of a network event for deterministic comparison.
///
/// Excludes timestamps which vary between runs.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct EventSummary {
    pub tx: crate::message::Transaction,
    pub peer_addr: std::net::SocketAddr,
    /// String representation of the event kind for sorting
    pub event_kind_name: String,
    /// Contract key if this event involves a contract operation
    pub contract_key: Option<String>,
    /// State hash if this event includes state (Put/Update success/broadcast)
    pub state_hash: Option<String>,
    /// Full debug representation of the event (for backwards compatibility)
    pub event_detail: String,
}

/// A stream of events for simulation testing.
///
/// `EventChain` provides a `Stream` of events that drive user interactions in
/// the simulated network.
///
/// # Ownership and Cleanup
///
/// There are two ways to obtain an `EventChain`:
///
/// 1. **`event_chain(&mut sim)`** - Borrows from `SimNetwork`. The `SimNetwork`
///    retains ownership of labels and handles cleanup on drop. The `EventChain`
///    is created with `clean_up_tmp_dirs = false`.
///
/// 2. **`into_event_chain(sim)`** - Consumes `SimNetwork`. The `EventChain` takes
///    ownership of labels and handles cleanup on drop. The `EventChain` is created
///    with `clean_up_tmp_dirs` set to whatever `SimNetwork` had.
///
/// This design allows tests to either retain access to `SimNetwork` for verification
/// methods, or to release it for simpler cleanup.
pub struct EventChain<S = watch::Sender<(EventId, TransportPublicKey)>> {
    labels: Vec<(NodeLabel, TransportPublicKey)>,
    user_ev_controller: S,
    total_events: u32,
    count: u32,
    rng: rand::rngs::SmallRng,
    /// Whether this EventChain is responsible for cleaning up temp directories.
    /// Set to `true` when created via `into_event_chain()` (consuming SimNetwork),
    /// `false` when created via `event_chain()` (borrowing from SimNetwork).
    clean_up_tmp_dirs: bool,
    choice: Option<TransportPublicKey>,
}

impl<S> EventChain<S> {
    pub fn new(
        labels: Vec<(NodeLabel, TransportPublicKey)>,
        user_ev_controller: S,
        total_events: u32,
        clean_up_tmp_dirs: bool,
    ) -> Self {
        const SEED: u64 = 0xdeadbeef;
        EventChain {
            labels,
            user_ev_controller,
            total_events,
            count: 0,
            rng: rand::rngs::SmallRng::seed_from_u64(SEED),
            clean_up_tmp_dirs,
            choice: None,
        }
    }

    fn increment_count(self: Pin<&mut Self>) {
        // SAFETY: We only modify `count` (a non-address-sensitive `usize` field)
        // through the pinned reference; the EventChain itself is not moved.
        unsafe {
            let this = self.get_unchecked_mut();
            this.count += 1;
        }
    }

    fn choose_peer(self: Pin<&mut Self>) -> TransportPublicKey {
        // SAFETY: We access `choice`, `rng`, and `labels` by mutable reference
        // without moving the EventChain out of its pinned location.
        let this = unsafe { self.get_unchecked_mut() };
        if let Some(id) = this.choice.take() {
            return id;
        }
        let rng = &mut this.rng;
        let labels = &mut this.labels;
        let (_, id) = labels.choose(rng).expect("not empty");
        id.clone()
    }

    fn set_choice(self: Pin<&mut Self>, id: TransportPublicKey) {
        // SAFETY: We only write to the `choice` field without moving the
        // pinned EventChain itself.
        let this = unsafe { self.get_unchecked_mut() };
        this.choice = Some(id);
    }
}

trait EventSender {
    fn send(
        &self,
        cx: &mut std::task::Context<'_>,
        value: (EventId, TransportPublicKey),
    ) -> std::task::Poll<Result<(), ()>>;
}

impl EventSender for mpsc::Sender<(EventId, TransportPublicKey)> {
    fn send(
        &self,
        cx: &mut std::task::Context<'_>,
        value: (EventId, TransportPublicKey),
    ) -> std::task::Poll<Result<(), ()>> {
        let f = self.send(value);
        futures::pin_mut!(f);
        f.poll(cx).map(|r| r.map_err(|_| ()))
    }
}

impl EventSender for watch::Sender<(EventId, TransportPublicKey)> {
    fn send(
        &self,
        _cx: &mut std::task::Context<'_>,
        value: (EventId, TransportPublicKey),
    ) -> std::task::Poll<Result<(), ()>> {
        match self.send(value) {
            Ok(_) => std::task::Poll::Ready(Ok(())),
            Err(_) => std::task::Poll::Ready(Err(())),
        }
    }
}

impl EventSender for broadcast::Sender<(EventId, TransportPublicKey)> {
    fn send(
        &self,
        _cx: &mut std::task::Context<'_>,
        value: (EventId, TransportPublicKey),
    ) -> std::task::Poll<Result<(), ()>> {
        match self.send(value) {
            Ok(_) => std::task::Poll::Ready(Ok(())),
            Err(_) => std::task::Poll::Ready(Err(())),
        }
    }
}

impl<S: EventSender> futures::stream::Stream for EventChain<S> {
    type Item = EventId;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        if self.count < self.total_events {
            let id = self.as_mut().choose_peer();
            match self
                .user_ev_controller
                .send(cx, (self.count, id.clone()))
                .map_err(|_| {
                    tracing::error!("peer controller should be alive, finishing event chain")
                }) {
                std::task::Poll::Ready(_) => {}
                std::task::Poll::Pending => {
                    self.as_mut().set_choice(id);
                    return std::task::Poll::Pending;
                }
            }
            self.as_mut().increment_count();
            std::task::Poll::Ready(Some(self.count))
        } else {
            std::task::Poll::Ready(None)
        }
    }
}

impl<S> Drop for EventChain<S> {
    fn drop(&mut self) {
        if self.clean_up_tmp_dirs {
            clean_up_tmp_dirs(self.labels.iter().map(|(l, _)| l));
        }
    }
}

/// A controlled event chain that triggers events in a specific sequence.
///
/// Unlike `EventChain` which randomly selects peers, `ControlledEventChain`
/// triggers events in the exact order specified, allowing deterministic testing.
pub struct ControlledEventChain {
    user_ev_controller: watch::Sender<(EventId, TransportPublicKey)>,
    /// Sequence of (EventId, NodeLabel) to trigger, in order
    event_sequence: Vec<(EventId, NodeLabel)>,
    /// Map from NodeLabel to TransportPublicKey
    label_to_key: HashMap<NodeLabel, TransportPublicKey>,
    /// Current position in the event sequence
    current_index: usize,
}

impl ControlledEventChain {
    /// Create a new controlled event chain.
    pub fn new(
        user_ev_controller: watch::Sender<(EventId, TransportPublicKey)>,
        event_sequence: Vec<(EventId, NodeLabel)>,
        label_to_key: HashMap<NodeLabel, TransportPublicKey>,
    ) -> Self {
        Self {
            user_ev_controller,
            event_sequence,
            label_to_key,
            current_index: 0,
        }
    }

    /// Trigger the next event in the sequence.
    ///
    /// Returns the EventId that was triggered, or None if all events have been triggered.
    pub fn trigger_next(&mut self) -> Option<EventId> {
        if self.current_index >= self.event_sequence.len() {
            return None;
        }

        let (event_id, label) = &self.event_sequence[self.current_index];
        let key = self
            .label_to_key
            .get(label)
            .expect("Label should exist in mapping");

        match self.user_ev_controller.send((*event_id, key.clone())) {
            Ok(()) => {
                self.current_index += 1;
                Some(*event_id)
            }
            Err(e) => {
                tracing::error!("Failed to send event {}: {:?}", event_id, e);
                None
            }
        }
    }

    /// Trigger all remaining events in sequence.
    ///
    /// Returns the number of events triggered.
    pub fn trigger_all(&mut self) -> usize {
        let mut count = 0;
        while self.trigger_next().is_some() {
            count += 1;
        }
        count
    }

    /// Returns true if all events have been triggered.
    pub fn is_complete(&self) -> bool {
        self.current_index >= self.event_sequence.len()
    }

    /// Returns the number of events remaining.
    pub fn remaining(&self) -> usize {
        self.event_sequence.len().saturating_sub(self.current_index)
    }
}

impl futures::stream::Stream for ControlledEventChain {
    type Item = EventId;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        match self.trigger_next() {
            Some(event_id) => std::task::Poll::Ready(Some(event_id)),
            None => std::task::Poll::Ready(None),
        }
    }
}

#[cfg(feature = "trace-ot")]
type DefaultRegistry = CombinedRegister<2>;

#[cfg(not(feature = "trace-ot"))]
type DefaultRegistry = TestEventListener;

/// How a startup-seeded contract is registered on its owning node.
///
/// Threads the distinction between the two seed primitives from
/// `run_controlled_simulation` down into [`in_memory::append_contracts`], which
/// runs at node startup. Both store the state locally with no network
/// propagation; they differ ONLY in the hosting/demand bookkeeping they install,
/// which is exactly what the serve-DURING gate keys on.
///
/// The variants are only ever constructed by `run_controlled_simulation`
/// (`#[cfg(any(test, feature = "testing"))]`), but `testing_impl` itself compiles
/// in every build (e.g. `trace-ot`), where `append_contracts` still matches on
/// this enum. So in a non-testing build the variants are legitimately never
/// constructed — allow dead_code there, keeping the lint live under testing.
#[cfg_attr(not(any(test, feature = "testing")), allow(dead_code))]
#[derive(Clone, Copy, Debug)]
pub(super) enum SeedMode {
    /// Genuine host WITH an active subscription (`SeedHostedContract`):
    /// `host_contract` + `ring.subscribe`, so `is_receiving_updates` is true.
    Subscribed,
    /// Demandless every-hop copy (`SeedDemandlessCopy`): `host_contract` +
    /// `register_local_hosting` (interest `hosting = true`), with NO subscription
    /// and NO prior local client access. This is the exact state a production
    /// every-hop GET/PUT store leaves on a RELAY hop (`is_hosting_contract` and
    /// `has_local_interest` true, `is_receiving_updates` false), which the
    /// serve-DURING originator gate (#4642 R3 piece C) must serve locally.
    Demandless,
}

pub(super) struct Builder<ER> {
    pub config: NodeConfig,
    contract_handler_name: String,
    event_register: ER,
    contracts: Vec<(ContractContainer, WrappedState, SeedMode)>,
    contract_subscribers: HashMap<ContractKey, Vec<PeerKeyLocation>>,
    /// Pre-formed ring connections injected at node startup, bypassing the
    /// organic CONNECT handshake. Each entry is a peer this node should already
    /// hold a direct ring connection to when its event loop starts. Drained by
    /// `run_node_with_{shared_storage,mock_wasm}` into
    /// `apply_preseeded_connections` (see that helper for the rationale).
    /// Populated by [`SimNetwork::preseed_direct_star`]; empty for every node by
    /// default, so this is a zero-cost no-op for all existing simulations.
    preseed_connections: Vec<PeerKeyLocation>,
    /// Seed for deterministic RNG in this node's transport layer
    pub rng_seed: u64,
    /// Network name for scoped fault injection
    pub network_name: String,
    /// Shared handle for capturing the live `ConnectionManager` after node start.
    pub shared_cm: Option<Arc<parking_lot::Mutex<Option<crate::ring::ConnectionManager>>>>,
    /// Shared handle for capturing the live `Arc<Ring>` after node start.
    /// Used by governance sim tests to observe per-node ban-list state
    /// (`ring.contract_ban_list.is_banned(..)`) without exposing the Ring
    /// on the public `RunningNode` surface. Mirrors `shared_cm`.
    pub shared_ring: Option<Arc<parking_lot::Mutex<Option<Arc<crate::ring::Ring>>>>>,
}

impl<ER: NetEventRegister> Builder<ER> {
    /// Builds an in-memory node. Does nothing upon construction.
    pub fn build(
        builder: NodeConfig,
        event_register: ER,
        contract_handler_name: String,
        rng_seed: u64,
        network_name: String,
    ) -> Builder<ER> {
        Builder {
            config: builder.clone(),
            contract_handler_name,
            event_register,
            contracts: Vec::new(),
            contract_subscribers: HashMap::new(),
            preseed_connections: Vec::new(),
            rng_seed,
            network_name,
            shared_cm: None,
            shared_ring: None,
        }
    }
}

/// Information about a running node, used for crash/restart operations.
#[derive(Debug)]
pub struct RunningNode {
    /// The label identifying this node
    pub label: NodeLabel,
    /// Socket address for fault injection
    pub addr: SocketAddr,
    /// Handle to abort the running task (AbortHandle can be cloned and used independently)
    pub abort_handle: tokio::task::AbortHandle,
}

/// Configuration saved for node restart.
///
/// When a node is started, its configuration is saved here so it can be
/// restarted with the same identity (keypair), location, and data directory.
#[derive(Clone)]
pub struct RestartableNodeConfig {
    /// The node's configuration (contains keypair, location, data dir, etc.)
    pub config: NodeConfig,
    /// The node label (reserved for future use in restart scenarios)
    #[allow(dead_code)]
    pub label: NodeLabel,
    /// Whether this is a gateway node
    pub is_gateway: bool,
    /// Gateway addresses to connect to (for non-gateway nodes)
    #[allow(dead_code)]
    pub gateway_configs: Vec<GatewayConfig>,
    /// Seed for deterministic RNG in this node's transport layer
    pub rng_seed: u64,
    /// Shared in-memory storage for contract state (persists across restarts)
    pub shared_storage: crate::wasm_runtime::MockStateStorage,
}

/// State for a node in the direct simulation runner, shared with the chaos driver.
#[cfg(any(test, feature = "testing"))]
struct DirectNodeState {
    label: NodeLabel,
    addr: SocketAddr,
    is_gateway: bool,
    permanently_dropped: bool,
}

/// Configuration for deterministic node churn (crash/restart) during simulation.
///
/// When enabled, a chaos driver task periodically crashes and restarts nodes
/// to test network resilience under churn conditions.
#[derive(Debug, Clone)]
pub struct ChurnConfig {
    /// Probability (0.0–1.0) that a non-gateway node is crashed each tick.
    pub crash_probability: f64,
    /// How often the chaos driver evaluates crashes.
    pub tick_interval: Duration,
    /// How long a crashed node stays down before restarting.
    pub recovery_delay: Duration,
    /// Maximum number of nodes crashed simultaneously.
    /// Defaults to 25% of non-gateway node count.
    pub max_simultaneous_crashes: Option<usize>,
    /// Fraction (0.0–1.0) of crashes that are permanent (no restart).
    pub permanent_crash_rate: f64,
    /// Time to wait before the chaos driver starts crashing nodes.
    pub warmup_delay: Duration,
}

impl Default for ChurnConfig {
    fn default() -> Self {
        Self {
            crash_probability: 0.1,
            tick_interval: Duration::from_secs(5),
            recovery_delay: Duration::from_secs(3),
            max_simultaneous_crashes: None,
            permanent_crash_rate: 0.05,
            warmup_delay: Duration::from_secs(5),
        }
    }
}

/// Derives a deterministic per-peer seed from a network's master seed and the
/// peer's index.
fn derive_peer_seed(master_seed: u64, peer_index: usize) -> u64 {
    // Use a simple but effective mixing function
    let mut seed = master_seed;
    seed = seed.wrapping_add(peer_index as u64);
    seed ^= seed >> 33;
    seed = seed.wrapping_mul(0xff51afd7ed558ccd);
    seed ^= seed >> 33;
    seed = seed.wrapping_mul(0xc4ceb9fe1a85ec53);
    seed ^= seed >> 33;
    seed
}

/// The share of joins a default simulation decides native: this release's
/// [`QUIC_NATIVE_PERCENT`](crate::operations::connect::native::QUIC_NATIVE_PERCENT),
/// what production runs. With the version ack (#5161) on, as it is by
/// default, a default simulation decides that share of its connects native;
/// `test_simulation_with_the_version_ack_connects_natively` pins the
/// behaviour.
pub(crate) const SIM_NATIVE_CONNECT_PERCENT: u8 =
    crate::operations::connect::native::QUIC_NATIVE_PERCENT;
/// The share of joiner-gateway pairs a default simulation dials native first:
/// this release's
/// [`GATEWAY_NATIVE_JOIN_PERCENT`](crate::operations::connect::native::GATEWAY_NATIVE_JOIN_PERCENT).
pub(crate) const SIM_NATIVE_GATEWAY_JOIN_PERCENT: u8 =
    crate::operations::connect::native::GATEWAY_NATIVE_JOIN_PERCENT;
/// Whether a default simulation marks every gateway native in its nodes'
/// gateway lists, as the published index marks a gateway that admits native
/// joins. Without the mark no joiner dials a gateway natively, whatever
/// [`SIM_NATIVE_GATEWAY_JOIN_PERCENT`] is. On: simulations run the network
/// as it will be once the index marks gateways (the native gateway join
/// trial, then UDP removal), so joiners try a native gateway join first.
/// The published index today marks no gateway, so the field still joins
/// every gateway over UDP; `SimNetwork::with_unmarked_gateways` runs that
/// shape, for a test whose premise is a UDP gateway join (#6492).
pub(crate) const SIM_GATEWAYS_MARKED_NATIVE: bool = true;

/// Band of loopback ports [`SimNetwork`] derives peer ports from.
const SIM_PORT_BASE: u16 = 50000;
const SIM_PORT_RANGE: u16 = 10000;
const _: () = assert!(SIM_PORT_BASE as u32 + SIM_PORT_RANGE as u32 <= u16::MAX as u32 + 1);

/// The port derived from `peer_seed`, or, if `taken` holds it, the next port
/// after it (wrapping within the band) that `taken` does not hold.
fn next_free_sim_port(peer_seed: u64, taken: &HashSet<u16>) -> u16 {
    let range = u64::from(SIM_PORT_RANGE);
    let derived = peer_seed % range;
    (0..range)
        .map(|step| SIM_PORT_BASE + ((derived + step) % range) as u16)
        .find(|port| !taken.contains(port))
        .unwrap_or_else(|| panic!("more than {SIM_PORT_RANGE} simulated peers in one network"))
}

/// For each target ring location, find a distinct IPv6-loopback port whose
/// `Location::from_address((::1, port))` is closest (in ring distance) to that
/// target. Used by [`SimNetwork::new_with_node_locations`] and
/// [`SimNetwork::new_with_peer_locations`] to place peers at chosen locations
/// without decoupling a peer's advertised location from its address-derived
/// one.
///
/// Ports are unique across the returned vector (a port already chosen for an
/// earlier target is skipped for later targets), so the resulting peers occupy
/// distinct addresses. The achieved location for each target is the closest
/// available port's location — approximate (ports are discrete) but fully
/// deterministic. Read the achieved locations back with
/// [`SimNetwork::get_peer_locations`].
///
/// The search range ends below `SIM_PORT_BASE`, the band used by
/// `SimNetwork::allocate_deterministic_port`, so explicit ports never collide
/// with the default-path derived ports.
pub fn loopback_ports_for_locations(targets: &[f64]) -> Vec<u16> {
    use std::collections::HashSet;
    const SEARCH_RANGE: std::ops::RangeInclusive<u16> = 1024..=(SIM_PORT_BASE - 1);
    let mut used: HashSet<u16> = HashSet::new();
    let mut out = Vec::with_capacity(targets.len());
    for &target in targets {
        let mut best_port = *SEARCH_RANGE.start();
        let mut best_dist = f64::INFINITY;
        for port in SEARCH_RANGE {
            if used.contains(&port) {
                continue;
            }
            let addr: SocketAddr = (Ipv6Addr::LOCALHOST, port).into();
            let loc = Location::from_address(&addr).as_f64();
            let raw = (loc - target).abs();
            let dist = raw.min(1.0 - raw); // ring distance
            if dist < best_dist {
                best_dist = dist;
                best_port = port;
            }
        }
        used.insert(best_port);
        out.push(best_port);
    }
    out
}

/// NATs for a simulated network ([`SimNetwork::new_with_nat`]): the
/// filtering class of each regular node, cycled, and how long a binding
/// lasts after its last refresh.
#[derive(Debug, Clone)]
pub struct SimNat {
    /// The filtering class of each regular node, in regular-node order,
    /// cycled when there are fewer classes than nodes.
    pub classes: Vec<crate::transport::nat_model::NatFiltering>,
    /// How long a binding lasts after its last refresh.
    pub lifetime: Duration,
}

impl SimNat {
    /// Every regular node behind a NAT of `filtering`, with the default
    /// binding lifetime.
    pub fn all(filtering: crate::transport::nat_model::NatFiltering) -> Self {
        Self {
            classes: vec![filtering],
            lifetime: crate::transport::nat_model::DEFAULT_BINDING_LIFETIME,
        }
    }
}

/// The address families of a simulated host ([`SimNetwork::new_with_families`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SimFamily {
    V4,
    V6,
    /// Both; the node is bound to, and known to the simulation by, its IPv4
    /// address.
    Dual,
}

/// A simulated in-memory network topology.
pub struct SimNetwork {
    name: String,
    clean_up_tmp_dirs: bool,
    labels: Vec<(NodeLabel, TransportPublicKey)>,
    pub(crate) event_listener: TestEventListener,
    user_ev_controller: Option<watch::Sender<(EventId, TransportPublicKey)>>,
    receiver_ch: watch::Receiver<(EventId, TransportPublicKey)>,
    number_of_gateways: usize,
    gateways: Vec<(Builder<DefaultRegistry>, GatewayConfig)>,
    number_of_nodes: usize,
    nodes: Vec<(Builder<DefaultRegistry>, NodeLabel)>,
    ring_max_htl: usize,
    rnd_if_htl_above: usize,
    max_connections: usize,
    min_connections: usize,
    start_backoff: Duration,
    /// Per-node virtual-time start delays for `run_controlled_simulation`,
    /// allowing late-joiner scenarios where early peers form a ring first.
    node_start_delays: HashMap<NodeLabel, Duration>,
    /// Master seed for deterministic RNG - used to derive per-peer seeds
    seed: u64,
    /// VirtualTime for deterministic simulation - always enabled
    virtual_time: VirtualTime,
    /// Running nodes indexed by label for crash/restart operations
    running_nodes: HashMap<NodeLabel, RunningNode>,
    /// Map from label to socket address for quick lookup
    node_addresses: HashMap<NodeLabel, SocketAddr>,
    /// Each node's state store, registered by `Self::run_simulation` so a
    /// convergence check can read what every node ACTUALLY holds at the end
    /// of the run. See [`FinalStateHandle`].
    final_states: FinalStateHandle,
    /// Saved configurations for node restart (preserved after crash)
    restartable_configs: HashMap<NodeLabel, RestartableNodeConfig>,
    /// All gateway configs (needed for restarting non-gateway nodes)
    all_gateway_configs: Vec<GatewayConfig>,
    /// Size threshold (bytes) above which streaming is used.
    /// Default: `None` → uses `usize::MAX` so tests don't stream unless explicitly opted in
    /// via `with_streaming_threshold()`. This preserves the pre-streaming-always-on behavior
    /// where simulation tests used inline messages for all payloads.
    pub streaming_threshold: Option<usize>,
    connection_managers: HashMap<NodeLabel, ConnectionManager>,
    /// When true, use `MockWasmRuntime` (production `ContractExecutor` code path)
    /// instead of `MockRuntime` (simplified hash-based merge).
    pub use_mock_wasm: bool,
    /// When true, the direct runner skips the long post-event convergence-polling
    /// loop and does only a brief fixed propagation settle instead.
    ///
    /// The direct runner normally polls for full state convergence for up to
    /// ~1800s of virtual time after the event phase (30 rounds × 60s, early-exit
    /// on convergence). That tail is advisory — the runner only logs a warning if
    /// convergence is never reached, it does not fail the simulation. For tests
    /// that analyze events produced *during* the event phase and never assert
    /// convergence (e.g. `test_interest_renewal`), running the full polling tail
    /// when the network happens not to converge adds up to 1800s of virtual time
    /// for no benefit, blowing the wall-clock budget and making the test time out
    /// in CI. The test crate sets this via `TestConfig::no_convergence_wait()` so
    /// such tests stay bounded regardless of whether the network converges.
    /// See #3792.
    pub skip_convergence_wait: bool,
    /// Optional churn (crash/restart) configuration for the chaos driver.
    churn_config: Option<ChurnConfig>,
    /// Optional pre-operation join-convergence barrier for
    /// `Self::run_controlled_simulation`. When
    /// `Some((min_fraction, max_wait))`, the controlled-event client waits —
    /// before firing any scheduled operation — until at least `min_fraction`
    /// of the network's peers have completed their network join, or `max_wait`
    /// virtual time elapses, whichever comes first. Join is detected via the
    /// topology-snapshot registry: a peer only registers a snapshot once its
    /// own address/location is established (`peer_ready`), so the count of
    /// distinct snapshot peers is a direct join tally (see
    /// `ring::register_topology_snapshots_periodically`, which `continue`s
    /// while `get_own_addr()` is `None`).
    ///
    /// `None` (default) preserves the historical behavior of firing operations
    /// after a fixed 3s warmup, racing topology formation. This barrier exists
    /// because a cold-start GET-reliability measurement must run against a
    /// FORMED network: with only the fixed warmup, higher-index nodes' one-shot,
    /// no-retry GETs fire before those nodes finish joining and are rejected
    /// with `PeerNotJoined`, so the metric conflates join speed with GET
    /// reliability. See `test_get_reliability_diagnostic`. Opt in via
    /// [`wait_for_join_convergence_before_ops`](Self::wait_for_join_convergence_before_ops).
    wait_for_join_before_ops: Option<(f64, Duration)>,
    /// Ring links that must all exist before any scheduled operation fires,
    /// and the most virtual time to wait for them. See
    /// [`wait_for_links_before_ops`](Self::wait_for_links_before_ops).
    wait_for_links_before_ops: Option<(Vec<(NodeLabel, NodeLabel)>, Duration)>,
    /// Virtual times at which `run_controlled_simulation` records every node's
    /// ring-connection count. See
    /// [`with_connection_count_probes`](Self::with_connection_count_probes).
    connection_count_probes: Vec<Duration>,
    /// Optional override for the delay the controlled-event client waits after
    /// triggering each scheduled operation before triggering the next one.
    /// `None` (default) uses the historical fixed 3s settle. A test whose
    /// operations complete quickly against an already-formed network (e.g. a
    /// read-only GET sweep behind `wait_for_join_convergence_before_ops`) can
    /// shrink this to avoid spending ~3s of virtual time — and the wall-clock
    /// to simulate it — per operation for work that finishes in milliseconds.
    /// Only affects regular client-request operations; special in-client ops
    /// (clock advance, crash/recover) keep their own fixed settle. See
    /// [`with_controlled_op_interval`](Self::with_controlled_op_interval).
    controlled_op_interval: Option<Duration>,
    /// Per-node summary-first PUT probe version-floor override (see
    /// [`SimNetwork::enable_summary_first_put`]). Mirrors
    /// `subscribe_hint_floor_override` exactly: defaults to
    /// `Some(SIM_MIGRATION_DISABLED_FLOOR)` (an unreachable floor) so the
    /// probe/dispatch cascade is FAIL-CLOSED — OFF — in every sim regardless
    /// of build version, and only a test that explicitly calls
    /// `enable_summary_first_put` gets summary-first PUT. Production is
    /// untouched: `NodeConfig::new` sets this to `None`, which resolves to
    /// the real `SUMMARY_FIRST_PUT_MIN_VERSION`.
    summary_first_put_floor_override: Option<(u8, u8, u16)>,
    /// Per-node hash-first summary version-floor override (#4965, see
    /// [`SimNetwork::enable_hash_first_summaries`]).
    ///
    /// **Defaults to `Some(SIM_MIGRATION_ENABLED_FLOOR)` — ON — which is the
    /// OPPOSITE of the two overrides above.** They gate behavioural cascades
    /// that pile load onto unrelated sims, so they fail closed. Hash-first
    /// only changes the ENCODING of the `Summaries` exchange that already
    /// runs in every sim, with identical convergence semantics, so ON by
    /// default costs unrelated sims nothing — and it is the only way the
    /// suite exercises the new wire path before the release that lifts the
    /// crate version over the production floor. Without it the first
    /// integration-level run of a Full-tier protocol change would be the
    /// release PR, where a red sim could not be attributed between the
    /// feature and the version bump.
    hash_first_summaries_floor_override: Option<(u8, u8, u16)>,
    /// Per-node version-carrying-ack version-floor override (#5161, see
    /// [`SimNetwork::enable_gateway_ack_version`]).
    ///
    /// **Defaults to `None`, the production floor**, so a node learns its
    /// gateway's version from the ack as production nodes do. The version it
    /// teaches is the input to every other `version_supports_*` gate, and
    /// native connects need it: with the ack off no pair connects natively,
    /// so the default used to run a transport production does not.
    /// [`SimNetwork::disable_gateway_ack_version`] turns it off for a test of
    /// the pre-#5161 behaviour, with the reason at the call site.
    ack_version_floor_override: Option<(u8, u8, u16)>,
    /// Per-node override for the originator-target-list version floor (#5147).
    ///
    /// Defaults to `SIM_MIGRATION_DISABLED_FLOOR` — OFF — grouping with
    /// `subscribe_hint_floor_override` and `summary_first_put_floor_override`
    /// rather than with `hash_first_summaries_floor_override`. Hash-first is ON
    /// by default because it changes only the ENCODING of an exchange with
    /// identical semantics. This one changes fan-out BEHAVIOUR: it removes
    /// peers from a broadcast. Defaulting it ON would silently alter the
    /// delivery graph under every sim that asserts on convergence or delivery
    /// counts, and a failure could not be attributed between that sim's own
    /// subject and this suppression. Tests that want it call
    /// [`enable_broadcast_target_list`](Self::enable_broadcast_target_list).
    broadcast_target_list_floor_override: Option<(u8, u8, u16)>,
    /// Override for [`NodeConfig::plumtree_floor_override`]. Defaults to `None`
    /// (production `PLUMTREE_MIN_VERSION`) so simulations exercise Plumtree live
    /// once the crate reaches `PLUMTREE_MIN_VERSION`. Isolated fan-out A/B tests
    /// (such as `#5147`) call [`disable_plumtree`](Self::disable_plumtree) so
    /// Plumtree pruning does not confound their flat-fanout control arm.
    plumtree_floor_override: Option<(u8, u8, u16)>,
    /// Override for [`NodeConfig::delta_summary_digest_floor_override`].
    /// Defaults to ON, like `hash_first_summaries_floor_override`: it changes
    /// how a delta broadcast names the sender's summary, not who gets one.
    /// Set with [`with_delta_summary_digest_floor`](Self::with_delta_summary_digest_floor).
    delta_summary_digest_floor_override: Option<(u8, u8, u16)>,
    /// Optional controllable hosting clock injected into every node's
    /// `HostingManager` (via `NodeConfig::hosting_time_source_override`). When
    /// set, hosting-cache TTL and subscription-lease eviction advance ONLY when
    /// the sim advances this clock — either directly (`hosting_clock()`) or, for
    /// mid-run control under the turmoil runner, via
    /// `SimOperation::AdvanceHostingClock`. Enables deterministic eviction sims
    /// (#4642 piece A). `None` → nodes use the default wall-clock time source.
    hosting_clock: Option<crate::util::time_source::SharedMockTimeSource>,
    /// Optional per-node hosting-cache byte budget (`max_hosting_storage`).
    /// When set, every node this network builds is given this budget instead of
    /// the capability-derived default, so a test can force cache pressure with a
    /// tiny budget and observe demand-driven eviction (#4642 piece A).
    hosting_budget_override: Option<u64>,
    /// Optional Tier-0 (unsubscribed) hosted-contract count bound override
    /// `(cap, hold_existing)` for every node this network builds
    /// ([`SimNetwork::with_tier0_count_cap`]).
    tier0_count_cap_override: Option<(u64, bool)>,
    /// Transient connection budget (`--transient-budget`) for every node this
    /// network builds, when set ([`SimNetwork::with_transient_budget`]).
    transient_budget_override: Option<usize>,
    /// Base interval of every node's connect-failure backoff, when set
    /// ([`SimNetwork::with_connect_backoff_base`]).
    connect_backoff_base_override: Option<Duration>,
    /// How often every node probes a gateway for its version, when set
    /// ([`SimNetwork::with_gateway_version_probe_interval`]).
    gateway_version_probe_interval_override: Option<Duration>,
    /// Per-node capture slots for the live `Arc<Ring>`, populated by
    /// `run_controlled_simulation` so governance sim tests can read each
    /// node's `contract_ban_list` after the simulation completes. Keyed by
    /// label; the inner `Option` is filled once the node's run loop reaches
    /// the `shared_ring` write in `run_node_with_{shared_storage,mock_wasm}`.
    ///
    /// `allow(dead_code)`: populated unconditionally in
    /// `run_controlled_simulation`, but only *read* in the
    /// `cfg(any(test, feature = "testing"))` `node_rings` extraction, so a
    /// production build (where `testing_impl` is still compiled) sees it
    /// as write-only.
    #[allow(dead_code)]
    shared_rings: HashMap<NodeLabel, Arc<parking_lot::Mutex<Option<Arc<crate::ring::Ring>>>>>,
    /// Optional explicit loopback ports for gateways, indexed by gateway order
    /// (`0..number_of_gateways`). Build via [`Self::new_with_peer_locations`].
    gateway_port_override: Option<Vec<u16>>,
    /// Optional explicit loopback ports for regular nodes, indexed by
    /// regular-node order (i.e. `node_no - number_of_gateways`). When present,
    /// `config_nodes` uses these instead of `allocate_deterministic_port`, which
    /// lets a test place nodes at chosen ring locations: a peer's location is
    /// `Location::from_address(&addr)`, a pure function of the loopback port, so
    /// choosing the port chooses the location *consistently* (the address-derived
    /// location and the advertised `own_location` stay equal, exactly as the
    /// default port path keeps them). Build via `new_with_node_locations` or
    /// `new_with_peer_locations`.
    node_port_override: Option<Vec<u16>>,
    /// QUIC datagram drop rules added by `drop_quic_datagrams_between`, kept
    /// here so replacing the fault injector (`with_fault_injection`,
    /// `clear_fault_injection`) carries them over.
    quic_datagram_drops: Vec<crate::simulation::QuicDatagramDrop>,
    /// How many fault injectors this network has installed. Each install
    /// replaces the previous injector and its counters.
    fault_injector_installs: u32,
    /// The injector this network installed last, to tell at drop time whether
    /// someone replaced it with `set_fault_injector`.
    installed_fault_injector:
        std::sync::Weak<std::sync::Mutex<crate::node::network_bridge::FaultInjectorState>>,
    /// QUIC datagram cuts added by `drop_quic_datagrams_between_after`. Their
    /// byte counts live in the fault injector; a replaced injector takes them
    /// over ([`Self::carry_quic_datagram_cuts`]).
    quic_datagram_cuts: Vec<crate::simulation::QuicDatagramCut>,
    /// See [`Self::delay_quic_datagrams`].
    quic_datagram_delay: Option<Duration>,
    /// See [`Self::delay_udp_intros`].
    udp_intro_delay: Option<Duration>,
    /// When `probe_quic_endpoints_at` asked for it: the virtual time at which
    /// `run_simulation_direct` sends each node a stranger's QUIC datagram,
    /// with the node and stranger addresses.
    quic_endpoint_probe: Option<(Duration, Vec<(SocketAddr, SocketAddr)>)>,
    /// NATs in front of the regular nodes, set by [`Self::new_with_nat`].
    /// With them, every node (gateways included) gets an address of its own
    /// ([`Self::sim_ip`]) rather than `[::1]`.
    nat: Option<SimNat>,
    /// The address families of the regular nodes, for a network where the two
    /// families are separate; `None` elsewhere.
    families: Option<Vec<SimFamily>>,
}

impl SimNetwork {
    /// Default seed for deterministic simulation
    pub const DEFAULT_SEED: u64 = 0xDEADBEEF_CAFEBABE;

    /// Sentinel version floor that pins an opt-in wire feature OFF in a
    /// simulation: an unreachable value above any real or simulated crate
    /// version. Used as the default floor for opt-in sim features (e.g.
    /// `summary_first_put`, `hash_first_summaries`).
    pub(crate) const SIM_MIGRATION_DISABLED_FLOOR: (u8, u8, u16) = (255, 255, 65535);

    /// Sentinel version floor that forces an opt-in wire feature ON in a
    /// simulation regardless of build version (every peer's version is
    /// `>= (0,0,0)`).
    pub(crate) const SIM_MIGRATION_ENABLED_FLOOR: (u8, u8, u16) = (0, 0, 0);

    #[allow(clippy::too_many_arguments)]
    pub async fn new(
        name: &str,
        gateways: usize,
        nodes: usize,
        ring_max_htl: usize,
        rnd_if_htl_above: usize,
        max_connections: usize,
        min_connections: usize,
        seed: u64,
    ) -> Self {
        Self::new_inner(
            name,
            gateways,
            nodes,
            ring_max_htl,
            rnd_if_htl_above,
            max_connections,
            min_connections,
            seed,
            None,
            None,
            None,
            None,
        )
        .await
    }

    /// Like [`new`](Self::new), but places each regular node at (approximately)
    /// a chosen ring location. `node_target_locations` is matched to regular
    /// nodes in order and must have exactly `nodes` entries.
    ///
    /// Locations are realised by choosing, for each target, a distinct loopback
    /// port whose `Location::from_address` is closest to the target (see
    /// [`loopback_ports_for_locations`]). The achieved locations are therefore
    /// approximate (discrete ports); read them back with [`get_peer_locations`]
    /// (gateways first, then regular nodes in order) and build the scenario
    /// around the actual values. Gateways keep their derived locations.
    #[allow(clippy::too_many_arguments)]
    pub async fn new_with_node_locations(
        name: &str,
        gateways: usize,
        nodes: usize,
        ring_max_htl: usize,
        rnd_if_htl_above: usize,
        max_connections: usize,
        min_connections: usize,
        seed: u64,
        node_target_locations: &[f64],
    ) -> Self {
        assert_eq!(
            node_target_locations.len(),
            nodes,
            "node_target_locations must have exactly `nodes` entries"
        );
        let ports = loopback_ports_for_locations(node_target_locations);
        Self::new_inner(
            name,
            gateways,
            nodes,
            ring_max_htl,
            rnd_if_htl_above,
            max_connections,
            min_connections,
            seed,
            None,
            Some(ports),
            None,
            None,
        )
        .await
    }

    /// Like [`new_with_node_locations`](Self::new_with_node_locations), but
    /// also places each gateway at a chosen ring location so a test's geometry
    /// does not depend on where a seed's random gateway happens to land.
    /// Gateway and regular-node ports are allocated in one pass so all peer
    /// addresses remain distinct.
    ///
    /// # Panics
    ///
    /// Panics if `gateway_target_locations` or `node_target_locations` is empty.
    #[allow(clippy::too_many_arguments)]
    pub async fn new_with_peer_locations(
        name: &str,
        ring_max_htl: usize,
        rnd_if_htl_above: usize,
        max_connections: usize,
        min_connections: usize,
        seed: u64,
        gateway_target_locations: &[f64],
        node_target_locations: &[f64],
    ) -> Self {
        let gateways = gateway_target_locations.len();
        let nodes = node_target_locations.len();
        assert!(gateways > 0, "should have at least one gateway");
        assert!(nodes > 0, "should have at least one node");
        let combined: Vec<f64> = gateway_target_locations
            .iter()
            .chain(node_target_locations.iter())
            .copied()
            .collect();
        let mut all_ports = loopback_ports_for_locations(&combined);
        let node_ports = all_ports.split_off(gateways);
        Self::new_inner(
            name,
            gateways,
            nodes,
            ring_max_htl,
            rnd_if_htl_above,
            max_connections,
            min_connections,
            seed,
            Some(all_ports),
            Some(node_ports),
            None,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn new_inner(
        name: &str,
        gateways: usize,
        nodes: usize,
        ring_max_htl: usize,
        rnd_if_htl_above: usize,
        max_connections: usize,
        min_connections: usize,
        seed: u64,
        gateway_port_override: Option<Vec<u16>>,
        node_port_override: Option<Vec<u16>>,
        nat: Option<SimNat>,
        families: Option<Vec<SimFamily>>,
    ) -> Self {
        assert!(nodes > 0);
        debug_assert!(
            nat.is_none() || (gateway_port_override.is_none() && node_port_override.is_none()),
            "loopback_ports_for_locations targets [::1]:port, incompatible with SimNat ULA IPs"
        );

        // Seed GlobalRng for deterministic location generation
        // This ensures Location::random() calls in config_gateways/config_nodes are deterministic
        GlobalRng::set_seed(seed);

        let (user_ev_controller, mut receiver_ch) =
            watch::channel((0, TransportKeypair::new().public().clone()));
        receiver_ch.borrow_and_update();

        // VirtualTime is always enabled for deterministic simulation
        let virtual_time = VirtualTime::new();

        // Register the VirtualTime for this network so SimulationSocket can use it
        register_network_time_source(name, virtual_time.clone());

        let mut net = Self {
            name: name.into(),
            clean_up_tmp_dirs: true,
            event_listener: TestEventListener::new().await,
            labels: Vec::with_capacity(nodes + gateways),
            user_ev_controller: Some(user_ev_controller),
            receiver_ch,
            number_of_gateways: gateways,
            gateways: Vec::with_capacity(gateways),
            number_of_nodes: nodes,
            nodes: Vec::with_capacity(nodes),
            ring_max_htl,
            rnd_if_htl_above,
            max_connections,
            min_connections,
            start_backoff: Duration::from_millis(1),
            node_start_delays: HashMap::new(),
            seed,
            virtual_time,
            running_nodes: HashMap::new(),
            node_addresses: HashMap::new(),
            final_states: FinalStateHandle::default(),
            restartable_configs: HashMap::new(),
            all_gateway_configs: Vec::new(),
            streaming_threshold: None,
            connection_managers: HashMap::new(),
            use_mock_wasm: false,
            skip_convergence_wait: false,
            churn_config: None,
            wait_for_join_before_ops: None,
            wait_for_links_before_ops: None,
            connection_count_probes: Vec::new(),
            controlled_op_interval: None,
            // Fail-closed by default: summary-first PUT is genuinely opt-in per
            // sim via `enable_summary_first_put`.
            summary_first_put_floor_override: Some(Self::SIM_MIGRATION_DISABLED_FLOOR),
            // Fail-OPEN by default, deliberately unlike the two above (#4965).
            // See the field's rustdoc: hash-first is an encoding change, not a
            // load-bearing cascade, and defaulting it ON is what gives a
            // version-gated wire change simulation coverage BEFORE the release
            // that lifts the crate version past its floor.
            hash_first_summaries_floor_override: Some(Self::SIM_MIGRATION_ENABLED_FLOOR),
            // The production floor, unlike the two cascade gates above:
            // production nodes learn the gateway's version from its ack, and
            // without it no pair connects natively, so a default simulation
            // would test a transport production does not run.
            ack_version_floor_override: None,
            // Fail-CLOSED by default, like the two behavioural gates above and
            // unlike hash-first (#5147). See the field's rustdoc.
            broadcast_target_list_floor_override: Some(Self::SIM_MIGRATION_DISABLED_FLOOR),
            plumtree_floor_override: None,
            delta_summary_digest_floor_override: Some(Self::SIM_MIGRATION_ENABLED_FLOOR),
            hosting_clock: None,
            hosting_budget_override: None,
            tier0_count_cap_override: None,
            transient_budget_override: None,
            connect_backoff_base_override: None,
            gateway_version_probe_interval_override: None,
            shared_rings: HashMap::new(),
            gateway_port_override,
            node_port_override,
            quic_datagram_drops: Vec::new(),
            fault_injector_installs: 0,
            installed_fault_injector: std::sync::Weak::new(),
            quic_datagram_cuts: Vec::new(),
            quic_datagram_delay: None,
            udp_intro_delay: None,
            quic_endpoint_probe: None,
            nat,
            families,
        };
        net.config_gateways(
            gateways
                .try_into()
                .expect("should have at least one gateway"),
        )
        .await;
        net.config_nodes(nodes).await;

        // Auto-configure fault injection with VirtualTime enabled
        // Users can call with_fault_injection() to customize
        net.init_default_fault_injection();
        #[cfg(any(test, feature = "testing"))]
        {
            net.install_nat();
            net.install_families();
        }

        net
    }

    /// Like [`new`](Self::new), with the regular nodes behind NATs
    /// ([`SimNat`]): node `i` (in regular-node order) gets
    /// `nat.classes[i % nat.classes.len()]`. Gateways are public. Every node,
    /// gateways included, gets an address of its own in a ULA prefix, so
    /// address-restricted filtering differs from full cone and a node's
    /// per-destination budgets are per peer.
    #[allow(clippy::too_many_arguments)]
    pub async fn new_with_nat(
        name: &str,
        gateways: usize,
        nodes: usize,
        ring_max_htl: usize,
        rnd_if_htl_above: usize,
        max_connections: usize,
        min_connections: usize,
        seed: u64,
        nat: SimNat,
    ) -> Self {
        assert!(!nat.classes.is_empty(), "a NAT network needs a class");
        Self::new_inner(
            name,
            gateways,
            nodes,
            ring_max_htl,
            rnd_if_htl_above,
            max_connections,
            min_connections,
            seed,
            None,
            None,
            Some(nat),
            None,
        )
        .await
    }

    /// Like [`new`](Self::new), on addresses that the code treats as public,
    /// where IPv4 and IPv6 are separate networks as on the internet (#7074).
    /// Gateways have both families; `families` gives those of each regular
    /// node, and their number.
    #[allow(clippy::too_many_arguments)]
    pub async fn new_with_families(
        name: &str,
        gateways: usize,
        ring_max_htl: usize,
        rnd_if_htl_above: usize,
        max_connections: usize,
        min_connections: usize,
        seed: u64,
        families: Vec<SimFamily>,
    ) -> Self {
        Self::new_inner(
            name,
            gateways,
            families.len(),
            ring_max_htl,
            rnd_if_htl_above,
            max_connections,
            min_connections,
            seed,
            None,
            None,
            None,
            Some(families),
        )
        .await
    }

    /// The families of node `node_no` (gateways first) in such a network.
    fn family(&self, node_no: usize) -> Option<SimFamily> {
        let families = self.families.as_ref()?;
        Some(match node_no.checked_sub(self.number_of_gateways) {
            Some(regular) => families[regular],
            None => SimFamily::Dual,
        })
    }

    /// The IPv6 address of node `node_no` in such a network, with a location
    /// of its own: `2001:db8:<node_no + 1>::1`.
    fn family_ipv6(node_no: usize) -> Ipv6Addr {
        let index = u16::try_from(node_no + 1).expect("fewer than 65535 nodes");
        Ipv6Addr::new(0x2001, 0xdb8, index, 0, 0, 0, 0, 1)
    }

    /// The second address of a node that has both families.
    fn second_address(&self, node_no: usize, first: SocketAddr) -> Option<SocketAddr> {
        (self.family(node_no) == Some(SimFamily::Dual))
            .then(|| (Self::family_ipv6(node_no), first.port()).into())
    }

    #[cfg(any(test, feature = "testing"))]
    fn install_families(&self) {
        if self.families.is_none() {
            return;
        }
        crate::transport::in_memory_socket::set_network_address_families(
            &self.name,
            self.second_addresses(),
        );
    }

    /// The second address of each node that has both families, by its first.
    #[cfg(any(test, feature = "testing"))]
    fn second_addresses(&self) -> HashMap<SocketAddr, SocketAddr> {
        let labels = (0..self.number_of_gateways)
            .map(|n| NodeLabel::gateway(&self.name, n))
            .chain(self.nodes.iter().map(|(_, label)| label.clone()));
        labels
            .enumerate()
            .filter_map(|(node_no, label)| {
                let first = self.node_addresses[&label];
                Some((first, self.second_address(node_no, first)?))
            })
            .collect()
    }

    /// Cuts `label`, which has both families, off from every other node for the
    /// first `lasting` of the run: its IPv4 address, its IPv6 one or both.
    #[cfg(any(test, feature = "testing"))]
    pub fn with_family_cut(
        &mut self,
        label: &NodeLabel,
        family: SimFamily,
        lasting: Duration,
    ) -> &mut Self {
        let second = self.second_addresses();
        let ipv4 = self.node_addresses[label];
        let ipv6 = second[&ipv4];
        let own: HashSet<SocketAddr> = match family {
            SimFamily::V4 => [ipv4].into(),
            SimFamily::V6 => [ipv6].into(),
            SimFamily::Dual => [ipv4, ipv6].into(),
        };
        let others: HashSet<SocketAddr> = self
            .node_addresses
            .values()
            .chain(second.values())
            .copied()
            .filter(|addr| ![ipv4, ipv6].contains(addr))
            .collect();
        let cut = crate::simulation::Partition::new(own, others).with_duration(0, lasting);
        self.with_fault_injection(FaultConfig::builder().partition(cut).build());
        self
    }

    /// The IP of node `node_no` (gateways first): `[::1]`; with NATs a
    /// ULA address of its own, `fd00:<network tag>:<node_no + 1>::1`; with
    /// separate families its IPv4 address `11.0.<node_no + 1>.1`, or
    /// [`Self::family_ipv6`] if it has none. The node number is in a segment
    /// that `Location::from_address` reads, so each node keeps a location of
    /// its own.
    fn sim_ip(&self, node_no: usize) -> std::net::IpAddr {
        match self.family(node_no) {
            Some(SimFamily::V6) => return Self::family_ipv6(node_no).into(),
            Some(SimFamily::V4 | SimFamily::Dual) => {
                let index = u8::try_from(node_no + 1).expect("fewer than 255 nodes");
                return std::net::Ipv4Addr::new(11, 0, index, 1).into();
            }
            None => {}
        }
        if self.nat.is_some() {
            let tag = self
                .name
                .bytes()
                .fold(0u16, |h, b| h.wrapping_mul(31).wrapping_add(u16::from(b)));
            let index = u16::try_from(node_no + 1).expect("fewer than 65535 nodes");
            return Ipv6Addr::new(0xfd00, tag, index, 0, 0, 0, 0, 1).into();
        }
        Ipv6Addr::LOCALHOST.into()
    }

    /// Puts each regular node behind its NAT ([`Self::new_with_nat`]).
    #[cfg(any(test, feature = "testing"))]
    fn install_nat(&self) {
        let Some(nat) = &self.nat else {
            return;
        };
        let nats: Vec<_> = (0..self.number_of_nodes)
            .map(|i| {
                let node_no = self.number_of_gateways + i;
                (self.sim_ip(node_no), nat.classes[i % nat.classes.len()])
            })
            .collect();
        crate::transport::in_memory_socket::set_network_nat(
            &self.name,
            self.virtual_time.clone(),
            nats,
            nat.lifetime,
        );
    }

    /// The NATs' drop counts by filtering class, readable after the run
    /// (`None` without NATs).
    #[cfg(any(test, feature = "testing"))]
    pub fn nat_filtered_handle(
        &self,
    ) -> Option<crate::transport::in_memory_socket::NatFilteredCounts> {
        crate::transport::in_memory_socket::nat_filtered_handle(&self.name)
    }

    /// Inbound datagrams the NATs dropped, by filtering class.
    #[cfg(any(test, feature = "testing"))]
    pub fn nat_filtered(&self) -> HashMap<crate::transport::nat_model::NatFiltering, u64> {
        crate::transport::in_memory_socket::nat_filtered(&self.name)
    }

    /// Initializes the default fault injection with VirtualTime but no faults,
    /// and installs the delivery callback that applies this network's faults.
    /// Users can call with_fault_injection() to add message loss, latency, etc.
    ///
    /// The callback is installed here, when the network is built, so that no
    /// runner can leave it out: before #6496 only some runners installed it,
    /// and crashes, partitions and message loss on the others were recorded
    /// but never dropped a datagram.
    /// Registers `state` as this network's fault injector, replacing the
    /// previous one and its counters.
    fn install_fault_injector(&mut self, state: crate::node::network_bridge::FaultInjectorState) {
        let injector = std::sync::Arc::new(std::sync::Mutex::new(state));
        self.fault_injector_installs = self.fault_injector_installs.saturating_add(1);
        self.installed_fault_injector = std::sync::Arc::downgrade(&injector);
        crate::node::network_bridge::set_fault_injector(&self.name, Some(injector));
    }

    fn init_default_fault_injection(&mut self) {
        use crate::node::network_bridge::FaultInjectorState;
        #[cfg(any(test, feature = "testing"))]
        self.install_fault_delivery_callback();
        let fault_seed = self.seed.wrapping_add(0xFA01_7777);
        let state = FaultInjectorState::new(
            self.with_quic_datagram_drops(FaultConfig::default()),
            fault_seed,
        )
        .with_virtual_time(self.virtual_time.clone());
        let state = self.carry_quic_datagram_cuts(state);
        self.install_fault_injector(state);
    }

    /// Sets the streaming threshold for operations.
    ///
    /// Payloads larger than `threshold` bytes will use streaming instead of
    /// inline messages. This retroactively updates all already-built gateway
    /// and node configs.
    pub fn with_streaming_threshold(&mut self, threshold: usize) {
        self.streaming_threshold = Some(threshold);

        // Retroactively update already-built node configs (since config_gateways/config_nodes
        // ran inside new() before this method could be called).
        for (builder, _) in &mut self.gateways {
            let old_config = &*builder.config.config;
            let mut new_network_api = old_config.network_api.clone();
            new_network_api.streaming_threshold = threshold;
            let mut new_config = old_config.clone();
            new_config.network_api = new_network_api;
            builder.config.config = Arc::new(new_config);
        }
        for (builder, _) in &mut self.nodes {
            let old_config = &*builder.config.config;
            let mut new_network_api = old_config.network_api.clone();
            new_network_api.streaming_threshold = threshold;
            let mut new_config = old_config.clone();
            new_config.network_api = new_network_api;
            builder.config.config = Arc::new(new_config);
        }
    }

    /// Sets the readiness gating threshold for all nodes.
    ///
    /// Nodes must have at least `min` ring connections before they advertise
    /// readiness for non-CONNECT operations. Retroactively updates all
    /// already-built gateway and node configs.
    pub fn with_readiness_gating(&mut self, min: usize) {
        for (builder, _) in &mut self.gateways {
            builder.config.relay_ready_connections = Some(min);
        }
        for (builder, _) in &mut self.nodes {
            builder.config.relay_ready_connections = Some(min);
        }
    }

    /// Derives a deterministic per-peer seed from the master seed and peer index.
    fn derive_peer_seed(&self, peer_index: usize) -> u64 {
        derive_peer_seed(self.seed, peer_index)
    }

    /// Installs [`fault_injection_delivery_decision`] as this network's
    /// packet-delivery callback. `SimNetwork::new` calls it, so every network
    /// applies its faults whichever runner starts it (#6496). Idempotent; it
    /// replaces any other callback set for this network with
    /// `set_packet_delivery_callback`.
    #[cfg(any(test, feature = "testing"))]
    fn install_fault_delivery_callback(&self) {
        crate::transport::in_memory_socket::set_packet_delivery_callback(
            &self.name,
            Some(Arc::new(fault_injection_delivery_decision)),
        );
    }

    /// The config of the node `label`, gateway or regular, before it starts.
    ///
    /// # Panics
    /// If no node with that label is waiting to start.
    #[cfg(any(test, feature = "testing"))]
    fn node_config_mut(&mut self, label: &NodeLabel) -> &mut NodeConfig {
        if let Some((builder, _)) = self
            .gateways
            .iter_mut()
            .find(|(_, gateway)| gateway.label == *label)
        {
            return &mut builder.config;
        }
        match self.nodes.iter_mut().find(|(_, node)| node == label) {
            Some((builder, _)) => &mut builder.config,
            None => panic!("no node {label} is waiting to start"),
        }
    }

    /// Every node waiting to start: gateways, then regular nodes.
    #[cfg(any(test, feature = "testing"))]
    fn pending_labels(&self) -> Vec<NodeLabel> {
        self.gateways
            .iter()
            .map(|(_, gateway)| gateway.label.clone())
            .chain(self.nodes.iter().map(|(_, label)| label.clone()))
            .collect()
    }

    /// This binary's protocol version, `(major, minor, patch)`: what a node
    /// advertises unless `with_node_advertised_version` overrides it.
    #[cfg(any(test, feature = "testing"))]
    pub fn real_protocol_version() -> (u8, u8, u16) {
        crate::node::network_bridge::p2p_protoc::own_crate_version()
    }

    /// The oldest version this binary connects to (its min-compatible
    /// version): the lowest `with_node_advertised_version` accepts.
    #[cfg(any(test, feature = "testing"))]
    pub fn min_compatible_protocol_version() -> (u8, u8, u16) {
        crate::node::network_bridge::p2p_protoc::parse_crate_version(
            crate::config::MIN_COMPATIBLE_VERSION,
        )
    }

    /// Sets `transport-quic` to `value`, as `config.toml` would (`"off"`,
    /// `"shadow"`, `"prefer"`), on every node. Without this call the harness
    /// writes `prefer` at a 100% data share (see
    /// [`Self::with_release_quic_data_share`] to read the release's own share
    /// instead); `"off"` opts a test back to the legacy UDP transport. Call
    /// before the simulation starts.
    ///
    /// # Panics
    /// On a value this binary does not know. A node would read it as off
    /// with a warning, which in a test would silently disable QUIC.
    #[cfg(any(test, feature = "testing"))]
    pub fn with_transport_quic(&mut self, value: &str) -> &mut Self {
        for label in self.pending_labels() {
            self.with_node_transport_quic(&label, value);
        }
        self
    }

    /// Sets `transport-quic` to `value` on the node `label` only. A node in
    /// a simulation builds its QUIC endpoint on the network's `VirtualTime`.
    ///
    /// # Panics
    /// On a value this binary does not know (see [`Self::with_transport_quic`]).
    #[cfg(any(test, feature = "testing"))]
    pub fn with_node_transport_quic(&mut self, label: &NodeLabel, value: &str) -> &mut Self {
        use crate::transport::quic::QuicMode;
        // `from_config_value` reads an unknown value as off; a value it reads
        // as another mode, or one that spells off, is known.
        let known = QuicMode::from_config_value(Some(value)) != QuicMode::Off
            || value.trim().eq_ignore_ascii_case(QuicMode::OFF);
        assert!(known, "unknown transport-quic value {value:?}");
        let config = self.node_config_mut(label);
        Arc::make_mut(&mut config.config).network_api.transport_quic = Some(value.to_string());
        self
    }

    /// Sets `total-bandwidth-limit` (bytes per second, node-wide egress cap)
    /// on the node `label` only. Call before the simulation starts.
    #[cfg(test)]
    pub fn with_node_total_bandwidth_limit(
        &mut self,
        label: &NodeLabel,
        bytes_per_sec: usize,
    ) -> &mut Self {
        let config = self.node_config_mut(label);
        Arc::make_mut(&mut config.config)
            .network_api
            .total_bandwidth_limit = Some(bytes_per_sec);
        self
    }

    /// What the egress cap of the node `label` reads: `None` if the node has
    /// not bound its socket, `Some(None)` if it has no cap.
    #[cfg(test)]
    pub(crate) fn egress_cap_reading(
        &self,
        label: &NodeLabel,
    ) -> Option<Option<crate::transport::in_memory_socket::EgressCapReading>> {
        let addr = *self.node_addresses.get(label)?;
        crate::transport::in_memory_socket::egress_cap_reading(&self.name, addr)
    }

    /// Takes `bytes` from the egress cap of the node `label` as one
    /// datagram's send would; see `in_memory_socket::egress_cap_take`.
    #[cfg(test)]
    pub(crate) fn egress_cap_take(
        &self,
        label: &NodeLabel,
        bytes: usize,
    ) -> Option<Result<(), Duration>> {
        let addr = *self.node_addresses.get(label)?;
        crate::transport::in_memory_socket::egress_cap_take(&self.name, addr, bytes)
    }

    /// Returns whether `version` is a valid advertised override for a binary
    /// whose compatibility floor is `min` and whose real version is `real`.
    /// Cross-series floors (e.g. `1.0.0` with floor `0.2.157`) are supported.
    #[cfg(any(test, feature = "testing"))]
    fn is_advertisable_version(
        version: (u8, u8, u16),
        min: (u8, u8, u16),
        real: (u8, u8, u16),
    ) -> bool {
        min <= version && version <= real
    }

    /// Makes the node `label` advertise `version` in its transport
    /// handshakes instead of this binary's version, so its peers treat it as
    /// that (older) release in every version gate, e.g. `(0, 2, 157)` for a
    /// peer below a higher feature floor (for versions below
    /// [`Self::min_compatible_protocol_version`], advertise the floor and use
    /// `QuicUpgradeTrace::remap_peer_version`). The node itself still
    /// runs this binary's code; only what its peers learn changes.
    ///
    /// # Panics
    /// Unless `version` lies between [`Self::min_compatible_protocol_version`]
    /// and [`Self::real_protocol_version`] inclusive (including across series
    /// boundaries when the floor is carried in wire format 2). The advertised
    /// bytes keep this binary's min-compatible floor: a version below it would
    /// be refused by every peer, and one above the real version would make a
    /// peer believe it must update.
    #[cfg(any(test, feature = "testing"))]
    pub fn with_node_advertised_version(
        &mut self,
        label: &NodeLabel,
        version: (u8, u8, u16),
    ) -> &mut Self {
        let (min, real) = (
            Self::min_compatible_protocol_version(),
            Self::real_protocol_version(),
        );
        assert!(
            Self::is_advertisable_version(version, min, real),
            "advertised version {version:?} must lie between {min:?} and {real:?}"
        );
        self.node_config_mut(label).advertised_version_override = Some(version);
        self
    }

    /// Lowers the QUIC-native wire floor to `floor` on every node, so the
    /// native connect variants go to any peer whose negotiated version is at
    /// least `floor`. Before the release that ships them the production floor
    /// is above this binary's version, so without this call no simulation can
    /// put them on the wire; from that release the default already does. Call
    /// before the simulation starts.
    #[cfg(any(test, feature = "testing"))]
    pub fn with_quic_native_floor(&mut self, floor: (u8, u8, u16)) -> &mut Self {
        for label in self.pending_labels() {
            self.node_config_mut(&label).quic_native_floor_override = Some(floor);
        }
        self
    }

    /// Turns QUIC-native connects on for every node, at `percent` (the share
    /// of joins an acceptor decides native), in place of this release's
    /// `NATIVE_DIAL_READY` and `QUIC_NATIVE_PERCENT`, which are on (100) in
    /// production. Pair it with [`Self::with_quic_native_floor`], since without the native wire
    /// variants no decision reaches a joiner, and with
    /// [`Self::with_transport_quic`], since a node without a QUIC endpoint
    /// cannot set one up. Call before the simulation starts.
    #[cfg(any(test, feature = "testing"))]
    pub fn with_native_connect(&mut self, percent: u8) -> &mut Self {
        for label in self.pending_labels() {
            self.node_config_mut(&label).native_connect_override = Some(percent);
        }
        self
    }

    /// Turns on admission of native joins (`transport::quic::admission`) at
    /// the gateway `label`'s QUIC listener, in place of this release's
    /// `GATEWAY_NATIVE_ADMISSION`, which is on in production. A joiner reaches it with
    /// [`Self::with_native_gateway_join`] when the gateway is marked native.
    /// Call before the simulation starts.
    #[cfg(any(test, feature = "testing"))]
    pub fn with_gateway_native_admission(&mut self, label: &NodeLabel) -> &mut Self {
        assert!(label.is_gateway(), "only a gateway admits native joins");
        let addr = *self
            .node_addresses
            .get(label)
            .expect("the gateway must have an address in this network");
        crate::transport::in_memory_socket::force_gateway_native_admission(&self.name, addr);
        self
    }

    /// Turns admission of native joins OFF at the gateway `label`'s QUIC
    /// listener, standing in for a gateway on a release before admission was
    /// switched on (it is on in production). A joiner that finds it marked
    /// native times out and falls back to the UDP join. Call before the
    /// simulation starts.
    #[cfg(any(test, feature = "testing"))]
    pub fn with_gateway_native_admission_off(&mut self, label: &NodeLabel) -> &mut Self {
        assert!(label.is_gateway(), "only a gateway admits native joins");
        let addr = *self
            .node_addresses
            .get(label)
            .expect("the gateway must have an address in this network");
        crate::transport::in_memory_socket::force_gateway_native_admission_off(&self.name, addr);
        self
    }

    /// Makes the gateway `label` close every native join it completes, right
    /// after the Hello, as a release before the hand-off to the node did.
    /// Pair it with [`Self::with_gateway_native_admission`]. Call before the
    /// simulation starts.
    #[cfg(any(test, feature = "testing"))]
    pub fn with_gateway_closing_native_joins(&mut self, label: &NodeLabel) -> &mut Self {
        assert!(label.is_gateway(), "only a gateway admits native joins");
        let addr = *self
            .node_addresses
            .get(label)
            .expect("the gateway must have an address in this network");
        crate::transport::in_memory_socket::force_gateway_closing_native_joins(&self.name, addr);
        self
    }

    /// Turns native gateway joins (phase B) on for every node, at `percent`
    /// (the share of joiner-gateway pairs that dial native first), in place of
    /// `NATIVE_DIAL_READY` and `GATEWAY_NATIVE_JOIN_PERCENT`, which are on (100)
    /// in production, and marks every gateway each node knows native, as the published index
    /// does for a gateway that admits native joins. A joiner with a QUIC
    /// endpoint (see [`Self::with_transport_quic`]) then tries a native join
    /// first, and falls back to the UDP join when it fails. Call before the
    /// simulation starts.
    #[cfg(any(test, feature = "testing"))]
    pub fn with_native_gateway_join(&mut self, percent: u8) -> &mut Self {
        for label in self.pending_labels() {
            let config = self.node_config_mut(&label);
            config.native_gateway_join_override = Some(percent);
            for gateway in &mut config.gateways {
                gateway.native = true;
            }
        }
        self
    }

    /// Leaves every gateway unmarked in each node's gateway list, as the
    /// published index is today: it marks no gateway native, so production
    /// joins every gateway over UDP and goes native only between peers. Not
    /// the simulation default ([`SIM_GATEWAYS_MARKED_NATIVE`] marks them); a
    /// test whose premise is a UDP gateway join says so with this, with the
    /// reason at the call site. Call before the simulation starts.
    #[cfg(any(test, feature = "testing"))]
    pub fn with_unmarked_gateways(&mut self) -> &mut Self {
        self.mark_gateways(false)
    }

    /// Marks every gateway native in each node's gateway list, as the
    /// published index marks a gateway that admits native joins, so joiners
    /// try a native join first at this release's `GATEWAY_NATIVE_JOIN_PERCENT`.
    /// The shape of a network once gateways are marked again (the native
    /// gateway join trial, then UDP removal), and the simulation default
    /// ([`SIM_GATEWAYS_MARKED_NATIVE`]); a test that depends on native
    /// gateway joins says so with this, so it keeps its shape if the default
    /// changes. Call before the simulation starts.
    #[cfg(any(test, feature = "testing"))]
    pub fn with_marked_gateways(&mut self) -> &mut Self {
        self.mark_gateways(true)
    }

    #[cfg(any(test, feature = "testing"))]
    fn mark_gateways(&mut self, native: bool) -> &mut Self {
        for label in self.pending_labels() {
            for gateway in &mut self.node_config_mut(&label).gateways {
                gateway.native = native;
            }
        }
        self
    }

    /// Puts `dead`, an address where nothing listens, before every gateway's
    /// real address in each regular node's gateway list: a gateway with two
    /// DNS records of which the first does not work for these nodes (#3666).
    /// Each gateway gets its own port at `dead`. Call before the simulation
    /// starts.
    #[cfg(any(test, feature = "testing"))]
    pub fn with_dead_first_gateway_address(&mut self, dead: std::net::IpAddr) -> &mut Self {
        for label in self.pending_labels() {
            if label.is_gateway() {
                continue;
            }
            for gateway in &mut self.node_config_mut(&label).gateways {
                let peer = gateway.peer_key_location().clone();
                let real = peer.socket_addr().expect("a gateway has an address");
                let dead = SocketAddr::new(dead, real.port());
                *gateway = InitPeerNode::new(
                    PeerKeyLocation::new(peer.pub_key().clone(), dead),
                    Location::from_address(&dead),
                )
                .with_native(gateway.native)
                .with_other_addresses(vec![real]);
            }
        }
        self
    }

    /// Turns QUIC-native connects off on every node (both shares 0, every
    /// gateway unmarked), so every connect and gateway join takes the legacy
    /// UDP path: what a simulation ran by default before it matched the
    /// release. Only for a test of UDP-connect behaviour; say why at the call
    /// site. Call before the simulation starts.
    #[cfg(any(test, feature = "testing"))]
    pub fn with_udp_connect(&mut self) -> &mut Self {
        for label in self.pending_labels() {
            let config = self.node_config_mut(&label);
            config.native_connect_override = Some(0);
            config.native_gateway_join_override = Some(0);
            for gateway in &mut config.gateways {
                gateway.native = false;
            }
        }
        self
    }

    /// Gives the node `label` its own connection limits, leaving the rest of
    /// the network at the network-wide values. Capping `max` makes a node
    /// sparse; it does not by itself make it under-connected for PUT purposes,
    /// since that floor derives from `min(min, max)` (see
    /// [`Self::with_node_relay_ready_connections`] for that). Call before the
    /// simulation starts.
    #[cfg(any(test, feature = "testing"))]
    pub fn with_node_connection_limits(
        &mut self,
        label: &NodeLabel,
        min: usize,
        max: usize,
    ) -> &mut Self {
        let config = self.node_config_mut(label);
        config.min_number_of_connections(min);
        config.max_number_of_connections(max);
        self
    }

    /// Gives the node `label` its own readiness threshold
    /// (`relay_ready_connections`), leaving the rest of the network at the sim
    /// default of 0 (gate disabled). A node whose threshold is above the
    /// connections it can reach (its `max_connections`) stays "still joining"
    /// for good, which is what makes a PUT relay under-connected through the
    /// production decision (`put_is_underconnected`). Call before the
    /// simulation starts.
    #[cfg(any(test, feature = "testing"))]
    pub fn with_node_relay_ready_connections(&mut self, label: &NodeLabel, n: usize) -> &mut Self {
        self.node_config_mut(label).relay_ready_connections(Some(n));
        self
    }

    /// As [`Self::with_native_connect`], for the node `label` only.
    #[cfg(any(test, feature = "testing"))]
    pub fn with_node_native_connect(&mut self, label: &NodeLabel, percent: u8) -> &mut Self {
        self.node_config_mut(label).native_connect_override = Some(percent);
        self
    }

    /// Makes the node `label` offer QUIC-native as joiner but unable to use a
    /// `Native` decision when the acceptor's response arrives, standing in
    /// for a joiner demoted (or whose endpoint went down) between its offer
    /// and the response. Call before the simulation starts.
    #[cfg(any(test, feature = "testing"))]
    pub fn with_node_native_refuses_decisions(&mut self, label: &NodeLabel) -> &mut Self {
        self.node_config_mut(label).native_refuses_decisions = true;
        self
    }

    /// Makes the node `label` never offer QUIC-native as joiner while it
    /// still decides as acceptor, standing in for a node that rarely joins
    /// (a gateway, a peer at its target). Its joiner role then never
    /// demotes, so its acceptor role's own demotion shows. Call before the
    /// simulation starts.
    #[cfg(any(test, feature = "testing"))]
    pub fn with_node_native_joiner_off(&mut self, label: &NodeLabel) -> &mut Self {
        self.node_config_mut(label).native_joiner_off = true;
        self
    }

    /// Makes the node `label` decode the QUIC-native connect variants as a
    /// release below their floor does: such a message fails to decode and the
    /// connection is closed. It also never sends them. Pair it with
    /// [`Self::with_node_advertised_version`] at a pre-floor version, so the
    /// node stands in for an older peer; a gating miss then shows as an
    /// undecodable-message close ([`Self::native_wire_trace`]).
    #[cfg(any(test, feature = "testing"))]
    pub fn with_node_pre_floor_native_decoder(&mut self, label: &NodeLabel) -> &mut Self {
        self.node_config_mut(label).native_wire_pre_floor = true;
        let addr = *self
            .node_addresses
            .get(label)
            .expect("a pre-floor node must have an address in this network");
        crate::operations::connect::native_wire_trace::mark_pre_floor(&self.name, addr);
        self
    }

    /// A record of the QUIC-native connect variants in this network: which
    /// went on the wire, connections closed on an undecodable message, and
    /// what acceptors and joiners saw. Call before the nodes start. The
    /// handle stays readable after the run has consumed the network.
    #[cfg(any(test, feature = "testing"))]
    pub fn native_wire_trace(
        &self,
    ) -> crate::operations::connect::native_wire_trace::NativeWireTrace {
        crate::operations::connect::native_wire_trace::trace(&self.name)
    }

    /// A record of what every node's QUIC upgrades do in this network, and the
    /// faults a test can inject into them. Call it before the nodes start. The
    /// handle stays readable after the run has consumed the network.
    #[cfg(any(test, feature = "testing"))]
    pub fn quic_upgrade_trace(
        &self,
    ) -> crate::transport::quic::upgrade::sim_trace::QuicUpgradeTrace {
        crate::transport::in_memory_socket::quic_upgrade_trace(&self.name)
    }

    /// Gives every node's QUIC endpoint the idle timeout `timeout` instead
    /// of its clock's (24 h on `VirtualTime`), so a silent QUIC path times
    /// out within a simulation. No effect on a node with QUIC off.
    #[cfg(any(test, feature = "testing"))]
    pub fn with_quic_idle_timeout(&mut self, timeout: Duration) -> &mut Self {
        for label in self.pending_labels() {
            self.node_config_mut(&label).quic_idle_timeout_override = Some(timeout);
        }
        self
    }

    /// Sets `quic-data-percent` to `percent` on the node `label`, as `config.toml`
    /// would. Call before the simulation starts. No effect unless the node is in
    /// `prefer` mode.
    #[cfg(any(test, feature = "testing"))]
    pub fn with_node_quic_data_percent(&mut self, label: &NodeLabel, percent: u8) -> &mut Self {
        let config = self.node_config_mut(label);
        Arc::make_mut(&mut config.config)
            .network_api
            .quic_data_percent = Some(percent.to_string());
        self
    }

    /// Sets every gateway's `max_connections` to `max`, leaving the regular
    /// nodes at the network's value. Production gateways carry many more
    /// connections than peers; a sparse simulation that gives the gateway the
    /// peers' cap can saturate, after which a late joiner is refused by every
    /// node. Call before the simulation starts.
    #[cfg(any(test, feature = "testing"))]
    pub fn with_gateway_max_connections(&mut self, max: usize) -> &mut Self {
        for (builder, _) in &mut self.gateways {
            builder.config.max_number_of_connections(max);
        }
        self
    }

    /// Clears `quic-data-percent` on every node, so each reads the release's own
    /// share (the ramp), instead of the simulation default of 100.
    #[cfg(any(test, feature = "testing"))]
    pub fn with_release_quic_data_share(&mut self) -> &mut Self {
        for label in self.pending_labels() {
            let config = self.node_config_mut(&label);
            Arc::make_mut(&mut config.config)
                .network_api
                .quic_data_percent = None;
        }
        self
    }

    /// Clears the native connect and native gateway join shares on every
    /// node, so each resolves this release's own as production does
    /// (`NATIVE_DIAL_READY` with `QUIC_NATIVE_PERCENT` and
    /// `GATEWAY_NATIVE_JOIN_PERCENT`) instead of the simulation default, which
    /// pins the two percents. For a test of the shipped resolution. Call
    /// before the simulation starts.
    #[cfg(any(test, feature = "testing"))]
    pub fn with_release_native_share(&mut self) -> &mut Self {
        for label in self.pending_labels() {
            let config = self.node_config_mut(&label);
            config.native_connect_override = None;
            config.native_gateway_join_override = None;
        }
        self
    }

    /// Sets `quic-max-paths` to `limit` on every node, as `config.toml` would.
    /// Call before the simulation starts. No effect on a node with QUIC off.
    #[cfg(any(test, feature = "testing"))]
    pub fn with_quic_max_paths(&mut self, limit: usize) -> &mut Self {
        for label in self.pending_labels() {
            let config = self.node_config_mut(&label);
            Arc::make_mut(&mut config.config).network_api.quic_max_paths = Some(limit.to_string());
        }
        self
    }

    /// Drops every QUIC-class datagram between the nodes `a` and `b`, both
    /// directions, from virtual time `from` on (the network's clock starts
    /// at zero). Every other datagram between them is delivered as before,
    /// so their UDP session is unaffected. Counted in the network's
    /// `messages_dropped_quic_datagram`. The rule survives
    /// [`Self::with_fault_injection`] and [`Self::clear_fault_injection`].
    #[cfg(any(test, feature = "testing"))]
    pub fn drop_quic_datagrams_between(
        &mut self,
        a: &NodeLabel,
        b: &NodeLabel,
        from: Duration,
    ) -> &mut Self {
        let rule = self.quic_datagram_rule(a, b, from);
        let injector = crate::node::network_bridge::get_fault_injector(&self.name)
            .expect("SimNetwork::new registers a fault injector");
        let has_clock = {
            let mut state = injector.lock().unwrap();
            let has_clock = state.virtual_time.is_some();
            if has_clock && !self.quic_datagram_drops.contains(&rule) {
                state.config.add_quic_datagram_drop(rule.clone());
            }
            has_clock
        };
        // Checked here rather than at delivery, where a panic would hold
        // (and poison) the injector's lock.
        assert!(
            has_clock,
            "a QUIC datagram drop rule needs the fault injector's VirtualTime"
        );
        if !self.quic_datagram_drops.contains(&rule) {
            self.quic_datagram_drops.push(rule);
        }
        self.install_fault_delivery_callback();
        self
    }

    /// As [`Self::drop_quic_datagrams_between`], but the rule first lets
    /// `after_bytes` of the pair's QUIC datagrams through from `from`, so a
    /// test can cut the pair in the middle of a transfer
    /// ([`crate::simulation::QuicDatagramCut`]). The count lives in the fault
    /// injector and survives its replacement.
    #[cfg(any(test, feature = "testing"))]
    pub fn drop_quic_datagrams_between_after(
        &mut self,
        a: &NodeLabel,
        b: &NodeLabel,
        from: Duration,
        after_bytes: u64,
    ) -> &mut Self {
        let cut = crate::simulation::QuicDatagramCut {
            rule: self.quic_datagram_rule(a, b, from),
            after_bytes,
        };
        let injector = crate::node::network_bridge::get_fault_injector(&self.name)
            .expect("SimNetwork::new registers a fault injector");
        let has_clock = {
            let mut state = injector.lock().unwrap();
            let has_clock = state.virtual_time.is_some();
            if has_clock && !self.quic_datagram_cuts.contains(&cut) {
                state.quic_datagram_cuts.push((cut.clone(), 0));
            }
            has_clock
        };
        assert!(
            has_clock,
            "a QUIC datagram cut needs the fault injector's VirtualTime"
        );
        if !self.quic_datagram_cuts.contains(&cut) {
            self.quic_datagram_cuts.push(cut);
        }
        self.install_fault_delivery_callback();
        self
    }

    /// The rule for the pair `a`, `b` from `from`.
    #[cfg(any(test, feature = "testing"))]
    fn quic_datagram_rule(
        &self,
        a: &NodeLabel,
        b: &NodeLabel,
        from: Duration,
    ) -> crate::simulation::QuicDatagramDrop {
        let address = |label: &NodeLabel| {
            *self
                .node_addresses
                .get(label)
                .unwrap_or_else(|| panic!("no node {label}"))
        };
        crate::simulation::QuicDatagramDrop::new(
            address(a),
            address(b),
            u64::try_from(from.as_nanos()).unwrap_or(u64::MAX),
        )
    }

    /// Give `state`, about to replace this network's fault injector, every
    /// QUIC datagram cut with the count the current injector holds for it (0
    /// for a cut it does not hold), so a replaced injector does not reopen a cut.
    fn carry_quic_datagram_cuts(
        &self,
        mut state: crate::node::network_bridge::FaultInjectorState,
    ) -> crate::node::network_bridge::FaultInjectorState {
        let current = crate::node::network_bridge::get_fault_injector(&self.name)
            .map(|injector| injector.lock().unwrap().quic_datagram_cuts.clone())
            .unwrap_or_default();
        state.quic_datagram_cuts = self
            .quic_datagram_cuts
            .iter()
            .map(|cut| {
                let seen = current
                    .iter()
                    .find(|(held, _)| held == cut)
                    .map_or(0, |(_, seen)| *seen);
                (cut.clone(), seen)
            })
            .collect();
        state.quic_datagram_delay = self.quic_datagram_delay;
        state.udp_intro_delay = self.udp_intro_delay;
        state
    }

    /// Delays every legacy UDP intro datagram (the packets that open a UDP
    /// connection, `PACKET_TYPE_INTRO`) by `delay`, one way, so UDP connects
    /// take longer while traffic on open connections, CONNECT messages
    /// included, is delivered as before. Survives
    /// [`Self::with_fault_injection`].
    #[cfg(any(test, feature = "testing"))]
    pub fn delay_udp_intros(&mut self, delay: Duration) -> &mut Self {
        self.udp_intro_delay = Some(delay);
        if let Some(injector) = crate::node::network_bridge::get_fault_injector(&self.name) {
            injector.lock().unwrap().udp_intro_delay = Some(delay);
        }
        self.install_fault_delivery_callback();
        self
    }

    /// Makes every node start a UDP dial at once beside each QUIC-native
    /// dial, as joiner and, unless `joiner_only`, as acceptor, so a pair is
    /// often handed both a native and a UDP connection and the survivor rule
    /// has to choose. As joiner only, an acceptor that takes inbound UDP
    /// (a gateway) sees the joiner's UDP dial arrive inbound.
    #[cfg(any(test, feature = "testing"))]
    pub fn with_udp_dial_beside_every_native_dial(&mut self, joiner_only: bool) -> &mut Self {
        crate::operations::connect::native_wire_trace::force_udp_beside_native(
            &self.name,
            joiner_only,
        );
        self
    }

    /// Stops every native connection of this network sending its first-frame
    /// probe, so one kept beside a UDP entry (option (b), 10.4 answer 2)
    /// carries no frame from the peer and has to expire, leaving UDP.
    #[cfg(any(test, feature = "testing"))]
    pub fn without_native_probes(&mut self) -> &mut Self {
        crate::operations::connect::native_wire_trace::suppress_native_probe(&self.name);
        self
    }

    /// Delays every QUIC-class datagram between any two nodes by `delay`,
    /// one way; every other datagram is delivered as before. A test slows
    /// native setups this way (each takes a few round trips) without slowing
    /// UDP connects. Survives [`Self::with_fault_injection`] and
    /// [`Self::clear_fault_injection`]. A datagram a drop rule or cut drops
    /// is still dropped.
    #[cfg(any(test, feature = "testing"))]
    pub fn delay_quic_datagrams(&mut self, delay: Duration) -> &mut Self {
        self.quic_datagram_delay = Some(delay);
        if let Some(injector) = crate::node::network_bridge::get_fault_injector(&self.name) {
            injector.lock().unwrap().quic_datagram_delay = Some(delay);
        }
        self.install_fault_delivery_callback();
        self
    }

    /// Makes `run_simulation_direct` send every node, at virtual time `at`,
    /// one QUIC Initial-shaped datagram from an address no node knows (a
    /// stranger), and returns a handle that reads, after the run, what each
    /// node's socket did with it. A node with a live QUIC endpoint refuses
    /// it as `not_allowed` (its allow-set is empty); a node without one
    /// counts it `no_ingress`. Either way the node does not answer, so the
    /// probe changes nothing else in the run. `at` must be after every node
    /// has bound its socket; a node that had not records nothing.
    ///
    /// Only `run_simulation_direct` sends the probe; the other runners
    /// panic if one is set.
    ///
    /// # Panics
    /// If a probe is already set.
    #[cfg(any(test, feature = "testing"))]
    pub fn probe_quic_endpoints_at(&mut self, at: Duration) -> QuicEndpointProbe {
        use crate::transport::metrics::TRANSPORT_METRICS;
        assert!(
            self.quic_endpoint_probe.is_none(),
            "probe_quic_endpoints_at is already set for this network"
        );
        // One stranger per node, in a ULA prefix named by this network, so
        // simulations running at once in one process do not share one.
        let network = self
            .name
            .bytes()
            .fold(0xcbf2_9ce4_8422_2325u64, |hash, byte| {
                (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
            });
        let mut nodes: Vec<(NodeLabel, SocketAddr)> = self
            .node_addresses
            .iter()
            .map(|(label, addr)| (label.clone(), *addr))
            .collect();
        nodes.sort_by_key(|(label, _)| label.to_string());
        let pairs: Vec<(SocketAddr, SocketAddr)> = nodes
            .into_iter()
            .enumerate()
            .map(|(index, (_, node))| {
                let [a, b, c, d] = [
                    (network >> 48) as u16,
                    (network >> 32) as u16,
                    (network >> 16) as u16,
                    network as u16,
                ];
                let ip = std::net::Ipv6Addr::new(0xfd59, a, b, c, d, 0, 0, index as u16 + 1);
                let stranger = SocketAddr::new(ip.into(), 40_000);
                TRANSPORT_METRICS.watch_quic_ingress(stranger);
                (node, stranger)
            })
            .collect();
        self.quic_endpoint_probe = Some((at, pairs.clone()));
        QuicEndpointProbe { pairs }
    }

    /// Spawns the probe `probe_quic_endpoints_at` asked for, if any.
    #[cfg(any(test, feature = "testing"))]
    fn spawn_quic_endpoint_probe(&self) {
        let Some((at, pairs)) = self.quic_endpoint_probe.clone() else {
            return;
        };
        let (network, time) = (self.name.clone(), self.virtual_time.clone());
        GlobalExecutor::spawn(async move {
            use crate::simulation::TimeSource;
            time.sleep_until(u64::try_from(at.as_nanos()).unwrap_or(u64::MAX))
                .await;
            let mut initial = vec![0xC0, 0, 0, 0, 1, 8];
            initial.resize(1200, 0);
            for (node, stranger) in pairs {
                crate::transport::in_memory_socket::deliver_packet_to_network(
                    &network,
                    node,
                    initial.clone(),
                    stranger,
                );
            }
        });
    }

    /// The type name of the clock the QUIC endpoint of the node `label` was
    /// built on, once the node has bound its socket; `None` if it built no
    /// endpoint (QUIC off, or the bind failed).
    #[cfg(any(test, feature = "testing"))]
    pub fn quic_endpoint_clock(&self, label: &NodeLabel) -> Option<&'static str> {
        let addr = *self.node_addresses.get(label)?;
        crate::transport::in_memory_socket::quic_endpoint_clock(&self.name, addr)
    }

    /// Whether the transport of the node `label` started its QUIC accept
    /// loop, which it does only when it has an endpoint and the node passed
    /// it a task registrar.
    #[cfg(any(test, feature = "testing"))]
    pub fn quic_accept_loop_started(&self, label: &NodeLabel) -> bool {
        self.node_addresses.get(label).is_some_and(|addr| {
            crate::transport::in_memory_socket::quic_accept_loop_started(&self.name, *addr)
        })
    }

    /// Panics if a QUIC endpoint probe is set: only `run_simulation_direct`
    /// sends one, and a probe that silently never ran would fail later
    /// with a misleading message.
    fn assert_no_quic_endpoint_probe(&self) {
        assert!(
            self.quic_endpoint_probe.is_none(),
            "probe_quic_endpoints_at is only honoured by run_simulation_direct"
        );
    }
}

/// What each node's socket did with the stranger's datagram that
/// [`SimNetwork::probe_quic_endpoints_at`] sent it.
#[cfg(any(test, feature = "testing"))]
#[derive(Debug)]
#[must_use = "read the probe's outcomes after the run"]
pub struct QuicEndpointProbe {
    pairs: Vec<(SocketAddr, SocketAddr)>,
}

#[cfg(any(test, feature = "testing"))]
impl QuicEndpointProbe {
    /// Per node address, the outcome labels recorded for the probe
    /// datagram (`"not_allowed"`: a live endpoint refused it;
    /// `"no_ingress"`: no endpoint). Empty if the node never read it.
    pub fn outcomes(&self) -> Vec<(SocketAddr, Vec<&'static str>)> {
        use crate::transport::metrics::TRANSPORT_METRICS;
        self.pairs
            .iter()
            .map(|(node, stranger)| {
                let labels = TRANSPORT_METRICS
                    .quic_ingress_from(*stranger)
                    .into_iter()
                    .map(|outcome| outcome.label())
                    .collect();
                (*node, labels)
            })
            .collect()
    }
}

#[cfg(any(test, feature = "testing"))]
impl Drop for QuicEndpointProbe {
    /// Stops recording datagrams from the probe's strangers.
    fn drop(&mut self) {
        use crate::transport::metrics::TRANSPORT_METRICS;
        for (_, stranger) in &self.pairs {
            TRANSPORT_METRICS.unwatch_quic_ingress(*stranger);
        }
    }
}

impl SimNetwork {
    pub fn with_start_backoff(&mut self, value: Duration) {
        self.start_backoff = value;
    }

    /// Make a specific node in `run_controlled_simulation` wait `delay` of
    /// virtual time before starting, so it joins after earlier nodes have
    /// already formed (or saturated) the ring.
    pub fn with_node_start_delay(&mut self, label: NodeLabel, delay: Duration) -> &mut Self {
        self.node_start_delays.insert(label, delay);
        self
    }

    /// Enables the chaos driver which periodically crashes and restarts nodes.
    pub fn with_churn(&mut self, config: ChurnConfig) -> &mut Self {
        self.churn_config = Some(config);
        self
    }

    /// Inject a controllable hosting clock into every node this network builds,
    /// so hosting-cache TTL and subscription-lease eviction advance only when
    /// the sim advances the clock. Returns a handle the test can advance
    /// directly (e.g. before/after the run); for mid-run advancement under the
    /// turmoil-based `run_controlled_simulation`, schedule
    /// [`SimOperation::AdvanceHostingClock`] instead (the runner advances THIS
    /// same clock in-order with the other events).
    ///
    /// Enables deterministic eviction/TTL simulations (#4642 piece A) that were
    /// previously impossible because `HostingManager` hardcoded the wall clock.
    /// Pair with [`with_hosting_budget`](Self::with_hosting_budget) to force
    /// cache pressure. Idempotent: repeated calls reuse the existing clock.
    pub fn enable_hosting_time_control(
        &mut self,
    ) -> crate::util::time_source::SharedMockTimeSource {
        use crate::util::time_source::{DynTimeSource, SharedMockTimeSource};
        let clock = self
            .hosting_clock
            .get_or_insert_with(SharedMockTimeSource::new)
            .clone();
        // `config_gateways` / `config_nodes` already ran during
        // `SimNetwork::new()` with the override still `None`, so patch the
        // already-built node/gateway configs here (mirrors
        // `with_governance_config`). Without this the builders keep the
        // production wall clock and the injection is silently a no-op.
        let dyn_clock: DynTimeSource = std::sync::Arc::new(clock.clone());
        for (builder, _) in self.gateways.iter_mut() {
            builder.config.hosting_time_source_override = Some(dyn_clock.clone());
        }
        for (builder, _) in self.nodes.iter_mut() {
            builder.config.hosting_time_source_override = Some(dyn_clock.clone());
        }
        clock
    }

    /// The controllable hosting clock, if [`enable_hosting_time_control`] was
    /// called. Advancing it moves every node's hosting TTL/eviction clock
    /// forward deterministically.
    ///
    /// [`enable_hosting_time_control`]: Self::enable_hosting_time_control
    pub fn hosting_clock(&self) -> Option<crate::util::time_source::SharedMockTimeSource> {
        self.hosting_clock.clone()
    }

    /// Give every node this network builds `budget` as its transient
    /// connection budget. Call before `start*`.
    pub fn with_transient_budget(&mut self, budget: usize) -> &mut Self {
        self.transient_budget_override = Some(budget);
        // Patch already-built configs (see `with_hosting_budget`).
        for (builder, _) in self.gateways.iter_mut() {
            builder.config.transient_budget = budget;
        }
        for (builder, _) in self.nodes.iter_mut() {
            builder.config.transient_budget = budget;
        }
        self
    }

    /// Have every node this network builds probe a gateway for its version
    /// every `interval` (with the probe's jitter), in place of the production
    /// interval (`ring::GATEWAY_VERSION_PROBE_INTERVAL`, 4 h), so a run of a
    /// few minutes sees probes. Call before `start*`.
    ///
    /// # Panics
    ///
    /// If `interval` is under 1 s: the probe loop works in whole seconds, so
    /// a shorter interval would run as a 1 s period with no jitter.
    pub fn with_gateway_version_probe_interval(&mut self, interval: Duration) -> &mut Self {
        assert!(
            interval >= Duration::from_secs(1),
            "gateway version probe interval must be at least 1 s, got {interval:?}"
        );
        self.gateway_version_probe_interval_override = Some(interval);
        for (builder, _) in self.gateways.iter_mut() {
            builder.config.gateway_version_probe_interval = Some(interval);
        }
        for (builder, _) in self.nodes.iter_mut() {
            builder.config.gateway_version_probe_interval = Some(interval);
        }
        self
    }

    /// Give every node this network builds `base` as the base interval of its
    /// connect-failure backoff, in place of `FREENET_BACKOFF_BASE_SECS` (which
    /// the CI workflow sets to 5 s). A test whose outcome depends on how long
    /// a failed joiner waits pins it here, so it means the same on every
    /// machine. Call before `start*`.
    pub fn with_connect_backoff_base(&mut self, base: Duration) -> &mut Self {
        self.connect_backoff_base_override = Some(base);
        for (builder, _) in self.gateways.iter_mut() {
            builder.config.connect_backoff_base = Some(base);
        }
        for (builder, _) in self.nodes.iter_mut() {
            builder.config.connect_backoff_base = Some(base);
        }
        self
    }

    /// Set the per-node hosting-cache byte budget (`max_hosting_storage`) for
    /// every node this network builds. A tiny budget forces cache pressure so a
    /// test can observe demand-driven eviction of low-demand contracts
    /// (#4642 piece A). Pair with [`enable_hosting_time_control`] so aged
    /// entries actually cross the TTL gate.
    ///
    /// [`enable_hosting_time_control`]: Self::enable_hosting_time_control
    pub fn with_hosting_budget(&mut self, budget_bytes: u64) -> &mut Self {
        self.hosting_budget_override = Some(budget_bytes);
        // Patch already-built configs (see `with_governance_config`).
        for (builder, _) in self.gateways.iter_mut() {
            std::sync::Arc::make_mut(&mut builder.config.config).max_hosting_storage = budget_bytes;
        }
        for (builder, _) in self.nodes.iter_mut() {
            std::sync::Arc::make_mut(&mut builder.config.config).max_hosting_storage = budget_bytes;
        }
        self
    }

    /// Override the Tier-0 (unsubscribed) hosted-contract count bound on every
    /// node this network builds. When `hold_existing` is true, each node holds
    /// its startup-seeded Tier-0 count through `STARTUP_SHRINK_GRACE` and then
    /// paces down toward `cap` on each 60 s maintenance sweep, mirroring an
    /// upgraded node restoring an over-bound set from storage.
    pub fn with_tier0_count_cap(&mut self, cap: u64, hold_existing: bool) -> &mut Self {
        self.tier0_count_cap_override = Some((cap, hold_existing));
        for (builder, _) in self.gateways.iter_mut() {
            builder.config.tier0_count_cap_override = Some((cap, hold_existing));
        }
        for (builder, _) in self.nodes.iter_mut() {
            builder.config.tier0_count_cap_override = Some((cap, hold_existing));
        }
        self
    }

    /// Make `Self::run_controlled_simulation` wait
    /// for the ring to form before firing any scheduled operation: the
    /// controlled-event client blocks until at least `min_fraction` of this
    /// network's peers (gateways + nodes) have joined — registered a topology
    /// snapshot, which a peer only does once its own address is established
    /// (`peer_ready`) — or `max_wait` virtual time elapses, whichever comes
    /// first.
    ///
    /// Without this, operations fire after a fixed 3s warmup and race topology
    /// formation; a node whose one-shot, no-retry GET fires before it finishes
    /// joining is rejected with `PeerNotJoined` and never dispatches, so a
    /// cold-start reliability metric ends up measuring join speed rather than
    /// GET reliability. Opt-in; the default is the historical fixed-warmup
    /// behavior. See the `wait_for_join_before_ops` field.
    #[allow(dead_code)]
    pub fn wait_for_join_convergence_before_ops(
        &mut self,
        min_fraction: f64,
        max_wait: Duration,
    ) -> &mut Self {
        // Clamp to [0, 1]: a fraction > 1.0 would make the target unreachable
        // and always burn the full `max_wait` before proceeding.
        self.wait_for_join_before_ops = Some((min_fraction.clamp(0.0, 1.0), max_wait));
        self
    }

    /// Make `Self::run_controlled_simulation` wait, after any join barrier,
    /// until every listed ring link exists (each node holds the other, by
    /// public key, as a ring connection) before firing any scheduled
    /// operation, polling once a virtual second. If `max_wait` passes first,
    /// NO scheduled operation fires, and
    /// [`ControlledSimulationResult::link_wait`] names the links still
    /// missing. The caller must assert [`LinkWait::assert_formed`]: the run
    /// itself still returns normally when the links never formed.
    ///
    /// For a test whose operation needs particular links in place: a join
    /// barrier only counts peers with one ring connection.
    pub fn wait_for_links_before_ops(
        &mut self,
        links: Vec<(NodeLabel, NodeLabel)>,
        max_wait: Duration,
    ) -> &mut Self {
        self.wait_for_links_before_ops = Some((links, max_wait));
        self
    }

    /// Make `Self::run_controlled_simulation` record every node's established
    /// ring-connection count, read from its live Ring, at each of the given
    /// virtual times since the start (`ControlledSimulationResult::
    /// connection_count_probes`). End-of-run snapshots only show the final
    /// state; probes let a test check a premise at a given moment (for
    /// example that gateways were full before a join flood) or bound a peak.
    /// Nodes shut down once the operations client finishes, so a probe due
    /// after that is not recorded; a test can compare the number of probes
    /// recorded with the number it asked for to tell whether the run lasted.
    #[allow(dead_code)]
    pub fn with_connection_count_probes(
        &mut self,
        at: impl IntoIterator<Item = Duration>,
    ) -> &mut Self {
        let mut at: Vec<Duration> = at.into_iter().collect();
        at.sort();
        at.dedup();
        self.connection_count_probes = at;
        self
    }

    /// Override the delay the controlled-event client waits after triggering
    /// each scheduled *regular* operation (GET/PUT/etc.) before triggering the
    /// next. Default is a fixed 3s settle. Lower it for a test whose operations
    /// finish quickly against a formed network to avoid burning ~3s of virtual
    /// time — and the wall-clock to simulate it — per operation. Does not affect
    /// special in-client ops (clock advance, crash/recover). See the
    /// `controlled_op_interval` field.
    #[allow(dead_code)]
    pub fn with_controlled_op_interval(&mut self, interval: Duration) -> &mut Self {
        self.controlled_op_interval = Some(interval);
        self
    }

    /// Opt this simulation into advertising startup-hosted contracts
    /// (`SeedHostedContract`) through the neighbor-hosting mesh, so the
    /// terminal advertisement consult (hosting redesign piece C, invariant 5)
    /// can find a seeded off-path host. An advertising seed also registers
    /// local hosting interest, as production host formation does, so it
    /// serves the copy it advertises (#5846).
    ///
    /// OFF by default: a seeded host does NOT advertise (the harness's
    /// historical behavior), so a key-routed GET to a non-hosting region still
    /// dead-ends — which the migration dead-end controls rely on. A test that
    /// exercises the consult opts in here. Patches the already-built
    /// node/gateway configs.
    #[allow(dead_code)]
    pub fn enable_seeded_host_advertisements(&mut self) -> &mut Self {
        for (builder, _) in self.gateways.iter_mut() {
            builder.config.advertise_seeded_hosts = true;
        }
        for (builder, _) in self.nodes.iter_mut() {
            builder.config.advertise_seeded_hosts = true;
        }
        self
    }

    /// Enable summary-first PUT (#4642, step 3-bis) for this simulation by
    /// lowering the probe version floor to [`Self::SIM_MIGRATION_ENABLED_FLOOR`]
    /// (`(0,0,0)`) on every node.
    ///
    /// Summary-first PUT is OFF by default in every `SimNetwork` (the
    /// per-node floor defaults to the unreachable
    /// [`Self::SIM_MIGRATION_DISABLED_FLOOR`] — see `new_inner`), so this
    /// makes the probe/dispatch cascade genuinely opt-in: only a test that
    /// specifically exercises it calls this to force it ON regardless of
    /// build version; every other sim is left untouched. Patches already-built
    /// configs via `summary_first_put_floor_override`.
    #[allow(dead_code)]
    pub fn enable_summary_first_put(&mut self) -> &mut Self {
        let floor = Some(Self::SIM_MIGRATION_ENABLED_FLOOR);
        self.summary_first_put_floor_override = floor;
        for (builder, _) in self.gateways.iter_mut() {
            builder.config.summary_first_put_floor_override = floor;
        }
        for (builder, _) in self.nodes.iter_mut() {
            builder.config.summary_first_put_floor_override = floor;
        }
        self
    }

    /// State explicitly that this simulation exercises the hash-first summary
    /// exchange (#4965) by pinning the per-node floor to the always-passing
    /// [`Self::SIM_MIGRATION_ENABLED_FLOOR`].
    ///
    /// This is ALREADY the default for every `SimNetwork` (see `new_inner`),
    /// so calling it changes nothing — it exists so a test whose premise
    /// depends on hash-first being on says so at the call site instead of
    /// relying on a default that a future edit could flip out from under it.
    /// Mirrors [`disable_summary_first_put`](Self::disable_summary_first_put)'s
    /// belt-and-suspenders rationale, in the opposite direction.
    #[allow(dead_code)]
    pub fn enable_hash_first_summaries(&mut self) -> &mut Self {
        let floor = Some(Self::SIM_MIGRATION_ENABLED_FLOOR);
        self.hash_first_summaries_floor_override = floor;
        for (builder, _) in self.gateways.iter_mut() {
            builder.config.hash_first_summaries_floor_override = floor;
        }
        for (builder, _) in self.nodes.iter_mut() {
            builder.config.hash_first_summaries_floor_override = floor;
        }
        self
    }

    /// Turn the version-carrying connection ack (#5161) on by pinning the
    /// per-node floor to the always-passing
    /// [`Self::SIM_MIGRATION_ENABLED_FLOOR`], so a joiner learns the version of
    /// the gateway (or ack-racing peer) it connects to. The default (the
    /// production floor) passes it while this crate's version is at or above
    /// that floor; this pins it on for a test that must not depend on the
    /// floor.
    #[allow(dead_code)]
    pub fn enable_gateway_ack_version(&mut self) -> &mut Self {
        self.set_gateway_ack_version_floor(Some(Self::SIM_MIGRATION_ENABLED_FLOOR))
    }

    /// Turn the version-carrying connection ack (#5161) off by pinning the
    /// per-node floor out of reach ([`Self::SIM_MIGRATION_DISABLED_FLOOR`]): a
    /// regular node then never learns its gateway's version, as before #5161,
    /// so no version-gated feature runs on that link and no pair connects
    /// natively. For a test of that behaviour only, with the reason at the
    /// call site.
    #[allow(dead_code)]
    pub fn disable_gateway_ack_version(&mut self) -> &mut Self {
        self.set_gateway_ack_version_floor(Some(Self::SIM_MIGRATION_DISABLED_FLOOR))
    }

    fn set_gateway_ack_version_floor(&mut self, floor: Option<(u8, u8, u16)>) -> &mut Self {
        self.ack_version_floor_override = floor;
        for (builder, _) in self.gateways.iter_mut() {
            builder.config.ack_version_floor_override = floor;
        }
        for (builder, _) in self.nodes.iter_mut() {
            builder.config.ack_version_floor_override = floor;
        }
        self
    }

    /// Turn the originator target list (#5147) ON for this simulation by
    /// pinning the per-node version floor to the always-passing
    /// [`Self::SIM_MIGRATION_ENABLED_FLOOR`].
    ///
    /// Unlike [`enable_hash_first_summaries`](Self::enable_hash_first_summaries),
    /// this is NOT the default and the call is load-bearing: without it every
    /// peer falls back to the legacy `BroadcastTo` and the sim measures
    /// today's unsuppressed fan-out. That is exactly what the control arm of a
    /// suppression measurement wants, so the two arms differ by this one call.
    #[allow(dead_code)]
    pub fn enable_broadcast_target_list(&mut self) -> &mut Self {
        let floor = Some(Self::SIM_MIGRATION_ENABLED_FLOOR);
        self.broadcast_target_list_floor_override = floor;
        for (builder, _) in self.gateways.iter_mut() {
            builder.config.broadcast_target_list_floor_override = floor;
        }
        for (builder, _) in self.nodes.iter_mut() {
            builder.config.broadcast_target_list_floor_override = floor;
        }
        self
    }

    /// Force the originator target list OFF for this simulation.
    ///
    /// Already the default (see `new_inner`); exists so the CONTROL arm of a
    /// suppression measurement states its premise at the call site rather than
    /// depending on a default a future edit could flip.
    #[allow(dead_code)]
    pub fn disable_broadcast_target_list(&mut self) -> &mut Self {
        let floor = Some(Self::SIM_MIGRATION_DISABLED_FLOOR);
        self.broadcast_target_list_floor_override = floor;
        for (builder, _) in self.gateways.iter_mut() {
            builder.config.broadcast_target_list_floor_override = floor;
        }
        for (builder, _) in self.nodes.iter_mut() {
            builder.config.broadcast_target_list_floor_override = floor;
        }
        self
    }

    /// Disable Plumtree broadcast-tree pruning (`#6471`) on every node in this
    /// simulation by pinning `plumtree_floor_override` above the crate version.
    /// Used by isolated fan-out A/B tests (such as `#5147`) whose leg-accounting
    /// checks require a flat-fanout control arm.
    #[allow(dead_code)]
    pub fn disable_plumtree(&mut self) -> &mut Self {
        let floor = Some(Self::SIM_MIGRATION_DISABLED_FLOOR);
        self.plumtree_floor_override = floor;
        for (builder, _) in self.gateways.iter_mut() {
            builder.config.plumtree_floor_override = floor;
        }
        for (builder, _) in self.nodes.iter_mut() {
            builder.config.plumtree_floor_override = floor;
        }
        self
    }

    /// Set the version floor of `UpdateMsg::BroadcastDeltaDigest` on every node,
    /// so a peer advertising a version below `floor` (see
    /// `with_node_advertised_version`) is sent the full summary instead.
    #[allow(dead_code)]
    pub fn with_delta_summary_digest_floor(&mut self, floor: (u8, u8, u16)) -> &mut Self {
        self.delta_summary_digest_floor_override = Some(floor);
        for (builder, _) in self.gateways.iter_mut() {
            builder.config.delta_summary_digest_floor_override = Some(floor);
        }
        for (builder, _) in self.nodes.iter_mut() {
            builder.config.delta_summary_digest_floor_override = Some(floor);
        }
        self
    }

    /// Set the hash-first summary floor on every node, so a peer advertising a
    /// version below `floor` (see `with_node_advertised_version`) is treated as
    /// pre-hash-first: it is sent full-bytes summaries and no `SummaryRequest`.
    #[cfg(any(test, feature = "testing"))]
    pub fn with_hash_first_summaries_floor(&mut self, floor: (u8, u8, u16)) -> &mut Self {
        let floor = Some(floor);
        self.hash_first_summaries_floor_override = floor;
        for (builder, _) in self.gateways.iter_mut() {
            builder.config.hash_first_summaries_floor_override = floor;
        }
        for (builder, _) in self.nodes.iter_mut() {
            builder.config.hash_first_summaries_floor_override = floor;
        }
        self
    }

    /// Force the hash-first summary exchange OFF for this simulation by
    /// pinning the per-node floor to the unreachable
    /// [`Self::SIM_MIGRATION_DISABLED_FLOOR`], so every peer falls back to the
    /// full-bytes `InterestMessage::Summaries`.
    ///
    /// This is the PRE-0.2.116 fleet: it reproduces what an un-upgraded peer
    /// does.
    ///
    /// Note the override is per-node (`builder.config`), so a genuinely MIXED
    /// simulation — one peer at the floor, one below — is constructible by
    /// setting the two builders differently rather than using this helper,
    /// which sets every node uniformly. No such test exists yet. A sim that
    /// calls [`disable_gateway_ack_version`](Self::disable_gateway_ack_version)
    /// gets a one-sided version of it: a regular node never learns its
    /// gateway's version, so every gateway link runs digests one way and full
    /// bytes the other. Default sims no longer do (the ack is on).
    #[allow(dead_code)]
    pub fn disable_hash_first_summaries(&mut self) -> &mut Self {
        let floor = Some(Self::SIM_MIGRATION_DISABLED_FLOOR);
        self.hash_first_summaries_floor_override = floor;
        for (builder, _) in self.gateways.iter_mut() {
            builder.config.hash_first_summaries_floor_override = floor;
        }
        for (builder, _) in self.nodes.iter_mut() {
            builder.config.hash_first_summaries_floor_override = floor;
        }
        self
    }

    /// Force summary-first PUT OFF for this simulation by pinning the
    /// per-node probe version floor to the unreachable
    /// [`Self::SIM_MIGRATION_DISABLED_FLOOR`].
    ///
    /// The mirror of [`enable_summary_first_put`](Self::enable_summary_first_put):
    /// the cascade is already OFF by default in every sim, so this just makes a
    /// test's "summary-first PUT must stay off" premise explicit at the call site.
    #[allow(dead_code)]
    pub fn disable_summary_first_put(&mut self) -> &mut Self {
        let floor = Some(Self::SIM_MIGRATION_DISABLED_FLOOR);
        self.summary_first_put_floor_override = floor;
        for (builder, _) in self.gateways.iter_mut() {
            builder.config.summary_first_put_floor_override = floor;
        }
        for (builder, _) in self.nodes.iter_mut() {
            builder.config.summary_first_put_floor_override = floor;
        }
        self
    }

    /// Resolve a label to its full [`PeerKeyLocation`] (pub_key + address) from
    /// the already-built node/gateway configs. Returns `None` if the label is
    /// not found among this network's nodes. Must be called before the builders
    /// are drained into the run loop (i.e. before `run_controlled_simulation`).
    fn peer_key_location_for(&self, label: &NodeLabel) -> Option<PeerKeyLocation> {
        let builder = self
            .gateways
            .iter()
            .map(|(b, cfg)| (b, &cfg.label))
            .chain(self.nodes.iter().map(|(b, l)| (b, l)))
            .find(|(_, l)| *l == label)
            .map(|(b, _)| b)?;
        let addr = std::net::SocketAddr::new(
            builder.config.network_listener_ip,
            builder.config.network_listener_port,
        );
        Some(PeerKeyLocation::new(
            builder.config.key_pair.public().clone(),
            addr,
        ))
    }

    /// Preseed a **direct star** topology: inject a pre-formed ring connection
    /// between `host` and every label in `subscribers`, in BOTH directions, so
    /// that when the simulation starts the host already holds direct connections
    /// to all subscribers (and each subscriber to the host) — bypassing the
    /// organic ring-routed CONNECT handshake entirely.
    ///
    /// ## Why this exists (#4233)
    ///
    /// A faithful 40-80-subscriber direct star (the production-incident
    /// fan-out topology) cannot be bootstrapped organically in this Turmoil
    /// harness: ring-routed CONNECT cannot form that many direct connections to
    /// a single 1-gateway hub within the virtual-time budget — subscribers hit
    /// "at terminus, no uphill peers available — rejecting" and the simulation
    /// exhausts its whole schedule in topology formation before any UPDATE
    /// fires (N=8/16 form; N>=24 never finish). This primitive is the
    /// connection-side analogue of the `SeedHostedContract` contract preseed: it
    /// writes the ring connection state directly so the star exists at t=0 and
    /// the test can reach the sustained-fan-out broadcast phase it actually
    /// targets.
    ///
    /// ## What it injects — and what it leaves to the organic path
    ///
    /// Only the ring `Connection`/`Location` state is injected (via
    /// [`Ring::add_connection`](crate::ring::Ring::add_connection) at node
    /// startup). The underlying transport connection is materialized lazily on
    /// first send (until then the entry is marked preseeded, so the ghost
    /// sweep of #6666 leaves it), and each subscriber's interest/subscription is registered
    /// organically when it runs its real `Subscribe` op (which now routes
    /// directly to the host over the injected connection). So the genuine
    /// subscribe + interest + broadcast machinery is exercised unchanged; only
    /// the CONNECT handshake is replaced. See
    /// `apply_preseeded_connections` for the full mechanism.
    ///
    /// ## Caller responsibilities
    ///
    /// - The host's `max_connections` must be `>= subscribers.len()` (plus slack
    ///   for its own gateway-mesh connections), or the [`ConnectionManager`] cap
    ///   will reject the overflow connections at injection time (logged + skipped,
    ///   surfacing as a connectivity shortfall in the test's assertions).
    /// - Call this AFTER `SimNetwork::new*` and BEFORE
    ///   `run_controlled_simulation` (it mutates the builders in place; once they
    ///   are drained into the run loop the preseed list is consumed at startup).
    ///
    /// Panics if `host` or any subscriber label is not found in this network.
    pub fn preseed_direct_star(&mut self, host: &NodeLabel, subscribers: &[NodeLabel]) {
        let host_pkl = self
            .peer_key_location_for(host)
            .unwrap_or_else(|| panic!("preseed_direct_star: host {host:?} not found in network"));

        // Resolve every subscriber up front so we fail fast on a bad label and
        // do not partially mutate the builders.
        let sub_pkls: Vec<(NodeLabel, PeerKeyLocation)> = subscribers
            .iter()
            .map(|label| {
                let pkl = self.peer_key_location_for(label).unwrap_or_else(|| {
                    panic!("preseed_direct_star: subscriber {label:?} not found in network")
                });
                (label.clone(), pkl)
            })
            .collect();

        for (sub_label, sub_pkl) in sub_pkls {
            // host -> subscriber
            self.push_preseed_connection(host, sub_pkl);
            // subscriber -> host
            self.push_preseed_connection(&sub_label, host_pkl.clone());
        }
    }

    /// Append a single pre-formed connection to `label`'s builder. Internal
    /// helper for [`preseed_direct_star`](Self::preseed_direct_star).
    fn push_preseed_connection(&mut self, label: &NodeLabel, peer: PeerKeyLocation) {
        let builder = self
            .gateways
            .iter_mut()
            .find(|(_, cfg)| cfg.label == *label)
            .map(|(b, _)| b)
            .or_else(|| {
                self.nodes
                    .iter_mut()
                    .find(|(_, l)| *l == *label)
                    .map(|(b, _)| b)
            })
            .unwrap_or_else(|| {
                panic!("push_preseed_connection: label {label:?} not found in network")
            });
        builder.preseed_connections.push(peer);
    }

    /// Returns the VirtualTime instance for this simulation.
    ///
    /// VirtualTime is always enabled. Use this to advance time and control
    /// message delivery timing.
    ///
    /// # Example
    /// ```ignore
    /// let mut sim = SimNetwork::new(...).await;
    ///
    /// // Advance virtual time by 100ms
    /// sim.virtual_time().advance(Duration::from_millis(100));
    ///
    /// // Deliver pending messages
    /// let delivered = sim.advance_virtual_time();
    /// ```
    pub fn virtual_time(&self) -> &VirtualTime {
        &self.virtual_time
    }

    /// Configures fault injection for the network simulation.
    ///
    /// This enables deterministic fault injection using the simulation framework's
    /// `FaultConfig`. Faults include:
    /// - Message drops (via `message_loss_rate`) - deterministic with seeded RNG
    /// - Network partitions
    /// - Node crashes
    /// - Latency injection (via `latency_range`)
    ///
    /// VirtualTime is automatically used for deterministic latency injection.
    ///
    /// # Example
    /// ```ignore
    /// use freenet::simulation::FaultConfig;
    /// use std::time::Duration;
    ///
    /// let mut sim = SimNetwork::new(...).await;
    /// sim.with_fault_injection(FaultConfig::builder()
    ///     .message_loss_rate(0.1)
    ///     .latency_range(Duration::from_millis(10)..Duration::from_millis(50))
    ///     .build());
    ///
    /// // Advance time and deliver pending messages
    /// sim.virtual_time().advance(Duration::from_millis(100));
    /// sim.advance_virtual_time();
    /// ```
    pub fn with_fault_injection(&mut self, config: FaultConfig) {
        use crate::node::network_bridge::FaultInjectorState;
        // Use a derived seed for fault injection to maintain determinism
        let fault_seed = self.seed.wrapping_add(0xFA01_7777);
        // Always use VirtualTime for deterministic behavior
        let state = FaultInjectorState::new(self.with_quic_datagram_drops(config), fault_seed)
            .with_virtual_time(self.virtual_time.clone());
        let state = self.carry_quic_datagram_cuts(state);
        self.install_fault_injector(state);
    }

    /// `config` with every QUIC datagram drop rule this network holds:
    /// the rules `config` brings (from `FaultConfig::builder()`) are kept
    /// with those of `drop_quic_datagrams_between`, without duplicates, so
    /// they all outlive a replaced injector. With any rule, the delivery
    /// callback that applies them is installed.
    fn with_quic_datagram_drops(&mut self, mut config: FaultConfig) -> FaultConfig {
        for rule in config.quic_datagram_drops.drain(..) {
            if !self.quic_datagram_drops.contains(&rule) {
                self.quic_datagram_drops.push(rule);
            }
        }
        config.quic_datagram_drops = self.quic_datagram_drops.clone();
        #[cfg(any(test, feature = "testing"))]
        if !config.quic_datagram_drops.is_empty() {
            self.install_fault_delivery_callback();
        }
        config
    }

    /// Clears any configured fault injection and resets to default (VirtualTime
    /// only). QUIC datagram drop rules are kept.
    pub fn clear_fault_injection(&mut self) {
        self.init_default_fault_injection();
    }

    /// Configures fault injection with a custom VirtualTime instance.
    ///
    /// This is useful if you want to use a shared VirtualTime across multiple
    /// simulations or have more control over time advancement.
    ///
    /// For most cases, use [`with_fault_injection`](Self::with_fault_injection) instead,
    /// which uses the built-in VirtualTime.
    #[deprecated(
        since = "0.1.0",
        note = "VirtualTime is now always enabled. Use with_fault_injection() and virtual_time() instead."
    )]
    pub fn with_fault_injection_virtual_time(
        &mut self,
        config: FaultConfig,
        virtual_time: VirtualTime,
    ) {
        use crate::node::network_bridge::FaultInjectorState;
        let fault_seed = self.seed.wrapping_add(0xFA01_7777);
        let state = FaultInjectorState::new(self.with_quic_datagram_drops(config), fault_seed)
            .with_virtual_time(virtual_time);
        let state = self.carry_quic_datagram_cuts(state);
        self.install_fault_injector(state);
    }

    /// Advances virtual time and delivers pending messages.
    ///
    /// This should be called after advancing the VirtualTime instance to deliver
    /// messages whose deadlines have passed.
    ///
    /// Returns the number of messages delivered.
    pub fn advance_virtual_time(&mut self) -> usize {
        use crate::node::network_bridge::get_fault_injector;
        if let Some(injector) = get_fault_injector(&self.name) {
            let mut state = injector.lock().unwrap();
            state.advance_time()
        } else {
            0
        }
    }

    /// Advances virtual time by the given duration and delivers pending messages.
    ///
    /// This is a convenience method combining `virtual_time().advance()` and
    /// `advance_virtual_time()`.
    ///
    /// Returns the number of messages delivered.
    pub fn advance_time(&mut self, duration: Duration) -> usize {
        self.virtual_time.advance(duration);
        self.advance_virtual_time()
    }

    /// Returns the current network statistics from fault injection.
    ///
    /// These statistics track:
    /// - Messages sent, delivered, dropped
    /// - Drop reasons (loss rate, partition, crash)
    /// - Latency injection metrics
    pub fn get_network_stats(&self) -> Option<crate::node::network_bridge::NetworkStats> {
        use crate::node::network_bridge::get_fault_injector;
        get_fault_injector(&self.name).map(|injector| {
            let state = injector.lock().unwrap();
            state.stats().clone()
        })
    }

    /// Resets the network statistics.
    pub fn reset_network_stats(&mut self) {
        use crate::node::network_bridge::get_fault_injector;
        if let Some(injector) = get_fault_injector(&self.name) {
            let mut state = injector.lock().unwrap();
            state.reset_stats();
        }
    }

    // =========================================================================
    // Node Lifecycle Management (Crash/Restart)
    // =========================================================================

    /// Crashes a node, stopping its execution and blocking all messages to/from it.
    ///
    /// The node's task is aborted and all messages to/from its address are dropped.
    /// In-flight operations will fail. Use [`restart_node`](Self::restart_node) to
    /// bring the node back (note: restart is not yet implemented).
    ///
    /// # Example
    /// ```ignore
    /// let mut sim = SimNetwork::new(...).await;
    /// let handles = sim.start_with_rand_gen::<SmallRng>(seed, 10, 5).await;
    ///
    /// // Crash node "node-0"
    /// sim.crash_node(&NodeLabel::node(0));
    ///
    /// // Messages to/from this node will be dropped
    /// // Other nodes should handle the failure gracefully
    /// ```
    pub fn crash_node(&mut self, label: &NodeLabel) -> bool {
        use crate::node::network_bridge::get_fault_injector;

        // Get the node's address
        let addr = match self.node_addresses.get(label) {
            Some(addr) => *addr,
            None => {
                tracing::warn!(?label, "Cannot crash node: address not found");
                return false;
            }
        };

        // Mark as crashed in fault injector
        if let Some(injector) = get_fault_injector(&self.name) {
            let mut state = injector.lock().unwrap();
            state.config.crash_node(addr);
            tracing::info!(?label, ?addr, "Node marked as crashed in fault injector");
        }

        // Abort the running task if we have a handle
        if let Some(running) = self.running_nodes.remove(label) {
            running.abort_handle.abort();
            tracing::info!(?label, "Node task aborted");
            true
        } else {
            tracing::warn!(
                ?label,
                "Node not found in running_nodes (may not be started yet)"
            );
            false
        }
    }

    /// Recovers a crashed node, allowing messages to flow again.
    ///
    /// This removes the node from the crashed set, but does NOT restart the node's
    /// execution. The node will not process messages, but other nodes can attempt
    /// to reach it (messages won't be dropped due to crash status).
    ///
    /// For full restart, see the roadmap in `docs/architecture/simulation-testing-design.md`.
    pub fn recover_node(&mut self, label: &NodeLabel) -> bool {
        use crate::node::network_bridge::get_fault_injector;

        let addr = match self.node_addresses.get(label) {
            Some(addr) => addr,
            None => {
                tracing::warn!(?label, "Cannot recover node: address not found");
                return false;
            }
        };

        if let Some(injector) = get_fault_injector(&self.name) {
            let mut state = injector.lock().unwrap();
            state.config.recover_node(addr);
            tracing::info!(
                ?label,
                ?addr,
                "Node recovered (no longer marked as crashed)"
            );
            true
        } else {
            false
        }
    }

    /// Checks if a node is currently marked as crashed.
    pub fn is_node_crashed(&self, label: &NodeLabel) -> bool {
        use crate::node::network_bridge::get_fault_injector;

        let addr = match self.node_addresses.get(label) {
            Some(addr) => addr,
            None => return false,
        };

        if let Some(injector) = get_fault_injector(&self.name) {
            let state = injector.lock().unwrap();
            state.config.is_crashed(addr)
        } else {
            false
        }
    }

    /// Returns the socket address for a node label, if known.
    pub fn node_address(&self, label: &NodeLabel) -> Option<SocketAddr> {
        self.node_addresses.get(label).copied()
    }

    /// Returns all node labels and their addresses.
    pub fn all_node_addresses(&self) -> &HashMap<NodeLabel, SocketAddr> {
        &self.node_addresses
    }

    /// Restarts a crashed node, preserving its identity.
    ///
    /// This method:
    /// 1. Retrieves the saved configuration (keypair, data directory, location)
    /// 2. Unregisters the old peer from the transport layer
    /// 3. Creates a new node with the same identity
    /// 4. Starts the node task
    ///
    /// # What's Preserved
    /// - **Keypair/identity**: Same public key and address
    /// - **Data directory path**: Same location for any disk-based storage
    /// - **Network location**: Same ring location
    /// - **Gateway configs**: Same gateway connections
    ///
    /// # What's NOT Preserved (Current Limitation)
    /// - **In-memory state**: Memory caches are lost on crash
    /// - **In-flight transactions**: Any pending operations are lost
    /// - **Contract state**: Currently stored on disk (SQLite), which may or may not
    ///   survive the abrupt task abort depending on flush timing
    ///
    /// # Future Work
    /// For truly deterministic state persistence, we need to implement shared
    /// in-memory storage using `MockStateStorage` instead of SQLite. This would
    /// require making `Executor` generic over the storage type.
    ///
    /// # Arguments
    /// * `label` - The label of the node to restart
    /// * `seed` - Seed for random event generation
    /// * `max_contract_num` - Maximum number of contracts for event generation
    /// * `iterations` - Number of iterations for event generation
    ///
    /// # Returns
    /// * `Some(JoinHandle)` if restart was successful
    /// * `None` if the node config was not found or restart failed
    ///
    /// # Example
    /// ```ignore
    /// // Crash a node
    /// sim.crash_node(&label);
    /// assert!(sim.is_node_crashed(&label));
    ///
    /// // Restart it with same identity
    /// let handle = sim.restart_node::<SmallRng>(&label, 0x5678, 10, 5).await;
    /// assert!(handle.is_some());
    /// assert!(!sim.is_node_crashed(&label));
    /// ```
    pub async fn restart_node<R>(
        &mut self,
        label: &NodeLabel,
        seed: u64,
        max_contract_num: usize,
        iterations: usize,
    ) -> Option<tokio::task::JoinHandle<anyhow::Result<()>>>
    where
        R: crate::client_events::test::RandomEventGenerator + Send + 'static,
    {
        self.assert_no_quic_endpoint_probe();
        use crate::node::network_bridge::get_fault_injector;
        use crate::transport::in_memory_socket::unregister_socket;

        // Get the saved restartable config
        let restart_config = match self.restartable_configs.get(label) {
            Some(config) => config.clone(),
            None => {
                tracing::warn!(?label, "Cannot restart node: config not found");
                return None;
            }
        };

        // Get the node address
        let node_addr = match self.node_addresses.get(label) {
            Some(addr) => *addr,
            None => {
                tracing::warn!(?label, "Cannot restart node: address not found");
                return None;
            }
        };

        tracing::info!(?label, ?node_addr, "Restarting node with persisted state");

        // Unregister the old socket from transport (the new node will re-register)
        unregister_socket(&self.name, &node_addr);

        // Clear crash status in fault injector
        if let Some(injector) = get_fault_injector(&self.name) {
            let mut state = injector.lock().unwrap();
            state.config.recover_node(&node_addr);
        }

        // Create a new Builder with the saved configuration
        let event_listener = {
            #[cfg(feature = "trace-ot")]
            {
                use crate::tracing::OTEventRegister;
                CombinedRegister::new([
                    self.event_listener.trait_clone(),
                    Box::new(OTEventRegister::new()),
                ])
            }
            #[cfg(not(feature = "trace-ot"))]
            {
                self.event_listener.clone()
            }
        };

        let builder = Builder::build(
            restart_config.config.clone(),
            event_listener,
            format!("{}-{}", self.name, label),
            restart_config.rng_seed,
            self.name.clone(),
        );

        // Calculate total peers for event generation params
        let total_peer_num = self.labels.len();

        // Create user events for the restarted node
        let mut user_events = MemoryEventsGen::<R>::new_with_seed(
            self.receiver_ch.clone(),
            restart_config.config.key_pair.public().clone(),
            seed,
        );
        user_events.rng_params(label.number(), total_peer_num, max_contract_num, iterations);

        // Create the appropriate span
        let span = if restart_config.is_gateway {
            tracing::info_span!("in_mem_gateway_restart", %label)
        } else {
            tracing::info_span!("in_mem_node_restart", %label)
        };

        // Start the node task with shared storage for state persistence
        let shared_storage = restart_config.shared_storage.clone();
        let node_task = async move {
            builder
                .run_node_with_shared_storage(user_events, span, shared_storage)
                .await
        };
        let handle = GlobalExecutor::spawn(node_task);

        // Track the new running node
        self.running_nodes.insert(
            label.clone(),
            RunningNode {
                label: label.clone(),
                addr: node_addr,
                abort_handle: handle.abort_handle(),
            },
        );

        tracing::info!(?label, "Node restarted successfully with persisted state");
        Some(handle)
    }

    #[allow(dead_code)]
    pub(crate) fn connection_manager(&self, label: &NodeLabel) -> Option<&ConnectionManager> {
        self.connection_managers.get(label)
    }

    pub fn has_connection_or_pending(&self, label: &NodeLabel, addr: SocketAddr) -> Option<bool> {
        self.connection_managers
            .get(label)
            .map(|cm| cm.has_connection_or_pending(addr))
    }

    /// Injects a pending reservation backdated by `age`, simulating a failed ConnectOp.
    pub fn inject_stale_reservation(
        &self,
        label: &NodeLabel,
        addr: SocketAddr,
        location: Location,
        age: Duration,
    ) -> bool {
        if let Some(cm) = self.connection_managers.get(label) {
            let created = tokio::time::Instant::now() - age;
            cm.inject_reservation(addr, location, created);
            true
        } else {
            false
        }
    }

    pub fn connection_count(&self, label: &NodeLabel) -> Option<usize> {
        self.connection_managers
            .get(label)
            .map(|cm| cm.connection_count())
    }

    /// Add a ring entry at `addr` to `label`'s ring with no transport behind
    /// it, under a fresh key, as an upstream skew leaves one (#6666). Returns
    /// whether the ring holds it afterwards.
    pub fn add_ring_entry_without_transport(&self, label: &NodeLabel, addr: SocketAddr) -> bool {
        self.connection_managers.get(label).is_some_and(|cm| {
            cm.add_connection(
                Location::from_address(&addr),
                addr,
                crate::transport::TransportKeypair::new().public().clone(),
                false,
            );
            cm.is_in_ring(addr)
        })
    }

    /// Mark `label`'s ring entry at `addr` as preseeded, so the ghost sweep
    /// leaves it (a control for a test that injects one).
    #[cfg(any(test, feature = "testing", feature = "simulation_tests"))]
    pub fn mark_ring_entry_preseeded(&self, label: &NodeLabel, addr: SocketAddr) -> bool {
        self.connection_managers.get(label).is_some_and(|cm| {
            cm.mark_preseeded(addr);
            cm.is_preseeded(addr)
        })
    }

    /// Whether `label`'s ring holds an entry at exactly `addr`.
    pub fn ring_holds(&self, label: &NodeLabel, addr: SocketAddr) -> bool {
        self.connection_managers
            .get(label)
            .is_some_and(|cm| cm.is_in_ring(addr))
    }

    /// Returns the number of pending reservations (including stale ones) for a node.
    pub fn reserved_connections_count(&self, label: &NodeLabel) -> Option<usize> {
        self.connection_managers
            .get(label)
            .map(|cm| cm.get_reserved_connections())
    }

    /// Runs cleanup on stale pending reservations for a node.
    /// Returns the number of stale entries removed.
    pub fn cleanup_stale_reservations(&self, label: &NodeLabel) -> Option<usize> {
        self.connection_managers
            .get(label)
            .map(|cm| cm.cleanup_stale_reservations())
    }

    /// Tests whether the node's connection manager would accept a new connection
    /// from the given address and location.
    pub fn should_accept(
        &self,
        label: &NodeLabel,
        location: Location,
        addr: SocketAddr,
    ) -> Option<bool> {
        self.connection_managers
            .get(label)
            .map(|cm| cm.should_accept(location, addr))
    }

    /// Checks if a node has a saved configuration for restart.
    pub fn can_restart(&self, label: &NodeLabel) -> bool {
        self.restartable_configs.contains_key(label)
    }

    #[allow(unused)]
    pub fn debug(&mut self) {
        self.clean_up_tmp_dirs = false;
    }

    /// Picks a deterministic, network-unique loopback port for peer `peer_index`.
    ///
    /// The port is derived from the peer's seed in `50000..60000`. Drawn
    /// independently, two of a network's peers often get the same port: about
    /// 40% of 100-peer networks and nearly every 300-peer one. Two nodes bound
    /// to one address cross-wire: the later bind takes every packet, and the
    /// other node never completes a handshake or gets a ring connection
    /// (#5864). So a peer whose derived port an earlier peer of this network
    /// already holds moves to the next free one. Peers whose derived port is
    /// free keep it, so networks without a collision are unchanged; in a
    /// network with one, the moved peer's address and ring location differ
    /// from what the same seed gave before this allocation was added.
    fn allocate_deterministic_port(&self, peer_index: usize) -> u16 {
        let taken: HashSet<u16> = self.node_addresses.values().map(|a| a.port()).collect();
        let peer_seed = self.derive_peer_seed(peer_index);
        next_free_sim_port(peer_seed, &taken)
    }

    async fn config_gateways(&mut self, num: NonZeroUsize) {
        info!("Building {} gateways", num);
        let mut configs = Vec::with_capacity(num.into());
        for node_no in 0..num.into() {
            let label = NodeLabel::gateway(&self.name, node_no);
            // Use an explicit per-gateway port when the test requested specific
            // ring locations (see `new_with_peer_locations`); otherwise the
            // deterministic derived port.
            let port = match &self.gateway_port_override {
                Some(ports) => ports[node_no],
                None => self.allocate_deterministic_port(node_no),
            };
            let keypair = crate::transport::TransportKeypair::new();
            let ip = self.sim_ip(node_no);
            let addr: SocketAddr = (ip, port).into();
            let peer_key_location = PeerKeyLocation::new(keypair.public().clone(), addr);
            // Use location computed from address for consistency with PeerKeyLocation::location()
            let location = Location::from_address(&addr);

            // Track address for crash/restart operations
            self.node_addresses.insert(label.clone(), addr);

            let config_args = ConfigArgs {
                id: Some(format!("{label}")),
                mode: Some(OperationMode::Local),
                network_api: crate::config::NetworkArgs {
                    // Default to usize::MAX so tests don't trigger streaming unless
                    // explicitly opted in via with_streaming_threshold().
                    streaming_threshold: Some(self.streaming_threshold.unwrap_or(usize::MAX)),
                    // A simulation negotiates QUIC data with every pair unless the
                    // test opts back into the legacy UDP transport with
                    // `with_transport_quic("off")`. The values are pinned here so a
                    // change of the node default does not move simulations.
                    transport_quic: Some(crate::transport::quic::QuicMode::PREFER.to_string()),
                    quic_data_percent: Some("100".to_string()),
                    // Pin uncapped in simulations unless a test opts in via
                    // `with_node_total_bandwidth_limit`, so UDP-only sims
                    // (`with_transport_quic("off")`, where EgressCap uses RealTime)
                    // and throughput sims are unaffected by the production peer default (#6045).
                    total_bandwidth_limit: Some(0),
                    ..Default::default()
                },
                ..Default::default()
            };
            // TODO: it may be unnecessary use config_args.build() for the simulation. Related with the TODO in Config line 238
            let mut config = NodeConfig::new(config_args.build().await.unwrap())
                .await
                .unwrap();
            config.summary_first_put_floor_override = self.summary_first_put_floor_override;
            config.hash_first_summaries_floor_override = self.hash_first_summaries_floor_override;
            config.ack_version_floor_override = self.ack_version_floor_override;
            config.broadcast_target_list_floor_override = self.broadcast_target_list_floor_override;
            config.plumtree_floor_override = self.plumtree_floor_override;
            config.delta_summary_digest_floor_override = self.delta_summary_digest_floor_override;
            config.hosting_time_source_override = self
                .hosting_clock
                .clone()
                .map(|c| std::sync::Arc::new(c) as crate::util::time_source::DynTimeSource);
            if let Some(budget) = self.hosting_budget_override {
                std::sync::Arc::make_mut(&mut config.config).max_hosting_storage = budget;
            }
            config.tier0_count_cap_override = self.tier0_count_cap_override;
            if let Some(budget) = self.transient_budget_override {
                config.transient_budget = budget;
            }
            config.connect_backoff_base = self.connect_backoff_base_override;
            if let Some(interval) = self.gateway_version_probe_interval_override {
                config.gateway_version_probe_interval = Some(interval);
            }
            // Pinned to the release's own shares, like the QUIC mode and data
            // share above: a default simulation runs the native connect
            // configuration production runs. Pinned to the constants (not left
            // `None`) so a change to how a node resolves its default does not
            // move simulations, while a deliberate release change to
            // `QUIC_NATIVE_PERCENT` / `GATEWAY_NATIVE_JOIN_PERCENT` does. A test
            // of the legacy UDP connect opts out with `with_udp_connect`.
            config.native_connect_override = Some(SIM_NATIVE_CONNECT_PERCENT);
            config.native_gateway_join_override = Some(SIM_NATIVE_GATEWAY_JOIN_PERCENT);
            config.key_pair = keypair;
            config.network_listener_ip = ip;
            config.network_listener_port = port;
            config.with_own_addr(addr);
            config
                .with_location(location)
                .max_hops_to_live(self.ring_max_htl)
                .max_number_of_connections(self.max_connections)
                .min_number_of_connections(self.min_connections)
                .is_gateway()
                .rnd_if_htl_above(self.rnd_if_htl_above);
            // Disable readiness gating in SimNetwork by default
            config.relay_ready_connections = Some(0);
            self.event_listener
                .add_node(label.clone(), config.key_pair.public().clone());
            configs.push((
                config,
                GatewayConfig {
                    label,
                    peer_key_location,
                    location,
                },
            ));
        }
        // All gateways are passive - they don't initiate connections to other gateways.
        // This ensures deterministic startup order where only regular nodes initiate connections.
        for config in &mut configs {
            config.0.should_connect = false;
        }

        let gateways: Vec<_> = configs.iter().map(|(_, gw)| gw.clone()).collect();
        // Store all gateway configs for use when restarting non-gateway nodes
        self.all_gateway_configs = gateways.clone();

        // Note: Gateways don't need to know about each other - they are passive entry points.
        // Only regular nodes need to know about gateways. This simplifies the topology and
        // improves determinism by avoiding gateway-to-gateway connection attempts.
        for (this_node, this_config) in configs {
            let event_listener = {
                #[cfg(feature = "trace-ot")]
                {
                    use crate::tracing::OTEventRegister;
                    CombinedRegister::new([
                        self.event_listener.trait_clone(),
                        Box::new(OTEventRegister::new()),
                    ])
                }
                #[cfg(not(feature = "trace-ot"))]
                {
                    self.event_listener.clone()
                }
            };
            let peer_seed = self.derive_peer_seed(this_config.label.number());
            let gateway = Builder::build(
                this_node,
                event_listener,
                format!("{}-{label}", self.name, label = this_config.label),
                peer_seed,
                self.name.clone(),
            );
            self.gateways.push((gateway, this_config));
        }
    }

    async fn config_nodes(&mut self, num: usize) {
        info!("Building {} regular nodes", num);
        let gateways: Vec<_> = self
            .gateways
            .iter()
            .map(|(_node, config)| config)
            .cloned()
            .collect();

        for node_no in self.number_of_gateways..num + self.number_of_gateways {
            let label = NodeLabel::node(&self.name, node_no);

            let config_args = ConfigArgs {
                id: Some(format!("{label}")),
                mode: Some(OperationMode::Local),
                network_api: crate::config::NetworkArgs {
                    // Default to usize::MAX so tests don't trigger streaming unless
                    // explicitly opted in via with_streaming_threshold().
                    streaming_threshold: Some(self.streaming_threshold.unwrap_or(usize::MAX)),
                    // A simulation negotiates QUIC data with every pair unless the
                    // test opts back into the legacy UDP transport with
                    // `with_transport_quic("off")`. The values are pinned here so a
                    // change of the node default does not move simulations.
                    transport_quic: Some(crate::transport::quic::QuicMode::PREFER.to_string()),
                    quic_data_percent: Some("100".to_string()),
                    // Pin uncapped in simulations unless a test opts in via
                    // `with_node_total_bandwidth_limit`, so UDP-only sims
                    // (`with_transport_quic("off")`, where EgressCap uses RealTime)
                    // and throughput sims are unaffected by the production peer default (#6045).
                    total_bandwidth_limit: Some(0),
                    ..Default::default()
                },
                ..Default::default()
            };
            let mut config = NodeConfig::new(config_args.build().await.unwrap())
                .await
                .unwrap();
            config.summary_first_put_floor_override = self.summary_first_put_floor_override;
            config.hash_first_summaries_floor_override = self.hash_first_summaries_floor_override;
            config.ack_version_floor_override = self.ack_version_floor_override;
            config.broadcast_target_list_floor_override = self.broadcast_target_list_floor_override;
            config.plumtree_floor_override = self.plumtree_floor_override;
            config.delta_summary_digest_floor_override = self.delta_summary_digest_floor_override;
            config.hosting_time_source_override = self
                .hosting_clock
                .clone()
                .map(|c| std::sync::Arc::new(c) as crate::util::time_source::DynTimeSource);
            if let Some(budget) = self.hosting_budget_override {
                std::sync::Arc::make_mut(&mut config.config).max_hosting_storage = budget;
            }
            config.tier0_count_cap_override = self.tier0_count_cap_override;
            if let Some(budget) = self.transient_budget_override {
                config.transient_budget = budget;
            }
            config.connect_backoff_base = self.connect_backoff_base_override;
            if let Some(interval) = self.gateway_version_probe_interval_override {
                config.gateway_version_probe_interval = Some(interval);
            }
            // Pinned like the gateway site above: the release's native shares.
            config.native_connect_override = Some(SIM_NATIVE_CONNECT_PERCENT);
            config.native_gateway_join_override = Some(SIM_NATIVE_GATEWAY_JOIN_PERCENT);
            for (
                gateway_no,
                GatewayConfig {
                    peer_key_location,
                    location,
                    ..
                },
            ) in gateways.iter().enumerate()
            {
                // Marked by default (`SIM_GATEWAYS_MARKED_NATIVE`): a default
                // joiner tries a native gateway join first.
                // `with_unmarked_gateways` runs today's published index, which
                // marks no gateway.
                let gateway_addr = peer_key_location.socket_addr();
                let second = gateway_addr.and_then(|addr| self.second_address(gateway_no, addr));
                config.add_gateway(
                    InitPeerNode::new(peer_key_location.clone(), *location)
                        .with_native(SIM_GATEWAYS_MARKED_NATIVE)
                        .with_other_addresses(second.into_iter().collect()),
                );
            }
            // Use an explicit per-node port when the test requested specific
            // ring locations (see `new_with_node_locations` /
            // `new_with_peer_locations`); otherwise the
            // deterministic derived port. Either way location is computed from
            // the address below, so it stays consistent with what other peers
            // compute from this peer's address.
            let port = match &self.node_port_override {
                Some(ports) => ports[node_no - self.number_of_gateways],
                None => self.allocate_deterministic_port(node_no),
            };
            let ip = self.sim_ip(node_no);
            let addr: SocketAddr = (ip, port).into();
            // Use location computed from address for consistency with PeerKeyLocation::location().
            // This ensures the stored location matches what other peers compute when looking at our address.
            let location = Location::from_address(&addr);
            config.network_listener_port = port;
            config.network_listener_ip = ip;
            config.key_pair = crate::transport::TransportKeypair::new();
            config.with_own_addr(addr);
            config
                .with_location(location)
                .max_hops_to_live(self.ring_max_htl)
                .rnd_if_htl_above(self.rnd_if_htl_above)
                .max_number_of_connections(self.max_connections);
            // Disable readiness gating in SimNetwork by default
            config.relay_ready_connections = Some(0);

            // Track address for crash/restart operations
            self.node_addresses.insert(label.clone(), addr);

            self.event_listener
                .add_node(label.clone(), config.key_pair.public().clone());

            let event_listener = {
                #[cfg(feature = "trace-ot")]
                {
                    use crate::tracing::OTEventRegister;
                    CombinedRegister::new([
                        self.event_listener.trait_clone(),
                        Box::new(OTEventRegister::new()),
                    ])
                }
                #[cfg(not(feature = "trace-ot"))]
                {
                    self.event_listener.clone()
                }
            };
            let peer_seed = self.derive_peer_seed(node_no);
            let node = Builder::build(
                config,
                event_listener,
                format!("{}-{label}", self.name),
                peer_seed,
                self.name.clone(),
            );
            self.nodes.push((node, label));
        }
    }

    pub async fn start_with_rand_gen<R>(
        &mut self,
        seed: u64,
        max_contract_num: usize,
        iterations: usize,
    ) -> Vec<tokio::task::JoinHandle<anyhow::Result<()>>>
    where
        R: RandomEventGenerator + Send + 'static,
    {
        self.assert_no_quic_endpoint_probe();
        use crate::ring::topology_registry::set_current_network_name;
        use crate::transport::in_memory_socket::is_socket_registered;

        // Set the current network name so Ring can register topology snapshots
        set_current_network_name(&self.name);

        let total_peer_num = self.gateways.len() + self.nodes.len();
        let mut peers = vec![];

        // Phase 1: Start all gateways first and collect their addresses
        let gateways: Vec<_> = std::mem::take(&mut self.gateways);
        let mut gateway_addrs = Vec::with_capacity(gateways.len());

        for (mut node, config) in gateways {
            let label = config.label.clone();
            // Use the peer_key_location address from GatewayConfig - this is the address
            // that will be registered in the peer registry
            let gateway_addr = *config
                .peer_key_location
                .peer_addr
                .as_known()
                .expect("Gateway should have known address");
            gateway_addrs.push(gateway_addr);

            tracing::debug!(peer = %label, addr = %gateway_addr, "starting gateway");

            // Create shared in-memory storage for this node (persists across restarts)
            let shared_storage = crate::wasm_runtime::MockStateStorage::new();

            // Save restartable config BEFORE starting (NodeConfig gets consumed)
            self.restartable_configs.insert(
                label.clone(),
                RestartableNodeConfig {
                    config: node.config.clone(),
                    label: label.clone(),
                    is_gateway: true,
                    gateway_configs: self.all_gateway_configs.clone(),
                    rng_seed: node.rng_seed,
                    shared_storage: shared_storage.clone(),
                },
            );

            let mut user_events = MemoryEventsGen::<R>::new_with_seed(
                self.receiver_ch.clone(),
                node.config.key_pair.public().clone(),
                seed,
            );
            user_events.rng_params(label.number(), total_peer_num, max_contract_num, iterations);
            let span = tracing::info_span!("in_mem_gateway", %label);
            self.labels
                .push((label.clone(), node.config.key_pair.public().clone()));

            let shared_cm: Arc<parking_lot::Mutex<Option<ConnectionManager>>> =
                Arc::new(parking_lot::Mutex::new(None));
            node.shared_cm = Some(shared_cm.clone());

            // Use shared in-memory storage for state persistence across restarts
            let node_task = async move {
                node.run_node_with_shared_storage(user_events, span, shared_storage)
                    .await
            };
            let handle = GlobalExecutor::spawn(node_task);

            // Track running node for crash/restart
            self.running_nodes.insert(
                label.clone(),
                RunningNode {
                    label: label.clone(),
                    addr: gateway_addr,
                    abort_handle: handle.abort_handle(),
                },
            );

            peers.push(handle);

            let captured_cm = capture_shared_slot(&shared_cm, self.start_backoff, &label)
                .await
                .unwrap_or_else(|| {
                    panic!(
                        "SimNetwork: node {label} failed to publish ConnectionManager \
                         within the capture budget. This means the spawned `run_node` \
                         task panicked before reaching the `shared_cm` write at the top \
                         of run_node_with_shared_storage, or the task was never scheduled \
                         at all. Check preceding logs for the real failure."
                    )
                });
            self.connection_managers.insert(label, captured_cm);
        }

        // Phase 2: Wait for all gateways to be registered in the peer registry
        // This prevents the race condition where regular nodes try to connect
        // before gateways are ready to receive connections
        let registration_timeout = Duration::from_secs(10);
        let poll_interval = Duration::from_millis(10);
        // Use tokio::time::Instant instead of std::time::Instant to work correctly
        // with start_paused = true in tests. std::time::Instant uses wall-clock time
        // which doesn't advance when tokio's time is paused.
        let start = tokio::time::Instant::now();

        'wait_loop: loop {
            let mut all_registered = true;
            for addr in &gateway_addrs {
                if !is_socket_registered(&self.name, addr) {
                    all_registered = false;
                    break;
                }
            }

            if all_registered {
                tracing::debug!("All {} gateways registered", gateway_addrs.len());
                // Give gateways additional time to fully initialize their event loops
                // before regular nodes start connecting
                tokio::time::sleep(Duration::from_millis(100)).await;
                tracing::debug!("Starting regular nodes");
                break 'wait_loop;
            }

            if start.elapsed() > registration_timeout {
                tracing::warn!(
                    "Timeout waiting for gateway registration, some may not be ready. \
                     Registered: {}/{}",
                    gateway_addrs
                        .iter()
                        .filter(|a| is_socket_registered(&self.name, a))
                        .count(),
                    gateway_addrs.len()
                );
                break 'wait_loop;
            }

            tokio::time::sleep(poll_interval).await;
        }

        // Phase 3: Start all regular nodes
        let nodes: Vec<_> = std::mem::take(&mut self.nodes);
        for (mut node, label) in nodes {
            // Get node address from tracked addresses
            let node_addr = self
                .node_addresses
                .get(&label)
                .copied()
                .expect("Node address should be tracked");

            tracing::debug!(peer = %label, addr = %node_addr, "starting regular node");

            // Create shared in-memory storage for this node (persists across restarts)
            let shared_storage = crate::wasm_runtime::MockStateStorage::new();

            // Save restartable config BEFORE starting (NodeConfig gets consumed)
            self.restartable_configs.insert(
                label.clone(),
                RestartableNodeConfig {
                    config: node.config.clone(),
                    label: label.clone(),
                    is_gateway: false,
                    gateway_configs: self.all_gateway_configs.clone(),
                    rng_seed: node.rng_seed,
                    shared_storage: shared_storage.clone(),
                },
            );

            let mut user_events = MemoryEventsGen::<R>::new_with_seed(
                self.receiver_ch.clone(),
                node.config.key_pair.public().clone(),
                seed,
            );
            user_events.rng_params(label.number(), total_peer_num, max_contract_num, iterations);
            let span = tracing::info_span!("in_mem_node", %label);
            self.labels
                .push((label.clone(), node.config.key_pair.public().clone()));

            let shared_cm: Arc<parking_lot::Mutex<Option<ConnectionManager>>> =
                Arc::new(parking_lot::Mutex::new(None));
            node.shared_cm = Some(shared_cm.clone());

            // Use shared in-memory storage for state persistence across restarts
            let node_task = async move {
                node.run_node_with_shared_storage(user_events, span, shared_storage)
                    .await
            };
            let handle = GlobalExecutor::spawn(node_task);

            // Track running node for crash/restart
            self.running_nodes.insert(
                label.clone(),
                RunningNode {
                    label: label.clone(),
                    addr: node_addr,
                    abort_handle: handle.abort_handle(),
                },
            );

            peers.push(handle);

            let captured_cm = capture_shared_slot(&shared_cm, self.start_backoff, &label)
                .await
                .unwrap_or_else(|| {
                    panic!(
                        "SimNetwork: node {label} failed to publish ConnectionManager \
                         within the capture budget. This means the spawned `run_node` \
                         task panicked before reaching the `shared_cm` write at the top \
                         of run_node_with_shared_storage, or the task was never scheduled \
                         at all. Check preceding logs for the real failure."
                    )
                });
            self.connection_managers.insert(label, captured_cm);
        }

        self.labels.sort_by(|(a, _), (b, _)| a.cmp(b));
        peers
    }

    /// Starts the network with controlled events instead of random event generation.
    ///
    /// This method allows tests to specify exact operations to execute on specific nodes,
    /// enabling precise testing of scenarios like subscription topology formation.
    ///
    /// # Arguments
    ///
    /// * `operations` - A list of `(NodeLabel, SimOperation)` pairs specifying which
    ///   operations to execute on which nodes.
    ///
    /// # Returns
    ///
    /// A vector of join handles for the node tasks and the number of operations scheduled.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let contract = SimOperation::create_test_contract(42);
    /// let operations = vec![
    ///     ScheduledOperation::new(
    ///         NodeLabel::gateway("test", 0),
    ///         SimOperation::Put {
    ///             contract: contract.clone(),
    ///             state: vec![1, 2, 3],
    ///             subscribe: true,
    ///         }
    ///     ),
    ///     ScheduledOperation::new(
    ///         NodeLabel::node("test", 0),
    ///         SimOperation::Subscribe {
    ///             contract_id: *contract.key().id(),
    ///         }
    ///     ),
    /// ];
    ///
    /// let (handles, num_ops) = sim.start_with_controlled_events(operations).await;
    /// ```
    #[cfg(any(test, feature = "testing"))]
    pub async fn start_with_controlled_events(
        &mut self,
        operations: Vec<ScheduledOperation>,
    ) -> (Vec<tokio::task::JoinHandle<anyhow::Result<()>>>, usize) {
        self.assert_no_quic_endpoint_probe();
        use crate::ring::topology_registry::set_current_network_name;
        use crate::transport::in_memory_socket::is_socket_registered;

        // Set the current network name so Ring can register topology snapshots
        set_current_network_name(&self.name);

        let num_operations = operations.len();
        let mut peers = vec![];

        // Build a map of label -> list of (event_id, operation)
        let mut operations_by_node: HashMap<NodeLabel, Vec<(EventId, SimOperation)>> =
            HashMap::new();
        for (event_id, scheduled_op) in operations.into_iter().enumerate() {
            operations_by_node
                .entry(scheduled_op.node)
                .or_default()
                .push((event_id as EventId, scheduled_op.operation));
        }

        // Phase 1: Start all gateways first and collect their addresses
        let gateways: Vec<_> = std::mem::take(&mut self.gateways);
        let mut gateway_addrs = Vec::with_capacity(gateways.len());

        for (node, config) in gateways {
            let label = config.label.clone();
            let gateway_addr = *config
                .peer_key_location
                .peer_addr
                .as_known()
                .expect("Gateway should have known address");
            gateway_addrs.push(gateway_addr);

            tracing::debug!(peer = %label, addr = %gateway_addr, "starting gateway with controlled events");

            // Create shared in-memory storage for this node (persists across restarts)
            let shared_storage = crate::wasm_runtime::MockStateStorage::new();

            // Save restartable config BEFORE starting (NodeConfig gets consumed)
            self.restartable_configs.insert(
                label.clone(),
                RestartableNodeConfig {
                    config: node.config.clone(),
                    label: label.clone(),
                    is_gateway: true,
                    gateway_configs: self.all_gateway_configs.clone(),
                    rng_seed: node.rng_seed,
                    shared_storage: shared_storage.clone(),
                },
            );

            // Create MemoryEventsGen without RNG (deterministic mode)
            let mut user_events = MemoryEventsGen::new(
                self.receiver_ch.clone(),
                node.config.key_pair.public().clone(),
            );

            // Populate events for this node
            if let Some(node_ops) = operations_by_node.remove(&label) {
                let events: Vec<_> = node_ops
                    .into_iter()
                    .map(|(id, op)| (id, op.into_client_request()))
                    .collect();
                user_events.generate_events(events);
            }

            let span = tracing::info_span!("in_mem_gateway_controlled", %label);
            self.labels
                .push((label.clone(), node.config.key_pair.public().clone()));

            // Use shared in-memory storage for state persistence across restarts
            let node_task = async move {
                node.run_node_with_shared_storage(user_events, span, shared_storage)
                    .await
            };
            let handle = GlobalExecutor::spawn(node_task);

            // Track running node for crash/restart
            self.running_nodes.insert(
                label.clone(),
                RunningNode {
                    label: label.clone(),
                    addr: gateway_addr,
                    abort_handle: handle.abort_handle(),
                },
            );

            peers.push(handle);

            tokio::time::sleep(self.start_backoff).await;
        }

        // Phase 2: Wait for all gateways to be registered
        let registration_timeout = Duration::from_secs(10);
        let poll_interval = Duration::from_millis(10);
        let start = tokio::time::Instant::now();

        'wait_loop: loop {
            let mut all_registered = true;
            for addr in &gateway_addrs {
                if !is_socket_registered(&self.name, addr) {
                    all_registered = false;
                    break;
                }
            }

            if all_registered {
                tracing::debug!(
                    "All {} gateways registered in {:?}",
                    gateway_addrs.len(),
                    start.elapsed()
                );
                break 'wait_loop;
            }

            if start.elapsed() > registration_timeout {
                tracing::warn!(
                    "Timeout waiting for gateway registration. {} of {} registered.",
                    gateway_addrs
                        .iter()
                        .filter(|a| is_socket_registered(&self.name, a))
                        .count(),
                    gateway_addrs.len()
                );
                break 'wait_loop;
            }

            tokio::time::sleep(poll_interval).await;
        }

        // Phase 3: Start regular nodes
        for (node, label) in std::mem::take(&mut self.nodes) {
            let node_addr = *self
                .node_addresses
                .get(&label)
                .expect("Node address should be tracked");

            tracing::debug!(peer = %label, addr = %node_addr, "starting regular node with controlled events");

            // Create shared in-memory storage for this node (persists across restarts)
            let shared_storage = crate::wasm_runtime::MockStateStorage::new();

            // Save restartable config BEFORE starting (NodeConfig gets consumed)
            self.restartable_configs.insert(
                label.clone(),
                RestartableNodeConfig {
                    config: node.config.clone(),
                    label: label.clone(),
                    is_gateway: false,
                    gateway_configs: self.all_gateway_configs.clone(),
                    rng_seed: node.rng_seed,
                    shared_storage: shared_storage.clone(),
                },
            );

            // Create MemoryEventsGen without RNG (deterministic mode)
            let mut user_events = MemoryEventsGen::new(
                self.receiver_ch.clone(),
                node.config.key_pair.public().clone(),
            );

            // Populate events for this node
            if let Some(node_ops) = operations_by_node.remove(&label) {
                let events: Vec<_> = node_ops
                    .into_iter()
                    .map(|(id, op)| (id, op.into_client_request()))
                    .collect();
                user_events.generate_events(events);
            }

            let span = tracing::info_span!("in_mem_node_controlled", %label);
            self.labels
                .push((label.clone(), node.config.key_pair.public().clone()));

            // Use shared in-memory storage for state persistence across restarts
            let node_task = async move {
                node.run_node_with_shared_storage(user_events, span, shared_storage)
                    .await
            };
            let handle = GlobalExecutor::spawn(node_task);

            // Track running node for crash/restart
            self.running_nodes.insert(
                label.clone(),
                RunningNode {
                    label: label.clone(),
                    addr: node_addr,
                    abort_handle: handle.abort_handle(),
                },
            );

            peers.push(handle);

            tokio::time::sleep(self.start_backoff).await;
        }

        // Warn if there were operations for unknown nodes
        if !operations_by_node.is_empty() {
            let unknown_nodes: Vec<_> = operations_by_node.keys().collect();
            tracing::warn!(
                "Operations scheduled for unknown nodes: {:?}",
                unknown_nodes
            );
        }

        self.labels.sort_by(|(a, _), (b, _)| a.cmp(b));
        (peers, num_operations)
    }

    /// Creates an event chain for controlled events.
    ///
    /// Unlike the standard `event_chain()`, this allows specifying the exact
    /// sequence of events to trigger, enabling deterministic testing.
    ///
    /// # Arguments
    ///
    /// * `event_sequence` - Pairs of `(EventId, NodeLabel)` specifying which events
    ///   to trigger on which nodes, in order.
    ///
    /// # Returns
    ///
    /// A ControlledEventChain that can be used as a Stream.
    pub fn controlled_event_chain(
        &mut self,
        event_sequence: Vec<(EventId, NodeLabel)>,
    ) -> ControlledEventChain {
        let user_ev_controller = self
            .user_ev_controller
            .take()
            .expect("controller should be set");
        let label_to_key: HashMap<_, _> = self.labels.iter().cloned().collect();
        ControlledEventChain::new(user_ev_controller, event_sequence, label_to_key)
    }

    /// Returns the locations of all peers (gateways + nodes) without consuming them.
    pub fn get_peer_locations(&self) -> Vec<f64> {
        let mut locations = Vec::new();
        for (builder, _) in &self.gateways {
            if let Some(loc) = &builder.config.location {
                locations.push(loc.as_f64());
            }
        }
        for (builder, _) in &self.nodes {
            if let Some(loc) = &builder.config.location {
                locations.push(loc.as_f64());
            }
        }
        locations
    }

    /// Builds peer nodes and returns the controller to trigger events.
    pub fn build_peers(&mut self) -> Vec<(NodeLabel, NodeConfig)> {
        let gw = self.gateways.drain(..).map(|(n, c)| (n, c.label));
        let mut peers = vec![];
        for (builder, label) in gw.chain(self.nodes.drain(..)).collect::<Vec<_>>() {
            let pub_key = builder.config.key_pair.public();
            self.labels.push((label.clone(), pub_key.clone()));
            peers.push((label, builder.config));
        }
        self.labels.sort_by(|(a, _), (b, _)| a.cmp(b));
        peers.sort_by(|(a, _), (b, _)| a.cmp(b));
        peers
    }

    /// Returns the connectivity in the network per peer (that is all the connections
    /// this peers has registered).
    pub fn node_connectivity(
        &self,
    ) -> HashMap<NodeLabel, (TransportPublicKey, HashMap<NodeLabel, Distance>)> {
        let mut peers_connections = HashMap::with_capacity(self.labels.len());
        let key_to_label: HashMap<_, _> = self.labels.iter().map(|(k, v)| (v, k)).collect();
        for (label, key) in &self.labels {
            let conns = self
                .event_listener
                .connections(key)
                .map(|(k, d)| (key_to_label[k.pub_key()].clone(), d))
                .collect::<HashMap<_, _>>();
            peers_connections.insert(label.clone(), (key.clone(), conns));
        }
        peers_connections
    }

    /// Returns the set of neighbor public keys for a given node label.
    ///
    /// Uses the event listener's `connections()` to get the current peer set,
    /// returning just the `TransportPublicKey`s (without distances).
    pub fn neighbor_peer_keys(&self, label: &NodeLabel) -> Option<HashSet<TransportPublicKey>> {
        let key = self
            .labels
            .iter()
            .find(|(l, _)| l == label)
            .map(|(_, k)| k)?;
        Some(
            self.event_listener
                .connections(key)
                .map(|(k, _)| k.pub_key().clone())
                .collect(),
        )
    }

    /// Start an event chain for this simulation. Allows passing a different controller for the peers.
    ///
    /// This method borrows the SimNetwork, allowing you to call verification methods
    /// (like `check_convergence()`, `get_operation_summary()`) after events complete.
    ///
    /// If done make sure you set the proper receiving side for the controller. For example in the
    /// nodes built through the [`build_peers`](`Self::build_peers`) method.
    ///
    /// # Example
    /// ```ignore
    /// let mut stream = sim.event_chain(100, None);
    /// while stream.next().await.is_some() {
    ///     tokio::time::sleep(Duration::from_millis(100)).await;
    /// }
    /// drop(stream); // Drop the stream before verification
    /// let result = sim.check_convergence().await; // sim is still usable!
    /// ```
    pub fn event_chain(
        &mut self,
        total_events: u32,
        controller: Option<watch::Sender<(EventId, TransportPublicKey)>>,
    ) -> EventChain {
        let user_ev_controller = controller.unwrap_or_else(|| {
            self.user_ev_controller
                .take()
                .expect("controller should be set")
        });
        // Clone labels - SimNetwork retains ownership for verification methods
        let labels = self.labels.clone();
        // EventChain no longer handles cleanup - SimNetwork's Drop does
        EventChain::new(labels, user_ev_controller, total_events, false)
    }

    /// Consumes the SimNetwork and returns an event chain.
    ///
    /// Use this when you don't need to access SimNetwork after events complete.
    /// For post-event verification, use [`event_chain`](Self::event_chain) instead.
    #[deprecated(
        since = "0.1.0",
        note = "Use event_chain(&mut self) instead to retain access to SimNetwork for verification"
    )]
    pub fn into_event_chain(
        mut self,
        total_events: u32,
        controller: Option<watch::Sender<(EventId, TransportPublicKey)>>,
    ) -> EventChain {
        let user_ev_controller = controller.unwrap_or_else(|| {
            self.user_ev_controller
                .take()
                .expect("controller should be set")
        });
        let labels = std::mem::take(&mut self.labels);
        let debug_val = self.clean_up_tmp_dirs;
        self.clean_up_tmp_dirs = false; // EventChain handles cleanup
        EventChain::new(labels, user_ev_controller, total_events, debug_val)
    }

    /// Checks that all peers in the network have acquired at least one connection to any
    /// other peers.
    ///
    /// This function advances VirtualTime to allow connection messages to be delivered.
    pub async fn check_connectivity(&mut self, time_out: Duration) -> anyhow::Result<()> {
        self.connectivity(time_out, 1.0).await
    }

    /// Checks that a percentage (given as a float between 0 and 1) of the nodes has at least
    /// one connection to any other peers.
    ///
    /// This function advances VirtualTime to allow connection messages to be delivered.
    pub async fn check_partial_connectivity(
        &mut self,
        time_out: Duration,
        percent: f64,
    ) -> anyhow::Result<()> {
        self.connectivity(time_out, percent).await
    }

    /// Internal connectivity check that advances VirtualTime.
    ///
    /// Issue #2725: The previous implementation used std::time::Instant (real wall-clock time)
    /// but never advanced VirtualTime. Since simulations use VirtualTime for deterministic
    /// message delivery, connection handshake messages were never delivered, causing all
    /// connectivity checks to fail with "found disconnected nodes".
    ///
    /// This implementation advances VirtualTime in small steps while checking connectivity,
    /// allowing connection messages to be delivered and processed.
    async fn connectivity(&mut self, time_out: Duration, percent: f64) -> anyhow::Result<()> {
        let num_nodes = self.number_of_nodes;
        let mut connected = HashSet::new();
        let elapsed = std::time::Instant::now();

        // Time step for advancing VirtualTime - small enough for responsiveness,
        // large enough to batch message delivery efficiently
        let time_step = Duration::from_millis(100);

        while elapsed.elapsed() < time_out && (connected.len() as f64 / num_nodes as f64) < percent
        {
            // Advance VirtualTime to trigger message delivery
            // This is critical for VirtualTime-based simulations where messages
            // are scheduled for delivery at VirtualTime + latency
            self.advance_time(time_step);

            // Yield to tokio so tasks can process delivered messages
            tokio::task::yield_now().await;

            // Small real-time sleep to allow task scheduling without spinning CPU
            tokio::time::sleep(Duration::from_millis(10)).await;

            // Check which nodes have connected
            for node in self.number_of_gateways..num_nodes + self.number_of_gateways {
                if !connected.contains(&node)
                    && self.is_connected(&NodeLabel::node(&self.name, node))
                {
                    connected.insert(node);
                }
            }
        }

        let expected =
            HashSet::from_iter(self.number_of_gateways..num_nodes + self.number_of_gateways);
        let mut missing: Vec<_> = expected
            .difference(&connected)
            .map(|n| format!("{}-node-{n}", self.name))
            .collect();

        tracing::info!("Number of simulated nodes: {num_nodes}");

        // Calculate the percentage of nodes that are connected
        let connected_percent = connected.len() as f64 / num_nodes as f64;
        // Fail if fewer nodes are connected than the required percentage (with tolerance)
        if connected_percent < (percent - 0.01/* 1% error tolerance */) {
            missing.sort();
            let show_max = missing.len().min(100);
            tracing::error!("Nodes without connection: {:?}(..)", &missing[..show_max],);
            tracing::error!(
                "Total nodes without connection: {:?},  ({:.1}% connected < {:.1}% required)",
                missing.len(),
                connected_percent * 100.0,
                percent * 100.0
            );
            anyhow::bail!("found disconnected nodes");
        }

        tracing::info!(
            "Required time for connecting all peers: {} secs",
            elapsed.elapsed().as_secs()
        );

        Ok(())
    }

    pub fn is_connected(&self, peer: &NodeLabel) -> bool {
        let pos = self
            .labels
            .binary_search_by(|(label, _)| label.cmp(peer))
            .expect("peer not found");
        self.event_listener.is_connected(&self.labels[pos].1)
    }

    /// Returns a copy of all network event logs captured during the simulation.
    ///
    /// These logs can be used to verify deterministic behavior by comparing
    /// event sequences across runs with the same seed.
    pub async fn get_event_logs(&self) -> Vec<crate::tracing::NetLogMessage> {
        self.event_listener.logs.lock().await.clone()
    }

    /// Returns event logs filtered and sorted for deterministic comparison.
    ///
    /// Events are sorted by (transaction, peer_addr, event_kind_name).
    /// Timestamps are ignored since they may vary between runs.
    pub async fn get_deterministic_event_summary(&self) -> Vec<EventSummary> {
        let logs = self.event_listener.logs.lock().await;
        let mut summaries: Vec<EventSummary> = logs
            .iter()
            .map(|log| {
                let event_detail = format!("{:?}", log.kind);
                // Use the structured variant_name() method instead of parsing debug output
                let event_kind_name = log.kind.variant_name().to_string();
                // Extract contract key using the structured accessor
                let contract_key = log.kind.contract_key().map(|k| format!("{:?}", k));
                // Extract state hash using the structured accessor
                let state_hash = log.kind.state_hash().map(String::from);
                EventSummary {
                    tx: log.tx,
                    peer_addr: log.peer_id.socket_addr(),
                    event_kind_name,
                    contract_key,
                    state_hash,
                    event_detail,
                }
            })
            .collect();
        // Sort for deterministic comparison
        summaries.sort();
        summaries
    }

    /// Counts events by type for quick comparison.
    pub async fn get_event_counts(&self) -> std::collections::HashMap<String, usize> {
        let logs = self.event_listener.logs.lock().await;
        let mut counts = std::collections::HashMap::new();
        for log in logs.iter() {
            // Use the structured variant_name() method instead of parsing debug output
            let key = log.kind.variant_name();
            *counts.entry(key.to_string()).or_insert(0) += 1;
        }
        counts
    }

    /// Returns a handle to the event logs that can be accessed after `run_simulation` consumes `self`.
    ///
    /// This is useful for tests that need to compare event logs between runs when using
    /// Turmoil's deterministic scheduler via `run_simulation()`.
    ///
    /// # Example
    /// ```ignore
    /// let sim = SimNetwork::new(...).await;
    /// let logs_handle = sim.event_logs_handle();
    ///
    /// sim.run_simulation::<SmallRng, _, _>(...)?;
    ///
    /// // Access logs after simulation completes
    /// let logs = logs_handle.lock().await;
    /// ```
    pub fn event_logs_handle(&self) -> Arc<tokio::sync::Mutex<Vec<crate::tracing::NetLogMessage>>> {
        self.event_listener.logs.clone()
    }

    /// Handle to every node's state store, populated by
    /// `Self::run_simulation`, `Self::run_controlled_simulation`, and
    /// `Self::run_simulation_direct`. Take it before the run (the run
    /// consumes the network) and pass it to
    /// [`check_convergence_from_logs_and_state`].
    pub fn final_state_handle(&self) -> FinalStateHandle {
        self.final_states.clone()
    }

    /// Recommended to calling after `check_connectivity` to ensure enough time
    /// elapsed for all peers to become connected.
    ///
    /// Checks that there is a good connectivity over the simulated network,
    /// meaning that:
    ///
    /// - at least 50% of the peers have more than the minimum connections
    /// - the average number of connections per peer is above the mean between max and min connections
    pub fn network_connectivity_quality(&self) -> anyhow::Result<()> {
        const HIGHER_THAN_MIN_THRESHOLD: f64 = 0.5;
        let num_nodes = self.number_of_nodes;

        // Guard against division by zero
        if num_nodes == 0 {
            anyhow::bail!("cannot check connectivity quality with zero nodes");
        }

        let min_connections_threshold = (num_nodes as f64 * HIGHER_THAN_MIN_THRESHOLD) as usize;
        let node_connectivity = self.node_connectivity();

        let mut connections_per_peer: Vec<_> = node_connectivity
            .iter()
            .map(|(k, v)| (k, v.1.len()))
            .filter(|&(k, _)| !k.is_gateway())
            .map(|(_, v)| v)
            .collect();

        // Guard against empty connections list
        if connections_per_peer.is_empty() {
            anyhow::bail!("no non-gateway nodes found for connectivity check");
        }

        // ensure at least "most" normal nodes have more than one connection
        connections_per_peer.sort_unstable_by_key(|num_conn| *num_conn);
        if connections_per_peer
            .get(min_connections_threshold)
            .copied()
            .unwrap_or(0)
            < self.min_connections
        {
            tracing::error!(
                "Low connectivity; more than {:.0}% of the nodes don't have more than minimum connections",
                HIGHER_THAN_MIN_THRESHOLD * 100.0
            );
            anyhow::bail!("low connectivity");
        } else {
            let idx = connections_per_peer[min_connections_threshold..]
                .iter()
                .position(|num_conn| *num_conn < self.min_connections)
                .unwrap_or_else(|| connections_per_peer[min_connections_threshold..].len() - 1)
                + (min_connections_threshold - 1);
            let percentile = idx as f64 / connections_per_peer.len() as f64 * 100.0;
            tracing::info!("{percentile:.0}% nodes have higher than required minimum connections");
        }

        // ensure the average number of connections per peer is above the mean between max and min connections
        let expected_avg_connections =
            ((self.max_connections - self.min_connections) / 2) + self.min_connections;
        let avg_connections: usize = connections_per_peer.iter().sum::<usize>() / num_nodes;
        if avg_connections < expected_avg_connections {
            tracing::warn!(
                "Average number of connections ({avg_connections}) is low (< {expected_avg_connections})"
            );
        }
        Ok(())
    }

    /// Checks convergence of contract states across all peers.
    ///
    /// Returns a `ConvergenceResult` containing:
    /// - Which contracts have converged (all replicas have the same state hash)
    /// - Which contracts have not converged (different state hashes across replicas)
    /// - Per-contract details of state hashes per peer
    ///
    /// This is useful for testing eventual consistency properties.
    ///
    /// # Implementation Note
    ///
    /// This method iterates through logs in insertion order (chronological order)
    /// rather than sorting by transaction ID. This is critical because broadcast
    /// events are logged with the sender's original transaction ID, not a new
    /// local timestamp. Sorting by transaction ID would cause delayed broadcasts
    /// with older transaction IDs to appear before newer local updates in the
    /// sorted order, resulting in incorrect "latest state" detection.
    ///
    /// For example, if Peer A updates to state S3 (tx=T15) and then receives a
    /// delayed broadcast of state S1 (tx=T1 < T15), the actual state is S1 (the
    /// broadcast was applied), but tx-sorted order would show S3 as "latest".
    pub async fn check_convergence(&self) -> ConvergenceResult {
        // Get logs in insertion order (chronological order within the simulation).
        // DO NOT use get_deterministic_event_summary() here - it sorts by transaction ID,
        // which is incorrect for determining latest state because broadcasts use the
        // sender's original transaction ID rather than a local timestamp.
        let logs = self.event_listener.logs.lock().await;

        // Group (contract_key -> peer_addr -> latest_state_hash)
        // Use BTreeMap for deterministic iteration order in DST
        let mut contract_states: BTreeMap<String, BTreeMap<SocketAddr, String>> = BTreeMap::new();

        // Iterate in insertion order - the last event for each (contract, peer) pair
        // is the actual current state.
        //
        // IMPORTANT: Use stored_state_hash() instead of state_hash() to only consider
        // events that represent actual stored state (PutSuccess, UpdateSuccess, BroadcastApplied).
        // Using state_hash() would incorrectly include BroadcastReceived events which record
        // the incoming state hash BEFORE it's applied, not the actual stored state.
        for log in logs.iter() {
            let contract_key = log.kind.contract_key().map(|k| format!("{:?}", k));
            let state_hash = log.kind.stored_state_hash().map(String::from);

            if let (Some(contract_key), Some(state_hash)) = (contract_key, state_hash) {
                // Keep the latest state for each peer/contract pair
                contract_states
                    .entry(contract_key)
                    .or_default()
                    .insert(log.peer_id.socket_addr(), state_hash);
            }
        }

        let mut converged = Vec::new();
        let mut diverged = Vec::new();

        for (contract_key, peer_states) in contract_states {
            if peer_states.len() < 2 {
                // Need at least 2 peers to check convergence
                continue;
            }

            let unique_states: HashSet<&String> = peer_states.values().collect();

            if unique_states.len() == 1 {
                let state = unique_states.into_iter().next().unwrap().clone();
                converged.push(ConvergedContract {
                    contract_key,
                    state_hash: state,
                    replica_count: peer_states.len(),
                });
            } else {
                diverged.push(DivergedContract {
                    contract_key,
                    peer_states: peer_states.into_iter().collect(),
                });
            }
        }

        ConvergenceResult {
            converged,
            diverged,
        }
    }

    /// Waits for convergence of contract states, polling at regular intervals.
    ///
    /// # Arguments
    /// * `timeout` - Maximum time to wait for convergence
    /// * `poll_interval` - How often to check convergence
    /// * `min_contracts` - Minimum number of contracts that must be replicated (default: 1)
    ///
    /// # Returns
    /// * `Ok(ConvergenceResult)` - If convergence achieved (no diverged contracts)
    /// * `Err(ConvergenceResult)` - If timeout reached with diverged contracts
    ///
    /// # Example
    /// ```ignore
    /// let result = sim.await_convergence(
    ///     Duration::from_secs(30),
    ///     Duration::from_millis(500),
    ///     1,
    /// ).await;
    ///
    /// match result {
    ///     Ok(r) => println!("{} contracts converged", r.converged.len()),
    ///     Err(r) => panic!("{} contracts still diverged", r.diverged.len()),
    /// }
    /// ```
    pub async fn await_convergence(
        &self,
        timeout: Duration,
        poll_interval: Duration,
        min_contracts: usize,
    ) -> Result<ConvergenceResult, ConvergenceResult> {
        // Use tokio::time::Instant for deterministic behavior in simulation
        let start = tokio::time::Instant::now();

        loop {
            let result = self.check_convergence().await;

            // Check if we have enough contracts and all have converged
            let total_replicated = result.converged.len() + result.diverged.len();
            if total_replicated >= min_contracts && result.diverged.is_empty() {
                tracing::info!(
                    "Convergence achieved: {} contracts converged in {:?}",
                    result.converged.len(),
                    start.elapsed()
                );
                return Ok(result);
            }

            // Check timeout
            if start.elapsed() >= timeout {
                tracing::warn!(
                    "Convergence timeout after {:?}: {} converged, {} diverged",
                    timeout,
                    result.converged.len(),
                    result.diverged.len()
                );
                return Err(result);
            }

            tokio::time::sleep(poll_interval).await;
        }
    }

    /// Asserts that all replicated contracts have converged.
    ///
    /// This is a convenience method that combines `await_convergence` with
    /// an assertion. It panics if convergence is not achieved.
    ///
    /// # Panics
    /// Panics if convergence is not achieved within the timeout.
    pub async fn assert_convergence(&self, timeout: Duration, poll_interval: Duration) {
        match self.await_convergence(timeout, poll_interval, 1).await {
            Ok(result) => {
                tracing::info!(
                    "Convergence assertion passed: {} contracts",
                    result.converged.len()
                );
            }
            Err(result) => {
                let diverged_details: Vec<String> = result
                    .diverged
                    .iter()
                    .map(|d| {
                        format!(
                            "Contract {}: {} different states across {} peers",
                            d.contract_key,
                            d.unique_state_count(),
                            d.peer_states.len()
                        )
                    })
                    .collect();

                panic!(
                    "Convergence assertion failed after {:?}: {} contracts diverged\n{}",
                    timeout,
                    result.diverged.len(),
                    diverged_details.join("\n")
                );
            }
        }
    }

    /// Returns the convergence rate as a ratio (0.0 to 1.0).
    ///
    /// Convergence rate = converged_contracts / total_replicated_contracts
    pub async fn convergence_rate(&self) -> f64 {
        let result = self.check_convergence().await;
        let total = result.converged.len() + result.diverged.len();
        if total == 0 {
            return 1.0; // No contracts replicated yet
        }
        result.converged.len() as f64 / total as f64
    }

    /// Run the state verifier on all collected telemetry events.
    ///
    /// This linearizes the state transitions for every contract across all peers
    /// and detects anomalies such as:
    /// - Missing broadcasts (emitted but never received)
    /// - Unapplied broadcasts (received but never applied)
    /// - Unexpected state changes (merge produced an unknown hash)
    /// - Final divergence (peers disagree after all events) with root-cause analysis
    ///
    /// Unlike `check_convergence()`, which only checks the final state snapshot,
    /// this traces the full causal history to pinpoint WHERE divergence originated.
    ///
    /// # Example
    /// ```ignore
    /// let report = sim.verify_state().await;
    /// if !report.is_clean() {
    ///     eprintln!("{}", report.display());
    ///     for anomaly in &report.anomalies {
    ///         eprintln!("  {}", anomaly);
    ///     }
    /// }
    /// ```
    pub async fn verify_state(&self) -> crate::tracing::VerificationReport {
        let logs = self.event_listener.logs.lock().await;
        let verifier = crate::tracing::StateVerifier::from_events(logs.clone());
        verifier.verify()
    }

    /// Assert that state verification passes with no anomalies.
    ///
    /// Panics with a detailed report if any anomalies are detected.
    pub async fn assert_state_verified(&self) {
        let report = self.verify_state().await;
        if !report.is_clean() {
            panic!(
                "State verification failed with {} anomalies:\n{}",
                report.anomalies.len(),
                report.display()
            );
        }
    }

    /// Returns the number of unique contracts that have been subscribed to.
    ///
    /// Counts distinct contracts from SubscribeSuccess events. Use this to verify
    /// that subscribed contracts are actually getting replicated and converged.
    ///
    /// # Example
    /// ```ignore
    /// let subscribed_count = sim.count_subscribed_contracts().await;
    /// let converged = sim.check_convergence().await;
    /// assert_eq!(subscribed_count, converged.total_contracts(),
    ///     "All subscribed contracts should be replicated and checked for convergence");
    /// ```
    pub async fn count_subscribed_contracts(&self) -> usize {
        use std::collections::HashSet;
        let logs = self.event_listener.logs.lock().await;

        let mut subscribed_contracts: HashSet<String> = HashSet::new();

        for log in logs.iter() {
            if let crate::tracing::EventKind::Subscribe(
                crate::tracing::SubscribeEvent::SubscribeSuccess { key, .. },
            ) = &log.kind
            {
                subscribed_contracts.insert(format!("{:?}", key));
            }
        }

        subscribed_contracts.len()
    }

    // =========================================================================
    // Gap 4: Direct State Query API (event-based)
    // =========================================================================

    /// Returns the latest known state hash for each contract on each peer.
    ///
    /// This provides a view of contract state distribution across the network
    /// by examining event logs. Returns a map of contract_key -> (peer_addr -> state_hash).
    ///
    /// # Example
    /// ```ignore
    /// let states = sim.get_contract_state_hashes().await;
    /// for (contract, peer_states) in states {
    ///     println!("Contract {}: {} replicas", contract, peer_states.len());
    ///     for (peer, hash) in peer_states {
    ///         println!("  {}: {}", peer, hash);
    ///     }
    /// }
    /// ```
    pub async fn get_contract_state_hashes(
        &self,
    ) -> BTreeMap<String, BTreeMap<SocketAddr, String>> {
        let summary = self.get_deterministic_event_summary().await;

        // Use BTreeMap for deterministic iteration order in DST
        let mut contract_states: BTreeMap<String, BTreeMap<SocketAddr, String>> = BTreeMap::new();

        for event in &summary {
            if let (Some(contract_key), Some(state_hash)) = (&event.contract_key, &event.state_hash)
            {
                // Keep the latest state for each peer/contract pair
                contract_states
                    .entry(contract_key.clone())
                    .or_default()
                    .insert(event.peer_addr, state_hash.clone());
            }
        }

        contract_states
    }

    /// Returns a list of contracts and the peers that have them.
    ///
    /// This is useful for checking contract distribution across the network.
    pub async fn get_contract_distribution(&self) -> Vec<ContractDistribution> {
        let states = self.get_contract_state_hashes().await;
        states
            .into_iter()
            .map(|(contract_key, peer_states)| ContractDistribution {
                contract_key,
                replica_count: peer_states.len(),
                peers: peer_states.keys().cloned().collect(),
            })
            .collect()
    }

    // =========================================================================
    // Gap T4: Operation Completion Tracking
    // =========================================================================

    /// Returns a summary of operation completion status.
    ///
    /// This tracks Put, Get, Subscribe, and Update operations from request to
    /// completion (success or failure).
    ///
    /// # Example
    /// ```ignore
    /// let summary = sim.get_operation_summary().await;
    /// println!("Put: {}/{} completed ({:.1}% success)",
    ///     summary.put.completed(),
    ///     summary.put.requested,
    ///     summary.put.success_rate() * 100.0);
    /// ```
    pub async fn get_operation_summary(&self) -> OperationSummary {
        let logs = self.event_listener.logs.lock().await;

        let mut summary = OperationSummary::default();

        for log in logs.iter() {
            match &log.kind {
                // Put operations
                crate::tracing::EventKind::Put(put_event) => {
                    use crate::tracing::PutEvent;
                    match put_event {
                        PutEvent::Request { .. } => summary.put.requested += 1,
                        PutEvent::PutSuccess { .. } => summary.put.succeeded += 1,
                        PutEvent::PutFailure { .. } => summary.put.failed += 1,
                        PutEvent::ResponseSent { .. } => {} // Response tracking, doesn't affect summary
                        PutEvent::BroadcastEmitted { .. } => summary.put.broadcasts_emitted += 1,
                        PutEvent::BroadcastReceived { .. } => summary.put.broadcasts_received += 1,
                    }
                }
                // Get operations
                crate::tracing::EventKind::Get(get_event) => {
                    use crate::tracing::GetEvent;
                    match get_event {
                        GetEvent::Request { .. } => summary.get.requested += 1,
                        GetEvent::GetSuccess { .. } => summary.get.succeeded += 1,
                        GetEvent::GetFailure { .. } => summary.get.failed += 1,
                        // ClientTerminal is emitted IN ADDITION to
                        // GetSuccess / GetNotFound (once per client op from
                        // the driver), so counting it here would double-count
                        // the sim summary; the GetSuccess arm above already
                        // tallies succeeded.
                        GetEvent::GetNotFound { .. }
                        | GetEvent::ResponseSent { .. }
                        | GetEvent::ForwardingAckSent { .. }
                        | GetEvent::ForwardingAckReceived { .. }
                        | GetEvent::ClientTerminal { .. } => {}
                    }
                }
                // Subscribe operations
                crate::tracing::EventKind::Subscribe(sub_event) => {
                    use crate::tracing::SubscribeEvent;
                    match sub_event {
                        SubscribeEvent::Request { .. } => summary.subscribe.requested += 1,
                        SubscribeEvent::SubscribeSuccess { .. } => summary.subscribe.succeeded += 1,
                        SubscribeEvent::SubscribeNotFound { .. }
                        | SubscribeEvent::SubscribeTimeout { .. } => summary.subscribe.failed += 1,
                        SubscribeEvent::ResponseSent { .. }
                        | SubscribeEvent::HostingStarted { .. }
                        | SubscribeEvent::HostingStopped { .. }
                        | SubscribeEvent::_Reserved6
                        | SubscribeEvent::_Reserved7
                        | SubscribeEvent::_Reserved8
                        | SubscribeEvent::_Reserved9
                        | SubscribeEvent::_Reserved10
                        | SubscribeEvent::UnsubscribeSent { .. }
                        | SubscribeEvent::UnsubscribeReceived { .. } => {}
                    }
                }
                crate::tracing::EventKind::Update(update_event) => {
                    use crate::tracing::UpdateEvent;
                    match update_event {
                        UpdateEvent::Request { .. } => summary.update.requested += 1,
                        UpdateEvent::UpdateSuccess { .. } => summary.update.succeeded += 1,
                        UpdateEvent::BroadcastReceived { .. } => {
                            summary.update.broadcasts_received += 1
                        }
                        UpdateEvent::BroadcastEmitted { .. } => {
                            summary.update.broadcasts_emitted += 1
                        }
                        UpdateEvent::UpdateFailure { .. }
                        | UpdateEvent::BroadcastComplete { .. }
                        | UpdateEvent::BroadcastApplied { .. }
                        | UpdateEvent::BroadcastDeliverySummary { .. } => {}
                    }
                }
                // Timeouts
                crate::tracing::EventKind::Timeout { .. } => {
                    summary.timeouts += 1;
                }
                crate::tracing::EventKind::Connect(_)
                | crate::tracing::EventKind::Route(_)
                | crate::tracing::EventKind::Transfer(_)
                | crate::tracing::EventKind::Lifecycle(_)
                | crate::tracing::EventKind::Ignored
                | crate::tracing::EventKind::Disconnected { .. }
                | crate::tracing::EventKind::TransportSnapshot(_)
                | crate::tracing::EventKind::InterestSync(_)
                | crate::tracing::EventKind::RoutingDecision(_)
                | crate::tracing::EventKind::RouterSnapshot(_) => {}
            }
        }

        summary
    }

    /// Checks if all requested operations have completed (either succeeded or failed).
    ///
    /// Returns (completed, pending) counts.
    pub async fn operation_completion_status(&self) -> (usize, usize) {
        let summary = self.get_operation_summary().await;
        let completed = summary.total_completed();
        let requested = summary.total_requested();
        let pending = requested.saturating_sub(completed);
        (completed, pending)
    }

    /// Returns the overall operation success rate (0.0 to 1.0).
    pub async fn operation_success_rate(&self) -> f64 {
        let summary = self.get_operation_summary().await;
        summary.overall_success_rate()
    }

    /// Waits for all operations to complete, up to a timeout.
    ///
    /// # Returns
    /// * `Ok(OperationSummary)` - If all operations completed
    /// * `Err(OperationSummary)` - If timeout reached with pending operations
    ///   (boxed: the summary is large and this is the cold path)
    pub async fn await_operation_completion(
        &self,
        timeout: Duration,
        poll_interval: Duration,
    ) -> Result<OperationSummary, Box<OperationSummary>> {
        // Use tokio::time::Instant for deterministic behavior in simulation
        let start = tokio::time::Instant::now();

        loop {
            let summary = self.get_operation_summary().await;
            let (completed, pending) = (summary.total_completed(), summary.total_requested());

            // All operations completed (or none requested)
            if pending == 0 || completed >= pending {
                return Ok(summary);
            }

            if start.elapsed() >= timeout {
                tracing::warn!(
                    "Operation completion timeout: {} completed, {} pending",
                    completed,
                    pending.saturating_sub(completed)
                );
                return Err(Box::new(summary));
            }

            tokio::time::sleep(poll_interval).await;
        }
    }

    /// Waits for network quiescence - when no new network activity is detected.
    ///
    /// This is useful for determining when broadcasts have finished propagating.
    /// It works by monitoring the event log and waiting until no new entries are
    /// added for `quiescence_duration`.
    ///
    /// # Arguments
    /// * `timeout` - Maximum time to wait for quiescence
    /// * `quiescence_duration` - How long activity must be quiet to consider quiesced
    /// * `poll_interval` - How often to check for new activity
    ///
    /// # Returns
    /// * `Ok(usize)` - Total log entries when quiesced
    /// * `Err(usize)` - Log entries at timeout (still active)
    pub async fn await_network_quiescence(
        &self,
        timeout: Duration,
        quiescence_duration: Duration,
        poll_interval: Duration,
    ) -> Result<usize, usize> {
        let start = tokio::time::Instant::now();
        let mut last_log_count = 0usize;
        let mut quiet_since = tokio::time::Instant::now();

        loop {
            let current_count = self.event_listener.logs.lock().await.len();

            if current_count != last_log_count {
                // Activity detected, reset quiet timer
                last_log_count = current_count;
                quiet_since = tokio::time::Instant::now();
            } else if quiet_since.elapsed() >= quiescence_duration {
                // Been quiet long enough
                tracing::info!(
                    "Network quiesced after {:?} with {} log entries",
                    start.elapsed(),
                    current_count
                );
                return Ok(current_count);
            }

            if start.elapsed() >= timeout {
                tracing::warn!(
                    "Network quiescence timeout after {:?}: {} log entries, still active",
                    timeout,
                    current_count
                );
                return Err(current_count);
            }

            tokio::time::sleep(poll_interval).await;
        }
    }

    /// Asserts that operation success rate meets the threshold.
    ///
    /// # Panics
    /// Panics if success rate is below the threshold.
    pub async fn assert_operation_success_rate(&self, min_rate: f64) {
        let summary = self.get_operation_summary().await;
        let rate = summary.overall_success_rate();

        if rate < min_rate {
            panic!(
                "Operation success rate {:.1}% is below threshold {:.1}%\n\
                 Put: {}/{} ({:.1}%), Get: {}/{} ({:.1}%), \
                 Subscribe: {}/{} ({:.1}%), Update: {}/{} ({:.1}%)",
                rate * 100.0,
                min_rate * 100.0,
                summary.put.succeeded,
                summary.put.completed(),
                summary.put.success_rate() * 100.0,
                summary.get.succeeded,
                summary.get.completed(),
                summary.get.success_rate() * 100.0,
                summary.subscribe.succeeded,
                summary.subscribe.completed(),
                summary.subscribe.success_rate() * 100.0,
                summary.update.succeeded,
                summary.update.completed(),
                summary.update.success_rate() * 100.0,
            );
        }
    }

    // =========================================================================
    // Turmoil-based Deterministic Simulation
    // =========================================================================

    /// Runs the simulation with deterministic scheduling using Turmoil.
    ///
    /// This method sets up all nodes as Turmoil hosts and runs the simulation
    /// deterministically. All tokio async operations are scheduled by Turmoil's
    /// deterministic scheduler, making tests reproducible.
    ///
    /// # Arguments
    ///
    /// * `seed` - Seed for random event generation
    /// * `max_contract_num` - Maximum number of contracts in the simulation
    /// * `iterations` - Number of iterations/events to run
    /// * `simulation_duration` - Maximum duration for the simulation
    /// * `test_fn` - A closure containing the test logic to run inside Turmoil
    ///
    /// # Example
    ///
    /// ```ignore
    /// use freenet::dev_tool::SimNetwork;
    /// use std::time::Duration;
    ///
    /// let sim = SimNetwork::new("test", 1, 5, 7, 3, 10, 2, 42).await;
    ///
    /// sim.run_simulation::<rand::rngs::SmallRng, _, _>(
    ///     42,
    ///     10,
    ///     100,
    ///     Duration::from_secs(60),
    ///     || async {
    ///         // Test assertions here
    ///         tokio::time::sleep(Duration::from_secs(5)).await;
    ///         Ok(())
    ///     },
    /// )?;
    /// ```
    ///
    /// # Determinism
    ///
    /// Running with the same seed will produce the same execution order and
    /// results. This is essential for:
    /// - Reproducing bugs
    /// - Property-based testing
    /// - CI reliability
    #[cfg(any(test, feature = "testing", feature = "simulation_tests"))]
    pub fn run_simulation<R, F, Fut>(
        mut self,
        seed: u64,
        max_contract_num: usize,
        iterations: usize,
        simulation_duration: Duration,
        event_wait: Duration,
        test_fn: F,
    ) -> turmoil::Result
    where
        R: RandomEventGenerator + Send + 'static,
        F: FnOnce() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = turmoil::Result> + 'static,
    {
        self.assert_no_quic_endpoint_probe();
        use crate::config::{GlobalRng, GlobalSimulationTime};
        use std::sync::Mutex;

        // Set up deterministic RNG and time for reproducible simulation
        GlobalRng::set_seed(seed);

        // Derive simulation epoch from seed for deterministic ULID generation
        // Base: 2020-01-01 00:00:00 UTC, Range: ~5 years (keeps dates sensible: 2020-2025)
        const BASE_EPOCH_MS: u64 = 1577836800000; // 2020-01-01 00:00:00 UTC
        const RANGE_MS: u64 = 5 * 365 * 24 * 60 * 60 * 1000; // ~5 years in ms
        let epoch_offset = seed % RANGE_MS;
        GlobalSimulationTime::set_time_ms(BASE_EPOCH_MS + epoch_offset);

        // Mark this thread as running a simulation, as the other runners do:
        // Turmoil runs every host on it, and process-global state such as
        // `network_status` ignores simulated nodes by this marker (#5858).
        crate::ring::topology_registry::set_current_network_name(&self.name);

        // Build Turmoil simulation with seeded RNG for deterministic execution
        let mut sim = turmoil::Builder::new()
            .simulation_duration(simulation_duration)
            .rng_seed(seed)
            .build();

        // Get total peer count for event generation
        let total_peer_num = self.gateways.len() + self.nodes.len();

        // Register all gateways as Turmoil hosts
        // Turmoil's sim.host requires Fn (can be called multiple times),
        // so we wrap non-Clone values in Arc<Mutex<Option<T>>> and take them on first call
        let gateways: Vec<_> = std::mem::take(&mut self.gateways);
        for (node, config) in gateways {
            let label = config.label.clone();
            let host_name = label.to_string();
            let receiver_ch = self.receiver_ch.clone();

            // Create shared in-memory storage for this node
            let shared_storage = crate::wasm_runtime::MockStateStorage::new();
            self.final_states
                .register(&self.node_addresses[&label], &shared_storage);

            let mut user_events = MemoryEventsGen::<R>::new_with_seed(
                receiver_ch,
                node.config.key_pair.public().clone(),
                seed,
            );
            user_events.rng_params(label.number(), total_peer_num, max_contract_num, iterations);

            let span = tracing::info_span!("turmoil_gateway", %label);

            // Store label for later reference
            self.labels
                .push((label.clone(), node.config.key_pair.public().clone()));

            // Wrap in Option so we can take() on first call
            let node = Arc::new(Mutex::new(Some(node)));
            let user_events = Arc::new(Mutex::new(Some(user_events)));
            let span = Arc::new(Mutex::new(Some(span)));
            let shared_storage = Arc::new(Mutex::new(Some(shared_storage)));

            sim.host(host_name, move || {
                let node = node.clone();
                let user_events = user_events.clone();
                let span = span.clone();
                let shared_storage = shared_storage.clone();

                async move {
                    let node = node
                        .lock()
                        .unwrap()
                        .take()
                        .expect("Turmoil host should only be called once");
                    let user_events = user_events
                        .lock()
                        .unwrap()
                        .take()
                        .expect("Turmoil host should only be called once");
                    let span = span
                        .lock()
                        .unwrap()
                        .take()
                        .expect("Turmoil host should only be called once");
                    let shared_storage = shared_storage
                        .lock()
                        .unwrap()
                        .take()
                        .expect("Turmoil host should only be called once");

                    node.run_node_with_shared_storage(user_events, span, shared_storage)
                        .await
                        .map_err(|e| {
                            Box::new(std::io::Error::other(e.to_string()))
                                as Box<dyn std::error::Error>
                        })
                }
            });
        }

        // Register all regular nodes as Turmoil hosts
        let nodes: Vec<_> = std::mem::take(&mut self.nodes);
        for (node, label) in nodes {
            let host_name = label.to_string();
            let receiver_ch = self.receiver_ch.clone();

            // Create shared in-memory storage for this node
            let shared_storage = crate::wasm_runtime::MockStateStorage::new();
            self.final_states
                .register(&self.node_addresses[&label], &shared_storage);

            let mut user_events = MemoryEventsGen::<R>::new_with_seed(
                receiver_ch,
                node.config.key_pair.public().clone(),
                seed,
            );
            user_events.rng_params(label.number(), total_peer_num, max_contract_num, iterations);

            let span = tracing::info_span!("turmoil_node", %label);

            // Store label for later reference
            self.labels
                .push((label.clone(), node.config.key_pair.public().clone()));

            // Wrap in Option so we can take() on first call
            let node = Arc::new(Mutex::new(Some(node)));
            let user_events = Arc::new(Mutex::new(Some(user_events)));
            let span = Arc::new(Mutex::new(Some(span)));
            let shared_storage = Arc::new(Mutex::new(Some(shared_storage)));

            sim.host(host_name, move || {
                let node = node.clone();
                let user_events = user_events.clone();
                let span = span.clone();
                let shared_storage = shared_storage.clone();

                async move {
                    let node = node
                        .lock()
                        .unwrap()
                        .take()
                        .expect("Turmoil host should only be called once");
                    let user_events = user_events
                        .lock()
                        .unwrap()
                        .take()
                        .expect("Turmoil host should only be called once");
                    let span = span
                        .lock()
                        .unwrap()
                        .take()
                        .expect("Turmoil host should only be called once");
                    let shared_storage = shared_storage
                        .lock()
                        .unwrap()
                        .take()
                        .expect("Turmoil host should only be called once");

                    node.run_node_with_shared_storage(user_events, span, shared_storage)
                        .await
                        .map_err(|e| {
                            Box::new(std::io::Error::other(e.to_string()))
                                as Box<dyn std::error::Error>
                        })
                }
            });
        }

        // Take the event controller and labels for triggering events
        let user_ev_controller = self
            .user_ev_controller
            .take()
            .expect("user_ev_controller should be set");
        let labels: Vec<_> = self.labels.clone();

        // Register the test function as a Turmoil client
        sim.client("test", async move {
            // Give nodes time to start and establish connections
            tokio::time::sleep(Duration::from_secs(2)).await;

            // Use a seeded RNG for deterministic peer selection
            use rand::SeedableRng;
            use rand::prelude::*;
            let mut event_rng = <rand::rngs::SmallRng as SeedableRng>::seed_from_u64(seed);

            // Trigger events by sending signals to peer event generators
            // Each signal tells one peer to generate its next random event
            // Use longer delays to ensure each event completes before the next starts
            for event_id in 0..iterations as u32 {
                // Pick a random peer to generate an event
                if let Some((_, peer_key)) = labels.choose(&mut event_rng) {
                    if user_ev_controller
                        .send((event_id, peer_key.clone()))
                        .is_err()
                    {
                        tracing::warn!(event_id, "Failed to send event signal - receivers dropped");
                        break;
                    }

                    // Delay between events to allow processing and control virtual time pacing
                    tokio::time::sleep(event_wait).await;
                }
            }

            // Wait for events to fully propagate through the network
            tokio::time::sleep(Duration::from_secs(2)).await;

            // Run the user's test function
            test_fn().await
        });

        // Run the simulation
        run_turmoil_on_virtual_time(&mut sim, &self.virtual_time)
    }

    /// Run a deterministic simulation with controlled events using Turmoil.
    ///
    /// Unlike `run_simulation` which uses random events, this method takes
    /// a predefined sequence of operations that will be executed in order.
    /// This is useful for testing specific scenarios like subscription topology.
    ///
    /// The simulation runs under Turmoil's deterministic scheduler, so
    /// `tokio::time::sleep` and other time-dependent operations are controlled.
    ///
    /// # Arguments
    /// * `seed` - Random seed for deterministic simulation
    /// * `operations` - Sequence of operations to execute in order
    /// * `simulation_duration` - Maximum duration for the simulation
    /// * `post_operations_wait` - Time to wait after operations complete (for recovery, etc.)
    ///
    /// # Returns
    /// A `turmoil::Result` indicating success or failure.
    ///
    /// # Example
    /// ```ignore
    /// let operations = vec![
    ///     ScheduledOperation::new(NodeLabel::gateway("test", 0), SimOperation::Put { ... }),
    ///     ScheduledOperation::new(NodeLabel::node("test", 1), SimOperation::Subscribe { ... }),
    /// ];
    /// let result = sim.run_controlled_simulation(
    ///     SEED,
    ///     operations,
    ///     Duration::from_secs(120),
    ///     Duration::from_secs(60), // Wait for orphan recovery
    /// );
    /// // After simulation, check result.topology_snapshots
    /// ```
    #[cfg(any(test, feature = "testing"))]
    pub fn run_controlled_simulation(
        mut self,
        seed: u64,
        operations: Vec<ScheduledOperation>,
        simulation_duration: Duration,
        post_operations_wait: Duration,
    ) -> ControlledSimulationResult {
        self.assert_no_quic_endpoint_probe();
        use crate::config::{GlobalRng, GlobalSimulationTime};
        use crate::ring::topology_registry::{
            get_all_topology_snapshots, set_current_network_name,
        };
        use std::collections::HashMap;
        use std::sync::Mutex;

        // Set up deterministic RNG and time for reproducible simulation
        GlobalRng::set_seed(seed);

        // Derive simulation epoch from seed for deterministic ULID generation
        const BASE_EPOCH_MS: u64 = 1577836800000; // 2020-01-01 00:00:00 UTC
        const RANGE_MS: u64 = 5 * 365 * 24 * 60 * 60 * 1000; // ~5 years in ms
        let epoch_offset = seed % RANGE_MS;
        GlobalSimulationTime::set_time_ms(BASE_EPOCH_MS + epoch_offset);

        // Set the current network name for topology registration
        set_current_network_name(&self.name);

        // Save network name for topology retrieval after simulation
        let network_name = self.name.clone();

        // Build Turmoil simulation with seeded RNG for deterministic execution
        let mut sim = turmoil::Builder::new()
            .simulation_duration(simulation_duration)
            .rng_seed(seed)
            .build();

        // Separate SeedContract operations (pre-simulation storage seeding)
        // from event operations (dispatched during simulation).
        let mut seed_ops: Vec<(NodeLabel, ContractContainer, Vec<u8>)> = Vec::new();
        // SeedHostedContract operations: like seed_ops, but the contract is
        // injected into the owning node's `contracts` list (below, before the
        // nodes are drained into Turmoil host closures) so startup
        // `append_contracts` registers genuine hosting + subscription.
        let mut seed_hosted_ops: Vec<(NodeLabel, ContractContainer, Vec<u8>)> = Vec::new();
        // SeedDemandlessCopy operations: like seed_hosted_ops, but injected with
        // `SeedMode::Demandless` so `append_contracts` registers a demandless
        // every-hop copy (hosting + local interest, NO subscription) rather than
        // a subscribed host. See serve-DURING (#4642 R3 piece C).
        let mut seed_demandless_ops: Vec<(NodeLabel, ContractContainer, Vec<u8>)> = Vec::new();
        let mut event_ops: Vec<ScheduledOperation> = Vec::new();
        for scheduled_op in operations {
            match scheduled_op.operation {
                SimOperation::SeedContract {
                    ref contract,
                    ref state,
                } => {
                    seed_ops.push((scheduled_op.node, contract.clone(), state.clone()));
                }
                SimOperation::SeedHostedContract {
                    ref contract,
                    ref state,
                } => {
                    seed_hosted_ops.push((scheduled_op.node, contract.clone(), state.clone()));
                }
                SimOperation::SeedDemandlessCopy {
                    ref contract,
                    ref state,
                } => {
                    seed_demandless_ops.push((scheduled_op.node, contract.clone(), state.clone()));
                }
                SimOperation::Put { .. }
                | SimOperation::Get { .. }
                | SimOperation::Subscribe { .. }
                | SimOperation::Update { .. }
                | SimOperation::Disconnect
                // AdvanceHostingClock / CrashNode also flow through the ordered
                // event stream (so they fire in-sequence), but are routed to
                // `special_ops` at numbering time rather than to a node's
                // client-request generator.
                | SimOperation::AdvanceHostingClock { .. }
                | SimOperation::CrashNode
                | SimOperation::RecoverNode
                | SimOperation::SendSummaryRequest { .. }
                | SimOperation::LiftInlineLegFault { .. } => event_ops.push(scheduled_op),
            }
        }

        // Inject SeedHostedContract contracts into the owning node's `contracts`
        // list BEFORE the gateway/node Vecs are drained into Turmoil host
        // closures. At startup `append_contracts` runs a local PutQuery (no
        // network propagation) and, for `subscription = true`, registers the
        // contract in the Ring hosting manager (`host_contract` + `subscribe`)
        // so the node genuinely HOSTS it and the placement-migration trigger
        // (`ring.hosting_contract_keys`) sees it.
        for (target_label, contract, state) in seed_hosted_ops {
            let wrapped = WrappedState::new(state);
            let injected = self
                .nodes
                .iter_mut()
                .find(|(_, label)| *label == target_label)
                .map(|(node, _)| &mut node.contracts)
                .or_else(|| {
                    self.gateways
                        .iter_mut()
                        .find(|(_, cfg)| cfg.label == target_label)
                        .map(|(node, _)| &mut node.contracts)
                })
                .map(|contracts| contracts.push((contract, wrapped, SeedMode::Subscribed)))
                .is_some();
            assert!(
                injected,
                "SeedHostedContract: node {target_label:?} not found among gateways/nodes"
            );
        }

        // Inject SeedDemandlessCopy contracts with `SeedMode::Demandless`. Same
        // injection point as the hosted seed above, but startup
        // `append_contracts` installs a demandless every-hop copy (hosting +
        // local interest, no subscription, no local client access) — the state a
        // production every-hop store leaves on a relay hop, which serve-DURING
        // (#4642 R3 piece C) must serve locally.
        for (target_label, contract, state) in seed_demandless_ops {
            let wrapped = WrappedState::new(state);
            let injected = self
                .nodes
                .iter_mut()
                .find(|(_, label)| *label == target_label)
                .map(|(node, _)| &mut node.contracts)
                .or_else(|| {
                    self.gateways
                        .iter_mut()
                        .find(|(_, cfg)| cfg.label == target_label)
                        .map(|(node, _)| &mut node.contracts)
                })
                .map(|contracts| contracts.push((contract, wrapped, SeedMode::Demandless)))
                .is_some();
            assert!(
                injected,
                "SeedDemandlessCopy: node {target_label:?} not found among gateways/nodes"
            );
        }

        // In-order special dispatch: an event that the controlled-event client
        // performs itself (advance the shared hosting clock, or crash a node via
        // the fault injector) instead of turning into a client request.
        enum SpecialDispatch {
            AdvanceHostingClock(Duration),
            CrashNode(SocketAddr),
            RecoverNode(SocketAddr),
            SendSummaryRequest {
                from: NodeLabel,
                target: SocketAddr,
                key: ContractKey,
            },
            LiftInlineLegFault(ContractKey),
        }

        // Build a map of label -> list of (event_id, operation)
        let mut operations_by_node: HashMap<NodeLabel, Vec<(EventId, SimOperation)>> =
            HashMap::new();
        let mut operation_sequence: Vec<(EventId, NodeLabel)> = Vec::new();
        // Special ops (clock advance / crash) are dispatched in-order by the
        // controlled-event client itself rather than being turned into a client
        // request routed to a node. Keyed by their sequence event_id.
        let mut special_ops: HashMap<EventId, SpecialDispatch> = HashMap::new();

        for (event_id, scheduled_op) in event_ops.into_iter().enumerate() {
            let event_id = event_id as EventId;
            operation_sequence.push((event_id, scheduled_op.node.clone()));
            match scheduled_op.operation {
                SimOperation::AdvanceHostingClock { duration } => {
                    special_ops.insert(event_id, SpecialDispatch::AdvanceHostingClock(duration));
                }
                SimOperation::CrashNode => {
                    let addr = *self
                        .node_addresses
                        .get(&scheduled_op.node)
                        .unwrap_or_else(|| {
                            panic!(
                                "CrashNode: node {:?} has no known address",
                                scheduled_op.node
                            )
                        });
                    special_ops.insert(event_id, SpecialDispatch::CrashNode(addr));
                }
                SimOperation::RecoverNode => {
                    let addr = *self
                        .node_addresses
                        .get(&scheduled_op.node)
                        .unwrap_or_else(|| {
                            panic!(
                                "RecoverNode: node {:?} has no known address",
                                scheduled_op.node
                            )
                        });
                    special_ops.insert(event_id, SpecialDispatch::RecoverNode(addr));
                }
                SimOperation::SendSummaryRequest { key, ref to } => {
                    let target = *self.node_addresses.get(to).unwrap_or_else(|| {
                        panic!("SendSummaryRequest: node {to:?} has no known address")
                    });
                    special_ops.insert(
                        event_id,
                        SpecialDispatch::SendSummaryRequest {
                            from: scheduled_op.node.clone(),
                            target,
                            key,
                        },
                    );
                }
                SimOperation::LiftInlineLegFault { key } => {
                    special_ops.insert(event_id, SpecialDispatch::LiftInlineLegFault(key));
                }
                op @ (SimOperation::Put { .. }
                | SimOperation::Get { .. }
                | SimOperation::Subscribe { .. }
                | SimOperation::Update { .. }
                | SimOperation::Disconnect) => {
                    operations_by_node
                        .entry(scheduled_op.node)
                        .or_default()
                        .push((event_id, op));
                }
                // Seed ops were split out before the numbering loop (see the
                // separation match above), so they never reach here.
                SimOperation::SeedContract { .. }
                | SimOperation::SeedHostedContract { .. }
                | SimOperation::SeedDemandlessCopy { .. } => {
                    unreachable!(
                        "SeedContract/SeedHostedContract/SeedDemandlessCopy are separated out \
                         before numbering"
                    )
                }
            }
        }

        // Handle for the controllable hosting clock (if any), captured into the
        // controlled-event client so `AdvanceHostingClock` can advance it
        // in-order with the rest of the sequence.
        let hosting_clock = self.hosting_clock.clone();

        // Collect storage handles for the result — cloning Arc-backed storage
        // gives tests access to the same data written during the simulation.
        let mut node_storages: HashMap<NodeLabel, crate::wasm_runtime::MockStateStorage> =
            HashMap::new();
        // Pre-seeded contract stores for nodes with SeedContract operations.
        // Wrapped in Arc<Mutex> so closures can look up their store at
        // startup (after seed_ops populates the map, before the run).
        let contract_stores: Arc<
            Mutex<HashMap<NodeLabel, crate::wasm_runtime::InMemoryContractStore>>,
        > = Arc::new(Mutex::new(HashMap::new()));

        let use_mock_wasm = self.use_mock_wasm;

        // Register all gateways as Turmoil hosts
        let gateways: Vec<_> = std::mem::take(&mut self.gateways);
        for (mut node, config) in gateways {
            let label = config.label.clone();
            let host_name = label.to_string();
            let receiver_ch = self.receiver_ch.clone();

            // Capture slot for this node's live Ring (governance ban-list
            // observation post-simulation). See `shared_rings`.
            let ring_slot: Arc<parking_lot::Mutex<Option<Arc<crate::ring::Ring>>>> =
                Arc::new(parking_lot::Mutex::new(None));
            node.shared_ring = Some(ring_slot.clone());
            self.shared_rings.insert(label.clone(), ring_slot);

            // Create shared in-memory storage for this node
            let shared_storage = crate::wasm_runtime::MockStateStorage::new();
            node_storages.insert(label.clone(), shared_storage.clone());
            self.final_states
                .register(&self.node_addresses[&label], &shared_storage);

            // Create MemoryEventsGen without RNG (deterministic mode)
            // Clone receiver_ch so each node gets its own subscription
            let mut user_events =
                MemoryEventsGen::new(receiver_ch.clone(), node.config.key_pair.public().clone());

            // Populate events for this node
            if let Some(node_ops) = operations_by_node.remove(&label) {
                let events: Vec<_> = node_ops
                    .into_iter()
                    .map(|(id, op)| (id, op.into_client_request()))
                    .collect();
                user_events.generate_events(events);
            }

            let span = tracing::info_span!("turmoil_gateway_controlled", %label);

            // Store label for later reference
            self.labels
                .push((label.clone(), node.config.key_pair.public().clone()));

            // Wrap in Option so we can take() on first call
            let node = Arc::new(Mutex::new(Some(node)));
            let user_events = Arc::new(Mutex::new(Some(user_events)));
            let span = Arc::new(Mutex::new(Some(span)));
            let shared_storage = Arc::new(Mutex::new(Some(shared_storage)));
            let contract_stores = contract_stores.clone();
            let label_for_closure = label.clone();
            let start_delay = self
                .node_start_delays
                .get(&label)
                .copied()
                .unwrap_or(Duration::ZERO);

            sim.host(host_name, move || {
                let node = node.clone();
                let user_events = user_events.clone();
                let span = span.clone();
                let shared_storage = shared_storage.clone();
                let contract_stores = contract_stores.clone();
                let label = label_for_closure.clone();

                async move {
                    if !start_delay.is_zero() {
                        tokio::time::sleep(start_delay).await;
                    }
                    let node = node
                        .lock()
                        .unwrap()
                        .take()
                        .expect("Turmoil host should only be called once");
                    let user_events = user_events
                        .lock()
                        .unwrap()
                        .take()
                        .expect("Turmoil host should only be called once");
                    let span = span
                        .lock()
                        .unwrap()
                        .take()
                        .expect("Turmoil host should only be called once");
                    let shared_storage = shared_storage
                        .lock()
                        .unwrap()
                        .take()
                        .expect("Turmoil host should only be called once");
                    let cs = contract_stores.lock().unwrap().remove(&label);

                    if use_mock_wasm {
                        node.run_node_with_mock_wasm(user_events, span, shared_storage, cs)
                            .await
                            .map_err(|e| {
                                Box::new(std::io::Error::other(e.to_string()))
                                    as Box<dyn std::error::Error>
                            })
                    } else {
                        node.run_node_with_shared_storage(user_events, span, shared_storage)
                            .await
                            .map_err(|e| {
                                Box::new(std::io::Error::other(e.to_string()))
                                    as Box<dyn std::error::Error>
                            })
                    }
                }
            });
        }

        // Register all regular nodes as Turmoil hosts
        let nodes: Vec<_> = std::mem::take(&mut self.nodes);
        for (mut node, label) in nodes {
            let host_name = label.to_string();
            let receiver_ch = self.receiver_ch.clone();

            // Capture slot for this node's live Ring (governance ban-list
            // observation post-simulation). See `shared_rings`.
            let ring_slot: Arc<parking_lot::Mutex<Option<Arc<crate::ring::Ring>>>> =
                Arc::new(parking_lot::Mutex::new(None));
            node.shared_ring = Some(ring_slot.clone());
            self.shared_rings.insert(label.clone(), ring_slot);

            // Create shared in-memory storage for this node
            let shared_storage = crate::wasm_runtime::MockStateStorage::new();
            node_storages.insert(label.clone(), shared_storage.clone());
            self.final_states
                .register(&self.node_addresses[&label], &shared_storage);

            // Create MemoryEventsGen without RNG (deterministic mode)
            // Clone receiver_ch so each node gets its own subscription
            let mut user_events =
                MemoryEventsGen::new(receiver_ch.clone(), node.config.key_pair.public().clone());

            // Populate events for this node
            if let Some(node_ops) = operations_by_node.remove(&label) {
                let events: Vec<_> = node_ops
                    .into_iter()
                    .map(|(id, op)| (id, op.into_client_request()))
                    .collect();
                user_events.generate_events(events);
            }

            let span = tracing::info_span!("turmoil_node_controlled", %label);

            // Store label for later reference
            self.labels
                .push((label.clone(), node.config.key_pair.public().clone()));

            // Wrap in Option so we can take() on first call
            let node = Arc::new(Mutex::new(Some(node)));
            let user_events = Arc::new(Mutex::new(Some(user_events)));
            let span = Arc::new(Mutex::new(Some(span)));
            let shared_storage = Arc::new(Mutex::new(Some(shared_storage)));
            let contract_stores = contract_stores.clone();
            let label_for_closure = label.clone();
            let start_delay = self
                .node_start_delays
                .get(&label)
                .copied()
                .unwrap_or(Duration::ZERO);

            sim.host(host_name, move || {
                let node = node.clone();
                let user_events = user_events.clone();
                let span = span.clone();
                let shared_storage = shared_storage.clone();
                let contract_stores = contract_stores.clone();
                let label = label_for_closure.clone();

                async move {
                    if !start_delay.is_zero() {
                        tokio::time::sleep(start_delay).await;
                    }
                    let node = node
                        .lock()
                        .unwrap()
                        .take()
                        .expect("Turmoil host should only be called once");
                    let user_events = user_events
                        .lock()
                        .unwrap()
                        .take()
                        .expect("Turmoil host should only be called once");
                    let span = span
                        .lock()
                        .unwrap()
                        .take()
                        .expect("Turmoil host should only be called once");
                    let shared_storage = shared_storage
                        .lock()
                        .unwrap()
                        .take()
                        .expect("Turmoil host should only be called once");
                    let cs = contract_stores.lock().unwrap().remove(&label);

                    if use_mock_wasm {
                        node.run_node_with_mock_wasm(user_events, span, shared_storage, cs)
                            .await
                            .map_err(|e| {
                                Box::new(std::io::Error::other(e.to_string()))
                                    as Box<dyn std::error::Error>
                            })
                    } else {
                        node.run_node_with_shared_storage(user_events, span, shared_storage)
                            .await
                            .map_err(|e| {
                                Box::new(std::io::Error::other(e.to_string()))
                                    as Box<dyn std::error::Error>
                            })
                    }
                }
            });
        }

        // Apply SeedContract operations: pre-populate specific nodes'
        // contract stores and state storage. This bypasses network PUT
        // so the contract exists only on the seeded nodes.
        for (label, contract, state) in seed_ops {
            let storage = node_storages
                .get(&label)
                .unwrap_or_else(|| panic!("SeedContract: node {label:?} not found in storages"));
            let key = contract.key();
            storage.seed_state(key, WrappedState::new(state));
            storage.seed_params(key, contract.params().clone());
            // Also seed into the contract store (WASM code + params).
            // Without this, the WASM cache check in client_events.rs
            // rejects subscribes with "contract WASM not cached locally".
            let mut stores = contract_stores.lock().unwrap();
            let contract_store = stores.entry(label.clone()).or_default();
            contract_store
                .store_contract(contract.clone())
                .unwrap_or_else(|e| {
                    panic!("SeedContract: failed to store contract for {label:?}: {e}")
                });
            tracing::debug!(
                node = %label,
                contract = %key,
                "SeedContract: pre-populated contract in node storage"
            );
        }

        // Take the event controller and labels for triggering events
        let user_ev_controller = self
            .user_ev_controller
            .take()
            .expect("user_ev_controller should be set");
        let labels: Vec<_> = self.labels.clone();

        // Build a map from NodeLabel to peer key for event triggering
        let label_to_key: HashMap<NodeLabel, _> = labels.into_iter().collect();

        // Clone the network name for the client closure (the outer
        // `network_name` is still needed after the run for topology capture).
        let network_name_for_client = network_name.clone();
        // Ring slots, so `SendSummaryRequest` can reach the sender's OpManager.
        let rings_for_client = self.shared_rings.clone();

        // Optional pre-operation join-convergence barrier (see
        // `wait_for_join_convergence_before_ops`). Captured by value into the
        // client closure.
        let wait_for_join_before_ops = self.wait_for_join_before_ops;
        let wait_for_links_before_ops = self.wait_for_links_before_ops.clone();
        let link_record: Arc<std::sync::Mutex<Option<LinkWait>>> = Default::default();
        let link_record_client = link_record.clone();
        let total_peers_expected = self.number_of_nodes + self.number_of_gateways;
        // Delay between triggering successive regular operations (default 3s).
        let controlled_op_interval = self
            .controlled_op_interval
            .unwrap_or_else(|| Duration::from_secs(3));
        // A peer counts as "joined" for the barrier once it has >= 1 established
        // ring connection. This is a slightly STRONGER condition than the
        // `peer_ready` bar `ensure_peer_ready` checks before letting a peer
        // originate an operation (`peer_ready` is set at handshake completion,
        // just before the connection is added to the ring), so any peer the
        // barrier counts as joined is definitely `peer_ready` — the barrier can
        // only over-wait, never under-wait, and every scheduled GET dispatches
        // rather than being rejected with `PeerNotJoined`. We deliberately do
        // NOT wait for the stronger min_connections/full-ring criterion: a
        // single connection is all a node needs to originate a GET (routing
        // stays correct from a lightly-connected node via the gateway-fallback
        // path), and waiting for a fully-formed ring roughly doubles the
        // barrier's wall-clock for no change in what the metric measures.
        const PEER_READY_MIN_CONNECTIONS: usize = 1;
        let join_conn_threshold = PEER_READY_MIN_CONNECTIONS;
        let join_record: Arc<std::sync::Mutex<Option<JoinConvergence>>> = Default::default();
        let join_record_client = join_record.clone();

        // Optional connection-count probes (see `with_connection_count_probes`).
        // Registered only when asked for, so other runs keep their timing.
        let probe_record: Arc<std::sync::Mutex<Vec<ConnectionCountProbe>>> = Default::default();
        // Dropped when the operations client below finishes (on any path),
        // which stops the probes: nodes shut down after that. Stopping then
        // also ends the run, so `node_connection_count` reads the Rings as
        // they were when the operations finished.
        let (probe_stop, mut probe_stopped) = tokio::sync::oneshot::channel::<()>();
        if !self.connection_count_probes.is_empty() {
            let probe_times = self.connection_count_probes.clone();
            let probe_rings = self.shared_rings.clone();
            let probe_record_client = probe_record.clone();
            sim.client("connection-count-probe", async move {
                let start = tokio::time::Instant::now();
                for at in probe_times {
                    // `biased`: on a tie the stop wins, deterministically.
                    tokio::select! {
                        biased;
                        _ = &mut probe_stopped => break,
                        _ = tokio::time::sleep_until(start + at) => {}
                    }
                    let counts = probe_rings
                        .iter()
                        .filter_map(|(label, slot)| {
                            slot.lock().as_ref().map(|ring| {
                                (label.clone(), ring.connection_manager.connection_count())
                            })
                        })
                        .collect();
                    probe_record_client
                        .lock()
                        .unwrap()
                        .push(ConnectionCountProbe { at, counts });
                }
                Ok(())
            });
        }

        // Register the test client that triggers controlled events
        sim.client("test", async move {
            let _probe_stop = probe_stop;
            // Give nodes time to start and establish connections
            tokio::time::sleep(Duration::from_secs(3)).await;

            // Optional join-convergence barrier: wait until enough peers have
            // finished joining before firing any scheduled operation, so the
            // operations run against a FORMED network instead of racing topology
            // formation. A peer registers a topology snapshot only after its own
            // address is established (`peer_ready`), so the distinct snapshot
            // count is a live join tally. Poll it, advancing virtual time via
            // short sleeps, until the target fraction joins or the cap elapses.
            // Default (`None`) skips this entirely, preserving historical timing.
            if let Some((min_fraction, max_wait)) = wait_for_join_before_ops {
                let target = ((total_peers_expected as f64) * min_fraction).ceil() as usize;
                let poll_interval = Duration::from_secs(5);
                let mut waited = Duration::ZERO;
                loop {
                    // Count peers that have reached the join threshold. Snapshot
                    // *presence* is gated only on the (early) bind address, so it
                    // is NOT a join signal; the stamped `connection_count` is.
                    let joined = get_all_topology_snapshots(&network_name_for_client)
                        .iter()
                        .filter(|s| s.connection_count >= join_conn_threshold)
                        .count();
                    if joined >= target {
                        tracing::info!(
                            joined,
                            target,
                            total = total_peers_expected,
                            waited_secs = waited.as_secs(),
                            "controlled sim: ring join-convergence reached — firing operations"
                        );
                        *join_record_client.lock().unwrap() = Some(JoinConvergence {
                            reached: true,
                            waited,
                            joined,
                            target,
                        });
                        break;
                    }
                    if waited >= max_wait {
                        *join_record_client.lock().unwrap() = Some(JoinConvergence {
                            reached: false,
                            waited,
                            joined,
                            target,
                        });
                        tracing::warn!(
                            joined,
                            target,
                            total = total_peers_expected,
                            waited_secs = waited.as_secs(),
                            "controlled sim: join-convergence cap reached before target — \
                             firing operations against a partially-formed network"
                        );
                        break;
                    }
                    tokio::time::sleep(poll_interval).await;
                    waited += poll_interval;
                }
            }

            // Optional link barrier: every listed link must exist before any
            // operation fires. If the bound passes first, no operation fires.
            if let Some((links, max_wait)) = wait_for_links_before_ops {
                // A link exists when each end holds the other as a ring
                // connection, matched by public key so another peer at the
                // same location cannot stand in for it.
                let missing_links = || -> Vec<(NodeLabel, NodeLabel)> {
                    let ring = |label: &NodeLabel| {
                        rings_for_client
                            .get(label)
                            .and_then(|slot| slot.lock().clone())
                    };
                    let holds = |holder: &crate::ring::Ring, peer: &crate::ring::Ring| {
                        let key = peer.connection_manager.own_location().pub_key().clone();
                        holder
                            .connection_manager
                            .get_connections_by_location()
                            .values()
                            .flatten()
                            .any(|conn| *conn.location.pub_key() == key)
                    };
                    links
                        .iter()
                        .filter(|(a, b)| {
                            !matches!(
                                (ring(a), ring(b)),
                                (Some(ra), Some(rb)) if holds(&ra, &rb) && holds(&rb, &ra)
                            )
                        })
                        .cloned()
                        .collect()
                };
                let mut waited = Duration::ZERO;
                loop {
                    let missing = missing_links();
                    if missing.is_empty() || waited >= max_wait {
                        let formed = missing.is_empty();
                        tracing::info!(
                            waited_secs = waited.as_secs(),
                            ?missing,
                            "controlled sim: link barrier ended"
                        );
                        *link_record_client.lock().unwrap() = Some(LinkWait { waited, missing });
                        if !formed {
                            return Ok(());
                        }
                        break;
                    }
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    waited += Duration::from_secs(1);
                }
            }

            // Trigger events in the specified order
            for (event_id, node_label) in operation_sequence {
                // Special in-order ops the client performs itself.
                if let Some(special) = special_ops.get(&event_id) {
                    match special {
                        SpecialDispatch::AdvanceHostingClock(duration) => {
                            match hosting_clock.as_ref() {
                                Some(clock) => {
                                    clock.advance_time(*duration);
                                    tracing::info!(
                                        event_id,
                                        advance_ms = duration.as_millis() as u64,
                                        "Advanced controlled hosting clock"
                                    );
                                }
                                None => tracing::warn!(
                                    event_id,
                                    "AdvanceHostingClock scheduled but no controllable \
                                     hosting clock was enabled (call \
                                     enable_hosting_time_control)"
                                ),
                            }
                        }
                        SpecialDispatch::CrashNode(addr) => {
                            if let Some(injector) = crate::node::network_bridge::get_fault_injector(
                                &network_name_for_client,
                            ) {
                                injector.lock().unwrap().config.crash_node(*addr);
                                tracing::info!(
                                    event_id,
                                    node = %node_label,
                                    ?addr,
                                    "Crashed node via fault injector (message-blocking)"
                                );
                            } else {
                                tracing::warn!(
                                    event_id,
                                    node = %node_label,
                                    "CrashNode scheduled but no fault injector registered"
                                );
                            }
                        }
                        SpecialDispatch::RecoverNode(addr) => {
                            if let Some(injector) = crate::node::network_bridge::get_fault_injector(
                                &network_name_for_client,
                            ) {
                                injector.lock().unwrap().config.recover_node(addr);
                                tracing::info!(
                                    event_id,
                                    node = %node_label,
                                    ?addr,
                                    "Recovered node via fault injector (messages flow again)"
                                );
                            } else {
                                tracing::warn!(
                                    event_id,
                                    node = %node_label,
                                    "RecoverNode scheduled but no fault injector registered"
                                );
                            }
                        }
                        SpecialDispatch::SendSummaryRequest { from, target, key } => {
                            let op_manager = rings_for_client
                                .get(from)
                                .and_then(|slot| slot.lock().clone())
                                .and_then(|ring| ring.upgrade_op_manager());
                            let Some(op_manager) = op_manager else {
                                panic!("SendSummaryRequest: node {from:?} has no live OpManager");
                            };
                            let sent = op_manager.try_notify_node_event(
                                crate::message::NodeEvent::SendInterestMessage {
                                    target: *target,
                                    message: crate::message::InterestMessage::SummaryRequest {
                                        hashes: vec![crate::ring::interest::contract_hash(key)],
                                    },
                                },
                            );
                            tracing::info!(
                                event_id,
                                node = %from,
                                %target,
                                contract = %key,
                                queued = sent.is_ok(),
                                "Sent SummaryRequest from a controlled event"
                            );
                        }
                        SpecialDispatch::LiftInlineLegFault(key) => {
                            crate::operations::update::inline_leg_fault_injection::seam::lift(key);
                            tracing::info!(event_id, contract = %key, "Lifted inline-leg fault");
                        }
                    }
                    // Let the effect settle before the next event.
                    tokio::time::sleep(Duration::from_secs(3)).await;
                    continue;
                }

                if let Some(peer_key) = label_to_key.get(&node_label) {
                    tracing::info!(
                        event_id,
                        node = %node_label,
                        "Triggering controlled event"
                    );

                    if user_ev_controller
                        .send((event_id, peer_key.clone()))
                        .is_err()
                    {
                        tracing::warn!(
                            event_id,
                            node = %node_label,
                            "Failed to send event signal - receivers dropped"
                        );
                        break;
                    }

                    // Wait for operation to complete before triggering next
                    // (overridable via `with_controlled_op_interval`; default 3s).
                    tokio::time::sleep(controlled_op_interval).await;
                } else {
                    tracing::warn!(
                        event_id,
                        node = %node_label,
                        "No peer key found for node label"
                    );
                }
            }

            // Wait for post-operation processing (orphan recovery, topology stabilization, etc.)
            tracing::info!(
                wait_secs = post_operations_wait.as_secs(),
                "Waiting for post-operation processing"
            );
            tokio::time::sleep(post_operations_wait).await;

            Ok(())
        });

        // Run the simulation
        let turmoil_result = run_turmoil_on_virtual_time(&mut sim, &self.virtual_time);

        // Capture topology snapshots BEFORE self is dropped (which clears them)
        let topology_snapshots = get_all_topology_snapshots(&network_name);

        // Capture renewal metrics BEFORE self is dropped — `SimNetwork::Drop`
        // calls `clear_renewal_metrics(&self.name)`, so reading the registry
        // after this function returns would always see an empty map (#4440).
        let renewal_metrics =
            crate::ring::topology_registry::get_all_renewal_metrics(&network_name);

        // Capture WASM-summarize counts BEFORE self drops (Drop clears the
        // registry), same lifetime constraint as the renewal metrics above. The
        // every-hop summarize-storm falsifier reads these after the run returns.
        let summarize_wasm_calls =
            crate::ring::topology_registry::get_all_summarize_wasm_calls(&network_name);
        let zombie_sweep_observations =
            crate::ring::topology_registry::get_all_zombie_sweep_observations(&network_name);

        // Capture the crash-drop count BEFORE self drops (Drop clears the fault
        // injector via `set_fault_injector(None)`). `> 0` proves a scripted
        // `CrashNode` actually blocked traffic — the discriminating signal for
        // piece-F crash tests.
        let crash_packets_dropped = crate::node::network_bridge::get_fault_injector(&network_name)
            .map(|inj| inj.lock().unwrap().stats.messages_dropped_crash)
            .unwrap_or(0);

        // Extract the live Rings captured during the run BEFORE self drops.
        let node_rings: HashMap<NodeLabel, Arc<crate::ring::Ring>> = self
            .shared_rings
            .iter()
            .filter_map(|(label, slot)| slot.lock().clone().map(|ring| (label.clone(), ring)))
            .collect();

        ControlledSimulationResult {
            turmoil_result,
            topology_snapshots,
            node_storages,
            node_rings,
            renewal_metrics,
            crash_packets_dropped,
            summarize_wasm_calls,
            zombie_sweep_observations,
            join_convergence: *join_record.lock().unwrap(),
            link_wait: link_record.lock().unwrap().clone(),
            connection_count_probes: std::mem::take(&mut *probe_record.lock().unwrap()),
        }
    }

    /// Run an fdev-style test using Turmoil's deterministic executor.
    ///
    /// This method provides the same functionality as the old `start_with_rand_gen`
    /// approach but runs everything inside Turmoil for full determinism.
    ///
    /// Returns `Ok(())` on success, or an error if the test failed.
    #[cfg(any(test, feature = "testing"))]
    pub fn run_fdev_test<R>(
        mut self,
        seed: u64,
        max_contract_num: usize,
        iterations: usize,
        simulation_duration: Duration,
        event_wait: Duration,
    ) -> anyhow::Result<()>
    where
        R: RandomEventGenerator + Send + 'static,
    {
        self.assert_no_quic_endpoint_probe();
        use crate::config::{GlobalRng, GlobalSimulationTime};
        use crate::ring::topology_registry::set_current_network_name;
        use std::sync::Mutex;

        // Set up deterministic RNG and time for reproducible simulation
        GlobalRng::set_seed(seed);

        // Derive simulation epoch from seed for deterministic ULID generation
        const BASE_EPOCH_MS: u64 = 1577836800000; // 2020-01-01 00:00:00 UTC
        const RANGE_MS: u64 = 5 * 365 * 24 * 60 * 60 * 1000; // ~5 years in ms
        let epoch_offset = seed % RANGE_MS;
        GlobalSimulationTime::set_time_ms(BASE_EPOCH_MS + epoch_offset);

        // Set the current network name for topology registration
        set_current_network_name(&self.name);

        // Build Turmoil simulation with seeded RNG for deterministic execution
        let mut sim = turmoil::Builder::new()
            .simulation_duration(simulation_duration)
            .rng_seed(seed)
            .build();

        // Get total peer count for event generation
        let total_peer_num = self.gateways.len() + self.nodes.len();

        // Register all gateways as Turmoil hosts
        let gateways: Vec<_> = std::mem::take(&mut self.gateways);
        for (node, config) in gateways {
            let label = config.label.clone();
            let host_name = label.to_string();
            let receiver_ch = self.receiver_ch.clone();

            // Create shared in-memory storage for this node
            let shared_storage = crate::wasm_runtime::MockStateStorage::new();

            let mut user_events = MemoryEventsGen::<R>::new_with_seed(
                receiver_ch,
                node.config.key_pair.public().clone(),
                seed,
            );
            user_events.rng_params(label.number(), total_peer_num, max_contract_num, iterations);

            let span = tracing::info_span!("turmoil_gateway", %label);

            // Store label for later reference
            self.labels
                .push((label.clone(), node.config.key_pair.public().clone()));

            // Wrap in Option so we can take() on first call
            let node = Arc::new(Mutex::new(Some(node)));
            let user_events = Arc::new(Mutex::new(Some(user_events)));
            let span = Arc::new(Mutex::new(Some(span)));
            let shared_storage = Arc::new(Mutex::new(Some(shared_storage)));

            sim.host(host_name, move || {
                let node = node.clone();
                let user_events = user_events.clone();
                let span = span.clone();
                let shared_storage = shared_storage.clone();

                async move {
                    let node = node
                        .lock()
                        .unwrap()
                        .take()
                        .expect("Turmoil host should only be called once");
                    let user_events = user_events
                        .lock()
                        .unwrap()
                        .take()
                        .expect("Turmoil host should only be called once");
                    let span = span
                        .lock()
                        .unwrap()
                        .take()
                        .expect("Turmoil host should only be called once");
                    let shared_storage = shared_storage
                        .lock()
                        .unwrap()
                        .take()
                        .expect("Turmoil host should only be called once");

                    node.run_node_with_shared_storage(user_events, span, shared_storage)
                        .await
                        .map_err(|e| {
                            Box::new(std::io::Error::other(e.to_string()))
                                as Box<dyn std::error::Error>
                        })
                }
            });
        }

        // Register all regular nodes as Turmoil hosts
        let nodes: Vec<_> = std::mem::take(&mut self.nodes);
        for (node, label) in nodes {
            let host_name = label.to_string();
            let receiver_ch = self.receiver_ch.clone();

            // Create shared in-memory storage for this node
            let shared_storage = crate::wasm_runtime::MockStateStorage::new();

            let mut user_events = MemoryEventsGen::<R>::new_with_seed(
                receiver_ch,
                node.config.key_pair.public().clone(),
                seed,
            );
            user_events.rng_params(label.number(), total_peer_num, max_contract_num, iterations);

            let span = tracing::info_span!("turmoil_node", %label);

            // Store label for later reference
            self.labels
                .push((label.clone(), node.config.key_pair.public().clone()));

            // Wrap in Option so we can take() on first call
            let node = Arc::new(Mutex::new(Some(node)));
            let user_events = Arc::new(Mutex::new(Some(user_events)));
            let span = Arc::new(Mutex::new(Some(span)));
            let shared_storage = Arc::new(Mutex::new(Some(shared_storage)));

            sim.host(host_name, move || {
                let node = node.clone();
                let user_events = user_events.clone();
                let span = span.clone();
                let shared_storage = shared_storage.clone();

                async move {
                    let node = node
                        .lock()
                        .unwrap()
                        .take()
                        .expect("Turmoil host should only be called once");
                    let user_events = user_events
                        .lock()
                        .unwrap()
                        .take()
                        .expect("Turmoil host should only be called once");
                    let span = span
                        .lock()
                        .unwrap()
                        .take()
                        .expect("Turmoil host should only be called once");
                    let shared_storage = shared_storage
                        .lock()
                        .unwrap()
                        .take()
                        .expect("Turmoil host should only be called once");

                    node.run_node_with_shared_storage(user_events, span, shared_storage)
                        .await
                        .map_err(|e| {
                            Box::new(std::io::Error::other(e.to_string()))
                                as Box<dyn std::error::Error>
                        })
                }
            });
        }

        // Take the event controller and labels for triggering events
        let user_ev_controller = self
            .user_ev_controller
            .take()
            .expect("user_ev_controller should be set");
        let labels: Vec<_> = self.labels.clone();

        // Clone event logs handle for convergence checking
        let event_logs = self.event_listener.logs.clone();

        // Register the test function as a Turmoil client
        sim.client("test", async move {
            // Give nodes time to start and establish connections
            tokio::time::sleep(Duration::from_secs(2)).await;

            // Use a seeded RNG for deterministic peer selection
            use rand::SeedableRng;
            use rand::prelude::*;
            let mut event_rng = <rand::rngs::SmallRng as SeedableRng>::seed_from_u64(seed);

            // Trigger events by sending signals to peer event generators
            for event_id in 0..iterations as u32 {
                // Pick a random peer to generate an event
                if let Some((_, peer_key)) = labels.choose(&mut event_rng) {
                    if user_ev_controller
                        .send((event_id, peer_key.clone()))
                        .is_err()
                    {
                        tracing::warn!(event_id, "Failed to send event signal - receivers dropped");
                        break;
                    }
                }

                // Wait between events (Turmoil handles this deterministically)
                tokio::time::sleep(event_wait).await;
            }

            // Wait for events to fully propagate through the network
            tokio::time::sleep(Duration::from_secs(2)).await;

            // Convergence checking happens here, inside Turmoil
            // Count subscribed contracts from event logs
            let subscribed_count = {
                use std::collections::HashSet;
                let logs = event_logs.lock().await;
                let mut subscribed_contracts: HashSet<String> = HashSet::new();
                for log in logs.iter() {
                    if let crate::tracing::EventKind::Subscribe(
                        crate::tracing::SubscribeEvent::SubscribeSuccess { key, .. },
                    ) = &log.kind
                    {
                        subscribed_contracts.insert(format!("{:?}", key));
                    }
                }
                subscribed_contracts.len()
            };

            if subscribed_count > 0 {
                tracing::info!(
                    "Found {} subscribed contracts, checking convergence...",
                    subscribed_count
                );

                // Simple convergence check within Turmoil
                // We'll just wait a bit and then check final state
                tokio::time::sleep(Duration::from_secs(10)).await;

                // TODO: Add actual convergence checking here if needed
                // For now, we just let the test complete
            }

            Ok(())
        });

        // Run the simulation
        run_turmoil_on_virtual_time(&mut sim, &self.virtual_time)
            .map_err(|e| anyhow::anyhow!("Turmoil simulation failed: {:?}", e))
    }

    /// Run a simulation using a single `current_thread` tokio runtime with paused time.
    ///
    /// This avoids Turmoil's O(n²) link overhead and O(n³) per-tick cost, making it
    /// feasible to simulate hundreds of nodes. Determinism is achieved via:
    /// - `current_thread` runtime (single-threaded, no scheduling races)
    /// - `start_paused(true)` (tokio auto-advances time deterministically)
    /// - `GlobalRng::set_seed` (seeded randomness)
    /// - `deterministic_select!` (ordered select branches)
    /// - `SimulationSocket` with BTreeMap (deterministic address ordering)
    #[cfg(any(test, feature = "testing"))]
    pub fn run_simulation_direct<R>(
        mut self,
        seed: u64,
        max_contract_num: usize,
        iterations: usize,
        event_wait: Duration,
    ) -> anyhow::Result<()>
    where
        R: RandomEventGenerator + Send + 'static,
    {
        use crate::config::{GlobalRng, GlobalSimulationTime, SimulationTransportOpt};
        use crate::ring::topology_registry::set_current_network_name;

        // Set up deterministic RNG and time for reproducible simulation
        GlobalRng::set_seed(seed);

        const BASE_EPOCH_MS: u64 = 1577836800000; // 2020-01-01 00:00:00 UTC
        const RANGE_MS: u64 = 5 * 365 * 24 * 60 * 60 * 1000; // ~5 years in ms
        let epoch_offset = seed % RANGE_MS;
        GlobalSimulationTime::set_time_ms(BASE_EPOCH_MS + epoch_offset);

        set_current_network_name(&self.name);

        // Single-threaded runtime with paused time for deterministic execution
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()?;

        let total_peer_num = self.gateways.len() + self.nodes.len();

        // Extend connection idle timeout for ALL simulations. In start_paused(true)
        // mode, virtual time jumps past 120s during spawn_blocking (WASM execution),
        // causing spurious connection drops even with keepalive enabled.
        crate::config::SimulationIdleTimeout::enable();

        // Relax transport timers for ALL direct-runner simulations. Disables keepalive
        // and uses 5x slower ACK/resend/rate-update intervals. In start_paused(true)
        // mode, production-rate timer firings create excessive virtual time advances
        // that interfere with heartbeat and broadcast scheduling, causing
        // non-deterministic convergence failures even in small networks.
        SimulationTransportOpt::enable();
        let use_mock_wasm = self.use_mock_wasm;
        let skip_convergence_wait = self.skip_convergence_wait;

        let result: anyhow::Result<()> = rt.block_on(async {
            // Time driver: bridges tokio's paused time → VirtualTime
            // When all tasks are idle, tokio auto-advances past the 1ms sleep,
            // which wakes this driver, which advances VirtualTime, which wakes
            // VirtualSleep futures in node tasks.
            let vt = self.virtual_time.clone();
            let time_driver = tokio::spawn(async move {
                let start = tokio::time::Instant::now();
                loop {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                    vt.advance_to(start.elapsed().as_nanos() as u64);
                }
            });

            // Shared state for chaos driver to crash/restart nodes
            let direct_nodes: Arc<tokio::sync::Mutex<HashMap<NodeLabel, DirectNodeState>>> =
                Arc::new(tokio::sync::Mutex::new(HashMap::new()));

            // Spawn gateway nodes
            let mut node_handles = Vec::new();

            let gateways: Vec<_> = std::mem::take(&mut self.gateways);
            for (node, config) in gateways {
                let label = config.label.clone();
                let receiver_ch = self.receiver_ch.clone();
                let addr = *self.node_addresses.get(&label).expect("gateway address");

                let shared_storage = crate::wasm_runtime::MockStateStorage::new();
                self.final_states.register(&addr, &shared_storage);

                let mut user_events = MemoryEventsGen::<R>::new_with_seed(
                    receiver_ch,
                    node.config.key_pair.public().clone(),
                    seed,
                );
                user_events.rng_params(
                    label.number(),
                    total_peer_num,
                    max_contract_num,
                    iterations,
                );

                let span = tracing::info_span!("direct_gateway", %label);

                self.labels
                    .push((label.clone(), node.config.key_pair.public().clone()));

                let handle = if use_mock_wasm {
                    tokio::spawn(async move {
                        node.run_node_with_mock_wasm(user_events, span, shared_storage, None)
                            .await
                    })
                } else {
                    tokio::spawn(async move {
                        node.run_node_with_shared_storage(user_events, span, shared_storage)
                            .await
                    })
                };

                {
                    let mut nodes_map = direct_nodes.lock().await;
                    nodes_map.insert(
                        label.clone(),
                        DirectNodeState {
                            label: label.clone(),
                            addr,
                            is_gateway: true,
                            permanently_dropped: false,
                        },
                    );
                }

                node_handles.push(handle);
            }

            // Spawn regular nodes with staggered start
            let nodes: Vec<_> = std::mem::take(&mut self.nodes);
            for (i, (node, label)) in nodes.into_iter().enumerate() {
                let receiver_ch = self.receiver_ch.clone();
                let addr = *self.node_addresses.get(&label).expect("node address");

                let shared_storage = crate::wasm_runtime::MockStateStorage::new();
                self.final_states.register(&addr, &shared_storage);

                let mut user_events = MemoryEventsGen::<R>::new_with_seed(
                    receiver_ch,
                    node.config.key_pair.public().clone(),
                    seed,
                );
                user_events.rng_params(
                    label.number(),
                    total_peer_num,
                    max_contract_num,
                    iterations,
                );

                let span = tracing::info_span!("direct_node", %label);

                self.labels
                    .push((label.clone(), node.config.key_pair.public().clone()));

                let backoff = self.start_backoff * (i as u32 + 1);
                let handle = if use_mock_wasm {
                    tokio::spawn(async move {
                        tokio::time::sleep(backoff).await;
                        node.run_node_with_mock_wasm(user_events, span, shared_storage, None)
                            .await
                    })
                } else {
                    tokio::spawn(async move {
                        tokio::time::sleep(backoff).await;
                        node.run_node_with_shared_storage(user_events, span, shared_storage)
                            .await
                    })
                };

                {
                    let mut nodes_map = direct_nodes.lock().await;
                    nodes_map.insert(
                        label.clone(),
                        DirectNodeState {
                            label: label.clone(),
                            addr,
                            is_gateway: false,
                            permanently_dropped: false,
                        },
                    );
                }

                node_handles.push(handle);
            }

            #[cfg(any(test, feature = "testing"))]
            self.spawn_quic_endpoint_probe();

            // Chaos driver: periodically crash/recover nodes via fault injection.
            //
            // Uses "soft crash" via the fault injector (blocks all messages to/from
            // a node) rather than aborting tasks. This avoids orphaned sub-tasks
            // that would stall tokio's time auto-advance in start_paused(true).
            // The node's event loop keeps running but is functionally dead since
            // all its messages are dropped.
            let chaos_driver = if let Some(churn_config) = self.churn_config.clone() {
                use crate::node::network_bridge::get_fault_injector;
                use rand::SeedableRng;
                use rand::prelude::*;

                let chaos_nodes = direct_nodes.clone();
                let network_name = self.name.clone();
                let non_gateway_count = self.number_of_nodes;
                let max_crashes = churn_config
                    .max_simultaneous_crashes
                    .unwrap_or((non_gateway_count / 4).max(1));

                Some(tokio::spawn(async move {
                    let mut chaos_rng = <rand::rngs::SmallRng as SeedableRng>::seed_from_u64(
                        seed.wrapping_add(0xC1_0055_DEAD),
                    );

                    // Wait for warmup before starting churn
                    tokio::time::sleep(churn_config.warmup_delay).await;

                    // Track which nodes are currently crashed (pending recovery)
                    let mut pending_recovery: Vec<(NodeLabel, tokio::time::Instant)> = Vec::new();
                    let mut total_crashes: usize = 0;
                    let mut total_recoveries: usize = 0;
                    let mut total_permanent: usize = 0;

                    loop {
                        tokio::time::sleep(churn_config.tick_interval).await;

                        // Phase 1: Recover nodes whose recovery delay has elapsed
                        let now = tokio::time::Instant::now();
                        let mut recovered = Vec::new();
                        pending_recovery.retain(|(label, crash_time)| {
                            if now.duration_since(*crash_time) >= churn_config.recovery_delay {
                                recovered.push(label.clone());
                                false
                            } else {
                                true
                            }
                        });

                        for label in recovered {
                            let nodes_map = chaos_nodes.lock().await;
                            let state = match nodes_map.get(&label) {
                                Some(s) if !s.permanently_dropped => s,
                                _ => continue,
                            };
                            let addr = state.addr;
                            drop(nodes_map);

                            // Unblock messages — node resumes normal operation
                            if let Some(injector) = get_fault_injector(&network_name) {
                                let mut inj = injector.lock().unwrap();
                                inj.config.recover_node(&addr);
                            }

                            total_recoveries += 1;
                            tracing::info!(
                                ?label,
                                ?addr,
                                total_recoveries,
                                "Chaos driver: node recovered"
                            );
                        }

                        // Phase 2: Crash eligible nodes
                        let mut currently_crashed = pending_recovery.len();
                        if currently_crashed >= max_crashes {
                            continue;
                        }

                        let nodes_map = chaos_nodes.lock().await;
                        let eligible: Vec<(NodeLabel, SocketAddr)> = nodes_map
                            .values()
                            .filter(|s| {
                                !s.is_gateway
                                    && !s.permanently_dropped
                                    && !pending_recovery.iter().any(|(l, _)| l == &s.label)
                            })
                            .map(|s| (s.label.clone(), s.addr))
                            .collect();
                        drop(nodes_map);

                        for (label, addr) in eligible {
                            if currently_crashed >= max_crashes {
                                break;
                            }
                            if !chaos_rng.random_bool(churn_config.crash_probability) {
                                continue;
                            }

                            let is_permanent =
                                chaos_rng.random_bool(churn_config.permanent_crash_rate);

                            // Block all messages to/from this node
                            if let Some(injector) = get_fault_injector(&network_name) {
                                let mut inj = injector.lock().unwrap();
                                inj.config.crash_node(addr);
                            }

                            total_crashes += 1;

                            if is_permanent {
                                let mut nodes_map = chaos_nodes.lock().await;
                                if let Some(state) = nodes_map.get_mut(&label) {
                                    state.permanently_dropped = true;
                                }
                                total_permanent += 1;
                                tracing::info!(
                                    ?label,
                                    ?addr,
                                    total_permanent,
                                    "Chaos driver: node permanently crashed"
                                );
                            } else {
                                pending_recovery.push((label.clone(), tokio::time::Instant::now()));
                                currently_crashed += 1;
                                tracing::info!(
                                    ?label,
                                    ?addr,
                                    total_crashes,
                                    "Chaos driver: node crashed (will recover)"
                                );
                            }
                        }
                    }
                }))
            } else {
                None
            };

            // Event driver: identical logic to run_fdev_test's client
            let user_ev_controller = self
                .user_ev_controller
                .take()
                .expect("user_ev_controller should be set");
            let labels: Vec<_> = self.labels.clone();
            let event_logs = self.event_listener.logs.clone();
            let final_states = self.final_states.clone();

            // Give nodes time to start and establish connections
            tokio::time::sleep(Duration::from_secs(2)).await;

            // Use a seeded RNG for deterministic peer selection
            use rand::SeedableRng;
            use rand::prelude::*;
            let mut event_rng = <rand::rngs::SmallRng as SeedableRng>::seed_from_u64(seed);

            for event_id in 0..iterations as u32 {
                if let Some((_, peer_key)) = labels.choose(&mut event_rng) {
                    if user_ev_controller
                        .send((event_id, peer_key.clone()))
                        .is_err()
                    {
                        tracing::warn!(event_id, "Failed to send event signal - receivers dropped");
                        break;
                    }
                }
                tokio::time::sleep(event_wait).await;
            }

            // Wait for convergence with interest-sync repair.
            //
            // Poll convergence periodically while advancing virtual time.
            // Each poll interval lets heartbeat timers fire and broadcast
            // processing complete. The heartbeat interval is 300s, so
            // 1800s covers six full cycles — enough for cascading repair
            // broadcasts to propagate even when multiple state versions
            // compete across multi-hop topologies.
            //
            // Early exit: if all contracts converge, we break immediately.
            //
            // When `skip_convergence_wait` is set (TestConfig::no_convergence_wait()),
            // we do only a brief fixed settle and skip the polling loop entirely. The
            // polling tail is advisory — it only logs on failure, never fails the
            // simulation — so a test that never asserts convergence gains nothing from
            // it but pays up to 1800s of virtual time when the network happens not to
            // converge, which is exactly how test_interest_renewal timed out in CI (#3792).
            tokio::time::sleep(Duration::from_secs(15)).await;

            if skip_convergence_wait {
                tracing::info!(
                    "Skipping convergence-polling tail (require_convergence = false); \
                     brief settle only"
                );
            } else {
                let converged = 'convergence: {
                    for round in 0..30u32 {
                        let result =
                            check_convergence_from_logs_and_state(&event_logs, &final_states).await;
                        let total = result.converged.len() + result.diverged.len();
                        if total > 0 && result.diverged.is_empty() {
                            tracing::info!(
                                converged = result.converged.len(),
                                round,
                                "Convergence achieved during propagation"
                            );
                            break 'convergence true;
                        }
                        tracing::debug!(
                            converged = result.converged.len(),
                            diverged = result.diverged.len(),
                            round,
                            "Convergence not yet achieved, waiting..."
                        );
                        tokio::time::sleep(Duration::from_secs(60)).await;
                    }
                    false
                };
                if !converged {
                    tracing::warn!(
                        "Propagation timeout — convergence not achieved after 30 rounds (1800s)"
                    );
                }
            }

            // The native wire trace keeps the connection state as the run
            // left it: the teardown below closes connections node by node.
            #[cfg(any(test, feature = "testing"))]
            crate::operations::connect::native_wire_trace::freeze_transports(&self.name);

            // Shutdown: abort chaos driver, time driver, then check node tasks
            if let Some(chaos) = chaos_driver {
                chaos.abort();
            }
            time_driver.abort();

            let mut first_error: Option<anyhow::Error> = None;
            for handle in node_handles {
                handle.abort();
                match handle.await {
                    // Node was aborted (normal shutdown) — ignore
                    Err(e) if e.is_cancelled() => {}
                    // Node panicked
                    Err(e) => {
                        let msg = format!("Node task panicked: {e}");
                        tracing::error!("{}", msg);
                        if first_error.is_none() {
                            first_error = Some(anyhow::anyhow!("{}", msg));
                        }
                    }
                    // Node returned an error before we aborted it
                    Ok(Err(e)) => {
                        tracing::error!("Node task failed: {e}");
                        if first_error.is_none() {
                            first_error = Some(e);
                        }
                    }
                    // Node completed successfully (unlikely — event loops run forever)
                    Ok(Ok(())) => {}
                }
            }

            if let Some(e) = first_error {
                return Err(e);
            }

            info!("Direct simulation completed successfully");
            Ok(())
        });

        result
    }

    // =========================================================================
    // Subscription Topology Validation
    // =========================================================================

    /// Get the network name for this simulation.
    pub fn network_name(&self) -> &str {
        &self.name
    }

    /// Get all subscription topology snapshots registered for this network.
    ///
    /// Returns snapshots registered by nodes via the topology registry.
    /// Call this after nodes have been running to see their subscription state.
    pub fn get_topology_snapshots(&self) -> Vec<crate::ring::topology_registry::TopologySnapshot> {
        crate::ring::topology_registry::get_all_topology_snapshots(&self.name)
    }

    /// Validate subscription topology for a specific contract.
    ///
    /// Checks for:
    /// - Bidirectional cycles that create isolated islands
    /// - Orphan hosters without recovery paths
    /// - Unreachable hosters
    /// - Proximity violations in upstream selection
    ///
    /// Returns a validation result with any issues found.
    pub fn validate_subscription_topology(
        &self,
        contract_id: &freenet_stdlib::prelude::ContractInstanceId,
        contract_location: f64,
    ) -> crate::ring::topology_registry::TopologyValidationResult {
        crate::ring::topology_registry::validate_topology(
            &self.name,
            contract_id,
            contract_location,
        )
    }

    /// Clear all topology snapshots for this network.
    ///
    /// Call this at the start of a test or after topology validation
    /// to reset the state.
    pub fn clear_topology_snapshots(&self) {
        crate::ring::topology_registry::clear_topology_snapshots(&self.name);
    }

    /// Assert that subscription topology is healthy for a contract.
    ///
    /// # Panics
    /// Panics if any topology issues are detected.
    pub fn assert_topology_healthy(
        &self,
        contract_id: &freenet_stdlib::prelude::ContractInstanceId,
        contract_location: f64,
    ) {
        let result = self.validate_subscription_topology(contract_id, contract_location);

        if !result.is_healthy() {
            let mut issues = Vec::new();

            if !result.bidirectional_cycles.is_empty() {
                issues.push(format!(
                    "ISSUE #2720: {} bidirectional cycles found: {:?}",
                    result.bidirectional_cycles.len(),
                    result.bidirectional_cycles
                ));
            }

            if !result.orphan_hosters.is_empty() {
                issues.push(format!(
                    "ISSUE #2719: {} orphan hosters found: {:?}",
                    result.orphan_hosters.len(),
                    result.orphan_hosters
                ));
            }

            if !result.unreachable_hosters.is_empty() {
                issues.push(format!(
                    "ISSUE #2720: {} unreachable hosters found: {:?}",
                    result.unreachable_hosters.len(),
                    result.unreachable_hosters
                ));
            }

            if !result.proximity_violations.is_empty() {
                issues.push(format!(
                    "ISSUE #2721: {} proximity violations found",
                    result.proximity_violations.len()
                ));
            }

            panic!(
                "Subscription topology has {} issues:\n{}",
                result.issue_count,
                issues.join("\n")
            );
        }
    }
}

/// Result of a convergence check.
#[derive(Debug, Clone)]
pub struct ConvergenceResult {
    /// Contracts where all replicas have the same state hash.
    pub converged: Vec<ConvergedContract>,
    /// Contracts where replicas have different state hashes.
    pub diverged: Vec<DivergedContract>,
}

impl ConvergenceResult {
    /// Returns the total number of contracts checked.
    pub fn total_contracts(&self) -> usize {
        self.converged.len() + self.diverged.len()
    }

    /// Returns the convergence rate as a ratio (0.0 to 1.0).
    pub fn rate(&self) -> f64 {
        if self.total_contracts() == 0 {
            return 1.0;
        }
        self.converged.len() as f64 / self.total_contracts() as f64
    }

    /// Returns true if all replicated contracts have converged.
    pub fn is_converged(&self) -> bool {
        self.diverged.is_empty()
    }
}

/// A contract that has converged (all replicas have the same state).
#[derive(Debug, Clone)]
pub struct ConvergedContract {
    /// The contract key
    pub contract_key: String,
    /// The state hash that all replicas have
    pub state_hash: String,
    /// Number of replicas that have this state
    pub replica_count: usize,
}

/// A contract that has diverged (replicas have different states).
#[derive(Debug, Clone)]
pub struct DivergedContract {
    /// The contract key
    pub contract_key: String,
    /// Map of peer address to their state hash
    pub peer_states: Vec<(SocketAddr, String)>,
}

impl DivergedContract {
    /// Returns the number of unique states across replicas.
    pub fn unique_state_count(&self) -> usize {
        let unique: HashSet<&String> = self.peer_states.iter().map(|(_, h)| h).collect();
        unique.len()
    }
}

// =============================================================================
// Gap 4: Contract Distribution Types
// =============================================================================

/// Information about how a contract is distributed across the network.
#[derive(Debug, Clone)]
pub struct ContractDistribution {
    /// The contract key
    pub contract_key: String,
    /// Number of replicas
    pub replica_count: usize,
    /// Peers that have this contract
    pub peers: Vec<SocketAddr>,
}

// =============================================================================
// Gap T4: Operation Tracking Types
// =============================================================================

/// Summary of operation completion status across the network.
#[derive(Debug, Clone, Default)]
pub struct OperationSummary {
    /// Put operation statistics
    pub put: PutOperationStats,
    /// Get operation statistics
    pub get: OperationStats,
    /// Subscribe operation statistics
    pub subscribe: OperationStats,
    /// Update operation statistics
    pub update: UpdateOperationStats,
    /// Total number of timed-out operations
    pub timeouts: usize,
}

impl OperationSummary {
    /// Returns total number of operations requested.
    pub fn total_requested(&self) -> usize {
        self.put.requested + self.get.requested + self.subscribe.requested + self.update.requested
    }

    /// Returns total number of operations completed (succeeded + failed).
    pub fn total_completed(&self) -> usize {
        self.put.completed()
            + self.get.completed()
            + self.subscribe.completed()
            + self.update.completed()
    }

    /// Returns total number of successful operations.
    pub fn total_succeeded(&self) -> usize {
        self.put.succeeded + self.get.succeeded + self.subscribe.succeeded + self.update.succeeded
    }

    /// Returns total number of failed operations.
    pub fn total_failed(&self) -> usize {
        self.put.failed + self.get.failed + self.subscribe.failed + self.update.failed
    }

    /// Returns overall success rate (0.0 to 1.0).
    /// Includes timeouts as failed operations.
    pub fn overall_success_rate(&self) -> f64 {
        let completed = self.total_completed() + self.timeouts;
        if completed == 0 {
            return 1.0; // No operations completed yet
        }
        self.total_succeeded() as f64 / completed as f64
    }

    /// Returns true if all requested operations have completed.
    pub fn all_completed(&self) -> bool {
        self.total_completed() >= self.total_requested()
    }
}

/// Statistics for a basic operation type (Get, Subscribe).
#[derive(Debug, Clone, Default)]
pub struct OperationStats {
    /// Number of operations requested
    pub requested: usize,
    /// Number of operations that succeeded
    pub succeeded: usize,
    /// Number of operations that failed
    pub failed: usize,
}

impl OperationStats {
    /// Returns total completed operations (succeeded + failed).
    pub fn completed(&self) -> usize {
        self.succeeded + self.failed
    }

    /// Returns success rate (0.0 to 1.0).
    pub fn success_rate(&self) -> f64 {
        let completed = self.completed();
        if completed == 0 {
            return 1.0;
        }
        self.succeeded as f64 / completed as f64
    }
}

/// Statistics for Put operations (includes broadcast tracking).
#[derive(Debug, Clone, Default)]
pub struct PutOperationStats {
    /// Number of Put operations requested
    pub requested: usize,
    /// Number of Put operations that succeeded
    pub succeeded: usize,
    /// Number of Put operations that failed
    pub failed: usize,
    /// Number of broadcasts emitted
    pub broadcasts_emitted: usize,
    /// Number of broadcasts received by peers
    pub broadcasts_received: usize,
}

impl PutOperationStats {
    /// Returns total completed operations (succeeded + failed).
    pub fn completed(&self) -> usize {
        self.succeeded + self.failed
    }

    /// Returns success rate (0.0 to 1.0).
    pub fn success_rate(&self) -> f64 {
        let completed = self.completed();
        if completed == 0 {
            return 1.0;
        }
        self.succeeded as f64 / completed as f64
    }

    /// Returns broadcast propagation rate (received / emitted).
    pub fn broadcast_propagation_rate(&self) -> f64 {
        if self.broadcasts_emitted == 0 {
            return 1.0;
        }
        self.broadcasts_received as f64 / self.broadcasts_emitted as f64
    }
}

/// Statistics for Update operations (includes broadcast tracking).
#[derive(Debug, Clone, Default)]
pub struct UpdateOperationStats {
    /// Number of Update operations requested
    pub requested: usize,
    /// Number of Update operations that succeeded
    pub succeeded: usize,
    /// Number of Update operations that failed
    pub failed: usize,
    /// Number of update broadcasts emitted
    pub broadcasts_emitted: usize,
    /// Number of update broadcasts received by subscribers
    pub broadcasts_received: usize,
}

impl UpdateOperationStats {
    /// Returns total completed operations (succeeded + failed).
    pub fn completed(&self) -> usize {
        self.succeeded + self.failed
    }

    /// Returns success rate (0.0 to 1.0).
    pub fn success_rate(&self) -> f64 {
        let completed = self.completed();
        if completed == 0 {
            return 1.0;
        }
        self.succeeded as f64 / completed as f64
    }
}

#[cfg(any(debug_assertions, test))]
impl std::fmt::Debug for SimNetwork {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SimNetwork")
            .field("name", &self.name)
            .field("labels", &self.labels)
            .field("number_of_gateways", &self.number_of_gateways)
            .field("number_of_nodes", &self.number_of_nodes)
            .field("ring_max_htl", &self.ring_max_htl)
            .field("rnd_if_htl_above", &self.rnd_if_htl_above)
            .field("max_connections", &self.max_connections)
            .field("min_connections", &self.min_connections)
            .field("init_backoff", &self.start_backoff)
            .finish()
    }
}

impl Drop for SimNetwork {
    fn drop(&mut self) {
        use crate::node::network_bridge::set_fault_injector;
        use crate::ring::topology_registry::{
            clear_current_network_name, clear_renewal_metrics, clear_summarize_metrics,
            clear_topology_snapshots, clear_zombie_sweep_observations,
        };
        use crate::transport::in_memory_socket::{
            clear_network_address_mappings, remove_network_socket_registry,
            set_packet_delivery_callback, set_queue_packet_callback,
        };

        // Report what the network's faults actually did, so a simulation's log
        // shows whether its injected crashes, partitions and loss applied.
        if let Some(injector) = crate::node::network_bridge::get_fault_injector(&self.name) {
            // A panic elsewhere may have poisoned the lock; this only reads
            // counters, and a second panic during unwinding would abort the
            // process and lose the first panic's message.
            let stats = injector
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .stats
                .clone();
            // The counters belong to the live injector only: every install
            // (`with_fault_injection`, `clear_fault_injection`) or outside
            // replacement starts them at zero, so a zero here can mean the
            // fault was cleared, not that it was inert.
            let counters_since = if !std::ptr::eq(
                std::sync::Arc::as_ptr(&injector),
                self.installed_fault_injector.as_ptr(),
            ) {
                "an injector replaced outside SimNetwork (set_fault_injector)"
            } else if self.fault_injector_installs > 1 {
                "the last injector install (with_fault_injection or clear_fault_injection), \
                 which reset them"
            } else {
                "network creation"
            };
            tracing::info!(
                network = %self.name,
                counters_since,
                injector_installs = self.fault_injector_installs,
                datagrams_seen = stats.messages_sent,
                dropped_crash = stats.messages_dropped_crash,
                dropped_partition = stats.messages_dropped_partition,
                dropped_loss = stats.messages_dropped_loss,
                dropped_quic_datagram = stats.messages_dropped_quic_datagram,
                dropped_node_loss = stats.messages_dropped_node_loss,
                delayed_by_latency = stats.messages_queued,
                mean_latency_ms = stats.average_latency().as_millis(),
                "Simulation fault injection totals"
            );
        }

        // Per-network cleanup (safe for parallel tests)
        set_fault_injector(&self.name, None);
        unregister_network_time_source(&self.name);
        clear_topology_snapshots(&self.name);
        clear_renewal_metrics(&self.name);
        clear_summarize_metrics(&self.name);
        clear_zombie_sweep_observations(&self.name);
        remove_network_socket_registry(&self.name);
        clear_network_address_mappings(&self.name);
        #[cfg(any(test, feature = "testing"))]
        crate::transport::in_memory_socket::clear_network_nat(&self.name);
        #[cfg(any(test, feature = "testing"))]
        crate::transport::in_memory_socket::clear_network_address_families(&self.name);

        // Remove only THIS network's callbacks. Clearing a process-global slot
        // here turned off crash enforcement for every other simulation still
        // running in the same process (#5673).
        set_packet_delivery_callback(&self.name, None);
        set_queue_packet_callback(&self.name, None);
        #[cfg(any(test, feature = "testing"))]
        crate::transport::in_memory_socket::clear_quic_endpoint_clocks(&self.name);

        // Thread-local cleanup
        clear_current_network_name();

        if self.clean_up_tmp_dirs {
            clean_up_tmp_dirs(self.labels.iter().map(|(l, _)| l));
        }
    }
}

/// Wait for a spawned node task to publish its `ConnectionManager` (or any
/// other value) to the shared slot, then take it.
///
/// Returns `None` only if the spawned task fails to publish within
/// `MAX_PUBLISH_POLLS` yield passes, which in practice means it either
/// panicked before reaching its publish point or is wedged in a loop before
/// its first `.await`. The caller (`SimNetwork::start_*`) treats that as a
/// hard failure and panics with the node label, because downstream sim
/// helpers like `sim.connection_count(label)` would otherwise silently
/// return `None` for that node and confuse every assertion that depends on
/// the full node set.
///
/// ## Rationale
///
/// The previous implementation slept for `start_backoff` (50ms in the
/// nightly fault-recovery test) and then called `take()` once. On a busy
/// runner the spawned node task had not yet been polled far enough to reach
/// the `shared_cm` write at the top of `run_node_with_shared_storage`, so
/// `take()` returned `None` and the CM was silently dropped. That was the
/// deterministic "46/50 connection managers" failure in
/// `test_nightly_fault_recovery_speed`.
///
/// ## Mechanism
///
/// 1. Honor the configured `start_backoff` first so staggered-startup timing
///    is preserved for tests that depend on it.
/// 2. Try `take()` once — this covers the fast path where the node task was
///    already polled during the backoff sleep.
/// 3. If the slot is still empty, yield to the scheduler via
///    `tokio::task::yield_now()` and re-check, bounded by an iteration
///    budget. The publish happens synchronously before any `.await` in
///    `run_node_with_shared_storage`, so once the spawned task is polled
///    once past the entry point the slot is populated; we only need enough
///    yields to give the scheduler a chance to choose it. The bound is an
///    iteration count rather than a wall-clock deadline so the helper
///    behaves identically under real and paused tokio runtimes (the direct
///    simulation runner uses `tokio::time::start_paused(true)`, which makes
///    any `tokio::time::Instant`-based deadline auto-advance virtual time
///    while real scheduling has not progressed). It also keeps us out of
///    the DST rule that bans `std::time::Instant::now()` in `crates/core/`.
///
/// Generic over the slot payload so unit tests can drive the helper without
/// constructing a full `ConnectionManager`.
async fn capture_shared_slot<T>(
    slot: &Arc<parking_lot::Mutex<Option<T>>>,
    start_backoff: Duration,
    label: &NodeLabel,
) -> Option<T> {
    tokio::time::sleep(start_backoff).await;

    if let Some(value) = slot.lock().take() {
        return Some(value);
    }

    // Publication race: the spawned task hasn't been polled to its publish
    // point yet. Yield-and-recheck with a generous but bounded budget.
    //
    // On a current_thread runtime each `yield_now().await` hands control to
    // the scheduler, which then polls any other ready task (including our
    // target spawned task) before polling us again. A single yield is
    // usually enough, but a busy sim with hundreds of spawned tasks queued
    // ahead of ours may need many more. 1024 is comfortably above every
    // observed case and still returns in microseconds on the panic path.
    const MAX_PUBLISH_POLLS: usize = 1024;
    for _ in 0..MAX_PUBLISH_POLLS {
        tokio::task::yield_now().await;
        if let Some(value) = slot.lock().take() {
            return Some(value);
        }
    }

    tracing::warn!(
        %label,
        max_polls = MAX_PUBLISH_POLLS,
        "SimNetwork: node did not publish its shared slot within the \
         yield-poll budget — the spawned `run_node` task likely panicked \
         before reaching its publish point, or is wedged before its first \
         `.await`."
    );
    None
}

#[cfg(test)]
mod capture_shared_slot_tests {
    use super::{NodeLabel, capture_shared_slot};
    use std::{sync::Arc, time::Duration};

    fn label() -> NodeLabel {
        NodeLabel::gateway("test", 0)
    }

    /// Fast path: the spawned task already published its value during the
    /// initial `start_backoff` sleep (the old code's `take()` would have seen
    /// it too). `capture_shared_slot` must return the published value
    /// unchanged.
    #[tokio::test(flavor = "current_thread")]
    async fn fast_path_returns_published_value() {
        let slot = Arc::new(parking_lot::Mutex::new(Some(42u32)));
        let result = capture_shared_slot(&slot, Duration::from_millis(1), &label()).await;
        assert_eq!(result, Some(42));
        assert!(slot.lock().is_none(), "slot must be drained by take()");
    }

    /// The pre-fix race: the spawned task publishes *after* the initial
    /// `start_backoff` sleep, during the yield-poll phase. The old code's
    /// single `take()` would miss this and return `None`. The new helper's
    /// yield loop must observe the publication and return `Some`.
    #[tokio::test(flavor = "current_thread")]
    async fn publication_race_resolves_via_yield_loop() {
        let slot = Arc::new(parking_lot::Mutex::new(None::<u32>));
        let publisher_slot = Arc::clone(&slot);

        // Publish after several yield_now() passes — simulates a spawned
        // node task that hadn't been polled to its publish point yet when
        // `capture_shared_slot` entered the yield loop.
        tokio::spawn(async move {
            for _ in 0..3 {
                tokio::task::yield_now().await;
            }
            *publisher_slot.lock() = Some(7);
        });

        let result = capture_shared_slot(&slot, Duration::from_millis(1), &label()).await;
        assert_eq!(result, Some(7));
    }

    /// Timeout path: nothing ever publishes. `capture_shared_slot` must
    /// exhaust its yield-poll budget and return `None` so the caller can
    /// panic loudly with the node label. With the iteration-bounded loop
    /// this completes in microseconds (no wall-clock wait), so unlike the
    /// earlier draft that used a 5-second `std::time::Instant` deadline
    /// the test runs on every `cargo test` pass without `#[ignore]`.
    #[tokio::test(flavor = "current_thread")]
    async fn timeout_returns_none_when_never_published() {
        let slot: Arc<parking_lot::Mutex<Option<u32>>> = Arc::new(parking_lot::Mutex::new(None));
        let result = capture_shared_slot(&slot, Duration::from_millis(1), &label()).await;
        assert_eq!(result, None);
    }
}

fn clean_up_tmp_dirs<'a>(labels: impl Iterator<Item = &'a NodeLabel>) {
    for label in labels {
        let p = std::env::temp_dir().join(format!(
            "freenet-executor-{sim}-{label}",
            sim = "sim",
            label = label
        ));
        // Best-effort cleanup of temp dirs; failure is not critical
        let _removed = std::fs::remove_dir_all(p);
    }
}

/// Check convergence from event logs.
///
/// This function can be used after `run_simulation` completes to check
/// if all contracts have converged to the same state across replicas.
///
/// # Arguments
/// * `logs` - Event logs obtained via `sim.event_logs_handle()` before calling `run_simulation`
///
/// # Example
/// ```ignore
/// let logs_handle = sim.event_logs_handle();
/// let result = sim.run_simulation::<...>(...);
/// let convergence = check_convergence_from_logs(&logs_handle).await;
/// ```
pub async fn check_convergence_from_logs(
    logs: &Arc<tokio::sync::Mutex<Vec<crate::tracing::NetLogMessage>>>,
) -> ConvergenceResult {
    let logs = logs.lock().await;

    // Group (contract_key -> peer_addr -> latest_state_hash)
    // Use BTreeMap for deterministic iteration order
    let mut contract_states: BTreeMap<String, BTreeMap<SocketAddr, String>> = BTreeMap::new();

    // Iterate in insertion order - the last event for each (contract, peer) pair
    // is the actual current state.
    for log in logs.iter() {
        let contract_key = log.kind.contract_key().map(|k| format!("{:?}", k));
        let state_hash = log.kind.stored_state_hash().map(String::from);

        if let (Some(contract_key), Some(state_hash)) = (contract_key, state_hash) {
            contract_states
                .entry(contract_key)
                .or_default()
                .insert(log.peer_id.socket_addr(), state_hash);
        }
    }

    let mut converged = Vec::new();
    let mut diverged = Vec::new();

    for (contract_key, peer_states) in contract_states {
        if peer_states.len() < 2 {
            continue;
        }

        let unique_states: HashSet<&String> = peer_states.values().collect();

        if unique_states.len() == 1 {
            let state = unique_states.into_iter().next().unwrap().clone();
            converged.push(ConvergedContract {
                contract_key,
                state_hash: state,
                replica_count: peer_states.len(),
            });
        } else {
            diverged.push(DivergedContract {
                contract_key,
                peer_states: peer_states.into_iter().collect(),
            });
        }
    }

    ConvergenceResult {
        converged,
        diverged,
    }
}

/// Every node's state store from a `SimNetwork::run_simulation` run, keyed
/// by the node's address (the same address its event-log entries carry).
///
/// Exists because the log alone cannot say what a node holds at the end. A
/// node that originates a client PUT or UPDATE commits the new state locally
/// and fans it out, but logs no stored-state hash for its own commit (its
/// `PutSuccess` carries none, and a client-local UPDATE emits no
/// `UpdateSuccess`). Its last logged hash is the one BEFORE its own write,
/// while every peer that applied the fan-out logs the new one. When that write
/// is the last one to a contract in the run, [`check_convergence_from_logs`]
/// reports a divergence that does not exist (#5172).
#[derive(Clone, Default)]
pub struct FinalStateHandle(
    Arc<std::sync::Mutex<BTreeMap<SocketAddr, crate::wasm_runtime::MockStateStorage>>>,
);

/// What a node's registered store says about one contract.
#[derive(Debug, Clone, PartialEq, Eq)]
enum StoredCopy {
    /// No store is registered for this address.
    Unregistered,
    /// The store is registered but holds no copy of the contract.
    Absent,
    /// The store holds the contract; `state_hash_full` of its state.
    Hash(String),
}

impl FinalStateHandle {
    /// Register a node's store under the address its event-log entries carry.
    /// Callers index `node_addresses` directly, so a node with no address
    /// panics instead of being silently left out of the state-based check.
    #[cfg(any(test, feature = "testing", feature = "simulation_tests"))]
    fn register(&self, addr: &SocketAddr, storage: &crate::wasm_runtime::MockStateStorage) {
        self.0
            .lock()
            .expect("final-state map poisoned")
            .insert(*addr, storage.clone());
    }

    /// `state_hash_full` of the copy of `key` the node at `addr` holds at the
    /// end of the run, if it holds one.
    pub fn state_hash(&self, addr: &SocketAddr, key: &ContractKey) -> Option<String> {
        match self.stored_copy(addr, key) {
            StoredCopy::Hash(hash) => Some(hash),
            StoredCopy::Unregistered | StoredCopy::Absent => None,
        }
    }

    fn stored_copy(&self, addr: &SocketAddr, key: &ContractKey) -> StoredCopy {
        let map = self.0.lock().expect("final-state map poisoned");
        match map.get(addr) {
            None => StoredCopy::Unregistered,
            Some(storage) => match storage.get_stored_state(key) {
                None => StoredCopy::Absent,
                Some(state) => StoredCopy::Hash(crate::tracing::state_hash_full(&state)),
            },
        }
    }
}

/// [`check_convergence_from_logs`], but each peer's state is read from its
/// store at the end of the run instead of from its last logged hash.
///
/// The candidate peer set is the old one: a peer is considered for a contract
/// iff it logged a stored-state hash for it, so this cannot pull in copies the
/// old check never compared. For each candidate:
///
/// - store registered and holding the contract: compared by the
///   `state_hash_full` of the state it holds;
/// - store registered but WITHOUT the contract (evicted, or never stored):
///   EXCLUDED from the comparison. Its last logged hash cannot stand in, because
///   logged hashes are not all in the `state_hash_full` format (an
///   `InterestSync` `StateConfirmed` logs the hex of a summary), so it would
///   always read as diverged next to re-hashed stores. Holding no copy is not a
///   divergence; a contract left with fewer than two compared peers is skipped,
///   as in the log-only check;
/// - no store registered for the address: keeps its last logged hash, the
///   log-only behaviour.
pub async fn check_convergence_from_logs_and_state(
    logs: &Arc<tokio::sync::Mutex<Vec<crate::tracing::NetLogMessage>>>,
    final_states: &FinalStateHandle,
) -> ConvergenceResult {
    let logs = logs.lock().await;

    // contract -> (key, peer -> hash). BTreeMap for deterministic order.
    let mut contract_states: BTreeMap<String, (ContractKey, BTreeMap<SocketAddr, String>)> =
        BTreeMap::new();
    for log in logs.iter() {
        if let (Some(key), Some(hash)) = (log.kind.contract_key(), log.kind.stored_state_hash()) {
            contract_states
                .entry(format!("{key:?}"))
                .or_insert_with(|| (key, BTreeMap::new()))
                .1
                .insert(log.peer_id.socket_addr(), hash.to_string());
        }
    }
    drop(logs);

    let mut converged = Vec::new();
    let mut diverged = Vec::new();
    for (contract_key, (key, logged)) in contract_states {
        let mut peer_states: BTreeMap<SocketAddr, String> = BTreeMap::new();
        for (addr, logged_hash) in logged {
            match final_states.stored_copy(&addr, &key) {
                StoredCopy::Unregistered => {
                    peer_states.insert(addr, logged_hash);
                }
                StoredCopy::Absent => {}
                StoredCopy::Hash(actual) => {
                    peer_states.insert(addr, actual);
                }
            }
        }
        if peer_states.len() < 2 {
            continue;
        }
        let unique_states: HashSet<&String> = peer_states.values().collect();
        if unique_states.len() == 1 {
            let state = unique_states.into_iter().next().unwrap().clone();
            converged.push(ConvergedContract {
                contract_key,
                state_hash: state,
                replica_count: peer_states.len(),
            });
        } else {
            diverged.push(DivergedContract {
                contract_key,
                peer_states: peer_states.into_iter().collect(),
            });
        }
    }

    ConvergenceResult {
        converged,
        diverged,
    }
}

use crate::contract::OperationMode;

#[cfg(test)]
mod tests {
    use super::*;

    /// `LinkWait::assert_formed` passes when every link formed and, when any
    /// did not, panics naming each missing link and the time waited.
    #[test]
    fn link_wait_assert_formed_names_every_missing_link() {
        LinkWait {
            waited: Duration::from_secs(3),
            missing: Vec::new(),
        }
        .assert_formed();

        let a = NodeLabel::node("lw", 1);
        let b = NodeLabel::node("lw", 2);
        let gw = NodeLabel::gateway("lw", 0);
        let wait = LinkWait {
            waited: Duration::from_secs(7),
            missing: vec![(a.clone(), b.clone()), (gw.clone(), a.clone())],
        };
        let panic = std::panic::catch_unwind(|| wait.assert_formed())
            .expect_err("missing links must panic");
        let message = panic.downcast_ref::<String>().cloned().unwrap_or_default();
        for expected in [format!("{a} <-> {b}"), format!("{gw} <-> {a}"), "7s".into()] {
            assert!(
                message.contains(&expected),
                "the panic names {expected}: {message}"
            );
        }
    }

    /// A label's role is the segment before its id, whatever the network is
    /// called: a network name containing "-gateway-" or "-node-" makes no
    /// node a gateway, or the reverse.
    #[test]
    fn node_label_role_ignores_the_network_name() {
        for network in [
            "sim",
            "native-gateway-join-off",
            "a-node-b",
            "x-gateway-1-node-2",
        ] {
            let gateway = NodeLabel::gateway(network, 3);
            let node = NodeLabel::node(network, 4);
            assert!(gateway.is_gateway() && !gateway.is_node(), "{gateway}");
            assert!(node.is_node() && !node.is_gateway(), "{node}");
            assert_eq!((gateway.number(), node.number()), (3, 4));
        }
        let (gateway, node) = (NodeLabel::from("gateway-0"), NodeLabel::from("node-7"));
        assert!(gateway.is_gateway() && !gateway.is_node());
        assert!(node.is_node() && !node.is_gateway());
    }

    /// The helper moves VirtualTime with turmoil's clock: after a run whose client
    /// sleeps 5 s, VirtualTime reads 5 s, within a tick or two.
    #[test]
    fn run_turmoil_on_virtual_time_moves_the_clock_with_the_run() {
        use crate::simulation::TimeSource;
        let time = VirtualTime::new();
        let mut sim = turmoil::Builder::new()
            .simulation_duration(Duration::from_secs(60))
            .build();
        sim.client("sleeper", async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok(())
        });
        run_turmoil_on_virtual_time(&mut sim, &time).expect("the run succeeds");
        let now = Duration::from_nanos(time.now_nanos());
        assert!(
            now >= Duration::from_secs(5)
                && now <= Duration::from_secs(5) + Duration::from_millis(10),
            "VirtualTime followed the run: {now:?}"
        );
    }

    /// Every turmoil runner goes through `run_turmoil_on_virtual_time`, checked in
    /// each runner's own body. A runner that stepped turmoil any other way
    /// (`sim.run()`, `turmoil::Sim::run(&mut sim)`) would leave the network's
    /// VirtualTime at 0, and no QUIC timer or time-based fault rule would fire in
    /// its runs.
    #[test]
    fn turmoil_runners_move_virtual_time() {
        /// The body of the function whose definition starts with `signature`, by
        /// brace matching from its first `{`, with comments stripped. The
        /// signature must occur once, so the scan cannot land on another one.
        fn fn_body(src: &str, signature: &str) -> String {
            assert_eq!(
                src.matches(signature).count(),
                1,
                "`{signature}` must occur exactly once in the scraped source"
            );
            let start = src.find(signature).expect("counted above");
            let open = start + src[start..].find('{').expect("the function has a body");
            let mut depth = 0usize;
            for (i, byte) in src.bytes().enumerate().skip(open) {
                match byte {
                    b'{' => depth += 1,
                    b'}' => {
                        depth -= 1;
                        if depth == 0 {
                            return crate::contract::source_pin_util::strip_comments(
                                &src[open + 1..i],
                            );
                        }
                    }
                    _ => {}
                }
            }
            panic!("unbalanced braces in `{signature}`");
        }
        // The code before the first test module, so this test's own literals
        // are not scanned.
        let production = |src: &'static str| {
            src.split("\n#[cfg(test)]\nmod ")
                .next()
                .expect("split yields at least one part")
        };
        let runners = production(include_str!("testing_impl.rs"));
        let standalone = production(include_str!("testing_impl/turmoil_runner.rs"));
        for (source, signature) in [
            (runners, "    pub fn run_simulation<R, F, Fut>("),
            (runners, "    pub fn run_controlled_simulation("),
            (runners, "    pub fn run_fdev_test<R>("),
            (
                standalone,
                "pub fn run_turmoil_simulation<R>(config: TurmoilConfig)",
            ),
        ] {
            let body = fn_body(source, signature);
            assert_eq!(
                body.matches("run_turmoil_on_virtual_time(&mut sim").count(),
                1,
                "`{signature}` steps turmoil through the helper, once"
            );
            assert!(
                !body.contains(".run()") && !body.contains("Sim::run("),
                "`{signature}` steps turmoil some other way"
            );
        }
    }

    #[test]
    fn next_free_sim_port_skips_taken_ports_and_wraps() {
        let derived = |seed: u64| SIM_PORT_BASE + (seed % SIM_PORT_RANGE as u64) as u16;
        assert_eq!(next_free_sim_port(7, &HashSet::new()), derived(7));
        let taken: HashSet<u16> = [derived(7), derived(7) + 1].into_iter().collect();
        assert_eq!(next_free_sim_port(7, &taken), derived(7) + 2);
        // The last port of the band wraps to the first.
        let last = u64::from(SIM_PORT_RANGE - 1);
        let taken: HashSet<u16> = [SIM_PORT_BASE + SIM_PORT_RANGE - 1].into_iter().collect();
        assert_eq!(next_free_sim_port(last, &taken), SIM_PORT_BASE);
    }

    /// Every runner whose callers read [`FinalStateHandle`] must register every
    /// node's store with it. `check_convergence_from_logs_and_state` keeps a
    /// peer's last LOGGED hash when its store is not registered, so a runner
    /// that skips registration silently turns the state-based check back into
    /// the log-only one, which reports the originator of a run's last write as
    /// diverged (#5172). `run_controlled_simulation` and
    /// `run_simulation_direct` both skipped it.
    fn assert_every_node_registered(
        runner: &str,
        finals: &FinalStateHandle,
        addrs: &HashMap<NodeLabel, SocketAddr>,
    ) {
        let expected: std::collections::BTreeSet<SocketAddr> = addrs.values().copied().collect();
        assert_eq!(expected.len(), 3, "test setup: one gateway and two nodes");
        let registered: std::collections::BTreeSet<SocketAddr> = finals
            .0
            .lock()
            .expect("final-state map poisoned")
            .keys()
            .copied()
            .collect();
        assert_eq!(
            registered, expected,
            "{runner}: a node's store is missing from FinalStateHandle"
        );
    }

    fn small_sim(name: &str, seed: u64) -> SimNetwork {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(SimNetwork::new(name, 1, 2, 7, 3, 10, 2, seed))
    }

    /// The registry is keyed on `node_addresses`, while each log entry carries
    /// the node's own `socket_addr()`. If the two ever differ, every lookup
    /// misses and the state-based check silently degrades to the log-only one
    /// while the key-set check above stays green. So in a real run, every
    /// logged `(peer, contract)` must resolve to a stored copy. This also
    /// catches a registered store the node never writes to.
    async fn assert_logged_pairs_resolve(
        runner: &str,
        logs: &Arc<tokio::sync::Mutex<Vec<crate::tracing::NetLogMessage>>>,
        finals: &FinalStateHandle,
    ) {
        let pairs: BTreeMap<(SocketAddr, String), ContractKey> = logs
            .lock()
            .await
            .iter()
            .filter(|log| log.kind.stored_state_hash().is_some())
            .filter_map(|log| {
                let key = log.kind.contract_key()?;
                Some(((log.peer_id.socket_addr(), format!("{key:?}")), key))
            })
            .collect();
        let peers: std::collections::BTreeSet<SocketAddr> =
            pairs.keys().map(|(addr, _)| *addr).collect();
        assert!(
            peers.len() >= 2,
            "{runner}: test setup: at least two peers must log a stored state, got {peers:?}"
        );
        for ((addr, _), key) in &pairs {
            assert!(
                matches!(finals.stored_copy(addr, key), StoredCopy::Hash(_)),
                "{runner}: logged peer {addr} has no stored copy of {key} in FinalStateHandle \
                 ({:?})",
                finals.stored_copy(addr, key)
            );
        }
    }

    /// `with_connection_count_probes` records each probe in time order
    /// (whatever order they were given in), leaves out a node that has not
    /// started yet, and records nothing after the operations client is done
    /// (nodes shut down then) without holding the run open.
    #[test]
    fn connection_count_probes_record_in_order_and_skip_unstarted_nodes() {
        const SEED: u64 = 0xF15A_7E00_0002;
        const NAME: &str = "connection-count-probes";
        let gateway = NodeLabel::gateway(NAME, 0);
        let late = NodeLabel::node(NAME, 2);
        let mut sim = small_sim(NAME, SEED);
        sim.with_node_start_delay(late.clone(), Duration::from_secs(20));
        // Unsorted on purpose. With no operations the client finishes at
        // about 43 s (3 s warmup, 40 s post-operations wait), so the 55 s
        // probe must be dropped.
        sim.with_connection_count_probes([
            Duration::from_secs(35),
            Duration::from_secs(55),
            Duration::from_secs(10),
            Duration::from_secs(35),
        ]);
        let result = sim.run_controlled_simulation(
            SEED,
            Vec::new(),
            Duration::from_secs(120),
            Duration::from_secs(40),
        );
        assert!(
            result.turmoil_result.is_ok(),
            "run_controlled_simulation failed: {:?}",
            result.turmoil_result.err()
        );
        let probes = &result.connection_count_probes;
        let at: Vec<Duration> = probes.iter().map(|p| p.at).collect();
        assert_eq!(
            at,
            [Duration::from_secs(10), Duration::from_secs(35)],
            "probes during the run must fire once each, in time order, and none after it"
        );
        assert!(
            !probes[0].counts.contains_key(&late),
            "a node delayed to 20 s must be absent at 10 s: {:?}",
            probes[0].counts
        );
        assert!(
            probes[0].counts.contains_key(&gateway),
            "a started node must be present at 10 s: {:?}",
            probes[0].counts
        );
        assert!(
            probes[1].counts.get(&late).is_some_and(|&n| n >= 1),
            "the delayed node must have joined by 35 s: {:?}",
            probes[1].counts
        );
        for label in [&gateway, &late] {
            assert!(
                result.node_connection_count(label).is_some_and(|n| n >= 1),
                "{label} must end the run connected: {:?}",
                result.node_connection_count(label)
            );
        }
        assert_eq!(
            result.node_connection_count(&NodeLabel::node(NAME, 99)),
            None,
            "an unknown node has no Ring"
        );
    }

    #[test]
    fn run_controlled_simulation_registers_every_node_store() {
        const SEED: u64 = 0xF15A_7E00_0001;
        const NAME: &str = "final-state-controlled";
        let sim = small_sim(NAME, SEED);
        let finals = sim.final_state_handle();
        let logs = sim.event_logs_handle();
        let addrs = sim.node_addresses.clone();
        let contract = SimOperation::create_test_contract(0x51);
        let contract_id = *contract.key().id();
        let mut operations = vec![ScheduledOperation::new(
            NodeLabel::gateway(NAME, 0),
            SimOperation::Put {
                contract,
                state: vec![1, 2, 3, 4],
                subscribe: true,
            },
        )];
        for i in 1..=2 {
            operations.push(ScheduledOperation::new(
                NodeLabel::node(NAME, i),
                SimOperation::Subscribe { contract_id },
            ));
        }
        let result = sim.run_controlled_simulation(
            SEED,
            operations,
            Duration::from_secs(60),
            Duration::from_secs(30),
        );
        assert!(
            result.turmoil_result.is_ok(),
            "run_controlled_simulation failed: {:?}",
            result.turmoil_result.err()
        );
        assert_every_node_registered("run_controlled_simulation", &finals, &addrs);
        assert!(
            result.connection_count_probes.is_empty(),
            "no probes were asked for, so none may be recorded"
        );
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(assert_logged_pairs_resolve(
            "run_controlled_simulation",
            &logs,
            &finals,
        ));
    }

    #[test]
    fn run_simulation_direct_registers_every_node_store() {
        const SEED: u64 = 0xF15A_7E00_0002;
        let sim = small_sim("final-state-direct", SEED);
        let finals = sim.final_state_handle();
        let addrs = sim.node_addresses.clone();
        let result =
            sim.run_simulation_direct::<rand::rngs::SmallRng>(SEED, 1, 1, Duration::from_secs(1));
        assert!(result.is_ok(), "run_simulation_direct failed: {result:?}");
        assert_every_node_registered("run_simulation_direct", &finals, &addrs);
    }

    /// Which runner a fault-enforcement guard drives.
    #[derive(Clone, Copy, Debug)]
    enum GuardRunner {
        Turmoil,
        Controlled,
        Fdev,
        Direct,
        DirectChurn,
    }

    /// Which fault a guard sets on node 2 of a 1-gateway, 2-node network.
    #[derive(Clone, Copy, Debug)]
    enum GuardFault {
        /// Node 2 crashed through `SimNetwork::crash_node`.
        Crash,
        /// Node 2 partitioned from the gateway and node 1, from time zero.
        Partition,
        /// The same partition, starting at `LATE_PARTITION_START` of virtual
        /// time and healing 30 s later. A runner whose VirtualTime never
        /// reaches the injector stays before the start and drops nothing.
        LatePartition,
        /// `message_loss_rate` 0.2 on every datagram.
        Loss,
        /// `latency_range` 20..40 ms on every datagram.
        Latency,
    }

    /// How a guard sets up its network before the run.
    #[derive(Clone, Copy, Debug)]
    struct GuardSetup {
        runner: GuardRunner,
        fault: GuardFault,
        /// Run the nodes on legacy UDP (`transport-quic = off`) instead of QUIC.
        legacy_udp: bool,
        /// Replace the injector `SimNetwork::new` installed before the fault
        /// is set, so the delivery callback must read the network's CURRENT
        /// injector. `Partition`, `Loss` and `Latency` always replace it
        /// (`with_fault_injection`).
        replace_injector: bool,
    }

    impl GuardSetup {
        fn new(runner: GuardRunner, fault: GuardFault) -> Self {
            Self {
                runner,
                fault,
                legacy_udp: false,
                replace_injector: false,
            }
        }
    }

    /// What a guard run produced.
    struct GuardOutcome {
        /// The fault injector's stats after the run.
        stats: crate::node::network_bridge::NetworkStats,
        /// `Connected` events the gateway logged for a peer other than node 2.
        /// The gateway logs a joiner it accepts before it knows the joiner's
        /// address (`connected` has no address), so an unknown address counts.
        /// Under `Crash` and `Partition` every datagram of node 2 is dropped,
        /// so such a joiner can only be node 1, the node no fault touches.
        gateway_accepted: usize,
        /// Every `Connected` (this, connected) pair logged, by label, for the
        /// failure message.
        connected_pairs: Vec<(String, String)>,
    }

    /// Runs a 1-gateway, 2-node network on `setup.runner` with `setup.fault`
    /// set before the run, and returns the fault injector's stats and the
    /// connections the untouched pair (gateway, node 1) logged.
    ///
    /// The stats come from an `Arc` of the injector taken before the run:
    /// `SimNetwork::drop` removes the injector from the registry, but the
    /// `Arc` keeps it.
    /// When `GuardFault::LatePartition` starts. Node 2 still exchanges
    /// datagrams with the others after this (it joins and keeps its links),
    /// so a runner that moves the injector's VirtualTime past it records
    /// partition drops.
    const LATE_PARTITION_START: Duration = Duration::from_millis(500);

    /// The (this, connected) addresses of every `Connected` event logged so far.
    async fn connected_addrs(
        logs: &Arc<tokio::sync::Mutex<Vec<crate::tracing::NetLogMessage>>>,
    ) -> Vec<(Option<SocketAddr>, Option<SocketAddr>)> {
        use crate::tracing::{EventKind, event_kind::ConnectEvent};
        logs.lock()
            .await
            .iter()
            .filter_map(|log| {
                let EventKind::Connect(ConnectEvent::Connected {
                    this, connected, ..
                }) = &log.kind
                else {
                    return None;
                };
                Some((this.socket_addr(), connected.socket_addr()))
            })
            .collect()
    }

    /// `Connected` events the gateway logged for a peer other than `node2`.
    fn gateway_accepted(
        connected: &[(Option<SocketAddr>, Option<SocketAddr>)],
        gateway: SocketAddr,
        node2: SocketAddr,
    ) -> usize {
        connected
            .iter()
            .filter(|(this, other)| *this == Some(gateway) && *other != Some(node2))
            .count()
    }

    fn run_guard(name: &str, seed: u64, setup: GuardSetup) -> GuardOutcome {
        use crate::simulation::Partition;

        let mut sim = small_sim(name, seed);
        if setup.legacy_udp {
            sim.with_transport_quic("off");
        }
        if setup.replace_injector {
            sim.with_fault_injection(FaultConfig::default());
        }
        if let GuardRunner::DirectChurn = setup.runner {
            // Never fires during the run: the guard is about the pre-set
            // fault, and the churn config only selects the churn code path.
            sim.with_churn(ChurnConfig {
                crash_probability: 0.0,
                warmup_delay: Duration::from_secs(3600),
                ..ChurnConfig::default()
            });
        }
        let gateway = sim.node_addresses[&NodeLabel::gateway(name, 0)];
        let node1 = sim.node_addresses[&NodeLabel::node(name, 1)];
        let node2 = sim.node_addresses[&NodeLabel::node(name, 2)];
        match setup.fault {
            GuardFault::Crash => {
                sim.crash_node(&NodeLabel::node(name, 2));
                assert!(
                    sim.is_node_crashed(&NodeLabel::node(name, 2)),
                    "precondition: the crash is set in the network's current injector"
                );
            }
            GuardFault::Partition => {
                let partition = Partition::new([node2].into(), [gateway, node1].into());
                sim.with_fault_injection(FaultConfig::builder().partition(partition).build());
            }
            GuardFault::LatePartition => {
                let start = u64::try_from(LATE_PARTITION_START.as_nanos()).unwrap();
                let partition = Partition::new([node2].into(), [gateway, node1].into())
                    .with_duration(start, Duration::from_secs(30));
                sim.with_fault_injection(FaultConfig::builder().partition(partition).build());
            }
            GuardFault::Loss => {
                sim.with_fault_injection(FaultConfig::builder().message_loss_rate(0.2).build());
            }
            GuardFault::Latency => {
                sim.with_fault_injection(
                    FaultConfig::builder()
                        .latency_range(Duration::from_millis(20)..Duration::from_millis(40))
                        .build(),
                );
            }
        }
        let injector = crate::node::network_bridge::get_fault_injector(name)
            .expect("SimNetwork::new registers a fault injector");
        let logs = sim.event_logs_handle();
        let runner = setup.runner;
        match runner {
            GuardRunner::Turmoil => {
                let result = sim.run_simulation::<rand::rngs::SmallRng, _, _>(
                    seed,
                    1,
                    3,
                    Duration::from_secs(60),
                    Duration::from_secs(1),
                    || async {
                        tokio::time::sleep(Duration::from_secs(20)).await;
                        Ok(())
                    },
                );
                assert!(result.is_ok(), "{runner:?} failed: {result:?}");
            }
            GuardRunner::Controlled => {
                let result = sim.run_controlled_simulation(
                    seed,
                    Vec::new(),
                    Duration::from_secs(60),
                    Duration::from_secs(20),
                );
                assert!(
                    result.turmoil_result.is_ok(),
                    "{runner:?} failed: {:?}",
                    result.turmoil_result.err()
                );
            }
            GuardRunner::Fdev => {
                let result = sim.run_fdev_test::<rand::rngs::SmallRng>(
                    seed,
                    1,
                    3,
                    Duration::from_secs(60),
                    Duration::from_secs(1),
                );
                assert!(result.is_ok(), "{runner:?} failed: {result:?}");
            }
            GuardRunner::Direct | GuardRunner::DirectChurn => {
                let result = sim.run_simulation_direct::<rand::rngs::SmallRng>(
                    seed,
                    1,
                    1,
                    Duration::from_secs(1),
                );
                assert!(result.is_ok(), "{runner:?} failed: {result:?}");
            }
        }
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let connected = rt.block_on(connected_addrs(&logs));
        let gateway_accepted = gateway_accepted(&connected, gateway, node2);
        let label_of = |addr: Option<SocketAddr>| -> String {
            match addr {
                Some(a) if a == gateway => "gw".into(),
                Some(a) if a == node1 => "n1".into(),
                Some(a) if a == node2 => "n2".into(),
                other => format!("{other:?}"),
            }
        };
        let connected_pairs = connected
            .iter()
            .map(|(a, b)| (label_of(*a), label_of(*b)))
            .collect();
        let stats = injector.lock().unwrap().stats.clone();
        GuardOutcome {
            stats,
            gateway_accepted,
            connected_pairs,
        }
    }

    /// The guard's assertions for `fault`:
    /// - every datagram went through the delivery decision (`messages_sent`
    ///   is counted, so a decision that is skipped reads as zero);
    /// - the fault itself applied: crash and partition drops counted, about
    ///   20% lost for `Loss`, a delay inside 20..40 ms for `Latency`;
    /// - the gateway logged an accepted connection for a peer other than
    ///   node 2. Under `Crash` and `Partition` that peer can only be node 1,
    ///   so the fault cut node 2 off and left the rest of the network working;
    ///   under `LatePartition` node 2 may have joined before the start, so it
    ///   says only that the network formed, as under `Loss` and `Latency`.
    fn assert_fault_enforced(label: &str, fault: GuardFault, outcome: &GuardOutcome) {
        let stats = &outcome.stats;
        assert!(
            stats.messages_sent > 0,
            "{label}: the delivery decision saw no datagram ({stats:?}); the runner does \
             not consult the network's faults (#6496)"
        );
        match fault {
            GuardFault::Crash => assert!(
                stats.messages_dropped_crash > 0,
                "{label}: no datagram to or from the crashed node was dropped ({stats:?}); \
                 the runner does not apply the network's faults (#6496)"
            ),
            GuardFault::Partition | GuardFault::LatePartition => assert!(
                stats.messages_dropped_partition > 0,
                "{label}: no datagram across the partition was dropped ({stats:?}); the \
                 runner does not apply partitions, or its VirtualTime is not the \
                 injector's (#6496)"
            ),
            GuardFault::Loss => {
                assert!(
                    stats.messages_sent >= 200,
                    "{label}: test setup: too few datagrams to judge a loss rate ({stats:?})"
                );
                assert_eq!(
                    stats.total_dropped(),
                    stats.messages_dropped_loss,
                    "{label}: {stats:?}"
                );
                let ratio = stats.loss_ratio();
                assert!(
                    (0.1..=0.3).contains(&ratio),
                    "{label}: expected about 20% of datagrams lost, got {ratio:.3} ({stats:?})"
                );
            }
            GuardFault::Latency => {
                assert!(
                    stats.messages_queued > 0,
                    "{label}: no datagram was delayed ({stats:?}); the runner does not \
                     apply latency (#6496)"
                );
                let mean = stats.average_latency();
                assert!(
                    mean >= Duration::from_millis(20) && mean < Duration::from_millis(40),
                    "{label}: mean applied latency {mean:?} is outside 20..40 ms ({stats:?})"
                );
            }
        }
        assert!(
            outcome.gateway_accepted > 0,
            "{label}: the gateway accepted no joiner other than node 2 ({stats:?}); \
             Connected pairs logged: {:?}",
            outcome.connected_pairs
        );
    }

    fn guard(label: &str, name: &str, seed: u64, setup: GuardSetup) {
        let outcome = run_guard(name, seed, setup);
        assert_fault_enforced(label, setup.fault, &outcome);
    }

    /// #6496: before the fix only `run_controlled_simulation` and the churn
    /// path of `run_simulation_direct` applied crashes and partitions; every
    /// other runner recorded them and delivered every datagram. One guard per
    /// runner and fault, so a runner that stops applying faults fails here.
    #[test]
    fn crash_is_enforced_on_run_simulation() {
        guard(
            "run_simulation (QUIC)",
            "crash-guard-turmoil",
            0x6496_0001,
            GuardSetup::new(GuardRunner::Turmoil, GuardFault::Crash),
        );
    }

    #[test]
    fn crash_is_enforced_on_run_simulation_legacy_udp() {
        guard(
            "run_simulation (legacy UDP)",
            "crash-guard-turmoil-udp",
            0x6496_0002,
            GuardSetup {
                legacy_udp: true,
                ..GuardSetup::new(GuardRunner::Turmoil, GuardFault::Crash)
            },
        );
    }

    #[test]
    fn crash_is_enforced_on_run_simulation_after_injector_replaced() {
        guard(
            "run_simulation, injector replaced",
            "crash-guard-turmoil-replaced",
            0x6496_0003,
            GuardSetup {
                replace_injector: true,
                ..GuardSetup::new(GuardRunner::Turmoil, GuardFault::Crash)
            },
        );
    }

    #[test]
    fn crash_is_enforced_on_run_controlled_simulation() {
        guard(
            "run_controlled_simulation",
            "crash-guard-controlled",
            0x6496_0004,
            GuardSetup::new(GuardRunner::Controlled, GuardFault::Crash),
        );
    }

    #[test]
    fn crash_is_enforced_on_run_fdev_test() {
        guard(
            "run_fdev_test",
            "crash-guard-fdev",
            0x6496_0005,
            GuardSetup::new(GuardRunner::Fdev, GuardFault::Crash),
        );
    }

    #[test]
    fn crash_is_enforced_on_run_simulation_direct() {
        guard(
            "run_simulation_direct (QUIC)",
            "crash-guard-direct",
            0x6496_0006,
            GuardSetup::new(GuardRunner::Direct, GuardFault::Crash),
        );
    }

    #[test]
    fn crash_is_enforced_on_run_simulation_direct_legacy_udp() {
        guard(
            "run_simulation_direct (legacy UDP)",
            "crash-guard-direct-udp",
            0x6496_0007,
            GuardSetup {
                legacy_udp: true,
                ..GuardSetup::new(GuardRunner::Direct, GuardFault::Crash)
            },
        );
    }

    #[test]
    fn crash_is_enforced_on_run_simulation_direct_after_injector_replaced() {
        guard(
            "run_simulation_direct, injector replaced",
            "crash-guard-direct-replaced",
            0x6496_0008,
            GuardSetup {
                replace_injector: true,
                ..GuardSetup::new(GuardRunner::Direct, GuardFault::Crash)
            },
        );
    }

    #[test]
    fn crash_is_enforced_on_run_simulation_direct_with_churn() {
        guard(
            "run_simulation_direct with churn",
            "crash-guard-direct-churn",
            0x6496_0009,
            GuardSetup::new(GuardRunner::DirectChurn, GuardFault::Crash),
        );
    }

    /// A partition set before the run is evaluated on the injector's
    /// VirtualTime, which the turmoil runners move after each step.
    #[test]
    fn partition_is_enforced_on_run_simulation() {
        guard(
            "run_simulation partition",
            "partition-guard-turmoil",
            0x6496_0012,
            GuardSetup::new(GuardRunner::Turmoil, GuardFault::Partition),
        );
    }

    /// The direct runner moves the injector's VirtualTime from tokio's paused
    /// clock.
    #[test]
    fn partition_is_enforced_on_run_simulation_direct() {
        guard(
            "run_simulation_direct partition",
            "partition-guard-direct",
            0x6496_0013,
            GuardSetup::new(GuardRunner::Direct, GuardFault::Partition),
        );
    }

    /// A partition that starts after time zero drops datagrams only once the
    /// injector's VirtualTime reaches its start, so these fail on a runner
    /// that never moves that clock, which a partition from time zero cannot
    /// show (#6496).
    #[test]
    fn late_partition_is_enforced_on_run_simulation() {
        guard(
            "run_simulation late partition",
            "late-partition-guard-turmoil",
            0x6496_0019,
            GuardSetup::new(GuardRunner::Turmoil, GuardFault::LatePartition),
        );
    }

    #[test]
    fn late_partition_is_enforced_on_run_controlled_simulation() {
        guard(
            "run_controlled_simulation late partition",
            "late-partition-guard-controlled",
            0x6496_001A,
            GuardSetup::new(GuardRunner::Controlled, GuardFault::LatePartition),
        );
    }

    #[test]
    fn late_partition_is_enforced_on_run_fdev_test() {
        guard(
            "run_fdev_test late partition",
            "late-partition-guard-fdev",
            0x6496_001B,
            GuardSetup::new(GuardRunner::Fdev, GuardFault::LatePartition),
        );
    }

    #[test]
    fn late_partition_is_enforced_on_run_simulation_direct() {
        guard(
            "run_simulation_direct late partition",
            "late-partition-guard-direct",
            0x6496_001C,
            GuardSetup::new(GuardRunner::Direct, GuardFault::LatePartition),
        );
    }

    /// #6496: `message_loss_rate` set with `with_fault_injection` drops
    /// datagrams on a real run, at about the configured rate.
    #[test]
    fn message_loss_is_applied_on_run_simulation_direct() {
        guard(
            "run_simulation_direct loss",
            "loss-guard-direct",
            0x6496_0010,
            GuardSetup::new(GuardRunner::Direct, GuardFault::Loss),
        );
    }

    #[test]
    fn message_loss_is_applied_on_run_simulation() {
        guard(
            "run_simulation loss",
            "loss-guard-turmoil",
            0x6496_0014,
            GuardSetup::new(GuardRunner::Turmoil, GuardFault::Loss),
        );
    }

    #[test]
    fn message_loss_is_applied_on_run_fdev_test() {
        guard(
            "run_fdev_test loss",
            "loss-guard-fdev",
            0x6496_0015,
            GuardSetup::new(GuardRunner::Fdev, GuardFault::Loss),
        );
    }

    #[test]
    fn latency_is_applied_on_run_simulation() {
        guard(
            "run_simulation latency",
            "latency-guard-turmoil",
            0x6496_0016,
            GuardSetup::new(GuardRunner::Turmoil, GuardFault::Latency),
        );
    }

    #[test]
    fn latency_is_applied_on_run_fdev_test() {
        guard(
            "run_fdev_test latency",
            "latency-guard-fdev",
            0x6496_0017,
            GuardSetup::new(GuardRunner::Fdev, GuardFault::Latency),
        );
    }

    /// The manual start path (`start_with_rand_gen`, used by the smoke tests)
    /// runs the nodes on the caller's runtime and moves VirtualTime with
    /// `advance_time`. A crash set before the start must drop datagrams there
    /// too.
    #[tokio::test(flavor = "current_thread")]
    async fn crash_is_enforced_on_start_with_rand_gen() {
        const NAME: &str = "crash-guard-manual";
        const SEED: u64 = 0x6496_0018;
        let mut sim = SimNetwork::new(NAME, 1, 2, 7, 3, 10, 2, SEED).await;
        sim.with_start_backoff(Duration::from_millis(50));
        // Before the start there is no task to abort, so `crash_node` returns
        // false; the crash is still recorded in the injector.
        sim.crash_node(&NodeLabel::node(NAME, 2));
        assert!(sim.is_node_crashed(&NodeLabel::node(NAME, 2)));
        let injector = crate::node::network_bridge::get_fault_injector(NAME)
            .expect("SimNetwork::new registers a fault injector");
        let gateway = sim.node_addresses[&NodeLabel::gateway(NAME, 0)];
        let node2 = sim.node_addresses[&NodeLabel::node(NAME, 2)];
        let logs = sim.event_logs_handle();
        let _handles = sim
            .start_with_rand_gen::<rand::rngs::SmallRng>(SEED, 1, 3)
            .await;
        // Run until both facts hold: a datagram to or from node 2 was
        // dropped, and the gateway accepted a peer other than node 2 (only
        // node 1 can reach it). Both come from the nodes' startup handshakes
        // (node 2's intro, node 1's join), not from a periodic task, so they
        // follow within a few steps. The loop is bounded by REAL time
        // because those tasks also run on tokio's unpaused clock; 30 s is
        // far above the few hundred milliseconds measured.
        let real_start = std::time::Instant::now();
        let mut accepted = 0;
        while real_start.elapsed() < Duration::from_secs(30) {
            accepted = gateway_accepted(&connected_addrs(&logs).await, gateway, node2);
            if accepted > 0 && injector.lock().unwrap().stats.messages_dropped_crash > 0 {
                break;
            }
            sim.advance_time(Duration::from_millis(100));
            tokio::task::yield_now().await;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let stats = injector.lock().unwrap().stats.clone();
        assert!(
            stats.messages_dropped_crash > 0,
            "start_with_rand_gen: no datagram to or from the crashed node was dropped \
             ({stats:?}) (#6496)"
        );
        assert!(
            accepted > 0,
            "start_with_rand_gen: the gateway accepted no joiner other than node 2 ({stats:?})"
        );
    }

    /// A registered store with no copy of a contract is EXCLUDED from the
    /// comparison. Its last logged hash may be a `StateConfirmed` summary hex,
    /// not a `state_hash_full`, so keeping it would report a divergence next to
    /// re-hashed stores even when nothing differs.
    #[tokio::test]
    async fn convergence_from_state_excludes_registered_peer_without_a_copy() {
        use crate::message::Transaction;
        use crate::tracing::{EventKind, NetLogMessage, event_kind::UpdateEvent};

        let contract = SimOperation::create_test_contract(8);
        let key = contract.key();
        let state = WrappedState::new(vec![4, 4, 4]);
        let hash = crate::tracing::state_hash_full(&state);

        let peer = |port: u16| {
            let addr: SocketAddr = (Ipv6Addr::LOCALHOST, port).into();
            let pkl = PeerKeyLocation::new(TransportKeypair::new().public().clone(), addr);
            (addr, pkl)
        };
        let (a_addr, a) = peer(41_011);
        let (b_addr, b) = peer(41_012);
        let (evicted_addr, evicted) = peer(41_013);
        let applied = |pkl: &PeerKeyLocation, hash: &str| NetLogMessage {
            tx: *Transaction::NULL,
            datetime: chrono::Utc::now(),
            peer_id: crate::node::PeerId::new(pkl.pub_key().clone(), pkl.socket_addr().unwrap()),
            kind: EventKind::Update(UpdateEvent::UpdateSuccess {
                id: *Transaction::NULL,
                requester: pkl.clone(),
                target: pkl.clone(),
                key,
                timestamp: 0,
                state_hash_before: None,
                state_hash_after: Some(hash.to_string()),
                state_size: None,
            }),
        };
        // The evicted peer's last logged value is in another format (a summary
        // hex), as a `StateConfirmed` would log.
        let logs = Arc::new(tokio::sync::Mutex::new(vec![
            applied(&a, &hash),
            applied(&b, &hash),
            applied(&evicted, "0badc0de"),
        ]));

        let a_store = crate::wasm_runtime::MockStateStorage::new();
        let b_store = crate::wasm_runtime::MockStateStorage::new();
        let evicted_store = crate::wasm_runtime::MockStateStorage::new();
        a_store.seed_state(key, state.clone());
        b_store.seed_state(key, state.clone());
        let finals = FinalStateHandle::default();
        finals.register(&a_addr, &a_store);
        finals.register(&b_addr, &b_store);
        finals.register(&evicted_addr, &evicted_store);

        let result = check_convergence_from_logs_and_state(&logs, &finals).await;
        assert_eq!(
            (result.converged.len(), result.diverged.len()),
            (1, 0),
            "a registered peer with no stored copy must not count as diverged"
        );
        assert_eq!(
            result.converged[0].replica_count, 2,
            "only the two peers holding a copy are compared"
        );

        // With only one peer left holding a copy, the contract is skipped,
        // as the log-only check skips a contract logged by one peer.
        b_store.clear();
        let result = check_convergence_from_logs_and_state(&logs, &finals).await;
        assert_eq!((result.converged.len(), result.diverged.len()), (0, 0));

        // A held copy that really differs is still a divergence.
        b_store.seed_state(key, WrappedState::new(vec![5, 5, 5]));
        let result = check_convergence_from_logs_and_state(&logs, &finals).await;
        assert_eq!((result.converged.len(), result.diverged.len()), (0, 1));
    }

    /// #5864: two peers of one network were given the same loopback port, so
    /// the later bind took every packet and the other node never got a ring
    /// connection. The cold-burst scenario's network (3 gateways, 100 nodes,
    /// seed 0x5858_0000_0005) has such a pair. Every peer must get its own
    /// address and be configured to bind it. Peers whose derived port was
    /// free must keep it, so networks without a collision are unchanged; a
    /// peer whose port was taken must move to the next free one.
    #[test]
    fn sim_network_gives_every_peer_a_distinct_address() {
        const SEED: u64 = 0x5858_0000_0005;
        const GATEWAYS: usize = 3;
        const NODES: usize = 100;
        let derived: Vec<u16> = (0..GATEWAYS + NODES)
            .map(|i| next_free_sim_port(derive_peer_seed(SEED, i), &HashSet::new()))
            .collect();
        let distinct_derived: HashSet<u16> = derived.iter().copied().collect();
        assert!(
            distinct_derived.len() < derived.len(),
            "test setup: this seed must derive a duplicate port, or the test proves nothing"
        );

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let sim = rt.block_on(SimNetwork::new(
            "sim-port-collision-5864",
            GATEWAYS,
            NODES,
            7,
            3,
            200,
            25,
            SEED,
        ));

        let mut by_index: Vec<(usize, u16)> = sim
            .node_addresses
            .iter()
            .map(|(label, addr)| (label.number(), addr.port()))
            .collect();
        by_index.sort_unstable();
        assert_eq!(by_index.len(), GATEWAYS + NODES);
        let ports: HashSet<u16> = by_index.iter().map(|(_, port)| *port).collect();
        assert_eq!(
            ports.len(),
            by_index.len(),
            "two peers share a loopback address"
        );
        // Each node is configured to bind the address recorded for it.
        let configured = sim
            .gateways
            .iter()
            .map(|(builder, gw)| (&gw.label, builder.config.network_listener_port))
            .chain(
                sim.nodes
                    .iter()
                    .map(|(builder, label)| (label, builder.config.network_listener_port)),
            );
        let mut checked = 0;
        for (label, port) in configured {
            checked += 1;
            assert_eq!(
                port,
                sim.node_addresses[label].port(),
                "{label} binds another port"
            );
        }
        assert_eq!(checked, GATEWAYS + NODES);
        // A peer moves only if an earlier peer already holds its derived port
        // (a move can push a later peer along), and then to the next free one.
        let mut allocated = HashSet::new();
        let mut moved = 0;
        for (index, port) in by_index {
            let expected = if allocated.contains(&derived[index]) {
                moved += 1;
                next_free_sim_port(derive_peer_seed(SEED, index), &allocated)
            } else {
                derived[index]
            };
            assert_eq!(port, expected, "peer {index} got the wrong port");
            allocated.insert(port);
        }
        assert!(moved > 0, "the colliding peer must have moved");
    }

    /// #5172: the log-only check reads a peer's LAST LOGGED hash, which goes
    /// stale when the peer's own client write commits without logging one.
    /// `check_convergence_from_logs_and_state` must read the peer's store
    /// instead, and must still report a store that really differs.
    #[tokio::test]
    async fn convergence_from_state_reads_the_store_not_the_last_logged_hash() {
        use crate::message::Transaction;
        use crate::tracing::{EventKind, NetLogMessage, event_kind::UpdateEvent};

        let contract = SimOperation::create_test_contract(7);
        let key = contract.key();
        let old_state = WrappedState::new(vec![1, 1, 1]);
        let new_state = WrappedState::new(vec![2, 2, 2]);
        let old_hash = crate::tracing::state_hash_full(&old_state);
        let new_hash = crate::tracing::state_hash_full(&new_state);

        let peer = |port: u16| {
            let addr: SocketAddr = (Ipv6Addr::LOCALHOST, port).into();
            let pkl = PeerKeyLocation::new(TransportKeypair::new().public().clone(), addr);
            (addr, pkl)
        };
        let (writer_addr, writer) = peer(41_001);
        let (reader_addr, reader) = peer(41_002);
        let applied = |pkl: &PeerKeyLocation, hash: &str| NetLogMessage {
            tx: *Transaction::NULL,
            datetime: chrono::Utc::now(),
            peer_id: crate::node::PeerId::new(pkl.pub_key().clone(), pkl.socket_addr().unwrap()),
            kind: EventKind::Update(UpdateEvent::UpdateSuccess {
                id: *Transaction::NULL,
                requester: pkl.clone(),
                target: pkl.clone(),
                key,
                timestamp: 0,
                state_hash_before: None,
                state_hash_after: Some(hash.to_string()),
                state_size: None,
            }),
        };
        // The writer last LOGGED the old state; the reader logged the new one,
        // which it got from the writer's fan-out.
        let logs = Arc::new(tokio::sync::Mutex::new(vec![
            applied(&writer, &old_hash),
            applied(&reader, &new_hash),
        ]));

        let writer_store = crate::wasm_runtime::MockStateStorage::new();
        let reader_store = crate::wasm_runtime::MockStateStorage::new();
        reader_store.seed_state(key, new_state.clone());
        let finals = FinalStateHandle::default();
        finals.register(&writer_addr, &writer_store);
        finals.register(&reader_addr, &reader_store);

        assert_eq!(
            check_convergence_from_logs(&logs).await.diverged.len(),
            1,
            "precondition: the log-only check reports the phantom divergence"
        );

        // The writer actually holds the state it wrote: converged.
        writer_store.seed_state(key, new_state);
        let result = check_convergence_from_logs_and_state(&logs, &finals).await;
        assert_eq!(
            (result.converged.len(), result.diverged.len()),
            (1, 0),
            "the writer's store holds the new state, so the contract converged"
        );

        // A store that really differs is still a divergence.
        writer_store.seed_state(key, WrappedState::new(vec![9, 9, 9]));
        let result = check_convergence_from_logs_and_state(&logs, &finals).await;
        assert_eq!(
            (result.converged.len(), result.diverged.len()),
            (0, 1),
            "a peer whose store disagrees must be reported as diverged"
        );
    }

    /// Regression for #5673: one simulation finishing (dropping its
    /// `SimNetwork`) must not switch off crash enforcement for another
    /// simulation still running in the same process.
    ///
    /// Network B stays alive on this thread with a crashed node. Network A is
    /// built, enabled and dropped on a second thread, which is what happens
    /// when plain `cargo test` runs two simulations as threads of one process
    /// and A finishes first. B's crashed node must still drop packets
    /// afterwards. Before the fix the callback was one process-global slot, so
    /// A's `Drop` cleared it and B's "crashed" node was delivered to again.
    ///
    /// Scope: this checks the per-network callback map, calling
    /// `check_packet_delivery` with B's name exactly as B's sockets do. It does
    /// not cover how a socket learns its network name from its address at bind
    /// time (`ADDRESS_NETWORKS`); `in_memory_socket`'s
    /// `concurrent_networks_sharing_an_address_each_bind_their_own` covers that
    /// (#5676).
    #[test]
    fn dropping_one_network_keeps_crash_enforcement_of_another() {
        use crate::node::network_bridge::get_fault_injector;
        use crate::transport::in_memory_socket::{
            PacketDeliveryDecision, check_packet_delivery, has_packet_delivery_callback,
        };

        const NET_A: &str = "crash-enforcement-finishes-first-5673";
        const NET_B: &str = "crash-enforcement-still-running-5673";

        let build = move |name: &'static str, seed: u64| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(SimNetwork::new(name, 1, 2, 7, 3, 6, 2, seed))
        };
        let is_drop = |d: PacketDeliveryDecision| matches!(d, PacketDeliveryDecision::Drop);

        let b = build(NET_B, 0x5673_000B);
        let mut addrs: Vec<SocketAddr> = b.all_node_addresses().values().copied().collect();
        addrs.sort();
        let (crashed, live_x, live_y) = (addrs[0], addrs[1], addrs[2]);
        get_fault_injector(NET_B)
            .expect("SimNetwork::new registers a fault injector")
            .lock()
            .unwrap()
            .config
            .crash_node(crashed);
        assert!(
            is_drop(check_packet_delivery(NET_B, live_x, crashed, &[])),
            "precondition: B's crashed node drops packets before A exists"
        );

        std::thread::spawn(move || {
            let a = build(NET_A, 0x5673_000A);
            assert!(has_packet_delivery_callback(NET_A));
            drop(a);
        })
        .join()
        .expect("network A's thread panicked");

        assert!(
            !has_packet_delivery_callback(NET_A),
            "dropping A must remove A's own callback"
        );
        assert!(
            has_packet_delivery_callback(NET_B),
            "dropping A must not remove B's callback"
        );
        assert!(
            is_drop(check_packet_delivery(NET_B, live_x, crashed, &[])),
            "after A dropped, packets TO B's crashed node must still be dropped"
        );
        assert!(
            is_drop(check_packet_delivery(NET_B, crashed, live_x, &[])),
            "after A dropped, packets FROM B's crashed node must still be dropped"
        );
        assert!(
            !is_drop(check_packet_delivery(NET_B, live_x, live_y, &[])),
            "B's healthy nodes must still reach each other"
        );

        drop(b);
        assert!(
            !has_packet_delivery_callback(NET_B),
            "dropping B must remove B's own callback"
        );
    }

    /// Two direct-runner simulations with the SAME seed, run at the same time
    /// on two threads of one process, each bind every socket into their own
    /// network (#5676).
    ///
    /// The same seed gives both simulations the same node addresses, so every
    /// address has two owners in `ADDRESS_NETWORKS` while they overlap. The
    /// fix resolves a bind to the network its own thread registered, which is
    /// correct only because the direct runner registers and binds on the
    /// thread that drives it. This pins that assumption: a runner change that
    /// moved binding to another thread would turn binds into ambiguity errors
    /// or binds into the wrong network, and this test would fail.
    ///
    /// The oracle is `BIND_LOG`, which records the binding THREAD and the
    /// network the socket joined, so it does not trust the resolution being
    /// tested. `in_memory_socket`'s
    /// `concurrent_networks_sharing_an_address_each_bind_their_own` is the
    /// deterministic reproduction of the collision; this one runs real
    /// simulations, so before the fix whether it failed depended on how the
    /// two threads interleaved.
    #[test]
    fn concurrent_direct_simulations_with_one_seed_bind_into_their_own_networks() {
        use crate::transport::in_memory_socket::BIND_LOG;
        use std::sync::{Arc, Barrier};

        const SEED: u64 = 0x5676_0001;
        const NETS: [&str; 2] = ["same-seed-5676-a", "same-seed-5676-b"];
        const GATEWAYS: usize = 1;
        const NODES: usize = 3;

        let start = Arc::new(Barrier::new(NETS.len()));
        let runs: Vec<_> = NETS
            .iter()
            .map(|&name| {
                let start = start.clone();
                std::thread::spawn(move || {
                    let sim = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap()
                        .block_on(SimNetwork::new(name, GATEWAYS, NODES, 7, 3, 6, 2, SEED));
                    // Both networks exist before either binds, so their binds
                    // overlap.
                    start.wait();
                    let result = sim.run_simulation_direct::<rand::rngs::SmallRng>(
                        SEED,
                        2,
                        10,
                        Duration::from_millis(200),
                    );
                    (
                        std::thread::current().id(),
                        result.map_err(|e| e.to_string()),
                    )
                })
            })
            .collect();
        let runs: Vec<_> = runs
            .into_iter()
            .map(|h| h.join().expect("simulation thread panicked"))
            .collect();

        for ((_, result), name) in runs.iter().zip(NETS) {
            assert!(result.is_ok(), "{name} failed: {result:?}");
        }

        let log = BIND_LOG.lock().unwrap_or_else(|e| e.into_inner());
        let mut bound: Vec<std::collections::BTreeSet<SocketAddr>> = Vec::new();
        for ((thread, _), name) in runs.iter().zip(NETS) {
            let from_thread: Vec<_> = log.iter().filter(|(t, _, _)| t == thread).collect();
            let wrong: Vec<_> = from_thread.iter().filter(|(_, n, _)| n != name).collect();
            assert!(
                wrong.is_empty(),
                "{name}'s thread bound sockets into another network: {wrong:?}"
            );
            let addrs: std::collections::BTreeSet<SocketAddr> =
                from_thread.iter().map(|(_, _, a)| *a).collect();
            assert!(
                addrs.len() >= GATEWAYS + NODES,
                "{name} bound {} distinct addresses, expected at least {}",
                addrs.len(),
                GATEWAYS + NODES
            );
            bound.push(addrs);
        }
        // Precondition, so a change to address derivation cannot make this
        // pass without any collision to resolve.
        assert_eq!(
            bound[0], bound[1],
            "precondition: one seed must give both networks the same addresses"
        );
    }

    /// Unit test for the fault-injection delivery decision (#4694 / #4642
    /// piece F / #6496).
    ///
    /// Directly exercises `fault_injection_delivery_decision`, the callback
    /// every `SimNetwork` installs. Verifies:
    ///   1. packets to/from a crashed node are dropped (either direction) and
    ///      counted in `messages_dropped_crash`, with no opt-in step;
    ///   2. partitioned pairs are dropped and counted in
    ///      `messages_dropped_partition`;
    ///   3. unaffected pairs are still delivered;
    ///   4. every packet seen is counted in `messages_sent`.
    #[test]
    fn test_fault_injection_delivery_decision_drops_crash_and_partition() {
        use crate::node::network_bridge::{FaultInjectorState, set_fault_injector};
        use crate::simulation::{FaultConfig, Partition, VirtualTime};
        use crate::transport::in_memory_socket::PacketDeliveryDecision;
        use std::collections::HashSet;
        use std::sync::{Arc, Mutex};

        const NETWORK: &str = "fault-decision-unit-test";

        let crashed: SocketAddr = "127.0.0.1:20001".parse().unwrap();
        let live_a: SocketAddr = "127.0.0.1:20002".parse().unwrap();
        let part_x: SocketAddr = "127.0.0.1:20003".parse().unwrap();
        let part_y: SocketAddr = "127.0.0.1:20004".parse().unwrap();

        let mut config = FaultConfig::default();
        config.crash_node(crashed);
        config.add_partition(
            Partition::new(HashSet::from([part_x]), HashSet::from([part_y])).permanent(0),
        );

        let state = FaultInjectorState::new(config, 42).with_virtual_time(VirtualTime::new());
        let injector = Arc::new(Mutex::new(state));
        set_fault_injector(NETWORK, Some(injector.clone()));

        let is_drop = |d: PacketDeliveryDecision| matches!(d, PacketDeliveryDecision::Drop);

        // (2) Crashed node: dropped in both directions.
        assert!(
            is_drop(fault_injection_delivery_decision(
                NETWORK,
                crashed,
                live_a,
                &[]
            )),
            "packet FROM a crashed node must be dropped"
        );
        assert!(
            is_drop(fault_injection_delivery_decision(
                NETWORK,
                live_a,
                crashed,
                &[]
            )),
            "packet TO a crashed node must be dropped"
        );

        // (3) Partitioned pair: dropped in both directions.
        assert!(
            is_drop(fault_injection_delivery_decision(
                NETWORK,
                part_x,
                part_y,
                &[]
            )),
            "packet across an active partition must be dropped (x->y)"
        );
        assert!(
            is_drop(fault_injection_delivery_decision(
                NETWORK,
                part_y,
                part_x,
                &[]
            )),
            "packet across an active partition must be dropped (y->x)"
        );

        // (4) Unaffected pair: delivered.
        assert!(
            !is_drop(fault_injection_delivery_decision(
                NETWORK,
                live_a,
                part_x,
                &[]
            )),
            "healthy, non-partitioned pair must be delivered"
        );

        let stats = injector.lock().unwrap().stats.clone();
        assert_eq!(stats.messages_dropped_crash, 2, "two crash drops expected");
        assert_eq!(
            stats.messages_dropped_partition, 2,
            "two partition drops expected"
        );
        assert_eq!(stats.messages_sent, 5, "every packet seen is counted");
        assert_eq!(stats.messages_dropped_loss, 0, "no loss configured");

        set_fault_injector(NETWORK, None);
    }

    /// `message_loss_rate` drops datagrams at the configured rate, counted in
    /// `messages_dropped_loss`, and the run is reproducible per seed (#6496).
    /// Before #6496 the decision never read the rate, so every "X% loss"
    /// simulation ran with no loss.
    #[test]
    fn fault_injection_delivery_decision_applies_message_loss() {
        use crate::node::network_bridge::{FaultInjectorState, set_fault_injector};
        use crate::simulation::{FaultConfig, VirtualTime};
        use crate::transport::in_memory_socket::PacketDeliveryDecision;
        use std::sync::{Arc, Mutex};

        const NETWORK: &str = "fault-decision-loss-6496";
        const SENT: u64 = 10_000;
        let a: SocketAddr = "127.0.0.1:20011".parse().unwrap();
        let b: SocketAddr = "127.0.0.1:20012".parse().unwrap();

        let run = |seed: u64| {
            let config = FaultConfig::builder().message_loss_rate(0.2).build();
            let state = FaultInjectorState::new(config, seed).with_virtual_time(VirtualTime::new());
            let injector = Arc::new(Mutex::new(state));
            set_fault_injector(NETWORK, Some(injector.clone()));
            let pattern: Vec<bool> = (0..SENT)
                .map(|_| {
                    matches!(
                        fault_injection_delivery_decision(NETWORK, a, b, &[0x02]),
                        PacketDeliveryDecision::Drop
                    )
                })
                .collect();
            set_fault_injector(NETWORK, None);
            let stats = injector.lock().unwrap().stats.clone();
            (pattern, stats)
        };

        let (pattern, stats) = run(7);
        let dropped = pattern.iter().filter(|d| **d).count() as u64;
        assert_eq!(stats.messages_sent, SENT);
        assert_eq!(stats.messages_dropped_loss, dropped);
        assert_eq!(stats.total_dropped(), dropped, "loss is the only cause");
        // 20% of 10_000 is 2000; the binomial standard deviation is 40, so
        // [1700, 2300] is more than 7 deviations wide on each side.
        assert!(
            (1700..=2300).contains(&dropped),
            "expected about 2000 of {SENT} dropped at 20% loss, got {dropped}"
        );
        assert!((stats.loss_ratio() - 0.2).abs() < 0.03);
        assert_eq!(run(7).0, pattern, "the same seed gives the same drops");
    }

    /// `node_loss_rates` drops datagrams from or to a lossy node at its rate,
    /// both directions, counted in `messages_dropped_node_loss`; a pair of
    /// clean nodes loses nothing and draws nothing, so its decisions do not
    /// shift the RNG the lossy pair draws from. Reproducible per seed.
    #[test]
    fn fault_injection_delivery_decision_applies_per_node_loss() {
        use crate::node::network_bridge::{FaultInjectorState, set_fault_injector};
        use crate::simulation::{FaultConfig, VirtualTime};
        use crate::transport::in_memory_socket::PacketDeliveryDecision;
        use std::sync::{Arc, Mutex};

        const NETWORK: &str = "fault-decision-node-loss";
        const SENT: u64 = 10_000;
        let lossy: SocketAddr = "127.0.0.1:20021".parse().unwrap();
        let clean_a: SocketAddr = "127.0.0.1:20022".parse().unwrap();
        let clean_b: SocketAddr = "127.0.0.1:20023".parse().unwrap();

        // `interleave_clean`: send a clean-pair datagram before each lossy
        // one, to show the clean pair draws nothing from the shared RNG.
        let run = |seed: u64, interleave_clean: bool| {
            let config = FaultConfig::builder().node_loss_rate(lossy, 0.1).build();
            let state = FaultInjectorState::new(config, seed).with_virtual_time(VirtualTime::new());
            let injector = Arc::new(Mutex::new(state));
            set_fault_injector(NETWORK, Some(injector.clone()));
            let drop = |from, to| {
                matches!(
                    fault_injection_delivery_decision(NETWORK, from, to, &[0x02]),
                    PacketDeliveryDecision::Drop
                )
            };
            let mut clean_dropped = 0u64;
            let pattern: Vec<bool> = (0..SENT)
                .map(|i| {
                    if interleave_clean && drop(clean_a, clean_b) {
                        clean_dropped += 1;
                    }
                    // Alternate directions: the node loses both ways.
                    if i % 2 == 0 {
                        drop(lossy, clean_a)
                    } else {
                        drop(clean_b, lossy)
                    }
                })
                .collect();
            set_fault_injector(NETWORK, None);
            let stats = injector.lock().unwrap().stats.clone();
            (pattern, clean_dropped, stats)
        };

        let (pattern, clean_dropped, stats) = run(7, false);
        assert_eq!(clean_dropped, 0);
        let dropped = pattern.iter().filter(|d| **d).count() as u64;
        let (out, inbound) =
            pattern
                .iter()
                .enumerate()
                .fold((0, 0), |(o, n), (i, d)| match (*d, i % 2 == 0) {
                    (true, true) => (o + 1, n),
                    (true, false) => (o, n + 1),
                    (false, _) => (o, n),
                });
        assert_eq!(stats.messages_sent, SENT);
        assert_eq!(stats.messages_dropped_node_loss, dropped);
        assert_eq!(stats.messages_dropped_loss, 0, "no network-wide loss set");
        assert_eq!(stats.total_dropped(), dropped);
        // 10% of 10_000 is 1000, deviation 30; each direction is 500 of 5000,
        // deviation about 21.
        assert!((850..=1150).contains(&dropped), "{dropped} of {SENT}");
        assert!((400..=600).contains(&out), "from the lossy node: {out}");
        assert!(
            (400..=600).contains(&inbound),
            "to the lossy node: {inbound}"
        );

        let (interleaved, clean_dropped, stats) = run(7, true);
        assert_eq!(clean_dropped, 0, "a clean pair loses nothing");
        assert_eq!(stats.messages_sent, 2 * SENT);
        assert_eq!(
            interleaved, pattern,
            "a clean pair draws nothing, so the lossy pair's drops are unchanged"
        );
        assert_eq!(
            run(7, false).0,
            pattern,
            "the same seed gives the same drops"
        );
    }

    /// `latency_range` delays every delivered datagram by a latency drawn from
    /// the range, reproducibly per seed, and adds it to a class-specific
    /// delay (#6496). Before #6496 the decision never read the range.
    #[test]
    fn fault_injection_delivery_decision_applies_latency() {
        use crate::node::network_bridge::{FaultInjectorState, set_fault_injector};
        use crate::simulation::{FaultConfig, VirtualTime};
        use crate::transport::in_memory_socket::PacketDeliveryDecision;
        use std::sync::{Arc, Mutex};

        const NETWORK: &str = "fault-decision-latency-6496";
        let a: SocketAddr = "127.0.0.1:20031".parse().unwrap();
        let b: SocketAddr = "127.0.0.1:20032".parse().unwrap();
        let range = Duration::from_millis(10)..Duration::from_millis(50);

        let run = |seed: u64, intro_delay: Option<Duration>| {
            let config = FaultConfig::builder().latency_range(range.clone()).build();
            let mut state =
                FaultInjectorState::new(config, seed).with_virtual_time(VirtualTime::new());
            state.udp_intro_delay = intro_delay;
            let injector = Arc::new(Mutex::new(state));
            set_fault_injector(NETWORK, Some(injector.clone()));
            let delays: Vec<Duration> = (0..500)
                .map(|_| {
                    // 0x02 is a legacy symmetric packet, not an intro.
                    match fault_injection_delivery_decision(NETWORK, a, b, &[0x02]) {
                        PacketDeliveryDecision::DelayedDelivery(d) => d,
                        other @ (PacketDeliveryDecision::Deliver
                        | PacketDeliveryDecision::QueuedDelivery { .. }
                        | PacketDeliveryDecision::Drop) => {
                            panic!("expected a delayed delivery, got {other:?}")
                        }
                    }
                })
                .collect();
            set_fault_injector(NETWORK, None);
            let stats = injector.lock().unwrap().stats.clone();
            (delays, stats)
        };

        let (delays, stats) = run(11, None);
        assert!(delays.iter().all(|d| range.contains(d)), "{delays:?}");
        assert!(
            delays.iter().any(|d| *d != delays[0]),
            "latency must vary across the range"
        );
        assert_eq!(stats.messages_queued, 500);
        assert_eq!(stats.total_dropped(), 0);
        assert_eq!(
            run(11, None).0,
            delays,
            "the same seed gives the same delays"
        );

        // An intro delay applies only to intros, so the other packets keep
        // exactly the same latencies.
        assert_eq!(run(11, Some(Duration::from_secs(1))).0, delays);
        let config = FaultConfig::builder()
            .fixed_latency(Duration::from_millis(30))
            .build();
        let mut state = FaultInjectorState::new(config, 1).with_virtual_time(VirtualTime::new());
        state.udp_intro_delay = Some(Duration::from_secs(1));
        set_fault_injector(NETWORK, Some(Arc::new(Mutex::new(state))));
        // 0x01 is a legacy intro: it gets the intro delay plus the latency.
        assert!(matches!(
            fault_injection_delivery_decision(NETWORK, a, b, &[0x01]),
            PacketDeliveryDecision::DelayedDelivery(d) if d == Duration::from_millis(1030)
        ));
        set_fault_injector(NETWORK, None);
    }

    /// Runs a 1-gateway, 2-node network on the direct runner with `latency`
    /// (if any) as a fixed one-way latency, and returns the number of
    /// `Connected` events logged and the fault injector's stats.
    fn connections_formed_with_latency(
        name: &str,
        seed: u64,
        latency: Option<Duration>,
    ) -> (usize, crate::node::network_bridge::NetworkStats) {
        use crate::tracing::{EventKind, event_kind::ConnectEvent};
        let mut sim = small_sim(name, seed);
        if let Some(latency) = latency {
            sim.with_fault_injection(FaultConfig::builder().fixed_latency(latency).build());
        }
        let logs = sim.event_logs_handle();
        let injector = crate::node::network_bridge::get_fault_injector(name)
            .expect("SimNetwork::new registers a fault injector");
        let result =
            sim.run_simulation_direct::<rand::rngs::SmallRng>(seed, 1, 1, Duration::from_secs(1));
        assert!(result.is_ok(), "run_simulation_direct failed: {result:?}");
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let connected = rt.block_on(async {
            logs.lock()
                .await
                .iter()
                .filter(|log| {
                    matches!(log.kind, EventKind::Connect(ConnectEvent::Connected { .. }))
                })
                .count()
        });
        let state = injector.lock().unwrap();
        (connected, state.stats.clone())
    }

    /// #6496: `latency_range` set with `with_fault_injection` delays datagrams
    /// on a real run. With a one-way latency longer than the whole run, no
    /// handshake can complete, so no connection forms; the same network
    /// without latency connects. Before #6496 latency was never applied and
    /// both runs connected.
    #[test]
    fn latency_is_applied_on_run_simulation_direct() {
        const SEED: u64 = 0x6496_0011;
        let (baseline, _) = connections_formed_with_latency("latency-guard-none", SEED, None);
        assert!(
            baseline > 0,
            "test setup: the network must connect without latency"
        );
        let (delayed, stats) = connections_formed_with_latency(
            "latency-guard-delayed",
            SEED,
            Some(Duration::from_secs(4 * 3600)),
        );
        assert!(
            stats.messages_queued > 0,
            "no datagram was delayed ({stats:?})"
        );
        assert_eq!(
            delayed, 0,
            "with a 4 h one-way latency no connection can form within the run, \
             but {delayed} did ({stats:?})"
        );
    }

    /// At `message_loss_rate` 0 the decision drops nothing and does not draw
    /// from the injector's RNG, so installing the callback on every network
    /// leaves the trajectory of a simulation without loss unchanged (#6496).
    #[test]
    fn fault_injection_delivery_decision_draws_no_rng_without_loss() {
        use crate::node::network_bridge::{FaultInjectorState, set_fault_injector};
        use crate::simulation::{FaultConfig, SimulationRng, VirtualTime};
        use crate::transport::in_memory_socket::PacketDeliveryDecision;
        use rand::RngCore;
        use std::sync::{Arc, Mutex};

        const NETWORK: &str = "fault-decision-no-loss-6496";
        let a: SocketAddr = "127.0.0.1:20021".parse().unwrap();
        let b: SocketAddr = "127.0.0.1:20022".parse().unwrap();

        let state = FaultInjectorState::new(FaultConfig::default(), 99)
            .with_virtual_time(VirtualTime::new());
        let injector = Arc::new(Mutex::new(state));
        set_fault_injector(NETWORK, Some(injector.clone()));
        for _ in 0..1000 {
            assert!(matches!(
                fault_injection_delivery_decision(NETWORK, a, b, &[0x02]),
                PacketDeliveryDecision::Deliver
            ));
        }
        set_fault_injector(NETWORK, None);

        let inj = injector.lock().unwrap();
        assert_eq!(inj.stats.messages_sent, 1000);
        assert_eq!(inj.stats.total_dropped(), 0);
        let untouched = SimulationRng::new(99);
        assert_eq!(
            inj.rng.lock().next_u64(),
            untouched.lock().next_u64(),
            "the injector RNG must not advance when the loss rate is 0"
        );
    }

    /// A datagram a QUIC drop rule removes takes no latency draw and is not
    /// counted as delayed: latency is drawn only for delivered datagrams
    /// (#6496 review). A legacy datagram on the same pair still gets one, so
    /// the latency is really configured.
    #[test]
    fn a_datagram_dropped_by_a_quic_rule_takes_no_latency() {
        use crate::node::network_bridge::{FaultInjectorState, set_fault_injector};
        use crate::simulation::{FaultConfig, QuicDatagramDrop, SimulationRng, VirtualTime};
        use crate::transport::in_memory_socket::PacketDeliveryDecision;
        use rand::RngCore;
        use std::sync::{Arc, Mutex};

        const NETWORK: &str = "fault-decision-quic-drop-latency-6496";
        let a: SocketAddr = "127.0.0.1:20041".parse().unwrap();
        let b: SocketAddr = "127.0.0.1:20042".parse().unwrap();
        let config = FaultConfig::builder()
            .latency_range(Duration::from_millis(10)..Duration::from_millis(50))
            .quic_datagram_drop(QuicDatagramDrop::new(a, b, 0))
            .build();
        let injector = Arc::new(Mutex::new(
            FaultInjectorState::new(config, 77).with_virtual_time(VirtualTime::new()),
        ));
        set_fault_injector(NETWORK, Some(injector.clone()));
        // 0xC0: the QUIC long-header bits, classified as a QUIC datagram.
        for _ in 0..100 {
            assert!(matches!(
                fault_injection_delivery_decision(NETWORK, a, b, &[0xC0, 0, 0, 0, 1]),
                PacketDeliveryDecision::Drop
            ));
        }
        {
            let inj = injector.lock().unwrap();
            assert_eq!(inj.stats.messages_dropped_quic_datagram, 100);
            assert_eq!(inj.stats.messages_queued, 0, "{:?}", inj.stats);
            assert_eq!(inj.stats.total_latency_nanos, 0, "{:?}", inj.stats);
            assert_eq!(
                inj.rng.lock().next_u64(),
                SimulationRng::new(77).lock().next_u64(),
                "a dropped datagram must not draw a latency"
            );
        }
        assert!(matches!(
            fault_injection_delivery_decision(NETWORK, a, b, &[0x02]),
            PacketDeliveryDecision::DelayedDelivery(_)
        ));
        set_fault_injector(NETWORK, None);
        assert_eq!(injector.lock().unwrap().stats.messages_queued, 1);
    }

    /// A latency of zero delays nothing, so it is not counted as delayed
    /// and does not lower the mean of the delayed datagrams.
    #[test]
    fn a_zero_latency_is_not_counted_as_delayed() {
        use crate::node::network_bridge::{FaultInjectorState, set_fault_injector};
        use crate::simulation::{FaultConfig, VirtualTime};
        use crate::transport::in_memory_socket::PacketDeliveryDecision;
        use std::sync::{Arc, Mutex};

        const NETWORK: &str = "fault-decision-zero-latency-6496";
        let a: SocketAddr = "127.0.0.1:20051".parse().unwrap();
        let b: SocketAddr = "127.0.0.1:20052".parse().unwrap();
        let config = FaultConfig::builder().fixed_latency(Duration::ZERO).build();
        let injector = Arc::new(Mutex::new(
            FaultInjectorState::new(config, 1).with_virtual_time(VirtualTime::new()),
        ));
        set_fault_injector(NETWORK, Some(injector.clone()));
        for _ in 0..10 {
            assert!(matches!(
                fault_injection_delivery_decision(NETWORK, a, b, &[0x02]),
                PacketDeliveryDecision::Deliver
            ));
        }
        set_fault_injector(NETWORK, None);
        let stats = injector.lock().unwrap().stats.clone();
        assert_eq!(stats.messages_sent, 10);
        assert_eq!(stats.messages_queued, 0, "{stats:?}");
        assert_eq!(stats.average_latency(), Duration::ZERO);
    }

    /// Test that peer locations are deterministic with the same seed.
    ///
    /// Regression test for issue #2759 - SimNetwork should produce identical
    /// peer locations across multiple runs with the same seed.
    #[tokio::test]
    async fn test_deterministic_peer_locations() {
        const SEED: u64 = 0xDEADBEEF_CAFEBABE;

        // Create first network
        let sim1 = SimNetwork::new(
            "determinism-test-1",
            2,  // 2 gateways
            3,  // 3 regular nodes
            7,  // ring_max_htl
            3,  // rnd_if_htl_above
            10, // max_connections
            2,  // min_connections
            SEED,
        )
        .await;

        let locations1 = sim1.get_peer_locations();

        // Create second network with same seed
        let sim2 = SimNetwork::new(
            "determinism-test-2",
            2, // same config
            3,
            7,
            3,
            10,
            2,
            SEED, // same seed
        )
        .await;

        let locations2 = sim2.get_peer_locations();

        // Verify locations are identical
        assert_eq!(
            locations1, locations2,
            "Peer locations should be identical with the same seed.\n\
             Run 1: {:?}\n\
             Run 2: {:?}",
            locations1, locations2
        );
    }

    /// The gateway, then the regular nodes in order, of `sim`.
    fn labels_in_order(sim: &SimNetwork) -> Vec<NodeLabel> {
        let mut labels: Vec<NodeLabel> = sim.all_node_addresses().keys().cloned().collect();
        labels.sort_by_key(|label| (!label.is_gateway(), label.to_string()));
        labels
    }

    /// Each QUIC harness knob reaches the config of exactly the nodes it
    /// names (#5940 e5a-1).
    #[tokio::test(flavor = "current_thread")]
    async fn quic_harness_knobs_reach_the_node_configs() {
        const NETWORK: &str = "quic-harness-knobs-e5a1";
        let mut sim = SimNetwork::new(NETWORK, 1, 2, 7, 3, 6, 2, 0x5940_E5A1_0010).await;
        let labels = labels_in_order(&sim);
        let (gateway, first, second) = (&labels[0], &labels[1], &labels[2]);
        for label in &labels {
            let config = sim.node_config_mut(label);
            assert!(
                config.config.network_api.quic_settings().is_some(),
                "QUIC is on (prefer, 100% data) in a simulation unless the test turns it off"
            );
            assert_eq!(
                config.config.network_api.quic_data_percent.as_deref(),
                Some("100")
            );
            assert_eq!(config.advertised_version_override, None);
            assert_eq!(config.quic_idle_timeout_override, None);
        }
        let older = SimNetwork::min_compatible_protocol_version();
        sim.with_transport_quic("prefer")
            .with_node_transport_quic(second, "off")
            .with_node_advertised_version(first, older)
            .with_quic_idle_timeout(Duration::from_secs(5));
        for (label, quic, version) in [
            (gateway, true, None),
            (first, true, Some(older)),
            (second, false, None),
        ] {
            let config = sim.node_config_mut(label);
            assert_eq!(
                config.config.network_api.quic_settings().is_some(),
                quic,
                "{label}"
            );
            assert_eq!(config.advertised_version_override, version, "{label}");
            assert_eq!(
                config.quic_idle_timeout_override,
                Some(Duration::from_secs(5)),
                "{label}"
            );
            // What `P2pConnManager` opens the transport with, which
            // `bind_udp_listener` builds the endpoint from.
            assert_eq!(
                config.quic_settings().map(|settings| settings.idle_timeout),
                quic.then_some(Some(Duration::from_secs(5))),
                "{label}"
            );
        }
    }

    /// A default simulation carries the release's native connect configuration
    /// (config fields only; the behaviour is pinned by
    /// `test_simulation_with_the_version_ack_connects_natively`, since a
    /// default simulation makes no native connect without the version ack):
    /// both shares pinned to the release constants (not 0, which hid every
    /// native-only bug from the suite, and not `None`, which would let a
    /// change to how a node resolves its default move simulations), and every
    /// gateway marked native, the index once gateways are marked (today's
    /// index marks none; `with_unmarked_gateways` runs it). The helpers reach
    /// the configs they name.
    #[tokio::test(flavor = "current_thread")]
    async fn default_simulation_runs_the_release_native_connect_config() {
        use crate::operations::connect::native::{
            GATEWAY_NATIVE_JOIN_PERCENT, QUIC_NATIVE_PERCENT,
        };
        let mut sim =
            SimNetwork::new("native-defaults-6401", 1, 2, 7, 3, 6, 2, 0x6401_0000_0001).await;
        let labels = labels_in_order(&sim);
        for label in &labels {
            let config = sim.node_config_mut(label);
            assert_eq!(
                config.native_connect_override,
                Some(QUIC_NATIVE_PERCENT),
                "{label}"
            );
            assert_eq!(
                config.native_gateway_join_override,
                Some(GATEWAY_NATIVE_JOIN_PERCENT),
                "{label}"
            );
            assert!(
                config.gateways.iter().all(|gateway| gateway.native),
                "{label}: every gateway is marked native by default"
            );
        }
        let regular = &labels[1];
        assert!(
            !sim.node_config_mut(regular).gateways.is_empty(),
            "a regular node lists the gateway, so the mark check above is not vacuous"
        );

        sim.with_marked_gateways();
        for label in &labels {
            let config = sim.node_config_mut(label);
            assert!(
                config.gateways.iter().all(|gateway| gateway.native),
                "{label}"
            );
            assert_eq!(
                config.native_gateway_join_override,
                Some(GATEWAY_NATIVE_JOIN_PERCENT),
                "{label}: marking gateways keeps the release's join percent"
            );
        }
        sim.with_unmarked_gateways();
        for label in &labels {
            let config = sim.node_config_mut(label);
            assert!(
                config.gateways.iter().all(|gateway| !gateway.native),
                "{label}"
            );
            assert_eq!(
                config.native_connect_override,
                Some(QUIC_NATIVE_PERCENT),
                "{label}: unmarking gateways leaves peer-to-peer native on"
            );
        }

        let mut udp = SimNetwork::new(
            "native-defaults-udp-6401",
            1,
            2,
            7,
            3,
            6,
            2,
            0x6401_0000_0002,
        )
        .await;
        udp.with_udp_connect();
        for label in &labels_in_order(&udp) {
            let config = udp.node_config_mut(label);
            assert_eq!(config.native_connect_override, Some(0), "{label}");
            assert_eq!(config.native_gateway_join_override, Some(0), "{label}");
            assert!(
                config.gateways.iter().all(|gateway| !gateway.native),
                "{label}"
            );
        }
    }

    /// Bad knob values fail at once rather than silently running another
    /// configuration.
    #[tokio::test(flavor = "current_thread")]
    async fn quic_harness_knobs_refuse_bad_values() {
        let mut sim =
            SimNetwork::new("quic-harness-bad-e5a1", 1, 1, 7, 3, 6, 1, 0x5940_E5A1_0013).await;
        let label = labels_in_order(&sim)[1].clone();
        let real = SimNetwork::real_protocol_version();
        assert_panics_with("unknown transport-quic value", || {
            sim.with_transport_quic("not-a-mode");
        });
        assert_panics_with("must lie between", || {
            sim.with_node_advertised_version(&label, (real.0, real.1, real.2 + 1));
        });
        assert_panics_with("must lie between", || {
            sim.with_node_advertised_version(&label, (real.0, real.1 + 1, 0));
        });
        let min = SimNetwork::min_compatible_protocol_version();
        let below_min = if min.2 > 0 {
            Some((min.0, min.1, min.2 - 1))
        } else if min.1 > 0 {
            Some((min.0, min.1 - 1, u16::MAX))
        } else if min.0 > 0 {
            Some((min.0 - 1, u8::MAX, u16::MAX))
        } else {
            None
        };
        if let Some(below_min) = below_min {
            assert_panics_with("must lie between", || {
                sim.with_node_advertised_version(&label, below_min);
            });
        }
        sim.with_transport_quic(" PREFER ")
            .with_node_advertised_version(&label, real)
            .with_node_advertised_version(&label, min);
    }

    /// Cross-series floors (for example `1.0.0` with floor `0.2.157`) allow
    /// advertising any version in `[min, real]`, including earlier series, and
    /// reject anything outside that range.
    #[test]
    fn quic_harness_knobs_advertised_version_range_supports_cross_series() {
        let min = (0, 2, 157);
        let real = (1, 0, 0);
        assert!(!SimNetwork::is_advertisable_version((0, 2, 156), min, real));
        assert!(!SimNetwork::is_advertisable_version((0, 1, 255), min, real));
        assert!(SimNetwork::is_advertisable_version((0, 2, 157), min, real));
        assert!(SimNetwork::is_advertisable_version((0, 2, 170), min, real));
        assert!(SimNetwork::is_advertisable_version((0, 3, 0), min, real));
        assert!(SimNetwork::is_advertisable_version((1, 0, 0), min, real));
        assert!(!SimNetwork::is_advertisable_version((1, 0, 1), min, real));
        assert!(!SimNetwork::is_advertisable_version((1, 1, 0), min, real));
        assert!(!SimNetwork::is_advertisable_version((2, 0, 0), min, real));
    }

    /// `drop_quic_datagrams_between` drops QUIC-class datagrams between its
    /// pair, both directions, from its start time on, and nothing else: not
    /// before the start, not the pair's other datagrams, not another pair.
    /// Sent through real simulation sockets, so the socket's send path, the
    /// network's delivery callback and the rule are all exercised.
    #[tokio::test(flavor = "current_thread")]
    async fn quic_datagram_drop_drops_only_quic_datagrams_of_the_pair_after_t() {
        use crate::node::network_bridge::get_fault_injector;
        use crate::transport::in_memory_socket::SimulationSocket;
        use futures::FutureExt;
        const NETWORK: &str = "quic-datagram-drop-e5a1";
        const T: Duration = Duration::from_secs(5);
        let mut sim = SimNetwork::new(NETWORK, 1, 2, 7, 3, 6, 2, 0x5940_E5A1_0011).await;
        let labels = labels_in_order(&sim);
        let addr = |label: &NodeLabel| sim.all_node_addresses()[label];
        let (a, b, c) = (addr(&labels[0]), addr(&labels[1]), addr(&labels[2]));
        sim.drop_quic_datagrams_between(&labels[0], &labels[1], T);
        // Replacing the injector keeps the rule.
        sim.with_fault_injection(crate::simulation::FaultConfig::default());
        sim.clear_fault_injection();
        // The nodes are not started, so their addresses are free to bind
        // (and not yet registered with the network: starting does that).
        let mut sockets = HashMap::new();
        for at in [a, b, c] {
            crate::transport::in_memory_socket::register_address_network(at, NETWORK);
            sockets.insert(at, SimulationSocket::bind(at).await.unwrap());
        }
        let quic = [0xC0u8, 0, 0, 0, 1, 8];
        let legacy = [0x02u8, 1, 2, 3];
        // Sends `datagram` and says whether it arrived. Delivery is
        // immediate (no latency is configured), so one poll suffices.
        let delivered = |from: SocketAddr, to: SocketAddr, datagram: &[u8]| {
            sockets[&from]
                .send_to(datagram, to)
                .now_or_never()
                .expect("an in-memory send never waits")
                .unwrap();
            let mut buf = [0u8; 64];
            match sockets[&to].recv_from(&mut buf).now_or_never() {
                Some(Ok((len, source))) => {
                    assert_eq!((source, &buf[..len]), (from, datagram));
                    true
                }
                Some(Err(error)) => panic!("{error}"),
                None => false,
            }
        };
        let cases = [
            (a, b, &quic[..]),
            (b, a, &quic[..]),
            (a, b, &legacy[..]),
            (b, a, &legacy[..]),
            (a, c, &quic[..]),
            (c, b, &quic[..]),
        ];
        for (from, to, datagram) in cases {
            assert!(
                delivered(from, to, datagram),
                "before T: {from} -> {to} {datagram:?} is delivered"
            );
        }
        sim.advance_time(T);
        for (from, to, datagram) in cases {
            let dropped = datagram == &quic[..] && [from, to] != [a, c] && [from, to] != [c, b];
            assert_eq!(
                delivered(from, to, datagram),
                !dropped,
                "from T: {from} -> {to} {datagram:?}"
            );
        }
        let stats = get_fault_injector(NETWORK)
            .unwrap()
            .lock()
            .unwrap()
            .stats
            .clone();
        assert_eq!(stats.messages_dropped_quic_datagram, 2);
        assert_eq!(
            stats.messages_dropped_crash + stats.messages_dropped_partition,
            0
        );
    }

    /// `drop_quic_datagrams_between_after` lets its bytes through and then
    /// drops the pair's QUIC datagrams, and a replaced fault injector takes the
    /// count over: the cut stays where it was, it does not reopen.
    #[tokio::test(flavor = "current_thread")]
    async fn a_quic_datagram_cut_keeps_its_count_across_a_replaced_injector() {
        use crate::transport::in_memory_socket::SimulationSocket;
        use futures::FutureExt;
        const NETWORK: &str = "quic-datagram-cut-e5b6";
        let mut sim = SimNetwork::new(NETWORK, 1, 1, 7, 3, 6, 2, 0x5940_E5B6_0021).await;
        let labels = labels_in_order(&sim);
        let addr = |label: &NodeLabel| sim.all_node_addresses()[label];
        let (a, b) = (addr(&labels[0]), addr(&labels[1]));
        let quic = [0xC0u8; 100];
        sim.drop_quic_datagrams_between_after(&labels[0], &labels[1], Duration::ZERO, 250);
        let mut sockets = HashMap::new();
        for at in [a, b] {
            crate::transport::in_memory_socket::register_address_network(at, NETWORK);
            sockets.insert(at, SimulationSocket::bind(at).await.unwrap());
        }
        let delivered = |from: SocketAddr, to: SocketAddr| {
            sockets[&from]
                .send_to(&quic, to)
                .now_or_never()
                .expect("an in-memory send never waits")
                .unwrap();
            let mut buf = [0u8; 128];
            matches!(sockets[&to].recv_from(&mut buf).now_or_never(), Some(Ok(_)))
        };
        // 100 and 200 through, then the injector is replaced twice.
        assert!(delivered(a, b));
        assert!(delivered(b, a));
        sim.with_fault_injection(crate::simulation::FaultConfig::default());
        sim.clear_fault_injection();
        // 300 crosses 250 and is still delivered; every one after is dropped.
        assert!(delivered(a, b));
        assert!(!delivered(b, a), "the count carried over");
        assert!(!delivered(a, b));
    }

    /// In a running simulation a node with `transport-quic = "shadow"`
    /// has a QUIC ingress on its socket (a QUIC-class datagram from a
    /// stranger is refused as not allowed, or on a gateway, which admits
    /// native joins from unknown sources, queued as forwarded), and a node
    /// left off has none.
    #[tokio::test(flavor = "current_thread")]
    async fn transport_quic_builds_the_endpoint_of_a_running_simulated_node() {
        quic_endpoint_of_a_running_simulated_node(
            "shadow",
            "quic-running-endpoint-e5a1",
            crate::transport::metrics::QuicIngressOutcome::NotAllowed,
        )
        .await;
    }

    /// A `prefer` gateway admits native joins from unknown sources, so it
    /// queues a stranger's datagram (`Forwarded`); the `shadow` gateway of the
    /// test above, which keeps application data on UDP, does not.
    #[tokio::test(flavor = "current_thread")]
    async fn a_prefer_gateway_queues_a_strangers_datagram_for_admission() {
        quic_endpoint_of_a_running_simulated_node(
            "prefer",
            "quic-running-endpoint-prefer-e5a2",
            crate::transport::metrics::QuicIngressOutcome::Forwarded,
        )
        .await;
    }

    async fn quic_endpoint_of_a_running_simulated_node(
        mode: &'static str,
        network: &'static str,
        gateway_outcome: crate::transport::metrics::QuicIngressOutcome,
    ) {
        use crate::transport::in_memory_socket::deliver_packet_to_network;
        use crate::transport::metrics::{QuicIngressOutcome, TRANSPORT_METRICS};
        let mut sim = SimNetwork::new(network, 1, 1, 7, 3, 6, 1, 0x5940_E5A1_0012).await;
        let labels = labels_in_order(&sim);
        sim.with_node_transport_quic(&labels[0], mode);
        // The second node must have no QUIC endpoint, which is no longer the
        // simulation default.
        sim.with_node_transport_quic(&labels[1], "off");
        let _handles = sim
            .start_with_rand_gen::<rand::rngs::SmallRng>(0x5940_E5A1_0012, 1, 1)
            .await;
        // `labels[0]` is the gateway (one gateway, one node): a `prefer` one
        // queues a stranger's datagram for admission, a `shadow` one refuses it.
        assert!(labels[0].is_gateway(), "premise: labels[0] is the gateway");
        let targets: Vec<(SocketAddr, SocketAddr, QuicIngressOutcome)> = [
            (&labels[0], 1, gateway_outcome),
            (&labels[1], 2, QuicIngressOutcome::NoIngress),
        ]
        .into_iter()
        .map(|(label, port, expected)| {
            let stranger =
                SocketAddr::from(([10, 201, if mode == "prefer" { 40 } else { 39 }, 1], port));
            (sim.all_node_addresses()[label], stranger, expected)
        })
        .collect();
        let _watched = WatchedStrangers::new(targets.iter().map(|(_, stranger, _)| *stranger));
        let mut initial = vec![0xC0, 0, 0, 0, 1, 8];
        initial.resize(1200, 0);
        // A bound on how long the nodes take to bind, not a timing
        // assumption: each pass resends until the listener has read one.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
        for (target, stranger, expected) in targets {
            while TRANSPORT_METRICS.quic_ingress_from(stranger).is_empty() {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "{target} never read the datagram"
                );
                deliver_packet_to_network(network, target, initial.clone(), stranger);
                sim.advance_time(Duration::from_millis(100));
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(
                TRANSPORT_METRICS.quic_ingress_from(stranger)[0],
                expected,
                "{target}"
            );
        }
        // The clock each endpoint was actually built on: the network's
        // VirtualTime for the node with QUIC, and no endpoint for the other.
        let virtual_clock = std::any::type_name::<crate::simulation::VirtualTime>();
        assert_eq!(sim.quic_endpoint_clock(&labels[0]), Some(virtual_clock));
        assert_eq!(sim.quic_endpoint_clock(&labels[1]), None);
        // The node passes its task registrar to the transport, which then
        // starts the endpoint's accept loop; a node without an endpoint
        // starts none.
        assert!(sim.quic_accept_loop_started(&labels[0]));
        assert!(!sim.quic_accept_loop_started(&labels[1]));
    }

    /// In a running simulation a node with `transport-quic` and a
    /// `total-bandwidth-limit` runs its egress cap on the network's
    /// `VirtualTime` (the clock of its QUIC endpoint): the cap's clock is the
    /// simulated clock, the node's sends are charged to it, and over the run
    /// the bytes charged stay within `burst + rate * elapsed` of simulated
    /// time. A node without QUIC keeps its cap on `RealTime`.
    #[tokio::test(flavor = "current_thread")]
    async fn a_simulated_quic_node_runs_its_egress_cap_on_virtual_time() {
        use crate::simulation::TimeSource;
        const NETWORK: &str = "quic-sim-egress-cap-d2a";
        const RATE: usize = 128 * 1024;
        let mut sim = SimNetwork::new(NETWORK, 1, 2, 7, 3, 6, 2, 0xD2A0_0001).await;
        let labels = labels_in_order(&sim);
        sim.with_transport_quic("prefer")
            .with_node_transport_quic(&labels[2], "off");
        for label in &labels {
            sim.with_node_total_bandwidth_limit(label, RATE);
        }
        let _handles = sim
            .start_with_rand_gen::<rand::rngs::SmallRng>(0xD2A0_0001, 1, 1)
            .await;
        let started = sim.virtual_time().now_nanos();
        // Run until 30 simulated seconds have passed and both QUIC nodes
        // have sent something (their connections formed), however long the
        // host takes in wall time; the deadline only ends a stuck run.
        let deadline = std::time::Instant::now() + Duration::from_secs(600);
        loop {
            sim.advance_time(Duration::from_millis(100));
            tokio::time::sleep(Duration::from_millis(10)).await;
            let charged = labels[..2].iter().all(|label| {
                sim.egress_cap_reading(label)
                    .flatten()
                    .is_some_and(|cap| cap.charged_bytes > 0)
            });
            if charged && sim.virtual_time().now_nanos() - started >= 30_000_000_000 {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the QUIC nodes never sent anything"
            );
        }
        let elapsed_ns = sim.virtual_time().now_nanos() - started;
        assert!(elapsed_ns >= 30_000_000_000, "{elapsed_ns} ns elapsed");
        for label in &labels[..2] {
            let cap = sim
                .egress_cap_reading(label)
                .expect("the node bound its socket")
                .unwrap_or_else(|| panic!("{label} has no egress cap"));
            assert_eq!(cap.rate_bytes_per_sec, RATE as u64);
            assert_eq!(
                cap.now_nanos,
                sim.virtual_time().now_nanos(),
                "{label}: the cap reads the simulated clock"
            );
            assert!(cap.charged_bytes > 0, "{label}: its sends are charged");
            assert!(
                cap.charged_bytes as u128
                    <= cap.burst_bytes as u128
                        + RATE as u128 * u128::from(elapsed_ns) / 1_000_000_000,
                "{label}: {} bytes charged in {elapsed_ns} ns",
                cap.charged_bytes
            );
            // The bucket refuses what exceeds it, and asks for a wait in
            // simulated time: advancing the simulated clock by that wait,
            // and no less, lets the same datagram through.
            const DATAGRAM: usize = 1200;
            let mut refused = None;
            for _ in 0..(cap.burst_bytes as usize / DATAGRAM + 8) {
                match sim.egress_cap_take(label, DATAGRAM).expect("a cap") {
                    Ok(()) => {}
                    Err(wait) => {
                        refused = Some(wait);
                        break;
                    }
                }
            }
            let wait = refused.unwrap_or_else(|| panic!("{label}: the cap never refused"));
            assert!(wait > Duration::ZERO, "{label}");
            assert!(
                sim.egress_cap_take(label, DATAGRAM)
                    .expect("a cap")
                    .is_err(),
                "{label}: still refused with no simulated time passed"
            );
            sim.advance_time(wait + Duration::from_millis(1));
            assert!(
                sim.egress_cap_take(label, DATAGRAM).expect("a cap").is_ok(),
                "{label}: admitted after the simulated wait"
            );
        }
        // Without QUIC the cap keeps RealTime: simulated time does not move
        // it. Compared across one large simulated step, so how long the host
        // stalled in wall time does not matter.
        let reading = |sim: &SimNetwork| {
            sim.egress_cap_reading(&labels[2])
                .unwrap()
                .expect("a cap on the node without QUIC")
                .now_nanos
        };
        let before = reading(&sim);
        const STEP: Duration = Duration::from_secs(100_000);
        sim.advance_time(STEP);
        let moved = reading(&sim) - before;
        assert!(
            u128::from(moved) < STEP.as_nanos() / 2,
            "the node without QUIC runs its cap on RealTime, it moved {moved} ns"
        );
    }

    /// Watches the QUIC ingress outcomes of some addresses for a test, and
    /// stops watching them when dropped, even if the test fails.
    struct WatchedStrangers(Vec<SocketAddr>);

    impl WatchedStrangers {
        fn new(strangers: impl IntoIterator<Item = SocketAddr>) -> Self {
            use crate::transport::metrics::TRANSPORT_METRICS;
            let strangers: Vec<SocketAddr> = strangers.into_iter().collect();
            for stranger in &strangers {
                TRANSPORT_METRICS.watch_quic_ingress(*stranger);
            }
            Self(strangers)
        }
    }

    impl Drop for WatchedStrangers {
        fn drop(&mut self) {
            use crate::transport::metrics::TRANSPORT_METRICS;
            for stranger in &self.0 {
                TRANSPORT_METRICS.unwatch_quic_ingress(*stranger);
            }
        }
    }

    /// Runs `f`, which must panic with a message containing `expected`.
    fn assert_panics_with(expected: &str, f: impl FnOnce()) {
        let payload = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f))
            .expect_err(&format!("expected a panic containing {expected:?}"));
        let message = payload
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| payload.downcast_ref::<&str>().map(|s| s.to_string()))
            .unwrap_or_default();
        assert!(
            message.contains(expected),
            "panic {message:?} does not contain {expected:?}"
        );
    }

    /// `P2pConnManager::build` opens the transport with
    /// `NodeConfig::quic_settings`, which applies the simulation's idle
    /// timeout, not with the bare `network_api` settings, which would drop
    /// it. Scoped to `build`'s body (AGENTS.md, source-scrape pins), with
    /// trailing comments stripped, so a commented-out assignment such as
    /// `quic: None, // quic: config.quic_settings(),` does not satisfy it.
    #[test]
    fn the_transport_is_opened_with_node_config_quic_settings() {
        let source = include_str!("network_bridge/p2p_protoc.rs");
        let code: Vec<String> = method_body(source, "    pub async fn build(")
            .lines()
            .map(|line| {
                line.split_once("//")
                    .map_or(line, |(code, _)| code)
                    .trim()
                    .to_string()
            })
            .collect();
        // Directly, or through the QUIC crash-loop breaker's `gate` (#5940),
        // which takes these settings as its first argument and whose result
        // the upgrade policy also reads.
        let flat: String = code.concat().split_whitespace().collect();
        let assigned = flat.matches("quic:config.quic_settings(),").count()
            + flat
                .matches("letquic=crate::transport::quic::breaker::gate(config.quic_settings(),")
                .count();
        assert_eq!(
            assigned, 1,
            "`build` sets `quic` from `config.quic_settings()`"
        );
        assert!(
            flat.contains("quic,quic_policy,"),
            "`build` keeps that value"
        );
        assert!(
            code.iter()
                .all(|line| !line.contains("network_api.quic_settings()")),
            "`build` must not read the bare `network_api` settings"
        );
    }

    /// `build` gives the breaker this node's role, so a gateway takes the
    /// gateway cooldown and never the peer's 24 h (#5940, B prerequisite).
    #[test]
    fn build_passes_the_gateway_role_to_the_breaker_gate() {
        let source = include_str!("network_bridge/p2p_protoc.rs");
        let flat: String = method_body(source, "    pub async fn build(")
            .lines()
            .map(|line| line.split_once("//").map_or(line, |(code, _)| code))
            .collect::<String>()
            .split_whitespace()
            .collect();
        let gate = flat
            .find("letquic=crate::transport::quic::breaker::gate(")
            .expect("`build` runs the breaker gate");
        let end = gate + flat[gate..].find(".await;").expect("awaited");
        assert!(
            flat[gate..end].contains(
                "crate::transport::quic::breaker::BreakerRole::from_is_gateway(config.is_gateway),)"
            ),
            "the gate's last argument is the role from `config.is_gateway`"
        );
    }

    /// `build` records the QUIC endpoint state telemetry reports when QUIC is
    /// already off before the bind (#5940 UDP removal, phase A): from the
    /// breaker's result, after the gate, as code and not in a comment.
    #[test]
    fn build_records_the_endpoint_state_after_the_breaker_gate() {
        let source = include_str!("network_bridge/p2p_protoc.rs");
        let flat: String = method_body(source, "    pub async fn build(")
            .lines()
            .map(|line| line.split_once("//").map_or(line, |(code, _)| code))
            .collect::<String>()
            .split_whitespace()
            .collect();
        let gate = flat
            .find("letquic=crate::transport::quic::breaker::gate(")
            .expect("`build` runs the breaker gate");
        let record = flat
            .find("endpoint_state_before_bind(&config.config.network_api,quic.settings.is_some(),)")
            .expect("`build` decides the state from the gate's settings");
        assert!(record > gate, "the state is decided after the gate");
        assert!(
            flat[record..].contains("TRANSPORT_METRICS.set_quic_endpoint_state(state)"),
            "`build` records it"
        );
    }

    /// The body of the method `signature` (indented four spaces, as in an
    /// `impl` block) in `src`: from the signature to the method's closing
    /// brace at the same indentation. Panics, rather than widening
    /// silently, if the signature is not found exactly once, is not
    /// indented as a method, or lies in the test module.
    fn method_body<'a>(src: &'a str, signature: &str) -> &'a str {
        assert_eq!(
            src.matches(signature).count(),
            1,
            "exactly one `{signature}`"
        );
        let at = src.find(signature).expect("counted above");
        assert!(
            src.as_bytes()[at - 1] == b'\n',
            "`{signature}` must start a line"
        );
        if let Some(tests_at) = src.find("\n#[cfg(test)]\nmod ") {
            assert!(
                at < tests_at,
                "`{signature}` matched inside the test module"
            );
        }
        let (body, _) = src[at + signature.len()..]
            .split_once("\n    }\n")
            .unwrap_or_else(|| panic!("could not locate the end of `{signature}`"));
        assert!(
            !body.contains("\n    pub ")
                && !body.contains("\n    fn ")
                && !body.contains("\n    async fn "),
            "the region for `{signature}` ran past the method"
        );
        body
    }

    /// Misuse of the QUIC harness panics at the call, and a refused drop
    /// rule leaves the fault injector's lock usable.
    #[tokio::test(flavor = "current_thread")]
    async fn quic_harness_misuse_panics() {
        use crate::node::network_bridge::{
            FaultInjectorState, get_fault_injector, set_fault_injector,
        };
        use futures::FutureExt;
        use std::panic::AssertUnwindSafe;
        const NETWORK: &str = "quic-harness-misuse-e5a1";
        let mut sim = SimNetwork::new(NETWORK, 1, 1, 7, 3, 6, 1, 0x5940_E5A1_0014).await;
        let labels = labels_in_order(&sim);

        // An unknown label.
        let unknown = NodeLabel::node(NETWORK, 99);
        assert_panics_with("is waiting to start", || {
            sim.with_node_transport_quic(&unknown, "prefer");
        });

        // A drop rule on an injector without VirtualTime.
        let bare = FaultInjectorState::new(crate::simulation::FaultConfig::default(), 1);
        set_fault_injector(NETWORK, Some(Arc::new(std::sync::Mutex::new(bare))));
        assert_panics_with("needs the fault injector's VirtualTime", || {
            sim.drop_quic_datagrams_between(&labels[0], &labels[1], Duration::ZERO);
        });
        let injector = get_fault_injector(NETWORK).unwrap();
        assert!(
            injector.lock().is_ok(),
            "the injector's lock is not poisoned"
        );
        assert!(
            injector
                .lock()
                .unwrap()
                .config
                .quic_datagram_drops
                .is_empty()
        );
        sim.clear_fault_injection();

        // A probe with a runner that does not send it.
        let _probe = sim.probe_quic_endpoints_at(Duration::from_secs(1));
        assert_panics_with("probe_quic_endpoints_at is already set", || {
            let _second = sim.probe_quic_endpoints_at(Duration::from_secs(2));
        });
        let started = AssertUnwindSafe(sim.start_with_rand_gen::<rand::rngs::SmallRng>(1, 1, 1))
            .catch_unwind()
            .await
            .expect_err("a probe with another runner panics");
        let message = started
            .downcast_ref::<&str>()
            .map(|s| s.to_string())
            .or_else(|| started.downcast_ref::<String>().cloned())
            .unwrap_or_default();
        assert!(
            message.contains("only honoured by run_simulation_direct"),
            "{message:?}"
        );
        sim.quic_endpoint_probe = None;

        // A node that already started.
        let _handles = sim
            .start_with_rand_gen::<rand::rngs::SmallRng>(1, 1, 1)
            .await;
        assert_panics_with("is waiting to start", || {
            sim.with_node_transport_quic(&labels[1], "prefer");
        });
    }

    /// A rule given through `FaultConfig::builder()` to `with_fault_injection`
    /// is applied (its delivery callback installed) and kept by
    /// `clear_fault_injection`, like one from `drop_quic_datagrams_between`.
    #[tokio::test(flavor = "current_thread")]
    async fn a_builder_quic_drop_rule_is_applied_and_kept() {
        use crate::simulation::{FaultConfig, QuicDatagramDrop};
        use crate::transport::in_memory_socket::{SimulationSocket, register_address_network};
        use futures::FutureExt;
        const NETWORK: &str = "quic-builder-drop-e5a1";
        let mut sim = SimNetwork::new(NETWORK, 1, 1, 7, 3, 6, 1, 0x5940_E5A1_0015).await;
        let labels = labels_in_order(&sim);
        let (a, b) = (
            sim.all_node_addresses()[&labels[0]],
            sim.all_node_addresses()[&labels[1]],
        );
        sim.with_fault_injection(
            FaultConfig::builder()
                .quic_datagram_drop(QuicDatagramDrop::new(a, b, 0))
                .build(),
        );
        sim.clear_fault_injection();
        let mut sockets = HashMap::new();
        for at in [a, b] {
            register_address_network(at, NETWORK);
            sockets.insert(at, SimulationSocket::bind(at).await.unwrap());
        }
        let delivered = |datagram: &[u8]| {
            sockets[&a]
                .send_to(datagram, b)
                .now_or_never()
                .expect("an in-memory send never waits")
                .unwrap();
            let mut buf = [0u8; 64];
            sockets[&b].recv_from(&mut buf).now_or_never().is_some()
        };
        assert!(
            !delivered(&[0xC0, 0, 0, 0, 1]),
            "the QUIC datagram is dropped"
        );
        assert!(delivered(&[0x02, 1]), "the legacy datagram is delivered");
    }

    /// Regression test for #6606 at the network level: a large state GET
    /// whose body takes longer to cross one hop than any relay's
    /// `relay_deadline` (57 s at most). Every node's uplink is capped at
    /// 48 KiB/s, so a 3 MiB incompressible state needs about 64 s per hop.
    /// Before the fix every relay assembled the code-hash body within its
    /// deadline before forwarding, so the GET could only succeed when the
    /// requester asked the holder directly. Now relays pipe the body.
    ///
    /// The test also requires that some relay received a code-hash stream
    /// (whether it then piped or assembled it), so a run in which the
    /// requester reached a holder directly, or every hop used the legacy
    /// reply, does not count as passing. The counts are read from this
    /// simulation's own rings, so other tests in the process cannot add to
    /// them.
    ///
    /// The code module is padded to 256 KiB, so the holder streams it in reply
    /// to `FetchCode` and it takes about 5 s to cross a hop. The relay's own
    /// code fetch is therefore still arriving when the requester, a moment
    /// behind it on the body, asks the relay for the code, and the relay
    /// answers by piping a fork of its incoming code stream
    /// (`get::piped_code`). The test requires that this happened
    /// (`code_served_stream`), through real transport. With a small module
    /// the relay's fetch finishes first and the requester is served from the
    /// relay's code cache instead, which this assertion would not see.
    #[test]
    fn large_get_body_outlasting_relay_deadline_succeeds_through_relays_6606() {
        use crate::simulation::FaultConfig;
        const SEED: u64 = 0xDE1A_0008_FACE_B00C;
        const STATE_BYTES: usize = 3 << 20;
        const CAP_BYTES_PER_SEC: usize = 48 * 1024;
        let network = "large-get-relay-pipe-6606";
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        crate::config::GlobalRng::set_seed(SEED);
        let mut sim = rt.block_on(async {
            let mut sim = SimNetwork::new(network, 1, 6, 7, 3, 3, 2, SEED).await;
            sim.with_streaming_threshold(1024);
            sim
        });
        // The CI workflow sets FREENET_BACKOFF_BASE_SECS=5, which changes when
        // peers join and so which peers end up holding the code. With it, both
        // relays on the GET path already held the code and answered the
        // requester from their own store, so the fork path was never taken.
        // Pin the production base so the topology is the same everywhere.
        sim.with_connect_backoff_base(crate::ring::PeerConnectionBackoff::DEFAULT_BASE_INTERVAL);
        sim.with_fault_injection(
            FaultConfig::builder()
                .fixed_latency(Duration::from_millis(40))
                .build(),
        );
        for label in labels_in_order(&sim) {
            sim.with_node_total_bandwidth_limit(&label, CAP_BYTES_PER_SEC);
        }
        // Incompressible: wire zstd would shrink a repeating pattern to
        // nearly nothing and the body would cross every hop at once.
        let mut x: u64 = 0x5EED_6606 | 1;
        let mut state = Vec::with_capacity(STATE_BYTES + 8);
        while state.len() < STATE_BYTES {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            state.extend_from_slice(&x.to_le_bytes());
        }
        state.truncate(STATE_BYTES);
        // Valid WASM without debug sections: holders send code-hash replies
        // only for such code (`relay_send_found`), and the arbitrary bytes of
        // `create_test_contract` would make every hop use the legacy
        // `ResponseStreaming`, which relays already piped before #6606.
        // A custom section (not a debug one) pads the module to 256 KiB, so
        // it is streamed and its transfer outlasts the requester's lag behind
        // the relay.
        const PAD: usize = 256 * 1024;
        let mut module = vec![0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00];
        let name = b"pad";
        let section_len = 1 + name.len() + PAD;
        module.push(0x00);
        let mut n = section_len;
        loop {
            let byte = (n & 0x7f) as u8;
            n >>= 7;
            if n == 0 {
                module.push(byte);
                break;
            }
            module.push(byte | 0x80);
        }
        module.push(name.len() as u8);
        module.extend_from_slice(name);
        module.extend(std::iter::repeat_n(0xA5u8, PAD));
        assert!(crate::contract::wasm_is_valid_without_debug_sections(&module).is_ok());
        let contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            Arc::new(ContractCode::from(module)),
            Parameters::from(vec![0xB6]),
        )));
        let key = contract.key();
        let requester = NodeLabel::node(network, 5);
        let operations = vec![
            ScheduledOperation::new(
                NodeLabel::gateway(network, 0),
                SimOperation::Put {
                    contract,
                    state: state.clone(),
                    subscribe: false,
                },
            ),
            ScheduledOperation::new(
                requester.clone(),
                SimOperation::Get {
                    contract_id: *key.id(),
                    return_contract_code: false,
                    subscribe: false,
                },
            ),
        ];
        let result = sim.run_controlled_simulation(
            SEED,
            operations,
            Duration::from_secs(1500),
            Duration::from_secs(900),
        );
        // Per node, so tests sharing the process cannot add to them. Only
        // the GET produces code-hash streams, and a relay's count excludes
        // the originator's loopback, so `received > 0` means the body crossed
        // a relay rather than being served from a copy the PUT left at the
        // requester.
        let count = |pick: fn(&crate::ring::RelayCodeHashStreamCounts) -> u64| -> u64 {
            result
                .node_rings
                .values()
                .map(|ring| pick(&ring.relay_code_hash_streams))
                .sum()
        };
        let received = count(|c| c.received.load(std::sync::atomic::Ordering::Relaxed));
        let piped = count(|c| c.piped.load(std::sync::atomic::Ordering::Relaxed));
        let piping_relays = result
            .node_rings
            .values()
            .filter(|ring| {
                ring.relay_code_hash_streams
                    .piped
                    .load(std::sync::atomic::Ordering::Relaxed)
                    > 0
            })
            .count();
        let code_served_stream = count(|c| {
            c.code_served_stream
                .load(std::sync::atomic::Ordering::Relaxed)
        });
        let code_served_inline = count(|c| {
            c.code_served_inline
                .load(std::sync::atomic::Ordering::Relaxed)
        });
        let requester_retries = result.node_rings.get(&requester).map(|ring| {
            ring.relay_code_hash_streams
                .get_assembly_retries
                .load(std::sync::atomic::Ordering::Relaxed)
        });
        let got = result
            .node_storages
            .get(&requester)
            .and_then(|s| s.get_stored_state(&key))
            .map(|s| s.as_ref() == state.as_slice());
        assert!(
            received > 0,
            "a relay must receive a code-hash stream for this test to mean anything"
        );
        assert_eq!(
            got,
            Some(true),
            "the requester must receive the full state through relays (#6606)"
        );
        assert!(
            piped > 0,
            "the relays must have piped the body, not assembled it"
        );
        // A broken fork would still pass the checks above if the requester's
        // retry then got the code from the relay's cache, so the GET must also
        // have succeeded on its first code-hash attempt.
        assert_eq!(
            requester_retries,
            Some(0),
            "the requester's GET must not need an assembly retry"
        );
        assert!(
            code_served_stream > 0,
            "a relay must have served its upstream a fork of its own code stream \
             (piping relays: {piping_relays}, received: {received}, piped: {piped}, \
             served inline: {code_served_inline})"
        );
    }

    /// #6756 (a): a large streamed GET survives a relay link going silent
    /// mid-stream and completes via an alternative route.
    ///
    /// Deterministic 5-node topology (`G`, `O`, `A`, `M`, `H`):
    /// - `O` (`+0.49`) connects only to `{A, G}` (partitioned from `M` and `H`).
    /// - `A` (`+0.10`) connects to `{O, M, G}` (partitioned from `H`).
    /// - `M` (`-0.04`) and `H` (`+0.01`) are closest to `key_loc`; `M` PUTs a
    ///   1 MiB incompressible state with valid WASM code (which descends to `H`
    ///   and stops there, so GETs use the piped `ResponseCodeHashStreaming`
    ///   path).
    /// - `O`'s first GET routes to its closest neighbor `A` (`0.10 < 0.30`),
    ///   which forwards to `M` (`0.04 < 0.30`). After 256 KiB of QUIC data has
    ///   crossed `A <-> M`, that link permanently drops all QUIC datagrams,
    ///   cancelling `A`'s inbound stream and its piped stream to `O` while
    ///   `O <-> A` remains connected.
    /// - `O` must detect the cancelled stream, exclude `A` via
    ///   `first_hop_exclusions`, re-issue the GET through `G -> H`, and store
    ///   the full 1 MiB state.
    #[test]
    fn large_get_survives_mid_stream_relay_drop_6756() {
        use crate::simulation::{FaultConfig, Partition};
        const SEED: u64 = 0x6756_A000_0001;
        const STATE_BYTES: usize = 1 << 20;
        const CUT_AFTER_BYTES: u64 = 256 * 1024;
        const NETWORK: &str = "large-get-mid-stream-drop-6756";

        crate::config::GlobalRng::set_seed(SEED);

        // Incompressible payload so wire compression cannot shrink it below
        // CUT_AFTER_BYTES.
        let mut x: u64 = 0x5EED_6756 | 1;
        let mut state = Vec::with_capacity(STATE_BYTES + 8);
        while state.len() < STATE_BYTES {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            state.extend_from_slice(&x.to_le_bytes());
        }
        state.truncate(STATE_BYTES);

        // Valid WASM module without debug sections so holders answer with
        // `ResponseCodeHashStreaming` piped through relays (0.2.175 path).
        const PAD: usize = 128 * 1024;
        let mut module = vec![0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00];
        let name = b"pad";
        let section_len = 1 + name.len() + PAD;
        module.push(0x00);
        let mut n = section_len;
        loop {
            let byte = (n & 0x7f) as u8;
            n >>= 7;
            if n == 0 {
                module.push(byte);
                break;
            }
            module.push(byte | 0x80);
        }
        module.push(name.len() as u8);
        module.extend_from_slice(name);
        module.extend(std::iter::repeat_n(0xA7u8, PAD));
        assert!(crate::contract::wasm_is_valid_without_debug_sections(&module).is_ok());
        let contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            Arc::new(ContractCode::from(module)),
            Parameters::from(vec![0x56]),
        )));
        let key = contract.key();
        let key_loc = Location::from(&key).as_f64();
        let wrap = |v: f64| v.rem_euclid(1.0);

        let gw_locs = [wrap(key_loc - 0.30)];
        // 1 = Requester (O), 2 = RelayA (A), 3 = MidRelay (M), 4 = Holder (H)
        let node_locs = [
            wrap(key_loc + 0.49),
            wrap(key_loc + 0.10),
            wrap(key_loc - 0.04),
            wrap(key_loc + 0.01),
        ];

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (sim, gw, requester, relay_a, mid_relay, holder) = rt.block_on(async {
            let mut sim = SimNetwork::new_with_peer_locations(
                NETWORK, 10, 7, 6, 5, SEED, &gw_locs, &node_locs,
            )
            .await;
            sim.with_udp_connect();
            sim.enable_gateway_ack_version();
            sim.with_streaming_threshold(64 * 1024);
            sim.with_connect_backoff_base(Duration::from_secs(1));
            sim.with_controlled_op_interval(Duration::from_secs(30));
            sim.wait_for_join_convergence_before_ops(1.0, Duration::from_secs(120));

            let labels = labels_in_order(&sim);
            for label in &labels {
                sim.with_node_transport_quic(label, "prefer");
                sim.with_node_quic_data_percent(label, 100);
            }
            sim.with_quic_idle_timeout(Duration::from_secs(60));

            let gw = NodeLabel::gateway(NETWORK, 0);
            let requester = NodeLabel::node(NETWORK, 1);
            let relay_a = NodeLabel::node(NETWORK, 2);
            let mid_relay = NodeLabel::node(NETWORK, 3);
            let holder = NodeLabel::node(NETWORK, 4);

            // Prevent under-connected PUT forwarding from pushing the PUT past
            // MidRelay onto RelayA/Requester before the GET even runs.
            sim.with_node_relay_ready_connections(&holder, 2);
            sim.with_node_relay_ready_connections(&mid_relay, 2);
            sim.with_node_relay_ready_connections(&relay_a, 2);
            sim.with_node_relay_ready_connections(&gw, 2);

            let addr = |label: &NodeLabel| sim.node_address(label).expect("peer address");
            let (a_o, a_a, a_m, a_h) = (
                addr(&requester),
                addr(&relay_a),
                addr(&mid_relay),
                addr(&holder),
            );

            // Fix the graph: O connects only to {A, G}; A connects only to
            // {O, M, G} (not H).
            sim.with_fault_injection(
                FaultConfig::builder()
                    .fixed_latency(Duration::from_millis(20))
                    .partition(
                        Partition::new(
                            [a_o].into_iter().collect(),
                            [a_m, a_h].into_iter().collect(),
                        )
                        .permanent(0),
                    )
                    .partition(
                        Partition::new([a_a].into_iter().collect(), [a_h].into_iter().collect())
                            .permanent(0),
                    )
                    .build(),
            );
            sim.wait_for_links_before_ops(
                vec![
                    (requester.clone(), relay_a.clone()),
                    (requester.clone(), gw.clone()),
                    (relay_a.clone(), mid_relay.clone()),
                    (mid_relay.clone(), holder.clone()),
                    (gw.clone(), holder.clone()),
                ],
                Duration::from_secs(120),
            );
            // Silence the relay_a <-> mid_relay link mid-stream after 256 KiB.
            sim.drop_quic_datagrams_between_after(
                &relay_a,
                &mid_relay,
                Duration::ZERO,
                CUT_AFTER_BYTES,
            );
            (sim, gw, requester, relay_a, mid_relay, holder)
        });
        drop(rt);

        let warm_up = SimOperation::create_test_contract(0x6D);
        let operations = vec![
            // Warm up QUIC data paths before the large transfer.
            ScheduledOperation::new(
                mid_relay.clone(),
                SimOperation::Put {
                    contract: warm_up,
                    state: vec![1; 64],
                    subscribe: false,
                },
            ),
            // Originate PUT from MidRelay (-0.04) so it descends to Holder
            // (+0.01) and terminates there without touching RelayA or
            // Requester before the GET runs.
            ScheduledOperation::new(
                mid_relay.clone(),
                SimOperation::Put {
                    contract,
                    state: state.clone(),
                    subscribe: false,
                },
            ),
            ScheduledOperation::new(
                requester.clone(),
                SimOperation::Get {
                    contract_id: *key.id(),
                    return_contract_code: false,
                    subscribe: false,
                },
            ),
        ];

        let result = sim.run_controlled_simulation(
            SEED,
            operations,
            Duration::from_secs(450),
            Duration::from_secs(90),
        );
        assert!(
            result.turmoil_result.is_ok(),
            "simulation failed: {:?}",
            result.turmoil_result.err()
        );
        let requester_retries = result
            .node_rings
            .get(&requester)
            .map(|ring| {
                ring.relay_code_hash_streams
                    .get_assembly_retries
                    .load(std::sync::atomic::Ordering::Relaxed)
            })
            .unwrap_or(0);
        let relay_a_piped = result
            .node_rings
            .get(&relay_a)
            .map(|ring| {
                ring.relay_code_hash_streams
                    .piped
                    .load(std::sync::atomic::Ordering::Relaxed)
            })
            .unwrap_or(0);
        let gw_piped = result
            .node_rings
            .get(&gw)
            .map(|ring| {
                ring.relay_code_hash_streams
                    .piped
                    .load(std::sync::atomic::Ordering::Relaxed)
            })
            .unwrap_or(0);
        let holder_got = result
            .node_storages
            .get(&holder)
            .and_then(|s| s.get_stored_state(&key))
            .map(|s| s.as_ref() == state.as_slice());
        let got = result
            .node_storages
            .get(&requester)
            .and_then(|s| s.get_stored_state(&key))
            .map(|s| s.as_ref() == state.as_slice());

        assert_eq!(
            holder_got,
            Some(true),
            "premise: Holder must store the PUT state so the alternative G -> H route can serve it"
        );
        assert_eq!(
            relay_a_piped, 1,
            "first GET attempt must stream through RelayA once before the cut without re-piping it \
             (relay_a_piped={relay_a_piped}, gw_piped={gw_piped}, mid_relay={mid_relay:?})"
        );
        assert_eq!(
            requester_retries, 1,
            "mid-stream relay drop must trigger one stream-assembly recovery retry on requester \
             (requester_retries={requester_retries}, relay_a_piped={relay_a_piped}, gw_piped={gw_piped})"
        );
        assert!(
            gw_piped >= 1,
            "recovery retry must switch to alternative route via gateway instead of stalling on RelayA \
             (gw_piped={gw_piped}, relay_a_piped={relay_a_piped}, requester_retries={requester_retries})"
        );
        assert_eq!(
            got,
            Some(true),
            "requester must receive the full 1 MiB state via the alternative route after RelayA's mid-stream drop"
        );
    }

    #[tokio::test]
    async fn new_with_peer_locations_places_gateways_and_nodes_deterministically() {
        let ring_dist = |a: f64, b: f64| {
            let d = (a - b).abs();
            d.min(1.0 - d)
        };
        let gw_targets = [0.10, 0.60];
        let node_targets = [0.10, 0.35, 0.85];

        let sim_a = SimNetwork::new_with_peer_locations(
            "peer-locs-a",
            10,
            7,
            6,
            4,
            0x1111,
            &gw_targets,
            &node_targets,
        )
        .await;
        let sim_b = SimNetwork::new_with_peer_locations(
            "peer-locs-b",
            10,
            7,
            6,
            4,
            0x9999,
            &gw_targets,
            &node_targets,
        )
        .await;

        let locs_a = sim_a.get_peer_locations();
        let locs_b = sim_b.get_peer_locations();
        assert_eq!(locs_a.len(), gw_targets.len() + node_targets.len());
        assert_eq!(
            locs_a, locs_b,
            "peer locations must be independent of the simulation seed"
        );

        let all_targets: Vec<f64> = gw_targets.into_iter().chain(node_targets).collect();
        for (idx, (&achieved, &target)) in locs_a.iter().zip(all_targets.iter()).enumerate() {
            assert!(
                ring_dist(achieved, target) < 1e-3,
                "peer {idx}: achieved location {achieved} too far from target {target}"
            );
        }

        // Single-pass port allocation keeps addresses distinct even when a
        // gateway and a regular node share the exact same target (0.10).
        let addrs_a: HashSet<SocketAddr> = sim_a.all_node_addresses().values().copied().collect();
        assert_eq!(
            addrs_a.len(),
            all_targets.len(),
            "all gateways and nodes must receive distinct addresses"
        );
        let addrs_b: HashSet<SocketAddr> = sim_b.all_node_addresses().values().copied().collect();
        assert_eq!(addrs_a, addrs_b);
    }

    #[tokio::test]
    #[should_panic(expected = "should have at least one gateway")]
    async fn new_with_peer_locations_panics_without_gateways() {
        let _ =
            SimNetwork::new_with_peer_locations("peer-locs-no-gw", 10, 7, 6, 4, 1, &[], &[0.25])
                .await;
    }

    #[tokio::test]
    #[should_panic(expected = "should have at least one node")]
    async fn new_with_peer_locations_panics_without_nodes() {
        let _ =
            SimNetwork::new_with_peer_locations("peer-locs-no-nodes", 10, 7, 6, 4, 1, &[0.25], &[])
                .await;
    }
}
