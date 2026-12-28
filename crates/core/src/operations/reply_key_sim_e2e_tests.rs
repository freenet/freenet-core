//! Simulation coverage for a neighbour that answers a request with a different
//! contract key than the one requested.
//!
//! In each scenario `reply_key_fault_injection` makes some nodes answer the
//! contract under test with another contract's key, while the gateway holds
//! the contract. The requester must end up with the requested contract, and
//! nothing may be hosted, subscribed or stored under the substituted key.
//!
//! The module name carries `sim_e2e_tests` so the simulation job's filter
//! (`test(sim_e2e_tests)`) selects these.

// Event logs are filtered for the few variants a scenario reads; naming every
// other `EventKind` would only restate "not this one".
#![allow(clippy::wildcard_enum_match_arm)]

use std::time::Duration;

use freenet_stdlib::prelude::{ContractInstanceId, ContractKey};

use crate::node::testing_impl::{
    ControlledSimulationResult, NodeLabel, ScheduledOperation, SimNetwork, SimOperation,
};
use crate::operations::reply_key_fault_injection::seam;
use crate::tracing::event_kind::{EventKind, GetEvent, GetTerminalOutcome};

const NODES: usize = 4;

/// Above this many bytes a state is streamed.
const STREAMING_THRESHOLD: usize = 64 * 1024;

/// Shape of one simulated network: how many nodes, how connected, and which
/// of them answer with another key. Node 1 is always the requester.
struct Topo {
    nodes: usize,
    max_connections: usize,
    min_connections: usize,
    mismatch_nodes: Vec<usize>,
    /// Payloads above this many bytes are streamed (off in every simulation
    /// unless set).
    streaming_threshold: Option<usize>,
    /// Also apply the rule to the gateway, so a reply from whichever node
    /// answers passes through it (control runs).
    gateway_rule: bool,
}

impl Topo {
    /// [`Self::direct`] with the rule on every node that can answer. For
    /// control runs whose rule leaves the key naming the requested contract.
    fn control() -> Self {
        Self {
            gateway_rule: true,
            ..Self::direct()
        }
    }

    /// Everyone is connected to everyone; nodes 2..=4 answer with another key.
    /// `min_connections: NODES` matches the full-mesh degree (1 gateway +
    /// `NODES` peers -> at most `NODES` neighbors per node) so topology swaps
    /// do not drop an existing peer without a replacement in this 5-node mesh.
    fn direct() -> Self {
        Self {
            nodes: NODES,
            max_connections: 10,
            min_connections: NODES,
            mismatch_nodes: (2..=NODES).collect(),
            streaming_threshold: None,
            gateway_rule: false,
        }
    }
}

/// Per-thread simulation state, as `crates/core/tests/simulation_integration.rs`
/// resets it before every simulation.
fn reset_simulation_state(seed: u64) {
    use crate::config::{
        GlobalRng, GlobalSimulationTime, GlobalTestMetrics, SimulationTransportOpt,
    };

    GlobalRng::set_seed(seed);
    const BASE_EPOCH_MS: u64 = 1577836800000;
    const RANGE_MS: u64 = 5 * 365 * 24 * 60 * 60 * 1000;
    GlobalSimulationTime::set_time_ms(BASE_EPOCH_MS + (seed % RANGE_MS));
    GlobalTestMetrics::reset();
    SimulationTransportOpt::disable();
    crate::contract::clear_crdt_contracts();
    crate::client_events::RequestId::reset_counter();
    crate::client_events::ClientId::reset_counter();
    crate::contract::reset_event_id_counter();
    crate::node::reset_channel_id_counter();
    crate::transport::StreamId::reset_counter();
    crate::transport::reset_nonce_counter();
    crate::test_utils::reset_global_node_index();
}

struct Scenario {
    result: ControlledSimulationResult,
    logs: Vec<crate::tracing::NetLogMessage>,
    network: String,
    requested: ContractKey,
    claimed: ContractKey,
    mismatch_nodes: Vec<std::net::SocketAddr>,
    nodes: usize,
    requester_addr: std::net::SocketAddr,
}

impl Scenario {
    /// Route events the requester recorded against the mismatching neighbours
    /// for the requested contract, as (is_success, op_type).
    fn mismatch_node_route_outcomes(&self) -> Vec<bool> {
        let location = crate::ring::Location::from(self.requested.id());
        self.logs
            .iter()
            .filter_map(|l| match &l.kind {
                EventKind::Route(re)
                    if re.contract_location == location
                        && re
                            .peer
                            .socket_addr()
                            .is_some_and(|a| self.mismatch_nodes.contains(&a)) =>
                {
                    l.kind.route_outcome_is_success()
                }
                _ => None,
            })
            .collect()
    }

    /// A mismatching neighbour that answered with another key is never credited
    /// with a route success for the contract.
    /// No correct node put the claimed key on the wire.
    fn assert_no_other_node_forwarded_the_claimed_key(&self) {
        assert_eq!(
            seam::claimed_key_forwarded(self.requested.id()),
            0,
            "a correct node passed a reply carrying the claimed key to its upstream"
        );
    }

    fn assert_mismatch_nodes_get_no_route_success(&self) {
        self.assert_no_other_node_forwarded_the_claimed_key();
        // An accepted wrong-key reply is reported against the key the reply NAMES, so no
        // route event for the claimed contract may exist at all.
        let claimed_location = crate::ring::Location::from(self.claimed.id());
        let recorded_for_claimed: Vec<_> = self
            .logs
            .iter()
            .filter_map(|l| match &l.kind {
                EventKind::Route(re) if re.contract_location == claimed_location => {
                    Some((l.peer_id.socket_addr(), re.op_type))
                }
                _ => None,
            })
            .collect();
        assert!(
            recorded_for_claimed.is_empty(),
            "a route outcome was recorded for the key a mismatching neighbour claimed: \
             {recorded_for_claimed:?}"
        );
        let outcomes = self.mismatch_node_route_outcomes();
        assert!(
            !outcomes.iter().any(|ok| *ok),
            "a neighbour that answered with another key was credited with a route success: {outcomes:?}"
        );
    }

    /// Distinct PUT attempts (transactions) the requester originated for the
    /// requested contract. A refused reply makes the driver try again, so a
    /// run in which the first reply was accepted has exactly one.
    fn requester_put_attempts(&self) -> usize {
        let mut txs: Vec<_> = self
            .logs
            .iter()
            .filter_map(|l| match &l.kind {
                EventKind::Put(crate::tracing::event_kind::PutEvent::Request {
                    id,
                    requester,
                    key,
                    ..
                }) if key.id() == self.requested.id()
                    && requester.socket_addr() == Some(self.requester_addr) =>
                {
                    Some(*id)
                }
                _ => None,
            })
            .collect();
        txs.sort();
        txs.dedup();
        txs.len()
    }

    /// No correct node ever sends a PUT response for the claimed key: a relay
    /// that received a mismatching reply answers upstream as the storer, with its
    /// own (requested) key.
    fn assert_other_nodes_never_answer_for_claimed_key(&self) {
        for l in &self.logs {
            if let EventKind::Put(crate::tracing::event_kind::PutEvent::ResponseSent {
                key, ..
            }) = &l.kind
            {
                let sender = l.peer_id.socket_addr();
                if self.mismatch_nodes.contains(&sender) {
                    continue;
                }
                assert_ne!(
                    key.id(),
                    self.claimed.id(),
                    "a correct node answered a PUT for the key a mismatching neighbour claimed"
                );
            }
        }
    }

    /// The requester has no direct connection to a mismatching node, so every
    /// request that reaches one is forwarded by a correct relay.
    fn assert_requester_is_not_adjacent_to_a_mismatch_node(&self) {
        let ring = self.result.node_rings.get(&self.requester()).expect("ring");
        let connected = ring.connection_manager.connected_peer_addrs();
        assert!(
            !connected.iter().any(|a| self.mismatch_nodes.contains(a)),
            "precondition: the requester must reach the mismatching node through a relay; \
             connected to {connected:?}, mismatch_nodes {:?}",
            self.mismatch_nodes
        );
    }

    /// `label`'s node recorded a reply for another key as a definite routing
    /// failure for this operation type (a `NotFound` label for an unproven
    /// contract would count as untrained instead).
    fn assert_wrong_reply_labelled_by(
        &self,
        op: crate::node::network_status::OpType,
        label: &NodeLabel,
    ) {
        let counted = self
            .result
            .node_rings
            .get(label)
            .map_or(0, |ring| ring.wrong_reply_route_failure_count(op));
        assert!(
            counted >= 1,
            "{label:?} must record a {op:?} reply for another key as a routing failure"
        );
    }

    /// A forwarding node (neither the requester nor a mismatching node)
    /// recorded the failure, and the requester did not: it received the
    /// relay's own answer, not the mismatching reply.
    fn assert_wrong_reply_labelled_by_a_relay(&self, op: crate::node::network_status::OpType) {
        let requester = self.requester();
        let relay_counts: Vec<(NodeLabel, u64)> = self
            .result
            .node_rings
            .iter()
            .filter(|(label, ring)| {
                **label != requester
                    && !ring
                        .connection_manager
                        .get_own_addr()
                        .is_some_and(|a| self.mismatch_nodes.contains(&a))
            })
            .map(|(label, ring)| (label.clone(), ring.wrong_reply_route_failure_count(op)))
            .collect();
        assert!(
            relay_counts.iter().any(|(_, n)| *n >= 1),
            "a forwarding node must record a {op:?} reply for another key as a routing \
             failure: {relay_counts:?}"
        );
        assert_eq!(
            self.result
                .node_rings
                .get(&requester)
                .map_or(0, |ring| ring.wrong_reply_route_failure_count(op)),
            0,
            "the requester received the relay's answer, not the mismatching reply"
        );
    }

    /// The correct gateway holds the contract's state: the PUT reached an
    /// correct node, not only the requester's own store.
    fn gateway_stored_requested(&self) -> bool {
        self.result
            .node_storages
            .get(&NodeLabel::gateway(&self.network, 0))
            .and_then(|st| st.get_stored_state(&self.requested))
            .is_some()
    }

    fn requester(&self) -> NodeLabel {
        NodeLabel::node(&self.network, 1)
    }

    fn every_label(&self) -> Vec<NodeLabel> {
        let mut labels = vec![NodeLabel::gateway(&self.network, 0)];
        labels.extend((1..=self.nodes).map(|n| NodeLabel::node(&self.network, n)));
        labels
    }

    /// Nothing is hosted, subscribed or stored anywhere under the claimed key.
    fn assert_nothing_under_claimed_key(&self) {
        for label in self.every_label() {
            assert!(
                !self.result.is_node_hosting(&label, &self.claimed),
                "{label:?} hosts the key a mismatching neighbour claimed"
            );
            if let Some(storage) = self.result.node_storages.get(&label) {
                assert!(
                    storage.get_stored_state(&self.claimed).is_none(),
                    "{label:?} stored state under the key a mismatching neighbour claimed"
                );
            }
            if let Some(ring) = self.result.node_rings.get(&label) {
                assert!(
                    !ring.is_subscribed(&self.claimed) && !ring.is_receiving_updates(&self.claimed),
                    "{label:?} holds a subscription under the claimed key"
                );
            }
        }
    }

    /// Client GET outcomes for the requested contract.
    fn client_get_outcomes(&self) -> Vec<GetTerminalOutcome> {
        self.logs
            .iter()
            .filter_map(|log| match &log.kind {
                EventKind::Get(GetEvent::ClientTerminal {
                    outcome,
                    is_sub_op: false,
                    instance_id,
                    ..
                }) if instance_id == self.requested.id() => Some(*outcome),
                _ => None,
            })
            .collect()
    }
}

/// Run `operations` on a gateway plus [`NODES`] nodes in which every node but
/// the requester (node 1) answers `requested` with `claimed`.
fn run(
    tag: &str,
    seed: u64,
    topo: &Topo,
    requested: ContractKey,
    claimed: ContractKey,
    operations: impl FnOnce(&str) -> Vec<ScheduledOperation>,
) -> Scenario {
    reset_simulation_state(seed);
    let network = format!("reply-key-{tag}-{seed:x}");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let mut sim = rt.block_on(async {
        SimNetwork::new(
            &network,
            1,
            topo.nodes,
            7,
            3,
            topo.max_connections,
            topo.min_connections,
            seed,
        )
        .await
    });
    sim.use_mock_wasm = true;
    if let Some(threshold) = topo.streaming_threshold {
        sim.with_streaming_threshold(threshold);
    }
    sim.wait_for_join_convergence_before_ops(1.0, Duration::from_secs(120));
    sim.with_controlled_op_interval(Duration::from_secs(2));

    let sim_requester_addr = sim
        .node_address(&NodeLabel::node(&network, 1))
        .expect("requester has an address");
    let mut mismatch_nodes = Vec::new();
    for &n in &topo.mismatch_nodes {
        let addr = sim
            .node_address(&NodeLabel::node(&network, n))
            .expect("node has an address");
        seam::answer_with_other_key(addr, *requested.id(), claimed);
        mismatch_nodes.push(addr);
    }
    if topo.gateway_rule {
        let addr = sim
            .node_address(&NodeLabel::gateway(&network, 0))
            .expect("gateway has an address");
        seam::answer_with_other_key(addr, *requested.id(), claimed);
    }

    let ops = operations(&network);
    let logs_handle = sim.event_logs_handle();
    let result =
        sim.run_controlled_simulation(seed, ops, Duration::from_secs(400), Duration::from_secs(60));
    assert!(
        result.turmoil_result.is_ok(),
        "[{network}] simulation must complete: {:?}",
        result.turmoil_result.err()
    );
    let logs = rt.block_on(async { logs_handle.lock().await.clone() });
    Scenario {
        result,
        logs,
        network,
        requested,
        claimed,
        mismatch_nodes,
        nodes: topo.nodes,
        requester_addr: sim_requester_addr,
    }
}

fn contract_pair(requested_seed: u8) -> (freenet_stdlib::prelude::ContractContainer, ContractKey) {
    let requested = SimOperation::create_test_contract(requested_seed);
    let claimed = SimOperation::create_test_contract(requested_seed.wrapping_add(0x40)).key();
    (requested, claimed)
}

fn get_ops(
    holders: &[usize],
    network: &str,
    contract: freenet_stdlib::prelude::ContractContainer,
    state: Vec<u8>,
) -> Vec<ScheduledOperation> {
    let id: ContractInstanceId = *contract.key().id();
    let mut ops = seed_gateway_and(holders, network, &contract, &state);
    ops.push(ScheduledOperation::new(
        NodeLabel::node(network, 1),
        SimOperation::Get {
            contract_id: id,
            return_contract_code: true,
            subscribe: false,
        },
    ));
    ops
}

/// The gateway (correct) and every mismatching node hold a demandless hosted copy (a subscribed seed would broadcast it to the requester, which would then answer its own GET), so a
/// mismatching node has a body to answer with. The requester does not.
fn seed_gateway_and(
    holders: &[usize],
    network: &str,
    contract: &freenet_stdlib::prelude::ContractContainer,
    state: &[u8],
) -> Vec<ScheduledOperation> {
    let mut ops = vec![ScheduledOperation::new(
        NodeLabel::gateway(network, 0),
        SimOperation::SeedDemandlessCopy {
            contract: contract.clone(),
            state: state.to_vec(),
        },
    )];
    ops.extend(holders.iter().map(|&n| {
        ScheduledOperation::new(
            NodeLabel::node(network, n),
            SimOperation::SeedDemandlessCopy {
                contract: contract.clone(),
                state: state.to_vec(),
            },
        )
    }));
    ops
}

/// `by_requester`: the requester asked the mismatching node itself (direct
/// topology), so it records the failure; otherwise a relay does.
fn assert_get_recovered(s: &Scenario, by_requester: bool) {
    assert!(
        seam::replies_rewritten(s.requested.id()) > 0,
        "precondition: a mismatching neighbour must have answered, or this run proves nothing"
    );
    assert!(
        seam::replies_refused(s.requested.id()) > 0,
        "a node must have refused a reply for another key at the shared comparison"
    );
    let requester = s.requester();
    let stored = s
        .result
        .node_storages
        .get(&requester)
        .and_then(|st| st.get_stored_state(&s.requested));
    assert!(
        stored.is_some(),
        "the requester must obtain the requested contract from the correct candidate; \
         client GET outcomes: {:?}",
        s.client_get_outcomes()
    );
    assert!(
        s.client_get_outcomes()
            .iter()
            .all(|o| matches!(o, GetTerminalOutcome::Success)),
        "the client GET must succeed: {:?}",
        s.client_get_outcomes()
    );
    // A retry never re-asks a neighbour that already answered for another
    // key while a correct candidate exists: every mismatch_node answered at most once.
    for mismatch_node in &s.mismatch_nodes {
        let n: usize = [seam::GET_RESPONSE, seam::GET_STREAMING]
            .iter()
            .map(|v| {
                seam::replies_rewritten_between(
                    s.requested.id(),
                    v,
                    *mismatch_node,
                    s.requester_addr,
                )
            })
            .sum();
        assert!(
            n <= 1,
            "a GET re-asked {mismatch_node} after it answered for another key ({n} mismatching replies)"
        );
    }
    if by_requester {
        s.assert_wrong_reply_labelled_by(crate::node::network_status::OpType::Get, &requester);
    } else {
        s.assert_wrong_reply_labelled_by_a_relay(crate::node::network_status::OpType::Get);
    }
    s.assert_nothing_under_claimed_key();
    s.assert_mismatch_nodes_get_no_route_success();
}

/// An inline Found for another key is a failed attempt: the requester asks the
/// next candidate and succeeds.
#[test_log::test]
fn get_inline_found_for_another_key_advances_to_the_matching_candidate() {
    const SEED: u64 = 0x6880_0001_0001;
    let (contract, claimed) = contract_pair(0xA1);
    let requested = contract.key();
    seam::clear(requested.id());
    let s = run(
        "get-inline",
        SEED,
        &Topo::direct(),
        requested,
        claimed,
        |network| {
            get_ops(
                &Topo::direct().mismatch_nodes,
                network,
                contract,
                SimOperation::create_test_state(0xA1),
            )
        },
    );
    assert_get_recovered(&s, true);
    seam::clear(requested.id());
}

/// The same with a state large enough to be answered as a stream.
#[test_log::test]
fn get_streaming_header_for_another_key_advances_to_the_matching_candidate() {
    const SEED: u64 = 0x6880_0001_0002;
    let (contract, claimed) = contract_pair(0xA2);
    let requested = contract.key();
    seam::clear(requested.id());
    let s = run(
        "get-stream",
        SEED,
        &Topo {
            streaming_threshold: Some(STREAMING_THRESHOLD),
            ..Topo::direct()
        },
        requested,
        claimed,
        |network| {
            get_ops(
                &Topo::direct().mismatch_nodes,
                network,
                contract,
                SimOperation::create_large_state(300 * 1024, 0xA2),
            )
        },
    );
    assert!(
        seam::replies_rewritten_as(requested.id(), seam::GET_STREAMING) >= 1,
        "precondition: a mismatching streaming GET header must have been sent"
    );
    assert!(
        seam::embedded_rewritten_as(requested.id(), seam::GET_STREAMING) >= 1,
        "the header copy in the stream's first fragment must carry the same key as the \
         header message"
    );
    assert_get_recovered(&s, true);
    seam::clear(requested.id());
}

/// A `Subscribed` for another key is a failed attempt: the requester ends up
/// subscribed to the requested contract through the correct candidate, and no
/// lease, interest or body fetch exists under the claimed key.
#[test_log::test]
fn subscribe_reply_for_another_key_advances_to_the_matching_candidate() {
    // The contract id decides which peer the requester asks first; this one
    // reaches a mismatching neighbour before the correct gateway (checked by the
    // precondition below, so a topology change fails loudly).
    const SEED: u64 = 0x6880_0001_0003;
    const CONTRACT_SEED: u8 = 0x02;
    let (contract, claimed) = contract_pair(CONTRACT_SEED);
    let requested = contract.key();
    seam::clear(requested.id());
    let s = run(
        "subscribe",
        SEED,
        &Topo::direct(),
        requested,
        claimed,
        |network| {
            let mut ops = seed_gateway_and(
                &Topo::direct().mismatch_nodes,
                network,
                &contract,
                &SimOperation::create_test_state(CONTRACT_SEED),
            );
            // SUBSCRIBE is refused without the contract code cached locally, so the
            // requester holds the code and state in plain storage (not hosted,
            // not subscribed) and the subscription goes to the network.
            ops.insert(
                0,
                ScheduledOperation::new(
                    NodeLabel::node(network, 1),
                    SimOperation::SeedContract {
                        contract: contract.clone(),
                        state: SimOperation::create_test_state(CONTRACT_SEED),
                    },
                ),
            );
            ops.push(ScheduledOperation::new(
                NodeLabel::node(network, 1),
                SimOperation::Subscribe {
                    contract_id: *contract.key().id(),
                },
            ));
            ops
        },
    );
    assert!(
        seam::replies_rewritten(requested.id()) > 0,
        "precondition: a mismatching neighbour must have answered"
    );
    assert!(
        seam::replies_refused(requested.id()) > 0,
        "a node must have refused a reply for another key at the shared comparison"
    );
    let ring = s
        .result
        .node_rings
        .get(&s.requester())
        .expect("requester ring");
    assert!(
        ring.is_subscribed(&requested) || ring.is_receiving_updates(&requested),
        "the requester must end up subscribed to the requested contract"
    );
    s.assert_wrong_reply_labelled_by(
        crate::node::network_status::OpType::Subscribe,
        &s.requester(),
    );
    s.assert_nothing_under_claimed_key();
    s.assert_mismatch_nodes_get_no_route_success();
    seam::clear(requested.id());
}

/// A stored-reply for another key is a failed attempt: nothing is hosted,
/// subscribed or stored under the claimed key, and the requester holds the
/// contract it PUT.
#[test_log::test]
fn put_reply_for_another_key_is_not_accepted() {
    const SEED: u64 = 0x6880_0001_0004;
    let (contract, claimed) = contract_pair(0xA4);
    let requested = contract.key();
    seam::clear(requested.id());
    let s = run(
        "put",
        SEED,
        &Topo::direct(),
        requested,
        claimed,
        |network| {
            vec![ScheduledOperation::new(
                NodeLabel::node(network, 1),
                SimOperation::Put {
                    state: SimOperation::create_test_state(0xA4),
                    contract: contract.clone(),
                    subscribe: true,
                },
            )]
        },
    );
    assert!(
        seam::replies_rewritten(requested.id()) > 0,
        "precondition: a mismatching neighbour must have answered"
    );
    assert!(
        seam::replies_refused(requested.id()) > 0,
        "a node must have refused a reply for another key at the shared comparison"
    );
    let stored = s
        .result
        .node_storages
        .get(&s.requester())
        .and_then(|st| st.get_stored_state(&requested));
    assert!(stored.is_some(), "the requester holds the contract it PUT");
    // Every non-requester node but the gateway mismatches, so the PUT only
    // completes by recovering through the correct gateway, and each mismatch_node is
    // asked at most once on the way (the answering hop is excluded from the
    // next first-hop pick).
    assert!(
        s.gateway_stored_requested(),
        "the PUT must recover through the correct gateway"
    );
    let mut answered_requester = 0;
    for mismatch_node in &s.mismatch_nodes {
        let n = seam::replies_rewritten_between(
            requested.id(),
            seam::PUT_RESPONSE,
            *mismatch_node,
            s.requester_addr,
        );
        assert!(
            n <= 1,
            "{mismatch_node} was asked as first hop {n} times and answered for another key each time"
        );
        answered_requester += n;
    }
    assert!(
        answered_requester >= 1,
        "precondition: a mismatching first hop must have answered the requester directly"
    );
    assert!(
        s.requester_put_attempts() >= 2,
        "a reply for another key must count as a failed attempt and be retried, \
         but the requester made {} attempt(s)",
        s.requester_put_attempts()
    );
    s.assert_wrong_reply_labelled_by(crate::node::network_status::OpType::Put, &s.requester());
    s.assert_other_nodes_never_answer_for_claimed_key();
    s.assert_nothing_under_claimed_key();
    s.assert_mismatch_nodes_get_no_route_success();
    seam::clear(requested.id());
}

// ---------------------------------------------------------------------------
// Relay forwarding: the mismatching node is reached through a correct relay.
// ---------------------------------------------------------------------------

/// Six nodes, each connected to at most three others, one mismatching node
/// (node `mismatch_node`) that holds the contract and answers with another key. The
/// gateway holds it. The requester must not be adjacent to the mismatching node,
/// so a request that reaches it is forwarded by a correct relay, which must
/// treat the mismatching reply as a failed attempt.
///
/// At max 3 with native gateway joins node 6 never joins the ring (#6599);
/// the tests built on this shape do not use it.
fn relay_topo(mismatch_node: usize) -> Topo {
    Topo {
        nodes: 6,
        max_connections: 3,
        min_connections: 2,
        mismatch_nodes: vec![mismatch_node],
        streaming_threshold: None,
        gateway_rule: false,
    }
}

#[test_log::test]
fn relay_subscribe_forwarding_to_a_mismatching_hop_does_not_subscribe_under_its_key() {
    // The seed and the mismatching node's index are chosen so that the request
    // reaches it through a relay (checked by the preconditions below).
    // Re-chosen when simulations began connecting natively by default: the
    // native mesh differs, and 0x0688_0000_2003 with node 6 put the requester
    // next to the mismatching node.
    // Node 6 never joins at this max_connections (#6599); this test does not use it.
    let seed: u64 = 0x0688_0000_2005;
    let mismatch_node: usize = 3;
    let topo = relay_topo(mismatch_node);
    let (contract, claimed) = contract_pair(0xB1);
    let requested = contract.key();
    seam::clear(requested.id());
    let s = run("relay-sub", seed, &topo, requested, claimed, |network| {
        let mut ops = seed_gateway_and(
            &topo.mismatch_nodes,
            network,
            &contract,
            &SimOperation::create_test_state(0xB1),
        );
        ops.insert(
            0,
            ScheduledOperation::new(
                NodeLabel::node(network, 1),
                SimOperation::SeedContract {
                    contract: contract.clone(),
                    state: SimOperation::create_test_state(0xB1),
                },
            ),
        );
        ops.push(ScheduledOperation::new(
            NodeLabel::node(network, 1),
            SimOperation::Subscribe {
                contract_id: *contract.key().id(),
            },
        ));
        ops
    });
    assert!(
        seam::replies_rewritten(requested.id()) > 0,
        "precondition: the mismatching node must have answered"
    );
    s.assert_requester_is_not_adjacent_to_a_mismatch_node();
    s.assert_wrong_reply_labelled_by_a_relay(crate::node::network_status::OpType::Subscribe);
    s.assert_nothing_under_claimed_key();
    s.assert_mismatch_nodes_get_no_route_success();
    seam::clear(requested.id());
}

#[test_log::test]
fn relay_get_forwarding_to_a_mismatching_hop_is_a_failed_attempt() {
    // The seed and the mismatching node's index are chosen so that the request
    // reaches it through a relay (checked by the preconditions below).
    let seed: u64 = 0x6880_0002_0003;
    let mismatch_node: usize = 7;
    // Ten nodes at max 7: room for every joiner (at 3 the last joiner never
    // got in, #6599; the join barrier is asserted below) while the requester
    // still has fewer neighbours than peers. One slot per peer (max 11) made
    // the mesh complete after #6576, so the requester was adjacent to every
    // node. Swept after #6618 (seeds 0x..0003 to 0x..000A, mismatching node 5
    // to 10): every node joined in 46 of 48 runs at max 7 and 31 of 48 at 6,
    // and 6 and 4 runs met every precondition. This pair passes at both. In
    // most other runs the requester met the mismatching node directly or the
    // GET found the gateway's copy first; NotFound runs had the gateway's
    // copy, the only correct one, 5th to 10th nearest the key, off the
    // greedy route.
    let topo = Topo {
        nodes: 10,
        max_connections: 7,
        ..relay_topo(mismatch_node)
    };
    let (contract, claimed) = contract_pair(0xB2);
    let requested = contract.key();
    seam::clear(requested.id());
    let s = run("relay-get", seed, &topo, requested, claimed, |network| {
        get_ops(
            &topo.mismatch_nodes,
            network,
            contract,
            SimOperation::create_test_state(0xB2),
        )
    });
    assert!(
        seam::replies_rewritten(requested.id()) > 0,
        "precondition: the mismatching node must have answered"
    );
    let join = s
        .result
        .join_convergence
        .as_ref()
        .expect("join barrier set");
    assert!(
        join.reached,
        "precondition: every node joined before the GET ({join:?})"
    );
    s.assert_requester_is_not_adjacent_to_a_mismatch_node();
    assert_get_recovered(&s, false);
    seam::clear(requested.id());
}

#[test_log::test]
fn relay_put_forwarding_to_a_mismatching_hop_is_answered_as_the_storer() {
    // The seed and the mismatching node's index are chosen so that the request
    // reaches it through a relay (checked by the preconditions below).
    // Re-chosen when simulations began connecting natively by default: the
    // native mesh differs, and 0x0688_0000_2003 with node 6 put the requester
    // next to the mismatching node.
    // Node 6 never joins at this max_connections (#6599); this test does not use it.
    let seed: u64 = 0x0688_0000_2004;
    let mismatch_node: usize = 3;
    let topo = relay_topo(mismatch_node);
    let (contract, claimed) = contract_pair(0x66);
    let requested = contract.key();
    seam::clear(requested.id());
    let s = run("relay-put", seed, &topo, requested, claimed, |network| {
        vec![ScheduledOperation::new(
            NodeLabel::node(network, 1),
            SimOperation::Put {
                state: SimOperation::create_test_state(0x66),
                contract: contract.clone(),
                subscribe: false,
            },
        )]
    });
    assert!(
        seam::replies_rewritten(requested.id()) > 0,
        "precondition: the mismatching node must have answered"
    );
    s.assert_requester_is_not_adjacent_to_a_mismatch_node();
    // The mismatching reply must be a PUT reply (not only a probe reply), received by an
    // correct relay, which answers as the storer instead of passing it on.
    assert!(
        seam::replies_rewritten_as(requested.id(), seam::PUT_RESPONSE) >= 1,
        "precondition: a mismatching PUT Response must have reached a correct relay"
    );
    assert_eq!(
        s.requester_put_attempts(),
        1,
        "the relay answers as the storer, so the originator needs exactly one attempt"
    );
    assert!(
        seam::replies_refused(requested.id()) >= 1,
        "the relay must have refused the mismatching reply at the shared comparison"
    );
    s.assert_wrong_reply_labelled_by_a_relay(crate::node::network_status::OpType::Put);
    s.assert_other_nodes_never_answer_for_claimed_key();
    s.assert_nothing_under_claimed_key();
    s.assert_mismatch_nodes_get_no_route_success();
    seam::clear(requested.id());
}

/// The same through the streaming relay path: a state above the streaming
/// threshold, so the mismatching reply is a streaming-path PUT reply.
#[test_log::test]
fn relay_streaming_put_forwarding_to_a_mismatching_hop_is_answered_as_the_storer() {
    // Re-chosen when simulations began connecting natively by default: the
    // native mesh differs, and the earlier seeds either put the requester
    // next to the mismatching node or never routed the request through it.
    // Node 6 never joins at this max_connections (#6599); this test does not use it.
    let seed: u64 = 0x0688_0000_2008;
    let mismatch_node: usize = 3;
    let topo = Topo {
        streaming_threshold: Some(STREAMING_THRESHOLD),
        ..relay_topo(mismatch_node)
    };
    let (contract, claimed) = contract_pair(0x75);
    let requested = contract.key();
    seam::clear(requested.id());
    let s = run(
        "relay-put-stream",
        seed,
        &topo,
        requested,
        claimed,
        |network| {
            vec![ScheduledOperation::new(
                NodeLabel::node(network, 1),
                SimOperation::Put {
                    state: SimOperation::create_large_state(300 * 1024, 0x75),
                    contract: contract.clone(),
                    subscribe: false,
                },
            )]
        },
    );
    s.assert_requester_is_not_adjacent_to_a_mismatch_node();
    assert!(
        seam::replies_rewritten(requested.id()) >= 1,
        "precondition: the mismatching node must have answered"
    );
    // The streaming relay's own arm acted on the reply (counted at that arm,
    // not at the shared comparison every site uses), and the originator needed
    // one attempt because the relay answered as the storer.
    assert!(
        seam::refused_at(requested.id(), seam::SITE_PUT_STREAMING_RELAY) >= 1,
        "the streaming PUT relay must have refused the mismatching reply in its own arm"
    );
    assert_eq!(
        s.requester_put_attempts(),
        1,
        "the relay answers as the storer, so the originator needs exactly one attempt"
    );
    s.assert_wrong_reply_labelled_by_a_relay(crate::node::network_status::OpType::Put);
    s.assert_other_nodes_never_answer_for_claimed_key();
    s.assert_nothing_under_claimed_key();
    s.assert_mismatch_nodes_get_no_route_success();
    seam::clear(requested.id());
}

/// Where a summary-first scenario runs: the holder (node `holder`) is a fresh
/// holder that PUTs and subscribes; then `prober` PUTs a higher version of the
/// same contract and its probe is meant to reach the holder.
struct ProbeShape {
    network: &'static str,
    seed: u64,
    nodes: usize,
    max_connections: usize,
    holder: usize,
    /// Node index of the prober; 0 is the gateway.
    prober: usize,
}

/// Runs the summary-first scenario and returns how many probes ended in a
/// delta reconcile with the holder. `holder_mismatches` makes the holder answer
/// with another contract's key.
///
/// The contract uses CRDT emulation so a delta can be computed at all, and
/// the shapes follow `test_summary_first_put_holder_found_ships_delta`: a
/// probe only passes the version gate towards a peer whose version this node
/// learned on its own connection.
fn probe_reconciles(
    shape: &ProbeShape,
    holder_mismatches: bool,
    contract_seed: u8,
) -> (u64, Scenario) {
    use crate::config::GlobalTestMetrics;

    let network = format!("{}-{holder_mismatches}", shape.network);
    reset_simulation_state(shape.seed);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let contract = SimOperation::create_test_contract(contract_seed);
    let requested = contract.key();
    let claimed = SimOperation::create_test_contract(contract_seed.wrapping_add(0x40)).key();
    seam::clear(requested.id());
    crate::contract::register_crdt_contract(*requested.id());

    let mut sim = rt.block_on(async {
        SimNetwork::new(
            &network,
            1,
            shape.nodes,
            7,
            3,
            shape.max_connections,
            2,
            shape.seed,
        )
        .await
    });
    sim.use_mock_wasm = true;
    sim.enable_summary_first_put();
    if shape.nodes > 1 {
        sim.wait_for_join_convergence_before_ops(1.0, Duration::from_secs(120));
    }
    sim.with_controlled_op_interval(Duration::from_secs(2));
    let holder = NodeLabel::node(&network, shape.holder);
    let prober = if shape.prober == 0 {
        NodeLabel::gateway(&network, 0)
    } else {
        NodeLabel::node(&network, shape.prober)
    };
    let holder_addr = sim.node_address(&holder).expect("holder address");
    if holder_mismatches {
        seam::answer_with_other_key(holder_addr, *requested.id(), claimed);
    }
    let prober_addr = sim.node_address(&prober);
    let ops = vec![
        // A local-only hosted copy with an active subscription: a fresh holder
        // that has not spread to any neighbour (a PUT-and-subscribe would
        // leave subscribed hosts along its route, which answer the probe
        // instead of the holder).
        ScheduledOperation::new(
            holder,
            SimOperation::SeedHostedContract {
                contract: contract.clone(),
                state: SimOperation::create_crdt_state(1, 0x11),
            },
        ),
        ScheduledOperation::new(
            prober.clone(),
            SimOperation::Put {
                contract: contract.clone(),
                state: SimOperation::create_crdt_state(2, 0x22),
                subscribe: false,
            },
        ),
    ];
    let logs_handle = sim.event_logs_handle();
    let result = sim.run_controlled_simulation(
        shape.seed,
        ops,
        Duration::from_secs(300),
        Duration::from_secs(60),
    );
    assert!(
        result.turmoil_result.is_ok(),
        "simulation must complete: {:?}",
        result.turmoil_result.err()
    );
    let reconciles = GlobalTestMetrics::put_probe_existing_mesh_delta_sends();
    let logs = rt.block_on(async { logs_handle.lock().await.clone() });
    let scenario = Scenario {
        result,
        logs,
        network,
        requested,
        claimed,
        mismatch_nodes: vec![holder_addr],
        nodes: shape.nodes,
        requester_addr: prober_addr.expect("prober address"),
    };
    (reconciles, scenario)
}

/// A holder's probe reply naming another contract is refused: the PUT does
/// not reconcile against it and carries on with the full-state attempt.
/// The correct run shows the counter this relies on does move.
#[test_log::test]
fn put_probe_reply_for_another_key_from_a_holder_is_refused() {
    let shape = ProbeShape {
        network: "reply-key-put-probe",
        seed: 0x4642_5F01_CAFF,
        nodes: 1,
        max_connections: 10,
        holder: 1,
        prober: 0,
    };
    let (correct, _) = probe_reconciles(&shape, false, 0x5E);
    assert_eq!(
        correct, 1,
        "control: a correct fresh holder is reconciled against"
    );
    let (mismatching, s) = probe_reconciles(&shape, true, 0x5F);
    assert!(
        seam::replies_rewritten_as(s.requested.id(), seam::PUT_PROBE) >= 1,
        "precondition: the holder must have answered the probe with another key"
    );
    assert!(
        seam::replies_refused(s.requested.id()) >= 1,
        "the probe reply for another key must have been refused"
    );
    assert_eq!(
        mismatching, 0,
        "a probe reply for another key must not be reconciled against"
    );
    seam::clear(s.requested.id());
}

/// The same with the holder reached through a correct relay, which forwards
/// the probe. It must answer upstream `holder_found = false` rather than pass
/// the holder's claim on under its own (correct) key.
#[test_log::test]
fn relay_forwarding_a_probe_to_a_mismatching_holder_does_not_launder_its_claim() {
    // The prober reaches the holder through a relay (checked below), and the
    // contract id mismatches closest to the holder so the relay forwards onward.
    let shape = ProbeShape {
        network: "reply-key-put-probe-relay",
        // Few seeds give this layout; the preconditions below fail if a change
        // in event timing makes this one join the gateway to the holder.
        seed: 0x0688_0000_200A,
        nodes: 6,
        // One connection slot per peer, so no node can be full while another
        // is unconnected (#6599: at 3 the holder, the last joiner, never got in).
        max_connections: 7,
        holder: 6,
        // Only a gateway's probe passes the version gate in simulations (see
        // `probe_reconciles`), so the gateway is the prober.
        prober: 0,
    };
    let (correct, _) = probe_reconciles(&shape, false, 0x1C);
    assert_eq!(
        correct, 1,
        "control: the probe reaches the correct holder through the relay"
    );
    let (mismatching, s) = probe_reconciles(&shape, true, 0x1C);
    let gateway_ring = s
        .result
        .node_rings
        .get(&NodeLabel::gateway(&s.network, 0))
        .expect("gateway ring");
    assert!(
        !gateway_ring
            .connection_manager
            .connected_peer_addrs()
            .contains(&s.mismatch_nodes[0]),
        "precondition: the probe must reach the holder through a relay"
    );
    assert!(
        seam::replies_rewritten_as(s.requested.id(), seam::PUT_PROBE) >= 1,
        "precondition: the holder must have answered the probe with another key"
    );
    assert!(
        seam::replies_refused(s.requested.id()) >= 1,
        "the probe reply for another key must have been refused"
    );
    assert_eq!(
        mismatching, 0,
        "a relay must not pass a mismatching holder's claim upstream"
    );
    seam::clear(s.requested.id());
}

// ---------------------------------------------------------------------------
// Control runs: replies that name the requested contract are accepted.
//
// Each run configures a rule for the contract (so refusals are counted) that
// rewrites the reply to a key naming the requested instance, so any refusal
// would show in `replies_refused`.
// ---------------------------------------------------------------------------

fn assert_nothing_refused(s: &Scenario) {
    assert!(
        seam::replies_rewritten(s.requested.id()) > 0,
        "precondition: a node must have sent a reply the rule applies to"
    );
    assert_eq!(
        seam::replies_refused(s.requested.id()),
        0,
        "a reply naming the requested contract must not be refused"
    );
}

/// The reply key equals the requested key.
#[test_log::test]
fn get_reply_naming_the_requested_key_is_accepted() {
    const SEED: u64 = 0x6880_0003_0001;
    let (contract, _) = contract_pair(0xC1);
    let requested = contract.key();
    seam::clear(requested.id());
    let s = run(
        "control-get",
        SEED,
        &Topo::control(),
        requested,
        requested,
        |network| {
            get_ops(
                &Topo::direct().mismatch_nodes,
                network,
                contract,
                SimOperation::create_test_state(0xC1),
            )
        },
    );
    assert_nothing_refused(&s);
    assert!(
        s.result
            .node_storages
            .get(&s.requester())
            .and_then(|st| st.get_stored_state(&s.requested))
            .is_some(),
        "the requester must obtain the contract"
    );
    assert!(
        s.client_get_outcomes()
            .iter()
            .all(|o| matches!(o, GetTerminalOutcome::Success)),
        "the client GET must succeed: {:?}",
        s.client_get_outcomes()
    );
    seam::clear(requested.id());
}

/// A GET names the instance id only, so the shared comparison does not refuse
/// a reply for the same instance with another code hash. (Whether the GET then
/// completes is decided later, by the cache's own code-hash check, and is not
/// what this pins.)
#[test_log::test]
fn get_reply_with_another_code_hash_for_the_same_instance_is_not_refused_by_the_comparison() {
    const SEED: u64 = 0x6880_0003_0002;
    let (contract, _) = contract_pair(0xC2);
    let requested = contract.key();
    let same_instance = ContractKey::from_id_and_code(
        *requested.id(),
        freenet_stdlib::prelude::CodeHash::new([0x5Au8; 32]),
    );
    assert_ne!(same_instance.code_hash(), requested.code_hash());
    seam::clear(requested.id());
    let _s = run(
        "control-get-code-hash",
        SEED,
        &Topo::control(),
        requested,
        same_instance,
        |network| {
            get_ops(
                &Topo::direct().mismatch_nodes,
                network,
                contract,
                SimOperation::create_test_state(0xC2),
            )
        },
    );
    assert!(
        seam::replies_rewritten(requested.id()) > 0,
        "precondition: a node must have sent a reply the rule applies to"
    );
    assert_eq!(
        seam::replies_refused(requested.id()),
        0,
        "the same instance id with another code hash must not be refused"
    );
    seam::clear(requested.id());
}

#[test_log::test]
fn put_reply_naming_the_requested_key_is_accepted() {
    const SEED: u64 = 0x6880_0003_0003;
    let (contract, _) = contract_pair(0xC3);
    let requested = contract.key();
    seam::clear(requested.id());
    let s = run(
        "control-put",
        SEED,
        &Topo::control(),
        requested,
        requested,
        |network| {
            vec![ScheduledOperation::new(
                NodeLabel::node(network, 1),
                SimOperation::Put {
                    state: SimOperation::create_test_state(0xC3),
                    contract: contract.clone(),
                    subscribe: false,
                },
            )]
        },
    );
    assert_nothing_refused(&s);
    assert_eq!(
        s.requester_put_attempts(),
        1,
        "an accepted reply needs no second attempt"
    );
    seam::clear(requested.id());
}

#[test_log::test]
fn subscribe_reply_naming_the_requested_key_is_accepted() {
    const SEED: u64 = 0x6880_0003_0004;
    const CONTRACT_SEED: u8 = 0xC4;
    let (contract, _) = contract_pair(CONTRACT_SEED);
    let requested = contract.key();
    seam::clear(requested.id());
    let s = run(
        "control-subscribe",
        SEED,
        &Topo::control(),
        requested,
        requested,
        |network| {
            let mut ops = seed_gateway_and(
                &Topo::direct().mismatch_nodes,
                network,
                &contract,
                &SimOperation::create_test_state(CONTRACT_SEED),
            );
            ops.insert(
                0,
                ScheduledOperation::new(
                    NodeLabel::node(network, 1),
                    SimOperation::SeedContract {
                        contract: contract.clone(),
                        state: SimOperation::create_test_state(CONTRACT_SEED),
                    },
                ),
            );
            ops.push(ScheduledOperation::new(
                NodeLabel::node(network, 1),
                SimOperation::Subscribe {
                    contract_id: *contract.key().id(),
                },
            ));
            ops
        },
    );
    assert_nothing_refused(&s);
    let ring = s
        .result
        .node_rings
        .get(&s.requester())
        .expect("requester ring");
    assert!(
        ring.is_subscribed(&requested) || ring.is_receiving_updates(&requested),
        "the requester must end up subscribed"
    );
    seam::clear(requested.id());
}
