//! Leaves end to end on the simulated network, with IPv4 and IPv6 separate and
//! addresses that the code treats as public (#7074).

use std::time::Duration;

use freenet_stdlib::prelude::ContractContainer;

use crate::node::testing_impl::{
    ControlledSimulationResult, NodeLabel, ScheduledOperation, SimFamily, SimNetwork, SimOperation,
};
use crate::ring::{Location, hosting::SUBSCRIPTION_LEASE_DURATION};

fn network(name: &str, families: &[SimFamily]) -> SimNetwork {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(SimNetwork::new_with_families(
        name,
        1,
        7,
        3,
        10,
        2,
        0x7074,
        families.to_vec(),
    ))
}

fn is_leaf(result: &ControlledSimulationResult, label: &NodeLabel) -> bool {
    result.node_rings[label].connection_manager.is_leaf_node()
}

/// The ring peers a node could choose as a next hop, by address.
fn ring_peers(result: &ControlledSimulationResult, label: &NodeLabel) -> Vec<std::net::SocketAddr> {
    let connections = &result.node_rings[label].connection_manager;
    connections
        .get_connections_by_location()
        .values()
        .flatten()
        .filter_map(|conn| conn.location.socket_addr())
        .collect()
}

/// IPv6-only nodes read a contract that an IPv4-only node published, and still
/// receive its updates after their first subscription lease has run out, also
/// when their address hashes closer to the contract than anyone else's. The
/// ring stays IPv4: the dual-stack node is in it, and nobody in it has a leaf
/// to send requests to.
#[test_log::test]
fn ipv6_only_nodes_use_the_network_through_the_gateway() {
    use SimFamily::{Dual, V4, V6};
    const NAME: &str = "ipv6-leaves";
    let families = [V4, V4, V4, Dual, V6, V6];
    let mut sim = network(NAME, &families);
    let gateway = NodeLabel::gateway(NAME, 0);
    let nodes: Vec<_> = (1..=families.len())
        .map(|n| NodeLabel::node(NAME, n))
        .collect();
    let locations = sim.get_peer_locations();
    let leaf_location = Location::new(locations[1 + 4]);

    // A contract that the first leaf is closest to.
    let contract: ContractContainer = (0..=u8::MAX)
        .map(SimOperation::create_test_contract)
        .find(|contract| {
            let key = Location::from(&contract.key());
            let distance = leaf_location.distance(key);
            locations
                .iter()
                .all(|other| Location::new(*other).distance(key) >= distance)
        })
        .expect("a contract near the leaf");
    let key = contract.key();
    crate::contract::register_crdt_contract(*key.id());

    let mut operations = vec![ScheduledOperation::new(
        nodes[0].clone(),
        SimOperation::Put {
            contract,
            state: SimOperation::create_crdt_state(1, 1),
            subscribe: true,
        },
    )];
    for leaf in &nodes[4..] {
        operations.push(ScheduledOperation::new(
            leaf.clone(),
            SimOperation::Get {
                contract_id: *key.id(),
                return_contract_code: true,
                subscribe: true,
            },
        ));
    }
    // Every five minutes: the last ones come after more than one lease.
    const INTERVAL: Duration = Duration::from_secs(300);
    const UPDATES: u8 = 5;
    assert!(INTERVAL * u32::from(UPDATES) > SUBSCRIPTION_LEASE_DURATION * 2);
    for n in 2..2 + UPDATES {
        operations.push(ScheduledOperation::new(
            nodes[1].clone(),
            SimOperation::Update {
                key,
                data: SimOperation::create_crdt_state(u64::from(n), n),
            },
        ));
    }
    let last_state = SimOperation::create_crdt_state(u64::from(1 + UPDATES), 1 + UPDATES);
    let running = INTERVAL * u32::try_from(operations.len()).unwrap();
    sim.with_controlled_op_interval(INTERVAL);
    sim.wait_for_join_convergence_before_ops(1.0, Duration::from_secs(300));
    let result = sim.run_controlled_simulation(
        0x7074,
        operations,
        running + Duration::from_secs(900),
        Duration::from_secs(60),
    );
    assert!(result.turmoil_result.is_ok(), "{:?}", result.turmoil_result);

    for (label, family) in nodes.iter().zip(families) {
        assert_eq!(is_leaf(&result, label), family == V6, "{label}");
    }
    let served = result.node_rings[&gateway].connection_manager.leaf_count();
    assert_eq!(served, 2);
    for label in nodes[..4].iter().chain([&gateway]) {
        let peers = ring_peers(&result, label);
        assert!(!peers.is_empty(), "{label} is in the ring");
        assert!(peers.iter().all(|a| a.is_ipv4()), "{label}: {peers:?}");
    }
    for leaf in &nodes[4..] {
        let state = result.node_storages[leaf].get_stored_state(&key);
        let state = state.map(|state| state.as_ref().to_vec());
        assert_eq!(
            state.as_ref(),
            Some(&last_state),
            "{leaf} has the last update"
        );
    }
}

/// A node with both families whose IPv4 is down becomes a leaf, and joins the
/// ring once IPv4 works again.
#[test_log::test]
fn a_leaf_joins_the_ring_when_ipv4_works_again() {
    use SimFamily::{Dual, V4};
    const CUT: Duration = Duration::from_secs(15 * 60);
    for (name, wait, expect_leaf) in [
        ("ipv4-cut", CUT / 2, true),
        ("ipv4-back", CUT + super::super::LEAF_IPV4_RETRY * 2, false),
    ] {
        let mut sim = network(name, &[V4, V4, Dual]);
        let node = NodeLabel::node(name, 3);
        sim.with_ipv4_cut(&node, CUT);
        let limit = wait + Duration::from_secs(600);
        let result = sim.run_controlled_simulation(0x7074, Vec::new(), limit, wait);
        assert!(
            result.turmoil_result.is_ok(),
            "[{name}] {:?}",
            result.turmoil_result
        );
        assert_eq!(is_leaf(&result, &node), expect_leaf, "[{name}]");
        let gateway = &result.node_rings[&NodeLabel::gateway(name, 0)];
        let served = gateway.connection_manager.leaf_count();
        assert_eq!(served, usize::from(expect_leaf), "[{name}]");
        let peers = ring_peers(&result, &node);
        assert!(!peers.is_empty(), "[{name}]");
        assert!(
            peers.iter().all(|a| a.is_ipv4() != expect_leaf),
            "[{name}] {peers:?}"
        );
    }
}
