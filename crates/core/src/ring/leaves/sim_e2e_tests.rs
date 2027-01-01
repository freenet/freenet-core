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
    const UPDATES: u8 = 6;
    assert!(INTERVAL * u32::from(UPDATES) > SUBSCRIPTION_LEASE_DURATION * 2);
    for n in 2..2 + UPDATES {
        operations.push(ScheduledOperation::new(
            // A ring node and a leaf in turn.
            nodes[if n % 2 == 0 { 1 } else { 4 }].clone(),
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
    // The publisher, which subscribed too, gets what the leaf wrote.
    for node in nodes[4..].iter().chain([&nodes[0]]) {
        let state = result.node_storages[node].get_stored_state(&key);
        let state = state.map(|state| state.as_ref().to_vec());
        assert_eq!(
            state.as_ref(),
            Some(&last_state),
            "{node} has the last update"
        );
    }
}

/// A node with both families is a leaf only while its IPv4 is down. Once IPv4
/// works it is in the ring, and soon after a short outage, also if both families
/// were down, so that IPv6 may have been tried first when they came back.
#[test_log::test]
fn a_dual_stack_node_is_a_leaf_only_while_ipv4_is_down() {
    use SimFamily::{Dual, V4};
    const MIN: Duration = Duration::from_secs(60);
    for (name, cut, lasting, wait, expect_leaf) in [
        ("ipv4-cut", V4, MIN * 15, MIN * 8, true),
        (
            "ipv4-back",
            V4,
            MIN * 15,
            MIN * 17 + super::IPV4_CHECK_MAX_WAIT,
            false,
        ),
        ("ipv4-blip-20", V4, MIN / 3, MIN * 4, false),
        ("ipv4-blip-60", V4, MIN, MIN * 5, false),
        ("outage-60", Dual, MIN, MIN * 6, false),
        ("outage-120", Dual, MIN * 2, MIN * 7, false),
        ("outage-180", Dual, MIN * 3, MIN * 8, false),
    ] {
        let mut sim = network(name, &[V4, V4, Dual]);
        let node = NodeLabel::node(name, 3);
        sim.with_family_cut(&node, cut, lasting);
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

/// A node with both families that the gateway refuses as a leaf, for want of a
/// slot, goes back to IPv4. It used to keep dialling IPv6 for good.
#[test_log::test]
fn a_dual_stack_node_refused_as_a_leaf_returns_to_ipv4() {
    use SimFamily::{Dual, V4, V6};
    for (name, minutes) in [("full-60", 1), ("full-120", 2), ("full-180", 3)] {
        // The gateway has two leaf slots.
        let mut sim = network(name, &[V4, V4, V6, V6, Dual]);
        let node = NodeLabel::node(name, 5);
        sim.with_family_cut(&node, Dual, Duration::from_secs(60 * minutes));
        let wait = Duration::from_secs(60 * (minutes + 12));
        let limit = wait + Duration::from_secs(600);
        let result = sim.run_controlled_simulation(0x7074, Vec::new(), limit, wait);
        assert!(
            result.turmoil_result.is_ok(),
            "[{name}] {:?}",
            result.turmoil_result
        );
        let gateway = &result.node_rings[&NodeLabel::gateway(name, 0)];
        assert_eq!(gateway.connection_manager.leaf_count(), 2, "[{name}]");
        let peers = ring_peers(&result, &node);
        assert!(!peers.is_empty(), "[{name}] back in the network");
        assert!(peers.iter().all(|a| a.is_ipv4()), "[{name}] {peers:?}");
    }
}
