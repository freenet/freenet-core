//! Simulation coverage for loss-priced routing (`ring::link_quality`).
//!
//! EXPLORATORY DRAFT.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::time::Duration;

use freenet_stdlib::prelude::ContractKey;

use crate::node::testing_impl::{NodeLabel, ScheduledOperation, SimNetwork, SimOperation};
use crate::simulation::FaultConfig;

const NODES: usize = 12;
const MAX_CONNECTIONS: usize = 6;
const MIN_CONNECTIONS: usize = 3;
const CONTRACTS: u8 = 6;
const ROUNDS: usize = 6;
const LOSSY_NODES: [usize; 2] = [3, 8];
const LOSS_RATE: f64 = 0.06;
const STATE_BYTES: usize = 128 * 1024;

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

fn state(seed: u8) -> Vec<u8> {
    (0..STATE_BYTES)
        .map(|i| seed.wrapping_add((i % 251) as u8))
        .collect()
}

fn build_workload(network: &str) -> (Vec<ScheduledOperation>, Vec<ContractKey>) {
    let gateway = NodeLabel::gateway(network, 0);
    let nodes: Vec<NodeLabel> = (1..=NODES).map(|n| NodeLabel::node(network, n)).collect();
    let mut operations = Vec::new();
    let mut keys = Vec::new();
    for i in 0..CONTRACTS {
        let contract = SimOperation::create_test_contract(0x20 + i);
        keys.push(contract.key());
        operations.push(ScheduledOperation::new(
            gateway.clone(),
            SimOperation::Put {
                contract,
                state: state(0x20 + i),
                subscribe: true,
            },
        ));
    }
    for round in 0..ROUNDS {
        for (n, node) in nodes.iter().enumerate() {
            if LOSSY_NODES.contains(&(n + 1)) {
                continue;
            }
            let key = keys[(round + n) % keys.len()];
            operations.push(ScheduledOperation::new(
                node.clone(),
                SimOperation::Get {
                    contract_id: *key.id(),
                    return_contract_code: true,
                    subscribe: false,
                },
            ));
            operations.push(ScheduledOperation::new(
                node.clone(),
                SimOperation::Subscribe {
                    contract_id: *key.id(),
                },
            ));
        }
    }
    (operations, keys)
}

fn run_arm(seed: u64, priced: bool) {
    let _off = (!priced).then(crate::ring::link_quality::disable_loss_pricing);
    reset_simulation_state(seed);
    let network = format!("loss-sim-{}-{seed:x}", if priced { "on" } else { "off" });
    let (operations, _keys) = build_workload(&network);

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let mut sim = rt.block_on(async {
        SimNetwork::new(
            &network,
            1,
            NODES,
            7,
            3,
            MAX_CONNECTIONS,
            MIN_CONNECTIONS,
            seed,
        )
        .await
    });
    sim.use_mock_wasm = true;
    let lossy: HashSet<SocketAddr> = LOSSY_NODES
        .iter()
        .map(|n| {
            sim.node_address(&NodeLabel::node(&network, *n))
                .expect("lossy node address")
        })
        .collect();
    let mut faults = FaultConfig::builder();
    for addr in &lossy {
        faults = faults.node_loss_rate(*addr, LOSS_RATE);
    }
    sim.with_fault_injection(faults.build());
    let all = sim.all_node_addresses().clone();
    sim.wait_for_join_convergence_before_ops(1.0, Duration::from_secs(120));
    sim.with_controlled_op_interval(Duration::from_secs(1));

    let op_seconds = operations.len() as u64;
    let result = sim.run_controlled_simulation(
        seed,
        operations,
        Duration::from_secs(op_seconds + 180),
        Duration::from_secs(60),
    );
    assert!(result.turmoil_result.is_ok(), "{:?}", result.turmoil_result);

    if let Some(injector) = crate::dev_tool::get_fault_injector(&network) {
        let stats = injector.lock().unwrap().stats.clone();
        eprintln!("[{network}] fault stats {stats:?}");
    }
    let mut labels = result.captured_node_labels();
    labels.sort_by_key(|l| l.to_string());
    for label in &labels {
        let Some(ring) = result.node_rings.get(label) else {
            continue;
        };
        let mut line = format!("[{network}] {label}:");
        for addr in lossy.iter() {
            if let Some(loss) = ring.link_quality.peer(addr) {
                line += &format!(
                    " LOSSY {addr} p={:.4} ev={:.0} rtt={:?} since={:?};",
                    loss.loss, loss.evidence, loss.rtt, loss.lossy_since_nanos
                );
            }
        }
        for (other, addr) in &all {
            if lossy.contains(addr) || other == label {
                continue;
            }
            if let Some(loss) = ring.link_quality.peer(addr) {
                line += &format!(" {other} p={:.4} ev={:.0};", loss.loss, loss.evidence);
            }
        }
        let decisions = ring.router.read().routing_decisions_for_test();
        let eligible = decisions
            .iter()
            .filter(|d| d.eligible.iter().any(|a| lossy.contains(a)))
            .count();
        let chosen = decisions
            .iter()
            .filter(|d| d.chosen.is_some_and(|a| lossy.contains(&a)))
            .count();
        line += &format!(
            " decisions {} lossy-eligible {eligible} lossy-chosen {chosen}",
            decisions.len()
        );
        eprintln!("{line}");
    }
}

#[test]
fn explore_loss_tables() {
    run_arm(0x1055_0001, true);
}
