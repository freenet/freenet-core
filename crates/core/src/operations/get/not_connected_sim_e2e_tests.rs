//! End to end, on the simulated network: a client GET on a node that has lost
//! its only gateway (#4166).
//!
//! The module name carries `sim_e2e_tests` so the simulation job's filter
//! (`test(sim_e2e_tests)`) selects it.

use std::time::Duration;

use crate::node::testing_impl::{NodeLabel, ScheduledOperation, SimNetwork, SimOperation};
use crate::ring::PeerConnectionBackoff;
use crate::tracing::GetExhaustionReason;
use crate::tracing::event_kind::{EventKind, GetEvent, GetTerminalOutcome};

/// The time between scheduled GETs: longer than the whole retry budget of a
/// GET (four 60 s attempts), so each GET ends before the next starts.
const GET_INTERVAL: Duration = Duration::from_secs(250);

/// While the gateway is up, a GET for a contract nobody has is NotFound. Once
/// it has crashed and a redial fails, a GET ends as "not connected", before its
/// first attempt has timed out. After the gateway recovers and the node
/// rejoins, a GET is NotFound again: the failed dials are not remembered.
#[test]
fn client_get_reports_not_connected_only_while_the_gateway_is_down() {
    const NAME: &str = "get-not-connected-4166";
    const SEED: u64 = 0x4166_0001;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut sim = rt.block_on(SimNetwork::new(NAME, 1, 1, 7, 3, 10, 1, SEED));
    sim.use_mock_wasm = true;
    sim.wait_for_join_convergence_before_ops(1.0, Duration::from_secs(120));
    sim.with_controlled_op_interval(GET_INTERVAL);
    // Production's backoff, whatever `FREENET_BACKOFF_BASE_SECS` CI sets.
    sim.with_connect_backoff_base(PeerConnectionBackoff::DEFAULT_BASE_INTERVAL);

    let gateway = NodeLabel::gateway(NAME, 0);
    // A different absent contract each time, so the not-found backoff never
    // answers.
    let get = |seed: u8| {
        ScheduledOperation::new(
            NodeLabel::node(NAME, 1),
            SimOperation::Get {
                contract_id: *SimOperation::create_test_contract(seed).key().id(),
                return_contract_code: false,
                subscribe: false,
            },
        )
    };
    let ops = vec![
        get(1),
        ScheduledOperation::new(gateway.clone(), SimOperation::CrashNode),
        // In flight when the node notices the gateway is gone.
        get(2),
        // Issued with the node already cut off.
        get(3),
        ScheduledOperation::new(gateway, SimOperation::RecoverNode),
        // Rejoining may take most of this GET.
        get(4),
        get(5),
    ];
    let logs = sim.event_logs_handle();
    let result = sim.run_controlled_simulation(
        SEED,
        ops,
        Duration::from_secs(1800),
        Duration::from_secs(60),
    );
    assert!(
        result.turmoil_result.is_ok(),
        "simulation must complete: {:?}",
        result.turmoil_result.err()
    );
    assert!(result.crash_packets_dropped > 0, "premise: the crash bit");

    let logs = rt.block_on(async { logs.lock().await.clone() });
    let mut ended = Vec::new();
    for seed in 1..=5u8 {
        let wanted = *SimOperation::create_test_contract(seed).key().id();
        let terminal: Vec<_> = logs
            .iter()
            .filter_map(|log| {
                if let EventKind::Get(GetEvent::ClientTerminal {
                    instance_id,
                    outcome,
                    exhaustion_reason,
                    elapsed_ms,
                    is_sub_op: false,
                    ..
                }) = &log.kind
                    && *instance_id == wanted
                {
                    Some((*outcome, *exhaustion_reason, *elapsed_ms))
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(terminal.len(), 1, "GET {seed} ends once: {terminal:?}");
        ended.push(terminal[0]);
    }
    println!("outcome, reason, elapsed ms per GET: {ended:?}");
    let not_connected = Some(GetExhaustionReason::NotConnected);
    assert_eq!(ended[0].0, GetTerminalOutcome::NotFound, "{ended:?}");
    assert_eq!(ended[1].1, not_connected, "{ended:?}");
    assert_eq!(ended[2].1, not_connected, "{ended:?}");
    // Ended by the failed redial. With one gateway, a GET that is not cut
    // short runs out of peers to try after one 60 s attempt.
    assert!(ended[2].2 < 55_000, "fails fast: {ended:?}");
    // The node may or may not rejoin within GET 4; either answer is honest.
    assert!(
        ended[3].0 == GetTerminalOutcome::NotFound || ended[3].1 == not_connected,
        "{ended:?}"
    );
    assert_eq!(ended[4].0, GetTerminalOutcome::NotFound, "{ended:?}");
}
