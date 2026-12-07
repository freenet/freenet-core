//! Simulation coverage for loss-priced routing (`ring::link_quality`): lossy
//! peers get routed around, and GET and subscribe success does not drop.
//!
//! # The A/B
//!
//! The SAME seed and workload run twice: once with loss pricing on (ON, the
//! production behaviour) and once with it switched off by
//! [`crate::ring::link_quality::disable_loss_pricing`] (OFF), which zeroes the
//! router's `loss_cost` and empties topology's lossy set. The table is filled
//! in both arms, so both measure the same loss; only what routing does with it
//! differs.
//!
//! The switch is a THREAD-LOCAL, like `force_isotonic_fallback` (see
//! `sim_e2e_tests`'s module docs for why that works and why this test lives in
//! the lib): `run_controlled_simulation` drives every turmoil host on the
//! calling thread. Every routing decision records what the switch read on the
//! deciding thread, and the test asserts all of them read the arm's setting, so
//! a change that moves node execution off this thread fails here instead of
//! silently measuring one arm twice.
//!
//! # The loss
//!
//! Two of twelve regular nodes lose [`LOSS_RATE`] of every datagram they send
//! or receive (`FaultConfig::node_loss_rates`), a peer on bad wifi. They
//! originate nothing, so every operation that reaches them was routed there by
//! someone else. QUIC carries all data in simulations, so each path's 2 s
//! `PathReport` feeds quinn's loss counts into the node's `LinkQuality`; the
//! test first checks that the clean nodes' tables do show the lossy peers as
//! lossy and each other as clean, since without that the A/B would be
//! measuring nothing.
//!
//! # What "routed around" is measured by
//!
//! Two measures, both gated on.
//!
//! The OUTCOME: of the route events the clean nodes' routers learned (one per
//! request they sent and saw end), the share that went to a lossy peer. ON's
//! share must be at most [`MAX_ON_ROUTE_SHARE_RATIO`] of OFF's. This is where
//! requests actually went, so it fails if pricing reorders candidates and
//! traffic does not move. It cannot fall much further: most requests that
//! reach a lossy peer here have no clean candidate within `1 + cost` of it
//! (the lossy peer is far closer to the key), and pricing never excludes a
//! peer. Both arms run the same seed deterministically, so with pricing
//! inert (cost forced to 0) the ratio is exactly 1.
//!
//! The MECHANISM: the router's own record of each op-routing decision
//! (`Router::routing_decisions_for_test`), written in
//! `select_k_best_peers_inner` for every GET, PUT, SUBSCRIBE and UPDATE hop
//! selection (`DecisionLog::Joinable`): each candidate's distance,
//! routing-history flag and measured loss cost (recorded even when pricing is
//! off, so both arms are classified alike), and the first pick.
//!
//! Pricing never excludes a peer: below the 50-event gate (where every router
//! in this run decides; #5789) it scales each candidate's distance by
//! `1 + loss_cost`, about 1.5-3x here. A lossy peer much closer to the target
//! than any clean one therefore stays first by design, so a raw "share of
//! picks that were lossy" mixes decisions pricing is meant to change with
//! ones it is meant to leave alone. [`classify`] separates them: a decision is
//! CONTESTABLE when the loss-blind order puts a lossy peer first and a clean
//! candidate overtakes it once costs are applied. The assertion is on those:
//! OFF picks the lossy peer in nearly all of them, ON in almost none. This
//! half rebuilds the router's own sort, so on its own it shows only that the
//! switch is live and the sort follows the cost; the outcome measure above is
//! what shows traffic moved. Uncontestable lossy picks and the raw share are
//! printed beside them, not gated on. `PeerSelectionCounts` was not used: it
//! counts only decisions past the gate.
//!
//! # What this test does NOT cover
//!
//! A link here carries a few hundred packets, short of the
//! `MIN_EVIDENCE_PACKETS` (1000) the router needs before it prices loss, so
//! this test lowers that bar to [`SIM_PRICED_EVIDENCE`] for both arms
//! (`lower_priced_evidence`). The 1000-packet bar is covered by
//! `router::tests::a_thin_loss_sample_is_not_priced`, and topology's view keeps
//! it here too.
//!
//! Every router here decides below the 50-event gate, so the gated branch of
//! the cost (`expected_total_time` plus `loss_cost`, with or without a learned
//! transfer speed) is covered by the router's unit tests only
//! (`router::tests`, "packet loss in the routing cost").
//!
//! Topology's loss behaviour (lossy drop victims, `maybe_replace_lossy_connection`)
//! needs a link to be lossy on at least 1,000 packets of evidence for 10
//! minutes. A clean node's path to a lossy peer here carries a few hundred to
//! about a thousand packets over a run of about four virtual minutes, so no
//! link reaches `persistently_lossy` and the OFF switch's topology half is
//! inert in this workload. Both arms still run with it, so a future workload
//! long enough to reach it is measured the same way.

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::time::Duration;

use freenet_stdlib::prelude::ContractKey;

use crate::node::testing_impl::{NodeLabel, ScheduledOperation, SimNetwork, SimOperation};
use crate::ring::link_quality::{LOSSY_ENTER, LOSSY_EXIT};
use crate::simulation::FaultConfig;
use crate::tracing::event_kind::{EventKind, GetEvent, GetTerminalOutcome};

/// Regular (non-gateway) nodes.
const NODES: usize = 12;

/// Connection cap well below the node count, so routing has choices to make
/// and a lossy peer is usually one candidate among several.
const MAX_CONNECTIONS: usize = 6;
const MIN_CONNECTIONS: usize = 3;

/// Contracts PUT from the gateway (with subscribe), then read and subscribed
/// to by every clean node.
const CONTRACTS: u8 = 12;

/// Rounds of the read workload: each clean node issues one GET and one
/// SUBSCRIBE per round.
const ROUNDS: usize = 6;

/// The lossy nodes (1-indexed node labels), a few of the twelve.
const LOSSY_NODES: [usize; 2] = [3, 8];

/// Loss on each lossy node's own link, both directions. At 6% quinn's
/// estimate on a clean node's path to it reads 2-4.5% after a few hundred
/// packets (the prior is worth 500 packets at 0.2%).
const LOSS_RATE: f64 = 0.06;

/// Contract state size: large enough that a GET streams over QUIC (the
/// streaming threshold is 64 KiB), so data paths carry real packet counts.
const CONTRACT_STATE_SIZE: usize = 128 * 1024;

/// One seed per test, so each stays well under the CI profile's per-test cap
/// (see `sim_e2e_tests::run_seed` for the reasoning).
const SEEDS: [u64; 2] = [0x1055_0001, 0x1055_0002];

/// Of contestable decisions ([`classify`]), the share in which OFF must pick
/// the lossy peer (it follows the loss-blind order, so close to all; a lower
/// share means the classification no longer matches the routing order), and
/// the most in which ON may.
const MIN_OFF_CONTESTABLE_PICK_RATE: f64 = 0.8;
const MAX_ON_CONTESTABLE_PICK_RATE: f64 = 0.2;

/// ON's share of route events that went to a lossy peer must be at most this
/// fraction of OFF's (the outcome measure, module docs). Measured 0.78 (seed 1)
/// and 0.72 (seed 2); pricing inert gives 1.0.
const MAX_ON_ROUTE_SHARE_RATIO: f64 = 0.85;

/// The evidence bar the router prices at in this test, in place of
/// `MIN_EVIDENCE_PACKETS` (module docs). At 6% loss that is about six losses.
/// At 300 packets seed 2 had only 3 contestable decisions; at 100 it has 12+.
const SIM_PRICED_EVIDENCE: f64 = 100.0;

/// Route events about lossy peers OFF must have seen for the outcome measure
/// to say anything.
const MIN_OFF_LOSSY_ROUTE_EVENTS: u64 = 10;

/// How far ON's GET and subscribe success may fall below OFF's.
const SUCCESS_TOLERANCE: f64 = 0.05;

/// The share of judged table entries that must read on the right side of the
/// line (lossy peers over it, clean peers under it). Not all of them: an
/// unrelated transport change that shifts one path's count by a few packets
/// must not fail this precondition, which exists to show the loss is
/// measured at all.
const MIN_JUDGED_AGREEMENT: f64 = 0.9;

/// Below these the run is too small to say anything. Contestable decisions
/// measured per arm: 16-54 over the two seeds (the
/// arms diverge once routing differs, so each has its own n).
const MIN_CONTESTABLE_DECISIONS: u64 = 10;
const MIN_GETS: u64 = 40;
const MIN_SUBSCRIBES: u64 = 40;

/// One-way latency on every datagram, so paths have a wide-area round trip
/// (40 ms) rather than the simulator's near-zero one: loss costs more time the
/// longer the round trip, and `loss_cost` prices exactly that.
///
/// FIXED, not a range. `latency_range` draws each datagram's delay
/// independently, so a 10-30 ms range reorders packets by up to 20 ms; quinn
/// declares reordered packets lost, and on that run every clean path read
/// 1-3% loss (all links lossy, so no peer stands out) and the join barrier
/// missed its target in every arm. Real paths reorder far less than that.
const LATENCY: Duration = Duration::from_millis(20);

/// The most virtual time the join barrier waits before the workload starts.
const JOIN_WAIT_CAP: Duration = Duration::from_secs(120);

/// Evidence (decayed packets) above which a table entry is judged in the
/// measurement precondition; below it the estimate is still mostly prior.
const JUDGED_EVIDENCE: f64 = 300.0;

/// Reset the per-thread simulation state, so both arms are the same network
/// with one switch flipped. Same as `sim_e2e_tests::reset_simulation_state`;
/// it must run before `SimNetwork::new`, which generates transport keypairs.
fn reset_simulation_state(seed: u64) {
    use crate::config::{
        GlobalRng, GlobalSimulationTime, GlobalTestMetrics, SimulationTransportOpt,
    };

    GlobalRng::set_seed(seed);
    const BASE_EPOCH_MS: u64 = 1577836800000; // 2020-01-01 00:00:00 UTC
    const RANGE_MS: u64 = 5 * 365 * 24 * 60 * 60 * 1000; // ~5 years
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
    (0..CONTRACT_STATE_SIZE)
        .map(|i| seed.wrapping_add((i % 251) as u8))
        .collect()
}

/// The workload, derived only from the network name, so it is identical in
/// both arms.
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
            // The lossy nodes originate nothing: everything that reaches them
            // was routed there.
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

/// What one arm produced.
#[derive(Debug, Default, Clone)]
struct ArmMetrics {
    /// Op-routing decisions made by clean nodes, and how many of them read
    /// loss pricing as on.
    decisions: u64,
    decisions_pricing_on: u64,
    /// Decisions with a lossy peer among two or more candidates, and of those,
    /// the ones whose first pick was lossy.
    lossy_eligible: u64,
    lossy_chosen: u64,
    /// Of those, the distance-branch decisions whose loss-blind first choice
    /// was a lossy peer ([`classify`]): contestable ones (a clean candidate
    /// ranks ahead of it once its loss is priced) and uncontestable ones (no
    /// clean candidate is close enough), each with how often the lossy peer
    /// was picked anyway. Plus lossy picks in decisions where a lossy peer
    /// was NOT the loss-blind first choice (should stay near zero).
    contestable: u64,
    contestable_lossy_picks: u64,
    uncontestable: u64,
    uncontestable_lossy_picks: u64,
    lossy_not_first_picks: u64,
    /// Decisions made past the 50-event gate, which [`classify`] does not
    /// classify.
    gated_decisions: u64,
    /// Route events the clean nodes' routers learned, and those about a lossy
    /// peer: where requests actually went (the outcome measure).
    route_events: u64,
    route_events_lossy: u64,
    /// Client GET outcomes, one per transaction (`ClientTerminal`, sub-ops
    /// excluded).
    get_ok: u64,
    get_total: u64,
    /// Terminal SUBSCRIBE outcomes, one per transaction, last write wins (see
    /// `sim_e2e_tests::collect_metrics` for why raw events are biased).
    subscribe_ok: u64,
    subscribe_total: u64,
    /// Datagrams the injector dropped for the lossy nodes' links.
    node_loss_drops: u64,
    /// Clean nodes' table entries with at least [`JUDGED_EVIDENCE`]: for lossy
    /// peers, total and those at or over `LOSSY_ENTER`; for clean peers, total
    /// and those under `LOSSY_EXIT`.
    judged_lossy_entries: u64,
    judged_lossy_entries_over_line: u64,
    judged_clean_entries: u64,
    judged_clean_entries_under_line: u64,
    /// Clean nodes' entries for lossy peers the router would price (at the
    /// lowered evidence bar this test sets).
    priced_lossy_entries: u64,
}

impl ArmMetrics {
    fn lossy_pick_rate(&self) -> f64 {
        rate(self.lossy_chosen, self.lossy_eligible)
    }
    fn contestable_pick_rate(&self) -> f64 {
        rate(self.contestable_lossy_picks, self.contestable)
    }
    fn lossy_route_share(&self) -> f64 {
        rate(self.route_events_lossy, self.route_events)
    }
    fn get_rate(&self) -> f64 {
        rate(self.get_ok, self.get_total)
    }
    fn subscribe_rate(&self) -> f64 {
        rate(self.subscribe_ok, self.subscribe_total)
    }
}

fn rate(ok: u64, total: u64) -> f64 {
    if total == 0 {
        0.0
    } else {
        ok as f64 / total as f64
    }
}

/// How a decision with a lossy candidate stands toward loss pricing.
enum Contest {
    /// The loss-blind order puts a lossy peer first, and some clean candidate
    /// ranks ahead of it once each candidate's distance is scaled by
    /// `1 + loss_cost`, the order the distance branch uses
    /// (`select_k_best_peers_inner`): pricing can change this pick.
    Contestable,
    /// The loss-blind order puts a lossy peer first and no clean candidate
    /// overtakes it with loss priced (typically the lossy peer is far closer
    /// to the target): pricing is designed to leave this pick alone, since it
    /// never excludes a peer.
    Uncontestable,
    /// The loss-blind first choice is clean.
    LossyNotFirst,
    /// Past the 50-event gate: the prediction branch, not classified.
    Gated,
}

/// Classify one decision from what it recorded at the decision site: each
/// candidate's distance, routing-history flag and measured loss cost (the
/// cost is recorded whether or not pricing is on, so both arms are
/// classified alike). The loss-blind order is the distance branch's sort
/// without the loss term: untried peers first, then by distance.
fn classify(
    decision: &crate::router::RoutingDecisionForTest,
    lossy: &HashSet<SocketAddr>,
) -> Contest {
    if decision.gated {
        return Contest::Gated;
    }
    let located: Vec<_> = decision
        .candidates
        .iter()
        .filter_map(|c| c.distance.map(|d| (c, d)))
        .collect();
    let Some((first, first_distance)) = located
        .iter()
        .min_by(|(a, da), (b, db)| a.tried.cmp(&b.tried).then(da.total_cmp(db)))
        .copied()
    else {
        return Contest::LossyNotFirst;
    };
    if !first.addr.is_some_and(|addr| lossy.contains(&addr)) {
        return Contest::LossyNotFirst;
    }
    let priced = first_distance * (1.0 + first.loss_cost);
    let overtaken = located.iter().any(|(c, d)| {
        !c.addr.is_some_and(|addr| lossy.contains(&addr))
            && c.tried == first.tried
            && d * (1.0 + c.loss_cost) < priced
    });
    if overtaken {
        Contest::Contestable
    } else {
        Contest::Uncontestable
    }
}

fn run_arm(seed: u64, priced: bool) -> ArmMetrics {
    let _switch = (!priced).then(crate::ring::link_quality::disable_loss_pricing);
    // A link here carries a few hundred packets, short of the 1000 the router
    // normally needs before it prices loss (module docs, "What this test does
    // NOT cover").
    let _bar = crate::ring::link_quality::lower_priced_evidence(SIM_PRICED_EVIDENCE);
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
            1, // gateways
            NODES,
            7, // max_htl
            3, // rnd_if_htl_above
            MAX_CONNECTIONS,
            MIN_CONNECTIONS,
            seed,
        )
        .await
    });
    sim.use_mock_wasm = true;
    let addresses = sim.all_node_addresses().clone();
    let lossy: HashSet<SocketAddr> = LOSSY_NODES
        .iter()
        .map(|n| addresses[&NodeLabel::node(&network, *n)])
        .collect();
    let mut faults = FaultConfig::builder().fixed_latency(LATENCY);
    for addr in &lossy {
        faults = faults.node_loss_rate(*addr, LOSS_RATE);
    }
    sim.with_fault_injection(faults.build());
    let injector =
        crate::dev_tool::get_fault_injector(&network).expect("with_fault_injection installs one");
    // Start the workload against a formed ring in both arms.
    sim.wait_for_join_convergence_before_ops(1.0, JOIN_WAIT_CAP);
    sim.with_controlled_op_interval(Duration::from_secs(1));
    let logs_handle = sim.event_logs_handle();

    // The test client's whole schedule must fit: its 3 s start, the join
    // barrier up to its cap (a lossy node can take the whole cap to join),
    // one interval per operation, the post-operation wait, and a margin.
    let post_op_wait = Duration::from_secs(60);
    let sim_duration = Duration::from_secs(3)
        + JOIN_WAIT_CAP
        + Duration::from_secs(operations.len() as u64)
        + post_op_wait
        + Duration::from_secs(30);
    let result = sim.run_controlled_simulation(seed, operations, sim_duration, post_op_wait);
    assert!(
        result.turmoil_result.is_ok(),
        "[{network}] controlled simulation must complete: {:?}",
        result.turmoil_result.err()
    );
    let logs = rt.block_on(async { logs_handle.lock().await.clone() });
    eprintln!("[{network}] join barrier: {:?}", result.join_convergence);

    let mut m = ArmMetrics {
        node_loss_drops: injector.lock().unwrap().stats.messages_dropped_node_loss,
        ..ArmMetrics::default()
    };

    for (label, ring) in &result.node_rings {
        let Some(own) = addresses.get(label) else {
            continue;
        };
        if lossy.contains(own) {
            continue;
        }
        for (other, addr) in &addresses {
            if other == label {
                continue;
            }
            let Some(loss) = ring.link_quality.peer(addr) else {
                continue;
            };
            if loss.evidence < JUDGED_EVIDENCE {
                continue;
            }
            if lossy.contains(addr) {
                m.priced_lossy_entries += u64::from(ring.link_quality.priced(addr).is_some());
                m.judged_lossy_entries += 1;
                m.judged_lossy_entries_over_line += u64::from(loss.loss >= LOSSY_ENTER);
            } else {
                m.judged_clean_entries += 1;
                m.judged_clean_entries_under_line += u64::from(loss.loss < LOSSY_EXIT);
            }
        }

        let router = ring.router.read();
        for decision in router.routing_decisions_for_test() {
            m.decisions += 1;
            m.decisions_pricing_on += u64::from(decision.loss_pricing);
            m.gated_decisions += u64::from(decision.gated);
            let picked_lossy = decision.chosen.is_some_and(|addr| lossy.contains(&addr));
            if decision.candidates.len() < 2
                || !decision
                    .candidates
                    .iter()
                    .any(|c| c.addr.is_some_and(|addr| lossy.contains(&addr)))
            {
                continue;
            }
            m.lossy_eligible += 1;
            m.lossy_chosen += u64::from(picked_lossy);
            match classify(&decision, &lossy) {
                Contest::Contestable => {
                    m.contestable += 1;
                    m.contestable_lossy_picks += u64::from(picked_lossy);
                }
                Contest::Uncontestable => {
                    m.uncontestable += 1;
                    m.uncontestable_lossy_picks += u64::from(picked_lossy);
                }
                Contest::LossyNotFirst => {
                    m.lossy_not_first_picks += u64::from(picked_lossy);
                }
                Contest::Gated => {}
            }
        }
        for (peer, _) in router.recorded_sources_for_test() {
            m.route_events += 1;
            m.route_events_lossy += u64::from(peer.is_some_and(|addr| lossy.contains(&addr)));
        }
    }

    let mut gets: HashMap<crate::message::Transaction, bool> = HashMap::new();
    let mut subscribes: HashMap<crate::message::Transaction, bool> = HashMap::new();
    for log in &logs {
        if let EventKind::Get(GetEvent::ClientTerminal {
            outcome, is_sub_op, ..
        }) = &log.kind
        {
            if !*is_sub_op {
                gets.insert(log.tx, matches!(outcome, GetTerminalOutcome::Success));
            }
        }
        if let Some(ok) = log.kind.subscribe_outcome() {
            subscribes.insert(log.tx, ok);
        }
    }
    m.get_total = gets.len() as u64;
    m.get_ok = gets.values().filter(|ok| **ok).count() as u64;
    m.subscribe_total = subscribes.len() as u64;
    m.subscribe_ok = subscribes.values().filter(|ok| **ok).count() as u64;

    eprintln!(
        "[{network}] contestable: lossy picked {}/{} ({:.3}) | uncontestable: lossy \
         picked {}/{} | lossy picked when not first {} | gated decisions {} | \
         lossy picked {}/{} eligible decisions ({:.3}) of {} decisions \
         (pricing on in {}) | route events to lossy {}/{} | get {}/{} ({:.3}) \
         subscribe {}/{} ({:.3}) | node-loss drops {} | judged entries: lossy {}/{} \
         over the line, clean {}/{} under it | lossy entries priced {}",
        m.contestable_lossy_picks,
        m.contestable,
        m.contestable_pick_rate(),
        m.uncontestable_lossy_picks,
        m.uncontestable,
        m.lossy_not_first_picks,
        m.gated_decisions,
        m.lossy_chosen,
        m.lossy_eligible,
        m.lossy_pick_rate(),
        m.decisions,
        m.decisions_pricing_on,
        m.route_events_lossy,
        m.route_events,
        m.get_ok,
        m.get_total,
        m.get_rate(),
        m.subscribe_ok,
        m.subscribe_total,
        m.subscribe_rate(),
        m.node_loss_drops,
        m.judged_lossy_entries_over_line,
        m.judged_lossy_entries,
        m.judged_clean_entries_under_line,
        m.judged_clean_entries,
        m.priced_lossy_entries,
    );
    m
}

fn assert_seed(seed: u64) {
    let off = run_arm(seed, false);
    let on = run_arm(seed, true);

    // 1. The switch reached every deciding thread, in both arms.
    assert!(on.decisions > 0 && off.decisions > 0, "{on:?} {off:?}");
    assert_eq!(
        on.decisions_pricing_on, on.decisions,
        "ON: every decision must see loss pricing on"
    );
    assert_eq!(
        off.decisions_pricing_on, 0,
        "OFF: every decision must see loss pricing off"
    );

    // 2. The loss is there and is measured: the injector dropped datagrams,
    // and the clean nodes' tables judge the lossy peers over the lossy line
    // and the clean peers under the exit line. Checked in both arms, since the
    // table is filled whatever routing does with it.
    for (arm, m) in [("OFF", &off), ("ON", &on)] {
        assert!(m.node_loss_drops > 0, "{arm}: no datagram lost: {m:?}");
        assert!(
            m.judged_lossy_entries >= 4,
            "{arm}: too few clean nodes measured a lossy peer: {m:?}"
        );
        assert!(
            rate(m.judged_lossy_entries_over_line, m.judged_lossy_entries) >= MIN_JUDGED_AGREEMENT,
            "{arm}: clean nodes' tables read lossy peers as clean: {m:?}"
        );
        assert!(m.judged_clean_entries >= 10, "{arm}: {m:?}");
        assert!(
            rate(m.judged_clean_entries_under_line, m.judged_clean_entries) >= MIN_JUDGED_AGREEMENT,
            "{arm}: clean nodes' tables read clean peers as lossy: {m:?}"
        );
    }

    // 3. The run is big enough to say something.
    for (arm, m) in [("OFF", &off), ("ON", &on)] {
        assert!(
            m.contestable >= MIN_CONTESTABLE_DECISIONS,
            "{arm}: too few contestable decisions (n = {}): {m:?}",
            m.contestable
        );
        assert!(m.get_total >= MIN_GETS, "{arm}: too few GETs: {m:?}");
        assert!(
            m.subscribe_total >= MIN_SUBSCRIBES,
            "{arm}: too few subscribes: {m:?}"
        );
    }

    // 4. Routed around, the outcome: the share of requests the clean nodes
    // sent to a lossy peer falls well below OFF's.
    assert!(
        off.route_events_lossy >= MIN_OFF_LOSSY_ROUTE_EVENTS,
        "OFF sent too few requests to lossy peers to compare (n = {}): {off:?}",
        off.route_events_lossy
    );
    assert!(
        on.lossy_route_share() <= MAX_ON_ROUTE_SHARE_RATIO * off.lossy_route_share(),
        "requests to lossy peers: ON {}/{} ({:.3}), OFF {}/{} ({:.3}); ON must be at \
         most {MAX_ON_ROUTE_SHARE_RATIO} of OFF",
        on.route_events_lossy,
        on.route_events,
        on.lossy_route_share(),
        off.route_events_lossy,
        off.route_events,
        off.lossy_route_share()
    );

    // 5. Routed around, the mechanism: where pricing can change the pick, ON
    // picks the lossy peer clearly less often than OFF. OFF follows the loss-blind
    // order, so it picks the lossy peer in nearly every contestable decision;
    // ON should in almost none.
    assert!(
        off.contestable_pick_rate() >= MIN_OFF_CONTESTABLE_PICK_RATE,
        "OFF picked the lossy peer in only {}/{} contestable decisions; the \
         classification does not match the loss-blind order: {off:?}",
        off.contestable_lossy_picks,
        off.contestable
    );
    assert!(
        on.contestable_pick_rate() <= MAX_ON_CONTESTABLE_PICK_RATE,
        "ON picked the lossy peer in {}/{} contestable decisions ({:.3}), OFF in \
         {}/{} ({:.3})",
        on.contestable_lossy_picks,
        on.contestable,
        on.contestable_pick_rate(),
        off.contestable_lossy_picks,
        off.contestable,
        off.contestable_pick_rate()
    );

    // 6. Success does not drop.
    assert!(
        on.get_rate() >= off.get_rate() - SUCCESS_TOLERANCE,
        "GET success fell: ON {:.3} OFF {:.3}",
        on.get_rate(),
        off.get_rate()
    );
    assert!(
        on.subscribe_rate() >= off.subscribe_rate() - SUCCESS_TOLERANCE,
        "subscribe success fell: ON {:.3} OFF {:.3}",
        on.subscribe_rate(),
        off.subscribe_rate()
    );
}

#[test]
fn loss_priced_routing_avoids_lossy_peers_seed_0001() {
    assert_seed(SEEDS[0]);
}

#[test]
fn loss_priced_routing_avoids_lossy_peers_seed_0002() {
    assert_seed(SEEDS[1]);
}
