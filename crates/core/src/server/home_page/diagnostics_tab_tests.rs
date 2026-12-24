//! The Diagnostics tab's layout (#6927): a short first card, the internal
//! counters folded behind plain explanations, and links to every card.
//!
//! Most of these render the whole page, because the question is WHERE a number
//! ends up, which a test of one card's builder cannot answer.

use super::homepage_html_for;
use super::tests::{assert_every_details_has_an_id, base_snapshot};
use crate::node::network_status::{
    BanListEntry, BanReasonSnapshot, FailureSnapshot, HealthLevel, NetworkStatusSnapshot,
};

/// A connected node with a different, recognisable number in every counter.
fn busy_snapshot() -> NetworkStatusSnapshot {
    let mut snap = base_snapshot();
    snap.health = HealthLevel::Healthy;
    snap.open_connections = 7101;
    snap.elapsed_secs = 3600;
    snap.connection_attempts = 7102;
    snap.external_address = Some("203.0.113.7:31337".parse().unwrap());
    snap.op_stats.gets = (900, 100);
    snap.nat_stats.attempts = 7103;
    snap.nat_stats.successes = 3104;
    snap.nat_stats.recent_attempts = 19;
    snap.nat_stats.recent_successes = 13;
    snap.failures.push(FailureSnapshot {
        address: "198.51.100.4:1234".parse().unwrap(),
        reason_html: "timed out".to_string(),
    });
    let ring = &mut snap.ring_stats;
    ring.connection_count = 7105;
    ring.hosted_contracts = 7106;
    ring.lattice_has_successor = true;
    ring.lattice_successor_distance = Some(0.0123);
    ring.lattice_has_predecessor = true;
    ring.lattice_predecessor_distance = Some(0.0456);
    ring.lattice_probes_issued = 7107;
    ring.lattice_probe_improvements = 7108;
    ring.updates_accepted = 7109;
    ring.updates_rate_limited = 7110;
    ring.updates_capacity_dropped = 7111;
    ring.updates_capacity_evicted = 7112;
    ring.updates_sender_budget_dropped = 7113;
    ring.updates_sender_budget_unmetered = 7114;
    ring.updates_merge_budget_dropped = 7115;
    ring.updates_merge_budget_unmetered = 7116;
    snap.fair_queue.depth_total = 7117;
    snap.fair_queue.high_water = 7118;
    snap.fair_queue.rejected_global_capacity = 7119;
    snap.fair_queue.rejected_per_contract = 7120;
    snap.fair_queue.background_shed = 7121;
    snap
}

/// The page with its embedded script and stylesheet removed.
fn page(snap: NetworkStatusSnapshot) -> String {
    let html = homepage_html_for(Some(snap), false);
    let body = html.find("<body>").expect("page has a body");
    html[body..].to_string()
}

/// One card's section. Sections are never nested, so the next closing tag ends it.
fn section<'a>(html: &'a str, id: &str) -> &'a str {
    let open = format!(r#"<section class="diag-section" id="{id}">"#);
    let start = html
        .find(&open)
        .unwrap_or_else(|| panic!("no section {id}"));
    let len = html[start..].find("</section>").expect("section closes");
    &html[start..start + len]
}

#[test]
fn first_card_is_a_short_summary() {
    let html = page(busy_snapshot());
    let first = section(&html, "diag-status");
    assert!(first.contains("Connected to 7101 peers"));
    assert!(first.contains("90% answered"), "{first}");
    assert!(
        first.contains("does not by itself mean this node is faulty"),
        "the GET share keeps its caveat (#5398)"
    );
    assert!(first.contains("203.0.113.7"));
    let tiles: Vec<&str> = first
        .match_indices(r#"class="metric-label">"#)
        .map(|(at, m)| first[at + m.len()..].split('<').next().unwrap())
        .collect();
    assert_eq!(tiles, ["Peers", "Contracts hosted"]);
    // The tile repeats the banner's count; the ring's own count is a counter.
    assert!(first.contains("7101</span>") && first.contains("7106</span>"));
    assert!(!first.contains("7105"), "two peer counts in one card");
    assert_eq!(
        first.matches("g-norm").count() + first.matches("counter-value").count(),
        0,
        "no other tiles in the first card"
    );
    assert!(
        !first.contains("timed out") && !first.contains("hole punching"),
        "ordinary connection failures are not summary information"
    );
}

#[test]
fn every_counter_moved_to_the_closed_section_with_its_value() {
    let html = page(busy_snapshot());
    let counters = section(&html, "diag-counters");
    for (label, value) in [
        ("Peers in the ring", "7105"),
        ("Failed connection attempts", "7102"),
        ("NAT hole punching", "3104/7103 successful (13/19 recent)"),
        ("Neighbor above", "yes (0.0123)"),
        ("Neighbor below", "yes (0.0456)"),
        ("Closer neighbors found", "7108/7107"),
        ("Updates accepted", "7109"),
        ("Over the rate limit", "7110"),
        ("Dropped, table full", "7111"),
        ("Table entries replaced", "7112"),
        ("Too many new contracts", "7113"),
        ("New contracts not limited", "7114"),
        ("Contract changing too fast", "7115"),
        ("Fast changes not limited", "7116"),
        ("Waiting now", "7117"),
        ("Most waiting at once", "7118"),
        ("Refused, queue full", "7119"),
        ("Refused, one contract too busy", "7120"),
        ("Background work put off", "7121"),
    ] {
        let row = format!(r#"<dt>{label}</dt><dd class="counter-value">{value}</dd>"#);
        assert!(counters.contains(&row), "missing {row} in:\n{counters}");
    }
    assert!(counters.contains("198.51.100.4:1234") && counters.contains("timed out"));

    // Closed, and reopened by dashboard.js after a refresh because it has an id.
    assert!(counters.contains(r#"<details class="counters-details" id="more-counters">"#));
    assert_every_details_has_an_id(&html);

    // Every row explains itself in visible text. A tooltip cannot be read by
    // touch or keyboard.
    let rows = counters.matches(r#"<div class="counter">"#).count();
    assert_eq!(rows, 19);
    assert_eq!(
        counters.matches(r#"<dd class="counter-note">"#).count(),
        rows
    );
    assert!(!counters.contains(r#"<dd class="counter-note"></dd>"#));
    assert!(!counters.contains(" title="));
}

/// The counters that signal a problem say so in the first card, where they are
/// visible while "More counters" is closed.
#[test]
fn a_counter_that_signals_a_problem_shows_in_the_first_card() {
    type Set = fn(&mut NetworkStatusSnapshot);
    let cases: [(&str, Set); 5] = [
        ("2500 pieces of work are waiting", |s| {
            s.fair_queue.depth_total = crate::contract::FAIR_QUEUE_BACKLOG_WARN_DEPTH;
        }),
        ("1 piece of work was refused", |s| {
            s.fair_queue.rejected_global_capacity = 1;
        }),
        ("3 updates from peers were dropped", |s| {
            s.ring_stats.updates_accepted = 997;
            s.ring_stats.updates_capacity_dropped = 3;
        }),
        (
            "limit on new contracts filled up, so 1 update was not limited",
            |s| {
                s.ring_stats.updates_sender_budget_unmetered = 1;
            },
        ),
        (
            "limit on fast-changing contracts filled up, so 1 update was not limited",
            |s| {
                s.ring_stats.updates_merge_budget_unmetered = 1;
            },
        ),
    ];
    for (text, set) in cases {
        let mut snap = base_snapshot();
        set(&mut snap);
        let html = page(snap);
        let first = section(&html, "diag-status");
        assert!(first.contains(text), "{text:?} missing from:\n{first}");
        assert_eq!(
            first[first.find("counter-notes").unwrap()..]
                .matches("<li>")
                .count(),
            1,
            "only the counter that is wrong may be named"
        );
        assert!(first.contains(r##"href="#diag-counters""##));
    }
}

/// Totals outlive the problem, so the box says what period they cover. A note
/// about right now must not carry that line.
#[test]
fn counter_notes_say_which_period_they_cover() {
    let mut now = base_snapshot();
    now.fair_queue.depth_total = crate::contract::FAIR_QUEUE_BACKLOG_WARN_DEPTH;
    assert!(!section(&page(now), "diag-status").contains("since this node started"));

    let html = page(busy_snapshot());
    let first = section(&html, "diag-status");
    let notes = &first[first.find("counter-notes").unwrap()..];
    assert_eq!(notes.matches("<li>").count(), 5, "{notes}");
    assert!(notes.contains("7119 pieces of work were refused"));
    assert!(notes.contains("7111 updates from peers were dropped"));
    assert!(notes.contains("since this node started"));
}

/// A firewall or blocked-NAT warning, and the failures that explain it, must
/// be in the first card, not in the closed section (#6842).
#[test]
fn connection_trouble_stays_in_the_first_card() {
    let failing = || {
        let mut snap = base_snapshot();
        snap.open_connections = 1;
        snap.health = HealthLevel::Degraded;
        snap.failures.push(FailureSnapshot {
            address: "198.51.100.4:1234".parse().unwrap(),
            reason_html: "timed out".to_string(),
        });
        snap
    };
    let mut gateway_only = failing();
    gateway_only.gateway_only_persisting = true;
    let mut nat_blocked = failing();
    nat_blocked.nat_stats.attempts = 10;
    nat_blocked.nat_stats.recent_attempts = 10;
    let mut disconnected = failing();
    disconnected.open_connections = 0;
    let mut old_version = failing();
    old_version.health = HealthLevel::Trouble;
    old_version.failures.push(FailureSnapshot {
        address: "198.51.100.5:1234".parse().unwrap(),
        reason_html: "Version mismatch: needs 9.9.9".to_string(),
    });
    for (snap, warnings) in [
        (gateway_only, vec!["Firewall likely blocking"]),
        (
            nat_blocked,
            vec!["0/10 successful", "Port may be blocked", "nat-advice"],
        ),
        (disconnected, vec![]),
        (old_version, vec!["needs 9.9.9"]),
    ] {
        let html = page(snap);
        let first = section(&html, "diag-status");
        for text in warnings.iter().chain(&["Connection Issues", "timed out"]) {
            assert!(first.contains(text), "{text:?} missing from:\n{first}");
        }
        let counters = section(&html, "diag-counters");
        assert!(!counters.contains("(normal)") && !counters.contains("timed out"));
    }
}

/// Values a healthy busy node shows must not read as a problem (#5770). The
/// first set is what a live gateway reported after 27 hours.
#[test]
fn normal_counter_values_raise_nothing() {
    let mut gateway = base_snapshot();
    gateway.connection_attempts = 1016;
    gateway.open_connections = 223;
    gateway.ring_stats.lattice_has_successor = true;
    gateway.ring_stats.updates_accepted = 114_695;
    gateway.ring_stats.updates_rate_limited = 253;
    gateway.fair_queue.high_water = 2183;

    // Every counter that is normal at any size, plus the two judged ones at
    // the last value that is still normal.
    let mut limits = busy_snapshot();
    limits.ring_stats.updates_accepted = 998;
    limits.ring_stats.updates_capacity_dropped = 2;
    limits.ring_stats.updates_sender_budget_unmetered = 0;
    limits.ring_stats.updates_merge_budget_unmetered = 0;
    limits.ring_stats.lattice_has_predecessor = false;
    limits.fair_queue.depth_total = crate::contract::FAIR_QUEUE_BACKLOG_WARN_DEPTH - 1;
    limits.fair_queue.rejected_global_capacity = 0;

    for snap in [base_snapshot(), gateway, limits] {
        let html = page(snap);
        let first = section(&html, "diag-status");
        assert!(!first.contains("counter-notes"), "false alarm:\n{first}");
    }
}

/// Named one by one: links and cards come from the same list, so comparing
/// them with each other cannot notice a card dropped from it.
#[test]
fn every_card_is_on_the_page() {
    let mut snap = busy_snapshot();
    snap.hosting.contract_count = 1;
    snap.telemetry_control.configurable = true;
    snap.ban_list.entries.push(BanListEntry {
        instance_id: "BannedContract".to_string(),
        reason: BanReasonSnapshot::Operator,
        expires_in_secs: 60,
    });
    let html = page(snap);
    for (id, title) in [
        ("diag-status", "Connection Status"),
        ("diag-peers", "Network Peers"),
        ("diag-transfer", "Data Transfer"),
        ("diag-telemetry", "Telemetry"),
        ("diag-hosting", "Contracts this node hosts"),
        ("diag-bans", "Contract Ban List"),
        ("diag-subscriptions", "Subscribed Contracts"),
        ("diag-operations", "Operations"),
        ("diag-counters", "More counters"),
    ] {
        let heading = format!("<h2>{title}</h2>");
        assert!(section(&html, id).contains(&heading), "{id}");
    }
    assert_eq!(html.matches(r#"class="diag-section""#).count(), 9);
}

#[test]
fn jump_links_match_the_cards_on_the_page() {
    let mut hosting = busy_snapshot();
    hosting.hosting.contract_count = 1;
    for (snap, hosted) in [
        (None, false),
        (Some(base_snapshot()), false),
        (Some(busy_snapshot()), true),
        (Some(hosting), false),
    ] {
        let html = homepage_html_for(snap, hosted);
        let html = &html[html.find("<body>").unwrap()..];
        let nav_at = html.find(r#"<nav class="diag-jump""#).expect("jump links");
        let nav = &html[nav_at..nav_at + html[nav_at..].find("</nav>").unwrap()];
        let after = |text: &str, marker: &str| -> Vec<String> {
            text.match_indices(marker)
                .map(|(at, m)| text[at + m.len()..].split('"').next().unwrap().to_string())
                .collect()
        };
        let links = after(nav, r##"href="#"##);
        let cards = after(html, r#"<section class="diag-section" id=""#);
        assert_eq!(links, cards);
        assert_eq!(links.first().map(String::as_str), Some("diag-status"));
        assert!(links.iter().all(|id| id.starts_with("diag-")));
        for id in &cards {
            assert!(
                section(html, id).contains(r#"class="card""#),
                "{id} has no card, so its link leads nowhere"
            );
        }
    }
}

#[test]
fn hosting_card_opens_in_plain_words_and_folds_the_full_explanation() {
    let mut snap = busy_snapshot();
    snap.hosting.contract_count = 1;
    let html = page(snap);
    let card = section(&html, "diag-hosting");
    let fold = card
        .find(r#"<details class="diagnostics-muted" id="hosting-explainer">"#)
        .expect("the full explanation is folded");
    let end = fold + card[fold..].find("</details>").unwrap();
    assert!(card[..fold].contains("<h2>Contracts this node hosts</h2>"));
    assert!(card[..fold].contains("Your node keeps copies of contracts"));
    assert!(!card[..fold].contains("optimization"));
    assert!(card[fold..end].contains("unified 6-axis optimization decision"));
    assert!(card[fold..end].contains("never counted against the Tier-0 count bound"));
    assert!(card[end..].contains("State headroom") && card[end..].contains("Disk headroom"));
}

#[test]
fn the_rewritten_cards_use_no_em_dashes() {
    let mut trouble = base_snapshot();
    trouble.health = HealthLevel::Trouble;
    let mut degraded = base_snapshot();
    degraded.health = HealthLevel::Degraded;
    degraded.gateway_only_persisting = true;
    let mut busy = busy_snapshot();
    busy.hosting.contract_count = 1;
    busy.hosting.budget_bytes = 100;
    busy.hosting.used_bytes = 50;
    busy.hosting.disk_total_bytes = Some(95);
    busy.hosting.disk_budget_bytes = Some(100);
    for snap in [trouble, degraded, busy] {
        let hosts = snap.hosting.contract_count > 0;
        let html = page(snap);
        let mut ids = vec!["diag-status", "diag-counters"];
        if hosts {
            ids.push("diag-hosting");
        }
        for id in ids {
            let card = section(&html, id);
            assert!(
                !card.contains('\u{2014}') && !card.contains("&mdash;"),
                "{id}:\n{card}"
            );
        }
    }
}
