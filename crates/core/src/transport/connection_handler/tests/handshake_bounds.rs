//! Bounds on the work and state a gateway spends on senders it has not
//! authenticated: the global intro decrypt bucket, demotion of groups that
//! cause many decrypts, pending handshakes, and the outdated-peer table.

use std::net::{Ipv4Addr, Ipv6Addr};
use std::time::Duration;

use super::super::mock_transport::MockSocket;
use super::super::*;
use crate::simulation::VirtualTime;

type Manager = ConnectionStateManager<MockSocket, VirtualTime>;

fn manager() -> (Manager, VirtualTime) {
    let time = VirtualTime::new();
    (ConnectionStateManager::new(time.clone()), time)
}

fn addr(s: &str) -> SocketAddr {
    s.parse().unwrap()
}

fn v4(n: u32, port: u16) -> SocketAddr {
    SocketAddr::from((Ipv4Addr::from(n), port))
}

/// Starts a gateway handshake and returns its receiver, which the caller
/// keeps alive for as long as the handshake should look pending.
fn pend(m: &mut Manager, a: SocketAddr) -> mpsc::Receiver<PacketData<UnknownEncryption>> {
    pend_seq(m, a).1
}

fn pend_seq(
    m: &mut Manager,
    a: SocketAddr,
) -> (u64, mpsc::Receiver<PacketData<UnknownEncryption>>) {
    let (tx, rx) = mpsc::channel(1);
    let seq = m
        .start_gateway_handshake(a, tx, None)
        .expect("handshake starts");
    (seq, rx)
}

/// Every source port of one IP adds to one decrypt count, so changing the
/// port does not avoid demotion; other IPs are unaffected, and the count
/// resets when the window passes.
#[test]
fn demotion_is_shared_across_source_ports() {
    let (mut m, time) = manager();
    for port in 0..GW_INTRO_DEMOTE_AFTER as u16 {
        let a = addr(&format!("192.0.2.1:{}", 40_000 + port));
        assert!(!m.intro_demoted(&a), "port {port} below the threshold");
        m.charge_intro(a);
    }
    assert!(
        m.intro_demoted(&addr("192.0.2.1:50000")),
        "a fresh port of the same IP must find the group demoted"
    );
    assert!(
        !m.intro_demoted(&addr("192.0.2.2:40000")),
        "another IP has its own count"
    );
    time.advance(GW_INTRO_COUNT_WINDOW + Duration::from_millis(1));
    assert!(
        !m.intro_demoted(&addr("192.0.2.1:50000")),
        "the count resets after the window"
    );
}

/// IPv6 senders are grouped by /64: interface identifiers within one prefix
/// share a count, a different prefix does not. An IPv4-mapped address counts
/// as the IPv4 address it carries, not as one big group.
#[test]
fn demotion_groups_ipv6_by_64_prefix() {
    let (mut m, _time) = manager();
    for i in 0..GW_INTRO_DEMOTE_AFTER {
        let a = SocketAddr::from((Ipv6Addr::new(0x2001, 0xdb8, 0, 1, 0, 0, 0, i as u16), 1000));
        m.charge_intro(a);
    }
    let same_prefix = SocketAddr::from((Ipv6Addr::new(0x2001, 0xdb8, 0, 1, 9, 9, 9, 9), 2000));
    let other_prefix = SocketAddr::from((Ipv6Addr::new(0x2001, 0xdb8, 0, 2, 0, 0, 0, 1), 1000));
    assert!(m.intro_demoted(&same_prefix));
    assert!(!m.intro_demoted(&other_prefix));

    for i in 0..GW_INTRO_DEMOTE_AFTER {
        m.charge_intro(SocketAddr::from((
            Ipv4Addr::new(198, 51, 100, 1).to_ipv6_mapped(),
            1000 + i as u16,
        )));
    }
    assert!(m.intro_demoted(&addr("198.51.100.1:5")));
    assert!(
        !m.intro_demoted(&addr("198.51.100.2:5")),
        "a mapped address must not pull every IPv4 address into its group"
    );
}

/// Test builds only: a simulation runs every node on one loopback address, so
/// loopback senders are grouped per socket address there (as the punch budget
/// does); otherwise the whole simulation is one group held to half of each
/// restart-ramp window. Release builds group loopback like any other address.
#[test]
fn test_builds_group_loopback_senders_per_socket_address() {
    let (mut m, _time) = manager();
    for _ in 0..GW_INTRO_DEMOTE_AFTER {
        m.charge_intro(addr("[::1]:1000"));
        m.charge_intro(addr("127.0.0.1:1000"));
    }
    assert!(m.intro_demoted(&addr("[::1]:1000")));
    assert!(m.intro_demoted(&addr("127.0.0.1:1000")));
    assert!(!m.intro_demoted(&addr("[::1]:1001")));
    assert!(!m.intro_demoted(&addr("127.0.0.1:1001")));
    assert_eq!(
        intro_group(addr("[::ffff:127.0.0.1]:1000")),
        intro_group(addr("127.0.0.1:1000")),
        "a mapped loopback address is the IPv4 loopback it carries"
    );
}

/// The count table cannot grow past its limit however many groups are
/// charged; at the limit the least recently charged group is forgotten, and
/// a new group is always recorded.
#[test]
fn intro_count_table_is_bounded_and_forgets_the_least_recent() {
    let (mut m, _time) = manager();
    let base = 0x0a00_0000u32;
    for i in 0..GW_MAX_TRACKED_INTRO_GROUPS as u32 {
        m.charge_intro(v4(base + i, 1000));
    }
    assert_eq!(m.intro_counts.len(), GW_MAX_TRACKED_INTRO_GROUPS);
    // Group 0 is charged again, so group 1 is now the least recent.
    m.charge_intro(v4(base, 1000));
    let newcomer = addr("203.0.113.9:1000");
    m.charge_intro(newcomer);
    assert_eq!(m.intro_counts.len(), GW_MAX_TRACKED_INTRO_GROUPS);
    assert!(m.intro_counts.contains(&intro_group(newcomer)));
    assert!(m.intro_counts.contains(&intro_group(v4(base, 0))));
    assert!(
        !m.intro_counts.contains(&intro_group(v4(base + 1, 0))),
        "the least recently charged group is the one forgotten"
    );
}

/// Expired count entries are removed by the periodic sweep.
#[test]
fn intro_count_entries_expire() {
    let (mut m, time) = manager();
    m.charge_intro(addr("192.0.2.1:1"));
    m.cleanup_expired();
    assert_eq!(m.intro_counts.len(), 1, "still inside the window");
    time.advance(GW_INTRO_COUNT_WINDOW + Duration::from_millis(1));
    m.cleanup_expired();
    assert!(m.intro_counts.is_empty());
}

/// There is no per-group limit on pending handshakes: one address with many
/// pending handshakes is admitted without evicting any of them. Only the
/// global limit evicts.
#[test]
fn one_group_with_many_pending_handshakes_is_still_admitted() {
    let (mut m, _time) = manager();
    let mut keep = Vec::new();
    for port in 0..64u16 {
        let a = addr(&format!("192.0.2.1:{}", 40_000 + port));
        assert_eq!(m.gateway_admission(), GatewayAdmission::Admit);
        keep.push(pend(&mut m, a));
    }
    assert_eq!(m.gateway_admission(), GatewayAdmission::Admit);
    assert_eq!(m.gateway_pending(), 64);
}

/// At the global limit the oldest pending handshake overall is evicted, in
/// the order handshakes started, never the newcomer refused.
#[test]
fn at_the_global_limit_the_oldest_handshake_is_evicted() {
    let (mut m, _time) = manager();
    let mut keep = Vec::new();
    // Descending addresses, so start order and address order disagree.
    let top = 0x0a00_0000u32 + GW_MAX_PENDING_HANDSHAKES as u32;
    for i in 0..GW_MAX_PENDING_HANDSHAKES as u32 {
        let a = v4(top - i, 1000);
        assert_eq!(m.gateway_admission(), GatewayAdmission::Admit);
        keep.push(pend(&mut m, a));
    }
    assert_eq!(m.gateway_pending(), GW_MAX_PENDING_HANDSHAKES);
    let newcomer = addr("203.0.113.1:1000");
    assert_eq!(
        m.gateway_admission(),
        GatewayAdmission::EvictOldest(v4(top, 1000))
    );
    m.evict_gateway_handshake(&v4(top, 1000));
    assert_eq!(m.gateway_pending(), GW_MAX_PENDING_HANDSHAKES - 1);
    assert_eq!(m.gateway_admission(), GatewayAdmission::Admit);
    keep.push(pend(&mut m, newcomer));
    assert_eq!(
        m.gateway_admission(),
        GatewayAdmission::EvictOldest(v4(top - 1, 1000)),
        "the next oldest goes next, not the newcomer just admitted"
    );
}

/// A handshake that ends by completing or failing leaves the pending count,
/// so the count never holds an entry that is not pending.
#[test]
fn an_ended_handshake_leaves_the_pending_count() {
    let (mut m, _time) = manager();
    let (a, _a) = pend_seq(&mut m, addr("192.0.2.1:1"));
    let (b, _b) = pend_seq(&mut m, addr("192.0.2.2:1"));
    assert_eq!(m.gateway_pending(), 2);
    m.fail_gateway_handshake(&addr("192.0.2.1:1"), a);
    let (inbound, _rx) = mpsc::channel(1);
    assert!(m.complete_gateway_handshake(addr("192.0.2.2:1"), b, inbound));
    assert_eq!(m.gateway_pending(), 0);
    assert_eq!(m.gateway_admission(), GatewayAdmission::Admit);
}

/// A task that finished before its handshake was evicted still delivers its
/// result. A newer handshake at the same address must not be completed or
/// failed by it.
#[test]
fn an_evicted_handshakes_result_does_not_touch_a_newer_one() {
    let (mut m, _time) = manager();
    let a = addr("192.0.2.1:1");
    let (old, _old) = pend_seq(&mut m, a);
    m.evict_gateway_handshake(&a);
    let (new, _new) = pend_seq(&mut m, a);
    assert_ne!(old, new);

    let (stale_inbound, _stale_rx) = mpsc::channel(1);
    assert!(!m.complete_gateway_handshake(a, old, stale_inbound));
    m.fail_gateway_handshake(&a, old);
    assert!(
        m.has_gateway_handshake(&a),
        "the evicted handshake's result must leave the newer one pending"
    );
    assert_eq!(m.gateway_pending(), 1);

    let (inbound, _rx) = mpsc::channel(1);
    assert!(m.complete_gateway_handshake(a, new, inbound));
    assert!(m.is_established(&a));
}

/// Evicting a handshake cancels its task, so the evicted handshake cannot
/// complete or hold resources.
#[tokio::test]
async fn evicting_a_handshake_cancels_its_task() {
    let (mut m, _time) = manager();
    let task = tokio::spawn(std::future::pending::<()>());
    let a = addr("192.0.2.1:1");
    let (tx, _rx) = mpsc::channel(1);
    assert!(
        m.start_gateway_handshake(a, tx, Some(task.abort_handle()))
            .is_some()
    );
    m.evict_gateway_handshake(&a);
    let joined = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("the task ends");
    assert!(joined.unwrap_err().is_cancelled());
    assert_eq!(m.gateway_pending(), 0);
}

/// Stale-entry removal looks only at the sender's own IP: it removes a closed
/// session there and leaves live sessions and other IPs alone.
#[test]
fn remove_stale_from_ip_touches_only_that_ip() {
    let (mut m, _time) = manager();
    let establish = |m: &mut Manager, a: &str| {
        let a = addr(a);
        let (seq, _hs) = pend_seq(m, a);
        let (inbound, rx) = mpsc::channel(1);
        assert!(m.complete_gateway_handshake(a, seq, inbound));
        rx
    };
    let dead_same_ip = establish(&mut m, "192.0.2.1:1000");
    let _live_same_ip = establish(&mut m, "192.0.2.1:1001");
    let dead_other_ip = establish(&mut m, "192.0.2.2:1000");
    drop(dead_same_ip);
    drop(dead_other_ip);

    m.remove_stale_from_ip(addr("192.0.2.1:2000"));
    assert!(m.get_state(&addr("192.0.2.1:1000")).is_none());
    assert!(m.is_established(&addr("192.0.2.1:1001")));
    assert!(
        m.get_state(&addr("192.0.2.2:1000")).is_some(),
        "another IP's entry is not this call's business"
    );
}

/// The outdated-peer table cannot grow past its limit, and the newest entry
/// is always kept.
#[test]
fn outdated_peer_table_is_bounded() {
    let mut table = outdated_peer_table();
    for i in 0..(MAX_OUTDATED_PEERS + 100) as u32 {
        table.put(v4(0x0a00_0000 + i, 1), u64::from(i));
        assert!(table.len() <= MAX_OUTDATED_PEERS);
    }
    let last = v4(0x0a00_0000 + MAX_OUTDATED_PEERS as u32 + 99, 1);
    assert!(table.contains(&last));
    assert!(
        !table.contains(&v4(0x0a00_0000, 1)),
        "the oldest is forgotten"
    );
}

/// The gateway's decrypt bucket holds a burst and refills at its rate.
#[test]
fn gateway_decrypt_bucket_holds_a_burst_and_refills_at_its_rate() {
    let time = VirtualTime::new();
    let mut bucket = legacy_responder::DecryptBucket::new(
        time.clone(),
        GW_INTRO_DECRYPTS_PER_SEC,
        GW_INTRO_DECRYPT_BURST,
    );
    for i in 0..GW_INTRO_DECRYPT_BURST {
        assert!(bucket.try_take(), "token {i} of the burst");
    }
    assert!(!bucket.try_take());
    time.advance(Duration::from_secs(1));
    let mut taken = 0;
    while bucket.try_take() {
        taken += 1;
    }
    assert_eq!(taken, GW_INTRO_DECRYPT_BURST.min(GW_INTRO_DECRYPTS_PER_SEC));
    time.advance(Duration::from_millis(10));
    let mut taken = 0;
    while bucket.try_take() {
        taken += 1;
    }
    assert_eq!(taken, GW_INTRO_DECRYPTS_PER_SEC / 100);
}

/// The bucket reports half full until more than half its burst is taken.
#[test]
fn gateway_decrypt_bucket_reports_half_full() {
    let time = VirtualTime::new();
    let mut bucket = legacy_responder::DecryptBucket::new(
        time.clone(),
        GW_INTRO_DECRYPTS_PER_SEC,
        GW_INTRO_DECRYPT_BURST,
    );
    for _ in 0..GW_INTRO_DECRYPT_BURST / 2 {
        assert!(bucket.at_least_half_full());
        assert!(bucket.try_take());
    }
    assert!(
        bucket.at_least_half_full(),
        "exactly half is still half full"
    );
    assert!(bucket.try_take());
    assert!(!bucket.at_least_half_full());
    time.advance(Duration::from_secs(1));
    assert!(bucket.at_least_half_full(), "refilled");
}

/// Each gateway intro event is recorded in its own counter.
#[test]
fn each_gateway_intro_event_records_its_own_counter() {
    use crate::transport::metrics::TransportMetrics;
    let metrics = TransportMetrics::new();
    let events = [
        (GwIntroEvent::BucketDrop, 2),
        (GwIntroEvent::DemotionDenied, 3),
        (GwIntroEvent::Eviction, 5),
        (GwIntroEvent::RampWindowFull, 7),
        (GwIntroEvent::RampGroupShare, 11),
        (GwIntroEvent::RampRefusedAfterDecrypt, 13),
        (GwIntroEvent::NoSessionKey, 17),
    ];
    for (event, n) in events {
        for _ in 0..n {
            record_gw_intro(&metrics, event);
        }
    }
    let snap = metrics.take_snapshot().expect("counted events");
    assert_eq!(
        [
            snap.gw_intro_bucket_drops,
            snap.gw_intro_demotion_denials,
            snap.gw_handshake_evictions,
            snap.gw_ramp_window_full_refusals,
            snap.gw_ramp_group_share_refusals,
            snap.gw_ramp_refusals_after_decrypt,
            snap.gw_intro_no_session_key,
        ],
        [2, 3, 5, 7, 11, 13, 17]
    );
}

/// Source with comments removed (`//` to end of line, and `/* */`). String
/// literals in the scraped region hold no `//` or `/*`.
fn strip_comments(src: &str) -> String {
    let mut out = String::with_capacity(src.len());
    let mut rest = src;
    while !rest.is_empty() {
        let line_comment = rest.find("//");
        let block_comment = rest.find("/*");
        match (line_comment, block_comment) {
            (Some(l), b) if b.is_none_or(|b| l < b) => {
                out.push_str(&rest[..l]);
                rest = &rest[l..];
                rest = rest.find('\n').map_or("", |n| &rest[n..]);
            }
            (_, Some(b)) => {
                out.push_str(&rest[..b]);
                rest = &rest[b..];
                rest = rest.find("*/").map_or("", |e| &rest[e + 2..]);
            }
            _ => {
                out.push_str(rest);
                rest = "";
            }
        }
    }
    out
}

/// The body of the method whose signature line is `signature`, which must
/// be unique: from that line to the first line holding only its closing
/// brace at the same indentation.
fn method_body<'a>(src: &'a str, signature: &str) -> &'a str {
    assert_eq!(
        src.matches(signature).count(),
        1,
        "`{signature}` must name exactly one method"
    );
    let at = src.find(signature).unwrap();
    let line_start = src[..at].rfind('\n').map_or(0, |n| n + 1);
    let indent = &src[line_start..at];
    assert!(
        indent.chars().all(|c| c == ' '),
        "`{signature}` must start its line"
    );
    let close = format!("\n{indent}}}\n");
    let end = src[at..]
        .find(&close)
        .unwrap_or_else(|| panic!("end of `{signature}`"))
        + at;
    &src[at..end]
}

/// The listener's gateway branch applies every bound, in this order: cheap
/// drops first, a full ramp window and the group's ramp share before any
/// token is spent, demotion before the global decrypt bucket, the group
/// charge before the decrypt, the admission plan before the ramp, eviction
/// only once the ramp admitted and a session key was drawn, and the address's
/// restart slot recorded once the handshake is admitted. A restart never ends
/// the session here: it starts a handshake beside it. A source scrape bounded
/// to the listener method, because the listener loop owns the sockets and
/// tasks; comments are
/// stripped and each step must start a line, so a commented-out step fails.
/// A step listed twice must appear exactly twice, in the listed places.
/// The listener tests below check the behaviour.
#[test]
fn gateway_listener_applies_the_bounds_in_order() {
    let src = include_str!("../../connection_handler.rs");
    let production = &src[..src
        .find("pub mod mock_transport")
        .expect("mock_transport module")];
    let code = strip_comments(production);
    let body = method_body(&code, "async fn listen(mut self) -> TransportError {");
    let start_anchor = "self.connections.remove_stale_from_ip(remote_addr);";
    let end_anchor = "gw_connection_tasks.push(tag_gateway_task(task, seq));";
    assert_eq!(body.matches(start_anchor).count(), 1, "unique start anchor");
    assert_eq!(body.matches(end_anchor).count(), 1, "unique end anchor");
    let start = body.find(start_anchor).unwrap();
    let end = body.find(end_anchor).unwrap();
    assert!(start < end, "the branch starts before it ends");
    let branch = &body[start..end];
    let lines: Vec<&str> = branch.lines().map(str::trim).collect();
    let steps = [
        "if !packet_data.is_intro_packet() || size < GW_MIN_INTRO_LEN {",
        "if !gateway_restart && !self.connections.can_start_gateway_handshake(&remote_addr) {",
        "let ramp = self.gw_rate_limiter.window();",
        "if self.gw_rate_limiter.is_full(ramp) {",
        "self.count_gw_intro(GwIntroEvent::RampWindowFull);",
        "if group_full {",
        "self.count_gw_intro(GwIntroEvent::RampGroupShare);",
        "let demoted = self.connections.intro_demoted(&remote_addr);",
        "let below_half = demoted && !self.gw_decrypt_bucket.at_least_half_full();",
        "if below_half && !self.connections.demoted_token_due(&remote_addr) {",
        "self.count_gw_intro(GwIntroEvent::DemotionDenied);",
        "if !self.gw_decrypt_bucket.try_take() {",
        "self.count_gw_intro(GwIntroEvent::BucketDrop);",
        "self.connections.spend_demoted_token(remote_addr);",
        "self.connections.charge_intro(remote_addr);",
        "let Some(intro) = decrypt_intro(&self.this_peer_keypair.secret, packet_data.data()) else {",
        "if (gateway_restart || outdated_intro) && !intro_is_compatible(&intro) {",
        "if gateway_restart && self.answer_repeated_restart_intro(&intro, remote_addr) {",
        "if gateway_restart && self.connections.restart_answered(&remote_addr) {",
        "let Some(intro_key) = intro_outbound_key(&intro) else {",
        "outdated_peer.pop(&remote_addr);",
        "let admission = self.connections.gateway_admission_for(&remote_addr);",
        "if admission == GatewayAdmission::Refuse {",
        "if !self.gw_rate_limiter.accept_in(ramp) {",
        "self.count_gw_intro(GwIntroEvent::RampRefusedAfterDecrypt);",
        "self.connections.take_ramp_slot(remote_addr, start);",
        "let Some(inbound_key_bytes) = self.accepted_keys.next() else {",
        "self.count_gw_intro(GwIntroEvent::NoSessionKey);",
        "self.connections.record_asym_attempt(remote_addr);",
        "if let GatewayAdmission::EvictOldest(oldest) = admission {",
        "self.count_gw_intro(GwIntroEvent::Eviction);",
        "self.connections.evict_gateway_handshake(&oldest);",
        "let (gw_ongoing_connection, packets_sender) = self.gateway_connection(intro, remote_addr, inbound_key_bytes);",
        "let started = if gateway_restart {",
        "self.connections.start_restart_handshake(remote_addr, packets_sender, Some(task.abort_handle()), inbound_key_bytes, intro_key)",
        "self.connections.start_gateway_handshake(remote_addr, packets_sender, Some(task.abort_handle()))",
        "let Some(seq) = started else {",
    ];
    let mut last = None;
    for (i, step) in steps.iter().enumerate() {
        let listed = steps.iter().filter(|s| *s == step).count();
        let nth = steps[..i].iter().filter(|s| *s == step).count();
        let at: Vec<usize> = lines
            .iter()
            .enumerate()
            .filter(|(_, l)| l.starts_with(step))
            .map(|(i, _)| i)
            .collect();
        assert_eq!(
            at.len(),
            listed,
            "gateway branch must run `{step}` exactly {listed} time(s)"
        );
        if let Some((prev, prev_step)) = last {
            assert!(at[nth] > prev, "`{step}` must come after `{prev_step}`");
        }
        last = Some((at[nth], step));
    }
    assert!(
        !branch.contains("is_rate_limited"),
        "an intro from an unknown address is not throttled per IP:port"
    );
    assert!(
        !branch.contains("remove_established"),
        "an intro must not end an established session"
    );
    // Besides the gateway branch, the listener decrypts only an intro from an
    // outdated address that does not go to that branch (a non-gateway, or an
    // address with a live state), and it takes a bucket token first.
    assert_eq!(
        body.matches("decrypt_intro(").count(),
        2,
        "two decrypt sites"
    );
    assert!(!body.contains("try_decrypt_asym"), "no other decrypt");
    let outdated = &body[..start];
    let take = outdated
        .find("if !self.gw_decrypt_bucket.try_take() {")
        .expect("the outdated path takes a token");
    let decrypt = outdated
        .find("decrypt_intro(")
        .expect("the outdated path decrypts");
    assert!(take < decrypt, "a token before the outdated path's decrypt");
    // A gateway sends restart intros to the bounded path above: the
    // unbounded `restart_intro` is called only in the else arm of an
    // `if self.is_gateway`.
    let calls: Vec<usize> = body
        .match_indices("self.restart_intro(")
        .map(|(i, _)| i)
        .collect();
    assert_eq!(calls.len(), 2, "two restart_intro call sites");
    for at in calls {
        let before = &body[..at];
        let branch = before
            .rfind("if self.is_gateway {")
            .expect("restart_intro under an is_gateway branch");
        let arm = &before[branch..];
        assert!(
            arm.trim_end().ends_with("} else {") && arm.matches("if ").count() == 1,
            "restart_intro only in the non-gateway arm: {arm}"
        );
    }
}

/// The scrape's comment stripper removes both comment forms, so the scrape
/// cannot be satisfied by a commented-out step.
#[test]
fn strip_comments_removes_line_and_block_comments() {
    let src = "a();\n    // b();\nc(); /* d();\n e(); */ f();\n";
    let code = strip_comments(src);
    assert!(code.contains("a();") && code.contains("c();") && code.contains("f();"));
    assert!(!code.contains("b();") && !code.contains("d();") && !code.contains("e();"));
}

/// The scrape's region ends at the method's own closing brace, so a step
/// moved into the next method is not found.
#[test]
fn method_body_stops_at_the_methods_closing_brace() {
    let src = "impl X {\n    fn a(&self) {\n        if x {\n            one();\n        }\n    }\n\n    fn b(&self) {\n        two();\n    }\n}\n";
    let body = method_body(src, "fn a(&self) {");
    assert!(body.contains("one();"));
    assert!(!body.contains("two();"));
}

/// Listener-level tests: a real gateway listener on virtual time, fed
/// datagrams from any source address, authenticated or not.
mod listener {
    use super::*;
    use crate::transport::crypto::PACKET_TYPE_INTRO;
    use crate::transport::packet_data::MAX_PACKET_SIZE;
    use crate::transport::ramp::GW_RAMP_PHASE1_DURATION;
    use crate::transport::ramp::GW_RAMP_PHASE2_DURATION;
    use mock_transport::{Channels, MockDatagram, create_mock_gateway_on, inject_datagram};

    struct Gw {
        channels: Channels,
        vt: VirtualTime,
        public: TransportPublicKey,
        addr: SocketAddr,
        socket: Arc<MockSocket>,
        conns: mpsc::Receiver<PeerConnection<MockSocket, VirtualTime>>,
        handler: OutboundConnectionHandler<MockSocket, VirtualTime>,
        sent: u64,
    }

    impl Gw {
        async fn start() -> Self {
            let channels: Channels = Arc::new(crate::util::compact_dashmap());
            let vt = VirtualTime::new();
            let (public, handler, conns, addr, socket) =
                create_mock_gateway_on(channels.clone(), vt.clone()).await;
            Self {
                channels,
                vt,
                public,
                addr,
                socket,
                conns,
                handler,
                sent: 0,
            }
        }

        /// A gateway whose restart ramp is over.
        async fn past_ramp() -> Self {
            let gw = Self::start().await;
            gw.advance(GW_RAMP_PHASE2_DURATION + Duration::from_secs(1))
                .await;
            gw
        }

        fn send(&mut self, from: SocketAddr, data: &[u8]) {
            inject_datagram(&self.channels, self.addr, from, data);
            self.sent += 1;
        }

        /// Returns once the listener has read every datagram sent to it and
        /// the tasks it woke have run.
        async fn settle(&self) {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
            while self.socket.delivered() < self.sent {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "the listener read {} of {} datagrams",
                    self.socket.delivered(),
                    self.sent
                );
                tokio::task::yield_now().await;
            }
            for _ in 0..64 {
                tokio::task::yield_now().await;
            }
        }

        async fn advance(&self, by: Duration) {
            self.vt.advance(by);
            self.settle().await;
        }

        /// Connections the gateway accepted since the last call.
        fn accepted(&mut self) -> Vec<PeerConnection<MockSocket, VirtualTime>> {
            let mut out = Vec::new();
            while let Ok(conn) = self.conns.try_recv() {
                out.push(conn);
            }
            out
        }
    }

    fn cipher(key: [u8; 16]) -> Aes128Gcm {
        Aes128Gcm::new(&key.into())
    }

    /// An intro to the gateway, as a joiner sends it.
    fn intro(gw: &TransportPublicKey, key: [u8; 16]) -> Vec<u8> {
        let mut payload = PROTOC_VERSION.to_vec();
        payload.extend_from_slice(&key);
        PacketData::<_, MAX_PACKET_SIZE>::encrypt_with_pubkey(&payload, gw)
            .data()
            .to_vec()
    }

    /// A joiner at a chosen address: it can read the gateway's ack and
    /// answer it to complete the handshake.
    struct Joiner {
        addr: SocketAddr,
        key: [u8; 16],
        intro: Vec<u8>,
        rx: mpsc::UnboundedReceiver<MockDatagram>,
    }

    impl Joiner {
        fn new(gw: &Gw, addr: SocketAddr) -> Self {
            let mut key = [0u8; 16];
            GlobalRng::fill_bytes(&mut key);
            let (tx, rx) = mpsc::unbounded_channel();
            gw.channels.insert(addr, tx);
            Self {
                addr,
                key,
                intro: intro(&gw.public, key),
                rx,
            }
        }

        fn send_intro(&self, gw: &mut Gw) {
            gw.send(self.addr, &self.intro);
        }

        /// The gateway's session key, if its success ack has arrived.
        fn gateway_key(&mut self) -> Option<[u8; 16]> {
            while let Ok(datagram) = self.rx.try_recv() {
                let packet = PacketData::<_, MAX_PACKET_SIZE>::from_buf(datagram.data());
                let Ok(ack) = packet.try_decrypt_sym(&cipher(self.key)) else {
                    continue;
                };
                let msg = SymmetricMessage::deser(ack.data()).expect("an ack");
                if let Some((key, _, _)) = ack_ok_parts(&msg.payload) {
                    return Some(key);
                }
            }
            None
        }

        /// Answer the gateway's ack, which completes the handshake.
        fn complete(&self, gw: &mut Gw, gateway_key: [u8; 16]) {
            let ack = SymmetricMessage::ack_ok(&cipher(gateway_key), self.key, gw.addr)
                .expect("serializable ack");
            gw.send(self.addr, ack.data());
        }
    }

    /// Intro-typed datagrams from an address that cannot start a handshake
    /// (one-byte ones, and full-length ones that do not decrypt) do not stop
    /// a join from that address: its intro afterwards is admitted and
    /// completes. The full-length ones demote the address's group, which only
    /// matters while the bucket is under half full; they arrive at 40 per
    /// second, which the bucket refills faster than.
    #[tokio::test]
    async fn intros_that_cannot_start_a_handshake_leave_a_join_from_the_address_admitted() {
        let mut gw = Gw::past_ramp().await;
        let group_ip = Ipv4Addr::new(192, 0, 2, 50);
        let mut joiner = Joiner::new(&gw, SocketAddr::from((group_ip, 4000)));
        let junk_per_kind = 2 * GW_INTRO_DEMOTE_AFTER as u16;
        let mut junk = vec![0xA5u8; GW_MIN_INTRO_LEN + 40];
        junk[0] = PACKET_TYPE_INTRO;
        for i in 0..junk_per_kind {
            gw.send(
                SocketAddr::from((group_ip, 10_000 + i)),
                &[PACKET_TYPE_INTRO],
            );
            gw.send(SocketAddr::from((group_ip, 20_000 + i)), &junk);
            if i % 4 == 3 {
                gw.advance(Duration::from_millis(100)).await;
            }
        }
        gw.settle().await;

        joiner.send_intro(&mut gw);
        gw.settle().await;
        let key = joiner
            .gateway_key()
            .expect("the gateway answers the address's intro");
        joiner.complete(&mut gw, key);
        gw.settle().await;
        let accepted: Vec<_> = gw.accepted().iter().map(|c| c.remote_addr()).collect();
        assert_eq!(accepted, vec![joiner.addr]);
    }

    /// With intros arriving at 1000 per second from many addresses, the
    /// gateway stays at its pending-handshake limit, and a joiner retrying
    /// every 100 ms with a 1.5 s round trip still completes: the decrypt
    /// bucket admits at most 400 handshakes per second, and a handshake is
    /// evicted only after the limit's worth of newer ones, so it lives at
    /// least (1024 - 100) / 400 = 2.3 s. The joiner's intro lands at a varying
    /// place among each 10 ms batch, as it would on a real link. Ends before
    /// any other handshake's own 5 s ack wait runs out, so the limit is never
    /// relieved by timeouts.
    #[tokio::test]
    async fn a_handshake_at_the_pending_limit_lives_long_enough_to_complete() {
        const STEP: Duration = Duration::from_millis(10);
        const OTHERS_PER_STEP: u32 = 10;
        const HONEST_FROM_STEP: u32 = 240; // 2.4 s
        const HONEST_EVERY: u32 = 10; // 100 ms
        const RTT_STEPS: u32 = 150; // 1.5 s
        const LAST_STEP: u32 = 490; // 4.9 s

        let mut gw = Gw::past_ramp().await;
        let mut other_key = [0u8; 16];
        GlobalRng::fill_bytes(&mut other_key);
        let copied = intro(&gw.public, other_key);
        let mut honest = Joiner::new(&gw, addr("198.51.100.7:4000"));
        let mut next_source = 0x0a00_0000u32;
        let mut lcg = 0x2545_f491u32;
        let mut admitted_at = None;
        let mut completed = false;

        for step in 0..=LAST_STEP {
            let honest_slot = if admitted_at.is_none()
                && step >= HONEST_FROM_STEP
                && (step - HONEST_FROM_STEP) % HONEST_EVERY == 0
            {
                lcg = lcg.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                Some((lcg >> 16) % (OTHERS_PER_STEP + 1))
            } else {
                None
            };
            for slot in 0..=OTHERS_PER_STEP {
                if honest_slot == Some(slot) {
                    honest.send_intro(&mut gw);
                }
                if slot < OTHERS_PER_STEP {
                    gw.send(v4(next_source, 1000), &copied);
                    next_source += 1;
                }
            }
            gw.settle().await;
            if step == HONEST_FROM_STEP {
                assert!(
                    gw.socket.sent() >= GW_MAX_PENDING_HANDSHAKES,
                    "the pending limit is full before the joiner starts"
                );
            }
            if admitted_at.is_none() {
                if let Some(key) = honest.gateway_key() {
                    admitted_at = Some((step, key));
                }
            }
            if let Some((at, key)) = admitted_at {
                if step == at + RTT_STEPS {
                    honest.complete(&mut gw, key);
                    gw.settle().await;
                }
            }
            if gw.accepted().iter().any(|c| c.remote_addr() == honest.addr) {
                completed = true;
                break;
            }
            gw.advance(STEP).await;
        }
        assert!(
            admitted_at.is_some(),
            "the joiner's intro was never admitted"
        );
        assert!(completed, "the joiner's handshake did not complete");
    }

    /// During the restart ramp (5 joins per second), one address sends a
    /// valid intro from a new port every millisecond. It takes two slots of
    /// each window, and its intros beyond that are refused before any decrypt
    /// token is spent, so the bucket is never short. Three joiners from other
    /// groups, each resending every 200 ms, are all admitted within 2 s.
    #[tokio::test]
    async fn a_high_rate_group_takes_its_share_and_others_still_get_ramp_slots() {
        const STEP: Duration = Duration::from_millis(10);
        const PER_STEP: u16 = 10;
        let mut gw = Gw::start().await;
        let mut key = [0u8; 16];
        GlobalRng::fill_bytes(&mut key);
        let copied = intro(&gw.public, key);
        let mut joiners: Vec<(Joiner, Option<u32>)> = (0..3)
            .map(|i| (Joiner::new(&gw, v4(0xc633_6420 + i, 4000)), None))
            .collect();
        let mut port = 1024u16;
        let last_step = 199; // 2 s
        for step in 0..=last_step {
            for _ in 0..PER_STEP {
                gw.send(SocketAddr::from(([192, 0, 2, 1], port)), &copied);
                port = port.checked_add(1).unwrap_or(1024);
            }
            if step % 20 == 5 {
                for (joiner, at) in &joiners {
                    if at.is_none() {
                        joiner.send_intro(&mut gw);
                    }
                }
            }
            gw.settle().await;
            for (joiner, at) in &mut joiners {
                if at.is_none() && joiner.gateway_key().is_some() {
                    *at = Some(step);
                }
            }
            gw.advance(STEP).await;
        }
        let at: Vec<_> = joiners.iter().map(|(_, at)| *at).collect();
        assert!(
            at.iter().all(Option::is_some),
            "every joiner is admitted within 2 s: {at:?}"
        );
        assert_eq!(
            count(&gw, GwIntroEvent::BucketDrop),
            0,
            "the group's refused intros spend no decrypt token"
        );
    }

    /// Honest traffic from one NAT address: four established sessions, then
    /// forty peers each sending its intro three times. The copies of a
    /// pending handshake's intro cost nothing, but forty handshakes take the
    /// group past the demotion threshold. Without global pressure a demoted
    /// group is still admitted, so every peer joins.
    #[tokio::test]
    async fn forty_peers_behind_one_address_all_join() {
        const PEERS: u16 = 40;
        const _: () = assert!(PEERS as u32 > GW_INTRO_DEMOTE_AFTER);
        let mut gw = Gw::past_ramp().await;
        let ip = Ipv4Addr::new(203, 0, 113, 5);
        let mut sessions = Vec::new();
        for port in 6000..6004 {
            let mut joiner = Joiner::new(&gw, SocketAddr::from((ip, port)));
            joiner.send_intro(&mut gw);
            gw.settle().await;
            let key = joiner.gateway_key().expect("ack for an established peer");
            joiner.complete(&mut gw, key);
            gw.settle().await;
            sessions.extend(gw.accepted());
        }
        assert_eq!(sessions.len(), 4);

        let mut peers: Vec<Joiner> = (5000..5000 + PEERS)
            .map(|port| Joiner::new(&gw, SocketAddr::from((ip, port))))
            .collect();
        for _copy in 0..3 {
            for peer in &peers {
                peer.send_intro(&mut gw);
            }
        }
        gw.settle().await;
        for peer in &mut peers {
            let key = peer.gateway_key().expect("every peer is answered");
            peer.complete(&mut gw, key);
        }
        gw.settle().await;
        let mut joined: Vec<SocketAddr> = gw.accepted().iter().map(|c| c.remote_addr()).collect();
        joined.sort();
        let expected: Vec<SocketAddr> = peers.iter().map(|p| p.addr).collect();
        assert_eq!(joined, expected);
        assert!(
            sessions.iter().all(|c| !c.inbound_closed()),
            "the established sessions are untouched"
        );
    }

    /// An intro carrying a version no node is compatible with (its sender
    /// requires a newer release than any that exists).
    fn incompatible_intro(gw: &TransportPublicKey, key: [u8; 16]) -> Vec<u8> {
        let mut payload = vec![0xFF, 255, 255, 0xFF, 0xFF, 0xFF, 0xFF, 1];
        assert_eq!(payload.len(), PROTOC_VERSION.len());
        payload.extend_from_slice(&key);
        PacketData::<_, MAX_PACKET_SIZE>::encrypt_with_pubkey(&payload, gw)
            .data()
            .to_vec()
    }

    /// Intros from addresses recently refused for their version are charged
    /// to their group like any other: one address whose 600 ports are all in
    /// the outdated table, each resending once every 1.2 s (500 intros a
    /// second, more than the bucket refills), is demoted, so it uses only
    /// the upper half of the bucket and joiners from other groups, one every
    /// 100 ms with a single intro each, are all admitted.
    #[tokio::test]
    async fn outdated_addresses_are_charged_to_their_group() {
        const PORTS: u16 = 600;
        const STEP: Duration = Duration::from_millis(10);
        const PER_STEP: u16 = 5; // each port every 1.2 s
        let mut gw = Gw::past_ramp().await;
        let ip = Ipv4Addr::new(192, 0, 2, 99);
        let mut key = [0u8; 16];
        GlobalRng::fill_bytes(&mut key);
        let old = incompatible_intro(&gw.public, key);

        // Each port's first intro is admitted and refused for its version,
        // which puts the port in the outdated table. Batches of 40 stay
        // within the upper half of the bucket once the group is demoted.
        let before = gw.socket.sent();
        for batch in 0..PORTS / 40 + 1 {
            for port in batch * 40..((batch + 1) * 40).min(PORTS) {
                gw.send(SocketAddr::from((ip, 10_000 + port)), &old);
            }
            gw.advance(Duration::from_millis(250)).await;
        }
        assert_eq!(
            gw.socket.sent() - before,
            PORTS as usize,
            "every port was refused for its version"
        );
        // Past the demotion window and every port's one-second limit.
        gw.advance(GW_INTRO_COUNT_WINDOW + Duration::from_secs(1))
            .await;
        let denied_before = count(&gw, GwIntroEvent::DemotionDenied);

        let mut joiners = Vec::new();
        let mut next_port = 0u16;
        let mut lcg = 0x0bad_5eedu32;
        for step in 0..300u32 {
            let slot = if step % 10 == 5 {
                lcg = lcg.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                Some((lcg >> 16) as u16 % (PER_STEP + 1))
            } else {
                None
            };
            for i in 0..=PER_STEP {
                if slot == Some(i) {
                    let joiner = Joiner::new(&gw, v4(0xc633_6500 + step, 4000));
                    joiner.send_intro(&mut gw);
                    joiners.push(joiner);
                }
                if i < PER_STEP {
                    gw.send(SocketAddr::from((ip, 10_000 + next_port)), &old);
                    next_port = (next_port + 1) % PORTS;
                }
            }
            gw.advance(STEP).await;
        }
        assert!(
            count(&gw, GwIntroEvent::DemotionDenied) > denied_before,
            "the outdated ports' decrypts demote their group"
        );
        let unanswered: Vec<SocketAddr> = joiners
            .iter_mut()
            .filter_map(|j| j.gateway_key().is_none().then_some(j.addr))
            .collect();
        assert_eq!(joiners.len(), 30);
        assert!(unanswered.is_empty(), "not admitted: {unanswered:?}");
    }

    /// An address refused for its version that then sends a compatible
    /// intro is admitted and completes its handshake. The address is in the
    /// outdated table in between: a second intro within a second of the
    /// first is not answered (an unknown address's intro has no per-address
    /// limit, so it would be).
    #[tokio::test]
    async fn an_outdated_address_that_upgrades_joins() {
        let mut gw = Gw::past_ramp().await;
        let mut joiner = Joiner::new(&gw, addr("198.51.100.60:4000"));
        let mut key = [0u8; 16];
        GlobalRng::fill_bytes(&mut key);
        gw.send(joiner.addr, &incompatible_intro(&gw.public, key));
        gw.settle().await;
        assert!(joiner.gateway_key().is_none(), "refused for its version");
        gw.advance(Duration::from_millis(100)).await;
        joiner.send_intro(&mut gw);
        gw.settle().await;
        assert!(
            joiner.gateway_key().is_none(),
            "the outdated address is limited to one intro per second"
        );
        gw.advance(Duration::from_millis(1100)).await;

        let key = establish_key(&mut gw, &mut joiner).await;
        joiner.complete(&mut gw, key);
        gw.settle().await;
        let accepted: Vec<_> = gw.accepted().iter().map(|c| c.remote_addr()).collect();
        assert_eq!(accepted, vec![joiner.addr]);
    }

    /// The gateway dials an address it recently refused for its version, and
    /// the remote, now upgraded, sends its own intro (a simultaneous open).
    /// The intro goes to the gateway's NAT traversal for that address, which
    /// answers it, rather than to the gateway intro path, which would drop it
    /// while that traversal holds the address.
    #[tokio::test]
    async fn an_outdated_address_the_gateway_dials_reaches_its_nat_traversal() {
        let mut gw = Gw::past_ramp().await;
        let mut remote = Joiner::new(&gw, addr("198.51.100.61:4000"));
        let mut key = [0u8; 16];
        GlobalRng::fill_bytes(&mut key);
        gw.send(remote.addr, &incompatible_intro(&gw.public, key));
        gw.settle().await;
        assert!(remote.gateway_key().is_none(), "refused for its version");
        gw.advance(Duration::from_millis(1100)).await;

        let remote_public = TransportKeypair::new().public;
        let sent_before = gw.socket.sent();
        let dial = gw.handler.connect(remote_public, remote.addr).await;
        let dial = GlobalExecutor::spawn(dial);
        gw.settle().await;
        assert!(
            gw.socket.sent() > sent_before,
            "premise: the gateway is dialling"
        );

        remote.send_intro(&mut gw);
        gw.settle().await;
        gw.advance(Duration::from_millis(250)).await;
        assert!(
            remote.gateway_key().is_some(),
            "the gateway's traversal answers the remote's intro"
        );
        dial.abort();
    }

    /// A gateway that refused `addr` for its version and, over a second later,
    /// is dialling the node now there.
    struct OutdatedDial {
        dial: tokio::task::JoinHandle<
            Result<PeerConnection<MockSocket, VirtualTime>, TransportError>,
        >,
        remote: Joiner,
        /// The gateway's session key, read from its intro.
        gateway_key: [u8; 16],
    }

    async fn dial_an_outdated_address(gw: &mut Gw, addr: SocketAddr) -> OutdatedDial {
        let mut remote = Joiner::new(gw, addr);
        let mut key = [0u8; 16];
        GlobalRng::fill_bytes(&mut key);
        gw.send(addr, &incompatible_intro(&gw.public, key));
        gw.settle().await;
        assert!(remote.gateway_key().is_none(), "refused for its version");
        gw.advance(Duration::from_millis(1100)).await;

        let keypair = TransportKeypair::new();
        let dial = gw.handler.connect(keypair.public.clone(), addr).await;
        let dial = GlobalExecutor::spawn(dial);
        gw.settle().await;
        let mut gateway_key = None;
        while let Ok(datagram) = remote.rx.try_recv() {
            if let Some(plain) = decrypt_intro(&keypair.secret, datagram.data()) {
                gateway_key = intro_outbound_key(&plain);
            }
        }
        OutdatedDial {
            dial,
            remote,
            gateway_key: gateway_key.expect("premise: the gateway is dialling"),
        }
    }

    /// Whether the gateway still holds `remote`'s address as outdated: there,
    /// an intro-typed datagram too short to be an intro uses up the address's
    /// one intro per second, so the intro after it is not answered. For any
    /// other address the short one costs nothing.
    async fn is_marked_outdated(gw: &mut Gw, remote: &mut Joiner) -> bool {
        gw.advance(Duration::from_millis(1100)).await;
        // The ack that ended the gateway's own dial would read as an answer.
        while remote.rx.try_recv().is_ok() {}
        gw.send(remote.addr, &[PACKET_TYPE_INTRO]);
        remote.send_intro(gw);
        gw.settle().await;
        remote.gateway_key().is_none()
    }

    /// The gateway dials an address it recently refused for its version, and
    /// the node now there only answers (it sends no intro of its own, as a
    /// gateway does not). Its ack reaches the dial, the data after it reaches
    /// the session, and the address no longer counts as outdated.
    #[tokio::test]
    async fn an_outdated_address_that_only_answers_a_dial_connects() {
        let mut gw = Gw::past_ramp().await;
        let OutdatedDial {
            dial,
            mut remote,
            gateway_key,
        } = dial_an_outdated_address(&mut gw, addr("198.51.100.62:4000")).await;

        remote.complete(&mut gw, gateway_key);
        gw.settle().await;
        assert!(dial.is_finished(), "the ack completes the dial");
        let mut session = dial.await.unwrap().expect("the dial succeeds");

        let sent = b"data after the ack".to_vec();
        let data = SymmetricMessage::serialize_msg_to_packet_data(
            FIRST_DATA_PACKET_ID,
            sent.clone(),
            &cipher(gateway_key),
            vec![],
        )
        .expect("serializable");
        gw.send(remote.addr, data.data());
        gw.settle().await;
        let received = tokio::time::timeout(Duration::from_secs(10), session.recv())
            .await
            .expect("the data reaches the session")
            .expect("the session is open");
        assert_eq!(received, sent);

        assert!(!is_marked_outdated(&mut gw, &mut remote).await);
    }

    /// A node that is still outdated answers the dial with a version refusal.
    /// The dial fails on it at once rather than at its deadline, and the
    /// address still counts as outdated.
    #[tokio::test]
    async fn an_outdated_address_that_refuses_a_dial_fails_it_and_stays_outdated() {
        let mut gw = Gw::past_ramp().await;
        let OutdatedDial {
            dial,
            mut remote,
            gateway_key,
        } = dial_an_outdated_address(&mut gw, addr("198.51.100.63:4000")).await;

        let refusal =
            SymmetricMessage::ack_error(&cipher(gateway_key)).expect("serializable refusal");
        gw.send(remote.addr, refusal.data());
        gw.settle().await;
        assert!(dial.is_finished(), "the refusal ends the dial");
        assert!(dial.await.unwrap().is_err());

        assert!(is_marked_outdated(&mut gw, &mut remote).await);
    }

    async fn establish_key(gw: &mut Gw, joiner: &mut Joiner) -> [u8; 16] {
        joiner.send_intro(gw);
        gw.settle().await;
        joiner
            .gateway_key()
            .expect("the upgraded address is admitted")
    }

    /// Full-length intros that do not decrypt.
    fn junk_intro() -> Vec<u8> {
        let mut junk = vec![0xA5u8; GW_MIN_INTRO_LEN + 40];
        junk[0] = PACKET_TYPE_INTRO;
        junk
    }

    /// One address sends intros that do not decrypt at 2000 per second. Once
    /// demoted it may use only the upper half of the decrypt bucket (and one
    /// token per second below it), so joiners from other groups, arriving
    /// among its intros, are still admitted and complete.
    #[tokio::test]
    async fn one_demoted_sender_uses_at_most_half_the_decrypt_bucket() {
        const STEP: Duration = Duration::from_millis(10);
        const JUNK_PER_STEP: u32 = 20;
        let mut gw = Gw::past_ramp().await;
        let sender_addr = addr("192.0.2.66:7000");
        let junk = junk_intro();
        let mut joiners = Vec::new();
        for step in 0..60u32 {
            for _ in 0..JUNK_PER_STEP {
                gw.send(sender_addr, &junk);
            }
            if step % 10 == 9 {
                let joiner = Joiner::new(&gw, v4(0xc633_6400 + step, 4000));
                joiner.send_intro(&mut gw);
                joiners.push(joiner);
            }
            gw.advance(STEP).await;
        }
        assert_eq!(joiners.len(), 6);
        for joiner in &mut joiners {
            let key = joiner
                .gateway_key()
                .unwrap_or_else(|| panic!("{} is answered", joiner.addr));
            joiner.complete(&mut gw, key);
        }
        gw.settle().await;
        let mut joined: Vec<SocketAddr> = gw.accepted().iter().map(|c| c.remote_addr()).collect();
        joined.sort();
        let mut expected: Vec<SocketAddr> = joiners.iter().map(|j| j.addr).collect();
        expected.sort();
        assert_eq!(joined, expected);
    }

    /// Valid intros from many ports of one address demote its group. While
    /// the bucket is at least half full that does not stop a join from the
    /// address: its intro is admitted and completes.
    #[tokio::test]
    async fn a_demoted_group_still_joins_while_the_bucket_is_half_full() {
        let mut gw = Gw::past_ramp().await;
        let group_ip = Ipv4Addr::new(192, 0, 2, 77);
        let mut other_key = [0u8; 16];
        GlobalRng::fill_bytes(&mut other_key);
        let copied = intro(&gw.public, other_key);
        for port in 0..(GW_INTRO_DEMOTE_AFTER + 8) as u16 {
            gw.send(SocketAddr::from((group_ip, 10_000 + port)), &copied);
        }
        gw.settle().await;

        let mut joiner = Joiner::new(&gw, SocketAddr::from((group_ip, 4000)));
        joiner.send_intro(&mut gw);
        gw.settle().await;
        let key = joiner
            .gateway_key()
            .expect("the demoted group's intro is admitted");
        joiner.complete(&mut gw, key);
        gw.settle().await;
        let accepted: Vec<_> = gw.accepted().iter().map(|c| c.remote_addr()).collect();
        assert_eq!(accepted, vec![joiner.addr]);
    }

    /// Establishes `joiner`'s session and returns the gateway's side of it.
    async fn establish(
        gw: &mut Gw,
        joiner: &mut Joiner,
    ) -> PeerConnection<MockSocket, VirtualTime> {
        joiner.send_intro(gw);
        gw.settle().await;
        let key = joiner.gateway_key().expect("ack");
        joiner.complete(gw, key);
        gw.settle().await;
        let mut accepted = gw.accepted();
        assert_eq!(accepted.len(), 1);
        accepted.pop().unwrap()
    }

    fn count(gw: &Gw, event: GwIntroEvent) -> u64 {
        gw_intro_test_counts::get(gw.addr, event)
    }

    /// A new intro on an established session (a restarted peer) goes through
    /// the global decrypt bucket, at most once per second per address, and
    /// the old session ends only when the new handshake completes. With the
    /// bucket empty the intro is not decrypted and the session survives; a
    /// second intro inside the same second is dropped even with the bucket
    /// refilled; an intro with an incompatible version leaves the session
    /// too. An admitted intro starts a handshake beside the session, and the
    /// completed handshake replaces it.
    #[tokio::test]
    async fn a_restart_intro_takes_a_token_and_ends_the_session_only_on_completion() {
        let mut gw = Gw::past_ramp().await;
        let peer = addr("198.51.100.20:4000");
        let mut first = Joiner::new(&gw, peer);
        let session = establish(&mut gw, &mut first).await;
        // Past the second in which copies of the join's own intro go to the
        // session; the bucket is full again.
        gw.advance(Duration::from_millis(1100)).await;

        // Empty the bucket from senders that are not demoted.
        let junk = junk_intro();
        for i in 0..GW_INTRO_DECRYPT_BURST as u32 {
            gw.send(v4(0x0a00_0000 + i, 1000), &junk);
        }
        gw.settle().await;
        assert_eq!(count(&gw, GwIntroEvent::BucketDrop), 0);

        let mut restarted = Joiner::new(&gw, peer);
        restarted.send_intro(&mut gw);
        gw.settle().await;
        assert!(
            restarted.gateway_key().is_none(),
            "no token, so no handshake"
        );
        assert_eq!(
            count(&gw, GwIntroEvent::BucketDrop),
            1,
            "the restart intro was refused by the bucket, and counted once"
        );
        assert!(
            !session.inbound_closed(),
            "the session must survive an intro the gateway did not admit"
        );

        gw.advance(Duration::from_millis(500)).await;
        restarted.send_intro(&mut gw);
        gw.settle().await;
        assert!(
            restarted.gateway_key().is_none(),
            "a second restart intro inside the second is not decrypted"
        );
        assert!(!session.inbound_closed());

        // An intro with a version this gateway cannot talk to does not end
        // the session.
        gw.advance(Duration::from_millis(600)).await;
        let mut payload = vec![0u8; PROTOC_VERSION.len()];
        payload.extend_from_slice(&restarted.key);
        let incompatible =
            PacketData::<_, MAX_PACKET_SIZE>::encrypt_with_pubkey(&payload, &gw.public);
        gw.send(peer, incompatible.data());
        gw.settle().await;
        assert!(
            !session.inbound_closed(),
            "an incompatible intro must not end the session"
        );

        gw.advance(Duration::from_millis(1100)).await;
        restarted.send_intro(&mut gw);
        gw.settle().await;
        let key = restarted
            .gateway_key()
            .expect("the restart is admitted once the bucket refills");
        assert!(
            !session.inbound_closed(),
            "an admitted restart keeps the old session until it completes"
        );
        restarted.complete(&mut gw, key);
        gw.settle().await;
        let accepted: Vec<_> = gw.accepted().iter().map(|c| c.remote_addr()).collect();
        assert_eq!(accepted, vec![peer]);
        assert!(
            session.inbound_closed(),
            "the completed restart ends the old session"
        );
    }

    /// A restart intro the ramp refuses leaves the session in place: during
    /// the restart ramp (5 joins per second), with the window's slots taken by
    /// other groups, a restarted peer's intro is refused before decrypt, and
    /// the old session survives until a later window admits it and the
    /// handshake completes.
    #[tokio::test]
    async fn a_restart_intro_the_ramp_refuses_keeps_the_session() {
        let mut gw = Gw::start().await;
        let peer = addr("198.51.100.22:4000");
        let mut first = Joiner::new(&gw, peer);
        let session = establish(&mut gw, &mut first).await;
        gw.advance(Duration::from_millis(1100)).await;

        let mut others: Vec<Joiner> = (0..5)
            .map(|i| Joiner::new(&gw, v4(0xc633_6440 + i, 4000)))
            .collect();
        for other in &others {
            other.send_intro(&mut gw);
        }
        gw.settle().await;
        assert_eq!(others.iter_mut().filter_map(|j| j.gateway_key()).count(), 5);

        let mut restarted = Joiner::new(&gw, peer);
        restarted.send_intro(&mut gw);
        gw.settle().await;
        assert!(restarted.gateway_key().is_none(), "the window is full");
        assert_eq!(count(&gw, GwIntroEvent::RampWindowFull), 1);
        assert!(
            !session.inbound_closed(),
            "a refused restart must not end the session"
        );

        gw.advance(Duration::from_millis(1100)).await;
        restarted.send_intro(&mut gw);
        gw.settle().await;
        let key = restarted.gateway_key().expect("the next window admits it");
        assert!(!session.inbound_closed());
        restarted.complete(&mut gw, key);
        gw.settle().await;
        assert_eq!(gw.accepted().len(), 1);
        assert!(session.inbound_closed());
    }

    /// A copy of a joiner's intro that arrives after its session is up
    /// (reordered or duplicated on the path) is dropped: it does not start a
    /// new handshake or end the session.
    #[tokio::test]
    async fn a_late_copy_of_the_join_intro_keeps_the_session() {
        let mut gw = Gw::past_ramp().await;
        let mut joiner = Joiner::new(&gw, addr("198.51.100.21:4000"));
        let session = establish(&mut gw, &mut joiner).await;
        gw.advance(Duration::from_millis(100)).await;
        joiner.send_intro(&mut gw);
        gw.settle().await;
        assert!(
            joiner.gateway_key().is_none(),
            "no new handshake for a late copy"
        );
        assert!(!session.inbound_closed(), "the session is kept");
    }

    /// A demoted group may take one token per second below the half-full
    /// mark. While other senders keep the bucket under half full (1000 intros
    /// per second from addresses that are not demoted), a joiner from the
    /// demoted group, sending an intro every 200 ms, is admitted within its
    /// 3 s attempt.
    #[tokio::test]
    async fn a_demoted_group_still_joins_while_the_bucket_is_under_half() {
        const STEP: Duration = Duration::from_millis(10);
        const OTHERS_PER_STEP: u32 = 10;
        let mut gw = Gw::past_ramp().await;
        let group_ip = Ipv4Addr::new(192, 0, 2, 78);
        let mut key = [0u8; 16];
        GlobalRng::fill_bytes(&mut key);
        let copied = intro(&gw.public, key);
        for port in 0..(GW_INTRO_DEMOTE_AFTER + 8) as u16 {
            gw.send(SocketAddr::from((group_ip, 10_000 + port)), &copied);
        }
        gw.settle().await;

        let junk = junk_intro();
        let mut next = 0x0a00_0000u32;
        let mut joiner = Joiner::new(&gw, SocketAddr::from((group_ip, 4000)));
        let mut lcg = 0x1234_5679u32;
        let mut admitted = false;
        for step in 0..400u32 {
            let attempt = step >= 100 && (step - 100) % 20 == 0;
            let slot = if attempt {
                lcg = lcg.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                Some((lcg >> 16) % (OTHERS_PER_STEP + 1))
            } else {
                None
            };
            for i in 0..=OTHERS_PER_STEP {
                if slot == Some(i) {
                    joiner.send_intro(&mut gw);
                }
                if i < OTHERS_PER_STEP {
                    gw.send(v4(next, 1000), &junk);
                    next += 1;
                }
            }
            gw.settle().await;
            if joiner.gateway_key().is_some() {
                admitted = true;
                break;
            }
            gw.advance(STEP).await;
        }
        // Fifteen attempts, the last at step 380 (3.8 s), so within 3 s of the first.
        assert!(admitted, "not admitted within 3 s");
        assert!(
            count(&gw, GwIntroEvent::BucketDrop) > 0,
            "the bucket was under pressure"
        );
    }

    /// A restart herd behind one address: fifteen peers, each resending
    /// every 200 ms until answered, during the restart ramp (5 joins per
    /// second). The group takes two slots of each window, so all fifteen
    /// join by the eighth window (7 s), and none of its windows takes more
    /// than two.
    #[tokio::test]
    async fn a_restart_herd_behind_one_address_joins_at_its_group_share() {
        let mut gw = Gw::start().await;
        let ip = Ipv4Addr::new(203, 0, 113, 9);
        let mut peers: Vec<(Joiner, bool)> = (5000..5015)
            .map(|port| (Joiner::new(&gw, SocketAddr::from((ip, port))), false))
            .collect();
        let mut per_window = [0usize; 8];
        for tick in 0..=35 {
            for (peer, answered) in &mut peers {
                if !*answered {
                    peer.send_intro(&mut gw);
                }
            }
            gw.settle().await;
            for (peer, answered) in &mut peers {
                if !*answered && peer.gateway_key().is_some() {
                    *answered = true;
                    per_window[tick / 5] += 1;
                }
            }
            if tick < 35 {
                gw.advance(Duration::from_millis(200)).await;
            }
        }
        let answered = peers.iter().filter(|(_, a)| *a).count();
        assert_eq!(answered, 15, "every peer is admitted in eight ramp windows");
        assert!(
            per_window.iter().all(|&n| n <= 2),
            "at most two per window: {per_window:?}"
        );
        assert!(
            count(&gw, GwIntroEvent::RampGroupShare) > 0,
            "the ramp refused some"
        );
    }

    /// During the first ramp phase (5 joins per second), 150 joiners from
    /// their own addresses and 150 joiners behind one address each resend
    /// every 200 ms until answered, spread over the 200 ms, so intros keep
    /// arriving after each second's slots are taken (about 1500 per second,
    /// more than the decrypt bucket refills). An intro arriving once the
    /// second's slots are taken is refused before it is decrypted or counted
    /// against its group, so the group is not demoted by intros the ramp
    /// refuses, and it gets close to its share of the slots: half of the 100
    /// slots in 20 s, capped at two per second, is 40. The main check is that
    /// the group is never demoted. The test also asks for at least 28 slots
    /// (35 with the refusal before decrypt, 26 without it); the exact number
    /// depends on the order the peers are inserted in.
    #[tokio::test]
    async fn a_large_group_gets_its_share_of_a_full_ramp() {
        const SINGLES: u32 = 150;
        const GROUP: u16 = 150;
        const STEP: Duration = Duration::from_millis(10);
        const RESEND_STEPS: u32 = 20; // 200 ms
        const STEPS: u32 = 2000; // 20 s, all in the first phase
        const _: () =
            assert!(STEP.as_nanos() * (STEPS as u128) < GW_RAMP_PHASE1_DURATION.as_nanos());
        let mut gw = Gw::start().await;
        let group_ip = Ipv4Addr::new(203, 0, 113, 77);
        let mut lcg = 0x5eed_1234u32;
        let mut phase = || {
            lcg = lcg.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (lcg >> 8) % RESEND_STEPS
        };
        // (joiner, in the group, resend phase, answered)
        let mut peers: Vec<(Joiner, bool, u32, bool)> = Vec::new();
        for i in 0..SINGLES {
            let joiner = Joiner::new(&gw, v4(0xc633_7000 + i, 4000));
            peers.push((joiner, false, phase(), false));
        }
        for p in 0..GROUP {
            let joiner = Joiner::new(&gw, SocketAddr::from((group_ip, 5000 + p)));
            peers.push((joiner, true, phase(), false));
        }
        for step in 0..STEPS {
            for (joiner, _, at, answered) in &peers {
                if !*answered && step % RESEND_STEPS == *at {
                    joiner.send_intro(&mut gw);
                }
            }
            gw.settle().await;
            for (joiner, _, _, answered) in &mut peers {
                if !*answered && joiner.gateway_key().is_some() {
                    *answered = true;
                }
            }
            if step + 1 < STEPS {
                gw.advance(STEP).await;
            }
        }
        let group_slots = peers.iter().filter(|(_, g, _, a)| *g && *a).count();
        let all_slots = peers.iter().filter(|(_, _, _, a)| *a).count();
        assert_eq!(
            count(&gw, GwIntroEvent::DemotionDenied),
            0,
            "the group is not demoted by intros the ramp refuses \
             (it got {group_slots} of {all_slots} slots)"
        );
        assert!(
            group_slots >= 28,
            "the group got {group_slots} of {all_slots} slots"
        );
    }

    /// An intro refused because its group's ramp share is used spends no
    /// decrypt token: during the restart ramp a group takes its two slots,
    /// then sends 150 more valid intros in the same window, more than the
    /// bucket's burst of 100. The bucket is untouched by them, so three other
    /// groups' intros right after are all decrypted and admitted.
    #[tokio::test]
    async fn an_intro_over_its_groups_ramp_share_spends_no_token() {
        let mut gw = Gw::start().await;
        let mut key = [0u8; 16];
        GlobalRng::fill_bytes(&mut key);
        let copied = intro(&gw.public, key);
        for port in 10_000..10_152u16 {
            gw.send(SocketAddr::from(([192, 0, 2, 3], port)), &copied);
        }
        gw.settle().await;
        assert_eq!(gw.socket.sent(), 2, "the group's two slots");
        assert_eq!(count(&gw, GwIntroEvent::RampGroupShare), 150);
        let mut others: Vec<Joiner> = (0..3)
            .map(|i| Joiner::new(&gw, v4(0xc633_6460 + i, 4000)))
            .collect();
        for other in &others {
            other.send_intro(&mut gw);
        }
        gw.settle().await;
        assert_eq!(
            count(&gw, GwIntroEvent::BucketDrop),
            0,
            "no token was short"
        );
        let admitted = others.iter_mut().filter_map(|j| j.gateway_key()).count();
        assert_eq!(admitted, 3, "the rest of the window goes to other groups");
    }

    /// During the restart ramp, one group's intros take at most half of a
    /// window, whether it is demoted or not (5 slots: 2), and the rest stays
    /// open for other groups. Past the first phase (20 slots) it takes 10.
    #[tokio::test]
    async fn one_group_takes_at_most_half_of_a_ramp_window() {
        let mut gw = Gw::start().await;
        let mut key = [0u8; 16];
        GlobalRng::fill_bytes(&mut key);
        let copied = intro(&gw.public, key);
        let mut port = 10_000u16;
        let mut window = |gw: &mut Gw, n: u16| {
            for _ in 0..n {
                gw.send(SocketAddr::from(([192, 0, 2, 1], port)), &copied);
                port += 1;
            }
        };
        window(&mut gw, 10);
        gw.settle().await;
        assert_eq!(gw.socket.sent(), 2, "two of the group's ten are admitted");
        assert_eq!(count(&gw, GwIntroEvent::RampGroupShare), 8);
        let mut others: Vec<Joiner> = (0..4)
            .map(|i| Joiner::new(&gw, v4(0xc633_6430 + i, 4000)))
            .collect();
        for other in &others {
            other.send_intro(&mut gw);
        }
        gw.settle().await;
        let admitted = others.iter_mut().filter_map(|j| j.gateway_key()).count();
        assert_eq!(admitted, 3, "the other three slots go to other groups");

        gw.advance(GW_RAMP_PHASE1_DURATION + Duration::from_secs(1))
            .await;
        let before = gw.socket.sent();
        window(&mut gw, 30);
        gw.settle().await;
        assert_eq!(gw.socket.sent() - before, 10, "half of a 20-slot window");
    }

    /// At the pending limit the oldest pending handshake is evicted to admit
    /// a newer one, so no more than the limit are pending: once the limit's
    /// worth of newer handshakes are admitted, the first one is gone and its
    /// answer completes nothing, while the newest completes. The eviction is
    /// counted once.
    #[tokio::test]
    async fn the_oldest_pending_handshake_is_evicted_at_the_limit() {
        let mut gw = Gw::past_ramp().await;
        let mut first = Joiner::new(&gw, addr("198.51.100.50:4000"));
        first.send_intro(&mut gw);
        gw.settle().await;
        let first_key = first.gateway_key().expect("first is admitted");
        gw.advance(Duration::from_millis(250)).await;

        let mut key = [0u8; 16];
        GlobalRng::fill_bytes(&mut key);
        let copied = intro(&gw.public, key);
        let others = GW_MAX_PENDING_HANDSHAKES as u32 - 1;
        let mut sent = 0;
        while sent < others {
            let batch = (others - sent).min(GW_INTRO_DECRYPT_BURST as u32);
            for _ in 0..batch {
                gw.send(v4(0x0a00_0000 + sent, 1000), &copied);
                sent += 1;
            }
            gw.settle().await;
            gw.advance(Duration::from_millis(250)).await;
        }
        assert_eq!(
            count(&gw, GwIntroEvent::BucketDrop),
            0,
            "every one was decrypted"
        );
        assert_eq!(
            count(&gw, GwIntroEvent::Eviction),
            0,
            "at the limit, not past it"
        );

        let mut last = Joiner::new(&gw, addr("198.51.100.51:4000"));
        last.send_intro(&mut gw);
        gw.settle().await;
        let last_key = last.gateway_key().expect("last is admitted");
        assert_eq!(count(&gw, GwIntroEvent::Eviction), 1);

        first.complete(&mut gw, first_key);
        last.complete(&mut gw, last_key);
        gw.settle().await;
        let accepted: Vec<_> = gw.accepted().iter().map(|c| c.remote_addr()).collect();
        assert_eq!(accepted, vec![last.addr], "the first handshake was evicted");
    }

    /// Each refusal is counted once, where it is decided: during the restart
    /// ramp (5 per second) seven intros from seven groups at once give two
    /// window-full refusals before decrypt; past the ramp, a demoted sender
    /// below the half-full mark takes its one token for the second and is
    /// denied the next.
    #[tokio::test]
    async fn refusals_are_counted_where_they_are_decided() {
        let mut gw = Gw::start().await;
        let mut joiners: Vec<Joiner> = (0..7)
            .map(|i| Joiner::new(&gw, v4(0xc633_6410 + i, 4000)))
            .collect();
        for joiner in &joiners {
            joiner.send_intro(&mut gw);
        }
        gw.settle().await;
        let admitted = joiners.iter_mut().filter_map(|j| j.gateway_key()).count();
        assert_eq!(admitted, 5);
        assert_eq!(count(&gw, GwIntroEvent::RampWindowFull), 2);
        assert_eq!(count(&gw, GwIntroEvent::RampGroupShare), 0);
        assert_eq!(count(&gw, GwIntroEvent::RampRefusedAfterDecrypt), 0);
        assert_eq!(count(&gw, GwIntroEvent::BucketDrop), 0);
        assert_eq!(count(&gw, GwIntroEvent::DemotionDenied), 0);

        let mut gw = Gw::past_ramp().await;
        let junk = junk_intro();
        let sender = addr("192.0.2.90:7000");
        for _ in 0..GW_INTRO_DEMOTE_AFTER {
            gw.send(sender, &junk);
        }
        // Others take the bucket under half full: 100 - 32 - 20 = 48.
        for i in 0..20u32 {
            gw.send(v4(0x0a00_0000 + i, 1000), &junk);
        }
        gw.settle().await;
        gw.send(sender, &junk);
        gw.settle().await;
        assert_eq!(
            count(&gw, GwIntroEvent::DemotionDenied),
            0,
            "the first one below half takes the second's token"
        );
        gw.send(sender, &junk);
        gw.settle().await;
        assert_eq!(count(&gw, GwIntroEvent::DemotionDenied), 1);
        assert_eq!(count(&gw, GwIntroEvent::BucketDrop), 0);
        assert_eq!(count(&gw, GwIntroEvent::RampWindowFull), 0);
        assert_eq!(count(&gw, GwIntroEvent::RampGroupShare), 0);
    }

    /// Intros at an address whose session just closed cannot start a
    /// handshake, so they use none of the ramp: during the restart ramp (5
    /// joins per second) a window's worth of them leaves the whole window open
    /// for other groups.
    #[tokio::test]
    async fn intros_at_a_recently_closed_address_use_no_ramp_slot() {
        use crate::transport::ramp::GW_RAMP_PHASE1_RATE;
        let mut gw = Gw::start().await;
        let closed = addr("198.51.100.30:4000");
        let mut joiner = Joiner::new(&gw, closed);
        let session = establish(&mut gw, &mut joiner).await;
        drop(session);
        gw.advance(Duration::from_millis(1100)).await;
        // A packet on the dropped session moves it to recently closed.
        let data = SymmetricMessage::ack_ok(&cipher(joiner.key), joiner.key, gw.addr).expect("ack");
        gw.send(closed, data.data());
        gw.settle().await;

        for _ in 0..GW_RAMP_PHASE1_RATE {
            joiner.send_intro(&mut gw);
        }
        gw.settle().await;
        assert!(joiner.gateway_key().is_none(), "no handshake while closed");
        let mut others: Vec<Joiner> = (0..GW_RAMP_PHASE1_RATE as u32)
            .map(|i| Joiner::new(&gw, v4(0xc633_6450 + i, 4000)))
            .collect();
        for other in &others {
            other.send_intro(&mut gw);
        }
        gw.settle().await;
        let admitted = others.iter_mut().filter_map(|j| j.gateway_key()).count();
        assert_eq!(
            admitted, GW_RAMP_PHASE1_RATE as usize,
            "the whole window is still open for other groups"
        );
    }

    /// Intro-typed datagrams shorter than any real intro, from many source addresses
    /// at once, cost nothing: they take no decrypt token, so an
    /// honest intro right after them is admitted.
    #[tokio::test]
    async fn short_intros_take_no_decrypt_token() {
        let mut gw = Gw::past_ramp().await;
        for i in 0..(2 * GW_INTRO_DECRYPT_BURST) as u32 {
            let mut short = vec![0xA5u8; GW_MIN_INTRO_LEN - 1];
            short[0] = PACKET_TYPE_INTRO;
            gw.send(v4(0x0a00_0000 + i, 1000), &short);
        }
        gw.settle().await;
        let mut joiner = Joiner::new(&gw, addr("198.51.100.40:4000"));
        joiner.send_intro(&mut gw);
        gw.settle().await;
        assert!(
            joiner.gateway_key().is_some(),
            "the honest intro is admitted"
        );
    }
}
