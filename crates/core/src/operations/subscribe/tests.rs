//! Structural pin tests for the SUBSCRIBE module.
//!
//! Anchors: the unsubscribe inbound handler shape, the SUBSCRIBE
//! dispatch site in `node.rs`, the wire-format compatibility of
//! `SubscribeMsg::ForwardingAck`, and the sub-op GET migration.

use super::*;

/// Source-grep pin (#4361 / #4365): `prepare_initial_request` must
/// consult `bootstrap_gateway_target` before giving up, so a
/// freshly-bootstrapped node (empty ring) routes its initial
/// Subscribe::Request via a configured gateway instead of failing flat
/// with `NoHostingPeers`. The ring-connection fallback above scans only
/// promoted ring peers (`get_connections_by_location`), which an
/// empty-ring node has none of, even though it holds a live transient
/// gateway connection.
#[test]
fn prepare_initial_request_uses_bootstrap_gateway_fallback() {
    const SOURCE: &str = include_str!("../subscribe.rs");
    let fn_start = SOURCE
        .find("pub(super) async fn prepare_initial_request(")
        .expect("prepare_initial_request must exist in subscribe.rs");
    let fn_end = SOURCE[fn_start..]
        .find("\nasync fn complete_local_subscription(")
        .map(|off| fn_start + off)
        .expect("complete_local_subscription anchor must follow prepare_initial_request");
    let body = &SOURCE[fn_start..fn_end];
    assert!(
        body.contains("bootstrap_gateway_target("),
        "prepare_initial_request must fall back to bootstrap_gateway_target \
         on an empty ring before returning NoHostingPeers (#4361 / #4365)"
    );
    // The exclusion predicate must respect the request's visited bloom (which
    // already marks own_addr) — not a no-op that could re-pick a visited peer.
    assert!(
        body.contains(
            "bootstrap_gateway_target(op_manager, |addr| visited.probably_visited(addr))"
        ),
        "prepare_initial_request must exclude visited peers when selecting the \
         bootstrap gateway (#4361 / #4365)"
    );
}

/// Pin: `handle_unsubscribe_inbound` preserves the four behavioral
/// branches inherited from the legacy
/// `process_message::Unsubscribe` arm, plus the counter-symmetry
/// guard on the global downstream counter.
#[test]
fn handle_unsubscribe_inbound_preserves_legacy_branches() {
    const SOURCE: &str = include_str!("../subscribe.rs");
    let fn_start = SOURCE
        .find("pub(crate) async fn handle_unsubscribe_inbound(")
        .expect(
            "handle_unsubscribe_inbound not found in subscribe.rs — \
             rename or removal must trip this pin",
        );
    let next_item = SOURCE[fn_start..]
        .find("\n#[cfg(test)]")
        .expect("subsequent item anchor not found in subscribe.rs");
    let body = &SOURCE[fn_start..fn_start + next_item];

    // Branch (a): contract-not-found → log + early return without
    // mutating downstream state.
    assert!(
        body.contains("Contract not found locally, ignoring unsubscribe"),
        "handle_unsubscribe_inbound must keep the contract-not-found \
         early-return branch — silent drop is the expected legacy \
         behavior when the relay doesn't host the contract"
    );

    // Branch (b): contract lookup error → log + early return.
    assert!(
        body.contains("Contract lookup failed while handling unsubscribe"),
        "handle_unsubscribe_inbound must keep the contract-lookup-error \
         branch — `has_contract` errors must not corrupt downstream state"
    );

    // Branch (c): unresolvable sender peer → warn, skip removal.
    assert!(
        body.contains("could not resolve sender peer, downstream entry not removed"),
        "handle_unsubscribe_inbound must keep the unresolvable-sender warn \
         branch — silent removal of an arbitrary peer would corrupt \
         downstream-subscriber accounting"
    );

    // Branch (d): happy path — remove downstream + interest, conditionally
    // propagate upstream.
    assert!(
        body.contains("remove_downstream_subscriber(&key, peer)"),
        "handle_unsubscribe_inbound must call `ring.remove_downstream_subscriber` \
         to remove the sender from the per-contract downstream list"
    );
    assert!(
        body.contains("remove_peer_interest_for(")
            && body.contains("InterestRemovalCause::Unsubscribe"),
        "handle_unsubscribe_inbound must call `interest_manager.remove_peer_interest` \
         to drop the sender from the per-peer interest registry"
    );
    assert!(
        body.contains("reconcile_wants_collapse(")
            && body.contains("ReconcileShadowSite::InboundUnsubscribe"),
        "handle_unsubscribe_inbound must gate the upstream propagation on the \
         reconcile controller's strict-farther interest gate \
         (`op_manager.reconcile_wants_collapse`, InboundUnsubscribe site) — FLIPPED \
         in P6 from the legacy ANY-downstream `should_unsubscribe_upstream`; \
         chain-propagating without the gate would over-unsubscribe contracts that \
         still have strict-farther downstream subscribers"
    );
    assert!(
        body.contains("send_unsubscribe_upstream(&key)"),
        "handle_unsubscribe_inbound must call `op_manager.send_unsubscribe_upstream` \
         when interest hits zero — without this the chain breaks and \
         intermediate peers stay subscribed forever"
    );

    // Counter-symmetry pin (#4952 semantics): the increment fires only on a
    // hosting-map NewAdd in `register_downstream_subscriber`, so the decrement
    // must key on hosting-map removal ALONE. The legacy `|| was_interested`
    // leg let interest-only entries (heartbeat registrations, #4952
    // delivery-seeded co-hosts — which never incremented demand) steal a
    // decrement from a real subscriber's count via a late/duplicate
    // Unsubscribe, under-reporting demand to eviction ranking. An
    // unconditional decrement would be worse still (gauge underflow).
    assert!(
        body.contains("if was_downstream {"),
        "handle_unsubscribe_inbound must gate the global downstream-counter \
         decrement on hosting-map removal (`was_downstream`) ALONE to stay \
         balanced with the NewAdd-keyed increment (#4952)"
    );
    assert!(
        !body.contains("was_downstream || was_interested"),
        "the legacy `|| was_interested` decrement leg must not return: \
         interest entries exist for peers that never incremented demand \
         (heartbeat registrations, #4952 delivery-seeded co-hosts)"
    );
}

/// Pin: the SUBSCRIBE dispatch site in `node.rs` MUST route Unsubscribe to
/// `handle_unsubscribe_inbound`. Mirrors the structural pin in
/// `node.rs::tests::callback_forward_tests::subscribe_branch_dispatches_relay_driver`
/// but anchored from this side so a refactor that renames either side trips
/// the guard.
#[test]
fn subscribe_dispatch_routes_unsubscribe_to_inbound_handler() {
    const SOURCE: &str = include_str!("../../node.rs");
    let anchor = "NetMessageV1::Subscribe(ref op) => {";
    let branch_start = SOURCE
        .find(anchor)
        .expect("SUBSCRIBE branch not found in node.rs");
    let next_variant = "// Non-transactional message types:";
    let window_end = SOURCE[branch_start..]
        .find(next_variant)
        .expect("could not find end of SUBSCRIBE arm")
        + branch_start;
    let window = &SOURCE[branch_start..window_end];

    assert!(
        window.contains("handle_unsubscribe_inbound("),
        "SUBSCRIBE dispatch must call `handle_unsubscribe_inbound` for \
         `SubscribeMsg::Unsubscribe` — without this the wire variant \
         becomes a silent no-op"
    );
    assert!(
        window.contains("SubscribeMsg::Unsubscribe {"),
        "SUBSCRIBE dispatch must destructure the Unsubscribe variant to \
         extract `id` and `instance_id` for the inbound handler"
    );
}

/// Pin: `finalize_originator_subscribe` MUST call all six originator
/// finalization side effects, AND the fetch must come before the
/// conditional announce. The hand-inlined sequence at the task-per-tx
/// driver's `ReplyClass::Subscribed` branch previously omitted
/// `fetch_contract_if_missing` and `announce_contract_hosted`, causing
/// issue #4223 (subscribed peers returning `get_not_found` on the same
/// contract). Each missing call has a documented production failure
/// mode — if any is dropped, this test fails and points at the issue.
///
/// Assertion shape: substring-match on the API surface (e.g.
/// `ring.subscribe(`) rather than on full call expressions with
/// variable names (e.g. `ring.subscribe(key)`). A variable rename
/// (`key` → `contract_key`) should not silently break the pin while
/// still passing the bug class through.
#[test]
fn finalize_originator_subscribe_contains_all_required_side_effects() {
    const SOURCE: &str = include_str!("../subscribe.rs");
    let fn_start = SOURCE
        .find("pub(super) async fn finalize_originator_subscribe(")
        .expect(
            "finalize_originator_subscribe not found in subscribe.rs — \
             rename or removal must trip this pin (issue #4223)",
        );
    // Anchor end: scan to the next top-level item declaration. Using
    // `\n///` or `\nfn ` / `\nasync fn` / `\npub` would all work; the
    // brace-counted approach is the most robust against helper
    // insertions between this function and the next pub item. Count
    // braces from the function body's opening `{` until they balance.
    let body_open = SOURCE[fn_start..]
        .find('{')
        .expect("function body open brace not found")
        + fn_start;
    let mut depth = 0i32;
    let mut body_end = body_open;
    for (i, c) in SOURCE[body_open..].char_indices() {
        match c {
            '{' => depth += 1,
            '}' => {
                depth -= 1;
                if depth == 0 {
                    body_end = body_open + i + 1;
                    break;
                }
            }
            _ => {}
        }
    }
    assert!(
        body_end > body_open,
        "could not find balanced closing brace for \
         finalize_originator_subscribe — body anchor is broken"
    );
    let raw_body = &SOURCE[fn_start..body_end];

    // Strip line comments so doc strings and inline comments that
    // mention the API names as context do not contaminate the
    // substring + ordering scans. Mirrors the same pattern used by
    // `relay_subscribe_does_not_install_lease_on_relayed_response` in
    // `op_ctx_task.rs`.
    let body: String = raw_body
        .lines()
        .map(|line| match line.find("//") {
            Some(idx) => &line[..idx],
            None => line,
        })
        .collect::<Vec<_>>()
        .join("\n");
    let body = body.as_str();

    // (1) upstream-peer registration → enables `send_unsubscribe_upstream` (#3874).
    assert!(
        body.contains("register_peer_interest"),
        "finalize_originator_subscribe must register the responding peer as \
         upstream interest — without it `send_unsubscribe_upstream` cannot \
         find the peer to notify on client disconnect (#3874)"
    );
    // (2) install lease in active_subscriptions. Anchor on the API,
    // not the variable name, so renaming `key` does not break the pin.
    assert!(
        body.contains("ring.subscribe("),
        "finalize_originator_subscribe must call `ring.subscribe(...)` to \
         install the lease in `active_subscriptions` — without it the \
         contract is not picked up by `contracts_needing_renewal` and the \
         subscription silently dies at TTL expiry (#3851)"
    );
    // (3) clear pending backoff state. Match on the API + success arg,
    // independent of the contract-key variable name.
    assert!(
        body.contains("complete_subscription_request(") && body.contains(", true)"),
        "finalize_originator_subscribe must call \
         `complete_subscription_request(..., true)` to clear the pending \
         mark and reset backoff"
    );
    // (4) fetch contract body if missing → THIS is the core #4223 fix.
    assert!(
        body.contains("fetch_contract_if_missing"),
        "finalize_originator_subscribe MUST call `fetch_contract_if_missing` \
         so the originator has the contract body locally and can answer \
         subsequent GETs from local state instead of returning NotFound \
         (#4223 — 37% of GETs through subscriber peers were failing)"
    );
    // (5) announce_contract_hosted → tells neighbors to include us in
    // UPDATE broadcasts. Ordering: MUST come after the fetch attempt
    // so it is gated on the body being locally present (Codex finding;
    // pre-fetch announce would tell neighbors to forward UPDATEs we
    // cannot validate).
    assert!(
        body.contains("announce_contract_hosted"),
        "finalize_originator_subscribe MUST call `announce_contract_hosted` \
         (gated on fetch success) so neighbors include us as an UPDATE \
         broadcast target — without this, UPDATEs may not reach the \
         subscriber even after the contract body is local (#3851)"
    );
    let fetch_pos = body
        .find("fetch_contract_if_missing")
        .expect("fetch call site already asserted above");
    let announce_pos = body
        .find("announce_contract_hosted")
        .expect("announce call site already asserted above");
    assert!(
        fetch_pos < announce_pos,
        "fetch_contract_if_missing must appear BEFORE \
         announce_contract_hosted in finalize_originator_subscribe — \
         announcing before the body is local would tell neighbors to \
         forward UPDATEs to a peer that cannot validate them (Codex \
         HIGH finding on PR #4224)"
    );
    // (5b) The announce MUST be conditionally gated on the fetch
    // returning Ok(Some(_)) — ordering alone is not enough. Codex r2
    // + skeptical r2 LOW: a future unconditional
    // `announce_contract_hosted` after the fetch would still satisfy
    // the ordering pin above. Anchor on a `have_body` binding +
    // verify the announce call sits in the `if have_body { ... }`
    // block (i.e. AFTER the `have_body` binding line).
    let have_body_pos = body
        .find("have_body")
        .expect("finalize_originator_subscribe must bind `have_body` from the fetch match");
    assert!(
        body.contains("if have_body"),
        "finalize_originator_subscribe MUST gate `announce_contract_hosted` \
         on an `if have_body {{ ... }}` conditional — the gate is the \
         Codex HIGH fix invariant, not just the ordering. Without it a \
         future refactor could re-introduce the announce-without-body \
         bug while keeping fetch < announce order."
    );
    assert!(
        have_body_pos < announce_pos,
        "the `have_body` binding MUST appear before the \
         `announce_contract_hosted` call site so the announce is \
         actually gated by the fetch result, not by some unrelated \
         later binding of the same name"
    );
    // (6) local interest taken through `take_subscribe_interest`, which
    // forwards the caller's owner and renewal flag (#6685). Anchor on the
    // API, whitespace-stripped.
    let strip = |s: &str| s.split_whitespace().collect::<String>();
    assert!(
        strip(body).contains("take_subscribe_interest(op_manager,key,interest,is_renewal).await;"),
        "finalize_originator_subscribe must take local interest through \
         `take_subscribe_interest`, forwarding its owner and `is_renewal`, so \
         inbound ChangeInterests for this contract get processed"
    );
    let take_start = SOURCE
        .find("pub(crate) async fn take_subscribe_interest(")
        .expect("take_subscribe_interest exists");
    let take_body =
        strip(&SOURCE[take_start..take_start + SOURCE[take_start..].find("\n}\n").unwrap()]);
    for (arm, why) in [
        (
            "InterestOwner::Delegateifis_renewal=>false,",
            "a delegate's `add_local_client` is NOT idempotent \
             (`ring::interest::Contract::add_client` counts every call), so a \
             renewal must not take it: every ~2-minute renewal would leak the \
             gauge unboundedly",
        ),
        (
            "InterestOwner::Clients=>op_manager.ring.take_client_interest(&key,|key|{op_manager.interest_manager.add_local_client(key)})",
            "the clients' refcount is taken once per contract, under the ring's \
             client entry, through `take_client_interest`",
        ),
        (
            "InterestOwner::Delegate=>op_manager.interest_manager.add_local_client(&key),",
            "a non-renewal delegate subscribe takes its own refcount",
        ),
    ] {
        assert!(take_body.contains(arm), "take_subscribe_interest: {why}");
    }
    // (7) the state check (#6841): last, on first subscribes and renewals alike,
    // and only with a body to compare and a ring peer to compare it with.
    assert!(
        strip(body).ends_with(
            "take_subscribe_interest(op_manager,key,interest,is_renewal).await;\
             ifhave_body&&answered_over_ring{\
             crate::node::spawn_subscribe_state_check(op_manager,key,upstream_addr);}}"
        ),
        "finalize_originator_subscribe must end with the state check, gated only \
         on `have_body && answered_over_ring`: `Subscribed` carries no state, so \
         without it a newer state at the upstream waits for the heartbeat (#6841)"
    );
}

/// Pin: the task-per-tx subscribe driver's `ReplyClass::Subscribed`
/// branch MUST delegate to `finalize_originator_subscribe`. Inlining
/// the side effects directly at the branch is what caused issue #4223
/// — the original inline sequence was missing
/// `fetch_contract_if_missing` and `announce_contract_hosted`. By
/// pinning the call site to the helper, any future refactor that
/// reverts to inlining will trip this test.
///
/// Negative-pin shape: matches on the API surface (`ring.subscribe(`)
/// rather than full expressions, so a variable rename can't slip a
/// re-inlined call past the guard.
#[test]
fn drive_client_subscribe_inner_calls_finalize_helper_on_subscribed() {
    const SOURCE: &str = include_str!("op_ctx_task.rs");
    let fn_start = SOURCE
        .find("async fn drive_client_subscribe_inner(")
        .expect("drive_client_subscribe_inner not found");
    let branch_anchor = "ReplyClass::Subscribed { key } =>";
    let branch_start = SOURCE[fn_start..]
        .find(branch_anchor)
        .expect("ReplyClass::Subscribed branch not found in drive_client_subscribe_inner")
        + fn_start;
    let branch_end = SOURCE[branch_start..]
        .find("ReplyClass::NotFound | ReplyClass::WrongKey | ReplyClass::Unexpected =>")
        .expect("end of Subscribed branch not found")
        + branch_start;
    let raw_branch = &SOURCE[branch_start..branch_end];

    // Strip line comments so doc / explanatory comments that mention
    // the API names as negative context (e.g. "delegated to the
    // helper which calls announce_contract_hosted") don't trip the
    // negative substring pins. Mirrors the helper-side pin and the
    // relay-side pin in op_ctx_task.rs.
    let branch: String = raw_branch
        .lines()
        .map(|line| match line.find("//") {
            Some(idx) => &line[..idx],
            None => line,
        })
        .collect::<Vec<_>>()
        .join("\n");
    let branch = branch.as_str();

    assert!(
        branch.contains("finalize_originator_subscribe"),
        "Subscribed branch must delegate to `finalize_originator_subscribe` \
         — inlining the side effects is what caused #4223 (missing \
         fetch_contract_if_missing + announce_contract_hosted). Keep the \
         helper as the single source of truth."
    );

    // Negative pins: the inlined calls must NOT come back. Anchor on
    // the API surface — `ring.subscribe(` rather than
    // `op_manager.ring.subscribe(key)` — so a rename of either the
    // receiver (e.g. `om.ring.subscribe(...)`) or the contract-key
    // variable can't silently bypass the guard.
    assert!(
        !branch.contains("ring.subscribe("),
        "Subscribed branch must not call `ring.subscribe(...)` directly — go \
         through `finalize_originator_subscribe` so the fetch + announce \
         steps stay grouped with the lease install"
    );
    assert!(
        !branch.contains("complete_subscription_request("),
        "Subscribed branch must not call `complete_subscription_request(...)` \
         directly — go through `finalize_originator_subscribe`"
    );
    assert!(
        !branch.contains("announce_contract_hosted"),
        "Subscribed branch must not call `announce_contract_hosted` directly \
         — the fetch-success gate lives inside `finalize_originator_subscribe`; \
         inlining it would re-introduce the Codex HIGH finding on PR #4224 \
         (announcing without the contract body)"
    );
}

/// Pin: `SubscribeMsg::ForwardingAck` wire-format compatibility. The
/// variant has no production reader, but a serde round-trip guards
/// against bincode-discriminant shifts that would break cross-version
/// compatibility.
#[test]
fn subscribe_forwarding_ack_serde_roundtrip() {
    let id = Transaction::new::<SubscribeMsg>();
    let instance_id = ContractInstanceId::new([42; 32]);
    let msg = SubscribeMsg::ForwardingAck { id, instance_id };

    let serialized = bincode::serialize(&msg).expect("serialize");
    let deserialized: SubscribeMsg = bincode::deserialize(&serialized).expect("deserialize");

    match deserialized {
        SubscribeMsg::ForwardingAck {
            id: deser_id,
            instance_id: deser_iid,
        } => {
            assert_eq!(deser_id, id);
            assert_eq!(deser_iid, instance_id);
        }
        other @ SubscribeMsg::Request { .. }
        | other @ SubscribeMsg::Response { .. }
        | other @ SubscribeMsg::Unsubscribe { .. } => {
            panic!("Expected ForwardingAck, got {other}")
        }
    }
}

/// Regression test: `SubscribeMsg::Response.hop_count` roundtrips through
/// bincode for both `Subscribed` and `NotFound` result variants.
///
/// Before #4248 the SUBSCRIBE telemetry path emitted `hop_count: None` at
/// every terminal SUBSCRIBE event (`SubscribeSuccess`, `SubscribeNotFound`)
/// because no value was being threaded through the wire.  The fix carries
/// the field on `SubscribeMsg::Response` so the originator has it when
/// constructing the log event.  This test asserts that the new field
/// survives round-trip serialisation for both result variants — i.e., the
/// wire format actually carries it.
///
/// bincode-positional caveat: any future positional change here will
/// break older binaries; see the `MIN_COMPATIBLE_VERSION` bump that
/// accompanies this PR.
#[test]
fn test_subscribe_msg_response_hop_count_roundtrip() {
    use freenet_stdlib::prelude::{CodeHash, ContractKey};
    let key =
        ContractKey::from_id_and_code(ContractInstanceId::new([7u8; 32]), CodeHash::new([8u8; 32]));
    let instance_id = *key.id();
    let cases: &[(&str, usize)] = &[
        ("zero", 0),
        ("one", 1),
        ("mid", 4),
        ("htl", 10),
        ("large", 64),
    ];
    for (label, hop_count) in cases.iter().copied() {
        // Subscribed variant
        let subscribed = SubscribeMsg::Response {
            id: Transaction::new::<SubscribeMsg>(),
            instance_id,
            result: SubscribeMsgResult::Subscribed { key },
            hop_count,
        };
        let bytes = bincode::serialize(&subscribed).expect(label);
        let restored: SubscribeMsg = bincode::deserialize(&bytes).expect(label);
        match restored {
            SubscribeMsg::Response { hop_count: hc, .. } => assert_eq!(
                hc, hop_count,
                "Subscribed Response.hop_count must roundtrip ({label})"
            ),
            SubscribeMsg::Request { .. }
            | SubscribeMsg::Unsubscribe { .. }
            | SubscribeMsg::ForwardingAck { .. } => {
                panic!("expected Response for {label}")
            }
        }

        // NotFound variant
        let notfound = SubscribeMsg::Response {
            id: Transaction::new::<SubscribeMsg>(),
            instance_id,
            result: SubscribeMsgResult::NotFound,
            hop_count,
        };
        let bytes = bincode::serialize(&notfound).expect(label);
        let restored: SubscribeMsg = bincode::deserialize(&bytes).expect(label);
        match restored {
            SubscribeMsg::Response { hop_count: hc, .. } => assert_eq!(
                hc, hop_count,
                "NotFound Response.hop_count must roundtrip ({label})"
            ),
            SubscribeMsg::Request { .. }
            | SubscribeMsg::Unsubscribe { .. }
            | SubscribeMsg::ForwardingAck { .. } => {
                panic!("expected Response for {label}")
            }
        }
    }
}

/// Source-scrape pin (step 10 §1b, register-after-state): `finalize_host_subscribe`
/// MUST fetch the contract body BEFORE registering the requester as a downstream
/// subscriber, and BEFORE announcing hosting, and MUST early-return (register
/// NOTHING) when the fetch does not land the body, and MUST NOT call
/// `add_local_client`.
///
/// Fetch-before-register is exactly what makes the phantom
/// (`contract_in_use && !contract_state_present`) unrepresentable — a hop
/// registers demand only after it holds state. `add_local_client` is forbidden
/// (D-NO-LOCAL-CLIENT): a relay has no local client, and the call is
/// non-idempotent, so copying it here would inflate `local_client_count` and
/// wrongly make the relay evicted-last.
#[test]
fn finalize_host_subscribe_fetches_before_register() {
    const SOURCE: &str = include_str!("../subscribe.rs");
    let fn_start = SOURCE
        .find("pub(super) async fn finalize_host_subscribe(")
        .expect("finalize_host_subscribe must exist in subscribe.rs");
    let fn_end = SOURCE[fn_start..]
        .find("/// Handle a fresh inbound `SubscribeMsg::Unsubscribe`")
        .map(|off| fn_start + off)
        .expect("handle_unsubscribe_inbound doc anchor must follow finalize_host_subscribe");
    let body = &SOURCE[fn_start..fn_end];

    let fetch_pos = body
        .find("fetch_contract_if_missing(")
        .expect("finalize_host_subscribe must fetch the body");
    let register_pos = body
        .find("register_downstream_subscriber_if_hosted(")
        .expect("finalize_host_subscribe must register the downstream subscriber");
    // `finalize_host_subscribe` itself: fetch, then `register_host` (admit and
    // register), then announce.
    let fin_end = body
        .find("/// Admit the contract, register the requester")
        .expect("register_host doc anchor must follow finalize_host_subscribe");
    let fin = &body[..fin_end];
    let announce_pos = fin
        .find("announce_contract_hosted(")
        .expect("finalize_host_subscribe must announce hosting (state-gated)");
    let register_host_call = fin
        .find("register_host(")
        .expect("finalize_host_subscribe must call register_host");
    assert!(
        fetch_pos < register_host_call && register_host_call < announce_pos,
        "finalize_host_subscribe must fetch, then register_host, then announce"
    );
    // Held from before the fetch until the subscriber is recorded.
    let hold_pos = fin
        .find("let hold = op_manager.ring.hold_for_subscriber(")
        .expect("finalize_host_subscribe must hold the contract");
    let release_pos = fin
        .find("drop(hold);")
        .expect("finalize_host_subscribe must release the hold");
    assert!(
        hold_pos < fetch_pos && register_host_call < release_pos,
        "the hold must cover the fetch and register_host"
    );

    // Admit-before-register: a node registers a downstream subscriber only for
    // a contract it hosts, so the admission result gates the registration.
    let admit_pos = body
        .find("ensure_subscribed_contract_hosted(")
        .expect("finalize_host_subscribe must admit the contract into the hosting cache");
    assert!(
        fetch_pos < admit_pos && admit_pos < register_pos,
        "ensure_subscribed_contract_hosted must come AFTER the fetch and BEFORE \
         register_downstream_subscriber (admit-before-register)"
    );
    assert!(
        body[admit_pos..register_pos].contains("return Err(cause);"),
        "a failed admission must return before register_downstream_subscriber"
    );
    assert!(
        {
            let before = body[..admit_pos].trim_end();
            before.ends_with("match")
                && before[..before.len() - 5]
                    .trim_end()
                    .ends_with("let pending =")
        },
        "the admission result must gate registration (`match ensure_...` with an `Err` arm)"
    );
    // The insert re-checks that the contract is hosted, under the hosting-cache
    // lock that eviction takes, so an eviction after admission cannot leave a
    // subscriber behind.
    let code_only = |src: &str| -> String {
        src.lines()
            .filter(|line| !line.trim_start().starts_with("//"))
            .flat_map(|line| line.chars())
            .filter(|c| !c.is_whitespace())
            .collect()
    };
    let fn_body = |header: &str| -> String {
        let start = SOURCE
            .find(header)
            .unwrap_or_else(|| panic!("{header} must exist"));
        let end = SOURCE[start..]
            .find("\n}\n")
            .map(|o| start + o)
            .unwrap_or_else(|| panic!("{header} body must end"));
        code_only(&SOURCE[start..end])
    };
    assert!(
        fn_body("async fn register_host(").contains(
            "register_downstream_subscriber_if_hosted(op_manager,&key,requester_addr,source_addr,tx,warn_suffix,)"
        ),
        "register_host must register through the hosted-only registration"
    );
    let if_hosted = fn_body("pub(crate) async fn register_downstream_subscriber_if_hosted(");
    assert!(
        if_hosted.contains("add_downstream_subscriber_if_hosted("),
        "the registration must use the hosted-only insert"
    );
    assert!(
        !if_hosted.contains("ring.add_downstream_subscriber("),
        "the registration has no unchecked branch"
    );
    // No production code in the subscribe, relay-subscribe or GET modules may
    // add a downstream subscriber without the hosted check.
    for (name, src) in [
        ("subscribe.rs", SOURCE),
        ("subscribe/op_ctx_task.rs", include_str!("op_ctx_task.rs")),
        ("get/op_ctx_task.rs", include_str!("../get/op_ctx_task.rs")),
    ] {
        let production = src.split("#[cfg(test)]").next().expect("source");
        assert!(
            !code_only(production).contains("ring.add_downstream_subscriber("),
            "{name}: a downstream subscriber must be added through \
             register_downstream_subscriber_if_hosted"
        );
    }
    assert!(
        body.matches("ensure_subscribed_contract_hosted(op_manager")
            .count()
            == 1,
        "admission must not be repeated after the register call"
    );
    assert!(
        fetch_pos < register_pos,
        "fetch_contract_if_missing must come BEFORE register_downstream_subscriber \
         (register-after-state, step 10 §1b) — else a stateless relay creates a phantom"
    );
    assert!(
        register_pos > register_host_call,
        "register_downstream_subscriber is reached only through register_host, which \
         precedes the announce"
    );
    assert!(
        !body.contains("add_local_client"),
        "finalize_host_subscribe must NOT call add_local_client (D-NO-LOCAL-CLIENT) — \
         a relay has no local client; it would inflate local_client_count and wrongly \
         make the relay evicted-last"
    );
    // Review Fix B: finalize_host_subscribe must NOT call complete_subscription_request.
    // That clears the node-wide per-contract pending-subscription dedup slot + records
    // backoff success, but a RELAY never CLAIMED that slot (mark_subscription_pending is
    // called only by the client-subscribe / renewal / re-root drivers). Releasing it here
    // would free a concurrent local renewal/re-root's slot early and overwrite its retry
    // state. It is correct only in finalize_originator_subscribe (which DID claim the slot).
    // Match the method-CALL form (`.complete_subscription_request(`) so the NOTE
    // comment that names the function in prose does not trip the scan.
    assert!(
        !body.contains(".complete_subscription_request("),
        "finalize_host_subscribe must NOT call complete_subscription_request (review Fix B) — \
         a relay never claimed the pending-subscription slot; releasing it corrupts a \
         concurrent local renewal/re-root's dedup + retry state"
    );
    // Nothing may be registered when the fetch did not land the body: the helper
    // must early-return on `!have_body` BEFORE the register call.
    let guard_pos = body
        .find("if !have_body")
        .expect("finalize_host_subscribe must guard on !have_body");
    assert!(
        guard_pos < register_host_call,
        "the `if !have_body {{ return; }}` guard must precede register_downstream_subscriber \
         so a fetch-fail registers NOTHING (no phantom)"
    );

    // Review Fix D: the relay must register the directed holder (the responder /
    // its upstream toward the key) as an UPSTREAM interest (is_upstream = true),
    // mirroring finalize_originator_subscribe, so an early unsubscribe can
    // propagate upstream instead of leaving the responder fanning updates to a
    // collapsing relay until the ~8-min lease expires. The upstream is derived
    // from the captured directed holder (`upstream_peer`), NOT the downstream
    // requester, and a newly-viable upstream flushes deferred broadcasts (#4359).
    let upstream_reg = body
        .find("register_peer_interest_from(")
        .expect("finalize_host_subscribe must register the responder as upstream interest (Fix D)");
    let upstream_call_end = body[upstream_reg..]
        .find(')')
        .map(|o| upstream_reg + o)
        .expect("register_peer_interest call must close");
    let upstream_args = &body[upstream_reg..upstream_call_end];
    assert!(
        upstream_args.contains("true"),
        "finalize_host_subscribe's register_peer_interest must pass is_upstream = true — the \
         responder is our upstream toward the key (review Fix D)"
    );
    assert!(
        body.contains("upstream_peer"),
        "the upstream interest must be the captured directed holder (upstream_peer), not the \
         downstream requester (review Fix D)"
    );
    assert!(
        body.contains("flush_pending_broadcast_on_interest"),
        "finalize_host_subscribe must flush deferred broadcasts on a newly-viable upstream \
         (#4359), mirroring finalize_originator_subscribe (review Fix D)"
    );
    assert!(
        body.contains("originator_loopback: bool") && !body.contains("get_own_addr()"),
        "finalize_host_subscribe must take explicit originator_loopback rather than \
         inferring loopback via get_own_addr()"
    );
}
