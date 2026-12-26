//! Tests for subscriber limit enforcement.
//!
//! Covers:
//! - Per-contract subscriber cap (MAX_SUBSCRIBERS_PER_CONTRACT)
//! - Per-client subscription limit (MAX_SUBSCRIPTIONS_PER_CLIENT)
//! - Sorted-insert correctness
//! - Reconnection does not inflate counts

use freenet_stdlib::client_api::ContractResponse;
use freenet_stdlib::prelude::*;

use crate::client_events::ClientId;
use crate::contract::executor::mock_wasm_runtime::MockWasmRuntime;
use crate::contract::executor::{
    ContractExecutor, Executor, MAX_HOSTED_SUBSCRIBERS_PER_CONTRACT, MAX_SUBSCRIBERS_PER_CONTRACT,
    MAX_SUBSCRIPTIONS_PER_CLIENT, SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE, SubscriberEntry,
};
use crate::wasm_runtime::MockStateStorage;

/// Helper to create a MockWasmRuntime executor (uses production bridged_* paths).
async fn create_executor() -> Executor<MockWasmRuntime, MockStateStorage> {
    let storage = MockStateStorage::new();
    Executor::new_mock_wasm("subscriber_limit_test", storage, None, None)
        .await
        .expect("create executor")
}

/// Helper to create a test contract with a unique seed.
fn test_contract(seed: &[u8]) -> ContractContainer {
    crate::contract::executor::mock_runtime::test::create_test_contract(seed)
}

/// Helper to store a contract so register_contract_notifier can find it.
async fn store_contract(
    executor: &mut Executor<MockWasmRuntime, MockStateStorage>,
    seed: &[u8],
) -> ContractKey {
    let contract = test_contract(seed);
    let key = contract.key();
    let state = WrappedState::new(vec![1]);
    executor
        .upsert_contract_state(
            key,
            either::Either::Left(state),
            RelatedContracts::default(),
            Some(contract),
        )
        .await
        .expect("store contract");
    key
}

// =========================================================================
// Per-contract subscriber cap
// =========================================================================

#[tokio::test(flavor = "current_thread")]
#[serial_test::serial(subscriber_logs)]
async fn test_per_contract_subscriber_limit_enforced() {
    let mut executor = create_executor().await;
    let key = store_contract(&mut executor, b"sub_limit_test").await;
    let instance_id = *key.id();

    // Register MAX_SUBSCRIBERS_PER_CONTRACT subscribers — all should succeed
    let mut receivers = Vec::new();
    for _ in 0..MAX_SUBSCRIBERS_PER_CONTRACT {
        let client_id = ClientId::next();
        let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        executor
            .register_contract_notifier(instance_id, client_id, tx, None, None)
            .expect("registration should succeed within limit");
        receivers.push(rx);
    }

    // The next registration should fail
    let extra_client = ClientId::next();
    let (tx, _rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    let result = executor.register_contract_notifier(instance_id, extra_client, tx, None, None);
    assert!(
        result.is_err(),
        "Registration beyond MAX_SUBSCRIBERS_PER_CONTRACT must fail"
    );

    // Verify the error message mentions subscriber limit
    let err = result.unwrap_err();
    let err_msg = err.to_string();
    assert!(
        err_msg.contains("subscriber limit"),
        "Error should mention subscriber limit, got: {err_msg}"
    );
}

/// Regression test: the subscriber-limit error must carry the REAL
/// `ContractKey` (correct `CodeHash`), not a synthetic one with a zeroed
/// `CodeHash`. Before the fix, `subscriber_limit_error` fabricated the key
/// from the `ContractInstanceId` alone with an all-zero `CodeHash`, so a
/// client matching on the returned key could never match it against the
/// contract it actually subscribed to.
#[tokio::test(flavor = "current_thread")]
#[serial_test::serial(subscriber_logs)]
async fn test_subscriber_limit_error_carries_real_contract_key() {
    use freenet_stdlib::client_api::{ContractError as StdContractError, RequestError};

    let mut executor = create_executor().await;
    let key = store_contract(&mut executor, b"sub_limit_key_test").await;
    let instance_id = *key.id();

    // Saturate the per-contract subscriber limit.
    let mut receivers = Vec::new();
    for _ in 0..MAX_SUBSCRIBERS_PER_CONTRACT {
        let client_id = ClientId::next();
        let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        executor
            .register_contract_notifier(instance_id, client_id, tx, None, None)
            .expect("registration should succeed within limit");
        receivers.push(rx);
    }

    let extra_client = ClientId::next();
    let (tx, _rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    let err = executor
        .register_contract_notifier(instance_id, extra_client, tx, None, None)
        .expect_err("registration beyond MAX_SUBSCRIBERS_PER_CONTRACT must fail");

    // The catch-all below exists only to fail loudly on any other
    // `RequestError` variant (including future ones `RequestError` being
    // `#[non_exhaustive]` might add) — not to match them meaningfully.
    #[allow(clippy::wildcard_enum_match_arm)]
    match *err {
        RequestError::ContractError(StdContractError::Subscribe { key: err_key, .. }) => {
            assert_eq!(
                err_key, key,
                "subscriber-limit error must carry the real ContractKey \
                 (matching CodeHash) so the client can identify the refused \
                 contract; got a different key: {err_key}"
            );
            assert_ne!(
                err_key.code_hash(),
                &CodeHash::new([0u8; 32]),
                "subscriber-limit error regressed to a synthetic zeroed \
                 CodeHash"
            );
        }
        ref other => {
            panic!("expected RequestError::ContractError(Subscribe {{ .. }}), got: {other:?}")
        }
    }
}

/// Same regression as above, for the per-client subscription limit path
/// (the second `subscriber_limit_error` call site in
/// `bridged_register_contract_notifier`).
#[tokio::test(flavor = "current_thread")]
#[serial_test::serial(subscriber_logs)]
async fn test_per_client_limit_error_carries_real_contract_key() {
    use freenet_stdlib::client_api::{ContractError as StdContractError, RequestError};

    let mut executor = create_executor().await;
    let client_id = ClientId::next();

    let mut receivers = Vec::new();
    for i in 0..MAX_SUBSCRIPTIONS_PER_CLIENT {
        let seed = format!("client_limit_key_test_{i}");
        let key = store_contract(&mut executor, seed.as_bytes()).await;
        let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        executor
            .register_contract_notifier(*key.id(), client_id, tx, None, None)
            .expect("registration should succeed within per-client limit");
        receivers.push(rx);
    }

    let extra_key = store_contract(&mut executor, b"client_limit_key_extra").await;
    let (tx, _rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    let err = executor
        .register_contract_notifier(*extra_key.id(), client_id, tx, None, None)
        .expect_err("registration beyond MAX_SUBSCRIPTIONS_PER_CLIENT must fail");

    // The catch-all below exists only to fail loudly on any other
    // `RequestError` variant (including future ones `RequestError` being
    // `#[non_exhaustive]` might add) — not to match them meaningfully.
    #[allow(clippy::wildcard_enum_match_arm)]
    match *err {
        RequestError::ContractError(StdContractError::Subscribe { key: err_key, .. }) => {
            // `ContractKey`'s `PartialEq` compares only the instance id, not
            // the code hash (see `freenet_stdlib::prelude::ContractKey`), so
            // `err_key == extra_key` alone would pass even with a fabricated
            // zeroed-CodeHash key — the instance id was never the broken
            // part. Assert the code hash explicitly.
            assert_eq!(
                err_key, extra_key,
                "per-client-limit error must carry the real ContractKey of \
                 the refused contract, got: {err_key}"
            );
            assert_eq!(
                err_key.code_hash(),
                extra_key.code_hash(),
                "per-client-limit error must carry the real CodeHash, not a \
                 synthetic zeroed one — got: {:?}, expected: {:?}",
                err_key.code_hash(),
                extra_key.code_hash()
            );
        }
        ref other => {
            panic!("expected RequestError::ContractError(Subscribe {{ .. }}), got: {other:?}")
        }
    }
}

// =========================================================================
// Per-client subscription limit
// =========================================================================

#[tokio::test(flavor = "current_thread")]
#[serial_test::serial(subscriber_logs)]
async fn test_per_client_subscription_limit_enforced() {
    let mut executor = create_executor().await;
    let client_id = ClientId::next();

    // Register MAX_SUBSCRIPTIONS_PER_CLIENT subscriptions for the same client
    let mut receivers = Vec::new();
    for i in 0..MAX_SUBSCRIPTIONS_PER_CLIENT {
        let seed = format!("client_limit_test_{i}");
        let key = store_contract(&mut executor, seed.as_bytes()).await;
        let instance_id = *key.id();
        let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        executor
            .register_contract_notifier(instance_id, client_id, tx, None, None)
            .expect("registration should succeed within per-client limit");
        receivers.push(rx);
    }

    // The next registration for the same client should fail
    let extra_key = store_contract(&mut executor, b"client_limit_extra").await;
    let (tx, _rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    let result = executor.register_contract_notifier(*extra_key.id(), client_id, tx, None, None);
    assert!(
        result.is_err(),
        "Registration beyond MAX_SUBSCRIPTIONS_PER_CLIENT must fail"
    );

    let err = result.unwrap_err();
    let err_msg = err.to_string();
    assert!(
        err_msg.contains("per-client subscription limit"),
        "Error should mention per-client limit, got: {err_msg}"
    );
}

/// A client's `Unsubscribe` frees its slot: a client at the per-client limit
/// unsubscribes from one contract and can then subscribe to a new one, without
/// disconnecting (#6685). The unsubscribed contract's stream is closed, and a
/// repeated unsubscribe is a no-op that does not free a second slot.
#[tokio::test(flavor = "current_thread")]
#[serial_test::serial(subscriber_logs)]
async fn test_unsubscribe_frees_a_per_client_slot() {
    let mut executor = create_executor().await;
    let client_id = ClientId::next();

    let mut keys = Vec::new();
    let mut receivers = Vec::new();
    for i in 0..MAX_SUBSCRIPTIONS_PER_CLIENT {
        let seed = format!("unsubscribe_slot_test_{i}");
        let key = store_contract(&mut executor, seed.as_bytes()).await;
        let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        executor
            .register_contract_notifier(*key.id(), client_id, tx, None, None)
            .expect("registration within the limit");
        keys.push(key);
        receivers.push(rx);
    }

    let extra = store_contract(&mut executor, b"unsubscribe_slot_extra").await;
    let (tx, _extra_rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    assert!(
        executor
            .register_contract_notifier(*extra.id(), client_id, tx, None, None)
            .is_err(),
        "precondition: the client is at the limit"
    );

    assert!(
        executor.remove_client_subscription(*keys[0].id(), client_id),
        "the client was subscribed to the first contract"
    );
    assert!(
        receivers[0].is_closed(),
        "unsubscribing must close that contract's notification stream"
    );
    assert!(
        !receivers[1].is_closed(),
        "other subscriptions of the same client are untouched"
    );
    assert!(
        !executor.remove_client_subscription(*keys[0].id(), client_id),
        "a second unsubscribe is a no-op"
    );

    let (tx, _extra_rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    executor
        .register_contract_notifier(*extra.id(), client_id, tx, None, None)
        .expect("the freed slot must be usable");

    // Exactly one slot was freed, despite the repeated unsubscribe.
    let extra2 = store_contract(&mut executor, b"unsubscribe_slot_extra_2").await;
    let (tx, _extra2_rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    assert!(
        executor
            .register_contract_notifier(*extra2.id(), client_id, tx, None, None)
            .is_err(),
        "a repeated unsubscribe must not free a second slot"
    );
}

/// Unsubscribing one client leaves another client's subscription to the same
/// contract in place.
#[tokio::test(flavor = "current_thread")]
async fn test_unsubscribe_leaves_other_clients_subscribed() {
    let mut executor = create_executor().await;
    let key = store_contract(&mut executor, b"unsubscribe_other_clients").await;
    let leaving = ClientId::next();
    let staying = ClientId::next();

    let (tx, leaving_rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    executor
        .register_contract_notifier(*key.id(), leaving, tx, None, None)
        .unwrap();
    let (tx, staying_rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    executor
        .register_contract_notifier(*key.id(), staying, tx, None, None)
        .unwrap();

    assert!(executor.remove_client_subscription(*key.id(), leaving));
    assert!(leaving_rx.is_closed());
    assert!(!staying_rx.is_closed());

    let infos = executor.get_subscription_info();
    assert_eq!(infos.len(), 1, "only the staying client remains: {infos:?}");
    assert_eq!(infos[0].client_id, staying);
}

/// A standalone executor drops everything a disconnected client holds, on every
/// contract, and nothing of anyone else's (#6070). It used to inherit the
/// trait's no-op.
#[tokio::test(flavor = "current_thread")]
async fn remove_client_drops_all_of_one_clients_subscriptions() {
    let mut executor = create_executor().await;
    let shared = store_contract(&mut executor, b"remove_client_shared").await;
    let own = store_contract(&mut executor, b"remove_client_own").await;
    let leaving = ClientId::next();
    let staying = ClientId::next();

    let mut receivers = Vec::new();
    for (key, client) in [(shared, leaving), (own, leaving), (shared, staying)] {
        let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        executor
            .register_contract_notifier(*key.id(), client, tx, None, None)
            .unwrap();
        receivers.push(rx);
    }

    executor.remove_client(leaving);
    // A client that holds nothing, such as one already removed, is a no-op.
    executor.remove_client(leaving);

    assert_eq!(
        receivers
            .iter()
            .map(|rx| rx.is_closed())
            .collect::<Vec<_>>(),
        [true, true, false],
        "only the leaving client's streams must end"
    );
    assert_eq!(executor.update_notifications.len(), 1);
    let channels = &executor.update_notifications[shared.id()];
    assert_eq!(channels.len(), 1);
    assert_eq!(channels[0].client_id, staying);
    assert_eq!(
        executor.subscriber_summaries,
        std::collections::HashMap::from([(
            *shared.id(),
            std::collections::HashMap::from([(staying, None)])
        )])
    );
    assert_eq!(
        executor.client_subscription_counts,
        std::collections::HashMap::from([(staying, 1)])
    );
}

/// Regression test for raising `MAX_SUBSCRIPTIONS_PER_CLIENT` from 50 to 500
/// (2026-08-22). Registers a client to more subscriptions than the FORMER cap of 50
/// allowed; before the raise this would have failed partway through with a
/// `SubscriberLimit` error. Deliberately uses a literal historical value (not
/// `MAX_SUBSCRIPTIONS_PER_CLIENT`) so the test keeps pinning "more than the old 50"
/// even if the constant moves again later.
#[tokio::test(flavor = "current_thread")]
async fn test_per_client_limit_allows_more_than_former_cap_of_50() {
    const SUBSCRIPTIONS_BEYOND_FORMER_CAP: usize = 100;
    const {
        assert!(
            SUBSCRIPTIONS_BEYOND_FORMER_CAP > 50
                && SUBSCRIPTIONS_BEYOND_FORMER_CAP < MAX_SUBSCRIPTIONS_PER_CLIENT,
            "test constant must stay between the former cap (50) and the current cap"
        );
    }

    let mut executor = create_executor().await;
    let client_id = ClientId::next();
    let mut receivers = Vec::new();

    for i in 0..SUBSCRIPTIONS_BEYOND_FORMER_CAP {
        let seed = format!("beyond_former_cap_test_{i}");
        let key = store_contract(&mut executor, seed.as_bytes()).await;
        let instance_id = *key.id();
        let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        executor
            .register_contract_notifier(instance_id, client_id, tx, None, None)
            .unwrap_or_else(|e| {
                panic!(
                    "registration {i} (of {SUBSCRIPTIONS_BEYOND_FORMER_CAP}, beyond the \
                     former 50-subscription cap) should succeed under the raised limit: {e}"
                )
            });
        receivers.push(rx);
    }

    let subs = executor.get_subscription_info();
    let client_sub_count = subs
        .iter()
        .filter(|info| info.client_id == client_id)
        .count();
    assert_eq!(
        client_sub_count, SUBSCRIPTIONS_BEYOND_FORMER_CAP,
        "client should hold all {SUBSCRIPTIONS_BEYOND_FORMER_CAP} subscriptions, which \
         exceeds the former cap of 50"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn test_per_client_limit_does_not_affect_other_clients() {
    let mut executor = create_executor().await;
    let saturated_client = ClientId::next();
    let other_client = ClientId::next();

    // Saturate one client's subscription limit
    let mut receivers = Vec::new();
    for i in 0..MAX_SUBSCRIPTIONS_PER_CLIENT {
        let seed = format!("other_client_test_{i}");
        let key = store_contract(&mut executor, seed.as_bytes()).await;
        let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        executor
            .register_contract_notifier(*key.id(), saturated_client, tx, None, None)
            .expect("registration should succeed");
        receivers.push(rx);
    }

    // A different client should still be able to subscribe
    let key = store_contract(&mut executor, b"other_client_contract").await;
    let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    executor
        .register_contract_notifier(*key.id(), other_client, tx, None, None)
        .expect("other client should not be affected by first client's limit");
    receivers.push(rx);
}

// =========================================================================
// Sorted-insert correctness
// =========================================================================

#[tokio::test(flavor = "current_thread")]
async fn test_sorted_insert_maintains_order() {
    let mut executor = create_executor().await;
    let key = store_contract(&mut executor, b"sorted_insert_test").await;
    let instance_id = *key.id();

    // Register clients in reverse order to test sorted insertion
    let clients: Vec<ClientId> = (0..10).map(|_| ClientId::next()).collect();
    let mut receivers = Vec::new();

    for &client_id in clients.iter().rev() {
        let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        executor
            .register_contract_notifier(instance_id, client_id, tx, None, None)
            .expect("registration should succeed");
        receivers.push(rx);
    }

    // Verify subscription info returns the correct count
    let subs = executor.get_subscription_info();
    let contract_client_ids: Vec<ClientId> = subs
        .iter()
        .filter(|info| info.instance_id == instance_id)
        .map(|info| info.client_id)
        .collect();

    assert_eq!(contract_client_ids.len(), 10, "Should have 10 subscribers");

    // get_subscription_info iterates the internal Vec, which should be sorted
    // Verify the returned client IDs are in sorted order
    let mut sorted = contract_client_ids.clone();
    sorted.sort();
    assert_eq!(
        contract_client_ids, sorted,
        "Client IDs should be in sorted order from the internal storage"
    );
}

// =========================================================================
// Reconnection (same client, same contract, new channel)
// =========================================================================

#[tokio::test(flavor = "current_thread")]
async fn test_reconnection_updates_channel_not_count() {
    let mut executor = create_executor().await;
    let key = store_contract(&mut executor, b"reconnect_test").await;
    let instance_id = *key.id();
    let client_id = ClientId::next();

    // First registration
    let (tx1, _rx1) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    executor
        .register_contract_notifier(instance_id, client_id, tx1, None, None)
        .expect("first registration should succeed");

    // Re-registration with a new channel (simulates reconnection)
    let (tx2, _rx2) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    executor
        .register_contract_notifier(instance_id, client_id, tx2, None, None)
        .expect("reconnection should succeed");

    // Should still only have 1 subscriber, not 2
    let subs = executor.get_subscription_info();
    let contract_sub_count = subs
        .iter()
        .filter(|info| info.instance_id == instance_id)
        .count();
    assert_eq!(
        contract_sub_count, 1,
        "Reconnection should update channel, not add duplicate"
    );
}

// =========================================================================
// Reconnection should not inflate per-client count
// =========================================================================

#[tokio::test(flavor = "current_thread")]
async fn test_reconnection_does_not_inflate_client_count() {
    let mut executor = create_executor().await;
    let client_id = ClientId::next();

    // Register the client for one contract
    let key = store_contract(&mut executor, b"reconnect_count_test").await;
    let (tx1, _rx1) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    executor
        .register_contract_notifier(*key.id(), client_id, tx1, None, None)
        .expect("registration should succeed");

    // Reconnect multiple times with new channels — per-client count should stay 1
    for _ in 0..5 {
        let (tx, _rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        executor
            .register_contract_notifier(*key.id(), client_id, tx, None, None)
            .expect("reconnection should succeed");
    }

    // Now try to subscribe to more contracts (up to the limit)
    // This should succeed because reconnections didn't inflate the count
    let mut receivers = Vec::new();
    for i in 1..MAX_SUBSCRIPTIONS_PER_CLIENT {
        let seed = format!("reconnect_count_extra_{i}");
        let extra_key = store_contract(&mut executor, seed.as_bytes()).await;
        let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        executor
            .register_contract_notifier(*extra_key.id(), client_id, tx, None, None)
            .unwrap_or_else(|e| {
                panic!("Registration {i} should succeed (reconnections didn't inflate count): {e}")
            });
        receivers.push(rx);
    }
}

// =========================================================================
// Observability: dropped notification to a registered subscriber (#4681)
// =========================================================================

/// Install a thread-local `tracing` subscriber that records every event as a
/// `"<LEVEL> field=value ..."` string. Returns the captured-message buffer and
/// the default-subscriber guard (drop it to detach the capture).
///
/// The mechanics live in [`crate::util::test_log_capture`] because a
/// thread-local capture alone is order-dependent: a concurrently-running test
/// that is the first to reach one of the callsites asserted on here can pin its
/// process-global `tracing` `Interest` to `never`, and the event then never
/// arrives (#4927). Every test in this file asserting on captured logs depends
/// on that helper's fix — do not inline a bare `set_default` capture back here.
#[cfg(feature = "trace")]
fn install_log_capture() -> (
    std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    tracing::subscriber::DefaultGuard,
) {
    crate::util::test_log_capture::install()
}

/// Re-scope of #4681 by #5040: an ABSENT subscriber entry must NOT warn.
///
/// #4773 deliberately treated "missing" and "empty" snapshots uniformly and
/// warned on both. In production the missing case is the ordinary steady state
/// for any contract a node hosts for the NETWORK with no local client attached
/// (the network mesh is fed by `broadcast_state_change`, not by this local
/// fan-out), so nothing is undelivered. Warning on it produced 22,413 lines in
/// one day on a single node — 96.6% of them for one zero-subscriber contract —
/// which buried the empty-entry case that #4681 actually exists to surface.
/// PR #4773's own reviewer note predicted this ("a follow-up could rate-limit
/// it if it proves noisy").
///
/// The mock executor has no shared storage, so this exercises the LOCAL-storage
/// (`else`) branch — see the `_shared_*` tests below for the shared branch.
#[cfg(feature = "trace")]
#[tokio::test(flavor = "current_thread")]
async fn send_update_notification_absent_local_snapshot_does_not_warn() {
    let mut executor = create_executor().await;
    let contract = test_contract(b"warn_no_subscribers_4681");
    let key = contract.key();
    let instance_id = *key.id();

    let (messages, guard) = install_log_capture();

    // Fresh install of a contract with NO registered subscribers hits the
    // missing-snapshot path in `send_update_notification`.
    executor
        .upsert_contract_state(
            key,
            either::Either::Left(WrappedState::new(vec![1, 2, 3])),
            RelatedContracts::default(),
            Some(contract),
        )
        .await
        .expect("store contract");

    drop(guard);

    let logs = messages.lock().unwrap();
    let id_str = instance_id.to_string();
    assert!(
        !logs
            .iter()
            .any(|l| l.starts_with("WARN") && l.contains("no subscriber snapshot")),
        "an ABSENT local snapshot must not WARN (nothing is owed locally); \
         captured: {logs:?}"
    );
    // The condition remains observable at DEBUG *in debug builds only*.
    // `release_max_level_info` (crates/core/Cargo.toml) compiles `debug!` out of
    // release, so in a shipped binary the absent case is silent, not merely
    // quiet. That is deliberate — it is the steady state and carries no operator
    // action — but it means this assertion pins a line production does not
    // emit, and a log grep can no longer tell "no subscriber registered" from
    // "never reached". See #5040.
    assert!(
        logs.iter().any(|l| l.starts_with("DEBUG")
            && l.contains("no local subscriber")
            && l.contains("local storage")
            && l.contains(&id_str)),
        "expected a local-storage DEBUG naming instance_id {id_str}; captured: {logs:?}"
    );
}

/// Regression for #4681 (main revise item): the empty-but-present case. The
/// channel-closed cleanup inside `send_update_notification` empties a
/// subscriber vec in place (leaving `Some([])` in the map), so the NEXT
/// committed update must still emit a WARN — an empty snapshot is as silent a
/// drop as a missing one, and is the MORE diagnostic case (a subscriber was
/// registered and lost). LOCAL-storage branch.
#[cfg(feature = "trace")]
#[tokio::test(flavor = "current_thread")]
async fn send_update_notification_empty_local_snapshot_emits_warn() {
    let mut executor = create_executor().await;
    let contract = test_contract(b"warn_empty_local_4681");
    let key = contract.key();
    let instance_id = *key.id();

    // Simulate the post-cleanup state: an entry that exists but whose
    // subscriber vec has been emptied by the channel-closed `retain`. The
    // matching (empty) `subscriber_summaries` entry mirrors the real cleanup,
    // which retains the summaries map. (`pool_tests` is a descendant module of
    // `executor`, so it may touch these private fields.)
    executor
        .update_notifications
        .insert(instance_id, Vec::new());
    executor
        .subscriber_summaries
        .insert(instance_id, std::collections::HashMap::new());

    let (messages, guard) = install_log_capture();

    // Fresh install still calls `send_update_notification`; it now finds a
    // present-but-empty local snapshot.
    executor
        .upsert_contract_state(
            key,
            either::Either::Left(WrappedState::new(vec![9, 9, 9])),
            RelatedContracts::default(),
            Some(contract),
        )
        .await
        .expect("store contract");

    drop(guard);

    let logs = messages.lock().unwrap();
    let id_str = instance_id.to_string();
    assert!(
        logs.iter().any(|l| l.starts_with("WARN")
            && l.contains("no subscriber snapshot")
            && l.contains("local storage")
            && l.contains(&id_str)),
        "an empty (present) local snapshot must still WARN naming instance_id \
         {id_str}; captured: {logs:?}"
    );
    drop(logs);
    // Deterministic, non-log discriminator. This test and its shared twin were
    // the only two carried entirely by a positive log assertion, which is what
    // #4927 flakes on (a dropped capture reads as a missing WARN). The entry
    // removal is observable in the map, so a #4927-class flake can no longer
    // turn either of them into a silent false result.
    assert!(
        !executor.update_notifications.contains_key(&instance_id),
        "the emptied local entry must also be dropped"
    );
}

/// Re-scope of #4681 by #5040, SHARED-storage branch: an ABSENT shared
/// subscriber entry must NOT warn. This is the exact production path that
/// produced the 22k/day storm (`shared_notifications.get(&instance_id) ==
/// None` for a network-hosted contract with no local client). See the
/// local-storage sibling above for the full rationale.
#[cfg(feature = "trace")]
#[tokio::test(flavor = "current_thread")]
async fn send_update_notification_absent_shared_snapshot_does_not_warn() {
    let mut executor = create_executor().await;
    // Attach empty shared storage so `send_update_notification` takes the
    // shared branch instead of the local one.
    executor.set_shared_notifications(
        std::sync::Arc::new(dashmap::DashMap::new()),
        std::sync::Arc::new(dashmap::DashMap::new()),
        std::sync::Arc::new(dashmap::DashMap::new()),
    );

    let contract = test_contract(b"warn_missing_shared_4681");
    let key = contract.key();
    let instance_id = *key.id();

    let (messages, guard) = install_log_capture();

    executor
        .upsert_contract_state(
            key,
            either::Either::Left(WrappedState::new(vec![1, 2, 3])),
            RelatedContracts::default(),
            Some(contract),
        )
        .await
        .expect("store contract");

    drop(guard);

    let logs = messages.lock().unwrap();
    let id_str = instance_id.to_string();
    assert!(
        !logs
            .iter()
            .any(|l| l.starts_with("WARN") && l.contains("no subscriber snapshot")),
        "an ABSENT shared snapshot must not WARN (nothing is owed locally); \
         captured: {logs:?}"
    );
    assert!(
        logs.iter().any(|l| l.starts_with("DEBUG")
            && l.contains("no local subscriber")
            && l.contains("shared storage")
            && l.contains(&id_str)),
        "expected a shared-storage DEBUG naming instance_id {id_str}; captured: {logs:?}"
    );
}

/// Regression for #4681 (main revise item), SHARED-storage branch: a
/// present-but-EMPTY shared subscriber vec (the state the in-place channel-
/// closed `retain` leaves behind) must still emit a shared-storage WARN rather
/// than snapshotting `Some([])` and returning silently.
#[cfg(feature = "trace")]
#[tokio::test(flavor = "current_thread")]
async fn send_update_notification_empty_shared_snapshot_emits_warn() {
    let mut executor = create_executor().await;
    let shared_notifications = std::sync::Arc::new(dashmap::DashMap::new());
    executor.set_shared_notifications(
        shared_notifications.clone(),
        std::sync::Arc::new(dashmap::DashMap::new()),
        std::sync::Arc::new(dashmap::DashMap::new()),
    );

    let contract = test_contract(b"warn_empty_shared_4681");
    let key = contract.key();
    let instance_id = *key.id();

    // Pre-seed a present-but-empty subscriber vec (post-`retain` state).
    shared_notifications.insert(instance_id, Vec::new());

    let (messages, guard) = install_log_capture();

    executor
        .upsert_contract_state(
            key,
            either::Either::Left(WrappedState::new(vec![7, 7, 7])),
            RelatedContracts::default(),
            Some(contract),
        )
        .await
        .expect("store contract");

    drop(guard);

    let logs = messages.lock().unwrap();
    let id_str = instance_id.to_string();
    assert!(
        logs.iter().any(|l| l.starts_with("WARN")
            && l.contains("no subscriber snapshot")
            && l.contains("shared storage")
            && l.contains(&id_str)),
        "an empty (present) shared snapshot must still WARN naming instance_id \
         {id_str}; captured: {logs:?}"
    );
    // The corrected wording is part of the fix: the old text claimed a delivery
    // was being dropped at this instant, when the subscriber was actually lost
    // on an earlier update and already reported per-client at DEBUG. Pinned
    // so a revert to the misleading phrasing fails.
    assert!(
        logs.iter()
            .any(|l| l.starts_with("WARN") && l.contains("stale entry dropped")),
        "the WARN must say the entry was stale, not that a delivery was just \
         dropped; captured: {logs:?}"
    );
    drop(logs);
    // Deterministic, non-log discriminator — see the local twin above.
    assert!(
        !shared_notifications.contains_key(&instance_id),
        "the emptied shared entry must also be dropped"
    );
}

/// Regression for #5040 — the storm itself, and the assertion that actually
/// fails without the fix.
///
/// The empty-but-present entry was pruned only opportunistically (by the next
/// `RuntimePool::remove_client` from ANY client), so until that happened EVERY
/// committed update on the contract re-emitted the WARN. On a contract taking
/// sustained update traffic with no local subscriber that is unbounded: the
/// reporting node logged 22,413 lines in a day, 96.6% for one contract.
///
/// The loss is worth at most one line here (it is already reported per-client
/// at DEBUG, and counted, at the point of loss), so the entry is dropped when
/// it goes empty and every subsequent update reads as ABSENT (DEBUG). Two
/// committed updates must therefore produce ONE WARN, not two.
#[cfg(feature = "trace")]
#[tokio::test(flavor = "current_thread")]
async fn empty_shared_snapshot_warns_once_not_on_every_update() {
    let mut executor = create_executor().await;
    let shared_notifications = std::sync::Arc::new(dashmap::DashMap::new());
    let shared_summaries = std::sync::Arc::new(dashmap::DashMap::new());
    executor.set_shared_notifications(
        shared_notifications.clone(),
        shared_summaries.clone(),
        std::sync::Arc::new(dashmap::DashMap::new()),
    );

    let contract = test_contract(b"warn_once_5040");
    let key = contract.key();
    let instance_id = *key.id();

    // Post-`retain` state: entry present, subscriber vec emptied in place.
    //
    // The summaries sibling is seeded NON-EMPTY on purpose. That is the shape
    // the real cleanup leaves behind (the local failure path historically never
    // pruned per-client summaries), and it is the shape that catches an
    // orphaned summaries entry. Seeding an empty map instead makes the
    // `!contains_key` assertion below pass no matter what the production code
    // does, because a conditional `remove_if(.., is_empty)` would clear it
    // anyway — a vacuous test that reports success without exercising the fix.
    let dead_client = ClientId::next();
    shared_notifications.insert(instance_id, Vec::new());
    shared_summaries.insert(
        instance_id,
        std::collections::HashMap::from([(dead_client, None)]),
    );

    let (messages, guard) = install_log_capture();

    // Two committed updates over the same empty entry.
    for state in [vec![1u8, 1, 1], vec![2u8, 2, 2]] {
        executor
            .upsert_contract_state(
                key,
                either::Either::Left(WrappedState::new(state)),
                RelatedContracts::default(),
                Some(contract.clone()),
            )
            .await
            .expect("store contract");
    }

    drop(guard);

    let logs = messages.lock().unwrap();
    let warns = logs
        .iter()
        .filter(|l| l.starts_with("WARN") && l.contains("no subscriber snapshot"))
        .count();
    assert_eq!(
        warns, 1,
        "an emptied subscriber entry must WARN exactly once, not once per \
         committed update (#5040); captured: {logs:?}"
    );

    // The entry (and its summaries sibling) is gone, so the next update reads
    // as ABSENT rather than re-warning — this is what bounds the storm.
    assert!(
        !shared_notifications.contains_key(&instance_id),
        "the emptied subscriber entry must be removed once observed"
    );
    assert!(
        !shared_summaries.contains_key(&instance_id),
        "the emptied summaries sibling must be removed alongside it"
    );
}

/// Captured lines at `level` reporting a subscriber lost to a closed channel.
#[cfg(feature = "trace")]
fn channel_closed_lines(logs: &[String], level: &str) -> usize {
    logs.iter()
        .filter(|l| {
            l.starts_with(level)
                && l.contains("update notification")
                && l.contains("channel closed")
        })
        .count()
}

/// Regression for #5040, source half: the entry is dropped AS it empties, in
/// the channel-closed `retain` itself, not merely when a later update happens
/// to observe it.
///
/// This is the path that actually creates the empty entry in production: a
/// client's receiver goes away as its connection ends, and an update already
/// queued ahead of its Disconnect finds the channel closed. That is how a
/// client normally leaves (every page reload, #6070), so it is reported once,
/// at DEBUG, never as an ERROR. Dropping the entry there means no subsequent
/// update warns about it at all.
#[cfg(feature = "trace")]
#[tokio::test(flavor = "current_thread")]
async fn closed_subscriber_channel_drops_entry_at_point_of_loss() {
    let mut executor = create_executor().await;
    let shared_notifications = std::sync::Arc::new(dashmap::DashMap::new());
    let shared_summaries = std::sync::Arc::new(dashmap::DashMap::new());
    executor.set_shared_notifications(
        shared_notifications.clone(),
        shared_summaries.clone(),
        std::sync::Arc::new(dashmap::DashMap::new()),
    );

    let contract = test_contract(b"closed_channel_5040");
    let key = contract.key();
    let instance_id = *key.id();

    // A registered subscriber whose receiver has been dropped: the notification
    // send fails `Closed`, which is what empties the vec in place.
    let client_id = ClientId::next();
    let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    drop(rx);
    shared_notifications.insert(instance_id, vec![SubscriberEntry::new(client_id, tx, None)]);
    shared_summaries.insert(
        instance_id,
        std::collections::HashMap::from([(client_id, None)]),
    );

    let (messages, guard) = install_log_capture();

    for state in [vec![1u8, 1, 1], vec![2u8, 2, 2]] {
        executor
            .upsert_contract_state(
                key,
                either::Either::Left(WrappedState::new(state)),
                RelatedContracts::default(),
                Some(contract.clone()),
            )
            .await
            .expect("store contract");
    }

    drop(guard);

    let logs = messages.lock().unwrap();
    // A client that left is not a fault (#6070)...
    assert_eq!(
        channel_closed_lines(&logs, "ERROR"),
        0,
        "a closed subscriber channel must not be an ERROR; captured: {logs:?}"
    );
    // ...but the loss is still reported once, at the point of loss.
    assert_eq!(
        channel_closed_lines(&logs, "DEBUG"),
        1,
        "a closed subscriber channel must be reported once at DEBUG; \
         captured: {logs:?}"
    );
    // The second update must not warn: the entry was already dropped.
    assert!(
        !logs
            .iter()
            .any(|l| l.starts_with("WARN") && l.contains("no subscriber snapshot")),
        "dropping the entry at the point of loss must leave nothing for a later \
         update to warn about; captured: {logs:?}"
    );
    assert!(
        !shared_notifications.contains_key(&instance_id),
        "the subscriber entry must be removed as it empties"
    );
    assert!(
        !shared_summaries.contains_key(&instance_id),
        "the summaries sibling must be removed alongside it"
    );
}

/// Regression for #5040 — the LOCAL-storage twin of the test above.
///
/// Review found the source fix had landed only on the shared branch while the
/// comments and PR body claimed both. For the identical sequence the local
/// branch emitted one extra WARN (the entry survived to the next update) and
/// leaked the dead client's summary, because its channel-closed cleanup only
/// ran `retain` — it never pruned `subscriber_summaries` and never dropped the
/// emptied entry. The pooled executor is what production uses, but this branch
/// is what the mock/simulation harness runs, so it was untested in both senses.
#[cfg(feature = "trace")]
#[tokio::test(flavor = "current_thread")]
async fn closed_subscriber_channel_drops_entry_at_point_of_loss_local() {
    let mut executor = create_executor().await;
    let contract = test_contract(b"closed_channel_local_5040");
    let key = contract.key();
    let instance_id = *key.id();

    // No shared storage installed, so this takes the local branch.
    let client_id = ClientId::next();
    let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    drop(rx);
    executor
        .update_notifications
        .insert(instance_id, vec![SubscriberEntry::new(client_id, tx, None)]);
    executor.subscriber_summaries.insert(
        instance_id,
        std::collections::HashMap::from([(client_id, None)]),
    );
    executor.client_subscription_counts.insert(client_id, 1);

    let (messages, guard) = install_log_capture();

    for state in [vec![1u8, 1, 1], vec![2u8, 2, 2]] {
        executor
            .upsert_contract_state(
                key,
                either::Either::Left(WrappedState::new(state)),
                RelatedContracts::default(),
                Some(contract.clone()),
            )
            .await
            .expect("store contract");
    }

    drop(guard);

    let logs = messages.lock().unwrap();
    assert_eq!(
        channel_closed_lines(&logs, "ERROR"),
        0,
        "a closed subscriber channel must not be an ERROR on the local branch \
         either; captured: {logs:?}"
    );
    assert_eq!(
        channel_closed_lines(&logs, "DEBUG"),
        1,
        "a closed subscriber channel must be reported once at DEBUG on the \
         local branch too; captured: {logs:?}"
    );
    assert!(
        !logs
            .iter()
            .any(|l| l.starts_with("WARN") && l.contains("no subscriber snapshot")),
        "the local branch must also drop the entry at the point of loss, leaving \
         nothing for the next update to warn about; captured: {logs:?}"
    );
    assert!(
        !executor.update_notifications.contains_key(&instance_id),
        "the local subscriber entry must be removed as it empties"
    );
    assert!(
        !executor.subscriber_summaries.contains_key(&instance_id),
        "the local summaries sibling must be removed alongside it"
    );
    assert!(
        executor.client_subscription_counts.is_empty(),
        "the lost subscription must be given back to the client's limit"
    );
}

/// Regression for #6070: a client that reconnects over and over (a page being
/// reloaded) leaves nothing behind, whichever side of its Disconnect the next
/// update lands on.
///
/// Every cycle is a new `ClientId` subscribing to the same contract and
/// receiving one update, after which its receiver goes away. In odd cycles
/// another update is handled BEFORE the client's Disconnect, which is the race
/// that logged an ERROR per reload; in even cycles the Disconnect comes first.
/// The Disconnect is the pool's own `remove_shared_client`.
#[cfg(feature = "trace")]
#[tokio::test(flavor = "current_thread")]
async fn reconnecting_clients_leave_no_stale_subscriptions() {
    use crate::contract::executor::runtime::remove_shared_client;

    const RECONNECTS: u32 = 16;

    async fn put(
        executor: &mut Executor<MockWasmRuntime, MockStateStorage>,
        contract: &ContractContainer,
        version: &mut u32,
    ) {
        *version += 1;
        executor
            .upsert_contract_state(
                contract.key(),
                either::Either::Left(WrappedState::new(version.to_be_bytes().to_vec())),
                RelatedContracts::default(),
                Some(contract.clone()),
            )
            .await
            .expect("store contract");
    }

    let mut executor = create_executor().await;
    let shared_notifications = std::sync::Arc::new(dashmap::DashMap::new());
    let shared_summaries = std::sync::Arc::new(dashmap::DashMap::new());
    let shared_client_counts = std::sync::Arc::new(dashmap::DashMap::new());
    executor.set_shared_notifications(
        shared_notifications.clone(),
        shared_summaries.clone(),
        shared_client_counts.clone(),
    );
    let contract = test_contract(b"reconnect_6070");
    let instance_id = *contract.key().id();
    let mut version = 0u32;

    let (messages, guard) = install_log_capture();

    for cycle in 0..RECONNECTS {
        // What `RuntimePool::register_contract_notifier` writes.
        let client_id = ClientId::next();
        let (tx, mut rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        shared_notifications
            .entry(instance_id)
            .or_insert_with(Vec::new)
            .push(SubscriberEntry::new(client_id, tx, None));
        shared_summaries
            .entry(instance_id)
            .or_insert_with(std::collections::HashMap::new)
            .insert(client_id, None);
        shared_client_counts.insert(client_id, 1);

        put(&mut executor, &contract, &mut version).await;
        assert!(
            matches!(rx.try_recv().as_ref().map(|m| m.as_result()), Ok(Ok(_))),
            "cycle {cycle}: the connected client must receive the update"
        );

        drop(rx);
        if cycle % 2 == 1 {
            put(&mut executor, &contract, &mut version).await;
        }
        remove_shared_client(
            &shared_notifications,
            &shared_summaries,
            &shared_client_counts,
            client_id,
        );

        assert!(
            shared_notifications.is_empty(),
            "cycle {cycle}: stale notification sender"
        );
        assert!(shared_summaries.is_empty(), "cycle {cycle}: stale summary");
        assert!(
            shared_client_counts.is_empty(),
            "cycle {cycle}: stale per-client count"
        );
    }
    put(&mut executor, &contract, &mut version).await;

    drop(guard);

    let logs = messages.lock().unwrap();
    // Every odd cycle really did hit the closed channel, so the absence of an
    // ERROR below is not because the race never happened.
    assert_eq!(
        channel_closed_lines(&logs, "DEBUG") + channel_closed_lines(&logs, "ERROR"),
        RECONNECTS as usize / 2,
        "each racing update must find one closed channel; captured: {logs:?}"
    );
    assert!(
        !logs
            .iter()
            .any(|l| l.starts_with("ERROR") || l.starts_with("WARN")),
        "a client leaving must log neither an ERROR nor a WARN; captured: {logs:?}"
    );
}

/// Regression for #5040: PARTIAL failure — one subscriber dies, one survives.
///
/// This is the only shape in which the per-client summaries prune matters, and
/// therefore the only shape that can catch its absence. Every other test here
/// uses all-or-nothing failure, where the whole-entry cleanup removes the
/// summaries map anyway and so masks a missing per-client prune entirely (the
/// prune was a surviving mutant until this test existed).
///
/// With a survivor present the vec stays non-empty, the entry is never dropped,
/// and a dead client's summary would persist for the lifetime of the contract.
/// Also the only test asserting a live subscriber actually RECEIVES its
/// notification, which pins that the fan-out path still works at all.
///
/// No `trace` gate: this asserts on map state and a delivered notification,
/// not on captured logs.
#[tokio::test(flavor = "current_thread")]
async fn partial_failure_prunes_only_the_dead_subscriber_local() {
    let mut executor = create_executor().await;
    let contract = test_contract(b"partial_failure_5040");
    let key = contract.key();
    let instance_id = *key.id();

    let dead_client = ClientId::next();
    let live_client = ClientId::next();
    let (dead_tx, dead_rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    let (live_tx, mut live_rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    drop(dead_rx);

    // Sorted by ClientId, matching the production insert order.
    let mut subs = vec![
        SubscriberEntry::new(dead_client, dead_tx, None),
        SubscriberEntry::new(live_client, live_tx, None),
    ];
    subs.sort_by_key(|e| e.client_id);
    executor.update_notifications.insert(instance_id, subs);
    executor.subscriber_summaries.insert(
        instance_id,
        std::collections::HashMap::from([(dead_client, None), (live_client, None)]),
    );

    executor
        .upsert_contract_state(
            key,
            either::Either::Left(WrappedState::new(vec![5, 5, 5])),
            RelatedContracts::default(),
            Some(contract),
        )
        .await
        .expect("store contract");

    // The dead subscriber is pruned from BOTH maps; the survivor is untouched.
    let notifiers = executor
        .update_notifications
        .get(&instance_id)
        .expect("entry must survive — a live subscriber remains");
    assert_eq!(
        notifiers.len(),
        1,
        "only the dead subscriber may be removed from the notifier list"
    );
    assert_eq!(
        notifiers[0].client_id, live_client,
        "the surviving subscriber must be the live one"
    );

    let summaries = executor
        .subscriber_summaries
        .get(&instance_id)
        .expect("summaries entry must survive alongside the notifier entry");
    assert!(
        !summaries.contains_key(&dead_client),
        "the dead subscriber's summary must be pruned — otherwise it leaks for \
         the lifetime of the contract, which is exactly what the per-client \
         prune exists to prevent"
    );
    assert!(
        summaries.contains_key(&live_client),
        "the live subscriber's summary must NOT be collaterally removed"
    );

    // And the survivor actually got its notification.
    match live_rx.try_recv().as_ref().map(|m| m.as_result()) {
        Ok(Ok(resp)) => {
            let as_str = format!("{resp:?}");
            assert!(
                as_str.contains("UpdateNotification"),
                "the live subscriber must receive an UpdateNotification; got: {as_str}"
            );
        }
        other => panic!("the live subscriber must receive its notification; got: {other:?}"),
    }
}

/// The SHARED-storage twin of the partial-failure test above — the branch
/// production actually runs (`handler.rs` wires `ContractExecutor =
/// RuntimePool`, and every pooled executor gets shared storage).
///
/// Same reasoning: the shared per-client summaries prune is masked by
/// all-or-nothing failure, because the whole-entry cleanup removes the
/// summaries map anyway. Only a surviving subscriber exposes it.
#[tokio::test(flavor = "current_thread")]
async fn partial_failure_prunes_only_the_dead_subscriber_shared() {
    let mut executor = create_executor().await;
    let shared_notifications = std::sync::Arc::new(dashmap::DashMap::new());
    let shared_summaries = std::sync::Arc::new(dashmap::DashMap::new());
    executor.set_shared_notifications(
        shared_notifications.clone(),
        shared_summaries.clone(),
        std::sync::Arc::new(dashmap::DashMap::new()),
    );

    let contract = test_contract(b"partial_failure_shared_5040");
    let key = contract.key();
    let instance_id = *key.id();

    let dead_client = ClientId::next();
    let live_client = ClientId::next();
    let (dead_tx, dead_rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    let (live_tx, mut live_rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    drop(dead_rx);

    let mut subs = vec![
        SubscriberEntry::new(dead_client, dead_tx, None),
        SubscriberEntry::new(live_client, live_tx, None),
    ];
    subs.sort_by_key(|e| e.client_id);
    shared_notifications.insert(instance_id, subs);
    shared_summaries.insert(
        instance_id,
        std::collections::HashMap::from([(dead_client, None), (live_client, None)]),
    );

    executor
        .upsert_contract_state(
            key,
            either::Either::Left(WrappedState::new(vec![6, 6, 6])),
            RelatedContracts::default(),
            Some(contract),
        )
        .await
        .expect("store contract");

    let notifiers = shared_notifications
        .get(&instance_id)
        .expect("entry must survive — a live subscriber remains");
    assert_eq!(
        notifiers.len(),
        1,
        "only the dead subscriber may be removed from the notifier list"
    );
    assert_eq!(
        notifiers[0].client_id, live_client,
        "the surviving subscriber must be the live one"
    );
    drop(notifiers);

    let summaries = shared_summaries
        .get(&instance_id)
        .expect("summaries entry must survive alongside the notifier entry");
    assert!(
        !summaries.contains_key(&dead_client),
        "the dead subscriber's summary must be pruned on the shared branch too"
    );
    assert!(
        summaries.contains_key(&live_client),
        "the live subscriber's summary must NOT be collaterally removed"
    );
    drop(summaries);

    match live_rx.try_recv().as_ref().map(|m| m.as_result()) {
        Ok(Ok(resp)) => {
            let as_str = format!("{resp:?}");
            assert!(
                as_str.contains("UpdateNotification"),
                "the live subscriber must receive an UpdateNotification; got: {as_str}"
            );
        }
        other => panic!("the live subscriber must receive its notification; got: {other:?}"),
    }
}

/// Regression for #4681 mechanism 2: a notification dropped because the
/// subscriber's channel was FULL must invalidate that client's cached summary,
/// so the NEXT update resyncs it with full state instead of another delta.
///
/// Why this is a correctness bug and not just staleness: deltas are
/// incremental. A missed delta is never made up by subsequent deltas, so
/// without the invalidation the subscriber is permanently DIVERGED — silently
/// wrong, not merely behind. The old code dropped the notification with a WARN
/// and no recovery of any kind.
///
/// The mock runtime returns the full state as its "delta", so the payload bytes
/// are identical either way; the discriminator is the `UpdateData` VARIANT.
#[tokio::test(flavor = "current_thread")]
#[serial_test::serial(subscriber_logs)]
async fn full_channel_drop_forces_full_state_resync_local() {
    let mut executor = create_executor().await;
    let contract = test_contract(b"full_channel_resync_4681");
    let key = contract.key();
    let instance_id = *key.id();

    let client_id = ClientId::next();
    let (tx, mut rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    executor.update_notifications.insert(
        instance_id,
        vec![SubscriberEntry::new(client_id, tx.clone(), None)],
    );
    // A cached summary is what makes this client eligible for DELTAS.
    executor.subscriber_summaries.insert(
        instance_id,
        std::collections::HashMap::from([(
            client_id,
            Some(StateSummary::from(vec![1u8, 2, 3]).into_owned()),
        )]),
    );

    // Saturate the channel so the next try_send returns Full.
    for _ in 0..SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE {
        tx.try_send(crate::client_events::HostNotification::unique(Ok(
            freenet_stdlib::client_api::HostResponse::Ok,
        )))
        .expect("prefill the subscriber channel to capacity");
    }

    // Update 1: dropped, because the channel is full.
    executor
        .upsert_contract_state(
            key,
            either::Either::Left(WrappedState::new(vec![7, 7, 7])),
            RelatedContracts::default(),
            Some(contract.clone()),
        )
        .await
        .expect("store contract");

    assert!(
        executor
            .subscriber_summaries
            .get(&instance_id)
            .and_then(|s| s.get(&client_id))
            .expect("the client must stay registered")
            .is_none(),
        "a full-channel drop must invalidate the cached summary, otherwise the \
         next update is another delta and the client stays diverged forever"
    );

    // Drain, so the next notification can actually be delivered.
    while rx.try_recv().is_ok() {}

    // Update 2: must be FULL STATE, not a delta.
    executor
        .upsert_contract_state(
            key,
            either::Either::Left(WrappedState::new(vec![8, 8, 8])),
            RelatedContracts::default(),
            Some(contract),
        )
        .await
        .expect("store contract");

    let received = rx.try_recv().expect("the resync notification must arrive");
    match received.as_result() {
        Ok(freenet_stdlib::client_api::HostResponse::ContractResponse(
            ContractResponse::UpdateNotification { update, .. },
        )) => {
            assert!(
                matches!(update, UpdateData::State(_)),
                "after a full-channel drop the client must be resynced with FULL \
                 STATE; got {update:?}, which leaves it diverged"
            );
        }
        other => panic!("expected an UpdateNotification; got {other:?}"),
    }
}

/// The SHARED-storage twin of the full-channel resync test — the arm
/// production actually runs (`handler.rs` wires `ContractExecutor =
/// RuntimePool`, and every pooled executor gets shared storage).
///
/// The fix was applied identically to two independently-buggable arms, so a
/// regression in the shared one would otherwise reach production uncaught.
#[tokio::test(flavor = "current_thread")]
#[serial_test::serial(subscriber_logs)]
async fn full_channel_drop_forces_full_state_resync_shared() {
    let mut executor = create_executor().await;
    let shared_notifications = std::sync::Arc::new(dashmap::DashMap::new());
    let shared_summaries = std::sync::Arc::new(dashmap::DashMap::new());
    executor.set_shared_notifications(
        shared_notifications.clone(),
        shared_summaries.clone(),
        std::sync::Arc::new(dashmap::DashMap::new()),
    );

    let contract = test_contract(b"full_channel_resync_shared_4681");
    let key = contract.key();
    let instance_id = *key.id();

    let client_id = ClientId::next();
    let (tx, mut rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    shared_notifications.insert(
        instance_id,
        vec![SubscriberEntry::new(client_id, tx.clone(), None)],
    );
    // A cached summary is what makes this client eligible for DELTAS.
    shared_summaries.insert(
        instance_id,
        std::collections::HashMap::from([(
            client_id,
            Some(StateSummary::from(vec![1u8, 2, 3]).into_owned()),
        )]),
    );

    for _ in 0..SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE {
        tx.try_send(crate::client_events::HostNotification::unique(Ok(
            freenet_stdlib::client_api::HostResponse::Ok,
        )))
        .expect("prefill the subscriber channel to capacity");
    }

    // Update 1: dropped, channel full.
    executor
        .upsert_contract_state(
            key,
            either::Either::Left(WrappedState::new(vec![7, 7, 7])),
            RelatedContracts::default(),
            Some(contract.clone()),
        )
        .await
        .expect("store contract");

    assert!(
        shared_summaries
            .get(&instance_id)
            .and_then(|s| s.get(&client_id).cloned())
            .expect("the client must stay registered")
            .is_none(),
        "a full-channel drop must invalidate the cached summary on the SHARED \
         arm too, otherwise the next update is another delta and the client \
         stays diverged forever"
    );

    while rx.try_recv().is_ok() {}

    // Update 2: must be FULL STATE, not a delta.
    executor
        .upsert_contract_state(
            key,
            either::Either::Left(WrappedState::new(vec![8, 8, 8])),
            RelatedContracts::default(),
            Some(contract),
        )
        .await
        .expect("store contract");

    let received = rx.try_recv().expect("the resync notification must arrive");
    match received.as_result() {
        Ok(freenet_stdlib::client_api::HostResponse::ContractResponse(
            ContractResponse::UpdateNotification { update, .. },
        )) => {
            assert!(
                matches!(update, UpdateData::State(_)),
                "after a full-channel drop the client must be resynced with FULL \
                 STATE; got {update:?}, which leaves it diverged"
            );
        }
        other => panic!("expected an UpdateNotification; got {other:?}"),
    }
}

/// Source-scrape pin for the #4681 delivery counters.
///
/// Why a source pin: every recorder call is gated behind
/// `if let Some(op_manager) = self.op_manager.as_ref()`, and every executor in
/// this suite is built by `Executor::new_mock_wasm(.., None, None)` — i.e.
/// `op_manager = None`. So no behavioral test here can enter the counting
/// branch, and removing all three calls would leave the suite green. The
/// gauge test pins only JSON serialization of hand-stamped fields; it never
/// runs the counting logic.
///
/// The PR's own claim is that these counters are the only production visibility
/// into local notification delivery, so an untested recording path is exactly
/// the gap worth pinning. Asserts each recorder is called from the arm that
/// owns it, in BOTH the shared and local fan-out branches.
#[test]
fn notification_delivery_counters_are_recorded_from_their_arms() {
    let whole = include_str!("../runtime/executor_impl.rs");
    let squash = |s: &str| -> String { s.chars().filter(|c| !c.is_whitespace()).collect() };

    // Scope to `send_update_notification`. The file has a THIRD
    // `TrySendError::Full` arm, on the delegate-notification path, which is a
    // different concern with its own counter — an unscoped scrape picks it up
    // and the pin fails on correct code.
    let fn_start = whole
        .find("async fn send_update_notification(")
        .expect("send_update_notification not found");
    let fn_end = whole[fn_start..]
        .find("mod full_state_version_gate_pins")
        .expect("end-of-function anchor not found")
        + fn_start;
    let src = &whole[fn_start..fn_end];

    // Each `Full` arm runs from its match pattern to the `Closed` pattern that
    // follows it. Two fan-out branches => two of each.
    let full_arms: Vec<&str> = src
        .match_indices("Err(mpsc::error::TrySendError::Full(_)) => {")
        .map(|(i, _)| {
            let rest = &src[i..];
            let end = rest
                .find("Err(mpsc::error::TrySendError::Closed(_))")
                .expect("a Full arm must be followed by the Closed arm");
            &rest[..end]
        })
        .collect();
    assert_eq!(
        full_arms.len(),
        2,
        "expected the shared and local fan-out branches to each have a Full arm"
    );
    for arm in &full_arms {
        assert!(
            squash(arm).contains("record_notification_dropped_channel_full()"),
            "each full-channel drop must be counted; without it the only \
             production visibility into this drop disappears silently"
        );
    }

    assert_eq!(
        squash(src)
            .matches("record_notification_dropped_channel_closed()")
            .count(),
        2,
        "both fan-out branches must count closed-channel drops"
    );
    assert_eq!(
        squash(src)
            .matches("record_notification_no_local_subscriber()")
            .count(),
        2,
        "both fan-out branches must count the no-local-subscriber case — this is \
         the counter that replaced the diagnostic #5040 had to remove"
    );
}

/// Source-scrape pin for the #5040 TOCTOU fix in
/// `RuntimePool::register_contract_notifier`.
///
/// Why a source pin and not a behavioral test: nothing in the suite constructs
/// a real `RuntimePool` (its only `new` call site is production wiring in
/// `handler.rs`, needing a Config + OpManager). Every `register_contract_notifier`
/// test in this file builds an `Executor`, which resolves to the *other* impl
/// — `bridged_register_contract_notifier` — so the pool path is unreachable
/// from here and reverting the fix would leave the whole suite green.
///
/// The invariant: the already-registered path acquires the
/// `shared_notifications` guard EXACTLY ONCE, doing the binary search and the
/// channel write under that same guard. The split version computed the index
/// under a read guard, released it, then re-acquired `get_mut` — a window in
/// which the entry can shrink (out-of-bounds panic) or vanish entirely
/// (silently skipped write, so the client gets a successful subscribe that
/// never delivers — the failure mode #5040's entry-dropping introduced).
///
/// Whitespace-insensitive so rustfmt cannot break it.
#[test]
fn register_contract_notifier_takes_one_guard_for_search_and_write() {
    let src = include_str!("../runtime/pool.rs");
    // Slice the `already_registered` STATEMENT itself, bounded by two code
    // anchors (both unique in pool.rs), not by prose and not by a wider region.
    //
    // An earlier revision of this pin ended at `MAX_SUBSCRIBERS_PER_CONTRACT`,
    // reasoning that API surface beats a comment as an anchor. It does, but
    // that anchor sits PAST the `else` branch's own `shared_notifications`
    // read, so the region swallowed a second, legitimate acquisition and the
    // count assertion failed on correct code. Bounding the statement exactly
    // is both stabler and narrower than either.
    let start = src
        .find("let already_registered =")
        .expect("`already_registered` binding not found in pool.rs");
    let after = &src[start..];
    let end = after
        .find("if let Some(same_channel)")
        .expect("`if let Some(same_channel)` not found after the binding");
    let already_registered: String = after[..end]
        .chars()
        .filter(|c| !c.is_whitespace())
        .collect();

    assert_eq!(
        already_registered
            .matches("self.shared_notifications")
            .count(),
        1,
        "the already-registered path must touch `shared_notifications` exactly \
         once; a second acquisition reopens the TOCTOU #5040 closed"
    );
    assert!(
        already_registered.contains("self.shared_notifications.get_mut("),
        "the single acquisition must be a WRITE guard (`get_mut`), so the \
         binary search and the channel write happen under it"
    );
    // The guard alone is not the invariant — the WRITE has to still be there.
    // Without this, deleting the refresh entirely satisfies both assertions
    // above while leaving a reconnected client wired to its dead sender
    // forever, receiving nothing. Unreachable behaviorally: nothing in the
    // tree constructs a `RuntimePool`, so no test can observe it.
    assert!(
        already_registered.contains("channels[idx].sender=notification_ch.clone()"),
        "the reconnect path must actually REFRESH the stored channel; without \
         the write a reconnected client keeps its dead sender and silently \
         receives nothing"
    );
}

/// Source-scrape pin for the subscriber-limit-error real-`ContractKey` fix in
/// `RuntimePool::register_contract_notifier`.
///
/// Behavioral coverage for a real `RuntimePool` also lives in
/// `runtime_pool_enforces_hosted_and_per_user_subscriber_caps` in `pool.rs`,
/// alongside `test_subscriber_limit_error_carries_real_contract_key` and
/// `test_per_client_limit_error_carries_real_contract_key` above for the
/// standalone `bridged_register_contract_notifier` path.
///
/// The invariant: all three `subscriber_limit_error(...)` call sites in
/// `pool.rs` (per-contract, per-user, and per-client) resolve the real key via
/// `self.lookup_key(&instance_id)` first, rather
/// than passing the bare `instance_id` straight through — which is exactly
/// what the pre-fix code did, fabricating a zeroed-`CodeHash` key the client
/// could never match against the contract it subscribed to.
///
/// Bounded to the two enforcement blocks by anchors unique in pool.rs (the
/// "New subscriber" comment above the per-contract check, through the
/// "Insert in sorted order" comment that starts the success path), so this
/// cannot vacuously match content elsewhere in the file.
///
/// Whitespace-insensitive so rustfmt cannot break it.
#[test]
fn pool_subscriber_limit_error_resolves_real_key() {
    let src = include_str!("../runtime/pool.rs");
    let start = src
        .find("// New subscriber: enforce per-contract limit")
        .expect("`New subscriber` comment not found in pool.rs");
    let after = &src[start..];
    let end = after
        .find("// Insert in sorted order for efficient lookup")
        .expect("`Insert in sorted order` comment not found after the limit checks");
    let region: String = after[..end]
        .chars()
        .filter(|c| !c.is_whitespace())
        .collect();

    let lookup_count = region.matches("self.lookup_key(&instance_id)").count();
    let error_call_count = region.matches("subscriber_limit_error(").count();
    assert_eq!(
        lookup_count, 3,
        "all three subscriber-limit-error call sites must resolve the real key via \
         `self.lookup_key(&instance_id)` before calling `subscriber_limit_error` \
         (per-contract limit, per-user hosted limit, per-client limit)"
    );
    assert_eq!(
        error_call_count, lookup_count,
        "every subscriber_limit_error call site in the limit-enforcement block must \
         have a matching self.lookup_key(&instance_id)"
    );
    assert_eq!(
        region
            .matches("subscriber_limit_error(instance_id,")
            .count(),
        0,
        "subscriber_limit_error must never be called with the bare \
         `instance_id` directly — that fabricates a zeroed-CodeHash key the \
         client can never match against the refused contract (regression)"
    );
}

/// Regression test (local storage arm): when `get_state_delta` fails for one
/// subscriber (e.g., malformed/empty cached summary causing CBOR EOF), the
/// error must NOT abort `send_update_notification` for remaining subscribers.
/// The failing subscriber must receive a full-state fallback, have its
/// poisoned summary cleared so subsequent updates do not re-trigger the
/// error, and every remaining healthy subscriber must still receive its
/// notification.
#[tokio::test(flavor = "current_thread")]
async fn bad_summary_delta_error_falls_back_and_notifies_remaining_subscribers_local() {
    let mut executor = create_executor().await;
    executor.mock_runtime_mut().get_state_delta_error_when = Some(|summary| summary.is_empty());

    let contract = test_contract(b"bad_summary_fanout_local");
    let key = contract.key();
    let instance_id = *key.id();

    let bad_client = ClientId::next();
    let healthy_client = ClientId::next();
    let (bad_tx, mut bad_rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    let (healthy_tx, mut healthy_rx) =
        tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);

    // Put the failing subscriber FIRST so `?` would abort before healthy_client.
    executor.update_notifications.insert(
        instance_id,
        vec![
            SubscriberEntry::new(bad_client, bad_tx, None),
            SubscriberEntry::new(healthy_client, healthy_tx, None),
        ],
    );
    executor.subscriber_summaries.insert(
        instance_id,
        std::collections::HashMap::from([
            (bad_client, Some(StateSummary::from(vec![]).into_owned())),
            (
                healthy_client,
                Some(StateSummary::from(vec![1u8, 2, 3]).into_owned()),
            ),
        ]),
    );

    executor
        .upsert_contract_state(
            key,
            either::Either::Left(WrappedState::new(vec![9, 9, 9])),
            RelatedContracts::default(),
            Some(contract),
        )
        .await
        .expect("store contract");

    match bad_rx
        .try_recv()
        .expect("subscriber with failing summary must receive full-state fallback")
        .as_result()
    {
        Ok(freenet_stdlib::client_api::HostResponse::ContractResponse(
            ContractResponse::UpdateNotification { update, .. },
        )) => {
            assert!(
                matches!(update, UpdateData::State(_)),
                "failing-delta subscriber must get full state fallback, got {update:?}"
            );
        }
        other => panic!("expected UpdateNotification for bad_client, got {other:?}"),
    }

    match healthy_rx
        .try_recv()
        .expect("remaining healthy subscriber must still receive its notification")
        .as_result()
    {
        Ok(freenet_stdlib::client_api::HostResponse::ContractResponse(
            ContractResponse::UpdateNotification { update, .. },
        )) => {
            assert!(
                matches!(update, UpdateData::Delta(_)),
                "healthy subscriber must still receive delta notification, got {update:?}"
            );
        }
        other => panic!("expected UpdateNotification for healthy_client, got {other:?}"),
    }

    assert!(
        executor
            .subscriber_summaries
            .get(&instance_id)
            .and_then(|s| s.get(&bad_client))
            .expect("bad_client must remain registered")
            .is_none(),
        "poisoned summary must be cleared to None after delta error"
    );

    // Second update: because bad_client's summary was cleared to None,
    // get_state_delta must NOT be invoked on an empty summary again,
    // bad_client receives full state, and healthy_client keeps receiving deltas.
    executor.mock_runtime_mut().get_state_delta_error_when = Some(|summary| {
        assert!(
            !summary.is_empty(),
            "cleared bad_client summary must not invoke get_state_delta on second update"
        );
        false
    });
    executor
        .upsert_contract_state(
            key,
            either::Either::Left(WrappedState::new(vec![8, 8, 8])),
            RelatedContracts::default(),
            None,
        )
        .await
        .expect("second update");
    match bad_rx
        .try_recv()
        .expect("bad_client must receive second notification")
        .as_result()
    {
        Ok(freenet_stdlib::client_api::HostResponse::ContractResponse(
            ContractResponse::UpdateNotification { update, .. },
        )) => assert!(matches!(update, UpdateData::State(_))),
        other => panic!("expected full-state notification on second update, got {other:?}"),
    }
    match healthy_rx
        .try_recv()
        .expect("healthy_client must receive second notification")
        .as_result()
    {
        Ok(freenet_stdlib::client_api::HostResponse::ContractResponse(
            ContractResponse::UpdateNotification { update, .. },
        )) => assert!(matches!(update, UpdateData::Delta(_))),
        other => panic!("expected delta notification on second update, got {other:?}"),
    }
}

/// Regression test (shared storage arm): production twin of the bad-summary
/// fan-out isolation test.
#[tokio::test(flavor = "current_thread")]
async fn bad_summary_delta_error_falls_back_and_notifies_remaining_subscribers_shared() {
    let mut executor = create_executor().await;
    executor.mock_runtime_mut().get_state_delta_error_when = Some(|summary| summary.is_empty());

    let shared_notifications = std::sync::Arc::new(dashmap::DashMap::new());
    let shared_summaries = std::sync::Arc::new(dashmap::DashMap::new());
    executor.set_shared_notifications(
        shared_notifications.clone(),
        shared_summaries.clone(),
        std::sync::Arc::new(dashmap::DashMap::new()),
    );

    let contract = test_contract(b"bad_summary_fanout_shared");
    let key = contract.key();
    let instance_id = *key.id();

    let bad_client = ClientId::next();
    let healthy_client = ClientId::next();
    let (bad_tx, mut bad_rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    let (healthy_tx, mut healthy_rx) =
        tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);

    shared_notifications.insert(
        instance_id,
        vec![
            SubscriberEntry::new(bad_client, bad_tx, None),
            SubscriberEntry::new(healthy_client, healthy_tx, None),
        ],
    );
    shared_summaries.insert(
        instance_id,
        std::collections::HashMap::from([
            (bad_client, Some(StateSummary::from(vec![]).into_owned())),
            (
                healthy_client,
                Some(StateSummary::from(vec![1u8, 2, 3]).into_owned()),
            ),
        ]),
    );

    executor
        .upsert_contract_state(
            key,
            either::Either::Left(WrappedState::new(vec![9, 9, 9])),
            RelatedContracts::default(),
            Some(contract),
        )
        .await
        .expect("store contract");

    match bad_rx
        .try_recv()
        .expect("subscriber with failing summary must receive full-state fallback")
        .as_result()
    {
        Ok(freenet_stdlib::client_api::HostResponse::ContractResponse(
            ContractResponse::UpdateNotification { update, .. },
        )) => {
            assert!(
                matches!(update, UpdateData::State(_)),
                "failing-delta subscriber must get full state fallback, got {update:?}"
            );
        }
        other => panic!("expected UpdateNotification for bad_client, got {other:?}"),
    }

    match healthy_rx
        .try_recv()
        .expect("remaining healthy subscriber must still receive its notification")
        .as_result()
    {
        Ok(freenet_stdlib::client_api::HostResponse::ContractResponse(
            ContractResponse::UpdateNotification { update, .. },
        )) => {
            assert!(
                matches!(update, UpdateData::Delta(_)),
                "healthy subscriber must still receive delta notification, got {update:?}"
            );
        }
        other => panic!("expected UpdateNotification for healthy_client, got {other:?}"),
    }

    assert!(
        shared_summaries
            .get(&instance_id)
            .and_then(|s| s.get(&bad_client).cloned())
            .expect("bad_client must remain registered")
            .is_none(),
        "poisoned summary must be cleared to None after delta error on shared arm"
    );

    // Second update: cleared bad_client summary skips get_state_delta and sends
    // full state while healthy_client keeps receiving deltas.
    executor.mock_runtime_mut().get_state_delta_error_when = Some(|summary| {
        assert!(
            !summary.is_empty(),
            "cleared bad_client summary must not invoke get_state_delta on second update (shared)"
        );
        false
    });
    executor
        .upsert_contract_state(
            key,
            either::Either::Left(WrappedState::new(vec![8, 8, 8])),
            RelatedContracts::default(),
            None,
        )
        .await
        .expect("second update shared");
    match bad_rx
        .try_recv()
        .expect("bad_client must receive second notification (shared)")
        .as_result()
    {
        Ok(freenet_stdlib::client_api::HostResponse::ContractResponse(
            ContractResponse::UpdateNotification { update, .. },
        )) => assert!(matches!(update, UpdateData::State(_))),
        other => panic!("expected full-state notification on second update, got {other:?}"),
    }
    match healthy_rx
        .try_recv()
        .expect("healthy_client must receive second notification (shared)")
        .as_result()
    {
        Ok(freenet_stdlib::client_api::HostResponse::ContractResponse(
            ContractResponse::UpdateNotification { update, .. },
        )) => assert!(matches!(update, UpdateData::Delta(_))),
        other => panic!("expected delta notification on second update, got {other:?}"),
    }
}

// =========================================================================
// Hosted-mode subscriber limits (4096 per contract, 256 per user) and
// hosted fan-out warning threshold (1024 vs 50)
// =========================================================================

fn test_user_id(label: &str) -> crate::wasm_runtime::UserId {
    *crate::wasm_runtime::UserSecretContext::from_token(label.as_bytes()).user_id()
}

/// Hosted subscribers across distinct users may scale past
/// `MAX_SUBSCRIBERS_PER_CONTRACT` (256) up to `MAX_HOSTED_SUBSCRIBERS_PER_CONTRACT`
/// (4096), after which additional registrations are rejected with the real
/// `ContractKey`.
#[tokio::test(flavor = "current_thread")]
#[serial_test::serial(subscriber_logs)]
async fn test_hosted_subscribers_scale_to_4096_across_users() {
    use freenet_stdlib::client_api::{ContractError as StdContractError, RequestError};

    let mut executor = create_executor().await;
    let key = store_contract(&mut executor, b"hosted_sub_limit_4096").await;
    let instance_id = *key.id();

    let users_needed = MAX_HOSTED_SUBSCRIBERS_PER_CONTRACT / MAX_SUBSCRIBERS_PER_CONTRACT;
    assert_eq!(
        users_needed * MAX_SUBSCRIBERS_PER_CONTRACT,
        MAX_HOSTED_SUBSCRIBERS_PER_CONTRACT,
        "hosted cap must be an exact multiple of the per-user cap"
    );

    let mut receivers = Vec::with_capacity(MAX_HOSTED_SUBSCRIBERS_PER_CONTRACT);
    for u in 0..users_needed {
        let user = test_user_id(&format!("hosted-scale-user-{u}"));
        for _ in 0..MAX_SUBSCRIBERS_PER_CONTRACT {
            let client_id = ClientId::next();
            let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
            executor
                .register_contract_notifier(instance_id, client_id, tx, None, Some(user))
                .expect("hosted registration within 4096 contract cap and 256 per-user cap must succeed");
            receivers.push(rx);
        }
    }

    // 4097th subscriber (even from a brand-new user) must be rejected at the
    // hosted contract cap, carrying the real ContractKey.
    let overflow_user = test_user_id("hosted-scale-overflow-user");
    let (tx, _rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    let err = executor
        .register_contract_notifier(instance_id, ClientId::next(), tx, None, Some(overflow_user))
        .expect_err("registration beyond MAX_HOSTED_SUBSCRIBERS_PER_CONTRACT must fail");
    let msg = err.to_string();
    assert!(
        msg.contains(&format!(
            "subscriber limit ({MAX_HOSTED_SUBSCRIBERS_PER_CONTRACT})"
        )),
        "expected hosted contract cap message, got: {msg}"
    );
    #[allow(clippy::wildcard_enum_match_arm)]
    match *err {
        RequestError::ContractError(StdContractError::Subscribe { key: err_key, .. }) => {
            assert_eq!(
                err_key, key,
                "hosted contract cap error must carry the real ContractKey"
            );
            assert_ne!(err_key.code_hash(), &CodeHash::new([0u8; 32]));
        }
        ref other => panic!("expected Subscribe error, got: {other:?}"),
    }
}

/// A single hosted user is capped at `MAX_SUBSCRIBERS_PER_CONTRACT` (256)
/// subscriptions on one contract so one user's tabs cannot exhaust the 4096
/// shared cap or starve another user. Removing one frees a slot.
#[tokio::test(flavor = "current_thread")]
#[serial_test::serial(subscriber_logs)]
async fn test_hosted_per_user_cap_enforced_without_starving_other_users() {
    use freenet_stdlib::client_api::{ContractError as StdContractError, RequestError};

    let mut executor = create_executor().await;
    let key = store_contract(&mut executor, b"hosted_per_user_cap").await;
    let instance_id = *key.id();

    let greedy = test_user_id("hosted-greedy-user");
    let other = test_user_id("hosted-other-user");

    let mut greedy_clients = Vec::with_capacity(MAX_SUBSCRIBERS_PER_CONTRACT);
    let mut receivers = Vec::new();
    for _ in 0..MAX_SUBSCRIBERS_PER_CONTRACT {
        let client_id = ClientId::next();
        let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        executor
            .register_contract_notifier(instance_id, client_id, tx, None, Some(greedy))
            .expect("within per-user cap must succeed");
        greedy_clients.push(client_id);
        receivers.push(rx);
    }

    // 257th for the same user fails with per-user cap and real ContractKey.
    let (tx, _rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    let err = executor
        .register_contract_notifier(instance_id, ClientId::next(), tx, None, Some(greedy))
        .expect_err("257th subscription for the same hosted user must fail");
    let msg = err.to_string();
    assert!(
        msg.contains(&format!(
            "per-user subscriber limit ({MAX_SUBSCRIBERS_PER_CONTRACT})"
        )),
        "expected per-user subscriber limit message, got: {msg}"
    );
    #[allow(clippy::wildcard_enum_match_arm)]
    match *err {
        RequestError::ContractError(StdContractError::Subscribe { key: err_key, .. }) => {
            assert_eq!(
                err_key, key,
                "per-user cap error must carry the real ContractKey"
            );
            assert_ne!(err_key.code_hash(), &CodeHash::new([0u8; 32]));
        }
        ref other => panic!("expected Subscribe error, got: {other:?}"),
    }

    // Another user is NOT starved by greedy hitting 256.
    let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    executor
        .register_contract_notifier(instance_id, ClientId::next(), tx, None, Some(other))
        .expect("a second hosted user must still be able to subscribe");
    receivers.push(rx);

    // Unsubscribing one of greedy's clients frees a slot for greedy.
    assert!(executor.remove_client_subscription(instance_id, greedy_clients[0]));
    let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    executor
        .register_contract_notifier(instance_id, ClientId::next(), tx, None, Some(greedy))
        .expect("removing a subscription must free a per-user slot");
    receivers.push(rx);

    // And the next one for greedy is rejected again.
    let (tx, _rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    assert!(
        executor
            .register_contract_notifier(instance_id, ClientId::next(), tx, None, Some(greedy))
            .is_err(),
        "greedy must be capped again after refilling the freed slot"
    );
}

/// Non-hosted / tokenless (`user: None`) registrations remain bounded by
/// `MAX_SUBSCRIBERS_PER_CONTRACT` (256), even when existing subscribers on the
/// contract are hosted users.
#[tokio::test(flavor = "current_thread")]
#[serial_test::serial(subscriber_logs)]
async fn test_non_hosted_cap_stays_256_even_with_hosted_subscribers() {
    let mut executor = create_executor().await;
    let key = store_contract(&mut executor, b"hosted_vs_local_cap").await;
    let instance_id = *key.id();

    let user_a = test_user_id("hosted-local-mix-a");
    let user_b = test_user_id("hosted-local-mix-b");
    let mut receivers = Vec::new();
    for _ in 0..MAX_SUBSCRIBERS_PER_CONTRACT {
        let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        executor
            .register_contract_notifier(instance_id, ClientId::next(), tx, None, Some(user_a))
            .expect("hosted registration within limit");
        receivers.push(rx);
    }

    // Tokenless (`None`) caller sees the 256 cap and is rejected.
    let (tx, _rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    let err = executor
        .register_contract_notifier(instance_id, ClientId::next(), tx, None, None)
        .expect_err("tokenless registration must still be rejected at 256");
    assert!(
        err.to_string().contains(&format!(
            "subscriber limit ({MAX_SUBSCRIBERS_PER_CONTRACT})"
        )),
        "expected non-hosted 256 cap message, got: {err}"
    );

    // Meanwhile a second hosted user succeeds.
    let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    executor
        .register_contract_notifier(instance_id, ClientId::next(), tx, None, Some(user_b))
        .expect("hosted registration with a second user must succeed past 256");
    receivers.push(rx);
}

/// Re-registering an already-subscribed client at the per-user cap succeeds
/// and preserves the entry's original `user` (so re-registration cannot
/// transfer ownership to evade the per-user cap).
#[tokio::test(flavor = "current_thread")]
#[serial_test::serial(subscriber_logs)]
async fn test_hosted_reregistration_succeeds_at_cap_and_preserves_user() {
    let mut executor = create_executor().await;
    let key = store_contract(&mut executor, b"hosted_rereg_cap").await;
    let instance_id = *key.id();

    let user_a = test_user_id("hosted-rereg-a");
    let user_b = test_user_id("hosted-rereg-b");
    let mut first_client = None;
    let mut receivers = Vec::new();
    for _ in 0..MAX_SUBSCRIBERS_PER_CONTRACT {
        let client_id = ClientId::next();
        if first_client.is_none() {
            first_client = Some(client_id);
        }
        let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        executor
            .register_contract_notifier(instance_id, client_id, tx, None, Some(user_a))
            .expect("within per-user cap");
        receivers.push(rx);
    }

    // Refreshing an existing client's channel succeeds even at the cap.
    let (tx_new, rx_new) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    executor
        .register_contract_notifier(
            instance_id,
            first_client.unwrap(),
            tx_new,
            None,
            Some(user_b),
        )
        .expect("channel refresh for existing client must succeed at cap");
    receivers.push(rx_new);

    // Ownership was preserved as `user_a`, so `user_a` is still at 256.
    let (tx_extra, _rx_extra) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
    assert!(
        executor
            .register_contract_notifier(instance_id, ClientId::next(), tx_extra, None, Some(user_a))
            .is_err(),
        "re-registering an existing client must not transfer its user slot away from user_a"
    );
}

/// Fan-out warning threshold stays 50 for local subscribers, rises to 1024
/// when hosted subscribers are present, and applies to both standalone and
/// shared-storage fan-out arms.
#[cfg(feature = "trace")]
#[tokio::test(flavor = "current_thread")]
#[serial_test::serial(subscriber_logs)]
async fn test_hosted_fanout_warning_threshold_standalone_and_shared() {
    use crate::contract::executor::{
        FANOUT_WARNING_THRESHOLD, HIGH_FANOUT_LOG, HOSTED_FANOUT_WARNING_THRESHOLD,
    };

    // --- 1. Standalone arm: 100 hosted subscribers must NOT warn (>50, <=1024) ---
    {
        let mut executor = create_executor().await;
        let contract = test_contract(b"hosted_fanout_100_local_arm");
        let key = contract.key();
        let instance_id = *key.id();
        let user = test_user_id("fanout-standalone-100");
        let mut receivers = Vec::new();
        for _ in 0..100 {
            let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
            executor
                .register_contract_notifier(instance_id, ClientId::next(), tx, None, Some(user))
                .expect("register hosted subscriber");
            receivers.push(rx);
        }

        HIGH_FANOUT_LOG.reset();
        let (messages, guard) = install_log_capture();
        executor
            .upsert_contract_state(
                key,
                either::Either::Left(WrappedState::new(vec![1, 2, 3])),
                RelatedContracts::default(),
                Some(contract),
            )
            .await
            .expect("upsert");
        drop(guard);
        let logs = messages.lock().unwrap();
        assert!(
            !logs
                .iter()
                .any(|l| l.starts_with("WARN") && l.contains("High subscriber count")),
            "100 hosted subscribers (<= {HOSTED_FANOUT_WARNING_THRESHOLD}) must not trigger fan-out WARN; got: {logs:?}"
        );
    }

    // --- 2. Standalone arm: 1025 hosted subscribers MUST warn (>1024) ---
    {
        let mut executor = create_executor().await;
        let contract = test_contract(b"hosted_fanout_1025_local_arm");
        let key = contract.key();
        let instance_id = *key.id();
        let mut receivers = Vec::new();
        let count = HOSTED_FANOUT_WARNING_THRESHOLD + 1;
        for i in 0..count {
            let user = test_user_id(&format!(
                "fanout-standalone-u{}",
                i / MAX_SUBSCRIBERS_PER_CONTRACT
            ));
            let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
            executor
                .register_contract_notifier(instance_id, ClientId::next(), tx, None, Some(user))
                .expect("register hosted subscriber");
            receivers.push(rx);
        }

        HIGH_FANOUT_LOG.reset();
        let (messages, guard) = install_log_capture();
        executor
            .upsert_contract_state(
                key,
                either::Either::Left(WrappedState::new(vec![4, 5, 6])),
                RelatedContracts::default(),
                Some(contract),
            )
            .await
            .expect("upsert");
        drop(guard);
        let logs = messages.lock().unwrap();
        assert!(
            logs.iter()
                .any(|l| l.starts_with("WARN") && l.contains("High subscriber count")),
            "{count} hosted subscribers (> {HOSTED_FANOUT_WARNING_THRESHOLD}) must emit fan-out WARN; got: {logs:?}"
        );
    }

    // --- 3. Shared arm: 100 hosted subscribers must NOT warn, 1025 MUST warn, 51 local MUST warn ---
    {
        let mut executor = create_executor().await;
        let shared_notifications = std::sync::Arc::new(dashmap::DashMap::new());
        let shared_summaries = std::sync::Arc::new(dashmap::DashMap::new());
        executor.set_shared_notifications(
            shared_notifications.clone(),
            shared_summaries.clone(),
            std::sync::Arc::new(dashmap::DashMap::new()),
        );

        let contract = test_contract(b"hosted_fanout_shared_arm");
        let key = contract.key();
        let instance_id = *key.id();
        let user = test_user_id("fanout-shared-100");
        let mut receivers = Vec::new();
        let mut subs = Vec::new();
        for _ in 0..100 {
            let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
            subs.push(SubscriberEntry::new(ClientId::next(), tx, Some(user)));
            receivers.push(rx);
        }
        subs.sort_by_key(|e| e.client_id);
        shared_notifications.insert(instance_id, subs);

        HIGH_FANOUT_LOG.reset();
        let (messages, guard) = install_log_capture();
        executor
            .upsert_contract_state(
                key,
                either::Either::Left(WrappedState::new(vec![7, 8, 9])),
                RelatedContracts::default(),
                Some(contract),
            )
            .await
            .expect("upsert shared 100");
        drop(guard);
        {
            let logs = messages.lock().unwrap();
            assert!(
                !logs
                    .iter()
                    .any(|l| l.starts_with("WARN") && l.contains("High subscriber count")),
                "shared arm: 100 hosted subscribers must not warn; got: {logs:?}"
            );
        }

        // Now push above HOSTED_FANOUT_WARNING_THRESHOLD (1025)
        let extra = HOSTED_FANOUT_WARNING_THRESHOLD + 1 - 100;
        {
            let mut entry = shared_notifications.get_mut(&instance_id).unwrap();
            for i in 0..extra {
                let u = test_user_id(&format!("fanout-shared-extra-{}", i / 200));
                let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
                entry.push(SubscriberEntry::new(ClientId::next(), tx, Some(u)));
                receivers.push(rx);
            }
            entry.sort_by_key(|e| e.client_id);
        }
        HIGH_FANOUT_LOG.reset();
        let (messages, guard) = install_log_capture();
        executor
            .upsert_contract_state(
                key,
                either::Either::Left(WrappedState::new(vec![9, 9, 9])),
                RelatedContracts::default(),
                None,
            )
            .await
            .expect("upsert shared 1025");
        drop(guard);
        {
            let logs = messages.lock().unwrap();
            assert!(
                logs.iter()
                    .any(|l| l.starts_with("WARN") && l.contains("High subscriber count")),
                "shared arm: 1025 hosted subscribers must warn; got: {logs:?}"
            );
        }

        // Local subscribers still warn above FANOUT_WARNING_THRESHOLD (51)
        let mut local_subs = Vec::new();
        let mut local_rxs = Vec::new();
        for _ in 0..=FANOUT_WARNING_THRESHOLD {
            let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
            local_subs.push(SubscriberEntry::new(ClientId::next(), tx, None));
            local_rxs.push(rx);
        }
        local_subs.sort_by_key(|e| e.client_id);
        shared_notifications.insert(instance_id, local_subs);
        HIGH_FANOUT_LOG.reset();
        let (messages, guard) = install_log_capture();
        executor
            .upsert_contract_state(
                key,
                either::Either::Left(WrappedState::new(vec![10, 10, 10])),
                RelatedContracts::default(),
                None,
            )
            .await
            .expect("upsert shared 51 local");
        drop(guard);
        let logs = messages.lock().unwrap();
        assert!(
            logs.iter()
                .any(|l| l.starts_with("WARN") && l.contains("High subscriber count")),
            "shared arm: 51 local subscribers must still warn; got: {logs:?}"
        );
    }
}

/// Pure unit test for `fanout_warning_threshold`: empty and all-local slices
/// use `FANOUT_WARNING_THRESHOLD` (50); any hosted subscriber (in any position)
/// raises it to `HOSTED_FANOUT_WARNING_THRESHOLD` (1024).
#[test]
fn test_fanout_warning_threshold_pure() {
    use crate::contract::executor::runtime::fanout_warning_threshold;
    use crate::contract::executor::{FANOUT_WARNING_THRESHOLD, HOSTED_FANOUT_WARNING_THRESHOLD};

    let make_entry = |user: Option<crate::wasm_runtime::UserId>| {
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        SubscriberEntry::new(ClientId::next(), tx, user)
    };
    let hosted_user = test_user_id("pure-threshold-user");

    assert_eq!(fanout_warning_threshold(&[]), FANOUT_WARNING_THRESHOLD);

    let local_only: Vec<_> = (0..51).map(|_| make_entry(None)).collect();
    assert_eq!(
        fanout_warning_threshold(&local_only),
        FANOUT_WARNING_THRESHOLD
    );

    let hosted_only = vec![make_entry(Some(hosted_user))];
    assert_eq!(
        fanout_warning_threshold(&hosted_only),
        HOSTED_FANOUT_WARNING_THRESHOLD
    );

    let mut local_then_hosted: Vec<_> = (0..50).map(|_| make_entry(None)).collect();
    local_then_hosted.push(make_entry(Some(hosted_user)));
    assert_eq!(
        fanout_warning_threshold(&local_then_hosted),
        HOSTED_FANOUT_WARNING_THRESHOLD
    );

    let mut hosted_then_local = vec![make_entry(Some(hosted_user))];
    hosted_then_local.extend((0..50).map(|_| make_entry(None)));
    assert_eq!(
        fanout_warning_threshold(&hosted_then_local),
        HOSTED_FANOUT_WARNING_THRESHOLD
    );
}

/// Verify exact fan-out warning boundaries (50 vs 51 local, 1024 vs 1025 hosted),
/// mixed local+hosted lists (no warning at 51 when a hosted subscriber is present),
/// and reverse-order transition when the last hosted subscriber unsubscribes
/// (51 remaining local subscribers resume warning).
#[cfg(feature = "trace")]
#[tokio::test(flavor = "current_thread")]
#[serial_test::serial(subscriber_logs)]
async fn test_fanout_warning_boundaries_mixed_and_hosted_removal() {
    use crate::contract::executor::{
        FANOUT_WARNING_THRESHOLD, HIGH_FANOUT_LOG, HOSTED_FANOUT_WARNING_THRESHOLD,
    };

    let has_fanout_warn = |logs: &[String]| {
        logs.iter()
            .any(|l| l.starts_with("WARN") && l.contains("High subscriber count"))
    };

    // 1. Exact local boundary: 50 does NOT warn, 51 DOES warn.
    {
        let mut executor = create_executor().await;
        let contract = test_contract(b"fanout_boundary_local");
        let key = contract.key();
        let instance_id = *key.id();
        let mut receivers = Vec::new();
        for _ in 0..FANOUT_WARNING_THRESHOLD {
            let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
            executor
                .register_contract_notifier(instance_id, ClientId::next(), tx, None, None)
                .expect("register local subscriber");
            receivers.push(rx);
        }

        HIGH_FANOUT_LOG.reset();
        let (messages, guard) = install_log_capture();
        executor
            .upsert_contract_state(
                key,
                either::Either::Left(WrappedState::new(vec![1, 1])),
                RelatedContracts::default(),
                Some(contract),
            )
            .await
            .expect("upsert 50 local");
        drop(guard);
        assert!(
            !has_fanout_warn(&messages.lock().unwrap()),
            "exactly {FANOUT_WARNING_THRESHOLD} local subscribers must not warn"
        );

        let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        executor
            .register_contract_notifier(instance_id, ClientId::next(), tx, None, None)
            .expect("register 51st local subscriber");
        receivers.push(rx);

        HIGH_FANOUT_LOG.reset();
        let (messages, guard) = install_log_capture();
        executor
            .upsert_contract_state(
                key,
                either::Either::Left(WrappedState::new(vec![1, 2])),
                RelatedContracts::default(),
                None,
            )
            .await
            .expect("upsert 51 local");
        drop(guard);
        assert!(
            has_fanout_warn(&messages.lock().unwrap()),
            "51 local subscribers must warn"
        );
    }

    // 2. Exact hosted boundary: 1024 does NOT warn, 1025 DOES warn.
    {
        let mut executor = create_executor().await;
        let contract = test_contract(b"fanout_boundary_hosted");
        let key = contract.key();
        let instance_id = *key.id();
        let mut receivers = Vec::new();
        for i in 0..HOSTED_FANOUT_WARNING_THRESHOLD {
            let u = test_user_id(&format!(
                "boundary-hosted-{}",
                i / MAX_SUBSCRIBERS_PER_CONTRACT
            ));
            let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
            executor
                .register_contract_notifier(instance_id, ClientId::next(), tx, None, Some(u))
                .expect("register hosted subscriber");
            receivers.push(rx);
        }

        HIGH_FANOUT_LOG.reset();
        let (messages, guard) = install_log_capture();
        executor
            .upsert_contract_state(
                key,
                either::Either::Left(WrappedState::new(vec![2, 1])),
                RelatedContracts::default(),
                Some(contract),
            )
            .await
            .expect("upsert 1024 hosted");
        drop(guard);
        assert!(
            !has_fanout_warn(&messages.lock().unwrap()),
            "exactly {HOSTED_FANOUT_WARNING_THRESHOLD} hosted subscribers must not warn"
        );

        let extra_user = test_user_id("boundary-hosted-extra");
        let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        executor
            .register_contract_notifier(instance_id, ClientId::next(), tx, None, Some(extra_user))
            .expect("register 1025th hosted subscriber");
        receivers.push(rx);

        HIGH_FANOUT_LOG.reset();
        let (messages, guard) = install_log_capture();
        executor
            .upsert_contract_state(
                key,
                either::Either::Left(WrappedState::new(vec![2, 2])),
                RelatedContracts::default(),
                None,
            )
            .await
            .expect("upsert 1025 hosted");
        drop(guard);
        assert!(
            has_fanout_warn(&messages.lock().unwrap()),
            "1025 hosted subscribers must warn"
        );
    }

    // 3. Mixed local + hosted (51 local + 1 hosted) does NOT warn; after
    //    removing the sole hosted subscriber, the 51 local subscribers DO warn.
    {
        let mut executor = create_executor().await;
        let contract = test_contract(b"fanout_mixed_and_removal");
        let key = contract.key();
        let instance_id = *key.id();
        let mut receivers = Vec::new();
        for _ in 0..=FANOUT_WARNING_THRESHOLD {
            let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
            executor
                .register_contract_notifier(instance_id, ClientId::next(), tx, None, None)
                .expect("register local subscriber");
            receivers.push(rx);
        }
        let hosted_client = ClientId::next();
        let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        executor
            .register_contract_notifier(
                instance_id,
                hosted_client,
                tx,
                None,
                Some(test_user_id("mixed-single-hosted")),
            )
            .expect("register hosted subscriber");
        receivers.push(rx);

        HIGH_FANOUT_LOG.reset();
        let (messages, guard) = install_log_capture();
        executor
            .upsert_contract_state(
                key,
                either::Either::Left(WrappedState::new(vec![3, 1])),
                RelatedContracts::default(),
                Some(contract),
            )
            .await
            .expect("upsert mixed 51 local + 1 hosted");
        drop(guard);
        assert!(
            !has_fanout_warn(&messages.lock().unwrap()),
            "51 local + 1 hosted must use hosted threshold and not warn"
        );

        assert!(executor.remove_client_subscription(instance_id, hosted_client));

        HIGH_FANOUT_LOG.reset();
        let (messages, guard) = install_log_capture();
        executor
            .upsert_contract_state(
                key,
                either::Either::Left(WrappedState::new(vec![3, 2])),
                RelatedContracts::default(),
                None,
            )
            .await
            .expect("upsert 51 local after hosted removal");
        drop(guard);
        assert!(
            has_fanout_warn(&messages.lock().unwrap()),
            "51 remaining local subscribers must warn once the hosted subscriber leaves"
        );
    }
}

/// Repeated cap refusals and repeated high-fanout updates must each emit at
/// most one WARN line per limiter window instead of flooding logs.
#[cfg(feature = "trace")]
#[tokio::test(flavor = "current_thread")]
#[serial_test::serial(subscriber_logs)]
async fn test_subscriber_cap_and_fanout_logs_are_rate_limited() {
    use crate::contract::executor::{
        CLIENT_CAP_LOG, CONTRACT_CAP_LOG, FANOUT_WARNING_THRESHOLD, HIGH_FANOUT_LOG,
        USER_CONTRACT_CAP_LOG,
    };

    let mut executor = create_executor().await;
    let contract = test_contract(b"rate_limit_subscriber_logs");
    let key = contract.key();
    let instance_id = *key.id();
    executor
        .upsert_contract_state(
            key,
            either::Either::Left(WrappedState::new(vec![1])),
            RelatedContracts::default(),
            Some(contract),
        )
        .await
        .expect("store contract");

    let user_a = test_user_id("rate-limit-user-a");
    let mut receivers = Vec::new();
    for _ in 0..MAX_SUBSCRIBERS_PER_CONTRACT {
        let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        executor
            .register_contract_notifier(instance_id, ClientId::next(), tx, None, Some(user_a))
            .expect("fill user_a");
        receivers.push(rx);
    }

    // 1. CONTRACT_CAP_LOG: 10 tokenless refusals emit exactly 1 WARN.
    CONTRACT_CAP_LOG.reset();
    let (messages, guard) = install_log_capture();
    for _ in 0..10 {
        let (tx, _rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        assert!(
            executor
                .register_contract_notifier(instance_id, ClientId::next(), tx, None, None)
                .is_err()
        );
    }
    drop(guard);
    assert_eq!(
        messages
            .lock()
            .unwrap()
            .iter()
            .filter(|l| l.starts_with("WARN") && l.contains("Subscriber limit reached for contract"))
            .count(),
        1,
        "10 contract-cap refusals must emit exactly 1 WARN"
    );

    // 2. USER_CONTRACT_CAP_LOG: 10 per-user refusals emit exactly 1 WARN.
    USER_CONTRACT_CAP_LOG.reset();
    let (messages, guard) = install_log_capture();
    for _ in 0..10 {
        let (tx, _rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        assert!(
            executor
                .register_contract_notifier(instance_id, ClientId::next(), tx, None, Some(user_a))
                .is_err()
        );
    }
    drop(guard);
    assert_eq!(
        messages
            .lock()
            .unwrap()
            .iter()
            .filter(|l| {
                l.starts_with("WARN")
                    && l.contains("Per-user subscriber limit reached for contract")
            })
            .count(),
        1,
        "10 per-user-cap refusals must emit exactly 1 WARN"
    );

    // 3. CLIENT_CAP_LOG: 10 per-client refusals emit exactly 1 WARN.
    let busy_client = ClientId::next();
    for i in 0..MAX_SUBSCRIPTIONS_PER_CLIENT {
        let c = ContractInstanceId::new({
            let mut b = [0u8; 32];
            b[..8].copy_from_slice(&(i as u64).to_le_bytes());
            b[31] = 0xEE;
            b
        });
        let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        executor
            .register_contract_notifier(c, busy_client, tx, None, None)
            .expect("fill client cap");
        receivers.push(rx);
    }
    CLIENT_CAP_LOG.reset();
    let (messages, guard) = install_log_capture();
    for i in 0..10u64 {
        let c = ContractInstanceId::new({
            let mut b = [0u8; 32];
            b[..8].copy_from_slice(&i.to_le_bytes());
            b[31] = 0xEF;
            b
        });
        let (tx, _rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        assert!(
            executor
                .register_contract_notifier(c, busy_client, tx, None, None)
                .is_err()
        );
    }
    drop(guard);
    assert_eq!(
        messages
            .lock()
            .unwrap()
            .iter()
            .filter(|l| l.starts_with("WARN") && l.contains("Per-client subscription limit reached"))
            .count(),
        1,
        "10 per-client-cap refusals must emit exactly 1 WARN"
    );

    // 4. HIGH_FANOUT_LOG: 5 repeated high-fanout updates emit exactly 1 WARN.
    let mut local_exec = create_executor().await;
    let fanout_contract = test_contract(b"rate_limit_high_fanout");
    let fanout_key = fanout_contract.key();
    let fanout_id = *fanout_key.id();
    let mut local_rxs = Vec::new();
    for _ in 0..=FANOUT_WARNING_THRESHOLD {
        let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        local_exec
            .register_contract_notifier(fanout_id, ClientId::next(), tx, None, None)
            .expect("register local");
        local_rxs.push(rx);
    }
    HIGH_FANOUT_LOG.reset();
    let (messages, guard) = install_log_capture();
    for i in 0..5u8 {
        local_exec
            .upsert_contract_state(
                fanout_key,
                either::Either::Left(WrappedState::new(vec![10, i])),
                RelatedContracts::default(),
                if i == 0 {
                    Some(fanout_contract.clone())
                } else {
                    None
                },
            )
            .await
            .expect("upsert high fanout");
    }
    drop(guard);
    assert_eq!(
        messages
            .lock()
            .unwrap()
            .iter()
            .filter(|l| l.starts_with("WARN") && l.contains("High subscriber count"))
            .count(),
        1,
        "5 high-fanout updates must emit exactly 1 WARN"
    );
}

/// On both standalone and shared-storage fan-out arms, at most
/// `MAX_DELTA_COMPUTATIONS_PER_FANOUT` (32) subscribers with cached summaries
/// receive computed deltas; remaining subscribers fall back to a single
/// `Arc`-shared full-state `HostNotification::Shared`.
#[tokio::test(flavor = "current_thread")]
async fn test_delta_computation_cap_falls_back_to_shared_full_state_local_and_shared() {
    use crate::client_events::HostNotification;
    use crate::contract::executor::MAX_DELTA_COMPUTATIONS_PER_FANOUT;
    use std::sync::Arc;

    let total = MAX_DELTA_COMPUTATIONS_PER_FANOUT + 5;
    let payload = vec![0x42u8; 32];

    let check_notifications = |receivers: &mut [tokio::sync::mpsc::Receiver<
        HostNotification,
    >],
                               arm: &str| {
        let mut delta_count = 0usize;
        let mut shared_full_arcs = Vec::new();
        for (idx, rx) in receivers.iter_mut().enumerate() {
            let notif = rx
                .try_recv()
                .unwrap_or_else(|e| panic!("{arm}: subscriber {idx} missed update: {e}"));
            match &notif {
                HostNotification::Unique(res) => match res.as_ref() {
                    Ok(freenet_stdlib::client_api::HostResponse::ContractResponse(
                        ContractResponse::UpdateNotification {
                            update: UpdateData::Delta(_),
                            ..
                        },
                    )) => delta_count += 1,
                    other => panic!("{arm}: expected Unique Delta for idx {idx}, got {other:?}"),
                },
                HostNotification::Shared(arc) => match arc.result() {
                    Ok(freenet_stdlib::client_api::HostResponse::ContractResponse(
                        ContractResponse::UpdateNotification {
                            update: UpdateData::State(s),
                            ..
                        },
                    )) => {
                        assert_eq!(s.as_ref(), payload.as_slice());
                        shared_full_arcs.push(Arc::clone(arc));
                    }
                    other => panic!("{arm}: expected Shared State for idx {idx}, got {other:?}"),
                },
            }
        }
        assert_eq!(
            delta_count, MAX_DELTA_COMPUTATIONS_PER_FANOUT,
            "{arm}: exactly MAX_DELTA_COMPUTATIONS_PER_FANOUT subscribers must get deltas"
        );
        assert_eq!(
            shared_full_arcs.len(),
            total - MAX_DELTA_COMPUTATIONS_PER_FANOUT,
            "{arm}: remaining subscribers must fall back to shared full state"
        );
        for arc in &shared_full_arcs[1..] {
            assert!(
                Arc::ptr_eq(&shared_full_arcs[0], arc),
                "{arm}: all full-state fallback subscribers must share one Arc<SharedNotification>"
            );
        }
    };

    // 1. Standalone (local) arm
    {
        let mut executor = create_executor().await;
        let contract = test_contract(b"delta_cap_local_arm");
        let key = contract.key();
        let instance_id = *key.id();
        let mut receivers = Vec::with_capacity(total);
        for _ in 0..total {
            let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
            executor
                .register_contract_notifier(
                    instance_id,
                    ClientId::next(),
                    tx,
                    Some(StateSummary::from(vec![1u8, 2, 3])),
                    None,
                )
                .expect("register summary subscriber (local)");
            receivers.push(rx);
        }
        executor
            .upsert_contract_state(
                key,
                either::Either::Left(WrappedState::new(payload.clone())),
                RelatedContracts::default(),
                Some(contract),
            )
            .await
            .expect("upsert local delta cap");
        check_notifications(&mut receivers, "local");
    }

    // 2. Shared-storage (DashMap) arm
    {
        let mut executor = create_executor().await;
        let shared_notifications = Arc::new(dashmap::DashMap::new());
        let shared_summaries = Arc::new(dashmap::DashMap::new());
        executor.set_shared_notifications(
            shared_notifications.clone(),
            shared_summaries.clone(),
            Arc::new(dashmap::DashMap::new()),
        );

        let contract = test_contract(b"delta_cap_shared_arm");
        let key = contract.key();
        let instance_id = *key.id();
        let mut receivers = Vec::with_capacity(total);
        let mut subs = Vec::with_capacity(total);
        let mut summaries = std::collections::HashMap::with_capacity(total);
        for _ in 0..total {
            let cli = ClientId::next();
            let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
            subs.push(SubscriberEntry::new(cli, tx, None));
            summaries.insert(cli, Some(StateSummary::from(vec![1u8, 2, 3]).into_owned()));
            receivers.push(rx);
        }
        subs.sort_by_key(|e| e.client_id);
        shared_notifications.insert(instance_id, subs);
        shared_summaries.insert(instance_id, summaries);

        executor
            .upsert_contract_state(
                key,
                either::Either::Left(WrappedState::new(payload.clone())),
                RelatedContracts::default(),
                Some(contract),
            )
            .await
            .expect("upsert shared delta cap");
        check_notifications(&mut receivers, "shared");
    }
}

/// Full-state fan-out across multiple subscribers (no cached summaries) must
/// share a single `Arc<SharedNotification>` allocation on both standalone and
/// shared-storage arms.
#[tokio::test(flavor = "current_thread")]
async fn test_full_state_fanout_shares_single_arc_allocation_local_and_shared() {
    use crate::client_events::HostNotification;
    use std::sync::Arc;

    let count = 10usize;
    let payload = vec![0x99u8; 64];

    let assert_all_same_arc =
        |receivers: &mut [tokio::sync::mpsc::Receiver<HostNotification>], arm: &str| {
            let mut arcs = Vec::with_capacity(receivers.len());
            for (idx, rx) in receivers.iter_mut().enumerate() {
                let notif = rx
                    .try_recv()
                    .unwrap_or_else(|e| panic!("{arm}: subscriber {idx} missed update: {e}"));
                match notif {
                    HostNotification::Shared(arc) => arcs.push(arc),
                    HostNotification::Unique(_) => {
                        panic!("{arm}: full-state fan-out subscriber {idx} should get Shared")
                    }
                }
            }
            assert_eq!(arcs.len(), count);
            for arc in &arcs[1..] {
                assert!(
                    Arc::ptr_eq(&arcs[0], arc),
                    "{arm}: every full-state subscriber must share one Arc<SharedNotification>"
                );
            }
        };

    // 1. Standalone (local) arm
    {
        let mut executor = create_executor().await;
        let contract = test_contract(b"shared_arc_local_arm");
        let key = contract.key();
        let instance_id = *key.id();
        let mut receivers = Vec::with_capacity(count);
        for _ in 0..count {
            let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
            executor
                .register_contract_notifier(instance_id, ClientId::next(), tx, None, None)
                .expect("register local");
            receivers.push(rx);
        }
        executor
            .upsert_contract_state(
                key,
                either::Either::Left(WrappedState::new(payload.clone())),
                RelatedContracts::default(),
                Some(contract),
            )
            .await
            .expect("upsert local");
        assert_all_same_arc(&mut receivers, "local");
    }

    // 2. Shared-storage (DashMap) arm
    {
        let mut executor = create_executor().await;
        let shared_notifications = Arc::new(dashmap::DashMap::new());
        let shared_summaries = Arc::new(dashmap::DashMap::new());
        executor.set_shared_notifications(
            shared_notifications.clone(),
            shared_summaries,
            Arc::new(dashmap::DashMap::new()),
        );
        let contract = test_contract(b"shared_arc_shared_arm");
        let key = contract.key();
        let instance_id = *key.id();
        let mut receivers = Vec::with_capacity(count);
        let mut subs = Vec::with_capacity(count);
        for _ in 0..count {
            let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
            subs.push(SubscriberEntry::new(ClientId::next(), tx, None));
            receivers.push(rx);
        }
        subs.sort_by_key(|e| e.client_id);
        shared_notifications.insert(instance_id, subs);
        executor
            .upsert_contract_state(
                key,
                either::Either::Left(WrappedState::new(payload)),
                RelatedContracts::default(),
                Some(contract),
            )
            .await
            .expect("upsert shared");
        assert_all_same_arc(&mut receivers, "shared");
    }
}

/// Multi-subscriber channel-full handling on BOTH the standalone (local) and
/// shared-storage (DashMap) arms:
/// - 3 full-channel subscribers + 1 closed subscriber + 1 healthy subscriber
///   emit a single combined WARN with `dropped_count=3`,
/// - a second immediate update while those channels remain full is rate-limited
///   by `CHANNEL_FULL_LOG` (0 additional WARNs),
/// - only the closed subscriber is pruned,
/// - the healthy subscriber receives its update, and
/// - after draining, all 3 full-channel subscribers receive full-state resyncs
///   on the next update (their cached summaries were cleared).
#[cfg(feature = "trace")]
#[tokio::test(flavor = "current_thread")]
#[serial_test::serial(subscriber_logs)]
async fn test_multi_subscriber_channel_full_summary_and_rate_limit_local_and_shared() {
    use crate::client_events::HostNotification;
    use crate::contract::executor::{CHANNEL_FULL_LOG, SubscriberEntry};
    use freenet_stdlib::client_api::HostResponse;
    use freenet_stdlib::prelude::StateSummary;
    use std::sync::Arc;

    async fn run_arm(shared: bool, seed: &[u8]) {
        CHANNEL_FULL_LOG.reset();
        let mut executor = create_executor().await;
        let shared_notifications = Arc::new(dashmap::DashMap::new());
        let shared_summaries = Arc::new(dashmap::DashMap::new());
        let shared_client_counts = Arc::new(dashmap::DashMap::new());
        if shared {
            executor.set_shared_notifications(
                shared_notifications.clone(),
                shared_summaries.clone(),
                shared_client_counts.clone(),
            );
        }

        let contract = test_contract(seed);
        let key = contract.key();
        let instance_id = *key.id();

        let full_clients = [ClientId::next(), ClientId::next(), ClientId::next()];
        let closed_client = ClientId::next();
        let healthy_client = ClientId::next();

        let mut full_rxs = Vec::new();
        let mut subs = Vec::new();

        // Register 3 full-channel subscribers with capacity 1 and a cached summary,
        // pre-filling each channel so `try_send` returns `Full`.
        for &cid in &full_clients {
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            tx.try_send(HostNotification::unique(Ok(
                HostResponse::ContractResponse(ContractResponse::UpdateNotification {
                    key,
                    update: UpdateData::State(WrappedState::new(vec![0xAA]).into()),
                }),
            )))
            .expect("pre-fill full channel");
            if shared {
                subs.push(SubscriberEntry::new(cid, tx, None));
                shared_summaries
                    .entry(instance_id)
                    .or_default()
                    .insert(cid, Some(StateSummary::from(vec![1u8, 2, 3])));
            } else {
                executor
                    .register_contract_notifier(
                        instance_id,
                        cid,
                        tx,
                        Some(StateSummary::from(vec![1u8, 2, 3])),
                        None,
                    )
                    .expect("register full client");
            }
            full_rxs.push(rx);
        }

        // 1 closed subscriber (drop rx immediately).
        {
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            drop(rx);
            if shared {
                subs.push(SubscriberEntry::new(closed_client, tx, None));
            } else {
                executor
                    .register_contract_notifier(instance_id, closed_client, tx, None, None)
                    .expect("register closed client");
            }
        }

        // 1 healthy subscriber.
        let (healthy_tx, mut healthy_rx) =
            tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        if shared {
            subs.push(SubscriberEntry::new(healthy_client, healthy_tx, None));
            subs.sort_by_key(|e| e.client_id);
            shared_notifications.insert(instance_id, subs);
        } else {
            executor
                .register_contract_notifier(instance_id, healthy_client, healthy_tx, None, None)
                .expect("register healthy client");
        }

        let arm = if shared { "shared" } else { "local" };

        // First update: 3 channels full -> 1 WARN with dropped_count=3;
        // closed subscriber pruned; healthy subscriber receives update.
        let (messages, guard) = install_log_capture();
        executor
            .upsert_contract_state(
                key,
                either::Either::Left(WrappedState::new(vec![0x11; 16])),
                RelatedContracts::default(),
                Some(contract.clone()),
            )
            .await
            .expect("first upsert");
        // Second immediate update while still full -> rate-limited to 0 extra WARNs.
        executor
            .upsert_contract_state(
                key,
                either::Either::Left(WrappedState::new(vec![0x22; 16])),
                RelatedContracts::default(),
                None,
            )
            .await
            .expect("second upsert");
        drop(guard);

        let warns: Vec<String> = messages
            .lock()
            .unwrap()
            .iter()
            .filter(|l| l.starts_with("WARN") && l.contains("Subscriber notification channel full"))
            .cloned()
            .collect();
        assert_eq!(
            warns.len(),
            1,
            "{arm}: expected 1 rate-limited channel-full WARN across 2 updates, got: {warns:?}"
        );
        assert!(
            warns[0].contains("dropped_count=3"),
            "{arm}: WARN must report dropped_count=3, got: {}",
            warns[0]
        );

        // Healthy client received both updates.
        assert!(
            healthy_rx.try_recv().is_ok(),
            "{arm}: healthy missed update 1"
        );
        assert!(
            healthy_rx.try_recv().is_ok(),
            "{arm}: healthy missed update 2"
        );

        // Closed client was pruned, while full and healthy clients remain.
        let remaining_ids: Vec<ClientId> = if shared {
            shared_notifications
                .get(&instance_id)
                .unwrap()
                .iter()
                .map(|e| e.client_id)
                .collect()
        } else {
            executor
                .update_notifications
                .get(&instance_id)
                .unwrap()
                .iter()
                .map(|e| e.client_id)
                .collect()
        };
        assert!(
            !remaining_ids.contains(&closed_client),
            "{arm}: closed subscriber must be pruned"
        );
        assert!(
            remaining_ids.contains(&healthy_client),
            "{arm}: healthy subscriber must remain"
        );
        for &cid in &full_clients {
            assert!(
                remaining_ids.contains(&cid),
                "{arm}: full-channel subscriber must remain registered"
            );
        }

        // Summaries for all 3 full-channel subscribers were invalidated to None.
        for &cid in &full_clients {
            let sum = if shared {
                shared_summaries
                    .get(&instance_id)
                    .and_then(|m| m.get(&cid).cloned())
            } else {
                executor
                    .subscriber_summaries
                    .get(&instance_id)
                    .and_then(|m| m.get(&cid).cloned())
            };
            assert_eq!(
                sum,
                Some(None),
                "{arm}: full-channel subscriber summary must be cleared to None for full resync"
            );
        }

        // Drain the pre-filled message from all 3 full channels and push a 3rd update:
        // every previously-full subscriber must now receive full state.
        for rx in &mut full_rxs {
            assert!(rx.try_recv().is_ok());
        }
        executor
            .upsert_contract_state(
                key,
                either::Either::Left(WrappedState::new(vec![0x33; 16])),
                RelatedContracts::default(),
                None,
            )
            .await
            .expect("third upsert");
        for (idx, rx) in full_rxs.iter_mut().enumerate() {
            let msg = rx
                .try_recv()
                .unwrap_or_else(|e| panic!("{arm}: full client {idx} missed resync update: {e}"));
            assert!(
                matches!(
                    msg.as_result(),
                    Ok(HostResponse::ContractResponse(
                        ContractResponse::UpdateNotification {
                            update: UpdateData::State(s),
                            ..
                        }
                    )) if s.as_ref() == [0x33; 16]
                ),
                "{arm}: full client {idx} must receive full-state resync, got {:?}",
                msg.as_result()
            );
        }
    }

    run_arm(false, b"multi_full_local").await;
    run_arm(true, b"multi_full_shared").await;
}

/// Full-scale fan-out at `MAX_HOSTED_SUBSCRIBERS_PER_CONTRACT` (4096):
/// registers 4096 hosted subscribers across 16 distinct users, delivers a contract
/// update, and verifies every subscriber receives the notification and shares the
/// exact same `Arc<SharedNotification>` allocation.
#[tokio::test(flavor = "current_thread")]
#[serial_test::serial(subscriber_logs)]
async fn test_hosted_4096_subscribers_receive_shared_arc_update() {
    use crate::client_events::HostNotification;
    use freenet_stdlib::client_api::HostResponse;
    use std::sync::Arc;

    let mut executor = create_executor().await;
    let contract = test_contract(b"hosted_4096_fanout_delivery");
    let key = contract.key();
    let instance_id = *key.id();

    let mut receivers = Vec::with_capacity(MAX_HOSTED_SUBSCRIBERS_PER_CONTRACT);
    for i in 0..MAX_HOSTED_SUBSCRIBERS_PER_CONTRACT {
        let user = test_user_id(&format!(
            "fanout-4096-user-{}",
            i / MAX_SUBSCRIBERS_PER_CONTRACT
        ));
        let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        executor
            .register_contract_notifier(instance_id, ClientId::next(), tx, None, Some(user))
            .unwrap_or_else(|e| panic!("registration {i} must succeed: {e}"));
        receivers.push(rx);
    }

    let payload = vec![0x7Eu8; 48];
    executor
        .upsert_contract_state(
            key,
            either::Either::Left(WrappedState::new(payload.clone())),
            RelatedContracts::default(),
            Some(contract),
        )
        .await
        .expect("upsert at 4096 subscribers");

    let mut first_arc = None;
    for (idx, rx) in receivers.iter_mut().enumerate() {
        let msg = rx
            .try_recv()
            .unwrap_or_else(|e| panic!("subscriber {idx}/4096 missed update: {e}"));
        match msg {
            HostNotification::Shared(arc) => {
                if let Some(ref first) = first_arc {
                    assert!(
                        Arc::ptr_eq(first, &arc),
                        "subscriber {idx} did not share the single Arc<SharedNotification>"
                    );
                } else {
                    assert!(matches!(
                        arc.result(),
                        Ok(HostResponse::ContractResponse(
                            ContractResponse::UpdateNotification {
                                update: UpdateData::State(s),
                                ..
                            }
                        )) if s.as_ref() == payload.as_slice()
                    ));
                    first_arc = Some(arc);
                }
            }
            HostNotification::Unique(_) => {
                panic!("subscriber {idx} received Unique instead of Shared at 4096 fan-out")
            }
        }
    }
    assert!(first_arc.is_some());
}
