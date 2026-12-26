//! Behavioural coverage for the fan-out sites a MOCK runtime cannot reach.
//!
//! `perform_contract_put` and `get_updated_state` live on `impl
//! Executor<Runtime>` — the real WASM runtime — not on the generic impl the
//! `pool_tests` harness drives via `Executor<MockWasmRuntime>`. So the
//! `finalize_state_commit` call sites they own, routed through the chokepoint
//! for #5481, were covered only by the source-scrape pin in
//! `delegate_notification_tests`.
//!
//! A structural pin proves a call EXISTS. It does not prove the call is wired
//! correctly — right key, right params, right state — and the repo's own rule
//! review made the concrete case: swap the related-contract install's
//! `related_key`/`related_params` back to the enclosing `key`/`params` and every
//! call-count and write-count assertion still passes while delegates silently
//! stop being notified for that path. That is the same silent-failure shape as
//! #5481 itself, which is exactly the argument this PR makes elsewhere for
//! asserting the broadcast leg behaviourally rather than trusting the pin.
//!
//! So this module pays the cost of a real `Executor<Runtime>` — compiled WASM
//! contracts plus real stores — to assert the behaviour end to end at the
//! executor layer. It is feature-gated on `wasmtime-backend` alongside
//! `wasm_conformance_tests`, which is where the runtime-construction shape
//! comes from.
//!
//! The sites and the test that covers each:
//!
//! | site | test |
//! |---|---|
//! | `perform_contract_put`, fresh-install branch | [`local_put_notifies_subscribed_delegates`] |
//! | `perform_contract_put`, existing-contract merge branch | [`local_reput_merge_notifies_subscribed_delegates`] |
//!
//! Plus two tests about where the fan-out must NOT be, or must survive:
//!
//! - [`related_contract_install_does_not_fan_out_the_get_path_already_did`] —
//!   the related-contract install in `get_updated_state` writes back a value
//!   it just read from the local store, so a `finalize_state_commit` there
//!   announces a transition that did not happen.
//! - [`failed_ws_notification_neither_fails_the_put_nor_stops_the_other_legs`] —
//!   the behaviour change the chokepoint introduces: a failure in one leg must
//!   not fail the commit or abort the remaining legs.

use freenet_stdlib::client_api::ContractRequest;
use freenet_stdlib::prelude::*;
use std::sync::Arc;
use std::time::Duration;

use crate::client_events::ClientId;
use crate::config::ConfigArgs;
use crate::contract::executor::{ContractExecutor, DelegateNotification, Executor, OperationMode};
use crate::node::OpManager;
use crate::operations::get::GetResult;
use crate::wasm_runtime::{ContractStore, DelegateStore, Runtime, SecretsStore, StateStore};

/// The same mock-aligned fixture `wasm_conformance_tests` uses: its
/// `validate_state` always returns `Valid`, so a PUT of arbitrary bytes lands
/// and the test is about the fan-out rather than about contract semantics.
const MOCK_ALIGNED_CONTRACT: &str = "test-contract-mock-aligned";

/// Asks for a related contract from `update_state` on its first pass and
/// settles on the second. The only fixture that can enter the
/// fetch-and-install branch of `get_updated_state`.
const REQUIRES_RELATED_CONTRACT: &str = "test-contract-requires-related";

/// `get_state_delta` always fails. The only way to drive
/// `send_update_notification` (leg 2) into its error path without adding a
/// production seam.
const DELTA_TRAP_CONTRACT: &str = "test-contract-delta-trap";

/// Every test loads its contracts under DISTINCT parameters.
///
/// the subscription registry is process-global (#4824) and keyed by
/// `ContractInstanceId`. CI runs `cargo nextest` (process per test) but
/// contributors run plain `cargo test` (one process for all of them), and a
/// contract's instance id is `hash(code, params)` — so two tests loading the
/// same WASM with the same params would share one subscription entry and each
/// would see the other's delegate in its own channel. Distinct params give
/// distinct instance ids and the tests stop interacting. The fixtures ignore
/// their parameters, so this costs nothing but a second WASM instantiation.
fn params(tag: u8) -> Parameters<'static> {
    Parameters::from(vec![tag])
}

/// Registers one delegate against one contract and removes exactly that
/// registration on drop — the subscription registry is process-global (#4824),
/// so a blanket `remove` would delete a concurrent test's entry under plain
/// `cargo test`. Mirrors the guard in the sibling module.
struct SubscriptionGuard {
    instance_id: ContractInstanceId,
    delegate: DelegateKey,
}

impl SubscriptionGuard {
    fn register(instance_id: ContractInstanceId, delegate: DelegateKey) -> Self {
        crate::wasm_runtime::delegate_subscriptions::subscribe(
            instance_id,
            &delegate,
            crate::wasm_runtime::delegate_subscriptions::Durability::InMemoryOnly,
        );
        Self {
            instance_id,
            delegate,
        }
    }
}

impl Drop for SubscriptionGuard {
    fn drop(&mut self) {
        crate::wasm_runtime::delegate_subscriptions::unsubscribe(
            &self.instance_id,
            &self.delegate,
            crate::wasm_runtime::delegate_subscriptions::Durability::InMemoryOnly,
        );
    }
}

/// Clears the sub-op GET stub however the test ends.
///
/// The stub is a thread-local, so leaving it set would leak into whatever test
/// the runtime schedules next on this thread under plain `cargo test`.
struct SubOpGetStubGuard;

impl Drop for SubOpGetStubGuard {
    fn drop(&mut self) {
        crate::contract::executor::runtime::set_test_sub_op_get_override(None);
    }
}

/// Returns the `OpManager`, the event-loop notification RECEIVER, and the
/// remaining channel ends that merely need to stay alive.
///
/// The receiver is handed back separately rather than buried in the opaque
/// guard box because leg 4 of the fan-out (`broadcast_state_change`) is
/// observable only as a `NodeEvent::BroadcastStateChange` on it.
async fn build_op_manager(
    id: &str,
) -> (
    Arc<OpManager>,
    crate::node::EventLoopNotificationsReceiver,
    Box<dyn std::any::Any>,
) {
    let config_args = ConfigArgs {
        id: Some(id.to_string()),
        mode: Some(OperationMode::Local),
        ..Default::default()
    };
    let node_config =
        crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
            .await
            .expect("build NodeConfig");

    let (notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
    let (ops_ch_channel, ch_channel, wait_for_event) = crate::contract::contract_handler_channel();
    let connection_manager = crate::ring::ConnectionManager::new(&node_config);
    let (result_router_tx, result_router_rx) = tokio::sync::mpsc::channel(100);
    let task_monitor = crate::node::background_task_monitor::BackgroundTaskMonitor::new();

    let op_manager = Arc::new(
        OpManager::new(
            notification_tx,
            ops_ch_channel,
            &node_config,
            crate::tracing::DynamicRegister::new(vec![]),
            connection_manager,
            result_router_tx,
            &task_monitor,
        )
        .expect("build OpManager"),
    );
    op_manager.ring.attach_op_manager(&op_manager);

    let guards: Box<dyn std::any::Any> =
        Box::new((ch_channel, wait_for_event, result_router_rx, task_monitor));
    (op_manager, notification_rx, guards)
}

/// A real `Executor<Runtime>` in local mode over real (temp-dir) stores, plus
/// the guards that must outlive it.
struct Harness {
    executor: Executor<Runtime>,
    /// Where `broadcast_state_change` (leg 4) lands. Kept alive for every test,
    /// not only the one that reads it: dropping it would make the leg fail with
    /// a closed channel, which the executor swallows by design.
    notifications: crate::node::EventLoopNotificationsReceiver,
    _op_manager: Arc<OpManager>,
    _op_manager_guards: Box<dyn std::any::Any>,
    _temp_dir: Option<tempfile::TempDir>,
}

async fn build_harness(id: &str) -> Result<Harness, Box<dyn std::error::Error>> {
    let temp_dir = crate::util::tests::get_temp_dir();
    let mut harness = build_harness_at(id, temp_dir.path()).await?;
    harness._temp_dir = Some(temp_dir);
    Ok(harness)
}

/// Build a harness over stores rooted at `dir`, which the caller owns, so a
/// second harness can reopen the SAME redb after the first is dropped: a node
/// restart, as far as the stores can tell.
async fn build_harness_at(
    id: &str,
    dir: &std::path::Path,
) -> Result<Harness, Box<dyn std::error::Error>> {
    let (op_manager, notifications, op_manager_guards) = build_op_manager(id).await;

    let db = crate::contract::storages::Storage::new(dir).await?;
    let contract_store = ContractStore::new(dir.join("contract"), 10_000, db.clone())?;
    let delegate_store = DelegateStore::new(dir.join("delegate"), 10_000, db.clone())?;
    let secrets_store = SecretsStore::new(dir.join("secrets"), Default::default(), db.clone())?;
    let state_store = StateStore::new(db, 10_000_000)?;
    let runtime = Runtime::build(contract_store, delegate_store, secrets_store, false)?;

    let executor = Executor::new(
        state_store,
        || Ok(()),
        OperationMode::Local,
        runtime,
        Some(op_manager.clone()),
    )
    .await?;

    Ok(Harness {
        executor,
        notifications,
        _op_manager: op_manager,
        _op_manager_guards: op_manager_guards,
        _temp_dir: None,
    })
}

async fn load(name: &'static str, params: Parameters<'static>) -> ContractContainer {
    tokio::task::spawn_blocking(move || crate::test_utils::load_contract(name, params))
        .await
        .expect("join contract compile")
        .expect("compile contract")
}

/// Whether a `BroadcastStateChange` for `key` is sitting on the event-loop
/// notification channel — the only observable effect of leg 4
/// (`broadcast_state_change`) from inside the executor.
///
/// Drains what is queued rather than blocking: the emit is a synchronous
/// `try_send` completed before `contract_requests` returns, so anything owed is
/// already there and an empty channel is a real answer, not a race.
fn broadcast_emitted_for(
    notifications: &mut crate::node::EventLoopNotificationsReceiver,
    key: &ContractKey,
) -> bool {
    let mut seen = false;
    while let Ok(event) = notifications.notifications_receiver.try_recv() {
        if let either::Either::Right(crate::message::NodeEvent::BroadcastStateChange {
            key: broadcast_key,
            ..
        }) = event
        {
            if broadcast_key.id() == key.id() {
                seen = true;
            }
        }
    }
    seen
}

/// Await one delegate notification, failing with `context` rather than a bare
/// timeout so a regression names the path that stopped fanning out.
async fn expect_notification(
    rx: &mut tokio::sync::mpsc::Receiver<DelegateNotification>,
    context: &str,
) -> DelegateNotification {
    match tokio::time::timeout(Duration::from_secs(10), rx.recv()).await {
        Ok(Some(notification)) => notification,
        Ok(None) => panic!("delegate notification channel closed: {context}"),
        Err(_) => panic!("no delegate notification arrived: {context}"),
    }
}

/// #5481, on the path a mock runtime cannot reach: the FRESH-INSTALL branch of
/// `perform_contract_put` must notify subscribed delegates.
///
/// That branch stores a brand-new contract's state and, before this PR,
/// hand-inlined two of the four fan-out legs — dropping the telemetry leg and
/// the delegate leg. It is #5481 in a sibling file, and it was invisible to a
/// pin that scraped only `executor_impl.rs`.
///
/// Driven through the public `Executor::contract_requests`, which is the entry
/// point local-node mode uses, so the test exercises the real dispatch rather
/// than reaching for a private method.
#[tokio::test(flavor = "multi_thread")]
async fn local_put_notifies_subscribed_delegates() -> Result<(), Box<dyn std::error::Error>> {
    let contract = load(MOCK_ALIGNED_CONTRACT, params(1)).await;
    let contract_key = contract.key();

    let mut harness = build_harness("delegate-notify-local-put").await?;

    let delegate = DelegateKey::new([21u8; 32], CodeHash::new([21u8; 32]));
    let _subscription = SubscriptionGuard::register(*contract_key.id(), delegate.clone());

    let (tx, mut rx) = tokio::sync::mpsc::channel(8);
    harness.executor.set_delegate_notification_tx(tx);

    let state = WrappedState::new(b"local put fan-out".to_vec());
    harness
        .executor
        .contract_requests(
            ContractRequest::Put {
                contract: contract.clone(),
                state: state.clone(),
                related_contracts: RelatedContracts::default(),
                subscribe: false,
                blocking_subscribe: false,
            },
            ClientId::FIRST,
            None,
            None,
        )
        .await
        .map_err(|e| format!("local PUT failed: {e}"))?;

    let notification = expect_notification(
        &mut rx,
        "the fresh-install branch of perform_contract_put must notify subscribed \
         delegates. This is #5481 on the local PUT path — the branch installs a \
         brand-new contract's state and used to hand-inline only the WS-client \
         and broadcast legs",
    )
    .await;

    assert_eq!(
        notification.delegate_key, delegate,
        "notification must carry the subscribed delegate's key"
    );
    assert_eq!(
        notification.contract_id,
        *contract_key.id(),
        "notification must be keyed on the contract that was PUT"
    );
    let delivered: &[u8] = notification.new_state.as_ref().as_ref();
    assert_eq!(
        delivered,
        state.as_ref(),
        "notification must carry the state that was stored, not a re-read or a \
         reconstruction"
    );

    Ok(())
}

/// #5493, end to end at the executor layer: a delegate subscription made on
/// one "boot" survives a restart and the delegate is notified of an update
/// made after it.
///
/// "Restart" is real where it matters: the first executor and every store
/// holding the redb are DROPPED, the process-global registry is emptied (what a
/// process exit does to it), and a second executor REOPENS the same database
/// file. The only thing that can carry the subscription across is the durable
/// table, and the only thing that can put it back is `restore_from_storage`,
/// which is what `NetworkContractHandler::build` calls at startup (that wiring
/// is pinned in `contract::delegate_restore`).
///
/// Mutation-checked: with the `restore_from_storage` call below removed, or
/// with the first subscribe made `InMemoryOnly` (the pre-#5493 behaviour), no
/// notification arrives and this test fails.
#[tokio::test(flavor = "multi_thread")]
async fn a_delegate_subscription_survives_a_restart_and_is_notified_after_it()
-> Result<(), Box<dyn std::error::Error>> {
    use crate::wasm_runtime::delegate_subscriptions::{self as subs, Durability};

    let contract = load(MOCK_ALIGNED_CONTRACT, params(9)).await;
    let contract_key = contract.key();
    let delegate = DelegateKey::new([0x5Au8; 32], CodeHash::new([0x5Au8; 32]));
    let dir = crate::util::tests::get_temp_dir();

    // Boot 1: the delegate is registered and subscribes.
    {
        let harness = build_harness_at("durable-delegate-sub-boot-1", dir.path()).await?;
        let db = harness.executor.state_store.inner().clone();
        db.store_delegate_index(&delegate, delegate.code_hash())?;
        subs::subscribe(*contract_key.id(), &delegate, Durability::Persist(&db));
        assert!(subs::is_subscribed(contract_key.id(), &delegate));
        drop(db);
        drop(harness);
    }

    // The process exits: the in-memory registry is gone.
    subs::remove_delegate(&delegate, Durability::InMemoryOnly);
    assert!(!subs::is_subscribed(contract_key.id(), &delegate));

    // Boot 2: reopen the same database and run the startup restore.
    let mut harness = build_harness_at("durable-delegate-sub-boot-2", dir.path()).await?;
    let restored = subs::restore_from_storage(harness.executor.state_store.inner());
    assert_eq!(restored, vec![(*contract_key.id(), delegate.clone())]);

    let (tx, mut rx) = tokio::sync::mpsc::channel(8);
    harness.executor.set_delegate_notification_tx(tx);
    let state = WrappedState::new(b"updated after the restart".to_vec());
    put(&mut harness.executor, contract.clone(), state.clone()).await?;

    let notification = expect_notification(
        &mut rx,
        "a delegate subscription persisted before a restart must be restored and \
         must deliver a notification for a state change made after it (#5493)",
    )
    .await;
    assert_eq!(notification.delegate_key, delegate);
    assert_eq!(notification.contract_id, *contract_key.id());
    let delivered: &[u8] = notification.new_state.as_ref().as_ref();
    assert_eq!(delivered, state.as_ref());

    subs::remove_delegate(&delegate, Durability::InMemoryOnly);
    drop(harness);
    drop(dir);
    Ok(())
}

/// Issue a local PUT through the public request dispatcher.
async fn put(
    executor: &mut Executor<Runtime>,
    contract: ContractContainer,
    state: WrappedState,
) -> Result<(), String> {
    executor
        .contract_requests(
            ContractRequest::Put {
                contract,
                state,
                related_contracts: RelatedContracts::default(),
                subscribe: false,
                blocking_subscribe: false,
            },
            ClientId::FIRST,
            None,
            None,
        )
        .await
        .map(|_| ())
        .map_err(|e| e.to_string())
}

/// The OTHER `perform_contract_put` branch: a re-PUT into an
/// ALREADY-hosted contract merges and must fan out too.
///
/// This branch does not go through `verify_and_store_contract` at all — it
/// merges via `update_state`, writes with `state_store.update`, and before this
/// PR hand-inlined its own two legs. Structurally it is a different site from
/// the fresh install above and it fails independently, so it gets its own
/// assertion rather than being folded into that test.
///
/// The first PUT establishes the contract; only the SECOND one exercises the
/// merge branch, so the test asserts on the second notification and checks that
/// what arrives is the MERGED state, not the state that was already stored.
#[tokio::test(flavor = "multi_thread")]
async fn local_reput_merge_notifies_subscribed_delegates() -> Result<(), Box<dyn std::error::Error>>
{
    let contract = load(MOCK_ALIGNED_CONTRACT, params(2)).await;
    let contract_key = contract.key();

    let mut harness = build_harness("delegate-notify-local-reput").await?;

    let delegate = DelegateKey::new([22u8; 32], CodeHash::new([22u8; 32]));
    let _subscription = SubscriptionGuard::register(*contract_key.id(), delegate.clone());

    let (tx, mut rx) = tokio::sync::mpsc::channel(8);
    harness.executor.set_delegate_notification_tx(tx);

    let first = WrappedState::new(b"first install".to_vec());
    put(&mut harness.executor, contract.clone(), first.clone())
        .await
        .map_err(|e| format!("first PUT failed: {e}"))?;
    let install_notification =
        expect_notification(&mut rx, "the fresh-install branch must fan out first").await;
    assert_eq!(
        install_notification.contract_id,
        *contract_key.id(),
        "sanity: the install notification is for this test's contract"
    );

    // `test-contract-mock-aligned::update_state` takes the last incoming
    // `State`, so a different payload here produces a genuinely different
    // merged state and the branch does NOT take its no-change early return.
    let merged = WrappedState::new(b"merged by re-put".to_vec());
    put(&mut harness.executor, contract.clone(), merged.clone())
        .await
        .map_err(|e| format!("re-PUT failed: {e}"))?;

    let notification = expect_notification(
        &mut rx,
        "the existing-contract MERGE branch of perform_contract_put must notify \
         subscribed delegates. It is a distinct storing path from the fresh \
         install — it commits through state_store.update — and before #5481 it \
         hand-inlined only the WS-client and broadcast legs",
    )
    .await;

    assert_eq!(
        notification.delegate_key, delegate,
        "notification must carry the subscribed delegate's key"
    );
    assert_eq!(
        notification.contract_id,
        *contract_key.id(),
        "notification must be keyed on the merged contract"
    );
    let delivered: &[u8] = notification.new_state.as_ref().as_ref();
    assert_eq!(
        delivered,
        merged.as_ref(),
        "the merge branch must fan out the MERGED state, not the state that was \
         already stored"
    );

    Ok(())
}

/// The behaviour change this PR makes deliberate: a failed `get_state_delta`
/// during WebSocket notification (leg 2) must NOT fail the PUT, must NOT abort
/// legs 3 and 4, and must isolate the failing subscriber by clearing its cached
/// summary and falling back to full state rather than aborting fan-out for
/// other subscribers.
///
/// `perform_contract_put` used to map a `send_update_notification` error into
/// `StdContractError::Put` and return it — reporting a PUT as FAILED after its
/// state was already stored and metered, over a `get_state_delta` trap
/// belonging to some *other* client's cached summary. Routing through
/// `finalize_state_commit` makes every leg best-effort, and per-subscriber
/// fallback inside `send_update_notification` keeps healthy subscribers
/// receiving notifications while healing the failing subscriber with full state.
///
/// Forcing the delta trap needs no production seam: a contract whose
/// `get_state_delta` always fails (`test-contract-delta-trap`) plus a
/// subscriber registered WITH a summary exercises the delta path directly.
#[tokio::test(flavor = "multi_thread")]
async fn failed_ws_notification_neither_fails_the_put_nor_stops_the_other_legs()
-> Result<(), Box<dyn std::error::Error>> {
    let contract = load(DELTA_TRAP_CONTRACT, params(5)).await;
    let contract_key = contract.key();

    let mut harness = build_harness("delegate-notify-leg2-failure").await?;

    let delegate = DelegateKey::new([24u8; 32], CodeHash::new([24u8; 32]));
    let _subscription = SubscriptionGuard::register(*contract_key.id(), delegate.clone());

    let (delegate_tx, mut delegate_rx) = tokio::sync::mpsc::channel(8);
    harness.executor.set_delegate_notification_tx(delegate_tx);

    // A WS client WITH a cached summary. The summary is what selects the delta
    // path; when `test-contract-delta-trap`'s `get_state_delta` traps, leg 2
    // must clear this subscriber's summary to `None` and fall back to sending
    // full state rather than aborting fan-out.
    let (ws_tx, mut ws_rx) = tokio::sync::mpsc::channel(8);
    ContractExecutor::register_contract_notifier(
        &mut harness.executor,
        *contract_key.id(),
        ClientId::FIRST,
        ws_tx,
        Some(StateSummary::from(b"cached summary".to_vec())),
        None,
    )
    .map_err(|e| format!("register notifier: {e}"))?;

    let state = WrappedState::new(b"state whose delta computation traps".to_vec());
    let response = put(&mut harness.executor, contract.clone(), state.clone()).await;

    // 1. The commit is not failed by the delta trap.
    assert!(
        response.is_ok(),
        "a get_state_delta trap in send_update_notification must not fail the PUT: \
         the state is already stored and metered by the time leg 2 runs, and the trap \
         belongs to another client's subscription. Got: {response:?}"
    );

    // 2. The state really is durable, so the assertions below are about a
    //    commit that happened rather than one that was rolled back.
    let stored = harness
        .executor
        .state_store
        .get(&contract_key)
        .await
        .map_err(|e| format!("state must be stored despite the notification failure: {e}"))?;
    assert_eq!(
        stored.as_ref(),
        state.as_ref(),
        "the stored state must be the one that was PUT"
    );

    // 3. Leg 2 really did trap in `get_state_delta` and recovered via full-state
    //    fallback + summary invalidation: the WS client gets `UpdateData::State`
    //    (not a Delta) and its cached summary is cleared to `None`.
    match ws_rx.try_recv().as_ref().map(|m| m.as_result()) {
        Ok(Ok(freenet_stdlib::client_api::HostResponse::ContractResponse(
            freenet_stdlib::client_api::ContractResponse::UpdateNotification { update, .. },
        ))) => {
            assert!(
                matches!(update, freenet_stdlib::prelude::UpdateData::State(s) if s.as_ref() == state.as_ref()),
                "delta trap must fall back to full state notification, got: {update:?}"
            );
        }
        other => panic!(
            "expected full-state fallback UpdateNotification after delta trap, got: {other:?}"
        ),
    }
    assert!(
        harness
            .executor
            .subscriber_summaries
            .get(contract_key.id())
            .and_then(|m| m.get(&ClientId::FIRST))
            .expect("WS subscriber must remain registered")
            .is_none(),
        "cached summary must be cleared to None after get_state_delta trap"
    );

    // 4. Leg 3 still fires.
    let notification = expect_notification(
        &mut delegate_rx,
        "a failure in leg 2 (WS clients) must not stop leg 3 (delegates). \
         `finalize_state_commit` logs and continues; a `?` reintroduced in leg 2 \
         would abort the fan-out silently, which is the failure class of #5481",
    )
    .await;
    assert_eq!(
        notification.contract_id,
        *contract_key.id(),
        "the delegate notification must be for the committed contract"
    );
    let delivered: &[u8] = notification.new_state.as_ref().as_ref();
    assert_eq!(
        delivered,
        state.as_ref(),
        "the delegate must be handed the committed state"
    );

    // 5. Leg 4 still fires. Asserted nowhere else: nothing pins that a failure
    //    in an earlier leg leaves the network broadcast intact.
    assert!(
        broadcast_emitted_for(&mut harness.notifications, &contract_key),
        "a failure in leg 2 must not stop leg 4 (the network broadcast). No \
         BroadcastStateChange for this contract reached the event-loop channel"
    );

    Ok(())
}

/// The related-contract install must NOT fan out — it changes no state.
///
/// This test replaces one that asserted the opposite. An earlier revision of
/// this PR added a `finalize_state_commit` to the install in
/// `get_updated_state`, reasoning that installing a contract's state owes that
/// contract's subscribers a notification. The rule is right; it does not apply,
/// because nothing is installed — the arm writes back a value it read from the
/// local store moments earlier.
///
/// Why nothing is owed. `GetResult.state` is NOT the network's reply: the
/// sub-op driver discards the terminal and rebuilds the `GetResult` by
/// re-querying the LOCAL STORE (`operations/get/op_ctx_task.rs`), and
/// `verify_and_store_contract` then raw-`store`s that value. So this arm can
/// only ever write back what the store already holds — no state transition
/// happens, and there is nothing to announce.
///
/// That is a narrower claim than the one an earlier version of this test made
/// ("the GET path's `cache_contract_locally` already fanned out"). The earlier
/// claim is usually true and is not safe to rely on: `cache_contract_locally`
/// can be reached and still not fan out, via its `state_matches`
/// short-circuit, `Terminal::LocalCompletion`, an orphan-stream
/// `AlreadyClaimed` early return, or a rejected `PutQuery`. The re-query
/// argument covers all four.
///
/// It also names the invariant a #5549 fix would break. The obvious fix there
/// is to hand `Terminal::InlineFound`'s network-delivered state straight to
/// the caller and skip the re-query; do that, and this arm starts installing
/// a state the store does NOT hold, silently and with no fan-out. If that
/// happens this test should be the thing that has to be argued with.
///
/// So the assertion is an ABSENCE, and absence assertions rot into vacuity
/// unless something proves the code ran and something proves the observer
/// works. Both are here:
///
/// - the related contract's state IS in the local store afterwards, which only
///   happens if the install branch executed;
/// - a control PUT at the end DOES notify the same delegate on the same
///   channel, so an empty channel earlier was a real absence and not a broken
///   subscription, a missing `delegate_notification_tx`, or a mis-keyed guard.
///
/// Reaching the branch still needs two test-only pieces —
/// `test-contract-requires-related`, whose `update_state` returns
/// `UpdateModification::requires`, and `set_test_sub_op_get_override` — because
/// nothing else can enter it. The stub replaces the whole sub-op GET, so
/// nothing upstream of the install runs at all — which means the absence this
/// test observes is exactly "this site does not fan out", never "a
/// notification went missing somewhere upstream".
///
/// The stub is a thread-local, so this test must stay on `current_thread`.
///
/// # Also worth knowing
///
/// This site does not execute in production at all today (#5549):
/// `get_updated_state` asks `local_state_or_from_network(&id, false)`, and the
/// driver hard-nulls the contract when `return_contract_code` is false, so the
/// `let Some(contract) = contract else` guard always takes its error arm. When
/// #5549 is fixed the site becomes live — and that is precisely when a fan-out
/// re-added here would start double-notifying. This test is the guard that
/// will be in place.
#[tokio::test(flavor = "current_thread")]
async fn related_contract_install_does_not_fan_out_the_get_path_already_did()
-> Result<(), Box<dyn std::error::Error>> {
    let target = load(REQUIRES_RELATED_CONTRACT, params(3)).await;
    let target_key = target.key();
    let related = load(MOCK_ALIGNED_CONTRACT, params(4)).await;
    let related_key = related.key();
    assert_ne!(
        target_key.id(),
        related_key.id(),
        "the two contracts must be distinct or the assertions below prove nothing"
    );

    let mut harness = build_harness("delegate-notify-related-install").await?;

    // Establish the contract being UPDATEd. Nothing is subscribed to it.
    harness
        .executor
        .contract_requests(
            ContractRequest::Put {
                contract: target.clone(),
                state: WrappedState::new(b"target initial".to_vec()),
                related_contracts: RelatedContracts::default(),
                subscribe: false,
                blocking_subscribe: false,
            },
            ClientId::FIRST,
            None,
            None,
        )
        .await
        .map_err(|e| format!("target PUT failed: {e}"))?;

    // Subscribed to the RELATED contract, which this node does not host yet.
    let delegate = DelegateKey::new([23u8; 32], CodeHash::new([23u8; 32]));
    let _subscription = SubscriptionGuard::register(*related_key.id(), delegate.clone());

    let (tx, mut rx) = tokio::sync::mpsc::channel(8);
    harness.executor.set_delegate_notification_tx(tx);

    // Stand in for the sub-op GET. The stub replaces the whole driver, so
    // nothing upstream has fanned out and any notification observed below could
    // only have come from the install site itself. Note the stub is MORE
    // permissive than production, which resolves `GetResult` from the local
    // store: here the state genuinely is new to the store, and the install
    // still must not announce it.
    let related_state = WrappedState::new(b"state fetched for the related contract".to_vec());
    let _stub = SubOpGetStubGuard;
    {
        let related = related.clone();
        let related_state = related_state.clone();
        crate::contract::executor::runtime::set_test_sub_op_get_override(Some(std::rc::Rc::new(
            move |_id| Some(GetResult::new(related_state.clone(), Some(related.clone()))),
        )));
    }

    harness
        .executor
        .contract_requests(
            ContractRequest::Update {
                key: target_key,
                data: UpdateData::Delta(StateDelta::from(b"trigger".to_vec())),
            },
            ClientId::FIRST,
            None,
            None,
        )
        .await
        .map_err(|e| format!("local UPDATE failed: {e}"))?;

    // The install branch really executed — otherwise the absence below is
    // vacuous.
    let stored = harness
        .executor
        .state_store
        .get(&related_key)
        .await
        .map_err(|e| format!("the related contract's state must be stored locally: {e}"))?;
    assert_eq!(
        stored.as_ref(),
        related_state.as_ref(),
        "the install branch must have stored the related contract's state"
    );

    // The assertion this test exists for.
    assert!(
        rx.try_recv().is_err(),
        "the related-contract install must NOT fan out: `GetResult.state` \
         comes from a re-query of the LOCAL STORE, so this arm writes back a \
         value the store already holds and announces no transition. A \
         notification here is a DUPLICATE — every subscribed delegate and \
         WebSocket client notified twice, and the state broadcast twice, for \
         one install. Read the comment at the install site in contract_ops.rs \
         before adding a `finalize_state_commit` back"
    );

    // Control: the delegate, the channel and the subscription are all live, so
    // the empty channel above was a real absence rather than a broken harness.
    // A re-PUT of the now-hosted related contract takes the merge branch, which
    // does fan out.
    let merged = WrappedState::new(b"control: a state that really is announced".to_vec());
    put(&mut harness.executor, related.clone(), merged.clone())
        .await
        .map_err(|e| format!("control PUT failed: {e}"))?;
    let notification = expect_notification(
        &mut rx,
        "CONTROL: a genuine commit on the related contract must reach this \
         delegate. If this fails the harness is broken and the absence asserted \
         above proves nothing",
    )
    .await;
    assert_eq!(
        notification.contract_id,
        *related_key.id(),
        "the control notification must be for the related contract"
    );
    let delivered: &[u8] = notification.new_state.as_ref().as_ref();
    assert_eq!(
        delivered,
        merged.as_ref(),
        "the control notification must carry the merged state"
    );

    Ok(())
}
