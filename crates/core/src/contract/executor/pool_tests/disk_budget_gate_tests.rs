//! Disk-budget admission-gate wiring tests for the V1 `Executor<_>` PUT/UPDATE
//! chokepoints (#4683, PR 3/4).
//!
//! The lower-level `DiskUsageTracker` / `HostingManager` admit+record arithmetic
//! is unit-tested in isolation (boundary, overflow, growth-only, concurrency) in
//! `ring/hosting.rs` and `ring/hosting/disk_usage.rs`. (A delegate write path
//! used to carry its own copy of this gate; #5637 removed that path.)
//!
//! What was NOT covered before this file: the *executor-side wiring* of those
//! gates — that `bridged_upsert_contract_state` actually calls
//! `admit_wasm_write` → `record_wasm_write` → `admit_state_write` in the right
//! order, and that every rollback branch reverses exactly the right charge. A
//! wiring bug the tracker unit tests could NOT catch — a rollback that forgets
//! `record_wasm_removed`, double-reverses it, or calls `admit_state_write` where
//! `admit_state_update` was intended — is exactly what these tests pin.
//!
//! These exercise the generic bridged path via `Executor<MockWasmRuntime,
//! MockStateStorage>`: `MockWasmRuntime` delegates PUT/UPDATE into the same
//! `bridged_upsert_contract_state` the production `Runtime` uses, so the gate
//! call sites in `executor_impl.rs` (220/246/417/434 …) are the real ones. No
//! wasm compilation needed — the mock stores state without executing code.
//!
//! Scope note: both `bridged_upsert_contract_state` (`executor_impl.rs`) and
//! `verify_and_store_contract` (`contract_ops.rs`) share the same
//! `PendingNewContractRollback`, `cleanup_partial_state_on_store_err`, and
//! `rollback_pending_new_contract` helpers. The bridged tests below use
//! `Executor<MockWasmRuntime, MockStateStorage>` to inject storage, params, and
//! delete failures deterministically, while the `Executor<Runtime>` tests at
//! the bottom exercise `verify_and_store_contract` end-to-end with a real
//! `ContractStore`, real `StateStore`, real `OpManager`, and compiled WASM
//! test-contract fixture.

use either::Either;
use freenet_stdlib::prelude::*;
use std::sync::Arc;

use crate::config::ConfigArgs;
use crate::contract::executor::{ContractExecutor, Executor, OperationMode};
use crate::node::OpManager;
use crate::ring::{MIN_DEFAULT_HOSTING_BUDGET_BYTES, new_code_charge};
use crate::wasm_runtime::MockStateStorage;

use super::super::mock_runtime::test::create_test_contract as test_contract;

/// Build a real `OpManager` backed by a temp-dir `Config`, mirroring the wiring
/// in `runtime/pool.rs::test_eviction_emits_hosting_retraction`.
///
/// Returns the `OpManager` plus a boxed guard bundle whose `Drop` end-of-scope
/// keeps the channel receivers + task monitor alive for the whole test (dropping
/// them mid-run would tear down the OpManager's channels). The guard's concrete
/// types are erased behind `Box<dyn Any>` so this helper needs no fragile type
/// annotations for the channel halves.
pub(super) async fn build_op_manager(id: &str) -> (Arc<OpManager>, Box<dyn std::any::Any>) {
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

    // Keep the receivers + task monitor alive for the test scope.
    let guards: Box<dyn std::any::Any> = Box::new((
        notification_rx,
        ch_channel,
        wait_for_event,
        result_router_rx,
        task_monitor,
    ));
    (op_manager, guards)
}

/// Seed the disk tracker with `state_seed` state bytes for a throwaway key, then
/// install a real `disk_budget_bytes` = `budget`. After this the gates
/// (`admit_wasm_write` / `admit_state_write`) reject any charge that would push
/// the aggregate past `budget`.
///
/// `budget` MUST be `>= MIN_DEFAULT_HOSTING_BUDGET_BYTES` (128 MiB): the recompute
/// clamps the computed disk budget to `[MIN, cap]`, so a sub-MIN target would be
/// silently raised to MIN and the gate would never fire. We therefore run at
/// realistic scale — `state_seed` is a large integer, but it is only a counter
/// (no real disk is written).
pub(super) fn install_tight_budget(
    op_manager: &OpManager,
    seed_key: ContractKey,
    state_seed: u64,
    budget: u64,
) {
    assert!(
        budget >= MIN_DEFAULT_HOSTING_BUDGET_BYTES,
        "budget must be >= MIN or the recompute clamps it up"
    );
    op_manager
        .ring
        .seed_disk_tracker_for_test([(seed_key, state_seed)]);
    // pct=1.0 over an injected `available` of `budget - state_seed` yields
    // `disk_budget = clamp(1.0 * (used + available), MIN, cap)` = `budget`
    // (used == state_seed, cap == budget so the upper clamp is a no-op).
    // `disk_budget_bytes` (what the aggregate gate reads) is stored as this raw
    // disk budget BEFORE the ram-min that only affects the effective cache
    // budget. See `HostingManager::recompute_effective_budget`.
    op_manager.ring.configure_disk_budget_for_test(1.0, budget);
    let available = budget.saturating_sub(state_seed);
    op_manager
        .ring
        .recompute_effective_budget_for_test(available);
    assert_eq!(
        op_manager.ring.disk_budget_bytes_for_test(),
        budget,
        "test setup: disk_budget_bytes must be exactly the target budget"
    );
}

/// The wasm blob length that `store_contract` charges for a `test_contract`
/// container: the code bytes wrapped inside it.
fn blob_len_of(contract: &ContractContainer) -> u64 {
    contract.data().len() as u64
}

/// PR-3 wiring: a fresh PUT whose new state pushes aggregate disk past the budget
/// must be REJECTED at the `admit_state_write` chokepoint, AFTER the wasm blob was
/// charged — and the rejection's rollback must reverse that wasm charge exactly
/// once. Pins `executor_impl.rs:220/246/417/434`.
#[tokio::test(flavor = "current_thread")]
async fn v1_put_over_budget_rejects_and_reverses_wasm_charge() {
    let (op_manager, _guards) = build_op_manager("disk-budget-put-reject").await;

    let contract = test_contract(b"disk_budget_put_reject_contract");
    let key = contract.key();
    let blob_len = blob_len_of(&contract);
    let state = WrappedState::new(vec![7u8; 32]);
    let state_len = state.as_ref().len() as u64;

    // A throwaway seed key distinct from the contract under test — it only gives
    // the tracker a nonzero seeded state total.
    let seed_key = test_contract(b"disk_budget_seed_key").key();

    // Budget at the MIN floor (128 MiB — the recompute cannot install less).
    // Sized so the wasm charge fits but wasm + state does not:
    //   seed = B - charge(blob) - 1  → after wasm charge aggregate = B - 1 (admits)
    //   then + state_len  → over B (state gate rejects).
    let budget = MIN_DEFAULT_HOSTING_BUDGET_BYTES;
    let code_charge = new_code_charge(blob_len);
    let state_seed = budget - code_charge - 1;
    assert!(
        state_seed + code_charge + state_len > budget,
        "test math: wasm+state must exceed budget"
    );
    install_tight_budget(&op_manager, seed_key, state_seed, budget);

    let wasm_before = op_manager
        .ring
        .disk_usage_stats_for_test()
        .expect("tracker seeded")
        .wasm_bytes;

    let mut executor =
        Executor::new_mock_wasm("t", MockStateStorage::new(), None, Some(op_manager.clone()))
            .await
            .expect("build mock-wasm executor");

    let result = executor
        .upsert_contract_state(
            key,
            Either::Left(state.clone()),
            RelatedContracts::default(),
            Some(contract.clone()),
        )
        .await;

    // Rejected as a non-fatal PUT error carrying the disk-budget cause.
    match result {
        Err(err) => {
            let msg = err.to_string().to_lowercase();
            assert!(
                msg.contains("disk budget"),
                "PUT rejection must cite the disk budget, got: {msg}"
            );
        }
        Ok(other) => panic!("over-budget PUT must be rejected, got Ok({other:?})"),
    }

    // The wasm charge must have been reversed EXACTLY once — not left leaked
    // (missing `record_wasm_removed`) and not double-reversed below the seed.
    let wasm_after = op_manager
        .ring
        .disk_usage_stats_for_test()
        .expect("tracker still seeded")
        .wasm_bytes;
    assert_eq!(
        wasm_after, wasm_before,
        "rejected PUT must reverse the wasm charge exactly once (leak or \
         double-reverse would move wasm_bytes off its pre-PUT value)"
    );

    // The rejected state must NOT have landed.
    let stored = executor.fetch_contract(key, false).await;
    assert!(
        matches!(stored, Ok((None, _)) | Err(_)),
        "rejected PUT must leave no state on disk, got {stored:?}"
    );
}

/// PR-3 wiring: with ample budget the SAME fresh PUT is admitted, the wasm blob
/// is charged and stays charged, and the state lands. This is the positive
/// control proving the rejection above is caused by the budget — not by the
/// executor refusing every PUT. Pins `executor_impl.rs:246` (charge that is NOT
/// reversed on the success path) + the state store.
#[tokio::test(flavor = "current_thread")]
async fn v1_put_under_budget_admits_and_charges_wasm() {
    let (op_manager, _guards) = build_op_manager("disk-budget-put-admit").await;

    let contract = test_contract(b"disk_budget_put_admit_contract");
    let key = contract.key();
    let blob_len = blob_len_of(&contract);
    let state = WrappedState::new(vec![9u8; 32]);
    let seed_key = test_contract(b"disk_budget_admit_seed_key").key();

    // Roomy budget at the MIN floor: seed small, budget 128 MiB — wasm + state
    // both fit comfortably.
    let budget = MIN_DEFAULT_HOSTING_BUDGET_BYTES;
    install_tight_budget(&op_manager, seed_key, 1_000, budget);

    let wasm_before = op_manager
        .ring
        .disk_usage_stats_for_test()
        .expect("seeded")
        .wasm_bytes;

    let mut executor =
        Executor::new_mock_wasm("t", MockStateStorage::new(), None, Some(op_manager.clone()))
            .await
            .expect("build mock-wasm executor");

    let result = executor
        .upsert_contract_state(
            key,
            Either::Left(state.clone()),
            RelatedContracts::default(),
            Some(contract.clone()),
        )
        .await
        .expect("under-budget PUT must be admitted");
    assert!(
        matches!(result, crate::contract::UpsertResult::Updated(_)),
        "admitted PUT must return Updated, got {result:?}"
    );

    // The wasm blob was charged and — since the PUT succeeded — NOT reversed.
    let wasm_after = op_manager
        .ring
        .disk_usage_stats_for_test()
        .expect("seeded")
        .wasm_bytes;
    assert_eq!(
        wasm_after,
        wasm_before + blob_len,
        "admitted PUT must charge the wasm blob and keep it charged"
    );

    // State landed.
    let (fetched, _) = executor
        .fetch_contract(key, false)
        .await
        .expect("fetch after admitted PUT");
    assert_eq!(
        fetched.map(|s| s.as_ref().to_vec()),
        Some(state.as_ref().to_vec()),
        "admitted PUT state must be readable"
    );
}

/// Build two contract containers that share ONE code hash (same code bytes) but
/// have DIFFERENT params — hence different `ContractInstanceId`s. This is the
/// River "many rooms, one room-contract WASM" shape (#2380) that #4218's
/// disk-budget dedup must not double-count.
fn same_code_two_instances(code_bytes: &[u8]) -> (ContractContainer, ContractContainer) {
    let code = std::sync::Arc::new(ContractCode::from(code_bytes.to_vec()));
    let mk = |params: Vec<u8>| {
        ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            code.clone(),
            Parameters::from(params),
        )))
    };
    (mk(vec![1, 1, 1]), mk(vec![2, 2, 2]))
}

/// Regression test for issue #4218 (disk-budget double-count via the executor
/// gate): PUTting a SECOND instance of already-stored code (same code hash,
/// different params) must NOT charge the shared wasm blob against the disk
/// budget a second time. The disk-budget dedup probe is keyed by CODE HASH
/// (`code_blob_stored`), so the second PUT is only indexed — never re-charged.
///
/// The budget is sized so exactly one blob plus both states fit. If the second
/// instance re-charged the shared blob (the pre-#4218 instance-keyed probe
/// behavior), the second PUT would exceed the budget and be REJECTED at the
/// wasm gate; with the code-hash dedup it is admitted and the wasm total stays
/// charged exactly once. Pins the `executor_impl.rs` gate wiring against the
/// dedup path.
#[tokio::test(flavor = "current_thread")]
async fn v1_put_second_instance_same_code_not_double_charged() {
    let (op_manager, _guards) = build_op_manager("disk-budget-dedup-second-instance").await;

    // Distinct code so this test's code hash is independent of other tests.
    let code_bytes = vec![0xABu8; 4096];
    let (contract1, contract2) = same_code_two_instances(&code_bytes);
    let key1 = contract1.key();
    let key2 = contract2.key();
    assert_eq!(
        key1.code_hash(),
        key2.code_hash(),
        "the two instances must share one code hash"
    );
    assert_ne!(key1, key2, "the two instances must have different keys");

    let blob_len = blob_len_of(&contract1);
    let state1 = WrappedState::new(vec![1u8; 32]);
    let state2 = WrappedState::new(vec![2u8; 32]);
    let state1_len = state1.as_ref().len() as u64;
    let state2_len = state2.as_ref().len() as u64;

    let seed_key = test_contract(b"disk_budget_dedup_seed_key").key();

    // Each instance's parameters are charged too (3 bytes each).
    let params_len = 3 + 3;

    // Budget sized so ONE blob + both states + both parameter sets fit
    // exactly; a SECOND blob charge (the double-count bug) would overshoot
    // and reject the second PUT.
    let budget = MIN_DEFAULT_HOSTING_BUDGET_BYTES;
    let code_charge = new_code_charge(blob_len);
    let state_seed = budget - code_charge - state1_len - state2_len - params_len;
    assert!(
        state_seed + 2 * code_charge + state1_len + state2_len > budget,
        "test math: a second wasm charge must overshoot the budget"
    );
    install_tight_budget(&op_manager, seed_key, state_seed, budget);

    let wasm_before = op_manager
        .ring
        .disk_usage_stats_for_test()
        .expect("tracker seeded")
        .wasm_bytes;

    let mut executor =
        Executor::new_mock_wasm("t", MockStateStorage::new(), None, Some(op_manager.clone()))
            .await
            .expect("build mock-wasm executor");

    // PUT instance 1: admitted, charges the shared blob once.
    executor
        .upsert_contract_state(
            key1,
            Either::Left(state1.clone()),
            RelatedContracts::default(),
            Some(contract1.clone()),
        )
        .await
        .expect("first instance PUT must be admitted");

    // PUT instance 2 (same code, different params): must be admitted WITHOUT a
    // second wasm charge. Pre-fix, the instance-keyed probe re-charged the blob,
    // overshooting the budget and rejecting this PUT.
    let result2 = executor
        .upsert_contract_state(
            key2,
            Either::Left(state2.clone()),
            RelatedContracts::default(),
            Some(contract2.clone()),
        )
        .await
        .expect("second instance of shared code must be admitted (no blob double-count)");
    assert!(
        matches!(result2, crate::contract::UpsertResult::Updated(_)),
        "second instance PUT must return Updated, got {result2:?}"
    );

    // The shared wasm blob was charged EXACTLY ONCE across both PUTs.
    let wasm_after = op_manager
        .ring
        .disk_usage_stats_for_test()
        .expect("tracker seeded")
        .wasm_bytes;
    assert_eq!(
        wasm_after,
        wasm_before + blob_len,
        "the shared code blob must be charged exactly once for two instances \
         sharing it (#4218 disk-budget double-count)"
    );

    // Both instances are stored.
    assert!(
        matches!(executor.fetch_contract(key1, false).await, Ok((Some(_), _))),
        "instance 1 state must be readable"
    );
    assert!(
        matches!(executor.fetch_contract(key2, false).await, Ok((Some(_), _))),
        "instance 2 state must be readable"
    );
}

/// Call-site pin for issue #4218: the disk-budget dedup probe at the executor
/// gate sites MUST be keyed by code hash via `code_blob_stored`, NOT by instance
/// id via `fetch_contract` / `fetch_contract_code`. Reverting either probe back
/// to the instance-keyed form (which double-counts a second instance of shared
/// code across pool executors) must fail a test — the `ContractStore`-level
/// regression tests alone would not catch a call-site revert.
#[test]
fn dedup_probe_call_sites_use_code_blob_stored() {
    let executor_impl_src = include_str!("../runtime/executor_impl.rs");
    let contract_ops_src = include_str!("../runtime/contract_ops.rs");

    // executor_impl.rs bridged PUT gate must probe by code hash.
    assert!(
        executor_impl_src.contains("self.runtime.code_blob_stored(key.code_hash())"),
        "executor_impl.rs disk-budget dedup gate must probe via code_blob_stored (#4218)"
    );
    assert!(
        !executor_impl_src.contains("self.runtime.fetch_contract_code(&key, &params).is_none()"),
        "executor_impl.rs must NOT gate the wasm charge on the instance-keyed \
         fetch_contract_code probe (double-counts shared code across executors, #4218)"
    );

    // contract_ops.rs verify_and_store gate must probe by code hash. (Matched as
    // a substring so rustfmt line-wrapping of the call chain can't break the pin.)
    assert!(
        contract_ops_src.contains(".code_blob_stored(key.code_hash())"),
        "contract_ops.rs disk-budget dedup gate must probe via code_blob_stored (#4218)"
    );
    assert!(
        !contract_ops_src.contains(".fetch_contract(&key, &params)"),
        "contract_ops.rs must NOT gate the wasm charge on the instance-keyed \
         fetch_contract probe (double-counts shared code across executors, #4218)"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn v1_put_invalid_state_removes_wasm_blob_reverses_charge_and_clears_init_tracker() {
    use super::super::mock_wasm_runtime::ValidateOverride;

    let (op_manager, _guards) = build_op_manager("rollback-invalid-put").await;
    let contract = test_contract(b"rollback_invalid_put_contract");
    let key = contract.key();
    let seed_key = test_contract(b"rollback_invalid_seed_key").key();
    install_tight_budget(
        &op_manager,
        seed_key,
        1024,
        MIN_DEFAULT_HOSTING_BUDGET_BYTES,
    );

    let wasm_before = op_manager
        .ring
        .disk_usage_stats_for_test()
        .expect("tracker seeded")
        .wasm_bytes;

    let mut executor =
        Executor::new_mock_wasm("t", MockStateStorage::new(), None, Some(op_manager.clone()))
            .await
            .expect("build mock-wasm executor");
    executor
        .mock_runtime_mut()
        .validate_overrides
        .insert(*key.id(), ValidateOverride::Invalid);

    let err = executor
        .upsert_contract_state(
            key,
            Either::Left(WrappedState::new(vec![1u8; 32])),
            RelatedContracts::default(),
            Some(contract.clone()),
        )
        .await
        .expect_err("invalid PUT must fail");
    assert!(
        err.to_string().to_lowercase().contains("invalid"),
        "expected invalid-put error, got: {err}"
    );

    assert!(
        !executor
            .mock_runtime_mut()
            .contract_store
            .code_blob_stored(key.code_hash()),
        "invalid PUT must remove newly written wasm blob"
    );
    assert_eq!(
        executor
            .mock_runtime_mut()
            .contract_store
            .code_hash_from_id(key.id()),
        None,
        "invalid PUT must remove instance index entry"
    );
    assert!(
        executor
            .state_store
            .get_params(&key)
            .await
            .expect("get_params")
            .is_none(),
        "invalid PUT must not leave an orphan params row"
    );
    let wasm_after = op_manager
        .ring
        .disk_usage_stats_for_test()
        .expect("tracker seeded")
        .wasm_bytes;
    assert_eq!(
        wasm_after, wasm_before,
        "invalid PUT must reverse its wasm disk-budget charge"
    );
    assert!(
        !executor.init_tracker.is_initializing(&key),
        "invalid PUT must clear init_tracker"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn v1_put_oversized_state_clears_init_tracker_and_reverses_wasm_charge() {
    use crate::contract::executor::MAX_CONCURRENT_INITIALIZATIONS;
    use crate::wasm_runtime::MAX_STATE_SIZE;

    let (op_manager, _guards) = build_op_manager("rollback-oversized-put").await;
    let seed_key = test_contract(b"rollback_oversized_seed_key").key();
    install_tight_budget(
        &op_manager,
        seed_key,
        1024,
        MIN_DEFAULT_HOSTING_BUDGET_BYTES,
    );

    let wasm_before = op_manager
        .ring
        .disk_usage_stats_for_test()
        .expect("tracker seeded")
        .wasm_bytes;

    let mut executor =
        Executor::new_mock_wasm("t", MockStateStorage::new(), None, Some(op_manager.clone()))
            .await
            .expect("build mock-wasm executor");

    // Pre-fill MAX_CONCURRENT_INITIALIZATIONS - 1 slots so leaking even a single
    // slot on an oversized PUT immediately saturates the tracker without hashing
    // 55x50 MiB in debug builds.
    let now = super::super::init_tracker::now_nanos();
    for i in 0..(MAX_CONCURRENT_INITIALIZATIONS - 1) {
        let dummy = test_contract(format!("prefill_init_slot_{i}").as_bytes()).key();
        executor
            .init_tracker
            .start_initialization(dummy, now)
            .expect("prefill init slot");
    }

    let oversized = WrappedState::new(vec![0u8; MAX_STATE_SIZE + 1]);
    for i in 0..3 {
        let contract = test_contract(format!("oversized_put_contract_{i}").as_bytes());
        let key = contract.key();
        let err = executor
            .upsert_contract_state(
                key,
                Either::Left(oversized.clone()),
                RelatedContracts::default(),
                Some(contract.clone()),
            )
            .await
            .expect_err("oversized PUT must be rejected");
        assert!(
            err.to_string().contains("exceeds maximum allowed"),
            "oversized PUT {i} must cite MAX_STATE_SIZE, got: {err}"
        );
        assert!(
            !executor.init_tracker.is_initializing(&key),
            "oversized PUT {i} must not leak init_tracker slot"
        );
        assert!(
            !executor
                .mock_runtime_mut()
                .contract_store
                .code_blob_stored(key.code_hash()),
            "oversized PUT {i} must remove its wasm blob"
        );
        assert!(
            executor
                .state_store
                .get_params(&key)
                .await
                .expect("get_params")
                .is_none(),
            "oversized PUT {i} must not leave an orphan params row"
        );
    }

    let wasm_after = op_manager
        .ring
        .disk_usage_stats_for_test()
        .expect("tracker seeded")
        .wasm_bytes;
    assert_eq!(
        wasm_after, wasm_before,
        "oversized PUT burst must leave wasm_bytes unchanged"
    );

    // The remaining 1 slot must still admit a valid PUT (not TooManyConcurrentInits).
    let valid_contract = test_contract(b"valid_after_oversized_burst");
    let valid_key = valid_contract.key();
    executor
        .upsert_contract_state(
            valid_key,
            Either::Left(WrappedState::new(vec![9u8; 16])),
            RelatedContracts::default(),
            Some(valid_contract),
        )
        .await
        .expect("valid PUT after oversized burst must not hit TooManyConcurrentInits");
}

#[tokio::test(flavor = "current_thread")]
async fn v1_put_state_store_failure_removes_wasm_blob_reverses_charge_and_clears_init_tracker() {
    let (op_manager, _guards) = build_op_manager("rollback-store-error").await;
    let contract = test_contract(b"rollback_store_error_contract");
    let key = contract.key();
    let seed_key = test_contract(b"rollback_store_error_seed").key();
    install_tight_budget(
        &op_manager,
        seed_key,
        1024,
        MIN_DEFAULT_HOSTING_BUDGET_BYTES,
    );

    let wasm_before = op_manager
        .ring
        .disk_usage_stats_for_test()
        .expect("tracker seeded")
        .wasm_bytes;

    let storage = MockStateStorage::new();
    storage.fail_next_stores(1);
    let mut executor = Executor::new_mock_wasm("t", storage, None, Some(op_manager.clone()))
        .await
        .expect("build mock-wasm executor");

    let err = executor
        .upsert_contract_state(
            key,
            Either::Left(WrappedState::new(vec![2u8; 32])),
            RelatedContracts::default(),
            Some(contract.clone()),
        )
        .await
        .expect_err("state_store.store failure must return Err");
    assert!(
        err.to_string().contains("Injected failure"),
        "expected injected store error, got: {err}"
    );

    assert!(
        !executor
            .mock_runtime_mut()
            .contract_store
            .code_blob_stored(key.code_hash()),
        "state_store.store failure must remove newly written wasm blob"
    );
    assert_eq!(
        executor
            .mock_runtime_mut()
            .contract_store
            .code_hash_from_id(key.id()),
        None,
        "state_store.store failure must remove instance index entry"
    );
    assert!(
        executor
            .state_store
            .get_params(&key)
            .await
            .expect("get_params")
            .is_none(),
        "state_store.store failure must not leave an orphan params row"
    );
    let wasm_after = op_manager
        .ring
        .disk_usage_stats_for_test()
        .expect("tracker seeded")
        .wasm_bytes;
    assert_eq!(
        wasm_after, wasm_before,
        "state_store.store failure must reverse wasm charge"
    );
    assert!(
        !executor.init_tracker.is_initializing(&key),
        "state_store.store failure must clear init_tracker"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn v1_put_partial_store_params_failure_cleans_up_state_wasm_and_init_tracker() {
    let (op_manager, _guards) = build_op_manager("rollback-store-params-error").await;
    let contract = test_contract(b"rollback_store_params_error_contract");
    let key = contract.key();
    let seed_key = test_contract(b"rollback_store_params_error_seed").key();
    install_tight_budget(
        &op_manager,
        seed_key,
        1024,
        MIN_DEFAULT_HOSTING_BUDGET_BYTES,
    );

    let wasm_before = op_manager
        .ring
        .disk_usage_stats_for_test()
        .expect("tracker seeded")
        .wasm_bytes;

    let storage = MockStateStorage::new();
    // State write succeeds, then store_params fails: rollback must delete the
    // partially persisted state BEFORE removing the contract code/index.
    storage.fail_next_store_params(1);
    let mut executor = Executor::new_mock_wasm("t", storage, None, Some(op_manager.clone()))
        .await
        .expect("build mock-wasm executor");

    let err = executor
        .upsert_contract_state(
            key,
            Either::Left(WrappedState::new(vec![4u8; 32])),
            RelatedContracts::default(),
            Some(contract.clone()),
        )
        .await
        .expect_err("store_params failure must return Err");
    assert!(
        err.to_string().contains("Injected failure"),
        "expected injected store_params error, got: {err}"
    );

    assert!(
        executor.state_store.get(&key).await.is_err(),
        "partial state written before store_params failure must be deleted"
    );
    assert!(
        !executor
            .mock_runtime_mut()
            .contract_store
            .code_blob_stored(key.code_hash()),
        "store_params failure must remove newly written wasm blob"
    );
    assert_eq!(
        executor
            .mock_runtime_mut()
            .contract_store
            .code_hash_from_id(key.id()),
        None,
        "store_params failure must remove instance index entry"
    );
    let wasm_after = op_manager
        .ring
        .disk_usage_stats_for_test()
        .expect("tracker seeded")
        .wasm_bytes;
    assert_eq!(
        wasm_after, wasm_before,
        "store_params failure must reverse wasm charge"
    );
    assert!(
        !executor.init_tracker.is_initializing(&key),
        "store_params failure must clear init_tracker"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn v1_put_delta_with_code_for_new_contract_rolls_back_wasm_and_init_tracker() {
    let (op_manager, _guards) = build_op_manager("rollback-delta-new").await;
    let contract = test_contract(b"rollback_delta_new_contract");
    let key = contract.key();
    let seed_key = test_contract(b"rollback_delta_new_seed").key();
    install_tight_budget(
        &op_manager,
        seed_key,
        1024,
        MIN_DEFAULT_HOSTING_BUDGET_BYTES,
    );

    let wasm_before = op_manager
        .ring
        .disk_usage_stats_for_test()
        .expect("tracker seeded")
        .wasm_bytes;

    let mut executor =
        Executor::new_mock_wasm("t", MockStateStorage::new(), None, Some(op_manager.clone()))
            .await
            .expect("build mock-wasm executor");

    let err = executor
        .upsert_contract_state(
            key,
            Either::Right(StateDelta::from(vec![3u8; 16])),
            RelatedContracts::default(),
            Some(contract.clone()),
        )
        .await
        .expect_err("delta-only upsert for new contract must return Err");
    let expected_missing = format!("missing contract: {key}");
    assert!(
        err.to_string().contains(&expected_missing),
        "expected MissingContract error `{expected_missing}`, got: {err}"
    );

    assert!(
        !executor
            .mock_runtime_mut()
            .contract_store
            .code_blob_stored(key.code_hash()),
        "failed delta-with-code on new contract must not leave wasm blob"
    );
    assert_eq!(
        executor
            .mock_runtime_mut()
            .contract_store
            .code_hash_from_id(key.id()),
        None,
        "failed delta-with-code on new contract must not leave instance index"
    );
    let wasm_after = op_manager
        .ring
        .disk_usage_stats_for_test()
        .expect("tracker seeded")
        .wasm_bytes;
    assert_eq!(
        wasm_after, wasm_before,
        "failed delta-with-code on new contract must leave wasm charge unchanged"
    );
    assert!(
        !executor.init_tracker.is_initializing(&key),
        "failed delta-with-code on new contract must not enter init_tracker"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn v1_put_invalid_state_for_second_instance_of_shared_code_keeps_shared_blob_and_charge() {
    use super::super::mock_wasm_runtime::ValidateOverride;

    let (op_manager, _guards) = build_op_manager("rollback-shared-code").await;
    let (contract1, contract2) = same_code_two_instances(b"shared_code_rollback_bytes");
    let key1 = contract1.key();
    let key2 = contract2.key();
    let blob_len = blob_len_of(&contract1);

    let seed_key = test_contract(b"rollback_shared_code_seed").key();
    install_tight_budget(
        &op_manager,
        seed_key,
        1024,
        MIN_DEFAULT_HOSTING_BUDGET_BYTES,
    );
    let wasm_before = op_manager
        .ring
        .disk_usage_stats_for_test()
        .expect("tracker seeded")
        .wasm_bytes;

    let mut executor =
        Executor::new_mock_wasm("t", MockStateStorage::new(), None, Some(op_manager.clone()))
            .await
            .expect("build mock-wasm executor");

    executor
        .upsert_contract_state(
            key1,
            Either::Left(WrappedState::new(vec![1u8; 16])),
            RelatedContracts::default(),
            Some(contract1.clone()),
        )
        .await
        .expect("first instance PUT must succeed");

    executor
        .mock_runtime_mut()
        .validate_overrides
        .insert(*key2.id(), ValidateOverride::Invalid);

    let err = executor
        .upsert_contract_state(
            key2,
            Either::Left(WrappedState::new(vec![2u8; 16])),
            RelatedContracts::default(),
            Some(contract2.clone()),
        )
        .await
        .expect_err("invalid second instance PUT must fail");
    assert!(
        err.to_string().to_lowercase().contains("invalid"),
        "expected invalid-put error, got: {err}"
    );

    assert!(
        executor
            .mock_runtime_mut()
            .contract_store
            .code_blob_stored(key1.code_hash()),
        "shared wasm blob must remain stored for first instance"
    );
    assert_eq!(
        executor
            .mock_runtime_mut()
            .contract_store
            .code_hash_from_id(key1.id()),
        Some(*key1.code_hash()),
        "first instance index entry must remain intact"
    );
    assert_eq!(
        executor
            .mock_runtime_mut()
            .contract_store
            .code_hash_from_id(key2.id()),
        None,
        "failed second instance must not leak an orphan index entry"
    );
    assert!(
        executor
            .state_store
            .get_params(&key2)
            .await
            .expect("get_params")
            .is_none(),
        "failed second instance must not leave an orphan params row"
    );
    assert!(
        !executor.init_tracker.is_initializing(&key2),
        "failed second instance must clear init_tracker"
    );
    let wasm_after = op_manager
        .ring
        .disk_usage_stats_for_test()
        .expect("tracker seeded")
        .wasm_bytes;
    assert_eq!(
        wasm_after,
        wasm_before + blob_len,
        "shared blob charge must remain exact for first instance"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn v1_put_too_many_concurrent_inits_rolls_back_wasm_and_index() {
    use crate::contract::executor::MAX_CONCURRENT_INITIALIZATIONS;

    let (op_manager, _guards) = build_op_manager("rollback-too-many-inits").await;
    let contract = test_contract(b"rollback_too_many_inits_contract");
    let key = contract.key();
    let seed_key = test_contract(b"rollback_too_many_inits_seed").key();
    install_tight_budget(
        &op_manager,
        seed_key,
        1024,
        MIN_DEFAULT_HOSTING_BUDGET_BYTES,
    );
    let wasm_before = op_manager
        .ring
        .disk_usage_stats_for_test()
        .expect("tracker seeded")
        .wasm_bytes;

    let mut executor =
        Executor::new_mock_wasm("t", MockStateStorage::new(), None, Some(op_manager.clone()))
            .await
            .expect("build mock-wasm executor");

    let now = super::super::init_tracker::now_nanos();
    for i in 0..MAX_CONCURRENT_INITIALIZATIONS {
        let dummy = test_contract(format!("full_init_slot_{i}").as_bytes()).key();
        executor
            .init_tracker
            .start_initialization(dummy, now)
            .expect("fill init slot");
    }

    let err = executor
        .upsert_contract_state(
            key,
            Either::Left(WrappedState::new(vec![5u8; 16])),
            RelatedContracts::default(),
            Some(contract.clone()),
        )
        .await
        .expect_err("full init_tracker must reject PUT");
    assert!(
        err.to_string().contains("too many contracts initializing"),
        "expected TooManyConcurrentInits cause, got: {err}"
    );
    assert!(
        !executor
            .mock_runtime_mut()
            .contract_store
            .code_blob_stored(key.code_hash()),
        "TooManyConcurrentInits must remove newly written wasm blob"
    );
    assert_eq!(
        executor
            .mock_runtime_mut()
            .contract_store
            .code_hash_from_id(key.id()),
        None,
        "TooManyConcurrentInits must remove instance index entry"
    );
    assert_eq!(
        op_manager
            .ring
            .disk_usage_stats_for_test()
            .expect("tracker seeded")
            .wasm_bytes,
        wasm_before,
        "TooManyConcurrentInits must reverse wasm disk-budget charge"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn v1_put_defer_related_rolls_back_wasm_and_init_tracker_and_allows_resume() {
    use super::super::mock_wasm_runtime::ValidateOverride;
    use crate::contract::UpsertOutcome;

    let (op_manager, _guards) = build_op_manager("rollback-defer-related").await;
    let contract = test_contract(b"rollback_defer_related_contract");
    let key = contract.key();
    let missing_related_id = *test_contract(b"missing_related_contract").key().id();
    let seed_key = test_contract(b"rollback_defer_related_seed").key();
    install_tight_budget(
        &op_manager,
        seed_key,
        1024,
        MIN_DEFAULT_HOSTING_BUDGET_BYTES,
    );
    let wasm_before = op_manager
        .ring
        .disk_usage_stats_for_test()
        .expect("tracker seeded")
        .wasm_bytes;

    let mut executor =
        Executor::new_mock_wasm("t", MockStateStorage::new(), None, Some(op_manager.clone()))
            .await
            .expect("build mock-wasm executor");
    executor.mock_runtime_mut().validate_overrides.insert(
        *key.id(),
        ValidateOverride::RequestRelated(vec![missing_related_id]),
    );

    let outcome = executor
        .upsert_contract_state_deferrable(
            key,
            Either::Left(WrappedState::new(vec![6u8; 16])),
            RelatedContracts::default(),
            Some(contract.clone()),
        )
        .await
        .expect("deferrable upsert must return DeferRelated outcome");
    assert!(
        matches!(outcome, UpsertOutcome::DeferRelated(ref ids) if ids == &[missing_related_id]),
        "expected DeferRelated([{missing_related_id}]), got {outcome:?}"
    );
    assert!(
        !executor
            .mock_runtime_mut()
            .contract_store
            .code_blob_stored(key.code_hash()),
        "DeferRelated must roll back newly written wasm blob"
    );
    assert_eq!(
        op_manager
            .ring
            .disk_usage_stats_for_test()
            .expect("tracker seeded")
            .wasm_bytes,
        wasm_before,
        "DeferRelated must reverse wasm disk-budget charge"
    );
    assert!(
        !executor.init_tracker.is_initializing(&key),
        "DeferRelated must clear init_tracker so resume does not hit PutDuringInit"
    );
    assert!(
        executor
            .state_store
            .get_params(&key)
            .await
            .expect("get_params")
            .is_none(),
        "DeferRelated must not leave an orphan params row"
    );

    // The deferred fetch stores the related contract in this node's own
    // store; validation reads related state from there, never from a map
    // supplied with the request. Resuming after that must succeed cleanly.
    executor
        .upsert_contract_state(
            test_contract(b"missing_related_contract").key(),
            Either::Left(WrappedState::new(vec![0xAAu8; 4])),
            RelatedContracts::default(),
            Some(test_contract(b"missing_related_contract")),
        )
        .await
        .expect("the fetched related contract is stored locally");
    let resumed = executor
        .upsert_contract_state_deferrable(
            key,
            Either::Left(WrappedState::new(vec![6u8; 16])),
            RelatedContracts::default(),
            Some(contract),
        )
        .await
        .expect("resumed PUT with related state must succeed");
    assert!(
        matches!(
            resumed,
            UpsertOutcome::Completed(crate::contract::UpsertResult::Updated(_))
        ),
        "resumed PUT must install state, got {resumed:?}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn v1_reput_failure_on_existing_contract_preserves_live_contract_and_handles_get_error() {
    use super::super::mock_wasm_runtime::ValidateOverride;

    let (op_manager, _guards) = build_op_manager("rollback-reput-existing").await;
    let contract = test_contract(b"rollback_reput_existing_contract");
    let key = contract.key();
    let blob_len = blob_len_of(&contract);
    let initial_state = WrappedState::new(vec![0x11u8; 24]);

    let seed_key = test_contract(b"rollback_reput_existing_seed").key();
    install_tight_budget(
        &op_manager,
        seed_key,
        1024,
        MIN_DEFAULT_HOSTING_BUDGET_BYTES,
    );
    let wasm_before = op_manager
        .ring
        .disk_usage_stats_for_test()
        .expect("tracker seeded")
        .wasm_bytes;

    let storage = MockStateStorage::new();
    let mut executor =
        Executor::new_mock_wasm("t", storage.clone(), None, Some(op_manager.clone()))
            .await
            .expect("build mock-wasm executor");

    executor
        .upsert_contract_state(
            key,
            Either::Left(initial_state.clone()),
            RelatedContracts::default(),
            Some(contract.clone()),
        )
        .await
        .expect("initial PUT must succeed");

    // Case 1: failed re-PUT with Invalid validation must leave live contract intact.
    executor
        .mock_runtime_mut()
        .validate_overrides
        .insert(*key.id(), ValidateOverride::Invalid);
    let invalid_err = executor
        .upsert_contract_state(
            key,
            Either::Left(WrappedState::new(vec![0x22u8; 24])),
            RelatedContracts::default(),
            Some(contract.clone()),
        )
        .await
        .expect_err("invalid re-PUT must fail");
    assert!(
        invalid_err.to_string().to_lowercase().contains("invalid"),
        "expected invalid error, got: {invalid_err}"
    );

    // Case 2: transient state_store.get error on re-PUT must propagate cleanly
    // without classifying the existing contract as new or deleting it.
    // Evict the in-memory state cache so `state_store.get` hits backing storage.
    executor.state_store.cache_invalidator().invalidate(&key);
    storage.fail_next_gets(1);
    let get_err = executor
        .upsert_contract_state(
            key,
            Either::Left(WrappedState::new(vec![0x33u8; 24])),
            RelatedContracts::default(),
            Some(contract.clone()),
        )
        .await
        .expect_err("storage get error must propagate");
    assert!(
        get_err.to_string().contains("Injected failure"),
        "expected injected get error, got: {get_err}"
    );

    // Live contract code, index, charge, params, and stored state must all survive.
    assert!(
        executor
            .mock_runtime_mut()
            .contract_store
            .code_blob_stored(key.code_hash()),
        "failed re-PUT must preserve live contract wasm blob"
    );
    assert_eq!(
        executor
            .mock_runtime_mut()
            .contract_store
            .code_hash_from_id(key.id()),
        Some(*key.code_hash()),
        "failed re-PUT must preserve live contract index entry"
    );
    assert_eq!(
        op_manager
            .ring
            .disk_usage_stats_for_test()
            .expect("tracker seeded")
            .wasm_bytes,
        wasm_before + blob_len,
        "failed re-PUT must preserve live contract wasm disk charge"
    );
    assert_eq!(
        executor
            .state_store
            .get(&key)
            .await
            .expect("live state must remain readable")
            .as_ref(),
        initial_state.as_ref(),
        "failed re-PUT must preserve existing stored state"
    );
    assert!(
        executor
            .state_store
            .get_params(&key)
            .await
            .expect("get_params")
            .is_some(),
        "failed re-PUT must preserve existing stored params"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn v1_put_partial_store_params_and_delete_failure_preserves_code_and_clears_init_tracker() {
    let (op_manager, _guards) = build_op_manager("rollback-delete-fail").await;
    let contract = test_contract(b"rollback_delete_fail_wasm_bytes");
    let key = contract.key();
    let blob_len = blob_len_of(&contract);

    let seed_key = test_contract(b"rollback_delete_fail_seed").key();
    install_tight_budget(
        &op_manager,
        seed_key,
        1024,
        MIN_DEFAULT_HOSTING_BUDGET_BYTES,
    );
    let wasm_before = op_manager
        .ring
        .disk_usage_stats_for_test()
        .expect("tracker seeded")
        .wasm_bytes;

    let storage = MockStateStorage::new();
    // Simulate `store_params` failing after state landed AND `state_store.delete`
    // failing during partial-state cleanup.
    storage.fail_next_store_params(1);
    storage.fail_next_removes(1);

    let mut executor =
        Executor::new_mock_wasm("t", storage.clone(), None, Some(op_manager.clone()))
            .await
            .expect("build mock-wasm executor");

    let err = executor
        .upsert_contract_state(
            key,
            Either::Left(WrappedState::new(vec![0x55; 64])),
            RelatedContracts::default(),
            Some(contract.clone()),
        )
        .await
        .expect_err("PUT must fail when store_params fails");
    assert!(
        err.to_string().contains("store_params"),
        "expected injected store_params failure, got: {err}"
    );

    // Partial state survived because delete failed, so code, index, and wasm
    // disk charge must remain intact (never strand state without code).
    assert!(
        storage.get_stored_state(&key).is_some(),
        "partial state remains when delete fails"
    );
    assert!(
        executor
            .mock_runtime_mut()
            .contract_store
            .code_blob_stored(key.code_hash()),
        "delete failure must keep wasm blob so partial state is not stranded"
    );
    assert_eq!(
        executor
            .mock_runtime_mut()
            .contract_store
            .code_hash_from_id(key.id()),
        Some(*key.code_hash()),
        "delete failure must keep contract index entry"
    );
    assert_eq!(
        op_manager
            .ring
            .disk_usage_stats_for_test()
            .expect("tracker seeded")
            .wasm_bytes,
        wasm_before + blob_len,
        "delete failure must keep wasm disk charge"
    );
    // `init_tracker` must still be cleared so future operations are not blocked.
    assert!(
        !executor.init_tracker.is_initializing(&key),
        "init_tracker must be cleared even when partial-state delete fails"
    );
}

/// A PUT of the state already stored brings back lost code, without counting as
/// a state change. The GET reply path relies on it
/// (`cache_contract_locally` in `operations/get/op_ctx_task.rs`).
#[tokio::test(flavor = "current_thread")]
async fn reput_of_the_stored_state_restores_lost_code() {
    let contract = test_contract(b"reput_restores_lost_code");
    let key = contract.key();
    let state = WrappedState::new(vec![0x11u8; 24]);
    let mut executor = Executor::new_mock_wasm("t", MockStateStorage::new(), None, None)
        .await
        .expect("build mock-wasm executor");
    let put = (Either::Left(state.clone()), Some(contract));
    executor
        .upsert_contract_state(
            key,
            put.0.clone(),
            RelatedContracts::default(),
            put.1.clone(),
        )
        .await
        .expect("initial PUT must succeed");
    executor
        .mock_runtime_mut()
        .contract_store
        .lose_code(key.code_hash());
    let (held, code) = executor.fetch_contract(key, true).await.expect("GET");
    assert_eq!(held.as_ref(), Some(&state), "the state outlives the code");
    assert!(code.is_none(), "the fixture must have lost the code");

    let result = executor
        .upsert_contract_state(key, put.0, RelatedContracts::default(), put.1)
        .await
        .expect("re-PUT must succeed");
    assert!(
        matches!(result, crate::contract::UpsertResult::NoChange),
        "got {result:?}"
    );
    let (held, code) = executor.fetch_contract(key, true).await.expect("GET");
    assert_eq!(held, Some(state));
    assert_eq!(code.map(|code| code.key()), Some(key));
}

// ============================================================================
// Direct `Executor<Runtime>::verify_and_store_contract` rollback tests
// ============================================================================

pub(super) async fn build_real_runtime_executor(
    op_manager: Arc<OpManager>,
) -> (
    Executor<crate::wasm_runtime::Runtime>,
    std::path::PathBuf,
    tempfile::TempDir,
) {
    use crate::wasm_runtime::{ContractStore, DelegateStore, Runtime, SecretsStore, StateStore};

    let temp_dir = crate::util::tests::get_temp_dir();
    let contracts_dir = temp_dir.path().join("contract");
    let db = crate::contract::storages::Storage::new(temp_dir.path())
        .await
        .expect("init ReDb storage");
    let contract_store =
        ContractStore::new(contracts_dir.clone(), 10_000_000, db.clone()).expect("contract_store");
    let delegate_store =
        DelegateStore::new(temp_dir.path().join("delegate"), 10_000_000, db.clone())
            .expect("delegate_store");
    let secrets_store = SecretsStore::new(
        temp_dir.path().join("secrets"),
        Default::default(),
        db.clone(),
    )
    .expect("secrets_store");
    let state_store = StateStore::new(db, 10_000_000).expect("state_store");
    let runtime =
        Runtime::build(contract_store, delegate_store, secrets_store, false).expect("runtime");
    let executor = Executor::new(
        state_store,
        || Ok(()),
        OperationMode::Local,
        runtime,
        Some(op_manager),
    )
    .await
    .expect("build Executor<Runtime>");
    (executor, contracts_dir, temp_dir)
}

pub(super) async fn load_valid_test_contract(params: Parameters<'static>) -> ContractContainer {
    tokio::task::spawn_blocking(move || {
        crate::test_utils::load_contract("test-contract-mock-aligned", params)
    })
    .await
    .expect("join contract compile")
    .expect("compile test-contract-mock-aligned")
}

#[tokio::test]
async fn verify_and_store_contract_rolls_back_wasm_and_charge_on_validation_failure() {
    let (op_manager, _guards) = build_op_manager("vas-validation-fail").await;
    let seed_key = test_contract(b"vas_validation_fail_seed").key();
    install_tight_budget(
        &op_manager,
        seed_key,
        1024,
        MIN_DEFAULT_HOSTING_BUDGET_BYTES,
    );
    let wasm_before = op_manager
        .ring
        .disk_usage_stats_for_test()
        .expect("tracker seeded")
        .wasm_bytes;

    let (mut executor, _contracts_dir, _temp) =
        build_real_runtime_executor(op_manager.clone()).await;

    // Non-WASM bytes pass `store_contract` identity verification but fail in
    // WASM validation inside `verify_and_store_contract`.
    let contract = test_contract(b"vas_uncompilable_wasm_payload");
    let key = contract.key();

    executor
        .verify_and_store_contract(
            WrappedState::new(vec![1u8; 32]),
            contract,
            RelatedContracts::default(),
        )
        .await
        .expect_err("non-WASM contract must fail validation");

    assert!(
        !executor
            .runtime
            .contract_store
            .code_blob_stored(key.code_hash()),
        "verify_and_store_contract must remove wasm blob on validation failure"
    );
    assert_eq!(
        executor.runtime.contract_store.code_hash_from_id(key.id()),
        None,
        "verify_and_store_contract must remove index entry on validation failure"
    );
    assert_eq!(
        op_manager
            .ring
            .disk_usage_stats_for_test()
            .expect("tracker seeded")
            .wasm_bytes,
        wasm_before,
        "verify_and_store_contract must reverse wasm disk charge on validation failure"
    );
}

#[tokio::test]
async fn verify_and_store_contract_rolls_back_on_budget_and_preserves_hosted_and_shared() {
    let (op_manager, _guards) = build_op_manager("vas-budget-and-preserve").await;
    let contract1 = load_valid_test_contract(Parameters::from(vec![1u8; 8])).await;
    let contract2 = load_valid_test_contract(Parameters::from(vec![2u8; 8])).await;
    let key1 = contract1.key();
    let key2 = contract2.key();
    assert_eq!(
        key1.code_hash(),
        key2.code_hash(),
        "fixture instances must share code_hash"
    );
    let blob_len = blob_len_of(&contract1);

    let (mut executor, contracts_dir, _temp) =
        build_real_runtime_executor(op_manager.clone()).await;

    // 1. Tight budget: fits wasm blob, rejects 256 KiB state after validation.
    let budget = MIN_DEFAULT_HOSTING_BUDGET_BYTES;
    let state_over = 256 * 1024usize;
    let headroom = new_code_charge(blob_len) + 64 * 1024;
    let seed_size = budget - headroom;
    let seed_key = test_contract(b"vas_budget_seed").key();
    install_tight_budget(&op_manager, seed_key, seed_size, budget);
    let wasm_before = op_manager
        .ring
        .disk_usage_stats_for_test()
        .expect("tracker seeded")
        .wasm_bytes;

    executor
        .verify_and_store_contract(
            WrappedState::new(vec![0xAA; state_over]),
            contract1.clone(),
            RelatedContracts::default(),
        )
        .await
        .expect_err("over-budget state must be rejected");

    assert!(
        !executor
            .runtime
            .contract_store
            .code_blob_stored(key1.code_hash()),
        "new-contract budget rejection must remove wasm blob"
    );
    assert_eq!(
        executor.runtime.contract_store.code_hash_from_id(key1.id()),
        None,
        "new-contract budget rejection must remove index entry"
    );
    assert_eq!(
        op_manager
            .ring
            .disk_usage_stats_for_test()
            .expect("tracker seeded")
            .wasm_bytes,
        wasm_before,
        "new-contract budget rejection must reverse wasm charge"
    );

    // The code compiled, so its module stays charged until a disk walk
    // measures the compile cache. The next attempts to store it reuse the
    // module, so they fit without charging it again.
    let admits = |compiled| {
        let verdict = op_manager
            .ring
            .admit_wasm_write(blob_len as usize, compiled);
        verdict.is_ok()
    };
    assert!(!admits(false));
    assert!(admits(true));

    // 2. Stale index without blob on disk (`is_new_contract && !code_already_stored
    //    && instance_already_indexed`): over-budget failure must still remove the
    //    newly written blob and reverse its wasm charge.
    executor
        .runtime
        .contract_store
        .store_contract(contract1.clone())
        .expect("seed contract1");
    let wasm_file = contracts_dir
        .join(key1.code_hash().encode())
        .with_extension("wasm");
    std::fs::remove_file(&wasm_file).expect("remove blob to construct stale index");
    assert!(
        !executor
            .runtime
            .contract_store
            .code_blob_stored(key1.code_hash())
    );
    assert_eq!(
        executor.runtime.contract_store.code_hash_from_id(key1.id()),
        Some(*key1.code_hash())
    );

    executor
        .verify_and_store_contract(
            WrappedState::new(vec![0xBB; state_over]),
            contract1.clone(),
            RelatedContracts::default(),
        )
        .await
        .expect_err("stale-index over-budget state must be rejected");

    assert!(
        !executor
            .runtime
            .contract_store
            .code_blob_stored(key1.code_hash()),
        "stale-index rollback must remove newly written wasm blob"
    );
    assert_eq!(
        executor.runtime.contract_store.code_hash_from_id(key1.id()),
        None,
        "stale-index rollback must remove stale index entry"
    );
    assert_eq!(
        op_manager
            .ring
            .disk_usage_stats_for_test()
            .expect("tracker seeded")
            .wasm_bytes,
        wasm_before,
        "stale-index rollback must reverse newly charged wasm bytes"
    );

    // 3. Admit contract1 with a small state under budget.
    let small_state = WrappedState::new(vec![0x11; 64]);
    executor
        .verify_and_store_contract(
            small_state.clone(),
            contract1.clone(),
            RelatedContracts::default(),
        )
        .await
        .expect("under-budget contract1 must succeed");
    assert!(
        executor
            .runtime
            .contract_store
            .code_blob_stored(key1.code_hash())
    );
    assert_eq!(
        op_manager
            .ring
            .disk_usage_stats_for_test()
            .expect("tracker seeded")
            .wasm_bytes,
        wasm_before + blob_len
    );

    // 4. Re-PUT failure on already-hosted contract1 (over budget) must NOT delete
    //    its live code blob, index, stored state, or wasm charge.
    executor
        .verify_and_store_contract(
            WrappedState::new(vec![0xCC; state_over]),
            contract1.clone(),
            RelatedContracts::default(),
        )
        .await
        .expect_err("over-budget re-PUT on hosted contract1 must fail");

    assert!(
        executor
            .runtime
            .contract_store
            .code_blob_stored(key1.code_hash()),
        "failed re-PUT must preserve hosted wasm blob"
    );
    assert_eq!(
        executor.runtime.contract_store.code_hash_from_id(key1.id()),
        Some(*key1.code_hash()),
        "failed re-PUT must preserve hosted index entry"
    );
    assert_eq!(
        op_manager
            .ring
            .disk_usage_stats_for_test()
            .expect("tracker seeded")
            .wasm_bytes,
        wasm_before + blob_len,
        "failed re-PUT must preserve hosted wasm charge"
    );
    assert_eq!(
        executor
            .state_store
            .get(&key1)
            .await
            .expect("hosted state must remain readable")
            .as_ref(),
        small_state.as_ref()
    );

    // 5. Failed second instance sharing contract1's code must remove key2's index
    //    while keeping key1's index, the shared wasm blob, and wasm charge.
    executor
        .verify_and_store_contract(
            WrappedState::new(vec![0xDD; state_over]),
            contract2,
            RelatedContracts::default(),
        )
        .await
        .expect_err("over-budget second instance must fail");

    assert_eq!(
        executor.runtime.contract_store.code_hash_from_id(key2.id()),
        None,
        "failed second instance must remove its own index entry"
    );
    assert_eq!(
        executor.runtime.contract_store.code_hash_from_id(key1.id()),
        Some(*key1.code_hash()),
        "failed second instance must preserve first instance's index"
    );
    assert!(
        executor
            .runtime
            .contract_store
            .code_blob_stored(key1.code_hash()),
        "failed second instance must preserve shared wasm blob"
    );
    assert_eq!(
        op_manager
            .ring
            .disk_usage_stats_for_test()
            .expect("tracker seeded")
            .wasm_bytes,
        wasm_before + blob_len,
        "failed second instance must preserve shared wasm disk charge"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn executor_rejects_oversized_delta_and_drops_oversized_queued_replays_at_boundary() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    use crate::contract::executor::init_tracker::QueuedOperation;
    use crate::contract::executor::mock_wasm_runtime::UpdateOverride;
    use crate::wasm_runtime::MAX_STATE_SIZE;
    use freenet_stdlib::prelude::{Parameters, StateDelta};

    let mut executor = Executor::new_mock_wasm(
        "oversized-delta-boundary",
        MockStateStorage::new(),
        None,
        None,
    )
    .await
    .expect("build mock-wasm executor");

    let contract = test_contract(b"oversized_delta_boundary_contract");
    let key = contract.key();
    let initial = WrappedState::new(b"initial".to_vec());
    executor
        .upsert_contract_state(
            key,
            Either::Left(initial.clone()),
            RelatedContracts::default(),
            Some(contract),
        )
        .await
        .expect("install initial contract state");

    // Count every WASM `update_state` call so each oversized check proves the
    // pre-WASM guard fired rather than falling through to `commit_state_update`.
    let wasm_calls = Arc::new(AtomicU64::new(0));
    executor
        .mock_runtime_mut()
        .update_overrides
        .insert(*key.id(), UpdateOverride::NonIdempotent(wasm_calls.clone()));

    // 1. `upsert_contract_state` Either::Right(delta): MAX_STATE_SIZE + 1 rejected before WASM.
    let err = executor
        .upsert_contract_state(
            key,
            Either::Right(StateDelta::from(vec![0xAA; MAX_STATE_SIZE + 1])),
            RelatedContracts::default(),
            None,
        )
        .await
        .expect_err("delta of MAX_STATE_SIZE + 1 must be rejected");
    assert!(
        err.to_string().contains("delta size")
            && err.to_string().contains("exceeds maximum allowed"),
        "oversized delta error must come from pre-WASM delta guard, got: {err}"
    );
    assert_eq!(
        wasm_calls.load(Ordering::SeqCst),
        0,
        "oversized delta must be rejected before invoking WASM update_state"
    );
    assert_eq!(
        executor
            .state_store
            .get(&key)
            .await
            .expect("read stored state")
            .as_ref(),
        initial.as_ref(),
        "rejected oversized delta must leave stored state untouched"
    );

    // 2. Exact boundary: delta of MAX_STATE_SIZE passes the pre-WASM guard and invokes WASM.
    executor
        .upsert_contract_state(
            key,
            Either::Right(StateDelta::from(vec![0xBB; MAX_STATE_SIZE])),
            RelatedContracts::default(),
            None,
        )
        .await
        .expect("delta of exact MAX_STATE_SIZE must pass pre-WASM guard");
    let calls_after_step2 = wasm_calls.load(Ordering::SeqCst);
    assert_eq!(
        calls_after_step2, 1,
        "exact MAX_STATE_SIZE delta must reach WASM update_state once"
    );

    // 3. `replay_queued_ops`: oversized queued state (MAX_STATE_SIZE + 1) and
    //    oversized queued delta (MAX_STATE_SIZE + 1) are both dropped BEFORE WASM.
    let params = Parameters::from(vec![]);
    let mut installed = WrappedState::new(b"replay-base".to_vec());
    let committed_over = executor
        .replay_queued_ops(
            key,
            &params,
            &mut installed,
            vec![
                QueuedOperation {
                    update: Either::Left(WrappedState::new(vec![0xCC; MAX_STATE_SIZE + 1])),
                    related_contracts: RelatedContracts::default(),
                    queued_at_nanos: 0,
                },
                QueuedOperation {
                    update: Either::Right(StateDelta::from(vec![0xDD; MAX_STATE_SIZE + 1])),
                    related_contracts: RelatedContracts::default(),
                    queued_at_nanos: 0,
                },
            ],
            0,
        )
        .await;
    assert!(
        !committed_over,
        "oversized queued state and delta must both be dropped"
    );
    assert_eq!(
        wasm_calls.load(Ordering::SeqCst),
        calls_after_step2,
        "oversized queued state and delta must be dropped before invoking WASM"
    );
    assert_eq!(installed.as_ref(), b"replay-base");

    // 4. Exact boundary in `replay_queued_ops`: leading oversized op is skipped
    //    pre-WASM while exact MAX_STATE_SIZE state and delta invoke WASM and commit.
    let committed_boundary_state = executor
        .replay_queued_ops(
            key,
            &params,
            &mut installed,
            vec![
                QueuedOperation {
                    update: Either::Left(WrappedState::new(vec![0xEE; MAX_STATE_SIZE + 1])),
                    related_contracts: RelatedContracts::default(),
                    queued_at_nanos: 0,
                },
                QueuedOperation {
                    update: Either::Left(WrappedState::new(vec![0xE1; MAX_STATE_SIZE])),
                    related_contracts: RelatedContracts::default(),
                    queued_at_nanos: 0,
                },
            ],
            0,
        )
        .await;
    assert!(
        committed_boundary_state,
        "exact MAX_STATE_SIZE queued state must pass replay guard and commit after dropped op"
    );
    assert_eq!(
        wasm_calls.load(Ordering::SeqCst),
        calls_after_step2 + 1,
        "leading oversized queued state must be skipped pre-WASM while exact MAX_STATE_SIZE runs once"
    );
    assert_eq!(installed.as_ref().len(), MAX_STATE_SIZE);

    let committed_boundary_delta = executor
        .replay_queued_ops(
            key,
            &params,
            &mut installed,
            vec![QueuedOperation {
                update: Either::Right(StateDelta::from(vec![0xE2; MAX_STATE_SIZE])),
                related_contracts: RelatedContracts::default(),
                queued_at_nanos: 0,
            }],
            0,
        )
        .await;
    assert!(
        committed_boundary_delta,
        "exact MAX_STATE_SIZE queued delta must pass replay guard and commit"
    );
    assert_eq!(
        wasm_calls.load(Ordering::SeqCst),
        calls_after_step2 + 2,
        "exact MAX_STATE_SIZE queued delta must invoke WASM once"
    );
}

/// #4868: a growing UPDATE through the real executor reaches the disk gate's
/// refusal path, so the refusal is counted. The gate's own arithmetic is
/// tested in `ring/hosting/disk_usage.rs`.
#[tokio::test(flavor = "current_thread")]
async fn v1_growing_update_over_budget_is_refused_and_counted() {
    let (op_manager, _guards) = build_op_manager("disk-budget-update-refused").await;

    let contract = test_contract(b"disk_budget_update_refused_contract");
    let key = contract.key();
    let seed_key = test_contract(b"disk_budget_update_refused_seed").key();
    let budget = MIN_DEFAULT_HOSTING_BUDGET_BYTES;
    // Room for the code blob and a small state, not for a 64 KiB one.
    let blob_len = blob_len_of(&contract);
    let seed_size = budget - new_code_charge(blob_len) - 4096;
    install_tight_budget(&op_manager, seed_key, seed_size, budget);

    let mut executor =
        Executor::new_mock_wasm("t", MockStateStorage::new(), None, Some(op_manager.clone()))
            .await
            .expect("build mock-wasm executor");
    executor
        .upsert_contract_state(
            key,
            Either::Left(WrappedState::new(vec![1u8; 32])),
            RelatedContracts::default(),
            Some(contract.clone()),
        )
        .await
        .expect("a small initial state fits");
    assert_eq!(
        op_manager
            .ring
            .otel_unified_hosting_snapshot()
            .refused_growth
            .total,
        0
    );

    let grown = executor
        .upsert_contract_state(
            key,
            Either::Left(WrappedState::new(vec![2u8; 64 * 1024])),
            RelatedContracts::default(),
            None,
        )
        .await;
    assert!(
        grown.is_err(),
        "growth past the budget is refused: {grown:?}"
    );
    let counted = op_manager.ring.otel_unified_hosting_snapshot();
    assert_eq!(
        counted.refused_growth.total, 1,
        "the executor's UPDATE path reaches the counted refusal"
    );
    assert_eq!(
        counted.refused_growth.hosted, 0,
        "this contract is not in the hosting cache, so it is not counted as hosted"
    );

    // A shrinking UPDATE is admitted and not counted, so the count does not
    // measure every gate call.
    executor
        .upsert_contract_state(
            key,
            Either::Left(WrappedState::new(vec![3u8; 16])),
            RelatedContracts::default(),
            None,
        )
        .await
        .expect("a shrinking update is admitted");
    assert_eq!(
        op_manager
            .ring
            .otel_unified_hosting_snapshot()
            .refused_growth
            .total,
        1
    );

    // Every refusal counts, repeats included.
    let again = executor
        .upsert_contract_state(
            key,
            Either::Left(WrappedState::new(vec![4u8; 64 * 1024])),
            RelatedContracts::default(),
            None,
        )
        .await;
    assert!(again.is_err(), "still over budget: {again:?}");
    assert_eq!(
        op_manager
            .ring
            .otel_unified_hosting_snapshot()
            .refused_growth
            .total,
        2
    );
}

/// Code that does not compile must not stay charged for a compiled module.
#[tokio::test]
async fn code_that_does_not_compile_leaves_no_charge() {
    let (op_manager, _guards) = build_op_manager("disk-budget-junk-code").await;
    let junk = test_contract(b"this is not a WASM module");
    let blob_len = blob_len_of(&junk);
    let budget = MIN_DEFAULT_HOSTING_BUDGET_BYTES;
    install_tight_budget(
        &op_manager,
        test_contract(b"disk_budget_junk_seed").key(),
        budget - new_code_charge(blob_len),
        budget,
    );
    let (mut executor, _contracts_dir, _temp) =
        build_real_runtime_executor(op_manager.clone()).await;
    assert!(
        op_manager
            .ring
            .admit_wasm_write(blob_len as usize, false)
            .is_ok()
    );
    executor
        .verify_and_store_contract(
            WrappedState::new(Vec::new()),
            junk,
            RelatedContracts::default(),
        )
        .await
        .expect_err("junk code must be rejected");
    assert!(
        op_manager
            .ring
            .admit_wasm_write(blob_len as usize, false)
            .is_ok()
    );
}

/// A node knows its disk use and bounds writes by it as soon as its contract
/// handler is built, which is before it takes requests.
#[tokio::test(flavor = "multi_thread")]
async fn a_started_node_bounds_disk_writes_before_its_first_sweep() {
    use crate::contract::handler::{ContractHandler, NetworkContractHandler};

    let (op_manager, _guards) = build_op_manager("disk-budget-startup").await;
    let config = ConfigArgs {
        id: Some("disk-budget-startup-store".to_string()),
        mode: Some(OperationMode::Local),
        ..Default::default()
    }
    .build()
    .await
    .expect("build Config");
    let (_send, handler_half, _wait) = crate::contract::contract_handler_channel();
    let _handler =
        NetworkContractHandler::build(handler_half, op_manager.clone(), Arc::new(config))
            .await
            .expect("build contract handler");

    assert!(op_manager.ring.disk_usage_stats_for_test().is_some());
    assert!(op_manager.ring.admit_wasm_write(1024, false).is_ok());
    assert!(op_manager.ring.admit_wasm_write(1 << 50, false).is_err());
}
