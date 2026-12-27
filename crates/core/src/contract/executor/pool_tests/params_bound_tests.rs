//! Contract parameter size bound and parameter disk accounting at the executor
//! store chokepoint (`bridged_upsert_contract_state`).
//!
//! Every path that stores a contract this node does not yet hold reaches this
//! chokepoint: the PUT store, GET-reply caching (`PutQuery` with
//! `PutOrigin::GetCacheWrite`) and the related-contract fetch. So these tests
//! cover the GET-reply cache path as well as the PUT path. They run the real
//! `executor_impl.rs` code through `Executor<MockWasmRuntime, MockStateStorage>`
//! with a real `OpManager`, so the disk tracker is the production one.

use either::Either;
use freenet_stdlib::prelude::*;
use std::sync::Arc;

use crate::contract::executor::{ContractExecutor, Executor};
use crate::ring::MIN_DEFAULT_HOSTING_BUDGET_BYTES;
use crate::wasm_runtime::{MAX_PARAMETERS_SIZE, MockStateStorage, StateStorage};

use super::disk_budget_gate_tests::{
    build_op_manager, build_real_runtime_executor, install_tight_budget, load_valid_test_contract,
};

fn contract_with_params(code: &[u8], params_len: usize) -> ContractContainer {
    ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
        Arc::new(ContractCode::from(code.to_vec())),
        Parameters::from(vec![5u8; params_len]),
    )))
}

fn params_bytes(op_manager: &crate::node::OpManager) -> u64 {
    op_manager
        .ring
        .disk_usage_stats_for_test()
        .expect("tracker seeded")
        .params_bytes
}

/// A new contract whose parameters are one byte over the limit is refused
/// before its code, state or parameters are stored, and charges nothing.
#[tokio::test(flavor = "current_thread")]
async fn new_contract_with_oversized_params_is_rejected_before_storing() {
    let (op_manager, _guards) = build_op_manager("params-bound-reject").await;
    let seed = contract_with_params(b"params-bound-reject-seed", 0).key();
    install_tight_budget(&op_manager, seed, 1_000, MIN_DEFAULT_HOSTING_BUDGET_BYTES);
    let before = op_manager.ring.disk_usage_stats_for_test().expect("seeded");

    let storage = MockStateStorage::new();
    let mut executor =
        Executor::new_mock_wasm("t", storage.clone(), None, Some(op_manager.clone()))
            .await
            .expect("build executor");
    let contract = contract_with_params(b"params-bound-reject", MAX_PARAMETERS_SIZE + 1);
    let key = contract.key();

    let result = executor
        .upsert_contract_state(
            key,
            Either::Left(WrappedState::new(vec![1u8; 32])),
            RelatedContracts::default(),
            Some(contract),
        )
        .await;
    let err = result.expect_err("oversized params for a new contract must be rejected");
    // A request error (the client is told why, the node carries on). The
    // state store's own check behind this one would also refuse, but as an
    // internal storage error after the code was written and rolled back.
    assert!(err.is_request(), "must be a request error, got: {err}");
    let msg = err.to_string();
    assert!(
        msg.contains("parameters are") && msg.contains("limit"),
        "rejection must name the parameter limit, got: {msg}"
    );

    assert_eq!(storage.get(&key).await.unwrap(), None, "no state stored");
    assert_eq!(
        storage.get_params(&key).await.unwrap(),
        None,
        "no params stored"
    );
    let after = op_manager.ring.disk_usage_stats_for_test().expect("seeded");
    assert_eq!(after.wasm_bytes, before.wasm_bytes, "no wasm charged");
    assert_eq!(after.params_bytes, 0, "no params charged");
    assert_eq!(after.total_bytes, before.total_bytes);
}

/// Parameters of exactly the limit are stored, charged to the disk accounting
/// on admission, and released when the contract's storage is reclaimed.
#[tokio::test(flavor = "current_thread")]
async fn params_at_the_limit_are_admitted_charged_and_released_on_removal() {
    let (op_manager, _guards) = build_op_manager("params-bound-at-limit").await;
    let seed = contract_with_params(b"params-bound-at-limit-seed", 0).key();
    install_tight_budget(&op_manager, seed, 1_000, MIN_DEFAULT_HOSTING_BUDGET_BYTES);
    let total_before = op_manager
        .ring
        .disk_usage_stats_for_test()
        .expect("seeded")
        .total_bytes;

    let storage = MockStateStorage::new();
    let mut executor =
        Executor::new_mock_wasm("t", storage.clone(), None, Some(op_manager.clone()))
            .await
            .expect("build executor");
    let contract = contract_with_params(b"params-bound-at-limit", MAX_PARAMETERS_SIZE);
    let key = contract.key();
    let blob_len = contract.data().len() as u64;
    let state = WrappedState::new(vec![1u8; 32]);

    executor
        .upsert_contract_state(
            key,
            Either::Left(state.clone()),
            RelatedContracts::default(),
            Some(contract),
        )
        .await
        .expect("params at exactly the limit must be accepted");

    assert_eq!(
        storage.get_params(&key).await.unwrap().map(|p| p.size()),
        Some(MAX_PARAMETERS_SIZE)
    );
    assert_eq!(params_bytes(&op_manager), MAX_PARAMETERS_SIZE as u64);
    assert_eq!(
        op_manager
            .ring
            .disk_usage_stats_for_test()
            .expect("seeded")
            .total_bytes,
        total_before + blob_len + state.size() as u64 + MAX_PARAMETERS_SIZE as u64,
        "the aggregate includes the parameters"
    );

    // Reclamation releases state and parameters together.
    op_manager.ring.record_state_removed(&key);
    assert_eq!(
        params_bytes(&op_manager),
        0,
        "params released with the state"
    );
}

/// The admission gate charges parameters: a new contract that fits the disk
/// budget on its wasm and state alone is refused when its parameters push the
/// aggregate over.
#[tokio::test(flavor = "current_thread")]
async fn new_contract_admission_charges_params_against_the_disk_budget() {
    let (op_manager, _guards) = build_op_manager("params-bound-budget").await;
    let contract = contract_with_params(b"params-bound-budget", 64 * 1024);
    let key = contract.key();
    let blob_len = contract.data().len() as u64;
    let state = WrappedState::new(vec![1u8; 32]);
    let state_len = state.size() as u64;
    let params_len = 64 * 1024u64;

    // Room for the wasm and the state plus half the parameters.
    let budget = MIN_DEFAULT_HOSTING_BUDGET_BYTES;
    let seed_bytes = budget - blob_len - state_len - params_len / 2;
    let seed = contract_with_params(b"params-bound-budget-seed", 0).key();
    install_tight_budget(&op_manager, seed, seed_bytes, budget);

    let storage = MockStateStorage::new();
    let mut executor =
        Executor::new_mock_wasm("t", storage.clone(), None, Some(op_manager.clone()))
            .await
            .expect("build executor");
    let err = executor
        .upsert_contract_state(
            key,
            Either::Left(state),
            RelatedContracts::default(),
            Some(contract),
        )
        .await
        .expect_err("parameters must count against the disk budget");
    assert!(
        err.to_string().to_lowercase().contains("disk budget"),
        "rejection must cite the disk budget, got: {err}"
    );
    assert_eq!(storage.get(&key).await.unwrap(), None);
    assert_eq!(params_bytes(&op_manager), 0);
}

/// Rolling upgrade: a contract whose oversized parameters were stored before
/// the bound existed (written straight to the backend) is still served and
/// still accepts state updates, including one that carries its code.
#[tokio::test(flavor = "current_thread")]
async fn legacy_contract_with_oversized_params_is_still_served_and_updated() {
    let (op_manager, _guards) = build_op_manager("params-bound-legacy").await;
    let contract = contract_with_params(b"params-bound-legacy", MAX_PARAMETERS_SIZE * 2);
    let key = contract.key();

    let storage = MockStateStorage::new();
    storage
        .store(key, WrappedState::new(vec![1u8; 32]))
        .await
        .unwrap();
    storage.store_params(key, contract.params()).await.unwrap();

    let mut executor =
        Executor::new_mock_wasm("t", storage.clone(), None, Some(op_manager.clone()))
            .await
            .expect("build executor");

    let (served, _) = executor
        .fetch_contract(key, false)
        .await
        .expect("legacy contract must load");
    assert_eq!(
        served.map(|s| s.as_ref().to_vec()),
        Some(vec![1u8; 32]),
        "legacy contract must be served"
    );

    executor
        .upsert_contract_state(
            key,
            Either::Left(WrappedState::new(vec![2u8; 32])),
            RelatedContracts::default(),
            Some(contract),
        )
        .await
        .expect("an update of an already-stored contract must not be bounded");
    assert_eq!(
        storage.get_params(&key).await.unwrap().map(|p| p.size()),
        Some(MAX_PARAMETERS_SIZE * 2),
        "stored params are untouched"
    );
}

/// `Executor<Runtime>::verify_and_store_contract` (the local-mode PUT store)
/// refuses a new contract with oversized parameters before storing its code.
#[tokio::test]
async fn verify_and_store_rejects_oversized_params_before_storing_code() {
    let (op_manager, _guards) = build_op_manager("params-bound-vas-reject").await;
    let seed = contract_with_params(b"params-bound-vas-reject-seed", 0).key();
    install_tight_budget(&op_manager, seed, 1_000, MIN_DEFAULT_HOSTING_BUDGET_BYTES);
    let (mut executor, _dir, _temp) = build_real_runtime_executor(op_manager.clone()).await;
    let contract =
        load_valid_test_contract(Parameters::from(vec![8u8; MAX_PARAMETERS_SIZE + 1])).await;
    let key = contract.key();

    let err = executor
        .verify_and_store_contract(
            WrappedState::new(vec![1u8; 32]),
            contract,
            RelatedContracts::default(),
        )
        .await
        .expect_err("oversized params must be rejected");
    assert!(err.is_request(), "must be a request error, got: {err}");
    assert!(err.to_string().contains("parameters are"), "got: {err}");
    assert!(
        !executor
            .runtime
            .contract_store
            .code_blob_stored(key.code_hash()),
        "no code is stored for a refused contract"
    );
    assert_eq!(params_bytes(&op_manager), 0);
}

/// Positive control for the local-mode store: parameters at exactly the limit
/// are stored and charged.
#[tokio::test]
async fn verify_and_store_accepts_and_charges_params_at_the_limit() {
    let (op_manager, _guards) = build_op_manager("params-bound-vas-at").await;
    let seed = contract_with_params(b"params-bound-vas-at-seed", 0).key();
    install_tight_budget(&op_manager, seed, 1_000, MIN_DEFAULT_HOSTING_BUDGET_BYTES);
    let (mut executor, _dir, _temp) = build_real_runtime_executor(op_manager.clone()).await;
    let contract = load_valid_test_contract(Parameters::from(vec![8u8; MAX_PARAMETERS_SIZE])).await;

    executor
        .verify_and_store_contract(
            WrappedState::new(vec![1u8; 32]),
            contract,
            RelatedContracts::default(),
        )
        .await
        .expect("params at the limit must be accepted");
    assert_eq!(params_bytes(&op_manager), MAX_PARAMETERS_SIZE as u64);
}

/// A held contract whose parameters are written again by a PUT that carries its
/// container (`ensure_params`, mock-runtime upsert path) has them charged to
/// the disk accounting. The tracker figure is zeroed first to stand for a
/// params row that was missing when the contract was loaded.
#[tokio::test(flavor = "current_thread")]
async fn ensure_params_on_a_held_contract_is_charged_in_the_upsert() {
    let (op_manager, _guards) = build_op_manager("params-bound-ensure-upsert").await;
    let seed = contract_with_params(b"params-bound-ensure-upsert-seed", 0).key();
    install_tight_budget(&op_manager, seed, 1_000, MIN_DEFAULT_HOSTING_BUDGET_BYTES);
    let storage = MockStateStorage::new();
    let mut executor =
        Executor::new_mock_wasm("t", storage.clone(), None, Some(op_manager.clone()))
            .await
            .expect("build executor");
    let contract = contract_with_params(b"params-bound-ensure-upsert", 1_000);
    let key = contract.key();

    executor
        .upsert_contract_state(
            key,
            Either::Left(WrappedState::new(vec![1u8; 32])),
            RelatedContracts::default(),
            Some(contract.clone()),
        )
        .await
        .expect("first store");
    assert_eq!(params_bytes(&op_manager), 1_000);
    op_manager.ring.record_params_write(&key, 0);
    assert_eq!(params_bytes(&op_manager), 0);

    executor
        .upsert_contract_state(
            key,
            Either::Left(WrappedState::new(vec![2u8; 32])),
            RelatedContracts::default(),
            Some(contract),
        )
        .await
        .expect("update of a held contract");
    assert_eq!(
        params_bytes(&op_manager),
        1_000,
        "the params written for a held contract are charged"
    );
}

/// The same for the local-mode PUT (`perform_contract_put`): a re-PUT of a
/// held contract rewrites its parameters and charges them.
#[tokio::test]
async fn ensure_params_on_a_held_contract_is_charged_in_the_local_put() {
    use freenet_stdlib::client_api::ContractRequest;

    let (op_manager, _guards) = build_op_manager("params-bound-ensure-local").await;
    let seed = contract_with_params(b"params-bound-ensure-local-seed", 0).key();
    install_tight_budget(&op_manager, seed, 1_000, MIN_DEFAULT_HOSTING_BUDGET_BYTES);
    let (mut executor, _dir, _temp) = build_real_runtime_executor(op_manager.clone()).await;
    let contract = load_valid_test_contract(Parameters::from(vec![8u8; 1_000])).await;
    let key = contract.key();
    let put = |state: u8| ContractRequest::Put {
        contract: contract.clone(),
        state: WrappedState::new(vec![state; 32]),
        related_contracts: RelatedContracts::default(),
        subscribe: false,
        blocking_subscribe: false,
    };

    executor
        .contract_requests(put(1), crate::client_events::ClientId::FIRST, None, None)
        .await
        .expect("first PUT");
    assert_eq!(params_bytes(&op_manager), 1_000);
    op_manager.ring.record_params_write(&key, 0);
    assert_eq!(params_bytes(&op_manager), 0);

    executor
        .contract_requests(put(2), crate::client_events::ClientId::FIRST, None, None)
        .await
        .expect("PUT of a held contract");
    assert_eq!(
        params_bytes(&op_manager),
        1_000,
        "the params written for a held contract are charged"
    );
}

/// A contract with empty parameters is stored and charges no parameter bytes.
#[tokio::test(flavor = "current_thread")]
async fn empty_params_are_admitted_and_charge_nothing() {
    let (op_manager, _guards) = build_op_manager("params-bound-empty").await;
    let seed = contract_with_params(b"params-bound-empty-seed", 0).key();
    install_tight_budget(&op_manager, seed, 1_000, MIN_DEFAULT_HOSTING_BUDGET_BYTES);
    let storage = MockStateStorage::new();
    let mut executor =
        Executor::new_mock_wasm("t", storage.clone(), None, Some(op_manager.clone()))
            .await
            .expect("build executor");
    let contract = contract_with_params(b"params-bound-empty", 0);
    let key = contract.key();

    executor
        .upsert_contract_state(
            key,
            Either::Left(WrappedState::new(vec![1u8; 32])),
            RelatedContracts::default(),
            Some(contract),
        )
        .await
        .expect("empty params must be accepted");
    assert!(storage.get(&key).await.unwrap().is_some(), "state stored");
    assert_eq!(params_bytes(&op_manager), 0);
}
