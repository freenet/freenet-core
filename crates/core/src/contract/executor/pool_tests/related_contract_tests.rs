//! Tests for the related contracts mechanism (depth=1).
//!
//! These tests exercise the `fetch_related_for_validation` helper and the
//! code paths that use it: PUT with new contract, PUT with existing contract
//! (merge), and validation after update.
//!
//! The `ValidateOverride` mechanism in `MockWasmRuntime` allows configuring
//! per-contract validation behavior without WASM.

use either::Either;
use freenet_stdlib::prelude::*;
use std::sync::Arc;

use crate::contract::executor::mock_wasm_runtime::{MockWasmRuntime, ValidateOverride};
use crate::contract::executor::{ContractExecutor, Executor, UpsertOutcome, UpsertResult};
use crate::wasm_runtime::MockStateStorage;

/// Create a MockWasmRuntime executor.
async fn create_executor() -> Executor<MockWasmRuntime, MockStateStorage> {
    let storage = MockStateStorage::new();
    Executor::new_mock_wasm("related_test", storage, None, None)
        .await
        .expect("create MockWasmRuntime executor")
}

/// Create a contract with the given code bytes and empty params.
fn make_contract(code_bytes: &[u8]) -> ContractContainer {
    let code = ContractCode::from(code_bytes.to_vec());
    let params = Parameters::from(vec![]);
    ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
        Arc::new(code),
        params,
    )))
}

// =========================================================================
// Test: PUT a "gated" contract succeeds when gate exists locally
// =========================================================================

#[tokio::test(flavor = "current_thread")]
async fn test_put_with_related_succeeds() {
    let mut executor = create_executor().await;

    // First, PUT the "gate" contract (no overrides, validates as Valid)
    let gate_contract = make_contract(b"gate_code");
    let gate_key = gate_contract.key();
    let gate_state = WrappedState::new(br#"{"open": true}"#.to_vec());

    let result = executor
        .upsert_contract_state(
            gate_key,
            Either::Left(gate_state.clone()),
            RelatedContracts::default(),
            Some(gate_contract),
        )
        .await;
    assert!(result.is_ok(), "gate contract PUT should succeed");

    // Now PUT the "gated" contract that requests the gate's state
    let gated_contract = make_contract(b"gated_code");
    let gated_key = gated_contract.key();
    let gated_state = WrappedState::new(br#"{"count": 0}"#.to_vec());

    // Configure: gated contract requests gate's state on first validation
    executor.runtime.validate_overrides.insert(
        *gated_key.id(),
        ValidateOverride::RequestRelated(vec![*gate_key.id()]),
    );

    let result = executor
        .upsert_contract_state(
            gated_key,
            Either::Left(gated_state),
            RelatedContracts::default(),
            Some(gated_contract),
        )
        .await;
    assert!(
        result.is_ok(),
        "gated contract PUT should succeed: {result:?}"
    );
    assert!(
        matches!(result.unwrap(), UpsertResult::Updated(_)),
        "expected Updated result"
    );
}

// =========================================================================
// Test: PUT gated when gate state says closed → Invalid
// =========================================================================

#[tokio::test(flavor = "current_thread")]
async fn test_put_with_gate_closed() {
    let mut executor = create_executor().await;

    // PUT the gate with "closed" state
    let gate_contract = make_contract(b"gate_code_closed");
    let gate_key = gate_contract.key();
    let gate_state = WrappedState::new(br#"{"open": false}"#.to_vec());

    executor
        .upsert_contract_state(
            gate_key,
            Either::Left(gate_state),
            RelatedContracts::default(),
            Some(gate_contract),
        )
        .await
        .expect("gate PUT");

    // PUT gated contract configured to always return Invalid.
    // The mock doesn't inspect state content, so we use ValidateOverride::Invalid
    // directly to simulate a gate that rejects validation.
    let gated_contract = make_contract(b"gated_code_closed");
    let gated_key = gated_contract.key();
    let gated_state = WrappedState::new(br#"{"count": 0}"#.to_vec());

    executor
        .runtime
        .validate_overrides
        .insert(*gated_key.id(), ValidateOverride::Invalid);

    let result = executor
        .upsert_contract_state(
            gated_key,
            Either::Left(gated_state),
            RelatedContracts::default(),
            Some(gated_contract),
        )
        .await;
    assert!(
        result.is_err(),
        "gated contract PUT should fail when invalid"
    );
}

// =========================================================================
// Test: Self-reference rejected
// =========================================================================

#[tokio::test(flavor = "current_thread")]
async fn test_put_self_reference_rejected() {
    let mut executor = create_executor().await;

    let contract = make_contract(b"self_ref_code");
    let key = contract.key();
    let state = WrappedState::new(vec![1, 2, 3]);

    // Configure: contract requests its own ID
    executor
        .runtime
        .validate_overrides
        .insert(*key.id(), ValidateOverride::RequestRelated(vec![*key.id()]));

    let result = executor
        .upsert_contract_state(
            key,
            Either::Left(state),
            RelatedContracts::default(),
            Some(contract),
        )
        .await;
    assert!(result.is_err(), "self-reference should be rejected");
    let err_msg = format!("{:?}", result.unwrap_err());
    assert!(
        err_msg.contains("cannot request itself"),
        "error should mention self-reference: {err_msg}"
    );
}

// =========================================================================
// Test: Too many related contracts rejected
// =========================================================================

#[tokio::test(flavor = "current_thread")]
async fn test_put_too_many_related_rejected() {
    let mut executor = create_executor().await;

    let contract = make_contract(b"too_many_code");
    let key = contract.key();
    let state = WrappedState::new(vec![1, 2, 3]);

    // Create 11 distinct contract IDs by making contracts with different code bytes
    let too_many_ids: Vec<ContractInstanceId> = (0..11u8)
        .map(|i| {
            let contract = make_contract(&[i, 100, 200]);
            *contract.key().id()
        })
        .collect();

    executor
        .runtime
        .validate_overrides
        .insert(*key.id(), ValidateOverride::RequestRelated(too_many_ids));

    let result = executor
        .upsert_contract_state(
            key,
            Either::Left(state),
            RelatedContracts::default(),
            Some(contract),
        )
        .await;
    assert!(result.is_err(), "too many related should be rejected");
    let err_msg = format!("{:?}", result.unwrap_err());
    assert!(
        err_msg.contains("limit is 10"),
        "error should mention limit: {err_msg}"
    );
}

// =========================================================================
// Test: Missing related contract errors (not hang)
// =========================================================================

#[tokio::test(flavor = "current_thread")]
async fn test_put_missing_related_errors() {
    let mut executor = create_executor().await;

    let contract = make_contract(b"missing_related_code");
    let key = contract.key();
    let state = WrappedState::new(vec![1, 2, 3]);

    // Request a contract that doesn't exist (and can't be fetched from network in local mode)
    let nonexistent_contract = make_contract(b"nonexistent_contract_code_xyz");
    let nonexistent_id = *nonexistent_contract.key().id();
    executor.runtime.validate_overrides.insert(
        *key.id(),
        ValidateOverride::RequestRelated(vec![nonexistent_id]),
    );

    let result = executor
        .upsert_contract_state(
            key,
            Either::Left(state),
            RelatedContracts::default(),
            Some(contract),
        )
        .await;
    // In local mode without network, fetching a missing contract should error
    assert!(
        result.is_err(),
        "missing related contract should error, not hang"
    );
}

// =========================================================================
// Test: Depth exceeded (related contract also returns RequestRelated)
// =========================================================================

#[tokio::test(flavor = "current_thread")]
async fn test_depth_exceeded_rejected() {
    let mut executor = create_executor().await;

    // Put the "related" contract first
    let related_contract = make_contract(b"related_depth_code");
    let related_key = related_contract.key();
    let related_state = WrappedState::new(vec![10, 20]);

    executor
        .upsert_contract_state(
            related_key,
            Either::Left(related_state),
            RelatedContracts::default(),
            Some(related_contract),
        )
        .await
        .expect("related contract PUT");

    // Now PUT the main contract that AlwaysRequestRelated (even after getting related)
    let contract = make_contract(b"depth_test_code");
    let key = contract.key();
    let state = WrappedState::new(vec![1, 2, 3]);

    executor.runtime.validate_overrides.insert(
        *key.id(),
        ValidateOverride::AlwaysRequestRelated(vec![*related_key.id()]),
    );

    let result = executor
        .upsert_contract_state(
            key,
            Either::Left(state),
            RelatedContracts::default(),
            Some(contract),
        )
        .await;
    assert!(result.is_err(), "depth exceeded should be rejected");
    let err_msg = format!("{:?}", result.unwrap_err());
    assert!(
        err_msg.contains("depth=1 limit exceeded"),
        "error should mention depth limit: {err_msg}"
    );
}

// =========================================================================
// Test: Empty RequestRelated treated as error
// =========================================================================

#[tokio::test(flavor = "current_thread")]
async fn test_empty_request_related() {
    let mut executor = create_executor().await;

    let contract = make_contract(b"empty_related_code");
    let key = contract.key();
    let state = WrappedState::new(vec![1, 2, 3]);

    executor
        .runtime
        .validate_overrides
        .insert(*key.id(), ValidateOverride::EmptyRequestRelated);

    let result = executor
        .upsert_contract_state(
            key,
            Either::Left(state),
            RelatedContracts::default(),
            Some(contract),
        )
        .await;
    assert!(result.is_err(), "empty RequestRelated should be rejected");
    let err_msg = format!("{:?}", result.unwrap_err());
    assert!(
        err_msg.contains("empty list"),
        "error should mention empty list: {err_msg}"
    );
}

// =========================================================================
// Test: Duplicate IDs are deduped (only fetch once)
// =========================================================================

#[tokio::test(flavor = "current_thread")]
async fn test_duplicate_ids_deduped() {
    let mut executor = create_executor().await;

    // PUT the related contract
    let related_contract = make_contract(b"dedup_related_code");
    let related_key = related_contract.key();
    let related_state = WrappedState::new(vec![10, 20]);

    executor
        .upsert_contract_state(
            related_key,
            Either::Left(related_state),
            RelatedContracts::default(),
            Some(related_contract),
        )
        .await
        .expect("related contract PUT");

    // PUT main contract that requests the same ID twice
    let contract = make_contract(b"dedup_test_code");
    let key = contract.key();
    let state = WrappedState::new(vec![1, 2, 3]);

    executor.runtime.validate_overrides.insert(
        *key.id(),
        ValidateOverride::RequestRelated(vec![*related_key.id(), *related_key.id()]),
    );

    let result = executor
        .upsert_contract_state(
            key,
            Either::Left(state),
            RelatedContracts::default(),
            Some(contract),
        )
        .await;
    assert!(
        result.is_ok(),
        "duplicate IDs should be deduped and succeed: {result:?}"
    );
}

// =========================================================================
// Test: Existing contract PUT (merge path) with related contracts
// =========================================================================

#[tokio::test(flavor = "current_thread")]
async fn test_existing_contract_put_with_related() {
    let mut executor = create_executor().await;

    // PUT the gate contract
    let gate_contract = make_contract(b"gate_merge_code");
    let gate_key = gate_contract.key();
    let gate_state = WrappedState::new(br#"{"open": true}"#.to_vec());

    executor
        .upsert_contract_state(
            gate_key,
            Either::Left(gate_state),
            RelatedContracts::default(),
            Some(gate_contract),
        )
        .await
        .expect("gate PUT");

    // PUT the gated contract initially (no overrides → Valid)
    let gated_contract = make_contract(b"gated_merge_code");
    let gated_key = gated_contract.key();
    let initial_state = WrappedState::new(br#"{"count": 0}"#.to_vec());

    executor
        .upsert_contract_state(
            gated_key,
            Either::Left(initial_state),
            RelatedContracts::default(),
            Some(gated_contract.clone()),
        )
        .await
        .expect("gated initial PUT");

    // Now configure the gated contract to request related on validation
    // This affects the post-merge validate_state call
    executor.runtime.validate_overrides.insert(
        *gated_key.id(),
        ValidateOverride::RequestRelated(vec![*gate_key.id()]),
    );

    // PUT again (merge path) with updated state
    let updated_state = WrappedState::new(br#"{"count": 1}"#.to_vec());
    let result = executor
        .upsert_contract_state(
            gated_key,
            Either::Left(updated_state),
            RelatedContracts::default(),
            Some(gated_contract),
        )
        .await;
    assert!(
        result.is_ok(),
        "existing contract PUT with related should succeed: {result:?}"
    );
}

// =========================================================================
// Test: Update path with related contracts
// =========================================================================

#[tokio::test(flavor = "current_thread")]
async fn test_update_with_related_succeeds() {
    let mut executor = create_executor().await;

    // PUT the gate
    let gate_contract = make_contract(b"gate_update_code");
    let gate_key = gate_contract.key();
    let gate_state = WrappedState::new(br#"{"open": true}"#.to_vec());

    executor
        .upsert_contract_state(
            gate_key,
            Either::Left(gate_state),
            RelatedContracts::default(),
            Some(gate_contract),
        )
        .await
        .expect("gate PUT");

    // PUT the gated contract initially
    let gated_contract = make_contract(b"gated_update_code");
    let gated_key = gated_contract.key();
    let initial_state = WrappedState::new(br#"{"count": 0}"#.to_vec());

    executor
        .upsert_contract_state(
            gated_key,
            Either::Left(initial_state),
            RelatedContracts::default(),
            Some(gated_contract),
        )
        .await
        .expect("gated initial PUT");

    // Now configure validation override for post-update validation
    executor.runtime.validate_overrides.insert(
        *gated_key.id(),
        ValidateOverride::RequestRelated(vec![*gate_key.id()]),
    );

    // Send a delta update
    let delta = StateDelta::from(br#"{"count": 1}"#.to_vec());
    let result = executor
        .upsert_contract_state(
            gated_key,
            Either::Right(delta),
            RelatedContracts::default(),
            None,
        )
        .await;
    assert!(
        result.is_ok(),
        "update with related validation should succeed: {result:?}"
    );
}

// =========================================================================
// Test: Exactly 10 related contracts (boundary) succeeds
// =========================================================================

#[tokio::test(flavor = "current_thread")]
async fn test_exactly_at_limit_succeeds() {
    let mut executor = create_executor().await;

    // Create and PUT exactly 10 related contracts
    let mut related_ids = Vec::new();
    for i in 0..10u8 {
        let contract = make_contract(&[i, 200, 200]);
        let key = contract.key();
        related_ids.push(*key.id());
        executor
            .upsert_contract_state(
                key,
                Either::Left(WrappedState::new(vec![i])),
                RelatedContracts::default(),
                Some(contract),
            )
            .await
            .expect("related contract PUT");
    }

    // PUT a contract that requests all 10
    let contract = make_contract(b"boundary_code");
    let key = contract.key();
    let state = WrappedState::new(vec![1, 2, 3]);

    executor
        .runtime
        .validate_overrides
        .insert(*key.id(), ValidateOverride::RequestRelated(related_ids));

    let result = executor
        .upsert_contract_state(
            key,
            Either::Left(state),
            RelatedContracts::default(),
            Some(contract),
        )
        .await;
    assert!(
        result.is_ok(),
        "exactly 10 related contracts should succeed: {result:?}"
    );
}

// =========================================================================
// Test: Multiple distinct related contracts in single request
// =========================================================================

#[tokio::test(flavor = "current_thread")]
async fn test_multiple_related_contracts() {
    let mut executor = create_executor().await;

    // PUT 3 distinct related contracts
    let mut related_ids = Vec::new();
    for i in 0..3u8 {
        let contract = make_contract(&[i, 150, 150]);
        let key = contract.key();
        related_ids.push(*key.id());
        executor
            .upsert_contract_state(
                key,
                Either::Left(WrappedState::new(vec![10 + i])),
                RelatedContracts::default(),
                Some(contract),
            )
            .await
            .expect("related contract PUT");
    }

    // PUT a contract that requests all 3
    let contract = make_contract(b"multi_related_code");
    let key = contract.key();
    let state = WrappedState::new(vec![1, 2, 3]);

    executor
        .runtime
        .validate_overrides
        .insert(*key.id(), ValidateOverride::RequestRelated(related_ids));

    let result = executor
        .upsert_contract_state(
            key,
            Either::Left(state),
            RelatedContracts::default(),
            Some(contract),
        )
        .await;
    assert!(
        result.is_ok(),
        "multiple related contracts should succeed: {result:?}"
    );
}

// =========================================================================
// Test: UPDATE that triggers RequestRelated for a missing contract errors
// (no network in mock executor, MissingRelated returned synchronously).
//
// Regression for the bridged-path network-fetch fix: the bridged
// `fetch_related_for_validation` previously returned MissingRelated
// without ever consulting `op_manager`. The fix escalates to a network
// GET when `op_manager` is `Some`. The mock executor has
// `op_manager == None`, so the legacy MissingRelated outcome must be
// preserved here — production-side network behavior is exercised by
// the live-node E2E harness (freenet/mail) rather than this unit test.
// =========================================================================

#[tokio::test(flavor = "current_thread")]
async fn test_update_missing_related_local_only_errors() {
    let mut executor = create_executor().await;

    // PUT the contract being updated, with no override at first so the PUT
    // succeeds without fetching related state.
    let target_contract = make_contract(b"update_missing_related_target");
    let target_key = target_contract.key();
    let initial_state = WrappedState::new(br#"{"v":0}"#.to_vec());
    executor
        .upsert_contract_state(
            target_key,
            Either::Left(initial_state),
            RelatedContracts::default(),
            Some(target_contract),
        )
        .await
        .expect("initial PUT");

    // Now configure the validator to demand a related contract that doesn't
    // exist anywhere — local lookup must miss, network path must be skipped
    // because mock executor has no `op_manager`, and `upsert` must surface
    // a MissingRelated error.
    let nonexistent_contract = make_contract(b"update_missing_related_target_missing");
    let nonexistent_id = *nonexistent_contract.key().id();
    executor.runtime.validate_overrides.insert(
        *target_key.id(),
        ValidateOverride::RequestRelated(vec![nonexistent_id]),
    );

    let delta = StateDelta::from(br#"{"v":1}"#.to_vec());
    let result = executor
        .upsert_contract_state(
            target_key,
            Either::Right(delta),
            RelatedContracts::default(),
            None,
        )
        .await;
    assert!(
        result.is_err(),
        "UPDATE that triggers RequestRelated for a missing contract \
         must error in local-only mode (mock executor has no op_manager); \
         got {result:?}"
    );
}

// =========================================================================
// Test: UPDATE that triggers RequestRelated for a contract not in
// state_store DOES escalate to network when the override stub is wired.
//
// This is the regression for the actual fix in PR #4006: previously the
// bridged path returned MissingRelated immediately on local miss with no
// network attempt. The fix calls into `fetch_related_via_network`, which
// in production uses `op_manager` + `start_sub_op_get` and in tests
// honors the `TEST_NETWORK_FETCH_OVERRIDE` thread-local stub. If the
// fix were reverted (back to local-only), this test fails because the
// stub never gets called.
// =========================================================================

#[tokio::test(flavor = "current_thread")]
async fn test_update_missing_related_escalates_to_network_when_stubbed() {
    use std::cell::RefCell;
    use std::rc::Rc;

    let mut executor = create_executor().await;

    let target_contract = make_contract(b"update_network_escalate_target");
    let target_key = target_contract.key();
    let initial_state = WrappedState::new(br#"{"v":0}"#.to_vec());
    executor
        .upsert_contract_state(
            target_key,
            Either::Left(initial_state),
            RelatedContracts::default(),
            Some(target_contract),
        )
        .await
        .expect("initial PUT");

    let related_contract = make_contract(b"update_network_escalate_related");
    let related_id = *related_contract.key().id();
    executor.runtime.validate_overrides.insert(
        *target_key.id(),
        ValidateOverride::RequestRelated(vec![related_id]),
    );

    // Pre-fix: bridged_upsert hit local state_store, missed, returned
    // MissingRelated synchronously and never asked the network. Post-fix:
    // local miss falls through to `fetch_related_via_network`, which the
    // stub services with a synthetic "fetched from network" state. The
    // call counter proves the network branch fired at least once for the
    // requested id; if the fix were reverted the counter stays at 0.
    let calls: Rc<RefCell<Vec<ContractInstanceId>>> = Rc::new(RefCell::new(Vec::new()));
    let calls_inner = calls.clone();
    crate::contract::executor::runtime::set_test_network_fetch_override(Some(Rc::new(move |id| {
        calls_inner.borrow_mut().push(id);
        Ok(freenet_stdlib::prelude::WrappedState::new(
            br#"{"network_fetched":true}"#.to_vec(),
        ))
    })));
    // The sub-op GET stores the contract before it answers; validation reads
    // the store, so the stub must model that store write.
    crate::contract::executor::runtime::set_test_fetch_cache(vec![related_contract.clone()]);

    let delta = StateDelta::from(br#"{"v":1}"#.to_vec());
    let result = executor
        .upsert_contract_state(
            target_key,
            Either::Right(delta),
            RelatedContracts::default(),
            None,
        )
        .await;

    crate::contract::executor::runtime::set_test_network_fetch_override(None);

    assert!(
        result.is_ok(),
        "UPDATE must succeed once the network stub services the missing related contract: {result:?}"
    );
    let observed_calls = calls.borrow().clone();
    assert!(
        observed_calls.contains(&related_id),
        "fetch_related_via_network must have been invoked for related_id={related_id}; \
         observed calls: {observed_calls:?}"
    );
}

// =========================================================================
// Test: UPDATE that triggers RequestRelated returns MissingRelated when
// the network branch is reached but the fetch itself fails.
//
// Pairs with `test_update_missing_related_escalates_to_network_when_stubbed`
// (happy path) — this test covers the failure path where the stub
// returns `Err(...)`. Without this, `SubOpGetOutcome::NotFound` /
// `SubOpGetOutcome::Infra` mapping in `fetch_related_via_network` would
// have no automated coverage.
// =========================================================================

#[tokio::test(flavor = "current_thread")]
async fn test_update_missing_related_network_fetch_fails() {
    use std::cell::RefCell;
    use std::rc::Rc;

    let mut executor = create_executor().await;

    let target_contract = make_contract(b"update_network_fail_target");
    let target_key = target_contract.key();
    let initial_state = WrappedState::new(br#"{"v":0}"#.to_vec());
    executor
        .upsert_contract_state(
            target_key,
            Either::Left(initial_state),
            RelatedContracts::default(),
            Some(target_contract),
        )
        .await
        .expect("initial PUT");

    let related_contract = make_contract(b"update_network_fail_related");
    let related_id = *related_contract.key().id();
    executor.runtime.validate_overrides.insert(
        *target_key.id(),
        ValidateOverride::RequestRelated(vec![related_id]),
    );

    let calls: Rc<RefCell<usize>> = Rc::new(RefCell::new(0));
    let calls_inner = calls.clone();
    crate::contract::executor::runtime::set_test_network_fetch_override(Some(Rc::new(move |id| {
        *calls_inner.borrow_mut() += 1;
        Err(crate::contract::ExecutorError::request(
            freenet_stdlib::client_api::ContractError::MissingRelated { key: id },
        ))
    })));

    let delta = StateDelta::from(br#"{"v":1}"#.to_vec());
    let result = executor
        .upsert_contract_state(
            target_key,
            Either::Right(delta),
            RelatedContracts::default(),
            None,
        )
        .await;

    crate::contract::executor::runtime::set_test_network_fetch_override(None);

    assert_eq!(
        *calls.borrow(),
        1,
        "stub must be called exactly once (one related id requested)"
    );
    assert!(
        result.is_err(),
        "UPDATE must surface the network fetch failure as an error: {result:?}"
    );
}

// =========================================================================
// Test: UPDATE where the contract's update_state returns
// `requires(missing)` falls through to the network fetch + retry path
// (the production cross-node UPDATE flow that #80 surfaced — inbox's
// `update_state` returns requires(AFT-record) on the receiver because
// the receiver hasn't seen the sender's AFT yet).
//
// Regression for the bridged_upsert_contract_state branch that used to
// MissingRelated immediately on `Either::Right`. With the fix the
// missing related contracts are fetched via the same local-then-network
// path used by validate-side RequestRelated, then update_state is
// re-invoked with `RelatedState` entries surfaced; the second call
// completes the merge and the upsert succeeds.
// =========================================================================

#[tokio::test(flavor = "current_thread")]
async fn test_update_state_requires_related_fetches_and_retries() {
    use std::cell::RefCell;
    use std::rc::Rc;

    let mut executor = create_executor().await;

    let target_contract = make_contract(b"update_requires_target");
    let target_key = target_contract.key();
    let initial_state = WrappedState::new(br#"{"v":0}"#.to_vec());
    executor
        .upsert_contract_state(
            target_key,
            Either::Left(initial_state),
            RelatedContracts::default(),
            Some(target_contract),
        )
        .await
        .expect("initial PUT");

    let related_contract = make_contract(b"update_requires_related");
    let related_id = *related_contract.key().id();
    executor.runtime.update_overrides.insert(
        *target_key.id(),
        crate::contract::executor::mock_wasm_runtime::UpdateOverride::RequiresRelated(vec![
            related_id,
        ]),
    );

    let calls: Rc<RefCell<Vec<ContractInstanceId>>> = Rc::new(RefCell::new(Vec::new()));
    let calls_inner = calls.clone();
    crate::contract::executor::runtime::set_test_network_fetch_override(Some(Rc::new(move |id| {
        calls_inner.borrow_mut().push(id);
        Ok(freenet_stdlib::prelude::WrappedState::new(
            br#"{"network_supplied_related":true}"#.to_vec(),
        ))
    })));

    let delta = StateDelta::from(br#"{"v":1}"#.to_vec());
    let result = executor
        .upsert_contract_state(
            target_key,
            Either::Right(delta),
            RelatedContracts::default(),
            None,
        )
        .await;

    crate::contract::executor::runtime::set_test_network_fetch_override(None);

    assert!(
        result.is_ok(),
        "UPDATE must succeed once network supplies the related state: {result:?}"
    );
    let observed_calls = calls.borrow().clone();
    assert!(
        observed_calls.contains(&related_id),
        "fetch_related_via_network must have been invoked for the requires(missing) path; \
         observed calls: {observed_calls:?}"
    );
}

// =========================================================================
// Test: update_state requires(missing) + network fetch FAILS → MissingRelated.
//
// Pairs with `test_update_state_requires_related_fetches_and_retries`
// (happy path). Ensures the failure mapping in the new branch returns
// MissingRelated cleanly when the network can't service the related id.
// =========================================================================

#[tokio::test(flavor = "current_thread")]
async fn test_update_state_requires_related_network_fail_returns_missing() {
    use std::cell::RefCell;
    use std::rc::Rc;

    let mut executor = create_executor().await;

    let target_contract = make_contract(b"update_requires_fail_target");
    let target_key = target_contract.key();
    executor
        .upsert_contract_state(
            target_key,
            Either::Left(WrappedState::new(br#"{"v":0}"#.to_vec())),
            RelatedContracts::default(),
            Some(target_contract),
        )
        .await
        .expect("initial PUT");

    let related_contract = make_contract(b"update_requires_fail_related");
    let related_id = *related_contract.key().id();
    executor.runtime.update_overrides.insert(
        *target_key.id(),
        crate::contract::executor::mock_wasm_runtime::UpdateOverride::RequiresRelated(vec![
            related_id,
        ]),
    );

    let calls: Rc<RefCell<usize>> = Rc::new(RefCell::new(0));
    let calls_inner = calls.clone();
    crate::contract::executor::runtime::set_test_network_fetch_override(Some(Rc::new(move |id| {
        *calls_inner.borrow_mut() += 1;
        Err(crate::contract::ExecutorError::request(
            freenet_stdlib::client_api::ContractError::MissingRelated { key: id },
        ))
    })));

    let result = executor
        .upsert_contract_state(
            target_key,
            Either::Right(StateDelta::from(br#"{"v":1}"#.to_vec())),
            RelatedContracts::default(),
            None,
        )
        .await;

    crate::contract::executor::runtime::set_test_network_fetch_override(None);

    assert_eq!(*calls.borrow(), 1, "stub must be called once");
    assert!(
        result.is_err(),
        "UPDATE must surface network fetch failure: {result:?}"
    );
}

// =========================================================================
// Test: update_state still requires(missing) after the fetch round →
// rejected (depth>1 limit, mirroring the validate-side behavior).
// =========================================================================

#[tokio::test(flavor = "current_thread")]
async fn test_update_state_requires_related_depth_exceeded_rejected() {
    use std::rc::Rc;

    let mut executor = create_executor().await;

    let target_contract = make_contract(b"update_requires_depth_target");
    let target_key = target_contract.key();
    executor
        .upsert_contract_state(
            target_key,
            Either::Left(WrappedState::new(br#"{"v":0}"#.to_vec())),
            RelatedContracts::default(),
            Some(target_contract),
        )
        .await
        .expect("initial PUT");

    let related_contract = make_contract(b"update_requires_depth_related");
    let related_id = *related_contract.key().id();
    executor.runtime.update_overrides.insert(
        *target_key.id(),
        crate::contract::executor::mock_wasm_runtime::UpdateOverride::AlwaysRequiresRelated(vec![
            related_id,
        ]),
    );

    crate::contract::executor::runtime::set_test_network_fetch_override(Some(Rc::new(|_id| {
        Ok(freenet_stdlib::prelude::WrappedState::new(
            br#"{"network_supplied_related":true}"#.to_vec(),
        ))
    })));

    let result = executor
        .upsert_contract_state(
            target_key,
            Either::Right(StateDelta::from(br#"{"v":1}"#.to_vec())),
            RelatedContracts::default(),
            None,
        )
        .await;

    crate::contract::executor::runtime::set_test_network_fetch_override(None);

    assert!(
        result.is_err(),
        "depth>1 UPDATE requires() must be rejected: {result:?}"
    );
}

// =========================================================================
// Test: update_state requires(missing) with > MAX_RELATED_CONTRACTS_PER_REQUEST
// IDs is rejected outright without fanning out network fetches.
// =========================================================================

#[tokio::test(flavor = "current_thread")]
async fn test_update_state_requires_related_too_many_rejected() {
    use std::cell::RefCell;
    use std::rc::Rc;

    let mut executor = create_executor().await;

    let target_contract = make_contract(b"update_requires_toomany_target");
    let target_key = target_contract.key();
    executor
        .upsert_contract_state(
            target_key,
            Either::Left(WrappedState::new(br#"{"v":0}"#.to_vec())),
            RelatedContracts::default(),
            Some(target_contract),
        )
        .await
        .expect("initial PUT");

    // 11 ids — one over the cap. Use Always so the override fires
    // regardless of RelatedState entries (fetches must NOT happen at all).
    let too_many: Vec<ContractInstanceId> = (0..11)
        .map(|i| *make_contract(&[0xFF, i, 0xAA]).key().id())
        .collect();
    executor.runtime.update_overrides.insert(
        *target_key.id(),
        crate::contract::executor::mock_wasm_runtime::UpdateOverride::AlwaysRequiresRelated(
            too_many,
        ),
    );

    let calls: Rc<RefCell<usize>> = Rc::new(RefCell::new(0));
    let calls_inner = calls.clone();
    crate::contract::executor::runtime::set_test_network_fetch_override(Some(Rc::new(
        move |_id| {
            *calls_inner.borrow_mut() += 1;
            Ok(freenet_stdlib::prelude::WrappedState::new(b"x".to_vec()))
        },
    )));

    let result = executor
        .upsert_contract_state(
            target_key,
            Either::Right(StateDelta::from(br#"{"v":1}"#.to_vec())),
            RelatedContracts::default(),
            None,
        )
        .await;

    crate::contract::executor::runtime::set_test_network_fetch_override(None);

    assert_eq!(
        *calls.borrow(),
        0,
        "guard must reject before any fetch fires; stub was called {} times",
        *calls.borrow()
    );
    assert!(
        result.is_err(),
        "UPDATE requires() with >MAX must be rejected: {result:?}"
    );
}

// =========================================================================
// Test: update_state requires(self) is rejected.
// =========================================================================

#[tokio::test(flavor = "current_thread")]
async fn test_update_state_requires_related_self_reference_rejected() {
    let mut executor = create_executor().await;

    let target_contract = make_contract(b"update_requires_self_target");
    let target_key = target_contract.key();
    executor
        .upsert_contract_state(
            target_key,
            Either::Left(WrappedState::new(br#"{"v":0}"#.to_vec())),
            RelatedContracts::default(),
            Some(target_contract),
        )
        .await
        .expect("initial PUT");

    executor.runtime.update_overrides.insert(
        *target_key.id(),
        crate::contract::executor::mock_wasm_runtime::UpdateOverride::AlwaysRequiresRelated(vec![
            *target_key.id(),
        ]),
    );

    let result = executor
        .upsert_contract_state(
            target_key,
            Either::Right(StateDelta::from(br#"{"v":1}"#.to_vec())),
            RelatedContracts::default(),
            None,
        )
        .await;

    assert!(
        result.is_err(),
        "self-reference in update_state requires() must be rejected: {result:?}"
    );
}

// =========================================================================
// Test (#4391 round-3.1 P2): in DEFERRABLE mode a related contract that is not
// in the local store is DEFERRED, never inline-fetched, even when the caller
// supplied bytes for it. Related state given to `validate_state` comes only
// from this node's store or its own fetch (the deferral resume re-reads the
// store), so a supplied-but-unstored state is simply "not held".
// =========================================================================

#[tokio::test(flavor = "current_thread")]
async fn deferrable_supplied_related_never_inline_fetches() {
    use std::cell::RefCell;
    use std::rc::Rc;

    let mut executor = create_executor().await;

    let contract_a = make_contract(b"defer_supplied_a");
    let key_a = contract_a.key();
    executor
        .upsert_contract_state(
            key_a,
            Either::Left(WrappedState::new(br#"{"v":0}"#.to_vec())),
            RelatedContracts::default(),
            Some(contract_a.clone()),
        )
        .await
        .expect("initial PUT for A");

    // A requests related B. B is NOT in the state_store (never PUT).
    let id_b = *make_contract(b"defer_supplied_b").key().id();
    executor.runtime.validate_overrides.insert(
        *key_a.id(),
        ValidateOverride::AlwaysRequestRelated(vec![id_b]),
    );

    // Caller-supplied bytes for B (not persisted).
    let mut supplied: std::collections::HashMap<ContractInstanceId, Option<State<'static>>> =
        std::collections::HashMap::new();
    supplied.insert(id_b, Some(State::from(br#"{"b":"supplied"}"#.to_vec())));
    let related_with_b = RelatedContracts::from(supplied);

    // PANIC if the inline network fetch ever fires: deferrable mode never escalates.
    let calls: Rc<RefCell<usize>> = Rc::new(RefCell::new(0));
    let calls_inner = calls.clone();
    crate::contract::executor::runtime::set_test_network_fetch_override(Some(Rc::new(move |id| {
        *calls_inner.borrow_mut() += 1;
        panic!("deferrable mode must NOT inline-fetch a related (id={id})");
    })));

    let result = executor
        .upsert_contract_state_deferrable(
            key_a,
            Either::Left(WrappedState::new(br#"{"v":1}"#.to_vec())),
            related_with_b,
            Some(contract_a),
        )
        .await;

    crate::contract::executor::runtime::set_test_network_fetch_override(None);

    assert_eq!(
        *calls.borrow(),
        0,
        "deferrable mode must never inline-fetch a related contract"
    );
    match result {
        Ok(UpsertOutcome::DeferRelated(missing)) => assert_eq!(missing, vec![id_b]),
        other => panic!("an unstored related must be deferred, got {other:?}"),
    }
}

// =========================================================================
// End-to-end: does the validation-resolved related state actually reach a bundle?
// =========================================================================

/// The one test that exercises the whole chain rather than its links.
///
/// Every other guard on this path is a source pin: it proves the call is written, not
/// that it fires, not that it fires with the right contract, and not that what it sends
/// survives into a bundle a replay can read. That gap is not hypothetical — #5376
/// shipped with a GREEN pin because the pin guarded a function production never runs.
///
/// So this drives a real `RequestRelated` through `upsert_contract_state`, which is the
/// path a network peer takes (`bridged_upsert_contract_state_inner` ->
/// `fetch_related_for_validation`), with capture switched on, and asserts the related
/// state is in the written bundle.
///
/// # Why a child process
///
/// `conformance::capture::global()` resolves its directory from the environment ONCE
/// per process and caches it in a `OnceLock`. A test that set the variable in-process
/// would either lose the race with any earlier `global()` call or poison every other
/// test in the binary. Re-exec is the repo's documented answer for exactly this shape
/// (see `util::test_log_capture`), and unlike relying on `cargo nextest`'s
/// per-process isolation it holds under plain `cargo test` too.
#[cfg(test)]
mod capture_e2e {
    use super::*;

    const CHILD_ENV: &str = "FREENET_TEST_CAPTURE_E2E_CHILD";
    const CHILD_TEST: &str = "contract::executor::pool_tests::related_contract_tests::capture_e2e::\
         validation_related_state_reaches_the_bundle";

    #[tokio::test(flavor = "current_thread")]
    async fn validation_related_state_reaches_the_bundle() {
        if std::env::var(CHILD_ENV).is_err() {
            // Parent: re-exec ourselves with capture pointed at a scratch directory.
            let dir = tempfile::TempDir::new().expect("tempdir");
            // Re-exec the running image: after a concurrent rebuild replaces the test
            // binary, Linux current_exe() reports "<path> (deleted)" and the spawn fails (#5185).
            let exe = if cfg!(target_os = "linux") {
                std::path::PathBuf::from("/proc/self/exe")
            } else {
                std::env::current_exe().expect("test binary path")
            };
            let output = std::process::Command::new(exe)
                .args(["--exact", "--test-threads=1", "--nocapture", CHILD_TEST])
                .env(CHILD_ENV, "1")
                .env("FREENET_CONFORMANCE_CAPTURE_DIR", dir.path())
                .env("FREENET_CONFORMANCE_CAPTURE_WIDE", "1")
                .output()
                .expect("re-exec the test binary");
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                output.status.success(),
                "child run failed.\nstdout:\n{stdout}\nstderr:\n{stderr}"
            );
            // Fail CLOSED on a rename: libtest exits 0 when its filter matches nothing,
            // so without this the whole check goes vacuous the moment this function is
            // renamed.
            assert!(
                stdout.contains("1 passed"),
                "the child did not run {CHILD_TEST} — if this was renamed, update \
                 CHILD_TEST.\nstdout:\n{stdout}\nstderr:\n{stderr}"
            );
            return;
        }

        // ---- child ----
        let capture_dir = std::path::PathBuf::from(
            std::env::var("FREENET_CONFORMANCE_CAPTURE_DIR").expect("capture dir"),
        );
        assert!(
            crate::conformance::capture::global().is_some(),
            "capture did not start, so this test cannot observe anything"
        );

        let mut executor = create_executor().await;

        // The contract whose state the gated one needs in order to validate.
        let gate = make_contract(b"e2e_gate_code");
        let gate_key = gate.key();
        executor
            .upsert_contract_state(
                gate_key,
                Either::Left(WrappedState::new(br#"{"open": true}"#.to_vec())),
                RelatedContracts::default(),
                Some(gate),
            )
            .await
            .expect("gate PUT");

        // The gated contract: give it a transition FIRST, so it is tracked. Related
        // state is merged into an existing entry and never creates one — a contract
        // with no samples cannot produce a case, so there would be nothing to attach to.
        let gated = make_contract(b"e2e_gated_code");
        let gated_key = gated.key();
        executor
            .upsert_contract_state(
                gated_key,
                Either::Left(WrappedState::new(br#"{"count": 0}"#.to_vec())),
                RelatedContracts::default(),
                Some(gated.clone()),
            )
            .await
            .expect("gated PUT");

        // Now make validation demand the gate's state, and update again.
        executor.runtime.validate_overrides.insert(
            *gated_key.id(),
            ValidateOverride::RequestRelated(vec![*gate_key.id()]),
        );
        executor
            .upsert_contract_state(
                gated_key,
                Either::Left(WrappedState::new(br#"{"count": 1}"#.to_vec())),
                RelatedContracts::default(),
                Some(gated),
            )
            .await
            .expect("gated UPDATE requesting related");

        // The writer flushes on an interval, so wait for the bundle rather than
        // assuming it is already there.
        let path = capture_dir.join(format!("{}.bundle", gated_key.id()));
        let mut bundle = None;
        for _ in 0..100 {
            if path.exists() {
                if let Ok(b) = crate::conformance::bundle::ReplayBundle::read_from(&path) {
                    if !b.related.is_empty() {
                        bundle = Some(b);
                        break;
                    }
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }

        let bundle = bundle.unwrap_or_else(|| {
            panic!(
                "no bundle at {} carried related state within 10s. The executor \
                 resolved the gate's state to validate, and capture was supposed to \
                 record it — if this fails, validation-resolved related state is not \
                 reaching the corpus and contracts that depend on it stay unjudgeable.",
                path.display()
            )
        });

        assert!(
            bundle.related.iter().any(|(id, _)| *id == *gate_key.id()),
            "the bundle carries related state, but not the gate's: {:?}",
            bundle.related.iter().map(|(id, _)| *id).collect::<Vec<_>>()
        );
    }
}

// =========================================================================
// Related-contract state is resolved only from this node's store or its own
// fetch; caller-supplied states are never given to `validate_state`, and a
// corrupted-state recovery needs a definite verdict on the stored state.
// =========================================================================
#[cfg(test)]
mod related_state_resolution {
    use super::*;
    use crate::contract::executor::mock_wasm_runtime::UpdateOverride;
    use crate::contract::executor::runtime::LocalVerdict;
    use std::cell::RefCell;
    use std::collections::HashMap;
    use std::rc::Rc;

    fn open(b: &[u8]) -> bool {
        b == b"open"
    }

    fn related_with(id: ContractInstanceId, bytes: &[u8]) -> RelatedContracts<'static> {
        let mut m: HashMap<ContractInstanceId, Option<State<'static>>> = HashMap::new();
        m.insert(id, Some(State::from(bytes.to_vec())));
        RelatedContracts::from(m)
    }

    /// PUT a contract with no overrides and return its container and key.
    async fn put(
        executor: &mut Executor<MockWasmRuntime, MockStateStorage>,
        code: &[u8],
        state: &[u8],
    ) -> (ContractContainer, ContractKey) {
        let c = make_contract(code);
        let k = c.key();
        executor
            .upsert_contract_state(
                k,
                Either::Left(WrappedState::new(state.to_vec())),
                RelatedContracts::default(),
                Some(c.clone()),
            )
            .await
            .expect("setup PUT");
        (c, k)
    }

    async fn stored(
        executor: &mut Executor<MockWasmRuntime, MockStateStorage>,
        key: ContractKey,
    ) -> Option<Vec<u8>> {
        match executor.fetch_contract(key, false).await {
            Ok((Some(s), _)) => Some(s.as_ref().to_vec()),
            _ => None,
        }
    }

    /// An error from a rejected upsert says the state was judged invalid, not
    /// that related state was missing or that anything else went wrong.
    fn is_invalid_outcome(err: &crate::contract::ExecutorError) -> bool {
        let m = err.to_string();
        (m.contains("invalid put") || m.contains("invalid outcome"))
            && !m.to_lowercase().contains("related")
    }

    /// T1a/T1b: R is stored as "closed". A supplied "open" must not decide the
    /// outcome, inline or deferrable: the stored state is used, and the result
    /// is the specific "judged invalid" outcome.
    #[tokio::test(flavor = "current_thread")]
    async fn t1_supplied_related_is_not_used_when_store_holds_the_state() {
        for deferrable in [false, true] {
            let mut ex = create_executor().await;
            let (_c, r_key) = put(&mut ex, b"t1_r", b"closed").await;
            let k = make_contract(b"t1_k");
            let k_key = k.key();
            ex.runtime.validate_overrides.insert(
                *k_key.id(),
                ValidateOverride::ValidWhenRelated {
                    ids: vec![*r_key.id()],
                    valid: open,
                },
            );
            let supplied = related_with(*r_key.id(), b"open");
            let state = Either::Left(WrappedState::new(b"k_state".to_vec()));
            let err = if deferrable {
                match ex
                    .upsert_contract_state_deferrable(k_key, state, supplied, Some(k))
                    .await
                {
                    Err(e) => e,
                    other => panic!("deferrable={deferrable}: expected rejection, got {other:?}"),
                }
            } else {
                ex.upsert_contract_state(k_key, state, supplied, Some(k))
                    .await
                    .expect_err("the stored 'closed' state decides")
            };
            assert!(
                is_invalid_outcome(&err),
                "deferrable={deferrable}: judged invalid against the STORED state: {err}"
            );
            assert_eq!(stored(&mut ex, k_key).await, None, "nothing may be stored");
        }
    }

    /// T-a positive half: R is stored as "open" and the caller supplies nothing
    /// (or a "closed" map): the contract validates, and the only place the
    /// "open" can have come from is the store. A resolver that never reads the
    /// store has no related state to give and could not pass this.
    #[tokio::test(flavor = "current_thread")]
    async fn t1b_related_state_is_read_from_the_store() {
        for deferrable in [false, true] {
            let mut ex = create_executor().await;
            let (_c, r_key) = put(&mut ex, b"t1b_r", b"open").await;
            let k = make_contract(b"t1b_k");
            let k_key = k.key();
            ex.runtime.validate_overrides.insert(
                *k_key.id(),
                ValidateOverride::ValidWhenRelated {
                    ids: vec![*r_key.id()],
                    valid: open,
                },
            );
            let supplied = related_with(*r_key.id(), b"closed");
            let state = Either::Left(WrappedState::new(b"k_state".to_vec()));
            if deferrable {
                match ex
                    .upsert_contract_state_deferrable(k_key, state, supplied, Some(k))
                    .await
                {
                    Ok(UpsertOutcome::Completed(_)) => {}
                    other => panic!("deferrable: expected completion, got {other:?}"),
                }
            } else {
                ex.upsert_contract_state(k_key, state, supplied, Some(k))
                    .await
                    .expect("valid against the stored 'open' state");
            }
            assert_eq!(
                stored(&mut ex, k_key).await,
                Some(b"k_state".to_vec()),
                "deferrable={deferrable}"
            );
        }
    }

    /// T2a: R not held, supplied "open", own fetch says "closed" and stores it:
    /// the fetched (stored) state decides.
    /// T2b: the deferrable path defers instead.
    /// T2c: the fetch answers "open" but stores nothing: the answer is not
    /// trusted, and the upsert fails as missing-related.
    #[tokio::test(flavor = "current_thread")]
    async fn t2_unheld_related_comes_from_own_fetch_or_deferral() {
        let r = make_contract(b"t2_r");
        let r_id = *r.key().id();
        for deferrable in [false, true] {
            let mut ex = create_executor().await;
            let k = make_contract(b"t2_k");
            let k_key = k.key();
            ex.runtime.validate_overrides.insert(
                *k_key.id(),
                ValidateOverride::ValidWhenRelated {
                    ids: vec![r_id],
                    valid: open,
                },
            );
            let calls = Rc::new(RefCell::new(0usize));
            let inner = calls.clone();
            crate::contract::executor::runtime::set_test_network_fetch_override(Some(Rc::new(
                move |_| {
                    *inner.borrow_mut() += 1;
                    Ok(WrappedState::new(b"closed".to_vec()))
                },
            )));
            crate::contract::executor::runtime::set_test_fetch_cache(vec![r.clone()]);
            let supplied = related_with(r_id, b"open");
            let state = Either::Left(WrappedState::new(b"k_state".to_vec()));
            if deferrable {
                let out = ex
                    .upsert_contract_state_deferrable(k_key, state, supplied, Some(k))
                    .await;
                match out {
                    Ok(UpsertOutcome::DeferRelated(m)) => assert_eq!(m, vec![r_id]),
                    other => panic!("expected DeferRelated, got {other:?}"),
                }
                assert_eq!(*calls.borrow(), 0, "deferrable mode never fetches inline");
            } else {
                let err = ex
                    .upsert_contract_state(k_key, state, supplied, Some(k))
                    .await
                    .expect_err("own fetch stored 'closed'");
                assert!(is_invalid_outcome(&err), "{err}");
                assert_eq!(*calls.borrow(), 1, "the own fetch ran exactly once");
            }
            crate::contract::executor::runtime::set_test_network_fetch_override(None);
        }

        // T2c: answered but not stored.
        let mut ex = create_executor().await;
        let k = make_contract(b"t2c_k");
        let k_key = k.key();
        ex.runtime.validate_overrides.insert(
            *k_key.id(),
            ValidateOverride::ValidWhenRelated {
                ids: vec![r_id],
                valid: open,
            },
        );
        crate::contract::executor::runtime::set_test_network_fetch_override(Some(Rc::new(|_| {
            Ok(WrappedState::new(b"open".to_vec()))
        })));
        let err = ex
            .upsert_contract_state(
                k_key,
                Either::Left(WrappedState::new(b"k_state".to_vec())),
                RelatedContracts::default(),
                Some(k),
            )
            .await
            .expect_err("an unstored answer is not related state");
        crate::contract::executor::runtime::set_test_network_fetch_override(None);
        assert!(
            err.to_string().to_lowercase().contains("related") && !is_invalid_outcome(&err),
            "must be missing-related, not a verdict: {err}"
        );
        assert_eq!(stored(&mut ex, k_key).await, None);
    }

    /// T4: the first `validate_state` call is given no related state; the second
    /// gets the store-resolved one.
    #[tokio::test(flavor = "current_thread")]
    async fn t4_first_validate_sees_no_caller_bytes() {
        let mut ex = create_executor().await;
        let (_c, r_key) = put(&mut ex, b"t4_r", b"open").await;
        let k = make_contract(b"t4_k");
        let k_key = k.key();
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        ex.runtime.validate_overrides.insert(
            *k_key.id(),
            ValidateOverride::RequestRelatedRecording {
                ids: vec![*r_key.id()],
                seen: seen.clone(),
            },
        );
        ex.upsert_contract_state(
            k_key,
            Either::Left(WrappedState::new(b"k".to_vec())),
            related_with(*r_key.id(), b"open"),
            Some(k),
        )
        .await
        .expect("valid via the stored state");
        assert_eq!(*seen.lock().unwrap(), vec![0, 1]);
    }

    /// K holding S2 (stored under the default always-valid behavior), with an
    /// `update_state` that always refuses, so a full-state upsert of S1 fails to
    /// merge. The caller then installs the `validate_state` behavior to test.
    async fn holding_s2(code: &[u8]) -> (Executor<MockWasmRuntime, MockStateStorage>, ContractKey) {
        let mut ex = create_executor().await;
        let (_c, k) = put(&mut ex, code, b"S2").await;
        ex.runtime.update_overrides.insert(
            *k.id(),
            UpdateOverride::RejectInvalidUpdate {
                reason: "version not newer".into(),
            },
        );
        (ex, k)
    }

    async fn push_s1(
        ex: &mut Executor<MockWasmRuntime, MockStateStorage>,
        k: ContractKey,
        related: RelatedContracts<'static>,
    ) -> Result<UpsertResult, crate::contract::ExecutorError> {
        ex.upsert_contract_state(
            k,
            Either::Left(WrappedState::new(b"S1".to_vec())),
            related,
            None,
        )
        .await
    }

    /// T6: K needs R to judge its stored state; R is held and the state is
    /// valid. The merge rejection is legitimate: S2 stays.
    #[tokio::test(flavor = "current_thread")]
    async fn t6_request_related_local_state_is_judged_with_stored_related() {
        let (mut ex, k) = holding_s2(b"t6_k").await;
        let (_c, r) = put(&mut ex, b"t6_r", b"open").await;
        ex.runtime
            .validate_overrides
            .insert(*k.id(), ValidateOverride::RequestRelated(vec![*r.id()]));
        assert_eq!(
            verdict(&mut ex, &k, b"S2").await,
            LocalVerdict::Valid,
            "judged against the stored R, S2 is valid (not merely 'unknown')"
        );
        let err = push_s1(&mut ex, k, RelatedContracts::default())
            .await
            .expect_err("merge rejection stands");
        assert!(err.is_invalid_update_rejection(), "{err}");
        assert_eq!(stored(&mut ex, k).await, Some(b"S2".to_vec()));
    }

    /// T7: a supplied "closed" must not make the stored state look invalid.
    #[tokio::test(flavor = "current_thread")]
    async fn t7_supplied_related_does_not_condemn_the_stored_state() {
        let (mut ex, k) = holding_s2(b"t7_k").await;
        let (_c, r) = put(&mut ex, b"t7_r", b"open").await;
        ex.runtime.validate_overrides.insert(
            *k.id(),
            ValidateOverride::ValidWhenRelated {
                ids: vec![*r.id()],
                valid: open,
            },
        );
        assert_eq!(verdict(&mut ex, &k, b"S2").await, LocalVerdict::Valid);
        let err = push_s1(&mut ex, k, related_with(*r.id(), b"closed"))
            .await
            .expect_err("merge rejection stands");
        assert!(err.is_invalid_update_rejection(), "{err}");
        assert_eq!(stored(&mut ex, k).await, Some(b"S2".to_vec()));
    }

    fn is_s2(b: &[u8]) -> bool {
        b == b"S2"
    }

    /// T8: a host timeout while judging the stored state is "cannot tell".
    #[tokio::test(flavor = "current_thread")]
    async fn t8_host_timeout_blocks_recovery() {
        let (mut ex, k) = holding_s2(b"t8_k").await;
        ex.runtime
            .validate_overrides
            .insert(*k.id(), ValidateOverride::HostTimeoutWhen(is_s2));
        let r = push_s1(&mut ex, k, RelatedContracts::default()).await;
        assert!(r.is_err(), "a timeout is not a verdict: {r:?}");
        assert_eq!(stored(&mut ex, k).await, Some(b"S2".to_vec()));
    }

    /// G2: a guest-side error on the stored bytes is a definite verdict.
    #[tokio::test(flavor = "current_thread")]
    async fn g2_guest_error_on_stored_state_still_recovers() {
        let (mut ex, k) = holding_s2(b"g2_k").await;
        ex.runtime
            .validate_overrides
            .insert(*k.id(), ValidateOverride::GuestErrorWhen(is_s2));
        push_s1(&mut ex, k, RelatedContracts::default())
            .await
            .expect("recovery replaces the unreadable state");
        assert_eq!(stored(&mut ex, k).await, Some(b"S1".to_vec()));
    }

    /// G1: a stored state that is definitely invalid is still replaced.
    #[tokio::test(flavor = "current_thread")]
    async fn g1_definitely_invalid_stored_state_still_recovers() {
        let (mut ex, k) = holding_s2(b"g1_k").await;
        ex.runtime
            .validate_overrides
            .insert(*k.id(), ValidateOverride::ValidWhen(|s| s != b"S2"));
        push_s1(&mut ex, k, RelatedContracts::default())
            .await
            .expect("recovery replaces the invalid state");
        assert_eq!(stored(&mut ex, k).await, Some(b"S1".to_vec()));
    }

    /// T9: R is not held when the merge fails: the recovery check does not
    /// fetch it, and S2 stays. (The single fetch is the incoming state's own
    /// validation, which runs before the merge.)
    #[tokio::test(flavor = "current_thread")]
    async fn t9_unresolved_related_blocks_recovery_without_fetching() {
        let (mut ex, k) = holding_s2(b"t9_k").await;
        let r = make_contract(b"t9_r");
        let r_id = *r.key().id();
        ex.runtime.validate_overrides.insert(
            *k.id(),
            ValidateOverride::ValidWhenRelated {
                ids: vec![r_id],
                valid: open,
            },
        );
        let calls = Rc::new(RefCell::new(0usize));
        let inner = calls.clone();
        crate::contract::executor::runtime::set_test_network_fetch_override(Some(Rc::new(
            move |_| {
                *inner.borrow_mut() += 1;
                Ok(WrappedState::new(b"open".to_vec()))
            },
        )));
        crate::contract::executor::runtime::set_test_fetch_cache(vec![r]);
        let r = push_s1(&mut ex, k, RelatedContracts::default()).await;
        crate::contract::executor::runtime::set_test_network_fetch_override(None);
        assert!(r.is_err(), "{r:?}");
        assert_eq!(*calls.borrow(), 1, "only the incoming validation fetches");
        assert_eq!(stored(&mut ex, k).await, Some(b"S2".to_vec()));
    }

    /// An unresolved related contract is "cannot tell", never a verdict: the
    /// incoming state is refused as missing-related, not as invalid.
    #[tokio::test(flavor = "current_thread")]
    async fn missing_related_is_never_an_invalid_verdict() {
        let mut ex = create_executor().await;
        let r_id = *make_contract(b"mr_r").key().id();
        let k = make_contract(b"mr_k");
        let k_key = k.key();
        ex.runtime.validate_overrides.insert(
            *k_key.id(),
            ValidateOverride::ValidWhenRelated {
                ids: vec![r_id],
                valid: open,
            },
        );
        let err = ex
            .upsert_contract_state(
                k_key,
                Either::Left(WrappedState::new(b"k".to_vec())),
                RelatedContracts::default(),
                Some(k),
            )
            .await
            .expect_err("related state is unavailable");
        let msg = err.to_string();
        assert!(
            msg.to_lowercase().contains("related") && !msg.contains("invalid outcome"),
            "must surface as missing-related, not Invalid: {msg}"
        );
    }

    /// The classifier's verdict on `state` as K's stored state.
    async fn verdict(
        ex: &mut Executor<MockWasmRuntime, MockStateStorage>,
        k: &ContractKey,
        state: &[u8],
    ) -> LocalVerdict {
        ex.classify_local_for_recovery(
            k,
            &Parameters::from(vec![]),
            &WrappedState::new(state.to_vec()),
        )
        .await
    }

    fn always(_: &[u8]) -> bool {
        true
    }

    /// T-b: R is stored; the stored state is judged invalid against it, so
    /// recovery fires and replaces it. Together with t6/t7 (Valid) this shows
    /// the verdict follows the stored related state.
    #[tokio::test(flavor = "current_thread")]
    async fn t_b_stored_state_invalid_against_stored_related_recovers() {
        let (mut ex, k) = holding_s2(b"tb_k").await;
        let (_c, r) = put(&mut ex, b"tb_r", b"r").await;
        ex.runtime.validate_overrides.insert(
            *k.id(),
            ValidateOverride::ValidWhenStateAndRelated {
                ids: vec![*r.id()],
                valid: |state, _related| state != b"S2",
            },
        );
        assert_eq!(verdict(&mut ex, &k, b"S2").await, LocalVerdict::Invalid);
        push_s1(&mut ex, k, RelatedContracts::default())
            .await
            .expect("recovery replaces the state judged invalid against R");
        assert_eq!(stored(&mut ex, k).await, Some(b"S1".to_vec()));
    }

    /// T-c / F1: every class of failure the HOST can produce while judging the
    /// stored state is `Unknown`; only what the guest itself produced about
    /// those bytes is `Invalid`.
    #[tokio::test(flavor = "current_thread")]
    async fn t_c_classifier_verdict_per_error_class() {
        use crate::wasm_runtime::engine::WasmError;
        use crate::wasm_runtime::{ContractError, ContractExecError, RuntimeInnerError};
        type Mk = fn() -> ContractError;
        let cases: Vec<(&str, Mk, LocalVerdict)> = vec![
            (
                "guest error",
                || {
                    ContractError::from(ContractExecError::ContractError(
                        freenet_stdlib::prelude::ContractError::Deser("x".into()),
                    ))
                },
                LocalVerdict::Invalid,
            ),
            (
                "guest trap",
                || {
                    ContractError::from(RuntimeInnerError::WasmError(WasmError::Runtime(
                        "trap".into(),
                    )))
                },
                LocalVerdict::Invalid,
            ),
            (
                "compute deadline",
                || ContractError::from(ContractExecError::MaxComputeTimeExceeded),
                LocalVerdict::Unknown,
            ),
            (
                "scheduler overload",
                || ContractError::from(ContractExecError::SchedulerOverloaded),
                LocalVerdict::Unknown,
            ),
            (
                "out of gas",
                || ContractError::from(ContractExecError::OutOfGas),
                LocalVerdict::Unknown,
            ),
            (
                "engine out of gas",
                || ContractError::from(RuntimeInnerError::WasmError(WasmError::OutOfGas)),
                LocalVerdict::Unknown,
            ),
            (
                "instantiation",
                || {
                    ContractError::from(RuntimeInnerError::WasmError(WasmError::Instantiation(
                        "x".into(),
                    )))
                },
                LocalVerdict::Unknown,
            ),
            (
                "compile",
                || {
                    ContractError::from(RuntimeInnerError::WasmError(WasmError::Compile(
                        "x".into(),
                    )))
                },
                LocalVerdict::Unknown,
            ),
            (
                "memory",
                || ContractError::from(RuntimeInnerError::WasmError(WasmError::Memory("x".into()))),
                LocalVerdict::Unknown,
            ),
            (
                "io",
                || ContractError::from(RuntimeInnerError::IOError(std::io::Error::other("x"))),
                LocalVerdict::Unknown,
            ),
            (
                "unexpected result",
                || ContractError::from(ContractExecError::UnexpectedResult),
                LocalVerdict::Unknown,
            ),
            (
                "other engine error",
                || {
                    ContractError::from(RuntimeInnerError::WasmError(WasmError::Other(
                        anyhow::anyhow!("x"),
                    )))
                },
                LocalVerdict::Unknown,
            ),
        ];
        for (name, error, expected) in cases {
            let mut ex = create_executor().await;
            let (_c, k) = put(&mut ex, name.as_bytes(), b"S").await;
            ex.runtime.validate_overrides.insert(
                *k.id(),
                ValidateOverride::ErrorWhen {
                    when: always,
                    error,
                },
            );
            assert_eq!(verdict(&mut ex, &k, b"S").await, expected, "{name}");
        }
    }

    /// T-c: the related-state branches of the classifier. Everything the
    /// resolver cannot resolve, every request past depth 1, and a host failure
    /// on the second validation is `Unknown`; the fetch is never run.
    #[tokio::test(flavor = "current_thread")]
    async fn t_c_classifier_related_branches() {
        use crate::wasm_runtime::{ContractError, ContractExecError};
        let r_missing = *make_contract(b"tc_missing").key().id();
        crate::contract::executor::runtime::set_test_network_fetch_override(Some(Rc::new(|id| {
            panic!("the recovery check must never fetch (id={id})")
        })));
        let self_and_many = |k: ContractKey| {
            let mut ids: Vec<ContractInstanceId> = (0..11u8)
                .map(|i| *make_contract(&[b'm', i]).key().id())
                .collect();
            ids.push(*k.id());
            ids
        };
        for case in [
            "empty",
            "self",
            "too_many",
            "missing",
            "depth_two",
            "second_validate_host_error",
        ] {
            let mut ex = create_executor().await;
            let (_c, k) = put(&mut ex, case.as_bytes(), b"S").await;
            let (_rc, r) = put(&mut ex, b"tc_r_stored", b"open").await;
            let ov = match case {
                "empty" => ValidateOverride::EmptyRequestRelated,
                "self" => ValidateOverride::AlwaysRequestRelated(vec![*k.id()]),
                "too_many" => {
                    ValidateOverride::AlwaysRequestRelated(self_and_many(k)[..11].to_vec())
                }
                "missing" => ValidateOverride::RequestRelated(vec![r_missing]),
                "depth_two" => ValidateOverride::AlwaysRequestRelated(vec![*r.id()]),
                _ => ValidateOverride::RequestRelatedThenError {
                    ids: vec![*r.id()],
                    error: || ContractError::from(ContractExecError::MaxComputeTimeExceeded),
                },
            };
            ex.runtime.validate_overrides.insert(*k.id(), ov);
            assert_eq!(
                verdict(&mut ex, &k, b"S").await,
                LocalVerdict::Unknown,
                "{case}"
            );
        }
        crate::contract::executor::runtime::set_test_network_fetch_override(None);
    }

    fn queued(
        update: &[u8],
        related: RelatedContracts<'static>,
    ) -> crate::contract::executor::init_tracker::QueuedOperation {
        crate::contract::executor::init_tracker::QueuedOperation {
            update: Either::Left(WrappedState::new(update.to_vec())),
            related_contracts: related,
            queued_at_nanos: 0,
        }
    }

    /// T-h / F5: a queued operation whose related state this node does not hold
    /// is dropped, never fetched or parked, and the log says that (not "invalid
    /// state"). One whose related state IS held commits; a definitely invalid
    /// one is reported as invalid.
    #[tokio::test(flavor = "current_thread")]
    async fn t_h_queued_replay_outcomes() {
        let params = Parameters::from(vec![]);
        crate::contract::executor::runtime::set_test_network_fetch_override(Some(Rc::new(|id| {
            panic!("queued replay must never fetch (id={id})")
        })));

        // Related state not held: dropped, with the dedicated message.
        let mut ex = create_executor().await;
        let (_c, k) = put(&mut ex, b"th_k", b"S0").await;
        let r_id = *make_contract(b"th_r").key().id();
        ex.runtime.validate_overrides.insert(
            *k.id(),
            ValidateOverride::ValidWhenRelated {
                ids: vec![r_id],
                valid: open,
            },
        );
        let mut installed = WrappedState::new(b"S0".to_vec());
        let (logs, guard) = crate::util::test_log_capture::install();
        let committed = ex
            .replay_queued_ops(
                k,
                &params,
                &mut installed,
                vec![queued(b"S1", related_with(r_id, b"open"))],
                0,
            )
            .await;
        drop(guard);
        let logs = logs.lock().unwrap().clone();
        assert!(!committed);
        assert_eq!(installed.as_ref(), b"S0");
        assert_eq!(stored(&mut ex, k).await, Some(b"S0".to_vec()));
        assert!(
            logs.iter()
                .any(|l| l.starts_with("WARN") && l.contains("related state not held locally")),
            "{logs:?}"
        );
        assert!(
            !logs.iter().any(|l| l.contains("produced invalid state")),
            "{logs:?}"
        );

        // Related state held (stored "open"): the replay commits, using the
        // stored state although the op carried a "closed" map.
        let mut ex = create_executor().await;
        let (_c, k) = put(&mut ex, b"th2_k", b"S0").await;
        let (_rc, r) = put(&mut ex, b"th2_r", b"open").await;
        ex.runtime.validate_overrides.insert(
            *k.id(),
            ValidateOverride::ValidWhenRelated {
                ids: vec![*r.id()],
                valid: open,
            },
        );
        let mut installed = WrappedState::new(b"S0".to_vec());
        let committed = ex
            .replay_queued_ops(
                k,
                &params,
                &mut installed,
                vec![queued(b"S1", related_with(*r.id(), b"closed"))],
                0,
            )
            .await;
        assert!(committed, "valid against the stored related state");
        assert_eq!(stored(&mut ex, k).await, Some(b"S1".to_vec()));

        // Definitely invalid: the original message.
        let mut ex = create_executor().await;
        let (_c, k) = put(&mut ex, b"th3_k", b"S0").await;
        ex.runtime
            .validate_overrides
            .insert(*k.id(), ValidateOverride::ValidWhen(|s| s == b"S0"));
        let mut installed = WrappedState::new(b"S0".to_vec());
        let (logs, guard) = crate::util::test_log_capture::install();
        let committed = ex
            .replay_queued_ops(
                k,
                &params,
                &mut installed,
                vec![queued(b"S1", RelatedContracts::default())],
                0,
            )
            .await;
        drop(guard);
        let logs = logs.lock().unwrap().clone();
        assert!(!committed);
        assert!(
            logs.iter().any(|l| l.contains("produced invalid state")),
            "{logs:?}"
        );
        crate::contract::executor::runtime::set_test_network_fetch_override(None);
    }

    // ---- source pins (T5, T10) -------------------------------------------

    /// Body of the fn whose signature starts with `prefix`, by brace depth.
    ///
    /// Braces inside `//` comments and "string literals" are skipped, so only
    /// code braces count. Raw strings, byte strings and `'{'` char literals are
    /// not handled, so the region is checked: one that ran into a test module
    /// (where the pins' anchors exist as literals) or that is not a block
    /// fails loudly instead of letting a pin pass vacuously.
    fn fn_body<'a>(src: &'a str, prefix: &str) -> &'a str {
        let start = src
            .find(prefix)
            .unwrap_or_else(|| panic!("could not find {prefix}"));
        let open = start + src[start..].find('{').expect("fn body");
        let mut depth = 0i32;
        let mut chars = src[open..].char_indices().peekable();
        while let Some((i, ch)) = chars.next() {
            match ch {
                '/' if matches!(chars.peek(), Some((_, '/'))) => {
                    for (_, c) in chars.by_ref() {
                        if c == '\n' {
                            break;
                        }
                    }
                }
                '"' => {
                    while let Some((_, c)) = chars.next() {
                        match c {
                            '\\' => {
                                chars.next();
                            }
                            '"' => break,
                            _ => {}
                        }
                    }
                }
                '{' => depth += 1,
                '}' => {
                    depth -= 1;
                    if depth == 0 {
                        let region = &src[open..open + i + 1];
                        for forbidden in ["#[test]", "mod related_state_resolution"] {
                            assert!(
                                !region.contains(forbidden),
                                "{prefix}: region ran into a test module (contains `{forbidden}`)"
                            );
                        }
                        return region;
                    }
                }
                _ => {}
            }
        }
        panic!("unterminated body for {prefix}");
    }

    /// Strip `//` comment text so commented-out code cannot satisfy or defeat a pin.
    fn code_only(body: &str) -> String {
        body.lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n")
    }

    const EXECUTOR_SRC: &str = include_str!("../runtime/executor_impl.rs");
    const PUT_SRC: &str = include_str!("../../../operations/put/op_ctx_task.rs");
    const UPDATE_SRC: &str = include_str!("../../../operations/update/op_ctx_task.rs");

    /// T5: the queued-operation replay validates through the store-resolved path
    /// and never with the queued op's own map; the recovery check never reads a
    /// caller map or fetches.
    #[test]
    fn t5_executor_never_validates_with_a_caller_map() {
        let upsert = code_only(fn_body(
            EXECUTOR_SRC,
            "pub(in crate::contract::executor) async fn bridged_upsert_contract_state_inner(",
        ));
        assert!(
            !upsert.contains("&op.related_contracts"),
            "queued replay must not hand the op's related map to validate_state"
        );
        assert!(
            !upsert.contains(".validate_state("),
            "the upsert body validates only through fetch_related_for_validation \
             or classify_local_for_recovery"
        );
        assert!(upsert.contains("classify_local_for_recovery("));
        assert!(
            upsert.contains("replay_queued_ops("),
            "the upsert replays queued operations through replay_queued_ops"
        );
        let replay = code_only(fn_body(EXECUTOR_SRC, "async fn replay_queued_ops("));
        assert!(
            !replay.contains("&op.related_contracts"),
            "queued replay must not hand the op's related map to validate_state"
        );
        assert!(!replay.contains(".validate_state("));
        assert!(
            squash(&replay).contains("fetch_related_for_validation(&key,params,&new_state,true"),
            "queued replay validates through the store-resolved, deferring path"
        );
        let validate = code_only(fn_body(
            EXECUTOR_SRC,
            "async fn fetch_related_for_validation(",
        ));
        assert!(!validate.contains("initial_related"));
        assert!(validate.contains("RelatedContracts::default()"));
        let classify = code_only(fn_body(
            EXECUTOR_SRC,
            "async fn classify_local_for_recovery(",
        ));
        assert!(classify.contains("RelatedResolveMode::LocalOnly"));
        assert!(!classify.contains("Network"));
        assert!(!classify.contains("fetch_related_via_network"));
        let resolve = code_only(fn_body(EXECUTOR_SRC, "async fn resolve_related_verified("));
        assert!(
            !resolve.contains("RelatedContracts<"),
            "the resolver never reads a caller map"
        );
    }

    /// An install whose replayed operations already fanned out emits nothing
    /// itself, so it must settle its caller's broadcast coverage. A pin, because
    /// nothing can queue an operation while the install holds the executor.
    #[test]
    fn an_install_that_skips_its_fan_out_settles_its_coverage() {
        let upsert = squash(&code_only(fn_body(
            EXECUTOR_SRC,
            "pub(in crate::contract::executor) async fn bridged_upsert_contract_state_inner(",
        )));
        assert!(upsert.contains(concat!(
            "ifreplay_committed{ifletSome(op_manager)=&self.op_manager{",
            "op_manager.broadcast_coverage.no_fan_out(key.id());"
        )));
    }

    /// Whitespace-free form of `src`, so a rustfmt reflow cannot defeat a match.
    fn squash(src: &str) -> String {
        src.chars().filter(|c| !c.is_whitespace()).collect()
    }

    /// T10: relay drivers do not apply a peer's related map; they still forward it.
    ///
    /// The applied map is chosen by `if apply_related_map { <map> } else {
    /// RelatedContracts::default() }`, so swapping the branches (which would
    /// apply a peer's map and drop a local client's) fails here. The map the
    /// driver FORWARDS stays the one that arrived.
    #[test]
    fn t10_relay_drivers_do_not_apply_peer_related_maps() {
        let put = code_only(PUT_SRC);
        let squashed = squash(&put);
        let guarded_clone =
            "ifapply_related_map{related_contracts.clone()}else{RelatedContracts::default()}";
        let guarded_move =
            "ifapply_related_map{related_contracts}else{RelatedContracts::default()}";
        // The three scatter-disabled test stores of the plain relay.
        assert_eq!(
            squashed.matches(guarded_clone).count(),
            3,
            "the three scatter-disabled stores"
        );
        // The executor store both relay drivers share (`relay_put_store_or_skip`).
        assert_eq!(
            squashed.matches(guarded_move).count(),
            1,
            "the shared relay store"
        );
        // Each store takes the guarded expression and nothing else.
        let mut sites = 0;
        let mut rest = put.as_str();
        while let Some(i) =
            rest.find("relay_put_store_locally(\n        op_manager,\n        incoming_tx")
        {
            let call = squash(&rest[i..(i + 700).min(rest.len())]);
            assert!(
                call.contains(guarded_clone) || call.contains(guarded_move),
                "relay store must apply the map only through the guard: {call}"
            );
            sites += 1;
            rest = &rest[i + 10..];
        }
        assert_eq!(
            sites, 1,
            "the one store both relay PUT drivers (plain and streaming) share"
        );

        // The guard is the node's own client attempt, not an address match alone.
        let helper = squash(fn_body(&put, "fn put_applies_related_map("));
        assert!(
            helper
                .contains("originator_loopback&&op_manager.attempt_hop_registry().is_registered("),
            "{helper}"
        );

        // What is forwarded on the wire is still the map that arrived.
        let driver = squash(fn_body(&put, "async fn drive_relay_put<"));
        assert!(
            driver.contains("related_contracts:related_contracts.clone(),"),
            "the forwarded streaming payload must carry the arriving map"
        );
        assert!(
            driver.contains("relay_put_replicate_forward(op_manager,next_addr,key,contract.clone(),related_contracts.clone(),"),
            "the terminus replication must forward the arriving map"
        );

        let update = code_only(UPDATE_SRC);
        for sig in [
            "async fn drive_relay_request_update(",
            "async fn drive_relay_request_update_streaming(",
        ] {
            let body = fn_body(&update, sig);
            let at = body.find("super::update_contract(").expect("apply call");
            let call = &body[at..(at + 400).min(body.len())];
            assert!(
                call.contains("RelatedContracts::default()"),
                "{sig}: {call}"
            );
        }
    }

    const GET_SRC: &str = include_str!("../../../operations/get/op_ctx_task.rs");

    /// F3: the related state handed to validation after an own fetch is a STORE
    /// re-read, and that holds only if the sub-op GET answers from the store
    /// after caching. Pins both halves: the resolver re-reads the store for every
    /// id after the fetch, and `drive_sub_op_get` builds `Found` from a store
    /// query issued after `cache_contract_locally`.
    #[test]
    fn f3_own_fetch_results_are_store_backed() {
        let resolve = code_only(fn_body(EXECUTOR_SRC, "async fn resolve_related_verified("));
        let fetch_at = resolve.find("fetch_related_via_network(").expect("fetch");
        let reread_at = resolve
            .find("self.state_store.get(&full_key).await.ok()")
            .expect("the resolver must re-read the store after the fetch");
        assert!(fetch_at < reread_at, "re-read must come after the fetch");
        assert!(
            resolve.contains("missing_related(*id)"),
            "a fetched id absent from the store is missing-related"
        );
        // The fetch's own answer is never inserted into the map.
        assert!(
            !resolve.contains("related_map.insert(id, Some(res"),
            "the fetch answer must not be used as related state"
        );

        let sub_op = code_only(fn_body(GET_SRC, "async fn drive_sub_op_get("));
        let cache_at = sub_op.find("cache_contract_locally(").expect("cache");
        let query_at = sub_op
            .find("ContractHandlerEvent::GetQuery")
            .expect("the answer is a store query");
        let found_at = sub_op
            .find("SubOpGetOutcome::Found(")
            .expect("found outcome");
        assert!(
            cache_at < query_at && query_at < found_at,
            "drive_sub_op_get must cache, then query the store, then answer Found from it"
        );
    }
}
