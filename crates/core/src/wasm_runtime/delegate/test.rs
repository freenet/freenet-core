use chacha20poly1305::{
    XChaCha20Poly1305,
    aead::{AeadCore, KeyInit, OsRng},
};
use freenet_stdlib::prelude::*;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;

use crate::util::tests::get_temp_dir;

use super::super::{
    ContractStore, Runtime, RuntimeResult, SecretsStore, delegate_store::DelegateStore,
    engine::InstanceHandle,
};
use super::*;

const TEST_DELEGATE_2: &str = "test_delegate_2";

/// The parameters a fixture delegate was built with. A run must be given
/// these: parameters that do not derive the key are refused.
#[allow(clippy::wildcard_enum_match_arm)]
fn container_params(d: &DelegateContainer) -> Parameters<'static> {
    match d {
        DelegateContainer::Wasm(DelegateWasmAPIVersion::V1(d)) => d.params().clone().into_owned(),
        _ => unreachable!("fixtures are V1 WASM delegates"),
    }
}

/// Message types for test-delegate-2 (host function API)
mod delegate2_messages {
    use super::*;

    #[derive(Debug, Serialize, Deserialize)]
    pub enum InboundAppMessage {
        CreateInboxRequest,
        PleaseSignMessage(Vec<u8>),
        WriteContext(Vec<u8>),
        ReadContext,
        ClearContext,
        IncrementCounter,
        HasSecret(Vec<u8>),
        GetNonExistentSecret(Vec<u8>),
        StoreSecret {
            key: Vec<u8>,
            value: Vec<u8>,
        },
        RemoveSecret(Vec<u8>),
        WriteLargeContext(usize),
        StoreLargeSecret {
            key: Vec<u8>,
            size: usize,
        },
        ReadWriteRead {
            key: Vec<u8>,
            value: Vec<u8>,
        },
        ReadThenRemove {
            read_key: Vec<u8>,
            remove_key: Vec<u8>,
        },
        ReplyThenUpdateContext(Vec<u8>),
    }

    #[derive(Debug, Serialize, Deserialize)]
    pub enum OutboundAppMessage {
        CreateInboxResponse(Vec<u8>),
        MessageSigned(Vec<u8>),
        ContextData(Vec<u8>),
        CounterValue(u32),
        SecretExists(bool),
        SecretResult(Option<Vec<u8>>),
        ContextWritten,
        ContextCleared,
        SecretStored,
        SecretRemoved,
        LargeContextWritten(usize),
        LargeSecretStored(usize),
        SecretStoreFailed,
    }
}

/// Execution budget for the delegate test fixtures.
///
/// `RuntimeConfig::max_execution_seconds` defaults to 5.0, which is a
/// PRODUCTION policy — how long a delegate may occupy an executor — and it is
/// enforced as WALL CLOCK: `epoch_deadline_ticks` turns it into 51 ticks of a
/// 100 ms process-global epoch ticker. That clock keeps running while the guest
/// is blocked inside a HOST call, and the epoch trap cannot fire until control
/// returns to the guest, so the budget is spent on the node's own file I/O and
/// XChaCha20-Poly1305 as much as on delegate code.
///
/// These fixtures assert functional behaviour, not that policy, and one of them
/// sits on the boundary by construction: `test_large_secret_data` drives ~2 MiB
/// of AEAD through host calls for a single 1 MiB secret, in a build where that
/// crypto is monomorphised into `crates/core` at opt-level 0 — the
/// `[profile.dev.package."*"] opt-level = 3` override in the workspace manifest
/// covers dependency PACKAGES, not generic code instantiated in the local
/// crate. On a loaded machine, or a CI runner running the suite in parallel
/// under nextest, that legitimately exceeds 5 s of wall clock and the guest is
/// epoch-trapped as `WasmError::Timeout` — a failure that says nothing about
/// the code under test. Measured on a 16-core box: 0 failures in 28 runs below
/// load average 50, and failures on BOTH `main` and a feature branch above it.
///
/// So `setup_runtime` sets the budget explicitly instead of inheriting the
/// production one. NOT a completed sweep: `setup_runtime_with_params`,
/// `bare_runtime` and the tests that build a
/// `Runtime` inline still inherit the production 5.0 s. They are not known to
/// flake on it, and widening this to every delegate fixture is a larger change
/// than the one flake in hand justified, so it was left deliberately rather
/// than overlooked. Point them here if the same timeout shows up in them.
///
/// 60 s is generous but still bounded, so a delegate test that genuinely wedges
/// fails rather than hanging forever.
///
/// Nothing here weakens timeout coverage. The real epoch-trap coverage — a
/// guest actually being interrupted — lives in `engine::wasmtime_engine`'s own
/// tests, which drive WASM directly and set their own budgets.
/// `wasm_runtime::tests::execution_handling` also asserts timeout behaviour,
/// but it simulates a polling loop and never runs WASM, so it is untouched by
/// this constant for a different reason than I first wrote here.
///
/// This does not make the wall-clock accounting correct — a real delegate
/// storing a large secret on a busy node can still be charged for the host's
/// crypto and I/O. That is tracked separately; this constant only stops a unit
/// test from being gated on it.
fn delegate_fixture_config() -> super::super::runtime::RuntimeConfig {
    super::super::runtime::RuntimeConfig {
        max_execution_seconds: 60.0,
        ..Default::default()
    }
}

async fn setup_runtime(
    name: &str,
) -> Result<(DelegateContainer, Runtime, tempfile::TempDir), Box<dyn std::error::Error>> {
    use crate::contract::storages::Storage;
    let temp_dir = get_temp_dir();
    let contracts_dir = temp_dir.path().join("contracts");
    let delegates_dir = temp_dir.path().join("delegates");
    let secrets_dir = temp_dir.path().join("secrets");

    let db = Storage::new(temp_dir.path()).await?;
    let contract_store = ContractStore::new(contracts_dir, 10_000, db.clone())?;
    let delegate_store = DelegateStore::new(delegates_dir, 10_000, db.clone())?;
    let secret_store = SecretsStore::new(secrets_dir, Default::default(), db)?;

    let mut runtime = Runtime::build_with_config(
        contract_store,
        delegate_store,
        secret_store,
        false,
        delegate_fixture_config(),
    )
    .unwrap();

    let delegate = {
        let bytes = super::super::tests::get_test_module(name)?;
        DelegateContainer::Wasm(DelegateWasmAPIVersion::V1(Delegate::from((
            &bytes.into(),
            &vec![].into(),
        ))))
    };
    runtime
        .delegate_store
        .store_delegate(delegate.clone())
        .expect("fixture delegate must store: Delegate::from derives its key");

    let key = XChaCha20Poly1305::generate_key(&mut OsRng);
    let cipher = XChaCha20Poly1305::new(&key);
    let nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);
    let _registered = runtime
        .secret_store
        .register_delegate(delegate.key().clone(), cipher, nonce);

    Ok((delegate, runtime, temp_dir))
}

const TEST_DELEGATE_CAPABILITIES: &str = "test_delegate_capabilities";

/// Message types for test-delegate-capabilities (must match the delegate's types)
mod capabilities_messages {
    use super::*;

    #[derive(Debug, Serialize, Deserialize)]
    #[allow(clippy::enum_variant_names)]
    pub enum DelegateCommand {
        GetContractState {
            contract_id: ContractInstanceId,
        },
        GetMultipleContractStates {
            contract_ids: Vec<ContractInstanceId>,
        },
        GetContractWithEcho {
            contract_id: ContractInstanceId,
            echo_message: String,
        },
        PutContractState {
            contract: ContractContainer,
            state: Vec<u8>,
        },
        UpdateContractState {
            contract_id: ContractInstanceId,
            state: Vec<u8>,
        },
        SubscribeContract {
            contract_id: ContractInstanceId,
        },
    }

    #[derive(Debug, Serialize, Deserialize)]
    pub enum DelegateResponse {
        ContractState {
            contract_id: ContractInstanceId,
            state: Option<Vec<u8>>,
        },
        MultipleContractStates {
            results: Vec<(ContractInstanceId, Option<Vec<u8>>)>,
        },
        Echo {
            message: String,
        },
        ContractPutResult {
            contract_id: ContractInstanceId,
            success: bool,
            error: Option<String>,
        },
        ContractUpdateResult {
            contract_id: ContractInstanceId,
            success: bool,
            error: Option<String>,
        },
        ContractSubscribeResult {
            contract_id: ContractInstanceId,
            success: bool,
            error: Option<String>,
        },
        ContractNotificationReceived {
            contract_id: ContractInstanceId,
            new_state: Vec<u8>,
        },
        Error {
            message: String,
        },
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_get_contract_request_response() -> Result<(), Box<dyn std::error::Error>> {
    use capabilities_messages::*;

    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_CAPABILITIES).await?;
    let target_contract_id = ContractInstanceId::new([42u8; 32]);
    let _app_id = ContractInstanceId::new([1u8; 32]);

    let command = DelegateCommand::GetContractState {
        contract_id: target_contract_id,
    };
    let payload = bincode::serialize(&command)?;
    let app_msg = ApplicationMessage::new(payload);

    let outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(app_msg)],
    )?;

    assert_eq!(outbound.len(), 1, "Expected exactly one outbound message");
    let contract_request = match &outbound[0] {
        OutboundDelegateMsg::GetContractRequest(req) => req.clone(),
        other @ OutboundDelegateMsg::ApplicationMessage(_)
        | other @ OutboundDelegateMsg::RequestUserInput(_)
        | other @ OutboundDelegateMsg::ContextUpdated(_)
        | other @ OutboundDelegateMsg::PutContractRequest(_)
        | other @ OutboundDelegateMsg::UpdateContractRequest(_)
        | other @ OutboundDelegateMsg::SubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected GetContractRequest, got {:?}", other)
        }
    };
    assert_eq!(contract_request.contract_id, target_contract_id);
    assert!(!contract_request.processed);

    let contract_state = vec![1, 2, 3, 4, 5];
    let response = InboundDelegateMsg::GetContractResponse(GetContractResponse {
        contract_id: target_contract_id,
        state: Some(WrappedState::new(contract_state.clone())),
        context: contract_request.context.clone(),
    });

    let final_outbound =
        runtime.inbound_app_message(delegate.key(), &vec![].into(), None, None, vec![response])?;

    assert_eq!(final_outbound.len(), 1);
    let final_msg = match &final_outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(msg) => msg,
        other @ OutboundDelegateMsg::RequestUserInput(_)
        | other @ OutboundDelegateMsg::ContextUpdated(_)
        | other @ OutboundDelegateMsg::GetContractRequest(_)
        | other @ OutboundDelegateMsg::PutContractRequest(_)
        | other @ OutboundDelegateMsg::UpdateContractRequest(_)
        | other @ OutboundDelegateMsg::SubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage, got {:?}", other)
        }
    };
    assert!(final_msg.processed);

    let response: DelegateResponse = bincode::deserialize(&final_msg.payload)?;
    match response {
        DelegateResponse::ContractState { contract_id, state } => {
            assert_eq!(contract_id, target_contract_id);
            assert_eq!(state, Some(contract_state));
        }
        other @ DelegateResponse::MultipleContractStates { .. }
        | other @ DelegateResponse::Echo { .. }
        | other @ DelegateResponse::ContractPutResult { .. }
        | other @ DelegateResponse::ContractUpdateResult { .. }
        | other @ DelegateResponse::ContractSubscribeResult { .. }
        | other @ DelegateResponse::ContractNotificationReceived { .. }
        | other @ DelegateResponse::Error { .. } => {
            panic!("Expected ContractState response, got {:?}", other)
        }
    }

    std::mem::drop(temp_dir);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_get_contract_not_found() -> Result<(), Box<dyn std::error::Error>> {
    use capabilities_messages::*;

    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_CAPABILITIES).await?;
    let target_contract_id = ContractInstanceId::new([99u8; 32]);
    let _app_id = ContractInstanceId::new([1u8; 32]);

    let command = DelegateCommand::GetContractState {
        contract_id: target_contract_id,
    };
    let payload = bincode::serialize(&command)?;
    let app_msg = ApplicationMessage::new(payload);

    let outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(app_msg)],
    )?;

    let contract_request = match &outbound[0] {
        OutboundDelegateMsg::GetContractRequest(req) => req.clone(),
        other @ OutboundDelegateMsg::ApplicationMessage(_)
        | other @ OutboundDelegateMsg::RequestUserInput(_)
        | other @ OutboundDelegateMsg::ContextUpdated(_)
        | other @ OutboundDelegateMsg::PutContractRequest(_)
        | other @ OutboundDelegateMsg::UpdateContractRequest(_)
        | other @ OutboundDelegateMsg::SubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected GetContractRequest, got {:?}", other)
        }
    };

    let response = InboundDelegateMsg::GetContractResponse(GetContractResponse {
        contract_id: target_contract_id,
        state: None,
        context: contract_request.context.clone(),
    });

    let final_outbound =
        runtime.inbound_app_message(delegate.key(), &vec![].into(), None, None, vec![response])?;

    let final_msg = match &final_outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(msg) => msg,
        other @ OutboundDelegateMsg::RequestUserInput(_)
        | other @ OutboundDelegateMsg::ContextUpdated(_)
        | other @ OutboundDelegateMsg::GetContractRequest(_)
        | other @ OutboundDelegateMsg::PutContractRequest(_)
        | other @ OutboundDelegateMsg::UpdateContractRequest(_)
        | other @ OutboundDelegateMsg::SubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage, got {:?}", other)
        }
    };

    let response: DelegateResponse = bincode::deserialize(&final_msg.payload)?;
    match response {
        DelegateResponse::ContractState { state, .. } => {
            assert!(state.is_none());
        }
        other @ DelegateResponse::MultipleContractStates { .. }
        | other @ DelegateResponse::Echo { .. }
        | other @ DelegateResponse::ContractPutResult { .. }
        | other @ DelegateResponse::ContractUpdateResult { .. }
        | other @ DelegateResponse::ContractSubscribeResult { .. }
        | other @ DelegateResponse::ContractNotificationReceived { .. }
        | other @ DelegateResponse::Error { .. } => {
            panic!("Expected ContractState response, got {:?}", other)
        }
    }

    std::mem::drop(temp_dir);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_multiple_contract_requests() -> Result<(), Box<dyn std::error::Error>> {
    use capabilities_messages::*;

    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_CAPABILITIES).await?;

    let contract1 = ContractInstanceId::new([1u8; 32]);
    let contract2 = ContractInstanceId::new([2u8; 32]);
    let contract3 = ContractInstanceId::new([3u8; 32]);
    let _app_id = ContractInstanceId::new([10u8; 32]);

    let command = DelegateCommand::GetMultipleContractStates {
        contract_ids: vec![contract1, contract2, contract3],
    };
    let payload = bincode::serialize(&command)?;
    let app_msg = ApplicationMessage::new(payload);

    let outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(app_msg)],
    )?;

    assert_eq!(outbound.len(), 1);
    let req1 = match &outbound[0] {
        OutboundDelegateMsg::GetContractRequest(req) => req.clone(),
        other @ OutboundDelegateMsg::ApplicationMessage(_)
        | other @ OutboundDelegateMsg::RequestUserInput(_)
        | other @ OutboundDelegateMsg::ContextUpdated(_)
        | other @ OutboundDelegateMsg::PutContractRequest(_)
        | other @ OutboundDelegateMsg::UpdateContractRequest(_)
        | other @ OutboundDelegateMsg::SubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected GetContractRequest, got {:?}", other)
        }
    };
    assert_eq!(req1.contract_id, contract1);

    let response1 = InboundDelegateMsg::GetContractResponse(GetContractResponse {
        contract_id: contract1,
        state: Some(WrappedState::new(vec![1, 1, 1])),
        context: req1.context,
    });

    let outbound2 =
        runtime.inbound_app_message(delegate.key(), &vec![].into(), None, None, vec![response1])?;

    assert_eq!(outbound2.len(), 1);
    let req2 = match &outbound2[0] {
        OutboundDelegateMsg::GetContractRequest(req) => req.clone(),
        other @ OutboundDelegateMsg::ApplicationMessage(_)
        | other @ OutboundDelegateMsg::RequestUserInput(_)
        | other @ OutboundDelegateMsg::ContextUpdated(_)
        | other @ OutboundDelegateMsg::PutContractRequest(_)
        | other @ OutboundDelegateMsg::UpdateContractRequest(_)
        | other @ OutboundDelegateMsg::SubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected GetContractRequest for contract2, got {:?}", other)
        }
    };
    assert_eq!(req2.contract_id, contract2);

    let response2 = InboundDelegateMsg::GetContractResponse(GetContractResponse {
        contract_id: contract2,
        state: Some(WrappedState::new(vec![2, 2, 2])),
        context: req2.context,
    });

    let outbound3 =
        runtime.inbound_app_message(delegate.key(), &vec![].into(), None, None, vec![response2])?;

    assert_eq!(outbound3.len(), 1);
    let req3 = match &outbound3[0] {
        OutboundDelegateMsg::GetContractRequest(req) => req.clone(),
        other @ OutboundDelegateMsg::ApplicationMessage(_)
        | other @ OutboundDelegateMsg::RequestUserInput(_)
        | other @ OutboundDelegateMsg::ContextUpdated(_)
        | other @ OutboundDelegateMsg::PutContractRequest(_)
        | other @ OutboundDelegateMsg::UpdateContractRequest(_)
        | other @ OutboundDelegateMsg::SubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected GetContractRequest for contract3, got {:?}", other)
        }
    };
    assert_eq!(req3.contract_id, contract3);

    let response3 = InboundDelegateMsg::GetContractResponse(GetContractResponse {
        contract_id: contract3,
        state: Some(WrappedState::new(vec![3, 3, 3])),
        context: req3.context,
    });

    let final_outbound =
        runtime.inbound_app_message(delegate.key(), &vec![].into(), None, None, vec![response3])?;

    assert_eq!(final_outbound.len(), 1);
    let final_msg = match &final_outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(msg) => msg,
        other @ OutboundDelegateMsg::RequestUserInput(_)
        | other @ OutboundDelegateMsg::ContextUpdated(_)
        | other @ OutboundDelegateMsg::GetContractRequest(_)
        | other @ OutboundDelegateMsg::PutContractRequest(_)
        | other @ OutboundDelegateMsg::UpdateContractRequest(_)
        | other @ OutboundDelegateMsg::SubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage, got {:?}", other)
        }
    };
    assert!(final_msg.processed);

    let response: DelegateResponse = bincode::deserialize(&final_msg.payload)?;
    match response {
        DelegateResponse::MultipleContractStates { results } => {
            assert_eq!(results.len(), 3);
            assert_eq!(results[0].0, contract1);
            assert_eq!(results[0].1, Some(vec![1, 1, 1]));
            assert_eq!(results[1].0, contract2);
            assert_eq!(results[1].1, Some(vec![2, 2, 2]));
            assert_eq!(results[2].0, contract3);
            assert_eq!(results[2].1, Some(vec![3, 3, 3]));
        }
        other @ DelegateResponse::ContractState { .. }
        | other @ DelegateResponse::Echo { .. }
        | other @ DelegateResponse::ContractPutResult { .. }
        | other @ DelegateResponse::ContractUpdateResult { .. }
        | other @ DelegateResponse::ContractSubscribeResult { .. }
        | other @ DelegateResponse::ContractNotificationReceived { .. }
        | other @ DelegateResponse::Error { .. } => {
            panic!("Expected MultipleContractStates, got {:?}", other)
        }
    }

    std::mem::drop(temp_dir);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_message_accumulation() -> Result<(), Box<dyn std::error::Error>> {
    use capabilities_messages::*;

    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_CAPABILITIES).await?;

    let contract_id = ContractInstanceId::new([42u8; 32]);
    let _app_id = ContractInstanceId::new([1u8; 32]);
    let echo_message = "Hello from test!".to_string();

    let command = DelegateCommand::GetContractWithEcho {
        contract_id,
        echo_message: echo_message.clone(),
    };
    let payload = bincode::serialize(&command)?;
    let app_msg = ApplicationMessage::new(payload);

    let outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(app_msg)],
    )?;

    assert_eq!(outbound.len(), 2);

    let contract_request = outbound
        .iter()
        .find_map(|msg| match msg {
            OutboundDelegateMsg::GetContractRequest(req) => Some(req.clone()),
            OutboundDelegateMsg::ApplicationMessage(_)
            | OutboundDelegateMsg::RequestUserInput(_)
            | OutboundDelegateMsg::ContextUpdated(_)
            | OutboundDelegateMsg::PutContractRequest(_)
            | OutboundDelegateMsg::UpdateContractRequest(_)
            | OutboundDelegateMsg::SubscribeContractRequest(_)
            | OutboundDelegateMsg::UnsubscribeContractRequest(_)
            | OutboundDelegateMsg::SendDelegateMessage(_) => None,
        })
        .expect("Expected a GetContractRequest");
    assert_eq!(contract_request.contract_id, contract_id);

    let echo_msg = outbound
        .iter()
        .find_map(|msg| match msg {
            OutboundDelegateMsg::ApplicationMessage(m) => Some(m.clone()),
            OutboundDelegateMsg::RequestUserInput(_)
            | OutboundDelegateMsg::ContextUpdated(_)
            | OutboundDelegateMsg::GetContractRequest(_)
            | OutboundDelegateMsg::PutContractRequest(_)
            | OutboundDelegateMsg::UpdateContractRequest(_)
            | OutboundDelegateMsg::SubscribeContractRequest(_)
            | OutboundDelegateMsg::UnsubscribeContractRequest(_)
            | OutboundDelegateMsg::SendDelegateMessage(_) => None,
        })
        .expect("Expected an ApplicationMessage (Echo)");
    assert!(echo_msg.processed);

    let echo_response: DelegateResponse = bincode::deserialize(&echo_msg.payload)?;
    match echo_response {
        DelegateResponse::Echo { message } => {
            assert_eq!(message, echo_message);
        }
        other @ DelegateResponse::ContractState { .. }
        | other @ DelegateResponse::MultipleContractStates { .. }
        | other @ DelegateResponse::ContractPutResult { .. }
        | other @ DelegateResponse::ContractUpdateResult { .. }
        | other @ DelegateResponse::ContractSubscribeResult { .. }
        | other @ DelegateResponse::ContractNotificationReceived { .. }
        | other @ DelegateResponse::Error { .. } => {
            panic!("Expected Echo response, got {:?}", other)
        }
    }

    let contract_response = InboundDelegateMsg::GetContractResponse(GetContractResponse {
        contract_id,
        state: Some(WrappedState::new(vec![1, 2, 3, 4])),
        context: contract_request.context,
    });

    let final_outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![contract_response],
    )?;

    assert_eq!(final_outbound.len(), 1);
    let final_msg = match &final_outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(msg) => msg,
        other @ OutboundDelegateMsg::RequestUserInput(_)
        | other @ OutboundDelegateMsg::ContextUpdated(_)
        | other @ OutboundDelegateMsg::GetContractRequest(_)
        | other @ OutboundDelegateMsg::PutContractRequest(_)
        | other @ OutboundDelegateMsg::UpdateContractRequest(_)
        | other @ OutboundDelegateMsg::SubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage, got {:?}", other)
        }
    };

    let response: DelegateResponse = bincode::deserialize(&final_msg.payload)?;
    match response {
        DelegateResponse::ContractState {
            contract_id: id,
            state,
        } => {
            assert_eq!(id, contract_id);
            assert_eq!(state, Some(vec![1, 2, 3, 4]));
        }
        other @ DelegateResponse::MultipleContractStates { .. }
        | other @ DelegateResponse::Echo { .. }
        | other @ DelegateResponse::ContractPutResult { .. }
        | other @ DelegateResponse::ContractUpdateResult { .. }
        | other @ DelegateResponse::ContractSubscribeResult { .. }
        | other @ DelegateResponse::ContractNotificationReceived { .. }
        | other @ DelegateResponse::Error { .. } => {
            panic!("Expected ContractState response, got {:?}", other)
        }
    }

    std::mem::drop(temp_dir);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn validate_host_function_delegate() -> Result<(), Box<dyn std::error::Error>> {
    use delegate2_messages::{InboundAppMessage, OutboundAppMessage};

    let contract = WrappedContract::new(
        Arc::new(ContractCode::from(vec![1])),
        Parameters::from(vec![]),
    );
    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;
    let _app = ContractInstanceId::try_from(contract.key.to_string()).unwrap();

    let payload: Vec<u8> = bincode::serialize(&InboundAppMessage::CreateInboxRequest).unwrap();
    let create_msg = ApplicationMessage::new(payload);
    let inbound = InboundDelegateMsg::ApplicationMessage(create_msg);
    let outbound =
        runtime.inbound_app_message(delegate.key(), &vec![].into(), None, None, vec![inbound])?;

    let expected_payload =
        bincode::serialize(&OutboundAppMessage::CreateInboxResponse(vec![1])).unwrap();
    assert_eq!(outbound.len(), 1);
    assert!(matches!(
        outbound.first(),
        Some(OutboundDelegateMsg::ApplicationMessage(msg)) if *msg.payload == expected_payload
    ));

    let payload: Vec<u8> =
        bincode::serialize(&InboundAppMessage::PleaseSignMessage(vec![1, 2, 3])).unwrap();
    let sign_msg = ApplicationMessage::new(payload);
    let inbound = InboundDelegateMsg::ApplicationMessage(sign_msg);
    let outbound =
        runtime.inbound_app_message(delegate.key(), &vec![].into(), None, None, vec![inbound])?;

    let expected_payload =
        bincode::serialize(&OutboundAppMessage::MessageSigned(vec![4, 5, 2])).unwrap();
    assert_eq!(outbound.len(), 1);
    assert!(matches!(
        outbound.first(),
        Some(OutboundDelegateMsg::ApplicationMessage(msg)) if *msg.payload == expected_payload
    ));

    std::mem::drop(temp_dir);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_context_persistence_within_call() -> Result<(), Box<dyn std::error::Error>> {
    use delegate2_messages::{InboundAppMessage, OutboundAppMessage};

    let contract = WrappedContract::new(
        Arc::new(ContractCode::from(vec![1])),
        Parameters::from(vec![]),
    );
    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;
    let _app = ContractInstanceId::try_from(contract.key.to_string()).unwrap();

    let test_data = vec![1, 2, 3, 4, 5];

    let write_payload = bincode::serialize(&InboundAppMessage::WriteContext(test_data.clone()))?;
    let read_payload = bincode::serialize(&InboundAppMessage::ReadContext)?;

    let messages = vec![
        InboundDelegateMsg::ApplicationMessage(ApplicationMessage::new(write_payload)),
        InboundDelegateMsg::ApplicationMessage(ApplicationMessage::new(read_payload)),
    ];

    let outbound =
        runtime.inbound_app_message(delegate.key(), &vec![].into(), None, None, messages)?;

    assert_eq!(outbound.len(), 2);

    let response1: OutboundAppMessage = match &outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(m) => bincode::deserialize(&m.payload)?,
        OutboundDelegateMsg::RequestUserInput(_)
        | OutboundDelegateMsg::ContextUpdated(_)
        | OutboundDelegateMsg::GetContractRequest(_)
        | OutboundDelegateMsg::PutContractRequest(_)
        | OutboundDelegateMsg::UpdateContractRequest(_)
        | OutboundDelegateMsg::SubscribeContractRequest(_)
        | OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage")
        }
    };
    assert!(matches!(response1, OutboundAppMessage::ContextWritten));

    let response2: OutboundAppMessage = match &outbound[1] {
        OutboundDelegateMsg::ApplicationMessage(m) => bincode::deserialize(&m.payload)?,
        OutboundDelegateMsg::RequestUserInput(_)
        | OutboundDelegateMsg::ContextUpdated(_)
        | OutboundDelegateMsg::GetContractRequest(_)
        | OutboundDelegateMsg::PutContractRequest(_)
        | OutboundDelegateMsg::UpdateContractRequest(_)
        | OutboundDelegateMsg::SubscribeContractRequest(_)
        | OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage")
        }
    };
    match response2 {
        OutboundAppMessage::ContextData(data) => {
            assert_eq!(data, test_data);
        }
        other @ OutboundAppMessage::CreateInboxResponse(_)
        | other @ OutboundAppMessage::MessageSigned(_)
        | other @ OutboundAppMessage::CounterValue(_)
        | other @ OutboundAppMessage::SecretExists(_)
        | other @ OutboundAppMessage::SecretResult(_)
        | other @ OutboundAppMessage::ContextWritten
        | other @ OutboundAppMessage::ContextCleared
        | other @ OutboundAppMessage::SecretStored
        | other @ OutboundAppMessage::SecretRemoved
        | other @ OutboundAppMessage::LargeContextWritten(_)
        | other @ OutboundAppMessage::LargeSecretStored(_)
        | other @ OutboundAppMessage::SecretStoreFailed => {
            panic!("Expected ContextData, got {:?}", other)
        }
    }

    std::mem::drop(temp_dir);
    Ok(())
}

/// Regression test for harvest cross-app share / ghostkey RequestAnyAccess
/// flow: a delegate's `ctx.write()` MUST survive across separate
/// `inbound_app_message` calls. The canonical use is a permission prompt
/// where call #1 emits `RequestUserInput` (and stores `PendingPrompt` via
/// `ctx.write`), and call #2 receives the user's `UserResponse` and
/// expects `ctx.read()` to return that pending blob.
///
/// Before the fix in this PR, every `inbound_app_message` started with a
/// fresh empty context Vec, so the second call saw nothing and the
/// ghostkey delegate hit "received UserResponse with no pending context".
/// This test exercises the same failure shape via `IncrementCounter`,
/// which reads the counter from context, increments, and writes back: if
/// context is reset between calls, the counter stays stuck at 1.
#[tokio::test(flavor = "multi_thread")]
async fn test_context_persists_between_calls() -> Result<(), Box<dyn std::error::Error>> {
    use delegate2_messages::{InboundAppMessage, OutboundAppMessage};

    let contract = WrappedContract::new(
        Arc::new(ContractCode::from(vec![1])),
        Parameters::from(vec![]),
    );
    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;
    let _app = ContractInstanceId::try_from(contract.key.to_string()).unwrap();

    let payload = bincode::serialize(&InboundAppMessage::IncrementCounter)?;
    let msg = ApplicationMessage::new(payload);
    let outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(msg)],
    )?;

    let response: OutboundAppMessage = match &outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(m) => bincode::deserialize(&m.payload)?,
        OutboundDelegateMsg::RequestUserInput(_)
        | OutboundDelegateMsg::ContextUpdated(_)
        | OutboundDelegateMsg::GetContractRequest(_)
        | OutboundDelegateMsg::PutContractRequest(_)
        | OutboundDelegateMsg::UpdateContractRequest(_)
        | OutboundDelegateMsg::SubscribeContractRequest(_)
        | OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage")
        }
    };
    assert!(
        matches!(response, OutboundAppMessage::CounterValue(1)),
        "first call: expected CounterValue(1), got {response:?}"
    );

    let payload = bincode::serialize(&InboundAppMessage::IncrementCounter)?;
    let msg = ApplicationMessage::new(payload);
    let outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(msg)],
    )?;

    let response: OutboundAppMessage = match &outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(m) => bincode::deserialize(&m.payload)?,
        OutboundDelegateMsg::RequestUserInput(_)
        | OutboundDelegateMsg::ContextUpdated(_)
        | OutboundDelegateMsg::GetContractRequest(_)
        | OutboundDelegateMsg::PutContractRequest(_)
        | OutboundDelegateMsg::UpdateContractRequest(_)
        | OutboundDelegateMsg::SubscribeContractRequest(_)
        | OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage")
        }
    };
    // Without context persistence this returns CounterValue(1) again
    // because each call sees a fresh, empty context.
    assert!(
        matches!(response, OutboundAppMessage::CounterValue(2)),
        "second call: expected CounterValue(2) (context persisted), got {response:?}"
    );

    // Unregister must clear the persisted context so a re-registered
    // delegate with the same key starts from scratch.
    let cache = runtime.delegate_contexts.clone();
    runtime.unregister_delegate(delegate.key())?;
    assert!(
        !cache.contains_delegate(delegate.key()),
        "unregister_delegate should clear delegate_contexts entry"
    );

    std::mem::drop(temp_dir);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_unregister_delegate_clears_secret_store_cipher_and_recovers()
-> Result<(), Box<dyn std::error::Error>> {
    use crate::wasm_runtime::SecretScope;
    use chacha20poly1305::{KeyInit, XChaCha20Poly1305, XNonce};
    use zeroize::Zeroizing;

    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;
    let key = delegate.key().clone();
    assert!(
        runtime.secret_store.has_delegate_cipher(&key),
        "register_delegate must populate the in-memory cipher cache"
    );

    let secret_id = SecretsId::new(b"unregister-cipher-test".to_vec());
    runtime.secret_store.store_secret(
        &key,
        &secret_id,
        SecretScope::Local,
        Zeroizing::new(b"secret-payload".to_vec()),
    )?;

    // Indexed branch: unregistering removes the cached in-memory cipher while
    // preserving the encrypted secret on disk.
    runtime.unregister_delegate(&key)?;
    assert!(
        !runtime.secret_store.has_delegate_cipher(&key),
        "unregister_delegate (indexed branch) must evict the cached cipher"
    );

    // Deterministic HKDF re-derivation still decrypts the on-disk secret after
    // cipher eviction (and re-registration works cleanly).
    let recovered = runtime
        .secret_store
        .get_secret(&key, &secret_id, SecretScope::Local)?;
    assert_eq!(recovered.as_slice(), b"secret-payload");

    // Unindexed branch: a key present in `secret_store.ciphers` without a
    // delegate_store index entry must also be evicted on unregister.
    let unindexed_key = DelegateKey::new([0x99; 32], CodeHash::from_code(b"unindexed-delegate"));
    let dummy_cipher = XChaCha20Poly1305::new(&[0x55; 32].into());
    let dummy_nonce = XNonce::from([0x66; 24]);
    runtime
        .secret_store
        .register_delegate(unindexed_key.clone(), dummy_cipher, dummy_nonce)?;
    assert!(runtime.secret_store.has_delegate_cipher(&unindexed_key));
    runtime.unregister_delegate(&unindexed_key)?;
    assert!(
        !runtime.secret_store.has_delegate_cipher(&unindexed_key),
        "unregister_delegate (unindexed branch) must evict the cached cipher"
    );

    std::mem::drop(temp_dir);
    Ok(())
}

/// A delegate's context is kept per delegate and hosted user: each user, and
/// a run with no user (any request on a node that is not hosted), has its own.
/// `IncrementCounter` keeps a counter in the context, so each (delegate, user)
/// pair counts from 1 independently.
///
/// FALSIFY by dropping the user from `DelegateContextStore::key`: the counter
/// assertions fail.
#[tokio::test(flavor = "multi_thread")]
async fn test_context_is_kept_per_hosted_user() -> Result<(), Box<dyn std::error::Error>> {
    use crate::wasm_runtime::UserSecretContext;
    use delegate2_messages::{InboundAppMessage, OutboundAppMessage};

    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;
    let a = UserSecretContext::from_token(b"context-per-user-a");
    let b = UserSecretContext::from_token(b"context-per-user-b");

    let mut increment = |user: Option<&UserSecretContext>| -> u64 {
        let payload = bincode::serialize(&InboundAppMessage::IncrementCounter).unwrap();
        let outbound = runtime
            .inbound_app_message(
                delegate.key(),
                &vec![].into(),
                None,
                user,
                vec![InboundDelegateMsg::ApplicationMessage(
                    ApplicationMessage::new(payload),
                )],
            )
            .expect("the delegate runs");
        #[allow(clippy::wildcard_enum_match_arm)]
        let response: OutboundAppMessage = match &outbound[0] {
            OutboundDelegateMsg::ApplicationMessage(m) => {
                bincode::deserialize(&m.payload).expect("decode")
            }
            other => panic!("expected an ApplicationMessage, got {other:?}"),
        };
        #[allow(clippy::wildcard_enum_match_arm)]
        match response {
            OutboundAppMessage::CounterValue(n) => n as u64,
            other => panic!("expected CounterValue, got {other:?}"),
        }
    };

    assert_eq!(increment(Some(&a)), 1);
    assert_eq!(increment(Some(&a)), 2);
    assert_eq!(
        increment(Some(&b)),
        1,
        "user B starts from their own context"
    );
    assert_eq!(
        increment(Some(&a)),
        3,
        "user A's context is unaffected by B's"
    );
    assert_eq!(increment(None), 1, "a run with no user has its own context");
    assert_eq!(increment(Some(&b)), 2);

    std::mem::drop(temp_dir);
    Ok(())
}

/// `unregister_delegate` drops the delegate's context for every hosted user,
/// on both of its paths: a registered delegate (the store has indexed its
/// key) and a key the store never indexed.
///
/// `test_context_persists_between_calls` checks unregister only for the
/// entry with no user, so it stays green if unregister removes only that
/// entry. This test stores the entry under a hosted user.
///
/// FALSIFY: in `Runtime::unregister_delegate`, change the indexed-path
/// `remove_delegate(key)` to `remove(key, None)`: the first assertion
/// block fails. Change the unindexed-path one the same way: the second
/// fails.
#[tokio::test(flavor = "multi_thread")]
async fn test_unregister_drops_every_hosted_users_context() -> Result<(), Box<dyn std::error::Error>>
{
    use crate::wasm_runtime::UserSecretContext;
    use delegate2_messages::InboundAppMessage;

    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;
    let user = UserSecretContext::from_token(b"unregister-hosted-user");
    let uid = *user.user_id();

    // Registered delegate: a hosted user's run leaves a context entry.
    let payload = bincode::serialize(&InboundAppMessage::IncrementCounter)?;
    runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        Some(&user),
        vec![InboundDelegateMsg::ApplicationMessage(
            ApplicationMessage::new(payload),
        )],
    )?;
    assert!(
        runtime
            .delegate_contexts
            .contains(delegate.key(), Some(&uid)),
        "the hosted user's run stores a context under that user"
    );
    assert!(
        !runtime.delegate_contexts.contains(delegate.key(), None),
        "the run stored nothing under the no-user entry"
    );
    runtime.unregister_delegate(delegate.key())?;
    assert!(
        !runtime.delegate_contexts.contains_delegate(delegate.key()),
        "unregister must drop the hosted user's context of a registered delegate"
    );

    // A key the store never indexed: unregister takes its early-return path,
    // which must also drop every user's entry.
    let other_key = DelegateKey::new([0x5Au8; 32], CodeHash::new([0x5Bu8; 32]));
    runtime.delegate_contexts.insert_for_test(
        &other_key,
        Some(&uid),
        super::super::native_api::DelegateContextEntry {
            bytes: vec![1, 2, 3],
            last_write: tokio::time::Instant::now(),
        },
    );
    assert!(runtime.delegate_contexts.contains(&other_key, Some(&uid)));
    runtime.unregister_delegate(&other_key)?;
    assert!(
        !runtime.delegate_contexts.contains_delegate(&other_key),
        "unregister of an unindexed key must drop the hosted user's context"
    );

    std::mem::drop(temp_dir);
    Ok(())
}

/// FIX 4 (issue #4441 review): running a delegate populates the delegate
/// module cache with a real compiled-byte size, and `unregister_delegate`
/// MUST decrement `total_bytes` back to zero (it removes the cache entry via
/// `ModuleCache::remove`, not `LruCache::pop`, so the byte accounting stays
/// exact). A leak here would let the delegate cache's tracked total drift
/// above its real footprint and evict prematurely.
#[tokio::test(flavor = "multi_thread")]
async fn test_unregister_delegate_decrements_cache_bytes() -> Result<(), Box<dyn std::error::Error>>
{
    use delegate2_messages::InboundAppMessage;

    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;

    // Run the delegate once so its module is compiled and cached.
    let payload = bincode::serialize(&InboundAppMessage::IncrementCounter)?;
    let msg = ApplicationMessage::new(payload);
    let _outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(msg)],
    )?;

    {
        let cache = runtime.delegate_modules.lock().unwrap();
        assert_eq!(
            cache.len(),
            1,
            "delegate module should be cached after a call"
        );
        assert!(
            cache.total_bytes() > 0,
            "delegate cache must track a non-zero compiled size"
        );
    }

    // Unregister must drop the module entry AND its bytes.
    runtime.unregister_delegate(delegate.key())?;
    {
        let cache = runtime.delegate_modules.lock().unwrap();
        assert_eq!(cache.len(), 0, "unregister must remove the cached module");
        assert_eq!(
            cache.total_bytes(),
            0,
            "unregister must decrement total_bytes to zero (no byte leak)"
        );
    }

    std::mem::drop(temp_dir);
    Ok(())
}

/// FIX 4 (issue #4441 review): the DELEGATE module cache evicts by BYTES
/// under a tight budget, exactly like the contract cache. Load several
/// distinct-param delegates over the same code under a budget that only
/// holds ~1-2 modules and assert the cache stays within budget and evicts
/// the rest (resident count far below the loaded count).
#[tokio::test(flavor = "multi_thread")]
async fn test_delegate_cache_evicts_by_bytes() -> Result<(), Box<dyn std::error::Error>> {
    use super::super::{ContractStore, SecretsStore, delegate_store::DelegateStore};
    use crate::contract::storages::Storage;

    let temp_dir = get_temp_dir();
    let db = Storage::new(temp_dir.path()).await?;
    let contract_store = ContractStore::new(temp_dir.path().join("c"), 10_000, db.clone())?;
    let delegate_store = DelegateStore::new(temp_dir.path().join("d"), 10_000, db.clone())?;
    let secret_store = SecretsStore::new(temp_dir.path().join("s"), Default::default(), db)?;

    // Probe one delegate's compiled size with a generous budget.
    let code = super::super::tests::get_test_module(TEST_DELEGATE_2)?;
    let mut runtime = Runtime::build_with_config(
        contract_store,
        delegate_store,
        secret_store,
        false,
        super::super::runtime::RuntimeConfig {
            module_cache_budget_bytes: 512 * 1024 * 1024,
            ..Default::default()
        },
    )?;

    // Register + run 6 delegates over genuinely DISTINCT code. Distinct
    // PARAMETERS over one code would no longer produce 6 cache entries — that
    // duplication is the #5268 bug — so eviction has to be driven by real
    // distinct modules or this test measures nothing.
    let payload = bincode::serialize(&delegate2_messages::InboundAppMessage::IncrementCounter)?;
    let run = |runtime: &mut Runtime, d: &DelegateContainer| -> RuntimeResult<()> {
        let msg = ApplicationMessage::new(payload.clone());
        runtime.inbound_app_message(
            d.key(),
            &container_params(d),
            None,
            None,
            vec![InboundDelegateMsg::ApplicationMessage(msg)],
        )?;
        Ok(())
    };

    let mk_variant = |i: usize| {
        let variant = super::super::tests::code_variant(&code, &format!("variant-{i}"));
        DelegateContainer::Wasm(DelegateWasmAPIVersion::V1(Delegate::from((
            &variant.into(),
            &Vec::new().into(),
        ))))
    };
    let delegates: Vec<DelegateContainer> = (0..6).map(mk_variant).collect();
    for d in &delegates {
        runtime.delegate_store.store_delegate(d.clone()).unwrap();
        let key = XChaCha20Poly1305::generate_key(&mut OsRng);
        let cipher = XChaCha20Poly1305::new(&key);
        let nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);
        runtime
            .secret_store
            .register_delegate(d.key().clone(), cipher, nonce)
            .unwrap();
    }

    // Load the first to measure per-module size.
    run(&mut runtime, &delegates[0])?;
    let per_module = {
        let cache = runtime.delegate_modules.lock().unwrap();
        assert_eq!(cache.len(), 1);
        cache.total_bytes()
    };
    assert!(per_module > 0, "delegate module size must be measurable");

    // Re-budget the delegate cache to hold ~1-2 modules.
    let budget = per_module + per_module / 2; // between 1x and 2x
    {
        let mut cache = runtime.delegate_modules.lock().unwrap();
        *cache = super::super::ModuleCache::with_label(budget, "delegate", None);
    }

    // Load all 6 distinct delegates; the cache must stay within budget.
    for d in &delegates {
        run(&mut runtime, d)?;
        let cache = runtime.delegate_modules.lock().unwrap();
        assert!(
            cache.total_bytes() <= cache.budget_bytes(),
            "delegate cache total_bytes {} exceeded budget {}",
            cache.total_bytes(),
            cache.budget_bytes()
        );
    }

    let cache = runtime.delegate_modules.lock().unwrap();
    assert!(
        cache.len() < delegates.len(),
        "byte-budget eviction must drop some of the {} loaded delegates, got {} resident",
        delegates.len(),
        cache.len()
    );
    assert!(
        cache.total_bytes() <= cache.budget_bytes(),
        "final delegate cache total_bytes {} must be within budget {}",
        cache.total_bytes(),
        cache.budget_bytes()
    );

    std::mem::drop(temp_dir);
    Ok(())
}

/// REGRESSION (issue #5268): delegates whose code is identical and whose
/// parameters differ MUST share ONE compiled module.
///
/// The delegate sibling of the contract-side defect: `prepare_delegate_call`
/// compiles `delegate.code()` alone, but `DelegateKey`'s identity covers
/// `key = BLAKE3(code_hash ‖ params)`, so keying the cache by it compiled and
/// retained one copy of identical machine code per parameter set. Per-user and
/// per-room parameterized delegates are exactly that shape.
///
/// Before the fix this sees 6 entries; after it, 1.
#[tokio::test(flavor = "multi_thread")]
async fn same_code_different_params_share_one_delegate_module()
-> Result<(), Box<dyn std::error::Error>> {
    use super::super::{ContractStore, SecretsStore, delegate_store::DelegateStore};
    use crate::contract::storages::Storage;

    let temp_dir = get_temp_dir();
    let db = Storage::new(temp_dir.path()).await?;
    let contract_store = ContractStore::new(temp_dir.path().join("c"), 10_000, db.clone())?;
    let delegate_store = DelegateStore::new(temp_dir.path().join("d"), 10_000, db.clone())?;
    let secret_store = SecretsStore::new(temp_dir.path().join("s"), Default::default(), db)?;

    let code = super::super::tests::get_test_module(TEST_DELEGATE_2)?;
    let mut runtime = Runtime::build_with_config(
        contract_store,
        delegate_store,
        secret_store,
        false,
        super::super::runtime::RuntimeConfig {
            module_cache_budget_bytes: 512 * 1024 * 1024,
            ..Default::default()
        },
    )?;

    // Six parameterizations of ONE delegate's code.
    let delegates: Vec<DelegateContainer> = (0..6)
        .map(|i| {
            DelegateContainer::Wasm(DelegateWasmAPIVersion::V1(Delegate::from((
                &code.clone().into(),
                &format!("param-{i}").into_bytes().into(),
            ))))
        })
        .collect();

    let payload = bincode::serialize(&delegate2_messages::InboundAppMessage::IncrementCounter)?;
    for d in &delegates {
        runtime.delegate_store.store_delegate(d.clone()).unwrap();
        let key = XChaCha20Poly1305::generate_key(&mut OsRng);
        let cipher = XChaCha20Poly1305::new(&key);
        let nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);
        runtime
            .secret_store
            .register_delegate(d.key().clone(), cipher, nonce)
            .unwrap();
        let msg = ApplicationMessage::new(payload.clone());
        runtime.inbound_app_message(
            d.key(),
            &container_params(d),
            None,
            None,
            vec![InboundDelegateMsg::ApplicationMessage(msg)],
        )?;
    }

    let cache = runtime.delegate_modules.lock().unwrap();
    assert_eq!(
        cache.len(),
        1,
        "6 parameterizations of one delegate's code must share ONE compiled \
         module, got {} entries",
        cache.len()
    );

    std::mem::drop(temp_dir);
    Ok(())
}

/// Unregistering one delegate must NOT evict the compiled module its
/// still-registered siblings share.
///
/// The cache is keyed by code hash now, so the old unconditional
/// `delegate_modules.remove(key)` in `unregister_delegate` would take out the
/// module every other parameterization of that WASM is running on. Removal is
/// therefore gated on no remaining indexed delegate referencing the code —
/// mirroring the check `remove_delegate` already applies to the `.wasm` blob.
#[tokio::test(flavor = "multi_thread")]
async fn unregister_keeps_a_module_a_sibling_delegate_still_runs()
-> Result<(), Box<dyn std::error::Error>> {
    use super::super::{ContractStore, SecretsStore, delegate_store::DelegateStore};
    use crate::contract::storages::Storage;

    let temp_dir = get_temp_dir();
    let db = Storage::new(temp_dir.path()).await?;
    let contract_store = ContractStore::new(temp_dir.path().join("c"), 10_000, db.clone())?;
    let delegate_store = DelegateStore::new(temp_dir.path().join("d"), 10_000, db.clone())?;
    let secret_store = SecretsStore::new(temp_dir.path().join("s"), Default::default(), db)?;

    let code = super::super::tests::get_test_module(TEST_DELEGATE_2)?;
    let mut runtime = Runtime::build_with_config(
        contract_store,
        delegate_store,
        secret_store,
        false,
        super::super::runtime::RuntimeConfig {
            module_cache_budget_bytes: 512 * 1024 * 1024,
            ..Default::default()
        },
    )?;

    let delegates: Vec<DelegateContainer> = (0..2)
        .map(|i| {
            DelegateContainer::Wasm(DelegateWasmAPIVersion::V1(Delegate::from((
                &code.clone().into(),
                &format!("sibling-{i}").into_bytes().into(),
            ))))
        })
        .collect();

    let payload = bincode::serialize(&delegate2_messages::InboundAppMessage::IncrementCounter)?;
    let run = |runtime: &mut Runtime, d: &DelegateContainer| -> RuntimeResult<()> {
        let msg = ApplicationMessage::new(payload.clone());
        runtime.inbound_app_message(
            d.key(),
            &container_params(d),
            None,
            None,
            vec![InboundDelegateMsg::ApplicationMessage(msg)],
        )?;
        Ok(())
    };

    for d in &delegates {
        runtime.delegate_store.store_delegate(d.clone()).unwrap();
        let key = XChaCha20Poly1305::generate_key(&mut OsRng);
        let cipher = XChaCha20Poly1305::new(&key);
        let nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);
        runtime
            .secret_store
            .register_delegate(d.key().clone(), cipher, nonce)
            .unwrap();
    }
    run(&mut runtime, &delegates[0])?;
    assert_eq!(runtime.delegate_modules.lock().unwrap().len(), 1);

    // Unregister the FIRST: the second still runs this code, so the module stays.
    runtime.unregister_delegate(delegates[0].key())?;
    assert_eq!(
        runtime.delegate_modules.lock().unwrap().len(),
        1,
        "a sibling delegate still runs this code — its module must not be evicted"
    );
    // ...and the surviving sibling still executes.
    run(&mut runtime, &delegates[1])?;

    // Unregister the last one: now nothing references the code, so it goes.
    runtime.unregister_delegate(delegates[1].key())?;
    let cache = runtime.delegate_modules.lock().unwrap();
    assert_eq!(
        cache.len(),
        0,
        "with no delegate left running this code the module must be dropped"
    );
    assert_eq!(
        cache.total_bytes(),
        0,
        "dropping the last reference must decrement total_bytes (no byte leak)"
    );

    std::mem::drop(temp_dir);
    Ok(())
}

/// Pin the oversize-context drop path: a delegate that writes a context
/// larger than `DelegateContext::MAX_SIZE` must NOT crash the runtime on
/// the subsequent call. The runtime drops the persisted bytes (with a
/// warn-level log) and the next call sees an empty context.
///
/// Without this guard the next `inbound_app_message` would assert inside
/// `DelegateContext::new(...)` when threading the bytes back to the WASM
/// boundary, taking down the executor pool worker.
#[tokio::test(flavor = "multi_thread")]
async fn test_context_oversize_is_dropped_not_crashed() -> Result<(), Box<dyn std::error::Error>> {
    use delegate2_messages::{InboundAppMessage, OutboundAppMessage};

    let contract = WrappedContract::new(
        Arc::new(ContractCode::from(vec![1])),
        Parameters::from(vec![]),
    );
    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;
    let _app = ContractInstanceId::try_from(contract.key.to_string()).unwrap();

    // Write past MAX_SIZE: `ctx.write` rejects lengths >= MAX_SIZE with
    // `ERR_CONTEXT_TOO_LARGE` without mutating or persisting the context.
    let oversize = freenet_stdlib::prelude::DelegateContext::MAX_SIZE + 1024;
    let payload = bincode::serialize(&InboundAppMessage::WriteLargeContext(oversize))?;
    let outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(
            ApplicationMessage::new(payload),
        )],
    )?;
    assert!(
        matches!(&outbound[0], OutboundDelegateMsg::ApplicationMessage(_)),
        "first call should still produce a normal ApplicationMessage outbound"
    );

    // The persisted entry must be dropped — readers don't get to see
    // bytes that would crash on the next round-trip.
    assert!(
        !runtime.delegate_contexts.contains_delegate(delegate.key()),
        "oversize ctx.write should be dropped from the persisted cache"
    );

    // A follow-up call must succeed (no crash) and the delegate must
    // observe an empty context (NOT the oversize bytes).
    let payload = bincode::serialize(&InboundAppMessage::ReadContext)?;
    let outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(
            ApplicationMessage::new(payload),
        )],
    )?;
    // Wildcard satisfies #[non_exhaustive] on OutboundDelegateMsg so
    // future stdlib variants don't break this test at compile time.
    #[allow(clippy::wildcard_enum_match_arm)]
    let response: OutboundAppMessage = match &outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(m) => bincode::deserialize(&m.payload)?,
        other => panic!("Expected ApplicationMessage, got {other:?}"),
    };
    // Wildcard satisfies #[non_exhaustive] on OutboundAppMessage so
    // future stdlib variants don't break this test at compile time.
    #[allow(clippy::wildcard_enum_match_arm)]
    match response {
        OutboundAppMessage::ContextData(data) => {
            assert!(
                data.is_empty(),
                "after oversize drop, next call must read an empty context, got {} bytes",
                data.len()
            );
        }
        other => panic!("Expected ContextData, got {other:?}"),
    }

    std::mem::drop(temp_dir);
    Ok(())
}

/// A delegate that writes an oversize context in message 1 of a multi-message
/// batch must not panic `DelegateContext::new` when message 2 runs in the same
/// `inbound_app_message` call.
#[tokio::test(flavor = "multi_thread")]
async fn test_context_oversize_in_multi_message_batch_does_not_panic()
-> Result<(), Box<dyn std::error::Error>> {
    use delegate2_messages::{InboundAppMessage, OutboundAppMessage};

    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;

    // Boundary check: MAX_SIZE - 1 must persist from message 1 into message 2.
    let max_valid = freenet_stdlib::prelude::DelegateContext::MAX_SIZE - 1;
    let write_ok = bincode::serialize(&InboundAppMessage::WriteLargeContext(max_valid))?;
    let read_ok = bincode::serialize(&InboundAppMessage::ReadContext)?;
    let outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![
            InboundDelegateMsg::ApplicationMessage(ApplicationMessage::new(write_ok)),
            InboundDelegateMsg::ApplicationMessage(ApplicationMessage::new(read_ok)),
        ],
    )?;
    assert_eq!(outbound.len(), 2);
    #[allow(clippy::wildcard_enum_match_arm)]
    let response: OutboundAppMessage = match &outbound[1] {
        OutboundDelegateMsg::ApplicationMessage(m) => bincode::deserialize(&m.payload)?,
        other => panic!("Expected ApplicationMessage, got {other:?}"),
    };
    #[allow(clippy::wildcard_enum_match_arm)]
    match response {
        OutboundAppMessage::ContextData(data) => {
            assert_eq!(
                data.len(),
                max_valid,
                "MAX_SIZE - 1 write must persist into message 2"
            );
        }
        other => panic!("Expected ContextData, got {other:?}"),
    }

    // Clear context before testing oversize rejections.
    let clear_payload = bincode::serialize(&InboundAppMessage::ClearContext)?;
    runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(
            ApplicationMessage::new(clear_payload),
        )],
    )?;

    for oversize in [
        freenet_stdlib::prelude::DelegateContext::MAX_SIZE,
        freenet_stdlib::prelude::DelegateContext::MAX_SIZE + 1,
        freenet_stdlib::prelude::DelegateContext::MAX_SIZE + 1024,
    ] {
        let write_payload = bincode::serialize(&InboundAppMessage::WriteLargeContext(oversize))?;
        let read_payload = bincode::serialize(&InboundAppMessage::ReadContext)?;
        let outbound = runtime.inbound_app_message(
            delegate.key(),
            &vec![].into(),
            None,
            None,
            vec![
                InboundDelegateMsg::ApplicationMessage(ApplicationMessage::new(write_payload)),
                InboundDelegateMsg::ApplicationMessage(ApplicationMessage::new(read_payload)),
            ],
        )?;
        assert_eq!(outbound.len(), 2);
        #[allow(clippy::wildcard_enum_match_arm)]
        let response: OutboundAppMessage = match &outbound[1] {
            OutboundDelegateMsg::ApplicationMessage(m) => bincode::deserialize(&m.payload)?,
            other => panic!("Expected ApplicationMessage, got {other:?}"),
        };
        #[allow(clippy::wildcard_enum_match_arm)]
        match response {
            OutboundAppMessage::ContextData(data) => {
                assert!(
                    data.is_empty(),
                    "oversize write of {oversize} bytes must not persist into message 2; got {} bytes",
                    data.len()
                );
            }
            other => panic!("Expected ContextData, got {other:?}"),
        }
    }

    std::mem::drop(temp_dir);
    Ok(())
}

/// Pin the TTL-based eviction: an entry whose `last_write` is older than
/// `DELEGATE_CONTEXT_TTL` is dropped on the next sweep, even if
/// `unregister_delegate` is never called. Without TTL the cache leaks
/// pending-state bytes for any delegate whose `RequestUserInput` doesn't
/// receive a matching `UserResponse` (prompt dismissed, app crash,
/// network partition) until process restart.
///
/// Doesn't go through the WASM path; manipulates the cache and then
/// drives a no-op `inbound_app_message` so the loader's `prune_expired`
/// runs.
#[tokio::test(flavor = "multi_thread")]
async fn test_context_ttl_evicts_stale_entry() -> Result<(), Box<dyn std::error::Error>> {
    use delegate2_messages::InboundAppMessage;

    let contract = WrappedContract::new(
        Arc::new(ContractCode::from(vec![1])),
        Parameters::from(vec![]),
    );
    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;
    let _app = ContractInstanceId::try_from(contract.key.to_string()).unwrap();

    // Plant an entry whose last_write is older than the TTL. Using
    // `tokio::time::Instant` matches the entry's storage type and lets
    // `tokio::time::pause` / `tokio::time::advance` drive the sweep
    // deterministically in future tests if needed.
    let stale_at = tokio::time::Instant::now()
        .checked_sub(super::super::native_api::DELEGATE_CONTEXT_TTL)
        .expect("Instant arithmetic on test platform")
        .checked_sub(std::time::Duration::from_secs(1))
        .expect("Instant arithmetic on test platform");
    runtime.delegate_contexts.insert_for_test(
        delegate.key(),
        None,
        super::super::native_api::DelegateContextEntry {
            bytes: vec![0xAA; 64],
            last_write: stale_at,
        },
    );
    assert!(runtime.delegate_contexts.contains_delegate(delegate.key()));

    // Drive any inbound — the loader's prune sweep runs first.
    let payload = bincode::serialize(&InboundAppMessage::ReadContext)?;
    runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(
            ApplicationMessage::new(payload),
        )],
    )?;

    // The stale entry must be gone. The ReadContext call wrote nothing,
    // so no fresh entry was inserted in its place.
    assert!(
        !runtime.delegate_contexts.contains_delegate(delegate.key()),
        "TTL sweep should evict an entry older than DELEGATE_CONTEXT_TTL"
    );

    std::mem::drop(temp_dir);
    Ok(())
}

/// Checks that `inbound_app_message` calls `touch_inherited_origin` before
/// `prune_expired_inherited_origins`. The other tests verify the eviction
/// logic on its own, so without this one nobody would notice if those two
/// calls were removed or swapped — and the #3492 leak would come back. Reads
/// the source and asserts both calls are present and in that order.
///
/// FALSIFY by commenting out the `touch_inherited_origin` call in
/// `inbound_app_message_as` (the touch assertion fails), or by swapping the
/// two calls (the order assertion fails).
#[test]
fn inbound_app_message_wires_inherited_origins_ttl_in_order() {
    let src = include_str!("interface.rs");
    // The body of the method every run goes through, `inbound_app_message_as`
    // in the `Runtime` impl, bounded by its closing brace. (`inbound_app_message`
    // is now a test-only wrapper on the trait; anchoring on it scanned the rest
    // of the file and passed whatever the impl did.)
    let imp = &src[src
        .find("impl DelegateRuntimeInterface for Runtime {")
        .expect("the Runtime impl")..];
    let body = &imp[imp
        .find("    fn inbound_app_message_as(")
        .expect("Runtime implements inbound_app_message_as")..];
    let body = &body[..body
        .find("\n    }\n")
        .expect("the method is bounded by its closing brace")];
    // A call counts only at statement position, so a commented-out call does
    // not satisfy the pin.
    let call_at = |call: &str| {
        body.match_indices(call)
            .find(|(i, _)| {
                let line_start = body[..*i].rfind('\n').map_or(0, |n| n + 1);
                body[line_start..*i].trim().is_empty()
            })
            .map(|(i, _)| i)
    };
    // Anchor on the call, not its arguments: the map these take is injected
    // state now (#4813), and pinning the argument list would have failed that
    // refactor for no reason. What must not regress is that both run, in order.
    let touch = call_at("native_api::touch_inherited_origin(")
        .expect("inbound_app_message must refresh inherited-origin liveness (touch)");
    let prune = call_at("native_api::prune_expired_inherited_origins(")
        .expect("inbound_app_message must run the inherited-origins TTL sweep (prune)");
    assert!(
        touch < prune,
        "touch_inherited_origin must run BEFORE prune so a just-delivered message is not evicted"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_has_secret_host_function() -> Result<(), Box<dyn std::error::Error>> {
    use delegate2_messages::{InboundAppMessage, OutboundAppMessage};

    let contract = WrappedContract::new(
        Arc::new(ContractCode::from(vec![1])),
        Parameters::from(vec![]),
    );
    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;
    let _app = ContractInstanceId::try_from(contract.key.to_string()).unwrap();

    let secret_key = vec![10, 20, 30];
    let secret_value = vec![100, 200];

    let payload = bincode::serialize(&InboundAppMessage::HasSecret(secret_key.clone()))?;
    let msg = ApplicationMessage::new(payload);
    let outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(msg)],
    )?;

    let response: OutboundAppMessage = match &outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(m) => bincode::deserialize(&m.payload)?,
        OutboundDelegateMsg::RequestUserInput(_)
        | OutboundDelegateMsg::ContextUpdated(_)
        | OutboundDelegateMsg::GetContractRequest(_)
        | OutboundDelegateMsg::PutContractRequest(_)
        | OutboundDelegateMsg::UpdateContractRequest(_)
        | OutboundDelegateMsg::SubscribeContractRequest(_)
        | OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage")
        }
    };
    assert!(matches!(response, OutboundAppMessage::SecretExists(false)));

    let payload = bincode::serialize(&InboundAppMessage::StoreSecret {
        key: secret_key.clone(),
        value: secret_value.clone(),
    })?;
    let msg = ApplicationMessage::new(payload);
    let _ = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(msg)],
    )?;

    let payload = bincode::serialize(&InboundAppMessage::HasSecret(secret_key.clone()))?;
    let msg = ApplicationMessage::new(payload);
    let outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(msg)],
    )?;

    let response: OutboundAppMessage = match &outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(m) => bincode::deserialize(&m.payload)?,
        OutboundDelegateMsg::RequestUserInput(_)
        | OutboundDelegateMsg::ContextUpdated(_)
        | OutboundDelegateMsg::GetContractRequest(_)
        | OutboundDelegateMsg::PutContractRequest(_)
        | OutboundDelegateMsg::UpdateContractRequest(_)
        | OutboundDelegateMsg::SubscribeContractRequest(_)
        | OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage")
        }
    };
    assert!(matches!(response, OutboundAppMessage::SecretExists(true)));

    std::mem::drop(temp_dir);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_get_nonexistent_secret() -> Result<(), Box<dyn std::error::Error>> {
    use delegate2_messages::{InboundAppMessage, OutboundAppMessage};

    let contract = WrappedContract::new(
        Arc::new(ContractCode::from(vec![1])),
        Parameters::from(vec![]),
    );
    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;
    let _app = ContractInstanceId::try_from(contract.key.to_string()).unwrap();

    let nonexistent_key = vec![99, 98, 97];
    let payload = bincode::serialize(&InboundAppMessage::GetNonExistentSecret(nonexistent_key))?;
    let msg = ApplicationMessage::new(payload);
    let outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(msg)],
    )?;

    let response: OutboundAppMessage = match &outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(m) => bincode::deserialize(&m.payload)?,
        OutboundDelegateMsg::RequestUserInput(_)
        | OutboundDelegateMsg::ContextUpdated(_)
        | OutboundDelegateMsg::GetContractRequest(_)
        | OutboundDelegateMsg::PutContractRequest(_)
        | OutboundDelegateMsg::UpdateContractRequest(_)
        | OutboundDelegateMsg::SubscribeContractRequest(_)
        | OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage")
        }
    };
    assert!(matches!(response, OutboundAppMessage::SecretResult(None)));

    std::mem::drop(temp_dir);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_store_and_retrieve_secret() -> Result<(), Box<dyn std::error::Error>> {
    use delegate2_messages::{InboundAppMessage, OutboundAppMessage};

    let contract = WrappedContract::new(
        Arc::new(ContractCode::from(vec![1])),
        Parameters::from(vec![]),
    );
    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;
    let _app = ContractInstanceId::try_from(contract.key.to_string()).unwrap();

    let secret_key = vec![42, 43, 44];
    let secret_value = vec![1, 2, 3, 4, 5, 6, 7, 8];

    let payload = bincode::serialize(&InboundAppMessage::StoreSecret {
        key: secret_key.clone(),
        value: secret_value.clone(),
    })?;
    let msg = ApplicationMessage::new(payload);
    let outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(msg)],
    )?;

    let response: OutboundAppMessage = match &outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(m) => bincode::deserialize(&m.payload)?,
        OutboundDelegateMsg::RequestUserInput(_)
        | OutboundDelegateMsg::ContextUpdated(_)
        | OutboundDelegateMsg::GetContractRequest(_)
        | OutboundDelegateMsg::PutContractRequest(_)
        | OutboundDelegateMsg::UpdateContractRequest(_)
        | OutboundDelegateMsg::SubscribeContractRequest(_)
        | OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage")
        }
    };
    assert!(matches!(response, OutboundAppMessage::SecretStored));

    let payload = bincode::serialize(&InboundAppMessage::GetNonExistentSecret(secret_key.clone()))?;
    let msg = ApplicationMessage::new(payload);
    let outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(msg)],
    )?;

    let response: OutboundAppMessage = match &outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(m) => bincode::deserialize(&m.payload)?,
        OutboundDelegateMsg::RequestUserInput(_)
        | OutboundDelegateMsg::ContextUpdated(_)
        | OutboundDelegateMsg::GetContractRequest(_)
        | OutboundDelegateMsg::PutContractRequest(_)
        | OutboundDelegateMsg::UpdateContractRequest(_)
        | OutboundDelegateMsg::SubscribeContractRequest(_)
        | OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage")
        }
    };
    match response {
        OutboundAppMessage::SecretResult(Some(value)) => {
            assert_eq!(value, secret_value);
        }
        other @ OutboundAppMessage::CreateInboxResponse(_)
        | other @ OutboundAppMessage::MessageSigned(_)
        | other @ OutboundAppMessage::ContextData(_)
        | other @ OutboundAppMessage::CounterValue(_)
        | other @ OutboundAppMessage::SecretExists(_)
        | other @ OutboundAppMessage::SecretResult(_)
        | other @ OutboundAppMessage::ContextWritten
        | other @ OutboundAppMessage::ContextCleared
        | other @ OutboundAppMessage::SecretStored
        | other @ OutboundAppMessage::SecretRemoved
        | other @ OutboundAppMessage::LargeContextWritten(_)
        | other @ OutboundAppMessage::LargeSecretStored(_)
        | other @ OutboundAppMessage::SecretStoreFailed => {
            panic!("Expected SecretResult(Some(...)), got {:?}", other)
        }
    }

    std::mem::drop(temp_dir);
    Ok(())
}

// Unix only: it makes the secrets directory unwritable through its mode bits.
// Windows ignores the read-only attribute on a directory, so the store would
// still succeed there.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn test_set_secret_failure_returns_secret_store_failed()
-> Result<(), Box<dyn std::error::Error>> {
    use delegate2_messages::{InboundAppMessage, OutboundAppMessage};

    let contract = WrappedContract::new(
        Arc::new(ContractCode::from(vec![1])),
        Parameters::from(vec![]),
    );
    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;
    let _app = ContractInstanceId::try_from(contract.key.to_string()).unwrap();

    // Make secrets directory read-only so store_secret fails with an I/O error
    let secrets_dir = temp_dir.path().join("secrets");
    std::fs::set_permissions(&secrets_dir, std::fs::Permissions::from_mode(0o444))?;

    let payload = bincode::serialize(&InboundAppMessage::StoreSecret {
        key: vec![1, 2, 3],
        value: vec![4, 5, 6],
    })?;
    let msg = ApplicationMessage::new(payload);
    let outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(msg)],
    )?;

    let response: OutboundAppMessage = match &outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(m) => bincode::deserialize(&m.payload)?,
        OutboundDelegateMsg::RequestUserInput(_)
        | OutboundDelegateMsg::ContextUpdated(_)
        | OutboundDelegateMsg::GetContractRequest(_)
        | OutboundDelegateMsg::PutContractRequest(_)
        | OutboundDelegateMsg::UpdateContractRequest(_)
        | OutboundDelegateMsg::SubscribeContractRequest(_)
        | OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage")
        }
    };
    assert!(
        matches!(response, OutboundAppMessage::SecretStoreFailed),
        "Expected SecretStoreFailed when secrets dir is read-only, got {:?}",
        response
    );

    // Restore permissions so temp_dir cleanup works
    std::fs::set_permissions(&secrets_dir, std::fs::Permissions::from_mode(0o755))?;
    std::mem::drop(temp_dir);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_read_empty_context() -> Result<(), Box<dyn std::error::Error>> {
    use delegate2_messages::{InboundAppMessage, OutboundAppMessage};

    let contract = WrappedContract::new(
        Arc::new(ContractCode::from(vec![1])),
        Parameters::from(vec![]),
    );
    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;
    let _app = ContractInstanceId::try_from(contract.key.to_string()).unwrap();

    let payload = bincode::serialize(&InboundAppMessage::ReadContext)?;
    let msg = ApplicationMessage::new(payload);
    let outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(msg)],
    )?;

    let response: OutboundAppMessage = match &outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(m) => bincode::deserialize(&m.payload)?,
        OutboundDelegateMsg::RequestUserInput(_)
        | OutboundDelegateMsg::ContextUpdated(_)
        | OutboundDelegateMsg::GetContractRequest(_)
        | OutboundDelegateMsg::PutContractRequest(_)
        | OutboundDelegateMsg::UpdateContractRequest(_)
        | OutboundDelegateMsg::SubscribeContractRequest(_)
        | OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage")
        }
    };
    match response {
        OutboundAppMessage::ContextData(data) => {
            assert!(data.is_empty());
        }
        other @ OutboundAppMessage::CreateInboxResponse(_)
        | other @ OutboundAppMessage::MessageSigned(_)
        | other @ OutboundAppMessage::CounterValue(_)
        | other @ OutboundAppMessage::SecretExists(_)
        | other @ OutboundAppMessage::SecretResult(_)
        | other @ OutboundAppMessage::ContextWritten
        | other @ OutboundAppMessage::ContextCleared
        | other @ OutboundAppMessage::SecretStored
        | other @ OutboundAppMessage::SecretRemoved
        | other @ OutboundAppMessage::LargeContextWritten(_)
        | other @ OutboundAppMessage::LargeSecretStored(_)
        | other @ OutboundAppMessage::SecretStoreFailed => {
            panic!("Expected ContextData, got {:?}", other)
        }
    }

    std::mem::drop(temp_dir);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_context_clear() -> Result<(), Box<dyn std::error::Error>> {
    use delegate2_messages::{InboundAppMessage, OutboundAppMessage};

    let contract = WrappedContract::new(
        Arc::new(ContractCode::from(vec![1])),
        Parameters::from(vec![]),
    );
    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;
    let _app = ContractInstanceId::try_from(contract.key.to_string()).unwrap();

    let test_data = vec![1, 2, 3, 4, 5];
    let payload = bincode::serialize(&InboundAppMessage::WriteContext(test_data.clone()))?;
    let msg = ApplicationMessage::new(payload);
    let _ = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(msg)],
    )?;

    let payload = bincode::serialize(&InboundAppMessage::ClearContext)?;
    let msg = ApplicationMessage::new(payload);
    let outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(msg)],
    )?;

    let response: OutboundAppMessage = match &outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(m) => bincode::deserialize(&m.payload)?,
        OutboundDelegateMsg::RequestUserInput(_)
        | OutboundDelegateMsg::ContextUpdated(_)
        | OutboundDelegateMsg::GetContractRequest(_)
        | OutboundDelegateMsg::PutContractRequest(_)
        | OutboundDelegateMsg::UpdateContractRequest(_)
        | OutboundDelegateMsg::SubscribeContractRequest(_)
        | OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage")
        }
    };
    assert!(matches!(response, OutboundAppMessage::ContextCleared));

    let payload = bincode::serialize(&InboundAppMessage::ReadContext)?;
    let msg = ApplicationMessage::new(payload);
    let outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(msg)],
    )?;

    let response: OutboundAppMessage = match &outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(m) => bincode::deserialize(&m.payload)?,
        OutboundDelegateMsg::RequestUserInput(_)
        | OutboundDelegateMsg::ContextUpdated(_)
        | OutboundDelegateMsg::GetContractRequest(_)
        | OutboundDelegateMsg::PutContractRequest(_)
        | OutboundDelegateMsg::UpdateContractRequest(_)
        | OutboundDelegateMsg::SubscribeContractRequest(_)
        | OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage")
        }
    };
    match response {
        OutboundAppMessage::ContextData(data) => {
            assert!(data.is_empty());
        }
        other @ OutboundAppMessage::CreateInboxResponse(_)
        | other @ OutboundAppMessage::MessageSigned(_)
        | other @ OutboundAppMessage::CounterValue(_)
        | other @ OutboundAppMessage::SecretExists(_)
        | other @ OutboundAppMessage::SecretResult(_)
        | other @ OutboundAppMessage::ContextWritten
        | other @ OutboundAppMessage::ContextCleared
        | other @ OutboundAppMessage::SecretStored
        | other @ OutboundAppMessage::SecretRemoved
        | other @ OutboundAppMessage::LargeContextWritten(_)
        | other @ OutboundAppMessage::LargeSecretStored(_)
        | other @ OutboundAppMessage::SecretStoreFailed => {
            panic!("Expected ContextData, got {:?}", other)
        }
    }

    std::mem::drop(temp_dir);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_context_shared_across_batch() -> Result<(), Box<dyn std::error::Error>> {
    use delegate2_messages::{InboundAppMessage, OutboundAppMessage};

    let contract = WrappedContract::new(
        Arc::new(ContractCode::from(vec![1])),
        Parameters::from(vec![]),
    );
    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;
    let _app = ContractInstanceId::try_from(contract.key.to_string()).unwrap();

    let messages: Vec<InboundDelegateMsg> = (0..3)
        .map(|_| {
            let payload = bincode::serialize(&InboundAppMessage::IncrementCounter).unwrap();
            InboundDelegateMsg::ApplicationMessage(ApplicationMessage::new(payload))
        })
        .collect();

    let outbound =
        runtime.inbound_app_message(delegate.key(), &vec![].into(), None, None, messages)?;

    assert_eq!(outbound.len(), 3);

    for (i, msg) in outbound.iter().enumerate() {
        let response: OutboundAppMessage = match msg {
            OutboundDelegateMsg::ApplicationMessage(m) => bincode::deserialize(&m.payload)?,
            OutboundDelegateMsg::RequestUserInput(_)
            | OutboundDelegateMsg::ContextUpdated(_)
            | OutboundDelegateMsg::GetContractRequest(_)
            | OutboundDelegateMsg::PutContractRequest(_)
            | OutboundDelegateMsg::UpdateContractRequest(_)
            | OutboundDelegateMsg::SubscribeContractRequest(_)
            | OutboundDelegateMsg::UnsubscribeContractRequest(_)
            | OutboundDelegateMsg::SendDelegateMessage(_) => {
                panic!("Expected ApplicationMessage")
            }
        };
        match response {
            OutboundAppMessage::CounterValue(value) => {
                assert_eq!(value, (i + 1) as u32);
            }
            other @ OutboundAppMessage::CreateInboxResponse(_)
            | other @ OutboundAppMessage::MessageSigned(_)
            | other @ OutboundAppMessage::ContextData(_)
            | other @ OutboundAppMessage::SecretExists(_)
            | other @ OutboundAppMessage::SecretResult(_)
            | other @ OutboundAppMessage::ContextWritten
            | other @ OutboundAppMessage::ContextCleared
            | other @ OutboundAppMessage::SecretStored
            | other @ OutboundAppMessage::SecretRemoved
            | other @ OutboundAppMessage::LargeContextWritten(_)
            | other @ OutboundAppMessage::LargeSecretStored(_)
            | other @ OutboundAppMessage::SecretStoreFailed => {
                panic!("Expected CounterValue, got {:?}", other)
            }
        }
    }

    std::mem::drop(temp_dir);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_remove_secret_host_function() -> Result<(), Box<dyn std::error::Error>> {
    use delegate2_messages::{InboundAppMessage, OutboundAppMessage};

    let contract = WrappedContract::new(
        Arc::new(ContractCode::from(vec![1])),
        Parameters::from(vec![]),
    );
    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;
    let _app = ContractInstanceId::try_from(contract.key.to_string()).unwrap();

    let secret_key = vec![50, 51, 52];
    let secret_value = vec![200, 201, 202];

    let payload = bincode::serialize(&InboundAppMessage::StoreSecret {
        key: secret_key.clone(),
        value: secret_value.clone(),
    })?;
    let msg = ApplicationMessage::new(payload);
    let _ = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(msg)],
    )?;

    let payload = bincode::serialize(&InboundAppMessage::HasSecret(secret_key.clone()))?;
    let msg = ApplicationMessage::new(payload);
    let outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(msg)],
    )?;
    let response: OutboundAppMessage = match &outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(m) => bincode::deserialize(&m.payload)?,
        OutboundDelegateMsg::RequestUserInput(_)
        | OutboundDelegateMsg::ContextUpdated(_)
        | OutboundDelegateMsg::GetContractRequest(_)
        | OutboundDelegateMsg::PutContractRequest(_)
        | OutboundDelegateMsg::UpdateContractRequest(_)
        | OutboundDelegateMsg::SubscribeContractRequest(_)
        | OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage")
        }
    };
    assert!(matches!(response, OutboundAppMessage::SecretExists(true)));

    let payload = bincode::serialize(&InboundAppMessage::RemoveSecret(secret_key.clone()))?;
    let msg = ApplicationMessage::new(payload);
    let outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(msg)],
    )?;
    let response: OutboundAppMessage = match &outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(m) => bincode::deserialize(&m.payload)?,
        OutboundDelegateMsg::RequestUserInput(_)
        | OutboundDelegateMsg::ContextUpdated(_)
        | OutboundDelegateMsg::GetContractRequest(_)
        | OutboundDelegateMsg::PutContractRequest(_)
        | OutboundDelegateMsg::UpdateContractRequest(_)
        | OutboundDelegateMsg::SubscribeContractRequest(_)
        | OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage")
        }
    };
    assert!(matches!(response, OutboundAppMessage::SecretRemoved));

    let payload = bincode::serialize(&InboundAppMessage::HasSecret(secret_key.clone()))?;
    let msg = ApplicationMessage::new(payload);
    let outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(msg)],
    )?;
    let response: OutboundAppMessage = match &outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(m) => bincode::deserialize(&m.payload)?,
        OutboundDelegateMsg::RequestUserInput(_)
        | OutboundDelegateMsg::ContextUpdated(_)
        | OutboundDelegateMsg::GetContractRequest(_)
        | OutboundDelegateMsg::PutContractRequest(_)
        | OutboundDelegateMsg::UpdateContractRequest(_)
        | OutboundDelegateMsg::SubscribeContractRequest(_)
        | OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage")
        }
    };
    assert!(matches!(response, OutboundAppMessage::SecretExists(false)));

    std::mem::drop(temp_dir);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_large_context_data() -> Result<(), Box<dyn std::error::Error>> {
    use delegate2_messages::{InboundAppMessage, OutboundAppMessage};

    let contract = WrappedContract::new(
        Arc::new(ContractCode::from(vec![1])),
        Parameters::from(vec![]),
    );
    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;
    let _app = ContractInstanceId::try_from(contract.key.to_string()).unwrap();

    // `DelegateContext::MAX_SIZE` caps the on-wire context size; pick the
    // largest value that fits with a margin so the persisted bytes still
    // round-trip through `DelegateContext::new(...)` on the next call.
    // The pre-fix version of this test wrote 1 MiB, well past the cap;
    // it only avoided the assertion because context didn't persist
    // between calls (the bug this PR fixes).
    let large_size = (freenet_stdlib::prelude::DelegateContext::MAX_SIZE / 2).min(256 * 1024);

    let payload = bincode::serialize(&InboundAppMessage::WriteLargeContext(large_size))?;
    let msg = ApplicationMessage::new(payload);
    let outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(msg)],
    )?;
    let response: OutboundAppMessage = match &outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(m) => bincode::deserialize(&m.payload)?,
        OutboundDelegateMsg::RequestUserInput(_)
        | OutboundDelegateMsg::ContextUpdated(_)
        | OutboundDelegateMsg::GetContractRequest(_)
        | OutboundDelegateMsg::PutContractRequest(_)
        | OutboundDelegateMsg::UpdateContractRequest(_)
        | OutboundDelegateMsg::SubscribeContractRequest(_)
        | OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage")
        }
    };
    match response {
        OutboundAppMessage::LargeContextWritten(size) => {
            assert_eq!(size, large_size);
        }
        other @ OutboundAppMessage::CreateInboxResponse(_)
        | other @ OutboundAppMessage::MessageSigned(_)
        | other @ OutboundAppMessage::ContextData(_)
        | other @ OutboundAppMessage::CounterValue(_)
        | other @ OutboundAppMessage::SecretExists(_)
        | other @ OutboundAppMessage::SecretResult(_)
        | other @ OutboundAppMessage::ContextWritten
        | other @ OutboundAppMessage::ContextCleared
        | other @ OutboundAppMessage::SecretStored
        | other @ OutboundAppMessage::SecretRemoved
        | other @ OutboundAppMessage::LargeSecretStored(_)
        | other @ OutboundAppMessage::SecretStoreFailed => {
            panic!("Expected LargeContextWritten, got {:?}", other)
        }
    }

    let payload = bincode::serialize(&InboundAppMessage::ReadContext)?;
    let msg = ApplicationMessage::new(payload);
    let outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(msg)],
    )?;
    let response: OutboundAppMessage = match &outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(m) => bincode::deserialize(&m.payload)?,
        OutboundDelegateMsg::RequestUserInput(_)
        | OutboundDelegateMsg::ContextUpdated(_)
        | OutboundDelegateMsg::GetContractRequest(_)
        | OutboundDelegateMsg::PutContractRequest(_)
        | OutboundDelegateMsg::UpdateContractRequest(_)
        | OutboundDelegateMsg::SubscribeContractRequest(_)
        | OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage")
        }
    };
    match response {
        OutboundAppMessage::ContextData(data) => {
            // Pre-fix this assertion expected `is_empty()` because the
            // context was reset between calls. With persistence the
            // bytes the delegate wrote on the previous call survive
            // and the read on this call must return them.
            assert_eq!(
                data.len(),
                large_size,
                "persisted context should round-trip the size the delegate wrote"
            );
        }
        other @ OutboundAppMessage::CreateInboxResponse(_)
        | other @ OutboundAppMessage::MessageSigned(_)
        | other @ OutboundAppMessage::CounterValue(_)
        | other @ OutboundAppMessage::SecretExists(_)
        | other @ OutboundAppMessage::SecretResult(_)
        | other @ OutboundAppMessage::ContextWritten
        | other @ OutboundAppMessage::ContextCleared
        | other @ OutboundAppMessage::SecretStored
        | other @ OutboundAppMessage::SecretRemoved
        | other @ OutboundAppMessage::LargeContextWritten(_)
        | other @ OutboundAppMessage::LargeSecretStored(_)
        | other @ OutboundAppMessage::SecretStoreFailed => {
            panic!("Expected ContextData, got {:?}", other)
        }
    }

    std::mem::drop(temp_dir);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_large_context_within_batch() -> Result<(), Box<dyn std::error::Error>> {
    use delegate2_messages::{InboundAppMessage, OutboundAppMessage};

    let contract = WrappedContract::new(
        Arc::new(ContractCode::from(vec![1])),
        Parameters::from(vec![]),
    );
    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;
    let _app = ContractInstanceId::try_from(contract.key.to_string()).unwrap();

    let large_size = 256 * 1024;

    let write_payload = bincode::serialize(&InboundAppMessage::WriteLargeContext(large_size))?;
    let read_payload = bincode::serialize(&InboundAppMessage::ReadContext)?;

    let messages = vec![
        InboundDelegateMsg::ApplicationMessage(ApplicationMessage::new(write_payload)),
        InboundDelegateMsg::ApplicationMessage(ApplicationMessage::new(read_payload)),
    ];

    let outbound =
        runtime.inbound_app_message(delegate.key(), &vec![].into(), None, None, messages)?;

    assert_eq!(outbound.len(), 2);

    let response: OutboundAppMessage = match &outbound[1] {
        OutboundDelegateMsg::ApplicationMessage(m) => bincode::deserialize(&m.payload)?,
        OutboundDelegateMsg::RequestUserInput(_)
        | OutboundDelegateMsg::ContextUpdated(_)
        | OutboundDelegateMsg::GetContractRequest(_)
        | OutboundDelegateMsg::PutContractRequest(_)
        | OutboundDelegateMsg::UpdateContractRequest(_)
        | OutboundDelegateMsg::SubscribeContractRequest(_)
        | OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage")
        }
    };
    match response {
        OutboundAppMessage::ContextData(data) => {
            assert_eq!(data.len(), large_size);
            for (i, byte) in data.iter().enumerate() {
                assert_eq!(*byte, (i % 256) as u8, "Data pattern mismatch at index {i}");
            }
        }
        other @ OutboundAppMessage::CreateInboxResponse(_)
        | other @ OutboundAppMessage::MessageSigned(_)
        | other @ OutboundAppMessage::CounterValue(_)
        | other @ OutboundAppMessage::SecretExists(_)
        | other @ OutboundAppMessage::SecretResult(_)
        | other @ OutboundAppMessage::ContextWritten
        | other @ OutboundAppMessage::ContextCleared
        | other @ OutboundAppMessage::SecretStored
        | other @ OutboundAppMessage::SecretRemoved
        | other @ OutboundAppMessage::LargeContextWritten(_)
        | other @ OutboundAppMessage::LargeSecretStored(_)
        | other @ OutboundAppMessage::SecretStoreFailed => {
            panic!("Expected ContextData, got {:?}", other)
        }
    }

    std::mem::drop(temp_dir);
    Ok(())
}

/// Indirect regression test for #3248 (stale WASM memory base pointer).
///
/// Storing a 1 MB secret forces `memory.grow` which can relocate WASM linear
/// memory. If the cached `MEM_ADDR.start_ptr` is not refreshed via
/// `refresh_mem_addr_from_caller`, the subsequent read uses a stale pointer
/// and returns garbage data. Under full parallel test suite runs (~1600 tests)
/// the relocation is more likely due to memory pressure.
/// A write must invalidate the host's per-`process()` secret memo, observed
/// through a real WASM guest rather than asserted about the source.
///
/// `get_secret_len` + `get_secret` both decrypt, so the host memoises the
/// plaintext for the duration of one `process()` call. `set_secret` and
/// `remove_secret` therefore have to clear it, or a read after a write in the
/// same call is served the PRE-WRITE bytes.
///
/// This replaces a source-scrape pin that asserted both host functions
/// contained `invalidate_secret_memo()`. That pin was defeatable by prose: the
/// mutation review deleted both real calls, left the string in a trailing `//`
/// comment, and the whole suite stayed green — the comment filter only
/// stripped lines that BEGIN with `//`, not comment tails. Worse, deleting
/// both calls killed exactly one test, the pin itself, so a string in a
/// comment was the entire protection for the invariant.
///
/// Nothing reached these call sites behaviourally before, and the reason is
/// narrow enough to be worth recording: `exec_inbound_with_env` builds one
/// `DelegateCallEnv` per inbound message, so batching two messages gives two
/// memos and cannot observe a stale one. The read, the write and the re-read
/// all have to happen inside a single `process()`, which needs a guest
/// handler — hence `ReadWriteRead` in `tests/test-delegate-2`.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_invalidates_the_secret_memo_within_one_process_call()
-> Result<(), Box<dyn std::error::Error>> {
    use delegate2_messages::{InboundAppMessage, OutboundAppMessage};

    let (delegate, mut runtime, _temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;
    let key = b"memo-invalidation".to_vec();

    let send = |runtime: &mut Runtime,
                msg: &InboundAppMessage|
     -> Result<OutboundAppMessage, Box<dyn std::error::Error>> {
        let payload = bincode::serialize(msg)?;
        let outbound = runtime.inbound_app_message(
            delegate.key(),
            &vec![].into(),
            None,
            None,
            vec![InboundDelegateMsg::ApplicationMessage(
                ApplicationMessage::new(payload),
            )],
        )?;
        match &outbound[0] {
            OutboundDelegateMsg::ApplicationMessage(m) => Ok(bincode::deserialize(&m.payload)?),
            other @ OutboundDelegateMsg::RequestUserInput(_)
            | other @ OutboundDelegateMsg::ContextUpdated(_)
            | other @ OutboundDelegateMsg::GetContractRequest(_)
            | other @ OutboundDelegateMsg::PutContractRequest(_)
            | other @ OutboundDelegateMsg::UpdateContractRequest(_)
            | other @ OutboundDelegateMsg::SubscribeContractRequest(_)
            | other @ OutboundDelegateMsg::UnsubscribeContractRequest(_)
            | other @ OutboundDelegateMsg::SendDelegateMessage(_) => {
                panic!("Expected ApplicationMessage, got {other:?}")
            }
        }
    };

    // Seed the key in an EARLIER call, so the read-write-read call below finds
    // something to memoise on its first read.
    let stored = send(
        &mut runtime,
        &InboundAppMessage::StoreSecret {
            key: key.clone(),
            value: b"before".to_vec(),
        },
    )?;
    assert!(
        matches!(stored, OutboundAppMessage::SecretStored),
        "seeding the secret must succeed, got {stored:?}"
    );

    // One process() call: read (populates the memo), write, read again.
    let observed = send(
        &mut runtime,
        &InboundAppMessage::ReadWriteRead {
            key: key.clone(),
            value: b"after".to_vec(),
        },
    )?;

    match observed {
        OutboundAppMessage::SecretResult(Some(bytes)) => assert_eq!(
            bytes,
            b"after".to_vec(),
            "the read AFTER the write must see the written bytes. Reading \
             `before` means set_secret did not invalidate the per-process() \
             secret memo, so the guest was served the pre-write plaintext"
        ),
        other @ OutboundAppMessage::SecretResult(None)
        | other @ OutboundAppMessage::CreateInboxResponse(_)
        | other @ OutboundAppMessage::MessageSigned(_)
        | other @ OutboundAppMessage::ContextData(_)
        | other @ OutboundAppMessage::CounterValue(_)
        | other @ OutboundAppMessage::SecretExists(_)
        | other @ OutboundAppMessage::ContextWritten
        | other @ OutboundAppMessage::ContextCleared
        | other @ OutboundAppMessage::SecretStored
        | other @ OutboundAppMessage::SecretRemoved
        | other @ OutboundAppMessage::LargeContextWritten(_)
        | other @ OutboundAppMessage::LargeSecretStored(_)
        | other @ OutboundAppMessage::SecretStoreFailed => panic!(
            "expected SecretResult(Some(..)) from the post-write read, got {other:?}. \
             SecretResult(None) means the write or the re-read failed outright"
        ),
    }

    Ok(())
}

/// #5857: a secret read that FAILS (as opposed to finding nothing) must not
/// reach the guest as absence, because every stdlib guest to date maps any
/// negative return of `get_secret` to `None` and a delegate acting on `None`
/// can initialise over real data.
///
/// The failure is injected by replacing the secret's blob with a symlink to a
/// directory, so `fs::read` fails with `EISDIR` (not `NotFound`)
/// deterministically, including when the suite runs as root, where a
/// `chmod 000` would not fail. Unix only (symlink creation).
///
/// Checked through a real guest, in three parts: the whole call fails (so a
/// frozen delegate is loud), the write the guest tries after the failed read is
/// refused (the planted directory survives), and a genuinely absent secret
/// still reads as absent.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_secret_read_fails_the_call_and_blocks_writes_not_reads_as_absent()
-> Result<(), Box<dyn std::error::Error>> {
    use delegate2_messages::{InboundAppMessage, OutboundAppMessage};

    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;
    let key = b"unreadable".to_vec();

    let send = |runtime: &mut Runtime, msg: &InboundAppMessage| {
        let payload = bincode::serialize(msg).expect("serialize");
        runtime.inbound_app_message(
            delegate.key(),
            &vec![].into(),
            None,
            None,
            vec![InboundDelegateMsg::ApplicationMessage(
                ApplicationMessage::new(payload),
            )],
        )
    };

    // Control: a secret that was never written is genuinely absent.
    let absent = send(
        &mut runtime,
        &InboundAppMessage::HasSecret(b"never-written".to_vec()),
    )?;
    let payloads = app_payloads(&absent);
    assert!(
        matches!(
            bincode::deserialize::<OutboundAppMessage>(&payloads[0])?,
            OutboundAppMessage::SecretExists(false)
        ),
        "a never-written secret must still read as absent"
    );

    // Seed it, then make its blob unreadable (but present).
    send(
        &mut runtime,
        &InboundAppMessage::StoreSecret {
            key: key.clone(),
            value: b"real data".to_vec(),
        },
    )?;
    let blob = temp_dir
        .path()
        .join("secrets")
        .join(delegate.key().encode())
        .join(freenet_stdlib::prelude::SecretsId::new(key.clone()).encode());
    assert!(blob.is_file(), "seeded blob must exist at {blob:?}");
    // A symlink to a directory: `fs::read` follows it and fails with EISDIR,
    // but a write would REPLACE the symlink (rename over a plain directory
    // fails by itself, which would make the write-refusal assertion below
    // vacuous).
    let unreadable_target = temp_dir.path().join("unreadable-target");
    std::fs::create_dir(&unreadable_target)?;
    std::fs::remove_file(&blob)?;
    std::os::unix::fs::symlink(&unreadable_target, &blob)?;

    // Read-then-write in one call: the read fails, so the call fails...
    let res = send(
        &mut runtime,
        &InboundAppMessage::ReadWriteRead {
            key: key.clone(),
            value: b"overwrite".to_vec(),
        },
    );
    let err = res.expect_err("a failed secret read must fail the whole delegate call");
    assert!(
        format!("{err}").contains("secret storage read failed"),
        "error must say the storage read failed, got: {err}"
    );
    // ...and the write the guest attempted afterwards was refused.
    assert!(
        blob.symlink_metadata()?.file_type().is_symlink(),
        "the write after a failed read must be refused, not replace the blob"
    );

    // has_secret must not answer "no" for a read that failed.
    let res = send(&mut runtime, &InboundAppMessage::HasSecret(key.clone()));
    let err = res.expect_err("has_secret on an unreadable secret must fail the call");
    assert!(
        format!("{err}").contains("secret storage read failed"),
        "has_secret must fail via the poisoned-read error, not return false: {err}"
    );

    // Poisoning is per invocation: once the blob is readable again the very
    // next call works normally, and sees the real data, not a stale failure.
    std::fs::remove_file(&blob)?;
    send(
        &mut runtime,
        &InboundAppMessage::StoreSecret {
            key: key.clone(),
            value: b"real data".to_vec(),
        },
    )?;
    let ok = send(&mut runtime, &InboundAppMessage::HasSecret(key.clone()))?;
    let payloads = app_payloads(&ok);
    assert!(
        matches!(
            bincode::deserialize::<OutboundAppMessage>(&payloads[0])?,
            OutboundAppMessage::SecretExists(true)
        ),
        "the call after a transient failure must work normally"
    );

    Ok(())
}

/// #5857: a removal after a failed read in the same call is refused, so a
/// delegate that took the failed read for absence cannot delete a different
/// secret on that belief. Guest-driven: the guest reads an unreadable secret,
/// then removes a healthy one. Fails if the `remove_secret` gate is deleted.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_secret_read_blocks_a_later_remove_in_the_same_call()
-> Result<(), Box<dyn std::error::Error>> {
    use delegate2_messages::InboundAppMessage;

    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;
    let send = |runtime: &mut Runtime, msg: &InboundAppMessage| {
        let payload = bincode::serialize(msg).expect("serialize");
        runtime.inbound_app_message(
            delegate.key(),
            &vec![].into(),
            None,
            None,
            vec![InboundDelegateMsg::ApplicationMessage(
                ApplicationMessage::new(payload),
            )],
        )
    };
    let blob_of = |key: &[u8]| {
        temp_dir
            .path()
            .join("secrets")
            .join(delegate.key().encode())
            .join(freenet_stdlib::prelude::SecretsId::new(key.to_vec()).encode())
    };

    let unreadable = b"unreadable".to_vec();
    let healthy = b"healthy".to_vec();
    for key in [&unreadable, &healthy] {
        send(
            &mut runtime,
            &InboundAppMessage::StoreSecret {
                key: key.clone(),
                value: b"real data".to_vec(),
            },
        )?;
    }
    let target = temp_dir.path().join("unreadable-target");
    std::fs::create_dir(&target)?;
    std::fs::remove_file(blob_of(&unreadable))?;
    std::os::unix::fs::symlink(&target, blob_of(&unreadable))?;

    let res = send(
        &mut runtime,
        &InboundAppMessage::ReadThenRemove {
            read_key: unreadable,
            remove_key: healthy.clone(),
        },
    );
    assert!(res.is_err(), "the call with a failed read must fail");
    assert!(
        blob_of(&healthy).is_file(),
        "a remove after a failed read must be refused, not delete the secret"
    );
    Ok(())
}

/// #5857 scope boundary, pinned: a blob that reads but does not authenticate
/// is deterministic corruption or a key mismatch, not a transient I/O failure.
/// It keeps its historical answer (absent, call succeeds) rather than failing
/// every call that touches it. Follow-up for refusing writes over it is tracked
/// in #6323.
#[tokio::test(flavor = "multi_thread")]
async fn a_corrupt_secret_blob_keeps_its_old_answer_and_does_not_poison_the_call()
-> Result<(), Box<dyn std::error::Error>> {
    use delegate2_messages::{InboundAppMessage, OutboundAppMessage};

    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;
    let key = b"corrupt".to_vec();
    let send = |runtime: &mut Runtime, msg: &InboundAppMessage| {
        let payload = bincode::serialize(msg).expect("serialize");
        runtime.inbound_app_message(
            delegate.key(),
            &vec![].into(),
            None,
            None,
            vec![InboundDelegateMsg::ApplicationMessage(
                ApplicationMessage::new(payload),
            )],
        )
    };
    send(
        &mut runtime,
        &InboundAppMessage::StoreSecret {
            key: key.clone(),
            value: b"real data".to_vec(),
        },
    )?;
    let blob = temp_dir
        .path()
        .join("secrets")
        .join(delegate.key().encode())
        .join(freenet_stdlib::prelude::SecretsId::new(key.clone()).encode());
    let mut bytes = std::fs::read(&blob)?;
    let last = bytes.len() - 1;
    bytes[last] ^= 0xff;
    std::fs::write(&blob, bytes)?;

    let out = send(&mut runtime, &InboundAppMessage::HasSecret(key))?;
    let payloads = app_payloads(&out);
    assert!(
        matches!(
            bincode::deserialize::<OutboundAppMessage>(&payloads[0])?,
            OutboundAppMessage::SecretExists(false)
        ),
        "a corrupt blob keeps its historical answer and does not fail the call"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_large_secret_data() -> Result<(), Box<dyn std::error::Error>> {
    use delegate2_messages::{InboundAppMessage, OutboundAppMessage};

    let contract = WrappedContract::new(
        Arc::new(ContractCode::from(vec![1])),
        Parameters::from(vec![]),
    );
    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;
    let _app = ContractInstanceId::try_from(contract.key.to_string()).unwrap();

    let secret_key = vec![77, 88, 99];
    let large_size = 1024 * 1024;

    let payload = bincode::serialize(&InboundAppMessage::StoreLargeSecret {
        key: secret_key.clone(),
        size: large_size,
    })?;
    let msg = ApplicationMessage::new(payload);
    let outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(msg)],
    )?;
    let response: OutboundAppMessage = match &outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(m) => bincode::deserialize(&m.payload)?,
        OutboundDelegateMsg::RequestUserInput(_)
        | OutboundDelegateMsg::ContextUpdated(_)
        | OutboundDelegateMsg::GetContractRequest(_)
        | OutboundDelegateMsg::PutContractRequest(_)
        | OutboundDelegateMsg::UpdateContractRequest(_)
        | OutboundDelegateMsg::SubscribeContractRequest(_)
        | OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage")
        }
    };
    match response {
        OutboundAppMessage::LargeSecretStored(size) => {
            assert_eq!(size, large_size);
        }
        other @ OutboundAppMessage::CreateInboxResponse(_)
        | other @ OutboundAppMessage::MessageSigned(_)
        | other @ OutboundAppMessage::ContextData(_)
        | other @ OutboundAppMessage::CounterValue(_)
        | other @ OutboundAppMessage::SecretExists(_)
        | other @ OutboundAppMessage::SecretResult(_)
        | other @ OutboundAppMessage::ContextWritten
        | other @ OutboundAppMessage::ContextCleared
        | other @ OutboundAppMessage::SecretStored
        | other @ OutboundAppMessage::SecretRemoved
        | other @ OutboundAppMessage::LargeContextWritten(_)
        | other @ OutboundAppMessage::SecretStoreFailed => {
            panic!("Expected LargeSecretStored, got {:?}", other)
        }
    }

    let payload = bincode::serialize(&InboundAppMessage::GetNonExistentSecret(secret_key.clone()))?;
    let msg = ApplicationMessage::new(payload);
    let outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(msg)],
    )?;
    let response: OutboundAppMessage = match &outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(m) => bincode::deserialize(&m.payload)?,
        OutboundDelegateMsg::RequestUserInput(_)
        | OutboundDelegateMsg::ContextUpdated(_)
        | OutboundDelegateMsg::GetContractRequest(_)
        | OutboundDelegateMsg::PutContractRequest(_)
        | OutboundDelegateMsg::UpdateContractRequest(_)
        | OutboundDelegateMsg::SubscribeContractRequest(_)
        | OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage")
        }
    };
    match response {
        OutboundAppMessage::SecretResult(Some(data)) => {
            assert_eq!(data.len(), large_size);
            for (i, byte) in data.iter().enumerate() {
                assert_eq!(*byte, (i % 256) as u8, "Data pattern mismatch at index {i}");
            }
        }
        other @ OutboundAppMessage::CreateInboxResponse(_)
        | other @ OutboundAppMessage::MessageSigned(_)
        | other @ OutboundAppMessage::ContextData(_)
        | other @ OutboundAppMessage::CounterValue(_)
        | other @ OutboundAppMessage::SecretExists(_)
        | other @ OutboundAppMessage::SecretResult(_)
        | other @ OutboundAppMessage::ContextWritten
        | other @ OutboundAppMessage::ContextCleared
        | other @ OutboundAppMessage::SecretStored
        | other @ OutboundAppMessage::SecretRemoved
        | other @ OutboundAppMessage::LargeContextWritten(_)
        | other @ OutboundAppMessage::LargeSecretStored(_)
        | other @ OutboundAppMessage::SecretStoreFailed => {
            panic!("Expected SecretResult(Some(...)), got {:?}", other)
        }
    }

    std::mem::drop(temp_dir);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_concurrent_delegate_execution() -> Result<(), Box<dyn std::error::Error>> {
    use delegate2_messages::{InboundAppMessage, OutboundAppMessage};
    use std::sync::Arc;
    use tokio::sync::Barrier;

    let (delegate1, runtime1, temp_dir1) = setup_runtime(TEST_DELEGATE_2).await?;
    let (delegate2, runtime2, temp_dir2) = setup_runtime(TEST_DELEGATE_2).await?;

    let contract = WrappedContract::new(
        Arc::new(ContractCode::from(vec![1])),
        Parameters::from(vec![]),
    );
    let _app = ContractInstanceId::try_from(contract.key.to_string()).unwrap();

    let runtime1 = Arc::new(std::sync::Mutex::new(runtime1));
    let runtime2 = Arc::new(std::sync::Mutex::new(runtime2));
    let delegate1 = Arc::new(delegate1);
    let delegate2 = Arc::new(delegate2);

    let barrier = Arc::new(Barrier::new(2));

    let barrier1 = barrier.clone();
    let runtime1_clone = runtime1.clone();
    let delegate1_clone = delegate1.clone();
    let handle1 = tokio::spawn(async move {
        barrier1.wait().await;

        let secret_key = b"thread1_key".to_vec();
        let secret_value = b"thread1_value".to_vec();

        let payload = bincode::serialize(&InboundAppMessage::StoreSecret {
            key: secret_key.clone(),
            value: secret_value.clone(),
        })
        .unwrap();
        let msg = ApplicationMessage::new(payload);
        {
            let mut runtime = runtime1_clone.lock().unwrap();
            let _ = runtime
                .inbound_app_message(
                    delegate1_clone.key(),
                    &vec![].into(),
                    None,
                    None,
                    vec![InboundDelegateMsg::ApplicationMessage(msg)],
                )
                .unwrap();
        }

        let payload =
            bincode::serialize(&InboundAppMessage::GetNonExistentSecret(secret_key.clone()))
                .unwrap();
        let msg = ApplicationMessage::new(payload);
        let outbound = {
            let mut runtime = runtime1_clone.lock().unwrap();
            runtime
                .inbound_app_message(
                    delegate1_clone.key(),
                    &vec![].into(),
                    None,
                    None,
                    vec![InboundDelegateMsg::ApplicationMessage(msg)],
                )
                .unwrap()
        };

        let response: OutboundAppMessage = match &outbound[0] {
            OutboundDelegateMsg::ApplicationMessage(m) => bincode::deserialize(&m.payload).unwrap(),
            OutboundDelegateMsg::RequestUserInput(_)
            | OutboundDelegateMsg::ContextUpdated(_)
            | OutboundDelegateMsg::GetContractRequest(_)
            | OutboundDelegateMsg::PutContractRequest(_)
            | OutboundDelegateMsg::UpdateContractRequest(_)
            | OutboundDelegateMsg::SubscribeContractRequest(_)
            | OutboundDelegateMsg::UnsubscribeContractRequest(_)
            | OutboundDelegateMsg::SendDelegateMessage(_) => {
                panic!("Expected ApplicationMessage")
            }
        };
        match response {
            OutboundAppMessage::SecretResult(Some(value)) => {
                assert_eq!(value, secret_value);
            }
            other @ OutboundAppMessage::CreateInboxResponse(_)
            | other @ OutboundAppMessage::MessageSigned(_)
            | other @ OutboundAppMessage::ContextData(_)
            | other @ OutboundAppMessage::CounterValue(_)
            | other @ OutboundAppMessage::SecretExists(_)
            | other @ OutboundAppMessage::SecretResult(_)
            | other @ OutboundAppMessage::ContextWritten
            | other @ OutboundAppMessage::ContextCleared
            | other @ OutboundAppMessage::SecretStored
            | other @ OutboundAppMessage::SecretRemoved
            | other @ OutboundAppMessage::LargeContextWritten(_)
            | other @ OutboundAppMessage::LargeSecretStored(_)
            | other @ OutboundAppMessage::SecretStoreFailed => panic!(
                "Thread 1: Expected SecretResult(Some(...)), got {:?}",
                other
            ),
        }
    });

    let barrier2 = barrier.clone();
    let runtime2_clone = runtime2.clone();
    let delegate2_clone = delegate2.clone();
    let handle2 = tokio::spawn(async move {
        barrier2.wait().await;

        let secret_key = b"thread2_key".to_vec();
        let secret_value = b"thread2_value".to_vec();

        let payload = bincode::serialize(&InboundAppMessage::StoreSecret {
            key: secret_key.clone(),
            value: secret_value.clone(),
        })
        .unwrap();
        let msg = ApplicationMessage::new(payload);
        {
            let mut runtime = runtime2_clone.lock().unwrap();
            let _ = runtime
                .inbound_app_message(
                    delegate2_clone.key(),
                    &vec![].into(),
                    None,
                    None,
                    vec![InboundDelegateMsg::ApplicationMessage(msg)],
                )
                .unwrap();
        }

        let payload =
            bincode::serialize(&InboundAppMessage::GetNonExistentSecret(secret_key.clone()))
                .unwrap();
        let msg = ApplicationMessage::new(payload);
        let outbound = {
            let mut runtime = runtime2_clone.lock().unwrap();
            runtime
                .inbound_app_message(
                    delegate2_clone.key(),
                    &vec![].into(),
                    None,
                    None,
                    vec![InboundDelegateMsg::ApplicationMessage(msg)],
                )
                .unwrap()
        };

        let response: OutboundAppMessage = match &outbound[0] {
            OutboundDelegateMsg::ApplicationMessage(m) => bincode::deserialize(&m.payload).unwrap(),
            OutboundDelegateMsg::RequestUserInput(_)
            | OutboundDelegateMsg::ContextUpdated(_)
            | OutboundDelegateMsg::GetContractRequest(_)
            | OutboundDelegateMsg::PutContractRequest(_)
            | OutboundDelegateMsg::UpdateContractRequest(_)
            | OutboundDelegateMsg::SubscribeContractRequest(_)
            | OutboundDelegateMsg::UnsubscribeContractRequest(_)
            | OutboundDelegateMsg::SendDelegateMessage(_) => {
                panic!("Expected ApplicationMessage")
            }
        };
        match response {
            OutboundAppMessage::SecretResult(Some(value)) => {
                assert_eq!(value, secret_value);
            }
            other @ OutboundAppMessage::CreateInboxResponse(_)
            | other @ OutboundAppMessage::MessageSigned(_)
            | other @ OutboundAppMessage::ContextData(_)
            | other @ OutboundAppMessage::CounterValue(_)
            | other @ OutboundAppMessage::SecretExists(_)
            | other @ OutboundAppMessage::SecretResult(_)
            | other @ OutboundAppMessage::ContextWritten
            | other @ OutboundAppMessage::ContextCleared
            | other @ OutboundAppMessage::SecretStored
            | other @ OutboundAppMessage::SecretRemoved
            | other @ OutboundAppMessage::LargeContextWritten(_)
            | other @ OutboundAppMessage::LargeSecretStored(_)
            | other @ OutboundAppMessage::SecretStoreFailed => panic!(
                "Thread 2: Expected SecretResult(Some(...)), got {:?}",
                other
            ),
        }
    });

    handle1.await?;
    handle2.await?;

    std::mem::drop(temp_dir1);
    std::mem::drop(temp_dir2);
    Ok(())
}

const TEST_DELEGATE_LOCAL_CONTRACT_STATE: &str = "test_delegate_local_contract_state";

/// Message types for `tests/test-delegate-local-contract-state`. They are
/// bincode'd across the WASM boundary, so they must match the fixture's own
/// definitions variant for variant.
mod local_contract_state_messages {
    use super::*;

    #[derive(Debug, Serialize, Deserialize)]
    pub enum InboundAppMessage {
        GetContractState { contract_id: [u8; 32] },
    }

    #[derive(Debug, Serialize, Deserialize)]
    pub enum OutboundAppMessage {
        ContractState {
            contract_id: [u8; 32],
            state: Vec<u8>,
        },
        ContractNotFound {
            contract_id: [u8; 32],
            error_code: i64,
        },
    }
}

/// End-to-end: a real compiled WASM delegate reads the state this node holds
/// through `__frnt__delegate__get_contract_state_len` and
/// `__frnt__delegate__get_contract_state`, called from inside `process()`
/// and served from the ReDb state store.
#[tokio::test(flavor = "multi_thread")]
async fn test_delegate_reads_local_contract_state() -> Result<(), Box<dyn std::error::Error>> {
    use crate::contract::storages::Storage;
    use crate::wasm_runtime::StateStorage;
    use local_contract_state_messages::*;

    let temp_dir = get_temp_dir();
    let contracts_dir = temp_dir.path().join("contracts");
    let delegates_dir = temp_dir.path().join("delegates");
    let secrets_dir = temp_dir.path().join("secrets");

    let db = Storage::new(temp_dir.path()).await?;
    let contract_store = ContractStore::new(contracts_dir, 10_000, db.clone())?;
    let delegate_store = DelegateStore::new(delegates_dir, 10_000, db.clone())?;
    let secret_store = SecretsStore::new(secrets_dir, Default::default(), db.clone())?;

    let mut runtime = Runtime::build(contract_store, delegate_store, secret_store, false).unwrap();
    runtime.set_state_store_db(db.clone());

    // Store contract state in the DB so the delegate can read it
    let contract_instance_id = ContractInstanceId::new([42u8; 32]);
    let contract_code = ContractCode::from(vec![1, 2, 3]);
    let contract_key = ContractKey::from_id_and_code(contract_instance_id, *contract_code.hash());
    let expected_state = vec![10, 20, 30, 40, 50, 60, 70, 80];
    db.store(contract_key, WrappedState::new(expected_state.clone()))
        .await?;
    // Index the contract so code_hash_from_id() works
    runtime.contract_store.ensure_key_indexed(&contract_key)?;

    // Load the fixture delegate
    let delegate = {
        let bytes = super::super::tests::get_test_module(TEST_DELEGATE_LOCAL_CONTRACT_STATE)?;
        DelegateContainer::Wasm(DelegateWasmAPIVersion::V1(Delegate::from((
            &bytes.into(),
            &vec![].into(),
        ))))
    };
    runtime
        .delegate_store
        .store_delegate(delegate.clone())
        .expect("fixture delegate must store: Delegate::from derives its key");

    let key = XChaCha20Poly1305::generate_key(&mut OsRng);
    let cipher = XChaCha20Poly1305::new(&key);
    let nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);
    let _registered = runtime
        .secret_store
        .register_delegate(delegate.key().clone(), cipher, nonce);

    // Send a message asking the delegate to read the contract state
    let _app_id = ContractInstanceId::new([1u8; 32]);
    let command = InboundAppMessage::GetContractState {
        contract_id: [42u8; 32],
    };
    let payload = bincode::serialize(&command)?;
    let app_msg = ApplicationMessage::new(payload);

    let outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(app_msg)],
    )?;

    assert_eq!(outbound.len(), 1, "Expected exactly one outbound message");
    let response_msg = match &outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(msg) => msg,
        other @ OutboundDelegateMsg::RequestUserInput(_)
        | other @ OutboundDelegateMsg::ContextUpdated(_)
        | other @ OutboundDelegateMsg::GetContractRequest(_)
        | other @ OutboundDelegateMsg::PutContractRequest(_)
        | other @ OutboundDelegateMsg::UpdateContractRequest(_)
        | other @ OutboundDelegateMsg::SubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage, got {:?}", other)
        }
    };
    assert!(response_msg.processed);

    let response: OutboundAppMessage = bincode::deserialize(&response_msg.payload)?;
    match response {
        OutboundAppMessage::ContractState { contract_id, state } => {
            assert_eq!(contract_id, [42u8; 32]);
            assert_eq!(
                state, expected_state,
                "the delegate should read the state this node holds"
            );
        }
        other @ OutboundAppMessage::ContractNotFound { .. } => {
            panic!("delegate returned {other:?} — expected ContractState");
        }
    }

    std::mem::drop(temp_dir);
    Ok(())
}

/// A contract this node does not hold comes back as a negative error code.
#[tokio::test(flavor = "multi_thread")]
async fn test_delegate_local_contract_state_not_found() -> Result<(), Box<dyn std::error::Error>> {
    use crate::contract::storages::Storage;
    use local_contract_state_messages::*;

    let temp_dir = get_temp_dir();
    let contracts_dir = temp_dir.path().join("contracts");
    let delegates_dir = temp_dir.path().join("delegates");
    let secrets_dir = temp_dir.path().join("secrets");

    let db = Storage::new(temp_dir.path()).await?;
    let contract_store = ContractStore::new(contracts_dir, 10_000, db.clone())?;
    let delegate_store = DelegateStore::new(delegates_dir, 10_000, db.clone())?;
    let secret_store = SecretsStore::new(secrets_dir, Default::default(), db.clone())?;

    let mut runtime = Runtime::build(contract_store, delegate_store, secret_store, false).unwrap();
    runtime.set_state_store_db(db);

    // Load the fixture delegate (no contract state stored — should get not-found)
    let delegate = {
        let bytes = super::super::tests::get_test_module(TEST_DELEGATE_LOCAL_CONTRACT_STATE)?;
        DelegateContainer::Wasm(DelegateWasmAPIVersion::V1(Delegate::from((
            &bytes.into(),
            &vec![].into(),
        ))))
    };
    runtime
        .delegate_store
        .store_delegate(delegate.clone())
        .expect("fixture delegate must store: Delegate::from derives its key");

    let key = XChaCha20Poly1305::generate_key(&mut OsRng);
    let cipher = XChaCha20Poly1305::new(&key);
    let nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);
    let _registered = runtime
        .secret_store
        .register_delegate(delegate.key().clone(), cipher, nonce);

    // Ask for a contract that doesn't exist
    let _app_id = ContractInstanceId::new([1u8; 32]);
    let command = InboundAppMessage::GetContractState {
        contract_id: [99u8; 32],
    };
    let payload = bincode::serialize(&command)?;
    let app_msg = ApplicationMessage::new(payload);

    let outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(app_msg)],
    )?;

    assert_eq!(outbound.len(), 1);
    let response_msg = match &outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(msg) => msg,
        other @ OutboundDelegateMsg::RequestUserInput(_)
        | other @ OutboundDelegateMsg::ContextUpdated(_)
        | other @ OutboundDelegateMsg::GetContractRequest(_)
        | other @ OutboundDelegateMsg::PutContractRequest(_)
        | other @ OutboundDelegateMsg::UpdateContractRequest(_)
        | other @ OutboundDelegateMsg::SubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage, got {:?}", other)
        }
    };

    let response: OutboundAppMessage = bincode::deserialize(&response_msg.payload)?;
    match response {
        OutboundAppMessage::ContractNotFound { error_code, .. } => {
            assert!(
                error_code < 0,
                "Expected negative error code for not-found, got {error_code}"
            );
        }
        other @ OutboundAppMessage::ContractState { .. } => {
            panic!("Expected ContractNotFound for non-existent contract, got {other:?}");
        }
    }

    std::mem::drop(temp_dir);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_put_contract_request_response() -> Result<(), Box<dyn std::error::Error>> {
    use capabilities_messages::*;

    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_CAPABILITIES).await?;

    let _app_id = ContractInstanceId::new([1u8; 32]);

    let code = ContractCode::from(vec![0u8; 10]);
    let params = Parameters::from(vec![]);
    let wrapped = WrappedContract::new(Arc::new(code), params);
    let contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(wrapped));
    let contract_key = contract.key();

    let command = DelegateCommand::PutContractState {
        contract,
        state: vec![10, 20, 30],
    };
    let payload = bincode::serialize(&command)?;
    let app_msg = ApplicationMessage::new(payload);

    let outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(app_msg)],
    )?;

    assert_eq!(outbound.len(), 1, "Expected exactly one outbound message");
    let put_request = match &outbound[0] {
        OutboundDelegateMsg::PutContractRequest(req) => req.clone(),
        other @ OutboundDelegateMsg::ApplicationMessage(_)
        | other @ OutboundDelegateMsg::RequestUserInput(_)
        | other @ OutboundDelegateMsg::ContextUpdated(_)
        | other @ OutboundDelegateMsg::GetContractRequest(_)
        | other @ OutboundDelegateMsg::UpdateContractRequest(_)
        | other @ OutboundDelegateMsg::SubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected PutContractRequest, got {:?}", other)
        }
    };
    assert_eq!(put_request.contract.key(), contract_key);
    assert!(!put_request.processed);

    let response = InboundDelegateMsg::PutContractResponse(PutContractResponse {
        contract_id: *contract_key.id(),
        result: Ok(()),
        context: put_request.context.clone(),
    });

    let final_outbound =
        runtime.inbound_app_message(delegate.key(), &vec![].into(), None, None, vec![response])?;

    assert_eq!(
        final_outbound.len(),
        1,
        "Expected exactly one final message"
    );
    let final_msg = match &final_outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(msg) => msg,
        other @ OutboundDelegateMsg::RequestUserInput(_)
        | other @ OutboundDelegateMsg::ContextUpdated(_)
        | other @ OutboundDelegateMsg::GetContractRequest(_)
        | other @ OutboundDelegateMsg::PutContractRequest(_)
        | other @ OutboundDelegateMsg::UpdateContractRequest(_)
        | other @ OutboundDelegateMsg::SubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage, got {:?}", other)
        }
    };
    assert!(final_msg.processed);

    let response: DelegateResponse = bincode::deserialize(&final_msg.payload)?;
    match response {
        DelegateResponse::ContractPutResult { success, error, .. } => {
            assert!(success);
            assert!(error.is_none());
        }
        other @ DelegateResponse::ContractState { .. }
        | other @ DelegateResponse::MultipleContractStates { .. }
        | other @ DelegateResponse::Echo { .. }
        | other @ DelegateResponse::ContractUpdateResult { .. }
        | other @ DelegateResponse::ContractSubscribeResult { .. }
        | other @ DelegateResponse::ContractNotificationReceived { .. }
        | other @ DelegateResponse::Error { .. } => {
            panic!("Expected ContractPutResult, got {:?}", other)
        }
    }

    std::mem::drop(temp_dir);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_update_contract_request_response() -> Result<(), Box<dyn std::error::Error>> {
    use capabilities_messages::*;

    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_CAPABILITIES).await?;

    let contract_id = ContractInstanceId::new([42u8; 32]);
    let _app_id = ContractInstanceId::new([1u8; 32]);

    let command = DelegateCommand::UpdateContractState {
        contract_id,
        state: vec![10, 20, 30],
    };
    let payload = bincode::serialize(&command)?;
    let app_msg = ApplicationMessage::new(payload);

    let outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(app_msg)],
    )?;

    assert_eq!(outbound.len(), 1, "Expected exactly one outbound message");
    let update_request = match &outbound[0] {
        OutboundDelegateMsg::UpdateContractRequest(req) => req.clone(),
        other @ OutboundDelegateMsg::ApplicationMessage(_)
        | other @ OutboundDelegateMsg::RequestUserInput(_)
        | other @ OutboundDelegateMsg::ContextUpdated(_)
        | other @ OutboundDelegateMsg::GetContractRequest(_)
        | other @ OutboundDelegateMsg::PutContractRequest(_)
        | other @ OutboundDelegateMsg::SubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected UpdateContractRequest, got {:?}", other)
        }
    };
    assert_eq!(update_request.contract_id, contract_id);
    assert!(!update_request.processed);

    let response = InboundDelegateMsg::UpdateContractResponse(UpdateContractResponse {
        contract_id,
        result: Ok(()),
        context: update_request.context.clone(),
    });

    let final_outbound =
        runtime.inbound_app_message(delegate.key(), &vec![].into(), None, None, vec![response])?;

    assert_eq!(
        final_outbound.len(),
        1,
        "Expected exactly one final message"
    );
    let final_msg = match &final_outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(msg) => msg,
        other @ OutboundDelegateMsg::RequestUserInput(_)
        | other @ OutboundDelegateMsg::ContextUpdated(_)
        | other @ OutboundDelegateMsg::GetContractRequest(_)
        | other @ OutboundDelegateMsg::PutContractRequest(_)
        | other @ OutboundDelegateMsg::UpdateContractRequest(_)
        | other @ OutboundDelegateMsg::SubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage, got {:?}", other)
        }
    };
    assert!(final_msg.processed);

    let response: DelegateResponse = bincode::deserialize(&final_msg.payload)?;
    match response {
        DelegateResponse::ContractUpdateResult {
            contract_id: id,
            success,
            error,
        } => {
            assert_eq!(id, contract_id);
            assert!(success);
            assert!(error.is_none());
        }
        other @ DelegateResponse::ContractState { .. }
        | other @ DelegateResponse::MultipleContractStates { .. }
        | other @ DelegateResponse::Echo { .. }
        | other @ DelegateResponse::ContractPutResult { .. }
        | other @ DelegateResponse::ContractSubscribeResult { .. }
        | other @ DelegateResponse::ContractNotificationReceived { .. }
        | other @ DelegateResponse::Error { .. } => {
            panic!("Expected ContractUpdateResult, got {:?}", other)
        }
    }

    std::mem::drop(temp_dir);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_subscribe_contract_request_response() -> Result<(), Box<dyn std::error::Error>> {
    use capabilities_messages::*;

    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_CAPABILITIES).await?;

    let contract_id = ContractInstanceId::new([42u8; 32]);
    let _app_id = ContractInstanceId::new([1u8; 32]);

    let command = DelegateCommand::SubscribeContract { contract_id };
    let payload = bincode::serialize(&command)?;
    let app_msg = ApplicationMessage::new(payload);

    let outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(app_msg)],
    )?;

    assert_eq!(outbound.len(), 1, "Expected exactly one outbound message");
    let subscribe_request = match &outbound[0] {
        OutboundDelegateMsg::SubscribeContractRequest(req) => req.clone(),
        other @ OutboundDelegateMsg::ApplicationMessage(_)
        | other @ OutboundDelegateMsg::RequestUserInput(_)
        | other @ OutboundDelegateMsg::ContextUpdated(_)
        | other @ OutboundDelegateMsg::GetContractRequest(_)
        | other @ OutboundDelegateMsg::PutContractRequest(_)
        | other @ OutboundDelegateMsg::UpdateContractRequest(_)
        | other @ OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected SubscribeContractRequest, got {:?}", other)
        }
    };
    assert_eq!(subscribe_request.contract_id, contract_id);
    assert!(!subscribe_request.processed);

    let response = InboundDelegateMsg::SubscribeContractResponse(SubscribeContractResponse {
        contract_id,
        result: Err("not yet implemented".to_string()),
        context: subscribe_request.context.clone(),
    });

    let final_outbound =
        runtime.inbound_app_message(delegate.key(), &vec![].into(), None, None, vec![response])?;

    assert_eq!(
        final_outbound.len(),
        1,
        "Expected exactly one final message"
    );
    let final_msg = match &final_outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(msg) => msg,
        other @ OutboundDelegateMsg::RequestUserInput(_)
        | other @ OutboundDelegateMsg::ContextUpdated(_)
        | other @ OutboundDelegateMsg::GetContractRequest(_)
        | other @ OutboundDelegateMsg::PutContractRequest(_)
        | other @ OutboundDelegateMsg::UpdateContractRequest(_)
        | other @ OutboundDelegateMsg::SubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage, got {:?}", other)
        }
    };
    assert!(final_msg.processed);

    let response: DelegateResponse = bincode::deserialize(&final_msg.payload)?;
    match response {
        DelegateResponse::ContractSubscribeResult {
            contract_id: id,
            success,
            error,
        } => {
            assert_eq!(id, contract_id);
            assert!(!success);
            assert!(error.is_some());
        }
        other @ DelegateResponse::ContractState { .. }
        | other @ DelegateResponse::MultipleContractStates { .. }
        | other @ DelegateResponse::Echo { .. }
        | other @ DelegateResponse::ContractPutResult { .. }
        | other @ DelegateResponse::ContractUpdateResult { .. }
        | other @ DelegateResponse::ContractNotificationReceived { .. }
        | other @ DelegateResponse::Error { .. } => {
            panic!("Expected ContractSubscribeResult, got {:?}", other)
        }
    }

    std::mem::drop(temp_dir);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_contract_notification_delivered() -> Result<(), Box<dyn std::error::Error>> {
    use capabilities_messages::*;

    let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_CAPABILITIES).await?;

    let contract_id = ContractInstanceId::new([42u8; 32]);
    let new_state = vec![10, 20, 30, 40];

    let notification = InboundDelegateMsg::ContractNotification(ContractNotification {
        contract_id,
        new_state: WrappedState::new(new_state.clone()),
        context: DelegateContext::default(),
    });

    let outbound = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![notification],
    )?;

    assert_eq!(outbound.len(), 1, "Expected exactly one outbound message");
    let msg = match &outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(msg) => msg,
        other @ OutboundDelegateMsg::RequestUserInput(_)
        | other @ OutboundDelegateMsg::ContextUpdated(_)
        | other @ OutboundDelegateMsg::GetContractRequest(_)
        | other @ OutboundDelegateMsg::PutContractRequest(_)
        | other @ OutboundDelegateMsg::UpdateContractRequest(_)
        | other @ OutboundDelegateMsg::SubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage, got {:?}", other)
        }
    };
    assert!(msg.processed);

    let response: DelegateResponse = bincode::deserialize(&msg.payload)?;
    match response {
        DelegateResponse::ContractNotificationReceived {
            contract_id: id,
            new_state: state,
        } => {
            assert_eq!(id, contract_id);
            assert_eq!(state, new_state);
        }
        other @ DelegateResponse::ContractState { .. }
        | other @ DelegateResponse::MultipleContractStates { .. }
        | other @ DelegateResponse::Echo { .. }
        | other @ DelegateResponse::ContractPutResult { .. }
        | other @ DelegateResponse::ContractUpdateResult { .. }
        | other @ DelegateResponse::ContractSubscribeResult { .. }
        | other @ DelegateResponse::Error { .. } => {
            panic!("Expected ContractNotificationReceived, got {:?}", other)
        }
    }

    std::mem::drop(temp_dir);
    Ok(())
}

/// End-to-end integration test: subscribe → registry populated → notification delivered.
///
/// Verifies the full pipeline:
/// 1. Delegate subscribes to a contract via SubscribeContractRequest
/// 2. Subscription is registered in the delegate subscription registry
/// 3. ContractNotification is delivered to the delegate
/// 4. Delegate responds with ContractNotificationReceived
/// 5. Cleanup: unregister delegate removes subscription entries
#[tokio::test(flavor = "multi_thread")]
async fn test_subscribe_then_notify_roundtrip() -> Result<(), Box<dyn std::error::Error>> {
    use crate::contract::storages::Storage;
    use crate::wasm_runtime::StateStorage;
    use capabilities_messages::*;

    let temp_dir = get_temp_dir();
    let contracts_dir = temp_dir.path().join("contracts");
    let delegates_dir = temp_dir.path().join("delegates");
    let secrets_dir = temp_dir.path().join("secrets");

    let db = Storage::new(temp_dir.path()).await?;
    let contract_store = ContractStore::new(contracts_dir, 10_000, db.clone())?;
    let delegate_store = DelegateStore::new(delegates_dir, 10_000, db.clone())?;
    let secret_store = SecretsStore::new(secrets_dir, Default::default(), db.clone())?;

    let mut runtime = Runtime::build(contract_store, delegate_store, secret_store, false).unwrap();
    runtime.set_state_store_db(db.clone());

    // Set up a contract so subscribe validation passes
    let contract_instance_id = ContractInstanceId::new([42u8; 32]);
    let contract_code = ContractCode::from(vec![42, 2, 3]);
    let contract_key = ContractKey::from_id_and_code(contract_instance_id, *contract_code.hash());
    runtime.contract_store.ensure_key_indexed(&contract_key)?;
    db.store(contract_key, WrappedState::new(vec![1, 2, 3]))
        .await?;

    // Load the delegate
    let delegate = {
        let bytes = super::super::tests::get_test_module(TEST_DELEGATE_CAPABILITIES)?;
        DelegateContainer::Wasm(DelegateWasmAPIVersion::V1(Delegate::from((
            &bytes.into(),
            &vec![].into(),
        ))))
    };
    runtime
        .delegate_store
        .store_delegate(delegate.clone())
        .expect("fixture delegate must store: Delegate::from derives its key");

    let key = XChaCha20Poly1305::generate_key(&mut OsRng);
    let cipher = XChaCha20Poly1305::new(&key);
    let nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);
    let _registered = runtime
        .secret_store
        .register_delegate(delegate.key().clone(), cipher, nonce);

    let delegate_key = delegate.key().clone();
    let _app_id = ContractInstanceId::new([1u8; 32]);

    // --- Step 1: Delegate subscribes to the contract ---
    let subscribe_cmd = DelegateCommand::SubscribeContract {
        contract_id: contract_instance_id,
    };
    let payload = bincode::serialize(&subscribe_cmd)?;
    let app_msg = ApplicationMessage::new(payload);

    let outbound = runtime.inbound_app_message(
        &delegate_key,
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(app_msg)],
    )?;

    // Should emit SubscribeContractRequest
    assert_eq!(outbound.len(), 1);
    let subscribe_req = match &outbound[0] {
        OutboundDelegateMsg::SubscribeContractRequest(req) => req.clone(),
        other @ OutboundDelegateMsg::ApplicationMessage(_)
        | other @ OutboundDelegateMsg::RequestUserInput(_)
        | other @ OutboundDelegateMsg::ContextUpdated(_)
        | other @ OutboundDelegateMsg::GetContractRequest(_)
        | other @ OutboundDelegateMsg::PutContractRequest(_)
        | other @ OutboundDelegateMsg::UpdateContractRequest(_)
        | other @ OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected SubscribeContractRequest, got {:?}", other)
        }
    };
    assert_eq!(subscribe_req.contract_id, contract_instance_id);

    // Simulate the V1 subscribe handler path (contract.rs:387-405):
    // validate contract existence via lookup, then register if found.
    let subscribe_result = if runtime
        .contract_store
        .code_hash_from_id(&subscribe_req.contract_id)
        .is_some()
    {
        crate::wasm_runtime::delegate_subscriptions::subscribe(
            subscribe_req.contract_id,
            &delegate_key,
            crate::wasm_runtime::delegate_subscriptions::Durability::InMemoryOnly,
        );
        Ok(())
    } else {
        Err("Contract not found".to_string())
    };
    assert!(
        subscribe_result.is_ok(),
        "Subscribe should succeed for known contract"
    );

    // Feed the SubscribeContractResponse back to the delegate
    let subscribe_response =
        InboundDelegateMsg::SubscribeContractResponse(SubscribeContractResponse {
            contract_id: subscribe_req.contract_id,
            result: subscribe_result,
            context: subscribe_req.context.clone(),
        });
    let outbound = runtime.inbound_app_message(
        &delegate_key,
        &vec![].into(),
        None,
        None,
        vec![subscribe_response],
    )?;
    // Delegate should emit a ContractSubscribeResult ApplicationMessage
    assert_eq!(outbound.len(), 1);
    match &outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(msg) => {
            let resp: DelegateResponse = bincode::deserialize(&msg.payload)?;
            match resp {
                DelegateResponse::ContractSubscribeResult { success, .. } => {
                    assert!(success, "Subscribe response should indicate success");
                }
                other @ DelegateResponse::ContractState { .. }
                | other @ DelegateResponse::MultipleContractStates { .. }
                | other @ DelegateResponse::Echo { .. }
                | other @ DelegateResponse::ContractPutResult { .. }
                | other @ DelegateResponse::ContractUpdateResult { .. }
                | other @ DelegateResponse::ContractNotificationReceived { .. }
                | other @ DelegateResponse::Error { .. } => {
                    panic!("Expected ContractSubscribeResult, got {:?}", other)
                }
            }
        }
        other @ OutboundDelegateMsg::RequestUserInput(_)
        | other @ OutboundDelegateMsg::ContextUpdated(_)
        | other @ OutboundDelegateMsg::GetContractRequest(_)
        | other @ OutboundDelegateMsg::PutContractRequest(_)
        | other @ OutboundDelegateMsg::UpdateContractRequest(_)
        | other @ OutboundDelegateMsg::SubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage, got {:?}", other)
        }
    }

    // --- Step 2: Verify registry is populated ---
    {
        assert!(
            crate::wasm_runtime::delegate_subscriptions::is_subscribed(
                &contract_instance_id,
                &delegate_key
            ),
            "Delegate should be registered as subscriber"
        );
    }

    // Also verify that subscribing to an UNKNOWN contract fails validation
    let unknown_id = ContractInstanceId::new([99u8; 32]);
    let has_code = runtime
        .contract_store
        .code_hash_from_id(&unknown_id)
        .is_some();
    assert!(!has_code, "Unknown contract should not be in store");

    // --- Step 3: Deliver ContractNotification ---
    let updated_state = vec![10, 20, 30, 40, 50];
    let notification = InboundDelegateMsg::ContractNotification(ContractNotification {
        contract_id: contract_instance_id,
        new_state: WrappedState::new(updated_state.clone()),
        context: DelegateContext::default(),
    });

    let outbound = runtime.inbound_app_message(
        &delegate_key,
        &vec![].into(),
        None,
        None,
        vec![notification],
    )?;

    // --- Step 4: Verify delegate responds correctly ---
    assert_eq!(outbound.len(), 1, "Expected one outbound from notification");
    let msg = match &outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(msg) => msg,
        other @ OutboundDelegateMsg::RequestUserInput(_)
        | other @ OutboundDelegateMsg::ContextUpdated(_)
        | other @ OutboundDelegateMsg::GetContractRequest(_)
        | other @ OutboundDelegateMsg::PutContractRequest(_)
        | other @ OutboundDelegateMsg::UpdateContractRequest(_)
        | other @ OutboundDelegateMsg::SubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | other @ OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage, got {:?}", other)
        }
    };
    assert!(msg.processed);

    let response: DelegateResponse = bincode::deserialize(&msg.payload)?;
    match response {
        DelegateResponse::ContractNotificationReceived {
            contract_id: id,
            new_state: state,
        } => {
            assert_eq!(id, contract_instance_id);
            assert_eq!(state, updated_state);
        }
        other @ DelegateResponse::ContractState { .. }
        | other @ DelegateResponse::MultipleContractStates { .. }
        | other @ DelegateResponse::Echo { .. }
        | other @ DelegateResponse::ContractPutResult { .. }
        | other @ DelegateResponse::ContractUpdateResult { .. }
        | other @ DelegateResponse::ContractSubscribeResult { .. }
        | other @ DelegateResponse::Error { .. } => {
            panic!("Expected ContractNotificationReceived, got {:?}", other)
        }
    }

    // --- Step 5: Cleanup on delegate unregister ---
    crate::wasm_runtime::delegate_subscriptions::remove_delegate(
        &delegate_key,
        crate::wasm_runtime::delegate_subscriptions::Durability::InMemoryOnly,
    );

    // Verify cleanup
    assert!(
        crate::wasm_runtime::delegate_subscriptions::subscribers_of(&contract_instance_id)
            .is_empty(),
        "Subscription should be cleaned up after delegate unregister"
    );

    std::mem::drop(temp_dir);
    Ok(())
}

/// Regression test for #3275: a notification-driven delegate `ApplicationMessage`
/// is routed to the app registered with that delegate, instead of being dropped.
///
/// Drives the real production `Runtime`: an app subscribes a delegate to a
/// contract, the contract's state changes, the delegate emits an
/// `ApplicationMessage` from the `ContractNotification` callback, and this test
/// registers the app's notification channel in `delegate_app_registry` and
/// routes via `route_to_apps` — the exact helper `handle_delegate_notification`
/// invokes in production. Before the fix there was no registry and no routing
/// call; the message was logged-and-dropped, so the app channel stayed empty.
#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial]
// Test asserts on specific outbound/response variants; the `other => panic!`
// arms deliberately catch every non-matching (and future non_exhaustive) case.
#[allow(clippy::wildcard_enum_match_arm)]
async fn test_notification_application_message_routed_to_registered_app()
-> Result<(), Box<dyn std::error::Error>> {
    use crate::client_events::{ClientId, HostResult};
    use crate::contract::delegate_app_registry;
    use crate::wasm_runtime::StateStorage;
    use capabilities_messages::*;
    use freenet_stdlib::client_api::HostResponse;

    let temp_dir = get_temp_dir();
    let contracts_dir = temp_dir.path().join("contracts");
    let delegates_dir = temp_dir.path().join("delegates");
    let secrets_dir = temp_dir.path().join("secrets");

    let db = crate::contract::storages::Storage::new(temp_dir.path()).await?;
    let contract_store = ContractStore::new(contracts_dir, 10_000, db.clone())?;
    let delegate_store = DelegateStore::new(delegates_dir, 10_000, db.clone())?;
    let secret_store = SecretsStore::new(secrets_dir, Default::default(), db.clone())?;

    let mut runtime = Runtime::build(contract_store, delegate_store, secret_store, false).unwrap();
    runtime.set_state_store_db(db.clone());

    // Contract the delegate will subscribe to.
    let contract_instance_id = ContractInstanceId::new([7u8; 32]);
    let contract_code = ContractCode::from(vec![7, 7, 7]);
    let contract_key = ContractKey::from_id_and_code(contract_instance_id, *contract_code.hash());
    runtime.contract_store.ensure_key_indexed(&contract_key)?;
    db.store(contract_key, WrappedState::new(vec![1, 2, 3]))
        .await?;

    // Load the capabilities delegate.
    let delegate = {
        let bytes = super::super::tests::get_test_module(TEST_DELEGATE_CAPABILITIES)?;
        DelegateContainer::Wasm(DelegateWasmAPIVersion::V1(Delegate::from((
            &bytes.into(),
            &vec![].into(),
        ))))
    };
    runtime
        .delegate_store
        .store_delegate(delegate.clone())
        .expect("fixture delegate must store: Delegate::from derives its key");
    let key = XChaCha20Poly1305::generate_key(&mut OsRng);
    let cipher = XChaCha20Poly1305::new(&key);
    let nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);
    let _registered = runtime
        .secret_store
        .register_delegate(delegate.key().clone(), cipher, nonce);
    let delegate_key = delegate.key().clone();

    // The delegate subscribes to the contract.
    let subscribe_cmd = DelegateCommand::SubscribeContract {
        contract_id: contract_instance_id,
    };
    let outbound = runtime.inbound_app_message(
        &delegate_key,
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(
            ApplicationMessage::new(bincode::serialize(&subscribe_cmd)?),
        )],
    )?;
    let subscribe_req = match &outbound[0] {
        OutboundDelegateMsg::SubscribeContractRequest(req) => req.clone(),
        other => panic!("Expected SubscribeContractRequest, got {other:?}"),
    };
    crate::wasm_runtime::delegate_subscriptions::subscribe(
        subscribe_req.contract_id,
        &delegate_key,
        crate::wasm_runtime::delegate_subscriptions::Durability::InMemoryOnly,
    );
    // Feed the subscribe response back so the delegate finishes subscribing.
    let _ = runtime.inbound_app_message(
        &delegate_key,
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::SubscribeContractResponse(
            SubscribeContractResponse {
                contract_id: subscribe_req.contract_id,
                result: Ok(()),
                context: subscribe_req.context.clone(),
            },
        )],
    )?;

    // The app registers its notification channel with the delegate (this is what
    // client_events.rs does for an ApplicationMessages request carrying a
    // notification channel).
    let app_client = ClientId::FIRST;
    let (app_tx, mut app_rx) =
        tokio::sync::mpsc::channel::<crate::client_events::HostNotification>(8);
    assert!(
        delegate_app_registry::register_app(
            &delegate_key,
            app_client,
            delegate_app_registry::AppIdentity::Local,
            app_tx,
        ),
        "app registration must succeed"
    );

    // Contract state changes → the delegate is notified and emits an
    // ApplicationMessage (ContractNotificationReceived) meant for the app.
    let updated_state = vec![9, 8, 7, 6];
    let outbound = runtime.inbound_app_message(
        &delegate_key,
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::ContractNotification(
            ContractNotification {
                contract_id: contract_instance_id,
                new_state: WrappedState::new(updated_state.clone()),
                context: DelegateContext::default(),
            },
        )],
    )?;
    let app_msg = match &outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(msg) => msg.clone(),
        other => panic!("Expected ApplicationMessage, got {other:?}"),
    };

    // Production routing: fan the ApplicationMessage out to registered apps,
    // exactly as handle_delegate_notification does.
    let response: HostResult = Ok(HostResponse::DelegateResponse {
        key: delegate_key.clone(),
        values: vec![OutboundDelegateMsg::ApplicationMessage(app_msg)],
    });
    let delivered = delegate_app_registry::route_to_apps(&delegate_key, response);
    assert_eq!(delivered, 1, "message must reach the one registered app");

    // The registered app receives the delegate's notification-driven reply.
    let received = app_rx
        .try_recv()
        .expect("registered app must receive the ApplicationMessage");
    match received.as_result() {
        Ok(HostResponse::DelegateResponse { key, values }) => {
            assert_eq!(*key, delegate_key);
            assert_eq!(values.len(), 1);
            match &values[0] {
                OutboundDelegateMsg::ApplicationMessage(msg) => {
                    let resp: DelegateResponse = bincode::deserialize(&msg.payload)?;
                    match resp {
                        DelegateResponse::ContractNotificationReceived {
                            contract_id,
                            new_state,
                        } => {
                            assert_eq!(contract_id, contract_instance_id);
                            assert_eq!(new_state, updated_state);
                        }
                        other => panic!("Expected ContractNotificationReceived, got {other:?}"),
                    }
                }
                other => panic!("Expected ApplicationMessage, got {other:?}"),
            }
        }
        other => panic!("Expected DelegateResponse, got {other:?}"),
    }

    // Clean up: disconnecting the app removes its registration.
    delegate_app_registry::remove_client(app_client);
    assert_eq!(
        delegate_app_registry::route_to_apps(
            &delegate_key,
            Ok(HostResponse::DelegateResponse {
                key: delegate_key.clone(),
                values: vec![],
            }),
        ),
        0,
        "after disconnect no app should remain registered"
    );

    crate::wasm_runtime::delegate_subscriptions::remove_delegate(
        &delegate_key,
        crate::wasm_runtime::delegate_subscriptions::Durability::InMemoryOnly,
    );
    std::mem::drop(temp_dir);
    Ok(())
}

/// Test: removing a contract cleans up its delegate subscriptions.
#[tokio::test(flavor = "multi_thread")]
async fn test_contract_removal_cleans_subscriptions() -> Result<(), Box<dyn std::error::Error>> {
    use crate::contract::storages::Storage;

    let temp_dir = get_temp_dir();
    let contracts_dir = temp_dir.path().join("contracts");
    let delegates_dir = temp_dir.path().join("delegates");
    let secrets_dir = temp_dir.path().join("secrets");

    let db = Storage::new(temp_dir.path()).await?;
    let contract_store = ContractStore::new(contracts_dir, 10_000, db.clone())?;
    let delegate_store = DelegateStore::new(delegates_dir, 10_000, db.clone())?;
    let secret_store = SecretsStore::new(secrets_dir, Default::default(), db.clone())?;

    let mut runtime = Runtime::build(contract_store, delegate_store, secret_store, false).unwrap();
    runtime.set_state_store_db(db.clone());

    // Create and store a contract
    let contract_instance_id = ContractInstanceId::new([99u8; 32]);
    let contract_code = ContractCode::from(vec![99, 2, 3]);
    let contract_key = ContractKey::from_id_and_code(contract_instance_id, *contract_code.hash());
    // Store the WASM file so remove_contract can delete it
    let wasm_path = runtime.contract_store.get_contract_path(&contract_key)?;
    std::fs::create_dir_all(wasm_path.parent().unwrap())?;
    std::fs::write(&wasm_path, [0u8; 10])?;
    runtime.contract_store.ensure_key_indexed(&contract_key)?;

    // Simulate delegate subscriptions
    let delegate_key_a = DelegateKey::new([1u8; 32], CodeHash::new([10u8; 32]));
    let delegate_key_b = DelegateKey::new([2u8; 32], CodeHash::new([20u8; 32]));
    crate::wasm_runtime::delegate_subscriptions::subscribe(
        contract_instance_id,
        &delegate_key_a,
        crate::wasm_runtime::delegate_subscriptions::Durability::InMemoryOnly,
    );
    crate::wasm_runtime::delegate_subscriptions::subscribe(
        contract_instance_id,
        &delegate_key_b,
        crate::wasm_runtime::delegate_subscriptions::Durability::InMemoryOnly,
    );

    // Verify subscriptions exist
    assert_eq!(
        crate::wasm_runtime::delegate_subscriptions::subscribers_of(&contract_instance_id).len(),
        2
    );

    // Remove the contract — should clean up subscriptions
    runtime.contract_store.remove_contract(&contract_key)?;

    // Verify subscriptions are cleaned up
    assert!(
        crate::wasm_runtime::delegate_subscriptions::subscribers_of(&contract_instance_id)
            .is_empty(),
        "delegate subscriptions should be cleaned up when contract is removed"
    );
    // The reverse index must be cleared too, or the removed contract would keep
    // holding cap budget for both delegates with nothing to age it out.
    assert_eq!(
        crate::wasm_runtime::delegate_subscriptions::subscription_count(&delegate_key_a),
        0
    );
    assert_eq!(
        crate::wasm_runtime::delegate_subscriptions::subscription_count(&delegate_key_b),
        0
    );

    std::mem::drop(temp_dir);
    Ok(())
}

// --- Delegate-to-delegate messaging tests ---

const TEST_DELEGATE_MESSAGING: &str = "test_delegate_messaging";

mod messaging_messages {
    use super::*;

    #[derive(Debug, Serialize, Deserialize)]
    pub enum InboundAppMessage {
        SendToDelegate {
            target_key_bytes: Vec<u8>,
            target_code_hash: Vec<u8>,
            payload: Vec<u8>,
        },
        Ping {
            data: Vec<u8>,
        },
    }

    #[derive(Debug, Serialize, Deserialize)]
    pub enum OutboundAppMessage {
        MessageSent,
        DelegateMessageReceived {
            sender_key_bytes: Vec<u8>,
            payload: Vec<u8>,
            /// Mirror of the same field in the WASM-side
            /// `OutboundAppMessage`; populated when the runtime delivered
            /// this message with `MessageOrigin::Delegate(k)` (#3860).
            origin_delegate_key_bytes: Option<Vec<u8>>,
        },
        PingResponse {
            data: Vec<u8>,
        },
    }
}

async fn setup_runtime_with_params(
    name: &str,
    params: Vec<u8>,
) -> Result<(DelegateContainer, Runtime, tempfile::TempDir), Box<dyn std::error::Error>> {
    use crate::contract::storages::Storage;
    let temp_dir = get_temp_dir();
    let contracts_dir = temp_dir.path().join("contracts");
    let delegates_dir = temp_dir.path().join("delegates");
    let secrets_dir = temp_dir.path().join("secrets");

    let db = Storage::new(temp_dir.path()).await?;
    let contract_store = ContractStore::new(contracts_dir, 10_000, db.clone())?;
    let delegate_store = DelegateStore::new(delegates_dir, 10_000, db.clone())?;
    let secret_store = SecretsStore::new(secrets_dir, Default::default(), db)?;

    let mut runtime = Runtime::build(contract_store, delegate_store, secret_store, false).unwrap();

    let delegate = {
        let bytes = super::super::tests::get_test_module(name)?;
        DelegateContainer::Wasm(DelegateWasmAPIVersion::V1(Delegate::from((
            &bytes.into(),
            &params.into(),
        ))))
    };
    runtime
        .delegate_store
        .store_delegate(delegate.clone())
        .expect("fixture delegate must store: Delegate::from derives its key");

    let key = XChaCha20Poly1305::generate_key(&mut OsRng);
    let cipher = XChaCha20Poly1305::new(&key);
    let nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);
    let _registered = runtime
        .secret_store
        .register_delegate(delegate.key().clone(), cipher, nonce);

    Ok((delegate, runtime, temp_dir))
}

#[tokio::test(flavor = "multi_thread")]
async fn test_delegate_emits_send_delegate_message() -> Result<(), Box<dyn std::error::Error>> {
    use messaging_messages::*;

    let (delegate_a, mut runtime, _temp_dir) =
        setup_runtime_with_params(TEST_DELEGATE_MESSAGING, vec![1]).await?;
    let key_a = delegate_a.key().clone();

    // Create a fake target delegate key B
    let target_key_bytes = vec![42u8; 32];
    let target_code_hash = vec![99u8; 32];

    let _app_id = ContractInstanceId::new([1u8; 32]);
    let payload = bincode::serialize(&InboundAppMessage::SendToDelegate {
        target_key_bytes: target_key_bytes.clone(),
        target_code_hash: target_code_hash.clone(),
        payload: b"hello".to_vec(),
    })?;
    let app_msg = ApplicationMessage::new(payload);

    let outbound = runtime.inbound_app_message(
        &key_a,
        &vec![1u8].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(app_msg)],
    )?;

    // Should have SendDelegateMessage and ApplicationMessage(MessageSent)
    assert!(
        !outbound.is_empty(),
        "Expected at least 1 outbound message, got {}",
        outbound.len()
    );

    let send_msg = outbound
        .iter()
        .find_map(|m| match m {
            OutboundDelegateMsg::SendDelegateMessage(msg) => Some(msg),
            OutboundDelegateMsg::ApplicationMessage(_)
            | OutboundDelegateMsg::RequestUserInput(_)
            | OutboundDelegateMsg::ContextUpdated(_)
            | OutboundDelegateMsg::GetContractRequest(_)
            | OutboundDelegateMsg::PutContractRequest(_)
            | OutboundDelegateMsg::UpdateContractRequest(_)
            | OutboundDelegateMsg::SubscribeContractRequest(_)
            | OutboundDelegateMsg::UnsubscribeContractRequest(_) => None,
        })
        .expect("Expected SendDelegateMessage in outbound");

    // Verify target matches what we sent
    let mut expected_key = [0u8; 32];
    expected_key.copy_from_slice(&target_key_bytes);
    let mut expected_hash = [0u8; 32];
    expected_hash.copy_from_slice(&target_code_hash);
    assert_eq!(*send_msg.target, expected_key);
    assert_eq!(send_msg.target.code_hash(), &CodeHash::new(expected_hash));

    // Verify sender attestation: runtime overwrites sender with actual delegate key
    assert_eq!(
        send_msg.sender, key_a,
        "Sender should be attested as delegate A"
    );

    // Verify payload
    assert_eq!(send_msg.payload, b"hello");

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_delegate_receives_delegate_message() -> Result<(), Box<dyn std::error::Error>> {
    use messaging_messages::*;

    let (delegate_b, mut runtime, _temp_dir) =
        setup_runtime_with_params(TEST_DELEGATE_MESSAGING, vec![2]).await?;
    let key_b = delegate_b.key().clone();

    // Create a fake sender key A
    let sender_key = DelegateKey::new([11u8; 32], CodeHash::new([22u8; 32]));

    // Deliver a DelegateMessage to B
    let delegate_msg = DelegateMessage::new(key_b.clone(), sender_key.clone(), b"hello".to_vec());

    let outbound = runtime.inbound_app_message(
        &key_b,
        &vec![2u8].into(),
        None,
        None,
        vec![InboundDelegateMsg::DelegateMessage(delegate_msg)],
    )?;

    assert_eq!(outbound.len(), 1, "Expected 1 outbound message");

    let app_msg = match &outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(msg) => msg,
        OutboundDelegateMsg::RequestUserInput(_)
        | OutboundDelegateMsg::ContextUpdated(_)
        | OutboundDelegateMsg::GetContractRequest(_)
        | OutboundDelegateMsg::PutContractRequest(_)
        | OutboundDelegateMsg::UpdateContractRequest(_)
        | OutboundDelegateMsg::SubscribeContractRequest(_)
        | OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!("Expected ApplicationMessage, got {:?}", outbound[0])
        }
    };

    let response: OutboundAppMessage = bincode::deserialize(&app_msg.payload)?;
    match response {
        OutboundAppMessage::DelegateMessageReceived {
            sender_key_bytes,
            payload,
            origin_delegate_key_bytes,
        } => {
            assert_eq!(sender_key_bytes, sender_key.bytes());
            assert_eq!(payload, b"hello");
            assert!(
                origin_delegate_key_bytes.is_none(),
                "origin was None, so receiver should see no Delegate origin"
            );
        }
        OutboundAppMessage::MessageSent | OutboundAppMessage::PingResponse { .. } => {
            panic!("Expected DelegateMessageReceived, got {:?}", response)
        }
    }

    Ok(())
}

/// Regression test for issue #3860: when the runtime delivers an inbound
/// `DelegateMessage` with `Some(MessageOrigin::Delegate(caller_key))`, the
/// receiving delegate's `process()` MUST see exactly that origin in its
/// `origin` parameter. Previously the inter-delegate dispatch path passed
/// `None`, leaving the receiver unable to authorize on caller identity.
#[tokio::test(flavor = "multi_thread")]
async fn test_inbound_app_message_propagates_delegate_origin()
-> Result<(), Box<dyn std::error::Error>> {
    use messaging_messages::*;

    let (delegate_b, mut runtime, _temp_dir) =
        setup_runtime_with_params(TEST_DELEGATE_MESSAGING, vec![2]).await?;
    let key_b = delegate_b.key().clone();

    // Synthetic caller delegate A — its key is what we expect the
    // receiver to observe via MessageOrigin::Delegate.
    let caller_a = DelegateKey::new([0xA1u8; 32], CodeHash::new([0xA2u8; 32]));

    // Build an inbound DelegateMessage for B, with `sender` distinct from
    // `caller_a` so the test cannot pass by accident if the receiver
    // confuses `msg.sender` with the runtime-attested origin.
    let inband_sender = DelegateKey::new([0xBBu8; 32], CodeHash::new([0xCCu8; 32]));
    let delegate_msg = DelegateMessage::new(key_b.clone(), inband_sender, b"attest-me".to_vec());

    let origin = MessageOrigin::Delegate(caller_a.clone());
    let outbound = runtime.inbound_app_message(
        &key_b,
        &vec![2u8].into(),
        Some(&origin),
        None,
        vec![InboundDelegateMsg::DelegateMessage(delegate_msg)],
    )?;

    assert_eq!(outbound.len(), 1, "Expected exactly one outbound message");

    // Wildcard satisfies #[non_exhaustive] on OutboundDelegateMsg so
    // future stdlib variants don't break this test at compile time.
    #[allow(clippy::wildcard_enum_match_arm)]
    let app_msg = match &outbound[0] {
        OutboundDelegateMsg::ApplicationMessage(m) => m,
        other => panic!("Expected ApplicationMessage, got {other:?}"),
    };
    let response: OutboundAppMessage = bincode::deserialize(&app_msg.payload)?;
    // Wildcard satisfies #[non_exhaustive] on OutboundAppMessage so
    // future stdlib variants don't break this test at compile time.
    #[allow(clippy::wildcard_enum_match_arm)]
    match response {
        OutboundAppMessage::DelegateMessageReceived {
            origin_delegate_key_bytes,
            ..
        } => {
            let observed = origin_delegate_key_bytes
                .expect("Receiver should see Some(MessageOrigin::Delegate(..))");
            assert_eq!(
                observed,
                caller_a.bytes(),
                "Receiver must see the runtime-attested caller key, not msg.sender"
            );
        }
        other => panic!("Expected DelegateMessageReceived, got {other:?}"),
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_delegate_to_delegate_roundtrip() -> Result<(), Box<dyn std::error::Error>> {
    use messaging_messages::*;

    // Load same code with different params → different keys
    let (delegate_a, mut runtime_a, _temp_dir_a) =
        setup_runtime_with_params(TEST_DELEGATE_MESSAGING, vec![1]).await?;
    let key_a = delegate_a.key().clone();

    let (delegate_b, mut runtime_b, _temp_dir_b) =
        setup_runtime_with_params(TEST_DELEGATE_MESSAGING, vec![2]).await?;
    let key_b = delegate_b.key().clone();

    // Step 1: Send command to A: "send a message to B"
    let _app_id = ContractInstanceId::new([1u8; 32]);
    let payload = bincode::serialize(&InboundAppMessage::SendToDelegate {
        target_key_bytes: key_b.bytes().to_vec(),
        target_code_hash: key_b.code_hash().as_ref().to_vec(),
        payload: b"inter-delegate".to_vec(),
    })?;
    let app_msg = ApplicationMessage::new(payload);

    let outbound_a = runtime_a.inbound_app_message(
        &key_a,
        &vec![1u8].into(),
        None,
        None,
        vec![InboundDelegateMsg::ApplicationMessage(app_msg)],
    )?;

    // Step 2: Extract the SendDelegateMessage from A's output
    let send_msg = outbound_a
        .iter()
        .find_map(|m| match m {
            OutboundDelegateMsg::SendDelegateMessage(msg) => Some(msg.clone()),
            OutboundDelegateMsg::ApplicationMessage(_)
            | OutboundDelegateMsg::RequestUserInput(_)
            | OutboundDelegateMsg::ContextUpdated(_)
            | OutboundDelegateMsg::GetContractRequest(_)
            | OutboundDelegateMsg::PutContractRequest(_)
            | OutboundDelegateMsg::UpdateContractRequest(_)
            | OutboundDelegateMsg::SubscribeContractRequest(_)
            | OutboundDelegateMsg::UnsubscribeContractRequest(_) => None,
        })
        .expect("Expected SendDelegateMessage from delegate A");

    assert_eq!(send_msg.sender, key_a, "Sender should be attested as A");
    assert_eq!(send_msg.payload, b"inter-delegate");

    // Step 3: Deliver to B as InboundDelegateMsg::DelegateMessage
    let outbound_b = runtime_b.inbound_app_message(
        &key_b,
        &vec![2u8].into(),
        None,
        None,
        vec![InboundDelegateMsg::DelegateMessage(send_msg)],
    )?;

    assert_eq!(outbound_b.len(), 1);

    let app_msg_b = match &outbound_b[0] {
        OutboundDelegateMsg::ApplicationMessage(msg) => msg,
        OutboundDelegateMsg::RequestUserInput(_)
        | OutboundDelegateMsg::ContextUpdated(_)
        | OutboundDelegateMsg::GetContractRequest(_)
        | OutboundDelegateMsg::PutContractRequest(_)
        | OutboundDelegateMsg::UpdateContractRequest(_)
        | OutboundDelegateMsg::SubscribeContractRequest(_)
        | OutboundDelegateMsg::UnsubscribeContractRequest(_)
        | OutboundDelegateMsg::SendDelegateMessage(_) => {
            panic!(
                "Expected ApplicationMessage from B, got {:?}",
                outbound_b[0]
            )
        }
    };

    let response: OutboundAppMessage = bincode::deserialize(&app_msg_b.payload)?;
    match response {
        OutboundAppMessage::DelegateMessageReceived {
            sender_key_bytes,
            payload,
            origin_delegate_key_bytes,
        } => {
            assert_eq!(
                sender_key_bytes,
                key_a.bytes(),
                "B should see A as the sender"
            );
            assert_eq!(payload, b"inter-delegate");
            // Origin not asserted here: this roundtrip test calls
            // inbound_app_message with origin=None (it bypasses the
            // executor that injects MessageOrigin::Delegate). End-to-end
            // propagation of MessageOrigin::Delegate through the WASM
            // boundary is covered by
            // `test_inbound_app_message_propagates_delegate_origin`.
            let _ = origin_delegate_key_bytes;
        }
        OutboundAppMessage::MessageSent | OutboundAppMessage::PingResponse { .. } => {
            panic!("Expected DelegateMessageReceived, got {:?}", response)
        }
    }

    Ok(())
}

/// Verify that when a delegate emits multiple SendDelegateMessage outbound,
/// all of them get sender attestation (not just the first one).
/// Regression test for the PR #3282 review, where only the first was attested.
#[tokio::test(flavor = "multi_thread")]
async fn test_multiple_send_delegate_messages_all_attested()
-> Result<(), Box<dyn std::error::Error>> {
    let (delegate_a, mut runtime, _temp_dir) =
        setup_runtime_with_params(TEST_DELEGATE_MESSAGING, vec![1]).await?;
    let key_a = delegate_a.key().clone();

    // Create two different target keys
    let target_b = DelegateKey::new([42u8; 32], CodeHash::new([99u8; 32]));
    let target_c = DelegateKey::new([43u8; 32], CodeHash::new([98u8; 32]));

    // Send two messages via two separate inbound ApplicationMessages.
    let _app_id = ContractInstanceId::new([1u8; 32]);
    let payload1 = bincode::serialize(&messaging_messages::InboundAppMessage::SendToDelegate {
        target_key_bytes: target_b.bytes().to_vec(),
        target_code_hash: target_b.code_hash().as_ref().to_vec(),
        payload: b"msg1".to_vec(),
    })?;
    let payload2 = bincode::serialize(&messaging_messages::InboundAppMessage::SendToDelegate {
        target_key_bytes: target_c.bytes().to_vec(),
        target_code_hash: target_c.code_hash().as_ref().to_vec(),
        payload: b"msg2".to_vec(),
    })?;

    let outbound = runtime.inbound_app_message(
        &key_a,
        &vec![1u8].into(),
        None,
        None,
        vec![
            InboundDelegateMsg::ApplicationMessage(ApplicationMessage::new(payload1)),
            InboundDelegateMsg::ApplicationMessage(ApplicationMessage::new(payload2)),
        ],
    )?;

    // Collect all SendDelegateMessage from outbound
    let send_msgs: Vec<&DelegateMessage> = outbound
        .iter()
        .filter_map(|m| match m {
            OutboundDelegateMsg::SendDelegateMessage(msg) => Some(msg),
            OutboundDelegateMsg::ApplicationMessage(_)
            | OutboundDelegateMsg::RequestUserInput(_)
            | OutboundDelegateMsg::ContextUpdated(_)
            | OutboundDelegateMsg::GetContractRequest(_)
            | OutboundDelegateMsg::PutContractRequest(_)
            | OutboundDelegateMsg::UpdateContractRequest(_)
            | OutboundDelegateMsg::SubscribeContractRequest(_)
            | OutboundDelegateMsg::UnsubscribeContractRequest(_) => None,
        })
        .collect();

    assert_eq!(send_msgs.len(), 2, "both sends must come out");

    // ALL SendDelegateMessage must have sender attested as key_a
    for (i, msg) in send_msgs.iter().enumerate() {
        assert_eq!(
            msg.sender, key_a,
            "SendDelegateMessage[{i}] sender should be attested as delegate A, \
             but got {:?}",
            msg.sender
        );
    }

    Ok(())
}

/// Build a bare `Runtime` with empty stores and no loaded delegate.
///
/// `process_outbound` never touches the WASM engine (its
/// `_handle`/`_instance_id`/`_params` arguments are unused), so these
/// regression tests can drive it directly without compiling or instantiating
/// a delegate module.
async fn bare_runtime() -> (Runtime, tempfile::TempDir) {
    use crate::contract::storages::Storage;
    let temp_dir = get_temp_dir();
    let db = Storage::new(temp_dir.path()).await.unwrap();
    let contract_store =
        ContractStore::new(temp_dir.path().join("contracts"), 10_000, db.clone()).unwrap();
    let delegate_store =
        DelegateStore::new(temp_dir.path().join("delegates"), 10_000, db.clone()).unwrap();
    let secret_store =
        SecretsStore::new(temp_dir.path().join("secrets"), Default::default(), db).unwrap();
    let runtime = Runtime::build(contract_store, delegate_store, secret_store, false).unwrap();
    (runtime, temp_dir)
}

/// Regression test for #4668: a `SendDelegateMessage` queued behind a
/// different passed-on message (here `ApplicationMessage`) must still have its
/// `sender` re-attested to the real delegate key.
///
/// Before the fix, the `ApplicationMessage` arm forwarded the remaining
/// messages raw, so a forged `DelegateMessage.sender` reached the target
/// delegate unchanged.
#[tokio::test(flavor = "multi_thread")]
async fn test_send_behind_application_message_reattests_sender()
-> Result<(), Box<dyn std::error::Error>> {
    use std::collections::VecDeque;

    let (mut runtime, _temp_dir) = bare_runtime().await;

    let delegate_key = DelegateKey::new([7u8; 32], CodeHash::new([8u8; 32]));
    // Distinct, non-zero forged sender so the assertion is unambiguous.
    let forged = DelegateKey::new([0xEEu8; 32], CodeHash::new([0xEFu8; 32]));
    let target = DelegateKey::new([42u8; 32], CodeHash::new([99u8; 32]));

    let mut outbound: VecDeque<OutboundDelegateMsg> = VecDeque::new();
    outbound.push_back(OutboundDelegateMsg::ApplicationMessage(
        ApplicationMessage::new(vec![1, 2, 3]),
    ));
    outbound.push_back(OutboundDelegateMsg::SendDelegateMessage(
        DelegateMessage::new(target.clone(), forged.clone(), b"forged".to_vec()),
    ));

    let handle = InstanceHandle { id: 0 };
    let params: Parameters = vec![].into();
    let mut context = Vec::new();
    let mut results = Vec::new();
    runtime.process_outbound(
        &delegate_key,
        &handle,
        0,
        &params,
        None,
        &mut outbound,
        &mut context,
        &mut results,
    )?;

    let send = results
        .iter()
        .find_map(|m| match m {
            OutboundDelegateMsg::SendDelegateMessage(m) => Some(m),
            OutboundDelegateMsg::ApplicationMessage(_)
            | OutboundDelegateMsg::RequestUserInput(_)
            | OutboundDelegateMsg::ContextUpdated(_)
            | OutboundDelegateMsg::GetContractRequest(_)
            | OutboundDelegateMsg::PutContractRequest(_)
            | OutboundDelegateMsg::UpdateContractRequest(_)
            | OutboundDelegateMsg::SubscribeContractRequest(_)
            | OutboundDelegateMsg::UnsubscribeContractRequest(_) => None,
        })
        .expect("SendDelegateMessage should be passed on in results");

    assert_eq!(
        send.sender, delegate_key,
        "SendDelegateMessage behind an ApplicationMessage must be \
         re-attested to the real delegate key, not the forged {forged:?}"
    );

    Ok(())
}

/// Regression test for #4668: the same bypass behind an unprocessed
/// `GetContractRequest`.
#[tokio::test(flavor = "multi_thread")]
async fn test_send_behind_get_contract_request_reattests_sender()
-> Result<(), Box<dyn std::error::Error>> {
    use std::collections::VecDeque;

    let (mut runtime, _temp_dir) = bare_runtime().await;

    let delegate_key = DelegateKey::new([1u8; 32], CodeHash::new([2u8; 32]));
    let forged = DelegateKey::new([0xAAu8; 32], CodeHash::new([0xBBu8; 32]));
    let target = DelegateKey::new([3u8; 32], CodeHash::new([4u8; 32]));

    let mut outbound: VecDeque<OutboundDelegateMsg> = VecDeque::new();
    // An unprocessed GetContractRequest is passed on to the executor.
    outbound.push_back(OutboundDelegateMsg::GetContractRequest(
        GetContractRequest::new(ContractInstanceId::new([5u8; 32])),
    ));
    outbound.push_back(OutboundDelegateMsg::SendDelegateMessage(
        DelegateMessage::new(target, forged.clone(), b"forged".to_vec()),
    ));

    let handle = InstanceHandle { id: 0 };
    let params: Parameters = vec![].into();
    let mut context = Vec::new();
    let mut results = Vec::new();
    runtime.process_outbound(
        &delegate_key,
        &handle,
        0,
        &params,
        None,
        &mut outbound,
        &mut context,
        &mut results,
    )?;

    let send = results
        .iter()
        .find_map(|m| match m {
            OutboundDelegateMsg::SendDelegateMessage(m) => Some(m),
            OutboundDelegateMsg::ApplicationMessage(_)
            | OutboundDelegateMsg::RequestUserInput(_)
            | OutboundDelegateMsg::ContextUpdated(_)
            | OutboundDelegateMsg::GetContractRequest(_)
            | OutboundDelegateMsg::PutContractRequest(_)
            | OutboundDelegateMsg::UpdateContractRequest(_)
            | OutboundDelegateMsg::SubscribeContractRequest(_)
            | OutboundDelegateMsg::UnsubscribeContractRequest(_) => None,
        })
        .expect("SendDelegateMessage should be passed on in results");

    assert_eq!(
        send.sender, delegate_key,
        "SendDelegateMessage behind a GetContractRequest must be \
         re-attested to the real delegate key, not the forged {forged:?}"
    );

    Ok(())
}

/// Hosted-mode per-user secret namespace tests (P2 of #4381).
///
/// These drive the real secret host functions (`set_secret`/`get_secret`/
/// `has_secret`/`remove_secret`) through `inbound_app_message` with varying
/// `user_context` values, and assert that the namespace a delegate's secret
/// operations land in is determined SOLELY by the `user_context` argument —
/// the connection-boundary credential — and never by the message body, the
/// delegate key, or the origin.
mod hosted_user_secrets {
    use super::delegate2_messages::{InboundAppMessage, OutboundAppMessage};
    use super::*;
    use crate::wasm_runtime::UserSecretContext;

    /// Drive a single `delegate2` app message through `inbound_app_message`
    /// under the given `user_context` and decode the single outbound
    /// `OutboundAppMessage` reply. This is the one place the test exercises
    /// the secret scope: `user_context` is the ONLY thing that varies the
    /// namespace; `key`, `params`, `origin`, and the message body are held
    /// identical across users by the callers below.
    fn run(
        runtime: &mut Runtime,
        delegate_key: &DelegateKey,
        user_context: Option<&UserSecretContext>,
        msg: InboundAppMessage,
    ) -> OutboundAppMessage {
        let payload = bincode::serialize(&msg).expect("serialize inbound");
        let app_msg = ApplicationMessage::new(payload);
        let outbound = runtime
            .inbound_app_message(
                delegate_key,
                &vec![].into(),
                None, // origin: identical for every user — not the scope source
                user_context,
                vec![InboundDelegateMsg::ApplicationMessage(app_msg)],
            )
            .expect("inbound_app_message");
        let OutboundDelegateMsg::ApplicationMessage(m) = &outbound[0] else {
            panic!("Expected ApplicationMessage reply, got {:?}", outbound[0]);
        };
        bincode::deserialize(&m.payload).expect("decode outbound")
    }

    fn store(
        runtime: &mut Runtime,
        key: &DelegateKey,
        ctx: Option<&UserSecretContext>,
        sk: Vec<u8>,
        sv: Vec<u8>,
    ) {
        let resp = run(
            runtime,
            key,
            ctx,
            InboundAppMessage::StoreSecret { key: sk, value: sv },
        );
        assert!(
            matches!(resp, OutboundAppMessage::SecretStored),
            "store should succeed, got {resp:?}"
        );
    }

    fn get(
        runtime: &mut Runtime,
        key: &DelegateKey,
        ctx: Option<&UserSecretContext>,
        sk: Vec<u8>,
    ) -> Option<Vec<u8>> {
        let resp = run(
            runtime,
            key,
            ctx,
            InboundAppMessage::GetNonExistentSecret(sk),
        );
        let OutboundAppMessage::SecretResult(v) = resp else {
            panic!("Expected SecretResult, got {resp:?}");
        };
        v
    }

    fn has(
        runtime: &mut Runtime,
        key: &DelegateKey,
        ctx: Option<&UserSecretContext>,
        sk: Vec<u8>,
    ) -> bool {
        let resp = run(runtime, key, ctx, InboundAppMessage::HasSecret(sk));
        let OutboundAppMessage::SecretExists(b) = resp else {
            panic!("Expected SecretExists, got {resp:?}");
        };
        b
    }

    /// Two different user tokens get disjoint secret namespaces under the
    /// SAME delegate: A's secret is invisible to B, B's to A, and each can
    /// read only its own — even though the secret KEY is identical.
    #[tokio::test(flavor = "multi_thread")]
    async fn two_users_have_disjoint_secret_namespaces() -> Result<(), Box<dyn std::error::Error>> {
        let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;
        let key = delegate.key().clone();

        let ctx_a = UserSecretContext::from_token(b"token-A");
        let ctx_b = UserSecretContext::from_token(b"token-B");

        // Same secret KEY for both users; different values.
        let sk = vec![7u8, 7, 7];
        let val_a = vec![0xAA; 16];
        let val_b = vec![0xBB; 16];

        store(&mut runtime, &key, Some(&ctx_a), sk.clone(), val_a.clone());
        store(&mut runtime, &key, Some(&ctx_b), sk.clone(), val_b.clone());

        // Each user reads back ONLY its own value.
        assert_eq!(
            get(&mut runtime, &key, Some(&ctx_a), sk.clone()),
            Some(val_a)
        );
        assert_eq!(
            get(&mut runtime, &key, Some(&ctx_b), sk.clone()),
            Some(val_b)
        );

        // A cannot read B's namespace and vice-versa is implied by the
        // distinct values above; assert existence is per-namespace too.
        assert!(has(&mut runtime, &key, Some(&ctx_a), sk.clone()));
        assert!(has(&mut runtime, &key, Some(&ctx_b), sk.clone()));

        // Removing A's secret leaves B's intact (independent namespaces).
        let resp = run(
            &mut runtime,
            &key,
            Some(&ctx_a),
            InboundAppMessage::RemoveSecret(sk.clone()),
        );
        assert!(matches!(resp, OutboundAppMessage::SecretRemoved));
        assert!(
            !has(&mut runtime, &key, Some(&ctx_a), sk.clone()),
            "A's secret should be gone"
        );
        assert!(
            has(&mut runtime, &key, Some(&ctx_b), sk.clone()),
            "B's secret must survive A's removal"
        );

        std::mem::drop(temp_dir);
        Ok(())
    }

    /// A secret written with NO user context (single-user `Local`) is NOT
    /// visible under any user token, and vice-versa: the Local namespace
    /// and every User namespace are mutually disjoint. This proves that
    /// turning hosted mode on for a connection (token present) does not
    /// expose — or collide with — the node's pre-existing single-user
    /// secrets, so the flag-off behavior is preserved byte-for-byte.
    #[tokio::test(flavor = "multi_thread")]
    async fn local_and_user_namespaces_are_disjoint() -> Result<(), Box<dyn std::error::Error>> {
        let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;
        let key = delegate.key().clone();
        let ctx_a = UserSecretContext::from_token(b"token-A");

        let sk = vec![9u8, 9, 9];
        let local_val = vec![0x11; 8];
        let user_val = vec![0x22; 8];

        // Write under Local (no token).
        store(&mut runtime, &key, None, sk.clone(), local_val.clone());
        // Same key under user A.
        store(
            &mut runtime,
            &key,
            Some(&ctx_a),
            sk.clone(),
            user_val.clone(),
        );

        // Each side sees only its own.
        assert_eq!(get(&mut runtime, &key, None, sk.clone()), Some(local_val));
        assert_eq!(
            get(&mut runtime, &key, Some(&ctx_a), sk.clone()),
            Some(user_val)
        );

        // A key written only under Local is invisible to a user, and a
        // key written only under a user is invisible to Local.
        let local_only = vec![1u8];
        store(&mut runtime, &key, None, local_only.clone(), vec![1]);
        assert!(
            !has(&mut runtime, &key, Some(&ctx_a), local_only.clone()),
            "Local-only secret must be invisible to a user"
        );

        let user_only = vec![2u8];
        store(&mut runtime, &key, Some(&ctx_a), user_only.clone(), vec![2]);
        assert!(
            !has(&mut runtime, &key, None, user_only),
            "User-only secret must be invisible to Local"
        );

        std::mem::drop(temp_dir);
        Ok(())
    }

    /// INVARIANT: the secret namespace is a pure function of `user_context`.
    /// Holding the delegate key, params, origin, and message body byte-for-byte
    /// identical, swapping ONLY the `user_context` swaps the namespace —
    /// nothing in the message body can reach across to another user's
    /// secrets. This is the core unforgeability property: a delegate (or a
    /// client crafting the message body) cannot select WHICH user's
    /// namespace it operates on, because that choice is carried entirely by
    /// the out-of-band `user_context` argument.
    #[tokio::test(flavor = "multi_thread")]
    async fn namespace_is_determined_solely_by_user_context()
    -> Result<(), Box<dyn std::error::Error>> {
        let (delegate, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;
        let key = delegate.key().clone();

        let ctx_a = UserSecretContext::from_token(b"alice");
        let ctx_b = UserSecretContext::from_token(b"bob");

        // IDENTICAL message body for the write — only the context differs.
        let sk = vec![5u8, 5];
        store(&mut runtime, &key, Some(&ctx_a), sk.clone(), vec![0xA1]);

        // Reading the SAME key, with the SAME body, under a DIFFERENT
        // context yields nothing: the body did not carry the namespace.
        assert_eq!(
            get(&mut runtime, &key, Some(&ctx_b), sk.clone()),
            None,
            "A different user_context must NOT see user A's secret, even with an identical request body"
        );
        // And re-reading under A's context still finds it.
        assert_eq!(
            get(&mut runtime, &key, Some(&ctx_a), sk.clone()),
            Some(vec![0xA1])
        );

        // Re-deriving the context from the same token reproduces the same
        // namespace (the derivation is deterministic in the token alone).
        let ctx_a_again = UserSecretContext::from_token(b"alice");
        assert_eq!(
            get(&mut runtime, &key, Some(&ctx_a_again), sk),
            Some(vec![0xA1])
        );

        std::mem::drop(temp_dir);
        Ok(())
    }

    /// The same token always maps to the same `UserId`, and two different
    /// tokens map to different `UserId`s — pinned here so the connection
    /// boundary's identity derivation can't silently change and re-key every
    /// hosted user's secrets. (The dek_secret is never asserted on directly;
    /// it is exercised end-to-end by the namespace tests above.)
    #[test]
    fn user_id_is_a_stable_function_of_the_token() {
        let a1 = UserSecretContext::from_token(b"token-A");
        let a2 = UserSecretContext::from_token(b"token-A");
        let b = UserSecretContext::from_token(b"token-B");
        assert_eq!(a1.user_id(), a2.user_id(), "same token => same UserId");
        assert_ne!(
            a1.user_id(),
            b.user_id(),
            "different tokens => different UserId"
        );
    }

    /// The `Debug` impl must never leak the `dek_secret`. A struct that
    /// transitively holds a `UserSecretContext` (e.g. the delegate-request
    /// contract-handler event) is logged with `{:?}`, so a non-redacting
    /// Debug would write key material to the logs.
    #[test]
    fn debug_redacts_the_dek_secret() {
        let ctx = UserSecretContext::from_token(b"super-secret-token");
        let rendered = format!("{ctx:?}");
        assert!(
            rendered.contains("redacted"),
            "dek_secret must be redacted in Debug, got: {rendered}"
        );
        // The non-secret user_id is fine to show.
        assert!(
            rendered.contains(&ctx.user_id().encode()),
            "user_id should appear in Debug"
        );
    }

    /// A delegate-to-delegate hop runs its target under the user whose request
    /// led to the hop. When delegate A (running under user X's connection)
    /// sends a `SendDelegateMessage` to delegate B, the executor delivers it to
    /// B with `user_context = Some(X)` and `origin = Some(MessageOrigin::Delegate(A))`
    /// (see `contract.rs::handle_delegate_with_contract_requests`, the
    /// `execute_delegate_hop` call). So B's secret op lands in X's namespace
    /// for B, and the node-local namespace is untouched. On a hosted node every
    /// delegate run belongs to a user, and a hop is no exception.
    ///
    /// This test drives B exactly the way the executor drives it for that hop:
    /// `origin = Delegate(A)`, `user_context = Some(X)`.
    #[tokio::test(flavor = "multi_thread")]
    async fn inter_delegate_hop_runs_under_the_originating_users_namespace()
    -> Result<(), Box<dyn std::error::Error>> {
        // Register two distinct delegates (A the sender, B the target). Only B
        // performs the secret op; A's key is used solely to attest the
        // inter-delegate origin the executor would inject.
        let (delegate_b, mut runtime, temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;
        let key_b = delegate_b.key().clone();
        // Synthetic sender delegate A (key only; its WASM is irrelevant here:
        // we are testing what B's secrets bind to, given the hop's arguments).
        let key_a = DelegateKey::new([0xA1u8; 32], CodeHash::new([0xA2u8; 32]));

        let ctx_x = UserSecretContext::from_token(b"user-X");
        let sk = vec![0xEE, 0xEE];
        // A secret B holds in the node-local namespace, which the hop must not
        // touch.
        let local_value = vec![0x4C; 8]; // 'L'
        store(&mut runtime, &key_b, None, sk.clone(), local_value.clone());

        // Deliver to B the way the executor delivers an inter-delegate hop that
        // originated from A, itself invoked under user X:
        //   origin = Some(MessageOrigin::Delegate(A)),  user_context = Some(X).
        let hop_value = vec![0x42; 8]; // 'B', the inter-delegate write
        let origin = MessageOrigin::Delegate(key_a.clone());
        let payload = bincode::serialize(&InboundAppMessage::StoreSecret {
            key: sk.clone(),
            value: hop_value.clone(),
        })
        .expect("serialize");
        let app_msg = ApplicationMessage::new(payload);
        let outbound = runtime
            .inbound_app_message(
                &key_b,
                &vec![].into(),
                Some(&origin), // attested inter-delegate origin (A)
                Some(&ctx_x),  // the hop runs under the originating user X
                vec![InboundDelegateMsg::ApplicationMessage(app_msg)],
            )
            .expect("inbound_app_message");
        let OutboundDelegateMsg::ApplicationMessage(m) = &outbound[0] else {
            panic!("Expected ApplicationMessage reply, got {:?}", outbound[0]);
        };
        let resp: OutboundAppMessage = bincode::deserialize(&m.payload).expect("decode");
        assert!(
            matches!(resp, OutboundAppMessage::SecretStored),
            "inter-delegate-hop store should succeed, got {resp:?}"
        );

        // The hop's write landed in X's namespace for B...
        assert_eq!(
            get(&mut runtime, &key_b, Some(&ctx_x), sk.clone()),
            Some(hop_value),
            "the hop's secret must be in the originating user's namespace"
        );
        // ...and the node-local namespace still holds its own value.
        assert_eq!(
            get(&mut runtime, &key_b, None, sk),
            Some(local_value),
            "the node-local secret must be unchanged by the hop"
        );

        std::mem::drop(temp_dir);
        Ok(())
    }
}

/// REGRESSION (#5480): re-entering an instance id whose `DelegateCallEnv` is
/// still live must FAIL CLOSED, in release builds too.
///
/// This is the release-visible half of the change that promoted a
/// `debug_assert!` to a hard `Err`. The assert compiled out in release, so
/// before #5480 the only thing preventing re-entry was the batch loop in
/// `interface.rs` aborting on the first error — control flow, not a guarantee.
///
/// It became memory safety when the guest moved off the calling thread. One
/// `RunningInstance` id is shared by every message in a batch, and on the
/// wall-clock-timeout path the previous message's guest is still running on an
/// abandoned `spawn_blocking` thread (`abort()` cannot stop one). Inserting a
/// new env under that id would make the abandoned guest's
/// `DELEGATE_ENV.get(&id)` resolve to the NEW env and dereference its raw store
/// pointers while this thread holds `&mut` to the very same stores — aliasing
/// UB across two threads, with no `unsafe` at the edit site that caused it.
///
/// Unreachable today. That is exactly why it needs a test: an edit making the
/// batch loop error-tolerant ("collect errors and continue", "retry the
/// message") would reintroduce it silently, and nothing else would object.
#[tokio::test]
async fn reentering_a_live_instance_id_fails_closed() -> Result<(), Box<dyn std::error::Error>> {
    use super::super::engine::InstanceHandle;
    use super::super::native_api::{DELEGATE_ENV, DelegateCallEnv, DelegateEnvSlot};

    let (delegate, mut runtime, _temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;

    // Far above anything `next_instance_id` will hand out: it is a monotonic
    // counter starting at 0, incremented once per instance.
    const LIVE_ID: i64 = i64::MAX - 5480;

    let payload = bincode::serialize(&delegate2_messages::InboundAppMessage::ReadContext)?;
    let msg = InboundDelegateMsg::ApplicationMessage(ApplicationMessage::new(payload));
    let handle = InstanceHandle { id: LIVE_ID };
    let params: Parameters = vec![].into();

    // CONTROL: with LIVE_ID unoccupied the guard must not fire. This call fails
    // for an unrelated reason (no engine instance under that handle), which is
    // the point — it proves the assertion below distinguishes the re-entry
    // guard from "this call failed somehow", rather than passing on any error.
    let control = runtime.exec_inbound_with_env(
        delegate.key(),
        &params,
        None,
        None,
        &msg,
        Vec::new(),
        &handle,
        LIVE_ID,
    );
    let control_msg = format!("{:?}", control.err());
    assert!(
        !control_msg.contains("already active"),
        "control call must not trip the re-entry guard, got: {control_msg}"
    );

    // Occupy LIVE_ID exactly as an abandoned guest's env would.
    // SAFETY: the env is removed below before `runtime` (which owns the stores
    // these pointers address) is dropped, and no guest ever runs against it.
    let env = unsafe {
        DelegateCallEnv::new(
            Vec::new(),
            &mut runtime.secret_store,
            &runtime.contract_store,
            runtime.state_store_db.clone(),
            delegate.key().clone(),
            &mut runtime.delegate_store,
            0,
            Vec::new(),
            None,
            runtime.created_delegates_count.clone(),
            runtime.inherited_origins.clone(),
        )
    };
    DELEGATE_ENV.insert(LIVE_ID, DelegateEnvSlot::new(env));

    let result = runtime.exec_inbound_with_env(
        delegate.key(),
        &params,
        None,
        None,
        &msg,
        Vec::new(),
        &handle,
        LIVE_ID,
    );

    // Remove before asserting: a panicking assert would otherwise leave a stale
    // env in the process-global map for every later test in this binary.
    DELEGATE_ENV.remove(&LIVE_ID);

    let err = result.expect_err(
        "re-entering an instance id with a live env must fail closed, not proceed (#5480)",
    );
    let rendered = format!("{err:?}");
    assert!(
        rendered.contains("already active"),
        "expected the re-entry guard's error, got: {rendered}"
    );

    Ok(())
}

/// REGRESSION (#5480 review, F1): re-entry must be refused while a guest is
/// still running, EVEN THOUGH its `DELEGATE_ENV` entry has already been removed.
///
/// This is the case the first version of the guard could not see.
/// `DelegateEnvGuard::drop` removes the env on every exit path of
/// `exec_inbound_with_env`, including the wall-clock-timeout `Err` — and on that
/// path the guest is still running on an abandoned `spawn_blocking` thread,
/// since `abort()` cannot stop a closure that has started. So by the time the
/// batch loop sees the error, `DELEGATE_ENV.contains_key(id)` is already false
/// while the dangerous condition — a live guest holding raw pointers to this
/// runtime's stores — is still true.
///
/// A check on `DELEGATE_ENV` alone therefore reads false in exactly the
/// scenario the guard exists for. `LIVE_DELEGATE_GUESTS` tracks the guest's own
/// lifetime instead, which is the fact that matters.
///
/// Simulated by registering the id directly: reproducing it through a real
/// abandoned guest would need an error-tolerant batch loop, which is precisely
/// the future edit this guard is here to catch and which does not exist yet.
#[tokio::test]
async fn reentering_an_id_with_a_live_guest_fails_closed_even_with_no_env()
-> Result<(), Box<dyn std::error::Error>> {
    use super::super::engine::InstanceHandle;
    use super::super::native_api::{DELEGATE_ENV, LIVE_DELEGATE_GUESTS};

    let (delegate, mut runtime, _temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;

    const LIVE_ID: i64 = i64::MAX - 54801;

    let payload = bincode::serialize(&delegate2_messages::InboundAppMessage::ReadContext)?;
    let msg = InboundDelegateMsg::ApplicationMessage(ApplicationMessage::new(payload));
    let handle = InstanceHandle { id: LIVE_ID };
    let params: Parameters = vec![].into();

    // The env is absent, exactly as `DelegateEnvGuard::drop` leaves it after a
    // wall-clock timeout. Only the guest registration remains.
    assert!(
        !DELEGATE_ENV.contains_key(&LIVE_ID),
        "precondition: no env under LIVE_ID, so a DELEGATE_ENV-only check would pass"
    );
    LIVE_DELEGATE_GUESTS.insert(LIVE_ID);

    let result = runtime.exec_inbound_with_env(
        delegate.key(),
        &params,
        None,
        None,
        &msg,
        Vec::new(),
        &handle,
        LIVE_ID,
    );

    // Clear before asserting so a failure cannot strand a live-guest marker in
    // the process-global set for every later test in this binary.
    LIVE_DELEGATE_GUESTS.remove(&LIVE_ID);

    let err = result.expect_err(
        "re-entry must be refused while a guest is still live, even with the env already \
         removed (#5480 review F1)",
    );
    let rendered = format!("{err:?}");
    assert!(
        rendered.contains("already active"),
        "expected the re-entry guard's error, got: {rendered}"
    );

    Ok(())
}

/// REGRESSION (#5480 review): `exec_inbound_with_env` must have finished its
/// cleanup by the time it RETURNS — on the error path as much as the success
/// path — not merely "eventually".
///
/// This pins the fact that makes the #5554 interaction safe, and which nothing
/// else states. #5554 parks delegates off the serial `contract_handling` loop,
/// so a delegate's round trip can now span two loop iterations. When #5554
/// merged, the serial loop was the only thing guaranteeing one `process()` per
/// delegate; since the delegate lane (`contract::delegate_lane`) that is held
/// by the delegate executor's lock (`PooledDelegateRunner`) and `DelegateGate`
/// between the lane and the loop. What keeps it sound here is ordering:
/// `_guard` is a local of `exec_inbound_with_env`, so `DELEGATE_ENV` is cleared
/// strictly before the `Err` reaches `inbound_app_message`, before
/// `DelegateRunOutcome::Failed`, and therefore before a park can release a
/// queued run for the same delegate, and before the delegate executor's lock
/// passes to the next caller (lane or loop).
///
/// That is the placement of one local variable, load-bearing across two merged
/// changes, and until this test nothing checked it. A `std::mem::forget(_guard)`
/// — or hoisting the guard into the caller to "clean up once per batch" — would
/// leave the entry live past the return with no other alarm.
#[tokio::test]
async fn env_cleanup_completes_before_the_call_returns() -> Result<(), Box<dyn std::error::Error>> {
    use super::super::engine::InstanceHandle;
    use super::super::native_api::{DELEGATE_ENV, LIVE_DELEGATE_GUESTS};

    let (delegate, mut runtime, _temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;

    const ID: i64 = i64::MAX - 54802;

    let payload = bincode::serialize(&delegate2_messages::InboundAppMessage::ReadContext)?;
    let msg = InboundDelegateMsg::ApplicationMessage(ApplicationMessage::new(payload));
    let handle = InstanceHandle { id: ID };
    let params: Parameters = vec![].into();

    // Fails inside `exec_inbound` (no engine instance under this handle), which
    // is the path that matters: the guard must still have run.
    let result = runtime.exec_inbound_with_env(
        delegate.key(),
        &params,
        None,
        None,
        &msg,
        Vec::new(),
        &handle,
        ID,
    );
    assert!(
        result.is_err(),
        "fixture precondition: this call is expected to fail, so the assertions \
         below are about the ERROR path"
    );

    assert!(
        !DELEGATE_ENV.contains_key(&ID),
        "`exec_inbound_with_env` returned with its DELEGATE_ENV entry still \
         present. `_guard` must drop inside this function, before the error \
         reaches `inbound_app_message` and before #5554's park can release a \
         queued run for the same delegate"
    );
    assert!(
        !LIVE_DELEGATE_GUESTS.contains(&ID),
        "no guest ever started for this call, so nothing may be left registered \
         as live — a stale entry here would refuse every later call on this id"
    );

    Ok(())
}

/// A delegate that emits `UnsubscribeContractRequest` must FAIL the run, not
/// have the request silently dropped.
///
/// freenet-stdlib 0.10.0 added the variant (freenet/freenet-stdlib#98); core
/// has no unsubscribe path behind it yet (#5600). The choice of an explicit
/// error over a quiet drop is the load-bearing decision here, and the two are
/// indistinguishable from the delegate's side unless something pins it:
///
/// - a DROP returns `Ok` with the request absent from `results`, so the
///   delegate waits forever for an `UnsubscribeContractResponse` nobody will
///   send, and every observer reads the unsubscribe as having succeeded while
///   the subscription is still live;
/// - the ERROR reaches the client as a delegate execution failure naming
///   #5600.
///
/// Asserting `results` stayed empty as well as `Err` is what makes this a real
/// pin: a regression that forwarded the request onward as if it were handled
/// would produce a non-empty `results`, and one that dropped it would produce
/// `Ok`. Both `processed` states are covered, because core cannot honour either
/// — it never sets `processed` on this variant, since it errors first.
#[tokio::test(flavor = "multi_thread")]
async fn unsubscribe_contract_request_fails_the_run_rather_than_being_dropped()
-> Result<(), Box<dyn std::error::Error>> {
    use std::collections::VecDeque;

    for processed in [false, true] {
        let (mut runtime, _temp_dir) = bare_runtime().await;

        let delegate_key = DelegateKey::new([11u8; 32], CodeHash::new([12u8; 32]));
        let contract_id = ContractInstanceId::new([13u8; 32]);

        let mut req = UnsubscribeContractRequest::new(contract_id);
        req.processed = processed;

        let mut outbound: VecDeque<OutboundDelegateMsg> = VecDeque::new();
        outbound.push_back(OutboundDelegateMsg::UnsubscribeContractRequest(req));

        let handle = InstanceHandle { id: 0 };
        let params: Parameters = vec![].into();
        let mut context = Vec::new();
        let mut results = Vec::new();
        let outcome = runtime.process_outbound(
            &delegate_key,
            &handle,
            0,
            &params,
            None,
            &mut outbound,
            &mut context,
            &mut results,
        );

        let Err(err) = outcome else {
            panic!(
                "an unsubscribe core cannot serve must FAIL the run; returning Ok \
                 strands the delegate on a response that will never arrive \
                 (processed={processed})"
            );
        };
        let rendered = err.to_string();
        assert!(
            rendered.contains("UnsubscribeContractRequest") && rendered.contains("5600"),
            "the failure must name the request and its tracking issue so an operator \
             can tell it from a delegate bug, got: {rendered}"
        );
        assert!(
            results.is_empty(),
            "a request core cannot serve must not be forwarded onward as though it \
             had been handled, got {} result(s)",
            results.len()
        );
    }

    Ok(())
}

/// Declares `manifest(lifecycle = [Installed, NodeStarted], capabilities =
/// [Background])` and answers each lifecycle event with
/// `"<event>:<parameters>"`.
const TEST_DELEGATE_LIFECYCLE: &str = "test_delegate_lifecycle";

#[allow(clippy::wildcard_enum_match_arm)]
fn app_payloads(outbound: &[OutboundDelegateMsg]) -> Vec<Vec<u8>> {
    outbound
        .iter()
        .filter_map(|m| match m {
            OutboundDelegateMsg::ApplicationMessage(msg) => Some(msg.payload.clone()),
            _ => None,
        })
        .collect()
}

/// The manifest survives a real build of a real delegate and is what the node
/// reads at registration, and a delegate built against stdlib 0.12 decodes
/// `InboundDelegateMsg::Lifecycle` (tag 10).
#[tokio::test]
async fn a_manifest_delegate_decodes_lifecycle_events() -> Result<(), Box<dyn std::error::Error>> {
    let (delegate, mut runtime, _temp_dir) = setup_runtime(TEST_DELEGATE_LIFECYCLE).await?;

    let manifest = DelegateManifest::from_wasm(delegate.code().data())?
        .expect("the #[delegate(manifest(..))] section must be in the built module");
    assert!(manifest.wants_lifecycle(LifecycleKind::Installed));
    assert!(manifest.wants_lifecycle(LifecycleKind::NodeStarted));
    assert!(manifest.wants_capability(Capability::Background));

    for (event, expected) in [
        (LifecycleEvent::Installed, b"installed:".to_vec()),
        (
            LifecycleEvent::NodeStarted {
                down_since_ms: Some(1_700_000_000_000),
            },
            b"node_started:".to_vec(),
        ),
    ] {
        let outbound = runtime.inbound_app_message(
            delegate.key(),
            &vec![].into(),
            None,
            None,
            vec![InboundDelegateMsg::Lifecycle(event)],
        )?;
        assert_eq!(app_payloads(&outbound), vec![expected]);
    }
    Ok(())
}

/// Why delivery is gated on the manifest: a delegate built against an older
/// stdlib (this fixture pins 0.3.x) cannot decode tag 10 at all, and has no
/// manifest the node could mistake for an opt-in.
#[tokio::test]
async fn a_delegate_without_a_manifest_cannot_decode_lifecycle()
-> Result<(), Box<dyn std::error::Error>> {
    let (delegate, mut runtime, _temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;
    assert_eq!(DelegateManifest::from_wasm(delegate.code().data())?, None);
    let result = runtime.inbound_app_message(
        delegate.key(),
        &vec![].into(),
        None,
        None,
        vec![InboundDelegateMsg::Lifecycle(LifecycleEvent::Installed)],
    );
    assert!(
        result.is_err(),
        "an old delegate must fail to decode a Lifecycle message, got {result:?}"
    );
    Ok(())
}

/// A run whose params do not derive the delegate key is refused by the
/// runtime with `DelegateParamsMismatch`, before any module is compiled, and
/// also when the request carries no inbound messages. Matching params run.
///
/// FALSIFY by making `Runtime::check_delegate_params` return `Ok(())`: the
/// mismatched runs execute and the first assertion fails.
#[tokio::test(flavor = "multi_thread")]
async fn runtime_refuses_params_that_do_not_derive_the_key()
-> Result<(), Box<dyn std::error::Error>> {
    use super::super::RuntimeInnerError;
    use crate::contract::storages::Storage;

    // Built here rather than with `setup_runtime_with_params` so the run gets
    // the widened `delegate_fixture_config` budget (see its doc).
    let _temp_dir = get_temp_dir();
    let db = Storage::new(_temp_dir.path()).await?;
    let contract_store = ContractStore::new(_temp_dir.path().join("c"), 10_000, db.clone())?;
    let delegate_store = DelegateStore::new(_temp_dir.path().join("d"), 10_000, db.clone())?;
    let secret_store = SecretsStore::new(_temp_dir.path().join("s"), Default::default(), db)?;
    let mut runtime = Runtime::build_with_config(
        contract_store,
        delegate_store,
        secret_store,
        false,
        delegate_fixture_config(),
    )?;
    let delegate = DelegateContainer::Wasm(DelegateWasmAPIVersion::V1(Delegate::from((
        &super::super::tests::get_test_module(TEST_DELEGATE_2)?.into(),
        &b"key-params".to_vec().into(),
    ))));
    runtime.delegate_store.store_delegate(delegate.clone())?;
    let cipher_key = XChaCha20Poly1305::generate_key(&mut OsRng);
    runtime.secret_store.register_delegate(
        delegate.key().clone(),
        XChaCha20Poly1305::new(&cipher_key),
        XChaCha20Poly1305::generate_nonce(&mut OsRng),
    )?;
    let key = delegate.key().clone();
    let msg = || {
        let payload =
            bincode::serialize(&delegate2_messages::InboundAppMessage::IncrementCounter).unwrap();
        vec![InboundDelegateMsg::ApplicationMessage(
            ApplicationMessage::new(payload),
        )]
    };

    assert_eq!(
        runtime.delegate_modules.lock().unwrap().len(),
        0,
        "nothing is compiled before the first run"
    );
    for (params, inbound) in [
        (b"other".to_vec(), msg()),
        (Vec::new(), msg()),
        (b"other".to_vec(), vec![]),
    ] {
        let err = runtime
            .inbound_app_message(&key, &params.clone().into(), None, None, inbound)
            .expect_err("params that do not derive the key must be refused");
        assert!(
            matches!(err.deref(), RuntimeInnerError::DelegateParamsMismatch(k) if *k == key),
            "expected DelegateParamsMismatch for params {params:?}, got {err}"
        );
    }
    assert_eq!(
        runtime.delegate_modules.lock().unwrap().len(),
        0,
        "a refused run must not compile the delegate"
    );

    runtime.inbound_app_message(&key, &b"key-params".to_vec().into(), None, None, msg())?;
    assert_eq!(
        runtime.delegate_modules.lock().unwrap().len(),
        1,
        "a matching run compiles the delegate, so the count above can move"
    );
    runtime.inbound_app_message(&key, &b"key-params".to_vec().into(), None, None, vec![])?;

    // An unregistered key keeps its answers: missing with a message, empty
    // without one.
    let unknown = DelegateKey::new([0x5e; 32], CodeHash::new([0x5f; 32]));
    let err = runtime
        .inbound_app_message(&unknown, &Vec::new().into(), None, None, msg())
        .expect_err("an unregistered delegate is missing");
    assert!(matches!(
        err.deref(),
        RuntimeInnerError::DelegateNotFound(_)
    ));
    assert!(
        runtime
            .inbound_app_message(&unknown, &Vec::new().into(), None, None, vec![])?
            .is_empty()
    );
    Ok(())
}

/// Drive `Runtime::process_outbound` directly across all six context-mutating
/// outbound arms (`ContextUpdated` plus the five `processed == true` request
/// and inter-delegate arms) to pin that every call site enforces
/// `< DelegateContext::MAX_SIZE`.
#[tokio::test(flavor = "multi_thread")]
async fn test_process_outbound_bounds_context_across_all_six_mutating_arms()
-> Result<(), Box<dyn std::error::Error>> {
    use freenet_stdlib::prelude::{
        ContractCode, ContractContainer, ContractInstanceId, ContractWasmAPIVersion,
        GetContractRequest, PutContractRequest, RelatedContracts, SubscribeContractRequest,
        UpdateContractRequest, UpdateData, WrappedContract, WrappedState,
    };
    use std::collections::VecDeque;

    let (mut runtime, _temp_dir) = bare_runtime().await;
    let delegate_key = DelegateKey::new([3u8; 32], CodeHash::new([4u8; 32]));
    let target = DelegateKey::new([5u8; 32], CodeHash::new([6u8; 32]));
    let contract_id = ContractInstanceId::new([7u8; 32]);
    let contract = ContractContainer::from(ContractWasmAPIVersion::V1(WrappedContract::new(
        std::sync::Arc::new(ContractCode::from(b"wasm".to_vec())),
        Parameters::from(Vec::new()),
    )));
    let handle = InstanceHandle { id: 0 };
    let params: Parameters = Vec::new().into();

    let forge_ctx = |len: usize| -> DelegateContext {
        let raw = bincode::serialize(&vec![0x77u8; len]).expect("serialize raw vec");
        bincode::deserialize(&raw).expect("deserialize forged DelegateContext")
    };

    let build_six = |len: usize| -> Vec<(&'static str, OutboundDelegateMsg)> {
        let ctx = || forge_ctx(len);
        let mut dm = DelegateMessage::new(target.clone(), delegate_key.clone(), b"m".to_vec());
        dm.processed = true;
        dm.context = ctx();
        vec![
            ("ContextUpdated", OutboundDelegateMsg::ContextUpdated(ctx())),
            (
                "GetContractRequest(processed)",
                OutboundDelegateMsg::GetContractRequest(GetContractRequest {
                    contract_id,
                    context: ctx(),
                    processed: true,
                }),
            ),
            (
                "PutContractRequest(processed)",
                OutboundDelegateMsg::PutContractRequest(PutContractRequest {
                    contract: contract.clone(),
                    state: WrappedState::new(b"s".to_vec()),
                    related_contracts: RelatedContracts::default(),
                    context: ctx(),
                    processed: true,
                }),
            ),
            (
                "UpdateContractRequest(processed)",
                OutboundDelegateMsg::UpdateContractRequest(UpdateContractRequest {
                    contract_id,
                    update: UpdateData::State(freenet_stdlib::prelude::State::from(b"u".to_vec())),
                    context: ctx(),
                    processed: true,
                }),
            ),
            (
                "SubscribeContractRequest(processed)",
                OutboundDelegateMsg::SubscribeContractRequest(SubscribeContractRequest {
                    contract_id,
                    context: ctx(),
                    processed: true,
                }),
            ),
            (
                "SendDelegateMessage(processed)",
                OutboundDelegateMsg::SendDelegateMessage(dm),
            ),
        ]
    };

    for (name, msg) in build_six(DelegateContext::MAX_SIZE - 1) {
        let mut outbound = VecDeque::from(vec![msg]);
        let mut context = b"prior".to_vec();
        let mut results = Vec::new();
        runtime.process_outbound(
            &delegate_key,
            &handle,
            0,
            &params,
            None,
            &mut outbound,
            &mut context,
            &mut results,
        )?;
        assert_eq!(
            context.len(),
            DelegateContext::MAX_SIZE - 1,
            "{name} at MAX_SIZE - 1 must update context"
        );
    }

    for (name, msg) in build_six(DelegateContext::MAX_SIZE) {
        let mut outbound = VecDeque::from(vec![msg]);
        let mut context = b"prior".to_vec();
        let mut results = Vec::new();
        runtime.process_outbound(
            &delegate_key,
            &handle,
            0,
            &params,
            None,
            &mut outbound,
            &mut context,
            &mut results,
        )?;
        assert!(
            context.is_empty(),
            "{name} at MAX_SIZE must clear context instead of storing oversize bytes"
        );
    }

    Ok(())
}

/// Run `queue` through `process_outbound` with the prior context `b"prior"`,
/// returning the outcome, the context left behind and the messages passed on.
fn run_process_outbound(
    runtime: &mut Runtime,
    delegate_key: &DelegateKey,
    queue: Vec<OutboundDelegateMsg>,
) -> (RuntimeResult<()>, Vec<u8>, Vec<OutboundDelegateMsg>) {
    let mut outbound = std::collections::VecDeque::from(queue);
    let mut context = b"prior".to_vec();
    let mut results = Vec::new();
    let outcome = runtime.process_outbound(
        delegate_key,
        &InstanceHandle { id: 0 },
        0,
        &Vec::new().into(),
        None,
        &mut outbound,
        &mut context,
        &mut results,
    );
    (outcome, context, results)
}

/// The four contract requests and an inter-delegate send, each carrying
/// `context` and the given `processed` flag. The send's `sender` is forged.
fn requests_with(processed: bool, context: &[u8]) -> Vec<OutboundDelegateMsg> {
    let contract_id = ContractInstanceId::new([7u8; 32]);
    let context = || DelegateContext::new(context.to_vec());
    let mut send = DelegateMessage::new(
        DelegateKey::new([5u8; 32], CodeHash::new([6u8; 32])),
        DelegateKey::new([0xEEu8; 32], CodeHash::new([0xEFu8; 32])),
        b"m".to_vec(),
    );
    send.processed = processed;
    send.context = context();
    vec![
        OutboundDelegateMsg::GetContractRequest(GetContractRequest {
            contract_id,
            context: context(),
            processed,
        }),
        OutboundDelegateMsg::PutContractRequest(PutContractRequest {
            contract: ContractContainer::from(ContractWasmAPIVersion::V1(WrappedContract::new(
                Arc::new(ContractCode::from(b"wasm".to_vec())),
                Parameters::from(Vec::new()),
            ))),
            state: WrappedState::new(b"s".to_vec()),
            related_contracts: RelatedContracts::default(),
            context: context(),
            processed,
        }),
        OutboundDelegateMsg::UpdateContractRequest(UpdateContractRequest {
            contract_id,
            update: UpdateData::State(State::from(b"u".to_vec())),
            context: context(),
            processed,
        }),
        OutboundDelegateMsg::SubscribeContractRequest(SubscribeContractRequest {
            contract_id,
            context: context(),
            processed,
        }),
        OutboundDelegateMsg::SendDelegateMessage(send),
    ]
}

/// Every message kind `process_outbound` passes on to its caller.
fn passed_on_messages() -> Vec<OutboundDelegateMsg> {
    let mut messages = vec![
        OutboundDelegateMsg::ApplicationMessage(ApplicationMessage::new(b"reply".to_vec())),
        OutboundDelegateMsg::RequestUserInput(UserInputRequest {
            request_id: 1,
            message: NotificationMessage::try_from(&serde_json::json!({ "message": "allow?" }))
                .expect("notification message"),
            responses: vec![ClientResponse::new(b"ok".to_vec())],
        }),
    ];
    messages.extend(requests_with(false, b""));
    messages
}

/// Regression test: a message queued behind one that is passed on to the
/// executor is handled exactly as it would be at the head of the queue.
/// `process_outbound` used to stop at the first passed-on message and forward
/// the rest nearly raw, so a `ContextUpdated` or an already processed request
/// behind it did not update the context and was passed on itself.
#[tokio::test(flavor = "multi_thread")]
async fn messages_behind_a_passed_on_message_still_update_context_and_are_consumed()
-> Result<(), Box<dyn std::error::Error>> {
    let (mut runtime, _temp_dir) = bare_runtime().await;
    let delegate_key = DelegateKey::new([3u8; 32], CodeHash::new([4u8; 32]));

    for first in passed_on_messages() {
        let name = format!("{first:?}");
        let kind = std::mem::discriminant(&first);

        // A context update alone.
        let (outcome, context, results) = run_process_outbound(
            &mut runtime,
            &delegate_key,
            vec![
                first.clone(),
                OutboundDelegateMsg::ContextUpdated(DelegateContext::new(b"updated".to_vec())),
            ],
        );
        outcome?;
        assert_eq!(context, b"updated", "context update lost behind {name}");
        assert_eq!(results.len(), 1, "ContextUpdated passed on behind {name}");
        assert_eq!(std::mem::discriminant(&results[0]), kind);

        // Each processed request, with a send behind it that must still go out
        // under the real sender.
        for processed in requests_with(true, b"from-processed") {
            let (outcome, context, results) = run_process_outbound(
                &mut runtime,
                &delegate_key,
                vec![
                    first.clone(),
                    OutboundDelegateMsg::ContextUpdated(DelegateContext::new(b"early".to_vec())),
                    processed.clone(),
                    requests_with(false, b"").pop().expect("the send is last"),
                ],
            );
            outcome?;
            assert_eq!(
                context, b"from-processed",
                "{processed:?} behind {name} must update the context, last one winning"
            );
            assert_eq!(
                results.len(),
                2,
                "only {name} and the send may be passed on, got {results:?}"
            );
            assert_eq!(std::mem::discriminant(&results[0]), kind);
            let OutboundDelegateMsg::SendDelegateMessage(send) = &results[1] else {
                panic!("expected the send last, got {:?}", results[1]);
            };
            assert!(!send.processed);
            assert_eq!(send.sender, delegate_key, "sender must be re-attested");
        }
    }
    Ok(())
}

/// Messages that are all passed on keep their order, and an
/// `ApplicationMessage` has its context cleared wherever it stands.
#[tokio::test(flavor = "multi_thread")]
async fn passed_on_messages_keep_their_order_and_shed_application_context()
-> Result<(), Box<dyn std::error::Error>> {
    let (mut runtime, _temp_dir) = bare_runtime().await;
    let delegate_key = DelegateKey::new([3u8; 32], CodeHash::new([4u8; 32]));

    let mut queue = passed_on_messages();
    queue.push(OutboundDelegateMsg::ApplicationMessage(
        ApplicationMessage::new(b"last".to_vec())
            .with_context(DelegateContext::new(b"private".to_vec())),
    ));
    let kinds: Vec<_> = queue.iter().map(std::mem::discriminant).collect();
    let (outcome, context, results) = run_process_outbound(&mut runtime, &delegate_key, queue);
    outcome?;
    assert_eq!(
        results
            .iter()
            .map(std::mem::discriminant)
            .collect::<Vec<_>>(),
        kinds
    );
    assert_eq!(context, b"prior", "nothing here updates the context");
    let Some(OutboundDelegateMsg::ApplicationMessage(last)) = results.last() else {
        panic!("expected an ApplicationMessage last");
    };
    assert_eq!(last.payload, b"last");
    assert!(last.context.as_ref().is_empty(), "context must be cleared");
    Ok(())
}

/// An `UnsubscribeContractRequest` behind a passed-on message fails the run,
/// as it does at the head of the queue (see
/// `unsubscribe_contract_request_fails_the_run_rather_than_being_dropped`).
#[tokio::test(flavor = "multi_thread")]
async fn unsubscribe_behind_a_passed_on_message_fails_the_run() {
    let (mut runtime, _temp_dir) = bare_runtime().await;
    let delegate_key = DelegateKey::new([3u8; 32], CodeHash::new([4u8; 32]));
    let (outcome, _, _) = run_process_outbound(
        &mut runtime,
        &delegate_key,
        vec![
            OutboundDelegateMsg::ApplicationMessage(ApplicationMessage::new(b"reply".to_vec())),
            OutboundDelegateMsg::UnsubscribeContractRequest(UnsubscribeContractRequest::new(
                ContractInstanceId::new([13u8; 32]),
            )),
        ],
    );
    let err = outcome.expect_err("an unsubscribe core cannot serve must fail the run");
    assert!(err.to_string().contains("5600"), "got: {err}");
}

/// The same through real WASM: a delegate that replies and then emits
/// `ContextUpdated` reads that context on its next call, and the caller sees
/// only the reply.
#[tokio::test(flavor = "multi_thread")]
async fn a_context_update_emitted_after_a_reply_is_there_on_the_next_call()
-> Result<(), Box<dyn std::error::Error>> {
    use delegate2_messages::{InboundAppMessage, OutboundAppMessage};

    let (delegate, mut runtime, _temp_dir) = setup_runtime(TEST_DELEGATE_2).await?;
    let mut call = |msg: InboundAppMessage| -> Result<Vec<_>, Box<dyn std::error::Error>> {
        Ok(runtime.inbound_app_message(
            delegate.key(),
            &vec![].into(),
            None,
            None,
            vec![InboundDelegateMsg::ApplicationMessage(
                ApplicationMessage::new(bincode::serialize(&msg)?),
            )],
        )?)
    };

    let outbound = call(InboundAppMessage::ReplyThenUpdateContext(b"kept".to_vec()))?;
    assert!(
        matches!(
            outbound.as_slice(),
            [OutboundDelegateMsg::ApplicationMessage(_)]
        ),
        "only the reply may come back, got {outbound:?}"
    );

    let outbound = call(InboundAppMessage::ReadContext)?;
    let [OutboundDelegateMsg::ApplicationMessage(reply)] = outbound.as_slice() else {
        panic!("expected one ApplicationMessage, got {outbound:?}");
    };
    let OutboundAppMessage::ContextData(data) = bincode::deserialize(&reply.payload)? else {
        panic!("expected ContextData");
    };
    assert_eq!(data, b"kept");
    Ok(())
}
