//! The merge behaviour of the website contract that `fdev website` publishes with.
//!
//! These run the COMMITTED artifact (`crates/fdev/resources/website_contract.wasm`),
//! because that is the code every site published with the default contract is keyed
//! by. They record what the deployed bytes do, including one known defect, and
//! change nothing: fixing the contract gives it a new code hash and so moves every
//! site to a new address.
//!
//! Known defect: two different archives signed at the SAME version never reconcile.
//! Each refuses the other, and because the summary holds only the version,
//! anti-entropy sees two equal peers. Publishing a higher version is the only
//! repair. freenet/river#884 reports the same defect in River's copy of the contract.

use std::sync::Arc;

use ciborium::value::Value;
use ed25519_dalek::{Signer, SigningKey};
use freenet_stdlib::prelude::{RelatedContracts, State, StateDelta, UpdateData, ValidateResult};

use super::oracle::{ConformanceOracle, OracleError, OracleErrorKind};
use super::property::{ConformanceProperty, Inconclusive, PropertyOutcome};
use super::runtime_oracle::RuntimeOracle;
use super::verifier::{ConformanceCase, verify_case};

const WEBSITE_CONTRACT_WASM: &[u8] =
    include_bytes!("../../../fdev/resources/website_contract.wasm");

fn publisher() -> SigningKey {
    SigningKey::from_bytes(&[42; 32])
}

/// A site state as `fdev website publish` builds it:
/// `[metadata_len: u64][CBOR metadata][web_len: u64][archive]`.
fn site(version: u32, archive: &[u8]) -> Vec<u8> {
    let mut message = version.to_be_bytes().to_vec();
    message.extend_from_slice(archive);
    let signature = publisher().sign(&message).to_bytes();
    let metadata = Value::Map(vec![
        (Value::from("version"), Value::from(version)),
        (
            Value::from("signature"),
            Value::Array(signature.iter().map(|b| Value::from(*b)).collect()),
        ),
    ]);
    let mut metadata_bytes = Vec::new();
    ciborium::into_writer(&metadata, &mut metadata_bytes).unwrap();

    let mut state = (metadata_bytes.len() as u64).to_be_bytes().to_vec();
    state.extend_from_slice(&metadata_bytes);
    state.extend_from_slice(&(archive.len() as u64).to_be_bytes());
    state.extend_from_slice(archive);
    state
}

async fn website_oracle() -> RuntimeOracle {
    let params = publisher().verifying_key().to_bytes().to_vec();
    RuntimeOracle::standalone(WEBSITE_CONTRACT_WASM.to_vec(), params)
        .await
        .expect("the committed website contract must load")
}

#[track_caller]
fn assert_valid(oracle: &mut RuntimeOracle, state: &[u8]) {
    let verdict = oracle
        .validate_state(state, &RelatedContracts::default())
        .expect("validate_state must run");
    assert!(matches!(verdict, ValidateResult::Valid), "{verdict:?}");
}

fn merge(
    oracle: &mut RuntimeOracle,
    current: &[u8],
    update: UpdateData<'static>,
) -> Result<Vec<u8>, OracleError> {
    oracle.update_state(current, &[update]).map(|m| {
        m.new_state
            .expect("an accepted update carries the new state")
            .into_bytes()
    })
}

fn whole(state: &[u8]) -> UpdateData<'static> {
    UpdateData::State(State::from(state.to_vec()))
}

#[track_caller]
fn assert_refused(result: Result<Vec<u8>, OracleError>, reason: &str) {
    let err = result.expect_err("the contract must refuse this update");
    assert_eq!(err.kind, OracleErrorKind::Contract, "{err}");
    assert!(err.message.contains(reason), "unexpected refusal: {err}");
}

/// KNOWN DEFECT, recorded rather than endorsed: see the module docs. When a fixed
/// contract ships, this test should be replaced, not relaxed.
#[tokio::test(flavor = "multi_thread")]
async fn equal_version_sites_with_different_content_never_reconcile() {
    let mut oracle = website_oracle().await;
    let (a, b) = (site(7, b"first build"), site(7, b"second build"));
    assert_valid(&mut oracle, &a);
    assert_valid(&mut oracle, &b);

    // Neither whole state replaces the other.
    assert_refused(merge(&mut oracle, &a, whole(&b)), "must be higher than");
    assert_refused(merge(&mut oracle, &b, whole(&a)), "must be higher than");

    // Anti-entropy cannot see the split: equal summaries, empty deltas.
    let summary_a = oracle.summarize_state(&a).unwrap();
    let summary_b = oracle.summarize_state(&b).unwrap();
    assert_eq!(summary_a, summary_b);
    assert!(oracle.get_state_delta(&a, &summary_b).unwrap().is_empty());
    assert!(oracle.get_state_delta(&b, &summary_a).unwrap().is_empty());

    // The verifier, which models the whole exchange, reaches the same conclusion.
    let case = ConformanceCase::new(
        ConformanceProperty::StateCommutativity,
        vec![Arc::from(a.as_slice()), Arc::from(b.as_slice())],
    );
    let outcome = verify_case(&mut oracle, &case);
    assert!(
        matches!(&outcome, PropertyOutcome::Violated(v)
            if v.property == ConformanceProperty::StateCommutativity),
        "{outcome:?}"
    );

    // A strictly higher version repairs both sides.
    let repair = site(8, b"third build");
    assert_eq!(merge(&mut oracle, &a, whole(&repair)).unwrap(), repair);
    assert_eq!(merge(&mut oracle, &b, whole(&repair)).unwrap(), repair);
}

/// The contract refuses every delta, including the one it computes itself, so an
/// update depends on the node falling back to the whole state. That fallback works.
#[tokio::test(flavor = "multi_thread")]
async fn newer_site_is_refused_as_a_delta_but_accepted_as_a_whole_state() {
    let mut oracle = website_oracle().await;
    let (old, new) = (site(1, b"old build"), site(2, b"new build"));

    let old_summary = oracle.summarize_state(&old).unwrap();
    let delta = oracle.get_state_delta(&new, &old_summary).unwrap();
    assert_eq!(delta, new, "the delta is the whole newer state");
    assert_refused(
        merge(
            &mut oracle,
            &old,
            UpdateData::Delta(StateDelta::from(delta)),
        ),
        "invalid contract update",
    );

    assert_eq!(merge(&mut oracle, &old, whole(&new)).unwrap(), new);
    // The older state cannot roll the newer one back.
    assert_refused(merge(&mut oracle, &new, whole(&old)), "must be higher than");

    // Order does not matter for differing versions. The verifier sees the refusal of
    // the older state, exchanges states, and finds the peers agree, which it reports
    // as an inconclusive contract error rather than a violation.
    let case = ConformanceCase::new(
        ConformanceProperty::StateCommutativity,
        vec![Arc::from(old.as_slice()), Arc::from(new.as_slice())],
    );
    let outcome = verify_case(&mut oracle, &case);
    assert!(
        matches!(&outcome, PropertyOutcome::Inconclusive(Inconclusive::ContractError(reason))
            if reason.contains("must be higher than")),
        "{outcome:?}"
    );
}
