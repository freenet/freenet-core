//! The rules of the shared web container, checked on the committed WASM: that is
//! the code every site's address is made from.

use freenet::conformance::oracle::{ConformanceOracle, OracleError};
use freenet::conformance::runtime_oracle::RuntimeOracle;
use freenet_crypto::HYBRID_DEFAULT;

use super::format::{Error, Rank};
use super::*;

/// Quicker to sign with than [`ALGORITHMS`].
const FAST: &[AlgId] = HYBRID_DEFAULT;

fn keys(seed: u8) -> SiteKeys {
    SiteKeys::from_seed([seed; 32], FAST).unwrap()
}

/// `keys` after a change to the keys of `seed`, signed with the seed in `first`.
fn changed(keys: &SiteKeys, first: &SiteKeys, seed: u8) -> SiteKeys {
    keys.change_to(first, [seed; 32], FAST).unwrap()
}

async fn oracle(site: &SiteKeys) -> RuntimeOracle {
    RuntimeOracle::standalone(
        WEB_CONTAINER_WASM.to_vec(),
        site.site_id().unwrap().0.to_vec(),
    )
    .await
    .expect("the committed contract must load")
}

fn validate(oracle: &mut RuntimeOracle, state: &[u8]) -> Result<(), String> {
    match oracle.validate_state(state, &RelatedContracts::default()) {
        Ok(ValidateResult::Valid) => Ok(()),
        Ok(other) => Err(format!("{other:?}")),
        Err(e) => Err(e.message),
    }
}

fn update(
    oracle: &mut RuntimeOracle,
    current: &[u8],
    updates: &[UpdateData<'static>],
) -> Result<Vec<u8>, OracleError> {
    oracle
        .update_state(current, updates)
        .map(|m| m.new_state.expect("a new state").into_bytes())
}

fn whole(state: &[u8]) -> UpdateData<'static> {
    UpdateData::State(State::from(state.to_vec()))
}

fn delta(state: &[u8]) -> UpdateData<'static> {
    UpdateData::Delta(StateDelta::from(state.to_vec()))
}

/// The metadata of a state, to make a changed copy of it.
fn metadata(state: &[u8]) -> Metadata {
    Site::parse(state).unwrap().metadata
}

/// A new WASM gives every site a new address, and a site cannot follow by itself.
#[test]
fn the_contract_and_the_addresses_made_from_it_never_change() {
    assert_eq!(
        blake3::hash(WEB_CONTAINER_WASM).to_string(),
        "f85d20b5f8387bac450297573a80c4537cf5c5b91ede27c7108cd98a91262511",
        "web_container.wasm changed. That moves every published site to a new address: \
         see contracts/web-container/README.md"
    );
    let keys = SiteKeys::from_seed([1; 32], ALGORITHMS).unwrap();
    let site = keys.site_id().unwrap();
    assert_eq!(
        hex::encode(site.0),
        "ccf7133c299b7253cd74f32aca12799f822a5593a07642e200a74aa2e37e6fb6"
    );
    assert_eq!(
        contract(WEB_CONTAINER_WASM.to_vec(), &site)
            .key()
            .to_string(),
        "2MPKYDqk2gpKyfPBtWQ4jarq81RHf4koWnQ1fNmKFEhM"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn accepts_releases_before_and_after_key_changes() {
    let first = SiteKeys::from_seed([1; 32], ALGORITHMS).unwrap();
    let second = first.change_to(&first, [2; 32], ALGORITHMS).unwrap();
    // Signed with the first keys again, which only the old copy still has.
    let third = second
        .change_to(&first, [3; 32], &[AlgId::ML_DSA_87])
        .unwrap();
    let mut oracle = oracle(&first).await;
    for (keys, number) in [(&first, 0), (&second, 1), (&third, 2)] {
        assert_eq!(keys.site_id().unwrap(), first.site_id().unwrap());
        let state = keys.sign(7, b"site").unwrap();
        assert_eq!(metadata(&state).key_change_number(), number);
        validate(&mut oracle, &state).unwrap();
    }
    assert!(!second.has_first_seed() && !third.has_first_seed());
    assert!(
        second.change(&second).is_err(),
        "needs the first secret key"
    );
    assert!(second.change(&keys(9)).is_err(), "another site's keys");
}

#[tokio::test(flavor = "multi_thread")]
async fn refuses_every_state_the_owner_did_not_sign() {
    let first = keys(1);
    let second = changed(&first, &first, 2);
    let other = keys(3);
    let good = first.sign(7, b"site").unwrap();
    let after = second.sign(7, b"site").unwrap();
    let edit = |state: &[u8], edit: &dyn Fn(&mut Metadata)| {
        let mut m = metadata(state);
        edit(&mut m);
        encode_state(&m, b"site")
    };
    let only =
        |set: &SignatureSet, alg| SignatureSet::new(vec![set.get(alg).unwrap().clone()]).unwrap();
    // A key change signed by the replaced keys, not by the first ones.
    let mut usurped = second.clone();
    {
        let c = usurped.changed.as_mut().unwrap();
        let site = first.site_id().unwrap();
        c.number = 2;
        c.signatures = signing_keys(&[2; 32], FAST)
            .unwrap()
            .sign(
                KEY_CHANGE_DOMAIN,
                &KeyChange::signed_payload(&site, 2, &c.keys),
            )
            .unwrap();
    }

    let bad: Vec<(&str, Vec<u8>)> = vec![
        ("empty", Vec::new()),
        ("another site", other.sign(7, b"site").unwrap()),
        ("another archive", encode_state(&metadata(&good), b"sitE")),
        ("another version", edit(&good, &|m| m.version = 8)),
        ("version 0", edit(&good, &|m| m.version = 0)),
        (
            "another archive hash",
            edit(&good, &|m| m.archive_hash = *blake3::hash(b"x").as_bytes()),
        ),
        (
            "only the Ed25519 signature",
            edit(&good, &|m| {
                m.signatures = only(&m.signatures, AlgId::ED25519)
            }),
        ),
        (
            "only the ML-DSA signature",
            edit(&good, &|m| {
                m.signatures = only(&m.signatures, AlgId::ML_DSA_65)
            }),
        ),
        (
            "signed by the replaced keys",
            edit(&after, &|m| m.signatures = metadata(&good).signatures),
        ),
        (
            "key change left out",
            edit(&after, &|m| m.key_change = None),
        ),
        (
            "another key change number",
            edit(&after, &|m| m.key_change.as_mut().unwrap().number = 2),
        ),
        (
            "only one signature on the key change",
            edit(&after, &|m| {
                let c = m.key_change.as_mut().unwrap();
                c.signatures = only(&c.signatures, AlgId::ED25519);
            }),
        ),
        (
            "key change not signed by the first keys",
            // `sign` refuses this, so assemble it.
            edit(&after, &|m| {
                let c = usurped.changed.as_ref().unwrap();
                let change = m.key_change.as_mut().unwrap();
                change.number = c.number;
                change.signatures = c.signatures.clone();
            }),
        ),
        ("a byte after the archive", [&good[..], b"x"].concat()),
        ("cut short", good[..good.len() - 1].to_vec()),
    ];
    let mut oracle = oracle(&first).await;
    validate(&mut oracle, &good).unwrap();
    validate(&mut oracle, &after).unwrap();
    let old = first.sign(1, b"old").unwrap();
    for (what, state) in &bad {
        validate(&mut oracle, state).expect_err(what);
        if !state.is_empty() {
            // None gets in as an update either, whole or as a delta.
            for data in [whole(state), delta(state)] {
                if let Ok(new) = update(&mut oracle, &old, &[data]) {
                    assert_eq!(new, old, "{what}");
                }
            }
        }
    }
}

/// Ed25519 alone is refused, in the first keys and in changed ones.
#[test]
fn a_key_set_needs_a_post_quantum_key() {
    let weak = SiteKeys::from_seed([1; 32], &[AlgId::ED25519]).unwrap();
    let refused = |keys: &SiteKeys| {
        let e = keys.sign(1, b"site").unwrap_err();
        assert_eq!(e.downcast_ref(), Some(&Error::NoPostQuantumKey), "{e}");
    };
    refused(&weak);
    refused(&weak.change_to(&weak, [2; 32], FAST).unwrap());
    let strong = keys(1);
    refused(
        &strong
            .change_to(&strong, [2; 32], &[AlgId::ED25519])
            .unwrap(),
    );
}

/// Nodes that saw the same releases end up with the same one, whatever the order,
/// and however they were sent. freenet/river#884: the older contracts did not when
/// two releases had the same version.
#[tokio::test(flavor = "multi_thread")]
async fn nodes_converge_whatever_order_they_see_releases_in() {
    let first = keys(1);
    let second = changed(&first, &first, 2);
    let rival = changed(&first, &first, 4);
    let releases = [
        first.sign(7, b"a").unwrap(),
        first.sign(7, b"b").unwrap(),
        first.sign(8, b"c").unwrap(),
        // A lower version, but the keys changed: whoever has the old keys must lose.
        second.sign(3, b"d").unwrap(),
        rival.sign(3, b"d").unwrap(),
        first.sign(u64::MAX, b"sealed with old keys").unwrap(),
    ];
    let mut oracle = oracle(&first).await;
    for a in &releases {
        validate(&mut oracle, a).unwrap();
        for b in &releases {
            let ab = update(&mut oracle, a, &[whole(b)]).unwrap();
            assert_eq!(ab, update(&mut oracle, b, &[whole(a)]).unwrap());
            assert_eq!(ab, update(&mut oracle, a, &[delta(b)]).unwrap());
            assert!(&ab == a || &ab == b);

            // Summaries differ when states do, and the delta made from one repairs it.
            let (sa, sb) = (
                oracle.summarize_state(a).unwrap(),
                oracle.summarize_state(b).unwrap(),
            );
            assert_eq!(sa == sb, a == b);
            let to_b = oracle.get_state_delta(a, &sb).unwrap();
            if to_b.is_empty() {
                assert_eq!(&ab, b);
            } else {
                assert_eq!(update(&mut oracle, b, &[delta(&to_b)]).unwrap(), ab);
            }

            for c in &releases {
                let one_by_one = update(&mut oracle, &ab, &[whole(c)]).unwrap();
                let together = update(&mut oracle, a, &[delta(c), whole(b)]).unwrap();
                assert_eq!(one_by_one, together);
            }
        }
    }
    let mut best = releases[0].clone();
    for r in &releases {
        best = update(&mut oracle, &best, &[whole(r)]).unwrap();
    }
    assert_eq!(metadata(&best).key_change_number(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_forged_newer_release_is_an_error_and_a_forged_older_one_changes_nothing() {
    let first = keys(1);
    let current = first.sign(7, b"site").unwrap();
    let good = first.sign(9, b"next").unwrap();
    let forged = |version| {
        let mut m = metadata(&current);
        m.version = version;
        encode_state(&m, b"site")
    };
    let mut oracle = oracle(&first).await;
    assert_eq!(
        update(&mut oracle, &current, &[whole(&forged(6))]).unwrap(),
        current
    );
    // Also next to a good one, in either order.
    for data in [
        vec![whole(&forged(8))],
        vec![whole(&good), whole(&forged(8))],
        vec![whole(&forged(8)), whole(&good)],
    ] {
        update(&mut oracle, &current, &data).unwrap_err();
    }
    // The first state of a node, and nothing at all.
    assert_eq!(update(&mut oracle, b"", &[whole(&good)]).unwrap(), good);
    update(&mut oracle, b"", &[]).unwrap_err();
    assert_eq!(update(&mut oracle, &current, &[]).unwrap(), current);
    assert_eq!(
        Rank::from_summary(b"").unwrap(),
        Rank::of_state(b"").unwrap()
    );
}

/// The largest state a node stores goes through every call within the node's own
/// memory and time limits.
#[tokio::test(flavor = "multi_thread")]
async fn handles_the_largest_state_a_node_stores() {
    let first = SiteKeys::from_seed([1; 32], ALGORITHMS).unwrap();
    let second = first.change_to(&first, [2; 32], ALGORITHMS).unwrap();
    let archive = vec![0xA5; freenet::dev_tool::MAX_CONTRACT_STATE_SIZE - 64 * 1024];
    let old = second.sign(1, &archive).unwrap();
    let new = second.sign(2, &archive).unwrap();
    assert!(new.len() <= freenet::dev_tool::MAX_CONTRACT_STATE_SIZE);
    let mut oracle = oracle(&first).await;
    let time = std::time::Instant::now();
    validate(&mut oracle, &new).unwrap();
    println!("validate: {:?}", time.elapsed());
    let time = std::time::Instant::now();
    assert!(update(&mut oracle, &old, &[whole(&new)]).unwrap() == new);
    println!("update: {:?}", time.elapsed());
    let summary = oracle.summarize_state(&old).unwrap();
    assert!(oracle.get_state_delta(&new, &summary).unwrap() == new);
}

#[test]
fn a_key_file_with_a_wrong_secret_is_refused_without_showing_it() {
    let mut keys = keys(1);
    keys.first_seed = Some([2; 32]);
    let e = keys.sign(1, b"site").unwrap_err().to_string();
    assert!(e.contains("does not match its public keys"), "{e}");

    let mut table = toml::Table::try_from(&keys).unwrap();
    table.insert("first_seed".into(), "c0ffee-secret".into());
    let e = table.try_into::<SiteKeys>().err().unwrap();
    assert!(!e.message().contains("c0ffee"), "{e}");
}
