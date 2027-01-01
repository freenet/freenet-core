//! Fetching and verifying the signed gateway list (#6565).
//!
//! A node learns its first gateways, and their public keys, from a list at
//! [`super::FREENET_GATEWAYS_INDEX`]. Whoever can change that file chooses who
//! a new node talks to first, so the node uses it only if `<url>.sigset`, a
//! `freenet_crypto::SignatureSet` over the exact bytes of the list, verifies
//! under EVERY algorithm in [`REQUIRED`] against the key set compiled in here.
//! If anything about that fails, the caller falls back to the local cache and
//! the compiled-in gateways, as it does when the list cannot be fetched.
//!
//! # What the signature covers
//!
//! The list carries each gateway's X25519 key itself, in `key`. Its older
//! `public_key` field is only the path of a separate, unsigned file, which
//! nodes from before the signature fetch; this code never does.
//!
//! An entry may gain fields: unknown ones are ignored, by this release and by
//! the older ones. `pq_key_hash` is reserved for the hash of the gateway's
//! post-quantum identity key (#6567). Do not use that name for anything else.
//!
//! # What it does not cover
//!
//! A signature does not expire, so someone who controls the download can serve
//! an older list that was validly signed. That can only send nodes to gateways
//! that were once ours (or, if those are all gone, to none), and impersonating
//! one still needs its private key. If a gateway's private key leaks, removing
//! it from the list is therefore not enough: replace the signing key as well
//! (docs/RELEASING.md).
//!
//! The local cache is trusted as it is. A forged entry that a release from
//! before the signature cached stays until a signed list loads and replaces it.
//!
//! # Keys
//!
//! The signing key is used for nothing else. In particular it is not the release
//! key, whose Ed25519 half must only ever sign release manifests (see
//! `bin/commands/update/release_keys.rs`). There is no recovery key: a node
//! whose key set is out of date still has its cache and the compiled-in
//! gateways, and gets the new key set with its next update.

use anyhow::Context;
use freenet_crypto::{AlgId, SignatureSet, VerifyingKeySet};

/// Signing domain. Must equal `GATEWAY_LIST_DOMAIN` in
/// `crates/release-sign/src/main.rs` (pinned by a test there). Changing it makes
/// every installed node refuse every future list.
const INDEX_DOMAIN: &[u8] = b"freenet-core gateway list v1";

/// Algorithms that must all verify. Extra entries in a signature set are
/// ignored, so a later list may add algorithms.
const REQUIRED: [AlgId; 2] = [AlgId::ED25519, AlgId::ML_DSA_87];

/// The public half of `FREENET_GATEWAY_LIST_SIGNING_SEED`, as a canonical
/// `VerifyingKeySet`.
pub(super) static KEYSET: &[u8] = include_bytes!("gateway-list/keyset.bin");

/// Appended to the list's URL to get its signature set.
const SIGSET_SUFFIX: &str = ".sigset";

/// Largest list or signature set to download. Both are a few kilobytes today.
/// Until the signature is checked the server is not trusted, so it must not be
/// able to fill memory.
const MAX_BODY_BYTES: usize = 1024 * 1024;

/// Download the gateway list at `url` and return it if its signature verifies
/// against `keyset`.
pub(super) async fn fetch_verified(
    client: &reqwest::Client,
    url: &str,
    keyset: &[u8],
) -> anyhow::Result<String> {
    let sigset_url = format!("{url}{SIGSET_SUFFIX}");
    let (list, sigset) = futures::try_join!(
        fetch_bounded(client, url),
        fetch_bounded(client, &sigset_url)
    )?;
    verify(&list, &sigset, keyset)
        .with_context(|| format!("the gateway list at {url} is not validly signed"))?;
    String::from_utf8(list).context("the gateway list is not UTF-8")
}

async fn fetch_bounded(client: &reqwest::Client, url: &str) -> anyhow::Result<Vec<u8>> {
    let mut response = client.get(url).send().await?.error_for_status()?;
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        anyhow::ensure!(
            body.len() + chunk.len() <= MAX_BODY_BYTES,
            "{url} is larger than {MAX_BODY_BYTES} bytes"
        );
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

fn verify(list: &[u8], sigset: &[u8], keyset: &[u8]) -> anyhow::Result<()> {
    let keys = VerifyingKeySet::from_bytes(keyset)
        .map_err(|e| anyhow::anyhow!("this build's gateway-list key set is unusable: {e:?}"))?;
    let sigs = SignatureSet::from_bytes(sigset)
        .map_err(|e| anyhow::anyhow!("malformed signature set: {e:?}"))?;
    keys.verify(&REQUIRED, INDEX_DOMAIN, list, &sigs)
        .map_err(|e| anyhow::anyhow!("signature check failed: {e:?}"))
}

/// A throwaway signing key for tests that serve a list.
#[cfg(test)]
pub(super) mod test_signing {
    use super::*;
    use freenet_crypto::SigningKeySet;
    use std::sync::LazyLock;

    fn signer(seed: u8) -> SigningKeySet {
        SigningKeySet::from_seed(&[seed; 32], &REQUIRED).unwrap()
    }

    /// Key set matching [`sign`].
    pub(crate) static TEST_KEYSET: LazyLock<Vec<u8>> =
        LazyLock::new(|| signer(7).verifying_keys().to_bytes());

    pub(crate) fn sign(list: &str) -> Vec<u8> {
        sign_with(7, INDEX_DOMAIN, list)
    }

    pub(crate) fn sign_with(seed: u8, domain: &[u8], list: &str) -> Vec<u8> {
        signer(seed)
            .sign(domain, list.as_bytes())
            .unwrap()
            .to_bytes()
    }
}

#[cfg(test)]
mod tests {
    use super::test_signing::{TEST_KEYSET, sign, sign_with};
    use super::*;

    const LIST: &str = "[[gateways]]\n";

    #[test]
    fn only_an_exact_signature_by_the_list_key_verifies() {
        verify(LIST.as_bytes(), &sign(LIST), &TEST_KEYSET).unwrap();

        let other_key = sign_with(8, INDEX_DOMAIN, LIST);
        let other_domain = sign_with(7, b"freenet-core release SHA256SUMS v1", LIST);
        for (why, list, sigset) in [
            ("changed list", "[[gateways]]\n\n", sign(LIST)),
            ("another key", LIST, other_key),
            ("another domain", LIST, other_domain),
            ("empty signature", LIST, Vec::new()),
            ("not a signature", LIST, b"<html>404</html>".to_vec()),
        ] {
            assert!(
                verify(list.as_bytes(), &sigset, &TEST_KEYSET).is_err(),
                "{why}"
            );
        }
    }

    /// Forging one of the two algorithms must not be enough: a set lacking
    /// either, or carrying either from another key, is refused.
    #[test]
    fn both_algorithms_are_required() {
        let good = SignatureSet::from_bytes(&sign(LIST)).unwrap();
        let forged = SignatureSet::from_bytes(&sign_with(8, INDEX_DOMAIN, LIST)).unwrap();
        let set = |sigs: Vec<freenet_crypto::Signature>| SignatureSet::new(sigs).unwrap();
        for alg in REQUIRED {
            let kept = good.get(alg).unwrap().clone();
            let other = REQUIRED.into_iter().find(|a| *a != alg).unwrap();
            let mut mixed = vec![kept.clone(), forged.get(other).unwrap().clone()];
            mixed.sort_by_key(|s| s.alg().0);
            for (why, sigs) in [("alone", set(vec![kept])), ("with a forgery", set(mixed))] {
                assert!(
                    verify(LIST.as_bytes(), &sigs.to_bytes(), &TEST_KEYSET).is_err(),
                    "{alg} {why}"
                );
            }
        }
    }

    /// The committed key set verifies a list signed with the real key, so the
    /// key set, the domain and the signature format agree with the signer. The
    /// list is the one freenet.org served when signing began.
    #[test]
    fn the_compiled_in_key_set_verifies_a_really_signed_list() {
        let list = include_bytes!("gateway-list/gateways.toml");
        let sigset = include_bytes!("gateway-list/gateways.toml.sigset");
        verify(list, sigset, KEYSET).unwrap();
        assert!(verify(&list[1..], sigset, KEYSET).is_err());
    }

    /// The release key must sign nothing but release manifests.
    #[test]
    fn the_list_key_is_not_a_release_key() {
        let list = VerifyingKeySet::from_bytes(KEYSET).unwrap();
        for release in [
            include_bytes!("../bin/commands/update/release-keys/release-keyset.bin").as_slice(),
            include_bytes!("../bin/commands/update/release-keys/recovery-keyset.bin").as_slice(),
        ] {
            let release = VerifyingKeySet::from_bytes(release).unwrap();
            for alg in REQUIRED {
                assert_ne!(
                    list.get(alg).unwrap().body(),
                    release.get(alg).unwrap().body(),
                    "{alg}"
                );
            }
        }
    }

    #[tokio::test]
    async fn an_oversized_body_is_refused() {
        use httptest::{Expectation, Server, matchers::request, responders::status_code};
        let server = Server::run();
        server.expect(
            Expectation::matching(request::path("/big"))
                .respond_with(status_code(200).body(vec![b'#'; MAX_BODY_BYTES + 1])),
        );
        server.expect(
            Expectation::matching(request::path("/fits"))
                .respond_with(status_code(200).body(vec![b'#'; MAX_BODY_BYTES])),
        );
        let client = reqwest::Client::new();
        let err = fetch_bounded(&client, &server.url_str("/big"))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("larger than"), "{err}");
        let fits = fetch_bounded(&client, &server.url_str("/fits"))
            .await
            .unwrap();
        assert_eq!(fits.len(), MAX_BODY_BYTES);
    }
}
