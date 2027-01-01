//! Hybrid post-quantum release-manifest signatures (#6564).
//!
//! Every release publishes `SHA256SUMS.txt.sigset` next to `SHA256SUMS.txt`: a
//! `freenet_crypto::SignatureSet` over the exact manifest bytes under
//! [`MANIFEST_DOMAIN`]. The updater accepts the manifest only when ONE of the
//! baked-in key sets verifies EVERY algorithm in [`REQUIRED`]:
//!
//! * the **release** key set: the existing Ed25519 release key
//!   (`FREENET_RELEASE_SIGNING_KEY`) plus an ML-DSA-87 key derived from the
//!   `FREENET_RELEASE_PQ_SIGNING_SEED` CI secret;
//! * the **recovery** key set: Ed25519 + ML-DSA-87, both
//!   derived from a separate OFFLINE seed that never enters CI. It exists so
//!   that losing (or having to retire) the release key material does not
//!   strand every node: the update path has one leg, so a node that cannot
//!   verify any future release can only be recovered by a manual reinstall.
//!
//! A signature set that mixes entries from both key sets is rejected: each key
//! set must verify every required algorithm on its own.
//!
//! The legacy `SHA256SUMS.txt.sig` (a raw Ed25519 signature over the manifest
//! bytes) is still published for nodes older than this code, for
//! `scripts/install.ps1`, and for copies of `scripts/install.sh` and
//! `scripts/gateway-auto-update.sh` from 1.0.3 and older. This binary does not read it. Rolling back to
//! a release that predates this code therefore means classical (Ed25519-only)
//! checks, which is why `.sig` must stay published and correct.
//!
//! # Reusing the Ed25519 release key
//!
//! The Ed25519 release key signs two messages per release: the raw manifest
//! bytes (`.sig`) and the framed message `freenet_crypto::signed_message`
//! builds for the `.sigset` entry. `Checksums::parse` is lenient, so the
//! framed message is itself accepted as a manifest by an old node (its first
//! line carries the binary prefix, the rest are the same checksum lines). That
//! is harmless only because both messages carry the SAME payload, the manifest
//! of the release being signed. **The release key must never sign any other
//! payload**: only release manifests, or the non-installable fixture manifest
//! (`release-keys/fixture/`, which names no shipped asset). A signature over
//! anything else becomes a valid manifest for old nodes.
//!
//! # Permanent constraints on every future signature set
//!
//! Every node running this code decodes `.sigset` with
//! `SignatureSet::from_bytes` from freenet-crypto 0.1.0, and no later release
//! can change the decoder those nodes already run. So every signature set any
//! future release publishes MUST satisfy it, or those nodes reject the release:
//!
//! * no entry may use the reserved algorithm id `0x0000`, and every id must be
//!   in the signature range (`0x0001..=0x00ff`);
//! * at most [`freenet_crypto::MAX_SET_ENTRIES`] (16) entries;
//! * an entry under an algorithm this build does not know may carry at most
//!   [`freenet_crypto::MAX_UNKNOWN_LEN`] (64 KiB) of body;
//! * entries strictly ascending by algorithm id, one per algorithm, and known
//!   algorithms at their exact registered length.
//!
//! Extra entries beyond [`REQUIRED`] are ignored (`verify`, not
//! `verify_exact`), so a later release may add algorithms within those limits.
//! The tests in this module pin all of them.
//!
//! # Why two algorithms
//!
//! Ian, 2026-12-03: two algorithms, less fail-closed surface; SLH-DSA can be
//! added later in a release signed while ML-DSA is trusted. Every required
//! algorithm is one more way for every node to refuse every release, so the
//! set is the smallest one that is post-quantum: Ed25519 (the classical
//! baseline, so a break in ML-DSA alone loses nothing) and ML-DSA-87.
//! freenet's own manifest does NOT enable freenet-crypto's optional `slh-dsa`
//! feature. An SLH-DSA entry in a future set is ignored, whether or not another
//! crate in the same build enables it (pinned by
//! `a_future_slh_dsa_entry_is_ignored`).
//!
//! # The previous-release gate
//!
//! If a later freenet-crypto changed how it encodes or checks ML-DSA
//! signatures, signatures it produced would not verify on nodes running this
//! code. The guard against that is the previous-release gate in
//! `cross-compile.yml` (`scripts/release-sigset-gate.sh run`): before a
//! release is published, the PREVIOUS release's binary verifies the new
//! draft's `.sigset`.

use freenet_crypto::{AlgId, SignatureSet, VerifyingKeySet};

/// Release manifest asset name. The updater, the setup wizard, the staging
/// cache and `freenet verify-release` all look the manifest up by this name.
pub(crate) const MANIFEST_ASSET: &str = "SHA256SUMS.txt";

/// Hybrid signature set asset name (see the module docs).
pub(crate) const SIGSET_ASSET: &str = "SHA256SUMS.txt.sigset";

/// Signing domain for the release manifest. Must equal `MANIFEST_DOMAIN` in
/// `crates/release-sign/src/main.rs` (pinned by a test there). Changing it
/// makes every node running this code reject every future release.
pub(crate) const MANIFEST_DOMAIN: &[u8] = b"freenet-core release SHA256SUMS v1";

/// Algorithms a key set must verify, all of them, for a manifest to be
/// trusted. Changing this list in a later release only affects nodes that run
/// that later release; the installed fleet keeps requiring these two.
pub(crate) const REQUIRED: [AlgId; 2] = [AlgId::ED25519, AlgId::ML_DSA_87];

// Compile-time tripwire: Ed25519 stays required, and an ML-DSA (lattice)
// post-quantum algorithm is required alongside it.
const _: () = {
    let mut ed25519 = false;
    let mut lattice = false;
    let mut i = 0;
    while i < REQUIRED.len() {
        match REQUIRED[i].0 {
            0x0001 => ed25519 = true,
            0x0002 | 0x0003 => lattice = true,
            _ => {}
        }
        i += 1;
    }
    assert!(
        ed25519 && lattice,
        "REQUIRED must contain Ed25519 and an ML-DSA algorithm"
    );
};

/// The first release built with this verifier. `scripts/release-sigset-gate.sh`
/// skips the previous-release check only for this release and the next one,
/// and fails past that (pinned by `scripts/release-sigset-gate_test.sh`).
/// Confirm it at the cut that first ships #6564.
#[cfg(test)]
pub(crate) const PQ_SIGNING_FIRST_VERSION: &str = "0.2.172";

#[cfg(test)]
#[test]
fn pq_signing_first_version_is_a_plain_version() {
    let parts: Vec<&str> = PQ_SIGNING_FIRST_VERSION.split('.').collect();
    assert_eq!(parts.len(), 3);
    assert!(parts.iter().all(|p| p.parse::<u32>().is_ok()));
}

/// Which baked-in key set verified a manifest.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TrustedKeyset {
    /// The online release key set (normal releases).
    Release,
    /// The offline recovery key set (only if the release key material was
    /// lost or retired).
    Recovery,
}

impl TrustedKeyset {
    pub(crate) fn name(self) -> &'static str {
        match self {
            TrustedKeyset::Release => "release",
            TrustedKeyset::Recovery => "recovery",
        }
    }
}

/// The release key set, canonical `VerifyingKeySet` encoding.
static RELEASE_KEYSET_BYTES: &[u8] = include_bytes!("release-keys/release-keyset.bin");

/// The offline recovery key set, canonical `VerifyingKeySet` encoding.
static RECOVERY_KEYSET_BYTES: &[u8] = include_bytes!("release-keys/recovery-keyset.bin");

/// Lists the key sets that are still public test placeholders, one name per
/// line (`release`, `recovery`). The file is deleted once both real key sets
/// are committed; while it exists `scripts/check-release-keys.sh` fails the
/// release (`release.yml` preflight and `cross-compile.yml`).
#[cfg(test)]
pub(crate) const PLACEHOLDER_MARKER_PATH: &str =
    "crates/core/src/bin/commands/update/release-keys/PLACEHOLDER-KEYS-DO-NOT-RELEASE";

/// The baked-in key sets, in the order they are tried.
pub(crate) fn production_keysets() -> anyhow::Result<Vec<(TrustedKeyset, VerifyingKeySet)>> {
    decode_keysets(&[
        (TrustedKeyset::Release, RELEASE_KEYSET_BYTES),
        (TrustedKeyset::Recovery, RECOVERY_KEYSET_BYTES),
    ])
}

/// Decode each baked-in key set on its own. One that fails to decode, or lacks
/// a key for a REQUIRED algorithm, is logged and left out, so the other can still verify releases; the error is
/// returned only when none decodes. A failure here is a fault in THIS build,
/// not in any release, which is why callers must not count it against a
/// release.
pub(crate) fn decode_keysets(
    entries: &[(TrustedKeyset, &[u8])],
) -> anyhow::Result<Vec<(TrustedKeyset, VerifyingKeySet)>> {
    let mut out = Vec::with_capacity(entries.len());
    for (role, bytes) in entries {
        match VerifyingKeySet::from_bytes(bytes) {
            // An empty or partial set decodes, but could never verify a
            // release; treat it like one that does not decode.
            Ok(keys) => match REQUIRED.iter().find(|alg| keys.get(**alg).is_none()) {
                None => out.push((*role, keys)),
                Some(alg) => tracing::error!(
                    key_set = role.name(),
                    missing = ?alg,
                    "The baked-in release key set lacks a required algorithm; this build cannot use it"
                ),
            },
            Err(e) => tracing::error!(
                key_set = role.name(),
                error = ?e,
                "The baked-in release key set does not decode; this build cannot use it"
            ),
        }
    }
    anyhow::ensure!(
        !out.is_empty(),
        "none of the baked-in release key sets decodes; this build cannot verify any release"
    );
    Ok(out)
}

/// Why a signature set was refused.
#[derive(Debug)]
pub(crate) enum SigsetRejection {
    /// This build cannot verify a required algorithm (it was compiled without
    /// the freenet-crypto feature for it). Every release would be rejected.
    UnsupportedBuild(AlgId),
    /// The bytes are not a valid signature set.
    Malformed(freenet_crypto::Error),
    /// No trusted key set verified every required algorithm. One entry per
    /// key set tried.
    NotVerified(Vec<(TrustedKeyset, freenet_crypto::Error)>),
}

impl std::fmt::Display for SigsetRejection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SigsetRejection::UnsupportedBuild(alg) => write!(
                f,
                "this build cannot verify required algorithm {alg}; it was built without \
                 support for it and cannot verify any release"
            ),
            SigsetRejection::Malformed(e) => {
                write!(f, "{SIGSET_ASSET} is not a valid signature set ({e:?})")
            }
            SigsetRejection::NotVerified(errors) => {
                write!(f, "no trusted key set verified {SIGSET_ASSET}:")?;
                for (role, e) in errors {
                    write!(f, " {} key set: {e:?};", role.name())?;
                }
                Ok(())
            }
        }
    }
}

/// Every algorithm in [`REQUIRED`] is compiled into this build. False means
/// the build rejects every release; `freenet verify-release` and a test check
/// it on the shipped artifact.
pub(crate) fn build_supports_required() -> Result<(), AlgId> {
    match REQUIRED.iter().find(|alg| !alg.is_supported()) {
        Some(alg) => Err(*alg),
        None => Ok(()),
    }
}

/// Verify `sigset` over `manifest` against `keysets`. Returns the key set that
/// verified every required algorithm.
pub(crate) fn verify_sigset(
    manifest: &[u8],
    sigset: &[u8],
    keysets: &[(TrustedKeyset, VerifyingKeySet)],
) -> Result<TrustedKeyset, SigsetRejection> {
    build_supports_required().map_err(SigsetRejection::UnsupportedBuild)?;
    let sigs = SignatureSet::from_bytes(sigset).map_err(SigsetRejection::Malformed)?;
    let mut errors = Vec::with_capacity(keysets.len());
    for (role, keys) in keysets {
        match keys.verify(&REQUIRED, MANIFEST_DOMAIN, manifest, &sigs) {
            Ok(()) => return Ok(*role),
            Err(e) => errors.push((*role, e)),
        }
    }
    Err(SigsetRejection::NotVerified(errors))
}

/// Test-only signing helpers. Seeds here are public; never use them for a
/// real key.
#[cfg(test)]
pub(crate) mod test_signing {
    use super::*;
    use freenet_crypto::SigningKeySet;

    /// A throwaway hybrid signer derived from a fixed seed byte.
    pub(crate) struct TestSigner {
        keys: SigningKeySet,
    }

    impl TestSigner {
        pub(crate) fn new(seed: u8) -> Self {
            Self::from_seed(&[seed; 32])
        }

        pub(crate) fn from_seed(seed: &[u8; 32]) -> Self {
            Self {
                keys: SigningKeySet::from_seed(seed, &REQUIRED).expect("supported algorithms"),
            }
        }

        pub(crate) fn keyset(&self) -> VerifyingKeySet {
            self.keys.verifying_keys()
        }

        /// The signature set bytes over `manifest`.
        pub(crate) fn sign(&self, manifest: &[u8]) -> Vec<u8> {
            self.sign_set(manifest).to_bytes()
        }

        pub(crate) fn sign_set(&self, manifest: &[u8]) -> SignatureSet {
            self.keys
                .sign(MANIFEST_DOMAIN, manifest)
                .expect("signing with a valid key set")
        }
    }

    /// Key sets for `with_test_release_keysets`: `signer` as the release key
    /// set, nothing else.
    pub(crate) fn release_only(signer: &TestSigner) -> Vec<(TrustedKeyset, VerifyingKeySet)> {
        vec![(TrustedKeyset::Release, signer.keyset())]
    }
}

#[cfg(test)]
mod tests {
    use super::test_signing::TestSigner;
    use super::*;
    use freenet_crypto::Signature;

    const MANIFEST: &[u8] = b"abc123  freenet-x86_64-unknown-linux-musl.tar.gz\n";

    /// Public seeds of the placeholder key sets. They must match
    /// `PLACEHOLDER_RELEASE_SEED` / `PLACEHOLDER_RECOVERY_SEED` in
    /// `crates/release-sign/src/main.rs`.
    const PLACEHOLDER_RELEASE_SEED: [u8; 32] = [0x52; 32];
    const PLACEHOLDER_RECOVERY_SEED: [u8; 32] = [0x56; 32];

    fn two_keysets(
        release: &TestSigner,
        recovery: &TestSigner,
    ) -> Vec<(TrustedKeyset, VerifyingKeySet)> {
        vec![
            (TrustedKeyset::Release, release.keyset()),
            (TrustedKeyset::Recovery, recovery.keyset()),
        ]
    }

    fn entry(set: &SignatureSet, alg: AlgId) -> Signature {
        set.get(alg).expect("entry present").clone()
    }

    fn set_of(entries: Vec<Signature>) -> Vec<u8> {
        SignatureSet::new(entries).expect("valid set").to_bytes()
    }

    fn repo_file(rel: &str) -> std::path::PathBuf {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .join(rel)
    }

    #[test]
    fn this_build_supports_every_required_algorithm() {
        // Runs in the `-p freenet` test binary, so it sees freenet's own
        // feature set for freenet-crypto. If REQUIRED gains an algorithm this
        // crate is not compiled with (SLH-DSA without the `slh-dsa` feature in
        // crates/core/Cargo.toml, say), this fails instead of the shipped
        // binary rejecting every release.
        assert_eq!(build_supports_required(), Ok(()));
        for alg in REQUIRED {
            assert!(alg.is_supported(), "{alg} is required but not compiled in");
        }
        assert!(AlgId::ML_DSA_87.is_supported());
    }

    #[test]
    fn valid_set_verifies_under_either_keyset() {
        let release = TestSigner::new(1);
        let recovery = TestSigner::new(2);
        let keysets = two_keysets(&release, &recovery);
        assert_eq!(
            verify_sigset(MANIFEST, &release.sign(MANIFEST), &keysets).unwrap(),
            TrustedKeyset::Release
        );
        assert_eq!(
            verify_sigset(MANIFEST, &recovery.sign(MANIFEST), &keysets).unwrap(),
            TrustedKeyset::Recovery
        );
    }

    #[test]
    fn mixed_set_from_both_keysets_is_rejected() {
        let release = TestSigner::new(1);
        let recovery = TestSigner::new(2);
        let keysets = two_keysets(&release, &recovery);
        let r = release.sign_set(MANIFEST);
        let v = recovery.sign_set(MANIFEST);
        // Every split of the required algorithms between the two key sets
        // (all masks except all-release and all-recovery).
        for mask in 1u8..((1u8 << REQUIRED.len()) - 1) {
            let entries = REQUIRED
                .iter()
                .enumerate()
                .map(|(i, alg)| {
                    if mask & (1 << i) != 0 {
                        entry(&r, *alg)
                    } else {
                        entry(&v, *alg)
                    }
                })
                .collect();
            let err = verify_sigset(MANIFEST, &set_of(entries), &keysets)
                .expect_err("a set mixing both key sets must be rejected");
            assert!(matches!(err, SigsetRejection::NotVerified(ref e) if e.len() == 2));
        }
    }

    #[test]
    fn each_missing_required_algorithm_is_rejected() {
        let signer = TestSigner::new(3);
        let keysets = test_signing::release_only(&signer);
        let full = signer.sign_set(MANIFEST);
        for missing in REQUIRED {
            let entries = REQUIRED
                .iter()
                .filter(|alg| **alg != missing)
                .map(|alg| entry(&full, *alg))
                .collect();
            let err = verify_sigset(MANIFEST, &set_of(entries), &keysets).unwrap_err();
            assert!(
                matches!(&err, SigsetRejection::NotVerified(e)
                    if e[0].1 == freenet_crypto::Error::MissingSignature(missing)),
                "missing {missing}: {err}"
            );
        }
    }

    #[test]
    fn ed25519_only_set_is_rejected() {
        let signer = TestSigner::new(3);
        let full = signer.sign_set(MANIFEST);
        let only = set_of(vec![entry(&full, AlgId::ED25519)]);
        assert!(verify_sigset(MANIFEST, &only, &test_signing::release_only(&signer)).is_err());
    }

    #[test]
    fn each_corrupted_entry_is_rejected() {
        let signer = TestSigner::new(4);
        let keysets = test_signing::release_only(&signer);
        let full = signer.sign_set(MANIFEST);
        for target in REQUIRED {
            let entries = REQUIRED
                .iter()
                .map(|alg| {
                    let e = entry(&full, *alg);
                    if *alg == target {
                        let mut body = e.body().to_vec();
                        let mid = body.len() / 2;
                        body[mid] ^= 0x01;
                        Signature::new(*alg, body).unwrap()
                    } else {
                        e
                    }
                })
                .collect();
            let err = verify_sigset(MANIFEST, &set_of(entries), &keysets).unwrap_err();
            assert!(
                matches!(&err, SigsetRejection::NotVerified(e)
                    if e[0].1 == freenet_crypto::Error::InvalidSignature(target)),
                "corrupt {target}: {err}"
            );
        }
    }

    #[test]
    fn each_wrong_key_is_rejected() {
        // The trusted key set differs from the signer in exactly one algorithm.
        let signer = TestSigner::new(5);
        let other = TestSigner::new(6);
        let sigset = signer.sign(MANIFEST);
        for target in REQUIRED {
            let keys = REQUIRED
                .iter()
                .map(|alg| {
                    let from = if *alg == target { &other } else { &signer };
                    from.keyset().get(*alg).unwrap().clone()
                })
                .collect();
            let keysets = vec![(TrustedKeyset::Release, VerifyingKeySet::new(keys).unwrap())];
            let err = verify_sigset(MANIFEST, &sigset, &keysets).unwrap_err();
            assert!(
                matches!(&err, SigsetRejection::NotVerified(e)
                    if e[0].1 == freenet_crypto::Error::InvalidSignature(target)),
                "wrong {target} key: {err}"
            );
        }
    }

    #[test]
    fn tampered_manifest_and_wrong_domain_are_rejected() {
        let signer = TestSigner::new(7);
        let keysets = test_signing::release_only(&signer);
        let sigset = signer.sign(MANIFEST);
        let mut tampered = MANIFEST.to_vec();
        tampered[0] ^= 0x01;
        assert!(verify_sigset(&tampered, &sigset, &keysets).is_err());

        let other_domain = freenet_crypto::SigningKeySet::from_seed(&[7; 32], &REQUIRED)
            .unwrap()
            .sign(b"freenet-core some other domain", MANIFEST)
            .unwrap()
            .to_bytes();
        assert!(verify_sigset(MANIFEST, &other_domain, &keysets).is_err());
    }

    #[test]
    fn truncated_trailing_and_reordered_sets_are_malformed() {
        let signer = TestSigner::new(8);
        let keysets = test_signing::release_only(&signer);
        let sigset = signer.sign(MANIFEST);
        let malformed = |bytes: &[u8]| {
            matches!(
                verify_sigset(MANIFEST, bytes, &keysets),
                Err(SigsetRejection::Malformed(_))
            )
        };
        assert!(malformed(&sigset[..sigset.len() - 1]), "truncated");
        let mut trailing = sigset.clone();
        trailing.push(0);
        assert!(malformed(&trailing), "trailing byte");
        assert!(malformed(&[]) || verify_sigset(MANIFEST, &[], &keysets).is_err());

        // Swap the first two entries: no longer strictly ascending.
        let full = signer.sign_set(MANIFEST);
        let a = entry(&full, AlgId::ED25519).to_bytes();
        let b = entry(&full, AlgId::ML_DSA_87).to_bytes();
        assert!(malformed(&[b.clone(), a.clone()].concat()), "unsorted");
        assert!(malformed(&[a.clone(), a, b].concat()), "duplicate");
    }

    #[test]
    fn extra_unknown_entry_is_ignored() {
        // A later release may add algorithms; nodes on this code must still
        // accept the set as long as every required entry verifies.
        let signer = TestSigner::new(9);
        let keysets = test_signing::release_only(&signer);
        let full = signer.sign_set(MANIFEST);
        let mut entries: Vec<Signature> = full.signatures().to_vec();
        entries.push(Signature::new(AlgId(0x00f0), vec![0xaa; 100]).unwrap());
        entries.push(Signature::new(AlgId::ML_DSA_65, vec![0u8; 3309]).unwrap());
        assert_eq!(
            verify_sigset(MANIFEST, &set_of(entries), &keysets).unwrap(),
            TrustedKeyset::Release
        );
    }

    #[test]
    fn a_future_slh_dsa_entry_is_ignored() {
        // SLH-DSA is not required. A later release may add an SLH-DSA entry
        // (signed while ML-DSA is still trusted); nodes on this code must
        // accept the set anyway. The shipped binary is built with `-p freenet`
        // and without SLH-DSA, but a whole-workspace build compiles it in,
        // because fdev needs it. The entry below is not a valid signature, so
        // this holds in both builds only if the entry is never checked.
        assert!(!REQUIRED.contains(&AlgId::SLH_DSA_SHA2_128S));
        let signer = TestSigner::new(10);
        let keysets = test_signing::release_only(&signer);
        let mut entries: Vec<Signature> = signer.sign_set(MANIFEST).signatures().to_vec();
        entries.push(Signature::new(AlgId::SLH_DSA_SHA2_128S, vec![0x5a; 7856]).unwrap());
        assert_eq!(
            verify_sigset(MANIFEST, &set_of(entries), &keysets).unwrap(),
            TrustedKeyset::Release
        );
    }

    // ---- Permanent decoder limits (see the module docs). ----

    fn raw_entry(alg: u16, body: &[u8]) -> Vec<u8> {
        let mut out = alg.to_be_bytes().to_vec();
        out.extend_from_slice(&(body.len() as u32).to_be_bytes());
        out.extend_from_slice(body);
        out
    }

    fn valid_plus(extra: &[(u16, Vec<u8>)]) -> (Vec<u8>, Vec<(TrustedKeyset, VerifyingKeySet)>) {
        let signer = TestSigner::new(10);
        let full = signer.sign_set(MANIFEST);
        let mut entries: Vec<(u16, Vec<u8>)> = full
            .signatures()
            .iter()
            .map(|s| (s.alg().0, s.body().to_vec()))
            .collect();
        entries.extend(extra.iter().cloned());
        entries.sort_by_key(|(alg, _)| *alg);
        let bytes = entries
            .iter()
            .flat_map(|(alg, body)| raw_entry(*alg, body))
            .collect();
        (bytes, test_signing::release_only(&signer))
    }

    #[test]
    fn limit_reserved_algorithm_id_is_rejected() {
        let (bytes, keysets) = valid_plus(&[(0x0000, vec![1, 2, 3])]);
        assert!(matches!(
            verify_sigset(MANIFEST, &bytes, &keysets),
            Err(SigsetRejection::Malformed(
                freenet_crypto::Error::ReservedAlg
            ))
        ));
        // An id outside the signature range is rejected too.
        let (bytes, keysets) = valid_plus(&[(0x0101, vec![1, 2, 3])]);
        assert!(matches!(
            verify_sigset(MANIFEST, &bytes, &keysets),
            Err(SigsetRejection::Malformed(_))
        ));
    }

    #[test]
    fn limit_sixteen_entries() {
        assert_eq!(freenet_crypto::MAX_SET_ENTRIES, 16);
        // Required entries + unknown ones up to exactly 16: accepted.
        let room = (freenet_crypto::MAX_SET_ENTRIES - REQUIRED.len()) as u16;
        let extra: Vec<(u16, Vec<u8>)> =
            (0x0010..0x0010 + room).map(|a| (a, vec![0u8; 8])).collect();
        let (bytes, keysets) = valid_plus(&extra);
        assert!(verify_sigset(MANIFEST, &bytes, &keysets).is_ok());
        // 17: rejected.
        let extra: Vec<(u16, Vec<u8>)> =
            (0x0010..0x0011 + room).map(|a| (a, vec![0u8; 8])).collect();
        let (bytes, keysets) = valid_plus(&extra);
        assert!(matches!(
            verify_sigset(MANIFEST, &bytes, &keysets),
            Err(SigsetRejection::Malformed(
                freenet_crypto::Error::TooManyEntries
            ))
        ));
    }

    #[test]
    fn limit_unknown_entry_body_64_kib() {
        assert_eq!(freenet_crypto::MAX_UNKNOWN_LEN, 64 * 1024);
        let (bytes, keysets) = valid_plus(&[(0x0020, vec![0u8; 64 * 1024])]);
        assert!(verify_sigset(MANIFEST, &bytes, &keysets).is_ok());
        let (bytes, keysets) = valid_plus(&[(0x0020, vec![0u8; 64 * 1024 + 1])]);
        assert!(matches!(
            verify_sigset(MANIFEST, &bytes, &keysets),
            Err(SigsetRejection::Malformed(
                freenet_crypto::Error::UnknownTooLong { .. }
            ))
        ));
    }

    #[test]
    fn known_algorithm_at_wrong_length_is_rejected() {
        let mut bytes = raw_entry(0x0001, &[0u8; 63]);
        bytes.extend(raw_entry(0x0003, &[0u8; 4627]));
        let signer = TestSigner::new(11);
        assert!(matches!(
            verify_sigset(MANIFEST, &bytes, &test_signing::release_only(&signer)),
            Err(SigsetRejection::Malformed(
                freenet_crypto::Error::BadLength { .. }
            ))
        ));
    }

    // ---- Baked-in key sets, placeholders and fixtures. ----

    fn placeholder_markers() -> Vec<String> {
        match std::fs::read_to_string(repo_file(PLACEHOLDER_MARKER_PATH)) {
            Ok(s) => s
                .lines()
                .map(str::trim)
                .filter(|l| !l.is_empty() && !l.starts_with('#'))
                .map(str::to_owned)
                .collect(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(e) => panic!("reading the placeholder marker: {e}"),
        }
    }

    #[test]
    fn one_undecodable_keyset_leaves_the_other_usable() {
        let good = TestSigner::new(20).keyset().to_bytes();
        let decoded = decode_keysets(&[
            (TrustedKeyset::Release, b"not a key set"),
            (TrustedKeyset::Recovery, &good),
        ])
        .unwrap();
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].0, TrustedKeyset::Recovery);
        // An empty set decodes as a set, but holds no key: unusable.
        let decoded = decode_keysets(&[
            (TrustedKeyset::Release, &good),
            (TrustedKeyset::Recovery, &[]),
        ])
        .unwrap();
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].0, TrustedKeyset::Release);
        // So is a set with an Ed25519 key only.
        let ed_only = VerifyingKeySet::new(vec![
            TestSigner::new(21)
                .keyset()
                .get(AlgId::ED25519)
                .unwrap()
                .clone(),
        ])
        .unwrap()
        .to_bytes();
        let decoded = decode_keysets(&[
            (TrustedKeyset::Release, &ed_only),
            (TrustedKeyset::Recovery, &good),
        ])
        .unwrap();
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].0, TrustedKeyset::Recovery);
        assert!(
            decode_keysets(&[
                (TrustedKeyset::Release, b"x"),
                (TrustedKeyset::Recovery, b"y"),
            ])
            .is_err()
        );
    }

    #[test]
    fn baked_keysets_decode_and_hold_exactly_the_required_algorithms() {
        let decoded = production_keysets().unwrap();
        // Both must decode: the tolerant decoder would otherwise hide a broken
        // committed key set behind the other one.
        let roles: Vec<TrustedKeyset> = decoded.iter().map(|(r, _)| *r).collect();
        assert_eq!(roles, [TrustedKeyset::Release, TrustedKeyset::Recovery]);
        for (role, keys) in decoded {
            let algs: Vec<AlgId> = keys.keys().iter().map(|k| k.alg()).collect();
            assert_eq!(algs, REQUIRED.to_vec(), "{} key set", role.name());
        }
    }

    #[test]
    fn placeholder_marker_matches_the_committed_keysets() {
        // The marker lists exactly the key sets that are still the public
        // placeholders, so neither a stale marker nor a placeholder without
        // one can slip through `scripts/check-release-keys.sh`.
        let markers = placeholder_markers();
        let release_placeholder = TestSigner::from_seed(&PLACEHOLDER_RELEASE_SEED)
            .keyset()
            .to_bytes();
        let recovery_placeholder = TestSigner::from_seed(&PLACEHOLDER_RECOVERY_SEED)
            .keyset()
            .to_bytes();
        assert_eq!(
            RELEASE_KEYSET_BYTES == release_placeholder.as_slice(),
            markers.iter().any(|m| m == "release"),
            "release-keyset.bin placeholder status and the marker disagree"
        );
        assert_eq!(
            RECOVERY_KEYSET_BYTES == recovery_placeholder.as_slice(),
            markers.iter().any(|m| m == "recovery"),
            "recovery-keyset.bin placeholder status and the marker disagree"
        );
        for m in &markers {
            assert!(
                m == "release" || m == "recovery",
                "unknown placeholder marker line {m:?}"
            );
        }
    }

    #[test]
    fn placeholder_digests_in_the_release_check_match_the_seeds() {
        // `scripts/check-release-keys.sh` refuses a key set by digest as well
        // as by marker, so deleting the marker alone cannot ship a placeholder.
        // Its digests are derived here from the seeds, not from the committed
        // files, so they stay right after the real key sets replace them.
        use sha2::{Digest, Sha256};
        let script = std::fs::read_to_string(repo_file("scripts/check-release-keys.sh")).unwrap();
        for (var, seed) in [
            ("PLACEHOLDER_RELEASE_SHA256", PLACEHOLDER_RELEASE_SEED),
            ("PLACEHOLDER_RECOVERY_SHA256", PLACEHOLDER_RECOVERY_SEED),
        ] {
            let placeholder = TestSigner::from_seed(&seed).keyset().to_bytes();
            // The script's test uses these files, not the committed key sets,
            // so it keeps working after the ceremony.
            let role = if var.contains("RELEASE") {
                "release"
            } else {
                "recovery"
            };
            assert_eq!(
                std::fs::read(repo_file(&format!(
                    "scripts/testdata/release-keys/placeholder-{role}-keyset.bin"
                )))
                .unwrap(),
                placeholder,
                "scripts/testdata placeholder-{role}-keyset.bin must be the seed-derived placeholder"
            );
            let digest = Sha256::digest(&placeholder);
            let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
            assert_eq!(
                script.matches(&format!("\n{var}={hex}\n")).count(),
                1,
                "scripts/check-release-keys.sh must set {var}={hex}"
            );
        }
    }

    #[test]
    fn real_release_keyset_uses_the_existing_ed25519_release_key() {
        if placeholder_markers().iter().any(|m| m == "release") {
            return; // placeholder: derived from a public seed, checked above
        }
        let keys = VerifyingKeySet::from_bytes(RELEASE_KEYSET_BYTES).unwrap();
        assert_eq!(
            keys.get(AlgId::ED25519).unwrap().body(),
            super::super::FREENET_RELEASE_PUBKEY.as_slice(),
            "the release key set's Ed25519 key must be FREENET_RELEASE_PUBKEY"
        );
    }

    #[test]
    fn release_and_recovery_keysets_share_no_key() {
        let release = VerifyingKeySet::from_bytes(RELEASE_KEYSET_BYTES).unwrap();
        let recovery = VerifyingKeySet::from_bytes(RECOVERY_KEYSET_BYTES).unwrap();
        for alg in REQUIRED {
            assert_ne!(
                release.get(alg).unwrap().body(),
                recovery.get(alg).unwrap().body(),
                "{alg}: the recovery key set must come from a separate seed"
            );
        }
    }

    #[test]
    fn committed_fixtures_verify_under_their_keyset() {
        let keysets = production_keysets().unwrap();
        for (dir, role) in [
            ("release", TrustedKeyset::Release),
            ("recovery", TrustedKeyset::Recovery),
        ] {
            let base = repo_file(&format!(
                "crates/core/src/bin/commands/update/release-keys/fixture/{dir}"
            ));
            let manifest = std::fs::read(base.join(MANIFEST_ASSET)).unwrap();
            let sigset = std::fs::read(base.join(SIGSET_ASSET)).unwrap();
            assert_eq!(
                verify_sigset(&manifest, &sigset, &keysets).unwrap(),
                role,
                "fixture/{dir}"
            );
            // A signed fixture is a valid manifest, so it must not name any
            // asset a release ships.
            let text = String::from_utf8(manifest).unwrap();
            for line in text.lines() {
                let name = line.split_whitespace().nth(1).unwrap_or("");
                assert_eq!(
                    name, "release-signature-fixture-not-installable",
                    "fixture/{dir} must name only the non-installable fixture file"
                );
            }
        }
    }
}
