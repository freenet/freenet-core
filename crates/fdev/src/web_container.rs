//! The owner's side of the shared web container: a site's keys and how releases
//! are signed. The format and the contract's rules are in [`format`].

use std::sync::Arc;

use anyhow::Context;
use freenet_crypto::{AlgId, SignatureSet, SigningKeySet, VerifyingKeySet};
use freenet_stdlib::prelude::*;
use serde::{Deserialize, Serialize};

// The contract uses the parts that fdev does not.
#[allow(dead_code)]
pub(crate) mod format;
#[cfg(test)]
mod tests;

use format::{KEY_CHANGE_DOMAIN, KeyChange, RELEASE_DOMAIN, Site, SiteId};

/// The compiled contract, `contracts/web-container`. Committed, never built with
/// fdev: its hash is part of every site's address. See the README there.
pub(crate) const WEB_CONTAINER_WASM: &[u8] = include_bytes!("../resources/web_container.wasm");

/// The algorithms of a new key set. All of them must sign, so a forger has to
/// break all three. The two post-quantum ones rest on unrelated mathematics.
const ALGORITHMS: &[AlgId] = &[AlgId::ED25519, AlgId::ML_DSA_65, AlgId::SLH_DSA_SHA2_128S];

type Seed = [u8; 32];

/// The keys of one site, as the `[web_container]` table of a key file.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SiteKeys {
    /// The first public keys. The site's address is their hash.
    #[serde(with = "hex_keys")]
    first_keys: VerifyingKeySet,
    /// Absent once the keys were changed: see `fdev website change-keys`.
    #[serde(default, skip_serializing_if = "Option::is_none", with = "hex_seed")]
    first_seed: Option<Seed>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    changed: Option<ChangedKeys>,
}

/// The keys that replaced the first ones.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ChangedKeys {
    number: u32,
    #[serde(with = "hex_keys")]
    keys: VerifyingKeySet,
    #[serde(with = "hex_seed")]
    seed: Option<Seed>,
    /// The first keys' signatures on this change.
    #[serde(with = "hex_signatures")]
    signatures: SignatureSet,
}

impl SiteKeys {
    pub(crate) fn generate() -> anyhow::Result<Self> {
        Self::from_seed(random_seed(), ALGORITHMS)
    }

    fn from_seed(seed: Seed, algorithms: &[AlgId]) -> anyhow::Result<Self> {
        Ok(Self {
            first_keys: signing_keys(&seed, algorithms)?.verifying_keys(),
            first_seed: Some(seed),
            changed: None,
        })
    }

    pub(crate) fn site_id(&self) -> anyhow::Result<SiteId> {
        Ok(SiteId::of(&self.first_keys)?)
    }

    pub(crate) fn has_first_seed(&self) -> bool {
        self.first_seed.is_some()
    }

    /// These keys with new current ones, and without the first seed. `first` is
    /// where that seed is: `self`, or a copy from before an earlier change.
    ///
    /// The change is numbered with the time. An owner who lost the newest key file
    /// does not know the last number, and a number used twice would leave both key
    /// sets valid.
    pub(crate) fn change(&self, first: &SiteKeys, now: u32) -> anyhow::Result<Self> {
        self.change_to(first, now, random_seed(), ALGORITHMS)
    }

    fn change_to(
        &self,
        first: &SiteKeys,
        number: u32,
        seed: Seed,
        algorithms: &[AlgId],
    ) -> anyhow::Result<Self> {
        let site = self.site_id()?;
        if first.site_id()? != site {
            anyhow::bail!("the first keys given belong to another website");
        }
        let first_seed = first
            .first_seed
            .context("the first secret key is not in that file")?;
        let last = self.changed.as_ref().map_or(0, |c| c.number);
        let number = last
            .checked_add(1)
            .context("no key change numbers left")?
            .max(number);
        let keys = signing_keys(&seed, algorithms)?.verifying_keys();
        let signatures = matching_signing_keys(&first_seed, &self.first_keys)?.sign(
            KEY_CHANGE_DOMAIN,
            &KeyChange::signed_payload(&site, number, &keys),
        )?;
        Ok(Self {
            first_keys: self.first_keys.clone(),
            first_seed: None,
            changed: Some(ChangedKeys {
                number,
                keys,
                seed: Some(seed),
                signatures,
            }),
        })
    }

    /// The contract state that releases `archive`, a `.tar.xz`, as `version`.
    pub(crate) fn sign(&self, version: u64, archive: &[u8]) -> anyhow::Result<Vec<u8>> {
        let site = self.site_id()?;
        let (seed, keys) = match &self.changed {
            Some(c) => (c.seed, &c.keys),
            None => (self.first_seed, &self.first_keys),
        };
        let seed = seed.context("the key file has no secret key")?;
        let signed = encode_signed(
            &self.first_keys,
            self.changed
                .as_ref()
                .map(|c| (c.number, &c.keys, &c.signatures)),
            version,
            blake3::hash(archive).as_bytes(),
        );
        let signatures = matching_signing_keys(&seed, keys)?.sign(RELEASE_DOMAIN, &signed)?;
        let state = encode_state(signed, &signatures, archive);
        // What the contract will check, so a damaged key file fails here.
        Site::parse(&state)?.verify(&site)?;
        Ok(state)
    }
}

fn random_seed() -> Seed {
    let mut seed = [0; 32];
    rand::fill(&mut seed);
    seed
}

fn signing_keys(seed: &Seed, algorithms: &[AlgId]) -> anyhow::Result<SigningKeySet> {
    SigningKeySet::from_seed(seed, algorithms)
        .map_err(|e| anyhow::anyhow!("cannot derive signing keys: {e:?}"))
}

/// The secret half of `public`, which `seed` must produce.
fn matching_signing_keys(seed: &Seed, public: &VerifyingKeySet) -> anyhow::Result<SigningKeySet> {
    let algorithms: Vec<AlgId> = public.keys().iter().map(|k| k.alg()).collect();
    let keys = signing_keys(seed, &algorithms)?;
    if keys.verifying_keys() != *public {
        anyhow::bail!("the secret key in the key file does not match its public keys");
    }
    Ok(keys)
}

fn put(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    out.extend_from_slice(bytes);
}

/// The metadata before the release signatures, which cover it. `key_change` is its
/// number, the keys and the first keys' signatures.
fn encode_signed(
    first_keys: &VerifyingKeySet,
    key_change: Option<(u32, &VerifyingKeySet, &SignatureSet)>,
    version: u64,
    archive_hash: &[u8; 32],
) -> Vec<u8> {
    let mut out = format::MAGIC.to_vec();
    put(&mut out, &first_keys.to_bytes());
    out.extend_from_slice(&key_change.map_or(0, |(number, ..)| number).to_be_bytes());
    if let Some((_, keys, signatures)) = key_change {
        put(&mut out, &keys.to_bytes());
        put(&mut out, &signatures.to_bytes());
    }
    out.extend_from_slice(&version.to_be_bytes());
    out.extend_from_slice(archive_hash);
    out
}

fn encode_state(signed: Vec<u8>, signatures: &SignatureSet, archive: &[u8]) -> Vec<u8> {
    let mut metadata = signed;
    put(&mut metadata, &signatures.to_bytes());
    let mut state = Vec::with_capacity(16 + metadata.len() + archive.len());
    state.extend_from_slice(&(metadata.len() as u64).to_be_bytes());
    state.extend_from_slice(&metadata);
    state.extend_from_slice(&(archive.len() as u64).to_be_bytes());
    state.extend_from_slice(archive);
    state
}

/// The contract that serves `site`. Its id is the site's address.
pub(crate) fn contract(wasm: Vec<u8>, site: &SiteId) -> ContractContainer {
    ContractContainer::from(ContractWasmAPIVersion::V1(WrappedContract::new(
        Arc::new(ContractCode::from(wasm)),
        Parameters::from(site.0.to_vec()),
    )))
}

macro_rules! hex_set {
    ($module:ident, $set:ty) => {
        mod $module {
            use serde::{Deserialize, Deserializer, Serializer, de::Error};

            pub fn serialize<S: Serializer>(set: &$set, s: S) -> Result<S::Ok, S::Error> {
                s.serialize_str(&hex::encode(set.to_bytes()))
            }

            pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<$set, D::Error> {
                let bytes = hex::decode(String::deserialize(d)?).map_err(D::Error::custom)?;
                <$set>::from_bytes(&bytes).map_err(|e| D::Error::custom(format!("{e:?}")))
            }
        }
    };
}
hex_set!(hex_keys, freenet_crypto::VerifyingKeySet);
hex_set!(hex_signatures, freenet_crypto::SignatureSet);

mod hex_seed {
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub fn serialize<S: Serializer>(seed: &Option<super::Seed>, s: S) -> Result<S::Ok, S::Error> {
        match seed {
            Some(seed) => s.serialize_str(&hex::encode(seed)),
            None => s.serialize_none(),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<super::Seed>, D::Error> {
        // The message must not repeat the secret.
        hex::decode(String::deserialize(d)?)
            .ok()
            .and_then(|bytes| bytes.try_into().ok())
            .map(Some)
            .ok_or_else(|| D::Error::custom("a secret key must be 64 hex digits"))
    }
}
