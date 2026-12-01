//! The offline replay corpus.
//!
//! A bundle is everything needed to re-run conformance checks against one contract
//! away from the network: the exact WASM, the exact parameters, and the states,
//! deltas and summaries observed in the wild. It is the hinge of the development
//! loop the RFC describes — real peer traffic becomes a bundle, the bundle is
//! replayed offline with the production verifier, and a failure found there is
//! reproducible forever after as a regression test.
//!
//! It is deliberately a *different* thing from the node's internal sample store. The
//! store is tuned for bounded incremental capture; the bundle is a flat, portable,
//! self-describing file. Keeping them separate means the on-disk schema can change
//! without breaking every corpus anyone has archived.

use std::io::Read;
use std::path::Path;
use std::sync::Arc;

use bincode::Options;
use freenet_stdlib::prelude::ContractInstanceId;
use serde::de::{self, Deserializer, SeqAccess, Visitor};
use serde::{Deserialize, Serialize};

use super::generator::Corpus;
use super::verifier::Bytes;

pub const BUNDLE_SCHEMA_VERSION: u16 = 1;

/// Magic prefix so a truncated or unrelated file fails fast with a clear message
/// rather than as a confusing deserialization error deep in bincode.
const BUNDLE_MAGIC: &[u8; 8] = b"FRNTCNF1";

/// Maximum accepted encoded byte size of a conformance replay bundle.
pub const MAX_BUNDLE_BYTES: usize = 256 * 1024 * 1024;

/// Maximum number of elements permitted in any single collection field of a
/// [`ReplayBundle`]. Prevents a compact crafted bundle from triggering massive
/// host allocations via forged bincode sequence counts.
pub const MAX_BUNDLE_ENTRIES: usize = 100_000;

/// Cap on initial `Vec::with_capacity` preallocation during bundle decoding so
/// a truncated payload claiming a large sequence length cannot reserve large
/// host buffers before hitting EOF.
const MAX_VEC_PREALLOC: usize = 1024;

/// Deserializes a `Vec<u8>` via `deserialize_byte_buf` rather than serde's
/// default `deserialize_seq`. In bincode 1.3 the wire format is identical
/// (`u64` fixint length followed by raw bytes), but `deserialize_byte_buf`
/// checks `SizeLimit` BEFORE allocating whereas `deserialize_seq` allows serde
/// to preallocate up to 1 MiB on a forged length prefix before hitting EOF.
struct ByteBufSeed(Vec<u8>);

impl<'de> Deserialize<'de> for ByteBufSeed {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct ByteBufVisitor;
        impl<'de> Visitor<'de> for ByteBufVisitor {
            type Value = Vec<u8>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a byte buffer")
            }

            fn visit_bytes<E>(self, v: &[u8]) -> Result<Self::Value, E> {
                Ok(v.to_vec())
            }

            fn visit_byte_buf<E>(self, v: Vec<u8>) -> Result<Self::Value, E> {
                Ok(v)
            }
        }
        deserializer.deserialize_byte_buf(ByteBufVisitor).map(Self)
    }
}

fn deserialize_byte_vec<'de, D>(deserializer: D) -> Result<Vec<u8>, D::Error>
where
    D: Deserializer<'de>,
{
    ByteBufSeed::deserialize(deserializer).map(|b| b.0)
}

fn deserialize_opt_byte_vec<'de, D>(deserializer: D) -> Result<Option<Vec<u8>>, D::Error>
where
    D: Deserializer<'de>,
{
    Option::<ByteBufSeed>::deserialize(deserializer).map(|opt| opt.map(|b| b.0))
}

fn deserialize_bounded_vec<'de, D, T>(deserializer: D) -> Result<Vec<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    struct BoundedVecVisitor<T>(std::marker::PhantomData<T>);

    impl<'de, T: Deserialize<'de>> Visitor<'de> for BoundedVecVisitor<T> {
        type Value = Vec<T>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "a sequence of at most {MAX_BUNDLE_ENTRIES} entries")
        }

        fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
        where
            A: SeqAccess<'de>,
        {
            if let Some(hint) = seq.size_hint()
                && hint > MAX_BUNDLE_ENTRIES
            {
                return Err(de::Error::custom(format!(
                    "bundle sequence declares {hint} entries, exceeding limit of \
                     {MAX_BUNDLE_ENTRIES}"
                )));
            }
            let initial_cap = seq.size_hint().unwrap_or(0).min(MAX_VEC_PREALLOC);
            let mut out = Vec::with_capacity(initial_cap);
            while let Some(item) = seq.next_element()? {
                if out.len() >= MAX_BUNDLE_ENTRIES {
                    return Err(de::Error::custom(format!(
                        "bundle sequence exceeds limit of {MAX_BUNDLE_ENTRIES} entries"
                    )));
                }
                out.push(item);
            }
            Ok(out)
        }
    }

    deserializer.deserialize_seq(BoundedVecVisitor(std::marker::PhantomData))
}

fn deserialize_bounded_byte_vecs<'de, D>(deserializer: D) -> Result<Vec<Vec<u8>>, D::Error>
where
    D: Deserializer<'de>,
{
    deserialize_bounded_vec::<D, ByteBufSeed>(deserializer)
        .map(|items| items.into_iter().map(|b| b.0).collect())
}

fn deserialize_bounded_related<'de, D>(
    deserializer: D,
) -> Result<Vec<(ContractInstanceId, Vec<u8>)>, D::Error>
where
    D: Deserializer<'de>,
{
    deserialize_bounded_vec::<D, (ContractInstanceId, ByteBufSeed)>(deserializer)
        .map(|items| items.into_iter().map(|(id, b)| (id, b.0)).collect())
}

#[derive(Debug, thiserror::Error)]
pub enum BundleError {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("not a conformance bundle (bad magic)")]
    BadMagic,
    #[error("bundle schema {found} is not supported (this build reads {supported})")]
    UnsupportedSchema { found: u16, supported: u16 },
    #[error("decode: {0}")]
    Decode(String),
    #[error("bundle carries no contract code and none was supplied separately")]
    MissingCode,
    #[error(
        "this node's contract store has no code for the bundle's contract (looked \
         for {path}). A peer only stores contracts it hosts, so a capture replayed \
         on a different node may need the WASM supplied directly."
    )]
    NotInStore { path: String },
    #[error(
        "bundle names no contract (code_hash is absent), so the corpus cannot be \
         tied to any WASM and replaying it would check an unrelated contract"
    )]
    UnidentifiedContract,
    #[error(
        "contract code does not match the bundle: bundle names blake3:{expected}, \
         supplied code is blake3:{actual}"
    )]
    CodeMismatch { expected: String, actual: String },
}

/// One observed `base + update -> result` step.
///
/// Transitions are more valuable than loose states because they carry the context
/// that makes a delta replayable: which summary it was generated against, and what
/// the peer that produced it ended up with.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Transition {
    #[serde(deserialize_with = "deserialize_byte_vec")]
    pub base_state: Vec<u8>,
    #[serde(deserialize_with = "deserialize_opt_byte_vec")]
    pub delta: Option<Vec<u8>>,
    #[serde(deserialize_with = "deserialize_opt_byte_vec")]
    pub incoming_state: Option<Vec<u8>>,
    #[serde(deserialize_with = "deserialize_opt_byte_vec")]
    pub summary: Option<Vec<u8>>,
    #[serde(deserialize_with = "deserialize_byte_vec")]
    pub result_state: Vec<u8>,
}

/// A portable, self-describing corpus for one contract: its code, its parameters,
/// and the states, deltas, summaries and transitions observed for it.
///
/// This is the unit that moves between a peer and an offline analysis: capture on a
/// node writes one, `fdev verify-merge --bundle` reads one, and a bundle archived
/// today must still replay against a later build. That is why it carries its own
/// magic and schema version, and why it stays separate from any internal on-disk
/// sampler format, which is free to change.
///
/// Treat a bundle captured from the live network as sensitive: it contains real
/// application state, including values that are no longer current anywhere else.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayBundle {
    /// Schema of this bundle. A reader that does not recognise it refuses the file
    /// rather than guessing at field meanings.
    pub schema_version: u16,
    /// The contract's own WASM. Optional so a bundle can reference a contract by
    /// hash when the code is already available locally and shipping megabytes again
    /// would be wasteful.
    #[serde(deserialize_with = "deserialize_opt_byte_vec")]
    pub code: Option<Vec<u8>>,
    /// Identity of the WASM this corpus was observed against.
    ///
    /// `None` means the bundle names no contract, which makes it unsafe to replay: a
    /// reader supplying its own WASM has no way to tell whether that WASM is the one
    /// the states came from, and checking a corpus against the wrong contract
    /// produces findings and clean runs that mean equally little. Readers refuse it.
    pub code_hash: Option<[u8; 32]>,
    #[serde(deserialize_with = "deserialize_byte_vec")]
    pub parameters: Vec<u8>,
    pub instance: Option<ContractInstanceId>,
    #[serde(deserialize_with = "deserialize_bounded_byte_vecs")]
    pub states: Vec<Vec<u8>>,
    #[serde(deserialize_with = "deserialize_bounded_byte_vecs")]
    pub deltas: Vec<Vec<u8>>,
    #[serde(deserialize_with = "deserialize_bounded_byte_vecs")]
    pub summaries: Vec<Vec<u8>>,
    #[serde(deserialize_with = "deserialize_bounded_vec")]
    pub transitions: Vec<Transition>,
    #[serde(deserialize_with = "deserialize_bounded_related")]
    pub related: Vec<(ContractInstanceId, Vec<u8>)>,
    /// Free-form provenance: which node, which release, when. Never load-bearing.
    pub note: Option<String>,
}

impl ReplayBundle {
    pub fn new(code: Vec<u8>, parameters: Vec<u8>) -> Self {
        let code_hash = Some(*blake3::hash(&code).as_bytes());
        Self {
            schema_version: BUNDLE_SCHEMA_VERSION,
            code: Some(code),
            code_hash,
            parameters,
            instance: None,
            states: Vec::new(),
            deltas: Vec::new(),
            summaries: Vec::new(),
            transitions: Vec::new(),
            related: Vec::new(),
            note: None,
        }
    }

    /// Resolve this bundle's code from a node's contract store.
    ///
    /// A bundle names its contract by hash and deliberately does not embed the WASM,
    /// so a corpus of many contracts stays small. That makes the store lookup the
    /// weakest link in the whole capture-and-replay loop, and it has exactly one
    /// trap, which is why this lives here rather than being written out at each call
    /// site: **a store file is a versioned encoding**, forty bytes of header followed
    /// by the code, and only the code is hashed. Reading the file's bytes and hashing
    /// them can never match, and the failure is silent, because "hash does not match"
    /// is indistinguishable from "this node never hosted that contract".
    /// `ContractCode::load_versioned_from_path` is the reader that gets this right.
    pub fn resolve_code_from_store(&self, store: &Path) -> Result<Vec<u8>, BundleError> {
        let Some(hash) = self.code_hash else {
            return Err(BundleError::UnidentifiedContract);
        };
        let path = store
            .join(freenet_stdlib::prelude::CodeHash::new(hash).encode())
            .with_extension("wasm");
        if !path.exists() {
            return Err(BundleError::NotInStore {
                path: path.display().to_string(),
            });
        }
        let (code, _version) =
            freenet_stdlib::prelude::ContractCode::load_versioned_from_path(&path)
                .map_err(|e| BundleError::Decode(e.to_string()))?;

        // Hash-named is not hash-verified. The file is NAMED for the code hash, which
        // says what the store believed when it wrote it, not what the bytes are now: a
        // stale, truncated, hand-replaced or partially-written file still has the right
        // name. Executing it would attribute another contract's behaviour to this one —
        // a clean run, or worse a violation, recorded against a contract that never
        // produced any of it. `resolve_code` holds operator-supplied code to exactly
        // this check; there is no reason a store lookup should be trusted more.
        let code = code.data().to_vec();
        let actual = *blake3::hash(&code).as_bytes();
        if actual != hash {
            return Err(BundleError::CodeMismatch {
                expected: hex::encode(&hash[..8]),
                actual: hex::encode(&actual[..8]),
            });
        }
        Ok(code)
    }

    /// Return the contract code to replay this corpus against, verifying identity.
    ///
    /// This is the one place that decides "is this the contract these states came
    /// from", so no caller can forget to ask. Replaying a corpus against the wrong
    /// WASM is worse than not replaying it: it yields confident-looking findings, or
    /// a confident-looking clean run, about a contract that never produced any of
    /// the inputs.
    ///
    /// `supplied` is an operator-provided override (`fdev --wasm`), used when the
    /// bundle carries no embedded code. It is verified against `code_hash` too.
    pub fn resolve_code(&self, supplied: Option<Vec<u8>>) -> Result<Vec<u8>, BundleError> {
        let Some(expected) = self.code_hash else {
            return Err(BundleError::UnidentifiedContract);
        };
        // An operator-supplied override wins over embedded code, but is held to the
        // same identity check.
        let code = match supplied.or_else(|| self.code.clone()) {
            Some(code) => code,
            None => return Err(BundleError::MissingCode),
        };
        let actual = *blake3::hash(&code).as_bytes();
        if actual != expected {
            return Err(BundleError::CodeMismatch {
                expected: hex::encode(&expected[..8]),
                actual: hex::encode(&actual[..8]),
            });
        }
        Ok(code)
    }

    pub fn total_bytes(&self) -> usize {
        self.code.as_ref().map_or(0, Vec::len)
            + self.states.iter().map(Vec::len).sum::<usize>()
            + self.deltas.iter().map(Vec::len).sum::<usize>()
            + self.summaries.iter().map(Vec::len).sum::<usize>()
            + self
                .transitions
                .iter()
                .map(|t| {
                    t.base_state.len()
                        + t.result_state.len()
                        + t.delta.as_ref().map_or(0, Vec::len)
                        + t.incoming_state.as_ref().map_or(0, Vec::len)
                        + t.summary.as_ref().map_or(0, Vec::len)
                })
                .sum::<usize>()
    }

    /// Flatten into the material the generator works from.
    ///
    /// Transitions contribute their endpoint states too: a result state that a peer
    /// actually reached is by construction a state the contract produced, which
    /// makes it exactly the kind of input the algebraic laws are about.
    pub fn to_corpus(&self) -> Corpus {
        let mut states: Vec<Bytes> = self
            .states
            .iter()
            .map(|s| Arc::from(s.as_slice()))
            .collect();
        let mut deltas: Vec<Bytes> = self
            .deltas
            .iter()
            .map(|d| Arc::from(d.as_slice()))
            .collect();
        // Bundle-level deltas carry no record of what they were applied to, so they
        // get no base and are never paired for permutation checks.
        let mut delta_bases: Vec<Option<Bytes>> = vec![None; deltas.len()];
        let mut summaries: Vec<Bytes> = self
            .summaries
            .iter()
            .map(|s| Arc::from(s.as_slice()))
            .collect();
        let mut steps: Vec<(Bytes, Bytes)> = Vec::with_capacity(self.transitions.len());

        for transition in &self.transitions {
            states.push(Arc::from(transition.base_state.as_slice()));
            states.push(Arc::from(transition.result_state.as_slice()));
            // The ORDERED step, kept alongside the two loose states. Only this
            // carries the fact that `result` was reached from `base`, which is what
            // `TransitionPathAgreement` is a law about; the loose states alone
            // cannot support the question.
            steps.push((
                Arc::from(transition.base_state.as_slice()),
                Arc::from(transition.result_state.as_slice()),
            ));
            if let Some(state) = &transition.incoming_state {
                states.push(Arc::from(state.as_slice()));
            }
            if let Some(delta) = &transition.delta {
                deltas.push(Arc::from(delta.as_slice()));
                // A transition records the state this delta was actually applied to.
                delta_bases.push(Some(Arc::from(transition.base_state.as_slice())));
            }
            if let Some(summary) = &transition.summary {
                summaries.push(Arc::from(summary.as_slice()));
            }
        }

        let related = self
            .related
            .iter()
            .map(|(id, state)| {
                (
                    *id,
                    Some(freenet_stdlib::prelude::State::from(state.clone())),
                )
            })
            .collect::<std::collections::HashMap<_, _>>();

        Corpus {
            delta_bases,
            states,
            deltas,
            summaries,
            transitions: steps,
            related: freenet_stdlib::prelude::RelatedContracts::from(related),
        }
        .deduplicated()
    }

    pub fn encode(&self) -> Result<Vec<u8>, BundleError> {
        let mut out = Vec::with_capacity(self.total_bytes() + 64);
        out.extend_from_slice(BUNDLE_MAGIC);
        out.extend_from_slice(&self.schema_version.to_le_bytes());
        let body = bincode::serialize(self).map_err(|e| BundleError::Decode(e.to_string()))?;
        out.extend_from_slice(&body);
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, BundleError> {
        Self::decode_with_limit(bytes, MAX_BUNDLE_BYTES)
    }

    fn decode_with_limit(bytes: &[u8], max_bytes: usize) -> Result<Self, BundleError> {
        if bytes.len() > max_bytes {
            return Err(BundleError::Decode(format!(
                "bundle of {} bytes exceeds limit of {max_bytes} bytes",
                bytes.len()
            )));
        }
        if bytes.len() < BUNDLE_MAGIC.len() + 2 || &bytes[..BUNDLE_MAGIC.len()] != BUNDLE_MAGIC {
            return Err(BundleError::BadMagic);
        }
        let version = u16::from_le_bytes([bytes[8], bytes[9]]);
        if version != BUNDLE_SCHEMA_VERSION {
            return Err(BundleError::UnsupportedSchema {
                found: version,
                supported: BUNDLE_SCHEMA_VERSION,
            });
        }
        let body = &bytes[10..];
        let options = bincode::DefaultOptions::new()
            .with_fixint_encoding()
            .allow_trailing_bytes()
            .with_limit(body.len() as u64);
        let mut deserializer = bincode::Deserializer::from_slice(body, options);
        Self::deserialize(&mut deserializer).map_err(|e| BundleError::Decode(e.to_string()))
    }

    /// Write the bundle, replacing any existing one atomically.
    ///
    /// A plain `write` truncates the destination before the replacement is durable,
    /// so a crash or power loss mid-write destroys the accumulated corpus and the
    /// next startup finds a partial file it cannot read. That is a poor trade for a
    /// capture whose entire value is that it accumulates over hours: it is written
    /// repeatedly and read once. Write beside it and rename over it instead, which is
    /// atomic on the same filesystem, so a reader sees either the old bundle or the
    /// new one and never a half-written one.
    pub fn write_to(&self, path: &Path) -> Result<(), BundleError> {
        let bytes = self.encode()?;
        let temporary = path.with_extension("bundle.tmp");
        std::fs::write(&temporary, bytes)?;
        // Best effort: if the rename fails, remove the temporary rather than leaving
        // litter beside the corpus for the next reader to puzzle over.
        if let Err(err) = std::fs::rename(&temporary, path) {
            drop(std::fs::remove_file(&temporary));
            return Err(err.into());
        }
        Ok(())
    }

    pub fn read_from(path: &Path) -> Result<Self, BundleError> {
        Self::read_from_with_limit(path, MAX_BUNDLE_BYTES)
    }

    fn read_from_with_limit(path: &Path, max_bytes: usize) -> Result<Self, BundleError> {
        let file = std::fs::File::open(path)?;
        // Reject obviously oversized regular files in O(1) memory before
        // reading, while keeping `.take(max_bytes + 1)` below as defense
        // against TOCTOU growth or non-regular files.
        let meta = file.metadata()?;
        if meta.is_file() && meta.len() > max_bytes as u64 {
            return Err(BundleError::Decode(format!(
                "bundle file of {} bytes exceeds limit of {max_bytes} bytes",
                meta.len()
            )));
        }
        let mut buf = Vec::new();
        file.take((max_bytes as u64).saturating_add(1))
            .read_to_end(&mut buf)?;
        Self::decode_with_limit(&buf, max_bytes)
    }
}

#[cfg(test)]
mod store_identity_tests {
    use super::*;

    /// A store lookup must verify the bytes, not trust the filename.
    ///
    /// The file is NAMED for a code hash, which records what the store believed when
    /// it wrote it, not what the bytes are now. A stale, truncated, hand-replaced or
    /// half-written file keeps the right name. Executing it would attribute another
    /// contract's behaviour to this one — and since shadow mode's whole output is
    /// "this contract did or did not obey the merge laws", that is a route to
    /// recording a violation against a contract that produced none of it.
    ///
    /// Built by writing real code under the WRONG hash-derived name, which is exactly
    /// the shape a corrupted or swapped store file takes.
    #[test]
    fn a_store_file_whose_bytes_do_not_match_its_name_is_refused() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let real = b"the bytes actually on disk".to_vec();
        let claimed = *blake3::hash(b"a completely different contract").as_bytes();

        // Versioned encoding: the reader expects a header before the code, so go
        // through the stdlib writer rather than inventing the layout here.
        let code = freenet_stdlib::prelude::ContractCode::from(real);
        let path = dir
            .path()
            .join(freenet_stdlib::prelude::CodeHash::new(claimed).encode())
            .with_extension("wasm");
        let versioned = code
            .to_bytes_versioned(freenet_stdlib::prelude::APIVersion::Version0_0_1)
            .expect("versioned encoding");
        std::fs::write(&path, versioned).expect("write versioned code");

        let bundle = ReplayBundle {
            schema_version: BUNDLE_SCHEMA_VERSION,
            code: None,
            code_hash: Some(claimed),
            parameters: Vec::new(),
            instance: None,
            states: Vec::new(),
            deltas: Vec::new(),
            summaries: Vec::new(),
            transitions: Vec::new(),
            related: Vec::new(),
            note: None,
        };

        match bundle.resolve_code_from_store(dir.path()) {
            Err(BundleError::CodeMismatch { .. }) => {}
            other => panic!(
                "a store file whose contents do not hash to its name was accepted: \
                 {other:?}"
            ),
        }
    }

    #[test]
    fn decode_rejects_oversized_bundle_and_forged_length_prefixes() {
        let mut bundle = ReplayBundle::new(vec![1, 2, 3, 4], vec![5, 6]);
        bundle.states = vec![vec![7, 8]];
        bundle.deltas = vec![vec![9]];
        bundle.summaries = vec![vec![10]];
        bundle.transitions = vec![Transition {
            base_state: vec![11],
            delta: Some(vec![12]),
            incoming_state: Some(vec![13]),
            summary: Some(vec![14]),
            result_state: vec![15],
        }];
        bundle.related = vec![(ContractInstanceId::new([42u8; 32]), vec![16, 17])];
        let encoded = bundle.encode().expect("encode");
        assert_eq!(ReplayBundle::decode(&encoded).expect("roundtrip"), bundle);

        // Rejects buffers exceeding the byte limit before decoding.
        assert!(matches!(
            ReplayBundle::decode_with_limit(&encoded, encoded.len() - 1),
            Err(BundleError::Decode(_))
        ));

        // Forged code length prefix (u64::MAX) in a tiny buffer must hit
        // bincode's SizeLimit BEFORE allocating (not post-allocation EOF).
        let mut forged_code = Vec::new();
        forged_code.extend_from_slice(BUNDLE_MAGIC);
        forged_code.extend_from_slice(&BUNDLE_SCHEMA_VERSION.to_le_bytes());
        forged_code.extend_from_slice(&BUNDLE_SCHEMA_VERSION.to_le_bytes()); // schema_version field
        forged_code.push(1u8); // code: Some(...)
        forged_code.extend_from_slice(&u64::MAX.to_le_bytes()); // forged Vec<u8> len
        match ReplayBundle::decode(&forged_code) {
            Err(BundleError::Decode(msg)) => {
                assert!(
                    msg.to_ascii_lowercase().contains("size limit"),
                    "expected SizeLimit before allocation, got: {msg}"
                );
            }
            other => panic!("expected Decode(SizeLimit), got: {other:?}"),
        }

        // Forged parameters length prefix (u64::MAX) must also hit SizeLimit.
        let mut forged_params = Vec::new();
        forged_params.extend_from_slice(BUNDLE_MAGIC);
        forged_params.extend_from_slice(&BUNDLE_SCHEMA_VERSION.to_le_bytes());
        forged_params.extend_from_slice(&BUNDLE_SCHEMA_VERSION.to_le_bytes());
        forged_params.push(0u8); // code: None
        forged_params.push(0u8); // code_hash: None
        forged_params.extend_from_slice(&u64::MAX.to_le_bytes()); // forged parameters len
        match ReplayBundle::decode(&forged_params) {
            Err(BundleError::Decode(msg)) => {
                assert!(
                    msg.to_ascii_lowercase().contains("size limit"),
                    "expected SizeLimit on parameters, got: {msg}"
                );
            }
            other => panic!("expected Decode(SizeLimit), got: {other:?}"),
        }

        // Forged states sequence count exceeding MAX_BUNDLE_ENTRIES must be
        // refused by `deserialize_bounded_vec` before allocating.
        let mut forged_states = Vec::new();
        forged_states.extend_from_slice(BUNDLE_MAGIC);
        forged_states.extend_from_slice(&BUNDLE_SCHEMA_VERSION.to_le_bytes());
        forged_states.extend_from_slice(&BUNDLE_SCHEMA_VERSION.to_le_bytes()); // schema_version
        forged_states.push(0u8); // code: None
        forged_states.push(0u8); // code_hash: None
        forged_states.extend_from_slice(&0u64.to_le_bytes()); // parameters: []
        forged_states.push(0u8); // instance: None
        forged_states.extend_from_slice(&(MAX_BUNDLE_ENTRIES as u64 + 1).to_le_bytes()); // states len
        match ReplayBundle::decode(&forged_states) {
            Err(BundleError::Decode(msg)) => {
                assert!(
                    msg.contains("exceeding limit"),
                    "expected bounded-vec refusal, got: {msg}"
                );
            }
            other => panic!("expected Decode error, got: {other:?}"),
        }

        // write_to + read_from roundtrip and oversized-file rejection.
        let dir = tempfile::TempDir::new().expect("tempdir");
        let path = dir.path().join("corpus.bundle");
        bundle.write_to(&path).expect("write_to");
        assert_eq!(ReplayBundle::read_from(&path).expect("read_from"), bundle);
        assert!(matches!(
            ReplayBundle::read_from_with_limit(&path, encoded.len() - 1),
            Err(BundleError::Decode(msg)) if msg.contains("exceeds limit")
        ));
    }
}
