//! Portable, encrypted-at-rest export/import of delegate secrets (P3 of
//! #4381, closes #4035).
//!
//! This module produces a single self-describing bundle file from the secrets
//! a node holds for a given [`SecretScope`], and re-places those secrets on
//! another node. The primary use case is the hosted → self-host migration: a
//! user who tried Freenet through a hosted gateway downloads their per-user
//! delegate secrets and re-imports them into their own single-user peer. It
//! also serves the normal-node backup/restore case via the [`SecretScope::Local`]
//! path (#4035's original framing).
//!
//! # Bundle format
//!
//! The on-disk bundle is a flat byte string:
//!
//! ```text
//! [MAGIC "FNSX" (4B)]
//! [bundle_format_version u8]   // BUNDLE_FORMAT_V1
//! [kdf_id u8]                  // KdfId: 1 = Argon2id(passphrase), 2 = token-HKDF
//! [salt (16B)]                 // random; Argon2id salt (also stored for token-HKDF for uniformity)
//! [nonce (24B)]                // random XChaCha20-Poly1305 nonce
//! [AEAD ciphertext + 16B tag]  // XChaCha20-Poly1305 over the CBOR payload
//! ```
//!
//! The header (everything before the AEAD ciphertext) is bound as additional
//! authenticated data (AAD), so a tampered version / kdf-id / salt / nonce
//! causes a clean authentication failure rather than a confusing downstream
//! parse error.
//!
//! The AEAD plaintext is the CBOR serialization of [`BundlePayload`]: a
//! versioned list of `{delegate_key, code_hash, secret_hash, plaintext}`
//! entries plus light metadata. CBOR is used (over bincode) because the bundle
//! is a durable, cross-version artifact: a self-describing, schema-evolvable
//! encoding is the right call for something users keep on a USB stick for
//! months.
//!
//! # Key derivation
//!
//! - `--passphrase`: 32-byte key = Argon2id(passphrase, salt) with the default
//!   OWASP-ish parameters from the `argon2` crate. The random per-bundle salt
//!   means the same passphrase produces a different key (and different bytes)
//!   every export.
//! - `--use-token-key`: 32-byte key = HKDF-SHA256 over the user token with a
//!   distinct domain string. This lets a hosted user who only has their opaque
//!   token (not a separately-chosen passphrase) still encrypt/decrypt the
//!   bundle. The token is the same secret that derives their per-user DEK, so
//!   this adds no new trust assumption.
//!
//! # Security
//!
//! - The bundle at rest is ALWAYS encrypted; this module never writes a
//!   plaintext secret to disk. Plaintext lives only in `Zeroizing` buffers in
//!   memory during the operation.
//! - **Operator-sees-plaintext-during-export is inherent.** Building the bundle
//!   requires the node to decrypt each secret (it can, by construction — it
//!   holds the scope DEK). The hosted operator therefore observes plaintext in
//!   process memory for the duration of an export. This is the same disclosure
//!   the hosted model already has (the node runs the delegate), and is
//!   documented in the CLI help. A user who wants zero operator exposure should
//!   self-host from the start.

use std::io::Write as _;

use argon2::Argon2;
use chacha20poly1305::{
    AeadCore, XChaCha20Poly1305, XNonce,
    aead::{Aead, OsRng, Payload, rand_core::RngCore},
};
use freenet_stdlib::prelude::{CodeHash, DelegateKey};
use hkdf::Hkdf;
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use zeroize::{Zeroize, Zeroizing};

use super::secrets_store::{ExportSecretEntry, SecretScope, SecretsStore, UserSecretContext};

mod key_list;
use key_list::Collision;

/// File magic. Lets `import` reject an obviously-wrong file (a truncated
/// download, a different format) before attempting any crypto.
const MAGIC: &[u8; 4] = b"FNSX";

/// Bundle wire-format version. Bump on any change to the header layout or the
/// CBOR schema that isn't backward-compatible.
const BUNDLE_FORMAT_V1: u8 = 1;

/// Length of the random salt stored in the header.
const SALT_LEN: usize = 16;

/// Header length: MAGIC(4) + version(1) + kdf_id(1) + salt(16) + nonce(24).
const HEADER_LEN: usize = 4 + 1 + 1 + SALT_LEN + 24;

/// HKDF domain string for the token-derived bundle key. Distinct from the
/// per-user DEK domain (`freenet-user-dek` in `secrets_store`) so the bundle
/// key and the storage DEK are independent even though both derive from the
/// same token.
const TOKEN_BUNDLE_HKDF_INFO: &[u8] = b"freenet-secret-bundle-token-v1";

/// Upper bound on the number of secrets a single [`export_bundle`] call will
/// gather, checked BEFORE any secret is read/decrypted.
///
/// This is a defense-in-depth cap on the worst-case work of one export — even
/// though the hosted path now runs the export off the contract loop (see
/// `RuntimePool::export_user_secrets`), an unbounded enumerate+decrypt is still
/// CPU/IO the node shouldn't be coerced into doing without limit by an
/// authenticated token-holder (the hosted-export DoS surface of #4381 P5).
///
/// 10,000 is deliberately far above any legitimate per-user delegate-secret
/// set: a hosted user accumulates a handful of secrets per delegate they
/// interact with, so a real export is tens to low-hundreds of entries. A user
/// who genuinely exceeds this is not a normal hosted user, and the request is
/// rejected (HTTP 413) rather than silently truncated, so no data is lost — the
/// limit can be raised by an operator follow-up if a real workload ever needs
/// it.
pub const MAX_EXPORT_SECRET_COUNT: usize = 10_000;

/// Upper bound on the cumulative DECRYPTED plaintext bytes a single
/// [`export_bundle`] call will gather, checked incrementally as secrets are
/// read so the loop bails early instead of buffering an unbounded amount of
/// plaintext in memory.
///
/// 256 MiB is far above any legitimate per-user secret payload (delegate
/// secrets are keys/tokens/small blobs, kilobytes each), but bounds the
/// in-memory `Zeroizing` plaintext buffers and the resulting bundle so a
/// single export cannot be used to exhaust node memory. Like the count cap,
/// exceeding it is a hard 413, never a silent truncation.
pub const MAX_EXPORT_TOTAL_PLAINTEXT_BYTES: usize = 256 * 1024 * 1024;

/// Which key-derivation function produced the bundle key. Recorded in the
/// header so `import` derives the matching key without the user having to
/// re-specify the method.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum KdfId {
    /// Argon2id over a user passphrase + the header salt.
    Argon2idPassphrase = 1,
    /// HKDF-SHA256 over the opaque user token.
    TokenHkdf = 2,
}

impl KdfId {
    fn from_byte(b: u8) -> Result<Self, ExportError> {
        match b {
            1 => Ok(KdfId::Argon2idPassphrase),
            2 => Ok(KdfId::TokenHkdf),
            other => Err(ExportError::UnknownKdf(other)),
        }
    }
}

/// The secret material a bundle key can be derived from. The caller picks one;
/// `import` must present the SAME one the bundle was created with (the header
/// records which KDF, but the secret itself is never stored).
pub enum BundleKeyMaterial<'a> {
    /// A user-chosen passphrase (Argon2id-stretched).
    Passphrase(&'a [u8]),
    /// The opaque per-user token (HKDF-derived). Same secret used for the
    /// per-user storage DEK.
    Token(&'a [u8]),
}

impl BundleKeyMaterial<'_> {
    fn kdf_id(&self) -> KdfId {
        match self {
            BundleKeyMaterial::Passphrase(_) => KdfId::Argon2idPassphrase,
            BundleKeyMaterial::Token(_) => KdfId::TokenHkdf,
        }
    }
}

/// One secret in the bundle. `delegate_key` + `code_hash` reconstruct the
/// [`DelegateKey`] on import; `secret_hash` is the on-disk `bs58`-encoded name.
///
/// The byte vectors serialize as CBOR arrays (not byte strings) — a minor size
/// overhead avoided by `serde_bytes`, which we deliberately do NOT add as a
/// dependency: a backup artifact's correctness and self-description matter far
/// more than a few bytes of CBOR framing.
///
/// `plaintext` is the only secret field. A manual [`Drop`] wipes it via
/// [`Zeroize::zeroize`] so the in-memory copies this struct holds — both the
/// payload `seal_bundle` builds on export and the payload `open_bundle`
/// deserializes on import — are scrubbed when dropped, matching the module's
/// "plaintext lives only in zeroizing buffers" guarantee. (`Zeroizing<Vec<u8>>`
/// would be cleaner but does not implement serde's `Serialize`/`Deserialize`,
/// so we keep a plain `Vec<u8>` for the wire and wipe it on drop instead.)
#[derive(Serialize, Deserialize)]
struct BundleEntry {
    delegate_key: Vec<u8>,
    code_hash: Vec<u8>,
    secret_hash: Vec<u8>,
    plaintext: Vec<u8>,
}

impl Drop for BundleEntry {
    fn drop(&mut self) {
        // Only the plaintext is secret; the key/hash fields are public
        // identifiers, so wiping `plaintext` alone is sufficient. Dropping a
        // `Vec<BundleEntry>` drops each entry, so wiping here covers the whole
        // `BundlePayload.entries` vector without a separate `Drop` on the payload.
        self.plaintext.zeroize();
    }
}

/// The CBOR-serialized, then encrypted, body of a bundle.
#[derive(Serialize, Deserialize)]
struct BundlePayload {
    /// Schema version of the CBOR payload (independent of the on-disk header
    /// version). Bump when the entry shape changes.
    schema_version: u32,
    /// Human-readable note on what scope produced the bundle ("local" or
    /// "user"). Informational; import does not depend on it.
    source_scope: String,
    /// Unix seconds at export time. Informational.
    created_unix_secs: u64,
    entries: Vec<BundleEntry>,
}

const PAYLOAD_SCHEMA_V1: u32 = 1;

#[derive(Debug, thiserror::Error)]
pub enum ExportError {
    /// The export would gather more than [`MAX_EXPORT_SECRET_COUNT`] secrets or
    /// more than [`MAX_EXPORT_TOTAL_PLAINTEXT_BYTES`] of decrypted plaintext.
    /// Distinct from the other variants so the hosted-export HTTP layer can map
    /// it to a 413 (Payload Too Large) rather than a generic 500. The `limit`
    /// and `actual` are non-secret sizes (counts/bytes), safe to surface.
    #[error("export too large: {what} {actual} exceeds limit {limit}")]
    TooLarge {
        what: &'static str,
        actual: usize,
        limit: usize,
    },
    #[error("secrets store error: {0}")]
    Store(#[from] super::secrets_store::SecretStoreError),
    #[error("runtime error: {0}")]
    Runtime(String),
    #[error("CBOR serialization error: {0}")]
    CborSer(String),
    #[error("CBOR deserialization error: {0}")]
    CborDe(String),
    #[error("argon2 key derivation failed: {0}")]
    Argon2(String),
    /// The AEAD `encrypt` call failed while SEALING a bundle. Distinct from
    /// [`Self::AuthFailed`] (a DECRYPT/authentication failure) so an export-side
    /// error isn't misreported as "wrong passphrase". In practice this only
    /// fires on absurd input sizes; it is not reachable for normal bundles.
    #[error("bundle encryption failed")]
    EncryptFailed,
    #[error("bundle authentication failed: wrong passphrase/token or corrupt bundle")]
    AuthFailed,
    #[error("not a freenet secrets bundle (bad magic)")]
    BadMagic,
    #[error("unsupported bundle format version {0}")]
    UnsupportedVersion(u8),
    #[error("unknown KDF id {0} in bundle header")]
    UnknownKdf(u8),
    #[error("bundle truncated: {0}")]
    Truncated(&'static str),
    #[error("bundle entry has malformed {field} length {len} (expected {expected})")]
    BadEntryField {
        field: &'static str,
        len: usize,
        expected: usize,
    },
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

/// Outcome of an import: per-entry placed/skipped accounting.
#[derive(Default, PartialEq, Eq)]
pub struct ImportReport {
    /// Secrets newly written (or overwritten, when `overwrite` was set),
    /// counting a list that was combined with the bundle's.
    pub imported: usize,
    /// Secrets skipped because a value already existed and `overwrite` was
    /// false. Each is `(delegate_bs58, secret_bs58)`.
    pub skipped: Vec<(String, String)>,
}

impl std::fmt::Debug for ImportReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self { imported, skipped } = self;
        f.debug_struct("ImportReport")
            .field("imported", imported)
            .field(
                "skipped",
                &crate::util::bounded_debug::SliceCount(skipped.len()),
            )
            .finish()
    }
}

/// Derive the 32-byte bundle key from the chosen secret material + salt,
/// returning it in a `Zeroizing` buffer.
fn derive_bundle_key(
    material: &BundleKeyMaterial<'_>,
    salt: &[u8; SALT_LEN],
) -> Result<Zeroizing<[u8; 32]>, ExportError> {
    let mut key = Zeroizing::new([0u8; 32]);
    match material {
        BundleKeyMaterial::Passphrase(pass) => {
            // Default Argon2id params from the crate (m=19456 KiB, t=2, p=1 as
            // of argon2 0.5 — OWASP's recommended floor). `hash_password_into`
            // is the low-level "give me raw bytes" API; we are not producing a
            // PHC string.
            Argon2::default()
                .hash_password_into(pass, salt, key.as_mut_slice())
                .map_err(|e| ExportError::Argon2(e.to_string()))?;
        }
        BundleKeyMaterial::Token(token) => {
            // Token path: HKDF-SHA256 with the salt as HKDF salt and a distinct
            // domain string as info. Argon2 stretching is unnecessary here —
            // the token is already a high-entropy 32-byte-equivalent secret,
            // not a low-entropy human passphrase.
            let hk = Hkdf::<Sha256>::new(Some(salt.as_slice()), token);
            hk.expand(TOKEN_BUNDLE_HKDF_INFO, key.as_mut_slice())
                .expect("HKDF expand with 32-byte OKM never fails for SHA-256");
        }
    }
    Ok(key)
}

/// Serialize + encrypt `entries` into a complete bundle byte string.
///
/// Pure function over already-decrypted entries — this is the unit-testable
/// core, independent of any `SecretsStore`.
fn seal_bundle(
    entries: &[ExportSecretEntry],
    source_scope: &str,
    material: &BundleKeyMaterial<'_>,
) -> Result<Vec<u8>, ExportError> {
    let payload = BundlePayload {
        schema_version: PAYLOAD_SCHEMA_V1,
        source_scope: source_scope.to_string(),
        created_unix_secs: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0),
        entries: entries
            .iter()
            .map(|e| BundleEntry {
                delegate_key: e.delegate_key.bytes().to_vec(),
                code_hash: e.delegate_key.code_hash().as_ref().to_vec(),
                secret_hash: e.secret_hash.to_vec(),
                plaintext: e.plaintext.to_vec(),
            })
            .collect(),
    };
    seal_payload(&payload, material)
}

/// Serialize + encrypt an already-built [`BundlePayload`] into a complete bundle
/// byte string. Split out from [`seal_bundle`] so tests can seal a hand-crafted
/// payload (e.g. one with a deliberately malformed entry) through the exact same
/// crypto path a real export uses.
fn seal_payload(
    payload: &BundlePayload,
    material: &BundleKeyMaterial<'_>,
) -> Result<Vec<u8>, ExportError> {
    // CBOR-serialize into a Zeroizing buffer (it holds plaintext secrets).
    let mut plaintext = Zeroizing::new(Vec::new());
    ciborium::ser::into_writer(payload, &mut *plaintext)
        .map_err(|e| ExportError::CborSer(e.to_string()))?;

    // Random salt + nonce per bundle.
    // OsRng (not GlobalRng) is the documented exception for cryptographic
    // material; see `.claude/rules/code-style.md`.
    let mut salt = [0u8; SALT_LEN];
    OsRng.fill_bytes(&mut salt);
    let nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);

    let kdf_id = material.kdf_id();
    let key = derive_bundle_key(material, &salt)?;
    let cipher = <XChaCha20Poly1305 as chacha20poly1305::KeyInit>::new(key.as_slice().into());

    // Assemble the header first; it is bound as AAD so the version / kdf / salt
    // / nonce can't be swapped without tripping authentication.
    let mut out = Vec::with_capacity(HEADER_LEN + plaintext.len() + 16);
    out.extend_from_slice(MAGIC);
    out.push(BUNDLE_FORMAT_V1);
    out.push(kdf_id as u8);
    out.extend_from_slice(&salt);
    out.extend_from_slice(nonce.as_slice());
    debug_assert_eq!(out.len(), HEADER_LEN);

    let aad = out.clone(); // the header bytes written so far
    let ciphertext = cipher
        .encrypt(
            &nonce,
            Payload {
                msg: plaintext.as_slice(),
                aad: &aad,
            },
        )
        .map_err(|_| {
            // Encryption only fails on absurd input sizes (not reachable for a
            // real bundle). Report it as an export-side encrypt failure, NOT
            // AuthFailed — the latter reads as "wrong passphrase" on decrypt.
            ExportError::EncryptFailed
        })?;
    out.extend_from_slice(&ciphertext);
    Ok(out)
}

/// Decrypt + parse a bundle byte string back into its payload. Pure function —
/// the unit-testable inverse of [`seal_bundle`].
fn open_bundle(
    bundle: &[u8],
    material: &BundleKeyMaterial<'_>,
) -> Result<BundlePayload, ExportError> {
    if bundle.len() < HEADER_LEN {
        return Err(ExportError::Truncated("shorter than header"));
    }
    if &bundle[0..4] != MAGIC {
        return Err(ExportError::BadMagic);
    }
    let version = bundle[4];
    if version != BUNDLE_FORMAT_V1 {
        return Err(ExportError::UnsupportedVersion(version));
    }
    let kdf_id = KdfId::from_byte(bundle[5])?;
    // The header records which KDF was used; the caller must present matching
    // material. If they don't, key derivation still runs but AEAD auth fails —
    // a clean `AuthFailed`, not a panic.
    if kdf_id != material.kdf_id() {
        return Err(ExportError::AuthFailed);
    }
    let mut salt = [0u8; SALT_LEN];
    salt.copy_from_slice(&bundle[6..6 + SALT_LEN]);
    let nonce_start = 6 + SALT_LEN;
    let nonce = XNonce::from_slice(&bundle[nonce_start..nonce_start + 24]);
    let aad = &bundle[..HEADER_LEN];
    let ciphertext = &bundle[HEADER_LEN..];

    let key = derive_bundle_key(material, &salt)?;
    let cipher = <XChaCha20Poly1305 as chacha20poly1305::KeyInit>::new(key.as_slice().into());
    let plaintext = cipher
        .decrypt(
            nonce,
            Payload {
                msg: ciphertext,
                aad,
            },
        )
        .map(Zeroizing::new)
        .map_err(|_| ExportError::AuthFailed)?;

    let payload: BundlePayload = ciborium::de::from_reader(plaintext.as_slice())
        .map_err(|e| ExportError::CborDe(e.to_string()))?;
    Ok(payload)
}

/// Export every secret under `scope` from `store` into an encrypted bundle.
///
/// `scope` selects what to gather:
/// - [`SecretScope::Local`] — all single-user (normal-node) secrets.
/// - [`SecretScope::User`] — all per-user secrets for one hosted user. Build
///   the scope from the user's token via [`UserSecretContext::from_token`] and
///   pass `ctx.scope()`.
///
/// The bundle is encrypted under `material`. Returns the bundle bytes; the
/// caller writes them to a file (or stdout). Plaintext secrets exist only in
/// the in-memory `Zeroizing` buffers gathered here.
pub fn export_bundle(
    store: &SecretsStore,
    scope: SecretScope<'_>,
    material: &BundleKeyMaterial<'_>,
) -> Result<Vec<u8>, ExportError> {
    export_bundle_with_limits(
        store,
        scope,
        material,
        MAX_EXPORT_SECRET_COUNT,
        MAX_EXPORT_TOTAL_PLAINTEXT_BYTES,
    )
}

/// [`export_bundle`] with the per-user bound made explicit, so tests can
/// exercise the cap at small limits deterministically (the public entry point
/// passes the production [`MAX_EXPORT_SECRET_COUNT`] /
/// [`MAX_EXPORT_TOTAL_PLAINTEXT_BYTES`]).
fn export_bundle_with_limits(
    store: &SecretsStore,
    scope: SecretScope<'_>,
    material: &BundleKeyMaterial<'_>,
    max_count: usize,
    max_total_bytes: usize,
) -> Result<Vec<u8>, ExportError> {
    let scope_label = match &scope {
        SecretScope::Local => "local",
        SecretScope::User { .. } => "user",
    };

    // Defense-in-depth bound (#4381 P5): reject an over-large export so an
    // authenticated token-holder cannot coerce the node into unbounded crypto/IO
    // or memory. BOTH checks happen BEFORE/DURING the heavy work, never after:
    //   - The count check STREAMS the on-disk walk and stops the instant it has
    //     seen max_count + 1 entries (no full traversal, no allocation of the
    //     attacker-controlled entry list) — see `scope_count_exceeds`.
    //   - The byte check is enforced INCREMENTALLY inside
    //     `export_scope_entries_bounded`, which aborts the decrypt loop the
    //     instant the running plaintext total crosses the cap and drops the
    //     partial buffer — so a user under the count cap but with huge secrets
    //     never gets multi-GiB decrypted+buffered before the rejection.
    // Both are hard rejections (never silent truncation), so no user data is
    // lost — the caller surfaces a 413 and an operator can raise the limit if a
    // real workload ever needs it. A disk I/O failure during the count
    // propagates (fail-loud) rather than passing the cap on a partial walk.
    if store.scope_count_exceeds(&scope, max_count)? {
        return Err(ExportError::TooLarge {
            what: "secret count",
            // The streaming count stops at max_count + 1, so we report that as a
            // lower bound on the true (over-cap) count rather than a full count.
            actual: max_count + 1,
            limit: max_count,
        });
    }

    // The gather re-enforces BOTH caps incrementally (the count cap here is the
    // AUTHORITATIVE one — the pre-check above is only an early-out, and a
    // concurrent store_secret can push the scope over the cap between the two,
    // a TOCTOU the gather closes). See `export_scope_entries_bounded`.
    let entries = store
        .export_scope_entries_bounded(scope, max_count, max_total_bytes)
        .map_err(|e| match e {
            super::secrets_store::ExportScopeError::Store(store_err) => {
                ExportError::Store(store_err)
            }
            super::secrets_store::ExportScopeError::TooLarge { actual, limit } => {
                ExportError::TooLarge {
                    what: "total plaintext bytes",
                    actual,
                    limit,
                }
            }
            super::secrets_store::ExportScopeError::CountTooLarge { actual, limit } => {
                ExportError::TooLarge {
                    what: "secret count",
                    actual,
                    limit,
                }
            }
        })?;

    seal_bundle(&entries, scope_label, material)
}

/// Import every secret from `bundle` into `store` at the chosen `target_scope`.
///
/// The bundle is decrypted with `material` (which must match what it was
/// created with). Each entry is placed at its original `(DelegateKey,
/// secret_hash)`. `overwrite` controls collision handling: when false, an entry
/// whose secret already exists is left untouched and recorded in
/// [`ImportReport::skipped`]; when true, it is overwritten (the prior value is
/// snapshotted first).
///
/// The exception is a delegate's own list of what it holds, as River and Delta
/// keep (see [`key_list`]): when both sides have one, the two are combined
/// whatever `overwrite` says. Keeping
/// either side's list whole would leave the other side's secrets stored but
/// invisible to the app. A stored list in a form this node does not know cannot
/// be combined and follows `overwrite`.
///
/// Atomicity is limited to the DECRYPT phase: [`open_bundle`] is all-or-nothing,
/// so a wrong passphrase/token or a corrupt bundle fails before ANY write. The
/// per-entry WRITE loop is NOT transactional — if entry K fails to write,
/// entries `0..K` are already committed. Re-running the same import is safe:
/// entries are idempotent by their `(delegate, secret_hash)` key (an
/// already-present secret is skipped, or with `--overwrite` re-written to the
/// same value), so a retry converges without duplicating or corrupting state.
pub fn import_bundle(
    store: &mut SecretsStore,
    bundle: &[u8],
    material: &BundleKeyMaterial<'_>,
    target_scope: &TargetScope,
    overwrite: bool,
) -> Result<ImportReport, ExportError> {
    let payload = open_bundle(bundle, material)?;

    // FIRST PASS — validate EVERY entry's key/hash field lengths BEFORE writing
    // anything. A `BadEntryField` discovered mid-write would otherwise leave the
    // already-written entries committed while the call returns an error; callers
    // (notably the live-import HTTP endpoint, which classifies `BadEntryField` as
    // a "corrupt bundle ⇒ NOTHING written" 4xx) advertise no-partial-write on
    // that failure. Combined with `open_bundle`'s all-or-nothing decrypt, this
    // makes the whole decrypt+parse phase fail before the first store write, so
    // the no-partial-write guarantee holds for malformed entries too.
    let mut parsed: Vec<(DelegateKey, [u8; 32])> = Vec::with_capacity(payload.entries.len());
    for entry in &payload.entries {
        // Reconstruct the typed DelegateKey from the two 32-byte halves.
        let delegate_bytes: [u8; 32] =
            entry
                .delegate_key
                .as_slice()
                .try_into()
                .map_err(|_| ExportError::BadEntryField {
                    field: "delegate_key",
                    len: entry.delegate_key.len(),
                    expected: 32,
                })?;
        let code_hash_bytes: [u8; 32] =
            entry
                .code_hash
                .as_slice()
                .try_into()
                .map_err(|_| ExportError::BadEntryField {
                    field: "code_hash",
                    len: entry.code_hash.len(),
                    expected: 32,
                })?;
        let secret_hash: [u8; 32] =
            entry
                .secret_hash
                .as_slice()
                .try_into()
                .map_err(|_| ExportError::BadEntryField {
                    field: "secret_hash",
                    len: entry.secret_hash.len(),
                    expected: 32,
                })?;
        let delegate = DelegateKey::new(delegate_bytes, CodeHash::from(&code_hash_bytes));
        parsed.push((delegate, secret_hash));
    }

    // SECOND PASS — every entry is now known well-formed; write them. Lists of
    // keys or sites go last, so an import that fails partway never lists one
    // whose value did not land.
    let (lists, values): (Vec<_>, Vec<_>) = payload
        .entries
        .iter()
        .zip(parsed)
        .partition(|(entry, (_, secret_hash))| key_list::is_list(secret_hash, &entry.plaintext));
    let mut report = ImportReport::default();
    for (entry, (delegate, secret_hash)) in values.into_iter().chain(lists) {
        let scope = target_scope.as_scope();
        let entry_plaintext = || Zeroizing::new(entry.plaintext.clone());
        let (plaintext, overwrite) = match key_list::resolve(
            store,
            &delegate,
            &secret_hash,
            target_scope,
            &entry.plaintext,
            overwrite,
        ) {
            Collision::Combined(list) => (list, true),
            Collision::KeepStored => (entry_plaintext(), false),
            Collision::Ordinary => (entry_plaintext(), overwrite),
        };
        let wrote = store
            .import_secret_by_hash(&delegate, &secret_hash, scope, plaintext, overwrite)
            .map_err(|e| ExportError::Runtime(e.to_string()))?;
        if wrote {
            report.imported += 1;
        } else {
            report.skipped.push((
                delegate.encode(),
                bs58::encode(secret_hash)
                    .with_alphabet(bs58::Alphabet::BITCOIN)
                    .into_string(),
            ));
        }
    }
    Ok(report)
}

/// Owned target scope for an import. [`SecretScope`] borrows its user context,
/// so this owns a [`UserSecretContext`] when targeting a user namespace and
/// lends out a borrowed [`SecretScope`] per entry via [`Self::as_scope`].
pub enum TargetScope {
    /// Place imported secrets at the single-user / node-local scope. The
    /// primary self-host target.
    Local,
    /// Place imported secrets under a per-user namespace (for round-trip
    /// testing or re-hosting). Built from the user's token.
    User(UserSecretContext),
}

impl TargetScope {
    /// Construct a [`TargetScope::User`] from an opaque user token.
    pub fn user_from_token(token: &[u8]) -> Self {
        TargetScope::User(UserSecretContext::from_token(token))
    }

    fn as_scope(&self) -> SecretScope<'_> {
        match self {
            TargetScope::Local => SecretScope::Local,
            TargetScope::User(ctx) => ctx.scope(),
        }
    }
}

/// Write `bundle` to `path` at mode 0o600 (Unix), refusing to clobber an
/// existing file. The bundle is encrypted, but we still keep it owner-only and
/// avoid silently overwriting a prior backup.
pub fn write_bundle_file(path: &std::path::Path, bundle: &[u8]) -> Result<(), ExportError> {
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut f = opts.open(path)?;
    f.write_all(bundle)?;
    f.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::contract::storages::Storage;
    use crate::wasm_runtime::secrets_store::UserSecretContext;
    use freenet_stdlib::prelude::{Delegate, SecretsId};

    async fn new_store(dir: &std::path::Path) -> SecretsStore {
        let secrets_dir = dir.join("secrets");
        std::fs::create_dir_all(&secrets_dir).unwrap();
        let db = Storage::new(dir).await.expect("db");
        SecretsStore::new(secrets_dir, Default::default(), db).expect("store")
    }

    /// Build a `SecretsStore` over a SPECIFIC, SHARED `secrets_dir` but with its
    /// OWN ReDb (in `db_dir`). Two such stores model two pooled executors: they
    /// write to the same on-disk `secrets_dir` but each keeps its own in-memory
    /// index — exactly the cross-executor divergence the disk-enumeration export
    /// fix must tolerate.
    async fn new_store_sharing(
        secrets_dir: &std::path::Path,
        db_dir: &std::path::Path,
    ) -> SecretsStore {
        std::fs::create_dir_all(secrets_dir).unwrap();
        std::fs::create_dir_all(db_dir).unwrap();
        let db = Storage::new(db_dir).await.expect("db");
        SecretsStore::new(secrets_dir.to_path_buf(), Default::default(), db).expect("store")
    }

    fn delegate(code: u8) -> Delegate<'static> {
        Delegate::from((&vec![code].into(), &vec![].into()))
    }

    /// Store `plaintext` for `secret_id` at the given user scope and return the
    /// 32-byte secret hash (so the test can assert by hash after a round-trip).
    fn put_user(
        store: &mut SecretsStore,
        d: &Delegate<'static>,
        ctx: &UserSecretContext,
        secret_id: &SecretsId,
        plaintext: &[u8],
    ) -> [u8; 32] {
        store
            .store_secret(
                d.key(),
                secret_id,
                ctx.scope(),
                Zeroizing::new(plaintext.to_vec()),
            )
            .expect("store user secret");
        *secret_id.hash()
    }

    #[tokio::test]
    async fn user_scope_passphrase_round_trip() {
        let tmp = tempfile::tempdir().unwrap();
        let mut store = new_store(tmp.path()).await;

        let token = b"user-token-abc";
        let ctx = UserSecretContext::from_token(token);

        // Two delegates, multiple secrets, for the same user.
        let d1 = delegate(1);
        let d2 = delegate(2);
        let s1 = SecretsId::new(b"alpha".to_vec());
        let s2 = SecretsId::new(b"beta".to_vec());
        let s3 = SecretsId::new(b"gamma".to_vec());
        let h1 = put_user(&mut store, &d1, &ctx, &s1, b"plain-1");
        let h2 = put_user(&mut store, &d1, &ctx, &s2, b"plain-2");
        let h3 = put_user(&mut store, &d2, &ctx, &s3, b"plain-3");

        // A DIFFERENT user's secret must NOT appear in the first user's export.
        let other_ctx = UserSecretContext::from_token(b"other-user");
        put_user(&mut store, &d1, &other_ctx, &s1, b"other-plain");

        let pass = BundleKeyMaterial::Passphrase(b"correct horse battery staple");
        let bundle = export_bundle(&store, ctx.scope(), &pass).expect("export");

        // Bundle is encrypted at rest: no known plaintext appears verbatim.
        assert!(!contains(&bundle, b"plain-1"));
        assert!(!contains(&bundle, b"plain-2"));
        assert!(!contains(&bundle, b"plain-3"));

        // Import into a FRESH node at Local scope.
        let tmp2 = tempfile::tempdir().unwrap();
        let mut fresh = new_store(tmp2.path()).await;
        let report =
            import_bundle(&mut fresh, &bundle, &pass, &TargetScope::Local, false).expect("import");
        assert_eq!(report.imported, 3, "all three of this user's secrets land");
        assert!(report.skipped.is_empty());

        // Every secret decrypts to its original plaintext at Local scope.
        assert_eq!(read_local(&fresh, &d1, &h1), b"plain-1");
        assert_eq!(read_local(&fresh, &d1, &h2), b"plain-2");
        assert_eq!(read_local(&fresh, &d2, &h3), b"plain-3");
    }

    #[tokio::test]
    async fn token_keyed_round_trip() {
        let tmp = tempfile::tempdir().unwrap();
        let mut store = new_store(tmp.path()).await;
        let token = b"opaque-bearer-token";
        let ctx = UserSecretContext::from_token(token);
        let d = delegate(7);
        let s = SecretsId::new(b"k".to_vec());
        let h = put_user(&mut store, &d, &ctx, &s, b"secret-value");

        let material = BundleKeyMaterial::Token(token);
        let bundle = export_bundle(&store, ctx.scope(), &material).expect("export");

        let tmp2 = tempfile::tempdir().unwrap();
        let mut fresh = new_store(tmp2.path()).await;
        let report = import_bundle(&mut fresh, &bundle, &material, &TargetScope::Local, false)
            .expect("import");
        assert_eq!(report.imported, 1);
        assert_eq!(read_local(&fresh, &d, &h), b"secret-value");
    }

    #[tokio::test]
    async fn local_scope_round_trip() {
        // Normal-node migration: Local export → Local import.
        let tmp = tempfile::tempdir().unwrap();
        let mut store = new_store(tmp.path()).await;
        let d = delegate(3);
        let s = SecretsId::new(b"local-secret".to_vec());
        store
            .store_secret(
                d.key(),
                &s,
                SecretScope::Local,
                Zeroizing::new(b"loc".to_vec()),
            )
            .unwrap();
        let h = *s.hash();

        let pass = BundleKeyMaterial::Passphrase(b"pw");
        let bundle = export_bundle(&store, SecretScope::Local, &pass).expect("export");

        let tmp2 = tempfile::tempdir().unwrap();
        let mut fresh = new_store(tmp2.path()).await;
        let report =
            import_bundle(&mut fresh, &bundle, &pass, &TargetScope::Local, false).expect("import");
        assert_eq!(report.imported, 1);
        assert_eq!(read_local(&fresh, &d, &h), b"loc");
    }

    #[tokio::test]
    async fn wrong_passphrase_fails_clean_no_write() {
        let tmp = tempfile::tempdir().unwrap();
        let mut store = new_store(tmp.path()).await;
        let d = delegate(4);
        let s = SecretsId::new(b"x".to_vec());
        store
            .store_secret(
                d.key(),
                &s,
                SecretScope::Local,
                Zeroizing::new(b"v".to_vec()),
            )
            .unwrap();

        let bundle = export_bundle(
            &store,
            SecretScope::Local,
            &BundleKeyMaterial::Passphrase(b"right"),
        )
        .expect("export");

        let tmp2 = tempfile::tempdir().unwrap();
        let mut fresh = new_store(tmp2.path()).await;
        let err = import_bundle(
            &mut fresh,
            &bundle,
            &BundleKeyMaterial::Passphrase(b"wrong"),
            &TargetScope::Local,
            false,
        )
        .expect_err("wrong passphrase must fail");
        assert!(matches!(err, ExportError::AuthFailed), "got {err:?}");

        // No secret was written to the fresh store.
        assert!(
            fresh
                .export_scope_entries(SecretScope::Local)
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn wrong_token_fails_clean() {
        let tmp = tempfile::tempdir().unwrap();
        let mut store = new_store(tmp.path()).await;
        let ctx = UserSecretContext::from_token(b"tok-a");
        let d = delegate(5);
        let s = SecretsId::new(b"y".to_vec());
        put_user(&mut store, &d, &ctx, &s, b"v");
        let bundle = export_bundle(&store, ctx.scope(), &BundleKeyMaterial::Token(b"tok-a"))
            .expect("export");

        let tmp2 = tempfile::tempdir().unwrap();
        let mut fresh = new_store(tmp2.path()).await;
        let err = import_bundle(
            &mut fresh,
            &bundle,
            &BundleKeyMaterial::Token(b"tok-b"),
            &TargetScope::Local,
            false,
        )
        .expect_err("wrong token must fail");
        assert!(matches!(err, ExportError::AuthFailed), "got {err:?}");
    }

    #[tokio::test]
    async fn passphrase_bundle_rejects_token_material() {
        // Cross-method mismatch: a passphrase bundle opened with token
        // material must fail clean (the header kdf_id won't match).
        let tmp = tempfile::tempdir().unwrap();
        let mut store = new_store(tmp.path()).await;
        let d = delegate(6);
        let s = SecretsId::new(b"z".to_vec());
        store
            .store_secret(
                d.key(),
                &s,
                SecretScope::Local,
                Zeroizing::new(b"v".to_vec()),
            )
            .unwrap();
        let bundle = export_bundle(
            &store,
            SecretScope::Local,
            &BundleKeyMaterial::Passphrase(b"pw"),
        )
        .expect("export");

        let tmp2 = tempfile::tempdir().unwrap();
        let mut fresh = new_store(tmp2.path()).await;
        let err = import_bundle(
            &mut fresh,
            &bundle,
            &BundleKeyMaterial::Token(b"pw"),
            &TargetScope::Local,
            false,
        )
        .expect_err("token material on a passphrase bundle must fail");
        assert!(matches!(err, ExportError::AuthFailed), "got {err:?}");
    }

    #[tokio::test]
    async fn collision_without_overwrite_skips_and_reports() {
        let tmp = tempfile::tempdir().unwrap();
        let mut store = new_store(tmp.path()).await;
        let d = delegate(8);
        let s = SecretsId::new(b"dup".to_vec());
        store
            .store_secret(
                d.key(),
                &s,
                SecretScope::Local,
                Zeroizing::new(b"orig".to_vec()),
            )
            .unwrap();
        let h = *s.hash();
        let pass = BundleKeyMaterial::Passphrase(b"pw");
        let bundle = export_bundle(&store, SecretScope::Local, &pass).expect("export");

        // Import into a store that ALREADY has a different value for the same
        // (delegate, secret_hash). Without --overwrite it must skip + report.
        let tmp2 = tempfile::tempdir().unwrap();
        let mut target = new_store(tmp2.path()).await;
        target
            .store_secret(
                d.key(),
                &s,
                SecretScope::Local,
                Zeroizing::new(b"existing".to_vec()),
            )
            .unwrap();

        let report =
            import_bundle(&mut target, &bundle, &pass, &TargetScope::Local, false).expect("import");
        assert_eq!(report.imported, 0);
        assert_eq!(report.skipped.len(), 1);
        // Existing value untouched.
        assert_eq!(read_local(&target, &d, &h), b"existing");

        // With overwrite the bundle value replaces it.
        let report =
            import_bundle(&mut target, &bundle, &pass, &TargetScope::Local, true).expect("import");
        assert_eq!(report.imported, 1);
        assert!(report.skipped.is_empty());
        assert_eq!(read_local(&target, &d, &h), b"orig");
    }

    /// A bundle that decrypts cleanly (correct key) but whose SECOND entry has a
    /// malformed (wrong-length) `delegate_key` must be rejected with
    /// `BadEntryField` and write NOTHING — not even the well-formed FIRST entry.
    /// Guards the no-partial-write guarantee the live-import endpoint advertises
    /// for a corrupt bundle (it classifies `BadEntryField` as a 4xx with nothing
    /// written). Without the pre-write validation pass, entry 0 would be
    /// committed before entry 1's length check failed.
    #[tokio::test]
    async fn import_malformed_entry_writes_nothing_before_rejecting() {
        let d = delegate(9);
        let good_secret = SecretsId::new(b"good".to_vec());
        let pass = BundleKeyMaterial::Passphrase(b"pw");

        let payload = BundlePayload {
            schema_version: PAYLOAD_SCHEMA_V1,
            source_scope: "local".to_string(),
            created_unix_secs: 0,
            entries: vec![
                // Well-formed entry — would import fine on its own.
                BundleEntry {
                    delegate_key: d.key().bytes().to_vec(),
                    code_hash: d.key().code_hash().as_ref().to_vec(),
                    secret_hash: good_secret.hash().to_vec(),
                    plaintext: b"should-not-be-written".to_vec(),
                },
                // Malformed entry — delegate_key is 31 bytes, not 32.
                BundleEntry {
                    delegate_key: vec![0u8; 31],
                    code_hash: vec![0u8; 32],
                    secret_hash: vec![0u8; 32],
                    plaintext: b"irrelevant".to_vec(),
                },
            ],
        };
        let bundle = seal_payload(&payload, &pass).expect("seal");

        let tmp = tempfile::tempdir().unwrap();
        let mut store = new_store(tmp.path()).await;
        let err = import_bundle(&mut store, &bundle, &pass, &TargetScope::Local, false)
            .expect_err("a malformed entry must be rejected");
        assert!(
            matches!(
                err,
                ExportError::BadEntryField {
                    field: "delegate_key",
                    ..
                }
            ),
            "expected BadEntryField(delegate_key), got {err:?}"
        );

        // CRITICAL: the well-formed first entry must NOT have been written — the
        // rejection happens in the pre-write validation pass.
        let entries = store.export_scope_entries(SecretScope::Local).unwrap();
        assert!(
            entries.is_empty(),
            "a rejected (malformed) import must write NOTHING, found {} entries",
            entries.len()
        );
    }

    #[tokio::test]
    async fn user_scope_import_round_trip() {
        // Completeness: import back into a User scope and read it there.
        let tmp = tempfile::tempdir().unwrap();
        let mut store = new_store(tmp.path()).await;
        let token = b"round-trip-user";
        let ctx = UserSecretContext::from_token(token);
        let d = delegate(9);
        let s = SecretsId::new(b"u".to_vec());
        let h = put_user(&mut store, &d, &ctx, &s, b"uservalue");
        let material = BundleKeyMaterial::Token(token);
        let bundle = export_bundle(&store, ctx.scope(), &material).expect("export");

        let tmp2 = tempfile::tempdir().unwrap();
        let mut fresh = new_store(tmp2.path()).await;
        let target = TargetScope::user_from_token(token);
        let report = import_bundle(&mut fresh, &bundle, &material, &target, false).expect("import");
        assert_eq!(report.imported, 1);
        // Readable at the User scope on the fresh node.
        let read = fresh
            .get_secret(d.key(), &s, ctx.scope())
            .expect("read user secret");
        assert_eq!(read.to_vec(), b"uservalue");
        // And by-hash enumeration sees exactly one entry for this user.
        let entries = fresh.export_scope_entries(ctx.scope()).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].secret_hash, h);
    }

    #[tokio::test]
    async fn bad_magic_and_truncation_rejected() {
        // `BundlePayload` deliberately has no `Debug` impl (it holds
        // plaintext), so we can't use `expect_err`; match on the result.
        let pass = BundleKeyMaterial::Passphrase(b"pw");
        match open_bundle(
            b"not-a-bundle-but-long-enough-header-xxxxxxxxxxxxxxxx",
            &pass,
        ) {
            Err(ExportError::BadMagic) => {}
            other => panic!("expected BadMagic, got {:?}", other.err()),
        }
        match open_bundle(b"short", &pass) {
            Err(ExportError::Truncated(_)) => {}
            other => panic!("expected Truncated, got {:?}", other.err()),
        }
    }

    #[tokio::test]
    async fn empty_scope_exports_empty_bundle() {
        // Exporting a scope with no secrets yields a valid, decryptable,
        // zero-entry bundle (not an error).
        let tmp = tempfile::tempdir().unwrap();
        let store = new_store(tmp.path()).await;
        let pass = BundleKeyMaterial::Passphrase(b"pw");
        let bundle = export_bundle(&store, SecretScope::Local, &pass).expect("export empty");
        let payload = open_bundle(&bundle, &pass).expect("open empty");
        assert!(payload.entries.is_empty());

        let tmp2 = tempfile::tempdir().unwrap();
        let mut fresh = new_store(tmp2.path()).await;
        let report =
            import_bundle(&mut fresh, &bundle, &pass, &TargetScope::Local, false).expect("import");
        assert_eq!(report, ImportReport::default());
    }

    #[tokio::test]
    async fn tampering_with_header_or_ciphertext_fails_auth() {
        // Pins the AAD guarantee: a single flipped byte in the header region
        // (bound as AEAD additional data) or in the ciphertext body must make
        // decryption fail with AuthFailed, never silently succeed.
        let tmp = tempfile::tempdir().unwrap();
        let mut store = new_store(tmp.path()).await;
        let d = delegate(11);
        let s = SecretsId::new(b"tamper".to_vec());
        store
            .store_secret(
                d.key(),
                &s,
                SecretScope::Local,
                Zeroizing::new(b"sensitive".to_vec()),
            )
            .unwrap();
        let pass = BundleKeyMaterial::Passphrase(b"pw");
        let bundle = export_bundle(&store, SecretScope::Local, &pass).expect("export");
        // Sanity: the untampered bundle opens.
        open_bundle(&bundle, &pass).expect("untampered bundle must open");

        // (a) Flip a salt byte in the header. Salt lives at offset 6..6+SALT_LEN
        // (after MAGIC(4) + version(1) + kdf_id(1)) and is part of the AAD, so a
        // flip both changes the derived key AND breaks the AAD binding.
        let mut header_tampered = bundle.clone();
        header_tampered[6] ^= 0x01;
        match open_bundle(&header_tampered, &pass) {
            Err(ExportError::AuthFailed) => {}
            other => panic!("header tamper must fail auth, got {:?}", other.err()),
        }

        // (b) Flip a ciphertext byte (just past the header).
        let mut body_tampered = bundle.clone();
        let last = body_tampered.len() - 1;
        body_tampered[last] ^= 0x01;
        match open_bundle(&body_tampered, &pass) {
            Err(ExportError::AuthFailed) => {}
            other => panic!("ciphertext tamper must fail auth, got {:?}", other.err()),
        }
    }

    #[tokio::test]
    async fn export_over_count_limit_rejected_before_decrypt() {
        // An export gathering more secrets than the count cap is rejected with a
        // typed `TooLarge` error (mapped to a 413 at the HTTP layer), and the
        // check happens on the cheap metadata walk before any decrypt. Uses a
        // tiny limit so the test is deterministic without storing 10k secrets.
        let tmp = tempfile::tempdir().unwrap();
        let mut store = new_store(tmp.path()).await;
        let token = b"count-limit-user";
        let ctx = UserSecretContext::from_token(token);
        let d = delegate(1);
        // Three secrets for the same user; cap at 2.
        for i in 0..3u8 {
            let s = SecretsId::new(vec![b'k', i]);
            put_user(&mut store, &d, &ctx, &s, b"v");
        }
        let material = BundleKeyMaterial::Token(token);
        let err = export_bundle_with_limits(&store, ctx.scope(), &material, 2, usize::MAX)
            .expect_err("over-count export must be rejected");
        let ExportError::TooLarge {
            what,
            actual,
            limit,
        } = err
        else {
            panic!("expected TooLarge(secret count), got {err:?}");
        };
        assert_eq!(what, "secret count");
        assert_eq!(actual, 3);
        assert_eq!(limit, 2);
    }

    #[tokio::test]
    async fn export_at_count_limit_succeeds() {
        // Boundary: count exactly AT the limit still exports (the check is `>`,
        // not `>=`), so the cap never rejects a legitimate at-capacity user.
        let tmp = tempfile::tempdir().unwrap();
        let mut store = new_store(tmp.path()).await;
        let token = b"at-limit-user";
        let ctx = UserSecretContext::from_token(token);
        let d = delegate(2);
        for i in 0..2u8 {
            let s = SecretsId::new(vec![b'k', i]);
            put_user(&mut store, &d, &ctx, &s, b"v");
        }
        let material = BundleKeyMaterial::Token(token);
        let bundle = export_bundle_with_limits(&store, ctx.scope(), &material, 2, usize::MAX)
            .expect("export at the count limit must succeed");
        let payload = open_bundle(&bundle, &material).expect("open");
        assert_eq!(payload.entries.len(), 2);
    }

    #[tokio::test]
    async fn export_over_byte_limit_rejected() {
        // An export whose total decrypted plaintext exceeds the byte cap is
        // rejected with a typed `TooLarge` error. Uses a tiny byte limit and a
        // payload that exceeds it.
        let tmp = tempfile::tempdir().unwrap();
        let mut store = new_store(tmp.path()).await;
        let token = b"byte-limit-user";
        let ctx = UserSecretContext::from_token(token);
        let d = delegate(3);
        let s = SecretsId::new(b"big".to_vec());
        // 100 bytes of plaintext, cap at 50.
        put_user(&mut store, &d, &ctx, &s, &[7u8; 100]);
        let material = BundleKeyMaterial::Token(token);
        let err = export_bundle_with_limits(&store, ctx.scope(), &material, usize::MAX, 50)
            .expect_err("over-byte export must be rejected");
        let ExportError::TooLarge {
            what,
            actual,
            limit,
        } = err
        else {
            panic!("expected TooLarge(total plaintext bytes), got {err:?}");
        };
        assert_eq!(what, "total plaintext bytes");
        assert_eq!(actual, 100);
        assert_eq!(limit, 50);
    }

    #[tokio::test]
    async fn export_scope_entries_bounded_bails_incrementally() {
        // INCREMENTAL bail (#4531 P5): the byte cap aborts the decrypt loop the
        // instant the running total crosses the limit, WITHOUT decrypting and
        // buffering the whole scope. With three 40-byte secrets and a 50-byte
        // cap, the bail must fire at total=80 (after the SECOND secret), i.e.
        // before the third is ever read — the reported `actual` is 80, not 120.
        use crate::wasm_runtime::secrets_store::ExportScopeError;
        let tmp = tempfile::tempdir().unwrap();
        let mut store = new_store(tmp.path()).await;
        let token = b"incremental-user";
        let ctx = UserSecretContext::from_token(token);
        let d = delegate(9);
        for i in 0..3u8 {
            let s = SecretsId::new(vec![b'b', i]);
            put_user(&mut store, &d, &ctx, &s, &[1u8; 40]);
        }
        // `ExportSecretEntry` deliberately has no `Debug` (it holds decrypted
        // plaintext), so match on the result rather than `expect_err`. No count
        // cap here (usize::MAX) — exercise the byte bail specifically.
        let err = match store.export_scope_entries_bounded(ctx.scope(), usize::MAX, 50) {
            Ok(_) => panic!("over-byte gather must bail, not succeed"),
            Err(e) => e,
        };
        let ExportScopeError::TooLarge { actual, limit } = err else {
            panic!("expected ExportScopeError::TooLarge, got {err:?}");
        };
        assert_eq!(limit, 50);
        // Bailed at the SECOND secret (40 + 40 = 80 > 50), NOT after buffering
        // all three (which would be 120). This is the proof that the partial
        // buffer was dropped mid-loop.
        assert_eq!(
            actual, 80,
            "must bail the instant the running total crosses the cap, \
             not after gathering the whole scope"
        );
    }

    #[tokio::test]
    async fn export_under_production_limits_succeeds() {
        // A normal small export goes through the PUBLIC entry point (which uses
        // the production caps), so the cap never regresses a real user.
        let tmp = tempfile::tempdir().unwrap();
        let mut store = new_store(tmp.path()).await;
        let token = b"normal-user";
        let ctx = UserSecretContext::from_token(token);
        let d = delegate(4);
        let s = SecretsId::new(b"ordinary".to_vec());
        let h = put_user(&mut store, &d, &ctx, &s, b"ordinary-value");
        let material = BundleKeyMaterial::Token(token);
        let bundle = export_bundle(&store, ctx.scope(), &material).expect("normal export succeeds");
        let payload = open_bundle(&bundle, &material).expect("open");
        assert_eq!(payload.entries.len(), 1);
        assert_eq!(payload.entries[0].secret_hash.as_slice(), h.as_slice());
    }

    #[tokio::test]
    async fn export_includes_secret_written_by_a_different_executor() {
        // THE #4 REGRESSION (cross-executor staleness): under the pooled-executor
        // model two executors share one on-disk `secrets_dir` but each keeps its
        // OWN in-memory index. A secret stored via executor A is NOT in executor
        // B's index. The export — which may run on B — must still include A's
        // secret, because it enumerates from DISK (the shared source of truth),
        // not from B's stale in-memory index. With the old in-memory enumeration
        // this export would silently OMIT the secret → incomplete backup.
        let tmp = tempfile::tempdir().unwrap();
        let shared_secrets = tmp.path().join("shared-secrets");
        let token = b"cross-executor-user";
        let ctx = UserSecretContext::from_token(token);
        let d = delegate(1);
        let s_a = SecretsId::new(b"written-by-A".to_vec());
        let s_b = SecretsId::new(b"written-by-B".to_vec());

        // Executor A's store: writes secret A to the shared dir.
        let mut store_a = new_store_sharing(&shared_secrets, &tmp.path().join("db-a")).await;
        let h_a = put_user(&mut store_a, &d, &ctx, &s_a, b"value-A");

        // Executor B's store: a SEPARATE in-memory index over the SAME secrets
        // dir. It only knows about the secret IT writes (B); it has never seen A.
        let mut store_b = new_store_sharing(&shared_secrets, &tmp.path().join("db-b")).await;
        let h_b = put_user(&mut store_b, &d, &ctx, &s_b, b"value-B");

        // Export via executor B. The bundle MUST contain BOTH secrets — A's
        // (written by the other executor, absent from B's in-memory index) and
        // B's own. Pre-fix, A's secret would be missing.
        let material = BundleKeyMaterial::Token(token);
        let bundle =
            export_bundle(&store_b, ctx.scope(), &material).expect("export via B succeeds");
        let payload = open_bundle(&bundle, &material).expect("open");

        let exported: std::collections::HashSet<Vec<u8>> = payload
            .entries
            .iter()
            .map(|e| e.secret_hash.clone())
            .collect();
        assert!(
            exported.contains(h_a.as_slice()),
            "export run on executor B MUST include the secret written by executor A \
             (disk is the source of truth, not B's stale in-memory index) — #4531/#4 fix"
        );
        assert!(
            exported.contains(h_b.as_slice()),
            "export must also include B's own secret"
        );
        assert_eq!(payload.entries.len(), 2, "exactly the two stored secrets");

        // The count cap (scope_entry_count) must also see BOTH (it walks disk).
        assert_eq!(
            store_b.scope_entry_count(&ctx.scope()).unwrap(),
            2,
            "scope_entry_count must count both on-disk secrets, not just B's index"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn export_fails_loud_on_unexpected_io_error() {
        // FAIL-LOUD (#4563 P2): an unexpected I/O error during enumeration must
        // make the export FAIL, not seal a silently-partial/empty bundle. We
        // make the user's on-disk scope dir UNREADABLE (chmod 000) so read_dir
        // returns PermissionDenied (not NotFound) — the export must return Err.
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let mut store = new_store(tmp.path()).await;
        let token = b"io-error-user";
        let ctx = UserSecretContext::from_token(token);
        let d = delegate(1);
        let s = SecretsId::new(b"k".to_vec());
        let _ = put_user(&mut store, &d, &ctx, &s, b"v");

        // The scope dir that now holds the secret: base/<delegate>/users/<id>.
        let scope_dir = tmp
            .path()
            .join("secrets")
            .join(d.key().encode())
            .join("users")
            .join(ctx.user_id().encode());
        assert!(scope_dir.is_dir(), "scope dir must exist after the write");

        // Make it unreadable. If running as root (chmod 000 is bypassed), skip —
        // the branch is also covered by the count path's identical fail-loud.
        std::fs::set_permissions(&scope_dir, std::fs::Permissions::from_mode(0o000)).unwrap();
        let still_readable = std::fs::read_dir(&scope_dir).is_ok();
        if still_readable {
            // root or a permissive FS: restore and skip the assertion.
            std::fs::set_permissions(&scope_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
            return;
        }

        let material = BundleKeyMaterial::Token(token);
        let result = export_bundle(&store, ctx.scope(), &material);
        // Restore perms so tempdir cleanup works regardless of the assertion.
        std::fs::set_permissions(&scope_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(
            result.is_err(),
            "an unreadable scope dir must make the export FAIL, not seal a partial bundle"
        );
    }

    #[tokio::test]
    async fn export_of_absent_scope_is_clean_empty_not_error() {
        // A user with NO stored secrets has no on-disk users/<id> dir → read_dir
        // NotFound, which is EXPECTED-absent → a clean EMPTY bundle, NOT an error
        // (must not be conflated with the fail-loud I/O-error path).
        let tmp = tempfile::tempdir().unwrap();
        let store = new_store(tmp.path()).await;
        let token = b"never-stored-anything";
        let ctx = UserSecretContext::from_token(token);
        let material = BundleKeyMaterial::Token(token);
        let bundle = export_bundle(&store, ctx.scope(), &material)
            .expect("absent user scope must export a clean empty bundle, not error");
        let payload = open_bundle(&bundle, &material).expect("open empty");
        assert!(payload.entries.is_empty());
    }

    #[tokio::test]
    async fn count_cap_check_streams_and_stops_early() {
        // The count-cap check must decide "over the cap" WITHOUT enumerating the
        // whole (attacker-controlled) scope. We store 5 secrets and assert
        // scope_count_exceeds(cap=2) is true. The streaming counter stops after
        // seeing 3 (cap+1), so it never materializes all 5 — the gather
        // (export_scope_entries_bounded) is never reached for an over-cap scope.
        let tmp = tempfile::tempdir().unwrap();
        let mut store = new_store(tmp.path()).await;
        let token = b"count-stream-user";
        let ctx = UserSecretContext::from_token(token);
        let d = delegate(1);
        for i in 0..5u8 {
            let s = SecretsId::new(vec![b'k', i]);
            put_user(&mut store, &d, &ctx, &s, b"v");
        }
        // Over the cap of 2.
        assert!(
            store.scope_count_exceeds(&ctx.scope(), 2).unwrap(),
            "5 secrets must exceed a cap of 2"
        );
        // At/under the cap is NOT exceeded (boundary: 5 with cap 5 → not over).
        assert!(
            !store.scope_count_exceeds(&ctx.scope(), 5).unwrap(),
            "exactly-at-cap must NOT be flagged as exceeding"
        );
        assert!(
            !store.scope_count_exceeds(&ctx.scope(), 10).unwrap(),
            "under-cap must NOT be flagged as exceeding"
        );
        // And the full export of an over-cap scope is rejected as TooLarge.
        let material = BundleKeyMaterial::Token(token);
        let err = export_bundle_with_limits(&store, ctx.scope(), &material, 2, usize::MAX)
            .expect_err("over-count export must be rejected");
        let ExportError::TooLarge { what, limit, .. } = err else {
            panic!("expected TooLarge(secret count), got {err:?}");
        };
        assert_eq!(what, "secret count");
        assert_eq!(limit, 2);
    }

    #[tokio::test]
    async fn gather_enforces_count_cap_authoritatively() {
        // TOCTOU (#4563 final): the count cap MUST be enforced DURING the gather,
        // not only by the cheap pre-check — because the export runs off-loop
        // while the loop keeps serving store_secret, so a concurrent writer can
        // push a just-under-cap scope OVER the cap between the pre-check and the
        // gather. We simulate "the scope crossed the cap by the time the gather
        // ran" by driving export_scope_entries_bounded DIRECTLY (bypassing the
        // pre-check) with a 5-secret scope and max_count = 2: the gather itself
        // must abort with CountTooLarge, NOT seal all 5.
        use crate::wasm_runtime::secrets_store::ExportScopeError;
        let tmp = tempfile::tempdir().unwrap();
        let mut store = new_store(tmp.path()).await;
        let token = b"toctou-count-user";
        let ctx = UserSecretContext::from_token(token);
        let d = delegate(1);
        for i in 0..5u8 {
            let s = SecretsId::new(vec![b'k', i]);
            put_user(&mut store, &d, &ctx, &s, b"v");
        }
        // No count cap (usize::MAX) succeeds and gathers all 5 — sanity.
        let all = store
            .export_scope_entries_bounded(ctx.scope(), usize::MAX, usize::MAX)
            .expect("uncapped gather succeeds");
        assert_eq!(all.len(), 5);

        // With max_count = 2 the gather ABORTS — the count is enforced in the
        // gather pass itself, closing the TOCTOU window.
        let err = match store.export_scope_entries_bounded(ctx.scope(), 2, usize::MAX) {
            Ok(_) => panic!("over-count gather must abort, not seal all 5"),
            Err(e) => e,
        };
        let ExportScopeError::CountTooLarge { actual, limit } = err else {
            panic!("expected CountTooLarge, got {err:?}");
        };
        assert_eq!(limit, 2);
        // Bailed at the 3rd entry (count crossed the cap), not after all 5.
        assert_eq!(actual, 3, "must abort the instant count crosses the cap");
    }

    /// River's names for its secrets: `<app contract id>:<key>`, with the key
    /// list under `<app contract id>:::key_index`.
    const APP: &str = "raAqMhMG7KUpXBU2SxgCQ3Vh4PYjttxdSWd9ftV7RLv";

    fn app_secret(key: &str) -> SecretsId {
        SecretsId::new(format!("{APP}:{key}").into_bytes())
    }

    fn key_list_secret() -> SecretsId {
        app_secret("::key_index")
    }

    /// Encode a key list the way River's chat delegate does (its `KeyIndex`
    /// holding `ChatDelegateKey(Vec<u8>)` items). Written out here rather than
    /// through the code under test, so the test pins the format River stores.
    fn river_key_list(keys: &[&str]) -> Vec<u8> {
        #[derive(Serialize)]
        struct ChatDelegateKey(Vec<u8>);
        #[derive(Serialize)]
        struct KeyIndex {
            keys: Vec<ChatDelegateKey>,
        }
        let index = KeyIndex {
            keys: keys
                .iter()
                .map(|k| ChatDelegateKey(k.as_bytes().to_vec()))
                .collect(),
        };
        let mut out = Vec::new();
        ciborium::ser::into_writer(&index, &mut out).unwrap();
        out
    }

    fn put(store: &mut SecretsStore, scope: SecretScope<'_>, id: &SecretsId, value: &[u8]) {
        store
            .store_secret(delegate(8).key(), id, scope, Zeroizing::new(value.to_vec()))
            .unwrap();
    }

    /// Store `rooms` in `store` as River does: each value, then the key list.
    fn put_river(store: &mut SecretsStore, rooms: &[(&str, &[u8])]) {
        for (key, value) in rooms {
            put(store, SecretScope::Local, &app_secret(key), value);
        }
        let keys: Vec<&str> = rooms.iter().map(|(k, _)| *k).collect();
        put(
            store,
            SecretScope::Local,
            &key_list_secret(),
            &river_key_list(&keys),
        );
    }

    /// A bundle exported from a fresh store holding `rooms`.
    async fn river_bundle(rooms: &[(&str, &[u8])]) -> Vec<u8> {
        let tmp = tempfile::tempdir().unwrap();
        let mut store = new_store(tmp.path()).await;
        put_river(&mut store, rooms);
        export_bundle(&store, SecretScope::Local, &PASS).unwrap()
    }

    const PASS: BundleKeyMaterial<'static> = BundleKeyMaterial::Passphrase(b"pw");

    fn local(store: &SecretsStore, id: &SecretsId) -> Vec<u8> {
        read_local(store, &delegate(8), id.hash())
    }

    /// Moving rooms to a peer where River was already opened used to keep the
    /// peer's own key list, so River never listed the moved rooms even though
    /// they were stored, and the import still reported success.
    #[tokio::test]
    async fn moved_rooms_are_listed_when_the_app_was_already_opened_here() {
        let bundle = river_bundle(&[
            ("rooms_meta", b"website meta"),
            ("room:A", b"a"),
            ("room:B", b"b"),
        ])
        .await;
        let tmp = tempfile::tempdir().unwrap();
        let mut peer = new_store(tmp.path()).await;
        put_river(&mut peer, &[("rooms_meta", b"peer meta"), ("room:C", b"c")]);

        let report = import_bundle(&mut peer, &bundle, &PASS, &TargetScope::Local, false).unwrap();

        assert_eq!(
            local(&peer, &key_list_secret()),
            river_key_list(&["rooms_meta", "room:C", "room:A", "room:B"]),
            "the peer's keys keep their order and the moved rooms follow"
        );
        assert_eq!(local(&peer, &app_secret("room:A")), b"a");
        assert_eq!(local(&peer, &app_secret("room:B")), b"b");
        assert_eq!(local(&peer, &app_secret("room:C")), b"c");
        // An ordinary value on both sides is still the peer's.
        assert_eq!(local(&peer, &app_secret("rooms_meta")), b"peer meta");
        assert_eq!(report.imported, 3, "two rooms and the extended key list");
        assert_eq!(
            report.skipped,
            vec![(
                delegate(8).key().encode(),
                app_secret("rooms_meta").encode()
            )]
        );
    }

    /// River writes an empty key list before its first value, so a peer where
    /// it was opened once and holds no rooms hid the moved ones too.
    #[tokio::test]
    async fn moved_rooms_are_listed_when_the_peer_key_list_is_empty() {
        let bundle = river_bundle(&[("room:A", b"a")]).await;
        let tmp = tempfile::tempdir().unwrap();
        let mut peer = new_store(tmp.path()).await;
        put_river(&mut peer, &[]);

        import_bundle(&mut peer, &bundle, &PASS, &TargetScope::Local, false).unwrap();
        assert_eq!(
            local(&peer, &key_list_secret()),
            river_key_list(&["room:A"])
        );
    }

    /// `--overwrite` had the mirror-image fault: it replaced the peer's key
    /// list, so the rooms already on the peer were stored but not listed.
    #[tokio::test]
    async fn overwriting_import_keeps_the_peers_own_rooms_listed() {
        let bundle = river_bundle(&[("rooms_meta", b"website meta"), ("room:A", b"a")]).await;
        let tmp = tempfile::tempdir().unwrap();
        let mut peer = new_store(tmp.path()).await;
        put_river(&mut peer, &[("rooms_meta", b"peer meta"), ("room:C", b"c")]);

        let report = import_bundle(&mut peer, &bundle, &PASS, &TargetScope::Local, true).unwrap();

        assert_eq!(
            local(&peer, &key_list_secret()),
            river_key_list(&["rooms_meta", "room:C", "room:A"])
        );
        assert_eq!(local(&peer, &app_secret("rooms_meta")), b"website meta");
        assert_eq!(report.imported, 3);
        assert!(report.skipped.is_empty());
    }

    /// The same when the bundle's list adds nothing: replacing the peer's list
    /// with that shorter one would hide the peer's other rooms.
    #[tokio::test]
    async fn overwriting_import_with_a_shorter_key_list_hides_nothing() {
        let bundle = river_bundle(&[("room:C", b"website c")]).await;
        let tmp = tempfile::tempdir().unwrap();
        let mut peer = new_store(tmp.path()).await;
        put_river(&mut peer, &[("room:C", b"peer c"), ("room:D", b"d")]);

        import_bundle(&mut peer, &bundle, &PASS, &TargetScope::Local, true).unwrap();

        assert_eq!(
            local(&peer, &key_list_secret()),
            river_key_list(&["room:C", "room:D"])
        );
        assert_eq!(local(&peer, &app_secret("room:C")), b"website c");
    }

    #[tokio::test]
    async fn repeating_an_import_changes_nothing() {
        let bundle = river_bundle(&[("room:A", b"a")]).await;
        let tmp = tempfile::tempdir().unwrap();
        let mut peer = new_store(tmp.path()).await;
        put_river(&mut peer, &[("room:C", b"c")]);

        import_bundle(&mut peer, &bundle, &PASS, &TargetScope::Local, false).unwrap();
        let merged = river_key_list(&["room:C", "room:A"]);
        assert_eq!(local(&peer, &key_list_secret()), merged);

        let report = import_bundle(&mut peer, &bundle, &PASS, &TargetScope::Local, false).unwrap();
        assert_eq!(report.imported, 0);
        assert_eq!(report.skipped.len(), 2);
        assert_eq!(local(&peer, &key_list_secret()), merged);
    }

    /// A bundle does not carry secret names, so a key list that arrived in an
    /// earlier import has no known name here. A second move must still merge.
    #[tokio::test]
    async fn a_second_move_merges_into_a_key_list_that_was_itself_imported() {
        let first = river_bundle(&[("room:A", b"a")]).await;
        let second = river_bundle(&[("room:A", b"a"), ("room:B", b"b")]).await;
        let tmp = tempfile::tempdir().unwrap();
        let mut peer = new_store(tmp.path()).await;

        import_bundle(&mut peer, &first, &PASS, &TargetScope::Local, false).unwrap();
        import_bundle(&mut peer, &second, &PASS, &TargetScope::Local, false).unwrap();
        assert_eq!(
            local(&peer, &key_list_secret()),
            river_key_list(&["room:A", "room:B"])
        );
    }

    /// Peers hit by the original bug hold the moved rooms but do not list them.
    /// Moving again repairs them.
    #[tokio::test]
    async fn moving_again_lists_rooms_an_earlier_import_left_unlisted() {
        let bundle = river_bundle(&[("room:A", b"a")]).await;
        let tmp = tempfile::tempdir().unwrap();
        let mut peer = new_store(tmp.path()).await;
        put_river(&mut peer, &[("room:C", b"c")]);
        put(&mut peer, SecretScope::Local, &app_secret("room:A"), b"a");

        let report = import_bundle(&mut peer, &bundle, &PASS, &TargetScope::Local, false).unwrap();
        assert_eq!(report.imported, 1, "only the key list");
        assert_eq!(
            local(&peer, &key_list_secret()),
            river_key_list(&["room:C", "room:A"])
        );
    }

    /// River reports a listed key with no value as a read fault, so an import
    /// that fails on a value must not have listed it already.
    #[tokio::test]
    async fn an_import_that_fails_on_a_value_leaves_the_key_list_alone() {
        // Put the list first in the bundle: an export's order is the directory
        // order, which could pass this test by luck.
        let src_dir = tempfile::tempdir().unwrap();
        let mut src = new_store(src_dir.path()).await;
        put_river(&mut src, &[("room:A", b"a")]);
        let mut entries = src.export_scope_entries(SecretScope::Local).unwrap();
        entries.sort_by_key(|e| &e.secret_hash != key_list_secret().hash());
        assert_eq!(&entries[0].secret_hash, key_list_secret().hash());
        let bundle = seal_bundle(&entries, "local", &PASS).unwrap();

        let tmp = tempfile::tempdir().unwrap();
        let mut peer = new_store(tmp.path()).await;
        put_river(&mut peer, &[("room:C", b"c")]);
        // A directory where the value's temporary file goes makes its write fail.
        let blocked = peer
            .scope_dir(delegate(8).key(), &SecretScope::Local)
            .join(format!("{}.tmp", app_secret("room:A").encode()));
        std::fs::create_dir(&blocked).unwrap();

        assert!(import_bundle(&mut peer, &bundle, &PASS, &TargetScope::Local, false).is_err());
        assert_eq!(
            local(&peer, &key_list_secret()),
            river_key_list(&["room:C"])
        );
    }

    #[tokio::test]
    async fn key_lists_merge_in_a_user_scope_too() {
        let bundle = river_bundle(&[("room:A", b"a")]).await;
        let tmp = tempfile::tempdir().unwrap();
        let mut node = new_store(tmp.path()).await;
        let ctx = UserSecretContext::from_token(b"a-user-token");
        put(
            &mut node,
            ctx.scope(),
            &key_list_secret(),
            &river_key_list(&["room:C"]),
        );

        let target = TargetScope::user_from_token(b"a-user-token");
        import_bundle(&mut node, &bundle, &PASS, &target, false).unwrap();
        let stored = node
            .get_secret(delegate(8).key(), &key_list_secret(), ctx.scope())
            .unwrap();
        assert_eq!(*stored, river_key_list(&["room:C", "room:A"]));
    }

    /// A secret of the same shape that is known not to be a key list (here a
    /// list of trusted keys) must keep the peer's value.
    #[tokio::test]
    async fn a_named_secret_that_only_looks_like_a_key_list_is_kept() {
        let trusted = app_secret("trusted_keys");
        let src_dir = tempfile::tempdir().unwrap();
        let mut src = new_store(src_dir.path()).await;
        put(
            &mut src,
            SecretScope::Local,
            &trusted,
            &river_key_list(&["theirs"]),
        );
        let bundle = export_bundle(&src, SecretScope::Local, &PASS).unwrap();

        let tmp = tempfile::tempdir().unwrap();
        let mut peer = new_store(tmp.path()).await;
        let ours = river_key_list(&["ours"]);
        put(&mut peer, SecretScope::Local, &trusted, &ours);

        let report = import_bundle(&mut peer, &bundle, &PASS, &TargetScope::Local, false).unwrap();
        assert_eq!(report.imported, 0);
        assert_eq!(local(&peer, &trusted), ours);
    }

    /// While the stored names cannot be read, neither guess is safe: replacing a
    /// key list hides the peer's rooms, and combining could alter a secret that
    /// is not one. The stored value stays, even with `overwrite`, and importing
    /// again once the names are readable completes the move.
    #[tokio::test]
    async fn a_possible_key_list_is_kept_while_the_secret_names_are_unreadable() {
        for name in ["::key_index", "trusted_keys"] {
            let id = app_secret(name);
            let src_dir = tempfile::tempdir().unwrap();
            let mut src = new_store(src_dir.path()).await;
            put(
                &mut src,
                SecretScope::Local,
                &id,
                &river_key_list(&["theirs"]),
            );
            let bundle = export_bundle(&src, SecretScope::Local, &PASS).unwrap();

            for overwrite in [false, true] {
                let tmp = tempfile::tempdir().unwrap();
                let mut peer = new_store(tmp.path()).await;
                let ours = river_key_list(&["ours"]);
                put(&mut peer, SecretScope::Local, &id, &ours);
                // A directory in place of the file makes reading it fail.
                let names = peer.key_registry_path(delegate(8).key(), &SecretScope::Local);
                let saved = std::fs::read(&names).unwrap();
                std::fs::remove_file(&names).unwrap();
                std::fs::create_dir(&names).unwrap();

                let import = |peer: &mut SecretsStore| {
                    import_bundle(peer, &bundle, &PASS, &TargetScope::Local, overwrite).unwrap()
                };
                let report = import(&mut peer);
                assert_eq!(report.imported, 0, "{name}, overwrite={overwrite}");
                assert_eq!(report.skipped.len(), 1);
                assert_eq!(local(&peer, &id), ours, "{name}, overwrite={overwrite}");

                std::fs::remove_dir(&names).unwrap();
                std::fs::write(&names, saved).unwrap();
                import(&mut peer);
                let after = match (name, overwrite) {
                    ("::key_index", _) => river_key_list(&["ours", "theirs"]),
                    (_, true) => river_key_list(&["theirs"]),
                    (_, false) => ours,
                };
                assert_eq!(local(&peer, &id), after, "{name}, overwrite={overwrite}");
            }
        }
    }

    /// A corrupt name registry stays corrupt, so the list's form decides and the
    /// moved rooms still show.
    #[tokio::test]
    async fn key_lists_combine_when_the_name_registry_is_corrupt() {
        let bundle = river_bundle(&[("room:A", b"a")]).await;
        let tmp = tempfile::tempdir().unwrap();
        let mut peer = new_store(tmp.path()).await;
        put_river(&mut peer, &[("room:C", b"c")]);
        let names = peer.key_registry_path(delegate(8).key(), &SecretScope::Local);
        std::fs::write(&names, b"corrupt").unwrap();

        import_bundle(&mut peer, &bundle, &PASS, &TargetScope::Local, false).unwrap();
        assert_eq!(
            local(&peer, &key_list_secret()),
            river_key_list(&["room:C", "room:A"])
        );
    }

    /// A key list this node cannot parse is not rewritten: the import keeps it
    /// and reports it as skipped, as for any other secret.
    #[tokio::test]
    async fn an_unrecognised_peer_key_list_is_kept() {
        let bundle = river_bundle(&[("room:A", b"a")]).await;
        // A later format with a field this node does not know, and a list with
        // bytes after it: rewriting either would drop what is not understood.
        #[derive(Serialize)]
        struct LaterKeyIndex {
            keys: Vec<Vec<u8>>,
            version: u8,
        }
        let mut later = Vec::new();
        let index = LaterKeyIndex {
            keys: vec![b"room:C".to_vec()],
            version: 2,
        };
        ciborium::ser::into_writer(&index, &mut later).unwrap();
        let mut trailing = river_key_list(&["room:C"]);
        trailing.push(0);
        for unrecognised in [&b"not cbor"[..], &b""[..], &later, &trailing] {
            let tmp = tempfile::tempdir().unwrap();
            let mut peer = new_store(tmp.path()).await;
            put(
                &mut peer,
                SecretScope::Local,
                &key_list_secret(),
                unrecognised,
            );
            let report =
                import_bundle(&mut peer, &bundle, &PASS, &TargetScope::Local, false).unwrap();
            assert_eq!(report.skipped.len(), 1);
            assert_eq!(local(&peer, &key_list_secret()), unrecognised);
        }
    }

    /// The name Delta's delegate stores its site list under.
    fn site_list_secret() -> SecretsId {
        SecretsId::new(b"delta:known_sites".to_vec())
    }

    /// One entry of Delta's site list, declared as in Delta (`KnownSiteRecord`)
    /// rather than taken from the code under test, so the tests pin the format
    /// Delta stores.
    #[derive(Serialize)]
    struct DeltaSite {
        prefix: &'static str,
        name: &'static str,
        is_owner: bool,
        contract_key_b58: Option<&'static str>,
    }

    const REMOVED: &str = "\u{0000}__delta_removed__";

    fn owned(prefix: &'static str, name: &'static str) -> DeltaSite {
        DeltaSite {
            prefix,
            name,
            is_owner: true,
            contract_key_b58: Some("key"),
        }
    }

    fn visited(prefix: &'static str, name: &'static str) -> DeltaSite {
        DeltaSite {
            is_owner: false,
            ..owned(prefix, name)
        }
    }

    /// What Delta keeps in place of a site the user removed.
    fn removed(prefix: &'static str) -> DeltaSite {
        DeltaSite {
            prefix,
            name: REMOVED,
            is_owner: false,
            contract_key_b58: None,
        }
    }

    fn cbor(value: &impl Serialize) -> Vec<u8> {
        let mut out = Vec::new();
        ciborium::ser::into_writer(value, &mut out).unwrap();
        out
    }

    fn put_sites(store: &mut SecretsStore, sites: &[DeltaSite]) {
        put(
            store,
            SecretScope::Local,
            &site_list_secret(),
            &cbor(&sites),
        );
    }

    /// A bundle holding Delta's site list as the raw bytes `list`.
    async fn site_list_bundle(list: &[u8]) -> Vec<u8> {
        let tmp = tempfile::tempdir().unwrap();
        let mut store = new_store(tmp.path()).await;
        put(&mut store, SecretScope::Local, &site_list_secret(), list);
        export_bundle(&store, SecretScope::Local, &PASS).unwrap()
    }

    /// Import a bundle listing `website` into a peer listing `peer`, and return
    /// the peer's list afterwards with the report.
    async fn move_sites(
        website: &[DeltaSite],
        peer: &[DeltaSite],
        overwrite: bool,
    ) -> (Vec<u8>, ImportReport) {
        let bundle = site_list_bundle(&cbor(&website)).await;
        let tmp = tempfile::tempdir().unwrap();
        let mut store = new_store(tmp.path()).await;
        put_sites(&mut store, peer);
        let report =
            import_bundle(&mut store, &bundle, &PASS, &TargetScope::Local, overwrite).unwrap();
        (local(&store, &site_list_secret()), report)
    }

    /// The file name a live Delta node gave this secret. If the name hash the
    /// import looks for drifts from it, moved sites are hidden again.
    #[test]
    fn delta_site_list_has_the_id_seen_on_a_live_node() {
        assert_eq!(
            site_list_secret().encode(),
            "9Nwy3yCdsGtFTDsbk8QfjpD8FedcsRHYWSeQ9EutyVh6"
        );
    }

    /// Moving sites to a peer where Delta already had one used to keep the
    /// peer's list, so Delta never showed the moved sites. With `overwrite` it
    /// hid the peer's own site instead.
    #[tokio::test]
    async fn moved_sites_are_listed_when_delta_was_already_used_here() {
        let signing_key = SecretsId::new(b"signing key of A".to_vec());
        let src_dir = tempfile::tempdir().unwrap();
        let mut src = new_store(src_dir.path()).await;
        put(&mut src, SecretScope::Local, &signing_key, b"a");
        put_sites(
            &mut src,
            &[owned("A", "Moved One"), owned("B", "Moved Two")],
        );
        let bundle = export_bundle(&src, SecretScope::Local, &PASS).unwrap();

        for overwrite in [false, true] {
            let tmp = tempfile::tempdir().unwrap();
            let mut peer = new_store(tmp.path()).await;
            put_sites(&mut peer, &[owned("C", "Already Here")]);

            let report =
                import_bundle(&mut peer, &bundle, &PASS, &TargetScope::Local, overwrite).unwrap();

            assert_eq!(
                local(&peer, &site_list_secret()),
                cbor(&[
                    owned("C", "Already Here"),
                    owned("A", "Moved One"),
                    owned("B", "Moved Two"),
                ]),
                "overwrite={overwrite}"
            );
            assert_eq!(local(&peer, &signing_key), b"a");
            assert_eq!(report.imported, 2, "the signing key and the list");
            assert!(report.skipped.is_empty());
        }
    }

    /// A peer whose every site was removed still has a list, of markers only.
    #[tokio::test]
    async fn moved_sites_are_listed_beside_the_peers_removal_markers() {
        let (list, _) = move_sites(&[owned("A", "Moved")], &[removed("C")], false).await;
        assert_eq!(list, cbor(&[removed("C"), owned("A", "Moved")]));

        let (list, _) = move_sites(&[owned("A", "Moved")], &[], false).await;
        assert_eq!(list, cbor(&[owned("A", "Moved")]), "an empty list");
    }

    /// A site visited on the peer and owned on the website arrives with its
    /// signing key, so it must be listed as owned. The peer's name for it stays.
    #[tokio::test]
    async fn a_site_owned_on_either_side_is_listed_as_owned() {
        for overwrite in [false, true] {
            let (list, report) = move_sites(
                &[owned("A", "website name")],
                &[visited("A", "peer name"), visited("C", "other")],
                overwrite,
            )
            .await;
            assert_eq!(
                list,
                cbor(&[owned("A", "peer name"), visited("C", "other")]),
                "overwrite={overwrite}"
            );
            assert_eq!(report.imported, 1);

            let (list, _) = move_sites(
                &[visited("A", "website name")],
                &[owned("A", "peer name")],
                overwrite,
            )
            .await;
            assert_eq!(
                list,
                cbor(&[owned("A", "peer name")]),
                "overwrite={overwrite}"
            );
        }
    }

    /// A removal on the peer is not undone by the move, and a removal on the
    /// website does not take a site away from the peer.
    #[tokio::test]
    async fn removal_markers_never_change_what_the_peer_lists() {
        for overwrite in [false, true] {
            let (list, _) = move_sites(&[owned("A", "Moved")], &[removed("A")], overwrite).await;
            assert_eq!(list, cbor(&[removed("A")]), "overwrite={overwrite}");

            let (list, _) = move_sites(
                &[removed("A"), removed("B")],
                &[visited("A", "Here")],
                overwrite,
            )
            .await;
            assert_eq!(
                list,
                cbor(&[visited("A", "Here"), removed("B")]),
                "overwrite={overwrite}"
            );

            // A marker says nothing about ownership, whatever its flag holds.
            let marker = DeltaSite {
                is_owner: true,
                ..removed("A")
            };
            let (list, _) = move_sites(&[marker], &[visited("A", "Here")], overwrite).await;
            assert_eq!(list, cbor(&[visited("A", "Here")]), "overwrite={overwrite}");
        }
    }

    /// Replacing the peer's list with a shorter one would hide its other sites.
    #[tokio::test]
    async fn overwriting_import_with_a_shorter_site_list_hides_nothing() {
        let (list, _) = move_sites(
            &[owned("C", "website name")],
            &[owned("C", "peer name"), owned("D", "Other")],
            true,
        )
        .await;
        assert_eq!(list, cbor(&[owned("C", "peer name"), owned("D", "Other")]));
    }

    /// Lists saved by early versions of Delta have no `contract_key_b58`.
    #[tokio::test]
    async fn site_records_without_a_contract_key_are_combined() {
        #[derive(Serialize)]
        struct EarlySite {
            prefix: &'static str,
            name: &'static str,
            is_owner: bool,
        }
        let early = |prefix| {
            cbor(&[EarlySite {
                prefix,
                name: "Early",
                is_owner: true,
            }])
        };
        let bundle = site_list_bundle(&early("A")).await;
        let tmp = tempfile::tempdir().unwrap();
        let mut peer = new_store(tmp.path()).await;
        put(
            &mut peer,
            SecretScope::Local,
            &site_list_secret(),
            &early("C"),
        );

        import_bundle(&mut peer, &bundle, &PASS, &TargetScope::Local, false).unwrap();
        let keyless = |prefix| DeltaSite {
            contract_key_b58: None,
            ..owned(prefix, "Early")
        };
        assert_eq!(
            local(&peer, &site_list_secret()),
            cbor(&[keyless("C"), keyless("A")])
        );
    }

    /// A list this node cannot parse, on either side, follows the ordinary rule:
    /// rewriting it would drop what is not understood.
    #[tokio::test]
    async fn unrecognised_site_lists_follow_the_ordinary_rule() {
        #[derive(Serialize)]
        struct LaterSite {
            prefix: &'static str,
            name: &'static str,
            is_owner: bool,
            contract_key_b58: Option<&'static str>,
            pinned: bool,
        }
        let later = cbor(&[LaterSite {
            prefix: "C",
            name: "Later",
            is_owner: true,
            contract_key_b58: None,
            pinned: true,
        }]);
        let known = cbor(&[owned("A", "Known")]);
        let mut trailing = known.clone();
        trailing.push(0);
        for unrecognised in [&b"not cbor"[..], &b""[..], &later, &trailing] {
            for (website, peer) in [(&known[..], unrecognised), (unrecognised, &known[..])] {
                let bundle = site_list_bundle(website).await;
                for overwrite in [false, true] {
                    let tmp = tempfile::tempdir().unwrap();
                    let mut store = new_store(tmp.path()).await;
                    put(&mut store, SecretScope::Local, &site_list_secret(), peer);
                    let report =
                        import_bundle(&mut store, &bundle, &PASS, &TargetScope::Local, overwrite)
                            .unwrap();
                    let kept = if overwrite { website } else { peer };
                    assert_eq!(local(&store, &site_list_secret()), kept);
                    assert_eq!(report.imported, usize::from(overwrite));
                }
            }
        }
    }

    #[tokio::test]
    async fn a_second_move_adds_new_sites_and_repeating_it_changes_nothing() {
        let first = site_list_bundle(&cbor(&[owned("A", "One")])).await;
        let second = site_list_bundle(&cbor(&[owned("A", "One"), owned("B", "Two")])).await;
        let tmp = tempfile::tempdir().unwrap();
        let mut peer = new_store(tmp.path()).await;
        let both = cbor(&[owned("A", "One"), owned("B", "Two")]);

        import_bundle(&mut peer, &first, &PASS, &TargetScope::Local, false).unwrap();
        import_bundle(&mut peer, &second, &PASS, &TargetScope::Local, false).unwrap();
        assert_eq!(local(&peer, &site_list_secret()), both);

        let report = import_bundle(&mut peer, &second, &PASS, &TargetScope::Local, false).unwrap();
        assert_eq!(report.imported, 0);
        assert_eq!(report.skipped.len(), 1);
        assert_eq!(local(&peer, &site_list_secret()), both);
    }

    #[tokio::test]
    async fn site_lists_merge_in_a_user_scope_too() {
        let bundle = site_list_bundle(&cbor(&[owned("A", "Moved")])).await;
        let tmp = tempfile::tempdir().unwrap();
        let mut node = new_store(tmp.path()).await;
        let ctx = UserSecretContext::from_token(b"a-user-token");
        put(
            &mut node,
            ctx.scope(),
            &site_list_secret(),
            &cbor(&[owned("C", "Here")]),
        );

        let target = TargetScope::user_from_token(b"a-user-token");
        import_bundle(&mut node, &bundle, &PASS, &target, false).unwrap();
        let stored = node
            .get_secret(delegate(8).key(), &site_list_secret(), ctx.scope())
            .unwrap();
        assert_eq!(*stored, cbor(&[owned("C", "Here"), owned("A", "Moved")]));
    }

    /// Delta must not list a site whose signing key failed to arrive.
    #[tokio::test]
    async fn an_import_that_fails_on_a_value_leaves_the_site_list_alone() {
        let signing_key = SecretsId::new(b"signing key of A".to_vec());
        // The list goes first in the bundle, so passing depends on the import's
        // order and not on the export's.
        let src_dir = tempfile::tempdir().unwrap();
        let mut src = new_store(src_dir.path()).await;
        put(&mut src, SecretScope::Local, &signing_key, b"a");
        put_sites(&mut src, &[owned("A", "Moved")]);
        let mut entries = src.export_scope_entries(SecretScope::Local).unwrap();
        entries.sort_by_key(|e| &e.secret_hash != site_list_secret().hash());
        assert_eq!(&entries[0].secret_hash, site_list_secret().hash());
        let bundle = seal_bundle(&entries, "local", &PASS).unwrap();

        let tmp = tempfile::tempdir().unwrap();
        let mut peer = new_store(tmp.path()).await;
        put_sites(&mut peer, &[owned("C", "Here")]);
        // A directory where the value's temporary file goes makes its write fail.
        let blocked = peer
            .scope_dir(delegate(8).key(), &SecretScope::Local)
            .join(format!("{}.tmp", signing_key.encode()));
        std::fs::create_dir(&blocked).unwrap();

        assert!(import_bundle(&mut peer, &bundle, &PASS, &TargetScope::Local, false).is_err());
        assert_eq!(
            local(&peer, &site_list_secret()),
            cbor(&[owned("C", "Here")])
        );
    }

    /// Only the secret Delta names is a site list, whatever another one holds.
    #[tokio::test]
    async fn a_secret_that_only_looks_like_a_site_list_is_kept() {
        let other = SecretsId::new(b"other:known_sites".to_vec());
        let src_dir = tempfile::tempdir().unwrap();
        let mut src = new_store(src_dir.path()).await;
        put(
            &mut src,
            SecretScope::Local,
            &other,
            &cbor(&[owned("A", "Theirs")]),
        );
        let bundle = export_bundle(&src, SecretScope::Local, &PASS).unwrap();

        let tmp = tempfile::tempdir().unwrap();
        let mut peer = new_store(tmp.path()).await;
        let ours = cbor(&[owned("C", "Ours")]);
        put(&mut peer, SecretScope::Local, &other, &ours);
        import_bundle(&mut peer, &bundle, &PASS, &TargetScope::Local, false).unwrap();
        assert_eq!(local(&peer, &other), ours);
    }

    fn read_local(store: &SecretsStore, d: &Delegate<'static>, hash: &[u8; 32]) -> Vec<u8> {
        // Read by reconstructing the SecretsId path via the by-hash helper is
        // not public; instead enumerate and find by hash.
        let entries = store.export_scope_entries(SecretScope::Local).unwrap();
        entries
            .into_iter()
            .find(|e| &e.secret_hash == hash && e.delegate_key == *d.key())
            .map(|e| e.plaintext.to_vec())
            .expect("secret present at Local scope")
    }

    fn contains(haystack: &[u8], needle: &[u8]) -> bool {
        haystack.windows(needle.len()).any(|w| w == needle)
    }
}
