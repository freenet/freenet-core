//! Core [`SecretsStore`] type, [`SecretStoreError`], [`Encryption`],
//! [`ExportSecretEntry`], [`ExportScopeError`], and all `impl SecretsStore`
//! methods, plus the `decrypt_secret_blob` / `log_legacy_decrypt` helpers
//! and the `#[cfg(test)]` test module.

use std::{
    collections::{HashMap, HashSet},
    fs,
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
    // Wall-clock SystemTime (not the project-wide TimeSource trait) is the
    // correct abstraction here: thin_snapshots compares "now" against
    // file-name epoch_ms values that must remain meaningful across process
    // restarts. TimeSource returns simulation-relative Duration, which has
    // no stable epoch and can't be compared to persisted timestamps.
    time::SystemTime,
};

use aes_gcm::KeyInit;
use chacha20poly1305::{
    AeadCore, Error as EncryptionError, XChaCha20Poly1305, XNonce,
    aead::{Aead, OsRng},
};
use dashmap::DashMap;
use freenet_stdlib::prelude::*;

use hkdf::Hkdf;
use sha2::Sha256;
use zeroize::Zeroizing;

use crate::config::{KEK_SIZE, KekBackendKind, Secrets, ensure_kek_loaded};
use crate::contract::storages::Storage;

use super::super::RuntimeResult;
use super::super::secret_snapshots::{
    RestoreError, RetentionPolicy, SNAPSHOTS_DIR, SnapshotMetadata, list_snapshots,
    reclaimable_snapshots, restore_snapshot_file, snapshot_active_value, snapshot_dir_for,
    snapshot_dir_for_encoded, thin_snapshots,
};

use super::host_key;
use super::kek_check::{self, BlobCensus, CheckAction, CheckFile, KekCheckState};
use super::quota::{
    DEFAULT_LOCAL_DELEGATE_SECRET_QUOTA_BYTES, LOCAL_QUOTA_TRACKER, QuotaCommit,
    USER_QUOTA_TRACKER, apply_signed_delta, local_file_charge,
};
use super::read_failures;
#[cfg(test)]
use super::sweep::USERS_DIR;
use super::sweep::{
    create_owner_only, decode_bs58_32, ensure_owner_only_dir, ensure_owner_only_tree,
};
#[cfg(test)]
use super::user::UserSecretContext;
use super::user::{SecretScope, UserId};

/// `tracing::warn!` for a diagnostic a guest's writes and reads can trigger
/// repeatedly (a full key registry, a disk or registry fault). Each call site
/// logs on its 1st, 2nd, 4th, 8th, ... occurrence since process start, with the
/// running count in the `occurrences` field, so a guest looping on the
/// condition cannot flood the log.
macro_rules! warn_throttled {
    ($($arg:tt)+) => {{
        static OCCURRENCES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let total = OCCURRENCES.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
        if total.is_power_of_two() {
            tracing::warn!(occurrences = total, $($arg)+);
        }
    }};
}

/// Environment variable that disables snapshot-on-write for delegate secrets.
/// Snapshots are on by default; this is only for ops who explicitly want the
/// previous behavior (e.g. extreme disk-pressure scenarios).
const DISABLE_SNAPSHOTS_ENV: &str = "FREENET_DISABLE_SECRET_SNAPSHOTS";

/// On-disk format version byte for ciphertext blobs.
///
/// Layout: `[VERSION_V1][24-byte XNonce][AEAD ciphertext + 16-byte tag]`.
///
/// The version byte exists so the read path can distinguish files written
/// under the new per-write-nonce format from legacy files (which were a
/// raw AEAD blob using the per-delegate registration nonce). A legacy
/// file starts with the first byte of AEAD output — uniformly random —
/// so there is a 1/256 chance of a legacy file starting with this byte.
/// `get_secret` handles that ambiguity by falling back to a legacy decrypt
/// if the new-format parse fails.
const VERSION_V1: u8 = 0x01;

/// Number of bytes of overhead the new on-disk format adds on top of the
/// raw AEAD ciphertext: 1 version byte + 24-byte XNonce.
const HEADER_LEN: usize = 1 + 24;

/// Length of the AEAD authentication tag (Poly1305) appended to every
/// ciphertext. XChaCha20-Poly1305's ciphertext is `plaintext.len() + TAG_LEN`,
/// so an on-disk blob is `HEADER_LEN + plaintext.len() + TAG_LEN`. Used by the
/// per-user quota footprint accounting (#4561) to project the `.keys` registry
/// file's exact on-disk size after adding a key, WITHOUT re-encrypting.
const TAG_LEN: usize = 16;

type SecretKey = [u8; 32];

/// File name (inside a scope directory) of the encrypted registry that maps
/// each stored secret's hash to its raw key bytes. Needed for key enumeration
/// (`list_secret_keys`): the durable index only retains the 32-byte Blake3
/// hash, and the secret filenames are hash-derived, so the raw key the
/// delegate originally supplied (e.g. `room:<owner_vk>`) is recoverable
/// nowhere else. The registry lives INSIDE the scope dir, so a Local and a
/// per-user registry are automatically isolated, and it is encrypted with the
/// SAME scope DEK as the secret values — raw keys never sit in plaintext at
/// rest, preserving the pre-existing privacy posture (only hashes were ever
/// plaintext, in the ReDb index).
use super::kek_check::KEY_REGISTRY_FILE;

/// Maximum number of raw keys retained per scope in the enumeration registry.
/// This bounds the registry's memory and on-disk size against a delegate that
/// stores an unbounded key family (the #3798 amplification class). Once the
/// cap is reached, NEW distinct keys are still stored as secrets and remain
/// readable by their (hash-derived) path, but they are not added to the
/// enumeration registry, so `list_secret_keys` returns a bounded, truncated
/// view rather than growing without limit. Sized generously so realistic key
/// families (River rooms, per-contact records) enumerate fully.
const MAX_REGISTERED_KEYS_PER_SCOPE: usize = 4096;

/// Largest secret key (the raw `SecretsId` bytes) a delegate may store through
/// the `set_secret` host function. Real keys are short (River uses
/// `room:<owner_vk>`, about 50 bytes); the bound keeps the `.keys` enumeration
/// registry, which holds every raw key, small enough to read in one piece.
pub(crate) const MAX_SECRET_KEY_BYTES: usize = 1024;

/// Largest secret value a delegate may store through the `set_secret` host
/// function.
pub(crate) const MAX_SECRET_VALUE_BYTES: usize = 16 * 1024 * 1024;

/// An upper bound on the `.keys` registry file this code writes. The registry
/// holds at most [`MAX_REGISTERED_KEYS_PER_SCOPE`] keys of at most
/// [`MAX_SECRET_KEY_BYTES`] each (longer keys are not registered), plus a
/// 4-byte length per entry and the blob header and tag: about 4.2 MiB. Nothing
/// reads this constant at run time; it pins the assertion below, which fails
/// the build if the caps above are raised past it. The size a reader accepts is
/// [`MAX_LEGACY_KEY_REGISTRY_FILE_BYTES`].
const MAX_KEY_REGISTRY_FILE_BYTES: u64 = 8 * 1024 * 1024;

/// Largest `.keys` registry file `read_key_registry` will load. Releases before
/// [`MAX_SECRET_KEY_BYTES`] capped the number of registered keys but not their
/// length, so a registry they wrote can exceed [`MAX_KEY_REGISTRY_FILE_BYTES`]
/// legitimately. Such a registry is loaded up to this bound with its keys over
/// [`MAX_SECRET_KEY_BYTES`] dropped from enumeration (their values stay
/// readable), and the next registry write stores the shorter list. A file past
/// this bound is reported as malformed instead of being allocated in full.
const MAX_LEGACY_KEY_REGISTRY_FILE_BYTES: u64 = 64 * 1024 * 1024;

const _: () = assert!(
    (HEADER_LEN + TAG_LEN + MAX_REGISTERED_KEYS_PER_SCOPE * (4 + MAX_SECRET_KEY_BYTES)) as u64
        <= MAX_KEY_REGISTRY_FILE_BYTES
);

#[derive(thiserror::Error)]
pub enum SecretStoreError {
    #[error("encryption error: {0}")]
    Encryption(EncryptionError),
    #[error("{0}")]
    IO(#[from] std::io::Error),
    #[error("missing cipher")]
    MissingCipher,
    #[error("missing secret: {0}")]
    MissingSecret(SecretsId),
    /// A write was REFUSED because a blob already exists at the key and does
    /// not authenticate (corruption, or a KEK or key mismatch), or could not
    /// be read to find out (#6323). Reads of such a blob report the secret as
    /// absent, so a delegate that initialises state on "absent" would
    /// otherwise replace data that may still be recoverable. `remove_secret`
    /// is the recovery path and is never refused for this reason.
    #[error("refusing to overwrite an existing secret that does not authenticate: {0}")]
    ExistingBlobUnauthenticated(SecretsId),
    /// A Local-scope write or remove was REFUSED because the node KEK does not
    /// match `secrets_dir/kek_check` (#6368): the secrets on disk were written
    /// under a different KEK. Restore the right KEK, or run
    /// `freenet secrets kek-reset` with the node stopped.
    #[error(
        "refusing to change Local-scope secrets: the node KEK does not match the one that wrote \
         them (kek_check). Restore the right KEK, or run `freenet secrets kek-reset` with the \
         node stopped"
    )]
    KekMismatch,
    /// No snapshot file matched the requested `timestamp_ms` in the
    /// secret's `.snapshots/{secret_id}/` directory. Distinct from
    /// `IO`/`MissingSecret` so the CLI (issue #4036) can surface a
    /// "no such snapshot, try `list_snapshots` first" message instead
    /// of a generic filesystem error.
    #[error("no snapshot for secret {key} at timestamp_ms {timestamp_ms}")]
    SnapshotNotFound { key: SecretsId, timestamp_ms: u64 },
    /// A per-user ([`SecretScope::User`]) write was REJECTED because it would
    /// push the user's TOTAL on-disk footprint over their configured quota
    /// (#4561, P5 of #4381). Hosted mode only — [`SecretScope::Local`] is never
    /// quota-checked, so single-user nodes can never see this.
    ///
    /// "Total footprint" is everything a hosted user controls under their
    /// `users/<user_id>/` tree across all delegates: the active secret-value
    /// blobs PLUS the per-(delegate,user) `.keys` enumeration registry files.
    /// Secret-value snapshots are DISABLED for the per-user scope (hosted users
    /// are transient and don't need overwrite/rollback history), so there is no
    /// `.snapshots/` growth vector to charge. Together this makes the footprint
    /// provably bounded by `limit`.
    ///
    /// REJECT-on-full, never evict: per-user secrets are authoritative identity
    /// and room keys, not a reconstructible cache, so dropping an existing one
    /// to make room would destroy real data. The delegate sees `set_secret`
    /// fail (mapped to `ERR_STORAGE_FAILED`) and can surface the condition to
    /// the user.
    ///
    /// The three numbers are non-secret byte counts (a user's storage
    /// footprint, their limit, and the size of the rejected blob) — they name
    /// no key material and are safe to log/return.
    #[error(
        "per-user secret quota exceeded: used {used} bytes, limit {limit} bytes, attempted {attempted} more bytes"
    )]
    QuotaExceeded {
        used: u64,
        limit: u64,
        attempted: u64,
    },
    /// A Local-scope write was REJECTED because it would grow the delegate's
    /// Local footprint (value blobs, `.keys` and `.snapshots/` under its
    /// directory, excluding `users/`) past the per-delegate quota. Only growth
    /// is refused: a delegate already over the quota keeps its data, can read
    /// it, and can overwrite with values that do not grow the footprint.
    /// Nothing is evicted. The numbers are byte counts in the quota's
    /// per-file charge units.
    #[error(
        "delegate secret quota exceeded: used {used} bytes, limit {limit} bytes, attempted {attempted} more bytes"
    )]
    DelegateQuotaExceeded {
        used: u64,
        limit: u64,
        attempted: u64,
    },
}

impl std::fmt::Debug for SecretStoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Encryption(err) => f.debug_tuple("Encryption").field(err).finish(),
            Self::IO(err) => f.debug_tuple("IO").field(err).finish(),
            Self::MissingCipher => f.write_str("MissingCipher"),
            Self::MissingSecret(id) => f
                .debug_tuple("MissingSecret")
                .field(&format_args!("{id}"))
                .finish(),
            Self::ExistingBlobUnauthenticated(id) => f
                .debug_tuple("ExistingBlobUnauthenticated")
                .field(&format_args!("{id}"))
                .finish(),
            Self::KekMismatch => f.write_str("KekMismatch"),
            Self::SnapshotNotFound { key, timestamp_ms } => f
                .debug_struct("SnapshotNotFound")
                .field("key", &format_args!("{key}"))
                .field("timestamp_ms", timestamp_ms)
                .finish(),
            Self::QuotaExceeded {
                used,
                limit,
                attempted,
            } => f
                .debug_struct("QuotaExceeded")
                .field("used", used)
                .field("limit", limit)
                .field("attempted", attempted)
                .finish(),
            Self::DelegateQuotaExceeded {
                used,
                limit,
                attempted,
            } => f
                .debug_struct("DelegateQuotaExceeded")
                .field("used", used)
                .field("limit", limit)
                .field("attempted", attempted)
                .finish(),
        }
    }
}

#[derive(Clone)]
struct Encryption {
    cipher: XChaCha20Poly1305,
    /// Per-delegate fallback nonce. Used ONLY by the legacy-decrypt
    /// fallback in `get_secret` for files written before the per-write-nonce
    /// format landed (see `VERSION_V1`). New writes generate a fresh
    /// random nonce per call to `store_secret`.
    ///
    /// Despite the historical name, this is NOT a client's `RegisterDelegate`
    /// nonce: since #4146 that value is discarded and never reaches here. The
    /// only values it ever holds are all-zeros (both HKDF-derived DEKs), the
    /// operator-configured nonce in `default_encryption`, and
    /// `LEGACY_DEFAULT_NONCE` in `legacy_migration_encryption`.
    legacy_nonce: XNonce,
}

/// Storage layer for delegate secrets and their snapshot history.
///
/// **Synchronization.** This type is NOT internally synchronized.
/// `store_secret` and `remove_secret` take `&mut self` so the borrow
/// checker forbids concurrent writes against the same instance, and
/// `get_secret` taking `&self` cannot run concurrently with a write
/// either. If a future caller wraps this type in interior mutability
/// (e.g. `Arc<Mutex<SecretsStore>>`), they must hold the lock across
/// the snapshot+rename+index sequence in `store_secret`; otherwise two
/// concurrent writes for the same `(delegate, secret_id)` could race
/// on the snapshot path or the active-file rename window.
pub struct SecretsStore {
    base_path: PathBuf,
    #[allow(unused)]
    secrets: Secrets,
    /// Node KEK loaded from the configured backend (OS keyring, systemd
    /// credential, or `secrets_dir/node_kek`). Held in a `Zeroizing`
    /// buffer so it is wiped from memory when the store is dropped.
    /// Used as the master key for the HKDF derivation of per-delegate
    /// DEKs. See `derive_delegate_dek`.
    kek: Zeroizing<[u8; KEK_SIZE]>,
    /// Backend that currently holds [`Self::kek`]. Surfaced through
    /// `fdev secrets kek-status` and recorded in
    /// `secrets_dir/kek_backend` so transient outages of a stronger
    /// backend cannot silently demote the node to a weaker one.
    kek_backend: KekBackendKind,
    /// Result of checking [`Self::kek`] against `secrets_dir/kek_check` at
    /// startup (#6368). In [`KekCheckState::Mismatch`] every Local-scope
    /// write and remove is refused: the blobs on disk were written under a
    /// different KEK, and writing or deleting under this one would destroy
    /// data that becomes readable again once the right KEK is restored.
    kek_check: KekCheckState,
    /// Per-delegate encryption keys. Every entry is the DEK derived
    /// from the node KEK via HKDF-SHA256 ([`Self::derive_delegate_dek`]);
    /// there is no second source. Since #4140 / #4146 a client-supplied
    /// cipher CANNOT land here: `register_delegate` still accepts the
    /// `cipher` + `nonce` fields for wire-format compatibility with older
    /// clients, but discards their values and caches the derived DEK
    /// instead — accepting them would let a malicious or buggy client
    /// substitute a key the operator does not control. Callers may send
    /// anything (including zero bytes) in those fields. Pinned by
    /// `register_delegate_discards_client_supplied_cipher`.
    ///
    /// Cache-only; never persisted. On restart the map is empty and is
    /// repopulated by `register_delegate` or by the first `store_secret`
    /// for each delegate; `get_secret` takes `&self` and so re-derives
    /// per call without caching (see `cipher_for_read`).
    ciphers: std::collections::HashMap<DelegateKey, Encryption>,
    /// In-memory index: DelegateKey -> Set of secret key hashes.
    /// Populated from ReDb on startup and kept in sync with it; never
    /// updated unless the corresponding ReDb write succeeded.
    key_to_secret_part: Arc<DashMap<DelegateKey, HashSet<SecretKey>>>,
    /// ReDb storage for persistent index. The per-user index is read from here
    /// each time ([`Self::user_index`]) and never mirrored in memory: the
    /// inactive-user reclaim deletes its rows and cannot reach a live store.
    db: Storage,
    default_encryption: Encryption,
    /// Last-resort decrypt fallback seeded with the historical
    /// `LEGACY_DEFAULT_CIPHER` + `LEGACY_DEFAULT_NONCE` pair (the world-
    /// known constants that `freenet-stdlib` 0.8.0 removed).
    ///
    /// Used ONLY by `decrypt_secret_blob` for pre-#4143 on-disk files
    /// that were written under the default-cipher fallback path.
    /// Without this, a node that auto-generated a fresh cipher on
    /// upgrade (the new `SecretArgs::build` behavior) would be unable
    /// to read pre-existing default-encrypted delegate secrets across
    /// the restart, because `default_encryption.cipher` is now the
    /// auto-generated value and `register_delegate` (which would
    /// otherwise supply the legacy cipher) has not yet been called by
    /// any client.
    ///
    /// `None` only when the build path explicitly disabled migration
    /// (currently never; reserved for a future "drop migration support"
    /// release).
    legacy_migration_encryption: Option<Encryption>,
    /// Snapshot retention policy. Snapshots are taken before any overwrite
    /// of an existing secret so a buggy delegate or accidental write cannot
    /// silently destroy prior values.
    retention: RetentionPolicy,
    snapshots_enabled: bool,
    /// Cap on raw keys retained per scope in the enumeration registry.
    /// Defaults to [`MAX_REGISTERED_KEYS_PER_SCOPE`]; lowered by tests to
    /// exercise the at-cap path without writing thousands of secrets.
    max_registered_keys_per_scope: usize,
    /// Per-user on-disk secret-byte quota in bytes (#4561, P5 of #4381).
    /// `0` disables enforcement (the default for [`SecretsStore::new`], so
    /// every existing call site — and the Local-only single-user path — is
    /// unaffected). Production wires the operator-configured value in via
    /// [`Self::with_user_quota`]. ENFORCED ONLY for [`SecretScope::User`];
    /// [`SecretScope::Local`] is never quota-checked.
    ///
    /// The limit is a per-store field (not global) because it comes from the
    /// node's `Config`; every production store in the process reads the SAME
    /// config so they all carry the same limit, while the per-user *counters*
    /// they enforce it against live in the process-global [`QuotaTracker`].
    user_quota_limit_bytes: u64,
    /// Per-delegate quota for [`SecretScope::Local`] storage, in bytes; `0`
    /// disables it. Defaults to [`DEFAULT_LOCAL_DELEGATE_SECRET_QUOTA_BYTES`]
    /// so every store, including the CLI's, enforces it; production passes the
    /// operator value via [`Self::with_local_delegate_quota`]. Counters live
    /// in the process-global [`LOCAL_QUOTA_TRACKER`].
    local_quota_limit_bytes: u64,
}

/// HKDF info string for per-delegate DEK derivation. Versioned (`v1`)
/// so a future derivation-algorithm change can rotate via this string
/// without rotating the KEK itself.
const DEK_HKDF_INFO: &[u8] = b"freenet-delegate-dek-v1";

/// HKDF info string for the per-user DEK derivation (the [`SecretScope::User`]
/// path). Distinct from [`DEK_HKDF_INFO`] so the two derivations can never
/// collide even if a `dek_secret` ever equalled the node KEK by accident.
/// Versioned (`user-v1`) on the same rotation discipline as the local info.
const USER_DEK_HKDF_INFO: &[u8] = b"freenet-delegate-dek-user-v1";
impl SecretsStore {
    pub fn new(secrets_dir: PathBuf, secrets: Secrets, db: Storage) -> RuntimeResult<Self> {
        std::fs::create_dir_all(&secrets_dir).map_err(|err| {
            tracing::error!("error creating secrets dir: {err}");
            err
        })?;

        // Tighten directory permissions to owner-only. Cheap to do
        // unconditionally; a pre-existing 0o755 directory from a node
        // upgraded across this commit gets fixed in one restart.
        if let Err(e) = ensure_owner_only_dir(&secrets_dir) {
            tracing::warn!(
                path = %secrets_dir.display(),
                error = %e,
                "failed to tighten secrets-dir permissions; continuing"
            );
        }

        // Load (or resolve + provision) the node KEK. First start picks
        // a backend from the OS-keyring → systemd-credential → file
        // chain; subsequent starts read the recorded backend marker and
        // load strictly from there (no silent demotion). `OsRng` is the
        // documented exception to the GlobalRng rule for cryptographic
        // key material (see `.claude/rules/code-style.md`).
        //
        // An app that embeds the node may hold the KEK instead. That is
        // resolved here, not earlier, because `db` is already open: redb
        // allows one opener, so no other node can be using this directory
        // while its key moves.
        let generate = || {
            use chacha20poly1305::aead::OsRng;
            use chacha20poly1305::aead::rand_core::RngCore;
            let mut kek = Zeroizing::new([0u8; KEK_SIZE]);
            OsRng.fill_bytes(kek.as_mut_slice());
            kek
        };
        let (kek_backend, kek) = match &secrets.host_key_store {
            Some(host) => host_key::resolve(&secrets_dir, &secrets, host.0.as_ref(), generate),
            None => ensure_kek_loaded(&secrets_dir, generate),
        }
        .map_err(|e| {
            tracing::error!("failed to load node KEK: {e}");
            std::io::Error::other(format!("KEK load failed: {e}"))
        })?;

        let kek_check = establish_kek_check(&secrets_dir, &kek, &secrets);
        kek_check::note_state(kek_check);

        // Load index from ReDb
        let key_to_secret_part = Arc::new(crate::util::compact_dashmap());
        match db.load_all_secrets_index() {
            Ok(entries) => {
                for (delegate_key, secret_keys) in entries {
                    if secret_keys.is_empty() {
                        continue;
                    }
                    let secret_set: HashSet<SecretKey> = secret_keys.into_iter().collect();
                    key_to_secret_part.insert(delegate_key, secret_set);
                }
                tracing::debug!(
                    "Loaded {} secrets index entries from ReDb",
                    key_to_secret_part.len()
                );
            }
            Err(e) => {
                tracing::warn!("Failed to load secrets index from ReDb: {e}");
            }
        }

        // Seed the legacy-migration fallback with the historical
        // (LEGACY_DEFAULT_CIPHER, LEGACY_DEFAULT_NONCE) pair regardless
        // of what the operator's configured `secrets` carries. This is
        // the only path that lets pre-#4143 on-disk files written under
        // the world-known default constants remain decryptable on a
        // node whose `default_encryption.cipher` is now the
        // auto-generated random cipher (post-stdlib-0.8.0 upgrade).
        use crate::config::{LEGACY_DEFAULT_CIPHER, LEGACY_DEFAULT_NONCE};
        let legacy_migration_encryption = Some(Encryption {
            cipher: XChaCha20Poly1305::new((&LEGACY_DEFAULT_CIPHER).into()),
            legacy_nonce: LEGACY_DEFAULT_NONCE.into(),
        });

        Ok(Self {
            base_path: secrets_dir,
            kek,
            kek_backend,
            kek_check,
            ciphers: std::collections::HashMap::new(),
            key_to_secret_part,
            db,
            default_encryption: Encryption {
                cipher: secrets.cipher(),
                legacy_nonce: secrets.nonce(),
            },
            legacy_migration_encryption,
            secrets,
            // `from_env`, NOT `default`: the per-secret byte budget is
            // operator-overridable via `SNAPSHOT_BUDGET_ENV`, and `default`
            // is deliberately pure. Pinned by
            // `secrets_store_new_uses_env_aware_retention`.
            retention: RetentionPolicy::from_env(),
            snapshots_enabled: std::env::var_os(DISABLE_SNAPSHOTS_ENV).is_none(),
            max_registered_keys_per_scope: MAX_REGISTERED_KEYS_PER_SCOPE,
            // Quota OFF by default. Production opts in via `with_user_quota`
            // from the operator config; every other call site (tests, the CLI,
            // the export harness) keeps enforcement disabled, so the Local
            // single-user path is byte-for-byte unchanged.
            user_quota_limit_bytes: 0,
            local_quota_limit_bytes: DEFAULT_LOCAL_DELEGATE_SECRET_QUOTA_BYTES,
        })
    }

    /// Set the per-delegate Local-scope secret quota in bytes (`0` disables)
    /// and return the store.
    pub fn with_local_delegate_quota(mut self, limit_bytes: u64) -> Self {
        self.local_quota_limit_bytes = limit_bytes;
        self
    }

    /// Set the per-user on-disk secret-byte quota (#4561, P5 of #4381) and
    /// return the store. `0` disables enforcement. Builder-style so the ~50
    /// existing `SecretsStore::new(..)` call sites need no change — only the
    /// production construction path (`get_runtime_stores`) and the quota tests
    /// opt in. The limit only ever governs [`SecretScope::User`] writes.
    pub fn with_user_quota(mut self, limit_bytes: u64) -> Self {
        self.user_quota_limit_bytes = limit_bytes;
        self
    }

    /// Return the backend currently holding the node KEK. Surfaced via
    /// `fdev secrets kek-status` so operators can see whether they are
    /// running with the strong (keyring/systemd) or weak (file) backend.
    pub fn kek_backend(&self) -> KekBackendKind {
        self.kek_backend
    }

    /// Whether the node KEK matched `secrets_dir/kek_check` at startup (#6368).
    pub fn kek_check_state(&self) -> KekCheckState {
        self.kek_check
    }

    /// Refuse a Local-scope mutation while the KEK is known to be mismatched
    /// (#6368). User-scope secrets are keyed by the user's token, not the
    /// node KEK, so they are never refused here.
    fn refuse_if_kek_mismatched(
        &self,
        delegate: &DelegateKey,
        scope: &SecretScope<'_>,
    ) -> Result<(), SecretStoreError> {
        if self.kek_check == KekCheckState::Mismatch && matches!(scope, SecretScope::Local) {
            note_refused_under_kek_mismatch(delegate);
            return Err(SecretStoreError::KekMismatch);
        }
        Ok(())
    }

    /// Derive the per-delegate DEK from the node KEK via HKDF-SHA256.
    ///
    /// HKDF inputs:
    ///
    /// - `ikm` = node KEK (32 bytes from the configured backend).
    /// - `salt` = `delegate_key.encode()`, the bs58 encoding of the
    ///   32-byte instance key (`DelegateKey::key`), i.e.
    ///   `blake3(params || wasm_code)`. The companion `code_hash`
    ///   field is NOT included in the salt — it's redundant because
    ///   the instance key already folds in the wasm code, and binding
    ///   it separately would only matter if two distinct delegates
    ///   ever shared an instance key (currently impossible by
    ///   construction).
    /// - `info` = the versioned constant [`DEK_HKDF_INFO`]. Bumping
    ///   the version rotates every DEK without touching the KEK.
    /// - `okm` = 32 bytes (XChaCha20-Poly1305 key size).
    ///
    /// Deterministic in `(kek, delegate_key)` — restarting the node and
    /// re-deriving yields the same DEK, which is what lets persisted
    /// secrets stay readable across restart without a separate
    /// per-delegate cipher store.
    fn derive_delegate_dek(&self, delegate: &DelegateKey) -> Encryption {
        dek_from_kek(&self.kek, &delegate.encode())
    }

    /// Derive the per-user DEK for a `(delegate, dek_secret)` pair via
    /// HKDF-SHA256.
    ///
    /// HKDF inputs:
    ///
    /// - `ikm` = `dek_secret` (32 bytes), supplied by the caller. This is the
    ///   ONLY key material in the derivation — the node KEK is deliberately
    ///   NOT involved, so a per-user secret is portable: it can be decrypted
    ///   anywhere the same `dek_secret` is presented, independent of which
    ///   node wrote it. (Contrast [`Self::derive_delegate_dek`], whose IKM is
    ///   the node KEK.)
    /// - `salt` = `delegate.encode()`, the bs58 instance key, so two
    ///   delegates presenting the same `dek_secret` still get distinct DEKs.
    /// - `info` = [`USER_DEK_HKDF_INFO`] (distinct from the local-path info).
    /// - `okm` = 32 bytes (XChaCha20-Poly1305 key size).
    ///
    /// Deterministic in `(delegate, dek_secret)`: the same pair always yields
    /// the same DEK, which is what lets a per-user secret round-trip across a
    /// store reopen and stay readable even if the node KEK rotates.
    ///
    /// `&self` is unused (the node KEK is intentionally not consulted) but the
    /// method stays on `SecretsStore` for symmetry with `derive_delegate_dek`
    /// and so a future implementation could fold in store-level state if the
    /// design ever needs it.
    fn derive_user_dek(
        &self,
        delegate: &DelegateKey,
        dek_secret: &Zeroizing<[u8; 32]>,
    ) -> Encryption {
        let salt = delegate.encode();
        let hk = Hkdf::<Sha256>::new(Some(salt.as_bytes()), dek_secret.as_slice());
        let mut okm = Zeroizing::new([0u8; KEK_SIZE]);
        hk.expand(USER_DEK_HKDF_INFO, okm.as_mut_slice())
            .expect("HKDF expand with 32-byte OKM never fails for SHA-256");
        Encryption {
            cipher: XChaCha20Poly1305::new(okm.as_slice().into()),
            // Per-write random nonces are the only nonce source on the User
            // path (there are no legacy User-scoped on-disk files), so this
            // field is never consulted. Pin to zeros for determinism, matching
            // `derive_delegate_dek`.
            legacy_nonce: chacha20poly1305::XNonce::from_slice(&[0u8; 24]).to_owned(),
        }
    }

    /// On-disk directory that holds the active secret files for a scope.
    ///
    /// - `Local` => `base_path/<delegate>` — UNCHANGED from pre-#4381, so
    ///   existing secret files and `.snapshots/` keep their exact paths.
    /// - `User`  => `base_path/<delegate>/users/<user_id>` — the literal
    ///   `users/` segment can never collide with an existing secret-id file
    ///   or the `.snapshots` directory, because those are siblings of
    ///   `users/`, and a `SecretsId::encode()` (bs58 of a 32-byte hash) is
    ///   never the ASCII string "users".
    pub(in crate::wasm_runtime) fn scope_dir(
        &self,
        delegate: &DelegateKey,
        scope: &SecretScope<'_>,
    ) -> PathBuf {
        let delegate_dir = self.base_path.join(delegate.encode());
        match scope {
            SecretScope::Local => delegate_dir,
            SecretScope::User { id, .. } => delegate_dir.join("users").join(id.encode()),
        }
    }

    /// Return the cipher for `delegate`, deriving and caching it from
    /// the KEK on first use. A prior `register_delegate` only pre-warms
    /// this cache with that SAME derived DEK — the cipher a client passed
    /// to `register_delegate` is discarded and never reaches the map, so
    /// there is no client-supplied entry that could take precedence here.
    fn cipher_for(&mut self, delegate: &DelegateKey) -> &Encryption {
        // Insert-if-absent then borrow. We can't use `Entry::or_insert_with`
        // here because `derive_delegate_dek` needs `&self` (the KEK is on
        // self) and the `Entry` API holds an exclusive borrow of the map.
        // Split: insert via `&mut self` first, then a fresh `get` borrow.
        if !self.ciphers.contains_key(delegate) {
            let derived = self.derive_delegate_dek(delegate);
            self.ciphers.insert(delegate.clone(), derived);
        }
        self.ciphers
            .get(delegate)
            .expect("cipher entry inserted above; cannot be missing in the same &mut self call")
    }

    /// Read-side analogue of `cipher_for` that does not take `&mut self`.
    /// Returns the cached entry if one exists, otherwise re-derives from
    /// the node KEK — there is no `default_encryption` fallback here, and
    /// no client-supplied entry it could return (`derive_delegate_dek`
    /// cannot fail for SHA-256 + 32-byte OKM). `default_encryption` and
    /// `legacy_migration_encryption` enter the read path one level up, as
    /// the legacy tiers passed to `decrypt_secret_blob`, never as the
    /// delegate's own DEK.
    ///
    /// This cannot populate the `ciphers` map, because `get_secret` takes
    /// `&self`; callers MUST tolerate the per-call HKDF cost on cold reads.
    fn cipher_for_read(&self, delegate: &DelegateKey) -> Encryption {
        if let Some(enc) = self.ciphers.get(delegate) {
            return enc.clone();
        }
        self.derive_delegate_dek(delegate)
    }

    /// Override the retention policy. Intended for tests that want to
    /// exercise edge cases without waiting real wall-clock time.
    #[cfg(test)]
    pub(crate) fn set_retention_policy(&mut self, policy: RetentionPolicy) {
        self.retention = policy;
    }

    /// Override the snapshots-enabled flag at runtime. Intended for tests
    /// that want to exercise the disabled path without mutating the
    /// process-wide environment.
    #[cfg(test)]
    pub(crate) fn set_snapshots_enabled(&mut self, enabled: bool) {
        self.snapshots_enabled = enabled;
    }

    /// Shrink the per-scope key-enumeration cap so the at-cap path is testable
    /// without writing thousands of secrets.
    #[cfg(test)]
    pub(crate) fn set_max_registered_keys_per_scope(&mut self, cap: usize) {
        self.max_registered_keys_per_scope = cap;
    }

    /// The per-delegate Local quota limit this store enforces (bytes; `0` =
    /// disabled). Test/diagnostic accessor.
    #[cfg(test)]
    pub(crate) fn local_delegate_quota_limit_bytes(&self) -> u64 {
        self.local_quota_limit_bytes
    }

    /// Change the per-delegate Local quota of an existing store.
    #[cfg(test)]
    pub(crate) fn set_local_delegate_quota_for_test(&mut self, limit_bytes: u64) {
        self.local_quota_limit_bytes = limit_bytes;
    }

    /// Write a `len`-byte value at `key` in the pre-header format (raw AEAD
    /// under the delegate's derived key and legacy nonce), bypassing the quota
    /// and indexes. The first plaintext byte is chosen, from the cipher's
    /// keystream, so the blob's first byte is `VERSION_V1` when `v1_prefix` is
    /// set and is not otherwise: the 1-in-256 ambiguity as a fixed case.
    #[cfg(test)]
    pub(crate) fn write_legacy_blob_for_test(
        &self,
        delegate: &DelegateKey,
        key: &SecretsId,
        len: usize,
        v1_prefix: bool,
    ) {
        let dek = self.derive_delegate_dek(delegate);
        let target = if v1_prefix { VERSION_V1 } else { 0x02 };
        let mut plaintext = vec![2u8; len];
        plaintext[0] = 0;
        let probe = dek
            .cipher
            .encrypt(&dek.legacy_nonce, plaintext.as_slice())
            .expect("legacy encrypt");
        // A stream cipher: the first ciphertext byte is the plaintext byte XOR
        // the first keystream byte.
        plaintext[0] = probe[0] ^ target;
        let blob = dek
            .cipher
            .encrypt(&dek.legacy_nonce, plaintext.as_slice())
            .expect("legacy encrypt");
        assert_eq!(blob[0], target);
        let dir = self.scope_dir(delegate, &SecretScope::Local);
        fs::create_dir_all(&dir).expect("create delegate dir");
        fs::write(dir.join(key.encode()), blob).expect("write legacy blob");
    }

    /// The per-user quota limit this store enforces (bytes; `0` = disabled).
    /// Test/diagnostic accessor.
    #[cfg(test)]
    pub(crate) fn user_quota_limit_bytes(&self) -> u64 {
        self.user_quota_limit_bytes
    }

    pub fn register_delegate(
        &mut self,
        delegate: DelegateKey,
        _cipher: XChaCha20Poly1305,
        _nonce: XNonce,
    ) -> Result<(), SecretStoreError> {
        // Since #4140: per-delegate DEKs are derived deterministically
        // from the node KEK via HKDF-SHA256 (see `derive_delegate_dek`).
        // The cipher and nonce supplied by the client on
        // `RegisterDelegate { cipher, nonce }` are IGNORED — accepting
        // client-supplied keys would allow a malicious or buggy client
        // to substitute a key the operator does not control, defeating
        // the purpose of the node KEK.
        //
        // The wire-format `RegisterDelegate` variant retains those
        // fields for backwards compatibility with older clients (they
        // will simply have their values discarded server-side). A
        // future stdlib bump may drop the fields entirely.
        //
        // We DO eagerly populate the `ciphers` cache with the derived
        // DEK so that subsequent `get_secret`/`store_secret` calls
        // skip the HKDF derivation cost on the hot path.
        tracing::info!(
            delegate = %delegate.encode(),
            "RegisterDelegate cipher/nonce ignored; using HKDF-derived DEK from node KEK \
             (this is the expected behavior since #4140)."
        );
        let derived = self.derive_delegate_dek(&delegate);
        self.ciphers.insert(delegate, derived);
        Ok(())
    }

    /// Remove a delegate's cached in-memory DEK entry. Used on
    /// `unregister_delegate` and to roll back `register_delegate` when a
    /// subsequent operation (e.g., storing the delegate) fails. On-disk
    /// secrets remain untouched and re-derive the same DEK from the node KEK.
    pub fn remove_delegate_cipher(&mut self, delegate: &DelegateKey) {
        self.ciphers.remove(delegate);
    }

    #[cfg(test)]
    pub(crate) fn has_delegate_cipher(&self, delegate: &DelegateKey) -> bool {
        self.ciphers.contains_key(delegate)
    }

    /// Store a secret under the given `scope`.
    ///
    /// `SecretScope::Local` is byte-for-byte identical to the pre-#4381
    /// single-user path (same on-disk path, node-KEK-derived DEK, ReDb
    /// `secrets_index` table, blob layout). `SecretScope::User` writes under
    /// `…/users/<user_id>/`, encrypts with a DEK derived solely from the
    /// caller's `dek_secret`, and tracks the index in a SEPARATE ReDb table.
    ///
    /// # Errors
    ///
    /// Besides I/O, quota and index errors: [`SecretStoreError::KekMismatch`]
    /// for any Local write while the node KEK is mismatched (#6368), and
    /// [`SecretStoreError::ExistingBlobUnauthenticated`] when a blob already at
    /// the key cannot be read or does not authenticate (#6323). Neither touches
    /// the disk.
    pub fn store_secret(
        &mut self,
        delegate: &DelegateKey,
        key: &SecretsId,
        scope: SecretScope<'_>,
        plaintext: Zeroizing<Vec<u8>>,
    ) -> RuntimeResult<()> {
        self.store_secret_inner(delegate, key, scope, plaintext, false)
    }

    /// [`store_secret`](Self::store_secret) with the per-delegate Local quota
    /// refusal optionally waived. `quota_exempt` is passed only by the node's
    /// own copy-forward completion-marker write; a guest write, whatever its
    /// key looks like, always goes through `store_secret` and is enforced.
    fn store_secret_inner(
        &mut self,
        delegate: &DelegateKey,
        key: &SecretsId,
        scope: SecretScope<'_>,
        plaintext: Zeroizing<Vec<u8>>,
        quota_exempt: bool,
    ) -> RuntimeResult<()> {
        // #6368: refuse every Local write while the KEK is mismatched, before
        // anything else is read, written or counted.
        self.refuse_if_kek_mismatched(delegate, &scope)?;

        // #4117 P2a: the `\0freenet-migrate/` namespace is RESERVED for protocol
        // coordination markers. Reject any reserved-namespace key that is not a
        // legal marker shape (`pred-done:`/`pred-wip:` + a 32-byte key), so a
        // client cannot pad the namespace with arbitrary keys to bloat the
        // reserved-hash table or shadow a real marker.
        if key.key().starts_with(MIGRATE_RESERVED_NAMESPACE_PREFIX)
            && !is_legal_reserved_marker_key(key.key())
        {
            return Err(SecretStoreError::IO(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "reserved freenet-migrate namespace: only pred-done:/pred-wip: + 32-byte marker keys are permitted",
            ))
            .into());
        }

        let scope_path = self.scope_dir(delegate, &scope);
        let secret_file_path = scope_path.join(key.encode());
        let secret_key = *key.hash();

        // #6323: never replace a blob we cannot authenticate. A read of it
        // reports "absent", so the writer may be acting on a belief the disk
        // contradicts. Enforced here, per key and statelessly, so it holds even
        // when the key was never read in this call. Checked before anything is
        // written, snapshotted or counted. Only a file that does not exist is
        // free to create; an unreadable one is refused too, since its contents
        // are unknown. `remove_secret` is the way out.
        match self.get_secret_in(delegate, key, &scope) {
            Ok(_) | Err(SecretStoreError::MissingSecret(_)) => {}
            Err(e) => {
                note_refused_unauthenticated_overwrite(delegate, key, &e);
                return Err(SecretStoreError::ExistingBlobUnauthenticated(key.clone()).into());
            }
        }

        // DEK selection. Local: `cipher_for` derives via HKDF from the node
        // KEK and caches on first call (a prior `register_delegate` has already
        // pre-warmed the cache with that same derived DEK — never with the
        // client-supplied cipher, which is discarded). User: derive a fresh DEK
        // from `dek_secret`, node-KEK-independent and uncached. The Local
        // branch MUST go through `cipher_for` (not `encryption_for_scope_read`)
        // so the caching behavior is byte-for-byte unchanged.
        let encryption = match &scope {
            SecretScope::Local => self.cipher_for(delegate).clone(),
            SecretScope::User { dek_secret, .. } => self.derive_user_dek(delegate, dek_secret),
        };

        // Generate a fresh random nonce per write. XChaCha20-Poly1305's
        // 192-bit nonce makes random selection collision-safe for any
        // realistic write volume; reuse would be catastrophic (keystream
        // XOR + Poly1305 key recovery).
        let nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);
        let aead = encryption
            .cipher
            .encrypt(&nonce, plaintext.as_slice())
            .map_err(SecretStoreError::Encryption)?;

        // Compose the on-disk blob: [VERSION_V1][nonce][aead]. The header
        // lets `get_secret` distinguish new files from pre-versioned
        // legacy files that started with raw AEAD output.
        let mut ciphertext = Vec::with_capacity(HEADER_LEN + aead.len());
        ciphertext.push(VERSION_V1);
        ciphertext.extend_from_slice(nonce.as_slice());
        ciphertext.extend_from_slice(&aead);

        // PER-USER QUOTA (#4561, P5 of #4381). ENFORCED ONLY for the per-user
        // scope, ONLY when a positive limit is configured, and BEFORE the
        // filesystem write so an over-quota write never lands on disk. Local
        // (single-user) writes skip this entirely — the "never break the
        // single-user default" invariant.
        //
        // The quota bounds the user's TOTAL on-disk footprint under
        // `users/<user_id>/`, which has two components a hosted user controls:
        //   - the active value blob (`new_blob_size` == the composed ciphertext,
        //     == what `metadata().len()` will report), and
        //   - the `.keys` enumeration registry, which `register_key` grows when
        //     this write introduces a NEW distinct key (so many/large keys with
        //     tiny values are charged too).
        // `.snapshots/` is NOT a vector: per-user snapshots are disabled below.
        //
        // An OVERWRITE replaces the prior value blob and (same key) does not
        // grow `.keys`, so the NET change is
        // `(new_blob - old_blob) + (projected_keys - old_keys)`; we admit
        // against `current_total + that`. REJECT (never evict): per-user secrets
        // are authoritative keys, not a reclaimable cache.
        //
        // We capture `(user_id, old_blob, new_blob, old_keys)` here under the
        // pre-write borrow, then apply the NET counter adjustment only AFTER the
        // rename + register_key commit (below), re-stating the REAL `.keys` size
        // so the counter stays exact — a write that fails between this check and
        // the commit leaves the counter unchanged.
        let mut quota_commit: Option<QuotaCommit> = None;
        if let SecretScope::User { id, .. } = &scope
            && self.user_quota_limit_bytes > 0
        {
            let limit = self.user_quota_limit_bytes;
            let new_blob_size = ciphertext.len() as u64;
            // Size of the blob this write would replace (0 for a brand-new key),
            // so an overwrite is charged only its delta, not double-counted.
            let old_blob_size = self.on_disk_blob_size(delegate, key, &scope);
            // `.keys` registry size now and the projected size after this write
            // registers the key (no growth for an already-present key / at-cap).
            let old_keys_size = self.keys_registry_size(delegate, &scope);
            let projected_keys_size = self.projected_keys_size_after_add(delegate, &scope, key);

            // Seed this user's total from disk on first touch (once per user per
            // process); idempotent so a concurrent seed never clobbers a live
            // count. Fail loud if the disk walk errors — a too-low seed would
            // defeat the guard.
            let current_total = match USER_QUOTA_TRACKER.get(&self.base_path, id) {
                Some(t) => t,
                None => {
                    let seeded = self.seeded_user_total(&scope)?;
                    USER_QUOTA_TRACKER.seed_if_absent(&self.base_path, **id, seeded);
                    // Re-read through the tracker so we observe the canonical
                    // value even if another path seeded it first.
                    USER_QUOTA_TRACKER
                        .get(&self.base_path, id)
                        .unwrap_or(seeded)
                }
            };

            let projected = current_total
                .saturating_sub(old_blob_size)
                .saturating_add(new_blob_size)
                .saturating_sub(old_keys_size)
                .saturating_add(projected_keys_size);
            if projected > limit {
                // `attempted` reports the net footprint growth this write would
                // add (value delta + keys delta), so a rejected many-keys write
                // surfaces its real cost rather than just the value blob.
                let attempted = new_blob_size
                    .saturating_sub(old_blob_size)
                    .saturating_add(projected_keys_size.saturating_sub(old_keys_size));
                note_refused_over_user_quota(&id.encode(), current_total, limit, attempted);
                return Err(SecretStoreError::QuotaExceeded {
                    used: current_total,
                    limit,
                    attempted,
                }
                .into());
            }
            quota_commit = Some(QuotaCommit {
                user_id: **id,
                old_blob_size,
                new_blob_size,
                old_keys_size,
            });
        }

        // Per-user secret-value snapshots are DISABLED (#4561): snapshots are an
        // overwrite/rollback HISTORY feature (a buggy/accidental overwrite can
        // be undone), NOT crash-recovery — crash-atomicity comes entirely from
        // the tmp+fsync+rename below, and a snapshot failure never blocks the
        // write (see `snapshot_active_value`'s "crash mid-snapshot loses only
        // the snapshot" contract). Hosted users are transient (they export to
        // their own peer and leave) and don't need that history, so we skip it
        // for `SecretScope::User`. This also removes the `.snapshots/` on-disk
        // growth vector from the per-user quota footprint, leaving only active
        // blobs + `.keys` to charge. `SecretScope::Local` is unchanged.
        let take_snapshots = self.snapshots_enabled && !matches!(scope, SecretScope::User { .. });

        // A write that does not CHANGE the plaintext is not snapshotted
        // (`active_plaintext_matches`): the snapshot would be a second,
        // differently-nonced ciphertext for a value we already hold, so it
        // buys no recovery and cannot be deduped away later. The check is
        // fail-safe — any doubt about what is on disk means we snapshot. (A
        // blob that does not authenticate or cannot be read never reaches here:
        // the guard at the top refuses the write, #6323.)
        let mut needs_snapshot = take_snapshots
            && secret_file_path.exists()
            && !self.active_plaintext_matches(&encryption, &secret_file_path, plaintext.as_slice());

        // PER-DELEGATE LOCAL QUOTA. Checked before anything is written. A write
        // that does not fit first reclaims the delegate's oldest snapshot
        // history (never the newest snapshot of a key); if it still does not
        // fit only because of the snapshot it would take, it is admitted
        // WITHOUT that snapshot; a write that grows the footprint past the
        // limit even with all reclaimable history gone is refused. The guard
        // re-seeds the counter from disk if this call fails part-way.
        let mut local_guard: Option<LocalQuotaGuard> = None;
        if matches!(scope, SecretScope::Local) && self.local_quota_limit_bytes > 0 {
            let admission = self
                .admit_local_write(
                    delegate,
                    key,
                    &scope_path,
                    &secret_file_path,
                    ciphertext.len() as u64,
                    needs_snapshot,
                    !quota_exempt,
                )
                .inspect_err(|e| {
                    if matches!(e, SecretStoreError::IO(_)) {
                        note_local_quota_io_failure(delegate, &scope_path, e);
                    }
                })?;
            if needs_snapshot && !admission.keep_snapshot {
                note_dropped_snapshot(delegate);
                needs_snapshot = false;
            }
            local_guard = Some(admission.guard);
        }

        fs::create_dir_all(&scope_path)?;
        // Tighten EVERY segment from base_path down to the leaf, not just the
        // leaf: `create_dir_all` makes the intermediate `users/<id>` (and
        // `<delegate>` on a delegate's first write) under the umask. For Local
        // the leaf IS `<delegate>`, so this is the same single chmod as before.
        if let Err(e) = ensure_owner_only_tree(&self.base_path, &scope_path) {
            warn_throttled!(path = %scope_path.display(), error = %e, "chmod scope dir tree failed");
        }

        // CRITICAL ORDER: hard-link prior value into snapshot history, write
        // new ciphertext to a tmp path, fsync, then atomically rename
        // tmp → active. This way:
        //   - the active path is never absent: a crash leaves either the old
        //     or new ciphertext (atomic rename guarantees no half-state),
        //   - the snapshot points at the OLD inode, which is unaffected by
        //     the new write because the new write goes through a fresh
        //     inode and only `rename` makes it visible at the active path,
        //   - update index AFTER the active rename so a crash between rename
        //     and index-update still gives `get_secret` the new value.
        if needs_snapshot
            && let Err(e) = self.snapshot_prior_value(&scope_path, key, &secret_file_path)
        {
            // Snapshotting is best-effort. A failure here must not block the
            // primary write — the user's data still gets through. Log so
            // disk problems surface in monitoring.
            warn_throttled!(
                "failed to snapshot prior secret value for delegate {}: {e}",
                delegate.encode()
            );
        }

        tracing::debug!("storing secret `{key}` at {secret_file_path:?}");
        // Write to a sibling tmp path so the active path's inode never has
        // a half-written state. We pick a fixed suffix (rather than a
        // random one) because `&mut self` makes concurrent in-process
        // store_secret calls impossible. `create_owner_only` unlinks any
        // surviving `.tmp` from a prior crashed run so the new inode
        // always lands at mode 0o600 (a legacy 0o644 tmp from before this
        // helper landed would otherwise be reused with its old mode).
        let tmp_path = secret_file_path.with_extension("tmp");
        {
            let mut file = create_owner_only(&tmp_path)?;
            file.write_all(&ciphertext)?;
            file.sync_all()?;
        }

        // #4117 P1c: record the reserved-marker hash in the durable,
        // registry-independent table BEFORE committing the value blob (the
        // rename below). Ordering matters: a reserved-hash entry WITHOUT a
        // committed blob is harmless (it just excludes a hash that isn't there),
        // but the inverse — a committed marker blob with NO reserved-hash entry,
        // so copy-forward wouldn't exclude it and could chain-copy it as user
        // data — is the dangerous state. Recording first makes a crash between
        // the two land in the safe state. Local scope only (markers are Local);
        // P2a above guarantees a reserved-namespace key here is a legal marker.
        if matches!(scope, SecretScope::Local)
            && key.key().starts_with(MIGRATE_RESERVED_NAMESPACE_PREFIX)
            && let Err(e) = self.db.add_reserved_marker_hash(delegate, key.hash())
        {
            warn_throttled!(
                delegate = %delegate.encode(),
                error = %e,
                "failed to durably record reserved-marker hash; copy-forward exclusion falls back to the .keys registry"
            );
        }

        // Atomic on POSIX (and on Rust >=1.56 Windows: MoveFileExW with
        // MOVEFILE_REPLACE_EXISTING). If this rename fails, the active
        // path still holds the old value (or is empty if it never existed)
        // and the new ciphertext sits in the tmp file for forensics.
        if let Err(err) = fs::rename(&tmp_path, &secret_file_path) {
            // Best-effort cleanup of the tmp file so we don't leave debris.
            // A failure here is purely cosmetic; log and continue with the
            // primary error from rename().
            if let Err(rm_err) = fs::remove_file(&tmp_path) {
                tracing::debug!(
                    "failed to clean up tmp file {tmp_path:?} after rename failure: {rm_err}"
                );
            }
            return Err(err.into());
        }

        // The new value blob is durably at the active path. Apply the NET quota
        // adjustment for the per-user scope: the value-blob delta now, and the
        // `.keys` delta after `register_key` (re-stating the REAL `.keys` size
        // so the counter is exact even if the pre-write projection differed).
        // Seeding (above) guarantees the user is already in the tracker, so the
        // add/sub land on a real entry. Ordered AFTER the rename so a failed
        // write never moves the counter.
        if let Some(commit) = &quota_commit {
            apply_signed_delta(
                &self.base_path,
                &commit.user_id,
                commit.new_blob_size as i128 - commit.old_blob_size as i128,
            );
        }
        if let Some(guard) = &local_guard {
            guard.apply(local_file_charge(ciphertext.len() as u64), guard.old_blob);
        }

        // Update index in ReDb and in-memory only after the active path has
        // the new value durably committed. The Local and User indices live in
        // separate ReDb tables, and only the Local one has an in-memory map, so
        // a User write never perturbs a Local entry and vice-versa.
        self.add_to_index(delegate, &scope, secret_key)?;

        // Register the RAW key for enumeration (#4355). Best-effort and
        // ordered AFTER the durable value + index commit: a crash here only
        // means the key isn't enumerable yet, never that the value is lost.
        // Reuses the same `encryption` (scope DEK) already derived above.
        self.register_key(delegate, &scope, &encryption, key);

        // Charge the REAL `.keys` registry delta this write produced. Stat-after
        // minus the captured stat-before; folds into the same per-user counter.
        // Doing it from the real on-disk size (not the projection) keeps the
        // footprint counter exact regardless of encryption padding or a
        // best-effort `register_key` that declined to grow the file.
        if let Some(commit) = &quota_commit {
            let new_keys_size = self.keys_registry_size(delegate, &scope);
            apply_signed_delta(
                &self.base_path,
                &commit.user_id,
                new_keys_size as i128 - commit.old_keys_size as i128,
            );
        }

        // Best-effort thin of the snapshot history. Failures here only mean
        // we keep more snapshots than the policy targets, which is harmless
        // and self-correcting on the next write. Skipped for the per-user scope
        // (no snapshots are taken there — see `take_snapshots`).
        if take_snapshots {
            let snap_dir = snapshot_dir_for(&scope_path, key);
            if snap_dir.exists() {
                thin_snapshots(&snap_dir, &self.retention, SystemTime::now());
            }
        }

        // Charge the real `.keys` and snapshot-history deltas this write
        // produced (after `register_key` and thinning), then disarm the guard.
        if let Some(guard) = local_guard.take() {
            let keys_now = self.local_keys_charge(delegate);
            guard.apply(keys_now, guard.old_keys);
            match local_tree_charge(&snapshot_dir_for(&scope_path, key)) {
                Ok(snaps_now) => {
                    guard.apply(snaps_now, guard.old_snaps);
                    guard.disarm();
                }
                // Leave the guard armed: it drops the counter, which then
                // re-seeds from disk on the next write.
                Err(e) => tracing::debug!(error = %e, "re-measuring snapshot history failed"),
            }
        }

        Ok(())
    }

    /// Admission check for a [`SecretScope::Local`] write against the
    /// per-delegate quota. Measures the parts of the footprint this write
    /// changes (value blob, `.keys`), seeds the delegate's counter from disk
    /// on first touch, and decides whether the write fits with its snapshot,
    /// fits only without it, or must be refused.
    ///
    /// When the write does not fit, the delegate's oldest snapshot history is
    /// reclaimed first: oldest first across all its keys, always keeping the
    /// newest snapshot of each key, and only as much as needed: enough for the
    /// write with its snapshot if the history can provide that, else (for a
    /// write that grows the footprint) enough for the data alone. Nothing is
    /// deleted for a write that would be refused or cannot benefit. If the
    /// write still does not fit with its own snapshot, it goes without the
    /// snapshot. It is refused only when it grows the footprint and the live
    /// data (value blobs and `.keys`, with the history that must stay) would
    /// exceed the limit. History deleted for a write is not restored if a later
    /// step of that write fails.
    ///
    /// A write that does not grow the footprint is always admitted, so a
    /// delegate already over the quota can still overwrite with a value that
    /// is not larger. With `enforce` false the write is never refused, never
    /// reclaims history and takes no snapshot, but its charges are still
    /// tracked.
    #[allow(clippy::too_many_arguments)]
    fn admit_local_write(
        &self,
        delegate: &DelegateKey,
        key: &SecretsId,
        scope_path: &Path,
        secret_file_path: &Path,
        new_blob_len: u64,
        snapshot_wanted: bool,
        enforce: bool,
    ) -> Result<LocalAdmission, SecretStoreError> {
        let limit = self.local_quota_limit_bytes;
        let old_blob = match fs::symlink_metadata(secret_file_path) {
            Ok(md) => local_file_charge(md.len()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
            Err(e) => return Err(SecretStoreError::IO(e)),
        };
        let new_blob = local_file_charge(new_blob_len);
        let old_keys = self.local_keys_charge(delegate);
        let projected_keys =
            match self.projected_keys_size_after_add(delegate, &SecretScope::Local, key) {
                0 => 0,
                len => local_file_charge(len),
            };
        let grows = new_blob.saturating_add(projected_keys) > old_blob.saturating_add(old_keys);

        let mut current = self.local_counter(delegate)?;
        // What the footprint would be with the write but no new snapshot.
        let without_snapshot = |current: u64| {
            current
                .saturating_sub(old_blob)
                .saturating_add(new_blob)
                .saturating_sub(old_keys)
                .saturating_add(projected_keys)
        };
        // A snapshot keeps the replaced blob's inode alive (it is hard-linked
        // into the history), so it costs what the old blob cost.
        let snapshot_cost = if snapshot_wanted { old_blob } else { 0 };
        let fits = |current: u64| without_snapshot(current).saturating_add(snapshot_cost) <= limit;

        if enforce && !fits(current) {
            let candidates = match reclaimable_snapshots(scope_path) {
                Ok(c) => c,
                Err(e) => {
                    tracing::debug!(error = %e, "listing reclaimable snapshots failed");
                    Vec::new()
                }
            };
            let reclaimable: u64 = candidates
                .iter()
                .map(|c| local_file_charge(c.size_bytes))
                .fold(0, u64::saturating_add);
            // Refuse before deleting anything if the data cannot fit even with
            // all reclaimable history gone.
            if grows && without_snapshot(current).saturating_sub(reclaimable) > limit {
                let attempted = without_snapshot(current).saturating_sub(current);
                note_refused_over_delegate_quota(delegate, current, limit, attempted);
                return Err(SecretStoreError::DelegateQuotaExceeded {
                    used: current,
                    limit,
                    attempted,
                });
            }
            // Pick what to reclaim for: the write with its snapshot if the
            // history can make that fit; else, for a write that grows the
            // footprint, only enough for the data; else nothing (history that
            // cannot make the write fit is not worth deleting).
            let with_snapshot_reachable = without_snapshot(current)
                .saturating_add(snapshot_cost)
                .saturating_sub(reclaimable)
                <= limit;
            let done = |cur: u64| {
                if with_snapshot_reachable {
                    fits(cur)
                } else {
                    without_snapshot(cur) <= limit
                }
            };
            let mut freed: u64 = 0;
            let mut files: u64 = 0;
            let mut anomaly = false;
            for c in &candidates {
                if (!with_snapshot_reachable && !grows) || done(current.saturating_sub(freed)) {
                    break;
                }
                match fs::remove_file(&c.path) {
                    Ok(()) => {
                        freed = freed.saturating_add(local_file_charge(c.size_bytes));
                        files += 1;
                    }
                    Err(e) => {
                        // A concurrent sweep or an I/O error: stop, and let the
                        // counter re-seed from what is actually on disk.
                        tracing::debug!(path = %c.path.display(), error = %e,
                            "reclaiming snapshot history failed");
                        anomaly = true;
                        break;
                    }
                }
            }
            if files > 0 {
                note_reclaimed_snapshots(delegate, files, freed);
            }
            if anomaly {
                LOCAL_QUOTA_TRACKER.invalidate(&self.base_path, delegate);
            } else {
                LOCAL_QUOTA_TRACKER.sub_saturating(&self.base_path, delegate, freed);
            }
            current = self.local_counter(delegate)?;
        }

        let keep_snapshot = snapshot_wanted && enforce && fits(current);
        if enforce && without_snapshot(current) > limit && grows {
            let attempted = without_snapshot(current).saturating_sub(current);
            note_refused_over_delegate_quota(delegate, current, limit, attempted);
            return Err(SecretStoreError::DelegateQuotaExceeded {
                used: current,
                limit,
                attempted,
            });
        }
        // Measured last, after the counter is seeded and history reclaimed, so
        // it is the history the counter currently includes.
        let old_snaps = local_tree_charge(&snapshot_dir_for(scope_path, key))?;
        Ok(LocalAdmission {
            keep_snapshot,
            guard: LocalQuotaGuard {
                base_path: self.base_path.clone(),
                delegate: delegate.clone(),
                old_blob,
                old_keys,
                old_snaps,
                armed: true,
            },
        })
    }

    /// The delegate's Local footprint counter, seeded from disk if absent.
    fn local_counter(&self, delegate: &DelegateKey) -> Result<u64, SecretStoreError> {
        self.local_counter_with_hook(delegate, &mut || {})
    }

    /// [`local_counter`](Self::local_counter) with `after_walk` run between the
    /// disk walk and the insert, so a test can place an invalidation there. A
    /// walk that an invalidation overtook is not inserted (it may count files
    /// the invalidating sweep has since deleted); the walk is repeated, and
    /// after a few attempts the walked value is used for this call only.
    fn local_counter_with_hook(
        &self,
        delegate: &DelegateKey,
        after_walk: &mut dyn FnMut(),
    ) -> Result<u64, SecretStoreError> {
        let mut seeded = 0;
        for _ in 0..3 {
            if let Some(t) = LOCAL_QUOTA_TRACKER.get(&self.base_path, delegate) {
                return Ok(t);
            }
            let generation = LOCAL_QUOTA_TRACKER.generation();
            seeded = self.seeded_local_total(delegate)?;
            after_walk();
            if LOCAL_QUOTA_TRACKER.seed_if_unchanged(
                &self.base_path,
                delegate.clone(),
                seeded,
                generation,
            ) {
                return Ok(LOCAL_QUOTA_TRACKER
                    .get(&self.base_path, delegate)
                    .unwrap_or(seeded));
            }
        }
        Ok(seeded)
    }

    /// The size of the plaintext currently stored at `key` under `scope`, or
    /// `None` if nothing is stored. Read from the file length and the first
    /// byte, without decrypting: a blob starting with `VERSION_V1` carries the
    /// version byte and nonce ([`HEADER_LEN`]) plus the tag; a legacy blob
    /// (before the header existed) carries only the tag. The first byte of a
    /// legacy blob is random, so about 1 in 256 of them are read as the current
    /// format and reported 25 bytes too small; this is an allowance for
    /// rewriting a value, not a security bound, so that is accepted.
    pub(crate) fn stored_plaintext_len(
        &self,
        delegate: &DelegateKey,
        key: &SecretsId,
        scope: &SecretScope<'_>,
    ) -> Option<u64> {
        use std::io::Read;
        let path = self.scope_dir(delegate, scope).join(key.encode());
        let md = fs::symlink_metadata(&path).ok()?;
        let mut first = [0u8; 1];
        fs::File::open(&path).ok()?.read_exact(&mut first).ok()?;
        let overhead = if first[0] == VERSION_V1 {
            HEADER_LEN + TAG_LEN
        } else {
            TAG_LEN
        };
        Some(md.len().saturating_sub(overhead as u64))
    }

    /// Quota charge of the delegate's Local value blob for `key`, or `0` if
    /// absent.
    fn local_blob_charge(&self, delegate: &DelegateKey, key: &SecretsId) -> u64 {
        let path = self
            .scope_dir(delegate, &SecretScope::Local)
            .join(key.encode());
        match fs::symlink_metadata(path) {
            Ok(md) => local_file_charge(md.len()),
            Err(_) => 0,
        }
    }

    /// Quota charge of the delegate's Local `.keys` registry, or `0` if absent.
    fn local_keys_charge(&self, delegate: &DelegateKey) -> u64 {
        match fs::symlink_metadata(self.key_registry_path(delegate, &SecretScope::Local)) {
            Ok(md) => local_file_charge(md.len()),
            Err(_) => 0,
        }
    }

    /// The delegate's whole Local footprint as the quota charges it: every file
    /// under its directory except the hosted `users/` tree. The counter's lazy
    /// seed, so a restart rebuilds it from what is on disk.
    fn seeded_local_total(&self, delegate: &DelegateKey) -> Result<u64, SecretStoreError> {
        let dir = self.scope_dir(delegate, &SecretScope::Local);
        let entries = match fs::read_dir(&dir) {
            Ok(rd) => rd,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
            Err(e) => return Err(SecretStoreError::IO(e)),
        };
        let mut total: u64 = 0;
        for entry in entries {
            let entry = entry?;
            if entry.file_name() == "users" {
                continue;
            }
            total = total.saturating_add(local_tree_charge(&entry.path())?);
        }
        Ok(total)
    }

    /// The secret key hashes indexed for `(delegate, id)`, read from ReDb; empty
    /// when there is no row. A malformed row also counts as empty, with a
    /// warning, so the next write replaces it instead of failing forever. Any
    /// other error is returned: treating it as empty would let the next write
    /// drop the hashes already in the row.
    fn user_index(&self, delegate: &DelegateKey, id: &UserId) -> std::io::Result<Vec<SecretKey>> {
        match self.db.get_user_secrets_index(delegate, id.as_bytes()) {
            Ok(row) => Ok(row.unwrap_or_default()),
            Err(redb::Error::Io(e)) if e.kind() == std::io::ErrorKind::InvalidData => {
                tracing::warn!(
                    delegate = %delegate.encode(),
                    error = %e,
                    "Malformed user secrets index row; treating it as empty"
                );
                Ok(Vec::new())
            }
            Err(e) => Err(std::io::Error::other(format!(
                "Failed to read user secrets index: {e}"
            ))),
        }
    }

    /// Add `secret_key` to the index for `(delegate, scope)`. Local and User
    /// scopes use disjoint ReDb tables. For Local, the table is written FIRST
    /// and only then the in-memory mirror (so a transient DB failure can't
    /// leave the in-memory map ahead of the durable state); User has no mirror.
    fn add_to_index(
        &self,
        delegate: &DelegateKey,
        scope: &SecretScope<'_>,
        secret_key: SecretKey,
    ) -> RuntimeResult<()> {
        match scope {
            SecretScope::Local => {
                let mut current: Vec<SecretKey> = self
                    .key_to_secret_part
                    .get(delegate)
                    .map(|entry| entry.value().iter().copied().collect())
                    .unwrap_or_default();
                // Idempotent: if the hash is already indexed, do nothing — no
                // ReDb write, no map churn. This makes the import skip-branch's
                // index-reconcile a genuine no-op in the common (already-correct)
                // case, so re-running an import doesn't issue N redundant fsync'd
                // ReDb writes for the already-present entries.
                if current.contains(&secret_key) {
                    return Ok(());
                }
                current.push(secret_key);
                self.db
                    .store_secrets_index(delegate, &current)
                    .map_err(|e| anyhow::anyhow!("Failed to store secrets index: {e}"))?;
                let secret_set: HashSet<SecretKey> = current.into_iter().collect();
                self.key_to_secret_part.insert(delegate.clone(), secret_set);
            }
            SecretScope::User { id, .. } => {
                let mut current = self.user_index(delegate, id)?;
                if current.contains(&secret_key) {
                    return Ok(());
                }
                current.push(secret_key);
                self.db
                    .store_user_secrets_index(delegate, id.as_bytes(), &current)
                    .map_err(|e| anyhow::anyhow!("Failed to store user secrets index: {e}"))?;
            }
        }
        Ok(())
    }

    /// Capture the existing active secret file as a snapshot so the
    /// subsequent overwrite is reversible. Thin wrapper over the shared
    /// [`snapshot_active_value`] (keyed on the encoded secret id), which
    /// owns the hard-link/copy + owner-only-perms discipline reused by
    /// both `store_secret` and the `freenet secrets snapshot-restore`
    /// CLI. Keeping one implementation prevents the two paths from
    /// drifting on a durability-critical operation.
    fn snapshot_prior_value(
        &self,
        delegate_path: &Path,
        key: &SecretsId,
        secret_file_path: &Path,
    ) -> std::io::Result<()> {
        snapshot_active_value(delegate_path, &key.encode(), secret_file_path)
    }

    /// Does the active secret file already hold exactly `plaintext`?
    ///
    /// `store_secret` uses this to skip the pre-overwrite snapshot when a
    /// write does not change the content. Snapshotting a byte-identical
    /// value has zero recovery value, and because every write draws a FRESH
    /// AEAD nonce, the redundant copy is a distinct ciphertext that no
    /// byte-level dedup can ever reclaim afterwards — on a measured
    /// production peer, hashing all 1001 snapshot files found zero duplicate
    /// blobs despite obvious value-level repetition.
    ///
    /// FAIL-SAFE BY CONSTRUCTION. Every path except "decrypted the active
    /// blob and its plaintext hashes equal" returns `false`, i.e. "assume it
    /// changed, take the snapshot":
    /// - the file can't be stat'd or read,
    /// - its length differs from the length this plaintext would produce,
    /// - it isn't in the current on-disk format,
    /// - it doesn't decrypt under the scope DEK.
    ///
    /// So a corrupt, legacy, or foreign-key blob costs a redundant snapshot,
    /// never a lost one. That asymmetry is deliberate: the failure mode we
    /// refuse is "silently declined to preserve a value that was about to be
    /// overwritten".
    ///
    /// The length check runs first and settles the common case for free: an
    /// on-disk blob is exactly `HEADER_LEN + plaintext + TAG_LEN` bytes, so a
    /// different plaintext length is proof of a change without reading or
    /// decrypting anything. Only same-length candidates pay the decrypt,
    /// which is bounded by the size of the very value this write is already
    /// encrypting and fsync'ing.
    ///
    /// Unlike [`decrypt_secret_blob`], the legacy cipher/format fallback
    /// chain is deliberately NOT consulted. A blob this node's current writer
    /// did not produce is exactly the blob most worth preserving before it is
    /// rewritten, and skipping the chain also keeps this off the write path's
    /// "migrating a legacy blob" log lines.
    fn active_plaintext_matches(
        &self,
        encryption: &Encryption,
        secret_file_path: &Path,
        plaintext: &[u8],
    ) -> bool {
        let expected_len = (HEADER_LEN + plaintext.len() + TAG_LEN) as u64;
        match fs::metadata(secret_file_path) {
            Ok(md) if md.len() == expected_len => {}
            // Different size => different plaintext. No read, no decrypt.
            Ok(_) => return false,
            Err(e) => {
                tracing::debug!(
                    path = %secret_file_path.display(),
                    error = %e,
                    "could not stat active secret; snapshotting rather than assuming it is unchanged"
                );
                return false;
            }
        }

        let blob = match fs::read(secret_file_path) {
            Ok(b) => b,
            Err(e) => {
                tracing::debug!(
                    path = %secret_file_path.display(),
                    error = %e,
                    "could not read active secret; snapshotting rather than assuming it is unchanged"
                );
                return false;
            }
        };
        // `expected_len` already guarantees `blob.len() >= HEADER_LEN`, but
        // re-check so this stays correct if the length gate ever moves.
        if blob.len() < HEADER_LEN || blob.first().copied() != Some(VERSION_V1) {
            return false;
        }
        let nonce = XNonce::from_slice(&blob[1..HEADER_LEN]);
        let Ok(existing) = encryption.cipher.decrypt(nonce, &blob[HEADER_LEN..]) else {
            return false;
        };
        let existing = Zeroizing::new(existing);
        // Compare 32-byte BLAKE3 digests rather than the plaintexts: the
        // comparison then never short-circuits on secret bytes, and a
        // 256-bit digest makes a false "unchanged" verdict computationally
        // unreachable.
        blake3::hash(existing.as_slice()) == blake3::hash(plaintext)
    }

    /// Remove a secret under the given `scope`. Local and User scopes are
    /// independent: removing a Local secret leaves any same-`SecretsId` User
    /// secrets intact, and vice-versa.
    pub fn remove_secret(
        &mut self,
        delegate: &DelegateKey,
        key: &SecretsId,
        scope: SecretScope<'_>,
    ) -> Result<(), SecretStoreError> {
        // #6368: under a KEK mismatch a remove would destroy data that becomes
        // readable again once the right KEK is restored. (#6323's per-blob
        // refusal deliberately allows remove; that is for one damaged blob,
        // not for every blob written under another KEK.)
        self.refuse_if_kek_mismatched(delegate, &scope)?;
        let scope_path = self.scope_dir(delegate, &scope);
        let secret_path = scope_path.join(key.encode());
        let snap_dir = snapshot_dir_for(&scope_path, key);

        // PER-USER QUOTA (#4561): read the blob's on-disk size BEFORE deleting
        // it, so we can decrement the user's counter by exactly the bytes this
        // removal frees — keeping it consistent with the `store_secret`
        // increment and the lazy disk seed. Only meaningful for the per-user
        // scope; 0 for Local or an already-absent file. We apply the decrement
        // AFTER a successful delete (below), and only to an already-seeded user
        // (an unseeded user will pick up the removal on its next seed walk).
        let removed_blob_size = match &scope {
            SecretScope::User { .. } => self.on_disk_blob_size(delegate, key, &scope),
            SecretScope::Local => 0,
        };
        // PER-DELEGATE LOCAL QUOTA: measure what this removal frees, the same
        // way the store path charges it. Only an already-seeded counter is
        // adjusted; an unseeded one picks the removal up from disk.
        let local_guard = (matches!(scope, SecretScope::Local)
            && LOCAL_QUOTA_TRACKER.get(&self.base_path, delegate).is_some())
        .then(|| LocalQuotaGuard {
            base_path: self.base_path.clone(),
            delegate: delegate.clone(),
            old_blob: self.local_blob_charge(delegate, key),
            old_keys: self.local_keys_charge(delegate),
            old_snaps: local_tree_charge(&snap_dir).unwrap_or(u64::MAX),
            armed: true,
        });

        // Best-effort delete of the snapshot history. Removing a secret means
        // the user no longer wants any version of that value retained.
        if snap_dir.exists() {
            if let Err(e) = fs::remove_dir_all(&snap_dir) {
                warn_throttled!(
                    "failed to remove snapshots for {} / {key}: {e}",
                    delegate.encode()
                );
            }
        }

        match fs::remove_file(&secret_path) {
            Ok(()) => {
                // The blob is gone from disk; free its bytes from the user's
                // quota counter. `sub_saturating` is a no-op when the user is
                // not tracked yet, and saturates at 0 against any drift.
                if let SecretScope::User { id, .. } = &scope
                    && removed_blob_size > 0
                {
                    USER_QUOTA_TRACKER.sub_saturating(&self.base_path, id, removed_blob_size);
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(err.into()),
        }

        // Update persistent index FIRST. The previous version of this
        // method updated the in-memory map unconditionally and only
        // logged ReDb failures, which let a transient DB error
        // resurrect the deleted entry on the next restart (because
        // `new()` rebuilds the in-memory map from ReDb). Mirroring
        // `store_secret`, we treat persistence failure as fatal here
        // and only mutate the in-memory map after ReDb commits. (Only the
        // Local index has an in-memory map.)
        let secret_key = *key.hash();
        match &scope {
            SecretScope::Local => {
                let mut current: Vec<SecretKey> = self
                    .key_to_secret_part
                    .get(delegate)
                    .map(|e| e.value().iter().copied().collect())
                    .unwrap_or_default();
                current.retain(|k| k != &secret_key);
                if current.is_empty() {
                    self.db.remove_secrets_index(delegate).map_err(|e| {
                        std::io::Error::other(format!("Failed to update secrets index: {e}"))
                    })?;
                    self.key_to_secret_part.remove(delegate);
                } else {
                    self.db
                        .store_secrets_index(delegate, &current)
                        .map_err(|e| {
                            std::io::Error::other(format!("Failed to update secrets index: {e}"))
                        })?;
                    let secret_set: HashSet<SecretKey> = current.into_iter().collect();
                    self.key_to_secret_part.insert(delegate.clone(), secret_set);
                }
            }
            SecretScope::User { id, .. } => {
                let mut current = self.user_index(delegate, id)?;
                current.retain(|k| k != &secret_key);
                if current.is_empty() {
                    self.db
                        .remove_user_secrets_index(delegate, id.as_bytes())
                        .map_err(|e| {
                            std::io::Error::other(format!(
                                "Failed to update user secrets index: {e}"
                            ))
                        })?;
                } else {
                    self.db
                        .store_user_secrets_index(delegate, id.as_bytes(), &current)
                        .map_err(|e| {
                            std::io::Error::other(format!(
                                "Failed to update user secrets index: {e}"
                            ))
                        })?;
                }
            }
        }

        // Drop the raw key from the enumeration registry (#4355) after the
        // value + index are gone. Best-effort, like the rest of removal.
        // PER-USER QUOTA (#4561): the registry shrinks when its entry is dropped
        // (or the file is removed entirely at the last key), so free those bytes
        // from the user's footprint counter too. Stat the `.keys` file before
        // and after, applying the real (negative) delta.
        let keys_size_before = match &scope {
            SecretScope::User { .. } => self.keys_registry_size(delegate, &scope),
            SecretScope::Local => 0,
        };
        self.deregister_key(delegate, &scope, key);
        if let SecretScope::User { id, .. } = &scope {
            let keys_size_after = self.keys_registry_size(delegate, &scope);
            if keys_size_before > keys_size_after {
                USER_QUOTA_TRACKER.sub_saturating(
                    &self.base_path,
                    id,
                    keys_size_before - keys_size_after,
                );
            }
        }
        if let Some(guard) = local_guard {
            // `old_snaps == u64::MAX` means the history could not be measured
            // beforehand; leave the guard armed so the counter re-seeds.
            if guard.old_snaps != u64::MAX
                && let Ok(snaps_now) = local_tree_charge(&snap_dir)
            {
                guard.apply(self.local_blob_charge(delegate, key), guard.old_blob);
                guard.apply(self.local_keys_charge(delegate), guard.old_keys);
                guard.apply(snaps_now, guard.old_snaps);
                guard.disarm();
            }
        }

        Ok(())
    }

    /// [`get_secret`](Self::get_secret) for a read made on behalf of a
    /// delegate, which counts a failure on a blob that is present (#6368).
    /// Use this only where a failed read makes the delegate see the secret as
    /// absent. Export, copy-forward, migration and operator reads use the
    /// plain `get_secret`, so they cannot inflate the delegate-facing counters.
    pub(crate) fn get_secret_for_delegate(
        &self,
        delegate: &DelegateKey,
        key: &SecretsId,
        scope: SecretScope<'_>,
    ) -> Result<Zeroizing<Vec<u8>>, SecretStoreError> {
        let result = self.get_secret(delegate, key, scope);
        if let Err(e) = &result {
            note_read_failure(delegate, || key.encode(), e);
        }
        result
    }

    /// Read a secret under the given `scope`.
    ///
    /// `SecretScope::Local` is byte-for-byte the pre-#4381 read path (same
    /// on-disk path, node-KEK-derived DEK, legacy-fallback chain).
    /// `SecretScope::User` reads from `…/users/<user_id>/`, decrypting with
    /// the DEK derived from the caller's `dek_secret`. The User path has NO
    /// legacy-fallback chain (no historical user-scoped files exist), so a
    /// wrong `dek_secret` surfaces as a clean `Encryption` error.
    pub fn get_secret(
        &self,
        delegate: &DelegateKey,
        key: &SecretsId,
        scope: SecretScope<'_>,
    ) -> Result<Zeroizing<Vec<u8>>, SecretStoreError> {
        self.get_secret_in(delegate, key, &scope)
    }

    /// [`get_secret`](Self::get_secret) over a borrowed scope, so a caller that
    /// still needs the scope afterwards (`store_secret`) can read first.
    fn get_secret_in(
        &self,
        delegate: &DelegateKey,
        key: &SecretsId,
        scope: &SecretScope<'_>,
    ) -> Result<Zeroizing<Vec<u8>>, SecretStoreError> {
        let secret_path = self.scope_dir(delegate, scope).join(key.encode());
        // Only a file that does not exist is a missing secret. Any other read
        // failure (EIO, EACCES, EMFILE) must not look like absence: a delegate
        // that acts on "missing" can overwrite real data after a transient
        // error (#5857).
        #[allow(clippy::wildcard_enum_match_arm)] // io::ErrorKind is #[non_exhaustive]
        let blob = fs::read(secret_path).map_err(|e| match e.kind() {
            std::io::ErrorKind::NotFound => SecretStoreError::MissingSecret(key.clone()),
            _ => SecretStoreError::IO(e),
        })?;

        match scope {
            SecretScope::Local => {
                // Read path derives DEK on demand without caching (requires
                // &self). Cold reads pay one HKDF-SHA256 expand call (~µs).
                let encryption = self.cipher_for_read(delegate);
                // The post-#4144 / pre-#4140 auto-persisted `delegate_cipher`
                // file shows up here as `default_encryption`. Pre-#4143 blobs
                // written under the world-known constants are caught by the
                // last-tier `legacy_migration_encryption`.
                let legacy_chain = [&self.default_encryption];
                decrypt_secret_blob(
                    &encryption,
                    &legacy_chain,
                    self.legacy_migration_encryption.as_ref(),
                    &blob,
                    &key.encode(),
                )
            }
            SecretScope::User { dek_secret, .. } => {
                // User secrets are only ever written by THIS code under the
                // current format, so there is no legacy chain and no
                // migration cipher: pass empty fallbacks. A bad `dek_secret`
                // (wrong user) fails AEAD on the only attempted cipher and
                // returns `Encryption`.
                let encryption = self.derive_user_dek(delegate, dek_secret);
                decrypt_secret_blob(&encryption, &[], None, &blob, &key.encode())
            }
        }
    }

    /// Select the scope DEK for a READ (no caching, no `&mut self`). Mirrors
    /// the read-side DEK selection in `get_secret`, factored out so the key
    /// registry read/write share the exact same key material as the secret
    /// values they describe.
    fn encryption_for_scope_read(
        &self,
        delegate: &DelegateKey,
        scope: &SecretScope<'_>,
    ) -> Encryption {
        match scope {
            SecretScope::Local => self.cipher_for_read(delegate),
            SecretScope::User { dek_secret, .. } => self.derive_user_dek(delegate, dek_secret),
        }
    }

    /// Path of the encrypted key registry for `(delegate, scope)`.
    pub(in crate::wasm_runtime) fn key_registry_path(
        &self,
        delegate: &DelegateKey,
        scope: &SecretScope<'_>,
    ) -> PathBuf {
        self.scope_dir(delegate, scope).join(KEY_REGISTRY_FILE)
    }

    /// Read and decrypt the raw-key registry for a scope.
    ///
    /// Tri-state, so the caller can tell "no keys yet" apart from "the
    /// existing registry is momentarily unreadable" and thereby FAIL SAFE
    /// instead of fail-destructive (see [`register_key`](Self::register_key)):
    ///
    /// - File absent (`NotFound`) → `Ok(Vec::new())`. A scope that never
    ///   stored a secret (or a pre-enumeration on-disk store) legitimately has
    ///   no registry; treating this as an empty list is correct and a
    ///   subsequent write may create the file.
    /// - File present + decrypts + parses → `Ok(keys)`.
    /// - File present but UNREADABLE — any non-`NotFound` IO error (EACCES,
    ///   EIO, EMFILE, a read racing the tmp+rename), a malformed header, or an
    ///   AEAD decrypt failure → `Err`. The on-disk blob's true contents are
    ///   UNKNOWN, so the caller MUST NOT overwrite it from an assumed-empty
    ///   base. We return `Err` (logging loudly) precisely so `register_key` /
    ///   `deregister_key` bail without clobbering a registry that may hold
    ///   thousands of valid, decryptable keys. A transient IO hiccup must not
    ///   be amplified into permanent loss of the *enumerable* key set (secret
    ///   VALUES are never affected — the registry is written independently of,
    ///   and strictly after, the durable value+index commit).
    fn read_key_registry(
        &self,
        delegate: &DelegateKey,
        scope: &SecretScope<'_>,
    ) -> std::io::Result<Vec<Vec<u8>>> {
        let path = self.key_registry_path(delegate, scope);
        let blob = match read_bounded(&path, MAX_LEGACY_KEY_REGISTRY_FILE_BYTES) {
            Ok(Some(b)) => b,
            Ok(None) => {
                warn_throttled!(
                    path = %path.display(),
                    max = MAX_LEGACY_KEY_REGISTRY_FILE_BYTES,
                    "key registry larger than any registry a release has written; not loading \
                     it (treated as malformed: left on disk, enumeration returns empty for this \
                     scope; secret VALUES unaffected)"
                );
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "key registry blob too large",
                ));
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => {
                warn_throttled!(
                    path = %path.display(),
                    error = %e,
                    "key registry UNREADABLE (transient IO error); preserving on-disk registry \
                     and refusing to overwrite it from empty (secret VALUES unaffected)"
                );
                return Err(e);
            }
        };
        if blob.len() < HEADER_LEN || blob.first().copied() != Some(VERSION_V1) {
            warn_throttled!(
                path = %path.display(),
                "key registry blob MALFORMED; preserving it on disk and refusing to overwrite \
                 from empty so a recoverable/legacy blob is not destroyed (enumeration returns \
                 empty for this scope until the blob is readable again; secret VALUES unaffected)"
            );
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "key registry blob malformed (bad header)",
            ));
        }
        let encryption = self.encryption_for_scope_read(delegate, scope);
        let nonce = XNonce::from_slice(&blob[1..HEADER_LEN]);
        match encryption.cipher.decrypt(nonce, &blob[HEADER_LEN..]) {
            Ok(plaintext) => {
                let mut keys = decode_secret_key_list(&plaintext);
                // A registry written before key lengths were bounded may hold
                // keys this code no longer registers; drop them so the list,
                // and the next write of it, stays within the current bound.
                let before = keys.len();
                keys.retain(|k| k.len() <= MAX_SECRET_KEY_BYTES);
                if keys.len() != before {
                    tracing::info!(
                        path = %path.display(),
                        dropped = before - keys.len(),
                        max_key_bytes = MAX_SECRET_KEY_BYTES,
                        "key registry holds keys longer than the current bound; dropping them \
                         from enumeration (their values stay readable)"
                    );
                }
                Ok(keys)
            }
            Err(_) => {
                warn_throttled!(
                    path = %path.display(),
                    "key registry decrypt FAILED; preserving the blob on disk and refusing to \
                     overwrite from empty (enumeration returns empty for this scope until the \
                     blob decrypts again; secret VALUES are unaffected)"
                );
                Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "key registry decrypt failed",
                ))
            }
        }
    }

    /// Encrypt `keys` and atomically write the registry file for the scope,
    /// reusing the same `[VERSION_V1][nonce][AEAD]` layout, per-write random
    /// nonce, owner-only perms, and tmp+rename discipline as the secret values.
    ///
    /// Returns `Err` on a genuine persistence failure (encrypt, mkdir, or
    /// write/rename). The `store_secret`/`register_key`/`deregister_key` callers
    /// treat this as best-effort (a stale/absent registry only degrades future
    /// enumeration, never a value's readability) and ignore the error after the
    /// internal log; the copy-forward enumeration copy (#4117 P1) PROPAGATES it,
    /// because a sealed migration whose enumeration silently failed would leave
    /// River-style discovery empty forever.
    fn write_key_registry(
        &self,
        delegate: &DelegateKey,
        scope: &SecretScope<'_>,
        encryption: &Encryption,
        keys: &[Vec<u8>],
    ) -> std::io::Result<()> {
        // #6368: every caller is gated already; this is the backstop for one
        // that is not (the registry is under the same DEK as the blobs).
        if let Err(e) = self.refuse_if_kek_mismatched(delegate, scope) {
            return Err(std::io::Error::other(e.to_string()));
        }
        let scope_path = self.scope_dir(delegate, scope);
        let path = scope_path.join(KEY_REGISTRY_FILE);

        if keys.is_empty() {
            // Nothing left to enumerate; remove the registry so a future read
            // sees a clean empty scope instead of an empty-list blob. Clearing
            // is best-effort (a stale empty registry is harmless), so a remove
            // failure is logged but still reported Ok.
            match fs::remove_file(&path) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => {
                    warn_throttled!(path = %path.display(), error = %e, "failed to clear key registry")
                }
            }
            return Ok(());
        }

        let plaintext = encode_secret_key_list(keys.iter().map(|k| k.as_slice()));
        let nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);
        let aead = match encryption.cipher.encrypt(&nonce, plaintext.as_slice()) {
            Ok(a) => a,
            Err(e) => {
                warn_throttled!(error = %e, "failed to encrypt key registry");
                return Err(std::io::Error::other(format!("encrypt key registry: {e}")));
            }
        };
        let mut blob = Vec::with_capacity(HEADER_LEN + aead.len());
        blob.push(VERSION_V1);
        blob.extend_from_slice(nonce.as_slice());
        blob.extend_from_slice(&aead);

        if let Err(e) = fs::create_dir_all(&scope_path) {
            warn_throttled!(path = %scope_path.display(), error = %e, "failed to create scope dir for key registry");
            return Err(e);
        }
        if let Err(e) = ensure_owner_only_tree(&self.base_path, &scope_path) {
            warn_throttled!(path = %scope_path.display(), error = %e, "chmod scope dir tree failed (key registry)");
        }
        // `.with_extension(...)` is wrong for the `.keys` dotfile: a
        // leading-dot filename is all stem with no extension, so
        // `.with_extension("keys.tmp")` would yield `.keys.keys.tmp`.
        // Build the sibling tmp path by appending the suffix to the full
        // file name instead, giving `.keys.tmp`. A fixed suffix is safe
        // because `&mut self` precludes concurrent in-process writers.
        let tmp_path = {
            let mut name = path
                .file_name()
                .map(|n| n.to_os_string())
                .unwrap_or_else(|| std::ffi::OsString::from(KEY_REGISTRY_FILE));
            name.push(".tmp");
            scope_path.join(name)
        };
        let write_res = (|| -> std::io::Result<()> {
            let mut file = create_owner_only(&tmp_path)?;
            file.write_all(&blob)?;
            file.sync_all()?;
            fs::rename(&tmp_path, &path)
        })();
        if let Err(e) = write_res {
            warn_throttled!(path = %path.display(), error = %e, "failed to persist key registry");
            // Best-effort cleanup of the orphaned tmp file; a leftover tmp is
            // harmless (the next write unlinks it via `create_owner_only`) so
            // a failure to remove it here is intentionally ignored.
            if let Err(rm_err) = fs::remove_file(&tmp_path) {
                tracing::debug!(path = %tmp_path.display(), error = %rm_err, "tmp registry cleanup failed (harmless)");
            }
            return Err(e);
        }
        Ok(())
    }

    /// Register `key`'s raw bytes in the scope's enumeration registry. Called
    /// after a secret VALUE has been durably committed by `store_secret`.
    /// Idempotent (re-storing an existing key is a no-op for the registry) and
    /// capped at [`MAX_REGISTERED_KEYS_PER_SCOPE`] to bound amplification.
    ///
    /// Best-effort / advisory AND fail-safe: if the existing registry is
    /// unreadable (transient IO error, malformed header, or decrypt failure),
    /// [`read_key_registry`](Self::read_key_registry) returns `Err`, and we
    /// ABORT the update — leaving the on-disk registry untouched — rather than
    /// rewriting it from an assumed-empty base. Overwriting on a read error
    /// would amplify a momentary, recoverable failure into permanent loss of
    /// the *enumerable* key set (a valid registry holding thousands of keys
    /// would be replaced by a single-key blob). The secret VALUE has already
    /// been durably committed by the caller, so a refused registry update
    /// never blocks or fails the value write — it only delays this one key's
    /// enumerability until a later successful write, and the loud warn in
    /// `read_key_registry` is the operator's signal that enumeration coverage
    /// is temporarily incomplete.
    fn register_key(
        &self,
        delegate: &DelegateKey,
        scope: &SecretScope<'_>,
        encryption: &Encryption,
        key: &SecretsId,
    ) {
        let mut keys = match self.read_key_registry(delegate, scope) {
            Ok(keys) => keys,
            Err(e) => {
                // Fail-safe: the existing registry's contents are unknown, so
                // do NOT clobber it. The value write already committed.
                warn_throttled!(
                    delegate = %delegate.encode(),
                    error = %e,
                    "skipping key-registry update on unreadable registry; on-disk registry left \
                     intact, this key is temporarily not enumerable (secret VALUE was stored)"
                );
                return;
            }
        };
        if keys.iter().any(|k| k.as_slice() == key.key()) {
            return;
        }
        // A key longer than the host function accepts can still arrive through
        // import or the CLI. It is stored but not registered, like a key past
        // the cap, so the registry stays under `MAX_KEY_REGISTRY_FILE_BYTES`.
        if key.key().len() > MAX_SECRET_KEY_BYTES {
            warn_throttled!(
                delegate = %delegate.encode(),
                key_len = key.key().len(),
                max = MAX_SECRET_KEY_BYTES,
                "secret key too long to register for enumeration (value still stored)"
            );
            return;
        }
        if keys.len() >= self.max_registered_keys_per_scope {
            warn_throttled!(
                delegate = %delegate.encode(),
                cap = self.max_registered_keys_per_scope,
                "key enumeration registry at capacity; new key not enumerable (value still stored)"
            );
            return;
        }
        keys.push(key.key().to_vec());
        // Best-effort (advisory registry, already logged internally on failure):
        // the secret VALUE + index are already durably committed. The named
        // underscore binding consumes the `#[must_use]` result without a bare
        // `let _` (clippy::let_underscore_must_use).
        let _registry_write = self.write_key_registry(delegate, scope, encryption, &keys);
    }

    /// Drop `key` from the scope's enumeration registry. Called after
    /// `remove_secret` deletes the value. A no-op if the key was never
    /// registered (e.g. it was stored before this feature, or evicted at cap).
    ///
    /// Fail-safe like [`register_key`](Self::register_key): on an unreadable
    /// registry we abort rather than rewriting from empty, so a transient read
    /// error never drops the rest of the enumerable set. The stale entry for
    /// the now-removed key is harmless — `list_secret_keys` only reports keys,
    /// and a later successful read/write reconciles it.
    fn deregister_key(&self, delegate: &DelegateKey, scope: &SecretScope<'_>, key: &SecretsId) {
        let mut keys = match self.read_key_registry(delegate, scope) {
            Ok(keys) => keys,
            Err(e) => {
                warn_throttled!(
                    delegate = %delegate.encode(),
                    error = %e,
                    "skipping key-registry deregister on unreadable registry; on-disk registry \
                     left intact (a stale entry for the removed key is harmless)"
                );
                return;
            }
        };
        let before = keys.len();
        keys.retain(|k| k.as_slice() != key.key());
        if keys.len() == before {
            return;
        }
        let encryption = self.encryption_for_scope_read(delegate, scope);
        // Best-effort (advisory registry, already logged internally on failure).
        // Named underscore binding avoids clippy::let_underscore_must_use.
        let _registry_write = self.write_key_registry(delegate, scope, &encryption, &keys);
    }

    /// Enumerate the raw keys of every secret stored under `scope` whose key
    /// begins with `prefix` (an empty prefix lists all). Returns the raw key
    /// bytes the delegate originally supplied to `store_secret`, deduplicated
    /// and capped at [`MAX_REGISTERED_KEYS_PER_SCOPE`] by construction.
    ///
    /// # Errors
    /// An I/O error reading the registry (anything but absent or corrupt).
    ///
    /// This is the host-side backing for the `__frnt__delegate__list_secrets`
    /// hostcall (#4355): it lets a delegate rediscover an open-ended key family
    /// (e.g. `room:<owner_vk>`) that it would otherwise have to track itself.
    pub fn list_secret_keys(
        &self,
        delegate: &DelegateKey,
        scope: SecretScope<'_>,
        prefix: &[u8],
    ) -> std::io::Result<Vec<Vec<u8>>> {
        // A registry that is present but corrupt (malformed header or AEAD
        // failure, reported as `InvalidData`) enumerates as empty: that is
        // deterministic, retrying cannot help, and the value read/write paths
        // are independent of the registry (policy for corrupt blobs: #6323).
        // `read_key_registry` already logged the cause loudly and did NOT
        // overwrite the on-disk blob.
        //
        // Any OTHER failure is an I/O error (EIO, EACCES, EMFILE, ...). That
        // must not read as "this delegate has no secrets": a delegate that
        // rediscovers its rooms through this call would conclude it holds
        // none and could seal a migration as empty (#5857). It is returned
        // so the host function can fail the call.
        let mut keys = match self.read_key_registry(delegate, &scope) {
            Ok(keys) => keys,
            Err(e) => {
                // Delegate-facing: a present registry that cannot be read.
                // `InvalidData` (malformed header or AEAD failure; the two
                // are not distinguishable here) is the "enumerates as empty"
                // case, so it counts as an authentication failure. Any other
                // error is an I/O failure.
                let kind = if e.kind() == std::io::ErrorKind::InvalidData {
                    read_failures::FailureKind::Auth
                } else {
                    read_failures::FailureKind::Io
                };
                read_failures::record_failure(&delegate.to_string(), KEY_REGISTRY_FILE, kind);
                if kind == read_failures::FailureKind::Auth {
                    Vec::new()
                } else {
                    return Err(e);
                }
            }
        };
        // Defense-in-depth (#4117 L2): never surface the reserved
        // `\0freenet-migrate/` coordination namespace to a delegate. These are
        // node/app copy-forward markers, not user keys — a consumer must never
        // see them even if one slipped into the enumeration registry.
        keys.retain(|k| !k.starts_with(MIGRATE_RESERVED_NAMESPACE_PREFIX));
        if !prefix.is_empty() {
            keys.retain(|k| k.starts_with(prefix));
        }
        Ok(keys)
    }

    /// Enumerate the snapshot history for a given `(delegate, secret_id)`
    /// pair under `scope`, oldest-first. Returns an empty vector if the secret
    /// was never overwritten (no snapshot directory exists). Does not decrypt;
    /// callers that want the plaintext can `restore_snapshot` and then
    /// `get_secret`.
    ///
    /// The snapshot history lives under the scope's `.snapshots/` directory,
    /// so a `Local` secret and a `User` secret sharing the same `SecretsId`
    /// have independent histories. For `Local`, `scope_dir` returns the exact
    /// pre-#4381 path, so Local listing is byte-for-byte unchanged.
    pub fn list_snapshots(
        &self,
        delegate: &DelegateKey,
        key: &SecretsId,
        scope: SecretScope<'_>,
    ) -> Result<Vec<SnapshotMetadata>, SecretStoreError> {
        let scope_path = self.scope_dir(delegate, &scope);
        let snap_dir = snapshot_dir_for(&scope_path, key);
        Ok(list_snapshots(&snap_dir)?)
    }

    /// Promote a previously-captured snapshot back to the active path.
    ///
    /// Mirrors the durability discipline of `store_secret`: the current
    /// active value (if any) is snapshotted first (so restore is itself
    /// reversible), then the chosen snapshot is copied to a `.tmp` file,
    /// fsynced, and atomically renamed onto the active path. The ReDb
    /// index and in-memory cache are updated last so a crash between the
    /// rename and the index update still leaves the active value
    /// readable on the next `get_secret`.
    ///
    /// The find / reversibility-snapshot / atomic-write sequence is
    /// delegated to the shared [`restore_snapshot_file`] (so the node
    /// runtime and the `freenet secrets snapshot-restore` CLI can't
    /// drift); this wrapper then adds the index repair and the
    /// best-effort history thin, in that order — matching the
    /// pre-extraction inline implementation exactly, so a failed index
    /// repair never prunes snapshot history a retry would need.
    ///
    /// If multiple snapshots share `timestamp_ms` (collision suffixes
    /// from same-millisecond writes), the unsuffixed file wins; absent
    /// that, the lowest-numbered suffix wins. To restore a specific
    /// collision-suffix entry, callers can use [`list_snapshots`] and
    /// pick the entry's `path` directly (a future API may take
    /// `SnapshotMetadata` directly).
    ///
    /// Does NOT require the delegate's cipher to be registered — restore
    /// is byte-level copy, not re-encryption. The restored ciphertext
    /// remains decryptable by whatever cipher wrote it.
    ///
    /// The restore operates within `scope`: the snapshot history, active
    /// path, and index repair all target the scope's tree/table. For
    /// `Local`, `scope_dir` returns the exact pre-#4381 path and the index
    /// repair goes through the single-user index, so Local restore is
    /// byte-for-byte unchanged.
    ///
    /// # Errors
    /// - `SnapshotNotFound` if no snapshot matches `timestamp_ms`
    /// - `IO` for filesystem errors during the copy / rename / fsync
    pub fn restore_snapshot(
        &mut self,
        delegate: &DelegateKey,
        key: &SecretsId,
        scope: SecretScope<'_>,
        timestamp_ms: u64,
    ) -> Result<(), SecretStoreError> {
        // #6368: a restore also thins snapshot history, which deletes.
        self.refuse_if_kek_mismatched(delegate, &scope)?;
        let scope_path = self.scope_dir(delegate, &scope);
        // A restore changes the Local footprint without maintaining the quota
        // counter; drop it on every exit so the next write re-seeds from disk.
        let _local_quota = matches!(scope, SecretScope::Local).then(|| LocalQuotaGuard {
            base_path: self.base_path.clone(),
            delegate: delegate.clone(),
            old_blob: 0,
            old_keys: 0,
            old_snaps: 0,
            armed: true,
        });

        // Byte-level restore: find the snapshot, reversibly snapshot the
        // current active value, atomic tmp+fsync+rename onto the active
        // path. This durability discipline lives in exactly one place
        // ([`restore_snapshot_file`]) so the node runtime and the
        // `freenet secrets snapshot-restore` CLI cannot drift. The CLI
        // cannot reconstruct a `SecretsId` from the on-disk name (the
        // pre-image bytes are not persisted), so the shared core is keyed
        // on the encoded secret id rather than the typed `key`. Thinning
        // is deliberately NOT part of the core — we thin below, after the
        // index repair, to preserve the pre-extraction order.
        let take_snapshot = self.snapshots_enabled && matches!(scope, SecretScope::Local);
        match restore_snapshot_file(
            &scope_path,
            &key.encode(),
            timestamp_ms,
            // The runtime API selects by timestamp only (unsuffixed-wins);
            // explicit collision-suffix selection is a CLI affordance.
            None,
            take_snapshot,
        ) {
            Ok(()) => {}
            Err(RestoreError::NotFound(timestamp_ms)) => {
                return Err(SecretStoreError::SnapshotNotFound {
                    key: key.clone(),
                    timestamp_ms,
                });
            }
            Err(RestoreError::Io(e)) => return Err(e.into()),
        }

        // `restore_snapshot_file` (and the reversibility snapshot it takes)
        // `create_dir_all` the scope tree, chmodding only the leaves they
        // create. For a User restore that materializes `<delegate>/users`
        // and `<delegate>` (when restore is a delegate's first write) under
        // the umask, so tighten the whole tree from base down to the leaf.
        // For Local the leaf IS `<delegate>` → the same single chmod as the
        // pre-#4381 path.
        if let Err(e) = ensure_owner_only_tree(&self.base_path, &scope_path) {
            tracing::warn!(path = %scope_path.display(), error = %e, "chmod scope dir tree failed");
        }

        // Index repair: only needed if the entry was previously removed
        // (e.g. user called `remove_secret` then realized they wanted a
        // value back). In the common case the secret is already in the
        // index and the block below is a no-op (no ReDb write). This is
        // the only part of restore that needs the index, so it stays here
        // rather than in the shared filesystem core.
        // Local and User repair disjoint tables; the Local branch is
        // byte-for-byte the pre-#4381 code (it skips the ReDb write when
        // the key is already present, rather than rewriting unconditionally).
        let secret_key = *key.hash();
        match &scope {
            SecretScope::Local => {
                let mut current_secrets: Vec<[u8; 32]> = self
                    .key_to_secret_part
                    .get(delegate)
                    .map(|entry| entry.value().iter().copied().collect())
                    .unwrap_or_default();
                if !current_secrets.contains(&secret_key) {
                    current_secrets.push(secret_key);
                    self.db
                        .store_secrets_index(delegate, &current_secrets)
                        .map_err(|e| {
                            std::io::Error::other(format!("Failed to update secrets index: {e}"))
                        })?;
                    let secret_set: HashSet<SecretKey> = current_secrets.into_iter().collect();
                    self.key_to_secret_part.insert(delegate.clone(), secret_set);
                }
            }
            SecretScope::User { id, .. } => {
                let mut current_secrets = self.user_index(delegate, id)?;
                if !current_secrets.contains(&secret_key) {
                    current_secrets.push(secret_key);
                    self.db
                        .store_user_secrets_index(delegate, id.as_bytes(), &current_secrets)
                        .map_err(|e| {
                            std::io::Error::other(format!(
                                "Failed to update user secrets index: {e}"
                            ))
                        })?;
                }
            }
        }

        // Best-effort thin LAST — only after the index repair above has
        // committed. Mirrors the pre-extraction order: a failed index
        // store early-returns above, so the snapshot history is left
        // intact for a clean retry instead of having already pruned source
        // snapshots. Thinning touches only `.snapshots/`; a failure here
        // self-corrects on the next write.
        //
        // WITHOUT the byte budget: a restore is a RECOVERY operation, and
        // an operator walking back through versions is the worst moment to
        // garbage-collect. Applying the budget here would let the
        // reversibility snapshot the restore just added push several older
        // versions — possibly including the one just restored FROM — over
        // the limit and delete them. The count tiers and `max_age` still
        // apply, so nothing is exempt indefinitely, and the next ordinary
        // `store_secret` enforces the budget in full. See
        // `RetentionPolicy::without_byte_budget`.
        if take_snapshot {
            let snap_dir = snapshot_dir_for(&scope_path, key);
            if snap_dir.exists() {
                thin_snapshots(
                    &snap_dir,
                    &self.retention.without_byte_budget(),
                    SystemTime::now(),
                );
            }
        }

        Ok(())
    }

    // ===================== Export / import (P3 of #4381) =====================
    //
    // The export path enumerates every `(DelegateKey, secret_hash)` the store
    // holds for a scope (from disk, see `walk_scope_secrets_on_disk`), reads
    // the active on-disk blob, and decrypts it. It recovers only the
    // `bs58(hash)` on-disk name — NOT the `SecretsId` pre-image, which the
    // store never persists (the ReDb index stores `SecretsId::hash` only). So
    // both export and import are keyed on the raw 32-byte hash. That is
    // sufficient: `store_secret`/`get_secret` only ever use `key.encode()`
    // (= `bs58(hash)`) for the on-disk path and `*key.hash()` for the index;
    // the pre-image is dead weight for storage. Reconstructing the original
    // `DelegateKey` on the import node is deterministic (it is content-derived
    // from the delegate's wasm+params), so a re-installed webapp shipping the
    // same delegate yields the same key and the imported secrets line up.

    /// Map `delegate-key-bytes (32) -> real CodeHash` from this store's in-memory
    /// index for `scope`, so the on-disk enumeration can recover the real
    /// `code_hash` of a delegate the dir name (key-only) can't carry. A
    /// delegate missing here is looked up in ReDb per key by
    /// [`Self::code_hash_from_db`]; see there for why. A User scope has no
    /// in-memory index, so it is always looked up there.
    fn index_code_hashes_by_key(
        &self,
        scope: &SecretScope<'_>,
    ) -> std::collections::HashMap<[u8; 32], CodeHash> {
        let mut out = std::collections::HashMap::new();
        match scope {
            SecretScope::Local => {
                for entry in self.key_to_secret_part.iter() {
                    let dk = entry.key();
                    // `DelegateKey` derefs to its 32-byte key.
                    out.insert(**dk, *dk.code_hash());
                }
            }
            SecretScope::User { .. } => {}
        }
        out
    }

    /// The real code hash of delegate `key` for `scope`, from the shared ReDb
    /// index, when this store's in-memory index does not have it (for a User
    /// scope, always).
    ///
    /// Each `Runtime` owns its own `SecretsStore`, whose in-memory Local index is
    /// loaded from ReDb at construction and then updated only by its own
    /// writes, while every delegate secret write now happens on the node's one
    /// delegate executor (`PooledDelegateRunner`) and the hosted export runs
    /// on a POOLED executor. Without this, every delegate registered after
    /// startup would export with the placeholder. ReDb is shared and written
    /// before the in-memory mirror. One prefix scan per delegate directory
    /// found on disk. For a user scope the scan visits that delegate key's
    /// rows for ALL users and keeps the requesting user's, so the cost is
    /// bounded by the key's rows, not the whole index.
    fn code_hash_from_db(&self, key: &[u8; 32], scope: &SecretScope<'_>) -> Option<CodeHash> {
        let user = match scope {
            SecretScope::Local => None,
            SecretScope::User { id, .. } => Some(id.as_bytes()),
        };
        match self.db.code_hashes_for_delegate(key, user) {
            Ok(hashes) => hashes.first().map(CodeHash::from),
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    "Export: could not read the secrets index from ReDb; this \
                     delegate's code hash falls back to the placeholder"
                );
                None
            }
        }
    }

    /// Count the secrets under `scope` on disk, STOPPING as soon as the count
    /// reaches `stop_at`. Used for the export count-cap pre-check so an
    /// over-limit (attacker-controlled) scope is rejected without materializing
    /// — or even fully traversing past `stop_at` — its entries. Same disk walk /
    /// filter as the gather, and the same fail-loud I/O semantics.
    fn count_scope_secrets_on_disk(
        &self,
        scope: &SecretScope<'_>,
        stop_at: usize,
    ) -> Result<usize, SecretStoreError> {
        let mut count = 0usize;
        self.walk_scope_secrets_on_disk(scope, |_delegate, _secret_hash| {
            count += 1;
            if count >= stop_at {
                std::ops::ControlFlow::Break(())
            } else {
                std::ops::ControlFlow::Continue(())
            }
        })?;
        Ok(count)
    }

    /// Shared on-disk scope walk: invoke `visit` once per secret blob under
    /// `scope` by walking the on-disk `secrets_dir` (the shared source of truth)
    /// instead of this store's per-instance in-memory index. `visit` returns
    /// [`ControlFlow::Break`](std::ops::ControlFlow) to stop early. The gather
    /// ([`Self::export_scope_entries_bounded`]) and the count
    /// ([`Self::count_scope_secrets_on_disk`]) both stream through this one
    /// walker, so they can never diverge in filter / scope / error handling.
    ///
    /// WHY (the cross-executor correctness fix): each pooled `Executor` owns its
    /// OWN `SecretsStore` with its own in-memory index, but ALL of them write to
    /// the SAME `secrets_dir`. A `store_secret` on executor A updates only A's
    /// index; an export running on executor B would miss A's just-written secret
    /// if it enumerated B's in-memory index — a silently incomplete backup once
    /// the export runs off-loop concurrently with normal ops. Walking the disk
    /// includes EVERY committed write regardless of which executor made it.
    ///
    /// Consistency: `store_secret`/`import_secret_by_hash` write each secret blob
    /// via tmp-file + fsync + atomic `rename` into place, so a concurrent walk
    /// only ever sees a fully-written active file (a torn read is impossible at
    /// the active path; even so, a bad blob fails AEAD on read → a clean export
    /// error, never silent corruption).
    ///
    /// On-disk layout (see [`Self::scope_dir`]):
    /// - `Local` => `base_path/<delegate>/<bs58(secret_hash)>`
    /// - `User`  => `base_path/<delegate>/users/<user_id>/<bs58(secret_hash)>`
    ///
    /// A "secret blob" is a REGULAR FILE whose name bs58-decodes to exactly 32
    /// bytes. That positive filter inherently rejects every non-secret entry
    /// (`.keys`, `.keys.tmp`, `<hash>.tmp`, `node_kek`, `kek_backend*` — none
    /// bs58-decode to 32 bytes) and every directory (`.snapshots/`, `users/`,
    /// and the delegate dirs themselves); the known non-secret names are also
    /// skipped explicitly as belt-and-suspenders.
    ///
    /// The reconstructed `DelegateKey` carries the real 32-byte key (the
    /// directory name) and the real `code_hash` recovered from the in-memory
    /// Local index (see [`Self::index_code_hashes_by_key`]) or from ReDb (see
    /// [`Self::code_hash_from_db`]), or a ZERO placeholder when neither has it.
    /// `code_hash` is never consulted by
    /// [`Self::scope_dir`], [`Self::derive_user_dek`], [`Self::cipher_for_read`],
    /// or `read_secret_by_hash` (all key-only via `delegate.encode()`), so the
    /// placeholder reads and decrypts the secret identically; it only ends up as
    /// a (functionally inert) 32-byte value in the exported bundle's `code_hash`.
    ///
    /// FAIL-LOUD: an UNEXPECTED I/O error (permission denied, EIO, a vanished
    /// mount — anything other than `NotFound`) is PROPAGATED, not swallowed.
    /// Swallowing it would let the export seal a SUCCESSFUL but silently
    /// INCOMPLETE bundle — the same silent-incompleteness class this whole fix
    /// removes, via a different door. `NotFound` is the one expected-absent case
    /// (base_path or a user-scope dir simply doesn't exist ⇒ that scope has no
    /// secrets) and is treated as empty/skip.
    fn walk_scope_secrets_on_disk(
        &self,
        scope: &SecretScope<'_>,
        mut visit: impl FnMut(DelegateKey, SecretKey) -> std::ops::ControlFlow<()>,
    ) -> Result<(), SecretStoreError> {
        use std::ops::ControlFlow;
        // Iterate the delegate directories under base_path. Each is named
        // `bs58(delegate_key)`; non-directory / non-bs58 root entries
        // (`node_kek`, `kek_backend`, `kek_backend.tmp`) are skipped by the
        // 32-byte-bs58 decode below. A missing base_path ⇒ no secrets; any other
        // read error is unexpected ⇒ fail loud.
        let delegate_dirs = match fs::read_dir(&self.base_path) {
            Ok(rd) => rd,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(SecretStoreError::IO(e)),
        };
        // Recover each delegate's real `code_hash` from the in-memory index when
        // this executor knows it, else from ReDb. The on-disk delegate dir name
        // encodes only the 32-byte key (`DelegateKey::encode()`), NOT the code_hash — but the
        // bundle records `code_hash`, and `DelegateKey`'s `Eq`/`Hash` cover both
        // fields, so a placeholder would make the exported key `!=` the real one.
        // code_hash is otherwise inert (path/DEK/read are key-only), so a secret
        // whose index row is missing still exports + decrypts correctly under
        // the zero placeholder; it just carries a placeholder code_hash in the
        // bundle (inert for import).
        let code_hashes = self.index_code_hashes_by_key(scope);
        for delegate_entry in delegate_dirs {
            // A per-entry read error mid-iteration is unexpected ⇒ fail loud.
            let delegate_entry = delegate_entry.map_err(SecretStoreError::IO)?;
            let delegate_path = delegate_entry.path();
            if !delegate_path.is_dir() {
                continue;
            }
            let Some(delegate_name) = delegate_entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            let Some(delegate_key_bytes) = decode_bs58_32(&delegate_name) else {
                continue; // not a delegate dir (e.g. a stray non-bs58 name)
            };
            let code_hash = code_hashes
                .get(&delegate_key_bytes)
                .copied()
                .or_else(|| self.code_hash_from_db(&delegate_key_bytes, scope))
                .unwrap_or_else(|| CodeHash::from(&[0u8; 32]));
            let delegate = DelegateKey::new(delegate_key_bytes, code_hash);

            // The directory that actually holds this scope's secret files.
            let scope_path = match scope {
                SecretScope::Local => delegate_path.clone(),
                SecretScope::User { id, .. } => delegate_path.join("users").join(id.encode()),
            };
            // A missing scope dir ⇒ this delegate has no secrets for this scope
            // (expected). Any other read error is unexpected ⇒ fail loud.
            let files = match fs::read_dir(&scope_path) {
                Ok(rd) => rd,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(SecretStoreError::IO(e)),
            };
            for file_entry in files {
                let file_entry = file_entry.map_err(SecretStoreError::IO)?;
                // Only regular files whose name bs58-decodes to a 32-byte hash.
                let name = file_entry.file_name();
                let Some(name) = name.to_str() else { continue };
                if name == KEY_REGISTRY_FILE || name == SNAPSHOTS_DIR || name.ends_with(".tmp") {
                    continue;
                }
                let Some(secret_hash) = decode_bs58_32(name) else {
                    continue;
                };
                // Confirm it is a regular file (not a dir like `users/`).
                match file_entry.file_type() {
                    Ok(ft) if ft.is_file() => {}
                    _ => continue,
                }
                if let ControlFlow::Break(()) = visit(delegate.clone(), secret_hash) {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    /// Sum a single user's TOTAL on-disk footprint across ALL delegates: the
    /// active secret-value blobs PLUS the per-(delegate,user) `.keys`
    /// enumeration registry files. This is the quota's lazy seed (#4561).
    ///
    /// # What's counted (and why this is the WHOLE footprint)
    ///
    /// Everything a hosted user can grow under their `users/<user_id>/` tree:
    ///
    /// - active secret-value blobs (`metadata().len()` each), and
    /// - the `.keys` registry file under each delegate's user scope dir, which
    ///   `register_key` appends to (a user with many/large distinct KEYS grows
    ///   it even with tiny values).
    ///
    /// `.snapshots/` is deliberately NOT a vector here because secret-value
    /// snapshots are DISABLED for the per-user scope (see `store_secret`), so a
    /// per-user tree never accrues snapshot history. Counting active blobs +
    /// `.keys` therefore covers the entire footprint, and the per-write delta
    /// accounting tracks exactly these same two components, so the seed and the
    /// running counter can never disagree.
    ///
    /// `walk_scope_secrets_on_disk` visits once PER BLOB (so a delegate recurs
    /// for each of its blobs); we add each delegate's `.keys` file exactly once
    /// via a seen-set so it isn't multiply counted.
    ///
    /// ORPHAN `.keys` (the post-restart under-enforcement fix): the walker only
    /// visits delegate/user scopes that have at least one ACTIVE blob, so a
    /// `users/<user_id>/.keys` file with zero remaining active blobs (e.g. a
    /// crash/error between deleting the last value and `deregister_key`) would
    /// be missed — the seed would under-count, and after a restart the tracker
    /// would admit writes past the real footprint (the WRONG direction for an
    /// abuse control). So a SECOND pass scans every delegate's
    /// `users/<user_id>/` for a `.keys` file the first pass didn't already
    /// count, and adds its size. Together the two passes count every `.keys`
    /// file under the user's tree, active blobs or not.
    ///
    /// Runs once per user per process; subsequent ops are O(1) atomic
    /// adjustments. FAIL-LOUD on an unexpected I/O error: a silently-too-low
    /// seed would let a user exceed their quota.
    fn seeded_user_total(&self, scope: &SecretScope<'_>) -> Result<u64, SecretStoreError> {
        let mut total: u64 = 0;
        let mut walk_err: Option<SecretStoreError> = None;
        let mut keys_counted: HashSet<DelegateKey> = HashSet::new();
        self.walk_scope_secrets_on_disk(scope, |delegate, secret_hash| {
            // Count this delegate's `.keys` registry once.
            if keys_counted.insert(delegate.clone()) {
                total = total.saturating_add(self.keys_registry_size(&delegate, scope));
            }
            let encoded = bs58::encode(&secret_hash)
                .with_alphabet(bs58::Alphabet::BITCOIN)
                .into_string();
            let path = self.scope_dir(&delegate, scope).join(&encoded);
            match fs::metadata(&path) {
                Ok(md) => {
                    total = total.saturating_add(md.len());
                    std::ops::ControlFlow::Continue(())
                }
                // A blob that vanished between the readdir and the metadata
                // stat (concurrent remove) simply doesn't count — it's no
                // longer on disk. Any OTHER stat error is unexpected: record it
                // and stop so the seed fails loud rather than under-counting.
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    std::ops::ControlFlow::Continue(())
                }
                Err(e) => {
                    walk_err = Some(SecretStoreError::IO(e));
                    std::ops::ControlFlow::Break(())
                }
            }
        })?;
        if let Some(e) = walk_err {
            return Err(e);
        }
        // SECOND pass: orphan `.keys` files (a `.keys` under the user's scope
        // for a delegate the blob-walk didn't visit because no active blob
        // remains there). Only meaningful for the per-user scope; Local has no
        // per-user `users/<id>/` tree to scan.
        if let SecretScope::User { .. } = scope {
            total = total.saturating_add(self.orphan_user_keys_size(scope, &keys_counted)?);
        }
        Ok(total)
    }

    /// Sum the sizes of `.keys` registry files under THIS user's scope for
    /// delegates NOT already counted by the blob-walk (`already_counted`) —
    /// i.e. `users/<user_id>/.keys` files whose delegate has no remaining active
    /// blob for this user. Iterates the delegate dirs directly (the blob-walk
    /// can't reach a zero-blob scope). FAIL-LOUD on an unexpected I/O error, the
    /// same as the blob-walk, so an orphan that can't be stat'd never silently
    /// under-counts.
    fn orphan_user_keys_size(
        &self,
        scope: &SecretScope<'_>,
        already_counted: &HashSet<DelegateKey>,
    ) -> Result<u64, SecretStoreError> {
        let SecretScope::User { id, .. } = scope else {
            return Ok(0);
        };
        let mut total: u64 = 0;
        let delegate_dirs = match fs::read_dir(&self.base_path) {
            Ok(rd) => rd,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
            Err(e) => return Err(SecretStoreError::IO(e)),
        };
        for entry in delegate_dirs {
            let entry = entry.map_err(SecretStoreError::IO)?;
            let path = entry.path();
            if !path.is_dir() {
                continue;
            }
            let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            let Some(key_bytes) = decode_bs58_32(&name) else {
                continue; // not a delegate dir
            };
            // A code_hash placeholder is fine: scope_dir / key_registry_path are
            // key-only (via `delegate.encode()`), and we only compare key bytes
            // against `already_counted` (whose entries also carry whatever
            // code_hash the blob-walk reconstructed — so we compare on the
            // 32-byte key, which is what the dir name encodes).
            let delegate = DelegateKey::new(key_bytes, CodeHash::from(&[0u8; 32]));
            // Skip delegates the blob-walk already counted `.keys` for. Compare
            // on the encoded key (not full DelegateKey Eq, which also covers
            // code_hash) so the placeholder here matches the walk's value.
            if already_counted
                .iter()
                .any(|d| d.encode() == delegate.encode())
            {
                continue;
            }
            let keys_path = path.join("users").join(id.encode()).join(KEY_REGISTRY_FILE);
            match fs::metadata(&keys_path) {
                Ok(md) => total = total.saturating_add(md.len()),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(SecretStoreError::IO(e)),
            }
        }
        Ok(total)
    }

    /// On-disk size of the `.keys` enumeration registry for `(delegate, scope)`,
    /// or `0` if absent. Part of a per-user's quota footprint (#4561): the
    /// registry grows as the user stores more distinct keys, so it must be
    /// charged alongside the value blobs.
    fn keys_registry_size(&self, delegate: &DelegateKey, scope: &SecretScope<'_>) -> u64 {
        match fs::metadata(self.key_registry_path(delegate, scope)) {
            Ok(md) => md.len(),
            Err(_) => 0,
        }
    }

    /// Project the `.keys` registry's on-disk size for `(delegate, scope)` AFTER
    /// registering `key`, WITHOUT re-encrypting — pure arithmetic over the exact
    /// wire format (`encode_secret_key_list`: a 4-byte LE length prefix + the
    /// key bytes per entry; AEAD ciphertext length == plaintext length; a blob
    /// is `HEADER_LEN + ciphertext + TAG_LEN`). Used by the quota admission
    /// check so a write that would push the footprint over the limit via `.keys`
    /// growth (many/large distinct keys, tiny values) is rejected BEFORE it
    /// lands, making the footprint provably bounded.
    ///
    /// Mirrors `register_key`'s decisions exactly: a key already present (or at
    /// the per-scope cap) does not grow `.keys`. The post-commit counter update
    /// re-stats the real file, so any divergence self-corrects.
    fn projected_keys_size_after_add(
        &self,
        delegate: &DelegateKey,
        scope: &SecretScope<'_>,
        key: &SecretsId,
    ) -> u64 {
        let current = self.keys_registry_size(delegate, scope);
        // Read the registry to decide whether this key is new. On an unreadable
        // registry, `register_key` bails without growing the file, so projecting
        // "no growth" matches what will actually happen.
        let existing = match self.read_key_registry(delegate, scope) {
            Ok(keys) => keys,
            Err(_) => return current,
        };
        if existing.iter().any(|k| k.as_slice() == key.key()) {
            return current; // already registered → no growth
        }
        if existing.len() >= self.max_registered_keys_per_scope
            || key.key().len() > MAX_SECRET_KEY_BYTES
        {
            return current; // at cap or key too long → register_key won't add it
        }
        let entry_len = 4u64.saturating_add(key.key().len() as u64);
        if current == 0 {
            // Registry transitions absent → present: pays the one-time
            // HEADER_LEN + TAG_LEN plus this first entry's plaintext.
            (HEADER_LEN as u64)
                .saturating_add(entry_len)
                .saturating_add(TAG_LEN as u64)
        } else {
            // Existing registry grows by exactly the new entry's plaintext
            // (stream-cipher ciphertext is 1:1 with plaintext; the header+tag
            // are already in `current`).
            current.saturating_add(entry_len)
        }
    }

    /// On-disk size (in bytes) of a stored secret blob under `scope`, or
    /// `Ok(0)` if it is absent. Used by [`Self::remove_secret`] to learn how
    /// many bytes a removal frees BEFORE deleting the file, so the quota
    /// counter is decremented by exactly what the seed/increment counted.
    fn on_disk_blob_size(
        &self,
        delegate: &DelegateKey,
        key: &SecretsId,
        scope: &SecretScope<'_>,
    ) -> u64 {
        let path = self.scope_dir(delegate, scope).join(key.encode());
        match fs::metadata(&path) {
            Ok(md) => md.len(),
            Err(_) => 0,
        }
    }

    /// Read + decrypt the active secret blob named `bs58(secret_hash)` under
    /// `scope`. The by-hash analogue of [`Self::get_secret`]; it exists because
    /// the export enumeration only ever recovers the hash, never a `SecretsId`.
    /// Decrypt logic (cipher selection + legacy-fallback chain) is identical to
    /// `get_secret`.
    pub(in crate::wasm_runtime) fn read_secret_by_hash(
        &self,
        delegate: &DelegateKey,
        secret_hash: &SecretKey,
        scope: &SecretScope<'_>,
    ) -> Result<Zeroizing<Vec<u8>>, SecretStoreError> {
        let encoded = bs58::encode(secret_hash)
            .with_alphabet(bs58::Alphabet::BITCOIN)
            .into_string();
        let secret_path = self.scope_dir(delegate, scope).join(&encoded);
        let blob = fs::read(&secret_path).map_err(|e| {
            // We only have the secret hash here, not a `SecretsId` (the
            // pre-image is never persisted), so we can't build a
            // `MissingSecret(SecretsId)`. Surface an IO error carrying the
            // encoded path and the real error kind instead (a NotFound stays
            // NotFound, an EIO is no longer relabelled as one); export treats
            // any read error as fatal.
            SecretStoreError::IO(std::io::Error::new(
                e.kind(),
                format!("secret blob read failed at {}: {e}", secret_path.display()),
            ))
        })?;
        match scope {
            SecretScope::Local => {
                let encryption = self.cipher_for_read(delegate);
                let legacy_chain = [&self.default_encryption];
                decrypt_secret_blob(
                    &encryption,
                    &legacy_chain,
                    self.legacy_migration_encryption.as_ref(),
                    &blob,
                    &encoded,
                )
            }
            SecretScope::User { dek_secret, .. } => {
                let encryption = self.derive_user_dek(delegate, dek_secret);
                decrypt_secret_blob(&encryption, &[], None, &blob, &encoded)
            }
        }
    }

    /// `true` if `scope` holds MORE than `max_count` secrets on disk, decided
    /// WITHOUT enumerating beyond `max_count + 1` entries.
    ///
    /// Used by [`super::secret_export::export_bundle`] to enforce the export
    /// count cap BEFORE any secret is read/decrypted AND before materializing
    /// the (attacker-controlled) entry list: the streaming count stops the
    /// instant it has seen `max_count + 1` matching entries, so an over-limit
    /// scope is rejected without a full traversal/allocation. Counts from disk
    /// (the shared source of truth) for the same cross-executor-consistency
    /// reason as [`Self::walk_scope_secrets_on_disk`], using the same walk/filter,
    /// so the cap is checked against the SAME set the gather will materialize.
    /// Returns `Err` on an unexpected I/O error (fail-loud, same as the gather).
    pub fn scope_count_exceeds(
        &self,
        scope: &SecretScope<'_>,
        max_count: usize,
    ) -> Result<bool, SecretStoreError> {
        // Stop after seeing max_count + 1 — enough to know we're over the cap.
        let stop_at = max_count.saturating_add(1);
        Ok(self.count_scope_secrets_on_disk(scope, stop_at)? > max_count)
    }

    /// Number of secrets currently held under `scope` on disk (full count, no
    /// decrypt). Used by tests / callers that need the exact count; the export
    /// count cap uses the streaming [`Self::scope_count_exceeds`] instead so an
    /// over-limit scope is never fully traversed.
    pub fn scope_entry_count(&self, scope: &SecretScope<'_>) -> Result<usize, SecretStoreError> {
        self.count_scope_secrets_on_disk(scope, usize::MAX)
    }

    /// Gather every secret under `scope`, decrypted, as portable export
    /// entries. The returned plaintexts live in `Zeroizing` buffers so they
    /// are wiped when the caller drops them.
    ///
    /// A per-entry read/decrypt failure is fatal (returned as `Err`): a
    /// silently-skipped secret would produce a bundle the user believes is
    /// complete but isn't, which is worse for a backup than a hard failure.
    /// In practice every enumerated entry is decryptable by construction (the
    /// node wrote it), so this only fires on genuine on-disk corruption.
    pub fn export_scope_entries(
        &self,
        scope: SecretScope<'_>,
    ) -> Result<Vec<ExportSecretEntry>, SecretStoreError> {
        // Unbounded gather (CLI backup / tests). The hosted-export path uses
        // `export_scope_entries_bounded` so an authenticated token-holder cannot
        // make the node buffer an unbounded amount of decrypted plaintext.
        match self.export_scope_entries_bounded(scope, usize::MAX, usize::MAX) {
            Ok(entries) => Ok(entries),
            Err(ExportScopeError::Store(e)) => Err(e),
            // usize::MAX caps are never exceeded.
            Err(ExportScopeError::TooLarge { .. } | ExportScopeError::CountTooLarge { .. }) => {
                unreachable!("count/byte caps are usize::MAX")
            }
        }
    }

    /// Like [`Self::export_scope_entries`] but ABORTS the instant the running
    /// secret COUNT would exceed `max_count` OR the running plaintext total
    /// would exceed `max_total_bytes`.
    ///
    /// BOTH caps are enforced INCREMENTALLY, per entry, as the scope is walked
    /// and each plaintext decrypted:
    /// - Count: checked BEFORE reading each entry, so an over-cap scope aborts
    ///   without reading/decrypting past `max_count + 1` entries. This is the
    ///   AUTHORITATIVE count enforcement: the cheap `scope_count_exceeds`
    ///   pre-check rejects the common case before any decrypt, but the export
    ///   runs off-loop while the contract loop keeps serving `store_secret`, so
    ///   a concurrent writer could push a just-under-cap scope over the cap
    ///   between the pre-check and here — enforcing it again during the gather
    ///   closes that TOCTOU window.
    /// - Bytes: checked after each decrypt, so an over-limit export bails after
    ///   reading only enough to cross the threshold and drops the partial
    ///   buffer, rather than buffering the user's entire scope first.
    ///
    /// On overflow returns [`ExportScopeError::CountTooLarge`] /
    /// [`ExportScopeError::TooLarge`] carrying the running value at the bail
    /// point (`>` the limit) and the limit. Used by the hosted-mode export DoS
    /// bound (#4381 P5). Pass `usize::MAX` to disable either cap.
    pub fn export_scope_entries_bounded(
        &self,
        scope: SecretScope<'_>,
        max_count: usize,
        max_total_bytes: usize,
    ) -> Result<Vec<ExportSecretEntry>, ExportScopeError> {
        // STREAM the shared on-disk walk (the same walk_scope_secrets_on_disk
        // the count pre-check uses) and read+decrypt each secret in one pass —
        // so we never materialize the full (attacker-controlled) ref list, and
        // both caps are enforced inline. Enumerating from DISK (not this store's
        // per-instance in-memory index) is the cross-executor correctness fix;
        // a disk I/O failure aborts the export (fail-loud). See
        // `walk_scope_secrets_on_disk`.
        use std::ops::ControlFlow;
        let mut entries: Vec<ExportSecretEntry> = Vec::new();
        let mut total_bytes: usize = 0;
        let mut count: usize = 0;
        // Per-delegate cache of reserved-namespace marker hashes, so the export
        // filter (#4117 L2) costs at most one DB read per delegate.
        let mut reserved_cache: HashMap<DelegateKey, HashSet<SecretKey>> = HashMap::new();
        // The visit closure can't return a Result, so it stashes a terminal
        // outcome here and Breaks; we surface it after the walk.
        let mut bail: Option<ExportScopeError> = None;
        self.walk_scope_secrets_on_disk(&scope, |delegate, secret_hash| {
            // Count cap: check BEFORE reading/decrypting this entry so an
            // over-cap scope never decrypts more than max_count + 1 entries.
            // This is the AUTHORITATIVE count enforcement (closes the TOCTOU
            // window vs. the cheap pre-check, since a concurrent store_secret
            // can push the scope over the cap after that pre-check passed).
            count += 1;
            if count > max_count {
                bail = Some(ExportScopeError::CountTooLarge {
                    actual: count,
                    limit: max_count,
                });
                return ControlFlow::Break(());
            }
            // Defense-in-depth (#4117 L2): never export the reserved
            // `\0freenet-migrate/` coordination namespace — markers are node
            // infrastructure, not user secrets. Skipped AFTER the count check so
            // the DoS count bound stays consistent with the cheap pre-check.
            // FAIL CLOSED (#4117 P1c): a reserved-hash lookup failure aborts the
            // export rather than risk leaking a marker (no `unwrap_or_default`).
            if !reserved_cache.contains_key(&delegate) {
                match self.db.get_reserved_marker_hashes(&delegate) {
                    Ok(h) => {
                        reserved_cache.insert(delegate.clone(), h.into_iter().collect());
                    }
                    Err(e) => {
                        bail = Some(ExportScopeError::Store(SecretStoreError::IO(
                            std::io::Error::other(format!("reserved-marker lookup failed: {e}")),
                        )));
                        return ControlFlow::Break(());
                    }
                }
            }
            if reserved_cache
                .get(&delegate)
                .is_some_and(|r| r.contains(&secret_hash))
            {
                return ControlFlow::Continue(());
            }
            let plaintext = match self.read_secret_by_hash(&delegate, &secret_hash, &scope) {
                Ok(p) => p,
                Err(e) => {
                    bail = Some(ExportScopeError::Store(e));
                    return ControlFlow::Break(());
                }
            };
            // Byte cap: check BEFORE pushing, so we never retain a buffer that
            // crosses the cap. `plaintext` is dropped here on the bail path.
            total_bytes = total_bytes.saturating_add(plaintext.len());
            if total_bytes > max_total_bytes {
                bail = Some(ExportScopeError::TooLarge {
                    actual: total_bytes,
                    limit: max_total_bytes,
                });
                return ControlFlow::Break(());
            }
            entries.push(ExportSecretEntry {
                delegate_key: delegate,
                secret_hash,
                plaintext,
            });
            ControlFlow::Continue(())
        })?; // a disk I/O error during the walk itself is fail-loud.
        if let Some(err) = bail {
            return Err(err);
        }
        Ok(entries)
    }

    /// Place a single decrypted secret (identified by its 32-byte hash) under
    /// `scope`, re-encrypting it under this node's scope DEK. The import-side
    /// analogue of `store_secret`, keyed on the hash because the bundle does
    /// not carry a `SecretsId` pre-image.
    ///
    /// When a secret already exists at the target path: if `overwrite` is
    /// false, the on-disk value is left as-is and `Ok(false)` is returned (the
    /// caller reports it as skipped) — but the index is still reconciled
    /// (idempotent ensure) so a prior partial import that wrote the file but
    /// failed before indexing converges on retry. If `overwrite` is true, the
    /// value is rewritten (the prior value is snapshotted first, on the same
    /// tmp+fsync+rename discipline as `store_secret`) and re-indexed. Returns
    /// `Ok(true)` only when a new value was written.
    ///
    /// Note the snapshot here is UNCONDITIONAL, unlike `store_secret`, which
    /// skips it when the plaintext is unchanged. An import is an infrequent,
    /// operator-driven migration/restore rather than the delegate write path
    /// that made redundant snapshots expensive, and it is the point at which
    /// foreign data lands on top of local data — so it always preserves what
    /// it replaces.
    pub fn import_secret_by_hash(
        &mut self,
        delegate: &DelegateKey,
        secret_hash: &SecretKey,
        scope: SecretScope<'_>,
        plaintext: Zeroizing<Vec<u8>>,
        overwrite: bool,
    ) -> RuntimeResult<bool> {
        self.refuse_if_kek_mismatched(delegate, &scope)?;
        // Imports are not quota-checked (refusing one mid-restore would lose
        // data the user legitimately held) and do not maintain the counter;
        // drop it on every exit so the next write re-seeds from disk.
        let _local_quota = matches!(scope, SecretScope::Local).then(|| LocalQuotaGuard {
            base_path: self.base_path.clone(),
            delegate: delegate.clone(),
            old_blob: 0,
            old_keys: 0,
            old_snaps: 0,
            armed: true,
        });
        let encoded = bs58::encode(secret_hash)
            .with_alphabet(bs58::Alphabet::BITCOIN)
            .into_string();
        let scope_path = self.scope_dir(delegate, &scope);
        let secret_file_path = scope_path.join(&encoded);
        if secret_file_path.exists() && !overwrite {
            // Skip the rewrite — but still RECONCILE the index. A prior import
            // can crash (or hit a transient ReDb error) AFTER the file landed
            // but BEFORE `add_to_index` committed, leaving the secret on disk
            // yet absent from the index. Without this repair, a retry takes
            // this early branch, reports "skipped", and never indexes the
            // secret — so it stays invisible to index-based enumeration/export
            // forever (silent data loss on the next migration). `add_to_index`
            // is idempotent (no-ops when the hash is already present), so this
            // is safe in the common case where the index is already correct and
            // converges the file-without-index case on retry. Report `false`
            // (not rewritten) regardless.
            self.add_to_index(delegate, &scope, *secret_hash)?;
            return Ok(false);
        }

        // NOTE (#4561): `import_secret_by_hash` is the P3 migration/restore path
        // (an operator importing a user's OWN previously-exported secrets), NOT
        // the delegate-driven `store_secret` hot path. It is deliberately NOT
        // quota-checked: rejecting a blob mid-restore would corrupt the
        // migration, and an import re-materializes data the user already
        // legitimately held. The quota tracker is left untouched here; it
        // self-corrects because it seeds lazily from disk (which now includes
        // the imported blobs) on the next process's first `store_secret` touch
        // for this user. Imports are infrequent and bounded by the export count
        // cap, so the within-process window where the tracker under-counts an
        // imported amount is acceptable.

        // Select / derive the scope DEK exactly as `store_secret` does so the
        // imported blob is readable by `get_secret` afterwards.
        let encryption = match &scope {
            SecretScope::Local => self.cipher_for(delegate).clone(),
            SecretScope::User { dek_secret, .. } => self.derive_user_dek(delegate, dek_secret),
        };

        let nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);
        let aead = encryption
            .cipher
            .encrypt(&nonce, plaintext.as_slice())
            .map_err(SecretStoreError::Encryption)?;
        let mut ciphertext = Vec::with_capacity(HEADER_LEN + aead.len());
        ciphertext.push(VERSION_V1);
        ciphertext.extend_from_slice(nonce.as_slice());
        ciphertext.extend_from_slice(&aead);

        fs::create_dir_all(&scope_path)?;
        if let Err(e) = ensure_owner_only_tree(&self.base_path, &scope_path) {
            tracing::warn!(path = %scope_path.display(), error = %e, "chmod scope dir tree failed");
        }

        // Snapshot the prior value before an overwrite for Local scope only,
        // mirroring `store_secret` (hosted per-user scope does not keep
        // snapshots so user writes stay within the per-user quota).
        let take_snapshots = self.snapshots_enabled && matches!(scope, SecretScope::Local);
        if take_snapshots
            && secret_file_path.exists()
            && let Err(e) = snapshot_active_value(&scope_path, &encoded, &secret_file_path)
        {
            tracing::warn!(
                "failed to snapshot prior secret value during import for delegate {}: {e}",
                delegate.encode()
            );
        }

        let tmp_path = secret_file_path.with_extension("tmp");
        {
            let mut file = create_owner_only(&tmp_path)?;
            file.write_all(&ciphertext)?;
            file.sync_all()?;
        }
        if let Err(err) = fs::rename(&tmp_path, &secret_file_path) {
            if let Err(rm_err) = fs::remove_file(&tmp_path) {
                tracing::debug!(
                    "failed to clean up tmp file {tmp_path:?} after rename failure: {rm_err}"
                );
            }
            return Err(err.into());
        }

        self.add_to_index(delegate, &scope, *secret_hash)?;

        if take_snapshots {
            let snap_dir = snapshot_dir_for_encoded(&scope_path, &encoded);
            if snap_dir.exists() {
                thin_snapshots(&snap_dir, &self.retention, SystemTime::now());
            }
        }
        Ok(true)
    }

    /// One-shot, idempotent, **Local-scope-only** copy-forward of delegate
    /// secrets from one or more `predecessors` to a `successor` delegate key
    /// (#4117).
    ///
    /// A delegate's on-disk key is `BLAKE3(code_hash || params)`, so ANY change
    /// to the delegate's compiled WASM mints a new key, a new secrets namespace,
    /// and an "empty new install" for every existing user. This copies each
    /// predecessor's secret VALUES forward into the successor's namespace,
    /// re-encrypting them from the predecessor's Local DEK to the successor's,
    /// so a delegate rebuild no longer wipes user state.
    ///
    /// **Local scope only, by construction.** The Local DEK is
    /// `HKDF(salt = delegate_key, ikm = node_KEK)`, both available at rest, so
    /// the node can decrypt a predecessor's Local secret and re-encrypt it for
    /// the successor without any client input. The per-user (hosted) DEK is
    /// `HKDF(salt = delegate_key, ikm = client_dek_secret)`, and `dek_secret`
    /// is supplied per request and is NOT available at rest — so User-scope
    /// secrets simply cannot be re-encrypted here. They are never touched; the
    /// count of User-scope blobs a predecessor holds is recorded in the report
    /// (`user_scope_skipped`) as observability for that carve-out.
    ///
    /// **No-delete invariant + order semantics.** Predecessor data is only ever
    /// read, never deleted or mutated. `overwrite = false` on the successor side
    /// means an existing successor value (one it wrote itself, or one an
    /// EARLIER predecessor in the list already supplied) is preserved — FIRST
    /// WRITER WINS. Predecessors are processed strictly in the supplied order, so
    /// **callers MUST pass `predecessors` newest-first**: the node-side copy is
    /// therefore *union-with-newest-precedence* (the newest generation that holds
    /// a given key supplies its value; older generations only fill keys the newer
    /// ones lacked). NOTE (v1 wire limit): the wire carries only a
    /// `Vec<DelegateKey>` with no generation/policy metadata, so delete-by-absence
    /// (a newer generation having *dropped* a key the older one had) is NOT
    /// preserved node-side — a value present in ANY listed predecessor is copied
    /// unless a newer one already supplied that key. The app-side fallback layers
    /// its own newest-snapshot-wins / stop-at-first-data-bearing policy on top;
    /// that is app-side only, not promised here.
    ///
    /// **Enumeration carry-over.** For each copied secret, the predecessor's
    /// enumeration-registry raw key is registered under the successor so
    /// `list_secret_keys` (e.g. River's `room:<vk>` room discovery) still works
    /// after a rebuild. Bound: a secret with no predecessor registry entry
    /// (pre-#4355 or cap-evicted) migrates its VALUE but stays unenumerable until
    /// re-stored. See [`Self::copy_enumeration_registry_forward`].
    ///
    /// **One-shot / anti-resurrection, sealed only on a CLEAN copy.** Each
    /// `(predecessor, successor)` pair is gated by TWO markers: a node-local redb
    /// row (`MIGRATION_MARKER_TABLE`, rich audit) and a crate-format marker
    /// SECRET under the successor ([`MIGRATE_MARKER_KEY_PREFIX`]) that the
    /// app-side `freenet-migrate` fallback also reads/writes — so a node
    /// registration and an app-side migration never double-copy the same pair.
    /// A marker — NOT deletion — is what prevents resurrection: once a pair has
    /// migrated, it never migrates again, so a secret the user DELETES from the
    /// successor cannot reappear when the delegate re-registers (which apps do on
    /// every startup). Both markers are written ONLY when the copy is FULLY clean
    /// (enumeration succeeded AND every read/import succeeded). A partial copy is
    /// deliberately left UNSEALED so a later registration (or the app-side
    /// fallback) can complete it — safe because `overwrite = false` never
    /// re-copies an already-present secret, and a sealed-but-incomplete pair
    /// could never be completed.
    ///
    /// **H1 SAME-ORIGIN GATE (`origin_contract`) — first-writer-wins, no
    /// grandfather, None never privileged.** `origin_contract` is the 32-byte id
    /// of the web-app contract driving the registration (or `None` for a
    /// token-less / loopback registration). A predecessor's Local secrets are
    /// copied ONLY IF `origin_contract` is a specific contract that EQUALS the
    /// predecessor's FIRST-registration origin (recorded immutably on its first
    /// registration; see [`Self::record_delegate_registration_origin`]). This is
    /// a real authorization control, not an audit fact: a predecessor key is
    /// public-derivable and a malicious web-app IS the client, so client consent
    /// cannot gate it. The gate REFUSES (no copy, no seal, `origin_refused`; not a
    /// registration failure) when: the registering origin differs from the
    /// record; the registering origin is `None` (never privileged in v1); or the
    /// predecessor has NO record (`no_provenance` — such legacy data migrates via
    /// the app-side path, whose predecessor-delegate OriginPolicy is the sound
    /// legacy authorizer). A lookup failure fails CLOSED. Because the record is
    /// first-writer-wins, an attacker re-registering a victim's public WASM later
    /// records nothing and can never satisfy the gate.
    ///
    /// **Never fails registration.** All errors (an unreadable blob, a failed
    /// marker write, an origin-lookup failure) are recorded in the returned
    /// [`MigrationReport`] and logged; this function returns a report, never an
    /// `Err`, so the caller registers the successor regardless. An ABSENT
    /// predecessor (one this node never held — no on-disk directory) is a clean
    /// no-op that writes NO marker and NO redb row, so it is cheaply re-checked on
    /// the next registration (and picked up if its secrets arrive later); this
    /// also denies a client the ability to drive marker writes with bogus keys.
    ///
    /// Designed to run synchronously on the delegate executor, mirroring the
    /// write discipline of `store_secret` / the live bundle import. The work is
    /// bounded by the predecessors' own on-disk secret count.
    ///
    /// QUOTA: the copied value blobs and the copied enumeration registry are
    /// written without an admission check against the successor's Local quota,
    /// so a migration is never left partial for lack of room; the successor's
    /// counter is dropped afterwards and re-seeded from disk. Only the
    /// completion marker goes through `store_secret`, and that write is exempt
    /// from refusal (it is tiny and bounded by the number of predecessors), so
    /// an over-quota successor is still sealed. A guest write of a marker-shaped
    /// key is quota-checked like any other.
    ///
    /// HAS NO CALLER as of GHSA-824h-7x5x-wfmf: the H1 gate above is sound only
    /// if `origin_contract` is trustworthy, and it isn't — any HTTP client can
    /// forge an `origin_contract` value for an arbitrary public contract key
    /// (see GHSA-824h-7x5x-wfmf). Its one caller was the
    /// `DelegateRequest::RegisterDelegateWithPredecessors` handler: #5199
    /// stopped it invoking this method, and freenet-stdlib 0.9.0 removed that
    /// request variant from the wire entirely (freenet/freenet-stdlib#91), so
    /// nothing can reach it. The method is kept, with its test suite, for
    /// potential reactivation once `origin_contract` attestation is hardened.
    /// Re-wiring it means building a NEW, properly-attested request path — do
    /// not restore the removed variant — and must not happen before that fix.
    pub fn migrate_secrets(
        &mut self,
        predecessors: &[DelegateKey],
        successor: &DelegateKey,
        origin_contract: Option<[u8; 32]>,
    ) -> MigrationReport {
        let mut report = MigrationReport {
            successor: successor.clone(),
            per_predecessor: Vec::with_capacity(predecessors.len()),
        };
        // Copy-forward writes the successor's Local tree directly; drop its
        // quota counter afterwards so the next write re-seeds from disk.
        let _local_quota = LocalQuotaGuard {
            base_path: self.base_path.clone(),
            delegate: successor.clone(),
            old_blob: 0,
            old_keys: 0,
            old_snaps: 0,
            armed: true,
        };

        for predecessor in predecessors {
            let mut pm = PredecessorMigration::new(predecessor.clone());

            // A delegate that lists itself (or a repeated predecessor) as its
            // own predecessor has nothing to copy: source and destination share
            // the same on-disk namespace and DEK. Skip without writing a marker
            // — there is nothing to gate. `encode()` is key-only, so this also
            // collapses two DelegateKeys that differ only in `code_hash`.
            if predecessor.encode() == successor.encode() {
                report.per_predecessor.push(pm);
                continue;
            }

            // 1. Idempotence gate — skip if this (predecessor, successor) pair
            //    already migrated, by EITHER path. Two checks because the redb
            //    row is node-local (invisible to the app-side freenet-migrate
            //    fallback) while the crate-format marker secret under the
            //    successor is the SHARED cross-path gate both sides read/write:
            //    (a) node-local redb audit row — fast, carries origin + counts;
            //        a read anomaly fails CLOSED (treat as migrated) so a corrupt
            //        marker can never reopen the resurrection window.
            //    (b) crate-format marker secret — written by a prior node OR
            //        app-side migration. Since a marker is written ONLY on a
            //        fully-clean copy (step 6), its presence always means
            //        "completed", never "partial".
            match self.db.get_migration_marker(predecessor, successor) {
                Ok(Some(bytes)) => {
                    if let Some(prior) = MigrationMarker::decode(&bytes) {
                        tracing::debug!(
                            predecessor = %predecessor.encode(),
                            successor = %successor.encode(),
                            prior_copied = prior.copied,
                            prior_skipped_existing = prior.skipped_existing,
                            prior_user_scope_skipped = prior.user_scope_skipped,
                            prior_errors = prior.error_count,
                            "delegate secret copy-forward: already migrated (redb marker); skipping"
                        );
                    }
                    pm.already_migrated = true;
                    report.per_predecessor.push(pm);
                    continue;
                }
                Ok(None) => {}
                Err(e) => {
                    tracing::error!(
                        predecessor = %predecessor.encode(),
                        successor = %successor.encode(),
                        error = %e,
                        "delegate secret copy-forward: redb marker read failed; skipping copy (fail-closed)"
                    );
                    pm.already_migrated = true;
                    pm.errors.push(format!("marker read failed: {e}"));
                    report.per_predecessor.push(pm);
                    continue;
                }
            }
            let marker_id = pred_done_marker_secret_id(predecessor);
            match self.get_secret(successor, &marker_id, SecretScope::Local) {
                Ok(_) => {
                    tracing::debug!(
                        predecessor = %predecessor.encode(),
                        successor = %successor.encode(),
                        "delegate secret copy-forward: already migrated (crate-format marker); skipping"
                    );
                    pm.already_migrated = true;
                    report.per_predecessor.push(pm);
                    continue;
                }
                // Only a marker that is genuinely absent means "not migrated".
                // A read that failed for another reason says nothing about it
                // (#5857), so fail closed like the redb marker read above.
                Err(SecretStoreError::MissingSecret(_)) => {}
                Err(e) => {
                    tracing::error!(
                        predecessor = %predecessor.encode(),
                        successor = %successor.encode(),
                        error = %e,
                        "delegate secret copy-forward: crate-format marker read failed; skipping copy (fail-closed)"
                    );
                    pm.already_migrated = true;
                    pm.errors.push(format!("marker read failed: {e}"));
                    report.per_predecessor.push(pm);
                    continue;
                }
            }

            // 1b. ABSENT predecessor (M1): if this node never held the predecessor
            //     (no on-disk directory), there is nothing to migrate — write NO
            //     marker files and NO redb row. Sealing an absent predecessor is
            //     what let a malicious client drive ~10^6 marker/index writes with
            //     bogus keys; the re-check on re-registration is cheap, and a
            //     predecessor whose secrets arrive later is picked up then.
            if !self.base_path.join(predecessor.encode()).is_dir() {
                tracing::debug!(
                    predecessor = %predecessor.encode(),
                    successor = %successor.encode(),
                    "delegate secret copy-forward: predecessor not held on this node; nothing to migrate"
                );
                report.per_predecessor.push(pm);
                continue;
            }

            // 1c. H1 SAME-ORIGIN GATE (first-writer-wins, no grandfather, None
            //     never privileged). A malicious web-app IS the client and a
            //     predecessor delegate key is public-derivable, so client consent
            //     is no control. Copy P ONLY IF the registering request's web-app
            //     origin equals P's FIRST-registration origin (recorded
            //     immutably on P's first registration — an attacker re-registering
            //     P's WASM later records nothing and can never match).
            //     - No record → NoProvenance → REFUSE (pre-release data migrates
            //       via the app-side path, whose predecessor-delegate OriginPolicy
            //       is the sound legacy authorizer). A failed first-record write
            //       leaves no record, so this also fails closed and self-heals on
            //       the next (normally legitimate) registration.
            //     - Registering origin is None (token-less) → REFUSE: nothing about
            //       a token-less connection is verifiable as locally trusted, and
            //       None is NEVER privileged in v1 (an authenticated admin
            //       mechanism is a later addition).
            //     - Lookup Err → REFUSE (fail-closed).
            //     A refusal is not a registration failure.
            match self.db.get_delegate_origins(predecessor) {
                Ok(None) => {
                    pm.origin_refused = true;
                    pm.no_provenance = true;
                    tracing::warn!(
                        predecessor = %predecessor.encode(),
                        successor = %successor.encode(),
                        "delegate secret copy-forward: predecessor has no recorded origin (NoProvenance); refusing (legacy data migrates via the app-side path)"
                    );
                    report.per_predecessor.push(pm);
                    continue;
                }
                Ok(Some((_has_admin_none, origins))) => {
                    // Allowed ONLY when the registering origin is a specific
                    // contract that equals the predecessor's recorded origin. A
                    // None registering origin, or a None-class predecessor record
                    // (empty `origins`), never matches.
                    let allowed = match origin_contract {
                        Some(current) => origins.iter().any(|o| o == &current),
                        None => false,
                    };
                    if !allowed {
                        pm.origin_refused = true;
                        tracing::warn!(
                            predecessor = %predecessor.encode(),
                            successor = %successor.encode(),
                            "delegate secret copy-forward: origin refused (registering origin is not the predecessor's first-registration origin, or is the never-privileged None class)"
                        );
                        report.per_predecessor.push(pm);
                        continue;
                    }
                }
                Err(e) => {
                    // Fail CLOSED: a same-origin check we cannot evaluate must not
                    // default to allowing cross-origin access.
                    pm.origin_refused = true;
                    tracing::error!(
                        predecessor = %predecessor.encode(),
                        successor = %successor.encode(),
                        error = %e,
                        "delegate secret copy-forward: origin lookup failed; refusing copy (fail-closed)"
                    );
                    pm.errors.push(format!("origin lookup failed: {e}"));
                    report.per_predecessor.push(pm);
                    continue;
                }
            }

            // 2. Enumerate the predecessor's Local-scope secrets from disk. An
            //    absent predecessor directory yields nothing (clean no-op for an
            //    unknown predecessor). Any other read error means we could not
            //    even list the predecessor: nothing is copied and NO marker is
            //    sealed (step 6), so a later re-registration retries.
            let mut hashes: Vec<SecretKey> = Vec::new();
            let enumeration_ok =
                match self.walk_predecessor_local_secrets(predecessor, |h| hashes.push(h)) {
                    Ok(()) => true,
                    Err(e) => {
                        tracing::warn!(
                            predecessor = %predecessor.encode(),
                            error = %e,
                            "delegate secret copy-forward: failed to enumerate predecessor secrets"
                        );
                        pm.errors
                            .push(format!("enumerate predecessor secrets failed: {e}"));
                        false
                    }
                };

            // 3. Read each secret under the predecessor's Local DEK, re-encrypt
            //    under the successor's Local DEK (`overwrite = false` → first
            //    writer wins ACROSS predecessors, so callers MUST pass
            //    predecessors newest-first; see the method rustdoc). A per-secret
            //    failure is recorded and un-seals this predecessor (step 6). We
            //    also collect the hashes now present under the successor (freshly
            //    copied OR already there) to drive the enumeration-registry copy.
            let mut copy_error = false;
            let mut present_hashes: HashSet<SecretKey> = HashSet::new();
            // Coordination-marker secrets (the whole reserved `\0freenet-migrate/`
            // namespace) are NEVER copied forward — they are per-generation
            // metadata, not user data, and chain-copying them would accrete stale
            // markers under later successors and diverge from the app-side path.
            // The exclusion set FAILS CLOSED (#4117 P1c): if we cannot read which
            // hashes are markers, abort this predecessor's copy and do NOT seal,
            // rather than risk chain-copying a marker as user data.
            let marker_hashes = match self.predecessor_reserved_marker_hashes(predecessor) {
                Ok(h) => h,
                Err(e) => {
                    tracing::error!(
                        predecessor = %predecessor.encode(),
                        successor = %successor.encode(),
                        error = %e,
                        "delegate secret copy-forward: reserved-marker lookup failed; aborting copy (fail-closed, unsealed)"
                    );
                    pm.errors
                        .push(format!("reserved-marker lookup failed: {e}"));
                    report.per_predecessor.push(pm);
                    continue;
                }
            };
            for hash in &hashes {
                if marker_hashes.contains(hash) {
                    continue;
                }
                let encoded = bs58::encode(hash)
                    .with_alphabet(bs58::Alphabet::BITCOIN)
                    .into_string();
                match self.read_secret_by_hash(predecessor, hash, &SecretScope::Local) {
                    Ok(plaintext) => {
                        match self.import_secret_by_hash(
                            successor,
                            hash,
                            SecretScope::Local,
                            plaintext,
                            false,
                        ) {
                            Ok(true) => {
                                pm.copied += 1;
                                present_hashes.insert(*hash);
                            }
                            Ok(false) => {
                                // A collision (overwrite=false left the existing
                                // successor blob). Count it "present" ONLY if it
                                // actually DECRYPTS under the successor DEK (#4117
                                // P1). A corrupt / wrong-DEK successor blob would
                                // otherwise be counted as a successful migration
                                // and SEALED, making a broken secret un-retryable.
                                // An unreadable collision = per-secret error =
                                // unsealed, so a retry (or the app-side fallback)
                                // can recover it.
                                match self.read_secret_by_hash(successor, hash, &SecretScope::Local)
                                {
                                    Ok(_) => {
                                        pm.skipped_existing += 1;
                                        present_hashes.insert(*hash);
                                    }
                                    Err(e) => {
                                        copy_error = true;
                                        tracing::warn!(
                                            predecessor = %predecessor.encode(),
                                            successor = %successor.encode(),
                                            secret = %encoded,
                                            error = %e,
                                            "delegate secret copy-forward: existing successor blob does not decrypt; treating collision as an error (unsealed)"
                                        );
                                        pm.errors.push(format!(
                                            "unreadable successor collision {encoded}: {e}"
                                        ));
                                    }
                                }
                            }
                            Err(e) => {
                                copy_error = true;
                                tracing::warn!(
                                    predecessor = %predecessor.encode(),
                                    successor = %successor.encode(),
                                    secret = %encoded,
                                    error = %e,
                                    "delegate secret copy-forward: import failed"
                                );
                                pm.errors.push(format!("import {encoded} failed: {e}"));
                            }
                        }
                    }
                    Err(e) => {
                        copy_error = true;
                        tracing::warn!(
                            predecessor = %predecessor.encode(),
                            secret = %encoded,
                            error = %e,
                            "delegate secret copy-forward: read failed"
                        );
                        pm.errors.push(format!("read {encoded} failed: {e}"));
                    }
                }
            }

            // 4. Copy the predecessor's enumeration-registry raw keys forward for
            //    the secrets now present under the successor, so `list_secret_keys`
            //    (River's `room:<vk>` discovery) enumerates migrated keys. A
            //    failure here UN-SEALS the pair (#4117 P1): a sealed migration
            //    whose enumeration copy silently failed would leave discovery
            //    empty forever, and the pair could never be retried to fix it.
            let mut registry_error = false;
            match self.copy_enumeration_registry_forward(predecessor, successor, &present_hashes) {
                Ok(n) if n > 0 => tracing::debug!(
                    predecessor = %predecessor.encode(),
                    successor = %successor.encode(),
                    registered = n,
                    "delegate secret copy-forward: copied enumeration-registry keys"
                ),
                Ok(_) => {}
                Err(e) => {
                    registry_error = true;
                    tracing::warn!(
                        predecessor = %predecessor.encode(),
                        error = %e,
                        "delegate secret copy-forward: enumeration-registry copy failed; un-sealing so a retry can restore discovery"
                    );
                    pm.errors
                        .push(format!("enumeration-registry copy failed: {e}"));
                }
            }

            // 5. Record (never migrate) any User/hosted-scope secrets the
            //    predecessor holds — the per-user DEK is not derivable at rest.
            match self.count_predecessor_user_scope_secrets(predecessor) {
                Ok(n) => pm.user_scope_skipped = n,
                Err(e) => pm
                    .errors
                    .push(format!("user-scope secret count failed: {e}")),
            }

            // 6. SEAL ONLY ON A FULLY-CLEAN COPY: enumeration succeeded AND every
            //    read/import succeeded (`!copy_error`) AND the enumeration-registry
            //    copy succeeded (`!registry_error` — step 4 UN-SEALS on failure,
            //    so a sealed pair never leaves `list_secret_keys`/River discovery
            //    empty). A sealed marker means "completed", so the app-side
            //    fallback and future registrations skip the pair; sealing a
            //    PARTIAL copy would strand it forever. On any such error we write
            //    NO marker (redb OR crate-format) and let a retry converge — safe
            //    because `overwrite = false` never re-copies an already-present
            //    secret. Only the user-scope count (step 5) is best-effort
            //    observability that does NOT gate the seal, though its error still
            //    appears in `pm.errors`.
            let copy_clean = enumeration_ok && !copy_error && !registry_error;
            if copy_clean {
                // Marker ORDER is load-bearing (#4117 P1): the crate-format marker
                // secret is the SHARED cross-path gate the app-side fallback reads.
                // Write + durably VERIFY it FIRST; only then the redb audit row. If
                // the crate-format marker cannot be written+read back, the pair is
                // left FULLY unsealed (no redb row either) — otherwise the node
                // would believe the pair complete while the app saw no marker and
                // could re-copy (resurrecting a user-deleted secret), and a redb
                // recreation would lose the only gate.
                //
                // The data-bearing flag is b"1" iff the predecessor HAD ≥1 Local
                // secret now present under the successor (copied OR already there):
                // it drives the app's stop-at-first-data-bearing newest-first walk,
                // so an all-collided predecessor (had data, nothing newly written)
                // must still read as data-bearing, not as empty.
                let marker_value = pred_done_marker_value(pm.copied + pm.skipped_existing > 0);
                // The node's own completion marker is exempt from the quota:
                // it is tiny, bounded by the number of predecessors, and
                // refusing it would leave the pair unsealed for good.
                let marker_written = match self.store_secret_inner(
                    successor,
                    &marker_id,
                    SecretScope::Local,
                    Zeroizing::new(marker_value.to_vec()),
                    true,
                ) {
                    Ok(()) => {
                        // Durably verify it reads back before sealing the redb row.
                        if self
                            .get_secret(successor, &marker_id, SecretScope::Local)
                            .is_ok()
                        {
                            true
                        } else {
                            tracing::error!(
                                predecessor = %predecessor.encode(),
                                successor = %successor.encode(),
                                "delegate secret copy-forward: crate-format marker not readable after write; leaving pair fully unsealed"
                            );
                            pm.errors
                                .push("crate-format marker not durable".to_string());
                            false
                        }
                    }
                    Err(e) => {
                        tracing::error!(
                            predecessor = %predecessor.encode(),
                            successor = %successor.encode(),
                            error = %e,
                            "delegate secret copy-forward: crate-format marker write failed; leaving pair fully unsealed"
                        );
                        pm.errors
                            .push(format!("crate-format marker write failed: {e}"));
                        false
                    }
                };

                // Only seal the node-local redb audit row once the SHARED marker
                // is durable — never seal redb-only.
                if marker_written {
                    let value = encode_migration_marker(
                        origin_contract,
                        pm.copied,
                        pm.skipped_existing,
                        pm.user_scope_skipped,
                        pm.errors.len(),
                    );
                    if let Err(e) = self
                        .db
                        .store_migration_marker(predecessor, successor, &value)
                    {
                        tracing::error!(
                            predecessor = %predecessor.encode(),
                            successor = %successor.encode(),
                            error = %e,
                            "delegate secret copy-forward: redb marker write failed; node-local audit incomplete (crate-format marker is durable, so idempotence holds)"
                        );
                        pm.errors.push(format!("marker write failed: {e}"));
                    }
                }
            }

            report.per_predecessor.push(pm);
        }

        report
    }

    /// Durably record the origin of `delegate`'s FIRST registration (web-app
    /// contract `origin`, or the Admin/None class when `origin` is `None`), for
    /// the H1 same-origin copy-forward gate (#4117). FIRST-WRITER-WINS: a record
    /// is written only if none exists, and is NEVER modified afterward — an
    /// attacker who re-registers a victim's public WASM later cannot add itself.
    ///
    /// FIRST-WRITER-WINS ALSO MEANS UNREPAIRABLE. A value written here can never
    /// be corrected, so a wrong one is permanent for the life of the node's
    /// database. Two consequences for anything tempted to read it: `origin`
    /// MUST already be gated on the connection scope before it reaches here
    /// (`Executor::delegate_request` does this — an ungated write let a remote
    /// caller mint a token for any contract id and freeze a delegate's
    /// provenance to a value of their choosing), and it is NOT a safe key for
    /// any live authorization decision, because an app that re-keys can never
    /// match the frozen value. It is provenance, not policy.
    /// Called on EVERY registration, BEFORE the delegate is registered.
    ///
    /// # Errors
    /// Returns `Err` only if the record could not be DURABLY persisted. The
    /// caller MUST fail the whole registration in that case
    /// (persistence-succeeds-before-usable): a registered-but-recordless delegate
    /// has an empty first-writer slot that a later — possibly attacker —
    /// registration could claim, so leaving it usable is the exact vulnerability
    /// this gate exists to prevent. `Ok(())` covers both a freshly-written record
    /// AND an already-present one (an idempotent re-registration); neither is an
    /// error.
    pub fn record_delegate_registration_origin(
        &self,
        delegate: &DelegateKey,
        origin: Option<[u8; 32]>,
    ) -> Result<(), SecretStoreError> {
        match self
            .db
            .record_delegate_origin_first_writer(delegate, origin)
        {
            // Ok(true) wrote the first-writer record; Ok(false) means one already
            // existed (idempotent re-registration) — both are success.
            Ok(_wrote) => Ok(()),
            Err(e) => {
                tracing::warn!(
                    delegate = %delegate.encode(),
                    error = %e,
                    "failed to durably record delegate first-registration origin (H1 gate); the caller must fail the registration so no usable-but-unowned delegate is left"
                );
                Err(SecretStoreError::IO(std::io::Error::other(format!(
                    "could not durably record delegate first-registration origin (H1 gate): {e}"
                ))))
            }
        }
    }

    /// Enumerate the Local-scope secret hashes `predecessor` holds on disk: the
    /// regular files directly under `base_path/<predecessor.encode()>` whose
    /// name bs58-decodes to a 32-byte hash. The predecessor-scoped analogue of
    /// the inner loop of [`Self::walk_scope_secrets_on_disk`] — it descends only
    /// the one delegate's directory instead of every delegate under `base_path`.
    ///
    /// A missing predecessor directory is the expected "this node never held
    /// that old delegate's secrets" case and yields no entries; any other read
    /// error is unexpected and fails loud so the caller can record it.
    fn walk_predecessor_local_secrets(
        &self,
        predecessor: &DelegateKey,
        mut visit: impl FnMut(SecretKey),
    ) -> Result<(), SecretStoreError> {
        let scope_path = self.base_path.join(predecessor.encode());
        let files = match fs::read_dir(&scope_path) {
            Ok(rd) => rd,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(SecretStoreError::IO(e)),
        };
        for file_entry in files {
            let file_entry = file_entry.map_err(SecretStoreError::IO)?;
            let name = file_entry.file_name();
            let Some(name) = name.to_str() else { continue };
            // Skip the enumeration registry, snapshot dir, tmp files, and the
            // `users/` subtree (a dir whose name never bs58-decodes to 32 bytes
            // anyway). Same filter as `walk_scope_secrets_on_disk`.
            if name == KEY_REGISTRY_FILE || name == SNAPSHOTS_DIR || name.ends_with(".tmp") {
                continue;
            }
            let Some(secret_hash) = decode_bs58_32(name) else {
                continue;
            };
            match file_entry.file_type() {
                Ok(ft) if ft.is_file() => {}
                _ => continue,
            }
            visit(secret_hash);
        }
        Ok(())
    }

    /// Count the User/hosted-scope secret blobs `predecessor` holds on disk
    /// (under `base_path/<predecessor.encode()>/users/<user_id>/`). Copy-forward
    /// never migrates these (the per-user DEK is not derivable at rest); this
    /// count is recorded purely as observability for that carve-out. A missing
    /// `users/` subtree (the common single-user case) yields 0.
    fn count_predecessor_user_scope_secrets(
        &self,
        predecessor: &DelegateKey,
    ) -> Result<usize, SecretStoreError> {
        let users_dir = self.base_path.join(predecessor.encode()).join("users");
        let user_dirs = match fs::read_dir(&users_dir) {
            Ok(rd) => rd,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
            Err(e) => return Err(SecretStoreError::IO(e)),
        };
        let mut count = 0usize;
        for user_entry in user_dirs {
            let user_entry = user_entry.map_err(SecretStoreError::IO)?;
            let user_path = user_entry.path();
            if !user_path.is_dir() {
                continue;
            }
            let files = match fs::read_dir(&user_path) {
                Ok(rd) => rd,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(SecretStoreError::IO(e)),
            };
            for file_entry in files {
                let file_entry = file_entry.map_err(SecretStoreError::IO)?;
                let name = file_entry.file_name();
                let Some(name) = name.to_str() else { continue };
                if name == KEY_REGISTRY_FILE || name == SNAPSHOTS_DIR || name.ends_with(".tmp") {
                    continue;
                }
                if decode_bs58_32(name).is_none() {
                    continue;
                }
                if matches!(file_entry.file_type(), Ok(ft) if ft.is_file()) {
                    count += 1;
                }
            }
        }
        Ok(count)
    }

    /// Hashes of the predecessor's Local secrets that live in the reserved
    /// freenet-migrate coordination namespace ([`MIGRATE_RESERVED_NAMESPACE_PREFIX`]
    /// — both this node's `pred-done:` markers AND the app-side `pred-wip:`
    /// markers), so the copy-forward walk can SKIP them. They are per-generation
    /// coordination metadata, NOT user secrets, and must not chain-copy into a
    /// further successor.
    ///
    /// AUTHORITATIVE source is the durable, uncapped
    /// [`RESERVED_MARKER_HASHES_TABLE`](crate::contract::storages::redb) recorded
    /// at `store_secret` time (#4117 finding 4a) — registry-independent, so it
    /// works even at/above the `.keys` registration cap or with an unreadable
    /// registry, where a registry-only check would MISS a marker and let it
    /// chain-copy as user data. The `.keys` registry scan is UNIONED in as a
    /// below-cap belt-and-suspenders (e.g. a marker durably recorded on a node
    /// that predated the table). Both are best-effort; a read failure narrows the
    /// set but never errors.
    fn predecessor_reserved_marker_hashes(
        &self,
        predecessor: &DelegateKey,
    ) -> Result<HashSet<SecretKey>, SecretStoreError> {
        // AUTHORITATIVE durable, uncapped, registry-independent table. A read
        // failure FAILS CLOSED — the caller aborts the copy and un-seals —
        // because silently treating it as "no markers" (unwrap_or_default) would
        // let a marker chain-copy as user data (#4117 P1c).
        let mut out: HashSet<SecretKey> = self
            .db
            .get_reserved_marker_hashes(predecessor)
            .map_err(|e| {
                SecretStoreError::IO(std::io::Error::other(format!(
                    "reserved-marker lookup failed: {e}"
                )))
            })?
            .into_iter()
            .collect();
        // Below-cap belt-and-suspenders: registered markers in the `.keys`
        // registry. Best-effort (the durable table is authoritative), so a
        // registry read failure only narrows the union, never fails.
        if let Ok(keys) = self.read_key_registry(predecessor, &SecretScope::Local) {
            for raw in keys {
                if raw.starts_with(MIGRATE_RESERVED_NAMESPACE_PREFIX) {
                    out.insert(*SecretsId::new(raw).hash());
                }
            }
        }
        Ok(out)
    }

    /// Copy the predecessor's Local enumeration-registry raw keys forward for the
    /// secrets now present under the successor (`present_hashes`), so
    /// `list_secret_keys` — e.g. River's `room:<vk>` room discovery — enumerates
    /// migrated keys instead of returning empty after a delegate rebuild.
    ///
    /// Registers only keys whose value actually landed under the successor, skips
    /// the reserved [`MIGRATE_MARKER_KEY_PREFIX`] coordination namespace, honors
    /// the per-scope registration cap, and writes the successor registry ONCE
    /// (not once per key). Returns the number of keys newly registered.
    ///
    /// BOUND: a secret with NO predecessor registry entry — stored before the
    /// #4355 enumeration registry existed, or evicted at the per-scope cap — has
    /// an unrecoverable raw key (the on-disk name is only its hash). Its VALUE
    /// still migrates and is readable by `get_secret` with the known
    /// `SecretsId`, but it stays UNENUMERABLE under the successor until the
    /// delegate re-stores it. Best-effort: an unreadable predecessor OR successor
    /// registry returns `Err` (enumeration degraded), never touching the
    /// already-migrated values; a fail-safe `read_key_registry` refuses to
    /// clobber an unreadable successor registry from empty.
    ///
    /// The registry write is not checked against the successor's Local quota:
    /// copied bytes are exempt by policy (see `migrate_secrets`), and the
    /// registry is bounded by the per-scope key cap and key length.
    fn copy_enumeration_registry_forward(
        &self,
        predecessor: &DelegateKey,
        successor: &DelegateKey,
        present_hashes: &HashSet<SecretKey>,
    ) -> std::io::Result<usize> {
        let pred_keys = self.read_key_registry(predecessor, &SecretScope::Local)?;
        if pred_keys.is_empty() {
            return Ok(0);
        }
        // Fail-safe: an unreadable successor registry must not be overwritten
        // from empty, so a read error bails here (Err) rather than clobbering.
        let mut succ_keys = self.read_key_registry(successor, &SecretScope::Local)?;
        let existing: HashSet<&[u8]> = succ_keys.iter().map(|k| k.as_slice()).collect();
        let mut to_add: Vec<Vec<u8>> = Vec::new();
        let mut budget = self
            .max_registered_keys_per_scope
            .saturating_sub(succ_keys.len());
        for raw in &pred_keys {
            if budget == 0 {
                break;
            }
            // Never enumerate the reserved coordination-marker namespace.
            if raw.starts_with(MIGRATE_RESERVED_NAMESPACE_PREFIX) {
                continue;
            }
            // Only register a key whose value is actually present under the
            // successor (freshly copied or already there).
            if !present_hashes.contains(SecretsId::new(raw.clone()).hash()) {
                continue;
            }
            if existing.contains(raw.as_slice()) {
                continue;
            }
            to_add.push(raw.clone());
            budget -= 1;
        }
        if to_add.is_empty() {
            return Ok(0);
        }
        let added = to_add.len();
        drop(existing);
        succ_keys.extend(to_add);
        let encryption = self.encryption_for_scope_read(successor, &SecretScope::Local);
        // PROPAGATE a registry-write failure (#4117 P1): a sealed migration whose
        // enumeration copy silently failed would leave `list_secret_keys`
        // (River room discovery) empty forever.
        self.write_key_registry(successor, &SecretScope::Local, &encryption, &succ_keys)?;
        Ok(added)
    }
}

/// Reserved secret-key namespace prefix for freenet-migrate copy-forward
/// coordination markers, written as a Local secret UNDER THE SUCCESSOR.
///
/// This MIRRORS the public, versioned byte contract published by the app-side
/// `freenet-migrate` crate: the app's own copy-forward fallback writes and reads
/// the identical marker, so a marker written by either side idempotently
/// short-circuits the other (a node registration and an app-side migration never
/// double-copy the same `(predecessor -> successor)` pair). The bytes are pinned
/// on BOTH sides (`pred_done_marker_key_format_is_stable` here, plus the crate's
/// own pin test), so a drift on either side breaks CI. A secret under this
/// reserved prefix is coordination metadata, never a user key — the app filters
/// the whole `\0freenet-migrate/` namespace out of `list_secret_keys`/exports,
/// and the copy-forward walk skips it so it is never enumerated forward.
const MIGRATE_MARKER_KEY_PREFIX: &[u8] = b"\0freenet-migrate/v1/pred-done:";

/// Reserved-namespace prefix covering ALL freenet-migrate coordination keys —
/// the `pred-done:` completion markers this node writes AND the `pred-wip:`
/// two-phase intent markers the app-side `freenet-migrate` path writes (which
/// the node never writes). Copy-forward EXCLUDES this whole namespace from both
/// the value copy and the enumeration copy, so a chained migration never sweeps
/// a coordination marker onward. This is load-bearing for cross-transport
/// consistency: the app-side import structurally skips every `\0freenet-migrate/`
/// key, so the node must too, or a node-migrated successor would carry markers an
/// app-migrated one never would and the two would diverge on a later chained
/// migration. `MIGRATE_MARKER_KEY_PREFIX` is a subset of this namespace.
const MIGRATE_RESERVED_NAMESPACE_PREFIX: &[u8] = b"\0freenet-migrate/";

/// The app-side two-phase INTENT marker prefix (`freenet-migrate` `v1/pred-wip:`).
/// The node never WRITES this (it seals atomically, so it only ever writes the
/// `v1/pred-done:` completion marker), but a predecessor an app-side migration
/// touched may hold one, and it is a legal reserved shape.
const MIGRATE_WIP_KEY_PREFIX: &[u8] = b"\0freenet-migrate/v1/pred-wip:";

/// LEGACY generation-keyed completion marker prefix (freenet-migrate 0.3-era),
/// still written by the retained `import_secrets_once` API: MARKER_NS ++
/// `done:` ++ `<gen decimal>`. Source: freenet-migrate `delegate.rs` DONE_PREFIX.
const MIGRATE_LEGACY_DONE_PREFIX: &[u8] = b"\0freenet-migrate/done:";
/// LEGACY generation-keyed in-progress marker prefix (0.3-era): MARKER_NS ++
/// `wip:` ++ `<gen decimal>`. Source: freenet-migrate `delegate.rs` WIP_PREFIX.
const MIGRATE_LEGACY_WIP_PREFIX: &[u8] = b"\0freenet-migrate/wip:";
/// Maximum decimal digits in a canonical `u32` generation suffix
/// (`u32::MAX` = 4294967295 = 10 digits). The legacy `done:`/`wip:` markers
/// (freenet-migrate 0.3-era `import_secrets_once`, confirmed against 0.4.0)
/// encode a `u32` generation via `generation.to_string()`, so the ONLY legal
/// suffixes are the CANONICAL decimal forms of a `u32` — see
/// [`is_canonical_u32_decimal`]. Enforcing exactly that (rather than the earlier
/// ≤20-digit `u64` superset) refuses non-canonical duplicates (`"00"`, `"01"`)
/// and overflow forms (`"4294967296"`) the crate never writes, so a client
/// cannot squat the reserved namespace with a legacy-shaped-but-illegal key.
const MAX_LEGACY_GEN_DIGITS: usize = 10;

/// True iff `s` is the CANONICAL decimal encoding of a `u32` — exactly the suffix
/// set the crate's `generation.to_string()` (`generation: u32`) can produce:
/// non-empty, ASCII digits only, no leading zeros (except the single digit
/// `"0"`), at most [`MAX_LEGACY_GEN_DIGITS`] digits, and numerically `≤ u32::MAX`.
/// Rejects `""`, `"00"`, `"01"`, `"4294967296"` (overflow within 10 digits), and
/// any 11+-digit run — none of which the crate ever writes.
fn is_canonical_u32_decimal(s: &[u8]) -> bool {
    if s.is_empty() || s.len() > MAX_LEGACY_GEN_DIGITS {
        return false;
    }
    if !s.iter().all(u8::is_ascii_digit) {
        return false;
    }
    // Leading zero is non-canonical: only the single digit "0" is legal.
    if s.len() > 1 && s[0] == b'0' {
        return false;
    }
    // All-digits + len ≤ 10 guarantees valid UTF-8; the parse is the numeric
    // bound that rejects the 10-digit overflow window (e.g. "4294967296").
    std::str::from_utf8(s)
        .ok()
        .and_then(|t| t.parse::<u32>().ok())
        .is_some()
}

/// The legal secret-key shapes under the reserved
/// [`MIGRATE_RESERVED_NAMESPACE_PREFIX`]. `store_secret` REJECTS any other
/// reserved-namespace key (#4117 P2a), so a client cannot pad the reserved
/// namespace with arbitrary keys to bloat the reserved-hash table or shadow a
/// real marker. The FULL legal matrix (pinned by
/// `reserved_marker_shape_matrix_is_stable`, mirrored in the freenet-migrate
/// crate) is:
///   - v1 per-predecessor:  `\0freenet-migrate/v1/pred-done:` / `…/v1/pred-wip:`
///     followed by EXACTLY a 32-byte delegate key;
///   - legacy generation-keyed: `\0freenet-migrate/done:` / `…/wip:` followed by
///     a CANONICAL `u32` decimal generation (see [`is_canonical_u32_decimal`]).
///
/// SHAPE-EVOLUTION LAW. This whitelist is deliberately an ENFORCEMENT list, not
/// just documentation: it keeps the reserved namespace strictly protocol-defined
/// (a foreign reserved key is refused rather than silently absorbed). The cost is
/// a deploy-ordering obligation identical to the wire-variant law: any FUTURE
/// marker shape (e.g. a hypothetical `\0freenet-migrate/v2/…`) MUST ship node-side
/// acceptance HERE, in a RELEASED node, BEFORE any crate version writes it
/// (crate publish → node merge → node release → only then the crate emits the new
/// shape). If that ordering is ever violated, the failure mode is SAFE and LOUD,
/// never silent: an old node rejects the unknown marker write with a store error,
/// which degrades that one migration to a visible Incomplete-retry — the crate
/// re-attempts once the node is upgraded — rather than diverging silently. Both
/// repos byte-pin this matrix (`reserved_marker_shape_matrix_is_stable` here; the
/// mirror crate-side), so any drift trips CI on both sides.
fn is_legal_reserved_marker_key(raw: &[u8]) -> bool {
    // v1 per-predecessor markers: prefix + exactly a 32-byte delegate key.
    let v1 = (raw.len() == MIGRATE_MARKER_KEY_PREFIX.len() + 32
        && raw.starts_with(MIGRATE_MARKER_KEY_PREFIX))
        || (raw.len() == MIGRATE_WIP_KEY_PREFIX.len() + 32
            && raw.starts_with(MIGRATE_WIP_KEY_PREFIX));
    if v1 {
        return true;
    }
    // Legacy generation-keyed markers: prefix + a CANONICAL u32 decimal
    // generation suffix (`gen` is a reserved keyword, hence `gen_suffix`).
    for prefix in [MIGRATE_LEGACY_DONE_PREFIX, MIGRATE_LEGACY_WIP_PREFIX] {
        if let Some(gen_suffix) = raw.strip_prefix(prefix)
            && is_canonical_u32_decimal(gen_suffix)
        {
            return true;
        }
    }
    false
}

/// Build the `SecretsId` of the "predecessor migrated" marker recorded under the
/// SUCCESSOR delegate: [`MIGRATE_MARKER_KEY_PREFIX`] followed by the
/// predecessor's 32-byte delegate key (`DelegateKey::bytes()`, NOT its
/// `code_hash`).
fn pred_done_marker_secret_id(predecessor: &DelegateKey) -> SecretsId {
    let mut key = Vec::with_capacity(MIGRATE_MARKER_KEY_PREFIX.len() + 32);
    key.extend_from_slice(MIGRATE_MARKER_KEY_PREFIX);
    key.extend_from_slice(predecessor.bytes());
    SecretsId::new(key)
}

/// Marker VALUE per the freenet-migrate contract: `b"1"` when the predecessor
/// was data-bearing (at least one secret was copied), else `b"0"`.
fn pred_done_marker_value(had_data: bool) -> &'static [u8] {
    if had_data { b"1" } else { b"0" }
}

/// On-disk schema version for the copy-forward marker blob (the redb
/// `MIGRATION_MARKER_TABLE` value). Bump only on a layout change; the decoder
/// tolerates trailing bytes, so a newer writer may append fields without
/// breaking an older reader.
const MIGRATION_MARKER_VERSION: u8 = 1;

/// Serialize a copy-forward marker value. Fixed 50-byte v1 layout:
/// `[version:1][has_origin:1][origin:32][copied:u32][skipped:u32][user_skipped:u32][errors:u32]`
/// (all `u32` little-endian). See [`MigrationMarker`] for the decoder.
fn encode_migration_marker(
    origin_contract: Option<[u8; 32]>,
    copied: usize,
    skipped_existing: usize,
    user_scope_skipped: usize,
    error_count: usize,
) -> Vec<u8> {
    let mut v = Vec::with_capacity(50);
    v.push(MIGRATION_MARKER_VERSION);
    v.push(u8::from(origin_contract.is_some()));
    v.extend_from_slice(&origin_contract.unwrap_or([0u8; 32]));
    // Counts are bounded by a delegate's on-disk secret count; u32 is ample and
    // saturating-casts a pathological overflow rather than wrapping.
    v.extend_from_slice(&(copied.min(u32::MAX as usize) as u32).to_le_bytes());
    v.extend_from_slice(&(skipped_existing.min(u32::MAX as usize) as u32).to_le_bytes());
    v.extend_from_slice(&(user_scope_skipped.min(u32::MAX as usize) as u32).to_le_bytes());
    v.extend_from_slice(&(error_count.min(u32::MAX as usize) as u32).to_le_bytes());
    v
}

/// Per-predecessor outcome of a [`SecretsStore::migrate_secrets`] copy-forward.
#[derive(Debug, Clone)]
pub struct PredecessorMigration {
    /// The predecessor delegate key this row describes.
    pub predecessor: DelegateKey,
    /// Local-scope secrets newly written under the successor (value was absent).
    pub copied: usize,
    /// Local-scope secrets already present under the successor and left
    /// untouched (`overwrite = false`, first writer wins).
    pub skipped_existing: usize,
    /// User/hosted-scope secrets the predecessor holds that were DELIBERATELY
    /// not migrated (the per-user DEK is not derivable at rest). Observability
    /// for the Local-only carve-out; not an error.
    pub user_scope_skipped: usize,
    /// `true` when a prior `(predecessor, successor)` marker short-circuited the
    /// copy (one-shot idempotence / anti-resurrection), so no copy ran this call
    /// and the counts above are all 0.
    pub already_migrated: bool,
    /// `true` when the H1 same-origin gate REFUSED the copy: the registering
    /// request's web-app origin is not the predecessor's recorded first-writer
    /// origin (or the request/predecessor is the never-privileged Admin/None
    /// class), so nothing was copied and nothing sealed. A legitimate
    /// registration from the recorded origin can still migrate it.
    pub origin_refused: bool,
    /// `true` when the copy was refused specifically because the predecessor has
    /// NO recorded first-registration origin (NoProvenance) — e.g. a delegate
    /// registered before this release. Such data migrates via the app-side
    /// `freenet-migrate` path, whose own predecessor-delegate OriginPolicy is the
    /// sound authorizer for legacy data. (`origin_refused` is also set.)
    pub no_provenance: bool,
    /// Non-fatal per-secret / marker errors, recorded rather than propagated so
    /// registration never fails because a predecessor's data was partly
    /// unreadable. Each entry is a non-secret description (bs58 hash + cause).
    pub errors: Vec<String>,
}

impl PredecessorMigration {
    fn new(predecessor: DelegateKey) -> Self {
        Self {
            predecessor,
            copied: 0,
            skipped_existing: 0,
            user_scope_skipped: 0,
            already_migrated: false,
            origin_refused: false,
            no_provenance: false,
            errors: Vec::new(),
        }
    }
}

/// Aggregate outcome of a [`SecretsStore::migrate_secrets`] copy-forward — one
/// [`PredecessorMigration`] per predecessor, in the order supplied.
#[derive(Debug, Clone)]
pub struct MigrationReport {
    /// The successor delegate key everything was copied into.
    pub successor: DelegateKey,
    pub per_predecessor: Vec<PredecessorMigration>,
}

impl MigrationReport {
    /// Total Local-scope secrets newly copied across all predecessors.
    pub fn total_copied(&self) -> usize {
        self.per_predecessor.iter().map(|p| p.copied).sum()
    }
    /// Total Local-scope secrets already present under the successor.
    pub fn total_skipped_existing(&self) -> usize {
        self.per_predecessor
            .iter()
            .map(|p| p.skipped_existing)
            .sum()
    }
    /// Total User/hosted-scope secrets not migrated (Local-only carve-out).
    pub fn total_user_scope_skipped(&self) -> usize {
        self.per_predecessor
            .iter()
            .map(|p| p.user_scope_skipped)
            .sum()
    }
    /// Total non-fatal errors recorded across all predecessors.
    pub fn total_errors(&self) -> usize {
        self.per_predecessor.iter().map(|p| p.errors.len()).sum()
    }
}

/// Decoded copy-forward AUDIT marker (the redb `MIGRATION_MARKER_TABLE` value
/// for one `(predecessor, successor)` pair). Written by
/// [`SecretsStore::migrate_secrets`]; readable for audit and tests. Presence of
/// the row alone is the idempotence / anti-resurrection gate — these fields are
/// the recorded audit fact, not part of the gate decision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigrationMarker {
    /// Schema version of the blob ([`MIGRATION_MARKER_VERSION`] when written).
    pub version: u8,
    /// The originating web-app contract id recorded at migration time (a
    /// consent-primary-v1 audit fact), or `None` if the registration carried no
    /// contract origin.
    pub origin_contract: Option<[u8; 32]>,
    /// Counts snapshotted at migration time (see [`PredecessorMigration`]).
    pub copied: u32,
    pub skipped_existing: u32,
    pub user_scope_skipped: u32,
    pub error_count: u32,
}

impl MigrationMarker {
    /// Decode a marker blob. Returns `None` if the blob is shorter than the v1
    /// layout; any trailing bytes beyond the known fields are ignored so a
    /// future writer can append fields without breaking this reader.
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.len() < 50 {
            return None;
        }
        let version = bytes[0];
        let has_origin = bytes[1] != 0;
        let origin_arr: [u8; 32] = bytes[2..34].try_into().ok()?;
        let origin_contract = has_origin.then_some(origin_arr);
        let copied = u32::from_le_bytes(bytes[34..38].try_into().ok()?);
        let skipped_existing = u32::from_le_bytes(bytes[38..42].try_into().ok()?);
        let user_scope_skipped = u32::from_le_bytes(bytes[42..46].try_into().ok()?);
        let error_count = u32::from_le_bytes(bytes[46..50].try_into().ok()?);
        Some(Self {
            version,
            origin_contract,
            copied,
            skipped_existing,
            user_scope_skipped,
            error_count,
        })
    }
}

/// A single decrypted secret gathered by [`SecretsStore::export_scope_entries`].
///
/// Identified by its delegate key + the 32-byte secret hash (the on-disk name
/// is `bs58(secret_hash)`); the `SecretsId` pre-image is not recoverable and is
/// not needed to re-place the secret on another node. The `plaintext` is held
/// in `Zeroizing` so it is wiped when this entry is dropped.
pub struct ExportSecretEntry {
    pub delegate_key: DelegateKey,
    pub secret_hash: [u8; 32],
    pub plaintext: Zeroizing<Vec<u8>>,
}

/// Error from [`SecretsStore::export_scope_entries_bounded`]: an underlying
/// store/IO failure, or the gather hit the byte cap or the count cap.
#[derive(Debug, thiserror::Error)]
pub enum ExportScopeError {
    #[error(transparent)]
    Store(#[from] SecretStoreError),
    /// The running decrypted-plaintext total crossed `limit` (the gather
    /// aborted at `actual`, having dropped the partial buffer). Sizes only —
    /// non-secret, safe to surface.
    #[error("export plaintext total {actual} exceeds limit {limit}")]
    TooLarge { actual: usize, limit: usize },
    /// The running SECRET COUNT crossed `limit` mid-gather (a concurrent writer
    /// pushed the scope over the cap after the cheap pre-check passed). The
    /// gather aborts authoritatively here so the count cap can't be bypassed by
    /// a TOCTOU race. `actual` is the count at the bail point (`> limit`).
    /// Counts only — non-secret, safe to surface.
    #[error("export secret count {actual} exceeds limit {limit}")]
    CountTooLarge { actual: usize, limit: usize },
}

/// Read `path` whole if it is at most `max` bytes. `Ok(None)` if it is larger;
/// at most `max + 1` bytes are ever allocated, even if the file grows during
/// the read.
fn read_bounded(path: &Path, max: u64) -> std::io::Result<Option<Vec<u8>>> {
    use std::io::Read;
    let file = fs::File::open(path)?;
    let mut buf = Vec::new();
    file.take(max.saturating_add(1)).read_to_end(&mut buf)?;
    if buf.len() as u64 > max {
        return Ok(None);
    }
    Ok(Some(buf))
}

/// Result of [`SecretsStore::admit_local_write`].
struct LocalAdmission {
    /// Whether the write may take its snapshot of the value it replaces.
    keep_snapshot: bool,
    guard: LocalQuotaGuard,
}

/// Carries the pre-write charges of a Local write or remove and keeps the
/// delegate's quota counter honest: deltas are applied as each part commits,
/// and if the operation stops part-way (an early `?` return) the guard drops
/// the counter on `Drop`, so the next write re-seeds it from disk instead of
/// trusting a value that no longer matches it.
struct LocalQuotaGuard {
    base_path: PathBuf,
    delegate: DelegateKey,
    old_blob: u64,
    old_keys: u64,
    old_snaps: u64,
    armed: bool,
}

impl LocalQuotaGuard {
    /// Move the counter from the `before` charge of one part to its `now`
    /// charge.
    fn apply(&self, now: u64, before: u64) {
        LOCAL_QUOTA_TRACKER.apply_signed(
            &self.base_path,
            &self.delegate,
            now as i128 - before as i128,
        );
    }

    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for LocalQuotaGuard {
    fn drop(&mut self) {
        if self.armed {
            LOCAL_QUOTA_TRACKER.invalidate(&self.base_path, &self.delegate);
        }
    }
}

/// Quota charge of everything at `path`: one file's charge, or the sum over a
/// directory tree. `0` if absent. Symlinks are charged as files and not
/// followed.
fn local_tree_charge(path: &Path) -> std::io::Result<u64> {
    let md = match fs::symlink_metadata(path) {
        Ok(md) => md,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(e),
    };
    if !md.is_dir() {
        return Ok(local_file_charge(md.len()));
    }
    local_dir_charge(path)
}

/// Quota charge of the directory tree at `path`; `0` if it is gone. Split from
/// [`local_tree_charge`] so the directory vanishing between its `stat` and the
/// listing can be tested directly.
fn local_dir_charge(path: &Path) -> std::io::Result<u64> {
    let entries = match fs::read_dir(path) {
        Ok(rd) => rd,
        // Removed since the `symlink_metadata` above.
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(e),
    };
    let mut total: u64 = 0;
    for entry in entries {
        match entry {
            Ok(entry) => total = total.saturating_add(local_tree_charge(&entry.path())?),
            // An entry removed while the directory was being read.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
    }
    Ok(total)
}

/// Local-scope writes refused by the per-delegate quota since process start.
static REFUSED_OVER_DELEGATE_QUOTA: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Count a refused over-quota write and log it at `warn!` on the 1st, 2nd, 4th,
/// 8th, ... refusal, so a delegate retrying in a loop cannot flood the log.
fn note_refused_over_delegate_quota(delegate: &DelegateKey, used: u64, limit: u64, attempted: u64) {
    let total = REFUSED_OVER_DELEGATE_QUOTA.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
    if !total.is_power_of_two() {
        return;
    }
    tracing::warn!(
        delegate = %delegate.encode(),
        used,
        limit,
        attempted,
        refused_total = total,
        "rejecting delegate secret write: it would exceed the per-delegate secret quota \
         (local-delegate-secret-quota)"
    );
}

/// Per-user writes refused by the user quota since process start.
static REFUSED_OVER_USER_QUOTA: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Count a refused over-quota per-user write and log it at `warn!` on the 1st,
/// 2nd, 4th, 8th, ... refusal, so a guest retrying in a loop cannot flood the
/// log.
fn note_refused_over_user_quota(user_id: &str, used: u64, limit: u64, attempted: u64) {
    let total = REFUSED_OVER_USER_QUOTA.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
    if !total.is_power_of_two() {
        return;
    }
    tracing::warn!(
        user_id,
        used,
        limit,
        attempted,
        refused_total = total,
        "rejecting per-user secret write: would exceed quota (total footprint)"
    );
}

/// Local writes that failed on an I/O error while the per-delegate quota was
/// being measured, since process start.
static LOCAL_QUOTA_IO_FAILURES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Count a write that failed measuring the delegate's footprint and log it at
/// `warn!` on the 1st, 2nd, 4th, 8th, ... failure.
fn note_local_quota_io_failure(delegate: &DelegateKey, path: &Path, err: &SecretStoreError) {
    let total = LOCAL_QUOTA_IO_FAILURES.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
    if !total.is_power_of_two() {
        return;
    }
    tracing::warn!(
        delegate = %delegate.encode(),
        path = %path.display(),
        error = %err,
        failures_total = total,
        "delegate secret write failed: could not measure the delegate's secret footprint \
         for the per-delegate quota"
    );
}

/// Snapshots a Local write went without because they would not fit the
/// per-delegate quota, since process start.
static DROPPED_SNAPSHOTS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Count a snapshot dropped to fit the per-delegate quota and log it at `warn!`
/// on the 1st, 2nd, 4th, 8th, ... occurrence.
fn note_dropped_snapshot(delegate: &DelegateKey) {
    let total = DROPPED_SNAPSHOTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
    if !total.is_power_of_two() {
        return;
    }
    tracing::warn!(
        delegate = %delegate.encode(),
        dropped_total = total,
        "delegate secret write went without a snapshot of the value it replaced: \
         the snapshot would exceed the per-delegate secret quota (local-delegate-secret-quota)"
    );
}

/// Snapshot files deleted to make room under the per-delegate quota, and the
/// number of times that happened, since process start.
static RECLAIMED_SNAPSHOT_FILES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
static RECLAIM_EVENTS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Count snapshot history deleted for a write and log it at `warn!` on the 1st,
/// 2nd, 4th, 8th, ... reclaim.
fn note_reclaimed_snapshots(delegate: &DelegateKey, files: u64, charge: u64) {
    RECLAIMED_SNAPSHOT_FILES.fetch_add(files, std::sync::atomic::Ordering::Relaxed);
    let events = RECLAIM_EVENTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
    if !events.is_power_of_two() {
        return;
    }
    tracing::warn!(
        delegate = %delegate.encode(),
        files,
        charge,
        reclaims_total = events,
        "deleted the oldest snapshot history of a delegate to fit a secret write under the \
         per-delegate secret quota (local-delegate-secret-quota)"
    );
}

/// Writes refused because an existing blob did not authenticate (#6323),
/// since process start. Read via [`refused_unauthenticated_overwrites`].
static REFUSED_UNAUTHENTICATED_OVERWRITES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Number of `store_secret` calls refused since process start because the
/// existing blob did not authenticate (#6323).
/// Reported in `resource_utilization`.
pub fn refused_unauthenticated_overwrites() -> u64 {
    REFUSED_UNAUTHENTICATED_OVERWRITES.load(std::sync::atomic::Ordering::Relaxed)
}

/// Count a refused overwrite and log it at `warn!` (kept in release builds) on
/// the 1st, 2nd, 4th, 8th, ... refusal, so a delegate retrying a refused write
/// in a loop cannot flood the log. Rate-limited by count, not by a clock (the
/// banned-pattern lint, and determinism); the counter counts every refusal.
fn note_refused_unauthenticated_overwrite(
    delegate: &DelegateKey,
    key: &SecretsId,
    cause: &SecretStoreError,
) {
    let total =
        REFUSED_UNAUTHENTICATED_OVERWRITES.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
    if !total.is_power_of_two() {
        return;
    }
    tracing::warn!(
        delegate = %delegate.encode(),
        secret = %key.encode(),
        cause = %cause,
        refused_total = total,
        "refused to overwrite an existing secret that does not authenticate; the data \
         is left on disk and reads report it absent. Check the node KEK first \
         (`freenet secrets kek-status`): if the KEK is right, remove_secret clears the \
         damaged secret"
    );
}

/// The Local-scope DEK for the delegate whose `encode()` is `salt`; see
/// [`SecretsStore::derive_delegate_dek`]. A free function so the startup KEK
/// check can derive it from an on-disk delegate directory name before the
/// store exists.
fn dek_from_kek(kek: &[u8; KEK_SIZE], salt: &str) -> Encryption {
    let hk = Hkdf::<Sha256>::new(Some(salt.as_bytes()), kek.as_slice());
    let mut okm = Zeroizing::new([0u8; KEK_SIZE]);
    hk.expand(DEK_HKDF_INFO, okm.as_mut_slice())
        .expect("HKDF expand with 32-byte OKM never fails for SHA-256");
    Encryption {
        cipher: XChaCha20Poly1305::new(okm.as_slice().into()),
        // Per-write random nonces are the production path; the
        // `legacy_nonce` field is only consulted by the legacy
        // decrypt fallback in `decrypt_secret_blob`. For derived
        // DEKs we have no legacy on-disk files written under a
        // shared nonce, so the value here is irrelevant — pin to
        // zeros for determinism (so two stores constructed against
        // the same KEK produce byte-identical `Encryption` values).
        legacy_nonce: chacha20poly1305::XNonce::from_slice(&[0u8; 24]).to_owned(),
    }
}

/// How one Local-scope entry decrypts under a KEK.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EntryClass {
    Kek,
    Legacy,
    Undecryptable,
    Unreadable,
}

/// The ciphers a Local blob may be readable under without the KEK: the node's
/// persisted `delegate_cipher` and the world-known pre-#4143 constants. Built
/// the same way `SecretsStore::new` builds `default_encryption` and
/// `legacy_migration_encryption`.
fn legacy_ciphers(secrets: &Secrets) -> (Encryption, Encryption) {
    use crate::config::{LEGACY_DEFAULT_CIPHER, LEGACY_DEFAULT_NONCE};
    (
        Encryption {
            cipher: secrets.cipher(),
            legacy_nonce: secrets.nonce(),
        },
        Encryption {
            cipher: XChaCha20Poly1305::new((&LEGACY_DEFAULT_CIPHER).into()),
            legacy_nonce: LEGACY_DEFAULT_NONCE.into(),
        },
    )
}

/// Classify one entry. Entries are read one at a time, so memory is bounded by
/// the largest single entry, never by how many there are.
fn classify_entry(
    kek: &[u8; KEK_SIZE],
    legacy: &(Encryption, Encryption),
    delegate: &str,
    path: &std::path::Path,
) -> EntryClass {
    let Ok(blob) = fs::read(path) else {
        return EntryClass::Unreadable;
    };
    let dek = dek_from_kek(kek, delegate);
    if decrypt_secret_blob(&dek, &[], None, &blob, "kek-check").is_ok() {
        return EntryClass::Kek;
    }
    if decrypt_secret_blob(&legacy.0, &[], Some(&legacy.1), &blob, "kek-check").is_ok() {
        return EntryClass::Legacy;
    }
    EntryClass::Undecryptable
}

/// Classify every Local-scope blob and key registry under `kek`. Runs only when
/// the check does not verify (startup) or on operator request (CLI).
fn take_census(
    secrets_dir: &std::path::Path,
    kek: &[u8; KEK_SIZE],
    secrets: &Secrets,
) -> BlobCensus {
    let legacy = legacy_ciphers(secrets);
    let (entries, io_errors) = kek_check::local_entries(secrets_dir);
    let mut c = BlobCensus {
        io_errors,
        ..BlobCensus::default()
    };
    for (delegate, path) in &entries {
        match classify_entry(kek, &legacy, delegate, path) {
            EntryClass::Kek => c.kek += 1,
            EntryClass::Legacy => c.legacy += 1,
            EntryClass::Undecryptable => c.undecryptable += 1,
            EntryClass::Unreadable => c.io_errors += 1,
        }
    }
    c
}

/// Check the node KEK against `secrets_dir/kek_check` at startup (#6368) and
/// record or repair the check when [`kek_check::decide`] says so. Never fails:
/// a startup must not be stopped by this check, so an I/O error is logged and
/// the state falls back to what was established without the write.
pub(crate) fn establish_kek_check(
    secrets_dir: &std::path::Path,
    kek: &[u8; KEK_SIZE],
    secrets: &Secrets,
) -> KekCheckState {
    let file = kek_check::read_check(secrets_dir, kek);
    if file == CheckFile::Verifies {
        return KekCheckState::Verified;
    }
    let census = take_census(secrets_dir, kek, secrets);
    let (state, action) = kek_check::decide(file, &census);
    if action == CheckAction::Write {
        match kek_check::write_check(secrets_dir, kek) {
            Ok(()) if file == CheckFile::Fails => tracing::warn!(
                ?census,
                "The KEK check value did not verify, but nothing on disk contradicts the node \
                 KEK, so the check file was damaged; it has been rewritten"
            ),
            Ok(()) => tracing::info!(?census, "Recorded the node KEK check value"),
            Err(e) => {
                tracing::error!(error = %e, "failed to record the node KEK check value");
                return KekCheckState::Unverified;
            }
        }
    }
    match state {
        KekCheckState::Verified => {}
        KekCheckState::Unverified => tracing::info!(
            ?census,
            "The node KEK could not be confirmed against its delegate secrets (no check \
             value, or some entries unreadable or undecryptable alongside ones that decrypt); \
             no check is recorded, nothing is refused, and mismatch protection is off until it \
             settles. `freenet secrets kek-status` shows the census"
        ),
        KekCheckState::Mismatch => tracing::error!(
            secrets_dir = %secrets_dir.display(),
            ?census,
            "The node KEK does not match the one that wrote this node's delegate secrets: \
             secrets that depend on it do not decrypt, and the KEK check value does not vouch \
             for it. Those secrets read as absent, and every change to delegate secrets is \
             refused so they are not overwritten. Restore the right KEK (the kek_backend \
             marker, node_kek file, keyring entry or systemd credential it was created with). \
             If it is lost, stop the node and run `freenet secrets kek-reset`, which moves the \
             undecryptable secrets aside without deleting them"
        ),
    }
    state
}

/// Read-only view of what the KEK check would conclude, for
/// `freenet secrets kek-status`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KekCheckInspection {
    /// `Some(true)`: kek_check verifies; `Some(false)`: present, does not
    /// verify (or unreadable); `None`: absent.
    pub check_verifies: Option<bool>,
    /// The Local-scope census, or `None` when the check verifies (not taken).
    pub census: Option<BlobCensus>,
    /// The state the node reaches on its next start.
    pub state: KekCheckState,
}

/// Inspect the KEK check without writing anything: the same
/// [`kek_check::decide`] that startup applies.
pub fn inspect_kek_check(
    secrets_dir: &std::path::Path,
    kek: &[u8; KEK_SIZE],
    secrets: &Secrets,
) -> KekCheckInspection {
    let file = kek_check::read_check(secrets_dir, kek);
    let check_verifies = match file {
        CheckFile::Verifies => Some(true),
        CheckFile::Fails | CheckFile::Unreadable => Some(false),
        CheckFile::Absent => None,
    };
    if file == CheckFile::Verifies {
        return KekCheckInspection {
            check_verifies,
            census: None,
            state: KekCheckState::Verified,
        };
    }
    let census = take_census(secrets_dir, kek, secrets);
    KekCheckInspection {
        check_verifies,
        census: Some(census),
        state: kek_check::decide(file, &census).0,
    }
}

/// What [`kek_reset`] moved aside.
#[derive(Debug)]
pub struct KekResetReport {
    /// The directory the entries were moved into, if any were.
    pub quarantine_dir: Option<std::path::PathBuf>,
    /// Delegates with entries moved.
    pub delegates: usize,
    /// Entries moved: undecryptable blobs (with their snapshot histories) and
    /// key registries.
    pub entries: usize,
    /// Local index rows pruned or removed because their blob is no longer in
    /// the live directory.
    pub index_rows_changed: usize,
}

/// Why [`kek_reset`] refused or failed.
#[derive(Debug, thiserror::Error)]
pub enum KekResetError {
    #[error(
        "kek-reset runs only on a KEK mismatch; this node's state is {0:?}, so nothing was \
         changed"
    )]
    NotMismatched(KekCheckState),
    #[error("{0} already exists; wait a second and run the reset again")]
    QuarantineExists(std::path::PathBuf),
    #[error(
        "{0} Local secret entries cannot be read, so it cannot be told which ones still \
         decrypt; fix their permissions or the disk first. Nothing was changed"
    )]
    UnreadableEntries(usize),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("secrets index error: {0}")]
    Index(String),
}

/// Recover a node whose KEK does not match the one that wrote its Local-scope
/// secrets (#6368), when the right KEK is lost. The node MUST be stopped: the
/// caller holds `db` open, which a running node's lock prevents.
///
/// Refuses unless [`kek_check::decide`] says Mismatch. Deletes nothing and
/// leaves every entry that still decrypts (under the KEK or a legacy cipher)
/// in place: each undecryptable blob, its `.snapshots/<id>` history, and an
/// undecryptable `.keys` registry are MOVED into
/// `secrets_dir/quarantine-<label>/<delegate>/`. `users/` is never touched.
/// Then every Local index row is pruned to the blobs still in the live
/// directory (so a re-run after a partial reset also cleans up), and the check
/// is recorded for `kek`. With the old KEK restored, moving the files back
/// recovers the data.
pub fn kek_reset(
    secrets_dir: &std::path::Path,
    db: &Storage,
    kek: &[u8; KEK_SIZE],
    secrets: &Secrets,
    label: &str,
) -> Result<KekResetReport, KekResetError> {
    let inspection = inspect_kek_check(secrets_dir, kek, secrets);
    if inspection.state != KekCheckState::Mismatch {
        return Err(KekResetError::NotMismatched(inspection.state));
    }
    // Every entry must be classified, or one left live could be under the old
    // KEK when the check is recorded for the new one.
    if let Some(c) = inspection.census
        && c.io_errors > 0
    {
        return Err(KekResetError::UnreadableEntries(c.io_errors));
    }
    let quarantine = secrets_dir.join(format!("{}{label}", kek_check::QUARANTINE_PREFIX));
    if quarantine.exists() {
        return Err(KekResetError::QuarantineExists(quarantine));
    }

    let legacy = legacy_ciphers(secrets);
    let (entries, _) = kek_check::local_entries(secrets_dir);
    let mut moved_delegates: HashSet<String> = HashSet::new();
    let mut moved = 0usize;
    for (delegate, path) in &entries {
        if classify_entry(kek, &legacy, delegate, path) != EntryClass::Undecryptable {
            continue;
        }
        let target = quarantine.join(delegate);
        if !quarantine.exists() {
            fs::create_dir(&quarantine)?;
            ensure_owner_only_dir(&quarantine)?;
        }
        fs::create_dir_all(&target)?;
        let Some(name) = path.file_name() else {
            continue;
        };
        // The snapshot history of an undecryptable secret is under the same
        // key; it goes with it, and BEFORE the blob. If a reset stops in
        // between, the blob is still live and undecryptable, so the node is
        // still in a mismatch and a re-run moves it; the other order could
        // leave the history live after the blob had gone, where later writes
        // would thin it.
        let snaps = secrets_dir
            .join(delegate)
            .join(crate::wasm_runtime::secret_snapshots::SNAPSHOTS_DIR)
            .join(name);
        if snaps.is_dir() {
            let snap_target = target.join(crate::wasm_runtime::secret_snapshots::SNAPSHOTS_DIR);
            fs::create_dir_all(&snap_target)?;
            fs::rename(&snaps, snap_target.join(name))?;
        }
        fs::rename(path, target.join(name))?;
        moved += 1;
        moved_delegates.insert(delegate.clone());
    }

    // Prune every Local index row to the blobs still in the live directory.
    // Derived from the disk, not from what this run moved, so it is idempotent
    // and also repairs a reset that stopped between the moves and here.
    let rows = db
        .load_all_secrets_index()
        .map_err(|e| KekResetError::Index(e.to_string()))?;
    let mut index_rows_changed = 0;
    for (delegate, hashes) in rows {
        let dir = secrets_dir.join(delegate.encode());
        let live: Vec<[u8; 32]> = hashes
            .iter()
            .copied()
            .filter(|h| {
                // Only a file that is definitely gone loses its row; any other
                // error (permissions) keeps it.
                let path = dir.join(
                    bs58::encode(h)
                        .with_alphabet(bs58::Alphabet::BITCOIN)
                        .into_string(),
                );
                !matches!(
                    fs::symlink_metadata(&path),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound
                )
            })
            .collect();
        if live.len() == hashes.len() {
            continue;
        }
        index_rows_changed += 1;
        let res = if live.is_empty() {
            db.remove_secrets_index(&delegate)
        } else {
            db.store_secrets_index(&delegate, &live)
        };
        res.map_err(|e| KekResetError::Index(e.to_string()))?;
    }

    kek_check::write_check(secrets_dir, kek)?;
    tracing::warn!(
        quarantine = %quarantine.display(),
        delegates = moved_delegates.len(),
        entries = moved,
        index_rows_changed,
        "KEK reset: moved Local-scope delegate secrets that do not decrypt aside and recorded \
         the current KEK"
    );
    Ok(KekResetReport {
        quarantine_dir: (moved > 0).then_some(quarantine),
        delegates: moved_delegates.len(),
        entries: moved,
        index_rows_changed,
    })
}

/// Changes refused under a KEK mismatch since process start (#6368).
static REFUSED_UNDER_KEK_MISMATCH: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Number of Local-scope secret changes refused under a KEK mismatch since
/// process start (#6368). Reported in `resource_utilization`.
pub fn refused_under_kek_mismatch() -> u64 {
    REFUSED_UNDER_KEK_MISMATCH.load(std::sync::atomic::Ordering::Relaxed)
}

/// Count a refusal and log it at ERROR for the 1st, 2nd, 4th, 8th, ... refusal,
/// so a delegate retrying in a loop cannot flood the log. Rate-limited by count,
/// not by a clock.
fn note_refused_under_kek_mismatch(delegate: &DelegateKey) {
    let total = REFUSED_UNDER_KEK_MISMATCH.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
    if !total.is_power_of_two() {
        return;
    }
    tracing::error!(
        delegate = %delegate.encode(),
        refused_total = total,
        "refused a delegate secret change: the node KEK does not match the one that wrote this \
         node's secrets. Restore the right KEK, or stop the node and run `freenet secrets \
         kek-reset`"
    );
}

/// Decrypt an on-disk secret blob, transparently supporting every
/// historical on-disk format freenet-core has written for delegate
/// secrets. Tries paths in order; later paths log progressively louder
/// warnings because they indicate the blob is overdue for a write-side
/// rewrite under the current key derivation:
///
/// 1. **Current** — New per-write-nonce format `[VERSION_V1][nonce][AEAD]`
///    decrypted with the delegate's own DEK (HKDF-derived from the node
///    KEK, or from `dek_secret` for [`SecretScope::User`]).
/// 2. **Cipher rotated / blob pre-#4143** — Legacy shared-nonce format
///    (raw `[AEAD]`) decrypted with that same DEK's `legacy_nonce` field.
/// 3. **Post-#4144 / pre-#4140 delegate_cipher file** — Same blob shape
///    as tier 2 but using the auto-persisted per-node cipher from
///    `SecretArgs::build` (the brief window where the node had a random
///    `delegate_cipher` file but no HKDF derivation yet). Each
///    `legacy_chain` entry is tried in order.
/// 4. **World-known migration path** — Last-resort decrypt with the
///    historical `LEGACY_DEFAULT_CIPHER` + `LEGACY_DEFAULT_NONCE` pair
///    (the stdlib constants removed in 0.8.0). Pre-#4143 nodes wrote
///    here when no `--cipher` flag was passed.
///
/// Ambiguity: a legacy blob's first byte is the first byte of AEAD
/// output (uniformly random), so 1/256 of legacy files start with
/// `VERSION_V1`. If the new-format parse fails AEAD validation we fall
/// through to the legacy paths. Each path is independent — failure of
/// one does not mask success of another.
fn decrypt_secret_blob(
    encryption: &Encryption,
    legacy_chain: &[&Encryption],
    legacy_migration: Option<&Encryption>,
    blob: &[u8],
    // Encoded secret id, for log context ONLY. Taken as `&str` (not
    // `&SecretsId`) so the by-hash export read path — which only ever
    // recovers the on-disk `bs58(hash)` name, never the `SecretsId`
    // pre-image — can share this exact decrypt logic. `get_secret`
    // passes `&key.encode()`, which is the same `bs58(hash)` string.
    key: &str,
) -> Result<Zeroizing<Vec<u8>>, SecretStoreError> {
    // Decryption strategy. The format + cipher have rotated three
    // times across the secrets-at-rest hardening sequence:
    //
    //   Tier 1 (`encryption`, the delegate's own derived DEK — since
    //   #4146 nothing client-supplied can appear here):
    //     - VERSION_V1 (`[0x01][nonce][AEAD]`) — today's writer
    //     - raw-AEAD with `encryption.legacy_nonce` — same cipher,
    //       pre-#4143 format (a delegate whose key hasn't rotated but
    //       whose oldest secret hasn't been overwritten since upgrade).
    //
    //   Tier 2 (`legacy_chain[..]`, e.g. the post-#4144 / pre-#4140
    //   auto-persisted `delegate_cipher` carried by `default_encryption`):
    //     - VERSIONED ONLY. Every release that wrote under these
    //       ciphers was already at the per-write-nonce format (post
    //       #4143), so raw-AEAD attempts would only burn cipher ops
    //       without ever matching a real blob.
    //
    //   Tier 3 (`legacy_migration`, the LEGACY_DEFAULT_* world-known
    //   constants):
    //     - BOTH formats. The #4143 release window emitted versioned
    //       blobs while default-configured nodes were still seeded
    //       from LEGACY_DEFAULT_CIPHER (per-write-nonce had landed but
    //       the auto-gen cipher hadn't yet); pre-#4143 default-config
    //       nodes emitted raw-AEAD under the same constants. Both are
    //       in the wild on upgraded operators' disks. Logged at WARN
    //       so operators see migration progress.
    if blob.first().copied() == Some(VERSION_V1) && blob.len() >= HEADER_LEN {
        let nonce = XNonce::from_slice(&blob[1..HEADER_LEN]);
        // Tier 1 versioned.
        if let Ok(pt) = encryption.cipher.decrypt(nonce, &blob[HEADER_LEN..]) {
            return Ok(Zeroizing::new(pt));
        }
        // Tier 2 versioned.
        for (idx, fallback) in legacy_chain.iter().enumerate() {
            if let Ok(pt) = fallback.cipher.decrypt(nonce, &blob[HEADER_LEN..]) {
                log_legacy_decrypt(key, idx + 1, false, "versioned");
                return Ok(Zeroizing::new(pt));
            }
        }
        // Tier 3 versioned. Required for #4143-era blobs written under
        // the world-known default cipher with the per-write nonce.
        if let Some(migration) = legacy_migration
            && let Ok(pt) = migration.cipher.decrypt(nonce, &blob[HEADER_LEN..])
        {
            log_legacy_decrypt(key, 1 + legacy_chain.len(), true, "versioned");
            return Ok(Zeroizing::new(pt));
        }
    }
    // Tier 1 raw-AEAD (cipher unchanged but format pre-dates #4143).
    if let Ok(pt) = encryption.cipher.decrypt(&encryption.legacy_nonce, blob) {
        tracing::debug!(
            key = %key,
            "Decrypted pre-#4143 raw-AEAD blob with the delegate's derived DEK; \
             will be migrated to per-write-nonce format on next write."
        );
        return Ok(Zeroizing::new(pt));
    }
    // Tier 3 raw-AEAD (world-known LEGACY_DEFAULT_* migration path,
    // pre-#4143 default-configured nodes).
    if let Some(migration) = legacy_migration
        && let Ok(pt) = migration.cipher.decrypt(&migration.legacy_nonce, blob)
    {
        log_legacy_decrypt(key, 1 + legacy_chain.len(), true, "raw-aead");
        return Ok(Zeroizing::new(pt));
    }
    Err(SecretStoreError::Encryption(
        // The error type is opaque; surface a generic AEAD failure.
        // Callers cannot tell which attempt failed last; the log lines
        // above record which fallback paths were reached.
        chacha20poly1305::Error,
    ))
}

/// Count a failed secret read whose blob is present. Not-found is absence,
/// not a failure, so it is never counted.
fn note_read_failure(
    delegate: &DelegateKey,
    blob_hash: impl FnOnce() -> String,
    e: &SecretStoreError,
) {
    let kind = match e {
        SecretStoreError::Encryption(_) => read_failures::FailureKind::Auth,
        SecretStoreError::IO(io) if io.kind() != std::io::ErrorKind::NotFound => {
            read_failures::FailureKind::Io
        }
        SecretStoreError::IO(_)
        | SecretStoreError::MissingCipher
        | SecretStoreError::MissingSecret(_)
        | SecretStoreError::SnapshotNotFound { .. }
        // A refused write (#6323), never produced by a read; the refusal has its
        // own counter.
        | SecretStoreError::ExistingBlobUnauthenticated(_)
        // A refused write (#6368), never produced by a read.
        | SecretStoreError::KekMismatch
        | SecretStoreError::QuotaExceeded { .. }
        | SecretStoreError::DelegateQuotaExceeded { .. } => return,
    };
    // Only now that a failure is being recorded is the hash worth computing.
    read_failures::record_failure(&delegate.to_string(), &blob_hash(), kind);
}

fn log_legacy_decrypt(key: &str, idx: usize, is_migration: bool, format: &str) {
    if is_migration {
        tracing::warn!(
            key = %key,
            chain_idx = idx,
            format = format,
            "Decrypted secret blob via the legacy-default-cipher migration fallback; \
             this file pre-dates PR #4143. Will be re-encrypted under the current \
             derived DEK on next write."
        );
    } else {
        tracing::info!(
            key = %key,
            chain_idx = idx,
            format = format,
            "Decrypted secret blob via a legacy fallback cipher; will be re-encrypted \
             under the current derived DEK on next write."
        );
    }
}

#[cfg(test)]
mod test {
    use super::*;
    // The quota tests match on the inner runtime error to confirm a
    // `QuotaExceeded` survives the `SecretStoreError -> RuntimeInnerError`
    // conversion (the variant `native_api::set_secret` maps to
    // ERR_STORAGE_FAILED).
    use crate::wasm_runtime::RuntimeInnerError;
    use crate::wasm_runtime::secret_snapshots::{RetentionBucket, RetentionPolicy};
    use aes_gcm::KeyInit;
    use std::time::Duration;
    // Items moved to sibling submodules — pulled in explicitly since
    // `use super::*` only covers items defined in store.rs, not imported ones.
    use super::super::quota::{
        DEFAULT_PER_USER_INACTIVE_TTL_SECS, quota_reset_user_for_test, quota_tracked_total_for_test,
    };
    use super::super::sweep::{
        // Private helpers exposed pub(super) for this test module
        LAST_SEEN_FILE,
        SWEEP_PERMISSION_MAX_AGE,
        SweepOutcome,
        enumerate_marked_users,
        read_user_last_seen,
        reclaim_inactive_users,
        reclaim_user,
        should_spawn_inactive_user_sweep,
        spawn_inactive_user_sweep,
        stamp_user_last_seen,
        sweep_permission,
        user_activity_dir,
        wall_clock_unix_secs,
    };
    use super::super::user::{user_dek_secret, user_id};

    /// Shared web-app origin used by the `migrate_secrets` H1 same-origin-gate
    /// tests below (#4117). A predecessor must have this recorded as its
    /// FIRST-registration origin (via
    /// [`SecretsStore::record_delegate_registration_origin`]) before a
    /// `migrate_secrets(..., Some(TEST_ORIGIN))` call is allowed to copy its
    /// secrets forward.
    const TEST_ORIGIN: [u8; 32] = [0x11u8; 32];

    async fn create_test_db(path: &std::path::Path) -> Storage {
        Storage::new(path).await.expect("failed to create test db")
    }

    fn fresh_cipher() -> (XChaCha20Poly1305, XNonce) {
        let cipher = XChaCha20Poly1305::new(&XChaCha20Poly1305::generate_key(&mut OsRng));
        let nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);
        (cipher, nonce)
    }

    #[tokio::test]
    async fn store_and_load() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;

        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;

        let delegate = Delegate::from((&vec![0, 1, 2].into(), &vec![].into()));

        let (cipher, nonce) = fresh_cipher();
        let secret_id = SecretsId::new(vec![0, 1, 2]);
        let text = vec![0, 1, 2];

        store.register_delegate(delegate.key().clone(), cipher, nonce)?;
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(text),
        )?;
        let f = store.get_secret(delegate.key(), &secret_id, SecretScope::Local);

        assert!(f.is_ok());
        // Clean up after test
        let _cleanup = std::fs::remove_dir_all(&secrets_dir);
        Ok(())
    }

    // ===== #4355: key enumeration (list_secret_keys) =====

    /// A fresh store with nothing written enumerates to an empty list, and an
    /// arbitrary prefix on an empty store is also empty (no registry file).
    #[tokio::test]
    async fn list_secret_keys_empty_store() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let store = SecretsStore::new(secrets_dir, Default::default(), db)?;
        let delegate = Delegate::from((&vec![7].into(), &vec![].into()));

        assert!(
            store
                .list_secret_keys(delegate.key(), SecretScope::Local, b"")
                .expect("enumerate keys")
                .is_empty()
        );
        assert!(
            store
                .list_secret_keys(delegate.key(), SecretScope::Local, b"room:")
                .expect("enumerate keys")
                .is_empty()
        );
        Ok(())
    }

    /// Stored raw keys are returned verbatim (not their hashes), survive a
    /// remove, and prefix filtering selects the right subset.
    #[tokio::test]
    async fn list_secret_keys_enumerates_and_filters() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir, Default::default(), db)?;
        let delegate = Delegate::from((&vec![8].into(), &vec![].into()));

        let keys: Vec<Vec<u8>> = vec![
            b"room:alice".to_vec(),
            b"room:bob".to_vec(),
            b"private_key".to_vec(),
        ];
        for k in &keys {
            store.store_secret(
                delegate.key(),
                &SecretsId::new(k.clone()),
                SecretScope::Local,
                Zeroizing::new(b"v".to_vec()),
            )?;
        }

        // All keys returned, as RAW bytes, deduped, order-independent.
        let mut all = store
            .list_secret_keys(delegate.key(), SecretScope::Local, b"")
            .expect("enumerate keys");
        all.sort();
        let mut expected = keys.clone();
        expected.sort();
        assert_eq!(all, expected);

        // Prefix filter selects only the room:* family.
        let mut rooms = store
            .list_secret_keys(delegate.key(), SecretScope::Local, b"room:")
            .expect("enumerate keys");
        rooms.sort();
        assert_eq!(rooms, vec![b"room:alice".to_vec(), b"room:bob".to_vec()]);

        // A prefix that matches nothing yields empty.
        assert!(
            store
                .list_secret_keys(delegate.key(), SecretScope::Local, b"nope")
                .expect("enumerate keys")
                .is_empty()
        );

        // Re-storing an existing key does not duplicate it in the registry.
        store.store_secret(
            delegate.key(),
            &SecretsId::new(b"room:alice".to_vec()),
            SecretScope::Local,
            Zeroizing::new(b"v2".to_vec()),
        )?;
        assert_eq!(
            store
                .list_secret_keys(delegate.key(), SecretScope::Local, b"room:")
                .expect("enumerate keys")
                .len(),
            2
        );

        // Removal drops the key from enumeration.
        store.remove_secret(
            delegate.key(),
            &SecretsId::new(b"room:alice".to_vec()),
            SecretScope::Local,
        )?;
        let rooms_after = store
            .list_secret_keys(delegate.key(), SecretScope::Local, b"room:")
            .expect("enumerate keys");
        assert_eq!(rooms_after, vec![b"room:bob".to_vec()]);
        Ok(())
    }

    /// The enumeration registry is per-scope: a Local key is not visible to a
    /// user scope and vice-versa, mirroring the value isolation.
    #[tokio::test]
    async fn list_secret_keys_scope_isolation() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir, Default::default(), db)?;
        let delegate = Delegate::from((&vec![9].into(), &vec![].into()));

        let alice = UserId::new([0xAA; 32]);
        let alice_dek = user_dek(0xA1);

        store.store_secret(
            delegate.key(),
            &SecretsId::new(b"local-only".to_vec()),
            SecretScope::Local,
            Zeroizing::new(b"v".to_vec()),
        )?;
        store.store_secret(
            delegate.key(),
            &SecretsId::new(b"user-only".to_vec()),
            SecretScope::User {
                id: &alice,
                dek_secret: &alice_dek,
            },
            Zeroizing::new(b"v".to_vec()),
        )?;

        assert_eq!(
            store
                .list_secret_keys(delegate.key(), SecretScope::Local, b"")
                .expect("enumerate keys"),
            vec![b"local-only".to_vec()]
        );
        assert_eq!(
            store
                .list_secret_keys(
                    delegate.key(),
                    SecretScope::User {
                        id: &alice,
                        dek_secret: &alice_dek,
                    },
                    b"",
                )
                .expect("enumerate keys"),
            vec![b"user-only".to_vec()]
        );
        Ok(())
    }

    /// Overwriting a key while the registry is full is guest-triggerable on
    /// every call, so its warning is throttled (powers of two), not per call.
    #[tokio::test]
    async fn registry_full_warning_is_throttled() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir, Default::default(), db)?;
        store.set_max_registered_keys_per_scope(1);
        let delegate = Delegate::from((&vec![11].into(), &vec![].into()));
        let mut put = |name: &[u8]| {
            store.store_secret(
                delegate.key(),
                &SecretsId::new(name.to_vec()),
                SecretScope::Local,
                Zeroizing::new(b"v".to_vec()),
            )
        };
        put(b"first")?;
        let (logs, guard) = crate::util::test_log_capture::install();
        for _ in 0..100 {
            put(b"overflow")?;
        }
        drop(guard);
        let n = logs
            .lock()
            .unwrap()
            .iter()
            .filter(|l| l.contains("key enumeration registry at capacity"))
            .count();
        assert!(n <= 7, "{n} warnings for 100 overwrites");
        Ok(())
    }

    /// At capacity, additional distinct keys are still stored as readable
    /// secrets but are NOT added to the enumeration registry, so the list is a
    /// bounded, truncated view (the #3798 amplification bound).
    #[tokio::test]
    async fn list_secret_keys_at_cap() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir, Default::default(), db)?;
        store.set_max_registered_keys_per_scope(3);
        let delegate = Delegate::from((&vec![10].into(), &vec![].into()));

        // Fill exactly to the (test-shrunk) cap.
        for i in 0..3 {
            store.store_secret(
                delegate.key(),
                &SecretsId::new(format!("k{i}").into_bytes()),
                SecretScope::Local,
                Zeroizing::new(b"v".to_vec()),
            )?;
        }
        assert_eq!(
            store
                .list_secret_keys(delegate.key(), SecretScope::Local, b"")
                .expect("enumerate keys")
                .len(),
            3
        );

        // One more distinct key: stored + readable, but not enumerable.
        let overflow = SecretsId::new(b"overflow".to_vec());
        store.store_secret(
            delegate.key(),
            &overflow,
            SecretScope::Local,
            Zeroizing::new(b"v".to_vec()),
        )?;
        assert!(
            store
                .get_secret(delegate.key(), &overflow, SecretScope::Local)
                .is_ok(),
            "overflow secret value must still be stored and readable"
        );
        let listed = store
            .list_secret_keys(delegate.key(), SecretScope::Local, b"")
            .expect("enumerate keys");
        assert_eq!(listed.len(), 3, "registry stays bounded at cap");
        assert!(
            !listed.iter().any(|k| k.as_slice() == b"overflow"),
            "over-cap key must not appear in enumeration"
        );
        Ok(())
    }

    /// The registry survives a restart: a new SecretsStore over the same dir
    /// enumerates the previously-stored keys (decrypted from disk).
    #[tokio::test]
    async fn list_secret_keys_persist_across_restart() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let delegate = Delegate::from((&vec![11].into(), &vec![].into()));

        {
            let db = create_test_db(temp_dir.path()).await;
            let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
            store.store_secret(
                delegate.key(),
                &SecretsId::new(b"room:carol".to_vec()),
                SecretScope::Local,
                Zeroizing::new(b"v".to_vec()),
            )?;
        }
        // Reopen.
        let db = create_test_db(temp_dir.path()).await;
        let store = SecretsStore::new(secrets_dir, Default::default(), db)?;
        assert_eq!(
            store
                .list_secret_keys(delegate.key(), SecretScope::Local, b"")
                .expect("enumerate keys"),
            vec![b"room:carol".to_vec()]
        );
        Ok(())
    }

    /// Regression for the registry tmp-path nit: the registry file is the
    /// dotfile `.keys`, which is all-stem with no extension, so the old
    /// `path.with_extension("keys.tmp")` produced `.keys.keys.tmp` — a tmp
    /// file with the wrong name (and, on a write error, a stray file under a
    /// name the cleanup path didn't expect). After a successful registry
    /// write the scope dir must contain exactly the active `.keys` file and
    /// NO `.keys`-derived tmp sibling (neither `.keys.tmp` nor the buggy
    /// `.keys.keys.tmp`).
    #[tokio::test]
    async fn key_registry_tmp_path_is_correct() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
        let delegate = Delegate::from((&vec![12].into(), &vec![].into()));

        store.store_secret(
            delegate.key(),
            &SecretsId::new(b"room:dave".to_vec()),
            SecretScope::Local,
            Zeroizing::new(b"v".to_vec()),
        )?;

        let scope_dir = secrets_dir.join(delegate.key().encode());
        let names: Vec<String> = std::fs::read_dir(&scope_dir)?
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();

        // The registry landed under exactly the dotfile name.
        assert!(
            names.iter().any(|n| n == KEY_REGISTRY_FILE),
            "expected active registry file {KEY_REGISTRY_FILE:?}, dir held {names:?}"
        );
        // The rename consumed the tmp file; neither the correct tmp name nor
        // the buggy double-stem name may survive.
        assert!(
            !names.iter().any(|n| n == ".keys.tmp"),
            "stray .keys.tmp left behind: {names:?}"
        );
        assert!(
            !names.iter().any(|n| n == ".keys.keys.tmp"),
            "buggy .keys.keys.tmp tmp name produced: {names:?}"
        );

        // And the registry is still functional after the corrected write.
        assert_eq!(
            store
                .list_secret_keys(delegate.key(), SecretScope::Local, b"")
                .expect("enumerate keys"),
            vec![b"room:dave".to_vec()]
        );
        Ok(())
    }

    /// M1 regression (data-integrity, fail-safe): a present-but-UNDECRYPTABLE
    /// `.keys` registry must NOT cause the next `store_secret` to shrink the
    /// enumerable key set. The pre-fix `read_key_registry` returned an empty
    /// list on a decrypt failure, so `register_key` rewrote the registry from
    /// empty and permanently dropped every previously-registered key. The fix
    /// makes the read tri-state (`Err` on unreadable) and has `register_key`
    /// ABORT the update, leaving the on-disk registry intact. Critically, the
    /// underlying secret VALUE write MUST still succeed regardless.
    #[tokio::test]
    async fn corrupt_registry_does_not_shrink_enumerable_set()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir, Default::default(), db)?;
        let delegate = Delegate::from((&vec![13].into(), &vec![].into()));

        // Two valid registered keys.
        for k in [b"room:alice".as_slice(), b"room:bob".as_slice()] {
            store.store_secret(
                delegate.key(),
                &SecretsId::new(k.to_vec()),
                SecretScope::Local,
                Zeroizing::new(b"v".to_vec()),
            )?;
        }
        assert_eq!(
            store
                .list_secret_keys(delegate.key(), SecretScope::Local, b"")
                .expect("enumerate keys")
                .len(),
            2,
            "precondition: two keys registered"
        );

        // Corrupt the on-disk registry: keep a well-formed VERSION_V1 header +
        // 24-byte nonce so the read reaches the AEAD step, but a bogus 32-byte
        // ciphertext that cannot decrypt under the scope DEK. (Same template as
        // `corrupt_versioned_blob_errors_cleanly`.)
        let reg_path = store.key_registry_path(delegate.key(), &SecretScope::Local);
        let mut bogus = vec![VERSION_V1];
        bogus.extend_from_slice(&[0u8; 24]);
        bogus.extend_from_slice(&[0xAB; 32]);
        std::fs::write(&reg_path, &bogus)?;

        // Now store a NEW secret. Its VALUE must commit, and the corrupt
        // registry must NOT be overwritten from empty.
        let new_key = SecretsId::new(b"room:carol".to_vec());
        store.store_secret(
            delegate.key(),
            &new_key,
            SecretScope::Local,
            Zeroizing::new(b"v-new".to_vec()),
        )?;

        // VALUE write succeeded: the new secret reads back.
        assert_eq!(
            store
                .get_secret(delegate.key(), &new_key, SecretScope::Local)?
                .to_vec(),
            b"v-new".to_vec(),
            "secret VALUE write must succeed even when the registry is corrupt"
        );

        // Fail-safe: the corrupt registry was left intact (NOT rewritten from
        // empty), so the on-disk bytes are byte-for-byte the bogus blob and the
        // prior keys are not destroyed by a single-key overwrite.
        let on_disk = std::fs::read(&reg_path)?;
        assert_eq!(
            on_disk, bogus,
            "corrupt registry must be preserved untouched, not overwritten from empty"
        );

        // Enumeration is best-effort and returns empty while the blob is
        // unreadable — but it did NOT shrink the persisted set. Repairing the
        // blob (here, replacing it with a fresh write of the two original keys)
        // restores full enumeration, proving no permanent loss occurred.
        store.remove_secret(
            delegate.key(),
            &SecretsId::new(b"room:alice".to_vec()),
            SecretScope::Local,
        )?;
        // `remove_secret`'s deregister also refuses to touch the corrupt blob.
        assert_eq!(
            std::fs::read(&reg_path)?,
            bogus,
            "deregister must also leave the corrupt registry intact"
        );
        Ok(())
    }

    /// #5857: enumeration must not report a registry it could not READ as an
    /// empty set. A delegate that rediscovers its rooms through
    /// `list_secret_keys` would otherwise conclude it holds none. The failure
    /// is injected with a directory at the registry path (`EISDIR`, the same
    /// for root and non-root). A registry that reads but is corrupt keeps its
    /// historical empty answer (#6323).
    #[tokio::test]
    async fn list_secret_keys_surfaces_io_failure_but_not_corruption()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir, Default::default(), db)?;
        let delegate = Delegate::from((&vec![14].into(), &vec![].into()));
        store.store_secret(
            delegate.key(),
            &SecretsId::new(b"room:alice".to_vec()),
            SecretScope::Local,
            Zeroizing::new(b"v".to_vec()),
        )?;
        assert_eq!(
            store
                .list_secret_keys(delegate.key(), SecretScope::Local, b"")?
                .len(),
            1,
            "precondition: one key registered"
        );

        let reg_path = store.key_registry_path(delegate.key(), &SecretScope::Local);
        let good = std::fs::read(&reg_path)?;

        // Corrupt but readable: still enumerates as empty.
        let mut bogus = vec![VERSION_V1];
        bogus.extend_from_slice(&[0u8; 24]);
        bogus.extend_from_slice(&[0xAB; 32]);
        std::fs::write(&reg_path, &bogus)?;
        assert!(
            store
                .list_secret_keys(delegate.key(), SecretScope::Local, b"")?
                .is_empty(),
            "a corrupt registry keeps its historical empty answer (#6323)"
        );

        // Unreadable: an error, not an empty list.
        std::fs::remove_file(&reg_path)?;
        std::fs::create_dir(&reg_path)?;
        let err = store
            .list_secret_keys(delegate.key(), SecretScope::Local, b"")
            .expect_err("an unreadable registry must not enumerate as empty");
        assert_ne!(err.kind(), std::io::ErrorKind::NotFound);
        assert_ne!(err.kind(), std::io::ErrorKind::InvalidData);

        // Recovers once readable again; nothing was lost.
        std::fs::remove_dir(&reg_path)?;
        std::fs::write(&reg_path, &good)?;
        assert_eq!(
            store
                .list_secret_keys(delegate.key(), SecretScope::Local, b"")?
                .len(),
            1
        );
        Ok(())
    }

    /// M1 sibling (transient IO): a registry whose file is present but cannot
    /// be opened/read (here simulated by removing read permission) must NOT be
    /// overwritten from empty by the next register, and the value write still
    /// succeeds. On platforms where chmod 0 still allows the owner to read
    /// (some CI containers run as root), this falls back to asserting the
    /// decrypt-fail fail-safe already covered above is the load-bearing guard.
    #[cfg(unix)]
    #[tokio::test]
    async fn unreadable_registry_does_not_shrink_enumerable_set()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::os::unix::fs::PermissionsExt;

        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir, Default::default(), db)?;
        let delegate = Delegate::from((&vec![14].into(), &vec![].into()));

        for k in [b"room:alice".as_slice(), b"room:bob".as_slice()] {
            store.store_secret(
                delegate.key(),
                &SecretsId::new(k.to_vec()),
                SecretScope::Local,
                Zeroizing::new(b"v".to_vec()),
            )?;
        }
        let reg_path = store.key_registry_path(delegate.key(), &SecretScope::Local);
        let original = std::fs::read(&reg_path)?;

        // Make the registry file unreadable to provoke a non-NotFound IO error
        // on the next read.
        std::fs::set_permissions(&reg_path, std::fs::Permissions::from_mode(0o000))?;
        let reads_as_eacces = std::fs::read(&reg_path).is_err();

        let new_key = SecretsId::new(b"room:carol".to_vec());
        store.store_secret(
            delegate.key(),
            &new_key,
            SecretScope::Local,
            Zeroizing::new(b"v-new".to_vec()),
        )?;

        // Restore permissions so we can inspect + clean up.
        std::fs::set_permissions(&reg_path, std::fs::Permissions::from_mode(0o600))?;

        // VALUE write succeeded regardless.
        assert_eq!(
            store
                .get_secret(delegate.key(), &new_key, SecretScope::Local)?
                .to_vec(),
            b"v-new".to_vec(),
        );

        if reads_as_eacces {
            // Fail-safe path exercised: registry left byte-for-byte intact.
            assert_eq!(
                std::fs::read(&reg_path)?,
                original,
                "unreadable registry must be preserved, not overwritten from empty"
            );
            // Once readable again, the two original keys are still enumerable
            // (carol's registration was aborted during the unreadable window,
            // which is the intended fail-safe — its VALUE is stored regardless,
            // and a later store under a readable registry would re-register it).
            let listed = store
                .list_secret_keys(delegate.key(), SecretScope::Local, b"")
                .expect("enumerate keys");
            assert!(
                listed.len() >= 2,
                "original keys must survive a transient read error, got {listed:?}"
            );
        }
        Ok(())
    }

    /// User-scope analogue of `list_secret_keys_persist_across_restart`: the
    /// User-scope registry is encrypted under `derive_user_dek` (the
    /// higher-risk DEK path), so verify it decrypts from disk after a restart.
    #[tokio::test]
    async fn list_secret_keys_user_scope_persist_across_restart()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let delegate = Delegate::from((&vec![15].into(), &vec![].into()));
        let alice = UserId::new([0xBB; 32]);
        let alice_dek = user_dek(0xC2);

        {
            let db = create_test_db(temp_dir.path()).await;
            let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
            store.store_secret(
                delegate.key(),
                &SecretsId::new(b"room:erin".to_vec()),
                SecretScope::User {
                    id: &alice,
                    dek_secret: &alice_dek,
                },
                Zeroizing::new(b"v".to_vec()),
            )?;
        }
        // Reopen and enumerate under the same User scope.
        let db = create_test_db(temp_dir.path()).await;
        let store = SecretsStore::new(secrets_dir, Default::default(), db)?;
        assert_eq!(
            store
                .list_secret_keys(
                    delegate.key(),
                    SecretScope::User {
                        id: &alice,
                        dek_secret: &alice_dek,
                    },
                    b"",
                )
                .expect("enumerate keys"),
            vec![b"room:erin".to_vec()]
        );
        Ok(())
    }

    /// Regression: writing a secret twice should leave a snapshot of the
    /// prior value behind. The active path holds the new ciphertext; the
    /// snapshot directory holds a decryptable copy of the prior ciphertext.
    #[tokio::test]
    async fn second_write_snapshots_prior_value() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;

        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;

        let delegate = Delegate::from((&vec![1].into(), &vec![].into()));
        let (cipher, nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), cipher, nonce)?;
        let secret_id = SecretsId::new(vec![42]);

        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"v1".to_vec()),
        )?;
        // Sleep 2ms to guarantee a distinct epoch-millis stamp on the snapshot.
        // Sleep enough to guarantee a distinct epoch-millis stamp on the
        // snapshot even on virtualized CI runners with coarse clocks.
        // A test that lands two writes in the same millisecond would
        // exercise the collision-suffix branch instead, which has its own
        // test in the secret_snapshots module.
        std::thread::sleep(Duration::from_millis(5));
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"v2".to_vec()),
        )?;

        // Active value is the latest write.
        assert_eq!(
            store
                .get_secret(delegate.key(), &secret_id, SecretScope::Local)?
                .to_vec(),
            b"v2".to_vec()
        );

        // Exactly one snapshot exists, holding the prior ciphertext.
        let snap_dir = secrets_dir
            .join(delegate.key().encode())
            .join(".snapshots")
            .join(secret_id.encode());
        let entries: Vec<_> = std::fs::read_dir(&snap_dir)?.flatten().collect();
        assert_eq!(
            entries.len(),
            1,
            "expected exactly one snapshot, got {entries:?}"
        );

        // The snapshot is decryptable by the same cipher and yields the prior
        // plaintext, proving snapshots aren't just opaque junk on disk.
        let blob = std::fs::read(entries[0].path())?;
        let encryption = store
            .ciphers
            .get(delegate.key())
            .expect("cipher registered");
        let plaintext = decrypt_secret_blob(encryption, &[], None, &blob, &secret_id.encode())
            .expect("snapshot blob should decrypt with the delegate's derived DEK");
        assert_eq!(plaintext.to_vec(), b"v1".to_vec());
        Ok(())
    }

    /// Burst writes within a single retention slot collapse to a small
    /// number of snapshots — the policy must bound disk usage.
    #[tokio::test]
    async fn burst_writes_are_thinned() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;

        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;

        // Tight policy: keep 3 most-recent, plus one per minute (max 1
        // bucket) — i.e. up to 4 snapshots total.
        store.set_retention_policy(RetentionPolicy {
            keep_last: 3,
            buckets: vec![RetentionBucket {
                interval: Duration::from_secs(60),
                max_count: 1,
            }],
            max_age: None,
            max_total_bytes: None,
        });

        let delegate = Delegate::from((&vec![2].into(), &vec![].into()));
        let (cipher, nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), cipher, nonce)?;
        let secret_id = SecretsId::new(vec![7]);

        for i in 0u32..50 {
            store.store_secret(
                delegate.key(),
                &secret_id,
                SecretScope::Local,
                Zeroizing::new(i.to_le_bytes().to_vec()),
            )?;
            // Force distinct epoch-millis stamps so the snapshot files don't
            // collide and the count actually reflects the policy.
            // Sleep enough to guarantee a distinct epoch-millis stamp on the
            // snapshot even on virtualized CI runners with coarse clocks.
            // A test that lands two writes in the same millisecond would
            // exercise the collision-suffix branch instead, which has its own
            // test in the secret_snapshots module.
            std::thread::sleep(Duration::from_millis(5));
        }

        let snap_dir = secrets_dir
            .join(delegate.key().encode())
            .join(".snapshots")
            .join(secret_id.encode());
        let count = std::fs::read_dir(&snap_dir)?.count();
        assert!(
            count <= 4,
            "tight policy should bound snapshot count to <=4; got {count}"
        );
        // We should have at least keep_last - 1 = 2 (after 50 writes there's
        // always strictly more than `keep_last` snapshots in flight).
        assert!(count >= 2, "expected snapshots to be retained; got {count}");
        Ok(())
    }

    /// Regression for the previous remove_secret index leak: after removal,
    /// the ReDb secrets index and the in-memory map must no longer claim
    /// the secret exists, and the snapshot history must be gone.
    #[tokio::test]
    async fn remove_secret_clears_index_and_snapshots() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;

        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;

        let delegate = Delegate::from((&vec![3].into(), &vec![].into()));
        let (cipher, nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), cipher, nonce)?;
        let secret_id = SecretsId::new(vec![9]);

        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"a".to_vec()),
        )?;
        // Sleep enough to guarantee a distinct epoch-millis stamp on the
        // snapshot even on virtualized CI runners with coarse clocks.
        // A test that lands two writes in the same millisecond would
        // exercise the collision-suffix branch instead, which has its own
        // test in the secret_snapshots module.
        std::thread::sleep(Duration::from_millis(5));
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"b".to_vec()),
        )?;

        // Pre-conditions: index has the key, snapshot dir is populated.
        let secret_hash = *secret_id.hash();
        let pre_index = store
            .db
            .get_secrets_index(delegate.key())
            .expect("index lookup")
            .unwrap_or_default();
        assert!(
            pre_index.contains(&secret_hash),
            "index should contain the secret before removal"
        );
        let snap_dir = secrets_dir
            .join(delegate.key().encode())
            .join(".snapshots")
            .join(secret_id.encode());
        assert!(
            snap_dir.exists(),
            "snapshot dir should exist before removal"
        );

        store.remove_secret(delegate.key(), &secret_id, SecretScope::Local)?;

        // Post-conditions: index entry gone in BOTH ReDb and the in-memory
        // map, file gone, snapshot dir gone.
        let post_index = store
            .db
            .get_secrets_index(delegate.key())
            .expect("index lookup")
            .unwrap_or_default();
        assert!(
            !post_index.contains(&secret_hash),
            "ReDb index still contains removed secret hash"
        );
        let in_mem = store
            .key_to_secret_part
            .get(delegate.key())
            .map(|e| e.value().contains(&secret_hash))
            .unwrap_or(false);
        assert!(!in_mem, "in-memory map still contains removed secret hash");

        assert!(
            !snap_dir.exists(),
            "snapshot dir should be deleted with the secret"
        );
        assert!(matches!(
            store.get_secret(delegate.key(), &secret_id, SecretScope::Local),
            Err(SecretStoreError::MissingSecret(_))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn remove_secret_drops_empty_index_map_entries_for_local_and_user_scopes()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-empty-drop");
        std::fs::create_dir_all(&secrets_dir)?;

        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db.clone())?;

        let delegate = Delegate::from((&vec![77].into(), &vec![].into()));
        let (cipher, nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), cipher, nonce)?;

        let secret_id = SecretsId::new(vec![19]);
        let secret_id_2 = SecretsId::new(vec![20]);
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"local-val-1".to_vec()),
        )?;
        store.store_secret(
            delegate.key(),
            &secret_id_2,
            SecretScope::Local,
            Zeroizing::new(b"local-val-2".to_vec()),
        )?;
        assert!(store.key_to_secret_part.contains_key(delegate.key()));
        // Removing one of two local secrets must keep the remaining secret indexed.
        store.remove_secret(delegate.key(), &secret_id, SecretScope::Local)?;
        assert_eq!(
            store.key_to_secret_part.get(delegate.key()).map(|e| e
                .value()
                .iter()
                .copied()
                .collect::<Vec<_>>()),
            Some(vec![*secret_id_2.hash()]),
            "removing one of two local secrets must retain the remaining secret in memory"
        );
        assert_eq!(
            store.db.get_secrets_index(delegate.key())?,
            Some(vec![*secret_id_2.hash()]),
            "removing one of two local secrets must retain the remaining secret in ReDb"
        );
        // Removing the last local secret must delete both the map entry and the ReDb row.
        store.remove_secret(delegate.key(), &secret_id_2, SecretScope::Local)?;
        assert!(
            !store.key_to_secret_part.contains_key(delegate.key()),
            "removing the last local secret must remove the map entry rather than keeping an empty HashSet"
        );
        assert!(
            store.db.get_secrets_index(delegate.key())?.is_none(),
            "removing the last local secret must remove the ReDb index row"
        );

        let user_id = UserId::new([0x5Au8; 32]);
        let dek = Zeroizing::new([0x3Cu8; 32]);
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::User {
                id: &user_id,
                dek_secret: &dek,
            },
            Zeroizing::new(b"user-val-1".to_vec()),
        )?;
        store.store_secret(
            delegate.key(),
            &secret_id_2,
            SecretScope::User {
                id: &user_id,
                dek_secret: &dek,
            },
            Zeroizing::new(b"user-val-2".to_vec()),
        )?;
        // Removing one of two user secrets must keep the remaining secret indexed.
        store.remove_secret(
            delegate.key(),
            &secret_id,
            SecretScope::User {
                id: &user_id,
                dek_secret: &dek,
            },
        )?;
        assert_eq!(
            store
                .db
                .get_user_secrets_index(delegate.key(), user_id.as_bytes())?,
            Some(vec![*secret_id_2.hash()]),
            "removing one of two user secrets must retain the remaining secret in ReDb"
        );
        // Removing the last user secret must delete the ReDb row.
        store.remove_secret(
            delegate.key(),
            &secret_id_2,
            SecretScope::User {
                id: &user_id,
                dek_secret: &dek,
            },
        )?;
        assert!(
            store
                .db
                .get_user_secrets_index(delegate.key(), user_id.as_bytes())?
                .is_none(),
            "removing the last user secret must remove the ReDb user index row"
        );

        // Pre-existing empty rows on disk (from older versions) must also read as no secrets.
        let legacy_delegate = Delegate::from((&vec![78].into(), &vec![].into()));
        db.store_secrets_index(legacy_delegate.key(), &[])?;
        db.store_user_secrets_index(legacy_delegate.key(), user_id.as_bytes(), &[])?;

        let reopened = SecretsStore::new(secrets_dir, Default::default(), db)?;
        assert!(
            !reopened.key_to_secret_part.contains_key(delegate.key()),
            "reopened SecretsStore must not hydrate removed local index rows"
        );
        assert!(
            !reopened
                .key_to_secret_part
                .contains_key(legacy_delegate.key()),
            "reopened SecretsStore must skip legacy empty local index rows"
        );
        assert!(
            reopened
                .user_index(legacy_delegate.key(), &user_id)?
                .is_empty(),
            "a legacy empty user index row must read as no secrets"
        );
        Ok(())
    }

    /// Removing a never-written secret must be a no-op success and must
    /// leave the index in a sane state (empty, not containing a phantom).
    #[tokio::test]
    async fn remove_nonexistent_secret_is_noop() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;

        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
        let delegate = Delegate::from((&vec![4].into(), &vec![].into()));
        let (cipher, nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), cipher, nonce)?;
        let secret_id = SecretsId::new(vec![11]);

        store.remove_secret(delegate.key(), &secret_id, SecretScope::Local)?;

        let post_index = store
            .db
            .get_secrets_index(delegate.key())
            .expect("index lookup")
            .unwrap_or_default();
        assert!(post_index.is_empty());
        Ok(())
    }

    /// Disabling snapshots via `set_snapshots_enabled(false)` must skip
    /// both the snapshot-on-write and the post-write thinning paths so
    /// no `.snapshots/` directory is ever created.
    #[tokio::test]
    async fn disabled_flag_suppresses_snapshots() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;

        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
        store.set_snapshots_enabled(false);

        let delegate = Delegate::from((&vec![6].into(), &vec![].into()));
        let (cipher, nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), cipher, nonce)?;
        let secret_id = SecretsId::new(vec![14]);

        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"a".to_vec()),
        )?;
        std::thread::sleep(Duration::from_millis(5));
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"b".to_vec()),
        )?;

        let snap_dir = secrets_dir
            .join(delegate.key().encode())
            .join(".snapshots")
            .join(secret_id.encode());
        assert!(
            !snap_dir.exists(),
            "no snapshot dir should be created when snapshots are disabled"
        );
        // Active path still holds the latest write.
        assert_eq!(
            store
                .get_secret(delegate.key(), &secret_id, SecretScope::Local)?
                .to_vec(),
            b"b".to_vec()
        );
        Ok(())
    }

    /// Two delegates using the same `SecretsId` must keep their snapshot
    /// histories disjoint — pin that the snapshot dir is rooted at the
    /// per-delegate path, not at `base_path`.
    #[tokio::test]
    async fn delegates_have_disjoint_snapshot_histories() -> Result<(), Box<dyn std::error::Error>>
    {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;

        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;

        let delegate_a = Delegate::from((&vec![10].into(), &vec![].into()));
        let delegate_b = Delegate::from((&vec![11].into(), &vec![].into()));
        let (ca, na) = fresh_cipher();
        let (cb, nb) = fresh_cipher();
        store.register_delegate(delegate_a.key().clone(), ca, na)?;
        store.register_delegate(delegate_b.key().clone(), cb, nb)?;
        let shared_id = SecretsId::new(vec![99]);

        // Two writes per delegate against the same SecretsId.
        for value in [&b"a1"[..], &b"a2"[..]] {
            store.store_secret(
                delegate_a.key(),
                &shared_id,
                SecretScope::Local,
                Zeroizing::new(value.to_vec()),
            )?;
            std::thread::sleep(Duration::from_millis(5));
        }
        for value in [&b"b1"[..], &b"b2"[..]] {
            store.store_secret(
                delegate_b.key(),
                &shared_id,
                SecretScope::Local,
                Zeroizing::new(value.to_vec()),
            )?;
            std::thread::sleep(Duration::from_millis(5));
        }

        let snap_a = secrets_dir
            .join(delegate_a.key().encode())
            .join(".snapshots")
            .join(shared_id.encode());
        let snap_b = secrets_dir
            .join(delegate_b.key().encode())
            .join(".snapshots")
            .join(shared_id.encode());
        assert!(
            snap_a != snap_b,
            "snapshot dirs must differ across delegates"
        );
        assert!(snap_a.exists() && snap_b.exists());

        // Each delegate has exactly one snapshot (one prior overwrite each).
        assert_eq!(std::fs::read_dir(&snap_a)?.count(), 1);
        assert_eq!(std::fs::read_dir(&snap_b)?.count(), 1);

        // And get_secret on each delegate returns its own most-recent value.
        assert_eq!(
            store
                .get_secret(delegate_a.key(), &shared_id, SecretScope::Local)?
                .to_vec(),
            b"a2".to_vec()
        );
        assert_eq!(
            store
                .get_secret(delegate_b.key(), &shared_id, SecretScope::Local)?
                .to_vec(),
            b"b2".to_vec()
        );
        Ok(())
    }

    /// First write of a brand-new secret must NOT create a snapshot dir
    /// (there's no prior value to preserve).
    #[tokio::test]
    async fn first_write_creates_no_snapshot() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;

        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
        let delegate = Delegate::from((&vec![5].into(), &vec![].into()));
        let (cipher, nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), cipher, nonce)?;
        let secret_id = SecretsId::new(vec![13]);

        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"first".to_vec()),
        )?;

        let snap_dir = secrets_dir
            .join(delegate.key().encode())
            .join(".snapshots")
            .join(secret_id.encode());
        assert!(
            !snap_dir.exists(),
            "no snapshot should exist after a single write"
        );
        Ok(())
    }

    /// `SecretsStore::new` must build its retention from the env-aware
    /// constructor, not the pure one — otherwise the operator's
    /// `FREENET_SECRET_SNAPSHOT_BYTES_PER_SECRET` override silently stops
    /// applying.
    ///
    /// This is a SOURCE pin rather than a behavioural one, deliberately. The
    /// two constructors differ only in whether they consult `environ`, so
    /// observing the difference at runtime means a test that calls `setenv`
    /// — and `setenv` races every concurrent `getenv` in the process, which
    /// in a lib-test binary means every other test constructing a store. A
    /// source scrape catches the same mutation with no data race. The
    /// parsing and the override wiring are pinned behaviourally in
    /// `secret_snapshots`.
    ///
    /// TWO-SIDED on purpose: the earlier one-sided version of this test
    /// silently passed under its own mutation, because the doc comment
    /// above it spelled the needle out in full and the scrape matched
    /// itself. Every needle here is assembled with `concat!` so it cannot
    /// appear verbatim anywhere in this file, and the negative assertion
    /// fails independently if the call is swapped back.
    #[test]
    fn secrets_store_new_uses_env_aware_retention() {
        // Whitespace-stripped so a rustfmt reflow cannot disarm the pin.
        let src: String = include_str!("store.rs")
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        let required = concat!("retention:RetentionPolicy::", "from_env()");
        let forbidden = concat!("retention:RetentionPolicy::", "default()");
        assert!(
            src.contains(required),
            "SecretsStore::new must build its retention from the env-aware \
             constructor ({required}); the pure one drops the operator \
             byte-budget override"
        );
        assert!(
            !src.contains(forbidden),
            "SecretsStore::new must not build its retention from the pure \
             constructor ({forbidden}); that drops the operator byte-budget \
             override"
        );
    }

    // ===== snapshot-on-write is content-gated =====

    /// Count the snapshot files currently retained for `(delegate, secret)`.
    fn snapshot_count(secrets_dir: &Path, delegate: &DelegateKey, secret_id: &SecretsId) -> usize {
        let snap_dir = secrets_dir
            .join(delegate.encode())
            .join(SNAPSHOTS_DIR)
            .join(secret_id.encode());
        match std::fs::read_dir(&snap_dir) {
            Ok(rd) => rd.flatten().count(),
            Err(_) => 0,
        }
    }

    /// Total bytes of the snapshot files retained for `(delegate, secret)`.
    fn snapshot_bytes(secrets_dir: &Path, delegate: &DelegateKey, secret_id: &SecretsId) -> u64 {
        let snap_dir = secrets_dir
            .join(delegate.encode())
            .join(SNAPSHOTS_DIR)
            .join(secret_id.encode());
        match std::fs::read_dir(&snap_dir) {
            Ok(rd) => rd
                .flatten()
                .filter_map(|e| e.metadata().ok())
                .map(|m| m.len())
                .sum(),
            Err(_) => 0,
        }
    }

    /// Re-writing the SAME plaintext must not grow the snapshot history.
    /// Every write draws a fresh AEAD nonce, so each redundant snapshot is a
    /// distinct ciphertext that no byte-level dedup can reclaim later — this
    /// is the 130MB-guarding-6.8MB blowup at its source.
    #[tokio::test]
    async fn store_secret_skips_snapshot_when_plaintext_unchanged()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
        let delegate = Delegate::from((&vec![41].into(), &vec![].into()));
        let (cipher, nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), cipher, nonce)?;
        let secret_id = SecretsId::new(vec![41]);

        let write = |store: &mut SecretsStore, body: &[u8]| -> RuntimeResult<()> {
            store.store_secret(
                delegate.key(),
                &secret_id,
                SecretScope::Local,
                Zeroizing::new(body.to_vec()),
            )?;
            // Distinct epoch-millis stamps so any snapshot taken is its own
            // file rather than a collision suffix.
            std::thread::sleep(Duration::from_millis(5));
            Ok(())
        };

        write(&mut store, b"v1")?;
        assert_eq!(
            snapshot_count(&secrets_dir, delegate.key(), &secret_id),
            0,
            "first write has no prior value to preserve"
        );

        // Ten identical re-writes: nothing to preserve, nothing written.
        for _ in 0..10 {
            write(&mut store, b"v1")?;
        }
        assert_eq!(
            snapshot_count(&secrets_dir, delegate.key(), &secret_id),
            0,
            "re-writing an identical plaintext must not create snapshots"
        );

        // A real change still snapshots the value it replaced.
        write(&mut store, b"v2")?;
        assert_eq!(
            snapshot_count(&secrets_dir, delegate.key(), &secret_id),
            1,
            "a changed plaintext must still snapshot the prior value"
        );
        // ...and the snapshot holds the value that was overwritten.
        let snap_dir = secrets_dir
            .join(delegate.key().encode())
            .join(SNAPSHOTS_DIR)
            .join(secret_id.encode());
        let snaps = list_snapshots(&snap_dir)?;
        let encryption = store
            .ciphers
            .get(delegate.key())
            .expect("cipher registered")
            .clone();
        let blob = std::fs::read(&snaps[0].path)?;
        let recovered =
            decrypt_secret_blob(&encryption, &[], None, &blob, &secret_id.encode())?.to_vec();
        assert_eq!(recovered, b"v1".to_vec());

        // Re-writing the new value is again a no-op for history.
        for _ in 0..5 {
            write(&mut store, b"v2")?;
        }
        assert_eq!(
            snapshot_count(&secrets_dir, delegate.key(), &secret_id),
            1,
            "identical re-writes after a change must not grow history either"
        );

        // The active value is still readable and correct throughout.
        assert_eq!(
            store
                .get_secret(delegate.key(), &secret_id, SecretScope::Local)?
                .to_vec(),
            b"v2".to_vec()
        );
        Ok(())
    }

    /// The cheap length pre-check must not be mistaken for the whole test:
    /// a DIFFERENT plaintext of the SAME length must still snapshot.
    #[tokio::test]
    async fn store_secret_snapshots_same_length_different_content()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
        let delegate = Delegate::from((&vec![42].into(), &vec![].into()));
        let (cipher, nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), cipher, nonce)?;
        let secret_id = SecretsId::new(vec![42]);

        // Same length, one byte apart.
        for body in [b"aaaaaaaa", b"aaaaaaab", b"aaaaaaac"] {
            store.store_secret(
                delegate.key(),
                &secret_id,
                SecretScope::Local,
                Zeroizing::new(body.to_vec()),
            )?;
            std::thread::sleep(Duration::from_millis(5));
        }

        assert_eq!(
            snapshot_count(&secrets_dir, delegate.key(), &secret_id),
            2,
            "same-length content changes must each snapshot the prior value"
        );
        Ok(())
    }

    /// When the active blob cannot be decrypted (corruption, a foreign cipher),
    /// a write is refused and the blob is left exactly as it was (#6323).
    /// `remove_secret` is the recovery path.
    #[tokio::test]
    async fn store_secret_refuses_when_active_blob_is_undecryptable()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
        let delegate = Delegate::from((&vec![43].into(), &vec![].into()));
        let (cipher, nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), cipher, nonce)?;
        let secret_id = SecretsId::new(vec![43]);

        let body = b"unchanged-payload".to_vec();
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(body.clone()),
        )?;
        std::thread::sleep(Duration::from_millis(5));

        // Corrupt the AEAD tag in place, preserving the blob LENGTH so the
        // cheap pre-check passes and the decrypt is what rejects it.
        let secret_path = secrets_dir
            .join(delegate.key().encode())
            .join(secret_id.encode());
        let mut blob = std::fs::read(&secret_path)?;
        let last = blob.len() - 1;
        blob[last] ^= 0xff;
        let len_before = blob.len();
        std::fs::write(&secret_path, &blob)?;

        // Write the same plaintext again: the on-disk blob is the right size
        // but does not decrypt, so it is not "unchanged". Since #6323 the
        // write is refused outright and the corrupt bytes stay in place.
        let res = store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(body.clone()),
        );
        assert!(
            matches!(
                res.as_ref().map_err(|e| e.deref()),
                Err(RuntimeInnerError::SecretStoreError(
                    SecretStoreError::ExistingBlobUnauthenticated(_)
                ))
            ),
            "overwriting an undecryptable blob must be refused, got {res:?}"
        );
        assert_eq!(std::fs::read(&secret_path)?.len(), len_before);
        assert_eq!(std::fs::read(&secret_path)?, blob, "bytes untouched");
        assert_eq!(
            snapshot_count(&secrets_dir, delegate.key(), &secret_id),
            0,
            "a refused write must not snapshot anything"
        );

        // Explicit delete is the recovery path, after which a write succeeds.
        store.remove_secret(delegate.key(), &secret_id, SecretScope::Local)?;
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(body.clone()),
        )?;
        assert_eq!(
            store
                .get_secret(delegate.key(), &secret_id, SecretScope::Local)?
                .to_vec(),
            body
        );
        Ok(())
    }

    /// Snapshot history for one secret is bounded in BYTES, not just in
    /// version count: many large distinct values must not accumulate an
    /// unbounded history the way ~1 MiB room states did (30.7 MB / 34
    /// versions on the measured peer).
    #[tokio::test]
    async fn store_secret_snapshot_history_respects_byte_budget()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;

        // Generous count tiers so the BYTE budget is unambiguously what
        // bounds the history. 60 KiB / 10 KiB values leaves room for ~5
        // versions, comfortably above MIN_SNAPSHOTS_KEPT_UNDER_BUDGET, so a
        // pass here means the BUDGET did the work rather than the floor.
        const BUDGET: u64 = 60 * 1024;
        const VALUE_LEN: usize = 10 * 1024;
        store.set_retention_policy(RetentionPolicy {
            keep_last: 1000,
            buckets: vec![],
            max_age: None,
            max_total_bytes: Some(BUDGET),
        });

        let delegate = Delegate::from((&vec![44].into(), &vec![].into()));
        let (cipher, nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), cipher, nonce)?;
        let secret_id = SecretsId::new(vec![44]);

        // 30 distinct 10 KiB values: ~300 KiB of history without a budget.
        for i in 0u8..30 {
            store.store_secret(
                delegate.key(),
                &secret_id,
                SecretScope::Local,
                Zeroizing::new(vec![i; VALUE_LEN]),
            )?;
            std::thread::sleep(Duration::from_millis(5));
        }

        let bytes = snapshot_bytes(&secrets_dir, delegate.key(), &secret_id);
        let count = snapshot_count(&secrets_dir, delegate.key(), &secret_id);
        assert!(
            bytes <= BUDGET,
            "snapshot history must fit the byte budget; got {bytes} bytes in {count} files"
        );
        // Not vacuous, and not merely the floor: a {BUDGET}-byte budget must
        // hold strictly more than MIN_SNAPSHOTS_KEPT_UNDER_BUDGET versions,
        // so this asserts the BUDGET bounded the history rather than the
        // floor rescuing it.
        assert!(
            count > 3,
            "a {BUDGET}-byte budget should hold more than the floor's worth of \
             {VALUE_LEN}-byte versions; got {count}"
        );
        // And what survives is the most RECENT history: the newest snapshot
        // holds the value the last write replaced.
        let snap_dir = secrets_dir
            .join(delegate.key().encode())
            .join(SNAPSHOTS_DIR)
            .join(secret_id.encode());
        let snaps = list_snapshots(&snap_dir)?;
        let newest = snaps.last().expect("history is non-empty");
        let encryption = store
            .ciphers
            .get(delegate.key())
            .expect("cipher registered")
            .clone();
        let blob = std::fs::read(&newest.path)?;
        let recovered =
            decrypt_secret_blob(&encryption, &[], None, &blob, &secret_id.encode())?.to_vec();
        assert_eq!(recovered, vec![28u8; VALUE_LEN], "newest snapshot retained");
        Ok(())
    }

    /// A restore is a RECOVERY operation and must NOT garbage-collect the
    /// history the operator is walking through. `restore_snapshot` therefore
    /// thins without the byte budget, so an over-budget history survives the
    /// restore intact — while the next ordinary write still enforces it.
    #[tokio::test]
    async fn restore_snapshot_does_not_apply_byte_budget() -> Result<(), Box<dyn std::error::Error>>
    {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
        let delegate = Delegate::from((&vec![45].into(), &vec![].into()));
        let (cipher, nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), cipher, nonce)?;
        let secret_id = SecretsId::new(vec![45]);

        const VALUE_LEN: usize = 4 * 1024;
        // Build the history under a budget-free policy so the setup itself
        // isn't what trims it.
        let permissive = RetentionPolicy {
            keep_last: 1000,
            buckets: vec![],
            max_age: None,
            max_total_bytes: None,
        };
        store.set_retention_policy(permissive.clone());
        for i in 0u8..7 {
            store.store_secret(
                delegate.key(),
                &secret_id,
                SecretScope::Local,
                Zeroizing::new(vec![i; VALUE_LEN]),
            )?;
            std::thread::sleep(Duration::from_millis(5));
        }
        let before = store.list_snapshots(delegate.key(), &secret_id, SecretScope::Local)?;
        assert_eq!(before.len(), 6, "6 overwrites → 6 snapshots");
        let oldest_ts = before[0].timestamp_ms;

        // Now impose a budget so tight that applying it would collapse the
        // history to the floor, and run the RECOVERY path.
        store.set_retention_policy(RetentionPolicy {
            max_total_bytes: Some(1),
            ..permissive
        });
        store.restore_snapshot(delegate.key(), &secret_id, SecretScope::Local, oldest_ts)?;

        let after = store.list_snapshots(delegate.key(), &secret_id, SecretScope::Local)?;
        assert_eq!(
            after.len(),
            7,
            "restore must not evict history: 6 prior + 1 reversibility snapshot"
        );
        // The value the operator restored FROM is still on disk, so they can
        // keep walking versions.
        assert!(
            after.iter().any(|m| m.timestamp_ms == oldest_ts),
            "the snapshot just restored from must survive the restore"
        );
        assert_eq!(
            store
                .get_secret(delegate.key(), &secret_id, SecretScope::Local)?
                .to_vec(),
            vec![0u8; VALUE_LEN],
            "restore still put the oldest value back"
        );

        // Contrast: the very next ordinary write DOES apply the budget.
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(vec![99u8; VALUE_LEN]),
        )?;
        assert_eq!(
            snapshot_count(&secrets_dir, delegate.key(), &secret_id),
            3,
            "a normal write must enforce the budget down to the floor"
        );
        Ok(())
    }

    /// list_snapshots on a never-written secret returns an empty Vec (not an
    /// error). This mirrors `next_snapshot_path` + the missing-dir branch of
    /// `list_snapshots` in secret_snapshots.rs.
    #[tokio::test]
    async fn list_snapshots_on_unwritten_secret_is_empty() -> Result<(), Box<dyn std::error::Error>>
    {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let store = SecretsStore::new(secrets_dir, Default::default(), db)?;

        let delegate = Delegate::from((&vec![20].into(), &vec![].into()));
        let secret_id = SecretsId::new(vec![21]);

        let snaps = store.list_snapshots(delegate.key(), &secret_id, SecretScope::Local)?;
        assert!(snaps.is_empty(), "no writes → no snapshots");
        Ok(())
    }

    /// list_snapshots returns each snapshot, oldest-first, with the right
    /// timestamp_ms. After two overwrites we should see two snapshots
    /// (the v1 cipher → snapshot from the v2 write, and the v2 cipher →
    /// snapshot from the v3 write).
    #[tokio::test]
    async fn list_snapshots_returns_history() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir, Default::default(), db)?;

        let delegate = Delegate::from((&vec![30].into(), &vec![].into()));
        let (cipher, nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), cipher, nonce)?;
        let secret_id = SecretsId::new(vec![31]);

        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"v1".to_vec()),
        )?;
        std::thread::sleep(Duration::from_millis(5));
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"v2".to_vec()),
        )?;
        std::thread::sleep(Duration::from_millis(5));
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"v3".to_vec()),
        )?;

        let snaps = store.list_snapshots(delegate.key(), &secret_id, SecretScope::Local)?;
        assert_eq!(snaps.len(), 2, "expected two snapshots after 3 writes");
        assert!(
            snaps[0].timestamp_ms <= snaps[1].timestamp_ms,
            "must be oldest-first"
        );
        Ok(())
    }

    /// Happy-path restore: after writing v1 and v2, restoring v1's snapshot
    /// must put v1 back at the active path. The snapshot taken before the
    /// restore preserves v2 so the operation is reversible.
    #[tokio::test]
    async fn restore_snapshot_replaces_active_value() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir, Default::default(), db)?;

        let delegate = Delegate::from((&vec![40].into(), &vec![].into()));
        let (cipher, nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), cipher, nonce)?;
        let secret_id = SecretsId::new(vec![41]);

        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"v1".to_vec()),
        )?;
        std::thread::sleep(Duration::from_millis(5));
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"v2".to_vec()),
        )?;

        // Confirm active = v2.
        assert_eq!(
            store
                .get_secret(delegate.key(), &secret_id, SecretScope::Local)?
                .to_vec(),
            b"v2".to_vec()
        );

        // Pick the (only) snapshot — it holds the v1 ciphertext.
        let snaps = store.list_snapshots(delegate.key(), &secret_id, SecretScope::Local)?;
        assert_eq!(snaps.len(), 1);
        let v1_ts = snaps[0].timestamp_ms;

        store.restore_snapshot(delegate.key(), &secret_id, SecretScope::Local, v1_ts)?;

        assert_eq!(
            store
                .get_secret(delegate.key(), &secret_id, SecretScope::Local)?
                .to_vec(),
            b"v1".to_vec(),
            "restore must put the v1 plaintext back"
        );

        // After restore there must be a snapshot of v2 (the value that was
        // replaced) so the operation is reversible.
        let snaps_after = store.list_snapshots(delegate.key(), &secret_id, SecretScope::Local)?;
        assert!(
            !snaps_after.is_empty(),
            "restore must snapshot the prior active value; got {} snapshots",
            snaps_after.len()
        );
        Ok(())
    }

    /// Restoring an unknown timestamp must return SnapshotNotFound, not a
    /// generic IO error, so the CLI can give a precise message.
    #[tokio::test]
    async fn restore_snapshot_unknown_timestamp_errors() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir, Default::default(), db)?;

        let delegate = Delegate::from((&vec![50].into(), &vec![].into()));
        let (cipher, nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), cipher, nonce)?;
        let secret_id = SecretsId::new(vec![51]);

        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"a".to_vec()),
        )?;
        std::thread::sleep(Duration::from_millis(5));
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"b".to_vec()),
        )?;

        let err = store
            .restore_snapshot(delegate.key(), &secret_id, SecretScope::Local, 0)
            .expect_err("timestamp 0 should not exist");
        match err {
            SecretStoreError::SnapshotNotFound { timestamp_ms, .. } => {
                assert_eq!(timestamp_ms, 0);
            }
            SecretStoreError::Encryption(_)
            | SecretStoreError::IO(_)
            | SecretStoreError::MissingCipher
            | SecretStoreError::MissingSecret(_)
            | SecretStoreError::ExistingBlobUnauthenticated(_)
            | SecretStoreError::KekMismatch
            | SecretStoreError::QuotaExceeded { .. }
            | SecretStoreError::DelegateQuotaExceeded { .. } => {
                panic!("expected SnapshotNotFound, got {err:?}");
            }
        }
        Ok(())
    }

    /// Restore after remove_secret must re-add the entry to the ReDb index
    /// and the in-memory map. Without this, `get_secret` would return the
    /// restored value but the secret would be invisible to delegate code
    /// that iterates the index.
    #[tokio::test]
    async fn restore_after_remove_repopulates_index() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;

        let delegate = Delegate::from((&vec![60].into(), &vec![].into()));
        let (cipher, nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), cipher, nonce)?;
        let secret_id = SecretsId::new(vec![61]);

        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"keep".to_vec()),
        )?;
        std::thread::sleep(Duration::from_millis(5));
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"overwrite".to_vec()),
        )?;

        // Grab the snapshot stamp BEFORE removing the secret. `remove_secret`
        // also deletes the snapshot directory, so we need the timestamp now.
        let snaps = store.list_snapshots(delegate.key(), &secret_id, SecretScope::Local)?;
        assert_eq!(snaps.len(), 1);
        let prior_ts = snaps[0].timestamp_ms;

        // Now copy the snapshot ciphertext aside so we can replay it after
        // `remove_secret` wipes the .snapshots dir. This simulates an
        // operator backing up the snapshot file before deletion.
        let snap_src = snaps[0].path.clone();
        let snap_backup = temp_dir.path().join("backup-snapshot");
        std::fs::copy(&snap_src, &snap_backup)?;

        store.remove_secret(delegate.key(), &secret_id, SecretScope::Local)?;

        // Re-stage the saved snapshot at the same on-disk location so the
        // restore code can find it.
        let snap_dir = secrets_dir
            .join(delegate.key().encode())
            .join(".snapshots")
            .join(secret_id.encode());
        std::fs::create_dir_all(&snap_dir)?;
        std::fs::copy(&snap_backup, snap_src)?;

        // Confirm pre-condition: index does NOT contain the secret yet.
        let secret_hash = *secret_id.hash();
        let in_mem_before = store
            .key_to_secret_part
            .get(delegate.key())
            .map(|e| e.value().contains(&secret_hash))
            .unwrap_or(false);
        assert!(!in_mem_before, "index should be empty after remove_secret");

        store.restore_snapshot(delegate.key(), &secret_id, SecretScope::Local, prior_ts)?;

        // Post-condition: index contains the secret again AND get_secret
        // returns the restored value.
        let post_index = store
            .db
            .get_secrets_index(delegate.key())
            .expect("index lookup")
            .unwrap_or_default();
        assert!(
            post_index.contains(&secret_hash),
            "ReDb index must re-include the restored secret"
        );
        let in_mem_after = store
            .key_to_secret_part
            .get(delegate.key())
            .map(|e| e.value().contains(&secret_hash))
            .unwrap_or(false);
        assert!(
            in_mem_after,
            "in-memory map must re-include the restored secret"
        );
        // The snapshot was taken when "overwrite" was written, but it
        // holds the PRIOR active value at that point: "keep".
        assert_eq!(
            store
                .get_secret(delegate.key(), &secret_id, SecretScope::Local)?
                .to_vec(),
            b"keep".to_vec()
        );
        Ok(())
    }

    /// When multiple snapshots share `timestamp_ms` (collision suffixes
    /// from same-millisecond writes), `restore_snapshot` MUST pick the
    /// unsuffixed file first, then the lowest-numbered suffix. Documented
    /// as a behavioral contract on the public method, so pin it directly
    /// rather than relying on the list-side ordering test.
    #[tokio::test]
    async fn restore_snapshot_prefers_unsuffixed_collision()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::wasm_runtime::secret_snapshots::SNAPSHOT_NAME_WIDTH;

        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
        // Permissive retention so thin_snapshots doesn't drop the
        // hand-crafted ancient-timestamped files between restore calls.
        store.set_retention_policy(RetentionPolicy {
            keep_last: 100,
            buckets: vec![],
            max_age: None,
            max_total_bytes: None,
        });

        let delegate = Delegate::from((&vec![70].into(), &vec![].into()));
        let (cipher, nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), cipher, nonce)?;
        let secret_id = SecretsId::new(vec![71]);

        // Seed an active value so restore has something to overwrite (and
        // can take its own pre-restore snapshot). The plaintext doesn't
        // matter for this test; we compare ciphertext after restore.
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"active".to_vec()),
        )?;

        // Hand-craft three "same timestamp" snapshot files with distinct
        // ciphertexts, so we can identify which one wins. We do the file
        // surgery directly instead of going through store_secret because
        // we need the collision case, which the natural-write path only
        // hits under extreme contention.
        let snap_dir = secrets_dir
            .join(delegate.key().encode())
            .join(".snapshots")
            .join(secret_id.encode());
        std::fs::create_dir_all(&snap_dir)?;
        let stamp = 1_700_000_000_000u64;
        let base = format!("{stamp:0width$}", width = SNAPSHOT_NAME_WIDTH);
        // Encrypt three distinguishable plaintexts with the registered
        // cipher and write the ciphertexts as the three "collision"
        // snapshots. After restore + get_secret we identify the winner
        // by the recovered plaintext.
        let encryption = store
            .ciphers
            .get(delegate.key())
            .expect("cipher registered");
        // Produce a VERSION_V1 on-disk blob so `get_secret` (now version-
        // aware) can decrypt the hand-crafted snapshot back to plaintext.
        let mk = |pt: &[u8]| -> Vec<u8> {
            let nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);
            let aead = encryption.cipher.encrypt(&nonce, pt).expect("encrypt");
            let mut out = Vec::with_capacity(HEADER_LEN + aead.len());
            out.push(VERSION_V1);
            out.extend_from_slice(nonce.as_slice());
            out.extend_from_slice(&aead);
            out
        };
        std::fs::write(snap_dir.join(&base), mk(b"unsuffixed-winner"))?;
        std::fs::write(snap_dir.join(format!("{base}.0")), mk(b"suffix-0"))?;
        std::fs::write(snap_dir.join(format!("{base}.1")), mk(b"suffix-1"))?;

        store.restore_snapshot(delegate.key(), &secret_id, SecretScope::Local, stamp)?;
        assert_eq!(
            store
                .get_secret(delegate.key(), &secret_id, SecretScope::Local)?
                .to_vec(),
            b"unsuffixed-winner".to_vec(),
            "unsuffixed file must win the collision tiebreak"
        );

        // Now remove the unsuffixed entry and restore again: lowest
        // surviving suffix wins.
        std::fs::remove_file(snap_dir.join(&base))?;
        store.restore_snapshot(delegate.key(), &secret_id, SecretScope::Local, stamp)?;
        assert_eq!(
            store
                .get_secret(delegate.key(), &secret_id, SecretScope::Local)?
                .to_vec(),
            b"suffix-0".to_vec(),
            "with the unsuffixed entry gone, lowest-numbered suffix wins"
        );
        Ok(())
    }

    /// Regression for #4139: two writes of the same plaintext under the
    /// same `(delegate, SecretsId)` MUST produce different on-disk bytes.
    /// Identical bytes would indicate nonce reuse, which in
    /// XChaCha20-Poly1305 is catastrophic (keystream XOR recovery between
    /// any two messages + Poly1305 key recovery from two tags).
    #[tokio::test]
    async fn per_write_nonce_makes_identical_plaintext_ciphertext_distinct()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;

        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
        let delegate = Delegate::from((&vec![80].into(), &vec![].into()));
        let (cipher, nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), cipher, nonce)?;
        let secret_id = SecretsId::new(vec![81]);

        let plaintext = b"identical".to_vec();
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(plaintext.clone()),
        )?;
        let active = secrets_dir
            .join(delegate.key().encode())
            .join(secret_id.encode());
        let first = std::fs::read(&active)?;

        // No sleep: the nonce uniqueness invariant comes from `OsRng`, not
        // wall-clock time. The surrounding snapshot tests sleep to force
        // distinct epoch-millis filenames, but that is irrelevant here —
        // the second write deliberately reuses the same epoch slot.
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(plaintext.clone()),
        )?;
        let second = std::fs::read(&active)?;

        assert_ne!(
            first, second,
            "two writes of the same plaintext under nonce-per-write MUST differ on disk"
        );
        // Specifically pin the nonce field bytes: catches a regression where
        // someone hardcoded the nonce (e.g. to zeros for "debugging") and
        // the overall ciphertext only happens to differ for some other
        // reason. `assert_ne!(first, second)` alone would miss that.
        assert_ne!(
            &first[1..HEADER_LEN],
            &second[1..HEADER_LEN],
            "nonce field must differ across writes"
        );
        // Both must decrypt back to the same plaintext.
        assert_eq!(
            store
                .get_secret(delegate.key(), &secret_id, SecretScope::Local)?
                .to_vec(),
            plaintext
        );
        Ok(())
    }

    /// Regression for the documented 1/256 ambiguity in
    /// `decrypt_secret_blob`: when a legacy blob happens to start with
    /// `VERSION_V1`, the new-format AEAD parse is attempted first and MUST
    /// fail closed; the legacy-decrypt fallback then MUST succeed and
    /// return the original plaintext. Brute-forces the ambiguity by
    /// re-encrypting with random per-attempt nonces until the AEAD output
    /// begins with `VERSION_V1` — expected within ~256 attempts.
    #[tokio::test]
    async fn legacy_blob_with_version_byte_falls_through_to_legacy_decrypt()
    -> Result<(), Box<dyn std::error::Error>> {
        // SAFETY: nextest per-process isolation. The env mutation is
        // confined to this test process and not restored because the
        // process exits when the test ends.
        unsafe {
            std::env::remove_var("CREDENTIALS_DIRECTORY");
        }
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;

        let db = create_test_db(temp_dir.path()).await;
        let store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
        let delegate = Delegate::from((&vec![88].into(), &vec![].into()));
        // Post-#4146: per-delegate cipher = HKDF-derived DEK. Use the
        // store's own derivation so the legacy fallback uses the same
        // (cipher, legacy_nonce) we encrypt under.
        let derived = store.derive_delegate_dek(delegate.key());
        let cipher = derived.cipher.clone();
        let registration_nonce = derived.legacy_nonce;
        let secret_id = SecretsId::new(vec![89]);

        // Find a plaintext whose legacy-format AEAD output starts with
        // VERSION_V1 to force the read path into the documented ambiguity
        // branch. AEAD output is deterministic in (key, nonce, plaintext),
        // so varying only the suffix of the plaintext keeps the first
        // ciphertext byte constant (it depends only on the first plaintext
        // byte and the fixed keystream). Vary the FIRST plaintext byte
        // instead: for the fixed (key, nonce) the relationship
        // `aead[0] = plaintext[0] XOR keystream[0]` makes this a bijection
        // over 0..=255, so exactly one byte value yields `aead[0] ==
        // VERSION_V1`.
        let mut legacy_blob: Option<(u8, Vec<u8>)> = None;
        for first_byte in 0u8..=u8::MAX {
            let plaintext = vec![first_byte; 16];
            let aead = cipher
                .encrypt(&registration_nonce, plaintext.as_ref())
                .expect("legacy encrypt");
            if aead.first().copied() == Some(VERSION_V1) {
                legacy_blob = Some((first_byte, aead));
                break;
            }
            if first_byte == u8::MAX {
                break;
            }
        }
        let (winning_byte, legacy_blob) = legacy_blob.expect(
            "XChaCha20 keystream byte 0 should make aead[0]=0x01 reachable for some plaintext byte",
        );
        assert_eq!(legacy_blob.first().copied(), Some(VERSION_V1));
        assert!(
            legacy_blob.len() >= HEADER_LEN,
            "legacy blob too short to even *look* like a new-format blob: {} bytes",
            legacy_blob.len()
        );

        // Write the legacy blob directly at the active path. `get_secret`
        // will see `blob[0] == VERSION_V1 && blob.len() >= HEADER_LEN`,
        // try new-format decrypt (which fails because bytes [1..25] are
        // not the nonce that produced bytes [25..]), and fall through
        // to legacy decrypt (which must succeed).
        let delegate_dir = secrets_dir.join(delegate.key().encode());
        std::fs::create_dir_all(&delegate_dir)?;
        std::fs::write(delegate_dir.join(secret_id.encode()), &legacy_blob)?;

        let recovered = store
            .get_secret(delegate.key(), &secret_id, SecretScope::Local)?
            .to_vec();
        assert_eq!(
            recovered,
            vec![winning_byte; 16],
            "fallback must recover the original 16-byte plaintext"
        );
        Ok(())
    }

    /// On-disk blob written by `store_secret` MUST begin with the
    /// `VERSION_V1` header byte and carry a fresh random nonce in
    /// bytes [1..25]. The version byte is the discriminator the read
    /// path uses to tell new files from legacy files; if the writer
    /// ever stops emitting it, the read path will silently fall back
    /// to legacy decrypt (which would fail because there is no shared
    /// registered nonce in the new model). The nonce-randomness check
    /// catches a regression where someone hardcoded the nonce (e.g. to
    /// zeros for "debugging") — `assert_ne!(first, second)` over whole
    /// blobs would miss that if the ciphertext also varies.
    #[tokio::test]
    async fn store_secret_writes_version_header() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;

        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
        let delegate = Delegate::from((&vec![82].into(), &vec![].into()));
        let (cipher, nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), cipher, nonce)?;
        let secret_id = SecretsId::new(vec![83]);

        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"hello".to_vec()),
        )?;
        let active = secrets_dir
            .join(delegate.key().encode())
            .join(secret_id.encode());
        let blob = std::fs::read(&active)?;

        assert_eq!(
            blob.first().copied(),
            Some(VERSION_V1),
            "new-format blob must start with VERSION_V1"
        );
        // 1 version byte + 24 nonce + AEAD (>= 16 bytes of tag).
        assert!(
            blob.len() >= HEADER_LEN + 16,
            "blob too short: {} bytes",
            blob.len()
        );

        // Write a second secret and assert the nonce field differs. The
        // nonce field is the [1..HEADER_LEN] slice. A regression that
        // hardcoded the nonce to a constant (zeros, or anything else)
        // would leave this slice identical across writes; whole-blob
        // inequality alone could be satisfied by varying ciphertext.
        let secret_id_2 = SecretsId::new(vec![84]);
        store.store_secret(
            delegate.key(),
            &secret_id_2,
            SecretScope::Local,
            Zeroizing::new(b"hello".to_vec()),
        )?;
        let blob_2 = std::fs::read(
            secrets_dir
                .join(delegate.key().encode())
                .join(secret_id_2.encode()),
        )?;
        assert_ne!(
            &blob[1..HEADER_LEN],
            &blob_2[1..HEADER_LEN],
            "nonce field must be random per write"
        );
        Ok(())
    }

    /// Regression for #4139 migration path: a legacy-format on-disk file
    /// (raw AEAD output written under the per-delegate cipher with the
    /// registration nonce, no version header) MUST still be readable
    /// through `get_secret`. This is what lets nodes upgrade in place
    /// without a one-shot migration tool.
    ///
    /// Post-#4146: the per-delegate cipher is the HKDF-derived DEK
    /// (`register_delegate` ignores client-supplied cipher), so we
    /// derive the cipher from the store and write under that.
    #[tokio::test]
    async fn legacy_format_blob_is_decryptable() -> Result<(), Box<dyn std::error::Error>> {
        // SAFETY: nextest per-process isolation. Force file backend so
        // the test exercises a deterministic KEK source.
        unsafe {
            std::env::remove_var("CREDENTIALS_DIRECTORY");
        }
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;

        let db = create_test_db(temp_dir.path()).await;
        let store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
        let delegate = Delegate::from((&vec![84].into(), &vec![].into()));
        let secret_id = SecretsId::new(vec![85]);

        // Derive the DEK that THIS store will use for `delegate`, then
        // hand-craft a raw-AEAD blob under that DEK + a fixed nonce
        // (simulating a pre-#4143 file written before per-write
        // nonces). The store's `legacy_nonce` field on the derived
        // Encryption is what tier 1's raw-AEAD attempt uses.
        let derived = store.derive_delegate_dek(delegate.key());
        let plaintext = b"legacy-payload".to_vec();
        let legacy_blob = derived
            .cipher
            .encrypt(&derived.legacy_nonce, plaintext.as_ref())
            .expect("legacy encrypt under derived DEK");
        let delegate_dir = secrets_dir.join(delegate.key().encode());
        std::fs::create_dir_all(&delegate_dir)?;
        std::fs::write(delegate_dir.join(secret_id.encode()), &legacy_blob)?;

        let recovered = store
            .get_secret(delegate.key(), &secret_id, SecretScope::Local)?
            .to_vec();
        assert_eq!(
            recovered, plaintext,
            "legacy-format blob must decrypt via tier 1 raw-AEAD fallback"
        );
        Ok(())
    }

    /// A corrupt VERSION_V1 blob (right header, garbage AEAD) MUST surface
    /// `SecretStoreError::Encryption`, not silently succeed and not produce
    /// a misleading `MissingSecret` (which would mask data loss).
    #[tokio::test]
    async fn corrupt_versioned_blob_errors_cleanly() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;

        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
        let delegate = Delegate::from((&vec![86].into(), &vec![].into()));
        let (cipher, nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), cipher, nonce)?;
        let secret_id = SecretsId::new(vec![87]);

        // VERSION_V1 + 24 zero bytes (nonce) + 32 bytes of zeros pretending
        // to be ciphertext+tag. AEAD will reject this tag.
        let mut bogus = vec![VERSION_V1];
        bogus.extend_from_slice(&[0u8; 24]);
        bogus.extend_from_slice(&[0u8; 32]);
        let delegate_dir = secrets_dir.join(delegate.key().encode());
        std::fs::create_dir_all(&delegate_dir)?;
        std::fs::write(delegate_dir.join(secret_id.encode()), &bogus)?;

        let err = store
            .get_secret(delegate.key(), &secret_id, SecretScope::Local)
            .expect_err("corrupt blob must fail");
        assert!(
            matches!(err, SecretStoreError::Encryption(_)),
            "expected Encryption error, got {err:?}"
        );
        Ok(())
    }

    /// #6368: a present blob that fails to authenticate is counted, and a
    /// missing or healthy one is not. The read results are unchanged (the
    /// corrupt blob is still an `Encryption` error, which the host reports to
    /// the delegate as absent).
    ///
    /// The counter is process-wide, so the test installs its own tracker for
    /// this thread; sibling tests that corrupt blobs cannot disturb it.
    #[tokio::test]
    async fn present_blob_read_failures_are_counted_missing_and_healthy_are_not()
    -> Result<(), Box<dyn std::error::Error>> {
        let failures = read_failures::install_test_tracker();
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
        let delegate = Delegate::from((&vec![90].into(), &vec![].into()));
        let (cipher, nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), cipher, nonce)?;

        // Healthy read: not counted.
        let healthy = SecretsId::new(vec![91]);
        store.store_secret(
            delegate.key(),
            &healthy,
            SecretScope::Local,
            Zeroizing::new(b"fine".to_vec()),
        )?;
        let got = store.get_secret_for_delegate(delegate.key(), &healthy, SecretScope::Local)?;
        assert_eq!(got.as_slice(), b"fine");
        assert_eq!(failures.auth_total() + failures.io_total(), 0);

        // Missing: not counted.
        let missing = SecretsId::new(vec![92]);
        let err = store
            .get_secret_for_delegate(delegate.key(), &missing, SecretScope::Local)
            .expect_err("missing secret");
        assert!(matches!(err, SecretStoreError::MissingSecret(_)), "{err:?}");
        assert_eq!(failures.auth_total() + failures.io_total(), 0);

        // Present but garbage AEAD: counted, and still an error (absent to
        // the delegate).
        let corrupt = SecretsId::new(vec![93]);
        let mut bogus = vec![VERSION_V1];
        bogus.extend_from_slice(&[0u8; 24]);
        bogus.extend_from_slice(&[0u8; 32]);
        let delegate_dir = secrets_dir.join(delegate.key().encode());
        std::fs::write(delegate_dir.join(corrupt.encode()), &bogus)?;
        let err = store
            .get_secret_for_delegate(delegate.key(), &corrupt, SecretScope::Local)
            .expect_err("corrupt blob must fail");
        assert!(matches!(err, SecretStoreError::Encryption(_)), "{err:?}");
        assert_eq!((failures.auth_total(), failures.io_total()), (1, 0));
        assert_eq!(failures.delegates_affected(), 1);

        // A directory where the blob should be is an I/O error, not absence:
        // counted.
        let unreadable = SecretsId::new(vec![94]);
        std::fs::create_dir_all(delegate_dir.join(unreadable.encode()))?;
        let err = store
            .get_secret_for_delegate(delegate.key(), &unreadable, SecretScope::Local)
            .expect_err("unreadable blob must fail");
        assert!(matches!(err, SecretStoreError::IO(_)), "{err:?}");
        assert_eq!((failures.auth_total(), failures.io_total()), (1, 1));
        Ok(())
    }

    /// #6368: the key-list read a delegate makes (`list_secret_keys`) counts a
    /// present registry that cannot be read, as an authentication failure,
    /// and still enumerates as empty.
    #[tokio::test]
    async fn delegate_registry_read_failures_are_counted() -> Result<(), Box<dyn std::error::Error>>
    {
        let failures = read_failures::install_test_tracker();
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir, Default::default(), db)?;
        let delegate = Delegate::from((&vec![95].into(), &vec![].into()));
        let (cipher, nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), cipher, nonce)?;
        store.store_secret(
            delegate.key(),
            &SecretsId::new(vec![96]),
            SecretScope::Local,
            Zeroizing::new(b"v".to_vec()),
        )?;
        assert_eq!(
            store
                .list_secret_keys(delegate.key(), SecretScope::Local, &[])?
                .len(),
            1
        );
        assert_eq!(failures.auth_total() + failures.io_total(), 0);

        let mut bogus = vec![VERSION_V1];
        bogus.extend_from_slice(&[0u8; 24]);
        bogus.extend_from_slice(&[0u8; 32]);
        let registry = store.key_registry_path(delegate.key(), &SecretScope::Local);
        std::fs::write(&registry, &bogus)?;
        let keys = store.list_secret_keys(delegate.key(), SecretScope::Local, &[])?;
        assert!(keys.is_empty(), "a corrupt registry still enumerates empty");
        assert_eq!((failures.auth_total(), failures.io_total()), (1, 0));
        assert_eq!(failures.delegates_affected(), 1);
        Ok(())
    }

    /// #6368: a registry that cannot be read for a reason other than bad
    /// contents (here a directory in its place) counts as an I/O failure and
    /// `list_secret_keys` returns the error rather than an empty list.
    #[cfg(unix)]
    #[tokio::test]
    async fn delegate_registry_io_failures_are_counted_as_io()
    -> Result<(), Box<dyn std::error::Error>> {
        let failures = read_failures::install_test_tracker();
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir, Default::default(), db)?;
        let delegate = Delegate::from((&vec![101].into(), &vec![].into()));
        let (cipher, nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), cipher, nonce)?;
        store.store_secret(
            delegate.key(),
            &SecretsId::new(vec![102]),
            SecretScope::Local,
            Zeroizing::new(b"v".to_vec()),
        )?;
        let registry = store.key_registry_path(delegate.key(), &SecretScope::Local);
        std::fs::remove_file(&registry)?;
        std::fs::create_dir(&registry)?;
        let res = store.list_secret_keys(delegate.key(), SecretScope::Local, &[]);
        assert!(
            res.is_err(),
            "an I/O failure must surface, not read as empty"
        );
        assert_eq!((failures.auth_total(), failures.io_total()), (0, 1));
        Ok(())
    }

    /// #6368: reads that are not delegate-facing never count, even on an
    /// unreadable blob or registry: the plain `get_secret`, a write that
    /// updates the registry, and an export.
    #[tokio::test]
    async fn non_delegate_reads_of_unreadable_blobs_are_not_counted()
    -> Result<(), Box<dyn std::error::Error>> {
        let failures = read_failures::install_test_tracker();
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
        let delegate = Delegate::from((&vec![97].into(), &vec![].into()));
        let (cipher, nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), cipher, nonce)?;
        let id = SecretsId::new(vec![98]);
        store.store_secret(
            delegate.key(),
            &id,
            SecretScope::Local,
            Zeroizing::new(b"v".to_vec()),
        )?;

        let mut bogus = vec![VERSION_V1];
        bogus.extend_from_slice(&[0u8; 24]);
        bogus.extend_from_slice(&[0u8; 32]);
        // Corrupt both the value blob and the registry.
        let delegate_dir = secrets_dir.join(delegate.key().encode());
        std::fs::write(delegate_dir.join(id.encode()), &bogus)?;
        std::fs::write(
            store.key_registry_path(delegate.key(), &SecretScope::Local),
            &bogus,
        )?;

        // The plain read (operator, export, migration) fails but is not counted.
        assert!(
            store
                .get_secret(delegate.key(), &id, SecretScope::Local)
                .is_err()
        );
        // A write reads the registry (register_key) and bails; not counted.
        store.store_secret(
            delegate.key(),
            &SecretsId::new(vec![99]),
            SecretScope::Local,
            Zeroizing::new(b"w".to_vec()),
        )?;
        // An export reads every blob by hash; the outcome is irrelevant here.
        drop(store.export_scope_entries(SecretScope::Local));

        assert_eq!(
            (failures.auth_total(), failures.io_total()),
            (0, 0),
            "only delegate-facing reads may count"
        );
        // And the delegate-facing read of the same blob does count.
        assert!(
            store
                .get_secret_for_delegate(delegate.key(), &id, SecretScope::Local)
                .is_err()
        );
        assert_eq!(failures.auth_total(), 1);
        Ok(())
    }

    /// #5857: a read that fails for any reason other than the file not
    /// existing must NOT be reported as `MissingSecret`. A delegate acts on
    /// "missing" (initialising a fresh secret, answering "this generation holds
    /// nothing"), so a transient EIO/EACCES/EMFILE reported as absence can
    /// overwrite or discard real data.
    ///
    /// The failure is injected by putting a directory where the blob should be
    /// (`EISDIR`), which fails the same way for root and non-root.
    #[tokio::test]
    async fn unreadable_secret_is_an_io_error_not_missing() -> Result<(), Box<dyn std::error::Error>>
    {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
        let delegate = Delegate::from((&vec![88].into(), &vec![].into()));
        let (cipher, nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), cipher, nonce)?;
        let secret_id = SecretsId::new(vec![89]);
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"real data".to_vec()),
        )?;

        let blob = secrets_dir
            .join(delegate.key().encode())
            .join(secret_id.encode());
        std::fs::remove_file(&blob)?;
        std::fs::create_dir(&blob)?;

        let err = store
            .get_secret(delegate.key(), &secret_id, SecretScope::Local)
            .expect_err("an unreadable blob must not read successfully");
        assert!(
            matches!(&err, SecretStoreError::IO(e) if e.kind() != std::io::ErrorKind::NotFound),
            "a non-NotFound read failure must surface as IO, not MissingSecret; got {err:?}"
        );

        // A secret that genuinely does not exist is still MissingSecret.
        let absent = store.get_secret(
            delegate.key(),
            &SecretsId::new(vec![90]),
            SecretScope::Local,
        );
        assert!(
            matches!(absent, Err(SecretStoreError::MissingSecret(_))),
            "an absent secret must stay MissingSecret, got {absent:?}"
        );
        Ok(())
    }

    /// Backwards-compat for snapshots written before the per-write-nonce
    /// format landed. `restore_snapshot` byte-copies the snapshot file
    /// back to the active path without re-encryption, so a legacy
    /// snapshot ends up at the active path in legacy format. The very
    /// next `get_secret` MUST recover the plaintext through the legacy
    /// fallback. Pins that the upgrade path works without a separate
    /// migration of the snapshot history.
    #[tokio::test]
    async fn legacy_snapshot_survives_restore_and_get_secret()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::config::kek::{FileKek, KekBackend};
        use crate::wasm_runtime::secret_snapshots::SNAPSHOT_NAME_WIDTH;
        // SAFETY: nextest per-process isolation. The env mutation is
        // confined to this test process and not restored because the
        // process exits when the test ends.
        unsafe {
            std::env::remove_var("CREDENTIALS_DIRECTORY");
        }

        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        // Pin the node KEK. The legacy blob below is encrypted under the
        // DEK derived from it with a fixed all-zero `legacy_nonce`, so its
        // first byte is `plaintext[0] ^ keystream[0]`. With a random KEK
        // that byte is uniformly random and equals `VERSION_V1` in 1/256
        // runs, which made this test flaky. A fixed KEK makes the blob,
        // and therefore the precondition asserted below, deterministic.
        const FIXED_KEK: [u8; KEK_SIZE] = [0x42; KEK_SIZE];
        FileKek::new(&secrets_dir).store(&Zeroizing::new(FIXED_KEK))?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
        assert_eq!(
            *store.kek, FIXED_KEK,
            "store must load the pre-seeded KEK, otherwise the legacy blob is random again"
        );

        let delegate = Delegate::from((&vec![90].into(), &vec![].into()));
        // Post-#4146: use derived DEK rather than client-supplied cipher
        // (which is ignored by register_delegate).
        let derived = store.derive_delegate_dek(delegate.key());
        let cipher = derived.cipher.clone();
        let registration_nonce = derived.legacy_nonce;
        let secret_id = SecretsId::new(vec![91]);

        // Seed an active value (new format) so restore has something to
        // overwrite and is allowed to snapshot the active first.
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"current".to_vec()),
        )?;

        // Hand-craft a LEGACY snapshot file: raw AEAD with the registered
        // nonce, no version header. The retention policy will not touch
        // this stamp (well below `now`) because it sorts as the oldest.
        let snap_dir = secrets_dir
            .join(delegate.key().encode())
            .join(".snapshots")
            .join(secret_id.encode());
        std::fs::create_dir_all(&snap_dir)?;
        let stamp = 1_700_000_000_000u64;
        let snap_path = snap_dir.join(format!("{stamp:0width$}", width = SNAPSHOT_NAME_WIDTH));
        // With the fixed KEK above, this plaintext's legacy AEAD does NOT
        // start with VERSION_V1, so the read path takes the plain legacy
        // branch (the 1/256 ambiguity branch has its own dedicated test,
        // `legacy_blob_with_version_byte_falls_through_to_legacy_decrypt`).
        let plaintext = b"legacy-snapshot-payload".to_vec();
        let legacy_aead = cipher
            .encrypt(&registration_nonce, plaintext.as_ref())
            .expect("legacy encrypt");
        assert_ne!(
            legacy_aead.first().copied(),
            Some(VERSION_V1),
            "precondition: with FIXED_KEK the legacy AEAD must not start with \
             VERSION_V1; if this fires, the DEK derivation or AEAD changed, so \
             pick a different FIXED_KEK"
        );
        std::fs::write(&snap_path, &legacy_aead)?;

        // Permissive retention so thin_snapshots doesn't drop our ancient
        // stamp before restore can find it.
        store.set_retention_policy(RetentionPolicy {
            keep_last: 100,
            buckets: vec![],
            max_age: None,
            max_total_bytes: None,
        });

        // Restore byte-copies legacy AEAD back to the active path.
        store.restore_snapshot(delegate.key(), &secret_id, SecretScope::Local, stamp)?;
        // Active path now holds a legacy blob. `get_secret` must recover
        // the original plaintext through the legacy fallback.
        let recovered = store
            .get_secret(delegate.key(), &secret_id, SecretScope::Local)?
            .to_vec();
        assert_eq!(
            recovered, plaintext,
            "legacy snapshot must remain decryptable after restore + get_secret"
        );
        Ok(())
    }

    /// Behavioral-change pin for the `register_delegate` simplification:
    /// the old code skipped registration when the caller's nonce matched
    /// the historical default nonce, falling through to
    /// `default_encryption` on reads. Whatever `register_delegate` does
    /// with the caller's `(cipher, nonce)` — and since #4146 it discards
    /// them outright, caching the HKDF-derived DEK instead — legacy blobs
    /// written under the default pair MUST stay readable, otherwise
    /// existing default-configured nodes' data would suddenly become
    /// unreadable after upgrade. Today that is carried by the
    /// `legacy_migration_encryption` fallback in `decrypt_secret_blob`,
    /// not by the registered cipher.
    #[tokio::test]
    async fn register_with_default_cipher_decrypts_legacy_default_blob()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::config::{LEGACY_DEFAULT_CIPHER, LEGACY_DEFAULT_NONCE};

        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;

        let delegate = Delegate::from((&vec![92].into(), &vec![].into()));
        let default_cipher = XChaCha20Poly1305::new((&LEGACY_DEFAULT_CIPHER).into());
        let default_nonce: XNonce = LEGACY_DEFAULT_NONCE.into();

        // Register with the historical defaults. Under the old code this
        // was a silent no-op (skipped). Since #4146 the supplied pair is
        // discarded and the HKDF-derived DEK is cached instead, so the
        // legacy blob below is recovered through the
        // `legacy_migration_encryption` fallback rather than through this
        // registration.
        store.register_delegate(
            delegate.key().clone(),
            default_cipher.clone(),
            default_nonce,
        )?;

        // Write a legacy blob using exactly those defaults — simulating a
        // file written by an older freenet-core version that used the
        // default-cipher fallback path.
        let secret_id = SecretsId::new(vec![93]);
        let plaintext = b"upgraded-from-default-config".to_vec();
        let legacy_aead = default_cipher
            .encrypt(&default_nonce, plaintext.as_ref())
            .expect("legacy encrypt");
        let delegate_dir = secrets_dir.join(delegate.key().encode());
        std::fs::create_dir_all(&delegate_dir)?;
        std::fs::write(delegate_dir.join(secret_id.encode()), &legacy_aead)?;

        // Must recover plaintext via legacy fallback path.
        let recovered = store
            .get_secret(delegate.key(), &secret_id, SecretScope::Local)?
            .to_vec();
        assert_eq!(
            recovered, plaintext,
            "default-cipher legacy blob must remain readable after register_delegate \
             (behavioral equivalence with the removed skip-on-default-nonce branch)"
        );
        Ok(())
    }

    /// Critical migration regression pin: after the auto-cipher-gen
    /// upgrade, a node restarts with `default_encryption.cipher` set to
    /// a fresh random per-node cipher (NOT `LEGACY_DEFAULT_CIPHER`).
    /// Pre-#4143 on-disk delegate secrets were written under the
    /// world-known `(LEGACY_DEFAULT_CIPHER, LEGACY_DEFAULT_NONCE)` pair.
    /// If no client has called `register_delegate` yet, `get_secret`
    /// MUST still recover the plaintext via the
    /// `legacy_migration_encryption` fallback.
    ///
    /// Without this guarantee, every default-configured node would lose
    /// access to all existing delegate secrets across the
    /// freenet-stdlib 0.6.1 -> 0.8.0 upgrade. This test is what catches
    /// a regression of the B1 fix from PR #4144 review.
    #[tokio::test]
    async fn legacy_default_blob_decryptable_without_register_after_upgrade()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::config::{LEGACY_DEFAULT_CIPHER, LEGACY_DEFAULT_NONCE};

        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        // `Secrets::default()` returns a RANDOM cipher (production
        // upgrade behavior after PR #4144), NOT the historical default.
        let secrets = Secrets::default();
        assert_ne!(
            secrets.cipher, LEGACY_DEFAULT_CIPHER,
            "test precondition: Secrets::default() must be random per call (post-PR-#4144)"
        );
        let store = SecretsStore::new(secrets_dir.clone(), secrets, db)?;

        // Hand-craft a pre-#4143 on-disk blob: raw AEAD under the
        // historical world-known constants, no version header.
        let delegate = Delegate::from((&vec![94].into(), &vec![].into()));
        let legacy_cipher = XChaCha20Poly1305::new((&LEGACY_DEFAULT_CIPHER).into());
        let legacy_nonce: XNonce = LEGACY_DEFAULT_NONCE.into();
        let plaintext = b"survives-the-upgrade".to_vec();
        let legacy_aead = legacy_cipher
            .encrypt(&legacy_nonce, plaintext.as_ref())
            .expect("legacy encrypt");
        let secret_id = SecretsId::new(vec![95]);
        let delegate_dir = secrets_dir.join(delegate.key().encode());
        std::fs::create_dir_all(&delegate_dir)?;
        std::fs::write(delegate_dir.join(secret_id.encode()), &legacy_aead)?;

        // No `register_delegate` call — this simulates the first
        // `get_secret` after restart, before any client has issued a
        // new `RegisterDelegate`. Must still recover the plaintext.
        let recovered = store
            .get_secret(delegate.key(), &secret_id, SecretScope::Local)?
            .to_vec();
        assert_eq!(
            recovered, plaintext,
            "legacy-default blob MUST be decryptable via legacy_migration_encryption \
             fallback, even without register_delegate having been called"
        );
        Ok(())
    }

    /// **Closes the gap targeted by #4138 directly via #4140.** Write a
    /// secret with one `SecretsStore`, drop it, recreate against the
    /// same `secrets_dir` + DB, read the secret back. Pre-#4140 this
    /// would have failed because the registered per-delegate cipher
    /// lived only in `SecretsStore::ciphers` (in-memory) and was lost
    /// on drop. With HKDF derivation from a persisted node KEK
    /// (`secrets_dir/node_kek` 0o600 in the file-backend test path),
    /// the DEK is deterministically reconstructed on second start and
    /// the secret stays readable WITHOUT a `register_delegate` call.
    #[tokio::test]
    async fn restart_roundtrip_recovers_secret_without_re_registering()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db_path = temp_dir.path().to_path_buf();

        let delegate = Delegate::from((&vec![100].into(), &vec![].into()));
        let secret_id = SecretsId::new(vec![101]);
        let plaintext = b"persisted-across-restart".to_vec();

        // --- First start: provision KEK, write secret, drop store ---
        //
        // GitHub Actions runners can have `CREDENTIALS_DIRECTORY` set for
        // some workflow types, which would make `SystemdCredentialKek`
        // try to load (and fail, because the credential isn't actually
        // populated) on second start. Clear it for the duration of this
        // test process so the resolver deterministically picks the
        // file backend.
        // SAFETY: nextest runs each test in its own process; the env
        // mutation is isolated to this test process and not restored
        // because the process exits when the test ends.
        unsafe {
            std::env::remove_var("CREDENTIALS_DIRECTORY");
        }

        {
            let db = create_test_db(&db_path).await;
            let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
            store.store_secret(
                delegate.key(),
                &secret_id,
                SecretScope::Local,
                Zeroizing::new(plaintext.clone()),
            )?;
            // Pin the KEK file was provisioned by the file backend
            // (CREDENTIALS_DIRECTORY cleared above; keyring unavailable
            // on Linux because we don't compile that backend, and on
            // macOS/Windows nextest's per-process isolation ensures the
            // tempdir-scoped FileKek wins because no other process
            // could have seeded a keyring entry for this test's
            // KEYRING_SERVICE/KEYRING_USER pair within the test
            // window — but on macOS dev hosts a stale entry from a
            // prior `freenet` run COULD exist. Tightened test below
            // tolerates either resolution by reading whichever marker
            // backend actually won.
            let marker_path = secrets_dir.join("kek_backend");
            assert!(
                marker_path.exists(),
                "first start must persist a backend marker at {}",
                marker_path.display()
            );
        }

        // --- Second start: reload same secrets_dir + DB ---
        let db = create_test_db(&db_path).await;
        let store = SecretsStore::new(secrets_dir, Default::default(), db)?;
        // No `register_delegate` call. DEK is re-derived from the KEK
        // loaded from the persisted file backend.
        let recovered = store
            .get_secret(delegate.key(), &secret_id, SecretScope::Local)?
            .to_vec();
        assert_eq!(
            recovered, plaintext,
            "second-start get_secret MUST recover plaintext via HKDF re-derivation"
        );
        Ok(())
    }

    /// HKDF determinism: same KEK + same delegate_key always yields the
    /// same DEK; different delegate_key yields a different DEK. Pins
    /// the contract that `restart_roundtrip_recovers_secret_without_re_registering`
    /// silently depends on.
    #[tokio::test]
    async fn derive_delegate_dek_deterministic_and_per_delegate()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let store = SecretsStore::new(secrets_dir, Default::default(), db)?;

        let delegate_a = Delegate::from((&vec![110].into(), &vec![].into()));
        let delegate_b = Delegate::from((&vec![111].into(), &vec![].into()));

        let dek_a1 = store.derive_delegate_dek(delegate_a.key());
        let dek_a2 = store.derive_delegate_dek(delegate_a.key());
        let dek_b = store.derive_delegate_dek(delegate_b.key());

        // Determinism: encrypt the same plaintext + nonce with both
        // copies of DEK A; ciphertexts must be byte-identical.
        let nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);
        let pt = b"determinism-pin".as_slice();
        let ct1 = dek_a1.cipher.encrypt(&nonce, pt).expect("encrypt");
        let ct2 = dek_a2.cipher.encrypt(&nonce, pt).expect("encrypt");
        assert_eq!(ct1, ct2, "same KEK + same delegate must yield same DEK");

        // Per-delegate: DEK B encrypting the same (pt, nonce) must
        // produce a different ciphertext.
        let ct3 = dek_b.cipher.encrypt(&nonce, pt).expect("encrypt");
        assert_ne!(ct1, ct3, "different delegate_key must yield different DEK");
        Ok(())
    }

    // =========================================================================
    // BACKWARDS-COMPAT MATRIX
    // =========================================================================
    //
    // Every freenet-core release the on-disk secret blob format has
    // evolved through MUST remain readable by the current code, so
    // upgrading nodes do not lose access to existing delegate secrets.
    // The matrix exercised below:
    //
    //   Era            Format                     Cipher used to write
    //   ----           ------                     --------------------
    //   < #4143        raw AEAD                   LEGACY_DEFAULT_CIPHER
    //   #4143          [VER][nonce][AEAD]         LEGACY_DEFAULT_CIPHER  (no auto-gen yet)
    //   #4144          [VER][nonce][AEAD]         auto-gen `delegate_cipher` file
    //   #4140          [VER][nonce][AEAD]         HKDF-derived DEK from node KEK
    //
    // Each era's blob MUST decrypt via `get_secret` on a node built
    // against the current code, WITHOUT a `register_delegate` call
    // (modelling the post-restart pre-client-reconnect window).

    /// Era #4143 — versioned format, cipher = LEGACY_DEFAULT_CIPHER.
    /// Exercised by `legacy_chain` fallback's versioned path (the
    /// `migration_tail_start` branch in `decrypt_secret_blob`).
    #[tokio::test]
    async fn backcompat_versioned_blob_under_legacy_default_cipher()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::config::{LEGACY_DEFAULT_CIPHER, LEGACY_DEFAULT_NONCE};

        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        // `Secrets::default()` returns a random cipher (post-PR-#4144);
        // legacy_migration_encryption is what holds the legacy default.
        let store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;

        // Hand-craft a #4143-era blob: VERSION_V1 header, fresh random
        // nonce, AEAD under LEGACY_DEFAULT_CIPHER + that nonce.
        let delegate = Delegate::from((&vec![120].into(), &vec![].into()));
        let secret_id = SecretsId::new(vec![121]);
        let legacy_cipher = XChaCha20Poly1305::new((&LEGACY_DEFAULT_CIPHER).into());
        let _ = LEGACY_DEFAULT_NONCE;
        let nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);
        let plaintext = b"era-4143-payload".to_vec();
        let aead = legacy_cipher
            .encrypt(&nonce, plaintext.as_ref())
            .expect("encrypt");
        let mut blob = vec![VERSION_V1];
        blob.extend_from_slice(nonce.as_slice());
        blob.extend_from_slice(&aead);
        let delegate_dir = secrets_dir.join(delegate.key().encode());
        std::fs::create_dir_all(&delegate_dir)?;
        std::fs::write(delegate_dir.join(secret_id.encode()), &blob)?;

        // No register_delegate. Must recover.
        let recovered = store
            .get_secret(delegate.key(), &secret_id, SecretScope::Local)?
            .to_vec();
        assert_eq!(recovered, plaintext);
        Ok(())
    }

    /// Era #4144 — versioned format, cipher = the random per-node
    /// `delegate_cipher` file contents. Exercises the `legacy_chain`
    /// fallback (= `default_encryption`) on the versioned path.
    #[tokio::test]
    async fn backcompat_versioned_blob_under_post_4144_delegate_cipher()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;

        // Pretend the operator's previous freenet-core install left a
        // random `delegate_cipher` file. We construct a `Secrets` that
        // carries that exact cipher in its `cipher` field — which is
        // what `SecretArgs::build` would have produced on a real
        // upgrade.
        let mut secrets = Secrets::default();
        let old_install_cipher_bytes = secrets.cipher; // capture for hand-crafted encrypt
        let old_install_cipher = XChaCha20Poly1305::new((&old_install_cipher_bytes).into());
        // Construct store with the captured cipher seeded into
        // `default_encryption.cipher`.
        let store = SecretsStore::new(secrets_dir.clone(), secrets.clone(), db)?;
        // Now hand-craft a blob exactly as the previous-install code
        // would have produced it under `default_encryption.cipher`.
        let delegate = Delegate::from((&vec![122].into(), &vec![].into()));
        let secret_id = SecretsId::new(vec![123]);
        let nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);
        let plaintext = b"era-4144-payload".to_vec();
        let aead = old_install_cipher
            .encrypt(&nonce, plaintext.as_ref())
            .expect("encrypt");
        let mut blob = vec![VERSION_V1];
        blob.extend_from_slice(nonce.as_slice());
        blob.extend_from_slice(&aead);
        let delegate_dir = secrets_dir.join(delegate.key().encode());
        std::fs::create_dir_all(&delegate_dir)?;
        std::fs::write(delegate_dir.join(secret_id.encode()), &blob)?;

        // Post-#4140 cipher_for_read returns the HKDF-derived DEK,
        // which does NOT match the blob's cipher. legacy_chain[0] =
        // default_encryption holds the captured old cipher, so the
        // versioned-format attempt at chain index 1 succeeds.
        let recovered = store
            .get_secret(delegate.key(), &secret_id, SecretScope::Local)?
            .to_vec();
        assert_eq!(recovered, plaintext);
        // Sanity: silence unused-mut warning.
        secrets.cipher_path = None;
        Ok(())
    }

    /// Era #4143 raw-AEAD legacy path with the historical default
    /// constants. Already covered by
    /// `legacy_default_blob_decryptable_without_register_after_upgrade`
    /// above; pinned again here as part of the backcompat matrix for
    /// documentation/discoverability.
    #[tokio::test]
    async fn backcompat_raw_aead_under_legacy_default_cipher()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::config::{LEGACY_DEFAULT_CIPHER, LEGACY_DEFAULT_NONCE};

        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;

        let delegate = Delegate::from((&vec![124].into(), &vec![].into()));
        let secret_id = SecretsId::new(vec![125]);
        let legacy_cipher = XChaCha20Poly1305::new((&LEGACY_DEFAULT_CIPHER).into());
        let legacy_nonce: XNonce = LEGACY_DEFAULT_NONCE.into();
        let plaintext = b"pre-4143-payload".to_vec();
        let aead = legacy_cipher
            .encrypt(&legacy_nonce, plaintext.as_ref())
            .expect("encrypt");
        let delegate_dir = secrets_dir.join(delegate.key().encode());
        std::fs::create_dir_all(&delegate_dir)?;
        std::fs::write(delegate_dir.join(secret_id.encode()), &aead)?;

        let recovered = store
            .get_secret(delegate.key(), &secret_id, SecretScope::Local)?
            .to_vec();
        assert_eq!(recovered, plaintext);
        Ok(())
    }

    /// Wire-format compat for `RegisterDelegate`: clients that still
    /// send the (now-ignored) `cipher` + `nonce` fields MUST continue
    /// to function. After register, subsequent store/get works under
    /// the HKDF-derived DEK, not the client-supplied cipher.
    #[tokio::test]
    async fn backcompat_register_delegate_wire_still_works()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;

        let delegate = Delegate::from((&vec![126].into(), &vec![].into()));
        // Client-supplied cipher/nonce: server-side these are ignored.
        let (client_cipher, client_nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), client_cipher, client_nonce)?;
        let secret_id = SecretsId::new(vec![127]);
        let plaintext = b"register-then-write".to_vec();
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(plaintext.clone()),
        )?;
        let recovered = store
            .get_secret(delegate.key(), &secret_id, SecretScope::Local)?
            .to_vec();
        assert_eq!(recovered, plaintext);
        Ok(())
    }

    /// #5265: a client-supplied `RegisterDelegate` cipher is DISCARDED, not
    /// installed. Since #4140 / #4146 the per-delegate DEK is always
    /// `HKDF-SHA256(salt = delegate, ikm = node KEK)`; honouring a client key
    /// would let a malicious or buggy client substitute a key the operator
    /// does not control.
    ///
    /// `backcompat_register_delegate_wire_still_works` above cannot catch a
    /// regression here: it only round-trips store→get, which succeeds whether
    /// the DEK is derived or client-supplied. This test instead pins WHICH key
    /// is in play, on both halves of the claim:
    ///
    /// - the entry `register_delegate` caches, read before any write so
    ///   `cipher_for`'s own insert cannot stand in for it, is the derived DEK
    ///   and carries the derived `legacy_nonce` rather than the client's;
    /// - the blob that lands on disk decrypts under the derived DEK and NOT
    ///   under the cipher the client passed.
    #[tokio::test]
    async fn register_delegate_discards_client_supplied_cipher()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;

        let delegate = Delegate::from((&vec![210].into(), &vec![].into()));
        let (client_cipher, client_nonce) = fresh_cipher();
        let client_encryption = Encryption {
            cipher: client_cipher.clone(),
            legacy_nonce: client_nonce,
        };
        // The derived DEK the node will actually use, captured BEFORE
        // registration so the assertions below cannot be satisfied by
        // whatever `register_delegate` happened to cache.
        let derived_encryption = store.derive_delegate_dek(delegate.key());

        store.register_delegate(delegate.key().clone(), client_cipher, client_nonce)?;

        // Inspect the cache entry `register_delegate` installed BEFORE any
        // `store_secret` runs. `store_secret` goes through `cipher_for`, which
        // inserts the derived DEK if the key is absent — so a cache read taken
        // AFTER a write would be satisfied by `cipher_for`'s insert and would
        // say nothing about what `register_delegate` did.
        {
            let cached = store
                .ciphers
                .get(delegate.key())
                .expect("register_delegate must pre-warm the cipher cache");

            // `Encryption` has no `PartialEq`, so compare the keys by use:
            // a probe sealed under the derived DEK must open under the cached
            // entry, and one sealed under the client's cipher must not.
            let probe_nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);
            let probe = b"cache-entry-probe".as_ref();
            let sealed_by_derived = derived_encryption
                .cipher
                .encrypt(&probe_nonce, probe)
                .expect("probe encrypt under derived DEK");
            assert_eq!(
                cached
                    .cipher
                    .decrypt(&probe_nonce, sealed_by_derived.as_ref())
                    .ok()
                    .as_deref(),
                Some(probe),
                "register_delegate must cache the HKDF-derived DEK"
            );
            let sealed_by_client = client_encryption
                .cipher
                .encrypt(&probe_nonce, probe)
                .expect("probe encrypt under client cipher");
            assert!(
                cached
                    .cipher
                    .decrypt(&probe_nonce, sealed_by_client.as_ref())
                    .is_err(),
                "register_delegate must NOT cache the client-supplied cipher (#5265)"
            );

            // The NONCE half of the same claim. Nothing above would notice a
            // regression that kept the derived cipher but stored the client's
            // nonce, and `legacy_nonce` is consulted by the raw-AEAD legacy
            // decrypt tier — so pin it explicitly.
            assert_eq!(
                cached.legacy_nonce.as_slice(),
                derived_encryption.legacy_nonce.as_slice(),
                "cached legacy_nonce must be the derived value"
            );
            assert_ne!(
                cached.legacy_nonce.as_slice(),
                client_nonce.as_slice(),
                "client-supplied RegisterDelegate nonce must be discarded too (#5265)"
            );
        }

        let secret_id = SecretsId::new(vec![211]);
        let plaintext = b"discarded-client-cipher".to_vec();
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(plaintext.clone()),
        )?;

        let blob = std::fs::read(
            secrets_dir
                .join(delegate.key().encode())
                .join(secret_id.encode()),
        )?;

        // The blob is under the HKDF-derived DEK.
        let under_derived =
            decrypt_secret_blob(&derived_encryption, &[], None, &blob, &secret_id.encode())
                .expect("blob must decrypt under the HKDF-derived DEK")
                .to_vec();
        assert_eq!(
            under_derived, plaintext,
            "secret written after register_delegate must be encrypted with the derived DEK"
        );

        // ...and NOT under the cipher the client supplied. This is the
        // assertion that fails if `register_delegate` ever starts honouring
        // the client-supplied cipher again.
        assert!(
            decrypt_secret_blob(&client_encryption, &[], None, &blob, &secret_id.encode()).is_err(),
            "client-supplied RegisterDelegate cipher must be discarded, never installed as the \
             delegate DEK (#5265)"
        );

        Ok(())
    }

    /// Every secret blob landed at rest MUST be 0o600 on Unix and live
    /// under a 0o700 directory tree. `File::create` (the previous
    /// landing path) would have inherited the process umask and on a
    /// default-umask host (0o022) left the active blob, snapshot blobs,
    /// and parent directories world-readable. Pin the tighter mode for
    /// both the freshly-created and the legacy-umask migration cases.
    #[cfg(unix)]
    #[tokio::test]
    async fn secret_files_are_owner_only_on_unix() -> Result<(), Box<dyn std::error::Error>> {
        use std::os::unix::fs::PermissionsExt;
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        // Simulate a pre-tightening operator: world-readable umask
        // applied to the secrets root. SecretsStore::new must chmod it
        // back to 0o700.
        std::fs::create_dir_all(&secrets_dir)?;
        std::fs::set_permissions(&secrets_dir, std::fs::Permissions::from_mode(0o755))?;

        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;

        // Root dir tightened.
        let root_mode = std::fs::metadata(&secrets_dir)?.permissions().mode() & 0o777;
        assert_eq!(
            root_mode, 0o700,
            "secrets root must be 0o700, got {root_mode:o}"
        );

        let delegate = Delegate::from((&vec![200].into(), &vec![].into()));
        let (cipher, nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), cipher, nonce)?;
        let secret_id = SecretsId::new(vec![201]);

        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"v1".to_vec()),
        )?;
        std::thread::sleep(Duration::from_millis(5));
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"v2".to_vec()),
        )?;

        let delegate_dir = secrets_dir.join(delegate.key().encode());
        let secret_file = delegate_dir.join(secret_id.encode());
        let snap_dir = delegate_dir.join(".snapshots").join(secret_id.encode());

        let delegate_mode = std::fs::metadata(&delegate_dir)?.permissions().mode() & 0o777;
        assert_eq!(
            delegate_mode, 0o700,
            "delegate dir must be 0o700, got {delegate_mode:o}"
        );
        let snap_dir_mode = std::fs::metadata(&snap_dir)?.permissions().mode() & 0o777;
        assert_eq!(
            snap_dir_mode, 0o700,
            "snapshot dir must be 0o700, got {snap_dir_mode:o}"
        );

        let secret_mode = std::fs::metadata(&secret_file)?.permissions().mode() & 0o777;
        assert_eq!(
            secret_mode, 0o600,
            "active secret file must be 0o600, got {secret_mode:o}"
        );

        // Each snapshot blob (hard-linked from the prior active file)
        // must inherit 0o600 because the active write created it that way.
        for entry in std::fs::read_dir(&snap_dir)? {
            let entry = entry?;
            let mode = entry.metadata()?.permissions().mode() & 0o777;
            assert_eq!(
                mode,
                0o600,
                "snapshot file {} must be 0o600, got {mode:o}",
                entry.path().display()
            );
        }
        Ok(())
    }

    /// `Debug` for `Secrets` MUST NOT print the cipher or nonce bytes
    /// — accidental `tracing::debug!(secrets = ?cfg.secrets, ...)` would
    /// otherwise leak the entire AEAD key into logs.
    #[test]
    fn debug_format_redacts_cipher_and_nonce() {
        let secrets = crate::config::Secrets {
            transport_keypair: crate::transport::TransportKeypair::new(),
            transport_keypair_path: None,
            nonce: [0xAA; 24],
            nonce_path: None,
            cipher: [0xBB; 32],
            cipher_path: None,
            host_key_store: None,
        };
        let rendered = format!("{secrets:?}");
        // The raw bytes must not appear in any form a casual reader
        // could reconstruct the key from. Check both hex and decimal
        // representations of the marker bytes.
        assert!(
            !rendered.contains("AA"),
            "nonce hex byte leaked: {rendered}"
        );
        assert!(
            !rendered.contains("BB"),
            "cipher hex byte leaked: {rendered}"
        );
        assert!(
            !rendered.contains("170"),
            "nonce decimal byte leaked: {rendered}"
        );
        assert!(
            !rendered.contains("187"),
            "cipher decimal byte leaked: {rendered}"
        );
        // And the redaction marker IS present so reviewers can see the
        // field was deliberately hidden (not just stripped).
        assert!(
            rendered.contains("redacted"),
            "expected redaction marker: {rendered}"
        );
    }

    /// Round-trip sanity for the `Zeroizing<Vec<u8>>` boundary: the
    /// wrapper must not alter the bytes on the way in or out.
    #[tokio::test]
    async fn zeroizing_roundtrip_preserves_plaintext() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir, Default::default(), db)?;

        let delegate = Delegate::from((&vec![210].into(), &vec![].into()));
        let (cipher, nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), cipher, nonce)?;
        let secret_id = SecretsId::new(vec![211]);

        let plaintext: Vec<u8> = (0u8..=255).collect();
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(plaintext.clone()),
        )?;
        let recovered = store.get_secret(delegate.key(), &secret_id, SecretScope::Local)?;
        // Compare via Deref so we exercise the Zeroizing<Vec<u8>> handle
        // the caller actually receives.
        assert_eq!(recovered.as_slice(), plaintext.as_slice());
        Ok(())
    }

    // =========================================================================
    // PER-USER DIMENSION (P1 of #4381)
    // =========================================================================
    //
    // The `User` scope is INERT in production (no caller constructs one yet).
    // These tests are the acceptance gate for the storage layer: they prove
    // (a) the Local path is byte-for-byte unchanged, (b) cross-user isolation
    // holds, (c) the ReDb back-compat / separation is correct, (d) the user
    // DEK is node-KEK-independent, and (e) the token helpers are
    // domain-separated.

    /// Helper: a fresh 32-byte dek_secret for a user. Distinct values yield
    /// distinct DEKs.
    fn user_dek(byte: u8) -> Zeroizing<[u8; 32]> {
        Zeroizing::new([byte; 32])
    }

    /// NO-REGRESSION: a `Local` write lands at the EXACT pre-#4381 on-disk
    /// path (`secrets_dir/<delegate>/<secret_id>`, no `users/` segment) and
    /// the blob is the canonical `[VERSION_V1][24-byte nonce][AEAD]` layout.
    /// This is the explicit "byte-for-byte identical" assertion the acceptance
    /// gate requires.
    #[tokio::test]
    async fn local_scope_uses_legacy_path_and_blob_layout() -> Result<(), Box<dyn std::error::Error>>
    {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;

        let delegate = Delegate::from((&vec![230].into(), &vec![].into()));
        let secret_id = SecretsId::new(vec![231]);
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"local-value".to_vec()),
        )?;

        // EXACT legacy path: secrets_dir/<delegate>/<secret_id>, no `users/`.
        let legacy_path = secrets_dir
            .join(delegate.key().encode())
            .join(secret_id.encode());
        assert!(
            legacy_path.exists(),
            "Local secret must land at the unchanged legacy path {}",
            legacy_path.display()
        );
        // There must be NO `users/` directory created by a Local write.
        let users_dir = secrets_dir.join(delegate.key().encode()).join("users");
        assert!(
            !users_dir.exists(),
            "a Local write must not create a users/ directory"
        );

        // Canonical blob layout.
        let blob = std::fs::read(&legacy_path)?;
        assert_eq!(
            blob.first().copied(),
            Some(VERSION_V1),
            "Local blob must keep the VERSION_V1 header"
        );
        assert!(
            blob.len() >= HEADER_LEN + 16,
            "Local blob must be [VER][24-nonce][AEAD>=16]; got {} bytes",
            blob.len()
        );

        // Round-trips through the Local read path.
        assert_eq!(
            store
                .get_secret(delegate.key(), &secret_id, SecretScope::Local)?
                .to_vec(),
            b"local-value".to_vec()
        );
        Ok(())
    }

    /// NO-REGRESSION: a `Local` write touches ONLY the single-user ReDb table
    /// (`secrets_index`); the per-user table stays empty. Conversely a `User`
    /// write touches ONLY the per-user table and leaves the single-user table
    /// empty. Proves the schemas are disjoint.
    #[tokio::test]
    async fn local_and_user_writes_touch_disjoint_redb_tables()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;

        let delegate = Delegate::from((&vec![232].into(), &vec![].into()));
        let secret_id = SecretsId::new(vec![233]);
        let alice = UserId::new([1u8; 32]);
        let alice_dek = user_dek(0x11);

        // Local write: single-user table populated, per-user table empty.
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"L".to_vec()),
        )?;
        let local_index = store
            .db
            .get_secrets_index(delegate.key())?
            .unwrap_or_default();
        assert!(
            local_index.contains(secret_id.hash()),
            "Local write must populate the single-user index"
        );
        let user_index_after_local = store
            .db
            .get_user_secrets_index(delegate.key(), alice.as_bytes())?
            .unwrap_or_default();
        assert!(
            user_index_after_local.is_empty(),
            "Local write must NOT touch the per-user index"
        );

        // User write: per-user table populated, single-user index unchanged.
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::User {
                id: &alice,
                dek_secret: &alice_dek,
            },
            Zeroizing::new(b"U".to_vec()),
        )?;
        let user_index = store
            .db
            .get_user_secrets_index(delegate.key(), alice.as_bytes())?
            .unwrap_or_default();
        assert!(
            user_index.contains(secret_id.hash()),
            "User write must populate the per-user index"
        );
        // Single-user index is exactly what the Local write left — the User
        // write didn't add or remove anything there.
        let local_index_after_user = store
            .db
            .get_secrets_index(delegate.key())?
            .unwrap_or_default();
        assert_eq!(
            local_index, local_index_after_user,
            "User write must not perturb the single-user index"
        );
        Ok(())
    }

    /// ADVERSARIAL cross-user isolation. A secret written under user A:
    ///   - is unreadable under user B (wrong dek_secret → AEAD failure),
    ///   - is absent from B's namespace (different on-disk path),
    ///   - is invisible to the Local scope and vice-versa,
    ///   - holds an independent value from the SAME SecretsId under user B.
    #[tokio::test]
    async fn cross_user_isolation() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;

        let delegate = Delegate::from((&vec![240].into(), &vec![].into()));
        let secret_id = SecretsId::new(vec![241]);

        let alice = UserId::new([0xAA; 32]);
        let bob = UserId::new([0xBB; 32]);
        let alice_dek = user_dek(0xA1);
        let bob_dek = user_dek(0xB1);

        // Same SecretsId, three independent values across Local / A / B.
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"local-secret".to_vec()),
        )?;
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::User {
                id: &alice,
                dek_secret: &alice_dek,
            },
            Zeroizing::new(b"alice-secret".to_vec()),
        )?;
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::User {
                id: &bob,
                dek_secret: &bob_dek,
            },
            Zeroizing::new(b"bob-secret".to_vec()),
        )?;

        // Each scope reads back its own independent value.
        assert_eq!(
            store
                .get_secret(delegate.key(), &secret_id, SecretScope::Local)?
                .to_vec(),
            b"local-secret".to_vec()
        );
        assert_eq!(
            store
                .get_secret(
                    delegate.key(),
                    &secret_id,
                    SecretScope::User {
                        id: &alice,
                        dek_secret: &alice_dek
                    }
                )?
                .to_vec(),
            b"alice-secret".to_vec()
        );
        assert_eq!(
            store
                .get_secret(
                    delegate.key(),
                    &secret_id,
                    SecretScope::User {
                        id: &bob,
                        dek_secret: &bob_dek
                    }
                )?
                .to_vec(),
            b"bob-secret".to_vec()
        );

        // Reading A's namespace with B's dek_secret (right id, wrong key)
        // MUST fail with an AEAD error, not silently return another value.
        let err = store
            .get_secret(
                delegate.key(),
                &secret_id,
                SecretScope::User {
                    id: &alice,
                    dek_secret: &bob_dek,
                },
            )
            .expect_err("A's secret must not decrypt under B's dek_secret");
        assert!(
            matches!(err, SecretStoreError::Encryption(_)),
            "wrong dek_secret must surface Encryption error, got {err:?}"
        );

        // A user C who never wrote anything has no file at their path → the
        // secret is absent (MissingSecret), proving namespace separation by
        // path as well as by key.
        let carol = UserId::new([0xCC; 32]);
        let carol_dek = user_dek(0xC1);
        let absent = store.get_secret(
            delegate.key(),
            &secret_id,
            SecretScope::User {
                id: &carol,
                dek_secret: &carol_dek,
            },
        );
        assert!(
            matches!(absent, Err(SecretStoreError::MissingSecret(_))),
            "an unwritten user namespace must be MissingSecret, got {absent:?}"
        );

        // On-disk paths are physically distinct, and the `users/<id>` dirs
        // exist only for users that were written.
        let local_file = secrets_dir
            .join(delegate.key().encode())
            .join(secret_id.encode());
        let alice_file = secrets_dir
            .join(delegate.key().encode())
            .join("users")
            .join(alice.encode())
            .join(secret_id.encode());
        let bob_file = secrets_dir
            .join(delegate.key().encode())
            .join("users")
            .join(bob.encode())
            .join(secret_id.encode());
        assert!(local_file.exists() && alice_file.exists() && bob_file.exists());
        assert!(
            local_file != alice_file && alice_file != bob_file,
            "each scope must occupy a distinct on-disk path"
        );
        let carol_dir = secrets_dir
            .join(delegate.key().encode())
            .join("users")
            .join(carol.encode());
        assert!(
            !carol_dir.exists(),
            "no directory should exist for a user who never wrote"
        );
        Ok(())
    }

    /// Removing a User secret leaves the same-`SecretsId` Local secret and a
    /// second user's secret intact (independent delete domains).
    #[tokio::test]
    async fn remove_user_secret_is_scoped() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;

        let delegate = Delegate::from((&vec![242].into(), &vec![].into()));
        let secret_id = SecretsId::new(vec![243]);
        let alice = UserId::new([0xA0; 32]);
        let bob = UserId::new([0xB0; 32]);
        let alice_dek = user_dek(0xA2);
        let bob_dek = user_dek(0xB2);

        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"L".to_vec()),
        )?;
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::User {
                id: &alice,
                dek_secret: &alice_dek,
            },
            Zeroizing::new(b"A".to_vec()),
        )?;
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::User {
                id: &bob,
                dek_secret: &bob_dek,
            },
            Zeroizing::new(b"B".to_vec()),
        )?;

        // Remove ONLY Alice's.
        store.remove_secret(
            delegate.key(),
            &secret_id,
            SecretScope::User {
                id: &alice,
                dek_secret: &alice_dek,
            },
        )?;

        // Alice gone (file + index), Local + Bob intact.
        assert!(matches!(
            store.get_secret(
                delegate.key(),
                &secret_id,
                SecretScope::User {
                    id: &alice,
                    dek_secret: &alice_dek
                }
            ),
            Err(SecretStoreError::MissingSecret(_))
        ));
        assert!(
            store
                .db
                .get_user_secrets_index(delegate.key(), alice.as_bytes())?
                .unwrap_or_default()
                .is_empty(),
            "Alice's per-user index entry must be cleared"
        );
        assert_eq!(
            store
                .get_secret(delegate.key(), &secret_id, SecretScope::Local)?
                .to_vec(),
            b"L".to_vec(),
            "Local secret must survive a User remove"
        );
        assert_eq!(
            store
                .get_secret(
                    delegate.key(),
                    &secret_id,
                    SecretScope::User {
                        id: &bob,
                        dek_secret: &bob_dek
                    }
                )?
                .to_vec(),
            b"B".to_vec(),
            "Bob's secret must survive Alice's remove"
        );
        Ok(())
    }

    /// ReDb back-compat: a database that already holds a single-user
    /// (`secrets_index`) entry written by pre-#4381 code loads correctly,
    /// adding User entries does not perturb the Local entry, and User secrets
    /// round-trip across a full store reopen (drop + reconstruct).
    #[tokio::test]
    async fn redb_backcompat_and_user_roundtrip_across_reopen()
    -> Result<(), Box<dyn std::error::Error>> {
        // SAFETY: nextest per-process isolation — force the deterministic file
        // KEK backend so the Local DEK survives the reopen.
        unsafe {
            std::env::remove_var("CREDENTIALS_DIRECTORY");
        }
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db_path = temp_dir.path().to_path_buf();

        let delegate = Delegate::from((&vec![250].into(), &vec![].into()));
        let local_id = SecretsId::new(vec![251]);
        let user_id_secret = SecretsId::new(vec![252]);
        let alice = UserId::new([0x5A; 32]);
        let alice_dek = user_dek(0x5A);

        // --- First start: write a Local secret (the "pre-#4381" data) and a
        //     User secret, then drop. ---
        {
            let db = create_test_db(&db_path).await;
            let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
            store.store_secret(
                delegate.key(),
                &local_id,
                SecretScope::Local,
                Zeroizing::new(b"legacy-local".to_vec()),
            )?;

            // Snapshot the single-user index BEFORE any User write.
            let local_index_before = store
                .db
                .get_secrets_index(delegate.key())?
                .unwrap_or_default();
            assert!(local_index_before.contains(local_id.hash()));

            store.store_secret(
                delegate.key(),
                &user_id_secret,
                SecretScope::User {
                    id: &alice,
                    dek_secret: &alice_dek,
                },
                Zeroizing::new(b"alice-persisted".to_vec()),
            )?;

            // Adding the User entry didn't change the single-user index.
            let local_index_after = store
                .db
                .get_secrets_index(delegate.key())?
                .unwrap_or_default();
            assert_eq!(
                local_index_before, local_index_after,
                "User write must not perturb the persisted single-user index"
            );
        }

        // --- Second start: reopen the SAME secrets_dir + DB. ---
        let db = create_test_db(&db_path).await;
        let store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;

        // Local secret still readable (HKDF re-derive from persisted KEK).
        assert_eq!(
            store
                .get_secret(delegate.key(), &local_id, SecretScope::Local)?
                .to_vec(),
            b"legacy-local".to_vec(),
            "pre-existing Local secret must remain readable after reopen"
        );
        // User secret still readable (DEK re-derived from the same dek_secret).
        assert_eq!(
            store
                .get_secret(
                    delegate.key(),
                    &user_id_secret,
                    SecretScope::User {
                        id: &alice,
                        dek_secret: &alice_dek
                    }
                )?
                .to_vec(),
            b"alice-persisted".to_vec(),
            "User secret must round-trip across a store reopen"
        );

        assert_eq!(
            store.user_index(delegate.key(), &alice)?,
            vec![*user_id_secret.hash()],
            "the per-user index must survive a store reopen"
        );
        Ok(())
    }

    /// DEK correctness: same `(delegate, dek_secret)` → same key; different
    /// `dek_secret` → different key/ciphertext; the user DEK is independent of
    /// the node KEK (a User secret stays decryptable with the same dek_secret
    /// even after the node KEK changes between store reopens).
    #[tokio::test]
    async fn user_dek_deterministic_and_kek_independent() -> Result<(), Box<dyn std::error::Error>>
    {
        // SAFETY: nextest per-process isolation — deterministic file KEK.
        unsafe {
            std::env::remove_var("CREDENTIALS_DIRECTORY");
        }
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;

        let delegate = Delegate::from((&vec![160].into(), &vec![].into()));
        let dek_a = user_dek(0x01);
        let dek_b = user_dek(0x02);

        // Determinism: same (delegate, dek_secret) yields byte-identical
        // ciphertext for a fixed (nonce, plaintext).
        let nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);
        let pt = b"user-dek-determinism".as_slice();
        let enc_a1 = store.derive_user_dek(delegate.key(), &dek_a);
        let enc_a2 = store.derive_user_dek(delegate.key(), &dek_a);
        let ct_a1 = enc_a1.cipher.encrypt(&nonce, pt).expect("encrypt");
        let ct_a2 = enc_a2.cipher.encrypt(&nonce, pt).expect("encrypt");
        assert_eq!(
            ct_a1, ct_a2,
            "same (delegate, dek_secret) must yield the same user DEK"
        );

        // Different dek_secret → different DEK → different ciphertext.
        let enc_b = store.derive_user_dek(delegate.key(), &dek_b);
        let ct_b = enc_b.cipher.encrypt(&nonce, pt).expect("encrypt");
        assert_ne!(
            ct_a1, ct_b,
            "different dek_secret must yield a different user DEK"
        );

        // The user DEK must NOT depend on the node KEK: a store whose KEK
        // differs derives the SAME user DEK for the same (delegate,
        // dek_secret). Construct a second store in a SEPARATE secrets_dir so
        // it provisions a fresh, different node KEK.
        let secrets_dir2 = temp_dir.path().join("secrets-store-test-2");
        std::fs::create_dir_all(&secrets_dir2)?;
        let db2_dir = temp_dir.path().join("db2");
        std::fs::create_dir_all(&db2_dir)?;
        let db2 = create_test_db(&db2_dir).await;
        let store2 = SecretsStore::new(secrets_dir2, Default::default(), db2)?;
        // Sanity: the two stores really do have different node KEKs (so the
        // Local DEKs would differ) — proven by different Local ciphertext.
        let local1 = store.derive_delegate_dek(delegate.key());
        let local2 = store2.derive_delegate_dek(delegate.key());
        let lct1 = local1.cipher.encrypt(&nonce, pt).expect("encrypt");
        let lct2 = local2.cipher.encrypt(&nonce, pt).expect("encrypt");
        assert_ne!(
            lct1, lct2,
            "test precondition: the two stores must have distinct node KEKs"
        );
        // Despite distinct KEKs, the user DEK is identical.
        let enc_a_store2 = store2.derive_user_dek(delegate.key(), &dek_a);
        let ct_a_store2 = enc_a_store2.cipher.encrypt(&nonce, pt).expect("encrypt");
        assert_eq!(
            ct_a1, ct_a_store2,
            "user DEK must be independent of the node KEK"
        );
        Ok(())
    }

    /// End-to-end KEK-independence at the secret level: a User secret written
    /// by one store is decryptable by a DIFFERENT store (different node KEK)
    /// given only the same dek_secret, when the on-disk file is moved into the
    /// second store's tree. This models the P3 export/import portability the
    /// design is built for.
    #[tokio::test]
    async fn user_secret_portable_across_nodes() -> Result<(), Box<dyn std::error::Error>> {
        // SAFETY: nextest per-process isolation. The env mutation is confined
        // to this test process and not restored because the process exits when
        // the test ends. Clearing CREDENTIALS_DIRECTORY forces the file KEK
        // backend so each node provisions a deterministic, distinct node KEK.
        unsafe {
            std::env::remove_var("CREDENTIALS_DIRECTORY");
        }
        let temp_dir = tempfile::tempdir()?;

        let dir1 = temp_dir.path().join("node1-secrets");
        let dir2 = temp_dir.path().join("node2-secrets");
        let db1_dir = temp_dir.path().join("db-node1");
        let db2_dir = temp_dir.path().join("db-node2");
        std::fs::create_dir_all(&dir1)?;
        std::fs::create_dir_all(&dir2)?;
        std::fs::create_dir_all(&db1_dir)?;
        std::fs::create_dir_all(&db2_dir)?;

        let delegate = Delegate::from((&vec![161].into(), &vec![].into()));
        let secret_id = SecretsId::new(vec![163]);
        let alice = UserId::new([0x77; 32]);
        let alice_dek = user_dek(0x77);

        // Node 1 writes the user secret.
        let db1 = create_test_db(&db1_dir).await;
        let mut store1 = SecretsStore::new(dir1.clone(), Default::default(), db1)?;
        store1.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::User {
                id: &alice,
                dek_secret: &alice_dek,
            },
            Zeroizing::new(b"portable-payload".to_vec()),
        )?;

        // Copy the on-disk blob into node 2's tree at the SAME relative path.
        let rel = std::path::Path::new(&delegate.key().encode())
            .join("users")
            .join(alice.encode())
            .join(secret_id.encode());
        let src = dir1.join(&rel);
        let dst = dir2.join(&rel);
        std::fs::create_dir_all(dst.parent().unwrap())?;
        std::fs::copy(&src, &dst)?;

        // Node 2 has a DIFFERENT node KEK but the same dek_secret → decrypts.
        let db2 = create_test_db(&db2_dir).await;
        let store2 = SecretsStore::new(dir2.clone(), Default::default(), db2)?;
        let recovered = store2
            .get_secret(
                delegate.key(),
                &secret_id,
                SecretScope::User {
                    id: &alice,
                    dek_secret: &alice_dek,
                },
            )?
            .to_vec();
        assert_eq!(
            recovered,
            b"portable-payload".to_vec(),
            "User secret must be portable: decryptable on another node with the same dek_secret"
        );
        Ok(())
    }

    /// Domain separation of the token-derivation helpers:
    /// `user_id(token) != user_dek_secret(token)` for any token, and both are
    /// deterministic in the token.
    #[test]
    fn token_helpers_are_domain_separated_and_deterministic() {
        for token in [&b""[..], b"t", b"a-much-longer-bearer-token-value"] {
            let id = user_id(token);
            let dek = user_dek_secret(token);
            // Distinct domains → distinct outputs for the same token.
            assert_ne!(
                id.as_bytes(),
                &*dek,
                "user_id and user_dek_secret must differ for token {token:?}"
            );
            // Deterministic.
            assert_eq!(
                id.as_bytes(),
                user_id(token).as_bytes(),
                "user_id must be deterministic"
            );
            assert_eq!(
                &*dek,
                &*user_dek_secret(token),
                "user_dek_secret must be deterministic"
            );
        }

        // Different tokens → different ids (sanity, not a collision proof).
        assert_ne!(
            user_id(b"alice").as_bytes(),
            user_id(b"bob").as_bytes(),
            "distinct tokens should map to distinct user ids"
        );
    }

    /// A User secret, like a Local one, must be 0o600 under a 0o700 tree —
    /// including the new `users/<user_id>/` directories.
    #[cfg(unix)]
    #[tokio::test]
    async fn user_secret_files_are_owner_only_on_unix() -> Result<(), Box<dyn std::error::Error>> {
        use std::os::unix::fs::PermissionsExt;
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;

        let delegate = Delegate::from((&vec![170].into(), &vec![].into()));
        let secret_id = SecretsId::new(vec![172]);
        let alice = UserId::new([0x90; 32]);
        let alice_dek = user_dek(0x90);

        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::User {
                id: &alice,
                dek_secret: &alice_dek,
            },
            Zeroizing::new(b"v1".to_vec()),
        )?;

        let delegate_dir = secrets_dir.join(delegate.key().encode());
        let users_dir = delegate_dir.join("users");
        let user_dir = users_dir.join(alice.encode());
        let secret_file = user_dir.join(secret_id.encode());

        let mode = |p: &std::path::Path| -> std::io::Result<u32> {
            Ok(std::fs::metadata(p)?.permissions().mode() & 0o777)
        };

        // EVERY directory segment from <delegate> down to the leaf must be
        // owner-only, not just the leaf. `create_dir_all` materializes the
        // intermediate `<delegate>` and `<delegate>/users` under the umask
        // (typically 0o755); the fix tightens the whole tree. Without it,
        // these two intermediates would be world-traversable and a local
        // user could enumerate the per-user id tags under `users/`.
        assert_eq!(
            mode(&delegate_dir)?,
            0o700,
            "<delegate> dir must be 0o700, got {:o}",
            mode(&delegate_dir)?
        );
        assert_eq!(
            mode(&users_dir)?,
            0o700,
            "<delegate>/users dir must be 0o700, got {:o}",
            mode(&users_dir)?
        );
        assert_eq!(
            mode(&user_dir)?,
            0o700,
            "users/<id> dir must be 0o700, got {:o}",
            mode(&user_dir)?
        );
        assert_eq!(
            mode(&secret_file)?,
            0o600,
            "user secret file must be 0o600, got {:o}",
            mode(&secret_file)?
        );
        Ok(())
    }

    /// Per-user secret-value snapshots are DISABLED (#4561): a second `User`
    /// write does NOT create snapshot history (so a hosted user can't grow an
    /// unbounded `.snapshots/` tree under the quota), while a same-`SecretsId`
    /// `Local` secret is unaffected and still keeps its own history. This
    /// replaces the pre-#4561 behavior where User writes also snapshotted; the
    /// change is intentional (hosted users are transient and don't need
    /// overwrite/rollback history — see `store_secret`'s `take_snapshots`).
    #[tokio::test]
    async fn user_scope_writes_do_not_snapshot_local_still_does()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir, Default::default(), db)?;

        let delegate = Delegate::from((&vec![180].into(), &vec![].into()));
        let secret_id = SecretsId::new(vec![181]);
        let alice = UserId::new([0xA5; 32]);
        let alice_dek = user_dek(0xA5);
        let user_scope = || SecretScope::User {
            id: &alice,
            dek_secret: &alice_dek,
        };

        // First User write: no prior value, nothing to snapshot regardless.
        store.store_secret(
            delegate.key(),
            &secret_id,
            user_scope(),
            Zeroizing::new(b"user-v1".to_vec()),
        )?;
        assert!(
            store
                .list_snapshots(delegate.key(), &secret_id, user_scope())?
                .is_empty(),
            "first User write must not create a snapshot"
        );

        std::thread::sleep(Duration::from_millis(5));

        // Second User write (distinct value): WOULD have snapshotted pre-#4561,
        // but per-user snapshots are now disabled — still no history.
        store.store_secret(
            delegate.key(),
            &secret_id,
            user_scope(),
            Zeroizing::new(b"user-v2".to_vec()),
        )?;
        assert!(
            store
                .list_snapshots(delegate.key(), &secret_id, user_scope())?
                .is_empty(),
            "per-user overwrite must NOT snapshot (disabled for hosted users, #4561)"
        );
        // The overwrite still applied: active value is v2.
        assert_eq!(
            store
                .get_secret(delegate.key(), &secret_id, user_scope())?
                .to_vec(),
            b"user-v2".to_vec(),
            "the overwrite itself must still take effect"
        );

        // A same-SecretsId LOCAL secret still snapshots on overwrite (Local
        // behavior is byte-for-byte unchanged).
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"local-v1".to_vec()),
        )?;
        std::thread::sleep(Duration::from_millis(5));
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"local-v2".to_vec()),
        )?;
        assert_eq!(
            store
                .list_snapshots(delegate.key(), &secret_id, SecretScope::Local)?
                .len(),
            1,
            "Local overwrite must still snapshot the prior version (unchanged)"
        );
        Ok(())
    }

    /// Two DISTINCT users sharing the SAME `dek_secret` still get fully
    /// independent secrets. The per-user DEK is `f(delegate, dek_secret)` and
    /// is INTENTIONALLY independent of the `UserId` (see `derive_user_dek`):
    /// isolation between these two users therefore rests entirely on the
    /// `users/<id>/` PATH separation, NOT on the crypto. A future reader who
    /// assumes the id is folded into the DEK would be wrong — this test pins
    /// that the path is what keeps them apart.
    #[tokio::test]
    async fn same_dek_secret_distinct_users_isolated_only_by_path()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;

        let delegate = Delegate::from((&vec![190].into(), &vec![].into()));
        let secret_id = SecretsId::new(vec![191]);

        // Two distinct ids, ONE shared dek_secret.
        let alice = UserId::new([0x01; 32]);
        let bob = UserId::new([0x02; 32]);
        let shared_dek = user_dek(0xDE);

        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::User {
                id: &alice,
                dek_secret: &shared_dek,
            },
            Zeroizing::new(b"alice-value".to_vec()),
        )?;
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::User {
                id: &bob,
                dek_secret: &shared_dek,
            },
            Zeroizing::new(b"bob-value".to_vec()),
        )?;

        // Distinct on-disk paths (the only thing separating them).
        let alice_file = secrets_dir
            .join(delegate.key().encode())
            .join("users")
            .join(alice.encode())
            .join(secret_id.encode());
        let bob_file = secrets_dir
            .join(delegate.key().encode())
            .join("users")
            .join(bob.encode())
            .join(secret_id.encode());
        assert_ne!(
            alice_file, bob_file,
            "distinct users must occupy distinct on-disk paths"
        );
        assert!(alice_file.exists() && bob_file.exists());

        // Independent values read back per user despite the shared dek_secret.
        assert_eq!(
            store
                .get_secret(
                    delegate.key(),
                    &secret_id,
                    SecretScope::User {
                        id: &alice,
                        dek_secret: &shared_dek
                    }
                )?
                .to_vec(),
            b"alice-value".to_vec()
        );
        assert_eq!(
            store
                .get_secret(
                    delegate.key(),
                    &secret_id,
                    SecretScope::User {
                        id: &bob,
                        dek_secret: &shared_dek
                    }
                )?
                .to_vec(),
            b"bob-value".to_vec()
        );
        Ok(())
    }

    /// Pin the path-non-collision claim documented on `scope_dir`: the
    /// `users/` segment that namespaces per-user secrets can never collide
    /// with a real `SecretsId` on-disk name, because a bs58-encoded 32-byte
    /// hash is never the ASCII string "users".
    #[test]
    fn secrets_id_encode_never_collides_with_users_segment() {
        for seed in [0u8, 1, 42, 0xAA, 0xFF] {
            let id = SecretsId::new(vec![seed; 4]);
            assert_ne!(
                id.encode(),
                "users",
                "a SecretsId must never encode to the reserved `users/` path segment"
            );
        }
    }

    /// An export run on an executor whose in-memory index never saw the write
    /// (every delegate write happens on the node's one delegate executor; the
    /// hosted export runs on a pooled one) still recovers the delegate's REAL
    /// code_hash, from the shared ReDb index, rather than the placeholder.
    ///
    /// FALSIFY: drop the `code_hash_from_db` fallback in the walk; the
    /// exported key carries the placeholder code_hash.
    #[tokio::test]
    async fn export_recovers_code_hash_written_by_another_executor()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;

        let delegate = Delegate::from((&vec![72].into(), &vec![].into()));
        let (cipher, nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), cipher, nonce)?;
        store.store_secret(
            delegate.key(),
            &SecretsId::new(vec![73]),
            SecretScope::Local,
            Zeroizing::new(b"value".to_vec()),
        )?;
        // Another executor's store: same ReDb and directory, but its
        // in-memory index does not have the entry.
        store.key_to_secret_part.remove(delegate.key());

        let entries = store.export_scope_entries(SecretScope::Local)?;
        assert_eq!(entries.len(), 1);
        assert_eq!(
            entries[0].delegate_key.code_hash(),
            delegate.key().code_hash(),
            "the exported key must carry the delegate's real code_hash"
        );
        Ok(())
    }

    /// The same for a USER scope, which has no in-memory index: the code hash
    /// comes from the per-user ReDb rows of the requesting user.
    ///
    /// FALSIFY: as above.
    #[tokio::test]
    async fn user_export_recovers_code_hash_written_by_another_executor()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
        let delegate = Delegate::from((&vec![74].into(), &vec![].into()));
        let ctx = UserSecretContext::from_token(b"export-code-hash-user");
        store.store_secret(
            delegate.key(),
            &SecretsId::new(vec![75]),
            ctx.scope(),
            Zeroizing::new(b"uval".to_vec()),
        )?;
        let entries = store.export_scope_entries(ctx.scope())?;
        assert_eq!(entries.len(), 1);
        assert_eq!(
            entries[0].delegate_key.code_hash(),
            delegate.key().code_hash(),
            "the exported key must carry the delegate's real code_hash"
        );
        Ok(())
    }

    /// Regression: an import whose file write succeeded but whose index write
    /// failed (transient crash) leaves the secret on disk but UNINDEXED. A retry
    /// without `--overwrite` must take the skip branch AND repair the index, so
    /// the secret becomes visible to index-based enumeration again. Without the
    /// reconcile, the secret would be silently lost on the next migration.
    #[tokio::test]
    async fn import_skip_branch_repairs_missing_index_entry()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;

        let delegate = Delegate::from((&vec![70].into(), &vec![].into()));
        let (cipher, nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), cipher, nonce)?;
        let secret_id = SecretsId::new(vec![71]);
        let secret_hash = *secret_id.hash();

        // Normal store: writes the file AND indexes the hash.
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"value".to_vec()),
        )?;

        // Simulate the post-write / pre-index crash window: drop the hash from
        // BOTH the ReDb index and the in-memory mirror, leaving the file on
        // disk. (The real failure is `add_to_index` erroring after the rename;
        // the resulting on-disk state is exactly this.)
        store.db.store_secrets_index(delegate.key(), &[])?;
        store.key_to_secret_part.remove(delegate.key());

        // Pre-condition: file present, in-memory index empty.
        let file_path = secrets_dir
            .join(delegate.key().encode())
            .join(secret_id.encode());
        assert!(file_path.exists(), "secret file should still be on disk");
        assert!(
            store.key_to_secret_part.get(delegate.key()).is_none(),
            "pre-condition: the in-memory index entry was dropped (crash window)"
        );
        // Since the export now enumerates from DISK (the shared source of truth,
        // for cross-executor consistency — see `walk_scope_secrets_on_disk`), the
        // completed on-disk secret IS already visible to export even before the
        // index is repaired. This is the intended improvement: a backup includes
        // every completed write regardless of in-memory index state. (It was
        // "invisible" only under the OLD in-memory-index enumeration.)
        assert_eq!(
            store.export_scope_entries(SecretScope::Local)?.len(),
            1,
            "disk-based export sees the completed on-disk secret pre-repair"
        );

        // Retry the import WITHOUT overwrite. It must skip the rewrite
        // (Ok(false)) but reconcile the index.
        let wrote = store.import_secret_by_hash(
            delegate.key(),
            &secret_hash,
            SecretScope::Local,
            Zeroizing::new(b"value".to_vec()),
            false,
        )?;
        assert!(
            !wrote,
            "existing file must not be rewritten without --overwrite"
        );

        // Post-condition: the hash is back in BOTH the ReDb index and the
        // in-memory map, and enumeration (the export source) sees it again.
        assert!(
            store
                .db
                .get_secrets_index(delegate.key())?
                .unwrap_or_default()
                .contains(&secret_hash),
            "ReDb index must be repaired"
        );
        assert!(
            store
                .key_to_secret_part
                .get(delegate.key())
                .map(|e| e.value().contains(&secret_hash))
                .unwrap_or(false),
            "in-memory index must be repaired"
        );
        let entries = store.export_scope_entries(SecretScope::Local)?;
        assert_eq!(entries.len(), 1, "secret must be enumerable after repair");
        assert_eq!(entries[0].secret_hash, secret_hash);
        assert_eq!(entries[0].plaintext.to_vec(), b"value");
        Ok(())
    }

    /// Same convergence guarantee for the per-user index table.
    #[tokio::test]
    async fn import_skip_branch_repairs_missing_user_index_entry()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("secrets-store-test");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;

        let delegate = Delegate::from((&vec![72].into(), &vec![].into()));
        let ctx = UserSecretContext::from_token(b"converge-user");
        let secret_id = SecretsId::new(vec![73]);
        let secret_hash = *secret_id.hash();

        store.store_secret(
            delegate.key(),
            &secret_id,
            ctx.scope(),
            Zeroizing::new(b"uval".to_vec()),
        )?;

        // Empty the user-index row, leaving the file.
        store
            .db
            .store_user_secrets_index(delegate.key(), ctx.user_id().as_bytes(), &[])?;

        // The disk-based export (the source of truth, for cross-executor
        // consistency) still sees the completed on-disk secret pre-repair.
        assert_eq!(
            store.export_scope_entries(ctx.scope())?.len(),
            1,
            "disk-based export sees the completed on-disk user secret pre-repair"
        );

        let wrote = store.import_secret_by_hash(
            delegate.key(),
            &secret_hash,
            ctx.scope(),
            Zeroizing::new(b"uval".to_vec()),
            false,
        )?;
        assert!(!wrote);

        // Post-condition: import repaired the ReDb user index row, and export
        // still enumerates the secret.
        assert_eq!(
            store
                .db
                .get_user_secrets_index(delegate.key(), ctx.user_id().as_bytes())?,
            Some(vec![secret_hash]),
            "user index row must be repaired"
        );
        let entries = store.export_scope_entries(ctx.scope())?;
        assert_eq!(
            entries.len(),
            1,
            "user secret must be enumerable after repair"
        );
        assert_eq!(entries[0].secret_hash, secret_hash);
        Ok(())
    }

    // ===== #4561 / P5 of #4381: per-user secret storage quota =====

    /// On-disk size of a stored blob for a `plaintext.len()` of `n`:
    /// `[VERSION_V1][24-byte XNonce][AEAD ciphertext + 16-byte Poly1305 tag]`
    /// => `HEADER_LEN (25) + n + 16`. The tests below pick plaintext lengths so
    /// the resulting on-disk totals straddle the configured quota precisely.
    fn on_disk_size(plaintext_len: usize) -> u64 {
        (HEADER_LEN + plaintext_len + TAG_LEN) as u64
    }

    /// On-disk size of the `.keys` enumeration registry holding `keys` (each a
    /// raw key byte slice). Mirrors the wire format exactly: per key a 4-byte
    /// length prefix + the key bytes, all wrapped as
    /// `HEADER_LEN + ciphertext(== plaintext len) + TAG_LEN`. An EMPTY set means
    /// the registry file is removed, so 0 bytes.
    fn keys_registry_on_disk_size(keys: &[&[u8]]) -> u64 {
        if keys.is_empty() {
            return 0;
        }
        let plaintext: usize = keys.iter().map(|k| 4 + k.len()).sum();
        (HEADER_LEN + plaintext + TAG_LEN) as u64
    }

    /// The full expected per-user footprint = sum of value blobs + the `.keys`
    /// registry for `keys`. Tests use this so the assertions track the SAME
    /// total the implementation now charges (value blobs + `.keys`).
    fn expected_footprint(value_plaintext_lens: &[usize], keys: &[&[u8]]) -> u64 {
        let values: u64 = value_plaintext_lens.iter().map(|n| on_disk_size(*n)).sum();
        values + keys_registry_on_disk_size(keys)
    }

    /// Build a per-user scope for `id` under a fixed dek_secret. Each test uses
    /// a UNIQUE id so they never share the process-global tracker entry; we also
    /// reset the `(base_path, id)` entry up front as belt-and-suspenders (the
    /// tracker is now namespaced per secrets_dir).
    fn fresh_user(base_path: &Path, id_byte: u8) -> (UserId, Zeroizing<[u8; 32]>) {
        let id = UserId::new([id_byte; 32]);
        quota_reset_user_for_test(base_path, &id);
        (id, user_dek(0xAB))
    }

    /// A user write that stays under the configured quota succeeds, and the
    /// shared tracker reflects exactly the on-disk bytes written.
    #[tokio::test]
    async fn under_quota_user_write_succeeds() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        // Generous quota: 4 KiB.
        let mut store =
            SecretsStore::new(secrets_dir.clone(), Default::default(), db)?.with_user_quota(4096);

        let delegate = Delegate::from((&vec![10].into(), &vec![].into()));
        let (id, dek) = fresh_user(&secrets_dir, 0x10);
        let secret_id = SecretsId::new(vec![11]);
        let plaintext = b"a modest secret".to_vec();
        // Footprint = the value blob + the `.keys` registry holding this one key
        // (raw key bytes = vec![11]).
        let expected = expected_footprint(&[plaintext.len()], &[&[11]]);

        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::User {
                id: &id,
                dek_secret: &dek,
            },
            Zeroizing::new(plaintext),
        )?;

        assert_eq!(
            quota_tracked_total_for_test(&secrets_dir, &id),
            Some(expected),
            "tracker must reflect the full footprint: value blob + .keys registry"
        );
        Ok(())
    }

    /// A write whose on-disk size would push the user over their quota is
    /// REJECTED with `QuotaExceeded`, the secret is NOT written, and the tracker
    /// is unchanged.
    #[tokio::test]
    async fn over_quota_user_write_rejected() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;

        let delegate = Delegate::from((&vec![20].into(), &vec![].into()));
        let (id, dek) = fresh_user(&secrets_dir, 0x20);
        let scope = SecretScope::User {
            id: &id,
            dek_secret: &dek,
        };

        // First write: 100-byte value under key vec![1]. Its full footprint is
        // the value blob + the `.keys` registry holding that one key.
        let first = vec![7u8; 100];
        let first_footprint = expected_footprint(&[100], &[&[1]]);
        // Quota leaves room for the first write's full footprint but not a
        // second 100-byte value (+ its `.keys` growth).
        let quota = first_footprint + 50;
        let mut store =
            SecretsStore::new(secrets_dir.clone(), Default::default(), db)?.with_user_quota(quota);

        store.store_secret(
            delegate.key(),
            &SecretsId::new(vec![1]),
            SecretScope::User {
                id: &id,
                dek_secret: &dek,
            },
            Zeroizing::new(first),
        )?;
        assert_eq!(
            quota_tracked_total_for_test(&secrets_dir, &id),
            Some(first_footprint)
        );

        // Second write (new key vec![2], 100-byte value) would add another value
        // blob + a new `.keys` entry, crossing the quota: reject.
        let second_id = SecretsId::new(vec![2]);
        // Net footprint growth = the value blob + the new key's `.keys` entry
        // (4-byte length prefix + 1 key byte).
        let second_growth = on_disk_size(100) + (4 + 1);
        let result = store.store_secret(
            delegate.key(),
            &second_id,
            scope,
            Zeroizing::new(vec![9u8; 100]),
        );
        let err = result.expect_err("over-quota write must be rejected");
        // The error is a QuotaExceeded carrying non-secret byte counts. (At the
        // delegate boundary this maps to ERR_STORAGE_FAILED via
        // `native_api::set_secret`'s existing error->code path — see the
        // dedicated mapping test below.)
        let RuntimeInnerError::SecretStoreError(SecretStoreError::QuotaExceeded {
            used,
            limit,
            attempted,
        }) = err.deref()
        else {
            panic!("expected QuotaExceeded, got {:?}", err.deref());
        };
        assert_eq!(
            *used, first_footprint,
            "used = current total before the write"
        );
        assert_eq!(*limit, quota);
        assert_eq!(
            *attempted, second_growth,
            "attempted = net footprint growth (value blob + new .keys entry)"
        );

        // The rejected secret must NOT be on disk and the tracker is unchanged.
        let rejected_path = store
            .scope_dir(
                delegate.key(),
                &SecretScope::User {
                    id: &id,
                    dek_secret: &dek,
                },
            )
            .join(second_id.encode());
        assert!(
            !rejected_path.exists(),
            "rejected secret must not be written to disk"
        );
        assert_eq!(
            quota_tracked_total_for_test(&secrets_dir, &id),
            Some(first_footprint),
            "tracker must be unchanged after a rejected write"
        );
        Ok(())
    }

    /// `QuotaExceeded` from `store_secret` carries only non-secret numbers and
    /// is the variant `native_api::set_secret` maps to `ERR_STORAGE_FAILED`.
    /// This pins the propagation contract: the variant survives the
    /// `SecretStoreError -> RuntimeInnerError -> ContractError` conversion that
    /// `set_secret`'s `Err(_) => ERR_STORAGE_FAILED` arm consumes.
    #[tokio::test]
    async fn quota_exceeded_propagates_as_storage_failure() -> Result<(), Box<dyn std::error::Error>>
    {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        // Quota smaller than any single blob's overhead => every user write
        // rejects.
        let mut store =
            SecretsStore::new(secrets_dir.clone(), Default::default(), db)?.with_user_quota(1);

        let delegate = Delegate::from((&vec![21].into(), &vec![].into()));
        let (id, dek) = fresh_user(&secrets_dir, 0x21);
        let err = store
            .store_secret(
                delegate.key(),
                &SecretsId::new(vec![1]),
                SecretScope::User {
                    id: &id,
                    dek_secret: &dek,
                },
                Zeroizing::new(vec![1u8; 8]),
            )
            .expect_err("must reject");
        // A RuntimeResult error converts cleanly; the inner variant is the one
        // set_secret's catch-all Err arm turns into ERR_STORAGE_FAILED.
        assert!(
            matches!(
                err.deref(),
                RuntimeInnerError::SecretStoreError(SecretStoreError::QuotaExceeded { .. })
            ),
            "quota rejection must surface as a SecretStoreError storage failure"
        );
        Ok(())
    }

    /// Removing a user secret frees its bytes so a write that previously failed
    /// the quota now succeeds.
    #[tokio::test]
    async fn remove_frees_room_for_previously_rejected_write()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;

        let delegate = Delegate::from((&vec![30].into(), &vec![].into()));
        let (id, dek) = fresh_user(&secrets_dir, 0x30);
        let id_a = SecretsId::new(vec![1]);
        let id_b = SecretsId::new(vec![2]);
        // Both keys are 1 byte, so each write's footprint is the same: a
        // 100-byte value blob + a 1-key `.keys` registry. Quota holds exactly
        // ONE such write.
        let one_write = expected_footprint(&[100], &[&[1]]);
        let quota = one_write;
        let mut store =
            SecretsStore::new(secrets_dir.clone(), Default::default(), db)?.with_user_quota(quota);

        store.store_secret(
            delegate.key(),
            &id_a,
            SecretScope::User {
                id: &id,
                dek_secret: &dek,
            },
            Zeroizing::new(vec![1u8; 100]),
        )?;
        assert_eq!(
            quota_tracked_total_for_test(&secrets_dir, &id),
            Some(one_write)
        );

        // Second write rejected — no room (would add another value blob + key).
        assert!(
            store
                .store_secret(
                    delegate.key(),
                    &id_b,
                    SecretScope::User {
                        id: &id,
                        dek_secret: &dek,
                    },
                    Zeroizing::new(vec![2u8; 100]),
                )
                .is_err(),
            "second write must be rejected while the quota is full"
        );

        // Remove the first secret, freeing both its value blob AND its `.keys`
        // entry (the registry file is removed at the last key → 0 bytes).
        store.remove_secret(
            delegate.key(),
            &id_a,
            SecretScope::User {
                id: &id,
                dek_secret: &dek,
            },
        )?;
        assert_eq!(
            quota_tracked_total_for_test(&secrets_dir, &id),
            Some(0),
            "removal must free the user's value blob AND its .keys bytes"
        );

        // Now the previously-rejected write fits, and lands at the same
        // single-write footprint.
        store.store_secret(
            delegate.key(),
            &id_b,
            SecretScope::User {
                id: &id,
                dek_secret: &dek,
            },
            Zeroizing::new(vec![2u8; 100]),
        )?;
        assert_eq!(
            quota_tracked_total_for_test(&secrets_dir, &id),
            Some(expected_footprint(&[100], &[&[2]]))
        );
        Ok(())
    }

    /// The lazy disk seed sums an existing on-disk layout: a SECOND store opened
    /// over a populated `secrets_dir` (fresh process-global entry) seeds the
    /// user's total by walking the disk on first touch, and admits/rejects
    /// against that seeded total.
    #[tokio::test]
    async fn lazy_disk_seed_matches_hand_built_layout() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;

        let delegate = Delegate::from((&vec![40].into(), &vec![].into()));
        let (id, dek) = fresh_user(&secrets_dir, 0x40);

        // Populate two user blobs with a quota-disabled store so no tracking
        // happens during setup — this mimics secrets already on disk from a
        // prior process.
        {
            let mut setup = SecretsStore::new(secrets_dir.clone(), Default::default(), db.clone())?;
            for (i, len) in [(1u8, 100usize), (2u8, 50usize)] {
                setup.store_secret(
                    delegate.key(),
                    &SecretsId::new(vec![i]),
                    SecretScope::User {
                        id: &id,
                        dek_secret: &dek,
                    },
                    Zeroizing::new(vec![i; len]),
                )?;
            }
        }
        // The full seed = both value blobs + the `.keys` registry holding both
        // keys (vec![1] and vec![2]).
        let expected_seed = expected_footprint(&[100, 50], &[&[1], &[2]]);

        // Reset the tracker so the next store seeds fresh from disk.
        quota_reset_user_for_test(&secrets_dir, &id);

        // New store with a quota that leaves only a few free bytes after the
        // seed. The seed walk must find both existing blobs AND the `.keys`
        // registry.
        let quota = expected_seed + 10;
        let mut store =
            SecretsStore::new(secrets_dir.clone(), Default::default(), db)?.with_user_quota(quota);

        // A 1-byte plaintext => 42 on-disk (plus a new `.keys` entry), which
        // exceeds the 10 free bytes: proves the seed counted BOTH existing
        // blobs and the `.keys` registry (else there'd be room).
        let err = store
            .store_secret(
                delegate.key(),
                &SecretsId::new(vec![3]),
                SecretScope::User {
                    id: &id,
                    dek_secret: &dek,
                },
                Zeroizing::new(vec![3u8; 1]),
            )
            .expect_err("seed must account for both existing blobs + .keys => over quota");
        let RuntimeInnerError::SecretStoreError(SecretStoreError::QuotaExceeded { used, .. }) =
            err.deref()
        else {
            panic!("expected QuotaExceeded, got {:?}", err.deref());
        };
        assert_eq!(
            *used, expected_seed,
            "seed must equal the summed disk bytes (value blobs + .keys registry)"
        );
        // And the tracker now holds the seeded total.
        assert_eq!(
            quota_tracked_total_for_test(&secrets_dir, &id),
            Some(expected_seed)
        );
        Ok(())
    }

    /// THE shared-counter property: two `SecretsStore`s over the SAME
    /// `secrets_dir` (simulating two pooled executors) see each other's
    /// accounting through the process-global tracker. A write via store A is
    /// reflected when store B enforces the quota.
    #[tokio::test]
    async fn two_stores_share_quota_accounting() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;

        let delegate = Delegate::from((&vec![50].into(), &vec![].into()));
        let (id, dek) = fresh_user(&secrets_dir, 0x50);
        // Room for exactly ONE write's full footprint (value blob + 1-key
        // `.keys`), total across both stores.
        let one_write = expected_footprint(&[100], &[&[1]]);
        let quota = one_write;

        let mut store_a = SecretsStore::new(secrets_dir.clone(), Default::default(), db.clone())?
            .with_user_quota(quota);
        let mut store_b =
            SecretsStore::new(secrets_dir.clone(), Default::default(), db)?.with_user_quota(quota);

        // Write via A.
        store_a.store_secret(
            delegate.key(),
            &SecretsId::new(vec![1]),
            SecretScope::User {
                id: &id,
                dek_secret: &dek,
            },
            Zeroizing::new(vec![1u8; 100]),
        )?;

        // B must observe A's bytes in the shared tracker and REJECT a second
        // blob that would exceed the shared quota.
        let err = store_b
            .store_secret(
                delegate.key(),
                &SecretsId::new(vec![2]),
                SecretScope::User {
                    id: &id,
                    dek_secret: &dek,
                },
                Zeroizing::new(vec![2u8; 100]),
            )
            .expect_err("store B must see store A's accounting via the shared tracker");
        assert!(matches!(
            err.deref(),
            RuntimeInnerError::SecretStoreError(SecretStoreError::QuotaExceeded { .. })
        ));
        assert_eq!(
            quota_tracked_total_for_test(&secrets_dir, &id),
            Some(one_write),
            "the shared tracker holds only store A's write footprint"
        );
        Ok(())
    }

    /// The per-user quota never applies to `SecretScope::Local`: a Local write
    /// far past a 1-byte user quota succeeds (Local has its own per-delegate
    /// quota, 64 MiB by default, tested below).
    #[tokio::test]
    async fn user_quota_does_not_apply_to_local_scope() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        // Tiny quota (1 byte) — would reject any User write.
        let mut store =
            SecretsStore::new(secrets_dir.clone(), Default::default(), db)?.with_user_quota(1);

        let delegate = Delegate::from((&vec![60].into(), &vec![].into()));
        // A large Local secret, well past the 1-byte quota, must store fine.
        store.store_secret(
            delegate.key(),
            &SecretsId::new(vec![1]),
            SecretScope::Local,
            Zeroizing::new(vec![0u8; 10_000]),
        )?;
        let got = store.get_secret(delegate.key(), &SecretsId::new(vec![1]), SecretScope::Local)?;
        assert_eq!(
            got.len(),
            10_000,
            "Local write must not be checked against the per-user quota"
        );
        Ok(())
    }

    /// One per-file charge unit of the Local quota.
    const U: u64 = super::super::quota::LOCAL_QUOTA_FILE_CHARGE_UNIT;

    /// `(used, limit, attempted)` of the `DelegateQuotaExceeded` refusal `r`
    /// must be.
    fn local_store_err(r: RuntimeResult<()>) -> (u64, u64, u64) {
        let err = r.expect_err("write must be refused");
        let RuntimeInnerError::SecretStoreError(SecretStoreError::DelegateQuotaExceeded {
            used,
            limit,
            attempted,
        }) = err.deref()
        else {
            panic!("expected DelegateQuotaExceeded, got {:?}", err.deref());
        };
        (*used, *limit, *attempted)
    }

    fn put_local(
        store: &mut SecretsStore,
        delegate: &DelegateKey,
        key: &[u8],
        value: Vec<u8>,
    ) -> RuntimeResult<()> {
        store.store_secret(
            delegate,
            &SecretsId::new(key.to_vec()),
            SecretScope::Local,
            Zeroizing::new(value),
        )
    }

    /// The per-delegate Local quota refuses a write that would grow the
    /// footprint past it, writes nothing for it, and frees room on remove.
    /// Footprint here: one unit per value blob plus one for `.keys`.
    #[tokio::test]
    async fn local_quota_rejects_growth_past_limit() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?
            .with_local_delegate_quota(4 * U);
        store.set_snapshots_enabled(false);
        let delegate = Delegate::from((&vec![0x41].into(), &vec![].into()));
        let dk = delegate.key();

        for k in [b"k1", b"k2", b"k3"] {
            put_local(&mut store, dk, k, vec![7u8; 10])?;
        }
        assert_eq!(
            local_store_err(put_local(&mut store, dk, b"k4", vec![7u8; 10])),
            (4 * U, 4 * U, U)
        );
        assert!(matches!(
            store.get_secret(dk, &SecretsId::new(b"k4".to_vec()), SecretScope::Local),
            Err(SecretStoreError::MissingSecret(_))
        ));
        assert_eq!(
            store.list_secret_keys(dk, SecretScope::Local, b"")?.len(),
            3,
            "a refused write must not register its key"
        );

        store.remove_secret(dk, &SecretsId::new(b"k1".to_vec()), SecretScope::Local)?;
        put_local(&mut store, dk, b"k4", vec![7u8; 10])?;
        Ok(())
    }

    /// The counter maintained by store/overwrite/remove always equals a fresh
    /// walk of the disk, snapshots included, so it never drifts from what the
    /// delegate actually holds.
    #[tokio::test]
    async fn local_quota_counter_matches_disk() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
        let delegate = Delegate::from((&vec![0x42].into(), &vec![].into()));
        let dk = delegate.key();
        let check = |store: &SecretsStore, step: &str| {
            let tracked = super::super::quota::local_quota_tracked_for_test(&secrets_dir, dk)
                .expect("seeded");
            assert_eq!(
                tracked,
                store.seeded_local_total(dk).unwrap(),
                "counter != disk after {step}"
            );
        };

        put_local(&mut store, dk, b"a", vec![1u8; 100])?;
        check(&store, "first write");
        put_local(&mut store, dk, b"a", vec![2u8; 5000])?;
        check(&store, "overwrite with snapshot");
        assert!(
            !store
                .list_snapshots(dk, &SecretsId::new(b"a".to_vec()), SecretScope::Local)?
                .is_empty(),
            "the overwrite must have taken a snapshot for this test to mean anything"
        );
        put_local(&mut store, dk, b"a", vec![3u8; 9000])?;
        check(&store, "second overwrite");
        put_local(&mut store, dk, b"b", vec![4u8; 20_000])?;
        check(&store, "second key");
        store.remove_secret(dk, &SecretsId::new(b"a".to_vec()), SecretScope::Local)?;
        check(&store, "remove with snapshots");
        Ok(())
    }

    /// After a restart the counter is rebuilt from disk: data written before
    /// the restart still counts against the quota.
    #[tokio::test]
    async fn local_quota_counter_rebuilt_after_restart() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        let delegate = Delegate::from((&vec![0x43].into(), &vec![].into()));
        let dk = delegate.key();
        let before;
        {
            let db = create_test_db(temp_dir.path()).await;
            let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?
                .with_local_delegate_quota(4 * U);
            store.set_snapshots_enabled(false);
            for k in [b"k1", b"k2", b"k3"] {
                put_local(&mut store, dk, k, vec![7u8; 10])?;
            }
            before = super::super::quota::local_quota_tracked_for_test(&secrets_dir, dk);
        }
        assert_eq!(before, Some(4 * U));
        // The counter is in-memory only; a new process starts without it.
        super::super::quota::local_quota_reset_for_test(&secrets_dir, dk);

        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?
            .with_local_delegate_quota(4 * U);
        store.set_snapshots_enabled(false);
        let (used, _, _) = local_store_err(put_local(&mut store, dk, b"k4", vec![7u8; 10]));
        assert_eq!(used, 4 * U, "re-seeded from the data already on disk");
        Ok(())
    }

    /// A delegate already over the quota (data written before the quota
    /// existed) keeps its data: it can read it, overwrite with values that do
    /// not grow the footprint (taking no snapshot for them), and remove. Only
    /// growth is refused.
    #[tokio::test]
    async fn local_quota_existing_over_quota_delegate_keeps_working()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        let delegate = Delegate::from((&vec![0x44].into(), &vec![].into()));
        let dk = delegate.key();
        let k1 = SecretsId::new(b"k1".to_vec());
        let big = 3 * U as usize; // a 4-unit blob with the header and tag
        {
            let db = create_test_db(temp_dir.path()).await;
            let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?
                .with_local_delegate_quota(0);
            put_local(&mut store, dk, b"k1", vec![1u8; big])?;
            put_local(&mut store, dk, b"k2", vec![1u8; big])?;
        }
        super::super::quota::local_quota_reset_for_test(&secrets_dir, dk);
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?
            .with_local_delegate_quota(2 * U);
        assert_eq!(store.seeded_local_total(dk)?, 9 * U);

        assert_eq!(
            store.get_secret(dk, &k1, SecretScope::Local)?.len(),
            big,
            "reads keep working"
        );
        put_local(&mut store, dk, b"k1", vec![2u8; big])?;
        assert_eq!(
            store.get_secret(dk, &k1, SecretScope::Local)?.as_slice(),
            vec![2u8; big].as_slice(),
            "an equal-size overwrite goes through"
        );
        assert!(
            store
                .list_snapshots(dk, &k1, SecretScope::Local)?
                .is_empty(),
            "an over-quota overwrite takes no snapshot (it would grow the footprint)"
        );
        put_local(&mut store, dk, b"k1", vec![3u8; 10])?;
        assert_eq!(store.get_secret(dk, &k1, SecretScope::Local)?.len(), 10);
        // k1 is now one unit; growing it back is growth past the quota.
        local_store_err(put_local(&mut store, dk, b"k1", vec![4u8; big]));
        local_store_err(put_local(&mut store, dk, b"k3", vec![4u8; 1]));
        store.remove_secret(dk, &SecretsId::new(b"k2".to_vec()), SecretScope::Local)?;
        assert_eq!(
            super::super::quota::local_quota_tracked_for_test(&secrets_dir, dk),
            Some(store.seeded_local_total(dk)?)
        );
        Ok(())
    }

    /// When the write fits but its snapshot of the replaced value would not,
    /// and there is no older history to reclaim, the write goes through
    /// without the snapshot the footprint stays within the quota.
    #[tokio::test]
    async fn local_quota_skips_snapshot_that_would_not_fit()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?
            .with_local_delegate_quota(2 * U);
        let delegate = Delegate::from((&vec![0x45].into(), &vec![].into()));
        let dk = delegate.key();
        let id = SecretsId::new(b"a".to_vec());

        put_local(&mut store, dk, b"a", vec![1u8; 10])?;
        put_local(&mut store, dk, b"a", vec![2u8; 10])?;
        assert_eq!(
            store.get_secret(dk, &id, SecretScope::Local)?.as_slice(),
            &[2u8; 10]
        );
        assert!(
            store
                .list_snapshots(dk, &id, SecretScope::Local)?
                .is_empty()
        );
        assert!(store.seeded_local_total(dk)? <= 2 * U);
        Ok(())
    }

    /// Replace every `.snapshots` file of `files` (oldest first) with one named
    /// for the matching stamp, so a test controls their age order across keys.
    fn restamp(files: &[PathBuf], stamps: &[u64]) {
        for (f, stamp) in files.iter().zip(stamps) {
            std::fs::rename(f, f.with_file_name(format!("{stamp:020}"))).unwrap();
        }
    }

    /// The snapshot files of `key` under delegate `dk`, oldest first.
    fn snap_files(secrets_dir: &Path, dk: &DelegateKey, key: &[u8]) -> Vec<PathBuf> {
        let dir = snapshot_dir_for(
            &secrets_dir.join(dk.encode()),
            &SecretsId::new(key.to_vec()),
        );
        list_snapshots(&dir)
            .unwrap()
            .into_iter()
            .map(|m| m.path)
            .collect()
    }

    fn keep_all_history(store: &mut SecretsStore) {
        store.retention = RetentionPolicy {
            keep_last: 100,
            buckets: vec![],
            max_age: None,
            max_total_bytes: None,
        };
    }

    /// Write `key` `n` times with different one-unit values (so `n - 1`
    /// snapshots of one unit each), with the quota off.
    fn write_history(store: &mut SecretsStore, dk: &DelegateKey, key: &[u8], n: u8) {
        for i in 0..n {
            put_local(store, dk, key, vec![i; 10]).unwrap();
        }
    }

    /// A delegate whose quota is full of old snapshot history can still write
    /// new data: the oldest history is reclaimed, nothing else is touched, and
    /// the counter matches the disk afterwards. Fails if the reclaim step is
    /// removed (the write is refused).
    #[tokio::test]
    async fn local_quota_reclaims_old_history_for_new_data()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?
            .with_local_delegate_quota(0);
        keep_all_history(&mut store);
        let delegate = Delegate::from((&vec![0x50].into(), &vec![].into()));
        let dk = delegate.key();

        write_history(&mut store, dk, b"a", 6);
        let before = snap_files(&secrets_dir, dk, b"a");
        assert_eq!(before.len(), 5);
        // One blob, five snapshots and `.keys`.
        assert_eq!(store.seeded_local_total(dk)?, 7 * U);

        store = store.with_local_delegate_quota(7 * U);
        super::super::quota::local_quota_reset_for_test(&secrets_dir, dk);
        put_local(&mut store, dk, b"b", vec![9u8; 10])?;

        assert_eq!(
            store
                .get_secret(dk, &SecretsId::new(b"b".to_vec()), SecretScope::Local)?
                .as_slice(),
            &[9u8; 10]
        );
        assert_eq!(
            snap_files(&secrets_dir, dk, b"a"),
            before[1..].to_vec(),
            "exactly the oldest snapshot was reclaimed"
        );
        assert_eq!(store.seeded_local_total(dk)?, 7 * U);
        assert_eq!(
            super::super::quota::local_quota_tracked_for_test(&secrets_dir, dk),
            Some(7 * U),
            "counter equals the disk after the reclaim"
        );
        Ok(())
    }

    /// Reclaim goes oldest first across keys, and the newest snapshot of each
    /// key stays: once only those are left a write that grows the live data is
    /// refused. Fails if the order is reversed or the newest is not kept.
    #[tokio::test]
    async fn local_quota_reclaims_oldest_first_across_keys_and_keeps_newest()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?
            .with_local_delegate_quota(0);
        keep_all_history(&mut store);
        let delegate = Delegate::from((&vec![0x51].into(), &vec![].into()));
        let dk = delegate.key();

        write_history(&mut store, dk, b"a", 4);
        write_history(&mut store, dk, b"b", 4);
        restamp(&snap_files(&secrets_dir, dk, b"a"), &[10, 30, 50]);
        restamp(&snap_files(&secrets_dir, dk, b"b"), &[20, 40, 60]);
        let stamps = |key: &[u8]| -> Vec<String> {
            snap_files(&secrets_dir, dk, key)
                .iter()
                .map(|p| {
                    p.file_name()
                        .unwrap()
                        .to_str()
                        .unwrap()
                        .trim_start_matches('0')
                        .to_string()
                })
                .collect()
        };
        // Two blobs, six snapshots and `.keys`.
        assert_eq!(store.seeded_local_total(dk)?, 9 * U);
        store = store.with_local_delegate_quota(9 * U);
        super::super::quota::local_quota_reset_for_test(&secrets_dir, dk);

        for (key, a, b) in [
            (b"c", vec!["30", "50"], vec!["20", "40", "60"]),
            (b"d", vec!["30", "50"], vec!["40", "60"]),
            (b"e", vec!["50"], vec!["40", "60"]),
            (b"f", vec!["50"], vec!["60"]),
        ] {
            put_local(&mut store, dk, key, vec![7u8; 10])?;
            assert_eq!(
                (stamps(b"a"), stamps(b"b")),
                (
                    a.into_iter().map(String::from).collect::<Vec<_>>(),
                    b.into_iter().map(String::from).collect::<Vec<_>>()
                ),
                "after writing {key:?}"
            );
        }
        let (used, limit, attempted) =
            local_store_err(put_local(&mut store, dk, b"g", vec![7u8; 10]));
        assert_eq!((used, limit, attempted), (9 * U, 9 * U, U));
        assert_eq!(
            (stamps(b"a"), stamps(b"b")),
            (vec!["50".to_string()], vec!["60".to_string()]),
            "the newest snapshot of each key is never reclaimed"
        );
        Ok(())
    }

    /// A delegate whose live data alone exceeds the limit is refused, and the
    /// refused write deletes none of its history. A write that does not grow
    /// the footprint is still admitted, takes no snapshot, and leaves history
    /// alone.
    #[tokio::test]
    async fn local_quota_refuses_when_live_data_exceeds_limit_and_deletes_nothing()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?
            .with_local_delegate_quota(0);
        keep_all_history(&mut store);
        let delegate = Delegate::from((&vec![0x52].into(), &vec![].into()));
        let dk = delegate.key();
        write_history(&mut store, dk, b"a", 4);
        let before = snap_files(&secrets_dir, dk, b"a");
        assert_eq!(before.len(), 3);

        // Live data is the blob and `.keys`: exactly 2 units.
        store = store.with_local_delegate_quota(2 * U);
        super::super::quota::local_quota_reset_for_test(&secrets_dir, dk);
        assert_eq!(
            local_store_err(put_local(&mut store, dk, b"b", vec![1u8; 10])),
            (5 * U, 2 * U, U)
        );
        assert_eq!(
            snap_files(&secrets_dir, dk, b"a"),
            before,
            "a refused write reclaims nothing"
        );

        put_local(&mut store, dk, b"a", vec![9u8; 10])?;
        assert_eq!(
            snap_files(&secrets_dir, dk, b"a"),
            before,
            "a write that does not grow is admitted, without a new snapshot and without deleting history that cannot make it fit"
        );
        Ok(())
    }

    /// The boundary of the snapshot-fit test: a snapshot is kept when the write
    /// plus the snapshot come to exactly the limit, and dropped one byte over.
    /// Fails if the comparison is made strict or off by one.
    #[tokio::test]
    async fn local_quota_snapshot_fit_boundary() -> Result<(), Box<dyn std::error::Error>> {
        for (limit, kept, tag) in [(3 * U, true, 0x53u8), (3 * U - 1, false, 0x54u8)] {
            let temp_dir = tempfile::tempdir()?;
            let secrets_dir = temp_dir.path().join("s");
            let db = create_test_db(temp_dir.path()).await;
            let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?
                .with_local_delegate_quota(limit);
            let delegate = Delegate::from((&vec![tag].into(), &vec![].into()));
            let dk = delegate.key();
            // Blob and `.keys`: 2 units; the overwrite plus its snapshot: 3.
            put_local(&mut store, dk, b"a", vec![1u8; 10])?;
            put_local(&mut store, dk, b"a", vec![2u8; 10])?;
            assert_eq!(
                snap_files(&secrets_dir, dk, b"a").len(),
                usize::from(kept),
                "limit {limit}"
            );
        }
        Ok(())
    }

    /// `local_file_charge` rounds up to whole units, one unit minimum.
    #[test]
    fn local_file_charge_rounds_to_units() {
        use super::super::quota::local_file_charge;
        assert_eq!(local_file_charge(0), U);
        assert_eq!(local_file_charge(1), U);
        assert_eq!(local_file_charge(U), U);
        assert_eq!(local_file_charge(U + 1), 2 * U);
    }

    /// After a restart the counter is rebuilt from disk with snapshots on:
    /// the total it reports is the hand-computed footprint (blob, one snapshot
    /// and `.keys`), not whatever the walk code returns.
    #[tokio::test]
    async fn local_quota_restart_reseed_counts_snapshots() -> Result<(), Box<dyn std::error::Error>>
    {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        let delegate = Delegate::from((&vec![0x55].into(), &vec![].into()));
        let dk = delegate.key();
        {
            let db = create_test_db(temp_dir.path()).await;
            let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?
                .with_local_delegate_quota(0);
            keep_all_history(&mut store);
            write_history(&mut store, dk, b"a", 2);
        }
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?
            .with_local_delegate_quota(3 * U);
        super::super::quota::local_quota_reset_for_test(&secrets_dir, dk);
        // 1 unit blob + 1 unit snapshot + 1 unit `.keys`, and a new key is one
        // more.
        assert_eq!(
            local_store_err(put_local(&mut store, dk, b"b", vec![1u8; 10])),
            (3 * U, 3 * U, U)
        );
        Ok(())
    }

    /// A write that fails after admission leaves no stale counter: the guard
    /// drops it, so the next write re-seeds from disk. The failure is a
    /// directory squatting on the write's temporary path. Fails if the guard's
    /// `Drop` does not invalidate.
    #[tokio::test]
    async fn local_quota_failed_write_invalidates_counter() -> Result<(), Box<dyn std::error::Error>>
    {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
        let delegate = Delegate::from((&vec![0x56].into(), &vec![].into()));
        let dk = delegate.key();
        let id = SecretsId::new(b"a".to_vec());
        put_local(&mut store, dk, b"a", vec![1u8; 10])?;
        assert!(super::super::quota::local_quota_tracked_for_test(&secrets_dir, dk).is_some());

        let tmp = store
            .scope_dir(dk, &SecretScope::Local)
            .join(id.encode())
            .with_extension("tmp");
        std::fs::create_dir_all(&tmp)?;
        assert!(put_local(&mut store, dk, b"a", vec![2u8; 10]).is_err());
        assert_eq!(
            super::super::quota::local_quota_tracked_for_test(&secrets_dir, dk),
            None,
            "the counter must be dropped after a write that failed part-way"
        );
        Ok(())
    }

    /// A restore changes a Local footprint without maintaining the counter and
    /// leaves it dropped. Fails if the restore's guard stops invalidating.
    #[tokio::test]
    async fn local_quota_counter_dropped_by_restore() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
        let delegate = Delegate::from((&vec![0x57].into(), &vec![].into()));
        let dk = delegate.key();
        let id = SecretsId::new(b"a".to_vec());
        put_local(&mut store, dk, b"a", vec![1u8; 10])?;
        put_local(&mut store, dk, b"a", vec![2u8; 10])?;
        let ts = store
            .list_snapshots(dk, &id, SecretScope::Local)?
            .first()
            .expect("a snapshot")
            .timestamp_ms;
        assert!(super::super::quota::local_quota_tracked_for_test(&secrets_dir, dk).is_some());
        store.restore_snapshot(dk, &id, SecretScope::Local, ts)?;
        assert_eq!(
            super::super::quota::local_quota_tracked_for_test(&secrets_dir, dk),
            None
        );
        Ok(())
    }

    /// An import leaves the counter dropped. Fails if the import's guard stops
    /// invalidating.
    #[tokio::test]
    async fn local_quota_counter_dropped_by_import() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
        let delegate = Delegate::from((&vec![0x57].into(), &vec![1].into()));
        let dk = delegate.key();
        put_local(&mut store, dk, b"b", vec![1u8; 10])?;
        assert!(super::super::quota::local_quota_tracked_for_test(&secrets_dir, dk).is_some());
        store.import_secret_by_hash(
            dk,
            SecretsId::new(b"b".to_vec()).hash(),
            SecretScope::Local,
            Zeroizing::new(vec![5u8; 10]),
            true,
        )?;
        assert_eq!(
            super::super::quota::local_quota_tracked_for_test(&secrets_dir, dk),
            None
        );
        Ok(())
    }

    /// A migration into a successor leaves the successor's counter dropped.
    /// Fails if the migration's guard stops invalidating.
    #[tokio::test]
    async fn local_quota_counter_dropped_by_migrate() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
        let pred = Delegate::from((&vec![0x58].into(), &vec![1].into()));
        let succ = Delegate::from((&vec![0x58].into(), &vec![2].into()));
        put_local(&mut store, pred.key(), b"p", vec![1u8; 10])?;
        put_local(&mut store, succ.key(), b"q", vec![1u8; 10])?;
        assert!(
            super::super::quota::local_quota_tracked_for_test(&secrets_dir, succ.key()).is_some()
        );
        store
            .record_delegate_registration_origin(pred.key(), Some(TEST_ORIGIN))
            .unwrap();
        let report = store.migrate_secrets(
            std::slice::from_ref(pred.key()),
            succ.key(),
            Some(TEST_ORIGIN),
        );
        assert_eq!(report.total_errors(), 0);
        assert_eq!(
            super::super::quota::local_quota_tracked_for_test(&secrets_dir, succ.key()),
            None
        );
        Ok(())
    }

    /// Migrating into a successor whose quota is far too small copies every
    /// value and still writes the completion marker, so the pair is sealed.
    /// Fails if the marker write is subject to the quota.
    #[tokio::test]
    async fn migrate_seals_pair_when_successor_is_over_quota()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store =
            SecretsStore::new(secrets_dir, Default::default(), db)?.with_local_delegate_quota(0);
        let pred = Delegate::from((&vec![0x59].into(), &vec![1].into()));
        let succ = Delegate::from((&vec![0x59].into(), &vec![2].into()));
        for k in [b"k1", b"k2", b"k3"] {
            put_local(&mut store, pred.key(), k, vec![3u8; 10])?;
        }
        store
            .record_delegate_registration_origin(pred.key(), Some(TEST_ORIGIN))
            .unwrap();
        store = store.with_local_delegate_quota(U);

        let report = store.migrate_secrets(
            std::slice::from_ref(pred.key()),
            succ.key(),
            Some(TEST_ORIGIN),
        );
        assert_eq!(report.total_errors(), 0, "{:?}", report.per_predecessor);
        assert_eq!(report.total_copied(), 3);
        for k in [b"k1", b"k2", b"k3"] {
            assert_eq!(
                store
                    .get_secret(succ.key(), &SecretsId::new(k.to_vec()), SecretScope::Local)?
                    .as_slice(),
                &[3u8; 10]
            );
        }
        let marker_id = pred_done_marker_secret_id(pred.key());
        store.get_secret(succ.key(), &marker_id, SecretScope::Local)?;
        let again = store.migrate_secrets(
            std::slice::from_ref(pred.key()),
            succ.key(),
            Some(TEST_ORIGIN),
        );
        assert!(
            again.per_predecessor[0].already_migrated,
            "the pair is sealed"
        );
        Ok(())
    }

    /// A directory that disappears before it is listed costs nothing, rather
    /// than failing the measurement. Fails if the `NotFound` arm is removed.
    #[test]
    fn local_dir_charge_of_a_vanished_directory_is_zero() {
        let temp = tempfile::tempdir().unwrap();
        assert_eq!(local_dir_charge(&temp.path().join("gone")).unwrap(), 0);
        assert_eq!(local_tree_charge(&temp.path().join("gone")).unwrap(), 0);
    }

    /// The snapshot sweep leaves no stale counter on any exit after it has
    /// thinned history: not when the global cap is off, and not when the total
    /// is already under it. Fails if the invalidation is skipped on an early
    /// return.
    #[tokio::test]
    async fn sweep_invalidates_counters_on_early_return() -> Result<(), Box<dyn std::error::Error>>
    {
        use crate::wasm_runtime::secret_snapshots::sweep_secret_snapshots;
        for cap in [None, Some(u64::MAX)] {
            let temp_dir = tempfile::tempdir()?;
            let secrets_dir = temp_dir.path().join("s");
            let db = create_test_db(temp_dir.path()).await;
            let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
            keep_all_history(&mut store);
            let delegate = Delegate::from((&vec![0x5a].into(), &vec![].into()));
            let dk = delegate.key();
            write_history(&mut store, dk, b"a", 5);
            assert!(super::super::quota::local_quota_tracked_for_test(&secrets_dir, dk).is_some());

            let policy = RetentionPolicy {
                keep_last: 1,
                buckets: vec![],
                max_age: None,
                max_total_bytes: None,
            };
            sweep_secret_snapshots(&secrets_dir, &policy, cap, None, SystemTime::now());
            assert_eq!(
                snap_files(&secrets_dir, dk, b"a").len(),
                1,
                "the sweep thinned"
            );
            let tracked = super::super::quota::local_quota_tracked_for_test(&secrets_dir, dk);
            assert!(
                tracked.is_none() || tracked == Some(store.seeded_local_total(dk)?),
                "stale counter {tracked:?} after a sweep with cap {cap:?}"
            );
        }
        Ok(())
    }

    /// Build a delegate's history with the quota off: `n` writes of `key`.
    async fn history_store(temp: &Path, secrets_dir: &Path) -> SecretsStore {
        let db = create_test_db(temp).await;
        let mut store = SecretsStore::new(secrets_dir.to_path_buf(), Default::default(), db)
            .unwrap()
            .with_local_delegate_quota(0);
        keep_all_history(&mut store);
        store
    }

    fn set_limit(store: &mut SecretsStore, secrets_dir: &Path, dk: &DelegateKey, limit: u64) {
        store.set_local_delegate_quota_for_test(limit);
        super::super::quota::local_quota_reset_for_test(secrets_dir, dk);
    }

    /// A delegate over the limit by live data alone, with history, overwrites a
    /// value at the same size: nothing it deletes could help, so its history is
    /// left alone. Fails if reclaim runs for a write it cannot help.
    #[tokio::test]
    async fn local_quota_same_size_overwrite_over_limit_keeps_history()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        let mut store = history_store(temp_dir.path(), &secrets_dir).await;
        let delegate = Delegate::from((&vec![0x60].into(), &vec![].into()));
        let dk = delegate.key();
        write_history(&mut store, dk, b"a", 4);
        write_history(&mut store, dk, b"b", 1);
        let before = snap_files(&secrets_dir, dk, b"a");
        assert_eq!(before.len(), 3);
        // Live: two blobs and `.keys` = 3 units, over a 2-unit limit.
        set_limit(&mut store, &secrets_dir, dk, 2 * U);
        put_local(&mut store, dk, b"b", vec![9u8; 10])?;
        assert_eq!(
            snap_files(&secrets_dir, dk, b"a"),
            before,
            "history that cannot make the write fit is not deleted"
        );
        Ok(())
    }

    /// A write that grows the footprint, where only the no-snapshot fit is
    /// reachable, deletes just enough history for the data. Fails if it deletes
    /// more than needed or none.
    #[tokio::test]
    async fn local_quota_growing_write_reclaims_only_what_data_needs()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        let mut store = history_store(temp_dir.path(), &secrets_dir).await;
        let delegate = Delegate::from((&vec![0x61].into(), &vec![].into()));
        let dk = delegate.key();
        write_history(&mut store, dk, b"a", 4);
        write_history(&mut store, dk, b"b", 2);
        // a: blob + 3 snaps; b: blob + 1 snap; `.keys`: 4 + 2 + 1 = 7 units.
        assert_eq!(store.seeded_local_total(dk)?, 7 * U);
        let a_before = snap_files(&secrets_dir, dk, b"a");
        let b_before = snap_files(&secrets_dir, dk, b"b");
        restamp(&a_before, &[10, 20, 30]);
        restamp(&b_before, &[40]);
        // A new key whose blob is 2 units grows the footprint to 9; with the
        // limit at 8, one unit of history must go (it has no snapshot to keep).
        set_limit(&mut store, &secrets_dir, dk, 8 * U);
        put_local(&mut store, dk, b"c", vec![1u8; (U as usize) + 100])?;
        let a_now = snap_files(&secrets_dir, dk, b"a");
        assert_eq!(a_now.len(), 2, "exactly one snapshot reclaimed, the oldest");
        assert!(a_now[0].ends_with("00000000000000000020"));
        assert_eq!(snap_files(&secrets_dir, dk, b"b").len(), 1);
        assert_eq!(store.seeded_local_total(dk)?, 8 * U);
        Ok(())
    }

    /// The previous value of a key with history is still snapshotted, and
    /// restorable, when reclaim runs for its overwrite.
    #[tokio::test]
    async fn local_quota_overwrite_during_reclaim_keeps_restorable_snapshot()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        let mut store = history_store(temp_dir.path(), &secrets_dir).await;
        let delegate = Delegate::from((&vec![0x62].into(), &vec![].into()));
        let dk = delegate.key();
        let id = SecretsId::new(b"a".to_vec());
        write_history(&mut store, dk, b"a", 4); // values 0..=3
        // blob + 3 snaps + keys = 5 units: exactly full.
        set_limit(&mut store, &secrets_dir, dk, 5 * U);
        put_local(&mut store, dk, b"a", vec![50u8; 10])?;
        let snaps = snap_files(&secrets_dir, dk, b"a");
        assert_eq!(snaps.len(), 3, "one reclaimed, one taken");
        let newest = store.list_snapshots(dk, &id, SecretScope::Local)?;
        let ts = newest.last().expect("snapshots").timestamp_ms;
        store.restore_snapshot(dk, &id, SecretScope::Local, ts)?;
        assert_eq!(
            store.get_secret(dk, &id, SecretScope::Local)?.as_slice(),
            &[3u8; 10],
            "the value the overwrite replaced is the restorable one"
        );
        Ok(())
    }

    /// Reclaim and seeding are scoped to the writing delegate's Local tree:
    /// another delegate's history and this delegate's hosted `users/` tree are
    /// untouched and uncounted, and a User-scope write does not move the Local
    /// counter.
    #[tokio::test]
    async fn local_quota_is_scoped_to_one_delegates_local_tree()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        let mut store = history_store(temp_dir.path(), &secrets_dir).await;
        let da = Delegate::from((&vec![0x63].into(), &vec![].into()));
        let db_ = Delegate::from((&vec![0x64].into(), &vec![].into()));
        let (a, b) = (da.key(), db_.key());
        write_history(&mut store, a, b"a", 4);
        write_history(&mut store, b, b"b", 4);
        let ctx = UserSecretContext::from_token(b"scope-user");
        store.store_secret(
            a,
            &SecretsId::new(b"u".to_vec()),
            ctx.scope(),
            Zeroizing::new(vec![1u8; 3 * U as usize]),
        )?;
        let users_dir = secrets_dir.join(a.encode()).join("users");
        let users_before = std::fs::read_dir(&users_dir)?.count();
        // a: blob + 3 snaps + keys; the user's file is not counted.
        assert_eq!(store.seeded_local_total(a)?, 5 * U);
        let b_before = snap_files(&secrets_dir, b, b"b");

        set_limit(&mut store, &secrets_dir, a, 5 * U);
        put_local(&mut store, a, b"c", vec![1u8; 10])?;
        assert_eq!(snap_files(&secrets_dir, b, b"b"), b_before);
        assert_eq!(snap_files(&secrets_dir, a, b"a").len(), 2);
        assert_eq!(std::fs::read_dir(&users_dir)?.count(), users_before);
        let tracked = super::super::quota::local_quota_tracked_for_test(&secrets_dir, a);
        assert_eq!(tracked, Some(5 * U));

        store.store_secret(
            a,
            &SecretsId::new(b"u2".to_vec()),
            ctx.scope(),
            Zeroizing::new(vec![1u8; 3 * U as usize]),
        )?;
        assert_eq!(
            super::super::quota::local_quota_tracked_for_test(&secrets_dir, a),
            tracked,
            "a User-scope write leaves the Local counter alone"
        );
        Ok(())
    }

    /// A reclaim that deletes some history and then fails on one file leaves
    /// the counter equal to the disk: the walk is redone, not guessed. The
    /// failure is a snapshot directory with no write permission.
    #[cfg(unix)]
    #[tokio::test]
    async fn local_quota_partial_reclaim_failure_leaves_counter_exact()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::os::unix::fs::PermissionsExt;
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        let mut store = history_store(temp_dir.path(), &secrets_dir).await;
        let delegate = Delegate::from((&vec![0x65].into(), &vec![].into()));
        let dk = delegate.key();
        write_history(&mut store, dk, b"a", 4);
        write_history(&mut store, dk, b"b", 4);
        restamp(&snap_files(&secrets_dir, dk, b"a"), &[20, 40, 60]);
        restamp(&snap_files(&secrets_dir, dk, b"b"), &[10, 30, 50]);
        // 2 blobs + 6 snapshots + `.keys` = 9 units; limit 9.
        set_limit(&mut store, &secrets_dir, dk, 8 * U);
        let a_dir = snap_files(&secrets_dir, dk, b"a")[0]
            .parent()
            .unwrap()
            .to_path_buf();
        std::fs::set_permissions(&a_dir, std::fs::Permissions::from_mode(0o555))?;
        if std::fs::File::create(a_dir.join("probe")).is_ok() {
            // Running as a user that ignores permissions (root): the failure
            // cannot be injected here.
            std::fs::remove_file(a_dir.join("probe"))?;
            std::fs::set_permissions(&a_dir, std::fs::Permissions::from_mode(0o755))?;
            return Ok(());
        }
        // Writing c needs 2 units freed: b@10 is reclaimed, then a@20 cannot be.
        let result = put_local(&mut store, dk, b"c", vec![1u8; 10]);
        std::fs::set_permissions(&a_dir, std::fs::Permissions::from_mode(0o755))?;
        assert!(result.is_err(), "the data still does not fit");
        // 9 units minus the one reclaimed.
        assert_eq!(store.seeded_local_total(dk)?, 8 * U);
        assert_eq!(
            super::super::quota::local_quota_tracked_for_test(&secrets_dir, dk),
            Some(8 * U),
            "the counter was re-seeded from the disk after the failure"
        );
        assert_eq!(snap_files(&secrets_dir, dk, b"b").len(), 2);
        assert_eq!(snap_files(&secrets_dir, dk, b"a").len(), 3);
        Ok(())
    }

    /// A seeding walk that an invalidation overtakes is not inserted: the sweep
    /// deletes files after the walk counted them and invalidates, and the
    /// stale total must not land afterwards. Fails if the generation check is
    /// removed.
    #[tokio::test]
    async fn local_quota_seed_does_not_outlive_an_invalidation()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        let mut store = history_store(temp_dir.path(), &secrets_dir).await;
        let delegate = Delegate::from((&vec![0x66].into(), &vec![].into()));
        let dk = delegate.key();
        write_history(&mut store, dk, b"a", 4);
        super::super::quota::local_quota_reset_for_test(&secrets_dir, dk);
        assert_eq!(store.seeded_local_total(dk)?, 5 * U);

        let snaps = snap_files(&secrets_dir, dk, b"a");
        let mut fired = false;
        let total = store.local_counter_with_hook(dk, &mut || {
            if !fired {
                fired = true;
                // The sweep: delete history after the walk, then invalidate.
                for f in &snaps {
                    std::fs::remove_file(f).unwrap();
                }
                super::super::quota::invalidate_local_quota_counters(&secrets_dir);
            }
        })?;
        assert_eq!(total, 2 * U, "the walk was repeated after the invalidation");
        assert_eq!(
            super::super::quota::local_quota_tracked_for_test(&secrets_dir, dk),
            Some(2 * U)
        );
        Ok(())
    }

    /// `stored_plaintext_len` is exact for both on-disk formats.
    #[tokio::test]
    async fn stored_plaintext_len_is_exact_for_both_formats()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        let mut store = history_store(temp_dir.path(), &secrets_dir).await;
        let delegate = Delegate::from((&vec![0x67].into(), &vec![].into()));
        let dk = delegate.key();
        let cur = SecretsId::new(b"cur".to_vec());
        let old = SecretsId::new(b"old".to_vec());
        put_local(&mut store, dk, b"cur", vec![1u8; 1000])?;
        let v1 = SecretsId::new(b"v1prefix".to_vec());
        store.write_legacy_blob_for_test(dk, &old, 1000, false);
        store.write_legacy_blob_for_test(dk, &v1, 1000, true);
        assert_eq!(
            store.stored_plaintext_len(dk, &cur, &SecretScope::Local),
            Some(1000)
        );
        assert_eq!(
            store.stored_plaintext_len(dk, &old, &SecretScope::Local),
            Some(1000),
            "a legacy blob that does not start with the version byte is exact"
        );
        assert_eq!(
            store.stored_plaintext_len(dk, &v1, &SecretScope::Local),
            Some(1000 - 25),
            "a legacy blob that starts with the version byte reads 25 bytes small"
        );
        assert_eq!(
            store.stored_plaintext_len(dk, &SecretsId::new(b"none".to_vec()), &SecretScope::Local),
            None
        );
        Ok(())
    }

    /// A sweep that deletes through its global cap invalidates the counters of
    /// the tree it swept and no others: a second store's counter survives.
    #[tokio::test]
    async fn sweep_phase_two_invalidates_only_its_own_base_path()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::wasm_runtime::secret_snapshots::sweep_secret_snapshots;
        let temp_dir = tempfile::tempdir()?;
        let dir1 = temp_dir.path().join("s1");
        let dir2 = temp_dir.path().join("s2");
        let (t1, t2) = (temp_dir.path().join("t1"), temp_dir.path().join("t2"));
        std::fs::create_dir_all(&t1)?;
        std::fs::create_dir_all(&t2)?;
        let mut s1 = history_store(&t1, &dir1).await;
        let mut s2 = history_store(&t2, &dir2).await;
        let delegate = Delegate::from((&vec![0x68].into(), &vec![].into()));
        let dk = delegate.key();
        for st in [&mut s1, &mut s2] {
            st.set_local_delegate_quota_for_test(64 * 1024 * 1024);
        }
        write_history(&mut s1, dk, b"a", 5);
        write_history(&mut s2, dk, b"a", 2);
        let tracked = |d: &Path| super::super::quota::local_quota_tracked_for_test(d, dk);
        assert!(tracked(&dir1).is_some() && tracked(&dir2).is_some());

        let policy = RetentionPolicy {
            keep_last: 100,
            buckets: vec![],
            max_age: None,
            max_total_bytes: None,
        };
        let out = sweep_secret_snapshots(&dir1, &policy, Some(1), None, SystemTime::now());
        assert!(out.global_evicted_files > 0, "phase 2 deleted files");
        assert_eq!(snap_files(&dir1, dk, b"a").len(), 1, "newest kept");
        assert!(tracked(&dir1).is_none(), "swept tree's counter dropped");
        assert!(tracked(&dir2).is_some(), "another tree's counter survives");
        Ok(())
    }

    /// Two keys that differ only in code hash name one directory and share one
    /// counter, so a caller cannot address a second counter for it. Fails if
    /// the counter is keyed by the whole `DelegateKey`.
    #[tokio::test]
    async fn local_quota_counter_is_shared_across_code_hashes()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
        let delegate = Delegate::from((&vec![0x69].into(), &vec![].into()));
        let dk = delegate.key();
        let mut bytes = [0u8; 32];
        bytes.copy_from_slice(dk.bytes());
        let other = DelegateKey::new(bytes, CodeHash::new([0xaa; 32]));
        assert_ne!(dk, &other);
        put_local(&mut store, dk, b"a", vec![1u8; 10])?;
        let tracked = super::super::quota::local_quota_tracked_for_test(&secrets_dir, dk);
        assert!(tracked.is_some());
        assert_eq!(
            super::super::quota::local_quota_tracked_for_test(&secrets_dir, &other),
            tracked
        );
        Ok(())
    }

    /// A write whose quota measurement hits an I/O error fails with that error
    /// and leaves no counter. The error is an unreadable directory among the
    /// delegate's files.
    #[cfg(unix)]
    #[tokio::test]
    async fn local_quota_measurement_io_error_fails_the_write()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::os::unix::fs::PermissionsExt;
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
        let delegate = Delegate::from((&vec![0x6a].into(), &vec![].into()));
        let dk = delegate.key();
        let bad = secrets_dir.join(dk.encode()).join("unreadable");
        std::fs::create_dir_all(&bad)?;
        std::fs::set_permissions(&bad, std::fs::Permissions::from_mode(0o000))?;
        let readable = std::fs::read_dir(&bad).is_ok();
        let result = put_local(&mut store, dk, b"a", vec![1u8; 10]);
        std::fs::set_permissions(&bad, std::fs::Permissions::from_mode(0o755))?;
        if readable {
            // Permissions are not enforced for this user (root).
            return Ok(());
        }
        let err = result.expect_err("must fail");
        assert!(
            matches!(
                err.deref(),
                RuntimeInnerError::SecretStoreError(SecretStoreError::IO(_))
            ),
            "{err:?}"
        );
        assert_eq!(
            super::super::quota::local_quota_tracked_for_test(&secrets_dir, dk),
            None
        );
        Ok(())
    }

    /// A `.keys` registry written before key lengths were bounded can exceed
    /// what this code writes. It is still loaded: its short keys enumerate,
    /// its long keys are dropped from enumeration, and the next registry write
    /// stores only the short ones.
    #[tokio::test]
    async fn legacy_oversized_key_registry_keeps_its_short_keys()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
        let delegate = Delegate::from((&vec![0x46].into(), &vec![].into()));
        let dk = delegate.key();
        put_local(&mut store, dk, b"seed", vec![1])?;

        // A validly encrypted registry past the written bound: 9 keys of
        // 1 MiB plus two short keys.
        let mut keys: Vec<Vec<u8>> = (0u8..9).map(|i| vec![i; 1024 * 1024]).collect();
        keys.push(b"seed".to_vec());
        keys.push(b"short".to_vec());
        let enc = store.encryption_for_scope_read(dk, &SecretScope::Local);
        store.write_key_registry(dk, &SecretScope::Local, &enc, &keys)?;
        let path = store.key_registry_path(dk, &SecretScope::Local);
        assert!(std::fs::metadata(&path)?.len() > MAX_KEY_REGISTRY_FILE_BYTES);

        let mut listed = store.list_secret_keys(dk, SecretScope::Local, b"")?;
        listed.sort();
        assert_eq!(listed, vec![b"seed".to_vec(), b"short".to_vec()]);

        put_local(&mut store, dk, b"other", vec![1])?;
        assert!(
            std::fs::metadata(&path)?.len() <= MAX_KEY_REGISTRY_FILE_BYTES,
            "the next registry write stores only the short keys"
        );
        let mut listed = store.list_secret_keys(dk, SecretScope::Local, b"")?;
        listed.sort();
        assert_eq!(
            listed,
            vec![b"other".to_vec(), b"seed".to_vec(), b"short".to_vec()]
        );
        Ok(())
    }

    /// A `.keys` registry larger than any release has written is not loaded:
    /// it enumerates as empty (the corrupt-registry policy) and stays on disk.
    #[tokio::test]
    async fn oversized_key_registry_is_not_loaded() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        let db = create_test_db(temp_dir.path()).await;
        // The Local quota is off: the registry alone is past it, which is not
        // what this test is about.
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?
            .with_local_delegate_quota(0);
        let delegate = Delegate::from((&vec![0x46].into(), &vec![].into()));
        let dk = delegate.key();
        put_local(&mut store, dk, b"seed", vec![1])?;

        // A validly encrypted registry past the load bound (65 keys of 1 MiB).
        let keys: Vec<Vec<u8>> = (0u8..65).map(|i| vec![i; 1024 * 1024]).collect();
        let enc = store.encryption_for_scope_read(dk, &SecretScope::Local);
        store.write_key_registry(dk, &SecretScope::Local, &enc, &keys)?;
        let path = store.key_registry_path(dk, &SecretScope::Local);
        let on_disk = std::fs::read(&path)?;
        assert!(on_disk.len() as u64 > MAX_LEGACY_KEY_REGISTRY_FILE_BYTES);

        assert!(
            store
                .list_secret_keys(dk, SecretScope::Local, b"")?
                .is_empty()
        );
        // A registry write must not overwrite it.
        put_local(&mut store, dk, b"other", vec![1])?;
        assert_eq!(std::fs::read(&path)?, on_disk, "registry left untouched");
        Ok(())
    }

    /// A key longer than `MAX_SECRET_KEY_BYTES` (possible through import or the
    /// CLI, which do not go through the host function) is stored and readable
    /// but not registered for enumeration, so the registry stays bounded.
    #[tokio::test]
    async fn overlong_key_is_stored_but_not_registered() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
        let delegate = Delegate::from((&vec![0x47].into(), &vec![].into()));
        let dk = delegate.key();
        let long = vec![b'x'; MAX_SECRET_KEY_BYTES + 1];
        let at_max = vec![b'y'; MAX_SECRET_KEY_BYTES];
        put_local(&mut store, dk, &long, vec![1])?;
        put_local(&mut store, dk, &at_max, vec![2])?;
        assert_eq!(
            store
                .get_secret(dk, &SecretsId::new(long.clone()), SecretScope::Local)?
                .as_slice(),
            &[1]
        );
        assert_eq!(
            store.list_secret_keys(dk, SecretScope::Local, b"")?,
            vec![at_max]
        );
        Ok(())
    }

    /// quota = 0 disables enforcement entirely: a user write of any size
    /// succeeds and the tracker stays empty (the seed/increment path is skipped).
    #[tokio::test]
    async fn quota_zero_disables_enforcement() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store =
            SecretsStore::new(secrets_dir.clone(), Default::default(), db)?.with_user_quota(0);
        assert_eq!(store.user_quota_limit_bytes(), 0);

        let delegate = Delegate::from((&vec![70].into(), &vec![].into()));
        let (id, dek) = fresh_user(&secrets_dir, 0x70);
        store.store_secret(
            delegate.key(),
            &SecretsId::new(vec![1]),
            SecretScope::User {
                id: &id,
                dek_secret: &dek,
            },
            Zeroizing::new(vec![0u8; 1_000_000]),
        )?;
        assert_eq!(
            quota_tracked_total_for_test(&secrets_dir, &id),
            None,
            "quota=0 must skip the tracker entirely (no seed, no increment)"
        );
        Ok(())
    }

    /// Overwriting a user secret charges only the DELTA: replacing a blob with a
    /// larger one adds (new - old); replacing with a smaller one frees
    /// (old - new). Confirms the counter never double-counts an overwrite.
    #[tokio::test]
    async fn overwrite_charges_only_delta() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?
            .with_user_quota(100_000);

        let delegate = Delegate::from((&vec![80].into(), &vec![].into()));
        let (id, dek) = fresh_user(&secrets_dir, 0x80);
        let secret_id = SecretsId::new(vec![1]);
        // The key (vec![1]) is unchanged across overwrites, so the `.keys`
        // registry size is constant — only the value blob's size changes.
        let keys = keys_registry_on_disk_size(&[&[1]]);

        // First write: 100 bytes.
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::User {
                id: &id,
                dek_secret: &dek,
            },
            Zeroizing::new(vec![1u8; 100]),
        )?;
        assert_eq!(
            quota_tracked_total_for_test(&secrets_dir, &id),
            Some(on_disk_size(100) + keys)
        );

        // Overwrite SAME key with 300 bytes: total must be the new blob's size
        // + the (unchanged) `.keys`, not first+second.
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::User {
                id: &id,
                dek_secret: &dek,
            },
            Zeroizing::new(vec![2u8; 300]),
        )?;
        assert_eq!(
            quota_tracked_total_for_test(&secrets_dir, &id),
            Some(on_disk_size(300) + keys),
            "overwrite must charge only the value delta, not double-count"
        );

        // Overwrite again with a SMALLER blob: total shrinks accordingly.
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::User {
                id: &id,
                dek_secret: &dek,
            },
            Zeroizing::new(vec![3u8; 10]),
        )?;
        assert_eq!(
            quota_tracked_total_for_test(&secrets_dir, &id),
            Some(on_disk_size(10) + keys),
            "shrinking overwrite must free the freed value bytes"
        );
        Ok(())
    }

    /// BOUNDARY: a write whose projected footprint is EXACTLY the limit is
    /// ALLOWED (the rejection is `projected > limit`, strict). Pins the
    /// allowed/denied edge so a future `>=` typo is caught.
    #[tokio::test]
    async fn projected_equals_limit_is_allowed() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;

        let delegate = Delegate::from((&vec![90].into(), &vec![].into()));
        let (id, dek) = fresh_user(&secrets_dir, 0x90);
        // Quota set to EXACTLY one write's footprint.
        let exact = expected_footprint(&[100], &[&[1]]);
        let mut store =
            SecretsStore::new(secrets_dir.clone(), Default::default(), db)?.with_user_quota(exact);

        // projected == limit → admitted.
        store.store_secret(
            delegate.key(),
            &SecretsId::new(vec![1]),
            SecretScope::User {
                id: &id,
                dek_secret: &dek,
            },
            Zeroizing::new(vec![1u8; 100]),
        )?;
        assert_eq!(
            quota_tracked_total_for_test(&secrets_dir, &id),
            Some(exact),
            "a write landing exactly at the limit must be allowed"
        );

        // One more byte of footprint now crosses → rejected.
        assert!(
            store
                .store_secret(
                    delegate.key(),
                    &SecretsId::new(vec![2]),
                    SecretScope::User {
                        id: &id,
                        dek_secret: &dek,
                    },
                    Zeroizing::new(vec![2u8; 1]),
                )
                .is_err(),
            "any write past the exact limit must be rejected"
        );
        Ok(())
    }

    /// The seed sums a user's bytes spanning TWO delegate dirs (the counter key
    /// is the USER, across all delegates — not per-delegate).
    #[tokio::test]
    async fn multi_delegate_seed_spans_two_delegates() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;

        let delegate_a = Delegate::from((&vec![0xA0].into(), &vec![].into()));
        let delegate_b = Delegate::from((&vec![0xB0].into(), &vec![].into()));
        let (id, dek) = fresh_user(&secrets_dir, 0xA1);

        // Populate one secret under EACH delegate with a quota-disabled store.
        {
            let mut setup = SecretsStore::new(secrets_dir.clone(), Default::default(), db.clone())?;
            setup.store_secret(
                delegate_a.key(),
                &SecretsId::new(vec![1]),
                SecretScope::User {
                    id: &id,
                    dek_secret: &dek,
                },
                Zeroizing::new(vec![1u8; 100]),
            )?;
            setup.store_secret(
                delegate_b.key(),
                &SecretsId::new(vec![2]),
                SecretScope::User {
                    id: &id,
                    dek_secret: &dek,
                },
                Zeroizing::new(vec![2u8; 200]),
            )?;
        }
        // Each delegate has its own value blob + its own 1-key `.keys` file.
        let expected_seed = on_disk_size(100)
            + on_disk_size(200)
            + keys_registry_on_disk_size(&[&[1]])
            + keys_registry_on_disk_size(&[&[2]]);

        quota_reset_user_for_test(&secrets_dir, &id);

        // Quota exactly the cross-delegate seed: a further write must reject,
        // proving the seed counted BOTH delegate dirs.
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?
            .with_user_quota(expected_seed);
        let err = store
            .store_secret(
                delegate_a.key(),
                &SecretsId::new(vec![3]),
                SecretScope::User {
                    id: &id,
                    dek_secret: &dek,
                },
                Zeroizing::new(vec![3u8; 1]),
            )
            .expect_err("seed must span both delegate dirs => already at limit");
        let RuntimeInnerError::SecretStoreError(SecretStoreError::QuotaExceeded { used, .. }) =
            err.deref()
        else {
            panic!("expected QuotaExceeded, got {:?}", err.deref());
        };
        assert_eq!(
            *used, expected_seed,
            "seed must equal the user's bytes summed across BOTH delegates"
        );
        Ok(())
    }

    /// FOOTPRINT (snapshots): a per-user overwrite creates NO `.snapshots/`
    /// directory, while a Local overwrite DOES. Confirms snapshots are disabled
    /// for hosted users (removing that growth vector) and unchanged for Local.
    #[tokio::test]
    async fn user_snapshots_disabled_local_snapshots_kept() -> Result<(), Box<dyn std::error::Error>>
    {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        // Quota off so the footprint accounting doesn't interfere; snapshot
        // behavior is independent of the quota value.
        let mut store =
            SecretsStore::new(secrets_dir.clone(), Default::default(), db)?.with_user_quota(0);

        let delegate = Delegate::from((&vec![0xC0].into(), &vec![].into()));
        let (id, dek) = fresh_user(&secrets_dir, 0xC1);
        let secret_id = SecretsId::new(vec![1]);

        // Two writes to the SAME user key (an overwrite would normally snapshot).
        for v in [10u8, 20u8] {
            store.store_secret(
                delegate.key(),
                &secret_id,
                SecretScope::User {
                    id: &id,
                    dek_secret: &dek,
                },
                Zeroizing::new(vec![v; 32]),
            )?;
        }
        let user_scope_dir = store.scope_dir(
            delegate.key(),
            &SecretScope::User {
                id: &id,
                dek_secret: &dek,
            },
        );
        assert!(
            !user_scope_dir.join(SNAPSHOTS_DIR).exists(),
            "per-user overwrites must NOT create a .snapshots/ directory"
        );

        // Same two writes under Local: a .snapshots/ dir MUST appear.
        for v in [10u8, 20u8] {
            store.store_secret(
                delegate.key(),
                &secret_id,
                SecretScope::Local,
                Zeroizing::new(vec![v; 32]),
            )?;
        }
        let local_scope_dir = store.scope_dir(delegate.key(), &SecretScope::Local);
        assert!(
            local_scope_dir.join(SNAPSHOTS_DIR).exists(),
            "Local overwrites must still snapshot (behavior unchanged)"
        );
        Ok(())
    }

    /// FOOTPRINT (`.keys`): a user who stores many distinct keys with TINY
    /// values is REJECTED once the `.keys` registry growth pushes the total
    /// footprint over the limit — even though no single value blob is large.
    /// This is the `.keys` growth vector the footprint accounting closes.
    #[tokio::test]
    async fn many_keys_rejected_when_footprint_hits_limit() -> Result<(), Box<dyn std::error::Error>>
    {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;

        let delegate = Delegate::from((&vec![0xD0].into(), &vec![].into()));
        let (id, dek) = fresh_user(&secrets_dir, 0xD1);

        // Each key is a 64-byte key with a 1-byte value. A single write's
        // footprint is dominated by the key, not the value, so a small quota is
        // crossed by accumulating keys, not big values.
        let key_len = 64usize;
        let value_len = 1usize;
        let make_key = |n: u8| SecretsId::new(vec![n; key_len]);

        // Allow exactly THREE such writes, then the fourth must be rejected by
        // the `.keys` growth. Build the quota from the exact footprint of three
        // distinct keys + their three value blobs.
        let k1 = vec![1u8; key_len];
        let k2 = vec![2u8; key_len];
        let k3 = vec![3u8; key_len];
        let three_writes = expected_footprint(
            &[value_len, value_len, value_len],
            &[k1.as_slice(), k2.as_slice(), k3.as_slice()],
        );
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?
            .with_user_quota(three_writes);

        for n in 1u8..=3 {
            store.store_secret(
                delegate.key(),
                &make_key(n),
                SecretScope::User {
                    id: &id,
                    dek_secret: &dek,
                },
                Zeroizing::new(vec![0u8; value_len]),
            )?;
        }
        assert_eq!(
            quota_tracked_total_for_test(&secrets_dir, &id),
            Some(three_writes),
            "three key writes must land exactly at the quota"
        );

        // A fourth distinct key (tiny value) is rejected purely because the
        // `.keys` registry (plus the small value blob) would cross the limit.
        let err = store
            .store_secret(
                delegate.key(),
                &make_key(4),
                SecretScope::User {
                    id: &id,
                    dek_secret: &dek,
                },
                Zeroizing::new(vec![0u8; value_len]),
            )
            .expect_err("a fourth distinct key must be rejected by the .keys footprint");
        assert!(matches!(
            err.deref(),
            RuntimeInnerError::SecretStoreError(SecretStoreError::QuotaExceeded { .. })
        ));
        // Footprint unchanged after the rejected write.
        assert_eq!(
            quota_tracked_total_for_test(&secrets_dir, &id),
            Some(three_writes)
        );
        Ok(())
    }

    /// MULTI-STORE: the tracker is namespaced by `(secrets_dir, UserId)`. Two
    /// stores over DIFFERENT base_paths with the SAME UserId must NOT collide —
    /// each seeds + enforces against its own tree — while two stores over the
    /// SAME base_path DO share (the shared-counter property still holds).
    #[tokio::test]
    async fn tracker_namespaced_by_secrets_dir() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let dir_a = temp_dir.path().join("node-a");
        let dir_b = temp_dir.path().join("node-b");
        std::fs::create_dir_all(&dir_a)?;
        std::fs::create_dir_all(&dir_b)?;
        let dba_dir = temp_dir.path().join("dba");
        let dbb_dir = temp_dir.path().join("dbb");
        std::fs::create_dir_all(&dba_dir)?;
        std::fs::create_dir_all(&dbb_dir)?;
        let db_a = create_test_db(&dba_dir).await;
        let db_b = create_test_db(&dbb_dir).await;

        let delegate = Delegate::from((&vec![0xE0].into(), &vec![].into()));
        // SAME UserId across both stores.
        let id = UserId::new([0xE1; 32]);
        quota_reset_user_for_test(&dir_a, &id);
        quota_reset_user_for_test(&dir_b, &id);
        let dek = user_dek(0xAB);

        let one_write = expected_footprint(&[100], &[&[1]]);

        // Store A over dir_a, store B over dir_b, BOTH with a quota of exactly
        // one write. Each must independently admit its own first write — if they
        // shared a counter (the old UserId-only key), B would reject because A
        // already filled the shared quota.
        let mut store_a =
            SecretsStore::new(dir_a.clone(), Default::default(), db_a)?.with_user_quota(one_write);
        let mut store_b =
            SecretsStore::new(dir_b.clone(), Default::default(), db_b)?.with_user_quota(one_write);

        store_a.store_secret(
            delegate.key(),
            &SecretsId::new(vec![1]),
            SecretScope::User {
                id: &id,
                dek_secret: &dek,
            },
            Zeroizing::new(vec![1u8; 100]),
        )?;
        // B's write must SUCCEED despite the same UserId — different secrets_dir
        // => independent counter.
        store_b.store_secret(
            delegate.key(),
            &SecretsId::new(vec![1]),
            SecretScope::User {
                id: &id,
                dek_secret: &dek,
            },
            Zeroizing::new(vec![1u8; 100]),
        )?;

        // The two counters are independent and each holds exactly one write.
        assert_eq!(
            quota_tracked_total_for_test(&dir_a, &id),
            Some(one_write),
            "dir_a counter holds only A's write"
        );
        assert_eq!(
            quota_tracked_total_for_test(&dir_b, &id),
            Some(one_write),
            "dir_b counter holds only B's write (NOT shared with A)"
        );

        // And SAME-dir sharing still holds: a second store over dir_a sees A's
        // bytes and rejects a second write that would exceed dir_a's quota.
        let dba2_dir = temp_dir.path().join("dba2");
        std::fs::create_dir_all(&dba2_dir)?;
        let db_a2 = create_test_db(&dba2_dir).await;
        let mut store_a2 =
            SecretsStore::new(dir_a.clone(), Default::default(), db_a2)?.with_user_quota(one_write);
        let err = store_a2
            .store_secret(
                delegate.key(),
                &SecretsId::new(vec![2]),
                SecretScope::User {
                    id: &id,
                    dek_secret: &dek,
                },
                Zeroizing::new(vec![2u8; 100]),
            )
            .expect_err("a second store over the SAME dir must see the existing footprint");
        assert!(matches!(
            err.deref(),
            RuntimeInnerError::SecretStoreError(SecretStoreError::QuotaExceeded { .. })
        ));
        Ok(())
    }

    /// ORPHAN `.keys`: a `.keys` registry file with NO active value blobs (e.g. a
    /// crash between deleting the last value and `deregister_key`) must still be
    /// counted by the seed — otherwise a post-restart store under-counts and
    /// admits writes past the real footprint (under-enforcement). Simulate the
    /// orphan by deleting the value blob directly, then re-seed via a fresh
    /// store and assert the seeded total includes the orphan `.keys` bytes.
    #[tokio::test]
    async fn orphan_keys_file_counted_in_seed() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;

        let delegate = Delegate::from((&vec![0xF0].into(), &vec![].into()));
        let (id, dek) = fresh_user(&secrets_dir, 0xF1);
        let secret_id = SecretsId::new(vec![1]);

        // Write a secret (quota disabled during setup): creates a value blob AND
        // a `.keys` registry holding key vec![1].
        {
            let mut setup = SecretsStore::new(secrets_dir.clone(), Default::default(), db.clone())?;
            setup.store_secret(
                delegate.key(),
                &secret_id,
                SecretScope::User {
                    id: &id,
                    dek_secret: &dek,
                },
                Zeroizing::new(vec![1u8; 100]),
            )?;
        }

        // Orphan the `.keys` file: delete ONLY the value blob, leaving `.keys`
        // behind (the crash-window state). The `.keys` file must still exist.
        let scope_dir = secrets_dir
            .join(delegate.key().encode())
            .join("users")
            .join(id.encode());
        let value_path = scope_dir.join(secret_id.encode());
        std::fs::remove_file(&value_path)?;
        let keys_path = scope_dir.join(KEY_REGISTRY_FILE);
        assert!(
            keys_path.exists(),
            "precondition: orphan .keys file must remain on disk"
        );
        let orphan_keys_size = std::fs::metadata(&keys_path)?.len();
        assert!(orphan_keys_size > 0);

        // Fresh tracker + a quota-enabled store: the seed (on first touch) must
        // count the orphan `.keys` even though NO active blob remains.
        quota_reset_user_for_test(&secrets_dir, &id);
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?
            .with_user_quota(orphan_keys_size + 10);

        // A 1-byte value (+ a NEW key) would add on_disk_size(1) + a `.keys`
        // entry, which exceeds the 10 free bytes ONLY IF the seed counted the
        // orphan `.keys`. So a rejection proves the orphan was counted.
        let err = store
            .store_secret(
                delegate.key(),
                &SecretsId::new(vec![2]),
                SecretScope::User {
                    id: &id,
                    dek_secret: &dek,
                },
                Zeroizing::new(vec![2u8; 1]),
            )
            .expect_err("seed must include the orphan .keys => over quota");
        let RuntimeInnerError::SecretStoreError(SecretStoreError::QuotaExceeded { used, .. }) =
            err.deref()
        else {
            panic!("expected QuotaExceeded, got {:?}", err.deref());
        };
        assert_eq!(
            *used, orphan_keys_size,
            "seeded total must equal exactly the orphan .keys size (no active blobs)"
        );
        Ok(())
    }

    // ========================================================================
    // Inactive-user TTL reclaim (#4561, P5 of #4381)
    // ========================================================================

    /// Store one user secret under `delegate` for `(id, dek)` and return the
    /// on-disk user-scope dir (`<base>/<delegate>/users/<id>/`). Quota is OFF so
    /// the write always succeeds; we exercise reclaim, not quota.
    fn store_one_user_secret(
        store: &mut SecretsStore,
        delegate: &DelegateKey,
        id: &UserId,
        dek: &Zeroizing<[u8; 32]>,
        secret_id: &SecretsId,
        plaintext: &[u8],
    ) {
        store
            .store_secret(
                delegate,
                secret_id,
                SecretScope::User {
                    id,
                    dek_secret: dek,
                },
                Zeroizing::new(plaintext.to_vec()),
            )
            .expect("user secret write should succeed (quota off)");
    }

    /// Run a sweep with the clock-fault guards DISABLED (no gap detector, no
    /// cap), returning just the reclaim count. Used by the tests that exercise
    /// the pure age-threshold behavior; the guards have their own dedicated
    /// tests. `prev_sweep_now = None`, `max_gap = 0` (detector off),
    /// `max_reclaims = 0` (unbounded).
    fn reclaim_all(base: &Path, db: &Storage, now: u64, ttl: u64) -> usize {
        reclaim_inactive_users(base, db, now, ttl, None, 0, 0, &|| Ok(())).reclaimed
    }

    /// A user whose `.last_seen` is older than the TTL is reclaimed, and EVERY
    /// piece of their durable state is gone afterward: the on-disk user secret
    /// subtree, the activity-marker tree, the ReDb user-index row, and the
    /// process-global quota-tracker entry. (A live store that outlives the reclaim
    /// is covered by `reclaimed_user_who_returns_gets_a_fresh_index_row`.)
    #[tokio::test]
    async fn reclaim_inactive_user_clears_all_durable_state()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        // Quota ON so the write seeds the process-global tracker entry — that's
        // the state location whose removal we assert below. (With quota off the
        // tracker is never touched, so there'd be nothing to clear.)
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db.clone())?
            .with_user_quota(1 << 20);

        let delegate = Delegate::from((&vec![41].into(), &vec![].into()));
        let (id, dek) = fresh_user(&secrets_dir, 0x41);
        let secret_id = SecretsId::new(vec![42]);
        store_one_user_secret(
            &mut store,
            delegate.key(),
            &id,
            &dek,
            &secret_id,
            b"keepsake",
        );

        // Stamp an OLD activity marker (now - 100 days), TTL = 30 days.
        let now = 1_000_000_000u64;
        let ttl = DEFAULT_PER_USER_INACTIVE_TTL_SECS; // 30 days
        let old = now - 100 * 86_400;
        assert!(
            stamp_user_last_seen(&secrets_dir, &id, old, /*debounce*/ 0),
            "first stamp must write"
        );

        // Pre-conditions: state exists across all four locations.
        let user_dir = scope_user_dir(&secrets_dir, delegate.key(), &id);
        assert!(
            user_dir.exists(),
            "user secret dir must exist before reclaim"
        );
        assert!(
            user_activity_dir(&secrets_dir, &id)
                .join(LAST_SEEN_FILE)
                .exists(),
            "marker must exist before reclaim"
        );
        assert!(
            db.get_user_secrets_index(delegate.key(), id.as_bytes())?
                .is_some(),
            "ReDb index row must exist before reclaim"
        );
        assert!(
            quota_tracked_total_for_test(&secrets_dir, &id).is_some(),
            "quota tracker entry must exist before reclaim (seeded by the write)"
        );

        // Sweep: the user is past TTL, so they are reclaimed.
        let reclaimed = reclaim_all(&secrets_dir, &db, now, ttl);
        assert_eq!(reclaimed, 1, "the one over-TTL user must be reclaimed");

        // Post-conditions: ALL durable state is gone.
        assert!(!user_dir.exists(), "user secret subtree must be removed");
        assert!(
            !user_activity_dir(&secrets_dir, &id).exists(),
            "activity-marker tree must be removed"
        );
        assert!(
            db.get_user_secrets_index(delegate.key(), id.as_bytes())?
                .is_none(),
            "ReDb index row must be removed"
        );
        assert!(
            quota_tracked_total_for_test(&secrets_dir, &id).is_none(),
            "quota-tracker entry must be removed"
        );
        Ok(())
    }

    /// Path to `<base>/<delegate>/users/<id>/` for assertions (mirrors
    /// `scope_dir` for the User scope).
    fn scope_user_dir(base: &Path, delegate: &DelegateKey, id: &UserId) -> PathBuf {
        base.join(delegate.encode())
            .join(USERS_DIR)
            .join(id.encode())
    }

    /// A user reclaimed for inactivity while the node keeps running, who then
    /// returns, gets an index row listing exactly what they stored since. The
    /// reclaim runs on the durable layer and cannot reach a live store, so a
    /// store that kept its own copy of the row would either skip the write
    /// (same secret again) or bring the deleted secret's hash back (a new one).
    #[tokio::test]
    async fn reclaimed_user_who_returns_gets_a_fresh_index_row()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db.clone())?;

        let delegate = Delegate::from((&vec![43].into(), &vec![].into()));
        let first = SecretsId::new(vec![44]);
        let second = SecretsId::new(vec![45]);

        for (id_byte, stored_on_return) in [(0x43, &first), (0x44, &second)] {
            let (id, dek) = fresh_user(&secrets_dir, id_byte);
            store_one_user_secret(&mut store, delegate.key(), &id, &dek, &first, b"v");
            assert_eq!(
                db.get_user_secrets_index(delegate.key(), id.as_bytes())?,
                Some(vec![*first.hash()]),
                "pre-condition: the first write is indexed"
            );

            reclaim_user(&secrets_dir, &db, &id);
            assert_eq!(
                db.get_user_secrets_index(delegate.key(), id.as_bytes())?,
                None,
                "pre-condition: reclaim removes the index row"
            );

            store_one_user_secret(
                &mut store,
                delegate.key(),
                &id,
                &dek,
                stored_on_return,
                b"v2",
            );
            assert_eq!(
                db.get_user_secrets_index(delegate.key(), id.as_bytes())?,
                Some(vec![*stored_on_return.hash()]),
                "the returning user's row must list exactly the secret stored since"
            );

            // What the user sees: an export carries the delegate's real code hash,
            // also from another executor's store.
            let other = SecretsStore::new(secrets_dir.clone(), Default::default(), db.clone())?;
            for exporting in [&store, &other] {
                let entries = exporting.export_scope_entries(SecretScope::User {
                    id: &id,
                    dek_secret: &dek,
                })?;
                assert_eq!(entries.len(), 1);
                assert_eq!(
                    entries[0].delegate_key.code_hash(),
                    delegate.key().code_hash(),
                    "the export must not carry the placeholder code hash"
                );
            }
        }
        Ok(())
    }

    /// A malformed index row (its length is not a multiple of 32) must not lock
    /// the user out: the next write replaces it, and a remove clears it.
    #[tokio::test]
    async fn malformed_user_index_row_is_replaced_by_the_next_write()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db.clone())?;

        let delegate = Delegate::from((&vec![49].into(), &vec![].into()));
        let (id, dek) = fresh_user(&secrets_dir, 0x49);
        let secret_id = SecretsId::new(vec![50]);

        db.test_put_raw_user_secrets_index(delegate.key(), id.as_bytes(), &[0x66; 33]);
        assert!(
            db.get_user_secrets_index(delegate.key(), id.as_bytes())
                .is_err(),
            "pre-condition: the row is malformed"
        );
        store_one_user_secret(&mut store, delegate.key(), &id, &dek, &secret_id, b"v");
        assert_eq!(
            db.get_user_secrets_index(delegate.key(), id.as_bytes())?,
            Some(vec![*secret_id.hash()]),
        );

        db.test_put_raw_user_secrets_index(delegate.key(), id.as_bytes(), &[0x66; 33]);
        store.remove_secret(
            delegate.key(),
            &secret_id,
            SecretScope::User {
                id: &id,
                dek_secret: &dek,
            },
        )?;
        assert_eq!(
            db.get_user_secrets_index(delegate.key(), id.as_bytes())?,
            None
        );
        Ok(())
    }

    /// Restoring a user's snapshot after a reclaim must put the secret back in
    /// the index row. User writes take no snapshots, so one from an older
    /// version is staged by hand.
    #[tokio::test]
    async fn restore_after_reclaim_repopulates_the_user_index_row()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db.clone())?;

        let delegate = Delegate::from((&vec![51].into(), &vec![].into()));
        let (id, dek) = fresh_user(&secrets_dir, 0x51);
        let secret_id = SecretsId::new(vec![52]);
        store_one_user_secret(&mut store, delegate.key(), &id, &dek, &secret_id, b"v");
        let scope = || SecretScope::User {
            id: &id,
            dek_secret: &dek,
        };
        let scope_dir = store.scope_dir(delegate.key(), &scope());
        let blob = std::fs::read(scope_dir.join(secret_id.encode()))?;

        reclaim_user(&secrets_dir, &db, &id);
        assert_eq!(
            db.get_user_secrets_index(delegate.key(), id.as_bytes())?,
            None
        );

        let timestamp_ms = 1_700_000_000_000;
        let snap_dir = scope_dir.join(".snapshots").join(secret_id.encode());
        std::fs::create_dir_all(&snap_dir)?;
        std::fs::write(snap_dir.join(timestamp_ms.to_string()), blob)?;
        store.restore_snapshot(delegate.key(), &secret_id, scope(), timestamp_ms)?;

        assert_eq!(
            db.get_user_secrets_index(delegate.key(), id.as_bytes())?,
            Some(vec![*secret_id.hash()]),
        );
        Ok(())
    }

    /// Removing a secret after returning must leave only what the user stored
    /// since the reclaim, not the hashes that the reclaim deleted.
    #[tokio::test]
    async fn remove_after_reclaim_does_not_resurrect_reclaimed_hashes()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db.clone())?;

        let delegate = Delegate::from((&vec![46].into(), &vec![].into()));
        let (id, dek) = fresh_user(&secrets_dir, 0x46);
        let first = SecretsId::new(vec![47]);
        let second = SecretsId::new(vec![48]);
        store_one_user_secret(&mut store, delegate.key(), &id, &dek, &first, b"v");
        store_one_user_secret(&mut store, delegate.key(), &id, &dek, &second, b"v");
        reclaim_user(&secrets_dir, &db, &id);

        store.remove_secret(
            delegate.key(),
            &first,
            SecretScope::User {
                id: &id,
                dek_secret: &dek,
            },
        )?;
        assert_eq!(
            db.get_user_secrets_index(delegate.key(), id.as_bytes())?,
            None,
            "the reclaimed second secret must not come back into the index"
        );
        Ok(())
    }

    /// An ACTIVE user (recently stamped) is NOT reclaimed even when other,
    /// inactive users are. This is the cardinal safety property.
    #[tokio::test]
    async fn active_user_is_never_reclaimed() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db.clone())?;

        let delegate = Delegate::from((&vec![45].into(), &vec![].into()));
        let (active, dek_a) = fresh_user(&secrets_dir, 0x45);
        let (stale, dek_s) = fresh_user(&secrets_dir, 0x46);
        store_one_user_secret(
            &mut store,
            delegate.key(),
            &active,
            &dek_a,
            &SecretsId::new(vec![1]),
            b"a",
        );
        store_one_user_secret(
            &mut store,
            delegate.key(),
            &stale,
            &dek_s,
            &SecretsId::new(vec![2]),
            b"s",
        );

        let now = 2_000_000_000u64;
        let ttl = 30 * 86_400;
        // Active: stamped 1 hour ago. Stale: stamped 40 days ago.
        assert!(stamp_user_last_seen(&secrets_dir, &active, now - 3_600, 0));
        assert!(stamp_user_last_seen(
            &secrets_dir,
            &stale,
            now - 40 * 86_400,
            0
        ));

        let reclaimed = reclaim_all(&secrets_dir, &db, now, ttl);
        assert_eq!(reclaimed, 1, "only the stale user is reclaimed");

        assert!(
            scope_user_dir(&secrets_dir, delegate.key(), &active).exists(),
            "ACTIVE user's data MUST survive (no silent data loss)"
        );
        assert!(
            !scope_user_dir(&secrets_dir, delegate.key(), &stale).exists(),
            "stale user's data is gone"
        );
        Ok(())
    }

    /// A user with NO marker yet is seeded with `.last_seen = now` on discovery
    /// and granted a full TTL grace period instead of immediate reclaim.
    #[tokio::test]
    async fn user_without_marker_is_not_reclaimed() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db.clone())?;

        let delegate = Delegate::from((&vec![47].into(), &vec![].into()));
        let (id, dek) = fresh_user(&secrets_dir, 0x47);
        store_one_user_secret(
            &mut store,
            delegate.key(),
            &id,
            &dek,
            &SecretsId::new(vec![1]),
            b"x",
        );
        // No marker yet: discovery seeds `.last_seen = now`, granting a full
        // `ttl` grace period so this user is not reclaimed on discovery.
        let now = 3_000_000_000u64;
        let reclaimed = reclaim_all(&secrets_dir, &db, now, 30 * 86_400);
        assert_eq!(
            reclaimed, 0,
            "an unmarked user is granted a full TTL grace period instead of immediate reclaim"
        );
        assert!(
            scope_user_dir(&secrets_dir, delegate.key(), &id).exists(),
            "their data must survive"
        );
        Ok(())
    }

    /// Reclaim is IDEMPOTENT: running it twice on the same user finishes cleanly
    /// (a crash mid-reclaim is recovered by the next sweep).
    #[tokio::test]
    async fn reclaim_is_idempotent() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db.clone())?;

        let delegate = Delegate::from((&vec![48].into(), &vec![].into()));
        let (id, dek) = fresh_user(&secrets_dir, 0x48);
        store_one_user_secret(
            &mut store,
            delegate.key(),
            &id,
            &dek,
            &SecretsId::new(vec![1]),
            b"y",
        );

        // First reclaim removes everything.
        reclaim_user(&secrets_dir, &db, &id);
        assert!(!scope_user_dir(&secrets_dir, delegate.key(), &id).exists());
        // Second reclaim on the now-empty user must NOT panic and must be a
        // clean no-op (NotFound everywhere is treated as success).
        reclaim_user(&secrets_dir, &db, &id);
        assert!(
            db.get_user_secrets_index(delegate.key(), id.as_bytes())?
                .is_none(),
            "re-run stays clean"
        );
        Ok(())
    }

    /// Local (single-user) data is NEVER enumerated or reclaimed. Local secrets
    /// live at `<base>/<delegate>/<secret>` (NOT under any `users/<id>/` tree),
    /// so the sweep — which only walks `<base>/users/` for candidates — never
    /// sees them. Also confirms the sweep finds ZERO candidates with no markers.
    #[tokio::test]
    async fn local_data_is_never_reclaimed() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db.clone())?;

        // Write a LOCAL secret (the single-user path).
        let delegate = Delegate::from((&vec![49].into(), &vec![].into()));
        let (cipher, nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), cipher, nonce)?;
        let secret_id = SecretsId::new(vec![50]);
        store.store_secret(
            delegate.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"local-only".to_vec()),
        )?;
        let local_dir = secrets_dir.join(delegate.key().encode());
        assert!(local_dir.join(secret_id.encode()).exists());

        // The sweep finds no candidates (no `users/` markers) and reclaims none.
        let now = 4_000_000_000u64;
        assert!(
            enumerate_marked_users(&secrets_dir).is_empty(),
            "a Local-only node has no marked users"
        );
        let reclaimed = reclaim_all(&secrets_dir, &db, now, 1 /* aggressive TTL */);
        assert_eq!(reclaimed, 0, "Local data must never be reclaimed");
        assert!(
            local_dir.join(secret_id.encode()).exists(),
            "the Local secret blob must still be on disk"
        );
        // And `get_secret` still reads it.
        assert!(
            store
                .get_secret(delegate.key(), &secret_id, SecretScope::Local)
                .is_ok(),
            "Local secret must remain readable"
        );
        Ok(())
    }

    /// `ttl == 0` disables the sweep: even an ancient user is not reclaimed.
    #[tokio::test]
    async fn ttl_zero_disables_sweep() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db.clone())?;

        let delegate = Delegate::from((&vec![51].into(), &vec![].into()));
        let (id, dek) = fresh_user(&secrets_dir, 0x51);
        store_one_user_secret(
            &mut store,
            delegate.key(),
            &id,
            &dek,
            &SecretsId::new(vec![1]),
            b"z",
        );
        assert!(stamp_user_last_seen(&secrets_dir, &id, 0, 0)); // epoch 0 => ancient

        let now = 5_000_000_000u64;
        let reclaimed = reclaim_all(&secrets_dir, &db, now, 0);
        assert_eq!(reclaimed, 0, "ttl == 0 must reclaim nothing");
        assert!(scope_user_dir(&secrets_dir, delegate.key(), &id).exists());
        Ok(())
    }

    /// A user whose ONLY footprint is a `.last_seen` marker has quota usage 0 —
    /// the marker lives outside any `<delegate>/users/<id>/` tree, so the quota
    /// disk walk never counts it.
    #[tokio::test]
    async fn last_seen_marker_does_not_count_toward_quota() -> Result<(), Box<dyn std::error::Error>>
    {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        // Quota ON so the seed walk runs.
        let store =
            SecretsStore::new(secrets_dir.clone(), Default::default(), db)?.with_user_quota(4096);

        let (id, dek) = fresh_user(&secrets_dir, 0x52);
        // Only a marker, no secrets.
        assert!(stamp_user_last_seen(&secrets_dir, &id, 123, 0));

        // The quota seed walk for this user must sum to 0 (the marker is invisible
        // to it).
        let scope = SecretScope::User {
            id: &id,
            dek_secret: &dek,
        };
        let seeded = store.seeded_user_total(&scope)?;
        assert_eq!(
            seeded, 0,
            ".last_seen marker must NOT count toward the per-user quota"
        );
        Ok(())
    }

    /// Reclaiming a user whose on-disk blob is missing but whose ReDb index row
    /// dangles does NOT panic — both `reclaim_user` and a subsequent
    /// `get_secret` on the dangling row return gracefully.
    #[tokio::test]
    async fn reclaim_with_dangling_blob_does_not_panic() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db.clone())?;

        let delegate = Delegate::from((&vec![53].into(), &vec![].into()));
        let (id, dek) = fresh_user(&secrets_dir, 0x53);
        let secret_id = SecretsId::new(vec![54]);
        store_one_user_secret(&mut store, delegate.key(), &id, &dek, &secret_id, b"q");

        // Delete the on-disk blob out from under the index (simulate a crash
        // between disk-delete and index-remove).
        let blob = scope_user_dir(&secrets_dir, delegate.key(), &id).join(secret_id.encode());
        std::fs::remove_file(&blob)?;
        // Reading the dangling row returns MissingSecret, not a panic.
        assert!(matches!(
            store.get_secret(
                delegate.key(),
                &secret_id,
                SecretScope::User {
                    id: &id,
                    dek_secret: &dek
                },
            ),
            Err(SecretStoreError::MissingSecret(_))
        ));
        // Reclaim cleans up the dangling row without panicking.
        reclaim_user(&secrets_dir, &db, &id);
        assert!(
            db.get_user_secrets_index(delegate.key(), id.as_bytes())?
                .is_none(),
            "dangling index row removed"
        );
        Ok(())
    }

    /// The stamp DEBOUNCES: a second stamp within the debounce interval does not
    /// rewrite the marker (returns false, value unchanged); past the interval it
    /// does.
    #[test]
    fn stamp_last_seen_debounces() {
        let temp_dir = tempfile::tempdir().unwrap();
        let base = temp_dir.path();
        let id = UserId::new([0x60; 32]);
        let debounce = 3_600u64;

        // First stamp at t=1000 writes.
        assert!(stamp_user_last_seen(base, &id, 1_000, debounce));
        assert_eq!(read_user_last_seen(base, &id), Some(1_000));

        // Second stamp 10 minutes later (< 1h debounce) is a no-op.
        assert!(!stamp_user_last_seen(base, &id, 1_600, debounce));
        assert_eq!(
            read_user_last_seen(base, &id),
            Some(1_000),
            "debounced stamp must not rewrite"
        );

        // Stamp past the debounce interval rewrites.
        assert!(stamp_user_last_seen(
            base,
            &id,
            1_000 + debounce + 1,
            debounce
        ));
        assert_eq!(read_user_last_seen(base, &id), Some(1_000 + debounce + 1));
    }

    /// Reconnect-during-sweep race: a user enumerated as a candidate who
    /// restamps to `now` before the per-user delete is RE-CHECKED and spared.
    /// We simulate it by stamping old, then fresh, then running the sweep — the
    /// re-read inside `reclaim_inactive_users` sees the fresh stamp.
    #[tokio::test]
    async fn reconnect_during_sweep_spares_user() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db.clone())?;

        let delegate = Delegate::from((&vec![55].into(), &vec![].into()));
        let (id, dek) = fresh_user(&secrets_dir, 0x55);
        store_one_user_secret(
            &mut store,
            delegate.key(),
            &id,
            &dek,
            &SecretsId::new(vec![1]),
            b"r",
        );

        let now = 6_000_000_000u64;
        // The user reconnected: their marker is fresh (== now), debounce 0.
        assert!(stamp_user_last_seen(&secrets_dir, &id, now, 0));
        let reclaimed = reclaim_all(&secrets_dir, &db, now, 30 * 86_400);
        assert_eq!(
            reclaimed, 0,
            "a freshly-stamped user is spared by the re-check"
        );
        assert!(scope_user_dir(&secrets_dir, delegate.key(), &id).exists());
        Ok(())
    }

    /// `spawn_inactive_user_sweep` returns `None` when the TTL is 0 (disabled),
    /// and a live handle otherwise.
    #[tokio::test]
    async fn spawn_sweep_respects_ttl_zero() {
        let temp_dir = tempfile::tempdir().unwrap();
        let base = temp_dir.path().to_path_buf();
        let db = create_test_db(temp_dir.path()).await;
        assert!(
            spawn_inactive_user_sweep(base.clone(), db.clone(), 0, 3_600, None).is_none(),
            "ttl == 0 => no sweep task spawned"
        );
        let handle = spawn_inactive_user_sweep(base, db, 30 * 86_400, 3_600, None);
        assert!(handle.is_some(), "non-zero ttl spawns a task");
        handle.unwrap().abort();
    }

    /// A node dir with one over-TTL user per seed, for the permission tests.
    async fn store_with_expired_users(
        root: &Path,
        seeds: &[u8],
        now: u64,
        ttl: u64,
    ) -> (PathBuf, Storage, DelegateKey, Vec<UserId>) {
        let secrets_dir = root.join("s");
        std::fs::create_dir_all(&secrets_dir).unwrap();
        let db = create_test_db(root).await;
        let mut store =
            SecretsStore::new(secrets_dir.clone(), Default::default(), db.clone()).unwrap();
        let delegate = Delegate::from((&vec![90].into(), &vec![].into()));
        let mut ids = Vec::new();
        for seed in seeds {
            let (id, dek) = fresh_user(&secrets_dir, *seed);
            let secret = SecretsId::new(vec![*seed]);
            store_one_user_secret(&mut store, delegate.key(), &id, &dek, &secret, b"p");
            assert!(stamp_user_last_seen(&secrets_dir, &id, now - ttl - 1, 0));
            ids.push(id);
        }
        (secrets_dir, db, delegate.key().clone(), ids)
    }

    /// Without permission a pass changes nothing at all: nobody is deleted, and
    /// a user without a marker is not stamped either, as their real marker may
    /// still be on its way from the other node. With permission it deletes.
    #[tokio::test]
    async fn sweep_without_permission_changes_nothing() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (now, ttl) = (10_000_000, 30 * 86_400);
        let (base, db, delegate, ids) =
            store_with_expired_users(temp_dir.path(), &[0x91, 0x92], now, ttl).await;
        let (expired, unmarked) = (ids[0], ids[1]);
        std::fs::remove_dir_all(user_activity_dir(&base, &unmarked)).unwrap();

        let refused =
            reclaim_inactive_users(&base, &db, now, ttl, None, 0, 0, &|| Err("no".into()));
        assert_eq!(
            refused,
            SweepOutcome {
                no_permission: true,
                ..Default::default()
            }
        );
        assert!(scope_user_dir(&base, &delegate, &expired).exists());
        assert!(
            db.get_user_secrets_index(&delegate, expired.as_bytes())
                .unwrap()
                .is_some()
        );
        assert!(!user_activity_dir(&base, &unmarked).exists());

        let allowed = reclaim_inactive_users(&base, &db, now, ttl, None, 0, 0, &|| Ok(()));
        assert_eq!((allowed.reclaimed, allowed.no_permission), (1, false));
        assert!(!scope_user_dir(&base, &delegate, &expired).exists());
        assert!(scope_user_dir(&base, &delegate, &unmarked).exists());
    }

    /// The clock is checked even when permission is missing. Otherwise the refused
    /// pass would make a jumped clock the new baseline, and the next pass with
    /// permission would delete everyone.
    #[tokio::test]
    async fn sweep_without_permission_still_notices_a_clock_jump() {
        let temp_dir = tempfile::tempdir().unwrap();
        let db = create_test_db(temp_dir.path()).await;
        let (now, max_gap) = (10_000_000, 100);
        let pass = |prev| {
            reclaim_inactive_users(
                temp_dir.path(),
                &db,
                now,
                50,
                Some(prev),
                max_gap,
                0,
                &|| Err("no".into()),
            )
        };
        let jumped = pass(now - max_gap - 1);
        assert_eq!((jumped.skipped_gap, jumped.no_permission), (true, false));
        let normal = pass(now - max_gap);
        assert_eq!((normal.skipped_gap, normal.no_permission), (false, true));
    }

    /// Source pin: the node hands the configured file to the sweep. With `None`
    /// there, the option would be accepted and protect nobody.
    #[test]
    fn pool_passes_the_permission_file_to_the_sweep() {
        let src = include_str!("../../contract/executor/runtime/pool.rs");
        let (_, call) = src
            .split_once("crate::wasm_runtime::spawn_inactive_user_sweep(")
            .expect("pool.rs spawns the sweep");
        let (args, _) = call.split_once(".map(").expect("end of the call");
        assert!(
            args.lines()
                .any(|l| l.trim() == "config.inactive_user_sweep_permission_file.clone(),"),
            "{args}"
        );
    }

    /// Permission that ends during a pass spares everyone not yet deleted.
    #[tokio::test]
    async fn sweep_stops_when_permission_ends_during_a_pass() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (now, ttl) = (10_000_000, 30 * 86_400);
        let (base, db, delegate, ids) =
            store_with_expired_users(temp_dir.path(), &[0x93, 0x94, 0x95], now, ttl).await;

        // Yes for the start of the pass and for the first user, then no.
        let asked = std::cell::Cell::new(0);
        let permission = || {
            asked.set(asked.get() + 1);
            if asked.get() <= 2 {
                Ok(())
            } else {
                Err("copying broke".to_string())
            }
        };
        let out = reclaim_inactive_users(&base, &db, now, ttl, None, 0, 0, &permission);
        assert_eq!((out.reclaimed, out.no_permission), (1, true));
        let left = ids
            .iter()
            .filter(|id| scope_user_dir(&base, &delegate, id).exists())
            .count();
        assert_eq!(left, 2);
    }

    /// A visit that is copied in just before permission is given counts: the
    /// marker must be read after asking, not before.
    #[tokio::test]
    async fn sweep_reads_the_last_visit_after_asking_for_permission() {
        let temp_dir = tempfile::tempdir().unwrap();
        let (now, ttl) = (10_000_000, 30 * 86_400);
        let (base, db, delegate, ids) =
            store_with_expired_users(temp_dir.path(), &[0x96], now, ttl).await;

        let asked = std::cell::Cell::new(0);
        let permission = || {
            asked.set(asked.get() + 1);
            if asked.get() == 2 {
                assert!(stamp_user_last_seen(&base, &ids[0], now, 0));
            }
            Ok(())
        };
        let out = reclaim_inactive_users(&base, &db, now, ttl, None, 0, 0, &permission);
        assert_eq!(asked.get(), 2, "once for the pass, once for the user");
        assert_eq!(out.reclaimed, 0);
        assert!(scope_user_dir(&base, &delegate, &ids[0]).exists());
    }

    /// The file allows deletion only while it exists and is fresh. A time in the
    /// future (the clock was set back) is no permission.
    #[test]
    fn sweep_permission_needs_a_fresh_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("may-delete");
        assert!(sweep_permission(&path).is_err(), "missing");
        assert!(sweep_permission(dir.path()).is_err(), "a directory");

        let file = std::fs::File::create(&path).unwrap();
        assert_eq!(sweep_permission(&path), Ok(()), "just written");

        let margin = std::time::Duration::from_secs(60);
        let now = std::time::SystemTime::now();
        file.set_modified(now - (SWEEP_PERMISSION_MAX_AGE - margin))
            .unwrap();
        assert_eq!(sweep_permission(&path), Ok(()), "within the limit");
        file.set_modified(now - (SWEEP_PERMISSION_MAX_AGE + std::time::Duration::from_secs(1)))
            .unwrap();
        assert!(sweep_permission(&path).is_err(), "too old");
        file.set_modified(now + margin).unwrap();
        assert!(sweep_permission(&path).is_err(), "in the future");
    }

    /// The background task itself obeys the file: nothing is deleted while it is
    /// missing, and the same task deletes once it appears.
    #[tokio::test]
    async fn spawned_sweep_waits_for_the_permission_file() {
        use std::time::Duration;
        let temp_dir = tempfile::tempdir().unwrap();
        let ttl = 30 * 86_400;
        let (base, db, delegate, ids) =
            store_with_expired_users(temp_dir.path(), &[0x97], wall_clock_unix_secs(), ttl).await;
        let user_dir = scope_user_dir(&base, &delegate, &ids[0]);
        let file = temp_dir.path().join("may-delete");

        let sweep = spawn_inactive_user_sweep(base, db, ttl, 4, Some(file.clone())).unwrap();
        // Long enough for a pass. A shorter interval would let a busy machine trip
        // the clock-jump detector (8 intervals), which then skips every pass.
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert!(user_dir.exists(), "deleted without permission");

        std::fs::write(&file, "").unwrap();
        tokio::time::timeout(Duration::from_secs(60), async {
            while user_dir.exists() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("deletes once the file is there");
        sweep.abort();
    }

    /// TTL BOUNDARY (pins the strict `>`): three users at age = ttl-1, ttl, and
    /// ttl+1 against the SAME `now`/`ttl`. Only ttl+1 is reclaimed — ttl-1 and
    /// exactly-ttl are spared. If a future edit flipped `>` to `>=`, the
    /// exactly-ttl user would be deleted a tick early and this test fails.
    #[tokio::test]
    async fn ttl_boundary_strict_greater_than() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db.clone())?;

        let delegate = Delegate::from((&vec![60].into(), &vec![].into()));
        let now = 10_000_000u64;
        let ttl = 30 * 86_400u64;

        // age = ttl-1 (spared), ttl (spared, strict >), ttl+1 (reclaimed).
        let (under, dek_u) = fresh_user(&secrets_dir, 0x60);
        let (exact, dek_e) = fresh_user(&secrets_dir, 0x61);
        let (over, dek_o) = fresh_user(&secrets_dir, 0x62);
        store_one_user_secret(
            &mut store,
            delegate.key(),
            &under,
            &dek_u,
            &SecretsId::new(vec![1]),
            b"u",
        );
        store_one_user_secret(
            &mut store,
            delegate.key(),
            &exact,
            &dek_e,
            &SecretsId::new(vec![2]),
            b"e",
        );
        store_one_user_secret(
            &mut store,
            delegate.key(),
            &over,
            &dek_o,
            &SecretsId::new(vec![3]),
            b"o",
        );
        assert!(stamp_user_last_seen(
            &secrets_dir,
            &under,
            now - (ttl - 1),
            0
        ));
        assert!(stamp_user_last_seen(&secrets_dir, &exact, now - ttl, 0));
        assert!(stamp_user_last_seen(
            &secrets_dir,
            &over,
            now - (ttl + 1),
            0
        ));

        let reclaimed = reclaim_all(&secrets_dir, &db, now, ttl);
        assert_eq!(reclaimed, 1, "only age = ttl+1 is reclaimed");
        assert!(
            scope_user_dir(&secrets_dir, delegate.key(), &under).exists(),
            "age = ttl-1 must be spared"
        );
        assert!(
            scope_user_dir(&secrets_dir, delegate.key(), &exact).exists(),
            "age == ttl must be spared (strict `>`)"
        );
        assert!(
            !scope_user_dir(&secrets_dir, delegate.key(), &over).exists(),
            "age = ttl+1 must be reclaimed"
        );
        Ok(())
    }

    /// HOSTED-MODE SPAWN GATE: the spawn decision is the load-bearing safety
    /// gate. It must be true ONLY for hosted_mode && ttl>0 — in particular false
    /// when hosted_mode=false even with a non-zero ttl (a Local node must never
    /// run the sweep). Pins the `hosted_mode &&` conjunction.
    #[test]
    fn spawn_gate_requires_hosted_mode_and_nonzero_ttl() {
        let ttl = DEFAULT_PER_USER_INACTIVE_TTL_SECS;
        assert!(
            should_spawn_inactive_user_sweep(true, ttl),
            "hosted + ttl>0 => spawn"
        );
        assert!(
            !should_spawn_inactive_user_sweep(false, ttl),
            "NOT hosted (Local) must NEVER spawn the sweep, even with ttl>0"
        );
        assert!(
            !should_spawn_inactive_user_sweep(true, 0),
            "ttl==0 (disabled) => no spawn even in hosted mode"
        );
        assert!(
            !should_spawn_inactive_user_sweep(false, 0),
            "neither => no spawn"
        );
    }

    /// PER-PASS CAP: with N+M eligible idle users and a cap of N, exactly N are
    /// reclaimed this pass, M survive, and `capped` is reported (the warn path).
    /// A second pass reclaims the rest (idempotent deferral). This bounds a
    /// clock-fault's blast radius.
    #[tokio::test]
    async fn per_sweep_cap_bounds_reclaims() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db.clone())?;

        let delegate = Delegate::from((&vec![63].into(), &vec![].into()));
        let now = 20_000_000u64;
        let ttl = 30 * 86_400u64;
        let cap = 3usize;
        let total = 5usize; // N=3 cap, M=2 survive first pass

        for i in 0..total as u8 {
            let (id, dek) = fresh_user(&secrets_dir, 0x70 + i);
            store_one_user_secret(
                &mut store,
                delegate.key(),
                &id,
                &dek,
                &SecretsId::new(vec![i]),
                b"x",
            );
            // All ancient (well past TTL).
            assert!(stamp_user_last_seen(
                &secrets_dir,
                &id,
                now - 100 * 86_400,
                0
            ));
        }

        // First pass: cap=3, no gap detector. Exactly 3 reclaimed, capped=true.
        let out = reclaim_inactive_users(&secrets_dir, &db, now, ttl, None, 0, cap, &|| Ok(()));
        assert_eq!(out.reclaimed, cap, "first pass reclaims exactly the cap");
        assert!(out.capped, "cap was hit => capped flag set (warn path)");
        assert!(!out.skipped_gap);
        let remaining = enumerate_marked_users(&secrets_dir).len();
        assert_eq!(remaining, total - cap, "M users survive the first pass");

        // Second pass drains the rest (idempotent deferral); below cap now.
        let out2 = reclaim_inactive_users(&secrets_dir, &db, now, ttl, None, 0, cap, &|| Ok(()));
        assert_eq!(
            out2.reclaimed,
            total - cap,
            "second pass reclaims the remainder"
        );
        assert!(!out2.capped, "remainder is under the cap");
        assert_eq!(
            enumerate_marked_users(&secrets_dir).len(),
            0,
            "all reclaimed after two passes"
        );
        Ok(())
    }

    /// GAP DETECTOR: a forward clock jump BETWEEN sweeps (now far ahead of the
    /// previous pass's now, beyond max_gap) skips the WHOLE pass — NO deletes —
    /// and reports skipped_gap. This is the primary guard against a clock-fault
    /// mass-delete.
    #[tokio::test]
    async fn gap_detector_skips_pass_on_forward_jump() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db.clone())?;

        let delegate = Delegate::from((&vec![64].into(), &vec![].into()));
        let (id, dek) = fresh_user(&secrets_dir, 0x80);
        store_one_user_secret(
            &mut store,
            delegate.key(),
            &id,
            &dek,
            &SecretsId::new(vec![1]),
            b"g",
        );

        let prev = 1_000_000u64;
        // Stamp recent relative to prev (active user): a NORMAL pass would spare
        // them anyway, but the point is the jumped pass must not even run.
        assert!(stamp_user_last_seen(&secrets_dir, &id, prev - 60, 0));

        let ttl = 30 * 86_400u64;
        let max_gap = 8 * 3_600u64; // 8h
        // `now` jumps 60 days ahead of the previous sweep — way beyond max_gap.
        let now = prev + 60 * 86_400;
        let out = reclaim_inactive_users(
            &secrets_dir,
            &db,
            now,
            ttl,
            Some(prev),
            max_gap,
            256,
            &|| Ok(()),
        );
        assert!(
            out.skipped_gap,
            "implausible forward jump must skip the pass"
        );
        assert_eq!(out.reclaimed, 0, "no deletes on a skipped pass");
        assert!(
            scope_user_dir(&secrets_dir, delegate.key(), &id).exists(),
            "data survives a gap-skipped pass"
        );

        // A NORMAL gap (within max_gap) does NOT skip: same user, now only 1h
        // past prev. They were stamped recently so still spared by TTL, but the
        // pass RUNS (skipped_gap=false).
        let normal_now = prev + 3_600;
        let out2 = reclaim_inactive_users(
            &secrets_dir,
            &db,
            normal_now,
            ttl,
            Some(prev),
            max_gap,
            256,
            &|| Ok(()),
        );
        assert!(!out2.skipped_gap, "a normal interval gap does not skip");
        Ok(())
    }

    #[tokio::test]
    async fn unmarked_hosted_user_gets_grace_period_and_legacy_snapshots_cleaned()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db.clone())?;

        let delegate = Delegate::from((&vec![81].into(), &vec![].into()));
        let (unmarked_id, unmarked_dek) = fresh_user(&secrets_dir, 0x81);
        let (corrupt_id, corrupt_dek) = fresh_user(&secrets_dir, 0x82);
        let secret_id = SecretsId::new(vec![83]);

        store_one_user_secret(
            &mut store,
            delegate.key(),
            &unmarked_id,
            &unmarked_dek,
            &secret_id,
            b"legacy-user-val",
        );
        store_one_user_secret(
            &mut store,
            delegate.key(),
            &corrupt_id,
            &corrupt_dek,
            &secret_id,
            b"corrupt-marker-val",
        );

        // Plant a legacy `<delegate>/users/<uid>/.snapshots/` dir under the unmarked user.
        let legacy_snaps = scope_user_dir(&secrets_dir, delegate.key(), &unmarked_id)
            .join(crate::wasm_runtime::secret_snapshots::SNAPSHOTS_DIR)
            .join(secret_id.encode());
        std::fs::create_dir_all(&legacy_snaps)?;
        std::fs::write(legacy_snaps.join("00000000000000001000"), b"old-user-snap")?;

        // Plant a corrupt `.last_seen` for `corrupt_id`.
        let corrupt_marker_dir = user_activity_dir(&secrets_dir, &corrupt_id);
        std::fs::create_dir_all(&corrupt_marker_dir)?;
        std::fs::write(corrupt_marker_dir.join(LAST_SEEN_FILE), b"not-a-timestamp")?;

        let t0 = 7_000_000_000u64;
        let ttl = 30 * 86_400;

        // Pass 1: unmarked user gets `.last_seen = t0` (spared with full TTL grace),
        // legacy user `.snapshots/` is removed while active secret survives, and
        // corrupt marker is NOT overwritten.
        let reclaimed_1 = reclaim_all(&secrets_dir, &db, t0, ttl);
        assert_eq!(reclaimed_1, 0);
        assert_eq!(read_user_last_seen(&secrets_dir, &unmarked_id), Some(t0));
        assert!(
            !legacy_snaps.parent().unwrap().exists(),
            "legacy per-user .snapshots/ must be removed"
        );
        assert!(
            scope_user_dir(&secrets_dir, delegate.key(), &unmarked_id)
                .join(secret_id.encode())
                .exists(),
            "active secret of unmarked user must survive grace period"
        );
        assert_eq!(
            std::fs::read_to_string(corrupt_marker_dir.join(LAST_SEEN_FILE))?,
            "not-a-timestamp",
            "corrupt marker must never be overwritten"
        );

        // Pass 2 after TTL expires: unmarked user (still inactive) is reclaimed,
        // while corrupt-marker user stays conservatively spared.
        let reclaimed_2 = reclaim_all(&secrets_dir, &db, t0 + ttl + 1, ttl);
        assert_eq!(reclaimed_2, 1);
        assert!(!scope_user_dir(&secrets_dir, delegate.key(), &unmarked_id).exists());
        assert!(scope_user_dir(&secrets_dir, delegate.key(), &corrupt_id).exists());
        Ok(())
    }

    #[tokio::test]
    async fn import_secret_by_hash_skips_user_snapshots_and_thins_local_snapshots()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;
        store.retention = RetentionPolicy {
            keep_last: 2,
            buckets: vec![],
            max_age: None,
            max_total_bytes: None,
        };

        let delegate = Delegate::from((&vec![84].into(), &vec![].into()));
        let (cipher, nonce) = fresh_cipher();
        store.register_delegate(delegate.key().clone(), cipher, nonce)?;

        // User scope: overwrite via import_secret_by_hash must NOT create `.snapshots/`.
        let ctx = UserSecretContext::from_token(b"import-user-no-snaps");
        let secret_id = SecretsId::new(vec![85]);
        let secret_hash = *secret_id.hash();
        store.import_secret_by_hash(
            delegate.key(),
            &secret_hash,
            ctx.scope(),
            Zeroizing::new(b"v1".to_vec()),
            true,
        )?;
        store.import_secret_by_hash(
            delegate.key(),
            &secret_hash,
            ctx.scope(),
            Zeroizing::new(b"v2".to_vec()),
            true,
        )?;
        let user_snaps = scope_user_dir(&secrets_dir, delegate.key(), ctx.user_id())
            .join(crate::wasm_runtime::secret_snapshots::SNAPSHOTS_DIR);
        assert!(
            !user_snaps.exists(),
            "import_secret_by_hash must not create snapshots under SecretScope::User"
        );

        // Local scope: repeated overwrites snapshot and thin down to keep_last = 2.
        for v in [b"a", b"b", b"c", b"d", b"e"] {
            store.import_secret_by_hash(
                delegate.key(),
                &secret_hash,
                SecretScope::Local,
                Zeroizing::new(v.to_vec()),
                true,
            )?;
        }
        let local_snap_dir = snapshot_dir_for_encoded(
            &secrets_dir.join(delegate.key().encode()),
            &bs58::encode(secret_hash)
                .with_alphabet(bs58::Alphabet::BITCOIN)
                .into_string(),
        );
        let kept = crate::wasm_runtime::secret_snapshots::list_snapshots(&local_snap_dir)?;
        assert_eq!(
            kept.len(),
            2,
            "Local import_secret_by_hash must thin snapshots according to retention policy"
        );
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn discover_and_clean_legacy_snapshots_skips_symlinks()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::os::unix::fs::symlink;

        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        let outside_dir = temp_dir.path().join("outside");
        std::fs::create_dir_all(&secrets_dir)?;
        std::fs::create_dir_all(&outside_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db.clone())?;

        // 1. Symlink at `<delegate>/users/<uid>/.snapshots`
        let d1 = Delegate::from((&vec![91].into(), &vec![].into()));
        let (u1, u1_dek) = fresh_user(&secrets_dir, 0x91);
        store_one_user_secret(
            &mut store,
            d1.key(),
            &u1,
            &u1_dek,
            &SecretsId::new(vec![1]),
            b"v",
        );
        let outside_leaf = outside_dir.join("leaf-target");
        std::fs::create_dir_all(&outside_leaf)?;
        let leaf_sentinel = outside_leaf.join("keep-leaf");
        std::fs::write(&leaf_sentinel, b"do-not-delete")?;
        let leaf_link = scope_user_dir(&secrets_dir, d1.key(), &u1)
            .join(crate::wasm_runtime::secret_snapshots::SNAPSHOTS_DIR);
        symlink(&outside_leaf, &leaf_link)?;

        // 2. Symlink at `<delegate>/users`
        let d2 = Delegate::from((&vec![92].into(), &vec![].into()));
        let (u2, _) = fresh_user(&secrets_dir, 0x92);
        let outside_users = outside_dir.join("users-target");
        let outside_u2_snaps = outside_users
            .join(u2.encode())
            .join(crate::wasm_runtime::secret_snapshots::SNAPSHOTS_DIR);
        std::fs::create_dir_all(&outside_u2_snaps)?;
        let users_sentinel = outside_u2_snaps.join("keep-users");
        std::fs::write(&users_sentinel, b"do-not-delete")?;
        let d2_dir = secrets_dir.join(d2.key().encode());
        std::fs::create_dir_all(&d2_dir)?;
        symlink(&outside_users, d2_dir.join(USERS_DIR))?;

        // 3. Symlink at `<base>/<delegate>`
        let d3 = Delegate::from((&vec![93].into(), &vec![].into()));
        let (u3, _) = fresh_user(&secrets_dir, 0x93);
        let outside_delegate = outside_dir.join("delegate-target");
        let outside_u3_snaps = outside_delegate
            .join(USERS_DIR)
            .join(u3.encode())
            .join(crate::wasm_runtime::secret_snapshots::SNAPSHOTS_DIR);
        std::fs::create_dir_all(&outside_u3_snaps)?;
        let delegate_sentinel = outside_u3_snaps.join("keep-delegate");
        std::fs::write(&delegate_sentinel, b"do-not-delete")?;
        symlink(&outside_delegate, secrets_dir.join(d3.key().encode()))?;

        let reclaimed = reclaim_all(&secrets_dir, &db, 8_000_000_000, 30 * 86_400);
        assert_eq!(reclaimed, 0);
        assert!(leaf_link.symlink_metadata().is_ok());
        assert!(
            leaf_sentinel.exists(),
            "symlinked .snapshots target must not be deleted"
        );
        assert!(
            users_sentinel.exists(),
            "symlinked <delegate>/users target must not be traversed"
        );
        assert!(
            delegate_sentinel.exists(),
            "symlinked <base>/<delegate> target must not be traversed"
        );
        assert_eq!(
            read_user_last_seen(&secrets_dir, &u2),
            None,
            "users behind symlinked <delegate>/users must not be discovered"
        );
        assert_eq!(
            read_user_last_seen(&secrets_dir, &u3),
            None,
            "users behind symlinked <base>/<delegate> must not be discovered"
        );

        // 4. Expired marked user reclaim must NOT traverse symlinked `<delegate>/users`.
        let (u4, u4_dek) = fresh_user(&secrets_dir, 0x94);
        store_one_user_secret(
            &mut store,
            d1.key(),
            &u4,
            &u4_dek,
            &SecretsId::new(vec![4]),
            b"real-secret",
        );
        // Also plant a target dir matching `u4` inside `outside_users` (pointed to by `d2/users`).
        let outside_u4 = outside_users.join(u4.encode());
        std::fs::create_dir_all(&outside_u4)?;
        let outside_u4_sentinel = outside_u4.join("keep-u4");
        std::fs::write(&outside_u4_sentinel, b"do-not-delete")?;
        let t_old = 1_000_000u64;
        stamp_user_last_seen(&secrets_dir, &u4, t_old, 0);
        let reclaimed_u4 = reclaim_all(&secrets_dir, &db, t_old + 30 * 86_400 + 1, 30 * 86_400);
        assert_eq!(reclaimed_u4, 1);
        assert!(
            !scope_user_dir(&secrets_dir, d1.key(), &u4).exists(),
            "real user dir under d1 must be reclaimed"
        );
        assert!(
            outside_u4_sentinel.exists(),
            "reclaim must never follow symlinked <delegate>/users outside secrets_dir"
        );

        // 5. Symlinked `<base>/users` must not be traversed for enumeration, stamping, or reclaim.
        let secrets_dir_sym = temp_dir.path().join("s_sym_users");
        std::fs::create_dir_all(&secrets_dir_sym)?;
        let outside_markers = outside_dir.join("markers-target");
        let outside_m_user = outside_markers.join(u4.encode());
        std::fs::create_dir_all(&outside_m_user)?;
        let outside_m_file = outside_m_user.join(LAST_SEEN_FILE);
        std::fs::write(&outside_m_file, b"1000")?;
        symlink(&outside_markers, secrets_dir_sym.join(USERS_DIR))?;
        // Plant an unmarked user under a real delegate dir in `secrets_dir_sym` too.
        let real_d_user = secrets_dir_sym
            .join(d1.key().encode())
            .join(USERS_DIR)
            .join(u1.encode());
        std::fs::create_dir_all(&real_d_user)?;
        let reclaimed_sym = reclaim_all(&secrets_dir_sym, &db, 9_000_000_000, 30 * 86_400);
        assert_eq!(reclaimed_sym, 0);
        assert!(
            outside_m_file.exists(),
            "symlinked <base>/users marker target must not be deleted"
        );
        assert!(
            !outside_markers.join(u1.encode()).exists(),
            "discovery must not stamp markers through a symlinked <base>/users"
        );

        // 6. Symlinked `.last_seen` must not be read (no false reclaim), and
        // symlinked `.last_seen.tmp` must not be written through on stamp.
        let (u5, u5_dek) = fresh_user(&secrets_dir, 0x95);
        store_one_user_secret(
            &mut store,
            d1.key(),
            &u5,
            &u5_dek,
            &SecretsId::new(vec![5]),
            b"u5-secret",
        );
        let outside_old_ts = outside_dir.join("old-timestamp");
        std::fs::write(&outside_old_ts, b"1000")?;
        let u5_marker_dir = user_activity_dir(&secrets_dir, &u5);
        std::fs::create_dir_all(&u5_marker_dir)?;
        symlink(&outside_old_ts, u5_marker_dir.join(LAST_SEEN_FILE))?;
        assert_eq!(
            read_user_last_seen(&secrets_dir, &u5),
            None,
            "symlinked .last_seen must be ignored conservatively"
        );
        let reclaimed_u5 = reclaim_all(&secrets_dir, &db, 8_000_000_000, 30 * 86_400);
        assert_eq!(reclaimed_u5, 0);
        assert!(scope_user_dir(&secrets_dir, d1.key(), &u5).exists());

        let (u6, _) = fresh_user(&secrets_dir, 0x96);
        let outside_tmp_target = outside_dir.join("tmp-target");
        std::fs::write(&outside_tmp_target, b"untouched")?;
        let u6_marker_dir = user_activity_dir(&secrets_dir, &u6);
        std::fs::create_dir_all(&u6_marker_dir)?;
        symlink(
            &outside_tmp_target,
            u6_marker_dir.join(format!("{LAST_SEEN_FILE}.tmp")),
        )?;
        assert!(stamp_user_last_seen(&secrets_dir, &u6, 9_000_000_000, 0));
        assert_eq!(
            std::fs::read(&outside_tmp_target)?,
            b"untouched",
            "stamp_user_last_seen must never write through a symlinked .last_seen.tmp"
        );
        assert_eq!(
            read_user_last_seen(&secrets_dir, &u6),
            Some(9_000_000_000),
            "stamped .last_seen must be a real file holding the new timestamp"
        );
        Ok(())
    }

    #[tokio::test]
    async fn ttl_zero_and_gap_skip_do_not_clean_legacy_snapshots_or_seed_markers()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db.clone())?;

        let delegate = Delegate::from((&vec![94].into(), &vec![].into()));
        let (uid, dek) = fresh_user(&secrets_dir, 0x94);
        let secret_id = SecretsId::new(vec![95]);
        store_one_user_secret(&mut store, delegate.key(), &uid, &dek, &secret_id, b"val");
        let legacy_snaps = scope_user_dir(&secrets_dir, delegate.key(), &uid)
            .join(crate::wasm_runtime::secret_snapshots::SNAPSHOTS_DIR)
            .join(secret_id.encode());
        std::fs::create_dir_all(&legacy_snaps)?;
        std::fs::write(legacy_snaps.join("00000000000000001000"), b"legacy")?;

        let now = 8_500_000_000u64;
        // 1. ttl == 0 must be a complete no-op: no marker seeded, no legacy snaps removed.
        let out_zero =
            reclaim_inactive_users(&secrets_dir, &db, now, 0, None, 0, usize::MAX, &|| Ok(()));
        assert_eq!(out_zero.reclaimed, 0);
        assert_eq!(read_user_last_seen(&secrets_dir, &uid), None);
        assert!(legacy_snaps.exists());

        // 2. Forward clock jump (skipped_gap == true) must also skip discovery/cleanup.
        let out_gap = reclaim_inactive_users(
            &secrets_dir,
            &db,
            now + 10_000,
            30 * 86_400,
            Some(now),
            100,
            usize::MAX,
            &|| Ok(()),
        );
        assert!(out_gap.skipped_gap);
        assert_eq!(out_gap.reclaimed, 0);
        assert_eq!(read_user_last_seen(&secrets_dir, &uid), None);
        assert!(legacy_snaps.exists());
        Ok(())
    }

    /// GROUPING CORRECTNESS through the ReDb path (high-value for a destructive
    /// op): two users A and B with secrets under the SAME delegate. A is idle
    /// past TTL, B is freshly stamped. After a sweep, A's ReDb index row must be
    /// GONE and B's must SURVIVE — proving the per-sweep index grouping
    /// (`group_index_rows_by_user`) routes each `DelegateKey` to the right user's
    /// bucket and reclaim removes EXACTLY the target user's rows, never the
    /// survivor's. The existing on-disk assertions don't catch a mis-grouped row
    /// because the on-disk delete keys on `user_id.encode()`, not the grouped
    /// ReDb rows; this test exercises the grouped ReDb path specifically.
    #[tokio::test]
    async fn reclaim_removes_only_target_user_redb_rows() -> Result<(), Box<dyn std::error::Error>>
    {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db.clone())?;

        // BOTH users write under the SAME delegate, so the user-index table holds
        // a row for (delegate, A) and a row for (delegate, B) — the exact shape
        // that a mis-grouping bug would cross-contaminate.
        let delegate = Delegate::from((&vec![90].into(), &vec![].into()));
        let (a, dek_a) = fresh_user(&secrets_dir, 0x90);
        let (b, dek_b) = fresh_user(&secrets_dir, 0x91);
        store_one_user_secret(
            &mut store,
            delegate.key(),
            &a,
            &dek_a,
            &SecretsId::new(vec![1]),
            b"a-secret",
        );
        store_one_user_secret(
            &mut store,
            delegate.key(),
            &b,
            &dek_b,
            &SecretsId::new(vec![2]),
            b"b-secret",
        );

        // Pre-conditions: BOTH users have a ReDb index row under this delegate.
        assert!(
            db.get_user_secrets_index(delegate.key(), a.as_bytes())?
                .is_some(),
            "A must have a ReDb row before reclaim"
        );
        assert!(
            db.get_user_secrets_index(delegate.key(), b.as_bytes())?
                .is_some(),
            "B must have a ReDb row before reclaim"
        );

        let now = 30_000_000u64;
        let ttl = 30 * 86_400u64;
        // A idle 40 days (past TTL → reclaimed); B stamped 1h ago (spared).
        assert!(stamp_user_last_seen(&secrets_dir, &a, now - 40 * 86_400, 0));
        assert!(stamp_user_last_seen(&secrets_dir, &b, now - 3_600, 0));

        let reclaimed = reclaim_all(&secrets_dir, &db, now, ttl);
        assert_eq!(reclaimed, 1, "exactly the idle user A is reclaimed");

        // THE ASSERTION THAT MATTERS: A's ReDb row is gone, B's SURVIVES — the
        // grouped reclaim touched only A's rows.
        assert!(
            db.get_user_secrets_index(delegate.key(), a.as_bytes())?
                .is_none(),
            "A's ReDb index row must be removed"
        );
        assert!(
            db.get_user_secrets_index(delegate.key(), b.as_bytes())?
                .is_some(),
            "B's ReDb index row must SURVIVE — reclaim must not touch the non-target user"
        );
        // And B's secret is still readable end-to-end (on-disk blob intact too).
        assert!(
            store
                .get_secret(
                    delegate.key(),
                    &SecretsId::new(vec![2]),
                    SecretScope::User {
                        id: &b,
                        dek_secret: &dek_b
                    },
                )
                .is_ok(),
            "B's secret must remain readable after A's reclaim"
        );
        Ok(())
    }

    // ============ #4117: delegate secret copy-forward (migrate_secrets) ============

    /// Happy path: a Local secret written under a predecessor delegate's DERIVED
    /// DEK (the true at-rest path, no client `register_delegate`) is copied
    /// forward and is readable under the SUCCESSOR's distinct derived DEK — which
    /// a raw byte copy could not achieve — while the predecessor's copy is left
    /// intact (no-delete invariant).
    #[tokio::test]
    async fn migrate_copies_local_secret_forward_readable_under_successor()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir, Default::default(), db)?;

        // Same params, different code == an ABI bump that mints a new key.
        let pred = Delegate::from((&vec![0].into(), &vec![1].into()));
        let succ = Delegate::from((&vec![0].into(), &vec![2].into()));
        assert_ne!(
            pred.key().encode(),
            succ.key().encode(),
            "predecessor and successor must be distinct on-disk namespaces"
        );

        let secret_id = SecretsId::new(b"room:alice".to_vec());
        let plaintext = b"user-profile-blob".to_vec();
        store.store_secret(
            pred.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(plaintext.clone()),
        )?;

        store
            .record_delegate_registration_origin(pred.key(), Some(TEST_ORIGIN))
            .unwrap();
        let report = store.migrate_secrets(
            std::slice::from_ref(pred.key()),
            succ.key(),
            Some(TEST_ORIGIN),
        );
        assert_eq!(report.total_copied(), 1);
        assert_eq!(report.total_skipped_existing(), 0);
        assert_eq!(
            report.total_errors(),
            0,
            "unexpected errors: {:?}",
            report.per_predecessor
        );
        assert!(!report.per_predecessor[0].already_migrated);

        // Readable under the successor DEK (re-encrypted, not byte-copied).
        let got = store.get_secret(succ.key(), &secret_id, SecretScope::Local)?;
        assert_eq!(got.to_vec(), plaintext);

        // Predecessor untouched, still readable.
        let pred_still = store.get_secret(pred.key(), &secret_id, SecretScope::Local)?;
        assert_eq!(pred_still.to_vec(), plaintext);
        Ok(())
    }

    /// #5857: a crate-format marker that cannot be READ says nothing about
    /// whether the pair migrated, so copy-forward must fail closed (skip, report
    /// the error) rather than treat it as "not migrated" and copy again, which
    /// reopens the resurrection window. The failure is injected with a directory
    /// at the marker's path (EISDIR). Fails if the `Err(e)` arm is removed.
    #[tokio::test]
    async fn migrate_fails_closed_when_the_crate_marker_is_unreadable()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir, Default::default(), db)?;

        let pred = Delegate::from((&vec![0].into(), &vec![1].into()));
        let succ = Delegate::from((&vec![0].into(), &vec![2].into()));
        let secret_id = SecretsId::new(b"room:bob".to_vec());
        store.store_secret(
            pred.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"v1".to_vec()),
        )?;
        store
            .record_delegate_registration_origin(pred.key(), Some(TEST_ORIGIN))
            .unwrap();

        // Make the successor's marker unreadable (present, but a directory).
        let marker_path = store
            .scope_dir(succ.key(), &SecretScope::Local)
            .join(pred_done_marker_secret_id(pred.key()).encode());
        std::fs::create_dir_all(&marker_path)?;

        let report = store.migrate_secrets(
            std::slice::from_ref(pred.key()),
            succ.key(),
            Some(TEST_ORIGIN),
        );
        let pm = &report.per_predecessor[0];
        assert!(pm.already_migrated, "an unreadable marker must fail closed");
        assert!(
            pm.errors.iter().any(|e| e.contains("marker read failed")),
            "the read failure must be reported, got {:?}",
            pm.errors
        );
        assert_eq!(report.total_copied(), 0, "nothing may be copied");
        assert!(
            store
                .get_secret(succ.key(), &secret_id, SecretScope::Local)
                .is_err(),
            "the secret must not have been copied forward"
        );
        Ok(())
    }

    /// The one-shot marker makes re-migration a no-op AND prevents resurrection:
    /// a secret the user deletes from the successor after migration is NOT
    /// re-created when the delegate re-registers (which apps do on every start).
    #[tokio::test]
    async fn migrate_is_one_shot_and_prevents_resurrection()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir, Default::default(), db)?;

        let pred = Delegate::from((&vec![0].into(), &vec![1].into()));
        let succ = Delegate::from((&vec![0].into(), &vec![2].into()));
        let secret_id = SecretsId::new(b"room:bob".to_vec());
        store.store_secret(
            pred.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"v1".to_vec()),
        )?;

        store
            .record_delegate_registration_origin(pred.key(), Some(TEST_ORIGIN))
            .unwrap();
        let report1 = store.migrate_secrets(
            std::slice::from_ref(pred.key()),
            succ.key(),
            Some(TEST_ORIGIN),
        );
        assert_eq!(report1.total_copied(), 1);
        assert!(!report1.per_predecessor[0].already_migrated);

        // The user deletes the migrated secret from the successor.
        store.remove_secret(succ.key(), &secret_id, SecretScope::Local)?;
        assert!(
            store
                .get_secret(succ.key(), &secret_id, SecretScope::Local)
                .is_err()
        );

        // Re-registration re-runs the copy — the marker must short-circuit it, so
        // the deleted secret stays deleted.
        let report2 = store.migrate_secrets(
            std::slice::from_ref(pred.key()),
            succ.key(),
            Some(TEST_ORIGIN),
        );
        assert!(
            report2.per_predecessor[0].already_migrated,
            "second migration must be gated by the marker"
        );
        assert_eq!(report2.total_copied(), 0);
        assert!(
            store
                .get_secret(succ.key(), &secret_id, SecretScope::Local)
                .is_err(),
            "a user-deleted secret must NOT be resurrected by re-registration"
        );
        Ok(())
    }

    /// `overwrite = false`: a value the successor already holds for the same
    /// secret id is preserved (first writer wins); the predecessor's differing
    /// value does not clobber it, and the copy is reported as skipped.
    #[tokio::test]
    async fn migrate_overwrite_false_preserves_successor_existing_value()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir, Default::default(), db)?;

        let pred = Delegate::from((&vec![0].into(), &vec![1].into()));
        let succ = Delegate::from((&vec![0].into(), &vec![2].into()));
        let secret_id = SecretsId::new(b"room:carol".to_vec());

        store.store_secret(
            pred.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"predecessor-value".to_vec()),
        )?;
        store.store_secret(
            succ.key(),
            &secret_id,
            SecretScope::Local,
            Zeroizing::new(b"successor-own-value".to_vec()),
        )?;

        store
            .record_delegate_registration_origin(pred.key(), Some(TEST_ORIGIN))
            .unwrap();
        let report = store.migrate_secrets(
            std::slice::from_ref(pred.key()),
            succ.key(),
            Some(TEST_ORIGIN),
        );
        assert_eq!(report.total_copied(), 0);
        assert_eq!(report.total_skipped_existing(), 1);

        // The successor's own value survives — the predecessor did not overwrite.
        let got = store.get_secret(succ.key(), &secret_id, SecretScope::Local)?;
        assert_eq!(got.to_vec(), b"successor-own-value".to_vec());
        Ok(())
    }

    /// User/hosted-scope secrets are never migrated (the per-user DEK is not
    /// derivable at rest): only the Local secret is copied, the User secret is
    /// counted as skipped, no User secret is created under the successor, and the
    /// predecessor's User secret is left intact.
    #[tokio::test]
    async fn migrate_skips_and_counts_user_scope_secrets() -> Result<(), Box<dyn std::error::Error>>
    {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir, Default::default(), db)?;

        let pred = Delegate::from((&vec![0].into(), &vec![1].into()));
        let succ = Delegate::from((&vec![0].into(), &vec![2].into()));

        let local_id = SecretsId::new(b"local".to_vec());
        let user_secret_id = SecretsId::new(b"per-user".to_vec());
        let alice = UserId::new([0xAA; 32]);
        let alice_dek = user_dek(0xA1);

        store.store_secret(
            pred.key(),
            &local_id,
            SecretScope::Local,
            Zeroizing::new(b"local-value".to_vec()),
        )?;
        store.store_secret(
            pred.key(),
            &user_secret_id,
            SecretScope::User {
                id: &alice,
                dek_secret: &alice_dek,
            },
            Zeroizing::new(b"alice-value".to_vec()),
        )?;

        store
            .record_delegate_registration_origin(pred.key(), Some(TEST_ORIGIN))
            .unwrap();
        let report = store.migrate_secrets(
            std::slice::from_ref(pred.key()),
            succ.key(),
            Some(TEST_ORIGIN),
        );
        assert_eq!(report.total_copied(), 1, "only the Local secret is copied");
        assert_eq!(report.total_user_scope_skipped(), 1);
        assert_eq!(report.total_errors(), 0);

        // Local secret arrived under the successor.
        assert!(
            store
                .get_secret(succ.key(), &local_id, SecretScope::Local)
                .is_ok()
        );
        // No User-scope secret was created under the successor.
        assert!(
            store
                .get_secret(
                    succ.key(),
                    &user_secret_id,
                    SecretScope::User {
                        id: &alice,
                        dek_secret: &alice_dek,
                    },
                )
                .is_err(),
            "user-scope secret must NOT be migrated to the successor"
        );
        // Predecessor's User secret is untouched.
        assert!(
            store
                .get_secret(
                    pred.key(),
                    &user_secret_id,
                    SecretScope::User {
                        id: &alice,
                        dek_secret: &alice_dek,
                    },
                )
                .is_ok(),
            "predecessor's user-scope secret must remain intact"
        );
        Ok(())
    }

    /// An unknown / ABSENT predecessor (never held on this node) is a clean
    /// no-op that writes NO marker (M1): nothing to migrate → nothing to seal, so
    /// a later re-registration re-checks cheaply (and would pick it up if its
    /// secrets arrived). This also denies a client the ability to drive marker
    /// writes with bogus keys.
    #[tokio::test]
    async fn migrate_absent_predecessor_is_noop_and_not_sealed()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir, Default::default(), db)?;

        // Never had any secrets on this node (no on-disk directory).
        let unknown = Delegate::from((&vec![9].into(), &vec![9].into()));
        let succ = Delegate::from((&vec![0].into(), &vec![2].into()));

        let report = store.migrate_secrets(std::slice::from_ref(unknown.key()), succ.key(), None);
        assert_eq!(report.total_copied(), 0);
        assert_eq!(report.total_errors(), 0);
        assert!(!report.per_predecessor[0].already_migrated);

        // NOT sealed: no crate-format marker under the successor for the absent
        // predecessor, and a second call is still NOT gated (retryable).
        let marker_id = pred_done_marker_secret_id(unknown.key());
        assert!(
            store
                .get_secret(succ.key(), &marker_id, SecretScope::Local)
                .is_err(),
            "an absent predecessor must not be sealed"
        );
        let report2 = store.migrate_secrets(std::slice::from_ref(unknown.key()), succ.key(), None);
        assert!(
            !report2.per_predecessor[0].already_migrated,
            "an absent predecessor stays retryable (no marker written)"
        );
        Ok(())
    }

    /// Multiple predecessors all feed the same successor, in order; each yields
    /// its own report row.
    #[tokio::test]
    async fn migrate_multiple_predecessors() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir, Default::default(), db)?;

        let pred1 = Delegate::from((&vec![0].into(), &vec![1].into()));
        let pred2 = Delegate::from((&vec![0].into(), &vec![2].into()));
        let succ = Delegate::from((&vec![0].into(), &vec![3].into()));

        let id_a = SecretsId::new(b"a".to_vec());
        let id_b = SecretsId::new(b"b".to_vec());
        store.store_secret(
            pred1.key(),
            &id_a,
            SecretScope::Local,
            Zeroizing::new(b"va".to_vec()),
        )?;
        store.store_secret(
            pred2.key(),
            &id_b,
            SecretScope::Local,
            Zeroizing::new(b"vb".to_vec()),
        )?;

        store
            .record_delegate_registration_origin(pred1.key(), Some(TEST_ORIGIN))
            .unwrap();
        store
            .record_delegate_registration_origin(pred2.key(), Some(TEST_ORIGIN))
            .unwrap();
        let report = store.migrate_secrets(
            &[pred1.key().clone(), pred2.key().clone()],
            succ.key(),
            Some(TEST_ORIGIN),
        );
        assert_eq!(report.per_predecessor.len(), 2);
        assert_eq!(report.total_copied(), 2);
        assert!(
            store
                .get_secret(succ.key(), &id_a, SecretScope::Local)
                .is_ok()
        );
        assert!(
            store
                .get_secret(succ.key(), &id_b, SecretScope::Local)
                .is_ok()
        );
        Ok(())
    }

    /// A delegate listed as its own predecessor is a no-op and writes no marker
    /// (there is nothing to gate), so it never reports `already_migrated`.
    #[tokio::test]
    async fn migrate_self_predecessor_is_noop() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir, Default::default(), db)?;

        let d = Delegate::from((&vec![0].into(), &vec![1].into()));
        store.store_secret(
            d.key(),
            &SecretsId::new(b"x".to_vec()),
            SecretScope::Local,
            Zeroizing::new(b"v".to_vec()),
        )?;

        let report = store.migrate_secrets(std::slice::from_ref(d.key()), d.key(), None);
        assert_eq!(report.total_copied(), 0);
        assert_eq!(report.total_errors(), 0);
        assert!(!report.per_predecessor[0].already_migrated);

        // No marker was written for the self case, so a repeat is still not gated.
        let report2 = store.migrate_secrets(std::slice::from_ref(d.key()), d.key(), None);
        assert!(!report2.per_predecessor[0].already_migrated);
        Ok(())
    }

    /// The redb marker round-trips through the store/get API and decodes back to
    /// the audit fields, and a different `(predecessor, successor)` pair is
    /// independent.
    #[tokio::test]
    async fn migration_marker_redb_round_trip() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let db = create_test_db(temp_dir.path()).await;

        let pred = DelegateKey::new([1u8; 32], CodeHash::from(&[2u8; 32]));
        let succ = DelegateKey::new([3u8; 32], CodeHash::from(&[4u8; 32]));

        assert!(db.get_migration_marker(&pred, &succ)?.is_none());

        let value = encode_migration_marker(Some([9u8; 32]), 5, 2, 1, 0);
        db.store_migration_marker(&pred, &succ, &value)?;

        let got = db
            .get_migration_marker(&pred, &succ)?
            .expect("marker present");
        let marker = MigrationMarker::decode(&got).expect("decodes");
        assert_eq!(marker.version, MIGRATION_MARKER_VERSION);
        assert_eq!(marker.origin_contract, Some([9u8; 32]));
        assert_eq!(marker.copied, 5);
        assert_eq!(marker.skipped_existing, 2);
        assert_eq!(marker.user_scope_skipped, 1);
        assert_eq!(marker.error_count, 0);

        // The reversed pair is a distinct key with no marker.
        assert!(db.get_migration_marker(&succ, &pred)?.is_none());
        Ok(())
    }

    /// Marker codec: `None` origin round-trips, a too-short blob decodes to
    /// `None`, and trailing bytes are tolerated (forward compatibility).
    #[test]
    fn migration_marker_codec_edge_cases() {
        let v = encode_migration_marker(None, 0, 0, 0, 3);
        let m = MigrationMarker::decode(&v).expect("decodes");
        assert_eq!(m.origin_contract, None);
        assert_eq!(m.error_count, 3);

        assert!(
            MigrationMarker::decode(&v[..10]).is_none(),
            "a truncated blob must not decode"
        );

        let mut extended = v.clone();
        extended.extend_from_slice(&[0xFFu8; 8]);
        assert_eq!(
            MigrationMarker::decode(&extended).expect("decodes with trailing bytes"),
            m,
            "trailing bytes beyond the known layout must be ignored"
        );
    }

    /// Enumeration carries forward: after migration, `list_secret_keys` on the
    /// successor returns the predecessor's raw keys (River's `room:<vk>`
    /// discovery must keep working across a delegate rebuild).
    #[tokio::test]
    async fn migrate_carries_enumeration_registry_forward() -> Result<(), Box<dyn std::error::Error>>
    {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir, Default::default(), db)?;

        let pred = Delegate::from((&vec![0].into(), &vec![1].into()));
        let succ = Delegate::from((&vec![0].into(), &vec![2].into()));
        for k in [b"room:alice".to_vec(), b"room:bob".to_vec()] {
            store.store_secret(
                pred.key(),
                &SecretsId::new(k),
                SecretScope::Local,
                Zeroizing::new(b"v".to_vec()),
            )?;
        }

        // Successor enumerates nothing yet.
        assert!(
            store
                .list_secret_keys(succ.key(), SecretScope::Local, b"room:")
                .expect("enumerate keys")
                .is_empty()
        );

        store
            .record_delegate_registration_origin(pred.key(), Some(TEST_ORIGIN))
            .unwrap();
        let report = store.migrate_secrets(
            std::slice::from_ref(pred.key()),
            succ.key(),
            Some(TEST_ORIGIN),
        );
        assert_eq!(report.total_copied(), 2);

        let mut keys = store
            .list_secret_keys(succ.key(), SecretScope::Local, b"room:")
            .expect("enumerate keys");
        keys.sort();
        assert_eq!(
            keys,
            vec![b"room:alice".to_vec(), b"room:bob".to_vec()],
            "migrated room keys must be enumerable under the successor"
        );
        Ok(())
    }

    /// First-writer-wins in the SUPPLIED (newest-first) order: when two
    /// predecessors hold the same secret id with different values, the FIRST
    /// listed (newest) supplies the value; the later (older) is skipped.
    #[tokio::test]
    async fn migrate_first_writer_wins_under_supplied_order()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir, Default::default(), db)?;

        let newer = Delegate::from((&vec![0].into(), &vec![1].into()));
        let older = Delegate::from((&vec![0].into(), &vec![2].into()));
        let succ = Delegate::from((&vec![0].into(), &vec![3].into()));
        let sid = SecretsId::new(b"room:shared".to_vec());
        store.store_secret(
            newer.key(),
            &sid,
            SecretScope::Local,
            Zeroizing::new(b"NEW".to_vec()),
        )?;
        store.store_secret(
            older.key(),
            &sid,
            SecretScope::Local,
            Zeroizing::new(b"OLD".to_vec()),
        )?;

        store
            .record_delegate_registration_origin(newer.key(), Some(TEST_ORIGIN))
            .unwrap();
        store
            .record_delegate_registration_origin(older.key(), Some(TEST_ORIGIN))
            .unwrap();

        // Supplied newest-first: newer wins, older collides (skipped).
        let report = store.migrate_secrets(
            &[newer.key().clone(), older.key().clone()],
            succ.key(),
            Some(TEST_ORIGIN),
        );
        assert_eq!(
            report.per_predecessor[0].copied, 1,
            "newer supplies the value"
        );
        assert_eq!(
            report.per_predecessor[1].skipped_existing, 1,
            "older collides and is skipped"
        );
        let got = store.get_secret(succ.key(), &sid, SecretScope::Local)?;
        assert_eq!(
            got.to_vec(),
            b"NEW".to_vec(),
            "the newest (first-supplied) predecessor's value wins"
        );
        Ok(())
    }

    /// The crate-format marker secret is written under the successor with the
    /// data-bearing flag, and a FRESH store (no redb marker, e.g. the app-side
    /// path or another process) sees ONLY that on-disk marker and still
    /// short-circuits — proving the shared cross-path gate.
    #[tokio::test]
    async fn migrate_writes_crate_format_marker_and_gates_cross_path()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;

        let pred = Delegate::from((&vec![0].into(), &vec![1].into()));
        let succ = Delegate::from((&vec![0].into(), &vec![2].into()));
        let sid = SecretsId::new(b"room:x".to_vec());
        store.store_secret(
            pred.key(),
            &sid,
            SecretScope::Local,
            Zeroizing::new(b"v".to_vec()),
        )?;

        store
            .record_delegate_registration_origin(pred.key(), Some(TEST_ORIGIN))
            .unwrap();
        store.migrate_secrets(
            std::slice::from_ref(pred.key()),
            succ.key(),
            Some(TEST_ORIGIN),
        );

        // Marker secret exists under the successor with value b"1" (data-bearing).
        let marker_id = pred_done_marker_secret_id(pred.key());
        let marker = store.get_secret(succ.key(), &marker_id, SecretScope::Local)?;
        assert_eq!(marker.to_vec(), b"1".to_vec());

        // A SECOND store with a FRESH redb db but the SAME secrets_dir (so it
        // sees the on-disk marker + the same KEK) must short-circuit purely on
        // the crate-format marker.
        let db2_dir = temp_dir.path().join("db2");
        std::fs::create_dir_all(&db2_dir)?;
        let db2 = create_test_db(&db2_dir).await;
        let mut store2 = SecretsStore::new(secrets_dir, Default::default(), db2)?;
        let report2 = store2.migrate_secrets(std::slice::from_ref(pred.key()), succ.key(), None);
        assert!(
            report2.per_predecessor[0].already_migrated,
            "the crate-format marker alone must gate a fresh store (cross-path idempotence)"
        );
        assert_eq!(report2.total_copied(), 0);
        Ok(())
    }

    /// A clean but EMPTY predecessor that this node DID hold (its on-disk
    /// directory exists, but it has no real secrets) seals with the NoData flag
    /// b"0", so the app's stop-at-first-data-bearing walk skips past it. (An
    /// ABSENT predecessor — no directory — is not sealed at all; see
    /// `migrate_absent_predecessor_is_noop_and_not_sealed`.)
    #[tokio::test]
    async fn migrate_empty_predecessor_marker_is_nodata() -> Result<(), Box<dyn std::error::Error>>
    {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;

        let pred = Delegate::from((&vec![9].into(), &vec![9].into()));
        let succ = Delegate::from((&vec![0].into(), &vec![2].into()));

        // The predecessor directory EXISTS (this node held it) but has no real
        // secrets — e.g. every secret was removed. Create the empty dir directly.
        std::fs::create_dir_all(secrets_dir.join(pred.key().encode()))?;

        store
            .record_delegate_registration_origin(pred.key(), Some(TEST_ORIGIN))
            .unwrap();
        store.migrate_secrets(
            std::slice::from_ref(pred.key()),
            succ.key(),
            Some(TEST_ORIGIN),
        );
        let marker_id = pred_done_marker_secret_id(pred.key());
        let marker = store.get_secret(succ.key(), &marker_id, SecretScope::Local)?;
        assert_eq!(
            marker.to_vec(),
            b"0".to_vec(),
            "empty (but held) predecessor => NoData"
        );
        Ok(())
    }

    /// SEAL ONLY ON CLEAN: a per-secret read failure (a corrupted predecessor
    /// blob) un-seals the copy — NO marker is written, and a later registration
    /// is NOT gated (retryable), so the app-side fallback can still complete it.
    #[tokio::test]
    async fn migrate_partial_error_does_not_seal() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;

        let pred = Delegate::from((&vec![0].into(), &vec![1].into()));
        let succ = Delegate::from((&vec![0].into(), &vec![2].into()));
        let sid = SecretsId::new(b"room:corrupt".to_vec());
        store.store_secret(
            pred.key(),
            &sid,
            SecretScope::Local,
            Zeroizing::new(b"v".to_vec()),
        )?;

        // Corrupt the on-disk blob so read_secret_by_hash fails to decrypt.
        let blob_path = secrets_dir.join(pred.key().encode()).join(sid.encode());
        std::fs::write(&blob_path, b"not-a-valid-ciphertext-blob")?;

        store
            .record_delegate_registration_origin(pred.key(), Some(TEST_ORIGIN))
            .unwrap();
        let report = store.migrate_secrets(
            std::slice::from_ref(pred.key()),
            succ.key(),
            Some(TEST_ORIGIN),
        );
        assert!(
            report.total_errors() >= 1,
            "the corrupted blob must be recorded as an error"
        );

        // NOT sealed: no crate-format marker under the successor.
        let marker_id = pred_done_marker_secret_id(pred.key());
        assert!(
            store
                .get_secret(succ.key(), &marker_id, SecretScope::Local)
                .is_err(),
            "a partial copy must not write a marker"
        );

        // Re-registration is NOT gated — the pair stays retryable.
        let report2 = store.migrate_secrets(
            std::slice::from_ref(pred.key()),
            succ.key(),
            Some(TEST_ORIGIN),
        );
        assert!(
            !report2.per_predecessor[0].already_migrated,
            "an unsealed partial copy must remain retryable"
        );
        Ok(())
    }

    /// Coordination markers are NOT chain-copied: after P1 -> S1 (which writes a
    /// marker under S1), migrating S1 -> S2 copies S1's real secret but NOT the
    /// P1 marker, so the reserved namespace does not accrete down the chain.
    #[tokio::test]
    async fn migrate_does_not_chain_copy_markers() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir, Default::default(), db)?;

        let p1 = Delegate::from((&vec![0].into(), &vec![1].into()));
        let s1 = Delegate::from((&vec![0].into(), &vec![2].into()));
        let s2 = Delegate::from((&vec![0].into(), &vec![3].into()));
        let sid = SecretsId::new(b"room:z".to_vec());
        store.store_secret(
            p1.key(),
            &sid,
            SecretScope::Local,
            Zeroizing::new(b"v".to_vec()),
        )?;

        // P1 -> S1: writes a marker for P1 under S1.
        store
            .record_delegate_registration_origin(p1.key(), Some(TEST_ORIGIN))
            .unwrap();
        store.migrate_secrets(std::slice::from_ref(p1.key()), s1.key(), Some(TEST_ORIGIN));
        assert!(
            store
                .get_secret(
                    s1.key(),
                    &pred_done_marker_secret_id(p1.key()),
                    SecretScope::Local
                )
                .is_ok(),
            "P1 marker present under S1"
        );

        // S1 -> S2: copies S1's real secret but NOT the P1 marker.
        store
            .record_delegate_registration_origin(s1.key(), Some(TEST_ORIGIN))
            .unwrap();
        store.migrate_secrets(std::slice::from_ref(s1.key()), s2.key(), Some(TEST_ORIGIN));
        assert!(
            store.get_secret(s2.key(), &sid, SecretScope::Local).is_ok(),
            "the real secret chain-copies to S2"
        );
        assert!(
            store
                .get_secret(
                    s2.key(),
                    &pred_done_marker_secret_id(p1.key()),
                    SecretScope::Local
                )
                .is_err(),
            "the P1 coordination marker must NOT chain-copy into S2"
        );
        // S2 does carry its own S1 marker (the S1 -> S2 migration).
        assert!(
            store
                .get_secret(
                    s2.key(),
                    &pred_done_marker_secret_id(s1.key()),
                    SecretScope::Local
                )
                .is_ok(),
            "S2 carries the S1 marker for the S1 -> S2 migration"
        );
        Ok(())
    }

    /// The WHOLE reserved `\0freenet-migrate/` namespace is excluded from
    /// copy-forward, not just `pred-done:` — including the app-side `pred-wip:`
    /// intent markers the node never writes but may find on a predecessor an
    /// app-side migration touched. Excluding the whole namespace keeps the node
    /// and app transports' marker sets byte-identical.
    #[tokio::test]
    async fn migrate_excludes_whole_reserved_namespace() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir, Default::default(), db)?;

        let pred = Delegate::from((&vec![0].into(), &vec![1].into()));
        let succ = Delegate::from((&vec![0].into(), &vec![2].into()));

        // A real user secret plus an app-written WIP intent marker under the
        // predecessor (the node never writes WIP, but an app-side migration may).
        let real = SecretsId::new(b"room:real".to_vec());
        let wip_raw = {
            let mut k = b"\0freenet-migrate/v1/pred-wip:".to_vec();
            k.extend_from_slice(&[0xAB; 32]);
            k
        };
        let wip = SecretsId::new(wip_raw.clone());
        store.store_secret(
            pred.key(),
            &real,
            SecretScope::Local,
            Zeroizing::new(b"v".to_vec()),
        )?;
        store.store_secret(
            pred.key(),
            &wip,
            SecretScope::Local,
            Zeroizing::new(b"1".to_vec()),
        )?;

        store
            .record_delegate_registration_origin(pred.key(), Some(TEST_ORIGIN))
            .unwrap();
        let report = store.migrate_secrets(
            std::slice::from_ref(pred.key()),
            succ.key(),
            Some(TEST_ORIGIN),
        );
        // Only the real secret copies; the reserved-namespace key does not.
        assert_eq!(report.total_copied(), 1, "only the real secret copies");
        assert!(
            store
                .get_secret(succ.key(), &real, SecretScope::Local)
                .is_ok(),
            "the real secret migrates"
        );
        assert!(
            store
                .get_secret(succ.key(), &wip, SecretScope::Local)
                .is_err(),
            "the reserved-namespace WIP key must NOT copy forward"
        );
        // The WIP key is not enumerable under the successor. (The successor DOES
        // carry its own `pred-done:` marker for `pred` — expected bookkeeping —
        // so we assert the WIP key specifically is absent, not that the namespace
        // is empty.)
        let reserved = store
            .list_secret_keys(
                succ.key(),
                SecretScope::Local,
                MIGRATE_RESERVED_NAMESPACE_PREFIX,
            )
            .expect("enumerate keys");
        assert!(
            !reserved.contains(&wip_raw),
            "the WIP key must not be enumerable under the successor"
        );
        Ok(())
    }

    /// KNOWN LIMITATION (#4117 M2, pinned): seal-only-on-fully-clean has a
    /// side effect — a PERMANENTLY corrupt/unreadable predecessor blob keeps the
    /// pair unsealed forever, so its healthy co-resident secrets are re-copied on
    /// every registration, and a healthy secret the user DELETED from the
    /// successor is RESURRECTED each time. This is a deliberate v1 tradeoff
    /// (pair-level sealing; per-secret sealing needs a crate-contract evolution —
    /// tracked as freenet-core#4909) and is SYMMETRIC with the app-side
    /// path, which has the same pair-level semantics. This test documents the
    /// behavior so a future change to it is a conscious decision.
    #[tokio::test]
    async fn migrate_unsealed_pair_resurrects_deleted_healthy_secret_known_limitation()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;

        let pred = Delegate::from((&vec![0].into(), &vec![1].into()));
        let succ = Delegate::from((&vec![0].into(), &vec![2].into()));
        let healthy = SecretsId::new(b"room:healthy".to_vec());
        let broken = SecretsId::new(b"room:broken".to_vec());
        store.store_secret(
            pred.key(),
            &healthy,
            SecretScope::Local,
            Zeroizing::new(b"keep".to_vec()),
        )?;
        store.store_secret(
            pred.key(),
            &broken,
            SecretScope::Local,
            Zeroizing::new(b"x".to_vec()),
        )?;
        // Corrupt the predecessor's `broken` blob so its READ fails → the pair
        // can never be fully clean → never seals.
        let broken_blob = secrets_dir.join(pred.key().encode()).join(broken.encode());
        std::fs::write(&broken_blob, b"corrupt")?;

        store
            .record_delegate_registration_origin(pred.key(), Some(TEST_ORIGIN))
            .unwrap();

        // First migration: healthy copies, broken errors → unsealed.
        let r1 = store.migrate_secrets(
            std::slice::from_ref(pred.key()),
            succ.key(),
            Some(TEST_ORIGIN),
        );
        assert!(r1.total_errors() >= 1);
        assert!(
            store
                .get_secret(succ.key(), &healthy, SecretScope::Local)
                .is_ok()
        );

        // The user DELETES the healthy secret from the successor.
        store.remove_secret(succ.key(), &healthy, SecretScope::Local)?;
        assert!(
            store
                .get_secret(succ.key(), &healthy, SecretScope::Local)
                .is_err()
        );

        // Re-registration re-runs the copy. Because the pair never sealed (broken
        // still corrupt), the deleted-but-healthy secret is RESURRECTED — the
        // documented v1 limitation.
        store.migrate_secrets(
            std::slice::from_ref(pred.key()),
            succ.key(),
            Some(TEST_ORIGIN),
        );
        assert!(
            store
                .get_secret(succ.key(), &healthy, SecretScope::Local)
                .is_ok(),
            "KNOWN v1 LIMITATION: an unsealed pair resurrects a deleted healthy secret"
        );
        Ok(())
    }

    /// H1 same-origin gate: a copy proceeds only when the registering origin
    /// matches a predecessor's recorded origin; a mismatch refuses
    /// (`origin_refused`, NOT `no_provenance` — the predecessor DOES have a
    /// record, it just doesn't match); a predecessor with NO recorded origin at
    /// all is refused as `no_provenance` (legacy data migrates via the app-side
    /// path instead — see #4117 H1, no grandfathering in the redesigned gate).
    #[tokio::test]
    async fn migrate_origin_gate_match_mismatch_and_no_provenance()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir, Default::default(), db)?;

        let pred = Delegate::from((&vec![0].into(), &vec![1].into()));
        let succ = Delegate::from((&vec![0].into(), &vec![2].into()));
        let sid = SecretsId::new(b"room:a".to_vec());
        store.store_secret(
            pred.key(),
            &sid,
            SecretScope::Local,
            Zeroizing::new(b"v".to_vec()),
        )?;

        let origin_a = [0x11u8; 32];
        store
            .record_delegate_registration_origin(pred.key(), Some(origin_a))
            .unwrap();

        // MISMATCH: a different registering origin is refused, but there IS a
        // record for this predecessor, so it is NOT no_provenance.
        let other = [0x22u8; 32];
        let report =
            store.migrate_secrets(std::slice::from_ref(pred.key()), succ.key(), Some(other));
        assert!(
            report.per_predecessor[0].origin_refused,
            "mismatch must refuse"
        );
        assert!(
            !report.per_predecessor[0].no_provenance,
            "a mismatch against an EXISTING record must not be no_provenance"
        );
        assert_eq!(report.total_copied(), 0);
        assert!(
            store
                .get_secret(succ.key(), &sid, SecretScope::Local)
                .is_err(),
            "an origin mismatch must copy nothing"
        );

        // MATCH: the recorded origin is allowed and copies.
        let report2 =
            store.migrate_secrets(std::slice::from_ref(pred.key()), succ.key(), Some(origin_a));
        assert!(!report2.per_predecessor[0].origin_refused);
        assert_eq!(report2.total_copied(), 1);
        assert!(
            store
                .get_secret(succ.key(), &sid, SecretScope::Local)
                .is_ok()
        );

        // NO PROVENANCE: a SEPARATE predecessor with NO recorded origin at all is
        // refused — origin_refused AND no_provenance, regardless of the supplied
        // origin. Legacy data like this migrates via the app-side path instead.
        let pred2 = Delegate::from((&vec![0].into(), &vec![3].into()));
        let succ2 = Delegate::from((&vec![0].into(), &vec![4].into()));
        let sid2 = SecretsId::new(b"room:b".to_vec());
        store.store_secret(
            pred2.key(),
            &sid2,
            SecretScope::Local,
            Zeroizing::new(b"v".to_vec()),
        )?;
        let report3 =
            store.migrate_secrets(std::slice::from_ref(pred2.key()), succ2.key(), Some(other));
        assert!(
            report3.per_predecessor[0].origin_refused,
            "a predecessor with no recorded origin must be refused"
        );
        assert!(
            report3.per_predecessor[0].no_provenance,
            "a predecessor with no recorded origin is no_provenance"
        );
        assert_eq!(report3.total_copied(), 0);
        Ok(())
    }

    /// H1 None-class: `origin_contract == None` (a token-less / loopback
    /// registration) is NEVER privileged — not even against a predecessor whose
    /// FIRST-registration origin was ITSELF recorded as `None`. There is no
    /// admin/loopback bypass in the redesigned gate. Since the predecessor DOES
    /// have a record (the None-class record), refusal here is `origin_refused`
    /// without `no_provenance`.
    #[tokio::test]
    async fn migrate_origin_none_class_never_privileged() -> Result<(), Box<dyn std::error::Error>>
    {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir, Default::default(), db)?;

        let pred = Delegate::from((&vec![0].into(), &vec![1].into()));
        let sid = SecretsId::new(b"room:a".to_vec());
        store.store_secret(
            pred.key(),
            &sid,
            SecretScope::Local,
            Zeroizing::new(b"v".to_vec()),
        )?;
        // Recorded as None-class (a loopback registration) — this does NOT
        // privilege a later None registering origin.
        store
            .record_delegate_registration_origin(pred.key(), None)
            .unwrap();

        // A loopback (None) registering origin → refused: None is NEVER
        // privileged, even against a None-class record. There IS a record for
        // this predecessor, so no_provenance is false.
        let succ = Delegate::from((&vec![0].into(), &vec![2].into()));
        let report = store.migrate_secrets(std::slice::from_ref(pred.key()), succ.key(), None);
        assert!(
            report.per_predecessor[0].origin_refused,
            "a None registering origin must be refused"
        );
        assert!(
            !report.per_predecessor[0].no_provenance,
            "the predecessor DOES have a record (None-class), so this is not no_provenance"
        );
        assert_eq!(report.total_copied(), 0);

        // A web-app (Some) registration against a None-class record → also
        // refused (a None-class record never matches any Some origin).
        let succ2 = Delegate::from((&vec![0].into(), &vec![3].into()));
        let report2 = store.migrate_secrets(
            std::slice::from_ref(pred.key()),
            succ2.key(),
            Some([0x55u8; 32]),
        );
        assert!(report2.per_predecessor[0].origin_refused);
        assert_eq!(report2.total_copied(), 0);
        Ok(())
    }

    /// H1 first-writer-wins is IMMUTABLE: once a delegate's FIRST-registration
    /// origin is recorded, a later `record_delegate_registration_origin` call
    /// (e.g. an attacker re-registering a victim's public WASM later) is a no-op
    /// — the original (victim's) origin keeps gating copy-forward forever.
    #[tokio::test]
    async fn migrate_origin_first_writer_is_immutable() -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir, Default::default(), db)?;

        let victim_origin = [0xA1u8; 32];
        let attacker_origin = [0xEEu8; 32];

        let pred = Delegate::from((&vec![0].into(), &vec![1].into()));
        let sid = SecretsId::new(b"room:a".to_vec());
        store.store_secret(
            pred.key(),
            &sid,
            SecretScope::Local,
            Zeroizing::new(b"v".to_vec()),
        )?;

        // The victim's origin is recorded FIRST...
        store
            .record_delegate_registration_origin(pred.key(), Some(victim_origin))
            .unwrap();
        // ...then an attacker re-registers the same (public-derivable) predecessor
        // key, trying to overwrite the record. First-writer-wins: a no-op.
        store
            .record_delegate_registration_origin(pred.key(), Some(attacker_origin))
            .unwrap();

        // The attacker's origin does NOT satisfy the gate — the record still
        // holds the FIRST (victim's) origin, not the attacker's.
        let succ = Delegate::from((&vec![0].into(), &vec![2].into()));
        let report = store.migrate_secrets(
            std::slice::from_ref(pred.key()),
            succ.key(),
            Some(attacker_origin),
        );
        assert!(
            report.per_predecessor[0].origin_refused,
            "the attacker's origin must not satisfy the gate"
        );
        assert_eq!(report.total_copied(), 0);

        // The victim's ORIGINAL origin still works.
        let succ2 = Delegate::from((&vec![0].into(), &vec![3].into()));
        let report2 = store.migrate_secrets(
            std::slice::from_ref(pred.key()),
            succ2.key(),
            Some(victim_origin),
        );
        assert!(!report2.per_predecessor[0].origin_refused);
        assert_eq!(
            report2.total_copied(),
            1,
            "the FIRST-recorded (victim's) origin must still gate the copy"
        );
        Ok(())
    }

    /// P1: a collision whose existing successor blob does NOT decrypt is treated
    /// as a per-secret error (not a successful skip), so the pair is NOT sealed
    /// and stays retryable — a corrupt successor secret can never masquerade as a
    /// completed migration.
    #[tokio::test]
    async fn migrate_corrupt_collision_is_error_and_unsealed()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir.clone(), Default::default(), db)?;

        let pred = Delegate::from((&vec![0].into(), &vec![1].into()));
        let succ = Delegate::from((&vec![0].into(), &vec![2].into()));
        let sid = SecretsId::new(b"room:c".to_vec());
        store.store_secret(
            pred.key(),
            &sid,
            SecretScope::Local,
            Zeroizing::new(b"good".to_vec()),
        )?;
        // The successor already has the SAME secret id (a collision), then its
        // on-disk blob is corrupted so it no longer decrypts.
        store.store_secret(
            succ.key(),
            &sid,
            SecretScope::Local,
            Zeroizing::new(b"succ".to_vec()),
        )?;
        let succ_blob = secrets_dir.join(succ.key().encode()).join(sid.encode());
        std::fs::write(&succ_blob, b"corrupt-not-decryptable")?;

        store
            .record_delegate_registration_origin(pred.key(), Some(TEST_ORIGIN))
            .unwrap();
        let report = store.migrate_secrets(
            std::slice::from_ref(pred.key()),
            succ.key(),
            Some(TEST_ORIGIN),
        );
        assert!(
            report.total_errors() >= 1,
            "a non-decrypting collision must be recorded as an error"
        );
        let marker_id = pred_done_marker_secret_id(pred.key());
        assert!(
            store
                .get_secret(succ.key(), &marker_id, SecretScope::Local)
                .is_err(),
            "a corrupt collision must leave the pair unsealed"
        );
        Ok(())
    }

    /// P2a: `store_secret` REJECTS a foreign key in the reserved
    /// `\0freenet-migrate/` namespace — only `pred-done:`/`pred-wip:` + exactly a
    /// 32-byte key are legal — so a client cannot pad the reserved namespace to
    /// bloat the reserved-hash table or shadow a real marker. A legal marker and
    /// an ordinary user key are accepted.
    #[tokio::test]
    async fn store_secret_rejects_foreign_reserved_namespace_keys()
    -> Result<(), Box<dyn std::error::Error>> {
        let temp_dir = tempfile::tempdir()?;
        let secrets_dir = temp_dir.path().join("s");
        std::fs::create_dir_all(&secrets_dir)?;
        let db = create_test_db(temp_dir.path()).await;
        let mut store = SecretsStore::new(secrets_dir, Default::default(), db)?;
        let d = Delegate::from((&vec![0].into(), &vec![1].into()));

        // Foreign reserved key (wrong sub-prefix) → rejected.
        let foreign = SecretsId::new(b"\0freenet-migrate/attacker".to_vec());
        assert!(
            store
                .store_secret(
                    d.key(),
                    &foreign,
                    SecretScope::Local,
                    Zeroizing::new(b"x".to_vec())
                )
                .is_err(),
            "a foreign reserved-namespace key must be rejected"
        );

        // Correct prefix but WRONG suffix length (not 32 bytes) → rejected.
        let mut wrong = b"\0freenet-migrate/v1/pred-done:".to_vec();
        wrong.extend_from_slice(&[0xABu8; 8]);
        let wrong_id = SecretsId::new(wrong);
        assert!(
            store
                .store_secret(
                    d.key(),
                    &wrong_id,
                    SecretScope::Local,
                    Zeroizing::new(b"x".to_vec())
                )
                .is_err(),
            "a reserved key with a wrong-length suffix must be rejected"
        );

        // Legal v1 pred-done: + 32 bytes → accepted.
        let mut legal = b"\0freenet-migrate/v1/pred-done:".to_vec();
        legal.extend_from_slice(&[0xCDu8; 32]);
        let legal_id = SecretsId::new(legal);
        assert!(
            store
                .store_secret(
                    d.key(),
                    &legal_id,
                    SecretScope::Local,
                    Zeroizing::new(b"1".to_vec())
                )
                .is_ok(),
            "a legal v1 marker key must be accepted"
        );

        // Legal LEGACY generation-keyed marker (done:<gen decimal>) → accepted
        // (the crate's retained import_secrets_once still writes these).
        let legacy_id = SecretsId::new(b"\0freenet-migrate/done:42".to_vec());
        assert!(
            store
                .store_secret(
                    d.key(),
                    &legacy_id,
                    SecretScope::Local,
                    Zeroizing::new(b"1".to_vec())
                )
                .is_ok(),
            "a legal legacy generation-keyed marker must be accepted"
        );

        // An ordinary (non-reserved) user key → accepted.
        let normal = SecretsId::new(b"room:alice".to_vec());
        assert!(
            store
                .store_secret(
                    d.key(),
                    &normal,
                    SecretScope::Local,
                    Zeroizing::new(b"x".to_vec())
                )
                .is_ok(),
            "an ordinary user key must be accepted"
        );
        Ok(())
    }

    /// The FULL legal reserved-namespace shape matrix (#4117 P2a), MIRRORING the
    /// `freenet-migrate` crate: v1 per-predecessor `pred-done:`/`pred-wip:` + 32
    /// bytes, AND legacy generation-keyed `done:`/`wip:` + a bounded ASCII-decimal
    /// generation. Everything else in the namespace is rejected. Pinned so a
    /// future crate marker shape that core does not accept trips CI here.
    #[test]
    fn reserved_marker_shape_matrix_is_stable() {
        let key32 = |prefix: &[u8]| {
            let mut k = prefix.to_vec();
            k.extend_from_slice(&[0xCDu8; 32]);
            k
        };
        // ACCEPT — v1 per-predecessor + exactly 32 bytes.
        assert!(is_legal_reserved_marker_key(&key32(
            b"\0freenet-migrate/v1/pred-done:"
        )));
        assert!(is_legal_reserved_marker_key(&key32(
            b"\0freenet-migrate/v1/pred-wip:"
        )));
        // ACCEPT — legacy generation-keyed + a CANONICAL u32 decimal generation.
        assert!(is_legal_reserved_marker_key(b"\0freenet-migrate/done:0")); // the single "0" is canonical
        assert!(is_legal_reserved_marker_key(b"\0freenet-migrate/done:42"));
        assert!(is_legal_reserved_marker_key(b"\0freenet-migrate/wip:7"));
        assert!(is_legal_reserved_marker_key(
            b"\0freenet-migrate/done:4294967295"
        )); // u32::MAX, 10 digits
        assert!(is_legal_reserved_marker_key(
            b"\0freenet-migrate/wip:4294967295"
        ));

        // REJECT — v1 wrong suffix length.
        let mut short = b"\0freenet-migrate/v1/pred-done:".to_vec();
        short.extend_from_slice(&[0xCDu8; 8]);
        assert!(!is_legal_reserved_marker_key(&short));
        // REJECT — legacy gen that is not a CANONICAL u32:
        assert!(!is_legal_reserved_marker_key(b"\0freenet-migrate/done:")); // empty
        assert!(!is_legal_reserved_marker_key(b"\0freenet-migrate/done:abc")); // non-digit
        assert!(!is_legal_reserved_marker_key(b"\0freenet-migrate/done:00")); // leading zero (non-canonical)
        assert!(!is_legal_reserved_marker_key(b"\0freenet-migrate/done:01")); // leading zero (non-canonical)
        assert!(!is_legal_reserved_marker_key(
            b"\0freenet-migrate/done:4294967296"
        )); // u32::MAX + 1 (10 digits, but overflows u32)
        assert!(!is_legal_reserved_marker_key(
            b"\0freenet-migrate/done:99999999999"
        )); // 11 digits > cap
        assert!(!is_legal_reserved_marker_key(
            b"\0freenet-migrate/done:18446744073709551615"
        )); // u64::MAX (20 digits) — a legacy u64 superset value, now REJECTED
        // REJECT — foreign sub-prefix / bare namespace.
        assert!(!is_legal_reserved_marker_key(b"\0freenet-migrate/attacker"));
        assert!(!is_legal_reserved_marker_key(b"\0freenet-migrate/"));
        // A non-reserved user key is not a "marker" (handled separately at the
        // store_secret gate; is_legal only judges reserved-namespace keys).
        assert!(!is_legal_reserved_marker_key(b"room:alice"));
    }

    /// Byte-exact pin of the crate-format marker key + value, MIRRORING the
    /// public `freenet-migrate` contract. A drift here (or in the crate) breaks
    /// the shared marker and is caught by CI on whichever side changed.
    #[test]
    fn pred_done_marker_key_format_is_stable() {
        assert_eq!(
            MIGRATE_MARKER_KEY_PREFIX,
            b"\0freenet-migrate/v1/pred-done:"
        );
        // The whole reserved namespace is excluded from copy-forward (covers the
        // app-side `pred-wip:` markers too); `pred-done:` lives under it.
        assert_eq!(MIGRATE_RESERVED_NAMESPACE_PREFIX, b"\0freenet-migrate/");
        assert!(MIGRATE_MARKER_KEY_PREFIX.starts_with(MIGRATE_RESERVED_NAMESPACE_PREFIX));

        let pred = DelegateKey::new([7u8; 32], CodeHash::from(&[9u8; 32]));
        let sid = pred_done_marker_secret_id(&pred);
        // Raw key = prefix ++ the 32-byte delegate KEY (never the code_hash).
        let mut expected = b"\0freenet-migrate/v1/pred-done:".to_vec();
        expected.extend_from_slice(&[7u8; 32]);
        assert_eq!(
            sid.key(),
            expected.as_slice(),
            "marker key must be prefix ++ predecessor.bytes() (32-byte key, not code_hash)"
        );

        assert_eq!(pred_done_marker_value(true), b"1");
        assert_eq!(pred_done_marker_value(false), b"0");
    }
}

/// #6368: the node KEK check value, the refusal under a mismatch, and
/// `kek_reset`.
#[cfg(test)]
mod kek_check_tests {
    use super::*;
    use crate::wasm_runtime::RuntimeInnerError;

    const KEK_A: [u8; KEK_SIZE] = [0xA1; KEK_SIZE];
    const KEK_B: [u8; KEK_SIZE] = [0xB2; KEK_SIZE];

    struct Node {
        _tmp: tempfile::TempDir,
        secrets_dir: PathBuf,
        db_dir: PathBuf,
    }

    impl Node {
        fn new() -> Self {
            let tmp = tempfile::tempdir().unwrap();
            let secrets_dir = tmp.path().join("secrets");
            let db_dir = tmp.path().join("db");
            fs::create_dir_all(&secrets_dir).unwrap();
            fs::create_dir_all(&db_dir).unwrap();
            Self {
                _tmp: tmp,
                secrets_dir,
                db_dir,
            }
        }

        /// Put `kek` in the file backend, as an operator swapping `node_kek`
        /// (or a regenerated KEK) would.
        fn set_kek(&self, kek: &[u8; KEK_SIZE]) {
            fs::write(self.secrets_dir.join("node_kek"), kek).unwrap();
            fs::write(self.secrets_dir.join("kek_backend"), "file").unwrap();
        }

        async fn db(&self) -> Storage {
            Storage::new(&self.db_dir).await.unwrap()
        }

        async fn open(&self) -> SecretsStore {
            SecretsStore::new(
                self.secrets_dir.clone(),
                Default::default(),
                self.db().await,
            )
            .unwrap()
        }
    }

    fn delegate(n: u8) -> DelegateKey {
        Delegate::from((&vec![n].into(), &vec![].into()))
            .key()
            .clone()
    }

    fn put(store: &mut SecretsStore, d: &DelegateKey, id: &[u8], v: &[u8]) -> RuntimeResult<()> {
        store.store_secret(
            d,
            &SecretsId::new(id.to_vec()),
            SecretScope::Local,
            Zeroizing::new(v.to_vec()),
        )
    }

    fn is_kek_mismatch(e: &crate::wasm_runtime::ContractError) -> bool {
        matches!(
            e.deref(),
            RuntimeInnerError::SecretStoreError(SecretStoreError::KekMismatch)
        )
    }

    /// A node with Local secrets written under KEK A, now started under KEK B.
    async fn mismatched_node() -> (Node, DelegateKey, PathBuf, Vec<u8>) {
        let node = Node::new();
        node.set_kek(&KEK_A);
        let d = delegate(1);
        let blob_path;
        {
            let mut store = node.open().await;
            assert_eq!(store.kek_check_state(), KekCheckState::Verified);
            put(&mut store, &d, b"vault-index", b"real data").unwrap();
            blob_path = store
                .scope_dir(&d, &SecretScope::Local)
                .join(SecretsId::new(b"vault-index".to_vec()).encode());
        }
        let bytes = fs::read(&blob_path).unwrap();
        node.set_kek(&KEK_B);
        (node, d, blob_path, bytes)
    }

    #[tokio::test]
    async fn a_fresh_store_records_the_check_and_verifies_on_restart() {
        let node = Node::new();
        node.set_kek(&KEK_A);
        assert_eq!(node.open().await.kek_check_state(), KekCheckState::Verified);
        assert!(
            node.secrets_dir
                .join(kek_check::KEK_CHECK_FILENAME)
                .exists()
        );
        assert_eq!(node.open().await.kek_check_state(), KekCheckState::Verified);
    }

    #[tokio::test]
    async fn a_swapped_kek_is_a_mismatch_that_refuses_writes_and_removes() {
        let (node, d, blob_path, bytes) = mismatched_node().await;
        let mut store = node.open().await;
        assert_eq!(store.kek_check_state(), KekCheckState::Mismatch);
        assert!(kek_check::kek_mismatch_detected());

        let before = refused_under_kek_mismatch();
        // An overwrite of the existing key, a brand-new key, and a remove are
        // all refused, before anything touches the disk.
        let e = put(&mut store, &d, b"vault-index", b"fresh empty index").unwrap_err();
        assert!(is_kek_mismatch(&e), "{e:?}");
        let e = put(&mut store, &d, b"new-key", b"x").unwrap_err();
        assert!(is_kek_mismatch(&e), "{e:?}");
        let e = store
            .remove_secret(
                &d,
                &SecretsId::new(b"vault-index".to_vec()),
                SecretScope::Local,
            )
            .unwrap_err();
        assert!(matches!(e, SecretStoreError::KekMismatch), "{e:?}");
        let e = store
            .import_secret_by_hash(
                &d,
                SecretsId::new(b"vault-index".to_vec()).hash(),
                SecretScope::Local,
                Zeroizing::new(b"y".to_vec()),
                true,
            )
            .unwrap_err();
        assert!(is_kek_mismatch(&e), "{e:?}");
        assert!(refused_under_kek_mismatch() >= before + 4);

        assert_eq!(fs::read(&blob_path).unwrap(), bytes, "blob untouched");
        let new_key = store
            .scope_dir(&d, &SecretScope::Local)
            .join(SecretsId::new(b"new-key".to_vec()).encode());
        assert!(!new_key.exists(), "no new blob under the wrong KEK");
    }

    #[tokio::test]
    async fn user_scope_writes_are_not_refused_under_a_mismatch() {
        use super::super::user::{user_dek_secret, user_id};
        let (node, d, _, _) = mismatched_node().await;
        let mut store = node.open().await;
        assert_eq!(store.kek_check_state(), KekCheckState::Mismatch);
        let id = user_id(b"token");
        let dek = user_dek_secret(b"token");
        store
            .store_secret(
                &d,
                &SecretsId::new(b"k".to_vec()),
                SecretScope::User {
                    id: &id,
                    dek_secret: &dek,
                },
                Zeroizing::new(b"v".to_vec()),
            )
            .unwrap();
    }

    #[tokio::test]
    async fn restoring_the_right_kek_ends_the_mismatch_and_the_data_reads() {
        let (node, d, _, _) = mismatched_node().await;
        assert_eq!(node.open().await.kek_check_state(), KekCheckState::Mismatch);
        node.set_kek(&KEK_A);
        let store = node.open().await;
        assert_eq!(store.kek_check_state(), KekCheckState::Verified);
        assert_eq!(
            store
                .get_secret(
                    &d,
                    &SecretsId::new(b"vault-index".to_vec()),
                    SecretScope::Local
                )
                .unwrap()
                .to_vec(),
            b"real data".to_vec()
        );
    }

    #[tokio::test]
    async fn a_damaged_check_file_is_rewritten_when_secrets_prove_the_kek() {
        let node = Node::new();
        node.set_kek(&KEK_A);
        {
            let mut store = node.open().await;
            put(&mut store, &delegate(1), b"k", b"v").unwrap();
        }
        let check = node.secrets_dir.join(kek_check::KEK_CHECK_FILENAME);
        let mut bytes = fs::read(&check).unwrap();
        *bytes.last_mut().unwrap() ^= 1;
        fs::write(&check, &bytes).unwrap();
        assert_eq!(node.open().await.kek_check_state(), KekCheckState::Verified);
        assert_ne!(fs::read(&check).unwrap(), bytes, "rewritten");
        assert_eq!(
            kek_check::read_check(&node.secrets_dir, &KEK_A),
            CheckFile::Verifies
        );
    }

    /// A node from before #6368: secrets on disk and no check file. Recorded on
    /// the first start when a secret proves the KEK; not when none does (blobs
    /// from before the KEK-derived keys), so a mismatch there is never baked in.
    /// Write a Local blob sealed under the world-known pre-#4143 cipher, which
    /// decrypts under any KEK (a legacy blob).
    fn put_legacy_blob(node: &Node, d: &DelegateKey, id: &[u8], v: &[u8]) -> PathBuf {
        let (_, world) = legacy_ciphers(&Secrets::default());
        let nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);
        let mut blob = vec![VERSION_V1];
        blob.extend_from_slice(&nonce);
        blob.extend_from_slice(&world.cipher.encrypt(&nonce, v).unwrap());
        let dir = node.secrets_dir.join(d.encode());
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(SecretsId::new(id.to_vec()).encode());
        fs::write(&path, blob).unwrap();
        path
    }

    fn check_path(node: &Node) -> PathBuf {
        node.secrets_dir.join(kek_check::KEK_CHECK_FILENAME)
    }

    /// Upgrading a node that is ALREADY on the wrong KEK (no check yet): its
    /// KEK-derived blobs do not decrypt and none proves the KEK, so it is a
    /// mismatch, and no check is recorded for the wrong KEK.
    #[tokio::test]
    async fn an_upgrade_onto_the_wrong_kek_is_a_mismatch() {
        let (node, _, _, _) = mismatched_node().await;
        fs::remove_file(check_path(&node)).unwrap();
        assert_eq!(node.open().await.kek_check_state(), KekCheckState::Mismatch);
        assert!(!check_path(&node).exists());
        // With the right KEK the check is recorded.
        node.set_kek(&KEK_A);
        assert_eq!(node.open().await.kek_check_state(), KekCheckState::Verified);
        assert!(check_path(&node).exists());
    }

    /// Legacy blobs do not depend on the KEK: with no check they prove nothing
    /// (unverified, no check written), and with a failing check they show it
    /// was damaged, not that the KEK is wrong, so it is rewritten and a reset
    /// is refused.
    #[tokio::test]
    async fn legacy_blobs_neither_prove_nor_disprove_the_kek() {
        let node = Node::new();
        node.set_kek(&KEK_A);
        let blob = put_legacy_blob(&node, &delegate(1), b"old", b"legacy value");
        assert_eq!(
            node.open().await.kek_check_state(),
            KekCheckState::Unverified
        );
        assert!(!check_path(&node).exists());

        fs::write(check_path(&node), b"\x01damaged").unwrap();
        let db = node.db().await;
        assert!(matches!(
            kek_reset(&node.secrets_dir, &db, &KEK_A, &Secrets::default(), "x"),
            Err(KekResetError::NotMismatched(KekCheckState::Verified))
        ));
        drop(db);
        assert_eq!(node.open().await.kek_check_state(), KekCheckState::Verified);
        assert_eq!(
            kek_check::read_check(&node.secrets_dir, &KEK_A),
            CheckFile::Verifies
        );
        assert!(blob.exists(), "a legacy blob is never moved");
    }

    #[tokio::test]
    async fn inspect_agrees_with_startup() {
        let (node, _, _, _) = mismatched_node().await;
        let i = inspect_kek_check(&node.secrets_dir, &KEK_B, &Secrets::default());
        assert_eq!(i.state, KekCheckState::Mismatch);
        assert_eq!(i.check_verifies, Some(false));
        let c = i.census.expect("census taken when the check fails");
        assert!(c.undecryptable >= 1 && c.kek == 0, "{c:?}");
        assert_eq!(node.open().await.kek_check_state(), i.state);
        let i = inspect_kek_check(&node.secrets_dir, &KEK_A, &Secrets::default());
        assert_eq!(i.state, KekCheckState::Verified);
        assert_eq!(i.check_verifies, Some(true));
        assert!(i.census.is_none());
    }

    #[tokio::test]
    async fn kek_reset_moves_only_undecryptable_local_data_and_keeps_users() {
        use super::super::user::{user_dek_secret, user_id};
        let node = Node::new();
        node.set_kek(&KEK_A);
        let d = delegate(1);
        let id = user_id(b"token");
        let dek = user_dek_secret(b"token");
        {
            let mut store = node.open().await;
            put(&mut store, &d, b"k", b"v1").unwrap();
            put(&mut store, &d, b"k", b"v2").unwrap(); // makes a snapshot
            store
                .store_secret(
                    &d,
                    &SecretsId::new(b"u".to_vec()),
                    SecretScope::User {
                        id: &id,
                        dek_secret: &dek,
                    },
                    Zeroizing::new(b"user".to_vec()),
                )
                .unwrap();
        }
        let legacy = put_legacy_blob(&node, &d, b"old", b"legacy value");
        let delegate_dir = node.secrets_dir.join(d.encode());
        let blob = SecretsId::new(b"k".to_vec()).encode();
        let snaps = delegate_dir.join(SNAPSHOTS_DIR).join(&blob);
        assert!(snaps.is_dir(), "a snapshot history exists");
        assert!(delegate_dir.join(KEY_REGISTRY_FILE).exists());
        node.set_kek(&KEK_B);

        let db = node.db().await;
        let report = kek_reset(&node.secrets_dir, &db, &KEK_B, &Secrets::default(), "t").unwrap();
        assert_eq!(report.delegates, 1);
        assert_eq!(report.entries, 2, "the blob and the registry");
        let moved = report
            .quarantine_dir
            .expect("something moved")
            .join(d.encode());
        assert!(moved.join(&blob).is_file());
        assert!(moved.join(KEY_REGISTRY_FILE).is_file());
        assert!(
            moved.join(SNAPSHOTS_DIR).join(&blob).is_dir(),
            "history moved"
        );
        assert!(!delegate_dir.join(&blob).exists());
        assert!(!snaps.exists());
        assert!(legacy.exists(), "a blob that still decrypts stays");
        assert!(
            delegate_dir.join(USERS_DIR).exists(),
            "users/ left in place"
        );
        assert!(
            db.get_secrets_index(&d).unwrap().is_none(),
            "local index row removed"
        );
        drop(db);

        // The node now runs normally under KEK B, Local writes work, and the
        // user's secret is still readable.
        let mut store = node.open().await;
        assert_eq!(store.kek_check_state(), KekCheckState::Verified);
        put(&mut store, &d, b"k2", b"fresh").unwrap();
        assert_eq!(
            store
                .get_secret(
                    &d,
                    &SecretsId::new(b"u".to_vec()),
                    SecretScope::User {
                        id: &id,
                        dek_secret: &dek,
                    },
                )
                .unwrap()
                .to_vec(),
            b"user".to_vec()
        );
        drop(store);

        // Recoverable: restore KEK A first, then move the blob back.
        node.set_kek(&KEK_A);
        fs::remove_file(check_path(&node)).unwrap();
        fs::rename(moved.join(&blob), delegate_dir.join(&blob)).unwrap();
        let store = node.open().await;
        assert_eq!(
            store
                .get_secret(&d, &SecretsId::new(b"k".to_vec()), SecretScope::Local)
                .unwrap()
                .to_vec(),
            b"v2".to_vec()
        );
    }

    /// A reset that stopped after moving files but before pruning the index is
    /// finished by running it again: the index is pruned from the disk, not
    /// from what one run moved.
    #[tokio::test]
    async fn a_rerun_reset_prunes_the_index_of_an_interrupted_one() {
        let (node, d, blob_path, _) = mismatched_node().await;
        let parked = node.secrets_dir.join("parked-by-a-crashed-reset");
        fs::rename(&blob_path, &parked).unwrap();
        let db = node.db().await;
        assert!(db.get_secrets_index(&d).unwrap().is_some());
        let report = kek_reset(&node.secrets_dir, &db, &KEK_B, &Secrets::default(), "r").unwrap();
        assert_eq!(report.index_rows_changed, 1);
        assert!(db.get_secrets_index(&d).unwrap().is_none());
    }

    #[tokio::test]
    async fn kek_reset_refuses_unless_there_is_a_mismatch() {
        let node = Node::new();
        node.set_kek(&KEK_A);
        {
            let mut store = node.open().await;
            put(&mut store, &delegate(1), b"k", b"v").unwrap();
        }
        let db = node.db().await;
        let reset = |label: &str, kek: &[u8; KEK_SIZE]| {
            kek_reset(&node.secrets_dir, &db, kek, &Secrets::default(), label)
        };
        // The right KEK.
        assert!(matches!(
            reset("a", &KEK_A),
            Err(KekResetError::NotMismatched(KekCheckState::Verified))
        ));
        // A damaged check, but a secret proves the KEK.
        fs::write(check_path(&node), b"\x01damaged").unwrap();
        assert!(matches!(
            reset("b", &KEK_A),
            Err(KekResetError::NotMismatched(KekCheckState::Verified))
        ));
        let quarantines = fs::read_dir(&node.secrets_dir)
            .unwrap()
            .flatten()
            .filter(|e| {
                e.file_name()
                    .to_string_lossy()
                    .starts_with(kek_check::QUARANTINE_PREFIX)
            })
            .count();
        assert_eq!(quarantines, 0, "a refused reset moves nothing");
    }

    /// A store opened concurrently by the executor pool: every one records or
    /// verifies the same check, none fails.
    #[tokio::test]
    async fn concurrent_stores_agree_on_a_fresh_check() {
        let node = Node::new();
        node.set_kek(&KEK_A);
        let dir = node.secrets_dir.clone();
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let dir = dir.clone();
                std::thread::spawn(move || establish_kek_check(&dir, &KEK_A, &Secrets::default()))
            })
            .collect();
        for h in handles {
            assert_eq!(h.join().unwrap(), KekCheckState::Verified);
        }
        assert_eq!(kek_check::read_check(&dir, &KEK_A), CheckFile::Verifies);
    }

    /// A check that cannot be written never stops the store: the state falls
    /// back to unverified (nothing refused, nothing recorded).
    #[cfg(unix)]
    #[test]
    fn a_check_that_cannot_be_written_is_unverified_not_fatal() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("secrets");
        fs::create_dir_all(&dir).unwrap();
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o500)).unwrap();
        if fs::write(dir.join("probe"), b"x").is_ok() {
            // Running as root: permissions do not stop the write.
            fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
            return;
        }
        let state = establish_kek_check(&dir, &KEK_A, &Secrets::default());
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
        assert_eq!(state, KekCheckState::Unverified);
    }

    /// A reset with entries it cannot read refuses and moves nothing: one of
    /// them could be under the old KEK, and recording the new KEK would stop
    /// the next startup from looking.
    #[cfg(unix)]
    #[tokio::test]
    async fn kek_reset_refuses_when_entries_cannot_be_read() {
        use std::os::unix::fs::PermissionsExt;
        let (node, d, blob_path, _) = mismatched_node().await;
        fs::set_permissions(&blob_path, fs::Permissions::from_mode(0o000)).unwrap();
        if fs::read(&blob_path).is_ok() {
            // Running as root: permissions do not stop the read.
            return;
        }
        let db = node.db().await;
        let res = kek_reset(&node.secrets_dir, &db, &KEK_B, &Secrets::default(), "u");
        fs::set_permissions(&blob_path, fs::Permissions::from_mode(0o600)).unwrap();
        assert!(
            matches!(res, Err(KekResetError::UnreadableEntries(1))),
            "{res:?}"
        );
        assert!(blob_path.exists());
        assert!(
            node.secrets_dir
                .join(d.encode())
                .join(KEY_REGISTRY_FILE)
                .exists()
        );
        assert!(
            kek_check::read_check(&node.secrets_dir, &KEK_B) != CheckFile::Verifies,
            "the new KEK is not recorded"
        );
    }
}
