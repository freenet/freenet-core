//! Node KEK check value (#6368).
//!
//! A lost KEK fails at startup, but a MISMATCHED one does not: another node's
//! `node_kek`, a different keyring entry, or a deleted backend marker followed
//! by a regenerated KEK all boot normally, and then every Local-scope secret
//! fails to authenticate and reads as absent. Delegates that set up fresh state
//! on "absent" would then write over the real data (#6323), and even with #6367
//! refusing overwrites of an undecryptable blob, fresh keys would be written
//! under the wrong KEK.
//!
//! `secrets_dir/kek_check` holds a small value sealed under a key derived from
//! the KEK. At startup the store verifies it:
//!
//! - it verifies: [`KekCheckState::Verified`];
//! - it is absent: written now when the KEK is provably right (no Local blob
//!   exists yet, or a sampled Local blob decrypts under the KEK-derived DEK),
//!   otherwise [`KekCheckState::Unverified`] (a legacy install whose blobs
//!   predate the KEK; the check is written on a later start, once a blob has
//!   been rewritten under the DEK);
//! - it fails: if a sampled Local blob still decrypts under the current DEK the
//!   check file itself is damaged and is rewritten; otherwise
//!   [`KekCheckState::Mismatch`], and the store refuses every Local-scope secret
//!   write and remove until an operator restores the right KEK or runs
//!   `freenet secrets kek-reset`.
//!
//! The file contains no secret data: a version byte, a random nonce and an
//! XChaCha20-Poly1305 seal of a fixed plaintext. Older binaries ignore it,
//! because every walker of the secrets dir skips entries that are not bs58
//! delegate directories (as it does for `node_kek` and `kek_backend`).
//!
//! User-scope (hosted) secrets are not covered: their DEK is derived from the
//! user's token, not from the node KEK, and their namespace id derives from the
//! same token, so a wrong `dek_secret` for an existing namespace is not reachable
//! by operator error.

use std::fs;
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

use chacha20poly1305::aead::{Aead, KeyInit};
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use hkdf::Hkdf;
use sha2::Sha256;
use zeroize::Zeroizing;

use crate::config::KEK_SIZE;

use super::sweep::{create_owner_only, decode_bs58_32};

/// File name of the check value, at the secrets-dir root.
pub(crate) const KEK_CHECK_FILENAME: &str = "kek_check";
/// Prefix of the directories `kek-reset` moves Local-scope data into. Not a
/// bs58 delegate name, so every secrets-dir walker skips it.
pub(crate) const QUARANTINE_PREFIX: &str = "quarantine-";
/// HKDF info for the check key. Distinct from the DEK info strings, so the
/// check key is never a delegate DEK.
const CHECK_HKDF_INFO: &[u8] = b"freenet-kek-check-v1";
const CHECK_VERSION: u8 = 1;
const NONCE_LEN: usize = 24;
const CHECK_PLAINTEXT: &[u8] = b"freenet node KEK check v1";
/// Upper bound on the Local-scope blobs read at startup to decide whether the
/// KEK is right when the check alone cannot say.
pub(crate) const MAX_SAMPLED_BLOBS: usize = 64;

/// Whether this node's KEK has been checked against its stored check value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KekCheckState {
    /// The check value verifies (or was just written for a KEK proven right).
    Verified,
    /// No check value and nothing to prove the KEK by (a legacy install whose
    /// Local blobs all predate the KEK-derived DEK). Writes are allowed, as
    /// before #6368.
    Unverified,
    /// The check value does not verify and no sampled Local blob decrypts under
    /// the current KEK: the node is running with a different KEK from the one
    /// that wrote its secrets. Local-scope writes and removes are refused.
    Mismatch,
}

/// Result of reading the check file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CheckFile {
    Absent,
    Verifies,
    /// Present but does not verify (wrong KEK, or a damaged / malformed file).
    Fails,
}

/// Set while any store in this process is in [`KekCheckState::Mismatch`], for
/// the `resource_utilization` telemetry event.
static KEK_MISMATCH: AtomicBool = AtomicBool::new(false);

/// Whether a secrets store in this process detected a KEK mismatch at startup.
pub fn kek_mismatch_detected() -> bool {
    KEK_MISMATCH.load(Ordering::Relaxed)
}

pub(crate) fn note_state(state: KekCheckState) {
    if state == KekCheckState::Mismatch {
        KEK_MISMATCH.store(true, Ordering::Relaxed);
    }
}

fn check_cipher(kek: &[u8; KEK_SIZE]) -> XChaCha20Poly1305 {
    let hk = Hkdf::<Sha256>::new(None, kek);
    let mut okm = Zeroizing::new([0u8; KEK_SIZE]);
    hk.expand(CHECK_HKDF_INFO, okm.as_mut_slice())
        .expect("HKDF expand with 32-byte OKM never fails for SHA-256");
    XChaCha20Poly1305::new(okm.as_slice().into())
}

/// Seal the check value for `kek`: `[version][nonce][AEAD(CHECK_PLAINTEXT)]`.
fn seal(kek: &[u8; KEK_SIZE]) -> Vec<u8> {
    // OsRng: cryptographic nonce, the documented exception to the GlobalRng rule.
    use chacha20poly1305::aead::OsRng;
    use chacha20poly1305::aead::rand_core::RngCore;
    let mut nonce = [0u8; NONCE_LEN];
    OsRng.fill_bytes(&mut nonce);
    let sealed = check_cipher(kek)
        .encrypt(XNonce::from_slice(&nonce), CHECK_PLAINTEXT)
        .expect("XChaCha20-Poly1305 encryption of a short plaintext never fails");
    let mut out = Vec::with_capacity(1 + NONCE_LEN + sealed.len());
    out.push(CHECK_VERSION);
    out.extend_from_slice(&nonce);
    out.extend_from_slice(&sealed);
    out
}

/// Whether `bytes` is a check value sealed under `kek`.
fn verifies(kek: &[u8; KEK_SIZE], bytes: &[u8]) -> bool {
    if bytes.len() <= 1 + NONCE_LEN || bytes[0] != CHECK_VERSION {
        return false;
    }
    let nonce = XNonce::from_slice(&bytes[1..1 + NONCE_LEN]);
    matches!(
        check_cipher(kek).decrypt(nonce, &bytes[1 + NONCE_LEN..]),
        Ok(pt) if pt == CHECK_PLAINTEXT
    )
}

/// Read and verify `secrets_dir/kek_check` against `kek`. An I/O error other
/// than not-found is returned, never read as "absent".
pub(crate) fn read_check(secrets_dir: &Path, kek: &[u8; KEK_SIZE]) -> std::io::Result<CheckFile> {
    match fs::read(secrets_dir.join(KEK_CHECK_FILENAME)) {
        Ok(bytes) if verifies(kek, &bytes) => Ok(CheckFile::Verifies),
        Ok(_) => Ok(CheckFile::Fails),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(CheckFile::Absent),
        Err(e) => Err(e),
    }
}

/// Write the check value for `kek` atomically (owner-only tmp file, fsync,
/// rename), replacing any existing one.
///
/// Several stores can open one secrets dir at once (the executor pool), so the
/// tmp name is unique per call and a lost rename race is not an error when the
/// winner's file verifies.
pub(crate) fn write_check(secrets_dir: &Path, kek: &[u8; KEK_SIZE]) -> std::io::Result<()> {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = secrets_dir.join(format!(
        "{KEK_CHECK_FILENAME}.tmp-{}-{seq}",
        std::process::id()
    ));
    let path = secrets_dir.join(KEK_CHECK_FILENAME);
    let mut file = create_owner_only(&tmp)?;
    file.write_all(&seal(kek))?;
    file.sync_all()?;
    drop(file);
    if let Err(e) = fs::rename(&tmp, &path) {
        if let Err(rm) = fs::remove_file(&tmp) {
            tracing::debug!(path = %tmp.display(), error = %rm, "failed to remove kek_check tmp file");
        }
        if read_check(secrets_dir, kek)? == CheckFile::Verifies {
            return Ok(());
        }
        return Err(e);
    }
    Ok(())
}

/// Up to `limit` Local-scope secret blobs: `(delegate dir name, blob bytes)`.
/// A Local blob is a regular file named by a bs58 32-byte secret hash directly
/// inside a bs58 delegate directory. The key registry (`.keys`), tmp files,
/// `.snapshots/` and `users/` are not. Unreadable entries are skipped.
pub(crate) fn sample_local_blobs(secrets_dir: &Path, limit: usize) -> Vec<(String, Vec<u8>)> {
    let mut out = Vec::new();
    let Ok(delegates) = fs::read_dir(secrets_dir) else {
        return out;
    };
    for delegate in delegates.flatten() {
        let Some(delegate_name) = delegate.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if decode_bs58_32(&delegate_name).is_none() || !delegate.path().is_dir() {
            continue;
        }
        let Ok(files) = fs::read_dir(delegate.path()) else {
            continue;
        };
        for file in files.flatten() {
            if out.len() >= limit {
                return out;
            }
            let Some(name) = file.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            if decode_bs58_32(&name).is_none() || !file.path().is_file() {
                continue;
            }
            if let Ok(bytes) = fs::read(file.path()) {
                out.push((delegate_name.clone(), bytes));
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_check_verifies_only_under_its_own_kek() {
        let a = [1u8; KEK_SIZE];
        let b = [2u8; KEK_SIZE];
        let sealed = seal(&a);
        assert!(verifies(&a, &sealed));
        assert!(!verifies(&b, &sealed));
        let mut flipped = sealed.clone();
        *flipped.last_mut().unwrap() ^= 1;
        assert!(!verifies(&a, &flipped));
        assert!(!verifies(&a, &[]));
        let mut wrong_version = sealed;
        wrong_version[0] = 2;
        assert!(!verifies(&a, &wrong_version));
    }

    #[test]
    fn read_check_reports_absent_verifies_and_fails() {
        let dir = tempfile::tempdir().unwrap();
        let kek = [7u8; KEK_SIZE];
        assert_eq!(read_check(dir.path(), &kek).unwrap(), CheckFile::Absent);
        write_check(dir.path(), &kek).unwrap();
        assert_eq!(read_check(dir.path(), &kek).unwrap(), CheckFile::Verifies);
        assert_eq!(
            read_check(dir.path(), &[8u8; KEK_SIZE]).unwrap(),
            CheckFile::Fails
        );
        let leftovers: Vec<_> = fs::read_dir(dir.path())
            .unwrap()
            .flatten()
            .filter(|e| e.file_name() != KEK_CHECK_FILENAME)
            .collect();
        assert!(leftovers.is_empty(), "tmp files left behind: {leftovers:?}");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(dir.path().join(KEK_CHECK_FILENAME))
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o600);
        }
    }

    #[test]
    fn sampling_sees_only_local_secret_blobs() {
        let dir = tempfile::tempdir().unwrap();
        let delegate = bs58::encode([3u8; 32]).into_string();
        let secret = bs58::encode([4u8; 32]).into_string();
        let d = dir.path().join(&delegate);
        fs::create_dir_all(d.join(".snapshots").join(&secret)).unwrap();
        fs::create_dir_all(d.join("users").join(&secret)).unwrap();
        fs::write(d.join(".keys"), b"registry").unwrap();
        fs::write(d.join(format!("{secret}.tmp")), b"tmp").unwrap();
        fs::write(dir.path().join("node_kek"), b"kek").unwrap();
        fs::create_dir_all(dir.path().join("quarantine-x").join(&secret)).unwrap();
        assert!(sample_local_blobs(dir.path(), MAX_SAMPLED_BLOBS).is_empty());
        fs::write(d.join(&secret), b"blob").unwrap();
        assert_eq!(
            sample_local_blobs(dir.path(), MAX_SAMPLED_BLOBS),
            vec![(delegate, b"blob".to_vec())]
        );
    }
}
