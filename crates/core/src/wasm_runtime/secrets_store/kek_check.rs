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
//! the KEK. At startup the store checks it, and when it does not verify, it
//! takes a census of every Local-scope blob ([`BlobCensus`]): how many decrypt
//! under the KEK-derived DEK, how many only under a legacy cipher (those do not
//! depend on the KEK at all), how many under nothing, and how many could not be
//! read. [`decide`] maps the two to a [`KekCheckState`] and whether to (re)write
//! the check. In short: the check is recorded only when nothing contradicts the
//! KEK; a mismatch is declared only when KEK-dependent blobs fail to decrypt;
//! everything ambiguous is [`KekCheckState::Unverified`] and changes nothing.
//! In [`KekCheckState::Mismatch`] the store refuses every Local-scope secret
//! change until an operator restores the right KEK or runs
//! `freenet secrets kek-reset`.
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

/// Whether this node's KEK has been checked against its stored check value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KekCheckState {
    /// The check value verifies, or was just (re)written because nothing on
    /// disk contradicts the KEK.
    Verified,
    /// Nothing settles it either way: no check value and no blob that proves
    /// the KEK (a legacy install), a mix of blobs that do and do not decrypt
    /// with no check to arbitrate, or unreadable entries. Writes are allowed,
    /// as before #6368, and no check is written.
    Unverified,
    /// Blobs that depend on the KEK do not decrypt under it and the check does
    /// not vouch for it: the node is running with a different KEK from the one
    /// that wrote its secrets. Local-scope changes are refused.
    Mismatch,
}

/// Result of reading the check file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CheckFile {
    Absent,
    Verifies,
    /// Present but does not verify (wrong KEK, or a damaged / malformed file).
    Fails,
    /// Could not be read (an I/O error other than not-found).
    Unreadable,
}

/// The Local-scope blobs under one KEK.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BlobCensus {
    /// Decrypt under the KEK-derived DEK: proof the KEK is right.
    pub kek: usize,
    /// Decrypt only under a legacy cipher, which does not depend on the KEK.
    pub legacy: usize,
    /// Decrypt under nothing: written under another KEK, or corrupt.
    pub undecryptable: usize,
    /// Could not be listed or read.
    pub io_errors: usize,
}

/// What to do with the check file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CheckAction {
    Keep,
    /// Record the check for the current KEK (absent, or failing but disproved).
    Write,
}

/// The one decision table, shared by startup, `kek-status` and `kek-reset`.
pub(crate) fn decide(file: CheckFile, c: &BlobCensus) -> (KekCheckState, CheckAction) {
    use CheckAction::{Keep, Write};
    use KekCheckState::{Mismatch, Unverified, Verified};
    let clean = c.undecryptable == 0 && c.io_errors == 0;
    match file {
        CheckFile::Verifies => (Verified, Keep),
        // Nothing on disk contradicts the KEK, and either a blob proves it or
        // there is no KEK-dependent data to protect: record it. With legacy
        // blobs only, nothing proves it, so wait for a blob written under it.
        CheckFile::Absent if clean && (c.kek > 0 || c.legacy == 0) => (Verified, Write),
        // Every blob fails, none proves the KEK and none predates it: the
        // shape of an upgrade onto the wrong KEK. With legacy blobs present the
        // failing ones may predate the KEK too (written under a client-supplied
        // cipher before #4146, which no node reads), so that stays unverified
        // rather than freezing writes on a node that has always looked like this.
        CheckFile::Absent | CheckFile::Unreadable
            if c.kek == 0 && c.legacy == 0 && c.undecryptable > 0 =>
        {
            (Mismatch, Keep)
        }
        CheckFile::Absent | CheckFile::Unreadable => (Unverified, Keep),
        // A failing check, but nothing contradicts the KEK: the check file was
        // damaged (or there is no KEK-dependent data at all). Rewrite it.
        CheckFile::Fails if clean => (Verified, Write),
        // A failing check and blobs that do not decrypt: protect them, even
        // when some others do (an older binary run with the wrong KEK, or
        // corruption; an operator decides which KEK is right).
        CheckFile::Fails if c.undecryptable > 0 => (Mismatch, Keep),
        CheckFile::Fails => (Unverified, Keep),
    }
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
/// than not-found is [`CheckFile::Unreadable`] (logged), never "absent".
pub(crate) fn read_check(secrets_dir: &Path, kek: &[u8; KEK_SIZE]) -> CheckFile {
    let path = secrets_dir.join(KEK_CHECK_FILENAME);
    match fs::read(&path) {
        Ok(bytes) if verifies(kek, &bytes) => CheckFile::Verifies,
        Ok(_) => CheckFile::Fails,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => CheckFile::Absent,
        Err(e) => {
            tracing::error!(path = %path.display(), error = %e, "cannot read the KEK check value");
            CheckFile::Unreadable
        }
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
        if read_check(secrets_dir, kek) == CheckFile::Verifies {
            return Ok(());
        }
        return Err(e);
    }
    Ok(())
}

/// Every Local-scope entry worth classifying, as `(delegate dir name, path)`:
/// secret blobs (regular files named by a bs58 32-byte hash directly inside a
/// bs58 delegate directory) and each delegate's key registry (`.keys`).
/// `.snapshots/`, `users/`, tmp files and non-delegate root entries are not.
/// Returns the number of directories that could not be listed as well.
pub(crate) fn local_entries(secrets_dir: &Path) -> (Vec<(String, std::path::PathBuf)>, usize) {
    let mut out = Vec::new();
    let mut io_errors = 0;
    let delegates = match fs::read_dir(secrets_dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return (out, 0),
        Err(_) => return (out, 1),
    };
    for delegate in delegates {
        let Ok(delegate) = delegate else {
            io_errors += 1;
            continue;
        };
        let Some(delegate_name) = delegate.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if decode_bs58_32(&delegate_name).is_none() || !delegate.path().is_dir() {
            continue;
        }
        let Ok(files) = fs::read_dir(delegate.path()) else {
            io_errors += 1;
            continue;
        };
        for file in files {
            let Ok(file) = file else {
                io_errors += 1;
                continue;
            };
            let Some(name) = file.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            let is_blob = decode_bs58_32(&name).is_some();
            if (is_blob || name == KEY_REGISTRY_FILE) && file.path().is_file() {
                out.push((delegate_name.clone(), file.path()));
            }
        }
    }
    (out, io_errors)
}

/// The key registry's file name inside a scope directory (mirrors
/// `store::KEY_REGISTRY_FILE`).
pub(crate) const KEY_REGISTRY_FILE: &str = ".keys";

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
        assert_eq!(read_check(dir.path(), &kek), CheckFile::Absent);
        write_check(dir.path(), &kek).unwrap();
        assert_eq!(read_check(dir.path(), &kek), CheckFile::Verifies);
        assert_eq!(read_check(dir.path(), &[8u8; KEK_SIZE]), CheckFile::Fails);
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
    fn local_entries_are_blobs_and_registries_only() {
        let dir = tempfile::tempdir().unwrap();
        let delegate = bs58::encode([3u8; 32]).into_string();
        let secret = bs58::encode([4u8; 32]).into_string();
        let d = dir.path().join(&delegate);
        fs::create_dir_all(d.join(".snapshots").join(&secret)).unwrap();
        fs::create_dir_all(d.join("users").join(&secret)).unwrap();
        fs::write(d.join(format!("{secret}.tmp")), b"tmp").unwrap();
        fs::write(dir.path().join("node_kek"), b"kek").unwrap();
        fs::create_dir_all(dir.path().join("quarantine-x").join(&secret)).unwrap();
        assert!(local_entries(dir.path()).0.is_empty());
        fs::write(d.join(&secret), b"blob").unwrap();
        fs::write(d.join(KEY_REGISTRY_FILE), b"registry").unwrap();
        let mut names: Vec<_> = local_entries(dir.path())
            .0
            .into_iter()
            .map(|(dg, p)| (dg, p.file_name().unwrap().to_string_lossy().into_owned()))
            .collect();
        names.sort();
        assert_eq!(
            names,
            vec![
                (delegate.clone(), KEY_REGISTRY_FILE.to_string()),
                (delegate, secret)
            ]
        );
    }

    /// Every branch of the decision table, so startup, `kek-status` and
    /// `kek-reset` (which all call it) cannot drift apart.
    #[test]
    fn decide_covers_every_case() {
        use CheckAction::{Keep, Write};
        use KekCheckState::{Mismatch, Unverified, Verified};
        let c = |kek, legacy, undecryptable, io_errors| BlobCensus {
            kek,
            legacy,
            undecryptable,
            io_errors,
        };
        let cases = [
            (CheckFile::Verifies, c(0, 0, 9, 9), (Verified, Keep)),
            // fresh install
            (CheckFile::Absent, c(0, 0, 0, 0), (Verified, Write)),
            // upgrade, KEK proven
            (CheckFile::Absent, c(3, 2, 0, 0), (Verified, Write)),
            // legacy-only: nothing proves the KEK
            (CheckFile::Absent, c(0, 2, 0, 0), (Unverified, Keep)),
            // upgrade with the wrong KEK already in place
            (CheckFile::Absent, c(0, 0, 3, 0), (Mismatch, Keep)),
            // legacy blobs beside failing ones: those may predate the KEK
            (CheckFile::Absent, c(0, 2, 3, 0), (Unverified, Keep)),
            // mixed, no check to arbitrate
            (CheckFile::Absent, c(3, 0, 1, 0), (Unverified, Keep)),
            // unreadable entries never get a check recorded
            (CheckFile::Absent, c(3, 0, 0, 1), (Unverified, Keep)),
            // damaged check, KEK proven
            (CheckFile::Fails, c(3, 0, 0, 0), (Verified, Write)),
            // failing check, only legacy blobs: nothing to protect
            (CheckFile::Fails, c(0, 2, 0, 0), (Verified, Write)),
            // swapped KEK
            (CheckFile::Fails, c(0, 0, 3, 0), (Mismatch, Keep)),
            // failing check and a mix: protect the ones that fail
            (CheckFile::Fails, c(3, 0, 1, 0), (Mismatch, Keep)),
            (CheckFile::Fails, c(3, 0, 0, 1), (Unverified, Keep)),
            (CheckFile::Unreadable, c(3, 0, 0, 0), (Unverified, Keep)),
            (CheckFile::Unreadable, c(0, 0, 3, 0), (Mismatch, Keep)),
            (CheckFile::Unreadable, c(0, 1, 3, 0), (Unverified, Keep)),
        ];
        for (file, census, want) in cases {
            assert_eq!(decide(file, &census), want, "{file:?} {census:?}");
        }
    }
}
