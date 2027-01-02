//! Keeps two updates of one installed binary from overlapping.
//!
//! A manual `freenet update` can run while the service's own post-stop update
//! does. Both compare the release with the version they were compiled as, so
//! without this both install: the second one snapshots the new binary as the
//! old version, which breaks crash-loop rollback, and on Linux it used to write
//! a `/path/freenet (deleted)` path into the service unit.
//!
//! The lock excludes updaters that take it. Releases older than this module,
//! the install scripts and package managers do not, so the updater also checks
//! [`replaced_by_other`] right before it installs.

use freenet::stderr_line;
use std::fs::{File, OpenOptions, TryLockError};
use std::io;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use semver::Version;

use super::super::setup_wizard::{VERSION_PROBE_TIMEOUT, probe_binary_version_with_timeout};
use super::{normalized_parent, path_is_free, same_release_version};

/// What Linux appends to the `/proc/self/exe` target once the running binary
/// has been replaced or removed.
const DELETED_SUFFIX: &[u8] = b" (deleted)";

/// Held while a binary is being replaced; dropping it releases the lock.
#[must_use]
pub(crate) struct InstallLock {
    /// `None` when the lock file could not be used: see [`lock_install`].
    file: Option<File>,
}

impl Drop for InstallLock {
    /// Closing the file is not enough on Unix: a child that another thread has
    /// forked but that has not reached `exec` yet still shares the open file,
    /// and with it the lock. Unlocking releases it for both.
    fn drop(&mut self) {
        if let Some(file) = &self.file {
            // On failure, closing the file is what is left to do anyway.
            drop(file.unlock());
        }
    }
}

/// The lock file for updates of `binary`. It sits beside the binary, not in a
/// per-user directory, because `sudo freenet update` and the service's own
/// update run as different users and must meet at the same file.
pub(crate) fn install_lock_path(binary: &Path) -> Result<PathBuf> {
    let name = binary
        .file_name()
        .context("Binary path has no file name")?
        .to_string_lossy();
    Ok(normalized_parent(binary)?.join(format!(".{name}.update.lock")))
}

/// Take the update lock for `binary` without waiting. `None` means another
/// update of it is running.
///
/// A lock file that cannot be used (read-only directory, a filesystem without
/// locks) does not stop the update: a fault here must not keep a node on an old
/// release, and where the directory is not writable the install itself reports
/// that.
pub(crate) fn lock_install(binary: &Path) -> Option<InstallLock> {
    match try_lock_install(binary) {
        Ok(lock) => lock,
        Err(e) => {
            stderr_line!(
                "Warning: could not lock {} against a second update ({e:#}); continuing.",
                binary.display()
            );
            Some(InstallLock { file: None })
        }
    }
}

fn try_lock_install(binary: &Path) -> Result<Option<InstallLock>> {
    let path = install_lock_path(binary)?;
    let file = open_lock_file(&path).with_context(|| format!("opening {}", path.display()))?;
    match file.try_lock() {
        Ok(()) => Ok(Some(InstallLock { file: Some(file) })),
        Err(TryLockError::WouldBlock) => Ok(None),
        Err(TryLockError::Error(e)) => {
            Err(e).with_context(|| format!("locking {}", path.display()))
        }
    }
}

/// Open the lock file, creating it if needed. Root may be updating a binary in
/// a directory another user controls, so a symlink is never followed, and only
/// a file created here is handed to that user. The file is private to its
/// owner, so that other local users cannot hold the lock and block updates.
fn open_lock_file(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    match options.clone().create_new(true).open(path) {
        Ok(file) => {
            #[cfg(unix)]
            give_to_directory_owner(&file, path)?;
            Ok(file)
        }
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => options.open(path),
        Err(e) => Err(e),
    }
}

/// Without this, a lock file left by `sudo freenet update` could not be opened
/// by the later updates of the user who owns the install directory.
#[cfg(unix)]
fn give_to_directory_owner(file: &File, path: &Path) -> io::Result<()> {
    use std::os::unix::fs::MetadataExt;
    let Some(dir) = path.parent() else {
        return Ok(());
    };
    let owner = std::fs::metadata(dir)?;
    if file.metadata()?.uid() != owner.uid() {
        // Only root may do this. Anyone else keeps a file they can still lock.
        match std::os::unix::fs::fchown(file, Some(owner.uid()), Some(owner.gid())) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// The binary this process was started from, which is the one an update
/// replaces. Resolve it once, at the start: on Linux the answer changes when
/// another program replaces the file.
pub(super) fn resolve_install_target() -> Result<PathBuf> {
    let exe = std::env::current_exe().context("Failed to get current executable")?;
    refuse_deleted(&exe)?;
    Ok(exe)
}

/// Refuse a Linux path that names a replaced or removed binary. Installing to
/// it would create a stray file, and in a service unit it breaks startup.
pub(super) fn refuse_deleted(binary: &Path) -> Result<()> {
    anyhow::ensure!(
        !(cfg!(target_os = "linux") && is_deleted_path(binary)),
        "the running Freenet binary was replaced or removed ({}), probably by another update; \
         nothing was changed. Run `freenet update` again.",
        binary.display()
    );
    Ok(())
}

fn is_deleted_path(path: &Path) -> bool {
    path.as_os_str()
        .as_encoded_bytes()
        .ends_with(DELETED_SUFFIX)
}

/// Why `binary` must not be replaced by this process, if it is no longer the
/// `running` version this process was started from: another program installed
/// something else meanwhile. Compares the version the file on disk reports, as
/// the one compiled in cannot change. A file that reports none is left to the
/// install, which may be what repairs it.
pub(super) fn replaced_by_other(binary: &Path, running: &Version) -> Option<String> {
    if path_is_free(binary) {
        return Some(format!(
            "{} was removed while this update was running; nothing was installed.",
            binary.display()
        ));
    }
    let on_disk = probe_binary_version_with_timeout(binary, VERSION_PROBE_TIMEOUT)?;
    (!same_release_version(&on_disk, running)).then(|| {
        format!(
            "{} was changed from {running} to {on_disk} by another update while this one was \
             running; nothing more was installed.",
            binary.display()
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_trailing_deleted_marker_names_a_replaced_binary() {
        for (path, deleted) in [
            ("/usr/local/bin/freenet (deleted)", true),
            ("/home/a b/freenet (deleted)", true),
            ("/usr/local/bin/freenet", false),
            ("/opt/x (deleted)/freenet", false),
            ("/opt/freenet (deleted).bak", false),
            ("/opt/freenet(deleted)", false),
            ("", false),
        ] {
            assert_eq!(is_deleted_path(Path::new(path)), deleted, "{path}");
            assert_eq!(
                refuse_deleted(Path::new(path)).is_err(),
                deleted && cfg!(target_os = "linux"),
                "{path}"
            );
        }
    }

    #[test]
    fn a_second_update_of_the_same_binary_finds_the_lock_held() {
        let dir = tempfile::tempdir().unwrap();
        let binary = dir.path().join("freenet");
        let first = lock_install(&binary).expect("the first update gets the lock");
        assert!(first.file.is_some(), "the lock must be real");
        assert!(lock_install(&binary).is_none(), "held by the first update");
        assert!(
            lock_install(&dir.path().join("other")).is_some(),
            "another binary has its own lock"
        );
        drop(first);
        let again = lock_install(&binary).expect("released by the first update");
        assert!(again.file.is_some());
    }

    #[test]
    fn an_unusable_lock_file_does_not_stop_the_update() {
        let dir = tempfile::tempdir().unwrap();
        let binary = dir.path().join("missing-dir").join("freenet");
        let lock = lock_install(&binary).expect("must continue without a lock");
        assert!(lock.file.is_none());
    }

    #[cfg(unix)]
    #[test]
    fn the_lock_file_is_private_and_never_a_followed_symlink() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let binary = dir.path().join("freenet");
        drop(lock_install(&binary));
        let path = install_lock_path(&binary).unwrap();
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o077, 0, "other users must not be able to lock it");

        std::fs::remove_file(&path).unwrap();
        let victim = dir.path().join("victim");
        std::os::unix::fs::symlink(&victim, &path).unwrap();
        let lock = lock_install(&binary).expect("must continue without a lock");
        assert!(lock.file.is_none());
        assert!(!victim.exists(), "the symlink was followed");
    }
}
