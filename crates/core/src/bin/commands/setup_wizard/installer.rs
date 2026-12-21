//! Background installation logic for the Freenet setup wizard.
//!
//! Runs on a background thread and reports progress via a callback.
//! Each step is independent: failures in optional steps (like downloading
//! fdev) don't block the installation.

use anyhow::{Context, Result};
use std::ffi::OsStr;
use std::io::Read as _;
use std::path::{Component, Path};

#[cfg(target_os = "windows")]
use super::detection::get_install_dir;
#[cfg(target_os = "windows")]
use crate::commands::service::DASHBOARD_URL;
use crate::commands::update;

const FDEV_ASSET_NAME: &str = "fdev-x86_64-pc-windows-msvc.zip";
const FDEV_BINARY_NAME: &str = "fdev.exe";
// The same asset names the updater looks the manifest and its hybrid
// signature set up by (#6564).
const CHECKSUMS_MANIFEST_NAME: &str = update::MANIFEST_ASSET;
const CHECKSUMS_SIGNATURE_NAME: &str = update::SIGSET_ASSET;
const RELEASE_DOWNLOAD_BASE_URL: &str = "https://github.com/freenet/freenet-core/releases/download";
const MAX_ZIP_ENTRIES: usize = 1024;

/// Progress updates sent from the installer thread to the UI.
#[cfg(target_os = "windows")]
#[derive(Debug, Clone)]
pub enum InstallProgress {
    StoppingExisting,
    CopyingBinary,
    DownloadingFdev,
    // The reason is never read: the wizard shows "skipped" without it. Kept
    // for `Debug` output; showing or logging it would be a behaviour change.
    FdevSkipped(#[allow(dead_code)] String),
    AddingToPath,
    InstallingService,
    LaunchingService,
    OpeningDashboard,
    Complete,
    Error(String),
}

/// Run the full installation, reporting progress via the callback.
///
/// Steps:
/// 1. Stop any running Freenet service
/// 2. Copy freenet.exe to install directory
/// 3. Download fdev.exe (optional, non-blocking on failure)
/// 4. Add install directory to user PATH
/// 5. Install service (Task Scheduler)
/// 6. Start service (launches run-wrapper + tray icon)
/// 7. Open dashboard in browser
#[cfg(target_os = "windows")]
pub fn run_install(progress: impl Fn(InstallProgress) + Send) -> Result<()> {
    let install_dir =
        get_install_dir().context("Could not determine install directory (%LOCALAPPDATA%)")?;

    let current_exe =
        std::env::current_exe().context("Could not determine current executable path")?;

    let installed_exe = install_dir.join("freenet.exe");

    // Step 1: Stop existing service if running.
    //
    // Stop it in-process rather than shelling out to the already-installed
    // `freenet.exe service stop`. Older installed versions implement that
    // subcommand as a blanket `taskkill /im freenet.exe`, which also matches
    // this GUI installer (it is likewise named `freenet.exe`) and kills it
    // mid-install (issue #4205). Running the stop here uses this binary's
    // command-line-targeted logic and excludes the current process, so it is
    // unaffected by whatever version is already installed.
    progress(InstallProgress::StoppingExisting);
    if installed_exe.exists() {
        crate::commands::service::kill_freenet_service_processes();
        std::thread::sleep(std::time::Duration::from_secs(2));
    }

    // Step 2: Copy binary to install directory
    progress(InstallProgress::CopyingBinary);
    std::fs::create_dir_all(&install_dir)
        .with_context(|| format!("Failed to create directory: {}", install_dir.display()))?;
    std::fs::copy(&current_exe, &installed_exe)
        .with_context(|| format!("Failed to copy binary to {}", installed_exe.display()))?;

    // Step 3: Download fdev.exe (optional)
    progress(InstallProgress::DownloadingFdev);
    match download_fdev(&install_dir) {
        Ok(()) => {}
        Err(e) => {
            progress(InstallProgress::FdevSkipped(format!("{e:#}")));
        }
    }

    // Step 4: Add to user PATH
    progress(InstallProgress::AddingToPath);
    if let Err(e) = add_to_user_path(&install_dir) {
        // Non-fatal: warn but continue
        eprintln!("Warning: could not add to PATH: {e:#}");
    }

    // Step 5: Install service
    progress(InstallProgress::InstallingService);
    let output = std::process::Command::new(&installed_exe)
        .args(["service", "install"])
        .output()
        .context("Failed to run freenet service install")?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let detail = if stderr.trim().is_empty() {
            format!("exit code {}", output.status.code().unwrap_or(-1))
        } else {
            stderr.trim().to_string()
        };
        return Err(anyhow::anyhow!("Service installation failed: {detail}"));
    }

    // Step 6: Start service
    //
    // Use Stdio::null() + .status() instead of .output() to prevent Windows
    // handle inheritance. With .output(), the installer creates pipes that get
    // inherited by the detached wrapper process (via CreateProcess's default
    // bInheritHandles=TRUE). The wrapper runs forever, so the pipe handles
    // never close, and .output() blocks indefinitely waiting for EOF.
    progress(InstallProgress::LaunchingService);
    let status = std::process::Command::new(&installed_exe)
        .args(["service", "start"])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .context("Failed to start freenet service")?;
    if !status.success() {
        return Err(anyhow::anyhow!(
            "Service failed to start (exit code {}). Try running 'freenet service start' manually.",
            status.code().unwrap_or(-1)
        ));
    }

    // Brief wait for the node to initialize before opening the dashboard
    std::thread::sleep(std::time::Duration::from_secs(3));

    // Step 7: Open dashboard
    progress(InstallProgress::OpeningDashboard);
    crate::commands::open_url_in_browser(DASHBOARD_URL);

    progress(InstallProgress::Complete);
    Ok(())
}

/// Download and verify `fdev.exe` from the GitHub release matching the current
/// package version.
///
/// Fails closed if `SHA256SUMS.txt` or `SHA256SUMS.txt.sigset` is missing, if
/// the hybrid manifest signature does not verify against a baked-in key set,
/// if `fdev-x86_64-pc-windows-msvc.zip` is absent or ambiguous in the manifest,
/// or if the downloaded archive's SHA-256 digest does not match.
#[cfg_attr(not(target_os = "windows"), allow(dead_code))]
fn download_fdev(install_dir: &Path) -> Result<()> {
    let version = env!("CARGO_PKG_VERSION");
    let base_url = format!("{RELEASE_DOWNLOAD_BASE_URL}/v{version}");
    download_fdev_blocking(
        install_dir,
        &base_url,
        update::MAX_ARCHIVE_BYTES,
        update::MAX_ARCHIVE_BYTES,
    )
}

/// Synchronous bridge around [`download_fdev_from_base_url`] for the setup
/// wizard's background OS thread.
///
/// If called when a Tokio runtime is already active on the current thread,
/// runs the single-threaded runtime on a dedicated OS thread to avoid panicking
/// with nested `block_on`.
fn download_fdev_blocking(
    install_dir: &Path,
    base_url: &str,
    max_archive_bytes: u64,
    max_extracted_bytes: u64,
) -> Result<()> {
    let run_once = move |install_dir: &Path, base_url: &str| -> Result<()> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .context("Failed to create async runtime for fdev download")?;
        rt.block_on(download_fdev_from_base_url(
            install_dir,
            base_url,
            max_archive_bytes,
            max_extracted_bytes,
        ))
    };

    if tokio::runtime::Handle::try_current().is_ok() {
        let install_dir = install_dir.to_path_buf();
        let base_url = base_url.to_string();
        std::thread::spawn(move || run_once(&install_dir, &base_url))
            .join()
            .map_err(|_| anyhow::anyhow!("fdev download worker thread panicked"))?
    } else {
        run_once(install_dir, base_url)
    }
}

/// Fetch, authenticate, verify, and atomically install `fdev.exe` from a
/// release base URL serving `SHA256SUMS.txt`, `SHA256SUMS.txt.sigset`, and
/// `fdev-x86_64-pc-windows-msvc.zip`.
///
/// Reuses the updater's hardened HTTP downloaders (OS root trust, redirect
/// policy, timeouts, and streaming caps), hybrid manifest signature check,
/// fail-closed checksum lookup, SHA-256 verification, and atomic binary
/// replacement. Never installs or modifies `fdev.exe` on any error path.
async fn download_fdev_from_base_url(
    install_dir: &Path,
    base_url: &str,
    max_archive_bytes: u64,
    max_extracted_bytes: u64,
) -> Result<()> {
    download_fdev_from_base_url_in(
        install_dir,
        None,
        base_url,
        max_archive_bytes,
        max_extracted_bytes,
    )
    .await
}

async fn download_fdev_from_base_url_in(
    install_dir: &Path,
    staging_parent: Option<&Path>,
    base_url: &str,
    max_archive_bytes: u64,
    max_extracted_bytes: u64,
) -> Result<()> {
    let base = base_url.trim_end_matches('/');
    let manifest_url = format!("{base}/{CHECKSUMS_MANIFEST_NAME}");
    let signature_url = format!("{base}/{CHECKSUMS_SIGNATURE_NAME}");
    let archive_url = format!("{base}/{FDEV_ASSET_NAME}");

    // 1. Fetch and authenticate the checksum manifest before downloading the
    //    archive so unsigned, tampered, or incomplete releases fail fast.
    let manifest_bytes = update::download_bytes(&manifest_url)
        .await
        .context("Failed to download SHA256SUMS.txt")?;
    let signature_bytes = update::download_optional_bytes(&signature_url)
        .await
        .with_context(|| format!("Failed to download {CHECKSUMS_SIGNATURE_NAME}"))?;
    update::verify_release_manifest_signature(&manifest_bytes, signature_bytes.as_deref(), true)?;

    // 2. Parse the authenticated manifest bytes and look up the fdev archive
    //    entry fail-closed (missing or duplicate entries are rejected).
    let manifest_text =
        std::str::from_utf8(&manifest_bytes).context("SHA256SUMS.txt is not valid UTF-8")?;
    let checksums = update::Checksums::parse(manifest_text);
    let expected_hash = update::required_checksum(Some(&checksums), FDEV_ASSET_NAME)?;

    // 3. Stage the download and extracted binary in system temp (matching
    //    `update.rs`) so an interrupted wizard or transient AV lock never
    //    strands staging directories inside `%LOCALAPPDATA%\Freenet\bin`.
    //    `update::replace_binary` performs its own same-directory temp write,
    //    sync, and atomic rename inside `install_dir`.
    let staging_dir = match staging_parent {
        Some(parent) => tempfile::Builder::new()
            .prefix("freenet-fdev-staging-")
            .tempdir_in(parent)
            .with_context(|| {
                format!("Failed to create staging directory in {}", parent.display())
            })?,
        None => tempfile::Builder::new()
            .prefix("freenet-fdev-staging-")
            .tempdir()
            .context("Failed to create temporary staging directory")?,
    };
    let zip_path = staging_dir.path().join(FDEV_ASSET_NAME);

    update::download_file_capped(&archive_url, &zip_path, max_archive_bytes)
        .await
        .context("Failed to download fdev archive")?;

    // 4. Verify the downloaded archive's SHA-256 digest before opening the zip.
    update::verify_checksum(&zip_path, expected_hash)?;

    // 5. Extract `fdev.exe` with Zip Slip, symlink, duplicate, and size-cap
    //    enforcement into the staging directory, then replace atomically.
    let staged_exe = staging_dir.path().join(FDEV_BINARY_NAME);
    extract_fdev_from_zip(&zip_path, &staged_exe, max_extracted_bytes)?;

    let dest = install_dir.join(FDEV_BINARY_NAME);
    update::replace_binary(&staged_exe, &dest).context("Failed to install verified fdev.exe")?;

    Ok(())
}

/// Reject zip entry names containing path traversal, absolute prefixes, drive
/// letters, or NUL bytes across both Unix and Windows path conventions.
fn validate_zip_entry_name(raw_name: &str) -> Result<()> {
    if raw_name.is_empty()
        || raw_name.contains('\0')
        || raw_name.starts_with('/')
        || raw_name.starts_with('\\')
    {
        anyhow::bail!("Security error: zip archive contains unsafe entry path '{raw_name}'");
    }
    for segment in raw_name.split(['/', '\\']) {
        if segment == ".." || segment.contains(':') {
            anyhow::bail!("Security error: zip archive contains unsafe entry path '{raw_name}'");
        }
    }
    Ok(())
}

/// Safely extract the single root-level `fdev.exe` regular file from `zip_path`
/// to `staged_exe_path`, bounding the decompressed byte count to
/// `max_extracted_bytes`.
fn extract_fdev_from_zip(
    zip_path: &Path,
    staged_exe_path: &Path,
    max_extracted_bytes: u64,
) -> Result<()> {
    let zip_file = std::fs::File::open(zip_path).context("Failed to open downloaded fdev zip")?;
    let mut archive = zip::ZipArchive::new(zip_file).context("Failed to read fdev zip")?;

    if archive.len() > MAX_ZIP_ENTRIES {
        anyhow::bail!(
            "Security error: zip archive has {} entries, exceeding the {MAX_ZIP_ENTRIES}-entry limit",
            archive.len()
        );
    }

    let mut fdev_index: Option<usize> = None;

    for i in 0..archive.len() {
        let entry = archive.by_index(i).context("Failed to read zip entry")?;
        let raw_name = entry.name().context("Failed to decode zip entry name")?;
        validate_zip_entry_name(&raw_name)?;
        let Some(enclosed) = entry.enclosed_name() else {
            anyhow::bail!("Security error: zip archive contains unsafe entry path '{raw_name}'");
        };
        if entry.is_symlink() {
            anyhow::bail!("Security error: zip archive contains symlink entry '{raw_name}'");
        }

        let mut components = enclosed
            .components()
            .filter(|c| !matches!(c, Component::CurDir));
        let is_root_fdev = match (components.next(), components.next()) {
            (Some(Component::Normal(name)), None) => {
                if name == OsStr::new(FDEV_BINARY_NAME) {
                    true
                } else if name
                    .to_string_lossy()
                    .eq_ignore_ascii_case(FDEV_BINARY_NAME)
                {
                    anyhow::bail!(
                        "Security error: zip archive contains unexpected case variant '{raw_name}'"
                    );
                } else {
                    false
                }
            }
            _ => false,
        };

        if is_root_fdev {
            if entry.is_dir() {
                anyhow::bail!("Security error: zip entry '{FDEV_BINARY_NAME}' is a directory");
            }
            if let Some(mode) = entry.unix_mode() {
                let file_type = mode & 0o170_000;
                if file_type != 0 && file_type != 0o100_000 {
                    anyhow::bail!(
                        "Security error: zip entry '{raw_name}' is not a regular file (mode 0o{mode:o})"
                    );
                }
            }
            if fdev_index.replace(i).is_some() {
                anyhow::bail!(
                    "Security error: zip archive contains multiple '{FDEV_BINARY_NAME}' entries"
                );
            }
        }
    }

    let index = fdev_index
        .ok_or_else(|| anyhow::anyhow!("{FDEV_BINARY_NAME} not found in fdev zip archive"))?;

    let entry = archive
        .by_index(index)
        .context("Failed to open fdev.exe entry in zip")?;
    if entry.size() > max_extracted_bytes {
        anyhow::bail!(
            "Extracted {FDEV_BINARY_NAME} advertises {} bytes, exceeding the {max_extracted_bytes}-byte cap",
            entry.size()
        );
    }

    let mut limited = entry.take(max_extracted_bytes.saturating_add(1));
    let mut out = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(staged_exe_path)
        .context("Failed to create staged fdev.exe")?;
    let copied = std::io::copy(&mut limited, &mut out)
        .context("Failed to extract fdev.exe from zip archive")?;
    if copied > max_extracted_bytes {
        anyhow::bail!("Extracted {FDEV_BINARY_NAME} exceeds the {max_extracted_bytes}-byte cap");
    }
    if copied == 0 {
        anyhow::bail!("Extracted {FDEV_BINARY_NAME} is empty");
    }
    out.sync_all().context("Failed to sync staged fdev.exe")?;
    Ok(())
}

/// Add a directory to the user's PATH environment variable via the registry.
/// Preserves the existing registry value type (REG_EXPAND_SZ) to avoid
/// breaking PATH entries that use `%VARIABLE%` expansion.
///
/// Leaves PATH untouched and returns the error if the current value cannot
/// be read for any reason other than it not existing (#6885).
///
/// Only the first-install wizard (`run_install`) calls this, and it treats an
/// error as non-fatal. The in-place upgrade and `freenet update` never touch
/// PATH.
#[cfg(target_os = "windows")]
fn add_to_user_path(dir: &Path) -> Result<()> {
    #[rustfmt::skip] // CI and local rustfmt disagree on ordering
    use winreg::{RegKey, enums::*};

    let hkcu = RegKey::predef(HKEY_CURRENT_USER);
    let env = hkcu.open_subkey_with_flags("Environment", KEY_READ | KEY_WRITE)?;

    // Read as raw value to preserve REG_EXPAND_SZ type. A missing value means
    // the user has no PATH yet; a new one is created as REG_EXPAND_SZ.
    let existing = registry_value_if_set(env.get_raw_value("Path"))
        .context("Could not read the user PATH from the registry; leaving it unchanged")?;
    let (current_bytes, vtype) = match existing {
        Some(val) => (val.bytes.into_owned(), val.vtype),
        None => (Vec::new(), REG_EXPAND_SZ),
    };

    let Some(new_bytes) = user_path_with_dir(&current_bytes, &dir.to_string_lossy()) else {
        return Ok(());
    };

    env.set_raw_value(
        "Path",
        &winreg::RegValue {
            bytes: std::borrow::Cow::Owned(new_bytes),
            vtype, // preserve original type
        },
    )?;

    // Broadcast WM_SETTINGCHANGE so running Explorer picks up the change
    broadcast_environment_change();

    Ok(())
}

/// Treat a registry read that failed because the value does not exist as
/// "not set", and pass every other error through.
///
/// Only `NotFound` says the user has no `Path`. Access denied or a transient
/// registry error says nothing about its contents, and writing back after one
/// would replace the user's whole PATH with the Freenet directory (#6885).
#[cfg_attr(not(target_os = "windows"), allow(dead_code))]
fn registry_value_if_set<T>(read: std::io::Result<T>) -> std::io::Result<Option<T>> {
    match read {
        Ok(value) => Ok(Some(value)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

/// Return the new raw value for a user `Path` whose current raw value is
/// `current` (UTF-16LE, as stored in the registry), with `dir` appended as a
/// new entry, or `None` if `dir` is already one of its entries.
#[cfg_attr(not(target_os = "windows"), allow(dead_code))]
fn user_path_with_dir(current: &[u8], dir: &str) -> Option<Vec<u8>> {
    // Decode the wide string from the registry
    let current_path = String::from_utf16_lossy(
        &current
            .as_chunks::<2>()
            .0
            .iter()
            .map(|c| u16::from_le_bytes(*c))
            .collect::<Vec<u16>>(),
    )
    .trim_end_matches('\0')
    .to_string();

    // Check if already in PATH: compare individual entries, not substrings
    let already_present = current_path
        .split(';')
        .any(|entry| entry.trim().eq_ignore_ascii_case(dir));

    if already_present {
        return None;
    }

    // Append to PATH
    let new_path = if current_path.is_empty() {
        dir.to_string()
    } else {
        format!("{current_path};{dir}")
    };

    // Encode back, preserving the original value type at the call site
    // (typically REG_EXPAND_SZ)
    let mut new_bytes: Vec<u8> = new_path
        .encode_utf16()
        .chain(Some(0)) // null terminator
        .flat_map(|c| c.to_le_bytes())
        .collect();
    // Ensure double-null termination for REG_EXPAND_SZ
    new_bytes.extend_from_slice(&[0, 0]);
    Some(new_bytes)
}

/// Broadcast WM_SETTINGCHANGE so other processes pick up the PATH change.
#[cfg(target_os = "windows")]
fn broadcast_environment_change() {
    use std::os::windows::ffi::OsStrExt;

    let environment: Vec<u16> = OsStr::new("Environment")
        .encode_wide()
        .chain(Some(0))
        .collect();

    // SAFETY: `environment` is a NUL-terminated UTF-16 string that outlives
    // the call, and the result pointer may be null.
    unsafe {
        winapi::um::winuser::SendMessageTimeoutW(
            winapi::um::winuser::HWND_BROADCAST,
            winapi::um::winuser::WM_SETTINGCHANGE,
            0,
            environment.as_ptr() as isize,
            winapi::um::winuser::SMTO_ABORTIFHUNG,
            5000,
            std::ptr::null_mut(),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::update::test_signing::{self, TestSigner};
    use httptest::{Expectation, Server, matchers::*, responders::*};
    use sha2::{Digest as _, Sha256};
    use std::io::Write as _;

    /// A throwaway hybrid signer and the key sets that trust it.
    fn test_keypair(
        seed: u8,
    ) -> (
        TestSigner,
        Vec<(
            crate::commands::update::release_keys_for_tests::TrustedKeyset,
            freenet_crypto::VerifyingKeySet,
        )>,
    ) {
        let signing = TestSigner::new(seed);
        let keysets = test_signing::release_only(&signing);
        (signing, keysets)
    }

    fn sha256_hex(bytes: &[u8]) -> String {
        let digest = Sha256::digest(bytes);
        digest.iter().fold(String::with_capacity(64), |mut s, b| {
            use std::fmt::Write as _;
            write!(s, "{b:02x}").expect("writing to String is infallible");
            s
        })
    }

    fn build_zip(entries: &[(&str, &[u8])]) -> Vec<u8> {
        let mut cursor = std::io::Cursor::new(Vec::new());
        {
            let mut writer = zip::ZipWriter::new(&mut cursor);
            let options = zip::write::SimpleFileOptions::default()
                .compression_method(zip::CompressionMethod::Deflated);
            for (name, data) in entries {
                writer.start_file(*name, options).expect("start zip entry");
                writer.write_all(data).expect("write zip entry");
            }
            writer.finish().expect("finish zip");
        }
        cursor.into_inner()
    }

    fn signed_manifest_for(signing: &TestSigner, archive_bytes: &[u8]) -> (Vec<u8>, Vec<u8>) {
        let manifest = format!("{}  {FDEV_ASSET_NAME}\n", sha256_hex(archive_bytes)).into_bytes();
        let sig = signing.sign(&manifest);
        (manifest, sig)
    }

    fn list_dir_entries(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .expect("read install_dir")
            .map(|entry| {
                entry
                    .expect("dir entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .collect();
        names.sort();
        names
    }

    #[tokio::test]
    async fn download_fdev_installs_verified_binary_and_cleans_staging() {
        let (signing, pubkey) = test_keypair(0x11);
        let fdev_payload = b"MZ-verified-fdev-binary-payload";
        let zip_bytes = build_zip(&[(FDEV_BINARY_NAME, fdev_payload)]);
        let (manifest, sig) = signed_manifest_for(&signing, &zip_bytes);

        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/v0.2.171/SHA256SUMS.txt"))
                .respond_with(status_code(200).body(manifest)),
        );
        server.expect(
            Expectation::matching(request::method_path(
                "GET",
                "/v0.2.171/SHA256SUMS.txt.sigset",
            ))
            .respond_with(status_code(200).body(sig)),
        );
        server.expect(
            Expectation::matching(request::method_path(
                "GET",
                format!("/v0.2.171/{FDEV_ASSET_NAME}"),
            ))
            .respond_with(status_code(200).body(zip_bytes)),
        );

        let install_dir = tempfile::tempdir().expect("temp install dir");
        let staging_root = tempfile::tempdir().expect("temp staging root");
        update::with_test_release_keysets(
            pubkey.clone(),
            download_fdev_from_base_url_in(
                install_dir.path(),
                Some(staging_root.path()),
                &server.url_str("/v0.2.171"),
                update::MAX_ARCHIVE_BYTES,
                update::MAX_ARCHIVE_BYTES,
            ),
        )
        .await
        .expect("verified fdev download must succeed");

        assert_eq!(
            std::fs::read(install_dir.path().join(FDEV_BINARY_NAME)).expect("read installed fdev"),
            fdev_payload
        );
        assert_eq!(
            list_dir_entries(install_dir.path()),
            vec![FDEV_BINARY_NAME.to_string()],
            "no zip or staging files may remain in install_dir"
        );
        assert!(
            list_dir_entries(staging_root.path()).is_empty(),
            "staging directory must be cleaned up after install"
        );
    }

    #[tokio::test]
    async fn download_fdev_replaces_existing_binary_atomically() {
        let (signing, pubkey) = test_keypair(0x12);
        let new_payload = b"MZ-new-fdev-v2";
        let zip_bytes = build_zip(&[(FDEV_BINARY_NAME, new_payload)]);
        let (manifest, sig) = signed_manifest_for(&signing, &zip_bytes);

        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/v0.2.171/SHA256SUMS.txt"))
                .respond_with(status_code(200).body(manifest)),
        );
        server.expect(
            Expectation::matching(request::method_path(
                "GET",
                "/v0.2.171/SHA256SUMS.txt.sigset",
            ))
            .respond_with(status_code(200).body(sig)),
        );
        server.expect(
            Expectation::matching(request::method_path(
                "GET",
                format!("/v0.2.171/{FDEV_ASSET_NAME}"),
            ))
            .respond_with(status_code(200).body(zip_bytes)),
        );

        let install_dir = tempfile::tempdir().expect("temp install dir");
        std::fs::write(install_dir.path().join(FDEV_BINARY_NAME), b"MZ-old-fdev-v1")
            .expect("seed existing fdev");

        update::with_test_release_keysets(
            pubkey.clone(),
            download_fdev_from_base_url(
                install_dir.path(),
                &server.url_str("/v0.2.171"),
                update::MAX_ARCHIVE_BYTES,
                update::MAX_ARCHIVE_BYTES,
            ),
        )
        .await
        .expect("replacing existing fdev must succeed");

        assert_eq!(
            std::fs::read(install_dir.path().join(FDEV_BINARY_NAME)).expect("read updated fdev"),
            new_payload
        );
        assert_eq!(
            list_dir_entries(install_dir.path()),
            vec![FDEV_BINARY_NAME.to_string()],
            "no backup or staging files may remain after atomic replace"
        );
    }

    #[tokio::test]
    async fn download_fdev_fails_closed_when_signature_is_missing() {
        let (signing, pubkey) = test_keypair(0x22);
        let zip_bytes = build_zip(&[(FDEV_BINARY_NAME, b"MZ-fdev")]);
        let (manifest, _sig) = signed_manifest_for(&signing, &zip_bytes);
        // The legacy raw-Ed25519 `.sig` (what every release before #6564
        // published) is served and valid, and must not stand in for the set.
        let legacy_sig = {
            use ed25519_dalek::Signer as _;
            ed25519_dalek::SigningKey::from_bytes(&[0x22; 32])
                .sign(&manifest)
                .to_bytes()
                .to_vec()
        };

        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/v0.2.171/SHA256SUMS.txt"))
                .respond_with(status_code(200).body(manifest)),
        );
        server.expect(
            Expectation::matching(request::method_path(
                "GET",
                "/v0.2.171/SHA256SUMS.txt.sigset",
            ))
            .respond_with(status_code(404)),
        );
        server.expect(
            Expectation::matching(request::method_path("GET", "/v0.2.171/SHA256SUMS.txt.sig"))
                .times(0..)
                .respond_with(status_code(200).body(legacy_sig)),
        );
        // Archive endpoint intentionally has no expectation: download must abort
        // before requesting the archive.

        let install_dir = tempfile::tempdir().expect("temp install dir");
        let err = update::with_test_release_keysets(
            pubkey.clone(),
            download_fdev_from_base_url(
                install_dir.path(),
                &server.url_str("/v0.2.171"),
                update::MAX_ARCHIVE_BYTES,
                update::MAX_ARCHIVE_BYTES,
            ),
        )
        .await
        .expect_err("missing signature must fail closed");

        let msg = format!("{err:#}");
        assert!(
            msg.contains("SHA256SUMS.txt.sigset"),
            "error should mention missing signature, got: {msg}"
        );
        assert!(
            list_dir_entries(install_dir.path()).is_empty(),
            "nothing may be written to install_dir when signature is missing"
        );
    }

    #[tokio::test]
    async fn download_fdev_fails_closed_when_signature_is_forged_or_malformed() {
        let (good_signing, pubkey) = test_keypair(0x31);
        let (attacker_signing, _attacker_pubkey) = test_keypair(0x32);
        let zip_bytes = build_zip(&[(FDEV_BINARY_NAME, b"MZ-fdev")]);
        let (manifest, forged_sig) = signed_manifest_for(&attacker_signing, &zip_bytes);

        // Case 1: valid 64-byte signature from wrong key.
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/v0.2.171/SHA256SUMS.txt"))
                .respond_with(status_code(200).body(manifest.clone())),
        );
        server.expect(
            Expectation::matching(request::method_path(
                "GET",
                "/v0.2.171/SHA256SUMS.txt.sigset",
            ))
            .respond_with(status_code(200).body(forged_sig)),
        );

        let install_dir = tempfile::tempdir().expect("temp install dir");
        let err = update::with_test_release_keysets(
            pubkey.clone(),
            download_fdev_from_base_url(
                install_dir.path(),
                &server.url_str("/v0.2.171"),
                update::MAX_ARCHIVE_BYTES,
                update::MAX_ARCHIVE_BYTES,
            ),
        )
        .await
        .expect_err("forged signature must fail closed");

        let msg = format!("{err:#}");
        assert!(
            msg.contains("signature verification failed"),
            "error should mention signature verification failure, got: {msg}"
        );
        assert!(list_dir_entries(install_dir.path()).is_empty());

        // Case 2: truncated / wrong-length signature.
        let server_bad_len = Server::run();
        server_bad_len.expect(
            Expectation::matching(request::method_path("GET", "/v0.2.171/SHA256SUMS.txt"))
                .respond_with(status_code(200).body(manifest)),
        );
        server_bad_len.expect(
            Expectation::matching(request::method_path(
                "GET",
                "/v0.2.171/SHA256SUMS.txt.sigset",
            ))
            .respond_with(status_code(200).body({
                // A genuine signature set from the trusted signer, cut short.
                let (_, full) = signed_manifest_for(&good_signing, &zip_bytes);
                full[..full.len() / 2].to_vec()
            })),
        );

        let err = update::with_test_release_keysets(
            pubkey.clone(),
            download_fdev_from_base_url(
                install_dir.path(),
                &server_bad_len.url_str("/v0.2.171"),
                update::MAX_ARCHIVE_BYTES,
                update::MAX_ARCHIVE_BYTES,
            ),
        )
        .await
        .expect_err("truncated signature must fail closed");
        assert!(
            format!("{err:#}").contains("is not a valid signature set"),
            "error should say the signature set is malformed, got: {err:#}"
        );
        assert!(list_dir_entries(install_dir.path()).is_empty());

        // Case 3: manifest signed by trusted key, then 1 byte tampered.
        let (mut tampered_manifest, valid_sig) = signed_manifest_for(&good_signing, &zip_bytes);
        tampered_manifest[0] = if tampered_manifest[0] == b'0' {
            b'1'
        } else {
            b'0'
        };
        let server_tampered = Server::run();
        server_tampered.expect(
            Expectation::matching(request::method_path("GET", "/v0.2.171/SHA256SUMS.txt"))
                .respond_with(status_code(200).body(tampered_manifest)),
        );
        server_tampered.expect(
            Expectation::matching(request::method_path(
                "GET",
                "/v0.2.171/SHA256SUMS.txt.sigset",
            ))
            .respond_with(status_code(200).body(valid_sig)),
        );

        let err = update::with_test_release_keysets(
            pubkey.clone(),
            download_fdev_from_base_url(
                install_dir.path(),
                &server_tampered.url_str("/v0.2.171"),
                update::MAX_ARCHIVE_BYTES,
                update::MAX_ARCHIVE_BYTES,
            ),
        )
        .await
        .expect_err("tampered manifest must fail closed");
        assert!(
            format!("{err:#}").contains("signature verification failed"),
            "error should mention signature verification failure, got: {err:#}"
        );
        assert!(list_dir_entries(install_dir.path()).is_empty());
    }

    #[tokio::test]
    async fn download_fdev_uses_baked_in_release_pubkey_by_default() {
        // Without `with_test_release_keysets`, `verify_release_manifest_signature`
        // verifies against the baked-in key sets, so a manifest signed by a
        // random key set must be rejected.
        let (random_signing, _random_pubkey) = test_keypair(0x39);
        let zip_bytes = build_zip(&[(FDEV_BINARY_NAME, b"MZ-fdev")]);
        let (manifest, sig) = signed_manifest_for(&random_signing, &zip_bytes);

        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/v0.2.171/SHA256SUMS.txt"))
                .respond_with(status_code(200).body(manifest)),
        );
        server.expect(
            Expectation::matching(request::method_path(
                "GET",
                "/v0.2.171/SHA256SUMS.txt.sigset",
            ))
            .respond_with(status_code(200).body(sig)),
        );

        let install_dir = tempfile::tempdir().expect("temp install dir");
        let err = download_fdev_from_base_url(
            install_dir.path(),
            &server.url_str("/v0.2.171"),
            update::MAX_ARCHIVE_BYTES,
            update::MAX_ARCHIVE_BYTES,
        )
        .await
        .expect_err("signature from non-release key must fail against baked-in key");

        assert!(
            format!("{err:#}").contains("signature verification failed"),
            "unexpected error: {err:#}"
        );
        assert!(list_dir_entries(install_dir.path()).is_empty());
    }

    #[tokio::test]
    async fn download_fdev_fails_closed_when_manifest_entry_is_missing_or_ambiguous() {
        let (signing, pubkey) = test_keypair(0x41);

        // Case 1: signed manifest omits fdev-x86_64-pc-windows-msvc.zip.
        let missing_manifest = format!(
            "{}  freenet-x86_64-pc-windows-msvc.zip\n",
            sha256_hex(b"other-asset")
        )
        .into_bytes();
        let missing_sig = signing.sign(&missing_manifest);

        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/v0.2.171/SHA256SUMS.txt"))
                .respond_with(status_code(200).body(missing_manifest)),
        );
        server.expect(
            Expectation::matching(request::method_path(
                "GET",
                "/v0.2.171/SHA256SUMS.txt.sigset",
            ))
            .respond_with(status_code(200).body(missing_sig)),
        );

        let install_dir = tempfile::tempdir().expect("temp install dir");
        let err = update::with_test_release_keysets(
            pubkey.clone(),
            download_fdev_from_base_url(
                install_dir.path(),
                &server.url_str("/v0.2.171"),
                update::MAX_ARCHIVE_BYTES,
                update::MAX_ARCHIVE_BYTES,
            ),
        )
        .await
        .expect_err("missing fdev entry in manifest must fail closed");
        assert!(
            format!("{err:#}").contains("No SHA256 checksum available"),
            "unexpected error: {err:#}"
        );
        assert!(list_dir_entries(install_dir.path()).is_empty());

        // Case 2: signed manifest contains duplicate/ambiguous entries for fdev.
        let dup_manifest = format!(
            "{}  {FDEV_ASSET_NAME}\n{}  {FDEV_ASSET_NAME}\n",
            sha256_hex(b"first"),
            sha256_hex(b"second"),
        )
        .into_bytes();
        let dup_sig = signing.sign(&dup_manifest);

        let server_dup = Server::run();
        server_dup.expect(
            Expectation::matching(request::method_path("GET", "/v0.2.171/SHA256SUMS.txt"))
                .respond_with(status_code(200).body(dup_manifest)),
        );
        server_dup.expect(
            Expectation::matching(request::method_path(
                "GET",
                "/v0.2.171/SHA256SUMS.txt.sigset",
            ))
            .respond_with(status_code(200).body(dup_sig)),
        );

        let err = update::with_test_release_keysets(
            pubkey.clone(),
            download_fdev_from_base_url(
                install_dir.path(),
                &server_dup.url_str("/v0.2.171"),
                update::MAX_ARCHIVE_BYTES,
                update::MAX_ARCHIVE_BYTES,
            ),
        )
        .await
        .expect_err("duplicate fdev entries in manifest must fail closed");
        assert!(
            format!("{err:#}").contains("No SHA256 checksum available"),
            "unexpected error: {err:#}"
        );
        assert!(list_dir_entries(install_dir.path()).is_empty());
    }

    #[tokio::test]
    async fn download_fdev_fails_closed_on_checksum_mismatch_and_preserves_existing() {
        let (signing, pubkey) = test_keypair(0x51);
        let good_zip = build_zip(&[(FDEV_BINARY_NAME, b"MZ-good-fdev")]);
        let tampered_zip = build_zip(&[(FDEV_BINARY_NAME, b"MZ-tampered-fdev")]);
        let (manifest, sig) = signed_manifest_for(&signing, &good_zip);

        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/v0.2.171/SHA256SUMS.txt"))
                .respond_with(status_code(200).body(manifest)),
        );
        server.expect(
            Expectation::matching(request::method_path(
                "GET",
                "/v0.2.171/SHA256SUMS.txt.sigset",
            ))
            .respond_with(status_code(200).body(sig)),
        );
        server.expect(
            Expectation::matching(request::method_path(
                "GET",
                format!("/v0.2.171/{FDEV_ASSET_NAME}"),
            ))
            .respond_with(status_code(200).body(tampered_zip)),
        );

        let install_dir = tempfile::tempdir().expect("temp install dir");
        let existing_bytes = b"MZ-existing-known-good";
        std::fs::write(install_dir.path().join(FDEV_BINARY_NAME), existing_bytes)
            .expect("seed existing fdev");

        let err = update::with_test_release_keysets(
            pubkey.clone(),
            download_fdev_from_base_url(
                install_dir.path(),
                &server.url_str("/v0.2.171"),
                update::MAX_ARCHIVE_BYTES,
                update::MAX_ARCHIVE_BYTES,
            ),
        )
        .await
        .expect_err("tampered zip must fail checksum verification");

        assert!(
            format!("{err:#}").contains("Checksum verification failed"),
            "unexpected error: {err:#}"
        );
        assert_eq!(
            std::fs::read(install_dir.path().join(FDEV_BINARY_NAME)).expect("existing preserved"),
            existing_bytes
        );
        assert_eq!(
            list_dir_entries(install_dir.path()),
            vec![FDEV_BINARY_NAME.to_string()],
            "failed verification must clean up all staging files"
        );
    }

    #[tokio::test]
    async fn download_fdev_rejects_oversized_archive_and_cleans_temp_files() {
        let (signing, pubkey) = test_keypair(0x61);
        let zip_bytes = build_zip(&[(FDEV_BINARY_NAME, &vec![b'A'; 4096])]);
        let (manifest, sig) = signed_manifest_for(&signing, &zip_bytes);
        let small_cap = (zip_bytes.len() - 1) as u64;

        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/v0.2.171/SHA256SUMS.txt"))
                .respond_with(status_code(200).body(manifest)),
        );
        server.expect(
            Expectation::matching(request::method_path(
                "GET",
                "/v0.2.171/SHA256SUMS.txt.sigset",
            ))
            .respond_with(status_code(200).body(sig)),
        );
        server.expect(
            Expectation::matching(request::method_path(
                "GET",
                format!("/v0.2.171/{FDEV_ASSET_NAME}"),
            ))
            .respond_with(status_code(200).body(zip_bytes)),
        );

        let install_dir = tempfile::tempdir().expect("temp install dir");
        let staging_root = tempfile::tempdir().expect("temp staging root");
        let err = update::with_test_release_keysets(
            pubkey.clone(),
            download_fdev_from_base_url_in(
                install_dir.path(),
                Some(staging_root.path()),
                &server.url_str("/v0.2.171"),
                small_cap,
                update::MAX_ARCHIVE_BYTES,
            ),
        )
        .await
        .expect_err("oversized archive must be rejected");

        let msg = format!("{err:#}");
        assert!(
            msg.contains(&format!("exceeding the {small_cap}-byte cap")),
            "error should report Content-Length cap, got: {msg}"
        );
        assert!(
            list_dir_entries(install_dir.path()).is_empty(),
            "oversized download must leave install_dir untouched"
        );
        assert!(
            list_dir_entries(staging_root.path()).is_empty(),
            "oversized download must leave no temp files behind in staging"
        );
    }

    /// Patch the 4-byte little-endian uncompressed size in both the first Local
    /// File Header (`PK\x03\x04` + 22) and Central Directory Header
    /// (`PK\x01\x02` + 24) to simulate a lying zip-bomb header.
    fn patch_single_entry_zip_uncompressed_size(zip_bytes: &mut [u8], forged_size: u32) {
        let le = forged_size.to_le_bytes();
        let lfh = zip_bytes
            .windows(4)
            .position(|w| w == b"PK\x03\x04")
            .expect("local file header");
        zip_bytes[lfh + 22..lfh + 26].copy_from_slice(&le);
        let cd = zip_bytes
            .windows(4)
            .position(|w| w == b"PK\x01\x02")
            .expect("central directory header");
        zip_bytes[cd + 24..cd + 28].copy_from_slice(&le);
    }

    #[tokio::test]
    async fn download_fdev_rejects_zip_bomb_exceeding_extracted_cap() {
        let (signing, pubkey) = test_keypair(0x62);
        // Highly compressible payload: small zip archive, large extracted file.
        let large_payload = vec![0u8; 64 * 1024];
        let zip_bytes = build_zip(&[(FDEV_BINARY_NAME, &large_payload)]);
        assert!(
            zip_bytes.len() < 4096,
            "test fixture should compress well below extracted size"
        );
        let (manifest, sig) = signed_manifest_for(&signing, &zip_bytes);

        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/v0.2.171/SHA256SUMS.txt"))
                .respond_with(status_code(200).body(manifest)),
        );
        server.expect(
            Expectation::matching(request::method_path(
                "GET",
                "/v0.2.171/SHA256SUMS.txt.sigset",
            ))
            .respond_with(status_code(200).body(sig)),
        );
        server.expect(
            Expectation::matching(request::method_path(
                "GET",
                format!("/v0.2.171/{FDEV_ASSET_NAME}"),
            ))
            .respond_with(status_code(200).body(zip_bytes)),
        );

        let install_dir = tempfile::tempdir().expect("temp install dir");
        let staging_root = tempfile::tempdir().expect("temp staging root");
        let err = update::with_test_release_keysets(
            pubkey.clone(),
            download_fdev_from_base_url_in(
                install_dir.path(),
                Some(staging_root.path()),
                &server.url_str("/v0.2.171"),
                update::MAX_ARCHIVE_BYTES,
                4096,
            ),
        )
        .await
        .expect_err("oversized extracted fdev.exe must be rejected");

        let msg = format!("{err:#}");
        assert!(
            msg.contains("advertises 65536 bytes, exceeding the 4096-byte cap"),
            "honest zip header should trigger precheck, got: {msg}"
        );
        assert!(list_dir_entries(install_dir.path()).is_empty());
        assert!(list_dir_entries(staging_root.path()).is_empty());
    }

    #[tokio::test]
    async fn download_fdev_rejects_forged_header_zip_bomb_via_streaming_cap() {
        // Forged zip headers claim 512 bytes uncompressed (under the 4096-byte
        // cap), while the deflate stream expands to 64 KiB. The header precheck
        // cannot see this; it must be stopped while streaming. The zip crate
        // (9.x on) fails the read once output exceeds the declared size, ahead
        // of our own `Read::take` cap, which remains as a second guard.
        let (signing, pubkey) = test_keypair(0x63);
        let large_payload = vec![0u8; 64 * 1024];
        let mut zip_bytes = build_zip(&[(FDEV_BINARY_NAME, &large_payload)]);
        patch_single_entry_zip_uncompressed_size(&mut zip_bytes, 512);
        let (manifest, sig) = signed_manifest_for(&signing, &zip_bytes);

        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/v0.2.171/SHA256SUMS.txt"))
                .respond_with(status_code(200).body(manifest)),
        );
        server.expect(
            Expectation::matching(request::method_path(
                "GET",
                "/v0.2.171/SHA256SUMS.txt.sigset",
            ))
            .respond_with(status_code(200).body(sig)),
        );
        server.expect(
            Expectation::matching(request::method_path(
                "GET",
                format!("/v0.2.171/{FDEV_ASSET_NAME}"),
            ))
            .respond_with(status_code(200).body(zip_bytes)),
        );

        let install_dir = tempfile::tempdir().expect("temp install dir");
        let staging_root = tempfile::tempdir().expect("temp staging root");
        let err = update::with_test_release_keysets(
            pubkey.clone(),
            download_fdev_from_base_url_in(
                install_dir.path(),
                Some(staging_root.path()),
                &server.url_str("/v0.2.171"),
                update::MAX_ARCHIVE_BYTES,
                4096,
            ),
        )
        .await
        .expect_err("forged-header zip bomb must be rejected by streaming cap");

        let msg = format!("{err:#}");
        assert!(
            msg.contains("larger than its declared uncompressed size"),
            "expected streaming size rejection, got: {msg}"
        );
        assert!(
            !msg.contains("advertises"),
            "forged header must bypass precheck and hit streaming guard, got: {msg}"
        );
        assert!(list_dir_entries(install_dir.path()).is_empty());
        assert!(list_dir_entries(staging_root.path()).is_empty());
    }

    #[tokio::test]
    async fn download_fdev_rejects_zip_slip_and_missing_binary_without_writing_outside() {
        let (signing, pubkey) = test_keypair(0x71);

        let outer = tempfile::tempdir().expect("outer temp dir");
        let install_dir = outer.path().join("install");
        std::fs::create_dir_all(&install_dir).expect("create install dir");

        type ZipFixture<'a> = (&'a str, &'a [(&'a str, &'a [u8])], &'a str);
        let malicious_cases: &[ZipFixture<'_>] = &[
            (
                "unix traversal",
                &[("../escaped.exe", b"evil"), (FDEV_BINARY_NAME, b"MZ-ok")],
                "unsafe entry path",
            ),
            (
                "windows traversal",
                &[("..\\escaped.exe", b"evil"), (FDEV_BINARY_NAME, b"MZ-ok")],
                "unsafe entry path",
            ),
            (
                "absolute unix path",
                &[("/etc/fdev.exe", b"evil")],
                "unsafe entry path",
            ),
            (
                "windows drive path",
                &[("C:\\Windows\\fdev.exe", b"evil")],
                "unsafe entry path",
            ),
            (
                "missing fdev.exe",
                &[("README.txt", b"hello")],
                "not found in fdev zip archive",
            ),
            (
                "nested non-root fdev.exe",
                &[("nested/fdev.exe", b"MZ-nested")],
                "not found in fdev zip archive",
            ),
            (
                "suffix spoof not-fdev.exe",
                &[("not-fdev.exe", b"MZ-spoof")],
                "not found in fdev zip archive",
            ),
            (
                "duplicate fdev.exe via dot-slash alias",
                &[("./fdev.exe", b"MZ-1"), (FDEV_BINARY_NAME, b"MZ-2")],
                "multiple 'fdev.exe' entries",
            ),
            (
                "case variant FDEV.EXE",
                &[("FDEV.EXE", b"MZ-upper")],
                "unexpected case variant",
            ),
            (
                "empty fdev.exe",
                &[(FDEV_BINARY_NAME, b"")],
                "Extracted fdev.exe is empty",
            ),
        ];

        for (label, entries, expected_err) in malicious_cases {
            let zip_bytes = build_zip(entries);
            let (manifest, sig) = signed_manifest_for(&signing, &zip_bytes);

            let server = Server::run();
            server.expect(
                Expectation::matching(request::method_path("GET", "/v0.2.171/SHA256SUMS.txt"))
                    .respond_with(status_code(200).body(manifest)),
            );
            server.expect(
                Expectation::matching(request::method_path(
                    "GET",
                    "/v0.2.171/SHA256SUMS.txt.sigset",
                ))
                .respond_with(status_code(200).body(sig)),
            );
            server.expect(
                Expectation::matching(request::method_path(
                    "GET",
                    format!("/v0.2.171/{FDEV_ASSET_NAME}"),
                ))
                .respond_with(status_code(200).body(zip_bytes)),
            );

            let err = update::with_test_release_keysets(
                pubkey.clone(),
                download_fdev_from_base_url(
                    &install_dir,
                    &server.url_str("/v0.2.171"),
                    update::MAX_ARCHIVE_BYTES,
                    update::MAX_ARCHIVE_BYTES,
                ),
            )
            .await
            .expect_err(&format!("malicious/malformed case '{label}' must fail"));

            let msg = format!("{err:#}");
            assert!(
                msg.contains(expected_err),
                "case '{label}': expected error containing '{expected_err}', got: {msg}"
            );
            assert!(
                list_dir_entries(&install_dir).is_empty(),
                "case '{label}' must leave install_dir empty"
            );
            assert_eq!(
                list_dir_entries(outer.path()),
                vec!["install".to_string()],
                "case '{label}' must not write anything outside install_dir"
            );
        }
    }

    #[test]
    fn extract_fdev_from_zip_rejects_symlink_and_directory_entries() {
        let dir = tempfile::tempdir().expect("tempdir");

        // Case 1: zip containing a symlink entry.
        let symlink_zip = dir.path().join("symlink.zip");
        {
            let file = std::fs::File::create(&symlink_zip).expect("create symlink zip");
            let mut writer = zip::ZipWriter::new(file);
            writer
                .add_symlink(
                    FDEV_BINARY_NAME,
                    "/etc/passwd",
                    zip::write::SimpleFileOptions::default(),
                )
                .expect("write symlink entry");
            writer.finish().expect("finish symlink zip");
        }
        let staged = dir.path().join("staged1.exe");
        let err = extract_fdev_from_zip(&symlink_zip, &staged, update::MAX_ARCHIVE_BYTES)
            .expect_err("symlink entry must be rejected");
        assert!(
            format!("{err:#}").contains("symlink"),
            "unexpected error: {err:#}"
        );
        assert!(!staged.exists());

        // Case 2: zip containing directory named fdev.exe/.
        let dir_zip = dir.path().join("dir.zip");
        {
            let file = std::fs::File::create(&dir_zip).expect("create dir zip");
            let mut writer = zip::ZipWriter::new(file);
            writer
                .add_directory(
                    format!("{FDEV_BINARY_NAME}/"),
                    zip::write::SimpleFileOptions::default(),
                )
                .expect("write dir entry");
            writer.finish().expect("finish dir zip");
        }
        let staged2 = dir.path().join("staged2.exe");
        let err = extract_fdev_from_zip(&dir_zip, &staged2, update::MAX_ARCHIVE_BYTES)
            .expect_err("directory fdev.exe entry must be rejected");
        assert!(
            format!("{err:#}").contains("is a directory"),
            "unexpected error: {err:#}"
        );
        assert!(!staged2.exists());

        // Case 3: non-regular Unix file mode (FIFO) on fdev.exe without trailing slash.
        // `ZipWriter::start_file` forces S_IFREG in external_attributes, so patch the
        // central directory header directly to carry Unix S_IFIFO (0o010644).
        let fifo_zip = dir.path().join("fifo.zip");
        {
            let mut zip_bytes = build_zip(&[(FDEV_BINARY_NAME, b"MZ-fifo")]);
            let cd = zip_bytes
                .windows(4)
                .position(|w| w == b"PK\x01\x02")
                .expect("central directory header");
            zip_bytes[cd + 5] = 3; // version_made_by OS = Unix
            let fifo_ext_attr = (0o010_644u32 << 16).to_le_bytes();
            zip_bytes[cd + 38..cd + 42].copy_from_slice(&fifo_ext_attr);
            std::fs::write(&fifo_zip, &zip_bytes).expect("write patched fifo zip");
        }
        let staged3 = dir.path().join("staged3.exe");
        let err = extract_fdev_from_zip(&fifo_zip, &staged3, update::MAX_ARCHIVE_BYTES)
            .expect_err("non-regular unix mode fdev.exe entry must be rejected");
        assert!(
            format!("{err:#}").contains("not a regular file"),
            "unexpected error: {err:#}"
        );
        assert!(!staged3.exists());

        // Case 4: zip archive exceeding MAX_ZIP_ENTRIES limit.
        let many_zip = dir.path().join("many.zip");
        {
            let file = std::fs::File::create(&many_zip).expect("create many zip");
            let mut writer = zip::ZipWriter::new(file);
            let options = zip::write::SimpleFileOptions::default()
                .compression_method(zip::CompressionMethod::Stored);
            for idx in 0..=MAX_ZIP_ENTRIES {
                writer
                    .start_file(format!("entry-{idx}.txt"), options)
                    .expect("start entry");
            }
            writer.finish().expect("finish many zip");
        }
        let staged4 = dir.path().join("staged4.exe");
        let err = extract_fdev_from_zip(&many_zip, &staged4, update::MAX_ARCHIVE_BYTES)
            .expect_err("archive exceeding MAX_ZIP_ENTRIES must be rejected");
        assert!(
            format!("{err:#}").contains("entry limit"),
            "unexpected error: {err:#}"
        );
        assert!(!staged4.exists());
    }

    #[tokio::test]
    async fn download_fdev_rejects_unadvertised_oversized_stream_and_cleans_temp_files() {
        // Test the streaming byte cap when Content-Length is absent (chunked transfer).
        let (signing, pubkey) = test_keypair(0x81);
        let zip_bytes = build_zip(&[(FDEV_BINARY_NAME, &vec![b'B'; 4096])]);
        let (manifest, sig) = signed_manifest_for(&signing, &zip_bytes);
        let small_cap = (zip_bytes.len() - 1) as u64;

        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/v0.2.171/SHA256SUMS.txt"))
                .respond_with(status_code(200).body(manifest)),
        );
        server.expect(
            Expectation::matching(request::method_path(
                "GET",
                "/v0.2.171/SHA256SUMS.txt.sigset",
            ))
            .respond_with(status_code(200).body(sig)),
        );
        // Spawn a raw HTTP/1.1 chunked responder with no Content-Length header
        // so the streaming cap (not just the Content-Length precheck) is exercised.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind raw chunked server");
        let raw_addr = listener.local_addr().expect("local addr");
        let chunk_payload = zip_bytes.clone();
        let raw_task = tokio::spawn(async move {
            use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut req = Vec::new();
                let mut chunk = [0u8; 512];
                while !req.windows(4).any(|w| w == b"\r\n\r\n") && req.len() < 8192 {
                    match stream.read(&mut chunk).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => req.extend_from_slice(&chunk[..n]),
                    }
                }
                let header =
                    "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
                if stream.write_all(header.as_bytes()).await.is_err() {
                    return;
                }
                for piece in chunk_payload.chunks(64) {
                    let chunk_hdr = format!("{:x}\r\n", piece.len());
                    if stream.write_all(chunk_hdr.as_bytes()).await.is_err() {
                        break;
                    }
                    if stream.write_all(piece).await.is_err() {
                        break;
                    }
                    if stream.write_all(b"\r\n").await.is_err() {
                        break;
                    }
                }
                drop(stream.write_all(b"0\r\n\r\n").await);
                drop(stream.shutdown().await);
            }
        });

        // Redirect from the httptest server to the raw chunked server so
        // SHA256SUMS.txt + .sigset come from `server` and the archive streams chunked.
        server.expect(
            Expectation::matching(request::method_path(
                "GET",
                format!("/v0.2.171/{FDEV_ASSET_NAME}"),
            ))
            .respond_with(
                status_code(302)
                    .append_header("location", format!("http://{raw_addr}/{FDEV_ASSET_NAME}")),
            ),
        );

        let install_dir = tempfile::tempdir().expect("temp install dir");
        let staging_root = tempfile::tempdir().expect("temp staging root");
        let err = update::with_test_release_keysets(
            pubkey.clone(),
            download_fdev_from_base_url_in(
                install_dir.path(),
                Some(staging_root.path()),
                &server.url_str("/v0.2.171"),
                small_cap,
                update::MAX_ARCHIVE_BYTES,
            ),
        )
        .await
        .expect_err("chunked oversized stream must fail closed");

        raw_task.abort();
        let msg = format!("{err:#}");
        assert!(
            msg.contains(&format!("release archive exceeds the {small_cap}-byte cap")),
            "error should report streaming cap exceeded, got: {msg}"
        );
        assert!(
            list_dir_entries(install_dir.path()).is_empty(),
            "oversized chunked stream must leave install_dir untouched"
        );
        assert!(
            list_dir_entries(staging_root.path()).is_empty(),
            "oversized chunked stream must leave no temp files behind in staging"
        );
    }

    #[test]
    fn download_fdev_blocking_works_outside_tokio_runtime() {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/v0.2.171/SHA256SUMS.txt"))
                .respond_with(status_code(404)),
        );
        let install_dir = tempfile::tempdir().expect("temp install dir");
        let err = download_fdev_blocking(
            install_dir.path(),
            &server.url_str("/v0.2.171"),
            update::MAX_ARCHIVE_BYTES,
            update::MAX_ARCHIVE_BYTES,
        )
        .expect_err("missing manifest must fail closed");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("SHA256SUMS.txt") && msg.contains("404"),
            "unexpected error: {msg}"
        );
        assert!(list_dir_entries(install_dir.path()).is_empty());
    }

    #[tokio::test]
    async fn download_fdev_blocking_does_not_panic_inside_tokio_runtime() {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/v0.2.171/SHA256SUMS.txt"))
                .respond_with(status_code(404)),
        );
        let install_dir = tempfile::tempdir().expect("temp install dir");
        let err = download_fdev_blocking(
            install_dir.path(),
            &server.url_str("/v0.2.171"),
            update::MAX_ARCHIVE_BYTES,
            update::MAX_ARCHIVE_BYTES,
        )
        .expect_err("missing manifest must fail closed without panicking");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("SHA256SUMS.txt") && msg.contains("404"),
            "unexpected error: {msg}"
        );
        assert!(list_dir_entries(install_dir.path()).is_empty());
    }

    #[test]
    fn installer_reuses_update_http_and_verification_helpers() {
        let src = include_str!("installer.rs").replace("\r\n", "\n");
        let tests_at = src
            .find("\n#[cfg(test)]\nmod tests")
            .expect("test module marker");
        let prod: String = src[..tests_at]
            .lines()
            .filter(|line| !line.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n");

        for forbidden in [
            "URLDownloadToFileW",
            "reqwest::Client::builder(",
            "Client::builder(",
            "Client::new(",
            "reqwest::get(",
            "reqwest::blocking::",
        ] {
            assert!(
                !prod.contains(forbidden),
                "installer.rs must reuse update.rs HTTP helpers instead of {forbidden}"
            );
        }
        for required in [
            "update::download_bytes(",
            "update::download_optional_bytes(",
            "update::download_file_capped(",
            "update::verify_release_manifest_signature(",
            "update::required_checksum(",
            "update::verify_checksum(",
            "update::replace_binary(",
            "update::MAX_ARCHIVE_BYTES",
        ] {
            assert!(
                prod.contains(required),
                "installer.rs must reuse {required}"
            );
        }
    }

    /// Encode `s` the way `RegQueryValueExW` returns a REG_EXPAND_SZ value:
    /// UTF-16LE with a NUL terminator.
    fn reg_sz(s: &str) -> Vec<u8> {
        s.encode_utf16()
            .chain(Some(0))
            .flat_map(|c| c.to_le_bytes())
            .collect()
    }

    /// #6885: a `Path` read that fails for any reason other than the value
    /// not existing must be an error, so `add_to_user_path` returns before
    /// writing a `Path` that holds only the Freenet directory.
    #[test]
    fn registry_read_error_other_than_not_found_is_not_treated_as_unset() {
        use std::io::{Error, ErrorKind};

        for kind in [
            ErrorKind::PermissionDenied,
            ErrorKind::InvalidData,
            ErrorKind::Interrupted,
            ErrorKind::Other,
        ] {
            let err = registry_value_if_set::<Vec<u8>>(Err(Error::from(kind)))
                .expect_err("a non-NotFound read error must propagate");
            assert_eq!(err.kind(), kind);
        }
        // ERROR_ACCESS_DENIED, as winreg reports it on Windows.
        #[cfg(target_os = "windows")]
        assert!(registry_value_if_set::<Vec<u8>>(Err(Error::from_raw_os_error(5))).is_err());
    }

    #[test]
    fn registry_read_not_found_means_unset_and_ok_passes_value_through() {
        use std::io::{Error, ErrorKind};

        assert_eq!(
            registry_value_if_set::<Vec<u8>>(Err(Error::from(ErrorKind::NotFound))).unwrap(),
            None
        );
        // ERROR_FILE_NOT_FOUND, which winreg returns for a missing value.
        #[cfg(target_os = "windows")]
        assert_eq!(
            registry_value_if_set::<Vec<u8>>(Err(Error::from_raw_os_error(2))).unwrap(),
            None
        );
        assert_eq!(
            registry_value_if_set(Ok(vec![1u8, 2])).unwrap(),
            Some(vec![1u8, 2])
        );
    }

    #[test]
    fn user_path_with_dir_appends_and_skips_existing_entry() {
        let dir = r"C:\Users\u\AppData\Local\Freenet\bin";
        let mut expected_new = reg_sz(dir);
        expected_new.extend_from_slice(&[0, 0]);

        // Unset or empty PATH: the new value holds just the directory.
        assert_eq!(user_path_with_dir(&[], dir), Some(expected_new.clone()));
        assert_eq!(user_path_with_dir(&reg_sz(""), dir), Some(expected_new));

        // Existing entries are kept, including `%VAR%` references.
        let current = r"%USERPROFILE%\bin;C:\Tools";
        let mut expected = reg_sz(&format!("{current};{dir}"));
        expected.extend_from_slice(&[0, 0]);
        assert_eq!(user_path_with_dir(&reg_sz(current), dir), Some(expected));

        // Already present (case-insensitive, whole entry): no write.
        let present = format!("C:\\Tools; {} ;C:\\Other", dir.to_uppercase());
        assert_eq!(user_path_with_dir(&reg_sz(&present), dir), None);

        // The double-NUL value this function writes reads back as present, so
        // a second install does not append the directory again.
        let written = user_path_with_dir(&reg_sz(current), dir).unwrap();
        assert_eq!(user_path_with_dir(&written, dir), None);

        // A substring match is not an entry match.
        let prefixed = format!("{dir}2");
        assert!(user_path_with_dir(&reg_sz(&prefixed), dir).is_some());
    }
}
