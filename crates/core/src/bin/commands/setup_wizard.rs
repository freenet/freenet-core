//! Windows setup wizard for first-run installation.
//!
//! When `freenet.exe` is run with no arguments and is NOT in the canonical
//! install location (`%LOCALAPPDATA%\Freenet\bin\`), this module shows a
//! native Windows dialog offering to install Freenet or run without installing.
//!
//! On non-Windows platforms, `maybe_show_setup_wizard()` is a no-op.

#[cfg(target_os = "windows")]
pub mod detection;
// Compile `installer` on Windows and under `cfg(test)` on every platform so
// the fdev signature, checksum, and zip-extraction tests execute on Linux and
// macOS CI as well as Windows.
#[cfg(any(target_os = "windows", test))]
pub mod installer;
// `ui` compiles on every platform — its `platform` module is the one that
// is OS-gated (Windows uses tao/wry, non-Windows is a stub). Compiling
// `ui` everywhere lets the embedded HTML's content tests (countdown
// wiring, success-screen elements) run on the Linux CI matrix instead
// of only on Windows where this project's `cargo test` doesn't run.
pub mod ui;

use freenet::simulation::{RealTime, TimeSource};
use semver::Version;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

/// Maximum time to wait for an already-installed binary's `--version` probe
/// before giving up and falling back to existing behavior.
pub(super) const VERSION_PROBE_TIMEOUT: Duration = Duration::from_secs(5);

/// Maximum stdout bytes read from an installed binary's `--version` probe.
const MAX_VERSION_PROBE_STDOUT: u64 = 64 * 1024;

/// Poll interval while waiting for the `--version` probe child process to exit.
const VERSION_PROBE_POLL_INTERVAL: Duration = Duration::from_millis(25);

/// Maximum retries for transient Linux `ETXTBSY` when spawning a freshly
/// written executable during version probing (matches `update.rs` / `service.rs`).
#[cfg(unix)]
const VERSION_PROBE_ETXTBSY_MAX_RETRIES: u32 = 50;

/// Base backoff between `ETXTBSY` spawn retries (jittered +-20%).
#[cfg(unix)]
const VERSION_PROBE_ETXTBSY_RETRY_BASE: Duration = Duration::from_millis(20);

/// Number of replacement attempts in `upgrade_installed_binary` to tolerate
/// transient Windows AV or exiting-process file locks.
#[cfg(target_os = "windows")]
const UPGRADE_REPLACE_MAX_ATTEMPTS: usize = 3;

/// Base backoff between Windows binary replacement retries (jittered +-20%).
#[cfg(target_os = "windows")]
const UPGRADE_REPLACE_RETRY_BASE: Duration = Duration::from_millis(500);

/// Apply +-20% random jitter via [`freenet::config::GlobalRng`] to a retry
/// backoff duration.
fn jittered_retry_delay(base: Duration) -> Duration {
    let factor = freenet::config::GlobalRng::random_range(0.8_f64..=1.2_f64);
    base.mul_f64(factor)
}

/// Extract the executable path from a Windows `HKCU\...\Run\Freenet` value such
/// as `"C:\Users\Alice\AppData\Local\Freenet\bin\freenet.exe" service run-wrapper`.
#[cfg_attr(not(target_os = "windows"), allow(dead_code))]
pub(crate) fn parse_run_key_exe_path(raw: &str) -> Option<PathBuf> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let exe_str = if let Some(after_quote) = trimmed.strip_prefix('"') {
        let end = after_quote.find('"')?;
        &after_quote[..end]
    } else {
        trimmed.split_whitespace().next()?
    };
    if exe_str.is_empty() {
        None
    } else {
        Some(PathBuf::from(exe_str))
    }
}

/// Resolve the canonical `%LOCALAPPDATA%\Freenet\bin\freenet.exe` upgrade
/// target when running outside the install directory.
///
/// Returns `None` if already inside the install directory, if no canonical
/// binary path is available, or if `HKCU\...\Run\Freenet` explicitly points to
/// a different custom install path (so we never silently hijack or downgrade a
/// custom installation).
#[cfg_attr(not(target_os = "windows"), allow(dead_code))]
fn resolve_canonical_upgrade_target(
    in_install_dir: bool,
    canonical_exe: Option<&Path>,
    registered_run_exe: Option<&Path>,
    paths_eq: impl Fn(&Path, &Path) -> bool,
) -> Option<PathBuf> {
    if in_install_dir {
        return None;
    }
    let canonical = canonical_exe?;
    if let Some(registered) = registered_run_exe {
        if !paths_eq(registered, canonical) {
            return None;
        }
    }
    Some(canonical.to_path_buf())
}

/// Parse a semver version from `freenet --version` stdout.
///
/// Accepts the canonical `Freenet version: <semver> (...)` output via
/// [`super::update::parse_reported_freenet_version`], and falls back to older
/// single-line `freenet <semver>` clap output.
fn parse_installed_version_output(stdout: &str) -> Option<Version> {
    if let Some(version) = super::update::parse_reported_freenet_version(stdout) {
        return Some(version);
    }

    let mut found: Option<Version> = None;
    for line in stdout.lines() {
        let trimmed = line.trim();
        let Some(rest) = trimmed
            .strip_prefix("freenet ")
            .or_else(|| trimmed.strip_prefix("Freenet "))
        else {
            continue;
        };
        let Some(token) = rest.split_whitespace().next() else {
            continue;
        };
        let version_str = super::auto_update::version_from_tag(token);
        let Ok(ver) = Version::parse(version_str) else {
            continue;
        };
        if found.is_some() {
            return None;
        }
        found = Some(ver);
    }
    found
}

/// Decision when `freenet.exe` is launched with no arguments on a Windows host
/// where Freenet is already installed.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(not(target_os = "windows"), allow(dead_code))]
enum AlreadyInstalledAction {
    /// Running from the canonical install directory, or running version is the
    /// same/older (or version could not be determined): preserve existing
    /// behavior.
    StartExisting,
    /// Running from outside the install directory with a strictly newer
    /// version than the installed binary: upgrade in place and launch the
    /// upgraded installed binary.
    UpgradeInstalled {
        current: Version,
        installed: Version,
    },
}

/// Decide whether launching `freenet.exe` on an already-installed machine
/// should upgrade the installed binary in place.
///
/// Compares SemVer 2.0.0 precedence (`cmp_precedence`), ignoring `+build`
/// metadata.
#[cfg_attr(not(target_os = "windows"), allow(dead_code))]
fn decide_already_installed_action(
    in_install_dir: bool,
    current_version: Option<&Version>,
    installed_version: Option<&Version>,
) -> AlreadyInstalledAction {
    if in_install_dir {
        return AlreadyInstalledAction::StartExisting;
    }
    match (current_version, installed_version) {
        (Some(current), Some(installed)) if current.cmp_precedence(installed).is_gt() => {
            AlreadyInstalledAction::UpgradeInstalled {
                current: current.clone(),
                installed: installed.clone(),
            }
        }
        _ => AlreadyInstalledAction::StartExisting,
    }
}

fn spawn_version_probe_child(
    exe: &Path,
    clock: &RealTime,
    timeout: Duration,
) -> Option<std::process::Child> {
    let build_cmd = || {
        let mut cmd = Command::new(exe);
        cmd.arg("--version")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        #[cfg(target_os = "windows")]
        {
            use std::os::windows::process::CommandExt;
            const CREATE_NO_WINDOW: u32 = 0x08000000;
            cmd.creation_flags(CREATE_NO_WINDOW);
        }
        cmd
    };

    #[cfg(unix)]
    {
        let mut tries = 0u32;
        loop {
            match build_cmd().spawn() {
                Ok(child) => return Some(child),
                Err(e)
                    if tries < VERSION_PROBE_ETXTBSY_MAX_RETRIES
                        && e.raw_os_error() == Some(libc::ETXTBSY) =>
                {
                    tries += 1;
                    if clock.now() >= timeout {
                        return None;
                    }
                    std::thread::sleep(jittered_retry_delay(VERSION_PROBE_ETXTBSY_RETRY_BASE));
                }
                Err(_) => return None,
            }
        }
    }

    #[cfg(not(unix))]
    {
        let _ = (clock, timeout);
        build_cmd().spawn().ok()
    }
}

/// Run `<exe> --version` with a bounded timeout and stdout cap, returning its
/// parsed semver version on clean exit.
pub(super) fn probe_binary_version_with_timeout(exe: &Path, timeout: Duration) -> Option<Version> {
    let clock = RealTime::new();
    let mut child = spawn_version_probe_child(exe, &clock, timeout)?;

    let stdout_pipe = child.stdout.take()?;
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let mut buf = Vec::new();
        drop(
            stdout_pipe
                .take(MAX_VERSION_PROBE_STDOUT)
                .read_to_end(&mut buf),
        );
        drop(tx.send(buf));
    });

    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break Some(status),
            Ok(None) => {}
            Err(_) => {
                drop(child.kill());
                drop(child.wait());
                break None;
            }
        }
        if clock.now() >= timeout {
            drop(child.kill());
            drop(child.wait());
            break None;
        }
        std::thread::sleep(VERSION_PROBE_POLL_INTERVAL);
    };

    let status = status?;
    if !status.success() {
        return None;
    }
    let remaining = timeout.saturating_sub(clock.now());
    let bytes = rx.recv_timeout(remaining).ok()?;
    let stdout = String::from_utf8_lossy(&bytes);
    parse_installed_version_output(&stdout)
}

/// Check if Freenet needs to be installed and show the setup wizard if so.
///
/// Returns `Ok(true)` if the caller should exit (wizard shown, or service started).
/// Returns `Ok(false)` if the caller should proceed with normal startup
/// (non-Windows, or user chose "Run without installing").
///
/// On Windows, when Freenet is already installed, this starts the background
/// service (with tray icon) instead of returning false. If launched from
/// outside the canonical install directory with a strictly newer version than
/// the installed binary, it upgrades the installed binary in place first and
/// launches the upgraded installed binary.
pub fn maybe_show_setup_wizard() -> anyhow::Result<bool> {
    #[cfg(target_os = "windows")]
    {
        if detection::is_installed() {
            let in_install_dir = detection::is_in_install_dir();
            let canonical_exe = detection::get_installed_exe().filter(|p| p.is_file());
            let registered_exe = detection::registered_run_exe();
            if let Some(installed_exe) = resolve_canonical_upgrade_target(
                in_install_dir,
                canonical_exe.as_deref(),
                registered_exe.as_deref(),
                detection::paths_equivalent,
            ) {
                let current_version = Version::parse(env!("CARGO_PKG_VERSION")).ok();
                let installed_version =
                    probe_binary_version_with_timeout(&installed_exe, VERSION_PROBE_TIMEOUT);
                if let AlreadyInstalledAction::UpgradeInstalled { current, installed } =
                    decide_already_installed_action(
                        in_install_dir,
                        current_version.as_ref(),
                        installed_version.as_ref(),
                    )
                {
                    match upgrade_installed_binary(&installed_exe, &installed, &current) {
                        Ok(()) => return start_service_from_exe(&installed_exe),
                        Err(e) => {
                            eprintln!(
                                "Warning: failed to upgrade installed Freenet binary ({e:#}), starting existing service"
                            );
                            // The upgrade may have stopped the running service; start the
                            // existing installed binary rather than letting a Downloads
                            // executable take over as the background service.
                            if installed_exe.is_file() {
                                return start_service_from_exe(&installed_exe);
                            }
                        }
                    }
                }
            }
            // Already installed (same/older version, inside install dir, or
            // custom registration): keep existing behavior.
            return start_installed_service();
        }

        // Show the setup dialog. The dialog creates its own window, so the
        // console from Explorer may briefly flash. We detach it AFTER the user
        // makes their choice so that "Run without installing" preserves console
        // output for CLI users who happen to run from a non-install location.
        let result = ui::show_setup_dialog()?;

        match result {
            ui::SetupResult::Installed => Ok(true),
            ui::SetupResult::RunWithout => Ok(false), // Caller runs node with console intact
            ui::SetupResult::Cancelled => Ok(true),
        }
    }

    #[cfg(not(target_os = "windows"))]
    {
        Ok(false)
    }
}

/// Keep a `freenet update` of `installed_exe` out while this copy replaces it.
///
/// Returns the lock, to be held until the upgrade is complete, and the version
/// being replaced. That is probed again under the lock, because an update may
/// have finished since the caller found `installed_version`; `None` means it
/// did and left nothing to upgrade. Fails if an update is still running.
#[cfg_attr(not(target_os = "windows"), allow(dead_code))]
fn lock_for_upgrade(
    installed_exe: &Path,
    installed_version: &Version,
    current_version: &Version,
) -> anyhow::Result<Option<(super::update::InstallLock, Version)>> {
    let Some(lock) = super::update::lock_install(installed_exe) else {
        anyhow::bail!("another update of it is already running");
    };
    let installed = probe_binary_version_with_timeout(installed_exe, VERSION_PROBE_TIMEOUT)
        .unwrap_or_else(|| installed_version.clone());
    if decide_already_installed_action(false, Some(current_version), Some(&installed))
        == AlreadyInstalledAction::StartExisting
    {
        return Ok(None);
    }
    Ok(Some((lock, installed)))
}

/// Upgrade `%LOCALAPPDATA%\Freenet\bin\freenet.exe` in place from the currently
/// running newer executable: stop the running service, replace the installed
/// binary, and refresh the startup registration.
#[cfg(target_os = "windows")]
fn upgrade_installed_binary(
    installed_exe: &Path,
    installed_version: &Version,
    current_version: &Version,
) -> anyhow::Result<()> {
    use anyhow::Context;
    use std::os::windows::process::CommandExt;
    const CREATE_NO_WINDOW: u32 = 0x08000000;

    let current_exe =
        std::env::current_exe().context("Could not determine current executable path")?;
    if detection::paths_equivalent(&current_exe, installed_exe) {
        return Ok(());
    }

    let Some((_install_lock, installed_version)) =
        lock_for_upgrade(installed_exe, installed_version, current_version)?
    else {
        return Ok(());
    };

    eprintln!(
        "Upgrading installed Freenet from {installed_version} to {current_version} at {}",
        installed_exe.display()
    );

    // Stop any running Freenet service processes in-process (targeting only
    // service wrapper/node processes by command line, excluding this process).
    if crate::commands::service::kill_freenet_service_processes() > 0 {
        std::thread::sleep(Duration::from_secs(1));
    }

    // Snapshot the previously installed binary for crash-loop auto-rollback
    // before overwriting it, matching the normal auto-update sequence.
    let installed_version_str = installed_version.to_string();
    let current_version_str = current_version.to_string();
    let known_good = match super::rollback::prepare_known_good_for_install(
        &installed_version_str,
        installed_exe,
    ) {
        Ok(prepared) => Some(prepared),
        Err(e) => {
            eprintln!(
                "Warning: could not snapshot previous binary for crash-loop rollback ({e:#}); continuing upgrade without rollback protection"
            );
            None
        }
    };

    // Retry replacement briefly in case an exiting process or AV scanner still
    // holds a transient handle on the installed binary.
    let mut last_err = None;
    for attempt in 0..UPGRADE_REPLACE_MAX_ATTEMPTS {
        match super::update::replace_binary(&current_exe, installed_exe) {
            Ok(()) => {
                last_err = None;
                break;
            }
            Err(e) => {
                last_err = Some(e);
                if attempt + 1 < UPGRADE_REPLACE_MAX_ATTEMPTS {
                    std::thread::sleep(jittered_retry_delay(UPGRADE_REPLACE_RETRY_BASE));
                }
            }
        }
    }
    if let Some(err) = last_err {
        return Err(err).with_context(|| {
            format!(
                "Failed to replace installed binary at {}",
                installed_exe.display()
            )
        });
    }

    if let Some((meta, previous_version)) = known_good {
        if let Err(e) = super::rollback::begin_probation(
            &current_version_str,
            &previous_version,
            installed_exe,
            &meta,
        ) {
            eprintln!(
                "Warning: upgraded binary, but failed to arm crash-loop rollback protection ({e:#})"
            );
        }
    }

    // Refresh the HKCU Run registration and URL handler so autostart points to
    // the canonical installed binary. Non-fatal if it fails since the binary
    // itself is already upgraded.
    let install_output = Command::new(installed_exe)
        .args(["service", "install"])
        .stdin(Stdio::null())
        .creation_flags(CREATE_NO_WINDOW)
        .output();
    match install_output {
        Ok(out) if out.status.success() => {}
        Ok(out) => {
            let stderr = String::from_utf8_lossy(&out.stderr);
            eprintln!(
                "Warning: upgraded binary, but refreshing startup registration failed: {}",
                stderr.trim()
            );
        }
        Err(e) => {
            eprintln!("Warning: upgraded binary, but could not refresh startup registration: {e}");
        }
    }

    Ok(())
}

/// Start the background service on an already-installed Windows system using
/// the currently running executable.
#[cfg(target_os = "windows")]
fn start_installed_service() -> anyhow::Result<bool> {
    let exe = std::env::current_exe()?;
    start_service_from_exe(&exe)
}

/// Start the background service using `exe`.
///
/// Spawns `<exe> service start` (which launches the run-wrapper with tray icon
/// as a detached process) and exits. If starting fails, falls back to console
/// mode so the user isn't left with nothing.
#[cfg(target_os = "windows")]
fn start_service_from_exe(exe: &Path) -> anyhow::Result<bool> {
    use std::os::windows::process::CommandExt;
    const CREATE_NO_WINDOW: u32 = 0x08000000;

    let status = Command::new(exe)
        .args(["service", "start"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .creation_flags(CREATE_NO_WINDOW)
        .status();

    match status {
        Ok(s) if s.success() => Ok(true), // Service started, caller should exit
        Ok(_) => {
            eprintln!("Warning: could not start Freenet service, falling back to console mode");
            Ok(false)
        }
        Err(e) => {
            eprintln!(
                "Warning: could not start Freenet service ({e}), falling back to console mode"
            );
            Ok(false)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_run_key_exe_path_handles_quoted_and_unquoted_commands() {
        assert_eq!(
            parse_run_key_exe_path(
                r#""C:\Users\Alice Smith\AppData\Local\Freenet\bin\freenet.exe" service run-wrapper"#
            ),
            Some(PathBuf::from(
                r"C:\Users\Alice Smith\AppData\Local\Freenet\bin\freenet.exe"
            ))
        );
        assert_eq!(
            parse_run_key_exe_path(r"C:\Tools\freenet.exe service run-wrapper"),
            Some(PathBuf::from(r"C:\Tools\freenet.exe"))
        );
        assert_eq!(parse_run_key_exe_path("   "), None);
        assert_eq!(parse_run_key_exe_path(r#""""#), None);
    }

    #[test]
    fn resolve_canonical_upgrade_target_does_not_hijack_custom_install_path() {
        let canonical = Path::new(r"C:\Users\Alice\AppData\Local\Freenet\bin\freenet.exe");
        let custom = Path::new(r"C:\Tools\freenet.exe");
        let eq = |a: &Path, b: &Path| {
            a.to_string_lossy()
                .eq_ignore_ascii_case(&b.to_string_lossy())
        };

        // Registered at canonical path (different casing) -> allowed.
        let canonical_upper = Path::new(r"c:\users\alice\appdata\local\freenet\bin\FREENET.EXE");
        assert_eq!(
            resolve_canonical_upgrade_target(false, Some(canonical), Some(canonical_upper), eq),
            Some(canonical.to_path_buf())
        );
        // Legacy scheduled task (no HKCU Run key) -> allowed when canonical exe exists.
        assert_eq!(
            resolve_canonical_upgrade_target(false, Some(canonical), None, eq),
            Some(canonical.to_path_buf())
        );
        // Custom HKCU Run target outside canonical dir -> refuse to hijack.
        assert_eq!(
            resolve_canonical_upgrade_target(false, Some(canonical), Some(custom), eq),
            None
        );
        // Already running inside install dir -> no upgrade needed.
        assert_eq!(
            resolve_canonical_upgrade_target(true, Some(canonical), Some(canonical), eq),
            None
        );
    }

    #[test]
    fn parse_installed_version_output_handles_current_and_legacy_formats() {
        assert_eq!(
            parse_installed_version_output(
                "Freenet version: 0.2.168 (abc1234)\nBuild timestamp: 2026-11-30\n"
            ),
            Some(Version::new(0, 2, 168))
        );
        assert_eq!(
            parse_installed_version_output("Freenet version: v1.0.0-rc.1 (deadbeef)\n"),
            Some(Version::parse("1.0.0-rc.1").unwrap())
        );
        assert_eq!(
            parse_installed_version_output("Freenet node starting\nfreenet 0.1.50\n"),
            Some(Version::new(0, 1, 50))
        );
        assert_eq!(parse_installed_version_output("unrelated output\n"), None);
        assert_eq!(
            parse_installed_version_output("freenet 0.1.50\nfreenet 0.1.51\n"),
            None
        );
    }

    #[test]
    fn decide_already_installed_action_upgrades_only_when_outside_and_strictly_newer() {
        let v_old = Version::parse("0.2.167").unwrap();
        let v_new = Version::parse("1.0.0").unwrap();
        let v_rc = Version::parse("1.0.0-rc.1").unwrap();
        let v_build_a = Version::parse("1.0.0+build.a").unwrap();
        let v_build_b = Version::parse("1.0.0+build.b").unwrap();

        // Strictly newer outside install dir -> upgrade.
        assert_eq!(
            decide_already_installed_action(false, Some(&v_new), Some(&v_old)),
            AlreadyInstalledAction::UpgradeInstalled {
                current: v_new.clone(),
                installed: v_old.clone(),
            }
        );
        assert_eq!(
            decide_already_installed_action(false, Some(&v_new), Some(&v_rc)),
            AlreadyInstalledAction::UpgradeInstalled {
                current: v_new.clone(),
                installed: v_rc.clone(),
            }
        );

        // Inside install dir -> never upgrade even if versions differ.
        assert_eq!(
            decide_already_installed_action(true, Some(&v_new), Some(&v_old)),
            AlreadyInstalledAction::StartExisting
        );

        // Same version, older version, build-metadata-only difference, or unknown -> keep existing.
        assert_eq!(
            decide_already_installed_action(false, Some(&v_new), Some(&v_new)),
            AlreadyInstalledAction::StartExisting
        );
        assert_eq!(
            decide_already_installed_action(false, Some(&v_old), Some(&v_new)),
            AlreadyInstalledAction::StartExisting
        );
        assert_eq!(
            decide_already_installed_action(false, Some(&v_build_b), Some(&v_build_a)),
            AlreadyInstalledAction::StartExisting
        );
        assert_eq!(
            decide_already_installed_action(false, Some(&v_new), None),
            AlreadyInstalledAction::StartExisting
        );
        assert_eq!(
            decide_already_installed_action(false, None, Some(&v_old)),
            AlreadyInstalledAction::StartExisting
        );
    }

    /// The setup wizard must not replace a binary that `freenet update` is
    /// replacing. A held lock is refused before the version probe, so the
    /// binary need not be a real one.
    #[test]
    fn lock_for_upgrade_fails_while_an_update_is_running() {
        let dir = tempfile::tempdir().unwrap();
        let exe = dir.path().join("freenet.exe");
        let (old, new) = (Version::new(0, 2, 167), Version::new(1, 0, 0));

        let update = crate::commands::update::lock_install(&exe).expect("lock is free");
        let Err(err) = lock_for_upgrade(&exe, &old, &new) else {
            panic!("must not upgrade during an update");
        };
        assert!(err.to_string().contains("already running"), "{err:#}");

        // Once it ends, the upgrade goes on and keeps updates out. No version
        // can be probed here, so the one the caller found stands.
        drop(update);
        let (lock, installed) = lock_for_upgrade(&exe, &old, &new)
            .expect("lock is free again")
            .expect("older version is upgraded");
        assert_eq!(installed, old);
        assert!(crate::commands::update::lock_install(&exe).is_none());
        drop(lock);
        assert!(crate::commands::update::lock_install(&exe).is_some());
    }

    /// An update that finished between the wizard's look at the installed
    /// version and its lock decides what is left to upgrade.
    #[cfg(unix)]
    #[test]
    fn lock_for_upgrade_goes_by_the_version_now_on_disk() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let exe = dir.path().join("freenet");
        let (stale, new) = (Version::new(0, 2, 167), Version::new(1, 0, 0));
        let install = |version: &str| {
            std::fs::write(
                &exe,
                format!("#!/bin/sh\necho 'Freenet version: {version} (abc1234)'\n"),
            )
            .unwrap();
            std::fs::set_permissions(&exe, std::fs::Permissions::from_mode(0o755)).unwrap();
        };

        for current_or_newer in ["1.0.0", "1.0.1"] {
            install(current_or_newer);
            assert!(
                lock_for_upgrade(&exe, &stale, &new).unwrap().is_none(),
                "{current_or_newer} must not be replaced by {new}"
            );
        }

        // Updated, but still older: the rollback copy needs the real version.
        install("0.2.170");
        let (_lock, installed) = lock_for_upgrade(&exe, &stale, &new)
            .unwrap()
            .expect("still older");
        assert_eq!(installed, Version::new(0, 2, 170));
    }

    #[cfg(unix)]
    #[test]
    fn probe_binary_version_with_timeout_parses_and_enforces_deadline() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();

        // 1. Healthy binary reporting version.
        let good = dir.path().join("freenet-good");
        std::fs::write(
            &good,
            "#!/bin/sh\necho 'Freenet version: 0.2.167 (abc1234)'\n",
        )
        .unwrap();
        std::fs::set_permissions(&good, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(
            probe_binary_version_with_timeout(&good, Duration::from_secs(2)),
            Some(Version::new(0, 2, 167))
        );

        // 2. Failing binary returns None (marker file proves it actually ran).
        let bad = dir.path().join("freenet-bad");
        let bad_marker = dir.path().join("bad-ran");
        std::fs::write(
            &bad,
            format!(
                "#!/bin/sh\necho ran > '{}'\necho 'Freenet version: 0.2.167'\nexit 1\n",
                bad_marker.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&bad, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(
            probe_binary_version_with_timeout(&bad, Duration::from_secs(2)),
            None
        );
        assert!(bad_marker.exists(), "bad probe script must have executed");

        // 3. Hanging binary is killed promptly after the deadline (exec replaces
        //    the shell so child.kill() terminates sleep with no orphan).
        let hang = dir.path().join("freenet-hang");
        let hang_marker = dir.path().join("hang-ran");
        std::fs::write(
            &hang,
            format!(
                "#!/bin/sh\necho ran > '{}'\nexec sleep 30\n",
                hang_marker.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&hang, std::fs::Permissions::from_mode(0o755)).unwrap();
        let clock = RealTime::new();
        assert_eq!(
            probe_binary_version_with_timeout(&hang, Duration::from_millis(200)),
            None
        );
        let elapsed = clock.now();
        assert!(hang_marker.exists(), "hang probe script must have executed");
        assert!(
            elapsed >= Duration::from_millis(200),
            "probe returned before timeout elapsed: {elapsed:?}"
        );
        // The marker file and `None` return carry the functional assertion;
        // this wide upper bound guards against waiting out the 30s sleep even
        // on a loaded CI runner.
        assert!(
            elapsed < Duration::from_secs(10),
            "hanging version probe must be killed promptly, took {elapsed:?}"
        );
    }

    #[test]
    fn jittered_retry_delay_stays_within_twenty_percent_band() {
        let base = Duration::from_millis(500);
        for _ in 0..32 {
            let d = jittered_retry_delay(base);
            assert!(
                d >= Duration::from_millis(400) && d <= Duration::from_millis(600),
                "jittered delay {d:?} outside +-20% of {base:?}"
            );
        }
    }
}
