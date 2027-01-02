//! System service management for Freenet.
//!
//! Supports:
//! - Linux: systemd user service (default) or system-wide service (--system),
//!   or a runit or OpenRC service where one of those, not systemd, runs the
//!   host (#5125)
//! - macOS: launchd user agent
//!
//! # Module layout
//!
//! This module is split into focused submodules:
//!
//! - `log_utils` – log file rotation helpers
//! - `single_instance` – macOS wrapper single-instance lock (flock-based)
//! - `launch_at_login` – macOS Launch at Login, plist helpers, legacy migration
//! - `cli_symlinks` – macOS first-launch `freenet`/`fdev` PATH symlink setup
//! - `disable_marker` – where the daemon-disabled marker goes and who writes it
//! - `wrapper` – process wrapper loop, state machine, log events
//! - `purge` – data purge, doctor, process-reaping
//! - `linux` – Linux/systemd service management
//! - `runit` – Linux/runit service management (Void Linux and others)
//! - `openrc` – Linux/OpenRC service management (Alpine, Gentoo and others)
//! - `mac_service` – macOS: find and stop every running Freenet, app or agent
//! - `macos` – macOS/launchd service management
//! - `windows` – Windows registry/task service management

mod cli_symlinks;
mod disable_marker;
mod launch_at_login;
mod linux;
mod log_utils;
#[cfg(any(target_os = "macos", all(test, unix)))]
mod mac_service;
mod macos;
#[cfg(target_os = "linux")]
mod openrc;
mod purge;
#[cfg(target_os = "linux")]
mod runit;
mod single_instance;
mod windows;
pub mod wrapper;

use anyhow::{Context, Result};
use clap::Subcommand;
use freenet::config::ConfigPaths;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::report::ReportCommand;
use disable_marker::MarkerSite;

#[derive(Subcommand, Debug, Clone)]
pub enum ServiceCommand {
    /// Install Freenet as a system service
    Install {
        /// Install as a system-wide service instead of a user service.
        /// Requires root. Use this for containers (LXC/Docker), headless
        /// servers, or environments without a user session bus.
        #[arg(long)]
        system: bool,
        /// Leave systemd lingering off for a user service.
        ///
        /// By default a user service enables lingering
        /// (`loginctl enable-linger <user>`) so that it keeps running without
        /// an active login session. That is what the auto-update self-heal
        /// needs on a headless server: without it, a `--user` service is
        /// stopped at logout and never catches the node's exit-42 "update
        /// needed" signal. Pass this to keep the service login-scoped instead.
        /// Has no effect on a `--system` service.
        #[arg(long)]
        no_linger: bool,
    },
    /// Uninstall the Freenet system service
    Uninstall {
        /// Uninstall the system-wide service instead of the user service
        #[arg(long)]
        system: bool,
        /// Also remove all Freenet data, config, and logs
        #[arg(long, conflicts_with = "keep_data")]
        purge: bool,
        /// Only remove the service (skip interactive prompt)
        #[arg(long, conflicts_with = "purge")]
        keep_data: bool,
    },
    /// Check the status of the Freenet service
    Status {
        /// Check the system-wide service instead of the user service
        #[arg(long)]
        system: bool,
    },
    /// Start the Freenet service
    Start {
        /// Start the system-wide service instead of the user service
        #[arg(long)]
        system: bool,
    },
    /// Stop the Freenet service
    Stop {
        /// Stop the system-wide service instead of the user service
        #[arg(long)]
        system: bool,
    },
    /// Restart the Freenet service
    Restart {
        /// Restart the system-wide service instead of the user service
        #[arg(long)]
        system: bool,
    },
    /// Disable the background daemon so it stays stopped across restarts.
    ///
    /// This writes a marker, kept across reboots, in the config directory that
    /// the node checks at startup. While it is there, `freenet network` stays
    /// idle rather than running, so systemd, launchd, or the tray wrapper
    /// cannot bring the node back on reboot or re-login. The running service is restarted so the
    /// change takes effect straight away: the supervisor stays alive and only
    /// the node stops doing work. Re-enable with `freenet service enable`.
    ///
    /// On Linux with `--system` the config directory is that of the account the
    /// service runs as, so this needs root unless you are that account.
    Disable {
        /// Target the system-wide service instead of the user service
        #[arg(long)]
        system: bool,
    },
    /// Re-enable the background daemon previously disabled with
    /// `freenet service disable`.
    ///
    /// Removes the disable marker and restarts the service so the node comes
    /// back immediately.
    Enable {
        /// Target the system-wide service instead of the user service
        #[arg(long)]
        system: bool,
    },
    /// Repair a stuck service install: point the wrapper and unit file at the
    /// current binary, kill orphaned `freenet network` processes still holding
    /// the port on an old binary, and restart cleanly. An orphan shows up as a
    /// `freenet network` process whose parent is init, so
    /// `ps -o ppid= -p <pid>` reports 1.
    /// Use this when the node looks frozen on an old version. `restart` on its
    /// own neither kills detached orphans nor refreshes the wrapper, which is
    /// why it cannot recover this state.
    // Internal: #3967.
    Doctor {
        /// Repair the system-wide service instead of the user service
        #[arg(long)]
        system: bool,
    },
    /// View service logs (follows new output)
    Logs {
        /// Show only error logs
        #[arg(long)]
        err: bool,
    },
    /// Generate a diagnostic report for debugging and, after asking, upload
    /// it (the config is redacted, user names are taken out of paths)
    Report(ReportCommand),
    /// Register or remove the freenet:// link handler.
    ///
    /// `freenet service install` registers it and `freenet service uninstall`
    /// removes it, so this is only needed for installs without the service.
    #[command(subcommand)]
    UrlHandler(super::url_handler::UrlHandlerCommand),
    /// Internal: process wrapper that manages the freenet node lifecycle.
    /// Handles auto-update (exit code 42), crash backoff, log capture,
    /// and on Windows shows a system tray icon.
    #[command(hide = true)]
    RunWrapper,
    /// Internal: write or remove the daemon-disabled marker in a config
    /// directory. `sudo freenet service disable --system` runs this as the
    /// service account.
    #[cfg(target_os = "linux")]
    #[command(hide = true)]
    DisableMarker {
        action: disable_marker::MarkerAction,
        config_dir: PathBuf,
    },
}

impl ServiceCommand {
    /// Whether this service subcommand reads node `ConfigPaths` directories.
    /// Subcommands that return `false` (notably `Install`, which may run as
    /// root via `sudo`) must never eagerly call `ConfigPathsArgs::build`, which
    /// creates node data directories under `umask(0o077)`.
    pub(crate) fn needs_config_paths(&self) -> bool {
        matches!(
            self,
            ServiceCommand::Status { .. }
                | ServiceCommand::Disable { .. }
                | ServiceCommand::Enable { .. }
                | ServiceCommand::Report(_)
        )
    }

    pub fn run(
        &self,
        version: &str,
        git_commit: &str,
        git_dirty: &str,
        build_timestamp: &str,
        named_config_dir: Option<PathBuf>,
        build_config_dirs: impl FnOnce() -> Result<Arc<ConfigPaths>>,
    ) -> Result<()> {
        // Before anything below touches the user's config directory as root.
        #[cfg(target_os = "macos")]
        if matches!(
            self,
            ServiceCommand::Install { .. }
                | ServiceCommand::Uninstall { .. }
                | ServiceCommand::Status { .. }
                | ServiceCommand::Start { .. }
                | ServiceCommand::Stop { .. }
                | ServiceCommand::Restart { .. }
                | ServiceCommand::Disable { .. }
                | ServiceCommand::Enable { .. }
                | ServiceCommand::Doctor { .. }
        ) {
            macos::refuse_root()?;
        }
        let system_marker = self.system_marker_site(named_config_dir.as_deref());
        // Not for the system service: root's own directories have no part in
        // it, and building them would create them.
        let config_dirs = if self.needs_config_paths() && system_marker.is_none() {
            Some(build_config_dirs()?)
        } else {
            None
        };
        match self {
            ServiceCommand::Install { system, no_linger } => install_service(*system, *no_linger),
            ServiceCommand::Uninstall {
                system,
                purge,
                keep_data,
            } => uninstall_service(*system, *purge, *keep_data),
            ServiceCommand::Status { system } => {
                service_status_reporting(*system, marker_site(system_marker, config_dirs))
            }
            ServiceCommand::Start { system } => start_service(*system),
            ServiceCommand::Stop { system } => stop_service(*system),
            ServiceCommand::Restart { system } => restart_service(*system),
            ServiceCommand::Disable { system } => {
                disable_daemon(*system, &marker_site(system_marker, config_dirs)?)
            }
            ServiceCommand::Enable { system } => {
                enable_daemon(*system, &marker_site(system_marker, config_dirs)?)
            }
            ServiceCommand::Doctor { system } => service_doctor(*system),
            ServiceCommand::Logs { err } => service_logs(*err),
            ServiceCommand::Report(cmd) => cmd.run(
                version,
                git_commit,
                git_dirty,
                build_timestamp,
                config_dirs.expect("Report requires ConfigPaths per needs_config_paths"),
            ),
            ServiceCommand::UrlHandler(cmd) => cmd.run(),
            ServiceCommand::RunWrapper => run_wrapper(version),
            #[cfg(target_os = "linux")]
            ServiceCommand::DisableMarker { action, config_dir } => {
                disable_marker::run_as_child(*action, config_dir)
            }
        }
    }

    /// The marker of the system-wide service, if this is a command that acts on
    /// one (see [`disable_marker`]).
    #[cfg(target_os = "linux")]
    fn system_marker_site(&self, named_dir: Option<&Path>) -> Option<Result<MarkerSite>> {
        #[allow(clippy::wildcard_enum_match_arm)] // no other command has a marker
        let (system, subcommand) = match self {
            ServiceCommand::Status { system } => (system, "status"),
            ServiceCommand::Disable { system } => (system, "disable"),
            ServiceCommand::Enable { system } => (system, "enable"),
            _ => return None,
        };
        // SAFETY: `geteuid(2)` is always safe and touches no memory.
        let euid = unsafe { libc::geteuid() };
        disable_marker::system_marker_site(
            linux::use_system_mode(*system),
            named_dir,
            euid,
            subcommand,
            linux::system_service_node,
        )
    }

    /// Only Linux has services that run as another account.
    #[cfg(not(target_os = "linux"))]
    fn system_marker_site(&self, _named_dir: Option<&Path>) -> Option<Result<MarkerSite>> {
        None
    }
}

/// The marker a status, disable or enable command acts on: the system
/// service's, else the one in the caller's own config directory.
fn marker_site(
    system_marker: Option<Result<MarkerSite>>,
    config_dirs: Option<Arc<ConfigPaths>>,
) -> Result<MarkerSite> {
    system_marker.unwrap_or_else(|| {
        let config_dirs = config_dirs.expect("ConfigPaths are built per needs_config_paths");
        Ok(MarkerSite::own(config_dirs.config_dir()))
    })
}

// ── Run-wrapper: compiled process wrapper for auto-update + tray icon ──

/// Exit codes from the freenet binary that we handle specially.
const WRAPPER_EXIT_UPDATE_NEEDED: i32 = 42;
const WRAPPER_EXIT_ALREADY_RUNNING: i32 = 43;
const WRAPPER_EXIT_PORT_IN_USE: i32 = super::auto_update::EXIT_CODE_PORT_IN_USE;

/// Internal sentinel exit codes used by the wrapper loop (never from the child).
/// Restart: skip exit-code handling and relaunch immediately.
const SENTINEL_RESTART: i32 = -1;
/// Stop: enter stopped state, wait for tray Start/Quit action.
const SENTINEL_STOP: i32 = -2;

/// Initial backoff delay after a crash (seconds).
const WRAPPER_INITIAL_BACKOFF_SECS: u64 = 10;
/// Maximum backoff delay (seconds).
const WRAPPER_MAX_BACKOFF_SECS: u64 = 300;
/// Maximum port-conflict kill-and-retry attempts before giving up.
const WRAPPER_MAX_PORT_CONFLICT_KILLS: u32 = 3;
/// Maximum consecutive failures before the wrapper gives up.
const WRAPPER_MAX_CONSECUTIVE_FAILURES: u32 = 50;
/// A child that ran at least this long before exiting was healthy, so its exit
/// starts a fresh count toward `WRAPPER_MAX_CONSECUTIVE_FAILURES`. Same value as
/// the macOS launchd script's `MIN_HEALTHY_RUNTIME`, which resets its count the
/// same way.
const WRAPPER_MIN_HEALTHY_RUNTIME_SECS: u64 = 300;

/// Dashboard URL served by the local freenet node.
#[allow(dead_code)] // Used on Windows/macOS (tray + wrapper loop)
pub(crate) const DASHBOARD_URL: &str = "http://127.0.0.1:7509/";

/// host:port pair the dashboard HTTP server listens on. Kept in sync with
/// `DASHBOARD_URL`. Not cfg-gated even though only the tray wrappers use
/// it at runtime, so the `dashboard_url_and_addr_stay_in_sync` test can
/// assert their consistency on Linux CI.
#[allow(dead_code)]
const DASHBOARD_ADDR: &str = "127.0.0.1:7509";

/// Append a line to the wrapper's own log (the wrapper process has no
/// tracing subscriber, so `tracing` output from it goes nowhere).
#[cfg(target_os = "macos")]
pub(crate) fn log_to_wrapper_log(message: &str) {
    if let Some(dir) = freenet::tracing::tracer::get_log_dir() {
        wrapper::log_wrapper_event(&dir, message);
    }
}

/// Open a URL in the default browser (platform-specific).
#[cfg(any(target_os = "windows", target_os = "macos"))]
fn open_url_in_browser(url: &str) {
    super::open_url_in_browser(url);
}

// ── First-run onboarding ──
//
// On first launch of the tray wrapper we open the local dashboard in the
// user's default browser so a new user can actually see Freenet doing
// something. Subsequent launches are silent, matching Mac menu-bar
// conventions (Docker Desktop, Dropbox, Rectangle, etc.: guide the user
// on first install, stay out of the way afterwards).
//
// The marker-file helpers are platform-independent so they can be unit-
// tested on Linux CI; the dashboard-opening thread is tray-specific.

/// Path of the first-run marker file, if we can determine a data directory.
#[allow(dead_code)] // Used by the tray wrapper on Windows/macOS only
pub(super) fn first_run_marker_path() -> Option<PathBuf> {
    dirs::data_local_dir().map(|d| d.join("freenet").join(".first-run-complete"))
}

#[allow(dead_code)]
pub(super) fn is_first_run_at(marker: &Path) -> bool {
    !marker.exists()
}

#[allow(dead_code)]
pub(super) fn mark_first_run_complete_at(marker: &Path) -> std::io::Result<()> {
    if let Some(parent) = marker.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::File::create(marker).map(|_| ())
}

/// Path of the legacy-install migration marker (issue #3943). DISTINCT from
/// the first-run/onboarding marker: a user who already launched a DMG before
/// this migration shipped has the first-run marker set but may still have the
/// racing legacy launchd agent, so the migration must NOT be gated on
/// onboarding state. The migration is its own one-shot, tracked by its own
/// marker, so it runs once for existing DMG users too.
#[allow(dead_code)]
pub(super) fn legacy_migration_marker_path() -> Option<PathBuf> {
    dirs::data_local_dir().map(|d| d.join("freenet").join(".legacy-migration-complete"))
}

/// Path of the marker a first launch from the disk image leaves so that the
/// installed app still registers Launch at Login. See
/// `launch_at_login::claim_launch_at_login_onboarding`.
#[allow(dead_code)]
pub(super) fn launch_at_login_pending_marker_path() -> Option<PathBuf> {
    dirs::data_local_dir().map(|d| d.join("freenet").join(".launch-at-login-pending"))
}

/// Path of the CLI-symlink setup marker (`freenet`/`fdev` on `PATH` via
/// `/usr/local/bin`). Same reasoning as `legacy_migration_marker_path`: a
/// user who already onboarded via an older DMG has the first-run marker set
/// but never got a CLI symlink, so this cannot be gated on onboarding state
/// either. Its own one-shot marker, so the symlink setup runs exactly once per
/// install, whether the user is on their very first launch (the only one that
/// may ask for a password, #5321) or upgrading from a build that predates this
/// feature.
/// See `service::cli_symlinks`.
#[allow(dead_code)]
pub(super) fn cli_symlinks_marker_path() -> Option<PathBuf> {
    dirs::data_local_dir().map(|d| d.join("freenet").join(".cli-symlinks-setup-attempted"))
}

#[cfg(any(target_os = "windows", target_os = "macos"))]
pub(super) fn dashboard_port_is_listening() -> bool {
    use std::net::TcpStream;
    use std::time::Duration;
    let Ok(addr) = DASHBOARD_ADDR.parse::<std::net::SocketAddr>() else {
        return false;
    };
    TcpStream::connect_timeout(&addr, Duration::from_millis(500)).is_ok()
}

// ── Platform dispatch functions ──────────────────────────────────────────────
//
// These thin wrappers dispatch to the platform-specific submodule (linux,
// macos, windows) or the purge/wrapper submodule. They live at this module
// level so `ServiceCommand::run` can call them without qualification, and
// so `use super::*` in the tests block pulls them all into scope.

#[cfg(target_os = "linux")]
fn install_service(system: bool, no_linger: bool) -> Result<()> {
    linux::install_service(system, no_linger)
}
#[cfg(target_os = "macos")]
fn install_service(system: bool, _no_linger: bool) -> Result<()> {
    // Lingering is a systemd concept; macOS launchd has no equivalent.
    macos::install_service(system)
}
#[cfg(target_os = "windows")]
fn install_service(system: bool, _no_linger: bool) -> Result<()> {
    // Lingering is a systemd concept; Windows has no equivalent.
    windows::install_service(system)
}

#[cfg(target_os = "linux")]
fn uninstall_service(system: bool, purge: bool, keep_data: bool) -> Result<()> {
    linux::uninstall_service(system, purge, keep_data)
}
#[cfg(target_os = "macos")]
fn uninstall_service(system: bool, purge: bool, keep_data: bool) -> Result<()> {
    macos::uninstall_service(system, purge, keep_data)
}
#[cfg(target_os = "windows")]
fn uninstall_service(system: bool, purge: bool, keep_data: bool) -> Result<()> {
    windows::uninstall_service(system, purge, keep_data)
}

#[cfg(target_os = "linux")]
fn service_status(system: bool) -> Result<()> {
    linux::service_status(system)
}
#[cfg(target_os = "macos")]
fn service_status(system: bool) -> Result<()> {
    macos::service_status(system)
}
#[cfg(target_os = "windows")]
fn service_status(system: bool) -> Result<()> {
    windows::service_status(system)
}

#[cfg(target_os = "linux")]
fn start_service(system: bool) -> Result<()> {
    linux::start_service(system)
}
#[cfg(target_os = "macos")]
fn start_service(system: bool) -> Result<()> {
    macos::start_service(system)
}
#[cfg(target_os = "windows")]
fn start_service(system: bool) -> Result<()> {
    windows::start_service(system)
}

#[cfg(target_os = "linux")]
fn stop_service(system: bool) -> Result<()> {
    linux::stop_service(system)
}
#[cfg(target_os = "macos")]
fn stop_service(system: bool) -> Result<()> {
    macos::stop_service(system)
}
#[cfg(target_os = "windows")]
fn stop_service(system: bool) -> Result<()> {
    windows::stop_service(system)
}

#[cfg(target_os = "linux")]
fn restart_service(system: bool) -> Result<()> {
    linux::restart_service(system)
}
#[cfg(target_os = "macos")]
fn restart_service(system: bool) -> Result<()> {
    macos::restart_service(system)
}
#[cfg(target_os = "windows")]
fn restart_service(system: bool) -> Result<()> {
    windows::restart_service(system)
}

/// Restart the service without announcing that the node came up.
///
/// `disable_daemon` restarts the service purely so the supervisor re-reads the
/// disable marker and the node parks in its idle state. The normal
/// `restart_service` ends by printing "started" plus the dashboard URL, which
/// is false there: nothing is listening on 7509 once the marker is honored.
#[cfg(target_os = "linux")]
fn restart_service_quiet(system: bool) -> Result<()> {
    linux::restart_service_quiet(system)
}
#[cfg(target_os = "macos")]
fn restart_service_quiet(system: bool) -> Result<()> {
    macos::restart_service_quiet(system)
}
#[cfg(target_os = "windows")]
fn restart_service_quiet(system: bool) -> Result<()> {
    windows::restart_service_quiet(system)
}

#[cfg(target_os = "linux")]
fn service_logs(error_only: bool) -> Result<()> {
    linux::service_logs(error_only)
}
#[cfg(target_os = "macos")]
fn service_logs(error_only: bool) -> Result<()> {
    macos::service_logs(error_only)
}
#[cfg(target_os = "windows")]
fn service_logs(error_only: bool) -> Result<()> {
    windows::service_logs(error_only)
}

fn service_doctor(system: bool) -> Result<()> {
    purge::service_doctor(system)
}

// ── Persistent daemon enable/disable ──────────────────────────────────────────
//
// These are platform-independent: the disable state is a marker file in the
// config dir (see `super::daemon_control`), honored by `freenet network` itself
// at startup, so it works the same whether the node is supervised by systemd, a
// launchd agent, or the tray wrapper. The `system` flag selects which service to
// restart so the change takes effect without waiting for a reboot and, on Linux,
// whose config dir holds the marker (see `disable_marker`).

/// `freenet service disable`: write the persistent disable marker, then restart
/// the running service so the node drops into its idle state immediately.
fn disable_daemon(system: bool, marker: &MarkerSite) -> Result<()> {
    // An error here must end the command: restarting a node that has no marker
    // starts it.
    let already = marker.disable()?;

    if already {
        println!("Freenet background daemon was already disabled.");
    } else {
        println!(
            "Freenet background daemon disabled. It will stay stopped across restarts and \
             reboots until you run `{}`.",
            marker.enable_command()
        );
    }
    println!("Marker: {}", marker.path().display());

    // Best-effort: restart the (still-supervised) service so the node re-reads
    // the marker and stops serving now instead of at the next reboot/relaunch.
    // The supervisor stays alive; only the node child goes idle. If no service
    // is installed/running, say so rather than failing the command — the marker
    // is written and will take effect the next time the node starts.
    //
    // Deliberately the *quiet* restart: the normal one signs off with "started"
    // and a dashboard URL, which is exactly wrong here — the node comes back up
    // only to read the marker and park idle, with nothing listening on 7509.
    match restart_service_quiet(system) {
        Ok(()) => {
            println!("Service restarted; the node is now idle and off the network.");
        }
        Err(e) => {
            println!(
                "Note: could not restart the running service ({e}). The daemon will enter its \
                 disabled state the next time it starts."
            );
        }
    }
    Ok(())
}

/// Remove a daemon-disabled marker an older CLI wrote to the legacy Roaming
/// config dir on Windows (see `freenet::config::legacy_cli_config_dir`). The
/// node never read that marker, so it never disabled anything; clearing it
/// only stops `status` from reporting it. Best-effort: returns the removed
/// marker's path, if any.
fn clear_legacy_disabled_marker(legacy_dir: Option<&Path>) -> Option<PathBuf> {
    let legacy_dir = legacy_dir?;
    let marker = super::daemon_control::disabled_marker_path(legacy_dir);
    match super::daemon_control::remove_disabled_marker(legacy_dir) {
        Ok(true) => Some(marker),
        Ok(false) => None,
        Err(e) => {
            println!(
                "Note: could not remove the stale disable marker {} ({e}); it has no effect \
                 and can be deleted by hand.",
                marker.display()
            );
            None
        }
    }
}

/// The legacy-dir disable marker, if one exists while the node's own marker
/// does not (see [`clear_legacy_disabled_marker`]).
fn stale_legacy_disabled_marker(config_dir: &Path, legacy_dir: Option<&Path>) -> Option<PathBuf> {
    let legacy_dir = legacy_dir?;
    (!super::daemon_control::is_daemon_disabled(config_dir)
        && super::daemon_control::is_daemon_disabled(legacy_dir))
    .then(|| super::daemon_control::disabled_marker_path(legacy_dir))
}

/// `freenet service enable`: remove the disable marker, then restart the service
/// so the node comes back immediately.
fn enable_daemon(system: bool, marker: &MarkerSite) -> Result<()> {
    let was_disabled = marker.enable()?;
    let legacy_dir = freenet::config::legacy_cli_config_dir(marker.config_dir());
    if let Some(stale) = clear_legacy_disabled_marker(legacy_dir.as_deref()) {
        println!(
            "Removed a disable marker an older version left at {} (it had no effect).",
            stale.display()
        );
    }

    if !was_disabled {
        println!("Freenet background daemon was not disabled; nothing to do.");
        return Ok(());
    }

    println!("Freenet background daemon re-enabled.");
    // Best-effort: restart so the node picks up the change now. If no service is
    // installed, tell the user how to start it manually.
    match restart_service(system) {
        Ok(()) => {}
        Err(e) => {
            println!(
                "Note: could not restart the service ({e}). Start it with \
                 `freenet service start` (or launch `freenet network` manually)."
            );
        }
    }
    Ok(())
}

/// `freenet service status`, augmented with the persistent-disable state. When
/// the daemon is disabled the underlying service may still report "active"
/// (a supervised-but-idle node), so surface the disable explicitly first.
///
/// Not knowing whether the node is disabled does not stop the status report.
fn service_status_reporting(system: bool, marker: Result<MarkerSite>) -> Result<()> {
    let state = marker.and_then(|marker| {
        let disabled = marker
            .is_disabled()
            .with_context(|| format!("could not look for {}", marker.path().display()))?;
        Ok((marker, disabled))
    });
    match state {
        Err(e) => eprintln!("Note: cannot tell whether the node is disabled: {e:#}"),
        Ok((marker, true)) => {
            println!("Freenet background daemon: DISABLED (via `freenet service disable`).");
            println!("The node stays idle and will not join the network until you re-enable it:");
            println!("    {}", marker.enable_command());
            println!("Marker: {}", marker.path().display());
            println!();
        }
        Ok((marker, false)) => {
            let legacy_dir = freenet::config::legacy_cli_config_dir(marker.config_dir());
            if let Some(stale) =
                stale_legacy_disabled_marker(marker.config_dir(), legacy_dir.as_deref())
            {
                println!(
                    "Note: an older version wrote a disable marker to {}, where the node never \
                     looked, so the daemon is NOT disabled. `freenet service enable` removes it; \
                     run `freenet service disable` again if you meant to disable it.",
                    stale.display()
                );
                println!();
            }
        }
    }
    service_status(system)
}
fn run_wrapper(version: &str) -> Result<()> {
    wrapper::run_wrapper(version)
}

/// Public wrapper for use by the `uninstall` command.
pub fn purge_data(home_override: Option<&std::path::Path>) -> Result<()> {
    purge::purge_data(home_override)
}

// Re-exports for the `update` command and other callers outside this module.
pub(crate) use log_utils::find_latest_log_file;
pub use purge::remove_dir_if_empty_pub;
pub use purge::should_purge;

#[cfg(target_os = "linux")]
pub use linux::generate_system_service_file;
#[cfg(target_os = "linux")]
pub use linux::generate_user_service_file;
#[cfg(target_os = "linux")]
pub(crate) use linux::{
    SYSTEM_UNIT_FILE_MODE, UpdatedService, copy_regular_file_nofollow,
    ensure_regular_file_readable_for_euid, resolve_and_remove_service, restart_updated_service,
    write_regular_file_nofollow,
};
#[cfg(all(test, target_os = "linux"))]
pub(crate) use linux::{
    generate_system_service_file_with_memory_max, generate_user_service_file_with_memory_max,
};
#[cfg(all(test, target_os = "linux"))]
use linux::{host_unit_memory_max, unit_memory_max};

#[cfg(target_os = "macos")]
pub(crate) use cli_symlinks::{is_app_cli_link, remove_installed_cli_symlinks};
#[cfg(target_os = "macos")]
pub use macos::generate_wrapper_script;
#[cfg(target_os = "macos")]
pub use macos::stop_and_remove_service;
#[cfg(target_os = "macos")]
pub(crate) use macos::{installed_app, legacy_agent_loaded, restart_legacy_agent};

// Re-exports for tray.rs (Launch at Login toggle and state query).
#[cfg(target_os = "macos")]
pub(crate) use cli_symlinks::is_durable_app_path;
#[cfg(target_os = "macos")]
pub(crate) use launch_at_login::{
    ToggleLaunchAtLoginOutcome, disable_launch_at_login, enable_launch_at_login,
    explain_launch_at_login_needs_install, is_launch_at_login_enabled,
    toggle_launch_at_login_outcome,
};
// For freenet.rs and uninstall.rs, which have to run on every platform.
pub(crate) use launch_at_login::{is_macos_app_launch, macos_app_bundle_path};

// Re-exports for update.rs (macOS plist generation).
#[cfg(target_os = "macos")]
pub(crate) use macos::generate_plist;

#[cfg(target_os = "windows")]
pub(crate) use windows::kill_freenet_service_processes;
#[cfg(target_os = "windows")]
pub use windows::stop_and_remove_service;

// Fallback for unsupported platforms
#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
fn install_service(_system: bool, _no_linger: bool) -> Result<()> {
    anyhow::bail!("Service installation is not supported on this platform")
}

#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
pub fn stop_and_remove_service(_system: bool) -> Result<bool> {
    Ok(false)
}

#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
fn uninstall_service(_system: bool, _purge: bool, _keep_data: bool) -> Result<()> {
    anyhow::bail!("Service management is not supported on this platform")
}

#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
fn service_status(_system: bool) -> Result<()> {
    anyhow::bail!("Service management is not supported on this platform")
}

#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
fn start_service(_system: bool) -> Result<()> {
    anyhow::bail!("Service management is not supported on this platform")
}

#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
fn stop_service(_system: bool) -> Result<()> {
    anyhow::bail!("Service management is not supported on this platform")
}

#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
fn restart_service(_system: bool) -> Result<()> {
    anyhow::bail!("Service management is not supported on this platform")
}

#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
fn restart_service_quiet(_system: bool) -> Result<()> {
    anyhow::bail!("Service management is not supported on this platform")
}

#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
fn service_logs(_error_only: bool) -> Result<()> {
    anyhow::bail!("Service management is not supported on this platform")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `OOMPolicy=continue` must sit inside `[Service]` (not `[Unit]` or
    /// `[Install]`, where systemd would ignore it).
    #[cfg(target_os = "linux")]
    fn assert_oom_policy_in_service_section(unit: &str) {
        let service_start = unit.find("\n[Service]\n").expect("[Service] section");
        let install_start = unit.find("\n[Install]\n").expect("[Install] section");
        let pos = unit
            .find("\nOOMPolicy=continue\n")
            .expect("unit must contain OOMPolicy=continue");
        assert!(
            service_start < pos && pos < install_start,
            "OOMPolicy=continue must be inside [Service]"
        );
    }

    /// Regression guard for the service.rs submodule split: it dropped
    /// `spawn_first_run_dashboard_opener` entirely (only the call site
    /// survived) and left several Windows-only items unimported, breaking the
    /// Windows build. Linux CI compiles none of those `#[cfg(windows)]` paths,
    /// so the breakage shipped to `main` silently. These source-scrape pins run
    /// on every platform and fail fast if the Windows-critical wiring is
    /// dropped again.
    #[test]
    fn windows_first_run_wiring_is_present() {
        let wrapper = include_str!("service/wrapper.rs");
        assert!(
            wrapper.contains("fn spawn_first_run_dashboard_opener("),
            "wrapper.rs must define spawn_first_run_dashboard_opener — the split \
             dropped it, breaking the Windows build."
        );
        assert!(
            wrapper.contains("use super::single_instance::FIRST_RUN_OPENER_SPAWNED;"),
            "wrapper.rs must import FIRST_RUN_OPENER_SPAWNED from single_instance."
        );
        let windows = include_str!("service/windows.rs");
        assert!(
            windows.contains("use super::log_utils::find_latest_log_file;"),
            "windows.rs must import find_latest_log_file from log_utils."
        );
    }

    /// Extract the body of a top-level function from `signature` to its
    /// matching closing `}`, skipping string and char literals, per `AGENTS.md`
    /// source-scrape hygiene.
    fn fn_body<'a>(src: &'a str, signature: &str) -> &'a str {
        let start = src
            .find(signature)
            .unwrap_or_else(|| panic!("missing function signature: {signature}"));
        let after_sig = &src[start..];
        let open_rel = after_sig
            .find('{')
            .unwrap_or_else(|| panic!("missing opening brace for: {signature}"));
        let bytes = after_sig.as_bytes();
        let slice = &bytes[open_rel..];
        let mut depth = 0usize;
        let mut in_str = false;
        let mut escape = false;
        let mut i = 0usize;
        while i < slice.len() {
            let b = slice[i];
            if in_str {
                if escape {
                    escape = false;
                } else if b == b'\\' {
                    escape = true;
                } else if b == b'"' {
                    in_str = false;
                }
                i += 1;
                continue;
            }
            // Skip char literals like `'"'`, `'{'`, `'}'`, `'\''` (without
            // confusing Rust lifetime tokens like `'a`).
            if b == b'\'' {
                if i + 3 < slice.len() && slice[i + 1] == b'\\' && slice[i + 3] == b'\'' {
                    i += 4;
                    continue;
                }
                if i + 2 < slice.len() && slice[i + 2] == b'\'' {
                    i += 3;
                    continue;
                }
            }
            match b {
                b'"' => in_str = true,
                b'{' => depth += 1,
                b'}' => {
                    depth -= 1;
                    if depth == 0 {
                        return &after_sig[..open_rel + i + 1];
                    }
                }
                _ => {}
            }
            i += 1;
        }
        panic!("unterminated function body for: {signature}");
    }

    /// Regression pin for the ordering invariant the single-instance guard
    /// depends on (#5132, #6097): `acquire_wrapper_single_instance_lock` MUST
    /// run before `run_wrapper_loop` (and its startup `kill_stale_freenet_processes`),
    /// and `drain_pre_spawn_tray_actions` must honor any buffered Quit/Stop click
    /// before marking `WrapperStatus::Running` and spawning the node. Mirrors
    /// `windows_first_run_wiring_is_present` and runs on every platform.
    #[test]
    fn wrapper_lock_is_acquired_before_killing_stale_processes() {
        let wrapper = include_str!("service/wrapper.rs");
        let run_wrapper_body = fn_body(wrapper, "pub(super) fn run_wrapper(");
        let acquire_pos = run_wrapper_body
            .find("acquire_wrapper_single_instance_lock()")
            .expect("run_wrapper must call acquire_wrapper_single_instance_lock");
        let loop_call_pos = run_wrapper_body
            .find("run_wrapper_loop(")
            .expect("run_wrapper must invoke run_wrapper_loop");
        assert!(
            acquire_pos < loop_call_pos,
            "acquire_wrapper_single_instance_lock must run BEFORE \
             run_wrapper_loop (and its startup kill_stale_freenet_processes) in \
             run_wrapper, or a second wrapper can kill the first wrapper's live \
             backend before the guard has a chance to detect it and exit"
        );
        assert!(
            !run_wrapper_body.contains("kill_stale_freenet_processes("),
            "startup kill_stale_freenet_processes must run inside run_wrapper_loop \
             (after the single-instance lock and on the Quit-interruptible background thread)"
        );
        let loop_body = fn_body(wrapper, "fn run_wrapper_loop(");
        let loop_kill_pos = loop_body
            .find("kill_stale_freenet_processes(log_dir,")
            .expect("run_wrapper_loop must call kill_stale_freenet_processes");
        let loop_main_pos = loop_body
            .find("loop {")
            .expect("run_wrapper_loop must contain its main supervisor loop");
        assert!(
            loop_kill_pos < loop_main_pos,
            "startup kill_stale_freenet_processes must run at the start of \
             run_wrapper_loop before the first node spawn"
        );
        let main_loop = &loop_body[loop_main_pos..];
        let drain_pos = main_loop
            .find("drain_pre_spawn_tray_actions(")
            .expect("run_wrapper_loop main loop must drain pre-spawn tray actions");
        let running_pos = main_loop
            .find("WrapperStatus::Running")
            .expect("run_wrapper_loop main loop must notify WrapperStatus::Running");
        assert!(
            drain_pos < running_pos,
            "drain_pre_spawn_tray_actions must run before WrapperStatus::Running and node spawn"
        );
    }

    // Pull test-helper functions from submodules that are not re-exported at the
    // service.rs level (they are pub(super) in their submodule, making them
    // visible here via explicit `use`).
    #[allow(unused_imports)]
    use super::launch_at_login::*;
    #[allow(unused_imports)]
    use super::linux::*;
    #[allow(unused_imports)]
    use super::log_utils::*;
    #[allow(unused_imports)]
    use super::macos::*;
    #[allow(unused_imports)]
    use super::purge::*;
    #[allow(unused_imports)]
    use super::single_instance::*;
    #[allow(unused_imports)]
    use super::windows::*;
    #[allow(unused_imports)]
    use super::wrapper::*;
    use std::path::PathBuf;

    /// Return the section header (e.g. `[Unit]`, `[Service]`) that a given `key=`
    /// directive line appears under in a generated systemd unit, or `None` if the
    /// directive is absent. Comment lines (`# ...`) and the directive's value are
    /// ignored — only a line that *starts* with `{key}=` counts.
    ///
    /// Used to assert `StartLimitAction` lives in `[Unit]` (#4551): systemd SILENTLY
    /// IGNORES the `StartLimit*` directives when placed in `[Service]`, so a substring
    /// check that only proves the key *exists* would pass even with the limiter knob
    /// disabled. (The `[Unit]` placement of `StartLimitBurst`/`StartLimitIntervalSec`
    /// themselves is asserted by the linux.rs unit tests added in #4570.)
    #[cfg(target_os = "linux")]
    fn section_of_directive(unit: &str, key: &str) -> Option<String> {
        let prefix = format!("{key}=");
        let mut current: Option<String> = None;
        for line in unit.lines() {
            let trimmed = line.trim();
            if trimmed.starts_with('[') && trimmed.ends_with(']') && !trimmed.contains(' ') {
                current = Some(trimmed.to_string());
            } else if trimmed.starts_with(&prefix) {
                return current;
            }
        }
        None
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn section_of_directive_parses_sections() {
        let unit = "[Unit]\nDescription=x\nStartLimitBurst=5\n\n[Service]\nType=simple\n# StartLimitBurst=99 in a comment must be ignored\nExecStart=/bin/freenet network\n";
        assert_eq!(
            section_of_directive(unit, "Description").as_deref(),
            Some("[Unit]")
        );
        assert_eq!(
            section_of_directive(unit, "StartLimitBurst").as_deref(),
            Some("[Unit]")
        );
        assert_eq!(
            section_of_directive(unit, "Type").as_deref(),
            Some("[Service]")
        );
        assert_eq!(
            section_of_directive(unit, "ExecStart").as_deref(),
            Some("[Service]")
        );
        assert_eq!(section_of_directive(unit, "Nonexistent"), None);
    }

    #[test]
    fn command_line_args_strips_quoted_executable_path() {
        assert_eq!(
            command_line_args("\"C:\\Program Files\\Freenet\\freenet.exe\" service run-wrapper"),
            "service run-wrapper"
        );
        // Quoted path, no arguments — the GUI installer launched by Explorer.
        assert_eq!(
            command_line_args("\"C:\\Users\\me\\Downloads\\freenet.exe\""),
            ""
        );
    }

    #[test]
    fn command_line_args_strips_unquoted_executable_path() {
        assert_eq!(command_line_args("C:\\bin\\freenet.exe network"), "network");
        assert_eq!(command_line_args("freenet.exe"), "");
    }

    #[test]
    fn command_line_args_handles_degenerate_input() {
        // Empty and whitespace-only input.
        assert_eq!(command_line_args(""), "");
        assert_eq!(command_line_args("   "), "");
        // A leading quote with no closing quote — must not panic, yields "".
        assert_eq!(command_line_args("\"C:\\bin\\freenet.exe network"), "");
    }

    #[test]
    fn classify_freenet_process_identifies_wrapper_and_node() {
        assert_eq!(
            classify_freenet_process(
                "\"C:\\Users\\me\\AppData\\Local\\Freenet\\bin\\freenet.exe\" service run-wrapper"
            ),
            Some(FreenetServiceProcess::Wrapper)
        );
        assert_eq!(
            classify_freenet_process(
                "\"C:\\Users\\me\\AppData\\Local\\Freenet\\bin\\freenet.exe\" network"
            ),
            Some(FreenetServiceProcess::Node)
        );
    }

    /// Regression test for issue #4205: the Windows GUI installer is launched
    /// with no subcommand, so it must never be classified as a service
    /// process — otherwise the install-time `service stop` step kills the
    /// installer itself before anything is installed.
    #[test]
    fn classify_freenet_process_spares_installer_and_other_commands() {
        // GUI installer: double-clicked freenet.exe, no arguments.
        assert_eq!(
            classify_freenet_process("\"C:\\Users\\me\\Downloads\\freenet.exe\""),
            None
        );
        // The `service stop` child process that triggers the kill.
        assert_eq!(
            classify_freenet_process("\"C:\\Users\\me\\Downloads\\freenet.exe\" service stop"),
            None
        );
        // A concurrent self-update must not be killed.
        assert_eq!(
            classify_freenet_process("\"C:\\Program Files\\Freenet\\freenet.exe\" update"),
            None
        );
        // An install path that merely contains the word "network" — the
        // quoted exe path is stripped, so this must not match.
        assert_eq!(
            classify_freenet_process("\"C:\\Users\\me\\My Network Tools\\freenet.exe\""),
            None
        );
    }

    /// `network` / `run-wrapper` must only match as the subcommand (the first
    /// argument token), never as an option value or later argument —
    /// otherwise an unrelated `freenet` CLI invocation would be killed.
    #[test]
    fn classify_freenet_process_matches_subcommand_prefix_only() {
        // `network` appearing as an option value, not the subcommand.
        assert_eq!(
            classify_freenet_process("\"C:\\bin\\freenet.exe\" local --config-dir network"),
            None
        );
        // `run-wrapper` only counts immediately after the `service` subcommand.
        assert_eq!(
            classify_freenet_process("\"C:\\bin\\freenet.exe\" service stop run-wrapper"),
            None
        );
        // The real node spawn has `network` as the first token.
        assert_eq!(
            classify_freenet_process("\"C:\\bin\\freenet.exe\" network"),
            Some(FreenetServiceProcess::Node)
        );
    }

    #[test]
    fn parse_freenet_process_listing_extracts_pid_and_command_line() {
        let stdout = "1234\t\"C:\\bin\\freenet.exe\" service run-wrapper\r\n\
                      5678\t\"C:\\bin\\freenet.exe\" network\r\n\
                      9012\t\"C:\\Users\\me\\Downloads\\freenet.exe\"\r\n";
        assert_eq!(
            parse_freenet_process_listing(stdout),
            vec![
                (
                    1234u32,
                    "\"C:\\bin\\freenet.exe\" service run-wrapper".to_string()
                ),
                (5678u32, "\"C:\\bin\\freenet.exe\" network".to_string()),
                (
                    9012u32,
                    "\"C:\\Users\\me\\Downloads\\freenet.exe\"".to_string()
                ),
            ]
        );
    }

    #[test]
    fn parse_freenet_process_listing_skips_blank_and_malformed_lines() {
        // A process whose CommandLine could not be read prints just its PID;
        // blank lines and non-numeric lines must be ignored.
        assert_eq!(
            parse_freenet_process_listing("4242\t\r\n\r\nnot-a-pid\tsomething\r\n"),
            vec![(4242u32, String::new())]
        );
    }

    #[test]
    fn has_running_service_process_ignores_self_and_cli_commands() {
        assert!(!has_running_service_process(&[], 4242));

        let only_self = vec![(
            4242u32,
            "\"C:\\Users\\me\\AppData\\Local\\Freenet\\bin\\freenet.exe\" service status"
                .to_string(),
        )];
        assert!(!has_running_service_process(&only_self, 4242));

        let installer_and_cli = vec![
            (
                4242u32,
                "\"C:\\bin\\freenet.exe\" service status".to_string(),
            ),
            (
                5000u32,
                "\"C:\\Users\\me\\Downloads\\freenet.exe\"".to_string(),
            ),
            (5001u32, "\"C:\\bin\\freenet.exe\" update".to_string()),
            // Unreadable CommandLine (e.g. another user) yields an empty string.
            (5002u32, String::new()),
        ];
        assert!(!has_running_service_process(&installer_and_cli, 4242));

        let with_wrapper = vec![
            (
                4242u32,
                "\"C:\\bin\\freenet.exe\" service status".to_string(),
            ),
            (
                6000u32,
                "\"C:\\bin\\freenet.exe\" service run-wrapper".to_string(),
            ),
        ];
        assert!(has_running_service_process(&with_wrapper, 4242));

        let with_node = vec![(7000u32, "\"C:\\bin\\freenet.exe\" network".to_string())];
        assert!(has_running_service_process(&with_node, 4242));
        // Defensive: never report our own PID even if its command line looked like a node.
        assert!(!has_running_service_process(&with_node, 7000));
    }

    /// A Freenet started as administrator hides its command line from a normal
    /// prompt. The uninstall must not take it for "nothing runs".
    #[test]
    fn service_process_in_cannot_tell_without_a_command_line() {
        let own = (1u32, "\"C:\\bin\\freenet.exe\" uninstall".to_string());
        let installer = (2u32, "\"C:\\Downloads\\freenet.exe\"".to_string());
        let node = (3u32, "\"C:\\bin\\freenet.exe\" network".to_string());
        let unreadable = (4u32, String::new());

        assert_eq!(service_process_in(&[], 1), Some(false));
        let quiet = [own.clone(), installer];
        assert_eq!(service_process_in(&quiet, 1), Some(false));
        let hidden = [own.clone(), unreadable.clone()];
        assert_eq!(service_process_in(&hidden, 1), None);
        // Our own command line does not matter.
        assert_eq!(service_process_in(&hidden[1..], 4), Some(false));
        assert_eq!(service_process_in(&[own, unreadable, node], 1), Some(true));
    }

    /// The uninstall deletes the node's files only after this says yes, so a
    /// process that stays and a listing that fails must both be a no.
    #[test]
    fn confirm_stopped_needs_a_listing_without_freenet() {
        let check = |answers: &[Option<bool>]| {
            let mut calls = 0;
            let stopped = confirm_stopped(
                || {
                    let answer = answers[calls.min(answers.len() - 1)];
                    calls += 1;
                    answer
                },
                || {},
            );
            (stopped, calls)
        };
        assert_eq!(check(&[Some(false)]), (true, 1));
        assert_eq!(check(&[Some(true), None, Some(false)]), (true, 3));
        assert_eq!(check(&[Some(true)]), (false, 10));
        assert_eq!(check(&[None]), (false, 10));
    }

    #[test]
    fn tasklist_csv_has_other_freenet_excludes_current_pid() {
        assert!(!tasklist_csv_has_other_freenet("", 4242));

        let only_self = "\"freenet.exe\",\"4242\",\"Console\",\"1\",\"12,345 K\"\r\n";
        assert!(!tasklist_csv_has_other_freenet(only_self, 4242));

        let other_images = "\"notepad.exe\",\"9999\",\"Console\",\"1\",\"5,000 K\"\r\n\
                            \"freenet-helper.exe\",\"8888\",\"Console\",\"1\",\"5,000 K\"\r\n";
        assert!(!tasklist_csv_has_other_freenet(other_images, 4242));

        let no_tasks = "INFO: No tasks are running which match the specified criteria.\r\n";
        assert!(!tasklist_csv_has_other_freenet(no_tasks, 4242));

        let with_other = "\"freenet.exe\",\"4242\",\"Console\",\"1\",\"12,345 K\"\r\n\
                          \"FREENET.EXE\",\"9999\",\"Console\",\"1\",\"64,000 K\"\r\n";
        assert!(tasklist_csv_has_other_freenet(with_other, 4242));

        let malformed = "\"freenet.exe\",\"not-a-pid\",\"Console\"\r\n\r\n";
        assert!(!tasklist_csv_has_other_freenet(malformed, 4242));
    }

    #[test]
    fn system_service_start_command_uses_full_path_and_quotes_when_needed() {
        assert_eq!(
            system_service_start_command(Path::new("/home/alice/.local/bin/freenet")),
            "sudo /home/alice/.local/bin/freenet service start --system"
        );
        assert_eq!(
            system_service_command(Path::new("/home/alice/.local/bin/freenet"), "install"),
            "sudo /home/alice/.local/bin/freenet service install --system"
        );
        assert_eq!(
            system_service_start_command(Path::new("/home/alice smith/.local/bin/freenet")),
            "sudo '/home/alice smith/.local/bin/freenet' service start --system"
        );
        assert_eq!(
            system_service_start_command(Path::new("/home/o'brien/.local/bin/freenet")),
            "sudo '/home/o'\\''brien/.local/bin/freenet' service start --system"
        );
        assert_eq!(
            system_service_start_command(Path::new("/tmp/$HOME;id/freenet")),
            "sudo '/tmp/$HOME;id/freenet' service start --system"
        );
        assert_eq!(
            system_service_start_command(Path::new("")),
            "sudo '' service start --system"
        );
        assert_eq!(
            system_service_start_command(Path::new("-weird")),
            "sudo -- -weird service start --system"
        );
    }

    /// Flock-level regression test for the dup-tray bug observed in
    /// phase-1 smoke test 2026-04-22. Uses a dedicated path inside a
    /// temp directory instead of `~/Library/Caches/Freenet/wrapper.lock`
    /// so parallel tests (and CI) don't interfere. `flock` has
    /// identical semantics on Linux and macOS, so this test exercises
    /// the exact mechanism the production path uses even though the
    /// production path is macOS-only.
    #[cfg(unix)]
    fn try_acquire_flock_at(path: &Path) -> Option<std::fs::File> {
        use std::os::unix::io::AsRawFd;
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(path)
            .unwrap();
        // SAFETY: file is a valid open fd owned by `file`; flock is safe to call on any fd.
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc == 0 { Some(file) } else { None }
    }

    #[test]
    #[cfg(unix)]
    fn wrapper_lock_is_exclusive() {
        // Two acquirers of the same lockfile: first wins, second fails.
        // This is the invariant the dup-tray fix relies on. If a future
        // refactor turns the lock into a shared lock, or swaps LOCK_NB
        // for blocking, this test fails.
        //
        // Run in a child process (this binary re-executed, filtered to this
        // test): any test in this process that spawns a program holds a
        // copy of our descriptor between its fork and its exec, which keeps
        // the flock past the drop below. Under plain `cargo test` that made
        // the last assertion fail about once in a hundred full runs.
        const CHILD: &str = "FREENET_TEST_WRAPPER_LOCK_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "commands::service::tests::wrapper_lock_is_exclusive",
                    "--exact",
                    "--test-threads",
                    "1",
                ])
                .env(CHILD, "1")
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .output()
                .expect("re-execute the test binary");
            let out = String::from_utf8_lossy(&status.stdout);
            assert!(
                status.status.success() && out.contains("1 passed"),
                "the child run failed or ran nothing: {out}{}",
                String::from_utf8_lossy(&status.stderr)
            );
            return;
        }
        let tmp = tempfile::tempdir().unwrap();
        let lock_path = tmp.path().join("wrapper.lock");

        let holder =
            try_acquire_flock_at(&lock_path).expect("first acquire must succeed on an unheld lock");
        assert!(
            try_acquire_flock_at(&lock_path).is_none(),
            "second acquire must fail while the first holder is alive"
        );

        // Dropping the holder releases the flock; a new acquirer
        // should now succeed. Exercises the kernel-released-on-close
        // semantics we rely on for crash recovery.
        drop(holder);
        assert!(
            try_acquire_flock_at(&lock_path).is_some(),
            "acquire must succeed once the previous holder has exited"
        );
    }

    /// Windows analogue of `wrapper_lock_is_exclusive` (#5132). Unlike the
    /// flock primitive above, `CreateMutexW`'s "already exists" signal
    /// fires even for a second handle opened by the SAME process, so the
    /// real production function can be exercised directly in-process
    /// rather than needing a simplified stand-in.
    ///
    /// This only compiles and runs on Windows, where the mutex API
    /// exists. `windows_check` in CI only `cargo check`s the crate, which
    /// does not execute tests — see `.claude/rules/deployment.md`
    /// ("compilation is not verification"). CI also runs a dedicated
    /// `windows_unit` job on `windows-latest` (mirroring `macos_unit`)
    /// that runs this test for real.
    #[test]
    #[cfg(target_os = "windows")]
    fn wrapper_single_instance_lock_is_exclusive() {
        let first = match acquire_wrapper_single_instance_lock() {
            AcquireWrapperLockOutcome::Acquired(guard) => guard,
            other @ (AcquireWrapperLockOutcome::AnotherWrapperRunning
            | AcquireWrapperLockOutcome::UnavailableSoProceed) => {
                panic!("first acquire must succeed on an unheld mutex, got {other:?}")
            }
        };
        assert!(
            matches!(
                acquire_wrapper_single_instance_lock(),
                AcquireWrapperLockOutcome::AnotherWrapperRunning
            ),
            "second acquire must report AnotherWrapperRunning while the first holder is alive"
        );

        // Dropping the holder closes its handle, releasing the mutex; a
        // new acquirer should now succeed. Exercises the kernel-released-
        // on-close semantics relied on for crash recovery (a crashed
        // wrapper's handle is closed by the OS on process exit).
        drop(first);
        assert!(
            matches!(
                acquire_wrapper_single_instance_lock(),
                AcquireWrapperLockOutcome::Acquired(_)
            ),
            "acquire must succeed once the previous holder has dropped its handle"
        );
    }

    #[test]
    fn wrapper_lock_path_is_under_cache_dir() {
        // If the platform can resolve a cache dir, the lock lives
        // under it in a Freenet subdirectory. Guards against a future
        // refactor that moves the lockfile somewhere user-global
        // (e.g. /tmp) where non-Freenet processes could collide.
        if let Some(p) = wrapper_lock_path() {
            assert!(
                p.ends_with("Freenet/wrapper.lock"),
                "unexpected wrapper lock path: {}",
                p.display()
            );
            let cache = dirs::cache_dir().expect("cache dir required for this assertion");
            assert!(
                p.starts_with(&cache),
                "wrapper lock {} must live under the user cache dir {}",
                p.display(),
                cache.display()
            );
        }
    }

    #[test]
    fn dashboard_url_and_addr_stay_in_sync() {
        // Guard against a future edit that changes DASHBOARD_URL (human-
        // readable form) without updating DASHBOARD_ADDR (parsed form), or
        // vice versa. They must agree on host:port.
        assert!(
            DASHBOARD_URL.contains(DASHBOARD_ADDR),
            "DASHBOARD_URL {DASHBOARD_URL:?} must contain DASHBOARD_ADDR {DASHBOARD_ADDR:?}"
        );
        DASHBOARD_ADDR
            .parse::<std::net::SocketAddr>()
            .expect("DASHBOARD_ADDR must parse as a SocketAddr");
    }

    #[test]
    fn launch_agent_plist_contents_embeds_all_program_arguments() {
        let args = vec![
            "/usr/local/bin/freenet".to_string(),
            "service".to_string(),
            "run-wrapper".to_string(),
        ];
        let xml = launch_agent_plist_contents(&args);
        assert!(xml.starts_with("<?xml version=\"1.0\""));
        assert!(xml.contains("<key>Label</key>"));
        assert!(xml.contains("org.freenet.Freenet"));
        assert!(xml.contains("<key>RunAtLoad</key>"));
        assert!(xml.contains("<true/>"));
        assert!(xml.contains("<string>/usr/local/bin/freenet</string>"));
        assert!(xml.contains("<string>service</string>"));
        assert!(xml.contains("<string>run-wrapper</string>"));
    }

    #[test]
    fn launch_agent_plist_contents_xml_escapes_unusual_paths() {
        // Unusual but legal filesystem path characters must be XML-escaped
        // or launchd fails to parse the plist at load time and the user's
        // Launch at Login setting silently does nothing.
        let args = vec!["/tmp/has <angles> & \"quotes\"/Freenet".to_string()];
        let xml = launch_agent_plist_contents(&args);
        assert!(xml.contains("&lt;angles&gt;"));
        assert!(xml.contains("&amp;"));
        assert!(xml.contains("&quot;quotes&quot;"));
        assert!(!xml.contains(" <angles> "));
        assert!(!xml.contains("& \""));
    }

    #[test]
    fn launch_agent_program_arguments_for_bundle_passes_the_wrapper_subcommand() {
        // Inside a .app bundle launchd runs the bundle's executable with the
        // explicit subcommand. There is no script to point at any more: the
        // leader differs from what older installs wrote, which is what makes
        // `refresh_launch_at_login_plist_if_stale` migrate their plist.
        let exe = PathBuf::from("/Applications/Freenet.app/Contents/MacOS/freenet-bin");
        let args = launch_agent_program_arguments(&exe);
        assert_eq!(
            args,
            vec![
                "/Applications/Freenet.app/Contents/MacOS/freenet-bin".to_string(),
                "service".to_string(),
                "run-wrapper".to_string(),
            ]
        );
    }

    #[test]
    fn an_old_launch_agent_plist_is_rewritten_once() {
        // Older installs pointed launchd at Contents/MacOS/Freenet. The first
        // run of a new version points them at the binary, and later runs
        // leave the file alone.
        let dir = tempfile::tempdir().unwrap();
        let plist = dir.path().join("agent.plist");
        let old_args = vec!["/Applications/Freenet.app/Contents/MacOS/Freenet".to_string()];
        write_launch_agent_plist_at(&plist, &old_args).unwrap();
        let exe = PathBuf::from("/Applications/Freenet.app/Contents/MacOS/freenet-bin");

        assert!(rewrite_launch_agent_plist_if_stale(&plist, &exe).unwrap());
        let contents = std::fs::read_to_string(&plist).unwrap();
        assert!(contents.contains(">/Applications/Freenet.app/Contents/MacOS/freenet-bin<"));
        assert!(contents.contains(">run-wrapper<"));
        assert!(!contents.contains("/MacOS/Freenet<"));

        assert!(!rewrite_launch_agent_plist_if_stale(&plist, &exe).unwrap());
    }

    #[test]
    fn a_failed_plist_rewrite_keeps_the_old_file() {
        // The old file still works through the script, so it must survive.
        let dir = tempfile::tempdir().unwrap();
        let plist = dir.path().join("agent.plist");
        let old_args = vec!["/Applications/Freenet.app/Contents/MacOS/Freenet".to_string()];
        write_launch_agent_plist_at(&plist, &old_args).unwrap();
        let before = std::fs::read_to_string(&plist).unwrap();
        // A directory where the temporary file goes makes the write fail.
        std::fs::create_dir(plist.with_extension("plist.tmp")).unwrap();

        let exe = PathBuf::from("/Applications/Freenet.app/Contents/MacOS/freenet-bin");
        assert!(rewrite_launch_agent_plist_if_stale(&plist, &exe).is_err());
        assert_eq!(std::fs::read_to_string(&plist).unwrap(), before);
    }

    #[test]
    fn launchservices_argv_is_an_app_launch() {
        let argv = |args: &[&str]| {
            args.iter()
                .map(std::ffi::OsString::from)
                .collect::<Vec<_>>()
        };
        for path in [
            "/Applications/Freenet.app/Contents/MacOS/freenet-bin",
            "/Users/someone/Applications/Tools/Freenet.app/Contents/MacOS/freenet-bin",
            "/private/var/folders/zz/abc/T/AppTranslocation/1-2/d/Freenet.app/Contents/MacOS/freenet-bin",
        ] {
            assert!(is_macos_app_launch(&argv(&[path])), "{path}");
        }
    }

    #[test]
    fn arguments_macos_adds_do_not_stop_an_app_launch() {
        // The script this replaced dropped its arguments, so these never
        // reached the parser. Rejecting one would silently fail to start.
        let argv = |args: &[&str]| {
            args.iter()
                .map(std::ffi::OsString::from)
                .collect::<Vec<_>>()
        };
        let bundled = "/Applications/Freenet.app/Contents/MacOS/freenet-bin";
        for args in [
            argv(&[bundled, "-psn_0_12345"]),
            argv(&[bundled, "-ApplePersistenceIgnoreState", "YES"]),
            argv(&[bundled, "-NSDocumentRevisionsDebugMode", "YES"]),
            argv(&[bundled, "-psn_0_1", "-AppleLanguages", "(en)"]),
            // A value is skipped even when it looks like one of ours.
            argv(&[bundled, "-AppleLanguages", "network"]),
        ] {
            assert!(is_macos_app_launch(&args), "{args:?}");
        }
    }

    #[test]
    fn a_terminal_freenet_is_not_an_app_launch() {
        // These must keep running the node: `freenet` with no subcommand is
        // documented to, and the CLI symlink reaches this same binary.
        let argv = |args: &[&str]| {
            args.iter()
                .map(std::ffi::OsString::from)
                .collect::<Vec<_>>()
        };
        let bundled = "/Applications/Freenet.app/Contents/MacOS/freenet-bin";
        for args in [
            argv(&["freenet"]),
            argv(&["/usr/local/bin/freenet"]),
            argv(&["./freenet-bin"]),
            argv(&["./Freenet.app/Contents/MacOS/freenet-bin"]),
            argv(&["/Applications/Other.app/Contents/MacOS/other"]),
            // Named freenet-bin under a `.app` directory, but not a bundle's
            // executable, such as a build inside a directory ending in .app.
            argv(&["/Users/me/work.app/target/debug/freenet-bin"]),
            argv(&["/Applications/Freenet.app/freenet-bin"]),
            argv(&["/Applications/Freenet/Contents/MacOS/freenet-bin"]),
            argv(&["/Applications/Freenet.app/Contents/Resources/freenet-bin"]),
            argv(&["/Applications/Freenet.app/Other/MacOS/freenet-bin"]),
            argv(&[bundled, "--version"]),
            argv(&[bundled, "network"]),
            argv(&[bundled, "service", "run-wrapper"]),
            argv(&[bundled, "-psn_0_1", "network"]),
            argv(&[bundled, "-AppleLanguages", "(en)", "network"]),
            argv(&[]),
        ] {
            assert!(!is_macos_app_launch(&args), "{args:?}");
        }
    }

    #[test]
    fn launch_agent_program_arguments_for_nested_bundle_path() {
        // User dragged Freenet.app into a subfolder.
        let exe = PathBuf::from(
            "/Users/someone/Applications/Tools/Freenet.app/Contents/MacOS/freenet-bin",
        );
        let args = launch_agent_program_arguments(&exe);
        assert_eq!(
            args[0],
            "/Users/someone/Applications/Tools/Freenet.app/Contents/MacOS/freenet-bin"
        );
    }

    #[test]
    fn launch_agent_program_arguments_for_non_bundle_binary_includes_subcommand() {
        // Non-bundle path (cargo run, raw binary install, dev build): the
        // plist must explicitly pass `service run-wrapper` so launchd
        // doesn't default the binary to Network mode.
        let exe = PathBuf::from("/usr/local/bin/freenet");
        let args = launch_agent_program_arguments(&exe);
        assert_eq!(
            args,
            vec![
                "/usr/local/bin/freenet".to_string(),
                "service".to_string(),
                "run-wrapper".to_string(),
            ]
        );
    }

    #[test]
    fn macos_app_bundle_path_finds_bundle_from_inner_binary() {
        let exe = PathBuf::from("/Applications/Freenet.app/Contents/MacOS/freenet-bin");
        assert_eq!(
            macos_app_bundle_path(&exe).as_deref(),
            Some(Path::new("/Applications/Freenet.app"))
        );
    }

    #[test]
    fn macos_app_bundle_path_returns_none_for_non_bundle_path() {
        assert_eq!(
            macos_app_bundle_path(Path::new("/usr/local/bin/freenet")),
            None
        );
        assert_eq!(macos_app_bundle_path(Path::new("/tmp/freenet")), None);
    }

    #[test]
    fn first_run_launch_at_login_action_covers_all_cases() {
        assert_eq!(
            first_run_launch_at_login_action(true, false),
            FirstRunLaunchAtLoginAction::Register
        );
        assert_eq!(
            first_run_launch_at_login_action(true, true),
            FirstRunLaunchAtLoginAction::AlreadyEnabled
        );
        assert_eq!(
            first_run_launch_at_login_action(false, false),
            FirstRunLaunchAtLoginAction::NotFirstRun
        );
        assert_eq!(
            first_run_launch_at_login_action(false, true),
            FirstRunLaunchAtLoginAction::NotFirstRun
        );
    }

    // ── Legacy install.sh → DMG migration (issue #3943) ──

    fn legacy_plist(exists: bool) -> Option<(PathBuf, bool)> {
        Some((
            PathBuf::from("/u/Library/LaunchAgents/org.freenet.node.plist"),
            exists,
        ))
    }

    #[test]
    fn legacy_install_migration_plan_skips_when_already_migrated() {
        // Migration marker present (we already migrated on a previous launch):
        // never re-migrate, even with a legacy plist + binaries still present.
        let resolved = ResolvedLegacyInstall {
            wrapper_script: Some(PathBuf::from("/u/.local/bin/freenet-service-wrapper.sh")),
            binaries: vec![PathBuf::from("/u/.local/bin/freenet")],
        };
        let plan = legacy_install_migration_plan(
            /* migration_already_done */ true,
            legacy_plist(true),
            &resolved,
        );
        assert_eq!(plan, LegacyMigrationPlan::NoMigration);
    }

    #[test]
    fn legacy_install_migration_plan_skips_when_no_legacy_plist() {
        // Clean (new-user) DMG install: no legacy plist, so there is nothing
        // to migrate even if a stray binary somehow exists. A lone binary with
        // no auto-start agent is harmless.
        let resolved = ResolvedLegacyInstall {
            wrapper_script: None,
            binaries: vec![PathBuf::from("/u/.local/bin/freenet")],
        };
        assert_eq!(
            legacy_install_migration_plan(false, None, &resolved),
            LegacyMigrationPlan::NoMigration
        );
        assert_eq!(
            legacy_install_migration_plan(false, legacy_plist(false), &resolved),
            LegacyMigrationPlan::NoMigration
        );
    }

    /// Regression test for issue #3943. Before the fix, a DMG launch with a
    /// pre-existing install.sh legacy install only LOGGED a warning; it did
    /// NOT remove the legacy plist, wrapper, or CLI binaries, so the two
    /// installs raced for port 7509 on every login. This asserts the plan
    /// boots out + removes the legacy plist first, then the wrapper script,
    /// then each legacy binary, in order. `migration_already_done = false`
    /// (covers existing DMG users, not just brand-new onboarding — Codex P1).
    #[test]
    fn legacy_install_migration_plan_removes_plist_wrapper_and_binaries() {
        let plist = PathBuf::from("/u/Library/LaunchAgents/org.freenet.node.plist");
        let resolved = ResolvedLegacyInstall {
            wrapper_script: Some(PathBuf::from("/u/.local/bin/freenet-service-wrapper.sh")),
            binaries: vec![
                PathBuf::from("/u/.local/bin/fdev"),
                PathBuf::from("/u/.local/bin/freenet"),
            ],
        };
        let plan = legacy_install_migration_plan(false, Some((plist.clone(), true)), &resolved);

        assert_eq!(
            plan,
            LegacyMigrationPlan::Migrate(vec![
                // Bootout + plist removal first so launchd stops respawning
                // the legacy backend before we remove anything else.
                LegacyMigrationStep::BootOutAndRemovePlist(plist),
                LegacyMigrationStep::RemoveLegacyWrapperScript(PathBuf::from(
                    "/u/.local/bin/freenet-service-wrapper.sh"
                )),
                LegacyMigrationStep::RemoveLegacyBinary(PathBuf::from("/u/.local/bin/fdev")),
                LegacyMigrationStep::RemoveLegacyBinary(PathBuf::from("/u/.local/bin/freenet")),
            ])
        );
    }

    #[test]
    fn legacy_install_migration_plan_handles_plist_only() {
        // Legacy plist present but the wrapper/binary couldn't be resolved
        // (e.g. wrapper already deleted, or plist hand-edited). We still boot
        // out + remove the plist — that is the thing racing for the port —
        // and the plan contains exactly that one step. Crucially we do NOT
        // fabricate binary-removal steps for guessed locations.
        let plist = PathBuf::from("/u/Library/LaunchAgents/org.freenet.node.plist");
        let plan = legacy_install_migration_plan(
            false,
            Some((plist.clone(), true)),
            &ResolvedLegacyInstall::default(),
        );
        assert_eq!(
            plan,
            LegacyMigrationPlan::Migrate(vec![LegacyMigrationStep::BootOutAndRemovePlist(plist)])
        );
    }

    /// Plist-path extractor against representative launchd-plist XML (the
    /// shape `generate_plist` emits). Runs on every platform — Linux CI
    /// exercises the parsing logic here; the macOS-only
    /// `legacy_extractors_match_generators` test below additionally pins the
    /// coupling to the generator's exact output.
    #[test]
    fn legacy_program_path_from_plist_parses_program_arguments() {
        let xml = "\
<plist version=\"1.0\"><dict>
  <key>Label</key><string>org.freenet.node</string>
  <key>ProgramArguments</key>
  <array>
    <string>/u/.local/bin/freenet-service-wrapper.sh</string>
  </array>
</dict></plist>";
        assert_eq!(
            legacy_program_path_from_plist(xml),
            Some(PathBuf::from("/u/.local/bin/freenet-service-wrapper.sh"))
        );

        // XML-escaped ampersand in the path round-trips through unescape.
        let xml = "<key>ProgramArguments</key><array><string>/u/A &amp; B/w.sh</string></array>";
        assert_eq!(
            legacy_program_path_from_plist(xml),
            Some(PathBuf::from("/u/A & B/w.sh"))
        );

        // No ProgramArguments, empty array, empty string → None (caller then
        // removes only the plist itself).
        assert_eq!(legacy_program_path_from_plist("<plist></plist>"), None);
        assert_eq!(
            legacy_program_path_from_plist("<key>ProgramArguments</key><array></array>"),
            None
        );
        assert_eq!(
            legacy_program_path_from_plist(
                "<key>ProgramArguments</key><array><string></string></array>"
            ),
            None
        );
    }

    /// Wrapper-binary extractor against representative wrapper-script content
    /// (the shape `generate_wrapper_script` emits), including a path with a
    /// space. Runs on every platform.
    #[test]
    fn legacy_binary_path_from_wrapper_parses_launch_line() {
        let sh = "#!/bin/bash\n# preamble\n    \"/u/.local/bin/freenet\" network 2>/dev/null &\n";
        assert_eq!(
            legacy_binary_path_from_wrapper(sh),
            Some(PathBuf::from("/u/.local/bin/freenet"))
        );

        // Quoted path with a space survives (the `-o command=` regression).
        let sh = "\"/Users/Some User/bin/freenet\" network &\n";
        assert_eq!(
            legacy_binary_path_from_wrapper(sh),
            Some(PathBuf::from("/Users/Some User/bin/freenet"))
        );

        // No recognizable launch line → None (no guessed binary removed).
        assert_eq!(
            legacy_binary_path_from_wrapper("#!/bin/bash\necho hi\n"),
            None
        );
    }

    /// The wrapper-ownership guard (Codex P2, round 4): we only delete a script
    /// that is BOTH named `freenet-service-wrapper.sh` AND carries the
    /// generated header. A hand-edited/repurposed `org.freenet.node` plist
    /// pointing at an unrelated script must not get that script deleted.
    #[test]
    fn is_legacy_freenet_wrapper_requires_name_and_signature() {
        let real = "#!/bin/bash\n# Freenet service wrapper for auto-update support.\n…";
        assert!(is_legacy_freenet_wrapper(
            Some("freenet-service-wrapper.sh"),
            real
        ));

        // Right content but wrong filename (repurposed plist target).
        assert!(!is_legacy_freenet_wrapper(Some("my-script.sh"), real));
        // Right filename but not our content (user overwrote it).
        assert!(!is_legacy_freenet_wrapper(
            Some("freenet-service-wrapper.sh"),
            "#!/bin/bash\nrm -rf ~\n"
        ));
        // No basename at all.
        assert!(!is_legacy_freenet_wrapper(None, real));
    }

    /// macOS-only: pin the extractors to `generate_plist` /
    /// `generate_wrapper_script`'s EXACT output so a format drift in either
    /// generator (which only compiles on macOS) trips CI. Also confirm the
    /// real generated wrapper passes the ownership guard.
    #[cfg(target_os = "macos")]
    #[test]
    fn legacy_extractors_match_generators() {
        let wrapper = PathBuf::from("/u/.local/bin/freenet-service-wrapper.sh");
        let log_dir = PathBuf::from("/u/.local/state/freenet");
        let xml = generate_plist(&wrapper, &log_dir);
        assert_eq!(legacy_program_path_from_plist(&xml), Some(wrapper));

        let bin = PathBuf::from("/u/.local/bin/freenet");
        let sh = generate_wrapper_script(&bin);
        assert_eq!(legacy_binary_path_from_wrapper(&sh), Some(bin));
        // The real generated wrapper must satisfy the ownership guard, or the
        // migration would never act on a genuine legacy install.
        assert!(is_legacy_freenet_wrapper(
            Some("freenet-service-wrapper.sh"),
            &sh
        ));

        // End-to-end: plist → wrapper path → wrapper script → binary path.
        let spacey = PathBuf::from("/Users/Some User/bin/freenet");
        let sh = generate_wrapper_script(&spacey);
        assert_eq!(legacy_binary_path_from_wrapper(&sh), Some(spacey));
    }

    #[test]
    fn toggle_launch_at_login_outcome_inverts_current_state() {
        assert_eq!(
            toggle_launch_at_login_outcome(false, true),
            ToggleLaunchAtLoginOutcome::Enable
        );
        assert_eq!(
            toggle_launch_at_login_outcome(true, true),
            ToggleLaunchAtLoginOutcome::Disable
        );
    }

    #[test]
    fn toggle_from_a_temporary_copy_can_only_disable() {
        assert_eq!(
            toggle_launch_at_login_outcome(false, false),
            ToggleLaunchAtLoginOutcome::RefuseTemporaryCopy
        );
        assert_eq!(
            toggle_launch_at_login_outcome(true, false),
            ToggleLaunchAtLoginOutcome::Disable
        );
    }

    /// The markers of one user, and a launch of the app against them.
    #[cfg(unix)]
    struct Onboarding {
        _tmp: tempfile::TempDir,
        first_run: PathBuf,
        pending: PathBuf,
    }

    #[cfg(unix)]
    impl Onboarding {
        fn new() -> Self {
            let tmp = tempfile::tempdir().unwrap();
            Self {
                first_run: tmp.path().join("freenet/.first-run-complete"),
                pending: tmp.path().join("freenet/.launch-at-login-pending"),
                _tmp: tmp,
            }
        }

        fn launch(&self, durable: bool, already_enabled: bool) -> Option<bool> {
            let claimed = claim_launch_at_login_onboarding(
                durable,
                &self.first_run,
                &self.pending,
                already_enabled,
                |_| {},
            );
            // Every launch ends with the dashboard opening.
            mark_first_run_complete_at(&self.first_run).unwrap();
            claimed
        }
    }

    #[cfg(unix)]
    #[test]
    fn first_launch_from_the_disk_image_leaves_registration_to_the_installed_app() {
        let user = Onboarding::new();
        assert_eq!(user.launch(false, false), None);
        assert_eq!(user.launch(false, false), None);
        assert_eq!(user.launch(true, false), Some(true));
        // Once only: the user may have turned Launch at Login off since.
        assert_eq!(user.launch(true, false), Some(false));
    }

    #[cfg(unix)]
    #[test]
    fn first_launch_of_the_installed_app_registers_once() {
        let user = Onboarding::new();
        assert_eq!(user.launch(true, false), Some(true));
        assert_eq!(user.launch(true, false), Some(false));
    }

    /// Someone who turned Launch at Login off and later opens a new disk image
    /// has made their choice, and so has someone for whom it is already on.
    #[cfg(unix)]
    #[test]
    fn disk_image_launch_leaves_nothing_pending_for_an_existing_user() {
        let onboarded = Onboarding::new();
        assert_eq!(onboarded.launch(true, false), Some(true));
        assert_eq!(onboarded.launch(false, false), None);
        assert_eq!(onboarded.launch(true, false), Some(false));

        let enabled = Onboarding::new();
        assert_eq!(enabled.launch(false, true), None);
        assert_eq!(enabled.launch(true, false), Some(false));
    }

    #[test]
    fn launch_at_login_plist_roundtrips() {
        let tmp = tempfile::tempdir().unwrap();
        let plist = tmp
            .path()
            .join("nested/Library/LaunchAgents/org.freenet.Freenet.plist");
        let args = vec!["/Applications/Freenet.app/Contents/MacOS/Freenet".to_string()];

        assert!(!is_launch_at_login_enabled_at(&plist));

        // Writing creates parent dirs and flips the state.
        write_launch_agent_plist_at(&plist, &args).unwrap();
        assert!(is_launch_at_login_enabled_at(&plist));
        let body = std::fs::read_to_string(&plist).unwrap();
        assert!(body.contains("/Applications/Freenet.app/Contents/MacOS/Freenet"));

        // Self-heal detection: happy-path match, then mismatch after a
        // subsequent write with a different leader (simulates the user
        // moving the .app).
        assert!(launch_agent_plist_has_expected_leader(
            &plist,
            "/Applications/Freenet.app/Contents/MacOS/Freenet"
        ));
        assert!(!launch_agent_plist_has_expected_leader(
            &plist,
            "/Users/someone/Applications/Freenet.app/Contents/MacOS/Freenet"
        ));

        let moved =
            vec!["/Users/someone/Applications/Freenet.app/Contents/MacOS/Freenet".to_string()];
        write_launch_agent_plist_at(&plist, &moved).unwrap();
        assert!(launch_agent_plist_has_expected_leader(
            &plist,
            "/Users/someone/Applications/Freenet.app/Contents/MacOS/Freenet"
        ));

        // Removing flips it back. Idempotent on repeat.
        remove_launch_agent_plist_at(&plist).unwrap();
        assert!(!is_launch_at_login_enabled_at(&plist));
        remove_launch_agent_plist_at(&plist).unwrap();
    }

    #[test]
    fn first_run_marker_roundtrips() {
        let tmp = tempfile::tempdir().unwrap();
        let marker = tmp.path().join("freenet").join(".first-run-complete");

        // Before any write, it should be a first run.
        assert!(is_first_run_at(&marker));
        assert!(!marker.exists());

        // Writing the marker creates parent dirs and flips the state.
        mark_first_run_complete_at(&marker).unwrap();
        assert!(marker.exists());
        assert!(!is_first_run_at(&marker));

        // Re-writing an existing marker must not error (subsequent launches
        // of a first-run flow that somehow re-ran shouldn't blow up).
        mark_first_run_complete_at(&marker).unwrap();
        assert!(!is_first_run_at(&marker));
    }

    #[test]
    fn onboarding_markers_are_distinct_files() {
        // The whole point of splitting cli_symlinks_marker_path (and
        // legacy_migration_marker_path) out from first_run_marker_path is
        // that an already-onboarded user — who has the first-run marker set
        // — still needs the CLI-symlink one-shot (and the legacy migration)
        // to run once on their next launch. If a future edit accidentally
        // collapsed these onto the same path, that guarantee would silently
        // break and this is the only thing that would catch it.
        let first_run = first_run_marker_path().unwrap();
        let legacy_migration = legacy_migration_marker_path().unwrap();
        let cli_symlinks = cli_symlinks_marker_path().unwrap();
        assert_ne!(first_run, legacy_migration);
        assert_ne!(first_run, cli_symlinks);
        assert_ne!(legacy_migration, cli_symlinks);
        let launch_at_login_pending = launch_at_login_pending_marker_path().unwrap();
        assert!(![first_run, legacy_migration, cli_symlinks].contains(&launch_at_login_pending));
    }

    /// `unit_memory_max` at its boundaries: 2 GiB floor (also for unknown
    /// RAM), 3/4 of RAM in between rounded down to 128 MiB, 4 GiB ceiling.
    #[test]
    #[cfg(target_os = "linux")]
    fn unit_memory_max_is_three_quarters_of_ram_between_2g_and_4g() {
        const GIB: u64 = 1 << 30;
        const MIB: u64 = 1 << 20;
        // Unreadable meminfo: the value units had before.
        assert_eq!(unit_memory_max(None), "2048M");
        assert_eq!(unit_memory_max(Some(0)), "2048M");
        assert_eq!(unit_memory_max(Some(GIB)), "2048M");
        assert_eq!(unit_memory_max(Some(2 * GIB)), "2048M");
        // 2.67 GiB: where 3/4 of RAM reaches the floor.
        assert_eq!(unit_memory_max(Some(8 * GIB / 3)), "2048M");
        assert_eq!(unit_memory_max(Some(3 * GIB)), "2304M");
        assert_eq!(unit_memory_max(Some(4 * GIB)), "3072M");
        // A few MiB of MemTotal drift does not move the value.
        assert_eq!(unit_memory_max(Some(4 * GIB + 7 * MIB / 3)), "3072M");
        assert_eq!(unit_memory_max(Some(4 * GIB - 5 * MIB)), "2944M");
        assert_eq!(unit_memory_max(Some(4 * GIB + 200 * MIB)), "3200M");
        // 5.33 GiB: where 3/4 of RAM reaches the ceiling.
        assert_eq!(unit_memory_max(Some(16 * GIB / 3)), "3968M");
        assert_eq!(unit_memory_max(Some(16 * GIB / 3 + 4)), "4096M");
        assert_eq!(unit_memory_max(Some(16 * GIB)), "4096M");
        assert_eq!(unit_memory_max(Some(u64::MAX)), "4096M");
    }

    /// Both units `freenet service install` writes set this host's
    /// `unit_memory_max`, once, in `[Service]`.
    #[test]
    #[cfg(target_os = "linux")]
    fn test_systemd_units_set_the_host_memory_max() {
        let binary_path = PathBuf::from("/usr/local/bin/freenet");
        let log_dir = PathBuf::from("/home/test/.local/state/freenet");
        let expected = format!("MemoryMax={}", host_unit_memory_max());
        let units = [
            ("user", generate_user_service_file(&binary_path, &log_dir)),
            (
                "system",
                generate_system_service_file(
                    &binary_path,
                    &log_dir,
                    "freenet",
                    &PathBuf::from("/home/freenet"),
                ),
            ),
        ];
        for (kind, unit) in units {
            let lines: Vec<&str> = unit
                .lines()
                .filter(|l| l.starts_with("MemoryMax="))
                .collect();
            assert_eq!(lines, vec![expected.as_str()], "{kind} unit MemoryMax");
            // Section headers are whole lines; comments also mention them.
            let mut section = "";
            let mut found_in = None;
            for line in unit.lines() {
                if line.starts_with('[') && line.ends_with(']') {
                    section = line;
                } else if line == expected {
                    found_in = Some(section);
                }
            }
            assert_eq!(
                found_in,
                Some("[Service]"),
                "{kind} unit: MemoryMax must be in [Service]"
            );
        }
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn test_systemd_user_service_file_generation() {
        let binary_path = PathBuf::from("/usr/local/bin/freenet");
        let log_dir = PathBuf::from("/home/test/.local/state/freenet");
        let service_content = generate_user_service_file(&binary_path, &log_dir);

        // Verify the service file contains expected sections
        assert!(service_content.contains("[Unit]"));
        assert!(service_content.contains("[Service]"));
        assert!(service_content.contains("[Install]"));

        // Verify it references the correct binary
        assert!(service_content.contains("/usr/local/bin/freenet network"));

        // Logging routes to journal so journald handles rotation. The tracing
        // layer writes its own size-capped rolling files; routing systemd
        // stdout/stderr to a fixed freenet.log / freenet.error.log caused
        // unbounded growth (issue #4251 / log-spam fix).
        assert!(service_content.contains("StandardOutput=journal"));
        assert!(service_content.contains("StandardError=journal"));
        assert!(
            !service_content.contains("append:"),
            "regression: must not append systemd output to fixed unrotated file (#4251)"
        );

        // Verify resource limits are set
        assert!(service_content.contains("LimitNOFILE=65536"));
        assert!(service_content.contains(&format!("MemoryMax={}", host_unit_memory_max())));
        assert!(service_content.contains("CPUQuota=200%"));
        assert_oom_policy_in_service_section(&service_content);

        // Verify restart configuration (always restart for auto-update support)
        assert!(service_content.contains("Restart=always"));
        assert!(service_content.contains("RestartSec=10"));

        // Verify restart loop prevention (limits consecutive failures).
        // StartLimitBurst/StartLimitIntervalSec are present and [Unit]-placed; their
        // section placement is asserted by the linux.rs unit tests added in #4570
        // (user_unit_places_start_limit_directives_in_unit_section). Here we only
        // assert this PR's additions: StartLimitAction placement + the exit-45 guard.
        assert!(service_content.contains("StartLimitBurst=5"));
        assert!(service_content.contains("StartLimitIntervalSec=120"));
        // #4551: StartLimitAction MUST also be in [Unit]; systemd SILENTLY IGNORES
        // it in [Service] (same trap as StartLimitBurst). StartLimitAction=none stops
        // (does not reboot) the host on a tripped loop.
        assert_eq!(
            section_of_directive(&service_content, "StartLimitAction").as_deref(),
            Some("[Unit]"),
            "StartLimitAction must be in [Unit] (#4551)"
        );
        assert!(
            service_content.contains("StartLimitAction=none"),
            "StartLimitAction=none keeps a tripped crash-loop as a stopped unit rather \
             than rebooting the host (#4551)"
        );
        // The 45 fast-crash code (crate::node::p2p_impl) must NOT be whitelisted by
        // SuccessExitStatus, or a boot-wedge loop would never count toward the burst.
        assert!(
            !service_content.contains("SuccessExitStatus=42 43 45")
                && !service_content.contains("SuccessExitStatus=42 45 43")
                && !service_content.contains("SuccessExitStatus=45"),
            "exit 45 (fast-crash) must stay OUT of SuccessExitStatus so it counts \
             toward StartLimitBurst (#4551)"
        );

        // Verify auto-update support via ExecStopPost. The `$EXIT_STATUS` systemd
        // sets in the ExecStopPost environment must reach /bin/sh as a literal
        // `$EXIT_STATUS`, so it is written doubled (`$$EXIT_STATUS`) in the unit —
        // systemd collapses `$$` -> `$`. A single-`$` revert silently breaks
        // auto-update (systemd eats the bare var before sh sees it) with no other
        // signal, so assert the doubled form, not just the directive's presence.
        assert!(
            service_content.contains("ExecStopPost=")
                && service_content.contains("\"$$EXIT_STATUS\""),
            "ExecStopPost must use the doubled $$EXIT_STATUS so systemd passes a \
             literal $EXIT_STATUS to sh (a single-$ revert silently breaks auto-update)"
        );
        // #4073 / #4551: ExecStopPost must fire `freenet update` for ANY
        // non-graceful exit — every status except 0 (graceful) and 43 (another
        // instance), and, since #5227, except a deliberate stop identified by
        // $SERVICE_RESULT ahead of this case — so it covers the voluntary
        // update-needed 42, the fast-crash 45, AND the panic/signal/early-error
        // codes the watchdog never produces.
        // Firing broadly preserves the #4549 self-heal AND enables crash-loop
        // rollback (#4073); 45 and the crash codes staying out of
        // SuccessExitStatus still count toward StartLimitBurst. A `case` (not
        // `&&`/`||`) avoids shell-precedence pitfalls.
        assert!(
            service_content.contains("case \"$$EXIT_STATUS\" in 0|43|47) ;; *)")
                && service_content.contains("update --quiet"),
            "ExecStopPost must run `freenet update` for any non-graceful exit via a \
             case that skips 0, 43, and 47 (#4073 broadened crash coverage; #4551). Since \
             #5227 a deliberate stop is skipped as well, by a separate \
             $SERVICE_RESULT guard ahead of this case — see \
             service::linux::tests::exec_stop_post_counts_crashes_and_skips_deliberate_stops"
        );
        assert!(
            !service_content.contains("42|45)"),
            "ExecStopPost must not use the narrow 42|45 guard — it misses \
             panic/signal/early-error crashes (#4073 M1)"
        );
        // #4551: the unit must advertise fast-crash (exit-45) support via the marker
        // env var the node gates on. Using the const (not a literal) pins template,
        // entry-point check, and test to one source of truth so they can't drift —
        // a drift would silently disable exit 45 (node never opts in).
        assert!(
            service_content.contains(&format!(
                "Environment={}=1",
                super::super::auto_update::SYSTEMD_FAST_CRASH_ENV_VAR
            )),
            "user unit must set the {} marker so the node opts in to exit 45 (#4551)",
            super::super::auto_update::SYSTEMD_FAST_CRASH_ENV_VAR
        );

        // Verify exit code 42 is treated as success (doesn't count against StartLimitBurst)
        assert!(service_content.contains("SuccessExitStatus=42 43"));

        // Verify exit code 43 prevents restart (another instance already running)
        assert!(service_content.contains("RestartPreventExitStatus=43\n"));
        assert!(!service_content.contains("RestartPreventExitStatus=43 47"));
        assert!(!service_content.contains("SuccessExitStatus=42 43 47"));

        // Regression for #3967: orphan self-heal pre-flight. Because
        // RestartPreventExitStatus=43 blocks restart on exit 43, the
        // orphan-reap must run as an ExecStartPre before the main
        // ExecStart so an init-adopted orphan can't hold the port forever.
        assert!(
            service_content.contains("ExecStartPre=")
                && service_content.contains("kill -TERM")
                && service_content.contains("kill -KILL"),
            "systemd unit must run an orphan-reap pre-flight (#3967)"
        );

        // Verify graceful shutdown timeout is set. 45s = 30s drain
        // (default `shutdown-drain-secs`) + 15s peer-teardown headroom.
        assert!(service_content.contains("TimeoutStopSec=45"));

        // Verify user service targets default.target
        assert!(service_content.contains("WantedBy=default.target"));
        // User service should NOT have User= directive
        assert!(!service_content.contains("User="));
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn test_systemd_system_service_file_generation() {
        let binary_path = PathBuf::from("/home/test/.local/bin/freenet");
        let log_dir = PathBuf::from("/home/test/.local/state/freenet");
        let username = "testuser";
        let home_dir = PathBuf::from("/home/test");
        let service_content =
            generate_system_service_file(&binary_path, &log_dir, username, &home_dir);

        // Verify sections
        assert!(service_content.contains("[Unit]"));
        assert!(service_content.contains("[Service]"));
        assert!(service_content.contains("[Install]"));

        // Verify User= directive is set
        assert!(service_content.contains("User=testuser"));

        // Verify HOME environment is set (needed for config/data paths)
        assert!(service_content.contains("Environment=HOME=/home/test"));

        // Verify system service targets multi-user.target
        assert!(service_content.contains("WantedBy=multi-user.target"));

        // Verify it still has all the standard settings
        assert!(service_content.contains("Restart=always"));
        assert_oom_policy_in_service_section(&service_content);
        assert!(service_content.contains("StartLimitBurst=5"));
        assert!(service_content.contains("StartLimitIntervalSec=120"));
        // StartLimitBurst/IntervalSec [Unit] placement is asserted by #4570's linux.rs
        // tests (system_unit_places_start_limit_directives_in_unit_section). Here we
        // assert this PR's additions: StartLimitAction placement + the exit-45 guard.
        assert_eq!(
            section_of_directive(&service_content, "StartLimitAction").as_deref(),
            Some("[Unit]"),
            "StartLimitAction must be in [Unit] (#4551)"
        );
        assert!(service_content.contains("StartLimitAction=none"));
        assert!(
            !service_content.contains("SuccessExitStatus=42 43 45")
                && !service_content.contains("SuccessExitStatus=45"),
            "exit 45 (fast-crash) must stay OUT of SuccessExitStatus (#4551)"
        );
        assert!(service_content.contains("LimitNOFILE=65536"));
        // ExecStopPost must double the env var (`$$EXIT_STATUS`) so systemd passes a
        // literal `$EXIT_STATUS` to sh; a single-`$` revert silently breaks auto-update.
        assert!(
            service_content.contains("ExecStopPost=")
                && service_content.contains("\"$$EXIT_STATUS\""),
            "ExecStopPost must use the doubled $$EXIT_STATUS (single-$ revert breaks auto-update)"
        );
        // #4073 / #4551: ExecStopPost fires `freenet update` for ANY non-graceful
        // exit (every status except 0 and 43, and since #5227 except a deliberate
        // stop identified by $SERVICE_RESULT) — system unit too.
        assert!(
            service_content.contains("case \"$$EXIT_STATUS\" in 0|43|47) ;; *)")
                && service_content.contains("update --quiet"),
            "ExecStopPost must run `freenet update` for any non-graceful exit via a \
             case that skips 0, 43, and 47 (#4073 broadened crash coverage; #4551). Since \
             #5227 a deliberate stop is skipped as well, by a separate \
             $SERVICE_RESULT guard ahead of this case — see \
             service::linux::tests::exec_stop_post_counts_crashes_and_skips_deliberate_stops"
        );
        assert!(
            !service_content.contains("42|45)"),
            "ExecStopPost must not use the narrow 42|45 guard — it misses \
             panic/signal/early-error crashes (#4073 M1)"
        );
        // #4551: system unit must also set the fast-crash (exit-45) support marker.
        assert!(
            service_content.contains(&format!(
                "Environment={}=1",
                super::super::auto_update::SYSTEMD_FAST_CRASH_ENV_VAR
            )),
            "system unit must set the {} marker so the node opts in to exit 45 (#4551)",
            super::super::auto_update::SYSTEMD_FAST_CRASH_ENV_VAR
        );

        // Verify exit code 42 is treated as success (doesn't count against StartLimitBurst)
        assert!(service_content.contains("SuccessExitStatus=42 43"));

        // Verify exit code 43 prevents restart (another instance already running)
        assert!(service_content.contains("RestartPreventExitStatus=43\n"));
        assert!(!service_content.contains("RestartPreventExitStatus=43 47"));
        assert!(!service_content.contains("SuccessExitStatus=42 43 47"));

        // Regression for #3967: orphan self-heal pre-flight (system unit).
        assert!(
            service_content.contains("ExecStartPre=")
                && service_content.contains("kill -TERM")
                && service_content.contains("kill -KILL"),
            "system systemd unit must run an orphan-reap pre-flight (#3967)"
        );

        // Logging routes to journal (same reasoning as the user-unit test).
        assert!(service_content.contains("StandardOutput=journal"));
        assert!(service_content.contains("StandardError=journal"));
        assert!(
            !service_content.contains("append:"),
            "regression: must not append systemd output to fixed unrotated file (#4251)"
        );
    }

    #[test]
    #[cfg(unix)]
    fn test_macos_wrapper_script_generation() {
        let binary_path = PathBuf::from("/usr/local/bin/freenet");
        let script = generate_wrapper_script(&binary_path);

        // Regression for issue #4251: lifecycle messages MUST go through
        // `logger -t freenet` (auto-rotated by macOS unified logging),
        // not appended to a fixed ~/Library/Logs/freenet/freenet.log file
        // that grows without bound.
        assert!(
            script.contains("logger -t freenet"),
            "wrapper must route lifecycle messages through logger(1)"
        );
        assert!(
            !script.contains("Library/Logs/freenet/freenet.log\""),
            "regression: wrapper must NOT append to fixed unrotated freenet.log (#4251)"
        );
        assert!(
            !script.contains(">> \"$LOG\""),
            "regression: wrapper must not use the legacy LOG file variable (#4251)"
        );

        // Regression for #3301 + #6097: startup orphan cleanup via verified
        // PPID==1 / comm-checked reap_orphan_nodes (scoped to current user, no broad pkill -f)
        assert!(
            script.contains("if reap_orphan_nodes; then"),
            "wrapper must reap orphaned freenet processes on startup via reap_orphan_nodes"
        );
        assert!(
            !script.contains("pkill -f"),
            "wrapper must not use broad pkill -f (#6097)"
        );
        assert!(
            script.contains("on startup\"\n    sleep_interruptible 2\n"),
            "wrapper must wait after startup kill to let the OS release the port"
        );

        // Port-conflict detection: stderr captured for grep inspection
        assert!(
            script.contains("freenet.error.log.last"),
            "wrapper must capture stderr to a scratch file for port-conflict detection"
        );
        assert!(
            script.contains("already in use"),
            "wrapper must detect port-already-in-use errors from stderr"
        );

        // Port-conflict recovery: capped kill-and-retry loop
        assert!(
            script.contains("PORT_CONFLICT_KILLS"),
            "wrapper must track port-conflict kill attempts"
        );
        assert!(
            script.contains("MAX_PORT_CONFLICT_KILLS"),
            "wrapper must cap port-conflict kill attempts to prevent infinite loops"
        );

        // Correct binary path embedded (binary path is quoted in the generated script)
        assert!(
            script.contains("\"/usr/local/bin/freenet\" network"),
            "wrapper must invoke the correct binary"
        );

        // Normal shutdown path
        assert!(
            script.contains("exit 0"),
            "wrapper must exit cleanly on normal shutdown"
        );

        // Update path (exit code 42)
        assert!(
            script.contains("EXIT_CODE -eq 42"),
            "wrapper must handle exit code 42 for auto-update"
        );
    }

    /// Regression for #4073 (aggregate-load bounding): the macOS wrapper's
    /// `while true` loop must give up after a consecutive-failure cap, so a
    /// committed version that crash-loops (or an update that never succeeds) does
    /// not restart and poll GitHub forever. Mirrors the in-process run-wrapper's
    /// WRAPPER_MAX_CONSECUTIVE_FAILURES cap.
    #[test]
    #[cfg(unix)]
    fn test_macos_wrapper_caps_consecutive_failures() {
        let binary_path = PathBuf::from("/usr/local/bin/freenet");
        let script = generate_wrapper_script(&binary_path);

        assert!(
            script.contains("MAX_CONSECUTIVE_FAILURES=50"),
            "wrapper must define a consecutive-failure cap"
        );
        assert!(
            script.contains("give_up_if_failing"),
            "wrapper must call the give-up helper to exit the loop on too many failures"
        );
        // The helper must actually exit (terminate the loop), not just log.
        // It MUST exit 0: the plist sets KeepAlive.SuccessfulExit=false, so a
        // non-zero exit would be respawned by launchd (resetting the counter),
        // defeating the cap. Only a clean exit 0 is an intentional terminal stop.
        let helper_idx = script
            .find("give_up_if_failing() {")
            .expect("give_up_if_failing helper must be defined");
        let helper_body = &script[helper_idx..];
        let brace_end = helper_body.find("}").expect("helper body");
        let helper = &helper_body[..brace_end];
        assert!(
            helper.contains("exit 0"),
            "give_up_if_failing must exit 0 so launchd (SuccessfulExit=false) does not respawn"
        );
        assert!(
            !helper.contains("exit 1"),
            "give_up_if_failing must NOT exit non-zero — launchd would respawn and reset the counter"
        );
        // The cap must sit above the crash-loop rollback threshold so rollback
        // always fires first.
        const {
            assert!(
                super::super::rollback::ROLLBACK_CRASH_THRESHOLD < 50,
                "wrapper cap must exceed the rollback crash threshold"
            );
        }
        // The cap must target a tight crash LOOP, not occasional crashes: a child
        // that ran healthily long enough resets the streak so it never
        // accumulates to the cap over a long lifetime.
        assert!(
            script.contains("MIN_HEALTHY_RUNTIME=300"),
            "wrapper must define a healthy-runtime threshold"
        );
        assert!(
            script.contains("CHILD_RUNTIME") && script.contains("CONSECUTIVE_FAILURES=0"),
            "wrapper must reset the consecutive-failure streak after a healthy run"
        );
        // A benign updater no-op (exit 2 = already up to date / rate-limited /
        // pinned / install-gated) on the exit-42 path must NOT count toward the
        // cap. The script captures UPDATE_RC and compares against the injected
        // EXIT_CODE_ALREADY_UP_TO_DATE (2).
        assert!(
            script.contains("UPDATE_RC=$?")
                && script.contains(&format!(
                    "UPDATE_RC\" -eq {}",
                    super::super::update::EXIT_CODE_ALREADY_UP_TO_DATE
                )),
            "exit-42 path must treat the updater's already-up-to-date/rate-limited \
             exit as a benign no-op, not a counted failure"
        );
    }

    /// Regression for issue #3967: on exit 43 the wrapper must self-heal a
    /// STALE ORPHAN holding the service port instead of unconditionally
    /// standing down. Standing down (`exit 0`) under launchd
    /// SuccessfulExit=false means launchd never respawns us, so an orphaned
    /// `freenet network` running an OLD binary would serve stale assets
    /// forever. The fix compares the holder's `Freenet version:` line against
    /// the on-disk binary and kills a stale orphan (SIGTERM→SIGKILL) before
    /// relaunching, while still deferring to a genuine current-version
    /// instance.
    #[test]
    #[cfg(unix)]
    fn test_macos_wrapper_exit43_self_heals_stale_orphan() {
        let binary_path = PathBuf::from("/usr/local/bin/freenet");
        let script = macos::generate_wrapper_script(&binary_path);

        // #5577: Exit-43 must unify onto version-blind `reap_orphan_nodes`
        // rather than version-gating with `heal_stale_orphan_or_defer` /
        // `ondisk_version` (which spared same-version PPID==1 orphans and
        // caused launchd to exit 0 and stop supervising the node).
        assert!(
            script.contains("reap_orphan_nodes"),
            "exit-43 path must call version-blind reap_orphan_nodes"
        );
        assert!(
            !script.contains("heal_stale_orphan_or_defer")
                && !script.contains("ondisk_version")
                && !script.contains("version_line"),
            "version-gating exit-43 helpers must be removed (#5577)"
        );

        // It must detect the port holder (both standalone `freenet` and
        // `.app` bundle `freenet-bin` installs, #6097).
        assert!(
            script.contains("holder_pids")
                && script.contains(
                    "pgrep -f -u \"$(id -u)\" '(^|/)freenet(-bin)? network($|[[:space:]])'"
                ),
            "reap_orphan_nodes must enumerate the port holder process(es)"
        );

        // #5577: Direct LaunchAgent jobs have PPID==1 by construction; guard
        // against reaping them via `launchctl list`.
        assert!(
            script.contains("is_direct_launchd_job_in_snapshot")
                && script.contains("launchctl list"),
            "macOS orphan reaper must guard direct LaunchAgent jobs via launchctl list (#5577)"
        );

        // #5577: SIGTERM drain grace must be 45s (matching systemd
        // TimeoutStopSec=45 and default_shutdown_drain_secs()=30s + headroom).
        assert!(
            script.contains(
                "ORPHAN_REAP_SIGTERM_GRACE_SECS=\"${ORPHAN_REAP_SIGTERM_GRACE_SECS:-45}\""
            ),
            "macOS orphan reaper must default SIGTERM grace to 45s while allowing env override (#5577)"
        );
        assert!(
            script.contains("STOP_REQUESTED") && script.contains("WRAPPER_CHILD_PID=\"\""),
            "macOS wrapper must clear WRAPPER_CHILD_PID after wait and abort reap/loop on SIGTERM (#5577)"
        );

        // Escalation: SIGTERM, poll, then SIGKILL.
        assert!(
            script.contains("kill -TERM") && script.contains("kill -KILL"),
            "reap_orphan_nodes must escalate SIGTERM -> SIGKILL"
        );
        assert!(
            script.contains("kill -0"),
            "reap_orphan_nodes must poll for liveness between SIGTERM and SIGKILL"
        );

        // Exit-43 branch must bound reap retries with MAX_PORT_CONFLICT_KILLS,
        // back off + call give_up_if_failing if exit 43 persists, and still
        // defer cleanly (`exit 0`) when no eligible orphan exists.
        let exit43_idx = script
            .find("EXIT_CODE -eq 43")
            .expect("exit-43 branch must exist");
        let port_in_use_idx = script[exit43_idx..]
            .find("EXIT_CODE -eq 47")
            .expect("port-in-use branch must follow exit-43");
        let exit43_block = &script[exit43_idx..exit43_idx + port_in_use_idx];
        assert!(
            exit43_block.contains("reap_orphan_nodes")
                && exit43_block.contains("MAX_PORT_CONFLICT_KILLS")
                && exit43_block.contains("give_up_if_failing"),
            "exit-43 branch must call reap_orphan_nodes bounded by MAX_PORT_CONFLICT_KILLS and give_up_if_failing"
        );
        let continue_idx = exit43_block
            .find("continue")
            .expect("exit-43 path must relaunch (continue) after reaping an orphan");
        // The earlier `exit 0` is the stop-requested abort; check the deferral one.
        let defer_idx = exit43_block
            .find("Another supervised or user-run instance")
            .expect("exit-43 path must still defer for a supervised or user-run instance");
        let exit0_idx = defer_idx
            + exit43_block[defer_idx..]
                .find("exit 0")
                .expect("the deferral must exit 0");
        assert!(
            continue_idx < exit0_idx,
            "relaunch (continue) must come before the polite exit 0 in the exit-43 branch"
        );

        // Own-child exclusion guard preserved.
        assert!(
            script.contains("WRAPPER_CHILD_PID"),
            "reap_orphan_nodes must skip the wrapper's own child to avoid false positives"
        );

        // Load-bearing: the generated script must be syntactically valid bash.
        let tmp = tempfile::tempdir().unwrap();
        let script_path = tmp.path().join("wrapper.sh");
        std::fs::write(&script_path, &script).unwrap();
        let status = std::process::Command::new("bash")
            .arg("-n")
            .arg(&script_path)
            .status()
            .expect("failed to run bash -n");
        assert!(
            status.success(),
            "generated wrapper script must be syntactically valid bash"
        );
    }

    /// MUST-FIX #1 regression: systemd performs its OWN `$VAR`/`${VAR}`
    /// expansion on `Exec*` lines BEFORE handing the string to `/bin/sh`, so
    /// every dollar the SHELL must see has to be written as `$$` in the unit
    /// file (systemd collapses `$$` -> `$`). A single `$ident` is silently
    /// eaten to empty and the whole self-heal becomes a no-op that LOOKS
    /// installed (the `-` prefix swallows the failure). The old
    /// `.contains("Freenet version:")` smoke tests could not catch that. This
    /// test renders BOTH units and asserts the on-disk `ExecStartPre` text uses
    /// the `$$`-doubled form and contains NO bare single-`$` shell identifier
    /// that systemd would strip, then collapses `$$` -> `$` (emulating systemd)
    /// and runs `sh -n` on the resulting script body.
    #[test]
    #[cfg(target_os = "linux")]
    fn test_systemd_execstartpre_doubles_shell_dollars() {
        let tmp = tempfile::tempdir().unwrap();
        let binary_path = PathBuf::from("/usr/local/bin/freenet");
        let log_dir = PathBuf::from("/home/test/.local/state/freenet");
        let username = "test";
        let home_dir = PathBuf::from("/home/test");

        let units = [
            ("user", generate_user_service_file(&binary_path, &log_dir)),
            (
                "system",
                generate_system_service_file(&binary_path, &log_dir, username, &home_dir),
            ),
        ];

        let preflights: Vec<&str> = units
            .iter()
            .map(|(_, unit)| {
                unit.lines()
                    .find(|l| l.starts_with("ExecStartPre=-/bin/sh -c "))
                    .unwrap_or("")
            })
            .collect();
        assert_eq!(
            preflights[0], preflights[1],
            "user and system units must carry the identical orphan pre-flight"
        );

        for (which, unit) in units {
            let pre = unit
                .lines()
                .find(|l| l.starts_with("ExecStartPre=-/bin/sh -c "))
                .unwrap_or_else(|| panic!("{which} unit must have a self-heal ExecStartPre"));

            // Post-render the file on disk MUST carry the systemd-level `$$`
            // form for the shell identifiers the pre-flight relies on.
            for needle in [
                "$$pid",
                "$$ppid",
                "$$self",
                "$$(id -u)",
                "$$w",
                "$$v",
                "$$cg",
                "$$comm",
                "$$args",
                "$$mp",
                "$$?",
            ] {
                assert!(
                    pre.contains(needle),
                    "{which} ExecStartPre must double shell dollars (missing `{needle}`); \
                     a single `$` is eaten by systemd's own expansion and the self-heal \
                     silently no-ops (#3967 MUST-FIX 1)"
                );
            }

            // And it must NOT contain the bare single-`$` forms that systemd
            // would strip to empty. These are the exact identifiers from the
            // pre-flight; if any appears single-`$` the escaping regressed.
            // NB: we cannot blanket-assert absence of `$(id -u)` because the
            // VALID doubled form `$$(id -u)` contains it as a substring; the
            // `$$(id -u)` presence check above covers that identifier instead.
            for bad in [
                "/proc/$pid/",
                "\"$pid\"",
                "\"$ppid\"",
                "\"$self\"",
                "[ $w -lt",
                "\"$cg\"",
                "\"$comm\"",
                "\"$args\"",
                "\"$mp\"",
                "[ $? -eq",
            ] {
                assert!(
                    !pre.contains(bad),
                    "{which} ExecStartPre contains bare single-`$` `{bad}` that systemd \
                     would strip; it must be doubled to `$$` (#3967 MUST-FIX 1)"
                );
            }

            // MUST-FIX #6: PPID is parsed after the FINAL ')' of
            // /proc/PID/stat, not as a fixed awk field of the raw line (a comm
            // with whitespace would shift fields).
            assert!(
                pre.contains("sed \"s/.*) //\""),
                "{which} ExecStartPre must parse PPID after the final ')' in \
                 /proc/PID/stat, not by fixed field index (#3967 MUST-FIX 6)"
            );

            // MUST-FIX #5: the pre-flight must exclude its own sh PID (`$$$$`
            // -> the sh's `$$`) and PID 1. The pre-flight's own argv contains
            // the literal "freenet network" (the substring `pgrep -f` matches),
            // so the self-PID + PID-1 skips are what keep it from killing
            // itself.
            assert!(
                pre.contains("self=$$$$") && pre.contains("[ \"$$pid\" = \"$$self\" ] && continue"),
                "{which} ExecStartPre must skip its own sh PID (#3967 MUST-FIX 5)"
            );
            assert!(
                pre.contains("[ \"$$pid\" = \"1\" ] && continue"),
                "{which} ExecStartPre must skip PID 1 (#3967 MUST-FIX 5)"
            );
            // MUST-FIX #3: a reap requires PPID==1 (init-adopted orphan).
            assert!(
                pre.contains("[ \"$$ppid\" = \"1\" ] || continue;"),
                "{which} ExecStartPre must require PPID==1 before killing (#3967 MUST-FIX 3)"
            );
            // #5187: the version gate is GONE. Sparing a current-version
            // orphan wedges the unit into success-but-dead with the node
            // unsupervised. Pin the mechanism (running a binary to read its
            // version), not the variable names a reintroduced gate would use.
            assert!(
                !pre.contains("--version") && !pre.contains("/exe"),
                "{which} ExecStartPre must not version-gate the orphan kill; a \
                 same-version orphan wedges the unit into unsupervised mode (#5187)"
            );
            // #5188 review: a node supervised by ANOTHER systemd service (the
            // system unit's healthy node has PPID 1) must be skipped, and the
            // victim must be a freenet binary, not a screen/sh whose argv
            // mentions the pattern. The behavioral harness proves the decisions;
            // this proves both units carry the checks.
            assert!(
                pre.contains("timeout 5 systemctl show -p MainPID")
                    && pre.contains("[ \"$$mp\" = \"$$pid\" ]; } && s=1;"),
                "{which} ExecStartPre must spare another service's main process"
            );
            assert!(
                pre.contains("case \"$$comm\" in *freenet*) ;; *) continue ;; esac;"),
                "{which} ExecStartPre must only kill a freenet binary"
            );
            // #5187 secondary: systemd C-unescapes Exec lines and journald warns
            // "Ignoring unknown escape sequences" on every daemon-reload when
            // one carries a backslash.
            assert!(
                !pre.contains('\\'),
                "{which} ExecStartPre must contain no backslash (#5187)"
            );
            // systemd expands %-specifiers in Exec lines (`%s` is the user's
            // shell), so a printf format would be silently rewritten.
            assert!(
                !pre.contains('%'),
                "{which} ExecStartPre must contain no '%' (systemd specifier)"
            );
            // The SIGTERM wait must cover the node's shutdown drain, i.e. match
            // the TimeoutStopSec this unit gives its own node.
            let stop_secs = unit
                .lines()
                .find_map(|l| l.strip_prefix("TimeoutStopSec="))
                .unwrap_or_else(|| panic!("{which} unit must set TimeoutStopSec"));
            let start_secs: u32 = unit
                .lines()
                .find_map(|l| l.strip_prefix("TimeoutStartSec="))
                .unwrap_or_else(|| panic!("{which} unit must set TimeoutStartSec"))
                .parse()
                .unwrap();
            assert!(
                start_secs >= 100,
                "{which} TimeoutStartSec={start_secs} leaves no headroom over the \
                 pre-flight's ~50s worst case"
            );
            assert!(
                pre.contains(&format!("[ $$w -lt {stop_secs} ]; do a=")),
                "{which} ExecStartPre must wait TimeoutStopSec={stop_secs}s after \
                 SIGTERM before SIGKILL"
            );

            // Now emulate systemd's `$$` -> `$` collapse and confirm the body
            // is valid POSIX sh. This is the load-bearing end-to-end check that
            // the escaping produces a runnable script (the bug shipped because
            // nothing rendered + lexed the post-systemd form).
            let on_disk = pre
                .strip_prefix("ExecStartPre=-/bin/sh -c '")
                .and_then(|s| s.strip_suffix('\''))
                .unwrap_or_else(|| panic!("{which} ExecStartPre quoting unexpected"));
            let sh_body = on_disk.replace("$$", "$");

            let body_path = tmp.path().join(format!("{which}_execstartpre.sh"));
            std::fs::write(&body_path, &sh_body).unwrap();
            let status = std::process::Command::new("sh")
                .arg("-n")
                .arg(&body_path)
                .status()
                .expect("failed to run sh -n");
            assert!(
                status.success(),
                "{which} ExecStartPre body must be valid POSIX sh after systemd \
                 collapses `$$` -> `$` (#3967 MUST-FIX 1)"
            );
        }
    }

    /// Behavioral regression for the macOS orphan-reap DECISION (#3967, #5577).
    /// Extracts the rendered helper functions directly from
    /// `macos::generate_wrapper_script` and executes `reap_orphan_nodes` with
    /// shimmed `pgrep`/`ps`/`id`/`launchctl`/`sleep`/`kill`. Runs on every
    /// Unix host (`#[cfg(unix)]`), matching Linux's
    /// `test_systemd_execstartpre_kills_same_version_orphan`:
    ///   (a) old-version PPID==1 orphan (not in `launchctl list`)     -> REAPED,
    ///   (b) SAME-version PPID==1 orphan (not in `launchctl list`)    -> REAPED (#5577),
    ///   (c) direct LaunchAgent (PPID==1 AND in `launchctl list`)     -> SPARED (#5577),
    ///   (d) `launchctl list` fails (non-zero exit)                   -> SPARED (fail-safe),
    ///   (e) user-parented (PPID!=1) holder                           -> SPARED,
    ///   (f) holder PID == WRAPPER_CHILD_PID                          -> SPARED,
    ///   (g) install path containing a space                          -> REAPED,
    ///   (h) non-freenet comm (`/bin/sh`)                             -> SPARED,
    ///   (i) PID reused (`lstart` changes after SIGTERM)              -> TERM only, no KILL,
    ///   (j) custom instance flag (`--ws-api-port 7510`)              -> SPARED,
    ///   (k) victim ignoring SIGTERM waits 45s before SIGKILL         -> 45 sleep-1 ticks.
    #[test]
    #[cfg(unix)]
    fn test_exit43_heal_decision_behavior() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();

        let chmod_x = |p: &std::path::Path| {
            std::fs::set_permissions(p, std::fs::Permissions::from_mode(0o755)).unwrap();
        };

        let ondisk_bin = dir.join("freenet");
        std::fs::write(&ondisk_bin, "#!/bin/sh\nexit 0\n").unwrap();
        chmod_x(&ondisk_bin);

        let holder_dir = dir.join("holder");
        std::fs::create_dir(&holder_dir).unwrap();
        let holder_bin = holder_dir.join("freenet");
        std::fs::write(&holder_bin, "#!/bin/sh\nexit 0\n").unwrap();
        chmod_x(&holder_bin);

        let wrapper = macos::generate_wrapper_script(&ondisk_bin);
        let start = wrapper
            .find("holder_pids() {")
            .expect("wrapper must define holder_pids");
        let end_marker = "# Kill any stale freenet network processes before starting.";
        let end = wrapper.find(end_marker).expect("wrapper layout changed");
        let helpers = &wrapper[start..end];

        let killed_marker = dir.join("killed");
        let term_marker = dir.join("term_sent");
        let sigkill_marker = dir.join("kill_sent");
        let sleeps_log = dir.join("sleeps.log");
        let harness = format!(
            r#"#!/bin/sh
HOME="{home}"
log_event() {{ :; }}
sleep() {{ echo "$1" >> "{sleeps_log}"; }}
kill() {{
  sig=""
  case "$1" in -*) sig="$1"; shift;; esac
  case "$sig" in
    -0) [ -f "{marker}" ] && return 1; return 0;;
    -TERM|-15)
      : > "{term_marker}"
      if [ "${{IGNORE_TERM:-0}}" != "1" ]; then
        : > "{marker}"
      fi
      return 0;;
    -KILL|-9)
      : > "{sigkill_marker}"
      : > "{marker}"
      return 0;;
    *) return 0;;
  esac
}}
WRAPPER_CHILD_PID=999999
{helpers}
reap_orphan_nodes
echo "RC=$?"
"#,
            home = dir.display(),
            sleeps_log = sleeps_log.display(),
            marker = killed_marker.display(),
            term_marker = term_marker.display(),
            sigkill_marker = sigkill_marker.display(),
        );
        let harness_path = dir.join("harness.sh");
        std::fs::write(&harness_path, harness).unwrap();
        chmod_x(&harness_path);

        let bin = dir.join("bin");
        std::fs::create_dir(&bin).unwrap();
        let write_shim = |name: &str, body: String| {
            let p = bin.join(name);
            std::fs::write(&p, format!("#!/bin/sh\n{body}")).unwrap();
            chmod_x(&p);
        };

        write_shim("id", "echo 501\n".to_string());
        write_shim("pgrep", "echo \"${PGREP_PID:-4242}\"\n".to_string());
        write_shim(
            "launchctl",
            format!(
                "if [ \"${{LAUNCHCTL_FAIL:-0}}\" = \"1\" ]; then exit 1; fi\n\
                 if [ -f \"{term_marker}\" ] && [ \"${{LAUNCHCTL_FAIL_AFTER_TERM:-0}}\" = \"1\" ]; then exit 1; fi\n\
                 if [ \"${{LAUNCHCTL_EMPTY:-0}}\" = \"1\" ]; then exit 0; fi\n\
                 printf 'PID\\tStatus\\tLabel\\n'\n\
                 if [ -n \"${{LAUNCHD_PID:-}}\" ]; then printf '%s\\t0\\tcom.user.custom-freenet\\n' \"$LAUNCHD_PID\"; fi\n\
                 if [ -f \"{term_marker}\" ] && [ -n \"${{LAUNCHD_PID_AFTER_TERM:-}}\" ]; then printf '%s\\t0\\tcom.user.custom-freenet\\n' \"$LAUNCHD_PID_AFTER_TERM\"; fi\n\
                 exit 0\n",
                term_marker = term_marker.display(),
            ),
        );
        write_shim(
            "ps",
            format!(
                "for a in \"$@\"; do case \"$a\" in \
                 uid=) echo 501; exit 0;; \
                 ppid=) echo \"$HOLDER_PPID\"; exit 0;; \
                 stat=) echo \"S\"; exit 0;; \
                 lstart=) if [ -f \"{term_marker}\" ] && [ -n \"${{LSTART_AFTER_TERM:-}}\" ]; then echo \"$LSTART_AFTER_TERM\"; else echo \"Mon Dec 21 12:00:00 2026\"; fi; exit 0;; \
                 comm=) echo \"${{HOLDER_COMM:-$HOLDER_BIN}}\"; exit 0;; \
                 command=) echo \"$HOLDER_BIN network${{HOLDER_EXTRA_ARGS:+ $HOLDER_EXTRA_ARGS}}\"; exit 0;; esac; done\nexit 0\n",
                term_marker = term_marker.display(),
            ),
        );
        write_shim("timeout", "shift\nexec \"$@\"\n".to_string());

        let path_env = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
        let default_holder_bin = holder_bin.display().to_string();
        let ondisk_bin_str = ondisk_bin.display().to_string();

        let reset_markers = || {
            std::fs::remove_file(&killed_marker).ok();
            std::fs::remove_file(&term_marker).ok();
            std::fs::remove_file(&sigkill_marker).ok();
            std::fs::remove_file(&sleeps_log).ok();
        };

        let run_case = |envs: &[(&str, &str)]| -> String {
            reset_markers();
            let mut cmd = std::process::Command::new("sh");
            cmd.arg(&harness_path)
                .env("PATH", &path_env)
                .env("HOLDER_PPID", "1")
                .env("HOLDER_BIN", &default_holder_bin);
            for &(k, v) in envs {
                cmd.env(k, v);
            }
            let out = cmd.output().expect("failed to run reap harness");
            String::from_utf8_lossy(&out.stdout).to_string()
        };

        // (a) Different-binary PPID==1 orphan -> REAPED (RC=0).
        let out_a = run_case(&[]);
        assert!(
            out_a.contains("RC=0") && killed_marker.exists(),
            "PPID==1 orphan must be REAPED (RC=0), got: {out_a}"
        );

        // (b) SAME-binary / same-version PPID==1 orphan (not in launchctl list)
        // -> REAPED (RC=0), matching Linux `test_systemd_execstartpre_kills_same_version_orphan` (#5577).
        let out_b = run_case(&[("HOLDER_BIN", &ondisk_bin_str)]);
        assert!(
            out_b.contains("RC=0") && killed_marker.exists(),
            "same-version PPID==1 orphan must be REAPED (#5577), got: {out_b}"
        );

        // (c) Direct LaunchAgent (PPID==1 AND listed in `launchctl list`) -> SPARED (RC=1).
        let out_c = run_case(&[("LAUNCHD_PID", "4242")]);
        assert!(
            out_c.contains("RC=1") && !term_marker.exists() && !sigkill_marker.exists(),
            "direct LaunchAgent in launchctl list must be SPARED (#5577), got: {out_c}"
        );

        // (d) `launchctl list` failure -> fail-safe SPARED with RC=2 so exit 43
        // backs off instead of permanently exiting 0 (#5577).
        let out_d = run_case(&[("LAUNCHCTL_FAIL", "1")]);
        assert!(
            out_d.contains("RC=2") && !term_marker.exists() && !sigkill_marker.exists(),
            "failing launchctl list must fail safe (RC=2) and SPARE candidate (#5577), got: {out_d}"
        );

        // (d2) `launchctl list` exits 0 with empty/headerless stdout -> fail-closed RC=2.
        let out_d2 = run_case(&[("LAUNCHCTL_EMPTY", "1")]);
        assert!(
            out_d2.contains("RC=2") && !term_marker.exists() && !sigkill_marker.exists(),
            "empty headerless launchctl list output must fail closed (RC=2), got: {out_d2}"
        );

        // (e) User-parented (PPID!=1) holder -> SPARED (RC=1).
        let out_e = run_case(&[("HOLDER_PPID", "4321")]);
        assert!(
            out_e.contains("RC=1") && !killed_marker.exists(),
            "user-parented (PPID!=1) holder must be SPARED, got: {out_e}"
        );

        // (f) Self-exclusion: holder PID == WRAPPER_CHILD_PID -> SPARED (RC=1).
        let out_f = run_case(&[("PGREP_PID", "999999")]);
        assert!(
            out_f.contains("RC=1") && !killed_marker.exists(),
            "own child PID must be SPARED, got: {out_f}"
        );

        // (g) Space-containing install path -> REAPED (RC=0).
        let spaced_dir = dir.join("Some User").join("bin");
        std::fs::create_dir_all(&spaced_dir).unwrap();
        let spaced_holder = spaced_dir.join("freenet");
        std::fs::write(&spaced_holder, "#!/bin/sh\nexit 0\n").unwrap();
        chmod_x(&spaced_holder);
        let spaced_str = spaced_holder.display().to_string();
        let out_g = run_case(&[("HOLDER_BIN", &spaced_str)]);
        assert!(
            out_g.contains("RC=0") && killed_marker.exists(),
            "PPID==1 orphan at a space-containing path must be REAPED, got: {out_g}"
        );

        // (h) Non-freenet comm (`/bin/sh`) -> SPARED (RC=1).
        let out_h = run_case(&[("HOLDER_COMM", "/bin/sh")]);
        assert!(
            out_h.contains("RC=1") && !killed_marker.exists(),
            "non-freenet comm must be SPARED (#6097), got: {out_h}"
        );

        // (i) PID reused (`lstart` changes after SIGTERM) -> TERM only, no SIGKILL.
        let out_i = run_case(&[
            ("IGNORE_TERM", "1"),
            ("LSTART_AFTER_TERM", "Mon Dec 21 12:05:00 2026"),
        ]);
        assert!(
            out_i.contains("RC=0") && term_marker.exists() && !sigkill_marker.exists(),
            "reused PID (different lstart after SIGTERM) must NOT receive SIGKILL (#6097), got: {out_i}"
        );

        // (j) Custom instance flag (`--ws-api-port 7510`) -> SPARED (RC=1).
        let out_j = run_case(&[("HOLDER_EXTRA_ARGS", "--ws-api-port 7510")]);
        assert!(
            out_j.contains("RC=1") && !term_marker.exists() && !sigkill_marker.exists(),
            "custom --ws-api-port holder must be SPARED without signaling (#6097), got: {out_j}"
        );

        // (k) Victim ignoring SIGTERM waits 45s (45 `sleep 1` ticks) before SIGKILL (#5577).
        let out_k = run_case(&[("IGNORE_TERM", "1")]);
        let sleep_ticks = std::fs::read_to_string(&sleeps_log)
            .unwrap_or_default()
            .lines()
            .filter(|l| l.trim() == "1")
            .count();
        assert!(
            out_k.contains("RC=0") && term_marker.exists() && sigkill_marker.exists(),
            "stubborn orphan ignoring SIGTERM must escalate to SIGKILL: {out_k}"
        );
        assert_eq!(
            sleep_ticks, 45,
            "SIGTERM drain grace before SIGKILL must be 45s (#5577), got {sleep_ticks}s"
        );

        // (l) Pre-SIGKILL launchd re-check: PID appears in `launchctl list` after
        // SIGTERM -> TERM sent, SIGKILL NOT sent (regression for M3).
        let out_l = run_case(&[("IGNORE_TERM", "1"), ("LAUNCHD_PID_AFTER_TERM", "4242")]);
        assert!(
            out_l.contains("RC=0") && term_marker.exists() && !sigkill_marker.exists(),
            "PID listed in launchctl list before SIGKILL must NOT receive SIGKILL, got: {out_l}"
        );

        // (m) Pre-SIGKILL launchd re-check: `launchctl list` fails after SIGTERM
        // -> fail-safe skips SIGKILL.
        let out_m = run_case(&[("IGNORE_TERM", "1"), ("LAUNCHCTL_FAIL_AFTER_TERM", "1")]);
        assert!(
            out_m.contains("RC=0") && term_marker.exists() && !sigkill_marker.exists(),
            "failed launchctl list before SIGKILL must fail safe and skip SIGKILL, got: {out_m}"
        );

        // (n) STOP_REQUESTED=1 aborts cleanly with RC=3 and zero signals.
        let out_n = run_case(&[("STOP_REQUESTED", "1")]);
        assert!(
            out_n.contains("RC=3") && !term_marker.exists() && !sigkill_marker.exists(),
            "STOP_REQUESTED=1 must abort reap cleanly with RC=3, got: {out_n}"
        );
    }

    /// One holder process as the systemd ExecStartPre reaper sees it.
    #[cfg(target_os = "linux")]
    #[derive(Clone, Copy)]
    struct ReapCase<'a> {
        /// PPID field of `/proc/PID/stat`. `None` = stat unreadable.
        ppid: Option<&'a str>,
        /// The comm field as it appears in `/proc/PID/stat` (it may contain
        /// spaces and `)`).
        stat_comm: &'a str,
        /// Contents of `/proc/PID/comm`.
        comm: &'a str,
        /// What `ps -o args=` prints for it.
        args: &'a str,
        /// Its environment, one `NAME=value` per entry. `None` = unreadable.
        env: Option<&'a [&'a str]>,
        /// Contents of `/proc/PID/cgroup`.
        cgroup: &'a str,
        /// What `systemctl show -p MainPID <unit of cgroup>` answers. `None` =
        /// systemctl fails (for the whole run: the flag is global). `Some("SELF")` = this holder's own PID. A unit the
        /// manager does not know answers `MainPID=0`, as real systemd does.
        main_pid: Option<&'a str>,
        /// Which `.service` of the cgroup path `main_pid` answers for (every
        /// other one answers 0). `None` = the last one listed (a harness
        /// default; the pre-flight itself asks about every one).
        main_pid_unit: Option<&'a str>,
        /// The holder ignores SIGTERM and only dies on SIGKILL.
        ignores_term: bool,
        /// The holder ignores SIGKILL too (exercises the post-KILL wait).
        ignores_kill: bool,
        /// After SIGTERM its PID is reused by a process with this comm.
        comm_after_term: Option<&'a str>,
        /// SIGTERM fails (EPERM / already gone).
        term_fails: bool,
    }

    #[cfg(target_os = "linux")]
    const USER_UNIT_CGROUP: &str =
        "0::/user.slice/user-1000.slice/user@1000.service/app.slice/freenet.service\n";
    #[cfg(target_os = "linux")]
    const SYSTEM_UNIT_CGROUP: &str = "0::/system.slice/freenet.service\n";
    #[cfg(target_os = "linux")]
    const SESSION_CGROUP: &str = "0::/user.slice/user-1000.slice/session-3.scope\n";

    /// A default node that outlived its login session (#5187): init adopted
    /// it, it sits in the dead session's scope, not in any service.
    #[cfg(target_os = "linux")]
    const SESSION_ORPHAN: ReapCase<'static> = ReapCase {
        ppid: Some("1"),
        stat_comm: "freenet network",
        comm: "freenet",
        args: "/home/u/.local/bin/freenet network",
        env: Some(&["HOME=/home/u", "FREENET_WS_API_ADDRESS=127.0.0.1"]),
        cgroup: SESSION_CGROUP,
        main_pid: Some("0"),
        main_pid_unit: None,
        ignores_term: false,
        ignores_kill: false,
        comm_after_term: None,
        term_fails: false,
    };

    /// What the reaper did to a holder.
    #[cfg(target_os = "linux")]
    #[derive(Debug, PartialEq, Eq)]
    enum Reaped {
        Spared,
        /// SIGTERM was enough.
        Terminated,
        /// SIGTERM was ignored for the whole wait, so SIGKILL followed.
        Killed,
    }

    /// Shared harness for the systemd ExecStartPre self-heal DECISION tests
    /// (#3967, #5187). The render + `sh -n` test proves the inline body PARSES;
    /// the tests built on this harness prove it DECIDES correctly.
    ///
    /// Renders the requested unit, extracts the `ExecStartPre` `/bin/sh -c '...'`
    /// body and collapses systemd's `$$` -> `$`. Every `/proc` path is
    /// redirected into a fixture tree (so the body cannot read the real
    /// `/proc`), `pgrep`/`ps`/`systemctl` are PATH shims answering from that
    /// tree, and `kill`/`sleep` are shell functions (functions beat the
    /// builtins) that record signals per PID and make the wait loops instant.
    /// `run(own_cgroup, holders)` gives holder `i` the PID `5_000_000 + i` and
    /// reports what happened to each, plus how many 1s sleeps the body took.
    ///
    /// Linux-only because the unit generators are `#[cfg(target_os = "linux")]`.
    #[cfg(target_os = "linux")]
    fn systemd_heal_harness(
        dir: &std::path::Path,
        system_unit: bool,
    ) -> impl Fn(&str, &[ReapCase<'_>]) -> (Vec<Reaped>, usize) {
        use std::os::unix::fs::PermissionsExt;

        let log_dir = dir.join("logs");
        let binary = dir.join("freenet");
        let unit = if system_unit {
            generate_system_service_file(&binary, &log_dir, "test", dir)
        } else {
            generate_user_service_file(&binary, &log_dir)
        };
        let pre = unit
            .lines()
            .find(|l| l.starts_with("ExecStartPre=-/bin/sh -c "))
            .expect("unit must have a self-heal ExecStartPre");
        let body = pre
            .strip_prefix("ExecStartPre=-/bin/sh -c '")
            .and_then(|s| s.strip_suffix('\''))
            .expect("ExecStartPre quoting unexpected")
            .replace("$$", "$");

        let fix = dir.join("fix");
        // The pre-flight sh's own cgroup first (its PID is not known in
        // advance), then every other /proc path into the per-PID tree.
        assert!(
            body.contains("/proc/$self/cgroup"),
            "ExecStartPre no longer reads its own cgroup; update the harness"
        );
        let body = body
            .replace(
                "/proc/$self/cgroup",
                &format!("{}/own_cgroup", fix.display()),
            )
            .replace("/proc/", &format!("{}/proc/", fix.display()));

        let bin = dir.join("bin");
        std::fs::create_dir(&bin).unwrap();
        for (name, src) in [
            // Each shim insists on the exact call shape the body uses, so a
            // changed flag (e.g. dropping `-u`) fails the baseline case.
            (
                "pgrep",
                format!(
                    "[ \"$*\" = \"-f -u $(id -u) freenet network\" ] || exit 3; \
                     cat \"{f}/pids\" \"{f}/self\"\n",
                    f = fix.display()
                ),
            ),
            (
                "ps",
                format!(
                    "[ \"$1 $2 $3 $4\" = \"-ww -o args= -p\" ] || exit 3; \
                     cat \"{}/proc/$5/args\" 2>/dev/null\n",
                    fix.display()
                ),
            ),
            // systemctl show -p MainPID UNIT (system manager only). An unknown
            // unit answers MainPID=0 like real systemd, and is recorded: the
            // harness fails if the body asked about a unit the case did not
            // register, i.e. derived the wrong unit from the cgroup.
            (
                "systemctl",
                format!(
                    "[ \"$# $1 $2 $3\" = \"4 show -p MainPID\" ] || exit 3; \
                     [ -f \"{f}/systemctl_down\" ] && exit 1; \
                     echo \"$4\" >> \"{f}/queries\"; \
                     cat \"{f}/units/$4\" 2>/dev/null && exit 0; \
                     echo \"$4\" >> \"{f}/unknown_units\"; echo MainPID=0\n",
                    f = fix.display()
                ),
            ),
            (
                "timeout",
                "[ \"$1\" = 5 ] || exit 3\nshift\nexec \"$@\"\n".to_string(),
            ),
        ] {
            let p = bin.join(name);
            std::fs::write(&p, format!("#!/bin/sh\n{src}")).unwrap();
            std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
        }

        let harness_path = dir.join("harness.sh");
        let fixd = fix.display().to_string();
        std::fs::write(
            &harness_path,
            format!(
                "#!/bin/sh\nkill() {{ sig=\"\"; case \"$1\" in -*) sig=\"$1\"; shift;; esac; \
                 s=\"{fixd}/sig/$1\"; \
                 case \"$sig\" in \
                 -0) [ -f \"$s.KILL\" ] && [ ! -f \"{fixd}/proc/$1/ignores_kill\" ] && return 1; \
                 [ -f \"$s.TERM\" ] && [ ! -f \"{fixd}/proc/$1/ignores_term\" ] && return 1; \
                 return 0;; \
                 -TERM|-15) [ -f \"{fixd}/proc/$1/term_fails\" ] && return 1; : > \"$s.TERM\"; \
                 [ -f \"{fixd}/proc/$1/comm_after_term\" ] && \
                 cp \"{fixd}/proc/$1/comm_after_term\" \"{fixd}/proc/$1/comm\"; return 0;; \
                 -KILL|-9) : > \"$s.KILL\"; return 0;; \
                 *) return 0;; esac; }}\n\
                 sleep() {{ echo \"$1\" >> \"{fixd}/sleeps\"; }}\n\
                 echo $$ > \"{fixd}/self\"; d=\"{fixd}/proc/$$\"; mkdir \"$d\"; \
                 echo \"$$ (sh) S 1 1 1 0 -1\" > \"$d/stat\"; echo freenet > \"$d/comm\"; \
                 echo \"sh -c freenet network\" > \"$d/args\"; : > \"$d/environ\"; \
                 echo 0::/user.slice/session-9.scope > \"$d/cgroup\"\n{body}\n"
            ),
        )
        .unwrap();
        let path_env = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());

        move |own_cgroup: &str, holders: &[ReapCase<'_>]| -> (Vec<Reaped>, usize) {
            std::fs::remove_dir_all(&fix).ok();
            for sub in ["proc", "sig", "units"] {
                std::fs::create_dir_all(fix.join(sub)).unwrap();
            }
            std::fs::write(fix.join("own_cgroup"), own_cgroup).unwrap();
            // Above the kernel's PID_MAX_LIMIT (2^22): no real process can
            // have these PIDs, so they cannot collide with the harness sh's
            // own, and a `kill` that ever escaped the shell function would
            // fail with ESRCH instead of hitting something.
            let pids: Vec<String> = (0..holders.len())
                .map(|i| (5_000_000 + i).to_string())
                .collect();
            std::fs::write(fix.join("pids"), pids.join("\n") + "\n").unwrap();
            for (pid, h) in pids.iter().zip(holders) {
                let d = fix.join("proc").join(pid);
                std::fs::create_dir(&d).unwrap();
                if let Some(ppid) = h.ppid {
                    // "PID (comm) STATE PPID ...".
                    std::fs::write(
                        d.join("stat"),
                        format!("{pid} ({}) S {ppid} 1 1 0 -1\n", h.stat_comm),
                    )
                    .unwrap();
                }
                std::fs::write(d.join("comm"), format!("{}\n", h.comm)).unwrap();
                std::fs::write(d.join("args"), format!("{}\n", h.args)).unwrap();
                if let Some(env) = h.env {
                    let environ: String = env.iter().map(|e| format!("{e}\0")).collect();
                    std::fs::write(d.join("environ"), environ).unwrap();
                }
                std::fs::write(d.join("cgroup"), h.cgroup).unwrap();
                if h.ignores_term {
                    std::fs::write(d.join("ignores_term"), "").unwrap();
                }
                if h.ignores_kill {
                    std::fs::write(d.join("ignores_kill"), "").unwrap();
                }
                if let Some(comm) = h.comm_after_term {
                    std::fs::write(d.join("comm_after_term"), format!("{comm}\n")).unwrap();
                }
                if h.term_fails {
                    std::fs::write(d.join("term_fails"), "").unwrap();
                }
                match h.main_pid {
                    None => std::fs::write(fix.join("systemctl_down"), "").unwrap(),
                    Some(mp) => {
                        // Answer for every `.service` in the cgroup path; any
                        // other query is recorded as unknown and fails the run.
                        let units: Vec<&str> = h
                            .cgroup
                            .lines()
                            .flat_map(|l| l.split('/'))
                            .filter(|c| c.ends_with(".service"))
                            .collect();
                        let owner = h.main_pid_unit.or(units.last().copied());
                        for unit in &units {
                            let answer = if Some(*unit) == owner {
                                if mp == "SELF" { pid.as_str() } else { mp }
                            } else {
                                "0"
                            };
                            std::fs::write(
                                fix.join("units").join(unit),
                                format!("MainPID={answer}\n"),
                            )
                            .unwrap();
                        }
                    }
                }
            }
            // The units run /bin/sh; pin the locale the regexes see.
            let out = std::process::Command::new("/bin/sh")
                .arg(&harness_path)
                .env("PATH", &path_env)
                .env("LC_ALL", "C")
                .output()
                .expect("failed to run systemd heal harness");
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert!(
                out.status.success(),
                "pre-flight body exited non-zero: {stderr}"
            );
            let unknown = std::fs::read_to_string(fix.join("unknown_units")).unwrap_or_default();
            assert!(
                unknown.is_empty(),
                "pre-flight queried units the case did not register: {unknown}"
            );
            // The pre-flight's own sh was offered by pgrep as a perfect target
            // and must never be signalled.
            let self_pid = std::fs::read_to_string(fix.join("self")).unwrap();
            assert!(
                !fix.join("sig")
                    .join(format!("{}.TERM", self_pid.trim()))
                    .exists(),
                "the pre-flight signalled its own sh"
            );
            let sleeps = std::fs::read_to_string(fix.join("sleeps")).unwrap_or_default();
            assert!(
                sleeps.lines().all(|l| l == "1"),
                "every wait step must be `sleep 1`: {sleeps:?}"
            );
            let sleeps = sleeps.lines().count();
            // One MainPID query per distinct unit: cgroup v1 repeats the same
            // path on every controller line.
            let queries = std::fs::read_to_string(fix.join("queries")).unwrap_or_default();
            let mut distinct: Vec<&str> = queries.lines().collect();
            distinct.sort_unstable();
            distinct.dedup();
            assert_eq!(
                distinct.len(),
                queries.lines().count(),
                "a unit was queried twice: {queries:?}"
            );
            let reaped: Vec<Reaped> = pids
                .iter()
                .map(|pid| {
                    let s = fix.join("sig").join(pid);
                    match (
                        s.with_extension("TERM").exists(),
                        s.with_extension("KILL").exists(),
                    ) {
                        (false, false) => Reaped::Spared,
                        (true, false) => Reaped::Terminated,
                        (true, true) => Reaped::Killed,
                        (false, true) => panic!("SIGKILL without a preceding SIGTERM"),
                    }
                })
                .collect();
            // The only output is one journal line per holder the pre-flight
            // tried to stop; anything else (e.g. `[: unexpected operator`) is a
            // broken body that the unit's `-` prefix would hide.
            let expected: Vec<String> = pids
                .iter()
                .zip(holders)
                .zip(&reaped)
                .filter(|((_, h), r)| **r != Reaped::Spared || h.term_fails)
                .map(|((pid, _), _)| format!("freenet pre-flight: stopping orphaned node {pid}"))
                .collect();
            assert_eq!(
                stderr.lines().collect::<Vec<_>>(),
                expected,
                "pre-flight output must be exactly one log line per victim"
            );
            (reaped, sleeps)
        }
    }

    /// Behavioral regression for the systemd self-heal decision (#3967,
    /// #5187), on BOTH units: which holders are reaped and which are spared.
    #[test]
    #[cfg(target_os = "linux")]
    fn test_systemd_execstartpre_heal_decision_behavior() {
        use Reaped::*;
        for system_unit in [false, true] {
            let which = if system_unit { "system" } else { "user" };
            let (own, other) = if system_unit {
                (SYSTEM_UNIT_CGROUP, USER_UNIT_CGROUP)
            } else {
                (USER_UNIT_CGROUP, SYSTEM_UNIT_CGROUP)
            };
            let tmp = tempfile::tempdir().unwrap();
            let run = systemd_heal_harness(tmp.path(), system_unit);
            let one = |case: ReapCase<'_>| run(own, &[case]).0.remove(0);
            let o = SESSION_ORPHAN;

            assert_eq!(
                one(o),
                Terminated,
                "{which}: a session orphan must be reaped"
            );

            // Still parented by a live shell: it wins the port, we stand down.
            assert_eq!(
                one(ReapCase {
                    ppid: Some("4321"),
                    ..o
                }),
                Spared,
                "{which}: a shell-parented (PPID!=1) holder must be left alone"
            );

            // A `screen -dmS x freenet network` server or a wrapper shell has
            // the pattern in its argv but is not a freenet binary.
            for comm in ["screen", "sh", "tmux: server"] {
                assert_eq!(
                    one(ReapCase { comm, ..o }),
                    Spared,
                    "{which}: a PPID==1 `{comm}` whose argv mentions `freenet network` \
                     must not be killed"
                );
            }

            // A deliberately separate instance (developer test node, second
            // peer) is not this unit's node.
            for args in [
                "/usr/local/bin/freenet network --ws-api-port 7801 --network-port 31501",
                "freenet network --config-dir /srv/peer2/config",
            ] {
                assert_eq!(
                    one(ReapCase { args, ..o }),
                    Spared,
                    "{which}: `{args}` is a separate instance and must not be killed"
                );
            }
            for env in [
                &["A=1", "WS_API_PORT=7801"][..],
                &["CONFIG_DIR=/srv/p2"][..],
            ] {
                assert_eq!(
                    one(ReapCase {
                        env: Some(env),
                        ..o
                    }),
                    Spared,
                    "{which}: a node configured by {env:?} is a separate instance"
                );
            }

            // Only the exact variable names count, not a suffix of another.
            assert_eq!(
                one(ReapCase {
                    env: Some(&["FOO_CONFIG_DIR=x", "MY_WS_API_PORT=1"]),
                    ..o
                }),
                Terminated,
                "{which}: FOO_CONFIG_DIR / MY_WS_API_PORT are not the node's settings"
            );
            // An environment that cannot be read errs towards sparing.
            assert_eq!(
                one(ReapCase { env: None, ..o }),
                Spared,
                "{which}: an unreadable /proc/PID/environ must not lead to a kill"
            );

            // The OTHER unit's live node, and any other service's main
            // process. Under the system manager a healthy Type=simple node has
            // PPID 1, so only the cgroup + MainPID tell it apart.
            let mut service_cgroups = vec![
                "0::/system.slice/freenet-hosted.service\n",
                // A service that delegates a sub-cgroup to its payload.
                "0::/system.slice/hosted.service/payload\n",
                // A unit name may contain ':'.
                "0::/system.slice/a:b.service\n",
                // cgroup v1: several hierarchy lines, naming different units
                // and repeating one.
                "12:pids:/system.slice/other.service\n\
                 5:cpu,cpuacct:/system.slice/freenet.service\n\
                 1:name=systemd:/system.slice/freenet.service\n",
            ];
            if !system_unit {
                // The system unit's own live node, seen from the user unit.
                service_cgroups.push(other);
            }
            for cgroup in service_cgroups {
                assert_eq!(
                    one(ReapCase {
                        cgroup,
                        main_pid: Some("SELF"),
                        ..o
                    }),
                    Spared,
                    "{which}: the main process of another systemd service must never \
                     be killed, even with PPID 1 (cgroup {cgroup:?})"
                );
                // ...and if the manager cannot be asked, err towards sparing.
                assert_eq!(
                    one(ReapCase {
                        cgroup,
                        main_pid: None,
                        ..o
                    }),
                    Spared,
                    "{which}: an unanswerable MainPID query must not lead to a kill"
                );
            }

            // The USER unit's live node, seen from the system unit: the user
            // manager is its parent, so PPID alone spares it.
            if system_unit {
                assert_eq!(
                    one(ReapCase {
                        ppid: Some("1376"),
                        cgroup: other,
                        ..o
                    }),
                    Spared,
                    "system: the user unit's node (parented by the user manager) must be spared"
                );
            }

            // A PPID==1 process in a cgroup whose unit the system manager does
            // not know (MainPID=0) is not anyone's main process: reaped.
            assert_eq!(
                one(ReapCase {
                    cgroup: "0::/system.slice/gone.service\n",
                    main_pid: Some("0"),
                    ..o
                }),
                Terminated,
                "{which}: a process in an unknown unit's cgroup must be reaped"
            );

            // A service that delegates a sub-cgroup itself named `*.service`:
            // the OUTER unit's MainPID is this node, so it is spared.
            assert_eq!(
                one(ReapCase {
                    cgroup: "0::/system.slice/deleg.service/payload.service\n",
                    main_pid: Some("SELF"),
                    main_pid_unit: Some("deleg.service"),
                    ..o
                }),
                Spared,
                "{which}: a node owned by ANY .service in its cgroup path must be spared"
            );

            // A process in a user-manager service with PPID 1 (the manager
            // died): the system manager knows neither unit, so it is reaped.
            assert_eq!(
                one(ReapCase {
                    cgroup: "0::/user.slice/user-1000.slice/user@1000.service/app.slice/other.service\n",
                    main_pid: Some("0"),
                    ..o
                }),
                Terminated,
                "{which}: an orphan in a user-manager service cgroup must be reaped"
            );

            // A comm containing `) S 1 ` must not forge the PPID field: the
            // parse uses the LAST `)` in /proc/PID/stat.
            assert_eq!(
                one(ReapCase {
                    ppid: Some("4321"),
                    stat_comm: "x) S 1 y",
                    ..o
                }),
                Spared,
                "{which}: the PPID is read after the final ')'"
            );

            // An orphan left in some other service's cgroup that is NOT that
            // service's main process (e.g. `@reboot nohup freenet network &`
            // from cron) is still the #3967 case and is reaped.
            assert_eq!(
                one(ReapCase {
                    cgroup: "0::/system.slice/cron.service\n",
                    main_pid: Some("812"),
                    ..o
                }),
                Terminated,
                "{which}: a non-main orphan in another service's cgroup must be reaped"
            );

            // A leftover systemd failed to kill in THIS unit's own cgroup.
            assert_eq!(
                one(ReapCase {
                    cgroup: own,
                    main_pid: Some("0"),
                    ..o
                }),
                Terminated,
                "{which}: a PPID==1 leftover in this unit's own cgroup must be reaped"
            );
            // ...without asking the manager about its own unit at all.
            assert_eq!(
                one(ReapCase {
                    cgroup: own,
                    main_pid: None,
                    ..o
                }),
                Terminated,
                "{which}: the own-cgroup leftover must not depend on a MainPID query"
            );
            // A cgroup that is no service needs no query either.
            assert_eq!(
                one(ReapCase {
                    main_pid: None,
                    ..o
                }),
                Terminated,
                "{which}: a session orphan must not depend on a MainPID query"
            );

            // A scope nested under `user@UID.service` (e.g. a tmux server
            // with PPID 1 spawned it) is attributed to that service; its
            // MainPID is the user manager, so the node is an orphan.
            assert_eq!(
                one(ReapCase {
                    cgroup: "0::/user.slice/user-1000.slice/user@1000.service/tmux-spawn-1.scope\n",
                    main_pid: Some("1376"),
                    ..o
                }),
                Terminated,
                "{which}: an orphan under a user-manager scope must be reaped"
            );

            // Unreadable /proc entries err towards NOT killing.
            assert_eq!(
                one(ReapCase { ppid: None, ..o }),
                Spared,
                "{which}: an unreadable /proc/PID/stat must not lead to a kill"
            );
            assert_eq!(
                one(ReapCase { cgroup: "", ..o }),
                Spared,
                "{which}: an unreadable /proc/PID/cgroup must not lead to a kill"
            );
            assert_eq!(
                one(ReapCase { args: "", ..o }),
                Spared,
                "{which}: an unreadable command line must not lead to a kill"
            );

            // A failed SIGTERM (EPERM, already gone) costs no wait and no KILL.
            assert_eq!(
                run(
                    own,
                    &[ReapCase {
                        term_fails: true,
                        ..o
                    }]
                ),
                (vec![Spared], 0),
                "{which}: a holder that could not be signalled must not be waited on"
            );

            // A holder that exits on SIGTERM costs no wait at all.
            assert_eq!(run(own, &[o]), (vec![Terminated], 0));

            // A holder that ignores SIGTERM gets the full 45s grace (the unit's
            // TimeoutStopSec), then SIGKILL; it dies at once, so no settle wait.
            assert_eq!(
                run(
                    own,
                    &[ReapCase {
                        ignores_term: true,
                        ..o
                    }]
                ),
                (vec![Killed], 45),
                "{which}: SIGTERM, 45s grace, then SIGKILL"
            );
            // One that survives SIGKILL too gets the 5s settle wait, then the
            // pre-flight gives up and lets ExecStart report it.
            assert_eq!(
                run(
                    own,
                    &[ReapCase {
                        ignores_term: true,
                        ignores_kill: true,
                        ..o
                    }]
                ),
                (vec![Killed], 50),
                "{which}: the post-SIGKILL wait is bounded at 5s"
            );
            // Its PID reused by something else during the grace period: no
            // SIGKILL for the newcomer.
            assert_eq!(
                run(
                    own,
                    &[ReapCase {
                        ignores_term: true,
                        comm_after_term: Some("bash"),
                        ..o
                    }]
                ),
                (vec![Terminated], 50),
                "{which}: a recycled PID must not get SIGKILL"
            );

            // Several holders at once: each is decided on its own, and the
            // shared wait still escalates only the one ignoring SIGTERM.
            assert_eq!(
                run(
                    own,
                    &[
                        o,
                        ReapCase {
                            comm: "screen",
                            ..o
                        },
                        ReapCase {
                            ignores_term: true,
                            ..o
                        },
                        ReapCase {
                            cgroup: other,
                            main_pid: Some("SELF"),
                            ..o
                        },
                    ]
                ),
                (vec![Terminated, Spared, Killed, Spared], 45),
                "{which}: mixed holders must each get their own decision"
            );
        }
    }

    /// Regression for the same-version orphan wedge (#5187): an init-adopted
    /// orphan (PPID==1) MUST be reaped whatever its version. The earlier
    /// pre-flight version-compared and deferred to a same-version holder,
    /// which wedged the unit into success-but-dead (ExecStart exits 43, no
    /// restart) with the node running unsupervised forever. The pre-flight no
    /// longer runs any binary (pinned in
    /// `test_systemd_execstartpre_doubles_shell_dollars`), so a session
    /// orphan is reaped without its version being consulted.
    #[test]
    #[cfg(target_os = "linux")]
    fn test_systemd_execstartpre_kills_same_version_orphan() {
        let tmp = tempfile::tempdir().unwrap();
        let run = systemd_heal_harness(tmp.path(), false);
        assert_eq!(
            run(USER_UNIT_CGROUP, &[SESSION_ORPHAN]).0,
            vec![Reaped::Terminated],
            "systemd self-heal must reap a same-version PPID==1 orphan; sparing \
             it wedges the unit into success-but-dead / unsupervised mode (#5187)"
        );
    }

    #[test]
    #[cfg(target_os = "macos")]
    fn test_launchd_plist_generation() {
        let binary_path = PathBuf::from("/usr/local/bin/freenet");
        let log_dir = PathBuf::from("/Users/test/Library/Logs/freenet");
        let plist_content = generate_plist(&binary_path, &log_dir);

        // Verify it's valid plist structure
        assert!(plist_content.contains("<?xml version=\"1.0\""));
        assert!(plist_content.contains("<plist version=\"1.0\">"));
        assert!(plist_content.contains("</plist>"));

        // Verify the label is set
        assert!(plist_content.contains("<string>org.freenet.node</string>"));

        // Verify it references the correct binary
        assert!(plist_content.contains("/usr/local/bin/freenet"));

        // Stdout/stderr are discarded; the tracing layer writes its own
        // size-capped rolling logs and `freenet service report` collects
        // them. Writing launchd output to a fixed freenet.log /
        // freenet.error.log caused unbounded growth (issue #4251).
        assert!(plist_content.contains("<string>/dev/null</string>"));
        assert!(
            !plist_content.contains("/Users/test/Library/Logs/freenet/freenet.log"),
            "regression: launchd must not write stdout to a fixed unrotated log file (#4251)"
        );
        assert!(
            !plist_content.contains("/Users/test/Library/Logs/freenet/freenet.error.log"),
            "regression: launchd must not write stderr to a fixed unrotated log file (#4251)"
        );

        // Verify resource limits are set
        assert!(plist_content.contains("<key>NumberOfFiles</key>"));
        assert!(plist_content.contains("<integer>65536</integer>"));

        // Verify RunAtLoad is set
        assert!(plist_content.contains("<key>RunAtLoad</key>"));
        assert!(plist_content.contains("<true/>"));
    }

    #[test]
    fn test_should_purge_with_purge_flag() {
        assert!(should_purge(true, false).unwrap());
    }

    #[test]
    fn test_should_purge_with_keep_data_flag() {
        assert!(!should_purge(false, true).unwrap());
    }

    #[test]
    fn test_should_purge_no_flags_non_tty() {
        // In CI/test environments stdin is not a TTY, so this should default to false
        assert!(!should_purge(false, false).unwrap());
    }

    // ── remove_dir_if_empty (Windows uninstall leftover cleanup, #3904) ──

    #[test]
    fn test_remove_dir_if_empty_removes_empty_dir() {
        let tmp = tempfile::tempdir().unwrap();
        let empty = tmp.path().join("empty");
        std::fs::create_dir(&empty).unwrap();

        remove_dir_if_empty(&empty);

        assert!(!empty.exists(), "empty directory should have been removed");
    }

    #[test]
    fn test_remove_dir_if_empty_preserves_non_empty_dir() {
        // The whole point of this helper: if someone else dropped a file into
        // the parent (an unrelated app under `The Freenet Project Inc\`, or a
        // user-authored config file), we must NOT wipe it out. Any "looks
        // close to empty" heuristic would be catastrophic here.
        let tmp = tempfile::tempdir().unwrap();
        let nonempty = tmp.path().join("nonempty");
        std::fs::create_dir(&nonempty).unwrap();
        std::fs::write(nonempty.join("other_app.txt"), b"do not delete").unwrap();

        remove_dir_if_empty(&nonempty);

        assert!(nonempty.exists(), "non-empty directory must be preserved");
        assert!(
            nonempty.join("other_app.txt").exists(),
            "foreign files inside the parent must not be touched",
        );
    }

    #[test]
    fn test_remove_dir_if_empty_preserves_dir_with_subtree() {
        // Variant of the safety test above, but with a full subdirectory
        // tree instead of a single file. `read_dir().next().is_some()` must
        // treat a subdir as "non-empty" — we never want to pretend a parent
        // is empty just because all its direct children are directories.
        let tmp = tempfile::tempdir().unwrap();
        let project_parent = tmp.path().join("The Freenet Project Inc");
        let sibling_app = project_parent.join("OtherApp");
        let sibling_data = sibling_app.join("state");
        std::fs::create_dir_all(&sibling_data).unwrap();
        std::fs::write(sibling_data.join("state.bin"), b"unrelated").unwrap();

        remove_dir_if_empty(&project_parent);

        assert!(
            project_parent.exists(),
            "parent with a sibling app subtree must be preserved",
        );
        assert!(
            sibling_data.join("state.bin").exists(),
            "sibling app's data must not be touched",
        );
    }

    #[test]
    fn test_remove_dir_if_empty_noop_on_missing_path() {
        // The caller often passes a parent path that may or may not exist
        // (because ProjectDirs invents canonical locations even on systems
        // that have never installed Freenet). We must not error in that case.
        let tmp = tempfile::tempdir().unwrap();
        let missing = tmp.path().join("never-existed");

        // Must not panic and must not create the directory.
        remove_dir_if_empty(&missing);

        assert!(!missing.exists());
    }

    #[test]
    fn test_remove_dir_if_empty_noop_on_file() {
        // If someone's config lives at a path that happens to be a file and
        // not a directory, silently do nothing rather than erroring.
        let tmp = tempfile::tempdir().unwrap();
        let file = tmp.path().join("notadir");
        std::fs::write(&file, b"contents").unwrap();

        remove_dir_if_empty(&file);

        assert!(file.exists(), "regular file must be left alone");
    }

    #[test]
    fn test_remove_dir_if_empty_collapses_after_children_removed() {
        // Simulates the #3904 scenario: after `remove_if_exists` takes out
        // each of `data`, `config`, `cache` under a `Freenet\` parent, the
        // now-empty `Freenet\` parent must collapse.
        let tmp = tempfile::tempdir().unwrap();
        let parent = tmp.path().join("Freenet");
        let config = parent.join("config");
        std::fs::create_dir_all(&config).unwrap();
        std::fs::write(config.join("config.toml"), b"stuff").unwrap();

        // Recursive child removal then empty-parent cleanup, mirroring
        // purge_data_dirs' new structure.
        std::fs::remove_dir_all(&config).unwrap();
        remove_dir_if_empty(&parent);

        assert!(!parent.exists(), "parent should collapse once empty");
    }

    // ── purge_leaves_and_collapse integration (the call-site wiring) ──

    /// Build a `DataLeaves` under `base` that mirrors the Windows
    /// `%LOCALAPPDATA%` + `%APPDATA%` layout, except with tempdir-rooted
    /// paths so the tests run on any OS.
    fn seed_windows_like_layout(base: &Path) -> DataLeaves {
        let project_local = base.join("Local").join("The Freenet Project Inc");
        let project_roaming = base.join("Roaming").join("The Freenet Project Inc");
        let freenet_local = project_local.join("Freenet");
        let freenet_roaming = project_roaming.join("Freenet");

        let data_local = freenet_local.join("data");
        let data_roaming = freenet_roaming.join("data");
        let config = freenet_roaming.join("config");
        let config_local = freenet_local.join("config");
        let cache = freenet_local.join("cache");
        let log = base.join("Local").join("freenet").join("logs");

        for d in [
            &data_local,
            &data_roaming,
            &config,
            &config_local,
            &cache,
            &log,
        ] {
            std::fs::create_dir_all(d).unwrap();
            std::fs::write(d.join("placeholder.bin"), b"x").unwrap();
        }

        DataLeaves {
            data_local: Some(data_local),
            data_roaming: Some(data_roaming),
            config: Some(config),
            config_local: Some(config_local),
            cache: Some(cache),
            cache_lowercase: None,
            log: Some(log),
            collapse_parents: true,
        }
    }

    #[test]
    fn test_purge_leaves_and_collapse_cleans_windows_layout() {
        // This is the #3904 regression test proper: it exercises the full
        // call chain (DataLeaves → remove_if_exists per leaf → parent
        // collection → deepest-first collapse), not just the helper.
        // Reverting the parent collection or the `remove_dir_if_empty`
        // calls inside `purge_leaves_and_collapse` would cause this to fail.
        let tmp = tempfile::tempdir().unwrap();
        let leaves = seed_windows_like_layout(tmp.path());
        let freenet_local = leaves
            .data_local
            .as_ref()
            .unwrap()
            .parent()
            .unwrap()
            .to_path_buf();
        let freenet_roaming = leaves
            .config
            .as_ref()
            .unwrap()
            .parent()
            .unwrap()
            .to_path_buf();
        let log_parent = leaves.log.as_ref().unwrap().parent().unwrap().to_path_buf();

        purge_leaves_and_collapse(&leaves).unwrap();

        // Every leaf is gone.
        for leaf in [
            leaves.data_local.as_ref(),
            leaves.data_roaming.as_ref(),
            leaves.config.as_ref(),
            leaves.config_local.as_ref(),
            leaves.cache.as_ref(),
            leaves.log.as_ref(),
        ]
        .into_iter()
        .flatten()
        {
            assert!(!leaf.exists(), "leaf {} should be removed", leaf.display());
        }

        // The Freenet-owned parents collapsed...
        assert!(
            !freenet_local.exists(),
            "Local/.../Freenet/ should collapse"
        );
        assert!(
            !freenet_roaming.exists(),
            "Roaming/.../Freenet/ should collapse"
        );
        assert!(!log_parent.exists(), "Local/freenet/ should collapse");
    }

    #[test]
    fn test_purge_leaves_preserves_sibling_app_grandparent() {
        // Safety: `The Freenet Project Inc\` holds `Freenet\` (ours) and
        // could hold `OtherApp\` (unrelated). Only `Freenet\` is expendable.
        let tmp = tempfile::tempdir().unwrap();
        let leaves = seed_windows_like_layout(tmp.path());

        // Plant a sibling app next to our Freenet folder.
        let sibling = tmp
            .path()
            .join("Roaming")
            .join("The Freenet Project Inc")
            .join("OtherApp")
            .join("state.bin");
        std::fs::create_dir_all(sibling.parent().unwrap()).unwrap();
        std::fs::write(&sibling, b"dont touch").unwrap();

        purge_leaves_and_collapse(&leaves).unwrap();

        // Sibling and its grandparent both preserved.
        assert!(sibling.exists(), "sibling app data must survive");
        assert!(
            sibling.parent().unwrap().exists(),
            "sibling app directory must survive",
        );
        assert!(
            sibling.parent().unwrap().parent().unwrap().exists(),
            "`The Freenet Project Inc` grandparent must survive",
        );
    }

    #[test]
    fn test_purge_leaves_never_collapses_shared_parents_on_unix() {
        // Reproduces the codex-caught bug: on Linux `ProjectDirs` builds
        // `~/.local/share/freenet`, `~/.config/freenet`, `~/.cache/freenet`
        // (lowercase `freenet`; macOS uses its own `~/Library/...` scheme),
        // whose parents are shared across every app on the system. Collapsing
        // any of them, even when the `remove_dir_if_empty` non-empty check
        // makes it safe in practice on an active system, would wipe a shared
        // XDG root on a fresh account where Freenet was the only inhabitant.
        // The `collapse_parents: false` setting must suppress every collapse.
        // (The leaf basenames below are arbitrary — this test exercises the
        // parent-collapse suppression, not the leaf-name resolution.)
        let tmp = tempfile::tempdir().unwrap();

        // Each leaf sits in its own dedicated parent to verify each
        // collapse path independently.
        let shared_share = tmp.path().join("share");
        let shared_config = tmp.path().join("config");
        let shared_cache = tmp.path().join("cache");
        let shared_logs = tmp.path().join("state");

        let data = shared_share.join("Freenet");
        let config = shared_config.join("Freenet");
        let cache = shared_cache.join("Freenet");
        let log = shared_logs.join("freenet");

        for d in [&data, &config, &cache, &log] {
            std::fs::create_dir_all(d).unwrap();
            std::fs::write(d.join("a"), b"x").unwrap();
        }

        let leaves = DataLeaves {
            data_local: Some(data.clone()),
            data_roaming: None,
            config: Some(config.clone()),
            config_local: None,
            cache: Some(cache.clone()),
            cache_lowercase: None,
            log: Some(log.clone()),
            collapse_parents: false,
        };

        purge_leaves_and_collapse(&leaves).unwrap();

        // Every leaf removed.
        for leaf in [&data, &config, &cache, &log] {
            assert!(!leaf.exists(), "leaf {} should be removed", leaf.display());
        }

        // Every shared parent preserved — this is what protects
        // `~/.local/share/`, `~/.config/`, `~/.cache/`, `~/.local/state/`
        // on real systems.
        for parent in [&shared_share, &shared_config, &shared_cache, &shared_logs] {
            assert!(
                parent.exists(),
                "shared parent {} must NOT be collapsed on Unix",
                parent.display(),
            );
        }
    }

    #[test]
    fn test_purge_leaves_tolerates_missing_optional_leaves() {
        // Not every platform populates every leaf — an install that never
        // wrote to Roaming (legacy Windows) or never produced a
        // lowercase-cache variant still needs to clean up what IS there.
        let tmp = tempfile::tempdir().unwrap();
        let data_local = tmp.path().join("data");
        std::fs::create_dir_all(&data_local).unwrap();
        std::fs::write(data_local.join("a"), b"x").unwrap();

        let leaves = DataLeaves {
            data_local: Some(data_local.clone()),
            data_roaming: None,
            config: None,
            config_local: None,
            cache: None,
            cache_lowercase: None,
            log: None,
            collapse_parents: false,
        };

        purge_leaves_and_collapse(&leaves).unwrap();

        assert!(!data_local.exists(), "leaf should be removed");
    }

    #[test]
    fn test_purge_leaves_removes_config_in_local_app_data() {
        // Regression for the Windows-uninstall config-leftover bug
        // (#3904 follow-up, addressed in PR #3969): on Windows the
        // running node writes config to `config_local_dir()` (Local
        // AppData), not `config_dir()` (Roaming) — see `Config::build`
        // in config.rs which uses `defaults.config_local_dir()`. The
        // pre-fix `purge_leaves_and_collapse` only knew about the
        // Roaming `config` leaf, so it left
        // `%LOCALAPPDATA%\The Freenet Project Inc\Freenet\config\`
        // behind on every Windows uninstall.
        let tmp = tempfile::tempdir().unwrap();
        let freenet_local = tmp
            .path()
            .join("Local")
            .join("The Freenet Project Inc")
            .join("Freenet");
        let config_local = freenet_local.join("config");
        std::fs::create_dir_all(&config_local).unwrap();
        std::fs::write(config_local.join("config.toml"), b"x").unwrap();

        let leaves = DataLeaves {
            data_local: None,
            data_roaming: None,
            config: None,
            config_local: Some(config_local.clone()),
            cache: None,
            cache_lowercase: None,
            log: None,
            collapse_parents: true,
        };

        purge_leaves_and_collapse(&leaves).unwrap();

        assert!(
            !config_local.exists(),
            "config_local leaf must be removed (the #3904 follow-up regression)",
        );
        assert!(
            !freenet_local.exists(),
            "the now-empty Freenet parent should also collapse",
        );
    }

    /// On Linux/macOS the `directories` crate aliases `config_local_dir`
    /// to `config_dir`, so `DataLeaves::from_project_dirs()` must leave
    /// `config_local` empty after the dedup branches at
    /// `from_project_dirs` reject it. If a future refactor reorders the
    /// dedup conditions and lets `config_local` be `Some` on Linux, the
    /// purge code path would attempt to remove `~/.config/Freenet` a
    /// second time (harmless via `remove_if_exists`, but masks a real
    /// regression). This test pins the invariant.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn test_from_project_dirs_leaves_config_local_empty_on_unix() {
        let leaves = DataLeaves::from_project_dirs();
        assert!(
            leaves.config_local.is_none(),
            "config_local must alias config on Linux/macOS to avoid double removal; got {:?}",
            leaves.config_local,
        );
        assert!(
            !leaves.collapse_parents,
            "collapse_parents must stay false off Windows so shared XDG roots are never collapsed",
        );
    }

    /// Regression for #3907: `freenet uninstall --purge --system` on Linux
    /// resolves the service user's data via a hardcoded XDG layout. The leaf
    /// directories MUST be lowercase `freenet`, matching what the running node
    /// actually creates — `ProjectDirs::from("", "The Freenet Project Inc",
    /// "Freenet")` lowercases the application name on Linux, and
    /// `get_log_dir()` uses `~/.local/state/freenet`. The pre-fix code
    /// hardcoded uppercase `Freenet` for data/config/cache, so the purge
    /// matched nothing on disk and returned "success" while leaving every
    /// contract, delegate, and the database behind.
    #[cfg(target_os = "linux")]
    #[test]
    fn test_system_purge_uses_lowercase_freenet_paths() {
        let home = PathBuf::from("/home/svc");
        let dirs = linux_system_purge_dirs(&home);

        // Pin the exact leaves. Each entry must be lowercase `freenet`; an
        // uppercase `Freenet` (the #3907 bug) would never match the directories
        // the node created.
        assert_eq!(
            dirs,
            [
                ("data", home.join(".local/share/freenet")),
                ("config", home.join(".config/freenet")),
                ("cache", home.join(".cache/freenet")),
                ("logs", home.join(".local/state/freenet")),
            ],
            "system-mode purge must target lowercase `freenet` XDG dirs (#3907)",
        );

        // Defensive: assert no leaf contains the uppercase project name, which
        // is what the directories crate never produces on Linux.
        for (_label, dir) in &dirs {
            assert!(
                !dir.to_string_lossy().contains("/Freenet"),
                "leaf {} must not use uppercase `Freenet` (#3907)",
                dir.display(),
            );
        }
    }

    /// End-to-end check that the resolved leaves actually remove on-disk data
    /// seeded at the lowercase paths a real Linux install uses. This exercises
    /// the same `linux_system_purge_dirs` → `remove_if_exists` chain that
    /// `purge_data_dirs` runs in `--system` mode, but rooted at a tempdir so it
    /// never touches a real home. With the pre-fix uppercase paths the seeded
    /// lowercase directories would survive and this test would fail.
    #[cfg(target_os = "linux")]
    #[test]
    fn test_system_purge_removes_seeded_lowercase_data() {
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path();

        let data = home.join(".local/share/freenet");
        let config = home.join(".config/freenet");
        let cache = home.join(".cache/freenet");
        let logs = home.join(".local/state/freenet");

        // Seed the directories with realistic contents the purge must remove.
        std::fs::create_dir_all(data.join("contracts")).unwrap();
        std::fs::create_dir_all(data.join("delegates")).unwrap();
        std::fs::create_dir_all(data.join("db")).unwrap();
        std::fs::write(data.join("db").join("freenet.redb"), b"x").unwrap();
        std::fs::create_dir_all(&config).unwrap();
        std::fs::write(config.join("config.toml"), b"x").unwrap();
        std::fs::create_dir_all(&cache).unwrap();
        std::fs::create_dir_all(&logs).unwrap();
        std::fs::write(logs.join("freenet.2026-06-02.log"), b"x").unwrap();

        for (label, dir) in linux_system_purge_dirs(home) {
            remove_if_exists(label, &dir).unwrap();
        }

        for leaf in [&data, &config, &cache, &logs] {
            assert!(
                !leaf.exists(),
                "system purge must remove lowercase leaf {} (#3907)",
                leaf.display(),
            );
        }
    }

    /// Pins which home a Linux purge targets once the uninstall target is
    /// resolved. The resolve-before-remove wiring that feeds it is covered by
    /// `resolve_and_remove_service_decides_before_removing_unit` in
    /// `service/linux.rs`.
    #[cfg(target_os = "linux")]
    #[test]
    fn test_linux_purge_home_prefers_service_user_home_in_system_mode() {
        let alice = PathBuf::from("/home/alice");
        let bob = PathBuf::from("/home/bob");

        // System mode with the unit's service user: that user's home wins,
        // even over SUDO_USER (the unit's `User=` is what the node ran as).
        assert_eq!(
            linux_purge_home(true, Some(&alice), || Some(bob.clone())),
            Some(alice.clone()),
        );
        // System mode, unit gave no user: fall back to SUDO_USER's home.
        assert_eq!(
            linux_purge_home(true, None, || Some(bob.clone())),
            Some(bob.clone()),
        );
        // System mode with nothing resolvable: invoking user's ProjectDirs.
        assert_eq!(linux_purge_home(true, None, || None), None);
        // User mode never redirects, and never consults SUDO_USER.
        assert_eq!(
            linux_purge_home(false, Some(&alice), || panic!(
                "user-mode purge must not resolve SUDO_USER"
            )),
            None,
        );
    }

    /// Regression: the CLI's default config dir (`ConfigPathsArgs::build`
    /// with no `--config-dir`, as `service status/disable/enable/report` and
    /// `set-telemetry-preference` use it) must be the dir the node reads
    /// `config.toml`, the daemon-disabled marker and the telemetry preference
    /// from: `config_local_dir`. On Windows it was the Roaming `config_dir`,
    /// so `service disable` and the installer's telemetry choice never reached
    /// the node. Runs on the Windows Service Unit CI job, where the two differ.
    #[test]
    fn cli_default_config_dir_is_the_node_config_dir() {
        let proj = directories::ProjectDirs::from("", "The Freenet Project Inc", "Freenet")
            .expect("home dir resolvable on CI");
        let tmp = tempfile::tempdir().unwrap();
        let paths = freenet::config::ConfigPathsArgs {
            // Set so `build` creates nothing under the real profile and skips
            // the Roaming->Local data migration.
            data_dir: Some(tmp.path().join("data")),
            log_dir: Some(tmp.path().join("logs")),
            ..Default::default()
        }
        .build_with_default_dirs(None, || Ok(either::Either::Left(proj.clone())))
        .unwrap();

        assert_eq!(paths.config_dir(), proj.config_local_dir());
        assert_eq!(
            paths.config_dir(),
            freenet::config::default_config_dir_for(&proj),
            "CLI and node (ConfigArgs::build) must share one default"
        );
        #[cfg(target_os = "windows")]
        {
            assert_ne!(
                paths.config_dir(),
                proj.config_dir(),
                "Windows CLI default must be Local AppData, not Roaming"
            );
            // The legacy (Roaming) dir is offered for the default dir only.
            assert_eq!(
                freenet::config::legacy_cli_config_dir(&paths.config_dir()),
                Some(proj.config_dir().to_path_buf())
            );
        }
        #[cfg(not(target_os = "windows"))]
        assert_eq!(
            freenet::config::legacy_cli_config_dir(&paths.config_dir()),
            None
        );
    }

    #[test]
    fn legacy_cli_config_dir_only_for_default_dir_when_roaming_differs() {
        let local = Path::new("/l/config");
        let roaming = Path::new("/r/config");
        assert_eq!(
            freenet::config::legacy_cli_config_dir_from(local, local, roaming),
            Some(roaming.to_path_buf())
        );
        // A custom --config-dir never falls back to the Roaming dir.
        assert_eq!(
            freenet::config::legacy_cli_config_dir_from(Path::new("/custom"), local, roaming),
            None
        );
        // Linux/macOS: the two defaults coincide, so there is no legacy dir.
        assert_eq!(
            freenet::config::legacy_cli_config_dir_from(local, local, local),
            None
        );
    }

    /// A disable marker an older CLI wrote to the legacy dir never disabled
    /// the node. `status` reports it as stale and `enable` clears it, without
    /// touching the node's own marker semantics.
    #[test]
    fn legacy_disabled_marker_is_reported_stale_and_cleared() {
        use super::super::daemon_control::{is_daemon_disabled, write_disabled_marker};
        let tmp = tempfile::tempdir().unwrap();
        let node_dir = tmp.path().join("local");
        let legacy_dir = tmp.path().join("roaming");
        write_disabled_marker(&legacy_dir).unwrap();

        assert!(!is_daemon_disabled(&node_dir), "node must not honor it");
        assert!(stale_legacy_disabled_marker(&node_dir, Some(&legacy_dir)).is_some());
        assert!(stale_legacy_disabled_marker(&node_dir, None).is_none());

        // When the node's own marker exists, that is what status reports.
        write_disabled_marker(&node_dir).unwrap();
        assert!(stale_legacy_disabled_marker(&node_dir, Some(&legacy_dir)).is_none());

        assert!(clear_legacy_disabled_marker(Some(&legacy_dir)).is_some());
        assert!(!is_daemon_disabled(&legacy_dir));
        assert!(
            is_daemon_disabled(&node_dir),
            "enable's legacy cleanup is separate"
        );
        assert!(clear_legacy_disabled_marker(Some(&legacy_dir)).is_none());
    }

    // ── Wrapper backoff state machine tests ──

    #[test]
    fn test_wrapper_exit_42_update_success_resets_state() {
        let mut state = WrapperState::new();
        state.consecutive_failures = 3;
        state.backoff_secs = 80;

        let action = next_wrapper_action(&mut state, 42, false, Some(true), false);
        assert_eq!(action, WrapperAction::Update);
        assert_eq!(state.consecutive_failures, 0);
        assert_eq!(state.backoff_secs, WRAPPER_INITIAL_BACKOFF_SECS);
        assert_eq!(state.port_conflict_kills, 0);
    }

    #[test]
    fn test_wrapper_exit_42_update_failure_backs_off() {
        let mut state = WrapperState::new();
        assert_eq!(state.backoff_secs, 10);

        let action = next_wrapper_action(&mut state, 42, false, Some(false), false);
        assert_eq!(action, WrapperAction::BackoffAndRelaunch { secs: 10 });
        assert_eq!(state.consecutive_failures, 1);
        assert_eq!(state.backoff_secs, 20); // doubled

        let action = next_wrapper_action(&mut state, 42, false, Some(false), false);
        assert_eq!(action, WrapperAction::BackoffAndRelaunch { secs: 20 });
        assert_eq!(state.backoff_secs, 40);
    }

    #[test]
    fn a_long_healthy_run_clears_the_failure_streak() {
        // A node that runs for a day and then fails one update (a #3934
        // lockout retry) must not creep toward the give-up limit: before this,
        // 50 such days stopped the node for good.
        let mut state = WrapperState::new();
        state.consecutive_failures = WRAPPER_MAX_CONSECUTIVE_FAILURES - 1;
        note_child_runtime(&mut state, WRAPPER_MIN_HEALTHY_RUNTIME_SECS);
        assert_eq!(state.consecutive_failures, 0);
        next_wrapper_action(&mut state, 42, false, Some(false), false);
        assert_eq!(state.consecutive_failures, 1);
    }

    #[test]
    fn a_long_healthy_run_resets_backoff_but_keeps_the_stuck_streak() {
        // The same failure after every healthy run is still "stuck" (a node
        // that cannot leave an old version), so the streak must survive.
        let mut state = WrapperState::new();
        for _ in 0..4 {
            next_wrapper_action(&mut state, 42, false, Some(false), false);
        }
        let streak = state.identical_failure_streak;
        assert!(state.backoff_secs > WRAPPER_INITIAL_BACKOFF_SECS);
        assert!(streak > 0);
        note_child_runtime(&mut state, WRAPPER_MIN_HEALTHY_RUNTIME_SECS);
        assert_eq!(state.backoff_secs, WRAPPER_INITIAL_BACKOFF_SECS);
        assert_eq!(state.identical_failure_streak, streak);
    }

    /// The healthy-run reset only works if the loop measures the child's own
    /// runtime as it exits (before the post-exit update, which can take
    /// minutes) and applies it before the state machine counts the failure.
    /// Swapping either order brings back the give-up it exists to prevent.
    #[test]
    fn wrapper_loop_measures_child_runtime_before_updating_and_applies_it_first() {
        // Scoped to run_wrapper_loop's own body (brace-matched), so moving
        // these statements into another function fails instead of passing on
        // their file-wide order.
        let src = include_str!("service/wrapper.rs");
        assert_eq!(
            src.matches("fn run_wrapper_loop(").count(),
            1,
            "the slice below takes the first match, so a second one would hide code"
        );
        let sig = src
            .find("fn run_wrapper_loop(")
            .expect("run_wrapper_loop not found");
        let open = sig + src[sig..].find('{').expect("run_wrapper_loop has no body");
        let mut depth = 0usize;
        let mut close = None;
        for (i, c) in src[open..].char_indices() {
            match c {
                '{' => depth += 1,
                '}' => {
                    depth -= 1;
                    if depth == 0 {
                        close = Some(open + i);
                        break;
                    }
                }
                _ => {}
            }
        }
        let wrapper = &src[open..close.expect("run_wrapper_loop braces never balance")];
        let wrapper_flat: String = wrapper.split_whitespace().collect();
        let pos = |needle: &str| {
            let flat_needle: String = needle.split_whitespace().collect();
            wrapper_flat
                .find(&flat_needle)
                .unwrap_or_else(|| panic!("run_wrapper_loop must contain `{needle}`"))
        };
        let measured = pos("let child_runtime_secs = child_started.elapsed().as_secs();");
        let noted = pos("note_child_runtime(&mut state, child_runtime_secs);");
        let sentinel = pos("if exit_code == SENTINEL_RESTART {");
        let update =
            pos("spawn_update_command(&exe_path, log_dir, PostStopEnv::ExitCode(exit_code))");
        let decided = pos("next_wrapper_action(&mut state, exit_code, is_port_conflict");
        assert!(
            measured < update,
            "measure the child's runtime before the post-exit update runs"
        );
        assert!(
            noted < sentinel,
            "apply the healthy-run reset before the tray Restart/Stop sentinels continue"
        );
        assert!(
            noted < decided,
            "apply the healthy-run reset before next_wrapper_action counts the failure"
        );
    }

    /// The brace-matched body of the item that `opener` starts (from the
    /// first `{` at or after it), with `//` comments dropped. Panics unless `opener` occurs
    /// exactly once, so a moved or duplicated anchor fails instead of
    /// widening the region.
    fn quic_breaker_pin_body(src: &str, opener: &str) -> String {
        assert_eq!(
            src.matches(opener).count(),
            1,
            "expected exactly one `{opener}`"
        );
        let at = src.find(opener).expect("counted above");
        let start = at + src[at..].find('{').expect("the item has no body") + 1;
        let mut depth = 1usize;
        for (i, c) in src[start..].char_indices() {
            match c {
                '{' => depth += 1,
                '}' => {
                    depth -= 1;
                    if depth == 0 {
                        return src[start..start + i]
                            .lines()
                            .filter(|line| !line.trim_start().starts_with("//"))
                            .collect::<Vec<_>>()
                            .join("\n");
                    }
                }
                _ => {}
            }
        }
        panic!("braces never balance after `{opener}`")
    }

    /// #5940: on macOS (Freenet.app) the run wrapper passes the QUIC
    /// crash-loop breaker's stop note to its child, and records the child's
    /// pid in it as the statement right before every kill of any form
    /// (`child.kill()`, `start_kill`, a `taskkill` of `child.id()`), so a
    /// tray Restart, Stop, Quit or update is not read as a crash. Windows has
    /// no stop note: its breaker counts only runs that panicked in QUIC code.
    #[test]
    fn wrapper_records_every_deliberate_child_kill_for_the_quic_breaker() {
        let body = quic_breaker_pin_body(
            include_str!("service/wrapper.rs"),
            // No newline in the anchor: a Windows checkout has CRLF endings.
            "fn run_wrapper_loop(",
        );
        // Whitespace-free and without trailing argument commas, so rustfmt's
        // line breaks do not matter.
        let flat: String = body
            .split_whitespace()
            .collect::<String>()
            .replace(",)", ")");
        assert!(
            flat.contains(
                "#[cfg(target_os=\"macos\")]letquic_stop_note=log_dir.join(freenet::QUIC_BREAKER_STOP_NOTE_FILE);"
            ) && flat.contains(
                "#[cfg(target_os=\"macos\")]cmd.env(freenet::QUIC_BREAKER_STOP_NOTE_ENV_VAR,&quic_stop_note);"
            ),
            "on macOS the child must be told where the stop note is"
        );
        let note = "#[cfg(target_os=\"macos\")]freenet::record_quic_breaker_deliberate_stop(&quic_stop_note,child.id());";
        let mut kills = 0;
        for (at, _) in flat.match_indices("kill(") {
            kills += 1;
            let before = &flat[..at];
            let statement_start = before.rfind(';').map_or(0, |end| end + 1);
            assert!(
                before[..statement_start].ends_with(note),
                "every kill must directly follow the stop note; found `...{}`",
                &flat[at.saturating_sub(100)..at + 5]
            );
        }
        assert!(kills > 0, "no kill found; the anchor moved");
    }

    #[test]
    fn a_short_run_keeps_the_failure_streak() {
        // A tight crash loop must still reach the give-up limit.
        let mut state = WrapperState::new();
        state.consecutive_failures = 7;
        note_child_runtime(&mut state, WRAPPER_MIN_HEALTHY_RUNTIME_SECS - 1);
        assert_eq!(state.consecutive_failures, 7);
    }

    /// #6152: a crash loop run to the wrapper's give-up limit tries an update
    /// itself a bounded number of times, never before the third crash, never
    /// twice for one failure count, and without resetting the count, so the
    /// give-up limit still holds.
    #[test]
    fn a_crash_loop_triggers_a_bounded_update_attempt() {
        let mut state = WrapperState::new();
        let mut attempts_at = Vec::new();
        let mut gave_up_at = None;
        for crash in 1..=200u32 {
            match next_wrapper_action(&mut state, 1, false, None, false) {
                WrapperAction::BackoffAndRelaunch { .. } => {}
                other @ (WrapperAction::Update
                | WrapperAction::Exit
                | WrapperAction::KillAndRetry
                | WrapperAction::RetryAfterOrphanReap) => {
                    panic!("crash {crash}: {other:?}")
                }
            }
            if state.consecutive_failures >= WRAPPER_MAX_CONSECUTIVE_FAILURES {
                gave_up_at = Some(crash);
                break;
            }
            if crash_update_due(state.consecutive_failures) {
                attempts_at.push(state.consecutive_failures);
            }
        }
        assert_eq!(attempts_at, vec![3, 6, 12, 24, 48]);
        assert_eq!(gave_up_at, Some(WRAPPER_MAX_CONSECUTIVE_FAILURES));
        assert!(!(0..3).any(crash_update_due), "not before the third crash");
    }

    /// #6157 / #6877: `crash_update_wanted` forwards `PostStopEnv::ExitCode`
    /// on ordinary crashes, uses `PostStopEnv::SupervisedNoCrash` (`""`) on
    /// `is_port_conflict` loops so probation never counts a crash while keeping
    /// the supervised opt-out and download budget, and skips exit 0, exit 43,
    /// exit 42, exit 47, and probation crashes.
    #[test]
    fn the_crash_loop_update_distinguishes_port_conflicts_crashes_and_skipped_exits() {
        assert_eq!(
            crash_update_wanted(1, false, false, 3),
            Some(wrapper::PostStopEnv::ExitCode(1)),
            "an ordinary crash at 3 forwards its exit code"
        );
        assert_eq!(
            crash_update_wanted(1, true, false, 3),
            Some(wrapper::PostStopEnv::SupervisedNoCrash),
            "a port conflict must check for updates with SupervisedNoCrash, never ExitCode"
        );
        assert_eq!(
            crash_update_wanted(0, false, false, 3),
            None,
            "clean exit 0 never runs a crash-loop update"
        );
        assert_eq!(
            crash_update_wanted(WRAPPER_EXIT_ALREADY_RUNNING, false, false, 3),
            None,
            "exit 43 already running never runs a crash-loop update"
        );
        assert_eq!(
            crash_update_wanted(1, false, true, 3),
            None,
            "a probation crash already ran its rollback check"
        );
        assert_eq!(
            crash_update_wanted(WRAPPER_EXIT_UPDATE_NEEDED, false, false, 3),
            None,
            "an exit 42 already ran an update"
        );
        assert_eq!(
            crash_update_wanted(1, false, false, 4),
            None,
            "not a due count"
        );
    }

    /// #6877: in a persistent port-conflict loop (`is_port_conflict == true`),
    /// every 4th exit falls through `KillAndRetry` to `BackoffAndRelaunch` and
    /// increments `consecutive_failures`, scheduling bounded update checks at
    /// consecutive failures 3, 6, 12, 24, and 48 (exits 12, 24, 48, 96, 192)
    /// before giving up at 50 consecutive failures (exit 200), even while an
    /// unexpired probation marker exists (`is_probation_crash` is false for
    /// port conflicts).
    #[test]
    fn port_conflict_loop_schedules_five_bounded_update_checks_before_give_up() {
        let mut state = WrapperState::new();
        let mut checks_at_failures = Vec::new();
        let mut checks_at_exits = Vec::new();
        let mut backoff_waits = Vec::new();
        let mut gave_up_at_exit = None;
        for exit_num in 1..=250u32 {
            let probation_crash = is_probation_crash(1, true, /* probation_live */ true);
            assert!(!probation_crash);
            match next_wrapper_action(&mut state, 1, true, None, false) {
                WrapperAction::KillAndRetry => {}
                WrapperAction::BackoffAndRelaunch { secs } => {
                    if state.consecutive_failures >= WRAPPER_MAX_CONSECUTIVE_FAILURES {
                        gave_up_at_exit = Some(exit_num);
                        break;
                    }
                    backoff_waits.push(secs);
                    if let Some(env_mode) =
                        crash_update_wanted(1, true, probation_crash, state.consecutive_failures)
                    {
                        assert_eq!(env_mode, wrapper::PostStopEnv::SupervisedNoCrash);
                        checks_at_failures.push(state.consecutive_failures);
                        checks_at_exits.push(exit_num);
                    }
                }
                other @ (WrapperAction::Update
                | WrapperAction::Exit
                | WrapperAction::RetryAfterOrphanReap) => {
                    panic!("exit {exit_num}: unexpected {other:?}")
                }
            }
        }
        assert_eq!(gave_up_at_exit, Some(200));
        assert_eq!(checks_at_failures, vec![3, 6, 12, 24, 48]);
        assert_eq!(checks_at_exits, vec![12, 24, 48, 96, 192]);
        assert_eq!(
            backoff_waits.len(),
            (WRAPPER_MAX_CONSECUTIVE_FAILURES - 1) as usize
        );
        assert_eq!(
            &backoff_waits[..6],
            &[10, 20, 40, 80, 160, 300],
            "persistent port-conflict cycles must double backoff rather than resetting to 10s on KillAndRetry"
        );
        assert!(
            backoff_waits[6..]
                .iter()
                .all(|&s| s == WRAPPER_MAX_BACKOFF_SECS),
            "later port-conflict cycles must stay capped at WRAPPER_MAX_BACKOFF_SECS"
        );
    }

    #[test]
    fn healthy_runtime_resets_partial_port_conflict_kills_and_restores_fresh_retry_budget() {
        let mut state = WrapperState::new();
        assert_eq!(
            next_wrapper_action(&mut state, 1, true, None, false),
            WrapperAction::KillAndRetry
        );
        assert_eq!(
            next_wrapper_action(&mut state, 1, true, None, false),
            WrapperAction::KillAndRetry
        );
        assert_eq!(state.port_conflict_kills, 2);

        // Third launch succeeds and runs healthily (>= 300s) before later exiting.
        note_child_runtime(&mut state, WRAPPER_MIN_HEALTHY_RUNTIME_SECS);
        assert_eq!(
            state.port_conflict_kills, 0,
            "healthy runtime must clear partial port_conflict_kills so a later episode gets all 3 retries"
        );
        for expected_kills in 1..=WRAPPER_MAX_PORT_CONFLICT_KILLS {
            assert_eq!(
                next_wrapper_action(&mut state, 1, true, None, false),
                WrapperAction::KillAndRetry
            );
            assert_eq!(state.port_conflict_kills, expected_kills);
        }
    }

    /// #6877: `update_command` sets `FREENET_POST_STOP_EXIT_CODE` according to
    /// `PostStopEnv`: removed on `Unset`, empty string on `SupervisedNoCrash`,
    /// and the decimal exit code on `ExitCode`.
    #[test]
    fn update_command_sets_post_stop_env_for_each_mode() {
        use std::ffi::OsStr;
        let tmp = tempfile::tempdir().unwrap();
        let exe = tmp.path().join("freenet");
        let var = OsStr::new(super::super::rollback::POST_STOP_EXIT_CODE_ENV_VAR);

        let unset_cmd = wrapper::update_command(&exe, tmp.path(), wrapper::PostStopEnv::Unset);
        let unset_entry = unset_cmd
            .get_envs()
            .find(|(k, _)| *k == var)
            .expect("Unset must explicitly env_remove POST_STOP_EXIT_CODE_ENV_VAR");
        assert_eq!(unset_entry.1, None);

        let no_crash_cmd =
            wrapper::update_command(&exe, tmp.path(), wrapper::PostStopEnv::SupervisedNoCrash);
        let no_crash_entry = no_crash_cmd
            .get_envs()
            .find(|(k, _)| *k == var)
            .expect("SupervisedNoCrash must set POST_STOP_EXIT_CODE_ENV_VAR");
        assert_eq!(no_crash_entry.1, Some(OsStr::new("")));

        let code_cmd =
            wrapper::update_command(&exe, tmp.path(), wrapper::PostStopEnv::ExitCode(101));
        let code_entry = code_cmd
            .get_envs()
            .find(|(k, _)| *k == var)
            .expect("ExitCode must set POST_STOP_EXIT_CODE_ENV_VAR");
        assert_eq!(code_entry.1, Some(OsStr::new("101")));
    }

    /// #6157 review: on the macOS app, `freenet update` exits 44 after staging
    /// the bundle updater, which waits for the wrapper to exit before it swaps
    /// the bundle. The crash-loop update must exit the wrapper for it, as the
    /// other wrapper update paths do; relaunching makes the updater time out
    /// and delete the staged bundle. Only a replaced binary re-execs the
    /// wrapper, and everything else (including a skipped or stopped attempt)
    /// relaunches.
    #[test]
    fn a_crash_loop_update_that_stages_the_bundle_exits_for_the_updater() {
        use crate::commands::update::UpdateSubprocessOutcome as O;
        for (outcome, next) in [
            (Some(O::BinaryReplaced), CrashLoopUpdateNext::RestartWrapper),
            (
                Some(O::BundleUpdateStaged),
                CrashLoopUpdateNext::ExitForBundleUpdater,
            ),
            (Some(O::AlreadyUpToDate), CrashLoopUpdateNext::Relaunch),
            (Some(O::OtherFailure), CrashLoopUpdateNext::Relaunch),
            (Some(O::SpawnFailed), CrashLoopUpdateNext::Relaunch),
            (None, CrashLoopUpdateNext::Relaunch),
        ] {
            assert_eq!(crash_loop_update_next(outcome), next, "{outcome:?}");
        }
    }

    /// A tray "Check for Updates" that failed must not show "Up to date": only
    /// the exit code that means it says so. Every tray handler gets its status
    /// from `nothing_installed_report`, so wrapper.rs names `UpToDate` once.
    #[cfg(unix)]
    #[test]
    fn a_failed_tray_update_is_not_shown_as_up_to_date() {
        use crate::commands::tray::WrapperStatus;
        use crate::commands::update::EXIT_CODE_ALREADY_UP_TO_DATE;
        use std::os::unix::process::ExitStatusExt;
        let exited = |code: i32| Ok(std::process::ExitStatus::from_raw(code << 8));
        for resting in [WrapperStatus::Running, WrapperStatus::Stopped] {
            let report =
                |result| super::wrapper::nothing_installed_report(&result, resting.clone());
            assert_eq!(
                report(exited(EXIT_CODE_ALREADY_UP_TO_DATE)),
                (WrapperStatus::UpToDate, "No update available".to_string())
            );
            for failed in [
                exited(1),
                Ok(std::process::ExitStatus::from_raw(9)),
                Err(std::io::Error::from(std::io::ErrorKind::NotFound)),
                Err(std::io::Error::from(std::io::ErrorKind::Interrupted)),
            ] {
                let (status, message) = report(failed);
                assert_eq!(status, resting, "{message}");
                assert!(message.starts_with("Update failed: "), "{message}");
            }
        }
        let wrapper = include_str!("service/wrapper.rs");
        assert_eq!(wrapper.matches("WrapperStatus::UpToDate").count(), 1);
        assert_eq!(wrapper.matches("nothing_installed_report(").count(), 4);
    }

    /// #6667: the wrapper's probation gate. Graceful, already-running,
    /// update-needed and port-conflict exits never take the probation path;
    /// any other exit does only while an unexpired marker exists.
    #[test]
    fn probation_crash_gate_needs_a_crash_exit_and_a_live_marker() {
        for code in [
            0,
            WRAPPER_EXIT_UPDATE_NEEDED,
            WRAPPER_EXIT_ALREADY_RUNNING,
            WRAPPER_EXIT_PORT_IN_USE,
        ] {
            assert!(!is_probation_crash(code, false, true), "exit {code}");
        }
        assert!(!is_probation_crash(1, true, true), "port conflict");
        let task_end = crate::commands::auto_update::EXIT_CODE_UPDATE_TASK_ENDED;
        for code in [1, 45, 101, 134, task_end] {
            assert!(
                is_probation_crash(code, false, true),
                "exit {code}, live marker"
            );
            assert!(
                !is_probation_crash(code, false, false),
                "exit {code}, no live marker"
            );
        }
    }

    /// #5974: exit 46 (the update-check task died) is not a crash for the
    /// rollback, so the probation log line must not call it one.
    #[test]
    fn a_probation_update_task_end_is_not_logged_as_a_crash() {
        let code = crate::commands::auto_update::EXIT_CODE_UPDATE_TASK_ENDED;
        let line = probation_stop_log_line(code);
        assert!(line.contains("exit 46"), "{line}");
        assert!(line.contains("not a crash"), "{line}");
        assert!(!line.contains("Crash"), "{line}");
        assert!(!line.contains("rollback"), "{line}");
        let crash = probation_stop_log_line(101);
        assert!(
            crash.starts_with("Crash (exit 101) during update probation"),
            "{crash}"
        );
    }

    /// #5974: during probation, an exit 46 is logged as not a crash and runs
    /// `freenet update` (the ordinary update flow for it) through the shared
    /// bounded update, with the tray told it is updating and the time taken
    /// off the backoff. An installed binary re-execs the wrapper (and, if the
    /// re-exec fails, relaunches the child instead of falling into the
    /// backoff), and a staged macOS bundle exits the wrapper for the updater
    /// instead of relaunching, which would make the updater time out and
    /// delete the bundle. Pinned from the source with comments stripped,
    /// since the loop spawns processes.
    #[test]
    fn a_probation_update_task_end_runs_a_bounded_update_and_honours_a_staged_bundle() {
        let flat: String = include_str!("service/wrapper.rs")
            .lines()
            .map(|line| line.split_once("//").map_or(line, |(code, _)| code))
            .collect::<String>()
            .split_whitespace()
            .collect();
        let start = flat
            .find(
                "ifprobation_crash&&exit_code==super::super::auto_update::EXIT_CODE_UPDATE_TASK_ENDED{",
            )
            .expect("the probation branch for exit 46");
        let len = flat[start..]
            .find("}elseifprobation_crash{")
            .expect("the crash branch after it");
        let branch = &flat[start..start + len];
        let at = |needle: &str| {
            branch
                .find(needle)
                .unwrap_or_else(|| panic!("the exit-46 probation branch is missing `{needle}`"))
        };
        let log = at("log_wrapper_event(log_dir,&probation_stop_log_line(exit_code));");
        let call = at("letrun=probation_update_after_task_end(&exe_path,log_dir,exit_code,||{");
        let updating = at("status_tx.send(WrapperStatus::Updating).ok();");
        let took = at("probation_update_took=run.took;");
        let decide = at("matchrun.next{");
        let restart = at("CrashLoopUpdateNext::RestartWrapper=>{");
        let bundle = at("CrashLoopUpdateNext::ExitForBundleUpdater=>{");
        let relaunch = at("CrashLoopUpdateNext::Relaunch=>{}");
        assert!(
            log < call
                && call < updating
                && updating < took
                && took < decide
                && decide < restart
                && restart < bundle
                && bundle < relaunch
        );
        let restart_arm = &branch[restart..bundle];
        assert!(
            restart_arm.contains("ifspawn_new_wrapper(&exe_path,log_dir){returnOk(());}")
                && restart_arm.ends_with("continue;}"),
            "an installed update re-execs the wrapper, and a failed re-exec \
             relaunches the child: {restart_arm}"
        );
        assert!(
            branch[bundle..relaunch].ends_with("returnOk(());}"),
            "a staged bundle exits the wrapper: {}",
            &branch[bundle..relaunch]
        );
        let backoff = flat
            .find("WrapperAction::BackoffAndRelaunch{secs}=>{")
            .expect("the backoff arm");
        assert!(
            flat[backoff..]
                .contains("letmutsecs=secs.saturating_sub(probation_update_took.as_secs());"),
            "the backoff is shortened by the probation update's time"
        );

        let f = flat
            .find("fnprobation_update_after_task_end(")
            .expect("probation_update_after_task_end");
        let f = &flat[f..];
        let end = f.find("fnnext_wrapper_action(").expect("the next function");
        let f = &f[..end];
        assert!(
            f.contains(
                "run_bounded_update(exe_path,log_dir,PostStopEnv::ExitCode(exit_code),\"theupdatetaskended\",updating,)"
            ),
            "probation_update_after_task_end must use the shared bounded update: {f}"
        );
    }

    /// The crash-loop update is wired into the backoff branch: after the
    /// give-up check, gated by `crash_update_wanted` with the real port-conflict
    /// and probation flags, a replaced binary re-execs the wrapper and a staged
    /// bundle exits it, and the remaining backoff is shortened by the time the
    /// attempt took. Inside the attempt: the node's claim, a bounded
    /// `freenet update`, the failure counter driven like every other wrapper
    /// update, then the decision. Pinned from the source with comments
    /// stripped, since the loop spawns processes.
    #[test]
    fn the_crash_loop_update_is_wired_into_the_backoff() {
        let flat: String = include_str!("service/wrapper.rs")
            .lines()
            .map(|line| line.split_once("//").map_or(line, |(code, _)| code))
            .collect::<String>()
            .split_whitespace()
            .collect();
        let arm = flat
            .find("WrapperAction::BackoffAndRelaunch{secs}=>{")
            .expect("the backoff arm");
        let body = &flat[arm..];
        let at = |needle: &str| {
            body.find(needle)
                .unwrap_or_else(|| panic!("backoff arm is missing `{needle}`"))
        };
        let give_up = at("Givingupafter");
        let gate = at(
            "ifletSome(post_stop_env)=crash_update_wanted(exit_code,is_port_conflict,probation_crash,state.consecutive_failures,){",
        );
        let call = at(
            "letrun=crash_loop_update(&exe_path,log_dir,post_stop_env,state.consecutive_failures,||{",
        );
        let updating = at("status_tx.send(WrapperStatus::Updating).ok();");
        let decide = at("matchrun.next{");
        let restart = at("CrashLoopUpdateNext::RestartWrapper=>{");
        let respawn = at("ifspawn_new_wrapper(&exe_path,log_dir){returnOk(());}");
        let bundle = at("CrashLoopUpdateNext::ExitForBundleUpdater=>{");
        let relaunch = at("CrashLoopUpdateNext::Relaunch=>{}");
        let shorten = at("secs=secs.saturating_sub(run.took.as_secs());");
        let sleep = at("sleep_with_jitter_interruptible(secs");
        assert!(
            give_up < gate
                && gate < call
                && call < updating
                && updating < decide
                && decide < restart
                && restart < respawn
                && respawn < bundle
                && bundle < relaunch
                && relaunch < shorten
                && shorten < sleep
        );
        let bundle_arm = &body[bundle..relaunch];
        assert!(
            bundle_arm.ends_with("returnOk(());}"),
            "a staged bundle exits the wrapper: {bundle_arm}"
        );

        // A function's text, up to the next item at the top level.
        let body_of = |name: &str| {
            let f = flat
                .find(&format!("fn{name}("))
                .unwrap_or_else(|| panic!("fn {name}"));
            let rest = &flat[f..];
            let end = ["}fn", "}pub(super)fn", "}pub(super)struct", "}#["]
                .iter()
                .filter_map(|item| rest.find(item))
                .min()
                .unwrap_or(rest.len());
            &rest[..=end.min(rest.len() - 1)]
        };
        let restart_arm = &body[restart..bundle];
        assert!(
            restart_arm.contains("clear_stuck_status_file(log_dir);")
                && restart_arm.contains("clear_stuck_streak_file(log_dir);")
                && restart_arm.ends_with("state=WrapperState::new();continue;}"),
            "RestartWrapper clears stuck files and relaunches cleanly on failed re-exec: {restart_arm}"
        );
        assert!(
            bundle_arm.contains("clear_stuck_status_file(log_dir);")
                && bundle_arm.contains("clear_stuck_streak_file(log_dir);"),
            "ExitForBundleUpdater clears stuck files before exiting: {bundle_arm}"
        );

        let f = body_of("crash_loop_update");
        let claim = f
            .find("auto_update::claim_update_attempt()")
            .expect("crash_loop_update claims the attempt");
        assert!(
            f.contains("PostStopEnv::SupervisedNoCrash=>\"aport-conflictloop\""),
            "crash_loop_update distinguishes port-conflict loop label: {f}"
        );
        let run = f
            .find("run_bounded_update(exe_path,log_dir,post_stop_env,after,updating)")
            .expect("crash_loop_update uses the shared bounded update");
        assert!(claim < run, "the claim comes before the update");

        let f = body_of("run_bounded_update");
        let updating = f.find("updating();").expect("tells the tray first");
        let clock = f.find("letclock=RealTime::new();").expect("times the run");
        let next = f
            .find("bounded_update_next(exe_path,log_dir,post_stop_env,after)")
            .expect("runs the update");
        let took = f.find("took:clock.now(),").expect("returns the time taken");
        assert!(updating < clock && clock < next && next < took);

        let f = body_of("bounded_update_next");
        let at = |needle: &str| {
            f.find(needle)
                .unwrap_or_else(|| panic!("bounded_update_next is missing `{needle}`"))
        };
        let spawn = at(
            "spawn_update_command_bounded(exe_path,log_dir,post_stop_env,CRASH_UPDATE_TIMEOUT,)",
        );
        let stopped = at("BoundedUpdate::Stopped{replaced}=>{");
        let after_stop = at("returncrash_loop_update_after_stop(replaced);");
        let counter = at("update_counter_action(outcome)");
        let decide = at("letnext=crash_loop_update_next(Some(outcome));");
        assert!(
            spawn < stopped && stopped < after_stop && after_stop < counter && counter < decide
        );
    }

    /// #6157 review: the crash-loop update must never hold the relaunch
    /// indefinitely, so its wait is bounded and an overrunning child is
    /// killed and reaped. A child that finishes in time reports its status.
    /// Runs on Windows too (the `windows_unit` job), where the kill is
    /// `TerminateProcess`.
    #[test]
    fn a_bounded_update_wait_stops_a_child_that_overruns() {
        let mut long = if cfg!(windows) {
            let mut cmd = std::process::Command::new("ping");
            cmd.args(["-n", "30", "127.0.0.1"]);
            cmd
        } else {
            let mut cmd = std::process::Command::new("sleep");
            cmd.arg("30");
            cmd
        };
        let child = long.stdout(std::process::Stdio::null()).spawn().unwrap();
        let started = std::time::Instant::now();
        let waited = wait_until(child, || {
            started.elapsed() >= std::time::Duration::from_millis(300)
        });
        assert!(matches!(waited, BoundedWait::Stopped), "{waited:?}");
        assert!(
            started.elapsed() < std::time::Duration::from_secs(10),
            "returned at the limit, not when the child exited"
        );

        let quick = if cfg!(windows) {
            std::process::Command::new("cmd")
                .args(["/C", "exit 3"])
                .spawn()
                .unwrap()
        } else {
            std::process::Command::new("sh")
                .args(["-c", "exit 3"])
                .spawn()
                .unwrap()
        };
        match wait_until(quick, || false) {
            BoundedWait::Finished(Ok(status)) => assert_eq!(status.code(), Some(3)),
            other @ (BoundedWait::Finished(Err(_))
            | BoundedWait::Stopped
            | BoundedWait::Unreaped) => {
                panic!("finished in time: {other:?}")
            }
        }
    }

    /// #6157 re-check: `freenet update` replaces the binary before its slower
    /// last steps, so a stop at the limit can come after a successful
    /// install. The wrapper must then re-exec rather than relaunch under the
    /// old wrapper, whose image on Windows is the moved-aside `freenet.old`.
    #[test]
    fn a_crash_loop_update_stopped_after_its_install_restarts_the_wrapper() {
        assert_eq!(
            crash_loop_update_after_stop(true),
            CrashLoopUpdateNext::RestartWrapper
        );
        assert_eq!(
            crash_loop_update_after_stop(false),
            CrashLoopUpdateNext::Relaunch
        );
        let a = Some(blake3::hash(b"old"));
        let b = Some(blake3::hash(b"new"));
        assert!(binary_changed(a, b));
        assert!(!binary_changed(a, a));
        assert!(
            !binary_changed(None, b),
            "an unreadable reading is no evidence"
        );
        assert!(
            !binary_changed(a, None),
            "an unreadable reading is no evidence"
        );
    }

    /// The bounded spawner end to end, with a stand-in `freenet` (a shell
    /// script run as `<exe> update --quiet`) stopped in each place a stop can
    /// land: after replacing itself, between the two renames, and before doing
    /// anything. The stop is triggered by a marker the script writes once its
    /// step is done, not by wall time, so a slow machine cannot change the
    /// result (a bound of a minute only keeps a broken script from hanging the
    /// test, and then the marker assertion fails).
    #[cfg(unix)]
    #[test]
    fn a_stopped_update_reports_whether_it_had_replaced_the_binary() {
        use std::os::unix::fs::PermissionsExt;
        let run = |step: &str| {
            let tmp = tempfile::tempdir().unwrap();
            let exe = tmp.path().join("freenet");
            let marker = tmp.path().join("step-done");
            std::fs::write(
                &exe,
                format!("#!/bin/sh\n{step}\n: > '{}'\nsleep 30\n", marker.display()),
            )
            .unwrap();
            std::fs::set_permissions(&exe, std::fs::Permissions::from_mode(0o755)).unwrap();
            let before = std::fs::read(&exe).unwrap();
            // A file just written can fail to exec with ETXTBSY while another
            // test thread forks with our write descriptor still open
            // (rust-lang/rust#114554); the descriptor closes once that fork
            // execs, so retry briefly.
            let mut tries = 0;
            let outcome = loop {
                let started = std::time::Instant::now();
                let outcome = spawn_update_command_until(
                    &exe,
                    tmp.path(),
                    wrapper::PostStopEnv::ExitCode(1),
                    || marker.exists() || started.elapsed() > std::time::Duration::from_secs(60),
                );
                match &outcome {
                    BoundedUpdate::Finished(Err(e))
                        if e.raw_os_error() == Some(libc::ETXTBSY) && tries < 50 =>
                    {
                        tries += 1;
                        std::thread::sleep(std::time::Duration::from_millis(20));
                    }
                    BoundedUpdate::Finished(_) | BoundedUpdate::Stopped { .. } => break outcome,
                }
            };
            assert!(marker.exists(), "the script reached its stop point");
            let after = std::fs::read(&exe).ok();
            (outcome, before, after, tmp)
        };

        // Installed, then stopped during the slow last steps.
        let (outcome, before, after, _tmp) =
            run(r#"cp "$0" "$0.tmp"; echo '# new' >> "$0.tmp"; mv "$0.tmp" "$0""#);
        assert!(
            matches!(outcome, BoundedUpdate::Stopped { replaced: true }),
            "{outcome:?}"
        );
        assert_ne!(after.as_deref(), Some(before.as_slice()));

        // Stopped between the renames: the binary is put back, unchanged.
        let (outcome, before, after, _tmp) = run(r#"mv "$0" "$0.old""#);
        assert!(
            matches!(outcome, BoundedUpdate::Stopped { replaced: false }),
            "{outcome:?}"
        );
        assert_eq!(after.as_deref(), Some(before.as_slice()));

        // Stopped before anything happened.
        let (outcome, before, after, _tmp) = run(":");
        assert!(
            matches!(outcome, BoundedUpdate::Stopped { replaced: false }),
            "{outcome:?}"
        );
        assert_eq!(after.as_deref(), Some(before.as_slice()));
    }

    /// Stopping `freenet update` between `replace_binary`'s two renames leaves
    /// no binary in place. The wrapper puts the moved-aside one back, and
    /// touches nothing when the binary is in place.
    #[test]
    #[allow(
        deprecated,
        reason = "filetime deprecates set_file_mtime on rustc >= 1.99 in favour of std::fs::set_times, which needs rustc 1.99; our rust-version is 1.95"
    )]
    fn a_stopped_update_never_leaves_the_install_without_a_binary() {
        let tmp = tempfile::tempdir().unwrap();
        let exe = tmp.path().join(if cfg!(windows) {
            "freenet.exe"
        } else {
            "freenet"
        });
        let backup = crate::commands::update::binary_backup_path(&exe);
        std::fs::write(&backup, b"previous").unwrap();
        restore_binary_after_stop(&exe, tmp.path(), None);
        assert_eq!(std::fs::read(&exe).unwrap(), b"previous");
        assert!(!backup.exists());

        // Binary in place (the stop came before or after the renames): keep it.
        std::fs::write(&backup, b"older").unwrap();
        restore_binary_after_stop(&exe, tmp.path(), None);
        assert_eq!(std::fs::read(&exe).unwrap(), b"previous");
        assert_eq!(std::fs::read(&backup).unwrap(), b"older");

        // When a stale rotated backup AND a newer primary freenet.old coexist,
        // matching `expected_before` restores the exact pre-update binary even
        // if timestamps are older or equal.
        std::fs::remove_file(&exe).unwrap();
        let rotated = tmp.path().join("freenet.old.4242");
        std::fs::write(&rotated, b"stale-rotated-v1").unwrap();
        std::fs::write(&backup, b"current-v2-before-stop").unwrap();
        filetime::set_file_mtime(&backup, filetime::FileTime::from_unix_time(1000, 0)).unwrap();
        filetime::set_file_mtime(&rotated, filetime::FileTime::from_unix_time(2000, 0)).unwrap();
        let v2_hash = blake3::hash(b"current-v2-before-stop");
        restore_binary_after_stop(&exe, tmp.path(), Some(v2_hash));
        assert_eq!(std::fs::read(&exe).unwrap(), b"current-v2-before-stop");
        assert!(!backup.exists());
        assert_eq!(std::fs::read(&rotated).unwrap(), b"stale-rotated-v1");

        // Without a hash, newest mtime wins (and rotated wins on equal mtime).
        std::fs::remove_file(&exe).unwrap();
        std::fs::write(&backup, b"older-primary").unwrap();
        filetime::set_file_mtime(&backup, filetime::FileTime::from_unix_time(2000, 0)).unwrap();
        restore_binary_after_stop(&exe, tmp.path(), None);
        assert_eq!(std::fs::read(&exe).unwrap(), b"stale-rotated-v1");
        assert!(!rotated.exists());
    }

    #[test]
    fn test_wrapper_exit_43_exits_immediately() {
        let mut state = WrapperState::new();
        let action = next_wrapper_action(&mut state, 43, false, None, false);
        assert_eq!(action, WrapperAction::Exit);
    }

    #[test]
    fn test_wrapper_exit_0_while_terminating_exits_cleanly() {
        let mut state = WrapperState::new();
        let action = next_wrapper_action(&mut state, 0, false, None, true);
        assert_eq!(action, WrapperAction::Exit);
    }

    #[test]
    fn test_wrapper_crash_exponential_backoff_with_cap() {
        let mut state = WrapperState::new();

        // First crash: 10s
        let action = next_wrapper_action(&mut state, 1, false, None, false);
        assert_eq!(action, WrapperAction::BackoffAndRelaunch { secs: 10 });
        assert_eq!(state.backoff_secs, 20);

        // Second: 20s
        let action = next_wrapper_action(&mut state, 1, false, None, false);
        assert_eq!(action, WrapperAction::BackoffAndRelaunch { secs: 20 });
        assert_eq!(state.backoff_secs, 40);

        // Keep doubling...
        let action = next_wrapper_action(&mut state, 1, false, None, false);
        assert_eq!(action, WrapperAction::BackoffAndRelaunch { secs: 40 });
        assert_eq!(state.backoff_secs, 80);

        let action = next_wrapper_action(&mut state, 1, false, None, false);
        assert_eq!(action, WrapperAction::BackoffAndRelaunch { secs: 80 });
        assert_eq!(state.backoff_secs, 160);

        let action = next_wrapper_action(&mut state, 1, false, None, false);
        assert_eq!(action, WrapperAction::BackoffAndRelaunch { secs: 160 });
        assert_eq!(state.backoff_secs, 300); // capped at MAX

        // Should stay capped
        let action = next_wrapper_action(&mut state, 1, false, None, false);
        assert_eq!(action, WrapperAction::BackoffAndRelaunch { secs: 300 });
        assert_eq!(state.backoff_secs, 300);

        assert_eq!(state.consecutive_failures, 6);
    }

    #[test]
    fn test_wrapper_port_conflict_kill_and_retry() {
        let mut state = WrapperState::new();

        // First port conflict: kill and retry
        let action = next_wrapper_action(&mut state, 1, true, None, false);
        assert_eq!(action, WrapperAction::KillAndRetry);
        assert_eq!(state.port_conflict_kills, 1);
        assert_eq!(state.backoff_secs, WRAPPER_INITIAL_BACKOFF_SECS);

        // Second: still kill and retry
        let action = next_wrapper_action(&mut state, 1, true, None, false);
        assert_eq!(action, WrapperAction::KillAndRetry);
        assert_eq!(state.port_conflict_kills, 2);

        // Third: still kill and retry (at the limit)
        let action = next_wrapper_action(&mut state, 1, true, None, false);
        assert_eq!(action, WrapperAction::KillAndRetry);
        assert_eq!(state.port_conflict_kills, 3);

        // Fourth: exceeds limit, falls through to backoff
        let action = next_wrapper_action(&mut state, 1, true, None, false);
        assert_eq!(action, WrapperAction::BackoffAndRelaunch { secs: 10 });
        assert_eq!(state.port_conflict_kills, 0); // reset on fallthrough
        assert_eq!(state.consecutive_failures, 1);
    }

    #[test]
    fn test_wrapper_port_conflict_resets_backoff() {
        let mut state = WrapperState::new();
        state.backoff_secs = 160; // simulate previous crashes

        let action = next_wrapper_action(&mut state, 1, true, None, false);
        assert_eq!(action, WrapperAction::KillAndRetry);
        assert_eq!(state.backoff_secs, WRAPPER_INITIAL_BACKOFF_SECS);
    }

    // ── Stuck-wrapper detection tests (#4382) ──

    #[test]
    fn test_stuck_fires_once_at_threshold_on_repeated_identical_failure() {
        let mut state = WrapperState::new();
        // First two identical crashes: below threshold, no stuck signal.
        for expected_streak in 1..WRAPPER_STUCK_NOTIFY_THRESHOLD {
            next_wrapper_action(&mut state, 1, false, None, false);
            assert!(
                !state.stuck_just_crossed,
                "should not fire at streak {expected_streak}"
            );
            assert_eq!(state.identical_failure_streak, expected_streak);
        }
        // The Nth identical crash crosses the threshold exactly once.
        next_wrapper_action(&mut state, 1, false, None, false);
        assert!(state.stuck_just_crossed, "must fire at threshold");
        assert_eq!(
            state.identical_failure_streak,
            WRAPPER_STUCK_NOTIFY_THRESHOLD
        );
        // Subsequent identical crashes must NOT re-fire (once per episode).
        next_wrapper_action(&mut state, 1, false, None, false);
        assert!(!state.stuck_just_crossed, "must not re-fire after crossing");
        assert_eq!(
            state.identical_failure_streak,
            WRAPPER_STUCK_NOTIFY_THRESHOLD + 1
        );
    }

    #[test]
    fn test_stuck_streak_resets_when_failure_cause_changes() {
        let mut state = WrapperState::new();
        // Two crashes with code 1, then a different code resets the streak.
        next_wrapper_action(&mut state, 1, false, None, false);
        next_wrapper_action(&mut state, 1, false, None, false);
        assert_eq!(state.identical_failure_streak, 2);
        next_wrapper_action(&mut state, 7, false, None, false);
        assert_eq!(state.identical_failure_streak, 1, "new cause resets streak");
        assert!(!state.stuck_just_crossed);
    }

    #[test]
    fn test_stuck_signature_distinguishes_port_conflict() {
        let mut state = WrapperState::new();
        // Same exit code but different port-conflict flag = different signature.
        next_wrapper_action(&mut state, 1, true, None, false);
        next_wrapper_action(&mut state, 1, true, None, false);
        assert_eq!(state.identical_failure_streak, 2);
        next_wrapper_action(&mut state, 1, false, None, false);
        assert_eq!(
            state.identical_failure_streak, 1,
            "port-conflict flag is part of the signature"
        );
    }

    #[test]
    fn test_stuck_port_conflict_loop_fires_at_threshold() {
        // Repeated exit-43-style port conflicts (the #3967 stale-orphan
        // signature) must trip the detector even though the early KillAndRetry
        // path returns before the generic backoff arm.
        let mut state = WrapperState::new();
        let mut fired = 0;
        for _ in 0..WRAPPER_STUCK_NOTIFY_THRESHOLD {
            next_wrapper_action(&mut state, 1, true, None, false);
            if state.stuck_just_crossed {
                fired += 1;
            }
        }
        assert_eq!(fired, 1, "stuck signal fires exactly once for port loop");
    }

    #[test]
    fn test_stuck_streak_cleared_by_clean_exit() {
        // Whether or not the wrapper was asked to stop (#5228).
        for terminating in [true, false] {
            let mut state = WrapperState::new();
            next_wrapper_action(&mut state, 1, false, None, false);
            next_wrapper_action(&mut state, 1, false, None, false);
            assert_eq!(state.identical_failure_streak, 2);
            next_wrapper_action(&mut state, 0, false, None, terminating);
            assert_eq!(state.identical_failure_streak, 0);
            assert!(state.last_failure_signature.is_none());
        }
    }

    #[test]
    fn test_stuck_streak_cleared_by_successful_update() {
        let mut state = WrapperState::new();
        next_wrapper_action(&mut state, 1, false, None, false);
        next_wrapper_action(&mut state, 1, false, None, false);
        next_wrapper_action(&mut state, 42, false, Some(true), false);
        assert_eq!(state.identical_failure_streak, 0);
        assert!(state.last_failure_signature.is_none());
    }

    #[test]
    fn test_stuck_status_file_roundtrip_and_clear() {
        let tmp = tempfile::tempdir().unwrap();
        let status = StuckWrapperStatus::new(43, true, WRAPPER_STUCK_NOTIFY_THRESHOLD);
        write_stuck_status_file(tmp.path(), &status);

        let path = tmp.path().join(STUCK_STATUS_FILE_NAME);
        assert!(path.exists(), "status file must be written");
        let json = std::fs::read_to_string(&path).unwrap();
        let parsed: StuckWrapperStatus = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, status);
        assert_eq!(parsed.failure_count, WRAPPER_STUCK_NOTIFY_THRESHOLD);
        assert!(parsed.is_port_conflict);
        assert!(
            parsed.recovery_hint.contains("freenet service stop"),
            "hint must give the recovery command"
        );

        // Clearing removes the file; clearing again (missing file) is a no-op.
        clear_stuck_status_file(tmp.path());
        assert!(!path.exists(), "status file must be cleared on recovery");
        clear_stuck_status_file(tmp.path());
    }

    #[test]
    fn test_stuck_status_messages_differ_by_cause() {
        let port = StuckWrapperStatus::new(43, true, 3);
        assert!(port.last_error.contains("port"));
        assert!(port.recovery_hint.contains("port"));

        let crash = StuckWrapperStatus::new(101, false, 3);
        assert!(!crash.is_port_conflict);
        assert!(crash.last_error.contains("exit 101"));
        assert!(crash.recovery_hint.contains("crashing"));

        let ext_port = StuckWrapperStatus::new(WRAPPER_EXIT_PORT_IN_USE, false, 3);
        assert!(ext_port.is_port_conflict);
        assert!(ext_port.last_error.contains("non-Freenet"));
        assert!(ext_port.recovery_hint.contains("--ws-api-port"));
        assert!(!ext_port.recovery_hint.contains("kill the stale"));
    }

    #[test]
    fn test_wrapper_exit_port_in_use_backs_off_without_kill_update_or_probation() {
        assert!(!is_probation_crash(WRAPPER_EXIT_PORT_IN_USE, false, true));
        assert!(!is_probation_crash(WRAPPER_EXIT_PORT_IN_USE, true, true));
        assert_eq!(
            crash_update_wanted(WRAPPER_EXIT_PORT_IN_USE, false, false, 3),
            None
        );
        assert_eq!(
            crash_update_wanted(WRAPPER_EXIT_PORT_IN_USE, true, false, 3),
            None
        );

        let mut state = WrapperState::new();
        // Even if stderr also contained "already in use", exit 47 must NOT
        // return KillAndRetry (the holder is not Freenet).
        let a1 = next_wrapper_action(&mut state, WRAPPER_EXIT_PORT_IN_USE, true, None, false);
        assert!(matches!(a1, WrapperAction::BackoffAndRelaunch { secs } if secs > 0));
        assert_eq!(state.port_conflict_kills, 0);
        assert_eq!(state.consecutive_failures, 1);

        let a2 = next_wrapper_action(&mut state, WRAPPER_EXIT_PORT_IN_USE, true, None, false);
        assert!(matches!(a2, WrapperAction::BackoffAndRelaunch { .. }));
        assert_eq!(state.port_conflict_kills, 0);
        assert_eq!(state.consecutive_failures, 2);
    }

    #[test]
    fn test_applescript_escape_quotes_and_backslashes() {
        assert_eq!(applescript_escape("plain"), "plain");
        assert_eq!(applescript_escape("a\"b"), "a\\\"b");
        assert_eq!(applescript_escape("a\\b"), "a\\\\b");
        // Backslash escaped before quote so an injected `\"` can't break out.
        assert_eq!(applescript_escape("\\\""), "\\\\\\\"");
    }

    // ── Exit-43 / cross-process persistence tests (#4382 review BLOCKING) ──

    #[test]
    fn test_exit_43_records_port_conflict_signature() {
        // The DOMINANT #3967 manifestation: the child sees a stale orphan on the
        // port and exits 43. Pre-fix this arm recorded NO signature; now it must
        // record a port-conflict signature so the detector can see it. Even
        // though the child stderr lacks "already in use" (is_port_conflict=false
        // from the caller), the recorded signature must force the port-conflict
        // flag for honest messaging.
        let mut state = WrapperState::new();
        let action = next_wrapper_action(&mut state, 43, false, None, false);
        assert_eq!(action, WrapperAction::Exit);
        assert_eq!(
            state.last_failure_signature,
            Some(FailureSignature {
                exit_code: 43,
                is_port_conflict: true,
            }),
            "exit 43 must record a forced port-conflict signature"
        );
        assert_eq!(state.identical_failure_streak, 1);
    }

    #[test]
    fn test_persistent_streak_accumulates_and_fires_once_at_threshold() {
        // Simulate N consecutive exit-43 *relaunches*, each a fresh process
        // (prior loaded from disk, in-memory state irrelevant). Only the
        // relaunch whose count reaches the threshold fires.
        let mut prior: Option<PersistentStuckStreak> = None;
        let mut fired = 0;
        for expected in 1..=(WRAPPER_STUCK_NOTIFY_THRESHOLD + 2) {
            let (record, just_crossed) =
                persistent_streak_action(prior.as_ref(), 43, true, "1.2.3", 1000 + expected as u64);
            assert_eq!(record.count, expected);
            if just_crossed {
                fired += 1;
                assert_eq!(expected, WRAPPER_STUCK_NOTIFY_THRESHOLD);
            }
            prior = Some(record);
        }
        assert_eq!(fired, 1, "fires exactly once across relaunches");
    }

    #[test]
    fn test_persistent_streak_resets_on_cause_change() {
        let prior = PersistentStuckStreak {
            exit_code: 43,
            is_port_conflict: true,
            version: "1.2.3".to_string(),
            count: 2,
            updated_unix_secs: 1000,
        };
        // Different exit code = different cause = fresh episode.
        let (record, just_crossed) =
            persistent_streak_action(Some(&prior), 101, false, "1.2.3", 1001);
        assert_eq!(record.count, 1, "cause change resets streak");
        assert!(!just_crossed);
    }

    #[test]
    fn test_persistent_streak_resets_on_version_change() {
        let prior = PersistentStuckStreak {
            exit_code: 43,
            is_port_conflict: true,
            version: "1.2.3".to_string(),
            count: WRAPPER_STUCK_NOTIFY_THRESHOLD - 1,
            updated_unix_secs: 1000,
        };
        // New binary version = different binary = fresh episode (must NOT cross
        // the threshold off a stale prior version's count).
        let (record, just_crossed) =
            persistent_streak_action(Some(&prior), 43, true, "1.2.4", 1001);
        assert_eq!(record.count, 1, "version change resets streak");
        assert!(!just_crossed);
    }

    #[test]
    fn test_persistent_streak_resets_on_ttl_expiry() {
        let prior = PersistentStuckStreak {
            exit_code: 43,
            is_port_conflict: true,
            version: "1.2.3".to_string(),
            count: WRAPPER_STUCK_NOTIFY_THRESHOLD - 1,
            updated_unix_secs: 1000,
        };
        // Same cause + version but the prior record is older than the TTL: a
        // stale file must NOT count toward the threshold (GC/TTL discipline).
        let now = 1000 + STUCK_STREAK_TTL_SECS + 1;
        let (record, just_crossed) = persistent_streak_action(Some(&prior), 43, true, "1.2.3", now);
        assert_eq!(record.count, 1, "stale streak (past TTL) resets");
        assert!(!just_crossed);

        // Exactly at the TTL boundary still counts as continuing.
        let at_boundary = 1000 + STUCK_STREAK_TTL_SECS;
        let (record, _) = persistent_streak_action(Some(&prior), 43, true, "1.2.3", at_boundary);
        assert_eq!(
            record.count, WRAPPER_STUCK_NOTIFY_THRESHOLD,
            "boundary continues"
        );
    }

    #[test]
    fn test_persistent_streak_file_roundtrip_and_clear() {
        let tmp = tempfile::tempdir().unwrap();
        assert!(
            read_stuck_streak_file(tmp.path()).is_none(),
            "missing file reads as no prior streak"
        );
        let record = PersistentStuckStreak {
            exit_code: 43,
            is_port_conflict: true,
            version: "1.2.3".to_string(),
            count: 2,
            updated_unix_secs: 1234,
        };
        write_stuck_streak_file(tmp.path(), &record);
        let read = read_stuck_streak_file(tmp.path()).expect("must read back");
        assert_eq!(read, record);

        clear_stuck_streak_file(tmp.path());
        assert!(
            read_stuck_streak_file(tmp.path()).is_none(),
            "cleared file reads as none"
        );
        // Clearing a missing file is a no-op.
        clear_stuck_streak_file(tmp.path());
    }

    #[test]
    fn test_read_stuck_streak_file_tolerates_malformed_json() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join(STUCK_STREAK_FILE_NAME), "{not json").unwrap();
        assert!(
            read_stuck_streak_file(tmp.path()).is_none(),
            "malformed file must read as no prior streak, not panic"
        );
    }

    // ── stuck_loop_action pure-decision tests (#4382 review NIT) ──

    #[test]
    fn test_stuck_loop_action_writes_on_threshold_cross() {
        // Write takes precedence regardless of the other flags.
        assert_eq!(
            stuck_loop_action(true, false, WRAPPER_STUCK_NOTIFY_THRESHOLD),
            StuckLoopAction::Write
        );
        assert_eq!(stuck_loop_action(true, true, 0), StuckLoopAction::Write);
    }

    #[test]
    fn test_stuck_loop_action_clears_on_recovery() {
        // streak reset to 0 (clean exit / successful update) → clear.
        assert_eq!(stuck_loop_action(false, false, 0), StuckLoopAction::Clear);
    }

    #[test]
    fn test_stuck_loop_action_clears_on_cause_change_midloop() {
        // The #4382 review MINOR: cause changes mid-episode, streak==1, not a
        // recovery — the stale file for the prior cause must still be cleared.
        assert_eq!(stuck_loop_action(false, true, 1), StuckLoopAction::Clear);
    }

    #[test]
    fn test_stuck_loop_action_none_when_progressing_same_cause() {
        // Below threshold, same cause, no change: leave the file alone.
        assert_eq!(stuck_loop_action(false, false, 1), StuckLoopAction::None);
        assert_eq!(stuck_loop_action(false, false, 2), StuckLoopAction::None);
    }

    #[test]
    fn test_signature_change_flag_set_only_on_change_not_first_failure() {
        let mut state = WrapperState::new();
        // First failure: None -> Some, no stale file to clear.
        next_wrapper_action(&mut state, 1, false, None, false);
        assert!(!state.signature_changed, "first failure is not a change");
        // Same cause again: still no change.
        next_wrapper_action(&mut state, 1, false, None, false);
        assert!(!state.signature_changed);
        // Different cause: change flagged.
        next_wrapper_action(&mut state, 7, false, None, false);
        assert!(state.signature_changed, "cause change must flag");
        assert_eq!(state.identical_failure_streak, 1);
    }

    /// Regression test for #3716: tray actions were silently dropped during
    /// backoff sleep. Verify the sleep function maps each action correctly.
    #[test]
    #[cfg(any(target_os = "windows", target_os = "macos"))]
    fn test_backoff_sleep_handles_tray_actions() {
        use super::super::tray::TrayAction;
        use std::sync::mpsc;

        let send_and_check = |action: TrayAction| -> BackoffInterrupt {
            let (tx, rx) = mpsc::channel();
            tx.send(action).unwrap();
            sleep_with_jitter_interruptible(1, Some(&rx))
        };

        assert!(matches!(
            send_and_check(TrayAction::Start),
            BackoffInterrupt::Relaunch
        ));
        assert!(matches!(
            send_and_check(TrayAction::Restart),
            BackoffInterrupt::Relaunch
        ));
        assert!(matches!(
            send_and_check(TrayAction::CheckUpdate),
            BackoffInterrupt::CheckUpdate
        ));
        assert!(matches!(
            send_and_check(TrayAction::Quit),
            BackoffInterrupt::Quit
        ));

        // No action: sleep completes normally
        let (_tx, rx) = mpsc::channel::<TrayAction>();
        assert!(matches!(
            sleep_with_jitter_interruptible(1, Some(&rx)),
            BackoffInterrupt::Completed
        ));
    }

    /// Regression test for #3717: `freenet service install` used to call
    /// `config.build()` which triggered a remote gateway fetch. This fails
    /// on fresh installs when the network isn't ready. Verify that
    /// `ConfigPathsArgs::build()` succeeds independently without network.
    #[test]
    fn test_config_paths_build_succeeds_without_network() {
        // Provide an explicit temp data dir to avoid the debug_assertions temp
        // dir path (which hits an unreachable! in debug builds). In production
        // (release builds), default_dirs returns ProjectDirs and works fine.
        let tmp = tempfile::tempdir().unwrap();
        let args = freenet::config::ConfigPathsArgs {
            config_dir: Some(tmp.path().join("config")),
            data_dir: Some(tmp.path().join("data")),
            ..Default::default()
        };
        let result = args.build(None);
        assert!(
            result.is_ok(),
            "ConfigPathsArgs::build should succeed without network access"
        );
    }

    /// Regression test for #3716: `wait_for_network_ready` must be
    /// interruptible by a Quit action from the tray. Uses a non-resolvable
    /// probe address to force entry into the retry loop, then verifies the
    /// Quit action is consumed and returns `false`.
    #[test]
    #[cfg(any(target_os = "windows", target_os = "macos"))]
    fn test_network_ready_quit_during_wait() {
        use std::sync::mpsc;

        let tmp = tempfile::tempdir().unwrap();
        let (tx, rx) = mpsc::channel::<super::super::tray::TrayAction>();
        // Pre-load Quit so it's found on the first channel check
        let pending = std::cell::RefCell::new(std::collections::VecDeque::new());
        tx.send(super::super::tray::TrayAction::Stop).unwrap();
        tx.send(super::super::tray::TrayAction::Quit).unwrap();

        // Use a non-resolvable address to force the retry loop.
        // The function should find the Quit action after the first sleep,
        // buffer the earlier Stop action, and return false promptly.
        let result = wait_for_network_ready_inner(
            tmp.path(),
            "nonexistent.invalid:1",
            Some((&rx, &pending)),
        );
        assert!(
            !result,
            "Should return false when Quit is received during wait"
        );
        assert!(
            matches!(
                pending.borrow().front(),
                Some(super::super::tray::TrayAction::Stop)
            ),
            "Non-Quit actions before Quit must be preserved in pending buffer"
        );
    }

    #[test]
    fn test_find_latest_log_file_picks_newest() {
        use std::fs;
        use std::io::Write;

        let tmp = tempfile::tempdir().unwrap();

        // Create some log files with different modification times
        let old = tmp.path().join("freenet.2025-01-01.log");
        let new = tmp.path().join("freenet.2025-12-31.log");
        let unrelated = tmp.path().join("other.log");

        fs::write(&old, "old").unwrap();
        // Ensure different mtime
        std::thread::sleep(std::time::Duration::from_millis(50));
        let mut f = fs::File::create(&new).unwrap();
        f.write_all(b"new").unwrap();
        fs::write(&unrelated, "unrelated").unwrap();

        let result = find_latest_log_file(tmp.path(), "freenet");
        assert_eq!(result, Some(new));
    }

    #[test]
    fn test_find_latest_log_file_skips_empty_static_file() {
        use std::fs;

        let tmp = tempfile::tempdir().unwrap();

        // Empty static file should be skipped
        fs::write(tmp.path().join("freenet.log"), "").unwrap();
        // Rotated file with content should be found
        std::thread::sleep(std::time::Duration::from_millis(50));
        let rotated = tmp.path().join("freenet.2025-12-31.log");
        fs::write(&rotated, "content").unwrap();

        let result = find_latest_log_file(tmp.path(), "freenet");
        assert_eq!(result, Some(rotated));
    }

    #[test]
    fn test_find_latest_log_file_no_matching_files() {
        let tmp = tempfile::tempdir().unwrap();

        // No files at all
        assert_eq!(find_latest_log_file(tmp.path(), "freenet"), None);

        // Unrelated files only
        std::fs::write(tmp.path().join("other.log"), "data").unwrap();
        assert_eq!(find_latest_log_file(tmp.path(), "freenet"), None);
    }

    #[test]
    fn test_find_latest_log_file_static_wins_over_older_rotated() {
        use std::fs;

        let tmp = tempfile::tempdir().unwrap();

        // Old rotated file
        let rotated = tmp.path().join("freenet.2025-01-01.log");
        fs::write(&rotated, "old").unwrap();

        // Newer static file (e.g., from systemd)
        std::thread::sleep(std::time::Duration::from_millis(50));
        let static_file = tmp.path().join("freenet.log");
        fs::write(&static_file, "newer").unwrap();

        let result = find_latest_log_file(tmp.path(), "freenet");
        assert_eq!(result, Some(static_file));
    }

    #[test]
    fn test_find_latest_log_file_detects_rotation() {
        use std::fs;

        let tmp = tempfile::tempdir().unwrap();

        // Simulate hour 14 log file
        let hour14 = tmp.path().join("freenet.2025-12-31-14.log");
        fs::write(&hour14, "hour 14 data").unwrap();

        // Initially finds hour 14
        let result = find_latest_log_file(tmp.path(), "freenet");
        assert_eq!(result, Some(hour14.clone()));

        // Simulate rotation: hour 15 file appears with newer mtime
        std::thread::sleep(std::time::Duration::from_millis(50));
        let hour15 = tmp.path().join("freenet.2025-12-31-15.log");
        fs::write(&hour15, "hour 15 data").unwrap();

        // Now finds hour 15 — this is the rotation detection mechanism
        let result = find_latest_log_file(tmp.path(), "freenet");
        assert_eq!(result, Some(hour15));
    }

    /// Source-level regression pin for #3933 / #3934.
    ///
    /// The Windows-only failure mode — `Command::spawn()` returning
    /// "The handle is invalid" (os error 6) when the parent has called
    /// `FreeConsole()` and a standard handle is left to be inherited —
    /// cannot be exercised in a portable unit test. This pin instead
    /// enforces that every handle stays explicitly set in the source: stdin
    /// to null, and stdout/stderr to `update_output_stdio`, which yields the
    /// wrapper log or, when that cannot be opened, null (#5799). If a future
    /// refactor drops any of them, the test fails with a specific error
    /// message pointing at the relevant issues rather than silently shipping
    /// the regression to Windows users.
    #[test]
    fn spawn_update_command_must_null_all_three_standard_handles() {
        // Normalised: a Windows checkout has CRLF line endings, and the
        // `\n}\n` end anchor below would never match.
        let src = include_str!("service/wrapper.rs").replace("\r\n", "\n");
        let body_of = |signature: &str| -> String {
            let (_, after_fn_start) = src
                .split_once(signature)
                .unwrap_or_else(|| panic!("`{signature}` definition not found"));
            // Limit to the function body — stop at the next top-level item
            // so trailing source doesn't accidentally pass the check.
            let (body, _) = after_fn_start
                .split_once("\n}\n")
                .unwrap_or_else(|| panic!("could not locate end of `{signature}`"));
            body.lines()
                .map(|line| line.split_once("//").map(|(c, _)| c).unwrap_or(line))
                .collect::<Vec<_>>()
                .join("\n")
        };
        // Every wrapper update path builds its command in `update_command`.
        for (spawner, via) in [
            (
                "pub(super) fn spawn_update_command(",
                "spawn_update_command_with_shutdown(",
            ),
            (
                "fn spawn_update_command_with_shutdown(",
                "spawn_update_command_until(exe_path, log_dir, post_stop_env",
            ),
            (
                "fn spawn_update_command_until(",
                "update_command(exe_path, log_dir, post_stop_env)",
            ),
        ] {
            let body = body_of(spawner);
            assert!(
                body.contains(via) && !body.contains("Command::new"),
                "`{spawner}` must reach `update_command` through `{via}`"
            );
        }
        let spawn = body_of("pub(super) fn update_command(");
        for pattern in [
            "let (stdout, stderr) = update_output_stdio(log_dir);",
            ".stdin(std::process::Stdio::null())",
            ".stdout(stdout)",
            ".stderr(stderr);",
        ] {
            assert!(
                spawn.contains(pattern),
                "update_command must contain `{pattern}` — a standard handle \
                 left to be inherited makes Windows autostart fire a silent spawn \
                 failure with os error 6 (#3933 / #3934)."
            );
        }
        let stdio = body_of("pub(super) fn update_output_stdio(");
        assert!(
            stdio.contains("Err(_) => (std::process::Stdio::null(), std::process::Stdio::null()),"),
            "update_output_stdio must fall back to null, never to an inherited \
             handle, when the wrapper log cannot be opened (#3933 / #3934)"
        );
    }

    /// #5799: `freenet update`'s output reaches the wrapper log. It used to go
    /// to null, so a failed auto-update left no reason in the wrapper log (and
    /// `freenet service report`, which now carries that log's end). Runs a
    /// real child on every platform,
    /// including the Windows job, which is where the wrapper runs.
    #[test]
    fn update_output_is_appended_to_the_wrapper_log() {
        let tmp = tempfile::tempdir().unwrap();
        let log_dir = tmp.path();
        wrapper::log_wrapper_event(log_dir, "Update needed, running freenet update...");
        let (stdout, stderr) = wrapper::update_output_stdio(log_dir);
        let mut child = if cfg!(windows) {
            let mut cmd = std::process::Command::new("cmd");
            cmd.args([
                "/C",
                "echo updater-stdout& echo updater-stderr 1>&2& exit /B 1",
            ]);
            cmd
        } else {
            let mut cmd = std::process::Command::new("sh");
            cmd.args(["-c", "echo updater-stdout; echo updater-stderr >&2; exit 1"]);
            cmd
        };
        let status = child
            .stdin(std::process::Stdio::null())
            .stdout(stdout)
            .stderr(stderr)
            .status()
            .unwrap();
        assert!(!status.success());
        // In date order: the file is named for the day, so a run that
        // crosses midnight writes two, and `read_dir` order is arbitrary.
        let mut files: Vec<_> = std::fs::read_dir(log_dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        files.sort();
        let logs: String = files
            .iter()
            .map(|path| std::fs::read_to_string(path).unwrap())
            .collect();
        for line in [
            "Update needed, running freenet update...",
            "updater-stdout",
            "updater-stderr",
        ] {
            assert!(logs.contains(line), "wrapper log lacks {line:?}: {logs}");
        }
        // Appended, never truncating what the wrapper logged before it.
        assert!(
            logs.find("Update needed").unwrap() < logs.find("updater-stderr").unwrap(),
            "{logs}"
        );
    }

    /// When the wrapper log cannot be opened, the updater's output goes to
    /// null rather than to an inherited handle, and the child still starts
    /// (#3933 / #3934: an inherited invalid handle is what stopped it).
    #[test]
    fn update_output_falls_back_to_null_when_the_log_cannot_be_opened() {
        let tmp = tempfile::tempdir().unwrap();
        let missing = tmp.path().join("no-such-dir");
        let (stdout, stderr) = wrapper::update_output_stdio(&missing);
        let mut child = if cfg!(windows) {
            let mut cmd = std::process::Command::new("cmd");
            cmd.args(["/C", "echo dropped& echo dropped 1>&2"]);
            cmd
        } else {
            let mut cmd = std::process::Command::new("sh");
            cmd.args(["-c", "echo dropped; echo dropped >&2"]);
            cmd
        };
        let status = child
            .stdin(std::process::Stdio::null())
            .stdout(stdout)
            .stderr(stderr)
            .status()
            .expect("the child must start with the null fallback");
        assert!(status.success());
        assert!(!missing.exists(), "nothing may be created in its place");
    }

    /// #4073 crash-loop auto-rollback (cross-platform source-scrape pins).
    ///
    /// The supervisor → updater handoff that drives rollback is platform-gated
    /// (systemd unit / macOS shell wrapper / in-process wrapper), so these
    /// pins assert the wiring exists in the source on every CI platform rather
    /// than only where the cfg'd code compiles.
    #[test]
    fn macos_wrapper_passes_node_exit_code_to_post_stop_update() {
        let src = include_str!("service/macos.rs");
        // The wrapper script must run `freenet update` with the node's exit code
        // exported (only on the exit-42 update/crash branch), and bind the env
        // name from the rollback module's constant.
        assert!(
            src.contains("POST_STOP_STATUS=\"$EXIT_CODE\"")
                && src
                    .contains("{post_stop_env}=\"$POST_STOP_STATUS\" \"{binary}\" update --quiet"),
            "macOS wrapper must default POST_STOP_STATUS to $EXIT_CODE and pass it \
             to `freenet update` for crash-loop auto-rollback (#4073, #6877)"
        );
        assert!(
            src.contains("post_stop_env = super::super::rollback::POST_STOP_EXIT_CODE_ENV_VAR"),
            "macOS wrapper must source the post-stop env var name from the \
             rollback module so the two cannot drift (#4073)"
        );
    }

    /// #5799: the macOS launchd wrapper runs `freenet update` with the plist's
    /// /dev/null stdio, so the updater's reason for a failed update was lost.
    /// `run_update` sends its stderr to the unified log through `logger` and
    /// keeps its exit status. Drives the generated function in `sh` with a
    /// stand-in updater and a `logger` stub, on every platform.
    #[test]
    #[cfg(unix)]
    fn macos_wrapper_logs_the_updaters_stderr_and_keeps_its_status() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let fake = tmp.path().join("freenet");
        std::fs::write(
            &fake,
            "#!/bin/sh\necho \"post-stop=$FREENET_POST_STOP_EXIT_CODE args=$*\" >&2\nexit 3\n",
        )
        .unwrap();
        std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
        let script = generate_wrapper_script(&fake);
        let start = script
            .find("run_update() {")
            .expect("run_update is defined");
        let body = &script[start..];
        let function = &body[..body.find("\n}\n").expect("end of run_update") + 3];
        for site in [
            "if run_update; then\n            log_event \"Update successful",
            "if run_update; then\n                log_event \"Post-crash update/rollback",
        ] {
            assert!(
                script.contains(site),
                "both post-stop updates go through run_update: {site}"
            );
        }
        // The whole script still parses.
        let script_path = tmp.path().join("wrapper.sh");
        std::fs::write(&script_path, &script).unwrap();
        let parsed = std::process::Command::new("bash")
            .arg("-n")
            .arg(&script_path)
            .status()
            .unwrap();
        assert!(parsed.success(), "generated wrapper script must parse");
        let captured = tmp.path().join("logged");
        let harness = format!(
            "logger() {{ shift 2; [ \"$1\" = -f ] && cat \"$2\" >> '{log}'; }}\n\
             EXIT_CODE=42\n{function}\nrun_update\necho \"rc1=$?\"\nrun_update \"\"\necho \"rc2=$?\"\n",
            log = captured.display(),
        );
        let out = std::process::Command::new("sh")
            .arg("-c")
            .arg(&harness)
            .env("TMPDIR", tmp.path())
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            stdout.contains("rc1=3") && stdout.contains("rc2=3"),
            "the updater's status survives both default and empty post-stop runs: {stdout}"
        );
        let logged = std::fs::read_to_string(&captured).unwrap_or_default();
        assert!(
            logged.contains("post-stop=42 args=update --quiet")
                && logged.contains("post-stop= args=update --quiet"),
            "run_update forwards EXIT_CODE by default and empty string on `run_update \"\"`: {logged:?}"
        );
        let leftovers = std::fs::read_dir(tmp.path())
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with("freenet-update.")
            })
            .count();
        assert_eq!(leftovers, 0, "the temporary file is removed");
    }

    #[test]
    fn in_process_wrapper_only_passes_exit_code_on_post_crash_update() {
        // Code only: a `//` mention must not count as a call site.
        let src: String = include_str!("service/wrapper.rs")
            .lines()
            .map(|line| line.split_once("//").map_or(line, |(code, _)| code))
            .collect::<Vec<_>>()
            .join("\n");
        // Counts, not presence: with two sites of each kind, a presence check
        // is satisfied by either one, so one regressing would go unnoticed.
        // The post-stop auto-update paths pass the node's exit code.
        let flat: String = src.split_whitespace().collect();
        assert_eq!(
            flat.matches(
                "spawn_update_command(&exe_path,log_dir,PostStopEnv::ExitCode(exit_code))"
            )
            .count(),
            2,
            "the wrapper's post-stop auto-updates must pass PostStopEnv::ExitCode(exit_code) so \
             `freenet update` can drive crash-loop auto-rollback (#4073)"
        );
        // Manual / tray "Check for Updates" paths must NOT pass an exit code —
        // they are not crashes and must never be counted toward a rollback.
        assert_eq!(
            flat.matches("spawn_update_command(&exe_path,log_dir,PostStopEnv::Unset)")
                .count(),
            3,
            "manual tray update paths must pass PostStopEnv::Unset so they are not counted as \
             probation crashes (#4073)"
        );
        assert_eq!(
            src.matches("spawn_update_command(").count(),
            2 + 3 + 1,
            "every call site is one of the forms above (plus the definition)"
        );
        // The crash-loop / port-conflict update (#6152, #6877) and exit-46
        // probation update (#5974) share `run_bounded_update`, which forwards
        // `post_stop_env` (`PostStopEnv::ExitCode` or `PostStopEnv::SupervisedNoCrash`).
        assert_eq!(
            flat.matches(
                "spawn_update_command_bounded(exe_path,log_dir,post_stop_env,CRASH_UPDATE_TIMEOUT,)"
            )
            .count(),
            1,
            "the shared bounded update must pass post_stop_env (#6152, #5974, #6877)"
        );
        assert_eq!(
            src.matches("spawn_update_command_bounded(").count(),
            1 + 1,
            "the bounded spawner has one call site (plus the definition)"
        );
        assert_eq!(
            flat.matches("run_bounded_update(").count(),
            2 + 1,
            "the crash-loop and exit-46 probation updates both go through \
             run_bounded_update (plus the definition)"
        );
        assert!(
            src.contains("POST_STOP_EXIT_CODE_ENV_VAR"),
            "spawn_update_command must set the post-stop env var from the \
             rollback module constant (#4073)"
        );
    }

    /// Source-level regression pin for the `FreeConsole()` rule, mirroring
    /// `spawn_update_command_must_null_all_three_standard_handles`.
    ///
    /// `taskkill_pid` spawns a child via `Command::status()`, which inherits
    /// the parent's standard handles unless they are explicitly nulled. It is
    /// reachable from `kill_stale_freenet_processes` (run by the wrapper right
    /// after `FreeConsole()`) and from the auto-update restart path. If a
    /// future refactor drops the `.stdin/.stdout/.stderr(Stdio::null())`
    /// lines, this fails loudly instead of shipping a silent os-error-6 spawn
    /// failure to Windows.
    #[test]
    fn taskkill_pid_must_null_all_three_standard_handles() {
        let src = include_str!("service/windows.rs");
        let (_, after_fn_start) = src
            .split_once("fn taskkill_pid(")
            .expect("taskkill_pid definition not found");
        // Locate the end of taskkill_pid by finding the next top-level
        // function. In the submodule file the next fn may carry a pub
        // visibility modifier, so try all common patterns in order.
        let body = after_fn_start
            .split_once("\npub(super) fn ")
            .or_else(|| after_fn_start.split_once("\npub(crate) fn "))
            .or_else(|| after_fn_start.split_once("\npub fn "))
            .or_else(|| after_fn_start.split_once("\nfn "))
            .map(|(b, _)| b)
            .expect("could not locate end of taskkill_pid");
        let code_only: String = body
            .lines()
            .map(|line| line.split_once("//").map(|(c, _)| c).unwrap_or(line))
            .collect::<Vec<_>>()
            .join("\n");
        for handle in ["stdin", "stdout", "stderr"] {
            let pattern = format!(".{handle}(std::process::Stdio::null())");
            assert!(
                code_only.contains(&pattern),
                "taskkill_pid must call `{}` — without it, the `taskkill` \
                 spawn fails with os error 6 after the wrapper's \
                 FreeConsole() (#3933 / #3934).",
                pattern
            );
        }
    }

    /// Regression test for #4290: macOS uninstall must remove the wrapper
    /// script plus its `.sh.hash` sidecar (#4286) and any `.sh.bak` backup
    /// left by `freenet update`. Previously install wrote three files and
    /// uninstall removed zero, leaving stale artifacts in `~/.local/bin`.
    #[cfg(target_os = "macos")]
    #[test]
    fn remove_wrapper_files_removes_script_sidecar_and_backup() {
        use std::fs;

        let tmp = tempfile::TempDir::new().expect("create temp dir");
        let home = tmp.path();

        let wrapper_path = wrapper_script_path(home);
        let bin_dir = wrapper_path.parent().unwrap();
        fs::create_dir_all(bin_dir).expect("create .local/bin");

        let hash_path = wrapper_path.with_extension("sh.hash");
        let bak_path = wrapper_path.with_extension("sh.bak");

        // Stand-in for the launchd plist that the wrapper cleanup must NOT touch.
        let plist_path = home.join("org.freenet.node.plist");

        for path in [&wrapper_path, &hash_path, &bak_path, &plist_path] {
            fs::write(path, b"x" as &[u8]).expect("write fixture file");
            assert!(path.exists(), "fixture {} should exist", path.display());
        }

        remove_wrapper_files(&wrapper_path).expect("cleanup should succeed");

        assert!(!wrapper_path.exists(), "wrapper script must be removed");
        assert!(!hash_path.exists(), "hash sidecar must be removed");
        assert!(!bak_path.exists(), "bak backup must be removed");
        // The cleanup helper is scoped to wrapper artifacts only.
        assert!(
            plist_path.exists(),
            "unrelated files (plist) must be left untouched"
        );
    }

    /// Edge case for #4290: missing files are not an error — uninstalling
    /// twice, or uninstalling an install that never ran an update (no
    /// `.sh.bak`), must still succeed.
    #[cfg(target_os = "macos")]
    #[test]
    fn remove_wrapper_files_is_idempotent_when_files_absent() {
        use std::fs;

        let tmp = tempfile::TempDir::new().expect("create temp dir");
        let home = tmp.path();

        let wrapper_path = wrapper_script_path(home);
        let bin_dir = wrapper_path.parent().unwrap();
        fs::create_dir_all(bin_dir).expect("create .local/bin");

        // Only the script exists; no sidecar, no backup.
        fs::write(&wrapper_path, b"x").expect("write wrapper");

        // First removal clears the script.
        remove_wrapper_files(&wrapper_path).expect("first cleanup should succeed");
        assert!(!wrapper_path.exists());

        // Second removal with every target already gone is still Ok.
        remove_wrapper_files(&wrapper_path).expect("second cleanup should be a no-op");
    }

    /// Regression test for the #4290 bug *site* (not just the leaf helper):
    /// `remove_service_files_at` must clean up the wrapper artifacts even when
    /// the launchd plist is already gone. The original bug was a missing call
    /// at the uninstall edge; a follow-up review found the cleanup was placed
    /// AFTER an early `return Ok(false)` taken when the plist is absent, so a
    /// partial or repeated uninstall still leaked the wrapper files. This test
    /// drives the actual uninstall entry point (via the home-parametrized core)
    /// with the plist absent and asserts the artifacts are removed anyway.
    #[cfg(target_os = "macos")]
    #[test]
    fn remove_service_files_cleans_wrapper_when_plist_absent() {
        use std::fs;

        let tmp = tempfile::TempDir::new().expect("create temp dir");
        let home = tmp.path();

        let wrapper_path = wrapper_script_path(home);
        let bin_dir = wrapper_path.parent().unwrap();
        fs::create_dir_all(bin_dir).expect("create .local/bin");

        let hash_path = wrapper_path.with_extension("sh.hash");
        let bak_path = wrapper_path.with_extension("sh.bak");
        for path in [&wrapper_path, &hash_path, &bak_path] {
            fs::write(path, b"x").expect("write fixture file");
        }

        // No plist exists under this home: the uninstall hits the early-return
        // path. Pre-fix, that returned before wrapper cleanup ran.
        let plist_path = home.join("Library/LaunchAgents/org.freenet.node.plist");
        assert!(!plist_path.exists(), "plist must be absent for this case");

        let found = remove_service_files_at(home).expect("uninstall should succeed");

        assert!(
            !found,
            "no service was present, so it must report not-found"
        );
        assert!(
            !wrapper_path.exists(),
            "wrapper script must be removed even when the plist is already gone"
        );
        assert!(!hash_path.exists(), "hash sidecar must be removed");
        assert!(!bak_path.exists(), "bak backup must be removed");
    }

    // Regression for #3967: `freenet service doctor` must exist as a parseable
    // subcommand (both user and --system forms). It is the one-shot recovery
    // for a wedged install that `restart` cannot perform.
    #[test]
    fn service_doctor_subcommand_parses() {
        use clap::Parser;

        #[derive(Parser)]
        struct TestCli {
            #[command(subcommand)]
            cmd: ServiceCommand,
        }

        let user = TestCli::try_parse_from(["freenet", "doctor"]).expect("`doctor` must parse");
        assert!(
            matches!(user.cmd, ServiceCommand::Doctor { system: false }),
            "bare `doctor` must be the user-mode variant"
        );

        let sys = TestCli::try_parse_from(["freenet", "doctor", "--system"])
            .expect("`doctor --system` must parse");
        assert!(
            matches!(sys.cmd, ServiceCommand::Doctor { system: true }),
            "`doctor --system` must set system=true"
        );
    }

    /// Doctor used to start the `install.sh` service, and say it had restarted
    /// it, after failing to stop it.
    #[test]
    fn service_doctor_starts_nothing_if_stop_keeps_failing() {
        // (must stop, stops that fail, steps taken, succeeds)
        for (must_stop, failures, expected, succeeds) in [
            (true, 0, "stop reap start", true),
            (true, 1, "stop reap stop start", true),
            (true, 2, "stop reap stop", false),
            (false, 2, "stop reap start", true),
        ] {
            let steps = std::cell::RefCell::new(Vec::new());
            let result = purge::stop_reap_and_start(
                must_stop,
                || {
                    steps.borrow_mut().push("stop");
                    let tries = steps.borrow().iter().filter(|s| **s == "stop").count();
                    anyhow::ensure!(tries > failures, "pid 42 is still running");
                    Ok(())
                },
                || steps.borrow_mut().push("reap"),
                || {
                    steps.borrow_mut().push("start");
                    Ok(())
                },
            );
            assert_eq!(steps.borrow().join(" "), expected);
            assert_eq!(result.is_ok(), succeeds, "{expected}");
            if let Err(e) = result {
                let e = e.to_string();
                assert!(
                    e.contains("pid 42") && e.contains("was not restarted"),
                    "{e}"
                );
            }
        }
    }

    // =========================================================================
    // Shared Unix orphan reaper unit & behavioral tests (#3967, #6097)
    // =========================================================================

    #[test]
    fn ps_table_and_candidate_selection_spares_non_orphans_and_custom_instances_6097() {
        let ps_output = "\
  501  1001     1 /Applications/Freenet.app/Contents/MacOS/freenet-bin network
  501  1002     1 /Users/Jane Doe/Freenet.app/Contents/MacOS/freenet-bin network
  501  1003     1 /usr/local/bin/freenet network --public-network-address 1.2.3.4
  501  1004   420 /Applications/Freenet.app/Contents/MacOS/freenet-bin network
  502  1005     1 /usr/local/bin/freenet network
  501  1006     1 grep -i freenet network /var/log/syslog
  501  1007     1 /bin/sh -c echo freenet network
  501  1008     1 /usr/local/bin/freenet network --ws-api-port 7530
  501  1009     1 /usr/local/bin/freenet network --ws-api-port=7530
  501  1010     1 /usr/local/bin/freenet network --config-dir /var/lib/freenet-hosted
  501  1011     1 /usr/local/bin/freenet network --data-dir=/var/lib/freenet-hosted
  501  1012     1 /usr/local/bin/freenet-helper network
  501  1013     1 /usr/local/bin/freenet network-tools
  501  1014     1 /Applications/Freenet.app/Contents/MacOS/freenet-bin -psn_0_12345 network
  501  1015     1 /Applications/Freenet.app/Contents/MacOS/freenet-bin -AppleLanguages (en) network
  501  1016     1 /Applications/Freenet.app/Contents/MacOS/freenet-bin -AppleFoo network
  501  9999     1 /usr/local/bin/freenet network
  501     1     1 /usr/local/bin/freenet network
malformed line without numbers
";
        let rows = parse_ps_table(ps_output);
        assert_eq!(rows.len(), 18);
        assert_eq!(
            rows[1].command,
            "/Users/Jane Doe/Freenet.app/Contents/MacOS/freenet-bin network"
        );

        let selected = select_orphan_candidates(&rows, 501, 9999);
        assert_eq!(
            selected,
            vec![1001, 1002, 1003, 1014, 1015],
            "only current-UID, PPID==1, non-self, non-PID-1, default-instance freenet/freenet-bin network orphans (including macOS -psn_/-Apple* flags) may be selected"
        );
    }

    #[test]
    fn linux_proc_safety_helpers_detect_custom_env_and_systemd_services_6097() {
        assert!(!environ_has_custom_instance_var(
            b"HOME=/home/ian\0PATH=/usr/bin\0"
        ));
        assert!(!environ_has_custom_instance_var(
            b"WS_API_PORT=\0CONFIG_DIR=\0"
        ));
        assert!(environ_has_custom_instance_var(
            b"HOME=/home/ian\0WS_API_PORT=7530\0"
        ));
        assert!(environ_has_custom_instance_var(
            b"CONFIG_DIR=/var/lib/freenet-hosted\0"
        ));
        assert!(environ_has_custom_instance_var(
            b"DATA_DIR=/var/lib/freenet-hosted\0"
        ));

        let cgroup = "0::/system.slice/freenet-hosted.service\n";
        assert_eq!(cgroup_service_units(cgroup), vec!["freenet-hosted.service"]);
        assert_eq!(
            cgroup_service_units("0::/user.slice/user-1000.slice/session-1.scope\n"),
            Vec::<String>::new()
        );
        assert_eq!(parse_systemctl_main_pid("MainPID=4242\n"), Some(4242));
        assert_eq!(parse_systemctl_main_pid("MainPID=0\n"), Some(0));
        assert_eq!(parse_systemctl_main_pid("unrelated\n"), None);
    }

    #[test]
    fn ps_verify_output_and_comm_zombie_helpers_handle_macos_and_linux_6097() {
        let mac_info = parse_ps_verify_output(
            "  501     1 Ss   /Users/Jane Doe/Freenet.app/Contents/MacOS/freenet-bin\n",
            "/Users/Jane Doe/Freenet.app/Contents/MacOS/freenet-bin network\n",
            Some("Mon Dec 21 12:00:00 2026".to_string()),
        )
        .expect("parse macOS full-path comm with spaces");
        assert_eq!(mac_info.uid, 501);
        assert_eq!(mac_info.ppid, 1);
        assert_eq!(mac_info.stat, "Ss");
        assert!(is_freenet_comm(&mac_info.comm));
        assert!(!is_zombie_stat(&mac_info.stat));
        assert!(is_verified_live_orphan(&mac_info, 501));
        assert!(is_same_verified_orphan(
            &mac_info,
            501,
            Some("Mon Dec 21 12:00:00 2026")
        ));
        assert!(!is_same_verified_orphan(
            &mac_info,
            501,
            Some("Mon Dec 21 12:05:00 2026")
        ));

        let linux_info = parse_ps_verify_output(
            "1000 1 Ssl freenet\n",
            "/usr/local/bin/freenet network\n",
            None,
        )
        .expect("parse Linux comm");
        assert!(is_verified_live_orphan(&linux_info, 1000));
        assert!(!is_verified_live_orphan(&linux_info, 1001));

        let custom_cmd = parse_ps_verify_output(
            "1000 1 Ssl freenet\n",
            "/usr/local/bin/freenet network --ws-api-port 7530\n",
            None,
        )
        .expect("parse custom cmd");
        assert!(!is_verified_live_orphan(&custom_cmd, 1000));

        let zombie = parse_ps_verify_output(
            "1000 1 Z+ freenet\n",
            "/usr/local/bin/freenet network\n",
            None,
        )
        .expect("parse zombie");
        assert!(is_zombie_stat(&zombie.stat));
        assert!(!is_verified_live_orphan(&zombie, 1000));

        assert!(is_freenet_comm("freenet"));
        assert!(is_freenet_comm("freenet-bin"));
        assert!(is_freenet_comm(
            "/Applications/Freenet.app/Contents/MacOS/freenet-bin"
        ));
        assert!(!is_freenet_comm("freenet-helper"));
        assert!(!is_freenet_comm("/bin/sh"));
        assert!(!is_freenet_comm("python3"));
        assert!(!is_freenet_comm(""));
    }

    #[test]
    fn orphan_reaper_state_machine_enforces_stop_note_order_pid_reuse_and_quit_6097() {
        use std::cell::RefCell;
        use std::collections::HashMap;
        use std::time::Duration;

        #[derive(Clone)]
        enum MockBehavior {
            GracefulOnTerm,
            IgnoreTermDieOnKill,
            ReusePidAfterTerm,
            /// Stays identical through the entire grace loop, then recycles
            /// right before the pre-SIGKILL re-verification with a new `lstart`
            /// (same binary name `freenet-bin network`).
            ReuseSameNameBeforeSigkill {
                inspect_calls_before_reuse: usize,
            },
        }

        struct MockOps {
            rows: Option<Vec<PsRow>>,
            infos: RefCell<HashMap<u32, Option<PsProcessInfo>>>,
            behaviors: HashMap<u32, MockBehavior>,
            inspect_counts: RefCell<HashMap<u32, usize>>,
            events: RefCell<Vec<String>>,
            abort_after_sleeps: Option<usize>,
            sleep_count: RefCell<usize>,
        }

        impl OrphanReapOps for MockOps {
            fn list_processes(&self) -> Option<Vec<PsRow>> {
                self.rows.clone()
            }
            fn inspect_pid(&self, pid: u32) -> Option<PsProcessInfo> {
                let count = {
                    let mut m = self.inspect_counts.borrow_mut();
                    let c = m.entry(pid).or_insert(0);
                    *c += 1;
                    *c
                };
                if let Some(MockBehavior::ReuseSameNameBeforeSigkill {
                    inspect_calls_before_reuse,
                }) = self.behaviors.get(&pid)
                {
                    if count > *inspect_calls_before_reuse {
                        return Some(PsProcessInfo {
                            uid: 501,
                            ppid: 1,
                            stat: "S".into(),
                            comm: "/Applications/Freenet.app/Contents/MacOS/freenet-bin".into(),
                            command: "/Applications/Freenet.app/Contents/MacOS/freenet-bin network"
                                .into(),
                            lstart: Some("Mon Dec 21 12:05:00 2026".into()),
                        });
                    }
                }
                self.infos.borrow().get(&pid).cloned().flatten()
            }
            fn send_sigterm(&self, pid: u32) -> bool {
                self.events.borrow_mut().push(format!("TERM:{pid}"));
                match self.behaviors.get(&pid) {
                    Some(MockBehavior::GracefulOnTerm) => {
                        self.infos.borrow_mut().insert(pid, None);
                    }
                    Some(MockBehavior::ReusePidAfterTerm) => {
                        self.infos.borrow_mut().insert(
                            pid,
                            Some(PsProcessInfo {
                                uid: 501,
                                ppid: 1,
                                stat: "S".to_string(),
                                comm: "/usr/bin/python3".to_string(),
                                command: "/usr/bin/python3 server.py".to_string(),
                                lstart: Some("Mon Dec 21 12:01:00 2026".to_string()),
                            }),
                        );
                    }
                    Some(
                        MockBehavior::IgnoreTermDieOnKill
                        | MockBehavior::ReuseSameNameBeforeSigkill { .. },
                    )
                    | None => {}
                }
                true
            }
            fn send_sigkill(&self, pid: u32) -> bool {
                self.events.borrow_mut().push(format!("KILL:{pid}"));
                self.infos.borrow_mut().insert(pid, None);
                true
            }
            fn record_deliberate_stop(&self, pid: u32) {
                self.events.borrow_mut().push(format!("NOTE:{pid}"));
            }
            fn sleep_step(&self, _duration: Duration) {
                *self.sleep_count.borrow_mut() += 1;
            }
            fn should_abort(&self) -> bool {
                self.abort_after_sleeps
                    .is_some_and(|n| *self.sleep_count.borrow() >= n)
            }
        }

        let make_info = |comm: &str, command: &str| PsProcessInfo {
            uid: 501,
            ppid: 1,
            stat: "S".into(),
            comm: comm.into(),
            command: command.into(),
            lstart: Some("Mon Dec 21 12:00:00 2026".into()),
        };

        // Case 1: Fail-open when ps fails.
        let fail_open = MockOps {
            rows: None,
            infos: RefCell::new(HashMap::new()),
            behaviors: HashMap::new(),
            inspect_counts: RefCell::new(HashMap::new()),
            events: RefCell::new(Vec::new()),
            abort_after_sleeps: None,
            sleep_count: RefCell::new(0),
        };
        assert_eq!(
            reap_orphan_freenet_processes_with_ops(
                &fail_open,
                501,
                999,
                Duration::from_secs(2),
                Duration::from_secs(1),
                Duration::from_millis(200),
            ),
            ReapSummary::default()
        );
        assert!(fail_open.events.borrow().is_empty());

        // Case 2: Mixed victims — graceful exit (2001), SIGTERM ignorer (2002),
        // PID reused by python3 during grace wait (2003), spoofed argv comm
        // mismatch (2004), and post-grace-loop PID reuse by a new freenet-bin
        // with different `lstart` right before SIGKILL (2005).
        let rows = vec![
            PsRow {
                uid: 501,
                pid: 2001,
                ppid: 1,
                command: "/Applications/Freenet.app/Contents/MacOS/freenet-bin network".into(),
            },
            PsRow {
                uid: 501,
                pid: 2002,
                ppid: 1,
                command: "/Applications/Freenet.app/Contents/MacOS/freenet-bin network".into(),
            },
            PsRow {
                uid: 501,
                pid: 2003,
                ppid: 1,
                command: "/usr/local/bin/freenet network".into(),
            },
            PsRow {
                uid: 501,
                pid: 2004,
                ppid: 1,
                command: "/usr/local/bin/freenet network".into(),
            },
            PsRow {
                uid: 501,
                pid: 2005,
                ppid: 1,
                command: "/Applications/Freenet.app/Contents/MacOS/freenet-bin network".into(),
            },
        ];
        let mut infos = HashMap::new();
        infos.insert(
            2001,
            Some(make_info(
                "/Applications/Freenet.app/Contents/MacOS/freenet-bin",
                "/Applications/Freenet.app/Contents/MacOS/freenet-bin network",
            )),
        );
        infos.insert(
            2002,
            Some(make_info(
                "/Applications/Freenet.app/Contents/MacOS/freenet-bin",
                "/Applications/Freenet.app/Contents/MacOS/freenet-bin network",
            )),
        );
        infos.insert(
            2003,
            Some(make_info("freenet", "/usr/local/bin/freenet network")),
        );
        // 2004 spoofed argv[0] — actual executable comm is python3, so must be skipped.
        infos.insert(
            2004,
            Some(make_info("python3", "/usr/local/bin/freenet network")),
        );
        infos.insert(
            2005,
            Some(make_info(
                "/Applications/Freenet.app/Contents/MacOS/freenet-bin",
                "/Applications/Freenet.app/Contents/MacOS/freenet-bin network",
            )),
        );
        let mut behaviors = HashMap::new();
        behaviors.insert(2001, MockBehavior::GracefulOnTerm);
        behaviors.insert(2002, MockBehavior::IgnoreTermDieOnKill);
        behaviors.insert(2003, MockBehavior::ReusePidAfterTerm);
        // 1 initial inspect + 3 grace-step inspects = 4; on the 5th inspect
        // (right before SIGKILL), 2005's lstart changes.
        behaviors.insert(
            2005,
            MockBehavior::ReuseSameNameBeforeSigkill {
                inspect_calls_before_reuse: 4,
            },
        );

        let ops = MockOps {
            rows: Some(rows.clone()),
            infos: RefCell::new(infos),
            behaviors,
            inspect_counts: RefCell::new(HashMap::new()),
            events: RefCell::new(Vec::new()),
            abort_after_sleeps: None,
            sleep_count: RefCell::new(0),
        };
        let summary = reap_orphan_freenet_processes_with_ops(
            &ops,
            501,
            999,
            Duration::from_millis(600),
            Duration::from_millis(400),
            Duration::from_millis(200),
        );
        assert_eq!(
            summary,
            ReapSummary {
                launchd_query_failed: false,
                signaled: 4,
                escalated: 1,
                aborted: false,
            }
        );
        assert_eq!(
            *ops.events.borrow(),
            vec![
                "NOTE:2001",
                "TERM:2001",
                "NOTE:2002",
                "TERM:2002",
                "NOTE:2003",
                "TERM:2003",
                "NOTE:2005",
                "TERM:2005",
                "KILL:2002",
            ],
            "QUIC stop note must precede each SIGTERM; 2004 (wrong comm) must be skipped; 2003 and 2005 (PID reused) must NOT receive SIGKILL; only 2002 must escalate to SIGKILL"
        );

        // Case 3: Tray Quit aborts grace wait promptly without sending SIGKILL.
        let mut abort_infos = HashMap::new();
        abort_infos.insert(
            2002,
            Some(make_info(
                "freenet-bin",
                "/Applications/Freenet.app/Contents/MacOS/freenet-bin network",
            )),
        );
        let mut abort_behaviors = HashMap::new();
        abort_behaviors.insert(2002, MockBehavior::IgnoreTermDieOnKill);
        let abort_ops = MockOps {
            rows: Some(vec![rows[1].clone()]),
            infos: RefCell::new(abort_infos),
            behaviors: abort_behaviors,
            inspect_counts: RefCell::new(HashMap::new()),
            events: RefCell::new(Vec::new()),
            abort_after_sleeps: Some(1),
            sleep_count: RefCell::new(0),
        };
        let abort_summary = reap_orphan_freenet_processes_with_ops(
            &abort_ops,
            501,
            999,
            Duration::from_secs(12),
            Duration::from_secs(2),
            Duration::from_millis(200),
        );
        assert_eq!(
            abort_summary,
            ReapSummary {
                launchd_query_failed: false,
                signaled: 1,
                escalated: 0,
                aborted: true,
            }
        );
        assert_eq!(*abort_ops.sleep_count.borrow(), 1);
        assert_eq!(*abort_ops.events.borrow(), vec!["NOTE:2002", "TERM:2002"]);
    }

    #[test]
    fn linux_protection_decision_protects_env_systemd_and_fail_safe_errors_6097() {
        let my_cg = "0::/user.slice/user-1000.slice/session-1.scope\n";
        let other_cg = "0::/system.slice/freenet-hosted.service\n";
        let clean_env = b"HOME=/home/ian\0PATH=/usr/bin\0";

        // Unreadable environ -> fail safe (protected)
        assert!(linux_protection_decision(
            1234,
            None,
            Some(my_cg),
            my_cg,
            |_| unreachable!("must short-circuit before systemctl")
        ));

        // Custom env vars -> protected
        for env in [
            b"WS_API_PORT=7510\0".as_slice(),
            b"CONFIG_DIR=/var/lib/freenet-hosted\0".as_slice(),
            b"DATA_DIR=/srv/freenet/data\0".as_slice(),
        ] {
            assert!(linux_protection_decision(
                1234,
                Some(env),
                Some(my_cg),
                my_cg,
                |_| unreachable!("must short-circuit on custom env var")
            ));
        }

        // Empty custom env var -> NOT protected by env
        assert!(!linux_protection_decision(
            1234,
            Some(b"WS_API_PORT=\0HOME=/home/ian\0"),
            Some(my_cg),
            my_cg,
            |_| unreachable!("same cgroup must not query systemctl")
        ));

        // Unreadable or empty cgroup -> fail safe (protected)
        assert!(linux_protection_decision(
            1234,
            Some(clean_env),
            None,
            my_cg,
            |_| unreachable!()
        ));
        assert!(linux_protection_decision(
            1234,
            Some(clean_env),
            Some(""),
            my_cg,
            |_| unreachable!()
        ));

        // Different cgroup, live MainPID == pid -> protected
        let mut queried = Vec::new();
        assert!(linux_protection_decision(
            1234,
            Some(clean_env),
            Some(other_cg),
            my_cg,
            |unit| {
                queried.push(unit.to_string());
                Ok(Some(1234))
            }
        ));
        assert_eq!(queried, vec!["freenet-hosted.service"]);

        // Different cgroup, stopped unit (MainPID=0) -> NOT protected
        assert!(!linux_protection_decision(
            1234,
            Some(clean_env),
            Some(other_cg),
            my_cg,
            |_| Ok(Some(0))
        ));

        // Different cgroup, different MainPID -> NOT protected
        assert!(!linux_protection_decision(
            1234,
            Some(clean_env),
            Some(other_cg),
            my_cg,
            |_| Ok(Some(9999))
        ));

        // systemctl failure / timeout -> fail safe (protected)
        assert!(linux_protection_decision(
            1234,
            Some(clean_env),
            Some(other_cg),
            my_cg,
            |_| Err(())
        ));

        // Unparseable systemctl output -> fail safe (protected)
        assert!(linux_protection_decision(
            1234,
            Some(clean_env),
            Some(other_cg),
            my_cg,
            |_| Ok(None)
        ));
    }

    #[test]
    fn orphan_reaper_state_machine_abort_and_failsafe_branches_6097() {
        use std::cell::RefCell;
        use std::collections::HashMap;
        use std::time::Duration;

        struct BranchMockOps {
            rows: Vec<PsRow>,
            infos: RefCell<HashMap<u32, Option<PsProcessInfo>>>,
            sigterm_result: bool,
            abort_after_sigterms: Option<usize>,
            abort_on_post_kill_sleep: bool,
            sigterms_seen: RefCell<usize>,
            sleeps_seen: RefCell<usize>,
            events: RefCell<Vec<String>>,
        }

        impl OrphanReapOps for BranchMockOps {
            fn list_processes(&self) -> Option<Vec<PsRow>> {
                Some(self.rows.clone())
            }
            fn inspect_pid(&self, pid: u32) -> Option<PsProcessInfo> {
                self.infos.borrow().get(&pid).cloned().flatten()
            }
            fn record_deliberate_stop(&self, pid: u32) {
                self.events.borrow_mut().push(format!("NOTE:{pid}"));
            }
            fn send_sigterm(&self, pid: u32) -> bool {
                self.events.borrow_mut().push(format!("TERM:{pid}"));
                *self.sigterms_seen.borrow_mut() += 1;
                self.sigterm_result
            }
            fn send_sigkill(&self, pid: u32) -> bool {
                self.events.borrow_mut().push(format!("KILL:{pid}"));
                true
            }
            fn sleep_step(&self, _duration: Duration) {
                *self.sleeps_seen.borrow_mut() += 1;
            }
            fn should_abort(&self) -> bool {
                if let Some(n) = self.abort_after_sigterms {
                    if *self.sigterms_seen.borrow() >= n {
                        return true;
                    }
                }
                self.abort_on_post_kill_sleep && *self.sleeps_seen.borrow() >= 1
            }
        }

        let make_row = |pid| PsRow {
            uid: 501,
            pid,
            ppid: 1,
            command: "/Applications/Freenet.app/Contents/MacOS/freenet-bin network".to_string(),
        };
        let make_info = |lstart: Option<&str>| PsProcessInfo {
            uid: 501,
            ppid: 1,
            stat: "S".to_string(),
            comm: "/Applications/Freenet.app/Contents/MacOS/freenet-bin".to_string(),
            command: "/Applications/Freenet.app/Contents/MacOS/freenet-bin network".to_string(),
            lstart: lstart.map(str::to_string),
        };

        // (a) Abort between candidates: 2nd candidate must never receive SIGTERM.
        let ops_a = BranchMockOps {
            rows: vec![make_row(3001), make_row(3002)],
            infos: RefCell::new(HashMap::from([
                (3001, Some(make_info(Some("Mon Dec 21 12:00:00 2026")))),
                (3002, Some(make_info(Some("Mon Dec 21 12:00:00 2026")))),
            ])),
            sigterm_result: true,
            abort_after_sigterms: Some(1),
            abort_on_post_kill_sleep: false,
            sigterms_seen: RefCell::new(0),
            sleeps_seen: RefCell::new(0),
            events: RefCell::new(Vec::new()),
        };
        let sum_a = reap_orphan_freenet_processes_with_ops(
            &ops_a,
            501,
            999,
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_millis(200),
        );
        assert_eq!(
            sum_a,
            ReapSummary {
                launchd_query_failed: false,
                signaled: 1,
                escalated: 0,
                aborted: true
            }
        );
        assert_eq!(*ops_a.events.borrow(), vec!["NOTE:3001", "TERM:3001"]);

        // (b) Abort during post-SIGKILL wait with zero grace: escalated=1, aborted=true.
        let ops_b = BranchMockOps {
            rows: vec![make_row(3003)],
            infos: RefCell::new(HashMap::from([(
                3003,
                Some(make_info(Some("Mon Dec 21 12:00:00 2026"))),
            )])),
            sigterm_result: true,
            abort_after_sigterms: None,
            abort_on_post_kill_sleep: true,
            sigterms_seen: RefCell::new(0),
            sleeps_seen: RefCell::new(0),
            events: RefCell::new(Vec::new()),
        };
        let sum_b = reap_orphan_freenet_processes_with_ops(
            &ops_b,
            501,
            999,
            Duration::ZERO,
            Duration::from_secs(2),
            Duration::from_millis(200),
        );
        assert_eq!(
            sum_b,
            ReapSummary {
                launchd_query_failed: false,
                signaled: 1,
                escalated: 1,
                aborted: true
            }
        );
        assert_eq!(*ops_b.sleeps_seen.borrow(), 1);
        assert_eq!(
            *ops_b.events.borrow(),
            vec!["NOTE:3003", "TERM:3003", "KILL:3003"]
        );

        // (c) send_sigterm returns false -> not counted as signaled, no SIGKILL.
        let ops_c = BranchMockOps {
            rows: vec![make_row(3004)],
            infos: RefCell::new(HashMap::from([(
                3004,
                Some(make_info(Some("Mon Dec 21 12:00:00 2026"))),
            )])),
            sigterm_result: false,
            abort_after_sigterms: None,
            abort_on_post_kill_sleep: false,
            sigterms_seen: RefCell::new(0),
            sleeps_seen: RefCell::new(0),
            events: RefCell::new(Vec::new()),
        };
        let sum_c = reap_orphan_freenet_processes_with_ops(
            &ops_c,
            501,
            999,
            Duration::ZERO,
            Duration::ZERO,
            Duration::from_millis(200),
        );
        assert_eq!(sum_c, ReapSummary::default());
        assert_eq!(*ops_c.events.borrow(), vec!["NOTE:3004", "TERM:3004"]);

        // (d) Missing initial lstart (`None`) -> fail safe: SIGTERM sent, SIGKILL skipped.
        let ops_d = BranchMockOps {
            rows: vec![make_row(3005)],
            infos: RefCell::new(HashMap::from([(3005, Some(make_info(None)))])),
            sigterm_result: true,
            abort_after_sigterms: None,
            abort_on_post_kill_sleep: false,
            sigterms_seen: RefCell::new(0),
            sleeps_seen: RefCell::new(0),
            events: RefCell::new(Vec::new()),
        };
        let sum_d = reap_orphan_freenet_processes_with_ops(
            &ops_d,
            501,
            999,
            Duration::ZERO,
            Duration::ZERO,
            Duration::from_millis(200),
        );
        assert_eq!(
            sum_d,
            ReapSummary {
                launchd_query_failed: false,
                signaled: 1,
                escalated: 0,
                aborted: false
            }
        );
        assert_eq!(*ops_d.events.borrow(), vec!["NOTE:3005", "TERM:3005"]);
    }

    // Real-OS integration check for the `ps` invocations used by
    // `UnixOrphanReapOps`: verifies the exact CLI flags work against this
    // platform's `ps` binary (Linux procps and macOS BSD ps) and parse the
    // current test process cleanly.
    #[test]
    #[cfg(unix)]
    fn unix_orphan_reaper_real_ps_queries_parse_current_process_6097() {
        let tmp = tempfile::tempdir().unwrap();
        let never = || false;
        let ops = UnixOrphanReapOps::new(tmp.path(), &never);
        let my_pid = std::process::id();
        // SAFETY: `libc::getuid` is always safe and returns the current real UID.
        let my_uid = unsafe { libc::getuid() };

        let rows = ops
            .list_processes()
            .expect("real `ps -A -ww -o uid= -o pid= -o ppid= -o command=` must succeed");
        let me = rows
            .iter()
            .find(|r| r.pid == my_pid)
            .expect("current test PID must appear in real ps table");
        assert_eq!(me.uid, my_uid);
        assert!(!me.command.is_empty());

        let info = ops
            .inspect_pid_ps(my_pid)
            .expect("real `ps -ww -o ... -p <self>` must succeed and parse");
        assert_eq!(info.uid, my_uid);
        assert!(!info.stat.is_empty());
        assert!(!info.comm.is_empty());
        assert!(!info.command.is_empty());
        assert!(
            info.lstart.as_deref().is_some_and(|s| !s.is_empty()),
            "real `ps -o lstart=` must yield a non-empty timestamp for PID reuse checks"
        );
        // Also exercise the full `OrphanReapOps::inspect_pid` path (including
        // the Linux `/proc/<pid>/environ` and `/proc/<pid>/cgroup` guard).
        let has_custom_env = ["WS_API_PORT", "CONFIG_DIR", "DATA_DIR"]
            .iter()
            .any(|k| std::env::var(k).is_ok_and(|v| !v.is_empty()));
        let guarded = ops.inspect_pid(my_pid);
        if has_custom_env {
            #[cfg(target_os = "linux")]
            assert!(
                guarded.is_none(),
                "current process with custom env var must be protected on Linux"
            );
        } else {
            let guarded_info = guarded.expect(
                "full inspect_pid on current test process (same cgroup, no custom env) must succeed",
            );
            assert_eq!(guarded_info.uid, my_uid);
        }
    }

    // Behavioral regression for real OS signal escalation (#3967, #6097): a real
    // Unix child that traps and ignores SIGTERM must be force-killed with
    // SIGKILL via `reap_orphan_freenet_processes_with_ops` + `send_unix_signal`,
    // while a child that exits cleanly on SIGTERM must not be escalated.
    // Intentionally scoped to `self.child_pid` (instead of scanning the host
    // process table) so running tests never signals a developer's own nodes.
    #[cfg(unix)]
    struct RealChildReapOps {
        child_pid: u32,
        self_uid: u32,
    }

    #[cfg(unix)]
    impl OrphanReapOps for RealChildReapOps {
        fn list_processes(&self) -> Option<Vec<PsRow>> {
            Some(vec![PsRow {
                uid: self.self_uid,
                pid: self.child_pid,
                ppid: 1,
                command: "/Applications/Freenet.app/Contents/MacOS/freenet-bin network".into(),
            }])
        }
        fn inspect_pid(&self, pid: u32) -> Option<PsProcessInfo> {
            if pid != self.child_pid {
                return None;
            }
            let pid_str = pid.to_string();
            let lstart = std::process::Command::new("ps")
                .env("LC_ALL", "C")
                .args(["-o", "lstart=", "-p", &pid_str])
                .output()
                .ok()
                .filter(|o| o.status.success())
                .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
                .filter(|s| !s.is_empty());
            let output = std::process::Command::new("ps")
                .args(["-o", "stat=", "-p", &pid_str])
                .output()
                .ok()?;
            if !output.status.success() {
                return None;
            }
            let stat = String::from_utf8_lossy(&output.stdout).trim().to_string();
            if stat.is_empty() {
                return None;
            }
            Some(PsProcessInfo {
                uid: self.self_uid,
                ppid: 1,
                stat,
                comm: "/Applications/Freenet.app/Contents/MacOS/freenet-bin".into(),
                command: "/Applications/Freenet.app/Contents/MacOS/freenet-bin network".into(),
                lstart,
            })
        }
        fn send_sigterm(&self, pid: u32) -> bool {
            send_unix_signal(pid, libc::SIGTERM)
        }
        fn send_sigkill(&self, pid: u32) -> bool {
            send_unix_signal(pid, libc::SIGKILL)
        }
        fn record_deliberate_stop(&self, _pid: u32) {}
        fn sleep_step(&self, duration: std::time::Duration) {
            std::thread::sleep(duration);
        }
        fn should_abort(&self) -> bool {
            false
        }
    }

    #[test]
    #[cfg(unix)]
    fn orphan_reaper_force_kills_real_sigterm_ignorer_6097() {
        use std::os::unix::process::ExitStatusExt;
        use std::time::{Duration, Instant};

        let tmp = tempfile::tempdir().unwrap();
        let ready = tmp.path().join("ready");

        // SAFETY: `libc::getuid` is always safe and returns the current real UID.
        let self_uid = unsafe { libc::getuid() };
        // Use a ready-file handshake so the SIGTERM trap is guaranteed installed
        // before signaling, and loop with short sleeps so no background `sleep`
        // grandchild outlives the killed shell.
        let mut child = std::process::Command::new("sh")
            .arg("-c")
            .arg(format!(
                "trap '' TERM; : > '{}'; i=0; while [ $i -lt 300 ]; do sleep 0.1; i=$((i+1)); done",
                ready.display()
            ))
            .spawn()
            .expect("spawn sigterm-ignoring child");
        let child_pid = child.id();

        let deadline = Instant::now() + Duration::from_secs(5);
        while !ready.exists() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(
            ready.exists(),
            "child did not reach ready handshake in time"
        );

        let ops = RealChildReapOps {
            child_pid,
            self_uid,
        };
        let summary = reap_orphan_freenet_processes_with_ops(
            &ops,
            self_uid,
            std::process::id(),
            Duration::from_secs(1),
            Duration::from_secs(2),
            Duration::from_millis(100),
        );
        let status = child.wait().expect("reap test child");

        assert_eq!(summary.signaled, 1);
        assert_eq!(
            summary.escalated, 1,
            "SIGTERM-ignoring child must be escalated to SIGKILL"
        );
        assert!(!summary.aborted);
        assert_eq!(
            status.signal(),
            Some(libc::SIGKILL),
            "child must have been terminated by SIGKILL"
        );
    }

    #[test]
    #[cfg(unix)]
    fn orphan_reaper_no_escalation_for_real_graceful_exit_6097() {
        use std::os::unix::process::ExitStatusExt;
        use std::time::{Duration, Instant};

        let tmp = tempfile::tempdir().unwrap();
        let ready = tmp.path().join("ready");

        // SAFETY: `libc::getuid` is always safe and returns the current real UID.
        let self_uid = unsafe { libc::getuid() };
        // `exec sleep 60` replaces the shell so SIGTERM terminates the process
        // directly without leaving an orphaned sleep grandchild.
        let mut child = std::process::Command::new("sh")
            .arg("-c")
            .arg(format!(": > '{}'; exec sleep 60", ready.display()))
            .spawn()
            .expect("spawn graceful child");
        let child_pid = child.id();

        let deadline = Instant::now() + Duration::from_secs(5);
        while !ready.exists() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(
            ready.exists(),
            "child did not reach ready handshake in time"
        );

        // Negative real-OS comm guard check: `UnixOrphanReapOps::inspect_pid_ps`
        // on our real `sleep` child must report a non-freenet `comm` so
        // `is_freenet_comm` and `is_verified_live_orphan` reject it on real OS `ps`.
        let real_ops = purge::UnixOrphanReapOps::new(tmp.path(), &|| false);
        let real_info = real_ops
            .inspect_pid_ps(child_pid)
            .expect("real `ps` must inspect live test child");
        assert!(
            !is_freenet_comm(&real_info.comm),
            "real child comm {:?} must not match freenet/freenet-bin",
            real_info.comm
        );
        assert!(!is_verified_live_orphan(&real_info, self_uid));

        let ops = RealChildReapOps {
            child_pid,
            self_uid,
        };
        let summary = reap_orphan_freenet_processes_with_ops(
            &ops,
            self_uid,
            std::process::id(),
            Duration::from_secs(5),
            Duration::from_secs(1),
            Duration::from_millis(100),
        );
        let status = child.wait().expect("reap test child");

        assert_eq!(summary.signaled, 1);
        assert_eq!(
            summary.escalated, 0,
            "graceful child must exit on SIGTERM without SIGKILL escalation"
        );
        assert!(!summary.aborted);
        assert_eq!(
            status.signal(),
            Some(libc::SIGTERM),
            "child must have exited from SIGTERM, not SIGKILL"
        );
    }

    #[test]
    fn tray_quit_requested_treats_disconnect_as_false_and_preserves_other_actions_6097() {
        use super::super::tray::TrayAction;
        use std::cell::RefCell;
        use std::collections::VecDeque;

        // Disconnected channel (tray failed to initialize -> headless wrapper)
        // must NOT be treated as Quit.
        let (tx, rx) = std::sync::mpsc::channel::<TrayAction>();
        drop(tx);
        let pending = RefCell::new(VecDeque::new());
        assert!(
            !wrapper::tray_quit_requested((&rx, &pending)),
            "disconnected tray channel must return false so headless wrapper keeps running"
        );

        // Non-Quit actions must be preserved in FIFO order while polling for Quit.
        let (tx, rx) = std::sync::mpsc::channel::<TrayAction>();
        let pending = RefCell::new(VecDeque::new());
        tx.send(TrayAction::ViewLogs).unwrap();
        tx.send(TrayAction::Stop).unwrap();
        assert!(!wrapper::tray_quit_requested((&rx, &pending)));
        assert!(matches!(
            wrapper::next_tray_action(&rx, &pending),
            Some(TrayAction::ViewLogs)
        ));
        assert!(matches!(
            wrapper::next_tray_action(&rx, &pending),
            Some(TrayAction::Stop)
        ));
        assert!(wrapper::next_tray_action(&rx, &pending).is_none());

        // Quit must be detected immediately even after other queued actions.
        tx.send(TrayAction::ViewLogs).unwrap();
        tx.send(TrayAction::Quit).unwrap();
        assert!(wrapper::tray_quit_requested((&rx, &pending)));
    }

    #[test]
    fn drain_pre_spawn_tray_actions_honors_stop_order_and_drops_stale_restart_6097() {
        use super::super::tray::TrayAction;
        use std::collections::VecDeque;
        use wrapper::{PreSpawnTrayOutcome, PreSpawnTrayPlan, drain_pre_spawn_tray_actions};

        // [Quit] -> immediate Quit
        let mut q = VecDeque::from([TrayAction::Quit]);
        assert_eq!(
            drain_pre_spawn_tray_actions(&mut q),
            PreSpawnTrayPlan {
                outcome: PreSpawnTrayOutcome::Quit,
                open_logs: false
            }
        );

        // [Stop] -> stays stopped, no spawn
        let mut q = VecDeque::from([TrayAction::Stop]);
        assert_eq!(
            drain_pre_spawn_tray_actions(&mut q),
            PreSpawnTrayPlan {
                outcome: PreSpawnTrayOutcome::Stop,
                open_logs: false
            }
        );
        assert!(q.is_empty());

        // [Start, Stop] -> user's last click was Stop; Start must NOT remain
        // buffered to wake wait_while_stopped back up!
        let mut q = VecDeque::from([TrayAction::Start, TrayAction::Stop]);
        assert_eq!(
            drain_pre_spawn_tray_actions(&mut q),
            PreSpawnTrayPlan {
                outcome: PreSpawnTrayOutcome::Stop,
                open_logs: false
            }
        );
        assert!(q.is_empty());

        // [Restart, Stop] -> stays stopped, Restart dropped
        let mut q = VecDeque::from([TrayAction::Restart, TrayAction::Stop]);
        assert_eq!(
            drain_pre_spawn_tray_actions(&mut q),
            PreSpawnTrayPlan {
                outcome: PreSpawnTrayOutcome::Stop,
                open_logs: false
            }
        );
        assert!(q.is_empty());

        // [Stop, Start] -> proceeds to spawn, Stop superseded
        let mut q = VecDeque::from([TrayAction::Stop, TrayAction::Start]);
        assert_eq!(
            drain_pre_spawn_tray_actions(&mut q),
            PreSpawnTrayPlan {
                outcome: PreSpawnTrayOutcome::Proceed,
                open_logs: false
            }
        );
        assert!(q.is_empty());

        // [Restart] -> proceeds to spawn without leaving Restart queued to
        // SIGKILL the freshly spawned node
        let mut q = VecDeque::from([TrayAction::Restart]);
        assert_eq!(
            drain_pre_spawn_tray_actions(&mut q),
            PreSpawnTrayPlan {
                outcome: PreSpawnTrayOutcome::Proceed,
                open_logs: false
            }
        );
        assert!(q.is_empty());

        // [ViewLogs, CheckUpdate] -> ViewLogs flagged, CheckUpdate preserved
        let mut q = VecDeque::from([TrayAction::ViewLogs, TrayAction::CheckUpdate]);
        assert_eq!(
            drain_pre_spawn_tray_actions(&mut q),
            PreSpawnTrayPlan {
                outcome: PreSpawnTrayOutcome::Proceed,
                open_logs: true
            }
        );
        assert_eq!(q.len(), 1);
        assert!(matches!(q.pop_front(), Some(TrayAction::CheckUpdate)));

        // [OpenDashboard, Stop] -> Stop clears OpenDashboard so browser does
        // not open for a stopped node
        let mut q = VecDeque::from([TrayAction::OpenDashboard, TrayAction::Stop]);
        assert_eq!(
            drain_pre_spawn_tray_actions(&mut q),
            PreSpawnTrayPlan {
                outcome: PreSpawnTrayOutcome::Stop,
                open_logs: false
            }
        );
        assert!(q.is_empty());

        // [OpenDashboard] -> preserved in pending to open after node spawns
        let mut q = VecDeque::from([TrayAction::OpenDashboard]);
        assert_eq!(
            drain_pre_spawn_tray_actions(&mut q),
            PreSpawnTrayPlan {
                outcome: PreSpawnTrayOutcome::Proceed,
                open_logs: false
            }
        );
        assert_eq!(q.len(), 1);
        assert!(matches!(q.pop_front(), Some(TrayAction::OpenDashboard)));
    }

    #[test]
    fn service_command_needs_config_paths_matches_variants() {
        assert!(
            !ServiceCommand::Install {
                system: true,
                no_linger: false,
            }
            .needs_config_paths()
        );
        assert!(
            !ServiceCommand::Uninstall {
                system: true,
                purge: false,
                keep_data: true,
            }
            .needs_config_paths()
        );
        assert!(!ServiceCommand::Start { system: false }.needs_config_paths());
        assert!(!ServiceCommand::Stop { system: false }.needs_config_paths());
        assert!(!ServiceCommand::Restart { system: false }.needs_config_paths());
        assert!(!ServiceCommand::Doctor { system: true }.needs_config_paths());
        assert!(!ServiceCommand::Logs { err: false }.needs_config_paths());
        assert!(!ServiceCommand::RunWrapper.needs_config_paths());

        assert!(ServiceCommand::Status { system: false }.needs_config_paths());
        assert!(ServiceCommand::Disable { system: false }.needs_config_paths());
        assert!(ServiceCommand::Enable { system: false }.needs_config_paths());
    }

    #[test]
    fn sleep_interruptible_aborts_on_quit_and_preserves_other_actions_6097() {
        use super::super::tray::TrayAction;
        use std::cell::RefCell;
        use std::collections::VecDeque;
        use std::time::{Duration, Instant};

        let (tx, rx) = std::sync::mpsc::channel();
        let pending = RefCell::new(VecDeque::new());
        tx.send(TrayAction::Stop).unwrap();
        tx.send(TrayAction::Quit).unwrap();

        let start = Instant::now();
        let continued = wrapper::sleep_interruptible(Duration::from_secs(5), Some((&rx, &pending)));
        assert!(!continued, "Quit must interrupt sleep_interruptible");
        assert!(
            start.elapsed() < Duration::from_millis(500),
            "Quit must abort immediately instead of sleeping 5s"
        );
        assert!(matches!(pending.borrow().front(), Some(TrayAction::Stop)));

        // Non-Quit actions alone do not abort, and stay buffered.
        let (tx2, rx2) = std::sync::mpsc::channel();
        let pending2 = RefCell::new(VecDeque::new());
        tx2.send(TrayAction::ViewLogs).unwrap();
        assert!(wrapper::sleep_interruptible(
            Duration::from_millis(20),
            Some((&rx2, &pending2))
        ));
        assert!(matches!(
            pending2.borrow().front(),
            Some(TrayAction::ViewLogs)
        ));
    }

    #[test]
    fn orphan_reaper_transient_ps_error_does_not_drop_live_victim_6097() {
        use std::cell::RefCell;
        use std::time::Duration;

        struct GlitchyPollOps {
            polls: RefCell<usize>,
            events: RefCell<Vec<String>>,
        }

        impl OrphanReapOps for GlitchyPollOps {
            fn list_processes(&self) -> Option<Vec<PsRow>> {
                Some(vec![PsRow {
                    uid: 501,
                    pid: 4001,
                    ppid: 1,
                    command: "/Applications/Freenet.app/Contents/MacOS/freenet-bin network".into(),
                }])
            }
            fn inspect_pid(&self, pid: u32) -> Option<PsProcessInfo> {
                if pid != 4001 {
                    return None;
                }
                Some(PsProcessInfo {
                    uid: 501,
                    ppid: 1,
                    stat: "S".into(),
                    comm: "/Applications/Freenet.app/Contents/MacOS/freenet-bin".into(),
                    command: "/Applications/Freenet.app/Contents/MacOS/freenet-bin network".into(),
                    lstart: Some("Mon Dec 21 12:00:00 2026".into()),
                })
            }
            fn poll_pid(&self, pid: u32) -> PidPollStatus {
                let mut n = self.polls.borrow_mut();
                *n += 1;
                if *n == 1 {
                    // First poll hits transient ps failure; must NOT count as Gone!
                    PidPollStatus::TransientError
                } else {
                    match self.inspect_pid(pid) {
                        Some(info) => PidPollStatus::Alive(info),
                        None => PidPollStatus::Gone,
                    }
                }
            }
            fn send_sigterm(&self, pid: u32) -> bool {
                self.events.borrow_mut().push(format!("TERM:{pid}"));
                true
            }
            fn send_sigkill(&self, pid: u32) -> bool {
                self.events.borrow_mut().push(format!("KILL:{pid}"));
                true
            }
            fn record_deliberate_stop(&self, pid: u32) {
                self.events.borrow_mut().push(format!("NOTE:{pid}"));
            }
            fn sleep_step(&self, _duration: Duration) {}
            fn should_abort(&self) -> bool {
                false
            }
        }

        let ops = GlitchyPollOps {
            polls: RefCell::new(0),
            events: RefCell::new(Vec::new()),
        };
        let summary = reap_orphan_freenet_processes_with_ops(
            &ops,
            501,
            999,
            Duration::from_millis(400),
            Duration::ZERO,
            Duration::from_millis(200),
        );
        assert_eq!(
            summary,
            ReapSummary {
                launchd_query_failed: false,
                signaled: 1,
                escalated: 1,
                aborted: false,
            }
        );
        assert_eq!(
            *ops.events.borrow(),
            vec!["NOTE:4001", "TERM:4001", "KILL:4001"]
        );
    }

    #[test]
    #[cfg(unix)]
    fn query_systemd_unit_main_pid_with_enforces_timeout_and_parses_output_6097() {
        use std::os::unix::fs::PermissionsExt;
        use std::time::{Duration, Instant};

        let tmp = tempfile::tempdir().unwrap();
        let write_script = |name: &str, body: &str| {
            let path = tmp.path().join(name);
            std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
            let mut perms = std::fs::metadata(&path).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&path, perms).unwrap();
            // Another test's fork can briefly hold the file open for writing,
            // and it cannot be executed until then.
            for _ in 0..100 {
                let mut command = std::process::Command::new(&path);
                match command.stdout(std::process::Stdio::null()).spawn() {
                    Err(e) if e.raw_os_error() == Some(libc::ETXTBSY) => {
                        std::thread::sleep(Duration::from_millis(20))
                    }
                    Err(e) => panic!("cannot run {}: {e}", path.display()),
                    Ok(mut child) => {
                        child.kill().unwrap();
                        child.wait().unwrap();
                        break;
                    }
                }
            }
            path
        };

        let ok_script = write_script("ok.sh", "echo MainPID=42");
        assert_eq!(
            query_systemd_unit_main_pid_with(
                ok_script.as_os_str(),
                "freenet.service",
                Duration::from_secs(2)
            ),
            Ok(Some(42))
        );

        let fail_script = write_script("fail.sh", "exit 1");
        assert_eq!(
            query_systemd_unit_main_pid_with(
                fail_script.as_os_str(),
                "freenet.service",
                Duration::from_secs(2)
            ),
            Err(())
        );

        let hang_script = write_script("hang.sh", "exec sleep 10");
        let start = Instant::now();
        assert_eq!(
            query_systemd_unit_main_pid_with(
                hang_script.as_os_str(),
                "freenet.service",
                Duration::from_millis(150)
            ),
            Err(())
        );
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "wedged systemctl query must be killed at timeout, took {:?}",
            start.elapsed()
        );
    }

    #[test]
    fn unix_orphan_reapers_do_not_use_broad_pkill_f_6097() {
        let strip_comments = |s: &str| -> String {
            s.lines()
                .map(|line| line.split_once("//").map_or(line, |(code, _)| code))
                .collect::<Vec<_>>()
                .join("\n")
        };
        let wrapper = include_str!("service/wrapper.rs");
        let purge = include_str!("service/purge.rs");
        assert!(
            !strip_comments(wrapper).contains("pkill"),
            "wrapper.rs must delegate Unix reaping to shared orphan reaper, not pkill (#6097)"
        );
        assert!(
            !strip_comments(purge).contains("pkill"),
            "purge.rs must use verified ps + libc::kill orphan reaping, not pkill (#6097)"
        );
    }

    /// #6877 three-generation transition for the in-process wrapper (Windows
    /// service wrapper and macOS DMG app-bundle wrapper):
    /// `v0.2.178` (committed known-good) -> `v0.2.179` (under active probation
    /// at `crash_count == 2`, hitting an "already in use" port-conflict loop) ->
    /// `v0.2.180` (installed on the 12th exit / `consecutive_failures == 3` via
    /// `PostStopEnv::SupervisedNoCrash`, testing both direct binary install exit 0
    /// and macOS DMG staged-bundle exit 44).
    #[test]
    #[cfg(unix)]
    fn in_process_wrapper_three_generation_port_conflict_recovery_preserves_probation() {
        use crate::commands::rollback;
        use crate::commands::update::{EXIT_CODE_BUNDLE_UPDATE_STAGED, classify_update_subprocess};
        use std::os::unix::fs::PermissionsExt;

        for (install_exit_code, expected_next) in [
            (0, CrashLoopUpdateNext::RestartWrapper),
            (
                EXIT_CODE_BUNDLE_UPDATE_STAGED,
                CrashLoopUpdateNext::ExitForBundleUpdater,
            ),
        ] {
            let tmp = tempfile::tempdir().unwrap();
            let state_dir = tmp.path().join("state");
            let log_dir = tmp.path().join("logs");
            std::fs::create_dir_all(&state_dir).unwrap();
            std::fs::create_dir_all(&log_dir).unwrap();

            let v178_src = tmp.path().join("freenet-v0.2.178");
            std::fs::write(&v178_src, b"#!/bin/sh\necho v0.2.178\n").unwrap();
            let exe = tmp.path().join("freenet");
            let env_capture = tmp.path().join("captured-env");
            let post_var = rollback::POST_STOP_EXIT_CODE_ENV_VAR;

            // v0.2.179 updater script: records whether FREENET_POST_STOP_EXIT_CODE
            // is present in the environment and its exact value, replaces the
            // binary on disk with v0.2.180 when exit_code == 0, and exits with
            // install_exit_code (0 for Windows/CLI binary replace, 44 for macOS DMG).
            let script = format!(
                "#!/bin/sh\n\
                 if [ \"$1\" != update ] || [ \"$2\" != --quiet ]; then\n\
                     exit 99\n\
                 fi\n\
                 if [ \"${{{post_var}+present}}\" = present ]; then\n\
                     printf 'present=1:val=%s' \"${{{post_var}}}\" > '{}'\n\
                 else\n\
                     printf 'present=0' > '{}'\n\
                 fi\n\
                 if [ {install_exit_code} -eq 0 ]; then\n\
                     printf '#!/bin/sh\\necho v0.2.180\\n' > \"$0.new\"\n\
                     chmod +x \"$0.new\"\n\
                     mv \"$0.new\" \"$0\"\n\
                 fi\n\
                 exit {install_exit_code}\n",
                env_capture.display(),
                env_capture.display(),
            );
            std::fs::write(&exe, script).unwrap();
            std::fs::set_permissions(&exe, std::fs::Permissions::from_mode(0o755)).unwrap();

            // Arm v0.2.179 under active probation over v0.2.178 with 2 crashes.
            let (meta_178, prev_178) =
                rollback::prepare_known_good_for_install_at(&state_dir, "0.2.178", &v178_src)
                    .unwrap();
            rollback::begin_probation_at(&state_dir, "0.2.179", &prev_178, &exe, &meta_178)
                .unwrap();
            let _ = rollback::handle_post_stop_at(&state_dir, "1", "0.2.179", None);
            let _ = rollback::handle_post_stop_at(&state_dir, "1", "0.2.179", None);
            assert_eq!(
                rollback::read_unexpired_probation_at(&state_dir)
                    .unwrap()
                    .crash_count,
                2
            );

            // Drive WrapperState through 12 "already in use" port-conflict exits
            // (each consecutive_failures step takes 3 KillAndRetry attempts + 1 BackoffAndRelaunch).
            let mut state = WrapperState::new();
            let mut due_env = None;
            for run_idx in 1..=12 {
                let probation_active = rollback::read_unexpired_probation_at(&state_dir).is_some();
                assert!(probation_active);
                assert!(
                    !is_probation_crash(1, true, probation_active),
                    "run {run_idx}: port conflict must never be treated as a probation crash"
                );
                let action = next_wrapper_action(&mut state, 1, true, None, false);
                if state.stuck_just_crossed {
                    write_stuck_status_file(
                        &log_dir,
                        &StuckWrapperStatus::new(1, true, state.identical_failure_streak),
                    );
                }
                if matches!(action, WrapperAction::BackoffAndRelaunch { .. }) {
                    let wanted = crash_update_wanted(
                        1,
                        true,
                        is_probation_crash(1, true, probation_active),
                        state.consecutive_failures,
                    );
                    if run_idx < 12 {
                        assert_eq!(
                            wanted, None,
                            "no update check before consecutive_failures == 3"
                        );
                    } else {
                        due_env = wanted;
                    }
                }
            }

            assert_eq!(state.consecutive_failures, 3);
            assert_eq!(due_env, Some(wrapper::PostStopEnv::SupervisedNoCrash));
            assert!(
                log_dir.join(STUCK_STATUS_FILE_NAME).exists(),
                "stuck_status.json must be active before the periodic update rescues the loop"
            );

            // Spawn the real bounded update command (retrying ETXTBSY under parallel test forks).
            let mut tries = 0;
            let bounded = loop {
                let started = std::time::Instant::now();
                let res = spawn_update_command_until(&exe, &log_dir, due_env.unwrap(), || {
                    started.elapsed() > std::time::Duration::from_secs(30)
                });
                match &res {
                    BoundedUpdate::Finished(Err(e))
                        if e.raw_os_error() == Some(libc::ETXTBSY) && tries < 50 =>
                    {
                        tries += 1;
                        std::thread::sleep(std::time::Duration::from_millis(20));
                    }
                    BoundedUpdate::Finished(_) | BoundedUpdate::Stopped { .. } => break res,
                }
            };

            let status = match bounded {
                BoundedUpdate::Finished(res) => res,
                BoundedUpdate::Stopped { .. } => panic!("update script timed out"),
            };
            let captured = std::fs::read_to_string(&env_capture).unwrap();
            assert_eq!(
                captured, "present=1:val=",
                "in-process wrapper must pass empty FREENET_POST_STOP_EXIT_CODE on port-conflict update check"
            );
            let outcome = classify_update_subprocess(&status);
            assert_eq!(crash_loop_update_next(Some(outcome)), expected_next);

            // Causally feed the exact FREENET_POST_STOP_EXIT_CODE captured from
            // the spawned updater subprocess into rollback::post_stop_status_from
            // + handle_post_stop_at: had the wrapper passed "1", this call would
            // trigger 3/3 rollback to v0.2.178 and wipe out active probation.
            let captured_val = captured
                .strip_prefix("present=1:val=")
                .expect("FREENET_POST_STOP_EXIT_CODE must be present");
            if let Some(code) = rollback::post_stop_status_from(Some(captured_val)) {
                let _ = rollback::handle_post_stop_at(&state_dir, &code, "0.2.179", None);
            }
            let active =
                rollback::read_unexpired_probation_at(&state_dir).expect("probation preserved");
            assert_eq!(active.crash_count, 2);

            // Probation remained at crash_count == 2, so chained install to v0.2.180
            // preserves committed v0.2.178 as previous_version.
            let (meta_180, prev_180) =
                rollback::prepare_known_good_for_install_at(&state_dir, "0.2.179", &exe).unwrap();
            assert_eq!(prev_180, "0.2.178");
            rollback::begin_probation_at(&state_dir, "0.2.180", &prev_180, &exe, &meta_180)
                .unwrap();
        }
    }

    // ── #5228 wrapper SIGTERM/SIGINT vs unexpected child exit 0 tests ──

    #[test]
    fn test_wrapper_unexpected_exit_0_backs_off_and_relaunches() {
        let mut state = WrapperState::new();
        let expected_backoffs = [10u64, 20, 40, 80, 160, 300, 300];
        for (idx, expected_secs) in expected_backoffs.iter().enumerate() {
            let action = next_wrapper_action(&mut state, 0, false, None, false);
            assert_eq!(
                action,
                WrapperAction::BackoffAndRelaunch {
                    secs: *expected_secs
                },
                "unexpected child exit 0 #{idx} must back off and relaunch"
            );
            assert_eq!(state.consecutive_failures, (idx + 1) as u32);
            assert_eq!(state.identical_failure_streak, 0);
            assert!(state.last_failure_signature.is_none());
            assert!(
                !is_probation_crash(0, false, true),
                "unexpected child exit 0 must never trigger probation rollback"
            );
            assert_eq!(
                crash_update_wanted(0, false, false, state.consecutive_failures),
                None,
                "unexpected child exit 0 must never trigger crash-loop update"
            );
        }

        // Advance to the give-up cap so a tight external SIGTERM loop cannot spin forever.
        while state.consecutive_failures < WRAPPER_MAX_CONSECUTIVE_FAILURES {
            let action = next_wrapper_action(&mut state, 0, false, None, false);
            assert_eq!(
                action,
                WrapperAction::BackoffAndRelaunch {
                    secs: WRAPPER_MAX_BACKOFF_SECS
                }
            );
            assert_eq!(
                crash_update_wanted(0, false, false, state.consecutive_failures),
                None
            );
        }
        assert_eq!(state.consecutive_failures, WRAPPER_MAX_CONSECUTIVE_FAILURES);

        // Even if stderr happened to contain "already in use", exit 0 must never
        // trigger KillAndRetry.
        let mut pc_state = WrapperState::new();
        let action = next_wrapper_action(&mut pc_state, 0, true, None, false);
        assert_eq!(
            action,
            WrapperAction::BackoffAndRelaunch {
                secs: WRAPPER_INITIAL_BACKOFF_SECS
            }
        );
        assert_eq!(pc_state.port_conflict_kills, 0);
    }

    #[test]
    fn test_wrapper_terminating_exits_for_any_exit_code() {
        for exit_code in [
            0,
            1,
            WRAPPER_EXIT_UPDATE_NEEDED,
            WRAPPER_EXIT_ALREADY_RUNNING,
            WRAPPER_EXIT_PORT_IN_USE,
            101,
        ] {
            for is_port_conflict in [false, true] {
                let mut state = WrapperState::new();
                next_wrapper_action(&mut state, 1, false, None, false);
                assert_eq!(state.identical_failure_streak, 1);

                let action =
                    next_wrapper_action(&mut state, exit_code, is_port_conflict, None, true);
                assert_eq!(
                    action,
                    WrapperAction::Exit,
                    "wrapper_terminating=true must Exit for exit_code={exit_code}, is_port_conflict={is_port_conflict}"
                );
                assert_eq!(state.identical_failure_streak, 0);
                assert!(state.last_failure_signature.is_none());
            }
        }
    }

    #[test]
    fn test_wrapper_unexpected_exit_0_after_healthy_run_resets_backoff() {
        let mut state = WrapperState::new();
        for _ in 0..3 {
            assert!(matches!(
                next_wrapper_action(&mut state, 0, false, None, false),
                WrapperAction::BackoffAndRelaunch { .. }
            ));
        }
        assert_eq!(state.consecutive_failures, 3);
        assert_eq!(state.backoff_secs, 80);

        note_child_runtime(&mut state, WRAPPER_MIN_HEALTHY_RUNTIME_SECS);
        assert_eq!(state.consecutive_failures, 0);
        assert_eq!(state.backoff_secs, WRAPPER_INITIAL_BACKOFF_SECS);

        let action = next_wrapper_action(&mut state, 0, false, None, false);
        assert_eq!(
            action,
            WrapperAction::BackoffAndRelaunch {
                secs: WRAPPER_INITIAL_BACKOFF_SECS
            }
        );
    }

    #[test]
    fn test_sleep_with_jitter_interruptible_wakes_on_shutdown_flag() {
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };
        use std::time::{Duration, Instant};

        let flag = Arc::new(AtomicBool::new(false));
        let flag_bg = Arc::clone(&flag);
        let handle = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(120));
            flag_bg.store(true, Ordering::Release);
        });

        let started = Instant::now();
        let res = sleep_with_jitter_interruptible_with_shutdown(4, None, &flag);
        let elapsed = started.elapsed();
        handle.join().unwrap();

        assert!(
            matches!(res, BackoffInterrupt::Quit),
            "backoff sleep must return BackoffInterrupt::Quit when shutdown flag is set"
        );
        assert!(
            elapsed < Duration::from_secs(2),
            "backoff sleep must wake promptly on shutdown flag (took {elapsed:?})"
        );
    }

    #[test]
    fn test_sleep_interruptible_wakes_on_shutdown_flag() {
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };
        use std::time::{Duration, Instant};

        let flag = Arc::new(AtomicBool::new(false));
        let flag_bg = Arc::clone(&flag);
        let handle = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(120));
            flag_bg.store(true, Ordering::Release);
        });

        let started = Instant::now();
        let continued = sleep_interruptible_with_shutdown(Duration::from_secs(3), None, &flag);
        let elapsed = started.elapsed();
        handle.join().unwrap();

        assert!(
            !continued,
            "sleep_interruptible must return false when shutdown flag is set"
        );
        assert!(
            elapsed < Duration::from_secs(2),
            "sleep_interruptible must wake promptly on shutdown flag (took {elapsed:?})"
        );
    }

    #[test]
    fn test_wait_for_network_ready_wakes_on_shutdown_flag() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::{Duration, Instant};

        let tmp = tempfile::tempdir().unwrap();
        let wait = |flag: &AtomicBool| {
            wait_for_network_ready_inner_with_shutdown(
                tmp.path(),
                "nonexistent.invalid:1",
                None,
                flag,
            )
        };
        assert!(!wait(&AtomicBool::new(true)), "stop requested beforehand");

        let flag = AtomicBool::new(false);
        let started = Instant::now();
        let ready = std::thread::scope(|scope| {
            scope.spawn(|| {
                std::thread::sleep(Duration::from_millis(100));
                flag.store(true, Ordering::Release);
            });
            wait(&flag)
        });
        assert!(!ready, "a stop during the wait must end it");
        // Generous: a resolver can be slow to refuse the name. The full wait is 60s.
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "the wait must end promptly (took {:?})",
            started.elapsed()
        );
    }

    #[cfg(unix)]
    #[test]
    fn test_stop_child_gracefully_sends_sigterm_without_sigkill_for_graceful_child() {
        use std::os::unix::process::ExitStatusExt;
        use std::time::{Duration, Instant};

        let tmp = tempfile::tempdir().unwrap();
        let ready = tmp.path().join("ready");
        let term_marker = tmp.path().join("got_term");
        let mut child = std::process::Command::new("sh")
            .arg("-c")
            .arg(format!(
                r#"trap 'touch "{}"; exit 0' TERM; touch "{}"; while :; do sleep 0.05; done"#,
                term_marker.display(),
                ready.display(),
            ))
            .spawn()
            .expect("spawn graceful child");

        let wait_deadline = Instant::now() + Duration::from_secs(5);
        while !ready.exists() {
            assert!(
                Instant::now() < wait_deadline,
                "graceful child never became ready"
            );
            std::thread::sleep(Duration::from_millis(20));
        }

        let started = Instant::now();
        stop_child_gracefully(&mut child, tmp.path());
        let elapsed = started.elapsed();

        assert!(
            elapsed < Duration::from_secs(3),
            "graceful child should exit promptly on SIGTERM (took {elapsed:?})"
        );
        assert!(
            term_marker.exists(),
            "child must receive SIGTERM and run its shutdown handler, not be immediately SIGKILLed"
        );
        let status = child.try_wait().expect("try_wait").expect("child reaped");
        assert_eq!(status.code(), Some(0));
        assert_eq!(status.signal(), None);
    }

    #[cfg(unix)]
    #[test]
    fn test_stop_child_gracefully_escalates_to_sigkill_when_sigterm_ignored() {
        use std::os::unix::process::ExitStatusExt;
        use std::time::{Duration, Instant};

        let tmp = tempfile::tempdir().unwrap();
        let ready = tmp.path().join("ready");
        let mut child = std::process::Command::new("sh")
            .arg("-c")
            .arg(format!(
                r#"trap '' TERM; touch "{}"; while :; do sleep 0.05; done"#,
                ready.display(),
            ))
            .spawn()
            .expect("spawn stubborn child");

        let wait_deadline = Instant::now() + Duration::from_secs(5);
        while !ready.exists() {
            assert!(
                Instant::now() < wait_deadline,
                "stubborn child never became ready"
            );
            std::thread::sleep(Duration::from_millis(20));
        }

        let started = Instant::now();
        stop_child_gracefully_with_timeout(&mut child, tmp.path(), Duration::from_millis(300));
        let elapsed = started.elapsed();

        assert!(
            elapsed >= Duration::from_millis(250) && elapsed < Duration::from_secs(3),
            "must wait the grace period then escalate to SIGKILL (took {elapsed:?})"
        );
        let status = child.try_wait().expect("try_wait").expect("child reaped");
        assert_eq!(status.signal(), Some(libc::SIGKILL));

        let logs: String = std::fs::read_dir(tmp.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().contains("wrapper"))
            .filter_map(|e| std::fs::read_to_string(e.path()).ok())
            .collect();
        assert!(
            logs.contains("sending SIGKILL"),
            "wrapper log must record SIGKILL escalation, got: {logs:?}"
        );
    }

    /// #5228: runs in a child process, so the handlers and the global flag do
    /// not leak into other tests.
    #[cfg(unix)]
    #[test]
    fn stop_signals_set_the_shutdown_flag_instead_of_killing_the_wrapper() {
        const CHILD: &str = "FREENET_TEST_WRAPPER_SIGNAL_CHILD";
        const NAME: &str = "commands::service::tests::stop_signals_set_the_shutdown_flag_instead_of_killing_the_wrapper";
        if std::env::var_os(CHILD).is_some() {
            install_wrapper_signal_handlers();
            for sig in [libc::SIGTERM, libc::SIGINT] {
                WRAPPER_SHUTDOWN_REQUESTED.store(false, std::sync::atomic::Ordering::Release);
                // SAFETY: the handler installed above only stores to an atomic.
                assert_eq!(unsafe { libc::raise(sig) }, 0);
                assert!(wrapper_shutdown_requested(), "signal {sig} must set it");
            }
            return;
        }
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", NAME])
            .env(CHILD, "1")
            .output()
            .expect("re-run this test in a child process");
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            out.status.success() && stdout.contains("1 passed"),
            "{:?}\n{stdout}",
            out.status
        );
    }

    /// #5228: the handler only sets a flag, so a running `freenet update` must
    /// watch it. Stopping one is not an update failure.
    #[cfg(unix)]
    #[test]
    fn a_stop_request_ends_a_running_update_without_counting_a_failure() {
        use crate::commands::update::{
            UpdateCounterAction, classify_update_subprocess, update_counter_action,
        };
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::{Duration, Instant};

        let tmp = tempfile::tempdir().unwrap();
        let exe = tmp.path().join("freenet");
        let running = tmp.path().join("freenet.running");
        // Written by a child, so no other test's fork can hold it open for
        // writing and make running it fail with ETXTBSY.
        let wrote = std::process::Command::new("sh")
            .arg("-c")
            .arg(r##"printf '#!/bin/sh\n: > "$0.running"\nexec sleep 40\n' > "$1" && chmod +x "$1""##)
            .arg("sh")
            .arg(&exe)
            .status()
            .unwrap();
        assert!(wrote.success());

        let flag = AtomicBool::new(false);
        let started = Instant::now();
        let result = std::thread::scope(|scope| {
            scope.spawn(|| {
                while !running.exists() && started.elapsed() < Duration::from_secs(15) {
                    std::thread::sleep(Duration::from_millis(20));
                }
                flag.store(true, Ordering::Release);
            });
            spawn_update_command_with_shutdown(&exe, tmp.path(), PostStopEnv::Unset, &flag)
        });
        assert!(running.exists(), "the fake update never ran: {result:?}");
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "the update must be stopped, not waited for"
        );
        assert_eq!(
            update_counter_action(classify_update_subprocess(&result)),
            UpdateCounterAction::NoChange,
            "{result:?}"
        );
    }

    /// #5228: once the wrapper loop has ended by itself the tray stays, but it
    /// must still answer Quit, a closed tray and a stop signal.
    #[test]
    fn the_tray_outlives_the_wrapper_loop_until_quit_or_stop() {
        use crate::commands::tray::TrayAction;
        use std::sync::{
            atomic::{AtomicBool, Ordering},
            mpsc,
        };
        use std::time::Duration;

        for how in ["quit", "closed", "signal"] {
            let (tx, rx) = mpsc::channel();
            let flag = AtomicBool::new(false);
            let (done_tx, done_rx) = mpsc::channel();
            std::thread::scope(|scope| {
                let flag = &flag;
                scope.spawn(move || {
                    hold_tray_until_quit(&rx, flag);
                    done_tx.send(()).unwrap();
                });
                tx.send(TrayAction::Start).unwrap();
                assert!(
                    done_rx.recv_timeout(Duration::from_millis(400)).is_err(),
                    "nothing asked the tray to go away yet ({how})"
                );
                match how {
                    "quit" => tx.send(TrayAction::Quit).unwrap(),
                    "closed" => drop(tx),
                    _ => flag.store(true, Ordering::Release),
                }
                assert!(
                    done_rx.recv_timeout(Duration::from_secs(10)).is_ok(),
                    "the tray must go away on {how}"
                );
            });
        }
    }

    /// #5228: a stop signal that lands while `freenet update` runs must not be
    /// answered by spawning a replacement wrapper that outlives the stop. The
    /// executable does not exist, so any spawn attempt returns `false`.
    #[test]
    fn respawn_after_update_is_skipped_once_shutdown_is_requested() {
        use std::sync::atomic::AtomicBool;
        let tmp = tempfile::tempdir().unwrap();
        let missing = tmp.path().join("no-such-freenet");
        let respawn = |stopping: bool| {
            super::wrapper::spawn_new_wrapper_with_shutdown(
                &missing,
                tmp.path(),
                &AtomicBool::new(stopping),
            )
        };
        assert!(!respawn(false), "without a stop request it tries to spawn");
        assert!(
            respawn(true),
            "with a stop request it must tell the caller to exit without spawning"
        );
    }

    #[test]
    fn test_wrapper_shutdown_signal_path_records_quic_stop_note_and_gates_post_exit() {
        let src = include_str!("service/wrapper.rs");
        let run_wrapper_body = quic_breaker_pin_body(src, "pub(super) fn run_wrapper(");
        assert!(
            run_wrapper_body.contains("install_wrapper_signal_handlers()"),
            "run_wrapper must install Unix SIGTERM/SIGINT handlers (#5228)"
        );

        let run_wrapper_flat: String = run_wrapper_body.split_whitespace().collect();
        assert!(
            run_wrapper_flat.contains("cleanup_tx.send(()).ok();drop(status_tx);result"),
            "cleanup must be signalled before the tray sees the wrapper thread end"
        );

        let loop_body = quic_breaker_pin_body(src, "fn run_wrapper_loop(");
        let flat: String = loop_body
            .split_whitespace()
            .collect::<String>()
            .replace(",)", ")");
        // The tray outlives the loop only where nothing replaces this process:
        // exit 43 and giving up. Holding after a respawn (or anywhere before
        // the thread ends) would keep the single-instance lock from the
        // replacement wrapper and leave no node running.
        let hold = "ifletSome((action_rx,_))=tray{\
                    hold_tray_until_quit(action_rx,&WRAPPER_SHUTDOWN_REQUESTED);}\
                    returnOk(());}";
        assert_eq!(flat.matches(hold).count(), 2);
        assert_eq!(flat.matches("hold_tray_until_quit(").count(), 2);
        assert!(!run_wrapper_flat.contains("hold_tray_until_quit("));
        for before in [
            r#"log_wrapper_event(log_dir,reason);#[cfg(any(target_os="windows",target_os="macos"))]"#,
            r#"state.consecutive_failures));#[cfg(any(target_os="windows",target_os="macos"))]"#,
        ] {
            assert!(
                flat.contains(&format!("{before}{hold}")),
                "the tray must be held right after `{before}`"
            );
        }

        let note = r#"#[cfg(target_os="macos")]freenet::record_quic_breaker_deliberate_stop(&quic_stop_note,child.id());"#;
        let stop_at = flat
            .find("stop_child_gracefully(&mutchild,log_dir);")
            .expect("run_wrapper_loop must call stop_child_gracefully on wrapper shutdown");
        assert!(
            flat[..stop_at].ends_with(note),
            "macOS QUIC breaker stop note must directly precede stop_child_gracefully"
        );
        assert!(
            flat.contains("letwrapper_terminating=wrapper_shutdown_requested();"),
            "run_wrapper_loop must sample wrapper_shutdown_requested() after child exit"
        );
        assert!(
            flat.contains("!wrapper_terminating&&is_probation_crash("),
            "probation crash update must be gated on !wrapper_terminating"
        );
        assert!(
            flat.contains("!wrapper_terminating&&exit_code==WRAPPER_EXIT_UPDATE_NEEDED"),
            "exit-42 update must be gated on !wrapper_terminating"
        );
        assert!(
            flat.contains("next_wrapper_action(&mutstate,exit_code,is_port_conflict,update_succeeded,wrapper_terminating)"),
            "next_wrapper_action must receive wrapper_terminating"
        );
    }

    /// #5577: `parse_launchctl_list_pids` extracts live job PIDs from column 1
    /// of macOS `launchctl list` output while ignoring `-` and PID <= 1, and
    /// fails closed (`Err(())`) on empty or headerless output.
    #[test]
    #[cfg(unix)]
    fn parse_launchctl_list_pids_extracts_live_pids_and_requires_header() {
        let sample = "\
PID\tStatus\tLabel\n\
-\t0\tcom.apple.Finder\n\
1\t0\tcom.apple.launchd\n\
4242\t0\torg.freenet.node\n\
5009\t-\tcom.user.custom-freenet\n\
  7777   0   homebrew.mxcl.freenet\n\
garbage line\n";
        assert_eq!(
            purge::parse_launchctl_list_pids(sample),
            Ok(vec![4242, 5009, 7777])
        );
        assert_eq!(
            purge::parse_launchctl_list_pids("PID\tStatus\tLabel\n"),
            Ok(vec![])
        );
        assert_eq!(purge::parse_launchctl_list_pids(""), Err(()));
        assert_eq!(purge::parse_launchctl_list_pids("   \n\n"), Err(()));
        assert_eq!(
            purge::parse_launchctl_list_pids("4242\t0\tno-header-present\n"),
            Err(())
        );
    }

    /// #5577: `macos_protection_decision` protects PIDs present in `launchctl list`
    /// and fails safe (`true`) when `launchctl list` failed (`None`).
    #[test]
    #[cfg(unix)]
    fn macos_protection_decision_spares_direct_launchd_and_fails_safe() {
        assert!(purge::macos_protection_decision(5009, Some(&[4242, 5009])));
        assert!(!purge::macos_protection_decision(5001, Some(&[4242, 5009])));
        assert!(purge::macos_protection_decision(5001, None));
    }

    /// #5577: `query_launchctl_list_pids_with` handles large (>128 KiB) stdout
    /// without pipe deadlock, non-zero exit, headerless exit-0 output, direct
    /// hang timeout, and a child exiting while a descendant keeps stdout open.
    #[test]
    #[cfg(unix)]
    fn query_launchctl_list_pids_with_handles_large_output_failure_and_timeout() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let write_exe = |name: &str, body: &str| {
            let path = tmp.path().join(name);
            std::fs::write(&path, body).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
            path
        };

        let large_cmd = write_exe(
            "launchctl_large",
            "#!/bin/sh\n\
             [ \"$1\" = \"list\" ] || exit 2\n\
             printf 'PID\\tStatus\\tLabel\\n'\n\
             i=0\n\
             while [ \"$i\" -lt 3000 ]; do\n\
               printf '-\\t0\\tcom.apple.placeholder.service.padding.entry.%05d\\n' \"$i\"\n\
               i=$((i + 1))\n\
             done\n\
             printf '5009\\t0\\tcom.user.custom-freenet\\n'\n",
        );
        let pids = purge::query_launchctl_list_pids_with(
            large_cmd.as_os_str(),
            std::time::Duration::from_secs(5),
        )
        .expect("large launchctl output must succeed without pipe deadlock");
        assert_eq!(pids, vec![5009]);

        let fail_cmd = write_exe("launchctl_fail", "#!/bin/sh\nexit 1\n");
        assert_eq!(
            purge::query_launchctl_list_pids_with(
                fail_cmd.as_os_str(),
                std::time::Duration::from_secs(5),
            ),
            Err(())
        );

        let empty_cmd = write_exe("launchctl_empty", "#!/bin/sh\nexit 0\n");
        assert_eq!(
            purge::query_launchctl_list_pids_with(
                empty_cmd.as_os_str(),
                std::time::Duration::from_secs(5),
            ),
            Err(())
        );

        let hang_cmd = write_exe("launchctl_hang", "#!/bin/sh\nsleep 30\n");
        let start = std::time::Instant::now();
        assert_eq!(
            purge::query_launchctl_list_pids_with(
                hang_cmd.as_os_str(),
                std::time::Duration::from_millis(200),
            ),
            Err(())
        );
        assert!(
            start.elapsed() < std::time::Duration::from_secs(5),
            "timed-out launchctl must be killed promptly"
        );

        // Child exits 0 immediately while a background descendant keeps stdout open;
        // `recv_timeout` must enforce the deadline rather than blocking forever.
        let leaky_cmd = write_exe(
            "launchctl_leaky",
            "#!/bin/sh\nprintf 'PID\\tStatus\\tLabel\\n'\nsleep 5 &\nexit 0\n",
        );
        let start2 = std::time::Instant::now();
        assert_eq!(
            purge::query_launchctl_list_pids_with(
                leaky_cmd.as_os_str(),
                std::time::Duration::from_millis(200),
            ),
            Err(())
        );
        assert!(
            start2.elapsed() < std::time::Duration::from_secs(3),
            "descendant holding stdout open must not bypass launchctl timeout"
        );
    }

    /// #5577: `UnixOrphanReapOps::inspect_pid` actually invokes the macOS
    /// `launchctl list` guard, sparing listed PIDs and failing safe with
    /// `launchd_query_failed == true` when `launchctl` fails. Runs on every
    /// Unix host so Linux CI type-checks and verifies the real macOS wiring.
    #[test]
    #[cfg(unix)]
    fn unix_orphan_reap_ops_wires_macos_launchctl_guard() {
        use purge::OrphanReapOps;
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let my_pid = std::process::id();
        let write_exe = |name: &str, body: String| {
            let path = tmp.path().join(name);
            std::fs::write(&path, body).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
            path
        };

        // 1. Listed in launchctl -> inspect_pid returns None (spared), query did not fail.
        let listed = write_exe(
            "lctl_listed",
            format!(
                "#!/bin/sh\nprintf 'PID\\tStatus\\tLabel\\n{my_pid}\\t0\\tcom.user.custom-freenet\\n'\n"
            ),
        );
        let ops_listed = purge::UnixOrphanReapOps::with_macos_launchctl_cmd(
            tmp.path(),
            &|| false,
            listed.as_os_str(),
        );
        ops_listed.begin_reap_phase();
        assert!(
            ops_listed.inspect_pid(my_pid).is_none(),
            "PID listed in launchctl list must be spared by UnixOrphanReapOps::inspect_pid"
        );
        assert!(!ops_listed.launchd_query_failed());

        // 2. Failing launchctl -> inspect_pid returns None AND sets launchd_query_failed.
        let failed = write_exe("lctl_fail", "#!/bin/sh\nexit 1\n".to_string());
        let ops_failed = purge::UnixOrphanReapOps::with_macos_launchctl_cmd(
            tmp.path(),
            &|| false,
            failed.as_os_str(),
        );
        ops_failed.begin_reap_phase();
        assert!(
            ops_failed.inspect_pid(my_pid).is_none(),
            "failing launchctl must fail safe and spare candidate"
        );
        assert!(ops_failed.launchd_query_failed());

        // 3. Unlisted PID in valid launchctl output -> inspect_pid proceeds past
        // the launchd guard (does not mark query failed).
        let other_only = write_exe(
            "lctl_other",
            "#!/bin/sh\nprintf 'PID\\tStatus\\tLabel\\n999999\\t0\\torg.freenet.node\\n'\n"
                .to_string(),
        );
        let ops_other = purge::UnixOrphanReapOps::with_macos_launchctl_cmd(
            tmp.path(),
            &|| false,
            other_only.as_os_str(),
        );
        ops_other.begin_reap_phase();
        assert!(
            ops_other.inspect_pid(my_pid).is_some(),
            "unlisted PID must pass through the macOS launchd guard to ps inspection"
        );
        assert!(!ops_other.launchd_query_failed());
    }

    /// #5577 (M2 regression): Rust Unix orphan reaper SIGTERM drain grace must
    /// be 45s, matching systemd `TimeoutStopSec=45` and macOS
    /// `ORPHAN_REAP_SIGTERM_GRACE_SECS=45` and leaving headroom past the 30s
    /// default shutdown drain.
    #[test]
    #[cfg(unix)]
    fn rust_orphan_reaper_sigterm_grace_is_45s_and_exceeds_30s_drain() {
        assert_eq!(
            purge::ORPHAN_REAP_SIGTERM_GRACE,
            std::time::Duration::from_secs(45),
            "ORPHAN_REAP_SIGTERM_GRACE must be 45s (#5577)"
        );
        // Pin against the Config default (30s) so raising the drain default
        // without revisiting the reaper grace fails this test.
        let default_drain = freenet::config::DEFAULT_SHUTDOWN_DRAIN_SECS;
        assert!(
            purge::ORPHAN_REAP_SIGTERM_GRACE > std::time::Duration::from_secs(default_drain),
            "ORPHAN_REAP_SIGTERM_GRACE ({:?}) must exceed default shutdown drain ({default_drain}s)",
            purge::ORPHAN_REAP_SIGTERM_GRACE
        );
    }

    /// #5577 (M1, M4, M5 regression): in-process wrapper exit-43 orchestration
    /// reaps orphans up to `WRAPPER_MAX_PORT_CONFLICT_KILLS` times, backs off
    /// on `GuardFailed` or budget exhaustion without re-invoking the reaper,
    /// aborts on tray Quit, defers cleanly (`Exit`) without an orphan, isolates
    /// its retry counter from generic `port_conflict_kills`, and wires stuck-
    /// streak persistence and status classification cleanly in `run_wrapper_loop`.
    #[test]
    fn wrapper_exit_43_orphan_reap_wiring_and_state_machine_5577() {
        use wrapper::{
            Exit43ReapOutcome, resolve_exit_43_action, should_persist_exit_43_streak,
            stuck_status_for_exit,
        };

        // 1. Reaped -> RetryAfterOrphanReap; NoOrphan -> Exit; Aborted -> None.
        let mut s = WrapperState::new();
        assert_eq!(
            resolve_exit_43_action(&mut s, || Exit43ReapOutcome::Reaped),
            Some(WrapperAction::RetryAfterOrphanReap)
        );
        assert_eq!(s.exit_43_reap_attempts, 1);

        let mut s_abort = WrapperState::new();
        assert_eq!(
            resolve_exit_43_action(&mut s_abort, || Exit43ReapOutcome::Aborted),
            None,
            "tray Quit abort during exit-43 reap must return None so loop exits cleanly"
        );

        let mut s_defer = WrapperState::new();
        assert_eq!(
            resolve_exit_43_action(&mut s_defer, || Exit43ReapOutcome::NoOrphan),
            Some(WrapperAction::Exit)
        );
        assert_eq!(
            s_defer.last_failure_signature,
            Some(FailureSignature {
                exit_code: WRAPPER_EXIT_ALREADY_RUNNING,
                is_port_conflict: true,
            })
        );

        // 2. GuardFailed (`launchctl list` error) -> BackoffAndRelaunch, NOT Exit!
        let mut s_guard = WrapperState::new();
        assert_eq!(
            resolve_exit_43_action(&mut s_guard, || Exit43ReapOutcome::GuardFailed),
            Some(WrapperAction::BackoffAndRelaunch { secs: 10 })
        );
        assert_eq!(s_guard.consecutive_failures, 1);

        // 3. Separate counter: exhausting generic `port_conflict_kills` must NOT
        // prevent exit 43 from attempting a reap or deferring cleanly without an orphan.
        let mut s_sep = WrapperState::new();
        s_sep.port_conflict_kills = WRAPPER_MAX_PORT_CONFLICT_KILLS;
        let mut reap_called = false;
        let action = resolve_exit_43_action(&mut s_sep, || {
            reap_called = true;
            Exit43ReapOutcome::NoOrphan
        });
        assert!(
            reap_called,
            "exit 43 must use its own reap budget independent of port_conflict_kills"
        );
        assert_eq!(action, Some(WrapperAction::Exit));

        // 4. Budget exhaustion: 3 reaps, then 4th call skips closure and backs off,
        // repeating with exponential backoff up to 300s cap.
        let mut state = WrapperState::new();
        let mut backoffs = Vec::new();
        let mut stuck_fires = 0;
        let mut reaps = 0;
        let mut closure_calls = 0;
        for _ in 0..25 {
            let action = resolve_exit_43_action(&mut state, || {
                closure_calls += 1;
                Exit43ReapOutcome::Reaped
            })
            .expect("non-aborted exit 43 must yield an action");
            if state.stuck_just_crossed {
                stuck_fires += 1;
            }
            match action {
                WrapperAction::RetryAfterOrphanReap => reaps += 1,
                WrapperAction::BackoffAndRelaunch { secs } => backoffs.push(secs),
                other @ (WrapperAction::Update
                | WrapperAction::Exit
                | WrapperAction::KillAndRetry) => panic!("unexpected exit-43 action: {other:?}"),
            }
        }
        assert_eq!(reaps, 19);
        assert_eq!(
            closure_calls, 19,
            "reap closure must not be called when budget is exhausted"
        );
        assert_eq!(backoffs, vec![10, 20, 40, 80, 160, 300]);
        assert_eq!(
            stuck_fires, 1,
            "identical exit-43 streak must fire stuck notification once at threshold"
        );

        // 5. Unix ReapSummary classification maps every branch accurately (catches M1).
        #[cfg(unix)]
        {
            assert_eq!(
                wrapper::classify_exit_43_reap_summary(&purge::ReapSummary {
                    signaled: 1,
                    escalated: 0,
                    aborted: false,
                    launchd_query_failed: false,
                }),
                Exit43ReapOutcome::Reaped
            );
            assert_eq!(
                wrapper::classify_exit_43_reap_summary(&purge::ReapSummary {
                    signaled: 0,
                    escalated: 0,
                    aborted: false,
                    launchd_query_failed: false,
                }),
                Exit43ReapOutcome::NoOrphan
            );
            assert_eq!(
                wrapper::classify_exit_43_reap_summary(&purge::ReapSummary {
                    signaled: 0,
                    escalated: 0,
                    aborted: false,
                    launchd_query_failed: true,
                }),
                Exit43ReapOutcome::GuardFailed
            );
            assert_eq!(
                wrapper::classify_exit_43_reap_summary(&purge::ReapSummary {
                    signaled: 1,
                    escalated: 0,
                    aborted: true,
                    launchd_query_failed: false,
                }),
                Exit43ReapOutcome::Aborted
            );
        }

        // 6. Cross-process streak persistence only fires on WrapperAction::Exit
        // and does not double-notify when in-process stuck already crossed (catches M4).
        assert!(should_persist_exit_43_streak(
            WRAPPER_EXIT_ALREADY_RUNNING,
            &WrapperAction::Exit,
            false,
        ));
        assert!(!should_persist_exit_43_streak(
            WRAPPER_EXIT_ALREADY_RUNNING,
            &WrapperAction::RetryAfterOrphanReap,
            false,
        ));
        assert!(!should_persist_exit_43_streak(
            WRAPPER_EXIT_ALREADY_RUNNING,
            &WrapperAction::BackoffAndRelaunch { secs: 10 },
            false,
        ));
        assert!(!should_persist_exit_43_streak(
            WRAPPER_EXIT_ALREADY_RUNNING,
            &WrapperAction::Exit,
            true,
        ));

        // 7. In-process stuck status classifies exit 43 as port conflict even
        // when child stderr lacked "already in use" (catches M5).
        let st43 = stuck_status_for_exit(WRAPPER_EXIT_ALREADY_RUNNING, false, 3);
        assert!(st43.is_port_conflict);
        let st1 = stuck_status_for_exit(1, false, 3);
        assert!(!st1.is_port_conflict);

        // 8. Source-wiring guard: `run_wrapper_loop` must call the tested
        // helpers directly so they cannot drift out of the live loop.
        let wrapper_src = include_str!("service/wrapper.rs");
        assert!(
            wrapper_src.contains("resolve_exit_43_action(&mut state,")
                && wrapper_src.contains("classify_exit_43_reap_summary(&summary)")
                && wrapper_src.contains(
                    "should_persist_exit_43_streak(exit_code, &action, state.stuck_just_crossed)"
                )
                && wrapper_src.contains("let status = stuck_status_for_exit("),
            "run_wrapper_loop must stay wired to the tested exit-43 and stuck-status helpers"
        );
    }
}
