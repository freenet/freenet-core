//! macOS: put `freenet`/`fdev` on `PATH` after a DMG install, automatically.
//!
//! The DMG only ever produces a drag-to-Applications `.app` bundle — there is
//! no `.pkg`/postinstall step (see `scripts/package-macos.sh`) to run
//! privileged setup at "install" time. The earliest hookable moment is first
//! *launch* of the wrapper, so that is where this runs. It is a ONE-SHOT,
//! best-effort action gated by its own marker
//! (`super::cli_symlinks_marker_path`), for the same reason the legacy-install
//! migration marker is separate from the onboarding first-run marker (see
//! `launch_at_login.rs`): a user who already onboarded via an older DMG still
//! needs this to run once, on their next launch after upgrading.
//!
//! That next launch is usually the auto-updater reopening the app with nobody
//! at the screen, so the administrator password dialog is reserved for the
//! first launch of a new install (#5321, `may_ask_for_admin_password`). Every
//! other launch links what it can without a password and otherwise writes the
//! Terminal command to the wrapper log.
//!
//! Split into a pure decision core (testable on every CI platform) and a
//! macOS-only execution wrapper, following the `first_run_marker_*` /
//! `compute_menu_state` pattern documented in `.claude/rules/deployment.md`.

use std::path::Path;
#[cfg(any(target_os = "macos", all(test, unix)))]
use std::path::PathBuf;

/// Directory the symlinks are installed into. On the default `PATH` for
/// login shells on macOS (bash/zsh/sh via `/etc/paths`; fish's default
/// universal path list) with no shell-rc edit required — unlike
/// `~/.local/bin`, which `install.sh` has to warn about explicitly because it
/// is NOT on `PATH` by default.
pub(super) const CLI_BIN_DIR: &str = "/usr/local/bin";

/// One CLI tool this module keeps symlinked onto `PATH`: the symlink name
/// under [`CLI_BIN_DIR`] and the basename of the real binary inside the
/// running app bundle's `Contents/MacOS/` directory.
#[allow(dead_code)] // Only constructed by the macOS-only execution path below.
pub(super) struct ManagedTool {
    pub link_name: &'static str,
    pub bundle_binary_name: &'static str,
}

/// `freenet-bin` is the real multi-subcommand binary, so symlinking `freenet`
/// straight to it gives a fully-functional CLI. It starts the wrapper only
/// when LaunchServices launches it from the bundle (`is_macos_app_launch`),
/// which a bare `freenet` through this symlink does not trigger. `fdev`
/// is bundled as-is (see `package-macos.sh`); it may be ABSENT from an older
/// DMG built before fdev was bundled, which `bundle_binary_exists` below
/// handles as a no-op rather than an error.
#[allow(dead_code)] // Only read by the macOS-only execution path below.
pub(super) const MANAGED_TOOLS: &[ManagedTool] = &[
    ManagedTool {
        link_name: "freenet",
        bundle_binary_name: "freenet-bin",
    },
    ManagedTool {
        link_name: "fdev",
        bundle_binary_name: "fdev",
    },
];

/// Prompt text shown in the administrator-privileges dialog when unprivileged
/// symlink creation fails (i.e. `/usr/local/bin` isn't user-writable).
const CLI_SYMLINK_PROMPT: &str = "Freenet would like to install command-line tools (freenet, fdev) so you can use them from Terminal.";

// ── Pure decision core (unit-tested on every CI platform) ──────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(dead_code)]
pub(super) enum CliSymlinkAction {
    /// Nothing to do: either this tool isn't in the running bundle (e.g. an
    /// older DMG without `fdev`), or the link already points at the right
    /// place.
    NoOp,
    /// The link is missing, or is a stale symlink into a (possibly
    /// different-path, e.g. the user moved/renamed the app) Freenet bundle:
    /// safe to (re)create.
    CreateOrRepair,
    /// Something this installer does not own occupies the link path (a
    /// regular file, or a symlink to somewhere that isn't a Freenet app
    /// bundle). Leave it alone.
    SkipForeignOccupant,
}

/// Decide what to do about one managed CLI tool's symlink. Pure: all
/// filesystem state is passed in by the caller (via `std::fs::symlink_metadata`
/// / `std::fs::read_link`) so this is unit-testable on any platform without
/// touching the real filesystem.
///
/// - `bundle_binary_exists`: whether the real binary exists inside the
///   currently-running app bundle.
/// - `link_exists` / `link_is_symlink` / `link_target`: current state of the
///   symlink path.
/// - `expected_target`: the absolute path the symlink SHOULD point at,
///   derived from the currently-running executable's bundle directory.
#[allow(dead_code)]
pub(super) fn decide_cli_symlink_action(
    bundle_binary_exists: bool,
    link_exists: bool,
    link_is_symlink: bool,
    link_target: Option<&Path>,
    expected_target: &Path,
) -> CliSymlinkAction {
    if !bundle_binary_exists {
        return CliSymlinkAction::NoOp;
    }
    if !link_exists {
        return CliSymlinkAction::CreateOrRepair;
    }
    if !link_is_symlink {
        return CliSymlinkAction::SkipForeignOccupant;
    }
    // The basename check matters as much as the bundle-shape check below: a
    // path can be inside SOME `.app/Contents/MacOS/` without being a path we
    // recognize for THIS tool (e.g. an unrelated app that happens to ship a
    // binary named `freenet`). Requiring both means we only ever repoint a
    // link whose old target both looks like an app bundle binary AND was for
    // the same tool `expected_target` is for.
    match link_target {
        Some(t) if t == expected_target => CliSymlinkAction::NoOp,
        Some(t)
            if is_freenet_app_bundle_binary(t) && t.file_name() == expected_target.file_name() =>
        {
            CliSymlinkAction::CreateOrRepair
        }
        _ => CliSymlinkAction::SkipForeignOccupant,
    }
}

/// True if `path` looks like it points inside SOME `.app` bundle's
/// `Contents/MacOS/` directory — i.e. a symlink a past or current version of
/// this installer could plausibly have created, safe to repoint at the
/// currently-running bundle. Anything else (Homebrew, a hand-built binary, an
/// unrelated app) is left untouched: the same "never clobber an install we
/// don't own" reasoning as `is_legacy_freenet_wrapper`'s content-signature
/// check in `launch_at_login.rs`, just applied to a symlink target instead of
/// a script's contents. Callers MUST also compare basenames (see
/// `decide_cli_symlink_action`) — this check alone only rules out a symlink
/// that isn't inside any app bundle at all; it does not by itself prove the
/// bundle is Freenet's or that the binary is the same tool.
#[allow(dead_code)]
pub(super) fn is_freenet_app_bundle_binary(path: &Path) -> bool {
    path.to_string_lossy().contains(".app/Contents/MacOS/")
}

/// Build the AppleScript source for `osascript -e` that (a) ensures
/// [`CLI_BIN_DIR`] exists and (b) (re)points every `(target, link)` pair,
/// all under ONE administrator-privileges prompt. AppleScript's
/// `quoted form of` performs the shell quoting, so this Rust code never has
/// to hand-quote a path for a shell — each path is embedded exactly once, as
/// an AppleScript string literal via `applescript_escape`, matching the
/// existing `notify_stuck_wrapper` pattern in `wrapper.rs`. Pure string
/// building, unit-tested without ever invoking `osascript`.
#[allow(dead_code)]
pub(super) fn build_elevated_symlink_script(pairs: &[(&str, &str)]) -> String {
    let mut expr_parts = vec![format!(
        "\"mkdir -p \" & {}",
        applescript_quoted_form_of(CLI_BIN_DIR)
    )];
    for (target, link) in pairs {
        expr_parts.push(format!(
            "\" && ln -sf \" & {} & \" \" & {}",
            applescript_quoted_form_of(target),
            applescript_quoted_form_of(link),
        ));
    }
    let shell_expr = expr_parts.join(" & ");
    format!(
        "do shell script {shell_expr} with administrator privileges with prompt \"{prompt}\"",
        prompt = super::wrapper::applescript_escape(CLI_SYMLINK_PROMPT),
    )
}

/// `quoted form of "<escaped path>"` — an AppleScript expression fragment
/// that shell-quotes `path` at AppleScript-eval time. `path` is embedded as
/// an AppleScript string literal, so it goes through `applescript_escape`
/// first (backslash and double-quote), same as every other literal
/// interpolated into an `osascript -e` argument in this codebase.
#[allow(dead_code)]
fn applescript_quoted_form_of(path: &str) -> String {
    format!(
        "quoted form of \"{}\"",
        super::wrapper::applescript_escape(path)
    )
}

/// What is known about how this wrapper was started. Gather it before anything
/// in this process can change it: the first-run marker is written as soon as
/// the dashboard answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(dead_code)]
pub(super) struct LaunchEvidence {
    /// LaunchServices started the app (Finder, Dock, a link, or `open`), as
    /// opposed to launchd at login or another wrapper.
    pub app_launch: bool,
    /// Onboarding has never completed for this user.
    pub first_run: bool,
    /// The bundle updater has run for this user at some point.
    pub updated_before: bool,
}

/// Whether this launch may show the administrator password dialog.
///
/// Only the first launch of a new install may: someone has just opened the
/// app. A later launch cannot be told apart from an unattended one, because
/// the updater reopens the app with `/usr/bin/open`, which looks exactly like
/// a double-click, and the updater that installs this version is the PREVIOUS
/// release's, so it cannot be taught to say so (#5321).
///
/// `updated_before` covers a first launch that never finished onboarding (the
/// dashboard never answered) and was then auto-updated.
///
/// Two kinds of attended launch lose the dialog and get the logged command
/// instead: a later manual launch, and the launch from /Applications after a
/// first run straight from the disk image. That is the safe way to be wrong.
#[allow(dead_code)]
pub(super) fn may_ask_for_admin_password(launch: LaunchEvidence) -> bool {
    launch.app_launch && launch.first_run && !launch.updated_before
}

/// The Terminal command that does by hand what the elevated script would.
#[allow(dead_code)]
pub(super) fn manual_symlink_command(pairs: &[(&str, &str)]) -> String {
    let mut command = format!("sudo mkdir -p {CLI_BIN_DIR}");
    for (target, link) in pairs {
        command.push_str(&format!(
            " && sudo ln -sf {} {}",
            shell_quote(target),
            shell_quote(link)
        ));
    }
    command
}

/// Single-quote `s` for a POSIX shell.
#[allow(dead_code)]
fn shell_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', r"'\''"))
}

/// True if `path` is under Gatekeeper's App Translocation mount
/// (`/private/var/folders/.../AppTranslocation/<uuid>/d/...`). macOS
/// translocates a quarantined `.app` to a randomized, ephemeral path whenever
/// it is launched directly from its mounted disk image without first being
/// copied elsewhere (e.g. double-clicking `Freenet.app` inside the DMG's
/// Finder window instead of dragging it to `/Applications` first) — this is
/// one of the most common first-launch patterns for a DMG-distributed app.
/// `std::env::current_exe()` resolves to a path under the translocation
/// mount in that case, which is torn down once the disk image is ejected (or
/// replaced with a fresh random uuid on a later translocated launch). A
/// symlink created against that path would dangle, so the caller must skip
/// symlink setup — and critically must NOT write the one-shot marker — when
/// this returns true, or the fix would never get a chance to run again after
/// the user does the right thing (drags the app to `/Applications` and
/// relaunches from there).
#[allow(dead_code)]
pub(super) fn is_translocated_path(path: &Path) -> bool {
    path.to_string_lossy().contains("/AppTranslocation/")
}

/// Whether `exe` will still be there after the disk image is ejected, so that a
/// LaunchAgent or a symlink may point at it. False for a translocated copy and
/// for one on a read-only volume, which is how a disk image is mounted. An app
/// on a writable external drive under `/Volumes` is a normal install.
#[cfg(any(target_os = "macos", all(test, unix)))]
pub(crate) fn is_durable_app_path(exe: &Path) -> bool {
    !is_translocated_path(exe) && !is_on_read_only_volume(exe)
}

/// Whether the volume holding `path` is mounted read-only. False if that cannot
/// be determined, so that an odd file system does not disable anything.
#[cfg(any(target_os = "macos", all(test, unix)))]
fn is_on_read_only_volume(path: &Path) -> bool {
    use std::os::unix::ffi::OsStrExt;

    let Ok(path) = std::ffi::CString::new(path.as_os_str().as_bytes()) else {
        return false;
    };
    let mut stat = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: `path` is NUL-terminated and `stat` is writable memory of the
    // right size; both outlive the call.
    if unsafe { libc::statvfs(path.as_ptr(), stat.as_mut_ptr()) } != 0 {
        return false;
    }
    // SAFETY: statvfs succeeded, so it filled in `stat`.
    let stat = unsafe { stat.assume_init() };
    stat.f_flag & libc::ST_RDONLY != 0
}

/// Whether `link` is one this module made: `freenet` or `fdev`, pointing at the
/// matching binary inside a Freenet.app. The app may be gone already, or have
/// been renamed by Finder (`Freenet 2.app`). Any other link, such as Homebrew's
/// or one into another vendor's app, is not ours to delete.
#[cfg(any(target_os = "macos", all(test, unix)))]
pub(crate) fn is_app_cli_link(link: &Path) -> bool {
    let Ok(target) = std::fs::read_link(link) else {
        return false; // absent, or a regular file
    };
    MANAGED_TOOLS.iter().any(|tool| {
        link.file_name().is_some_and(|name| name == tool.link_name)
            && target
                .file_name()
                .is_some_and(|name| name == tool.bundle_binary_name)
    }) && target
        .parent()
        .filter(|dir| dir.ends_with("Contents/MacOS"))
        .and_then(|dir| dir.ancestors().nth(2))
        .and_then(|bundle| bundle.file_name()?.to_str())
        .is_some_and(|name| name.starts_with("Freenet") && name.ends_with(".app"))
}

/// Remove the links [`macos_ensure_cli_symlinks`] made. Returns those removed
/// and those that need an administrator.
#[cfg(any(target_os = "macos", all(test, unix)))]
fn remove_cli_symlinks(bin_dir: &Path) -> (Vec<PathBuf>, Vec<PathBuf>) {
    MANAGED_TOOLS
        .iter()
        .map(|tool| bin_dir.join(tool.link_name))
        .filter(|link| is_app_cli_link(link))
        .partition(|link| std::fs::remove_file(link).is_ok())
}

/// The Terminal command that removes `links` with administrator rights.
#[cfg(any(target_os = "macos", all(test, unix)))]
fn manual_removal_command(links: &[PathBuf]) -> String {
    let mut command = "sudo rm".to_string();
    for link in links {
        command.push(' ');
        command.push_str(&shell_quote(&link.to_string_lossy()));
    }
    command
}

/// Remove `/usr/local/bin/freenet` and `fdev` if they are links into
/// Freenet.app. Returns whether any was removed, and the command to run for any
/// that needs an administrator password.
#[cfg(target_os = "macos")]
pub(crate) fn remove_installed_cli_symlinks() -> (bool, Option<String>) {
    let (removed, denied) = remove_cli_symlinks(Path::new(CLI_BIN_DIR));
    for link in &removed {
        println!("Removed {}", link.display());
    }
    (
        !removed.is_empty(),
        (!denied.is_empty()).then(|| manual_removal_command(&denied)),
    )
}

// ── macOS-only execution ────────────────────────────────────────────────────

/// Desktop notification for the declined/failed elevated-install case,
/// same `osascript display notification` mechanism as `notify_stuck_wrapper`
/// in `wrapper.rs`. Best-effort: a notification failure must never block or
/// panic the wrapper.
#[cfg(target_os = "macos")]
fn notify_cli_symlink_declined() {
    let body = super::wrapper::applescript_escape(
        "freenet/fdev were not added to your PATH. See the Freenet log for the manual command to run.",
    );
    let title = super::wrapper::applescript_escape("Freenet command-line tools not installed");
    let script = format!("display notification \"{body}\" with title \"{title}\"");
    let _ = std::process::Command::new("osascript")
        .arg("-e")
        .arg(&script)
        // Null all three handles: the wrapper has detached from its console
        // (see the FreeConsole cross-reference in wrapper.rs::run_wrapper).
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn();
}

/// How this wrapper was started, for [`may_ask_for_admin_password`]. A path
/// that cannot be resolved counts as evidence against asking.
#[cfg(target_os = "macos")]
pub(super) fn launch_evidence() -> LaunchEvidence {
    let argv: Vec<_> = std::env::args_os().collect();
    LaunchEvidence {
        app_launch: super::is_macos_app_launch(&argv),
        first_run: super::first_run_marker_path()
            .is_some_and(|marker| super::is_first_run_at(&marker)),
        updated_before: super::super::update::bundle_updater_log_path()
            .map_or(true, |log| log.exists()),
    }
}

/// Best-effort, one-shot: ensure `freenet` and `fdev` are symlinked into
/// [`CLI_BIN_DIR`] so they're on `PATH` from Terminal. No-ops after the first
/// attempt, whatever its outcome, via `super::cli_symlinks_marker_path`. Runs
/// on its own background thread (see call site in `wrapper.rs`) so a slow or
/// declined administrator-privileges prompt never delays the tray icon or the
/// node.
#[cfg(target_os = "macos")]
pub(super) fn macos_ensure_cli_symlinks(log_dir: &Path, launch: LaunchEvidence) {
    use super::wrapper::log_wrapper_event;

    let Some(marker) = super::cli_symlinks_marker_path() else {
        return;
    };
    let Ok(exe) = std::env::current_exe() else {
        log_wrapper_event(
            log_dir,
            "CLI symlink setup skipped: could not resolve current executable path",
        );
        return;
    };
    ensure_cli_symlinks(
        &exe,
        Path::new(CLI_BIN_DIR),
        &marker,
        launch,
        |message| log_wrapper_event(log_dir, message),
        |script| {
            // Null all three handles: the wrapper has detached from its console
            // (see the FreeConsole cross-reference in wrapper.rs::run_wrapper).
            std::process::Command::new("osascript")
                .arg("-e")
                .arg(script)
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .status()
                .map(|status| status.success())
        },
        notify_cli_symlink_declined,
    );
}

/// The body of [`macos_ensure_cli_symlinks`], with everything macOS-specific
/// passed in so the tests can run it on Linux. `run_elevated` shows the
/// password dialog and returns whether the script succeeded.
#[cfg(any(target_os = "macos", all(test, unix)))]
fn ensure_cli_symlinks(
    exe: &Path,
    bin_dir: &Path,
    marker: &Path,
    launch: LaunchEvidence,
    log: impl Fn(&str),
    run_elevated: impl FnOnce(&str) -> std::io::Result<bool>,
    notify_declined: impl FnOnce(),
) {
    if marker.exists() {
        return;
    }
    if !is_durable_app_path(exe) {
        // Do NOT write the marker: this is not a permanent state. The next
        // launch (e.g. after the user drags the app to /Applications, or
        // even a later re-translocated launch) gets another chance.
        log(
            "CLI symlink setup skipped: app is running from its disk image or \
             another temporary location rather than /Applications. Will retry \
             when an installed copy is opened.",
        );
        return;
    }
    let Some(macos_dir) = exe.parent() else {
        return;
    };

    let mut needs_repair: Vec<(PathBuf, PathBuf)> = Vec::new(); // (target, link)
    for tool in MANAGED_TOOLS {
        let target = macos_dir.join(tool.bundle_binary_name);
        let bundle_binary_exists = target.exists();
        let link = bin_dir.join(tool.link_name);
        let (link_exists, link_is_symlink, link_target) = match std::fs::symlink_metadata(&link) {
            Ok(meta) => {
                let is_symlink = meta.file_type().is_symlink();
                let target = if is_symlink {
                    std::fs::read_link(&link).ok()
                } else {
                    None
                };
                (true, is_symlink, target)
            }
            Err(_) => (false, false, None),
        };
        match decide_cli_symlink_action(
            bundle_binary_exists,
            link_exists,
            link_is_symlink,
            link_target.as_deref(),
            &target,
        ) {
            CliSymlinkAction::NoOp => {}
            CliSymlinkAction::CreateOrRepair => needs_repair.push((target, link)),
            CliSymlinkAction::SkipForeignOccupant => log(&format!(
                "CLI symlink setup: {} already exists and isn't managed by Freenet; leaving it \
                 alone. Run manually if you want the Freenet CLI on PATH there.",
                link.display()
            )),
        }
    }

    // Attempt 1: unprivileged. Works when bin_dir is already user-writable
    // (e.g. Homebrew created it earlier, or a stale symlink we own is being
    // repointed and its containing directory is writable).
    let mut still_needed: Vec<(PathBuf, PathBuf)> = Vec::new();
    if !needs_repair.is_empty() && std::fs::create_dir_all(bin_dir).is_ok() {
        for (target, link) in needs_repair {
            std::fs::remove_file(&link).ok(); // fine if absent
            match std::os::unix::fs::symlink(&target, &link) {
                Ok(()) => log(&format!(
                    "CLI symlink setup: linked {} -> {}",
                    link.display(),
                    target.display()
                )),
                Err(_) => still_needed.push((target, link)),
            }
        }
    } else {
        still_needed = needs_repair;
    }

    // One-shot, whatever happens below. Written BEFORE the dialog, which can
    // sit unanswered while the app is updated or quits: the next launch must
    // not ask again.
    let marked = match super::mark_first_run_complete_at(marker) {
        Ok(()) => true,
        Err(e) => {
            log(&format!("Failed to write CLI symlink marker: {e}"));
            false
        }
    };
    if still_needed.is_empty() {
        return;
    }

    // Attempt 2: elevated, ONE administrator-privileges prompt covering
    // everything attempt 1 couldn't do unprivileged, and only on a launch
    // where someone is there to answer it.
    let pairs: Vec<(&str, &str)> = still_needed
        .iter()
        .map(|(t, l)| {
            (
                t.to_str().unwrap_or_default(),
                l.to_str().unwrap_or_default(),
            )
        })
        .collect();
    let command = manual_symlink_command(&pairs);
    if !marked || !may_ask_for_admin_password(launch) {
        log(&format!(
            "CLI symlink setup: not asking for an administrator password on this launch. To use \
             freenet from Terminal, run: {command}"
        ));
        return;
    }
    log("CLI symlink setup: asking for an administrator password (first launch)");
    match run_elevated(&build_elevated_symlink_script(&pairs)) {
        Ok(true) => log("CLI symlink setup: installed via administrator privileges"),
        Ok(false) => {
            log(&format!(
                "CLI symlink setup: declined or failed under administrator privileges. To use \
                 freenet from Terminal, run: {command}"
            ));
            // The log line above is invisible to a GUI menu-bar app user
            // with no terminal open, and the one-shot marker means this
            // is the only signal they get that freenet/fdev did NOT end
            // up on PATH, so also surface it as a desktop notification.
            notify_declined();
        }
        Err(e) => log(&format!(
            "CLI symlink setup: failed to run osascript ({e}). To use freenet from Terminal, \
             run: {command}"
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_link_is_create_or_repair() {
        let target = Path::new("/Applications/Freenet.app/Contents/MacOS/freenet-bin");
        assert_eq!(
            decide_cli_symlink_action(true, false, false, None, target),
            CliSymlinkAction::CreateOrRepair
        );
    }

    #[test]
    fn bundle_missing_binary_is_noop_even_if_link_missing() {
        // e.g. `fdev` in an older DMG that never bundled it.
        let target = Path::new("/Applications/Freenet.app/Contents/MacOS/fdev");
        assert_eq!(
            decide_cli_symlink_action(false, false, false, None, target),
            CliSymlinkAction::NoOp
        );
    }

    #[test]
    fn already_correct_link_is_noop() {
        let target = Path::new("/Applications/Freenet.app/Contents/MacOS/freenet-bin");
        assert_eq!(
            decide_cli_symlink_action(true, true, true, Some(target), target),
            CliSymlinkAction::NoOp
        );
    }

    #[test]
    fn stale_link_into_moved_app_is_repaired() {
        // App moved from /Applications to ~/Applications (or was renamed);
        // the existing symlink still points at the OLD bundle location.
        let old_target =
            Path::new("/Users/alice/Applications/Freenet.app/Contents/MacOS/freenet-bin");
        let new_target = Path::new("/Applications/Freenet.app/Contents/MacOS/freenet-bin");
        assert_eq!(
            decide_cli_symlink_action(true, true, true, Some(old_target), new_target),
            CliSymlinkAction::CreateOrRepair
        );
    }

    #[test]
    fn foreign_regular_file_is_skipped() {
        let target = Path::new("/Applications/Freenet.app/Contents/MacOS/freenet-bin");
        assert_eq!(
            decide_cli_symlink_action(true, true, false, None, target),
            CliSymlinkAction::SkipForeignOccupant
        );
    }

    #[test]
    fn foreign_symlink_elsewhere_is_skipped() {
        // e.g. a Homebrew-installed unrelated `freenet` binary.
        let target = Path::new("/Applications/Freenet.app/Contents/MacOS/freenet-bin");
        let unrelated = Path::new("/opt/homebrew/Cellar/some-other-freenet/1.0/bin/freenet");
        assert_eq!(
            decide_cli_symlink_action(true, true, true, Some(unrelated), target),
            CliSymlinkAction::SkipForeignOccupant
        );
    }

    #[test]
    fn broken_symlink_into_bundle_is_repaired() {
        // read_link succeeds even when the target no longer exists.
        let old_target = Path::new("/Applications/Freenet.app/Contents/MacOS/freenet-bin");
        let new_target = Path::new("/Applications/Freenet 2.app/Contents/MacOS/freenet-bin");
        assert_eq!(
            decide_cli_symlink_action(true, true, true, Some(old_target), new_target),
            CliSymlinkAction::CreateOrRepair
        );
    }

    #[test]
    fn app_bundle_binary_detection() {
        assert!(is_freenet_app_bundle_binary(Path::new(
            "/Applications/Freenet.app/Contents/MacOS/freenet-bin"
        )));
        assert!(is_freenet_app_bundle_binary(Path::new(
            "/Users/alice/Applications/Freenet 2.app/Contents/MacOS/fdev"
        )));
        assert!(!is_freenet_app_bundle_binary(Path::new(
            "/opt/homebrew/Cellar/freenet/1.0/bin/freenet"
        )));
        assert!(!is_freenet_app_bundle_binary(Path::new(
            "/Users/alice/.local/bin/freenet"
        )));
    }

    #[test]
    fn elevated_script_quotes_every_path_via_quoted_form() {
        let script = build_elevated_symlink_script(&[(
            "/Applications/Freenet.app/Contents/MacOS/freenet-bin",
            "/usr/local/bin/freenet",
        )]);
        assert!(script.starts_with("do shell script "));
        assert!(script.contains("with administrator privileges"));
        assert!(script.contains("mkdir -p"));
        assert!(
            script.contains(
                "quoted form of \"/Applications/Freenet.app/Contents/MacOS/freenet-bin\""
            )
        );
        assert!(script.contains("quoted form of \"/usr/local/bin/freenet\""));
        // The shell command is built entirely from `&`-concatenated
        // AppleScript expressions (literals + `quoted form of`), never a
        // path spliced directly into a shell string.
        assert!(!script.contains("ln -sf /Applications"));
    }

    #[test]
    fn elevated_script_covers_multiple_pairs_under_one_prompt() {
        let script = build_elevated_symlink_script(&[
            (
                "/Applications/Freenet.app/Contents/MacOS/freenet-bin",
                "/usr/local/bin/freenet",
            ),
            (
                "/Applications/Freenet.app/Contents/MacOS/fdev",
                "/usr/local/bin/fdev",
            ),
        ]);
        // Exactly one `with administrator privileges` — a single prompt for
        // both symlinks, not one per tool.
        assert_eq!(script.matches("with administrator privileges").count(), 1);
        assert_eq!(script.matches("ln -sf").count(), 2);
        assert!(script.contains("quoted form of \"/usr/local/bin/fdev\""));
    }

    #[test]
    fn elevated_script_escapes_quotes_in_paths() {
        // Pathological but possible: a renamed .app containing a quote.
        let script = build_elevated_symlink_script(&[(
            "/Applications/Freenet \"weird\".app/Contents/MacOS/freenet-bin",
            "/usr/local/bin/freenet",
        )]);
        assert!(script.contains("Freenet \\\"weird\\\".app"));
    }

    #[test]
    fn elevated_script_escapes_backslashes_in_paths() {
        // A literal backslash is legal in an APFS/HFS+ filename. Escaping
        // ORDER matters here (backslash must be escaped before quotes, or a
        // quote's escaping backslash gets double-escaped) — this exercises
        // that independently of the quote-escaping test above, since the
        // pathological-quote fixture contains no literal backslash and so
        // cannot catch an order regression on its own.
        let script = build_elevated_symlink_script(&[(
            "/Applications/Weird\\Folder.app/Contents/MacOS/freenet-bin",
            "/usr/local/bin/freenet",
        )]);
        assert!(script.contains("Weird\\\\Folder.app"));
    }

    #[test]
    fn elevated_script_escapes_backslash_and_quote_together_in_correct_order() {
        // A single fixture containing BOTH special characters together, so a
        // regression that swaps applescript_escape's replace order (quote
        // before backslash, instead of backslash before quote) is actually
        // detectable: escaping backslash-then-quote turns `\"` into 3
        // backslashes + a quote; escaping quote-then-backslash instead
        // produces 4 backslashes + a quote. The two split tests above each
        // contain only ONE of the two characters, so neither can tell these
        // orders apart on its own — this is the test that actually pins it.
        let script = build_elevated_symlink_script(&[(
            "Weird\\\"Folder.app/Contents/MacOS/freenet-bin",
            "/usr/local/bin/freenet",
        )]);
        assert!(script.contains(r#"Weird\\\"Folder.app"#));
        assert!(!script.contains(r#"Weird\\\\\"Folder.app"#));
    }

    #[test]
    fn different_tool_in_same_bundle_shape_is_skipped() {
        // The existing link's target is inside SOME .app/Contents/MacOS/ (so
        // `is_freenet_app_bundle_binary` alone would say yes) but for a
        // DIFFERENT tool than what `freenet` should point at — must not be
        // silently repointed to the wrong binary.
        let existing = Path::new("/Applications/Freenet.app/Contents/MacOS/fdev");
        let expected = Path::new("/Applications/Freenet.app/Contents/MacOS/freenet-bin");
        assert_eq!(
            decide_cli_symlink_action(true, true, true, Some(existing), expected),
            CliSymlinkAction::SkipForeignOccupant
        );
    }

    #[test]
    fn same_tool_different_app_bundle_is_still_repaired_by_design() {
        // Accepted residual risk, NOT a bug: if a DIFFERENT app's bundle
        // happens to ship a binary with the exact same basename inside its
        // own Contents/MacOS/ (e.g. "freenet-bin"), the basename+bundle-shape
        // check alone can't distinguish it from an old link into a prior
        // Freenet.app location, so this is still classified CreateOrRepair.
        // Judged acceptable because the symlink TARGET is always our own
        // trusted binary — repointing here only reclaims a path claim, it
        // never substitutes code. Full hardening would check bundle identity
        // (e.g. Info.plist CFBundleIdentifier); left as a follow-up given how
        // unlikely a same-named-binary collision across unrelated apps is.
        // Pinned explicitly so a future editor sees this is deliberate, not
        // overlooked.
        let existing = Path::new("/Applications/SomeOtherApp.app/Contents/MacOS/freenet-bin");
        let expected = Path::new("/Applications/Freenet.app/Contents/MacOS/freenet-bin");
        assert_eq!(
            decide_cli_symlink_action(true, true, true, Some(existing), expected),
            CliSymlinkAction::CreateOrRepair
        );
    }

    #[test]
    fn translocated_path_is_detected() {
        assert!(is_translocated_path(Path::new(
            "/private/var/folders/zz/abc123/T/AppTranslocation/1234-5678/d/Freenet.app/Contents/MacOS/freenet-bin"
        )));
        assert!(!is_translocated_path(Path::new(
            "/Applications/Freenet.app/Contents/MacOS/freenet-bin"
        )));
    }

    #[cfg(unix)]
    #[test]
    fn durable_app_path_rejects_only_temporary_copies() {
        assert!(!is_durable_app_path(Path::new(
            "/private/var/folders/zz/T/AppTranslocation/1/d/Freenet.app/Contents/MacOS/freenet-bin"
        )));
        assert!(is_durable_app_path(Path::new(
            "/Applications/Freenet.app/Contents/MacOS/freenet-bin"
        )));
        // Being under /Volumes does not make a path temporary.
        assert!(is_durable_app_path(Path::new(
            "/Volumes/External/Freenet.app/Contents/MacOS/freenet-bin"
        )));
        let writable = tempfile::tempdir().unwrap();
        assert!(is_durable_app_path(writable.path()));
    }

    /// The system volume is always mounted read-only, as a disk image is.
    /// /Applications looks like part of it but is on the writable data volume.
    #[cfg(target_os = "macos")]
    #[test]
    fn durable_app_path_rejects_a_read_only_volume() {
        assert!(!is_durable_app_path(Path::new("/System/Library")));
        assert!(is_durable_app_path(Path::new("/Applications")));
    }

    #[test]
    fn manual_command_quotes_paths_for_the_shell() {
        assert_eq!(
            manual_symlink_command(&[(
                "/Users/o'neil/My Apps/Freenet.app/Contents/MacOS/freenet-bin",
                "/usr/local/bin/freenet",
            )]),
            r"sudo mkdir -p /usr/local/bin && sudo ln -sf '/Users/o'\''neil/My Apps/Freenet.app/Contents/MacOS/freenet-bin' '/usr/local/bin/freenet'"
        );
    }

    #[test]
    fn only_the_first_launch_of_a_new_install_may_ask_for_a_password() {
        for app_launch in [false, true] {
            for first_run in [false, true] {
                for updated_before in [false, true] {
                    let launch = LaunchEvidence {
                        app_launch,
                        first_run,
                        updated_before,
                    };
                    let new_install = launch == NEW_INSTALL;
                    assert_eq!(
                        may_ask_for_admin_password(launch),
                        new_install,
                        "{launch:?}"
                    );
                }
            }
        }
    }

    const NEW_INSTALL: LaunchEvidence = LaunchEvidence {
        app_launch: true,
        first_run: true,
        updated_before: false,
    };
    /// The updater reopening the app of a user who has been running it.
    #[cfg(unix)]
    const UPDATE_RELAUNCH: LaunchEvidence = LaunchEvidence {
        app_launch: true,
        first_run: false,
        updated_before: true,
    };

    #[cfg(unix)]
    struct Setup {
        dir: tempfile::TempDir,
        exe: PathBuf,
        marker: PathBuf,
    }

    #[cfg(unix)]
    #[derive(Debug)]
    struct Outcome {
        prompts: usize,
        notifications: usize,
        log: String,
    }

    #[cfg(unix)]
    impl Setup {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let macos_dir = dir.path().join("Freenet.app/Contents/MacOS");
            std::fs::create_dir_all(&macos_dir).unwrap();
            for tool in MANAGED_TOOLS {
                std::fs::write(macos_dir.join(tool.bundle_binary_name), "").unwrap();
            }
            // A regular file, so nothing under it can be created, not even by
            // root (which ignores directory permissions).
            std::fs::write(dir.path().join("locked"), "").unwrap();
            Self {
                exe: macos_dir.join("freenet-bin"),
                marker: dir.path().join("data/.cli-symlinks-setup-attempted"),
                dir,
            }
        }

        fn locked_bin_dir(&self) -> PathBuf {
            self.dir.path().join("locked/bin")
        }

        /// One launch. `answer` is what the password dialog returns; it also
        /// checks that the one-shot marker is already on disk by then.
        fn launch(
            &self,
            bin_dir: &Path,
            launch: LaunchEvidence,
            answer: std::io::Result<bool>,
        ) -> Outcome {
            let log = std::cell::RefCell::new(String::new());
            let (mut prompts, mut notifications) = (0, 0);
            ensure_cli_symlinks(
                &self.exe,
                bin_dir,
                &self.marker,
                launch,
                |message| {
                    log.borrow_mut().push_str(message);
                    log.borrow_mut().push('\n');
                },
                |script| {
                    assert!(script.contains("with administrator privileges"));
                    assert!(
                        self.marker.exists(),
                        "a dialog left open must not be repeated by the next launch"
                    );
                    prompts += 1;
                    answer
                },
                || notifications += 1,
            );
            Outcome {
                prompts,
                notifications,
                log: log.into_inner(),
            }
        }
    }

    /// #5321: an auto-update reopened the app days after install, and a
    /// password dialog appeared on an unattended Mac.
    #[cfg(unix)]
    #[test]
    fn update_relaunch_logs_the_command_instead_of_asking_for_a_password() {
        let setup = Setup::new();
        let outcome = setup.launch(&setup.locked_bin_dir(), UPDATE_RELAUNCH, Ok(true));
        assert_eq!(outcome.prompts, 0, "{outcome:?}");
        assert_eq!(outcome.notifications, 0, "{outcome:?}");
        assert!(outcome.log.contains("sudo ln -sf"), "{outcome:?}");
        assert!(outcome.log.contains("locked/bin/freenet'"), "{outcome:?}");
        assert!(outcome.log.contains("locked/bin/fdev'"), "{outcome:?}");
        assert!(setup.marker.exists(), "the message must not repeat");
    }

    #[cfg(unix)]
    #[test]
    fn update_relaunch_still_links_when_no_password_is_needed() {
        let setup = Setup::new();
        let bin_dir = setup.dir.path().join("bin");
        let outcome = setup.launch(&bin_dir, UPDATE_RELAUNCH, Ok(true));
        assert_eq!(outcome.prompts, 0, "{outcome:?}");
        assert_eq!(
            std::fs::read_link(bin_dir.join("freenet")).unwrap(),
            setup.exe
        );
        assert!(bin_dir.join("fdev").exists());
        assert!(setup.marker.exists());
    }

    #[cfg(unix)]
    #[test]
    fn new_install_asks_once_and_never_again() {
        let setup = Setup::new();
        let bin_dir = setup.locked_bin_dir();
        assert_eq!(setup.launch(&bin_dir, NEW_INSTALL, Ok(true)).prompts, 1);
        assert_eq!(setup.launch(&bin_dir, NEW_INSTALL, Ok(true)).prompts, 0);
    }

    #[cfg(unix)]
    #[test]
    fn declining_or_failing_to_ask_logs_the_command() {
        for (answer, notifications) in [
            (Ok(false), 1),
            (Err(std::io::Error::other("no osascript")), 0),
        ] {
            let setup = Setup::new();
            let outcome = setup.launch(&setup.locked_bin_dir(), NEW_INSTALL, answer);
            assert_eq!(outcome.prompts, 1, "{outcome:?}");
            assert_eq!(outcome.notifications, notifications, "{outcome:?}");
            assert!(outcome.log.contains("sudo ln -sf"), "{outcome:?}");
            assert!(setup.marker.exists());
        }
    }

    /// Without the marker nothing would stop the next launch asking again.
    #[cfg(unix)]
    #[test]
    fn does_not_ask_when_the_marker_cannot_be_written() {
        let mut setup = Setup::new();
        setup.marker = setup.dir.path().join("locked/marker");
        let outcome = setup.launch(&setup.locked_bin_dir(), NEW_INSTALL, Ok(true));
        assert_eq!(outcome.prompts, 0, "{outcome:?}");
        assert!(outcome.log.contains("sudo ln -sf"), "{outcome:?}");
    }

    #[cfg(unix)]
    #[test]
    fn translocated_launch_does_nothing_and_leaves_no_marker() {
        let mut setup = Setup::new();
        setup.exe = PathBuf::from(
            "/private/var/folders/zz/T/AppTranslocation/1/d/Freenet.app/Contents/MacOS/freenet-bin",
        );
        let outcome = setup.launch(&setup.locked_bin_dir(), NEW_INSTALL, Ok(true));
        assert_eq!(outcome.prompts, 0, "{outcome:?}");
        assert!(!setup.marker.exists());
    }

    #[cfg(unix)]
    #[test]
    fn uninstall_removes_only_our_links() {
        use std::os::unix::fs::symlink;
        let ours = "/Applications/Freenet.app/Contents/MacOS";
        // Every target here is dangling, as it is once the app is in the Trash.
        for (name, target, removed) in [
            ("freenet", format!("{ours}/freenet-bin"), true),
            ("fdev", format!("{ours}/fdev"), true),
            (
                "freenet",
                "/Users/a/Freenet 2.app/Contents/MacOS/freenet-bin".into(),
                true,
            ),
            ("freenet", format!("{ours}/fdev"), false),
            ("other", format!("{ours}/fdev"), false),
            (
                "fdev",
                "/Applications/Other.app/Contents/MacOS/fdev".into(),
                false,
            ),
            (
                "fdev",
                "/Freenet.app/Other.app/Contents/MacOS/fdev".into(),
                false,
            ),
            (
                "freenet",
                "/opt/homebrew/Cellar/freenet/1/bin/freenet".into(),
                false,
            ),
        ] {
            let bin = tempfile::tempdir().unwrap();
            let link = bin.path().join(name);
            symlink(&target, &link).unwrap();
            let (gone, denied) = remove_cli_symlinks(bin.path());
            assert_eq!(!gone.is_empty(), removed, "{name} -> {target}");
            assert_eq!(link.symlink_metadata().is_err(), removed, "{target}");
            assert!(denied.is_empty());
        }
        // A real binary is never a link of ours.
        let bin = tempfile::tempdir().unwrap();
        std::fs::write(bin.path().join("freenet"), b"binary").unwrap();
        assert_eq!(remove_cli_symlinks(bin.path()), (vec![], vec![]));
        assert!(bin.path().join("freenet").exists());
    }

    #[cfg(unix)]
    #[test]
    fn links_that_need_an_administrator_get_an_exact_command() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        // SAFETY: geteuid touches no memory.
        if unsafe { libc::geteuid() } == 0 {
            return; // root can delete from a read-only directory
        }
        let bin = tempfile::tempdir().unwrap();
        let link = bin.path().join("freenet");
        symlink(
            "/Applications/Freenet.app/Contents/MacOS/freenet-bin",
            &link,
        )
        .unwrap();
        let set_mode = |mode| {
            std::fs::set_permissions(bin.path(), std::fs::Permissions::from_mode(mode)).unwrap()
        };
        set_mode(0o555);
        let (removed, denied) = remove_cli_symlinks(bin.path());
        set_mode(0o755);
        assert!(removed.is_empty());
        assert_eq!(
            manual_removal_command(&denied),
            format!("sudo rm '{}'", link.display())
        );
    }
}
