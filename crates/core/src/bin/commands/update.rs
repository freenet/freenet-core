//! Self-update functionality for Freenet binary.

use anyhow::{Context, Result};
use clap::Args;
use semver::Version;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::Command;

use super::rollback;

/// `eprintln!` without the panic. The updater's stderr goes to a log file
/// under every supervisor (the journal, the Windows wrapper's log, the macOS
/// wrapper's `logger`, #5799), and `eprintln!` panics when the write fails, as
/// it does on a full disk: a line about a failed update must never be what
/// aborts the update.
macro_rules! stderr_line {
    ($($arg:tt)*) => {{
        #[allow(clippy::let_underscore_must_use)]
        let _ = writeln!(io::stderr(), $($arg)*);
    }};
}

mod release_keys;
mod staged;
pub(crate) use release_keys::{MANIFEST_ASSET, SIGSET_ASSET};
#[cfg(test)]
pub(super) use staged::{ByteMeter, download_resumable};
pub(crate) use staged::{
    discard_stale as discard_stale_staged, download_budget_blocks_at, stage_latest_release,
};

#[cfg(target_os = "macos")]
use super::service::generate_wrapper_script;
#[cfg(target_os = "linux")]
use super::service::{generate_system_service_file, generate_user_service_file};

/// Prefix for the by-exact-tag release endpoint; the caller appends `v{version}`.
///
/// This is the ONLY `api.github.com` request left in the update path (#5102), and
/// it is reached only when an install is actually going ahead — we need the asset
/// list, which the quota-free redirect cannot provide. The former
/// `/releases/latest` REST call that ran on every invocation is gone: see
/// `auto_update::GITHUB_LATEST_REDIRECT_URL`.
/// Total deadline for the small release assets (`SHA256SUMS.txt`, `.sig`).
const MANIFEST_DOWNLOAD_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Idle (between-bytes) timeout for the release archive. Bounds a stalled
/// connection without capping a slow-but-progressing download.
const STALLED_TRANSFER_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Hard per-archive download cap (512 MiB, well above any shipped archive or
/// macOS DMG). Prevents a hostile or broken proxy from filling disk on manual
/// or `--force` runs where the daily byte meter is unlimited.
pub(super) const MAX_ARCHIVE_BYTES: u64 = 512 * 1024 * 1024;

/// Maximum bytes read for a GitHub release API JSON response.
const MAX_RELEASE_JSON_BYTES: usize = 4 * 1024 * 1024;

/// Maximum bytes read from a non-2xx GitHub API error response before
/// sanitizing and truncating it for operator display.
const MAX_API_ERROR_BODY_BYTES: usize = 64 * 1024;

const GITHUB_API_TAG_URL_PREFIX: &str =
    "https://api.github.com/repos/freenet/freenet-core/releases/tags/";

/// Ed25519 release public key (raw 32-byte, little-endian compressed point).
/// The matching private key lives only in the `FREENET_RELEASE_SIGNING_KEY` CI
/// secret; the release workflow signs the raw manifest bytes with it and
/// uploads `SHA256SUMS.txt.sig` (read by older nodes, the install scripts, the
/// gateway script and the Docker builds), and it also signs the Ed25519 entry
/// of `SHA256SUMS.txt.sigset` (see `.github/workflows/cross-compile.yml`).
///
/// Since #6564 this binary does not verify `.sig`: it trusts a manifest only
/// through the hybrid signature set (`update::release_keys`), whose release
/// key set carries this key as its Ed25519 entry (pinned by
/// `real_release_keyset_uses_the_existing_ed25519_release_key`). The constant
/// stays as the pinned reference copy for that test and the other copies of the
/// key in the repo. This key must never sign any payload other than a release
/// manifest; see the `release_keys` module docs.
///
/// Authenticating the manifest is what makes the existing fail-closed
/// checksum gate trustworthy: the checksums verify the binary against the
/// manifest, and this signature verifies the manifest against a key the
/// attacker does not hold.
///
/// The hex form (pinned by `release_pubkey_matches_published_hex`) is:
/// `eb2986604e34a3f985279a7e70852f3764d3347fe82074d92b1e4bc6336f8664`.
#[cfg_attr(not(test), allow(dead_code))]
const FREENET_RELEASE_PUBKEY: [u8; 32] = [
    0xeb, 0x29, 0x86, 0x60, 0x4e, 0x34, 0xa3, 0xf9, 0x85, 0x27, 0x9a, 0x7e, 0x70, 0x85, 0x2f, 0x37,
    0x64, 0xd3, 0x34, 0x7f, 0xe8, 0x20, 0x74, 0xd9, 0x2b, 0x1e, 0x4b, 0xc6, 0x33, 0x6f, 0x86, 0x64,
];

/// Ed25519 public key (raw 32-byte, little-endian compressed point) reserved
/// as the OFFLINE backup / key-revocation key.
///
/// Unlike [`FREENET_RELEASE_PUBKEY`], whose private half lives in the
/// `FREENET_RELEASE_SIGNING_KEY` CI secret, the private half of THIS key is
/// kept strictly offline — never in CI, GitHub Actions secrets, or any
/// online system. Its sole purpose is to authorize a key-revocation message
/// in the event the online release-signing key is ever compromised, so a
/// recovery is possible without trusting the (potentially stolen) release key.
///
/// RESERVED — there is intentionally NO verification mechanism wired up yet.
/// The code that fetches and verifies a revocation message signed by this key
/// is future work, deferred to ride the signed-policy-over-Freenet delivery
/// layer (see the auto-update epic #4073). The key MUST nevertheless be baked
/// into the binary NOW: a revocation can only ever be honored by a peer whose
/// build already carries the key to verify it against. A key added in a later
/// release cannot protect binaries that shipped before it, which is exactly
/// the population a compromise-recovery needs to reach. Hence it is shipped
/// ahead of the mechanism, deliberately.
///
/// The hex form (pinned by `revocation_pubkey_matches_published_hex`) is:
/// `c93f086b6be206867b65a05592a22146ea72147270d1b356bc368455d13d3722`.
//
// This is a `#[used] static`, NOT a `const`, on purpose. A `const` has no
// storage of its own — it is inlined at each use site — so a `const` that no
// runtime path references (only the pin test does) contributes ZERO bytes to
// the release binary. That would defeat the entire point of this key: it has
// to physically ship in the artifact NOW so a future revocation can be
// honored by binaries already in the field. `#[used]` forces the bytes into
// the object file AND retains them against linker dead-code elimination
// (`--gc-sections`) even though nothing reads the key yet. `#[used]` also
// marks the item as used, so no dead_code warning is emitted. Verified: with
// a plain `const` the 32 key bytes are absent from `target/.../freenet`; as a
// `#[used] static` they are present.
#[used]
static FREENET_REVOCATION_PUBKEY: [u8; 32] = [
    0xc9, 0x3f, 0x08, 0x6b, 0x6b, 0xe2, 0x06, 0x86, 0x7b, 0x65, 0xa0, 0x55, 0x92, 0xa2, 0x21, 0x46,
    0xea, 0x72, 0x14, 0x72, 0x70, 0xd1, 0xb3, 0x56, 0xbc, 0x36, 0x84, 0x55, 0xd1, 0x3d, 0x37, 0x22,
];

/// Whether a release MUST carry a valid `SHA256SUMS.txt.sig` for the install
/// to proceed.
///
/// The two-release transition is complete: every release from `v0.2.116`
/// onward publishes `SHA256SUMS.txt.sig` (well below
/// `min-compatible-version = "0.2.157"`), so every live node updating along a
/// compatible lineage has a signed release manifest. An absent, malformed, or
/// mismatched signature now refuses the install (fail-closed).
///
/// Because release signatures are mandatory, update and auto-update fetches opt
/// into the OS trust store via `freenet::util::os_trust` (#5815) so they work
/// behind TLS-intercepting proxies while release integrity remains protected by
/// the Ed25519 manifest signature and SHA-256 checksums.
const REQUIRE_RELEASE_SIGNATURE: bool = true;

// Compile-time tripwire preventing regression back to unsigned releases.
// Every release since v0.2.116 (below min-compatible-version = "0.2.157")
// publishes SHA256SUMS.txt.sig, so an absent signature must always refuse
// the install.
const _: () = assert!(
    REQUIRE_RELEASE_SIGNATURE,
    "release signatures are mandatory once the signed floor is established; \
     do not flip REQUIRE_RELEASE_SIGNATURE back to false"
);

/// Exit code returned when the binary is already up to date (no update performed).
/// Used by the service wrapper to avoid unnecessary restarts.
pub const EXIT_CODE_ALREADY_UP_TO_DATE: i32 = 2;

/// Exit code returned when a macOS DMG-swap update has been staged and the
/// detached updater script is ready to take over. The wrapper MUST NOT
/// re-exec itself on this code (the current .app bundle is about to be
/// replaced out from under us); instead it should exit cleanly so the
/// updater can complete the swap and relaunch.
///
/// Value 44 chosen to follow the existing WRAPPER_EXIT_* convention in
/// service.rs (42 = update needed, 43 = already running) and to avoid
/// collision with the exit-3 signal that `freenet service status` uses
/// for "service not running" (which a caller might legitimately
/// disambiguate from "update staged" by exit code alone).
pub const EXIT_CODE_BUNDLE_UPDATE_STAGED: i32 = 44;

/// Classified outcome of a `freenet update` subprocess invocation, from
/// the wrapper's point of view. Pure function so the four existing
/// dispatch sites in `service.rs` stay in sync: a typo like forgetting
/// the `Some(...)` arm at one of them would route the wrapper into
/// re-exec'ing a bundle that's about to be replaced out from under it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpdateSubprocessOutcome {
    /// In-place binary replacement succeeded. Wrapper should re-exec via
    /// `spawn_new_wrapper` so the tray reflects the new version.
    BinaryReplaced,
    /// macOS DMG-swap: the detached updater will finish the update and
    /// relaunch the new bundle after this process exits. Wrapper MUST
    /// exit cleanly without re-exec.
    BundleUpdateStaged,
    /// Update check ran; already on the latest version.
    AlreadyUpToDate,
    /// The update subprocess could not be launched at all (`Err` from
    /// `Command::status`). This is an environmental failure that will
    /// not resolve on its own (e.g. exe missing / locked, OS resource
    /// exhaustion) — it DOES count toward the auto-update lockout so
    /// the exit-42 loop terminates.
    SpawnFailed,
    /// The update subprocess ran but exited non-zero with a code we
    /// don't specifically recognize. This bucket covers transient
    /// failures like GitHub API errors, download aborts, and checksum
    /// mismatches — those must NOT count toward the lockout (three
    /// flaky GitHub calls should not permanently disable auto-update).
    /// Install-stage failures (`replace_binary`) are recorded inside
    /// the subprocess itself via `record_update_failure`, so they will
    /// still lock out after MAX_UPDATE_FAILURES.
    OtherFailure,
}

/// What the wrapper should do to the persistent auto-update failure
/// counter for a given subprocess outcome. Pure so the glue between
/// [`UpdateSubprocessOutcome`] and the `record`/`clear` calls in
/// `service.rs` is directly unit-testable — a typo here reopens the
/// #3934 exit-42 restart loop with no CI signal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpdateCounterAction {
    /// Clear the failure counter (install succeeded or detached
    /// updater committed to completing the swap).
    Clear,
    /// Increment the failure counter toward `MAX_UPDATE_FAILURES`.
    Record,
    /// Leave the counter alone (transient failure or benign outcome).
    NoChange,
}

/// Map a subprocess outcome to the correct counter action. The split
/// between `SpawnFailed` (records) and `OtherFailure` (no change) is
/// the anti-regression for Codex's P1 finding on PR #3941: lumping
/// transient network errors into the lockout counter would
/// permanently disable auto-update after a brief GitHub outage.
/// Install-stage failures are still counted because
/// `UpdateCommand::download_and_install` calls `record_update_failure`
/// directly on `replace_binary` error before propagating.
pub fn update_counter_action(outcome: UpdateSubprocessOutcome) -> UpdateCounterAction {
    match outcome {
        UpdateSubprocessOutcome::BinaryReplaced | UpdateSubprocessOutcome::BundleUpdateStaged => {
            UpdateCounterAction::Clear
        }
        UpdateSubprocessOutcome::SpawnFailed => UpdateCounterAction::Record,
        UpdateSubprocessOutcome::AlreadyUpToDate | UpdateSubprocessOutcome::OtherFailure => {
            UpdateCounterAction::NoChange
        }
    }
}

/// Record that installing `version` failed for a reason other than a bad
/// release (a verification failure counts toward the #4073 gate instead), so
/// the node's triggers hold it for a cooldown instead of exiting for it again
/// at once (#5799). Says so on stderr even under `--quiet`: the line a
/// supervisor's log (the journal, the Windows wrapper's log, the macOS
/// wrapper's log) needs to show why an update did not happen.
fn note_install_failure(version: &str, error: &str) {
    note_install_failure_at(
        super::auto_update::state_dir().as_deref(),
        version,
        error,
        std::time::SystemTime::now(),
        &mut io::stderr(),
    );
}

/// [`note_install_failure`] against the state directory `dir` (none: nothing
/// recorded), writing its line to `out`.
fn note_install_failure_at(
    dir: Option<&Path>,
    version: &str,
    error: &str,
    now: std::time::SystemTime,
    out: &mut impl Write,
) {
    let rand_unit = freenet::config::GlobalRng::random_range(0.0_f64..1.0);
    let streak =
        dir.and_then(|dir| rollback::record_update_failure_at(dir, version, error, now, rand_unit));
    #[allow(clippy::let_underscore_must_use)]
    let _ = writeln!(out, "{}", install_failure_line(version, error, streak));
}

/// The stderr line for a failed install: the release, the streak when it
/// was recorded, and the full error.
fn install_failure_line(version: &str, error: &str, streak: Option<u32>) -> String {
    let streak = streak.map_or_else(String::new, |n| format!(" (failure {n} in a row)"));
    format!(
        "Freenet update to {version} failed{streak}: {error}. Auto-update holds this release \
         for a cooldown before trying it again (#5799)."
    )
}

/// What the updater records for the outcome of an install attempt.
#[derive(Debug, PartialEq, Eq)]
enum InstallRecord {
    /// Installed: clear the #4073 install gate, the #5799 cooldown, and the
    /// staged copy.
    Clear,
    /// A present-but-wrong release (checksum, signature, or binary version):
    /// count it toward the #4073 install gate.
    Gate,
    /// Any other failure: cool the release down, recording this error
    /// (#5799). Deliberately includes a missing manifest or asset, which is
    /// usually a release still propagating.
    CoolDown(String),
    /// Today's download budget for this node ran out mid-download (#5799):
    /// hold it without counting a failure, as a run the budget refuses up
    /// front does.
    Hold(String),
}

fn install_record(result: &Result<InstallOutcome>) -> InstallRecord {
    match result {
        Ok(InstallOutcome::Installed) => InstallRecord::Clear,
        Ok(InstallOutcome::BundleSkipped {
            verification_failure: true,
            ..
        }) => InstallRecord::Gate,
        Ok(InstallOutcome::BundleSkipped {
            verification_failure: false,
            reason,
        }) => InstallRecord::CoolDown(format!(
            "the app bundle update could not be downloaded: {reason}"
        )),
        Err(e) if is_release_verification_failure(e) => InstallRecord::Gate,
        Err(e) if e.downcast_ref::<staged::BudgetSpent>().is_some() => {
            InstallRecord::Hold(format!("{e:#}"))
        }
        Err(e) => InstallRecord::CoolDown(format!("{e:#}")),
    }
}

/// The meter an updater run's downloads charge to the node's daily byte
/// budget, which staging shares (#5799), or `None` when that budget is
/// already spent and the run is `limited`. Only a run the supervisor started
/// after the node exited for an update is limited: `--force`, a manual
/// `freenet update` and a tray "Check for Updates" are charged but never
/// refused. Without a state directory nothing can be charged, and nothing is
/// refused either: refusing there would stop updates altogether.
fn updater_meter_at<'a>(
    dir: Option<&Path>,
    limited: bool,
    clock: staged::Clock<'a>,
) -> Option<staged::ByteMeter<'a>> {
    let Some(dir) = dir else {
        return Some(staged::ByteMeter::new(u64::MAX));
    };
    let left = if limited {
        rollback::DOWNLOAD_BYTES_PER_DAY.saturating_sub(rollback::download_bytes_at(dir, clock()))
    } else {
        u64::MAX
    };
    (left > 0).then(|| staged::ByteMeter::charged_to(left, dir, clock))
}

/// Whether this run's downloads are limited by the byte budget: a run the
/// supervisor started after the node stopped (it passes the node's stop
/// status variable, even empty), without `--force`.
fn budget_limits(force: bool, supervised: bool) -> bool {
    supervised && !force
}

/// Whether this run must install nothing because the operator opted out of
/// auto-update (#6664). Only a run a supervisor started after the node stopped
/// (it passes the node's stop status, even empty) is refused: an operator's
/// own `freenet update`, the tray's "Check for Updates" and `--force` always
/// proceed. `opted_out` is read only for a run that could be refused.
fn opt_out_refuses(force: bool, supervised: bool, opted_out: impl FnOnce() -> bool) -> bool {
    supervised && !force && opted_out()
}

/// Hold `version` without counting a failure because the node's download
/// budget is spent (#5799), say so even under `--quiet`, and exit as "already
/// up to date": the supervisor restarts the current binary, whose triggers
/// wait out the hold.
fn exit_for_spent_budget(version: &str, reason: &str) -> ! {
    std::process::exit(spent_budget_exit_at(
        super::auto_update::state_dir().as_deref(),
        version,
        reason,
        std::time::SystemTime::now(),
        &mut io::stderr(),
    ));
}

/// [`exit_for_spent_budget`] against the state directory `dir`, writing its
/// line to `out`; returns the exit code.
fn spent_budget_exit_at(
    dir: Option<&Path>,
    version: &str,
    reason: &str,
    now: std::time::SystemTime,
    out: &mut impl Write,
) -> i32 {
    if let Some(dir) = dir {
        let until = rollback::download_window_end_at(dir, now).unwrap_or(now);
        rollback::hold_update_until_at(dir, version, reason, until, now);
    }
    #[allow(clippy::let_underscore_must_use)]
    let _ = writeln!(
        out,
        "Freenet update to {version} not downloaded: {reason}. Auto-update holds this release \
         until the budget resets (#5799). Run `freenet update --force` to override it."
    );
    tracing::warn!(
        version,
        reason,
        "Update deferred: the download budget is spent (#5799)"
    );
    EXIT_CODE_ALREADY_UP_TO_DATE
}

/// Whether a run that gives up before any download holds the staged release.
/// `--check` installs nothing, so it never touches the cooldown.
fn holds_on_skip(check: bool) -> bool {
    !check
}

/// Hold the release the node staged before it exited, without counting a
/// failure, when this run gives up before attempting a download (a failed tag
/// probe, a rate-limit or empty-bucket exit). Without the hold the restart
/// would find no cooldown and the staged cache still valid, and exit again at
/// once; counting it would let a crash-looping node, whose every exit runs
/// this updater, reach the fallback without a single download (#5799).
fn hold_staged_release(error: &anyhow::Error) {
    staged::hold_staged_release(&format!("{error:#}"));
}

/// Classify the exit status of a `freenet update` subprocess invocation.
/// Pure over just the `io::Result<ExitStatus>` so it can be unit-tested
/// with synthetic inputs.
pub fn classify_update_subprocess(
    result: &std::io::Result<std::process::ExitStatus>,
) -> UpdateSubprocessOutcome {
    match result {
        Ok(s) if s.success() => UpdateSubprocessOutcome::BinaryReplaced,
        Ok(s) if s.code() == Some(EXIT_CODE_BUNDLE_UPDATE_STAGED) => {
            UpdateSubprocessOutcome::BundleUpdateStaged
        }
        Ok(s) if s.code() == Some(EXIT_CODE_ALREADY_UP_TO_DATE) => {
            UpdateSubprocessOutcome::AlreadyUpToDate
        }
        Ok(_) => UpdateSubprocessOutcome::OtherFailure,
        Err(_) => UpdateSubprocessOutcome::SpawnFailed,
    }
}

/// Compute the macOS DMG asset filename for a given release tag. Strips
/// a leading `v` if present (releases are tagged `v0.2.49` but the DMG
/// filename embeds the bare version, per the release pipeline in
/// `.github/workflows/cross-compile.yml`). Pure so the derivation is
/// testable without a real `Release` fixture.
#[allow(dead_code)]
pub fn macos_dmg_asset_name(tag_name: &str) -> String {
    // `strip_prefix` removes at most one leading `v`, unlike
    // `trim_start_matches` which would eat multiple (e.g. a typo tag
    // like `vv0.2.49` would silently double-strip and produce the wrong
    // DMG name, then fail the asset lookup with a confusing "not
    // found" rather than surfacing the bad tag).
    let version = tag_name.strip_prefix('v').unwrap_or(tag_name);
    format!("Freenet-{}.dmg", version)
}

/// Deterministic "this release's artifacts do not verify" error: a checksum
/// MISMATCH, an invalid/wrong-length release signature, or a binary version or
/// bundle-layout verification failure.
///
/// Distinct from TRANSIENT failures (GitHub/download outage, a checksum manifest
/// that is still propagating, extraction/disk errors) so the per-target-version
/// install-failure gate (#4073) engages ONLY for a genuinely bad / un-installable
/// release — never for a flaky network that will succeed once it recovers.
/// Gating on transient failures would permanently suppress a perfectly good
/// release after a brief outage (Codex finding).
#[derive(Debug)]
struct ReleaseVerificationError(String);

impl std::fmt::Display for ReleaseVerificationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for ReleaseVerificationError {}

/// Whether `err` is a deterministic release-verification failure (checksum /
/// signature / binary version), i.e. a "bad release" signal that should count
/// toward the install-failure gate. Checks the top-level error type; the
/// verification call sites deliberately propagate it without wrapping
/// `.context()` so this downcast stays reliable.
fn is_release_verification_failure(err: &anyhow::Error) -> bool {
    err.downcast_ref::<ReleaseVerificationError>().is_some()
}

/// Outcome of [`UpdateCommand::download_and_install`] that the caller needs to
/// drive the per-target-version install-failure gate (#4073). A plain `Ok(())`
/// is ambiguous on macOS: the bundle path returns `Ok(())` BOTH on a real
/// install (handled by exiting the process) and on a DMG-swap *failure* that is
/// deliberately swallowed to avoid corrupting the signed bundle. The caller must
/// not treat the latter as a success (which would clear the gate and let a
/// failing DMG retry forever), so we distinguish them explicitly.
#[derive(Debug, Clone, PartialEq, Eq)]
enum InstallOutcome {
    /// A new binary/bundle was actually installed: clear the install-failure gate.
    Installed,
    /// The macOS DMG-swap failed and was swallowed (return `Ok` to protect the
    /// signed bundle) — NO update was installed. `verification_failure` is true
    /// when the cause was a deterministic DMG checksum/signature failure (counts
    /// toward the gate) and false for a transient failure (leaves the gate
    /// unchanged so a flaky network does not gate a good release).
    ///
    /// Only constructed on macOS; the variant exists on all targets so the
    /// caller's match is uniform.
    #[cfg_attr(not(target_os = "macos"), allow(dead_code))]
    BundleSkipped {
        verification_failure: bool,
        reason: String,
    },
}

/// `freenet verify-release <dir>`: verify `<dir>/SHA256SUMS.txt` against
/// `<dir>/SHA256SUMS.txt.sigset` with the same function, key sets and asset
/// names the updater uses, and exit non-zero unless it verifies.
///
/// The release pipeline runs it (#6564): every build job on its own target's
/// release binary against the committed fixtures, then on the published
/// draft's files, then with the PREVIOUS release's binary on the draft. It
/// exists so those gates exercise the shipped verifier rather than a copy.
///
/// **The command line is a stable interface.** Every future release calls
/// `verify-release <dir> --expect <release|recovery>` on the binaries of
/// OLDER releases, including this one, so the subcommand name, the positional
/// directory, the `--expect` values and "exit 0 means verified" must never
/// change. Additions are fine; renames and removals are not.
#[derive(Args, Debug, Clone)]
pub struct VerifyReleaseCommand {
    /// Directory holding `SHA256SUMS.txt` and `SHA256SUMS.txt.sigset`.
    pub dir: PathBuf,

    /// Require the manifest to verify under this key set (`release` or
    /// `recovery`).
    #[arg(long, value_parser = ["release", "recovery"])]
    pub expect: Option<String>,
}

impl VerifyReleaseCommand {
    pub fn run(&self) -> Result<()> {
        if let Err(alg) = release_keys::build_supports_required() {
            anyhow::bail!(
                "this build cannot verify {alg}, which every release requires; \
                 it would reject every release"
            );
        }
        let manifest = fs::read(self.dir.join(MANIFEST_ASSET))
            .with_context(|| format!("reading {MANIFEST_ASSET} in {}", self.dir.display()))?;
        let sigset = fs::read(self.dir.join(SIGSET_ASSET))
            .with_context(|| format!("reading {SIGSET_ASSET} in {}", self.dir.display()))?;
        let keysets = release_keys::production_keysets()?;
        let role = release_keys::verify_sigset(&manifest, &sigset, &keysets)
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        if let Some(expected) = &self.expect {
            anyhow::ensure!(
                role.name() == expected,
                "verified by the {} key set, expected the {expected} key set",
                role.name()
            );
        }
        println!(
            "OK: {} in {} verified by the {} key set (Ed25519 + ML-DSA-87)",
            SIGSET_ASSET,
            self.dir.display(),
            role.name()
        );
        Ok(())
    }
}

#[derive(Args, Debug, Clone)]
pub struct UpdateCommand {
    /// Only check if an update is available without installing
    #[arg(long)]
    pub check: bool,

    /// Force update even if already on latest version
    #[arg(long)]
    pub force: bool,

    /// Suppress interactive output (for automated updates)
    #[arg(long)]
    pub quiet: bool,
}

impl UpdateCommand {
    pub fn run(&self, current_version: &str) -> Result<()> {
        let rt = tokio::runtime::Runtime::new()?;
        rt.block_on(self.run_async(current_version))
    }

    async fn run_async(&self, current_version: &str) -> Result<()> {
        // Before anything resolves or creates the state directory: a root
        // process must not write where another user can redirect it.
        refuse_root_in_foreign_state_dir()?;

        // #4073 crash-loop auto-rollback. When a supervisor runs `freenet
        // update` immediately after the node stopped, it forwards the node's
        // stop status (exit code or signal name) via POST_STOP_EXIT_CODE_ENV_VAR.
        // If that status is a crash and we are in post-update probation, count
        // it and roll back to the known-good binary once the crash threshold is
        // reached — instead of performing a normal update. This needs no network
        // call, so the crash/rollback path never depends on GitHub being
        // reachable.
        if let Some(status) = rollback::post_stop_status_from_env() {
            match rollback::handle_post_stop(&status, current_version) {
                rollback::PostStopOutcome::Proceed => {
                    // Not a probation crash (clean/voluntary stop, no probation,
                    // or a stale marker): fall through to the normal update flow.
                }
                rollback::PostStopOutcome::NotChargedToProbation {
                    stopped_version,
                    probation_version,
                } => {
                    // #6700: the stopped process is attributed to a version
                    // an install replaced while it ran, so its crash says
                    // nothing about the version on probation. Said on stderr
                    // so the journal shows why the count was left alone.
                    stderr_line!(
                        "Freenet: the node that stopped (status {status}) is recorded as \
                         {stopped_version}, started before {probation_version} was installed; not \
                         counting this stop against {probation_version}'s post-update probation."
                    );
                    tracing::warn!(
                        stopped_version = %stopped_version,
                        probation_version = %probation_version,
                        node_stop_status = %status,
                        "Crash of a replaced process not charged to probation (#6700)"
                    );
                    // Exit exactly as after a recorded crash: no update check
                    // and no install. Only the count differs from before
                    // #6700; what this run DOES is unchanged, so a release
                    // that has not run yet is never replaced from here.
                    std::process::exit(EXIT_CODE_ALREADY_UP_TO_DATE);
                }
                rollback::PostStopOutcome::CrashRecorded { crash_count } => {
                    // Critical brick-safety signal: emit on stderr even under
                    // --quiet (the supervisor routes it to the journal/log).
                    stderr_line!(
                        "Freenet {current_version}: crash {crash_count}/{} during post-update \
                         probation (node stop status {status}); not updating, will auto-roll-back \
                         if it keeps crashing.",
                        rollback::ROLLBACK_CRASH_THRESHOLD,
                    );
                    tracing::warn!(
                        version = current_version,
                        crash_count,
                        node_stop_status = %status,
                        threshold = rollback::ROLLBACK_CRASH_THRESHOLD,
                        "Post-update probation crash recorded (#4073)"
                    );
                    // Exit "already up to date" so the supervisor backs off and
                    // restarts the same binary rather than treating this as a
                    // successful update.
                    std::process::exit(EXIT_CODE_ALREADY_UP_TO_DATE);
                }
                rollback::PostStopOutcome::RolledBack {
                    restored_version,
                    bad_version,
                } => {
                    stderr_line!(
                        "Freenet auto-rollback (#4073): version {bad_version} crash-looped after \
                         an update; restored known-good {restored_version} and pinned {bad_version} \
                         as known-bad on this node so it will not be re-applied automatically."
                    );
                    tracing::error!(
                        bad_version = %bad_version,
                        restored_version = %restored_version,
                        "Auto-rolled back a crash-looping update (#4073)"
                    );
                    // Exit success so the supervisor restarts the restored binary.
                    std::process::exit(0);
                }
                rollback::PostStopOutcome::RollbackUnavailable { reason } => {
                    stderr_line!(
                        "Freenet auto-rollback (#4073) could not run ({reason}); leaving the node \
                         to the supervisor's own crash limiter / operator. Run `freenet update \
                         --force` once a fixed release is available."
                    );
                    tracing::error!(reason = %reason, "Auto-rollback unavailable (#4073)");
                    std::process::exit(EXIT_CODE_ALREADY_UP_TO_DATE);
                }
            }
        }

        // #6664: a node started with `--disable-auto-update` must not be
        // updated by the run its supervisor starts after it exits. Checked
        // AFTER the crash-loop rollback above on purpose: restoring the
        // previous binary is not an update, and it protects the node. Exits
        // before any network call or state write, as "already up to date",
        // which every supervisor already treats as nothing to do.
        if opt_out_refuses(
            self.force,
            rollback::post_stop_status_present(),
            super::auto_update::auto_update_opted_out,
        ) {
            // The node records the opt-out for the flag or a dirty build; this
            // is the same binary, so its own build says which can apply.
            let why = if env!("GIT_DIRTY").is_empty() {
                "it was started with --disable-auto-update"
            } else {
                "it was started with --disable-auto-update or is a modified build"
            };
            stderr_line!(
                "Freenet {current_version}: auto-update is disabled for this binary ({why}), \
                 so the update run after the node stopped installs nothing. Run `freenet \
                 update` yourself to update it (#6664)."
            );
            tracing::warn!(
                version = current_version,
                "Post-exit update skipped: auto-update is disabled on this node (#6664)"
            );
            std::process::exit(EXIT_CODE_ALREADY_UP_TO_DATE);
        }

        if !self.quiet {
            println!("Current version: {}", current_version);
            println!("Checking for updates...");
        }

        // #5102: resolve the tag over the quota-free `releases/latest` redirect.
        // The REST asset list is fetched further down, ONLY once we know an
        // install is actually going to happen — so the two overwhelmingly common
        // outcomes of this command now cost zero api.github.com quota:
        //   * "already up to date", which the systemd `ExecStopPost` hook reaches
        //     on EVERY non-clean node exit (so a crash-looping node used to burn
        //     REST quota once per crash), and
        //   * `--check`, which never installs by definition.
        // `--check` installs nothing, so it never touches the cooldown.
        let hold_on_skip = holds_on_skip(self.check);
        let latest_tag = match probe_latest_tag(self.force, self.quiet, hold_on_skip).await {
            Ok(tag) => tag,
            Err(e) => {
                // The tag could not be learned. If the node staged a release
                // before exiting, that is the one this run was for: hold it,
                // without counting a failure, since nothing was attempted
                // (#5799).
                if hold_on_skip {
                    hold_staged_release(&e);
                }
                return Err(e);
            }
        };
        // `latest_tag` is the tag verbatim (`v0.2.118`); `latest_version` is its
        // semver part. Both are kept: the version is what we compare and what
        // the rollback/pin bookkeeping keys on, while the RAW tag is what
        // addresses the release. Deriving the URL by re-adding a `v` instead
        // would 404 for any tag the strip/re-add round trip does not reproduce.
        let latest_version = super::auto_update::version_from_tag(&latest_tag);
        if !self.quiet {
            println!("Latest version: {}", latest_version);
        }

        // Use semver for proper version comparison
        let current_ver =
            Version::parse(current_version).context("Failed to parse current version as semver")?;
        let latest_ver =
            Version::parse(latest_version).context("Failed to parse latest version as semver")?;

        if !self.force && latest_ver <= current_ver {
            if !self.quiet {
                println!("You are already running the latest version.");
            }
            // Confirming the binary is already current is as strong a
            // recovery signal as a successful install: any accumulated
            // failure counter from prior doomed attempts should clear
            // here, otherwise a user who hit the MAX_UPDATE_FAILURES
            // lockout and then updated via an external channel (apt,
            // homebrew, Windows installer) would stay permanently
            // locked out, since subsequent `freenet update` invocations
            // take this `AlreadyUpToDate` branch without ever touching
            // the counter (skeptical-review H1 on PR #3941).
            super::auto_update::clear_update_failures();
            // We are at (or ahead of) the latest release, so there is no failing
            // target install to gate anymore — clear the per-version
            // install-failure counter too (#4073).
            super::rollback::clear_install_failures();
            // Nor is any release cooling down after failed attempts (#5799).
            super::rollback::clear_update_cooldown();
            // Nothing to install, so nothing staged in advance (#5790) is useful.
            staged::discard();
            // Exit with a distinct code so the service wrapper knows no update
            // was performed and can skip the unnecessary restart.
            std::process::exit(EXIT_CODE_ALREADY_UP_TO_DATE);
        }

        if self.check {
            if latest_ver > current_ver && !self.quiet {
                println!(
                    "Update available: {} -> {}",
                    current_version, latest_version
                );
            }
            return Ok(());
        }

        // #4073: refuse to (re-)install a version that is locally BLOCKED, unless
        // the operator explicitly forces it. Two independent reasons:
        //   * crash-loop known-bad pin — the version installed and then
        //     crash-looped; this stops update → crash → revert → re-update.
        //   * install-failure gate — the version has failed to install
        //     (checksum / signature / download / extract) too many times; this
        //     stops detect → exit 42 → failed install → restart → re-detect.
        // A strictly-newer release (a fix) matches neither and installs normally.
        if !self.force
            && (rollback::is_version_pinned_bad(latest_version)
                || rollback::is_version_install_gated(latest_version))
        {
            if !self.quiet {
                println!(
                    "Version {latest_version} is locally blocked on this node (crash-loop known-bad \
                     pin or repeated install failures); refusing to (re-)install it. Run \
                     `freenet update --force` to override."
                );
            }
            tracing::warn!(
                version = latest_version,
                "Refusing to install a locally-blocked version (known-bad pin or install-failure \
                 gate) (#4073)"
            );
            // Behave like 'already up to date' so a supervisor does not
            // restart-loop trying to apply the bad version: there is nothing
            // safe to install.
            super::auto_update::clear_update_failures();
            std::process::exit(EXIT_CODE_ALREADY_UP_TO_DATE);
        }

        // #5799: staging and the updater share one byte budget per node per
        // day. Checked before the asset list is requested, unless a
        // staged copy can be installed without downloading the archive.
        let meter = match updater_meter_at(
            super::auto_update::state_dir().as_deref(),
            budget_limits(self.force, rollback::post_stop_status_present()),
            &std::time::SystemTime::now,
        ) {
            Some(meter) => meter,
            None if staged::is_staged(&latest_tag) => staged::ByteMeter::new(0),
            None => exit_for_spent_budget(latest_version, "today's download budget is spent"),
        };
        if !self.quiet {
            println!("Downloading update...");
        }
        // #5102: only NOW do we spend an api.github.com request, because only now
        // do we need the asset list (names + download URLs, including the
        // gnu→musl fallback search and the macOS DMG lookup). Requested by exact
        // tag rather than `/releases/latest` so we install the release we just
        // decided about, even if a newer one is published in between.
        let latest = match fetch_release_assets(&latest_tag, self.quiet).await {
            Ok(latest) => latest,
            Err(e) => {
                note_install_failure(latest_version, &format!("{e:#}"));
                return Err(e);
            }
        };
        // #4073 per-target-version install-failure gate. Count a DETERMINISTIC
        // install failure of this version — a checksum mismatch or invalid
        // release signature (`ReleaseVerificationError`) — toward the gate. After
        // INSTALL_FAILURE_GATE_THRESHOLD such failures of the SAME version, the
        // node's update detection and the installer stop acting on it (see
        // `rollback::is_version_install_gated`), breaking the
        // detect → exit 42 → failed install → restart loop a bad
        // manifest/checksum/signature would otherwise sustain indefinitely.
        //
        // TRANSIENT failures (GitHub/download outage, a still-propagating
        // checksum manifest, extraction/disk errors) are deliberately NOT
        // counted: they self-resolve, and gating on them would permanently
        // suppress a perfectly good release after a brief outage. A successful
        // install clears the counter (we have moved forward).
        //
        // On the macOS DMG-swap path `download_and_install` exits the process on
        // success and never returns here; a swallowed bundle FAILURE returns
        // `BundleSkipped { verification_failure }`, which carries the same
        // deterministic-vs-transient distinction.
        let install_result = self
            .download_and_install(&latest, current_version, &meter)
            .await;
        // Transient failures cool the release down rather than gating it.
        // That DELIBERATELY includes the fail-closed "missing artifact"
        // refusals (absent SHA256SUMS.txt, no manifest entry for our asset,
        // absent .sig when required): a MISSING manifest/entry is the canonical
        // release-PROPAGATION race (assets upload after the tag is live), so
        // gating it could permanently suppress a good release polled seconds
        // early. Only a PRESENT-but-WRONG artifact is an unambiguous
        // bad-release signal, gated via ReleaseVerificationError. The cooldown
        // (#5799) always expires; without it a node that cannot download the
        // release restarts, detects it and exits for it again within minutes.
        match install_record(&install_result) {
            InstallRecord::Clear => {
                super::rollback::clear_install_failures();
                super::rollback::clear_update_cooldown();
                // The staged copy (#5790) has served its purpose. Kept on any
                // failure, so the next attempt need not download it again.
                staged::discard();
            }
            InstallRecord::Gate => super::rollback::record_install_failure(latest_version),
            InstallRecord::CoolDown(error) => note_install_failure(latest_version, &error),
            InstallRecord::Hold(error) => exit_for_spent_budget(latest_version, &error),
        }
        install_result.map(|_| ())
    }

    async fn download_and_install(
        &self,
        release: &Release,
        current_version: &str,
        meter: &staged::ByteMeter<'_>,
    ) -> Result<InstallOutcome> {
        let expected_version = Version::parse(super::auto_update::version_from_tag(
            &release.tag_name,
        ))
        .with_context(|| {
            format!(
                "Failed to parse target release tag {} as semver",
                release.tag_name
            )
        })?;
        let current_ver =
            Version::parse(current_version).context("Failed to parse current version as semver")?;
        if !self.force && expected_version <= current_ver {
            return Err(ReleaseVerificationError(format!(
                "Refusing non-upgrade install: target version {expected_version} is not newer \
                 than current version {current_ver}."
            ))
            .into());
        }

        // macOS DMG-swap path: when running from inside a .app bundle,
        // in-place binary replacement would invalidate the bundle's code
        // signature and Gatekeeper would refuse to launch the result on
        // next login. Instead we download the signed+notarized DMG and
        // hand off to a detached updater script that swaps the whole
        // bundle once this process exits. See fn maybe_perform_bundle_update.
        #[cfg(target_os = "macos")]
        {
            // Detect the bundle context once up front so the error arm
            // can tell the difference between "not in a bundle, fall
            // through to binary-replace" and "in a bundle, DMG-swap
            // failed, abort to protect the signature". Falling through
            // on error would overwrite Contents/MacOS/freenet-bin and
            // invalidate the bundle's code signature, bricking the app
            // on next Gatekeeper check (per Codex P1 and code-first
            // review on this PR).
            let running_in_bundle = std::env::current_exe()
                .ok()
                .and_then(|exe| super::service::macos_app_bundle_path(&exe))
                .is_some();

            match self
                .maybe_perform_bundle_update(release, &expected_version, meter)
                .await
            {
                Ok(true) => {
                    tracing::info!("DMG-swap update staged for release {}", release.tag_name);
                    if !self.quiet {
                        println!("Bundle update staged. Freenet will relaunch shortly.");
                    }
                    // SCOPE NOTE (#4073): crash-loop auto-rollback is binary-level
                    // (snapshot the previous binary, restore it on a crash loop).
                    // It deliberately does NOT cover the macOS .app DMG-swap path:
                    // reverting a bundle means retaining and re-swapping a whole
                    // signed+notarized .app via the detached updater, a separate
                    // mechanism out of scope here. We therefore exit BEFORE arming
                    // probation — no probation marker is created for a bundle
                    // update, so the post-stop handler (reached if a macOS
                    // supervisor forwards the exit code) simply finds no marker and
                    // proceeds normally, exactly as before this change. A
                    // crash-looping DMG release is still bounded by the wrapper's
                    // own consecutive-failure cap, unchanged. Bundle rollback is
                    // tracked as future work.
                    //
                    // This exit also skips run_async's clear of the #5799
                    // cooldown record. Harmless: the record is for the
                    // version now installed, which no trigger waits for, and
                    // the next successful tag lookup removes it as stale.
                    std::process::exit(EXIT_CODE_BUNDLE_UPDATE_STAGED);
                }
                Ok(false) => {
                    // Not running inside a .app bundle (cargo run, raw
                    // binary install, dev build): fall through to the
                    // standard in-place binary replacement path below.
                }
                Err(e) if running_in_bundle => {
                    // Running in a bundle AND the DMG-swap failed. Do
                    // NOT fall through: binary-replace would corrupt the
                    // signature and break Gatekeeper on next boot. Log
                    // and return so the user stays on the working old
                    // version; the next auto-update cycle can retry.
                    tracing::warn!(
                        "DMG-swap bundle update failed for {}: {:#}. Skipping update to preserve code signature.",
                        release.tag_name,
                        e
                    );
                    if !self.quiet {
                        stderr_line!(
                            "Bundle update failed: {e:#}. Skipping update to avoid corrupting the signed bundle. Next attempt will retry."
                        );
                    }
                    // No update was installed. Surface as a bundle-skip carrying
                    // whether the cause was a deterministic DMG checksum,
                    // signature, or binary version failure (counts toward the
                    // gate, #4073) vs a transient one (leaves the gate
                    // unchanged), even though we exit 0 to protect the signed
                    // bundle.
                    let verification_failure = is_release_verification_failure(&e);
                    return Ok(InstallOutcome::BundleSkipped {
                        verification_failure,
                        reason: format!("{e:#}"),
                    });
                }
                Err(e) => {
                    // Not in a bundle: safe to fall through to binary-
                    // replace. Log the bundle-attempt failure for
                    // diagnosability; continue with the standard path.
                    if !self.quiet {
                        stderr_line!(
                            "Bundle update check failed ({e:#}); continuing with in-place binary replacement."
                        );
                    }
                }
            }
        }

        let target = get_target_triple();
        let freenet_asset_name = staged::freenet_asset_name();
        let fdev_asset_name = staged::fdev_asset_name();

        let freenet_asset = release
            .assets
            .iter()
            .find(|a| a.name == freenet_asset_name)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "No binary available for your platform ({}). Available assets: {}",
                    target,
                    release
                        .assets
                        .iter()
                        .map(|a| a.name.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            })?;

        let fdev_asset = release.assets.iter().find(|a| a.name == fdev_asset_name);

        // Download the SHA256SUMS.txt manifest AND authenticate it with the
        // baked-in release public key before trusting any hash inside it.
        //
        // Order matters: the signature authenticates the *manifest*, then the
        // fail-closed `required_checksum` gate below verifies the *binary*
        // against that now-trusted manifest. Without the signature step the
        // checksum gate only proves the binary matches whatever manifest was
        // served — which an attacker who can serve a manifest could forge.
        //
        // `download_and_verify_checksums` returns `None` when the manifest is
        // absent or its download failed (the fail-closed `required_checksum`
        // gate then refuses the install); it returns `Err` only for a
        // signature that is present-but-invalid (or absent when signatures
        // are required). That refusal, like the checksum gate, propagates out
        // of `download_and_install` BEFORE the `replace_binary` install step
        // (the only site that calls `record_update_failure`), so it is a
        // retryable `OtherFailure` (-> `NoChange`), never a
        // `MAX_UPDATE_FAILURES` lockout.
        //
        // #5790: the node normally downloaded the release before it exited, so
        // under systemd this runs inside `TimeoutStopSec` without a large
        // download. `staged::load` holds the cached files to the same
        // signature and checksum checks as a download, and returns `None`
        // (falling back to downloading) for anything missing or wrong.
        let temp_dir = tempfile::tempdir().context("Failed to create temp directory")?;
        let mut staged_in_use = false;
        let (mut checksums, mut freenet_archive_path, mut staged_fdev) =
            match staged::load(release, self.quiet).await {
                Some(staged) => {
                    staged_in_use = true;
                    // Not gated on --quiet: one line per update, and the
                    // release canary's evidence that the cache is used. Not
                    // `eprintln!`, which panics if stderr is closed.
                    #[allow(clippy::let_underscore_must_use)]
                    let _ = writeln!(
                        io::stderr(),
                        "Installing {} from the update downloaded in advance.",
                        release.tag_name
                    );
                    (
                        Some(staged.checksums),
                        staged.freenet_archive,
                        staged.fdev_archive,
                    )
                }
                None => {
                    let checksums = self.download_and_verify_checksums(release).await?;
                    let path = temp_dir.path().join(&freenet_asset_name);
                    download_file(
                        &freenet_asset.browser_download_url,
                        &path,
                        self.quiet,
                        meter,
                    )
                    .await?;
                    (checksums, path, None)
                }
            };

        // Fail-closed checksum gate. A missing manifest, a missing entry
        // for our asset, or a hash mismatch all REFUSE the install. This
        // matches the macOS DMG path (`maybe_perform_bundle_update`), which
        // already refuses unverified installs. The error propagates out of
        // `download_and_install` BEFORE the `replace_binary` install step
        // below — the only site that calls `record_update_failure` — so a
        // verification failure is classified as a retryable `OtherFailure`
        // (-> `NoChange`), NOT counted toward the `MAX_UPDATE_FAILURES`
        // lockout. A transiently-missing manifest therefore retries under
        // the existing exponential backoff rather than permanently
        // disabling auto-update.
        let expected_hash = required_checksum(checksums.as_ref(), &freenet_asset_name)?;
        if !self.quiet {
            println!("Verifying freenet checksum...");
        }
        // Hash and extract one private copy, so the bytes extracted are the
        // bytes that were checked.
        let freenet_archive =
            match verified_archive_copy(&freenet_archive_path, expected_hash, temp_dir.path()) {
                Ok(archive) => archive,
                // The staged cache could not be copied (a full disk): drop it and
                // install from a fresh download instead of failing every run on
                // the same cached file. A checksum mismatch is not retried here.
                Err(e) if staged_in_use && !is_release_verification_failure(&e) => {
                    tracing::warn!(
                        error = %format!("{e:#}"),
                        "Could not copy the staged download; discarding it and downloading again"
                    );
                    staged::discard();
                    checksums = self.download_and_verify_checksums(release).await?;
                    staged_fdev = None;
                    freenet_archive_path = temp_dir.path().join(&freenet_asset_name);
                    download_file(
                        &freenet_asset.browser_download_url,
                        &freenet_archive_path,
                        self.quiet,
                        meter,
                    )
                    .await?;
                    let expected_hash = required_checksum(checksums.as_ref(), &freenet_asset_name)?;
                    verified_archive_copy(&freenet_archive_path, expected_hash, temp_dir.path())?
                }
                Err(e) => return Err(e),
            };

        // Use a subdirectory per archive to avoid filename collisions
        let freenet_extract_dir = temp_dir.path().join("freenet");
        fs::create_dir_all(&freenet_extract_dir)?;
        let extracted_freenet = extract_binary_from(
            freenet_archive,
            &freenet_archive_path,
            &freenet_extract_dir,
            "freenet",
            Some(&expected_version),
        )?;

        let current_exe = std::env::current_exe().context("Failed to get current executable")?;

        // #4073 crash-loop auto-rollback: decide the rollback target BEFORE
        // overwriting the live binary. `prepare_known_good_for_install` computes
        // the snapshot blob AND its matching version label together, so they can
        // never diverge: a genuine chained in-probation install keeps the
        // existing known-good; anything else (no marker, a stale marker, or an
        // externally-deleted blob) snapshots the about-to-be-replaced binary
        // fresh and labels it the version we're replacing. A capture failure
        // (e.g. disk full) does not block the update — it just means no rollback
        // safety net for this cycle.
        let known_good = match rollback::prepare_known_good_for_install(
            current_version,
            &current_exe,
        ) {
            Ok(prepared) => Some(prepared),
            Err(e) => {
                // NOT gated on `--quiet` (#5244). This is one of the two states
                // where #4073's brick-safety machinery is silently OFF: the
                // update is about to land with no rollback target, so a release
                // that then crash-loops cannot be reverted. `--quiet` must mean
                // "be less chatty", never "do not record safety events".
                // Belt-and-braces alongside the subscriber installed in
                // `freenet_main`, so this survives a later refactor that drops
                // the subscriber. Matches `handle_post_stop`'s precedent above.
                stderr_line!(
                    "Freenet: failed to snapshot the known-good binary for crash-loop \
                     rollback: {e}. PROCEEDING WITHOUT ROLLBACK PROTECTION for this update — if \
                     this version crash-loops it will NOT be auto-reverted. Check the \
                     permissions and free space on the Freenet state directory."
                );
                tracing::warn!(error = %e, "Failed to capture known-good rollback binary (#4073)");
                None
            }
        };

        // The failure-counter record/clear is scoped to the install step
        // specifically, NOT to any earlier download / checksum / extract
        // failure. Those are transient (transient GitHub outage, flaky
        // connection, bad mirror) and are already retried under
        // `check_if_update_available`'s own exponential backoff. Counting
        // them toward the MAX_UPDATE_FAILURES lockout would permanently
        // disable auto-update after a brief network hiccup (Codex P1 on
        // PR #3941). Only genuine install-stage failures (AV lock,
        // read-only install dir, permission-denied) should accumulate.
        match replace_binary(&extracted_freenet, &current_exe) {
            Ok(()) => {
                super::auto_update::clear_update_failures();
            }
            Err(e) => {
                super::auto_update::record_update_failure();
                return Err(e);
            }
        }

        // Arm crash-loop rollback for the freshly-installed version. Skipped
        // when we have no known-good binary to fall back to, so we never
        // advertise a rollback target we cannot honour. A failure to persist the
        // probation marker (full/unwritable state dir) does NOT fail the update
        // — the binary is already installed — but it MUST be surfaced, since the
        // new version then has no rollback protection.
        if let Some((meta, previous_version)) = known_good {
            if let Err(e) = rollback::begin_probation(
                release.tag_name.trim_start_matches('v'),
                &previous_version,
                &current_exe,
                &meta,
            ) {
                // NOT gated on `--quiet` — see the sibling above (#5244).
                // The update HAS landed and the probation marker is absent, so
                // the post-stop hook will find nothing to count and this
                // version can crash-loop indefinitely without being reverted.
                stderr_line!(
                    "Freenet: installed the update but FAILED TO ARM crash-loop rollback \
                     protection: {e}. If this version crash-loops it will NOT be auto-reverted. \
                     Check the permissions and free space on the Freenet state directory."
                );
                tracing::warn!(error = %e, "Failed to arm crash-loop rollback probation (#4073)");
            }
        }

        if !self.quiet {
            println!(
                "Successfully updated freenet to version {}",
                release.tag_name.trim_start_matches('v')
            );
        }

        // Check if service file needs updating (for users who installed before v0.1.75).
        // Before fdev (#5790): fdev may still need a download, and under
        // systemd's `TimeoutStopSec` a slow one can be killed; the unit refresh
        // must not depend on it finishing.
        if let Err(e) = ensure_service_file_updated(&current_exe, self.quiet) {
            if !self.quiet {
                stderr_line!(
                    "Warning: Failed to update service file: {}. \
                     Run 'freenet service install' to update manually.",
                    e
                );
            }
        }

        // Download and install fdev alongside freenet.
        // All fdev failures are non-fatal — a failed fdev update must never
        // prevent the service restart that follows.
        if let Some(fdev_asset) = fdev_asset {
            if !self.quiet {
                println!("Downloading fdev...");
            }
            self.try_update_fdev(
                fdev_asset,
                &fdev_asset_name,
                &checksums,
                (temp_dir.path(), meter),
                staged_fdev,
                &current_exe,
            )
            .await;
        } else if !self.quiet {
            stderr_line!("Warning: fdev not found in release assets. Skipping fdev update.");
        }

        // Automatically restart service if running
        // Note: When called from ExecStopPost or wrapper script, we should NOT restart
        // because systemd/launchd will restart the service automatically.
        // The quiet flag indicates automated context where we skip manual restart.
        if !self.quiet {
            #[cfg(target_os = "linux")]
            {
                if is_systemd_service_active() {
                    println!("Restarting Freenet service...");
                    let status = Command::new("systemctl")
                        .args(["--user", "restart", "freenet"])
                        .status();
                    match status {
                        Ok(s) if s.success() => println!("Service restarted successfully."),
                        Ok(_) => stderr_line!(
                            "Warning: Failed to restart service. Run 'freenet service restart' manually."
                        ),
                        Err(e) => stderr_line!(
                            "Warning: Failed to restart service: {}. Run 'freenet service restart' manually.",
                            e
                        ),
                    }
                }
            }

            #[cfg(target_os = "macos")]
            {
                if is_launchd_service_active() {
                    println!("Restarting Freenet service...");
                    // launchctl doesn't have a restart command, so stop + start
                    if let Err(e) = Command::new("launchctl")
                        .args(["stop", "org.freenet.node"])
                        .status()
                    {
                        stderr_line!("Warning: failed to stop service: {e}");
                    }
                    let status = Command::new("launchctl")
                        .args(["start", "org.freenet.node"])
                        .status();
                    match status {
                        Ok(s) if s.success() => println!("Service restarted successfully."),
                        Ok(_) => stderr_line!(
                            "Warning: Failed to restart service. Run 'freenet service restart' manually."
                        ),
                        Err(e) => stderr_line!(
                            "Warning: Failed to restart service: {}. Run 'freenet service restart' manually.",
                            e
                        ),
                    }
                }
            }

            #[cfg(target_os = "windows")]
            {
                if is_windows_wrapper_running() {
                    println!("Restarting Freenet service...");
                    // Kill the old wrapper + node child, then start a new
                    // wrapper with the updated binary. Targets only the
                    // service's own processes by command line so an unrelated
                    // freenet.exe is never killed (issue #4205).
                    super::service::kill_freenet_service_processes();
                    // Brief pause to ensure the old process is fully stopped
                    std::thread::sleep(std::time::Duration::from_secs(2));
                    let status = Command::new(&current_exe)
                        .args(["service", "start"])
                        .status();
                    match status {
                        Ok(s) if s.success() => println!("Service restarted successfully."),
                        Ok(_) => stderr_line!(
                            "Warning: Failed to restart service. Run 'freenet service start' manually."
                        ),
                        Err(e) => stderr_line!(
                            "Warning: Failed to restart service: {}. Run 'freenet service start' manually.",
                            e
                        ),
                    }
                }
            }
        }

        Ok(InstallOutcome::Installed)
    }

    /// Download `SHA256SUMS.txt` and `SHA256SUMS.txt.sigset`, returning the
    /// parsed checksums only after the manifest has been authenticated against
    /// the baked-in hybrid key sets (`release_keys`,
    /// `REQUIRE_RELEASE_SIGNATURE = true`).
    ///
    /// Returns:
    ///   * `Ok(Some(checksums))` when the manifest and signature were downloaded
    ///     and authenticated; callers feed this into the fail-closed
    ///     `required_checksum` gate.
    ///   * `Ok(None)` when the manifest asset is absent, or its download failed.
    ///     The caller's `required_checksum` gate turns this into a fail-closed
    ///     refusal for the freenet binary (and a skip for best-effort fdev).
    ///   * `Err` when the signature is invalid (tampering / wrong key), the
    ///     signature asset could not be downloaded, or `SHA256SUMS.txt.sigset`
    ///     is absent. All are fail-closed refusals; a missing signature stays a
    ///     plain retryable error (not a `ReleaseVerificationError`) so a
    ///     release-propagation race retries under cooldown instead of gating
    ///     the version permanently.
    ///
    /// The signature is verified over the EXACT bytes the checksums are parsed
    /// from (same in-memory buffer), so there is no time-of-check/time-of-use
    /// gap between "what was authenticated" and "what is trusted".
    async fn download_and_verify_checksums(&self, release: &Release) -> Result<Option<Checksums>> {
        let Some(checksums_asset) = release.assets.iter().find(|a| a.name == MANIFEST_ASSET) else {
            // No manifest at all. Leave the fail-closed `required_checksum`
            // gate to refuse the binary install; nothing to authenticate.
            return Ok(None);
        };

        if !self.quiet {
            println!("Downloading checksums...");
        }
        let manifest_bytes = match download_bytes(&checksums_asset.browser_download_url).await {
            Ok(bytes) => bytes,
            Err(e) => {
                tracing::warn!("Failed to download checksums: {e:#}");
                if !self.quiet {
                    stderr_line!("Warning: Failed to download checksums: {e:#}.");
                }
                return Ok(None);
            }
        };

        // Fetch the detached signature when the release published one. If the
        // asset exists but cannot be fetched, refuse rather than silently
        // downgrading to an unverified install — a signed manifest whose
        // signature we merely failed to retrieve must not be trusted.
        // Only the hybrid signature set is read. The legacy raw-Ed25519
        // `SHA256SUMS.txt.sig` is still published for older nodes and the
        // scripts, but this binary does not trust it on its own (#6564).
        let signature = match release.assets.iter().find(|a| a.name == SIGSET_ASSET) {
            Some(sig_asset) => Some(
                download_bytes(&sig_asset.browser_download_url)
                    .await
                    .with_context(|| {
                        format!("Failed to download release signature {SIGSET_ASSET}")
                    })?,
            ),
            None => None,
        };

        verify_release_manifest_signature(&manifest_bytes, signature.as_deref(), self.quiet)?;

        Ok(Some(Checksums::parse(&String::from_utf8_lossy(
            &manifest_bytes,
        ))))
    }

    /// Try to update fdev, printing warnings on failure. Never returns an error —
    /// fdev update failures must not prevent the caller from continuing with
    /// service file updates and service restarts.
    async fn try_update_fdev(
        &self,
        asset: &Asset,
        asset_name: &str,
        checksums: &Option<Checksums>,
        (temp_dir, meter): (&Path, &staged::ByteMeter<'_>),
        staged_archive: Option<PathBuf>,
        freenet_exe: &Path,
    ) {
        let archive_path = match staged_archive {
            Some(path) => path,
            None => {
                let path = temp_dir.join(asset_name);
                if let Err(e) =
                    download_file(&asset.browser_download_url, &path, self.quiet, meter).await
                {
                    if !self.quiet {
                        stderr_line!(
                            "Warning: Failed to download fdev: {e:#}. Skipping fdev update."
                        );
                    }
                    return;
                }
                path
            }
        };

        // Fail-closed, like the freenet binary: never install fdev
        // unverified. Because fdev updates are best-effort (they must never
        // block the service-file update or restart that follows the freenet
        // install), a missing/failed checksum here SKIPS the fdev update
        // rather than aborting the whole run.
        let fdev_archive = match required_checksum(checksums.as_ref(), asset_name) {
            Ok(expected_hash) => {
                if !self.quiet {
                    println!("Verifying fdev checksum...");
                }
                match verified_archive_copy(&archive_path, expected_hash, temp_dir) {
                    Ok(archive) => archive,
                    Err(e) => {
                        if !self.quiet {
                            stderr_line!(
                                "Warning: fdev checksum verification failed: {}. Skipping fdev update.",
                                e
                            );
                        }
                        return;
                    }
                }
            }
            Err(e) => {
                if !self.quiet {
                    stderr_line!("Warning: {} Skipping fdev update.", e);
                }
                return;
            }
        };

        let extract_dir = temp_dir.join("fdev");
        if let Err(e) = fs::create_dir_all(&extract_dir) {
            if !self.quiet {
                stderr_line!(
                    "Warning: Failed to create fdev extract directory: {}. Skipping fdev update.",
                    e
                );
            }
            return;
        }

        // fdev carries its own crate version independent of freenet's release
        // tag, so skip the release-tag version equality check here.
        let extracted_fdev =
            match extract_binary_from(fdev_archive, &archive_path, &extract_dir, "fdev", None) {
                Ok(path) => path,
                Err(e) => {
                    if !self.quiet {
                        stderr_line!(
                            "Warning: Failed to extract fdev: {}. Skipping fdev update.",
                            e
                        );
                    }
                    return;
                }
            };

        // Install fdev next to the freenet binary
        let Some(install_dir) = freenet_exe.parent() else {
            if !self.quiet {
                stderr_line!("Warning: Cannot determine install directory. Skipping fdev update.");
            }
            return;
        };

        #[cfg(target_os = "windows")]
        let fdev_dest = install_dir.join("fdev.exe");
        #[cfg(not(target_os = "windows"))]
        let fdev_dest = install_dir.join("fdev");

        if let Err(e) = replace_binary(&extracted_fdev, &fdev_dest) {
            if !self.quiet {
                stderr_line!(
                    "Warning: Failed to update fdev: {}. You can update it manually with: curl -fsSL https://freenet.org/install.sh | sh",
                    e
                );
            }
        } else if !self.quiet {
            println!("Successfully updated fdev.");
        }
    }

    /// macOS DMG-swap update. Invoked from `download_and_install` when we
    /// detect we're running inside a .app bundle. Downloads the new
    /// `Freenet-<version>.dmg`, verifies its checksum against
    /// SHA256SUMS.txt, mounts it, stages the new bundle in
    /// `~/Library/Caches/Freenet/staging/Freenet.app`, and spawns the
    /// detached `macos-bundle-updater.sh` script which waits for the
    /// running process to exit and then swaps the bundle.
    ///
    /// Returns:
    ///   Ok(true)  update was staged; caller should exit with
    ///             EXIT_CODE_BUNDLE_UPDATE_STAGED
    ///   Ok(false) not running in a bundle; caller should use the
    ///             standard binary-replacement flow instead
    ///   Err       failed; caller may fall back to binary replacement
    #[cfg(target_os = "macos")]
    async fn maybe_perform_bundle_update(
        &self,
        release: &Release,
        expected_version: &Version,
        meter: &staged::ByteMeter<'_>,
    ) -> Result<bool> {
        let current_exe = std::env::current_exe()
            .context("Failed to resolve current executable for bundle-update check")?;
        let Some(bundle_path) = super::service::macos_app_bundle_path(&current_exe) else {
            return Ok(false);
        };

        let dmg_asset_name = macos_dmg_asset_name(&release.tag_name);
        let dmg_asset = release
            .assets
            .iter()
            .find(|a| a.name == dmg_asset_name)
            .ok_or_else(|| anyhow::anyhow!("No DMG asset named {} in release", dmg_asset_name))?;

        // Acquire a flock on a lockfile in the cache dir so two concurrent
        // updates (e.g. tray "Check for Updates" racing with auto-update)
        // can't stomp each other's staging directories and leave the user
        // with no /Applications/Freenet.app (skeptical review H1).
        let _update_lock = acquire_update_lock()?;

        // Authenticate the manifest signature before trusting any DMG
        // checksum, exactly like the Linux/Windows binary path. Apple
        // notarization only proves Apple accepted *some* bundle — it does NOT
        // bind the DMG to this release's manifest, so without this an attacker
        // who can serve the release assets could pair a forged SHA256SUMS.txt
        // with an older/wrong but still-notarized DMG (a downgrade) and pass
        // the checksum gate. A present-but-invalid signature returns Err here;
        // the macOS caller treats that as "skip this update and retry next
        // cycle" (never a lockout, and never a fall-through to binary-replace
        // that would corrupt the signed bundle).
        let checksums = self.download_and_verify_checksums(release).await?;

        let scratch = tempfile::tempdir().context("Failed to create temp directory")?;
        let dmg_path = scratch.path().join(&dmg_asset_name);
        download_file(
            &dmg_asset.browser_download_url,
            &dmg_path,
            self.quiet,
            meter,
        )
        .await?;

        // Require checksum verification for bundle updates. Unverified
        // DMG install is a supply-chain risk that macOS Gatekeeper alone
        // should not have to mitigate. If SHA256SUMS.txt doesn't list
        // the DMG, abort rather than silently proceed (code-first,
        // skeptical M7).
        match checksums.as_ref().and_then(|c| c.get(&dmg_asset_name)) {
            Some(expected) => verify_checksum(&dmg_path, expected)?,
            None => anyhow::bail!(
                "No SHA256 checksum listed for {}; refusing unverified DMG install. \
                 Check that the release uploaded SHA256SUMS.txt covering the DMG asset.",
                dmg_asset_name
            ),
        }

        let mount_point = scratch.path().join("mount");
        std::fs::create_dir_all(&mount_point)?;
        hdiutil_attach(&dmg_path, &mount_point)?;
        // Scope guard: detach in every control-flow path below, including
        // `?` early returns from `ditto` spawn failure. Without this, the
        // volume stays mounted after the function returns and the tempdir
        // drop tries to remove_dir_all under a live mount, which at best
        // fails and at worst (if hdiutil is confused) could touch the
        // mounted contents.
        let detach_guard = MountDetachOnDrop {
            mount_point: mount_point.clone(),
        };

        let mounted_app = mount_point.join("Freenet.app");
        if !mounted_app.exists() {
            drop(detach_guard);
            anyhow::bail!(
                "DMG mounted at {} does not contain Freenet.app",
                mount_point.display()
            );
        }

        // Stage as a SIBLING of the target bundle, not in
        // ~/Library/Caches. The final `rename(2)` the updater script
        // performs must stay on the same APFS volume or the fallback
        // cp+rm is not crash-safe (skeptical review H2). Using a
        // hidden sibling also keeps the staging dir cleaned up even
        // if the updater crashes mid-flight — any `/Applications/.Freenet.app.staging.*`
        // leftover is obviously unrelated to the real install.
        let staged_app = bundle_staging_path(&bundle_path)?;
        if staged_app.exists() {
            std::fs::remove_dir_all(&staged_app)
                .context("Failed to clean previous staging directory")?;
        }
        if let Some(parent) = staged_app.parent() {
            std::fs::create_dir_all(parent)?;
        }

        // `ditto` preserves HFS+/APFS metadata and extended attributes
        // (including the code-signature bits and stapled notarization).
        // A plain `cp -R` would strip quarantine/notarization attrs and
        // Gatekeeper would then reject the bundle on next launch.
        let ditto = std::process::Command::new("/usr/bin/ditto")
            .arg(&mounted_app)
            .arg(&staged_app)
            .output()
            .context("Failed to spawn /usr/bin/ditto")?;
        drop(detach_guard);
        if !ditto.status.success() {
            anyhow::bail!(
                "ditto copy failed ({}): {}",
                ditto.status,
                String::from_utf8_lossy(&ditto.stderr).trim()
            );
        }

        // Verify that the staged app bundle contains a regular, in-bundle
        // `freenet-bin` reporting the target release version before handing it
        // off to the detached swap script. Uses `verify_binary_version` so we
        // do not alter permissions inside the signed bundle.
        let verify_result =
            ensure_regular_binary_in_root(&staged_app, &["Contents", "MacOS", "freenet-bin"])
                .and_then(|staged_bin| verify_binary_version(&staged_bin, Some(expected_version)));
        if let Err(e) = verify_result {
            if let Err(cleanup_err) = std::fs::remove_dir_all(&staged_app) {
                tracing::warn!(
                    error = %cleanup_err,
                    path = %staged_app.display(),
                    "Failed to remove rejected staged app bundle"
                );
            }
            return Err(e);
        }

        let script_path = write_updater_script()?;
        spawn_detached_updater(&script_path, &bundle_path, &staged_app)?;

        Ok(true)
    }
}

#[derive(serde::Deserialize, Debug)]
struct Release {
    tag_name: String,
    assets: Vec<Asset>,
}

#[derive(serde::Deserialize, Debug)]
struct Asset {
    name: String,
    browser_download_url: String,
}

/// SHA256 checksums parsed from SHA256SUMS.txt.
///
/// Accepts standard `sha256sum` lines (`<64-hex>  <filename>` or binary-mode
/// `<64-hex> *<filename>`), normalizes uppercase hex and an optional leading
/// UTF-8 BOM, ignores malformed lines, and marks duplicate entries for the
/// same filename as ambiguous (`None`) so `required_checksum` fails closed.
pub(super) struct Checksums {
    entries: std::collections::HashMap<String, Option<String>>,
}

impl Checksums {
    pub(super) fn parse(content: &str) -> Self {
        let mut entries = std::collections::HashMap::new();
        let content = content.strip_prefix('\u{feff}').unwrap_or(content);
        for line in content.lines() {
            // Format: "<64-hex>  <filename>" or "<64-hex> *<filename>"
            let parts: Vec<&str> = line.split_whitespace().collect();
            if parts.len() == 2
                && parts[0].len() == 64
                && parts[0].bytes().all(|b| b.is_ascii_hexdigit())
            {
                let hash = parts[0].to_ascii_lowercase();
                let filename = parts[1].strip_prefix('*').unwrap_or(parts[1]).to_string();
                entries
                    .entry(filename)
                    .and_modify(|slot: &mut Option<String>| *slot = None)
                    .or_insert_with(|| Some(hash));
            }
        }
        Self { entries }
    }

    pub(super) fn get(&self, filename: &str) -> Option<&str> {
        self.entries.get(filename).and_then(|s| s.as_deref())
    }
}

/// Resolve the latest release tag for the installer, without spending GitHub
/// REST API quota (#5102).
///
/// Replaces the old `/releases/latest` REST call. See
/// [`auto_update::GITHUB_LATEST_REDIRECT_URL`] for why the redirect endpoint is
/// used instead of `api.github.com`.
///
/// [`auto_update::GITHUB_LATEST_REDIRECT_URL`]: super::auto_update
async fn probe_latest_tag(force: bool, quiet: bool, hold_on_skip: bool) -> Result<String> {
    // Persistent local rate limit (#4073): this is the supervisor-side choke
    // point — the on-crash / on-update `freenet update` one-shot reaches GitHub
    // through here. It uses its OWN on-disk token bucket (the INSTALL bucket),
    // separate from the node's `get_latest_version` (NODE bucket), so the node —
    // which always runs first in a restart cycle — can never spend the
    // installer's tokens and starve a legitimate update. Because each `freenet
    // update` is a fresh process, an in-memory limiter would reset on every
    // restart and not bound a loop; the on-disk bucket holds the limit across
    // restarts.
    //
    // The token is spent HERE (on the probe) rather than on the asset fetch
    // below, because the probe is the call every invocation makes — it is what
    // bounds a restart loop. The asset fetch happens only on a real install.
    //
    // `--force` (an explicit operator action) bypasses OUR local self-restraint —
    // both this token bucket and the cached rate-limit cooldown below. It does
    // NOT bypass a live 403/429 from GitHub, which is still honoured.
    // Cooldown before the token, for the same reason as the node path: a
    // token spent during a cooldown we will not act on just delays recovery
    // once the cooldown lifts. `--force` waives both.
    if !force {
        if let Some(remaining) = super::auto_update::github_cooldown_remaining_public() {
            let rate_limited = super::auto_update::GithubRateLimitedError {
                retry_after: Some(remaining),
            };
            if !quiet {
                stderr_line!("{}", rate_limited.user_message());
            }
            tracing::warn!("Update check deferred: {}", rate_limited.user_message());
            if hold_on_skip {
                hold_staged_release(&anyhow::anyhow!("{}", rate_limited.user_message()));
            }
            std::process::exit(EXIT_CODE_ALREADY_UP_TO_DATE);
        }
    }

    if !force && !super::auto_update::try_consume_install_poll() {
        if !quiet {
            stderr_line!(
                "Update check rate-limited (too many recent GitHub polls); skipping this cycle. \
                 Run `freenet update --force` to override."
            );
        }
        tracing::warn!(
            "GitHub update poll rate-limited (token bucket empty); exiting as up-to-date (#4073)"
        );
        if hold_on_skip {
            hold_staged_release(&anyhow::anyhow!(
                "skipped: too many recent GitHub polls (#4073 token bucket)"
            ));
        }
        std::process::exit(EXIT_CODE_ALREADY_UP_TO_DATE);
    }

    // `force` also waives the CACHED cooldown. Without this, an operator running
    // `freenet update --force` after a rate-limit episode would be refused by our
    // own stale marker for up to MAX_GITHUB_COOLDOWN — even once GitHub had
    // recovered — and told "already up to date". That would break the escape
    // hatch two separate messages point users at ("Run `freenet update --force`
    // to override", and the crash-loop rollback's "run it once a fixed release is
    // available"). A live 403/429 still refuses and still re-arms the cooldown.
    match super::auto_update::fetch_latest_release_tag(force).await {
        Ok(tag) => Ok(tag),
        Err(e) => {
            // #5102: GitHub rate-limiting is NOT an install failure — it is "we
            // could not find out". Exit as up-to-date so the supervisor backs off
            // and restarts the current binary, exactly as for a token-denied
            // poll, instead of counting a failure toward the #3934 lockout or
            // restart-looping. This is the path the user hit as a bare
            // "429 Too Many Requests"; it now explains itself.
            //
            // Reached under `--force` too — but only from a LIVE refusal, since
            // force waives the cached marker above. Retrying immediately against
            // a server that is actively refusing us is what escalates toward an
            // IP block, and there is nothing the operator can do here that
            // waiting would not do better.
            if let Some(rate_limited) =
                e.downcast_ref::<super::auto_update::GithubRateLimitedError>()
            {
                if !quiet {
                    stderr_line!("{}", rate_limited.user_message());
                }
                tracing::warn!("Update check deferred: {}", rate_limited.user_message());
                if hold_on_skip {
                    hold_staged_release(&anyhow::anyhow!("{}", rate_limited.user_message()));
                }
                std::process::exit(EXIT_CODE_ALREADY_UP_TO_DATE);
            }
            Err(e).context("Failed to determine the latest Freenet release")
        }
    }
}

/// Fetch the full release record (asset names + download URLs) for an exact tag.
///
/// This is the one remaining `api.github.com` request in the update path, and it
/// runs only when an install is actually going ahead (#5102). Keyed by exact tag
/// rather than `latest` so the assets we install match the version we decided to
/// install, even if a new release lands between the probe and here.
async fn fetch_release_assets(tag: &str, quiet: bool) -> Result<Release> {
    // `tag` is verbatim from the redirect, so it is used as-is — no `v` is
    // re-added. See `version_from_tag` for why the round trip was removed.
    let url = format!("{GITHUB_API_TAG_URL_PREFIX}{tag}");
    let response = fetch_release_assets_response(&url).await?;

    let status = response.status();
    if super::auto_update::is_rate_limited_status(status) {
        // Record the cooldown so subsequent polls (from any path) stay quiet.
        let rate_limited = super::auto_update::note_rate_limited_response(|name| {
            response
                .headers()
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned)
        });
        // Exit as up-to-date rather than returning an error, matching
        // `probe_latest_tag`. Being rate-limited is "we could not find out", not
        // "the install failed".
        //
        // The mechanism that makes this matter is the macOS launchd wrapper
        // (`service/macos.rs`): it counts CONSECUTIVE_FAILURES on a non-zero
        // updater exit and, past MAX_CONSECUTIVE_FAILURES, `give_up_if_failing`
        // exits 0 — which under `SuccessfulExit=false` STOPS the node
        // permanently. Exit code 2 (ALREADY_UP_TO_DATE) is explicitly exempt
        // there. So without this, a rate limit caused by any other client
        // sharing the IP could take a perfectly healthy node offline for good.
        //
        // (An earlier version of this comment blamed the #3934 lockout counter.
        // That was wrong and a reviewer traced it: `classify_update_subprocess`
        // maps this to `OtherFailure` -> `NoChange`, deliberately not counting
        // transient network errors. The macOS path is the real hazard, and a
        // bigger one.)
        //
        // It also previously flattened the typed `GithubRateLimitedError` into a
        // string, so no caller could tell it from a genuine install failure.
        if !quiet {
            stderr_line!("{}", rate_limited.user_message());
        }
        tracing::warn!("Update deferred: {}", rate_limited.user_message());
        // The release is known here: hold it without counting a failure (no
        // download was attempted), so the restart does not exit again (#5799).
        super::rollback::hold_update_without_counting(
            super::auto_update::version_from_tag(tag),
            &rate_limited.user_message(),
        );
        std::process::exit(EXIT_CODE_ALREADY_UP_TO_DATE);
    }

    if !status.is_success() {
        let shown = read_sanitized_api_error_body(response).await;
        anyhow::bail!("GitHub API returned error: {} {}", status, shown);
    }

    let body = read_capped_release_json(response).await?;
    let release: Release = serde_json::from_slice(&body).context("Failed to parse release info")?;
    validate_release_tag(&release, tag)?;
    validate_release_asset_urls(&release)?;
    Ok(release)
}

/// Reads at most [`MAX_API_ERROR_BODY_BYTES`] from a non-2xx GitHub API
/// response and sanitizes it for terminal/log display (stripping escape
/// sequences, bidi overrides, and line breaks, and truncating length).
async fn read_sanitized_api_error_body(mut response: reqwest::Response) -> String {
    let mut raw = Vec::new();
    while raw.len() < MAX_API_ERROR_BODY_BYTES {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                let room = MAX_API_ERROR_BODY_BYTES - raw.len();
                raw.extend_from_slice(&chunk[..chunk.len().min(room)]);
            }
            Ok(None) | Err(_) => break,
        }
    }
    super::report::printable_error_body(&String::from_utf8_lossy(&raw))
}

/// Reads a release JSON response body up to [`MAX_RELEASE_JSON_BYTES`].
/// Bounds memory against oversized captive-portal or proxy responses.
async fn read_capped_release_json(response: reqwest::Response) -> Result<Vec<u8>> {
    read_capped_release_json_with_cap(response, MAX_RELEASE_JSON_BYTES).await
}

async fn read_capped_release_json_with_cap(
    response: reqwest::Response,
    max_bytes: usize,
) -> Result<Vec<u8>> {
    use futures::StreamExt;
    if let Some(len) = response.content_length() {
        if len > max_bytes as u64 {
            anyhow::bail!("release metadata is {len} bytes, exceeding the {max_bytes}-byte cap");
        }
    }
    let mut buf = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.context("Failed to read release info body")?;
        if buf.len() + chunk.len() > max_bytes {
            anyhow::bail!("release metadata exceeds the {max_bytes}-byte cap");
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

/// Sends the release-asset lookup request for [`fetch_release_assets`].
///
/// Split out so tests can exercise the real HTTP client and TLS trust wiring
/// against a local HTTPS server while keeping `fetch_release_assets` intact.
pub(super) async fn fetch_release_assets_response(url: &str) -> Result<reqwest::Response> {
    let (builder, os_trust) = freenet::util::os_trust::add_os_root_certificates(
        reqwest::Client::builder()
            .user_agent(super::auto_update::GITHUB_USER_AGENT)
            .redirect(super::auto_update::update_redirect_policy())
            // Bound the request. The broadened post-stop ExecStopPost reaches the
            // update path on every committed crash's Proceed path, so a hung GitHub
            // connection during a crash must not stall the post-stop updater (only
            // loosely bounded by TimeoutStopSec on systemd, and worse under the
            // mac/in-process wrapper).
            .timeout(std::time::Duration::from_secs(10)),
    );
    let client = builder.build()?;

    client
        .get(url)
        .header("Accept", "application/vnd.github+json")
        .send()
        .await
        .map_err(|error| {
            super::auto_update::send_error_with_os_trust(
                error,
                &os_trust,
                "Failed to fetch release info",
            )
        })
}

/// Verify that every asset download URL returned by the release API uses HTTPS
/// on an allowed GitHub host without embedded credentials. Prevents an
/// OS-trusted intercepting proxy from steering updater downloads onto loopback,
/// LAN, or arbitrary hosts.
fn validate_release_asset_urls(release: &Release) -> Result<()> {
    for asset in &release.assets {
        let parsed = reqwest::Url::parse(&asset.browser_download_url).with_context(|| {
            format!(
                "Release asset '{}' has invalid download URL '{}'",
                super::report::printable_error_body(&asset.name),
                super::report::printable_error_body(&asset.browser_download_url),
            )
        })?;
        let allowed = parsed.scheme() == "https"
            && parsed.username().is_empty()
            && parsed.password().is_none()
            && parsed
                .host_str()
                .is_some_and(super::auto_update::is_allowed_github_release_host);
        if !allowed {
            anyhow::bail!(
                "Release asset '{}' download URL leaves allowed GitHub HTTPS hosts: {}",
                super::report::printable_error_body(&asset.name),
                super::report::printable_error_body(&asset.browser_download_url),
            );
        }
    }
    Ok(())
}

/// Verify that a fetched release's `tag_name` matches the exact tag requested.
///
/// Prevents a spoofed `/releases/tags/{tag}` response from substituting an
/// older release's metadata and signed assets.
fn validate_release_tag(release: &Release, requested_tag: &str) -> Result<()> {
    if release.tag_name != requested_tag {
        anyhow::bail!(
            "Release tag mismatch: requested {requested_tag}, API returned {}. \
             Refusing to install.",
            release.tag_name
        );
    }
    Ok(())
}

/// Download a small release asset fully into memory. Used for the
/// `SHA256SUMS.txt` manifest and its `.sig` detached signature, where the
/// caller needs the exact bytes (to verify a signature over them, or to feed
/// to `Signature::from_bytes`) rather than streaming to a file like
/// [`download_file`].
///
/// The read is capped so a compromised or buggy asset server cannot OOM the
/// updater by streaming an unbounded body in place of a tiny manifest /
/// signature. Exceeding the cap is treated as a (retryable) download failure,
/// never a lockout.
pub(super) async fn download_bytes(url: &str) -> Result<Vec<u8>> {
    download_optional_bytes(url)
        .await?
        .ok_or_else(|| anyhow::anyhow!("Download failed: {}", reqwest::StatusCode::NOT_FOUND))
}

/// [`download_bytes`], but a `404` is `Ok(None)` rather than an error. Used
/// when downloading `SHA256SUMS.txt.sig` by URL without the release's asset
/// list (#5790) so a release-propagation 404 yields a transient retryable
/// refusal from `verify_release_manifest_signature` rather than a permanent
/// version gate.
pub(super) async fn download_optional_bytes(url: &str) -> Result<Option<Vec<u8>>> {
    download_optional_bytes_within(url, MANIFEST_DOWNLOAD_TIMEOUT).await
}

/// [`download_optional_bytes`] with a caller-chosen total deadline.
pub(super) async fn download_optional_bytes_within(
    url: &str,
    timeout: std::time::Duration,
) -> Result<Option<Vec<u8>>> {
    // Generous vs. any real manifest (a few hundred bytes) or signature (64
    // bytes), small enough to bound memory.
    const MAX_ASSET_BYTES: usize = 4 * 1024 * 1024;
    use futures::StreamExt;

    let (builder, os_trust) = freenet::util::os_trust::add_os_root_certificates(
        reqwest::Client::builder()
            .user_agent(super::auto_update::GITHUB_USER_AGENT)
            .redirect(super::auto_update::update_redirect_policy())
            // A TOTAL deadline is right here: these assets are a manifest of a few
            // hundred bytes and a 64-byte signature, so there is no legitimate slow
            // transfer to protect. Unbounded, a half-open connection would hang until
            // systemd SIGKILLs the post-stop updater, the exact hazard the sibling
            // timeout on the asset-list fetch was added to prevent.
            .timeout(timeout),
    );
    let client = builder.build()?;

    let response = client.get(url).send().await.map_err(|error| {
        super::auto_update::send_error_with_os_trust(
            error,
            &os_trust,
            "Failed to download release asset",
        )
    })?;

    // Typed, so a caller that retries (#5790's staging) can stop instead of
    // knocking on a limit. Not recorded as a cooldown here: that is the
    // caller's decision, and tests must not write the real state directory.
    if super::auto_update::is_rate_limited_status(response.status()) {
        return Err(rate_limited(&response).into());
    }
    if response.status() == reqwest::StatusCode::NOT_FOUND {
        return Ok(None);
    }
    if !response.status().is_success() {
        anyhow::bail!("Download failed: {}", response.status());
    }

    // Reject early if the advertised length already blows the cap.
    if let Some(len) = response.content_length() {
        if len > MAX_ASSET_BYTES as u64 {
            anyhow::bail!("release asset is {len} bytes, exceeding the {MAX_ASSET_BYTES}-byte cap");
        }
    }

    // Stream and enforce the cap even when Content-Length is absent or lies.
    let mut buf = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.context("Failed to read release asset body")?;
        if buf.len() + chunk.len() > MAX_ASSET_BYTES {
            anyhow::bail!("release asset exceeds the {MAX_ASSET_BYTES}-byte cap");
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(Some(buf))
}

/// The rate limit a `403`/`429` response carries, with any wait it asked for.
fn rate_limited(response: &reqwest::Response) -> super::auto_update::GithubRateLimitedError {
    super::auto_update::GithubRateLimitedError {
        retry_after: super::auto_update::parse_retry_after(|name| {
            response
                .headers()
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned)
        }),
    }
}

#[cfg(test)]
tokio::task_local! {
    /// Per-task key-set override used by end-to-end updater tests so they can
    /// exercise `download_and_install` with throwaway hybrid keys while keeping
    /// `REQUIRE_RELEASE_SIGNATURE = true`.
    static TEST_RELEASE_KEYSETS: Vec<(release_keys::TrustedKeyset, freenet_crypto::VerifyingKeySet)>;
}

#[cfg(test)]
pub(super) async fn with_test_release_keysets<F: std::future::Future>(
    keysets: Vec<(release_keys::TrustedKeyset, freenet_crypto::VerifyingKeySet)>,
    fut: F,
) -> F::Output {
    TEST_RELEASE_KEYSETS.scope(keysets, fut).await
}

#[cfg(test)]
pub(super) use release_keys::test_signing;
#[cfg(test)]
pub(super) mod release_keys_for_tests {
    pub(crate) use super::release_keys::TrustedKeyset;
}

/// Authenticate the raw bytes of `SHA256SUMS.txt` against the baked-in release
/// and recovery key sets (`release_keys`), applying
/// [`REQUIRE_RELEASE_SIGNATURE`]. `sigset` is the content of
/// `SHA256SUMS.txt.sigset`. Thin wrapper over
/// [`verify_manifest_signature_with`] so the policy core is unit-testable
/// without the real keys and on every target OS.
pub(super) fn verify_release_manifest_signature(
    manifest_bytes: &[u8],
    sigset: Option<&[u8]>,
    quiet: bool,
) -> Result<()> {
    #[cfg(test)]
    if let Ok(keysets) = TEST_RELEASE_KEYSETS.try_with(|k| k.clone()) {
        return verify_manifest_signature_with(
            manifest_bytes,
            sigset,
            &keysets,
            REQUIRE_RELEASE_SIGNATURE,
            quiet,
        );
    }
    let keysets = keyset_load_result(release_keys::production_keysets())?;
    verify_manifest_signature_with(
        manifest_bytes,
        sigset,
        &keysets,
        REQUIRE_RELEASE_SIGNATURE,
        quiet,
    )
}

/// Policy core for release-manifest signature verification. Pure (no I/O) and
/// fully parameterised so tests can exercise every branch without the real
/// keys.
///
/// Fail-closed contract:
///   * signature set PRESENT -> one of `keysets` must verify every algorithm in
///     `release_keys::REQUIRED`; a malformed set, a missing or invalid entry, or
///     a set mixing key sets returns a `ReleaseVerificationError` (a
///     deterministic bad-release signal that counts toward the per-version
///     install-failure gate).
///   * signature set ABSENT -> a plain `Err` iff `require_signature` (logged at
///     WARN, deliberately NOT a `ReleaseVerificationError`: a missing asset is
///     the release-propagation race, so it retries under cooldown and never
///     gates the version), else `Ok` with a warning.
fn verify_manifest_signature_with(
    manifest_bytes: &[u8],
    sigset: Option<&[u8]>,
    keysets: &[(release_keys::TrustedKeyset, freenet_crypto::VerifyingKeySet)],
    require_signature: bool,
    quiet: bool,
) -> Result<()> {
    let Some(sigset) = sigset else {
        if require_signature {
            tracing::warn!(
                asset = SIGSET_ASSET,
                "Release does not publish its signature set; refusing to install and retrying later"
            );
            anyhow::bail!(
                "Release is missing {SIGSET_ASSET} but a release signature is required; \
                 refusing to install. The release must publish a signed checksum manifest."
            );
        }
        if !quiet {
            stderr_line!(
                "Warning: release did not publish {SIGSET_ASSET}; \
                 installing without release-signature verification."
            );
        }
        return Ok(());
    };

    let role = release_keys::verify_sigset(manifest_bytes, sigset, keysets)
        .map_err(sigset_rejection_error)?;

    if role == release_keys::TrustedKeyset::Recovery {
        tracing::warn!("Release manifest verified by the offline RECOVERY key set");
    }
    if !quiet {
        println!(
            "Verified release signature (Ed25519 + ML-DSA-87, {} key set).",
            role.name()
        );
    }
    Ok(())
}

/// A baked-in key set that does not decode is a fault in THIS build, not in
/// the release, so it becomes a plain error: it must never count against the
/// release.
fn keyset_load_result(
    loaded: anyhow::Result<Vec<(release_keys::TrustedKeyset, freenet_crypto::VerifyingKeySet)>>,
) -> Result<Vec<(release_keys::TrustedKeyset, freenet_crypto::VerifyingKeySet)>> {
    loaded.map_err(|e| anyhow::anyhow!("{e:#}; refusing to install."))
}

/// Classify a refused signature set. A build that cannot verify a required
/// algorithm is OUR fault, identical for every release, so it is a plain error
/// and never a strike against the release. Everything else (malformed set,
/// no key set verifies) is a property of the release and is a
/// [`ReleaseVerificationError`].
fn sigset_rejection_error(e: release_keys::SigsetRejection) -> anyhow::Error {
    match e {
        release_keys::SigsetRejection::UnsupportedBuild(_) => anyhow::anyhow!(
            "Cannot verify release signatures: {e}. This is a fault in the installed \
             build, not in the release; refusing to install."
        ),
        release_keys::SigsetRejection::Malformed(_)
        | release_keys::SigsetRejection::NotVerified(_) => ReleaseVerificationError(format!(
            "Release signature verification failed: {e}. The checksum manifest may be \
             corrupted or tampered with; refusing to install."
        ))
        .into(),
    }
}

/// Resolve the expected SHA-256 for a REQUIRED install artifact,
/// **failing closed**. Returns the hex digest to compare against, or an
/// error when no trustworthy checksum is available: a missing manifest
/// (`checksums` is `None`) and a missing entry for `asset_name` both mean
/// "refuse to install this unverified artifact". This is the single gate
/// that gives Linux/Windows the same strictness the macOS DMG path already
/// has (`maybe_perform_bundle_update`).
///
/// The returned value is a plain `anyhow::Error`. Callers in the freenet
/// install path propagate it out of `download_and_install` BEFORE the
/// `replace_binary` step (the only place that calls `record_update_failure`),
/// so a refusal is classified as a retryable `OtherFailure` -> `NoChange`
/// rather than counting toward the `MAX_UPDATE_FAILURES` lockout. A
/// transiently-missing manifest therefore retries under the existing
/// exponential backoff instead of permanently disabling auto-update.
///
/// DELIBERATELY a plain error, NOT a [`ReleaseVerificationError`]: a missing
/// manifest/entry is the canonical release-PROPAGATION race (the tag goes live
/// before the assets finish uploading), so it must stay transient and NOT count
/// toward the per-version install-failure gate (#4073) — gating it would risk
/// permanently suppressing a good release polled seconds early. Only a
/// PRESENT-but-WRONG artifact (hash mismatch / invalid signature) is the
/// deterministic bad-release signal that gates.
///
/// Pure (no I/O) so the fail-closed contract is unit-testable on every CI
/// runner regardless of target OS.
pub(super) fn required_checksum<'a>(
    checksums: Option<&'a Checksums>,
    asset_name: &str,
) -> Result<&'a str> {
    checksums.and_then(|c| c.get(asset_name)).ok_or_else(|| {
        anyhow::anyhow!(
            "No SHA256 checksum available for {asset_name}; refusing to install an \
                 unverified binary. The release must publish a SHA256SUMS.txt that lists \
                 {asset_name}.",
        )
    })
}

/// The directories `freenet update` may use for its state: the same list
/// `auto_update::state_dir` tries, built by the same function, computed
/// without creating anything.
#[cfg(unix)]
fn candidate_state_dirs() -> Vec<PathBuf> {
    super::auto_update::state_dir_candidates(
        dirs::home_dir(),
        std::env::var_os("STATE_DIRECTORY").as_deref(),
    )
}

/// Why root must not use `dir` as its state directory, or `None` if it may.
///
/// Root run through `sudo` often keeps the invoking user's `$HOME`, so the
/// state directory resolves inside that user's home, where the user can
/// rename, replace or link elsewhere whatever root writes. One rule decides:
///
/// - the path must be absolute;
/// - the deepest existing component is canonicalized (an unresolvable one, such
///   as a dangling symlink, is refused);
/// - every existing ancestor of that canonical path, up to `top`, must be owned
///   by a `trusted` uid and not writable by group or others, and so must every
///   existing ancestor of the path as written (a symlink there only needs a
///   trusted owner), since a link someone else can replace could be re-pointed
///   after the check;
/// - except that a sticky directory (`/tmp`) is allowed as a STRICT ancestor
///   of a child that is itself trusted and not writable. The deepest existing
///   component (the state directory, or the nearest parent of one not yet
///   created) is never exempt: others may be able to create files in it.
///
/// Production passes `trusted = [0]` and `top = /`; tests use their own.
#[cfg(unix)]
fn state_dir_refusal(trusted: &[u32], top: &Path, dir: &Path) -> Option<String> {
    use std::os::unix::fs::MetadataExt;
    let refuse = |component: &Path, why: &str| {
        Some(format!(
            "refusing to run `freenet update` as root: {} (part of the update state \
             directory {}) {why}, so another user could redirect what root writes \
             there. Run `freenet update` as the user that owns the node, without sudo; \
             to update a root-owned install, run it from a root login (`sudo -i`) whose \
             home directory belongs to root.",
            component.display(),
            dir.display(),
        ))
    };
    if !dir.is_absolute() {
        return refuse(dir, "is not an absolute path");
    }
    // `..` after a component that does not exist would be resolved by whoever
    // creates the directory, somewhere the walk below never looked.
    if dir.components().any(|c| {
        matches!(
            c,
            std::path::Component::ParentDir | std::path::Component::CurDir
        )
    }) {
        return refuse(dir, "contains a `.` or `..` component");
    }
    // The deepest component that exists, resolved.
    let mut probe = dir;
    let canonical = loop {
        match fs::symlink_metadata(probe) {
            Ok(_) => match fs::canonicalize(probe) {
                Ok(c) => break c,
                Err(_) => return refuse(probe, "is a symlink that does not resolve"),
            },
            Err(e) if e.kind() == io::ErrorKind::NotFound => match probe.parent() {
                Some(parent) => probe = parent,
                None => return refuse(dir, "has no existing parent"),
            },
            Err(_) => return refuse(probe, "cannot be inspected"),
        }
    };
    // Walk `start` and its ancestors. The resolved path is walked, and so is
    // the path as written: a link in a directory someone else can write could
    // be re-pointed after this check, and its target's ancestors say nothing
    // about that. A symlink on the written path is judged by its owner only;
    // the directory holding it is judged on its own turn.
    let walk = |start: &Path, as_written: bool| -> Option<String> {
        // Whether the child of the component being judged is trusted and closed.
        let mut child_closed = false;
        for component in start.ancestors() {
            if !component.starts_with(top) {
                break;
            }
            let Ok(meta) = fs::symlink_metadata(component) else {
                return refuse(component, "cannot be inspected");
            };
            let (uid, mode) = (meta.uid(), meta.mode());
            if !trusted.contains(&uid) {
                return refuse(component, &format!("is owned by uid {uid}, not root"));
            }
            if as_written && meta.file_type().is_symlink() {
                child_closed = true;
                continue;
            }
            let writable = mode & 0o022 != 0;
            let sticky_ok = mode & 0o1000 != 0 && child_closed;
            if writable && !sticky_ok {
                return refuse(
                    component,
                    &format!("is writable by group or others (mode {:o})", mode & 0o7777),
                );
            }
            child_closed = !writable;
        }
        None
    };
    walk(&canonical, false).or_else(|| walk(probe, true))
}

/// [`state_dir_refusal`] for root's real filesystem: a non-root `euid` is
/// never refused.
#[cfg(unix)]
fn root_state_dir_refusal(euid: u32, candidates: &[PathBuf]) -> Option<String> {
    if euid != 0 {
        return None;
    }
    candidates
        .iter()
        .find_map(|dir| state_dir_refusal(&[0], Path::new("/"), dir))
}

#[cfg(unix)]
fn refuse_root_in_foreign_state_dir() -> Result<()> {
    // SAFETY: `geteuid(2)` is always safe and touches no memory.
    let euid = unsafe { libc::geteuid() };
    match root_state_dir_refusal(euid, &candidate_state_dirs()) {
        Some(reason) => anyhow::bail!(reason),
        None => Ok(()),
    }
}

#[cfg(not(unix))]
fn refuse_root_in_foreign_state_dir() -> Result<()> {
    Ok(())
}

pub(super) fn verify_checksum(file_path: &Path, expected_hash: &str) -> Result<()> {
    let mut file = File::open(file_path).context("Failed to open file for checksum")?;
    let actual_hash = hash_reader_into(&mut file, &mut io::sink())?;
    check_hash(&actual_hash, expected_hash)
}

/// Copy the archive at `path` into a private, already-unlinked temporary file
/// while hashing it, check the hash, and return the copy rewound to its start.
///
/// Extraction then reads the exact bytes that were hashed. Hashing `path` and
/// then reopening it to extract would read whatever is at `path` by then, and
/// the archive's location can be reachable by another account while a
/// privileged `freenet update` installs it.
pub(super) fn verified_archive_copy(
    path: &Path,
    expected_hash: &str,
    private_dir: &Path,
) -> Result<File> {
    verified_archive_copy_with(path, expected_hash, private_dir, |dir| match dir {
        // In the directory the caller owns (the download's tempdir): the
        // archive's own directory when it is in there, otherwise `private_dir`
        // itself, so a staged archive is not copied into a full state
        // directory.
        Some(dir) => tempfile::tempfile_in(dir),
        None => tempfile::tempfile(),
    })
}

/// [`verified_archive_copy`] with the copy's creation injected.
///
/// If the private copy cannot be made or filled (typically a full disk: it
/// needs one more archive's worth of space beside the download), an archive
/// inside `private_dir` is hashed and then reopened instead, as the updater
/// did before the copy existed. That is only done for a directory this
/// process created for itself (`tempfile::tempdir()`, mode 0700): nobody else
/// can swap the file there. An archive anywhere else (the staged cache in the
/// state directory) keeps the error, since the copy is what protects it.
fn verified_archive_copy_with(
    path: &Path,
    expected_hash: &str,
    private_dir: &Path,
    make_copy: impl FnOnce(Option<&Path>) -> io::Result<File>,
) -> Result<File> {
    use std::io::Seek;
    let mut source = File::open(path).context("Failed to open file for checksum")?;
    let copy_dir = if path.starts_with(private_dir) {
        path.parent().filter(|p| !p.as_os_str().is_empty())
    } else {
        Some(private_dir)
    };
    let attempt = make_copy(copy_dir)
        .context("Failed to create a private archive copy")
        .and_then(|mut copy| {
            let hash = hash_reader_into(&mut source, &mut copy)?;
            Ok((hash, copy))
        });
    match attempt {
        Ok((actual_hash, mut copy)) => {
            check_hash(&actual_hash, expected_hash)?;
            copy.rewind().context("Failed to rewind the archive copy")?;
            Ok(copy)
        }
        Err(e) if path.starts_with(private_dir) => {
            tracing::warn!(
                error = %format!("{e:#}"),
                "Could not make a private copy of the downloaded archive; checking it in \
                 place instead (it is in this run's own temporary directory)"
            );
            let mut again = File::open(path).context("Failed to open file for checksum")?;
            let actual_hash = hash_reader_into(&mut again, &mut io::sink())?;
            check_hash(&actual_hash, expected_hash)?;
            // Hand back the handle that was hashed, not a third open of the path.
            again
                .rewind()
                .context("Failed to rewind the verified archive")?;
            Ok(again)
        }
        Err(e) => Err(e),
    }
}

/// SHA-256 of everything read from `reader`, writing each chunk to `sink`.
fn hash_reader_into(reader: &mut impl io::Read, sink: &mut impl io::Write) -> Result<String> {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 8192];
    loop {
        let n = reader
            .read(&mut buf)
            .context("Failed to read file for checksum")?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        sink.write_all(&buf[..n])
            .context("Failed to copy file for checksum")?;
    }
    let result = hasher.finalize();
    Ok(result.iter().fold(String::with_capacity(64), |mut s, b| {
        use std::fmt::Write;
        write!(s, "{:02x}", b).expect("writing to String is infallible");
        s
    }))
}

fn check_hash(actual_hash: &str, expected_hash: &str) -> Result<()> {
    if actual_hash != expected_hash {
        // Deterministic "bad release" signal: the downloaded artifact does not
        // match the (signature-authenticated) manifest. Typed so the caller
        // counts it toward the per-version install-failure gate (#4073), unlike a
        // transient download error.
        return Err(ReleaseVerificationError(format!(
            "Checksum verification failed!\nExpected: {expected_hash}\nGot:      {actual_hash}\n\
             The download may be corrupted or tampered with."
        ))
        .into());
    }

    Ok(())
}

fn get_target_triple() -> &'static str {
    // Note: We always request musl binaries for Linux because that's what
    // the release workflow builds. musl binaries work on both musl (Alpine)
    // and glibc systems, so this is the simplest approach.
    #[cfg(all(target_arch = "x86_64", target_os = "linux"))]
    {
        "x86_64-unknown-linux-musl"
    }
    #[cfg(all(target_arch = "aarch64", target_os = "linux"))]
    {
        "aarch64-unknown-linux-musl"
    }
    #[cfg(all(target_arch = "x86_64", target_os = "macos"))]
    {
        "x86_64-apple-darwin"
    }
    #[cfg(all(target_arch = "aarch64", target_os = "macos"))]
    {
        "aarch64-apple-darwin"
    }
    #[cfg(all(target_arch = "x86_64", target_os = "windows"))]
    {
        "x86_64-pc-windows-msvc"
    }
    #[cfg(not(any(
        all(target_arch = "x86_64", target_os = "linux"),
        all(target_arch = "aarch64", target_os = "linux"),
        all(target_arch = "x86_64", target_os = "macos"),
        all(target_arch = "aarch64", target_os = "macos"),
        all(target_arch = "x86_64", target_os = "windows"),
    )))]
    {
        "unknown"
    }
}

/// Get the archive extension for the current platform
fn get_archive_extension() -> &'static str {
    #[cfg(target_os = "windows")]
    {
        "zip"
    }
    #[cfg(not(target_os = "windows"))]
    {
        "tar.gz"
    }
}

/// Download `url` to `dest`, charging it to `meter`, the node's daily
/// download budget (#5799): refused before the request when the budget is
/// spent, charged for its Content-Length before the body arrives, stopped
/// once the budget runs out, and reconciled to the bytes received whatever
/// the outcome.
pub(super) async fn download_file(
    url: &str,
    dest: &Path,
    quiet: bool,
    meter: &staged::ByteMeter<'_>,
) -> Result<()> {
    let result = download_file_counted(url, dest, quiet, meter, MAX_ARCHIVE_BYTES).await;
    meter.flush();
    result
}

/// Download a release archive up to `max_bytes` using the updater's hardened
/// HTTP client (OS root certificates, redirect policy, stall timeout, and
/// streaming byte cap) without charging a node's daily auto-update meter.
#[cfg(any(target_os = "windows", test))]
pub(super) async fn download_file_capped(url: &str, dest: &Path, max_bytes: u64) -> Result<()> {
    let meter = staged::ByteMeter::new(u64::MAX);
    download_file_counted(url, dest, true, &meter, max_bytes).await
}

async fn download_file_counted(
    url: &str,
    dest: &Path,
    quiet: bool,
    meter: &staged::ByteMeter<'_>,
    max_bytes: u64,
) -> Result<()> {
    meter.check()?;
    let (builder, os_trust) = freenet::util::os_trust::add_os_root_certificates(
        reqwest::Client::builder()
            .user_agent(super::auto_update::GITHUB_USER_AGENT)
            .redirect(super::auto_update::update_redirect_policy())
            // A READ timeout, deliberately NOT a total one: this is the release
            // archive (tens of MB), so a total deadline would abort a legitimately
            // slow connection. `read_timeout` bounds time between bytes, which is
            // what actually distinguishes "slow link" from "stalled connection",
            // and it is the stall that would otherwise hang until SIGKILL on the
            // ExecStopPost path.
            .read_timeout(STALLED_TRANSFER_TIMEOUT),
    );
    let client = builder.build()?;

    let response = client.get(url).send().await.map_err(|error| {
        super::auto_update::send_error_with_os_trust(error, &os_trust, "Failed to download file")
    })?;

    if !response.status().is_success() {
        anyhow::bail!("Download failed: {}", response.status());
    }
    if let Some(len) = response.content_length() {
        if len > max_bytes {
            anyhow::bail!("release archive is {len} bytes, exceeding the {max_bytes}-byte cap");
        }
    }
    // Charged before the body, so a run that systemd kills mid-download has
    // paid for it; `download_file` reconciles to what arrived.
    meter.precharge(response.content_length());

    let total_size = response.content_length().unwrap_or(0);
    let mut downloaded: u64 = 0;
    let mut file = File::create(dest).context("Failed to create temp file")?;

    let mut stream = response.bytes_stream();
    use futures::StreamExt;

    while let Some(chunk) = stream.next().await {
        let chunk = chunk.context("Error while downloading")?;
        downloaded = downloaded.saturating_add(chunk.len() as u64);
        if downloaded > max_bytes {
            anyhow::bail!("release archive exceeds the {max_bytes}-byte cap");
        }
        file.write_all(&chunk)?;
        meter.spend(chunk.len())?;

        if !quiet && total_size > 0 {
            let progress = (downloaded as f64 / total_size as f64 * 100.0) as u32;
            // Use ANSI escape to clear to end of line for clean output
            print!("\rDownloading... {}%\x1b[K", progress);
            io::stdout().flush()?;
        }
    }

    if !quiet {
        println!("\rDownload complete.\x1b[K");
    }
    Ok(())
}

/// [`extract_binary_from`] on the archive at `archive_path`, opened here.
/// Production code extracts from the [`verified_archive_copy`] instead. Its
/// tests are all non-Windows.
#[cfg(all(test, not(target_os = "windows")))]
fn extract_binary(
    archive_path: &Path,
    dest_dir: &Path,
    name: &str,
    expected_version: Option<&Version>,
) -> Result<PathBuf> {
    let archive = File::open(archive_path).context("Failed to open archive")?;
    extract_binary_from(archive, archive_path, dest_dir, name, expected_version)
}

/// Extract `name` from `archive` (an open handle, normally the
/// [`verified_archive_copy`] whose bytes were hashed). `archive_path` is used
/// only for its extension, which selects zip or tar.gz.
fn extract_binary_from(
    archive: File,
    archive_path: &Path,
    dest_dir: &Path,
    name: &str,
    expected_version: Option<&Version>,
) -> Result<PathBuf> {
    // Extract with path traversal protection
    let dest_dir_canonical = dest_dir
        .canonicalize()
        .context("Failed to canonicalize dest dir")?;

    // Determine archive type from extension
    let is_zip = archive_path
        .extension()
        .map(|ext| ext == "zip")
        .unwrap_or(false);

    if is_zip {
        extract_zip(archive, dest_dir, &dest_dir_canonical)?;
    } else {
        extract_tar_gz(archive, dest_dir, &dest_dir_canonical)?;
    }

    // Binary name differs on Windows
    #[cfg(target_os = "windows")]
    let binary_name = format!("{name}.exe");
    #[cfg(not(target_os = "windows"))]
    let binary_name = name.to_string();

    let binary_path = ensure_regular_binary_in_root(dest_dir, &[&binary_name])?;

    // Verify the binary is executable, works, and matches the expected release version
    verify_binary(&binary_path, expected_version)?;

    Ok(binary_path)
}

/// Verify that `root/<relative_components...>` resolves to an existing regular
/// file strictly inside `root` with no symlinks on the file or any intermediate
/// directory.
///
/// Rejecting symlinks and non-regular files before `chmod` or execution stops a
/// crafted archive or app bundle from redirecting verification or permission
/// changes outside its staging directory.
fn ensure_regular_binary_in_root(root: &Path, relative_components: &[&str]) -> Result<PathBuf> {
    let root_canonical = root
        .canonicalize()
        .context("Failed to canonicalize staging root")?;
    let mut cur = root.to_path_buf();
    let Some((file_name, dirs)) = relative_components.split_last() else {
        return Err(
            ReleaseVerificationError("Expected binary path cannot be empty".to_string()).into(),
        );
    };

    for dir in dirs {
        cur.push(dir);
        let meta = match fs::symlink_metadata(&cur) {
            Ok(meta) => meta,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                return Err(ReleaseVerificationError(format!(
                    "Expected directory '{}' missing under {}",
                    cur.display(),
                    root.display()
                ))
                .into());
            }
            Err(e) => {
                return Err(e)
                    .with_context(|| format!("Failed to inspect directory {}", cur.display()));
            }
        };
        if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
            return Err(ReleaseVerificationError(format!(
                "Security error: expected directory '{}' is a symlink or non-directory",
                cur.display()
            ))
            .into());
        }
    }

    cur.push(file_name);
    let meta = match fs::symlink_metadata(&cur) {
        Ok(meta) => meta,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            return Err(ReleaseVerificationError(format!(
                "{file_name} binary not found in archive or bundle"
            ))
            .into());
        }
        Err(e) => {
            return Err(e)
                .with_context(|| format!("Failed to inspect extracted binary {}", cur.display()));
        }
    };
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return Err(ReleaseVerificationError(format!(
            "Security error: extracted binary '{}' is not a regular file",
            cur.display()
        ))
        .into());
    }

    let canonical = cur
        .canonicalize()
        .context("Failed to canonicalize extracted binary path")?;
    if !canonical.starts_with(&root_canonical) {
        return Err(ReleaseVerificationError(format!(
            "Security error: binary '{}' resolves outside staging directory",
            cur.display()
        ))
        .into());
    }

    Ok(cur)
}

fn extract_tar_gz(file: File, dest_dir: &Path, dest_dir_canonical: &Path) -> Result<()> {
    let decoder = flate2::read::GzDecoder::new(file);
    let mut archive = tar::Archive::new(decoder);

    for entry in archive
        .entries()
        .context("Failed to read archive entries")?
    {
        let mut entry = entry.context("Failed to read archive entry")?;
        let entry_type = entry.header().entry_type();
        if entry_type.is_symlink() || entry_type.is_hard_link() {
            anyhow::bail!("Security error: archive contains symlink or hardlink entry");
        }
        let path = entry.path().context("Failed to get entry path")?;

        // Security: Prevent path traversal attacks
        validate_extract_path(dest_dir, dest_dir_canonical, &path)?;

        entry
            .unpack_in(dest_dir)
            .context("Failed to extract entry")?;
    }

    Ok(())
}

#[cfg(target_os = "windows")]
fn extract_zip(file: File, dest_dir: &Path, dest_dir_canonical: &Path) -> Result<()> {
    let mut archive = zip::ZipArchive::new(file).context("Failed to read zip archive")?;

    for i in 0..archive.len() {
        let mut file = archive.by_index(i).context("Failed to read zip entry")?;
        let outpath = match file.enclosed_name() {
            Some(path) => dest_dir.join(path),
            None => continue,
        };

        // Security: Prevent path traversal attacks
        let outpath_str = outpath.to_string_lossy();
        validate_extract_path(dest_dir, dest_dir_canonical, Path::new(&*outpath_str))?;

        let is_dir = file
            .name()
            .context("Failed to decode zip entry name")?
            .ends_with('/');
        if is_dir {
            fs::create_dir_all(&outpath)?;
        } else {
            if let Some(p) = outpath.parent() {
                if !p.exists() {
                    fs::create_dir_all(p)?;
                }
            }
            let mut outfile = File::create(&outpath)?;
            std::io::copy(&mut file, &mut outfile)?;
        }
    }

    Ok(())
}

#[cfg(not(target_os = "windows"))]
fn extract_zip(_file: File, _dest_dir: &Path, _dest_dir_canonical: &Path) -> Result<()> {
    anyhow::bail!("Zip extraction is only supported on Windows")
}

fn validate_extract_path(dest_dir: &Path, dest_dir_canonical: &Path, path: &Path) -> Result<()> {
    let entry_dest = dest_dir.join(path);
    let entry_canonical = entry_dest
        .canonicalize()
        .unwrap_or_else(|_| entry_dest.clone());

    // For new files, check parent directory is within dest_dir
    let check_path = if entry_canonical.exists() {
        entry_canonical
    } else {
        entry_dest
            .parent()
            .and_then(|p| p.canonicalize().ok())
            .unwrap_or_else(|| dest_dir_canonical.to_path_buf())
    };

    if !check_path.starts_with(dest_dir_canonical) {
        anyhow::bail!(
            "Security error: archive contains path traversal attempt: {}",
            path.display()
        );
    }

    Ok(())
}

/// Parse the semver version from `freenet --version` stdout.
///
/// Matches the single `Freenet version: <semver> (...)` line emitted by
/// `freenet --version`, tolerating leading lines, an optional `v` prefix, and
/// trailing lines such as `Build timestamp: ...`. Rejects ambiguous output
/// containing multiple `Freenet version:` lines.
pub(crate) fn parse_reported_freenet_version(stdout: &str) -> Option<Version> {
    let mut found: Option<Version> = None;
    for line in stdout.lines() {
        if let Some(rest) = line.trim_start().strip_prefix("Freenet version:") {
            if found.is_some() {
                return None;
            }
            let token = rest.split_whitespace().next()?;
            let version_str = super::auto_update::version_from_tag(token);
            found = Some(Version::parse(version_str).ok()?);
        }
    }
    found
}

/// Compare two semver versions by release identity (`major.minor.patch[-pre]`),
/// ignoring `+build` metadata per SemVer 2.0.0 precedence and matching
/// `scripts/gateway-auto-update.sh`.
fn same_release_version(actual: &Version, expected: &Version) -> bool {
    actual.major == expected.major
        && actual.minor == expected.minor
        && actual.patch == expected.patch
        && actual.pre == expected.pre
}

/// Validate `--version` stdout from a downloaded binary.
///
/// When `expected_version` is `Some`, the output must include a parseable
/// `Freenet version: <semver>` line matching `expected_version`. This binds
/// the binary to the requested release tag so an older archive and manifest
/// cannot be replayed under a newer tag.
fn verify_version_output(stdout: &str, expected_version: Option<&Version>) -> Result<()> {
    if !stdout.contains("Freenet") && !stdout.contains("freenet") {
        return Err(ReleaseVerificationError(format!(
            "Downloaded binary doesn't appear to be Freenet. \
             Got: {}",
            stdout.trim()
        ))
        .into());
    }

    if let Some(expected) = expected_version {
        let reported = parse_reported_freenet_version(stdout).ok_or_else(|| {
            ReleaseVerificationError(format!(
                "Downloaded binary did not report a parseable Freenet version \
                 (expected {expected}). Got: {}",
                stdout.trim()
            ))
        })?;

        if !same_release_version(&reported, expected) {
            return Err(ReleaseVerificationError(format!(
                "Downloaded binary version mismatch: expected {expected}, got {reported}. \
                 Refusing to install."
            ))
            .into());
        }
    }

    Ok(())
}

/// Execute `<binary> --version` without altering file permissions and validate
/// its output against `expected_version`.
fn verify_binary_version(binary_path: &Path, expected_version: Option<&Version>) -> Result<()> {
    // Run --version to verify the binary works
    let output = Command::new(binary_path)
        .arg("--version")
        .output()
        .context("Failed to execute downloaded binary for verification")?;

    if !output.status.success() {
        anyhow::bail!(
            "Downloaded binary failed verification (--version check failed). \
             This could indicate a corrupted download or wrong architecture."
        );
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    verify_version_output(&stdout, expected_version)
}

fn verify_binary(binary_path: &Path, expected_version: Option<&Version>) -> Result<()> {
    // Set executable permissions first
    #[cfg(unix)]
    {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        // Permissions are set on the open file, never by path: a symlink at
        // `binary_path` is refused (O_NOFOLLOW) instead of having its target
        // made executable.
        let file = fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(binary_path)
            .context("Failed to open extracted binary to set permissions")?;
        let mut perms = file.metadata()?.permissions();
        perms.set_mode(0o755);
        file.set_permissions(perms)?;
    }

    verify_binary_version(binary_path, expected_version)
}

/// Check if the on-disk systemd unit has drifted from the current
/// template and rewrite it if so. Locates the user unit first, then the
/// system unit, and delegates the staleness decision to
/// `update_service_file` (equality-based since #4287).
#[cfg(target_os = "linux")]
fn ensure_service_file_updated(binary_path: &Path, quiet: bool) -> Result<()> {
    // SAFETY: `geteuid(2)` is always safe and touches no memory.
    let euid = unsafe { libc::geteuid() };

    let home_dir = dirs::home_dir();
    let user_service_path = home_dir
        .as_ref()
        .map(|h| h.join(".config/systemd/user/freenet.service"));
    let system_service_path = Path::new("/etc/systemd/system/freenet.service");

    ensure_service_file_updated_at(
        binary_path,
        user_service_path.as_deref(),
        system_service_path,
        quiet,
        euid,
    )
}

#[cfg(target_os = "linux")]
fn ensure_service_file_updated_at(
    binary_path: &Path,
    user_service_path: Option<&Path>,
    system_service_path: &Path,
    quiet: bool,
    euid: u32,
) -> Result<()> {
    use std::os::unix::fs::MetadataExt;

    // Try user service first, unless running as root with a preserved non-root
    // HOME where we must not modify another user's unit file as root.
    // `freenet update` itself now refuses root in a state directory root does
    // not own, so this is a guard for other callers, not the usual route.
    if let Some(service_path) = user_service_path {
        if let Ok(meta) = fs::symlink_metadata(service_path) {
            if meta.file_type().is_file() && (euid != 0 || meta.uid() == 0) {
                return update_service_file_with_euid(
                    binary_path,
                    service_path,
                    false,
                    quiet,
                    euid,
                );
            }
        }
    }

    // Try system service
    if let Ok(meta) = fs::symlink_metadata(system_service_path) {
        if meta.file_type().is_file() {
            return update_service_file_with_euid(
                binary_path,
                system_service_path,
                true,
                quiet,
                euid,
            );
        }
    }

    Ok(())
}

/// Build the systemd unit text that `freenet` would write *right now*
/// for `service_path`. For system-mode units the `User=` /
/// `Environment=HOME=` values are inherited from the on-disk unit
/// (`existing`) so that the regenerated template only differs from
/// what's on disk when the *template itself* has drifted — not merely
/// because the operator chose a different service user at install time.
/// Returning the same bytes the install path produced is what makes the
/// equality-based staleness check (`decide_wrapper_action`) stable
/// across runs (#4287).
#[cfg(target_os = "linux")]
fn render_current_systemd_unit(
    binary_path: &Path,
    existing: &str,
    system_mode: bool,
) -> Result<String> {
    if system_mode {
        // Extract User= and Environment=HOME= from existing file
        let username = existing
            .lines()
            .find_map(|l| l.strip_prefix("User="))
            .unwrap_or("freenet");
        let home_dir = existing
            .lines()
            .find_map(|l| l.strip_prefix("Environment=HOME="))
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(format!("/home/{username}")));
        let log_dir = home_dir.join(".local/state/freenet");
        Ok(generate_system_service_file(
            binary_path,
            &log_dir,
            username,
            &home_dir,
        ))
    } else {
        let home_dir = dirs::home_dir().context("Failed to get home directory")?;
        let log_dir = home_dir.join(".local/state/freenet");
        Ok(generate_user_service_file(binary_path, &log_dir))
    }
}

/// Backup, rewrite, and record the hash sidecar for a systemd unit file using
/// `O_NOFOLLOW` + fd-based `fchmod` so masked units (`-> /dev/null`) or
/// planted symlinks are never written or chmodded.
#[cfg(target_os = "linux")]
fn write_updated_service_files(
    service_path: &Path,
    new_content: &str,
    hash_path: &Path,
    new_hash: &str,
    system_mode: bool,
    quiet: bool,
) -> Result<()> {
    let target_mode = system_mode.then_some(super::service::SYSTEM_UNIT_FILE_MODE);

    // Create backup of existing service file in case user had customizations.
    // Never widen permissions on the backup file (stays private under umask 077).
    let backup_path = service_path.with_extension("service.bak");
    if let Err(e) = super::service::copy_regular_file_nofollow(service_path, &backup_path) {
        if !quiet {
            stderr_line!(
                "Warning: Failed to backup service file: {}. Continuing anyway.",
                e
            );
        }
    } else if !quiet {
        println!("Backed up existing service file to {:?}", backup_path);
    }

    // Write the updated service file. In system mode, explicitly fchmod to
    // 0o644 so `umask(0o077)` (#4196) does not lock out systemd or non-root
    // `freenet update` readers.
    super::service::write_regular_file_nofollow(service_path, new_content.as_bytes(), target_mode)
        .context("Failed to write updated service file")?;

    // Record the hash of what we just wrote. A failed sidecar write only
    // weakens future user-modification detection (it falls back to
    // treating the unit as ours), so warn but continue.
    let sidecar_bytes = format!("{new_hash}\n");
    if let Err(e) = super::service::write_regular_file_nofollow(
        hash_path,
        sidecar_bytes.as_bytes(),
        target_mode,
    ) {
        if !quiet {
            stderr_line!(
                "Warning: failed to write service hash sidecar at {}: {}. \
                 User-modification detection on the next `freenet update` \
                 will fall back to treating the unit as ours.",
                hash_path.display(),
                e
            );
        }
    }

    Ok(())
}

/// Update a specific service file if its on-disk content has drifted
/// from the current template.
///
/// Staleness is decided by byte-for-byte equality against what
/// `generate_{user,system}_service_file` produces now, NOT by grepping
/// for a fixed set of marker substrings (issue #4287, mirroring the
/// macOS wrapper fix #4286/#3967). The old marker check returned
/// "up to date" for any unit that happened to contain the three
/// markers (`ExecStopPost=`, `SuccessExitStatus=42`,
/// `RestartPreventExitStatus=43`), so a future template change
/// introducing a new directive (a new `ExecStartPre=`, a changed
/// `Restart=` policy, an extra `SuccessExitStatus` value, etc.) would
/// silently fail to propagate to existing Linux installs.
///
/// A `freenet.service.hash` sidecar records the SHA-256 of the unit we
/// last wrote so a later update can tell "Freenet's previous unit" from
/// an operator hand-edit and avoid clobbering customizations. Existing
/// installs have no sidecar; that case is treated as "ours" so the next
/// update fixes the unit and records the hash (migration). The shared
/// `decide_wrapper_action` decision matrix is artifact-agnostic — it
/// reasons about (template, on-disk content, sidecar) regardless of
/// whether the artifact is a macOS wrapper or a systemd unit — so the
/// Linux path reuses it rather than duplicating the logic.
#[cfg(target_os = "linux")]
fn update_service_file_with_euid(
    binary_path: &Path,
    service_path: &Path,
    system_mode: bool,
    quiet: bool,
    euid: u32,
) -> Result<()> {
    use std::io::Read;
    use std::os::unix::fs::OpenOptionsExt;

    // Skip masked (`-> /dev/null`) or operator-symlinked units cleanly instead
    // of following the symlink or chmodding its target.
    let sym_meta = fs::symlink_metadata(service_path).context("Failed to inspect service file")?;
    if !sym_meta.file_type().is_file() {
        return Ok(());
    }

    let mut unit_file = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(service_path)
        .context("Failed to open service file")?;
    if !unit_file
        .metadata()
        .context("Failed to inspect service file")?
        .file_type()
        .is_file()
    {
        return Ok(());
    }
    let mut content = String::new();
    unit_file
        .read_to_string(&mut content)
        .context("Failed to read service file")?;

    let hash_path = service_path.with_extension("service.hash");
    let new_content = render_current_systemd_unit(binary_path, &content, system_mode)?;

    // Read the sidecar non-fatally: a missing/unreadable sidecar means
    // "no recorded hash" (migration shape for every pre-#4287 install).
    let sidecar_raw = fs::read_to_string(&hash_path).ok();
    let action = decide_wrapper_action(&new_content, Some(&content), sidecar_raw.as_deref());
    let target_mode = system_mode.then_some(super::service::SYSTEM_UNIT_FILE_MODE);

    match &action {
        WrapperAction::UserModified { on_disk_hash } => {
            if system_mode {
                if let Err(e) =
                    super::service::ensure_regular_file_readable_for_euid(&hash_path, euid)
                {
                    if !quiet {
                        stderr_line!(
                            "Warning: failed to update permissions on service hash sidecar at {}: {}.",
                            hash_path.display(),
                            e
                        );
                    }
                }
            }
            if !quiet {
                stderr_line!(
                    "Warning: systemd unit at {} differs from the current Freenet \
                     template AND from the hash recorded in {}, suggesting it has \
                     been hand-edited. Leaving it alone. To accept the bundled \
                     unit, delete the .service.hash sidecar or reinstall via \
                     `freenet service install`. (on-disk hash: {})",
                    service_path.display(),
                    hash_path.display(),
                    on_disk_hash,
                );
            }
            return Ok(());
        }
        WrapperAction::UpToDate {
            backfill_sidecar: Some(h),
        } => {
            // Unit already matches the template but the sidecar is
            // missing/malformed — backfill it so a future hand-edit is
            // detected instead of silently clobbered. No daemon-reload:
            // the unit text didn't change.
            let sidecar_bytes = format!("{h}\n");
            if let Err(e) = super::service::write_regular_file_nofollow(
                &hash_path,
                sidecar_bytes.as_bytes(),
                target_mode,
            ) {
                if !quiet {
                    stderr_line!(
                        "Warning: failed to backfill service hash sidecar at {}: {}. \
                         User-modification detection on the next `freenet update` \
                         will fall back to treating the unit as ours.",
                        hash_path.display(),
                        e
                    );
                }
            }
            if system_mode {
                if let Err(e) =
                    super::service::ensure_regular_file_readable_for_euid(service_path, euid)
                {
                    if !quiet {
                        stderr_line!(
                            "Warning: failed to update permissions on service file at {}: {}.",
                            service_path.display(),
                            e
                        );
                    }
                }
            }
            return Ok(());
        }
        WrapperAction::UpToDate {
            backfill_sidecar: None,
        } => {
            if system_mode {
                for path in [service_path, hash_path.as_path()] {
                    if let Err(e) =
                        super::service::ensure_regular_file_readable_for_euid(path, euid)
                    {
                        if !quiet {
                            stderr_line!(
                                "Warning: failed to update permissions on {}: {}.",
                                path.display(),
                                e
                            );
                        }
                    }
                }
            }
            return Ok(()); // Already up to date, sidecar already correct.
        }
        WrapperAction::WriteOurs { .. } => {
            // Fall through to the rewrite path below.
        }
    }

    let WrapperAction::WriteOurs { new_hash } = &action else {
        unreachable!("non-WriteOurs actions returned above");
    };

    if !quiet {
        println!("Updating service file to add auto-update support...");
    }

    write_updated_service_files(
        service_path,
        &new_content,
        &hash_path,
        new_hash,
        system_mode,
        quiet,
    )?;

    // Reload systemd daemon
    let mut cmd = Command::new("systemctl");
    if !system_mode {
        cmd.arg("--user");
    }
    cmd.arg("daemon-reload");
    let status = cmd.status().context("Failed to reload systemd")?;

    if !status.success() && !quiet {
        if system_mode {
            stderr_line!(
                "Warning: Failed to reload systemd daemon. Run 'systemctl daemon-reload' manually."
            );
        } else {
            stderr_line!(
                "Warning: Failed to reload systemd daemon. Run 'systemctl --user daemon-reload' manually."
            );
        }
    } else if !quiet {
        println!("Service file updated with auto-update hook.");
    }

    Ok(())
}

/// Check if the wrapper script needs updating (missing or outdated) and update if so.
/// Pure helper: decide whether a launchd plist needs regeneration. Returns
/// true when the plist still references either legacy unrotated log path
/// (`Library/Logs/freenet/freenet.log` for StandardOutPath, or
/// `Library/Logs/freenet/freenet.error.log` for StandardErrorPath — issue
/// #4251). Newer plists send both standard streams to `/dev/null`.
///
/// Both substrings are checked independently: the second is NOT a
/// substring of the first (`.error.log` does not contain `.log` as a
/// contiguous tail — the dot precedes `error`). A partially-migrated
/// plist (stdout already `/dev/null` but stderr still legacy) must still
/// be detected; round-3 review caught the regression from collapsing
/// these into one check.
///
/// Cross-platform-compiled (no `#[cfg(target_os = "macos")]`) so non-macOS
/// CI runners can exercise the predicate per code-style.md / deployment.md
/// preference for pure decision helpers. The `#[allow(dead_code)]`
/// suppresses the dead-code lint on non-macOS builds where the only
/// non-test caller (`ensure_service_file_updated`) is cfg'd out.
#[allow(dead_code)]
pub(super) fn launchd_plist_needs_regen(content: &str) -> bool {
    content.contains("Library/Logs/freenet/freenet.log")
        || content.contains("Library/Logs/freenet/freenet.error.log")
}

/// Pure helper: macOS launchd wrapper needs regen iff the on-disk
/// content differs from what `generate_wrapper_script` produces now.
///
/// Replaces the older marker-substring check (issue #3967), which
/// returned `false` for the Jan 2026 wrapper that had the auto-update
/// markers but lacked the later-added orphan-killing
/// `pkill -f -u "$(id -u)" "freenet network"` block on startup. Hosts
/// installed with that wrapper sat in exit-43 loops for weeks because
/// the staleness check believed they were already current.
/// User-modification protection is layered on at the caller via the
/// `freenet-service-wrapper.sh.hash` sidecar (see
/// `ensure_service_file_updated`). `dead_code` allow + cross-platform
/// compile so non-macOS CI exercises the predicate.
#[allow(dead_code)]
pub(super) fn wrapper_needs_regen(current_template: &str, on_disk: &str) -> bool {
    current_template != on_disk
}

/// Pure helper: validate a wrapper-sidecar hash string. SHA-256 hex is
/// exactly 64 lowercase ASCII hex chars; anything else means the sidecar
/// is truncated, corrupted, or was never a hash. Treating malformed
/// as "no sidecar" (rather than as permanent UserModified) lets the
/// host recover from a partial prior write — without this, a single
/// interrupted update could lock the auto-update path forever.
/// Code-first-reviewer flagged on PR #4286.
#[allow(dead_code)]
pub(super) fn is_valid_wrapper_hash(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Pure helper: SHA-256 hex digest of `content`. Used to fingerprint the
/// wrapper we last wrote so a later `freenet update` can distinguish
/// "Freenet's previous wrapper" from "a user-edited wrapper" (#3967).
#[allow(dead_code)]
pub(super) fn wrapper_content_hash(content: &str) -> String {
    use sha2::{Digest, Sha256};
    use std::fmt::Write;
    let mut hasher = Sha256::new();
    hasher.update(content.as_bytes());
    hasher
        .finalize()
        .iter()
        .fold(String::with_capacity(64), |mut s, b| {
            write!(s, "{b:02x}").expect("writing to String is infallible");
            s
        })
}

/// The decision the auto-update path takes for the wrapper script,
/// derived purely from the current template, the on-disk wrapper, and
/// the on-disk sidecar — no I/O. Extracting this lets non-macOS CI
/// runners exercise the full decision matrix (skeptical-reviewer
/// flagged on PR #4286 that the macOS-only end-to-end tests don't run
/// in CI today).
#[derive(Debug, PartialEq, Eq)]
#[allow(dead_code)]
pub(super) enum WrapperAction {
    /// On-disk wrapper matches the current template byte-for-byte.
    /// No rewrite needed. If `backfill_sidecar` is `Some`, the caller
    /// should write that hash to the sidecar — covers the case where
    /// the wrapper is up-to-date but the sidecar is missing or
    /// malformed (self-heal so user-modification protection is in
    /// force on the next update).
    UpToDate { backfill_sidecar: Option<String> },
    /// On-disk wrapper differs from the template and we have grounds
    /// to overwrite it: no on-disk wrapper, or the sidecar shows the
    /// wrapper is the one we wrote previously. The caller should
    /// write `template` plus a sidecar containing `new_hash`.
    WriteOurs { new_hash: String },
    /// On-disk wrapper differs AND the sidecar records a different
    /// hash, indicating the user (or another tool) edited it. The
    /// caller should leave the wrapper alone and warn.
    /// `on_disk_hash` is the hash of the current on-disk content,
    /// provided so the warning message can include it.
    UserModified { on_disk_hash: String },
}

/// Pure helper: decide what to do with the macOS launchd wrapper given
/// the inputs the caller has gathered from disk. Cross-platform-compiled
/// so every CI runner exercises this decision matrix — closes the gap
/// the skeptical reviewer flagged on PR #4286 about the macOS-only E2E
/// tests not running in CI.
///
/// - `current_template`: what `generate_wrapper_script(binary)` would
///   produce now.
/// - `on_disk_wrapper`: `Some(content)` if the wrapper exists and was
///   read successfully (`None` if missing or unreadable).
/// - `sidecar_raw`: `Some(raw)` if the sidecar exists and was read
///   successfully (`None` if missing or unreadable). The raw bytes
///   are trimmed and validated as a 64-char hex string by this
///   helper, so the caller doesn't need to pre-process.
#[allow(dead_code)]
pub(super) fn decide_wrapper_action(
    current_template: &str,
    on_disk_wrapper: Option<&str>,
    sidecar_raw: Option<&str>,
) -> WrapperAction {
    let stored_hash = sidecar_raw
        .map(|s| s.trim())
        .filter(|s| is_valid_wrapper_hash(s));
    let template_hash = wrapper_content_hash(current_template);

    let Some(on_disk) = on_disk_wrapper else {
        return WrapperAction::WriteOurs {
            new_hash: template_hash,
        };
    };
    if !wrapper_needs_regen(current_template, on_disk) {
        // Wrapper byte-matches template. Backfill the sidecar if it's
        // missing or malformed, so a future hand-edit triggers the
        // user-modification path instead of silently being clobbered.
        let backfill_sidecar = match stored_hash {
            Some(s) if s == template_hash => None,
            _ => Some(template_hash),
        };
        return WrapperAction::UpToDate { backfill_sidecar };
    }
    let on_disk_hash = wrapper_content_hash(on_disk);
    match stored_hash {
        Some(s) if s != on_disk_hash => WrapperAction::UserModified { on_disk_hash },
        _ => WrapperAction::WriteOurs {
            new_hash: template_hash,
        },
    }
}

/// Write the wrapper hash sidecar in the canonical on-disk format
/// (single line of 64 lowercase hex chars + trailing newline). Single
/// source of truth so `install_macos_service` and
/// `ensure_service_file_updated` cannot drift apart on the format
/// — a divergence would loop-rewrite the wrapper on every update.
/// Testing-reviewer flagged on PR #4286.
#[allow(dead_code)]
pub(super) fn write_wrapper_hash_sidecar(path: &Path, hash: &str) -> std::io::Result<()> {
    fs::write(path, format!("{hash}\n"))
}

#[cfg(target_os = "macos")]
fn ensure_service_file_updated(binary_path: &Path, quiet: bool) -> Result<()> {
    let home_dir = match dirs::home_dir() {
        Some(dir) => dir,
        None => return Ok(()), // Can't update wrapper without home dir
    };

    let plist_path = home_dir.join("Library/LaunchAgents/org.freenet.node.plist");

    // Only update if plist exists (user has installed as service)
    if !plist_path.exists() {
        return Ok(());
    }

    let wrapper_path = home_dir.join(".local/bin/freenet-service-wrapper.sh");
    let wrapper_hash_path = wrapper_path.with_extension("sh.hash");

    let new_wrapper_content = generate_wrapper_script(binary_path);

    // A non-UTF-8 wrapper on disk (very unusual for a shell script,
    // but possible if corruption snuck in) is treated the same as a
    // missing wrapper: we'll overwrite. Otherwise the whole update
    // path would abort with a misleading "Failed to read wrapper
    // script" error on an obviously-recoverable state.
    // Skeptical-reviewer flagged on PR #4286.
    let on_disk_wrapper = fs::read_to_string(&wrapper_path).ok();
    let sidecar_raw = fs::read_to_string(&wrapper_hash_path).ok();
    let action = decide_wrapper_action(
        &new_wrapper_content,
        on_disk_wrapper.as_deref(),
        sidecar_raw.as_deref(),
    );

    // Also force regeneration of the plist if it still points
    // StandardOutPath/StandardErrorPath at the unrotated freenet.log
    // paths (issue #4251). Read fails non-fatally: a transient FS
    // error should not kill the whole auto-update path. If we cannot
    // read the plist we conservatively skip the plist-regen step and
    // log a warning; the wrapper-side update still gets a chance.
    let plist_needs_update = match fs::read_to_string(&plist_path) {
        Ok(content) => launchd_plist_needs_regen(&content),
        Err(e) => {
            if !quiet {
                stderr_line!(
                    "Warning: failed to read launchd plist at {} for migration check: {}. \
                     Skipping plist regen.",
                    plist_path.display(),
                    e
                );
            }
            false
        }
    };

    // Step 1: act on the wrapper FIRST. The plist's ProgramArguments
    // points at this wrapper path, so the wrapper must exist and be
    // executable before we point launchd at it. If wrapper regen
    // fails we exit BEFORE rewriting the plist so the system stays
    // in its previous-working state.
    match &action {
        WrapperAction::UserModified { on_disk_hash } => {
            if !quiet {
                stderr_line!(
                    "Warning: wrapper script at {} differs from the current Freenet \
                     template AND from the hash recorded in {}, suggesting it has \
                     been hand-edited. Leaving it alone. To accept the bundled \
                     wrapper, delete the .sh.hash sidecar or reinstall via \
                     `freenet service install`. (on-disk hash: {})",
                    wrapper_path.display(),
                    wrapper_hash_path.display(),
                    on_disk_hash,
                );
            }
        }
        WrapperAction::UpToDate {
            backfill_sidecar: Some(h),
        } => {
            if let Err(e) = write_wrapper_hash_sidecar(&wrapper_hash_path, h) {
                if !quiet {
                    stderr_line!(
                        "Warning: failed to backfill wrapper hash sidecar at {}: {}.",
                        wrapper_hash_path.display(),
                        e
                    );
                }
            }
        }
        WrapperAction::UpToDate {
            backfill_sidecar: None,
        } => {}
        WrapperAction::WriteOurs { new_hash } => {
            if !quiet {
                println!("Updating service wrapper to add auto-update support...");
            }
            let wrapper_dir = wrapper_path
                .parent()
                .context("Wrapper path has no parent directory")?;
            fs::create_dir_all(wrapper_dir).context("Failed to create wrapper directory")?;

            if wrapper_path.exists() {
                let backup_path = wrapper_path.with_extension("sh.bak");
                if let Err(e) = fs::copy(&wrapper_path, &backup_path) {
                    if !quiet {
                        stderr_line!(
                            "Warning: Failed to backup wrapper script: {}. Continuing anyway.",
                            e
                        );
                    }
                } else if !quiet {
                    println!("Backed up existing wrapper script to {:?}", backup_path);
                }
            }

            fs::write(&wrapper_path, &new_wrapper_content)
                .context("Failed to write wrapper script")?;

            // Failed sidecar write only weakens future user-mod
            // protection; it does not invalidate the wrapper we
            // just wrote, so warn but continue.
            if let Err(e) = write_wrapper_hash_sidecar(&wrapper_hash_path, new_hash) {
                if !quiet {
                    stderr_line!(
                        "Warning: failed to write wrapper hash sidecar at {}: {}. \
                         User-modification detection on the next `freenet update` \
                         will fall back to treating the wrapper as ours.",
                        wrapper_hash_path.display(),
                        e
                    );
                }
            }

            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mut perms = fs::metadata(&wrapper_path)?.permissions();
                perms.set_mode(0o755);
                fs::set_permissions(&wrapper_path, perms)?;
            }

            if !quiet {
                println!("Service wrapper updated with auto-update hook.");
            }
        }
    }

    // Step 2: regenerate the plist AFTER the wrapper is in place,
    // then reload launchd so the new config takes effect immediately
    // (rather than waiting for the next user logout / reboot — see
    // issue #4251 re-review #1).
    if plist_needs_update {
        if !quiet {
            println!("Updating launchd plist to drop legacy log paths (issue #4251)...");
        }
        let log_dir = home_dir.join("Library/Logs/freenet");
        let plist_content = super::service::generate_plist(&wrapper_path, &log_dir);
        // Best-effort backup so a botched rewrite is recoverable.
        let backup_path = plist_path.with_extension("plist.bak");
        if let Err(e) = fs::copy(&plist_path, &backup_path) {
            if !quiet {
                stderr_line!(
                    "Warning: failed to back up plist: {}. Continuing anyway.",
                    e
                );
            }
        }
        fs::write(&plist_path, plist_content).context("Failed to write updated plist")?;

        // No automatic launchctl reload: when auto-update is driven by
        // the launchd-managed wrapper, `freenet update` runs as a child
        // of the wrapper's job tree. Apple documents `launchctl bootout`
        // as terminating the ENTIRE process tree of the agent — which
        // would kill the in-flight `freenet update` mid-call before the
        // subsequent `bootstrap` can run, silently failing in exactly
        // the auto-update path this code exists to support. (Detached
        // helpers race the bootout; `kickstart` does not re-read the
        // plist.) The new plist therefore takes effect at the next
        // user-driven reload or reboot. The wrapper-script rewrite
        // (issue #4251) DOES take effect at the next wrapper iteration
        // — that's where the dominant unbounded freenet.log growth was
        // coming from. Once the OS reads the new plist, the smaller
        // launchd-captured stdout/stderr also stops accumulating.
        if !quiet {
            println!(
                "launchd plist updated. To apply immediately without rebooting, run:\n  \
                 launchctl bootout gui/$(id -u) {plist}\n  \
                 launchctl bootstrap gui/$(id -u) {plist}",
                plist = plist_path.display()
            );
        }
    }

    Ok(())
}

/// Migrate old-style Windows Task Scheduler entries to registry Run key,
/// and ensure the run-wrapper command is used for auto-update and tray support.
#[cfg(target_os = "windows")]
fn ensure_service_file_updated(binary_path: &Path, quiet: bool) -> Result<()> {
    let exe_path_str = binary_path
        .to_str()
        .context("Executable path contains invalid UTF-8")?;
    let run_command = format!("\"{}\" service run-wrapper", exe_path_str);

    let hkcu = winreg::RegKey::predef(winreg::enums::HKEY_CURRENT_USER);

    // Check if registry Run key already has the correct command
    let current_value = hkcu
        .open_subkey(r"Software\Microsoft\Windows\CurrentVersion\Run")
        .ok()
        .and_then(|k| k.get_value::<String, _>("Freenet").ok());

    let needs_update = match &current_value {
        None => {
            // No registry entry — check if there's a legacy scheduled task to migrate
            std::process::Command::new("schtasks")
                .args(["/query", "/tn", "Freenet"])
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .status()
                .map(|s| s.success())
                .unwrap_or(false)
        }
        Some(val) => !val.contains("run-wrapper"),
    };

    if !needs_update {
        return Ok(());
    }

    if !quiet {
        println!("Migrating Freenet autostart to registry Run key...");
    }

    // Write registry Run key
    let (run_key, _) = hkcu
        .create_subkey(r"Software\Microsoft\Windows\CurrentVersion\Run")
        .context("Failed to open registry Run key")?;
    run_key
        .set_value("Freenet", &run_command)
        .context("Failed to write Freenet registry entry")?;

    // Clean up legacy scheduled task (best-effort, may need admin)
    drop(
        std::process::Command::new("schtasks")
            .args(["/delete", "/tn", "Freenet", "/f"])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status(),
    );

    if !quiet {
        println!("Freenet autostart migrated successfully.");
    }

    Ok(())
}

/// No-op on other platforms
#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
fn ensure_service_file_updated(_binary_path: &Path, _quiet: bool) -> Result<()> {
    Ok(())
}

/// Normalize a file's parent directory path, treating a bare relative filename's
/// empty parent (`""`) as `"."`.
fn normalized_parent(path: &Path) -> Result<&Path> {
    let parent = path
        .parent()
        .context("Destination path has no parent directory")?;
    if parent.as_os_str().is_empty() {
        Ok(Path::new("."))
    } else {
        Ok(parent)
    }
}

/// Compare file names using the platform's path-casing semantics (ASCII
/// case-insensitive on Windows NTFS, exact on Unix).
fn backup_name_eq(a: &str, b: &str) -> bool {
    #[cfg(windows)]
    {
        a.eq_ignore_ascii_case(b)
    }
    #[cfg(not(windows))]
    {
        a == b
    }
}

/// Strip a filename prefix using platform path-casing semantics.
fn strip_backup_name_prefix<'a>(name: &'a str, prefix: &str) -> Option<&'a str> {
    #[cfg(windows)]
    {
        if name.len() >= prefix.len()
            && name.is_char_boundary(prefix.len())
            && name[..prefix.len()].eq_ignore_ascii_case(prefix)
        {
            Some(&name[prefix.len()..])
        } else {
            None
        }
    }
    #[cfg(not(windows))]
    {
        name.strip_prefix(prefix)
    }
}

/// Returns true only when `path` definitely does not exist (`ErrorKind::NotFound`).
///
/// On Windows, a delete-pending file (`STATUS_DELETE_PENDING`) returns
/// `PermissionDenied` from `symlink_metadata`, not `NotFound`; treating any
/// error as "slot free" would pick an un-renamable delete-pending path.
#[cfg_attr(unix, allow(dead_code))]
fn path_is_free(path: &Path) -> bool {
    matches!(fs::symlink_metadata(path), Err(e) if e.kind() == io::ErrorKind::NotFound)
}

/// Primary backup path used when a platform requires moving `dest` aside before
/// installing the replacement (Windows). Between those two renames there is no
/// binary at `dest`, so a supervisor that kills `freenet update` there puts the
/// moved-aside binary back (the run wrapper's crash-loop update, #6152).
pub(crate) fn binary_backup_path(dest: &Path) -> PathBuf {
    dest.with_extension("old")
}

/// Returns true if `candidate` is either the primary [`binary_backup_path`] for
/// `dest` (`freenet.old`) or a rotated unique fallback backup
/// (`freenet.old.<pid>` / `freenet.old.<pid>.<seq>`) in the same directory.
pub(crate) fn is_binary_backup_file(dest: &Path, candidate: &Path) -> bool {
    let Ok(dest_parent) = normalized_parent(dest) else {
        return false;
    };
    let Ok(cand_parent) = normalized_parent(candidate) else {
        return false;
    };
    if cand_parent != dest_parent {
        return false;
    }
    let Some(dest_name) = dest.file_name().and_then(|n| n.to_str()) else {
        return false;
    };
    let Some(cand_name) = candidate.file_name().and_then(|n| n.to_str()) else {
        return false;
    };
    if backup_name_eq(cand_name, dest_name) {
        return false;
    }
    let backup = binary_backup_path(dest);
    let Some(base_name) = backup.file_name().and_then(|n| n.to_str()) else {
        return false;
    };
    if backup_name_eq(cand_name, base_name) {
        return true;
    }
    let Some(suffix) =
        strip_backup_name_prefix(cand_name, base_name).and_then(|s| s.strip_prefix('.'))
    else {
        return false;
    };
    !suffix.is_empty()
        && !suffix.starts_with('.')
        && !suffix.ends_with('.')
        && !suffix.contains("..")
        && suffix.bytes().all(|b| b.is_ascii_digit() || b == b'.')
}

/// Find existing backup files for `dest` in priority order for crash recovery:
/// newest modification time first, then rotated fallback backups
/// (`freenet.old.<pid>*`) ahead of `freenet.old` on mtime tie, then
/// deterministic name order.
pub(crate) fn find_binary_backup_candidates(dest: &Path) -> Vec<PathBuf> {
    let Ok(parent) = normalized_parent(dest) else {
        return Vec::new();
    };
    let primary = binary_backup_path(dest);
    let Some(base_name) = primary.file_name().and_then(|n| n.to_str()) else {
        return Vec::new();
    };
    let Ok(entries) = fs::read_dir(parent) else {
        return Vec::new();
    };
    let mut found: Vec<(std::time::SystemTime, bool, String, PathBuf)> = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if !is_binary_backup_file(dest, &path) {
            continue;
        }
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        if !file_type.is_file() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().into_owned();
        let is_rotated = !backup_name_eq(&name, base_name);
        let mtime = entry
            .metadata()
            .and_then(|m| m.modified())
            .unwrap_or(std::time::UNIX_EPOCH);
        found.push((mtime, is_rotated, name, path));
    }
    found.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| b.1.cmp(&a.1))
            .then_with(|| b.2.cmp(&a.2))
    });
    found.into_iter().map(|(_, _, _, p)| p).collect()
}

static REPLACE_TEMP_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Age threshold after which orphaned `.{file_name}.new.<pid>.<seq>.tmp`
/// staging files from killed or AV-interrupted updates are swept.
const STALE_STAGING_TEMP_MAX_AGE: std::time::Duration = std::time::Duration::from_secs(3600);

/// Maximum `create_new(true)` staging-filename attempts before failing.
const MAX_STAGE_TEMP_ATTEMPTS: usize = 64;

/// Maximum numeric sequence suffix for rotated Windows backup paths
/// (`freenet.old.<pid>.<seq>`).
#[cfg_attr(unix, allow(dead_code))]
const MAX_BACKUP_ROTATION_SEQUENCE: u32 = 1024;

/// Maximum rotated backup targets tried if moving `dest` aside encounters
/// concurrent collisions or delete-pending slots on Windows.
#[cfg_attr(unix, allow(dead_code))]
const MAX_BACKUP_RENAME_ATTEMPTS: usize = 8;

/// Copy `new_binary` into a unique same-directory staging file, apply executable
/// permissions on Unix, and `sync_all()` the file before returning its path.
fn stage_binary_to_temp(new_binary: &Path, parent_dir: &Path, dest: &Path) -> Result<PathBuf> {
    let file_name = dest.file_name().unwrap_or_default().to_string_lossy();
    let pid = std::process::id();

    let mut src = File::open(new_binary).context("Failed to open new binary for installation")?;

    let mut last_err = None;
    let mut staged: Option<(PathBuf, File)> = None;
    for _ in 0..MAX_STAGE_TEMP_ATTEMPTS {
        let seq = REPLACE_TEMP_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let candidate = parent_dir.join(format!(".{file_name}.new.{pid}.{seq}.tmp"));
        match fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&candidate)
        {
            Ok(file) => {
                staged = Some((candidate, file));
                break;
            }
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                last_err = Some(e);
            }
            Err(e) => {
                return Err(e).context("Failed to create staging file in target directory");
            }
        }
    }
    let (temp_new, mut dst) = staged.ok_or_else(|| {
        last_err
            .map(anyhow::Error::from)
            .unwrap_or_else(|| anyhow::anyhow!("exhausted staging file candidates"))
            .context("Failed to create unique staging file in target directory")
    })?;

    let stage_result: io::Result<()> = (|| {
        io::copy(&mut src, &mut dst)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut perms = dst.metadata()?.permissions();
            perms.set_mode(0o755);
            dst.set_permissions(perms)?;
        }
        dst.sync_all()?;
        Ok(())
    })();

    drop(dst);
    if let Err(e) = stage_result {
        drop(fs::remove_file(&temp_new));
        return Err(e).context("Failed to copy and sync new binary to target directory");
    }

    Ok(temp_new)
}

/// Best-effort sweep of old orphaned `.{file_name}.new.<pid>.<seq>.tmp` files
/// left behind by hard-killed or AV-interrupted previous updates.
fn sweep_stale_staging_temps(parent_dir: &Path, dest: &Path) {
    let Some(file_name) = dest.file_name().and_then(|n| n.to_str()) else {
        return;
    };
    let prefix = format!(".{file_name}.new.");
    let our_prefix = format!(".{file_name}.new.{}.", std::process::id());
    let now = std::time::SystemTime::now();
    let Ok(entries) = fs::read_dir(parent_dir) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if !name.ends_with(".tmp") {
            continue;
        }
        if strip_backup_name_prefix(&name, &prefix).is_none()
            || strip_backup_name_prefix(&name, &our_prefix).is_some()
        {
            continue;
        }
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if !meta.is_file() {
            continue;
        }
        let is_old = meta
            .modified()
            .ok()
            .and_then(|m| now.duration_since(m).ok())
            .is_some_and(|age| age >= STALE_STAGING_TEMP_MAX_AGE);
        if is_old {
            drop(fs::remove_file(entry.path()));
        }
    }
}

/// Best-effort fsync of `dir` after a directory entry rename on Unix so the
/// updated entry is durable across power loss. Filesystems that do not support
/// directory fsync (e.g. returning `EINVAL`) are ignored.
fn sync_parent_dir(dir: &Path) {
    #[cfg(unix)]
    {
        if let Ok(dir_file) = File::open(dir) {
            drop(dir_file.sync_all());
        }
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
    }
}

#[cfg_attr(unix, allow(dead_code))]
fn cleanup_stale_backups(
    dest: &Path,
    active_backup: Option<&Path>,
    remove_fn: &impl Fn(&Path) -> io::Result<()>,
) {
    for candidate in find_binary_backup_candidates(dest) {
        if let Err(e) = remove_fn(&candidate) {
            if active_backup.is_some_and(|b| b == candidate) {
                stderr_line!(
                    "Warning: Failed to remove backup file {}: {}",
                    candidate.display(),
                    e
                );
            }
        }
    }
}

#[cfg_attr(unix, allow(dead_code))]
fn next_unique_rotated_backup_path(
    dest: &Path,
    pid: u32,
    start_seq: u32,
) -> Result<(PathBuf, u32)> {
    let parent_dir = normalized_parent(dest)?;
    let primary = binary_backup_path(dest);
    let base_name = primary
        .file_name()
        .and_then(|n| n.to_str())
        .context("Invalid backup file name")?;

    if start_seq == 0 {
        let first = parent_dir.join(format!("{base_name}.{pid}"));
        if path_is_free(&first) {
            return Ok((first, 1));
        }
    }
    let first_numbered = start_seq.max(1);
    for seq in first_numbered..=MAX_BACKUP_ROTATION_SEQUENCE {
        let candidate = parent_dir.join(format!("{base_name}.{pid}.{seq}"));
        if path_is_free(&candidate) {
            return Ok((candidate, seq + 1));
        }
    }
    anyhow::bail!(
        "Could not allocate a unique backup path for {} after {MAX_BACKUP_ROTATION_SEQUENCE} attempts",
        dest.display()
    )
}

#[cfg_attr(unix, allow(dead_code))]
fn choose_backup_path(
    dest: &Path,
    pid: u32,
    remove_fn: &impl Fn(&Path) -> io::Result<()>,
) -> Result<(PathBuf, u32)> {
    let primary = binary_backup_path(dest);
    // Only try freeing the primary slot before moving `dest` aside; defer
    // sweeping other stale backups until the new binary is safely installed at
    // `dest` so retries never delete a surviving recovery copy prematurely.
    if !path_is_free(&primary) {
        drop(remove_fn(&primary));
    }
    if path_is_free(&primary) {
        return Ok((primary, 0));
    }
    // Primary backup could not be removed (e.g. still locked or delete-pending
    // on Windows from a prior update). Use a unique rotated backup path so the
    // update is not blocked until reboot.
    next_unique_rotated_backup_path(dest, pid, 0)
}

/// Two-step move-aside replacement used on Windows (where overwriting a running
/// executable directly fails, but renaming it aside succeeds). Exposed as a
/// cross-platform helper so Unix test suites also verify locked-backup fallback
/// and rollback behavior.
#[cfg_attr(unix, allow(dead_code))]
fn replace_binary_two_step(
    new_binary: &Path,
    dest: &Path,
    pid: u32,
    remove_fn: impl Fn(&Path) -> io::Result<()>,
) -> Result<PathBuf> {
    replace_binary_two_step_with_rename(new_binary, dest, pid, remove_fn, |from, to| {
        fs::rename(from, to)
    })
}

#[cfg_attr(unix, allow(dead_code))]
fn replace_binary_two_step_with_rename(
    new_binary: &Path,
    dest: &Path,
    pid: u32,
    remove_fn: impl Fn(&Path) -> io::Result<()>,
    rename_fn: impl Fn(&Path, &Path) -> io::Result<()>,
) -> Result<PathBuf> {
    let parent_dir = normalized_parent(dest)?;

    // Stage the new binary in the same directory and fsync it before touching dest.
    let temp_new = stage_binary_to_temp(new_binary, parent_dir, dest)?;

    let mut backup_path = binary_backup_path(dest);
    let mut moved_old = false;

    if fs::symlink_metadata(dest).is_ok() {
        let (initial_backup, mut next_seq) = match choose_backup_path(dest, pid, &remove_fn) {
            Ok(pair) => pair,
            Err(e) => {
                drop(fs::remove_file(&temp_new));
                return Err(e);
            }
        };
        backup_path = initial_backup;

        let mut last_err = None;
        for attempt in 0..MAX_BACKUP_RENAME_ATTEMPTS {
            match rename_fn(dest, &backup_path) {
                Ok(()) => {
                    last_err = None;
                    moved_old = true;
                    break;
                }
                Err(e) => {
                    last_err = Some(e);
                    if attempt + 1 == MAX_BACKUP_RENAME_ATTEMPTS
                        || fs::symlink_metadata(dest).is_err()
                    {
                        break;
                    }
                    match next_unique_rotated_backup_path(dest, pid, next_seq) {
                        Ok((fallback, seq_after)) => {
                            backup_path = fallback;
                            next_seq = seq_after;
                        }
                        Err(_) => break,
                    }
                }
            }
        }
        if let Some(e) = last_err {
            drop(fs::remove_file(&temp_new));
            #[cfg(unix)]
            let ctx = "Failed to backup current binary. If the binary is root-owned, run `freenet update` from a root login (`sudo -i`); `sudo freenet update` with your own home directory is refused.";
            #[cfg(not(unix))]
            let ctx = "Failed to backup current binary";
            return Err(e).context(ctx);
        }
    }

    if let Err(e) = rename_fn(&temp_new, dest) {
        if moved_old && fs::symlink_metadata(&backup_path).is_ok() {
            if let Err(restore_err) = fs::rename(&backup_path, dest) {
                stderr_line!(
                    "CRITICAL: Failed to restore backup after update failure. \
                     Original binary may be at: {}",
                    backup_path.display()
                );
                stderr_line!("Restore error: {}", restore_err);
            }
        }
        drop(fs::remove_file(&temp_new));
        return Err(e).context("Failed to install new binary");
    }

    sync_parent_dir(parent_dir);

    // Only after the new binary is installed at `dest`, clean up the backup we
    // just created (non-fatal on Windows when `dest` was the running exe) along
    // with any previously locked backups whose processes have since exited.
    let active = moved_old.then_some(backup_path.as_path());
    cleanup_stale_backups(dest, active, &remove_fn);
    sweep_stale_staging_temps(parent_dir, dest);

    Ok(backup_path)
}

/// Replace the binary at `dest` with `new_binary`.
///
/// Both platforms first stage `new_binary` into a unique `create_new(true)`
/// file in `dest`'s directory and call `sync_all()`. On Unix, `dest` is then
/// replaced with a single atomic `rename(2)` (no missing-binary window). On
/// Windows, `dest` is moved aside to `freenet.old` (or a unique rotated
/// `freenet.old.<pid>[.<seq>]` if `freenet.old` is locked or delete-pending)
/// before renaming the staged file into place, with rollback on failure.
///
/// # Errors
///
/// Returns an error if `dest` has no parent directory, if `new_binary` cannot
/// be staged or synced, or if the rename into `dest` (or move-aside backup on
/// Windows) fails.
pub(crate) fn replace_binary(new_binary: &Path, dest: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        let parent_dir = normalized_parent(dest)?;
        let temp_new = stage_binary_to_temp(new_binary, parent_dir, dest)?;

        // On Unix, rename(2) atomically replaces the directory entry at `dest`
        // with zero window where `dest` is missing, while any running process
        // keeps its old inode mapped until it exits.
        if let Err(e) = fs::rename(&temp_new, dest) {
            drop(fs::remove_file(&temp_new));
            return Err(e).context("Failed to install new binary. If the binary is root-owned, run `freenet update` from a root login (`sudo -i`); `sudo freenet update` with your own home directory is refused.");
        }

        sync_parent_dir(parent_dir);
        sweep_stale_staging_temps(parent_dir, dest);
        Ok(())
    }

    #[cfg(not(unix))]
    {
        replace_binary_two_step(new_binary, dest, std::process::id(), |path| {
            fs::remove_file(path)
        })?;
        Ok(())
    }
}

#[cfg(target_os = "linux")]
fn is_systemd_service_active() -> bool {
    std::process::Command::new("systemctl")
        .args(["--user", "is-active", "--quiet", "freenet"])
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

#[cfg(target_os = "macos")]
fn is_launchd_service_active() -> bool {
    std::process::Command::new("launchctl")
        .args(["list", "org.freenet.node"])
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

#[cfg(target_os = "windows")]
fn is_windows_wrapper_running() -> bool {
    std::process::Command::new("tasklist")
        .args(["/fi", "imagename eq freenet.exe", "/fo", "csv", "/nh"])
        .output()
        .map(|o| {
            let stdout = String::from_utf8_lossy(&o.stdout);
            // Check that there's another freenet.exe besides ourselves
            stdout.matches("freenet.exe").count() > 1
        })
        .unwrap_or(false)
}

// ── macOS DMG-swap update support ──

/// Cache directory for the updater script runtime + log. Staged bundles
/// live beside the target (see `bundle_staging_path`) so `rename(2)`
/// stays same-volume. Uses `dirs::cache_dir()` which on macOS resolves
/// to `~/Library/Caches`.
#[cfg(target_os = "macos")]
fn bundle_updater_cache_root() -> Result<PathBuf> {
    dirs::cache_dir()
        .map(|d| d.join("Freenet"))
        .context("Could not resolve user cache directory")
}

/// Path where we stage the new .app during an update. Must be on the
/// same APFS volume as the target bundle so the final `rename(2)` the
/// updater script performs is atomic (skeptical H2). We use a hidden
/// sibling of the target named with our PID to avoid clashing with
/// concurrent updates and to keep filesystem cleanup obvious.
#[cfg(target_os = "macos")]
fn bundle_staging_path(target_bundle: &Path) -> Result<PathBuf> {
    let parent = target_bundle
        .parent()
        .context("Target bundle has no parent directory")?;
    let pid = std::process::id();
    Ok(parent.join(format!(".Freenet.app.staging.{pid}")))
}

#[cfg(target_os = "macos")]
fn updater_runtime_dir() -> Result<PathBuf> {
    Ok(bundle_updater_cache_root()?.join("updater"))
}

/// Lockfile-backed exclusion for concurrent update attempts. Returns a
/// guard that holds the flock until dropped. Concurrent `freenet update`
/// invocations (e.g. tray-triggered racing with auto-update-on-exit-42)
/// must be serialized or they can stomp each other's staging and leave
/// the user with no installed bundle (skeptical H1).
#[cfg(target_os = "macos")]
fn acquire_update_lock() -> Result<UpdateLock> {
    use std::os::unix::io::AsRawFd;
    let dir = updater_runtime_dir()?;
    std::fs::create_dir_all(&dir)?;
    let lock_path = dir.join("update.lock");
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&lock_path)
        .context("Failed to open update lockfile")?;
    // flock with LOCK_EX | LOCK_NB: fail fast instead of queueing. A
    // parallel updater should bail rather than serialize behind us.
    // SAFETY: `file.as_raw_fd()` returns an owned, open file descriptor
    // for the duration of this function; libc::flock only consults the
    // fd and the constant flag bits, with no pointer arguments.
    let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if rc != 0 {
        anyhow::bail!(
            "Another Freenet update is already in progress (lockfile held: {})",
            lock_path.display()
        );
    }
    Ok(UpdateLock { _file: file })
}

#[cfg(target_os = "macos")]
struct UpdateLock {
    // Held only to keep the flock alive; dropped releases the lock.
    _file: std::fs::File,
}

/// Scope guard that detaches an hdiutil-mounted volume when it goes out
/// of scope. Ensures the mount is cleaned up on every exit path from
/// `maybe_perform_bundle_update`, including `?` early-returns.
#[cfg(target_os = "macos")]
struct MountDetachOnDrop {
    mount_point: PathBuf,
}

#[cfg(target_os = "macos")]
impl Drop for MountDetachOnDrop {
    fn drop(&mut self) {
        hdiutil_detach(&self.mount_point).ok();
    }
}

#[cfg(target_os = "macos")]
fn hdiutil_attach(dmg: &Path, mount_point: &Path) -> Result<()> {
    let output = std::process::Command::new("hdiutil")
        .args(["attach", "-nobrowse", "-readonly", "-mountpoint"])
        .arg(mount_point)
        .arg(dmg)
        .output()
        .context("Failed to spawn hdiutil")?;
    if !output.status.success() {
        anyhow::bail!(
            "hdiutil attach failed ({}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    Ok(())
}

#[cfg(target_os = "macos")]
fn hdiutil_detach(mount_point: &Path) -> Result<()> {
    // `-force` so a stuck unmount from a prior crashed run doesn't pin
    // us indefinitely. Attach is read-only, so there's no data at risk.
    let output = std::process::Command::new("hdiutil")
        .args(["detach", "-force"])
        .arg(mount_point)
        .output()
        .context("Failed to spawn hdiutil")?;
    if !output.status.success() {
        anyhow::bail!(
            "hdiutil detach failed ({}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    Ok(())
}

/// Materialize the macOS bundle updater script onto disk. We ship it as
/// an embedded `include_str!` so the Freenet binary is self-contained
/// even when installed from crates.io without the `scripts/` directory.
#[cfg(target_os = "macos")]
fn write_updater_script() -> Result<PathBuf> {
    const SCRIPT: &str = include_str!("../../../scripts/macos-bundle-updater.sh");
    let dir = updater_runtime_dir()?;
    std::fs::create_dir_all(&dir)?;
    let path = dir.join("macos-bundle-updater.sh");
    std::fs::write(&path, SCRIPT)?;
    use std::os::unix::fs::PermissionsExt;
    let mut perms = std::fs::metadata(&path)?.permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&path, perms)?;
    Ok(path)
}

/// Spawn the bundle updater in a detached process group so it survives
/// when the current process exits (which it is about to, so the bundle
/// can be swapped).
#[cfg(target_os = "macos")]
fn spawn_detached_updater(script: &Path, current_app: &Path, staged_app: &Path) -> Result<()> {
    use std::os::unix::process::CommandExt;
    use std::process::{Command, Stdio};
    let log_path = updater_runtime_dir()?.join("updater.log");
    let mut cmd = Command::new("/bin/bash");
    cmd.arg(script)
        .arg(current_app)
        .arg(staged_app)
        .arg(&log_path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    // Detach the updater from the parent's session AND process group so
    // it survives SIGHUP if the user closes a parent Terminal, and isn't
    // swept up as our own child on exit. `setsid` makes a new session
    // (which implicitly makes a new process group); the subsequent
    // `setpgid(0, 0)` is redundant but cheap belt-and-braces. Without
    // `setsid`, a terminal-parent session delivers SIGHUP to all
    // descendants on close, killing the updater mid-swap (skeptical M5).
    //
    // SAFETY: `pre_exec` is unsafe because the closure runs between
    // fork and exec, where only async-signal-safe functions are
    // allowed. `libc::setsid` and `libc::setpgid(0, 0)` are both
    // async-signal-safe per POSIX and do not allocate or touch
    // user-provided pointers.
    unsafe {
        cmd.pre_exec(|| {
            if libc::setsid() == -1 {
                // setsid fails if we're already a session leader.
                // That's fine; the setpgid below still detaches us
                // from the parent's process group.
            }
            libc::setpgid(0, 0);
            Ok(())
        });
    }
    cmd.spawn().context("Failed to spawn detached updater")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    // ---- Issue #4287: systemd-unit-content-equality staleness detection. ----
    //
    // Before #4287 the Linux unit-staleness check (`systemd_unit_needs_regen`)
    // grepped for a fixed set of marker substrings (`ExecStopPost=`,
    // `SuccessExitStatus=42`, `RestartPreventExitStatus=43`, and the absence
    // of the legacy `StandardOutput=append:` target). Any future template
    // change introducing a NEW directive (a new `ExecStartPre=`, a changed
    // `Restart=` policy, an extra `SuccessExitStatus` value, etc.) would be
    // invisible to the check: a stale unit still containing the three markers
    // returned "up to date" and the update silently failed to propagate to
    // existing Linux installs. This is the exact anti-pattern #3967/#4286
    // surfaced on macOS.
    //
    // The fix reuses the cross-platform `decide_wrapper_action` decision
    // matrix (equality against the current template + `.service.hash`
    // sidecar for user-modification protection). The tests below exercise
    // that matrix with synthetic systemd-unit text so they run on EVERY CI
    // runner, not just Linux — closing the same "platform-gated path not
    // tested in CI" gap #4286 closed for macOS.

    /// Synthetic "current template" systemd unit + its hash, for the
    /// decision-matrix tests below. The exact text is irrelevant; what
    /// matters is whether the on-disk unit we feed in equals it.
    fn fixture_unit() -> (String, String) {
        let t = "[Service]\nExecStart=/usr/local/bin/freenet network\nSuccessExitStatus=42 43\n"
            .to_string();
        let h = wrapper_content_hash(&t);
        (t, h)
    }

    #[test]
    fn systemd_unit_new_directive_drift_is_detected_4287() {
        // The motivating scenario: a unit that still satisfies the OLD
        // marker check (has ExecStopPost / SuccessExitStatus=42 /
        // RestartPreventExitStatus=43) but is missing a hypothetical
        // future directive present in the current template. The old
        // marker grep returned "up to date"; equality detects the drift.
        let template = "[Service]\nExecStartPre=/usr/local/bin/freenet preflight\nExecStopPost=-/bin/sh -c '...'\nSuccessExitStatus=42 43\nRestartPreventExitStatus=43\n";
        let stale_but_markers_present = "[Service]\nExecStopPost=-/bin/sh -c '...'\nSuccessExitStatus=42 43\nRestartPreventExitStatus=43\n";
        // No sidecar (migration shape for existing installs) → WriteOurs.
        assert_eq!(
            decide_wrapper_action(template, Some(stale_but_markers_present), None),
            WrapperAction::WriteOurs {
                new_hash: wrapper_content_hash(template)
            },
            "a unit missing a new template directive must be detected as \
             drifted even though the legacy markers are all present (#4287)"
        );
    }

    #[test]
    fn systemd_unit_no_sidecar_stale_migrates_to_ours_4287() {
        // Pre-#4287 install: unit differs from current template (e.g.
        // legacy append:freenet.log target) and no sidecar exists.
        // Treat as ours so the host migrates on the next update.
        let (template, template_hash) = fixture_unit();
        let legacy = "[Service]\nExecStart=/usr/local/bin/freenet network\nStandardOutput=append:/home/u/.local/state/freenet/freenet.log\n";
        assert_eq!(
            decide_wrapper_action(&template, Some(legacy), None),
            WrapperAction::WriteOurs {
                new_hash: template_hash
            }
        );
    }

    #[test]
    fn systemd_unit_identical_to_template_with_sidecar_is_noop_4287() {
        // The post-#4287 fresh-install shape: unit byte-matches the
        // template AND a matching sidecar exists → no rewrite, no
        // daemon-reload loop.
        let (template, template_hash) = fixture_unit();
        assert_eq!(
            decide_wrapper_action(&template, Some(&template), Some(&template_hash)),
            WrapperAction::UpToDate {
                backfill_sidecar: None
            }
        );
    }

    #[test]
    fn systemd_unit_identical_to_template_missing_sidecar_backfills_4287() {
        // Migration self-heal: a pre-#4287 unit that happens to already
        // match today's template gets a sidecar backfilled so a future
        // hand-edit is detected instead of silently clobbered.
        let (template, template_hash) = fixture_unit();
        assert_eq!(
            decide_wrapper_action(&template, Some(&template), None),
            WrapperAction::UpToDate {
                backfill_sidecar: Some(template_hash)
            }
        );
    }

    #[test]
    fn systemd_unit_user_modified_is_preserved_4287() {
        // Unit differs from the template AND the sidecar records a hash
        // that doesn't match the on-disk content → operator hand-edited
        // it. Leave it alone.
        let (template, _) = fixture_unit();
        let edited = "[Service]\nExecStart=/usr/local/bin/freenet network --custom-flag\n";
        let edited_hash = wrapper_content_hash(edited);
        let prior_freenet_hash =
            wrapper_content_hash("[Service]\nExecStart=/usr/local/bin/freenet network\n");
        assert_eq!(
            decide_wrapper_action(&template, Some(edited), Some(&prior_freenet_hash)),
            WrapperAction::UserModified {
                on_disk_hash: edited_hash
            }
        );
    }

    #[test]
    fn systemd_unit_malformed_sidecar_treated_as_missing_4287() {
        // A truncated/corrupted `.service.hash` (e.g. from an interrupted
        // prior write) must NOT lock a stale unit into permanent
        // UserModified — fall through to WriteOurs so the host recovers.
        let (template, template_hash) = fixture_unit();
        let stale = "[Service]\nExecStart=/usr/local/bin/freenet network\n# old\n";
        assert_eq!(
            decide_wrapper_action(&template, Some(stale), Some("deadbe")),
            WrapperAction::WriteOurs {
                new_hash: template_hash
            }
        );
    }

    /// Linux-only: the REAL generators must be deterministic, otherwise
    /// the equality check would flag the freshly-installed unit as stale
    /// on every `freenet update` and loop-rewrite it forever. Mirrors
    /// `freshly_generated_wrapper_does_not_trigger_regen_loop` for macOS.
    #[test]
    #[cfg(target_os = "linux")]
    fn freshly_generated_systemd_unit_does_not_trigger_regen_loop_4287() {
        use std::path::PathBuf;
        let binary = PathBuf::from("/usr/local/bin/freenet");
        let log_dir = PathBuf::from("/home/u/.local/state/freenet");

        // User unit: install shape (unit + matching sidecar) → no-op.
        let user_unit = generate_user_service_file(&binary, &log_dir);
        let user_hash = wrapper_content_hash(&user_unit);
        assert_eq!(
            decide_wrapper_action(&user_unit, Some(&user_unit), Some(&user_hash)),
            WrapperAction::UpToDate {
                backfill_sidecar: None
            },
            "a freshly generated user unit with a matching sidecar must be \
             a no-op — otherwise every `freenet update` loops rewriting it"
        );

        // System unit: same determinism contract, plus the User=/HOME=
        // round-trip that `render_current_systemd_unit` relies on.
        let home = PathBuf::from("/home/svc");
        let system_unit = generate_system_service_file(&binary, &log_dir, "svc", &home);
        let system_hash = wrapper_content_hash(&system_unit);
        assert_eq!(
            decide_wrapper_action(&system_unit, Some(&system_unit), Some(&system_hash)),
            WrapperAction::UpToDate {
                backfill_sidecar: None
            },
        );
    }

    /// Linux-only: a unit written by the previous template (the current
    /// template without `OOMPolicy=continue`) is detected as stale and
    /// rewritten, with or without a sidecar, while a hand-edited unit
    /// (differs from both old and new template, sidecar records the old
    /// hash) is skipped.
    #[test]
    #[cfg(target_os = "linux")]
    fn previous_template_without_oom_policy_is_rewritten_user_edit_is_skipped() {
        use std::path::PathBuf;
        let binary = PathBuf::from("/usr/local/bin/freenet");
        let log_dir = PathBuf::from("/home/u/.local/state/freenet");
        let home = PathBuf::from("/home/svc");
        let strip = |unit: &str| {
            // Remove the whole block (comment lines and directive) so the result is
            // what a node installed before this change has.
            let start = unit
                .find("# Do not stop the unit when a process other than the main process is\n")
                .expect("template must contain the OOMPolicy comment block");
            let end = unit.find("OOMPolicy=continue\n").expect("directive")
                + "OOMPolicy=continue\n".len();
            format!("{}{}", &unit[..start], &unit[end..])
        };

        let units = [
            generate_user_service_file(&binary, &log_dir),
            generate_system_service_file(&binary, &log_dir, "svc", &home),
        ];
        for new_unit in units {
            assert!(new_unit.contains("OOMPolicy=continue\n"));
            let previous = strip(&new_unit);
            assert_ne!(previous, new_unit);
            let previous_hash = wrapper_content_hash(&previous);
            let new_hash = wrapper_content_hash(&new_unit);

            // Sidecar records the previous template: stale, rewrite.
            assert_eq!(
                decide_wrapper_action(&new_unit, Some(&previous), Some(&previous_hash)),
                WrapperAction::WriteOurs {
                    new_hash: new_hash.clone()
                }
            );
            // No sidecar (installs that predate it): treated as ours, rewrite.
            assert_eq!(
                decide_wrapper_action(&new_unit, Some(&previous), None),
                WrapperAction::WriteOurs {
                    new_hash: new_hash.clone()
                }
            );
            // Hand-edited unit: sidecar still records the previous template.
            // MemoryMax is per host; 1G is a value the template never renders.
            let memory_max = previous
                .lines()
                .find(|l| l.starts_with("MemoryMax="))
                .expect("the unit sets MemoryMax");
            let edited = previous.replace(memory_max, "MemoryMax=1G");
            assert_ne!(edited, previous);
            assert_eq!(
                decide_wrapper_action(&new_unit, Some(&edited), Some(&previous_hash)),
                WrapperAction::UserModified {
                    on_disk_hash: wrapper_content_hash(&edited)
                }
            );
        }
    }

    /// A unit installed when this host rendered `MemoryMax=2048M`, with a
    /// matching sidecar, is ours and stale once the template renders a larger
    /// value: it is rewritten (WriteOurs), never treated as hand-edited, for
    /// both the user and the system unit.
    #[test]
    #[cfg(target_os = "linux")]
    fn a_unit_with_the_old_memory_max_is_rewritten_with_the_new_one() {
        use super::super::service::{
            generate_system_service_file_with_memory_max,
            generate_user_service_file_with_memory_max,
        };
        use std::path::PathBuf;
        let binary = PathBuf::from("/usr/local/bin/freenet");
        let log_dir = PathBuf::from("/home/u/.local/state/freenet");
        let home = PathBuf::from("/home/svc");
        let render = |memory_max: &str| {
            [
                generate_user_service_file_with_memory_max(&binary, &log_dir, memory_max),
                generate_system_service_file_with_memory_max(
                    &binary, &log_dir, "svc", &home, memory_max,
                ),
            ]
        };
        for (old, new) in render("2048M").into_iter().zip(render("3072M")) {
            assert!(old.contains("\nMemoryMax=2048M\n"));
            assert!(new.contains("\nMemoryMax=3072M\n"));
            let old_hash = wrapper_content_hash(&old);
            assert_eq!(
                decide_wrapper_action(&new, Some(&old), Some(&old_hash)),
                WrapperAction::WriteOurs {
                    new_hash: wrapper_content_hash(&new)
                }
            );
            // Same host, same value: nothing to do.
            assert_eq!(
                decide_wrapper_action(&new, Some(&new), Some(&wrapper_content_hash(&new))),
                WrapperAction::UpToDate {
                    backfill_sidecar: None
                }
            );
        }
    }

    /// Linux-only: `render_current_systemd_unit` must reproduce the
    /// exact bytes of an installed system unit when fed that unit back
    /// as `existing` (it re-extracts `User=` / `Environment=HOME=`). If
    /// this round-trip drifted, every update would treat a fine unit as
    /// stale. Covers the issue's explicit "User=/Environment= override"
    /// edge case.
    #[test]
    #[cfg(target_os = "linux")]
    fn render_current_systemd_unit_round_trips_user_and_home_4287() {
        use std::path::PathBuf;
        let binary = PathBuf::from("/usr/local/bin/freenet");
        let home = PathBuf::from("/home/customsvc");
        let log_dir = home.join(".local/state/freenet");
        let installed = generate_system_service_file(&binary, &log_dir, "customsvc", &home);

        let rendered = render_current_systemd_unit(&binary, &installed, true)
            .expect("render must succeed for a well-formed system unit");
        assert_eq!(
            rendered, installed,
            "re-rendering an installed system unit must reproduce it \
             byte-for-byte so the equality check is a no-op (#4287)"
        );
    }

    /// Linux-only edge case (Gemini review): a system unit hand-edited
    /// to keep `User=` but DROP `Environment=HOME=` falls back to the
    /// inferred `/home/{user}` home. Every Freenet-generated unit always
    /// embeds `Environment=HOME=`, so this path is only reachable when an
    /// operator removed that line — in which case the unit already
    /// differs from the template and the fallback's exact value can't
    /// cause a spurious rewrite of an otherwise-pristine unit. This test
    /// pins the inferred-home behavior so the equality check stays
    /// predictable rather than depending on ambient state.
    #[test]
    #[cfg(target_os = "linux")]
    fn render_current_systemd_unit_infers_home_when_env_home_absent_4287() {
        use std::path::PathBuf;
        let binary = PathBuf::from("/usr/local/bin/freenet");
        // A unit with User= but no Environment=HOME= line.
        let existing = "[Service]\nUser=alice\nExecStart=/usr/local/bin/freenet network\n";

        let rendered = render_current_systemd_unit(&binary, existing, true)
            .expect("render must succeed even without Environment=HOME=");

        // The fallback infers /home/alice; the regenerated unit therefore
        // equals what the template produces for that inferred home.
        let inferred_home = PathBuf::from("/home/alice");
        let log_dir = inferred_home.join(".local/state/freenet");
        let expected = generate_system_service_file(&binary, &log_dir, "alice", &inferred_home);
        assert_eq!(
            rendered, expected,
            "missing Environment=HOME= must infer /home/{{user}} deterministically (#4287)"
        );
    }

    #[test]
    fn launchd_plist_with_legacy_log_paths_needs_regen() {
        let legacy = r#"<plist version="1.0"><dict>
    <key>StandardOutPath</key>
    <string>/Users/u/Library/Logs/freenet/freenet.log</string>
    <key>StandardErrorPath</key>
    <string>/Users/u/Library/Logs/freenet/freenet.error.log</string>
</dict></plist>"#;
        assert!(
            launchd_plist_needs_regen(legacy),
            "legacy plist must be detected as needing regen (#4251)"
        );
    }

    #[test]
    fn launchd_plist_with_stderr_only_legacy_path_still_needs_regen() {
        // Regression for round-3 review: a partially-migrated plist
        // (stdout already /dev/null, stderr still pointing at the
        // legacy freenet.error.log) must still be detected. The
        // single-substring shortcut for `freenet.log` was wrong
        // because `.error.log` does NOT contain `.log` as a
        // contiguous substring (`.` precedes `error`).
        let partial = r#"<plist version="1.0"><dict>
    <key>StandardOutPath</key>
    <string>/dev/null</string>
    <key>StandardErrorPath</key>
    <string>/Users/u/Library/Logs/freenet/freenet.error.log</string>
</dict></plist>"#;
        assert!(
            launchd_plist_needs_regen(partial),
            "plist with legacy stderr-only path must still need regen (round-3 review)"
        );
    }

    /// Round-3 review L2: assert the freshly-generated plist template
    /// does NOT contain the legacy-path substrings, otherwise every
    /// auto-update would loop rewriting it. Calls the real generator
    /// with synthetic inputs so a future edit to `generate_plist` that
    /// accidentally adds the legacy path is caught at test time.
    #[test]
    #[cfg(target_os = "macos")]
    fn freshly_generated_plist_does_not_trigger_regen_loop() {
        use std::path::PathBuf;
        let wrapper = PathBuf::from("/Users/test/.local/bin/freenet-service-wrapper.sh");
        let log_dir = PathBuf::from("/Users/test/Library/Logs/freenet");
        let generated = super::super::service::generate_plist(&wrapper, &log_dir);
        assert!(
            !launchd_plist_needs_regen(&generated),
            "freshly-generated plist must not match the legacy-path predicate \
             — otherwise every auto-update would loop rewriting it.\n\nGenerated:\n{generated}"
        );
    }

    #[test]
    fn launchd_plist_with_dev_null_is_up_to_date() {
        let current = r#"<plist version="1.0"><dict>
    <key>StandardOutPath</key>
    <string>/dev/null</string>
    <key>StandardErrorPath</key>
    <string>/dev/null</string>
</dict></plist>"#;
        assert!(
            !launchd_plist_needs_regen(current),
            "current /dev/null plist must NOT be flagged for regen"
        );
    }

    // ---- Issue #3967: wrapper-content-equality staleness detection. ----
    // Pin: ANY drift between the on-disk wrapper and what
    // `generate_wrapper_script` produces now must trigger regen,
    // regardless of which markers are present. See `wrapper_needs_regen`
    // docs for the Jan-2026 incident this guards against.

    #[test]
    fn wrapper_with_auto_update_hook_but_no_pkill_block_needs_regen_3967() {
        // Jan 2026 shape: has auto-update markers but no pkill-on-startup
        // block. The old marker check returned false here.
        let jan_2026_wrapper = r#"#!/bin/bash
BACKOFF=10
while true; do
    /usr/local/bin/freenet network
    EXIT_CODE=$?
    if [ $EXIT_CODE -eq 42 ]; then
        /usr/local/bin/freenet update --quiet
        continue
    fi
    sleep $BACKOFF
done
"#;
        let current_template = r#"#!/bin/bash
pkill -f -u "$(id -u)" "freenet network" 2>/dev/null || true
BACKOFF=10
while true; do
    /usr/local/bin/freenet network
    EXIT_CODE=$?
    if [ $EXIT_CODE -eq 42 ]; then
        /usr/local/bin/freenet update --quiet
        continue
    fi
    sleep $BACKOFF
done
"#;
        assert!(
            wrapper_needs_regen(current_template, jan_2026_wrapper),
            "Jan 2026 wrapper missing the pkill-on-startup block must \
             be detected as needing regen (#3967)."
        );
    }

    #[test]
    fn wrapper_identical_to_template_does_not_need_regen() {
        let template = "#!/bin/bash\necho hi\n";
        assert!(
            !wrapper_needs_regen(template, template),
            "byte-identical wrapper must NOT be flagged for regen — \
             otherwise every `freenet update` would loop rewriting it"
        );
    }

    #[test]
    fn wrapper_needs_regen_detects_single_char_drift() {
        assert!(
            wrapper_needs_regen("BACKOFF=10\n", "BACKOFF=11\n"),
            "any drift between template and on-disk wrapper must \
             trigger regen (#3967)"
        );
    }

    /// Calls the real macOS wrapper generator with synthetic inputs
    /// so a future edit to `generate_wrapper_script` that introduces
    /// nondeterminism (timestamps, random IDs, environment-dependent
    /// strings) is caught at test time — otherwise every auto-update
    /// would loop rewriting an "always-stale" wrapper.
    #[test]
    #[cfg(target_os = "macos")]
    fn freshly_generated_wrapper_does_not_trigger_regen_loop() {
        use std::path::PathBuf;
        let binary = PathBuf::from("/Users/test/.local/bin/freenet");
        let a = super::super::service::generate_wrapper_script(&binary);
        let b = super::super::service::generate_wrapper_script(&binary);
        assert!(
            !wrapper_needs_regen(&a, &b),
            "two calls to generate_wrapper_script with the same \
             binary path must produce identical output — \
             otherwise every auto-update would loop rewriting the \
             wrapper"
        );
    }

    #[test]
    fn is_valid_wrapper_hash_accepts_real_sha256_hex_only() {
        // 64 lowercase hex chars: the actual SHA-256 shape.
        let good = wrapper_content_hash("anything");
        assert!(is_valid_wrapper_hash(&good));
        assert!(is_valid_wrapper_hash(&"a".repeat(64)));
        assert!(is_valid_wrapper_hash(&"0123456789abcdef".repeat(4)));

        // Reject everything else — these are all "malformed sidecar"
        // shapes that, before the carve-out, would have locked the
        // host into permanent UserModified.
        assert!(!is_valid_wrapper_hash(""), "empty");
        assert!(!is_valid_wrapper_hash("not a hash"), "free text");
        assert!(!is_valid_wrapper_hash(&"a".repeat(63)), "truncated");
        assert!(!is_valid_wrapper_hash(&"a".repeat(65)), "too long");
        assert!(
            !is_valid_wrapper_hash(&"A".repeat(64)),
            "uppercase rejected — wrapper_content_hash always emits lowercase"
        );
        assert!(
            !is_valid_wrapper_hash(&"g".repeat(64)),
            "non-hex char rejected"
        );
    }

    // ---- decide_wrapper_action: pure decision matrix. ----
    //
    // Skeptical-reviewer flagged that the macOS-only end-to-end tests
    // for `ensure_service_file_updated` don't run in CI (`ci.yml` has
    // no macOS `cargo test` job). Extracting the decision logic into
    // this pure helper closes that gap: every CI runner exercises the
    // matrix below regardless of target OS, so a future regression on
    // any branch is caught at PR time.

    /// Build the "current" template + its hash for use in the
    /// decision-matrix tests below. The exact content is irrelevant;
    /// what matters is that on-disk wrappers we feed in differ from
    /// it for the regen cases and match it for the up-to-date cases.
    fn fixture_template() -> (String, String) {
        let t = "#!/bin/bash\necho fixture\n".to_string();
        let h = wrapper_content_hash(&t);
        (t, h)
    }

    #[test]
    fn decide_wrapper_action_no_wrapper_writes_ours() {
        let (template, hash) = fixture_template();
        assert_eq!(
            decide_wrapper_action(&template, None, None),
            WrapperAction::WriteOurs { new_hash: hash }
        );
    }

    #[test]
    fn decide_wrapper_action_stale_wrapper_no_sidecar_writes_ours_3967() {
        // The migration shape for every pre-#3967 install: wrapper
        // differs from current template (e.g. missing the pkill
        // block) and no sidecar exists. Treat as ours so the host
        // can recover.
        let (template, hash) = fixture_template();
        let stale = "#!/bin/bash\n# stale Jan 2026 wrapper\n";
        assert_eq!(
            decide_wrapper_action(&template, Some(stale), None),
            WrapperAction::WriteOurs { new_hash: hash }
        );
    }

    #[test]
    fn decide_wrapper_action_stale_wrapper_matching_sidecar_writes_ours() {
        // Sidecar present and matches the on-disk hash: it's ours,
        // safe to overwrite (e.g. template drifted between releases).
        let (template, template_hash) = fixture_template();
        let stale = "#!/bin/bash\n# previous Freenet wrapper\n";
        let stale_hash = wrapper_content_hash(stale);
        assert_eq!(
            decide_wrapper_action(&template, Some(stale), Some(&stale_hash)),
            WrapperAction::WriteOurs {
                new_hash: template_hash
            }
        );
    }

    #[test]
    fn decide_wrapper_action_stale_wrapper_with_trailing_newline_sidecar() {
        // Sidecar with `\n` (the canonical on-disk form) must trim
        // and validate as ours. Pins the wire-format contract between
        // `write_wrapper_hash_sidecar` and `decide_wrapper_action` —
        // testing-reviewer flagged on PR #4286 that a future
        // refactor dropping the trim would silently break.
        let (template, template_hash) = fixture_template();
        let stale = "#!/bin/bash\n# previous Freenet wrapper\n";
        let sidecar_with_newline = format!("{}\n", wrapper_content_hash(stale));
        assert_eq!(
            decide_wrapper_action(&template, Some(stale), Some(&sidecar_with_newline)),
            WrapperAction::WriteOurs {
                new_hash: template_hash
            },
            "matching sidecar with trailing newline must validate the same as one without",
        );
    }

    #[test]
    fn decide_wrapper_action_user_modified_wrapper_is_preserved() {
        let (template, _) = fixture_template();
        let edited = "#!/bin/bash\n# user customized this\n";
        let edited_hash = wrapper_content_hash(edited);
        // Sidecar records what Freenet wrote previously (different
        // from what's currently on disk → user edited it).
        let prior_freenet_hash = wrapper_content_hash("#!/bin/bash\n# prior Freenet\n");
        assert_eq!(
            decide_wrapper_action(&template, Some(edited), Some(&prior_freenet_hash)),
            WrapperAction::UserModified {
                on_disk_hash: edited_hash
            }
        );
    }

    #[test]
    fn decide_wrapper_action_malformed_sidecar_treated_as_missing_3967() {
        // Truncated / corrupted sidecar must NOT lock the host into
        // permanent UserModified — fall through to WriteOurs so the
        // auto-update path can recover from a partial prior write.
        let (template, hash) = fixture_template();
        let stale = "#!/bin/bash\n# stale\n";
        // Truncated hex (length 6 — not 64).
        assert_eq!(
            decide_wrapper_action(&template, Some(stale), Some("deadbe")),
            WrapperAction::WriteOurs {
                new_hash: hash.clone()
            }
        );
        // Free text.
        assert_eq!(
            decide_wrapper_action(&template, Some(stale), Some("not a hash at all")),
            WrapperAction::WriteOurs {
                new_hash: hash.clone()
            }
        );
        // Empty file.
        assert_eq!(
            decide_wrapper_action(&template, Some(stale), Some("")),
            WrapperAction::WriteOurs { new_hash: hash }
        );
    }

    #[test]
    fn decide_wrapper_action_up_to_date_with_matching_sidecar_is_noop() {
        let (template, template_hash) = fixture_template();
        assert_eq!(
            decide_wrapper_action(&template, Some(&template), Some(&template_hash)),
            WrapperAction::UpToDate {
                backfill_sidecar: None
            }
        );
    }

    #[test]
    fn decide_wrapper_action_up_to_date_with_missing_sidecar_backfills() {
        // Pre-#3967 install with a wrapper that happens to be
        // byte-identical to today's template (rare but possible)
        // — backfill the sidecar so future user-mod protection
        // works. Code-first-reviewer flagged on PR #4286.
        let (template, template_hash) = fixture_template();
        assert_eq!(
            decide_wrapper_action(&template, Some(&template), None),
            WrapperAction::UpToDate {
                backfill_sidecar: Some(template_hash)
            }
        );
    }

    #[test]
    fn decide_wrapper_action_up_to_date_with_malformed_sidecar_backfills() {
        // Same self-heal as the missing-sidecar case: a corrupted
        // sidecar (truncated, free text, etc.) gets overwritten with
        // a valid one when the wrapper is already up to date.
        let (template, template_hash) = fixture_template();
        assert_eq!(
            decide_wrapper_action(&template, Some(&template), Some("garbage")),
            WrapperAction::UpToDate {
                backfill_sidecar: Some(template_hash)
            }
        );
    }

    #[test]
    fn wrapper_content_hash_is_stable_and_distinct() {
        let a = wrapper_content_hash("hello");
        let b = wrapper_content_hash("hello");
        let c = wrapper_content_hash("hello\n"); // trailing newline differs
        assert_eq!(a, b, "hash must be deterministic for the same input");
        assert_ne!(
            a, c,
            "hash must distinguish inputs differing by a single byte — \
             otherwise the user-modification sidecar can't tell a \
             hand-edited wrapper from Freenet's"
        );
        assert_eq!(
            a.len(),
            64,
            "SHA-256 hex digest must be exactly 64 chars; the wrapper \
             sidecar's trim() comparison relies on a stable encoding"
        );
    }

    /// Shared mutex for tests that mutate `HOME`. Cargo runs unit
    /// tests in parallel, so HOME-touching tests must serialize on
    /// this lock or they'd see each other's tempdirs and the assertions
    /// would become flaky.
    #[cfg(target_os = "macos")]
    static HOME_ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// RAII guard that restores the prior `HOME` on drop. Tests use it
    /// to point `ensure_service_file_updated` at a tempdir without
    /// leaking that override to sibling tests.
    #[cfg(target_os = "macos")]
    struct ScopedHome {
        prior: Option<std::ffi::OsString>,
        _lock: std::sync::MutexGuard<'static, ()>,
    }
    #[cfg(target_os = "macos")]
    impl ScopedHome {
        fn new(path: &std::path::Path) -> Self {
            let lock = HOME_ENV_LOCK
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            let prior = std::env::var_os("HOME");
            // SAFETY: Rust 2024 marks `set_var`/`remove_var` unsafe
            // because other threads could be reading the environment
            // concurrently. The static `HOME_ENV_LOCK` mutex
            // serializes ALL test code in this module that touches
            // `HOME`, and nothing else in this crate's test binary
            // reads `HOME` while a `ScopedHome` is alive. The
            // serialization is local to the cargo-test process, which
            // is what matters: cargo runs each binary in its own
            // process, so HOME-touching tests in other binaries (the
            // lib tests, integration tests, etc.) don't share state
            // with this one.
            unsafe {
                std::env::set_var("HOME", path);
            }
            Self { prior, _lock: lock }
        }
    }
    #[cfg(target_os = "macos")]
    impl Drop for ScopedHome {
        fn drop(&mut self) {
            // SAFETY: same lock-guarded reasoning as `ScopedHome::new`
            // above; the `_lock` field keeps the mutex held until
            // after this drop runs, so no sibling test sees a
            // mid-restore HOME value.
            unsafe {
                match self.prior.take() {
                    Some(v) => std::env::set_var("HOME", v),
                    None => std::env::remove_var("HOME"),
                }
            }
        }
    }

    /// End-to-end regression for issue #3967: a host with a stale
    /// pre-pkill wrapper but no hash sidecar (the migration shape for
    /// every existing install before this PR landed) must have its
    /// wrapper rewritten by `ensure_service_file_updated`, and a hash
    /// sidecar must be left behind so the NEXT update has
    /// user-modification protection.
    #[test]
    #[cfg(target_os = "macos")]
    fn ensure_service_file_updated_rewrites_pre_pkill_wrapper_and_records_hash() {
        use std::fs;
        use tempfile::TempDir;

        let tmp = TempDir::new().expect("create tempdir");
        let fake_home = tmp.path();
        let _home = ScopedHome::new(fake_home);

        // The macOS branch only acts when the plist exists.
        let launch_agents = fake_home.join("Library/LaunchAgents");
        fs::create_dir_all(&launch_agents).unwrap();
        fs::write(launch_agents.join("org.freenet.node.plist"), "<plist/>").unwrap();

        // Stale Jan-2026-shape wrapper with no sidecar (pre-#3967 install).
        let wrapper_dir = fake_home.join(".local/bin");
        fs::create_dir_all(&wrapper_dir).unwrap();
        let wrapper = wrapper_dir.join("freenet-service-wrapper.sh");
        let stale = "#!/bin/bash\n# EXIT_CODE=$?\n# freenet update\n# (no pkill block!)\n";
        fs::write(&wrapper, stale).unwrap();
        let hash_sidecar = wrapper.with_extension("sh.hash");
        assert!(!hash_sidecar.exists(), "test precondition: no sidecar yet");

        let binary = wrapper_dir.join("freenet");
        ensure_service_file_updated(&binary, /* quiet */ true)
            .expect("ensure_service_file_updated should succeed");

        let new_content = fs::read_to_string(&wrapper).unwrap();
        let expected = super::super::service::generate_wrapper_script(&binary);
        assert_eq!(
            new_content, expected,
            "stale Jan-2026 wrapper must be replaced byte-for-byte by the current template (#3967)"
        );
        let recorded = fs::read_to_string(&hash_sidecar)
            .expect("hash sidecar must be written after a successful regen");
        assert_eq!(
            recorded.trim(),
            wrapper_content_hash(&new_content),
            "recorded sidecar hash must match the wrapper we just wrote"
        );
    }

    /// Pin the install -> update no-op contract: when the wrapper is
    /// byte-identical to the current template AND a matching sidecar
    /// exists (the post-#3967 fresh-install shape), the next
    /// `freenet update` must be a no-op. If either writer (`install`
    /// in service.rs, the regen path here) ever changes the sidecar
    /// format without the other matching, this test fails by
    /// detecting the resulting regen loop. Testing reviewer flagged
    /// this gap on PR #4286.
    #[test]
    #[cfg(target_os = "macos")]
    fn ensure_service_file_updated_is_noop_after_fresh_install() {
        use std::fs;
        use tempfile::TempDir;

        let tmp = TempDir::new().unwrap();
        let fake_home = tmp.path();
        let _home = ScopedHome::new(fake_home);

        let launch_agents = fake_home.join("Library/LaunchAgents");
        fs::create_dir_all(&launch_agents).unwrap();
        fs::write(launch_agents.join("org.freenet.node.plist"), "<plist/>").unwrap();

        let wrapper_dir = fake_home.join(".local/bin");
        fs::create_dir_all(&wrapper_dir).unwrap();
        let binary = wrapper_dir.join("freenet");

        // Simulate what `install_macos_service` writes: wrapper text
        // equal to what `generate_wrapper_script` produces now, plus
        // a sidecar containing its SHA-256.
        let wrapper = wrapper_dir.join("freenet-service-wrapper.sh");
        let template = super::super::service::generate_wrapper_script(&binary);
        fs::write(&wrapper, &template).unwrap();
        let sidecar = wrapper.with_extension("sh.hash");
        fs::write(&sidecar, format!("{}\n", wrapper_content_hash(&template))).unwrap();

        // Snapshot mtimes so we can prove neither file was rewritten.
        let wrapper_before = fs::metadata(&wrapper).unwrap().modified().unwrap();
        let sidecar_before = fs::metadata(&sidecar).unwrap().modified().unwrap();

        ensure_service_file_updated(&binary, /* quiet */ true).unwrap();

        // Both files must still hold the same content AND have
        // unchanged mtimes (no needless rewrite).
        assert_eq!(fs::read_to_string(&wrapper).unwrap(), template);
        assert_eq!(
            fs::read_to_string(&sidecar).unwrap().trim(),
            wrapper_content_hash(&template),
        );
        assert_eq!(
            fs::metadata(&wrapper).unwrap().modified().unwrap(),
            wrapper_before,
            "wrapper must not be rewritten when already up to date \
             — otherwise every `freenet update` loops on it"
        );
        assert_eq!(
            fs::metadata(&sidecar).unwrap().modified().unwrap(),
            sidecar_before,
            "sidecar must not be rewritten when wrapper is already up to date"
        );
    }

    /// Self-heal: if the wrapper is up-to-date but the sidecar is
    /// missing (a prior wrapper write succeeded but the sidecar write
    /// failed, or a pre-#3967 install that happened to land on the
    /// current template), the next `freenet update` must backfill
    /// the sidecar so the NEXT user-modification protection works.
    /// Without this, the host stays in the "no sidecar = treat as
    /// ours" migration state forever and a later hand-edit would be
    /// silently clobbered on the next template change.
    /// Code-first-reviewer flagged this on PR #4286.
    #[test]
    #[cfg(target_os = "macos")]
    fn ensure_service_file_updated_backfills_missing_sidecar() {
        use std::fs;
        use tempfile::TempDir;

        let tmp = TempDir::new().unwrap();
        let fake_home = tmp.path();
        let _home = ScopedHome::new(fake_home);

        let launch_agents = fake_home.join("Library/LaunchAgents");
        fs::create_dir_all(&launch_agents).unwrap();
        fs::write(launch_agents.join("org.freenet.node.plist"), "<plist/>").unwrap();

        let wrapper_dir = fake_home.join(".local/bin");
        fs::create_dir_all(&wrapper_dir).unwrap();
        let binary = wrapper_dir.join("freenet");

        // Wrapper is up-to-date but no sidecar exists (the gap the
        // self-heal closes).
        let wrapper = wrapper_dir.join("freenet-service-wrapper.sh");
        let template = super::super::service::generate_wrapper_script(&binary);
        fs::write(&wrapper, &template).unwrap();
        let sidecar = wrapper.with_extension("sh.hash");
        assert!(!sidecar.exists(), "precondition: no sidecar");

        ensure_service_file_updated(&binary, /* quiet */ true).unwrap();

        // Wrapper unchanged.
        assert_eq!(fs::read_to_string(&wrapper).unwrap(), template);
        // Sidecar now present with the right hash.
        assert_eq!(
            fs::read_to_string(&sidecar).unwrap().trim(),
            wrapper_content_hash(&template),
            "sidecar must be backfilled when wrapper is up-to-date \
             but sidecar was missing"
        );
    }

    /// Malformed (truncated / corrupted) sidecar must NOT lock the
    /// host into permanent `UserModified`: treating a non-64-hex
    /// sidecar as "no sidecar" lets the auto-update path recover
    /// after an interrupted prior write. The wrapper here is stale,
    /// so the malformed sidecar should fall through to WriteOurs
    /// rather than UserModified. Code-first-reviewer flagged this
    /// on PR #4286.
    #[test]
    #[cfg(target_os = "macos")]
    fn ensure_service_file_updated_treats_malformed_sidecar_as_missing() {
        use std::fs;
        use tempfile::TempDir;

        let tmp = TempDir::new().unwrap();
        let fake_home = tmp.path();
        let _home = ScopedHome::new(fake_home);

        let launch_agents = fake_home.join("Library/LaunchAgents");
        fs::create_dir_all(&launch_agents).unwrap();
        fs::write(launch_agents.join("org.freenet.node.plist"), "<plist/>").unwrap();

        let wrapper_dir = fake_home.join(".local/bin");
        fs::create_dir_all(&wrapper_dir).unwrap();
        let wrapper = wrapper_dir.join("freenet-service-wrapper.sh");
        let stale = "#!/bin/bash\n# stale Jan 2026 wrapper, no pkill block\n";
        fs::write(&wrapper, stale).unwrap();
        // Corrupted / truncated sidecar — what a partial prior write
        // could leave behind.
        fs::write(wrapper.with_extension("sh.hash"), "deadbe").unwrap();

        let binary = wrapper_dir.join("freenet");
        ensure_service_file_updated(&binary, /* quiet */ true).unwrap();

        // Wrapper must have been rewritten — the malformed sidecar
        // didn't latch the host into UserModified.
        let new_content = fs::read_to_string(&wrapper).unwrap();
        assert_ne!(new_content, stale, "stale wrapper must be replaced");
        let expected = super::super::service::generate_wrapper_script(&binary);
        assert_eq!(new_content, expected);
        // Sidecar replaced with a real hash.
        let recorded = fs::read_to_string(wrapper.with_extension("sh.hash")).unwrap();
        assert!(
            is_valid_wrapper_hash(recorded.trim()),
            "sidecar must now hold a valid SHA-256, got {recorded:?}"
        );
    }

    /// User-modification protection: when the on-disk wrapper differs
    /// from the current template AND the recorded sidecar hash
    /// doesn't match the on-disk content, `ensure_service_file_updated`
    /// must leave the wrapper alone (preserving the user's edits).
    #[test]
    #[cfg(target_os = "macos")]
    fn ensure_service_file_updated_preserves_user_modified_wrapper() {
        use std::fs;
        use tempfile::TempDir;

        let tmp = TempDir::new().expect("create tempdir");
        let fake_home = tmp.path();
        let _home = ScopedHome::new(fake_home);

        let launch_agents = fake_home.join("Library/LaunchAgents");
        fs::create_dir_all(&launch_agents).unwrap();
        fs::write(launch_agents.join("org.freenet.node.plist"), "<plist/>").unwrap();

        let wrapper_dir = fake_home.join(".local/bin");
        fs::create_dir_all(&wrapper_dir).unwrap();
        let wrapper = wrapper_dir.join("freenet-service-wrapper.sh");
        let user_edited = "#!/bin/bash\n# I have customized this myself\necho user\n";
        fs::write(&wrapper, user_edited).unwrap();
        // Sidecar hash that doesn't match the on-disk file: simulates
        // Freenet writing the wrapper, then the user editing it.
        let stale_hash = wrapper_content_hash("something-different");
        fs::write(wrapper.with_extension("sh.hash"), format!("{stale_hash}\n")).unwrap();

        let binary = wrapper_dir.join("freenet");
        ensure_service_file_updated(&binary, /* quiet */ true)
            .expect("ensure_service_file_updated should succeed even when skipping");

        let still_on_disk = fs::read_to_string(&wrapper).unwrap();
        assert_eq!(
            still_on_disk, user_edited,
            "user-modified wrapper must be preserved (sidecar hash mismatch)"
        );
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn ensure_regular_file_readable_for_euid_respects_euid_and_symlinks() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let file = tmp.path().join("unit.service");
        fs::write(&file, b"[Unit]\n").unwrap();
        fs::set_permissions(&file, fs::Permissions::from_mode(0o600)).unwrap();

        // Non-root caller must be a no-op.
        assert!(
            !super::super::service::ensure_regular_file_readable_for_euid(&file, 1000).unwrap()
        );
        assert_eq!(
            fs::metadata(&file).unwrap().permissions().mode() & 0o777,
            0o600
        );

        // Root caller upgrades 0o600 -> 0o644 and returns true, then is a no-op on 0o644.
        assert!(super::super::service::ensure_regular_file_readable_for_euid(&file, 0).unwrap());
        assert_eq!(
            fs::metadata(&file).unwrap().permissions().mode() & 0o777,
            super::super::service::SYSTEM_UNIT_FILE_MODE
        );
        assert!(!super::super::service::ensure_regular_file_readable_for_euid(&file, 0).unwrap());

        // Root caller also repairs 0o640 -> 0o644 (missing other-read bit).
        fs::set_permissions(&file, fs::Permissions::from_mode(0o640)).unwrap();
        assert!(super::super::service::ensure_regular_file_readable_for_euid(&file, 0).unwrap());
        assert_eq!(
            fs::metadata(&file).unwrap().permissions().mode() & 0o777,
            super::super::service::SYSTEM_UNIT_FILE_MODE
        );

        // Symlink must never be followed or chmodded.
        let target = tmp.path().join("target.service");
        fs::write(&target, b"secret").unwrap();
        fs::set_permissions(&target, fs::Permissions::from_mode(0o600)).unwrap();
        let link = tmp.path().join("link.service");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        assert!(!super::super::service::ensure_regular_file_readable_for_euid(&link, 0).unwrap());
        assert_eq!(
            fs::metadata(&target).unwrap().permissions().mode() & 0o777,
            0o600,
            "symlink target permissions must never be changed"
        );
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn update_service_file_system_mode_keeps_unit_and_sidecar_world_readable_under_tight_umask() {
        use std::os::unix::fs::PermissionsExt;

        let _umask = crate::tests::ScopedUmask::new(0o077);
        let tmp = tempfile::tempdir().unwrap();
        let bin = tmp.path().join("freenet");
        let home = tmp.path().join("home-freenet");
        let log_dir = home.join(".local/state/freenet");
        let service_path = tmp.path().join("freenet.service");
        let hash_path = service_path.with_extension("service.hash");
        let backup_path = service_path.with_extension("service.bak");

        // 1. Up-to-date system unit missing sidecar (euid == 0):
        // backfill creates sidecar at 0o644 AND repairs 0o600 unit to 0o644.
        let current_unit = generate_system_service_file(&bin, &log_dir, "freenet", &home);
        fs::write(&service_path, &current_unit).unwrap();
        fs::set_permissions(&service_path, fs::Permissions::from_mode(0o600)).unwrap();

        update_service_file_with_euid(&bin, &service_path, true, /* quiet */ true, 0)
            .expect("backfill path should succeed");
        assert_eq!(
            fs::metadata(&service_path).unwrap().permissions().mode() & 0o777,
            super::super::service::SYSTEM_UNIT_FILE_MODE,
            "up-to-date system unit at 0o600 must be repaired to 0o644 when euid == 0"
        );
        assert_eq!(
            fs::metadata(&hash_path).unwrap().permissions().mode() & 0o777,
            super::super::service::SYSTEM_UNIT_FILE_MODE,
            "backfilled system service hash sidecar must be 0o644 under umask(0o077)"
        );

        // 2. Up-to-date system unit WITH sidecar both at 0o600 (euid == 0):
        // UpToDate { backfill_sidecar: None } repairs both to 0o644.
        fs::set_permissions(&service_path, fs::Permissions::from_mode(0o600)).unwrap();
        fs::set_permissions(&hash_path, fs::Permissions::from_mode(0o600)).unwrap();
        update_service_file_with_euid(&bin, &service_path, true, /* quiet */ true, 0)
            .expect("up-to-date repair path should succeed");
        assert_eq!(
            fs::metadata(&service_path).unwrap().permissions().mode() & 0o777,
            super::super::service::SYSTEM_UNIT_FILE_MODE
        );
        assert_eq!(
            fs::metadata(&hash_path).unwrap().permissions().mode() & 0o777,
            super::super::service::SYSTEM_UNIT_FILE_MODE
        );

        // 3. UserModified system unit at 0o600 with 0o600 sidecar (euid == 0):
        // leaves operator's hand-edited unit untouched at 0o600, repairs sidecar to 0o644.
        let custom_unit = format!("{current_unit}\n# operator customization\n");
        fs::write(&service_path, &custom_unit).unwrap();
        fs::set_permissions(&service_path, fs::Permissions::from_mode(0o600)).unwrap();
        fs::set_permissions(&hash_path, fs::Permissions::from_mode(0o600)).unwrap();
        update_service_file_with_euid(&bin, &service_path, true, /* quiet */ true, 0)
            .expect("user-modified path should succeed");
        assert_eq!(
            fs::metadata(&service_path).unwrap().permissions().mode() & 0o777,
            0o600,
            "operator-modified unit permissions must not be altered"
        );
        assert_eq!(
            fs::metadata(&hash_path).unwrap().permissions().mode() & 0o777,
            super::super::service::SYSTEM_UNIT_FILE_MODE,
            "sidecar must still be repaired to 0o644 so non-root updates detect hand-edits"
        );

        // 4. Masked unit symlink (e.g. `-> /dev/null`) is skipped cleanly without
        // modifying the target's content or permissions.
        let fake_dev_null = tmp.path().join("fake-dev-null");
        fs::write(&fake_dev_null, b"untouched").unwrap();
        fs::set_permissions(&fake_dev_null, fs::Permissions::from_mode(0o666)).unwrap();
        let masked_unit = tmp.path().join("masked.service");
        std::os::unix::fs::symlink(&fake_dev_null, &masked_unit).unwrap();
        update_service_file_with_euid(&bin, &masked_unit, true, /* quiet */ true, 0)
            .expect("masked symlink unit should be skipped cleanly");
        assert_eq!(fs::read(&fake_dev_null).unwrap(), b"untouched");
        assert_eq!(
            fs::metadata(&fake_dev_null).unwrap().permissions().mode() & 0o777,
            0o666
        );

        // 5. Stale unit at 0o600 rewritten via write_updated_service_files:
        // unit and sidecar become 0o644, while a pre-existing 0o644 `.service.bak`
        // is tightened to 0o600 so private unit contents are never exposed.
        let stale_unit =
            "[Unit]\nDescription=Old\n[Service]\nUser=freenet\nEnvironment=HOME=/home/freenet\n";
        fs::write(&service_path, stale_unit).unwrap();
        fs::set_permissions(&service_path, fs::Permissions::from_mode(0o600)).unwrap();
        fs::set_permissions(&hash_path, fs::Permissions::from_mode(0o600)).unwrap();
        fs::write(&backup_path, b"old-world-readable-backup").unwrap();
        fs::set_permissions(&backup_path, fs::Permissions::from_mode(0o644)).unwrap();
        let new_hash = wrapper_content_hash(&current_unit);
        write_updated_service_files(
            &service_path,
            &current_unit,
            &hash_path,
            &new_hash,
            true,
            /* quiet */ true,
        )
        .expect("write_updated_service_files should succeed");
        assert_eq!(
            fs::metadata(&service_path).unwrap().permissions().mode() & 0o777,
            super::super::service::SYSTEM_UNIT_FILE_MODE,
            "rewritten system service unit must be 0o644"
        );
        assert_eq!(
            fs::metadata(&hash_path).unwrap().permissions().mode() & 0o777,
            super::super::service::SYSTEM_UNIT_FILE_MODE,
            "rewritten system service hash sidecar must be 0o644"
        );
        assert_eq!(
            fs::metadata(&backup_path).unwrap().permissions().mode() & 0o777,
            0o600,
            "service backup must not have permissions widened to 0o644"
        );

        // 6. User mode (both backfill and rewrite) must keep private 0o600
        // permissions under umask(0o077).
        let real_home = dirs::home_dir().expect("home dir");
        let current_user_unit =
            generate_user_service_file(&bin, &real_home.join(".local/state/freenet"));
        let user_backfill_unit = tmp.path().join("user-backfill.service");
        let user_backfill_hash = user_backfill_unit.with_extension("service.hash");
        fs::write(&user_backfill_unit, &current_user_unit).unwrap();
        update_service_file_with_euid(&bin, &user_backfill_unit, false, /* quiet */ true, 0)
            .expect("user backfill path should succeed");
        assert_eq!(
            fs::metadata(&user_backfill_hash)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600,
            "backfilled user service sidecar must remain private (0o600)"
        );

        let user_service_path = tmp.path().join("user-freenet.service");
        let user_hash_path = user_service_path.with_extension("service.hash");
        let user_backup_path = user_service_path.with_extension("service.bak");
        fs::write(&user_service_path, stale_unit).unwrap();
        write_updated_service_files(
            &user_service_path,
            &current_unit,
            &user_hash_path,
            &new_hash,
            false,
            /* quiet */ true,
        )
        .expect("user-mode write_updated_service_files should succeed");
        assert_eq!(
            fs::metadata(&user_service_path)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600,
            "user service unit must remain private (0o600) under umask(0o077)"
        );
        assert_eq!(
            fs::metadata(&user_hash_path).unwrap().permissions().mode() & 0o777,
            0o600,
            "user service hash sidecar must remain private (0o600) under umask(0o077)"
        );
        assert_eq!(
            fs::metadata(&user_backup_path)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600,
            "user service backup must remain private (0o600) under umask(0o077)"
        );

        // 7. `sudo -E freenet update` guard: when euid == 0 and a non-root user
        // unit exists in preserved HOME, skip the user unit and fall through to
        // the system unit instead.
        use std::os::unix::fs::MetadataExt;
        let sudo_user_unit = tmp.path().join("preserved-home-user.service");
        let sudo_user_hash = sudo_user_unit.with_extension("service.hash");
        let sudo_sys_unit = tmp.path().join("fallthrough-system.service");
        let sudo_sys_hash = sudo_sys_unit.with_extension("service.hash");
        fs::write(&sudo_user_unit, &current_user_unit).unwrap();
        if fs::metadata(&sudo_user_unit).unwrap().uid() == 0 {
            // When tests run as root (e.g. Docker), give the simulated user unit
            // a non-zero owner so the `meta.uid() == 0` guard is still exercised.
            std::os::unix::fs::lchown(&sudo_user_unit, Some(65534), None).unwrap();
        }
        fs::write(&sudo_sys_unit, &current_unit).unwrap();
        fs::set_permissions(&sudo_sys_unit, fs::Permissions::from_mode(0o600)).unwrap();

        ensure_service_file_updated_at(
            &bin,
            Some(&sudo_user_unit),
            &sudo_sys_unit,
            /* quiet */ true,
            0,
        )
        .expect("euid=0 with non-root user unit should fall through to system unit");
        assert!(
            !sudo_user_hash.exists(),
            "root must not backfill or write inside a non-root user's unit directory"
        );
        assert!(
            sudo_sys_hash.exists(),
            "root must fall through to the system unit when skipping a non-root user unit"
        );
        assert_eq!(
            fs::metadata(&sudo_sys_unit).unwrap().permissions().mode() & 0o777,
            super::super::service::SYSTEM_UNIT_FILE_MODE
        );
    }

    // Synthesize an ExitStatus with a specific numeric code. Uses the
    // Unix-specific `ExitStatusExt::from_raw` so this test module is
    // implicitly unix-only; that matches where the production classifier
    // actually matters (Linux + macOS wrapper flow; Windows also hits
    // these tests since it compiles the classifier).
    #[cfg(unix)]
    fn exit_with(code: i32) -> std::process::ExitStatus {
        use std::os::unix::process::ExitStatusExt;
        // wait()-style status bits: (code << 8) for a normal exit.
        std::process::ExitStatus::from_raw(code << 8)
    }

    #[cfg(unix)]
    #[test]
    fn classify_update_subprocess_success() {
        let result: std::io::Result<std::process::ExitStatus> = Ok(exit_with(0));
        assert_eq!(
            classify_update_subprocess(&result),
            UpdateSubprocessOutcome::BinaryReplaced
        );
    }

    #[cfg(unix)]
    #[test]
    fn classify_update_subprocess_already_up_to_date() {
        let result = Ok(exit_with(EXIT_CODE_ALREADY_UP_TO_DATE));
        assert_eq!(
            classify_update_subprocess(&result),
            UpdateSubprocessOutcome::AlreadyUpToDate
        );
    }

    #[cfg(unix)]
    #[test]
    fn classify_update_subprocess_bundle_update_staged() {
        let result = Ok(exit_with(EXIT_CODE_BUNDLE_UPDATE_STAGED));
        assert_eq!(
            classify_update_subprocess(&result),
            UpdateSubprocessOutcome::BundleUpdateStaged
        );
    }

    #[cfg(unix)]
    #[test]
    fn classify_update_subprocess_other_failure() {
        // Arbitrary non-zero exit codes that aren't one of the specific
        // known codes fall into `OtherFailure`. This variant covers
        // transient network / GitHub / checksum errors that must NOT
        // count toward the lockout — that's the Codex P1 anti-regression
        // (see the split from a single `Failed` variant on PR #3941).
        let result = Ok(exit_with(1));
        assert_eq!(
            classify_update_subprocess(&result),
            UpdateSubprocessOutcome::OtherFailure
        );
        let result = Ok(exit_with(42));
        assert_eq!(
            classify_update_subprocess(&result),
            UpdateSubprocessOutcome::OtherFailure
        );
    }

    #[test]
    fn classify_update_subprocess_spawn_error() {
        // Spawn failure is distinct from runtime failure: the subprocess
        // never started (exe missing, AV-locked binary, OS resource
        // exhaustion). These are environmental and persistent, so they
        // MUST count toward the lockout — the #3934 null-stdio fix
        // addresses one major cause of spawn failures, but any future
        // cause should still lock out rather than loop forever.
        let result: std::io::Result<std::process::ExitStatus> =
            Err(std::io::Error::new(std::io::ErrorKind::NotFound, "boom"));
        assert_eq!(
            classify_update_subprocess(&result),
            UpdateSubprocessOutcome::SpawnFailed
        );
    }

    #[test]
    fn update_counter_action_matches_outcome_semantics() {
        // Pin the glue between subprocess outcomes and the persistent
        // failure counter. A typo flipping any of these arms reopens
        // #3934 (exit-42 loop unbounded) or Codex's P1 regression
        // (transient network errors permanently disabling auto-update).
        //
        // This is the testing-reviewer-requested "glue test" that
        // directly exercises the action the wrapper takes. Both call
        // sites of `update_counter_action` in `service.rs` must agree
        // with this mapping.
        assert_eq!(
            update_counter_action(UpdateSubprocessOutcome::BinaryReplaced),
            UpdateCounterAction::Clear,
            "successful install must clear accumulated failures"
        );
        assert_eq!(
            update_counter_action(UpdateSubprocessOutcome::BundleUpdateStaged),
            UpdateCounterAction::Clear,
            "macOS DMG-swap commits to the update — clear failures"
        );
        assert_eq!(
            update_counter_action(UpdateSubprocessOutcome::AlreadyUpToDate),
            UpdateCounterAction::NoChange,
            "already-up-to-date is not an install attempt — don't touch counter"
        );
        assert_eq!(
            update_counter_action(UpdateSubprocessOutcome::SpawnFailed),
            UpdateCounterAction::Record,
            "spawn failure is environmental and persistent — must lock out"
        );
        assert_eq!(
            update_counter_action(UpdateSubprocessOutcome::OtherFailure),
            UpdateCounterAction::NoChange,
            "transient network/checksum errors must NOT accumulate (Codex P1)"
        );
    }

    #[test]
    fn macos_dmg_asset_name_strips_leading_v() {
        assert_eq!(macos_dmg_asset_name("v0.2.49"), "Freenet-0.2.49.dmg");
        assert_eq!(
            macos_dmg_asset_name("v0.2.49-rc.1"),
            "Freenet-0.2.49-rc.1.dmg"
        );
    }

    #[test]
    fn macos_dmg_asset_name_passes_through_bare_version() {
        assert_eq!(macos_dmg_asset_name("0.2.49"), "Freenet-0.2.49.dmg");
    }

    #[test]
    fn macos_dmg_asset_name_only_strips_one_leading_v() {
        // A hypothetical tag like `vv0.2.49` (broken, but should not
        // silently eat both leading chars): verify we strip just one.
        assert_eq!(macos_dmg_asset_name("vv0.2.49"), "Freenet-v0.2.49.dmg");
    }

    #[test]
    fn embedded_updater_script_resolves_inside_freenet_crate() {
        // Regression for #4240 — the include_str! path used to walk
        // outside the crate, so cargo publish dropped the script and
        // `cargo install freenet` failed at build time. Re-included
        // here so non-macOS CI also exercises the path. The packaging
        // half is asserted in .github/workflows/ci.yml.
        const SCRIPT: &str = include_str!("../../../scripts/macos-bundle-updater.sh");
        assert!(
            SCRIPT.contains("macOS DMG-swap updater"),
            "include_str! resolved to the wrong file"
        );
    }

    // ---- Fail-closed checksum verification (auto-update security hardening). ----
    //
    // Before this change the Linux/Windows install path was fail-OPEN: a
    // missing SHA256SUMS.txt, or a manifest with no entry for the asset,
    // printed "Continuing without checksum verification" and installed the
    // binary anyway. These tests pin the new fail-CLOSED contract: no
    // trustworthy checksum -> refuse to install. The macOS DMG path already
    // had this strictness (`maybe_perform_bundle_update`).

    #[test]
    fn required_checksum_missing_manifest_is_fail_closed() {
        // SHA256SUMS.txt absent from the release, or its download failed,
        // surfaces as `checksums == None`. The gate must refuse rather
        // than proceed with an unverified binary.
        let err = required_checksum(None, "freenet-x86_64-unknown-linux-musl.tar.gz")
            .expect_err("a missing manifest must refuse to install (fail-closed)");
        assert!(
            err.to_string().contains("refusing to install"),
            "error must state the install was refused, got: {err}"
        );
    }

    #[test]
    fn required_checksum_missing_entry_is_fail_closed() {
        // Manifest present, but it lists no entry for our asset -> still
        // refuse. (The asset could have been published without its hash, or
        // the manifest could be for a different artifact set.)
        let manifest = Checksums::parse("abc123  some-other-asset.tar.gz\n");
        let err = required_checksum(Some(&manifest), "freenet-x86_64-unknown-linux-musl.tar.gz")
            .expect_err("a missing entry must refuse to install (fail-closed)");
        assert!(
            err.to_string().contains("refusing to install"),
            "error must state the install was refused, got: {err}"
        );
    }

    #[test]
    fn required_checksum_duplicate_entry_is_fail_closed() {
        let manifest = Checksums::parse(
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa  fdev-x86_64-pc-windows-msvc.zip\n\
             bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb  fdev-x86_64-pc-windows-msvc.zip\n",
        );
        let err = required_checksum(Some(&manifest), "fdev-x86_64-pc-windows-msvc.zip")
            .expect_err("duplicate entries for the same asset must fail closed");
        assert!(
            err.to_string().contains("refusing to install"),
            "error must state the install was refused, got: {err}"
        );

        // Plain filename and binary-mode `*filename` refer to the same asset
        // and must also collide as ambiguous.
        let mixed_dup = Checksums::parse(
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa  fdev-x86_64-pc-windows-msvc.zip\n\
             bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb *fdev-x86_64-pc-windows-msvc.zip\n",
        );
        required_checksum(Some(&mixed_dup), "fdev-x86_64-pc-windows-msvc.zip")
            .expect_err("mixed text/binary duplicate entries must fail closed");
    }

    #[test]
    fn checksums_parse_normalizes_bom_case_and_binary_prefix_and_rejects_malformed_lines() {
        let hash_upper = "DEADBEEFDEADBEEFDEADBEEFDEADBEEFDEADBEEFDEADBEEFDEADBEEFDEADBEEF";
        let hash_lower = hash_upper.to_ascii_lowercase();
        let manifest = Checksums::parse(&format!(
            "\u{feff}{hash_upper} *fdev-x86_64-pc-windows-msvc.zip\r\n\
             not-a-valid-hex-hash  short.zip\r\n\
             {hash_lower}  extra.zip trailing_garbage\r\n"
        ));
        assert_eq!(
            required_checksum(Some(&manifest), "fdev-x86_64-pc-windows-msvc.zip").unwrap(),
            hash_lower
        );
        required_checksum(Some(&manifest), "short.zip")
            .expect_err("non-64-hex hash must be ignored");
        required_checksum(Some(&manifest), "extra.zip")
            .expect_err("line with trailing tokens must be ignored");
    }

    #[test]
    fn required_checksum_present_entry_returns_hash() {
        // Happy path: a listed entry resolves to its hash so verification
        // can proceed. Guards against the gate refusing valid installs.
        let manifest = Checksums::parse(
            "deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef  \
             freenet-x86_64-unknown-linux-musl.tar.gz\n",
        );
        assert_eq!(
            required_checksum(Some(&manifest), "freenet-x86_64-unknown-linux-musl.tar.gz").unwrap(),
            "deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef",
        );
    }

    #[test]
    fn verify_checksum_accepts_match_and_rejects_mismatch() {
        use std::io::Write as _;
        let dir = tempfile::tempdir().expect("create tempdir");
        let path = dir.path().join("artifact.bin");
        let contents = b"freenet release artifact";
        std::fs::File::create(&path)
            .unwrap()
            .write_all(contents)
            .unwrap();

        // Compute the correct digest the same way verify_checksum does.
        use sha2::{Digest, Sha256};
        let mut hasher = Sha256::new();
        hasher.update(contents);
        let correct = hasher.finalize().iter().fold(String::new(), |mut s, b| {
            use std::fmt::Write as _;
            write!(s, "{:02x}", b).unwrap();
            s
        });

        verify_checksum(&path, &correct).expect("matching checksum must pass");
        assert!(
            verify_checksum(&path, &"0".repeat(64)).is_err(),
            "a mismatched checksum must refuse (return Err), never silently pass"
        );
    }

    #[cfg(unix)]
    #[test]
    fn checksum_refusal_is_retryable_not_a_lockout() {
        // A fail-closed checksum refusal returns Err from
        // `download_and_install` BEFORE `replace_binary`, so
        // `record_update_failure` is never called and the process exits 1
        // (anyhow error in `main`). The supervisor classifies exit 1 as
        // OtherFailure -> NoChange: retry under backoff, NOT a
        // MAX_UPDATE_FAILURES lockout. This pins the retry-not-lockout
        // classification for the checksum-refusal path.
        let exit = Ok(exit_with(1));
        assert_eq!(
            classify_update_subprocess(&exit),
            UpdateSubprocessOutcome::OtherFailure,
            "a checksum refusal exits 1, which must classify as OtherFailure"
        );
        assert_eq!(
            update_counter_action(UpdateSubprocessOutcome::OtherFailure),
            UpdateCounterAction::NoChange,
            "OtherFailure must NOT increment the lockout counter (retry, don't lock out)"
        );
    }

    #[test]
    fn checksum_gate_precedes_install_and_records_no_failure() {
        // Structural pin for the retry-not-lockout contract that the pure
        // tests above can't reach. The fail-closed checksum gate
        // (`required_checksum` + `verify_checksum` on the freenet archive)
        // MUST run before `replace_binary` — the only site that calls
        // `record_update_failure` — and no `record_update_failure` may sit
        // between the gate and the install. If it did, a transiently
        // missing checksum would count toward MAX_UPDATE_FAILURES and
        // could permanently disable auto-update (the regression this PR
        // guards against). The repo uses source-scrape pins like this for
        // exactly this kind of ordering invariant (see
        // bug-prevention-patterns.md).
        const SRC: &str = include_str!("update.rs");

        let gate = SRC
            .find("required_checksum(checksums.as_ref(), &freenet_asset_name)")
            .expect("freenet checksum gate must exist in download_and_install");
        let verify = SRC
            .find("verified_archive_copy(&freenet_archive_path")
            .expect("freenet archive verified_archive_copy call must exist");
        let install = SRC
            .find("replace_binary(&extracted_freenet")
            .expect("replace_binary install call must exist");

        assert!(
            gate < verify && verify < install,
            "checksum gate + verify must precede the replace_binary install"
        );
        assert!(
            !SRC[gate..install].contains("record_update_failure"),
            "no record_update_failure may run between the checksum gate and \
             replace_binary — a checksum refusal must stay a retryable \
             OtherFailure, not a MAX_UPDATE_FAILURES lockout"
        );
    }

    #[test]
    fn verification_failures_are_classified_transient_are_not() {
        // The gate keys off is_release_verification_failure. A checksum mismatch
        // and an invalid/wrong-length signature must classify as deterministic
        // verification failures (gate-worthy); a generic/transient error (e.g. a
        // download outage) must NOT.
        let tmp = tempfile::tempdir().unwrap();
        let f = tmp.path().join("artifact");
        std::fs::write(&f, b"the actual bytes").unwrap();
        // Wrong expected hash -> checksum mismatch.
        let mismatch = verify_checksum(&f, &"0".repeat(64)).unwrap_err();
        assert!(
            is_release_verification_failure(&mismatch),
            "checksum mismatch must be a verification failure"
        );

        // Invalid signature set (a valid encoding signed by an untrusted key).
        let signer = test_signing::TestSigner::new(77);
        let other = test_signing::TestSigner::new(78);
        let sig_err = verify_manifest_signature_with(
            b"some manifest",
            Some(&other.sign(b"some manifest")),
            &test_signing::release_only(&signer),
            false,
            true,
        )
        .unwrap_err();
        assert!(
            is_release_verification_failure(&sig_err),
            "invalid signature must be a verification failure"
        );

        // Undecodable signature set.
        let short_sig_err = verify_manifest_signature_with(
            b"some manifest",
            Some(&[1u8, 2, 3]),
            &test_signing::release_only(&signer),
            false,
            true,
        )
        .unwrap_err();
        assert!(
            is_release_verification_failure(&short_sig_err),
            "a malformed signature set must be a verification failure"
        );

        // A generic/transient error must NOT classify as a verification failure.
        let transient = anyhow::anyhow!("Failed to download file: connection reset");
        assert!(
            !is_release_verification_failure(&transient),
            "a transient download error must NOT count toward the gate"
        );
    }

    #[test]
    fn install_failure_gate_only_counts_verification_failures() {
        // #4073 (Codex): the per-version install-failure gate must engage only on
        // DETERMINISTIC verification failures (checksum/signature), NOT on
        // transient ones (download/network/extraction) — gating a good release
        // after a brief outage is a regression. Source-scrape pins on run_async's
        // match (the macOS path isn't exercised on Linux CI).
        const SRC: &str = include_str!("update.rs");
        let (_, run_async) = SRC
            .split_once(".download_and_install(&latest, current_version, &meter)")
            .expect("download_and_install call site not found");
        let (matchbody, _) = run_async
            .split_once("install_result.map(|_| ())")
            .expect("end of install-result match not found");

        // Which outcome is which is decided by `install_record`, tested by
        // behaviour in `each_install_outcome_records_the_right_thing`; this
        // pins what run_async does with each.
        let (_, clear_arm) = matchbody
            .split_once("InstallRecord::Clear => {")
            .expect("Clear arm not found");
        let clear_arm = &clear_arm[..clear_arm.find('}').unwrap_or(clear_arm.len())];
        assert!(
            clear_arm.lines().any(|l| l
                .trim()
                .starts_with("super::rollback::clear_install_failures();")),
            "the Installed outcome must clear the install-failure gate"
        );
        assert!(
            matchbody.contains(
                "InstallRecord::Gate => super::rollback::record_install_failure(latest_version),"
            ),
            "a verification failure must record toward the gate"
        );
        // The transient arm cools the release down and leaves the gate alone.
        let (_, cool_arm) = matchbody
            .split_once("InstallRecord::CoolDown(error) =>")
            .expect("CoolDown arm not found");
        let cool_arm = &cool_arm[..cool_arm.find('\n').unwrap_or(cool_arm.len())];
        assert!(
            !cool_arm.contains("record_install_failure")
                && !cool_arm.contains("clear_install_failures"),
            "the transient arm must neither record nor clear the gate: {cool_arm}"
        );
    }

    /// #5799: the updater's stderr goes to a log file under every
    /// supervisor, and `eprintln!` panics when that write fails (a full disk),
    /// so no production code in this file uses it; `stderr_line!` ignores the
    /// error instead.
    #[test]
    fn the_updater_never_writes_stderr_with_eprintln() {
        let src = include_str!("update.rs").replace("\r\n", "\n");
        let production = src
            .split_once(concat!("#[cfg(test)]\n", "mod tests {"))
            .expect("test module")
            .0;
        let code: String = production
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n");
        assert_eq!(code.matches(concat!("eprintln", "!(")).count(), 0);
        assert!(code.matches("stderr_line!(").count() >= 40);
        assert!(code.contains("let _ = writeln!(io::stderr(), $($arg)*);"));
    }

    /// The wall clock at a whole second, read once: tests that compare a
    /// record's times with their own `now` drive the code with this, so no
    /// second boundary can fall between two readings.
    pub(crate) fn fixed_now() -> std::time::SystemTime {
        let secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        std::time::UNIX_EPOCH + std::time::Duration::from_secs(secs)
    }

    /// A local HTTP server for download tests, and how many requests it
    /// has received.
    pub(crate) struct PartialServer {
        pub(crate) prefix: String,
        pub(crate) requests: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    }

    /// A server that answers every request with a body of `declared` bytes
    /// (chunked, with no size, when `None`) but sends only `sent` of them,
    /// then either stalls with the connection open (`stall`: a download a
    /// run is killed in the middle of) or closes it (a body cut short).
    pub(crate) async fn partial_server(
        declared: Option<usize>,
        sent: usize,
        stall: bool,
    ) -> PartialServer {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let prefix = format!("http://{}/", listener.local_addr().unwrap());
        let requests = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = requests.clone();
        tokio::spawn(async move {
            while let Ok((mut conn, _)) = listener.accept().await {
                let counted = counted.clone();
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    let mut buf = [0u8; 1024];
                    while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                        match conn.read(&mut buf).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => request.extend_from_slice(&buf[..n]),
                        }
                    }
                    counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let body = vec![b'x'; sent];
                    let mut reply = match declared {
                        Some(n) => format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {n}\r\nConnection: close\r\n\r\n"
                        )
                        .into_bytes(),
                        None => b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec(),
                    };
                    if declared.is_none() && sent > 0 {
                        reply.extend(format!("{sent:x}\r\n").into_bytes());
                        reply.extend(&body);
                        reply.extend(b"\r\n");
                    } else {
                        reply.extend(&body);
                    }
                    #[allow(clippy::let_underscore_must_use)]
                    let _ = conn.write_all(&reply).await;
                    if stall {
                        tokio::time::sleep(std::time::Duration::from_secs(120)).await;
                    } else {
                        #[allow(clippy::let_underscore_must_use)]
                        let _ = conn.shutdown().await;
                    }
                });
            }
        });
        PartialServer { prefix, requests }
    }

    /// A server whose responses declare `declared` bytes, send `sent`, and
    /// stall.
    pub(crate) async fn stalling_server(declared: usize, sent: usize) -> String {
        partial_server(Some(declared), sent, true).await.prefix
    }

    /// Run `work` until `done` holds (checked every 10 ms, for at most a
    /// minute), then drop it, as a kill would. Panics if `work` finishes
    /// first or `done` never holds.
    pub(crate) async fn run_until<T>(
        work: impl std::future::Future<Output = T>,
        mut done: impl FnMut() -> bool,
    ) {
        let wait = async {
            for _ in 0..6000 {
                if done() {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            panic!("the condition never held");
        };
        tokio::select! {
            _ = work => panic!("the work finished before the condition held"),
            () = wait => {}
        }
    }

    /// #5799: an updater download systemd kills mid-way (here: abandoned)
    /// leaves its Content-Length charged; one that completes is reconciled
    /// to what arrived.
    #[tokio::test]
    async fn an_abandoned_updater_download_leaves_its_precharge() {
        use rollback::download_bytes_at;
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = fixed_now();
        let clock = move || now;
        let prefix = stalling_server(3_000_000, 100).await;
        let meter = updater_meter_at(Some(dir), true, &clock).unwrap();
        // Killed once the charge lands (it must, before any body byte is
        // counted); the download is dropped unfinished.
        run_until(
            download_file(&format!("{prefix}dmg"), &dir.join("dmg"), true, &meter),
            || download_bytes_at(dir, now) > 0,
        )
        .await;
        assert_eq!(download_bytes_at(dir, now), 3_000_000);
    }

    /// #5799: an updater download whose body the server ends short of its
    /// Content-Length fails, and is still reconciled: the ledger ends at
    /// the bytes that arrived, not at the pre-charge.
    #[tokio::test]
    async fn a_short_updater_download_is_reconciled_to_what_arrived() {
        use rollback::download_bytes_at;
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = fixed_now();
        let clock = move || now;
        let server = partial_server(Some(3_000_000), 1_000_000, false).await;
        let meter = updater_meter_at(Some(dir), true, &clock).unwrap();
        let result = download_file(
            &format!("{}asset", server.prefix),
            &dir.join("asset"),
            true,
            &meter,
        )
        .await;
        assert!(result.is_err(), "the body ends short");
        assert_eq!(download_bytes_at(dir, now), 1_000_000);
    }

    /// #5799: the updater draws on the byte budget staging uses, per node
    /// per day. A spent budget refuses an updater run before it requests the
    /// asset list; `--force` is never refused.
    #[test]
    fn the_updater_shares_the_staging_byte_budget() {
        use rollback::{DOWNLOAD_BYTES_PER_DAY, charge_download_bytes_at};
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = fixed_now();
        let clock = move || now;
        assert!(updater_meter_at(Some(dir), true, &clock).is_some());
        charge_download_bytes_at(dir, DOWNLOAD_BYTES_PER_DAY, now);
        assert!(updater_meter_at(Some(dir), true, &clock).is_none());
        assert!(updater_meter_at(Some(dir), false, &clock).is_some());
        assert!(updater_meter_at(None, true, &clock).is_some());
        // Consulted before the asset list is requested.
        let src = include_str!("update.rs");
        let run = &src[src.find("\n    async fn run_async(").unwrap()..];
        let meter = run.find("let meter = match updater_meter_at(").unwrap();
        let assets = run.find("match fetch_release_assets(&latest_tag").unwrap();
        assert!(meter < assets);
    }

    /// #6664: only a run the supervisor started after the node stopped,
    /// without `--force`, on an opted-out node, installs nothing. The opt-out
    /// record is not even read for a manual or forced run.
    #[test]
    fn only_a_supervised_run_on_an_opted_out_node_is_refused() {
        assert!(
            opt_out_refuses(false, true, || true),
            "supervised, opted out"
        );
        assert!(
            !opt_out_refuses(false, true, || false),
            "supervised, not opted out"
        );
        for (force, supervised, case) in [
            (false, false, "manual or tray"),
            (true, true, "--force under a supervisor"),
            (true, false, "manual --force"),
        ] {
            assert!(
                !opt_out_refuses(force, supervised, || panic!("{case}: record read")),
                "{case}"
            );
        }
    }

    /// #6700: a crash not charged to probation must leave the post-stop run
    /// doing exactly what it did for that crash before #6700 (exit "already up
    /// to date" after a recorded crash), never fall through to the update
    /// flow, which could install over a release that has not run yet. The
    /// region is bounded by the arm's own pattern and the next arm's, and the
    /// exit must be at statement position on a code line.
    #[test]
    fn a_crash_not_charged_to_probation_exits_without_updating() {
        let src = include_str!("update.rs").replace("\r\n", "\n");
        let production = src
            .split_once(concat!("#[cfg(test)]\n", "mod tests {"))
            .expect("test module")
            .0;
        let code: String = production
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n");
        let start = code
            .find("rollback::PostStopOutcome::NotChargedToProbation {")
            .expect("the NotChargedToProbation arm");
        assert_eq!(
            code.matches("rollback::PostStopOutcome::NotChargedToProbation {")
                .count(),
            1,
            "one arm only"
        );
        let rest = &code[start..];
        let end = rest
            .find("rollback::PostStopOutcome::CrashRecorded {")
            .expect("the CrashRecorded arm follows");
        let arm = &rest[..end];
        assert!(
            arm.lines()
                .any(|l| l.trim() == "std::process::exit(EXIT_CODE_ALREADY_UP_TO_DATE);"),
            "the arm must exit as after a recorded crash:\n{arm}"
        );
        for forbidden in [".await", "probe_latest_tag", "replace_binary", "download"] {
            assert!(
                !arm.contains(forbidden),
                "the arm must not reach `{forbidden}`"
            );
        }
    }

    /// #6664: the opt-out check sits after the crash-loop rollback (which is
    /// not an update and must still run) and before the first GitHub request.
    #[test]
    fn the_opt_out_check_follows_rollback_and_precedes_any_request() {
        let src = include_str!("update.rs").replace("\r\n", "\n");
        let production = src
            .split_once(concat!("#[cfg(test)]\n", "mod tests {"))
            .expect("test module")
            .0;
        let at = production
            .find("\n    async fn run_async(")
            .expect("run_async");
        let body = &production[at..];
        let body = &body[..body.find("\n    }\n").expect("end of run_async")];
        // Code lines only, so a commented-out call cannot satisfy the pin.
        let code: String = body
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n");
        let pos = |needle: &str| {
            code.find(needle)
                .unwrap_or_else(|| panic!("run_async no longer contains `{needle}`"))
        };
        let rollback = pos("rollback::handle_post_stop(&status, current_version)");
        let check = pos("if opt_out_refuses(");
        let probe = pos("probe_latest_tag(self.force");
        assert!(
            rollback < check,
            "the opt-out check must not pre-empt rollback"
        );
        assert!(
            check < probe,
            "the opt-out check must precede the GitHub probe"
        );
        let refusal = &code[check..probe];
        assert!(refusal.contains("rollback::post_stop_status_present()"));
        assert!(refusal.contains("super::auto_update::auto_update_opted_out"));
        assert!(refusal.contains("std::process::exit(EXIT_CODE_ALREADY_UP_TO_DATE);"));
    }

    /// Only a run the supervisor started after the node stopped, without
    /// `--force`, is refused by a spent budget. A manual `freenet update` or
    /// a tray "Check for Updates" (no stop status passed) is charged but never
    /// refused.
    #[tokio::test]
    async fn manual_runs_are_charged_but_never_refused() {
        use rollback::{DOWNLOAD_BYTES_PER_DAY, charge_download_bytes_at, download_bytes_at};
        assert!(budget_limits(false, true), "supervised");
        assert!(!budget_limits(false, false), "manual or tray");
        assert!(!budget_limits(true, true), "--force");
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = fixed_now();
        let clock = move || now;
        charge_download_bytes_at(dir, DOWNLOAD_BYTES_PER_DAY, now);
        assert!(updater_meter_at(Some(dir), budget_limits(false, true), &clock).is_none());
        let meter = updater_meter_at(Some(dir), budget_limits(false, false), &clock)
            .expect("a manual run is not refused");
        let server = httptest::Server::run();
        server.expect(
            httptest::Expectation::matching(httptest::matchers::request::method_path(
                "GET", "/asset",
            ))
            .respond_with(httptest::responders::status_code(200).body(vec![1u8; 700])),
        );
        download_file(&server.url_str("/asset"), &dir.join("asset"), true, &meter)
            .await
            .unwrap();
        assert_eq!(
            download_bytes_at(dir, now),
            DOWNLOAD_BYTES_PER_DAY + 700,
            "but it is charged"
        );
    }

    /// A supervised run the spent budget refuses exits as "already up to
    /// date" (2), holds the release without counting a failure, and says how
    /// to override it.
    #[test]
    fn a_refused_updater_run_holds_and_says_how_to_override() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = fixed_now();
        rollback::record_update_failure_at(
            dir,
            "9.9.9",
            "earlier",
            now - std::time::Duration::from_secs(5 * 3600),
            0.5,
        );
        rollback::charge_download_bytes_at(dir, 1, now);
        let mut out = Vec::new();
        let code = spent_budget_exit_at(Some(dir), "9.9.9", "the budget is spent", now, &mut out);
        assert_eq!(code, EXIT_CODE_ALREADY_UP_TO_DATE);
        assert_eq!(EXIT_CODE_ALREADY_UP_TO_DATE, 2);
        let record = rollback::read_update_cooldown_at(dir).unwrap();
        assert_eq!(
            (record.version.as_str(), record.failures),
            ("9.9.9", 1),
            "not counted"
        );
        assert_eq!(record.hold_reason.as_deref(), Some("the budget is spent"));
        assert!(rollback::update_cooldown_remaining_at(dir, "9.9.9", now).is_some());
        let line = String::from_utf8(out).unwrap();
        assert!(
            line.contains("the budget is spent") && line.contains("freenet update --force"),
            "{line}"
        );
        // The real exit goes through it.
        let src = include_str!("update.rs");
        let exit = &src[src.find("\nfn exit_for_spent_budget(").unwrap()..];
        let exit: String = exit[..exit.find("\n}\n").unwrap()]
            .split_whitespace()
            .collect();
        assert!(
            exit.contains("std::process::exit(spent_budget_exit_at("),
            "{exit}"
        );
    }

    /// Turns [`spent_budget_exit_subprocess`] from a no-op test into the real
    /// spent-budget exit, holding in the state directory this names.
    const SPENT_BUDGET_EXIT_ENV: &str = "FREENET_TEST_SPENT_BUDGET_EXIT";

    /// Not a test of its own: a no-op unless
    /// [`the_spent_budget_exit_holds_the_release_being_installed`]
    /// re-executes this binary filtered to it, since the exit ends the
    /// process.
    #[test]
    fn spent_budget_exit_subprocess() {
        let Some(dir) = std::env::var_os(SPENT_BUDGET_EXIT_ENV) else {
            return;
        };
        super::super::auto_update::TestStateDir::point_this_thread_at(dir.into());
        exit_for_spent_budget("9.9.9", "today's download budget is spent");
    }

    /// #5799: the real spent-budget exit, in a process of its own: it finds
    /// the state directory itself, holds the release being installed there
    /// until the budget resets (at most the longest cooldown) without
    /// counting a failure, says so on stderr, and exits as "already up to
    /// date". Both of `run_async`'s refusals pass that release, the one
    /// whose asset list the run would fetch, never the current version.
    #[test]
    fn the_spent_budget_exit_holds_the_release_being_installed() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = std::time::SystemTime::now();
        let unix =
            |t: std::time::SystemTime| t.duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
        let long_ago = now - std::time::Duration::from_secs(5 * 3600);
        for _ in 0..2 {
            rollback::record_update_failure_at(dir, "9.9.9", "earlier", long_ago, 0.5);
        }
        rollback::charge_download_bytes_at(dir, rollback::DOWNLOAD_BYTES_PER_DAY, now);
        let before = unix(std::time::SystemTime::now());
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "commands::update::tests::spent_budget_exit_subprocess",
                "--exact",
                "--nocapture",
                "--test-threads",
                "1",
            ])
            .env(SPENT_BUDGET_EXIT_ENV, dir)
            .stdin(std::process::Stdio::null())
            .output()
            .expect("re-execute the test binary");
        let after = unix(std::time::SystemTime::now());
        let stderr = String::from_utf8_lossy(&out.stderr);
        // Also proves the child ran the helper: a renamed helper runs no
        // test and exits 0 without this line.
        assert!(
            stderr.contains("Freenet update to 9.9.9 not downloaded")
                && stderr.contains("freenet update --force"),
            "{stderr}"
        );
        assert_eq!(out.status.code(), Some(EXIT_CODE_ALREADY_UP_TO_DATE));
        let record = rollback::read_update_cooldown_at(dir).expect("held in the state directory");
        assert_eq!(
            (record.version.as_str(), record.failures),
            ("9.9.9", 2),
            "the release being installed, not counted"
        );
        assert_eq!(
            record.hold_reason.as_deref(),
            Some("today's download budget is spent")
        );
        let cap = rollback::UPDATE_COOLDOWN_MAX.as_secs();
        assert!(
            (before + cap..=after + cap).contains(&record.retry_at_unix),
            "the budget resets in a day, so the hold runs to the cap: {record:?}"
        );
        // The release `run_async` holds at both refusals.
        let src = include_str!("update.rs");
        let production = src
            .split_once(concat!("#[cfg(test)]\n", "mod tests {"))
            .unwrap()
            .0;
        let run = &production[production.find("\n    async fn run_async(").unwrap()..];
        let run: String = run[..run.find("\n    }\n").unwrap()]
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect::<String>()
            .split_whitespace()
            .collect();
        assert_eq!(run.matches("exit_for_spent_budget(").count(), 2, "{run}");
        for call in [
            "None=>exit_for_spent_budget(latest_version,\"today'sdownloadbudgetisspent\"),};",
            "InstallRecord::Hold(error)=>exit_for_spent_budget(latest_version,&error),",
        ] {
            assert!(run.contains(call), "run_async: `{call}`");
        }
    }

    /// Without a state directory nothing can be charged, and the meter must
    /// not refuse either: that would stop updates altogether.
    #[test]
    fn no_state_dir_gives_an_unlimited_meter() {
        let meter = updater_meter_at(None, true, &std::time::SystemTime::now).unwrap();
        assert!(meter.check().is_ok());
        assert!(meter.spend(1 << 30).is_ok());
        assert!(meter.check().is_ok());
    }

    /// Every updater download (the freenet archive, fdev, the macOS DMG)
    /// charges the run's shared meter, never one of its own.
    #[test]
    fn every_updater_download_uses_the_shared_meter() {
        let src = include_str!("update.rs");
        let production = src
            .split_once(concat!("#[cfg(test)]\n", "mod tests {"))
            .unwrap()
            .0;
        let flat: String = production.split_whitespace().collect();
        let calls: Vec<&str> = flat
            .match_indices("download_file(")
            .map(|(at, _)| {
                let rest = &flat[at..];
                &rest[..rest.find(".await").unwrap()]
            })
            .filter(|call| !call.starts_with("download_file(url"))
            .collect();
        // freenet archive, its re-download after a staged copy failed, fdev, DMG.
        assert_eq!(calls.len(), 4, "{calls:?}");
        for call in calls {
            assert!(
                call.replace(",)", ")").ends_with(",self.quiet,meter)"),
                "{call}"
            );
        }
        for method in [
            "asyncfndownload_and_install(",
            "asyncfntry_update_fdev(",
            "asyncfnmaybe_perform_bundle_update(",
        ] {
            let body = &flat[flat.find(method).unwrap()..];
            let body = &body[..body[1..].find("asyncfn").map_or(body.len(), |e| e + 1)];
            assert!(
                !body.contains("ByteMeter::new("),
                "{method} makes its own meter"
            );
            let signature = &body[..body.find('{').unwrap()];
            assert!(
                signature.contains("&staged::ByteMeter<'_>"),
                "{method} takes the meter"
            );
        }
    }

    /// #5799: an updater download charges what it receives to the release's
    /// budget record, and one that runs out of budget mid-download stops and
    /// is held, not counted.
    #[tokio::test]
    async fn updater_downloads_charge_the_byte_budget() {
        use rollback::{DOWNLOAD_BYTES_PER_DAY, charge_download_bytes_at, download_bytes_at};
        let body = vec![7u8; 1000];
        let server = httptest::Server::run();
        server.expect(
            httptest::Expectation::matching(httptest::matchers::request::method_path(
                "GET", "/asset",
            ))
            .times(2)
            .respond_with(httptest::responders::status_code(200).body(body.clone())),
        );
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = fixed_now();
        let clock = move || now;
        let dest = dir.join("asset");
        let meter = updater_meter_at(Some(dir), true, &clock).unwrap();
        download_file(&server.url_str("/asset"), &dest, true, &meter)
            .await
            .unwrap();
        assert_eq!(download_bytes_at(dir, now), 1000);
        // 500 bytes left: the download is stopped and the budget is spent.
        charge_download_bytes_at(dir, DOWNLOAD_BYTES_PER_DAY - 1500, now);
        let meter = updater_meter_at(Some(dir), true, &clock).unwrap();
        let err = download_file(&server.url_str("/asset"), &dest, true, &meter)
            .await
            .unwrap_err();
        assert!(download_bytes_at(dir, now) >= DOWNLOAD_BYTES_PER_DAY);
        assert!(matches!(install_record(&Err(err)), InstallRecord::Hold(_)));
        // Spent: refused before any request (the server expects only two).
        let spent = staged::ByteMeter::new(0);
        assert!(
            download_file(&server.url_str("/asset"), &dest, true, &spent)
                .await
                .is_err()
        );
    }

    /// What the updater records for each install outcome, by
    /// behaviour rather than source. A verification failure goes to the #4073
    /// gate and never to the cooldown; every other failure cools the release
    /// down carrying its full error chain; an install clears.
    #[test]
    fn each_install_outcome_records_the_right_thing() {
        assert_eq!(
            install_record(&Ok(InstallOutcome::Installed)),
            InstallRecord::Clear
        );
        assert_eq!(
            install_record(&Ok(InstallOutcome::BundleSkipped {
                verification_failure: true,
                reason: "checksum mismatch".into(),
            })),
            InstallRecord::Gate
        );
        assert!(matches!(
            install_record(&Ok(InstallOutcome::BundleSkipped {
                verification_failure: false,
                reason: "Failed to download file: UnknownIssuer".into(),
            })),
            InstallRecord::CoolDown(e)
                if e.contains("app bundle") && e.contains("UnknownIssuer")
        ));
        let bad = anyhow::Error::new(ReleaseVerificationError("checksum mismatch".into()))
            .context("installing");
        assert_eq!(install_record(&Err(bad)), InstallRecord::Gate);
        let network =
            anyhow::anyhow!("connection reset by peer").context("Failed to download file");
        assert_eq!(
            install_record(&Err(network)),
            InstallRecord::CoolDown("Failed to download file: connection reset by peer".into())
        );
        // `--check` never touches the cooldown; a real run holds.
        assert!(!holds_on_skip(true));
        assert!(holds_on_skip(false));
    }

    /// A failed install records its error against the release and writes
    /// the line the supervisor's log shows; without a state directory it
    /// still writes the line, with no streak.
    #[test]
    fn a_noted_install_failure_records_and_reports_its_error() {
        let tmp = tempfile::tempdir().unwrap();
        let now = std::time::SystemTime::now();
        let mut out = Vec::new();
        for _ in 0..2 {
            note_install_failure_at(Some(tmp.path()), "0.2.141", "disk full", now, &mut out);
        }
        let record = rollback::read_update_cooldown_at(tmp.path()).unwrap();
        assert_eq!(
            (
                record.version.as_str(),
                record.failures,
                record.last_error.as_str()
            ),
            ("0.2.141", 2, "disk full")
        );
        let text = String::from_utf8(out).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 2);
        assert!(
            lines[1]
                .starts_with("Freenet update to 0.2.141 failed (failure 2 in a row): disk full."),
            "{text}"
        );
        let mut out = Vec::new();
        note_install_failure_at(None, "0.2.141", "boom", now, &mut out);
        assert!(
            String::from_utf8(out)
                .unwrap()
                .starts_with("Freenet update to 0.2.141 failed: boom.")
        );
    }

    /// The line the supervisor's log shows names the release,
    /// the streak when it was recorded, and the whole error.
    #[test]
    fn the_install_failure_line_carries_the_error() {
        let line = install_failure_line("0.2.141", "Failed to download file: timed out", Some(2));
        assert!(
            line.starts_with(
                "Freenet update to 0.2.141 failed (failure 2 in a row): \
                 Failed to download file: timed out."
            ),
            "{line}"
        );
        let line = install_failure_line("0.2.141", "boom", None);
        assert!(
            line.starts_with("Freenet update to 0.2.141 failed: boom."),
            "{line}"
        );
    }

    /// #5799: the updater records a failed install, holds (without counting)
    /// on every exit that attempted no download, never touches the cooldown
    /// under `--check`, sends verification failures to the #4073 gate, and
    /// clears the record on an install or an up-to-date node. Function-bounded
    /// scrapes, since `run_async` needs GitHub and the real state directory.
    #[test]
    fn the_updater_keeps_the_cooldown_record() {
        let src = include_str!("update.rs").replace("\r\n", "\n");
        let production = src
            .split_once(concat!("#[cfg(test)]\n", "mod tests {"))
            .expect("test module")
            .0;
        let region = |signature: &str, end: &str| -> String {
            let at = production
                .find(signature)
                .unwrap_or_else(|| panic!("{signature}"));
            let body = &production[at..];
            body[..body
                .find(end)
                .unwrap_or_else(|| panic!("end of {signature}"))]
                .lines()
                .filter(|l| !l.trim_start().starts_with("//"))
                .collect::<String>()
                .split_whitespace()
                .collect()
        };
        let run_async = region("\n    async fn run_async(", "\n    }\n");
        for needle in [
            "lethold_on_skip=holds_on_skip(self.check);",
            "letlatest_tag=matchprobe_latest_tag(self.force,self.quiet,hold_on_skip).await{",
            "Err(e)=>{ifhold_on_skip{hold_staged_release(&e);}returnErr(e);}",
            "Err(e)=>{note_install_failure(latest_version,&format!(\"{e:#}\"));returnErr(e);}",
            "matchinstall_record(&install_result){",
            "InstallRecord::Gate=>super::rollback::record_install_failure(latest_version),",
            "InstallRecord::CoolDown(error)=>note_install_failure(latest_version,&error),\
             InstallRecord::Hold(error)=>exit_for_spent_budget(latest_version,&error),}install_result",
            // #5799: the shared byte budget is consulted before the asset
            // list is requested, and a staged copy still installs.
            "letmeter=matchupdater_meter_at(super::auto_update::state_dir().as_deref(),\
             budget_limits(self.force,rollback::post_stop_status_present()),\
             &std::time::SystemTime::now,){Some(meter)=>meter,\
             Noneifstaged::is_staged(&latest_tag)=>staged::ByteMeter::new(0),\
             None=>exit_for_spent_budget(",
        ] {
            assert!(run_async.contains(needle), "run_async: `{needle}`");
        }
        assert_eq!(
            run_async
                .matches("super::rollback::clear_update_cooldown();")
                .count(),
            2
        );
        let probe = region("\nasync fn probe_latest_tag(", "\n}\n");
        assert_eq!(
            probe.matches("ifhold_on_skip{hold_staged_release(").count(),
            3
        );
        assert_eq!(
            probe
                .matches("std::process::exit(EXIT_CODE_ALREADY_UP_TO_DATE)")
                .count(),
            3
        );
        assert!(!probe.contains("note_install_failure"));
        let assets = region("\nasync fn fetch_release_assets(", "\n}\n");
        assert!(assets.contains("super::rollback::hold_update_without_counting("));
        let note = region("\nfn note_install_failure(", "\n}\n");
        assert!(note.contains(
            "note_install_failure_at(super::auto_update::state_dir().as_deref(),version,error,\
             std::time::SystemTime::now(),&mutio::stderr(),);"
        ));
        let hold = region("\nfn hold_staged_release(", "\n}\n");
        assert!(hold.contains("staged::hold_staged_release(&format!(\"{error:#}\"));"));
    }

    // ---- Release-manifest signing + verification (auto-update). ----
    //
    // The release workflow signs SHA256SUMS.txt twice: the legacy raw Ed25519
    // `.sig` (for older nodes and the scripts) and the hybrid `.sigset`, which
    // is all this binary reads. The `.sigset`'s Ed25519 entry is signed by
    // openssl (`pkeyutl -sign -rawin`) over the framed message
    // `freenet_crypto::signed_message` builds; the post-quantum entries are
    // signed by `crates/release-sign`. These tests pin the baked-in Ed25519
    // key, the openssl <-> freenet-crypto interop for that entry, and the
    // fail-closed policy of `verify_manifest_signature_with`. The cryptographic
    // rejection cases live in `update::release_keys::tests`.
    //
    // None of these tests use a real private key.

    const SAMPLE_MANIFEST: &[u8] =
        b"abc123  freenet-x86_64-unknown-linux-musl.tar.gz\ndef456  fdev-x86_64-unknown-linux-musl.tar.gz\n";

    /// A signature set whose Ed25519 entry is `ed_sig` (by `ed_pub`) and whose
    /// post-quantum entries come from `pq`, with the matching key set. This is
    /// how CI assembles a release set from openssl's Ed25519 signature.
    fn hybrid_with_external_ed25519(
        manifest: &[u8],
        ed_pub: [u8; 32],
        ed_sig: Vec<u8>,
        pq: &test_signing::TestSigner,
    ) -> (
        Vec<u8>,
        Vec<(release_keys::TrustedKeyset, freenet_crypto::VerifyingKeySet)>,
    ) {
        use freenet_crypto::{AlgId, Signature, SignatureSet, VerifyingKey, VerifyingKeySet};
        let pq_sigs = pq.sign_set(manifest);
        let mut sigs = vec![Signature::new(AlgId::ED25519, ed_sig).unwrap()];
        let mut keys = vec![VerifyingKey::new(AlgId::ED25519, ed_pub.to_vec()).unwrap()];
        sigs.push(pq_sigs.get(AlgId::ML_DSA_87).unwrap().clone());
        keys.push(pq.keyset().get(AlgId::ML_DSA_87).unwrap().clone());
        (
            SignatureSet::new(sigs).unwrap().to_bytes(),
            vec![(
                release_keys::TrustedKeyset::Release,
                VerifyingKeySet::new(keys).unwrap(),
            )],
        )
    }

    #[test]
    fn release_pubkey_matches_published_hex() {
        // Pins the baked-in key to the documented hex. A copy-paste slip in
        // the byte array would otherwise silently make every signature fail
        // (or, worse, trust the wrong key).
        let expected =
            hex::decode("eb2986604e34a3f985279a7e70852f3764d3347fe82074d92b1e4bc6336f8664")
                .unwrap();
        assert_eq!(FREENET_RELEASE_PUBKEY.as_slice(), expected.as_slice());
        // Must be a valid ed25519 point, or verification could never succeed.
        ed25519_dalek::VerifyingKey::from_bytes(&FREENET_RELEASE_PUBKEY)
            .expect("baked-in release public key must be a valid ed25519 point");
    }

    /// The container images verify the release manifest at BUILD time, before
    /// the freenet binary is ever in the image, so they cannot reuse
    /// [`FREENET_RELEASE_PUBKEY`] and carry their own DER copies of the same
    /// key (`docker/freenet-node/` and `docker/freenet-gateway/`).
    ///
    /// Multiple copies of a key are exactly the shape that rots: rotating the
    /// signing key and updating only this file would leave image builds failing
    /// signature verification, with an error that points at the download rather
    /// than at the stale key. Pin them together so the rotation fails here, in
    /// CI, instead.
    #[test]
    fn release_pubkey_matches_docker_image_key() {
        let docker_keys: &[(&str, &[u8])] = &[
            (
                "docker/freenet-node/release-signing-key.der",
                include_bytes!("../../../../../docker/freenet-node/release-signing-key.der"),
            ),
            (
                "docker/freenet-gateway/release-signing-key.der",
                include_bytes!("../../../../../docker/freenet-gateway/release-signing-key.der"),
            ),
        ];

        // SubjectPublicKeyInfo for ed25519: a fixed 12-byte header (the
        // AlgorithmIdentifier for id-Ed25519) followed by the raw 32-byte key.
        // Stored as DER rather than PEM so this comparison is a plain byte
        // check with no base64 dependency, and so `openssl pkeyutl -keyform
        // DER` in the Dockerfiles can read the very same file.
        const ED25519_SPKI_PREFIX: [u8; 12] = [
            0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00,
        ];
        for (path, der) in docker_keys {
            assert_eq!(
                der.len(),
                ED25519_SPKI_PREFIX.len() + FREENET_RELEASE_PUBKEY.len(),
                "{path} must be an ed25519 SubjectPublicKeyInfo"
            );
            assert_eq!(
                &der[..ED25519_SPKI_PREFIX.len()],
                &ED25519_SPKI_PREFIX,
                "{path} must carry the ed25519 SPKI header"
            );
            assert_eq!(
                &der[ED25519_SPKI_PREFIX.len()..],
                FREENET_RELEASE_PUBKEY.as_slice(),
                "{path} does not match the release key compiled into the node; \
                 a key rotation missed one of the copies"
            );
        }
    }

    /// The container images verify the release manifest at build time and
    /// mirror this crate's signing policy (`REQUIRE_RELEASE_SIGNATURE = true`):
    /// every release must carry a valid `SHA256SUMS.txt.sig`, and any non-200
    /// fetch status (including 404) must abort the image build.
    #[test]
    fn docker_image_signature_policy_matches_require_release_signature() {
        let dockerfiles: &[(&str, &str)] = &[
            (
                "docker/freenet-node/Dockerfile",
                include_str!("../../../../../docker/freenet-node/Dockerfile"),
            ),
            (
                "docker/freenet-gateway/Dockerfile",
                include_str!("../../../../../docker/freenet-gateway/Dockerfile"),
            ),
        ];

        for (path, dockerfile) in dockerfiles {
            let code_only: String = dockerfile
                .lines()
                .filter(|line| !line.trim_start().starts_with('#'))
                .collect::<Vec<_>>()
                .join("\n");

            let case_start = code_only
                .find("case \"${sig_status}\" in")
                .unwrap_or_else(|| panic!("{path} must inspect sig_status in a case block"));
            let rest = &code_only[case_start..];
            let case_end = rest
                .find("esac;")
                .unwrap_or_else(|| panic!("{path} sig_status case block must end with esac;"));
            let sig_case = &rest[..case_end];

            let tolerates_absent_signature =
                sig_case.contains("echo absent > /tmp/signature-status");
            assert_eq!(
                tolerates_absent_signature, !REQUIRE_RELEASE_SIGNATURE,
                "{path} tolerates a missing release signature = {}, \
                 but REQUIRE_RELEASE_SIGNATURE = {}. The Dockerfile policy must match \
                 REQUIRE_RELEASE_SIGNATURE.",
                tolerates_absent_signature, REQUIRE_RELEASE_SIGNATURE
            );

            assert!(
                !sig_case.contains("404"),
                "{path} sig_status case block must not special-case HTTP 404: {sig_case}"
            );

            let verify_pos = sig_case
                .find("openssl pkeyutl -verify")
                .unwrap_or_else(|| panic!("{path} 200) arm must run openssl pkeyutl -verify"));
            let verified_marker_pos = sig_case
                .find("echo verified > /tmp/signature-status")
                .unwrap_or_else(|| panic!("{path} 200) arm must record verified status"));
            assert!(
                verify_pos < verified_marker_pos,
                "{path} must verify the signature before writing /tmp/signature-status"
            );

            let fallback_start = sig_case.find("*)").unwrap_or_else(|| {
                panic!("{path} sig_status case block must have a *) fail-closed arm")
            });
            let fallback_arm = &sig_case[fallback_start..];
            assert!(
                fallback_arm.contains("refusing to build an unverified image")
                    && fallback_arm.contains("exit 1"),
                "{path} *) arm must refuse to build an unverified image and exit 1: {fallback_arm}"
            );
        }
    }

    #[test]
    fn revocation_pubkey_matches_published_hex() {
        // Pins the reserved offline backup/revocation key to its documented
        // hex. This both locks the value (a copy-paste slip would otherwise be
        // silent, since no runtime path references the key yet) and "uses" the
        // const so it carries the reserved key without a dead_code warning.
        // The verification mechanism is deferred; see the doc comment on
        // FREENET_REVOCATION_PUBKEY and the auto-update epic #4073.
        let expected =
            hex::decode("c93f086b6be206867b65a05592a22146ea72147270d1b356bc368455d13d3722")
                .unwrap();
        assert_eq!(FREENET_REVOCATION_PUBKEY.as_slice(), expected.as_slice());
        // Must be a valid ed25519 point, or a future revocation message could
        // never be verified against it.
        ed25519_dalek::VerifyingKey::from_bytes(&FREENET_REVOCATION_PUBKEY)
            .expect("baked-in revocation public key must be a valid ed25519 point");
    }

    // The compile-time `const _: () = assert!(REQUIRE_RELEASE_SIGNATURE, ...)`
    // tripwire next to REQUIRE_RELEASE_SIGNATURE's definition guards against
    // regressing the flag back to false at build time.

    #[test]
    fn valid_signature_accepted() {
        let signer = test_signing::TestSigner::new(7);
        let keysets = test_signing::release_only(&signer);
        let sigset = signer.sign(SAMPLE_MANIFEST);
        verify_manifest_signature_with(SAMPLE_MANIFEST, Some(&sigset), &keysets, false, true)
            .expect("a valid signature set over the manifest must be accepted");
        verify_manifest_signature_with(SAMPLE_MANIFEST, Some(&sigset), &keysets, true, true)
            .expect("a valid signature set must be accepted even when required");
    }

    #[test]
    fn tampered_manifest_rejected() {
        let signer = test_signing::TestSigner::new(7);
        let sigset = signer.sign(SAMPLE_MANIFEST);
        let mut tampered = SAMPLE_MANIFEST.to_vec();
        tampered[0] ^= 0x01; // flip one bit of the first checksum
        let err = verify_manifest_signature_with(
            &tampered,
            Some(&sigset),
            &test_signing::release_only(&signer),
            false,
            true,
        )
        .expect_err("a signature over different bytes must be refused (fail-closed)");
        assert!(
            err.to_string().contains("refusing to install"),
            "tamper rejection must refuse the install, got: {err}"
        );
        assert!(is_release_verification_failure(&err));
    }

    #[test]
    fn wrong_key_signature_rejected() {
        // Signed by key set A, verified against key set B.
        let a = test_signing::TestSigner::new(1);
        let b = test_signing::TestSigner::new(2);
        let err = verify_manifest_signature_with(
            SAMPLE_MANIFEST,
            Some(&a.sign(SAMPLE_MANIFEST)),
            &test_signing::release_only(&b),
            false,
            true,
        )
        .expect_err("a signature from an untrusted key set must be refused (fail-closed)");
        assert!(err.to_string().contains("refusing to install"));
        assert!(is_release_verification_failure(&err));
    }

    #[test]
    fn legacy_raw_ed25519_signature_is_not_a_signature_set() {
        // A node on this code must not accept the legacy `.sig` bytes in place
        // of the signature set, even when they are a valid Ed25519 signature
        // over the manifest by a trusted Ed25519 key.
        use ed25519_dalek::Signer;
        let signer = test_signing::TestSigner::new(3);
        let sk = ed25519_dalek::SigningKey::from_bytes(&[3; 32]);
        let raw = sk.sign(SAMPLE_MANIFEST).to_bytes();
        let err = verify_manifest_signature_with(
            SAMPLE_MANIFEST,
            Some(&raw),
            &test_signing::release_only(&signer),
            false,
            true,
        )
        .expect_err("a raw 64-byte Ed25519 signature must be refused");
        assert!(is_release_verification_failure(&err));
    }

    #[test]
    fn absent_signature_allowed_when_not_required() {
        // Policy knob only: production sets REQUIRE_RELEASE_SIGNATURE = true.
        let signer = test_signing::TestSigner::new(4);
        verify_manifest_signature_with(
            SAMPLE_MANIFEST,
            None,
            &test_signing::release_only(&signer),
            false,
            true,
        )
        .expect("absent signature must be allowed while not required");
    }

    #[test]
    fn undecodable_baked_keysets_are_not_a_strike_against_the_release() {
        use release_keys::TrustedKeyset;
        let err = keyset_load_result(release_keys::decode_keysets(&[
            (TrustedKeyset::Release, b"not a key set"),
            (TrustedKeyset::Recovery, b""),
        ]))
        .unwrap_err();
        assert!(!is_release_verification_failure(&err), "{err:#}");
        assert!(err.to_string().contains("refusing to install"));
    }

    #[test]
    fn a_build_fault_is_not_a_strike_against_the_release() {
        use release_keys::SigsetRejection;
        let build = sigset_rejection_error(SigsetRejection::UnsupportedBuild(
            freenet_crypto::AlgId::ML_DSA_87,
        ));
        assert!(!is_release_verification_failure(&build), "{build:#}");
        assert!(build.to_string().contains("fault in the installed build"));
        let bad = sigset_rejection_error(SigsetRejection::Malformed(
            freenet_crypto::Error::ReservedAlg,
        ));
        assert!(is_release_verification_failure(&bad), "{bad:#}");
        let unverified = sigset_rejection_error(SigsetRejection::NotVerified(Vec::new()));
        assert!(
            is_release_verification_failure(&unverified),
            "{unverified:#}"
        );
    }

    #[test]
    fn absent_signature_refused_when_required() {
        // Production policy (REQUIRE_RELEASE_SIGNATURE = true): no .sigset
        // published -> refuse, while staying a plain retryable error (not a
        // ReleaseVerificationError) so release-propagation lag retries instead
        // of permanently gating the version.
        let signer = test_signing::TestSigner::new(4);
        let err = verify_manifest_signature_with(
            SAMPLE_MANIFEST,
            None,
            &test_signing::release_only(&signer),
            true,
            true,
        )
        .expect_err("absent signature must be refused once signatures are required");
        assert!(err.to_string().contains("refusing to install"));
        assert!(
            !is_release_verification_failure(&err),
            "absent signature must stay transient/retryable, not a ReleaseVerificationError"
        );

        // Production wrapper must also refuse absent signatures directly.
        let prod_err = verify_release_manifest_signature(SAMPLE_MANIFEST, None, true)
            .expect_err("verify_release_manifest_signature must refuse absent signatures");
        assert!(
            prod_err
                .to_string()
                .contains("Release is missing SHA256SUMS.txt.sigset")
        );
        assert!(
            !is_release_verification_failure(&prod_err),
            "production absent-signature refusal must stay transient/retryable"
        );
    }

    #[test]
    fn production_wrapper_uses_the_baked_keysets() {
        // Outside a `with_test_release_keysets` scope the wrapper verifies
        // against the committed key sets, which the committed fixtures are
        // signed with.
        let base = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("src/bin/commands/update/release-keys/fixture/release");
        let manifest = std::fs::read(base.join(MANIFEST_ASSET)).unwrap();
        let sigset = std::fs::read(base.join(SIGSET_ASSET)).unwrap();
        verify_release_manifest_signature(&manifest, Some(&sigset), true)
            .expect("the committed release fixture must verify against the baked key sets");
        let throwaway = test_signing::TestSigner::new(99).sign(&manifest);
        assert!(verify_release_manifest_signature(&manifest, Some(&throwaway), true).is_err());
    }

    /// Committed openssl-produced fixture: an Ed25519 signature generated by
    /// `openssl pkeyutl -sign -rawin` (the command CI uses for the `.sigset`'s
    /// Ed25519 entry) over the FRAMED message for a fixed payload, with the raw
    /// public key extracted from the openssl DER SPKI. Verifying it through the
    /// freenet-crypto path proves openssl <-> freenet-crypto interop
    /// hermetically, with no openssl needed at test time.
    ///
    /// Regenerate with (domain = `release_keys::MANIFEST_DOMAIN`):
    ///   python3 -c 'd=b"freenet-core release SHA256SUMS v1";m=b"freenet-release-interop-fixture-v1\n";open("f.bin","wb").write(len(d).to_bytes(4,"big")+d+(1).to_bytes(2,"big")+m)'
    ///   openssl genpkey -algorithm ed25519 -out k.pem
    ///   openssl pkeyutl -sign -inkey k.pem -rawin -in f.bin -out f.sig
    ///   openssl pkey -in k.pem -pubout -outform DER | tail -c 32 | xxd -p -c64  # pubkey
    ///   xxd -p -c128 f.sig                                                      # signature
    #[test]
    fn openssl_fixture_verifies_via_freenet_crypto() {
        const FIXTURE_MSG: &[u8] = b"freenet-release-interop-fixture-v1\n";
        let pubkey: [u8; 32] =
            hex::decode("ea6fc2696a3d7a1a9932c46646e668ecd4129296e0f67a8bb97234648bed0491")
                .unwrap()
                .try_into()
                .unwrap();
        let sig =
            hex::decode("c9781671760bfff7854e9fbbe6781e1e77d64fa312d23d6815bd6e01a09baadca90aeffb7ff6506a5b97bfdcb2eac05ccb3c3e73bcf05036057acc2288bcf30c")
                .unwrap();
        let pq = test_signing::TestSigner::new(12);
        let (sigset, keysets) = hybrid_with_external_ed25519(FIXTURE_MSG, pubkey, sig, &pq);

        verify_manifest_signature_with(FIXTURE_MSG, Some(&sigset), &keysets, true, true)
            .expect("openssl-produced Ed25519 entry must verify via freenet-crypto");

        // The Ed25519 entry is bound to the message bytes.
        let mut tampered = FIXTURE_MSG.to_vec();
        tampered.push(b'!');
        let (tampered_set, _) = {
            // Re-sign the PQ entries over the tampered bytes, keep the openssl
            // Ed25519 entry: only Ed25519 can then be what refuses.
            let sig = freenet_crypto::SignatureSet::from_bytes(&sigset)
                .unwrap()
                .get(freenet_crypto::AlgId::ED25519)
                .unwrap()
                .body()
                .to_vec();
            hybrid_with_external_ed25519(&tampered, pubkey, sig, &pq)
        };
        assert!(
            verify_manifest_signature_with(&tampered, Some(&tampered_set), &keysets, true, true)
                .is_err(),
            "altering the fixture message must refuse (fail-closed)"
        );
    }

    /// Live interop: generate a throwaway ed25519 key with openssl, sign the
    /// framed message the SAME way CI will (`pkeyutl -sign -rawin`), assemble
    /// the hybrid set, and verify it through the binary's exact path.
    ///
    /// Skips (does not fail) only when openssl is absent or too old for raw
    /// ed25519 signing; the hermetic fixture test above still covers interop.
    #[test]
    fn interop_openssl_sign_freenet_crypto_verify() {
        use std::process::Command;

        let openssl_ok = Command::new("openssl")
            .arg("version")
            .output()
            .ok()
            .map(|o| o.status.success())
            .unwrap_or(false);
        if !openssl_ok {
            eprintln!("skipping interop_openssl_sign_freenet_crypto_verify: openssl not available");
            return;
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let key_pem = dir.path().join("key.pem");
        let framed = dir.path().join("framed.bin");
        let sig = dir.path().join("ed25519.sig");
        let pub_der = dir.path().join("pub.der");

        std::fs::write(
            &framed,
            freenet_crypto::signed_message(
                release_keys::MANIFEST_DOMAIN,
                freenet_crypto::AlgId::ED25519,
                SAMPLE_MANIFEST,
            )
            .unwrap(),
        )
        .unwrap();

        let genkey = Command::new("openssl")
            .args(["genpkey", "-algorithm", "ed25519", "-out"])
            .arg(&key_pem)
            .output()
            .expect("spawn openssl genpkey");
        if !genkey.status.success() {
            eprintln!("skipping: openssl genpkey ed25519 unsupported");
            return;
        }
        let sign = Command::new("openssl")
            .arg("pkeyutl")
            .arg("-sign")
            .arg("-inkey")
            .arg(&key_pem)
            .arg("-rawin")
            .arg("-in")
            .arg(&framed)
            .arg("-out")
            .arg(&sig)
            .output()
            .expect("spawn openssl pkeyutl sign");
        if !sign.status.success() {
            eprintln!("skipping: openssl raw ed25519 sign unsupported (needs openssl >= 3.0)");
            return;
        }
        let pubout = Command::new("openssl")
            .args(["pkey", "-pubout", "-outform", "DER", "-in"])
            .arg(&key_pem)
            .arg("-out")
            .arg(&pub_der)
            .output()
            .expect("spawn openssl pkey pubout");
        assert!(pubout.status.success(), "openssl pkey -pubout must succeed");

        let der = std::fs::read(&pub_der).unwrap();
        let pubkey: [u8; 32] = der[der.len() - 32..].try_into().unwrap();
        let sig_bytes = std::fs::read(&sig).unwrap();
        assert_eq!(sig_bytes.len(), 64);

        let pq = test_signing::TestSigner::new(13);
        let (sigset, keysets) =
            hybrid_with_external_ed25519(SAMPLE_MANIFEST, pubkey, sig_bytes, &pq);
        verify_manifest_signature_with(SAMPLE_MANIFEST, Some(&sigset), &keysets, true, true)
            .expect("openssl-signed Ed25519 entry must verify through the binary's path");
    }

    // ── #5102: the update path must not spend REST quota to say "no change" ──

    /// Strip `//` line comments so source-scrape pins assert on real code, not
    /// on prose that happens to mention the symbol.
    ///
    /// URL-safe, unlike the naive version: a `//` preceded by `:` is a URL
    /// scheme (`https://`), not a comment. This file is full of GitHub URLs, and
    /// truncating at the scheme silently emptied every line holding one — which
    /// made the api.github.com pin below report zero matches and "pass" against
    /// source it had not actually examined.
    fn strip_line_comments_for_pin(src: &str) -> String {
        src.lines()
            .map(|line| {
                let bytes = line.as_bytes();
                let mut i = 0;
                while let Some(off) = line[i..].find("//") {
                    let at = i + off;
                    if at > 0 && bytes[at - 1] == b':' {
                        i = at + 2;
                        continue;
                    }
                    return &line[..at];
                }
                line
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn already_up_to_date_and_check_never_reach_the_rest_api() {
        // The bug this pins (#5102): `freenet update` used to hit
        // api.github.com/releases/latest on EVERY invocation, before knowing
        // whether anything needed installing. systemd's ExecStopPost runs this
        // command on every non-clean node exit, so a crash-looping node burned
        // one request from the IP's shared 60/hr budget per crash — and
        // `--check`, which by definition never installs, paid the same cost.
        //
        // The REST call must therefore come strictly AFTER both early exits.
        let src = strip_line_comments_for_pin(include_str!("update.rs"));

        let probe = src
            .find("probe_latest_tag(")
            .expect("run() must resolve the tag via the quota-free probe");
        let rest_call = src
            .find("fetch_release_assets(")
            .expect("the REST asset fetch must still exist for real installs");
        let up_to_date = src
            .find("You are already running the latest version.")
            .expect("already-up-to-date branch not found");
        let check_branch = src
            .find("if self.check {")
            .expect("--check branch not found");

        assert!(
            probe < up_to_date,
            "the tag must be probed before the already-up-to-date comparison"
        );
        assert!(
            up_to_date < rest_call,
            "the already-up-to-date exit must precede the REST asset fetch, or \
             every ExecStopPost run after a crash spends REST quota (#5102)"
        );
        assert!(
            check_branch < rest_call,
            "`--check` must return before the REST asset fetch (#5102)"
        );
    }

    #[test]
    fn no_supervisor_path_invokes_update_with_force() {
        // Load-bearing for the whole rate-limit bound (#5102). `--force` waives
        // BOTH local limiters — the #4073 install token bucket and the cached
        // GitHub cooldown — because it is an explicit operator action. That is
        // only safe while it stays operator-only.
        //
        // If a supervisor ever gained `--force` (say, to "make auto-update more
        // reliable"), every crash in a crash-loop would knock at GitHub with no
        // local bound at all, which is precisely the runaway this PR exists to
        // stop. Every automated invocation must use `update --quiet`.
        let sources: [(&str, &str); 4] = [
            ("service/wrapper.rs", include_str!("service/wrapper.rs")),
            ("service/linux.rs", include_str!("service/linux.rs")),
            ("service/macos.rs", include_str!("service/macos.rs")),
            ("service.rs", include_str!("service.rs")),
        ];
        for (name, src) in sources {
            for (i, line) in src.lines().enumerate() {
                let code = match line.find("//") {
                    Some(at) if at == 0 || !line[..at].ends_with(':') => &line[..at],
                    _ => line,
                };
                assert!(
                    !code.contains("--force"),
                    "{name}:{} passes --force to an automated `freenet update`; that waives \
                     both the token bucket and the GitHub cooldown, removing every local \
                     bound on GitHub polling (#5102). Automated paths must use \
                     `update --quiet`.\n  {line}",
                    i + 1
                );
            }
        }
    }

    #[test]
    fn only_the_install_asset_fetch_uses_api_github_com() {
        // Any NEW api.github.com URL in this file is a regression unless it is
        // similarly gated behind "we are actually installing". Keeping the count
        // at one makes that a deliberate decision rather than a drift.
        // Counted as a URL prefix rather than as bare prose, so this test's own
        // assertion messages cannot inflate the count.
        let src = strip_line_comments_for_pin(include_str!("update.rs"));
        // Assembled from fragments so this test's own needle is not present in
        // the source it scans — otherwise the pin counts itself and the expected
        // total drifts every time the test is edited.
        let needle = concat!("https://", "api.github.com");
        let hits = src.matches(needle).count();
        assert_eq!(
            hits, 1,
            "expected exactly one api.github.com URL (the by-tag asset fetch); found {hits}. \
             Detection must use the quota-free redirect — see \
             auto_update::GITHUB_LATEST_REDIRECT_URL (#5102)"
        );
        assert!(
            src.contains("releases/tags/"),
            "the remaining REST call must request an exact tag, so the assets we \
             install match the version we decided on"
        );
    }

    #[test]
    fn verify_version_output_binds_release_version() {
        let v_target = Version::parse("0.2.167").expect("valid target semver");
        let v_pre = Version::parse("0.2.167-rc.1").expect("valid prerelease semver");
        let v_build_a = Version::parse("0.2.167+build.a").expect("valid build semver");

        // Matching freenet --version shapes (including CRLF, commit suffix,
        // leading whitespace, leading log lines, prerelease, and +build metadata).
        for ok_out in [
            "Freenet version: 0.2.167 (abc1234)\nBuild timestamp: 2026-11-28T00:00:00Z\n",
            "Freenet version: 0.2.167 (abc1234-dirty)\r\nBuild timestamp: 2026-11-28T00:00:00Z\r\n",
            "Freenet version: 0.2.167\n",
            "Freenet version: v0.2.167 (abc1234)\n",
            "  Freenet version: 0.2.167 (abc1234)\n",
            "warning: banner\nFreenet version: 0.2.167 (abc1234)\n",
            "Freenet version: 0.2.167+ci.99 (abc1234)\n",
        ] {
            verify_version_output(ok_out, Some(&v_target))
                .unwrap_or_else(|e| panic!("expected match for {ok_out:?}, got {e}"));
        }
        verify_version_output(
            "Freenet version: 0.2.167+build.b (abc1234)\n",
            Some(&v_build_a),
        )
        .expect("+build metadata must be ignored when comparing release versions");
        verify_version_output("Freenet version: 0.2.167-rc.1 (abc1234)\n", Some(&v_pre))
            .expect("matching prerelease must be accepted");

        // Mismatched versions (patch/minor/major/prerelease drift in both
        // directions) must fail closed as deterministic ReleaseVerificationError.
        for bad_out in [
            "Freenet version: 0.2.100 (oldhash)\nBuild timestamp: 2026-01-01T00:00:00Z\n",
            "Freenet version: 0.2.168 (newhash)\n",
            "Freenet version: 0.3.167 (minor)\n",
            "Freenet version: 1.2.167 (major)\n",
            "Freenet version: 0.2.167-rc.1 (prehash)\n",
        ] {
            let err = verify_version_output(bad_out, Some(&v_target))
                .expect_err("version mismatch must be rejected");
            assert!(
                err.to_string().contains("version mismatch"),
                "expected version mismatch error for {bad_out:?}, got: {err}"
            );
            assert!(
                is_release_verification_failure(&err),
                "version mismatch must classify as ReleaseVerificationError"
            );
        }
        for bad_pre_out in [
            "Freenet version: 0.2.167 (stable)\n",
            "Freenet version: 0.2.167-rc.2 (other-pre)\n",
        ] {
            let err = verify_version_output(bad_pre_out, Some(&v_pre))
                .expect_err("prerelease mismatch must be rejected");
            assert!(is_release_verification_failure(&err));
        }

        // Unparseable, missing, double-v, or ambiguous Freenet version lines
        // when expected_version is Some.
        for unparseable in [
            "Freenet Development Tool 0.3.329\n",
            "Freenet version: not-a-semver\n",
            "Freenet version: vv0.2.167 (double-v)\n",
            "Freenet version:\n",
            "Freenet version: 0.2.167 (a)\nFreenet version: 0.2.100 (b)\n",
            "freenet\n",
        ] {
            let err = verify_version_output(unparseable, Some(&v_target))
                .expect_err("unparseable version must be rejected when expected_version is Some");
            assert!(
                is_release_verification_failure(&err),
                "unparseable version must classify as ReleaseVerificationError for {unparseable:?}"
            );
        }

        // Empty or non-Freenet output is always rejected as a verification failure.
        for non_freenet in ["", "other-tool 0.2.167\n"] {
            let err = verify_version_output(non_freenet, Some(&v_target))
                .expect_err("empty or non-Freenet output must be rejected");
            assert!(is_release_verification_failure(&err));
        }

        // expected_version == None (used for fdev, which has its own crate version)
        // accepts Freenet Development Tool output and still rejects non-Freenet output.
        verify_version_output("Freenet Development Tool 0.3.329\n", None)
            .expect("fdev version output must pass when expected_version is None");
        let non_freenet_none = verify_version_output("unrelated 1.0.0\n", None)
            .expect_err("non-Freenet output must be rejected even when expected_version is None");
        assert!(is_release_verification_failure(&non_freenet_none));
    }

    #[test]
    fn validate_release_tag_enforces_exact_tag_match() {
        let release = Release {
            tag_name: "v0.2.167".to_string(),
            assets: Vec::new(),
        };
        validate_release_tag(&release, "v0.2.167").expect("matching release tag must pass");

        let mismatched = Release {
            tag_name: "v0.2.100".to_string(),
            assets: Vec::new(),
        };
        let err = validate_release_tag(&mismatched, "v0.2.167")
            .expect_err("mismatched API release tag must be refused");
        assert!(
            err.to_string().contains("Release tag mismatch"),
            "expected Release tag mismatch error, got: {err}"
        );
    }

    #[cfg(unix)]
    fn retry_on_etxtbsy<T>(mut op: impl FnMut() -> Result<T>) -> Result<T> {
        // Under parallel `cargo test` on Linux, another test thread can fork
        // while a freshly written test script's write fd is still open, causing
        // `execve` to fail transiently with ETXTBSY (rust-lang/rust#114554).
        let mut tries = 0;
        loop {
            match op() {
                Err(e)
                    if tries < 50
                        && e.chain().any(|cause| {
                            cause
                                .downcast_ref::<io::Error>()
                                .and_then(|io_err| io_err.raw_os_error())
                                == Some(libc::ETXTBSY)
                        }) =>
                {
                    tries += 1;
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
                other => return other,
            }
        }
    }

    /// A `.tar.gz` holding a stub `freenet` that reports `version`.
    #[cfg(unix)]
    fn stub_release_archive(path: &Path, version: &str) {
        let file = File::create(path).expect("create archive");
        let enc = flate2::write::GzEncoder::new(file, flate2::Compression::default());
        let mut tar = tar::Builder::new(enc);
        let script = format!(
            "#!/bin/sh\necho 'Freenet version: {version} (hash)'\necho 'Build timestamp: 2026-01-01T00:00:00Z'\n"
        );
        let mut header = tar::Header::new_gnu();
        header.set_size(script.len() as u64);
        header.set_mode(0o755);
        header.set_cksum();
        tar.append_data(&mut header, "freenet", script.as_bytes())
            .expect("append stub to tar");
        tar.into_inner()
            .expect("finish tar")
            .finish()
            .expect("finish gzip");
    }

    fn sha256_hex(path: &Path) -> String {
        let mut file = File::open(path).unwrap();
        hash_reader_into(&mut file, &mut io::sink()).unwrap()
    }

    /// The archive is hashed and extracted from one private copy: replacing
    /// the file at its path after the check changes nothing that is extracted.
    #[cfg(unix)]
    #[test]
    fn the_archive_extracted_is_the_archive_that_was_hashed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let expected = Version::parse("0.2.167").unwrap();
        let path = dir.path().join("freenet-x86_64-unknown-linux-musl.tar.gz");
        stub_release_archive(&path, "0.2.167");
        let good_hash = sha256_hex(&path);

        let copy = verified_archive_copy(&path, &good_hash, dir.path()).expect("matching hash");
        // Swapped after the check: a different archive at the same path.
        stub_release_archive(&path, "0.2.100");
        assert_ne!(sha256_hex(&path), good_hash);

        let dest = dir.path().join("extract");
        fs::create_dir_all(&dest).unwrap();
        let extracted = retry_on_etxtbsy(|| {
            use std::io::Seek;
            let mut copy = copy.try_clone().unwrap();
            copy.rewind().unwrap();
            extract_binary_from(copy, &path, &dest, "freenet", Some(&expected))
        })
        .expect("the verified copy (0.2.167) is what gets extracted");
        let text = fs::read_to_string(extracted).unwrap();
        assert!(
            text.contains("0.2.167") && !text.contains("0.2.100"),
            "{text}"
        );
    }

    /// The uid that owns the files this test creates, trusted in place of root.
    #[cfg(unix)]
    fn my_uid() -> u32 {
        // SAFETY: `geteuid(2)` is always safe and touches no memory.
        unsafe { libc::geteuid() }
    }

    #[cfg(unix)]
    fn chmod(path: &Path, mode: u32) {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    }

    /// `create_dir_all` with every new directory closed (0755), whatever the
    /// umask of the machine running the tests.
    #[cfg(unix)]
    fn mkdirs(path: &Path) {
        let mut missing = Vec::new();
        let mut at = path;
        while !at.exists() {
            missing.push(at.to_path_buf());
            at = at.parent().unwrap();
        }
        for dir in missing.iter().rev() {
            fs::create_dir(dir).unwrap();
            chmod(dir, 0o755);
        }
    }

    /// A canonical temp root (macOS tempdirs sit behind a symlink) that every
    /// test treats as the top of the trusted tree, owned by this test's uid.
    #[cfg(unix)]
    fn trusted_root() -> (tempfile::TempDir, PathBuf) {
        let tmp = tempfile::tempdir().unwrap();
        let top = fs::canonicalize(tmp.path()).unwrap();
        chmod(&top, 0o755);
        (tmp, top)
    }

    #[cfg(unix)]
    #[test]
    fn a_closed_tree_owned_by_the_trusted_uid_is_accepted() {
        let (_tmp, top) = trusted_root();
        let state = top.join("a/state");
        mkdirs(&state);
        assert_eq!(state_dir_refusal(&[my_uid()], &top, &state), None);
        // A state directory not yet created is judged by its nearest parent.
        assert_eq!(
            state_dir_refusal(&[my_uid()], &top, &state.join("not/yet")),
            None
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_tree_owned_by_anyone_else_is_refused() {
        // Trust a uid that does not own the tree: the same as root checking a
        // user's home directory.
        let (_tmp, top) = trusted_root();
        let state = top.join("home/u/state");
        mkdirs(&state);
        let reason = state_dir_refusal(&[my_uid().wrapping_add(1)], &top, &state)
            .expect("a foreign owner must be refused");
        assert!(reason.contains("not root"), "{reason}");
        assert!(reason.contains("without sudo"), "{reason}");
        assert!(reason.contains(state.to_str().unwrap()), "{reason}");
    }

    #[cfg(unix)]
    #[test]
    fn a_writable_ancestor_is_refused() {
        let (_tmp, top) = trusted_root();
        let shared = top.join("shared");
        let state = shared.join("freenet");
        mkdirs(&state);
        for mode in [0o777, 0o775, 0o757] {
            chmod(&shared, mode);
            let reason = state_dir_refusal(&[my_uid()], &top, &state)
                .unwrap_or_else(|| panic!("mode {mode:o} must be refused"));
            assert!(reason.contains("writable by group or others"), "{reason}");
        }
        chmod(&shared, 0o755);
        assert_eq!(state_dir_refusal(&[my_uid()], &top, &state), None);
    }

    #[cfg(unix)]
    #[test]
    fn a_sticky_ancestor_is_allowed_only_above_a_closed_child() {
        let (_tmp, top) = trusted_root();
        let sticky = top.join("tmpish");
        mkdirs(&sticky);
        chmod(&sticky, 0o1777);
        // A closed directory of the trusted uid inside a sticky one: fine.
        let state = sticky.join("freenet");
        mkdirs(&state);
        chmod(&state, 0o755);
        assert_eq!(state_dir_refusal(&[my_uid()], &top, &state), None);
        // The sticky directory itself as the state directory: others can
        // create files in it.
        let reason = state_dir_refusal(&[my_uid()], &top, &sticky)
            .expect("a sticky state directory is refused");
        assert!(reason.contains("writable by group or others"), "{reason}");
        // A directory that does not exist yet, directly in the sticky one.
        assert!(state_dir_refusal(&[my_uid()], &top, &sticky.join("freenet-new")).is_some());
        // A closed child that is itself writable is not a closed child.
        chmod(&state, 0o777);
        assert!(state_dir_refusal(&[my_uid()], &top, &state.join("x")).is_some());
        // A sticky directory inside a sticky one: the inner one is a strict
        // ancestor of a closed state directory, so it passes, but the outer
        // one has a writable child and is refused.
        let outer = top.join("outer");
        mkdirs(&outer);
        chmod(&outer, 0o1777);
        let inner = outer.join("inner");
        mkdirs(&inner);
        chmod(&inner, 0o1777);
        let nested = inner.join("freenet");
        mkdirs(&nested);
        let reason = state_dir_refusal(&[my_uid()], &top, &nested)
            .expect("a sticky directory above a writable one is refused");
        assert!(reason.contains(outer.to_str().unwrap()), "{reason}");
        // A child of the sticky directory owned by someone else.
        chmod(&state, 0o755);
        assert!(state_dir_refusal(&[my_uid().wrapping_add(1)], &top, &state).is_some());
    }

    #[cfg(unix)]
    #[test]
    fn symlinks_are_judged_by_where_they_lead() {
        let (_tmp, top) = trusted_root();
        let home = top.join("home");
        let closed = top.join("closed");
        mkdirs(&home.join("u"));
        mkdirs(&closed);
        chmod(&home, 0o777);
        // A link from a closed place into a writable one is refused.
        let into_home = closed.join("link");
        std::os::unix::fs::symlink(home.join("u"), &into_home).unwrap();
        assert!(state_dir_refusal(&[my_uid()], &top, &into_home.join("state")).is_some());
        // A link to a closed place is fine (macOS: /var -> /private/var).
        let ok_target = top.join("real");
        mkdirs(&ok_target);
        let ok_link = top.join("ok_link");
        std::os::unix::fs::symlink(&ok_target, &ok_link).unwrap();
        assert_eq!(
            state_dir_refusal(&[my_uid()], &top, &ok_link.join("state")),
            None
        );
        // A link in a directory others can write, pointing into a closed tree:
        // its target is fine, but the link itself can be replaced.
        let shared = top.join("shared");
        mkdirs(&shared);
        chmod(&shared, 0o777);
        let trusted_target = top.join("trusted_target");
        mkdirs(&trusted_target);
        let hijackable = shared.join("link");
        std::os::unix::fs::symlink(&trusted_target, &hijackable).unwrap();
        let reason = state_dir_refusal(&[my_uid()], &top, &hijackable.join("state"))
            .expect("a link in a writable directory is refused");
        assert!(reason.contains(shared.to_str().unwrap()), "{reason}");
        // A dangling link cannot be resolved: refused, not skipped.
        let dangling = top.join("dangling");
        std::os::unix::fs::symlink(top.join("missing"), &dangling).unwrap();
        let reason = state_dir_refusal(&[my_uid()], &top, &dangling.join("state"))
            .expect("a dangling link is refused");
        assert!(reason.contains("does not resolve"), "{reason}");
    }

    #[cfg(unix)]
    #[test]
    fn dot_dot_after_a_missing_component_is_refused() {
        let (_tmp, top) = trusted_root();
        let user = top.join("user");
        mkdirs(&user);
        chmod(&user, 0o777);
        // <closed top>/missing/../user: the nearest existing parent is the
        // closed top, but the directory would be created in `user`.
        let sneaky = top.join("missing").join("..").join("user").join("state");
        let reason =
            state_dir_refusal(&[my_uid()], &top, &sneaky).expect("a .. component is refused");
        assert!(reason.contains("`..`"), "{reason}");
    }

    #[cfg(unix)]
    #[test]
    fn a_relative_state_directory_is_refused() {
        let (_tmp, top) = trusted_root();
        let reason = state_dir_refusal(&[my_uid()], &top, Path::new("relative/state"))
            .expect("relative refused");
        assert!(reason.contains("not an absolute path"), "{reason}");
    }

    #[cfg(unix)]
    #[test]
    fn a_non_root_user_is_never_refused_and_root_uses_the_real_owner_lookup() {
        // Runs at any uid. The directory belongs to this test's user.
        let (_tmp, top) = trusted_root();
        let state = vec![top.join("state")];
        assert_eq!(root_state_dir_refusal(1000, &state), None);
        // The production closure: trust uid 0 and read the real filesystem.
        // When this suite itself runs as root the tempdir is root's and is
        // legitimately accepted, so only the non-root half applies.
        if my_uid() != 0 {
            let reason = root_state_dir_refusal(0, &state).expect("a user's dir is refused");
            assert!(reason.contains("not root"), "{reason}");
        } else {
            eprintln!("running as uid 0: skipping the user-owned-directory refusal check");
            assert_eq!(root_state_dir_refusal(0, &state), None);
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_shared_temp_directory_is_never_a_state_directory_for_root() {
        // STATE_DIRECTORY=/tmp, and /tmp/freenet not yet created. Holds at
        // any uid: the check is on the mode of /tmp, which is world-writable.
        let tmp = Path::new("/tmp");
        if !tmp.is_dir() {
            return;
        }
        assert!(state_dir_refusal(&[0, my_uid()], Path::new("/"), tmp).is_some());
        assert!(
            state_dir_refusal(
                &[0, my_uid()],
                Path::new("/"),
                &tmp.join("freenet-not-created")
            )
            .is_some()
        );
    }

    #[cfg(unix)]
    #[test]
    fn the_root_check_examines_the_dirs_resolve_state_dir_would_try() {
        let home = Some(PathBuf::from("/home/u"));
        let systemd = std::ffi::OsString::from("/var/lib/freenet:/other");
        assert_eq!(
            super::super::auto_update::state_dir_candidates(home, Some(systemd.as_os_str())),
            [
                PathBuf::from("/home/u/.local/state/freenet"),
                PathBuf::from("/var/lib/freenet")
            ]
        );
        let src = include_str!("auto_update.rs");
        assert!(
            src.contains("for dir in state_dir_candidates(home, systemd_state)"),
            "resolve_state_dir must use the shared candidate list"
        );
    }

    #[cfg(unix)]
    #[test]
    fn run_async_checks_the_root_state_dir_before_resolving_it() {
        // Source pin: the refusal is the first thing run_async does, ahead of
        // anything that resolves (and so creates) the state directory.
        const SRC: &str = include_str!("update.rs");
        let body = SRC
            .split("async fn run_async(")
            .nth(1)
            .expect("run_async exists");
        let guard = body
            .find("refuse_root_in_foreign_state_dir()?")
            .expect("run_async must call the root state-dir refusal");
        let first_state_use = body.find("state_dir()").expect("run_async resolves state");
        let first_post_stop = body.find("post_stop_status_from_env").unwrap();
        assert!(guard < first_post_stop && guard < first_state_use);
    }

    #[cfg(unix)]
    #[test]
    fn verify_binary_does_not_chmod_through_a_symlink() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().expect("tempdir");
        let victim = dir.path().join("victim");
        fs::write(&victim, b"data").unwrap();
        fs::set_permissions(&victim, fs::Permissions::from_mode(0o600)).unwrap();
        let link = dir.path().join("freenet");
        std::os::unix::fs::symlink(&victim, &link).unwrap();

        assert!(verify_binary(&link, None).is_err());
        let mode = fs::metadata(&victim).unwrap().permissions().mode() & 0o777;
        assert_eq!(
            mode, 0o600,
            "the symlink target must not be made executable"
        );
    }

    #[test]
    fn verified_archive_copy_refuses_a_mismatch_and_survives_the_path_vanishing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("artifact.tar.gz");
        fs::write(&path, b"archive bytes").unwrap();
        let hash = sha256_hex(&path);

        let err = verified_archive_copy(&path, &"0".repeat(64), dir.path()).unwrap_err();
        assert!(is_release_verification_failure(&err), "{err}");

        let mut copy = verified_archive_copy(&path, &hash, dir.path()).unwrap();
        fs::remove_file(&path).unwrap();
        let mut bytes = Vec::new();
        io::Read::read_to_end(&mut copy, &mut bytes).unwrap();
        assert_eq!(bytes, b"archive bytes");
    }

    #[test]
    fn the_archive_copy_is_made_in_the_downloads_directory_not_tmpdir() {
        let src = include_str!("update.rs");
        let body = src
            .split("pub(super) fn verified_archive_copy(")
            .nth(1)
            .and_then(|s| s.split("\n}\n").next())
            .expect("verified_archive_copy exists");
        assert!(body.contains("tempfile::tempfile_in(dir)"), "{body}");
        let inner = src
            .split("fn verified_archive_copy_with(")
            .nth(1)
            .and_then(|s| s.split("\n}\n").next())
            .expect("verified_archive_copy_with exists");
        assert!(inner.contains("path.parent()"), "{inner}");
    }

    /// A copy that cannot be made, or filled (a full disk), in an archive the
    /// run downloaded into its own temporary directory: the archive is
    /// checked in place and the install goes ahead.
    #[cfg(unix)]
    #[test]
    fn a_full_disk_does_not_block_checking_an_archive_in_the_private_tempdir() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("artifact.tar.gz");
        fs::write(&path, b"archive bytes").unwrap();
        let hash = sha256_hex(&path);
        let full = |_: Option<&Path>| fs::OpenOptions::new().write(true).open("/dev/full");
        let refused = |_: Option<&Path>| -> io::Result<File> { Err(io::Error::other("no space")) };

        for make in [
            &full as &dyn Fn(Option<&Path>) -> io::Result<File>,
            &refused,
        ] {
            let mut file = verified_archive_copy_with(&path, &hash, dir.path(), make)
                .expect("falls back to checking in place");
            let mut bytes = Vec::new();
            io::Read::read_to_end(&mut file, &mut bytes).unwrap();
            assert_eq!(bytes, b"archive bytes");
            // The fallback still checks the hash.
            let err =
                verified_archive_copy_with(&path, &"0".repeat(64), dir.path(), make).unwrap_err();
            assert!(is_release_verification_failure(&err), "{err}");
        }
    }

    /// The same failure for an archive outside the run's own directory (the
    /// staged cache) keeps the error: the copy is what protects it.
    /// A staged archive is copied into the run's private directory, not the
    /// state directory it lives in, and the in-place fallback hands back the
    /// handle it hashed.
    #[test]
    fn a_staged_archive_is_copied_into_the_private_directory() {
        let cache = tempfile::tempdir().expect("tempdir");
        let own = tempfile::tempdir().expect("tempdir");
        let path = cache.path().join("artifact.tar.gz");
        fs::write(&path, b"archive bytes").unwrap();
        let hash = sha256_hex(&path);
        let mut seen = None;
        verified_archive_copy_with(&path, &hash, own.path(), |dir| {
            seen = dir.map(Path::to_path_buf);
            tempfile::tempfile()
        })
        .unwrap();
        assert_eq!(seen.as_deref(), Some(own.path()));
        // Inside the private directory the copy stays beside the download.
        let inside = own.path().join("a.tar.gz");
        fs::write(&inside, b"archive bytes").unwrap();
        verified_archive_copy_with(&inside, &hash, own.path(), |dir| {
            seen = dir.map(Path::to_path_buf);
            tempfile::tempfile()
        })
        .unwrap();
        assert_eq!(seen.as_deref(), Some(own.path()));

        let src = include_str!("update.rs");
        let inner = src
            .split("fn verified_archive_copy_with(")
            .nth(1)
            .and_then(|s| s.split("\n}\n").next())
            .unwrap();
        assert!(!inner.contains("Failed to reopen"), "{inner}");
    }

    /// The staged cache cannot be copied: the run drops it and downloads.
    #[test]
    fn a_staged_copy_failure_discards_the_stage_and_downloads_again() {
        let src = include_str!("update.rs");
        let body = src.split("let mut staged_in_use").nth(1).unwrap();
        let body = body
            .split("// Use a subdirectory per archive")
            .next()
            .unwrap();
        assert!(body.contains("staged_in_use && !is_release_verification_failure"));
        let arm = body.split("Err(e) if staged_in_use").nth(1).unwrap();
        for needle in [
            "staged::discard()",
            "download_and_verify_checksums",
            "download_file(",
        ] {
            assert!(arm.contains(needle), "missing {needle}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_failed_copy_still_blocks_an_archive_outside_the_private_tempdir() {
        let cache = tempfile::tempdir().expect("tempdir");
        let own = tempfile::tempdir().expect("tempdir");
        let path = cache.path().join("artifact.tar.gz");
        fs::write(&path, b"archive bytes").unwrap();
        let hash = sha256_hex(&path);
        let err = verified_archive_copy_with(&path, &hash, own.path(), |_| {
            Err(io::Error::other("no space"))
        })
        .unwrap_err();
        assert!(
            format!("{err:#}").contains("private archive copy"),
            "{err:#}"
        );
    }

    #[test]
    fn only_beginning_probation_removes_a_pin() {
        // No check, deferred or not, removes a pin: a failure before the
        // install is under way must keep it.
        for src in [
            include_str!("update.rs"),
            include_str!("auto_update.rs"),
            include_str!("update/staged.rs"),
        ] {
            let production = src.split("#[cfg(test)]").next().unwrap();
            assert!(
                !production.contains("clear_known_bad"),
                "a check removes the pin"
            );
        }
        let rollback = include_str!("rollback.rs");
        let begin = rollback
            .split("pub(crate) fn begin_probation_at(")
            .nth(1)
            .and_then(|s| s.split("\n}\n").next())
            .expect("begin_probation_at");
        assert!(begin.contains("clear_known_bad_at(dir)"));
    }

    #[cfg(unix)]
    #[test]
    fn verify_binary_rejects_mismatched_version() {
        let dir = tempfile::tempdir().expect("tempdir");
        let expected = Version::parse("0.2.167").expect("valid target semver");
        let old = Version::parse("0.2.100").expect("valid old semver");

        // Pack a real .tar.gz containing a stub `freenet` reporting 0.2.100.
        let archive_path = dir.path().join("freenet-replayed.tar.gz");
        {
            let file = File::create(&archive_path).expect("create archive");
            let enc = flate2::write::GzEncoder::new(file, flate2::Compression::default());
            let mut tar = tar::Builder::new(enc);
            let script = b"#!/bin/sh\necho 'Freenet version: 0.2.100 (oldhash)'\necho 'Build timestamp: 2026-01-01T00:00:00Z'\n";
            let mut header = tar::Header::new_gnu();
            header.set_size(script.len() as u64);
            header.set_mode(0o755);
            header.set_cksum();
            tar.append_data(&mut header, "freenet", &script[..])
                .expect("append stub to tar");
            tar.into_inner()
                .expect("finish tar")
                .finish()
                .expect("finish gzip");
        }

        // Targeting 0.2.167 must reject the 0.2.100 binary as a deterministic
        // verification failure before installation.
        let dest_mismatch = dir.path().join("extract-mismatch");
        fs::create_dir_all(&dest_mismatch).expect("mkdir");
        let err = retry_on_etxtbsy(|| {
            extract_binary(&archive_path, &dest_mismatch, "freenet", Some(&expected))
        })
        .expect_err("replayed older binary (0.2.100) must be rejected when targeting 0.2.167");
        assert!(
            is_release_verification_failure(&err),
            "version mismatch must classify as ReleaseVerificationError, got: {err}"
        );

        // Targeting 0.2.100 accepts the matching archive.
        let dest_match = dir.path().join("extract-match");
        fs::create_dir_all(&dest_match).expect("mkdir");
        let extracted =
            retry_on_etxtbsy(|| extract_binary(&archive_path, &dest_match, "freenet", Some(&old)))
                .expect("matching version must succeed");
        assert!(extracted.exists());

        // An archive containing a symlink entry must be rejected before extraction.
        let symlink_archive = dir.path().join("freenet-symlink.tar.gz");
        {
            let file = File::create(&symlink_archive).expect("create symlink archive");
            let enc = flate2::write::GzEncoder::new(file, flate2::Compression::default());
            let mut tar = tar::Builder::new(enc);
            let mut header = tar::Header::new_gnu();
            header.set_entry_type(tar::EntryType::Symlink);
            header.set_size(0);
            header.set_mode(0o777);
            header.set_cksum();
            tar.append_link(&mut header, "freenet", "/bin/true")
                .expect("append symlink");
            tar.into_inner()
                .expect("finish tar")
                .finish()
                .expect("finish gzip");
        }
        let dest_sym = dir.path().join("extract-sym");
        fs::create_dir_all(&dest_sym).expect("mkdir");
        let sym_err = extract_binary(&symlink_archive, &dest_sym, "freenet", Some(&expected))
            .expect_err("symlink entry in release archive must be rejected");
        assert!(
            sym_err.to_string().contains("symlink"),
            "expected symlink rejection, got: {sym_err}"
        );

        // An archive containing a hardlink entry must also be rejected before extraction.
        let hardlink_archive = dir.path().join("freenet-hardlink.tar.gz");
        {
            let file = File::create(&hardlink_archive).expect("create hardlink archive");
            let enc = flate2::write::GzEncoder::new(file, flate2::Compression::default());
            let mut tar = tar::Builder::new(enc);
            let mut header = tar::Header::new_gnu();
            header.set_entry_type(tar::EntryType::Link);
            header.set_size(0);
            header.set_mode(0o755);
            header.set_cksum();
            tar.append_link(&mut header, "freenet", "/etc/passwd")
                .expect("append hardlink");
            tar.into_inner()
                .expect("finish tar")
                .finish()
                .expect("finish gzip");
        }
        let dest_hard = dir.path().join("extract-hardlink");
        fs::create_dir_all(&dest_hard).expect("mkdir");
        let hard_err = extract_binary(&hardlink_archive, &dest_hard, "freenet", Some(&expected))
            .expect_err("hardlink entry in release archive must be rejected");
        assert!(
            hard_err.to_string().contains("hardlink"),
            "expected hardlink rejection, got: {hard_err}"
        );

        // Non-zero exit from --version is rejected, but stays a transient error
        // (not ReleaseVerificationError) so a transient failure does not gate.
        let failing_stub = dir.path().join("freenet-fail");
        fs::write(&failing_stub, "#!/bin/sh\nexit 1\n").expect("write failing stub");
        let fail_err = retry_on_etxtbsy(|| verify_binary(&failing_stub, Some(&expected)))
            .expect_err("non-zero --version exit must be rejected");
        assert!(
            fail_err.to_string().contains("--version check failed"),
            "expected --version failure error, got: {fail_err}"
        );
        assert!(
            !is_release_verification_failure(&fail_err),
            "non-zero --version exit must not permanently gate"
        );

        // fdev path passes expected_version = None and accepts fdev's independent version.
        let fdev_stub = dir.path().join("fdev");
        fs::write(
            &fdev_stub,
            "#!/bin/sh\necho 'Freenet Development Tool 0.3.329'\n",
        )
        .expect("write fdev stub");
        retry_on_etxtbsy(|| verify_binary(&fdev_stub, None))
            .expect("fdev stub must pass with expected_version = None");
    }

    #[cfg(unix)]
    #[test]
    fn ensure_regular_binary_in_root_rejects_symlinks_and_missing() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().expect("tempdir");
        let outside = dir.path().join("outside-bin");
        fs::write(&outside, "#!/bin/sh\nexit 0\n").expect("write outside");

        // Regular bundle layout passes.
        let ok_bundle = dir.path().join("ok.app");
        let ok_macos = ok_bundle.join("Contents/MacOS");
        fs::create_dir_all(&ok_macos).expect("mkdir ok bundle");
        fs::write(ok_macos.join("freenet-bin"), b"binary").expect("write bin");
        let resolved =
            ensure_regular_binary_in_root(&ok_bundle, &["Contents", "MacOS", "freenet-bin"])
                .expect("regular in-bundle binary must pass");
        assert_eq!(resolved, ok_macos.join("freenet-bin"));

        // Missing binary fails as ReleaseVerificationError.
        let missing_bundle = dir.path().join("missing.app");
        fs::create_dir_all(missing_bundle.join("Contents/MacOS")).expect("mkdir");
        let missing_err =
            ensure_regular_binary_in_root(&missing_bundle, &["Contents", "MacOS", "freenet-bin"])
                .expect_err("missing bundle binary must fail");
        assert!(is_release_verification_failure(&missing_err));

        // Symlinked final binary fails as ReleaseVerificationError.
        let sym_bin_bundle = dir.path().join("sym-bin.app");
        fs::create_dir_all(sym_bin_bundle.join("Contents/MacOS")).expect("mkdir");
        symlink(&outside, sym_bin_bundle.join("Contents/MacOS/freenet-bin")).expect("symlink bin");
        let sym_bin_err =
            ensure_regular_binary_in_root(&sym_bin_bundle, &["Contents", "MacOS", "freenet-bin"])
                .expect_err("symlinked bundle binary must fail");
        assert!(is_release_verification_failure(&sym_bin_err));

        // Symlinked intermediate directory fails as ReleaseVerificationError.
        let sym_dir_bundle = dir.path().join("sym-dir.app");
        fs::create_dir_all(sym_dir_bundle.join("Contents")).expect("mkdir");
        let external_dir = dir.path().join("external-macos");
        fs::create_dir_all(&external_dir).expect("mkdir external");
        fs::write(external_dir.join("freenet-bin"), b"binary").expect("write external bin");
        symlink(&external_dir, sym_dir_bundle.join("Contents/MacOS")).expect("symlink dir");
        let sym_dir_err =
            ensure_regular_binary_in_root(&sym_dir_bundle, &["Contents", "MacOS", "freenet-bin"])
                .expect_err("symlinked intermediate directory must fail");
        assert!(is_release_verification_failure(&sym_dir_err));
    }

    #[test]
    fn version_verification_binds_freenet_and_bundle_installs() {
        // Method-bounded structural pins covering the release-tag check, the
        // Linux/Windows binary install path, and the cfg(target_os = "macos")
        // bundle-swap path (not compiled on Linux CI).
        let src = strip_line_comments_for_pin(include_str!("update.rs"));
        let production = src
            .split_once(concat!("#[cfg(test)]\n", "mod tests {"))
            .expect("test module")
            .0;
        let region = |signature: &str, end: &str| -> String {
            let at = production
                .find(signature)
                .unwrap_or_else(|| panic!("missing `{signature}`"));
            let body = &production[at..];
            body[..body
                .find(end)
                .unwrap_or_else(|| panic!("missing end of `{signature}`"))]
                .split_whitespace()
                .collect::<String>()
                .replace(",)", ")")
        };

        let fetch_assets = region("\nasync fn fetch_release_assets(", "\n}\n");
        assert!(
            fetch_assets.contains("validate_release_tag(&release,tag)?;"),
            "fetch_release_assets must verify release.tag_name against the requested tag"
        );

        let download_install = region("\n    async fn download_and_install(", "\n    }\n");
        assert!(
            download_install.contains(
                "extract_binary_from(freenet_archive,&freenet_archive_path,&freenet_extract_dir,\"freenet\",Some(&expected_version))"
            ),
            "download_and_install must pass Some(&expected_version) to extract_binary_from for freenet, \
             extracting the verified copy"
        );
        assert!(
            download_install.contains("if!self.force&&expected_version<=current_ver{"),
            "download_and_install must refuse non-upgrade installs unless --force is set"
        );

        let try_fdev = region("\n    async fn try_update_fdev(", "\n    }\n");
        assert!(
            try_fdev.contains(
                "extract_binary_from(fdev_archive,&archive_path,&extract_dir,\"fdev\",None)"
            ),
            "try_update_fdev must pass None for fdev's independent crate version"
        );

        let bundle_body = region("\n    async fn maybe_perform_bundle_update(", "\n    }\n");
        let regular_pos = bundle_body
            .find("ensure_regular_binary_in_root(&staged_app,&[\"Contents\",\"MacOS\",\"freenet-bin\"])")
            .expect("maybe_perform_bundle_update must validate staged bundle binary path");
        let verify_pos = bundle_body
            .find("verify_binary_version(&staged_bin,Some(expected_version))")
            .expect("maybe_perform_bundle_update must verify staged bundle binary version");
        let spawn_pos = bundle_body
            .find("spawn_detached_updater(")
            .expect("spawn_detached_updater not found in maybe_perform_bundle_update");
        assert!(
            regular_pos < verify_pos && verify_pos < spawn_pos,
            "macOS bundle binary path + version verification must run before spawning the detached updater"
        );
    }

    #[test]
    fn parse_reported_freenet_version_matches_real_freenet_version_output() {
        let pkg_ver = env!("CARGO_PKG_VERSION");
        let expected = Version::parse(pkg_ver).expect("CARGO_PKG_VERSION must be valid semver");
        let real_stdout = crate::format_version_output(
            pkg_ver,
            crate::build_info::GIT_COMMIT,
            crate::build_info::GIT_DIRTY,
            crate::build_info::BUILD_TIMESTAMP,
        );
        verify_version_output(&real_stdout, Some(&expected))
            .expect("verify_version_output must accept real freenet --version output");

        let wrong = Version::new(expected.major, expected.minor, expected.patch + 1);
        let err = verify_version_output(&real_stdout, Some(&wrong))
            .expect_err("real freenet --version output must fail against a different target");
        assert!(is_release_verification_failure(&err));
    }

    #[test]
    fn ensure_regular_binary_in_root_handles_windows_and_non_file_layouts() {
        let dir = tempfile::tempdir().expect("tempdir");
        let exe_path = dir.path().join("freenet.exe");
        fs::write(&exe_path, b"MZ").expect("write stub exe");
        let resolved = ensure_regular_binary_in_root(dir.path(), &["freenet.exe"])
            .expect("regular freenet.exe must pass");
        assert_eq!(resolved, exe_path);

        // A directory disguised as the target binary must be rejected as ReleaseVerificationError.
        let dir_as_bin = dir.path().join("fake-root");
        fs::create_dir_all(dir_as_bin.join("freenet.exe")).expect("mkdir fake exe");
        let err = ensure_regular_binary_in_root(&dir_as_bin, &["freenet.exe"])
            .expect_err("directory in place of binary must fail");
        assert!(is_release_verification_failure(&err));

        #[cfg(not(target_os = "windows"))]
        {
            let zip_path = dir.path().join("freenet.zip");
            fs::write(&zip_path, b"PK\x03\x04").expect("write dummy zip");
            let dest = dir.path().join("zip-out");
            fs::create_dir_all(&dest).expect("mkdir");
            let zip_err = extract_binary(&zip_path, &dest, "freenet", None)
                .expect_err("zip extraction on non-Windows must return an error");
            assert!(
                zip_err
                    .to_string()
                    .contains("Zip extraction is only supported on Windows"),
                "unexpected zip error: {zip_err}"
            );
        }
    }

    /// The macOS DMG-swap path (`maybe_perform_bundle_update`) and the
    /// binary path both authenticate the manifest through
    /// `download_and_verify_checksums`. These cases drive it the way the DMG
    /// path does, against a mock release listing, for the `.sigset` cases.
    #[tokio::test]
    async fn dmg_path_checksum_verification_requires_the_signature_set() {
        let signer = test_signing::TestSigner::new(77);
        let keysets = test_signing::release_only(&signer);
        let manifest = b"abababababababababababababababababababababababababababababababab  Freenet-99.99.99.dmg\n".to_vec();
        let sigset = signer.sign(&manifest);
        let forged = test_signing::TestSigner::new(78).sign(&manifest);
        let legacy = {
            use ed25519_dalek::Signer;
            ed25519_dalek::SigningKey::from_bytes(&[77; 32])
                .sign(&manifest)
                .to_bytes()
                .to_vec()
        };
        let server = httptest::Server::run();
        for (path, body) in [
            ("/SHA256SUMS.txt", manifest.clone()),
            ("/good/SHA256SUMS.txt.sigset", sigset),
            ("/forged/SHA256SUMS.txt.sigset", forged),
            ("/SHA256SUMS.txt.sig", legacy),
        ] {
            server.expect(
                httptest::Expectation::matching(httptest::matchers::request::method_path(
                    "GET", path,
                ))
                .times(0..)
                .respond_with(httptest::responders::status_code(200).body(body)),
            );
        }
        let release = |sig: Option<(&str, &str)>| Release {
            tag_name: "v99.99.99".to_string(),
            assets: std::iter::once(Asset {
                name: MANIFEST_ASSET.to_string(),
                browser_download_url: server.url_str("/SHA256SUMS.txt"),
            })
            .chain(sig.map(|(name, path)| Asset {
                name: name.to_string(),
                browser_download_url: server.url_str(path),
            }))
            .collect(),
        };
        let cmd = UpdateCommand {
            check: false,
            force: false,
            quiet: true,
        };
        let run = |r: Release| {
            let keysets = keysets.clone();
            let cmd = cmd.clone();
            async move {
                TEST_RELEASE_KEYSETS
                    .scope(keysets, async {
                        cmd.download_and_verify_checksums(&r).await
                    })
                    .await
            }
        };

        let ok = match run(release(Some((SIGSET_ASSET, "/good/SHA256SUMS.txt.sigset")))).await {
            Ok(Some(c)) => c,
            Ok(None) => panic!("manifest present"),
            Err(e) => panic!("a valid signature set must authenticate the manifest: {e:#}"),
        };
        assert_eq!(
            ok.get("Freenet-99.99.99.dmg"),
            Some("abababababababababababababababababababababababababababababababab")
        );

        let Err(forged) = run(release(Some((
            SIGSET_ASSET,
            "/forged/SHA256SUMS.txt.sigset",
        ))))
        .await
        else {
            panic!("a signature set from an untrusted key must be refused");
        };
        assert!(is_release_verification_failure(&forged), "{forged:#}");

        for listing in [
            release(Some(("SHA256SUMS.txt.sig", "/SHA256SUMS.txt.sig"))),
            release(None),
        ] {
            let Err(err) = run(listing).await else {
                panic!("a release without the signature set must be refused");
            };
            assert!(
                err.to_string()
                    .contains("Release is missing SHA256SUMS.txt.sigset"),
                "{err:#}"
            );
            assert!(!is_release_verification_failure(&err), "{err:#}");
        }
    }

    #[test]
    fn dmg_bundle_update_authenticates_before_downloading_the_dmg() {
        let src = include_str!("update.rs");
        let prod = src
            .split_once(concat!("#[cfg(test)]\n", "mod tests {"))
            .expect("test module marker")
            .0;
        let start = prod
            .find("    async fn maybe_perform_bundle_update(")
            .expect("maybe_perform_bundle_update signature");
        let body = &prod[start..];
        let body = &body[..body.find("\n    }\n").expect("end of function")];
        let verify = body
            .find("\n        let checksums = self.download_and_verify_checksums(release).await?;")
            .expect("the DMG path must authenticate the manifest at statement position");
        let fetch = body
            .find("&dmg_asset.browser_download_url")
            .expect("the DMG download");
        assert!(
            verify < fetch,
            "the manifest must be authenticated before the DMG is downloaded"
        );
    }

    #[tokio::test]
    async fn download_and_install_binds_target_version_from_release_tag() {
        let meter = staged::ByteMeter::new(1024 * 1024);
        let cmd = UpdateCommand {
            check: false,
            force: false,
            quiet: true,
        };

        // Equal and lower release tags must fail closed at the non-upgrade guard
        // before any asset lookup.
        for tag in ["v0.2.167", "v0.2.100"] {
            let release = Release {
                tag_name: tag.to_string(),
                assets: Vec::new(),
            };
            let err = cmd
                .download_and_install(&release, "0.2.167", &meter)
                .await
                .expect_err("equal or lower tag must be refused");
            assert!(
                err.to_string().contains("Refusing non-upgrade install"),
                "expected non-upgrade refusal for {tag}, got: {err:#}"
            );
            assert!(is_release_verification_failure(&err));
        }

        // A higher release tag must pass the non-upgrade guard and proceed to
        // asset lookup. If `expected_version` were mistakenly parsed from
        // `current_version` instead of `release.tag_name`, this would trip the
        // non-upgrade guard instead of reaching asset lookup.
        let higher_release = Release {
            tag_name: "v0.2.168".to_string(),
            assets: Vec::new(),
        };
        let higher_err = cmd
            .download_and_install(&higher_release, "0.2.167", &meter)
            .await
            .expect_err("empty asset list must fail after non-upgrade guard");
        assert!(
            !higher_err
                .to_string()
                .contains("Refusing non-upgrade install"),
            "higher target tag must pass non-upgrade guard, got: {higher_err:#}"
        );
        assert!(
            higher_err.to_string().contains("No binary available"),
            "expected asset lookup error after guard, got: {higher_err:#}"
        );

        // With --force, even a lower target tag bypasses the non-upgrade guard.
        let forced = UpdateCommand {
            check: false,
            force: true,
            quiet: true,
        };
        let lower_release = Release {
            tag_name: "v0.2.100".to_string(),
            assets: Vec::new(),
        };
        let forced_err = forced
            .download_and_install(&lower_release, "0.2.167", &meter)
            .await
            .expect_err("empty asset list must fail after --force bypass");
        assert!(
            forced_err.to_string().contains("No binary available"),
            "expected asset lookup error under --force, got: {forced_err:#}"
        );

        // End-to-end mock-release test on Unix: first verify that omitting
        // SHA256SUMS.txt.sigset fails closed (also when only the legacy
        // Ed25519 `.sig` is published), then sign SHA256SUMS.txt with a
        // throwaway hybrid key set (scoped via TEST_RELEASE_KEYSETS) and serve
        // a real tarball whose binary reports `0.2.167` under tag `v99.99.99`.
        // Confirms `download_and_install` requires a valid signature and passes
        // `Some(&expected_version)` from `release.tag_name` all the way into
        // `extract_binary`/`verify_binary`.
        #[cfg(unix)]
        {
            use sha2::Digest;

            let dir = tempfile::tempdir().expect("tempdir");
            let archive_path = dir.path().join("freenet.tar.gz");
            {
                let file = File::create(&archive_path).expect("create tarball");
                let enc = flate2::write::GzEncoder::new(file, flate2::Compression::default());
                let mut tar = tar::Builder::new(enc);
                let script = b"#!/bin/sh\necho 'Freenet version: 0.2.167 (oldhash)'\necho 'Build timestamp: 2026-01-01T00:00:00Z'\n";
                let mut hdr = tar::Header::new_gnu();
                hdr.set_size(script.len() as u64);
                hdr.set_mode(0o755);
                hdr.set_cksum();
                tar.append_data(&mut hdr, "freenet", &script[..])
                    .expect("append stub");
                tar.into_inner()
                    .expect("finish tar")
                    .finish()
                    .expect("finish gzip");
            }
            let archive_bytes = fs::read(&archive_path).expect("read tarball");
            let digest = hex::encode(sha2::Sha256::digest(&archive_bytes));
            let asset_name = staged::freenet_asset_name();
            let sums_body = format!("{digest}  {asset_name}\n");
            let signer = test_signing::TestSigner::new(99);
            let keysets = test_signing::release_only(&signer);
            let sig_bytes = signer.sign(sums_body.as_bytes());
            let legacy_sig = {
                use ed25519_dalek::Signer;
                ed25519_dalek::SigningKey::from_bytes(&[99; 32])
                    .sign(sums_body.as_bytes())
                    .to_bytes()
            };

            let server = httptest::Server::run();
            server.expect(
                httptest::Expectation::matching(httptest::matchers::request::method_path(
                    "GET",
                    "/SHA256SUMS.txt",
                ))
                .times(1..)
                .respond_with(httptest::responders::status_code(200).body(sums_body)),
            );
            server.expect(
                httptest::Expectation::matching(httptest::matchers::request::method_path(
                    "GET",
                    "/SHA256SUMS.txt.sigset",
                ))
                .times(1..)
                .respond_with(httptest::responders::status_code(200).body(sig_bytes.clone())),
            );
            server.expect(
                httptest::Expectation::matching(httptest::matchers::request::method_path(
                    "GET",
                    "/SHA256SUMS.txt.sig",
                ))
                .times(0..)
                .respond_with(httptest::responders::status_code(200).body(legacy_sig.to_vec())),
            );
            server.expect(
                httptest::Expectation::matching(httptest::matchers::request::method_path(
                    "GET",
                    "/freenet.tar.gz",
                ))
                .times(1..)
                .respond_with(httptest::responders::status_code(200).body(archive_bytes)),
            );

            let unsigned_release = Release {
                tag_name: "v99.99.99".to_string(),
                assets: vec![
                    Asset {
                        name: "SHA256SUMS.txt".to_string(),
                        browser_download_url: server.url_str("/SHA256SUMS.txt"),
                    },
                    Asset {
                        name: asset_name.clone(),
                        browser_download_url: server.url_str("/freenet.tar.gz"),
                    },
                ],
            };
            let missing_sig_err = TEST_RELEASE_KEYSETS
                .scope(keysets.clone(), async {
                    cmd.download_and_install(&unsigned_release, "0.2.167", &meter)
                        .await
                })
                .await
                .expect_err("release omitting SHA256SUMS.txt.sigset must fail closed");
            assert!(
                missing_sig_err
                    .to_string()
                    .contains("Release is missing SHA256SUMS.txt.sigset"),
                "expected missing-signature refusal, got: {missing_sig_err:#}"
            );
            assert!(
                !is_release_verification_failure(&missing_sig_err),
                "missing signature must stay a transient error (CoolDown), not a permanent gate"
            );

            // A release that publishes only the legacy Ed25519 `.sig` (what
            // every release before #6564 did) is refused the same way.
            let legacy_only_release = Release {
                tag_name: "v99.99.99".to_string(),
                assets: vec![
                    Asset {
                        name: "SHA256SUMS.txt".to_string(),
                        browser_download_url: server.url_str("/SHA256SUMS.txt"),
                    },
                    Asset {
                        name: "SHA256SUMS.txt.sig".to_string(),
                        browser_download_url: server.url_str("/SHA256SUMS.txt.sig"),
                    },
                    Asset {
                        name: asset_name.clone(),
                        browser_download_url: server.url_str("/freenet.tar.gz"),
                    },
                ],
            };
            let legacy_err = TEST_RELEASE_KEYSETS
                .scope(keysets.clone(), async {
                    cmd.download_and_install(&legacy_only_release, "0.2.167", &meter)
                        .await
                })
                .await
                .expect_err("an Ed25519-only release must fail closed");
            assert!(
                legacy_err
                    .to_string()
                    .contains("Release is missing SHA256SUMS.txt.sigset"),
                "expected missing-signature-set refusal, got: {legacy_err:#}"
            );

            let mock_release = Release {
                tag_name: "v99.99.99".to_string(),
                assets: vec![
                    Asset {
                        name: "SHA256SUMS.txt".to_string(),
                        browser_download_url: server.url_str("/SHA256SUMS.txt"),
                    },
                    Asset {
                        name: "SHA256SUMS.txt.sigset".to_string(),
                        browser_download_url: server.url_str("/SHA256SUMS.txt.sigset"),
                    },
                    Asset {
                        name: asset_name,
                        browser_download_url: server.url_str("/freenet.tar.gz"),
                    },
                ],
            };

            // Outside TEST_RELEASE_KEYSETS.scope, verification falls back to
            // the baked-in key sets and rejects the throwaway-key signature as
            // a deterministic ReleaseVerificationError.
            let wrong_key_err = cmd
                .download_and_install(&mock_release, "0.2.167", &meter)
                .await
                .expect_err("signature by an untrusted key must fail closed outside test scope");
            assert!(
                wrong_key_err
                    .to_string()
                    .contains("Release signature verification failed"),
                "expected untrusted-key signature refusal, got: {wrong_key_err:#}"
            );
            assert!(
                is_release_verification_failure(&wrong_key_err),
                "invalid signature must be classified as ReleaseVerificationError"
            );

            let mut tries = 0;
            let err = TEST_RELEASE_KEYSETS
                .scope(keysets, async {
                    loop {
                        let res = cmd
                            .download_and_install(&mock_release, "0.2.167", &meter)
                            .await;
                        match res {
                            Err(e)
                                if tries < 50
                                    && e.chain().any(|cause| {
                                        cause
                                            .downcast_ref::<io::Error>()
                                            .and_then(|io_err| io_err.raw_os_error())
                                            == Some(libc::ETXTBSY)
                                    }) =>
                            {
                                tries += 1;
                                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                            }
                            Err(e) => break e,
                            Ok(outcome) => panic!(
                                "binary reporting 0.2.167 under tag v99.99.99 must be rejected, got {outcome:?}"
                            ),
                        }
                    }
                })
                .await;
            assert!(
                err.to_string()
                    .contains("Downloaded binary version mismatch: expected 99.99.99, got 0.2.167"),
                "expected tag-bound version mismatch error, got: {err:#}"
            );
            assert!(is_release_verification_failure(&err));
        }
    }

    #[cfg(unix)]
    #[test]
    fn replace_binary_unix_replaces_directly_without_backup_or_temp_leftovers() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("freenet");
        let src = dir.path().join("freenet-new");
        let stale_tmp = dir.path().join(".freenet.new.999999.0.tmp");
        fs::write(&dest, b"old-binary").unwrap();
        fs::write(&src, b"new-binary").unwrap();
        fs::write(&stale_tmp, b"orphaned-staging").unwrap();
        let two_hours_ago = filetime::FileTime::from_unix_time(1_700_000_000, 0);
        filetime::set_file_mtime(&stale_tmp, two_hours_ago).unwrap();

        replace_binary(&src, &dest).unwrap();

        assert_eq!(fs::read(&dest).unwrap(), b"new-binary");
        let mode = fs::metadata(&dest).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o755, "replaced binary must be executable (0o755)");
        assert!(
            !binary_backup_path(&dest).exists(),
            "Unix replace_binary must rename directly without creating .old"
        );
        assert!(
            !stale_tmp.exists(),
            "stale staging temp from a prior killed update should be swept"
        );
        let leftovers: Vec<_> = fs::read_dir(dir.path())
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|name| name.contains(".tmp") || name.contains(".old"))
            .collect();
        assert!(
            leftovers.is_empty(),
            "no staging or backup files should remain: {leftovers:?}"
        );

        // Fresh install when dest does not exist yet.
        let fresh_dest = dir.path().join("freenet-fresh");
        replace_binary(&src, &fresh_dest).unwrap();
        assert_eq!(fs::read(&fresh_dest).unwrap(), b"new-binary");
    }

    #[cfg(unix)]
    #[test]
    fn replace_binary_unix_failure_paths_preserve_dest_and_clean_staging_temp() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("freenet");
        fs::write(&dest, b"original-binary").unwrap();

        // 1. Missing source binary fails in stage_binary_to_temp without
        //    touching dest or leaving staging temps.
        let missing_src = dir.path().join("does-not-exist");
        let err = replace_binary(&missing_src, &dest).expect_err("missing source must fail");
        assert!(err.to_string().contains("Failed to open new binary"));
        assert_eq!(fs::read(&dest).unwrap(), b"original-binary");

        // 2. Rename failure (renaming a file over a directory fails with EISDIR
        //    on Unix) cleans up the staged temp file and leaves the target intact.
        let src = dir.path().join("freenet-new");
        fs::write(&src, b"new-binary").unwrap();
        let dest_dir = dir.path().join("freenet-dir-target");
        fs::create_dir(&dest_dir).unwrap();
        let rename_err =
            replace_binary(&src, &dest_dir).expect_err("renaming file over directory must fail");
        assert!(
            rename_err
                .to_string()
                .contains("Failed to install new binary")
        );
        assert!(dest_dir.is_dir(), "target directory must remain intact");

        let staging_leftovers: Vec<_> = fs::read_dir(dir.path())
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|name| name.contains(".tmp"))
            .collect();
        assert!(
            staging_leftovers.is_empty(),
            "failed Unix replace_binary must not leak staging temps: {staging_leftovers:?}"
        );
    }

    #[test]
    fn sweep_stale_staging_temps_preserves_fresh_boundary_and_own_pid_files() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("freenet");
        let now_secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let max_age_secs = STALE_STAGING_TEMP_MAX_AGE.as_secs() as i64;

        let other_pid = std::process::id().wrapping_add(10_000);
        let old_other = dir.path().join(format!(".freenet.new.{other_pid}.0.tmp"));
        let fresh_other = dir.path().join(format!(".freenet.new.{other_pid}.1.tmp"));
        let under_threshold = dir.path().join(format!(".freenet.new.{other_pid}.2.tmp"));
        let old_own_pid = dir
            .path()
            .join(format!(".freenet.new.{}.999.tmp", std::process::id()));

        for p in [&old_other, &fresh_other, &under_threshold, &old_own_pid] {
            fs::write(p, b"staged").unwrap();
        }
        // Strictly older than STALE_STAGING_TEMP_MAX_AGE -> swept.
        filetime::set_file_mtime(
            &old_other,
            filetime::FileTime::from_unix_time(now_secs - max_age_secs - 120, 0),
        )
        .unwrap();
        // Just under STALE_STAGING_TEMP_MAX_AGE -> preserved.
        filetime::set_file_mtime(
            &under_threshold,
            filetime::FileTime::from_unix_time(now_secs - max_age_secs + 120, 0),
        )
        .unwrap();
        // Own PID even when ancient -> preserved.
        filetime::set_file_mtime(
            &old_own_pid,
            filetime::FileTime::from_unix_time(now_secs - max_age_secs - 7200, 0),
        )
        .unwrap();

        sweep_stale_staging_temps(dir.path(), &dest);

        assert!(!old_other.exists(), "old other-PID temp must be swept");
        assert!(fresh_other.exists(), "fresh other-PID temp must be kept");
        assert!(
            under_threshold.exists(),
            "temp under STALE_STAGING_TEMP_MAX_AGE must be kept"
        );
        assert!(
            old_own_pid.exists(),
            "temp matching current PID prefix must be skipped"
        );
    }

    #[test]
    fn replace_binary_two_step_uses_unique_backup_when_old_is_locked() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("freenet.exe");
        let src_v2 = dir.path().join("new-v2.exe");
        let src_v3 = dir.path().join("new-v3.exe");
        let primary_old = binary_backup_path(&dest);
        let stale_other = dir.path().join("freenet.old.999");

        fs::write(&dest, b"v1").unwrap();
        fs::write(&src_v2, b"v2").unwrap();
        fs::write(&src_v3, b"v3").unwrap();
        fs::write(&primary_old, b"locked-v0").unwrap();
        fs::write(&stale_other, b"stale-removable").unwrap();

        // Simulate Windows ERROR_ACCESS_DENIED when removing primary_old.
        let locked_primary = primary_old.clone();
        let backup_v1 = replace_binary_two_step(&src_v2, &dest, 4242, |path| {
            if path == locked_primary {
                Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "locked by running wrapper",
                ))
            } else {
                fs::remove_file(path)
            }
        })
        .expect("locked freenet.old must not block binary replacement");

        assert_eq!(fs::read(&dest).unwrap(), b"v2");
        assert_eq!(
            backup_v1,
            dir.path().join("freenet.old.4242"),
            "must fall back to a unique PID-qualified backup path"
        );
        assert!(
            primary_old.exists(),
            "locked primary backup remains untouched"
        );
        assert!(
            !stale_other.exists(),
            "unlocked stale backups should be cleaned up after swap succeeds"
        );
        assert!(
            !backup_v1.exists(),
            "unlocked rotated backup should be removed after swap"
        );

        // Second swap where BOTH primary_old AND freenet.old.4242 are locked.
        fs::write(&backup_v1, b"locked-v1").unwrap();
        let locked_second = backup_v1.clone();
        let backup_v2 = replace_binary_two_step(&src_v3, &dest, 4242, |path| {
            if path == locked_primary || path == locked_second {
                Err(io::Error::new(io::ErrorKind::PermissionDenied, "locked"))
            } else {
                fs::remove_file(path)
            }
        })
        .expect("locked primary and pid backup must allocate next sequence");

        assert_eq!(fs::read(&dest).unwrap(), b"v3");
        assert_eq!(backup_v2, dir.path().join("freenet.old.4242.1"));
    }

    #[test]
    fn replace_binary_two_step_rolls_back_and_preserves_backups_on_failure() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("freenet.exe");
        let src = dir.path().join("new.exe");
        let stale_backup = dir.path().join("freenet.old.888");
        fs::write(&dest, b"original-v1").unwrap();
        fs::write(&src, b"candidate-v2").unwrap();
        fs::write(&stale_backup, b"older-v0").unwrap();

        // Fail the second rename (temp -> dest) after dest -> backup succeeded.
        let dest_clone = dest.clone();
        let err = replace_binary_two_step_with_rename(
            &src,
            &dest,
            4242,
            |p| fs::remove_file(p),
            |from, to| {
                if to == dest_clone {
                    Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "AV lock on second rename",
                    ))
                } else {
                    fs::rename(from, to)
                }
            },
        )
        .expect_err("second rename failure must propagate");
        assert!(err.to_string().contains("Failed to install new binary"));
        assert_eq!(
            fs::read(&dest).unwrap(),
            b"original-v1",
            "original binary must be restored on second-rename failure"
        );
        assert!(
            stale_backup.exists(),
            "stale backups must NOT be deleted when replacement fails"
        );

        // When dest is missing and only a backup survives, a failing retry must
        // keep that surviving backup intact.
        fs::remove_file(&dest).unwrap();
        let surviving = binary_backup_path(&dest);
        fs::write(&surviving, b"last-good-copy").unwrap();
        let err2 = replace_binary_two_step_with_rename(
            &src,
            &dest,
            4242,
            |p| fs::remove_file(p),
            |_from, _to| {
                Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "still locked",
                ))
            },
        )
        .expect_err("failed retry must error");
        assert!(err2.to_string().contains("Failed to install new binary"));
        assert_eq!(
            fs::read(&surviving).unwrap(),
            b"last-good-copy",
            "failed retry when dest is absent must not delete surviving backup"
        );

        // Fresh install succeeds even when a locked primary .old exists.
        let locked_old = surviving.clone();
        replace_binary_two_step(&src, &dest, 4242, |p| {
            if p == locked_old {
                Err(io::Error::new(io::ErrorKind::PermissionDenied, "locked"))
            } else {
                fs::remove_file(p)
            }
        })
        .expect("fresh install with locked .old must succeed");
        assert_eq!(fs::read(&dest).unwrap(), b"candidate-v2");
        assert!(locked_old.exists());
    }

    #[test]
    fn find_binary_backup_candidates_orders_by_mtime_then_rotation_and_rejects_malformed() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("freenet.exe");
        let primary = binary_backup_path(&dest);
        let rotated_older = dir.path().join("freenet.old.777");
        let rotated_multi = dir.path().join("freenet.old.777.1");
        let unrelated_notes = dir.path().join("freenet.old.bak");
        let unrelated_other = dir.path().join("other.old");
        let malformed_dot = dir.path().join("freenet.old.");
        let malformed_double = dir.path().join("freenet.old..1");
        let malformed_trail = dir.path().join("freenet.old.1.");
        let subdir = dir.path().join("freenet.old.999");

        fs::write(&primary, b"v3-newer-primary").unwrap();
        fs::write(&rotated_older, b"v1-stale-rotated").unwrap();
        fs::write(&rotated_multi, b"v2-rotated").unwrap();
        fs::write(&unrelated_notes, b"notes").unwrap();
        fs::write(&unrelated_other, b"other").unwrap();
        fs::write(&malformed_dot, b"bad").unwrap();
        fs::write(&malformed_double, b"bad").unwrap();
        fs::write(&malformed_trail, b"bad").unwrap();
        fs::create_dir(&subdir).unwrap();

        filetime::set_file_mtime(&rotated_older, filetime::FileTime::from_unix_time(1000, 0))
            .unwrap();
        filetime::set_file_mtime(&rotated_multi, filetime::FileTime::from_unix_time(2000, 0))
            .unwrap();
        filetime::set_file_mtime(&primary, filetime::FileTime::from_unix_time(3000, 0)).unwrap();

        assert!(is_binary_backup_file(&dest, &primary));
        assert!(is_binary_backup_file(&dest, &rotated_older));
        assert!(is_binary_backup_file(&dest, &rotated_multi));
        assert!(!is_binary_backup_file(&dest, &unrelated_notes));
        assert!(!is_binary_backup_file(&dest, &unrelated_other));
        assert!(!is_binary_backup_file(&dest, &malformed_dot));
        assert!(!is_binary_backup_file(&dest, &malformed_double));
        assert!(!is_binary_backup_file(&dest, &malformed_trail));
        assert!(!is_binary_backup_file(&dest, &dest));

        // Newer primary beats stale rotated backups; subdirectory is ignored.
        let candidates = find_binary_backup_candidates(&dest);
        assert_eq!(
            candidates,
            vec![
                primary.clone(),
                rotated_multi.clone(),
                rotated_older.clone()
            ]
        );

        // On equal mtime, rotated takes precedence over primary.
        filetime::set_file_mtime(&primary, filetime::FileTime::from_unix_time(2000, 0)).unwrap();
        let tied = find_binary_backup_candidates(&dest);
        assert_eq!(tied, vec![rotated_multi, primary, rotated_older]);
    }

    #[test]
    fn validate_release_asset_urls_allows_only_github_https_hosts() {
        let make_release = |url: &str| Release {
            tag_name: "v0.2.170".to_string(),
            assets: vec![Asset {
                name: "freenet.tar.gz".to_string(),
                browser_download_url: url.to_string(),
            }],
        };

        for good in [
            "https://github.com/freenet/freenet-core/releases/download/v0.2.170/freenet.tar.gz",
            "https://objects.githubusercontent.com/github-production-release-asset/1234",
            "https://release-assets.githubusercontent.com/github-production-release-asset/1234",
            "https://codeload.github.com/freenet/freenet-core/tar.gz/v0.2.170",
        ] {
            validate_release_asset_urls(&make_release(good))
                .unwrap_or_else(|e| panic!("expected allowed URL `{good}`, got: {e:#}"));
        }

        for bad in [
            "http://github.com/freenet/freenet-core/releases/download/v0.2.170/freenet.tar.gz",
            "https://127.0.0.1:7509/api",
            "https://169.254.169.254/latest/meta-data/",
            "https://evilgithub.com/freenet.tar.gz",
            "https://github.com.evil.example/freenet.tar.gz",
            "https://user:pass@github.com/freenet/freenet-core/releases/download/v0.2.170/freenet.tar.gz",
            "file:///etc/passwd",
        ] {
            assert!(
                validate_release_asset_urls(&make_release(bad)).is_err(),
                "expected rejected URL `{bad}`"
            );
        }
    }

    #[tokio::test]
    async fn release_api_response_readers_bound_size_and_sanitize_errors() {
        use httptest::{Expectation, Server, matchers::*, responders::*};

        let server = Server::run();
        let hostile_error = format!(
            "\x1b[31mProxy Block\x1b[0m\u{202e}\n{}\n",
            "A".repeat(MAX_API_ERROR_BODY_BYTES + 4096)
        );
        server.expect(
            Expectation::matching(request::method_path("GET", "/err"))
                .respond_with(status_code(502).body(hostile_error)),
        );
        let err_resp = fetch_release_assets_response(&server.url_str("/err"))
            .await
            .unwrap();
        let shown = read_sanitized_api_error_body(err_resp).await;
        assert!(!shown.contains('\x1b'), "ANSI escape kept: {shown:?}");
        assert!(!shown.contains('\u{202e}'), "bidi override kept: {shown:?}");
        assert!(!shown.contains('\n'), "newline kept: {shown:?}");
        assert!(
            shown.ends_with('…'),
            "oversized error body should be truncated: {shown:?}"
        );
        assert!(
            shown.chars().count() <= 501,
            "len={}",
            shown.chars().count()
        );

        let huge_json = vec![b'x'; MAX_RELEASE_JSON_BYTES + 1];
        server.expect(
            Expectation::matching(request::method_path("GET", "/huge"))
                .respond_with(status_code(200).body(huge_json)),
        );
        let huge_resp = fetch_release_assets_response(&server.url_str("/huge"))
            .await
            .unwrap();
        let err = read_capped_release_json(huge_resp)
            .await
            .expect_err("oversized release metadata must be rejected");
        assert!(
            format!("{err:#}").contains("exceeding") || format!("{err:#}").contains("exceeds"),
            "unexpected error: {err:#}"
        );
    }

    #[tokio::test]
    async fn read_capped_release_json_enforces_streaming_cap_without_content_length() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        async fn spawn_chunked_json_server(
            chunks: &'static [&'static [u8]],
        ) -> (u16, tokio::task::JoinHandle<()>) {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let handle = tokio::spawn(async move {
                if let Ok((mut tcp, _)) = listener.accept().await {
                    let mut req = Vec::with_capacity(512);
                    let mut buf = [0u8; 1024];
                    while !req.windows(4).any(|w| w == b"\r\n\r\n") && req.len() < 8192 {
                        match tcp.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => req.extend_from_slice(&buf[..n]),
                        }
                    }
                    let hdr = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
                    tcp.write_all(hdr.as_bytes()).await.ok();
                    for chunk in chunks {
                        let ch = format!("{:x}\r\n", chunk.len());
                        tcp.write_all(ch.as_bytes()).await.ok();
                        tcp.write_all(chunk).await.ok();
                        tcp.write_all(b"\r\n").await.ok();
                    }
                    tcp.write_all(b"0\r\n\r\n").await.ok();
                    tcp.shutdown().await.ok();
                }
            });
            (port, handle)
        }

        let max_bytes = 16usize;

        // Exact boundary (10 + 6 == 16) with no Content-Length succeeds.
        let (ok_port, ok_srv) = spawn_chunked_json_server(&[b"0123456789", b"abcdef"]).await;
        let ok_resp = fetch_release_assets_response(&format!("http://127.0.0.1:{ok_port}/ok"))
            .await
            .unwrap();
        assert_eq!(ok_resp.content_length(), None);
        let body = read_capped_release_json_with_cap(ok_resp, max_bytes)
            .await
            .expect("chunked body == max_bytes must succeed");
        ok_srv.await.unwrap();
        assert_eq!(body, b"0123456789abcdef");

        // Over boundary (10 + 7 == 17) with no Content-Length hits the streaming branch.
        let (over_port, over_srv) = spawn_chunked_json_server(&[b"0123456789", b"abcdefg"]).await;
        let over_resp =
            fetch_release_assets_response(&format!("http://127.0.0.1:{over_port}/over"))
                .await
                .unwrap();
        assert_eq!(over_resp.content_length(), None);
        let err = read_capped_release_json_with_cap(over_resp, max_bytes)
            .await
            .expect_err("chunked body > max_bytes must fail");
        assert!(
            format!("{err:#}").contains("exceeds"),
            "expected streaming cap error, got: {err:#}"
        );
        over_srv.await.unwrap();
    }

    #[tokio::test]
    async fn download_file_rejects_archive_exceeding_max_cap() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            if let Ok((mut tcp, _)) = listener.accept().await {
                let mut req = Vec::with_capacity(512);
                let mut buf = [0u8; 1024];
                while !req.windows(4).any(|w| w == b"\r\n\r\n") && req.len() < 8192 {
                    match tcp.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => req.extend_from_slice(&buf[..n]),
                    }
                }
                let hdr = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    MAX_ARCHIVE_BYTES + 1
                );
                tcp.write_all(hdr.as_bytes()).await.ok();
            }
        });

        let tmp = tempfile::tempdir().unwrap();
        let dest = tmp.path().join("huge.tar.gz");
        let meter = ByteMeter::unlimited();
        let err = download_file(
            &format!("http://127.0.0.1:{port}/huge"),
            &dest,
            true,
            &meter,
        )
        .await
        .expect_err("archive over MAX_ARCHIVE_BYTES must be rejected");
        assert!(
            format!("{err:#}").contains("exceeding"),
            "unexpected error: {err:#}"
        );
        assert!(!dest.exists(), "rejected archive must not create temp file");
    }

    #[tokio::test]
    async fn download_file_counted_enforces_streaming_cap_without_content_length() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        async fn spawn_chunked_server(
            chunks: &'static [&'static [u8]],
        ) -> (u16, tokio::task::JoinHandle<()>) {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let handle = tokio::spawn(async move {
                if let Ok((mut tcp, _)) = listener.accept().await {
                    let mut req = Vec::with_capacity(512);
                    let mut buf = [0u8; 1024];
                    while !req.windows(4).any(|w| w == b"\r\n\r\n") && req.len() < 8192 {
                        match tcp.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => req.extend_from_slice(&buf[..n]),
                        }
                    }
                    let hdr = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
                    tcp.write_all(hdr.as_bytes()).await.ok();
                    for chunk in chunks {
                        let ch = format!("{:x}\r\n", chunk.len());
                        tcp.write_all(ch.as_bytes()).await.ok();
                        tcp.write_all(chunk).await.ok();
                        tcp.write_all(b"\r\n").await.ok();
                    }
                    tcp.write_all(b"0\r\n\r\n").await.ok();
                    tcp.shutdown().await.ok();
                }
            });
            (port, handle)
        }

        let tmp = tempfile::tempdir().unwrap();
        let meter = ByteMeter::unlimited();
        let max_bytes: u64 = 16;

        // Exact boundary: 10 + 6 == 16 bytes with no Content-Length must succeed.
        let ok_dest = tmp.path().join("exact.tar.gz");
        let (ok_port, ok_srv) = spawn_chunked_server(&[b"0123456789", b"abcdef"]).await;
        download_file_counted(
            &format!("http://127.0.0.1:{ok_port}/exact"),
            &ok_dest,
            true,
            &meter,
            max_bytes,
        )
        .await
        .expect("streamed body == max_bytes must succeed");
        ok_srv.await.unwrap();
        assert_eq!(fs::read(&ok_dest).unwrap(), b"0123456789abcdef");

        // Over boundary: 10 + 7 == 17 bytes with no Content-Length must fail.
        let over_dest = tmp.path().join("over.tar.gz");
        let (over_port, over_srv) = spawn_chunked_server(&[b"0123456789", b"abcdefg"]).await;
        let err = download_file_counted(
            &format!("http://127.0.0.1:{over_port}/over"),
            &over_dest,
            true,
            &meter,
            max_bytes,
        )
        .await
        .expect_err("streamed body > max_bytes must fail");
        over_srv.await.unwrap();
        assert!(
            format!("{err:#}").contains("exceeds"),
            "unexpected error: {err:#}"
        );
    }
}
