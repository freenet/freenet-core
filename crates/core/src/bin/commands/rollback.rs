//! Crash-loop auto-rollback for the Freenet auto-updater (#4073).
//!
//! Brick-safety: when a node auto-updates to a release that then crash-loops on
//! startup, this module reverts the node to the immediately-previous,
//! known-good binary and records the bad version locally so it is NOT
//! auto-re-applied. Without it, a bad release that wedges at boot leaves the
//! node down until an operator intervenes (systemd `StartLimitBurst` /
//! `StartLimitAction=none` stops the unit, the run-wrapper gives up after its
//! consecutive-failure cap).
//!
//! ## What counts as a crash (coverage)
//!
//! A "crash" for rollback purposes is ANY non-graceful stop of the
//! probationary version — not just the network-listener watchdog exits
//! (42/45). It covers:
//!   * panics (exit 101 with the default unwinding runtime, SIGABRT/134 under
//!     `panic=abort`),
//!   * early-startup failures (exit 1 from config / `node.build()` / a
//!     non-listener task dying before the watchdog arms),
//!   * signal deaths — SIGSEGV (139), SIGKILL / OOM-kill (137), SIGABRT (134),
//!     which systemd surfaces as numeric codes or signal *names*
//!     (`SEGV`/`KILL`/`ABRT`), both of which classify as a crash,
//!   * the fast-crash watchdog exit 45 (sub-60s fatal listener exit, #4551).
//!
//! DEPLOY WATCH (accepted tradeoff): an OOM-kill (SIGKILL/137) of the
//! probationary version during the probation window counts toward rollback.
//! This is intentional — a real memory-regression OOM is exactly the kind of
//! bad release we want to roll back. But production peers are capped by the
//! unit's `MemoryMax` (3/4 of RAM between 2 and 4 GiB, see
//! `service::linux::unit_memory_max`; 2 GiB on units written before that), so
//! a legitimately memory-heavy-but-fine release could be OOM-killed on a
//! capped peer and rolled back. After deploying a release that changes the memory
//! profile, watch the capped peers for rollback churn
//! and bump the cap (or fix the regression) rather than letting good releases
//! bounce. The probation window is short (until first 60s-healthy boot), so a
//! release that survives its first minute on a capped peer is not affected.
//!
//! It deliberately does NOT count as a crash:
//!   * exit 0 (graceful shutdown), 43 (another instance already running),
//!   * exit 46 (`EXIT_CODE_UPDATE_TASK_ENDED`): the update-check task
//!     panicked (#5974). A panic there can be caused by the environment, such
//!     as a malformed GitHub response or a corrupt state file read before the
//!     startup jitter. It then recurs on every start whatever the release, so
//!     counting it would roll back and pin a good release on every node that
//!     sees that environment. Every supervisor still restarts the node with
//!     its usual backoff. The systemd unit, the macOS wrapper script, the nix
//!     wrapper and (unless auto-update is disabled there) the Docker wrapper
//!     also run `freenet update` after every 46, so a release that fixes the
//!     panic installs. The in-process wrapper (Windows, the macOS app) runs it
//!     only during probation or at 3, 6, 12, 24 and 48 consecutive failures.
//!     The cost: a release whose OWN update code panics is not rolled back by
//!     this mechanism. With no newer release to install, the in-process
//!     wrapper restarts it about 50 times with backoff (roughly 4 hours) and
//!     then gives up, where exit 1 would have rolled it back (if the crashes
//!     fell inside probation). A panic that comes only after 300 s or more of
//!     runtime resets the wrapper's failure count on every run, so it never
//!     gives up and runs `freenet update` for a 46 only during probation. See
//!     `commands::auto_update::EXIT_CODE_UPDATE_TASK_ENDED`.
//!   * exit 42. Under a systemd unit or the macOS launchd CLI wrapper (both set
//!     [`SYSTEMD_FAST_CRASH_ENV_VAR`]) a real sub-60s crash uses 45, so a 42 is
//!     the node *voluntarily* stepping forward to a newer release: counting it
//!     would cause a spurious backward rollback during a release+hotfix cascade.
//!     Under the in-process DMG/Windows run-wrapper (no fast-crash marker) the
//!     node emits 42 for *both* a fatal-listener boot-wedge and a voluntary
//!     update, so 42 is irreducibly ambiguous there; we treat it as NOT-a-crash
//!     to avoid the spurious rollback, accepting that a fatal-listener
//!     boot-wedge under the in-process wrapper is bounded by the wrapper's own
//!     consecutive-failure cap rather than auto-rolled-back (unchanged from
//!     pre-#4073). Panics / signals / early errors under those wrappers DO roll
//!     back, since they use unambiguous crash codes.
//!
//! Every supervisor that runs `freenet update` after the node stops forwards
//! the node's exit status via [`POST_STOP_EXIT_CODE_ENV_VAR`]; `freenet update`
//! classifies it ([`classify_stop`]) and, when in probation, counts a crash —
//! **before** any GitHub call, so the count is recorded even if the network is
//! down.
//!
//! ## Lifecycle
//!
//! 1. **Install** (`commands::update`): before overwriting the running binary,
//!    snapshot it as the known-good rollback target ([`capture_known_good`],
//!    fsync'd, with size+SHA-256 recorded), then mark the freshly-installed
//!    version as on-probation ([`begin_probation`]).
//! 2. **Commit**: once the new version has run healthily for
//!    [`COMMIT_HEALTHY_UPTIME_SECS`] the node clears the probation marker
//!    ([`commit_probation`]). After that, ordinary later crashes never trigger
//!    a rollback. Clearing can FAIL (an unwritable or full state directory —
//!    #5244); the marker then stays armed, nothing retries within the process,
//!    and [`commit_announcement`] says so rather than reporting a disarm that
//!    did not happen. A marker naming a DIFFERENT version is also removed here,
//!    unless it was installed at or after this process started (#6739): that
//!    marker protects the binary that replaced this one and is left for it.
//!    The removal can fail the same way — but it is a materially different
//!    situation (that marker could never have rolled this node back, see step
//!    3), so the two failures are distinct outcomes with distinct wording.
//! 3. **Detect + revert**: a crash during probation increments the marker's
//!    crash counter ([`handle_post_stop`]); on the
//!    [`ROLLBACK_CRASH_THRESHOLD`]th crash the previous binary is restored
//!    (after verifying its integrity), the bad version is pinned
//!    ([`pin_known_bad_at`]), and the marker is cleared.
//!
//!    The post-stop run is the binary ON DISK, which after a manual install
//!    is not the binary of the process that stopped. A node that systemd
//!    starts directly records its version and the unit's invocation ID at
//!    start ([`record_running_node`]); the post-stop run of the same
//!    invocation reads that record once, and does not count a crash of a
//!    process that ran another version and started before the install
//!    (#6700). Three limits. It protects only upgrades FROM a version that
//!    writes the record, i.e. one containing #6700. A missing, unknown,
//!    overwritten, unreadable or unconsumable record counts the crash, as
//!    before. And the record is a hint, never authoritative: nothing may use
//!    it to ADD a count, roll back, or decide anything but this one skip.
//! 4. **Pin**: a pinned version is refused by both the installer
//!    (`commands::update`) and the node's update checks
//!    (`commands::auto_update`) so we never loop update -> crash -> revert ->
//!    re-update. A later, strictly-newer release (a fix) is NOT pinned and is
//!    applied normally. The pin expires after [`KNOWN_BAD_PIN_TTL`] (7 days),
//!    so a crash loop caused by the host rather than the release does not
//!    keep the node on the old version for good; a release that is really bad
//!    crash-loops, rolls back and is pinned again.
//!
//! ## Bounded by construction (no new flap/loop)
//!
//! * Rollback only ever restores the **known-good** target captured before the
//!   probationary install, so the rollback target is always a version that
//!   previously ran (one generation back). [`ROLLBACK_CRASH_THRESHOLD`] is
//!   `< 5` (`StartLimitBurst`) so a Linux rollback fires before systemd gives
//!   up, and `< 50` (`WRAPPER_MAX_CONSECUTIVE_FAILURES`) for the wrapper.
//! * After a rollback there is no probation marker, so a still-crashing
//!   reverted version is NOT rolled back again — the supervisor's existing
//!   bound takes over and the node is left for the operator.
//! * The known-good blob is integrity-checked (size + SHA-256) before any
//!   restore; a corrupt/truncated blob yields [`PostStopOutcome::RollbackUnavailable`]
//!   and the running binary is left untouched (never deletes the only working
//!   binary). The known-bad pin is persisted BEFORE the restore; if it can't
//!   be persisted the restore is abandoned (no restore-then-loop oscillation).
//! * Marker is age-bounded: a probation older than [`PROBATION_MAX_AGE_SECS`]
//!   ([`probation_expired`]) is treated as stale (committed) so a never-cleared
//!   marker cannot roll back a long-healthy version much later (GC discipline,
//!   AGENTS.md). Every post-stop run clears a stale marker whatever the stop
//!   status, and re-stamps one dated more than a day in the future
//!   ([`PROBATION_RESTAMP_AHEAD_SECS`]) so it cannot stay fresh forever; every
//!   reader, including the in-process wrapper's gate, ignores an
//!   expired one (#6667).

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

/// Environment variable a supervisor sets on the post-stop `freenet update`
/// invocation, carrying the status (`$EXIT_STATUS`) the node just stopped with.
/// Its value may be a numeric exit code OR a signal name (systemd passes e.g.
/// `SEGV`/`ABRT`/`KILL` for signal deaths), so it is forwarded and classified
/// as an opaque string ([`classify_stop`]).
///
/// Its presence tells `freenet update` it is being run as part of the restart
/// cycle (as opposed to a manual / tray-initiated update), which is the only
/// context in which a stop should be counted as a crash.
///
/// Forward/backward compatible by design (an env var, not a CLI flag): an OLD
/// `freenet` binary — e.g. the one we just rolled back TO — silently ignores it
/// instead of erroring on an unknown argument, and a NEW binary under an OLD
/// supervisor simply never sees it (and behaves exactly as before).
pub const POST_STOP_EXIT_CODE_ENV_VAR: &str = "FREENET_POST_STOP_EXIT_CODE";

/// Consecutive crashes of a probationary version before we roll back.
///
/// MUST stay strictly below the systemd unit's `StartLimitBurst` (5) AND the
/// run-wrapper's `WRAPPER_MAX_CONSECUTIVE_FAILURES` (50) so the rollback fires
/// while the supervisor is still willing to restart — see the compile-time
/// asserts below. Three confirmed crashes is enough signal: one is noise, two
/// could be unlucky, by the third the new version is demonstrably not staying
/// up.
pub(crate) const ROLLBACK_CRASH_THRESHOLD: u32 = 3;

/// Brick-safety invariant, enforced at compile time: a Linux rollback fires
/// from the `ExecStopPost` of the Nth probation crash, so it must happen BEFORE
/// systemd's `StartLimitBurst` (5, see `service/linux.rs`) stops the unit and
/// removes the chance to run `ExecStopPost` at all.
const _: () = assert!(
    ROLLBACK_CRASH_THRESHOLD < 5,
    "ROLLBACK_CRASH_THRESHOLD must be < systemd StartLimitBurst (5) in service/linux.rs"
);

/// Same invariant for the in-process run-wrapper, whose
/// `WRAPPER_MAX_CONSECUTIVE_FAILURES` (50, see `service.rs`) bounds its retry
/// loop: the rollback must fire well before the wrapper gives up.
const _: () = assert!(
    ROLLBACK_CRASH_THRESHOLD < 50,
    "ROLLBACK_CRASH_THRESHOLD must be < WRAPPER_MAX_CONSECUTIVE_FAILURES (50) in service.rs"
);

/// How long a freshly-installed version must run before it is considered
/// committed (probation cleared). Mirrors
/// `node::p2p_impl::MIN_HEALTHY_UPTIME_FOR_UPDATE_EXIT` (60s): a fatal exit
/// before this boundary is the fast-crash / boot-wedge we guard against.
///
/// The commit timer starts at process main (`run_network_node_with_signals`),
/// which is marginally EARLIER than the listener-start origin the fast-crash
/// classifier (`fatal_listener_exit_code`) uses. That skew is fail-safe: the
/// marker is cleared a beat early, which can only make us roll back LESS, never
/// roll back a node that has clearly passed the fast-crash window.
pub(crate) const COMMIT_HEALTHY_UPTIME_SECS: u64 = 60;

/// Absolute age after which a probation marker is treated as stale and cleared
/// (GC discipline: cleanup exemptions must be time-bounded — AGENTS.md). If the
/// commit timer ever fails to clear the marker, this stops a long-healthy
/// version from being rolled back by a much-later transient crash. One hour is
/// far longer than any real crash-loop (which trips the
/// [`ROLLBACK_CRASH_THRESHOLD`] within minutes) yet short enough that a marker
/// surviving it is unambiguously stale.
pub(crate) const PROBATION_MAX_AGE_SECS: u64 = 3600;

/// Probation marker: JSON describing the on-probation version and its
/// known-good rollback target.
const PROBATION_FILE: &str = "update_probation.json";

/// Pinned known-bad version (plain text, a single version string). The
/// installer and the node's update checks both refuse to (re-)apply this exact
/// version.
/// `pub(crate)` because the Nix supervisor (`nix/freenet-node.sh`) must read
/// this same file before it re-seeds a binary, and a pin in `bin/freenet.rs`
/// asserts the shell looks for THIS name. A private constant with a literal
/// copy in the pin would be rewritten by the same rename it is meant to catch.
pub(crate) const KNOWN_BAD_FILE: &str = "known_bad_version";

/// Snapshot of the previous, known-good binary kept as the rollback target.
const KNOWN_GOOD_BINARY_FILE: &str = "known_good_binary";

/// Persisted post-update probation record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ProbationState {
    /// The version that was just installed and is on probation.
    pub new_version: String,
    /// The previous, known-good version we would roll back to.
    pub previous_version: String,
    /// Path to the retained known-good binary blob (the `known_good_binary`
    /// file in the state dir).
    pub rollback_binary: PathBuf,
    /// Path to the live binary to restore over on rollback.
    pub target_binary: PathBuf,
    /// Size in bytes of the known-good blob at capture (integrity check).
    pub rollback_size: u64,
    /// Lowercase hex SHA-256 of the known-good blob at capture (integrity).
    pub rollback_sha256: String,
    /// Unix seconds when the probationary version was installed.
    pub installed_at_unix: u64,
    /// Number of crashes observed during this probation so far.
    pub crash_count: u32,
}

/// Size + SHA-256 of the captured known-good binary, returned by
/// [`capture_known_good`] and stored in the probation marker for the
/// pre-restore integrity check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct KnownGoodMeta {
    pub size: u64,
    pub sha256: String,
}

/// Classification of a post-stop status for rollback purposes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StopClass {
    /// A crash: count toward rollback (when in probation).
    Crash,
    /// A clean / voluntary-update stop: do NOT count.
    NotCrash,
}

/// Outcome of [`handle_post_stop`], telling the caller (`commands::update`) what
/// to do next.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PostStopOutcome {
    /// Not a probation crash (clean/voluntary stop, no probation, or a stale
    /// marker): the caller should run the normal update flow.
    Proceed,
    /// A probation crash was recorded but the rollback threshold is not yet
    /// reached. The caller must NOT perform a normal update this cycle; the
    /// supervisor will restart the same (probationary) binary.
    CrashRecorded { crash_count: u32 },
    /// A crash attributed to a process that predates the install of the
    /// probationary version (#6700): its record names another version and a
    /// start no later than the install. The attribution is inferred from that
    /// record, and also covers a version that was itself on probation when a
    /// newer one was installed over it. Not counted, and the marker is left as
    /// it was. The caller exits exactly as after a recorded crash: no update
    /// check and no install.
    NotChargedToProbation {
        stopped_version: String,
        probation_version: String,
    },
    /// The previous binary was restored. The caller should exit "success" so
    /// the supervisor restarts the now-rolled-back binary.
    RolledBack {
        restored_version: String,
        bad_version: String,
    },
    /// A rollback was warranted but could not be performed safely (no retained
    /// known-good binary, a failed integrity check, an unpersistable pin, or a
    /// failed restore). The caller must NOT perform a normal update; the
    /// running binary is left untouched for the supervisor's own bound /
    /// operator intervention.
    RollbackUnavailable { reason: String },
}

// ── State directory plumbing ───────────────────────────────────────────────

fn state_dir() -> Option<PathBuf> {
    super::auto_update::state_dir()
}

// ── Durable write helpers (S7: atomic marker/pin; S3: fsync) ───────────────

/// Best-effort directory fsync so a preceding rename is durable. A no-op where
/// the platform won't open a directory for sync (e.g. Windows).
fn fsync_dir(dir: &Path) {
    if let Ok(f) = std::fs::File::open(dir) {
        let _sync = f.sync_all();
    }
}

/// Create `path` for writing only if nothing exists there, never following a
/// symlink (`O_CREAT|O_EXCL`, plus `O_NOFOLLOW` on unix). `mode` applies on
/// unix, before the umask.
///
/// Why: the state directory and the binary's directory can be writable by
/// someone other than the process writing in them (`freenet update` refuses to
/// run as root in a state directory root does not own, but the binary's
/// directory is not covered by that check). `File::create` and `fs::write`
/// follow a symlink planted at a temporary's name, so a privileged process
/// would truncate and write whatever file the link points at.
pub(crate) fn create_exclusive(path: &Path, mode: u32) -> std::io::Result<std::fs::File> {
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(mode).custom_flags(libc::O_NOFOLLOW);
    }
    #[cfg(not(unix))]
    let _ = mode;
    opts.open(path)
}

/// [`create_exclusive`] for a temporary with a FIXED name: whatever already
/// sits at that name (a temporary a killed write left, or a symlink) is
/// unlinked first, which removes a symlink itself and never its target, and
/// the create is retried once. Something that reappears in between makes the
/// create fail rather than be followed.
pub(crate) fn create_fixed_temp(path: &Path, mode: u32) -> std::io::Result<std::fs::File> {
    match create_exclusive(path, mode) {
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            std::fs::remove_file(path)?;
            create_exclusive(path, mode)
        }
        other => other,
    }
}

/// Mode for state files written by [`atomic_write`]: readable by the node's
/// user when another account (a root-run update) wrote them.
const STATE_FILE_MODE: u32 = 0o644;

/// Write `bytes` to `path` atomically and durably: write a sibling temp,
/// fsync it, rename into place, then fsync the directory. Used for the
/// probation marker and the known-bad pin so a torn write can never leave a
/// half-written marker/pin that mis-drives the rollback decision.
fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
    use std::io::Write;
    let dir = path.parent().context("path has no parent directory")?;
    std::fs::create_dir_all(dir).ok();
    let file_name = path
        .file_name()
        .context("path has no file name")?
        .to_string_lossy();
    let tmp = dir.join(format!(".{file_name}.tmp"));
    {
        let mut f =
            create_fixed_temp(&tmp, STATE_FILE_MODE).context("create temp for atomic write")?;
        f.write_all(bytes).context("write temp for atomic write")?;
        f.sync_all().context("fsync temp for atomic write")?;
    }
    if let Err(e) = std::fs::rename(&tmp, path) {
        let _rm = std::fs::remove_file(&tmp);
        return Err(e).context("rename temp into place");
    }
    fsync_dir(dir);
    Ok(())
}

/// [`atomic_write`] for the records in [`RECORD_FILES`]: the update records
/// (#5799), which the node, the updater and a tray "Check for Updates" can
/// write at once, and the #3934 lockout files (`UPDATE_FAILURES_FILE`,
/// `LOCKOUT_RETRY_FILE`) written from `auto_update` (#5763), and the
/// auto-update opt-out record (#6664). Each write uses
/// its own temporary name, so one never renames another's half-written bytes
/// into place. The crash-loop rollback files keep [`atomic_write`]'s fixed
/// name, which their writers never share.
///
/// The record is left mode 0644 so whoever read the old one can read the new
/// one. The chmod is best-effort: a filesystem that refuses it (vfat, exfat,
/// some NFS/FUSE mounts) still gets the record, with whatever mode it gives.
pub(crate) fn atomic_write_record(path: &Path, bytes: &[u8]) -> Result<()> {
    use std::io::Write;
    atomic_write_record_with(
        path,
        bytes,
        |file, bytes| file.write_all(bytes),
        set_record_mode,
    )
}

/// [`atomic_write_record`] for the two records whose write failure would stop
/// an update from being attempted at all (the GitHub poll buckets and the
/// locked-out node's retry stamp): if the atomic write fails, a non-root
/// process overwrites the EXISTING file in place, as 0.2.177 did. That covers
/// a state directory this user cannot create files in, holding a record it can
/// still write. The file is opened with `O_NOFOLLOW` and never created, and
/// must be a regular file, so a planted symlink is still never followed.
/// Root never takes this path: it is the writer a foreign-owned directory
/// could redirect.
pub(crate) fn write_record_or_in_place(path: &Path, bytes: &[u8]) -> Result<()> {
    // SAFETY: `geteuid(2)` is always safe and touches no memory.
    #[cfg(unix)]
    let is_root = unsafe { libc::geteuid() } == 0;
    #[cfg(not(unix))]
    let is_root = true;
    write_record_or_in_place_with(path, bytes, is_root, atomic_write_record)
}

fn write_record_or_in_place_with(
    path: &Path,
    bytes: &[u8],
    is_root: bool,
    atomic: impl FnOnce(&Path, &[u8]) -> Result<()>,
) -> Result<()> {
    let Err(atomic_err) = atomic(path, bytes) else {
        return Ok(());
    };
    if is_root {
        return Err(atomic_err);
    }
    match overwrite_existing_no_follow(path, bytes) {
        Ok(()) => {
            tracing::warn!(
                path = %path.display(),
                error = %format!("{atomic_err:#}"),
                "Could not replace the record through a temporary file; overwrote it in place"
            );
            Ok(())
        }
        Err(_) => Err(atomic_err),
    }
}

#[cfg(unix)]
fn overwrite_existing_no_follow(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    // O_NONBLOCK: opening a FIFO for writing blocks until a reader appears, which
    // would hang the update. With it the open fails (no reader) or returns, and
    // the `is_file` check below refuses anything that is not a regular file.
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(std::io::Error::other("not a regular file"));
    }
    // One write at offset 0 and no truncation, so there is never a moment when
    // the file is empty or cut short (a record cut short could read as a very
    // old timestamp). Shorter content is padded with spaces to the old length;
    // the record readers ignore surrounding whitespace.
    let mut buf = bytes.to_vec();
    if (buf.len() as u64) < meta.len() {
        buf.resize(meta.len() as usize, b' ');
    }
    file.write_all(&buf)
}

#[cfg(not(unix))]
fn overwrite_existing_no_follow(_path: &Path, _bytes: &[u8]) -> std::io::Result<()> {
    Err(std::io::Error::other("no in-place fallback off unix"))
}

/// Mode 0644 on a record temporary (a no-op off unix).
fn set_record_mode(file: &std::fs::File) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(std::fs::Permissions::from_mode(0o644))
    }
    #[cfg(not(unix))]
    {
        let _ = file;
        Ok(())
    }
}

/// Attempts at an unused temporary name before giving up.
const RECORD_TEMP_ATTEMPTS: u32 = 16;

/// Create the unique temporary `.{file}.{pid}.{seq}.tmp` exclusively. A name
/// that already exists (a temporary a killed process left behind with the same
/// pid, as happens with PID 1 in containers) is skipped with the next sequence
/// number, a bounded number of times. Returns the last name tried with its
/// result.
fn next_record_temp_seq() -> u64 {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

/// [`create_record_temp`] with the sequence source injected.
fn create_record_temp_with(
    dir: &Path,
    file_name: &str,
    mut next_seq: impl FnMut() -> u64,
) -> (PathBuf, std::io::Result<std::fs::File>) {
    let mut last = None;
    for _ in 0..RECORD_TEMP_ATTEMPTS {
        let seq = next_seq();
        let tmp = dir.join(format!(".{file_name}.{}.{seq}.tmp", std::process::id()));
        match create_exclusive(&tmp, STATE_FILE_MODE) {
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => last = Some((tmp, Err(e))),
            other => return (tmp, other),
        }
    }
    last.expect("RECORD_TEMP_ATTEMPTS is not zero")
}

/// [`atomic_write_record`] with the write and the chmod injected, so the
/// cleanup and the chmod's best-effort handling are testable.
fn atomic_write_record_with(
    path: &Path,
    bytes: &[u8],
    write: impl FnOnce(&mut std::fs::File, &[u8]) -> std::io::Result<()>,
    chmod: impl FnOnce(&std::fs::File) -> std::io::Result<()>,
) -> Result<()> {
    atomic_write_record_seq(path, bytes, write, chmod, next_record_temp_seq)
}

/// [`atomic_write_record_with`] with the temp-name sequence injected.
fn atomic_write_record_seq(
    path: &Path,
    bytes: &[u8],
    write: impl FnOnce(&mut std::fs::File, &[u8]) -> std::io::Result<()>,
    chmod: impl FnOnce(&std::fs::File) -> std::io::Result<()>,
    next_seq: impl FnMut() -> u64,
) -> Result<()> {
    let dir = path.parent().context("path has no parent directory")?;
    std::fs::create_dir_all(dir).ok();
    let file_name = path
        .file_name()
        .context("path has no file name")?
        .to_string_lossy();
    let (tmp, created) = create_record_temp_with(dir, &file_name, next_seq);
    // Only a temp this call created is this call's to remove: after
    // exhausting the names, the last one belongs to another writer.
    let ours = created.is_ok();
    let written = created
        .context("create temp for atomic write")
        .and_then(|mut f| {
            // The temporary replaces the record, so it must be readable by
            // whoever read the old one. `File::create` gives `0666 & ~umask`
            // and the writer's uid: under `sudo -E freenet update` with a
            // 077 umask that would turn the user's record into a root-owned
            // 0600 file their node cannot read, and an unreadable failure
            // counter reads as a lockout (#4196 does the same for the
            // service file). Ownership is not changed: a root writer in a
            // directory owned by someone else still leaves a root-owned,
            // world-readable record.
            //
            // Best-effort: a filesystem that refuses chmod must not fail
            // every record write. The cooldown and download budget have no
            // fallback, and a failed cooldown write exits the node each
            // check with no backoff.
            if let Err(e) = chmod(&f) {
                tracing::debug!(
                    path = %tmp.display(),
                    error = %e,
                    "could not set mode of record temp; keeping the default"
                );
            }
            write(&mut f, bytes).context("write temp for atomic write")?;
            f.sync_all().context("fsync temp for atomic write")
        });
    if let Err(e) = written {
        // A unique name is never reused, so a temp left here would stay.
        if ours {
            let _rm = std::fs::remove_file(&tmp);
        }
        return Err(e);
    }
    if let Err(e) = std::fs::rename(&tmp, path) {
        let _rm = std::fs::remove_file(&tmp);
        return Err(e).context("rename temp into place");
    }
    fsync_dir(dir);
    Ok(())
}

/// Every file [`atomic_write_record`] writes in the state directory. Only
/// their temporaries are swept; `record_writes_name_only_swept_files` keeps
/// this list complete. Two are the #3934 lockout files, written from
/// `auto_update` (#5763), then the auto-update opt-out record written by
/// `freenet network` (#6664), the running-node record a node started by
/// systemd writes for its post-stop run (#6700), and the two GitHub-poll
/// rate-limit buckets.
const RECORD_FILES: [&str; 11] = [
    super::auto_update::LAST_UPDATE_CHECK_FILE,
    super::auto_update::UPDATE_BACKOFF_FILE,
    super::auto_update::GITHUB_COOLDOWN_FILE,
    UPDATE_COOLDOWN_FILE,
    DOWNLOAD_BUDGET_FILE,
    super::auto_update::UPDATE_FAILURES_FILE,
    super::auto_update::LOCKOUT_RETRY_FILE,
    super::auto_update::AUTO_UPDATE_OPT_OUT_FILE,
    RUNNING_NODE_FILE,
    super::auto_update::NODE_POLL_BUCKET_FILE,
    super::auto_update::INSTALL_POLL_BUCKET_FILE,
];
/// How old a temporary must be before the sweep removes it: far longer than
/// any write takes, so a write in progress in another process is never hit.
const STALE_TEMP_AGE: std::time::Duration = std::time::Duration::from_secs(3600);

/// Whether `name` is a temporary [`atomic_write_record`] makes for one of
/// [`RECORD_FILES`]: `.{file}.{pid}.{seq}.tmp`.
fn is_record_temp(name: &str) -> bool {
    RECORD_FILES.iter().any(|file| {
        name.strip_prefix('.')
            .and_then(|rest| rest.strip_prefix(*file))
            .and_then(|rest| rest.strip_suffix(".tmp"))
            .and_then(|middle| middle.strip_prefix('.'))
            .and_then(|ids| ids.split_once('.'))
            .is_some_and(|(pid, seq)| {
                [pid, seq]
                    .iter()
                    .all(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
            })
    })
}

/// Remove [`atomic_write_record`] temporaries in `dir` older than
/// [`STALE_TEMP_AGE`] and return how many. A unique name is never reused, so
/// a temporary left by a SIGKILL or a power loss mid-write would otherwise
/// stay for good. Nothing else in the directory is touched.
pub(crate) fn sweep_stale_atomic_temps_at(dir: &Path, now: SystemTime) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    entries
        .flatten()
        .filter(|entry| entry.file_name().to_str().is_some_and(is_record_temp))
        .filter(|entry| {
            entry
                .metadata()
                .and_then(|m| m.modified())
                .is_ok_and(|mtime| {
                    now.duration_since(mtime)
                        .is_ok_and(|age| age >= STALE_TEMP_AGE)
                })
        })
        .filter(|entry| std::fs::remove_file(entry.path()).is_ok())
        .count()
}

/// [`sweep_stale_atomic_temps_at`] on the shared state directory, at startup.
pub fn sweep_stale_atomic_temps() {
    if let Some(dir) = state_dir() {
        let removed = sweep_stale_atomic_temps_at(&dir, SystemTime::now());
        if removed > 0 {
            tracing::info!(
                removed,
                "Removed stale temporary files from the state directory"
            );
        }
    }
}

/// Try to take an exclusive POSIX record lock (`fcntl(F_SETLK)`) on the whole
/// of `file` without blocking: `Ok(false)` when another process holds it.
/// Record locks belong to the process, are not inherited across fork, and do
/// NOT exclude other callers in the same process; closing any descriptor of
/// the file in this process releases them. Callers add their own in-process
/// exclusion. Off unix this always succeeds.
pub(crate) fn try_lock_file(file: &std::fs::File) -> std::io::Result<bool> {
    #[cfg(unix)]
    {
        use std::os::unix::io::AsRawFd;
        // SAFETY: an all-zero `flock` is a valid value; the fields that matter
        // are set below. Whole file (`l_start` = `l_len` = 0).
        let mut request: libc::flock = unsafe { std::mem::zeroed() };
        request.l_type = libc::F_WRLCK as _;
        request.l_whence = libc::SEEK_SET as _;
        // SAFETY: `file` owns an open descriptor for the duration of the call,
        // and `request` is a valid `flock` that fcntl only reads.
        if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_SETLK, &request) } != 0 {
            let e = std::io::Error::last_os_error();
            // POSIX allows either errno for "held by another process".
            return if matches!(e.raw_os_error(), Some(libc::EAGAIN | libc::EACCES)) {
                Ok(false)
            } else {
                Err(e)
            };
        }
    }
    #[cfg(not(unix))]
    let _ = file;
    Ok(true)
}

/// SHA-256 + byte length of a file, streamed in chunks.
fn sha256_file(path: &Path) -> Result<(u64, String)> {
    use sha2::{Digest, Sha256};
    use std::io::Read;
    let mut file = std::fs::File::open(path).context("open file for hashing")?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    let mut size: u64 = 0;
    loop {
        let n = file.read(&mut buf).context("read file for hashing")?;
        if n == 0 {
            break;
        }
        size += n as u64;
        hasher.update(&buf[..n]);
    }
    let hex = hasher
        .finalize()
        .iter()
        .fold(String::with_capacity(64), |mut s, b| {
            use std::fmt::Write;
            write!(s, "{b:02x}").expect("writing to String is infallible");
            s
        });
    Ok((size, hex))
}

// ── Known-good capture ─────────────────────────────────────────────────────

/// Copy `current_binary` to the known-good snapshot, durably (copy to a temp
/// sibling, fsync, rename, fsync dir), and return its size + SHA-256. Called by
/// [`prepare_known_good_for_install_at`] BEFORE the install overwrites the live
/// binary, so the snapshot is always a version that previously ran.
pub(crate) fn capture_known_good_at(dir: &Path, current_binary: &Path) -> Result<KnownGoodMeta> {
    use std::io::Write;
    std::fs::create_dir_all(dir).context("failed to create state directory")?;
    let dest = dir.join(KNOWN_GOOD_BINARY_FILE);
    let tmp = dir.join(format!("{KNOWN_GOOD_BINARY_FILE}.tmp"));

    // Copy + fsync the blob so a power loss can't leave a truncated snapshot
    // that would later be restored over a working binary (S3).
    {
        let mut src = std::fs::File::open(current_binary).context("open current binary")?;
        let mut dst = create_fixed_temp(&tmp, 0o755).context("create known-good temp")?;
        std::io::copy(&mut src, &mut dst).context("copy known-good binary")?;
        dst.flush().ok();
        dst.sync_all().context("fsync known-good temp")?;
    }
    set_executable(&tmp);
    if let Err(e) = std::fs::rename(&tmp, &dest) {
        let _rm = std::fs::remove_file(&tmp);
        return Err(e).context("install known-good binary snapshot");
    }
    fsync_dir(dir);

    let (size, sha256) = sha256_file(&dest).context("hash known-good snapshot")?;
    Ok(KnownGoodMeta { size, sha256 })
}

// ── Probation marker ───────────────────────────────────────────────────────

/// Decide the rollback target for an install and snapshot it if needed,
/// returning `(known_good_meta, previous_version)` — the integrity metadata of
/// the rollback blob AND the version label that MUST accompany it.
///
/// The blob and the label are computed together here, in one place, so they can
/// never diverge (the bug this fixes: capturing fresh in one site while
/// carrying a stale label forward in another, which would later restore the
/// wrong binary and report the wrong version).
///
/// - **Genuine chained in-probation install** — the existing marker is for the
///   version we are replacing AND the known-good blob is still present: keep the
///   existing blob (its recorded integrity meta) and carry its
///   `previous_version` forward. The live binary is the unproven new version, so
///   it must NOT become the known-good.
/// - **Otherwise** — no marker, a stale marker for a different version, OR the
///   blob was externally deleted: snapshot the about-to-be-replaced
///   `current_binary` fresh and label it `current_version`, so the blob and the
///   recorded `previous_version` always agree.
///
/// `Err` only if a needed fresh capture fails (full/unwritable state dir); the
/// caller treats that as "no rollback protection this cycle".
pub(crate) fn prepare_known_good_for_install(
    current_version: &str,
    current_binary: &Path,
) -> Result<(KnownGoodMeta, String)> {
    let dir = state_dir().context("could not resolve state directory")?;
    prepare_known_good_for_install_at(&dir, current_version, current_binary)
}

pub(crate) fn prepare_known_good_for_install_at(
    dir: &Path,
    current_version: &str,
    current_binary: &Path,
) -> Result<(KnownGoodMeta, String)> {
    if let Some(existing) = read_probation_at(dir) {
        // Only preserve the existing rollback target for a GENUINE chained
        // in-probation install: the marker is for the version we're replacing,
        // the blob is present, AND the marker hasn't aged out. The age check
        // mirrors handle_post_stop's TTL — a marker that survived past
        // PROBATION_MAX_AGE_SECS means the current version has actually been
        // running fine for a long time (commit just failed to clear the marker),
        // so the CURRENT binary is the real known-good. Without this, the next
        // update would carry forward the stale older blob/label and a later
        // rollback would skip over the actual immediately-previous good version.
        if existing.new_version == current_version
            && !probation_expired(&existing, now_unix())
            && dir.join(KNOWN_GOOD_BINARY_FILE).exists()
        {
            return Ok((
                KnownGoodMeta {
                    size: existing.rollback_size,
                    sha256: existing.rollback_sha256,
                },
                existing.previous_version,
            ));
        }
    }
    let meta = capture_known_good_at(dir, current_binary)?;
    Ok((meta, current_version.to_string()))
}

/// Begin (or refresh) probation for `new_version`, just installed over the live
/// binary at `target_binary`. `previous_version` and `meta` are the label and
/// integrity metadata of the rollback target, computed together by
/// [`prepare_known_good_for_install`] so they cannot diverge. Clears any
/// known-bad pin, since a successful forward install means we have moved on.
///
/// Returns `Err` if the probation marker could not be persisted (full /
/// unwritable state dir). In that case the update still succeeded but the new
/// version has NO crash-loop rollback protection, so the caller MUST surface
/// the error rather than discard it.
pub(crate) fn begin_probation(
    new_version: &str,
    previous_version: &str,
    target_binary: &Path,
    meta: &KnownGoodMeta,
) -> Result<()> {
    match state_dir() {
        Some(dir) => begin_probation_at(
            dir.as_path(),
            new_version,
            previous_version,
            target_binary,
            meta,
        ),
        // No state dir means the earlier known-good capture would also have
        // failed (so this is unreachable in practice); nothing to arm.
        None => Ok(()),
    }
}

pub(crate) fn begin_probation_at(
    dir: &Path,
    new_version: &str,
    previous_version: &str,
    target_binary: &Path,
    meta: &KnownGoodMeta,
) -> Result<()> {
    let _mkdir = std::fs::create_dir_all(dir);
    let state = ProbationState {
        new_version: new_version.to_string(),
        // Stored verbatim — the caller (prepare_known_good_for_install) is the
        // single source of truth for the blob/label pairing.
        previous_version: previous_version.to_string(),
        rollback_binary: dir.join(KNOWN_GOOD_BINARY_FILE),
        target_binary: target_binary.to_path_buf(),
        rollback_size: meta.size,
        rollback_sha256: meta.sha256.clone(),
        installed_at_unix: now_unix(),
        crash_count: 0,
    };
    // Moving forward to a new (non-pinned) version supersedes any prior
    // known-bad pin; best-effort, independent of the marker write.
    clear_known_bad_at(dir);
    write_probation_at(dir, &state)
        .context("failed to write crash-loop probation marker; the installed version has no rollback protection")
}

/// Read the current probation marker, if any. A missing or unparseable marker
/// is reported as "no probation" (we cannot safely act on a corrupt marker).
///
/// Test-only: production code that decides whether probation is ACTIVE reads
/// [`read_unexpired_probation`] instead (#6667). Its one caller is a
/// `#[cfg(unix)]` test in `auto_update.rs`, so it is gated the same way or the
/// Windows test build fails on dead code.
#[cfg(all(test, unix))]
pub(crate) fn read_probation() -> Option<ProbationState> {
    read_probation_at(state_dir()?.as_path())
}

pub(crate) fn read_probation_at(dir: &Path) -> Option<ProbationState> {
    let raw = std::fs::read_to_string(dir.join(PROBATION_FILE)).ok()?;
    serde_json::from_str(&raw).ok()
}

/// Whether a marker is more than [`PROBATION_MAX_AGE_SECS`] old. The one age
/// test every reader of the marker uses (#6667). A future-dated marker (clock
/// stepped back after the install) is NOT expired, so it keeps rollback
/// protection. One dated more than [`PROBATION_RESTAMP_AHEAD_SECS`] ahead is
/// re-stamped by [`handle_post_stop_at`] so it cannot stay fresh forever; one
/// less than that ahead keeps its real install time.
pub(crate) fn probation_expired(state: &ProbationState, now_unix_secs: u64) -> bool {
    now_unix_secs.saturating_sub(state.installed_at_unix) > PROBATION_MAX_AGE_SECS
}

/// How far ahead of the clock an install time must be before
/// [`handle_post_stop_at`] treats it as implausible and re-stamps it to now.
///
/// A day, not a minute: ordinary RTC, timezone and dual-boot skew (up to about
/// 14 h) must keep the real install time, so the marker stays live through the
/// skew and has its correct age once NTP corrects the clock. Re-stamping such
/// a marker to the skewed "now" would make it read as hours old after the
/// correction and end probation early. Residual: a clock more than a day
/// behind (an RTC reset to 1970 on a board with none) is re-stamped, and can
/// lose rollback once NTP corrects it; the crash count is kept, so a loop that
/// reaches the threshold before the clock syncs still rolls back.
const PROBATION_RESTAMP_AHEAD_SECS: u64 = 24 * 3600;

/// The probation marker, unless it has expired ([`probation_expired`]).
///
/// The in-process wrapper's probation gate reads this (#6667). It does not
/// check the version: the wrapper's own version is not the stopped binary's
/// when its post-update re-exec failed. The `freenet update` the gate starts
/// runs the on-disk binary, and [`handle_post_stop_at`] clears a marker for
/// another version there, on every stop status.
pub(crate) fn read_unexpired_probation() -> Option<ProbationState> {
    read_unexpired_probation_at(state_dir()?.as_path())
}

pub(crate) fn read_unexpired_probation_at(dir: &Path) -> Option<ProbationState> {
    read_probation_at(dir).filter(|state| !probation_expired(state, now_unix()))
}

fn write_probation_at(dir: &Path, state: &ProbationState) -> Result<()> {
    let raw = serde_json::to_vec(state).context("serialize probation marker")?;
    atomic_write(&dir.join(PROBATION_FILE), &raw)
}

/// Remove the probation marker, reporting whether it is actually gone.
///
/// The result is NOT decorative: every caller has just decided that rollback
/// should no longer fire, and a failed unlink leaves the marker ARMED. A caller
/// that announces the decision must not announce it when this failed (#5232).
///
/// "Already absent" is success — the post-condition is "no marker", not "I
/// deleted something".
fn remove_probation_at(dir: &Path) -> std::io::Result<()> {
    match std::fs::remove_file(dir.join(PROBATION_FILE)) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        other => other,
    }
}

/// The operator-facing line for a marker-clearing outcome, or `None` when
/// nothing happened. Split out from [`commit_probation`] so every branch is
/// unit-testable: `commit_probation` itself reads the process-global `$HOME`
/// (or `$STATE_DIRECTORY`) through [`state_dir`], cached for the process, and
/// so cannot be driven from an in-process test.
///
/// Every outcome gets its OWN wording. The four are reached from four different
/// arms of [`commit_probation_at`] and differ in both facts an operator acts on
/// — whether this version passed probation, and whether rollback is still live
/// — so a line shared between two of them is wrong for at least one. That is
/// the whole point of #5232: never announce a state the node is not in.
///
/// ## Why these go to stderr and not only to `tracing` (#5232)
///
/// **This is the canonical explanation; the other comments point here.** Under
/// the shipped systemd deployment the node's `tracing` output goes to the
/// rolling log files under the log dir (`tracing::tracer::init_tracer` adds the
/// console layer only when stdout is a terminal, which it is not under a service
/// manager), while the unit records `StandardOutput=journal` /
/// `StandardError=journal`. So `tracing` does not reach the journal and
/// stdout/stderr does. The three other decisions in this flow — the crash count,
/// the rollback, and rollback-unavailable — are all `eprintln!` in
/// [`super::update`], so `journalctl -u freenet` showed strikes accumulating
/// against a probationary version and never once showed the commit that disarms
/// them. #5232 was filed reading exactly that asymmetry. This puts the
/// marker-clearing decisions on the same channel as the decisions they cancel.
///
/// (The fallback tracer — used when no log dir resolves, or when
/// `FREENET_LOG_TO_STDERR` is set — does write to stdout, so on those paths the
/// `tracing` line reaches the journal too and the operator sees both.)
///
/// Volume is bounded: at most one line per node start, and only when a probation
/// marker actually exists.
pub(crate) fn commit_announcement(
    outcome: &CommitOutcome,
    current_version: &str,
) -> Option<String> {
    match outcome {
        CommitOutcome::Committed => Some(format!(
            "Freenet {current_version}: post-update probation passed (ran healthily for \
             {COMMIT_HEALTHY_UPTIME_SECS}s); committed, auto-rollback disarmed."
        )),
        // Deliberately as loud as the commit. This branch drops rollback
        // protection for `marker_version` WITHOUT committing anything, it is the
        // branch a version-comparison regression would take, and it is
        // indistinguishable from a healthy commit by the state directory alone
        // (both just delete the marker).
        CommitOutcome::ClearedStale { marker_version } => Some(format!(
            "Freenet {current_version}: discarded a post-update probation marker belonging to \
             {marker_version} (not the running version); auto-rollback protection for \
             {marker_version} is gone."
        )),
        // The state change did NOT happen, so this must not read like the two
        // above. The marker names the RUNNING version, is still on disk and
        // still inside its TTL, so an ordinary crash in the next hour can still
        // roll this node back off a version that just proved itself — and the
        // commit timer fires once per process, so nothing retries.
        CommitOutcome::CommitFailed {
            marker_version,
            error,
        } => Some(format!(
            "Freenet {current_version}: ran healthily for {COMMIT_HEALTHY_UPTIME_SECS}s, but the \
             post-update probation marker for {marker_version} could NOT be removed ({error}); \
             auto-rollback is STILL ARMED and a crash within the next hour can still roll this \
             node back. Check the permissions and free space on the Freenet state directory."
        )),
        // Neither half of the CommitFailed line is true here, which is why the
        // two are separate variants:
        //
        //  - The running version was never on probation (the marker names
        //    another version), so it has not "passed" anything and saying it
        //    "ran healthily for {window}s" would describe a test that was not
        //    performed.
        //  - Rollback is NOT armed. `handle_post_stop_at` checks
        //    `state.new_version != current_version` before it counts anything,
        //    removes the marker and proceeds, so no crash of THIS version is
        //    ever scored against this marker. Claiming otherwise would tell the
        //    operator brick-safety equipment is live when it is not.
        //
        // What IS actionable is the condition both branches share and only this
        // one has left unsaid: the state directory could not be written, which
        // is the same condition that breaks the rest of the update machinery
        // (#5244) — including capturing a rollback target for the NEXT update.
        CommitOutcome::StaleClearFailed {
            marker_version,
            error,
        } => Some(format!(
            "Freenet {current_version}: a leftover post-update probation marker belonging to \
             {marker_version} (not the running version) could NOT be removed ({error}). It does \
             not put this node at risk of rollback — a crash is only counted against a marker \
             naming the running version — but the Freenet state directory could not be written, \
             which will also block capturing a rollback target for the next update. Check its \
             permissions and free space."
        )),
        // Not silent: the commit timer otherwise announces every outcome that
        // touches the marker, and an operator reading the journal after a
        // manual update should see why this one did not.
        CommitOutcome::KeptForLaterInstall { marker_version } => Some(format!(
            "Freenet {current_version}: left the post-update probation marker for \
             {marker_version} in place; it was installed after this process started, so it \
             protects the binary that replaced this one (#6739)."
        )),
        CommitOutcome::Nothing => None,
    }
}

/// Clear probation if the running version matches the marker (it has proven
/// healthy). A marker for a DIFFERENT version is stale (e.g. an external install
/// replaced the binary, or two binaries share a `$HOME`) and is also removed,
/// unless it was written after this process started (#6739): then this process
/// is the one an install replaced, and the marker protects the new binary.
///
/// Committing and clearing a stale marker both DISARM rollback for the marker's
/// version, so both are announced on stderr as well as through `tracing` — see
/// [`commit_announcement`] for why stderr specifically. Keeping a later install's
/// marker disarms nothing and is announced so the operator is not left guessing.
///
/// The #6739 keep only helps when the process making the decision has this
/// fix: an older release still running when a fixed release is installed
/// clears the new marker as before, so the fix protects upgrades FROM a release
/// that contains it, as the #6700 record does.
///
/// The start time is this process's own ([`note_process_start`]), not the #6700
/// `running_node.json` record's: that record is written only under systemd and
/// is consumed or overwritten by other starts, while this decision is needed on
/// every platform and concerns only this process.
///
/// Reached only from the node's commit timer, so "survived the window ⇒
/// committed" holds for a process that actually ran the network. A node parked
/// by `freenet service disable` (`run_disabled_idle`) never reaches it and keeps
/// its marker until the [`PROBATION_MAX_AGE_SECS`] TTL retires it. That is
/// deliberate: a process that never joined the network has not demonstrated the
/// health this probation tests for, so committing there would disarm rollback on
/// evidence the mechanism does not have.
pub fn commit_probation(current_version: &str) {
    if let Some(dir) = state_dir() {
        commit_probation_in(dir.as_path(), current_version);
    }
}

/// [`commit_probation`] for a given state directory, with this process's
/// recorded start time. Split out so a test can drive the real wiring.
fn commit_probation_in(dir: &Path, current_version: &str) {
    {
        // Ordering: transition, then log, then announce. The stderr write goes
        // LAST because it is the only step that can fail or block.
        //
        // The write itself no longer panics (see the `writeln!` below), but it
        // still shares a process-global lock and can block on a stalled reader,
        // and a future edit that reintroduces a panicking macro must not be able
        // to break the two steps above it:
        //
        //  - Before the removal, a failure would leave a healthy node's marker
        //    armed — an observability line turned into a rollback bug.
        //  - Before the `tracing` record, it would take that record with it,
        //    leaving the operator with NEITHER channel on exactly the node whose
        //    stderr is already broken. That is strictly worse than before this
        //    announcement existed, when the record always got written.
        //
        // The message is built up front because the `match` below consumes
        // `outcome`; building a string cannot fail, so doing it early costs
        // nothing.
        let outcome = commit_probation_at(dir, current_version, process_started_at_unix());
        let announcement = commit_announcement(&outcome, current_version);
        match outcome {
            CommitOutcome::Committed => tracing::info!(
                version = current_version,
                "Auto-update probation passed: new version ran healthily for \
                 {COMMIT_HEALTHY_UPTIME_SECS}s; committing (rollback disarmed)."
            ),
            // Was `debug!`, which a release build compiles out entirely
            // (`release_max_level_info`), so this branch was completely silent
            // in the field. See `commit_announcement` for why that matters.
            CommitOutcome::ClearedStale { marker_version } => tracing::warn!(
                running = current_version,
                marker = %marker_version,
                "Cleared stale auto-update probation marker for a different version."
            ),
            CommitOutcome::CommitFailed {
                marker_version,
                error,
            } => tracing::error!(
                running = current_version,
                marker = %marker_version,
                error = %error,
                "Probation passed but the marker could not be removed; rollback is STILL armed."
            ),
            CommitOutcome::StaleClearFailed {
                marker_version,
                error,
            } => tracing::error!(
                running = current_version,
                marker = %marker_version,
                error = %error,
                "A stale probation marker for another version could not be removed; rollback is \
                 not armed for the running version, but the state directory is not writable."
            ),
            CommitOutcome::KeptForLaterInstall { marker_version } => tracing::info!(
                running = current_version,
                marker = %marker_version,
                "Left the probation marker of a version installed after this process started \
                 (#6739)."
            ),
            CommitOutcome::Nothing => {}
        }
        if let Some(line) = announcement {
            announce(&mut std::io::stderr(), &line);
        }
    }
}

/// Write one announcement line, swallowing a write error.
///
/// **Must not panic.** `eprintln!` — which this replaced — panics on a write
/// error (EPIPE once the supervisor's reader is gone; a Windows child that
/// inherited invalid standard handles), and [`commit_probation`] runs on a
/// tokio worker. An observability line must never be able to take the process
/// down: if someone ever enabled `panic = "abort"` in `[profile.release]`,
/// an EPIPE at t=60s would abort the node, which exits non-zero, which
/// the post-stop handler scores as a probation CRASH. Three of those roll the
/// node back, so the announcement of a successful commit would itself have
/// caused the rollback it reports disarming.
///
/// Taken as `impl Write` rather than writing to `std::io::stderr()` inline so
/// that property is testable at all — a test cannot break the real stderr. See
/// `tests::a_broken_stderr_does_not_panic_the_announcement`, which drives a
/// writer that fails every call and goes RED against either panicking form
/// (`eprintln!`, or a `.unwrap()`/`.expect()` on this `writeln!`).
fn announce(out: &mut impl Write, line: &str) {
    let _broken_stderr = writeln!(out, "{line}");
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum CommitOutcome {
    /// The running version matched the probation marker and was committed.
    Committed,
    /// A marker for a different version was found and removed as stale.
    ClearedStale { marker_version: String },
    /// The marker named the RUNNING version and could NOT be removed, so
    /// rollback is still ARMED even though this version has proven healthy.
    /// Kept distinct from the two success outcomes so the announcement cannot
    /// claim a disarm that did not happen.
    CommitFailed {
        marker_version: String,
        error: String,
    },
    /// A marker for a DIFFERENT version could not be removed.
    ///
    /// Split from [`CommitOutcome::CommitFailed`] because the two are reached
    /// from different arms of [`commit_probation_at`] and almost nothing true of
    /// one is true of the other. Here the running version was never on probation
    /// (so it has not "passed" anything), and the stuck marker cannot roll this
    /// node back either: [`handle_post_stop_at`] tests
    /// `state.new_version != current_version` before counting anything, drops
    /// the marker and returns [`PostStopOutcome::Proceed`]. Announcing this with
    /// the `CommitFailed` wording would tell the operator that brick-safety
    /// equipment is live when it is not, and would omit the condition that
    /// actually needs attention: an unwritable state directory.
    StaleClearFailed {
        marker_version: String,
        error: String,
    },
    /// A marker for a DIFFERENT version was left in place because it was
    /// installed after this process started (#6739): this process is the one
    /// the install replaced, and the marker protects the binary now on disk.
    KeptForLaterInstall { marker_version: String },
    /// No probation marker present.
    Nothing,
}

pub(crate) fn commit_probation_at(
    dir: &Path,
    current_version: &str,
    process_started_at_unix: Option<u64>,
) -> CommitOutcome {
    match read_probation_at(dir) {
        Some(state) if state.new_version == current_version => match remove_probation_at(dir) {
            Ok(()) => CommitOutcome::Committed,
            Err(e) => CommitOutcome::CommitFailed {
                marker_version: state.new_version,
                error: e.to_string(),
            },
        },
        // #6739: a marker for another version written AFTER this process
        // started belongs to an install that replaced this process's binary
        // while it ran (a manual `freenet update` inside the first
        // COMMIT_HEALTHY_UPTIME_SECS). It protects the binary on disk, which
        // has not run yet, so it is not stale. Equal seconds keep it: keeping a
        // stale marker costs at most its PROBATION_MAX_AGE_SECS TTL, removing a
        // live one leaves that release with no rollback at all. An unknown
        // start time clears it as before.
        Some(state)
            if process_started_at_unix
                .is_some_and(|started| started <= state.installed_at_unix) =>
        {
            CommitOutcome::KeptForLaterInstall {
                marker_version: state.new_version,
            }
        }
        Some(state) => {
            // Running a different version healthily than the marker describes,
            // and this process started after that marker was written: the
            // marker can no longer protect anything, so drop it.
            match remove_probation_at(dir) {
                Ok(()) => CommitOutcome::ClearedStale {
                    marker_version: state.new_version,
                },
                // NOT `CommitFailed`: the running version was never on
                // probation, and a marker naming another version cannot roll
                // this node back. Different facts, so a different line.
                Err(e) => CommitOutcome::StaleClearFailed {
                    marker_version: state.new_version,
                    error: e.to_string(),
                },
            }
        }
        None => CommitOutcome::Nothing,
    }
}

// ── Known-bad pin ──────────────────────────────────────────────────────────

pub(crate) fn pin_known_bad_at(dir: &Path, version: &str) -> Result<()> {
    atomic_write(&dir.join(KNOWN_BAD_FILE), format!("{version}\n").as_bytes())
}

pub(crate) fn read_known_bad_at(dir: &Path) -> Option<String> {
    let raw = std::fs::read_to_string(dir.join(KNOWN_BAD_FILE)).ok()?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

fn clear_known_bad_at(dir: &Path) {
    let _rm = std::fs::remove_file(dir.join(KNOWN_BAD_FILE));
}

/// Whether `version` is the locally pinned known-bad version that must not be
/// auto-(re)applied. Used by both the installer and the node's update checks.
pub fn is_version_pinned_bad(version: &str) -> bool {
    state_dir()
        .map(|d| is_version_pinned_bad_at(d.as_path(), version))
        .unwrap_or(false)
}

pub(crate) fn is_version_pinned_bad_at(dir: &Path, version: &str) -> bool {
    is_version_pinned_bad_at_time(dir, version, SystemTime::now())
}

/// How long a crash-loop known-bad pin refuses its version. The pin records a
/// crash loop on THIS host, which can come from the host rather than the
/// release (memory pressure, a full disk, a broken dependency at that moment).
/// An unbounded pin left such a node on the old version forever unless a newer
/// release appeared or an operator ran `freenet update --force`. After this
/// long the version is offered again; if it really is bad, the new install
/// goes on probation, crash-loops, rolls back and is pinned again, so a bad
/// release costs at most [`ROLLBACK_CRASH_THRESHOLD`] crashes per week.
pub(crate) const KNOWN_BAD_PIN_TTL: std::time::Duration =
    std::time::Duration::from_secs(7 * 24 * 3600);

/// [`is_version_pinned_bad_at`] at `now`. The pin's age is the file's
/// modification time: [`pin_known_bad_at`] writes a fresh file each time, and
/// the file stays a single version string because `nix/freenet-node.sh` reads
/// it as one. A pin older than [`KNOWN_BAD_PIN_TTL`], or dated more than that
/// into the future (an implausible clock), reads as not pinned. A pin whose
/// time cannot be read counts as pinned, which is the direction the pin
/// existed to fail in. This only reads: a deferred check (the node deciding
/// whether to exit for an update, a report) must not change state. An expired
/// file is removed when an install of a version actually begins, by
/// [`begin_probation_at`], which `freenet update` runs after the new binary has
/// replaced the old one. It is skipped when no known-good snapshot could be
/// taken, so in that case an expired pin can remain on disk; this check still
/// reads it as expired. A failure before the replacement keeps the pin.
pub(crate) fn is_version_pinned_bad_at_time(dir: &Path, version: &str, now: SystemTime) -> bool {
    if read_known_bad_at(dir).as_deref() != Some(version) {
        return false;
    }
    match known_bad_pin_age(dir, now) {
        Some(PinAge::Within) | None => true,
        // Dated in the future: tolerate a clock that moved back a little. A
        // pin dated further ahead than its TTL (a clock that was wrong when it
        // was written, such as a board with no RTC booting at 1970) cannot
        // hold the version forever, so it reads as not pinned.
        Some(PinAge::FutureWithinTtl) => true,
        Some(PinAge::FutureBeyondTtl) | Some(PinAge::Expired) => false,
    }
}

enum PinAge {
    Within,
    Expired,
    FutureWithinTtl,
    FutureBeyondTtl,
}

fn known_bad_pin_age(dir: &Path, now: SystemTime) -> Option<PinAge> {
    let pinned_at = std::fs::metadata(dir.join(KNOWN_BAD_FILE))
        .and_then(|m| m.modified())
        .ok()?;
    Some(match now.duration_since(pinned_at) {
        Ok(age) if age < KNOWN_BAD_PIN_TTL => PinAge::Within,
        Ok(_) => PinAge::Expired,
        Err(ahead) if ahead.duration() <= KNOWN_BAD_PIN_TTL => PinAge::FutureWithinTtl,
        Err(_) => PinAge::FutureBeyondTtl,
    })
}

// ── Per-target-version install-failure gate ────────────────────────────────
//
// Distinct from the crash-loop known-bad pin above: the pin fires when an
// already-INSTALLED version crash-loops, whereas this gate fires when a version
// repeatedly FAILS TO INSTALL (checksum / signature / download / extract). The
// #4586 fail-closed checksum gate turned a bad-manifest install from a
// self-terminating failure into a NON-counting one (it is classified
// `OtherFailure` => `NoChange`, so it never trips the #3934 lockout), which left
// the node free to loop: detect newer X → exit 42 → `freenet update` → install
// fails the gate → no install → re-detect → exit 42 → … forever.
//
// This gate breaks that loop. Each failed install of a target version increments
// a persisted per-version counter; once the SAME version has failed
// [`INSTALL_FAILURE_GATE_THRESHOLD`] times it is gated, and both the node's
// update detection and the installer stop acting on it until a STRICTLY-NEWER
// version appears, or [`INSTALL_FAILURE_GATE_TTL`] passes after its last failure
// (so assets corrected under the same tag are tried again). Like the pin, the gate is keyed by exact version string, so a
// newer release (a fix) never matches and installs normally.
//
// Degrade-safe (NOT fail-closed like the rate-limit bucket): a missing or
// corrupt gate file reads as "not gated". Treating a corrupt file as "gate
// everything" could brick auto-update entirely (we would not know which version
// to exempt), so the conservative choice here is the opposite of the bucket's —
// the GitHub-spam dimension is already bounded by the rate-limit bucket, and
// atomic tmp+rename writes make corruption unlikely in the first place.

/// Consecutive failed installs of the SAME target version before that version is
/// gated out of the node's update detection and the installer. Mirrors the spirit
/// of [`ROLLBACK_CRASH_THRESHOLD`] (three confirmations: one is noise, two could
/// be unlucky, by the third the version is demonstrably not installable here).
pub(crate) const INSTALL_FAILURE_GATE_THRESHOLD: u32 = 3;

/// How long a gated version stays gated after its most recent failure. The
/// failures it counts are a checksum mismatch or an invalid signature, and a
/// release's assets can be corrected by re-uploading them under the same tag;
/// a gate keyed only on the version string would never try the corrected
/// assets. After this long one more attempt is made. If it fails too, the
/// count is still at the threshold and the gate closes again for another
/// period, so a genuinely bad release costs one attempt a day.
pub(crate) const INSTALL_FAILURE_GATE_TTL: std::time::Duration =
    std::time::Duration::from_secs(24 * 3600);

/// Per-target-version install-failure record (JSON: version + consecutive count).
const INSTALL_FAILURES_FILE: &str = "install_failures.json";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct InstallFailureState {
    /// The target version whose install has been failing.
    pub version: String,
    /// Consecutive failed installs of that version.
    pub count: u32,
    /// Unix seconds of the most recent failure. Records written before this
    /// field existed read as 0, so an existing gate expires and the version
    /// gets one more attempt.
    #[serde(default)]
    pub last_failure_unix: u64,
}

pub(crate) fn read_install_failures_at(dir: &Path) -> Option<InstallFailureState> {
    let raw = std::fs::read_to_string(dir.join(INSTALL_FAILURES_FILE)).ok()?;
    serde_json::from_str(&raw).ok()
}

pub(crate) fn write_install_failures_at(dir: &Path, state: &InstallFailureState) -> Result<()> {
    let raw = serde_json::to_vec(state).context("serialize install-failure state")?;
    atomic_write(&dir.join(INSTALL_FAILURES_FILE), &raw)
}

fn clear_install_failures_at(dir: &Path) {
    let _rm = std::fs::remove_file(dir.join(INSTALL_FAILURES_FILE));
}

/// Record one failed install of `version`. If the record is for a different
/// version (e.g. a newer release became the target), it RESETS to track the new
/// version with a count of 1 — so an old gated version never blocks a new one,
/// and a transient failure of a new version starts its own count.
pub(crate) fn record_install_failure_at(dir: &Path, version: &str) {
    let next = match read_install_failures_at(dir) {
        Some(prev) if prev.version == version => InstallFailureState {
            version: version.to_string(),
            count: prev.count.saturating_add(1),
            last_failure_unix: now_unix(),
        },
        _ => InstallFailureState {
            version: version.to_string(),
            count: 1,
            last_failure_unix: now_unix(),
        },
    };
    if let Err(e) = write_install_failures_at(dir, &next) {
        // Best-effort: if we cannot persist the counter the gate simply will not
        // engage for this version, and the rate-limit bucket still bounds the
        // GitHub load. Surface it for diagnosis rather than failing the update.
        tracing::warn!(
            version,
            error = %e,
            "Failed to persist per-version install-failure counter (#4073)"
        );
    }
}

/// Record one failed install of `version` against the shared state directory.
pub fn record_install_failure(version: &str) {
    if let Some(dir) = state_dir() {
        record_install_failure_at(&dir, version);
    }
}

/// Clear the install-failure counter (called after a successful install / when
/// the node is confirmed already up to date — we have moved forward).
pub fn clear_install_failures() {
    if let Some(dir) = state_dir() {
        clear_install_failures_at(&dir);
    }
}

/// Whether `version` is currently gated by repeated install failures: the stored
/// record is for this exact version AND has reached the threshold. A
/// strictly-newer version never matches (different string), so a fix is never
/// blocked. Degrade-safe: missing/corrupt record => not gated.
pub(crate) fn is_version_install_gated_at(dir: &Path, version: &str) -> bool {
    is_version_install_gated_at_time(dir, version, now_unix())
}

/// [`is_version_install_gated_at`] at `now_unix`. The gate holds for
/// [`INSTALL_FAILURE_GATE_TTL`] after the most recent failure. A failure time
/// more than that ahead of the clock is implausible and reads as expired, so a
/// bad clock cannot hold the gate shut.
pub(crate) fn is_version_install_gated_at_time(dir: &Path, version: &str, now_unix: u64) -> bool {
    let Some(state) = read_install_failures_at(dir) else {
        return false;
    };
    if state.version != version || state.count < INSTALL_FAILURE_GATE_THRESHOLD {
        return false;
    }
    let ttl = INSTALL_FAILURE_GATE_TTL.as_secs();
    if state.last_failure_unix > now_unix.saturating_add(ttl) {
        return false;
    }
    now_unix < state.last_failure_unix.saturating_add(ttl)
}

/// Whether `version` is install-gated against the shared state directory.
pub fn is_version_install_gated(version: &str) -> bool {
    state_dir()
        .map(|d| is_version_install_gated_at(d.as_path(), version))
        .unwrap_or(false)
}

// ── Per-target-version update cooldown (#5799) ─────────────────────────────
//
// The install gate above deliberately ignores TRANSIENT failures, because
// gating on them would permanently suppress a good release after a brief
// outage. Ignoring them entirely left nothing to stop the loop on a network
// where GitHub downloads keep failing: detect X, exit 42, the download fails,
// restart on the old binary, detect X, exit 42, every few minutes (#5799).
//
// This record is the time-bounded answer. A failure to fetch X, by the node or
// by the updater, records X with a retry time; until then nothing asks GitHub
// about X or exits for it. The wait is 1 h, then 2 h, then 4 h at most, each
// ±20%. It always expires, a failure of a different release replaces it with
// a fresh count, and a successful install clears it. A missing, corrupt or implausible record reads
// as no cooldown: the worst that costs is one attempt, the behaviour before.

/// The wait after the first failure to fetch a release.
pub(crate) const UPDATE_COOLDOWN_BASE: std::time::Duration = std::time::Duration::from_secs(3600);
/// The longest wait, from the third consecutive failure on.
pub(crate) const UPDATE_COOLDOWN_MAX: std::time::Duration =
    std::time::Duration::from_secs(4 * 3600);
/// Fraction by which each wait is randomly shortened or lengthened.
const UPDATE_COOLDOWN_JITTER: f64 = 0.2;
/// How long after its retry time a record's failures stop counting toward
/// the fallback. A failure that old says nothing about the network now, and
/// counting it could send a node that tries only now and then straight to
/// the fallback on its first new failure. Two days, not one: a #3934
/// locked-out node attempts about once a day plus the re-poll's lag, so a
/// one-day expiry would rarely let its failures add up to the fallback.
const UPDATE_FAILURES_EXPIRE_AFTER: std::time::Duration = std::time::Duration::from_secs(48 * 3600);
const UPDATE_COOLDOWN_FILE: &str = "update_cooldown.json";
/// Longest error text kept, so the record `freenet service report` reads
/// stays small.
const UPDATE_COOLDOWN_ERROR_MAX_CHARS: usize = 500;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct UpdateCooldownState {
    /// The release that could not be fetched.
    pub version: String,
    /// Consecutive failures of that release.
    pub failures: u32,
    /// Unix seconds of the last failure.
    pub failed_at_unix: u64,
    /// Unix seconds before which nothing asks GitHub about, or exits for,
    /// `version`. Stored rather than derived so its jitter is stable.
    pub retry_at_unix: u64,
    /// The last failure, for `freenet service report`. A hold keeps it.
    pub last_error: String,
    /// Why the release was last held without a failure being counted (an
    /// updater run that attempted no download, an empty poll bucket), if the
    /// latest write was such a hold.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hold_reason: Option<String>,
    /// Written by the node as it exits for the updater: the attempt is
    /// counted in case the updater never reports, and the updater's own
    /// outcome for the same attempt replaces it rather than counting again.
    /// Every other write clears it, a hold included: a hold is a report on
    /// the attempt, so the next failure is a new attempt and counts.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub provisional: bool,
}

/// The wait after the `failures`-th consecutive failure, given a uniform
/// sample `rand_unit` in `[0, 1]`: 1 h, 2 h, then 4 h, each ±20%.
pub(crate) fn update_cooldown_delay(failures: u32, rand_unit: f64) -> std::time::Duration {
    let doublings = failures.saturating_sub(1).min(8);
    let base = UPDATE_COOLDOWN_BASE
        .saturating_mul(1u32 << doublings)
        .min(UPDATE_COOLDOWN_MAX);
    let factor =
        1.0 - UPDATE_COOLDOWN_JITTER + 2.0 * UPDATE_COOLDOWN_JITTER * rand_unit.clamp(0.0, 1.0);
    base.mul_f64(factor)
}

pub(crate) fn read_update_cooldown_at(dir: &Path) -> Option<UpdateCooldownState> {
    let raw = std::fs::read_to_string(dir.join(UPDATE_COOLDOWN_FILE)).ok()?;
    serde_json::from_str(&raw).ok()
}

fn unix_secs(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// The failures of `prev` that still count at `now`: none once its retry time
/// is more than [`UPDATE_FAILURES_EXPIRE_AFTER`] in the past.
fn live_failures(prev: &UpdateCooldownState, now: SystemTime) -> u32 {
    let expired = unix_secs(now)
        > prev
            .retry_at_unix
            .saturating_add(UPDATE_FAILURES_EXPIRE_AFTER.as_secs());
    if expired { 0 } else { prev.failures }
}

/// Write a record for `version` at `failures`, waiting from `now`. `false`
/// when it could not be written.
fn write_update_cooldown_at(
    dir: &Path,
    version: &str,
    failures: u32,
    (error, hold_reason): (&str, Option<&str>),
    (now, rand_unit): (SystemTime, f64),
    provisional: bool,
) -> bool {
    let now_unix = unix_secs(now);
    let bounded =
        |text: &str| -> String { text.chars().take(UPDATE_COOLDOWN_ERROR_MAX_CHARS).collect() };
    store_update_cooldown_at(
        dir,
        &UpdateCooldownState {
            version: version.to_string(),
            failures,
            failed_at_unix: now_unix,
            retry_at_unix: now_unix
                .saturating_add(update_cooldown_delay(failures, rand_unit).as_secs()),
            last_error: bounded(error),
            hold_reason: hold_reason.map(bounded),
            provisional,
        },
    )
}

/// Write `state` as the record. `false` when it could not be written.
fn store_update_cooldown_at(dir: &Path, state: &UpdateCooldownState) -> bool {
    let written = serde_json::to_vec(state)
        .context("serialize update cooldown")
        .and_then(|raw| atomic_write_record(&dir.join(UPDATE_COOLDOWN_FILE), &raw));
    if let Err(e) = &written {
        tracing::warn!(version = %state.version, error = %e, "Failed to persist the update cooldown (#5799)");
    }
    written.is_ok()
}

/// Record a failure to fetch `version` and return the consecutive failure
/// count, this one included (failures whose retry time is more than two
/// days past no longer count). Every failure writes a cooldown for the release
/// that actually failed: a record for any other release (or the
/// [`UNKNOWN_RELEASE`] sentinel) is replaced, starting the count at 1. Keeping
/// another release's record instead would leave the failing one with no
/// cooldown at all: after a recorded release is withdrawn, the older latest
/// release would be retried back to back, and with the withdrawn release's
/// count at the fallback every failure would exit (#5799).
///
/// `None` when it could not be written. Callers then exit for the update (fail
/// open): an unrecorded failure would never count toward the fallback, and the
/// node could stay on its old binary for good.
///
/// A failure for the release of a provisional record (see
/// [`record_provisional_failure_at`]) is that same attempt's outcome: it
/// replaces the record at its count instead of counting again.
pub(crate) fn record_update_failure_at(
    dir: &Path,
    version: &str,
    error: &str,
    now: SystemTime,
    rand_unit: f64,
) -> Option<u32> {
    record_failure_with(dir, version, error, (now, rand_unit), false)
}

/// [`record_update_failure_at`] for the node exiting for the updater: the
/// attempt counts now, in case the updater is killed before it reports, and
/// the record is marked provisional so the updater's outcome replaces it.
pub(crate) fn record_provisional_failure_at(
    dir: &Path,
    version: &str,
    error: &str,
    now: SystemTime,
    rand_unit: f64,
) -> Option<u32> {
    record_failure_with(dir, version, error, (now, rand_unit), true)
}

fn record_failure_with(
    dir: &Path,
    version: &str,
    error: &str,
    (now, rand_unit): (SystemTime, f64),
    provisional: bool,
) -> Option<u32> {
    with_record_lock(dir, || {
        let failures = match read_update_cooldown_at(dir) {
            // The updater reporting on the attempt the node already counted.
            Some(prev) if prev.version == version && prev.provisional && !provisional => {
                live_failures(&prev, now).max(1)
            }
            Some(prev) if prev.version == version => live_failures(&prev, now).saturating_add(1),
            _ => 1,
        };
        // One write, flag included: a second write setting the flag could fail
        // after the first succeeded, leaving a counted record the updater's
        // outcome would count again.
        write_update_cooldown_at(
            dir,
            version,
            failures,
            (error, None),
            (now, rand_unit),
            provisional,
        )
        .then_some(failures)
    })
}

/// Where the record lock lives, beside the records it guards.
const RECORD_LOCK_FILE: &str = "update_records.lock";
/// How long a writer waits for the record lock before going ahead without
/// it. Holders only read and rewrite a small file, so this is only reached if
/// one is wedged; losing one update to a race then costs one attempt. Short,
/// because the wait blocks its thread and staging writes from async code.
const RECORD_LOCK_WAIT: std::time::Duration = std::time::Duration::from_millis(100);

/// Run `f`, a read-modify-write of the records in `dir`, with them locked
/// against every other writer: other threads by a mutex, other processes (the
/// node, the updater, a tray "Check for Updates") by a POSIX record lock on
/// [`RECORD_LOCK_FILE`]. Unlocked, concurrent writers lose each other's
/// increments. Fails open: if the lock cannot be taken within
/// [`RECORD_LOCK_WAIT`], or at all, `f` runs anyway.
pub(crate) fn with_record_lock<T>(dir: &Path, f: impl FnOnce() -> T) -> T {
    // Serialises this process's writers, which a record lock cannot, and
    // keeps at most one descriptor of the lock file open here: closing a
    // second one would release the lock.
    static IN_PROCESS: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _thread = IN_PROCESS.lock().unwrap_or_else(|e| e.into_inner());
    let _process = lock_records(dir);
    #[cfg(test)]
    LAST_RECORD_LOCK_TAKEN.with(|taken| taken.set(Some(_process.is_some())));
    f()
}

#[cfg(test)]
thread_local! {
    /// Run on this thread each time a record writer finds the lock busy, so a
    /// test can release the holder at that moment, whatever else delayed
    /// the writer.
    static ON_BUSY_RECORD_LOCK: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
        std::cell::RefCell::new(None);
    /// Whether this thread's last record writer got the lock.
    static LAST_RECORD_LOCK_TAKEN: std::cell::Cell<Option<bool>> =
        const { std::cell::Cell::new(None) };
}

fn lock_records(dir: &Path) -> Option<std::fs::File> {
    std::fs::create_dir_all(dir).ok()?;
    let mut opts = std::fs::OpenOptions::new();
    opts.create(true).truncate(false).write(true);
    #[cfg(unix)]
    {
        // A symlink at the lock's name is refused, not opened and locked.
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW);
    }
    let file = opts.open(dir.join(RECORD_LOCK_FILE)).ok()?;
    // Bounded by time slept rather than a clock reading: crates/core may not
    // read `Instant::now()` outside a TimeSource (DST rule lint), and this
    // bound needs no precision.
    const POLL: std::time::Duration = std::time::Duration::from_millis(10);
    let mut slept = std::time::Duration::ZERO;
    loop {
        match try_lock_file(&file) {
            Ok(true) => return Some(file),
            Ok(false) if slept < RECORD_LOCK_WAIT => {
                #[cfg(test)]
                ON_BUSY_RECORD_LOCK.with(|hook| {
                    if let Some(hook) = hook.borrow_mut().as_mut() {
                        hook();
                    }
                });
                std::thread::sleep(POLL);
                slept += POLL;
            }
            Ok(false) => {
                tracing::warn!("Update records stayed locked by another process; writing anyway");
                return None;
            }
            Err(e) => {
                tracing::warn!(error = %e, "Cannot lock the update records; writing anyway");
                return None;
            }
        }
    }
}

/// Make sure `version` is held WITHOUT counting a failure, for updater runs
/// that gave up before attempting a download (a cached GitHub cooldown, an
/// empty install bucket, a rate limit, a failed tag probe). The supervisor runs
/// `freenet update` after every non-clean exit, crashes included, so counting
/// these would walk a crash-looping node to the fallback without a single
/// download. A live record keeps its retry time and count and takes the new
/// reason, and stops being provisional; an expired one gets a fresh wait at
/// its count (zero once its failures no longer count), keeping its last real
/// error; with none, or one for another
/// release, a hold at zero failures is written for `version`, so the release
/// held is always the one on record.
pub(crate) fn hold_update_without_counting_at(
    dir: &Path,
    version: &str,
    reason: &str,
    now: SystemTime,
    rand_unit: f64,
) {
    with_record_lock(dir, || {
        let (failures, last_error) = match read_update_cooldown_at(dir) {
            Some(prev) if prev.version == version => {
                if update_cooldown_remaining_at(dir, version, now).is_some() {
                    // Live: keep its retry time and count, but say why it
                    // is held now (the reason a run's first hold gave is
                    // replaced by the one its outcome gives). A hold is a
                    // report on the attempt, so a provisional record is
                    // provisional no longer: the next failure is a new
                    // attempt and counts.
                    store_update_cooldown_at(
                        dir,
                        &UpdateCooldownState {
                            provisional: false,
                            hold_reason: Some(
                                reason
                                    .chars()
                                    .take(UPDATE_COOLDOWN_ERROR_MAX_CHARS)
                                    .collect(),
                            ),
                            ..prev
                        },
                    );
                    return;
                }
                (live_failures(&prev, now), prev.last_error)
            }
            _ => (0, String::new()),
        };
        write_update_cooldown_at(
            dir,
            version,
            failures,
            (&last_error, Some(reason)),
            (now, rand_unit),
            false,
        );
    });
}

/// Hold `version` without counting a failure until `until` (when the node's
/// download budget is whole again), though never more than the longest
/// cooldown from `now`: a retry time beyond that reads as a bogus record. A
/// trigger that wakes before `until` finds the budget still spent and holds
/// again, without a request. A live record for the release keeps the later
/// retry time; its count and last real error are kept.
pub(crate) fn hold_update_until_at(
    dir: &Path,
    version: &str,
    reason: &str,
    until: SystemTime,
    now: SystemTime,
) {
    with_record_lock(dir, || {
        let latest = now.checked_add(UPDATE_COOLDOWN_MAX).unwrap_or(now);
        let mut retry_at_unix = unix_secs(until.clamp(now, latest));
        let (failures, last_error) = match read_update_cooldown_at(dir) {
            Some(prev) if prev.version == version => {
                if update_cooldown_remaining_at(dir, version, now).is_some() {
                    retry_at_unix = retry_at_unix.max(prev.retry_at_unix);
                }
                (live_failures(&prev, now), prev.last_error)
            }
            _ => (0, String::new()),
        };
        store_update_cooldown_at(
            dir,
            &UpdateCooldownState {
                version: version.to_string(),
                failures,
                failed_at_unix: unix_secs(now),
                retry_at_unix,
                last_error,
                hold_reason: Some(
                    reason
                        .chars()
                        .take(UPDATE_COOLDOWN_ERROR_MAX_CHARS)
                        .collect(),
                ),
                provisional: false,
            },
        );
    });
}

/// [`hold_update_without_counting_at`] against the shared state directory.
pub fn hold_update_without_counting(version: &str, error: &str) {
    let rand_unit = freenet::config::GlobalRng::random_range(0.0_f64..1.0);
    if let Some(dir) = state_dir() {
        hold_update_without_counting_at(&dir, version, error, SystemTime::now(), rand_unit);
    }
}

/// How long until `version` may be tried again, or `None` when it is not
/// cooling down. A retry time further out than the longest possible wait is a
/// bogus record (a clock that jumped, a hand edit), and is ignored.
pub(crate) fn update_cooldown_remaining_at(
    dir: &Path,
    version: &str,
    now: SystemTime,
) -> Option<std::time::Duration> {
    let state = read_update_cooldown_at(dir).filter(|s| s.version == version)?;
    let retry_at = UNIX_EPOCH.checked_add(std::time::Duration::from_secs(state.retry_at_unix))?;
    let remaining = retry_at.duration_since(now).ok()?;
    let longest = UPDATE_COOLDOWN_MAX.mul_f64(1.0 + UPDATE_COOLDOWN_JITTER);
    (!remaining.is_zero() && remaining <= longest).then_some(remaining)
}

/// The release cooling down, and for how long, if it is newer than
/// `current_version`. This is what the update triggers check before they ask
/// GitHub anything: they would find that same release. A release this node
/// has blocked (#4073: pinned known-bad, or install-gated) holds nothing:
/// no trigger acts on it, and a fixed release must be found promptly.
pub(crate) fn update_cooldown_pending_at(
    dir: &Path,
    current_version: &str,
    now: SystemTime,
) -> Option<(String, std::time::Duration)> {
    let state = read_update_cooldown_at(dir)?;
    if is_not_newer(&state.version, current_version)
        || is_version_pinned_bad_at(dir, &state.version)
        || is_version_install_gated_at(dir, &state.version)
    {
        return None;
    }
    let remaining = update_cooldown_remaining_at(dir, &state.version, now)?;
    Some((state.version, remaining))
}

/// The release a failed tag lookup that named no version counts against when
/// nothing newer is on record (#5799). Not a version, so it counts as newer
/// than any (see [`is_not_newer`]): every trigger holds while it cools down.
/// Any real release's record replaces it.
pub(crate) const UNKNOWN_RELEASE: &str = "the latest release";

/// Remove the record if `stale` says its release can no longer be installed:
/// a tag lookup has just succeeded, so there is no unknown release
/// ([`UNKNOWN_RELEASE`]) left to wait for, and a release at or below the
/// current version, blocked by #4073, or newer than the latest (withdrawn) is
/// not worth waiting for either.
pub(crate) fn clear_stale_update_record_at(dir: &Path, stale: impl Fn(&str) -> bool) {
    with_record_lock(dir, || {
        if read_update_cooldown_at(dir).is_some_and(|state| stale(&state.version)) {
            let _rm = std::fs::remove_file(dir.join(UPDATE_COOLDOWN_FILE));
        }
    });
}

/// The release on record, cooling down or not, if it is newer than
/// `current_version` (the sentinel [`UNKNOWN_RELEASE`] included) and not
/// `blocked`.
pub(crate) fn recorded_newer_release_at(
    dir: &Path,
    current_version: &str,
    blocked: impl Fn(&str) -> bool,
) -> Option<String> {
    read_update_cooldown_at(dir)
        .filter(|state| !is_not_newer(&state.version, current_version) && !blocked(&state.version))
        .map(|state| state.version)
}

/// [`update_cooldown_pending_at`] against the shared state directory.
pub fn update_cooldown_pending(current_version: &str) -> Option<(String, std::time::Duration)> {
    state_dir().and_then(|dir| update_cooldown_pending_at(&dir, current_version, SystemTime::now()))
}

/// Whether `version` is not newer than `current` (semver). Unparseable
/// versions count as newer, so a record is never silently dropped.
fn is_not_newer(version: &str, current: &str) -> bool {
    semver::Version::parse(version)
        .ok()
        .zip(semver::Version::parse(current).ok())
        .is_some_and(|(version, current)| version <= current)
}

pub(crate) fn clear_update_cooldown_at(dir: &Path) {
    with_record_lock(dir, || {
        let _rm = std::fs::remove_file(dir.join(UPDATE_COOLDOWN_FILE));
    });
}

/// Clear the cooldown (after a successful install, or when already up to date).
pub fn clear_update_cooldown() {
    if let Some(dir) = state_dir() {
        clear_update_cooldown_at(&dir);
    }
}

/// One line for `freenet service report`, or `None` when nothing is pending.
pub(crate) fn update_cooldown_summary_at(
    dir: &Path,
    current_version: &str,
    now: SystemTime,
) -> Option<String> {
    let state = read_update_cooldown_at(dir)?;
    if is_not_newer(&state.version, current_version) {
        return None;
    }
    let now_secs = now
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let wait = if is_version_install_gated_at_time(dir, &state.version, now_secs)
        || is_version_pinned_bad_at_time(dir, &state.version, now)
    {
        "auto-update will not retry it: it is blocked by repeated install failures or a \
         crash-loop rollback (#4073); run `freenet update --force` to override"
            .to_string()
    } else {
        match update_cooldown_remaining_at(dir, &state.version, now) {
            Some(left) => format!("next attempt in {} min", left.as_secs().div_ceil(60)),
            None => "cooldown over, the next update check may try again".to_string(),
        }
    };
    let held = state
        .hold_reason
        .as_deref()
        .map(|reason| format!(" Then held without counting: {reason}"))
        .unwrap_or_default();
    Some(if state.failures == 0 {
        format!(
            "Update to {} is on hold, with no failed download yet ({wait}).{held}",
            state.version
        )
    } else {
        format!(
            "Update to {} failed {} time(s) in a row ({wait}). Last error: {}{held}",
            state.version, state.failures, state.last_error
        )
    })
}

/// [`update_cooldown_summary_at`] against the shared state directory.
pub fn update_cooldown_summary(current_version: &str) -> Option<String> {
    state_dir().and_then(|dir| update_cooldown_summary_at(&dir, current_version, SystemTime::now()))
}

// ── Hard ceiling on release downloads (#5799) ──────────────────────────────
//
// Independent of the cooldown above, so a bug in it cannot turn the fleet's
// downloads into a flood that GitHub throttles. Staging and the updater
// together receive at most `DOWNLOAD_BYTES_PER_DAY` bytes of release archives
// per node in a fixed window of `DOWNLOAD_WINDOW` from the first byte charged,
// whichever releases they are for: a per-release allowance would start afresh
// each time the target release changed. It counts bytes received, not runs:
// an attempt that fails early costs next to nothing, and staging resumes a
// partial download rather than fetching it again, so the normal schedule
// (runs at 0, 1 h and 3 h, then about every 4 h) stays far below it, however
// long an outage lasts. It binds only when downloads keep starting over: a
// server ignoring the resume, or connections dropping after most of an
// archive, including the updater's downloads, which always start from zero.
// Every staging run also spends one token from the node's GitHub poll bucket
// (#4073), which bounds the requests.
//
// Both reads and writes fail OPEN: an unreadable record counts as nothing
// spent, and a spend that cannot be written is lost. The poll bucket still
// bounds the requests, and a budget that failed closed could hold an update
// back indefinitely.
//
// Accounting caveats, all bounded:
// - Each download is charged its expected size before its body, then
//   reconciled to the bytes received. A killed run keeps its pre-charge, and
//   a resumed download is charged again for what it re-fetches, so the
//   ledger over-counts rather than under-counts.
// - A download of unknown size is charged at most `MAX_UNKNOWN_DOWNLOAD`.
// - A refund that lands after the window rolled over is taken from the new
//   window, under-counting it by at most one download.
// - Manual and `--force` updater runs are charged but never refused.
// - The record lock is cross-process on unix only; on Windows a concurrent
//   tray and node write can lose one adjustment.

/// Bytes of release archives staging and the updater together may receive
/// per node per window: room for the macOS app bundle's DMG, the largest
/// download, several times over, and for about eight of the ~41 MiB freenet
/// and fdev archive sets.
pub(crate) const DOWNLOAD_BYTES_PER_DAY: u64 = 320 * 1024 * 1024;
const DOWNLOAD_WINDOW: std::time::Duration = std::time::Duration::from_secs(24 * 3600);
const DOWNLOAD_BUDGET_FILE: &str = "download_budget.json";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct DownloadBudget {
    window_start_unix: u64,
    bytes: u64,
}

/// The current window's record, if there is a readable one.
fn download_budget_at(dir: &Path, now_unix: u64) -> Option<DownloadBudget> {
    std::fs::read_to_string(dir.join(DOWNLOAD_BUDGET_FILE))
        .ok()
        .and_then(|raw| serde_json::from_str::<DownloadBudget>(&raw).ok())
        .filter(|d| {
            d.window_start_unix <= now_unix
                && now_unix - d.window_start_unix < DOWNLOAD_WINDOW.as_secs()
        })
}

/// Bytes of release archives charged in the current window. Zero when the
/// record is missing, unreadable, or from another window (including one dated
/// in the future, after a clock step).
pub(crate) fn download_bytes_at(dir: &Path, now: SystemTime) -> u64 {
    download_budget_at(dir, unix_secs(now)).map_or(0, |d| d.bytes)
}

/// When the current window ends and the allowance is whole again, if bytes
/// have been charged in it.
pub(crate) fn download_window_end_at(dir: &Path, now: SystemTime) -> Option<SystemTime> {
    download_budget_at(dir, unix_secs(now))
        .map(|d| UNIX_EPOCH + std::time::Duration::from_secs(d.window_start_unix) + DOWNLOAD_WINDOW)
}

/// Charge `bytes` to the current window, starting a window when there is
/// none. A failure to write is logged and otherwise ignored (fail open).
pub(crate) fn charge_download_bytes_at(dir: &Path, bytes: u64, now: SystemTime) {
    if bytes > 0 {
        with_record_lock(dir, || adjust_download_bytes_locked(dir, bytes, 0, now));
    }
}

/// Give back `bytes` charged earlier in the current window, never below
/// zero: a download that received less than was charged for it.
pub(crate) fn refund_download_bytes_at(dir: &Path, bytes: u64, now: SystemTime) {
    if bytes > 0 {
        with_record_lock(dir, || adjust_download_bytes_locked(dir, 0, bytes, now));
    }
}

fn adjust_download_bytes_locked(dir: &Path, add: u64, remove: u64, now: SystemTime) {
    let now_unix = unix_secs(now);
    let next = match download_budget_at(dir, now_unix) {
        Some(d) => DownloadBudget {
            bytes: d.bytes.saturating_add(add).saturating_sub(remove),
            ..d
        },
        // A refund with no window open has nothing to give back to.
        None if add == 0 => return,
        None => DownloadBudget {
            window_start_unix: now_unix,
            bytes: add,
        },
    };
    let written = serde_json::to_vec(&next)
        .context("serialize the download budget")
        .and_then(|raw| atomic_write_record(&dir.join(DOWNLOAD_BUDGET_FILE), &raw));
    if let Err(e) = written {
        tracing::warn!(error = %e, "Failed to record downloaded bytes (#5799)");
    }
}

// ── Post-stop crash classification / handling / rollback ───────────────────

/// Read the raw post-stop status string the supervisor forwarded, if any. May
/// be a numeric exit code or a signal name; classified by [`classify_stop`].
pub fn post_stop_status_from_env() -> Option<String> {
    post_stop_status_from(std::env::var(POST_STOP_EXIT_CODE_ENV_VAR).ok().as_deref())
}

/// [`post_stop_status_from_env`] over the variable's raw value: an empty or
/// blank status is no status, so it never reads as a crash (#4073).
pub(crate) fn post_stop_status_from(raw: Option<&str>) -> Option<String> {
    let trimmed = raw?.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

/// Whether the supervisor passed the node's stop status at all, even an empty
/// one: systemd forwards an empty `$EXIT_STATUS` after a start timeout or when
/// there was no main process. Presence, not content, marks a `freenet update`
/// the supervisor started (#5799); [`post_stop_status_from_env`] still reads
/// an empty status as no crash.
pub fn post_stop_status_present() -> bool {
    post_stop_status_present_in(std::env::var_os(POST_STOP_EXIT_CODE_ENV_VAR).as_deref())
}

pub(crate) fn post_stop_status_present_in(raw: Option<&std::ffi::OsStr>) -> bool {
    raw.is_some()
}

/// Classify a forwarded post-stop status as a crash or not. See the module-level
/// "What counts as a crash" section for the full rationale, including why exit
/// 42 is never counted.
pub(crate) fn classify_stop(status: &str) -> StopClass {
    match status.trim() {
        // Clean / non-crash node exits:
        //   0  graceful shutdown
        //   2  EXIT_CODE_ALREADY_UP_TO_DATE (an updater code, not a node crash)
        //   43 EXIT_CODE_ALREADY_RUNNING (another instance holds the port)
        //   44 EXIT_CODE_BUNDLE_UPDATE_STAGED (internal updater code)
        "0" | "2" | "43" | "44" => StopClass::NotCrash,
        // 42 = FATAL_LISTENER_EXIT_CODE / update-needed. Treated as NOT a crash
        // everywhere: under the systemd fast-crash marker a real sub-60s crash
        // would be 45, so 42 is a voluntary forward-update; under the wrappers
        // 42 is ambiguous and we choose not-a-crash to avoid a spurious
        // backward rollback (see module docs).
        "42" => StopClass::NotCrash,
        // 46 = EXIT_CODE_UPDATE_TASK_ENDED: the update-check task panicked
        // (#5974). Not a crash: such a panic can come from the environment (a
        // malformed GitHub response, a corrupt state file) and would then recur
        // on every start of a good release, so counting it could roll back and
        // pin that release. Supervisors still restart the node with backoff;
        // where a post-stop `freenet update` runs for it (not after every exit
        // under the in-process wrapper, see the module docs), it takes the
        // ordinary update flow.
        "46" => StopClass::NotCrash,
        // 45 (fast crash), 1, 101, 134/137/139, signal names (SEGV/ABRT/KILL),
        // or any other/unrecognized status -> a crash.
        _ => StopClass::Crash,
    }
}

// ── Version of the process that stopped (#6700) ────────────────────────────

/// The environment variable systemd sets to a unit's invocation ID (systemd
/// 232 and later). systemd assigns a new ID every time it starts the unit,
/// including each automatic restart, and the unit's `ExecStopPost` commands
/// run with the ID of the main process that just stopped (measured on systemd
/// 255 with a `Restart=on-failure` unit: every restart had a fresh ID, and
/// each `ExecStopPost` saw the ID of the run it followed).
pub(crate) const INVOCATION_ID_ENV_VAR: &str = "INVOCATION_ID";

/// Record of the `freenet network` process a systemd unit started directly,
/// written by that process at start ([`record_running_node`]) and read once by
/// the post-stop `freenet update` of the same unit run
/// ([`take_running_node_record_at`]).
///
/// It exists because the post-stop run is the binary now ON DISK, which is not
/// the stopped process's binary after a manual `freenet update` replaced it
/// (#6700). Without it, a crash of the old process counts against the new
/// version's probation. Written with [`atomic_write_record`] (unique temporary
/// names) because two units sharing a state directory may both write it.
///
/// Two departures from the sibling records, both deliberate and both failing
/// toward counting the crash:
/// - It is written as the first act of `freenet network`, BEFORE the node
///   learns whether it holds its port, so that a crash anywhere in startup
///   finds a record. A duplicate start that loses with exit 43 therefore
///   replaces the running instance's record (unlike the #6664 opt-out record,
///   which a losing start must not write). The running instance's later crash
///   then finds no matching record and is counted, as before #6700.
/// - Removing it, at start and when the post-stop run consumes it, does not
///   take the record lock. Every interleaving of two units sharing a state
///   directory ends with a missing or non-matching record, which counts.
const RUNNING_NODE_FILE: &str = "running_node.json";

/// The contents of [`RUNNING_NODE_FILE`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RunningNodeRecord {
    /// `build_info::VERSION` of the process that wrote the record, the same
    /// string the probation marker's `new_version` is compared with.
    pub version: String,
    /// The systemd invocation ID of the unit run that started the process.
    pub invocation_id: String,
    /// Unix seconds when the process wrote the record.
    pub started_at_unix: u64,
}

/// Whether `id` looks like a systemd invocation ID: 32 LOWERCASE hex digits,
/// the only form systemd writes (`sd_id128_to_string`). Anything else,
/// including uppercase, is treated as no ID, so nothing is recorded or
/// matched and the crash counts as before.
fn is_invocation_id(id: &str) -> bool {
    id.len() == 32 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Whether a node start should write [`RUNNING_NODE_FILE`]: only when systemd
/// started this process directly as a unit's main process (its parent is
/// `systemd`, the system manager or a user manager) and gave it an invocation
/// ID.
///
/// The parent check is what makes the invocation ID identify ONE process. A
/// shell supervisor inside a unit (`nix/freenet-node.sh`) restarts the node
/// many times within one unit run, so every node it starts carries the same
/// ID, and a record left by an earlier node would be indistinguishable from
/// one written by the node that just stopped. Those supervisors write nothing
/// and keep the pre-#6700 behaviour. The match is on the parent's process
/// name, exactly `systemd`: a parent named `systemd-run` or any other
/// `systemd*` name does not qualify. (A node started BY `systemd-run` has the
/// manager as its parent and does qualify; its transient unit has no
/// `ExecStopPost`, so the record is never read, and the next qualifying start
/// removes it.)
pub(crate) fn should_record_running_node(
    invocation_id: Option<&str>,
    parent_name: Option<&str>,
) -> bool {
    invocation_id.is_some_and(is_invocation_id) && parent_name == Some("systemd")
}

/// A process name as read from `/proc/<pid>/comm`: the file ends in one
/// newline, which is not part of the name. Only the Linux parent lookup reads
/// `/proc`; the tests exercise it on every platform.
#[cfg(any(target_os = "linux", test))]
fn parse_comm(raw: &str) -> &str {
    raw.strip_suffix('\n').unwrap_or(raw)
}

/// The command name of this process's parent (`/proc/<ppid>/comm`), Linux only.
fn parent_process_name() -> Option<String> {
    #[cfg(target_os = "linux")]
    {
        let ppid = std::os::unix::process::parent_id();
        let comm = std::fs::read_to_string(format!("/proc/{ppid}/comm")).ok()?;
        Some(parse_comm(&comm).to_string())
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

/// Record this `freenet network` process's version for the post-stop run of
/// the same systemd unit run (#6700). A no-op unless
/// [`should_record_running_node`] holds.
///
/// Best effort: a missing record makes the post-stop run count a crash
/// exactly as it did before this record existed, so a failed write can only
/// fall back to that behaviour. The failure goes to stderr (the journal under
/// systemd) because this runs before the node installs its logger, where a
/// `tracing` event would be dropped.
pub fn record_running_node(version: &str) {
    let invocation_id = std::env::var(INVOCATION_ID_ENV_VAR).ok();
    let Some(dir) = state_dir() else {
        return;
    };
    if let Err(e) = record_running_node_with(
        &dir,
        version,
        invocation_id.as_deref(),
        parent_process_name().as_deref(),
        now_unix(),
    ) {
        announce(
            &mut std::io::stderr(),
            &format!(
                "Freenet {version}: could not record the running version for the update run \
                 systemd starts after this node stops ({e:#}). A crash of this process after \
                 a manual update will count against the newly installed version's \
                 post-update probation (#6700). Check the permissions and free space on the \
                 Freenet state directory."
            ),
        );
    }
}

/// [`record_running_node`] with its inputs explicit. `Ok(false)` when this
/// process does not qualify ([`should_record_running_node`]) and nothing was
/// touched, `Ok(true)` when the record was written.
///
/// Any record already present is removed BEFORE the new one is written. It
/// cannot be this process's own, and a record that a clean stop left behind
/// (the unit's `ExecStopPost` skips statuses 0 and 43 and an operator stop,
/// so nothing consumes it) must not outlive a start. Removing it first means
/// that when the write fails, which a full disk does while an unlink still
/// succeeds, the post-stop run finds no record and counts the crash, rather
/// than a stale one that could match if systemd ever reused an invocation ID.
/// A PID check against `$MAINPID` would also close that, but systemd does not
/// set `$MAINPID` for `ExecStopPost` (measured on systemd 255), so it is not
/// available where the record is read.
pub(crate) fn record_running_node_with(
    dir: &Path,
    version: &str,
    invocation_id: Option<&str>,
    parent_name: Option<&str>,
    now_unix_secs: u64,
) -> Result<bool> {
    let Some(invocation_id) =
        invocation_id.filter(|_| should_record_running_node(invocation_id, parent_name))
    else {
        return Ok(false);
    };
    replace_running_node_record(dir, || {
        record_running_node_at(dir, version, invocation_id, now_unix_secs)
    })?;
    Ok(true)
}

/// Remove any existing running-node record, then run `write`. Split out so a
/// failed write is testable: the old record must be gone even then.
fn replace_running_node_record(dir: &Path, write: impl FnOnce() -> Result<()>) -> Result<()> {
    match std::fs::remove_file(dir.join(RUNNING_NODE_FILE)) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e).context("remove the previous running-node record"),
    }
    write()
}

pub(crate) fn record_running_node_at(
    dir: &Path,
    version: &str,
    invocation_id: &str,
    now_unix_secs: u64,
) -> Result<()> {
    let record = RunningNodeRecord {
        version: version.to_string(),
        invocation_id: invocation_id.to_string(),
        started_at_unix: now_unix_secs,
    };
    let raw = serde_json::to_vec(&record).context("serialize running-node record")?;
    atomic_write_record(&dir.join(RUNNING_NODE_FILE), &raw)
}

/// The record of the process that just stopped, if `dir` holds one written
/// under `invocation_id`, the post-stop run's own systemd invocation ID.
///
/// A missing, unreadable or corrupt record, a record from another unit run, or
/// no invocation ID at all, all return `None`: the stopped process's version
/// is unknown and the caller counts the stop as before. A matching record is
/// removed (consumed), so it can describe at most one stop; if the removal
/// fails this also returns `None`, because a record that cannot be consumed
/// could be matched again.
///
/// The record is a hint, never authoritative: it can only stop a crash from
/// being counted, and only under the two conditions in [`handle_post_stop_at`].
pub(crate) fn take_running_node_record_at(
    dir: &Path,
    invocation_id: Option<&str>,
) -> Option<RunningNodeRecord> {
    let invocation_id = invocation_id.filter(|id| is_invocation_id(id))?;
    let path = dir.join(RUNNING_NODE_FILE);
    let raw = std::fs::read_to_string(&path).ok()?;
    let record: RunningNodeRecord = serde_json::from_str(&raw).ok()?;
    if record.invocation_id != invocation_id {
        return None;
    }
    std::fs::remove_file(&path).ok()?;
    Some(record)
}

/// Handle a post-stop `freenet update` invocation for crash-loop rollback.
///
/// `status` is the forwarded `$EXIT_STATUS`; `current_version` is the version
/// of the binary now on disk, which is the stopped process's binary unless an
/// install replaced it while that process ran (#6700). No network call is
/// made, so the crash count is recorded even when GitHub is unreachable.
pub(crate) fn handle_post_stop(status: &str, current_version: &str) -> PostStopOutcome {
    match state_dir() {
        Some(dir) => handle_post_stop_with(
            dir.as_path(),
            std::env::var(INVOCATION_ID_ENV_VAR).ok().as_deref(),
            status,
            current_version,
        ),
        None => PostStopOutcome::Proceed,
    }
}

/// [`handle_post_stop`] with the state dir and this run's invocation ID
/// explicit: takes (consumes) the stopped process's record, on every stop
/// status, then decides.
pub(crate) fn handle_post_stop_with(
    dir: &Path,
    invocation_id: Option<&str>,
    status: &str,
    current_version: &str,
) -> PostStopOutcome {
    let stopped = take_running_node_record_at(dir, invocation_id);
    handle_post_stop_at(dir, status, current_version, stopped.as_ref())
}

/// `stopped` is the record the stopped process wrote at start
/// ([`take_running_node_record_at`]), or `None` when its version is unknown.
pub(crate) fn handle_post_stop_at(
    dir: &Path,
    status: &str,
    current_version: &str,
    stopped: Option<&RunningNodeRecord>,
) -> PostStopOutcome {
    // Stale-marker GC runs BEFORE the crash classification, on every stop
    // status (#6667): the in-process wrapper starts this run whenever an
    // unexpired marker exists, so a stale marker kept by a not-a-crash stop
    // would send every later stop down the probation path.
    let mut marker = read_probation_at(dir);
    if let Some(state) = &mut marker {
        let now = now_unix();
        // A marker for a different version than the one that just stopped is
        // stale (e.g. an external install changed the binary). GC discipline
        // (S5): one past the max age means the version has been around far
        // longer than any boot-wedge would survive, so a much-later transient
        // crash must not roll it back.
        //
        // A failed unlink is tolerable HERE, unlike in `commit_probation_at`:
        // nothing is announced, and the next stop re-reads the marker and takes
        // this same branch again, so the removal effectively retries. Reporting
        // it would need an output channel this process does not have — see #5244.
        if state.new_version != current_version || probation_expired(state, now) {
            let _retried_next_stop = remove_probation_at(dir);
            return PostStopOutcome::Proceed;
        }
        // An install time implausibly far ahead of the clock (a corrupt value,
        // or a clock reset by more than a day) is re-stamped to now, keeping the
        // crash count and rollback target: protection lasts at most one more max
        // age, not forever. Best effort; a failed write is retried on the next
        // stop. See PROBATION_RESTAMP_AHEAD_SECS for why the bar is a day.
        if state.installed_at_unix > now.saturating_add(PROBATION_RESTAMP_AHEAD_SECS) {
            state.installed_at_unix = now;
            let _retried_next_stop = write_probation_at(dir, state);
        }
    }

    // A clean or voluntary-update stop is never a crash: run the normal flow
    // (which, for a real update-needed 42, performs the forward update).
    if classify_stop(status) == StopClass::NotCrash {
        return PostStopOutcome::Proceed;
    }

    let Some(mut state) = marker else {
        // Crash of a version that is NOT on probation (e.g. a long-running,
        // committed version hit a transient fault): let the caller run the
        // ordinary update flow (#4549 self-heal), don't roll back.
        return PostStopOutcome::Proceed;
    };

    // #6700: `current_version` is the binary on disk. After an install that
    // replaced a RUNNING process, the process that stopped is the old one, and
    // its crash says nothing about the version on probation, which never ran.
    // Both conditions must hold: the stopped process ran another version, and
    // it started no later than the install (the process an install replaces
    // started before it). Anything else, including no record at all, counts
    // the crash as before. The marker is left untouched so the new version's
    // own probation proceeds normally.
    if let Some(stopped) = stopped {
        if stopped.version != state.new_version
            && stopped.started_at_unix <= state.installed_at_unix
        {
            return PostStopOutcome::NotChargedToProbation {
                stopped_version: stopped.version.clone(),
                probation_version: state.new_version,
            };
        }
    }

    // In probation and the probationary version crashed without committing →
    // count it. Persist FIRST (local, no network) so the count survives even if
    // everything below is skipped.
    state.crash_count = state.crash_count.saturating_add(1);
    let persisted = write_probation_at(dir, &state).is_ok();

    if !should_rollback(state.crash_count) {
        // Below threshold we rely on the persisted count to accumulate across
        // restarts. If the write failed (full / unwritable state dir) the count
        // is lost and we would re-read the old value forever, never reaching the
        // threshold before the supervisor gives up. Surface that as
        // RollbackUnavailable instead of silently under-counting.
        if !persisted {
            return PostStopOutcome::RollbackUnavailable {
                reason: "cannot persist probation crash count (state dir full/unwritable); \
                         crashes cannot accumulate toward rollback"
                    .to_string(),
            };
        }
        return PostStopOutcome::CrashRecorded {
            crash_count: state.crash_count,
        };
    }
    // At/above threshold we proceed to roll back using the in-memory count even
    // if the persist failed — the marker is removed on a successful rollback
    // anyway, and a genuinely broken state dir will surface at the pin step (S6).

    // Threshold reached: roll back to the known-good binary.
    if !state.rollback_binary.exists() {
        // Never delete the only working binary: with no retained known-good we
        // cannot restore. Stop counting (the supervisor's own bound takes over)
        // and surface the situation for the operator.
        let _retried_next_stop = remove_probation_at(dir);
        return PostStopOutcome::RollbackUnavailable {
            reason: format!(
                "no retained known-good binary at {}",
                state.rollback_binary.display()
            ),
        };
    }

    // S3: verify the retained blob's integrity BEFORE touching the live binary.
    // A truncated/corrupt snapshot must never be restored over a (bad but
    // running) binary — that would brick with no recovery.
    match sha256_file(&state.rollback_binary) {
        Ok((size, hash)) if size == state.rollback_size && hash == state.rollback_sha256 => {}
        Ok((size, _hash)) => {
            // Definitively corrupt: this rollback target is unusable. Drop the
            // marker so we stop re-attempting it; the next crash falls through
            // to the normal update flow (which may self-heal forward).
            let _retried_next_stop = remove_probation_at(dir);
            return PostStopOutcome::RollbackUnavailable {
                reason: format!(
                    "known-good integrity check failed (size {size} vs expected {}, or SHA-256 \
                     mismatch); leaving the running binary in place",
                    state.rollback_size
                ),
            };
        }
        Err(e) => {
            // Transient read error: leave the marker so a later crash retries
            // (bounded by the supervisor's own crash limiter).
            return PostStopOutcome::RollbackUnavailable {
                reason: format!("cannot read known-good binary to verify: {e:#}"),
            };
        }
    }

    // S6: persist the known-bad pin BEFORE restoring. If it can't be persisted
    // (read-only / full state dir), DON'T restore — restoring without a durable
    // pin would let the good version re-fetch and re-install the bad version,
    // oscillating. Leave the marker so a later crash retries.
    if let Err(e) = pin_known_bad_at(dir, &state.new_version) {
        return PostStopOutcome::RollbackUnavailable {
            reason: format!("cannot persist known-bad pin (not restoring to avoid a loop): {e:#}"),
        };
    }

    match restore_binary(&state.rollback_binary, &state.target_binary) {
        Ok(()) => {
            // If this fails the marker names the version we just replaced, so
            // the restored binary's next stop sees a version mismatch and takes
            // the stale branch above. Self-healing, hence not surfaced here.
            let _cleared_by_version_mismatch = remove_probation_at(dir);
            PostStopOutcome::RolledBack {
                restored_version: state.previous_version.clone(),
                bad_version: state.new_version.clone(),
            }
        }
        Err(e) => {
            // Leave the marker so a subsequent crash retries the restore
            // (bounded by the supervisor's own crash limiter). The pin is
            // already persisted, so we won't re-apply the bad version meanwhile.
            PostStopOutcome::RollbackUnavailable {
                reason: format!("restore failed: {e:#}"),
            }
        }
    }
}

/// Pure rollback decision: roll back once probation crashes reach the threshold.
pub(crate) fn should_rollback(crash_count: u32) -> bool {
    crash_count >= ROLLBACK_CRASH_THRESHOLD
}

/// Restore `src` (the integrity-verified known-good binary) over `target` (the
/// live binary), without ever deleting `src`.
///
/// On Unix `rename(2)` atomically replaces the target, and a running executable
/// keeps its open inode, so we copy → fsync → rename directly with no window
/// where `target` is absent (S4). On Windows a running `.exe` cannot be
/// replaced by renaming over it but CAN be renamed away, so we move the current
/// binary aside first and restore it on failure so we never end up with no
/// binary at `target`.
fn restore_binary(src: &Path, target: &Path) -> Result<()> {
    let parent = target
        .parent()
        .context("target binary has no parent directory")?;
    let stem = target.file_name().unwrap_or_default().to_string_lossy();
    let temp = parent.join(format!(".{stem}.rollback.tmp"));

    // Copy the known-good binary to a same-directory temp and fsync it.
    {
        use std::io::Write;
        let mut s = std::fs::File::open(src).context("open known-good binary")?;
        let mut t = create_fixed_temp(&temp, 0o755).context("create rollback temp")?;
        std::io::copy(&mut s, &mut t).context("copy known-good binary into place")?;
        t.flush().ok();
        t.sync_all().context("fsync rollback temp")?;
    }
    set_executable(&temp);

    #[cfg(not(windows))]
    {
        // Atomic replace; the running process keeps its open inode.
        if let Err(e) = std::fs::rename(&temp, target) {
            let _rm = std::fs::remove_file(&temp);
            return Err(e).context("atomically install rolled-back binary");
        }
        fsync_dir(parent);
        Ok(())
    }

    #[cfg(windows)]
    {
        let displaced = parent.join(format!(".{stem}.badver"));
        if displaced.exists() {
            let _rm = std::fs::remove_file(&displaced);
        }
        if target.exists() {
            std::fs::rename(target, &displaced).context("move current binary aside")?;
        }
        if let Err(e) = std::fs::rename(&temp, target) {
            // Put the bad binary back so the node still has *a* binary to run.
            if std::fs::rename(&displaced, target).is_err() {
                tracing::error!(
                    target = %target.display(),
                    displaced = %displaced.display(),
                    "CRITICAL: rollback failed AND could not restore the displaced binary; \
                     the previous binary remains at the displaced path for manual recovery"
                );
            }
            let _rm = std::fs::remove_file(&temp);
            return Err(e).context("install rolled-back binary");
        }
        // Best-effort removal of the displaced bad binary (not running anymore).
        let _rm = std::fs::remove_file(&displaced);
        Ok(())
    }
}

fn set_executable(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Ok(meta) = std::fs::metadata(path) {
            let mut perms = meta.permissions();
            perms.set_mode(0o755);
            let _chmod = std::fs::set_permissions(path, perms);
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
}

/// When this process started, for [`commit_probation`] (#6739). Set once by
/// [`note_process_start`]; unset means "unknown", which keeps the behaviour
/// from before #6739.
static PROCESS_STARTED_AT_UNIX: std::sync::OnceLock<u64> = std::sync::OnceLock::new();

/// Record this process's start time. Called first in `freenet_main`, so an
/// install that lands after it is always seen as later than this process. The
/// first call wins. A clock that cannot be read leaves the time unknown rather
/// than 0, since 0 would keep every other-version marker.
///
/// A clock that is wrong when the process starts (behind real time and then
/// stepped forward) can keep a marker that is really stale. That costs at most
/// the marker's TTL, and the next post-stop run by another version removes it.
pub fn note_process_start() {
    if let Ok(since_epoch) = SystemTime::now().duration_since(UNIX_EPOCH) {
        let _already = PROCESS_STARTED_AT_UNIX.set(since_epoch.as_secs());
    }
}

fn process_started_at_unix() -> Option<u64> {
    PROCESS_STARTED_AT_UNIX.get().copied()
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    fn write_dummy_binary(path: &Path, contents: &[u8]) {
        std::fs::write(path, contents).unwrap();
        set_executable(path);
    }

    fn known_good_path(dir: &Path) -> PathBuf {
        dir.join(KNOWN_GOOD_BINARY_FILE)
    }

    /// Build a probation marker in `dir` for `new_version` over a fake live
    /// binary, having captured a fake known-good binary first. Returns the live
    /// binary path.
    fn setup_probation(dir: &Path, new_version: &str, prev_version: &str) -> PathBuf {
        let bin_dir = dir.join("bin");
        std::fs::create_dir_all(&bin_dir).unwrap();
        let live = bin_dir.join("freenet");
        // The "previous" (known-good) binary content we will roll back to.
        write_dummy_binary(&live, b"GOOD-BINARY");
        let meta = capture_known_good_at(dir, &live).unwrap();
        // Now the live binary is "replaced" by the new (bad) version.
        write_dummy_binary(&live, b"BAD-BINARY");
        begin_probation_at(dir, new_version, prev_version, &live, &meta).unwrap();
        live
    }

    #[test]
    fn a_quic_restart_exit_is_not_a_crash() {
        // #5940 / #6184: a gateway's restart for QUIC, including the exit a
        // quinn driver panic takes (the endpoint death, or a monitored task the
        // panic killed, `liveness::driver_death_restart`), must never count
        // toward a post-update rollback: several early quinn panics would roll
        // a good release back. The crash breaker bounds those restarts instead.
        let code = freenet::QUIC_RESTART_EXIT_CODE.to_string();
        assert_eq!(classify_stop(&code), StopClass::NotCrash, "exit {code}");
    }

    #[test]
    fn an_update_task_end_is_not_a_crash() {
        // #5974: the node exits this code when its update-check task panics.
        // A panic caused by the environment recurs on every start, so counting
        // it would roll back and pin a good release.
        let code = super::super::auto_update::EXIT_CODE_UPDATE_TASK_ENDED;
        assert_eq!(code, 46);
        assert_eq!(
            classify_stop(&code.to_string()),
            StopClass::NotCrash,
            "exit {code}"
        );
        // It must stay distinct from every other node and updater code, so
        // no supervisor branch meant for one of those catches it.
        for taken in [0, 1, 2, 42, 43, 44, 45, 101] {
            assert_ne!(code, taken);
        }
    }

    #[test]
    fn classify_stop_crash_vs_not() {
        // Clean / voluntary-update / already-running: never a crash.
        for s in ["0", "2", "42", "43", "44", "46", " 42 ", "0\n"] {
            assert_eq!(classify_stop(s), StopClass::NotCrash, "status {s:?}");
        }
        // Fast crash, panics, signals (numeric and name), early errors, unknown.
        for s in [
            "45", "1", "101", "134", "137", "139", "SEGV", "ABRT", "KILL", "garbage",
        ] {
            assert_eq!(classify_stop(s), StopClass::Crash, "status {s:?}");
        }
    }

    #[test]
    fn probation_roundtrip_and_commit() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let live = setup_probation(dir, "0.2.84", "0.2.83");

        let state = read_probation_at(dir).expect("probation present");
        assert_eq!(state.new_version, "0.2.84");
        assert_eq!(state.previous_version, "0.2.83");
        assert_eq!(state.crash_count, 0);
        assert_eq!(state.target_binary, live);
        // Integrity metadata recorded for the known-good blob.
        assert_eq!(state.rollback_size, "GOOD-BINARY".len() as u64);
        assert_eq!(state.rollback_sha256.len(), 64);

        // Committing the matching version clears the marker.
        assert_eq!(
            commit_probation_at(dir, "0.2.84", None),
            CommitOutcome::Committed
        );
        assert!(read_probation_at(dir).is_none());
        // Idempotent.
        assert_eq!(
            commit_probation_at(dir, "0.2.84", None),
            CommitOutcome::Nothing
        );
    }

    /// Both marker-clearing outcomes MUST announce themselves, and `Nothing`
    /// must stay silent.
    ///
    /// The end-to-end test `tests/post_update_probation_commit.rs` greps the
    /// node's stderr for a substring of the Committed line; these assertions are
    /// what make a reword of either line fail in microseconds instead of after
    /// that test's 60s window (and they are the only coverage the ClearedStale
    /// line has, since reaching it end-to-end needs a second 60s node boot).
    /// A commit announcement must never claim a disarm that did not happen.
    ///
    /// `remove_probation_at` can fail (read-only or full state dir — the same
    /// condition that breaks the rest of the update machinery, see #5244). The
    /// marker then stays on disk and stays inside its TTL, so a crash within the
    /// hour can still roll the node back. Announcing "rollback disarmed" there
    /// would reintroduce, at the moment of fixing it, exactly the misleading-
    /// journal problem this whole change exists to remove (#5232).
    #[test]
    fn a_failed_clear_is_never_announced_as_a_pass() {
        let line = commit_announcement(
            &CommitOutcome::CommitFailed {
                marker_version: "0.2.123".to_string(),
                error: "Permission denied (os error 13)".to_string(),
            },
            "0.2.123",
        )
        .expect("a marker that could not be cleared must be reported");

        assert!(
            line.contains("STILL ARMED"),
            "the operator must be told rollback is still live: {line}"
        );
        assert!(
            line.contains("Permission denied (os error 13)"),
            "the cause is what makes this actionable: {line}"
        );
        assert!(
            !line.contains("disarmed"),
            "MUST NOT claim a disarm that did not happen: {line}"
        );
        // `tests/post_update_probation_commit.rs` greps stderr for the success
        // line's needle to conclude the node committed. If a FAILED clear also
        // contained that substring, the end-to-end guard would pass while
        // rollback was still armed — the exact false-green this PR exists to
        // prevent. Assert the two are disjoint, in both directions.
        let committed = commit_announcement(&CommitOutcome::Committed, "0.2.123")
            .expect("a commit must be announced");
        let needle = "committed, auto-rollback disarmed";
        assert!(committed.contains(needle), "{committed}");
        assert!(
            !line.contains(needle),
            "a failed clear must not contain the committed-branch needle: {line}"
        );
    }

    /// The sibling of the test above, for the OTHER arm that cannot remove the
    /// marker — and the reason `ClearFailed` was split in two.
    ///
    /// Scenario: the node runs 0.2.134, the state dir is unwritable (disk-full
    /// recovery, wrong ownership, an immutable bind-mount), and a marker for
    /// 0.2.133 is left over from a failed-restore path. Under the single
    /// `ClearFailed` variant this reached the CommitFailed wording, and BOTH of
    /// its claims were false:
    ///
    ///  - "ran healthily for {window}s" describes a probation 0.2.134 was never
    ///    on. Nothing about the running version was under test.
    ///  - "auto-rollback is STILL ARMED and a crash within the next hour can
    ///    still roll this node back" is impossible.
    ///    `handle_post_stop_at` tests `state.new_version != current_version`
    ///    before it counts anything, drops the marker and returns `Proceed`, so
    ///    no crash is ever scored against a foreign marker — asserted below
    ///    against the real function rather than taken on trust, because the
    ///    wording is only correct for as long as that stays true.
    ///
    /// So the operator was told brick-safety equipment was live when it was
    /// not, and was NOT told the condition that actually needs attention. That
    /// is the #5232 misleading-journal failure reproduced inside the branch
    /// added to fix it.
    #[test]
    fn a_failed_stale_clear_claims_neither_a_pass_nor_an_armed_rollback() {
        let line = commit_announcement(
            &CommitOutcome::StaleClearFailed {
                marker_version: "0.2.133".to_string(),
                error: "Read-only file system (os error 30)".to_string(),
            },
            "0.2.134",
        )
        .expect("a marker that could not be cleared must be reported");

        assert!(
            !line.contains("STILL ARMED"),
            "a marker for ANOTHER version cannot roll this node back, so claiming rollback is \
             armed tells the operator brick-safety equipment is live when it is not: {line}"
        );
        assert!(
            !line.contains("ran healthily for"),
            "the running version was never on probation, so it has not passed anything and this \
             must not describe a test that was never performed: {line}"
        );
        assert!(
            !line.contains("disarmed"),
            "nothing was disarmed — the marker is still on disk: {line}"
        );
        assert!(
            !line.contains("committed, auto-rollback disarmed"),
            "must not carry the needle the e2e test reads as a successful commit: {line}"
        );
        // What the operator CAN act on: which marker is stuck, why, and that
        // the state directory is unwritable.
        assert!(line.contains("0.2.133"), "{line}");
        assert!(line.contains("0.2.134"), "{line}");
        assert!(
            line.contains("Read-only file system (os error 30)"),
            "the cause is what makes this actionable: {line}"
        );
        assert!(
            line.contains("state directory"),
            "the actionable condition is the unwritable state dir, not the marker: {line}"
        );

        // The premise the wording rests on, checked against the real code path
        // rather than asserted in prose: a crash of a version the marker does
        // NOT name is never counted, so rollback genuinely is not armed.
        let dir = tempfile::tempdir().unwrap();
        let live = dir.path().join("freenet");
        write_dummy_binary(&live, b"NEWER");
        let meta = KnownGoodMeta {
            size: 5,
            sha256: "x".repeat(64),
        };
        begin_probation_at(dir.path(), "0.2.133", "0.2.132", &live, &meta).unwrap();
        assert_eq!(
            handle_post_stop_at(dir.path(), "101", "0.2.134", None),
            PostStopOutcome::Proceed,
            "a crash of a version the marker does not name must not be counted; if this ever \
             changes, the StaleClearFailed wording above becomes the lie it was written to remove"
        );
        assert_eq!(
            read_probation_at(dir.path()).map(|s| s.crash_count),
            None,
            "the foreign marker is dropped, not incremented"
        );
    }

    /// A stderr that fails every write must NOT panic the announcement.
    ///
    /// `commit_probation` runs on a tokio worker from `bin/freenet.rs`'s commit
    /// timer, and the panicking form this replaced (`eprintln!`) would unwind it
    /// on EPIPE — which happens once a supervisor's reader is gone, and on a
    /// Windows child that inherited invalid standard handles. If someone ever
    /// enabled `panic = "abort"` in `[profile.release]`, that unwind would
    /// become a process abort at t=60s: a non-zero
    /// exit, scored by `handle_post_stop_at` as a probation crash, three of
    /// which roll the node back. The line announcing a successful commit would
    /// have caused the rollback it reports disarming.
    ///
    /// The point of `announce` taking `impl Write` is that this is testable at
    /// all: a test cannot break the real `std::io::stderr()`.
    #[test]
    fn a_broken_stderr_does_not_panic_the_announcement() {
        /// Fails every call, the way a pipe whose reader has gone does.
        struct BrokenPipe {
            writes: usize,
        }
        impl Write for BrokenPipe {
            fn write(&mut self, _buf: &[u8]) -> std::io::Result<usize> {
                self.writes += 1;
                Err(std::io::Error::from(std::io::ErrorKind::BrokenPipe))
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Err(std::io::Error::from(std::io::ErrorKind::BrokenPipe))
            }
        }

        let mut out = BrokenPipe { writes: 0 };
        // Every announced outcome, so a future branch that reaches for a
        // panicking macro of its own is covered too.
        for outcome in [
            CommitOutcome::Committed,
            CommitOutcome::ClearedStale {
                marker_version: "0.2.122".to_string(),
            },
            CommitOutcome::CommitFailed {
                marker_version: "0.2.123".to_string(),
                error: "Permission denied (os error 13)".to_string(),
            },
            CommitOutcome::StaleClearFailed {
                marker_version: "0.2.122".to_string(),
                error: "Read-only file system (os error 30)".to_string(),
            },
        ] {
            let line = commit_announcement(&outcome, "0.2.123").expect("announced");
            announce(&mut out, &line);
        }

        // Premise check: the writer really was exercised, so a future refactor
        // that stops calling it cannot leave this passing vacuously.
        assert!(
            out.writes >= 4,
            "the failing writer was not actually written to, so this test proved nothing about \
             panicking on a write error; got {} write(s)",
            out.writes
        );
    }

    /// The commit must not do its blocking work on a tokio worker.
    ///
    /// `commit_probation` does synchronous filesystem I/O and then takes the
    /// process-global stderr lock — which under the shipped systemd unit is a
    /// journald socket, so a stopped or backed-up journald parks whatever thread
    /// holds it, and every later `eprintln!` in the process queues behind it.
    /// Parking a runtime worker there is a different failure from the panic
    /// above and is not fixed by it, so it gets its own guard.
    ///
    /// A source scrape because there is nothing else to assert against: the call
    /// site is one `GlobalExecutor::spawn` in another file's `main` path, with no
    /// seam a test can reach. Scoped to that binding's block and loud on a moved
    /// anchor (per `.claude/rules/bug-prevention-patterns.md`) rather than
    /// widening to the rest of a 1000-line file, and it scrapes a DIFFERENT file
    /// from the one it lives in, so it cannot be satisfied by its own assertion
    /// strings.
    #[test]
    fn the_commit_runs_off_the_async_worker() {
        const FREENET_MAIN: &str = include_str!("../freenet.rs");
        const ANCHOR: &str = "let commit_probation_task = {";

        assert_eq!(
            FREENET_MAIN.matches(ANCHOR).count(),
            1,
            "`{ANCHOR}` no longer appears exactly once in bin/freenet.rs, so this pin cannot \
             locate the commit timer. Re-anchor it rather than deleting it."
        );
        let after = FREENET_MAIN
            .split_once(ANCHOR)
            .expect("anchor counted above")
            .1;
        let block = after
            .split_once("\n    };")
            .unwrap_or_else(|| {
                panic!("could not find the end of the `{ANCHOR}` block; re-anchor this pin")
            })
            .0;

        let spawn_blocking = block.find("spawn_blocking(").unwrap_or_else(|| {
            panic!(
                "the probation commit no longer goes through `spawn_blocking`, so its \
                 synchronous file I/O and its blocking stderr write run on a tokio worker — a \
                 stalled journald then parks that worker and every later `eprintln!` behind it. \
                 Block was:\n{block}"
            )
        });
        let commit = block.find("commit_probation(").unwrap_or_else(|| {
            panic!("the commit timer no longer calls `commit_probation`. Block was:\n{block}")
        });
        assert!(
            spawn_blocking < commit,
            "`commit_probation` must be called INSIDE `spawn_blocking`, not before it. \
             Block was:\n{block}"
        );
    }

    /// "Already absent" is the post-condition we want, so it is success — not a
    /// spurious CommitFailed warning on every idempotent re-commit.
    #[test]
    fn removing_an_absent_marker_succeeds() {
        let dir = tempfile::tempdir().unwrap();
        assert!(
            remove_probation_at(dir.path()).is_ok(),
            "a missing marker means the post-condition already holds"
        );
        assert_eq!(
            commit_probation_at(dir.path(), "0.2.123", None),
            CommitOutcome::Nothing
        );
    }

    /// End-to-end through `commit_probation_at`: an unremovable marker yields a
    /// failure outcome rather than a false Committed — and the arm it came from
    /// decides WHICH failure outcome, since the two are announced differently.
    ///
    /// Both arms are driven against the same locked directory, so a regression
    /// that collapses them back into one variant fails here rather than only in
    /// the wording tests.
    ///
    /// Unlink permission lives on the DIRECTORY, so the marker is made
    /// unremovable by dropping write permission on its parent. Root bypasses
    /// that check entirely, so the test skips rather than failing when it would
    /// be testing nothing (containers commonly run tests as root).
    #[test]
    #[cfg(unix)]
    fn an_unremovable_marker_reports_clear_failed_not_committed() {
        use std::os::unix::fs::PermissionsExt;

        // SAFETY: `geteuid` reads the calling process's effective uid. It takes
        // no arguments, touches no memory, and cannot fail.
        if unsafe { libc::geteuid() } == 0 {
            eprintln!("skipping: running as root, which bypasses directory write permissions");
            return;
        }

        let dir = tempfile::tempdir().unwrap();
        let live = dir.path().join("freenet");
        write_dummy_binary(&live, b"NEWER");
        let meta = KnownGoodMeta {
            size: 5,
            sha256: "x".repeat(64),
        };
        begin_probation_at(dir.path(), "0.2.123", "0.2.122", &live, &meta).unwrap();

        let mut perms = std::fs::metadata(dir.path()).unwrap().permissions();
        let original = perms.mode();
        perms.set_mode(0o555);
        std::fs::set_permissions(dir.path(), perms).unwrap();

        let outcome = commit_probation_at(dir.path(), "0.2.123", None);
        // Same locked directory, same unremovable marker, but now the marker
        // names a version we are NOT running — the stale arm.
        let stale_outcome = commit_probation_at(dir.path(), "0.2.124", None);

        // Restore before asserting so a failure cannot leave an undeletable
        // tempdir behind.
        let mut restore = std::fs::metadata(dir.path()).unwrap().permissions();
        restore.set_mode(original);
        std::fs::set_permissions(dir.path(), restore).unwrap();

        match stale_outcome {
            CommitOutcome::StaleClearFailed { marker_version, .. } => {
                assert_eq!(marker_version, "0.2.123");
            }
            other @ (CommitOutcome::Committed
            | CommitOutcome::ClearedStale { .. }
            | CommitOutcome::CommitFailed { .. }
            | CommitOutcome::KeptForLaterInstall { .. }
            | CommitOutcome::Nothing) => panic!(
                "an unremovable marker for ANOTHER version must report as StaleClearFailed: \
                 reporting it as CommitFailed announces a probation this version never sat and \
                 an armed rollback that cannot fire. Got: {other:?}"
            ),
        }

        match outcome {
            CommitOutcome::CommitFailed { marker_version, .. } => {
                assert_eq!(marker_version, "0.2.123");
            }
            // Enumerated, not `other =>`: `wildcard_enum_match_arm` exists so a
            // new `CommitOutcome` variant breaks every match site rather than
            // silently falling through here — and this test's own PR is what
            // added the failure variants, so a wildcard would have swallowed
            // exactly the kind of variant it is meant to catch. It earned that
            // keep immediately: splitting `ClearFailed` into `CommitFailed` and
            // `StaleClearFailed` broke this arm, which is the point.
            other @ (CommitOutcome::Committed
            | CommitOutcome::ClearedStale { .. }
            | CommitOutcome::StaleClearFailed { .. }
            | CommitOutcome::KeptForLaterInstall { .. }
            | CommitOutcome::Nothing) => panic!(
                "an unremovable marker must NOT report as committed — rollback is still armed. \
                 Got: {other:?}"
            ),
        }
        assert!(
            read_probation_at(dir.path()).is_some(),
            "premise check: the marker really did survive"
        );
    }

    #[test]
    fn both_marker_clearing_outcomes_are_announced() {
        let committed = commit_announcement(&CommitOutcome::Committed, "0.2.123")
            .expect("a commit must be announced");
        assert!(
            committed.contains("post-update probation passed"),
            "the e2e test greps for this substring; keep them in step: {committed}"
        );
        assert!(committed.contains("0.2.123"), "{committed}");

        let stale = commit_announcement(
            &CommitOutcome::ClearedStale {
                marker_version: "0.2.122".to_string(),
            },
            "0.2.123",
        )
        .expect("discarding a marker disarms rollback and must be announced");
        assert!(
            stale.contains("discarded a post-update probation marker"),
            "{stale}"
        );
        // Both versions have to appear: which marker was dropped is the whole
        // diagnostic value, and the running version is what distinguishes this
        // from a healthy commit.
        assert!(stale.contains("0.2.122"), "{stale}");
        assert!(stale.contains("0.2.123"), "{stale}");
        assert!(
            !stale.contains("post-update probation passed"),
            "a discarded marker must NOT read as a passed probation: {stale}"
        );

        assert_eq!(
            commit_announcement(&CommitOutcome::Nothing, "0.2.123"),
            None,
            "no marker means no decision was made, so there is nothing to report"
        );
    }

    #[test]
    fn commit_clears_stale_marker_for_other_version() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        setup_probation(dir, "0.2.84", "0.2.83");
        // A different version is running healthily → stale marker removed.
        let CommitOutcome::ClearedStale { marker_version } =
            commit_probation_at(dir, "0.2.85", None)
        else {
            panic!("expected ClearedStale");
        };
        assert_eq!(marker_version, "0.2.84");
        assert!(read_probation_at(dir).is_none());
    }

    /// #6739: the commit timer of the OLD process fires after an install of a
    /// newer version landed inside its first window. It must leave that
    /// version's marker armed, so the new version's own crash loop still rolls
    /// back. Before the fix this returned `ClearedStale` and the rollback below
    /// found no marker.
    #[test]
    fn an_old_process_keeps_the_marker_of_a_version_installed_while_it_ran() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let live = setup_probation(dir, "0.2.84", "0.2.83");
        let installed = read_probation_at(dir).unwrap().installed_at_unix;
        // Started before the install, and in the same second (kept: a stale
        // marker costs at most its TTL, a removed live one costs the rollback).
        for started in [installed - 30, installed] {
            assert_eq!(
                commit_probation_at(dir, "0.2.83", Some(started)),
                CommitOutcome::KeptForLaterInstall {
                    marker_version: "0.2.84".to_string()
                },
                "started {started}, installed {installed}"
            );
        }
        let marker = read_probation_at(dir).expect("the marker for 0.2.84 must survive");
        assert_eq!(marker.new_version, "0.2.84");
        assert_eq!(marker.crash_count, 0);

        for expected in 1..ROLLBACK_CRASH_THRESHOLD {
            assert_eq!(
                handle_post_stop_at(dir, "101", "0.2.84", None),
                PostStopOutcome::CrashRecorded {
                    crash_count: expected
                }
            );
        }
        assert!(matches!(
            handle_post_stop_at(dir, "101", "0.2.84", None),
            PostStopOutcome::RolledBack { .. }
        ));
        assert_eq!(std::fs::read(&live).unwrap(), b"GOOD-BINARY");
    }

    /// The stale case #6739 must not break: a process of another version that
    /// started AFTER the marker was written (an external install over the new
    /// binary, two binaries sharing a state directory) still clears it, and an
    /// unknown start time keeps the behaviour from before #6739.
    #[test]
    fn a_marker_older_than_the_process_or_of_unknown_age_is_still_cleared() {
        // Started this many seconds after the install, or unknown.
        for after_install in [Some(1u64), Some(PROBATION_MAX_AGE_SECS), None] {
            let tmp = tempfile::tempdir().unwrap();
            let dir = tmp.path();
            setup_probation(dir, "0.2.84", "0.2.83");
            let installed = read_probation_at(dir).unwrap().installed_at_unix;
            let started = after_install.map(|secs| installed + secs);
            assert_eq!(
                commit_probation_at(dir, "0.2.85", started),
                CommitOutcome::ClearedStale {
                    marker_version: "0.2.84".to_string()
                },
                "{started:?}"
            );
            assert!(read_probation_at(dir).is_none());
        }
    }

    /// The real wiring: `note_process_start` records a start time between two
    /// clock reads and keeps the first one, and `commit_probation_in` (what the
    /// node's commit timer reaches) decides with it. The only test that touches
    /// the process-global start time, so plain `cargo test` cannot race it.
    #[test]
    fn the_commit_timer_decides_with_the_recorded_process_start() {
        let before = now_unix();
        note_process_start();
        let after = now_unix();
        let started = process_started_at_unix().expect("start time recorded");
        assert!(
            (before..=after).contains(&started),
            "{before} <= {started} <= {after}"
        );
        note_process_start();
        assert_eq!(process_started_at_unix(), Some(started), "first call wins");

        // Installed at or after the start: kept for the new binary.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        setup_probation(dir, "0.2.84", "0.2.83");
        set_installed_at(dir, started);
        commit_probation_in(dir, "0.2.85");
        assert_eq!(
            read_probation_at(dir).map(|m| m.new_version),
            Some("0.2.84".to_string()),
            "a marker installed after this process started must be kept"
        );

        // Installed before the start: stale, cleared as before.
        set_installed_at(dir, started - 1);
        commit_probation_in(dir, "0.2.85");
        assert!(
            read_probation_at(dir).is_none(),
            "an older marker is cleared"
        );
    }

    /// The version on probation commits whatever its start time says: #6739
    /// only changes the other-version arm.
    #[test]
    fn the_running_version_commits_whatever_its_start_time() {
        for offset in [None, Some(-30i64), Some(0), Some(30)] {
            let tmp = tempfile::tempdir().unwrap();
            let dir = tmp.path();
            setup_probation(dir, "0.2.84", "0.2.83");
            let installed = read_probation_at(dir).unwrap().installed_at_unix;
            let started = offset.map(|o| installed.saturating_add_signed(o));
            assert_eq!(
                commit_probation_at(dir, "0.2.84", started),
                CommitOutcome::Committed,
                "{offset:?}"
            );
            assert!(read_probation_at(dir).is_none());
        }
    }

    #[test]
    fn a_kept_marker_is_announced_without_claiming_a_change() {
        let line = commit_announcement(
            &CommitOutcome::KeptForLaterInstall {
                marker_version: "0.2.84".to_string(),
            },
            "0.2.83",
        )
        .expect("announced");
        assert!(
            line.contains("0.2.84") && line.contains("in place"),
            "{line}"
        );
        assert!(
            !line.contains("discarded") && !line.contains("disarmed"),
            "{line}"
        );
    }

    #[test]
    fn crash_during_probation_records_then_rolls_back_and_pins() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let live = setup_probation(dir, "0.2.84", "0.2.83");

        // First crashes below threshold are recorded, no rollback. Use a panic
        // exit code (101) to confirm the broadened crash detection (M1).
        for expected in 1..ROLLBACK_CRASH_THRESHOLD {
            let PostStopOutcome::CrashRecorded { crash_count } =
                handle_post_stop_at(dir, "101", "0.2.84", None)
            else {
                panic!("expected CrashRecorded({expected})");
            };
            assert_eq!(crash_count, expected);
            assert_eq!(std::fs::read(&live).unwrap(), b"BAD-BINARY");
            assert!(read_known_bad_at(dir).is_none());
            assert!(read_probation_at(dir).is_some());
        }

        // Threshold crash (a SIGSEGV, surfaced as a signal name) → rollback.
        let PostStopOutcome::RolledBack {
            restored_version,
            bad_version,
        } = handle_post_stop_at(dir, "SEGV", "0.2.84", None)
        else {
            panic!("expected RolledBack");
        };
        assert_eq!(restored_version, "0.2.83");
        assert_eq!(bad_version, "0.2.84");

        // Live binary is the known-good content again.
        assert_eq!(std::fs::read(&live).unwrap(), b"GOOD-BINARY");
        // Bad version pinned; probation cleared; known-good blob preserved.
        assert!(is_version_pinned_bad_at(dir, "0.2.84"));
        assert!(read_probation_at(dir).is_none());
        assert!(known_good_path(dir).exists());
    }

    const INVOCATION: &str = "0123456789abcdef0123456789abcdef";

    /// The record a node with `version` writes at start, `secs_before_install`
    /// seconds before the probation marker in `dir` was written.
    fn running_record(dir: &Path, version: &str, secs_before_install: i64) -> RunningNodeRecord {
        let installed = read_probation_at(dir).unwrap().installed_at_unix;
        RunningNodeRecord {
            version: version.to_string(),
            invocation_id: INVOCATION.to_string(),
            started_at_unix: installed.saturating_add_signed(-secs_before_install),
        }
    }

    /// #6700 regression. Under systemd a manual `freenet update` installs
    /// 0.2.84 and arms its probation while the old 0.2.83 process is still
    /// running. When that old process crashes, the unit's post-stop run is the
    /// NEW binary, so `current_version` is 0.2.84 and matches the marker. The
    /// crash must not be counted against 0.2.84, which never ran.
    #[test]
    fn a_crash_of_the_process_an_install_replaced_is_not_charged_to_the_new_version() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let live = setup_probation(dir, "0.2.84", "0.2.83");
        let old = running_record(dir, "0.2.83", 600);

        // More crashes than the threshold: none may count, none may roll back.
        for _ in 0..=ROLLBACK_CRASH_THRESHOLD {
            assert_eq!(
                handle_post_stop_at(dir, "101", "0.2.84", Some(&old)),
                PostStopOutcome::NotChargedToProbation {
                    stopped_version: "0.2.83".to_string(),
                    probation_version: "0.2.84".to_string(),
                }
            );
        }
        let marker = read_probation_at(dir).expect("the marker for 0.2.84 must survive");
        assert_eq!(marker.new_version, "0.2.84");
        assert_eq!(marker.crash_count, 0);
        assert_eq!(std::fs::read(&live).unwrap(), b"BAD-BINARY");
        assert!(read_known_bad_at(dir).is_none());

        // 0.2.84's probation is intact: its own crashes still roll it back at
        // the threshold, exactly as if the old process had never crashed.
        let new = running_record(dir, "0.2.84", -5);
        for expected in 1..ROLLBACK_CRASH_THRESHOLD {
            assert_eq!(
                handle_post_stop_at(dir, "101", "0.2.84", Some(&new)),
                PostStopOutcome::CrashRecorded {
                    crash_count: expected
                }
            );
        }
        assert!(matches!(
            handle_post_stop_at(dir, "101", "0.2.84", Some(&new)),
            PostStopOutcome::RolledBack { .. }
        ));
        assert!(is_version_pinned_bad_at(dir, "0.2.84"));
        assert_eq!(std::fs::read(&live).unwrap(), b"GOOD-BINARY");
    }

    /// The opposite direction: 0.2.84 is running (here still inside its own
    /// probation), a manual install of 0.2.85 re-arms probation for 0.2.85, and
    /// the 0.2.84 process crashes. That crash belongs to neither marker: 0.2.85
    /// never ran, and 0.2.84 is no longer the installed version.
    #[test]
    fn a_crash_of_the_running_version_after_a_newer_install_is_charged_to_neither() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        setup_probation(dir, "0.2.85", "0.2.84");
        let running = running_record(dir, "0.2.84", 30);
        assert!(matches!(
            handle_post_stop_at(dir, "SEGV", "0.2.85", Some(&running)),
            PostStopOutcome::NotChargedToProbation { .. }
        ));
        assert_eq!(read_probation_at(dir).unwrap().crash_count, 0);
    }

    /// The new version's own crash loop, with each run's record present (it
    /// wrote one before crashing), rolls back at the threshold. A crash before
    /// the record was written is the `None` case, covered by
    /// `crash_during_probation_records_then_rolls_back_and_pins`.
    #[test]
    fn the_new_version_s_own_crash_loop_still_rolls_back_with_its_record() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        setup_probation(dir, "0.2.84", "0.2.83");
        // Started in the same second as the install: equal versions decide.
        let own = running_record(dir, "0.2.84", 0);
        for expected in 1..ROLLBACK_CRASH_THRESHOLD {
            assert_eq!(
                handle_post_stop_at(dir, "45", "0.2.84", Some(&own)),
                PostStopOutcome::CrashRecorded {
                    crash_count: expected
                }
            );
        }
        assert!(matches!(
            handle_post_stop_at(dir, "45", "0.2.84", Some(&own)),
            PostStopOutcome::RolledBack { .. }
        ));
    }

    /// A record naming another version but written AFTER the install cannot be
    /// the process the install replaced (that one started before it). Some
    /// other binary wrote it, so the stopped version is not established and the
    /// crash counts, as it did before #6700.
    #[test]
    fn a_record_of_another_version_written_after_the_install_still_counts() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        setup_probation(dir, "0.2.84", "0.2.83");
        let later = running_record(dir, "0.2.70", -10);
        assert_eq!(
            handle_post_stop_at(dir, "101", "0.2.84", Some(&later)),
            PostStopOutcome::CrashRecorded { crash_count: 1 }
        );
    }

    /// A stop the classifier calls clean is not counted whatever the record
    /// says, and the record does not change that path.
    #[test]
    fn a_clean_stop_with_a_record_of_the_old_version_proceeds() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        setup_probation(dir, "0.2.84", "0.2.83");
        let old = running_record(dir, "0.2.83", 600);
        assert_eq!(
            handle_post_stop_at(dir, "0", "0.2.84", Some(&old)),
            PostStopOutcome::Proceed
        );
        assert_eq!(read_probation_at(dir).unwrap().crash_count, 0);
        // Control: the same inputs with a crash status reach the #6700 skip,
        // so the clean stop above proceeded because it was clean, not because
        // the record or the marker were unusable.
        assert!(matches!(
            handle_post_stop_at(dir, "101", "0.2.84", Some(&old)),
            PostStopOutcome::NotChargedToProbation { .. }
        ));
    }

    /// End to end through the record file: what the node writes at start is
    /// what the post-stop run of the same invocation reads, and only once.
    #[test]
    fn the_record_of_the_stopped_process_is_read_once_by_its_own_invocation() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        setup_probation(dir, "0.2.84", "0.2.83");
        let installed = read_probation_at(dir).unwrap().installed_at_unix;
        record_running_node_at(dir, "0.2.83", INVOCATION, installed - 60).unwrap();

        let stopped = take_running_node_record_at(dir, Some(INVOCATION));
        assert_eq!(stopped.as_ref().map(|r| r.version.as_str()), Some("0.2.83"));
        assert!(matches!(
            handle_post_stop_at(dir, "101", "0.2.84", stopped.as_ref()),
            PostStopOutcome::NotChargedToProbation { .. }
        ));
        // Consumed: a second stop in the same invocation (a restart systemd
        // did not give a new ID) whose process crashed before writing finds
        // nothing, so its crash counts.
        assert!(!dir.join(RUNNING_NODE_FILE).exists());
        let again = take_running_node_record_at(dir, Some(INVOCATION));
        assert!(again.is_none());
        assert_eq!(
            handle_post_stop_at(dir, "101", "0.2.84", again.as_ref()),
            PostStopOutcome::CrashRecorded { crash_count: 1 }
        );
    }

    /// Every way the stopped process's version can be unknown falls back to
    /// counting the crash: no record, a corrupt or truncated record, a record
    /// from another unit run, and a post-stop run with no (or a malformed)
    /// invocation ID.
    #[test]
    fn an_unknown_missing_or_corrupt_record_falls_back_to_counting() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        setup_probation(dir, "0.2.84", "0.2.83");
        let installed = read_probation_at(dir).unwrap().installed_at_unix;
        let path = dir.join(RUNNING_NODE_FILE);

        // Missing.
        assert!(take_running_node_record_at(dir, Some(INVOCATION)).is_none());

        // Corrupt, truncated, or the wrong shape.
        for junk in [
            &b"{not json"[..],
            &b""[..],
            &b"{\"version\":\"0.2.83\",\"invocation_id\":\"0123"[..],
            &b"{\"version\":\"0.2.83\"}"[..],
            &[0xff, 0xfe, 0x00][..],
        ] {
            std::fs::write(&path, junk).unwrap();
            assert!(take_running_node_record_at(dir, Some(INVOCATION)).is_none());
        }

        // Another unit run's record: not ours, and left in place for its
        // owner rather than consumed.
        let other = "fedcba9876543210fedcba9876543210";
        record_running_node_at(dir, "0.2.83", other, installed - 60).unwrap();
        assert!(take_running_node_record_at(dir, Some(INVOCATION)).is_none());
        assert!(path.exists());

        // No invocation ID, or not one systemd would set.
        record_running_node_at(dir, "0.2.83", INVOCATION, installed - 60).unwrap();
        for id in [None, Some(""), Some("not-an-id"), Some(&INVOCATION[..31])] {
            assert!(take_running_node_record_at(dir, id).is_none(), "{id:?}");
        }
        assert!(path.exists());

        // And the unknown case counts the crash, through to rollback.
        for expected in 1..ROLLBACK_CRASH_THRESHOLD {
            assert_eq!(
                handle_post_stop_at(dir, "101", "0.2.84", None),
                PostStopOutcome::CrashRecorded {
                    crash_count: expected
                }
            );
        }
        assert!(matches!(
            handle_post_stop_at(dir, "101", "0.2.84", None),
            PostStopOutcome::RolledBack { .. }
        ));
    }

    /// Only a process systemd started directly, with a well-formed invocation
    /// ID, writes the record. A shell supervisor that restarts the node inside
    /// one unit run (`nix/freenet-node.sh`) shares one ID across all its
    /// nodes, so its nodes must not write.
    #[test]
    fn only_a_direct_systemd_child_with_an_invocation_id_records_itself() {
        assert!(should_record_running_node(
            Some(INVOCATION),
            Some("systemd")
        ));
        assert!(should_record_running_node(
            Some(INVOCATION),
            Some(parse_comm("systemd\n"))
        ));
        for (id, parent) in [
            (None, Some("systemd")),
            (Some(""), Some("systemd")),
            (Some("not-an-invocation-id"), Some("systemd")),
            (Some(INVALID_HEX_32.as_str()), Some("systemd")),
            (Some(TOO_LONG_33.as_str()), Some("systemd")),
            (Some(UPPERCASE.as_str()), Some("systemd")),
            (Some(INVOCATION), Some("sh")),
            (Some(INVOCATION), Some("bash")),
            (Some(INVOCATION), Some("freenet")),
            (Some(INVOCATION), Some("systemd-run")),
            (Some(INVOCATION), Some("systemd-shim")),
            (Some(INVOCATION), Some("systemd\n")),
            (Some(INVOCATION), None),
        ] {
            assert!(!should_record_running_node(id, parent), "{id:?} {parent:?}");
        }
        // `/proc/<pid>/comm` ends in exactly one newline.
        assert_eq!(parse_comm("systemd\n"), "systemd");
        assert_eq!(parse_comm("systemd"), "systemd");
        assert_eq!(parse_comm("systemd-run\n"), "systemd-run");
        assert_eq!(parse_comm("systemd\n\n"), "systemd\n");
    }

    /// 32 characters that are not all hex, 33 hex characters, and uppercase
    /// hex. systemd writes lowercase only, so uppercase is rejected, which can
    /// only fall back to counting.
    static INVALID_HEX_32: std::sync::LazyLock<String> =
        std::sync::LazyLock::new(|| "g".repeat(32));
    static TOO_LONG_33: std::sync::LazyLock<String> =
        std::sync::LazyLock::new(|| format!("{INVOCATION}0"));
    static UPPERCASE: std::sync::LazyLock<String> =
        std::sync::LazyLock::new(|| INVOCATION.to_ascii_uppercase());

    /// The take path applies the same ID check: a record stored under a
    /// malformed ID is never matched, even by the same malformed ID, and is
    /// not consumed.
    #[test]
    fn a_malformed_invocation_id_never_matches_a_record() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        for id in [&*INVALID_HEX_32, &*TOO_LONG_33, &*UPPERCASE] {
            record_running_node_at(dir, "0.2.83", id, 1).unwrap();
            assert!(take_running_node_record_at(dir, Some(id)).is_none(), "{id}");
            assert!(dir.join(RUNNING_NODE_FILE).exists(), "{id}: not consumed");
        }
    }

    /// The node-start writer with its inputs explicit: it writes only for a
    /// direct systemd child with a well-formed ID, and a qualifying start
    /// removes an earlier record first, including one a clean stop left behind
    /// under another ID.
    #[test]
    fn the_node_start_writer_records_only_a_direct_systemd_child() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let path = dir.join(RUNNING_NODE_FILE);
        let other = "fedcba9876543210fedcba9876543210";

        for (id, parent) in [
            (None, Some("systemd")),
            (Some(INVOCATION), Some("sh")),
            (Some(INVOCATION), Some("systemd-run")),
            (Some(UPPERCASE.as_str()), Some("systemd")),
        ] {
            assert!(!record_running_node_with(dir, "0.2.84", id, parent, 100).unwrap());
            assert!(!path.exists(), "{id:?} {parent:?}");
        }

        // A start that does not qualify leaves an existing record alone.
        record_running_node_at(dir, "0.2.83", other, 50).unwrap();
        assert!(
            !record_running_node_with(dir, "0.2.84", Some(INVOCATION), Some("sh"), 100).unwrap()
        );
        assert!(take_running_node_record_at(dir, Some(other)).is_some());

        // A qualifying start replaces it.
        record_running_node_at(dir, "0.2.83", other, 50).unwrap();
        assert!(
            record_running_node_with(dir, "0.2.84", Some(INVOCATION), Some("systemd"), 100)
                .unwrap()
        );
        assert!(take_running_node_record_at(dir, Some(other)).is_none());
        assert_eq!(
            take_running_node_record_at(dir, Some(INVOCATION)),
            Some(RunningNodeRecord {
                version: "0.2.84".to_string(),
                invocation_id: INVOCATION.to_string(),
                started_at_unix: 100,
            })
        );
    }

    /// A start whose write fails (a full disk, where an unlink still succeeds)
    /// leaves NO record, not the one an earlier process left behind.
    #[test]
    fn a_failed_write_at_start_leaves_no_stale_record() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let other = "fedcba9876543210fedcba9876543210";
        record_running_node_at(dir, "0.2.83", other, 50).unwrap();
        let result = replace_running_node_record(dir, || anyhow::bail!("disk full"));
        assert!(result.is_err());
        assert!(!dir.join(RUNNING_NODE_FILE).exists());
        assert!(take_running_node_record_at(dir, Some(other)).is_none());
    }

    /// The record is written by one release and read by another, so its JSON
    /// shape is fixed. Both directions against a literal.
    #[test]
    fn the_running_node_record_json_is_stable() {
        let literal = r#"{"version":"0.2.83","invocation_id":"0123456789abcdef0123456789abcdef","started_at_unix":1700000000}"#;
        let record = RunningNodeRecord {
            version: "0.2.83".to_string(),
            invocation_id: INVOCATION.to_string(),
            started_at_unix: 1_700_000_000,
        };
        assert_eq!(serde_json::to_string(&record).unwrap(), literal);
        assert_eq!(
            serde_json::from_str::<RunningNodeRecord>(literal).unwrap(),
            record
        );
    }

    /// A record that matched but could not be removed is not used: it could be
    /// matched again by a later stop, so the crash counts (fails closed).
    #[cfg(unix)]
    #[test]
    fn a_record_that_cannot_be_consumed_is_not_used() {
        use std::os::unix::fs::PermissionsExt;
        // Root ignores directory permissions, so the unlink would succeed and
        // the case cannot be set up.
        // SAFETY: `geteuid` has no preconditions and cannot fail.
        if unsafe { libc::geteuid() } == 0 {
            return;
        }
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        setup_probation(dir, "0.2.84", "0.2.83");
        let installed = read_probation_at(dir).unwrap().installed_at_unix;
        record_running_node_at(dir, "0.2.83", INVOCATION, installed - 60).unwrap();

        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o555)).unwrap();
        let stopped = take_running_node_record_at(dir, Some(INVOCATION));
        let outcome = handle_post_stop_at(dir, "101", "0.2.84", stopped.as_ref());
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o755)).unwrap();

        assert!(stopped.is_none(), "an unconsumable record must not be used");
        assert!(dir.join(RUNNING_NODE_FILE).exists());
        // The count write also fails in a read-only dir, so the crash reaches
        // the counting path and is reported as unpersistable, never skipped.
        assert!(
            matches!(outcome, PostStopOutcome::RollbackUnavailable { .. }),
            "{outcome:?}"
        );
    }

    /// `handle_post_stop_with`, the path the post-stop run takes, end to end
    /// through the record file with the invocation ID as a parameter.
    #[test]
    fn the_post_stop_path_reads_the_record_of_its_own_invocation() {
        let other = "fedcba9876543210fedcba9876543210";

        // Matching ID, old version: not charged.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        setup_probation(dir, "0.2.84", "0.2.83");
        let installed = read_probation_at(dir).unwrap().installed_at_unix;
        record_running_node_at(dir, "0.2.83", INVOCATION, installed - 60).unwrap();
        assert!(matches!(
            handle_post_stop_with(dir, Some(INVOCATION), "101", "0.2.84"),
            PostStopOutcome::NotChargedToProbation { .. }
        ));
        assert!(!dir.join(RUNNING_NODE_FILE).exists());

        // Another invocation's record: counted.
        record_running_node_at(dir, "0.2.83", other, installed - 60).unwrap();
        assert_eq!(
            handle_post_stop_with(dir, Some(INVOCATION), "101", "0.2.84"),
            PostStopOutcome::CrashRecorded { crash_count: 1 }
        );
        // No ID at all: counted.
        assert_eq!(
            handle_post_stop_with(dir, None, "101", "0.2.84"),
            PostStopOutcome::CrashRecorded { crash_count: 2 }
        );

        // The record is consumed on a clean stop too...
        record_running_node_at(dir, "0.2.83", INVOCATION, installed - 60).unwrap();
        assert_eq!(
            handle_post_stop_with(dir, Some(INVOCATION), "0", "0.2.84"),
            PostStopOutcome::Proceed
        );
        assert!(!dir.join(RUNNING_NODE_FILE).exists());

        // ...and when there is no probation marker at all.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        record_running_node_at(dir, "0.2.83", INVOCATION, 1).unwrap();
        assert_eq!(
            handle_post_stop_with(dir, Some(INVOCATION), "101", "0.2.84"),
            PostStopOutcome::Proceed
        );
        assert!(!dir.join(RUNNING_NODE_FILE).exists());
    }

    /// The start-time bound is inclusive: a process of ANOTHER version that
    /// started in the same second as the install is the replaced one.
    #[test]
    fn another_version_started_in_the_install_second_is_not_charged() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        setup_probation(dir, "0.2.84", "0.2.83");
        let same_second = running_record(dir, "0.2.83", 0);
        assert!(matches!(
            handle_post_stop_at(dir, "101", "0.2.84", Some(&same_second)),
            PostStopOutcome::NotChargedToProbation { .. }
        ));
        // One second later is after the install, so it counts.
        let after = running_record(dir, "0.2.83", -1);
        assert_eq!(
            handle_post_stop_at(dir, "101", "0.2.84", Some(&after)),
            PostStopOutcome::CrashRecorded { crash_count: 1 }
        );
    }

    /// The record does not change the #6699 marker handling, which runs first.
    #[test]
    fn the_record_does_not_change_stale_expired_or_future_marker_handling() {
        // A marker for another version than the binary on disk is stale:
        // removed, and the stop proceeds, whatever the record says.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        setup_probation(dir, "0.2.84", "0.2.83");
        let old = running_record(dir, "0.2.83", 600);
        assert_eq!(
            handle_post_stop_at(dir, "101", "0.2.99", Some(&old)),
            PostStopOutcome::Proceed
        );
        assert!(read_probation_at(dir).is_none());

        // An expired marker: proceeds, removed.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        setup_probation(dir, "0.2.84", "0.2.83");
        let expired_at = now_unix() - PROBATION_MAX_AGE_SECS - 10;
        set_installed_at(dir, expired_at);
        let old = running_record(dir, "0.2.83", 600);
        assert_eq!(
            handle_post_stop_at(dir, "101", "0.2.84", Some(&old)),
            PostStopOutcome::Proceed
        );
        assert!(read_probation_at(dir).is_none());

        // A marker more than a day in the future is re-stamped to now before
        // the record is compared, so a process started a minute ago is the
        // replaced one.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        setup_probation(dir, "0.2.84", "0.2.83");
        set_installed_at(dir, now_unix() + PROBATION_RESTAMP_AHEAD_SECS + 3600);
        let old = RunningNodeRecord {
            version: "0.2.83".to_string(),
            invocation_id: INVOCATION.to_string(),
            started_at_unix: now_unix() - 60,
        };
        assert!(matches!(
            handle_post_stop_at(dir, "101", "0.2.84", Some(&old)),
            PostStopOutcome::NotChargedToProbation { .. }
        ));
        let marker = read_probation_at(dir).unwrap();
        assert!(marker.installed_at_unix <= now_unix(), "re-stamped");
        assert_eq!(marker.crash_count, 0);
    }

    /// N's own record dated BEFORE the install (the clock was behind when N
    /// started, or stepped back): the versions match, so the crash counts.
    #[test]
    fn the_new_version_s_own_record_dated_before_the_install_still_counts() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        setup_probation(dir, "0.2.84", "0.2.83");
        let own_early = running_record(dir, "0.2.84", 3600);
        assert_eq!(
            handle_post_stop_at(dir, "101", "0.2.84", Some(&own_early)),
            PostStopOutcome::CrashRecorded { crash_count: 1 }
        );
    }

    #[test]
    fn voluntary_update_exit_42_during_probation_is_not_a_crash() {
        // M2 regression: a healthy node stepping forward to a newer release with
        // exit 42 inside its probation window must NOT be counted as a crash
        // (which would cause a spurious backward rollback during a release
        // cascade). It must Proceed and leave crash_count untouched.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        setup_probation(dir, "0.2.84", "0.2.83");

        for _ in 0..ROLLBACK_CRASH_THRESHOLD + 2 {
            assert_eq!(
                handle_post_stop_at(dir, "42", "0.2.84", None),
                PostStopOutcome::Proceed
            );
            let state = read_probation_at(dir).expect("marker preserved");
            assert_eq!(
                state.crash_count, 0,
                "exit 42 must not increment crash_count"
            );
        }
    }

    #[test]
    fn clean_exit_codes_during_probation_are_not_crashes() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        setup_probation(dir, "0.2.84", "0.2.83");
        for s in ["0", "43"] {
            assert_eq!(
                handle_post_stop_at(dir, s, "0.2.84", None),
                PostStopOutcome::Proceed
            );
            assert_eq!(read_probation_at(dir).unwrap().crash_count, 0);
        }
    }

    #[test]
    fn pinned_version_is_not_reapplied_but_newer_is_allowed() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        pin_known_bad_at(dir, "0.2.84").unwrap();

        assert!(is_version_pinned_bad_at(dir, "0.2.84"));
        assert!(!is_version_pinned_bad_at(dir, "0.2.85"));
        assert!(!is_version_pinned_bad_at(dir, "0.2.83"));

        // A successful forward install supersedes the pin.
        let live = dir.join("freenet");
        write_dummy_binary(&live, b"NEWER");
        let meta = KnownGoodMeta {
            size: 5,
            sha256: "x".repeat(64),
        };
        begin_probation_at(dir, "0.2.85", "0.2.83", &live, &meta).unwrap();
        assert!(!is_version_pinned_bad_at(dir, "0.2.84"));
    }

    /// Set the pin file's modification time to `at`.
    fn date_pin(dir: &Path, at: SystemTime) {
        std::fs::OpenOptions::new()
            .write(true)
            .open(dir.join(KNOWN_BAD_FILE))
            .unwrap()
            .set_modified(at)
            .unwrap();
    }

    #[test]
    fn a_known_bad_pin_expires_after_its_ttl() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = SystemTime::now();
        let second = std::time::Duration::from_secs(1);

        pin_known_bad_at(dir, "0.2.84").unwrap();
        date_pin(dir, now - KNOWN_BAD_PIN_TTL + 60 * second);
        assert!(
            is_version_pinned_bad_at_time(dir, "0.2.84", now),
            "a pin one minute short of its TTL still refuses the version"
        );

        date_pin(dir, now - KNOWN_BAD_PIN_TTL);
        assert!(
            !is_version_pinned_bad_at_time(dir, "0.2.84", now),
            "a pin at its TTL no longer refuses the version"
        );
        assert!(
            dir.join(KNOWN_BAD_FILE).exists(),
            "a check does not remove the pin"
        );
        let meta = KnownGoodMeta {
            size: 1,
            sha256: "0".repeat(64),
        };
        begin_probation_at(dir, "0.2.84", "0.2.80", &dir.join("freenet"), &meta).unwrap();
        assert!(
            !dir.join(KNOWN_BAD_FILE).exists(),
            "beginning probation removes the pin, which is what lets the Nix wrapper stop seeing it"
        );
        assert_eq!(KNOWN_BAD_PIN_TTL.as_secs(), 7 * 24 * 3600);
    }

    #[test]
    fn a_known_bad_pin_dated_beyond_its_ttl_in_the_future_has_expired() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = SystemTime::now();
        let hour = std::time::Duration::from_secs(3600);

        pin_known_bad_at(dir, "0.2.84").unwrap();
        date_pin(dir, now + hour);
        assert!(
            is_version_pinned_bad_at_time(dir, "0.2.84", now),
            "a clock that moved back an hour keeps the pin"
        );
        date_pin(dir, now + KNOWN_BAD_PIN_TTL + hour);
        assert!(
            !is_version_pinned_bad_at_time(dir, "0.2.84", now),
            "a pin dated further ahead than its TTL cannot hold the version forever"
        );
    }

    #[test]
    fn an_expired_pin_does_not_unpin_another_version_and_a_new_rollback_repins() {
        // The protection against a genuinely bad release survives the expiry:
        // after the pin lapses, a reinstall goes on probation and its crash
        // loop rolls back and pins it again.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        pin_known_bad_at(dir, "0.2.84").unwrap();
        date_pin(dir, SystemTime::now() - KNOWN_BAD_PIN_TTL);
        assert!(!is_version_pinned_bad_at(dir, "0.2.84"));

        setup_probation(dir, "0.2.84", "0.2.83");
        for _ in 1..ROLLBACK_CRASH_THRESHOLD {
            assert!(matches!(
                handle_post_stop_at(dir, "101", "0.2.84", None),
                PostStopOutcome::CrashRecorded { .. }
            ));
        }
        assert!(matches!(
            handle_post_stop_at(dir, "101", "0.2.84", None),
            PostStopOutcome::RolledBack { .. }
        ));
        assert!(is_version_pinned_bad_at(dir, "0.2.84"));
    }

    /// A symlink planted at a write's temporary name, pointing at `victim`.
    #[cfg(unix)]
    fn plant_link(at: &Path, victim: &Path) {
        std::os::unix::fs::symlink(victim, at).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn create_exclusive_never_follows_or_reuses_an_existing_name() {
        let tmp = tempfile::tempdir().unwrap();
        let victim = tmp.path().join("victim");
        std::fs::write(&victim, b"precious").unwrap();
        let link = tmp.path().join("link");
        plant_link(&link, &victim);
        let dangling = tmp.path().join("dangling");
        plant_link(&dangling, &tmp.path().join("does-not-exist"));

        for path in [&link, &dangling, &victim] {
            let err = create_exclusive(path, 0o644).unwrap_err();
            assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists, "{path:?}");
        }
        assert_eq!(std::fs::read(&victim).unwrap(), b"precious");
        assert!(!tmp.path().join("does-not-exist").exists());
    }

    #[cfg(unix)]
    #[test]
    fn state_writes_do_not_follow_a_symlink_at_their_temporary_name() {
        // A symlink planted at a fixed temporary name must not make the
        // writer (possibly privileged) write through it.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("state");
        std::fs::create_dir(&dir).unwrap();
        let victim = tmp.path().join("victim");
        std::fs::write(&victim, b"precious").unwrap();

        plant_link(&dir.join(format!(".{KNOWN_BAD_FILE}.tmp")), &victim);
        pin_known_bad_at(&dir, "0.2.84").unwrap();
        assert_eq!(read_known_bad_at(&dir).as_deref(), Some("0.2.84"));

        let binary = tmp.path().join("freenet");
        write_dummy_binary(&binary, b"GOOD-BINARY");
        plant_link(&dir.join(format!("{KNOWN_GOOD_BINARY_FILE}.tmp")), &victim);
        capture_known_good_at(&dir, &binary).unwrap();
        assert_eq!(
            std::fs::read(dir.join(KNOWN_GOOD_BINARY_FILE)).unwrap(),
            b"GOOD-BINARY"
        );

        plant_link(&tmp.path().join(".freenet.rollback.tmp"), &victim);
        restore_binary(&dir.join(KNOWN_GOOD_BINARY_FILE), &binary).unwrap();

        assert_eq!(std::fs::read(&victim).unwrap(), b"precious");
        assert!(std::fs::symlink_metadata(&victim).unwrap().is_file());
    }

    #[cfg(unix)]
    #[test]
    fn a_record_write_replaces_a_symlink_at_the_record_name_instead_of_following_it() {
        let tmp = tempfile::tempdir().unwrap();
        let victim = tmp.path().join("victim");
        std::fs::write(&victim, b"precious").unwrap();
        let record = tmp.path().join(UPDATE_COOLDOWN_FILE);
        plant_link(&record, &victim);

        atomic_write_record(&record, b"{}").unwrap();
        assert_eq!(std::fs::read(&victim).unwrap(), b"precious");
        assert!(std::fs::symlink_metadata(&record).unwrap().is_file());
    }

    #[test]
    fn rollback_is_bounded_to_one_generation() {
        // After a rollback there is no probation marker, so a further crash of
        // the rolled-back version does NOT trigger a second rollback.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        setup_probation(dir, "0.2.84", "0.2.83");
        for _ in 0..ROLLBACK_CRASH_THRESHOLD {
            handle_post_stop_at(dir, "101", "0.2.84", None);
        }
        assert!(read_probation_at(dir).is_none());
        // Now running the rolled-back version; another crash is a no-op Proceed.
        assert_eq!(
            handle_post_stop_at(dir, "101", "0.2.83", None),
            PostStopOutcome::Proceed
        );
    }

    #[test]
    fn no_probation_means_proceed() {
        let tmp = tempfile::tempdir().unwrap();
        assert_eq!(
            handle_post_stop_at(tmp.path(), "101", "0.2.84", None),
            PostStopOutcome::Proceed
        );
    }

    #[test]
    fn stale_marker_for_other_version_proceeds_and_is_cleared() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        setup_probation(dir, "0.2.84", "0.2.83");
        // A DIFFERENT version crashed than the marker describes.
        assert_eq!(
            handle_post_stop_at(dir, "101", "0.2.99", None),
            PostStopOutcome::Proceed
        );
        assert!(read_probation_at(dir).is_none());
    }

    /// Sets the marker's `installed_at_unix` in a temp dir set up by
    /// [`setup_probation`].
    fn set_installed_at(dir: &Path, installed_at_unix: u64) {
        let mut state = read_probation_at(dir).unwrap();
        state.installed_at_unix = installed_at_unix;
        write_probation_at(dir, &state).unwrap();
    }

    #[test]
    fn not_a_crash_stop_clears_a_marker_for_another_version() {
        // #6667: the in-process wrapper gates its probation `freenet update` on
        // the marker existing, so a stale marker must be cleared on a
        // not-a-crash stop too, or every such stop keeps taking that path.
        for status in ["0", "2", "42", "44", "46"] {
            let tmp = tempfile::tempdir().unwrap();
            let dir = tmp.path();
            setup_probation(dir, "0.2.84", "0.2.83");
            assert_eq!(
                handle_post_stop_at(dir, status, "0.2.99", None),
                PostStopOutcome::Proceed,
                "status {status}"
            );
            assert!(read_probation_at(dir).is_none(), "status {status}");
        }
    }

    #[test]
    fn not_a_crash_stop_clears_an_aged_out_marker() {
        for status in ["0", "2", "42", "44", "46"] {
            let tmp = tempfile::tempdir().unwrap();
            let dir = tmp.path();
            setup_probation(dir, "0.2.84", "0.2.83");
            set_installed_at(dir, now_unix() - PROBATION_MAX_AGE_SECS - 60);
            assert_eq!(
                handle_post_stop_at(dir, status, "0.2.84", None),
                PostStopOutcome::Proceed,
                "status {status}"
            );
            assert!(read_probation_at(dir).is_none(), "status {status}");
        }
    }

    #[test]
    fn not_a_crash_stop_keeps_a_current_marker() {
        // A clean stop during live probation must not end probation: the
        // marker, and its crash count, are kept for the next crash.
        for status in ["0", "2", "42", "44", "46"] {
            let tmp = tempfile::tempdir().unwrap();
            let dir = tmp.path();
            setup_probation(dir, "0.2.84", "0.2.83");
            let before = read_probation_at(dir).unwrap();
            assert_eq!(
                handle_post_stop_at(dir, status, "0.2.84", None),
                PostStopOutcome::Proceed,
                "status {status}"
            );
            assert_eq!(read_probation_at(dir), Some(before), "status {status}");
        }
    }

    #[test]
    fn future_dated_marker_still_rolls_back_a_crash_loop() {
        // #6667 review: a clock stepped back by more than the max age after an
        // install must not drop rollback for a release that crash-loops.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let live = setup_probation(dir, "0.2.84", "0.2.83");
        set_installed_at(dir, now_unix().saturating_add(2 * PROBATION_MAX_AGE_SECS));
        for expected in 1..ROLLBACK_CRASH_THRESHOLD {
            assert_eq!(
                handle_post_stop_at(dir, "101", "0.2.84", None),
                PostStopOutcome::CrashRecorded {
                    crash_count: expected
                }
            );
        }
        assert!(matches!(
            handle_post_stop_at(dir, "101", "0.2.84", None),
            PostStopOutcome::RolledBack { .. }
        ));
        assert_eq!(std::fs::read(&live).unwrap(), b"GOOD-BINARY");
    }

    #[test]
    fn marker_far_in_the_future_is_restamped_not_permanently_fresh() {
        // #6667: an install time more than a day ahead of the clock (a reset
        // clock, or a corrupt value such as u64::MAX) is re-stamped to now on the
        // first post-stop run, whatever the status, keeping the crash count.
        // It then expires PROBATION_MAX_AGE_SECS later instead of never.
        for status in ["101", "0", "46"] {
            for ahead in [
                PROBATION_RESTAMP_AHEAD_SECS + 60,
                u64::MAX.saturating_sub(now_unix()),
            ] {
                let tmp = tempfile::tempdir().unwrap();
                let dir = tmp.path();
                setup_probation(dir, "0.2.84", "0.2.83");
                let mut state = read_probation_at(dir).unwrap();
                state.crash_count = 1;
                state.installed_at_unix = now_unix().saturating_add(ahead);
                write_probation_at(dir, &state).unwrap();

                let before = now_unix();
                handle_post_stop_at(dir, status, "0.2.84", None);
                let after = now_unix();
                let state = read_probation_at(dir).expect("marker kept");
                assert!(
                    (before..=after).contains(&state.installed_at_unix),
                    "status {status}, ahead {ahead}: re-stamped to now"
                );
                let count = if status == "101" { 2 } else { 1 };
                assert_eq!(state.crash_count, count, "status {status}, ahead {ahead}");
            }
        }
    }

    #[test]
    fn restamped_marker_expires_after_max_age() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        setup_probation(dir, "0.2.84", "0.2.83");
        set_installed_at(dir, u64::MAX);
        handle_post_stop_at(dir, "0", "0.2.84", None);
        let stamped = read_probation_at(dir).unwrap();
        assert!(!probation_expired(&stamped, now_unix()));
        assert!(probation_expired(
            &stamped,
            stamped.installed_at_unix + PROBATION_MAX_AGE_SECS + 1
        ));
        // Time passing (simulated by back-dating) ends it on the next stop.
        set_installed_at(
            dir,
            stamped
                .installed_at_unix
                .saturating_sub(PROBATION_MAX_AGE_SECS + 60),
        );
        assert_eq!(
            handle_post_stop_at(dir, "101", "0.2.84", None),
            PostStopOutcome::Proceed
        );
        assert!(read_probation_at(dir).is_none());
    }

    #[test]
    fn clock_skew_under_a_day_keeps_the_real_install_time() {
        // #6667 review: a clock some hours behind (RTC, timezone or dual-boot
        // skew) must not re-stamp the marker. It stays live through the skew,
        // and once the clock corrects it has its true age, so a crash loop
        // still rolls back.
        for skew in [300, 5 * 3600, PROBATION_RESTAMP_AHEAD_SECS - 60] {
            let tmp = tempfile::tempdir().unwrap();
            let dir = tmp.path();
            let live = setup_probation(dir, "0.2.84", "0.2.83");
            let installed_at = now_unix().saturating_add(skew);
            set_installed_at(dir, installed_at);
            assert_eq!(
                handle_post_stop_at(dir, "101", "0.2.84", None),
                PostStopOutcome::CrashRecorded { crash_count: 1 },
                "skew {skew}"
            );
            assert_eq!(
                read_probation_at(dir).unwrap().installed_at_unix,
                installed_at,
                "skew {skew}: not re-stamped"
            );

            // The clock corrects forward to the install time: model it by
            // moving the marker back by the same skew.
            set_installed_at(dir, installed_at.saturating_sub(skew));
            assert!(read_unexpired_probation_at(dir).is_some(), "skew {skew}");
            for expected in 2..ROLLBACK_CRASH_THRESHOLD {
                assert_eq!(
                    handle_post_stop_at(dir, "101", "0.2.84", None),
                    PostStopOutcome::CrashRecorded {
                        crash_count: expected
                    },
                    "skew {skew}"
                );
            }
            assert!(
                matches!(
                    handle_post_stop_at(dir, "101", "0.2.84", None),
                    PostStopOutcome::RolledBack { .. }
                ),
                "skew {skew}"
            );
            assert_eq!(std::fs::read(&live).unwrap(), b"GOOD-BINARY");
        }
    }

    #[test]
    fn wrapper_gate_predicate_ignores_only_an_expired_marker() {
        // #6667: what the in-process wrapper's probation gate reads.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        assert!(read_unexpired_probation_at(dir).is_none(), "no marker");

        setup_probation(dir, "0.2.84", "0.2.83");
        assert!(read_unexpired_probation_at(dir).is_some(), "current marker");

        // Inside the max age is live and past it is not (margins of 60 s or
        // more against the real clock; exact boundaries are asserted below).
        // A future-dated marker stays live: a clock step must not drop
        // rollback, and the post-stop run re-stamps it.
        let now = now_unix();
        set_installed_at(dir, now.saturating_sub(PROBATION_MAX_AGE_SECS - 60));
        assert!(read_unexpired_probation_at(dir).is_some(), "inside max age");
        set_installed_at(dir, now.saturating_sub(PROBATION_MAX_AGE_SECS + 60));
        assert!(read_unexpired_probation_at(dir).is_none(), "past max age");
        set_installed_at(dir, now.saturating_add(PROBATION_MAX_AGE_SECS + 60));
        assert!(read_unexpired_probation_at(dir).is_some(), "far future");
        set_installed_at(dir, u64::MAX);
        assert!(read_unexpired_probation_at(dir).is_some(), "u64::MAX");
        set_installed_at(dir, 0);
        assert!(read_unexpired_probation_at(dir).is_none(), "epoch");
        // Reading never removes the marker: the wrapper is read-only.
        assert!(read_probation_at(dir).is_some());

        let state = read_probation_at(dir).unwrap();
        let at = |t| ProbationState {
            installed_at_unix: t,
            ..state.clone()
        };
        assert!(!probation_expired(
            &at(1_000),
            1_000 + PROBATION_MAX_AGE_SECS
        ));
        assert!(probation_expired(
            &at(1_000),
            1_000 + PROBATION_MAX_AGE_SECS + 1
        ));
        assert!(!probation_expired(
            &at(1_001 + PROBATION_MAX_AGE_SECS),
            1_000
        ));
        // A clock reading of 0 (`now_unix` on a pre-epoch clock) does not panic.
        assert!(!probation_expired(&at(u64::MAX), 0));
    }

    #[test]
    fn wrapper_probation_gate_uses_the_unexpired_predicate() {
        // #6667: the wrapper decided probation from the marker's existence
        // alone. Pin its gate to the shared predicate. Scraped from another
        // file, so this test's own literals cannot satisfy it.
        let src = include_str!("service/wrapper.rs");
        let start = src
            .match_indices("let probation_crash = ")
            .find(|(i, _)| {
                let line_start = src[..*i].rfind('\n').map_or(0, |n| n + 1);
                src[line_start..*i].trim().is_empty()
            })
            .map(|(i, _)| i)
            .expect("wrapper.rs: `let probation_crash =` not found at statement position");
        let stmt: String = src[start..start + src[start..].find(';').expect("statement end")]
            .split_whitespace()
            .collect();
        // The decision itself is unit-tested through `is_probation_crash`
        // (`commands::service::tests`); this pins that the loop calls it with
        // the unexpired-marker predicate and nothing else.
        assert_eq!(
            stmt,
            "letprobation_crash=is_probation_crash(exit_code,is_port_conflict,\
             super::super::rollback::read_unexpired_probation().is_some(),)",
            "the wrapper's probation gate must be is_probation_crash over \
             read_unexpired_probation (#6667)"
        );
        for raw in ["rollback::read_probation()", "read_probation_at("] {
            assert!(
                !src.contains(raw),
                "wrapper.rs must not read the probation marker without the expiry check (#6667)"
            );
        }
    }

    #[test]
    fn aged_out_marker_is_treated_as_committed() {
        // S5: a probation marker older than PROBATION_MAX_AGE_SECS is stale; a
        // crash then must NOT roll back a long-healthy version.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let live = setup_probation(dir, "0.2.84", "0.2.83");

        // Backdate installed_at beyond the TTL.
        let mut state = read_probation_at(dir).unwrap();
        state.installed_at_unix = now_unix().saturating_sub(PROBATION_MAX_AGE_SECS + 60);
        write_probation_at(dir, &state).unwrap();

        assert_eq!(
            handle_post_stop_at(dir, "101", "0.2.84", None),
            PostStopOutcome::Proceed
        );
        assert!(read_probation_at(dir).is_none(), "stale marker cleared");
        assert_eq!(std::fs::read(&live).unwrap(), b"BAD-BINARY", "no rollback");
    }

    #[test]
    fn corrupt_known_good_blob_does_not_brick() {
        // S3: if the retained known-good blob is truncated/corrupt, the
        // integrity check must fail, leave the running binary untouched, and
        // NOT pin (we never restored).
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let live = setup_probation(dir, "0.2.84", "0.2.83");

        // Corrupt the snapshot (truncate to different content/size).
        std::fs::write(known_good_path(dir), b"TRUNC").unwrap();

        for _ in 0..ROLLBACK_CRASH_THRESHOLD - 1 {
            handle_post_stop_at(dir, "101", "0.2.84", None);
        }
        let PostStopOutcome::RollbackUnavailable { reason } =
            handle_post_stop_at(dir, "101", "0.2.84", None)
        else {
            panic!("expected RollbackUnavailable");
        };
        assert!(reason.contains("integrity"), "reason: {reason}");
        // Running binary untouched (still the bad version), not pinned.
        assert_eq!(std::fs::read(&live).unwrap(), b"BAD-BINARY");
        assert!(!is_version_pinned_bad_at(dir, "0.2.84"));
        // Marker dropped so we stop re-attempting the unusable target.
        assert!(read_probation_at(dir).is_none());
    }

    #[test]
    fn pin_write_failure_aborts_rollback_without_restoring() {
        // S6: if the known-bad pin can't be persisted, do NOT restore — that
        // would let the good version re-install the bad one and oscillate.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let live = setup_probation(dir, "0.2.84", "0.2.83");

        // Make the pin path un-writable by occupying it with a directory, so
        // the final rename in atomic_write fails.
        std::fs::create_dir(dir.join(KNOWN_BAD_FILE)).unwrap();

        for _ in 0..ROLLBACK_CRASH_THRESHOLD - 1 {
            handle_post_stop_at(dir, "101", "0.2.84", None);
        }
        let PostStopOutcome::RollbackUnavailable { reason } =
            handle_post_stop_at(dir, "101", "0.2.84", None)
        else {
            panic!("expected RollbackUnavailable");
        };
        assert!(reason.contains("pin"), "reason: {reason}");
        // Did NOT restore (still the bad binary), marker left for retry.
        assert_eq!(std::fs::read(&live).unwrap(), b"BAD-BINARY");
        assert!(read_probation_at(dir).is_some());
    }

    #[test]
    fn rollback_unavailable_when_known_good_missing() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let live = setup_probation(dir, "0.2.84", "0.2.83");
        std::fs::remove_file(known_good_path(dir)).unwrap();

        for _ in 0..ROLLBACK_CRASH_THRESHOLD - 1 {
            handle_post_stop_at(dir, "101", "0.2.84", None);
        }
        assert!(matches!(
            handle_post_stop_at(dir, "101", "0.2.84", None),
            PostStopOutcome::RollbackUnavailable { .. }
        ));
        assert_eq!(std::fs::read(&live).unwrap(), b"BAD-BINARY");
        assert!(read_probation_at(dir).is_none());
    }

    /// A rollback that could not run for a transient reason (here the retained
    /// known-good binary cannot be read) leaves the probation marker, so a
    /// later crash retries it and succeeds once the cause is gone. Pinned
    /// because the QUIC crash-loop backoff (#6151) must not clear the marker
    /// meanwhile (`freenet.rs`'s `wait_for_healthy_window`): this is the case
    /// a commit during the backoff's wait would have destroyed.
    #[test]
    fn a_rollback_that_could_not_run_is_retried_by_a_later_crash() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let live = setup_probation(dir, "0.2.84", "0.2.83");
        let known_good = known_good_path(dir);
        let blob = std::fs::read(&known_good).unwrap();
        // A directory where the blob should be: opening it works, reading fails.
        std::fs::remove_file(&known_good).unwrap();
        std::fs::create_dir(&known_good).unwrap();

        for _ in 0..ROLLBACK_CRASH_THRESHOLD - 1 {
            handle_post_stop_at(dir, "101", "0.2.84", None);
        }
        for attempt in 0..2 {
            let PostStopOutcome::RollbackUnavailable { reason } =
                handle_post_stop_at(dir, "101", "0.2.84", None)
            else {
                panic!("expected RollbackUnavailable at attempt {attempt}");
            };
            assert!(reason.contains("cannot read known-good"), "{reason}");
            assert!(
                read_probation_at(dir).is_some(),
                "the marker must stay for a later crash to retry (attempt {attempt})"
            );
        }
        std::fs::remove_dir(&known_good).unwrap();
        std::fs::write(&known_good, &blob).unwrap();
        assert!(matches!(
            handle_post_stop_at(dir, "101", "0.2.84", None),
            PostStopOutcome::RolledBack { .. }
        ));
        assert_eq!(std::fs::read(&live).unwrap(), b"GOOD-BINARY");
    }

    #[test]
    fn prepare_known_good_preserves_blob_and_label_for_genuine_chained_install() {
        // Genuine chained install (existing marker is for the running version,
        // blob present): keep the existing blob and carry its label forward.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        setup_probation(dir, "0.2.84", "0.2.83"); // blob = the 0.2.83 (GOOD) binary
        let blob_before = std::fs::read(known_good_path(dir)).unwrap();
        let existing = read_probation_at(dir).unwrap();
        // The running binary is the 0.2.84 (BAD) content from setup_probation.
        let live = dir.join("bin").join("freenet");

        let (meta, previous) = prepare_known_good_for_install_at(dir, "0.2.84", &live).unwrap();

        // Carried forward: previous == 0.2.83, blob unchanged, meta matches marker.
        assert_eq!(previous, "0.2.83");
        assert_eq!(std::fs::read(known_good_path(dir)).unwrap(), blob_before);
        assert_eq!(meta.size, existing.rollback_size);
        assert_eq!(meta.sha256, existing.rollback_sha256);
    }

    #[test]
    fn prepare_known_good_recaptures_when_blob_externally_deleted() {
        // #2 regression: if the known-good blob is externally deleted while a
        // marker persists, a chained install must re-capture the CURRENT binary
        // and label it the CURRENT version — never carry a stale label forward
        // onto a freshly-captured blob (which would restore the wrong binary and
        // report the wrong version on a later rollback).
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let live = setup_probation(dir, "0.2.84", "0.2.83");
        // External deletion of the blob while the marker (new=0.2.84) remains.
        std::fs::remove_file(known_good_path(dir)).unwrap();

        let (meta, previous) = prepare_known_good_for_install_at(dir, "0.2.84", &live).unwrap();

        // Re-captured fresh: label is the current version, blob == current binary,
        // and the recorded meta matches the (re-captured) blob — they agree.
        assert_eq!(previous, "0.2.84");
        assert!(known_good_path(dir).exists());
        assert_eq!(
            std::fs::read(known_good_path(dir)).unwrap(),
            std::fs::read(&live).unwrap()
        );
        let (size, hash) = sha256_file(&known_good_path(dir)).unwrap();
        assert_eq!(meta.size, size);
        assert_eq!(meta.sha256, hash);
    }

    #[test]
    fn prepare_known_good_recaptures_when_marker_aged_out() {
        // A marker for the CURRENT version that survived past the TTL means the
        // current version has actually run fine for a long time (commit failed
        // to clear it). The next install must NOT carry the stale older blob
        // forward — it must re-capture the current binary as the known-good.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let live = setup_probation(dir, "0.2.84", "0.2.83");
        // Backdate the marker beyond the TTL.
        let mut state = read_probation_at(dir).unwrap();
        state.installed_at_unix = now_unix().saturating_sub(PROBATION_MAX_AGE_SECS + 60);
        write_probation_at(dir, &state).unwrap();

        let (meta, previous) = prepare_known_good_for_install_at(dir, "0.2.84", &live).unwrap();

        // Re-captured: label is the current version (not the stale 0.2.83), and
        // the blob is the current binary, so blob and label agree.
        assert_eq!(previous, "0.2.84");
        assert_eq!(
            std::fs::read(known_good_path(dir)).unwrap(),
            std::fs::read(&live).unwrap()
        );
        let (size, hash) = sha256_file(&known_good_path(dir)).unwrap();
        assert_eq!(meta.size, size);
        assert_eq!(meta.sha256, hash);
    }

    #[test]
    fn prepare_known_good_recaptures_for_stale_marker_other_version() {
        // A leftover marker for a DIFFERENT version than the one being replaced
        // must be ignored: capture fresh + label the current version.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        setup_probation(dir, "0.2.84", "0.2.83"); // stale marker (new=0.2.84)
        let live = dir.join("freenet2");
        write_dummy_binary(&live, b"V88-CONTENT");

        // Replacing version 0.2.88 (NOT the stale marker's 0.2.84).
        let (meta, previous) = prepare_known_good_for_install_at(dir, "0.2.88", &live).unwrap();

        assert_eq!(previous, "0.2.88");
        assert_eq!(std::fs::read(known_good_path(dir)).unwrap(), b"V88-CONTENT");
        let (size, hash) = sha256_file(&known_good_path(dir)).unwrap();
        assert_eq!(meta.size, size);
        assert_eq!(meta.sha256, hash);
    }

    #[cfg(unix)]
    #[test]
    fn crash_count_write_failure_is_rollback_unavailable() {
        // If the probation crash count can't be persisted (full/unwritable state
        // dir), we must surface RollbackUnavailable rather than silently
        // under-counting forever (a lost increment would never reach threshold).
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        setup_probation(dir, "0.2.84", "0.2.83");

        // Make the state dir read-only so the marker write (temp + rename) fails,
        // while the existing marker + blob remain readable.
        let orig = std::fs::metadata(dir).unwrap().permissions();
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o555)).unwrap();

        let outcome = handle_post_stop_at(dir, "101", "0.2.84", None);

        // Restore perms before any assertion so tempdir cleanup always works.
        std::fs::set_permissions(dir, orig).unwrap();

        let PostStopOutcome::RollbackUnavailable { reason } = outcome else {
            panic!("expected RollbackUnavailable, got {outcome:?}");
        };
        assert!(reason.contains("persist"), "reason: {reason}");
    }

    #[test]
    fn restore_binary_preserves_source_and_replaces_target() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let src = dir.join("good");
        let target = dir.join("live");
        write_dummy_binary(&src, b"SRC-GOOD");
        write_dummy_binary(&target, b"TARGET-BAD");

        restore_binary(&src, &target).unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), b"SRC-GOOD");
        // Source binary is preserved (never deleted).
        assert_eq!(std::fs::read(&src).unwrap(), b"SRC-GOOD");
    }

    #[test]
    fn should_rollback_threshold() {
        assert!(!should_rollback(0));
        assert!(!should_rollback(ROLLBACK_CRASH_THRESHOLD - 1));
        assert!(should_rollback(ROLLBACK_CRASH_THRESHOLD));
        assert!(should_rollback(ROLLBACK_CRASH_THRESHOLD + 1));
    }

    #[test]
    fn corrupt_probation_marker_reads_as_none() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        std::fs::write(dir.join(PROBATION_FILE), "{not valid json").unwrap();
        assert!(read_probation_at(dir).is_none());
        assert_eq!(
            handle_post_stop_at(dir, "101", "0.2.84", None),
            PostStopOutcome::Proceed
        );
    }

    #[test]
    fn install_gate_engages_after_threshold_failures_of_same_version() {
        // Core #4073 regression: repeated failed installs of the SAME version
        // must, after the threshold, gate that version out of update detection —
        // this is what bounds the detect → exit 42 → failed install → restart
        // loop a bad manifest/checksum would otherwise sustain forever.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();

        for n in 1..INSTALL_FAILURE_GATE_THRESHOLD {
            record_install_failure_at(dir, "0.2.90");
            assert!(
                !is_version_install_gated_at(dir, "0.2.90"),
                "below threshold ({n}) must not gate yet"
            );
        }
        record_install_failure_at(dir, "0.2.90");
        assert!(
            is_version_install_gated_at(dir, "0.2.90"),
            "threshold reached: version must be gated"
        );
    }

    #[test]
    fn install_gate_expires_after_its_ttl_and_closes_again_on_the_next_failure() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        for _ in 0..INSTALL_FAILURE_GATE_THRESHOLD {
            record_install_failure_at(dir, "0.2.90");
        }
        let last = read_install_failures_at(dir).unwrap().last_failure_unix;
        let ttl = INSTALL_FAILURE_GATE_TTL.as_secs();
        assert_eq!(ttl, 24 * 3600);
        assert!(is_version_install_gated_at_time(
            dir,
            "0.2.90",
            last + ttl - 1
        ));
        assert!(
            !is_version_install_gated_at_time(dir, "0.2.90", last + ttl),
            "a corrected re-upload under the same tag is tried once the gate expires"
        );

        // The retry fails as well: the gate closes again at once.
        record_install_failure_at(dir, "0.2.90");
        assert!(is_version_install_gated_at(dir, "0.2.90"));
    }

    #[test]
    fn a_gate_record_without_a_failure_time_or_dated_far_ahead_has_expired() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        // Written by a binary from before the field existed.
        std::fs::write(
            dir.join(INSTALL_FAILURES_FILE),
            br#"{"version":"0.2.90","count":5}"#,
        )
        .unwrap();
        assert!(!is_version_install_gated_at(dir, "0.2.90"));

        let now = now_unix();
        let ahead = InstallFailureState {
            version: "0.2.90".into(),
            count: INSTALL_FAILURE_GATE_THRESHOLD,
            last_failure_unix: now + INSTALL_FAILURE_GATE_TTL.as_secs() + 3600,
        };
        write_install_failures_at(dir, &ahead).unwrap();
        assert!(!is_version_install_gated_at_time(dir, "0.2.90", now));
    }

    #[test]
    fn install_gate_allows_strictly_newer_version() {
        // A gated version must NOT block a different (newer) release — the fix.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        for _ in 0..INSTALL_FAILURE_GATE_THRESHOLD {
            record_install_failure_at(dir, "0.2.90");
        }
        assert!(is_version_install_gated_at(dir, "0.2.90"));
        assert!(
            !is_version_install_gated_at(dir, "0.2.91"),
            "a newer version must not be gated by an older version's failures"
        );
    }

    #[test]
    fn install_gate_resets_when_target_version_changes() {
        // If a newer release becomes the failing target, the counter resets to
        // track it (count 1), so the old version's accumulated failures don't
        // instantly gate the new one.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        for _ in 0..INSTALL_FAILURE_GATE_THRESHOLD {
            record_install_failure_at(dir, "0.2.90");
        }
        assert!(is_version_install_gated_at(dir, "0.2.90"));

        record_install_failure_at(dir, "0.2.91");
        let state = read_install_failures_at(dir).unwrap();
        assert_eq!(state.version, "0.2.91");
        assert_eq!(state.count, 1, "new target starts a fresh count");
        assert!(!is_version_install_gated_at(dir, "0.2.91"));
        // The old version is no longer tracked, so it is no longer gated either.
        assert!(!is_version_install_gated_at(dir, "0.2.90"));
    }

    #[test]
    fn install_gate_cleared_on_success() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        for _ in 0..INSTALL_FAILURE_GATE_THRESHOLD {
            record_install_failure_at(dir, "0.2.90");
        }
        assert!(is_version_install_gated_at(dir, "0.2.90"));

        clear_install_failures_at(dir);
        assert!(read_install_failures_at(dir).is_none());
        assert!(!is_version_install_gated_at(dir, "0.2.90"));
        // Clearing an already-clear counter is idempotent.
        clear_install_failures_at(dir);
        assert!(!is_version_install_gated_at(dir, "0.2.90"));
    }

    #[test]
    fn install_gate_degrades_safe_on_missing_or_corrupt() {
        // Degrade-safe (NOT fail-closed): a missing or corrupt record reads as
        // "not gated" so a torn file can never brick auto-update entirely.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();

        // Missing.
        assert!(!is_version_install_gated_at(dir, "0.2.90"));
        assert!(read_install_failures_at(dir).is_none());

        // Corrupt.
        std::fs::write(dir.join(INSTALL_FAILURES_FILE), "{not valid json").unwrap();
        assert!(read_install_failures_at(dir).is_none());
        assert!(!is_version_install_gated_at(dir, "0.2.90"));
    }

    #[test]
    fn install_gate_uses_atomic_write_no_temp_left_behind() {
        // Writes go through atomic_write (tmp + rename); no stray temp remains.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        record_install_failure_at(dir, "0.2.90");
        assert!(read_install_failures_at(dir).is_some());
        let leftover_tmp = dir.join(format!(".{INSTALL_FAILURES_FILE}.tmp"));
        assert!(
            !leftover_tmp.exists(),
            "atomic_write must not leave a temp file behind"
        );
        assert_eq!(temp_files(dir), Vec::<String>::new());
    }

    fn temp_files(dir: &Path) -> Vec<String> {
        std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|name| name.ends_with(".tmp"))
            .collect()
    }

    #[test]
    fn a_failed_atomic_write_leaves_no_temp_file() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let failed = atomic_write_record_with(
            &dir.join(UPDATE_COOLDOWN_FILE),
            b"x",
            |_, _| Err(std::io::Error::other("disk full")),
            set_record_mode,
        );
        assert!(failed.is_err());
        assert_eq!(temp_files(dir), Vec::<String>::new());
        // A failed rename (onto a non-empty directory) too.
        let target = dir.join("occupied");
        std::fs::create_dir(&target).unwrap();
        std::fs::write(target.join("x"), b"x").unwrap();
        assert!(atomic_write_record(&target, b"x").is_err());
        assert_eq!(temp_files(dir), Vec::<String>::new());
        assert!(atomic_write(&target, b"x").is_err());
        assert_eq!(temp_files(dir), Vec::<String>::new());
    }

    /// A filesystem that refuses chmod (vfat, exfat, some NFS/FUSE) must not
    /// fail the record write: the cooldown and download budget have no
    /// fallback.
    #[test]
    fn a_refused_chmod_does_not_fail_the_record_write() {
        use std::io::Write;
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join(UPDATE_COOLDOWN_FILE);
        atomic_write_record_with(
            &path,
            b"123",
            |f, b| f.write_all(b),
            |_| Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied)),
        )
        .expect("a refused chmod must not fail the write");
        assert_eq!(std::fs::read(&path).unwrap(), b"123");
        assert_eq!(temp_files(tmp.path()), Vec::<String>::new());
    }

    /// Concurrent writers (the node, the updater, a tray "Check for Updates")
    /// never rename each other's half-written bytes into place.
    #[test]
    fn concurrent_cooldown_writes_leave_a_valid_record() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().to_path_buf();
        let now = SystemTime::now();
        let writers: Vec<_> = (0..8)
            .map(|i| {
                let dir = dir.clone();
                std::thread::spawn(move || {
                    // Few rounds: each write fsyncs under the process-wide
                    // mutex, which other tests' writers queue behind.
                    for _ in 0..10 {
                        record_update_failure_at(&dir, "0.2.141", &"e".repeat(i * 40), now, 0.5)
                            .expect("write");
                    }
                })
            })
            .collect();
        for w in writers {
            w.join().unwrap();
        }
        let record = read_update_cooldown_at(&dir).unwrap();
        assert_eq!(record.version, "0.2.141");
        // Every increment survived: the read-modify-write is locked (#5799).
        assert_eq!(record.failures, 8 * 10);
        assert_eq!(temp_files(&dir), Vec::<String>::new());
    }

    /// Turns [`lock_helper_subprocess`] from a no-op test into a helper
    /// process: `probe:<path>` or `hold:<ms>:<path>` (`ms` empty: until
    /// stdin closes).
    #[cfg(unix)]
    const LOCK_HELPER_ENV: &str = "FREENET_TEST_LOCK_HELPER";

    /// Not a test of its own: a no-op unless [`LockHelper`] re-executes this
    /// binary filtered to it, with [`LOCK_HELPER_ENV`] set. A re-executed
    /// helper, unlike a fork, inherits none of this process's descriptors
    /// (all are close-on-exec), so it can never keep another test's lock
    /// alive the way a forked child did.
    #[test]
    #[cfg(unix)]
    fn lock_helper_subprocess() {
        use std::io::{Read, Write};
        let Ok(spec) = std::env::var(LOCK_HELPER_ENV) else {
            return;
        };
        let say = |line: &str| {
            let mut out = std::io::stdout();
            #[allow(clippy::let_underscore_must_use)]
            let _ = writeln!(out, "{line}").and_then(|()| out.flush());
        };
        let open = |path: &str| {
            std::fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .open(path)
                .expect("open the lock file")
        };
        if let Some(path) = spec.strip_prefix("probe:") {
            let got = try_lock_file(&open(path)).unwrap_or(false);
            say(if got { "LOCK=1" } else { "LOCK=0" });
            std::process::exit(0);
        }
        let (ms, path) = spec
            .strip_prefix("hold:")
            .and_then(|rest| rest.split_once(':'))
            .expect("hold:<ms>:<path>");
        let file = open(path);
        if !try_lock_file(&file).unwrap_or(false) {
            say("LOCK=0");
            std::process::exit(0);
        }
        say("LOCKED");
        match ms.parse::<u64>() {
            Ok(ms) => std::thread::sleep(std::time::Duration::from_millis(ms)),
            Err(_) => {
                let mut sink = Vec::new();
                #[allow(clippy::let_underscore_must_use)]
                let _ = std::io::stdin().read_to_end(&mut sink);
            }
        }
        // Written BEFORE the lock is released (at exit), so a writer that
        // finds it once it holds the lock waited for this holder.
        say("RELEASING");
        std::process::exit(0);
    }

    /// This test binary re-executed as [`lock_helper_subprocess`].
    #[cfg(unix)]
    pub(crate) struct LockHelper {
        child: std::process::Child,
        out: std::process::ChildStdout,
        seen: String,
    }

    #[cfg(unix)]
    impl LockHelper {
        pub(crate) fn spawn(spec: &str) -> Self {
            let mut child = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "commands::rollback::tests::lock_helper_subprocess",
                    "--exact",
                    "--nocapture",
                    "--test-threads",
                    "1",
                ])
                .env(LOCK_HELPER_ENV, spec)
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::null())
                .spawn()
                .expect("re-execute the test binary");
            let out = child.stdout.take().unwrap();
            Self {
                child,
                out,
                seen: String::new(),
            }
        }

        /// Read until `marker` appears; `false` at end of output first.
        pub(crate) fn wait_for(&mut self, marker: &str) -> bool {
            use std::io::Read;
            let mut buf = [0u8; 256];
            while !self.seen.contains(marker) {
                match self.out.read(&mut buf) {
                    Ok(0) | Err(_) => return false,
                    Ok(n) => self.seen.push_str(&String::from_utf8_lossy(&buf[..n])),
                }
            }
            true
        }

        /// Hold `path`'s lock for `hold_ms` (until [`Self::release`] when
        /// `None`); returns once the helper holds it.
        pub(crate) fn hold(path: &Path, hold_ms: Option<u64>) -> Self {
            let ms = hold_ms.map_or_else(String::new, |ms| ms.to_string());
            let mut helper = Self::spawn(&format!("hold:{ms}:{}", path.display()));
            assert!(
                helper.wait_for("LOCKED"),
                "the helper did not take the lock: {}",
                helper.seen
            );
            helper
        }

        /// Whether the helper has said it is releasing, without blocking.
        pub(crate) fn released(&mut self) -> bool {
            use std::io::Read;
            use std::os::unix::io::AsRawFd;
            let fd = self.out.as_raw_fd();
            // SAFETY: flag changes on a descriptor this struct owns.
            unsafe {
                let flags = libc::fcntl(fd, libc::F_GETFL);
                libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK);
            }
            let mut buf = [0u8; 256];
            while let Ok(n) = self.out.read(&mut buf) {
                if n == 0 {
                    break;
                }
                self.seen.push_str(&String::from_utf8_lossy(&buf[..n]));
            }
            self.seen.contains("RELEASING")
        }

        /// Let a helper started with no hold time go, and wait for it.
        pub(crate) fn release(mut self) {
            drop(self.child.stdin.take());
            #[allow(clippy::let_underscore_must_use)]
            let _ = self.child.wait();
        }
    }

    #[cfg(unix)]
    impl Drop for LockHelper {
        fn drop(&mut self) {
            #[allow(clippy::let_underscore_must_use)]
            let _ = self.child.kill();
            #[allow(clippy::let_underscore_must_use)]
            let _ = self.child.wait();
        }
    }

    /// Whether another process can take the lock on `path` right now.
    #[cfg(unix)]
    pub(crate) fn another_process_can_lock_file(path: &Path) -> bool {
        let mut helper = LockHelper::spawn(&format!("probe:{}", path.display()));
        assert!(
            helper.wait_for("LOCK="),
            "the helper exited without reporting"
        );
        helper.seen.contains("LOCK=1")
    }

    /// Whether another process can take the record lock in `dir` right now.
    #[cfg(unix)]
    fn another_process_can_lock(dir: &Path) -> bool {
        another_process_can_lock_file(&dir.join(RECORD_LOCK_FILE))
    }

    /// #5799: while a record is being rewritten, another
    /// process (the updater, a tray "Check for Updates") cannot take the
    /// record lock, so it waits instead of losing the increment. Checked from
    /// another process at that moment, not by timing, which contention from
    /// other tests in this process could satisfy by itself.
    #[test]
    #[cfg(unix)]
    fn the_record_lock_excludes_another_process() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let mut probes = Vec::new();
        with_record_lock(dir, || probes.push(another_process_can_lock(dir)));
        probes.push(another_process_can_lock(dir));
        assert_eq!(probes, [false, true], "locked while held, free after");
        // The wait for the lock blocks its thread, and staging writes from
        // async code, so it stays short.
        assert!(RECORD_LOCK_WAIT <= std::time::Duration::from_millis(100));
    }

    /// Concurrent byte counts all land: the read-modify-write of the budget
    /// record is locked like the cooldown's.
    #[test]
    fn concurrent_byte_counts_all_land() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().to_path_buf();
        let now = SystemTime::now();
        let writers: Vec<_> = (0..8)
            .map(|_| {
                let dir = dir.clone();
                std::thread::spawn(move || {
                    for _ in 0..10 {
                        charge_download_bytes_at(&dir, 1, now);
                    }
                })
            })
            .collect();
        for w in writers {
            w.join().unwrap();
        }
        assert_eq!(download_bytes_at(&dir, now), 80);
    }

    /// Concurrent record writes, each through its own temporary, never
    /// publish a torn file and leave no temporary behind. (The rollback
    /// files' `atomic_write` keeps its fixed temporary name; their writers
    /// never run at once.)
    #[test]
    fn concurrent_record_writes_never_publish_a_torn_file() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join(UPDATE_COOLDOWN_FILE);
        let writers: Vec<_> = (0..8u8)
            .map(|i| {
                let path = path.clone();
                std::thread::spawn(move || {
                    let body = vec![b'a' + i; 64 * 1024];
                    for _ in 0..5 {
                        atomic_write_record(&path, &body).unwrap();
                    }
                })
            })
            .collect();
        for w in writers {
            w.join().unwrap();
        }
        let got = std::fs::read(&path).unwrap();
        assert_eq!(got.len(), 64 * 1024);
        assert!(got.iter().all(|b| *b == got[0]), "torn file");
        assert_eq!(temp_files(tmp.path()), Vec::<String>::new());
    }

    /// Every record writer waits for a lock another process holds. The holder
    /// keeps it until the writer has found it busy, then a hook on the
    /// writer's thread lets it go and waits for it to exit, so the writer
    /// must then get the lock. No timing is involved: under plain `cargo
    /// test` a writer can wait on the in-process mutex for any length of
    /// time first, and a writer that never took the lock never fires the
    /// hook.
    #[test]
    #[cfg(unix)]
    fn every_record_writer_waits_for_a_lock_another_process_holds() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = SystemTime::now();
        let writers: [(&str, &dyn Fn()); 5] = [
            ("failure", &|| {
                record_update_failure_at(dir, "0.2.141", "x", now, 0.5);
            }),
            ("hold", &|| {
                hold_update_without_counting_at(dir, "0.2.142", "held", now, 0.5)
            }),
            ("clear", &|| clear_update_cooldown_at(dir)),
            ("clear stale", &|| {
                clear_stale_update_record_at(dir, |_| true)
            }),
            ("bytes", &|| charge_download_bytes_at(dir, 1, now)),
        ];
        for (what, write) in writers {
            let holder = std::rc::Rc::new(std::cell::RefCell::new(Some(LockHelper::hold(
                &dir.join(RECORD_LOCK_FILE),
                None,
            ))));
            let fired = std::rc::Rc::new(std::cell::Cell::new(false));
            let (hook_holder, hook_fired) = (holder.clone(), fired.clone());
            ON_BUSY_RECORD_LOCK.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move || {
                    if let Some(holder) = hook_holder.borrow_mut().take() {
                        holder.release();
                        hook_fired.set(true);
                    }
                }))
            });
            LAST_RECORD_LOCK_TAKEN.with(|taken| taken.set(None));
            write();
            ON_BUSY_RECORD_LOCK.with(|hook| *hook.borrow_mut() = None);
            assert!(fired.get(), "the {what} writer found the lock busy");
            assert_eq!(
                LAST_RECORD_LOCK_TAKEN.with(|taken| taken.get()),
                Some(true),
                "the {what} writer got the lock once it was free"
            );
            drop(holder);
        }
    }

    /// A holder that never lets go does not block a writer for good: it
    /// gives up after RECORD_LOCK_WAIT's worth of polls (counted, not timed,
    /// so CPU starvation cannot fail it) and writes anyway (fail open) while
    /// the holder still holds the lock. The wall-clock bound is a generous
    /// backstop against a wait that never ends.
    #[test]
    #[cfg(unix)]
    fn a_wedged_lock_holder_does_not_block_a_writer() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        // Held until this test kills it.
        let mut holder = LockHelper::hold(&dir.join(RECORD_LOCK_FILE), None);
        let polls = std::rc::Rc::new(std::cell::Cell::new(0u32));
        let counted = polls.clone();
        ON_BUSY_RECORD_LOCK.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || counted.set(counted.get() + 1)))
        });
        let started = std::time::Instant::now();
        let gave_up = lock_records(dir).is_none();
        ON_BUSY_RECORD_LOCK.with(|hook| *hook.borrow_mut() = None);
        assert!(gave_up, "the lock stayed busy");
        assert_eq!(
            u128::from(polls.get()),
            RECORD_LOCK_WAIT.as_millis() / 10,
            "one poll per 10 ms of RECORD_LOCK_WAIT"
        );
        assert!(started.elapsed() < std::time::Duration::from_secs(30));
        let now = SystemTime::now();
        let written = record_update_failure_at(dir, "0.2.141", "x", now, 0.5);
        assert_eq!(written, Some(1));
        assert!(
            !holder.released(),
            "written while the holder still held the lock"
        );
    }

    /// The wrappers over the shared state directory act on it (here a
    /// per-thread temporary one, never the developer's real directory).
    #[test]
    fn the_state_dir_wrappers_act_on_the_state_dir() {
        let state = super::super::auto_update::TestStateDir::new();
        let dir = state.path();
        assert_eq!(update_cooldown_pending("0.2.140"), None);
        record_update_failure_at(dir, "0.2.141", "offline", SystemTime::now(), 0.5);
        assert_eq!(read_update_cooldown_at(dir).unwrap().last_error, "offline");
        let (version, _) = update_cooldown_pending("0.2.140").expect("pending");
        assert_eq!(version, "0.2.141");
        assert!(
            update_cooldown_summary("0.2.140")
                .unwrap()
                .contains("offline")
        );
        hold_update_without_counting("0.2.142", "held");
        assert_eq!(read_update_cooldown_at(dir).unwrap().version, "0.2.142");
        clear_update_cooldown();
        assert!(read_update_cooldown_at(dir).is_none());
        // The startup sweep removes a stale record temporary there.
        let stale = dir.join(format!(".{UPDATE_COOLDOWN_FILE}.1.2.tmp"));
        std::fs::write(&stale, b"x").unwrap();
        std::fs::File::options()
            .write(true)
            .open(&stale)
            .unwrap()
            .set_modified(SystemTime::now() - STALE_TEMP_AGE * 2)
            .unwrap();
        sweep_stale_atomic_temps();
        assert!(!stale.exists());
        // Never so short that a write in progress elsewhere could be hit.
        assert!(STALE_TEMP_AGE >= std::time::Duration::from_secs(3600));
    }

    /// One attempt is one failure: the updater's outcome for an attempt the
    /// node counted as it exited replaces that provisional record, while
    /// separate attempts still add up toward the fallback.
    #[test]
    fn the_updater_s_outcome_replaces_the_node_s_provisional_count() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = SystemTime::now();
        let failures = |dir: &Path| read_update_cooldown_at(dir).unwrap();
        assert_eq!(
            record_provisional_failure_at(dir, "0.2.141", "exited", now, 0.5),
            Some(1)
        );
        assert!(failures(dir).provisional);
        assert_eq!(
            record_update_failure_at(dir, "0.2.141", "updater failed", now, 0.5),
            Some(1),
            "the same attempt"
        );
        let record = failures(dir);
        assert!(!record.provisional);
        assert_eq!(record.last_error, "updater failed");
        // The next attempt counts.
        assert_eq!(
            record_provisional_failure_at(dir, "0.2.141", "exited", now, 0.5),
            Some(2)
        );
        assert_eq!(
            record_update_failure_at(dir, "0.2.141", "updater failed", now, 0.5),
            Some(2)
        );
        // A failure with no provisional record before it counts as usual.
        assert_eq!(
            record_update_failure_at(dir, "0.2.141", "again", now, 0.5),
            Some(3)
        );
        // A provisional record for another release is not this attempt.
        record_provisional_failure_at(dir, "0.2.142", "exited", now, 0.5);
        assert_eq!(
            record_update_failure_at(dir, "0.2.141", "updater failed", now, 0.5),
            Some(1)
        );
    }

    /// A hold is a report on the attempt the node exited for: it ends the
    /// record's provisional status, so the next failure is a new attempt and
    /// counts, whether the hold met a live record or an expired one.
    #[test]
    fn a_hold_ends_a_provisional_record() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = SystemTime::now();
        record_provisional_failure_at(dir, "0.2.141", "exited", now, 0.5);
        hold_update_without_counting_at(dir, "0.2.141", "rate limited", now, 0.5);
        let record = read_update_cooldown_at(dir).unwrap();
        assert!(!record.provisional, "a live hold ends it");
        assert_eq!(record.failures, 1);
        assert_eq!(
            record_update_failure_at(dir, "0.2.141", "updater failed", now, 0.5),
            Some(2),
            "the next failure counts"
        );

        let later = now + UPDATE_COOLDOWN_MAX * 2;
        record_provisional_failure_at(dir, "0.2.141", "exited", later, 0.5);
        let expired = later + UPDATE_COOLDOWN_MAX * 2;
        hold_update_without_counting_at(dir, "0.2.141", "rate limited", expired, 0.5);
        assert!(
            !read_update_cooldown_at(dir).unwrap().provisional,
            "an expired-record hold ends it"
        );
    }

    /// A cooldown for a release this node has blocked (#4073) holds no
    /// trigger, so a fixed release is found promptly.
    #[test]
    fn a_blocked_release_s_cooldown_holds_nothing() {
        let now = SystemTime::now();
        for block in ["pin", "gate"] {
            let tmp = tempfile::tempdir().unwrap();
            let dir = tmp.path();
            record_update_failure_at(dir, "0.2.141", "x", now, 0.5);
            assert!(update_cooldown_pending_at(dir, "0.2.140", now).is_some());
            match block {
                "pin" => pin_known_bad_at(dir, "0.2.141").unwrap(),
                _ => {
                    for _ in 0..INSTALL_FAILURE_GATE_THRESHOLD {
                        record_install_failure_at(dir, "0.2.141");
                    }
                }
            }
            assert_eq!(
                update_cooldown_pending_at(dir, "0.2.140", now),
                None,
                "{block}"
            );
            // Another release's block changes nothing.
            record_update_failure_at(dir, "0.2.142", "x", now, 0.5);
            assert!(
                update_cooldown_pending_at(dir, "0.2.140", now).is_some(),
                "{block}"
            );
        }
    }

    /// A supervisor that passes an empty stop status (systemd after a start
    /// timeout, or with no main process) still marks the run as one it
    /// started, while the empty status itself is no crash.
    #[test]
    fn an_empty_stop_status_is_supervised_but_not_a_crash() {
        use std::ffi::OsStr;
        assert!(post_stop_status_present_in(Some(OsStr::new(""))));
        assert!(post_stop_status_present_in(Some(OsStr::new("1"))));
        assert!(!post_stop_status_present_in(None));
        assert_eq!(post_stop_status_from(Some("")), None);
        assert_eq!(post_stop_status_from(Some("  ")), None);
        assert_eq!(post_stop_status_from(None), None);
        assert_eq!(post_stop_status_from(Some(" 9 ")).as_deref(), Some("9"));
    }

    /// Every failure writes a cooldown for the release that failed, whatever
    /// release was on record, starting its count afresh; the sentinel for an
    /// unknown release is replaced by any real one; and a hold writes for the
    /// release it holds.
    #[test]
    fn every_failure_cools_down_the_release_that_failed() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = SystemTime::now();
        let hour = std::time::Duration::from_secs(3600);
        for _ in 0..3 {
            record_update_failure_at(dir, "0.2.142", "newer", now - hour * 9, 0.5);
        }
        // The newer release is withdrawn; the older latest one fails.
        assert_eq!(
            record_update_failure_at(dir, "0.2.141", "older", now, 0.5),
            Some(1),
            "a fresh count for the release that failed"
        );
        let record = read_update_cooldown_at(dir).unwrap();
        assert_eq!(
            (record.version.as_str(), record.last_error.as_str()),
            ("0.2.141", "older")
        );
        assert!(update_cooldown_remaining_at(dir, "0.2.141", now).is_some());
        // Back to the newer one: it starts afresh too.
        assert_eq!(
            record_update_failure_at(dir, "0.2.142", "newer", now, 0.5),
            Some(1)
        );
        // A hold writes for the release it holds, at zero failures.
        hold_update_without_counting_at(dir, "0.2.141", "held", now, 0.5);
        let record = read_update_cooldown_at(dir).unwrap();
        assert_eq!((record.version.as_str(), record.failures), ("0.2.141", 0));
        assert!(update_cooldown_remaining_at(dir, "0.2.141", now).is_some());
        // The sentinel gives way to a real release.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        record_update_failure_at(dir, UNKNOWN_RELEASE, "offline", now, 0.5);
        assert_eq!(
            record_update_failure_at(dir, "0.2.141", "download", now, 0.5),
            Some(1)
        );
        assert_eq!(read_update_cooldown_at(dir).unwrap().version, "0.2.141");
    }

    /// Failures whose retry time is more than two days past no longer
    /// count, for a failure or a hold; two days or less past, they still do.
    #[test]
    fn failures_two_days_past_their_retry_time_stop_counting() {
        assert_eq!(
            UPDATE_FAILURES_EXPIRE_AFTER,
            std::time::Duration::from_secs(48 * 3600)
        );
        let hour = std::time::Duration::from_secs(3600);
        let now = UNIX_EPOCH + std::time::Duration::from_secs(unix_secs(SystemTime::now()));
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let mut record = UpdateCooldownState {
            version: "0.2.141".to_string(),
            failures: 2,
            failed_at_unix: 0,
            retry_at_unix: 0,
            last_error: "earlier".to_string(),
            hold_reason: None,
            provisional: false,
        };
        let write = |record: &UpdateCooldownState| {
            std::fs::write(
                dir.join(UPDATE_COOLDOWN_FILE),
                serde_json::to_vec(record).unwrap(),
            )
            .unwrap()
        };
        // Exactly two days past the retry time: still counted.
        record.retry_at_unix = unix_secs(now - hour * 48);
        write(&record);
        hold_update_without_counting_at(dir, "0.2.141", "held", now, 0.5);
        assert_eq!(read_update_cooldown_at(dir).unwrap().failures, 2);
        write(&record);
        assert_eq!(
            record_update_failure_at(dir, "0.2.141", "now", now, 0.5),
            Some(3)
        );
        // A second more: a hold keeps none, a failure starts at 1.
        record.retry_at_unix -= 1;
        write(&record);
        hold_update_without_counting_at(dir, "0.2.141", "held", now, 0.5);
        let held = read_update_cooldown_at(dir).unwrap();
        assert_eq!((held.failures, held.last_error.as_str()), (0, "earlier"));
        write(&record);
        assert_eq!(
            record_update_failure_at(dir, "0.2.141", "now", now, 0.5),
            Some(1)
        );
        // Between one and two days past still counts (a locked-out node
        // attempting about daily).
        record.retry_at_unix = unix_secs(now - hour * 30);
        write(&record);
        assert_eq!(
            record_update_failure_at(dir, "0.2.141", "now", now, 0.5),
            Some(3)
        );
    }

    /// Two writers for different releases, interleaved as the node and the
    /// updater can be when they see different latest releases: neither's
    /// failure is ever dropped. After every write the record is a cooldown in
    /// force for the release that writer failed. (The lock that keeps truly
    /// simultaneous writes whole is `concurrent_cooldown_writes_leave_a_valid_record`.)
    #[test]
    fn interleaved_writers_for_different_releases_never_lose_a_cooldown() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = SystemTime::now();
        for round in 0..10 {
            for version in ["0.2.142", "0.2.141"] {
                assert_eq!(
                    record_update_failure_at(dir, version, version, now, 0.5),
                    Some(1),
                    "round {round}"
                );
                let record = read_update_cooldown_at(dir).unwrap();
                assert_eq!(record.version, version, "round {round}");
                assert!(update_cooldown_remaining_at(dir, version, now).is_some());
            }
        }
    }

    #[test]
    fn the_cooldown_is_an_hour_then_two_then_four_with_jitter() {
        let hour = std::time::Duration::from_secs(3600);
        for (failures, hours) in [(0, 1), (1, 1), (2, 2), (3, 4), (4, 4), (u32::MAX, 4)] {
            assert_eq!(
                update_cooldown_delay(failures, 0.5),
                hour * hours,
                "{failures}"
            );
        }
        assert_eq!(update_cooldown_delay(1, 0.0), hour.mul_f64(0.8));
        assert_eq!(update_cooldown_delay(1, 1.0), hour.mul_f64(1.2));
        assert_eq!(
            update_cooldown_delay(3, 9.0),
            UPDATE_COOLDOWN_MAX.mul_f64(1.2)
        );
    }

    #[test]
    fn the_cooldown_holds_a_release_until_it_expires() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = SystemTime::now();
        let hour = std::time::Duration::from_secs(3600);
        assert!(update_cooldown_remaining_at(dir, "0.2.141", now).is_none());
        assert_eq!(
            record_update_failure_at(dir, "0.2.141", "reset", now, 0.5),
            Some(1)
        );
        let left = update_cooldown_remaining_at(dir, "0.2.141", now).unwrap();
        assert!(left <= hour && left > hour - std::time::Duration::from_secs(2));
        assert!(
            update_cooldown_remaining_at(dir, "0.2.142", now).is_none(),
            "per release"
        );
        assert!(
            update_cooldown_remaining_at(dir, "0.2.141", now + hour).is_none(),
            "expires"
        );
        assert_eq!(
            record_update_failure_at(dir, "0.2.141", "reset", now, 0.5),
            Some(2)
        );
        assert!(update_cooldown_remaining_at(dir, "0.2.141", now + hour).is_some());
        assert_eq!(
            update_cooldown_pending_at(dir, "0.2.140", now)
                .map(|(v, _)| v)
                .as_deref(),
            Some("0.2.141")
        );
        assert!(
            update_cooldown_pending_at(dir, "0.2.141", now).is_none(),
            "not newer"
        );
        assert_eq!(
            record_update_failure_at(dir, "0.2.142", "x", now, 0.5),
            Some(1),
            "afresh"
        );
        clear_update_cooldown_at(dir);
        assert!(read_update_cooldown_at(dir).is_none());
    }

    /// A cooldown that fails closed could hold an update back for good;
    /// failing open costs one attempt, the behaviour before it existed.
    #[test]
    fn a_damaged_or_implausible_record_is_no_cooldown() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = SystemTime::now();
        std::fs::write(dir.join(UPDATE_COOLDOWN_FILE), "{not json").unwrap();
        assert!(update_cooldown_remaining_at(dir, "0.2.141", now).is_none());
        assert!(update_cooldown_pending_at(dir, "0.2.140", now).is_none());
        assert_eq!(
            record_update_failure_at(dir, "0.2.141", "x", now, 0.5),
            Some(1)
        );
        let mut state = read_update_cooldown_at(dir).unwrap();
        state.retry_at_unix = unix_secs(now) + UPDATE_COOLDOWN_MAX.as_secs() * 2;
        std::fs::write(
            dir.join(UPDATE_COOLDOWN_FILE),
            serde_json::to_vec(&state).unwrap(),
        )
        .unwrap();
        assert!(
            update_cooldown_remaining_at(dir, "0.2.141", now).is_none(),
            "clock skew"
        );
    }

    #[test]
    #[cfg(unix)]
    fn an_unwritable_record_is_reported_so_the_caller_fails_open() {
        let tmp = tempfile::tempdir().unwrap();
        // A directory where the record goes: neither readable nor replaceable.
        std::fs::create_dir(tmp.path().join(UPDATE_COOLDOWN_FILE)).unwrap();
        let now = SystemTime::now();
        assert_eq!(
            record_update_failure_at(tmp.path(), "0.2.141", "x", now, 0.5),
            None
        );
    }

    /// Updater runs that made no download attempt hold the release without
    /// counting a failure.
    #[test]
    fn a_hold_without_counting_never_advances_the_count() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = SystemTime::now();
        let hour = std::time::Duration::from_secs(3600);
        hold_update_without_counting_at(dir, "0.2.141", "skipped", now, 0.5);
        let first = read_update_cooldown_at(dir).unwrap();
        // #5799: a hold on a fresh record counts nothing.
        assert_eq!((first.version.as_str(), first.failures), ("0.2.141", 0));
        assert_eq!(first.hold_reason.as_deref(), Some("skipped"));
        assert!(update_cooldown_remaining_at(dir, "0.2.141", now).is_some());
        assert_eq!(
            record_update_failure_at(dir, "0.2.141", "real", now, 0.5),
            Some(1),
            "the first real failure is the first counted"
        );
        record_update_failure_at(dir, "0.2.141", "real", now, 0.5);
        let live = read_update_cooldown_at(dir).unwrap();
        for _ in 0..10 {
            hold_update_without_counting_at(dir, "0.2.141", "skipped", now, 0.5);
        }
        assert_eq!(
            read_update_cooldown_at(dir).unwrap(),
            UpdateCooldownState {
                hold_reason: Some("skipped".to_string()),
                ..live.clone()
            },
            "a live record keeps its retry time, count and error, and takes the reason"
        );
        let later = now + hour * 3;
        hold_update_without_counting_at(dir, "0.2.141", "skipped", later, 0.5);
        let held = read_update_cooldown_at(dir).unwrap();
        assert_eq!(held.failures, live.failures);
        // #5799: the real error survives the hold, for the report.
        assert_eq!(held.last_error, "real");
        assert_eq!(held.hold_reason.as_deref(), Some("skipped"));
        assert!(update_cooldown_remaining_at(dir, "0.2.141", later).is_some());
        let summary = update_cooldown_summary_at(dir, "0.2.140", later).unwrap();
        assert!(
            summary.contains("Last error: real")
                && summary.contains("held without counting: skipped"),
            "{summary}"
        );
        // A real failure clears the hold reason.
        record_update_failure_at(dir, "0.2.141", "again", later, 0.5);
        assert_eq!(read_update_cooldown_at(dir).unwrap().hold_reason, None);
        // A hold for another release replaces the record with its own.
        record_update_failure_at(dir, "0.2.150", "newer", now, 0.5);
        hold_update_without_counting_at(dir, "0.2.141", "held", now, 0.5);
        let held = read_update_cooldown_at(dir).unwrap();
        assert_eq!((held.version.as_str(), held.failures), ("0.2.141", 0));
    }

    /// A hold with nothing failed yet says so rather than "failed 0 times".
    #[test]
    fn the_summary_of_a_hold_says_nothing_has_failed() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = SystemTime::now();
        hold_update_without_counting_at(dir, "0.2.141", "the install bucket is empty", now, 0.5);
        let summary = update_cooldown_summary_at(dir, "0.2.140", now).unwrap();
        assert!(
            summary.starts_with("Update to 0.2.141 is on hold, with no failed download yet")
                && summary.contains("the install bucket is empty")
                && !summary.contains("0 time(s)"),
            "{summary}"
        );
    }

    /// #5799: temporaries a killed write left behind are swept at
    /// startup once an hour old, and only `atomic_write`'s own.
    /// The startup sweep removes only stale temporaries of the update
    /// records; the crash-loop rollback files' temporaries, and everything
    /// else in the state directory, are left alone.
    #[test]
    fn stale_record_temporaries_are_swept_and_nothing_else() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let swept = [
            format!(".{UPDATE_COOLDOWN_FILE}.123.0.tmp"),
            format!(".{DOWNLOAD_BUDGET_FILE}.9.41.tmp"),
            format!(
                ".{}.5.7.tmp",
                super::super::auto_update::UPDATE_FAILURES_FILE
            ),
            format!(".{}.5.8.tmp", super::super::auto_update::LOCKOUT_RETRY_FILE),
        ];
        let kept = [
            ".unrelated.json.123.0.tmp".to_string(),
            format!(".{UPDATE_COOLDOWN_FILE}.12x.0.tmp"),
            format!(".{UPDATE_COOLDOWN_FILE}.1.2.3.tmp"),
            format!(".{UPDATE_COOLDOWN_FILE}.tmp"),
            format!(".{INSTALL_FAILURES_FILE}.9.41.tmp"),
            format!(".{INSTALL_FAILURES_FILE}.tmp"),
            format!(".{KNOWN_BAD_FILE}.tmp"),
            format!(".{PROBATION_FILE}.tmp"),
            UPDATE_COOLDOWN_FILE.to_string(),
        ];
        for name in swept.iter().chain(&kept) {
            std::fs::write(dir.join(name), b"x").unwrap();
        }
        let now = SystemTime::now();
        assert_eq!(sweep_stale_atomic_temps_at(dir, now), 0, "too recent");
        assert_eq!(
            sweep_stale_atomic_temps_at(
                dir,
                now + STALE_TEMP_AGE + std::time::Duration::from_secs(5)
            ),
            swept.len()
        );
        let mut left: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        left.sort();
        let mut expected = kept.to_vec();
        expected.sort();
        assert_eq!(left, expected);
    }

    /// The file-name constants `writer(..)` is called with in `flat` (source
    /// with all whitespace removed). The first argument is either
    /// `&dir.join(NAME)` or a variable bound earlier by
    /// `let var = ...join(NAME)`. A call whose argument cannot be resolved
    /// panics, so a new call shape fails the test instead of being skipped.
    fn files_written_by(flat: &str, writer: &str) -> Vec<String> {
        let needle = format!("{writer}(");
        let mut out = Vec::new();
        for (at, _) in flat.match_indices(&needle) {
            // Skip the definition (`fn writer(`).
            if flat[..at].ends_with("fn") {
                continue;
            }
            let rest = &flat[at + needle.len()..];
            let mut depth = 0i32;
            let mut end = rest.len();
            for (i, c) in rest.char_indices() {
                match c {
                    '(' | '[' | '{' => depth += 1,
                    ')' | ']' | '}' if depth == 0 => {
                        end = i;
                        break;
                    }
                    ')' | ']' | '}' => depth -= 1,
                    ',' if depth == 0 => {
                        end = i;
                        break;
                    }
                    _ => {}
                }
            }
            let arg = rest[..end].trim_start_matches('&');
            let join_name = |expr: &str| -> Option<String> {
                let i = expr.find(".join(")?;
                let name = &expr[i + ".join(".len()..];
                Some(name[..name.find(')')?].to_string())
            };
            let name = join_name(arg).or_else(|| {
                // A variable: find its binding before the call.
                let binding = format!("let{arg}=");
                let bound = flat[..at].rfind(&binding)?;
                let expr = &flat[bound + binding.len()..at];
                join_name(&expr[..expr.find(';')?])
            });
            out.push(name.unwrap_or_else(|| panic!("unresolved argument `{arg}` to {writer}")));
        }
        out
    }

    /// Which writer each file uses is discovered from the source, not
    /// trusted: the update records go through `atomic_write_record`, whose
    /// temporaries the sweep knows, and the crash-loop rollback files through
    /// the original `atomic_write`, which the sweep never touches.
    #[test]
    fn record_writes_name_only_swept_files() {
        let src = include_str!("rollback.rs").replace("\r\n", "\n");
        let production = src
            .split_once(concat!("#[cfg(test)]\n", "pub(crate) mod tests {"))
            .unwrap()
            .0;
        let flat: String = production.split_whitespace().collect();
        let written = |writer: &str| -> Vec<String> { files_written_by(&flat, writer) };
        let mut records = written(concat!("atomic_write", "_record"));
        records.sort();
        assert_eq!(
            records,
            [
                "DOWNLOAD_BUDGET_FILE",
                "RUNNING_NODE_FILE",
                "UPDATE_COOLDOWN_FILE"
            ]
        );
        // auto_update.rs writes the lockout files through the same writer
        // (#5763); their temporaries must be swept too.
        let au = include_str!("auto_update.rs").replace("\r\n", "\n");
        let au_production: String = au
            .split_once(concat!("#[cfg(test)]\n", "mod tests {"))
            .unwrap()
            .0
            .split_whitespace()
            .collect();
        let mut au_records = files_written_by(&au_production, concat!("atomic_write", "_record"));
        // The two records that may fall back to an in-place write try the
        // same temporary first, so their names count too.
        au_records.extend(files_written_by(
            &au_production,
            concat!("write_record_or_in", "_place"),
        ));
        au_records.sort();
        assert_eq!(
            au_records,
            [
                "AUTO_UPDATE_OPT_OUT_FILE",
                "GITHUB_COOLDOWN_FILE",
                "LAST_UPDATE_CHECK_FILE",
                "LOCKOUT_RETRY_FILE",
                "UPDATE_BACKOFF_FILE",
                "UPDATE_FAILURES_FILE",
                "file"
            ]
        );
        // `file` is `write_github_poll_bucket_at`'s parameter. Every bucket
        // name reaching it must be one of the two swept bucket files.
        for caller in ["try_consume_poll_bucket(", "try_consume_github_poll_at("] {
            for (at, _) in au_production.match_indices(caller) {
                if au_production[..at].ends_with("fn") {
                    continue;
                }
                let args = &au_production[at + caller.len()..];
                let args = &args[..args.find(')').unwrap()];
                let name = if caller == "try_consume_poll_bucket(" {
                    args
                } else {
                    args.split(',').nth(1).unwrap()
                };
                assert!(
                    ["file", "NODE_POLL_BUCKET_FILE", "INSTALL_POLL_BUCKET_FILE"].contains(&name),
                    "poll bucket `{name}` written by atomic_write_record must be in RECORD_FILES"
                );
            }
        }
        assert_eq!(
            RECORD_FILES,
            [
                super::super::auto_update::LAST_UPDATE_CHECK_FILE,
                super::super::auto_update::UPDATE_BACKOFF_FILE,
                super::super::auto_update::GITHUB_COOLDOWN_FILE,
                UPDATE_COOLDOWN_FILE,
                DOWNLOAD_BUDGET_FILE,
                super::super::auto_update::UPDATE_FAILURES_FILE,
                super::super::auto_update::LOCKOUT_RETRY_FILE,
                super::super::auto_update::AUTO_UPDATE_OPT_OUT_FILE,
                RUNNING_NODE_FILE,
                super::super::auto_update::NODE_POLL_BUCKET_FILE,
                super::super::auto_update::INSTALL_POLL_BUCKET_FILE,
            ]
        );
        let mut rollback_files = written(concat!("atomic", "_write"));
        rollback_files.sort();
        assert_eq!(
            rollback_files,
            ["INSTALL_FAILURES_FILE", "KNOWN_BAD_FILE", "PROBATION_FILE"]
        );
    }

    #[test]
    fn a_stale_temp_with_a_reused_pid_and_seq_does_not_fail_the_write() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let pid = std::process::id();
        // Temporaries a killed process with this pid left behind.
        for seq in 0..3 {
            std::fs::write(dir.join(format!(".rec.{pid}.{seq}.tmp")), b"stale").unwrap();
        }
        let mut seq = 0;
        let (tmp_path, created) = create_record_temp_with(dir, "rec", || {
            seq += 1;
            seq - 1
        });
        created.expect("the next unused sequence number is taken");
        assert!(
            tmp_path.ends_with(format!(".rec.{pid}.3.tmp")),
            "{tmp_path:?}"
        );
        assert_eq!(
            std::fs::read(dir.join(format!(".rec.{pid}.0.tmp"))).unwrap(),
            b"stale",
            "a stale temporary is skipped, never opened"
        );
    }

    #[test]
    fn a_write_that_finds_no_free_temp_name_does_not_delete_another_writers_temp() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let pid = std::process::id();
        let others: Vec<_> = (0..RECORD_TEMP_ATTEMPTS)
            .map(|seq| dir.join(format!(".rec.{pid}.{seq}.tmp")))
            .collect();
        for p in &others {
            std::fs::write(p, b"another writer").unwrap();
        }
        let mut seq = 0;
        let failed = atomic_write_record_seq(
            &dir.join("rec"),
            b"x",
            |_, _| unreachable!("no temp was created, so nothing is written"),
            set_record_mode,
            || {
                seq += 1;
                seq - 1
            },
        );
        assert!(failed.is_err());
        for p in &others {
            assert_eq!(
                std::fs::read(p).unwrap(),
                b"another writer",
                "{p:?} belongs to another writer"
            );
        }
    }

    #[test]
    fn the_cooldown_summary_judges_the_install_gate_at_the_passed_time() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = SystemTime::now();
        let now_secs = now
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        record_update_failure_at(dir, "0.2.90", "e", now, 0.5);
        write_install_failures_at(
            dir,
            &InstallFailureState {
                version: "0.2.90".to_string(),
                count: INSTALL_FAILURE_GATE_THRESHOLD,
                last_failure_unix: now_secs,
            },
        )
        .unwrap();
        let blocked = |at: SystemTime| {
            update_cooldown_summary_at(dir, "0.2.80", at)
                .unwrap()
                .contains("will not retry")
        };
        assert!(blocked(now));
        // Past the gate's TTL on the PASSED clock, whatever the real one says.
        assert!(!blocked(
            now + INSTALL_FAILURE_GATE_TTL + std::time::Duration::from_secs(60)
        ));
    }

    #[cfg(unix)]
    #[test]
    fn a_record_the_directory_will_not_replace_is_overwritten_in_place_by_a_non_root_writer() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("bucket");
        std::fs::write(&path, "7 100").unwrap();
        let failing =
            |_: &Path, _: &[u8]| -> Result<()> { anyhow::bail!("directory not writable") };
        write_record_or_in_place_with(&path, b"3 200", false, failing).unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "3 200");
        // Shorter content keeps the old length (space padded), so the file is
        // never cut short part-way.
        write_record_or_in_place_with(&path, b"1", false, failing).unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "1    ");
        assert_eq!(std::fs::read_to_string(&path).unwrap().trim(), "1");
        // The atomic write is tried first and its success is final.
        let ok = |p: &Path, b: &[u8]| -> Result<()> {
            std::fs::write(p, b)?;
            Ok(())
        };
        write_record_or_in_place_with(&path, b"9", false, ok).unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "9");
    }

    /// A FIFO at the record path must not hang the in-place open, with or
    /// without a reader on the other end.
    #[cfg(unix)]
    #[test]
    fn a_fifo_at_a_record_path_is_refused_without_blocking() {
        use std::os::unix::ffi::OsStrExt;
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("bucket");
        let c = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
        // SAFETY: `c` is a valid NUL-terminated path.
        assert_eq!(unsafe { libc::mkfifo(c.as_ptr(), 0o600) }, 0);
        // No reader: the non-blocking open fails instead of hanging.
        assert!(overwrite_existing_no_follow(&path, b"x").is_err());
        // With a reader the open succeeds, and the regular-file check refuses.
        let _reader = {
            use std::os::unix::fs::OpenOptionsExt;
            std::fs::OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NONBLOCK)
                .open(&path)
                .unwrap()
        };
        let err = overwrite_existing_no_follow(&path, b"x").unwrap_err();
        assert!(err.to_string().contains("not a regular file"), "{err}");
    }

    #[cfg(unix)]
    #[test]
    fn the_in_place_fallback_never_follows_a_symlink_creates_or_runs_as_root() {
        let tmp = tempfile::tempdir().unwrap();
        let failing =
            |_: &Path, _: &[u8]| -> Result<()> { anyhow::bail!("directory not writable") };
        // A symlink at the name is refused.
        let victim = tmp.path().join("victim");
        std::fs::write(&victim, "precious").unwrap();
        let link = tmp.path().join("link");
        std::os::unix::fs::symlink(&victim, &link).unwrap();
        assert!(write_record_or_in_place_with(&link, b"x", false, failing).is_err());
        assert_eq!(std::fs::read_to_string(&victim).unwrap(), "precious");
        // A missing file is not created.
        let missing = tmp.path().join("missing");
        assert!(write_record_or_in_place_with(&missing, b"x", false, failing).is_err());
        assert!(!missing.exists());
        // A directory is refused.
        assert!(write_record_or_in_place_with(tmp.path(), b"x", false, failing).is_err());
        // Root gets the atomic error and the file is untouched.
        let file = tmp.path().join("file");
        std::fs::write(&file, "old").unwrap();
        assert!(write_record_or_in_place_with(&file, b"new", true, failing).is_err());
        assert_eq!(std::fs::read_to_string(&file).unwrap(), "old");
    }

    #[test]
    fn the_temp_name_search_is_bounded() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let pid = std::process::id();
        for seq in 0..RECORD_TEMP_ATTEMPTS {
            std::fs::write(dir.join(format!(".rec.{pid}.{seq}.tmp")), b"x").unwrap();
        }
        let mut seq = 0;
        let (_, created) = create_record_temp_with(dir, "rec", || {
            seq += 1;
            seq - 1
        });
        assert_eq!(
            created.unwrap_err().kind(),
            std::io::ErrorKind::AlreadyExists
        );
        assert_eq!(seq, RECORD_TEMP_ATTEMPTS as u64);
    }

    #[test]
    fn a_future_dated_pin_reads_as_unpinned_without_being_deleted() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = SystemTime::now();
        let hour = std::time::Duration::from_secs(3600);
        pin_known_bad_at(dir, "0.2.84").unwrap();
        date_pin(dir, now + KNOWN_BAD_PIN_TTL + hour);
        assert!(!is_version_pinned_bad_at_time(dir, "0.2.84", now));
        assert!(
            dir.join(KNOWN_BAD_FILE).exists(),
            "a clock that is only wrong now must not destroy a real pin"
        );
        // The clock comes right: the pin is in force again.
        date_pin(dir, now - hour);
        assert!(is_version_pinned_bad_at_time(dir, "0.2.84", now));
    }

    #[test]
    fn a_pin_check_never_deletes_and_beginning_probation_does() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = SystemTime::now();
        pin_known_bad_at(dir, "0.2.84").unwrap();
        date_pin(
            dir,
            now - KNOWN_BAD_PIN_TTL - std::time::Duration::from_secs(1),
        );
        assert!(!is_version_pinned_bad_at_time(dir, "0.2.84", now));
        assert!(dir.join(KNOWN_BAD_FILE).exists());
        // The report summary uses the read-only check.
        record_update_failure_at(dir, "0.2.84", "e", now, 0.5);
        let _ = update_cooldown_summary_at(dir, "0.2.80", now);
        assert!(
            dir.join(KNOWN_BAD_FILE).exists(),
            "service report must not mutate state"
        );
        // Beginning probation (the install is going ahead) removes it.
        let meta = KnownGoodMeta {
            size: 1,
            sha256: "0".repeat(64),
        };
        begin_probation_at(dir, "0.2.84", "0.2.80", &dir.join("freenet"), &meta).unwrap();
        assert!(!dir.join(KNOWN_BAD_FILE).exists());
    }

    #[cfg(unix)]
    #[test]
    fn the_record_lock_is_not_taken_through_a_symlink() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let victim = dir.join("victim");
        std::fs::write(&victim, b"precious").unwrap();
        plant_link(&dir.join(RECORD_LOCK_FILE), &victim);
        assert!(lock_records(dir).is_none());
        assert_eq!(std::fs::read(&victim).unwrap(), b"precious");
    }

    #[test]
    fn the_summary_names_the_release_and_says_when() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = SystemTime::now();
        assert!(update_cooldown_summary_at(dir, "0.2.140", now).is_none());
        let long_error = format!("error sending request: {}", "x".repeat(2000));
        record_update_failure_at(dir, "0.2.141", &long_error, now, 0.5);
        let summary = update_cooldown_summary_at(dir, "0.2.140", now).unwrap();
        assert!(
            summary.contains("0.2.141") && summary.contains("1 time(s)"),
            "{summary}"
        );
        assert!(summary.contains("next attempt in 60 min"), "{summary}");
        assert_eq!(
            read_update_cooldown_at(dir)
                .unwrap()
                .last_error
                .chars()
                .count(),
            UPDATE_COOLDOWN_ERROR_MAX_CHARS
        );
        let later = now + std::time::Duration::from_secs(2 * 3600);
        assert!(
            update_cooldown_summary_at(dir, "0.2.140", later)
                .unwrap()
                .contains("cooldown over")
        );
        assert!(
            update_cooldown_summary_at(dir, "0.2.141", now).is_none(),
            "installed"
        );
        pin_known_bad_at(dir, "0.2.141").unwrap();
        assert!(
            update_cooldown_summary_at(dir, "0.2.140", now)
                .unwrap()
                .contains("will not retry")
        );
        record_update_failure_at(dir, "not-a-version", "x", now, 0.5);
        assert!(
            update_cooldown_summary_at(dir, "0.2.140", now).is_some(),
            "never dropped"
        );
    }

    /// The longest wait (4 h + 20%) is honoured to its end, and
    /// only a retry time beyond it reads as a bogus record. The window is
    /// pinned too.
    #[test]
    fn the_longest_cooldown_is_honoured_to_its_edge() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        // A whole second, so the first moment's remaining wait is exactly the
        // longest one.
        let now = UNIX_EPOCH + std::time::Duration::from_secs(unix_secs(SystemTime::now()));
        let minutes = |m: u64| std::time::Duration::from_secs(m * 60);
        for _ in 0..3 {
            record_update_failure_at(dir, "0.2.141", "x", now, 1.0);
        }
        assert_eq!(read_update_cooldown_at(dir).unwrap().failures, 3);
        assert!(
            update_cooldown_remaining_at(dir, "0.2.141", now).is_some(),
            "the full 4.8 h is honoured from the first moment"
        );
        assert!(update_cooldown_remaining_at(dir, "0.2.141", now + minutes(282)).is_some());
        assert!(update_cooldown_remaining_at(dir, "0.2.141", now + minutes(289)).is_none());
        assert_eq!(DOWNLOAD_WINDOW, std::time::Duration::from_secs(24 * 3600));
    }

    /// A budget hold, record by record: a live record for the release keeps
    /// the later retry time, its count and its error; an expired or
    /// implausible one keeps its error and its still-live count but not its
    /// retry time; another release's record is replaced and lends nothing.
    /// The retry time is never more than the longest cooldown from now,
    /// unless a live record already waits longer, and the failure time is
    /// always now.
    #[test]
    fn a_budget_hold_record_by_record() {
        let now = UNIX_EPOCH + std::time::Duration::from_secs(1_800_000_000);
        let at = |offset_min: i64| {
            let base = unix_secs(now);
            if offset_min >= 0 {
                base + offset_min.unsigned_abs() * 60
            } else {
                base - offset_min.unsigned_abs() * 60
            }
        };
        let record = |version: &str, retry_min: i64| UpdateCooldownState {
            version: version.to_string(),
            failures: 2,
            failed_at_unix: at(-60),
            retry_at_unix: at(retry_min),
            last_error: "boom".to_string(),
            hold_reason: None,
            provisional: true,
        };
        let (h, cap) = (60, 4 * 60);
        // (case, record on file, `until`, expected retry, count, error)
        for (case, prev, until, retry, failures, error) in [
            ("no record, until below the cap", None, 2 * h, 2 * h, 0, ""),
            ("no record, until above the cap", None, 10 * h, cap, 0, ""),
            ("no record, until already past", None, -h, 0, 0, ""),
            (
                "live, its later retry kept",
                Some(record("9.9.9", 3 * h)),
                h,
                3 * h,
                2,
                "boom",
            ),
            (
                "live, the later until wins",
                Some(record("9.9.9", h)),
                2 * h,
                2 * h,
                2,
                "boom",
            ),
            (
                "live, until above the cap",
                Some(record("9.9.9", 3 * h)),
                10 * h,
                cap,
                2,
                "boom",
            ),
            (
                "live past the cap (jitter), kept",
                Some(record("9.9.9", 270)),
                10 * h,
                270,
                2,
                "boom",
            ),
            (
                "expired cooldown, failures still live",
                Some(record("9.9.9", -h)),
                2 * h,
                2 * h,
                2,
                "boom",
            ),
            (
                "expired cooldown, until above the cap",
                Some(record("9.9.9", -h)),
                10 * h,
                cap,
                2,
                "boom",
            ),
            (
                "failures expired too",
                Some(record("9.9.9", -49 * h)),
                2 * h,
                2 * h,
                0,
                "boom",
            ),
            (
                "implausible retry time, ignored",
                Some(record("9.9.9", 10 * h)),
                h,
                h,
                2,
                "boom",
            ),
            (
                "another release, live",
                Some(record("9.9.10", 3 * h)),
                h,
                h,
                0,
                "",
            ),
            (
                "another release, until above the cap",
                Some(record("9.9.10", 3 * h)),
                10 * h,
                cap,
                0,
                "",
            ),
            (
                "the unknown-release sentinel",
                Some(record(UNKNOWN_RELEASE, 3 * h)),
                h,
                h,
                0,
                "",
            ),
        ] {
            let tmp = tempfile::tempdir().unwrap();
            let dir = tmp.path();
            if let Some(prev) = &prev {
                assert!(store_update_cooldown_at(dir, prev), "{case}");
            }
            let until = UNIX_EPOCH + std::time::Duration::from_secs(at(until));
            hold_update_until_at(dir, "9.9.9", "the budget is spent", until, now);
            assert_eq!(
                read_update_cooldown_at(dir),
                Some(UpdateCooldownState {
                    version: "9.9.9".to_string(),
                    failures,
                    failed_at_unix: unix_secs(now),
                    retry_at_unix: at(retry),
                    last_error: error.to_string(),
                    hold_reason: Some("the budget is spent".to_string()),
                    provisional: false,
                }),
                "{case}"
            );
        }
    }

    /// The release on record counts for a failed lookup only when it is
    /// newer than the current version and not blocked (#4073). The sentinel
    /// and an unparseable version count as newer.
    #[test]
    fn only_a_newer_unblocked_release_on_record_is_returned() {
        let now = SystemTime::now();
        let none = |_: &str| false;
        let tmp = tempfile::tempdir().unwrap();
        assert_eq!(recorded_newer_release_at(tmp.path(), "9.9.8", none), None);
        for (recorded, blocked, found) in [
            ("9.9.7", false, false),
            ("9.9.8", false, false),
            ("9.9.9", false, true),
            ("9.9.9", true, false),
            (UNKNOWN_RELEASE, false, true),
            ("not-a-version", false, true),
        ] {
            let tmp = tempfile::tempdir().unwrap();
            let dir = tmp.path();
            record_update_failure_at(dir, recorded, "x", now, 0.5);
            assert_eq!(
                recorded_newer_release_at(dir, "9.9.8", |v: &str| blocked && v == recorded),
                found.then(|| recorded.to_string()),
                "{recorded}, blocked: {blocked}"
            );
        }
    }

    /// The download budget counts a node's bytes in a fixed window from the
    /// first byte charged, refunds never go below zero, and it fails open
    /// both ways: an unreadable record is nothing spent, an unwritable one
    /// loses the spend rather than blocking downloads.
    #[test]
    fn download_bytes_are_counted_per_node_in_a_fixed_window() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = SystemTime::now();
        let hour = std::time::Duration::from_secs(3600);
        assert_eq!(download_bytes_at(dir, now), 0);
        assert_eq!(download_window_end_at(dir, now), None);
        refund_download_bytes_at(dir, 10, now);
        assert!(
            !dir.join(DOWNLOAD_BUDGET_FILE).exists(),
            "a refund opens no window"
        );
        charge_download_bytes_at(dir, 1000, now);
        charge_download_bytes_at(dir, 0, now);
        // Later charges do not move the window.
        charge_download_bytes_at(dir, 500, now + hour * 23);
        assert_eq!(download_bytes_at(dir, now + hour * 23), 1500);
        let end = download_window_end_at(dir, now).unwrap();
        assert_eq!(
            end.duration_since(UNIX_EPOCH).unwrap().as_secs(),
            unix_secs(now) + DOWNLOAD_WINDOW.as_secs()
        );
        refund_download_bytes_at(dir, 400, now);
        assert_eq!(download_bytes_at(dir, now), 1100);
        refund_download_bytes_at(dir, u64::MAX, now);
        assert_eq!(download_bytes_at(dir, now), 0, "never below zero");
        charge_download_bytes_at(dir, 1500, now);
        let next_day = now + DOWNLOAD_WINDOW;
        assert_eq!(download_bytes_at(dir, next_day), 0, "a new window");
        charge_download_bytes_at(dir, 7, next_day);
        assert_eq!(download_bytes_at(dir, next_day), 7);
        // A record from the future (a clock stepped back) is a new window
        // rather than one that blocks until then.
        assert_eq!(download_bytes_at(dir, now), 0);
        // Corrupt: nothing spent.
        std::fs::write(dir.join(DOWNLOAD_BUDGET_FILE), "{bad").unwrap();
        assert_eq!(download_bytes_at(dir, now), 0);
        charge_download_bytes_at(dir, 3, now);
        assert_eq!(download_bytes_at(dir, now), 3);
        // Unwritable (a directory in the way): the spend is lost, no panic,
        // and reads still say nothing is spent.
        std::fs::remove_file(dir.join(DOWNLOAD_BUDGET_FILE)).unwrap();
        std::fs::create_dir(dir.join(DOWNLOAD_BUDGET_FILE)).unwrap();
        charge_download_bytes_at(dir, u64::MAX, now);
        assert_eq!(download_bytes_at(dir, now), 0);
    }

    #[test]
    fn install_failure_loop_is_bounded_by_the_gate() {
        // End-to-end bound: simulate the failed-install loop. Each cycle the node
        // would detect X and the supervisor's `freenet update` would fail to
        // install X (recording a failure). After at most
        // INSTALL_FAILURE_GATE_THRESHOLD cycles the node's detection is gated and
        // stops emitting exit 42 for X — so the loop cannot run unbounded.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();

        let mut emitted_exit_42 = 0u32;
        for _cycle in 0..1000 {
            // Node detection: would it emit exit 42 for X this cycle?
            if is_version_install_gated_at(dir, "0.2.90") {
                break; // gated -> node stays put, loop is broken
            }
            emitted_exit_42 += 1;
            // Supervisor runs `freenet update`, install fails -> record.
            record_install_failure_at(dir, "0.2.90");
        }

        assert!(
            is_version_install_gated_at(dir, "0.2.90"),
            "the loop must end with the version gated"
        );
        assert_eq!(
            emitted_exit_42, INSTALL_FAILURE_GATE_THRESHOLD,
            "node must stop emitting exit 42 after exactly the threshold cycles"
        );
    }

    #[test]
    fn capture_known_good_records_real_hash() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let bin = dir.join("freenet");
        write_dummy_binary(&bin, b"hello world");
        let meta = capture_known_good_at(dir, &bin).unwrap();
        assert_eq!(meta.size, 11);
        // SHA-256 of "hello world".
        assert_eq!(
            meta.sha256,
            "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9"
        );
        // The blob matches and verifies against the recorded meta.
        let (size, hash) = sha256_file(&known_good_path(dir)).unwrap();
        assert_eq!(size, meta.size);
        assert_eq!(hash, meta.sha256);
    }
}
