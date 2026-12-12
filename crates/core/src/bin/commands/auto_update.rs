//! Auto-update detection for Freenet peers.
//!
//! When a peer detects a version mismatch with another peer (typically the gateway),
//! it checks GitHub to verify a newer version exists before exiting with a special
//! exit code. This prevents malicious peers from triggering exits by claiming
//! fake version numbers.
//!
//! Uses exponential backoff for GitHub API checks: starts at 1 minute after first
//! mismatch detection, doubles after each check that finds no update, up to 1 hour max.
//! This ensures peers update promptly when a release is published without spamming
//! the GitHub API.
//!
//! This is temporary alpha-testing infrastructure to reduce the burden of
//! frequent updates during rapid development.

use anyhow::Result;
use semver::Version;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, SystemTime};

pub use freenet::transport::{
    clear_version_mismatch, get_open_connection_count, has_version_mismatch,
    version_mismatch_generation,
};

/// Exit code that signals "update needed and verified against GitHub".
/// The service wrapper catches this and runs `freenet update` before restarting.
pub const EXIT_CODE_UPDATE_NEEDED: i32 = 42;

/// Exit code when the node's update-check task ended without asking for an
/// update, which means it panicked (#5974).
///
/// The other node and updater codes: 0 clean stop, 1 any other error, 2
/// `EXIT_CODE_ALREADY_UP_TO_DATE` (updater), 42 [`EXIT_CODE_UPDATE_NEEDED`]
/// (also the fatal-listener and QUIC-restart exit), 43
/// `EXIT_CODE_ALREADY_RUNNING`, 44 `EXIT_CODE_BUNDLE_UPDATE_STAGED` (updater),
/// 45 the fast-crash code (`p2p_impl`).
///
/// It has its own code for two reasons:
/// - It must restart the node under every supervisor. Exit 0 did not: launchd
///   and the Windows wrapper read 0 as a deliberate stop and left the node
///   down. None of the systemd unit, the macOS wrapper script, the in-process
///   wrapper, the Docker or the nix wrapper gives 46 a branch of its own, so it
///   takes their generic failure path: restart with backoff. Whether
///   `freenet update` runs first depends on the supervisor. The systemd unit's
///   `ExecStopPost`, the macOS wrapper script and the nix wrapper run it after
///   every 46, and the Docker wrapper does unless auto-update is disabled
///   there. The in-process wrapper (Windows, the macOS app) runs it only while
///   the release is on post-update probation, or at 3, 6, 12, 24 and 48
///   consecutive failures (`service::wrapper::crash_update_due`); a run of
///   300 s or more resets that count.
/// - It must not count as a crash for the post-update rollback
///   (`rollback::classify_stop` lists it as not a crash). A panic here can come
///   from the environment, such as a malformed GitHub response or a corrupt
///   state file, and would then recur on every start of a good release, so
///   counting it could roll back and pin that release on every affected node.
///
/// The cost of the second point falls on the in-process wrapper. A release
/// whose OWN update code panics at every start, with no newer release to
/// install, is restarted there with backoff (10 s doubling to 300 s) about 50
/// times, roughly 4 hours, and then the wrapper gives up and the node stays
/// down. Before #5974 such a node went down at once (exit 0); with exit 1 the
/// rollback would have restored the previous release if the three crashes fell
/// inside probation. Under the other supervisors the node keeps restarting and
/// runs `freenet update` each time, within their own crash-loop limits.
///
/// If the panic comes only after 300 s or more of runtime, every run resets
/// the in-process wrapper's failure count, so the count never reaches 3: the
/// wrapper never gives up, restarts the node after its initial backoff each
/// time, and runs `freenet update` for a 46 only while an unexpired
/// probation marker exists.
///
/// Not in the systemd unit's `SuccessExitStatus`, so the journal shows a
/// failure; that list does not change the start limit, which counts every
/// start.
pub const EXIT_CODE_UPDATE_TASK_ENDED: i32 = 46;

/// Environment variable set by every Freenet supervisor (systemd unit, macOS
/// launchd wrapper script, and the Windows/Linux in-process `service
/// run-wrapper` loop) on the `freenet network` child it spawns. Its presence is
/// positive evidence that *something* will catch exit code 42 and run
/// `freenet update` before restarting the node.
///
/// Auto-update is structurally supervised-install-only: the running node never
/// replaces its own binary — it exits 42 and relies on its supervisor to apply
/// the update and restart it. A bare `freenet network` run has no supervisor, so
/// it detects the update, exits 42, dies, and is never restarted (issue #4580).
/// We use this marker (and `INVOCATION_ID` as a systemd fallback) to tell the
/// operator, loudly, when an update was detected but will not be applied.
pub const SUPERVISED_ENV_VAR: &str = "FREENET_SUPERVISED";

/// Environment variable set by supervisors that understand the distinct
/// fast-crash exit code 45 (#4551): regenerated Freenet systemd units
/// (`service/linux.rs`), the macOS launchd CLI wrapper (`service/macos.rs`),
/// and the Docker startup script. Each counts exit 45 toward crash-loop limits
/// and still runs `freenet update` on exit 42 or 45.
///
/// The node entry point gates [`freenet::enable_fast_crash_exit_code`] on this
/// marker. Unlike [`SUPERVISED_ENV_VAR`], the in-process macOS DMG/Windows
/// run-wrapper does NOT set it (it only handles exit 42), and an OLD systemd
/// unit or wrapper won't have it either, so in those cases the node keeps
/// emitting exit 42.
pub const SYSTEMD_FAST_CRASH_ENV_VAR: &str = "FREENET_SYSTEMD_FAST_CRASH";

/// Whether the running node appears to be under a supervisor that will catch
/// exit code 42 and apply the update.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SupervisorStatus {
    /// The authoritative [`SUPERVISED_ENV_VAR`] marker is set — a Freenet
    /// supervisor spawned us and *will* catch exit 42 and run `freenet update`.
    /// Nothing to warn about; exit 42 is expected to be applied.
    Supervised,
    /// We are under systemd (`INVOCATION_ID` is set) but our authoritative
    /// marker is absent. systemd alone does not prove the unit has the
    /// exit-42 → `freenet update` `ExecStopPost` hook: a custom unit,
    /// `systemd-run`, or a hand-written service running `freenet network`
    /// without that hook is also `INVOCATION_ID`-bearing. We therefore can't
    /// confirm the update will be applied — warn, but more softly, since this
    /// also covers older Freenet units installed before the marker existed.
    SupervisedUnverified,
    /// No evidence of any supervisor. Exit 42 will most likely kill the node
    /// without the update ever being applied — the operator must run
    /// `freenet update` manually (or install Freenet as a service).
    Unsupervised,
}

/// Detect whether a supervisor is present, using an injectable env lookup so the
/// logic is unit-testable without mutating the process environment.
///
/// Honest by construction: we only claim the fully-quiet [`Supervised`] state on
/// *our own* marker. systemd's generic `INVOCATION_ID` is reported as
/// [`SupervisedUnverified`] (still warned about, softly) because it does not
/// prove the unit carries the exit-42 → `freenet update` hook. Absence of both
/// is [`Unsupervised`], which drives the loud error.
///
/// [`Supervised`]: SupervisorStatus::Supervised
/// [`SupervisedUnverified`]: SupervisorStatus::SupervisedUnverified
/// [`Unsupervised`]: SupervisorStatus::Unsupervised
pub fn detect_supervisor_status<F>(env_get: F) -> SupervisorStatus
where
    F: Fn(&str) -> Option<String>,
{
    let present = |key: &str| env_get(key).is_some_and(|v| !v.trim().is_empty());
    if present(SUPERVISED_ENV_VAR) {
        SupervisorStatus::Supervised
    } else if present("INVOCATION_ID") {
        SupervisorStatus::SupervisedUnverified
    } else {
        SupervisorStatus::Unsupervised
    }
}

/// Read the live supervisor status from the process environment.
pub fn supervisor_status() -> SupervisorStatus {
    detect_supervisor_status(|key| std::env::var(key).ok())
}

/// Initial backoff interval for update checks (1 minute).
const INITIAL_BACKOFF: Duration = Duration::from_secs(60);

/// Maximum backoff interval for update checks (1 hour).
const MAX_BACKOFF: Duration = Duration::from_secs(3600);

/// Consecutive update failures after which auto-update is locked out: paused
/// to at most one retry per [`UPDATE_LOCKOUT_COOLDOWN`].
const MAX_UPDATE_FAILURES: u32 = 3;

/// The minimum spacing of a locked-out node's retries. A permanent lockout
/// stranded any peer that runs stably and never restarts, since it then never
/// asked again; a lockout that reopens lets such a peer recover once whatever
/// broke its installs is fixed. See [`claim_update_attempt`] for what keeps a
/// peer whose installs ALWAYS fail at one attempt per cooldown.
const UPDATE_LOCKOUT_COOLDOWN: Duration = Duration::from_secs(24 * 3600);

/// When a locked-out node last spent its retry, as Unix seconds. Written by the
/// NODE, before it asks GitHub, so the spacing does not depend on the updater
/// managing to record its failure. Older binaries ignore it.
pub(crate) const LOCKOUT_RETRY_FILE: &str = "update_lockout_retry";

/// The install-failure lockout counter (#3934).
pub(crate) const UPDATE_FAILURES_FILE: &str = "update_failures";

/// The record of which binaries' nodes were last started with auto-update
/// disabled (#6664), in [`state_dir`]. `--disable-auto-update` reaches only
/// `freenet network`; the `freenet update` every supervisor runs after the
/// node exits never sees it, so this is how that run learns the operator
/// opted out.
///
/// It holds a SET of binaries, so two installations sharing a state directory
/// keep separate opt-outs. Its lifecycle, from `freenet_main` and
/// `run_network` in `bin/freenet.rs`:
///
/// - **Removed early.** Before argument parsing, any start of a node (`network`,
///   `local`, or no subcommand) whose arguments do not contain
///   `--disable-auto-update` removes this binary's entry. A start that then
///   fails, even one clap rejects, can never leave a stale opt-out behind.
///   Two starts are not recognised this early (a macOS app launch, which
///   Finder gives its own arguments, and a flag value that spells a
///   subcommand); their node reconciles late like every node, so one of them
///   that fails before holding its port leaves the entry in place.
/// - **Written late.** Only once a network node has bound its client API port,
///   so a second start that loses to a running node (exit 43) never writes.
///   Written when auto-update is disabled for the node
///   (`auto_update_is_disabled`: the flag or a dirty build), removed otherwise.
///
/// Readers honour it only for their own binary. Anything else, including an
/// absent, unreadable or corrupt record, means NOT opted out: this record can
/// only ever hold an update back, so every doubt resolves towards updating.
/// To clear a stale one by hand, delete the file.
pub(crate) const AUTO_UPDATE_OPT_OUT_FILE: &str = "auto_update_opt_out.json";

#[derive(Default, serde::Serialize, serde::Deserialize)]
struct AutoUpdateOptOut {
    /// The binaries opted out, each canonicalised.
    exes: Vec<PathBuf>,
}

/// `exe` canonicalised, or as given when that fails (a deleted or moved
/// binary): the comparison then falls back to the literal path.
fn canonical_exe(exe: &std::path::Path) -> PathBuf {
    fs::canonicalize(exe).unwrap_or_else(|_| exe.to_path_buf())
}

/// The record in `dir`: `None` when there is none, `Some(Err)` when there is
/// one that cannot be read or parsed.
fn read_opt_out_at(dir: &std::path::Path) -> Option<Result<AutoUpdateOptOut>> {
    let raw = match fs::read(dir.join(AUTO_UPDATE_OPT_OUT_FILE)) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return None,
        Err(e) => return Some(Err(e.into())),
        Ok(raw) => raw,
    };
    Some(serde_json::from_slice(&raw).map_err(Into::into))
}

/// Whether the node running as `exe` last started with auto-update disabled,
/// per the record in `dir`. False unless a well-formed record lists `exe`.
pub(crate) fn auto_update_opted_out_at(dir: &std::path::Path, exe: &std::path::Path) -> bool {
    let Some(Ok(record)) = read_opt_out_at(dir) else {
        return false;
    };
    let exe = canonical_exe(exe);
    record
        .exes
        .iter()
        .any(|listed| !listed.as_os_str().is_empty() && canonical_exe(listed) == exe)
}

/// Whether this binary's node last started with auto-update disabled. False
/// when there is no state directory or the running binary cannot be found.
pub(crate) fn auto_update_opted_out() -> bool {
    match (state_dir(), std::env::current_exe()) {
        (Some(dir), Ok(exe)) => auto_update_opted_out_at(&dir, &exe),
        _ => false,
    }
}

/// Add `exe` to the record in `dir` when `disabled`, otherwise take it out,
/// leaving other binaries' entries alone. A record that cannot be read or
/// parsed lists nothing anyone may rely on, so it is replaced (or, when
/// removing, deleted). Run under the record lock, so two nodes starting at
/// once cannot lose each other's entries.
pub(crate) fn record_auto_update_opt_out_at(
    dir: &std::path::Path,
    exe: &std::path::Path,
    disabled: bool,
) -> Result<()> {
    // Clearing a record that is not there is the common case (every flagless
    // start, before argument parsing), so it touches no lock and creates no
    // directory. Anything at the path, even a dangling link or a directory,
    // goes through the locked removal below.
    if !disabled
        && matches!(
            fs::symlink_metadata(dir.join(AUTO_UPDATE_OPT_OUT_FILE)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound
        )
    {
        return Ok(());
    }
    super::rollback::with_record_lock(dir, || {
        let path = dir.join(AUTO_UPDATE_OPT_OUT_FILE);
        let exe = canonical_exe(exe);
        let mut record = match read_opt_out_at(dir) {
            None if !disabled => return Ok(()),
            None => AutoUpdateOptOut::default(),
            Some(Ok(record)) => record,
            Some(Err(_)) if disabled => AutoUpdateOptOut::default(),
            Some(Err(_)) => return remove_record_path(&path),
        };
        let before = record.exes.len();
        record
            .exes
            .retain(|listed| !listed.as_os_str().is_empty() && canonical_exe(listed) != exe);
        if disabled {
            record.exes.push(exe);
        } else if record.exes.len() == before {
            return Ok(());
        }
        if record.exes.is_empty() {
            return remove_record_path(&path);
        }
        super::rollback::atomic_write_record(&path, &serde_json::to_vec(&record)?)
    })
}

/// Remove whatever is at `path`, including a directory in its place, since
/// anything left there is a record a reader must not trust.
fn remove_record_path(path: &std::path::Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(_) if path.is_dir() => Ok(fs::remove_dir_all(path)?),
        Err(e) => Err(e.into()),
    }
}

/// [`record_auto_update_opt_out_at`] for this binary. Best-effort: a failure
/// goes to stderr, which every supervisor captures, because the early removal
/// runs before the logger exists. Failing to WRITE the record only means the
/// post-exit update does not honour the opt-out (the behaviour before #6664).
/// Failing to REMOVE one is the case that could hold back a node that has not
/// opted out, so it says so plainly.
///
/// Returns whether the record now says what was asked. The node logs the
/// result once its logger exists, so the log file does not report success
/// for a write that failed.
pub(crate) fn record_auto_update_opt_out(disabled: bool) -> bool {
    let Some(dir) = state_dir() else {
        if disabled {
            eprintln!(
                "freenet: no updater state directory, so the post-exit update cannot see that \
                 auto-update is disabled (#6664)"
            );
        }
        return false;
    };
    let exe = match std::env::current_exe() {
        Ok(exe) => exe,
        Err(e) => {
            eprintln!("freenet: cannot locate this binary to record the auto-update opt-out: {e}");
            return false;
        }
    };
    let result = record_auto_update_opt_out_at(&dir, &exe, disabled);
    if let Err(e) = &result {
        if disabled {
            eprintln!(
                "freenet: could not record the auto-update opt-out in {} ({e:#}); the update a \
                 supervisor runs after this node exits will not honour it (#6664)",
                dir.display()
            );
        } else {
            eprintln!(
                "freenet: ERROR: could not remove this binary from the auto-update opt-out \
                 record {} ({e:#}); until it is removed, the update a supervisor runs after this \
                 node exits will not install releases. Delete the file by hand (#6664)",
                dir.join(AUTO_UPDATE_OPT_OUT_FILE).display()
            );
        }
    }
    result.is_ok()
}

/// Whether `args` (the full argv, program name first) start a node without
/// `--disable-auto-update`, decided BEFORE argument parsing so that a start
/// clap rejects still clears this binary's opt-out (#6664). `subcommands` is
/// every subcommand name and alias the CLI defines.
///
/// Deliberately coarse, and wrong only in the direction of clearing the
/// opt-out, which can never stop an update. Only the arguments before a `--`
/// are looked at, since `--` ends option parsing; then:
/// - the exact token `--disable-auto-update` means not a flagless start. Any
///   other spelling (`--disable-auto-update=false`, which clap rejects because
///   the flag takes no value) does not, so such a start still clears, and a
///   node that really is opted out writes its entry back once it runs;
/// - the help flags (`-h`, `--help`) start no node anywhere, so they leave
///   the record alone. The version flags (`-v`, `--version`) do so only when
///   no subcommand follows them: `freenet -v` and `freenet network -v` print
///   the version, but `freenet -v network` runs a node, because the `network`
///   and `local` arms use their own arguments and drop the top-level ones;
/// - otherwise the FIRST argument that names a subcommand decides: `network`
///   or `local` start a node, any other (`update`, `service`, `help`, ...)
///   does not, and none at all is the bare `freenet` node start. A flag value
///   that happens to spell a subcommand (`--id update network`) therefore
///   reads as not a node start; the node still reconciles the record once it
///   holds its port.
pub(crate) fn is_node_start_without_opt_out(
    args: &[std::ffi::OsString],
    subcommands: &[String],
) -> bool {
    let args: Vec<std::borrow::Cow<'_, str>> = args
        .iter()
        .skip(1)
        .map(|a| a.to_string_lossy())
        .take_while(|a| a.as_ref() != "--")
        .collect();
    let names_subcommand = |a: &str| a == "help" || subcommands.iter().any(|s| s == a);
    let first_subcommand = args.iter().position(|a| names_subcommand(a));
    let opt_out_or_info = |at: usize, a: &str| match a {
        "--disable-auto-update" | "-h" | "--help" => true,
        "-v" | "--version" => !matches!(first_subcommand, Some(sub) if sub > at),
        _ => false,
    };
    if args
        .iter()
        .enumerate()
        .any(|(at, a)| opt_out_or_info(at, a))
    {
        return false;
    }
    match first_subcommand {
        None => true,
        Some(sub) => matches!(args[sub].as_ref(), "network" | "local"),
    }
}

/// Non-API "latest release" URL (#5102).
///
/// This is deliberately **not** `api.github.com`. GitHub's REST API allows only
/// **60 unauthenticated requests per hour per source IP**, and that budget is
/// *collective*: every Freenet node behind the same NAT/CGNAT/VPN egress — plus
/// every unrelated tool on that IP — draws from the same 60. A single node could
/// previously consume up to ~12 of those 60 per hour (see the token-bucket
/// section below), so a handful of peers sharing an apparent IP exhausted it and
/// auto-update started failing with `403`/`429`.
///
/// `https://github.com/{repo}/releases/latest` answers with a `302` whose
/// `Location` header carries the tag (`.../releases/tag/v0.2.118`). It is served
/// by the web front end, carries **no `x-ratelimit-*` headers at all**, and does
/// not draw on the REST budget — so version *detection*, which is the part that
/// runs on a timer, now costs nothing that can be exhausted.
///
/// Do NOT "simplify" this back to `api.github.com`: the JSON body is not needed
/// to learn the tag, and paying REST quota for it is precisely the bug.
const GITHUB_LATEST_REDIRECT_URL: &str = "https://github.com/freenet/freenet-core/releases/latest";

/// Marker inside the redirect `Location` that precedes the release tag.
const RELEASE_TAG_PATH_MARKER: &str = "/releases/tag/";

/// User-Agent sent on every GitHub request. GitHub rejects unidentified clients,
/// and a stable, identifiable agent is what lets them tell us apart from a
/// runaway crawler if our aggregate load ever does become a problem.
pub(crate) const GITHUB_USER_AGENT: &str = "freenet-updater";

/// Extract the release tag from a `releases/latest` redirect `Location`.
///
/// Accepts absolute (`https://github.com/o/r/releases/tag/v1.2.3`) and relative
/// (`/o/r/releases/tag/v1.2.3`) forms, tolerates a trailing slash, and strips
/// any `?`/`#` suffix.
///
/// Returns the tag **verbatim** (`v1.2.3`, not `1.2.3`). Callers wanting a
/// semver string use [`version_from_tag`]; callers addressing the release over
/// the API use the tag as-is. Keeping the raw form removes a strip-then-re-add
/// round trip: an earlier version stripped here and rebuilt the URL with
/// `format!("v{tag}")`, which silently 404s for any tag the round trip does not
/// reproduce exactly — a bare `1.2.3`, or `vv1.2.3` under the greedy
/// `trim_start_matches` it used.
///
/// Returns `None` when the header is not a release-tag redirect, or when the tag
/// carries no version at all (`.../releases/tag/v`) — never a bogus version,
/// since one parsing as newer would drive a pointless exit-42 update cycle.
///
/// Pure so the parsing contract is unit-testable without touching the network.
pub(crate) fn parse_tag_from_release_location(location: &str) -> Option<String> {
    let after = location.split_once(RELEASE_TAG_PATH_MARKER)?.1;
    let tag = after
        .split(['?', '#'])
        .next()
        .unwrap_or(after)
        .trim_end_matches('/')
        .trim();
    if tag.is_empty() || version_from_tag(tag).is_empty() {
        return None;
    }
    Some(tag.to_string())
}

/// The semver-comparable part of a release tag: `v1.2.3` -> `1.2.3`.
///
/// Uses `strip_prefix`, which removes **at most one** leading `v` — unlike
/// `trim_start_matches`, which is greedy and would turn `vv1.2.3` into `1.2.3`,
/// losing what is needed to address the release again. `update.rs` already
/// documents this exact hazard on `macos_dmg_asset_name`.
pub(crate) fn version_from_tag(tag: &str) -> &str {
    tag.strip_prefix('v').unwrap_or(tag)
}

/// Whether a status means "GitHub is rate-limiting this IP".
///
/// GitHub signals the primary (per-hour) limit with **`403`** and secondary /
/// abuse limits with **`429`**; both mean "stop asking". We deliberately do not
/// try to distinguish a rate-limit `403` from an authorization `403` here: we
/// send no credentials, so an authorization `403` on a public release redirect is
/// not a case that arises, and treating an ambiguous `403` as "back off" is the
/// safe direction — the cost is a delayed update, the cost of guessing the other
/// way is escalating toward an IP block.
pub(crate) fn is_rate_limited_status(status: reqwest::StatusCode) -> bool {
    status == reqwest::StatusCode::FORBIDDEN || status == reqwest::StatusCode::TOO_MANY_REQUESTS
}

/// Longest cooldown we will honour from a server header.
///
/// GitHub's core window is one hour, so anything past this is either a secondary
/// limit with a long fuse or a bad header; clamping keeps a hostile or buggy
/// value from silently disabling auto-update for days.
const MAX_GITHUB_COOLDOWN: Duration = Duration::from_secs(6 * 3600);

/// Shortest cooldown worth persisting — below this the normal backoff already
/// spaces polls out further than the header asks for.
const MIN_GITHUB_COOLDOWN: Duration = Duration::from_secs(60);

/// Derive how long to stay quiet from a rate-limited response's headers.
///
/// Prefers `Retry-After` (whole seconds; GitHub sends the delta form) and falls
/// back to `x-ratelimit-reset` (absolute Unix seconds). Returns `None` when
/// neither is present or parseable, so the caller can apply its own default
/// rather than inventing a number here.
///
/// `header` is a lookup closure rather than a `HeaderMap` so this stays pure and
/// directly unit-testable.
pub(crate) fn parse_retry_after_at<F>(header: F, now_unix: u64) -> Option<Duration>
where
    F: Fn(&str) -> Option<String>,
{
    let from_retry_after = header("retry-after")
        .and_then(|v| v.trim().parse::<u64>().ok())
        .map(Duration::from_secs);

    let from_reset = header("x-ratelimit-reset")
        .and_then(|v| v.trim().parse::<u64>().ok())
        // Absolute instant → delta. `saturating_sub` covers a reset already in
        // the past (clock skew), which yields a zero delta and is then clamped up
        // to MIN_GITHUB_COOLDOWN below.
        .map(|reset| Duration::from_secs(reset.saturating_sub(now_unix)));

    let raw = from_retry_after.or(from_reset)?;
    Some(raw.clamp(MIN_GITHUB_COOLDOWN, MAX_GITHUB_COOLDOWN))
}

/// [`parse_retry_after_at`] against the live wall clock.
pub(crate) fn parse_retry_after<F>(header: F) -> Option<Duration>
where
    F: Fn(&str) -> Option<String>,
{
    parse_retry_after_at(header, now_unix())
}

/// Error returned when an update is needed.
/// The main function catches this and exits with EXIT_CODE_UPDATE_NEEDED.
#[derive(Debug)]
pub struct UpdateNeededError {
    pub new_version: String,
}

impl std::fmt::Display for UpdateNeededError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Update available: version {} is available on GitHub. Exiting for auto-update.",
            self.new_version
        )
    }
}

impl std::error::Error for UpdateNeededError {}

/// Sentinel error returned by [`get_latest_version`] when the global GitHub-poll
/// token bucket is empty. Distinct from a network/parse error so the caller can
/// tell "we deliberately skipped polling to bound load" apart from "GitHub was
/// unreachable" — the two must drive different behaviour (the latter may fall
/// back to a gateway-trust exit 42; the former must NOT, or local rate-limiting
/// would itself trigger the restart loop the limiter exists to prevent).
#[derive(Debug)]
struct RateLimitedError;

impl std::fmt::Display for RateLimitedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "GitHub update poll rate-limited (token bucket empty)")
    }
}

impl std::error::Error for RateLimitedError {}

/// Error returned when **GitHub itself** rate-limited us (`403`/`429`), or when
/// we are still inside a cooldown GitHub asked for earlier (#5102).
///
/// Distinct from [`RateLimitedError`] (our own local token bucket) because the
/// two say different things to an operator: the local bucket is self-imposed and
/// clears on a fixed refill schedule, whereas this one means the machine's *IP*
/// has exhausted a budget shared with every other client on it. Both, however,
/// mean "we did not learn whether an update exists", so both must map to
/// [`UpdateCheckResult::RateLimited`] and must never be mistaken for "no update".
#[derive(Debug, Clone, Copy)]
pub(crate) struct GithubRateLimitedError {
    /// How long GitHub asked us to wait, when it said.
    pub(crate) retry_after: Option<Duration>,
}

impl GithubRateLimitedError {
    /// Operator-facing explanation. The bare `429 Too Many Requests` this
    /// replaces told users nothing about the cause (a *shared* IP budget) or the
    /// remedy, so they read it as "Freenet is broken" and reinstalled by hand.
    pub(crate) fn user_message(&self) -> String {
        let when = match self.retry_after {
            Some(d) if d.as_secs() >= 120 => format!("in about {} minutes", d.as_secs() / 60),
            Some(d) => format!("in about {} seconds", d.as_secs().max(1)),
            None => "within the hour".to_string(),
        };
        format!(
            "GitHub is rate-limiting release checks from this network address, so Freenet could \
             not confirm the latest version. This is a per-IP limit shared by everything on your \
             connection (and by every other machine behind the same NAT/CGNAT or VPN exit), not a \
             limit on your node specifically. Nothing is broken and no action is needed: the node \
             keeps running on its current version and will retry automatically {when}. To update \
             immediately anyway, download a release directly from \
             https://github.com/freenet/freenet-core/releases/latest"
        )
    }
}

impl std::fmt::Display for GithubRateLimitedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.retry_after {
            Some(d) => write!(
                f,
                "GitHub rate-limited this IP; retrying in {}s",
                d.as_secs()
            ),
            None => write!(f, "GitHub rate-limited this IP"),
        }
    }
}

impl std::error::Error for GithubRateLimitedError {}

/// Result of an update check attempt.
#[derive(Debug, PartialEq)]
pub enum UpdateCheckResult {
    /// Rate limited, too many failures, or no update available yet - will retry later.
    /// The caller should NOT clear the version mismatch flag (preserve it for retry).
    Skipped,
    /// The global GitHub-poll rate limiter (#4073) denied this check: we did NOT
    /// reach GitHub at all. Distinct from [`Skipped`] because the caller must NOT
    /// treat it as a "GitHub says no update / unreachable" signal — in
    /// particular it must NOT feed the legacy "max-backoff + 0 connections ->
    /// exit 42" gateway-trust fallback, since the supervisor-side `freenet
    /// update` shares the same empty bucket and would just exit "already up to
    /// date", turning local rate-limiting into a restart loop. The caller should
    /// do nothing and retry once the bucket refills (the version-mismatch flag is
    /// preserved).
    ///
    /// [`Skipped`]: UpdateCheckResult::Skipped
    RateLimited,
    /// Checked GitHub, newer version confirmed.
    /// The caller should clear the version mismatch flag.
    UpdateAvailable(String),
    /// The newer version on GitHub is pinned known-bad on this node by a prior
    /// crash-loop rollback (#4073). Distinct from [`Skipped`] so the caller does
    /// NOT fall through to the legacy "max-backoff + 0 connections -> exit 42"
    /// fallback: there is nothing safe to update to, so the node must stay put.
    /// The caller should CLEAR the driving signal (version-mismatch / urgent) so
    /// it stops trying to exit for this update; the signal re-arms on the next
    /// peer handshake, which will pick up a later, strictly-newer fix.
    ///
    /// [`Skipped`]: UpdateCheckResult::Skipped
    PinnedKnownBad,
    /// A newer release is cooling down after failed attempts to fetch it
    /// (#5799), so GitHub was not asked. Like [`RateLimited`], not a "no
    /// update" signal: the caller keeps its driving signal and must NOT fall
    /// through to the max-backoff exit-42 fallback.
    ///
    /// [`RateLimited`]: UpdateCheckResult::RateLimited
    CoolingDown,
}

/// Check if an update is available, respecting rate limits and failure counts.
///
/// Returns an `UpdateCheckResult` indicating:
/// - `Skipped` if rate limited, too many failures, or no update available yet (will retry)
/// - `UpdateAvailable(version)` if a newer version is confirmed on GitHub
///
/// Uses exponential backoff: after each check that finds no update, the backoff
/// interval doubles (starting at 1 minute, max 1 hour). This handles the case where
/// a gateway is running a pre-release version before the GitHub release is published.
///
/// Security: This function verifies against GitHub, so a malicious peer
/// claiming a fake version won't trigger an exit.
/// The failure count this process last warned about (`u32::MAX` = none yet, so
/// even a count of 0, which is what a node with no state dir reports, warns
/// once). The lockout is
/// surfaced loudly once per EPISODE rather than on every 60s update-loop tick:
/// a failed retry after the cooldown raises the count, which warns again, so a
/// long-running peer whose retries keep failing is not silent after the first.
static LOCKOUT_WARNED_AT: AtomicU32 = AtomicU32::new(u32::MAX);

pub async fn check_if_update_available(current_version: &str) -> UpdateCheckResult {
    // #5799: before any request and before any claim. GitHub would report the
    // release that cannot be fetched again; the backoff is left alone.
    if super::rollback::update_cooldown_pending(current_version).is_some() {
        tracing::debug!("Update check skipped: a newer release is cooling down (#5799)");
        return UpdateCheckResult::CoolingDown;
    }

    // Don't check if we've failed too many times
    if !should_attempt_update() {
        // Loud, operator-visible (issue #4580): a lockout means this peer has
        // stopped trying to auto-update until the cooldown passes, and a common
        // cause is a non-writable binary path (e.g. a hand-installed binary the
        // service account can't replace), which will keep failing until an
        // operator intervenes. Warn LOUDLY once per lockout episode, then drop
        // to debug! so the state does not spam the log every minute.
        let failures = get_update_failure_count();
        if LOCKOUT_WARNED_AT.swap(failures, Ordering::Relaxed) != failures {
            tracing::warn!(
                failures,
                max = MAX_UPDATE_FAILURES,
                state_dir = ?state_dir(),
                "Auto-update is LOCKED OUT after {MAX_UPDATE_FAILURES} consecutive failed update \
                 attempts. It retries at most once a day. Run `freenet \
                 update` manually to update now and reset the lockout; if updates keep failing, \
                 the binary path is likely not writable by this account.",
            );
        } else {
            tracing::debug!(
                failures,
                max = MAX_UPDATE_FAILURES,
                "Skipping update check - auto-update locked out (already warned this episode)"
            );
        }
        return UpdateCheckResult::Skipped;
    }

    // Check if enough time has passed according to current backoff
    let current_backoff = get_current_backoff();
    if !should_check_for_update(current_backoff) {
        tracing::debug!(
            backoff_secs = current_backoff.as_secs(),
            "Skipping update check - backoff not elapsed"
        );
        return UpdateCheckResult::Skipped;
    }

    // A locked-out node whose cooldown has passed records that it is spending
    // its retry BEFORE asking GitHub, after the backoff gate so a backoff skip
    // does not use it up. No-op for a node that is not locked out.
    let Ok(_attempt) = claim_update_attempt() else {
        return UpdateCheckResult::Skipped;
    };

    // NOTE: the last-check timestamp is recorded only when a GitHub poll is
    // actually attempted (see the arms below), NOT here. A token-denied
    // (rate-limited) poll must NOT advance `last_update_check`: if it did, the
    // backoff gate above would short-circuit the next tick to a plain `Skipped`
    // before reaching the `RateLimited` arm — and a `Skipped` at max backoff with
    // 0 connections can still trigger the gateway-trust exit 42 (the loop the
    // limiter exists to prevent), and the stagger path could wrongly enter its
    // 24h cooldown.

    // Fetch latest version from GitHub
    match get_latest_version().await {
        Ok(latest) => {
            // A real GitHub poll happened: record the check time so the backoff
            // gate spaces out subsequent polls.
            record_check_time();
            let current = match Version::parse(current_version) {
                Ok(v) => v,
                Err(e) => {
                    tracing::warn!(
                        "Failed to parse current version '{}': {}",
                        current_version,
                        e
                    );
                    // Increase backoff and retry later
                    increase_backoff();
                    return UpdateCheckResult::Skipped;
                }
            };

            let latest_ver = match Version::parse(&latest) {
                Ok(v) => v,
                Err(e) => {
                    tracing::warn!("Failed to parse latest version '{}': {}", latest, e);
                    // Increase backoff and retry later
                    increase_backoff();
                    return UpdateCheckResult::Skipped;
                }
            };

            if latest_ver > current {
                // #4073: never trigger an exit-42 update to a version that is
                // locally BLOCKED — either pinned known-bad by a prior crash-loop
                // rollback, OR gated after repeatedly failing to install (checksum
                // / signature / download / extract). In both cases the installer
                // would refuse it anyway, so emitting exit 42 only produces a
                // pointless restart cycle. The mismatch flag is kept (handled like
                // the pin) so a later, strictly-newer fixed release is still
                // picked up.
                if super::rollback::is_version_pinned_bad(&latest)
                    || super::rollback::is_version_install_gated(&latest)
                {
                    tracing::warn!(
                        version = %latest,
                        "Newer version is locally blocked (crash-loop known-bad pin or repeated \
                         install failures); not triggering auto-update to it (#4073)"
                    );
                    // Distinct result (NOT Skipped) so the caller clears the
                    // driving signal and does not fall through to the legacy
                    // max-backoff exit-42 fallback. GROW the GitHub-check backoff
                    // (do NOT reset it): a node that has already rolled back to a
                    // good version is in no hurry to find the fix, so it should
                    // poll at most hourly rather than at the 60s floor while
                    // peers keep advertising the pinned-bad version. An hourly
                    // check still catches a later strictly-newer release.
                    increase_backoff();
                    return UpdateCheckResult::PinnedKnownBad;
                }
                tracing::info!(
                    current = %current_version,
                    latest = %latest,
                    "Newer version confirmed on GitHub"
                );
                // Reset the GitHub-check backoff so the next version bump is
                // noticed promptly. Deliberately do NOT clear the update
                // failure count here: that must only be reset by an actual
                // successful install (see `record_update_failure` /
                // `clear_update_failures` call sites in `commands::update`),
                // otherwise every peer-mismatch check would wipe the
                // failure tally and the `MAX_UPDATE_FAILURES` gate could
                // never trigger — which is what let #3934's exit-42 loop
                // run unbounded.
                reset_backoff();
                UpdateCheckResult::UpdateAvailable(latest)
            } else {
                tracing::debug!(
                    current = %current_version,
                    latest = %latest,
                    backoff_secs = current_backoff.as_secs(),
                    "No newer version on GitHub yet, will retry with increased backoff"
                );
                // No update yet - increase backoff and keep the mismatch flag for retry
                increase_backoff();
                UpdateCheckResult::Skipped
            }
        }
        Err(e) if e.downcast_ref::<GithubRateLimitedError>().is_some() => {
            // GitHub itself refused (403/429), or we are inside the cooldown it
            // asked for (#5102). Same handling as our own bucket denial — no
            // check time recorded, no backoff growth, and crucially NOT a
            // `Skipped`, so this can never reach the "max backoff + 0
            // connections -> trust the gateway, exit 42" fallback. Exiting 42
            // here would hand off to a `freenet update` that shares this very
            // cooldown and would immediately no-op, i.e. a restart loop driven
            // by an external rate limit.
            //
            // Logged at warn! (not debug!) precisely once per occurrence because
            // this is the state the user reported as an inscrutable "too many
            // requests": an operator reading the log should learn that their IP
            // is limited, that it is shared, and that nothing needs fixing.
            if let Some(rate_limited) = e.downcast_ref::<GithubRateLimitedError>() {
                tracing::warn!("Update check deferred: {}", rate_limited.user_message());
            }
            UpdateCheckResult::RateLimited
        }
        Err(e) if e.downcast_ref::<RateLimitedError>().is_some() => {
            // Our OWN rate limiter denied the poll — NOT a GitHub failure, and no
            // network call was made. Deliberately do NOT record a check time or
            // grow the backoff: recording would let the backoff gate mask this as
            // a plain `Skipped` on the next tick (which can still trigger the
            // gateway-trust exit 42 / the stagger cooldown). Return the distinct
            // `RateLimited` so the caller does nothing and retries once the bucket
            // refills.
            tracing::debug!(
                "Update check skipped: GitHub poll rate-limited; will retry when the token bucket refills"
            );
            UpdateCheckResult::RateLimited
        }
        Err(e) => {
            // A real GitHub poll was attempted (token consumed) but failed
            // (network/parse). Record the check time + grow backoff so we retry
            // later rather than hammering on every tick.
            record_check_time();
            tracing::warn!(
                "Failed to check GitHub for updates: {:#}. Will retry with increased backoff.",
                e
            );
            increase_backoff();
            UpdateCheckResult::Skipped
        }
    }
}

/// Fetch the latest release tag from GitHub **without spending REST API quota**
/// (#5102).
///
/// Issues a non-following `GET` to [`GITHUB_LATEST_REDIRECT_URL`] and reads the
/// tag out of the `302`'s `Location` header. See that constant for why this is
/// not `api.github.com`.
///
/// Shared by the node's detection path ([`get_latest_version`]) and the
/// supervisor-side installer (`commands::update::get_latest_release`), so both
/// observe the same server-signalled cooldown.
///
/// Returns the version string with any leading `v` stripped.
///
/// # Errors
///
/// * [`GithubRateLimitedError`] when we are inside a cooldown GitHub previously
///   asked for, or when this response is itself a `403`/`429`. Callers must
///   treat this as "we did not learn anything", never as "no update exists".
/// * Any transport / parse failure otherwise.
pub(crate) async fn fetch_latest_release_tag(bypass_cached_cooldown: bool) -> Result<String> {
    // Honour a cooldown GitHub asked for earlier (possibly in a previous
    // process). Checked BEFORE the request so a limited IP goes quiet instead of
    // continuing to knock — continuing to knock while limited is what escalates a
    // soft per-hour limit into a longer secondary block.
    //
    // `bypass_cached_cooldown` is for `freenet update --force` ONLY. The stored
    // deadline is our *cached belief* about GitHub, and it can be stale — GitHub
    // may have reset early, or the limit may have been another client's doing.
    // `--force` is the documented operator escape hatch (both the token-bucket
    // message and the crash-loop rollback advice tell users to run it), so it
    // must not be blocked by our own cache. It does NOT bypass a LIVE 403/429:
    // the request below still runs, and a real refusal is still honoured and
    // still re-records the cooldown.
    if !bypass_cached_cooldown {
        if let Some(remaining) = github_cooldown_remaining() {
            return Err(GithubRateLimitedError {
                retry_after: Some(remaining),
            }
            .into());
        }
    }

    match probe_release_tag_at(GITHUB_LATEST_REDIRECT_URL).await? {
        ProbeResult::Tag(tag) => Ok(tag),
        ProbeResult::RateLimited { retry_after } => {
            // GitHub told us to stop. Persist the reset instant it handed back so
            // every poll path on this machine — including the short-lived
            // `freenet update` processes the supervisor spawns — stays quiet
            // until then.
            record_github_cooldown(retry_after);
            Err(GithubRateLimitedError { retry_after }.into())
        }
        // Distinguish the causes: an operator debugging a detection outage should
        // not have to guess whether the Location was malformed, refused for
        // leaving the origin, or never arrived. Previously all three read as
        // "no parseable release tag", which points at the wrong thing.
        ProbeResult::Aborted { reason } => anyhow::bail!("release probe aborted: {reason}"),
        ProbeResult::Unusable { status, location } => match location.as_deref() {
            None => anyhow::bail!("GitHub returned {status} with no Location header"),
            Some(loc) if parse_tag_from_release_location(loc).is_some() => anyhow::bail!(
                "GitHub returned {status} with a release tag in a Location that leaves the \
                 expected origin, so it was refused: {loc}"
            ),
            Some(loc) => anyhow::bail!(
                "GitHub returned {status} with no parseable release tag in Location ({loc})"
            ),
        },
    }
}

/// Outcome of one release-tag probe, including the data needed to act on it.
///
/// Deliberately carries no side effects: [`probe_release_tag_at`] performs the
/// HTTP request and nothing else, so the whole network layer can be exercised
/// against a local server without touching `state_dir()` or any real cooldown.
#[derive(Debug, PartialEq)]
pub(crate) enum ProbeResult {
    Tag(String),
    RateLimited {
        retry_after: Option<Duration>,
    },
    Unusable {
        status: u16,
        location: Option<String>,
    },
    /// The probe never reached a conclusion — it hit its own limit rather than
    /// receiving an unusable answer.
    ///
    /// Separate from [`ProbeResult::Unusable`] because these causes are not
    /// HTTP-shaped. Reporting them with a synthetic `status: 0` and the reason
    /// stuffed into `location` produced operator-facing text like "GitHub
    /// returned 0 with no parseable release tag in Location (probe exceeded its
    /// chain deadline)" — a status GitHub never returned, and a cause that is not
    /// why it failed. That is the conflation the caller's three-way match was
    /// written to end, reintroduced one function away.
    Aborted {
        reason: String,
    },
}

/// Perform a release-tag probe against `url`. Pure I/O — no disk, no state.
///
/// Split out from [`fetch_latest_release_tag`] so tests can drive the real
/// `reqwest` client (including its `Policy::none()` redirect behaviour, which
/// the entire #5102 change depends on) against a local HTTP server. That
/// behaviour is an assumption about a third-party crate, and an untested
/// assumption about how we read a redirect is exactly the kind that breaks
/// silently and takes fleet-wide auto-update with it.
pub(crate) async fn probe_release_tag_at(url: &str) -> Result<ProbeResult> {
    // Bound the whole CHAIN, not just each hop.
    //
    // `reqwest`'s builder timeout is per REQUEST ("from when the request starts
    // connecting until the response body has finished"), and `Policy::none()`
    // makes every followed hop a separate request — so the redirect-follow added
    // in #5102 silently turned a 10s worst case into 4 x 10s = 40s.
    //
    // That matters because of where this runs. `freenet update` is invoked from
    // systemd's `ExecStopPost` on every non-0/43 exit, and that phase gets its
    // own `TimeoutStopSec=45` timer (on an exit 42 the node's drain has already
    // happened, before the process exited). The probe shares it with the asset
    // list, the cache re-check and the install itself; since #5790 the archives
    // normally come from the node's staged download, but when that failed they
    // are still fetched here. A 40s probe would leave ~5s for all of it, moving
    // the SIGKILL from mid-PROBE (harmless) to mid-INSTALL (the brick-adjacent
    // window #3934/#4073 exist to protect). The sibling 10s timeout in `update.rs` was
    // chosen against this same number, back when the probe was one request;
    // nothing re-derived it at 4x.
    //
    // The deadline is therefore the SAME 10s the single request used to get, with
    // hops sharing it rather than each getting their own. The follow must not
    // expand this function's stop-phase footprint at all. A rename hop is cheap
    // (GitHub's 302 is `content-length: 0`), so the realistic case fits easily; a
    // chain too slow to fit fails to `Unusable`, which backs off and retries, and
    // is not a brick.
    probe_release_tag_within(url, PROBE_CHAIN_TIMEOUT).await
}

/// [`probe_release_tag_at`] with an explicit chain deadline.
///
/// The deadline is a parameter purely so a test can drive it at millisecond
/// scale: verifying it with the production 10s value would need a test that
/// actually takes 10s, and a bound nobody has watched fire is not known to work.
async fn probe_release_tag_within(url: &str, chain_timeout: Duration) -> Result<ProbeResult> {
    match tokio::time::timeout(chain_timeout, probe_release_tag_chain(url)).await {
        Ok(result) => result,
        Err(_elapsed) => Ok(ProbeResult::Aborted {
            reason: format!(
                "probe exceeded its {}ms chain deadline",
                chain_timeout.as_millis()
            ),
        }),
    }
}

/// Wall-clock bound on an entire probe, including every followed redirect.
///
/// Deliberately equal to the per-request timeout below: the redirect-follow must
/// not widen the worst case that `ExecStopPost`'s `TimeoutStopSec=45` budget was
/// sized against. See [`probe_release_tag_at`].
const PROBE_CHAIN_TIMEOUT: Duration = Duration::from_secs(10);

/// Per-request timeout inside a probe. A named constant so the test asserting
/// "the chain costs no more than one request" actually READS it — comparing
/// against a duplicated literal, as an earlier version did, means the invariant
/// can be falsified without failing the test that names it.
const PROBE_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Context for a failed update HTTP send, attaching the OS trust store summary
/// only when it explains the failure (see `OsTrustSummary::explaining`).
pub(crate) fn send_error_with_os_trust(
    error: reqwest::Error,
    os_trust: &freenet::util::os_trust::OsTrustSummary,
    context: &str,
) -> anyhow::Error {
    let message = match os_trust.explaining(&error) {
        Some(summary) => format!("{context} ({summary})"),
        None => context.to_string(),
    };
    anyhow::Error::new(error).context(message)
}

/// Whether `host` is an allowed GitHub release or release-asset CDN host.
pub(crate) fn is_allowed_github_release_host(host: &str) -> bool {
    let host = host.to_ascii_lowercase();
    host == "github.com"
        || host.ends_with(".github.com")
        || host.ends_with(".githubusercontent.com")
}

/// Pure decision helper for [`update_redirect_policy`], split out so every
/// redirect rule can be unit-tested directly without live DNS or 10-hop
/// network fixtures.
fn evaluate_update_redirect(
    previous: &[reqwest::Url],
    next: &reqwest::Url,
) -> std::result::Result<(), &'static str> {
    const MAX_REDIRECTS: usize = 10;
    if previous.len() >= MAX_REDIRECTS {
        return Err("too many redirects");
    }
    let Some(origin) = previous.first() else {
        return Ok(());
    };
    if origin.scheme() != "https" {
        return Ok(());
    }
    if next.scheme() != "https" {
        return Err("refusing HTTPS to non-HTTPS redirect");
    }
    if !next.username().is_empty() || next.password().is_some() {
        return Err("refusing redirect with embedded credentials");
    }
    let allowed = match (origin.host_str(), next.host_str()) {
        (Some(orig), Some(dst)) if is_allowed_github_release_host(orig) => {
            is_allowed_github_release_host(dst)
        }
        (Some(orig), Some(dst)) => {
            orig == dst && origin.port_or_known_default() == next.port_or_known_default()
        }
        _ => false,
    };
    if allowed {
        Ok(())
    } else {
        Err("refusing redirect outside allowed HTTPS hosts")
    }
}

/// Redirect policy for update and pre-staging HTTP clients.
///
/// Prevents an OS-trusted intercepting proxy or captive portal from downgrading
/// an `https://` request to plaintext `http://` or redirecting the updater onto
/// loopback, LAN, or arbitrary hosts. Plain `http://` origins (used only by
/// local `httptest` unit tests) remain bounded to 10 hops.
pub(crate) fn update_redirect_policy() -> reqwest::redirect::Policy {
    reqwest::redirect::Policy::custom(|attempt| {
        match evaluate_update_redirect(attempt.previous(), attempt.url()) {
            Ok(()) => attempt.follow(),
            Err(reason) => attempt.error(reason),
        }
    })
}

async fn probe_release_tag_chain(url: &str) -> Result<ProbeResult> {
    let (builder, os_trust) = freenet::util::os_trust::add_os_root_certificates(
        reqwest::Client::builder()
            .user_agent(GITHUB_USER_AGENT)
            // We want the `Location` header, not the page it points at: following
            // blindly would download the whole HTML release page for a value already
            // in the header. Hops are instead followed SELECTIVELY below, only when
            // a redirect does not carry a tag.
            .redirect(reqwest::redirect::Policy::none())
            .timeout(PROBE_REQUEST_TIMEOUT),
    );
    let client = builder.build()?;

    let mut current = url.to_string();

    for _ in 0..=MAX_PROBE_REDIRECTS {
        let response = client.get(&current).send().await.map_err(|error| {
            send_error_with_os_trust(error, &os_trust, "Failed to query GitHub releases")
        })?;
        let status = response.status();
        let header = |name: &str| {
            response
                .headers()
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned)
        };
        let location = header("location");
        // Resolve (and origin-check) the Location ONCE, and use the result both
        // as the tag source and as the follow target.
        //
        // Doing it before classification is what closes the second half of the
        // gap: `parse_tag_from_release_location` only looks for a
        // `/releases/tag/` segment, so an off-origin Location carrying a
        // plausible-looking tag would otherwise be believed as a version without
        // any request being made to it. A version we accept drives exit-42, so it
        // should come from the host we were pointed at, not from wherever a
        // response says.
        let resolved = location
            .as_deref()
            .and_then(|loc| resolve_redirect_target(&current, loc));

        match classify_probe_response(status, resolved.as_deref()) {
            ProbeOutcome::Tag(tag) => return Ok(ProbeResult::Tag(tag)),
            ProbeOutcome::RateLimited => {
                return Ok(ProbeResult::RateLimited {
                    retry_after: parse_retry_after(header),
                });
            }
            ProbeOutcome::Unusable => {
                // A redirect whose Location carries NO tag is the repository
                // RENAME case — and it is not hypothetical for this project:
                // `github.com/freenet/locutus/releases/latest` still answers 301
                // to `.../freenet-core/releases/latest` today. Refusing to follow
                // it would mean that the day this repo is renamed or transferred,
                // detection dies on every deployed node at once, and the only
                // mechanism that could ship the fix is the one that broke.
                //
                // The REST endpoint this replaced survived a rename for free,
                // because reqwest follows redirects by default; `Policy::none()`
                // is what took that away, so it has to be given back — bounded,
                // so a redirect loop cannot hang the probe.
                match resolved {
                    Some(next) if status.is_redirection() => {
                        tracing::debug!(from = %current, to = %next, "following release redirect");
                        current = next;
                    }
                    _ => {
                        return Ok(ProbeResult::Unusable {
                            status: status.as_u16(),
                            location,
                        });
                    }
                }
            }
        }
    }

    Ok(ProbeResult::Aborted {
        reason: format!("redirect limit ({MAX_PROBE_REDIRECTS}) exceeded"),
    })
}

/// Hops followed when a redirect carries no release tag (the rename case in
/// [`probe_release_tag_at`]). Small: GitHub needs one for a rename, and an
/// unbounded chain is a hang.
const MAX_PROBE_REDIRECTS: usize = 3;

/// Resolve a `Location` against the URL it came from, so relative headers work.
///
/// Refuses anything that leaves the **origin** — scheme, host and port must all
/// match the URL the redirect came from. Two things this stops:
///
/// * **A downgrade to plaintext.** Permitting `http` would let a redirect move
///   the probe onto a channel a network attacker can actually rewrite — which is
///   the difference between "needs to compromise GitHub" and "needs to be on the
///   path". The initial URL is `https`, so there is never a legitimate reason to
///   leave it.
/// * **A redirect off to an arbitrary host.** This runs unattended in a
///   supervised service, so a `Location` we follow anywhere is a request the
///   operator never asked for, pointed wherever the response says.
///
/// **Same-origin IS an `https` + `github.com` allow-list in production** — that
/// is the security argument, not merely a convenience. There is exactly one
/// production caller, and it passes the [`GITHUB_LATEST_REDIRECT_URL`] constant;
/// every other caller is a test. So the rule delivers precisely the guarantee a
/// hard-coded allow-list would, while letting the local test server exercise the
/// real follow path instead of forcing a `#[cfg(test)]` special case into
/// production code. Do NOT "tighten" this into a literal `github.com` check: it
/// would gain nothing and would silently stop the follow tests from testing the
/// follow.
///
/// **The path is deliberately NOT constrained.** A redirect to
/// `https://github.com/other/repo/releases/tag/v1.2.3` resolves, and a unit test
/// asserts it. That is required by the case this exists for — a repository
/// rename moves the path — and it adds no exposure under the threat model above:
/// anyone able to control a GitHub response could serve the tag directly rather
/// than redirect to it.
///
/// Defence in depth, not a fix for a live hole: reaching this requires control of
/// a TLS-protected GitHub response, and even then a bogus tag only yields a
/// version string whose assets are fetched from GitHub and checksum/signature
/// verified. Cheap enough to be worth having anyway.
fn resolve_redirect_target(current: &str, location: &str) -> Option<String> {
    let base = reqwest::Url::parse(current).ok()?;
    let next = base.join(location).ok()?;
    let same_origin = next.scheme() == base.scheme()
        && next.host_str() == base.host_str()
        && next.port_or_known_default() == base.port_or_known_default();

    if !matches!(next.scheme(), "http" | "https") || !same_origin {
        // warn!, not debug!: if this ever fires in production it means either
        // GitHub changed its redirect topology — in which case detection is dying
        // fleet-wide — or something is tampering with the response. Neither is
        // something an operator should have to enable debug logging to discover.
        // Same reasoning that raised the rate-limit path to warn! above.
        tracing::warn!(
            from = %current,
            to = %next,
            "refusing to follow a release redirect that leaves the origin"
        );
        return None;
    }
    Some(next.into())
}

/// What a release-probe response means.
#[derive(Debug, PartialEq)]
pub(crate) enum ProbeOutcome {
    /// A usable release tag (leading `v` already stripped).
    Tag(String),
    /// GitHub is rate-limiting us; the caller records the cooldown.
    RateLimited,
    /// Anything else — no usable tag. Deliberately NOT a version, so a captive
    /// portal, proxy interstitial, or an unexpected GitHub response can never be
    /// mistaken for a release and trigger a pointless exit-42 update cycle.
    Unusable,
}

/// Classify a `releases/latest` probe response from its status and `Location`.
///
/// Pure, so the whole decision is unit-testable without a network round trip —
/// the status/redirect handling is the part most likely to break silently if
/// GitHub's response shape ever shifts.
///
/// The tag is read from `Location` for ANY non-rate-limited status that supplies
/// a parseable one, rather than only for `302`. GitHub sends `302` today, but
/// `301`/`303`/`307`/`308` are all legitimate redirect responses and all carry
/// the same header; pinning to one code would turn a harmless server-side change
/// into a fleet-wide update outage.
pub(crate) fn classify_probe_response(
    status: reqwest::StatusCode,
    location: Option<&str>,
) -> ProbeOutcome {
    if is_rate_limited_status(status) {
        return ProbeOutcome::RateLimited;
    }
    // A tag is believed only from a redirect or a success. An error response
    // that happens to carry a `/releases/tag/` Location is not a release
    // announcement, and treating it as one would let a broken or hostile
    // intermediary hand us a version.
    if !(status.is_redirection() || status.is_success()) {
        return ProbeOutcome::Unusable;
    }
    match location.and_then(parse_tag_from_release_location) {
        Some(tag) => ProbeOutcome::Tag(tag),
        None => ProbeOutcome::Unusable,
    }
}

/// Fetch the latest version string for the node's own detection path.
async fn get_latest_version() -> Result<String> {
    // Local aggregate-load bound (#4073), kept as defence in depth on top of the
    // #5102 endpoint switch: refuse to hit GitHub when this node's token bucket
    // is empty. This is the in-node choke point (the node's startup check, the
    // #4589 re-poll, and the peer-signal loop all reach GitHub through here); the
    // supervisor-side `freenet update` is bounded by its own bucket at
    // `get_latest_release`. A denied poll returns Err so the caller
    // (`check_if_update_available`) treats it as `RateLimited` and retries later
    // — the node keeps running, it just does not poll GitHub this tick.
    // Cooldown FIRST, token second. The reverse order wastes a token on every
    // 60s tick of a cooldown we were never going to act on: the
    // GithubRateLimitedError arm deliberately records no check time and grows no
    // backoff, so the loop re-enters every tick, drains the 8-token bucket in
    // ~8 minutes, and then keeps detection throttled for ~10 more minutes per
    // token after GitHub would already have accepted a free request.
    if let Some(remaining) = github_cooldown_remaining() {
        return Err(GithubRateLimitedError {
            retry_after: Some(remaining),
        }
        .into());
    }

    if !try_consume_node_poll() {
        return Err(RateLimitedError.into());
    }

    // Never bypasses the cooldown: this is the automated path, and the whole
    // point of the cooldown is to keep it quiet while the IP is limited. (The
    // check above already returned; the flag covers the re-check inside.)
    //
    // Normalise HERE, at the producer, not at the call sites. This function is
    // the node's DETECTION path (see the rustdoc above): every consumer of it
    // wants a comparable version, never a string that addresses the release.
    // `fetch_latest_release_tag` returns the tag VERBATIM (`v0.2.121`) since
    // #5104, which is correct for the INSTALLER — `update.rs` builds asset URLs
    // from it — but every consumer on this path either parses it as semver or
    // compares it against a stored version, and both reject the leading `v`.
    //
    // #5104 stripped at one consumer (`update.rs:389`) and left this path raw,
    // which silently broke auto-update fleet-wide for v0.2.120 and v0.2.121:
    // `semver::Version::parse("v0.2.121")` fails, the update is dropped with a
    // `warn!`, and nothing else notices. Stripping per-call-site would fix the
    // parses and leave the #4073 gates below (`is_version_pinned_bad`,
    // `is_version_install_gated`) comparing a `v`-prefixed string against the
    // stripped values their writers store — silently disabling the
    // crash-loop-rollback pin. One normalisation at the boundary fixes both.
    let tag = fetch_latest_release_tag(false).await?;
    Ok(version_from_tag(&tag).to_string())
}

/// Get the state directory for update tracking files.
///
/// `pub(crate)` so the crash-loop auto-rollback module (`commands::rollback`)
/// persists its probation / known-bad markers in the SAME directory as the
/// auto-update failure counter and backoff state, ensuring both the node and
/// the supervisor-invoked `freenet update` agree on a single state location.
///
/// Normally `$HOME/.local/state/freenet`. When that directory cannot be
/// created or written — a system service user whose home is `/var/empty` (the
/// NixOS default for a user declared without `home`), a home that does not
/// exist, or a state directory left owned by another user — it falls back to
/// the first entry of systemd's `$STATE_DIRECTORY`. Without the fallback every
/// write here fails, so the crash-probation marker, the known-good rollback
/// snapshot and the known-bad pin are never persisted and #4073 crash-loop
/// rollback is silently OFF on that peer.
///
/// Home stays first on purpose: an install whose home is usable keeps its
/// existing state exactly where it was, so nothing has to migrate, and the
/// fallback only ever applies where no state could have been saved before.
/// `nix/freenet-node.sh` already consults `$STATE_DIRECTORY` for the known-bad
/// pin.
///
/// Resolved ONCE per process and cached. Every reader and writer of this
/// state must agree on one directory; re-probing on each call would let a
/// process whose home changed writability mid-run (a late network mount, a
/// remount) split its failure counter, probation marker and pins across two
/// places. The node and the supervisor-invoked `freenet update` run in the
/// same unit, as the same user, with the same environment, so they resolve the
/// same directory as long as HOME's usability does not change between their
/// starts. A `freenet update` run by hand OUTSIDE that unit has no
/// `$STATE_DIRECTORY`; docs/nix.md says how to run one inside it.
///
/// Resolving is not read-only: it creates the chosen directory.
///
/// A home state directory that already holds state and then becomes
/// unwritable is abandoned for `$STATE_DIRECTORY` without copying that state
/// (a known-bad pin, an in-flight probation marker). Staying on it would fail
/// every write, which is rollback off for good; switching loses that stale
/// state once and has working rollback from the next update on.
pub(crate) fn state_dir() -> Option<PathBuf> {
    #[cfg(test)]
    if let Some(dir) = TEST_STATE_DIR.with(|dir| dir.borrow().clone()) {
        return Some(dir);
    }
    static RESOLVED: std::sync::OnceLock<Option<PathBuf>> = std::sync::OnceLock::new();
    RESOLVED
        .get_or_init(|| {
            resolve_state_dir(
                dirs::home_dir(),
                std::env::var_os("STATE_DIRECTORY").as_deref(),
            )
        })
        .clone()
}

#[cfg(test)]
thread_local! {
    /// The state directory [`state_dir`] returns on this test thread, set by
    /// [`TestStateDir`]. Per thread, so a test that drives the wrappers over
    /// the shared state directory never touches the developer's real one, nor
    /// another test's.
    static TEST_STATE_DIR: std::cell::RefCell<Option<PathBuf>> =
        const { std::cell::RefCell::new(None) };
}

/// Points [`state_dir`] at a fresh temporary directory on this thread until
/// dropped. Async tests that use it must run on the test's own thread (the
/// default current-thread `#[tokio::test]` runtime).
#[cfg(test)]
pub(crate) struct TestStateDir(tempfile::TempDir);

#[cfg(test)]
impl TestStateDir {
    pub(crate) fn new() -> Self {
        let tmp = tempfile::tempdir().expect("temporary state directory");
        TEST_STATE_DIR.with(|dir| *dir.borrow_mut() = Some(tmp.path().to_path_buf()));
        Self(tmp)
    }

    pub(crate) fn path(&self) -> &std::path::Path {
        self.0.path()
    }

    /// Points [`state_dir`] at `dir` on this thread with no guard to undo
    /// it: for a re-executed test binary whose test ends the process.
    pub(crate) fn point_this_thread_at(dir: PathBuf) {
        TEST_STATE_DIR.with(|d| *d.borrow_mut() = Some(dir));
    }
}

#[cfg(test)]
impl Drop for TestStateDir {
    fn drop(&mut self) {
        TEST_STATE_DIR.with(|dir| *dir.borrow_mut() = None);
    }
}

/// Testable core of [`state_dir`]: `home` is the user's home directory and
/// `systemd_state` the raw value of `$STATE_DIRECTORY`, which systemd passes
/// as a colon-separated list when a unit names several.
///
/// If neither candidate is usable the home path is returned anyway, preserving
/// the historical result (and its failure) rather than inventing a third
/// location.
fn resolve_state_dir(
    home: Option<PathBuf>,
    systemd_state: Option<&std::ffi::OsStr>,
) -> Option<PathBuf> {
    let home_state = home.as_ref().map(|h| h.join(".local/state/freenet"));
    for dir in state_dir_candidates(home, systemd_state) {
        if is_usable_state_dir(&dir) {
            return Some(dir);
        }
    }
    home_state
}

/// The directories [`resolve_state_dir`] tries, in order: the home state
/// directory, then the first absolute entry of `$STATE_DIRECTORY`. The only
/// place the list is built, so `freenet update`'s root-ownership check
/// (`update::root_state_dir_refusal`) examines exactly what would be used.
pub(crate) fn state_dir_candidates(
    home: Option<PathBuf>,
    systemd_state: Option<&std::ffi::OsStr>,
) -> Vec<PathBuf> {
    let mut candidates = Vec::new();
    if let Some(h) = home {
        candidates.push(h.join(".local/state/freenet"));
    }
    if let Some(first) = systemd_state
        .and_then(|v| std::env::split_paths(v).next())
        // systemd always passes absolute paths; a relative one would resolve
        // against whatever the working directory happens to be.
        .filter(|first| first.is_absolute())
    {
        candidates.push(first);
    }
    candidates
}

/// Whether `dir` exists (creating it if needed) and this process may create
/// files in it. `create_dir_all` alone is not enough: it succeeds on an
/// existing directory whatever its permissions, so a state directory left
/// owned by root would be selected and every write into it would fail.
/// `access(2)` answers the permission and read-only-mount questions without
/// creating anything, so a full disk cannot misclassify a directory that
/// already holds state.
fn is_usable_state_dir(dir: &std::path::Path) -> bool {
    if fs::create_dir_all(dir).is_err() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        let Ok(c_path) = std::ffi::CString::new(dir.as_os_str().as_bytes()) else {
            return false;
        };
        // SAFETY: `c_path` is a valid NUL-terminated string that outlives the
        // call, and `access` only reads it.
        unsafe { libc::access(c_path.as_ptr(), libc::W_OK | libc::X_OK) == 0 }
    }
    #[cfg(not(unix))]
    {
        true
    }
}

/// Marker whose mtime is the last update check.
pub(crate) const LAST_UPDATE_CHECK_FILE: &str = "last_update_check";
/// The current check backoff, in seconds.
pub(crate) const UPDATE_BACKOFF_FILE: &str = "update_backoff_secs";

/// Get the last time we checked for updates.
fn get_last_check_time() -> Option<SystemTime> {
    let marker = state_dir()?.join(LAST_UPDATE_CHECK_FILE);
    fs::metadata(&marker).ok()?.modified().ok()
}

/// Record that we just checked for updates.
fn record_check_time() {
    if let Some(dir) = state_dir() {
        let _mkdir = fs::create_dir_all(&dir);
        let _write = super::rollback::atomic_write_record(&dir.join(LAST_UPDATE_CHECK_FILE), b"");
    }
}

/// Get the current backoff interval from file, defaulting to INITIAL_BACKOFF.
fn get_current_backoff() -> Duration {
    let path = state_dir().map(|d| d.join(UPDATE_BACKOFF_FILE));
    path.and_then(|p| fs::read_to_string(p).ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map(Duration::from_secs)
        .unwrap_or(INITIAL_BACKOFF)
}

/// Increase the backoff interval (double it, up to MAX_BACKOFF).
fn increase_backoff() {
    if let Some(dir) = state_dir() {
        let _mkdir = fs::create_dir_all(&dir);
        let current = get_current_backoff();
        let new_backoff = std::cmp::min(current * 2, MAX_BACKOFF);
        let _write = super::rollback::atomic_write_record(
            &dir.join(UPDATE_BACKOFF_FILE),
            new_backoff.as_secs().to_string().as_bytes(),
        );
    }
}

/// Reset backoff to initial value (called when update is found).
pub fn reset_backoff() {
    if let Some(dir) = state_dir() {
        let _rm = fs::remove_file(dir.join("update_backoff_secs"));
    }
}

/// Check if enough time has passed since the last update check.
fn should_check_for_update(backoff: Duration) -> bool {
    get_last_check_time()
        .and_then(|last| last.elapsed().ok())
        .is_none_or(|elapsed| elapsed > backoff)
}

/// Get the number of consecutive update failures.
pub(crate) fn get_update_failure_count() -> u32 {
    state_dir()
        .map(|d| get_update_failure_count_at(&d))
        .unwrap_or(0)
}

/// Testable variant of [`get_update_failure_count`] that reads from an explicit
/// directory.
///
/// * Missing file → `0` (legitimate "no failures yet").
/// * Present but unparseable, OR unreadable for any reason other than being
///   absent → `MAX_UPDATE_FAILURES` (defensive: a truncated, corrupted or
///   unreadable counter must not READ as zero, because that would silently
///   reset the #3934 lockout on the strength of damage to the file).
///
/// Note the asymmetry with [`next_failure_count`], which is deliberate and was
/// easy to mistake for an inconsistency, so it is written down here too: this
/// function makes an unparseable counter read as fully-failed, while recording
/// the next failure REWRITES an unparseable counter as `1` rather than as
/// `MAX + 1`.
///
/// Both directions are the safe one for their own side:
///
/// * Reading MAX keeps the gate shut while the file is damaged, and heals by
///   itself because the gate re-reads every time.
/// * Writing `1` bounds the damage. The counter used to be written in place
///   (`fs::write`, not atomic), so a power cut during an older binary's
///   record could leave a truncated, hence unparseable, counter, and a manual
///   edit can still produce one. Persisting `MAX + 1` for that would turn one
///   ill-timed crash into a PERMANENT auto-update lockout needing manual file
///   deletion, which is the failure this whole subsystem exists to avoid.
///   Rewriting it as `1` costs at most two extra attempts before the gate
///   closes again.
///
/// This is not an amplification vector, which is the objection it invites. To
/// reach the rewrite at all something must record a failure, and that requires
/// an update attempt; while the counter is unparseable the gate is shut, so no
/// automatic attempt happens. And a process that can choose the file's contents
/// does not need any of this — it writes `0`. Corruption alone only ever shuts
/// the gate.
pub(crate) fn get_update_failure_count_at(dir: &std::path::Path) -> u32 {
    match fs::read_to_string(dir.join(UPDATE_FAILURES_FILE)) {
        Ok(s) => s.trim().parse().unwrap_or(MAX_UPDATE_FAILURES),
        // Genuinely absent: no failures yet.
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
        // Present but unreadable (EACCES, EIO, a directory in its place) is the
        // same situation as unparseable, and gets the same defensive answer.
        // Reading it as zero would silently RESET the lockout — a fail-OPEN on
        // the mechanism that bounds the #3934 restart loop, and an easier way to
        // defeat it than the partial-overwrite this function's doc already
        // guards against.
        //
        // Note this is NOT the read-only/full state dir case: EROFS and ENOSPC
        // break writes, while reads still succeed or report NotFound, which is
        // handled above. The states that land here are anomalous ones — a
        // chmod'd or wrong-owner file, a directory in its place, a failing mount
        // — and treating them as fully-failed is self-healing, because the gate
        // re-reads every time and recovers the moment the file is readable again.
        //
        // `read_github_poll_bucket_at` in this file makes the same distinction
        // for the same reason.
        Err(_) => MAX_UPDATE_FAILURES,
    }
}

/// Longest version string or hold reason sent in [`update_state_summary_at`].
/// The values are written by this binary, but the files are on the node's
/// disk, so the telemetry event bounds them anyway.
const SUMMARY_TEXT_MAX_CHARS: usize = 120;

/// This node's auto-update state for the `auto_update_state` telemetry event
/// (#5975): why a node stays on an old release is otherwise visible only in a
/// `freenet service report` its operator chose to upload.
///
/// Read from the files in `dir` that the updater keeps, at `now`:
/// - `update_failures`: the install-failure lockout counter
///   ([`get_update_failure_count_at`]; the version-mismatch loop stops at
///   `MAX_UPDATE_FAILURES`), and `update_lockout` whether it has;
/// - the per-release cooldown (`update_cooldown.json`): the release, its
///   consecutive fetch failures, the seconds left before the next attempt, and
///   the last hold reason (text this binary writes, never an error message:
///   `last_error` can name local paths and is left out);
/// - `download_budget_spent`: today's download budget is used up, and
///   `download_budget_blocks`: that it also blocks the next fetch (no staged
///   archive to install instead);
/// - the install-failure record (`install_failures.json`) and whether it gates
///   that release.
///
/// `disabled` is the binary's own decision, passed in: an operator opt-out or
/// a dirty build.
pub(crate) fn update_state_summary_at(
    dir: &std::path::Path,
    now: SystemTime,
    disabled: bool,
) -> serde_json::Value {
    use super::rollback::{
        DOWNLOAD_BYTES_PER_DAY, download_bytes_at, read_install_failures_at,
        read_update_cooldown_at,
    };
    let bounded = |text: &str| {
        text.chars()
            .take(SUMMARY_TEXT_MAX_CHARS)
            .collect::<String>()
    };
    let now_secs = now
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let failures = get_update_failure_count_at(dir);
    let cooldown = read_update_cooldown_at(dir);
    let install = read_install_failures_at(dir);
    serde_json::json!({
        "disabled": disabled,
        "update_failures": failures,
        "update_lockout": failures >= MAX_UPDATE_FAILURES,
        "cooldown_version": cooldown.as_ref().map(|c| bounded(&c.version)),
        "cooldown_failures": cooldown.as_ref().map_or(0, |c| c.failures),
        "cooldown_remaining_secs": cooldown
            .as_ref()
            .map_or(0, |c| c.retry_at_unix.saturating_sub(now_secs)),
        "hold_reason": cooldown.as_ref().and_then(|c| c.hold_reason.as_deref().map(bounded)),
        "download_budget_spent": download_bytes_at(dir, now) >= DOWNLOAD_BYTES_PER_DAY,
        "download_budget_blocks": super::update::download_budget_blocks_at(dir, now),
        "install_failures_version": install.as_ref().map(|i| bounded(&i.version)),
        "install_failures": install.as_ref().map_or(0, |i| i.count),
        "install_gated": install.as_ref().is_some_and(|i| {
            super::rollback::is_version_install_gated_at_time(dir, &i.version, now_secs)
        }),
    })
}

/// Record an update failure. Called by the update command when the install
/// step fails (see `commands::update`). After `MAX_UPDATE_FAILURES`
/// consecutive failures, [`should_attempt_update`] returns false and the
/// version-mismatch update loop is disabled until a successful install
/// clears the counter — this is what prevents the exit-42 restart loop
/// reported in #3934 when `replace_binary` fails persistently (e.g. AV
/// locks, read-only install dir).
pub fn record_update_failure() {
    if let Some(dir) = state_dir() {
        record_update_failure_at(&dir);
    }
}

/// Testable variant of [`record_update_failure`] that writes into an
/// explicit directory. Missing directories are created on demand.
/// What to persist after an install failure, given the raw read of the existing
/// counter — or `None` to write nothing at all.
///
/// Split out from [`record_update_failure_at`] so the decision is testable
/// without contriving a filesystem that reads one way and writes another.
///
/// The subtle case is the unreadable one. [`get_update_failure_count_at`]
/// deliberately reports an unreadable counter as [`MAX_UPDATE_FAILURES`] so the
/// GATE stays closed while the file cannot be read — that is transient and
/// self-healing, because the gate re-reads every time. Feeding that defensive
/// answer back into the file would be neither: it would bake `MAX + 1` into
/// disk and lock the node out of auto-update PERMANENTLY on one transient read
/// error (a flaky network mount, an EIO). That is a worse failure than the
/// fail-open it replaced, so an unreadable counter writes nothing.
///
/// The unparseable-but-readable case is different and is answered differently:
/// it restarts the count at `1`. See [`get_update_failure_count_at`] for why
/// the two functions disagree about the same damaged file on purpose.
fn next_failure_count(existing: std::io::Result<String>) -> Option<u32> {
    match existing {
        Ok(s) => Some(s.trim().parse::<u32>().unwrap_or(0).saturating_add(1)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Some(1),
        Err(_) => None,
    }
}

pub(crate) fn record_update_failure_at(dir: &std::path::Path) {
    let _mkdir = fs::create_dir_all(dir);
    let path = dir.join(UPDATE_FAILURES_FILE);
    if let Some(count) = next_failure_count(fs::read_to_string(&path)) {
        let raw = count.to_string();
        // Replaced through a temporary and a rename, so a read-only or
        // foreign-owned counter in a writable directory still counts (#5763).
        // If that fails, the in-place write is still tried: it is all that
        // was tried before, so this never records less than it used to.
        //
        // There is no in-place fallback: `fs::write` follows a symlink, and
        // the exclusive temporary is the only write that cannot be steered.
        // A directory the temporary cannot be created in does not record.
        let recorded = super::rollback::atomic_write_record(&path, raw.as_bytes()).is_ok();
        if !recorded {
            tracing::warn!(
                path = %path.display(),
                "Could not record the update failure count: the lockout cannot \
                 engage until the counter file is writable"
            );
        }
    }
}

/// Clear the update failure count. Called from the update command after a
/// successful binary install so the counter resets automatically once the
/// underlying problem is resolved (and so manual `freenet update` recovers
/// from a locked-out auto-update state).
pub fn clear_update_failures() {
    if let Some(dir) = state_dir() {
        clear_update_failures_at(&dir);
    }
}

/// Testable variant of [`clear_update_failures`] that operates on an
/// explicit directory.
pub(crate) fn clear_update_failures_at(dir: &std::path::Path) {
    let _rm = fs::remove_file(dir.join(UPDATE_FAILURES_FILE));
    let _rm = fs::remove_file(dir.join(LOCKOUT_RETRY_FILE));
}

// ── Persistent GitHub-poll rate limit (token buckets) ──────────────────────
//
// Issue #4073 aggregate-load bounding: every GitHub release poll is gated by an
// on-disk token bucket so that no combination of restarts, peer signals, or
// repeated failed installs can make one node hammer the GitHub REST API. The
// buckets are persisted in `state_dir()` (not in memory) precisely so the fresh,
// short-lived `freenet update` process honours the limit across restarts: an
// in-memory limiter would reset to full on every relaunch and not bound a
// restart loop at all.
//
// There are TWO independent buckets, one per fetch path:
//   * the NODE bucket gates the in-process `get_latest_version` (startup check,
//     #4589 re-poll, peer-signal loop);
//   * the INSTALL bucket gates the supervisor-invoked `get_latest_release`
//     (`freenet update`).
//
// They are SEPARATE on purpose. The node always runs before the supervisor's
// `freenet update` in a restart cycle (it detects, exits 42, THEN the installer
// runs), so a single shared bucket would let the node win every token race and
// starve the installer — a low/refilling shared bucket could leave a legitimate
// update unable to actually fetch+install while the node keeps spending the lone
// refill token to re-confirm it. Two buckets bound each path independently and
// remove that ordering bias.
//
// Capacity / refill are tuned so NORMAL operation never trips a limit while a
// runaway loop is firmly capped:
//   * Normal load is tiny: ~1 boot poll + the staggered re-poll (a few times a
//     day) + the occasional real install — far below capacity, and each consumed
//     token refills within ~10 min.
//   * A runaway loop is bounded to ~1 token per [`GITHUB_POLL_REFILL_SECS`] once
//     the initial capacity drains, i.e. ~6 GitHub calls/hour/node PER PATH
//     regardless of restart rate, except across a backwards clock step of more
//     than [`GITHUB_POLL_REFILL_SECS`] (600 s): a stamp further ahead than that
//     is dropped and the bucket starts full (#5974), see
//     `try_consume_github_poll_at`. (The per-target-version install-failure gate
//     normally stops the failed-install loop well before then.)

/// Maximum number of GitHub release polls (per path) in a burst before the
/// refill rate takes over. Comfortably above a real detect→install burst and any
/// normal daily activity, yet far below any rate that would matter to GitHub.
pub(crate) const GITHUB_POLL_BUCKET_CAPACITY: f64 = 8.0;

/// Refill interval: one token returns every ~10 minutes, so the sustained poll
/// rate of any loop is capped at ~6 GitHub REST calls/hour/node per path.
pub(crate) const GITHUB_POLL_REFILL_SECS: f64 = 600.0;

/// On-disk bucket file for the in-process node poll path (`get_latest_version`).
pub(crate) const NODE_POLL_BUCKET_FILE: &str = "github_poll_bucket_node";

/// On-disk bucket file for the supervisor-side installer (`get_latest_release`).
/// Independent from the node bucket so the node cannot starve the installer.
pub(crate) const INSTALL_POLL_BUCKET_FILE: &str = "github_poll_bucket_install";

/// Token-bucket state persisted across processes.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct GithubPollBucket {
    pub tokens: f64,
    pub updated_unix: u64,
}

/// How an on-disk bucket read resolved. Distinguishes a legitimately-absent
/// bucket (first boot) from a corrupt/torn one so they can be handled
/// differently: missing initialises to a full bucket (so the first real poll is
/// never blocked), whereas corrupt is treated conservatively (deny) so a torn
/// write cannot be used to reset the limiter to full.
#[derive(Debug, Clone, Copy, PartialEq)]
enum BucketRead {
    Missing,
    Corrupt,
    Present(GithubPollBucket),
}

/// Seconds since the Unix epoch (wall clock). The bucket only needs elapsed
/// real time between polls; tests inject `now_unix` directly into the pure
/// helpers below rather than relying on this.
fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Pure token-bucket step. Refills `prev` for the elapsed time, then attempts to
/// spend one token. `prev == None` means "no prior state" and starts from a full
/// bucket so a fresh node's first poll is always allowed. Returns the new state
/// and whether a token was spent (the poll is allowed).
fn github_poll_bucket_step(
    prev: Option<GithubPollBucket>,
    now_unix: u64,
    capacity: f64,
    refill_secs: f64,
) -> (GithubPollBucket, bool) {
    // The stored timestamp must never move BACKWARDS. On a backwards clock
    // (suspend/resume, NTP step) `saturating_sub` already prevents a negative
    // refill THIS step — but if we then persisted the earlier `now_unix`, a later
    // forward step back to the original time would measure elapsed from the
    // rewound timestamp and grant refill credit for time that already elapsed
    // before the rewind. Anchoring on `max(now, prev)` makes the bucket measure
    // elapsed only from the highest timestamp ever seen, so a clock that dips and
    // recovers yields zero net credit. That holds only for a dip of up to 600 s:
    // `try_consume_github_poll_at` drops a stamp more than 600 s ahead of `now`
    // before this step runs (#5974), so a clock more than 600 s behind the
    // stored stamp (including a reboot that comes up that far behind) gets a
    // fresh full bucket. So the bound "at most capacity at the step plus
    // capacity on return" holds per backward step of more than 600 s; a clock
    // that oscillates repeatedly gets a fresh bucket on each backward step.
    let stored_unix = match prev {
        Some(s) => now_unix.max(s.updated_unix),
        None => now_unix,
    };
    let mut tokens = match prev {
        Some(s) => {
            let elapsed = now_unix.saturating_sub(s.updated_unix) as f64;
            (s.tokens + elapsed / refill_secs).min(capacity)
        }
        None => capacity,
    };
    let allowed = tokens >= 1.0;
    if allowed {
        tokens -= 1.0;
    }
    (
        GithubPollBucket {
            tokens,
            updated_unix: stored_unix,
        },
        allowed,
    )
}

fn read_github_poll_bucket_at(dir: &std::path::Path, file: &str) -> BucketRead {
    match fs::read_to_string(dir.join(file)) {
        Ok(raw) => {
            let mut it = raw.split_whitespace();
            match (
                it.next().and_then(|t| t.parse::<f64>().ok()),
                it.next().and_then(|t| t.parse::<u64>().ok()),
            ) {
                // Reject non-finite / negative token counts as corrupt: a NaN
                // would make every comparison false and could be abused to
                // bypass the limiter.
                (Some(tokens), Some(updated_unix)) if tokens.is_finite() && tokens >= 0.0 => {
                    BucketRead::Present(GithubPollBucket {
                        tokens,
                        updated_unix,
                    })
                }
                _ => BucketRead::Corrupt,
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => BucketRead::Missing,
        // Any other read error (permissions, etc.) is treated as corrupt =>
        // deny, conservatively, rather than granting a free poll.
        Err(_) => BucketRead::Corrupt,
    }
}

fn write_github_poll_bucket_at(
    dir: &std::path::Path,
    file: &str,
    bucket: &GithubPollBucket,
) -> std::io::Result<()> {
    fs::create_dir_all(dir)?;
    // A unique temporary created exclusively, then renamed: `fs::write` on the
    // fixed name followed a symlink planted there, which a privileged writer
    // in a shared state directory must not.
    super::rollback::write_record_or_in_place(
        &dir.join(file),
        format!("{} {}", bucket.tokens, bucket.updated_unix).as_bytes(),
    )
    .map_err(std::io::Error::other)
}

/// Try to consume one token from the named on-disk bucket in `dir`.
/// Returns `true` if a poll is permitted (token spent), `false` if rate-limited.
pub(crate) fn try_consume_github_poll_at(dir: &std::path::Path, file: &str, now_unix: u64) -> bool {
    let prev = match read_github_poll_bucket_at(dir, file) {
        // A stamp more than one refill interval ahead is not a clock that is
        // a little off: refilling from it could take years (#5974). Treat it
        // as absent, which grants nothing deleting the file would not. The
        // cooldown and budget records apply the same idea, but with their own
        // thresholds (their caps), not this 600 s one.
        BucketRead::Present(s)
            if s.updated_unix > now_unix.saturating_add(GITHUB_POLL_REFILL_SECS as u64) =>
        {
            tracing::info!(
                file,
                stored_unix = s.updated_unix,
                now_unix,
                "GitHub-poll bucket is dated in the future; starting it afresh"
            );
            None
        }
        BucketRead::Present(s) => Some(s),
        BucketRead::Missing => None,
        BucketRead::Corrupt => {
            // Deny this poll, and (best-effort) rewrite an empty bucket dated now
            // so the limiter self-heals (a token trickles back after the refill
            // interval) without ever granting a free token from the corrupt
            // state. This makes a corrupt/torn bucket fail closed; if the rewrite
            // itself fails the next read stays corrupt and keeps denying.
            if write_github_poll_bucket_at(
                dir,
                file,
                &GithubPollBucket {
                    tokens: 0.0,
                    updated_unix: now_unix,
                },
            )
            .is_err()
            {
                tracing::debug!("Could not reset corrupt GitHub-poll bucket; staying denied");
            }
            return false;
        }
    };
    let (next, allowed) = github_poll_bucket_step(
        prev,
        now_unix,
        GITHUB_POLL_BUCKET_CAPACITY,
        GITHUB_POLL_REFILL_SECS,
    );
    // FAIL CLOSED: only allow the poll if we BOTH had a token AND persisted the
    // post-consume state. If the write fails (read-only / full state dir), a
    // missing bucket would otherwise read as full on every restart and grant an
    // unbounded burst — so a non-persistable consume must deny instead.
    let persisted = write_github_poll_bucket_at(dir, file, &next).is_ok();
    allowed && persisted
}

fn try_consume_poll_bucket(file: &str) -> bool {
    // Deny when the state directory cannot be resolved — with nowhere to persist
    // the bucket we cannot bound a loop, so denying is the safe choice (mirrors
    // [`should_attempt_update`]'s `unwrap_or(false)`).
    match state_dir() {
        Some(dir) => try_consume_github_poll_at(&dir, file, now_unix()),
        None => false,
    }
}

/// Try to consume one token from the NODE poll bucket (`get_latest_version`).
pub(crate) fn try_consume_node_poll() -> bool {
    try_consume_poll_bucket(NODE_POLL_BUCKET_FILE)
}

/// Spend a token from the node's bucket in `dir`. Staging spends one per
/// GitHub request round (#5799), so its traffic is bounded by the same
/// persisted bucket as detection, whatever the cooldown decides.
pub(crate) fn try_consume_node_poll_at(dir: &std::path::Path, now_unix: u64) -> bool {
    try_consume_github_poll_at(dir, NODE_POLL_BUCKET_FILE, now_unix)
}

/// Try to consume one token from the INSTALL poll bucket (`get_latest_release`).
/// Independent of the node bucket so the node can never starve the installer.
pub(crate) fn try_consume_install_poll() -> bool {
    try_consume_poll_bucket(INSTALL_POLL_BUCKET_FILE)
}

// ── Server-signalled GitHub cooldown (#5102) ───────────────────────────────
//
// The token buckets above bound what THIS node does. This cooldown records what
// GITHUB told us to do, and is deliberately **shared** by every poll path on the
// machine — unlike the two buckets, which are separate on purpose.
//
// The asymmetry is the point. The buckets are separate so the node cannot starve
// the installer of its own self-imposed allowance. But a `403`/`429` is not a
// property of a code path, it is a property of the IP: if GitHub is refusing the
// node's detection poll, it will equally refuse the installer's, and letting the
// installer knock anyway is exactly the behaviour that turns a one-hour primary
// limit into a longer secondary block. One file, honoured by both.

/// On-disk marker holding the Unix second before which no path may poll GitHub.
pub(crate) const GITHUB_COOLDOWN_FILE: &str = "github_ratelimit_cooldown";

/// Cooldown applied when GitHub rate-limits us without a usable `Retry-After` /
/// `x-ratelimit-reset` header. Short enough that a transient limit does not
/// noticeably delay updates, long enough to stop a restart loop from knocking.
const DEFAULT_GITHUB_COOLDOWN: Duration = Duration::from_secs(900);

/// Remaining cooldown at `now_unix`, if any. Pure over an explicit directory and
/// clock so the expiry arithmetic is unit-testable.
///
/// A stored instant further out than [`MAX_GITHUB_COOLDOWN`] is treated as
/// **corrupt and ignored**, not clamped.
///
/// The distinction is load-bearing and was originally got wrong, in a way two
/// independent reviewers caught only after it had shipped. Clamping the
/// *returned* value (`Some(remaining.min(MAX))`) leaves the *stored* deadline
/// untouched, so a far-future `until` reports "6 hours left" at every future
/// instant — forever. It never expires, nothing else rewrites the file, and the
/// automated path never bypasses it, so auto-update on that node is dead
/// permanently and silently. A dead RTC, a BIOS reset, or a restored VM snapshot
/// is enough to write such a deadline.
///
/// Ignoring it makes the bound real: a nonsensical deadline behaves as no
/// deadline, and the worst case is one extra poll rather than a node that can
/// never update again. This is the AGENTS.md "cleanup exemptions MUST be
/// time-bounded" rule — the bound has to apply to the persisted marker, not just
/// to whatever the getter happens to return.
pub(crate) fn github_cooldown_remaining_at(
    dir: &std::path::Path,
    now_unix: u64,
) -> Option<Duration> {
    let until = fs::read_to_string(dir.join(GITHUB_COOLDOWN_FILE))
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()?;
    let remaining = until.checked_sub(now_unix)?;
    if remaining == 0 || remaining > MAX_GITHUB_COOLDOWN.as_secs() {
        // Expired, or further out than any cooldown we would ever legitimately
        // write. Both mean: not cooling down.
        return None;
    }
    Some(Duration::from_secs(remaining))
}

/// Public wrapper so the installer path can consult the cooldown before it
/// spends an install token (see `update::probe_latest_tag`).
pub(crate) fn github_cooldown_remaining_public() -> Option<Duration> {
    github_cooldown_remaining()
}

/// Live-clock, live-state-dir variant of [`github_cooldown_remaining_at`].
///
/// Fails **open** (returns `None`, i.e. "not cooling down") when there is no
/// resolvable state dir: the cooldown is an optimisation to be polite to GitHub,
/// and an unresolvable state dir already denies every poll via the token buckets,
/// which fail closed. Failing closed here too would permanently disable update
/// detection on such a machine.
fn github_cooldown_remaining() -> Option<Duration> {
    github_cooldown_remaining_at(&state_dir()?, now_unix())
}

/// Persist "do not poll GitHub until `now + retry_after`".
///
/// Never shortens an existing cooldown — concurrent processes (the node and a
/// supervisor-spawned `freenet update`) can both observe a limit, and the later
/// writer must not walk back the more conservative deadline.
pub(crate) fn record_github_cooldown_at(
    dir: &std::path::Path,
    retry_after: Option<Duration>,
    now_unix: u64,
) {
    let wait = retry_after
        .unwrap_or(DEFAULT_GITHUB_COOLDOWN)
        .clamp(MIN_GITHUB_COOLDOWN, MAX_GITHUB_COOLDOWN);
    let candidate = now_unix.saturating_add(wait.as_secs());
    let existing = github_cooldown_remaining_at(dir, now_unix)
        .map(|d| now_unix.saturating_add(d.as_secs()))
        .unwrap_or(0);
    let until = candidate.max(existing);

    if fs::create_dir_all(dir)
        .map_err(anyhow::Error::from)
        .and_then(|()| {
            super::rollback::atomic_write_record(
                &dir.join(GITHUB_COOLDOWN_FILE),
                until.to_string().as_bytes(),
            )
        })
        .is_err()
    {
        // Best-effort: the token buckets still bound us if this cannot persist.
        tracing::debug!("Could not persist GitHub rate-limit cooldown");
    }
}

/// Live-clock, live-state-dir variant of [`record_github_cooldown_at`].
pub(crate) fn record_github_cooldown(retry_after: Option<Duration>) {
    if let Some(dir) = state_dir() {
        record_github_cooldown_at(&dir, retry_after, now_unix());
    }
}

/// Record the cooldown implied by a rate-limited response's headers and build
/// the corresponding error.
///
/// Exposed so the installer's `api.github.com` asset fetch funnels its `403`/
/// `429` handling through the same place as the redirect probe — a second,
/// hand-rolled copy of "parse the header, persist the deadline" is exactly how
/// one of the two paths ends up quietly not backing off.
///
/// `header` is a name → value lookup over the response headers.
pub(crate) fn note_rate_limited_response<F>(header: F) -> GithubRateLimitedError
where
    F: Fn(&str) -> Option<String>,
{
    let retry_after = parse_retry_after(header);
    record_github_cooldown(retry_after);
    GithubRateLimitedError { retry_after }
}

/// Check if we should attempt an update based on failure history.
///
/// If the state directory cannot be resolved (e.g. Windows service
/// account with no `USERPROFILE`), returns `false`: with no place to
/// persist the failure counter we cannot distinguish a fresh session
/// from one that has been looping for hours, so the safest choice is
/// to skip auto-update entirely rather than risk an unbounded exit-42
/// loop (skeptical-review H2 on PR #3941). Users in that situation
/// still receive updates via whatever external packaging mechanism
/// installed them.
pub fn should_attempt_update() -> bool {
    state_dir()
        .map(|d| should_attempt_update_at(&d))
        .unwrap_or(false)
}

/// Testable variant of [`should_attempt_update`] that reads from an explicit
/// directory. Used by the regression tests for the #3934 lockout invariant.
pub(crate) fn should_attempt_update_at(dir: &std::path::Path) -> bool {
    should_attempt_update_at_time(dir, SystemTime::now())
}

/// [`should_attempt_update_at`] with an explicit clock, so the cooldown can be
/// tested without waiting a day. READ-ONLY: it never writes, so callers may use
/// it for decisions and logging freely. Spending a retry is
/// [`claim_update_attempt`]'s job.
///
/// Below [`MAX_UPDATE_FAILURES`] the answer is yes. At or above it the gate
/// reopens once [`UPDATE_LOCKOUT_COOLDOWN`] has passed since the later of the
/// last recorded failure (the counter's mtime) and the last retry this node
/// claimed. An unreadable counter reads as fully failed (see
/// [`get_update_failure_count_at`]) and its timestamps cannot be trusted, so it
/// stays shut. A readable but unparseable one (a torn write) also reads as
/// fully failed, but its mtime is a real timestamp, so it does expire; that is
/// deliberate and bounded, because the next failure rewrites it as 1.
fn should_attempt_update_at_time(dir: &std::path::Path, now: SystemTime) -> bool {
    if get_update_failure_count_at(dir) < MAX_UPDATE_FAILURES {
        return true;
    }
    lockout_expired(&lockout_events(dir), now)
}

/// When the lockout was last touched: the counter's mtime (the last recorded
/// failure) and the last claimed retry, whichever exist.
fn lockout_events(dir: &std::path::Path) -> Vec<SystemTime> {
    let counter = dir.join(UPDATE_FAILURES_FILE);
    let mut events = Vec::new();
    if fs::read_to_string(&counter).is_ok() {
        if let Ok(mtime) = fs::metadata(&counter).and_then(|m| m.modified()) {
            events.push(mtime);
        }
    }
    if let Some(secs) = fs::read_to_string(dir.join(LOCKOUT_RETRY_FILE))
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
    {
        // `checked_add`: a corrupt or hand-edited value too large for
        // SystemTime must be ignored, not panic the update-check task on
        // every tick.
        if let Some(stamp) = SystemTime::UNIX_EPOCH.checked_add(Duration::from_secs(secs)) {
            events.push(stamp);
        }
    }
    events
}

/// The pure decision behind [`should_attempt_update_at_time`]'s lockout arm.
///
/// * No usable timestamp at all: stay shut. Without one there is no way to
///   space retries, which is how the #3934 loop comes back.
/// * A timestamp slightly in the FUTURE (coarse mtime granularity, a network
///   filesystem whose clock runs ahead, a clock stepped back): not expired. The
///   cooldown then runs from that stamp, at worst a little longer than a day.
/// * A timestamp more than a whole cooldown ahead is not a clock that is a bit
///   off, it is a bogus one, and waiting it out could take years. It is
///   ignored; if every timestamp is bogus the lockout counts as expired, and
///   the retry claimed next writes a sane one.
fn lockout_expired(events: &[SystemTime], now: SystemTime) -> bool {
    if events.is_empty() {
        return false;
    }
    let plausible = events
        .iter()
        .filter(|stamp| match stamp.duration_since(now) {
            Ok(ahead) => ahead <= UPDATE_LOCKOUT_COOLDOWN,
            Err(_) => true,
        })
        .max();
    match plausible {
        None => true,
        Some(latest) => now
            .duration_since(*latest)
            .is_ok_and(|age| age >= UPDATE_LOCKOUT_COOLDOWN),
    }
}

/// Proof that [`claim_update_attempt`] allowed a self-initiated update check.
/// Only this module can make one, and the GitHub release checks the node runs
/// on its own ([`startup_update_check`]) take it BY VALUE, so a check that
/// skips the claim, ignores its answer, or reuses an earlier one does not
/// compile.
#[derive(Debug)]
pub struct UpdateAttempt(());

/// Why [`claim_update_attempt`] refused. Distinct because the remedies differ.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimRefused {
    /// No state directory could be resolved, so nothing can space retries.
    NoStateDir,
    /// The failure counter exists but cannot be read.
    CounterUnreadable,
    /// Locked out (#3934) and this cooldown's retry is already spent.
    CoolingDown,
    /// Locked out, cooldown passed, but the retry could not be recorded.
    NotRecordable,
    /// Locked out, and the newer release is cooling down after failed
    /// attempts (#5799): spending the daily retry now would only fail again.
    ReleaseCoolingDown,
    /// Locked out, and the node's daily download budget is spent (#5799):
    /// the attempt could only be refused, so the retry waits for it.
    DownloadBudgetSpent,
}

impl std::fmt::Display for ClaimRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NoStateDir => "no Freenet state directory could be resolved",
            Self::CounterUnreadable => "the update-failure counter cannot be read",
            Self::CoolingDown => {
                "auto-update is locked out after repeated failed installs (#3934) and \
                 retries at most once a day"
            }
            Self::NotRecordable => {
                "auto-update is locked out and its once-a-day retry could not be recorded \
                 in the state directory"
            }
            Self::ReleaseCoolingDown => {
                "auto-update is locked out (#3934) and the newer release is cooling down \
                 after failed attempts (#5799); the daily retry waits for the cooldown"
            }
            Self::DownloadBudgetSpent => {
                "auto-update is locked out (#3934) and today's download budget is spent \
                 (#5799); the daily retry waits for it to reset"
            }
        })
    }
}

/// Call immediately before spending an update check; go ahead only on `Ok`.
///
/// A node that is not locked out always may, and nothing is written. A
/// locked-out node may only once its cooldown has passed, and only after it
/// has durably recorded that it is spending its retry now: if that write
/// fails, the answer is no. This is what bounds a peer whose installs ALWAYS
/// fail to one attempt per [`UPDATE_LOCKOUT_COOLDOWN`] without relying on the
/// updater. Whether or not the failed install gets recorded, and whichever
/// path spends the retry, every later claim sees it and refuses, so the
/// restart that follows a failed attempt does not start another.
///
/// A locked-out node also refuses while a newer release is cooling down
/// (#5799), so its one retry waits until that release can be fetched.
pub fn claim_update_attempt() -> Result<UpdateAttempt, ClaimRefused> {
    match state_dir() {
        Some(dir) => claim_update_attempt_unless_cooling_at(
            &dir,
            env!("CARGO_PKG_VERSION"),
            SystemTime::now(),
        ),
        None => Err(ClaimRefused::NoStateDir),
    }
}

/// Why [`claim_update_attempt`] would refuse an attempt now, or `Ok` if it
/// would allow one, without spending anything.
pub fn peek_update_attempt() -> Result<(), ClaimRefused> {
    match state_dir() {
        Some(dir) => {
            claim_decision_at(&dir, env!("CARGO_PKG_VERSION"), SystemTime::now()).map(|_| ())
        }
        None => Err(ClaimRefused::NoStateDir),
    }
}

/// The startup update check, ordered so that a locked-out node's daily retry
/// is spent only on a check that runs (#6152): wait out `jitter` first, and
/// only then `claim` the attempt and run `check` with it. The startup check
/// runs in a task beside the node, so a node that dies during the jitter
/// (a crash loop) used to spend its retry without ever asking GitHub, and
/// could go days without a check. Dropped during the jitter, this spends
/// nothing.
pub async fn claim_after_jitter<J, C, F, Fut>(
    jitter: J,
    claim: C,
    check: F,
) -> Result<Option<String>, ClaimRefused>
where
    J: std::future::Future<Output = ()>,
    C: FnOnce() -> Result<UpdateAttempt, ClaimRefused>,
    F: FnOnce(UpdateAttempt) -> Fut,
    Fut: std::future::Future<Output = Option<String>>,
{
    jitter.await;
    let attempt = claim()?;
    Ok(check(attempt).await)
}

/// Whether [`claim_update_attempt`] would allow an attempt now, without
/// spending anything. The version-less triggers check this before staging and
/// claim only once staging decides to exit (#5799), so a stay does not spend a
/// locked-out node's daily retry.
pub fn update_attempt_claimable() -> bool {
    state_dir().is_some_and(|dir| {
        update_attempt_claimable_at(&dir, env!("CARGO_PKG_VERSION"), SystemTime::now())
    })
}

pub(crate) fn update_attempt_claimable_at(
    dir: &std::path::Path,
    current_version: &str,
    now: SystemTime,
) -> bool {
    claim_decision_at(dir, current_version, now).is_ok()
}

/// Whether claiming an attempt now would durably spend a locked-out node's
/// once-a-day retry (#3934). False when the claim would be free, and also
/// when it would be refused. The handshake-failure check fires when the node
/// is most likely offline, so it must not spend that retry on a fetch that
/// cannot reach GitHub (the #6152 class of loss); it leaves a locked-out node
/// to the boot check and the re-poll.
pub fn update_attempt_would_spend_retry() -> bool {
    state_dir().is_some_and(|dir| {
        update_attempt_would_spend_retry_at(&dir, env!("CARGO_PKG_VERSION"), SystemTime::now())
    })
}

pub(crate) fn update_attempt_would_spend_retry_at(
    dir: &std::path::Path,
    current_version: &str,
    now: SystemTime,
) -> bool {
    claim_decision_at(dir, current_version, now) == Ok(ClaimNeeds::RecordedRetry)
}

/// [`claim_update_attempt_at`], refusing first, and writing nothing, when
/// locked out and a newer release is cooling down.
pub(crate) fn claim_update_attempt_unless_cooling_at(
    dir: &std::path::Path,
    current_version: &str,
    now: SystemTime,
) -> Result<UpdateAttempt, ClaimRefused> {
    if claim_decision_at(dir, current_version, now)? == ClaimNeeds::Nothing {
        return Ok(UpdateAttempt(()));
    }
    record_lockout_retry(dir, now)
}

/// What a claim needs, decided without writing anything.
#[derive(Debug, PartialEq, Eq)]
enum ClaimNeeds {
    /// Not locked out: nothing to spend.
    Nothing,
    /// Locked out with this cooldown's retry available: spending it means
    /// recording it first.
    RecordedRetry,
}

fn claim_decision_at(
    dir: &std::path::Path,
    current_version: &str,
    now: SystemTime,
) -> Result<ClaimNeeds, ClaimRefused> {
    let needs = lockout_claim_decision_at(dir, now)?;
    if needs == ClaimNeeds::RecordedRetry
        && super::rollback::update_cooldown_pending_at(dir, current_version, now).is_some()
    {
        return Err(ClaimRefused::ReleaseCoolingDown);
    }
    if needs == ClaimNeeds::RecordedRetry && super::update::download_budget_blocks_at(dir, now) {
        return Err(ClaimRefused::DownloadBudgetSpent);
    }
    Ok(needs)
}

fn lockout_claim_decision_at(
    dir: &std::path::Path,
    now: SystemTime,
) -> Result<ClaimNeeds, ClaimRefused> {
    match fs::read_to_string(dir.join(UPDATE_FAILURES_FILE)) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
            return Err(ClaimRefused::CounterUnreadable);
        }
        _ => {}
    }
    if get_update_failure_count_at(dir) < MAX_UPDATE_FAILURES {
        return Ok(ClaimNeeds::Nothing);
    }
    if !should_attempt_update_at_time(dir, now) {
        return Err(ClaimRefused::CoolingDown);
    }
    Ok(ClaimNeeds::RecordedRetry)
}

/// Spend a locked-out node's retry for an exit that staging has already
/// decided on. The version-less triggers check [`update_attempt_claimable`],
/// which honours the release cooldown, BEFORE staging; staging then records
/// the release before it says to exit, so the cooldown that record starts
/// must not refuse this claim, or a locked-out node would download, record an
/// extra failure and stay (#5799). The #3934 lockout itself still applies.
pub fn claim_update_attempt_after_staging() -> Result<UpdateAttempt, ClaimRefused> {
    match state_dir() {
        Some(dir) => claim_update_attempt_at(&dir, SystemTime::now()),
        None => Err(ClaimRefused::NoStateDir),
    }
}

/// [`claim_update_attempt_unless_cooling_at`] without the release cooldown:
/// the claim [`claim_update_attempt_after_staging`] makes.
pub(crate) fn claim_update_attempt_at(
    dir: &std::path::Path,
    now: SystemTime,
) -> Result<UpdateAttempt, ClaimRefused> {
    if lockout_claim_decision_at(dir, now)? == ClaimNeeds::Nothing {
        return Ok(UpdateAttempt(()));
    }
    record_lockout_retry(dir, now)
}

/// Spend a locked-out node's retry: record it, then allow the attempt.
fn record_lockout_retry(
    dir: &std::path::Path,
    now: SystemTime,
) -> Result<UpdateAttempt, ClaimRefused> {
    let Ok(since_epoch) = now.duration_since(SystemTime::UNIX_EPOCH) else {
        return Err(ClaimRefused::NotRecordable);
    };
    // Replaced through a temporary and a rename, as the counter is: an old
    // stamp that cannot be overwritten in place (read-only, or owned by
    // another user) would otherwise refuse every claim and strand a
    // locked-out node for good (#5763). When the directory refuses the
    // temporary, a non-root writer overwrites the existing stamp in place,
    // opened without following a symlink.
    let raw = since_epoch.as_secs().to_string();
    let path = dir.join(LOCKOUT_RETRY_FILE);
    let recorded = super::rollback::write_record_or_in_place(&path, raw.as_bytes()).is_ok();
    if !recorded {
        tracing::warn!(
            path = %path.display(),
            "Could not record the lockout retry, so this attempt is refused"
        );
        return Err(ClaimRefused::NotRecordable);
    }
    tracing::warn!(
        failures = get_update_failure_count_at(dir),
        "Auto-update lockout cooldown has passed: spending this node's retry now. \
         If it fails, the next one is in {} hours.",
        UPDATE_LOCKOUT_COOLDOWN.as_secs() / 3600
    );
    Ok(UpdateAttempt(()))
}

/// Returns true if the update check backoff has reached the maximum (1 hour).
/// At that point, we've checked GitHub multiple times with no update found,
/// so the version mismatch flag should be cleared to stop log spam.
pub fn has_reached_max_backoff() -> bool {
    get_current_backoff() >= MAX_BACKOFF
}

/// One-shot GitHub check performed at node startup, independent of peer signals.
///
/// Addresses the "offline-for-days transient peer" gap: a node that has been
/// offline long enough to fall out of the compatible-version window cannot rely
/// on a peer handshake to tell it to update, because handshakes with an
/// incompatible peer may never complete successfully. The normal peer-signal
/// driven update loop therefore never triggers.
///
/// This function asks GitHub directly whether a newer release exists. It is
/// intentionally decoupled from the backoff / failure-count state used by the
/// peer-signal loop: startup is a distinct one-shot event and should not
/// interact with running-state backoff.
///
/// Fail-open: any error (GitHub unreachable, parse failure, etc.) returns
/// `None` so the caller falls through to the normal update loop.
///
/// Returns `Some(latest_version_string)` only when GitHub confirms a strictly
/// newer release than `current_version`. Never returns a downgrade.
pub async fn startup_update_check(
    _attempt: UpdateAttempt,
    current_version: &str,
) -> Option<String> {
    startup_update_check_with_fetcher(current_version, get_latest_version).await
}

/// Testable core of [`startup_update_check`]. The `fetcher` argument returns
/// the latest version string as reported by the release source; tests inject a
/// fake fetcher to avoid hitting GitHub.
pub(crate) async fn startup_update_check_with_fetcher<F, Fut>(
    current_version: &str,
    fetcher: F,
) -> Option<String>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<String>>,
{
    let latest = match fetcher().await {
        Ok(s) => s,
        Err(e) => {
            tracing::warn!(
                "Startup update check: failed to fetch latest version: {:#}. \
                 Continuing with current binary.",
                e
            );
            return None;
        }
    };
    // The OBSERVED half of the check, as distinct from the DECISION.
    //
    // Every other line on this path reports what the node decided; none reports
    // what it was deciding ABOUT. That left the release canary (#5236) able to
    // assert only the ABSENCE of an error, and absence is satisfied by a
    // comparator that is silently wrong rather than loudly broken: a
    // `version_from_tag` that regressed to a constant, or a normaliser that
    // truncated `0.2.121` to `0.2.12`, still parses, still compares, still
    // declines to update, and still logs a clean completion. The log was
    // byte-identical to a healthy one, so Gate A could not tell them apart.
    //
    // Emitting the value makes the gate's assertion POSITIVE: the canary
    // compares this against the tag GitHub actually published and fails on a
    // mismatch. INFO, not `debug!` -- release builds set
    // `release_max_level_info`, so a `debug!` here would not exist in the
    // binary the gate inspects (the mistake that made the completion marker
    // unobservable in the first place). `scripts/auto-update-canary.sh` greps
    // for this text and `scripts/auto-update-canary_test.sh` pins it against
    // this call, so do not reword it without updating both.
    tracing::info!(
        latest = %latest,
        "Startup update check: GitHub reports latest release"
    );
    compare_versions_for_startup(current_version, &latest)
}

/// Pure version comparison for the startup check.
///
/// Returns `Some(latest)` iff `latest` parses as semver strictly greater than
/// `current`. Returns `None` on any parse failure (fail-open) or when the
/// current binary is already at or ahead of the reported release.
pub(crate) fn compare_versions_for_startup(current: &str, latest: &str) -> Option<String> {
    let current_ver = match Version::parse(current) {
        Ok(v) => v,
        Err(e) => {
            tracing::warn!(
                "Startup update check: failed to parse current version '{}': {}",
                current,
                e
            );
            return None;
        }
    };
    let latest_ver = match Version::parse(latest) {
        Ok(v) => v,
        Err(e) => {
            tracing::warn!(
                "Startup update check: failed to parse latest version '{}': {}",
                latest,
                e
            );
            return None;
        }
    };
    if latest_ver > current_ver {
        Some(latest.to_string())
    } else {
        None
    }
}

// =============================================================================
// Periodic re-poll scheduling (#4073)
// =============================================================================

/// Base interval between periodic direct-GitHub update re-polls.
///
/// After the one-shot startup check (#3864), update detection otherwise
/// depends entirely on a peer signal (urgent / highest-seen / version
/// mismatch). If an entire network sits on the same old version, no node
/// re-checks GitHub and a freshly published release is never picked up until
/// a node happens to restart. This recurring poll closes that gap: a
/// long-running node re-asks GitHub directly on this cadence, without needing
/// a restart.
///
/// 6h is deliberately conservative against GitHub's unauthenticated REST rate
/// limit (60 requests/hour/IP): even at the jittered minimum (~4.5h) it is
/// well under one request/hour, leaving headroom for the bursty
/// peer-signal-driven checks that share the same IP budget. It is still
/// frequent enough that a release propagates across the network within hours
/// rather than never.
pub const UPDATE_REPOLL_INTERVAL: Duration = Duration::from_secs(6 * 3600);

/// Fraction of jitter applied to each re-poll interval (±25%).
///
/// Without jitter, nodes that booted together (e.g. after a coordinated
/// restart or outage) would re-poll — and therefore exit-42/restart — in
/// lockstep, producing a thundering herd against both GitHub and the network.
/// ±25% decorrelates them, preserving the load-spreading intent of the
/// existing 0-60s startup jitter and 0-4h decentralized-discovery stagger.
pub const UPDATE_REPOLL_JITTER_FRACTION: f64 = 0.25;

/// Apply symmetric `±jitter_fraction` jitter to `base`, given a uniform random
/// sample `rand_unit` in `[0, 1]`.
///
/// Pure and deterministic: the randomness is injected by the caller (in
/// production, `GlobalRng`) so the scheduling math is unit-testable without
/// waiting hours or depending on a clock. `rand_unit` and `jitter_fraction`
/// are clamped to `[0, 1]` defensively.
///
/// Maps `rand_unit` linearly onto the factor range
/// `[1 - jitter_fraction, 1 + jitter_fraction]`:
/// `rand_unit = 0.0` → `base * (1 - frac)`, `0.5` → `base`,
/// `1.0` → `base * (1 + frac)`.
pub fn jittered_repoll_interval(base: Duration, jitter_fraction: f64, rand_unit: f64) -> Duration {
    let jitter_fraction = jitter_fraction.clamp(0.0, 1.0);
    let rand_unit = rand_unit.clamp(0.0, 1.0);
    let factor = 1.0 - jitter_fraction + 2.0 * jitter_fraction * rand_unit;
    base.mul_f64(factor)
}

/// The longest the periodic re-poll waits past the end of a release's
/// cooldown (#5799), so nodes whose cooldowns ended together do not all ask
/// GitHub in the same minute.
pub const REPOLL_AFTER_COOLDOWN_JITTER: Duration = Duration::from_secs(5 * 60);

/// The re-poll deadline while a release cools down for `remaining` more:
/// `next_repoll`, or the cooldown's end plus up to
/// [`REPOLL_AFTER_COOLDOWN_JITTER`] (`rand_unit` in `[0, 1]`) when that is
/// sooner. Without it, a re-poll or startup that stays (or finds the release
/// cooling) waits out a whole re-poll interval, 4.5-7.5 h, instead of the 1-4
/// h cooldown, on a node no peer prompts.
///
/// Idempotent once applied: the deadline it sets is never later than the
/// cooldown's end plus the jitter, so calling it every tick leaves it alone.
pub fn repoll_deadline_while_cooling(
    next_repoll: std::time::Instant,
    now: std::time::Instant,
    remaining: Duration,
    rand_unit: f64,
) -> std::time::Instant {
    let cooldown_end = now + remaining;
    if next_repoll <= cooldown_end + REPOLL_AFTER_COOLDOWN_JITTER {
        return next_repoll;
    }
    cooldown_end + REPOLL_AFTER_COOLDOWN_JITTER.mul_f64(rand_unit.clamp(0.0, 1.0))
}

/// Consecutive bootstrap rounds, each sent to every known gateway with no ring
/// connection since the last, after which a node with zero connections checks
/// for an update at once (#5940, the update check on handshake failure).
///
/// A round is one CONNECT to each eligible gateway, and the pacer's backoff
/// spaces them, so three rounds is about half a minute to a few minutes of
/// failing to join. Fewer would fire on an ordinary slow start.
pub const HANDSHAKE_FAILURE_ROUNDS: u32 = 3;

/// The shortest time between two checks the handshake-failure rule starts.
/// A node that cannot reach the network at all (offline, or behind a block)
/// meets the rule every round, so this is what keeps it to one GitHub request
/// an hour per process. The cap is in memory and a restart clears it; across
/// restarts the on-disk node token bucket and the #5799 release cooldown and
/// install gate bound the requests. Within a process that is well under the
/// 60/hour/IP unauthenticated limit that the 6 h re-poll and the peer-signal
/// checks share. Against the 7.5 h worst case of
/// the re-poll alone, an hour still finds a release within about an hour of
/// it being published for a node the network has left behind.
pub const HANDSHAKE_FAILURE_CHECK_INTERVAL: Duration = Duration::from_secs(3600);

/// Number of update checks the handshake-failure rule has started in this
/// process (the trigger counter; also logged at INFO when it fires).
static HANDSHAKE_FAILURE_CHECKS: AtomicU32 = AtomicU32::new(0);

/// How many update checks the handshake-failure rule has started.
pub fn handshake_failure_checks_started() -> u32 {
    HANDSHAKE_FAILURE_CHECKS.load(Ordering::Relaxed)
}

/// The rule that starts an update check when a node cannot join the network.
///
/// It only adds a check; the boot check and the 6 h re-poll are separate and
/// unaffected. Whether a gateway refused on version needs no separate case:
/// a version refusal already raises the version-mismatch signal that the
/// peer-signal checks act on, and this rule covers every other reason the
/// handshakes fail (a gateway that no longer speaks our protocol answers
/// nothing we can read).
#[derive(Debug, Default)]
pub struct HandshakeFailureTrigger {
    last_started: Option<std::time::Instant>,
}

impl HandshakeFailureTrigger {
    /// Whether an update check is due: the node has no ring connection, at
    /// least [`HANDSHAKE_FAILURE_ROUNDS`] bootstrap rounds in a row have
    /// brought none, and no check from this rule started within
    /// [`HANDSHAKE_FAILURE_CHECK_INTERVAL`]. Records nothing: the caller calls
    /// [`Self::record_started`] once it is actually going to ask GitHub, so a
    /// refused claim leaves the hour unused.
    ///
    /// `rounds_without_connection` restarts at zero with the first connection,
    /// so a node that joined, however briefly, needs a fresh run of rounds.
    pub fn due(
        &self,
        now: std::time::Instant,
        open_connections: usize,
        rounds_without_connection: u32,
    ) -> bool {
        if open_connections > 0 || rounds_without_connection < HANDSHAKE_FAILURE_ROUNDS {
            return false;
        }
        self.last_started
            .is_none_or(|t| now.saturating_duration_since(t) >= HANDSHAKE_FAILURE_CHECK_INTERVAL)
    }

    /// A boot check that ran (`ran`) at `now` starts the interval, without
    /// counting as a trigger of this rule. A skipped boot check starts nothing.
    pub fn seed_from_boot_check(&mut self, now: std::time::Instant, ran: bool) {
        if ran {
            self.last_started = Some(now);
        }
    }

    /// A check is going ahead: start the interval and count it. An empty
    /// node token bucket still lands here, since only the fetch can tell; the
    /// hour then goes unused by the request but also keeps a node with an
    /// empty bucket from asking again every tick.
    pub fn record_started(&mut self, now: std::time::Instant) {
        self.last_started = Some(now);
        HANDSHAKE_FAILURE_CHECKS.fetch_add(1, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod handshake_failure_trigger_tests {
    use super::*;
    use std::time::Instant;

    #[test]
    fn due_only_at_zero_connections_after_k_rounds() {
        let now = Instant::now();
        let t = HandshakeFailureTrigger::default();
        assert!(!t.due(now, 0, HANDSHAKE_FAILURE_ROUNDS - 1));
        assert!(!t.due(now, 1, HANDSHAKE_FAILURE_ROUNDS));
        assert!(!t.due(now, 5, 100));
        assert!(t.due(now, 0, HANDSHAKE_FAILURE_ROUNDS));
    }

    #[test]
    fn is_rate_limited_and_rearms_after_the_interval() {
        let now = Instant::now();
        let mut t = HandshakeFailureTrigger::default();
        assert!(t.due(now, 0, 10));
        t.record_started(now);
        let just_before = now + HANDSHAKE_FAILURE_CHECK_INTERVAL - Duration::from_secs(1);
        assert!(!t.due(just_before, 0, 10), "within the interval");
        assert!(t.due(now + HANDSHAKE_FAILURE_CHECK_INTERVAL, 0, 10));
    }

    #[test]
    fn only_a_started_check_uses_up_the_interval() {
        let now = Instant::now();
        let t = HandshakeFailureTrigger::default();
        // Asking is free, however often: a refused claim never records.
        for _ in 0..5 {
            assert!(t.due(now, 0, HANDSHAKE_FAILURE_ROUNDS));
        }
    }

    #[test]
    fn a_boot_check_starts_the_interval_without_counting() {
        let now = Instant::now();
        let mut t = HandshakeFailureTrigger::default();
        t.seed_from_boot_check(now, false);
        assert!(t.due(now, 0, 10), "a skipped boot check starts nothing");
        t.seed_from_boot_check(now, true);
        assert!(!t.due(now + Duration::from_secs(120), 0, 10));
        assert!(t.due(now + HANDSHAKE_FAILURE_CHECK_INTERVAL, 0, 10));
    }

    #[test]
    fn counts_the_checks_it_starts() {
        let before = handshake_failure_checks_started();
        let mut t = HandshakeFailureTrigger::default();
        t.record_started(Instant::now());
        assert!(handshake_failure_checks_started() > before);
    }
}

#[cfg(test)]
mod tests {
    /// A transient read error must not be persisted as a permanent lockout.
    ///
    /// `get_update_failure_count_at` answers MAX_UPDATE_FAILURES when the
    /// counter cannot be read, which keeps the GATE closed while the condition
    /// lasts and heals by itself. Recording a failure used to feed that answer
    /// straight back through `+ 1`, so one transient EIO would write 4 to disk
    /// and lock auto-update off forever — turning the fail-CLOSED read into a
    /// permanent brick, which is worse than the fail-open it replaced (#5244).
    #[test]
    fn an_unreadable_counter_is_never_persisted_as_a_count() {
        use std::io::{Error, ErrorKind};

        assert_eq!(
            super::next_failure_count(Err(Error::from(ErrorKind::PermissionDenied))),
            None,
            "an unreadable counter must write NOTHING: we cannot know the real count, and \
             inventing MAX+1 makes a transient error permanent"
        );
        assert_eq!(
            super::next_failure_count(Err(Error::from(ErrorKind::NotFound))),
            Some(1),
            "a genuinely absent counter is the first failure"
        );
        assert_eq!(
            super::next_failure_count(Ok("2".to_string())),
            Some(3),
            "the ordinary case still increments"
        );
        assert_eq!(
            super::next_failure_count(Ok("garbage".to_string())),
            Some(1),
            "an unparseable counter restarts the count rather than inventing a lockout"
        );
    }

    /// An unreadable counter file must NOT read as "no failures".
    ///
    /// `Err(_) => 0` caught every read error, not just `NotFound`, so a counter
    /// made unreadable (EACCES, EIO, a directory in its place) silently reset
    /// the #3934 lockout — a fail-OPEN on the mechanism that bounds the
    /// exit-42 → failed-install → restart loop. The doc comment above the
    /// function promised the opposite and named the threat; only the parse path
    /// was actually defended. See #5244.
    ///
    /// A directory is used rather than a chmod because it fails for root too,
    /// so this cannot quietly degrade into a no-op in a container.
    #[test]
    fn an_unreadable_failure_counter_does_not_reset_the_lockout() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join(UPDATE_FAILURES_FILE)).unwrap();

        assert_eq!(
            super::get_update_failure_count_at(dir.path()),
            super::MAX_UPDATE_FAILURES,
            "an unreadable counter must be treated as fully-failed, not as zero: reading it as \
             zero re-enables the update loop the counter exists to stop"
        );
        assert!(
            !super::should_attempt_update_at(dir.path()),
            "and the lockout it feeds must stay engaged"
        );
    }

    /// The legitimate case still reads as zero, so a fresh node is not born
    /// locked out.
    #[test]
    fn an_absent_failure_counter_reads_as_no_failures() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(super::get_update_failure_count_at(dir.path()), 0);
        assert!(super::should_attempt_update_at(dir.path()));
    }

    /// Pins the deliberate asymmetry between READING and REWRITING a damaged
    /// counter, end to end, because it reads as a bug and was filed as one:
    /// the read reports `MAX_UPDATE_FAILURES` (gate shut) while recording the
    /// next failure rewrites the file as `1` (gate open again).
    ///
    /// The property that makes the rewrite safe is not that the gate stays
    /// shut — it does not — but that reopening it is BOUNDED. So this asserts
    /// the bound, not the reopening: after the rewrite, `MAX` further failures
    /// put the lockout back. Without that, "resets to 1" really would be a way
    /// to get unlimited attempts out of a corrupted file.
    ///
    /// The counter used to be written in place (`fs::write`, not atomic), so
    /// the truncated counter this covers is still reachable from an older
    /// binary's power cut mid-write or a manual edit, not only from tampering
    /// — which is why persisting `MAX + 1` here would be the worse choice: it
    /// would turn one ill-timed crash into a permanent lockout.
    #[test]
    fn a_corrupt_counter_shuts_the_gate_and_reopens_it_only_boundedly() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(UPDATE_FAILURES_FILE);

        // A truncated write is the realistic corruption; an empty file does
        // not parse as a u32.
        std::fs::write(&path, "").unwrap();
        assert_eq!(
            super::get_update_failure_count_at(dir.path()),
            super::MAX_UPDATE_FAILURES,
            "a damaged counter must read as fully-failed, never as zero"
        );
        assert!(
            !super::should_attempt_update_at(dir.path()),
            "so the gate is shut while the file is damaged"
        );

        super::record_update_failure_at(dir.path());
        assert_eq!(
            std::fs::read_to_string(&path).unwrap().trim(),
            "1",
            "an unparseable counter restarts the count; persisting MAX + 1 would make a \
             truncated write a permanent lockout that only manual deletion clears"
        );
        assert_eq!(super::get_update_failure_count_at(dir.path()), 1);
        assert!(super::should_attempt_update_at(dir.path()));

        // ...and the reopening is bounded: the lockout re-engages on schedule.
        for _ in 1..super::MAX_UPDATE_FAILURES {
            super::record_update_failure_at(dir.path());
        }
        assert_eq!(
            super::get_update_failure_count_at(dir.path()),
            super::MAX_UPDATE_FAILURES
        );
        assert!(
            !super::should_attempt_update_at(dir.path()),
            "corruption must not buy unlimited attempts — the gate closes again \
             after MAX_UPDATE_FAILURES"
        );
    }

    use super::*;
    use freenet::transport::{
        set_open_connection_count, signal_version_mismatch, version_mismatch_generation,
    };

    #[test]
    fn test_version_mismatch_flag() {
        // Clear any previous state
        clear_version_mismatch();
        assert!(!has_version_mismatch());

        // Signal a mismatch
        signal_version_mismatch();
        assert!(has_version_mismatch());

        // Clear it
        clear_version_mismatch();
        assert!(!has_version_mismatch());
    }

    #[test]
    fn test_mismatch_generation_increments() {
        let gen_before = version_mismatch_generation();
        signal_version_mismatch();
        let gen_after = version_mismatch_generation();
        assert!(
            gen_after > gen_before,
            "generation should increment on each signal"
        );

        // Multiple signals keep incrementing
        signal_version_mismatch();
        assert!(version_mismatch_generation() > gen_after);
    }

    #[test]
    fn test_open_connection_count() {
        set_open_connection_count(0);
        assert_eq!(get_open_connection_count(), 0);

        set_open_connection_count(5);
        assert_eq!(get_open_connection_count(), 5);

        set_open_connection_count(0);
        assert_eq!(get_open_connection_count(), 0);
    }

    #[test]
    fn test_update_needed_error_display() {
        let err = UpdateNeededError {
            new_version: "0.1.74".to_string(),
        };
        let msg = format!("{}", err);
        assert!(msg.contains("0.1.74"));
        assert!(msg.contains("auto-update"));
    }

    #[test]
    fn test_compare_versions_newer_available() {
        assert_eq!(
            compare_versions_for_startup("0.1.74", "0.1.75"),
            Some("0.1.75".to_string())
        );
        assert_eq!(
            compare_versions_for_startup("0.1.74", "0.2.0"),
            Some("0.2.0".to_string())
        );
        assert_eq!(
            compare_versions_for_startup("0.1.74", "1.0.0"),
            Some("1.0.0".to_string())
        );
    }

    #[test]
    fn test_compare_versions_already_current() {
        assert_eq!(compare_versions_for_startup("0.1.75", "0.1.75"), None);
    }

    #[test]
    fn test_compare_versions_never_downgrades() {
        // GitHub reports an older version (e.g. tag rollback) — never downgrade.
        assert_eq!(compare_versions_for_startup("0.2.0", "0.1.99"), None);
        assert_eq!(compare_versions_for_startup("1.0.0", "0.9.99"), None);
    }

    #[test]
    fn test_compare_versions_unparseable_fails_open() {
        assert_eq!(
            compare_versions_for_startup("not-a-version", "0.1.75"),
            None
        );
        assert_eq!(compare_versions_for_startup("0.1.74", "also-garbage"), None);
        assert_eq!(compare_versions_for_startup("", "0.1.75"), None);
    }

    #[test]
    fn test_compare_versions_prerelease_semver_semantics() {
        // semver: 0.1.75-alpha < 0.1.75, 0.1.75 > 0.1.75-alpha
        assert_eq!(
            compare_versions_for_startup("0.1.75-alpha", "0.1.75"),
            Some("0.1.75".to_string())
        );
        assert_eq!(compare_versions_for_startup("0.1.75", "0.1.75-alpha"), None);
    }

    /// #5221: the node's detection path MUST normalise the release tag.
    ///
    /// `fetch_latest_release_tag` returns the tag VERBATIM (`v0.2.121`) since
    /// #5104 — correct for the installer, which builds asset URLs from it. But
    /// every consumer of `get_latest_version` either parses it as semver or
    /// compares it against a stored version, and both reject the leading `v`.
    /// #5104 stripped at `update.rs` only and left this path raw, so auto-update
    /// was silently dead fleet-wide for v0.2.120 and v0.2.121.
    ///
    /// A source pin rather than a behavioural test because `get_latest_version`
    /// does network I/O with no injection seam. Bounded to that function so it
    /// cannot match a later occurrence (AGENTS.md, "WHEN writing a source-scrape
    /// pin test").
    #[test]
    fn get_latest_version_normalises_the_tag() {
        let src = include_str!("auto_update.rs");
        let (_, after) = src
            .split_once("async fn get_latest_version() -> Result<String> {")
            .expect("get_latest_version definition not found");
        let (body, _) = after
            .split_once("/// Get the state directory")
            .expect("could not bound get_latest_version");
        let stripped: String = body.chars().filter(|c| !c.is_whitespace()).collect();

        assert!(
            stripped.contains("version_from_tag("),
            "get_latest_version must normalise through version_from_tag before \
             returning. Without it the raw tag reaches semver::Version::parse \
             (which rejects a leading 'v') AND the #4073 gates \
             is_version_pinned_bad / is_version_install_gated, whose writers \
             store STRIPPED values -- so those gates silently never match and \
             the crash-loop-rollback pin is disabled."
        );
    }

    /// Why the normalisation has to happen upstream: the consumers genuinely
    /// cannot cope with a raw tag. Documents the exact #5221 production failure.
    #[test]
    fn raw_tag_is_rejected_by_the_consumers() {
        // Production log was:
        //   WARN failed to parse latest version 'v0.2.121':
        //        unexpected character 'v' while parsing major version number
        assert_eq!(
            compare_versions_for_startup("0.2.120", "v0.2.121"),
            None,
            "a v-prefixed tag must NOT be treated as an available update -- it \
             fails to parse and the update is dropped silently"
        );
        // Normalised, the very same tag is correctly seen as newer.
        assert_eq!(
            compare_versions_for_startup("0.2.120", version_from_tag("v0.2.121")),
            Some("0.2.121".to_string()),
            "once normalised the update must be detected"
        );
    }

    #[tokio::test]
    async fn test_startup_check_fetcher_error_returns_none() {
        // Fetcher failure must not propagate — startup check is fail-open so
        // the node always boots even when GitHub is unreachable.
        let result = startup_update_check_with_fetcher("0.1.74", || async {
            anyhow::bail!("simulated network failure")
        })
        .await;
        assert_eq!(result, None);
    }

    #[tokio::test]
    async fn test_startup_check_finds_newer_version() {
        let result =
            startup_update_check_with_fetcher("0.1.74", || async { Ok("0.1.75".to_string()) })
                .await;
        assert_eq!(result, Some("0.1.75".to_string()));
    }

    #[tokio::test]
    async fn test_startup_check_no_update_when_current() {
        let result =
            startup_update_check_with_fetcher("0.1.75", || async { Ok("0.1.75".to_string()) })
                .await;
        assert_eq!(result, None);
    }

    #[tokio::test]
    async fn test_startup_check_refuses_downgrade() {
        // A node running a newer (possibly pre-release) build must never be
        // downgraded by the startup check, even if GitHub reports an older tag.
        let result =
            startup_update_check_with_fetcher("0.2.0", || async { Ok("0.1.99".to_string()) }).await;
        assert_eq!(result, None);
    }

    #[test]
    fn test_update_failure_counter_roundtrip() {
        // Invariant #3934 relies on: record → get observes increments,
        // clear → get returns zero again. If this regresses, the auto-
        // update lockout cannot accumulate and the exit-42 restart loop
        // becomes unbounded again.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();

        assert_eq!(get_update_failure_count_at(dir), 0);

        record_update_failure_at(dir);
        assert_eq!(get_update_failure_count_at(dir), 1);

        record_update_failure_at(dir);
        record_update_failure_at(dir);
        assert_eq!(get_update_failure_count_at(dir), 3);

        clear_update_failures_at(dir);
        assert_eq!(get_update_failure_count_at(dir), 0);

        // Clearing an already-clear counter is idempotent.
        clear_update_failures_at(dir);
        assert_eq!(get_update_failure_count_at(dir), 0);
    }

    /// A "home" that cannot hold `.local/state/freenet`. A regular file in
    /// place of the directory makes `create_dir_all` fail with ENOTDIR even
    /// when the tests run as root, which a read-only directory would not.
    fn unusable_home(tmp: &std::path::Path) -> PathBuf {
        let home = tmp.join("not-a-directory");
        std::fs::write(&home, b"").unwrap();
        home
    }

    #[test]
    fn state_dir_falls_back_to_state_directory_when_home_is_unusable() {
        // The NixOS shape: a system user declared without `home` gets
        // `/var/empty`, so nothing under HOME can be created. Before the
        // fallback, state_dir() returned that unusable path, every
        // probation/known-good/known-bad write failed, and crash-loop
        // rollback was silently off.
        let tmp = tempfile::tempdir().unwrap();
        let home = unusable_home(tmp.path());
        let systemd = tmp.path().join("var-lib-freenet");
        let resolved = resolve_state_dir(Some(home), Some(systemd.as_os_str()));
        assert_eq!(resolved.as_deref(), Some(systemd.as_path()));
        assert!(systemd.is_dir(), "the fallback directory must be created");
    }

    #[test]
    fn state_dir_prefers_a_usable_home_even_when_state_directory_is_set() {
        // An existing install keeps its state where it always was, so a
        // unit that happens to set StateDirectory= does not strand its
        // probation marker or known-bad pin by moving directories.
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path().join("home");
        let systemd = tmp.path().join("var-lib-freenet");
        let resolved = resolve_state_dir(Some(home.clone()), Some(systemd.as_os_str()));
        assert_eq!(resolved, Some(home.join(".local/state/freenet")));
        assert!(!systemd.exists(), "the fallback must not be touched");
    }

    #[test]
    fn state_dir_uses_the_first_entry_of_a_state_directory_list() {
        // systemd passes several StateDirectory= entries colon-separated.
        let tmp = tempfile::tempdir().unwrap();
        let home = unusable_home(tmp.path());
        let first = tmp.path().join("first");
        let second = tmp.path().join("second");
        let list = std::env::join_paths([&first, &second]).unwrap();
        let resolved = resolve_state_dir(Some(home), Some(list.as_os_str()));
        assert_eq!(resolved, Some(first));
        assert!(!second.exists());
    }

    #[test]
    fn state_dir_keeps_the_home_path_when_there_is_nothing_to_fall_back_to() {
        // No STATE_DIRECTORY, or an empty one: the historical result stands
        // rather than a guessed third location.
        let tmp = tempfile::tempdir().unwrap();
        let home = unusable_home(tmp.path());
        let expected = Some(home.join(".local/state/freenet"));
        assert_eq!(resolve_state_dir(Some(home.clone()), None), expected);
        assert_eq!(
            resolve_state_dir(Some(home), Some(std::ffi::OsStr::new(""))),
            expected
        );
    }

    #[test]
    fn state_dir_uses_state_directory_when_there_is_no_home_at_all() {
        let tmp = tempfile::tempdir().unwrap();
        let systemd = tmp.path().join("var-lib-freenet");
        assert_eq!(
            resolve_state_dir(None, Some(systemd.as_os_str())),
            Some(systemd)
        );
        assert_eq!(resolve_state_dir(None, None), None);
    }

    #[test]
    fn state_dir_keeps_the_home_path_when_neither_candidate_is_usable() {
        // Both unusable: the historical result, not a guessed third location.
        let tmp = tempfile::tempdir().unwrap();
        let home = unusable_home(tmp.path());
        let blocked = tmp.path().join("also-not-a-directory");
        std::fs::write(&blocked, b"").unwrap();
        let systemd = blocked.join("state");
        assert_eq!(
            resolve_state_dir(Some(home.clone()), Some(systemd.as_os_str())),
            Some(home.join(".local/state/freenet"))
        );
    }

    #[test]
    fn state_dir_ignores_a_relative_state_directory() {
        let tmp = tempfile::tempdir().unwrap();
        let home = unusable_home(tmp.path());
        assert_eq!(
            resolve_state_dir(
                Some(home.clone()),
                Some(std::ffi::OsStr::new("relative/dir"))
            ),
            Some(home.join(".local/state/freenet"))
        );
    }

    /// `create_dir_all` succeeds on an EXISTING directory whatever its
    /// permissions, so a home state directory left read-only (owned by root, or
    /// under systemd `ProtectHome=read-only`) used to be selected, and every
    /// write into it failed. It must fall back instead.
    #[test]
    #[cfg(unix)]
    fn state_dir_falls_back_when_the_existing_home_state_dir_is_read_only() {
        use std::os::unix::fs::PermissionsExt;

        // SAFETY: `geteuid` reads the calling process's effective uid. It takes
        // no arguments, touches no memory, and cannot fail.
        if unsafe { libc::geteuid() } == 0 {
            eprintln!("skipping: running as root, which bypasses directory write permissions");
            return;
        }
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path().join("home");
        let home_state = home.join(".local/state/freenet");
        std::fs::create_dir_all(&home_state).unwrap();
        std::fs::set_permissions(&home_state, std::fs::Permissions::from_mode(0o555)).unwrap();
        let systemd = tmp.path().join("var-lib-freenet");
        let resolved = resolve_state_dir(Some(home), Some(systemd.as_os_str()));
        // Restore before asserting so tempdir cleanup cannot fail.
        std::fs::set_permissions(&home_state, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(resolved, Some(systemd));
    }

    /// The pure tests above inject HOME and STATE_DIRECTORY. This one runs the
    /// REAL `state_dir()` (the env lookup and the per-process cache) and the
    /// rollback entry points that depend on it, in a child process whose
    /// environment has an unusable HOME and a usable STATE_DIRECTORY: the
    /// NixOS `/var/empty` shape. A child process, because both variables are
    /// process-global and `state_dir()` caches its first answer.
    #[test]
    #[cfg(unix)] // `dirs::home_dir()` ignores $HOME on Windows
    fn real_state_dir_and_rollback_use_state_directory_when_home_is_unusable() {
        const CHILD_ENV: &str = "FREENET_STATE_DIR_FALLBACK_CHILD";
        const CHILD_TEST: &str = "commands::auto_update::tests::\
            real_state_dir_and_rollback_use_state_directory_when_home_is_unusable";

        if let Some(expected) = std::env::var_os(CHILD_ENV) {
            let expected = PathBuf::from(expected);
            assert_eq!(state_dir(), Some(expected.clone()));
            // Cached: a second call agrees even if nothing changed.
            assert_eq!(state_dir(), Some(expected.clone()));

            // Round-trip the crash-loop rollback state through the public,
            // state_dir()-based entry points, not the `_at` variants.
            let target = expected.join("freenet-under-test");
            std::fs::write(&target, b"binary").unwrap();
            let meta = crate::commands::rollback::KnownGoodMeta {
                size: 6,
                sha256: "0".repeat(64),
            };
            crate::commands::rollback::begin_probation("0.2.200", "0.2.199", &target, &meta)
                .expect("probation marker must persist under STATE_DIRECTORY");
            let probation = crate::commands::rollback::read_probation()
                .expect("probation marker must read back through state_dir()");
            assert_eq!(probation.new_version, "0.2.200");
            record_update_failure();
            assert_eq!(get_update_failure_count(), 1);
            assert!(expected.join(UPDATE_FAILURES_FILE).is_file());
            return;
        }

        let tmp = tempfile::tempdir().unwrap();
        let home = unusable_home(tmp.path());
        let systemd = tmp.path().join("var-lib-freenet");
        // Re-exec the running image: after a concurrent rebuild replaces the test
        // binary, Linux current_exe() reports "<path> (deleted)" and the spawn fails (#5185).
        let exe = if cfg!(target_os = "linux") {
            std::path::PathBuf::from("/proc/self/exe")
        } else {
            std::env::current_exe().expect("test binary path")
        };
        let output = std::process::Command::new(exe)
            .args(["--exact", "--test-threads=1", "--nocapture", CHILD_TEST])
            .env("HOME", &home)
            .env("STATE_DIRECTORY", &systemd)
            .env(CHILD_ENV, &systemd)
            .output()
            .expect("re-exec the test binary");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success(),
            "child run failed.\nstdout:\n{stdout}\nstderr:\n{stderr}"
        );
        // Fail CLOSED on a rename: libtest exits 0 when its filter matches
        // nothing, which would make this whole check vacuous.
        assert!(
            stdout.contains("1 passed"),
            "the child must actually have run {CHILD_TEST}.\nstdout:\n{stdout}\nstderr:\n{stderr}"
        );
        assert!(systemd.join(UPDATE_FAILURES_FILE).is_file());
    }

    /// Lock `dir` out and return the counter file's own mtime, the instant the
    /// cooldown is measured from.
    fn lock_out(dir: &std::path::Path) -> SystemTime {
        for _ in 0..MAX_UPDATE_FAILURES {
            record_update_failure_at(dir);
        }
        std::fs::metadata(dir.join(UPDATE_FAILURES_FILE))
            .unwrap()
            .modified()
            .unwrap()
    }

    #[test]
    fn update_lockout_holds_for_the_cooldown() {
        let tmp = tempfile::tempdir().unwrap();
        let stamp = lock_out(tmp.path());
        assert!(!should_attempt_update_at_time(tmp.path(), stamp));
        let just_short = stamp + UPDATE_LOCKOUT_COOLDOWN - Duration::from_secs(1);
        assert!(!should_attempt_update_at_time(tmp.path(), just_short));
        assert_eq!(
            claim_update_attempt_at(tmp.path(), just_short).unwrap_err(),
            ClaimRefused::CoolingDown
        );
        assert!(!tmp.path().join(LOCKOUT_RETRY_FILE).exists());
    }

    #[test]
    fn update_lockout_expires_after_the_cooldown() {
        // The stranded-peer bug: a node that runs stably never restarts, and a
        // permanent lockout meant it never asked again.
        let tmp = tempfile::tempdir().unwrap();
        let stamp = lock_out(tmp.path());
        assert!(should_attempt_update_at_time(
            tmp.path(),
            stamp + UPDATE_LOCKOUT_COOLDOWN
        ));
    }

    #[test]
    fn a_claimed_retry_closes_the_lockout_for_a_cooldown_even_if_the_failure_is_never_recorded() {
        // The restart burst: after the retry is spent, the node restarts and
        // its startup check must NOT ask again, even when the updater's
        // failure did not get recorded (network error, rate limit, or no
        // failure recording on that path at all). The claim alone closes it.
        let tmp = tempfile::tempdir().unwrap();
        let stamp = lock_out(tmp.path());
        let expiry = stamp + UPDATE_LOCKOUT_COOLDOWN;
        assert!(claim_update_attempt_at(tmp.path(), expiry).is_ok());
        assert_eq!(
            claim_update_attempt_at(tmp.path(), expiry).unwrap_err(),
            ClaimRefused::CoolingDown
        );
        assert!(!should_attempt_update_at_time(
            tmp.path(),
            expiry + UPDATE_LOCKOUT_COOLDOWN - Duration::from_secs(1)
        ));
        assert!(should_attempt_update_at_time(
            tmp.path(),
            expiry + UPDATE_LOCKOUT_COOLDOWN
        ));
    }

    #[test]
    fn a_retry_that_cannot_be_recorded_is_not_spent() {
        // If the claim cannot be written, the node must not ask: that is what
        // keeps retries spaced without any probe of the counter's writability.
        // A directory in place of the stamp file fails the write even as root.
        let tmp = tempfile::tempdir().unwrap();
        let stamp = lock_out(tmp.path());
        std::fs::create_dir(tmp.path().join(LOCKOUT_RETRY_FILE)).unwrap();
        assert_eq!(
            claim_update_attempt_at(tmp.path(), stamp + UPDATE_LOCKOUT_COOLDOWN).unwrap_err(),
            ClaimRefused::NotRecordable
        );
    }

    /// Make `path` a read-only file holding `contents` in a writable
    /// directory: the shape a foreign-owned or `chmod`ed file leaves (#5763).
    /// `false` when the file can still be written in place (running as root),
    /// so the caller can skip rather than pass without exercising anything.
    /// Under `CI` a skip panics instead, so a root runner cannot make these
    /// tests vacuous.
    #[cfg(unix)]
    fn read_only_file(path: &std::path::Path, contents: &str) -> bool {
        use std::os::unix::fs::PermissionsExt;
        std::fs::write(path, contents).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o444)).unwrap();
        can_refuse_writes(path)
    }

    /// Whether this process is subject to file permissions (not root).
    #[cfg(unix)]
    fn can_refuse_writes(path: &std::path::Path) -> bool {
        let refused = std::fs::OpenOptions::new().write(true).open(path).is_err();
        if !refused {
            assert!(
                std::env::var_os("CI").is_none(),
                "{} is still writable (running as root?): this test would pass without \
                 exercising anything, which CI must not allow",
                path.display()
            );
            eprintln!("skipped: {} is still writable (root?)", path.display());
        }
        refused
    }

    #[cfg(unix)]
    #[test]
    fn a_read_only_failure_counter_in_a_writable_dir_still_counts() {
        // #5763: before, an in-place write into a read-only counter failed
        // silently, so the count never reached MAX_UPDATE_FAILURES and the
        // node never locked out. The directory is writable, so the counter
        // is replaced instead.
        let tmp = tempfile::tempdir().unwrap();
        let counter = tmp.path().join(UPDATE_FAILURES_FILE);
        if !read_only_file(&counter, "1") {
            return;
        }
        record_update_failure_at(tmp.path());
        assert_eq!(std::fs::read_to_string(&counter).unwrap(), "2");
    }

    /// A directory that cannot hold a temporary, around a counter that can
    /// still be written in place. Restores the mode so the tempdir can go.
    #[cfg(unix)]
    struct ReadOnlyDir<'a>(&'a std::path::Path);

    #[cfg(unix)]
    impl<'a> ReadOnlyDir<'a> {
        fn new(dir: &'a std::path::Path) -> Option<Self> {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o555)).unwrap();
            let guard = Self(dir);
            let probe = dir.join("probe");
            if std::fs::File::create(&probe).is_ok() {
                let _rm = std::fs::remove_file(&probe);
                drop(guard);
                assert!(
                    std::env::var_os("CI").is_none(),
                    "a 0555 directory is still writable (running as root?)"
                );
                eprintln!("skipped: {} is still writable (root?)", dir.display());
                return None;
            }
            Some(guard)
        }
    }

    #[cfg(unix)]
    impl Drop for ReadOnlyDir<'_> {
        fn drop(&mut self) {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(self.0, std::fs::Permissions::from_mode(0o755)).ok();
        }
    }

    #[cfg(unix)]
    #[test]
    fn there_is_no_in_place_write_when_no_temp_can_be_made() {
        // `fs::write` follows symlinks, so there is no fallback: a directory
        // the temporary cannot be created in leaves the counter untouched.
        let tmp = tempfile::tempdir().unwrap();
        let counter = tmp.path().join(UPDATE_FAILURES_FILE);
        std::fs::write(&counter, "1").unwrap();
        let Some(_ro) = ReadOnlyDir::new(tmp.path()) else {
            return;
        };
        record_update_failure_at(tmp.path());
        assert_eq!(std::fs::read_to_string(&counter).unwrap(), "1");
    }

    /// Both writes refused: a read-only counter in a read-only directory.
    /// A no-panic smoke test: recording must not panic and must leave the
    /// counter as it was. (No temporary can be created in a read-only
    /// directory, so the listing check below cannot catch a leaked one;
    /// `a_failed_atomic_write_leaves_no_temp_file` covers that.)
    #[cfg(unix)]
    #[test]
    fn an_unwritable_counter_in_an_unwritable_dir_is_left_alone() {
        let tmp = tempfile::tempdir().unwrap();
        let counter = tmp.path().join(UPDATE_FAILURES_FILE);
        if !read_only_file(&counter, "1") {
            return;
        }
        let Some(_ro) = ReadOnlyDir::new(tmp.path()) else {
            return;
        };
        record_update_failure_at(tmp.path());
        assert_eq!(std::fs::read_to_string(&counter).unwrap(), "1");
        assert_eq!(
            dir_names(tmp.path()),
            vec![UPDATE_FAILURES_FILE.to_string()]
        );
    }

    #[cfg(unix)]
    #[test]
    fn an_unwritable_retry_stamp_in_an_unwritable_dir_is_not_recordable() {
        let tmp = tempfile::tempdir().unwrap();
        let stamp = lock_out(tmp.path());
        let retry = tmp.path().join(LOCKOUT_RETRY_FILE);
        if !read_only_file(&retry, "0") {
            return;
        }
        let Some(_ro) = ReadOnlyDir::new(tmp.path()) else {
            return;
        };
        assert_eq!(
            claim_update_attempt_at(tmp.path(), stamp + UPDATE_LOCKOUT_COOLDOWN).unwrap_err(),
            ClaimRefused::NotRecordable
        );
        assert_eq!(std::fs::read_to_string(&retry).unwrap(), "0");
        assert!(
            dir_names(tmp.path()).iter().all(|n| !n.ends_with(".tmp")),
            "a temporary was left behind"
        );
    }

    #[cfg(unix)]
    fn dir_names(dir: &std::path::Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    #[cfg(unix)]
    #[test]
    fn a_retry_stamp_in_a_directory_that_cannot_hold_a_temp_is_recorded_in_place() {
        let tmp = tempfile::tempdir().unwrap();
        let stamp = lock_out(tmp.path());
        let retry = tmp.path().join(LOCKOUT_RETRY_FILE);
        std::fs::write(&retry, "0").unwrap();
        let Some(_ro) = ReadOnlyDir::new(tmp.path()) else {
            eprintln!("skipped: this user can write a read-only directory (running as root)");
            return;
        };
        let now = stamp + UPDATE_LOCKOUT_COOLDOWN;
        // The directory refuses a temporary, but the stamp is writable: the
        // locked-out node's retry is still recorded and allowed (0.2.177 did).
        assert!(claim_update_attempt_at(tmp.path(), now).is_ok());
        let secs = now
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        assert_eq!(std::fs::read_to_string(&retry).unwrap(), secs.to_string());
    }

    #[cfg(unix)]
    #[test]
    fn a_poll_bucket_in_a_directory_that_cannot_hold_a_temp_is_still_consumed() {
        let tmp = tempfile::tempdir().unwrap();
        let bucket = tmp.path().join(NODE_POLL_BUCKET_FILE);
        std::fs::write(&bucket, "7 1000").unwrap();
        let Some(_ro) = ReadOnlyDir::new(tmp.path()) else {
            eprintln!("skipped: this user can write a read-only directory (running as root)");
            return;
        };
        assert!(try_consume_github_poll_at(
            tmp.path(),
            NODE_POLL_BUCKET_FILE,
            1000
        ));
        assert_eq!(std::fs::read_to_string(&bucket).unwrap(), "6 1000");
    }

    #[cfg(unix)]
    #[test]
    fn a_replaced_failure_counter_stays_readable_under_a_private_umask() {
        // `sudo -E freenet update` with umask 077 must not leave the user's
        // node a counter it cannot read: an unreadable counter is a lockout.
        use std::os::unix::fs::PermissionsExt;
        let _umask = crate::tests::ScopedUmask::new(0o077);
        let tmp = tempfile::tempdir().unwrap();
        record_update_failure_at(tmp.path());
        let mode = std::fs::metadata(tmp.path().join(UPDATE_FAILURES_FILE))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o644);
    }

    #[cfg(unix)]
    #[test]
    fn a_read_only_retry_stamp_does_not_strand_a_locked_out_node() {
        // #5763: a locked-out node may only retry after recording the retry.
        // If an old stamp file could not be overwritten in place, every claim
        // was refused as NotRecordable and the node never updated again.
        let tmp = tempfile::tempdir().unwrap();
        let stamp = lock_out(tmp.path());
        let retry = tmp.path().join(LOCKOUT_RETRY_FILE);
        if !read_only_file(&retry, "0") {
            return;
        }
        let now = stamp + UPDATE_LOCKOUT_COOLDOWN;
        assert!(claim_update_attempt_at(tmp.path(), now).is_ok());
        let secs = now
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        assert_eq!(std::fs::read_to_string(&retry).unwrap(), secs.to_string());
        // The recorded retry is spent: the next claim waits a cooldown.
        assert_eq!(
            claim_update_attempt_at(tmp.path(), now).unwrap_err(),
            ClaimRefused::CoolingDown
        );
    }

    #[test]
    fn claiming_writes_nothing_for_a_node_that_is_not_locked_out() {
        let tmp = tempfile::tempdir().unwrap();
        record_update_failure_at(tmp.path());
        assert!(claim_update_attempt_at(tmp.path(), SystemTime::now()).is_ok());
        assert!(!tmp.path().join(LOCKOUT_RETRY_FILE).exists());
    }

    #[test]
    fn a_successful_update_clears_the_claimed_retry_too() {
        let tmp = tempfile::tempdir().unwrap();
        let stamp = lock_out(tmp.path());
        assert!(claim_update_attempt_at(tmp.path(), stamp + UPDATE_LOCKOUT_COOLDOWN).is_ok());
        clear_update_failures_at(tmp.path());
        assert!(!tmp.path().join(UPDATE_FAILURES_FILE).exists());
        assert!(!tmp.path().join(LOCKOUT_RETRY_FILE).exists());
    }

    #[test]
    fn an_unreadable_update_counter_never_expires() {
        // A directory in place of the counter reads as fully failed, and its
        // timestamps are not evidence of anything.
        let tmp = tempfile::tempdir().unwrap();
        std::fs::create_dir(tmp.path().join(UPDATE_FAILURES_FILE)).unwrap();
        let far_future = SystemTime::now() + UPDATE_LOCKOUT_COOLDOWN * 30;
        assert!(!should_attempt_update_at_time(tmp.path(), far_future));
        assert_eq!(
            claim_update_attempt_at(tmp.path(), far_future).unwrap_err(),
            ClaimRefused::CounterUnreadable
        );
    }

    /// The peer-signal path spends the lockout claim before it asks GitHub, as a
    /// `let ... else` that returns on refusal (so the result cannot be ignored),
    /// at statement position (so commenting it out fails), inside
    /// `check_if_update_available`, and before the fetch. Without it an expired
    /// node reaching GitHub through a peer signal writes no claim, and a
    /// transient failure there lets the startup check on restart retry again
    /// the same day.
    #[test]
    fn peer_signal_check_spends_the_lockout_claim_before_asking_github() {
        let src = include_str!("auto_update.rs");
        let body = fn_body(src, "pub async fn check_if_update_available(");
        let claim = "let Ok(_attempt) = claim_update_attempt() else {";
        let fetch = "match get_latest_version().await {";
        let at_statement = |needle: &str| {
            body.match_indices(needle)
                .find(|(i, _)| {
                    let line_start = body[..*i].rfind('\n').map_or(0, |n| n + 1);
                    body[line_start..*i].trim().is_empty()
                })
                .map(|(i, _)| i)
                .unwrap_or_else(|| panic!("`{needle}` is not at statement position"))
        };
        assert!(
            at_statement(claim) < at_statement(fetch),
            "check_if_update_available must spend the lockout claim before asking GitHub (#3934)"
        );
    }

    /// #5799: the cooldown is checked before any GitHub request and before
    /// the lockout claim.
    #[test]
    fn the_peer_signal_check_consults_the_cooldown_first() {
        let src = include_str!("auto_update.rs").replace("\r\n", "\n");
        let body = fn_body(&src, "pub async fn check_if_update_available(");
        let flat: String = body.split_whitespace().collect();
        let cooling = flat
            .find(concat!(
                "ifsuper::rollback::update_cooldown_pending(current_version).is_some(){",
                "tracing::debug!(\"Updatecheckskipped:anewerreleaseiscoolingdown(#5799)\");",
                "returnUpdateCheckResult::CoolingDown;}"
            ))
            .expect("the cooldown check");
        for later in [
            "should_attempt_update()",
            "claim_update_attempt()",
            "get_latest_version()",
        ] {
            assert!(cooling < flat.find(later).unwrap(), "before `{later}`");
        }
    }

    /// #5799: a locked-out node keeps its daily retry while a newer release
    /// cools down, whichever path claims.
    #[test]
    fn a_locked_out_node_keeps_its_retry_while_a_release_cools_down() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = lock_out(dir) + UPDATE_LOCKOUT_COOLDOWN;
        super::super::rollback::record_update_failure_at(dir, "0.2.141", "x", now, 0.5);
        assert_eq!(
            claim_update_attempt_unless_cooling_at(dir, "0.2.140", now).err(),
            Some(ClaimRefused::ReleaseCoolingDown)
        );
        assert!(
            !dir.join(LOCKOUT_RETRY_FILE).exists(),
            "the refusal spends nothing"
        );
        // Already on that release: nothing pending, the claim goes ahead.
        assert!(claim_update_attempt_unless_cooling_at(dir, "0.2.141", now).is_ok());
        // Not locked out: unaffected.
        let fresh = tempfile::tempdir().unwrap();
        super::super::rollback::record_update_failure_at(fresh.path(), "0.2.141", "x", now, 0.5);
        assert!(claim_update_attempt_unless_cooling_at(fresh.path(), "0.2.140", now).is_ok());
        // The public claim goes through this check.
        let src = include_str!("auto_update.rs").replace("\r\n", "\n");
        let flat: String = fn_body(&src, "pub fn claim_update_attempt(")
            .split_whitespace()
            .collect();
        assert!(flat.contains("claim_update_attempt_unless_cooling_at(&dir,env!(\"CARGO_PKG_VERSION\"),SystemTime::now(),)"));
    }

    /// The handshake-failure check must not spend a locked-out node's daily
    /// retry (#3934, the #6152 class): the helper it gates on says so exactly
    /// when the claim would write it.
    #[test]
    fn the_handshake_check_gate_sees_a_claim_that_would_spend_the_retry() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = SystemTime::now();
        assert!(
            !update_attempt_would_spend_retry_at(dir, "0.2.140", now),
            "not locked out: the claim is free"
        );
        let stamp = lock_out(dir);
        assert!(
            !update_attempt_would_spend_retry_at(dir, "0.2.140", stamp),
            "locked out within its cooldown: the claim is refused, nothing to spend"
        );
        let now = stamp + UPDATE_LOCKOUT_COOLDOWN + Duration::from_secs(3600);
        assert!(update_attempt_claimable_at(dir, "0.2.140", now));
        assert!(
            update_attempt_would_spend_retry_at(dir, "0.2.140", now),
            "locked out with its daily retry available: the claim would spend it"
        );
        assert!(
            !dir.join(LOCKOUT_RETRY_FILE).exists(),
            "asking spends nothing"
        );
    }

    /// The shared-state-directory wrappers for the claim act on it (here a
    /// per-thread temporary one, never the developer's real directory).
    #[test]
    fn the_claim_wrappers_act_on_the_state_dir() {
        let state = TestStateDir::new();
        assert!(update_attempt_claimable());
        let now = lock_out(state.path()) + UPDATE_LOCKOUT_COOLDOWN;
        assert!(
            !update_attempt_claimable(),
            "locked out, within the cooldown"
        );
        // Expire the lockout by its stamp: claimable, and the claim after
        // staging spends the retry in that directory.
        let stamp = (now - UPDATE_LOCKOUT_COOLDOWN * 2)
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        std::fs::File::options()
            .write(true)
            .open(state.path().join(UPDATE_FAILURES_FILE))
            .unwrap()
            .set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(stamp))
            .unwrap();
        assert!(update_attempt_claimable());
        assert!(claim_update_attempt_after_staging().is_ok());
        assert!(state.path().join(LOCKOUT_RETRY_FILE).exists());
        assert!(claim_update_attempt_after_staging().is_err(), "spent");
    }

    /// A locked-out node keeps its daily retry while the download budget is
    /// spent: the attempt could only be refused. A node that is not locked
    /// out spends nothing on a claim, so the budget does not matter to it.
    #[test]
    fn a_locked_out_node_keeps_its_retry_while_the_budget_is_spent() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let fresh = tempfile::tempdir().unwrap();
        let now = lock_out(dir) + UPDATE_LOCKOUT_COOLDOWN;
        for d in [dir, fresh.path()] {
            super::super::rollback::charge_download_bytes_at(
                d,
                super::super::rollback::DOWNLOAD_BYTES_PER_DAY,
                now,
            );
        }
        assert_eq!(
            claim_update_attempt_unless_cooling_at(dir, "0.2.140", now).err(),
            Some(ClaimRefused::DownloadBudgetSpent)
        );
        assert!(!update_attempt_claimable_at(dir, "0.2.140", now));
        assert!(!dir.join(LOCKOUT_RETRY_FILE).exists(), "nothing spent");
        assert!(claim_update_attempt_unless_cooling_at(fresh.path(), "0.2.140", now).is_ok());
        // Once the window resets, the retry is there.
        let later = now + Duration::from_secs(25 * 3600);
        assert!(claim_update_attempt_unless_cooling_at(dir, "0.2.140", later).is_ok());
    }

    /// #5799: the check the version-less triggers make before staging
    /// agrees with the claim and spends nothing, so a stay keeps a locked-out
    /// node's daily retry for the next real exit.
    #[test]
    fn checking_a_claim_spends_nothing_and_agrees_with_claiming() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = SystemTime::now();
        // Not locked out: claimable, nothing written.
        assert!(update_attempt_claimable_at(dir, "0.2.140", now));
        let now = lock_out(dir) + UPDATE_LOCKOUT_COOLDOWN;
        for _ in 0..3 {
            assert!(update_attempt_claimable_at(dir, "0.2.140", now));
        }
        assert!(
            !dir.join(LOCKOUT_RETRY_FILE).exists(),
            "checking spends nothing"
        );
        assert!(claim_update_attempt_unless_cooling_at(dir, "0.2.140", now).is_ok());
        assert!(dir.join(LOCKOUT_RETRY_FILE).exists());
        // Spent: both now refuse.
        assert!(!update_attempt_claimable_at(dir, "0.2.140", now));
        assert!(claim_update_attempt_unless_cooling_at(dir, "0.2.140", now).is_err());
        // A cooling release makes a locked-out node's retry wait, for both.
        let later = now + UPDATE_LOCKOUT_COOLDOWN;
        super::super::rollback::record_update_failure_at(dir, "0.2.141", "x", later, 0.5);
        assert!(!update_attempt_claimable_at(dir, "0.2.140", later));
        assert_eq!(
            claim_update_attempt_unless_cooling_at(dir, "0.2.140", later).err(),
            Some(ClaimRefused::ReleaseCoolingDown)
        );
    }

    /// #5799: while a release cools down the re-poll is pulled in to
    /// the cooldown's end plus up to 5 minutes, never pushed out, and calling
    /// it again changes nothing.
    #[test]
    fn the_repoll_waits_for_the_cooldown_not_a_whole_interval() {
        let now = std::time::Instant::now();
        let hour = Duration::from_secs(3600);
        let five = REPOLL_AFTER_COOLDOWN_JITTER;
        assert_eq!(five, Duration::from_secs(300));
        // 6 h away, cooldown ends in 1 h: pulled in to 1 h + jitter.
        for (rand, want) in [(0.0, hour), (0.5, hour + five / 2), (1.0, hour + five)] {
            assert_eq!(
                repoll_deadline_while_cooling(now + hour * 6, now, hour, rand),
                now + want
            );
        }
        // Already sooner than the cooldown's end (plus jitter): left alone.
        assert_eq!(
            repoll_deadline_while_cooling(now + hour / 2, now, hour, 0.0),
            now + hour / 2
        );
        assert_eq!(
            repoll_deadline_while_cooling(now + hour + five, now, hour, 0.0),
            now + hour + five
        );
        // Idempotent: a minute later, with a minute less left, a fresh sample
        // does not move it.
        let set = repoll_deadline_while_cooling(now + hour * 6, now, hour, 0.3);
        let minute = Duration::from_secs(60);
        assert_eq!(
            repoll_deadline_while_cooling(set, now + minute, hour - minute, 0.9),
            set
        );
    }

    #[test]
    fn an_overflowing_retry_stamp_is_ignored_not_a_panic() {
        // A corrupt or hand-edited stamp too large for SystemTime used to
        // panic in `UNIX_EPOCH + secs` on every update-check tick.
        let tmp = tempfile::tempdir().unwrap();
        let stamp = lock_out(tmp.path());
        std::fs::write(tmp.path().join(LOCKOUT_RETRY_FILE), u64::MAX.to_string()).unwrap();
        // Ignored, so the counter's own mtime governs.
        assert!(!should_attempt_update_at_time(tmp.path(), stamp));
        assert!(should_attempt_update_at_time(
            tmp.path(),
            stamp + UPDATE_LOCKOUT_COOLDOWN
        ));
        assert!(claim_update_attempt_at(tmp.path(), stamp + UPDATE_LOCKOUT_COOLDOWN).is_ok());
    }

    #[test]
    fn lockout_expiry_decision_edges() {
        let t0 = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
        let later = t0 + UPDATE_LOCKOUT_COOLDOWN;
        // No usable timestamp: stay shut.
        assert!(!lockout_expired(&[], later));
        // Exactly at the boundary it expires; one second short it does not.
        assert!(lockout_expired(&[t0], later));
        assert!(!lockout_expired(&[t0], later - Duration::from_secs(1)));
        // The LATER of the failure and the claimed retry counts.
        assert!(!lockout_expired(
            &[t0, t0 + Duration::from_secs(3600)],
            later
        ));
        // Slightly in the future (coarse mtime, a clock running ahead): NOT
        // expired. Treating it as expired reopened the gate at once.
        assert!(!lockout_expired(&[t0 + Duration::from_secs(2)], t0));
        assert!(!lockout_expired(&[later], t0));
        // More than a whole cooldown ahead is a bogus clock: ignored, and if
        // nothing plausible remains the lockout counts as expired...
        let bogus = later + Duration::from_secs(1);
        assert!(lockout_expired(&[bogus], t0));
        // ...but a plausible timestamp alongside it still governs.
        assert!(!lockout_expired(&[bogus, t0], t0 + Duration::from_secs(60)));
    }

    #[test]
    fn test_should_attempt_update_locks_out_after_max_failures() {
        // Core regression test for #3934: once MAX_UPDATE_FAILURES
        // consecutive failures accumulate, should_attempt_update must
        // return false so the child stops exiting 42 and the
        // spawn-update / exit-42 / backoff loop terminates.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();

        assert!(should_attempt_update_at(dir), "fresh state: no lockout");

        for _ in 0..MAX_UPDATE_FAILURES - 1 {
            record_update_failure_at(dir);
            assert!(
                should_attempt_update_at(dir),
                "below threshold still allowed"
            );
        }
        record_update_failure_at(dir);
        assert!(
            !should_attempt_update_at(dir),
            "MAX_UPDATE_FAILURES reached: auto-update must be disabled"
        );

        // A successful install clears the counter and re-enables updates.
        clear_update_failures_at(dir);
        assert!(
            should_attempt_update_at(dir),
            "after clear: updates re-enabled (manual install recovery)"
        );
    }

    #[test]
    fn test_update_failure_counter_persists_on_disk() {
        // The counter must survive process restarts: the child records a
        // failure via the wrapper's spawn_update_command result, then the
        // wrapper relaunches a fresh child. If the counter lived only in
        // memory the lockout would never fire.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();

        record_update_failure_at(dir);
        record_update_failure_at(dir);

        let on_disk = std::fs::read_to_string(dir.join(UPDATE_FAILURES_FILE))
            .expect("failure counter file should exist after recording");
        assert_eq!(on_disk.trim(), "2");
    }

    #[test]
    fn test_corrupt_counter_file_is_treated_as_max() {
        // Defensive invariant: a present-but-unparseable counter file
        // must be treated as MAX, not silently reset to 0. Otherwise an
        // AV tool (or any process) that truncates/corrupts the file
        // mid-write silently defeats the auto-update lockout and the
        // exit-42 loop becomes unbounded again (testing-review point
        // #5 on PR #3941).
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();

        // Non-numeric content: simulates corruption.
        std::fs::write(dir.join(UPDATE_FAILURES_FILE), "garbage").unwrap();
        assert_eq!(get_update_failure_count_at(dir), MAX_UPDATE_FAILURES);
        assert!(!should_attempt_update_at(dir));

        // Empty content: simulates truncated write.
        std::fs::write(dir.join(UPDATE_FAILURES_FILE), "").unwrap();
        assert_eq!(get_update_failure_count_at(dir), MAX_UPDATE_FAILURES);
        assert!(!should_attempt_update_at(dir));

        // Negative/overflow: parse failure → MAX.
        std::fs::write(dir.join(UPDATE_FAILURES_FILE), "-1").unwrap();
        assert_eq!(get_update_failure_count_at(dir), MAX_UPDATE_FAILURES);

        // Deleting the file is the explicit user recovery path.
        clear_update_failures_at(dir);
        assert_eq!(get_update_failure_count_at(dir), 0);
        assert!(should_attempt_update_at(dir));
    }

    #[test]
    fn test_check_if_update_available_does_not_clear_failure_counter() {
        // Regression test for the #3934 invariant that the PR fixed:
        // `check_if_update_available` MUST NOT call
        // `clear_update_failures()` in its `UpdateAvailable` arm. Before
        // the fix, that call wiped the counter on every peer-mismatch
        // GitHub check, so accumulated failures from previous install
        // attempts were erased before the MAX_UPDATE_FAILURES gate
        // could ever trigger, leaving the exit-42 loop unbounded.
        //
        // We look for call-syntax (`clear_update_failures(`) rather
        // than any textual occurrence, because the replacement comment
        // explaining why the call was removed legitimately mentions
        // the function by name. Strip line comments first so a comment
        // using the call-syntax form in example code would not trip us.
        let src = include_str!("auto_update.rs");
        let (_, after_fn_start) = src
            .split_once("pub async fn check_if_update_available(")
            .expect("check_if_update_available definition not found");
        let (body, _) = after_fn_start
            .split_once("\n}\n")
            .expect("could not locate end of check_if_update_available");
        let code_only: String = body
            .lines()
            .map(|line| line.split_once("//").map(|(c, _)| c).unwrap_or(line))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            !code_only.contains("clear_update_failures("),
            "check_if_update_available must not call clear_update_failures() — \
             doing so wipes the #3934 lockout counter on every peer-mismatch \
             GitHub check. Only a successful install (update.rs) or a verified \
             AlreadyUpToDate exit should clear failures."
        );
    }

    #[test]
    fn test_should_attempt_update_conservative_when_state_dir_missing() {
        // skeptical-review H2 on PR #3941: when state_dir() returns
        // None (e.g. Windows service account with no USERPROFILE), we
        // cannot persist failure state, so attempting auto-update
        // risks the same unbounded exit-42 loop that the per-file
        // counter is supposed to prevent. `should_attempt_update`
        // must return false in that case, not true.
        //
        // We exercise `should_attempt_update_at` against a path that
        // genuinely cannot be read (a file path used as if it were a
        // directory). `get_update_failure_count_at` treats
        // `read_to_string`-error as 0 (missing file), but
        // `should_attempt_update` at the public wrapper level uses
        // `unwrap_or(false)` for `state_dir() → None`. We pin that
        // source-level choice too.
        let src = include_str!("auto_update.rs");
        let (_, after_fn_start) = src
            .split_once("pub fn should_attempt_update() -> bool {")
            .expect("should_attempt_update definition not found");
        let (body, _) = after_fn_start
            .split_once('}')
            .expect("could not locate end of should_attempt_update");
        assert!(
            body.contains("unwrap_or(false)"),
            "should_attempt_update must fall back to `false` when state_dir \
             is unavailable — falling back to `true` allows the exit-42 loop \
             to run unbounded on Windows service accounts without USERPROFILE."
        );
    }

    #[test]
    fn test_detect_supervisor_status_marker_present() {
        // Issue #4580: the explicit FREENET_SUPERVISED marker (set by all three
        // supervisors on the network child) is positive evidence of a supervisor.
        let env = |key: &str| {
            if key == SUPERVISED_ENV_VAR {
                Some("1".to_string())
            } else {
                None
            }
        };
        assert_eq!(detect_supervisor_status(env), SupervisorStatus::Supervised);
    }

    #[test]
    fn test_detect_supervisor_status_invocation_id_is_unverified() {
        // systemd sets INVOCATION_ID for EVERY service instance, including custom
        // units / systemd-run that lack our exit-42 → `freenet update` hook. So a
        // bare INVOCATION_ID is only *unverified* supervision: we still warn (more
        // softly), rather than going fully quiet as if the update were guaranteed
        // to apply. This is the false-positive guard from the Codex review.
        let env = |key: &str| {
            if key == "INVOCATION_ID" {
                Some("a1b2c3d4".to_string())
            } else {
                None
            }
        };
        assert_eq!(
            detect_supervisor_status(env),
            SupervisorStatus::SupervisedUnverified
        );
    }

    #[test]
    fn test_detect_supervisor_status_marker_beats_invocation_id() {
        // When BOTH our authoritative marker and systemd's INVOCATION_ID are set
        // (the normal Freenet systemd-unit case), the marker wins and we report
        // the fully-quiet Supervised state.
        let env = |key: &str| match key {
            SUPERVISED_ENV_VAR => Some("1".to_string()),
            "INVOCATION_ID" => Some("a1b2c3d4".to_string()),
            _ => None,
        };
        assert_eq!(detect_supervisor_status(env), SupervisorStatus::Supervised);
    }

    #[test]
    fn test_detect_supervisor_status_unsupervised_when_absent() {
        // The whole point of #4580: a bare `freenet network` run has neither
        // signal and must be reported as Unsupervised so the loud warning fires
        // instead of silently exiting 42 with nothing to apply the update.
        let env = |_key: &str| None;
        assert_eq!(
            detect_supervisor_status(env),
            SupervisorStatus::Unsupervised
        );
    }

    #[test]
    fn test_detect_supervisor_status_empty_and_whitespace_are_not_evidence() {
        // An empty or whitespace-only value (e.g. `FREENET_SUPERVISED=`) must NOT
        // count as a supervisor — it would suppress the warning while leaving the
        // update unapplied, which is exactly the silent failure we are fixing.
        for value in ["", "   ", "\t", "\n"] {
            let env = move |key: &str| {
                if key == SUPERVISED_ENV_VAR || key == "INVOCATION_ID" {
                    Some(value.to_string())
                } else {
                    None
                }
            };
            assert_eq!(
                detect_supervisor_status(env),
                SupervisorStatus::Unsupervised,
                "value {value:?} must not count as supervisor evidence"
            );
        }
    }

    #[test]
    fn test_locked_out_update_check_is_loud() {
        // Source-scrape pin for #4580: when the failure lockout disables
        // auto-update, the skip MUST be operator-visible (warn!), not a silent
        // debug! line. A regression to debug! would re-hide the lockout (e.g.
        // a non-writable binary path) the issue calls out.
        let src = include_str!("auto_update.rs");
        let (_, after_fn_start) = src
            .split_once("pub async fn check_if_update_available(")
            .expect("check_if_update_available definition not found");
        let (_, after_guard) = after_fn_start
            .split_once("if !should_attempt_update() {")
            .expect("lockout guard not found");
        let (guard_body, _) = after_guard
            .split_once("return UpdateCheckResult::Skipped;")
            .expect("could not locate end of lockout guard");
        // Strip line comments so the explanatory comment (which itself mentions
        // "warn!"/"debug!") cannot satisfy the assertion — match only on code.
        let code_only: String = guard_body
            .lines()
            .map(|line| line.split_once("//").map(|(c, _)| c).unwrap_or(line))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            code_only.contains("tracing::warn!"),
            "the auto-update lockout skip must log at warn! level so a permanent \
             lockout is diagnosable (#4580), not silently dropped at debug!"
        );
    }

    #[test]
    fn test_github_poll_bucket_allows_initial_burst_then_caps() {
        // Fresh (missing) bucket starts full: the first CAPACITY polls at the
        // same instant are allowed, the next is denied (token-bucket cap).
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = 1_000_000u64;

        let cap = GITHUB_POLL_BUCKET_CAPACITY as u64;
        for i in 0..cap {
            assert!(
                try_consume_github_poll_at(dir, NODE_POLL_BUCKET_FILE, now),
                "poll {i} within capacity must be allowed"
            );
        }
        assert!(
            !try_consume_github_poll_at(dir, NODE_POLL_BUCKET_FILE, now),
            "poll beyond capacity at the same instant must be denied"
        );
    }

    #[test]
    fn test_github_poll_bucket_refills_over_time() {
        // After draining, one token returns per refill interval (and no more).
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let mut now = 2_000_000u64;

        let cap = GITHUB_POLL_BUCKET_CAPACITY as u64;
        for _ in 0..cap {
            assert!(try_consume_github_poll_at(dir, NODE_POLL_BUCKET_FILE, now));
        }
        assert!(
            !try_consume_github_poll_at(dir, NODE_POLL_BUCKET_FILE, now),
            "drained"
        );

        // Half a refill interval: still not enough for a whole token.
        now += (GITHUB_POLL_REFILL_SECS as u64) / 2;
        assert!(
            !try_consume_github_poll_at(dir, NODE_POLL_BUCKET_FILE, now),
            "half a refill interval is < 1 token"
        );

        // A full refill interval from the last write: exactly one token back.
        now += GITHUB_POLL_REFILL_SECS as u64;
        assert!(
            try_consume_github_poll_at(dir, NODE_POLL_BUCKET_FILE, now),
            "one refill interval should grant exactly one token"
        );
        assert!(
            !try_consume_github_poll_at(dir, NODE_POLL_BUCKET_FILE, now),
            "only one token should have refilled"
        );
    }

    /// State as 0.2.177 left it (formats copied from that release's source,
    /// the bucket from a real 0.2.177 run), plus the temporaries it could
    /// leave behind under the names the new writers use. Every writer the
    /// updater and the node use must still succeed over it.
    #[cfg(unix)]
    #[test]
    fn writers_succeed_over_state_left_by_0_2_177() {
        use super::super::rollback as rb;
        let state = TestStateDir::new();
        let dir = state.path().to_path_buf();
        let pid = std::process::id();
        let seed = |name: &str, body: &str| fs::write(dir.join(name), body).unwrap();
        seed("known_bad_version", "0.2.176\n");
        seed(
            "install_failures.json",
            r#"{"version":"0.2.176","count":3}"#,
        );
        seed(
            "update_cooldown.json",
            r#"{"version":"0.2.178","failures":2,"failed_at_unix":1797000000,"retry_at_unix":1797007200,"last_error":"x"}"#,
        );
        seed(
            "download_budget.json",
            r#"{"window_start_unix":1797000000,"bytes":123}"#,
        );
        seed(UPDATE_FAILURES_FILE, "2");
        seed(LOCKOUT_RETRY_FILE, "1797000000");
        seed(LAST_UPDATE_CHECK_FILE, "");
        seed(UPDATE_BACKOFF_FILE, "300");
        seed(GITHUB_COOLDOWN_FILE, "1797100000");
        seed(NODE_POLL_BUCKET_FILE, "7 1797112419");
        seed(INSTALL_POLL_BUCKET_FILE, "7 1797112419");
        seed(
            "running_node.json",
            r#"{"version":"0.2.177","invocation_id":"0123456789abcdef0123456789abcdef","started_at_unix":1797000000}"#,
        );
        // Temporaries a killed 0.2.177 process (or this one's predecessor,
        // with the same pid) left behind, under every name a writer uses.
        for name in [
            "update_cooldown.json",
            "download_budget.json",
            UPDATE_FAILURES_FILE,
            LOCKOUT_RETRY_FILE,
            LAST_UPDATE_CHECK_FILE,
            UPDATE_BACKOFF_FILE,
            GITHUB_COOLDOWN_FILE,
            NODE_POLL_BUCKET_FILE,
            INSTALL_POLL_BUCKET_FILE,
            "running_node.json",
        ] {
            for seq in 0..4 {
                seed(&format!(".{name}.{pid}.{seq}.tmp"), "stale");
            }
        }
        for name in [
            ".known_bad_version.tmp",
            ".install_failures.json.tmp",
            ".update_probation.json.tmp",
            "known_good_binary.tmp",
        ] {
            seed(name, "stale");
        }
        // Read-only files, as a root-run updater or a restrictive umask leaves
        // them.
        {
            use std::os::unix::fs::PermissionsExt;
            for name in [
                "update_cooldown.json",
                UPDATE_FAILURES_FILE,
                GITHUB_COOLDOWN_FILE,
            ] {
                fs::set_permissions(dir.join(name), fs::Permissions::from_mode(0o444)).unwrap();
            }
        }
        let now = SystemTime::now();
        let now_secs = now
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_secs();

        // Updater and rollback records.
        assert!(rb::pin_known_bad_at(&dir, "0.2.178").is_ok());
        assert_eq!(rb::read_known_bad_at(&dir).as_deref(), Some("0.2.178"));
        rb::record_install_failure_at(&dir, "0.2.176");
        assert_eq!(rb::read_install_failures_at(&dir).unwrap().count, 4);
        assert_eq!(
            rb::record_update_failure_at(&dir, "0.2.178", "e", now, 0.5),
            Some(3)
        );
        rb::charge_download_bytes_at(&dir, 10, now);
        assert!(
            rb::record_running_node_at(
                &dir,
                "0.2.177",
                "fedcba9876543210fedcba9876543210",
                now_secs
            )
            .is_ok()
        );
        let bin = dir.join("freenet-bin");
        fs::write(&bin, b"binary").unwrap();
        let meta = rb::capture_known_good_at(&dir, &bin).expect("known-good capture");
        assert!(rb::begin_probation_at(&dir, "0.2.178", "0.2.177", &bin, &meta).is_ok());
        assert!(rb::read_probation_at(&dir).is_some());

        // Node and poll records.
        record_update_failure_at(&dir);
        assert_eq!(
            fs::read_to_string(dir.join(UPDATE_FAILURES_FILE)).unwrap(),
            "3"
        );
        assert!(record_lockout_retry(&dir, now).is_ok());
        record_check_time();
        increase_backoff();
        record_github_cooldown_at(&dir, None, now_secs);
        assert!(github_cooldown_remaining_at(&dir, now_secs).is_some());
        assert!(try_consume_github_poll_at(
            &dir,
            NODE_POLL_BUCKET_FILE,
            now_secs
        ));
        assert!(try_consume_github_poll_at(
            &dir,
            INSTALL_POLL_BUCKET_FILE,
            now_secs
        ));
        assert!(get_last_check_time().is_some());
    }

    #[cfg(unix)]
    #[test]
    fn the_poll_bucket_write_replaces_a_symlink_instead_of_following_it() {
        let tmp = tempfile::tempdir().unwrap();
        let victim = tmp.path().join("victim");
        fs::write(&victim, b"precious").unwrap();
        std::os::unix::fs::symlink(&victim, tmp.path().join(INSTALL_POLL_BUCKET_FILE)).unwrap();

        write_github_poll_bucket_at(
            tmp.path(),
            INSTALL_POLL_BUCKET_FILE,
            &GithubPollBucket {
                tokens: 1.0,
                updated_unix: 5,
            },
        )
        .unwrap();
        assert_eq!(fs::read(&victim).unwrap(), b"precious");
        let bucket = tmp.path().join(INSTALL_POLL_BUCKET_FILE);
        assert!(fs::symlink_metadata(&bucket).unwrap().is_file());
        assert_eq!(fs::read_to_string(bucket).unwrap(), "1 5");
    }

    #[test]
    fn production_code_has_no_in_place_state_writes() {
        // `fs::write` follows a symlink at the state file's name; every state
        // write goes through `atomic_write_record`.
        let src = include_str!("auto_update.rs").replace("\r\n", "\n");
        let production = src
            .split_once(concat!("#[cfg(test)]\n", "mod tests {"))
            .unwrap()
            .0;
        assert!(
            !production.contains(concat!("fs::", "write(")),
            "use rollback::atomic_write_record for state files"
        );
    }

    #[cfg(unix)]
    #[test]
    fn state_files_replace_a_symlink_instead_of_following_it() {
        let state = TestStateDir::new();
        let dir = state.path().to_path_buf();
        let victim = dir.join("victim");
        fs::write(&victim, b"precious").unwrap();
        for name in [
            LAST_UPDATE_CHECK_FILE,
            UPDATE_BACKOFF_FILE,
            GITHUB_COOLDOWN_FILE,
            LOCKOUT_RETRY_FILE,
            UPDATE_FAILURES_FILE,
        ] {
            std::os::unix::fs::symlink(&victim, dir.join(name)).unwrap();
        }
        record_check_time();
        increase_backoff();
        record_github_cooldown_at(&dir, None, 1_000);
        let _claim = record_lockout_retry(&dir, SystemTime::now());
        record_update_failure_at(&dir);
        assert_eq!(fs::read(&victim).unwrap(), b"precious");
        for name in [
            LAST_UPDATE_CHECK_FILE,
            UPDATE_BACKOFF_FILE,
            GITHUB_COOLDOWN_FILE,
            LOCKOUT_RETRY_FILE,
            UPDATE_FAILURES_FILE,
        ] {
            let meta = fs::symlink_metadata(dir.join(name)).unwrap();
            assert!(meta.is_file(), "{name} was replaced by a regular file");
        }
    }

    #[test]
    fn diagnostics_report_an_expired_install_gate_as_not_gated() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        for _ in 0..super::super::rollback::INSTALL_FAILURE_GATE_THRESHOLD {
            super::super::rollback::record_install_failure_at(dir, "0.2.90");
        }
        let now = SystemTime::now();
        let gated =
            |at: SystemTime| update_state_summary_at(dir, at, false)["install_gated"].clone();
        assert_eq!(gated(now), serde_json::json!(true));
        let later = now
            + super::super::rollback::INSTALL_FAILURE_GATE_TTL
            + std::time::Duration::from_secs(60);
        assert_eq!(gated(later), serde_json::json!(false));
    }

    #[test]
    fn test_github_poll_bucket_refill_is_capped_at_capacity() {
        // A long idle period cannot accumulate more than CAPACITY tokens (no
        // unbounded credit that would let a later burst exceed the cap).
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = 3_000_000u64;

        // Seed an empty bucket, then jump far into the future.
        write_github_poll_bucket_at(
            dir,
            NODE_POLL_BUCKET_FILE,
            &GithubPollBucket {
                tokens: 0.0,
                updated_unix: now,
            },
        )
        .unwrap();
        let far_future = now + (GITHUB_POLL_REFILL_SECS as u64) * 10_000;

        let cap = GITHUB_POLL_BUCKET_CAPACITY as u64;
        for _ in 0..cap {
            assert!(try_consume_github_poll_at(
                dir,
                NODE_POLL_BUCKET_FILE,
                far_future
            ));
        }
        assert!(
            !try_consume_github_poll_at(dir, NODE_POLL_BUCKET_FILE, far_future),
            "refill must be capped at CAPACITY regardless of idle time"
        );
    }

    #[test]
    fn test_github_poll_bucket_denies_on_corrupt_file() {
        // A corrupt/unparseable bucket must FAIL CLOSED (deny) so a torn write
        // cannot be used to reset the limiter to full and bypass it.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        std::fs::write(dir.join(NODE_POLL_BUCKET_FILE), "not-a-bucket").unwrap();

        assert!(
            !try_consume_github_poll_at(dir, NODE_POLL_BUCKET_FILE, 4_000_000),
            "corrupt bucket must deny the poll"
        );

        // And it self-heals to an empty-but-valid bucket: a poll one refill
        // interval later is allowed again (never a free token from the corrupt
        // state).
        assert!(matches!(
            read_github_poll_bucket_at(dir, NODE_POLL_BUCKET_FILE),
            BucketRead::Present(_)
        ));
        assert!(try_consume_github_poll_at(
            dir,
            NODE_POLL_BUCKET_FILE,
            4_000_000 + GITHUB_POLL_REFILL_SECS as u64
        ));
    }

    #[test]
    fn test_github_poll_bucket_nan_and_negative_are_corrupt() {
        // Non-finite / negative token counts must be rejected as corrupt rather
        // than trusted (a NaN compares false everywhere and could bypass the cap).
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        for bad in ["NaN 100", "inf 100", "-1 100", "5", "5 notanint"] {
            std::fs::write(dir.join(NODE_POLL_BUCKET_FILE), bad).unwrap();
            assert_eq!(
                read_github_poll_bucket_at(dir, NODE_POLL_BUCKET_FILE),
                BucketRead::Corrupt,
                "{bad:?} must read as corrupt"
            );
        }
    }

    #[test]
    fn test_github_poll_bucket_backwards_clock_gives_no_credit() {
        // A backwards clock (suspend/resume, NTP step) must never credit tokens.
        let prev = GithubPollBucket {
            tokens: 0.0,
            updated_unix: 5_000_000,
        };
        let (next, allowed) = github_poll_bucket_step(
            Some(prev),
            4_000_000, // earlier than updated_unix
            GITHUB_POLL_BUCKET_CAPACITY,
            GITHUB_POLL_REFILL_SECS,
        );
        assert!(
            !allowed,
            "no token should be available after a backwards clock"
        );
        assert_eq!(next.tokens, 0.0, "no negative-time credit");
        // Critically: the stored timestamp must NOT rewind, or a later forward
        // step would grant credit for already-elapsed time (Codex finding).
        assert_eq!(
            next.updated_unix, 5_000_000,
            "stored timestamp must not move backwards"
        );
    }

    #[test]
    fn test_github_poll_bucket_dip_then_recover_grants_no_credit() {
        // End-to-end: drain the bucket at T, dip the clock back by a full refill
        // interval (denied, no credit), then return to T. The recovery must NOT
        // grant a refill token for the window that elapsed before the dip.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let t = 10_000_000u64;

        let cap = GITHUB_POLL_BUCKET_CAPACITY as u64;
        for _ in 0..cap {
            assert!(try_consume_github_poll_at(dir, NODE_POLL_BUCKET_FILE, t));
        }
        assert!(
            !try_consume_github_poll_at(dir, NODE_POLL_BUCKET_FILE, t),
            "drained at T"
        );

        // Clock dips back a full refill interval.
        assert!(
            !try_consume_github_poll_at(
                dir,
                NODE_POLL_BUCKET_FILE,
                t - GITHUB_POLL_REFILL_SECS as u64
            ),
            "still empty during the backwards dip"
        );
        // Clock returns to T: must NOT have been credited a token by the dip.
        assert!(
            !try_consume_github_poll_at(dir, NODE_POLL_BUCKET_FILE, t),
            "returning to T must not grant credit for pre-dip time"
        );
        // A genuine refill interval PAST the high-water mark does grant one token.
        assert!(try_consume_github_poll_at(
            dir,
            NODE_POLL_BUCKET_FILE,
            t + GITHUB_POLL_REFILL_SECS as u64
        ));
    }

    #[test]
    fn a_poll_bucket_dated_far_in_the_future_reads_as_absent() {
        // #5974: a bucket stamped more than one refill interval ahead (a clock
        // that was wrong when it was written, or stepped back since) used to
        // refill nothing until the wall clock caught up, which could be years.
        // It now reads as absent, i.e. full, which is what deleting it gives.
        // Both buckets go through the same code; check both.
        let refill = GITHUB_POLL_REFILL_SECS as u64;
        for file in [NODE_POLL_BUCKET_FILE, INSTALL_POLL_BUCKET_FILE] {
            let tmp = tempfile::tempdir().unwrap();
            let dir = tmp.path();
            let now = 20_000_000u64;
            write_github_poll_bucket_at(
                dir,
                file,
                &GithubPollBucket {
                    tokens: 0.0,
                    updated_unix: now + refill * 1000,
                },
            )
            .unwrap();
            assert!(
                try_consume_github_poll_at(dir, file, now),
                "{file}: a far-future bucket must not block polling"
            );
            // The replacement is dated now, so the limit applies again from
            // here: a full bucket's worth, then denied.
            for _ in 1..GITHUB_POLL_BUCKET_CAPACITY as u64 {
                assert!(try_consume_github_poll_at(dir, file, now));
            }
            assert!(!try_consume_github_poll_at(dir, file, now), "{file}");
        }
    }

    #[test]
    fn a_poll_bucket_just_over_one_refill_ahead_is_reset() {
        // One second past the threshold: reset to a full bucket dated now.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = 31_000_000u64;
        let refill = GITHUB_POLL_REFILL_SECS as u64;
        write_github_poll_bucket_at(
            dir,
            NODE_POLL_BUCKET_FILE,
            &GithubPollBucket {
                tokens: 0.0,
                updated_unix: now + refill + 1,
            },
        )
        .unwrap();
        assert!(try_consume_github_poll_at(dir, NODE_POLL_BUCKET_FILE, now));
        assert_eq!(
            read_github_poll_bucket_at(dir, NODE_POLL_BUCKET_FILE),
            BucketRead::Present(GithubPollBucket {
                tokens: GITHUB_POLL_BUCKET_CAPACITY - 1.0,
                updated_unix: now,
            })
        );
    }

    #[test]
    fn a_dip_of_more_than_one_refill_then_recovery_allows_at_most_two_bursts() {
        // Documents the allowance #5974 adds: a backwards step of more than 600 s
        // resets the bucket (up to capacity polls at the dip), and the return to
        // the original time adds at most the refill for the dip's width, capped
        // at capacity. Never more than 2 * capacity in total for this one
        // backward step (each further step of more than 600 s grants a fresh
        // bucket), and the limit holds again right after.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let t = 40_000_000u64;
        let cap = GITHUB_POLL_BUCKET_CAPACITY as u64;
        let refill = GITHUB_POLL_REFILL_SECS as u64;
        for _ in 0..cap {
            assert!(try_consume_github_poll_at(dir, NODE_POLL_BUCKET_FILE, t));
        }
        assert!(!try_consume_github_poll_at(dir, NODE_POLL_BUCKET_FILE, t));

        // Dip by far more than one refill: a fresh bucket's worth is allowed.
        let dip = t - 100 * refill;
        let mut allowed = 0;
        while try_consume_github_poll_at(dir, NODE_POLL_BUCKET_FILE, dip) {
            allowed += 1;
            assert!(allowed <= cap, "more than capacity at the dip");
        }
        assert_eq!(allowed, cap);

        // Return to t: the bucket is dated `dip`, so the 100 refills of elapsed
        // time cap out at capacity.
        let mut back = 0;
        while try_consume_github_poll_at(dir, NODE_POLL_BUCKET_FILE, t) {
            back += 1;
            assert!(back <= cap, "more than capacity on return");
        }
        assert_eq!(back, cap);
        assert!(!try_consume_github_poll_at(dir, NODE_POLL_BUCKET_FILE, t));
    }

    #[test]
    fn a_poll_bucket_at_most_one_refill_ahead_is_still_trusted() {
        // The boundary: a stamp exactly one refill interval ahead is a clock
        // that is a little off, not a bogus one. It is kept, and an empty
        // bucket stays empty, so a small backwards step grants nothing.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = 30_000_000u64;
        let refill = GITHUB_POLL_REFILL_SECS as u64;
        write_github_poll_bucket_at(
            dir,
            NODE_POLL_BUCKET_FILE,
            &GithubPollBucket {
                tokens: 0.0,
                updated_unix: now + refill,
            },
        )
        .unwrap();
        assert!(!try_consume_github_poll_at(dir, NODE_POLL_BUCKET_FILE, now));
    }

    #[test]
    fn test_github_poll_bucket_missing_is_full_not_denied() {
        // Regression guard: a legitimately-absent bucket (first boot) must NOT be
        // treated like a corrupt one — the first real poll has to go through, or
        // a fresh node could never detect an update.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        assert_eq!(
            read_github_poll_bucket_at(dir, NODE_POLL_BUCKET_FILE),
            BucketRead::Missing
        );
        assert!(
            try_consume_github_poll_at(dir, NODE_POLL_BUCKET_FILE, 6_000_000),
            "first poll on a fresh node must be allowed"
        );
    }

    #[cfg(unix)]
    #[test]
    fn test_github_poll_bucket_fails_closed_when_unpersistable() {
        // Codex P2: if the post-consume state cannot be persisted (read-only /
        // full state dir), the poll must be DENIED — otherwise a missing bucket
        // would read as full on every restart and grant an unbounded burst,
        // failing open. Make the dir read-only so the write fails.
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let orig = std::fs::metadata(dir).unwrap().permissions();
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o555)).unwrap();

        let allowed = try_consume_github_poll_at(dir, NODE_POLL_BUCKET_FILE, 8_000_000);

        // Restore perms before asserting so tempdir cleanup always works.
        std::fs::set_permissions(dir, orig).unwrap();
        assert!(
            !allowed,
            "an unpersistable consume must deny (fail closed), not allow"
        );
    }

    #[test]
    fn test_rate_limited_poll_does_not_record_check_time_or_grow_backoff() {
        // Source pin (#4073 Codex): a token-denied poll must not advance the
        // last-check timestamp or grow the backoff, or the backoff gate would
        // mask `RateLimited` as a plain `Skipped` on the next tick (which can
        // still trigger the gateway-trust exit 42). So: (a) record_check_time()
        // must NOT be called unconditionally before the get_latest_version match,
        // and (b) the RateLimited arm must call neither record_check_time nor
        // increase_backoff.
        let src = include_str!("auto_update.rs");
        let (_, body) = src
            .split_once("pub async fn check_if_update_available(")
            .expect("check_if_update_available not found");

        // (a) Between the backoff gate and the match there must be no
        // unconditional record_check_time().
        let gate = body
            .find("if !should_check_for_update(current_backoff) {")
            .expect("backoff gate not found");
        let match_pos = body
            .find("match get_latest_version().await {")
            .expect("get_latest_version match not found");
        let between = &body[gate..match_pos];
        // strip line comments so the explanatory NOTE mentioning the function name
        // doesn't trip the check
        let between_code: String = between
            .lines()
            .map(|l| l.split_once("//").map(|(c, _)| c).unwrap_or(l))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            !between_code.contains("record_check_time()"),
            "record_check_time() must NOT run unconditionally before the poll — a \
             rate-limited poll would then advance the backoff gate and mask RateLimited"
        );

        // (b) The RateLimited arm must not record a check time or grow backoff.
        let (_, rl_arm) = body
            .split_once("e.downcast_ref::<RateLimitedError>().is_some() =>")
            .expect("RateLimited arm not found");
        let (rl_body, _) = rl_arm
            .split_once("UpdateCheckResult::RateLimited")
            .expect("RateLimited arm body not found");
        let rl_code: String = rl_body
            .lines()
            .map(|l| l.split_once("//").map(|(c, _)| c).unwrap_or(l))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            !rl_code.contains("record_check_time(") && !rl_code.contains("increase_backoff("),
            "the RateLimited arm must not record a check time or grow backoff"
        );
    }

    /// The compile worker is this binary re-run with a hidden argument, so
    /// `run_compile_worker_if_requested()` must be the first statement of
    /// `main`, before logging or any config build: it is also what records that
    /// this binary can serve as a worker, and without it the default
    /// `compile-isolation` mode silently runs as `off` (see `compile_worker.rs`).
    /// Comment lines are skipped, so commenting the call out fails this pin.
    #[test]
    fn compile_worker_entry_point_is_the_first_statement_of_main() {
        let src = include_str!("../freenet.rs").replace("\r\n", "\n");
        let body = fn_body(&src, "fn main() {");
        let first = body
            .lines()
            .map(str::trim)
            .find(|l| !l.is_empty() && !l.starts_with("//"))
            .expect("main has a statement");
        assert_eq!(
            first, "freenet::run_compile_worker_if_requested();",
            "the first statement of main must be the compile worker entry point"
        );
    }

    /// Slice out a function body: from `signature` to the function's closing
    /// brace (the next `\n}\n`, i.e. a `}` at column 0).
    ///
    /// **Why this exists.** A source-scrape pin that scopes itself with a bare
    /// `split_once(anchor)` is only scoped by luck. If the anchor later moves
    /// out of the function, `split_once` does not fail — it silently matches a
    /// LATER occurrence, very often the pin's own string literal down in the
    /// test module. The "scoped" region then balloons to the rest of the file
    /// and the assertion passes vacuously, because somewhere in those thousands
    /// of lines the searched-for symbol certainly appears.
    ///
    /// That is not hypothetical. #5102 moved `reqwest::Client::builder()` out of
    /// `get_latest_version` into `fetch_latest_release_tag`, and
    /// `test_get_latest_version_consults_rate_limit_bucket` — which anchored on
    /// exactly that string — silently became vacuous: deleting the
    /// `try_consume_node_poll()` guard entirely still passed. The #4073 bound
    /// was left with no regression protection at all, and it shipped that way.
    ///
    /// Bounding to the function body converts that silent pass into a LOUD
    /// failure: a moved anchor is no longer inside the body, so the caller's
    /// `.expect()` panics.
    ///
    /// **Only valid for free functions at column 0.** The end anchor is the first
    /// `\n}\n`, which for a method inside an `impl` is the *impl block's* closing
    /// brace — silently returning every sibling method (measured: `run_async` and
    /// `download_and_install` in `update.rs` each balloon to the whole ~650-line
    /// `impl UpdateCommand`). The assertion below rejects that outright rather
    /// than returning a wrong answer.
    ///
    /// **Prefer a cross-file scrape where possible.** A pin living in
    /// `auto_update.rs` that scrapes `update.rs` cannot be satisfied by its own
    /// assertion literal at all — a structural guarantee rather than a check
    /// somebody has to remember.
    fn fn_body<'a>(src: &'a str, signature: &str) -> &'a str {
        let at = src
            .find(signature)
            .unwrap_or_else(|| panic!("definition not found: {signature}"));
        // Only valid for FREE functions at column 0. A method's closing brace is
        // indented, so the first `\n}\n` after it is the enclosing `impl`'s —
        // which silently balloons the region across every sibling method (all six
        // methods of `impl UpdateCommand` slice to the same ~650-line block) and
        // is invisible to the `#[cfg(test)]` detector below. Refuse rather than
        // return a wrong answer.
        // The failure that caused #5103 was the ANCHOR falling through into the
        // test module and matching the pin's own string literal. The
        // `#[cfg(test)]` check below cannot see that case — by then the region
        // starts *after* the attribute, so it is never inside it. Catch it here
        // instead, by position.
        // Matched at COLUMN 0 and followed by `mod `, i.e. the real test-module
        // attribute — not any mention of it. Searching for the bare string found
        // a DOC COMMENT in production code that discusses `#[cfg(test)]`, placing
        // the "test module" hundreds of lines before the function being scraped
        // and failing every pin in this file. That is the same naive-substring
        // mistake this whole helper exists to catch, committed inside the check
        // itself; it stayed hidden until a later PR happened to write that phrase
        // into a doc comment.
        // `.expect`, not `if let`: a pattern that stops matching (a one-line
        // `#[cfg(test)] mod tests {`, an intervening attribute, `pub mod tests`,
        // CRLF) would otherwise skip the check entirely and leave every pin
        // silently unguarded — a fail-OPEN inside the guard whose whole purpose
        // is to stop things failing open. Refuse rather than verify nothing.
        let tests_at = src
            .find("\n#[cfg(test)]\nmod ")
            .map(|i| i + 1)
            .expect("test module not located — this guard cannot verify anything");
        assert!(
            at < tests_at,
            "`{signature}` matched inside the test module — this pin is \
             scraping its own source and would pass vacuously"
        );
        assert!(
            at == 0 || src.as_bytes()[at - 1] == b'\n',
            "fn_body only supports column-0 free functions; `{signature}` is \
             indented (a method?), where the `\\n}}\\n` end-anchor would slice to \
             the end of the enclosing impl instead"
        );
        let after = &src[at + signature.len()..];
        let (body, _) = after
            .split_once("\n}\n")
            .unwrap_or_else(|| panic!("could not locate end of: {signature}"));
        // Vacuity detector: a correctly-bounded function body can never contain
        // the test-module attribute. If it does, the `\n}\n` search ran past the
        // function and this pin is measuring the whole file.
        assert!(
            // Anchored like the check above. A bare `contains` would false-panic
            // on a doc comment inside the scraped body that merely mentions
            // `#[cfg(test)]` — the same naive-substring mistake, from the other
            // direction, and the one that actually bit this file.
            !body.contains("\n#[cfg(test)]\nmod "),
            "scoped region for `{signature}` escaped into the test module — this \
             pin would pass vacuously"
        );
        body
    }

    #[test]
    fn test_get_latest_version_consults_rate_limit_bucket() {
        // Source pin: the in-node GitHub fetch MUST gate on the persistent token
        // bucket at its top, or the loop's GitHub spam is unbounded again (#4073).
        //
        // Anchored on `fetch_latest_release_tag(` — the call that actually
        // reaches GitHub since #5102 — and scoped with `fn_body` so that a future
        // move of that call out of this function fails loudly instead of
        // silently voiding the pin (see `fn_body`, and the incident it records).
        let body = fn_body(
            include_str!("auto_update.rs"),
            "async fn get_latest_version() -> Result<String> {",
        );
        let (head, _) = body
            .split_once("fetch_latest_release_tag(")
            .expect("get_latest_version must reach GitHub via fetch_latest_release_tag");
        assert!(
            head.contains("try_consume_node_poll()"),
            "get_latest_version must consume a rate-limit token before hitting GitHub"
        );
    }

    #[test]
    fn test_node_and_install_buckets_are_independent() {
        // Codex P1: the node and installer must NOT share a bucket. Draining the
        // node bucket completely must leave the install bucket untouched, so the
        // node (which always polls first in a restart cycle) can never starve the
        // supervisor-side installer of the token it needs to actually update.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = 7_500_000u64;

        // Drain the node bucket to empty.
        let cap = GITHUB_POLL_BUCKET_CAPACITY as u64;
        for _ in 0..cap {
            assert!(try_consume_github_poll_at(dir, NODE_POLL_BUCKET_FILE, now));
        }
        assert!(
            !try_consume_github_poll_at(dir, NODE_POLL_BUCKET_FILE, now),
            "node bucket drained"
        );

        // The install bucket is still full — the installer is not starved.
        for _ in 0..cap {
            assert!(
                try_consume_github_poll_at(dir, INSTALL_POLL_BUCKET_FILE, now),
                "install bucket must be unaffected by node-bucket drain"
            );
        }
    }

    #[test]
    fn test_installer_probe_consults_install_bucket() {
        // Source pin: the supervisor-side installer fetch must gate on the
        // SEPARATE install bucket (not the node bucket), so the node cannot
        // starve it (#4073 Codex P1).
        //
        // Renamed with the #5102 split of `get_latest_release` into
        // `probe_latest_tag` (quota-free tag probe, runs every invocation) and
        // `fetch_release_assets` (REST, runs only on a real install). The token
        // must be spent on the PROBE: that is the call every invocation makes, so
        // it is the one that bounds a restart loop. Gating only the asset fetch
        // would leave the crash-loop path unbounded.
        let body = fn_body(include_str!("update.rs"), "async fn probe_latest_tag(");
        let (head, _) = body
            .split_once("fetch_latest_release_tag(")
            .expect("probe_latest_tag must reach GitHub via fetch_latest_release_tag");
        assert!(
            head.contains("try_consume_install_poll()"),
            "probe_latest_tag must consume an INSTALL-bucket token before hitting GitHub"
        );
    }

    #[test]
    fn test_backoff_constants() {
        // Verify backoff progression: 1m -> 2m -> 4m -> 8m -> 16m -> 32m -> 64m (capped to 60m)
        assert_eq!(INITIAL_BACKOFF, Duration::from_secs(60));
        assert_eq!(MAX_BACKOFF, Duration::from_secs(3600));

        // Doubling 60 six times: 60 -> 120 -> 240 -> 480 -> 960 -> 1920 -> 3840 (capped to 3600)
        let mut backoff = INITIAL_BACKOFF;
        for _ in 0..6 {
            backoff = std::cmp::min(backoff * 2, MAX_BACKOFF);
        }
        assert_eq!(backoff, MAX_BACKOFF);
    }

    #[test]
    fn test_jittered_repoll_interval_bounds() {
        // For ANY rand_unit in [0,1], the jittered interval must stay within
        // ±UPDATE_REPOLL_JITTER_FRACTION of the base. The rate-limit and
        // thundering-herd reasoning both depend on this property holding.
        let base = UPDATE_REPOLL_INTERVAL;
        let frac = UPDATE_REPOLL_JITTER_FRACTION;
        let min = base.mul_f64(1.0 - frac);
        let max = base.mul_f64(1.0 + frac);
        for i in 0..=100 {
            let rand_unit = i as f64 / 100.0;
            let got = jittered_repoll_interval(base, frac, rand_unit);
            assert!(
                got >= min && got <= max,
                "rand_unit={rand_unit}: {got:?} not in [{min:?}, {max:?}]"
            );
        }
    }

    #[test]
    fn test_jittered_repoll_interval_endpoints_and_midpoint() {
        // Exact mapping at the three reference points (1000s base, ±25%).
        let base = Duration::from_secs(1000);
        assert_eq!(
            jittered_repoll_interval(base, 0.25, 0.0),
            Duration::from_secs(750)
        );
        assert_eq!(
            jittered_repoll_interval(base, 0.25, 0.5),
            Duration::from_secs(1000)
        );
        assert_eq!(
            jittered_repoll_interval(base, 0.25, 1.0),
            Duration::from_secs(1250)
        );
    }

    #[test]
    fn test_jittered_repoll_interval_deterministic() {
        // Same inputs -> same output. The function must have no hidden global
        // state, so a test can pin it without a clock or RNG.
        let a = jittered_repoll_interval(UPDATE_REPOLL_INTERVAL, 0.25, 0.37);
        let b = jittered_repoll_interval(UPDATE_REPOLL_INTERVAL, 0.25, 0.37);
        assert_eq!(a, b);
    }

    #[test]
    fn test_jittered_repoll_interval_clamps_out_of_range_inputs() {
        let base = Duration::from_secs(1000);
        // rand_unit is clamped to [0,1].
        assert_eq!(
            jittered_repoll_interval(base, 0.25, -5.0),
            jittered_repoll_interval(base, 0.25, 0.0)
        );
        assert_eq!(
            jittered_repoll_interval(base, 0.25, 5.0),
            jittered_repoll_interval(base, 0.25, 1.0)
        );
        // jitter_fraction is clamped to [0,1]: a frac of 9.0 behaves as 1.0, so
        // the factor range is [0, 2].
        assert_eq!(
            jittered_repoll_interval(base, 9.0, 0.0),
            Duration::from_secs(0)
        );
        assert_eq!(
            jittered_repoll_interval(base, 9.0, 1.0),
            Duration::from_secs(2000)
        );
    }

    #[test]
    fn test_repoll_interval_is_under_github_rate_limit() {
        // Keeps the periodic re-poll infrequent in absolute terms.
        //
        // NOTE (#5102): the "60x safety margin" this test originally claimed was
        // measured against the WRONG denominator. GitHub's 60 req/hr limit is
        // per SOURCE IP and *collective* — every node behind the same NAT/CGNAT
        // or VPN exit, plus every unrelated tool on that IP, draws from one
        // shared 60. A per-node margin says nothing about a shared budget, which
        // is how a "far under the limit" updater still got users 403/429'd. The
        // real fix was to stop spending REST quota for detection at all (see
        // `GITHUB_LATEST_REDIRECT_URL`); this bound remains as ordinary
        // politeness, not as the rate-limit defence it was once mistaken for.
        let min =
            jittered_repoll_interval(UPDATE_REPOLL_INTERVAL, UPDATE_REPOLL_JITTER_FRACTION, 0.0);
        assert!(
            min >= Duration::from_secs(3600),
            "minimum re-poll interval {min:?} must be >= 1h"
        );
    }

    // ── #5102: quota-free version detection ────────────────────────────────

    #[test]
    fn detection_endpoint_does_not_use_the_rest_api() {
        // The regression this guards: the detection path polls on a timer, so
        // pointing it at api.github.com spends a budget shared with every other
        // client on the IP. The redirect endpoint costs none of it. Verified
        // empirically against live GitHub when this landed: the api.github.com
        // form increments `core.used`, this one does not.
        assert!(
            !GITHUB_LATEST_REDIRECT_URL.contains("api.github.com"),
            "version detection must not use the rate-limited REST API, got \
             {GITHUB_LATEST_REDIRECT_URL}"
        );
        assert!(
            GITHUB_LATEST_REDIRECT_URL.starts_with("https://github.com/"),
            "detection must use the web redirect endpoint, got {GITHUB_LATEST_REDIRECT_URL}"
        );
    }

    #[test]
    fn parse_tag_from_location_handles_the_shapes_github_sends() {
        // Absolute form — what GitHub actually returns today.
        assert_eq!(
            parse_tag_from_release_location(
                "https://github.com/freenet/freenet-core/releases/tag/v0.2.118"
            )
            .as_deref(),
            Some("v0.2.118"),
            "the tag is returned VERBATIM; `version_from_tag` does the stripping"
        );
        // Relative form — permitted by RFC 7231 even though GitHub sends absolute.
        assert_eq!(
            parse_tag_from_release_location("/freenet/freenet-core/releases/tag/v1.2.3").as_deref(),
            Some("v1.2.3")
        );
        // A tag without the conventional 'v' must survive intact.
        assert_eq!(
            parse_tag_from_release_location("https://github.com/o/r/releases/tag/1.2.3").as_deref(),
            Some("1.2.3")
        );
        // Trailing slash and query/fragment noise must not end up in the version,
        // or the semver parse downstream fails and the update is silently skipped.
        assert_eq!(
            parse_tag_from_release_location("https://github.com/o/r/releases/tag/v1.2.3/")
                .as_deref(),
            Some("v1.2.3")
        );
        assert_eq!(
            parse_tag_from_release_location("https://github.com/o/r/releases/tag/v1.2.3?x=1")
                .as_deref(),
            Some("v1.2.3")
        );
    }

    #[test]
    fn parse_tag_from_location_rejects_non_release_redirects() {
        // Anything that is not a release-tag redirect must be None, NOT a bogus
        // version string: a bogus version compares as "newer" and would trigger
        // a pointless exit-42 update cycle.
        assert_eq!(parse_tag_from_release_location(""), None);
        assert_eq!(
            parse_tag_from_release_location("https://github.com/login?return_to=%2Ffreenet"),
            None
        );
        assert_eq!(
            parse_tag_from_release_location("https://github.com/o/r/releases/tag/"),
            None,
            "an empty tag must not parse as a version"
        );
        // The exact case `version_from_tag(tag).is_empty()` exists for: a tag
        // that is nothing but the `v` prefix. Before that guard this returned
        // `Some("")` (emptiness was checked BEFORE the prefix was considered),
        // which is a "version" that fails semver parsing downstream — safe by
        // luck, not by contract.
        assert_eq!(
            parse_tag_from_release_location("https://github.com/o/r/releases/tag/v"),
            None,
            "a bare `v` carries no version and must not parse"
        );
        assert_eq!(
            parse_tag_from_release_location("https://github.com/o/r/releases/tag/v/"),
            None,
            "...including with a trailing slash"
        );
        // A tag that merely STARTS with v is fine and must survive verbatim.
        assert_eq!(
            parse_tag_from_release_location("https://github.com/o/r/releases/tag/version-2")
                .as_deref(),
            Some("version-2"),
            "only a lone `v` is empty; `version-2` is a real tag"
        );
        assert_eq!(
            parse_tag_from_release_location("https://github.com/o/r/releases/latest"),
            None
        );
    }

    #[test]
    fn rate_limited_statuses_cover_both_github_signals() {
        // GitHub uses 403 for the primary per-hour limit and 429 for secondary /
        // abuse limits. Missing either one means we keep knocking while limited,
        // which is what escalates toward a longer block.
        assert!(is_rate_limited_status(reqwest::StatusCode::FORBIDDEN));
        assert!(is_rate_limited_status(
            reqwest::StatusCode::TOO_MANY_REQUESTS
        ));
        // Everything else must stay an ordinary error, not a silent cooldown.
        assert!(!is_rate_limited_status(reqwest::StatusCode::OK));
        assert!(!is_rate_limited_status(reqwest::StatusCode::FOUND));
        assert!(!is_rate_limited_status(reqwest::StatusCode::NOT_FOUND));
        assert!(!is_rate_limited_status(
            reqwest::StatusCode::INTERNAL_SERVER_ERROR
        ));
    }

    #[test]
    fn retry_after_header_is_preferred_over_ratelimit_reset() {
        let headers = |name: &str| match name {
            "retry-after" => Some("300".to_string()),
            "x-ratelimit-reset" => Some("9999999999".to_string()),
            _ => None,
        };
        assert_eq!(
            parse_retry_after_at(headers, 1_000),
            Some(Duration::from_secs(300)),
            "Retry-After is the more specific instruction and must win"
        );
    }

    #[test]
    fn ratelimit_reset_is_converted_from_absolute_to_delta() {
        // x-ratelimit-reset is an ABSOLUTE Unix second. Treating it as a delta
        // (the easy mistake) would produce a ~56-year cooldown and silently
        // disable auto-update forever.
        let now = 1_785_700_000;
        let headers = |name: &str| match name {
            "x-ratelimit-reset" => Some((now + 1_800).to_string()),
            _ => None,
        };
        assert_eq!(
            parse_retry_after_at(headers, now),
            Some(Duration::from_secs(1_800))
        );
    }

    #[test]
    fn rate_limit_wait_is_clamped_at_both_ends() {
        let now = 1_785_700_000;
        // A reset already in the past (clock skew) must not yield a zero wait
        // that lets us knock again immediately.
        let past = |name: &str| match name {
            "x-ratelimit-reset" => Some((now - 500).to_string()),
            _ => None,
        };
        assert_eq!(parse_retry_after_at(past, now), Some(MIN_GITHUB_COOLDOWN));

        // An absurd value must not disable updates for days.
        let absurd = |name: &str| match name {
            "retry-after" => Some("99999999".to_string()),
            _ => None,
        };
        assert_eq!(parse_retry_after_at(absurd, now), Some(MAX_GITHUB_COOLDOWN));

        // Nothing parseable → None, so the caller applies its own default rather
        // than this function inventing one.
        assert_eq!(parse_retry_after_at(|_| None, now), None);
        assert_eq!(
            parse_retry_after_at(
                |n: &str| (n == "retry-after").then(|| "soon".to_string()),
                now
            ),
            None
        );
    }

    #[test]
    fn cooldown_blocks_until_it_expires() {
        let tmp = tempfile::tempdir().unwrap();
        let now = 1_785_700_000;
        assert_eq!(
            github_cooldown_remaining_at(tmp.path(), now),
            None,
            "no marker means no cooldown"
        );

        record_github_cooldown_at(tmp.path(), Some(Duration::from_secs(600)), now);
        assert_eq!(
            github_cooldown_remaining_at(tmp.path(), now),
            Some(Duration::from_secs(600))
        );
        // Still blocking one second before expiry...
        assert_eq!(
            github_cooldown_remaining_at(tmp.path(), now + 599),
            Some(Duration::from_secs(1))
        );
        // ...and released exactly at expiry, so a limited node does recover on
        // its own without operator intervention.
        assert_eq!(github_cooldown_remaining_at(tmp.path(), now + 600), None);
        assert_eq!(github_cooldown_remaining_at(tmp.path(), now + 9_999), None);
    }

    #[test]
    fn cooldown_is_never_shortened_by_a_later_writer() {
        // The node and a supervisor-spawned `freenet update` can both hit the
        // limit. If the second writer overwrote the deadline with its own
        // shorter wait, the pair would ratchet the cooldown DOWN and keep
        // knocking — the exact failure the shared marker exists to prevent.
        let tmp = tempfile::tempdir().unwrap();
        let now = 1_785_700_000;

        record_github_cooldown_at(tmp.path(), Some(Duration::from_secs(3_000)), now);
        record_github_cooldown_at(tmp.path(), Some(Duration::from_secs(120)), now);

        assert_eq!(
            github_cooldown_remaining_at(tmp.path(), now),
            Some(Duration::from_secs(3_000)),
            "a shorter later cooldown must not walk back the longer one"
        );
    }

    #[test]
    fn cooldown_without_a_header_uses_the_bounded_default() {
        let tmp = tempfile::tempdir().unwrap();
        let now = 1_785_700_000;
        record_github_cooldown_at(tmp.path(), None, now);
        assert_eq!(
            github_cooldown_remaining_at(tmp.path(), now),
            Some(DEFAULT_GITHUB_COOLDOWN),
            "a 403/429 with no usable header must still produce a real cooldown"
        );
    }

    #[test]
    fn corrupt_or_skewed_cooldown_cannot_disable_updates_forever() {
        let tmp = tempfile::tempdir().unwrap();
        let now = 1_785_700_000;

        // A far-future deadline (dead RTC, BIOS reset, restored VM snapshot,
        // torn write) must be IGNORED, not clamped.
        //
        // The original version of this assertion expected `Some(MAX_GITHUB_COOLDOWN)`
        // under a test named "cannot disable updates forever" — but that value is
        // precisely what the buggy code returned at EVERY future instant, so it
        // pinned the defect rather than its absence, while its name told the next
        // maintainer the case was handled. Two independent reviewers found the
        // real bug only after it shipped. The rewrite below proves expiry the
        // only way that actually works: by ADVANCING THE CLOCK and requiring None.
        fs::write(tmp.path().join(GITHUB_COOLDOWN_FILE), u64::MAX.to_string()).unwrap();
        assert_eq!(
            github_cooldown_remaining_at(tmp.path(), now),
            None,
            "a nonsensical far-future deadline must read as 'not cooling down'"
        );

        // A deadline just past the maximum is equally untrustworthy...
        let over = now + MAX_GITHUB_COOLDOWN.as_secs() + 1;
        fs::write(tmp.path().join(GITHUB_COOLDOWN_FILE), over.to_string()).unwrap();
        assert_eq!(github_cooldown_remaining_at(tmp.path(), now), None);

        // ...while one exactly at the maximum is legitimate (it is what
        // `record_github_cooldown_at` writes at its own clamp) and is honoured.
        let at_max = now + MAX_GITHUB_COOLDOWN.as_secs();
        fs::write(tmp.path().join(GITHUB_COOLDOWN_FILE), at_max.to_string()).unwrap();
        assert_eq!(
            github_cooldown_remaining_at(tmp.path(), now),
            Some(MAX_GITHUB_COOLDOWN)
        );
        // And it genuinely EXPIRES as the clock advances — the property the old
        // assertion never checked, and the one whose absence was the bug.
        assert_eq!(github_cooldown_remaining_at(tmp.path(), at_max), None);
        assert_eq!(
            github_cooldown_remaining_at(tmp.path(), at_max + 10_000),
            None
        );

        // Unparseable content fails OPEN (no cooldown): the token buckets still
        // bound us, and failing closed here would wedge detection permanently.
        fs::write(tmp.path().join(GITHUB_COOLDOWN_FILE), "not-a-number").unwrap();
        assert_eq!(github_cooldown_remaining_at(tmp.path(), now), None);
    }

    #[test]
    fn probe_response_yields_a_tag_for_any_redirect_status() {
        // GitHub sends 302 today, but every redirect status carries the same
        // Location. Pinning to one code would turn a harmless server-side change
        // into a fleet-wide update outage, so the tag is read from the header
        // regardless of which redirect status arrived.
        let loc = Some("https://github.com/freenet/freenet-core/releases/tag/v0.2.118");
        for code in [301u16, 302, 303, 307, 308] {
            let status = reqwest::StatusCode::from_u16(code).unwrap();
            assert_eq!(
                classify_probe_response(status, loc),
                ProbeOutcome::Tag("v0.2.118".to_string()),
                "status {code} carrying a valid Location must yield the tag"
            );
        }
    }

    #[test]
    fn probe_response_never_invents_a_version() {
        // The dangerous failure is a bogus "version": it would compare as newer
        // and drive a pointless exit-42 update cycle against a release that does
        // not exist. Every shape that is not a real release redirect must be
        // Unusable, which the caller surfaces as an error (retry under backoff).
        let ok = reqwest::StatusCode::OK;
        // A captive portal / proxy answering 200 with a page instead of a redirect.
        assert_eq!(classify_probe_response(ok, None), ProbeOutcome::Unusable);
        // A redirect to somewhere that is not a release tag (e.g. a login wall).
        assert_eq!(
            classify_probe_response(
                reqwest::StatusCode::FOUND,
                Some("https://github.com/login?return_to=%2Ffreenet")
            ),
            ProbeOutcome::Unusable
        );
        // Server errors carry no tag either.
        assert_eq!(
            classify_probe_response(reqwest::StatusCode::INTERNAL_SERVER_ERROR, None),
            ProbeOutcome::Unusable
        );
        assert_eq!(
            classify_probe_response(reqwest::StatusCode::NOT_FOUND, None),
            ProbeOutcome::Unusable
        );
    }

    #[test]
    fn probe_response_reports_rate_limiting_before_reading_location() {
        // A 403/429 must classify as RateLimited even if a Location is somehow
        // present, so the cooldown is recorded rather than the response being
        // silently treated as a successful check.
        for code in [403u16, 429] {
            let status = reqwest::StatusCode::from_u16(code).unwrap();
            assert_eq!(
                classify_probe_response(
                    status,
                    Some("https://github.com/freenet/freenet-core/releases/tag/v9.9.9")
                ),
                ProbeOutcome::RateLimited,
                "status {code} must be treated as rate-limited"
            );
        }
    }

    #[test]
    fn force_waives_the_cached_cooldown_but_the_automated_path_honours_it() {
        // Regression guard for the `--force` escape hatch. The stored deadline is
        // only our CACHED belief about GitHub and can be stale for up to
        // MAX_GITHUB_COOLDOWN. Two separate operator-facing messages tell users
        // to run `freenet update --force` to override — if our own marker
        // silently refused it and reported "already up to date", that advice
        // would be wrong and an operator could not apply an urgent fix.
        //
        // Source pin, because the gate itself lives on the network path: the
        // bypass flag must be threaded from `force`, and the automated node poll
        // must pass `false`.
        let update_src = include_str!("update.rs");
        assert!(
            update_src.contains("fetch_latest_release_tag(force)"),
            "`freenet update --force` must waive the cached cooldown"
        );

        // Scoped with `fn_body`. The first version of THIS test used a bare
        // `split_once("async fn get_latest_version()")`, which left an 86k-char
        // region running to EOF — so the only surviving match under the very
        // mutation it names (`fetch_latest_release_tag(true)`) was the assertion
        // string on the next line, and it passed. That is the identical
        // self-satisfying-literal shape this PR exists to remove, written into
        // the PR that removes it; caught by review, not by me.
        let body = fn_body(
            include_str!("auto_update.rs"),
            "async fn get_latest_version() -> Result<String> {",
        );
        assert!(
            body.contains("fetch_latest_release_tag(false)"),
            "the automated node poll must NOT waive the cooldown — staying quiet \
             while the IP is limited is the entire point of it"
        );
    }

    // ── Real HTTP-level tests for the probe (#5102 follow-up) ──────────────
    //
    // The change rests on an assumption about a third-party crate: that a
    // `reqwest` client built with `Policy::none()` surfaces the 302 itself,
    // with a readable `Location`, rather than following or erroring. Every
    // other test here is a pure-function or source-scrape test and would keep
    // passing if that assumption broke. These drive the real client against a
    // local server so the assumption is actually verified.
    //
    // `probe_release_tag_at` does no disk I/O, so these never touch the real
    // `state_dir()` or write a cooldown.

    #[tokio::test]
    async fn probe_reads_the_tag_from_a_real_302_without_following_it() {
        use httptest::{Expectation, Server, matchers::*, responders::*};
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/releases/latest"))
                // Exactly one request: if the client followed the redirect it
                // would issue a second one and this expectation would fail.
                //
                // The Location is RELATIVE on purpose. With an absolute
                // github.com URL a client that *did* follow would leave for the
                // real internet and never return here, so `.times(1)` would still
                // be satisfied and would prove nothing — and the test would make
                // a live outbound request, failing misleadingly on an offline
                // runner. Relative keeps a followed redirect pointed at this
                // server, where the second request breaks `.times(1)`.
                .times(1)
                .respond_with(
                    status_code(302)
                        .append_header("location", "/freenet/freenet-core/releases/tag/v0.2.118"),
                ),
        );

        let got = probe_release_tag_at(&server.url_str("/releases/latest"))
            .await
            .expect("probe must succeed on a 302 carrying a release Location");
        assert_eq!(got, ProbeResult::Tag("v0.2.118".to_string()));
    }

    #[tokio::test]
    async fn probe_reports_rate_limiting_with_the_retry_after_it_was_given() {
        use httptest::{Expectation, Server, matchers::*, responders::*};
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/releases/latest")).respond_with(
                status_code(429)
                    .append_header("retry-after", "600")
                    .body("rate limited"),
            ),
        );

        let got = probe_release_tag_at(&server.url_str("/releases/latest"))
            .await
            .expect("a 429 is a normal outcome, not a transport error");
        assert_eq!(
            got,
            ProbeResult::RateLimited {
                retry_after: Some(Duration::from_secs(600)),
            },
            "the Retry-After GitHub sends must survive all the way out of the probe"
        );
    }

    #[tokio::test]
    async fn probe_falls_back_to_ratelimit_reset_on_a_403() {
        use httptest::{Expectation, Server, matchers::*, responders::*};
        // GitHub signals the PRIMARY hourly limit with 403 + x-ratelimit-reset
        // (an absolute Unix second) and no Retry-After. This is the exact shape
        // the reported incident would have produced.
        let reset = now_unix() + 1_500;
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/releases/latest")).respond_with(
                status_code(403)
                    .append_header("x-ratelimit-remaining", "0")
                    .append_header("x-ratelimit-reset", reset.to_string()),
            ),
        );

        let got = probe_release_tag_at(&server.url_str("/releases/latest"))
            .await
            .expect("a 403 is a normal outcome, not a transport error");
        let ProbeResult::RateLimited { retry_after } = &got else {
            panic!("403 must classify as rate-limited, got {got:?}");
        };
        let secs = retry_after
            .expect("reset header must yield a wait")
            .as_secs();
        // Converted from absolute to delta; allow a second of clock drift
        // between the header being built and being parsed.
        assert!(
            (1_499..=1_500).contains(&secs),
            "expected ~1500s derived from x-ratelimit-reset, got {secs}"
        );
    }

    #[tokio::test]
    async fn probe_follows_a_repo_rename_redirect() {
        use httptest::{Expectation, Server, matchers::*, responders::*};
        // The repository-rename case, and it is real for this project:
        // github.com/freenet/locutus/releases/latest still answers 301 to
        // .../freenet-core/releases/latest today. The first hop carries NO tag,
        // so without following it every deployed node's detection would die the
        // day the repo is renamed — and the only mechanism that could ship the
        // fix is the one that broke. The REST endpoint this replaced survived a
        // rename for free (reqwest follows by default); Policy::none() took that
        // away, so the probe gives it back, bounded.
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/old/releases/latest"))
                .times(1)
                .respond_with(status_code(301).append_header("location", "/new/releases/latest")),
        );
        server.expect(
            Expectation::matching(request::method_path("GET", "/new/releases/latest"))
                .times(1)
                .respond_with(
                    status_code(302).append_header("location", "/new/releases/tag/v0.2.118"),
                ),
        );

        assert_eq!(
            probe_release_tag_at(&server.url_str("/old/releases/latest"))
                .await
                .expect("a rename redirect must resolve, not error"),
            ProbeResult::Tag("v0.2.118".to_string()),
            "a redirect whose Location carries no tag must be followed"
        );
    }

    #[test]
    fn redirect_follow_refuses_downgrade_and_off_host() {
        let base = "https://github.com/freenet/freenet-core/releases/latest";

        // Relative and same-host absolute both resolve.
        assert_eq!(
            resolve_redirect_target(base, "/freenet/freenet-core/releases/latest").as_deref(),
            Some("https://github.com/freenet/freenet-core/releases/latest")
        );
        assert_eq!(
            resolve_redirect_target(base, "https://github.com/other/repo/releases/latest")
                .as_deref(),
            Some("https://github.com/other/repo/releases/latest")
        );

        // A downgrade to plaintext is refused: it would move the probe onto a
        // channel a network attacker can rewrite.
        assert_eq!(
            resolve_redirect_target(
                base,
                "http://github.com/freenet/freenet-core/releases/latest"
            ),
            None,
            "must not follow https -> http"
        );

        // A different port on the same host is a different origin.
        assert_eq!(
            resolve_redirect_target(
                base,
                "https://github.com:8443/freenet/freenet-core/releases/latest"
            ),
            None,
            "must not follow to a different port"
        );

        // The rule is same-ORIGIN, not hard-coded https: a probe that began on
        // plain http (only the local test server does) may follow within it.
        // This is what lets the follow tests below exercise the real path.
        assert_eq!(
            resolve_redirect_target("http://127.0.0.1:9/releases/latest", "/new/releases/latest")
                .as_deref(),
            Some("http://127.0.0.1:9/new/releases/latest")
        );

        // Another host is refused, however plausible it looks. This runs
        // unattended in a supervised service.
        for off_host in [
            "https://evil.example.com/freenet/freenet-core/releases/latest",
            "https://github.com.evil.example.com/a/b/releases/latest",
            "https://raw.githubusercontent.com/freenet/freenet-core/releases/latest",
            "https://127.0.0.1/releases/latest",
            "https://[::1]:8080/releases/latest",
        ] {
            assert_eq!(
                resolve_redirect_target(base, off_host),
                None,
                "must not follow off-host redirect to {off_host}"
            );
        }

        // Non-HTTP schemes stay refused.
        assert_eq!(resolve_redirect_target(base, "file:///etc/passwd"), None);
        assert_eq!(resolve_redirect_target(base, "ftp://github.com/x"), None);
    }

    #[tokio::test]
    async fn probe_does_not_trust_or_follow_an_off_origin_redirect() {
        use httptest::{Expectation, Server, matchers::*, responders::*};
        // End-to-end, covering BOTH halves of the off-origin gap. The Location
        // here deliberately carries a plausible `/releases/tag/v9.9.9`, so:
        //   * it must not be believed as a version (it would compare as newer
        //     than anything and drive a pointless exit-42 cycle), and
        //   * it must not be followed (an unattended supervised service must not
        //     issue requests aimed wherever a response points it).
        // `.times(1)` covers the second: a follow would be a second request.
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/releases/latest"))
                .times(1)
                .respond_with(status_code(301).append_header(
                    "location",
                    "https://evil.example.com/freenet/freenet-core/releases/tag/v9.9.9",
                )),
        );

        let got = probe_release_tag_at(&server.url_str("/releases/latest"))
            .await
            .expect("an off-host redirect must resolve to Unusable, not error");
        let ProbeResult::Unusable { status, .. } = &got else {
            panic!("off-host redirect must not be followed, got {got:?}");
        };
        assert_eq!(*status, 301);
    }

    #[test]
    fn an_aborted_probe_is_not_reported_as_an_http_failure() {
        // The review finding this closes was operator-facing text, so the test is
        // about text. Both non-HTTP aborts used to travel as
        // `Unusable { status: 0, location: Some(<prose>) }` and rendered as
        //   "GitHub returned 0 with no parseable release tag in Location
        //    (probe exceeded its 10000ms chain deadline)"
        // — a status GitHub never returned, and a cause that is not why it
        // failed. Someone debugging a detection outage chases the redirect.
        //
        // Scoped with fn_body so a future edit that folds these back into
        // `Unusable` fails here rather than silently restoring the conflation.
        let this_src = include_str!("auto_update.rs");

        for (func, what) in [
            (
                "async fn probe_release_tag_within(",
                "the chain-deadline exit",
            ),
            (
                "async fn probe_release_tag_chain(",
                "the redirect-limit exit",
            ),
        ] {
            let body = fn_body(this_src, func);
            assert!(
                body.contains("ProbeResult::Aborted"),
                "{what} must report Aborted, not an HTTP-shaped Unusable"
            );
            assert!(
                !body.contains("status: 0"),
                "{what} must not invent a status GitHub never returned"
            );
        }

        // And the caller must render it as its own thing.
        let caller = fn_body(this_src, "pub(crate) async fn fetch_latest_release_tag(");
        assert!(
            caller.contains("ProbeResult::Aborted { reason }"),
            "the caller must handle Aborted explicitly"
        );
        let (aborted_arm, _) = caller
            .split_once("ProbeResult::Unusable")
            .expect("the Unusable arm should follow the Aborted arm");
        let (_, aborted_arm) = aborted_arm
            .split_once("ProbeResult::Aborted { reason }")
            .expect("Aborted arm not found");
        assert!(
            !aborted_arm.contains("GitHub returned")
                && !aborted_arm.contains("no parseable release tag"),
            "an aborted probe must not borrow the HTTP failure's wording — that \
             is the conflation this exists to prevent, got: {aborted_arm}"
        );
    }

    #[tokio::test]
    async fn probe_chain_is_bounded_in_wall_clock_not_just_hops() {
        use httptest::{Expectation, Server, matchers::*, responders::*};
        // The hop cap alone does not bound TIME: `probe_gives_up_on_a_redirect_loop`
        // uses a server that answers instantly, so it pins the COUNT only. With a
        // per-REQUEST timeout, N slow hops cost N x 10s — which is how the
        // redirect-follow turned a 10s worst case into 40s and began eating the
        // ExecStopPost budget `TimeoutStopSec=45` allocates.
        //
        // Each hop here is individually fast (200ms, far inside the 10s
        // per-request timeout) but the chain never resolves, so only the SUM
        // breaks the budget. That is precisely the shape a per-request bound
        // cannot see. Driven at ms scale via the injectable deadline so the test
        // is fast and uses real time (httptest's server runs on its own runtime,
        // so a paused clock would just fire the client timeout immediately).
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/slow"))
                .times(..)
                .respond_with(delay_and_then(
                    Duration::from_millis(200),
                    status_code(302).append_header("location", "/slow"),
                )),
        );

        let deadline = Duration::from_millis(300);
        let started = std::time::Instant::now();
        let got = probe_release_tag_within(&server.url_str("/slow"), deadline)
            .await
            .expect("exceeding the deadline is a normal outcome, not an error");
        let elapsed = started.elapsed();

        let ProbeResult::Aborted { reason } = &got else {
            panic!("a chain that never resolves must end Unusable, got {got:?}");
        };
        assert!(
            reason.contains("chain deadline"),
            "hitting the deadline must say so, so an operator can tell it from \
             a malformed redirect"
        );
        // Generous upper bound: the point is that it stops near the deadline
        // rather than running all 4 hops (800ms+), not that it is precise.
        assert!(
            elapsed < Duration::from_millis(700),
            "the whole chain must finish near its {deadline:?} deadline, took {elapsed:?} \
             — a per-hop bound would have let all {} hops run",
            MAX_PROBE_REDIRECTS + 1
        );
    }

    #[test]
    fn probe_chain_deadline_does_not_widen_the_stop_phase_budget() {
        // The follow must not make the probe's worst case any longer than the
        // single request it replaced. `freenet update` runs from ExecStopPost
        // inside its own TimeoutStopSec=45, which the probe shares with the
        // rest of the install; a probe that grew to 4x would push the SIGKILL
        // from mid-probe into mid-install.
        assert_eq!(
            PROBE_CHAIN_TIMEOUT, PROBE_REQUEST_TIMEOUT,
            "the chain deadline must equal the per-request timeout, so following \
             redirects costs no additional wall clock"
        );

        // The previous version of this test asserted
        // `PROBE_CHAIN_TIMEOUT * 2 < 45` under the message "probe + asset fetch
        // must both fit well inside TimeoutStopSec=45". True, but it OVERSTATED
        // what was guaranteed: the legs AFTER the asset fetch — the manifest, the
        // signature and the release archive — had no timeout at all, so the
        // stop-phase footprint was in fact unbounded. A green assertion naming
        // the whole budget is worse than no assertion, because it terminates the
        // investigation (the "overstated saving" row in
        // `.claude/rules/bug-prevention-patterns.md`).
        //
        // A large download legitimately cannot carry a total deadline, so no test
        // can honestly claim a whole-update wall-clock bound. What IS checkable,
        // and what actually matters, is that every HTTP client on this path is
        // bounded by SOMETHING — so a stalled connection can never hang until
        // systemd SIGKILLs the updater mid-install.
        // `update/staged.rs` too (#5790): the installer reads its cache, and its
        // downloader shares the update path's clients' obligations.
        let update_src = concat!(include_str!("update.rs"), include_str!("update/staged.rs"));
        let clients = update_src.matches("reqwest::Client::builder()").count();
        let bounded =
            update_src.matches(".timeout(").count() + update_src.matches(".read_timeout(").count();
        assert_eq!(
            clients, bounded,
            "every reqwest client in the update path must set a timeout or a \
             read_timeout: found {clients} client(s) and {bounded} bound(s). An \
             unbounded client on the ExecStopPost path hangs until SIGKILL, and \
             that SIGKILL lands mid-install."
        );
    }

    #[tokio::test]
    async fn probe_gives_up_on_a_redirect_loop() {
        use httptest::{Expectation, Server, matchers::*, responders::*};
        // Following tagless redirects must stay bounded, or a misconfigured or
        // hostile server hangs the probe (and with it the node's update loop).
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/loop"))
                .times(..)
                .respond_with(status_code(302).append_header("location", "/loop")),
        );

        let got = probe_release_tag_at(&server.url_str("/loop"))
            .await
            .expect("a redirect loop must terminate, not error out");
        let ProbeResult::Aborted { reason } = &got else {
            panic!("a redirect loop must end Unusable, got {got:?}");
        };
        assert!(
            reason.contains("redirect limit"),
            "giving up on a loop should say so"
        );
    }

    #[tokio::test]
    async fn probe_refuses_to_invent_a_version_from_a_non_redirect() {
        use httptest::{Expectation, Server, matchers::*, responders::*};
        // The captive-portal / proxy-interstitial case: a 200 with an HTML body
        // and no Location. Must be Unusable, never a version — a bogus version
        // compares as newer and drives a pointless exit-42 update cycle.
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/releases/latest"))
                .respond_with(status_code(200).body("<html>sign in to your wifi</html>")),
        );

        let got = probe_release_tag_at(&server.url_str("/releases/latest"))
            .await
            .expect("a 200 is a normal outcome, not a transport error");
        assert_eq!(
            got,
            ProbeResult::Unusable {
                status: 200,
                location: None,
            }
        );
    }

    #[tokio::test]
    async fn probe_accepts_a_permanent_redirect_too() {
        use httptest::{Expectation, Server, matchers::*, responders::*};
        // GitHub sends 302 today; 301 carries the same header and must work, so
        // a server-side change to the redirect code cannot black out updates.
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/releases/latest")).respond_with(
                status_code(301)
                    .append_header("location", "/freenet/freenet-core/releases/tag/v1.2.3"),
            ),
        );

        assert_eq!(
            probe_release_tag_at(&server.url_str("/releases/latest"))
                .await
                .expect("301 must be handled"),
            ProbeResult::Tag("v1.2.3".to_string())
        );
    }

    #[test]
    fn cooldown_is_consulted_before_a_local_token_is_spent() {
        // Ordering is the whole point of this fix, on BOTH paths. Spending a
        // token first and only then discovering the cooldown burns one per 60s
        // tick — the GithubRateLimitedError arm deliberately records no check
        // time and grows no backoff, so the loop re-enters every tick, drains the
        // 8-token bucket in ~8 minutes, and then throttles recovery for a further
        // ~10 minutes per token AFTER GitHub would already have accepted a free
        // request. Nothing else would catch a reordering: both orders compile,
        // both behave identically until an IP is actually rate-limited.
        let node = fn_body(
            include_str!("auto_update.rs"),
            "async fn get_latest_version() -> Result<String> {",
        );
        let cooldown_at = node
            .find("github_cooldown_remaining()")
            .expect("get_latest_version must consult the cooldown");
        let token_at = node
            .find("try_consume_node_poll()")
            .expect("get_latest_version must consume a node token");
        assert!(
            cooldown_at < token_at,
            "the cooldown must be checked BEFORE a node token is spent, or a \
             rate-limited node drains its own bucket and delays its recovery"
        );

        let install = fn_body(include_str!("update.rs"), "async fn probe_latest_tag(");
        let cooldown_at = install
            .find("github_cooldown_remaining_public()")
            .expect("probe_latest_tag must consult the cooldown");
        let token_at = install
            .find("try_consume_install_poll()")
            .expect("probe_latest_tag must consume an install token");
        assert!(
            cooldown_at < token_at,
            "the cooldown must be checked BEFORE an install token is spent"
        );
    }

    #[test]
    fn rate_limited_paths_persist_the_cooldown_and_exit_without_failing() {
        // #5102/#5104 split the previously-atomic `note_rate_limited_response`
        // (parse header + persist deadline + build error) into two call sites.
        // Its own rustdoc warns that a second hand-rolled copy of "parse the
        // header, persist the deadline" is exactly how one of the two paths
        // quietly stops backing off — and the split shipped without a test. Pin
        // all three obligations.
        let probe_body = fn_body(
            include_str!("auto_update.rs"),
            "pub(crate) async fn fetch_latest_release_tag(",
        );
        assert!(
            probe_body.contains("record_github_cooldown(retry_after)"),
            "the probe path must PERSIST the cooldown, not merely report it — \
             otherwise the node keeps knocking while GitHub is refusing it"
        );

        // Both installer paths must exit ALREADY_UP_TO_DATE on a rate limit
        // rather than returning an error. A non-zero updater exit is counted by
        // the macOS launchd wrapper's give_up_if_failing, which past its
        // threshold stops the node PERMANENTLY — so a rate limit caused by
        // another client sharing the IP could take a healthy node offline for
        // good. Exit code 2 is explicitly exempt there.
        let update_src = include_str!("update.rs");
        let probe = fn_body(update_src, "async fn probe_latest_tag(");
        assert!(
            probe.contains("EXIT_CODE_ALREADY_UP_TO_DATE"),
            "probe_latest_tag must exit ALREADY_UP_TO_DATE when GitHub rate-limits"
        );
        let assets = fn_body(update_src, "async fn fetch_release_assets(");
        assert!(
            assets.contains("EXIT_CODE_ALREADY_UP_TO_DATE"),
            "fetch_release_assets must exit ALREADY_UP_TO_DATE when GitHub \
             rate-limits rather than bail — see the macOS give_up_if_failing path"
        );
        assert!(
            assets.contains("note_rate_limited_response"),
            "the asset-fetch path must persist the cooldown too"
        );
    }

    #[test]
    fn rate_limit_message_explains_cause_and_remedy() {
        // The reported symptom was a bare "too many requests", which users read
        // as "Freenet is broken" and responded to by reinstalling by hand. The
        // replacement must name the shared-IP cause, say it is not fatal, and
        // give a manual route.
        let msg = GithubRateLimitedError {
            retry_after: Some(Duration::from_secs(1_800)),
        }
        .user_message();
        assert!(
            msg.contains("30 minutes"),
            "must say when it retries: {msg}"
        );
        assert!(
            msg.contains("shared") || msg.contains("NAT"),
            "must explain the per-IP/shared cause: {msg}"
        );
        assert!(
            msg.contains("https://github.com/freenet/freenet-core/releases/latest"),
            "must offer the manual download route: {msg}"
        );

        // With no header we still promise a retry rather than leaving it open.
        let vague = GithubRateLimitedError { retry_after: None }.user_message();
        assert!(vague.contains("within the hour"), "{vague}");
    }

    /// #6152: a locked-out node whose process dies during the startup
    /// jitter spends no retry, so the next start still checks; one that gets
    /// through the jitter claims it and runs the check with the claim.
    #[tokio::test]
    async fn dying_inside_the_startup_jitter_spends_no_retry() {
        use std::future::Future;
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let now = lock_out(dir) + UPDATE_LOCKOUT_COOLDOWN;
        assert!(
            update_attempt_claimable_at(dir, "0.2.140", now),
            "premise: retry due"
        );

        // The process dies while the jitter is still running: the future is
        // dropped part-way.
        let checked = std::cell::Cell::new(false);
        {
            let mut startup = Box::pin(claim_after_jitter(
                std::future::pending::<()>(),
                || claim_update_attempt_unless_cooling_at(dir, "0.2.140", now),
                |_attempt| async {
                    checked.set(true);
                    None
                },
            ));
            let waker = futures::task::noop_waker();
            let mut cx = std::task::Context::from_waker(&waker);
            assert!(startup.as_mut().poll(&mut cx).is_pending());
        }
        assert!(!checked.get());
        assert!(!dir.join(LOCKOUT_RETRY_FILE).exists(), "nothing spent");
        assert!(
            update_attempt_claimable_at(dir, "0.2.140", now),
            "still due"
        );

        // The next start gets through the jitter: claimed, then checked.
        let latest = claim_after_jitter(
            async {},
            || claim_update_attempt_unless_cooling_at(dir, "0.2.140", now),
            |_attempt| async {
                checked.set(true);
                Some("0.2.141".to_string())
            },
        )
        .await;
        assert_eq!(latest, Ok(Some("0.2.141".to_string())));
        assert!(checked.get());
        assert!(dir.join(LOCKOUT_RETRY_FILE).exists(), "spent by the check");
        assert!(!update_attempt_claimable_at(dir, "0.2.140", now));

        // Spent: a further start refuses after its jitter and checks nothing.
        checked.set(false);
        let refused = claim_after_jitter(
            async {},
            || claim_update_attempt_unless_cooling_at(dir, "0.2.140", now),
            |_attempt| async {
                checked.set(true);
                None
            },
        )
        .await;
        assert!(refused.is_err());
        assert!(!checked.get());
    }

    const UPDATE_OS_TRUST_SUBPROCESS_ENV: &str = "FREENET_TEST_UPDATE_OS_TRUST_MODE";
    const TLS_FIXTURE_CA_PEM: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/data/tls_native_roots/ca.pem"
    );
    const TLS_FIXTURE_MISSING_PEM: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/data/tls_native_roots/does-not-exist.pem"
    );
    const TLS_FIXTURE_LEAF_CERT: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/data/tls_native_roots/leaf.der"
    );
    const TLS_FIXTURE_LEAF_KEY: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/data/tls_native_roots/leaf.key.der"
    );

    async fn spawn_update_tls_test_server() -> u16 {
        use std::sync::Arc;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        use tokio_rustls::TlsAcceptor;
        use tokio_rustls::rustls::{self, pki_types};

        let leaf_cert = std::fs::read(TLS_FIXTURE_LEAF_CERT).expect("read leaf.der fixture");
        let leaf_key = std::fs::read(TLS_FIXTURE_LEAF_KEY).expect("read leaf.key.der fixture");
        let config = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![pki_types::CertificateDer::from(leaf_cert)],
            pki_types::PrivateKeyDer::Pkcs8(pki_types::PrivatePkcs8KeyDer::from(leaf_key)),
        )
        .unwrap();
        let acceptor = TlsAcceptor::from(Arc::new(config));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((tcp, _)) = listener.accept().await {
                let acceptor = acceptor.clone();
                tokio::spawn(async move {
                    let serve = async {
                        let mut tls = acceptor.accept(tcp).await?;
                        let mut req = Vec::with_capacity(512);
                        let mut buf = [0u8; 1024];
                        while !req.windows(4).any(|w| w == b"\r\n\r\n") && req.len() < 8192 {
                            let n = tls.read(&mut buf).await?;
                            if n == 0 {
                                break;
                            }
                            req.extend_from_slice(&buf[..n]);
                        }
                        let response: &[u8] = if req.starts_with(b"GET /releases/latest ") {
                            b"HTTP/1.1 302 Found\r\nlocation: /freenet/freenet-core/releases/tag/v9.9.9\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                        } else if req.starts_with(b"GET /downgrade ") {
                            b"HTTP/1.1 302 Found\r\nlocation: http://127.0.0.1/login\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                        } else if req.starts_with(b"GET /offhost ") {
                            b"HTTP/1.1 302 Found\r\nlocation: https://captive.example/login\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                        } else {
                            b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok"
                        };
                        tls.write_all(response).await?;
                        tls.shutdown().await
                    };
                    serve.await.ok();
                });
            }
        });
        port
    }

    async fn run_update_clients_os_trust_checks(mode: &str) {
        let port = spawn_update_tls_test_server().await;
        let probe_url = format!("https://127.0.0.1:{port}/releases/latest");
        let release_url = format!("https://127.0.0.1:{port}/release");
        let asset_url = format!("https://127.0.0.1:{port}/asset");
        let file_url = format!("https://127.0.0.1:{port}/file");
        let resumable_url = format!("https://127.0.0.1:{port}/resumable");
        let tmp = tempfile::tempdir().unwrap();
        let file_dest = tmp.path().join("archive.tar.gz");
        let resumable_part = tmp.path().join("archive.tar.gz.part");
        let meter = super::super::update::ByteMeter::unlimited();

        match mode {
            "trusted" => {
                // Negative control: plain reqwest::Client::builder() must keep
                // rejecting the OS-store CA so the workspace default stays
                // bundled-roots-only.
                let plain_client = reqwest::Client::builder()
                    .no_proxy()
                    .timeout(Duration::from_secs(10))
                    .build()
                    .unwrap();
                let plain_err = plain_client
                    .get(&asset_url)
                    .send()
                    .await
                    .expect_err("workspace default client must not trust OS roots");
                assert!(
                    format!("{plain_err:?}").contains("UnknownIssuer"),
                    "expected UnknownIssuer from plain client, got: {plain_err:?}"
                );

                // Positive control: all 5 update clients trust the CA configured
                // via SSL_CERT_FILE (OS trust store override).
                let probe = probe_release_tag_at(&probe_url)
                    .await
                    .expect("probe_release_tag_at should trust OS roots");
                assert_eq!(probe, ProbeResult::Tag("v9.9.9".to_string()));

                let release_resp =
                    super::super::update::fetch_release_assets_response(&release_url)
                        .await
                        .expect("fetch_release_assets_response should trust OS roots");
                assert_eq!(release_resp.status(), reqwest::StatusCode::OK);
                assert_eq!(release_resp.text().await.unwrap(), "ok");

                let asset = super::super::update::download_optional_bytes_within(
                    &asset_url,
                    Duration::from_secs(10),
                )
                .await
                .expect("download_optional_bytes_within should trust OS roots");
                assert_eq!(asset.as_deref(), Some(&b"ok"[..]));

                super::super::update::download_file(&file_url, &file_dest, true, &meter)
                    .await
                    .expect("download_file should trust OS roots");
                assert_eq!(fs::read(&file_dest).unwrap(), b"ok");

                let resumed = super::super::update::download_resumable(
                    &resumable_url,
                    &resumable_part,
                    &meter,
                )
                .await
                .expect("download_resumable should trust OS roots");
                assert!(!resumed);
                assert_eq!(fs::read(&resumable_part).unwrap(), b"ok");

                // Redirect security controls: an OS-trusted proxy must not be
                // able to downgrade HTTPS to HTTP or steer downloads off-host.
                let downgrade_err = super::super::update::download_optional_bytes_within(
                    &format!("https://127.0.0.1:{port}/downgrade"),
                    Duration::from_secs(10),
                )
                .await
                .expect_err("HTTPS to HTTP redirect must be refused");
                let downgrade_msg = format!("{downgrade_err:#}");
                assert!(
                    downgrade_msg.contains("non-HTTPS"),
                    "unexpected downgrade error: {downgrade_msg}"
                );
                assert!(
                    !downgrade_msg.contains("trust store"),
                    "redirect refusal must not include OS trust summary: {downgrade_msg}"
                );

                let offhost_err = super::super::update::fetch_release_assets_response(&format!(
                    "https://127.0.0.1:{port}/offhost"
                ))
                .await
                .expect_err("off-host HTTPS redirect must be refused");
                let offhost_msg = format!("{offhost_err:#}");
                assert!(
                    offhost_msg.contains("allowed HTTPS hosts"),
                    "unexpected off-host redirect error: {offhost_msg}"
                );
            }
            "missing_ca" => {
                let expected_summary = format!(
                    "0 of 0 certificates from SSL_CERT_FILE={TLS_FIXTURE_MISSING_PEM} added, \
                     in place of the OS trust store; error reading the store:"
                );
                let cases: [(&str, &str, anyhow::Error); 5] = [
                    (
                        "probe_release_tag_at",
                        "Failed to query GitHub releases",
                        probe_release_tag_at(&probe_url)
                            .await
                            .expect_err("probe_release_tag_at must fail with missing CA"),
                    ),
                    (
                        "fetch_release_assets_response",
                        "Failed to fetch release info",
                        super::super::update::fetch_release_assets_response(&release_url)
                            .await
                            .expect_err("fetch_release_assets_response must fail with missing CA"),
                    ),
                    (
                        "download_optional_bytes_within",
                        "Failed to download release asset",
                        super::super::update::download_optional_bytes_within(
                            &asset_url,
                            Duration::from_secs(10),
                        )
                        .await
                        .expect_err("download_optional_bytes_within must fail with missing CA"),
                    ),
                    (
                        "download_file",
                        "Failed to download file",
                        super::super::update::download_file(&file_url, &file_dest, true, &meter)
                            .await
                            .expect_err("download_file must fail with missing CA"),
                    ),
                    (
                        "download_resumable",
                        "Failed to download file",
                        super::super::update::download_resumable(
                            &resumable_url,
                            &resumable_part,
                            &meter,
                        )
                        .await
                        .expect_err("download_resumable must fail with missing CA"),
                    ),
                ];

                for (name, context, err) in cases {
                    let formatted = format!("{err:#}");
                    assert!(
                        formatted.contains(context),
                        "{name} missing context `{context}`: {formatted}"
                    );
                    assert!(
                        formatted.contains("UnknownIssuer"),
                        "{name} missing UnknownIssuer: {formatted}"
                    );
                    assert!(
                        formatted.contains(&expected_summary),
                        "{name} missing OS trust summary `{expected_summary}`: {formatted}"
                    );
                }
            }
            other => panic!("unexpected {UPDATE_OS_TRUST_SUBPROCESS_ENV}={other}"),
        }
        println!("UPDATE_OS_TRUST_SUBPROCESS_OK:{mode}");
    }

    /// Child entry point for [`update_clients_trust_os_root_certificates_and_report_trust_errors`].
    /// No-op unless invoked with `FREENET_TEST_UPDATE_OS_TRUST_MODE`.
    #[test]
    fn update_clients_os_trust_subprocess() {
        let Ok(mode) = std::env::var(UPDATE_OS_TRUST_SUBPROCESS_ENV) else {
            return;
        };
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(run_update_clients_os_trust_checks(&mode));
    }

    #[test]
    fn update_clients_trust_os_root_certificates_and_report_trust_errors() {
        // Re-exec the running image: after a concurrent rebuild replaces the
        // test binary, Linux current_exe() reports "<path> (deleted)" (#5185).
        let exe = if cfg!(target_os = "linux") {
            std::path::PathBuf::from("/proc/self/exe")
        } else {
            std::env::current_exe().expect("test binary path")
        };
        for (mode, ssl_cert_file) in [
            ("trusted", TLS_FIXTURE_CA_PEM),
            ("missing_ca", TLS_FIXTURE_MISSING_PEM),
        ] {
            let mut cmd = std::process::Command::new(&exe);
            cmd.args([
                "commands::auto_update::tests::update_clients_os_trust_subprocess",
                "--exact",
                "--nocapture",
                "--test-threads",
                "1",
            ])
            .env(UPDATE_OS_TRUST_SUBPROCESS_ENV, mode)
            .env("SSL_CERT_FILE", ssl_cert_file)
            .env_remove("SSL_CERT_DIR")
            .stdin(std::process::Stdio::null());
            for proxy_var in [
                "HTTP_PROXY",
                "http_proxy",
                "HTTPS_PROXY",
                "https_proxy",
                "ALL_PROXY",
                "all_proxy",
                "NO_PROXY",
                "no_proxy",
            ] {
                cmd.env_remove(proxy_var);
            }
            let out = cmd.output().expect("re-execute test binary");
            let stdout = String::from_utf8_lossy(&out.stdout);
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert!(
                out.status.success(),
                "subprocess mode={mode} failed ({:?}):\nstdout:\n{stdout}\nstderr:\n{stderr}",
                out.status.code()
            );
            let marker = format!("UPDATE_OS_TRUST_SUBPROCESS_OK:{mode}");
            assert!(
                stdout.contains(&marker),
                "subprocess mode={mode} did not execute helper (missing {marker}):\nstdout:\n{stdout}\nstderr:\n{stderr}"
            );
        }
    }

    #[tokio::test]
    async fn send_error_with_os_trust_omits_summary_for_non_tls_errors() {
        let reserved = tokio::net::TcpSocket::new_v4().unwrap();
        reserved.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let port = reserved.local_addr().unwrap().port();
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap();
        let err = client
            .get(format!("https://127.0.0.1:{port}/"))
            .send()
            .await
            .expect_err("nothing listens on the reserved port");
        assert!(err.is_connect(), "expected connect error, got: {err:?}");

        let summary = freenet::util::os_trust::OsTrustSummary {
            found: 1,
            added: 0,
            first_error: Some("bad cert".to_string()),
            error_count: 1,
            panicked: false,
            env_override: Some("SSL_CERT_FILE=/nonexistent.pem".to_string()),
        };
        assert_eq!(
            summary.explaining(&err),
            None,
            "expected None for non-TLS connect error: {err:?}"
        );
        let wrapped = send_error_with_os_trust(err, &summary, "Failed to download file");
        assert_eq!(wrapped.to_string(), "Failed to download file");
        let full = format!("{wrapped:#}");
        assert!(
            !full.contains("SSL_CERT_FILE") && !full.contains("trust store"),
            "non-TLS error must not include OS trust summary: {full}"
        );
    }

    #[test]
    fn all_update_http_clients_opt_into_os_trust_and_surface_trust_errors() {
        let auto_update_src = include_str!("auto_update.rs").replace("\r\n", "\n");
        let update_src = include_str!("update.rs").replace("\r\n", "\n");
        let staged_src = include_str!("update/staged.rs").replace("\r\n", "\n");

        let strip_comments_and_ws = |body: &str| -> String {
            body.lines()
                .filter(|line| !line.trim_start().starts_with("//"))
                .flat_map(str::split_whitespace)
                .collect()
        };

        let add_os_roots_needle = concat!("add_os_root", "_certificates(");
        let send_error_needle = concat!("send_error_with", "_os_trust(");

        // Verify fetch_release_assets delegates its HTTP request to
        // fetch_release_assets_response and validates asset download URLs.
        let fetch_assets =
            strip_comments_and_ws(fn_body(&update_src, "async fn fetch_release_assets("));
        assert!(
            fetch_assets.contains("fetch_release_assets_response(&url)"),
            "fetch_release_assets must delegate HTTP request to fetch_release_assets_response"
        );
        assert!(
            fetch_assets.contains("validate_release_asset_urls(&release)?;"),
            "fetch_release_assets must validate asset download URLs"
        );
        let resumable_entry = strip_comments_and_ws(fn_body(
            &staged_src,
            "pub(in crate::commands) async fn download_resumable(",
        ));
        assert!(
            resumable_entry.contains("download_resumable_within_cap("),
            "download_resumable must delegate to download_resumable_within_cap"
        );

        let sites: [(&str, &str, &str, bool); 5] = [
            (
                "auto_update::probe_release_tag_chain",
                &auto_update_src,
                "async fn probe_release_tag_chain(",
                false,
            ),
            (
                "update::fetch_release_assets_response",
                &update_src,
                "pub(super) async fn fetch_release_assets_response(",
                true,
            ),
            (
                "update::download_optional_bytes_within",
                &update_src,
                "pub(super) async fn download_optional_bytes_within(",
                true,
            ),
            (
                "update::download_file_counted",
                &update_src,
                "async fn download_file_counted(",
                true,
            ),
            (
                "staged::download_resumable_within_cap",
                &staged_src,
                "async fn download_resumable_within_cap(",
                true,
            ),
        ];

        for (label, src, signature, uses_redirect_policy) in sites {
            let code = strip_comments_and_ws(fn_body(src, signature));
            assert!(
                code.contains(add_os_roots_needle),
                "{label} must opt into OS root certificates"
            );
            assert!(
                code.contains(send_error_needle),
                "{label} must surface OsTrustSummary via send_error_with_os_trust"
            );
            if uses_redirect_policy {
                assert!(
                    code.contains("update_redirect_policy()"),
                    "{label} must enforce update_redirect_policy"
                );
            }
        }

        // Guard against a future 6th HTTP client added to the update modules
        // without opting into OS trust.
        let prod_code = |src: &str| -> String {
            let tests_at = src
                .find("\n#[cfg(test)]\nmod ")
                .expect("test module marker");
            strip_comments_and_ws(&src[..tests_at])
        };
        for (name, src, expected) in [
            ("auto_update.rs", auto_update_src.as_str(), 1usize),
            ("update.rs", update_src.as_str(), 3usize),
            ("update/staged.rs", staged_src.as_str(), 1usize),
        ] {
            let code = prod_code(src);
            let qualified = code.matches("reqwest::Client::builder()").count();
            let unqualified = code.matches("Client::builder()").count();
            assert_eq!(
                qualified, expected,
                "{name} reqwest::Client::builder() count"
            );
            assert_eq!(
                unqualified, qualified,
                "{name} must not construct an uncounted imported Client::builder()"
            );
            for forbidden in ["Client::new(", "reqwest::get(", "reqwest::blocking::"] {
                assert_eq!(
                    code.matches(forbidden).count(),
                    0,
                    "{name} must not bypass OS trust via {forbidden}"
                );
            }
        }

        // Background auto-update and swallowed warning logs must format the
        // full cause chain ({:#}) so UnknownIssuer and OsTrustSummary reach
        // operator logs.
        let check_body = strip_comments_and_ws(fn_body(
            &auto_update_src,
            "pub async fn check_if_update_available(",
        ));
        assert!(
            check_body.contains("FailedtocheckGitHubforupdates:{:#}"),
            "check_if_update_available must log full cause chain with {{:#}}"
        );
        let startup_body = strip_comments_and_ws(fn_body(
            &auto_update_src,
            "pub(crate) async fn startup_update_check_with_fetcher<",
        ));
        assert!(
            startup_body.contains("Startupupdatecheck:failedtofetchlatestversion:{:#}"),
            "startup_update_check_with_fetcher must log full cause chain with {{:#}}"
        );
        let live_manifest_body =
            strip_comments_and_ws(fn_body(&staged_src, "async fn live_manifest_differs("));
        assert!(
            live_manifest_body.contains("format!(\"{e:#}\")"),
            "live_manifest_differs must log full cause chain with {{e:#}}"
        );
    }

    #[test]
    fn update_redirect_policy_rules_cover_github_credentials_ports_and_hop_limit() {
        let u = |s: &str| reqwest::Url::parse(s).unwrap();

        // Host allowlist boundaries.
        for allowed in [
            "github.com",
            "GITHUB.COM",
            "api.github.com",
            "objects.githubusercontent.com",
            "release-assets.githubusercontent.com",
        ] {
            assert!(
                is_allowed_github_release_host(allowed),
                "expected {allowed}"
            );
        }
        for denied in [
            "",
            "evilgithub.com",
            "github.com.evil.example",
            "127.0.0.1",
            "localhost",
            "169.254.169.254",
        ] {
            assert!(!is_allowed_github_release_host(denied), "denied {denied}");
        }

        // GitHub -> githubusercontent.com HTTPS CDN hop is allowed.
        let gh = u("https://github.com/freenet/freenet-core/releases/download/v1.0.0/a.tar.gz");
        let cdn = u("https://objects.githubusercontent.com/github-production-release-asset/1");
        assert_eq!(
            evaluate_update_redirect(std::slice::from_ref(&gh), &cdn),
            Ok(())
        );

        // Embedded credentials are refused even on an allowed host.
        let creds = u("https://user:pass@objects.githubusercontent.com/asset");
        assert_eq!(
            evaluate_update_redirect(std::slice::from_ref(&gh), &creds),
            Err("refusing redirect with embedded credentials")
        );
        let user_only = u("https://user@github.com/asset");
        assert_eq!(
            evaluate_update_redirect(std::slice::from_ref(&gh), &user_only),
            Err("refusing redirect with embedded credentials")
        );

        // HTTPS -> HTTP downgrade is refused.
        let http_cdn = u("http://objects.githubusercontent.com/asset");
        assert_eq!(
            evaluate_update_redirect(std::slice::from_ref(&gh), &http_cdn),
            Err("refusing HTTPS to non-HTTPS redirect")
        );

        // GitHub -> off-host HTTPS is refused.
        let captive = u("https://captive.example/login");
        assert_eq!(
            evaluate_update_redirect(std::slice::from_ref(&gh), &captive),
            Err("refusing redirect outside allowed HTTPS hosts")
        );

        // Non-GitHub HTTPS origin (e.g. local HTTPS test server): same host+port
        // is allowed; different port or different host is refused.
        let local_a = u("https://127.0.0.1:8443/a");
        let local_b = u("https://127.0.0.1:8443/b");
        let local_other_port = u("https://127.0.0.1:9443/b");
        assert_eq!(
            evaluate_update_redirect(std::slice::from_ref(&local_a), &local_b),
            Ok(())
        );
        assert_eq!(
            evaluate_update_redirect(std::slice::from_ref(&local_a), &local_other_port),
            Err("refusing redirect outside allowed HTTPS hosts")
        );
        assert_eq!(
            evaluate_update_redirect(std::slice::from_ref(&local_a), &captive),
            Err("refusing redirect outside allowed HTTPS hosts")
        );

        // MAX_REDIRECTS (10 previous hops) is enforced for both HTTPS and HTTP.
        let ten_https: Vec<reqwest::Url> = (0..10).map(|_| gh.clone()).collect();
        assert_eq!(
            evaluate_update_redirect(&ten_https, &cdn),
            Err("too many redirects")
        );
        let http_local = u("http://127.0.0.1:8080/a");
        let ten_http: Vec<reqwest::Url> = (0..10).map(|_| http_local.clone()).collect();
        assert_eq!(
            evaluate_update_redirect(&ten_http, &http_local),
            Err("too many redirects")
        );
        assert_eq!(
            evaluate_update_redirect(std::slice::from_ref(&http_local), &http_local),
            Ok(())
        );
    }
}

#[cfg(test)]
mod update_state_summary_tests {
    use super::super::rollback::{
        DOWNLOAD_BYTES_PER_DAY, INSTALL_FAILURE_GATE_THRESHOLD, charge_download_bytes_at,
        hold_update_until_at, record_install_failure_at,
    };
    use super::*;
    use std::time::{Duration, SystemTime};

    fn at(secs: u64) -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_secs(secs)
    }

    /// An empty state directory is a node with nothing holding it back, and
    /// every key is present so a collector query never meets a missing one.
    #[test]
    fn a_fresh_node_reports_nothing_held() {
        let dir = tempfile::tempdir().unwrap();
        let summary = update_state_summary_at(dir.path(), at(1_800_000_000), false);
        assert_eq!(
            summary,
            serde_json::json!({
                "disabled": false,
                "update_failures": 0,
                "update_lockout": false,
                "cooldown_version": null,
                "cooldown_failures": 0,
                "cooldown_remaining_secs": 0,
                "hold_reason": null,
                "download_budget_spent": false,
                "download_budget_blocks": false,
                "install_failures_version": null,
                "install_failures": 0,
                "install_gated": false,
            })
        );
    }

    /// Each kind of hold the updater records shows up under its own key.
    #[test]
    fn every_hold_the_updater_records_is_reported() {
        let dir = tempfile::tempdir().unwrap();
        let now = at(1_800_000_000);
        for _ in 0..MAX_UPDATE_FAILURES {
            record_update_failure_at(dir.path());
        }
        hold_update_until_at(
            dir.path(),
            "0.2.200",
            "today's download budget is spent (#5799)",
            now + Duration::from_secs(3600),
            now,
        );
        charge_download_bytes_at(dir.path(), DOWNLOAD_BYTES_PER_DAY, now);
        // Failures stamped at `now` (the recorder stamps the real clock), so
        // the gate is in force at the summary's time.
        super::super::rollback::write_install_failures_at(
            dir.path(),
            &super::super::rollback::InstallFailureState {
                version: "0.2.199".into(),
                count: INSTALL_FAILURE_GATE_THRESHOLD,
                last_failure_unix: 1_800_000_000,
            },
        )
        .unwrap();

        let summary = update_state_summary_at(dir.path(), now, true);

        assert_eq!(summary["disabled"], true);
        assert_eq!(summary["update_failures"], MAX_UPDATE_FAILURES);
        assert_eq!(summary["update_lockout"], true);
        assert_eq!(summary["cooldown_version"], "0.2.200");
        assert_eq!(summary["cooldown_remaining_secs"], 3600);
        assert_eq!(
            summary["hold_reason"],
            "today's download budget is spent (#5799)"
        );
        assert_eq!(summary["download_budget_spent"], true);
        // No staged archive to install instead, so the budget blocks a fetch.
        assert_eq!(summary["download_budget_blocks"], true);
        assert_eq!(summary["install_failures_version"], "0.2.199");
        assert_eq!(summary["install_failures"], INSTALL_FAILURE_GATE_THRESHOLD);
        assert_eq!(summary["install_gated"], true);
    }

    /// One short of each threshold is reported as not held.
    #[test]
    fn counts_below_their_threshold_do_not_read_as_held() {
        let dir = tempfile::tempdir().unwrap();
        let now = at(1_800_000_000);
        for _ in 0..MAX_UPDATE_FAILURES - 1 {
            record_update_failure_at(dir.path());
        }
        for _ in 0..INSTALL_FAILURE_GATE_THRESHOLD - 1 {
            record_install_failure_at(dir.path(), "0.2.199");
        }
        charge_download_bytes_at(dir.path(), DOWNLOAD_BYTES_PER_DAY - 1, now);

        let summary = update_state_summary_at(dir.path(), now, false);

        assert_eq!(summary["update_lockout"], false);
        assert_eq!(summary["install_gated"], false);
        assert_eq!(summary["download_budget_spent"], false);
        // A cooldown whose retry time has passed has none left.
        hold_update_until_at(dir.path(), "0.2.200", "held", now, now);
        let later = update_state_summary_at(dir.path(), now + Duration::from_secs(10), false);
        assert_eq!(later["cooldown_remaining_secs"], 0);
    }

    /// Text from the state files is bounded.
    #[test]
    fn long_text_is_cut_to_the_bound() {
        let dir = tempfile::tempdir().unwrap();
        let now = at(1_800_000_000);
        let long = "x".repeat(SUMMARY_TEXT_MAX_CHARS * 3);
        hold_update_until_at(dir.path(), &long, &long, now + Duration::from_secs(60), now);
        let summary = update_state_summary_at(dir.path(), now, false);
        for key in ["cooldown_version", "hold_reason"] {
            assert_eq!(
                summary[key].as_str().unwrap().chars().count(),
                SUMMARY_TEXT_MAX_CHARS,
                "{key}"
            );
        }
    }
}

#[cfg(test)]
mod auto_update_opt_out_tests {
    //! #6664: the record that tells a supervisor-run `freenet update` the
    //! node was started with auto-update disabled. It can only ever hold an
    //! update back, so everything short of a well-formed record listing this
    //! binary must read as NOT opted out.
    use super::*;
    use std::ffi::OsString;
    use std::path::Path;

    fn record(dir: &Path) -> PathBuf {
        dir.join(AUTO_UPDATE_OPT_OUT_FILE)
    }

    fn binary(dir: &Path, name: &str) -> PathBuf {
        let exe = dir.join(name);
        fs::write(&exe, b"bin").unwrap();
        exe
    }

    #[test]
    fn a_start_with_auto_update_off_records_it_and_one_with_it_on_clears_it() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let exe = binary(dir, "freenet");
        assert!(!auto_update_opted_out_at(dir, &exe), "nothing recorded yet");

        record_auto_update_opt_out_at(dir, &exe, true).unwrap();
        assert!(auto_update_opted_out_at(dir, &exe));
        // Refreshed on every start: writing again neither fails nor duplicates.
        record_auto_update_opt_out_at(dir, &exe, true).unwrap();
        let raw: serde_json::Value =
            serde_json::from_slice(&fs::read(record(dir)).unwrap()).unwrap();
        assert_eq!(raw["exes"].as_array().map(Vec::len), Some(1));

        record_auto_update_opt_out_at(dir, &exe, false).unwrap();
        assert!(!record(dir).exists(), "the last entry gone, the file goes");
        assert!(!auto_update_opted_out_at(dir, &exe));
        record_auto_update_opt_out_at(dir, &exe, false).unwrap();
        assert!(!record(dir).exists(), "clearing nothing creates nothing");
    }

    /// Clearing when there is no record does no I/O: no lock file and no
    /// state directory appear.
    #[test]
    fn clearing_nothing_creates_no_directory_or_lock() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("not-yet-created");
        let exe = binary(tmp.path(), "freenet");
        record_auto_update_opt_out_at(&dir, &exe, false).unwrap();
        assert!(
            !dir.exists(),
            "clearing nothing must not create the state dir"
        );
        let empty = tmp.path().join("empty");
        fs::create_dir(&empty).unwrap();
        record_auto_update_opt_out_at(&empty, &exe, false).unwrap();
        assert_eq!(
            fs::read_dir(&empty).unwrap().count(),
            0,
            "clearing nothing must not take the record lock"
        );
    }

    /// A start the pre-parse scan does not recognise skips the early clear;
    /// the running node's late write with the flag off must then clear it.
    #[test]
    fn the_late_write_clears_what_the_early_scan_missed() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let exe = binary(dir, "freenet");
        record_auto_update_opt_out_at(dir, &exe, true).unwrap();
        let start = argv(&["--id", "update", "network"]);
        assert!(
            !is_node_start_without_opt_out(&start, &subs()),
            "this start is one the early scan misses"
        );
        assert!(
            auto_update_opted_out_at(dir, &exe),
            "so nothing cleared yet"
        );
        record_auto_update_opt_out_at(dir, &exe, false).unwrap();
        assert!(!auto_update_opted_out_at(dir, &exe));
    }

    #[test]
    fn two_installations_sharing_a_state_directory_keep_separate_opt_outs() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let a = binary(dir, "freenet-a");
        let b = binary(dir, "freenet-b");
        record_auto_update_opt_out_at(dir, &a, true).unwrap();
        record_auto_update_opt_out_at(dir, &b, true).unwrap();
        assert!(auto_update_opted_out_at(dir, &a));
        assert!(auto_update_opted_out_at(dir, &b));

        record_auto_update_opt_out_at(dir, &a, false).unwrap();
        assert!(
            !auto_update_opted_out_at(dir, &a),
            "a cleared its own entry"
        );
        assert!(auto_update_opted_out_at(dir, &b), "b's entry survives");

        // A binary that never opted out clears nothing of b's.
        let c = binary(dir, "freenet-c");
        record_auto_update_opt_out_at(dir, &c, false).unwrap();
        assert!(auto_update_opted_out_at(dir, &b));
        assert!(!auto_update_opted_out_at(dir, &c));
    }

    #[test]
    fn the_record_matches_the_binary_however_it_is_named() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let exe = binary(dir, "freenet");
        record_auto_update_opt_out_at(dir, &exe, true).unwrap();
        assert!(auto_update_opted_out_at(
            dir,
            &dir.join(".").join("freenet")
        ));
        #[cfg(unix)]
        {
            let link = dir.join("link");
            std::os::unix::fs::symlink(&exe, &link).unwrap();
            assert!(auto_update_opted_out_at(dir, &link));
            // And removal through the link removes the same entry.
            record_auto_update_opt_out_at(dir, &link, false).unwrap();
            assert!(!auto_update_opted_out_at(dir, &exe));
        }
    }

    #[test]
    fn anything_but_a_well_formed_record_listing_this_binary_is_not_opted_out() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let exe = binary(dir, "freenet");
        let exe_json = serde_json::to_string(&canonical_exe(&exe)).unwrap();
        for body in [
            String::new(),
            "disable-auto-update".into(),
            "{}".into(),
            "null".into(),
            r#"{"exes":[]}"#.into(),
            r#"{"exes":[""]}"#.into(),
            r#"{"exes":7}"#.into(),
            r#"{"exes":["/nonexistent/other/freenet"]}"#.into(),
            // The shape before the set: one binary, a different key.
            format!(r#"{{"exe":{exe_json}}}"#),
            "\u{0}\u{1}garbage".into(),
        ] {
            fs::write(record(dir), &body).unwrap();
            assert!(!auto_update_opted_out_at(dir, &exe), "{body:?}");
        }
        fs::remove_file(record(dir)).unwrap();
        fs::create_dir(record(dir)).unwrap();
        assert!(!auto_update_opted_out_at(dir, &exe), "unreadable");
        let empty = tempfile::tempdir().unwrap();
        assert!(!auto_update_opted_out_at(empty.path(), &exe), "absent");
        // Control: the same binary IS opted out by a well-formed record.
        fs::remove_dir(record(dir)).unwrap();
        fs::write(record(dir), format!(r#"{{"exes":[{exe_json}]}}"#)).unwrap();
        assert!(auto_update_opted_out_at(dir, &exe), "control");
    }

    #[test]
    fn clearing_removes_a_corrupt_or_unreadable_record_and_writing_replaces_it() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let exe = binary(dir, "freenet");
        fs::write(record(dir), "garbage").unwrap();
        record_auto_update_opt_out_at(dir, &exe, false).unwrap();
        assert!(!record(dir).exists(), "corrupt record");
        fs::create_dir(record(dir)).unwrap();
        record_auto_update_opt_out_at(dir, &exe, false).unwrap();
        assert!(!record(dir).exists(), "directory in its place");
        fs::write(record(dir), "garbage").unwrap();
        record_auto_update_opt_out_at(dir, &exe, true).unwrap();
        assert!(
            auto_update_opted_out_at(dir, &exe),
            "rewritten over garbage"
        );
    }

    fn argv(args: &[&str]) -> Vec<OsString> {
        std::iter::once("freenet")
            .chain(args.iter().copied())
            .map(OsString::from)
            .collect()
    }

    fn subs() -> Vec<String> {
        [
            "network",
            "local",
            "service",
            "update",
            "uninstall",
            "open",
            "secrets",
            "verify-release",
            "build-info",
        ]
        .map(String::from)
        .to_vec()
    }

    #[test]
    fn node_starts_without_the_flag_are_recognised_before_parsing() {
        for args in [
            &[][..],
            &["network"],
            &["local"],
            &["network", "--an-option-only-a-newer-release-knows"],
            &["--config-dir", "/x", "network"],
            &["--is-gateway"],
            // Not clearly another subcommand, so a node start.
            &["networkk"],
            // Not the flag: clap rejects a value on it, and the start clears.
            &["network", "--disable-auto-update=false"],
            &["network", "--disable-auto-update=true"],
            // After `--` nothing is an option.
            &["network", "--", "--disable-auto-update"],
            &["--", "--version"],
            // A version flag before the subcommand is dropped: a node runs.
            &["-v", "network"],
            &["--version", "network"],
            &["-v", "local"],
            // `-V` is not this CLI's version flag.
            &["network", "-V"],
        ] {
            assert!(
                is_node_start_without_opt_out(&argv(args), &subs()),
                "{args:?}"
            );
        }
    }

    #[test]
    fn opt_outs_info_flags_and_other_subcommands_are_not() {
        for args in [
            &["network", "--disable-auto-update"][..],
            &["--disable-auto-update", "network"],
            &["--disable-auto-update"],
            &["--version"],
            &["-v"],
            &["network", "-v"],
            &["--help"],
            &["network", "-h"],
            // Help is honoured wherever it appears.
            &["-h", "network"],
            &["--help", "local"],
            &["network", "--version"],
            &["update"],
            &["update", "--force"],
            &["service", "install"],
            &["help"],
            &["help", "network"],
            &["secrets", "status"],
            &["--config-dir", "/x", "uninstall"],
            // A flag value spelled as a subcommand reads as that subcommand.
            &["--config-dir", "update", "network"],
            &["--id", "update", "network"],
        ] {
            assert!(
                !is_node_start_without_opt_out(&argv(args), &subs()),
                "{args:?}"
            );
        }
    }
}
