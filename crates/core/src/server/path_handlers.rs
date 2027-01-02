//! Handle the `web` part of the bundles.
//!
//! Contract web apps are served inside sandboxed iframes to provide origin isolation.
//! The local API server returns a "shell" page that holds the auth token and
//! proxies WebSocket connections via postMessage, while the contract runs in an
//! `<iframe sandbox="allow-scripts allow-forms allow-popups allow-popups-to-escape-sandbox
//!                   allow-downloads allow-modals"
//!         allow="clipboard-read; clipboard-write; fullscreen *">`
//! with an opaque origin that cannot access other contracts' data.
//! The `*` on `fullscreen` is required: a bare `fullscreen` means `fullscreen 'src'`,
//! which cannot match this frame's opaque origin in Firefox or WebKit (only Chromium
//! resolves `'src'` against the src URL). It grants nothing extra — the frame only
//! ever loads this node's own contract bytes.
//! Popups ESCAPE the sandbox: a new tab opened from the iframe is a normal
//! top-level document at the node's real origin, which re-wraps the target
//! contract in a fresh shell + sandboxed frame. That is what makes
//! `target="_blank"` work identically in every browser — the tab is opened by a
//! real user gesture in the frame that received the click, not by the shell from
//! a `message` handler (which Firefox's popup blocker rejects outright, since
//! `message` is not in `dom.popup_allowed_events`). See the head comment in
//! `navigation_interceptor.js`.
//! Sandbox content is protected from top-level access via Sec-Fetch-Dest checks in client_api.rs.

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, LazyLock},
    time::{Duration, SystemTime},
};

use axum::response::{Html, IntoResponse};
use dashmap::DashMap;
use freenet_stdlib::{
    client_api::{
        ClientRequest, ContractRequest, ContractResponse, ErrorKind, HostResponse, RequestError,
    },
    prelude::*,
};
use tokio::time::Instant;
use tokio::{
    fs::File,
    io::AsyncReadExt,
    sync::{OwnedSemaphorePermit, Semaphore, mpsc},
};

use crate::client_events::AuthToken;

use super::{
    ApiVersion, ClientConnection, HostCallbackResult,
    app_packaging::{WebApp, WebContractError},
    client_api::HttpClientApiRequest,
    errors::WebSocketApiError,
};
use tracing::{debug, instrument};

/// Per-contract lock serializing mutations of the webapp cache directory.
///
/// A typical first-time page load of a contract fans out several concurrent
/// subresource requests (`<script>`, `<link>`, `<img>`). Before this lock
/// existed, each one independently observed the cache as cold and raced
/// through `remove_dir_all` + `create_dir_all` + `unpack` against the same
/// target directory, corrupting the unpacked tree and sometimes leaving a
/// valid-looking hash file pointing at a partially-written archive.
///
/// Entries are pruned on webapp cache eviction, failed unpacks, and negative
/// cache hits when no other task holds a handle to the lock. Each lock is a
/// three-word `tokio::sync::Mutex`.
static CONTRACT_CACHE_LOCKS: LazyLock<DashMap<ContractInstanceId, Arc<tokio::sync::Mutex<()>>>> =
    LazyLock::new(crate::util::compact_dashmap);

async fn acquire_cache_lock(instance_id: &ContractInstanceId) -> tokio::sync::OwnedMutexGuard<()> {
    let mutex = CONTRACT_CACHE_LOCKS
        .entry(*instance_id)
        .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
        .clone();
    mutex.lock_owned().await
}

/// Reclaim a per-contract cache lock only when no other task holds a clone of
/// the `Arc` (such as a waiter queued in `acquire_cache_lock`).
/// `DashMap::remove_if` holds the shard write lock across the strong-count
/// check, preventing a concurrent `acquire_cache_lock` from cloning this `Arc`
/// before the removal decision completes.
fn prune_idle_cache_lock(instance_id: &ContractInstanceId) {
    CONTRACT_CACHE_LOCKS.remove_if(instance_id, |_, lock| {
        if Arc::strong_count(lock) == 1 {
            std::sync::atomic::fence(std::sync::atomic::Ordering::Acquire);
            true
        } else {
            false
        }
    });
}

/// How long a contract's extracted webapp cache is trusted before the next
/// request reconciles it against current network state.
///
/// `serve_sandbox_content` (the `?__sandbox=1` iframe handler) and
/// `variable_content` (subresource handler) both serve from the on-disk cache.
/// Without a freshness check, a republished contract keeps serving the old
/// bundle on these paths until the shell root (`/`) is hit again — only
/// `contract_home` unconditionally re-fetches. See #3977.
///
/// A short TTL re-runs `ensure_contract_cached` periodically. The actual
/// re-extraction still only happens when the state hash changed (see
/// `unpack_if_stale`), so the cost of a same-state refresh is one network GET,
/// not a disk rewrite. 30s keeps the publish-then-verify loop snappy while
/// bounding the GET rate to at most one per contract per window.
const CONTRACT_CACHE_REFRESH_TTL: Duration = Duration::from_secs(30);

/// Per-step timeout for the local presence query in `is_locally_known`.
/// Bounds how long a subresource request waits on the node for the
/// connection-id assignment and the diagnostics answer. On elapse the gate
/// fails closed (treats the contract as unknown), so a wedged or spammed node
/// can't pin request tasks open under a spray of unknown keys.
const PRESENCE_QUERY_TIMEOUT: Duration = Duration::from_secs(5);

/// Last time each contract's cache was reconciled against the network via
/// `ensure_contract_cached`. Used to gate the TTL refresh so the sandbox and
/// subresource paths don't issue a network GET on every request.
///
/// Entries are removed alongside the contract directory on webapp cache
/// eviction (`enforce_webapp_cache_budget`). Each entry is a single `Instant`.
static CONTRACT_CACHE_REFRESH: LazyLock<DashMap<ContractInstanceId, Instant>> =
    LazyLock::new(crate::util::compact_dashmap);

/// Per-contract lock serializing the *decision* to issue a staleness-refresh
/// GET, so a fan-out of concurrent subresource requests after the TTL expiry
/// issues at most one `ensure_contract_cached` GET per contract per window.
///
/// This is deliberately distinct from `CONTRACT_CACHE_LOCKS`: that lock guards
/// the on-disk unpack and is re-taken inside `unpack_if_stale`. `tokio`'s mutex
/// is not reentrant, so the refresh gate — which is held *across* the GET (and
/// therefore across `unpack_if_stale`'s own lock acquisition) — must use its
/// own mutex to avoid a self-deadlock.
///
/// Unlike the two maps above, this one is keyed by an instance id an
/// UNAUTHENTICATED caller supplies in the URL, and the entry is created
/// *before* any gate has decided whether the contract is worth fetching. So it
/// is the one per-key map here an attacker can grow at will, and it is capped
/// at [`MAX_REFRESH_LOCKS`] — see `acquire_refresh_lock` and the
/// per-key-collection rule in `.claude/rules/code-style.md`.
static CONTRACT_REFRESH_LOCKS: LazyLock<
    DashMap<ContractInstanceId, Arc<tokio::sync::Mutex<RefreshState>>>,
> = LazyLock::new(crate::util::compact_dashmap);

/// Which terminal-absence answer a suppressed cold fetch should replay.
///
/// `WebSocketApiError` carries no `Clone`/`Copy`, and its two terminal-absence
/// variants map to genuinely different HTTP responses in `errors.rs`
/// (`MissingContract` → 404, no `Retry-After`; `ContractNotFound` → 503 +
/// `Retry-After`). A suppressed request must get the SAME answer the request
/// that recorded the failure got, not an arbitrary pick between them — so this
/// records which one it was, not just that failure occurred.
#[derive(Debug, Clone)]
enum TerminalAbsenceKind {
    ContractNotFound,
    MissingContract,
    /// The contract's state is not an archive this node will unpack (malformed,
    /// or over the unpack limits). The answer is a function of the state, so it
    /// repeats until the state changes; without recording it, every request
    /// re-fetches and re-unpacks the same refused archive. A genuine write
    /// failure (disk full) is recorded too, because it cannot be told apart
    /// from an archive fault at the point it surfaces (see [`unpack_error`]);
    /// it is retried once the refresh window ends.
    ///
    /// Carries the full error text the first request got (bounded by
    /// [`unpack_failed_message`]), so a replayed refusal still says WHY rather
    /// than only that it failed.
    ArchiveRefused(std::sync::Arc<str>),
}

/// The terminal proof of absence a fetch's outcome carries, if any:
/// `MissingContract` (the node's own `GetResponse` carried `contract: None`),
/// `ContractNotFound` (the GET's retry loop exhausted without locating it), or
/// an archive the node refuses to unpack. Anything else (a timeout, a closed
/// channel, `NodeUnavailable`, the `NewId` handshake timing out) is transient
/// and returns `None`.
fn terminal_absence_of(outcome: &FetchOutcome) -> Option<TerminalAbsenceKind> {
    match outcome {
        Err(WebSocketApiError::ContractNotFound { .. }) => {
            Some(TerminalAbsenceKind::ContractNotFound)
        }
        Err(WebSocketApiError::MissingContract { .. }) => {
            Some(TerminalAbsenceKind::MissingContract)
        }
        Err(WebSocketApiError::InvalidParam { error_cause })
            if error_cause.starts_with(UNPACK_FAILED_PREFIX) =>
        {
            Some(TerminalAbsenceKind::ArchiveRefused(
                error_cause.as_str().into(),
            ))
        }
        _ => None,
    }
}

/// Prefix of the error `unpack_if_stale` returns for an archive it refuses,
/// followed by the contract key and, for a `Refused` archive, `: <reason>`.
/// `ensure_contract_cached`'s caller recognises the prefix to record the
/// refusal.
const UNPACK_FAILED_PREFIX: &str = "failed unpacking contract: ";

/// The error `unpack_if_stale` returns when unpacking `key`'s archive fails:
/// always an `InvalidParam` (400) carrying [`unpack_failed_message`].
///
/// Two negative caches build on this:
/// - `RefreshState::last_cold_failure` suppresses repeated cold-cache network
///   GETs on `variable_content` / `serve_sandbox_content` for the TTL window
///   whenever `InvalidParam` starts with [`UNPACK_FAILED_PREFIX`].
/// - `WebappCache::negative_unpack_cache` caches deterministic archive failures
///   (`Refused` and `UnpackingError`, including duplicate/colliding entries,
///   stream-limit violations, and mid-file truncation) by
///   `(ContractInstanceId, blake3 state_hash)` inside `unpack_if_stale` so all
///   routes (including `contract_home`) skip re-unpacking until the contract
///   state changes. Genuine local filesystem errors (`StoringError`) are
///   excluded from `negative_unpack_cache` so disk faults recover on retry.
fn unpack_error(key: &str, err: &WebContractError) -> WebSocketApiError {
    WebSocketApiError::InvalidParam {
        error_cause: unpack_failed_message(key, err),
    }
}

/// The 400 body for an archive this node will not serve.
///
/// A [`WebContractError::Refused`] reason is appended: it names the limit and
/// the size, and without it a site's author sees only that the page failed
/// (the 0.2.161 media-site refusal was reported with exactly that). Any other
/// error stays generic, since an I/O error can carry a local filesystem path
/// and this body is shown at the node's origin, including on hosted nodes.
///
/// The reason is cut to [`REFUSAL_REASON_MAX_CHARS`]. `Refused` already bounds
/// the archive-controlled path it quotes; this is the backstop, because the
/// result is served on every request and kept in the negative cache
/// (`TerminalAbsenceKind::ArchiveRefused`).
fn unpack_failed_message(key: &str, err: &WebContractError) -> String {
    match err {
        WebContractError::Refused(reason) => {
            let mut shown: String = reason.chars().take(REFUSAL_REASON_MAX_CHARS).collect();
            if shown.len() < reason.len() {
                shown.push_str("...");
            }
            format!("{UNPACK_FAILED_PREFIX}{key}: {shown}")
        }
        WebContractError::UnpackingError(_)
        | WebContractError::StoringError(_)
        | WebContractError::FileNotFound(_) => format!("{UNPACK_FAILED_PREFIX}{key}"),
    }
}

/// Most characters of a refusal reason [`unpack_failed_message`] passes on.
const REFUSAL_REASON_MAX_CHARS: usize = 512;

impl TerminalAbsenceKind {
    fn into_error(self, instance_id: ContractInstanceId) -> WebSocketApiError {
        match self {
            TerminalAbsenceKind::ContractNotFound => {
                WebSocketApiError::ContractNotFound { instance_id }
            }
            TerminalAbsenceKind::MissingContract => {
                WebSocketApiError::MissingContract { instance_id }
            }
            TerminalAbsenceKind::ArchiveRefused(error_cause) => WebSocketApiError::InvalidParam {
                error_cause: error_cause.to_string(),
            },
        }
    }
}

/// What a contract's refresh lock guards, beyond the decision itself.
///
/// Kept inside the mutex rather than in a map of its own because the mutex is
/// already the thing that serializes refreshers for one contract, and a second
/// map keyed by a contract id from the URL would be another unbounded per-key
/// collection to bound (`.claude/rules/code-style.md`).
#[derive(Default, Debug)]
struct RefreshState {
    /// When a COLD fetch last failed, for which contract, and with which
    /// terminal-absence answer.
    ///
    /// Without this, every subresource on a page pointing at a contract nobody
    /// can find pays its own full network GET, one after another, because each
    /// queued follower re-checks the cache, still finds it cold, and tries
    /// again: a page with 30 such images spends 30 sequential fetches getting
    /// 30 identical answers. Recording the failure lets the followers stop.
    ///
    /// The id is carried because [`REFRESH_LOCK_OVERFLOW`] stripes are shared
    /// between contracts, so a stripe's state may describe a different one.
    last_cold_failure: Option<(ContractInstanceId, Instant, TerminalAbsenceKind)>,
}

impl RefreshState {
    /// The terminal-absence answer to replay for `instance_id`, if a cold
    /// fetch for it failed recently enough that trying again now would just
    /// repeat it.
    fn cold_fetch_failed_recently(
        &self,
        instance_id: &ContractInstanceId,
    ) -> Option<TerminalAbsenceKind> {
        self.last_cold_failure.as_ref().and_then(|(id, at, kind)| {
            (id == instance_id && at.elapsed() < CONTRACT_CACHE_REFRESH_TTL).then(|| kind.clone())
        })
    }
}

/// Cap on retained entries in [`CONTRACT_REFRESH_LOCKS`].
///
/// Generous next to the number of web contracts a node realistically serves,
/// so the prune below effectively never runs in normal operation; it exists so
/// a spray of never-seen keys cannot grow the map without limit.
const MAX_REFRESH_LOCKS: usize = 4096;

/// Shared mutexes used once [`CONTRACT_REFRESH_LOCKS`] is full — see
/// [`refresh_lock_for`].
///
/// A contract maps to a stripe by hash, so two requests for the SAME contract
/// still land on the same mutex and still coalesce. Unrelated contracts sharing
/// a stripe serialize their refresh decisions, which is the price of the
/// overflow state and is why there are enough stripes to make it rare.
const REFRESH_LOCK_OVERFLOW_STRIPES: usize = 64;

static REFRESH_LOCK_OVERFLOW: LazyLock<Vec<Arc<tokio::sync::Mutex<RefreshState>>>> =
    LazyLock::new(|| {
        (0..REFRESH_LOCK_OVERFLOW_STRIPES)
            .map(|_| Arc::new(tokio::sync::Mutex::new(RefreshState::default())))
            .collect()
    });

/// Serializes ADMISSION of new entries to [`CONTRACT_REFRESH_LOCKS`], so
/// [`MAX_REFRESH_LOCKS`] is enforced at insertion rather than approached from
/// both sides at once.
///
/// A plain `len()` check before `insert` is not the cap it looks like: two
/// callers for distinct keys can both read `len() == MAX - 1` and both insert.
/// The overshoot is small, but the per-key-collection rule in
/// `.claude/rules/code-style.md` asks for a maximum enforced at insertion time,
/// and "usually about 4096" is not that. Lookups of an EXISTING lock never take
/// this, so the cost falls only on first sight of a contract, and nothing
/// awaits while holding it.
static REFRESH_LOCK_ADMISSION: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

/// The mutex that coalesces refresh decisions for `instance_id`, keeping
/// [`CONTRACT_REFRESH_LOCKS`] at or under [`MAX_REFRESH_LOCKS`] entries.
///
/// When the map is full, entries no other task holds are dropped first. The
/// `Arc::strong_count == 1` test is what makes that safe: a count of one means
/// the map is the only owner, so no task is waiting on or holding that mutex
/// and re-creating it later cannot break mutual exclusion. `retain` takes each
/// shard's write lock while it runs, so a task racing to clone an entry either
/// gets it first (count 2, retained) or blocks and then creates a fresh one.
///
/// If nothing can be pruned — every one of 4096 contracts refreshing at
/// once — the caller gets a stripe from [`REFRESH_LOCK_OVERFLOW`] rather than a
/// private mutex. A private mutex would silently drop coalescing exactly when
/// the node is busiest, and a warm-but-stale refresh takes no speculative-fetch
/// permit, so nothing else would bound the duplicate GETs that follow.
///
/// Returns the `Arc` rather than the guard so no DashMap reference is alive
/// when the caller awaits the mutex. Holding one across that await would pin a
/// shard's read lock for the length of a network GET, blocking every insert and
/// the prune sweep itself on contracts that merely hash to the same shard.
fn refresh_lock_for(instance_id: &ContractInstanceId) -> Arc<tokio::sync::Mutex<RefreshState>> {
    if let Some(existing) = CONTRACT_REFRESH_LOCKS.get(instance_id).map(|e| e.clone()) {
        return existing;
    }

    let _admission = REFRESH_LOCK_ADMISSION.lock();
    // Re-check: another admission may have inserted this key while we queued.
    if let Some(existing) = CONTRACT_REFRESH_LOCKS.get(instance_id).map(|e| e.clone()) {
        return existing;
    }

    if CONTRACT_REFRESH_LOCKS.len() >= MAX_REFRESH_LOCKS {
        CONTRACT_REFRESH_LOCKS.retain(|_, lock| Arc::strong_count(lock) > 1);
    }
    if CONTRACT_REFRESH_LOCKS.len() >= MAX_REFRESH_LOCKS {
        tracing::debug!(
            "webapp cache: refresh-lock table full; {instance_id} shares an overflow stripe"
        );
        return overflow_refresh_lock(instance_id);
    }

    let mutex = Arc::new(tokio::sync::Mutex::new(RefreshState::default()));
    CONTRACT_REFRESH_LOCKS.insert(*instance_id, mutex.clone());
    mutex
}

/// Deterministic overflow stripe for `instance_id` — the same contract always
/// gets the same one, which is what preserves coalescing when the lock table is
/// full.
fn overflow_refresh_lock(
    instance_id: &ContractInstanceId,
) -> Arc<tokio::sync::Mutex<RefreshState>> {
    use std::hash::Hasher;
    let mut hasher = ahash::AHasher::default();
    hasher.write(instance_id.as_bytes());
    REFRESH_LOCK_OVERFLOW[hasher.finish() as usize % REFRESH_LOCK_OVERFLOW_STRIPES].clone()
}

async fn acquire_refresh_lock(
    instance_id: &ContractInstanceId,
) -> tokio::sync::OwnedMutexGuard<RefreshState> {
    refresh_lock_for(instance_id).lock_owned().await
}

/// How many *speculative* webapp fetches a node will have in flight at once.
///
/// A speculative fetch is a cold-cache network GET for a contract this node has
/// no local trace of — the shape an attacker gets by spraying random keys at
/// `/v{1,2}/contract/web/<KEY>/<path>` (#3945), and equally the shape a
/// legitimate cross-contract `<img src>` takes the first time anyone on this
/// node loads it (#3940). The two are indistinguishable at the HTTP layer, so
/// the bound is on CONCURRENCY rather than on who is asking: real subresource
/// loads are a handful of distinct contracts and never approach it, while a
/// spray saturates it and every further key is refused without touching the
/// network.
///
/// 32 is well above what a page load needs (a page pulls subresources from one
/// or two contracts) and well below what would make the fan-out interesting to
/// an attacker.
///
/// Be precise about what it bounds: CONCURRENT speculative GETs, not their
/// rate. A GET for a key nobody has ends when its retry loop is exhausted,
/// which is usually well before the stall timeout, so the sustained rate
/// is 32 divided by however long a failing GET actually takes. What bounds the
/// rate for a REPEATED key is `RefreshState::last_cold_failure`, which stops
/// the same dead contract being re-fetched inside the TTL window; a sprayer
/// using fresh keys every time gets no benefit from that and is bounded only by
/// the concurrency.
const SPECULATIVE_FETCH_LIMIT: usize = 32;

/// How long a cold request queues for a permit before giving up on the lane.
///
/// `tokio`'s semaphore hands out permits FIFO, so queueing briefly is what
/// stops a client that holds `SPECULATIVE_FETCH_LIMIT` requests open from
/// starving everyone else — without it, a saturated lane means every other
/// caller falls back to the presence query and a legitimate first-ever
/// subresource load fails for exactly the reason #5406 was filed about. The
/// wait is short because a queued request holds nothing but a task: a caller
/// that gives up still has the presence-query fallback and, failing that, a
/// fast 404.
const SPECULATIVE_FETCH_WAIT: Duration = Duration::from_secs(2);

/// Take `CONTRACT_CACHE_LOCKS[instance_id]` without waiting. `None` means an
/// unpack for that contract is in flight, which is exactly when the eviction
/// sweep must leave the entry alone.
fn try_acquire_cache_lock(
    instance_id: &ContractInstanceId,
) -> Option<tokio::sync::OwnedMutexGuard<()>> {
    let mutex = CONTRACT_CACHE_LOCKS
        .entry(*instance_id)
        .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
        .clone();
    mutex.try_lock_owned().ok()
}

// =============================================================================
// Webapp cache size bound (LRU)
// =============================================================================

/// Total charged size (file bytes plus a per-entry allowance, see `dir_size`)
/// the extracted webapp cache may occupy before the least-recently-used entries
/// are evicted.
///
/// The cache is a pure, recomputable artifact — an unpacked web archive that
/// `unpack_if_stale` re-extracts whenever the contract state hash changes — so
/// a miss costs one re-unpack of state the node already has, and nothing else
/// in the node depends on an entry existing. Until this bound existed the
/// directory had per-contract staleness replacement but no global limit, so it
/// grew by one entry for every webapp the user ever opened and never shrank
/// (measured: 325 MB / 61 entries on one peer, 1.2 GB / 82 entries on another,
/// with entries up to six months untouched).
///
/// Sizes are charged, not raw: each file's bytes plus a per-entry allowance
/// for every file and folder (see `dir_size`). The budget must hold one maximal
/// archive (`MAX_UNPACKED_TOTAL_BYTES`, 256 MiB, sized to admit a measured 53
/// MB media-heavy site with headroom, plus 4 KiB for each of up to 16384
/// entries: 320 MiB), so it is 512 MiB. A typical unpacked webapp is a few hundred KB to a few MB, so
/// the budget still keeps the last dozens of distinct webapps the user browsed
/// while cutting about 60% of the worst observed footprint (1.2 GB).
/// This LRU cap is the only thing that bounds these bytes. Since #5007
/// `ring/hosting/disk_usage.rs` also measures and reports the cache, but does
/// NOT charge it against the hosting disk budget (#5853 tracks whether it
/// should; hosting eviction has no lever on webapp entries, and the cache may
/// sit on a different mount than the one the budget's free-space term measures).
const WEBAPP_CACHE_MAX_BYTES: u64 = 512 * 1024 * 1024;

// One archive must fit the budget on its own: the sweep never evicts the entry
// that triggered it (`in_use`), so an entry larger than the budget would stay
// over it. The unpack limits guarantee that cannot happen. `dir_size` charges
// every file and folder `TAR_ENTRY_OVERHEAD_BYTES` on top of its bytes, and
// unpack counts every folder it creates as an entry, so the most one archive
// can be charged is its byte limit plus that allowance per entry:
// `MAX_DECOMPRESSED_STREAM_BYTES`, 320 MiB.
const _: () = assert!(super::app_packaging::MAX_DECOMPRESSED_STREAM_BYTES < WEBAPP_CACHE_MAX_BYTES);

/// Most archives this node unpacks to disk at once.
///
/// `unpack_if_stale` holds only a per-contract lock, so without this bound N
/// different contracts could each write up to `MAX_UNPACKED_TOTAL_BYTES` before
/// the cache sweep runs. Worst-case transient disk is
/// `MAX_CONCURRENT_UNPACKS * MAX_DECOMPRESSED_STREAM_BYTES` = 4 x 320 MiB
/// (bytes plus a block per entry) = 1.25 GiB,
/// which exceeds [`WEBAPP_CACHE_MAX_BYTES`] until the sweep catches up. Further
/// unpacks queue for a permit rather than being refused.
const MAX_CONCURRENT_UNPACKS: usize = 4;

/// Largest cached file the handlers will read whole into memory, for the two
/// cases that rewrite text (`.js` and HTML pages). Everything else is streamed
/// by `ServeFile`. Real bundles are well under 1 MB; this is far above that, and
/// the rewrite holds about three copies (bytes, `String`, rewritten `String`)
/// so memory per request stays under about 50 MB.
const MAX_REWRITTEN_ASSET_BYTES: u64 = 16 * 1024 * 1024;

/// Bumped whenever the unpack rules change, so a cache written under older,
/// weaker rules no longer matches the stored state hash and is unpacked again
/// (and rejected, if it violates the new limits) on the next reconcile.
const WEBAPP_CACHE_FORMAT: u64 = 3;

/// Read `path` whole, refusing files larger than `limit` bytes. The bound is
/// enforced on the bytes actually read, not on the file's reported length, so a
/// file that grows or is sparse cannot exceed it.
async fn read_file_bounded(path: &Path, limit: u64) -> std::io::Result<Vec<u8>> {
    let file = File::open(path).await?;
    let mut buf = Vec::new();
    file.take(limit + 1).read_to_end(&mut buf).await?;
    if buf.len() as u64 > limit {
        return Err(std::io::Error::other(format!(
            "{} is larger than the {limit} byte limit for rewritten assets",
            path.display()
        )));
    }
    Ok(buf)
}

/// How long an entry is protected from eviction after this process last served
/// from it.
///
/// This is the in-flight-request guard: a request records an access before it
/// touches the cache, so a sweep running concurrently skips the entry instead of
/// competing with the request for it. It must therefore comfortably exceed the
/// [`SHARED_FETCH_MAX_WAIT`] a request may spend in `ensure_contract_cached`
/// merely waiting on the node before reading the unpacked files; a const
/// assertion below pins that.
///
/// The guard is a *strong preference*, not an interlock: the check and the
/// `remove_dir_all` are not atomic, and the record is per-process while the
/// directory is per-user, so an eviction racing a request remains possible in
/// principle (see [`enforce_webapp_cache_budget`]). What that costs is bounded:
/// on Unix an already-opened file survives unlinking, and `ServeFile` opens the
/// descriptor before streaming, so a slow download cannot be truncated
/// mid-flight; the worst case is a request that has not opened the file yet
/// falling back to a 404 or a refetch of a cache that is recomputable anyway.
///
/// Being time-bounded is load-bearing (see the cleanup-exemption rule in
/// AGENTS.md): the exemption always expires, so no entry can become permanently
/// un-evictable by being touched once.
const WEBAPP_CACHE_EVICTION_MIN_IDLE: Duration = Duration::from_secs(180);

// The guard must outlast the longest a request waits on a fetch.
const _: () = assert!(
    WEBAPP_CACHE_EVICTION_MIN_IDLE.as_secs() > SHARED_FETCH_MAX_WAIT.as_secs(),
    "the eviction in-flight guard must exceed the longest request wait"
);

/// How often an entry's on-disk last-used marker (the `{key}.hash` mtime) is
/// refreshed while it is being served.
///
/// Serving a webapp fans out many subresource requests, so refreshing the mtime
/// on every one would add a filesystem timestamp update per request for no
/// benefit. Throttling to one refresh per contract per 5 minutes keeps the
/// on-disk LRU signal accurate to within 5 minutes, which is far finer than the
/// horizon eviction actually discriminates on (hours to months).
const WEBAPP_CACHE_ACCESS_TOUCH_INTERVAL: Duration = Duration::from_secs(300);

/// Most entries one sweep will delete before giving up and leaving the rest to
/// the next one.
///
/// Steady state evicts zero or one entry per unpack, so this never binds there.
/// It exists for the ONE-OFF case this whole change is motivated by: the first
/// sweep on a node that upgrades with an unbounded legacy cache. The 1.2 GB /
/// 82-entry directory measured on a real peer would otherwise do ~78
/// `remove_dir_all`s inline before the shell page returns — a visible stall on
/// the first webapp load after an upgrade. Capped, that backlog drains over the
/// next handful of unpacks (plus the debounced reconcile sweep) instead of
/// landing on one request.
///
/// Note this bounds the *deletion* half only. The directory walk that precedes
/// it is proportional to the tree and is not capped — it is the price of
/// knowing the size at all, it runs on `spawn_blocking` rather than the
/// reactor, and it shrinks with the cache over the first few sweeps.
const WEBAPP_CACHE_MAX_EVICTIONS_PER_SWEEP: usize = 8;

/// Minimum interval between budget sweeps that were triggered by a *reconcile*
/// rather than by an unpack.
///
/// An unpack is the only event that grows the cache, so it always sweeps. But a
/// node upgrading with an already-oversized cache may reconcile contracts whose
/// state hash never changes and therefore never unpack, so the reconcile path
/// also gets a chance to sweep — debounced, because unlike an unpack it is not
/// itself expensive and would otherwise pay for a directory walk on every
/// 30-second refresh of every contract.
const WEBAPP_CACHE_SWEEP_INTERVAL: Duration = Duration::from_secs(600);

/// Per-contract record of how recently this process served from the entry.
#[derive(Clone, Copy)]
struct CacheAccess {
    /// Last time any handler served (or attempted to serve) this contract.
    /// Drives the in-flight eviction guard.
    last_access: Instant,
    /// Last time `last_access` was mirrored onto the `{key}.hash` mtime.
    /// Drives the touch throttle only.
    last_persisted: Instant,
}

/// In-memory last-access record, mirrored to disk at
/// `WEBAPP_CACHE_ACCESS_TOUCH_INTERVAL` granularity.
///
/// Bounded by the number of entries actually on disk, which
/// `WEBAPP_CACHE_MAX_BYTES` bounds in turn: it is only ever written where the
/// cache entry is known to exist (a warm `{key}.hash`, or a fetch that just
/// populated one), and the sweep drops the record when it evicts the entry.
/// That gating is load-bearing, not incidental — `variable_content` is reachable
/// unauthenticated with an arbitrary key, so recording an access for a key that
/// has not yet produced a cache entry would hand an attacker an unbounded
/// per-key map (see the per-key-collection rule in
/// `.claude/rules/code-style.md`).
static WEBAPP_CACHE_ACCESS: LazyLock<DashMap<ContractInstanceId, CacheAccess>> =
    LazyLock::new(crate::util::compact_dashmap);

/// What caused a budget sweep to be considered.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum SweepTrigger {
    /// The cache just grew — always sweep.
    Unpack,
    /// The cache was reconciled but not rewritten — sweep at most once per
    /// `WEBAPP_CACHE_SWEEP_INTERVAL`.
    Reconcile,
}

/// Sweep bookkeeping for one cache directory: when the last sweep ran (the
/// reconcile debounce) and whether one is running right now.
#[derive(Default, Debug)]
struct SweepState {
    last_sweep: Option<Instant>,
    in_progress: bool,
}

/// Cap on entries retained in [`WebappCache`]'s negative unpack cache.
///
/// Each entry holds one `ContractInstanceId`, its 32-byte `blake3` state hash,
/// and the bounded refusal/unpack error message, keeping worst-case memory well
/// under 512 KiB. Uses LRU eviction so busy keys never starve newcomers.
const MAX_NEGATIVE_UNPACK_ENTRIES: usize = 512;

/// Bounded LRU negative cache of deterministic web-archive unpack failures
/// (`Refused` and `UnpackingError`), keyed by `(ContractInstanceId, state_hash)`.
///
/// Transient local filesystem errors (`StoringError`) are excluded so disk
/// faults can recover on retry.
struct UnpackNegativeCache {
    entries: lru::LruCache<ContractInstanceId, ([u8; 32], Arc<str>)>,
}

impl std::fmt::Debug for UnpackNegativeCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnpackNegativeCache")
            .field("len", &self.entries.len())
            .finish()
    }
}

impl Default for UnpackNegativeCache {
    fn default() -> Self {
        Self {
            // Infallible by construction: MAX_NEGATIVE_UNPACK_ENTRIES is 512 > 0.
            // Use `sparse` so the cache allocates lazily rather than eagerly sizing
            // its hash table for 512 entries up front.
            entries: lru::LruCache::sparse(
                std::num::NonZeroUsize::new(MAX_NEGATIVE_UNPACK_ENTRIES).unwrap(),
            ),
        }
    }
}

impl UnpackNegativeCache {
    fn get(&mut self, id: &ContractInstanceId, state_hash: &[u8; 32]) -> Option<Arc<str>> {
        if let Some((cached_hash, _)) = self.entries.peek(id) {
            if cached_hash == state_hash {
                return self.entries.get(id).map(|(_, msg)| Arc::clone(msg));
            }
        }
        None
    }

    fn insert(&mut self, id: ContractInstanceId, state_hash: [u8; 32], error_cause: Arc<str>) {
        self.entries.put(id, (state_hash, error_cause));
    }

    fn remove(&mut self, id: &ContractInstanceId) {
        self.entries.pop(id);
    }
}

/// Where the extracted webapp cache lives, how large it may grow, and how often
/// that bound is enforced.
///
/// **Injected from the node's configuration, never read from a global.** Every
/// path the handlers touch (`<key>/`, `<key>.hash`, and the sweep root) is
/// derived from `root`, which the router builds once from
/// `WebsocketApiConfig::webapp_cache_dir` and hands to every handler through the
/// axum `State`.
///
/// That injection is a safety property, not a convenience, and it took two
/// attempts to get right. The sweep DELETES, and several tests drive
/// `unpack_if_stale` end to end, so a root read from a process global made
/// `cargo test -p freenet` evict the developer's real
/// `~/.cache/freenet/webapp_cache` down to the production budget, and, because
/// the in-flight guards are per-process while the directory is per-user, it
/// could evict entries a node running as the same user was actively serving.
/// The first fix gated a temp-dir redirect on `#[cfg(test)]`, which covers unit
/// tests only: `cfg(test)` is false when an integration test links the lib as an
/// ordinary dependency, so `tests/playwright_shell.rs` (which boots a real node
/// and fetches a shell page on a plain `cargo test`) still swept the real cache.
/// Threading the root has no such blind spot: a caller that does not supply one
/// does not compile.
///
/// Because the root comes from the node's config, a test node pointed at a
/// `tempfile::tempdir()` data dir gets an isolated cache for free, and two nodes
/// run by the same user no longer share one directory.
#[derive(Clone, Debug)]
pub(crate) struct WebappCache {
    root: PathBuf,
    max_bytes: u64,
    sweep: Arc<parking_lot::Mutex<SweepState>>,
    /// Permits for in-flight speculative fetches - see
    /// [`SPECULATIVE_FETCH_LIMIT`].
    ///
    /// Carried here rather than in a process global for the same reason `root`
    /// is: the bound belongs to a node, and a process can run several (the
    /// simulation harness does). A global would let one simulated node's
    /// traffic refuse another's.
    speculative_fetches: Arc<Semaphore>,
    /// Permits for in-flight unpacks, see [`MAX_CONCURRENT_UNPACKS`]. Per node
    /// for the same reason as `speculative_fetches`.
    unpacks: Arc<Semaphore>,
    /// Bounded LRU negative cache of deterministic unpack failures by
    /// `(ContractInstanceId, state_hash)`. Per node so simulated nodes and
    /// tests stay isolated.
    negative_unpack_cache: Arc<parking_lot::Mutex<UnpackNegativeCache>>,
    /// Contract fetches running right now, so a reload or a concurrent request
    /// for the same contract attaches to the GET in flight instead of starting
    /// another (#6639). See [`InflightFetches`]. Per node, like the other
    /// shared state here.
    inflight_fetches: InflightFetches,
    /// Names this node among the nodes of one process, for the progress cells
    /// its gateway fetches register (`util::get_progress`). Filled when the node
    /// wires its `OpManager` into the server, shared with `HttpClientApi`.
    node_key: Arc<std::sync::OnceLock<crate::util::get_progress::NodeKey>>,
}

impl WebappCache {
    /// The handle the node fills with its identity at startup.
    pub(crate) fn node_key_handle(
        &self,
    ) -> Arc<std::sync::OnceLock<crate::util::get_progress::NodeKey>> {
        self.node_key.clone()
    }

    #[cfg(test)]
    pub(crate) fn node_key_for_test(&self) -> Option<crate::util::get_progress::NodeKey> {
        self.node_key.get().copied()
    }

    #[cfg(test)]
    fn set_node_key_for_test(&self, key: crate::util::get_progress::NodeKey) {
        self.node_key.set(key).expect("set once per test cache");
    }

    /// The cache a node serves from, bounded by [`WEBAPP_CACHE_MAX_BYTES`].
    ///
    /// One instance per server, cloned into the router state, so the sweep
    /// debounce and in-progress flag are shared across that node's requests.
    ///
    /// Creates the directory and names it in the log, once, here: this is where
    /// the cache takes ownership of a path it will DELETE from, and nothing else
    /// in the node identifies that path. An operator asking "what is removing
    /// files from here" or "where did this disk go" otherwise has nowhere to
    /// look, and a sweeper should say which directory it sweeps.
    ///
    /// Creating it eagerly also converts the two silent-misconfiguration shapes
    /// into a startup warning: a root that exists as a FILE, or one that cannot
    /// be created (permissions, read-only mount). Either leaves every unpack
    /// failing and the sweep scanning nothing, i.e. a cache that never populates
    /// and a bound that never runs, with no error surfaced anywhere because both
    /// paths are best-effort by design. That failure is not fatal and must not
    /// be, since the node serves everything except web contracts perfectly well,
    /// so this warns and carries on rather than refusing to start.
    pub(crate) fn with_root(root: PathBuf) -> Self {
        match std::fs::create_dir_all(&root) {
            Ok(()) => tracing::info!(
                path = %root.display(),
                max_bytes = WEBAPP_CACHE_MAX_BYTES,
                "webapp cache: unpacked web contracts are cached here; \
                 least-recently-used entries are DELETED from here to hold the \
                 directory under its size bound"
            ),
            Err(err) => tracing::warn!(
                path = %root.display(),
                "webapp cache: cannot create the cache directory ({err}); web \
                 contracts will fail to unpack and the size bound will not run. \
                 Check that the path is a directory and is writable, or point \
                 the node elsewhere with FREENET_WEBAPP_CACHE_DIR."
            ),
        }
        Self {
            root,
            max_bytes: WEBAPP_CACHE_MAX_BYTES,
            sweep: Arc::new(parking_lot::Mutex::new(SweepState::default())),
            speculative_fetches: Arc::new(Semaphore::new(SPECULATIVE_FETCH_LIMIT)),
            unpacks: Arc::new(Semaphore::new(MAX_CONCURRENT_UNPACKS)),
            inflight_fetches: InflightFetches::default(),
            node_key: Arc::default(),
            negative_unpack_cache: Arc::new(
                parking_lot::Mutex::new(UnpackNegativeCache::default()),
            ),
        }
    }

    /// Claim one of this node's speculative-fetch permits, waiting at most
    /// [`SPECULATIVE_FETCH_WAIT`] for one to come free.
    ///
    /// The wait is bounded rather than absent so the lane stays fair (see
    /// [`SPECULATIVE_FETCH_WAIT`]), and bounded rather than open-ended so a
    /// request never queues behind a network GET — that would be the
    /// resource exhaustion the bound exists to prevent.
    async fn speculative_fetch_slot(&self) -> Option<OwnedSemaphorePermit> {
        let lane = self.speculative_fetches.clone();
        // Fast path: a free permit costs no timer and no queue.
        if let Ok(slot) = lane.clone().try_acquire_owned() {
            return Some(slot);
        }
        tokio::time::timeout(SPECULATIVE_FETCH_WAIT, lane.acquire_owned())
            .await
            .ok()
            .and_then(Result::ok)
    }

    /// The directory this cache owns — i.e. the one its sweep deletes from.
    #[cfg(test)]
    pub(crate) fn root(&self) -> &Path {
        &self.root
    }

    /// Directory the contract's web archive is unpacked into.
    fn entry_dir(&self, instance_id: &ContractInstanceId) -> PathBuf {
        self.root.join(instance_id.encode())
    }

    /// The `{key}.hash` sentinel: holds the unpacked state's hash, doubles as
    /// the "cache is populated" marker and as the LRU last-used timestamp.
    fn hash_path(&self, instance_id: &ContractInstanceId) -> PathBuf {
        self.root.join(format!("{}.hash", instance_id.encode()))
    }

    fn get_negative_unpack(
        &self,
        instance_id: &ContractInstanceId,
        state_hash: &[u8; 32],
    ) -> Option<Arc<str>> {
        self.negative_unpack_cache
            .lock()
            .get(instance_id, state_hash)
    }

    #[cfg(test)]
    fn clear_negative_unpack(&self, instance_id: &ContractInstanceId) {
        self.negative_unpack_cache.lock().remove(instance_id);
    }
}

/// Clears `in_progress` however the sweep ends, so a panic mid-sweep cannot
/// wedge the flag on and suppress every future sweep.
struct SweepInProgress(Arc<parking_lot::Mutex<SweepState>>);

impl Drop for SweepInProgress {
    fn drop(&mut self) {
        self.0.lock().in_progress = false;
    }
}

/// One `<instance_id>` entry of the webapp cache as seen by a sweep.
struct WebappCacheEntry {
    instance_id: ContractInstanceId,
    /// The name as it appears on disk — the directory name and the `{key}.hash`
    /// stem, which `scan_webapp_cache` has verified round-trips through
    /// `ContractInstanceId`.
    encoded: String,
    /// Unpacked tree plus the sentinel hash file.
    bytes: u64,
    /// Last-used proxy — see `scan_webapp_cache`.
    last_used: SystemTime,
}

/// Outcome of one sweep. Returned rather than logged-only so tests can assert
/// on the decisions instead of on filesystem side effects alone.
#[derive(Default, Debug)]
struct WebappCacheSweep {
    total_before: u64,
    bytes_freed: u64,
    evicted: Vec<ContractInstanceId>,
}

/// Record that `instance_id` is being served right now, and report whether the
/// on-disk last-used marker is due for a refresh.
///
/// Pure in-memory and synchronous: this runs on every request, so it must not
/// touch the filesystem. The (rare) disk refresh is the caller's job.
fn record_cache_access(instance_id: ContractInstanceId) -> bool {
    use dashmap::mapref::entry::Entry;

    let now = Instant::now();
    match WEBAPP_CACHE_ACCESS.entry(instance_id) {
        Entry::Occupied(mut occupied) => {
            let access = occupied.get_mut();
            access.last_access = now;
            if now.duration_since(access.last_persisted) >= WEBAPP_CACHE_ACCESS_TOUCH_INTERVAL {
                access.last_persisted = now;
                true
            } else {
                false
            }
        }
        Entry::Vacant(vacant) => {
            vacant.insert(CacheAccess {
                last_access: now,
                last_persisted: now,
            });
            true
        }
    }
}

/// True while `instance_id` is inside its post-access eviction grace window.
fn accessed_recently(instance_id: &ContractInstanceId) -> bool {
    WEBAPP_CACHE_ACCESS
        .get(instance_id)
        .map(|access| access.last_access.elapsed() < WEBAPP_CACHE_EVICTION_MIN_IDLE)
        .unwrap_or(false)
}

/// Mirror the last-access time onto the `{key}.hash` mtime, which is what
/// survives a restart and is what the sweep ranks on.
///
/// A timestamp-only update (`filetime::set_file_mtime`, which opens the file and
/// calls `futimens`) rather than a rewrite: the sentinel's *contents* are the
/// state hash that `unpack_if_stale` compares against, and rewriting them would
/// race a concurrent unpack. Best effort — a missing file (cold cache) or a
/// read-only cache dir must never fail a user request.
#[allow(
    deprecated,
    reason = "filetime deprecates set_file_mtime on rustc >= 1.99 in favour of std::fs::set_times, which needs rustc 1.99; our rust-version is 1.95"
)]
async fn persist_cache_access_marker(hash_path: PathBuf) {
    let result = tokio::task::spawn_blocking(move || {
        filetime::set_file_mtime(&hash_path, filetime::FileTime::now())
    })
    .await;
    match result {
        Ok(Ok(())) => {}
        Ok(Err(err)) => debug!("webapp cache: could not refresh last-used marker: {err}"),
        Err(err) => debug!("webapp cache: last-used marker task failed: {err}"),
    }
}

/// Note that a handler is serving `instance_id`, refreshing the on-disk LRU
/// marker when due.
///
/// Only call this where the cache entry is known to exist — see the bounding
/// note on [`WEBAPP_CACHE_ACCESS`].
async fn note_cache_access(cache: &WebappCache, instance_id: ContractInstanceId) {
    if record_cache_access(instance_id) {
        persist_cache_access_marker(cache.hash_path(&instance_id)).await;
    }
}

/// Recursively sum the size of every regular file under `dir`, plus
/// [`TAR_ENTRY_OVERHEAD_BYTES`](super::app_packaging::TAR_ENTRY_OVERHEAD_BYTES)
/// for every file and folder: a file occupies an inode and at least one block
/// whatever its length, so every entry is charged a fixed allowance.
/// Unreadable entries contribute 0 rather than erroring: an under-count only
/// means the sweep evicts less than it could, which is the safe direction for a
/// cache whose deletion is the destructive operation.
fn dir_size(dir: &Path) -> u64 {
    use super::app_packaging::TAR_ENTRY_OVERHEAD_BYTES as ENTRY_CHARGE;
    let mut total: u64 = 0;
    let mut stack = vec![dir.to_path_buf()];
    while let Some(path) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&path) else {
            continue;
        };
        for entry in entries.flatten() {
            let Ok(file_type) = entry.file_type() else {
                continue;
            };
            if file_type.is_dir() {
                total = total.saturating_add(ENTRY_CHARGE);
                stack.push(entry.path());
            } else if file_type.is_file() {
                if let Ok(meta) = entry.metadata() {
                    total = total.saturating_add(meta.len().saturating_add(ENTRY_CHARGE));
                }
            }
        }
    }
    total
}

/// Enumerate the webapp cache under `root`, pairing each `<instance_id>`
/// directory with its `<instance_id>.hash` sentinel.
///
/// The last-used signal is the sentinel's mtime, which `note_cache_access`
/// refreshes while a contract is being served and which `unpack_if_stale`
/// rewrites on every re-extraction — so it tracks last USE, not creation.
/// Entries with no sentinel (or an unreadable one) fall back to the directory's
/// own mtime and finally to the epoch, i.e. they sort as the coldest.
///
/// Anything whose name is not a cache entry is ignored entirely: the sweep must
/// never count or delete files it does not own. `from_base58` alone is not a
/// sufficient filter — stdlib zero-pads a short decode instead of rejecting it
/// (`contract_interface/key.rs`), so ordinary names like `tmp`, `data` or
/// `assets` parse into well-formed but *wrong* ids. The name must therefore
/// round-trip: parse, re-encode, and match what is actually on disk. Without
/// that check the sweep would charge a stray directory's bytes to a phantom id,
/// try to delete a path that does not exist, treat the resulting `NotFound` as
/// success, and count bytes it never freed — stopping early, staying over
/// budget, and reporting evictions that deleted nothing.
///
/// Blocking — call from `spawn_blocking`.
fn scan_webapp_cache(root: &Path) -> Vec<WebappCacheEntry> {
    /// Parse a cache-entry name, rejecting anything that does not re-encode to
    /// itself. See the round-trip note on `scan_webapp_cache`.
    fn parse_entry_name(name: &str) -> Option<ContractInstanceId> {
        let instance_id = ContractInstanceId::from_base58(name).ok()?;
        (instance_id.encode() == name).then_some(instance_id)
    }

    // (bytes, sentinel mtime, directory mtime)
    let mut by_id: HashMap<ContractInstanceId, (u64, Option<SystemTime>, Option<SystemTime>)> =
        HashMap::new();
    let Ok(dir_entries) = std::fs::read_dir(root) else {
        return Vec::new();
    };
    for dir_entry in dir_entries.flatten() {
        let Ok(file_type) = dir_entry.file_type() else {
            continue;
        };
        let file_name = dir_entry.file_name();
        let Some(name) = file_name.to_str() else {
            continue;
        };
        if file_type.is_dir() {
            let Some(instance_id) = parse_entry_name(name) else {
                continue;
            };
            let slot = by_id.entry(instance_id).or_insert((0, None, None));
            slot.0 = slot.0.saturating_add(dir_size(&dir_entry.path()));
            slot.2 = dir_entry
                .metadata()
                .ok()
                .and_then(|meta| meta.modified().ok());
        } else if file_type.is_file() {
            let Some(stem) = name.strip_suffix(".hash") else {
                continue;
            };
            let Some(instance_id) = parse_entry_name(stem) else {
                continue;
            };
            let meta = dir_entry.metadata().ok();
            let slot = by_id.entry(instance_id).or_insert((0, None, None));
            slot.0 = slot
                .0
                .saturating_add(meta.as_ref().map(|m| m.len()).unwrap_or(0));
            slot.1 = meta.and_then(|meta| meta.modified().ok());
        }
    }

    by_id
        .into_iter()
        .map(
            |(instance_id, (bytes, hash_mtime, dir_mtime))| WebappCacheEntry {
                // Equal to the on-disk name by construction: `parse_entry_name`
                // admitted the id only because the two already matched.
                encoded: instance_id.encode(),
                instance_id,
                bytes,
                last_used: hash_mtime.or(dir_mtime).unwrap_or(SystemTime::UNIX_EPOCH),
            },
        )
        .collect()
}

/// Delete one cache entry: sentinel first, then the unpacked tree.
///
/// The order is load-bearing. A directory with no `{key}.hash` reads as a COLD
/// cache and is simply re-fetched; a `{key}.hash` with no directory reads as a
/// WARM cache and would serve 404s until the contract's state happened to
/// change. So an interrupted eviction must leave the first shape, never the
/// second — and if the sentinel cannot be removed we leave the entry entirely
/// alone rather than create the second shape deliberately.
async fn remove_cache_entry(root: &Path, encoded: &str) -> std::io::Result<()> {
    match tokio::fs::remove_file(root.join(format!("{encoded}.hash"))).await {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => return Err(err),
    }
    match super::app_packaging::remove_dir_all_permissive_async(root.join(encoded)).await {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
    }
}

/// Evict least-recently-used entries until `cache` fits in its budget.
///
/// `in_use` is the contract whose request triggered the sweep; it is never a
/// victim of its own sweep. Two further guards steer eviction away from live
/// requests: an entry served within `WEBAPP_CACHE_EVICTION_MIN_IDLE` is skipped,
/// and an entry whose `CONTRACT_CACHE_LOCKS` mutex is held (an unpack is in
/// flight) is skipped via `try_lock`.
///
/// Those guards are a strong preference, not an interlock — the check and the
/// `remove_dir_all` are not atomic, and both guards are per-process while the
/// directory is per-user, so a request in another process (or one that slipped
/// between the check and the delete) can still lose its entry. That is
/// survivable rather than merely unlikely: the cache is recomputable, and on
/// Unix an already-opened file survives unlinking, so an in-flight `ServeFile`
/// stream completes and the worst case is a 404 or a refetch. See
/// `WEBAPP_CACHE_EVICTION_MIN_IDLE`.
///
/// The bound is best-effort in the other direction too: if every oversized entry
/// is protected, if a single webapp is itself larger than the budget, or if the
/// overage needs more than `WEBAPP_CACHE_MAX_EVICTIONS_PER_SWEEP` deletions, the
/// sweep leaves the cache over budget and the next one retries. It never deletes
/// a protected entry to hit the number, and a failure to delete one entry never
/// aborts the sweep or propagates to the request.
///
/// # Cost
///
/// Awaited inline by the caller, so it is on the request path. In steady state
/// that is a directory walk plus at most one deletion, which is small change
/// next to the `remove_dir_all` + `unpack` that triggered it. The one expensive
/// case is the first sweep after upgrading a node with an unbounded legacy
/// cache: the walk is proportional to the whole tree (on `spawn_blocking`, so
/// it does not block the reactor) and the deletions are capped — see
/// [`WEBAPP_CACHE_MAX_EVICTIONS_PER_SWEEP`].
async fn enforce_webapp_cache_budget(
    cache: &WebappCache,
    in_use: Option<ContractInstanceId>,
) -> WebappCacheSweep {
    let root = cache.root.clone();
    let max_bytes = cache.max_bytes;
    let scan_root = root.clone();
    let entries = match tokio::task::spawn_blocking(move || scan_webapp_cache(&scan_root)).await {
        Ok(entries) => entries,
        Err(err) => {
            tracing::warn!("webapp cache: size scan failed, skipping sweep: {err}");
            return WebappCacheSweep::default();
        }
    };

    let total: u64 = entries
        .iter()
        .fold(0u64, |acc, entry| acc.saturating_add(entry.bytes));
    let mut sweep = WebappCacheSweep {
        total_before: total,
        ..Default::default()
    };
    if total <= max_bytes {
        return sweep;
    }

    let mut entries = entries;
    // Oldest use first; base58 key as a deterministic tiebreak so two entries
    // sharing an mtime (common at 1s filesystem granularity) always evict in
    // the same order.
    entries.sort_by(|a, b| {
        a.last_used
            .cmp(&b.last_used)
            .then_with(|| a.encoded.cmp(&b.encoded))
    });

    let mut live = total;
    for entry in &entries {
        if live <= max_bytes || sweep.evicted.len() >= WEBAPP_CACHE_MAX_EVICTIONS_PER_SWEEP {
            break;
        }
        if Some(entry.instance_id) == in_use || accessed_recently(&entry.instance_id) {
            continue;
        }
        let Some(guard) = try_acquire_cache_lock(&entry.instance_id) else {
            continue;
        };
        let evicted = match remove_cache_entry(&root, &entry.encoded).await {
            Ok(()) => {
                live = live.saturating_sub(entry.bytes);
                sweep.bytes_freed = sweep.bytes_freed.saturating_add(entry.bytes);
                sweep.evicted.push(entry.instance_id);
                WEBAPP_CACHE_ACCESS.remove(&entry.instance_id);
                // Drop the reconcile timer too: `refresh_cache_if_due` returns
                // early on a fresh timer alone, so an evicted contract with a
                // live timer would serve 404s from the now-empty directory
                // until the TTL expired.
                CONTRACT_CACHE_REFRESH.remove(&entry.instance_id);
                true
            }
            Err(err) => {
                tracing::warn!(
                    "webapp cache: could not evict {}: {err}",
                    entry.encoded.as_str()
                );
                false
            }
        };
        drop(guard);
        if evicted {
            prune_idle_cache_lock(&entry.instance_id);
        }
    }

    if !sweep.evicted.is_empty() {
        tracing::info!(
            evicted = sweep.evicted.len(),
            freed_bytes = sweep.bytes_freed,
            total_before = sweep.total_before,
            still_over_budget = live > max_bytes,
            "webapp cache: evicted least-recently-used entries to fit the size bound"
        );
    } else if live > max_bytes {
        debug!(
            total_bytes = total,
            max_bytes, "webapp cache: over budget but every entry is in use"
        );
    }
    sweep
}

/// Whether a sweep with this `trigger` is due.
///
/// An unpack is the only thing that grows the cache, so it always sweeps.
/// A reconcile rewrote nothing, so it sweeps at most once per
/// `WEBAPP_CACHE_SWEEP_INTERVAL` — otherwise every contract's 30-second refresh
/// would pay for a directory walk.
fn sweep_is_due(trigger: SweepTrigger, last_sweep: Option<Instant>, now: Instant) -> bool {
    match trigger {
        SweepTrigger::Unpack => true,
        SweepTrigger::Reconcile => {
            last_sweep.is_none_or(|prev| now.duration_since(prev) >= WEBAPP_CACHE_SWEEP_INTERVAL)
        }
    }
}

/// Run a budget sweep if `trigger` calls for one and no sweep is already
/// running.
///
/// The in-progress gate is not just an optimisation. Each sweep takes its own
/// `live` snapshot and deletes until *it* has freed the deficit, so N concurrent
/// unpacks would each evict a full deficit's worth and drive the cache well
/// below budget, over-reporting `bytes_freed` as they went. One sweep at a time
/// makes the eviction count match the actual overage.
async fn maybe_enforce_webapp_cache_budget(
    cache: &WebappCache,
    in_use: ContractInstanceId,
    trigger: SweepTrigger,
) {
    let _in_progress = {
        // Scoped so the (sync) lock is released before the await below.
        let mut state = cache.sweep.lock();
        let now = Instant::now();
        if state.in_progress || !sweep_is_due(trigger, state.last_sweep, now) {
            return;
        }
        state.in_progress = true;
        state.last_sweep = Some(now);
        SweepInProgress(Arc::clone(&cache.sweep))
    };
    enforce_webapp_cache_budget(cache, Some(in_use)).await;
}

/// True if the contract was reconciled against the network within the last
/// `CONTRACT_CACHE_REFRESH_TTL`. A missing timer reads as not-fresh.
fn cache_reconciled_recently(instance_id: &ContractInstanceId) -> bool {
    CONTRACT_CACHE_REFRESH
        .get(instance_id)
        .map(|last| last.elapsed() < CONTRACT_CACHE_REFRESH_TTL)
        .unwrap_or(false)
}

/// Releases a transient node-side client registration when the HTTP handler
/// that opened it is done with it.
///
/// The handlers below register a client with the node, wait on it, and then
/// send a `Disconnect` so the node drops the client's response channel and its
/// subscription. Hyper drops a handler future when the browser aborts the load,
/// which skips every statement after the await it was suspended at, so the
/// `Disconnect` is sent from `Drop` as well. [`Self::finish`] is the normal
/// path: it awaits the send and disarms the guard.
///
/// The `Drop` path spawns the send, because `Drop` cannot await and the request
/// channel is bounded, so a `try_send` could be refused exactly when the node
/// is busy. If the runtime is already gone there is nothing left to release.
struct DisconnectOnDrop {
    sender: HttpClientApiRequest,
    client_id: crate::client_events::ClientId,
    armed: bool,
}

impl DisconnectOnDrop {
    fn new(sender: &HttpClientApiRequest, client_id: crate::client_events::ClientId) -> Self {
        Self {
            sender: sender.clone(),
            client_id,
            armed: true,
        }
    }

    fn message(client_id: crate::client_events::ClientId) -> ClientConnection {
        ClientConnection::Request {
            client_id,
            req: Box::new(ClientRequest::Disconnect { cause: None }),
            auth_token: None,
            origin_contract: None,
            // Node-internal fetch issued by the HTTP layer itself (webapp cache
            // reconcile), not a client connection. It carries no
            // `origin_contract`, so the scope attests nothing either way.
            connection_scope: crate::client_events::ConnectionScope::Local,
            // Internal node-query request: no delegate secrets, no user context.
            user_context: None,
            api_version: Default::default(),
        }
    }

    /// Sends the `Disconnect` and disarms the guard. If this future is dropped
    /// while the send is pending the guard is still armed, so `Drop` sends it.
    async fn finish(mut self, context: &str) {
        if let Err(err) = self.sender.send(Self::message(self.client_id)).await {
            tracing::warn!("{context}: disconnect send failed: {err}");
        }
        self.armed = false;
    }
}

impl Drop for DisconnectOnDrop {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let sender = self.sender.clone();
        let client_id = self.client_id;
        runtime.spawn(async move {
            // A send failure means the node is gone, so there is nothing to release.
            drop(sender.send(Self::message(client_id)).await);
        });
    }
}

/// Capacity for one-shot internal HTTP helper callback channels
/// (`is_locally_known` and `ensure_contract_cached`). Each helper performs a
/// single `NewId` handshake followed by one `Result`, so 4 slots give ample
/// headroom while keeping the channel bounded.
const ONE_SHOT_CALLBACK_CAPACITY: usize = 4;

/// Whether the local node already has `instance_id` in its contract store /
/// hosting cache, or holds an active subscription to it.
///
/// # Why this exists (DoS amplification — #3945)
///
/// #3942 made `variable_content` issue a cold-cache network GET so a
/// subresource (`<img src>`) pointing at a contract resolves instead of
/// 404ing (#3940). That widened the attack surface: an unauthenticated
/// request to `/v1/contract/web/<KEY>/...` for a *random* 32-byte `KEY`
/// no longer 404s from the local cache check — it triggers a full network
/// GET (fan-out to remote peers) + unpack. Subresource URLs are
/// machine-fetchable, so an attacker can spray random keys and force the
/// node to issue outbound GETs it would never otherwise issue. Per-key rate
/// is bounded by the stall timeout but the parallel fan-out was not.
///
/// #4417 made this a hard GATE on the cold fetch, which closed the vector by
/// also closing #3940 for any contract the node had never seen: a link to an
/// image inside another container 404'd unless the reader had already visited
/// that container's root (#5406). What bounds the fan-out now is
/// [`SPECULATIVE_FETCH_LIMIT`], so this query has become the FALLBACK that
/// runs only when that lane is saturated — the answer that lets a contract the
/// node demonstrably already has skip the queue during a spray, rather than
/// the permission every cold fetch needs.
///
/// # Signal & mechanism
///
/// The HTTP layer has no direct handle on `op_manager`/`ring`; it only
/// reaches the node over the existing `ClientConnection` channel. So we
/// reuse the same transient-connection pattern as `ensure_contract_cached`
/// and ask the node the *local* `NodeQuery::NodeDiagnostics` query, scoped
/// to this one `instance_id`, with every flag off except `contract_keys`
/// (the store-presence answer) and `include_subscriptions`. This is a pure
/// ring/store lookup — `op_manager.ring.is_hosting_contract` /
/// `is_subscribed` / `hosting_contract_size` — with **no** network GET or
/// fan-out (see the `QueryNodeDiagnostics` handler in `p2p_protoc.rs`),
/// so the gate itself can never be the amplification vector it closes.
///
/// The contract is treated as known if either:
/// - it appears in `contract_states` (the node hosts/stores it, or holds an
///   active subscription lease — the `p2p_protoc.rs` handler only inserts an
///   entry when one of those is true), or
/// - it appears in `subscriptions` (the executor's application-subscription
///   set, populated when a client GETs it with `subscribe = true`).
///
/// On any error or timeout this returns `false` (fail closed): an attacker
/// must not be able to turn a transient node hiccup into an open fetch.
pub(super) async fn is_locally_known(
    instance_id: ContractInstanceId,
    request_sender: &HttpClientApiRequest,
) -> bool {
    use freenet_stdlib::client_api::{NodeDiagnosticsConfig, NodeQuery, QueryResponse};

    let (response_sender, mut response_recv) = mpsc::channel(ONE_SHOT_CALLBACK_CAPACITY);
    if request_sender
        .send(ClientConnection::NewConnection {
            callbacks: response_sender,
            assigned_token: None,
            evict: None,
        })
        .await
        .is_err()
    {
        return false;
    }
    // Fail closed if the node never assigns an id (e.g. it accepted the
    // connection but is wedged): bound the wait so a non-responsive node
    // can't pin the request task open under a spray of unknown keys.
    let client_id = match tokio::time::timeout(PRESENCE_QUERY_TIMEOUT, response_recv.recv()).await {
        Ok(Some(HostCallbackResult::NewId { id })) => id,
        _ => return false,
    };
    let disconnect = DisconnectOnDrop::new(request_sender, client_id);

    // Scope the diagnostics query to this one contract: only the store-presence
    // answer (`contract_keys`) and the application-subscription set
    // (`include_subscriptions`). Everything else is off so the node does the
    // minimum local work and returns no network/system data we don't read.
    let key = freenet_stdlib::prelude::ContractKey::from_id_and_code(
        instance_id,
        freenet_stdlib::prelude::CodeHash::new([0u8; 32]),
    );
    let config = NodeDiagnosticsConfig {
        include_node_info: false,
        include_network_info: false,
        include_subscriptions: true,
        contract_keys: vec![key],
        include_system_metrics: false,
        include_detailed_peer_info: false,
        include_subscriber_peer_ids: false,
    };

    let mut known = false;
    if request_sender
        .send(ClientConnection::Request {
            client_id,
            req: Box::new(ClientRequest::NodeQueries(NodeQuery::NodeDiagnostics {
                config,
            })),
            auth_token: None,
            origin_contract: None,
            // Node-internal fetch issued by the HTTP layer itself (webapp cache
            // reconcile), not a client connection. It carries no
            // `origin_contract`, so the scope attests nothing either way.
            connection_scope: crate::client_events::ConnectionScope::Local,
            // Internal node-query request: no delegate secrets, no user context.
            user_context: None,
            api_version: Default::default(),
        })
        .await
        .is_ok()
    {
        let recv_result = tokio::time::timeout(PRESENCE_QUERY_TIMEOUT, response_recv.recv()).await;
        if let Ok(Some(HostCallbackResult::Result {
            result: Ok(HostResponse::QueryResponse(QueryResponse::NodeDiagnostics(info))),
            ..
        })) = recv_result
        {
            // `contract_states` keys are `ContractKey::Display`, which is the
            // base58 instance-id encoding (see stdlib `NodeDiagnosticsResponse`).
            let in_store = info.contract_states.contains_key(&instance_id.to_string());
            let subscribed = info
                .subscriptions
                .iter()
                .any(|sub| sub.contract_key == instance_id);
            known = in_store || subscribed;
        }
    }

    // Reap the transient client registration regardless of outcome.
    disconnect.finish("is_locally_known").await;

    known
}

/// The end of a refresh that attached to another request's fetch: the same
/// bookkeeping a request that ran the fetch itself does on success, and the
/// access is recorded again because the wait may have outlasted the one made
/// when the request began. A terminal absence is recorded by the fetch's own
/// task (see [`FetchHold::record_cold_failure`]), so attaching needs no
/// bookkeeping for it.
async fn finish_attached_refresh(
    instance_id: ContractInstanceId,
    cache: &WebappCache,
    outcome: Result<(), WebSocketApiError>,
) -> Result<(), WebSocketApiError> {
    outcome?;
    CONTRACT_CACHE_REFRESH.insert(instance_id, Instant::now());
    note_cache_access(cache, instance_id).await;
    Ok(())
}

/// Ensures the contract's webapp cache is populated and not stale before it is
/// served from disk.
///
/// Calls `ensure_contract_cached` when either:
/// - the cache is cold (no `{key}.hash` file on disk), or
/// - more than `CONTRACT_CACHE_REFRESH_TTL` has elapsed since the last
///   reconciliation for this contract.
///
/// A **cold**-cache GET is speculative — nothing local says the contract
/// exists — so it must claim one of the node's [`SPECULATIVE_FETCH_LIMIT`]
/// permits, held for the duration of the fetch. When they are all in flight,
/// the contract has to be locally KNOWN (see `is_locally_known`) to fetch
/// anyway; otherwise this returns `Ok(())` without issuing the network GET and
/// the caller serves a 404 from the empty cache directory. That is the
/// random-key DoS amplification vector #3942 opened and #3945 raised, bounded
/// rather than closed, so the legitimate half of the same shape — the #3940
/// cross-contract subresource for a contract this node has never seen — works
/// again (#5406). A **warm-but-stale** refresh takes no permit: a warm on-disk
/// cache already proves the node legitimately fetched this contract, so
/// refreshing it is not the amplification vector, and bounding it would
/// silently regress the #3977 republish-pickup for a warm-but-unsubscribed
/// contract. The warm-and-fresh fast path never reaches either branch, so
/// steady-state requests pay nothing.
///
/// On a successful refresh the per-contract timer is reset. This is what makes
/// the `?__sandbox=1` and subresource paths pick up a republished bundle
/// without requiring a prior hit on the shell root. See #3977.
///
/// # Concurrency
///
/// A typical page load fans out several concurrent subresource requests. To
/// keep the "at most one network GET per contract per window" bound under that
/// fan-out, the refresh decision uses double-checked locking against the
/// dedicated per-contract `CONTRACT_REFRESH_LOCKS` mutex:
///
/// 1. A lock-free freshness check fast-paths the common warm-and-fresh case so
///    steady-state requests never contend on the lock.
/// 2. When a refresh looks due, the refresh lock is taken and the timer is
///    re-checked. The first holder fetches and updates the timer; every
///    follower that queued behind it observes the fresh timer and returns
///    without issuing its own GET. Without this gate, a burst of requests
///    arriving just after the TTL expiry would each fire a redundant GET.
///
/// The refresh lock is intentionally NOT `CONTRACT_CACHE_LOCKS`: the latter is
/// re-acquired inside `unpack_if_stale`, and `tokio`'s mutex is not reentrant,
/// so holding it across the GET would self-deadlock.
///
/// The refresh timer is only advanced on success, so a transient fetch failure
/// does not suppress the next request's retry. `ensure_contract_cached` skips
/// the disk rewrite when the state hash is unchanged (`unpack_if_stale`). The
/// same rule governs the separate cold-fetch-failure record below
/// (`RefreshState::last_cold_failure`): only a TERMINAL proof of absence
/// suppresses the retry, never a transient error (see its write site).
///
/// This is also where both cache-reading handlers (`variable_content` and
/// `serve_sandbox_content`) mark the entry as in use for the LRU size bound, so
/// the marking happens exactly once per request and only for entries that exist.
async fn refresh_cache_if_due(
    instance_id: ContractInstanceId,
    request_sender: &HttpClientApiRequest,
    cache: &WebappCache,
) -> Result<(), WebSocketApiError> {
    let hash_path = cache.hash_path(&instance_id);
    let cache_warm = tokio::fs::try_exists(&hash_path).await.unwrap_or(false);

    // The entry is about to be read, so mark it in use before anything else:
    // that both steers a concurrent budget sweep away from it for the duration
    // of this request and keeps its LRU marker current. Gated on `cache_warm`
    // because an arbitrary key reaching this handler has no cache entry yet —
    // see the bounding note on `WEBAPP_CACHE_ACCESS`.
    if cache_warm {
        note_cache_access(cache, instance_id).await;
    }

    // Fast path: a warm cache reconciled within the TTL needs no work and must
    // not contend on the refresh lock.
    if cache_warm && cache_reconciled_recently(&instance_id) {
        return Ok(());
    }

    // A fetch for this contract is already running: attach to it WITHOUT the
    // refresh lock. The lock is held across a fetch's whole wait, so queuing on
    // it first would stack one wait per queued request (#6639).
    //
    // The whole request, lock queue included, is held to one
    // `SHARED_FETCH_MAX_WAIT`.
    let deadline = tokio::time::Instant::now() + SHARED_FETCH_MAX_WAIT;
    if let Some(rx) = cache.inflight_fetches.follow(&instance_id) {
        return finish_attached_refresh(
            instance_id,
            cache,
            await_shared_fetch_until(rx, deadline).await,
        )
        .await;
    }

    // Slow path: refresh looks due. Serialize concurrent refreshers for this
    // contract so only the first issues a GET; the rest re-check below.
    let Ok(mut refresh) =
        tokio::time::timeout_at(deadline, acquire_refresh_lock(&instance_id)).await
    else {
        return Err(WebSocketApiError::AxumError {
            error: ErrorKind::RequestError(RequestError::Timeout),
        });
    };
    // Re-check under the lock, and RE-STAT rather than trusting the timer
    // alone. The timer is per-process; the cache directory is per-USER, and the
    // documented multi-peer setup (peer-manager.sh) runs several nodes as one
    // user. Another node's budget sweep can therefore evict this entry at any
    // moment, and its `CONTRACT_CACHE_REFRESH.remove` — the in-process
    // mitigation — is invisible to us. Returning on a fresh timer alone would
    // then skip the refetch and serve 404s out of the emptied directory for the
    // rest of our TTL window. Requiring warm AND fresh also still covers the
    // in-process race this check was originally for: a concurrent refresher
    // that completed while we waited both populated the cache and recorded a
    // fresh timer, so it satisfies both halves.
    let still_warm = tokio::fs::try_exists(&hash_path).await.unwrap_or(false);
    if still_warm && cache_reconciled_recently(&instance_id) {
        return Ok(());
    }

    // A fetch started while this request queued for the lock: release the lock
    // and attach, so the lock is not held across the wait.
    if let Some(rx) = cache.inflight_fetches.follow(&instance_id) {
        drop(refresh);
        return finish_attached_refresh(
            instance_id,
            cache,
            await_shared_fetch_until(rx, deadline).await,
        )
        .await;
    }

    // Cold path only: bound how many contracts this node will speculatively
    // fetch at once, and hold the permit until the GET below returns.
    //
    // A cold cache (no `{key}.hash` on disk) for a contract with no local
    // trace is BOTH the #3940 cross-contract `<img src>` a user is waiting on
    // and the random-key enumeration #3942 opened, and nothing at this layer
    // tells them apart. #4417 resolved that by fetching only for contracts the
    // node already stored or subscribed to, which closed the vector by also
    // closing #3940 for every contract this node had never seen — so a page
    // linking an image inside another container 404'd unless the reader had
    // already visited that container's root (#5406). The bound replaces the
    // refusal: the fetch goes ahead while permits last, and only a caller that
    // finds the lane saturated has to prove local presence first.
    //
    // Ordering matters. The permit is tried FIRST because it is a local
    // atomic, where `is_locally_known` costs a round trip to the node; asking
    // only when the lane is saturated keeps that cost off the path every real
    // page load takes. It also means a locally-known contract can still be
    // fetched once the lane is full — the query is the fallback, not a gate,
    // so nothing that resolved before this change stops resolving now.
    //
    // The WARM-but-stale refresh takes no permit: a warm on-disk cache is
    // itself proof the node legitimately fetched this contract before, so a
    // TTL-driven re-fetch of an already-cached bundle is not the random-key
    // amplification vector, and bounding it would silently break the #3977
    // republish-pickup for a contract cached warm but currently unsubscribed.
    // The check reads `cache_warm || still_warm`: a sentinel seen at EITHER
    // observation is that proof. Requiring both would send a legitimate entry
    // another process just evicted down the speculative path, and requiring
    // only the pre-lock snapshot would miss a concurrent refresher that warmed
    // the cache while we waited.
    let cold = !(cache_warm || still_warm);

    // A cold fetch that just proved the contract absent (see
    // `last_cold_failure`'s write site below) will prove it absent again: the
    // answer came from the network and nothing has changed since. Without
    // this, the subresources of a page pointing at an unfindable contract
    // each pay their own full GET in turn. Callers inside the window get the
    // first caller's own terminal-absence answer directly — replayed via
    // `TerminalAbsenceKind::into_error`, not a hardcoded pick between the two,
    // because `MissingContract` and `ContractNotFound` carry different status
    // codes and headers in `errors.rs` — rather than falling through to the
    // caller's empty-cache 404/500. See the "terminal-absence" comment below
    // for why only that class of failure suppresses the retry.
    if cold {
        if let Some(kind) = refresh.cold_fetch_failed_recently(&instance_id) {
            return Err(kind.into_error(instance_id));
        }
    }

    // `_speculative_slot` must stay a NAMED binding: it holds the permit for
    // the fetch below, and `let _ = ...` would drop it immediately, silently
    // removing the concurrency bound. Pinned by
    // `an_in_flight_fetch_holds_its_speculative_permit`.
    let mut _speculative_slot = None;
    // A fetch already running for this contract needs no permit: this request
    // attaches to it and starts nothing. Taking one first would let a full lane
    // refuse the very reload #6639 is about. (If that fetch ends before the
    // attach, this request starts one unpermitted: a one-fetch overshoot.)
    if cold && !cache.inflight_fetches.contains(&instance_id) {
        match cache.speculative_fetch_slot().await {
            Some(slot) => _speculative_slot = Some(slot),
            None if is_locally_known(instance_id, request_sender).await => {}
            None => {
                tracing::debug!(
                    "webapp cache: speculative fetch lane full; not fetching unknown {instance_id}"
                );
                return Ok(());
            }
        }
    }

    let fetched = ensure_contract_cached_holding(
        instance_id,
        request_sender,
        None,
        cache,
        FetchHold {
            speculative_slot: _speculative_slot.take(),
            deadline: Some(deadline),
            record_cold_failure: cold,
        },
    )
    .await;
    if cold {
        // Only a TERMINAL proof of absence suppresses the next cold fetch —
        // `MissingContract` (the node's own `GetResponse` carried
        // `contract: None`) or `ContractNotFound` (the GET's retry loop
        // exhausted without locating it). Any other error — a timeout, a
        // closed channel, `NodeUnavailable`, the `NewId` handshake timing
        // out — is exactly as transient as the surrounding design already
        // treats it (see this function's doc comment: "a transient fetch
        // failure does not suppress the next request's retry"), and
        // recording it here would suppress a locally-stored contract's own
        // retry for the full `CONTRACT_CACHE_REFRESH_TTL` on nothing more
        // than a network hiccup.
        let terminal_absence_kind = terminal_absence_of(&fetched);
        refresh.last_cold_failure =
            terminal_absence_kind.map(|kind| (instance_id, Instant::now(), kind));
    }
    fetched?;
    CONTRACT_CACHE_REFRESH.insert(instance_id, Instant::now());
    // The fetch populated the entry, so it now exists and is about to be read.
    note_cache_access(cache, instance_id).await;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
#[instrument(level = "debug", skip(request_sender, cache, query_string))]
pub(super) async fn contract_home(
    key: String,
    request_sender: HttpClientApiRequest,
    assigned_token: AuthToken,
    api_version: ApiVersion,
    query_string: Option<String>,
    sub_path: Option<&str>,
    hosted_mode: bool,
    cache: &WebappCache,
    custom_domain: Option<&super::custom_domains::CustomDomainRequest>,
    handoff_sources: &[String],
) -> Result<impl IntoResponse + use<>, WebSocketApiError> {
    let instance_id = ContractInstanceId::from_base58(&key).map_err(|err| {
        debug!("contract_home: Failed to parse contract key: {}", err);
        WebSocketApiError::InvalidParam {
            error_cause: format!("{err}"),
        }
    })?;

    // Fetch and unpack the contract before the caller registers
    // `assigned_token` in `origin_contracts`, so 404/503 responses never leak
    // unused tokens into the map.
    //
    // Deliberately NOT behind `SPECULATIVE_FETCH_LIMIT`. This fetch is just as
    // speculative as the subresource one — an unauthenticated `GET
    // /v1/contract/web/<random>/` reaches it with any key — and it has never
    // been bounded or gated, including while #4417's presence gate was on the
    // subresource path. So the bound covers the narrower of two doors, and the
    // wider one stands open exactly as it did before. #3945 called this out and
    // ranked it Low ("top-level page navigations are typically human-paced");
    // bounding a human's first visit to a contract is a different trade from
    // bounding a machine-fetched subresource, and belongs in its own change.
    // Do NOT read `SPECULATIVE_FETCH_LIMIT` as covering the whole webapp-fetch
    // surface.
    ensure_contract_cached(instance_id, &request_sender, None, cache).await?;
    // The fetch populated the entry, so it now exists and is about to be read
    // by the iframe load that immediately follows. Marking it in use steers a
    // concurrent budget sweep away from it for that request.
    note_cache_access(cache, instance_id).await;
    // Record the reconciliation so the iframe load that immediately follows
    // (`?__sandbox=1`) and any subresource fetches reuse this fresh state
    // instead of issuing their own redundant GET within the TTL window.
    CONTRACT_CACHE_REFRESH.insert(instance_id, Instant::now());

    // Return the shell page instead of the contract HTML directly.
    // The shell page wraps the contract in a sandboxed iframe for
    // origin isolation (GHSA-824h-7x5x-wfmf).
    // Clean-URL mode only for the contract the custom domain maps to. The
    // custom-domain middleware already refuses every other contract on such a
    // host; this keeps the shell from ever trusting the extension otherwise.
    let custom_domain = custom_domain.filter(|c| c.contract == instance_id);
    match shell_page_for(
        &assigned_token,
        &key,
        api_version,
        query_string,
        sub_path,
        hosted_mode,
        custom_domain,
        handoff_sources,
    ) {
        Ok(b) => Ok(b.into_response()),
        Err(err) => {
            tracing::error!("Failed to generate shell page: {err}");
            Err(WebSocketApiError::NodeError {
                error_cause: format!("Failed to generate shell page: {err}"),
            })
        }
    }
}

/// Fetches the contract from the network (or local storage) and unpacks
/// it into the webapp cache directory if the state hash differs from what
/// is already cached. Returns once the cache is guaranteed to be populated
/// for `instance_id`.
///
/// The optional `assigned_token` is forwarded to `ClientConnection::NewConnection`
/// so the caller can bind a freshly generated auth token to the instance for
/// later WebSocket authentication. Subresource fetches (images, JS, CSS) pass
/// `None` — they only need the cache side-effect.
///
/// # Why subresource requests need this
///
/// `variable_content` used to serve directly from the cache. If a browser
/// requested `/v1/contract/web/<KEY>/image.jpg` before any load of the
/// contract root (e.g. cross-contract `<img src>` from a different webapp),
/// the cache directory did not exist and the request 404'd. See #3940.
pub(super) async fn ensure_contract_cached(
    instance_id: ContractInstanceId,
    request_sender: &HttpClientApiRequest,
    assigned_token: Option<(AuthToken, ContractInstanceId)>,
    cache: &WebappCache,
) -> Result<(), WebSocketApiError> {
    ensure_contract_cached_holding(
        instance_id,
        request_sender,
        assigned_token,
        cache,
        FetchHold::default(),
    )
    .await
}

/// What a request brings to [`ensure_contract_cached_holding`] besides the
/// contract.
#[derive(Default)]
pub(super) struct FetchHold {
    /// A speculative-fetch permit, held for as long as the fetch runs. That is
    /// up to [`FETCH_CEILING`] for a peer that sends one fragment every 30 s or
    /// less: the stall timer never fires on it, so the permit stays taken.
    speculative_slot: Option<OwnedSemaphorePermit>,
    /// When the request stops waiting. `None` starts the
    /// [`SHARED_FETCH_MAX_WAIT`] count when the call begins; a request that has
    /// been waiting already (on the refresh lock) passes its own, so it is
    /// never held longer in all.
    deadline: Option<tokio::time::Instant>,
    /// The fetch is a cold-cache refresh: if it ends in a terminal proof of
    /// absence the fetch's own task records it in `last_cold_failure`, so
    /// requests that merely attached, and the next cold request, see it
    /// whether or not the request that started the fetch is still there.
    record_cold_failure: bool,
}

/// [`ensure_contract_cached`] for a caller holding a speculative-fetch permit.
///
/// The permit bounds fetches IN FLIGHT, so when this call starts the fetch the
/// permit moves onto the fetch's own task and is returned when the GET ends,
/// not when the request that started it goes away. A call that only attaches to
/// a fetch someone else started returns the permit at once: it is running no
/// fetch of its own.
pub(super) async fn ensure_contract_cached_holding(
    instance_id: ContractInstanceId,
    request_sender: &HttpClientApiRequest,
    assigned_token: Option<(AuthToken, ContractInstanceId)>,
    cache: &WebappCache,
    hold: FetchHold,
) -> Result<(), WebSocketApiError> {
    let FetchHold {
        speculative_slot,
        deadline,
        record_cold_failure,
    } = hold;
    let deadline = deadline.unwrap_or_else(|| tokio::time::Instant::now() + SHARED_FETCH_MAX_WAIT);
    // A fetch that binds an auth token to its own connection cannot be shared.
    let role = if assigned_token.is_some() {
        FetchRole::Unshared
    } else {
        cache.inflight_fetches.attach(instance_id)
    };
    match role {
        FetchRole::Follower(rx) => {
            drop(speculative_slot);
            tracing::debug!(
                instance_id = %instance_id.encode(),
                "contract fetch already in flight; attaching to it"
            );
            await_shared_fetch_until(rx, deadline).await
        }
        FetchRole::Leader { done, rx, guard } => {
            // The fetch runs on its own task so it outlives the request that
            // started it: that request may time out into the retry page, and
            // the reload must find this GET still running, not start another.
            let sender = request_sender.clone();
            let cache = cache.clone();
            // Not registered with `BackgroundTaskMonitor`: the task is
            // per-fetch work, bounded as a whole (sends included) by
            // `LEADER_BOUND`. A panic drops `done`, which wakes every follower
            // with `ChannelClosed`, and the runtime dropping it at shutdown
            // drops the same handles.
            crate::config::GlobalExecutor::spawn(async move {
                let slot = speculative_slot;
                let run = tokio::time::timeout(
                    LEADER_BOUND,
                    run_contract_fetch(instance_id, &sender, None, &cache),
                )
                .await;
                let (outcome, disconnect) = match run {
                    Ok(run) => (run.outcome, run.disconnect),
                    // A node that stopped answering mid-handshake: the
                    // unfinished fetch future (and its disconnect guard) is
                    // dropped here.
                    Err(_elapsed) => (
                        Err(WebSocketApiError::AxumError {
                            error: ErrorKind::RequestError(RequestError::Timeout),
                        }),
                        None,
                    ),
                };
                // Leave the map and publish BEFORE releasing the client, so a
                // slow or wedged node cannot hold waiters or the entry past
                // the outcome. A request arriving after this point starts
                // fresh rather than adopting a finished (possibly failed)
                // result.
                drop(guard);
                let absence = record_cold_failure
                    .then(|| terminal_absence_of(&outcome))
                    .flatten();
                let _no_waiters_left = done.send(Some(outcome));
                // The GET is over: free the lane before the bounded cleanup below.
                drop(slot);
                if let Some(kind) = absence {
                    note_cold_failure(instance_id, kind).await;
                }
                if let Some(disconnect) = disconnect {
                    // Bounded; if the send is cut off the guard's own `Drop`
                    // sends it.
                    let _bounded = tokio::time::timeout(
                        PRESENCE_QUERY_TIMEOUT,
                        disconnect.finish("ensure_contract_cached"),
                    )
                    .await;
                }
            });
            await_shared_fetch_until(rx, deadline).await
        }
        FetchRole::Unshared => {
            let _slot = speculative_slot;
            // Held to the request's deadline like the shared paths; the fetch
            // is this request's own, so it ends with the wait.
            tokio::time::timeout_at(
                deadline,
                fetch_contract_once(instance_id, request_sender, assigned_token, cache),
            )
            .await
            .unwrap_or(Err(WebSocketApiError::AxumError {
                error: ErrorKind::RequestError(RequestError::Timeout),
            }))
        }
    }
}

/// Longest one HTTP request waits on a shared fetch before it is answered with
/// the retry page (#6639). The fetch itself keeps running, and the reload
/// attaches to it. Long enough that the traced 88 s transfer completes inside
/// one request; short enough that the browser is never left on a blank page
/// for minutes.
const SHARED_FETCH_MAX_WAIT: Duration = Duration::from_secs(120);

/// How long a fetch may go without a reply or any fragment arriving before it
/// is treated as stalled. This is the whole wait it had before #6639, so a
/// fetch that never starts streaming behaves as it always did.
const FETCH_STALL_TIMEOUT: Duration = Duration::from_secs(30);

/// Backstop on one fetch however much progress it reports. The stall timeout
/// is the real test; this only bounds a peer that trickles fragments forever.
const FETCH_CEILING: Duration = Duration::from_secs(10 * 60);

/// Most fetches shared at once. The entries are keyed by an id an
/// unauthenticated caller chooses and each holds a task and a client
/// connection, so the map is bounded (see the per-key-collection rule in
/// `.claude/rules/code-style.md`). Past it, callers fetch unshared, which is
/// what every caller did before. The check is approximate under concurrency.
const MAX_INFLIGHT_FETCHES: usize = 64;

/// Bound on the whole detached fetch, handshake and store included: the
/// ceiling on the wait for the reply, plus room for the sends before it and
/// the unpack after it. A wedged node must not pin the in-flight entry or the
/// speculative permit longer than this.
const LEADER_BOUND: Duration = Duration::from_secs(FETCH_CEILING.as_secs() + 60);

type FetchOutcome = Result<(), WebSocketApiError>;

/// Fetches in flight on this node, keyed by contract. See [`FetchRole`].
#[derive(Clone, Debug)]
pub(crate) struct InflightFetches {
    map: Arc<DashMap<ContractInstanceId, InflightFetch>>,
}

impl Default for InflightFetches {
    fn default() -> Self {
        Self {
            map: Arc::new(crate::util::compact_dashmap()),
        }
    }
}

#[derive(Debug)]
struct InflightFetch {
    /// Tells apart this fetch's entry from a successor's, so a guard never
    /// removes an entry it does not own.
    token: u64,
    outcome: tokio::sync::watch::Receiver<Option<FetchOutcome>>,
}

enum FetchRole {
    /// A fetch for this contract is running; wait for its outcome.
    Follower(tokio::sync::watch::Receiver<Option<FetchOutcome>>),
    /// Nothing was running: the caller starts the fetch, publishes on `done`
    /// and drops `guard` before doing so.
    Leader {
        done: tokio::sync::watch::Sender<Option<FetchOutcome>>,
        rx: tokio::sync::watch::Receiver<Option<FetchOutcome>>,
        guard: InflightFetchGuard,
    },
    /// Fetch without sharing: the fetch is bound to the caller's own
    /// connection, or the map is full.
    Unshared,
}

/// Removes a fetch's map entry when dropped, on every path out of the leader
/// task: success, failure, stall and panic.
struct InflightFetchGuard {
    map: Arc<DashMap<ContractInstanceId, InflightFetch>>,
    instance_id: ContractInstanceId,
    token: u64,
}

impl Drop for InflightFetchGuard {
    fn drop(&mut self) {
        let token = self.token;
        self.map
            .remove_if(&self.instance_id, |_, entry| entry.token == token);
    }
}

impl InflightFetches {
    fn attach(&self, instance_id: ContractInstanceId) -> FetchRole {
        static NEXT_TOKEN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        if let Some(entry) = self.map.get(&instance_id) {
            return FetchRole::Follower(entry.outcome.clone());
        }
        if self.map.len() >= MAX_INFLIGHT_FETCHES {
            // Visible in release builds, thinned to the first and then every
            // 64th so a spray of keys cannot flood the log.
            static SATURATED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            let n = SATURATED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if n % 64 == 0 {
                tracing::info!(
                    cap = MAX_INFLIGHT_FETCHES,
                    refusals = n + 1,
                    "shared contract fetches at capacity; fetching without sharing"
                );
            }
            return FetchRole::Unshared;
        }
        match self.map.entry(instance_id) {
            dashmap::mapref::entry::Entry::Occupied(e) => {
                FetchRole::Follower(e.get().outcome.clone())
            }
            dashmap::mapref::entry::Entry::Vacant(v) => {
                let token = NEXT_TOKEN.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let (done, rx) = tokio::sync::watch::channel(None);
                v.insert(InflightFetch {
                    token,
                    outcome: rx.clone(),
                });
                FetchRole::Leader {
                    done,
                    rx,
                    guard: InflightFetchGuard {
                        map: self.map.clone(),
                        instance_id,
                        token,
                    },
                }
            }
        }
    }

    fn contains(&self, instance_id: &ContractInstanceId) -> bool {
        self.map.contains_key(instance_id)
    }

    /// Attach to a fetch already in flight, without starting one.
    fn follow(
        &self,
        instance_id: &ContractInstanceId,
    ) -> Option<tokio::sync::watch::Receiver<Option<FetchOutcome>>> {
        self.map.get(instance_id).map(|e| e.outcome.clone())
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.map.len()
    }
}

/// Record a cold fetch's terminal proof of absence where the next cold request
/// for the contract looks for it. Runs on the fetch's own task after the outcome
/// is published, once the request that started the fetch (which holds the
/// refresh lock across its wait) has let go; bounded so a stuck lock cannot pin
/// the task.
async fn note_cold_failure(instance_id: ContractInstanceId, kind: TerminalAbsenceKind) {
    if let Ok(mut refresh) =
        tokio::time::timeout(PRESENCE_QUERY_TIMEOUT, acquire_refresh_lock(&instance_id)).await
    {
        refresh.last_cold_failure = Some((instance_id, Instant::now(), kind));
    }
}

/// Wait for a shared fetch's outcome until `deadline`, which a request sets
/// [`SHARED_FETCH_MAX_WAIT`] after it began, however it spent the time before
/// attaching. Dropping this (the browser went away) leaves the fetch running.
async fn await_shared_fetch_until(
    mut rx: tokio::sync::watch::Receiver<Option<FetchOutcome>>,
    deadline: tokio::time::Instant,
) -> Result<(), WebSocketApiError> {
    let waited = tokio::time::timeout_at(deadline, rx.wait_for(|outcome| outcome.is_some())).await;
    match waited {
        Err(_) => Err(WebSocketApiError::AxumError {
            error: ErrorKind::RequestError(RequestError::Timeout),
        }),
        // The leader task ended without publishing (it panicked).
        Ok(Err(_)) => Err(WebSocketApiError::AxumError {
            error: ErrorKind::ChannelClosed,
        }),
        Ok(Ok(outcome)) => match outcome.as_ref() {
            Some(result) => result.clone(),
            None => Err(WebSocketApiError::AxumError {
                error: ErrorKind::ChannelClosed,
            }),
        },
    }
}

/// Wait for the node's reply to a GET, following its progress (#6639).
///
/// Times out when nothing has arrived for [`FETCH_STALL_TIMEOUT`], counting a
/// streamed reply's fragments as arrivals, or when [`FETCH_CEILING`] passes.
async fn recv_following_progress(
    progress: Option<&crate::util::get_progress::ProgressCell>,
    response_recv: &mut mpsc::Receiver<HostCallbackResult>,
) -> Result<Option<HostCallbackResult>, tokio::time::error::Elapsed> {
    let started = tokio::time::Instant::now();
    let ceiling = started + FETCH_CEILING;
    let last_sign_of_life = || progress.map_or(started, |p| p.last_progress().max(started));
    loop {
        let deadline = (last_sign_of_life() + FETCH_STALL_TIMEOUT).min(ceiling);
        match tokio::time::timeout_at(deadline, response_recv.recv()).await {
            Ok(reply) => return Ok(reply),
            Err(elapsed) => {
                // Progress may have been recorded while we slept; only a
                // deadline that no progress has since moved is a stall.
                let now = tokio::time::Instant::now();
                if now >= ceiling || last_sign_of_life() + FETCH_STALL_TIMEOUT <= now {
                    return Err(elapsed);
                }
            }
        }
    }
}

/// What one fetch produced, with the transient client still to be released.
struct FetchRun {
    outcome: FetchOutcome,
    /// Sends the `Disconnect` that releases the client, on `finish` or on drop.
    disconnect: Option<DisconnectOnDrop>,
}

impl FetchRun {
    fn failed(error: WebSocketApiError) -> Self {
        Self {
            outcome: Err(error),
            disconnect: None,
        }
    }
}

/// One fetch of the contract from the node: a transient client connection, a
/// GET, and unpacking the reply into the cache. [`ensure_contract_cached`]
/// shares it between callers. Releases the client before returning.
async fn fetch_contract_once(
    instance_id: ContractInstanceId,
    request_sender: &HttpClientApiRequest,
    assigned_token: Option<(AuthToken, ContractInstanceId)>,
    cache: &WebappCache,
) -> Result<(), WebSocketApiError> {
    let run = run_contract_fetch(instance_id, request_sender, assigned_token, cache).await;
    // Disconnect regardless of whether the fetch succeeded, so the node
    // can reap the transient client registration. A send failure means the
    // node is gone, which is already the important signal — we don't fail
    // the user's request over it, but we log at warn! so an operator sees
    // the trail if WebSocket connections subsequently hang. If the handler is
    // dropped before reaching here (the browser aborted the load) the guard
    // sends it instead.
    if let Some(disconnect) = run.disconnect {
        disconnect.finish("ensure_contract_cached").await;
    }
    run.outcome
}

/// The fetch itself, leaving the `Disconnect` to the caller so a detached
/// fetch can publish its outcome before releasing the client.
async fn run_contract_fetch(
    instance_id: ContractInstanceId,
    request_sender: &HttpClientApiRequest,
    assigned_token: Option<(AuthToken, ContractInstanceId)>,
    cache: &WebappCache,
) -> FetchRun {
    let (response_sender, mut response_recv) = mpsc::channel(ONE_SHOT_CALLBACK_CAPACITY);
    if let Err(err) = request_sender
        .send(ClientConnection::NewConnection {
            callbacks: response_sender,
            assigned_token,
            evict: None,
        })
        .await
    {
        return FetchRun::failed(WebSocketApiError::NodeError {
            error_cause: format!("{err}"),
        });
    }
    // Bound the wait for the connection id. A node that accepts the connection
    // and then never assigns one would otherwise pin this task forever — and
    // with it the speculative-fetch permit the caller is holding, so a wedged
    // node would drain the lane permanently and never refill it.
    //
    // This used to be unreachable: #4417's presence gate ran first, and its own
    // timeouts failed closed, so a cold request never got here unless the node
    // was answering. Removing that gate is what makes the bare `recv()` matter,
    // which is why the timeout arrives with it. Same bound as the presence
    // query, for the same handshake.
    let client_id = match tokio::time::timeout(PRESENCE_QUERY_TIMEOUT, response_recv.recv()).await {
        Ok(Some(HostCallbackResult::NewId { id })) => id,
        _ => {
            return FetchRun::failed(WebSocketApiError::NodeError {
                error_cause: "Couldn't register new client in the node".into(),
            });
        }
    };
    let disconnect = DisconnectOnDrop::new(request_sender, client_id);
    let run = |outcome| FetchRun {
        outcome,
        disconnect: Some(disconnect),
    };
    // Register the fetch's progress cell BEFORE the GET is sent, so the driver
    // finds it where the client's GET starts. It lives until this fetch ends,
    // on every path (including the leader's bound cutting the future off).
    let registration = match cache.node_key.get() {
        Some(node) => crate::util::get_progress::ProgressRegistration::register(*node, client_id),
        None => {
            tracing::debug!(
                "gateway fetch: the node has not wired its identity into the server; \
                 this fetch's wait will not follow its GET's progress"
            );
            None
        }
    };
    if let Err(err) = request_sender
        .send(ClientConnection::Request {
            client_id,
            req: Box::new(
                ContractRequest::Get {
                    key: instance_id,
                    return_contract_code: true,
                    subscribe: true,
                    blocking_subscribe: false,
                }
                .into(),
            ),
            auth_token: None,
            origin_contract: None,
            // Node-internal fetch issued by the HTTP layer itself (webapp cache
            // reconcile), not a client connection. It carries no
            // `origin_contract`, so the scope attests nothing either way.
            connection_scope: crate::client_events::ConnectionScope::Local,
            // Internal node-query request: no delegate secrets, no user context.
            user_context: None,
            api_version: Default::default(),
        })
        .await
    {
        return run(Err(WebSocketApiError::NodeError {
            error_cause: format!("{err}"),
        }));
    }

    let recv_result =
        recv_following_progress(registration.as_ref().map(|r| r.cell()), &mut response_recv).await;
    let mut outcome = handle_get_response(instance_id, recv_result, cache).await;
    // The reply's error kind does not say whether trying again can help; the
    // GET driver recorded that in this fetch's cell before it answered.
    if let Err(WebSocketApiError::AxumError {
        error: ErrorKind::OperationError { cause },
    }) = &outcome
        && registration
            .as_ref()
            .is_some_and(|r| r.cell().download_interrupted())
    {
        outcome = Err(WebSocketApiError::DownloadInterrupted {
            cause: cause.to_string(),
        });
    }
    drop(registration);
    run(outcome)
}

/// Processes the GetResponse from the node, unpacking into the cache if needed.
async fn handle_get_response(
    instance_id: ContractInstanceId,
    recv_result: Result<Option<HostCallbackResult>, tokio::time::error::Elapsed>,
    cache: &WebappCache,
) -> Result<(), WebSocketApiError> {
    match recv_result {
        // Transient: the fetch stalled (no reply or fragment for the stall
        // timeout) or hit its ceiling before the node answered.
        // Use RequestError(Timeout) (not the dual-use OperationError) so the
        // HTTP layer can serve the retry page without also catching terminal
        // node-returned OperationErrors (e.g. banned contracts) — see #3472
        // and the `is_transient` matcher in errors.rs.
        Err(_) => Err(WebSocketApiError::AxumError {
            error: ErrorKind::RequestError(RequestError::Timeout),
        }),
        // Transient: the response channel closed (node restarting / shutting
        // down). ChannelClosed is unambiguously transient, unlike OperationError.
        Ok(None) => Err(WebSocketApiError::AxumError {
            error: ErrorKind::ChannelClosed,
        }),
        Ok(Some(HostCallbackResult::Result {
            result:
                Ok(HostResponse::ContractResponse(ContractResponse::GetResponse {
                    contract: Some(contract),
                    state,
                    ..
                })),
            ..
        })) => unpack_if_stale(&contract, state.as_ref(), cache).await,
        Ok(Some(HostCallbackResult::Result {
            result:
                Ok(HostResponse::ContractResponse(ContractResponse::GetResponse {
                    contract: None, ..
                })),
            ..
            // Defensive: this fetch asks for the code, and the node answers a
            // GET that could not get it with an `OperationError`, not with a
            // success that lacks it.
        })) => Err(WebSocketApiError::MissingContract { instance_id }),
        // TRANSIENT: the GET's retry loop exhausted without locating the
        // contract. This is a SUCCESS at the client-API level, not an `Err` —
        // `operations/get/op_ctx_task.rs` deliberately converts exhaustion into
        // `ContractResponse::NotFound` so a client can tell that apart from "the
        // operation failed".
        //
        // Read the PRODUCER, not the variant's doc, for what it means. stdlib
        // documents `NotFound` as "Contract was not found after exhaustive
        // search ... distinguishes 'contract doesn't exist' from other failure
        // modes", i.e. as proof of absence. This node emits it on RETRY-LOOP
        // EXHAUSTION, which is a much weaker claim — "nobody I asked had it",
        // over a ring that may not yet have propagated the contract at all. The
        // two do not say the same thing, and that gap is the whole reason this
        // arm must not answer 404: treating exhaustion as absence is precisely
        // the error being fixed here.
        //
        // Without this arm that distinction was DISCARDED here: `NotFound` is an
        // `Ok(..)` that no arm matched, so it fell through to the catch-all
        // below and became `NodeError { "Unexpected response from node: .." }`.
        // `errors.rs` only maps a `NodeError` to 404 when its message begins
        // with the literal "Contract not found", which that Debug-formatted
        // string does not, so every dead-ended GET on the web route was served
        // as a bare 500 — indistinguishable from a genuine internal failure, and
        // carrying none of the `Retry-After` / `Cache-Control: no-store` headers
        // the transient path sets.
        //
        // On Freenet a `NotFound` is routinely "not found YET" rather than proof
        // of absence: a contract published elsewhere is unreachable from this
        // node until it propagates (the #4404 placement gap), which is a window
        // of minutes to hours. `WebSocketApiError::ContractNotFound` gives it the
        // transient STATUS and headers (503 + `Retry-After`), which is what a
        // programmatic client needs in order to come back later rather than write
        // the contract off.
        //
        // It is a dedicated variant rather than a reuse of the `Err(_)` arm's
        // `RequestError(Timeout)`, because this is not a timeout and must not
        // inherit `retry_loading_page`: that page reloads forever, and the same
        // reply is produced for a key that will never resolve, so a mistyped URL
        // in an open tab would re-issue a network GET every minute for the life
        // of the tab. See the variant's doc in `errors.rs`.
        //
        // 404 would be the WRONG call and is worse than the 500 it replaces: a
        // well-behaved crawler treats 404 as terminal (Atlas marks such a
        // locator seen for good and never retries it), so answering 404 here
        // would permanently exclude every contract that was merely slow to
        // propagate. Only answer 404 where absence is locally PROVEN — which is
        // what the `contract: None` arm above does.
        Ok(Some(HostCallbackResult::Result {
            result: Ok(HostResponse::ContractResponse(ContractResponse::NotFound { .. })),
            ..
        })) => {
            // Plain `info!`, like every other diagnostic in this module, so it
            // lands in the node's log files and NOT in the OTel collector, which
            // only carries enumerated events. Fine for reading one node's log;
            // if anyone wants a fleet-wide dead-ended-GET rate, that needs an
            // enumerated event, not this line.
            tracing::info!(
                instance_id = %instance_id.encode(),
                "contract not found on the network (GET exhausted); serving 503"
            );
            Err(WebSocketApiError::ContractNotFound { instance_id })
        }
        Ok(Some(HostCallbackResult::Result {
            result: Err(err), ..
        })) => {
            // Expected on a node that is offline or still joining (#4166).
            if matches!(err.kind(), ErrorKind::EmptyRing | ErrorKind::PeerNotJoined) {
                tracing::info!(
                    "not connected; cannot get contract `{}`: {err}",
                    instance_id.encode()
                );
            } else {
                tracing::error!("error getting contract `{}`: {err}", instance_id.encode());
            }
            Err(WebSocketApiError::AxumError {
                error: err.kind().clone(),
            })
        }
        Ok(other) => {
            // Use a concise payload-free summary for logs and client-visible error_cause (#6601, #6653).
            let described = describe_host_callback_result(&other);
            tracing::error!("Unexpected node response: {described}");
            Err(WebSocketApiError::NodeError {
                error_cause: format!("Unexpected response from node: {described}"),
            })
        }
    }
}

/// Payload-free description of a node callback result for logs and error text.
fn describe_host_callback_result(result: &Option<HostCallbackResult>) -> String {
    match result {
        None => "no response".to_string(),
        Some(HostCallbackResult::NewId { id }) => format!("NewId({id:?})"),
        // `HostResponse`'s Display names the variant and key, never the state.
        Some(HostCallbackResult::Result {
            result: Ok(response),
            ..
        }) => format!("Result(Ok({response}))"),
        Some(HostCallbackResult::Result { result: Err(e), .. }) => format!("Result(Err({e}))"),
        Some(HostCallbackResult::SubscriptionChannel { key, .. }) => {
            format!("SubscriptionChannel({key})")
        }
    }
}

/// Unpacks the contract's web archive into the cache directory if the stored
/// hash differs from the current state hash, or if there is no prior hash on
/// disk. The presence of the hash file is what `variable_content` uses as the
/// "cache is populated" signal — it is written last to make cache staleness
/// detection atomic.
///
/// Takes `CONTRACT_CACHE_LOCKS[instance_id]` for the duration of the mutation
/// so concurrent unpacks for the same contract serialize instead of racing
/// on `remove_dir_all` + `create_dir_all` + `unpack`. The hash is re-read
/// inside the lock — if a prior holder already wrote the current state, the
/// follower exits without repeating the work.
///
/// Both exits then run [`maybe_enforce_webapp_cache_budget`], which is what
/// keeps the cache from growing without bound (see [`WEBAPP_CACHE_MAX_BYTES`]).
///
/// # Cancellation safety
///
/// Dropping this future is safe. Once the directory mutation starts it runs in
/// a detached task that owns the lock guard, so it completes, and releases the
/// lock, whether or not the caller is still waiting. A later call therefore
/// waits for it instead of unpacking into the same directory concurrently.
/// Only the trailing budget sweep is skipped, and the next unpack or debounced
/// reconcile sweep covers it.
async fn unpack_if_stale(
    contract: &ContractContainer,
    state_bytes: &[u8],
    cache: &WebappCache,
) -> Result<(), WebSocketApiError> {
    let contract_key = contract.key();
    let instance_id = *contract_key.id();
    let path = cache.entry_dir(&instance_id);
    // One owned copy of the state, shared across off-worker hashing and unpack
    // without extra copies. Large states (> 64 KiB) hash on `spawn_blocking`
    // so multi-megabyte archives never stall Tokio async workers.
    const ASYNC_HASH_INLINE_THRESHOLD: usize = 64 * 1024;
    let state_shared: Arc<[u8]> = Arc::from(state_bytes);
    let current_hash = if state_shared.len() > ASYNC_HASH_INLINE_THRESHOLD {
        let bytes = Arc::clone(&state_shared);
        tokio::task::spawn_blocking(move || hash_state(&bytes))
            .await
            .map_err(|e| WebSocketApiError::NodeError {
                error_cause: format!("webapp state hash task failed: {e}"),
            })?
    } else {
        hash_state(&state_shared)
    };
    let hash_path = cache.hash_path(&instance_id);

    let _guard = acquire_cache_lock(&instance_id).await;

    // Re-read the hash under the lock. Concurrent `ensure_contract_cached`
    // callers for the same cold contract each arrive here with their own
    // GetResponse; the first to acquire the lock unpacks and writes the
    // hash, and any that queued behind it see the fresh hash here and
    // return without touching the filesystem again.
    let needs_update = match tokio::fs::read(&hash_path).await {
        Ok(stored_hash_bytes) if stored_hash_bytes.len() == 8 => {
            let stored_hash = u64::from_be_bytes(stored_hash_bytes.try_into().unwrap());
            stored_hash != current_hash
        }
        _ => true,
    };
    if !needs_update {
        // Nothing grew, but this is still the one code path every reconcile
        // reaches, so give the debounced sweep a chance: a node that upgrades
        // with an already-oversized cache may keep serving contracts whose
        // state hash never changes and would otherwise never sweep.
        drop(_guard);
        maybe_enforce_webapp_cache_budget(cache, instance_id, SweepTrigger::Reconcile).await;
        return Ok(());
    }

    // Check the per-node negative cache before spawning a blocking unpack task:
    // if this exact `(instance_id, state_hash)` already failed deterministically
    // (`Refused` or `UnpackingError`), return the cached HTTP 400 immediately
    // at DEBUG without re-decompressing or repeating WARN.
    let state_hash: [u8; 32] = if state_shared.len() > ASYNC_HASH_INLINE_THRESHOLD {
        let bytes = Arc::clone(&state_shared);
        tokio::task::spawn_blocking(move || *blake3::hash(&bytes).as_bytes())
            .await
            .map_err(|e| WebSocketApiError::NodeError {
                error_cause: format!("webapp blake3 hash task failed: {e}"),
            })?
    } else {
        *blake3::hash(&state_shared).as_bytes()
    };
    if let Some(cached_cause) = cache.get_negative_unpack(&instance_id, &state_hash) {
        debug!(
            contract = %contract_key,
            "web archive unpack skipped (negatively cached state hash): {cached_cause}"
        );
        drop(_guard);
        prune_idle_cache_lock(&instance_id);
        return Err(WebSocketApiError::InvalidParam {
            error_cause: cached_cause.to_string(),
        });
    }

    debug!("State changed or not cached, unpacking webapp");

    // The mutation below runs in a DETACHED task that owns the per-contract
    // lock guard. `spawn_blocking` work cannot be cancelled, so if this future
    // were dropped mid-await (a client disconnect) with the guard held here,
    // the guard would be released while the unpack kept writing, and the next
    // request could `remove_dir_all` + unpack into the same directory
    // concurrently. The task finishes (and releases the lock) regardless of
    // whether anyone is still waiting on it.
    let contract_owned = contract.clone();
    let path_owned = path.clone();
    let hash_path_owned = hash_path.clone();
    let unpack_slots = cache.unpacks.clone();
    let negative_cache = cache.negative_unpack_cache.clone();
    crate::config::GlobalExecutor::spawn(async move {
        let _guard = _guard;
        // Queue for a node-wide unpack slot, held until the unpack finishes.
        // Acquired inside the detached task so that dropping the caller cannot
        // release it while the blocking unpack is still writing. The semaphore
        // is never closed, so acquisition cannot fail.
        let _unpack_slot =
            unpack_slots
                .acquire_owned()
                .await
                .map_err(|e| WebSocketApiError::NodeError {
                    error_cause: format!("unpack limiter closed: {e}"),
                })?;
        let contract = &contract_owned;
        let path = path_owned;
        let hash_path = hash_path_owned;

        // Clear existing cache if any; NotFound is already treated as Ok(()).
        // Propagate genuine cleanup failures as NodeError so a local disk/lock
        // fault never mixes stale and new files or gets negative-cached as 400.
        super::app_packaging::remove_dir_all_permissive_async(path.clone())
            .await
            .map_err(|e| WebSocketApiError::NodeError {
                error_cause: format!("Failed to clear cache dir: {e}"),
            })?;
        tokio::fs::create_dir_all(&path)
            .await
            .map_err(|e| WebSocketApiError::NodeError {
                error_cause: format!("Failed to create cache dir: {e}"),
            })?;

        // Decompression and file writes are blocking work on up to 100 MB of
        // input; keep them off the async worker.
        let unpack_path = path.clone();
        #[cfg(test)]
        unpack_test_gate(&instance_id).await;
        let unpack_result = tokio::task::spawn_blocking(move || {
            WebApp::try_from(&*state_shared).and_then(|mut web| web.unpack(&unpack_path))
        })
        .await;
        let unpacked: Result<(), WebSocketApiError> = match unpack_result {
            Ok(Ok(())) => Ok(()),
            Ok(Err(err)) => {
                let key = contract.key();
                let api_err = unpack_error(&key.to_string(), &err);
                match err {
                    WebContractError::Refused(_)
                    | WebContractError::UnpackingError(_)
                    | WebContractError::FileNotFound(_) => {
                        tracing::warn!(contract = %key, "web archive not unpacked: {err}");
                        if let WebSocketApiError::InvalidParam { ref error_cause } = api_err {
                            negative_cache.lock().insert(
                                instance_id,
                                state_hash,
                                Arc::<str>::from(error_cause.as_str()),
                            );
                        }
                    }
                    WebContractError::StoringError(_) => {
                        // Local I/O fault (or extraction write error): log at
                        // ERROR and do NOT negatively cache so transient disk
                        // faults recover on retry.
                        tracing::error!(contract = %key, "web archive not unpacked: {err}");
                    }
                }
                Err(api_err)
            }
            Err(join_err) => {
                let key = contract.key();
                tracing::error!(contract = %key, "web archive unpack task failed: {join_err}");
                Err(WebSocketApiError::NodeError {
                    error_cause: format!("webapp unpack blocking task failed: {join_err}"),
                })
            }
        };
        if let Err(unpack_failed) = unpacked {
            // Take the directory back out. A contract that is not a web archive
            // fails here every time it is requested, and the sweep would never
            // reclaim what it leaves: an empty directory contributes 0 bytes to a
            // budget measured in bytes. With the cold fetch no longer gated on
            // local presence, that would be one attacker-named directory per key.
            if let Err(cleanup_failed) =
                super::app_packaging::remove_dir_all_permissive_async(path.clone()).await
            {
                debug!("webapp cache: could not remove failed unpack dir: {cleanup_failed}");
            }
            // The stored hash described the directory just removed. Leave it and the
            // entry reads as warm (hash present) while serving nothing.
            if let Err(e) = tokio::fs::remove_file(&hash_path).await {
                debug!("webapp cache: could not remove stale hash: {e}");
            }
            drop(_guard);
            prune_idle_cache_lock(&instance_id);
            return Err(unpack_failed);
        }

        // Store new hash LAST, so a partial unpack does not leave a stale
        // hash file that would make future requests skip the fetch.
        tokio::fs::write(&hash_path, current_hash.to_be_bytes())
            .await
            .map_err(|e| WebSocketApiError::NodeError {
                error_cause: format!("Failed to write state hash: {e}"),
            })?;

        // Evict any prior negative cache entry now that a valid state unpacked.
        negative_cache.lock().remove(&instance_id);

        Ok::<(), WebSocketApiError>(())
    })
    .await
    .map_err(|e| WebSocketApiError::NodeError {
        error_cause: format!("webapp unpack task failed: {e}"),
    })??;

    // The unpack above is the only thing that grows the webapp cache, so it is
    // the natural (and cheapest) sweep trigger: the directory walk it costs is
    // small change next to the `remove_dir_all` + `unpack` just performed, and
    // no request that merely reads from a warm cache pays for it. Released the
    // per-contract lock first so the sweep's `try_lock` guard is only reporting
    // on OTHER contracts' in-flight unpacks.
    maybe_enforce_webapp_cache_budget(cache, instance_id, SweepTrigger::Unpack).await;

    Ok(())
}

/// Does this filesystem error mean "that asset is not here", as opposed to a
/// fault on this node?
///
/// The set is `NotFound`, `PermissionDenied` and `NotADirectory`, chosen to
/// match tower-http's own `should_return_not_found` (`serve_dir/mod.rs`) so a
/// request that used to 404 inside `ServeDir`/`ServeFile`'s `Service::call`
/// keeps 404ing. It is not byte-identical: tower-http still spells the third
/// one `#[cfg(unix)] raw_os_error() == Some(20)`, so on Windows it does NOT
/// 404 `ERROR_DIRECTORY` and this does. That is the better behaviour and
/// nothing pins the pairing, so do not assume the two stay in step.
///
/// `PermissionDenied` maps to 404 rather than 500 on purpose: it is not a
/// caller's business which unreadable files exist inside a contract's cache
/// directory, and a 500 would confirm one is there. It is logged, because
/// unlike the others it is nearly always an operator problem — see the call
/// sites.
///
/// `NotADirectory` (`ENOTDIR`) is what `open` returns when a path component
/// that must be a directory is a regular file: a request for `app.js/evil`
/// where `app.js` is a file. That is a request for something that does not
/// exist, spelled differently.
///
/// `IsADirectory` (`EISDIR`) is the mirror: reading a path that turned out to
/// be a directory. `ServeFile` never hits this (it checks `metadata().is_dir()`
/// before opening), but the `.js` branch below calls
/// `tokio::fs::read_to_string` directly, so a bundle that happens to contain a
/// directory literally named e.g. `app.js` would otherwise 500 instead of
/// 404ing like every other "not a plain file" case here.
///
/// We call `try_call`, not `call`, so before tower-http 0.7.1 the 404 arrived
/// for free and this function's job was being done inside the dependency; 0.7.1
/// propagates the error instead and documents that callers must map it. See
/// #5718 — and note the `.js` branch below never went through `ServeFile` at
/// all, so it answered 500 for a missing file in every released build.
fn asset_is_missing(err: &std::io::Error) -> bool {
    matches!(
        err.kind(),
        std::io::ErrorKind::NotFound
            | std::io::ErrorKind::PermissionDenied
            | std::io::ErrorKind::NotADirectory
            | std::io::ErrorKind::IsADirectory
    )
}

/// Answer 404 for an absent asset, and say something first in the one case
/// that is an operator problem rather than an ordinary miss.
///
/// **Only `PermissionDenied` is logged.** It almost always means a bad `chmod`
/// on the cache root or a restrictive umask during unpack, and it would
/// otherwise present as every asset in that contract 404ing quietly and
/// permanently — the failure shape `.claude/rules/bug-prevention-patterns.md`
/// calls "a refusal that is not counted renders as a clean zero". `warn!`
/// rather than `debug!` because `release_max_level_info` compiles the latter
/// out of the builds operators actually run.
///
/// **`NotADirectory` is deliberately NOT logged**, though it is equally "not a
/// plain absence". It is client-shaped: a request for `app.js/anything`
/// produces `ENOTDIR` every time, and nothing on these routes is rate limited,
/// so warning on it would hand any remote caller an unthrottled log-spam lever.
/// **`IsADirectory` is also not logged**: it means the bundle itself contains a
/// directory where an asset name was expected, which is a property of the
/// published contract, not of this node, so there is nothing an operator here
/// could act on. `NotFound` is the ordinary case and is not worth a line
/// either.
///
/// This function is for a LEAF path — one derived from a client-supplied
/// sub-path, where `NotADirectory`/`IsADirectory` are request- or
/// bundle-shaped rather than evidence of node-side corruption. Do not reuse it
/// for a STRUCTURAL path (the contract's cache directory root itself); see
/// [`structural_path_missing_response`].
///
/// The path is formatted with `?` (Debug), never `%` (Display). It ends in a
/// percent-DECODED segment taken from the request, so a `%0A` in the URL
/// reaches us as a real newline; Debug escapes control characters, Display
/// would let it forge log lines.
fn asset_missing_response(file_path: &Path, err: &std::io::Error) -> axum::response::Response {
    if err.kind() == std::io::ErrorKind::PermissionDenied {
        tracing::warn!(
            path = ?file_path,
            "serving 404 for a webapp asset that exists but could not be read; \
             check permissions on the webapp cache directory"
        );
    }
    asset_not_found_response()
}

/// Like [`asset_missing_response`], but for canonicalizing a STRUCTURAL path —
/// the contract's cache directory itself — rather than a client-supplied leaf.
///
/// `PermissionDenied` is logged for the same reason as the leaf case. But
/// `NotADirectory` here is logged TOO, unlike the leaf case: it cannot be
/// request-shaped, because nothing about this path varies per request (it is
/// derived from the already-validated contract instance id, not from a
/// client-supplied sub-path), so it cannot be an unthrottled log-spam lever.
/// It can only mean the cache root's own layout is wrong — corruption, a lost
/// race with an in-flight unpack (`unpack_if_stale`'s non-atomic
/// `remove_dir_all` + `create_dir_all` + unpack), or an operator error — the
/// same "every asset in that contract 404s quietly and permanently" failure
/// shape `asset_missing_response` exists to surface, so it gets the same
/// treatment. Before #5718 this path always answered 500 (visibly, if
/// unlogged); silently reclassifying it as an ordinary-looking 404 without
/// also logging it would trade a visible signal for an invisible one.
fn structural_path_missing_response(
    file_path: &Path,
    err: &std::io::Error,
) -> axum::response::Response {
    if matches!(
        err.kind(),
        std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::NotADirectory
    ) {
        tracing::warn!(
            path = ?file_path,
            kind = ?err.kind(),
            "serving 404 because a contract's webapp cache directory could not be \
             resolved; check the webapp cache root for corruption or a permissions problem"
        );
    }
    asset_not_found_response()
}

/// The response for an asset that is not in the contract's cache.
///
/// A bare 404, matching what `ServeFile` produced for a missing file before
/// tower-http 0.7.1. The caller (`client_api.rs`) adds CORS, `nosniff` and CSP
/// to this exactly as it does to a success, so the sandboxed iframe sees a real
/// status rather than an opaque CORS error.
///
/// Two deliberate choices:
///
/// - **No body.** Nothing request-derived is reflected, so a crafted path
///   cannot put its own text on a node-origin page.
/// - **`no-store`.** Reaching here does NOT always mean the asset is
///   permanently absent: the cache may simply not be populated yet, because
///   the speculative-fetch lane was saturated or the node could not confirm it
///   holds the contract (the #3945 fail-closed path). A 404 is cacheable by
///   default where the 500 this replaced was not, so without this a transient
///   miss could be remembered by the browser and strand the app once the
///   bundle does unpack. `errors.rs` sets `no-store` on its transient answers
///   for the same reason. The route-level layer added for #5323
///   (`client_api::no_store_html`) covers HTML documents only, so this header
///   is what keeps the miss uncacheable.
fn asset_not_found_response() -> axum::response::Response {
    (
        axum::http::StatusCode::NOT_FOUND,
        [(axum::http::header::CACHE_CONTROL, "no-store")],
    )
        .into_response()
}

#[instrument(level = "debug", skip(request_sender, cache))]
pub(super) async fn variable_content(
    key: String,
    req_path: String,
    api_version: ApiVersion,
    request_sender: HttpClientApiRequest,
    cache: &WebappCache,
) -> Result<impl IntoResponse + use<>, Box<WebSocketApiError>> {
    debug!(
        "variable_content: Processing request for key: {}, path: {}",
        key, req_path
    );
    // compose the correct absolute path
    let instance_id =
        ContractInstanceId::from_base58(&key).map_err(|err| WebSocketApiError::InvalidParam {
            error_cause: format!("{err}"),
        })?;
    let base_path = cache.entry_dir(&instance_id);
    debug!("variable_content: Base path resolved to: {:?}", base_path);

    // Extract the relative asset path from the already-decoded request path.
    //
    // `req_path` is built by the caller from axum's percent-DECODED wildcard
    // segment, so it may legitimately contain characters (spaces, `<`, `>`,
    // backticks, …) that are invalid in a raw URI. The previous implementation
    // re-parsed `req_path` as an `axum::http::Uri`, which rejected any such
    // character with a 400 — so an asset named `my image.png` 404'd/400'd, and
    // because that error carried no CORS header the sandboxed iframe surfaced
    // it as an opaque "CORS error" instead of a real status (user report:
    // SUB0PT1MAL / cirro, 2026-07-29). Strip the prefix textually instead; no
    // URI round-trip, so the decoded name reaches the filesystem unharmed.
    let relative_path = relative_asset_path(&req_path).map_err(Box::new)?;
    debug!(
        "variable_content: Extracted relative path: {}",
        relative_path
    );
    // Reject a path that can never resolve inside the cache BEFORE fetching.
    // There is no reason to pull a contract off the network to serve a
    // traversal, and it keeps a spray of `../` requests from consuming
    // speculative-fetch permits. `resolve_web_asset_path` re-runs this check
    // below; the symlink/TOCTOU half of it can only run once the unpack has
    // happened, which is why the two are not merged.
    if has_escaping_component(Path::new(&relative_path)) {
        return Err(Box::new(WebSocketApiError::InvalidParam {
            error_cause: "Path traversal not allowed".to_string(),
        }));
    }

    // Fetch + unpack the contract if its cache is cold OR stale. Without the
    // cold-cache fetch, any subresource request (e.g. an <img src> pointing at
    // this contract from a different webapp) would 404 because the cache is
    // only populated by the shell-root handler (`contract_home`). See #3940.
    // The TTL-gated staleness refresh additionally picks up a republished
    // bundle on this path without requiring a prior hit on the shell root.
    // See #3977.
    //
    // The cold-cache GET is speculative — nothing local says the key names a
    // real contract — so it claims one of the node's `SPECULATIVE_FETCH_LIMIT`
    // permits. Once those are in flight an unknown key 404s from the empty
    // cache below without touching the network, which bounds the DoS
    // amplification #3942 opened (#3945) without re-breaking #3940 for
    // contracts this node has not seen before (#5406).
    refresh_cache_if_due(instance_id, &request_sender, cache)
        .await
        .map_err(Box::new)?;

    // Resolve the relative path UNDER the contract's cache dir with a
    // traversal guard. do NOT remove — this is the containment check that
    // stops `..%2f..%2fetc%2fpasswd` and `%2fetc%2fpasswd` (which decode to
    // `../../etc/passwd` and `/etc/passwd`) from escaping the cache and
    // serving arbitrary local files. See `resolve_web_asset_path` and
    // hosting/security notes; sibling `sandbox_content_body` has the same
    // guard for HTML pages.
    let file_path = resolve_web_asset_path(&base_path, &relative_path).map_err(Box::new)?;
    debug!("variable_content: Full file path to serve: {:?}", file_path);
    debug!(
        "variable_content: Checking if file exists: {}",
        file_path.exists()
    );

    // For JavaScript files, rewrite root-relative asset paths just like we do for HTML.
    // Dioxus embeds paths like "/./assets/app_bg.wasm" inside the JS bundle, which browsers
    // normalize to "/assets/..." (root-relative), bypassing the contract web prefix.
    if file_path.extension().is_some_and(|ext| ext == "js") {
        // A missing `.js` is a 404 like any other missing asset. This branch
        // bypasses `ServeFile`, so it never inherited the dependency's
        // missing-file mapping and answered 500 until #5718.
        let content = match read_file_bounded(&file_path, MAX_REWRITTEN_ASSET_BYTES)
            .await
            .and_then(|bytes| {
                String::from_utf8(bytes)
                    .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
            }) {
            Ok(content) => content,
            Err(err) if asset_is_missing(&err) => {
                return Ok(asset_missing_response(&file_path, &err));
            }
            Err(err) => {
                return Err(Box::new(WebSocketApiError::NodeError {
                    error_cause: format!("{err}"),
                }));
            }
        };
        let prefix = format!("/{}/contract/web/{key}/", api_version.prefix());
        let rewritten = content
            .replace("\"/./", &format!("\"{prefix}"))
            .replace("'/./", &format!("'{prefix}"));
        return Ok((
            [(axum::http::header::CONTENT_TYPE, "application/javascript")],
            rewritten,
        )
            .into_response());
    }

    // serve the file
    let mut serve_file = tower_http::services::fs::ServeFile::new(&file_path);
    let fake_req = axum::http::Request::new(axum::body::Body::empty());
    match serve_file.try_call(fake_req).await {
        // tower-http 0.7.0 answers a missing file with its OWN bare 404 here
        // (0.7.1 returns `Err` instead — see below). That response carries no
        // `Cache-Control`, so without this the miss would be cacheable on one
        // dependency version and not the other. Normalise it: whichever way
        // the dependency reports the miss, the client gets the same answer.
        Ok(response) if response.status() == axum::http::StatusCode::NOT_FOUND => {
            Ok(asset_not_found_response())
        }
        Ok(response) => Ok(response.into_response()),
        // `try_call` hands us the raw I/O error. Before tower-http 0.7.1 it
        // turned a missing file into a 404 itself; it now propagates it, and
        // mapping every error to `NodeError` would answer 500 for an asset that
        // is merely absent. See #5718 and `asset_is_missing`.
        Err(err) if asset_is_missing(&err) => Ok(asset_missing_response(&file_path, &err)),
        Err(err) => Err(Box::new(WebSocketApiError::NodeError {
            error_cause: format!("{err}"),
        })),
    }
}

/// Escapes characters that are dangerous inside an HTML attribute value.
fn html_escape_attr(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#x27;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            _ => out.push(ch),
        }
    }
    out
}

/// Validates a deep-link sub-path before it is interpolated into the
/// shell iframe's `data-src` URL (#3841).
///
/// The sub-path comes from the request URL's path component (axum's
/// `{*path}` wildcard), so a query string or fragment is normally split
/// off before it reaches us. This guard rejects:
///
/// - Characters that would break out of the URL path component: `?`
///   starts a query, `#` starts a fragment, `\` is treated as `/` by
///   browsers, and whitespace/control chars (incl. CR/LF) could corrupt
///   the attribute or — once HTML-unescaped by the browser — the
///   surrounding markup.
/// - A leading `/`, so the result stays relative to the contract web
///   prefix rather than becoming an absolute path.
/// - `.` / `..` path segments. This is the SECURITY-CRITICAL check:
///   unlike `sandbox_content_body` (which canonicalizes the on-disk file
///   against the contract cache dir), the dot-segments here would never
///   reach that layer. The browser normalizes `..` in a URL *before*
///   issuing the iframe request, so a `data-src` of
///   `/v1/contract/web/KEY/../OTHER/?__sandbox=1` would be requested as
///   `/v1/contract/web/OTHER/?__sandbox=1` — pointing the iframe at a
///   *different contract* under the current shell's token/origin. We
///   must therefore reject traversal segments here rather than relying
///   on later file-path canonicalization (Codex review, #3841).
pub(super) fn sanitize_shell_sub_path(sub_path: &str) -> Result<String, WebSocketApiError> {
    if sub_path.starts_with('/') {
        return Err(WebSocketApiError::InvalidParam {
            error_cause: "deep-link sub-path must be relative".to_string(),
        });
    }
    if sub_path
        .chars()
        .any(|c| c.is_control() || c.is_whitespace() || matches!(c, '?' | '#' | '\\'))
    {
        return Err(WebSocketApiError::InvalidParam {
            error_cause: "deep-link sub-path contains an illegal character".to_string(),
        });
    }
    // Reject `.`/`..` segments. Split on `/` rather than using
    // `std::path::Component` so that a trailing-slash directory form like
    // `a/../` and an empty middle segment are both classified from the
    // raw URL text (no OS-specific path semantics). A browser collapses
    // these dot-segments client-side before requesting the iframe URL, so
    // they would escape the contract prefix without ever reaching the
    // on-disk canonicalization in `sandbox_content_body`.
    if sub_path.split('/').any(|seg| seg == "." || seg == "..") {
        return Err(WebSocketApiError::InvalidParam {
            error_cause: "deep-link sub-path must not contain '.' or '..' segments".to_string(),
        });
    }
    // …and reject a surviving `%`, because the dot-segment check above sees the
    // path exactly ONCE-decoded (axum's `PercentDecodedStr` decodes path params
    // a single time) while the browser decodes the URL we hand back again. So
    // `%252e%252e` on the wire arrives here as the literal text `%2e%2e` —
    // neither `.` nor `..`, so it passes — and the WHATWG URL parser then
    // treats it as a dot segment and normalizes it away. Measured end to end:
    // `/v1/contract/web/KEYA/%252e%252e/KEYB/index.html` produced an iframe
    // `data-src` the browser resolved to KEYB's page, so KEYB's app ran inside
    // a shell holding KEYA's auth token — the cross-contract confusion this
    // whole function exists to prevent (#3841).
    //
    // Rejecting `%` outright rather than enumerating the encodings of `.`: this
    // path is already once-decoded, so a legitimate sub-path reaches us with
    // its escapes resolved (a filename with a space arrives as a space — and is
    // rejected by the whitespace check above, so that is the established bar).
    // A literal `%` in a contract filename is vanishingly rare, and the cost is
    // a 400 on a deep link, not a broken app.
    if sub_path.contains('%') {
        return Err(WebSocketApiError::InvalidParam {
            error_cause: "deep-link sub-path must not contain percent escapes".to_string(),
        });
    }
    Ok(sub_path.to_string())
}

/// Test access to the shell HTML for the identity-handoff tests
/// (`server::identity_handoff::tests`).
#[cfg(test)]
pub(crate) async fn shell_html_for_handoff_test(
    hosted_mode: bool,
    handoff_sources: &[String],
) -> String {
    let token = AuthToken::generate();
    let resp = shell_page_for(
        &token,
        "EqJ5YpEEV3XLqEvKWLQHFhGAac2qXzSUoE6k2zbdnXBr",
        ApiVersion::V1,
        None,
        None,
        hosted_mode,
        None,
        handoff_sources,
    )
    .expect("shell page renders")
    .into_response();
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("shell body");
    String::from_utf8(body.to_vec()).expect("shell body is UTF-8")
}

/// Test access to the hosted-mode shell HTML on a custom domain.
#[cfg(test)]
pub(crate) async fn shell_html_for_custom_domain_test(
    contract_key: &str,
    custom: &super::custom_domains::CustomDomainRequest,
) -> String {
    let token = AuthToken::generate();
    let resp = shell_page_for(
        &token,
        contract_key,
        ApiVersion::V1,
        None,
        None,
        true,
        Some(custom),
        &[],
    )
    .expect("shell page renders")
    .into_response();
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("shell body");
    String::from_utf8(body.to_vec()).expect("shell body is UTF-8")
}

/// The hosted shell of a custom domain that is also an identity-handoff
/// receiving origin.
#[cfg(test)]
pub(crate) async fn shell_html_for_trusted_domain_test(
    contract_key: &str,
    custom: &super::custom_domains::CustomDomainRequest,
    handoff_sources: &[String],
) -> String {
    let token = AuthToken::generate();
    let resp = shell_page_for(
        &token,
        contract_key,
        ApiVersion::V1,
        None,
        None,
        true,
        Some(custom),
        handoff_sources,
    )
    .expect("shell page renders")
    .into_response();
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("shell body");
    String::from_utf8(body.to_vec()).expect("shell body is UTF-8")
}

/// Test-only shorthand for [`shell_page_for`] on a request that did not come
/// in on a custom domain.
#[cfg(test)]
fn shell_page(
    auth_token: &AuthToken,
    contract_key: &str,
    api_version: ApiVersion,
    query_string: Option<String>,
    sub_path: Option<&str>,
    hosted_mode: bool,
) -> Result<impl IntoResponse, WebSocketApiError> {
    shell_page_for(
        auth_token,
        contract_key,
        api_version,
        query_string,
        sub_path,
        hosted_mode,
        None,
        &[],
    )
}

/// Test access to [`custom_domain_bridge_options`].
#[cfg(test)]
pub(crate) fn custom_domain_bridge_options_for_test(
    custom: &super::custom_domains::CustomDomainRequest,
) -> String {
    custom_domain_bridge_options(custom)
}

/// The bridge's fourth argument on a custom domain: clean-URL mode and the
/// public origin cross-contract links go to. `public_origin` is `https://`
/// plus a validated LDH hostname; it is still JSON-encoded with `<` escaped so
/// it can never close the surrounding `<script>`.
fn custom_domain_bridge_options(custom: &super::custom_domains::CustomDomainRequest) -> String {
    serde_json::json!({
        "cleanUrls": true,
        "publicOrigin": &*custom.public_origin,
    })
    .to_string()
    .replace('<', "\\u003c")
}

/// The hosted bar's migration source as a JS literal: the node's public origin
/// on a custom domain, `null` (use the page's own origin) elsewhere. JSON-encoded
/// with `<` escaped so it can never close the surrounding `<script>`.
fn hosted_bar_migrate_source(
    custom_domain: Option<&super::custom_domains::CustomDomainRequest>,
) -> String {
    match custom_domain {
        Some(custom) => serde_json::Value::from(&*custom.public_origin),
        None => serde_json::Value::Null,
    }
    .to_string()
    .replace('<', "\\u003c")
}

/// The hosted bar. `foreign_domain` is a custom domain that is not one of the
/// operator's identity-handoff origins: there the bar names the host and has no
/// controls that replace the access key.
fn hosted_bar_html(foreign_domain: Option<&super::custom_domains::CustomDomainRequest>) -> String {
    let Some(custom) = foreign_domain else {
        return HOSTED_BAR_HTML.replace("<!--host--><!--/host-->", "");
    };
    let host = html_escape_attr(&custom.host);
    let own_key = format!(
        "This key is your login to your data on this server, at any of its addresses, \
         and whoever controls <bdi dir=\"ltr\">{host}</bdi> can read it. \
         Lose it and your data here can't be recovered."
    );
    let html = replace_marked(HOSTED_BAR_HTML, "key-text", &own_key);
    let html = replace_marked(&html, "key-replace", "");
    // Lets the style sheet wrap the bar, so the host name is never cut off.
    let html = html.replacen(
        "<div id=\"fnbar\"",
        "<div id=\"fnbar\" class=\"fncustom\"",
        1,
    );
    replace_marked(
        &html,
        "host",
        &format!("<span class=\"fnhost\">You are on <bdi dir=\"ltr\">{host}</bdi>. </span>"),
    )
}

/// Replace what lies between `<!--name-->` and `<!--/name-->` in `html`.
fn replace_marked(html: &str, name: &str, with: &str) -> String {
    let (open, close) = (format!("<!--{name}-->"), format!("<!--/{name}-->"));
    match (html.split_once(&open), html.split_once(&close)) {
        (Some((before, _)), Some((_, after))) => format!("{before}{open}{with}{close}{after}"),
        _ => html.to_string(),
    }
}

/// Generates the shell page HTML that wraps the contract in a sandboxed iframe.
///
/// The shell page holds the auth token and proxies WebSocket connections via
/// postMessage, providing origin isolation between contracts. When the request
/// arrived on a custom domain (`custom_domain`), the bridge runs in clean-URL
/// mode; with `None` the page is what it was before custom domains existed.
#[allow(clippy::too_many_arguments)]
fn shell_page_for(
    auth_token: &AuthToken,
    contract_key: &str,
    api_version: ApiVersion,
    query_string: Option<String>,
    sub_path: Option<&str>,
    hosted_mode: bool,
    custom_domain: Option<&super::custom_domains::CustomDomainRequest>,
    // The identity-handoff source origins, in order of preference, when this
    // shell is on a receiving origin (see `server::identity_handoff`); empty
    // otherwise. Only honoured in hosted mode.
    handoff_sources: &[String],
) -> Result<impl IntoResponse, WebSocketApiError> {
    let version_prefix = api_version.prefix();
    // For a deep-link reload (#3841) the iframe must load the requested
    // sub-page, not the contract root, so the in-iframe webapp starts on
    // the right route. The sub-path is interpolated into the iframe's
    // `data-src`; `sanitize_shell_sub_path` rejects anything that could
    // break out of the URL's path component (`?`, `#`, control chars,
    // CRLF), and the whole `data-src` is HTML-escaped below as a second
    // layer of defence. Path traversal is additionally caught when the
    // iframe later requests `?__sandbox=1` (see `sandbox_content_body`).
    let sub_path = sub_path.map(sanitize_shell_sub_path).transpose()?;
    let base_path = match sub_path.as_deref() {
        Some(sp) => format!("/{version_prefix}/contract/web/{contract_key}/{sp}"),
        None => format!("/{version_prefix}/contract/web/{contract_key}/"),
    };

    // Build the iframe src URL: same path with __sandbox=1 plus any
    // original query params (e.g., ?invitation=...). `__sandbox` is the
    // server-interpreted routing flag and must come only from the line
    // we prepend here. `authToken` is the shell's credential — the
    // freshly-generated one is passed to `freenetBridge(authToken)`
    // below; a value forwarded from `query_string` would only arrive
    // via an attacker-controlled URL (pasted deep link or cross-contract
    // navigate-handler hop that preserved `resolved.search`), so strip
    // it to keep the iframe's `location.search` free of injected
    // credentials that a webapp reading `location.search` might pick up.
    let mut iframe_params = vec!["__sandbox=1".to_string()];
    if let Some(qs) = &query_string {
        for param in qs.split('&') {
            if param.is_empty() {
                continue;
            }
            // Strip any `__sandbox*` param (server-interpreted routing
            // flag) and the auth credential `authToken`. Shared with the
            // redirect filter rather than duplicated, so the two cannot
            // drift — and so both get the percent-decoding of the name that
            // a raw prefix match misses (`authT%6Fken=evil` reads back as
            // `authToken` from `location.search` inside the iframe).
            if super::client_api::is_sensitive_query_param(param) {
                continue;
            }
            // `_freload` is the shell's own recovery stamp (connecting.html
            // and the 4401 reload cap read it from the TOP-LEVEL URL). In the
            // app's frame it is a node-internal param in the app's
            // `location.search`, and a stale one there would make a later
            // framed connecting page read an expired window and give up
            // instead of retrying. Dropped here only: the 308/303 redirects
            // share `is_sensitive_query_param` and must keep it for the
            // top-level bound.
            if super::client_api::is_recovery_stamp_param(param) {
                continue;
            }
            iframe_params.push(param.to_string());
        }
    }
    let iframe_src_raw = format!("{}?{}", base_path, iframe_params.join("&"));
    // HTML-escape the iframe src to prevent XSS via crafted query parameters.
    // While browsers typically percent-encode special chars in URLs, we must not
    // rely on that for defense-in-depth.
    let iframe_src = html_escape_attr(&iframe_src_raw);

    // auth_token is base58 (alphanumeric only), safe for unescaped interpolation.
    let auth_token = auth_token.as_str();
    // Use an inline SVG data URI for the default favicon to avoid CORS errors
    // from cross-origin requests. Contracts can override this via the
    // __freenet_shell__ postMessage bridge (type: 'favicon').
    let favicon = format!(
        "data:image/svg+xml,<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 640 471'>\
         <path d='{}' fill='%233a7bcb' fill-rule='evenodd'/></svg>",
        super::home_page::RABBIT_SVG_PATH,
    );
    // Per-user durable token plumbing (P2-frontend of #4381). In hosted mode
    // the shell page mints/loads a durable per-user bearer secret from
    // `localStorage` and hands it to the bridge so the proxied WebSocket
    // upgrade carries `?userToken=<token>`. The shell is same-origin with the
    // node (so it CAN use localStorage); the sandboxed iframe is a different
    // origin and cannot. One token in localStorage = ONE identity per visitor
    // across every contract app on this node — the intended design.
    //
    // When hosted mode is OFF the shell is BEHAVIOURALLY identical to the
    // pre-#4381 shell: no token snippet, and the same single-argument
    // `freenetBridge(...)` call at the same site. Note this is behavioural, not
    // literal byte-equality — the always-injected SHELL_BRIDGE_JS itself gained
    // a `userToken` argument and an inert, undefined-guarded `if (userToken)`
    // branch that never fires when the bridge is called with one argument. The
    // token is generated client-side from `crypto.getRandomValues` and is NEVER
    // derived from any request input, so there is no injection vector.
    let (user_token_script, bridge_call) = match (hosted_mode, custom_domain) {
        (true, None) => (
            format!("<script>\n{SHELL_USER_TOKEN_JS}\n</script>\n"),
            // Third arg `true` puts the bridge in hosted mode so it can fail
            // closed when it has no per-user token (http, or storage failure) —
            // see the hostedNoToken branch in SHELL_BRIDGE_JS.
            format!("freenetBridge(\"{auth_token}\", __freenet_user_token, true);"),
        ),
        // Non-hosted: the original 1-arg call. `hostedMode` is undefined, so the
        // fail-closed branch never triggers and behavior is unchanged.
        (false, None) => (String::new(), format!("freenetBridge(\"{auth_token}\");")),
        // Custom domain: the same calls plus the clean-URL options. Only ever
        // reached for a request the custom-domain middleware verified.
        (true, Some(custom)) => (
            format!("<script>\n{SHELL_USER_TOKEN_JS}\n</script>\n"),
            format!(
                "freenetBridge(\"{auth_token}\", __freenet_user_token, true, {});",
                custom_domain_bridge_options(custom)
            ),
        ),
        // Not reached in production: custom domains require hosted mode
        // (`server::build_custom_domains`). Kept so the match stays total
        // without a panic path; the bridge then has no user token, as on any
        // non-hosted node.
        (false, Some(custom)) => (
            String::new(),
            format!(
                "freenetBridge(\"{auth_token}\", undefined, undefined, {});",
                custom_domain_bridge_options(custom)
            ),
        ),
    };

    // Identity handoff (`server::identity_handoff`): on a receiving origin the
    // key is loaded or minted only after the handoff script has asked the
    // source origins for an existing one, so the token snippet and the bridge
    // call run inside its completion callback. The snippet declares its `var`
    // inside that callback, so the global the hosted bar reads is set
    // explicitly. Hosted mode only: without it there is no token at all.
    let (user_token_script, bridge_call) = if hosted_mode && !handoff_sources.is_empty() {
        // Validated origins, JSON-encoded with `<` escaped so it can never
        // close the `<script>`.
        let sources = serde_json::to_string(handoff_sources)
            .unwrap_or_else(|_| "[]".to_string())
            .replace('<', "\\u003c");
        (
            format!(
                "<script>\n{}\n</script>\n",
                super::identity_handoff::RECEIVER_JS
            ),
            format!(
                "freenetIdentityHandoff({sources}, function () {{\n\
                     {SHELL_USER_TOKEN_JS}\n\
                     window.__freenet_user_token = __freenet_user_token;\n\
                     {bridge_call}\n}});"
            ),
        )
    } else {
        (user_token_script, bridge_call)
    };

    // Hosted-mode "shell chrome": a thin, host-controlled bar rendered OUTSIDE
    // the sandboxed app iframe. It is the only place a per-user-data action
    // (export to your own peer) can live — the durable user token is held by
    // the shell and must never reach the sandbox — and the only place the
    // "stored encrypted on this server" privacy disclosure cannot be hidden or
    // spoofed by the contract app. Empty (and the layout unchanged) when hosted
    // mode is off. The export control is a placeholder until the node-side
    // export endpoint lands (P3 `secrets export` over HTTP, scoped to the
    // connection's user token).
    let (hosted_styles, hosted_bar) = if hosted_mode {
        // The migration link names the origin the user's own peer pulls the
        // bundle from, and that peer accepts only the sources in
        // `ALLOWED_MIGRATION_HOSTS` (the public Freenet node's own hostnames, so
        // this works when the first custom-domain target is one of them). On a
        // custom domain the page's own origin
        // is the domain owner's name, which is never on that list, so the bar
        // is given the node's public origin instead. The pull token lives in
        // this node's store, so pulling through the public origin reaches the
        // same bundle. Elsewhere the bar uses the page's own origin.
        let migrate_source = hosted_bar_migrate_source(custom_domain);
        // An identity-handoff receiving origin is the operator's own.
        let bar_html = hosted_bar_html(custom_domain.filter(|_| handoff_sources.is_empty()));
        (
            format!("\n<style>{HOSTED_BAR_STYLES}</style>"),
            format!(
                "{bar_html}\n<script>var FREENET_MIGRATE_SOURCE = {migrate_source};\n{HOSTED_BAR_JS}</script>"
            ),
        )
    } else {
        (String::new(), String::new())
    };
    // NOTE: every placeholder must be passed as an explicit `name = name`
    // argument. `format!` cannot implicitly capture `{ident}` variables when the
    // format string is produced by a macro (`include_str!`) rather than written
    // as a string literal.
    let html = format!(
        include_str!("path_handlers/assets/shell.html"),
        favicon = favicon,
        hosted_styles = hosted_styles,
        hosted_bar = hosted_bar,
        iframe_src = iframe_src,
        SHELL_BRIDGE_JS = SHELL_BRIDGE_JS,
        user_token_script = user_token_script,
        bridge_call = bridge_call,
    );

    Ok(Html(html))
}

/// Serves the contract's actual HTML content for display inside the sandboxed iframe.
///
/// This is called when the iframe requests `?__sandbox=1`. It reads the cached
/// contract HTML, rewrites asset paths, and injects the WebSocket shim that
/// routes connections through the shell page's postMessage bridge.
///
/// The `sub_path` parameter allows serving pages other than `index.html` for
/// multi-page websites. When `None`, defaults to `index.html`.
#[instrument(level = "debug", skip(request_sender, cache))]
pub(super) async fn serve_sandbox_content(
    key: String,
    api_version: ApiVersion,
    sub_path: Option<&str>,
    request_sender: HttpClientApiRequest,
    cache: &WebappCache,
) -> Result<impl IntoResponse + use<>, WebSocketApiError> {
    let page = sub_path.unwrap_or("index.html");
    debug!("serve_sandbox_content: serving iframe content for key: {key}, page: {page}");
    let instance_id =
        ContractInstanceId::from_base58(&key).map_err(|err| WebSocketApiError::InvalidParam {
            error_cause: format!("{err}"),
        })?;

    // Reject a page path that can never resolve BEFORE fetching, for the same
    // reason `variable_content` does: a request that cannot succeed must not
    // spend one of the node's speculative-fetch permits. `sandbox_content_body`
    // runs the identical check again — it is the security boundary and stays
    // there — along with the canonicalization half, which can only run once the
    // bundle is on disk.
    if has_escaping_component(Path::new(page)) {
        return Err(WebSocketApiError::InvalidParam {
            error_cause: "Path traversal not allowed".to_string(),
        });
    }

    // Reconcile the on-disk cache against current network state before serving.
    // Previously this path only checked `path.exists()` and served whatever was
    // already extracted, so a republished contract kept serving the old bundle
    // here until the shell root (`/`) was hit again. The TTL gate bounds the
    // network GET rate to at most one per contract per window. See #3977.
    refresh_cache_if_due(instance_id, &request_sender, cache).await?;

    let path = cache.entry_dir(&instance_id);
    if !path.exists() {
        // The reachable half of the absent-bundle case, and a 500 until #5718.
        // `refresh_cache_if_due` above owns "still propagating" (it raises
        // `ContractNotFound`, which renders as the 503 retry page), so getting
        // here means it declined to fetch — the speculative lane was saturated,
        // or the node could not confirm it holds the contract. `variable_content`
        // answers 404 in exactly that state; this now agrees with it.
        return Ok(asset_not_found_response());
    }
    sandbox_content_body(&path, &key, api_version, page).await
}

/// Reads a contract HTML page, rewrites paths, and injects the WebSocket shim
/// and navigation interceptor.
async fn sandbox_content_body(
    path: &Path,
    contract_key: &str,
    api_version: ApiVersion,
    page: &str,
) -> Result<axum::response::Response, WebSocketApiError> {
    // Sanitize the page path to prevent directory traversal and absolute paths.
    // Path::join with an absolute path replaces the base entirely on Unix, and a
    // Windows drive-relative `C:foo` resolves off the base drive, so we reject
    // `..`, root, and drive-prefix components before joining.
    //
    // do NOT remove or weaken — security boundary. Uses the SAME
    // `has_escaping_component` check as `resolve_web_asset_path` (the non-HTML
    // asset path) so the two guards cannot drift.
    let normalized = Path::new(page);
    if has_escaping_component(normalized) {
        return Err(WebSocketApiError::InvalidParam {
            error_cause: "Path traversal not allowed".to_string(),
        });
    }

    let mut web_path = path.join(page);
    // For directory-style paths, look for index.html inside the directory
    if web_path.is_dir() {
        web_path = web_path.join("index.html");
    }
    // Ensure the resolved path is still under the contract's cache directory
    // Same 404-not-500 rule as `variable_content`: an absent bundle is Not
    // Found, not a node fault. `refresh_cache_if_due` has already run and
    // owns the "still propagating" answer (503 + retry page), so reaching
    // here with no cache directory means the fetch was skipped or produced
    // nothing — not that the contract is still on its way. See #5718.
    let canonical_base = match path.canonicalize() {
        Ok(base) => base,
        // `path` is the contract's cache directory itself, not a client-shaped
        // leaf — use the structural variant so a corrupted/racing cache root
        // is logged rather than silently blending into an ordinary 404. See
        // `structural_path_missing_response`.
        Err(err) if asset_is_missing(&err) => {
            return Ok(structural_path_missing_response(path, &err));
        }
        Err(err) => {
            return Err(WebSocketApiError::NodeError {
                error_cause: format!("{err}"),
            });
        }
    };
    let canonical_file = match web_path.canonicalize() {
        Ok(file) => file,
        // This arm has always said "Page not found" while rendering 500.
        Err(err) if asset_is_missing(&err) => {
            return Ok(asset_missing_response(&web_path, &err));
        }
        Err(err) => {
            return Err(WebSocketApiError::NodeError {
                error_cause: format!("Page not found: {page} ({err})"),
            });
        }
    };
    if !canonical_file.starts_with(&canonical_base) {
        return Err(WebSocketApiError::InvalidParam {
            error_cause: "Path traversal not allowed".to_string(),
        });
    }

    // Open the canonical path (not the user-supplied path) to prevent TOCTOU
    // attacks where a symlink could be swapped between canonicalize and open.
    // The file can go away between `canonicalize` and `open` (another node
    // sweeping the cache, a republish mid-read); that race ends in Not Found
    // too, not a node fault.
    let mut key_file = match File::open(&canonical_file).await {
        Ok(file) => file,
        Err(err) if asset_is_missing(&err) => {
            return Ok(asset_missing_response(&canonical_file, &err));
        }
        Err(err) => {
            return Err(WebSocketApiError::NodeError {
                error_cause: format!("{err}"),
            });
        }
    };
    let mut buf = vec![];
    (&mut key_file)
        .take(MAX_REWRITTEN_ASSET_BYTES + 1)
        .read_to_end(&mut buf)
        .await
        .map_err(|err| WebSocketApiError::NodeError {
            error_cause: format!("{err}"),
        })?;
    if buf.len() as u64 > MAX_REWRITTEN_ASSET_BYTES {
        return Err(WebSocketApiError::NodeError {
            error_cause: format!(
                "{page} is larger than the {MAX_REWRITTEN_ASSET_BYTES} byte limit for rewritten pages"
            ),
        });
    }
    let mut body = String::from_utf8(buf).map_err(|err| WebSocketApiError::NodeError {
        error_cause: format!("{err}"),
    })?;

    // Rewrite root-relative asset paths so they resolve under the contract's web prefix.
    // Dioxus generates paths like /./assets/app.js which browsers normalize to /assets/app.js
    // (root-relative). These bypass the /v1/contract/web/{key}/ prefix and 404.
    let version_prefix = api_version.prefix();
    let prefix = format!("/{version_prefix}/contract/web/{contract_key}/");
    body = body.replace("\"/./", &format!("\"{prefix}"));
    body = body.replace("'/./", &format!("'{prefix}"));

    // Inject the WebSocket shim, navigation interceptor, title sync and
    // geolocation shim before the first `</head>` (before <body> scripts, after any
    // script in <head>). The shim overrides window.WebSocket so that
    // wasm-bindgen routes connections through the shell page's bridge. The
    // interceptor catches <a> clicks AND overrides programmatic window.open,
    // routing both through postMessage for multi-page navigation without a
    // sandbox-inheriting popup (#4645). The title sync forwards this page's
    // <title> to the shell so the browser tab reflects it. The geolocation
    // shim routes navigator.geolocation through the shell's per-app consent.
    let injected_scripts = format!(
        "<script>{WEBSOCKET_SHIM_JS}</script><script>{NAVIGATION_INTERCEPTOR_JS}</script><script>{TITLE_SYNC_JS}</script><script>{GEOLOCATION_SHIM_JS}</script>"
    );
    if let Some(pos) = body.find("</head>") {
        body.insert_str(pos, &injected_scripts);
    } else if let Some(pos) = body.find("<body") {
        body.insert_str(pos, &injected_scripts);
    } else {
        body = format!("{injected_scripts}{body}");
    }

    Ok(Html(body).into_response())
}

/// JavaScript that mints (or loads) the durable per-user token in hosted mode.
///
/// Injected into the shell page (P2-frontend of #4381) ONLY when the node runs
/// in hosted mode. The shell is same-origin with the node, so it can persist a
/// token in `localStorage`; the sandboxed iframe cannot. The token is a 32-byte
/// secret minted from `crypto.getRandomValues` (never from request input),
/// base58 (Bitcoin/bs58 alphabet) encoded, and reused across every visit and
/// every contract app on this node — one durable identity per visitor. The
/// bridge presents it on the proxied WebSocket upgrade as `?userToken=<token>`.
///
/// The server treats the token as an OPAQUE namespace key (it hashes the raw
/// string bytes — see [`crate::wasm_runtime::UserSecretContext::from_token`]),
/// so the encoding is a purely client-side, display-facing choice: older builds
/// stored a hex string and those tokens keep resolving to the same per-user
/// namespace, while new identities are base58 (shorter and less error-prone for
/// a user to copy or transcribe).
///
/// On a non-`https:` page the IIFE returns undefined BEFORE touching
/// `localStorage`, so the durable token is never loaded, minted, or transmitted
/// over a plaintext wire (client mirror of the backend REFUSE-PLAINTEXT-TOKEN
/// invariant — see `decide_user_token`).
///
/// `localStorage` access is wrapped in try/catch so that a browser with storage
/// disabled (private mode quirks, embedded webviews) degrades to an undefined
/// token rather than throwing before the bridge starts; an undefined token means
/// the bridge omits the `userToken` param, and the client API refuses a
/// tokenless connection on a hosted node (see `websocket_commands`).
const SHELL_USER_TOKEN_JS: &str = include_str!("path_handlers/assets/shell_user_token.js");

/// Styles for the hosted-mode "shell chrome" bar (see `shell_page`). Rendered
/// only when hosted mode is on; the bar lives OUTSIDE the sandboxed app iframe.
const HOSTED_BAR_STYLES: &str = include_str!("path_handlers/assets/hosted_bar.css");

/// Markup for the hosted-mode bar: the always-visible privacy disclosure (with an inline install link)
/// plus an Account popover with the access-key backup/restore, a "New ID"
/// control to start over with a fresh identity, and the export-to-your-own-peer
/// action. The access key is the per-user token, read from the shell-only
/// `__freenet_user_token` global — it never enters the sandboxed iframe.
const HOSTED_BAR_HTML: &str = include_str!("path_handlers/assets/hosted_bar.html");

/// Behavior for the hosted-mode bar (toggle popover, copy/restore the access
/// key, mint a fresh identity via "New ID", export data). Runs in the trusted
/// shell context.
const HOSTED_BAR_JS: &str = include_str!("path_handlers/assets/hosted_bar.js");

/// JavaScript for the shell page's postMessage bridge.
///
/// The bridge listens for WebSocket requests from the sandboxed iframe,
/// creates real WebSocket connections with the auth token injected, and
/// forwards messages in both directions. Only allows connections to the
/// local API server itself (same origin) to prevent the contract from using the
/// bridge as an open proxy to other localhost services.
///
/// `userToken` is the durable per-user bearer secret minted by
/// `SHELL_USER_TOKEN_JS` in hosted mode; it is `undefined` in non-hosted mode
/// (the bridge is then called with a single argument) and, when present, is
/// appended to the real WebSocket URL as `?userToken=<token>` so the node can
/// scope a per-user delegate-secret namespace (P2 of #4381).
const SHELL_BRIDGE_JS: &str = include_str!("path_handlers/assets/shell_bridge.js");

/// JavaScript WebSocket shim injected into the sandboxed iframe content.
///
/// Overrides `window.WebSocket` so that `web_sys::WebSocket::new()` (which
/// compiles to `new WebSocket(url)` via wasm-bindgen, resolving from global
/// scope at call time) is intercepted and routed through postMessage to the
/// shell page's bridge.
const WEBSOCKET_SHIM_JS: &str = include_str!("path_handlers/assets/websocket_shim.js");

/// JavaScript navigation interceptor injected into sandboxed iframe HTML pages.
///
/// Intercepts clicks on same-origin in-contract `<a>` elements and asks the
/// shell to move the iframe (`type: 'navigate'`), which is what makes
/// multi-page contract websites work without `allow-top-navigation`.
///
/// It deliberately does NOT touch new-window activations — an explicit
/// non-`_self` `target`, or a ctrl/cmd/shift/middle-click. Those open natively.
/// The iframe carries `allow-popups-to-escape-sandbox`, so the popup is a
/// normal top-level document at the node's real origin: the shell loads (its
/// `frame-src 'self'` matches), `localStorage` and the hosted per-user access
/// key work (freenet-core#4645), and a cross-origin destination sees a real
/// Origin rather than `null` (freenet/river#208).
///
/// Routing new-window opens through the shell's `open_url` bridge instead is
/// what broke the click (#5106). Which mechanism did it is NOT settled: the
/// popup-blocker account (Firefox allows `window.open` only from events in
/// `dom.popup_allowed_events`, and `message` is not one) is a diagnosis from
/// the symptom that no harness reproduces, while #5107 measured that the
/// bridge's loopback refusal drops the forwarded open on a local node in every
/// engine. Both are consequences of the round-trip, and this design removes the
/// round-trip: a real gesture in the frame that received the click opens a tab
/// everywhere, whichever explanation is right. See the head comment in
/// `navigation_interceptor.js`.
///
/// The one cross-origin case still intercepted is a link with NO new-window
/// target: navigating the app frame itself to a foreign origin is refused by
/// the shell's `frame-src 'self'`, so the click would silently do nothing. It
/// is turned into `window.open(..., '_blank', 'noopener,noreferrer')` from
/// inside the click handler, where the gesture is live.
const NAVIGATION_INTERCEPTOR_JS: &str =
    include_str!("path_handlers/assets/navigation_interceptor.js");

/// JavaScript that forwards the sandboxed iframe's `document.title` to the
/// shell via the `__freenet_shell__` / `type: 'title'` postMessage
/// `SHELL_BRIDGE_JS` already handles.
///
/// The shell page's own `<title>` is hardcoded (`shell.html`) because this
/// iframe has no `allow-same-origin` and cannot touch the parent's
/// `document.title` directly. Before this script existed, the shell's title
/// only ever changed for the handful of apps that hand-rolled this exact
/// postMessage themselves (River, Atlas, Delta); every other app — including
/// a static, JS-free contract website — left the browser tab reading
/// "Freenet" forever. Injected into every sandboxed page unconditionally so
/// the tab title is correct with zero per-app opt-in.
const TITLE_SYNC_JS: &str = include_str!("path_handlers/assets/title_sync.js");

/// JavaScript that gives the sandboxed app frame a working
/// `navigator.geolocation`.
///
/// The frame has an opaque origin, which browsers refuse geolocation to before
/// any prompt, whatever the iframe's `allow=` says. The shim forwards
/// `getCurrentPosition` / `watchPosition` / `clearWatch` to the shell over
/// postMessage; the shell asks the user per app (`makeGeoBroker` in
/// `SHELL_BRIDGE_JS`) and calls the real API from the node's origin. The
/// sandbox itself is unchanged.
const GEOLOCATION_SHIM_JS: &str = include_str!("path_handlers/assets/geolocation_shim.js");

/// Strips the version + contract + key prefix from a request path and returns
/// the remaining relative asset path (e.g. `assets/app.js`, or `my image.png`).
///
/// Operates on the raw string rather than an `axum::http::Uri` so a decoded
/// filename containing URI-invalid characters (spaces, `<`, `>`, backticks)
/// survives — re-parsing such a string as a `Uri` is what produced the spurious
/// 400 behind the SUB0PT1MAL/cirro CORS report. Query/fragment stripping is
/// unnecessary here: the caller builds this path from axum's `{*path}` wildcard,
/// which already excludes the query string.
fn relative_asset_path(path_str: &str) -> Result<String, WebSocketApiError> {
    let remainder = if let Some(rem) = path_str.strip_prefix("/v1/contract/web/") {
        rem
    } else if let Some(rem) = path_str.strip_prefix("/v1/contract/") {
        rem
    } else if let Some(rem) = path_str.strip_prefix("/v2/contract/web/") {
        rem
    } else if let Some(rem) = path_str.strip_prefix("/v2/contract/") {
        rem
    } else {
        return Err(WebSocketApiError::InvalidParam {
            error_cause: format!(
                "URI path '{path_str}' does not start with /v1/contract/ or /v2/contract/"
            ),
        });
    };

    // remainder contains "{key}/{path}" or just "{key}"
    let file_path = match remainder.split_once('/') {
        Some((_key, path)) => path.to_string(),
        None => String::new(),
    };

    Ok(file_path)
}

/// Whether any component of `path` could escape a base directory when joined:
/// `..` (`ParentDir`), an absolute root (`RootDir`), or a Windows drive prefix
/// (`Prefix`, e.g. `C:foo` — a drive-relative path with NO `RootDir` component,
/// so a `ParentDir | RootDir`-only check would let it through and `Path::join`
/// could resolve it off the base drive's current directory).
///
/// Shared by BOTH web-content containment guards — `resolve_web_asset_path`
/// (non-HTML assets) and `sandbox_content_body` (HTML pages) — so they cannot
/// drift apart. do NOT weaken — this is a security boundary.
fn has_escaping_component(path: &Path) -> bool {
    use std::path::Component;
    path.components().any(|component| {
        matches!(
            component,
            Component::ParentDir | Component::RootDir | Component::Prefix(_)
        )
    })
}

/// Resolves a decoded relative asset path underneath `base` (the contract's
/// on-disk cache directory), rejecting any path that would escape it.
///
/// # Why this exists (path traversal — arbitrary local file read)
///
/// The relative path comes from axum's percent-DECODED `{*path}` wildcard, so
/// `..%2f..%2fetc%2fpasswd` arrives as `../../etc/passwd` and `%2fetc%2fpasswd`
/// as the absolute `/etc/passwd`. `Path::join` with an absolute path REPLACES
/// the base entirely, and `..` components walk out of it — so joining the raw
/// relative path and serving it read any file the node process could open. The
/// sandbox CORS header (`Access-Control-Allow-Origin: *`) is added to this
/// path's responses, which let a malicious web contract's iframe JS read the
/// escaped file cross-origin. This guard closes both.
///
/// A component-level check (`has_escaping_component`) rejects `..`, root, and
/// drive-prefix components WITHOUT requiring the target to exist, so a
/// genuinely-missing asset still falls through to a normal 404 (callers serve
/// `base.join(rel)` and 404 on a missing file). When the resolved path DOES
/// exist we additionally canonicalize and re-verify containment, catching a
/// symlink inside the cache dir (a contract's web archive is attacker-authored)
/// that points outside it.
///
/// The returned path is the CANONICAL one when the target exists, so the caller
/// opens the already-resolved path rather than re-walking the symlinks — closing
/// the check-then-open TOCTOU window exactly as the sibling `sandbox_content_body`
/// does (it opens `canonical_file`, not the user path).
///
/// do NOT remove or weaken — this is a security boundary. Keep in sync with the
/// containment guard in `sandbox_content_body`.
fn resolve_web_asset_path(base: &Path, relative: &str) -> Result<PathBuf, WebSocketApiError> {
    let rel = Path::new(relative);
    if has_escaping_component(rel) {
        return Err(WebSocketApiError::InvalidParam {
            error_cause: "Path traversal not allowed".to_string(),
        });
    }

    let joined = base.join(rel);

    // If the path resolves on disk, its canonical form must live under the
    // canonical base — this catches a symlink inside the cache dir pointing out.
    // Serve the CANONICAL path so a symlink swapped between this check and the
    // open cannot redirect the read outside the base (TOCTOU), matching the
    // canonical-open in `sandbox_content_body`. When the target does not exist
    // (canonicalize fails) there is no symlink to resolve and the lexical scan
    // already rejected `..`/root/prefix, so the plain join is contained; return
    // it and let the caller 404 on the missing file.
    match (joined.canonicalize(), base.canonicalize()) {
        (Ok(canonical_file), Ok(canonical_base)) => {
            if !canonical_file.starts_with(&canonical_base) {
                return Err(WebSocketApiError::InvalidParam {
                    error_cause: "Path traversal not allowed".to_string(),
                });
            }
            Ok(canonical_file)
        }
        _ => Ok(joined),
    }
}

/// Test hook: when set for a contract, the detached unpack signals `started`
/// and then waits for a permit on `release` before doing the blocking unpack,
/// so a test can drop the caller's future while the unpack is provably in
/// progress.
#[cfg(test)]
static UNPACK_TEST_GATES: LazyLock<DashMap<ContractInstanceId, UnpackTestGate>> =
    LazyLock::new(DashMap::new);

#[cfg(test)]
type UnpackTestGate = (Arc<tokio::sync::Notify>, Arc<tokio::sync::Semaphore>);

#[cfg(test)]
async fn unpack_test_gate(instance_id: &ContractInstanceId) {
    let gate = UNPACK_TEST_GATES.get(instance_id).map(|g| g.clone());
    if let Some((started, release)) = gate {
        started.notify_one();
        release
            .acquire()
            .await
            .expect("test gate semaphore is never closed")
            .forget();
    }
}

fn hash_state(state: &[u8]) -> u64 {
    use std::hash::Hasher;
    let mut hasher = ahash::AHasher::default();
    hasher.write_u64(WEBAPP_CACHE_FORMAT);
    hasher.write(state);
    hasher.finish()
}

/// The cache the handler tests seed and serve from: one per-process temp dir,
/// never the developer's real cache. Production builds its own from the node's
/// config, so nothing here can reach a real directory even by mistake.
#[cfg(test)]
fn test_webapp_cache() -> WebappCache {
    static TEST_CACHE: LazyLock<WebappCache> = LazyLock::new(|| {
        static ROOT: LazyLock<tempfile::TempDir> =
            LazyLock::new(|| tempfile::tempdir().expect("test webapp cache root"));
        WebappCache::with_root(ROOT.path().to_path_buf())
    });
    TEST_CACHE.clone()
}

/// [`test_webapp_cache`] with every speculative-fetch permit already taken, so
/// a cold-cache test exercises the saturated-lane fallback (`is_locally_known`)
/// instead of fetching straight away.
///
/// Shares the singleton's root — the tests that use it want the same cache
/// directory, only a different answer from the lane — and takes its own
/// `Semaphore`, so draining it cannot affect a concurrently running test.
#[cfg(test)]
fn test_webapp_cache_saturated() -> WebappCache {
    // CLOSED rather than merely empty: a closed semaphore refuses instantly,
    // where an empty one makes every caller sit out `SPECULATIVE_FETCH_WAIT`
    // first. These tests are about what happens AFTER the lane is given up on,
    // and coupling each of them to that timer buys nothing and makes them
    // fragile under paused time. The wait itself is covered by
    // `an_in_flight_fetch_holds_its_speculative_permit`, which saturates a real
    // one-permit lane.
    let lane = Semaphore::new(0);
    lane.close();
    WebappCache {
        speculative_fetches: Arc::new(lane),
        ..test_webapp_cache()
    }
}

/// Cache paths of [`test_webapp_cache`], so a test can seed an entry the
/// handlers will then find.
#[cfg(test)]
fn contract_web_path(instance_id: &ContractInstanceId) -> PathBuf {
    test_webapp_cache().entry_dir(instance_id)
}

#[cfg(test)]
fn state_hash_path(instance_id: &ContractInstanceId) -> PathBuf {
    test_webapp_cache().hash_path(instance_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #6601: an unexpected node response is described in the ERROR log and
    /// in the client-visible `error_cause`. Neither may carry the state.
    #[test]
    fn unexpected_node_response_description_has_no_state() {
        use freenet_stdlib::client_api::{ContractResponse, HostResponse};
        use freenet_stdlib::prelude::{
            CodeHash, ContractInstanceId, ContractKey, State, UpdateData,
        };

        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([7u8; 32]),
            CodeHash::new([0u8; 32]),
        );
        // `UpdateData` derives `Debug`, which prints every byte, so this is
        // the response the old `{other:?}` turned into a multi-megabyte line.
        let response = HostResponse::ContractResponse(ContractResponse::UpdateNotification {
            key,
            update: UpdateData::State(State::from(vec![0xCDu8; 1_000_000])),
        });
        let described = describe_host_callback_result(&Some(HostCallbackResult::Result {
            id: crate::client_events::ClientId::next(),
            result: Ok(response),
            delegate_origin: None,
        }));
        assert!(
            described.len() < 300,
            "description is {} bytes: state leaked",
            described.len()
        );
        assert!(
            described.contains(&key.to_string()),
            "description should still name the contract: {described}"
        );
    }

    /// Builds a pair (sender, receiver) suitable for capturing what
    /// `ensure_contract_cached` emits on the client-connection channel.
    fn request_channel() -> (
        HttpClientApiRequest,
        tokio::sync::mpsc::Receiver<ClientConnection>,
    ) {
        let (tx, rx) = tokio::sync::mpsc::channel::<ClientConnection>(4);
        (HttpClientApiRequest::from_sender(tx), rx)
    }

    /// Clears any webapp cache state for `instance_id` on disk.
    /// `contract_web_path` and `state_hash_path` resolve to the one per-process
    /// temp root of [`test_webapp_cache`], shared by every test in this module,
    /// so tests that exercise the cache must use unique keys AND scrub any stale
    /// filesystem residue from a prior run before asserting on behaviour.
    ///
    /// Also drops the in-memory `CONTRACT_CACHE_REFRESH` timer (process-global,
    /// like the on-disk cache) so a stale timer from a prior run doesn't flip a
    /// cold-cache assertion into a warm/fresh one.
    async fn clear_cache(instance_id: &ContractInstanceId) {
        tokio::fs::remove_file(state_hash_path(instance_id))
            .await
            .ok();
        tokio::fs::remove_dir_all(contract_web_path(instance_id))
            .await
            .ok();
        CONTRACT_CACHE_REFRESH.remove(instance_id);
        CONTRACT_REFRESH_LOCKS.remove(instance_id);
        test_webapp_cache().clear_negative_unpack(instance_id);
    }

    // =========================================================================
    // Webapp cache size bound (LRU eviction)
    //
    // These exercise `enforce_webapp_cache_budget` against a `TempDir` root
    // rather than the node's real configured root, so they neither depend on nor
    // disturb residue in the developer's XDG cache. The in-memory
    // side-tables (`WEBAPP_CACHE_ACCESS`, `CONTRACT_CACHE_LOCKS`,
    // `CONTRACT_CACHE_REFRESH`) ARE process-global, so every test uses its own
    // instance ids and `seed_cache_entry` scrubs them first.
    // =========================================================================

    /// Size of the `{key}.hash` sentinel `seed_cache_entry` writes; entry sizes
    /// the sweep sees are payload + per-entry charge + this.
    const SENTINEL_BYTES: u64 = 8;

    /// A cache over `root` with an explicit budget and its own sweep state.
    ///
    /// Every cache test builds one of these. Nothing here may reach the default
    /// cache with the production budget: the sweep DELETES, so a test that swept
    /// `crate::config::default_webapp_cache_dir()` would evict the developer's
    /// real cache and, on a machine running a node as the same user, entries
    /// that node is serving. Constructed field-by-field rather than through
    /// `with_root` so a test budget can be set; `with_root`'s own behaviour is
    /// covered by `with_root_creates_the_cache_directory_it_will_sweep`.
    fn cache(root: &Path, max_bytes: u64) -> WebappCache {
        WebappCache {
            root: root.to_path_buf(),
            max_bytes,
            sweep: Arc::new(parking_lot::Mutex::new(SweepState::default())),
            speculative_fetches: Arc::new(Semaphore::new(SPECULATIVE_FETCH_LIMIT)),
            unpacks: Arc::new(Semaphore::new(MAX_CONCURRENT_UNPACKS)),
            inflight_fetches: InflightFetches::default(),
            node_key: Arc::default(),
            negative_unpack_cache: Arc::new(
                parking_lot::Mutex::new(UnpackNegativeCache::default()),
            ),
        }
    }

    /// Distinct instance id per (test, slot) pair, so process-global state from
    /// a sibling test can never protect or evict this test's entries.
    fn cache_id(test: u8, slot: u8) -> ContractInstanceId {
        let mut bytes = [0u8; 32];
        bytes[0] = 0xc0;
        bytes[1] = test;
        bytes[2] = slot;
        ContractInstanceId::new(bytes)
    }

    /// Materialize one cache entry of `payload` bytes under `root` whose
    /// last-used marker sits `age` in the past. Returns its total size as the
    /// sweep will account it.
    fn seed_cache_entry(
        root: &Path,
        instance_id: &ContractInstanceId,
        payload: usize,
        age: Duration,
    ) -> u64 {
        WEBAPP_CACHE_ACCESS.remove(instance_id);
        CONTRACT_CACHE_REFRESH.remove(instance_id);
        let encoded = instance_id.encode();
        let dir = root.join(&encoded);
        std::fs::create_dir_all(&dir).expect("create entry dir");
        std::fs::write(dir.join("index.html"), vec![b'x'; payload]).expect("write payload");
        let hash_path = root.join(format!("{encoded}.hash"));
        std::fs::write(&hash_path, 0u64.to_be_bytes()).expect("write sentinel");
        set_marker_age(&hash_path, age);
        // `dir_size` charges the one file its entry allowance on top of its bytes.
        payload as u64 + super::super::app_packaging::TAR_ENTRY_OVERHEAD_BYTES + SENTINEL_BYTES
    }

    /// `dir_size` charges every file and folder a fixed allowance on top of
    /// its bytes, matching how the unpack limits are derived (#6551).
    #[test]
    fn dir_size_charges_a_fixed_allowance_per_entry() {
        use super::super::app_packaging::TAR_ENTRY_OVERHEAD_BYTES as CHARGE;
        let root = tempfile::tempdir().unwrap();
        assert_eq!(dir_size(root.path()), 0, "the measured dir itself is free");

        std::fs::create_dir(root.path().join("sub")).unwrap();
        for i in 0..10 {
            std::fs::write(root.path().join(format!("sub/e{i}")), b"").unwrap();
        }
        std::fs::write(root.path().join("page.html"), vec![b'x'; 100]).unwrap();
        assert_eq!(dir_size(root.path()), 12 * CHARGE + 100);
    }

    #[allow(
        deprecated,
        reason = "filetime deprecates set_file_mtime on rustc >= 1.99 in favour of std::fs::set_times, which needs rustc 1.99; our rust-version is 1.95"
    )]
    fn set_marker_age(path: &Path, age: Duration) {
        let when = SystemTime::now() - age;
        filetime::set_file_mtime(path, filetime::FileTime::from_system_time(when))
            .expect("set marker mtime");
    }

    fn dir_present(root: &Path, instance_id: &ContractInstanceId) -> bool {
        root.join(instance_id.encode()).exists()
    }

    /// A contract plus a state carrying a REAL packed web archive, so
    /// `unpack_if_stale` performs a genuine extraction instead of taking its
    /// matching-hash early return. `seed` distinguishes contract keys.
    fn webapp_contract_and_state(seed: &[u8]) -> (ContractContainer, WrappedState) {
        let mut archive = tar::Builder::new(std::io::Cursor::new(Vec::new()));
        let body: &[u8] = b"<html><body>hello</body></html>";
        let mut header = tar::Header::new_gnu();
        header.set_size(body.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        archive
            .append_data(&mut header, "index.html", body)
            .expect("append to archive");
        let packed = WebApp::from_data(Vec::new(), archive)
            .expect("build web app")
            .pack()
            .expect("pack web app");
        let contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            Arc::new(ContractCode::from(seed.to_vec())),
            Parameters::from(vec![0]),
        )));
        (contract, WrappedState::new(packed))
    }

    fn sentinel_present(root: &Path, instance_id: &ContractInstanceId) -> bool {
        root.join(format!("{}.hash", instance_id.encode())).exists()
    }

    /// `with_root` materializes the directory it is going to sweep, including
    /// missing parents.
    ///
    /// The point is the startup log next to it: nothing else in the node names
    /// the directory this code DELETES from, so the one moment the cache takes
    /// ownership of a path is the moment to say which path it is. Creating it
    /// here is what makes that log a statement of fact rather than of intent,
    /// and it is what turns "the root is a file" or "the root is not writable"
    /// into a startup warning instead of a cache that silently never populates.
    #[test]
    fn with_root_creates_the_cache_directory_it_will_sweep() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let root = tmp.path().join("nested").join("webapp_cache");
        assert!(
            !root.exists(),
            "premise: the root must be missing, or creating it proves nothing"
        );

        let cache = WebappCache::with_root(root.clone());

        assert!(
            root.is_dir(),
            "with_root must create the directory (and its parents) it will \
             unpack into and sweep"
        );
        assert_eq!(
            cache.root(),
            root.as_path(),
            "and must still be rooted exactly where it was told"
        );
    }

    /// A root that already exists as a FILE must not panic the server at
    /// startup.
    ///
    /// This is one of the two shapes the eager `create_dir_all` exists to
    /// surface (the other is an unwritable path). Both are operator
    /// misconfigurations, and both leave the webapp cache non-functional, but
    /// neither is fatal to the node: everything except web-contract serving is
    /// unaffected, so the correct response is a warning naming the path, not a
    /// refusal to start. A future `.expect()` here would take a node down over
    /// a stray file.
    #[test]
    fn with_root_tolerates_a_root_that_is_not_a_directory() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let root = tmp.path().join("webapp_cache");
        std::fs::write(&root, b"not a directory").expect("seed a file at the root path");

        let cache = WebappCache::with_root(root.clone());

        assert_eq!(
            cache.root(),
            root.as_path(),
            "construction must succeed and keep the configured root"
        );
        assert!(
            root.is_file(),
            "and must not have replaced the operator's file with a directory"
        );
    }

    /// Boundary: a cache whose total is exactly the budget is left untouched.
    #[tokio::test]
    async fn webapp_cache_sweep_is_noop_at_or_under_budget() {
        let root = tempfile::tempdir().expect("tempdir");
        let (old, new) = (cache_id(1, 0), cache_id(1, 1));
        let old_size = seed_cache_entry(root.path(), &old, 4096, Duration::from_secs(86_400));
        let new_size = seed_cache_entry(root.path(), &new, 4096, Duration::from_secs(60));

        let sweep =
            enforce_webapp_cache_budget(&cache(root.path(), old_size + new_size), None).await;

        assert_eq!(sweep.total_before, old_size + new_size);
        assert!(
            sweep.evicted.is_empty(),
            "a cache exactly at budget must not evict: {sweep:?}"
        );
        assert!(dir_present(root.path(), &old) && dir_present(root.path(), &new));
    }

    /// The core property: victims are chosen oldest-USE-first, and the sweep
    /// stops as soon as the cache fits.
    #[tokio::test]
    async fn webapp_cache_sweep_evicts_least_recently_used_first() {
        let root = tempfile::tempdir().expect("tempdir");
        let ids: Vec<_> = (0..4).map(|slot| cache_id(2, slot)).collect();
        // Oldest first: 4 days, 3 days, 2 days, 1 hour.
        let ages = [
            Duration::from_secs(4 * 86_400),
            Duration::from_secs(3 * 86_400),
            Duration::from_secs(2 * 86_400),
            Duration::from_secs(3_600),
        ];
        let mut size = 0;
        for (id, age) in ids.iter().zip(ages) {
            size = seed_cache_entry(root.path(), id, 4096, age);
        }

        // Budget fits exactly two entries, so the two coldest must go.
        let sweep = enforce_webapp_cache_budget(&cache(root.path(), size * 2), None).await;

        assert_eq!(sweep.evicted, vec![ids[0], ids[1]], "sweep: {sweep:?}");
        assert_eq!(sweep.bytes_freed, size * 2);
        assert!(!dir_present(root.path(), &ids[0]));
        assert!(!dir_present(root.path(), &ids[1]));
        assert!(dir_present(root.path(), &ids[2]));
        assert!(dir_present(root.path(), &ids[3]));
    }

    #[tokio::test]
    async fn webapp_cache_sweep_prunes_evicted_contract_cache_locks() {
        let root = tempfile::tempdir().expect("tempdir");
        let victim = cache_id(191, 0);
        let waiter_victim = cache_id(191, 2);
        let keeper = cache_id(191, 1);

        let _victim_size =
            seed_cache_entry(root.path(), &victim, 4096, Duration::from_secs(86_400));
        let _waiter_size = seed_cache_entry(
            root.path(),
            &waiter_victim,
            4096,
            Duration::from_secs(43_200),
        );
        let keeper_size = seed_cache_entry(root.path(), &keeper, 4096, Duration::from_secs(60));

        // Populate CONTRACT_CACHE_LOCKS for all three contracts as unpack_if_stale does.
        drop(acquire_cache_lock(&victim).await);
        drop(acquire_cache_lock(&waiter_victim).await);
        drop(acquire_cache_lock(&keeper).await);
        // Simulate an in-flight waiter holding an Arc clone of waiter_victim's mutex
        // (unlocked, so try_acquire_cache_lock succeeds, while strong_count == 2).
        let held_waiter_arc = CONTRACT_CACHE_LOCKS
            .get(&waiter_victim)
            .expect("waiter_victim lock present")
            .value()
            .clone();

        let sweep = enforce_webapp_cache_budget(&cache(root.path(), keeper_size), None).await;
        assert_eq!(sweep.evicted, vec![victim, waiter_victim]);
        assert!(
            !CONTRACT_CACHE_LOCKS.contains_key(&victim),
            "evicted webapp must be removed from CONTRACT_CACHE_LOCKS when idle"
        );
        let retained_waiter_arc = CONTRACT_CACHE_LOCKS
            .get(&waiter_victim)
            .expect("lock with an active Arc clone must stay in CONTRACT_CACHE_LOCKS")
            .value()
            .clone();
        assert!(
            Arc::ptr_eq(&held_waiter_arc, &retained_waiter_arc),
            "retained lock must be the exact same Mutex instance held by the waiter"
        );
        assert!(
            CONTRACT_CACHE_LOCKS.contains_key(&keeper),
            "non-evicted webapp lock must remain intact"
        );
        // Clean up global static entries used by this test.
        drop(retained_waiter_arc);
        drop(held_waiter_arc);
        CONTRACT_CACHE_LOCKS.remove(&waiter_victim);
        CONTRACT_CACHE_LOCKS.remove(&keeper);
    }

    #[tokio::test]
    async fn unpack_if_stale_prunes_cache_lock_on_failed_unpack_and_negative_cache() {
        let root = tempfile::tempdir().expect("tempdir");
        let cache = WebappCache::with_root(root.path().to_path_buf());
        let (contract, bad_state) = oversized_archive_contract_and_state(&[0x5B; 16]);
        let instance_id = *contract.key().id();

        let first_err = unpack_if_stale(&contract, bad_state.as_ref(), &cache)
            .await
            .expect_err("oversized archive must fail");
        assert!(matches!(first_err, WebSocketApiError::InvalidParam { .. }));
        assert!(
            !CONTRACT_CACHE_LOCKS.contains_key(&instance_id),
            "failed unpack must not leave an idle entry in CONTRACT_CACHE_LOCKS"
        );

        // Second request hits the negative cache and must also leave no idle lock entry.
        let second_err = unpack_if_stale(&contract, bad_state.as_ref(), &cache)
            .await
            .expect_err("negatively cached archive must still fail");
        assert!(matches!(second_err, WebSocketApiError::InvalidParam { .. }));
        assert!(
            !CONTRACT_CACHE_LOCKS.contains_key(&instance_id),
            "negative-cache hit must not leave an idle entry in CONTRACT_CACHE_LOCKS"
        );
    }

    /// A legacy cache entry containing `0o500`/`0o000` subdirectories (from an
    /// older build before archive permissions were normalized) must still be
    /// evictable by the LRU sweep and replaceable by `unpack_if_stale`.
    #[cfg(unix)]
    #[tokio::test]
    async fn webapp_cache_eviction_and_reunpack_succeed_on_legacy_read_only_dirs() {
        use std::os::unix::fs::PermissionsExt;

        let root = tempfile::tempdir().expect("tempdir");
        let victim = cache_id(99, 0);
        let keeper = cache_id(99, 1);

        let victim_size = seed_cache_entry(root.path(), &victim, 4096, Duration::from_secs(86_400));
        let keeper_size = seed_cache_entry(root.path(), &keeper, 4096, Duration::from_secs(60));

        // Lock a subdirectory inside `victim` as 0o500 (readable so dir_size
        // counts it, non-writable so plain remove_dir_all fails with EACCES).
        let locked_dir = root.path().join(victim.encode()).join("locked");
        std::fs::create_dir_all(&locked_dir).expect("create locked dir");
        std::fs::write(locked_dir.join("blob.bin"), vec![0x5Au8; 4096]).expect("write blob");
        std::fs::set_permissions(&locked_dir, std::fs::Permissions::from_mode(0o500))
            .expect("chmod 0o500");

        let sweep = enforce_webapp_cache_budget(&cache(root.path(), keeper_size), None).await;
        assert_eq!(
            sweep.evicted,
            vec![victim],
            "LRU sweep must evict legacy read-only entry: {sweep:?}"
        );
        assert!(
            sweep.bytes_freed >= victim_size + 4096,
            "evicted bytes must include locked subdir payload: {sweep:?}"
        );
        assert!(
            !dir_present(root.path(), &victim),
            "legacy read-only cache dir must be removed"
        );
        assert!(dir_present(root.path(), &keeper));

        // Now verify `unpack_if_stale` can replace a legacy read-only directory.
        // Include a file inside `ro_sub/` and assert `old.txt` is gone so that
        // reverting pre-unpack cleanup cannot pass vacuously.
        let mut archive = tar::Builder::new(std::io::Cursor::new(Vec::new()));
        let mut header = tar::Header::new_gnu();
        header.set_size(11);
        header.set_mode(0o644);
        archive
            .append_data(&mut header, "index.html", &b"hello world"[..])
            .unwrap();
        let mut sub_header = tar::Header::new_gnu();
        sub_header.set_size(9);
        sub_header.set_mode(0o644);
        archive
            .append_data(&mut sub_header, "ro_sub/fresh.txt", &b"fresh new"[..])
            .unwrap();
        let packed = WebApp::from_data(Vec::new(), archive)
            .unwrap()
            .pack()
            .unwrap();
        let (contract, _) = oversized_archive_contract_and_state(b"legacy-reunpack");
        let stale_dir = root.path().join(contract.id().encode()).join("ro_sub");
        let stale_file = stale_dir.join("old.txt");
        std::fs::create_dir_all(&stale_dir).expect("create stale ro_sub");
        std::fs::write(&stale_file, b"old").expect("write old.txt");
        std::fs::set_permissions(&stale_dir, std::fs::Permissions::from_mode(0o000))
            .expect("chmod 0o000");

        let webapp_cache = cache(root.path(), 1024 * 1024);
        unpack_if_stale(&contract, &packed, &webapp_cache)
            .await
            .expect("unpack_if_stale must replace legacy 0o000 cache directory");
        assert!(
            !stale_file.exists(),
            "stale file inside legacy 0o000 directory must be removed before re-unpack"
        );
        assert_eq!(
            std::fs::read_to_string(root.path().join(contract.id().encode()).join("index.html"))
                .unwrap(),
            "hello world"
        );
        assert_eq!(
            std::fs::read_to_string(stale_dir.join("fresh.txt")).unwrap(),
            "fresh new"
        );
    }

    /// Eviction must be least-recently-USED, not least-recently-created:
    /// refreshing the on-disk marker for the oldest-created entry has to move it
    /// to the front of the keep set. This is the end-to-end proof that
    /// `persist_cache_access_marker` feeds the ranking `scan_webapp_cache` reads.
    #[tokio::test]
    async fn webapp_cache_access_marker_makes_an_old_entry_most_recently_used() {
        let root = tempfile::tempdir().expect("tempdir");
        let (oldest, middle, newest) = (cache_id(3, 0), cache_id(3, 1), cache_id(3, 2));
        let size = seed_cache_entry(root.path(), &oldest, 4096, Duration::from_secs(30 * 86_400));
        seed_cache_entry(root.path(), &middle, 4096, Duration::from_secs(86_400));
        seed_cache_entry(root.path(), &newest, 4096, Duration::from_secs(3_600));

        // The oldest-created entry is the one being used right now.
        persist_cache_access_marker(root.path().join(format!("{}.hash", oldest.encode()))).await;

        let sweep = enforce_webapp_cache_budget(&cache(root.path(), size), None).await;

        assert_eq!(
            sweep.evicted,
            vec![middle, newest],
            "the touched entry must survive as most-recently-used: {sweep:?}"
        );
        assert!(dir_present(root.path(), &oldest));
    }

    /// The entry whose request triggered the sweep is never its own victim,
    /// even when it is the coldest thing on disk.
    #[tokio::test]
    async fn webapp_cache_sweep_never_evicts_the_entry_in_use() {
        let root = tempfile::tempdir().expect("tempdir");
        let (in_use, other) = (cache_id(4, 0), cache_id(4, 1));
        let size = seed_cache_entry(root.path(), &in_use, 4096, Duration::from_secs(30 * 86_400));
        seed_cache_entry(root.path(), &other, 4096, Duration::from_secs(3_600));

        let sweep = enforce_webapp_cache_budget(&cache(root.path(), size), Some(in_use)).await;

        assert_eq!(sweep.evicted, vec![other], "sweep: {sweep:?}");
        assert!(dir_present(root.path(), &in_use));
        assert!(!dir_present(root.path(), &other));
    }

    /// An entry a request touched moments ago is protected even though the
    /// request holds no lock — this is the in-flight guard for the serve paths,
    /// which read the unpacked files without taking `CONTRACT_CACHE_LOCKS`.
    #[tokio::test]
    async fn webapp_cache_sweep_skips_recently_accessed_entry() {
        let root = tempfile::tempdir().expect("tempdir");
        let (serving, other) = (cache_id(5, 0), cache_id(5, 1));
        let size = seed_cache_entry(
            root.path(),
            &serving,
            4096,
            Duration::from_secs(30 * 86_400),
        );
        seed_cache_entry(root.path(), &other, 4096, Duration::from_secs(3_600));

        record_cache_access(serving);
        let sweep = enforce_webapp_cache_budget(&cache(root.path(), size), None).await;

        assert_eq!(sweep.evicted, vec![other], "sweep: {sweep:?}");
        assert!(dir_present(root.path(), &serving));
    }

    /// The in-flight exemption is time-bounded (AGENTS.md: GC exemptions must
    /// expire). Once `WEBAPP_CACHE_EVICTION_MIN_IDLE` has passed, the same entry
    /// is evictable again — otherwise a single visit would pin a webapp forever.
    #[tokio::test(start_paused = true)]
    async fn webapp_cache_sweep_access_exemption_expires() {
        let root = tempfile::tempdir().expect("tempdir");
        let (served, other) = (cache_id(6, 0), cache_id(6, 1));
        let size = seed_cache_entry(root.path(), &served, 4096, Duration::from_secs(30 * 86_400));
        seed_cache_entry(root.path(), &other, 4096, Duration::from_secs(3_600));

        // Pin the window itself, not just that *some* window elapses: the
        // advance below is expressed in terms of the constant, so without this
        // the test would keep passing if the exemption were widened to
        // effectively-permanent. It must outlast the longest wait in
        // `ensure_contract_cached` and stay far short of a browsing session.
        assert!(
            WEBAPP_CACHE_EVICTION_MIN_IDLE > SHARED_FETCH_MAX_WAIT
                && WEBAPP_CACHE_EVICTION_MIN_IDLE < Duration::from_secs(3_600),
            "in-flight exemption is not a sane finite window: {WEBAPP_CACHE_EVICTION_MIN_IDLE:?}"
        );

        record_cache_access(served);
        let protected = enforce_webapp_cache_budget(&cache(root.path(), size), None).await;
        assert_eq!(protected.evicted, vec![other], "sweep: {protected:?}");

        tokio::time::advance(WEBAPP_CACHE_EVICTION_MIN_IDLE + Duration::from_secs(1)).await;
        let expired = enforce_webapp_cache_budget(&cache(root.path(), 0), None).await;

        assert_eq!(expired.evicted, vec![served], "sweep: {expired:?}");
        assert!(!dir_present(root.path(), &served));
    }

    /// An eviction must never race a re-extraction: while `unpack_if_stale`
    /// holds a contract's cache lock, the sweep leaves that entry alone and
    /// takes the next-coldest victim instead.
    #[tokio::test]
    async fn webapp_cache_sweep_skips_entry_with_unpack_in_flight() {
        let root = tempfile::tempdir().expect("tempdir");
        let (unpacking, other) = (cache_id(7, 0), cache_id(7, 1));
        let size = seed_cache_entry(
            root.path(),
            &unpacking,
            4096,
            Duration::from_secs(30 * 86_400),
        );
        seed_cache_entry(root.path(), &other, 4096, Duration::from_secs(3_600));

        let guard = acquire_cache_lock(&unpacking).await;
        let sweep = enforce_webapp_cache_budget(&cache(root.path(), size), None).await;
        drop(guard);

        assert_eq!(sweep.evicted, vec![other], "sweep: {sweep:?}");
        assert!(dir_present(root.path(), &unpacking));
    }

    /// Evicting must remove the `{key}.hash` sentinel as well as the tree. A
    /// leftover sentinel reads as a WARM cache over an empty directory, which
    /// would 404 every request until the contract's state happened to change.
    #[tokio::test]
    async fn webapp_cache_sweep_removes_sentinel_with_directory() {
        let root = tempfile::tempdir().expect("tempdir");
        let evicted = cache_id(8, 0);
        seed_cache_entry(
            root.path(),
            &evicted,
            4096,
            Duration::from_secs(30 * 86_400),
        );

        let sweep = enforce_webapp_cache_budget(&cache(root.path(), 0), None).await;

        assert_eq!(sweep.evicted, vec![evicted], "sweep: {sweep:?}");
        assert!(!dir_present(root.path(), &evicted));
        assert!(
            !sentinel_present(root.path(), &evicted),
            "sentinel left behind would make the empty cache read as warm"
        );
    }

    /// `refresh_cache_if_due` short-circuits on a fresh `CONTRACT_CACHE_REFRESH`
    /// timer alone, so an evicted contract that kept its timer would serve 404s
    /// from the emptied directory for the rest of the TTL window.
    #[tokio::test]
    async fn webapp_cache_sweep_clears_refresh_timer_for_evicted_entry() {
        let root = tempfile::tempdir().expect("tempdir");
        let evicted = cache_id(9, 0);
        seed_cache_entry(
            root.path(),
            &evicted,
            4096,
            Duration::from_secs(30 * 86_400),
        );
        CONTRACT_CACHE_REFRESH.insert(evicted, Instant::now());

        let sweep = enforce_webapp_cache_budget(&cache(root.path(), 0), None).await;

        assert_eq!(sweep.evicted, vec![evicted], "sweep: {sweep:?}");
        assert!(
            !CONTRACT_CACHE_REFRESH.contains_key(&evicted),
            "an evicted contract must not keep a fresh reconcile timer"
        );
        assert!(
            !WEBAPP_CACHE_ACCESS.contains_key(&evicted),
            "an evicted contract must not keep an access record"
        );
    }

    /// Resilience: one entry that cannot be removed must not abort the sweep.
    /// The failure is injected by replacing a sentinel with a directory, so
    /// `remove_file` fails deterministically (EISDIR) for any user on any
    /// platform — no permission tricks that root would bypass.
    ///
    /// The unremovable entry is also left INTACT rather than half-deleted: the
    /// alternative (drop the tree, keep the sentinel) is the warm-but-empty
    /// shape that 404s.
    #[tokio::test]
    async fn webapp_cache_sweep_continues_after_entry_removal_failure() {
        let root = tempfile::tempdir().expect("tempdir");
        let (broken, other) = (cache_id(10, 0), cache_id(10, 1));
        let size = seed_cache_entry(root.path(), &broken, 4096, Duration::from_secs(30 * 86_400));
        seed_cache_entry(root.path(), &other, 4096, Duration::from_secs(3_600));

        // Replace the sentinel with a directory of the same name.
        let sentinel = root.path().join(format!("{}.hash", broken.encode()));
        std::fs::remove_file(&sentinel).expect("remove sentinel");
        std::fs::create_dir(&sentinel).expect("sentinel as dir");
        // Sentinel gone as a file, so the entry ranks on its directory mtime.
        set_marker_age(
            &root.path().join(broken.encode()),
            Duration::from_secs(30 * 86_400),
        );

        let sweep = enforce_webapp_cache_budget(&cache(root.path(), size), None).await;

        assert_eq!(
            sweep.evicted,
            vec![other],
            "a failed removal must not abort the sweep: {sweep:?}"
        );
        assert!(
            dir_present(root.path(), &broken),
            "an entry whose sentinel cannot be removed must be left intact"
        );
        assert!(!dir_present(root.path(), &other));
    }

    /// The sweep owns only `<base58>` / `<base58>.hash` pairs: anything else in
    /// the cache root is neither counted nor deleted.
    #[tokio::test]
    async fn webapp_cache_sweep_ignores_unrecognized_paths() {
        let root = tempfile::tempdir().expect("tempdir");
        let known = cache_id(11, 0);
        let size = seed_cache_entry(root.path(), &known, 4096, Duration::from_secs(30 * 86_400));
        std::fs::write(root.path().join("README.txt"), vec![b'z'; 8192]).expect("write stray file");
        let stray_dir = root.path().join("not a contract key");
        std::fs::create_dir(&stray_dir).expect("stray dir");
        std::fs::write(stray_dir.join("payload.bin"), vec![b'z'; 8192]).expect("stray payload");

        let sweep = enforce_webapp_cache_budget(&cache(root.path(), 0), None).await;

        assert_eq!(
            sweep.total_before, size,
            "unrecognized paths must not be accounted: {sweep:?}"
        );
        assert_eq!(sweep.evicted, vec![known], "sweep: {sweep:?}");
        assert!(root.path().join("README.txt").exists());
        assert!(stray_dir.join("payload.bin").exists());
    }

    /// Scale edge case: when every entry is protected the sweep leaves the cache
    /// over budget rather than deleting something in use, and returns normally
    /// (the next sweep retries).
    #[tokio::test]
    async fn webapp_cache_sweep_stays_over_budget_when_all_entries_protected() {
        let root = tempfile::tempdir().expect("tempdir");
        let (first, second) = (cache_id(12, 0), cache_id(12, 1));
        seed_cache_entry(root.path(), &first, 4096, Duration::from_secs(30 * 86_400));
        seed_cache_entry(root.path(), &second, 4096, Duration::from_secs(30 * 86_400));
        record_cache_access(first);
        record_cache_access(second);

        let sweep = enforce_webapp_cache_budget(&cache(root.path(), 0), None).await;

        assert!(sweep.evicted.is_empty(), "sweep: {sweep:?}");
        assert_eq!(sweep.bytes_freed, 0);
        assert!(dir_present(root.path(), &first) && dir_present(root.path(), &second));
    }

    /// A missing cache root must read as "no entries", not blow up. Asserted on
    /// the scan directly: a panic inside the sweep's `spawn_blocking` would be
    /// caught by the `JoinError` arm and reported as an empty sweep, so the
    /// sweep-level assertion below cannot tell graceful handling from a
    /// swallowed panic.
    #[test]
    fn webapp_cache_scan_of_missing_root_is_empty_not_a_panic() {
        let root = tempfile::tempdir().expect("tempdir");
        assert!(scan_webapp_cache(&root.path().join("does-not-exist")).is_empty());
    }

    /// An empty cache root must not panic or report anything to evict.
    #[tokio::test]
    async fn webapp_cache_sweep_handles_empty_and_missing_root() {
        let root = tempfile::tempdir().expect("tempdir");
        let empty = enforce_webapp_cache_budget(&cache(root.path(), 0), None).await;
        assert_eq!(empty.total_before, 0);
        assert!(empty.evicted.is_empty());

        let missing =
            enforce_webapp_cache_budget(&cache(&root.path().join("does-not-exist"), 0), None).await;
        assert_eq!(missing.total_before, 0);
        assert!(missing.evicted.is_empty());
    }

    /// The on-disk marker refresh is throttled: the first access of a window
    /// persists, subsequent ones don't, and a new window persists again. Without
    /// the throttle every subresource of every page load would pay an
    /// `utimensat`.
    #[tokio::test(start_paused = true)]
    async fn webapp_cache_access_marker_refresh_is_throttled() {
        let id = cache_id(13, 0);
        WEBAPP_CACHE_ACCESS.remove(&id);

        assert!(
            record_cache_access(id),
            "first access of an entry must persist the marker"
        );
        assert!(
            !record_cache_access(id),
            "a second access in the same window must not re-touch the marker"
        );

        tokio::time::advance(WEBAPP_CACHE_ACCESS_TOUCH_INTERVAL - Duration::from_secs(1)).await;
        assert!(!record_cache_access(id), "still inside the throttle window");

        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(
            record_cache_access(id),
            "a new window must persist the marker again"
        );
    }

    /// The marker refresh must actually move the sentinel's mtime forward (this
    /// is what makes the ranking survive a restart), and must not disturb its
    /// contents — those are the state hash `unpack_if_stale` compares against.
    #[tokio::test]
    async fn webapp_cache_access_marker_updates_mtime_without_touching_contents() {
        let root = tempfile::tempdir().expect("tempdir");
        let id = cache_id(14, 0);
        seed_cache_entry(root.path(), &id, 1024, Duration::from_secs(30 * 86_400));
        let sentinel = root.path().join(format!("{}.hash", id.encode()));
        let before = std::fs::metadata(&sentinel)
            .and_then(|meta| meta.modified())
            .expect("sentinel mtime");

        persist_cache_access_marker(sentinel.clone()).await;

        let after = std::fs::metadata(&sentinel)
            .and_then(|meta| meta.modified())
            .expect("sentinel mtime");
        assert!(after > before, "marker refresh must move the mtime forward");
        assert_eq!(
            std::fs::read(&sentinel).expect("sentinel contents"),
            0u64.to_be_bytes(),
            "the state hash must survive a marker refresh"
        );
    }

    /// A marker refresh against a cold cache (no sentinel yet) is a no-op, not
    /// an error that could fail a user's request.
    #[tokio::test]
    async fn webapp_cache_access_marker_tolerates_missing_sentinel() {
        let root = tempfile::tempdir().expect("tempdir");
        persist_cache_access_marker(root.path().join("absent.hash")).await;
    }

    /// `from_base58` is not a strict filter — stdlib zero-pads a short decode
    /// instead of rejecting it, so ordinary directory names made of base58
    /// characters (`tmp`, `data`, `assets`) parse into well-formed but WRONG
    /// ids. Without the round-trip check the sweep would charge those bytes to
    /// a phantom entry, "evict" a path that does not exist, and count bytes it
    /// never freed — reporting success while staying over budget.
    #[tokio::test]
    async fn webapp_cache_sweep_ignores_names_that_zero_pad_into_valid_ids() {
        // Guard the premise: if stdlib ever made `from_base58` strict, this
        // test would silently stop covering anything.
        let padded =
            ContractInstanceId::from_base58("tmp").expect("stdlib zero-pads short decodes");
        assert_ne!(
            padded.encode(),
            "tmp",
            "premise: a short base58 name must decode to a DIFFERENT id"
        );

        let root = tempfile::tempdir().expect("tempdir");
        let known = cache_id(15, 0);
        let size = seed_cache_entry(root.path(), &known, 4096, Duration::from_secs(30 * 86_400));
        for stray in ["tmp", "data", "assets"] {
            let dir = root.path().join(stray);
            std::fs::create_dir(&dir).expect("stray dir");
            std::fs::write(dir.join("payload.bin"), vec![b'z'; 8192]).expect("stray payload");
        }

        let sweep = enforce_webapp_cache_budget(&cache(root.path(), 0), None).await;

        assert_eq!(
            sweep.total_before, size,
            "base58-parseable non-entries must not be accounted: {sweep:?}"
        );
        assert_eq!(sweep.evicted, vec![known], "sweep: {sweep:?}");
        assert_eq!(
            sweep.bytes_freed, size,
            "bytes_freed must only count entries actually deleted: {sweep:?}"
        );
        for stray in ["tmp", "data", "assets"] {
            assert!(root.path().join(stray).join("payload.bin").exists());
        }
    }

    /// Concurrent sweeps must not each evict a full deficit's worth. Each takes
    /// its own `live` snapshot, so without the in-progress gate N simultaneous
    /// unpacks drive the cache well below budget and over-report `bytes_freed`.
    #[tokio::test]
    async fn webapp_cache_concurrent_sweeps_do_not_over_evict() {
        let root = tempfile::tempdir().expect("tempdir");
        let ids: Vec<_> = (0..6).map(|slot| cache_id(16, slot)).collect();
        let mut size = 0;
        for (offset, id) in ids.iter().enumerate() {
            size = seed_cache_entry(
                root.path(),
                id,
                4096,
                Duration::from_secs((30 - offset as u64) * 86_400),
            );
        }
        // Budget for 4 of the 6 entries, so a single correct sweep evicts 2.
        let shared = cache(root.path(), size * 4);
        let in_use = ids[5];

        let mut sweeps = Vec::new();
        for _ in 0..4 {
            let shared = shared.clone();
            sweeps.push(tokio::spawn(async move {
                maybe_enforce_webapp_cache_budget(&shared, in_use, SweepTrigger::Unpack).await;
            }));
        }
        for sweep in sweeps {
            sweep.await.expect("sweep task must not panic");
        }

        let survivors = ids.iter().filter(|id| dir_present(root.path(), id)).count();
        assert_eq!(
            survivors, 4,
            "concurrent sweeps must together evict the deficit exactly once"
        );
    }

    /// The debounce decision, isolated from the filesystem. An unpack grew the
    /// cache so it always sweeps; a reconcile rewrote nothing so it waits out
    /// `WEBAPP_CACHE_SWEEP_INTERVAL`, otherwise every contract's 30-second
    /// refresh would pay for a directory walk.
    #[tokio::test(start_paused = true)]
    async fn webapp_cache_sweep_is_due_debounces_only_reconciles() {
        let now = Instant::now();
        assert!(
            sweep_is_due(SweepTrigger::Reconcile, None, now),
            "a never-swept cache is due"
        );
        assert!(
            !sweep_is_due(SweepTrigger::Reconcile, Some(now), now),
            "a reconcile right after a sweep must be debounced"
        );
        assert!(
            sweep_is_due(SweepTrigger::Unpack, Some(now), now),
            "an unpack grew the cache, so it always sweeps"
        );
        assert!(
            !sweep_is_due(
                SweepTrigger::Reconcile,
                Some(now),
                now + WEBAPP_CACHE_SWEEP_INTERVAL - Duration::from_secs(1)
            ),
            "still inside the debounce window"
        );
        assert!(
            sweep_is_due(
                SweepTrigger::Reconcile,
                Some(now),
                now + WEBAPP_CACHE_SWEEP_INTERVAL
            ),
            "the debounce window must expire"
        );
    }

    // -------------------------------------------------------------------------
    // Wiring: the size bound has to actually RUN, and the in-flight guard has to
    // actually ARM, on the real handler paths. Everything above tests the sweep
    // in isolation, so without these the whole feature could be deleted from
    // `unpack_if_stale` / `refresh_cache_if_due` with a green suite.
    // -------------------------------------------------------------------------

    /// Drives the real reconcile path — `refresh_cache_if_due` →
    /// `ensure_contract_cached` → `handle_get_response` → `unpack_if_stale`
    /// (matching-hash early return) — and asserts the budget sweep ran.
    ///
    /// Pins the `SweepTrigger::Reconcile` call site: delete it and the
    /// over-budget decoys below survive.
    #[tokio::test]
    async fn reconcile_path_enforces_the_webapp_cache_budget() {
        let contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            Arc::new(ContractCode::from(vec![7, 7, 7, 7])),
            Parameters::from(vec![1]),
        )));
        let instance_id = *contract.key().id();
        let state = WrappedState::new(vec![4, 4, 4]);

        let root = tempfile::tempdir().expect("tempdir");
        let webapp_cache = cache(root.path(), SENTINEL_BYTES);
        clear_cache(&instance_id).await;
        WEBAPP_CACHE_ACCESS.remove(&instance_id);

        // Warm + matching hash ⇒ `unpack_if_stale` takes its early return, so
        // this exercises the RECONCILE trigger rather than the unpack one.
        std::fs::create_dir_all(webapp_cache.entry_dir(&instance_id)).expect("entry dir");
        std::fs::write(
            webapp_cache.hash_path(&instance_id),
            hash_state(state.as_ref()).to_be_bytes(),
        )
        .expect("sentinel");

        // Decoys the sweep must evict to get under the (tiny) budget.
        let decoys: Vec<_> = (0..2).map(|slot| cache_id(17, slot)).collect();
        for decoy in &decoys {
            seed_cache_entry(root.path(), decoy, 4096, Duration::from_secs(30 * 86_400));
        }

        let (sender, mut rx) = request_channel();
        let handler = {
            let webapp_cache = webapp_cache.clone();
            tokio::spawn(async move {
                refresh_cache_if_due(instance_id, &sender, &webapp_cache)
                    .await
                    .map(|_| ())
            })
        };
        serve_one_get(&mut rx, &contract, &state).await;
        handler
            .await
            .expect("handler must not panic")
            .expect("reconcile must succeed");

        for decoy in &decoys {
            assert!(
                !dir_present(root.path(), decoy),
                "the reconcile path must enforce the size bound"
            );
        }
        assert!(
            dir_present(root.path(), &instance_id),
            "the contract being reconciled must never be its own sweep's victim"
        );
    }

    /// Same wiring, one layer down and on the UNPACK trigger: `unpack_if_stale`
    /// re-extracts a real web archive and must then sweep. Pins the
    /// `SweepTrigger::Unpack` call site.
    #[tokio::test]
    async fn unpack_enforces_the_webapp_cache_budget() {
        let (contract, state) = webapp_contract_and_state(&[0xa1]);
        let instance_id = *contract.key().id();

        let root = tempfile::tempdir().expect("tempdir");
        let webapp_cache = cache(root.path(), SENTINEL_BYTES);
        clear_cache(&instance_id).await;
        WEBAPP_CACHE_ACCESS.remove(&instance_id);

        let decoys: Vec<_> = (0..2).map(|slot| cache_id(18, slot)).collect();
        for decoy in &decoys {
            seed_cache_entry(root.path(), decoy, 4096, Duration::from_secs(30 * 86_400));
        }

        // No sentinel ⇒ a genuine unpack, which is the only event that grows
        // the cache and therefore always sweeps.
        unpack_if_stale(&contract, state.as_ref(), &webapp_cache)
            .await
            .expect("unpack must succeed");

        assert!(
            webapp_cache.hash_path(&instance_id).exists(),
            "premise: the unpack must have actually happened"
        );
        for decoy in &decoys {
            assert!(
                !dir_present(root.path(), decoy),
                "an unpack must enforce the size bound"
            );
        }
    }

    /// The in-flight guard has to arm on the serve path: `refresh_cache_if_due`
    /// must record the access for a warm entry, otherwise a concurrent sweep has
    /// nothing telling it the entry is being read right now. Pins the
    /// `note_cache_access` call site in `refresh_cache_if_due`.
    #[tokio::test]
    async fn serving_a_warm_entry_marks_it_in_use() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0xc1;
        bytes[1] = 0x01;
        let instance_id = ContractInstanceId::new(bytes);

        let root = tempfile::tempdir().expect("tempdir");
        let webapp_cache = cache(root.path(), u64::MAX);
        clear_cache(&instance_id).await;
        WEBAPP_CACHE_ACCESS.remove(&instance_id);

        std::fs::create_dir_all(webapp_cache.entry_dir(&instance_id)).expect("entry dir");
        std::fs::write(webapp_cache.hash_path(&instance_id), 0u64.to_be_bytes()).expect("sentinel");
        // Fresh reconcile timer ⇒ the warm fast path returns before any fetch,
        // so the access record is the only thing this can be observing.
        CONTRACT_CACHE_REFRESH.insert(instance_id, Instant::now());

        let (sender, _rx) = request_channel();
        refresh_cache_if_due(instance_id, &sender, &webapp_cache)
            .await
            .expect("warm fast path must succeed");

        assert!(
            accessed_recently(&instance_id),
            "serving a warm entry must mark it in use for the eviction guard"
        );
    }

    /// Same, for the shell root: `contract_home` fetches and then serves, so it
    /// must mark the entry in use too. Pins the `note_cache_access` call site in
    /// `contract_home_in`.
    #[tokio::test]
    async fn contract_home_marks_the_entry_in_use() {
        let contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            Arc::new(ContractCode::from(vec![3, 1, 4, 1])),
            Parameters::from(vec![5, 9]),
        )));
        let instance_id = *contract.key().id();
        let state = WrappedState::new(vec![2, 6, 5]);

        let root = tempfile::tempdir().expect("tempdir");
        let webapp_cache = cache(root.path(), u64::MAX);
        clear_cache(&instance_id).await;
        WEBAPP_CACHE_ACCESS.remove(&instance_id);

        // Matching hash ⇒ no unpack needed; we only care about the marking.
        std::fs::create_dir_all(webapp_cache.entry_dir(&instance_id)).expect("entry dir");
        std::fs::write(
            webapp_cache.hash_path(&instance_id),
            hash_state(state.as_ref()).to_be_bytes(),
        )
        .expect("sentinel");

        let (sender, mut rx) = request_channel();
        let key = instance_id.to_string();
        let handler = {
            let webapp_cache = webapp_cache.clone();
            tokio::spawn(async move {
                contract_home(
                    key,
                    sender,
                    AuthToken::generate(),
                    ApiVersion::V1,
                    None,
                    None,
                    false,
                    &webapp_cache,
                    None,
                    &[],
                )
                .await
                .map(|_| ())
            })
        };
        serve_one_get(&mut rx, &contract, &state).await;
        handler
            .await
            .expect("handler must not panic")
            .expect("contract_home must succeed");

        assert!(
            accessed_recently(&instance_id),
            "contract_home must mark the entry in use for the eviction guard"
        );
    }

    /// Cross-process regression. The cache directory is per-USER but the guards
    /// are per-process, and the documented multi-peer setup runs several nodes
    /// as one user. When another process evicts an entry, this process's
    /// reconcile timer is still fresh and knows nothing about it — so returning
    /// on the timer alone served 404s out of the emptied directory for the rest
    /// of the TTL window. The re-stat under the refresh lock must notice the
    /// entry is gone and refetch.
    #[tokio::test]
    async fn eviction_by_another_process_forces_a_refetch_despite_a_fresh_timer() {
        // A real archive: the entry is genuinely cold here, so the refetch this
        // test is asserting on runs a real unpack rather than the matching-hash
        // early return.
        let (contract, state) = webapp_contract_and_state(&[0xb2]);
        let instance_id = *contract.key().id();

        let root = tempfile::tempdir().expect("tempdir");
        let webapp_cache = cache(root.path(), u64::MAX);
        clear_cache(&instance_id).await;
        WEBAPP_CACHE_ACCESS.remove(&instance_id);

        // The state another process left behind: entry gone from disk, but OUR
        // reconcile timer still fresh (its `CONTRACT_CACHE_REFRESH.remove` only
        // reached its own process).
        CONTRACT_CACHE_REFRESH.insert(instance_id, Instant::now());
        assert!(
            !webapp_cache.hash_path(&instance_id).exists(),
            "premise: the entry must be absent"
        );

        let (sender, mut rx) = request_channel();
        let handler = {
            let webapp_cache = webapp_cache.clone();
            tokio::spawn(async move {
                refresh_cache_if_due(instance_id, &sender, &webapp_cache)
                    .await
                    .map(|_| ())
            })
        };

        // Cold cache with a free speculative-fetch permit, so the GET goes out
        // directly — no presence query ahead of it.
        serve_one_get(&mut rx, &contract, &state).await;
        handler
            .await
            .expect("handler must not panic")
            .expect("refresh must succeed");

        assert!(
            webapp_cache.hash_path(&instance_id).exists(),
            "a fresh timer must not suppress the refetch of an entry another \
             process evicted — otherwise the request 404s for the rest of the TTL"
        );
        // Pins the COLD-fetch `note_cache_access`, which no other test reaches:
        // the entry was cold, so the warm-path call is skipped and this is the
        // only writer. Without it a freshly-fetched entry is unprotected between
        // the fetch and the caller's read of the files.
        assert!(
            accessed_recently(&instance_id),
            "a contract fetched to populate a cold entry must be marked in use \
             before the caller reads it"
        );
    }

    /// The reconcile debounce has to be wired into the sweep gate, not merely
    /// exist: `sweep_is_due` is unit-tested in isolation, so dropping the call
    /// to it would leave every 30-second refresh of every contract paying for a
    /// full recursive directory walk.
    #[tokio::test]
    async fn reconcile_sweeps_are_debounced_in_practice() {
        let root = tempfile::tempdir().expect("tempdir");
        let webapp_cache = cache(root.path(), 0);
        let in_use = cache_id(19, 0);

        let first = cache_id(19, 1);
        seed_cache_entry(root.path(), &first, 4096, Duration::from_secs(30 * 86_400));
        maybe_enforce_webapp_cache_budget(&webapp_cache, in_use, SweepTrigger::Reconcile).await;
        assert!(
            !dir_present(root.path(), &first),
            "premise: the first reconcile must sweep, or the debounce below \
             proves nothing"
        );

        // Re-seed and immediately reconcile again. The budget is still 0, so a
        // sweep that ran would evict — the debounce is the only thing that can
        // keep this entry alive.
        let second = cache_id(19, 2);
        seed_cache_entry(root.path(), &second, 4096, Duration::from_secs(30 * 86_400));
        maybe_enforce_webapp_cache_budget(&webapp_cache, in_use, SweepTrigger::Reconcile).await;

        assert!(
            dir_present(root.path(), &second),
            "a second reconcile inside WEBAPP_CACHE_SWEEP_INTERVAL must skip the \
             sweep entirely"
        );
    }

    /// One sweep deletes at most `WEBAPP_CACHE_MAX_EVICTIONS_PER_SWEEP`, so the
    /// first sweep on a node upgrading with an unbounded legacy cache cannot
    /// stall a request behind an unbounded number of `remove_dir_all`s. The
    /// remainder is left for the next sweep rather than dropped.
    #[tokio::test]
    async fn webapp_cache_sweep_caps_evictions_per_pass() {
        let root = tempfile::tempdir().expect("tempdir");
        let over_cap = WEBAPP_CACHE_MAX_EVICTIONS_PER_SWEEP + 3;
        let ids: Vec<_> = (0..over_cap).map(|slot| cache_id(20, slot as u8)).collect();
        for (offset, id) in ids.iter().enumerate() {
            seed_cache_entry(
                root.path(),
                id,
                4096,
                Duration::from_secs((over_cap - offset) as u64 * 86_400),
            );
        }

        let sweep = enforce_webapp_cache_budget(&cache(root.path(), 0), None).await;

        assert_eq!(
            sweep.evicted.len(),
            WEBAPP_CACHE_MAX_EVICTIONS_PER_SWEEP,
            "one sweep must not delete more than the cap: {sweep:?}"
        );
        // The cap must take the COLDEST entries, not an arbitrary prefix.
        assert_eq!(
            sweep.evicted,
            ids[..WEBAPP_CACHE_MAX_EVICTIONS_PER_SWEEP],
            "the capped sweep must still evict least-recently-used first"
        );
        let survivors = ids.iter().filter(|id| dir_present(root.path(), id)).count();
        assert_eq!(survivors, over_cap - WEBAPP_CACHE_MAX_EVICTIONS_PER_SWEEP);

        // Still over budget, so the next sweep picks up where this one stopped.
        let next = enforce_webapp_cache_budget(&cache(root.path(), 0), None).await;
        assert_eq!(
            next.evicted.len(),
            over_cap - WEBAPP_CACHE_MAX_EVICTIONS_PER_SWEEP,
            "the remainder must be evicted by the following sweep: {next:?}"
        );
    }

    /// Regression test for #3940 and #5406. `variable_content` must trigger a
    /// network fetch when the contract's webapp cache is cold, WITHOUT any
    /// prior local trace of the contract. This is the real cross-contract
    /// scenario: a page on contract Delta `<img>`s a SEPARATE contract X, and
    /// the reader has never visited X — not at its root, not through any other
    /// page — so X is in neither the contract store nor the subscription set.
    ///
    /// Prior to #3942 a cold-cache subpath request returned 404; #3942 made it
    /// fetch; #4417 narrowed that to locally-present instances only, which put
    /// this case back to 404 (#5406); the speculative-fetch lane restores it
    /// under a concurrency bound.
    ///
    /// Load-bearing in two directions. It asserts the `NewConnection` +
    /// `Request(Get)` fetch pair is what the handler emits, so re-introducing a
    /// presence gate ahead of the fetch fails here (the first message would be
    /// the `NodeDiagnostics` query). And the permit must be tried before the
    /// presence query, not after, or every cold request pays a node round trip.
    /// The fetch is cancelled mid-flight (we don't deliver a response) so the
    /// test stays bounded. See
    /// `variable_content_skips_fetch_for_unknown_instance_when_lane_is_full`
    /// for the bound's security side.
    #[tokio::test]
    async fn variable_content_triggers_fetch_on_cache_miss() {
        // Unique 32-byte seed so the resulting contract key does not collide
        // with other tests, and any cache residue from prior runs is scrubbed
        // via `clear_cache`.
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3a;
        bytes[1] = 0x40;
        let instance_id = ContractInstanceId::new(bytes);
        let key = instance_id.to_string();
        clear_cache(&instance_id).await;

        let (sender, mut rx) = request_channel();
        let handler = {
            let key = key.clone();
            tokio::spawn(async move {
                variable_content(
                    key.clone(),
                    format!("/v1/contract/web/{key}/image.jpg"),
                    ApiVersion::V1,
                    sender,
                    &test_webapp_cache(),
                )
                .await
                .map(|_| ())
            })
        };

        // Cold cache, unknown contract, free permit → the fetch pair must be
        // the FIRST thing on the channel. A presence query here would mean the
        // #4417 gate is back.
        expect_fetch_pair(&mut rx, instance_id).await;

        handler.abort();
        // Clean up after the test — handler was aborted mid-fetch, so no
        // cache was written, but clear defensively to avoid accumulating
        // state in the shared XDG cache dir across runs.
        clear_cache(&instance_id).await;
    }

    /// Security regression for #3945, re-pinned on the speculative-fetch bound
    /// (#5406). Once every permit is in flight, a cold-cache subresource
    /// request for an UNKNOWN contract (not in the store AND not subscribed)
    /// must NOT issue a network GET — that is the random-key DoS amplification
    /// vector #3942 opened, and a spray is exactly what saturates the lane. The
    /// presence query returns empty `contract_states` and empty
    /// `subscriptions`, so the fallback reads "not known" and the handler
    /// serves a 404 from the empty cache directory, issuing no `Get`.
    ///
    /// Load-bearing: with the bound removed the handler would fall straight
    /// through to `ensure_contract_cached` and emit a `NewConnection` + `Get`,
    /// which this test's "no Get" assertion catches. The sibling
    /// `variable_content_triggers_fetch_on_cache_miss` pins the other side —
    /// that an unknown contract IS fetched while permits remain — so neither a
    /// re-tightened gate nor a dropped bound can pass both.
    #[tokio::test]
    async fn variable_content_skips_fetch_for_unknown_instance_when_lane_is_full() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3a;
        bytes[1] = 0x47;
        let instance_id = ContractInstanceId::new(bytes);
        let key = instance_id.to_string();
        clear_cache(&instance_id).await;

        let (sender, mut rx) = request_channel();
        let handler = {
            let key = key.clone();
            tokio::spawn(async move {
                variable_content(
                    key.clone(),
                    format!("/v1/contract/web/{key}/image.jpg"),
                    ApiVersion::V1,
                    sender,
                    &test_webapp_cache_saturated(),
                )
                .await
                .map(|r| r.into_response())
            })
        };

        // Lane saturated → the presence query runs as the fallback. Answer it
        // as "the node has NO local presence for this contract" — empty
        // contract_states AND empty subscriptions → not locally known.
        answer_presence_query(&mut rx, instance_id, |_query_id| empty_diagnostics()).await;

        // The handler must finish and return a 404 — NO further Get may appear.
        let result = tokio::time::timeout(std::time::Duration::from_secs(5), handler)
            .await
            .expect("handler must finish without issuing a network fetch")
            .expect("handler must not panic")
            .expect("unknown-instance request must still resolve to a response");
        assert_eq!(
            result.status(),
            axum::http::StatusCode::NOT_FOUND,
            "an unknown cold-cache subresource must 404, not fetch"
        );

        // `answer_presence_query` already drained the query's Disconnect, so
        // the channel must now be empty — any residual NewConnection/Get here
        // would mean the gate wrongly let a fetch through.
        let mut saw_fetch = false;
        while let Ok(msg) = rx.try_recv() {
            match msg {
                ClientConnection::NewConnection { .. } => saw_fetch = true,
                ClientConnection::Request { req, .. } => {
                    if matches!(
                        req.as_ref(),
                        ClientRequest::ContractOp(ContractRequest::Get { .. })
                    ) {
                        saw_fetch = true;
                    }
                }
            }
        }
        assert!(
            !saw_fetch,
            "an unknown instance must NOT be fetched once the speculative-fetch \
             lane is saturated (#3945 DoS bound)"
        );

        clear_cache(&instance_id).await;
    }

    /// Fail-closed regression for #3945. With the speculative-fetch lane
    /// saturated and the presence query NEVER answered (the node accepted the
    /// transient `NewConnection` but never replies to the `NodeDiagnostics`
    /// query), `is_locally_known` must time out and read as NOT known, so the
    /// cold-cache request 404s and issues NO network GET. This is the DoS
    /// guarantee under a wedged node — without the 5s recv timeout the request
    /// task would hang forever, which under a spray of unknown keys is itself a
    /// resource-exhaustion vector.
    ///
    /// Uses paused time so the 5s presence-query timeout elapses via
    /// `advance()` rather than wall-clock, keeping the test fast and
    /// deterministic.
    #[tokio::test(start_paused = true)]
    async fn variable_content_fails_closed_when_presence_query_unanswered() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3a;
        bytes[1] = 0x48;
        let instance_id = ContractInstanceId::new(bytes);
        let key = instance_id.to_string();
        clear_cache(&instance_id).await;

        let (sender, mut rx) = request_channel();
        let handler = {
            let key = key.clone();
            tokio::spawn(async move {
                variable_content(
                    key.clone(),
                    format!("/v1/contract/web/{key}/image.jpg"),
                    ApiVersion::V1,
                    sender,
                    &test_webapp_cache_saturated(),
                )
                .await
                .map(|r| r.into_response())
            })
        };

        // Answer the presence query's NewConnection with an id, then go SILENT
        // — never reply to the NodeDiagnostics query. Hold `callbacks` alive so
        // the channel doesn't close (a closed channel would short-circuit the
        // recv with `None`; we want to exercise the TIMEOUT branch specifically).
        let new_conn = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .expect("handler must send NewConnection for the presence query")
            .expect("channel must remain open");
        let _callbacks = match new_conn {
            ClientConnection::NewConnection { callbacks, .. } => {
                callbacks
                    .try_send(HostCallbackResult::NewId {
                        id: crate::client_events::ClientId::next(),
                    })
                    .expect("callback receiver live for query NewId");
                callbacks
            }
            other => panic!("presence query must open with NewConnection, got: {other:?}"),
        };

        // Drain the diagnostics query request itself (so the handler is now
        // blocked on its recv-with-timeout), then advance past the 5s bound.
        let _query = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .expect("handler must send the NodeDiagnostics query")
            .expect("channel must remain open");
        // Advance past PRESENCE_QUERY_TIMEOUT so the query recv times out → fail closed.
        tokio::time::advance(PRESENCE_QUERY_TIMEOUT + Duration::from_secs(1)).await;

        let result = tokio::time::timeout(std::time::Duration::from_secs(5), handler)
            .await
            .expect("handler must finish once the presence query times out")
            .expect("handler must not panic")
            .expect("request must still resolve to a response");
        assert_eq!(
            result.status(),
            axum::http::StatusCode::NOT_FOUND,
            "an unanswered presence query must fail closed → 404, not fetch"
        );

        // The handler drains its query Disconnect on the way out; nothing after
        // it may be a fetch.
        let mut saw_fetch = false;
        while let Ok(msg) = rx.try_recv() {
            match msg {
                ClientConnection::NewConnection { .. } => saw_fetch = true,
                ClientConnection::Request { req, .. } => {
                    if matches!(
                        req.as_ref(),
                        ClientRequest::ContractOp(ContractRequest::Get { .. })
                    ) {
                        saw_fetch = true;
                    }
                }
            }
        }
        assert!(
            !saw_fetch,
            "a timed-out presence query must NOT issue a network fetch (#3945 fail-closed)"
        );

        clear_cache(&instance_id).await;
    }

    /// Fail-closed regression for #3945: when the node accepts the transient
    /// `NewConnection` (so the SEND succeeds) but never replies with the
    /// `NewId` connection-id assignment, the FIRST `is_locally_known` recv
    /// timeout must fire and read as NOT known — so the cold-cache request 404s
    /// and issues NO network GET. This is the wedged-node case distinct from
    /// `variable_content_fails_closed_when_presence_query_unanswered` (which
    /// DELIVERS the `NewId` and then times out the SECOND, diagnostics-answer,
    /// recv) and from `variable_content_fails_closed_when_node_channel_closed`
    /// (where the `NewConnection` SEND itself fails). Here the gap is between a
    /// successful `NewConnection` send and a missing `NewId`: the first
    /// `tokio::time::timeout(PRESENCE_QUERY_TIMEOUT, recv())` whose `_ => return
    /// false` arm must hold the gate closed. If that arm returned true (fail
    /// open) the handler would proceed to fetch and this test would see a GET.
    ///
    /// Uses paused time so the 5s presence-query timeout elapses via
    /// `advance()` rather than wall-clock, keeping the test fast and
    /// deterministic.
    #[tokio::test(start_paused = true)]
    async fn variable_content_fails_closed_when_newid_never_arrives() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3a;
        bytes[1] = 0x4c;
        let instance_id = ContractInstanceId::new(bytes);
        let key = instance_id.to_string();
        clear_cache(&instance_id).await;

        let (sender, mut rx) = request_channel();
        let handler = {
            let key = key.clone();
            tokio::spawn(async move {
                variable_content(
                    key.clone(),
                    format!("/v1/contract/web/{key}/image.jpg"),
                    ApiVersion::V1,
                    sender,
                    &test_webapp_cache_saturated(),
                )
                .await
                .map(|r| r.into_response())
            })
        };

        // Accept the presence query's NewConnection so the SEND succeeds, but
        // NEVER reply with NewId. Hold `callbacks` alive so the channel stays
        // open (a closed channel would short-circuit the recv with `None` and
        // exercise a different path); we want the TIMEOUT branch of the FIRST
        // recv specifically.
        let new_conn = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .expect("handler must send NewConnection for the presence query")
            .expect("channel must remain open");
        let _callbacks = match new_conn {
            ClientConnection::NewConnection { callbacks, .. } => callbacks,
            other => panic!("presence query must open with NewConnection, got: {other:?}"),
        };

        // The handler is now blocked on its NewId recv-with-timeout. Advance
        // past PRESENCE_QUERY_TIMEOUT so that recv times out → fail closed.
        tokio::time::advance(PRESENCE_QUERY_TIMEOUT + Duration::from_secs(1)).await;

        let result = tokio::time::timeout(std::time::Duration::from_secs(5), handler)
            .await
            .expect("handler must finish once the NewId wait times out")
            .expect("handler must not panic")
            .expect("request must still resolve to a response");
        assert_eq!(
            result.status(),
            axum::http::StatusCode::NOT_FOUND,
            "a missing NewId must fail closed → 404, not fetch"
        );

        // Nothing emitted after the unanswered presence query may be a fetch.
        let mut saw_fetch = false;
        while let Ok(msg) = rx.try_recv() {
            match msg {
                ClientConnection::NewConnection { .. } => saw_fetch = true,
                ClientConnection::Request { req, .. } => {
                    if matches!(
                        req.as_ref(),
                        ClientRequest::ContractOp(ContractRequest::Get { .. })
                    ) {
                        saw_fetch = true;
                    }
                }
            }
        }
        assert!(
            !saw_fetch,
            "a missing NewId must NOT issue a network fetch (#3945 fail-closed)"
        );

        clear_cache(&instance_id).await;
    }

    /// Fail-closed regression for #3945: with the lane saturated and the node
    /// gone entirely (the `ClientConnection` receiver is dropped, so even the
    /// presence query's `NewConnection` send fails), the cold-cache request
    /// must 404 and issue no GET. Covers the `request_sender.send(...).is_err()`
    /// branch of `is_locally_known`.
    #[tokio::test]
    async fn variable_content_fails_closed_when_node_channel_closed() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3a;
        bytes[1] = 0x49;
        let instance_id = ContractInstanceId::new(bytes);
        let key = instance_id.to_string();
        clear_cache(&instance_id).await;

        // Drop the receiver immediately so every send on the sender fails.
        let (sender, rx) = request_channel();
        drop(rx);

        let result = variable_content(
            key.clone(),
            format!("/v1/contract/web/{key}/image.jpg"),
            ApiVersion::V1,
            sender,
            &test_webapp_cache_saturated(),
        )
        .await
        .map(|r| r.into_response());

        // is_locally_known fails closed → gate skips the fetch → 404 from the
        // empty cache directory. (A dead channel must never surface as a fetch.)
        let response = result.expect("closed-channel cold request must still resolve");
        assert_eq!(
            response.status(),
            axum::http::StatusCode::NOT_FOUND,
            "a closed node channel must fail closed → 404"
        );

        clear_cache(&instance_id).await;
    }

    /// The other half of `is_locally_known`'s OR, on the saturated-lane
    /// fallback: a contract the node STORES but is not subscribed to must
    /// fetch. That is the cross-contract case a shared gateway sees most —
    /// contract X was fetched for some other reader, so this reader's `<img
    /// src>` finds it in the store — and it is the branch that would silently
    /// stop mattering if the fallback ever narrowed to subscriptions alone.
    #[tokio::test]
    async fn variable_content_triggers_fetch_for_stored_not_subscribed() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3a;
        bytes[1] = 0x4d;
        let instance_id = ContractInstanceId::new(bytes);
        let key = instance_id.to_string();
        clear_cache(&instance_id).await;

        let (sender, mut rx) = request_channel();
        let handler = {
            let key = key.clone();
            tokio::spawn(async move {
                variable_content(
                    key.clone(),
                    format!("/v1/contract/web/{key}/image.jpg"),
                    ApiVersion::V1,
                    sender,
                    &test_webapp_cache_saturated(),
                )
                .await
                .map(|_| ())
            })
        };

        answer_presence_query_hosted(&mut rx, instance_id).await;
        expect_fetch_pair(&mut rx, instance_id).await;

        handler.abort();
        clear_cache(&instance_id).await;
    }

    /// #3945 broaden-signal coverage, on the saturated-lane fallback: a cold
    /// cache for a contract that is SUBSCRIBED but NOT in the store (e.g. the
    /// lease outlived LRU eviction) must still fetch even with every permit in
    /// flight. Proves `is_locally_known`'s OR branch — known = in-store OR
    /// subscribed — not store-presence alone, and that the fallback is a way
    /// PAST a saturated lane rather than a second gate.
    #[tokio::test]
    async fn variable_content_triggers_fetch_for_subscribed_not_stored() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3a;
        bytes[1] = 0x4a;
        let instance_id = ContractInstanceId::new(bytes);
        let key = instance_id.to_string();
        clear_cache(&instance_id).await;

        let (sender, mut rx) = request_channel();
        let handler = {
            let key = key.clone();
            tokio::spawn(async move {
                variable_content(
                    key.clone(),
                    format!("/v1/contract/web/{key}/image.jpg"),
                    ApiVersion::V1,
                    sender,
                    &test_webapp_cache_saturated(),
                )
                .await
                .map(|_| ())
            })
        };

        // Presence query: empty contract_states (NOT stored) but the instance
        // IS in subscriptions → known via the subscription branch.
        answer_presence_query(&mut rx, instance_id, |query_id| {
            let mut diag = empty_diagnostics();
            diag.subscriptions
                .push(freenet_stdlib::client_api::SubscriptionInfo {
                    contract_key: instance_id,
                    client_id: query_id.into(),
                });
            diag
        })
        .await;

        // Known contracts fetch even with the lane saturated.
        expect_fetch_pair(&mut rx, instance_id).await;

        handler.abort();
        clear_cache(&instance_id).await;
    }

    /// The bound is on CONCURRENCY, so a permit has to stay claimed for as long
    /// as its GET is in flight — that is the whole difference between "32
    /// speculative fetches at once" and "32 per request, unbounded in
    /// aggregate". With a one-permit lane, a second cold contract arriving
    /// while the first fetch is still outstanding must find the lane full and
    /// fall back to the presence query, and must fetch again once the first
    /// fetch's future is dropped and the permit returns.
    ///
    /// Load-bearing against two opposite mistakes: taking the permit and
    /// dropping it before `ensure_contract_cached` (the second request would
    /// fetch, and no bound would exist), and holding it past the fetch (the
    /// third request would 404 forever once the lane drained).
    #[tokio::test]
    async fn an_in_flight_fetch_holds_its_speculative_permit() {
        let webapp_cache = WebappCache {
            speculative_fetches: Arc::new(Semaphore::new(1)),
            ..test_webapp_cache()
        };

        let mut bytes = [0u8; 32];
        bytes[0] = 0x3b;
        bytes[1] = 0x01;
        let first = ContractInstanceId::new(bytes);
        bytes[1] = 0x02;
        let second = ContractInstanceId::new(bytes);
        clear_cache(&first).await;
        clear_cache(&second).await;

        let (sender, mut rx) = request_channel();
        let in_flight = {
            let (sender, webapp_cache) = (sender.clone(), webapp_cache.clone());
            tokio::spawn(async move { refresh_cache_if_due(first, &sender, &webapp_cache).await })
        };
        // The only permit is now claimed. Hold the callback sender for the rest
        // of the test so this fetch stays genuinely in flight: dropping it
        // closes the channel, which ends the fetch and returns the permit —
        // and would make the assertion below pass for the wrong reason.
        let _in_flight_callbacks = expect_fetch_pair_holding_callbacks(&mut rx, first).await;

        let blocked = {
            let (sender, webapp_cache) = (sender.clone(), webapp_cache.clone());
            tokio::spawn(async move { refresh_cache_if_due(second, &sender, &webapp_cache).await })
        };
        // Lane full → the fallback runs. Answer "not known" and it must give up
        // without a GET.
        answer_presence_query(&mut rx, second, |_query_id| empty_diagnostics()).await;
        tokio::time::timeout(std::time::Duration::from_secs(5), blocked)
            .await
            .expect("the blocked request must resolve, not queue behind the fetch")
            .expect("handler must not panic")
            .expect("a refused speculative fetch is not an error");
        assert!(
            rx.try_recv().is_err(),
            "a request refused by the saturated lane must issue no further \
             messages, and above all no Get"
        );

        // The request that started the fetch goes away. The fetch runs on
        // (a reload would attach to it), so it keeps its permit: the bound is on
        // GETs in flight, not on requests waiting.
        in_flight.abort();
        assert!(
            in_flight.await.is_err(),
            "the request must be cancelled, not have completed on its own"
        );
        assert_eq!(
            webapp_cache.speculative_fetches.available_permits(),
            0,
            "a fetch still in flight must keep its permit after its request is gone"
        );
        // The fetch ends (the node closes its channel): the permit returns and
        // the lane reopens.
        drop(_in_flight_callbacks);
        let released = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .expect("a finished fetch must send Disconnect")
            .expect("channel must remain open");
        assert!(
            matches!(
                &released,
                ClientConnection::Request { req, .. }
                    if matches!(req.as_ref(), ClientRequest::Disconnect { .. })
            ),
            "a finished fetch must release its client, got: {released:?}"
        );
        let retried = {
            let (sender, webapp_cache) = (sender.clone(), webapp_cache.clone());
            tokio::spawn(async move { refresh_cache_if_due(second, &sender, &webapp_cache).await })
        };
        expect_fetch_pair(&mut rx, second).await;
        retried.abort();

        clear_cache(&first).await;
        clear_cache(&second).await;
    }

    /// A page embedding several subresources from a contract nobody can find
    /// must pay ONE network GET, not one per subresource. Each follower queues
    /// on the refresh lock, finds the cache still cold, and would otherwise
    /// fetch again — 30 images means 30 sequential GETs, each up to the stall
    /// timeout, for 30 identical answers. The recorded failure is what stops
    /// them, and this test is the only thing standing between that record and a
    /// future cleanup that drops it as redundant with the refresh timer (it is
    /// not: the timer is only set on SUCCESS, deliberately, so a transient
    /// failure does not suppress the next retry).
    #[tokio::test]
    async fn a_failed_cold_fetch_is_not_repeated_within_the_window() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3b;
        bytes[1] = 0x11;
        let instance_id = ContractInstanceId::new(bytes);
        clear_cache(&instance_id).await;
        CONTRACT_REFRESH_LOCKS.remove(&instance_id);

        let (sender, mut rx) = request_channel();

        // First request: fetches, and the node answers "not found".
        let first = {
            let sender = sender.clone();
            tokio::spawn(async move {
                refresh_cache_if_due(instance_id, &sender, &test_webapp_cache()).await
            })
        };
        let callbacks = expect_fetch_pair_holding_callbacks(&mut rx, instance_id).await;
        callbacks
            .try_send(HostCallbackResult::Result {
                id: crate::client_events::ClientId::next(),
                result: Ok(HostResponse::ContractResponse(ContractResponse::NotFound {
                    instance_id,
                })),
                delegate_origin: None,
            })
            .expect("callback receiver live for the NotFound reply");
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(5), first)
                .await
                .expect("the first request must resolve")
                .expect("handler must not panic")
                .is_err(),
            "premise: an exhausted GET must surface as an error"
        );
        while rx.try_recv().is_ok() {} // the fetch's trailing Disconnect

        // Second request, same contract, still cold: no GET may go out. The
        // suppressed path returns `ContractNotFound` directly (503 +
        // `Retry-After`) rather than falling through to the caller's
        // empty-cache 404/500 — see #5421.
        let second = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            refresh_cache_if_due(instance_id, &sender, &test_webapp_cache()),
        )
        .await
        .expect("the second request must resolve, not queue behind a refetch");
        assert!(
            matches!(second, Err(WebSocketApiError::ContractNotFound { .. })),
            "a request inside the failure window must get a stable \
             ContractNotFound directly, not fall through to the caller's \
             empty-cache 404/500, got: {second:?}"
        );
        assert!(
            rx.try_recv().is_err(),
            "a cold fetch that just failed must not be repeated inside the \
             window — one dead contract, one GET"
        );

        CONTRACT_REFRESH_LOCKS.remove(&instance_id);
        clear_cache(&instance_id).await;
    }

    /// The sibling of the previous test for the OTHER terminal-absence
    /// variant, `MissingContract` (`GetResponse` with `contract: None`).
    ///
    /// This pins two things a single-variant test cannot: that `MissingContract`
    /// suppresses a follow-up cold fetch exactly like `ContractNotFound` does
    /// (deleting `| WebSocketApiError::MissingContract { .. }` from the
    /// `is_terminal_absence`-equivalent match at the write site would not fail
    /// `a_failed_cold_fetch_is_not_repeated_within_the_window`, since that test
    /// only ever drives `ContractNotFound`), AND that the suppressed reply
    /// REPLAYS the SAME variant the first request got. `MissingContract` and
    /// `ContractNotFound` map to different status codes and headers in
    /// `errors.rs` (404 with no `Retry-After` vs. 503 + `Retry-After`), so a
    /// suppressed path that always answered `ContractNotFound` would give a
    /// caller inside the window a DIFFERENT status than the caller who
    /// triggered the suppression got.
    #[tokio::test]
    async fn a_missing_contract_cold_fetch_is_not_repeated_within_the_window() {
        let contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            Arc::new(ContractCode::from(vec![0x3b, 0x41])),
            Parameters::from(vec![0x3b, 0x41]),
        )));
        let instance_id = *contract.key().id();
        clear_cache(&instance_id).await;
        CONTRACT_REFRESH_LOCKS.remove(&instance_id);

        let (sender, mut rx) = request_channel();

        // First request: fetches, and the node's own GetResponse proves the
        // contract absent (`contract: None`).
        let first = {
            let sender = sender.clone();
            tokio::spawn(async move {
                refresh_cache_if_due(instance_id, &sender, &test_webapp_cache()).await
            })
        };
        let callbacks = expect_fetch_pair_holding_callbacks(&mut rx, instance_id).await;
        callbacks
            .try_send(HostCallbackResult::Result {
                id: crate::client_events::ClientId::next(),
                result: Ok(HostResponse::ContractResponse(
                    ContractResponse::GetResponse {
                        key: contract.key(),
                        contract: None,
                        state: WrappedState::new(Vec::new()),
                    },
                )),
                delegate_origin: None,
            })
            .expect("callback receiver live for the GetResponse");
        assert!(
            matches!(
                tokio::time::timeout(std::time::Duration::from_secs(5), first)
                    .await
                    .expect("the first request must resolve")
                    .expect("handler must not panic"),
                Err(WebSocketApiError::MissingContract { .. })
            ),
            "premise: a None-contract GetResponse must surface as MissingContract"
        );
        while rx.try_recv().is_ok() {} // the fetch's trailing Disconnect

        // Second request, same contract, still cold: no GET may go out, and
        // the reply must be the SAME variant — `MissingContract` (404, no
        // `Retry-After`) — not the other terminal-absence variant.
        let second = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            refresh_cache_if_due(instance_id, &sender, &test_webapp_cache()),
        )
        .await
        .expect("the second request must resolve, not queue behind a refetch");
        assert!(
            matches!(second, Err(WebSocketApiError::MissingContract { .. })),
            "a request inside the failure window must replay the SAME \
             terminal-absence variant the first request got, got: {second:?}"
        );
        assert!(
            rx.try_recv().is_err(),
            "a cold fetch that just failed must not be repeated inside the \
             window — one dead contract, one GET"
        );

        CONTRACT_REFRESH_LOCKS.remove(&instance_id);
        clear_cache(&instance_id).await;
    }

    /// A TRANSIENT cold-fetch failure — the response channel closing, as
    /// happens mid node-restart — must NOT suppress the next request's
    /// retry the way a proven-absent contract does (previous test). Before
    /// the fix, `last_cold_failure` was recorded on ANY `Err`, so a
    /// locally-stored contract whose first cold fetch merely hit a
    /// transient hiccup would be suppressed — falling through to the
    /// caller's empty-cache 404/500 — for the whole
    /// `CONTRACT_CACHE_REFRESH_TTL`, where the previous (pre-conflation)
    /// behaviour would have retried and succeeded. #5421.
    #[tokio::test]
    async fn a_transient_cold_fetch_failure_does_not_suppress_retry() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3b;
        bytes[1] = 0x31;
        let instance_id = ContractInstanceId::new(bytes);
        clear_cache(&instance_id).await;
        CONTRACT_REFRESH_LOCKS.remove(&instance_id);

        let (sender, mut rx) = request_channel();

        // First request: the fetch's response channel closes before the node
        // answers (e.g. the node restarting), which `handle_get_response`
        // maps to the transient `ChannelClosed` error — never
        // `MissingContract` or `ContractNotFound`.
        let first = {
            let sender = sender.clone();
            tokio::spawn(async move {
                refresh_cache_if_due(instance_id, &sender, &test_webapp_cache()).await
            })
        };
        drop(expect_fetch_pair_holding_callbacks(&mut rx, instance_id).await);
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(5), first)
                .await
                .expect("the first request must resolve")
                .expect("handler must not panic")
                .is_err(),
            "premise: a closed response channel must surface as an error"
        );
        while rx.try_recv().is_ok() {} // the fetch's trailing Disconnect

        // Second request, same contract, still cold: a transient failure
        // must not suppress the retry, so this must issue its own GET rather
        // than being served the suppressed `ContractNotFound`.
        let second = {
            let sender = sender.clone();
            tokio::spawn(async move {
                refresh_cache_if_due(instance_id, &sender, &test_webapp_cache()).await
            })
        };
        let callbacks = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            expect_fetch_pair_holding_callbacks(&mut rx, instance_id),
        )
        .await
        .expect(
            "a transient failure must not suppress the retry: the second \
             request must issue its own GET",
        );
        callbacks
            .try_send(HostCallbackResult::Result {
                id: crate::client_events::ClientId::next(),
                result: Ok(HostResponse::ContractResponse(ContractResponse::NotFound {
                    instance_id,
                })),
                delegate_origin: None,
            })
            .expect("callback receiver live for the NotFound reply");
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(5), second)
                .await
                .expect("the second request must resolve")
                .expect("handler must not panic")
                .is_err(),
            "an exhausted GET must surface as an error"
        );

        CONTRACT_REFRESH_LOCKS.remove(&instance_id);
        clear_cache(&instance_id).await;
    }

    /// A node that accepts the fetch's connection but never assigns it an id
    /// must not pin the request — and above all must not pin the
    /// speculative-fetch permit it is holding, because a permit that never
    /// comes back drains the lane for the life of the process.
    ///
    /// Unreachable before this change: #4417's gate ran its own bounded
    /// presence query first and failed closed, so a cold request never reached
    /// the fetch against a silent node. Removing the gate is what put this
    /// handshake on the path, so the bound belongs to the same change. Found by
    /// mutation-testing the traversal check, where the test hung instead of
    /// failing.
    #[tokio::test(start_paused = true)]
    async fn a_silent_node_cannot_pin_a_speculative_permit() {
        let webapp_cache = WebappCache {
            speculative_fetches: Arc::new(Semaphore::new(1)),
            ..test_webapp_cache()
        };
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3b;
        bytes[1] = 0x21;
        let instance_id = ContractInstanceId::new(bytes);
        clear_cache(&instance_id).await;
        CONTRACT_REFRESH_LOCKS.remove(&instance_id);

        let (sender, mut rx) = request_channel();
        let handler = {
            let webapp_cache = webapp_cache.clone();
            tokio::spawn(
                async move { refresh_cache_if_due(instance_id, &sender, &webapp_cache).await },
            )
        };

        // Accept the connection, then go silent — never send `NewId`. Hold the
        // sender so the channel stays OPEN: a closed channel short-circuits the
        // recv, and the timeout is what this test is about.
        let new_conn = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .expect("the fetch must open with NewConnection")
            .expect("channel must remain open");
        let _callbacks = match new_conn {
            ClientConnection::NewConnection { callbacks, .. } => callbacks,
            other => panic!("the fetch must open with NewConnection, got: {other:?}"),
        };

        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(60), handler)
                .await
                .expect("a silent node must not pin the request task")
                .expect("handler must not panic")
                .is_err(),
            "a fetch that never got a client id is a failed fetch"
        );
        assert_eq!(
            webapp_cache.speculative_fetches.available_permits(),
            1,
            "the permit must come back when the fetch gives up, or one wedged \
             node drains the lane for good"
        );

        CONTRACT_REFRESH_LOCKS.remove(&instance_id);
        clear_cache(&instance_id).await;
    }

    /// The production cache must actually hand out `SPECULATIVE_FETCH_LIMIT`
    /// permits. Every other lane test overrides the count, so without this a
    /// mistake in `with_root` — a zero, or a `usize::MAX` that bounds
    /// nothing — would pass the whole suite.
    #[test]
    fn with_root_opens_the_lane_at_the_declared_limit() {
        let root = tempfile::tempdir().expect("tempdir");
        let cache = WebappCache::with_root(root.path().to_path_buf());
        assert_eq!(
            cache.speculative_fetches.available_permits(),
            SPECULATIVE_FETCH_LIMIT,
            "the node's speculative-fetch lane must open at the declared limit"
        );
    }

    /// `CONTRACT_REFRESH_LOCKS` is keyed by a contract id an unauthenticated
    /// caller puts in the URL, and the entry is created before anything has
    /// decided the contract is worth fetching — so without a cap it is an
    /// unbounded per-key map an attacker grows for free by spraying keys (the
    /// per-key-collection rule in `.claude/rules/code-style.md`).
    ///
    /// Three properties, in one test because they cannot safely be separated:
    /// while this holds the table full, a CONCURRENT sibling asking for a lock
    /// correctly receives an overflow stripe instead of a table entry — which
    /// is precisely what the first half asserts against. Split across two
    /// `#[tokio::test]`s they would fail each other under plain `cargo test`,
    /// which runs them as threads in one process (`.claude/rules/testing.md`).
    ///
    /// 1. the table stays at or under its cap under a spray;
    /// 2. pruning never drops a lock another task holds or waits on, which
    ///    would let two refreshers for one contract run at once;
    /// 3. once the table is full of HELD locks, a newcomer gets a shared
    ///    overflow stripe — deterministic per contract, so it still coalesces —
    ///    rather than a private mutex, which would drop coalescing for every
    ///    request at once while nothing bounds the warm refreshes that follow.
    #[tokio::test]
    async fn refresh_lock_table_is_bounded_prunes_safely_and_overflows_per_contract() {
        // Hang detector only, not a fix: a regression that locks in the fill
        // below would self-deadlock, and this makes it fail loudly in-process.
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            refresh_lock_table_scenario(),
        )
        .await
        .expect(
            "refresh-lock table scenario hung: the fill must not await a tokio \
             mutex it already holds (overflow stripes are shared by id hash)",
        );
    }

    async fn refresh_lock_table_scenario() {
        // Simulate sibling tests of the same process that hold table entries
        // (`refresh_cache_if_due` holds one for the length of a refresh). With
        // more than REFRESH_LOCK_OVERFLOW_STRIPES of them, a fill that LOCKED
        // every id would put two ids on one overflow stripe (pigeonhole) and
        // deadlock deterministically. The fill below does not lock, so it
        // cannot.
        let siblings: Vec<_> = (0..(REFRESH_LOCK_OVERFLOW_STRIPES + 6))
            .map(|i| {
                let mut bytes = [0u8; 32];
                bytes[0] = 0x41;
                bytes[1..9].copy_from_slice(&(i as u64).to_be_bytes());
                let id = ContractInstanceId::new(bytes);
                (id, refresh_lock_for(&id))
            })
            .collect();
        for (id, _) in &siblings {
            assert!(
                CONTRACT_REFRESH_LOCKS.contains_key(id),
                "a simulated sibling must actually occupy a table entry"
            );
        }
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3c;
        let held_id = ContractInstanceId::new(bytes);
        // Held as an `Arc` clone, not a locked guard: see the fill loop below.
        let held_lock = refresh_lock_for(&held_id);
        assert!(
            CONTRACT_REFRESH_LOCKS.contains_key(&held_id),
            "the held lock must be in the table"
        );

        let sprayed: Vec<_> = (0..(MAX_REFRESH_LOCKS + 64))
            .map(|i| {
                let mut bytes = [0u8; 32];
                bytes[0] = 0x3d;
                bytes[1..9].copy_from_slice(&(i as u64).to_be_bytes());
                ContractInstanceId::new(bytes)
            })
            .collect();
        for id in &sprayed {
            drop(acquire_refresh_lock(id).await);
        }

        assert!(
            CONTRACT_REFRESH_LOCKS.len() <= MAX_REFRESH_LOCKS,
            "a spray of unknown keys must not grow the refresh-lock table past \
             its cap, got {}",
            CONTRACT_REFRESH_LOCKS.len()
        );
        let survivor = CONTRACT_REFRESH_LOCKS
            .get(&held_id)
            .map(|entry| entry.clone())
            .expect("a held refresh lock must survive the prune");
        assert!(
            Arc::ptr_eq(&held_lock, &survivor),
            "the prune must keep the SAME mutex a task is holding, not replace \
             it — a replacement lets two refreshers for one contract run at once"
        );

        // Now fill the table with locks that are HELD (an `Arc` clone keeps
        // `strong_count > 1`, which is all the prune looks at), so the prune
        // can reclaim nothing and a newcomer has to take the overflow path.
        //
        // The mutexes are deliberately NOT locked. Once sibling tests hold
        // entries, some of this loop's ids would be handed an overflow stripe,
        // and two of them can share one; awaiting a tokio mutex this task
        // already holds is a self-deadlock production never reaches (one lock
        // per task). Fill until a new id is refused admission (the prune
        // has nothing left to reclaim) rather than for a fixed count, so
        // leftover unheld entries and any number of held sibling entries only
        // change how many ids fit, not whether the loop ends. The assertions
        // after the loop use the id that was actually refused, so a real
        // sibling freeing an entry afterwards cannot make them race.
        let mut held = Vec::with_capacity(MAX_REFRESH_LOCKS);
        let mut held_ids = Vec::with_capacity(MAX_REFRESH_LOCKS);
        let mut i = 0u64;
        let (refused_id, refused_lock) = loop {
            assert!(
                i <= 2 * MAX_REFRESH_LOCKS as u64,
                "the refresh-lock table never filled; is something removing entries?"
            );
            let mut bytes = [0u8; 32];
            bytes[0] = 0x3f;
            bytes[1..9].copy_from_slice(&i.to_be_bytes());
            let id = ContractInstanceId::new(bytes);
            i += 1;
            let lock = refresh_lock_for(&id);
            if !CONTRACT_REFRESH_LOCKS.contains_key(&id) {
                // Not admitted: the prune found nothing left to reclaim, so
                // the table is full of held entries (`lock` is an overflow
                // stripe).
                break (id, lock);
            }
            held.push(lock);
            held_ids.push(id);
        };
        assert!(
            CONTRACT_REFRESH_LOCKS.len() <= MAX_REFRESH_LOCKS,
            "the refresh-lock table exceeded its cap, got {}",
            CONTRACT_REFRESH_LOCKS.len()
        );
        // Slack for real siblings holding entries; catches a cap lowered well
        // below MAX_REFRESH_LOCKS, which would otherwise refuse early.
        assert!(
            held.len() + siblings.len() + 1 >= MAX_REFRESH_LOCKS - 64,
            "the table refused admission after only {} held entries; is the cap \
             below MAX_REFRESH_LOCKS?",
            held.len()
        );
        assert!(
            Arc::ptr_eq(&refused_lock, &overflow_refresh_lock(&refused_id)),
            "the full-table path must hand out the contract's overflow stripe"
        );
        let again = refresh_lock_for(&refused_id);
        // Skip only if a real sibling freed an entry in the instant since the
        // refusal, which legitimately admits the id.
        if !CONTRACT_REFRESH_LOCKS.contains_key(&refused_id) {
            assert!(
                Arc::ptr_eq(&refused_lock, &again),
                "two callers for one contract must still meet on the same mutex \
                 when the table is full, or the overflow path silently stops \
                 coalescing every request at once"
            );
        }
        drop(again);
        drop(refused_lock);

        drop(held_lock);
        drop(held);

        // `CONTRACT_REFRESH_LOCKS` is process-global and `cargo test` runs these
        // threads in ONE process, so leaving thousands of entries behind would
        // push a sibling test's `acquire_refresh_lock` toward the overflow
        // stripes and change what it measures. Nextest would never show it (one
        // process per test) — see `.claude/rules/testing.md`.
        for (id, _) in &siblings {
            CONTRACT_REFRESH_LOCKS.remove(id);
        }
        for id in sprayed.iter().chain(held_ids.iter()) {
            CONTRACT_REFRESH_LOCKS.remove(id);
        }
        CONTRACT_REFRESH_LOCKS.remove(&held_id);
        CONTRACT_REFRESH_LOCKS.remove(&refused_id);
    }

    /// #3977-interaction regression for the cold/warm split: a WARM-but-stale
    /// cache for an UNSUBSCRIBED, UNHOSTED contract must still refresh. Only a
    /// cold fetch is speculative, so a warm-but-stale refresh issues its GET
    /// without claiming a permit and without a presence query — even though the
    /// contract is not currently "known". A warm on-disk cache already proves
    /// the node legitimately fetched this contract before, so refreshing it to
    /// pick up a republish (#3977) is not the random-key amplification vector.
    /// Without this split the handler would hold warm refreshes behind the
    /// speculative bound and serve a stale bundle whenever it was saturated.
    #[tokio::test]
    async fn warm_but_stale_refreshes_without_presence_gate() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3a;
        bytes[1] = 0x4b;
        let instance_id = ContractInstanceId::new(bytes);
        clear_cache(&instance_id).await;

        // Warm but unreconciled cache (hash present, no refresh timer ⇒ due).
        let cache_dir = contract_web_path(&instance_id);
        tokio::fs::create_dir_all(&cache_dir).await.unwrap();
        tokio::fs::write(state_hash_path(&instance_id), 0u64.to_be_bytes())
            .await
            .unwrap();

        let (sender, mut rx) = request_channel();
        let handler = tokio::spawn(async move {
            refresh_cache_if_due(instance_id, &sender, &test_webapp_cache())
                .await
                .map(|_| ())
        });

        // The FIRST message must be the fetch's NewConnection — NOT a presence
        // query. `expect_fetch_pair` (the warm variant) asserts exactly that:
        // it would mis-parse a NodeDiagnostics query as the fetch NewConnection
        // and the subsequent Get assertion would fail.
        expect_fetch_pair(&mut rx, instance_id).await;

        handler.abort();
        clear_cache(&instance_id).await;
    }

    /// Companion to `variable_content_triggers_fetch_on_cache_miss`: when the
    /// hash file is present AND the contract was reconciled within the refresh
    /// TTL, the handler must NOT issue a fetch. This pins the cache-hit fast
    /// path and prevents a regression where every subpath request re-fetches.
    #[tokio::test]
    async fn variable_content_skips_fetch_when_cache_present_and_fresh() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3a;
        bytes[1] = 0x41;
        let instance_id = ContractInstanceId::new(bytes);
        let key = instance_id.to_string();
        clear_cache(&instance_id).await;

        // Prime the cache marker and a served file.
        let cache_dir = contract_web_path(&instance_id);
        tokio::fs::create_dir_all(&cache_dir).await.unwrap();
        tokio::fs::write(cache_dir.join("image.jpg"), b"fake-jpeg-bytes")
            .await
            .unwrap();
        tokio::fs::write(state_hash_path(&instance_id), 0u64.to_be_bytes())
            .await
            .unwrap();
        // Mark the contract as just-reconciled so it falls inside the TTL window.
        CONTRACT_CACHE_REFRESH.insert(instance_id, Instant::now());

        let (sender, mut rx) = request_channel();
        let result = variable_content(
            key.clone(),
            format!("/v1/contract/web/{key}/image.jpg"),
            ApiVersion::V1,
            sender,
            &test_webapp_cache(),
        )
        .await;

        let response = result.expect("warm-cache request must succeed");
        let body = response_body(response).await;
        assert_eq!(
            body, "fake-jpeg-bytes",
            "warm-cache path must serve the primed file byte-for-byte"
        );
        assert!(
            rx.try_recv().is_err(),
            "fresh-cache path must not send any NewConnection/Get on the channel"
        );

        // Clean up last so a failed assertion above doesn't leave residue
        // that flips the next run's cold-cache check into warm-cache state.
        clear_cache(&instance_id).await;
    }

    /// Regression for the SUB0PT1MAL/cirro CORS report (2026-07-29): an asset
    /// whose (decoded) filename contains a space must be SERVED, not rejected.
    ///
    /// The browser requests `.../my%20image.png`; axum decodes the wildcard to
    /// `my image.png`; the caller rebuilds `/v1/contract/web/{key}/my image.png`
    /// and passes it here. The old code re-parsed that as an `axum::http::Uri`,
    /// which fails on the space with a 400 — and because the sandboxed iframe's
    /// subresource fetch has a null origin, the CORS-less 400 surfaced to the
    /// app as an opaque "CORS error". The fix strips the prefix textually, so
    /// the space survives and the file is served byte-for-byte.
    #[tokio::test]
    async fn variable_content_serves_asset_with_space_in_filename() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3a;
        bytes[1] = 0x50;
        let instance_id = ContractInstanceId::new(bytes);
        let key = instance_id.to_string();
        clear_cache(&instance_id).await;

        let cache_dir = contract_web_path(&instance_id);
        tokio::fs::create_dir_all(&cache_dir).await.unwrap();
        tokio::fs::write(cache_dir.join("my image.png"), b"png-bytes-here")
            .await
            .unwrap();
        tokio::fs::write(state_hash_path(&instance_id), 0u64.to_be_bytes())
            .await
            .unwrap();
        CONTRACT_CACHE_REFRESH.insert(instance_id, Instant::now());

        let (sender, _rx) = request_channel();
        let response = variable_content(
            key.clone(),
            // The reconstructed path carries the DECODED space, exactly as the
            // caller builds it from axum's `{*path}` wildcard.
            format!("/v1/contract/web/{key}/my image.png"),
            ApiVersion::V1,
            sender,
            &test_webapp_cache(),
        )
        .await
        .expect("a spaced filename must not be rejected as an invalid URI")
        .into_response();

        assert_eq!(
            response.status(),
            axum::http::StatusCode::OK,
            "asset with a space in its name must serve 200, not 400"
        );
        let body = response_body(response).await;
        assert_eq!(body, "png-bytes-here", "must serve the primed file bytes");

        clear_cache(&instance_id).await;
    }

    /// Regression for #5718: a warm, fresh cache that simply does not contain
    /// the requested asset must answer 404, never 500.
    ///
    /// The contract is cached (so no fetch is attempted) and the sibling file
    /// exists, so the ONLY reason this request fails is that `missing.png` is
    /// not there — which is Not Found, not a node fault. A 500 here would be
    /// wrong for browsers, caches and programmatic clients alike, and it would
    /// put an OS error string on a node-origin page.
    ///
    /// This one passes against tower-http 0.7.0, whose `ServeFile::try_call`
    /// performed the mapping for us. It is load-bearing from 0.7.1 onward,
    /// which propagates the I/O error instead (see `asset_is_missing`) — it
    /// fails on the dependency bump without the fix in `variable_content`.
    #[tokio::test]
    async fn variable_content_404s_for_a_missing_asset() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3a;
        bytes[1] = 0x57;
        let instance_id = ContractInstanceId::new(bytes);
        let key = instance_id.to_string();
        clear_cache(&instance_id).await;

        let cache_dir = contract_web_path(&instance_id);
        tokio::fs::create_dir_all(&cache_dir).await.unwrap();
        // A sibling that DOES exist, so a failure here cannot be "the cache
        // directory was never populated".
        tokio::fs::write(cache_dir.join("present.png"), b"present")
            .await
            .unwrap();
        tokio::fs::write(state_hash_path(&instance_id), 0u64.to_be_bytes())
            .await
            .unwrap();
        CONTRACT_CACHE_REFRESH.insert(instance_id, Instant::now());

        let (sender, _rx) = request_channel();
        let response = variable_content(
            key.clone(),
            format!("/v1/contract/web/{key}/missing.png"),
            ApiVersion::V1,
            sender,
            &test_webapp_cache(),
        )
        .await
        .expect("a missing asset must resolve to a response, not an error")
        .into_response();

        assert_eq!(
            response.status(),
            axum::http::StatusCode::NOT_FOUND,
            "a missing asset must 404, not 500 (#5718)"
        );
        // A 404 is cacheable by default where the 500 it replaces was not, and
        // this one can mean "not fetched YET" (saturated lane / fail-closed),
        // so a browser must not remember it and strand the app once the bundle
        // unpacks.
        assert_eq!(
            response
                .headers()
                .get(axum::http::header::CACHE_CONTROL)
                .and_then(|v| v.to_str().ok()),
            Some("no-store"),
            "the asset 404 must not be cacheable (#5718)"
        );

        clear_cache(&instance_id).await;
    }

    /// `ENOTDIR` is a miss, not a node fault: `app.js/anything` asks for a
    /// path under a regular file, which cannot exist.
    ///
    /// This pins the `ErrorKind::NotADirectory` arm of `asset_is_missing`,
    /// which replaced a `#[cfg(unix)]` raw-errno-20 check. Without that arm the
    /// request renders 500 with the OS error string.
    #[tokio::test]
    async fn variable_content_404s_for_a_path_under_a_file() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3a;
        bytes[1] = 0x59;
        let instance_id = ContractInstanceId::new(bytes);
        let key = instance_id.to_string();
        clear_cache(&instance_id).await;

        let cache_dir = contract_web_path(&instance_id);
        tokio::fs::create_dir_all(&cache_dir).await.unwrap();
        tokio::fs::write(cache_dir.join("app.js"), b"console.log('hi');")
            .await
            .unwrap();
        tokio::fs::write(state_hash_path(&instance_id), 0u64.to_be_bytes())
            .await
            .unwrap();
        CONTRACT_CACHE_REFRESH.insert(instance_id, Instant::now());

        let (sender, _rx) = request_channel();
        let response = variable_content(
            key.clone(),
            format!("/v1/contract/web/{key}/app.js/nested.png"),
            ApiVersion::V1,
            sender,
            &test_webapp_cache(),
        )
        .await
        .expect("a path under a regular file must resolve to a response")
        .into_response();

        assert_eq!(
            response.status(),
            axum::http::StatusCode::NOT_FOUND,
            "ENOTDIR must 404, not 500 (#5718)"
        );
        assert_eq!(
            response
                .headers()
                .get(axum::http::header::CACHE_CONTROL)
                .and_then(|v| v.to_str().ok()),
            Some("no-store"),
            "the ENOTDIR 404 must not be cacheable either (#5718)"
        );

        clear_cache(&instance_id).await;
    }

    /// A `PermissionDenied` asset must be byte-for-byte indistinguishable from
    /// an ordinary missing one: `asset_missing_response`'s doc comment says
    /// "it is not a caller's business which unreadable files exist inside a
    /// contract's cache directory", but nothing before this test actually
    /// exercised that branch, so the claim was unverified (Codex/skeptical
    /// review of #5721 flagged the gap). This locks the response status,
    /// headers and body so a future change cannot let the two cases diverge
    /// and leak "this one exists but I can't read it" to a remote caller.
    ///
    /// Unix-only: `PermissionDenied` from a 0o000 file requires POSIX
    /// permission bits and is meaningless as a concept for the process owner
    /// on some other platforms (notably: root can read anything regardless of
    /// mode, so this would be flaky under a root test runner too — CI here
    /// does not run as root).
    #[cfg(unix)]
    #[tokio::test]
    async fn variable_content_404s_identically_for_a_permission_denied_asset() {
        use std::os::unix::fs::PermissionsExt;

        let mut bytes = [0u8; 32];
        bytes[0] = 0x3a;
        bytes[1] = 0x5a;
        let instance_id = ContractInstanceId::new(bytes);
        let key = instance_id.to_string();
        clear_cache(&instance_id).await;

        let cache_dir = contract_web_path(&instance_id);
        tokio::fs::create_dir_all(&cache_dir).await.unwrap();
        let asset_path = cache_dir.join("secret.png");
        tokio::fs::write(&asset_path, b"unreadable").await.unwrap();
        tokio::fs::set_permissions(&asset_path, std::fs::Permissions::from_mode(0o000))
            .await
            .unwrap();
        tokio::fs::write(state_hash_path(&instance_id), 0u64.to_be_bytes())
            .await
            .unwrap();
        CONTRACT_CACHE_REFRESH.insert(instance_id, Instant::now());

        let (sender, _rx) = request_channel();
        let response = variable_content(
            key.clone(),
            format!("/v1/contract/web/{key}/secret.png"),
            ApiVersion::V1,
            sender,
            &test_webapp_cache(),
        )
        .await
        .expect("an unreadable asset must resolve to a response, not an error")
        .into_response();

        assert_eq!(
            response.status(),
            axum::http::StatusCode::NOT_FOUND,
            "PermissionDenied must 404, not 500 or 403 — it must not confirm the file exists"
        );
        assert_eq!(
            response
                .headers()
                .get(axum::http::header::CACHE_CONTROL)
                .and_then(|v| v.to_str().ok()),
            Some("no-store"),
            "must carry the same Cache-Control as every other asset 404 (#5718)"
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("reading the 404 body must not fail");
        assert!(
            body.is_empty(),
            "the response body must not differ from an ordinary miss either"
        );

        // Restore permissions so the temp dir can be cleaned up.
        tokio::fs::set_permissions(&asset_path, std::fs::Permissions::from_mode(0o644))
            .await
            .unwrap();
        clear_cache(&instance_id).await;
    }

    /// Regression for #5718, the half that is broken in released builds: a
    /// missing `.js` asset must 404 too.
    ///
    /// `variable_content` handles `.js` in its own branch — it reads the file
    /// with `tokio::fs::read_to_string` so it can rewrite root-relative asset
    /// paths — so it never went through `ServeFile` and never inherited the
    /// dependency's missing-file mapping. Every missing `.js` answered
    /// `500 Internal Server Error` with `"No such file or directory (os error
    /// 2)"`, independent of any dependency version. A Dioxus bundle referencing
    /// a script that failed to unpack is exactly this case.
    #[tokio::test]
    async fn variable_content_404s_for_a_missing_js_asset() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3a;
        bytes[1] = 0x58;
        let instance_id = ContractInstanceId::new(bytes);
        let key = instance_id.to_string();
        clear_cache(&instance_id).await;

        let cache_dir = contract_web_path(&instance_id);
        tokio::fs::create_dir_all(&cache_dir).await.unwrap();
        // A `.js` that DOES exist and takes the same rewrite branch, so this
        // test cannot pass merely because the branch is unreachable.
        tokio::fs::write(cache_dir.join("present.js"), b"console.log('hi');")
            .await
            .unwrap();
        tokio::fs::write(state_hash_path(&instance_id), 0u64.to_be_bytes())
            .await
            .unwrap();
        CONTRACT_CACHE_REFRESH.insert(instance_id, Instant::now());

        let (sender, _rx) = request_channel();
        let present = variable_content(
            key.clone(),
            format!("/v1/contract/web/{key}/present.js"),
            ApiVersion::V1,
            sender.clone(),
            &test_webapp_cache(),
        )
        .await
        .expect("the primed script must serve")
        .into_response();
        assert_eq!(
            present.status(),
            axum::http::StatusCode::OK,
            "the rewrite branch must still serve a script that IS present"
        );

        let response = variable_content(
            key.clone(),
            format!("/v1/contract/web/{key}/missing.js"),
            ApiVersion::V1,
            sender,
            &test_webapp_cache(),
        )
        .await
        .expect("a missing script must resolve to a response, not an error")
        .into_response();

        assert_eq!(
            response.status(),
            axum::http::StatusCode::NOT_FOUND,
            "a missing .js must 404, not 500 (#5718)"
        );

        clear_cache(&instance_id).await;
    }

    /// A cached `.js` file bigger than the rewrite bound (which a cache written
    /// before the unpack limits can hold, e.g. a sparse file) must not be read
    /// into memory. A sparse file keeps the test from writing real bytes.
    #[tokio::test]
    async fn variable_content_refuses_to_read_an_oversized_js_file() {
        // A random id: the cache and refresh timers are process-global, so a
        // fixed id could collide with another test under plain `cargo test`.
        let instance_id = ContractInstanceId::new(rand::random::<[u8; 32]>());
        let key = instance_id.to_string();
        clear_cache(&instance_id).await;

        let cache_dir = contract_web_path(&instance_id);
        tokio::fs::create_dir_all(&cache_dir).await.unwrap();
        let big = std::fs::File::create(cache_dir.join("big.js")).unwrap();
        big.set_len(MAX_REWRITTEN_ASSET_BYTES + 1).unwrap();
        tokio::fs::write(state_hash_path(&instance_id), 0u64.to_be_bytes())
            .await
            .unwrap();
        CONTRACT_CACHE_REFRESH.insert(instance_id, Instant::now());

        let (sender, _rx) = request_channel();
        let result = variable_content(
            key.clone(),
            format!("/v1/contract/web/{key}/big.js"),
            ApiVersion::V1,
            sender,
            &test_webapp_cache(),
        )
        .await;

        assert!(
            matches!(result, Err(ref e) if format!("{e:?}").contains("byte limit")),
            "an oversized .js must be refused, got {:?}",
            result.as_ref().map(|_| "a response")
        );
        clear_cache(&instance_id).await;
    }

    #[tokio::test]
    async fn sandbox_content_body_refuses_to_read_an_oversized_page() {
        let dir = tempfile::tempdir().unwrap();
        let big = std::fs::File::create(dir.path().join("index.html")).unwrap();
        big.set_len(MAX_REWRITTEN_ASSET_BYTES + 1).unwrap();

        let result = sandbox_content_body(dir.path(), "key", ApiVersion::V1, "index.html").await;
        assert!(
            matches!(result, Err(WebSocketApiError::NodeError { .. })),
            "an oversized page must be refused"
        );

        // Exactly at the bound is still served. Zero bytes are valid UTF-8, so
        // the only thing that can refuse this file is the size check.
        let at_limit = std::fs::File::create(dir.path().join("ok.html")).unwrap();
        at_limit.set_len(MAX_REWRITTEN_ASSET_BYTES).unwrap();
        let result = sandbox_content_body(dir.path(), "key", ApiVersion::V1, "ok.html").await;
        assert!(result.is_ok(), "a page at the bound must still be served");
    }

    #[tokio::test]
    async fn read_file_bounded_enforces_the_limit_on_bytes_read() {
        let dir = tempfile::tempdir().unwrap();
        let exact = dir.path().join("exact");
        std::fs::write(&exact, [1u8; 10]).unwrap();
        assert_eq!(read_file_bounded(&exact, 10).await.unwrap().len(), 10);
        assert!(read_file_bounded(&exact, 9).await.is_err());

        let sparse = dir.path().join("sparse");
        std::fs::File::create(&sparse)
            .unwrap()
            .set_len(1 << 40)
            .unwrap();
        assert!(read_file_bounded(&sparse, 1024 * 1024).await.is_err());
    }

    /// Only a `Refused` reason reaches the 400 body. An I/O error can name a
    /// local path (the webapp cache dir), and the body is served at the node's
    /// origin, hosted nodes included, so it must stay generic.
    #[test]
    fn unpack_failed_message_shows_refusals_but_not_io_errors() {
        let refused = unpack_failed_message(
            "KEY",
            &WebContractError::Refused("the website unpacks to more than 1.0 MiB".into()),
        );
        assert_eq!(
            refused,
            format!("{UNPACK_FAILED_PREFIX}KEY: the website unpacks to more than 1.0 MiB")
        );

        let leaky_path = "/home/someone/.cache/freenet/webapp_cache/KEY: disk full";
        for err in [
            WebContractError::StoringError(std::io::Error::other(leaky_path)),
            WebContractError::UnpackingError(anyhow::anyhow!(leaky_path)),
        ] {
            assert_eq!(
                unpack_failed_message("KEY", &err),
                format!("{UNPACK_FAILED_PREFIX}KEY"),
                "{err:?} must not reach the body"
            );
        }
    }

    /// The backstop on the reason's length holds even for a `Refused` built
    /// somewhere that forgot to bound its archive-controlled parts.
    #[test]
    fn unpack_failed_message_bounds_the_reason() {
        let body = unpack_failed_message("KEY", &WebContractError::Refused("x".repeat(1_000_000)));
        assert!(
            body.len() < UNPACK_FAILED_PREFIX.len() + REFUSAL_REASON_MAX_CHARS + 16,
            "body is {} bytes",
            body.len()
        );
        assert!(body.ends_with("..."), "{body}");

        // Counted in characters, cut on a character boundary: a byte slice
        // would panic mid-character here.
        let cjk = "\u{5b57}".repeat(10_000);
        let body = unpack_failed_message("KEY", &WebContractError::Refused(cjk));
        let reason = body
            .strip_prefix(&format!("{UNPACK_FAILED_PREFIX}KEY: "))
            .expect("prefix");
        assert_eq!(reason.chars().count(), REFUSAL_REASON_MAX_CHARS + 3);
        assert!(reason.ends_with("..."), "{reason}");

        // Exactly at the cap: passed whole, no cut marker.
        let exact = "y".repeat(REFUSAL_REASON_MAX_CHARS);
        let body = unpack_failed_message("KEY", &WebContractError::Refused(exact.clone()));
        assert_eq!(body, format!("{UNPACK_FAILED_PREFIX}KEY: {exact}"));
    }

    /// The reason carries archive-controlled text (an entry path) to a page
    /// served at the node's origin. It must arrive HTML-escaped from a real
    /// unpack through [`unpack_error`] (what `unpack_if_stale` returns) and
    /// `into_response`, not only in hand-built errors. The handler wiring and
    /// the negative-cache replay are covered by
    /// `a_refused_archive_is_not_fetched_or_unpacked_again_within_the_window`.
    #[tokio::test]
    async fn a_refusal_naming_a_hostile_file_is_escaped_in_the_response() {
        let name = "<img src=x onerror=alert(1)>.bin";
        let size = super::super::app_packaging::MAX_UNPACKED_FILE_BYTES + 1;
        // Header only: the size check runs on the header, before any data.
        let mut archive = tar::Builder::new(std::io::Cursor::new(Vec::new()));
        let mut header = tar::Header::new_gnu();
        header.set_size(size);
        header.set_mode(0o644);
        archive
            .append_data(&mut header, name, std::io::empty())
            .unwrap();
        let mut web = WebApp::from_data(Vec::new(), archive).unwrap();
        let err = web
            .unpack(tempfile::tempdir().unwrap().path())
            .expect_err("premise: the archive is refused");
        let response = unpack_error("KEY", &err).into_response();
        assert_eq!(response.status(), axum::http::StatusCode::BAD_REQUEST);
        let raw = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body = String::from_utf8_lossy(&raw);
        assert!(!body.contains("<img "), "markup survived: {body}");
        assert!(
            body.contains("&lt;img src=x"),
            "the name must survive, escaped: {body}"
        );
    }

    /// A crafted duplicate entry fails during extraction as an
    /// `UnpackingError`, which `UnpackNegativeCache` caches per
    /// `(ContractInstanceId, state_hash)` and `unpack_error` maps to a
    /// recordable refusal (`InvalidParam` with `UNPACK_FAILED_PREFIX`),
    /// preventing a hostile archive from being re-extracted on every request.
    /// The body stays generic so internal details are never leaked.
    #[test]
    fn an_archive_failing_inside_unpack_in_is_still_a_cached_refusal() {
        let mut archive = tar::Builder::new(std::io::Cursor::new(Vec::new()));
        for _ in 0..2 {
            let mut header = tar::Header::new_gnu();
            header.set_size(1);
            header.set_mode(0o644);
            archive
                .append_data(&mut header, "dup.txt", &b"x"[..])
                .unwrap();
        }
        let mut web = WebApp::from_data(Vec::new(), archive).unwrap();
        let err = web
            .unpack(tempfile::tempdir().unwrap().path())
            .expect_err("premise: the duplicate entry is refused");
        assert!(
            matches!(err, WebContractError::UnpackingError(_)),
            "premise: a duplicate entry surfaces as UnpackingError, got {err:?}"
        );
        assert!(matches!(
            unpack_error("KEY", &err),
            WebSocketApiError::InvalidParam { ref error_cause }
                if *error_cause == format!("{UNPACK_FAILED_PREFIX}KEY")
        ));
    }

    /// A contract whose state is a web archive holding one file over the unpack
    /// limit. Header only (the size check runs on the header, before any data
    /// is read), so it is a few hundred bytes whatever the limit.
    fn oversized_archive_contract_and_state(seed: &[u8]) -> (ContractContainer, WrappedState) {
        let limit = super::super::app_packaging::MAX_UNPACKED_FILE_BYTES + 1;
        let mut archive = tar::Builder::new(std::io::Cursor::new(Vec::new()));
        let mut header = tar::Header::new_gnu();
        header.set_size(limit);
        header.set_mode(0o644);
        archive
            .append_data(&mut header, "big.bin", std::io::empty())
            .unwrap();
        let packed = WebApp::from_data(Vec::new(), archive)
            .unwrap()
            .pack()
            .unwrap();
        let contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            Arc::new(ContractCode::from(seed.to_vec())),
            Parameters::from(vec![0]),
        )));
        (contract, WrappedState::new(packed))
    }

    /// A refused archive is a property of the contract's state, so it is
    /// recorded like a proven-absent contract: the second request replays the
    /// refusal without fetching (and so without unpacking) again.
    #[tokio::test]
    async fn a_refused_archive_is_not_fetched_or_unpacked_again_within_the_window() {
        let (contract, state) = oversized_archive_contract_and_state(&rand::random::<[u8; 16]>());
        let instance_id = *contract.key().id();
        clear_cache(&instance_id).await;
        CONTRACT_REFRESH_LOCKS.remove(&instance_id);

        let (sender, mut rx) = request_channel();
        let first = {
            let sender = sender.clone();
            tokio::spawn(async move {
                refresh_cache_if_due(instance_id, &sender, &test_webapp_cache()).await
            })
        };
        let callbacks = expect_fetch_pair_holding_callbacks(&mut rx, instance_id).await;
        callbacks
            .try_send(HostCallbackResult::Result {
                id: crate::client_events::ClientId::next(),
                result: Ok(HostResponse::ContractResponse(
                    ContractResponse::GetResponse {
                        key: contract.key(),
                        contract: Some(contract.clone()),
                        state,
                    },
                )),
                delegate_origin: None,
            })
            .expect("callback receiver live for the GetResponse");
        let first = tokio::time::timeout(std::time::Duration::from_secs(10), first)
            .await
            .expect("the first request must resolve")
            .expect("handler must not panic");
        // The body must say why, not only that it failed: the 0.2.161
        // media-site refusal reached its author as a bare "failed unpacking
        // contract: <key>".
        let first_cause = match &first {
            Err(WebSocketApiError::InvalidParam { error_cause }) => error_cause.clone(),
            other => panic!("premise: the oversized archive must be refused, got {other:?}"),
        };
        assert!(
            first_cause.contains("\"big.bin\"") && first_cause.contains("over this node's"),
            "the refusal must name the file and the limit, got {first_cause:?}"
        );
        while rx.try_recv().is_ok() {}

        let second = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            refresh_cache_if_due(instance_id, &sender, &test_webapp_cache()),
        )
        .await
        .expect("the second request must resolve, not queue behind a refetch");
        assert!(
            matches!(second, Err(WebSocketApiError::InvalidParam { ref error_cause })
                if *error_cause == first_cause),
            "the refusal must be replayed with the same reason, got {second:?}"
        );
        assert!(
            rx.try_recv().is_err(),
            "a refused archive must not be fetched again inside the window"
        );

        CONTRACT_REFRESH_LOCKS.remove(&instance_id);
        clear_cache(&instance_id).await;
    }

    /// With every unpack slot taken, a further unpack queues instead of
    /// writing to disk, and starts once a slot frees.
    #[tokio::test]
    async fn unpacks_queue_when_the_node_wide_limit_is_reached() {
        let (contract, state) = webapp_contract_and_state(&rand::random::<[u8; 16]>());
        let instance_id = *contract.key().id();
        let root = tempfile::tempdir().expect("tempdir");
        let webapp_cache = WebappCache {
            unpacks: Arc::new(Semaphore::new(1)),
            ..cache(root.path(), u64::MAX)
        };
        clear_cache(&instance_id).await;

        // The test gate sits AFTER the slot acquisition, so `started` firing
        // means the unpack got its slot.
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Semaphore::new(1));
        UNPACK_TEST_GATES.insert(instance_id, (started.clone(), release));

        let slot = webapp_cache
            .unpacks
            .clone()
            .try_acquire_owned()
            .expect("the only slot is free");
        let task = tokio::spawn({
            let webapp_cache = webapp_cache.clone();
            async move { unpack_if_stale(&contract, state.as_ref(), &webapp_cache).await }
        });

        assert!(
            tokio::time::timeout(Duration::from_millis(300), started.notified())
                .await
                .is_err(),
            "an unpack started while every slot was taken"
        );
        assert!(
            !webapp_cache
                .entry_dir(&instance_id)
                .join("index.html")
                .exists(),
            "an unpack wrote to disk while every slot was taken"
        );

        drop(slot);
        tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .expect("the queued unpack must run once a slot frees")
            .expect("join")
            .expect("unpack succeeds");
        assert!(
            webapp_cache
                .entry_dir(&instance_id)
                .join("index.html")
                .exists()
        );
        assert_eq!(
            webapp_cache.unpacks.available_permits(),
            1,
            "the slot must be returned when the unpack finishes"
        );
        UNPACK_TEST_GATES.remove(&instance_id);
        clear_cache(&instance_id).await;
    }

    /// Dropping `unpack_if_stale` mid-unpack (a client disconnect) must not
    /// release the per-contract lock while the unpack is still writing: the
    /// next request would otherwise `remove_dir_all` and unpack into the same
    /// directory concurrently.
    #[tokio::test]
    async fn dropping_unpack_if_stale_mid_unpack_keeps_the_lock_until_it_finishes() {
        // A valid archive big enough that the unpack is still running when the
        // future is dropped.
        let len = 30 * 1024 * 1024;
        let mut archive = tar::Builder::new(std::io::Cursor::new(Vec::new()));
        let mut header = tar::Header::new_gnu();
        header.set_size(len);
        header.set_mode(0o644);
        header.set_cksum();
        archive
            .append_data(
                &mut header,
                "big.bin",
                std::io::Read::take(std::io::repeat(0), len),
            )
            .unwrap();
        let big_state = WrappedState::new(
            WebApp::from_data(Vec::new(), archive)
                .unwrap()
                .pack()
                .unwrap(),
        );
        let (contract, small_state) = webapp_contract_and_state(&rand::random::<[u8; 16]>());
        let instance_id = *contract.key().id();
        let root = tempfile::tempdir().expect("tempdir");
        let webapp_cache = cache(root.path(), u64::MAX);
        clear_cache(&instance_id).await;

        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        UNPACK_TEST_GATES.insert(instance_id, (started.clone(), release.clone()));

        let mut first = Box::pin(unpack_if_stale(
            &contract,
            big_state.as_ref(),
            &webapp_cache,
        ));
        let entry_dir = webapp_cache.entry_dir(&instance_id);
        // Poll the future until the detached unpack reports it has started and
        // is parked at the gate, then drop the future.
        tokio::select! {
            result = &mut first => panic!("the unpack finished before it was dropped: {result:?}"),
            () = started.notified() => {}
        }
        drop(first);

        assert!(
            try_acquire_cache_lock(&instance_id).is_none(),
            "the lock was released while the unpack was still running"
        );

        // Let the parked unpack run; a second request waits for it to finish and
        // then replaces it.
        release.add_permits(1);
        UNPACK_TEST_GATES.remove(&instance_id);
        unpack_if_stale(&contract, small_state.as_ref(), &webapp_cache)
            .await
            .expect("the second unpack must succeed");
        assert!(entry_dir.join("index.html").exists());
        assert!(
            !entry_dir.join("big.bin").exists(),
            "the two unpacks interleaved"
        );
        assert_eq!(
            std::fs::read(webapp_cache.hash_path(&instance_id)).unwrap(),
            hash_state(small_state.as_ref()).to_be_bytes()
        );
    }

    /// A cache entry whose hash was written by an earlier build (no format
    /// version in the hash) is not trusted: it is unpacked again.
    #[tokio::test]
    async fn an_old_format_cache_entry_is_unpacked_again() {
        use std::hash::Hasher;
        let (contract, state) = webapp_contract_and_state(&rand::random::<[u8; 16]>());
        let instance_id = *contract.key().id();
        let root = tempfile::tempdir().expect("tempdir");
        let webapp_cache = cache(root.path(), u64::MAX);
        clear_cache(&instance_id).await;

        let mut legacy = ahash::AHasher::default();
        legacy.write(state.as_ref());
        std::fs::create_dir_all(webapp_cache.entry_dir(&instance_id)).unwrap();
        std::fs::write(
            webapp_cache.entry_dir(&instance_id).join("stale.bin"),
            b"written by an earlier build",
        )
        .unwrap();
        std::fs::write(
            webapp_cache.hash_path(&instance_id),
            legacy.finish().to_be_bytes(),
        )
        .unwrap();

        unpack_if_stale(&contract, state.as_ref(), &webapp_cache)
            .await
            .expect("unpack must succeed");

        assert!(
            !webapp_cache
                .entry_dir(&instance_id)
                .join("stale.bin")
                .exists(),
            "the old entry must have been replaced"
        );
        assert!(
            webapp_cache
                .entry_dir(&instance_id)
                .join("index.html")
                .exists()
        );
        assert_eq!(
            std::fs::read(webapp_cache.hash_path(&instance_id)).unwrap(),
            hash_state(state.as_ref()).to_be_bytes()
        );
    }

    /// An archive that violates the unpack limits must not leave a directory or
    /// a state hash behind, including the hash of the entry it replaces: a hash
    /// with no directory reads as a warm cache that serves nothing.
    #[tokio::test]
    async fn rejected_archive_removes_the_old_entry_and_its_hash() {
        let (contract, state) = oversized_archive_contract_and_state(&[0xd7]);
        let instance_id = *contract.key().id();

        let root = tempfile::tempdir().expect("tempdir");
        let webapp_cache = cache(root.path(), u64::MAX);
        clear_cache(&instance_id).await;
        // A previously cached (older, valid) entry with its hash.
        std::fs::create_dir_all(webapp_cache.entry_dir(&instance_id)).unwrap();
        std::fs::write(
            webapp_cache.entry_dir(&instance_id).join("index.html"),
            b"old",
        )
        .unwrap();
        std::fs::write(webapp_cache.hash_path(&instance_id), 1u64.to_be_bytes()).unwrap();

        let result = unpack_if_stale(&contract, state.as_ref(), &webapp_cache).await;

        assert!(result.is_err(), "an oversized archive must be rejected");
        assert!(!webapp_cache.entry_dir(&instance_id).exists());
        assert!(!webapp_cache.hash_path(&instance_id).exists());
    }

    /// A cache written by a build without the unpack limits stores a hash that
    /// no longer matches, so it is unpacked again under the new rules instead
    /// of being trusted.
    #[test]
    fn state_hash_covers_the_cache_format() {
        use std::hash::Hasher;
        let state = b"some state";
        let mut legacy = ahash::AHasher::default();
        legacy.write(state);
        assert_ne!(
            hash_state(state),
            legacy.finish(),
            "caches written before the unpack limits must not match"
        );
    }

    /// Pins the `IsADirectory` (EISDIR) arm added to `asset_is_missing` in
    /// 24f06c4c: a bundle that contains a DIRECTORY literally named `app.js`
    /// (unusual, but the `.js` branch is a direct `tokio::fs::read_to_string`
    /// with no `metadata().is_dir()` guard, unlike `ServeFile`) must still
    /// 404, not 500. Flagged as untested by the automated rule review of
    /// #5721 — the classification arm existed with no regression test behind
    /// it.
    #[tokio::test]
    async fn variable_content_404s_for_a_js_path_that_is_a_directory() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3a;
        bytes[1] = 0x5b;
        let instance_id = ContractInstanceId::new(bytes);
        let key = instance_id.to_string();
        clear_cache(&instance_id).await;

        let cache_dir = contract_web_path(&instance_id);
        // `app.js` is a DIRECTORY, not a file — reading it as a file fails
        // with EISDIR, not ENOENT.
        tokio::fs::create_dir_all(cache_dir.join("app.js"))
            .await
            .unwrap();
        tokio::fs::write(state_hash_path(&instance_id), 0u64.to_be_bytes())
            .await
            .unwrap();
        CONTRACT_CACHE_REFRESH.insert(instance_id, Instant::now());

        let (sender, _rx) = request_channel();
        let response = variable_content(
            key.clone(),
            format!("/v1/contract/web/{key}/app.js"),
            ApiVersion::V1,
            sender,
            &test_webapp_cache(),
        )
        .await
        .expect("a directory named *.js must resolve to a response, not an error")
        .into_response();

        assert_eq!(
            response.status(),
            axum::http::StatusCode::NOT_FOUND,
            "EISDIR on the .js branch must 404, not 500"
        );
        assert_eq!(
            response
                .headers()
                .get(axum::http::header::CACHE_CONTROL)
                .and_then(|v| v.to_str().ok()),
            Some("no-store"),
            "must carry the same Cache-Control as every other asset 404 (#5718)"
        );

        clear_cache(&instance_id).await;
    }

    /// Regression for #5718, sibling handler: a missing HTML page must 404 too.
    ///
    /// `sandbox_content_body` serves the iframe's HTML and had the same defect
    /// as the `.js` branch of `variable_content` — and more pointedly, its
    /// error literally read `"Page not found: {page}"` while `errors.rs`
    /// rendered it as `500 Internal Server Error`. A deep link to a page that
    /// is not in the bundle is Not Found.
    ///
    /// Asserts the present page still serves, so this cannot pass by the
    /// handler being broken for everything.
    #[tokio::test]
    async fn sandbox_content_404s_for_a_missing_page() {
        let dir = tempfile::tempdir().expect("temp dir");
        let key = "3a59test";
        tokio::fs::write(
            dir.path().join("index.html"),
            "<html><body>hi</body></html>",
        )
        .await
        .unwrap();

        let present = sandbox_content_body(dir.path(), key, ApiVersion::V1, "index.html")
            .await
            .expect("the present page must serve");
        assert_eq!(
            present.status(),
            axum::http::StatusCode::OK,
            "a page that IS in the bundle must still serve 200"
        );
        // The Ok type widened from `Html<String>` to `Response`; the HTML
        // content type came from `Html`'s `IntoResponse` impl, so pin it.
        assert_eq!(
            present
                .headers()
                .get(axum::http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("text/html; charset=utf-8"),
            "the sandbox page must still be served as HTML"
        );

        let missing = sandbox_content_body(dir.path(), key, ApiVersion::V1, "nope.html")
            .await
            .expect("a missing page must resolve to a response, not an error");
        assert_eq!(
            missing.status(),
            axum::http::StatusCode::NOT_FOUND,
            "a missing HTML page must 404, not 500 (#5718)"
        );
        assert_eq!(
            missing
                .headers()
                .get(axum::http::header::CACHE_CONTROL)
                .and_then(|v| v.to_str().ok()),
            Some("no-store"),
            "a missing sandbox page's 404 must not be cacheable either (#5718)"
        );
    }

    /// A bundle that was never unpacked answers 404 rather than 500 — the
    /// cache directory itself is absent. `refresh_cache_if_due` runs before
    /// this and owns the "still propagating" answer, so this state means the
    /// fetch was skipped or produced nothing.
    #[tokio::test]
    async fn sandbox_content_404s_when_the_bundle_was_never_unpacked() {
        let dir = tempfile::tempdir().expect("temp dir");
        let absent = dir.path().join("no-such-contract-dir");

        let response = sandbox_content_body(&absent, "3a5atest", ApiVersion::V1, "index.html")
            .await
            .expect("an unpacked-bundle miss must resolve to a response, not an error");
        assert_eq!(
            response.status(),
            axum::http::StatusCode::NOT_FOUND,
            "an absent cache directory must 404, not 500 (#5718)"
        );
        assert_eq!(
            response
                .headers()
                .get(axum::http::header::CACHE_CONTROL)
                .and_then(|v| v.to_str().ok()),
            Some("no-store"),
            "an absent-bundle 404 must not be cacheable either (#5718)"
        );
    }

    /// A CORRUPTED cache root — an ancestor path component that should be a
    /// directory turns out to be a regular file — must still 404 rather than
    /// 500, via `structural_path_missing_response` rather than
    /// `asset_missing_response` (skeptical review of #5721: the base-directory
    /// canonicalize is a distinct call site from the leaf, and needs its own
    /// pin because it is reachable with a DIFFERENT io::Error kind mix than
    /// "bundle never unpacked" above — `NotADirectory`, not `NotFound`).
    #[tokio::test]
    async fn sandbox_content_404s_for_a_corrupted_cache_root() {
        let dir = tempfile::tempdir().expect("temp dir");
        // A regular file standing where a directory component is expected.
        let not_a_dir = dir.path().join("not-a-directory");
        tokio::fs::write(&not_a_dir, b"oops").await.unwrap();
        let corrupted_base = not_a_dir.join("contract-instance-id");

        let response =
            sandbox_content_body(&corrupted_base, "3a5btest", ApiVersion::V1, "index.html")
                .await
                .expect("a corrupted cache root must resolve to a response, not an error");
        assert_eq!(
            response.status(),
            axum::http::StatusCode::NOT_FOUND,
            "a corrupted cache root must 404, not 500 (#5718 follow-up)"
        );
        assert_eq!(
            response
                .headers()
                .get(axum::http::header::CACHE_CONTROL)
                .and_then(|v| v.to_str().ok()),
            Some("no-store"),
            "must carry the same Cache-Control as every other asset 404"
        );
    }

    /// Pins `sandbox_content_body`'s `File::open(&canonical_file)` error arm
    /// (flagged as untested by the automated rule review of #5721): every
    /// other test that reaches `sandbox_content_body`'s missing-asset paths
    /// fails earlier, at one of the two `canonicalize()` calls, so this arm
    /// — added for the TOCTOU race described in its own comment ("the file
    /// can go away between `canonicalize` and `open`") — had zero coverage.
    ///
    /// A literal delete-between-canonicalize-and-open race is not
    /// deterministically reproducible without adding test-only
    /// synchronization instrumentation to production code (the two calls are
    /// separated by a real cross-thread yield — `File::open` runs on the
    /// blocking pool — but nothing pins WHEN a concurrent deletion would land
    /// inside that window, so a test built on real timing would be
    /// inherently flaky). `PermissionDenied` reaches the exact same match arm
    /// through the exact same `asset_is_missing`/`asset_missing_response`
    /// classification, deterministically: the file resolves fine to a
    /// canonical path (so both `canonicalize()` calls succeed and the
    /// boundary check passes), and only the subsequent `open()` fails. That
    /// is the same class of "not a caller's business which unreadable files
    /// exist" case `asset_missing_response`'s own doc comment describes.
    #[cfg(unix)]
    #[tokio::test]
    async fn sandbox_content_404s_for_an_unreadable_page() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().expect("temp dir");
        let page_path = dir.path().join("secret.html");
        tokio::fs::write(&page_path, b"<html>shh</html>")
            .await
            .unwrap();
        tokio::fs::set_permissions(&page_path, std::fs::Permissions::from_mode(0o000))
            .await
            .unwrap();

        let response = sandbox_content_body(dir.path(), "3a5ctest", ApiVersion::V1, "secret.html")
            .await
            .expect("an unreadable page must resolve to a response, not an error");
        assert_eq!(
            response.status(),
            axum::http::StatusCode::NOT_FOUND,
            "PermissionDenied on File::open must 404, not 500 or 403"
        );
        assert_eq!(
            response
                .headers()
                .get(axum::http::header::CACHE_CONTROL)
                .and_then(|v| v.to_str().ok()),
            Some("no-store"),
            "must carry the same Cache-Control as every other asset 404"
        );

        // Restore permissions so the temp dir can be cleaned up.
        tokio::fs::set_permissions(&page_path, std::fs::Permissions::from_mode(0o644))
            .await
            .unwrap();
    }

    /// Security regression: a `../`-style traversal in the (decoded) asset path
    /// must NOT read a file outside the contract's cache directory.
    ///
    /// The overflow fallback must stay per-contract. When the lock table is
    /// full, giving each caller a private mutex would drop coalescing for every
    /// request at once — and a warm-but-stale refresh takes no speculative
    /// permit, so nothing else would bound the duplicate GETs that follow.
    /// Striping by contract id keeps two callers for one contract on one mutex.
    #[test]
    fn overflow_refresh_locks_are_shared_per_contract() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3e;
        let id = ContractInstanceId::new(bytes);
        bytes[1] = 0x01;
        let other = ContractInstanceId::new(bytes);

        assert!(
            Arc::ptr_eq(&overflow_refresh_lock(&id), &overflow_refresh_lock(&id)),
            "one contract must always land on the same overflow stripe, or the \
             overflow state stops coalescing anything"
        );
        // Not an assertion that these two differ — a hash collision is legal —
        // only that the stripes are actually distinguishing contracts at all.
        let distinct: std::collections::HashSet<_> = (0u8..64)
            .map(|i| {
                let mut bytes = [0u8; 32];
                bytes[0] = 0x3e;
                bytes[2] = i;
                Arc::as_ptr(&overflow_refresh_lock(&ContractInstanceId::new(bytes)))
            })
            .collect();
        assert!(
            distinct.len() > 1,
            "the overflow stripes must spread contracts, not funnel them onto one"
        );
        let _ = other;
    }

    /// The sandbox handler must refuse a traversal before fetching too. The
    /// sibling assertion for `variable_content`; without it, moving only ONE of
    /// the two checks back after the fetch passes the suite, and this path is
    /// reachable with an arbitrary key just like the other.
    #[tokio::test]
    async fn serve_sandbox_content_rejects_traversal_before_fetching() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3a;
        bytes[1] = 0x56;
        let instance_id = ContractInstanceId::new(bytes);
        let key = instance_id.to_string();
        // Cold cache: without the early check this request WOULD fetch.
        clear_cache(&instance_id).await;
        CONTRACT_REFRESH_LOCKS.remove(&instance_id);

        let (sender, mut rx) = request_channel();
        let err = serve_sandbox_content(
            key,
            ApiVersion::V1,
            Some("../../etc/hostname"),
            sender,
            &test_webapp_cache(),
        )
        .await
        .err()
        .expect("a traversal page path must be refused");
        assert!(
            matches!(err, WebSocketApiError::InvalidParam { .. }),
            "a traversal page path must be an invalid param, got: {err:?}"
        );
        assert!(
            rx.try_recv().is_err(),
            "a traversal page path must not reach the node at all — no fetch, \
             no permit spent"
        );

        CONTRACT_REFRESH_LOCKS.remove(&instance_id);
        clear_cache(&instance_id).await;
    }

    /// A traversal path must be refused BEFORE the speculative fetch, not
    /// after. Two things ride on the ordering: a request that can never resolve
    /// must not spend one of the node's speculative-fetch permits (a spray of
    /// `../` paths would otherwise deny the lane to real subresources), and the
    /// 400 must not be masked by whatever the fetch returns first — with the
    /// check after the fetch, a node error surfaced as a 500 instead
    /// (`web_subpages_error_response_carries_cors_header` caught exactly that).
    #[tokio::test]
    async fn variable_content_rejects_traversal_before_fetching() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3a;
        bytes[1] = 0x55;
        let instance_id = ContractInstanceId::new(bytes);
        let key = instance_id.to_string();
        // Cold cache: without the early check this request WOULD fetch.
        clear_cache(&instance_id).await;

        let (sender, mut rx) = request_channel();
        let result = variable_content(
            key.clone(),
            format!("/v1/contract/web/{key}/../../etc/hostname"),
            ApiVersion::V1,
            sender,
            &test_webapp_cache(),
        )
        .await;

        assert!(
            matches!(
                result.as_ref().map(|_| ()),
                Err(err) if matches!(err.as_ref(), WebSocketApiError::InvalidParam { .. })
            ),
            "a traversal path must be rejected as an invalid param"
        );
        assert!(
            rx.try_recv().is_err(),
            "a traversal path must not reach the node at all — no fetch, no \
             permit spent"
        );

        clear_cache(&instance_id).await;
    }

    /// `..%2f..%2f…` decodes to `../../…`; the old code joined it onto the cache
    /// dir with no containment check and served whatever it resolved to — an
    /// unauthenticated arbitrary local-file read, made cross-origin-readable by
    /// the sandbox `Access-Control-Allow-Origin: *` header. The guard rejects
    /// the escape.
    #[tokio::test]
    async fn variable_content_rejects_parent_dir_traversal() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3a;
        bytes[1] = 0x51;
        let instance_id = ContractInstanceId::new(bytes);
        let key = instance_id.to_string();
        clear_cache(&instance_id).await;

        // Warm cache so we get past the refresh gate, plus a "secret" file
        // planted one level ABOVE the entry dir (i.e. in the cache root) that a
        // successful `../` escape would expose.
        let cache_dir = contract_web_path(&instance_id);
        tokio::fs::create_dir_all(&cache_dir).await.unwrap();
        tokio::fs::write(state_hash_path(&instance_id), 0u64.to_be_bytes())
            .await
            .unwrap();
        CONTRACT_CACHE_REFRESH.insert(instance_id, Instant::now());
        let secret_name = format!("SECRET-{key}.txt");
        let secret_path = cache_dir.parent().unwrap().join(&secret_name);
        tokio::fs::write(&secret_path, b"TOP-SECRET").await.unwrap();

        let (sender, _rx) = request_channel();
        let result = variable_content(
            key.clone(),
            format!("/v1/contract/web/{key}/../{secret_name}"),
            ApiVersion::V1,
            sender,
            &test_webapp_cache(),
        )
        .await;

        // Must be rejected (Err), and even if a future refactor returns a
        // response, it must NOT contain the secret bytes.
        let leaked = match result {
            Err(_) => false,
            Ok(r) => response_body(r).await.contains("TOP-SECRET"),
        };
        assert!(
            !leaked,
            "`../` traversal must not read a file outside the contract cache dir"
        );

        tokio::fs::remove_file(&secret_path).await.ok();
        clear_cache(&instance_id).await;
    }

    /// Security regression: an ABSOLUTE path smuggled in via `%2f` (which
    /// decodes to a leading `/`, e.g. `%2fetc%2fhostname` → `/etc/hostname`)
    /// must NOT be served. `Path::join` with an absolute path replaces the base
    /// entirely, so without the guard this read arbitrary absolute paths.
    #[tokio::test]
    async fn variable_content_rejects_absolute_path_escape() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3a;
        bytes[1] = 0x52;
        let instance_id = ContractInstanceId::new(bytes);
        let key = instance_id.to_string();
        clear_cache(&instance_id).await;

        let cache_dir = contract_web_path(&instance_id);
        tokio::fs::create_dir_all(&cache_dir).await.unwrap();
        tokio::fs::write(state_hash_path(&instance_id), 0u64.to_be_bytes())
            .await
            .unwrap();
        CONTRACT_CACHE_REFRESH.insert(instance_id, Instant::now());

        // A secret at an absolute path outside any cache dir.
        let secret_file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(secret_file.path(), b"ABSOLUTE-SECRET").unwrap();
        let abs = secret_file.path().to_string_lossy().into_owned();

        let (sender, _rx) = request_channel();
        // The `//` mirrors what the caller builds when the decoded segment is
        // itself absolute (`{key}` + `/` + `/abs/path`).
        let result = variable_content(
            key.clone(),
            format!("/v1/contract/web/{key}/{abs}"),
            ApiVersion::V1,
            sender,
            &test_webapp_cache(),
        )
        .await;

        let leaked = match result {
            Err(_) => false,
            Ok(r) => response_body(r).await.contains("ABSOLUTE-SECRET"),
        };
        assert!(
            !leaked,
            "an absolute-path escape must not read a file outside the cache dir"
        );

        clear_cache(&instance_id).await;
    }

    /// Security regression (end-to-end): a symlink INSIDE the contract cache dir
    /// that points OUTSIDE it must not be served. A contract's unpacked web
    /// archive is attacker-authored, so a planted symlink is a real vector — and
    /// it is the ONE case the lexical `..`/root scan cannot catch (the symlink
    /// name is a plain `Normal` component). Only the canonicalize+containment
    /// half of `resolve_web_asset_path` stops it, so this exercises that half
    /// (which the `../` and absolute tests never reach).
    #[cfg(unix)]
    #[tokio::test]
    async fn variable_content_rejects_symlink_escape() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3a;
        bytes[1] = 0x53;
        let instance_id = ContractInstanceId::new(bytes);
        let key = instance_id.to_string();
        clear_cache(&instance_id).await;

        let cache_dir = contract_web_path(&instance_id);
        tokio::fs::create_dir_all(&cache_dir).await.unwrap();
        tokio::fs::write(state_hash_path(&instance_id), 0u64.to_be_bytes())
            .await
            .unwrap();
        CONTRACT_CACHE_REFRESH.insert(instance_id, Instant::now());

        // Secret outside the cache root, and a symlink inside the cache dir
        // (a plain-looking `escape.png`) pointing at it.
        let outside = tempfile::tempdir().unwrap();
        std::fs::write(outside.path().join("secret"), b"SYMLINK-SECRET").unwrap();
        std::os::unix::fs::symlink(outside.path().join("secret"), cache_dir.join("escape.png"))
            .unwrap();

        let (sender, _rx) = request_channel();
        let result = variable_content(
            key.clone(),
            format!("/v1/contract/web/{key}/escape.png"),
            ApiVersion::V1,
            sender,
            &test_webapp_cache(),
        )
        .await;

        let leaked = match result {
            Err(_) => false,
            Ok(r) => response_body(r).await.contains("SYMLINK-SECRET"),
        };
        assert!(
            !leaked,
            "a symlink inside the cache dir pointing outside it must not be served"
        );

        tokio::fs::remove_file(cache_dir.join("escape.png"))
            .await
            .ok();
        clear_cache(&instance_id).await;
    }

    /// Direct boundary table for `resolve_web_asset_path`, pinning the guard far
    /// more exhaustively (and cheaply) than the integration tests: it rejects
    /// `..` in any position (leading AND mid-path), absolute and root paths, and
    /// accepts legitimate nested/`.`-prefixed asset paths — so a "hardening"
    /// regression that started rejecting real webapp subresources (e.g.
    /// `assets/app.js`) would fail here instead of shipping green and 400-ing
    /// every Dioxus bundle.
    #[test]
    fn resolve_web_asset_path_boundary_table() {
        let base_dir = tempfile::tempdir().unwrap();
        let base = base_dir.path();

        // Rejected: any `..` segment (leading or mid-path), absolute, root.
        for bad in [
            "../secret",
            "../../etc/passwd",
            "a/../../etc/passwd",
            "assets/../../../etc/passwd",
            "/etc/passwd",
        ] {
            assert!(
                resolve_web_asset_path(base, bad).is_err(),
                "{bad:?} must be rejected as traversal"
            );
        }

        // Accepted: legitimate relative asset paths (targets need not exist —
        // a missing asset is the caller's 404, not a rejection here). Each must
        // resolve to a path contained under the base.
        for good in [
            "a.png",
            "assets/app.js",
            "assets/sub/app_bg.wasm",
            "./a.png",
        ] {
            let resolved = resolve_web_asset_path(base, good)
                .unwrap_or_else(|_| panic!("{good:?} must be accepted"));
            assert!(
                resolved.starts_with(base),
                "{good:?} resolved to {resolved:?}, which escapes the base {base:?}"
            );
        }
    }

    /// Direct test of the shared containment predicate used by BOTH the asset
    /// guard (`resolve_web_asset_path`) and the HTML guard (`sandbox_content_body`).
    /// Pins the `..`/root rejection cross-platform; the `Prefix` (Windows drive)
    /// case is unconstructable on non-Windows (`Path` parses `C:foo` as a single
    /// `Normal` component off Windows) so it is asserted only under `cfg(windows)`.
    #[test]
    fn has_escaping_component_flags_traversal() {
        for bad in ["../x", "a/../../etc", "a/b/../../..", "/etc/passwd"] {
            assert!(
                has_escaping_component(Path::new(bad)),
                "{bad:?} must be flagged as escaping"
            );
        }
        for good in [
            "a.png",
            "assets/app.js",
            "a/b/c.png",
            "./a.png",
            "my image.png",
        ] {
            assert!(
                !has_escaping_component(Path::new(good)),
                "{good:?} is a legitimate contained path"
            );
        }
        #[cfg(windows)]
        {
            // Drive-relative `C:temp` has a Prefix but no RootDir — the exact
            // case a `ParentDir | RootDir`-only check would miss.
            assert!(has_escaping_component(Path::new("C:temp")));
        }
    }

    /// Receives the `is_locally_known` (#3945) handshake and asserts it is the
    /// scoped `NodeQueries(NodeDiagnostics)` presence query for `instance_id`.
    ///
    /// Replies to the opening `NewConnection` with a fresh client id, asserts
    /// the diagnostics query is scoped to exactly `instance_id` (no broad
    /// enumeration), sends `reply`, then drains the trailing `Disconnect`. The
    /// reply must use the `query_id` from the request, so it is built by the
    /// caller via the passed closure.
    ///
    /// Leaves the channel positioned at the handler's next message (the real
    /// fetch's `NewConnection`, if the gate let it through).
    async fn answer_presence_query(
        rx: &mut tokio::sync::mpsc::Receiver<ClientConnection>,
        instance_id: ContractInstanceId,
        build_reply: impl FnOnce(
            crate::client_events::ClientId,
        ) -> freenet_stdlib::client_api::NodeDiagnosticsResponse,
    ) {
        use freenet_stdlib::client_api::{NodeQuery, QueryResponse};

        let new_conn = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .expect("handler must send NewConnection for the local-known query")
            .expect("channel must remain open");
        let callbacks = match new_conn {
            ClientConnection::NewConnection { callbacks, .. } => callbacks,
            other => panic!("local-known query must open with NewConnection, got: {other:?}"),
        };
        callbacks
            .try_send(HostCallbackResult::NewId {
                id: crate::client_events::ClientId::next(),
            })
            .expect("callback receiver live for query NewId");

        let query = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .expect("handler must send the presence query")
            .expect("channel must remain open");
        let ClientConnection::Request { req, client_id, .. } = query else {
            panic!("expected the NodeDiagnostics request, got: {query:?}");
        };
        if let ClientRequest::NodeQueries(NodeQuery::NodeDiagnostics { config }) = req.as_ref() {
            // The presence query must be scoped to exactly the one contract — a
            // broad/empty `contract_keys` would make the node enumerate ALL
            // hosted contracts on every subresource request.
            assert_eq!(
                config.contract_keys.len(),
                1,
                "presence query must request exactly one contract key"
            );
            assert_eq!(
                *config.contract_keys[0].id(),
                instance_id,
                "presence query must be scoped to the requested instance"
            );
            assert!(
                !config.include_node_info
                    && !config.include_network_info
                    && !config.include_system_metrics
                    && !config.include_detailed_peer_info,
                "presence query must keep the heavy diagnostics flags off"
            );
        } else {
            panic!("local-known query must be NodeQueries(NodeDiagnostics), got: {req:?}");
        }
        let query_id = client_id;
        // The reply rides the SAME `callbacks` sender the handler reads.
        callbacks
            .try_send(HostCallbackResult::Result {
                id: query_id,
                result: Ok(HostResponse::QueryResponse(QueryResponse::NodeDiagnostics(
                    build_reply(query_id),
                ))),
                delegate_origin: None,
            })
            .expect("callback receiver live for NodeDiagnostics reply");
        // Drain the trailing Disconnect the query helper sends on its way out.
        let _ = rx.recv().await;
    }

    /// A `NodeDiagnosticsResponse` with every optional field empty. Tests fill
    /// in `contract_states` / `subscriptions` to model presence.
    fn empty_diagnostics() -> freenet_stdlib::client_api::NodeDiagnosticsResponse {
        freenet_stdlib::client_api::NodeDiagnosticsResponse {
            node_info: None,
            network_info: None,
            subscriptions: Vec::new(),
            contract_states: std::collections::HashMap::new(),
            system_metrics: None,
            connected_peers_detailed: Vec::new(),
        }
    }

    /// Answers the #3945 presence query as "the node HOSTS/STORES `instance_id`"
    /// — the realistic #3940 cross-contract case: a Delta page `<img>`s a
    /// separate contract X that the node fetched-and-stored when the subresource
    /// was first loaded for some user, but that THIS user never visited at its
    /// root (so X is not in the application-subscription set). The gate must
    /// still let the fetch through on store presence alone.
    async fn answer_presence_query_hosted(
        rx: &mut tokio::sync::mpsc::Receiver<ClientConnection>,
        instance_id: ContractInstanceId,
    ) {
        answer_presence_query(rx, instance_id, |_query_id| {
            let mut diag = empty_diagnostics();
            // contract_states keyed by ContractKey::Display == instance-id base58.
            diag.contract_states.insert(
                instance_id.to_string(),
                freenet_stdlib::client_api::ContractState {
                    subscribers: 0,
                    subscriber_peer_ids: Vec::new(),
                    size_bytes: 1234,
                },
            );
            diag
        })
        .await;
    }

    /// Drives `serve_sandbox_content` (or `variable_content`) to the point
    /// where it has emitted its `NewConnection` + `Get` pair on the channel,
    /// asserting the contract key on the `Get`, then aborts the in-flight
    /// fetch. Returns once both messages have been observed.
    ///
    /// Used for both the warm-but-stale refresh and the cold speculative fetch:
    /// neither is preceded by a presence query. Only a cold fetch that finds
    /// the speculative-fetch lane saturated falls back to one, and those tests
    /// answer it with `answer_presence_query` before calling this.
    ///
    /// Replies to the `NewConnection` callback with a synthetic client id so
    /// the handler progresses past its blocking `NewId` recv to the `Get`.
    async fn expect_fetch_pair(
        rx: &mut tokio::sync::mpsc::Receiver<ClientConnection>,
        instance_id: ContractInstanceId,
    ) {
        expect_fetch_pair_holding_callbacks(rx, instance_id).await;
    }

    /// `expect_fetch_pair`, returning the fetch's callback sender.
    ///
    /// Dropping that sender closes the channel the handler is waiting on, so
    /// the fetch ends immediately — fine for a test that aborts the handler
    /// next, wrong for one that needs the fetch to stay outstanding (and to
    /// keep holding its speculative-fetch permit).
    async fn expect_fetch_pair_holding_callbacks(
        rx: &mut tokio::sync::mpsc::Receiver<ClientConnection>,
        instance_id: ContractInstanceId,
    ) -> tokio::sync::mpsc::Sender<HostCallbackResult> {
        let new_conn = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .expect("handler must send NewConnection when a refresh is due")
            .expect("channel must remain open for the duration of the send");
        let callbacks = match new_conn {
            ClientConnection::NewConnection { callbacks, .. } => callbacks,
            other => panic!("first message must be NewConnection, got: {other:?}"),
        };
        callbacks
            .try_send(HostCallbackResult::NewId {
                id: crate::client_events::ClientId::next(),
            })
            .expect("callback receiver must be live while handler awaits NewId");

        let get_req = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .expect("handler must follow up with a Get request")
            .expect("channel must remain open");
        match get_req {
            ClientConnection::Request { req, .. } => {
                assert!(
                    matches!(
                        req.as_ref(),
                        ClientRequest::ContractOp(ContractRequest::Get { key: k, .. })
                            if *k == instance_id
                    ),
                    "second message must be Get({instance_id}), got: {req:?}"
                );
            }
            other => panic!("expected ClientConnection::Request, got: {other:?}"),
        }
        callbacks
    }

    /// Regression test for #3977. `serve_sandbox_content` (the `?__sandbox=1`
    /// iframe handler) must reconcile the on-disk cache against current network
    /// state, NOT serve blindly from disk.
    ///
    /// Before the fix, this handler only checked `path.exists()` and served the
    /// already-extracted bundle, so a republished contract kept serving the old
    /// bundle on the iframe path until the shell root (`/`) was hit again.
    ///
    /// Here the cache is warm (hash file + index.html on disk) but has never
    /// been reconciled (`CONTRACT_CACHE_REFRESH` has no entry), so a refresh is
    /// due and the handler must emit the `NewConnection` + `Get` fetch pair.
    /// The pre-fix code sent nothing on the channel.
    #[tokio::test]
    async fn serve_sandbox_content_triggers_refresh_when_stale() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3a;
        bytes[1] = 0x44;
        let instance_id = ContractInstanceId::new(bytes);
        let key = instance_id.to_string();
        clear_cache(&instance_id).await;

        // Warm but unreconciled cache: hash file present, but no refresh timer.
        let cache_dir = contract_web_path(&instance_id);
        tokio::fs::create_dir_all(&cache_dir).await.unwrap();
        tokio::fs::write(cache_dir.join("index.html"), b"<html>old bundle</html>")
            .await
            .unwrap();
        tokio::fs::write(state_hash_path(&instance_id), 0u64.to_be_bytes())
            .await
            .unwrap();

        let (sender, mut rx) = request_channel();
        let handler = {
            let key = key.clone();
            tokio::spawn(async move {
                serve_sandbox_content(
                    key.clone(),
                    ApiVersion::V1,
                    None,
                    sender,
                    &test_webapp_cache(),
                )
                .await
                .map(|_| ())
            })
        };

        expect_fetch_pair(&mut rx, instance_id).await;

        handler.abort();
        clear_cache(&instance_id).await;
    }

    /// Companion to the above: once `serve_sandbox_content` has reconciled a
    /// contract within the TTL window, a subsequent request must serve from
    /// disk WITHOUT issuing another fetch. Pins the TTL fast path so the iframe
    /// load doesn't do a network round-trip on every request.
    #[tokio::test]
    async fn serve_sandbox_content_skips_refresh_when_fresh() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3a;
        bytes[1] = 0x45;
        let instance_id = ContractInstanceId::new(bytes);
        let key = instance_id.to_string();
        clear_cache(&instance_id).await;

        let cache_dir = contract_web_path(&instance_id);
        tokio::fs::create_dir_all(&cache_dir).await.unwrap();
        tokio::fs::write(cache_dir.join("index.html"), b"<html>fresh bundle</html>")
            .await
            .unwrap();
        tokio::fs::write(state_hash_path(&instance_id), 0u64.to_be_bytes())
            .await
            .unwrap();
        // Reconciled just now: inside the TTL window.
        CONTRACT_CACHE_REFRESH.insert(instance_id, Instant::now());

        let (sender, mut rx) = request_channel();
        let result = serve_sandbox_content(
            key.clone(),
            ApiVersion::V1,
            None,
            sender,
            &test_webapp_cache(),
        )
        .await;

        let response = result.expect("fresh-cache sandbox request must succeed");
        let body = response_body(response).await;
        assert!(
            body.contains("fresh bundle"),
            "fresh-cache path must serve the primed index.html, got: {body}"
        );
        assert!(
            rx.try_recv().is_err(),
            "fresh-cache sandbox path must not send any NewConnection/Get on the channel"
        );

        clear_cache(&instance_id).await;
    }

    /// `refresh_cache_if_due` must treat a refresh timer older than
    /// `CONTRACT_CACHE_REFRESH_TTL` as stale and re-fetch, even when the
    /// on-disk cache is warm. This is the path that picks up a mid-session
    /// republish (#3977 impact 3) once the TTL window elapses.
    ///
    /// Uses paused time so the TTL boundary is crossed deterministically by
    /// `advance()` rather than wall-clock subtraction — `Instant::now()` on a
    /// freshly-booted host can be too close to the monotonic origin for a
    /// `checked_sub(TTL)` to succeed, which would make the test flaky.
    #[tokio::test(start_paused = true)]
    async fn refresh_cache_if_due_refetches_after_ttl_expires() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3a;
        bytes[1] = 0x46;
        let instance_id = ContractInstanceId::new(bytes);
        clear_cache(&instance_id).await;

        // Warm cache, reconciled "now" (paused clock base).
        let cache_dir = contract_web_path(&instance_id);
        tokio::fs::create_dir_all(&cache_dir).await.unwrap();
        tokio::fs::write(state_hash_path(&instance_id), 0u64.to_be_bytes())
            .await
            .unwrap();
        CONTRACT_CACHE_REFRESH.insert(instance_id, Instant::now());

        // Advance past the TTL so the timer reads as stale.
        tokio::time::advance(CONTRACT_CACHE_REFRESH_TTL + Duration::from_secs(1)).await;

        let (sender, mut rx) = request_channel();
        let handler = tokio::spawn(async move {
            refresh_cache_if_due(instance_id, &sender, &test_webapp_cache())
                .await
                .map(|_| ())
        });

        // A stale timer must trigger a fetch despite the warm on-disk cache.
        expect_fetch_pair(&mut rx, instance_id).await;

        handler.abort();
        clear_cache(&instance_id).await;
    }

    /// Services one transient client connection's worth of
    /// `ensure_contract_cached` traffic: replies to `NewConnection` with a
    /// fresh client id, then answers the `Get` with a successful `GetResponse`
    /// whose state hashes to the value already on disk. Because the on-disk
    /// `{key}.hash` matches, `unpack_if_stale` returns early (no `WebApp`
    /// unpack needed), so the refresh succeeds and records the timer.
    ///
    /// Both replies go on the `callbacks` sender from `NewConnection` — that is
    /// the `response_recv` end `ensure_contract_cached` reads from.
    async fn serve_one_get(
        rx: &mut tokio::sync::mpsc::Receiver<ClientConnection>,
        contract: &ContractContainer,
        state: &WrappedState,
    ) {
        let msg = rx.recv().await.expect("leader must issue NewConnection");
        let callbacks = match msg {
            ClientConnection::NewConnection { callbacks, .. } => callbacks,
            other => panic!("expected NewConnection, got: {other:?}"),
        };
        callbacks
            .try_send(HostCallbackResult::NewId {
                id: crate::client_events::ClientId::next(),
            })
            .expect("callback receiver live");
        let get = rx.recv().await.expect("Get must follow NewConnection");
        match get {
            ClientConnection::Request { req, .. } => assert!(
                matches!(
                    req.as_ref(),
                    ClientRequest::ContractOp(ContractRequest::Get { .. })
                ),
                "expected Get, got: {req:?}"
            ),
            other => panic!("expected Get request, got: {other:?}"),
        }
        callbacks
            .try_send(HostCallbackResult::Result {
                id: crate::client_events::ClientId::next(),
                result: Ok(HostResponse::ContractResponse(
                    ContractResponse::GetResponse {
                        key: contract.key(),
                        contract: Some(contract.clone()),
                        state: state.clone(),
                    },
                )),
                delegate_origin: None,
            })
            .expect("callback receiver live for GetResponse");
        // Drain the trailing Disconnect the handler sends on the way out.
        let _ = rx.recv().await;
    }

    /// Concurrency regression for the Codex review finding on #3977: a fan-out
    /// of simultaneous requests on a warm-but-stale cache must issue exactly
    /// ONE network GET per contract per window, not one per request.
    ///
    /// Runs the real `refresh_cache_if_due` end-to-end. The leader's GET is
    /// answered with a `GetResponse` whose state hash matches the on-disk
    /// `{key}.hash`, so `unpack_if_stale` returns early, the leader records the
    /// refresh timer, and every follower that queued behind the refresh lock
    /// re-checks, sees the fresh timer, and skips its own GET. The receiver
    /// services exactly one `Get`, then asserts the channel closes with no
    /// second `NewConnection`.
    #[tokio::test]
    async fn refresh_cache_if_due_coalesces_concurrent_refreshes() {
        // Derive the instance id FROM a real contract so the GetResponse key
        // matches and `unpack_if_stale` takes its matching-hash early return.
        let contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            Arc::new(ContractCode::from(vec![1, 2, 3, 4])),
            Parameters::from(vec![5, 6]),
        )));
        let instance_id = *contract.key().id();
        let state = WrappedState::new(vec![9, 9, 9]);
        clear_cache(&instance_id).await;

        // Warm cache whose stored hash matches the state we'll return, so the
        // refresh succeeds without an actual unpack. No fresh timer ⇒ due.
        let cache_dir = contract_web_path(&instance_id);
        tokio::fs::create_dir_all(&cache_dir).await.unwrap();
        let matching_hash = hash_state(state.as_ref());
        tokio::fs::write(state_hash_path(&instance_id), matching_hash.to_be_bytes())
            .await
            .unwrap();

        // Shared channel so a single receiver observes every caller's traffic.
        let (sender, mut rx) = request_channel();
        let mut handlers = Vec::new();
        for _ in 0..8 {
            let sender = sender.clone();
            handlers.push(tokio::spawn(async move {
                refresh_cache_if_due(instance_id, &sender, &test_webapp_cache())
                    .await
                    .map(|_| ())
            }));
        }
        drop(sender); // channel closes once all 8 handlers finish.

        // Warm cache → the #3945 presence gate does NOT run (it is cold-path
        // only). The leader fetches directly; followers coalesce on the refresh
        // lock and re-check the fresh timer, so only the leader issues a GET.
        // Service exactly one GET (the leader's). Every follower coalesces.
        serve_one_get(&mut rx, &contract, &state).await;

        // After the single served GET, no further NewConnection may appear:
        // a second one would mean a follower issued a redundant GET.
        let mut extra = 0;
        while let Some(msg) = rx.recv().await {
            if matches!(msg, ClientConnection::NewConnection { .. }) {
                extra += 1;
            }
        }
        assert_eq!(
            extra, 0,
            "concurrent refreshers must coalesce to a single GET; saw {extra} extra"
        );

        for h in handlers {
            h.await
                .expect("handler must not panic")
                .expect("refresh must succeed");
        }
        clear_cache(&instance_id).await;
    }

    /// Regression for the failure-path invariant: when `ensure_contract_cached`
    /// returns an error, `refresh_cache_if_due` must NOT record a fresh timer,
    /// so the next request retries instead of being suppressed for the TTL.
    ///
    /// Drives a real refresh whose GET is answered with a `contract: None`
    /// `GetResponse` (which `handle_get_response` maps to `MissingContract`),
    /// then asserts the call returned `Err` AND no timer was inserted. This
    /// pins the "timer advances only on success" property the
    /// `CONTRACT_CACHE_REFRESH.insert` placement after the `?` relies on —
    /// hoisting the insert before the GET would silently break retries.
    #[tokio::test]
    async fn refresh_cache_if_due_does_not_record_timer_on_fetch_failure() {
        let contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            Arc::new(ContractCode::from(vec![7, 7, 7, 7])),
            Parameters::from(vec![8, 8]),
        )));
        let instance_id = *contract.key().id();
        clear_cache(&instance_id).await;

        // Warm but unreconciled cache so a refresh is due (and no timer yet).
        let cache_dir = contract_web_path(&instance_id);
        tokio::fs::create_dir_all(&cache_dir).await.unwrap();
        tokio::fs::write(state_hash_path(&instance_id), 0u64.to_be_bytes())
            .await
            .unwrap();

        let (sender, mut rx) = request_channel();
        let handler = tokio::spawn(async move {
            refresh_cache_if_due(instance_id, &sender, &test_webapp_cache()).await
        });

        // Warm cache → the #3945 presence gate does NOT run; the failure-path
        // GET below is reached directly.
        // Service the GET with a contract: None GetResponse → MissingContract.
        let msg = rx.recv().await.expect("must issue NewConnection");
        let callbacks = match msg {
            ClientConnection::NewConnection { callbacks, .. } => callbacks,
            other => panic!("expected NewConnection, got: {other:?}"),
        };
        callbacks
            .try_send(HostCallbackResult::NewId {
                id: crate::client_events::ClientId::next(),
            })
            .expect("callback receiver live");
        let _get = rx.recv().await.expect("Get must follow NewConnection");
        callbacks
            .try_send(HostCallbackResult::Result {
                id: crate::client_events::ClientId::next(),
                result: Ok(HostResponse::ContractResponse(
                    ContractResponse::GetResponse {
                        key: contract.key(),
                        contract: None,
                        state: WrappedState::new(Vec::new()),
                    },
                )),
                delegate_origin: None,
            })
            .expect("callback receiver live for GetResponse");

        let result = tokio::time::timeout(std::time::Duration::from_secs(5), handler)
            .await
            .expect("handler must finish promptly")
            .expect("handler must not panic");
        assert!(
            result.is_err(),
            "a None-contract GetResponse must surface as an error, got: {result:?}"
        );
        assert!(
            !CONTRACT_CACHE_REFRESH.contains_key(&instance_id),
            "a failed refresh must NOT record a timer, or the next request would \
             be suppressed for the whole TTL instead of retrying"
        );

        clear_cache(&instance_id).await;
    }

    /// Direct unit test for `handle_get_response`'s `MissingContract`
    /// branch. Refactoring `handle_get_response` introduced this seam as a
    /// pure-logic boundary; covering each arm here catches regressions
    /// without the full async plumbing of an integration test.
    #[tokio::test]
    async fn handle_get_response_maps_none_contract_to_missing_contract_error() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3a;
        bytes[1] = 0x42;
        let instance_id = ContractInstanceId::new(bytes);

        let key = freenet_stdlib::prelude::ContractKey::from_id_and_code(
            instance_id,
            freenet_stdlib::prelude::CodeHash::new([0u8; 32]),
        );
        let result = handle_get_response(
            instance_id,
            Ok(Some(HostCallbackResult::Result {
                id: crate::client_events::ClientId::next(),
                result: Ok(HostResponse::ContractResponse(
                    ContractResponse::GetResponse {
                        key,
                        contract: None,
                        state: WrappedState::new(Vec::new()),
                    },
                )),
                delegate_origin: None,
            })),
            &test_webapp_cache(),
        )
        .await;

        assert!(
            matches!(
                result,
                Err(WebSocketApiError::MissingContract { instance_id: id }) if id == instance_id
            ),
            "None-contract GetResponse must surface as MissingContract({instance_id}), got: {result:?}"
        );
    }

    /// Companion to the above: a `tokio::time::error::Elapsed` (fetch stall
    /// timeout) surfaces as an `AxumError(RequestError(Timeout))`, not a panic
    /// or hang.  `WebSocketApiError::into_response` maps this to a 503 with
    /// `<meta http-equiv="refresh">` — see #3472.  We use RequestError(Timeout)
    /// rather than the dual-use OperationError so terminal node OperationErrors
    /// (e.g. banned contracts) are NOT swept into the retry page.
    #[tokio::test]
    async fn handle_get_response_maps_timeout_to_request_timeout() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3a;
        bytes[1] = 0x43;
        let instance_id = ContractInstanceId::new(bytes);

        // Manufacture an Elapsed by racing an already-expired sleep.
        let elapsed = tokio::time::timeout(
            std::time::Duration::from_millis(0),
            std::future::pending::<()>(),
        )
        .await
        .expect_err("timeout must fire");
        let recv_result: Result<Option<HostCallbackResult>, _> = Err(elapsed);

        let result = handle_get_response(instance_id, recv_result, &test_webapp_cache()).await;
        assert!(
            matches!(
                result,
                Err(WebSocketApiError::AxumError {
                    error: ErrorKind::RequestError(RequestError::Timeout)
                })
            ),
            "30s timeout must map to RequestError(Timeout) (for retry page), got: {result:?}"
        );
    }

    /// A GET whose retry loop exhausted comes back as `Ok(ContractResponse::
    /// NotFound)` — a SUCCESS at the client-API level, produced deliberately so
    /// a client can tell "absent" apart from "the operation failed". It must be
    /// classified transient, not swept into the unmatched-response catch-all.
    ///
    /// Regression pin. Before the arm existed, `NotFound` matched no arm, fell
    /// into `Ok(other)`, and became `NodeError { "Unexpected response from node:
    /// .." }`, which `errors.rs` renders as a bare 500 because the message does
    /// not begin with "Contract not found". On Freenet a `NotFound` is routinely
    /// "not found YET" (the #4404 placement gap), so a contract published
    /// minutes earlier served a dead-looking 500 to every visitor and every
    /// crawler until it propagated.
    ///
    /// The status assertion is the half that matters, so it is made against the
    /// real `into_response`: asserting only the error VARIANT would still pass
    /// if `errors.rs` later stopped treating `RequestError(Timeout)` as
    /// transient, which is exactly the coupling that broke here.
    #[tokio::test]
    async fn handle_get_response_maps_network_not_found_to_transient_retry() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3a;
        bytes[1] = 0x44;
        let instance_id = ContractInstanceId::new(bytes);

        let recv_result: Result<Option<HostCallbackResult>, tokio::time::error::Elapsed> =
            Ok(Some(HostCallbackResult::Result {
                id: crate::client_events::ClientId::next(),
                result: Ok(HostResponse::ContractResponse(ContractResponse::NotFound {
                    instance_id,
                })),
                delegate_origin: None,
            }));

        let result = handle_get_response(instance_id, recv_result, &test_webapp_cache()).await;
        let err = result.expect_err("a network NotFound must not be treated as a successful fetch");
        assert!(
            matches!(err, WebSocketApiError::ContractNotFound { .. }),
            "a dead-ended GET must get its own classification, not fall through to the \
             unmatched-response catch-all, got: {err:?}"
        );

        let response = err.into_response();
        assert_eq!(
            response.status(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            "must serve 503 (retry later). 500 is what this bug produced; 404 would be \
             WORSE than the bug, because a crawler treats 404 as terminal and would \
             permanently drop a contract that was merely slow to propagate"
        );

        // The headers are the half a programmatic client acts on, and they are set
        // by a DIFFERENT file. Asserting the status alone would still pass if
        // `errors.rs` stopped attaching them to this variant.
        assert_eq!(
            response
                .headers()
                .get(axum::http::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok()),
            Some("60"),
            "503 without Retry-After tells a client to come back but not when"
        );
        assert_eq!(
            response
                .headers()
                .get(axum::http::header::CACHE_CONTROL)
                .and_then(|v| v.to_str().ok()),
            Some("no-store"),
            "an intermediary must not pin this page once the contract arrives"
        );

        // And it must NOT auto-refresh. The identical node reply is produced for a
        // key that will never resolve, so a meta-refresh here re-issues a network
        // GET every minute for the life of any tab left open on a mistyped URL.
        let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .expect("body must be readable");
        let body = String::from_utf8_lossy(&body);
        assert!(
            !body.contains("http-equiv=\"refresh\""),
            "the not-found page must not reload itself — see browser-assets.md, \
             'assume every open tab pays the cost'"
        );
    }

    /// The catch-all still catches. Carving `NotFound` out of it must not leave it
    /// dead: a response that genuinely makes no sense for a GET (here a
    /// `PutResponse`) must still surface as an unmatched-response error.
    ///
    /// This arm is where the fixed bug hid, and nothing exercised it before.
    #[tokio::test]
    async fn handle_get_response_still_rejects_a_genuinely_unexpected_response() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3a;
        bytes[1] = 0x45;
        let instance_id = ContractInstanceId::new(bytes);
        let key = freenet_stdlib::prelude::ContractKey::from_id_and_code(
            instance_id,
            freenet_stdlib::prelude::CodeHash::new([0u8; 32]),
        );

        let recv_result: Result<Option<HostCallbackResult>, tokio::time::error::Elapsed> =
            Ok(Some(HostCallbackResult::Result {
                id: crate::client_events::ClientId::next(),
                result: Ok(HostResponse::ContractResponse(
                    ContractResponse::PutResponse { key },
                )),
                delegate_origin: None,
            }));

        let result = handle_get_response(instance_id, recv_result, &test_webapp_cache()).await;
        let err = result.expect_err("a PutResponse is not a valid answer to a GET");
        assert!(
            matches!(err, WebSocketApiError::NodeError { .. }),
            "an unexpected variant must still reach the catch-all, got: {err:?}"
        );
        assert_eq!(
            err.into_response().status(),
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            "a genuinely unexpected node response IS a server-side error, and 500 is \
             the right answer for it — that was never the complaint"
        );
    }

    /// A node-returned `Err` keeps its own `ErrorKind`, so `errors.rs` can decide
    /// transient-vs-terminal from the kind. Pinned because the NotFound arm sits
    /// directly above this one and a mis-ordered edit would swallow it.
    #[tokio::test]
    async fn handle_get_response_preserves_a_node_returned_error_kind() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3a;
        bytes[1] = 0x46;
        let instance_id = ContractInstanceId::new(bytes);

        let recv_result: Result<Option<HostCallbackResult>, tokio::time::error::Elapsed> =
            Ok(Some(HostCallbackResult::Result {
                id: crate::client_events::ClientId::next(),
                result: Err(ErrorKind::OperationError {
                    cause: "contract banned".into(),
                }
                .into()),
                delegate_origin: None,
            }));

        let result = handle_get_response(instance_id, recv_result, &test_webapp_cache()).await;
        let err = result.expect_err("a node error must not be treated as a successful fetch");
        assert!(
            matches!(
                err,
                WebSocketApiError::AxumError {
                    error: ErrorKind::OperationError { .. }
                }
            ),
            "the node's own ErrorKind must survive so errors.rs can classify it, got: {err:?}"
        );
    }

    /// A closed response channel (`Ok(None)`, node shutting down) surfaces as
    /// `AxumError(ChannelClosed)` — an unambiguously transient kind that maps
    /// to the 503 retry page (#3472).
    #[tokio::test]
    async fn handle_get_response_maps_channel_closed_to_channel_closed() {
        let mut bytes = [0u8; 32];
        bytes[0] = 0x3a;
        bytes[1] = 0x43;
        let instance_id = ContractInstanceId::new(bytes);

        let recv_result: Result<Option<HostCallbackResult>, tokio::time::error::Elapsed> = Ok(None);

        let result = handle_get_response(instance_id, recv_result, &test_webapp_cache()).await;
        assert!(
            matches!(
                result,
                Err(WebSocketApiError::AxumError {
                    error: ErrorKind::ChannelClosed
                })
            ),
            "closed channel must map to ChannelClosed (for retry page), got: {result:?}"
        );
    }

    /// Extracts the response body as a UTF-8 string for test assertions.
    async fn response_body(resp: impl IntoResponse) -> String {
        let body = resp.into_response();
        let bytes = axum::body::to_bytes(body.into_body(), 1024 * 1024)
            .await
            .unwrap();
        String::from_utf8(bytes.to_vec()).unwrap()
    }

    #[tokio::test]
    async fn root_relative_asset_paths_rewritten() {
        let dir = tempfile::tempdir().unwrap();
        let key = "raAqMhMG7KUpXBU2SxgCQ3Vh4PYjttxdSWd9ftV7RLv";
        let html = r#"<!DOCTYPE html>
<html>
    <head>
        <title>Test</title>
    <link rel="preload" as="script" href="/./assets/app.js" crossorigin></head>
    <body><div id="main"></div>
    <script type="module" async src="/./assets/app.js"></script>
    </body>
</html>"#;
        std::fs::write(dir.path().join("index.html"), html).unwrap();

        let result = response_body(
            sandbox_content_body(dir.path(), key, ApiVersion::V1, "index.html")
                .await
                .unwrap(),
        )
        .await;

        let expected_href = format!("href=\"/v1/contract/web/{key}/assets/app.js\"");
        assert!(
            result.contains(&expected_href),
            "href not rewritten.\nGot: {result}"
        );

        let expected_src = format!("src=\"/v1/contract/web/{key}/assets/app.js\"");
        assert!(
            result.contains(&expected_src),
            "src not rewritten.\nGot: {result}"
        );

        // Original root-relative paths should be gone
        assert!(
            !result.contains("\"/./assets/"),
            "original /./assets/ paths still present"
        );

        // WebSocket shim should be injected instead of raw auth token
        assert!(
            result.contains("FreenetWebSocket"),
            "WebSocket shim not injected"
        );
    }

    #[tokio::test]
    async fn root_relative_asset_paths_rewritten_v2() {
        let dir = tempfile::tempdir().unwrap();
        let key = "raAqMhMG7KUpXBU2SxgCQ3Vh4PYjttxdSWd9ftV7RLv";
        let html = r#"<head><link href="/./assets/app.js"></head><body></body>"#;
        std::fs::write(dir.path().join("index.html"), html).unwrap();

        let result = response_body(
            sandbox_content_body(dir.path(), key, ApiVersion::V2, "index.html")
                .await
                .unwrap(),
        )
        .await;

        let expected = format!("href=\"/v2/contract/web/{key}/assets/app.js\"");
        assert!(
            result.contains(&expected),
            "V2 href not rewritten.\nGot: {result}"
        );
        assert!(
            !result.contains("\"/./assets/"),
            "original /./assets/ paths still present in V2"
        );
    }

    #[tokio::test]
    async fn single_quoted_paths_also_rewritten() {
        let dir = tempfile::tempdir().unwrap();
        let key = "testkey123";
        let html = "<head><script src='/./assets/app.js'></script></head>";
        std::fs::write(dir.path().join("index.html"), html).unwrap();

        let result = response_body(
            sandbox_content_body(dir.path(), key, ApiVersion::V1, "index.html")
                .await
                .unwrap(),
        )
        .await;

        let expected = format!("'/v1/contract/web/{key}/assets/app.js'");
        assert!(
            result.contains(&expected),
            "single-quoted path not rewritten.\nGot: {result}"
        );
    }

    #[tokio::test]
    async fn paths_without_dot_slash_not_rewritten() {
        let dir = tempfile::tempdir().unwrap();
        let key = "testkey123";
        // Paths like "/assets/app.js" (without /.) should NOT be rewritten,
        // only the Dioxus-specific "/./assets/" pattern is targeted.
        let html = r#"<head><link href="/assets/app.css"></head><body></body>"#;
        std::fs::write(dir.path().join("index.html"), html).unwrap();

        let result = response_body(
            sandbox_content_body(dir.path(), key, ApiVersion::V1, "index.html")
                .await
                .unwrap(),
        )
        .await;

        // The /assets/ path should remain unchanged (no /. prefix)
        assert!(
            result.contains("\"/assets/app.css\""),
            "path without /. was incorrectly rewritten.\nGot: {result}"
        );
    }

    /// The iframe's `sandbox` attribute and the `sandbox` CSP directive served
    /// with contract content must name the SAME tokens.
    ///
    /// Both apply to the app frame, and the effective policy is their
    /// INTERSECTION, so they are not independent knobs:
    ///   - a token in the attribute but not the CSP is withdrawn from every
    ///     contract app the moment the CSP is the narrower of the two (drop
    ///     `allow-forms` there and every form in every app stops submitting);
    ///   - a token in the CSP but not the attribute is dead weight that reads
    ///     as a granted capability.
    ///
    /// They exist for different reasons and neither replaces the other: the
    /// attribute is what the shell asserts about the frame it creates, the CSP
    /// is what the server asserts about the bytes wherever they are embedded
    /// (see `CONTRACT_CONTENT_SANDBOX_CSP`). Keeping them literally equal is
    /// what makes "the app behaves the same either way" checkable rather than
    /// asserted.
    #[tokio::test]
    async fn shell_page_iframe_sandbox_matches_contract_content_csp() {
        let token = AuthToken::generate();
        let html = response_body(
            shell_page(&token, "testkey123", ApiVersion::V1, None, None, false).unwrap(),
        )
        .await;

        let attr_start = html
            .find(r#"sandbox=""#)
            .expect("app iframe carries a sandbox attribute");
        let rest = &html[attr_start + r#"sandbox=""#.len()..];
        let attr = &rest[..rest.find('"').expect("sandbox attribute is quoted")];

        let mut attr_tokens: Vec<&str> = attr.split_whitespace().collect();
        let mut csp_tokens: Vec<&str> = super::super::client_api::CONTRACT_CONTENT_SANDBOX_CSP
            .split_whitespace()
            .skip(1) // the directive name itself
            .collect();
        attr_tokens.sort_unstable();
        csp_tokens.sort_unstable();
        assert_eq!(
            attr_tokens, csp_tokens,
            "the iframe sandbox attribute and CONTRACT_CONTENT_SANDBOX_CSP have \
             drifted. The browser applies BOTH to the app frame and takes the \
             intersection, so whichever is narrower silently wins: add the token \
             to both, or remove it from both, and say which capability you are \
             changing for contract apps"
        );
    }

    #[tokio::test]
    async fn shell_page_iframe_sandbox_allows_downloads() {
        // Regression for freenet/mail#TBD: webapps that emit blob/object-URL
        // downloads via `<a download>` were silently dropped by Chromium
        // and Safari because the iframe sandbox omitted `allow-downloads`.
        // Lock the token in so a future refactor does not regress the fix.
        let token = AuthToken::generate();
        let html = response_body(
            shell_page(&token, "testkey123", ApiVersion::V1, None, None, false).unwrap(),
        )
        .await;
        assert!(
            html.contains("allow-downloads"),
            "iframe sandbox missing `allow-downloads` — user-initiated \
             file downloads from sandboxed webapps will be silently blocked \
             by the browser. Got HTML:\n{html}"
        );
    }

    fn custom_domain_request(origin: &str) -> crate::server::custom_domains::CustomDomainRequest {
        crate::server::custom_domains::CustomDomainRequest {
            host: "app.example.com".into(),
            contract: freenet_stdlib::prelude::ContractInstanceId::new([1; 32]),
            public_origin: std::sync::Arc::from(origin),
        }
    }

    #[test]
    fn hosted_bar_migrate_source_is_the_json_public_origin_or_null() {
        let req = custom_domain_request("https://try.example.org");
        assert_eq!(
            hosted_bar_migrate_source(Some(&req)),
            r#""https://try.example.org""#
        );
        assert_eq!(hosted_bar_migrate_source(None), "null");

        // `<` is escaped so the literal can never close the surrounding script.
        let hostile = custom_domain_request("https://try.example.org</script><b>");
        let lit = hosted_bar_migrate_source(Some(&hostile));
        assert!(!lit.contains('<'), "{lit}");
        let v: serde_json::Value = serde_json::from_str(&lit).unwrap();
        assert_eq!(v, "https://try.example.org</script><b>");
    }

    /// On a custom domain the bar names the host and has no controls that
    /// replace the access key.
    #[tokio::test]
    async fn a_custom_domain_shell_offers_no_key_restore_and_names_the_host() {
        let key = "EqJ5YpEEV3XLqEvKWLQHFhGAac2qXzSUoE6k2zbdnXBr";
        let req = custom_domain_request("https://try.example.org");
        let custom = shell_html_for_custom_domain_test(key, &req).await;
        for id in ["id=\"fnrestore\"", "id=\"fnnewid\""] {
            assert!(!custom.contains(id), "{id} must not be on a custom domain");
        }
        assert!(
            custom.contains(&format!("<bdi dir=\"ltr\">{}</bdi>", req.host)),
            "the bar must name the hostname: {custom}"
        );
        assert!(custom.contains("class=\"fncustom\""));
        assert!(custom.contains("at any of its addresses"));
        // The visitor can still back up and take their data with them.
        for id in ["id=\"fncopy\"", "id=\"fnexport\"", "id=\"fnmigrate\""] {
            assert!(custom.contains(id), "{id} missing: {custom}");
        }

        // The node's own hosts, and domains the operator listed as identity
        // handoff receivers (their own), keep every control.
        let plain = shell_html_for_handoff_test(true, &[]).await;
        let trusted =
            shell_html_for_trusted_domain_test(key, &req, &["https://try.example.org".to_string()])
                .await;
        for html in [plain, trusted] {
            for id in ["id=\"fncopy\"", "id=\"fnrestore\"", "id=\"fnnewid\""] {
                assert!(html.contains(id), "{id} missing: {html}");
            }
            assert!(!html.contains("class=\"fnhost\""));
            assert!(!html.contains("class=\"fncustom\""));
        }
    }

    #[tokio::test]
    async fn hosted_shell_names_the_public_origin_as_migrate_source_on_a_custom_domain() {
        let key = "EqJ5YpEEV3XLqEvKWLQHFhGAac2qXzSUoE6k2zbdnXBr";
        let req = custom_domain_request("https://try.example.org");
        let custom = shell_html_for_custom_domain_test(key, &req).await;
        assert!(
            custom.contains(r#"var FREENET_MIGRATE_SOURCE = "https://try.example.org";"#),
            "custom-domain hosted shell must name the public origin: {custom}"
        );
        // The assignment must precede the bar script that reads it.
        let set = custom.find("var FREENET_MIGRATE_SOURCE").unwrap();
        let used = custom.find("buildMigrateLink").unwrap();
        assert!(
            set < used,
            "FREENET_MIGRATE_SOURCE must be set before the bar runs"
        );

        let plain = shell_html_for_handoff_test(true, &[]).await;
        assert!(
            plain.contains("var FREENET_MIGRATE_SOURCE = null;"),
            "a non-custom hosted shell must leave the bar on the page origin: {plain}"
        );
    }

    #[tokio::test]
    async fn shell_page_hosted_mode_renders_proxy_chrome_bar() {
        // The hosted-mode "shell chrome" bar lives OUTSIDE the sandboxed iframe
        // and carries the privacy disclosure plus the Account popover
        // (access-key backup/restore + export-to-your-own-peer). It must render
        // in hosted mode and be ABSENT in non-hosted mode so a normal
        // single-user node is unaffected.
        let token = AuthToken::generate();
        let hosted = response_body(
            shell_page(&token, "testkey123", ApiVersion::V1, None, None, true).unwrap(),
        )
        .await;
        assert!(
            hosted.contains(r#"id="fnbar""#),
            "hosted bar missing: {hosted}"
        );
        // The always-visible disclosure must say both halves: the data is held
        // (encrypted) by this server, and full privacy needs your own peer.
        // Located via the bar's own `.nt` span, so the text cannot pass by
        // appearing somewhere else (the popover, a script) instead.
        let disclosure = hosted
            .split_once(r#"class="nt""#)
            .and_then(|(_, rest)| rest.split_once('>'))
            .and_then(|(_, rest)| rest.split_once("for full privacy."))
            .map(|(d, _)| d.trim())
            .expect("the bar's .nt disclosure must end 'for full privacy.'");
        assert!(
            disclosure.starts_with("Stored encrypted on this server."),
            "disclosure must lead with where the data lives: {disclosure}"
        );
        assert!(
            disclosure.contains("https://freenet.org/quickstart/"),
            "the install link must sit inside the disclosure, before \
             'for full privacy.': {disclosure}"
        );
        assert!(
            hosted.contains("Access key") && hosted.contains("Restore from key"),
            "access-key backup/restore controls missing"
        );
        assert!(hosted.contains("Export data"), "export control missing");
        // The export button must be wired to the node export endpoint, not a
        // placeholder. Pin the route so a refactor cannot silently revert it.
        assert!(
            hosted.contains("/v1/hosted/export"),
            "export button is not wired to the export endpoint"
        );
        // The access key is read from the shell-only token global; it is never
        // injected into the sandboxed iframe.
        assert!(
            hosted.contains("__freenet_user_token"),
            "access-key source global missing"
        );

        let plain = response_body(
            shell_page(&token, "testkey123", ApiVersion::V1, None, None, false).unwrap(),
        )
        .await;
        assert!(
            !plain.contains(r#"id="fnbar""#),
            "non-hosted shell must not render the proxy chrome bar"
        );
        assert!(
            !plain.contains("Export data"),
            "non-hosted shell must not render the export control"
        );
    }

    /// Regression test for freenet/river#1118: the shell page painted no
    /// background, so iOS Safari in dark mode showed white around a dark app
    /// (Safari fills toolbars, safe areas and overscroll from the top-level
    /// page). Substring pin only: `shell-theme.spec.ts` checks what browsers
    /// actually paint.
    #[tokio::test]
    async fn shell_page_background_follows_dark_mode_and_app_frame_stays_white() {
        let token = AuthToken::generate();
        for hosted in [false, true] {
            let html = response_body(
                shell_page(&token, "testkey123", ApiVersion::V1, None, None, hosted).unwrap(),
            )
            .await;
            // The shell's own style block is the first one; hosted mode adds a
            // second for its bar.
            let style = html
                .split_once("<style>")
                .and_then(|(_, rest)| rest.split_once("</style>"))
                .map(|(style, _)| style)
                .expect("shell style block");
            assert!(
                style.contains("@media (prefers-color-scheme:dark){html,body{background:#0a0a0b}}"),
                "hosted={hosted}: dark background rule missing: {style}"
            );
            // An app that paints no background shows whatever is behind its
            // transparent frame, and expects white there.
            assert!(
                style.contains("#app{background:#fff}"),
                "hosted={hosted}: app frame must stay white: {style}"
            );
            // Declaring a color-scheme on the shell would give the frame of
            // every app that declares none an opaque canvas of the other scheme.
            assert!(
                !style
                    .replace("prefers-color-scheme", "")
                    .contains("color-scheme"),
                "hosted={hosted}: the shell must not declare color-scheme: {style}"
            );
            assert!(!html.contains(r#"name="color-scheme""#));
        }
    }

    #[tokio::test]
    async fn shell_page_contains_iframe_and_bridge() {
        let token = AuthToken::generate();
        let html = response_body(
            shell_page(&token, "testkey123", ApiVersion::V1, None, None, false).unwrap(),
        )
        .await;

        // Shell page must contain sandboxed iframe
        assert!(
            html.contains(
                r#"sandbox="allow-scripts allow-forms allow-popups allow-popups-to-escape-sandbox allow-downloads allow-modals""#
            ),
            "iframe sandbox attribute missing or wrong allowlist"
        );
        // Iframe must grant clipboard + fullscreen via permissions-policy.
        // (Substring pin only — the behavioural guard that fullscreen is
        // actually enabled inside the sandboxed frame is the Playwright test
        // `the sandboxed contract iframe is granted fullscreen` in shell.spec.ts;
        // a substring cannot observe document.fullscreenEnabled.)
        assert!(
            html.contains(r#"allow="clipboard-read; clipboard-write; fullscreen *""#),
            "iframe permissions-policy missing clipboard/fullscreen grants"
        );
        // Iframe src must include __sandbox=1
        assert!(
            html.contains("__sandbox=1"),
            "iframe src missing __sandbox=1 param"
        );
        // Bridge script must be present
        assert!(
            html.contains("freenetBridge"),
            "bridge script not found in shell page"
        );
        // Auth token must NOT be exposed as window.__FREENET_AUTH_TOKEN__
        assert!(
            !html.contains("__FREENET_AUTH_TOKEN__"),
            "auth token exposed in global variable (security risk)"
        );
        // Auth token should be passed to the bridge function
        assert!(
            html.contains(&format!("freenetBridge(\"{}\")", token.as_str())),
            "auth token not passed to bridge"
        );
        // Default title and favicon must be present
        assert!(
            html.contains("<title>Freenet</title>"),
            "shell page title mismatch"
        );
        assert!(
            html.contains(r#"<link rel="icon" type="image/svg+xml" href="data:image/svg+xml,"#),
            "favicon should use inline data URI, not external URL"
        );
        assert!(
            !html.contains("freenet.org"),
            "shell page must not reference external origins (CORS). This is a \
             plain substring check over the whole rendered page, including the \
             inlined shell_bridge.js — so a COMMENT that merely mentions a \
             freenet.org host trips it too. If that is what you hit, drop the \
             hostname from the comment rather than loosening this assertion."
        );
        // Shell message handler must be present in bridge JS
        assert!(
            html.contains("__freenet_shell__"),
            "bridge JS must handle shell-level messages (title/favicon)"
        );
        // `allow-popups-to-escape-sandbox` MUST be present: it is what makes a
        // new tab open identically in every browser. The popup carries a real
        // user gesture from the frame that got the click, and lands on the shell
        // at the node's real origin. Routing new-window opens through the shell's
        // `open_url` bridge instead (the previous design) put `window.open`
        // inside a `message` handler, which Firefox's popup blocker refuses
        // outright — `message` is not in `dom.popup_allowed_events`.
        //
        // The flag was removed by PR #3818 (`ec140e09c`, "browser-based
        // permission prompts with iframe security hardening"), motivated by
        // #1499 — citation corrected in #5107, which found the old comment here
        // pointed at #1499 (the delegate-user-interaction feature request)
        // rather than at the change itself.
        //
        // #3818's concern — CONTRACT script executing at the node's real origin
        // — is what re-adding the flag has to answer, and the iframe `sandbox`
        // attribute cannot answer it: an escaped popup is a context we do not
        // control, and from there a contract can re-embed its own bytes itself.
        // The answer is `CONTRACT_CONTENT_SANDBOX_CSP` in `client_api.rs`: every
        // response carrying contract-authored bytes is served a `sandbox` CSP
        // directive, so the opaque origin is decided by this server rather than
        // by whichever context happens to embed it. Do NOT drop that header, and
        // do NOT narrow it to `Sec-Fetch-Dest: document`, without re-deriving
        // the argument — the concrete attack is in the header's comment.
        assert!(
            html.contains("allow-popups-to-escape-sandbox"),
            "escaped popups are required for cross-browser target=\"_blank\""
        );
    }

    /// Regression test for issue #3836: permission prompts must render as an
    /// in-page overlay in the shell DOM, NOT via browser Notifications (which
    /// users block, miss, or dismiss accidentally).
    #[tokio::test]
    async fn shell_page_permission_overlay_present_and_safe() {
        let token = AuthToken::generate();
        let html = response_body(
            shell_page(&token, "testkey123", ApiVersion::V1, None, None, false).unwrap(),
        )
        .await;

        // Overlay root and accessibility attributes
        assert!(
            html.contains("__freenet_perm_overlay"),
            "permission overlay root element missing from shell JS"
        );
        assert!(
            html.contains("'role', 'dialog'") || html.contains("\"role\", \"dialog\""),
            "overlay must declare role=dialog for a11y"
        );
        assert!(html.contains("aria-modal"), "overlay must set aria-modal");
        // Subscribes to the permission-event WebSocket and POSTs back with the
        // response. /permission/pending is still referenced as the
        // bootstrap-on-connect and `resync` reconciliation endpoint, plus the
        // no-WebSocket fallback, so the assertion below still holds.
        assert!(
            html.contains("/permission/events/ws"),
            "shell JS must subscribe to the /permission/events/ws WebSocket"
        );
        assert!(
            html.contains("/permission/pending"),
            "shell JS must reference /permission/pending for bootstrap/resync"
        );
        // #5213 regression pin. The permission channel MUST NOT ride a
        // long-lived HTTP request. Every open tab holds it for the tab's whole
        // life and all Freenet apps share one origin, so an SSE/EventSource
        // (or any other held-open HTTP request) permanently consumes one of
        // the browser's ~6 connections per origin PER TAB. At six tabs the
        // budget is gone and a seventh tab's document request queues forever
        // with no error surfaced — reproduced as a hard stall at tab 7, with
        // tabs 1-6 loading in ~30ms.
        //
        // This asserts on the SHELL JS only. The server still serves the
        // legacy SSE route for tabs opened before a node upgrade, so pinning
        // the absence of the route itself would be wrong; what must not come
        // back is the CLIENT holding one.
        //
        // SCOPE, so nobody mistakes this for the real guard: a substring check
        // can only rule out the ONE spelling of the violation that shipped. A
        // streamed `fetch()`, a long-poll, or any other request the shell
        // never lets finish would reintroduce #5213 and keep this assertion
        // green. The invariant itself ("the shell holds no HTTP request open")
        // is enforced behaviourally in a real browser by
        // crates/core/tests/playwright/tests/connection-exhaustion.spec.ts,
        // which loads the shell, waits, and fails if any request is still
        // unfinished. Keep this cheap check as the fast local signal, but if
        // you change how the shell subscribes, that spec is what must pass.
        //
        // Note that spec runs in a workflow that is path-filtered and NOT a
        // required check, so the strongest guard for this invariant cannot
        // block a merge while this weaker one can. Tracked in #5275.
        assert!(
            !html.contains("EventSource("),
            "shell JS must not open an EventSource: one held-open HTTP request \
             per tab exhausts the browser's ~6-connections-per-origin budget \
             and hangs the 7th Freenet tab (#5213)"
        );
        // The WebSocket has no auto-reconnect (EventSource did), so the shell
        // owns reconnection. Without it a single node restart would leave
        // every open tab permanently on the backed-off polling fallback.
        assert!(
            html.contains("schedulePermReconnect"),
            "shell JS must reconnect the permission WebSocket itself (#5213)"
        );
        assert!(
            html.contains("/respond"),
            "shell JS must POST to /permission/{{nonce}}/respond"
        );
        // The 404 branch is the cross-tab dismissal contract: "another tab
        // answered, hide my card".
        assert!(
            html.contains("r.status === 404"),
            "shell JS must treat 404 on respond as 'already answered' and hide the card"
        );
        // Event names the server emits. Pinning these here ensures the shell
        // stays in sync with the gateway's wire format. The names and payload
        // shapes are shared by both transports (the WebSocket carries the name
        // inside a JSON envelope; the legacy SSE route uses its `event:`
        // field), so these assertions are transport-independent.
        assert!(
            html.contains("'prompt_added'") || html.contains("\"prompt_added\""),
            "shell JS must handle the prompt_added event"
        );
        assert!(
            html.contains("'prompt_removed'") || html.contains("\"prompt_removed\""),
            "shell JS must handle the prompt_removed event"
        );
        // All delegate-controlled strings must go through textContent, never
        // innerHTML — guards against a future refactor re-opening XSS into
        // the trusted shell origin.
        assert!(
            html.contains("function setText(el, text)"),
            "setText helper (textContent-only) missing"
        );
        // Bound the overlay code path by the explicit `perm-overlay-flow`
        // markers in shell_bridge.js, NOT a code anchor. The previous bound
        // (`setInterval(reconcileFromPending` / `EventSource`) stopped SHORT of
        // the `prompt_added`/`prompt_removed` handlers, which ARE part of the
        // prompt-render flow #3836 protects — so a browser Notification
        // reintroduced into an event handler would have slipped past this
        // guard. The markers bracket the whole overlay + event-channel region
        // so the asserts below scan all of it (#4849 F2). Note the old code
        // anchor named `EventSource`, which #5213 removed: another reason
        // marker bounds beat code anchors here.
        let overlay_start = html
            .find("perm-overlay-flow:BEGIN")
            .expect("perm-overlay-flow:BEGIN marker must bracket the overlay flow");
        let overlay_end = html[overlay_start..]
            .find("perm-overlay-flow:END")
            .expect("perm-overlay-flow:END marker must bracket the overlay flow");
        let overlay_slice = &html[overlay_start..overlay_start + overlay_end];
        // The negative asserts below are only meaningful if the slice actually
        // CONTAINS the permission prompt-render surface. Pin that the marker-bounded
        // region includes the `prompt_added`/`prompt_removed` handlers, so a
        // refactor that moves them past `perm-overlay-flow:END` (shrinking the
        // slice) fails HERE rather than silently making the negative asserts
        // pass vacuously — the exact regression F2 exists to prevent (#4849).
        assert!(
            overlay_slice.contains("'prompt_added'") && overlay_slice.contains("'prompt_removed'"),
            "overlay guard slice must cover the permission prompt handlers (#4849 F2)"
        );
        assert!(
            !overlay_slice.contains("innerHTML"),
            "overlay code path must not use innerHTML (XSS surface)"
        );

        // The old permission-prompt-via-Notification flow must be gone: the
        // permission OVERLAY code path must not request or construct a browser
        // Notification (#3836 — delegate permission prompts must render as the
        // in-page permission overlay, never as a browser Notification users
        // block/miss/dismiss). Scoped to `overlay_slice`, NOT the whole shell:
        // browser Notifications are now legitimately used ELSEWHERE in the
        // bridge for new-MESSAGE notifications (a best-effort UX where a
        // missed/dismissed notification is fine, unlike a permission prompt),
        // pinned separately by `bridge_js_notification_proxy_invariants`. The
        // message-notification code sits well before the overlay root, so it is
        // outside this slice.
        assert!(
            !overlay_slice.contains("Notification.requestPermission"),
            "permission overlay must not request browser Notification permission (#3836)"
        );
        assert!(
            !overlay_slice.contains("new Notification("),
            "permission overlay must not construct a browser Notification (#3836)"
        );
        assert!(
            !html.contains("window.open('/permission/")
                && !html.contains("window.open(\"/permission/"),
            "shell must no longer open /permission/{{nonce}} as a popup (#3836)"
        );
        // The primary prompt channel is a pushed WebSocket (since #5213).
        // Pushed events must still arrive regardless of tab visibility; the
        // behavioral invariant (prompt_added, prompt_removed, and resync while
        // document.hidden === true) is pinned directly in
        // shell_bridge_permission_ws.test.mjs. Degraded fallback polling
        // pauses on `document.hidden` and reconciles immediately on
        // `visibilitychange`, so keep `visibilityState` out of the shell asset
        // as a secondary guard against reintroducing the old visibility-skip path.
        assert!(
            !html.contains("visibilityState"),
            "shell asset must not reintroduce the legacy document.visibilityState skip path; \
             pushed WebSocket prompt delivery must remain independent of tab visibility"
        );

        // Regression test for issue #3857: the overlay must read the new
        // tagged `caller` JSON shape and render the same Delegate /
        // Technical details treatment as the standalone /permission/{nonce}
        // page. A previous version of this code read `p.contract_id` and
        // fell through to "Unknown" — which silently re-shipped the bug
        // for the in-page overlay path even after the standalone page was
        // fixed. Tests below pin every replacement contract:
        //   1. The "Delegate says:" authorship label must survive (codex
        //      review point 2: removing it is a UX/security regression).
        //   2. The truncated-hash helper and tagged-caller formatter must
        //      both be present in the JS.
        //   3. The old `p.contract_id` field name must be gone.
        //   4. The old `<dl class="fn-ctx">` container must be gone.
        //   5. The new `formatCaller` helper must handle "webapp", "none",
        //      and unknown-kind variants so a future MessageOrigin variant
        //      (issue #3860) doesn't render as a bogus identity.
        assert!(
            html.contains("'Delegate says:'") || html.contains("\"Delegate says:\""),
            "shell overlay must render the 'Delegate says:' authorship label (#3857)"
        );
        assert!(
            html.contains("function truncateHash("),
            "shell overlay must define a truncateHash helper for the new disclosure (#3857)"
        );
        assert!(
            html.contains("function formatCaller("),
            "shell overlay must define a formatCaller helper for the tagged caller object (#3857)"
        );
        assert!(
            html.contains("p.caller"),
            "shell overlay must read p.caller from /permission/pending (#3857)"
        );
        assert!(
            !html.contains("p.contract_id"),
            "shell overlay must not read the removed p.contract_id field (#3857)"
        );
        assert!(
            !html.contains("'fn-ctx'") && !html.contains("\"fn-ctx\""),
            "shell overlay must not build the removed <dl class=\"fn-ctx\"> container (#3857)"
        );
        assert!(
            html.contains("'Freenet app '") || html.contains("\"Freenet app \""),
            "formatCaller must render webapp callers as 'Freenet app <hash>' (#3857)"
        );
        assert!(
            html.contains("'No app caller'") || html.contains("\"No app caller\""),
            "formatCaller must render the None / no-app case as 'No app caller' (#3857)"
        );
        assert!(
            html.contains("'Unknown caller'") || html.contains("\"Unknown caller\""),
            "formatCaller must have a forward-compatible fallback for unknown caller kinds (#3857)"
        );
        // The Technical details disclosure is the one the standalone page
        // also exposes; the overlay must mirror it so both code paths show
        // the user the same information.
        assert!(
            html.contains("'Technical details'") || html.contains("\"Technical details\""),
            "shell overlay must include a 'Technical details' disclosure (#3857)"
        );
        // The inline truncated delegate line is the always-visible passive
        // anomaly signal (codex review point 3). It must appear above the
        // Technical details disclosure, not only inside it.
        assert!(
            html.contains("'fn-delegate-line'") || html.contains("\"fn-delegate-line\""),
            "shell overlay must render the inline truncated delegate hash line (#3857)"
        );
    }

    /// Regression test: the iframe must use data-src (not src) so JS can build
    /// the final URL with the hash fragment before triggering the first load.
    /// Previously, src was set in HTML and the hash was sent via postMessage on
    /// the load event, but WASM apps hadn't registered their listener yet.
    /// See: #3747 (comment)
    #[tokio::test]
    async fn shell_page_iframe_uses_data_src_for_deep_linking() {
        let token = AuthToken::generate();
        let html = response_body(
            shell_page(&token, "testkey123", ApiVersion::V1, None, None, false).unwrap(),
        )
        .await;

        // The iframe must NOT have a src attribute (which would trigger an
        // immediate load before JS can append the hash fragment).
        assert!(
            !html.contains(
                r#"<iframe id="app" sandbox="allow-scripts allow-forms allow-popups allow-downloads" src="#
            ),
            "iframe must use data-src, not src, to avoid loading before JS appends the hash"
        );
        // The iframe must have data-src with the sandbox URL.
        assert!(
            html.contains("data-src=\"/"),
            "iframe must have data-src attribute for JS to read"
        );
    }

    #[tokio::test]
    async fn shell_page_forwards_query_params_to_iframe() {
        let token = AuthToken::generate();
        let qs = Some("invitation=abc123&room=test".to_string());
        let html = response_body(
            shell_page(&token, "testkey123", ApiVersion::V1, qs, None, false).unwrap(),
        )
        .await;

        // Query params should be forwarded to iframe src
        assert!(
            html.contains("invitation=abc123"),
            "invitation param not forwarded to iframe"
        );
        assert!(
            html.contains("room=test"),
            "room param not forwarded to iframe"
        );
        // __sandbox=1 must always be first
        assert!(
            html.contains("?__sandbox=1&"),
            "__sandbox=1 not first in iframe params"
        );
    }

    /// Regression test for #3841 (deep-link reload). When a sub-path is
    /// threaded into shell generation, the iframe's `data-src` must point
    /// at that sub-page (`/v1/contract/web/KEY/news/?__sandbox=1`) so the
    /// in-iframe webapp starts on the requested route. Before the fix the
    /// shell always pointed the iframe at the contract root, so reloading
    /// a deep link silently dropped the user back at `/`.
    #[tokio::test]
    async fn shell_page_embeds_sub_path_in_iframe_data_src() {
        let token = AuthToken::generate();

        // Directory-style deep link.
        let html = response_body(
            shell_page(
                &token,
                "testkey123",
                ApiVersion::V1,
                None,
                Some("news/"),
                false,
            )
            .unwrap(),
        )
        .await;
        assert!(
            html.contains(r#"data-src="/v1/contract/web/testkey123/news/?__sandbox=1""#),
            "iframe data-src must carry the sub-path; got: {html}"
        );

        // Nested extensionless deep link.
        let html = response_body(
            shell_page(
                &token,
                "testkey123",
                ApiVersion::V1,
                None,
                Some("about/team"),
                false,
            )
            .unwrap(),
        )
        .await;
        assert!(
            html.contains(r#"data-src="/v1/contract/web/testkey123/about/team?__sandbox=1""#),
            "iframe data-src must carry the nested sub-path; got: {html}"
        );

        // `None` sub-path keeps the iframe pointed at the contract root —
        // pins that the new parameter does not change root-load behaviour.
        let html = response_body(
            shell_page(&token, "testkey123", ApiVersion::V1, None, None, false).unwrap(),
        )
        .await;
        assert!(
            html.contains(r#"data-src="/v1/contract/web/testkey123/?__sandbox=1""#),
            "root load must still point the iframe at the contract root; got: {html}"
        );
    }

    /// The sub-path is interpolated into the iframe URL's path component,
    /// so query/fragment delimiters, control characters, and `..`/`.`
    /// traversal segments must be rejected before they can corrupt the
    /// `data-src` URL (or, once the browser HTML-unescapes the attribute,
    /// the surrounding markup) or — for `..` — be normalized by the
    /// browser into a different contract's prefix.
    #[test]
    fn sanitize_shell_sub_path_accepts_safe_paths_and_rejects_dangerous() {
        // A percent-escape that SURVIVES axum's single decode is a second,
        // browser-side decode waiting to happen: `%252e%252e` on the wire
        // arrives here as the literal `%2e%2e`, passes the dot-segment check,
        // and is then normalized to `..` by the URL parser in whatever we hand
        // back — the iframe `data-src`, or the sub-page redirect. Measured
        // end to end: it resolved to ANOTHER contract's page inside a shell
        // holding this contract's auth token.
        for encoded in [
            "%2e%2e/OTHERKEY/index.html",
            "%2E%2E/OTHERKEY/index.html",
            ".%2e/OTHERKEY/index.html",
            "%2e/index.html",
            "sub/%2e%2e/%2e%2e/index.html",
            "a%25b.html",
        ] {
            assert!(
                sanitize_shell_sub_path(encoded).is_err(),
                "{encoded} must be rejected: it is once-decoded here but decoded \
                 again by the browser"
            );
        }

        // Safe relative paths used by real multi-page webapps.
        for ok in ["news/", "about/team", "page2", "index.html", "a/b/c/"] {
            assert_eq!(
                sanitize_shell_sub_path(ok).unwrap(),
                ok,
                "{ok} must be accepted unchanged"
            );
        }

        // `..`/`.` segments MUST be rejected (Codex review, #3841): the
        // browser collapses dot-segments in a URL *before* requesting the
        // iframe, so `/v1/contract/web/KEY/../OTHER/` would be normalized
        // to `/v1/contract/web/OTHER/` and load a different contract under
        // the current shell's token. The later `sandbox_content_body`
        // canonicalization never sees the un-normalized traversal, so this
        // guard is the only layer that can stop it.
        for traversal in ["..", "../other", "a/../b", "a/..", "a/./b", "."] {
            assert!(
                matches!(
                    sanitize_shell_sub_path(traversal),
                    Err(WebSocketApiError::InvalidParam { .. })
                ),
                "{traversal:?} (dot-segment) must be rejected"
            );
        }

        // Dangerous inputs that would break out of the URL path component
        // or inject into the attribute/markup must be rejected.
        for bad in [
            "/absolute",        // leading slash escapes the contract prefix
            "news/?evil=1",     // `?` starts a query, corrupting __sandbox=1
            "news/#frag",       // `#` starts a fragment
            "a b",              // whitespace
            "x\r\nInjected: y", // CRLF (header/markup injection surface)
            "back\\slash",      // backslash (browsers may treat as `/`)
            "tab\tafter",       // control char
        ] {
            assert!(
                matches!(
                    sanitize_shell_sub_path(bad),
                    Err(WebSocketApiError::InvalidParam { .. })
                ),
                "{bad:?} must be rejected"
            );
        }
    }

    /// End-to-end regression for #3841: a deep-link reload routed through
    /// `contract_home` (the path `web_subpages` takes for a top-level
    /// document load of a sub-page) must fetch/cache the contract AND
    /// produce a shell whose iframe loads the requested sub-page, not the
    /// contract root. Drives the real `ensure_contract_cached` cycle via
    /// `serve_one_get`, then inspects the rendered shell HTML.
    #[tokio::test]
    async fn contract_home_with_sub_path_renders_shell_for_that_page() {
        let contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            Arc::new(ContractCode::from(vec![3, 1, 8, 4, 1])),
            Parameters::from(vec![3, 8, 4, 1]),
        )));
        let instance_id = *contract.key().id();
        let key = instance_id.to_string();
        let state = WrappedState::new(vec![4, 2]);
        clear_cache(&instance_id).await;

        // Warm cache whose stored hash matches the state the served GET
        // returns, so `unpack_if_stale` takes its matching-hash early
        // return and the refresh succeeds without a real WebApp unpack.
        let cache_dir = contract_web_path(&instance_id);
        tokio::fs::create_dir_all(&cache_dir).await.unwrap();
        let matching_hash = hash_state(state.as_ref());
        tokio::fs::write(state_hash_path(&instance_id), matching_hash.to_be_bytes())
            .await
            .unwrap();

        let (sender, mut rx) = request_channel();
        let token = AuthToken::generate();
        let handler = {
            let key = key.clone();
            tokio::spawn(async move {
                contract_home(
                    key,
                    sender,
                    token,
                    ApiVersion::V1,
                    None,
                    Some("news/"),
                    false,
                    &test_webapp_cache(),
                    None,
                    &[],
                )
                .await
                .map(|resp| resp.into_response())
            })
        };

        // Service the fetch the shell render triggers.
        serve_one_get(&mut rx, &contract, &state).await;

        let resp = handler
            .await
            .expect("contract_home task must not panic")
            .expect("contract_home must succeed once the GET is served");
        let html = response_body(resp).await;
        assert!(
            html.contains(&format!(
                r#"data-src="/v1/contract/web/{key}/news/?__sandbox=1""#
            )),
            "deep-link shell iframe must load the sub-page; got: {html}"
        );

        clear_cache(&instance_id).await;
    }

    #[tokio::test]
    async fn sandbox_content_injects_shims_not_auth_token() {
        let dir = tempfile::tempdir().unwrap();
        let key = "testkey123";
        let html = r#"<!DOCTYPE html><html><head></head><body>Hello</body></html>"#;
        std::fs::write(dir.path().join("index.html"), html).unwrap();

        let result = response_body(
            sandbox_content_body(dir.path(), key, ApiVersion::V1, "index.html")
                .await
                .unwrap(),
        )
        .await;

        // WS shim must be injected
        assert!(
            result.contains("FreenetWebSocket"),
            "WebSocket shim not injected"
        );
        assert!(
            result.contains("window.WebSocket = FreenetWebSocket"),
            "WebSocket override not set"
        );
        // Navigation interceptor must be injected alongside WebSocket shim
        assert!(
            result.contains("type: 'navigate'"),
            "navigation interceptor not injected"
        );
        // Auth token must NOT appear in sandbox content
        assert!(
            !result.contains("__FREENET_AUTH_TOKEN__"),
            "auth token leaked into sandbox content"
        );
    }

    /// Regression test: the shell page's `<title>` is hardcoded (`shell.html`)
    /// and the sandboxed iframe cannot touch `document.title` on the parent
    /// directly (no `allow-same-origin`), so before `TITLE_SYNC_JS` existed
    /// the browser tab showed "Freenet" forever for any contract that did not
    /// hand-roll its own postMessage sender — which was every contract except
    /// River, Atlas, and Delta. This asserts the sync script is injected
    /// alongside the WS shim and interceptor for EVERY sandboxed page,
    /// including one with no app JS at all.
    #[tokio::test]
    async fn sandbox_content_injects_title_sync() {
        let dir = tempfile::tempdir().unwrap();
        let key = "testkey123";
        let html =
            r#"<!DOCTYPE html><html><head><title>My App</title></head><body>Hello</body></html>"#;
        std::fs::write(dir.path().join("index.html"), html).unwrap();

        let result = response_body(
            sandbox_content_body(dir.path(), key, ApiVersion::V1, "index.html")
                .await
                .unwrap(),
        )
        .await;

        assert!(
            result.contains("type: 'title'"),
            "title sync script not injected"
        );
        assert!(
            result.contains("__freenet_shell__: true"),
            "title sync script must use the shell postMessage bridge protocol"
        );
        // Must forward document.title, not a hardcoded string — this is what
        // makes it work for every app rather than needing per-app wiring.
        assert!(
            TITLE_SYNC_JS.contains("document.title"),
            "title sync script must read document.title, not a fixed string"
        );
    }

    /// Every sandboxed page gets the geolocation shim, so an app that calls
    /// the standard `navigator.geolocation` reaches the shell's per-app
    /// consent instead of failing on the frame's opaque origin. Scope: this
    /// only shows the shim is in the page; what it may do is decided by the
    /// shell (`shell_bridge_geolocation.test.mjs`) and exercised in a real
    /// browser by `tests/playwright/tests/geolocation.spec.ts`.
    #[tokio::test]
    async fn sandbox_content_injects_geolocation_shim() {
        let dir = tempfile::tempdir().unwrap();
        let key = "testkey123";
        let html = r#"<!DOCTYPE html><html><head><title>Map</title><script>var appHeadScript = 1;</script></head><body></body></html>"#;
        std::fs::write(dir.path().join("index.html"), html).unwrap();

        let result = response_body(
            sandbox_content_body(dir.path(), key, ApiVersion::V1, "index.html")
                .await
                .unwrap(),
        )
        .await;

        assert!(
            result.contains(GEOLOCATION_SHIM_JS),
            "geolocation shim not injected into the sandboxed page"
        );
        // Injected before the first `</head>`, like the other shims: after
        // the app's <head> scripts and before its <body> scripts. A <head>
        // script that calls geolocation while the page loads gets the
        // browser's refusal; calls made later (a button, an event) use the
        // shim.
        let shim_at = result.find(GEOLOCATION_SHIM_JS).unwrap();
        let head_end = result.find("</head>").unwrap();
        let app_head_script = result.find("appHeadScript").unwrap();
        assert!(shim_at < head_end, "shim must be injected inside <head>");
        assert!(
            app_head_script < shim_at,
            "shim must come after the app's own <head> scripts"
        );
        assert_eq!(
            result.matches(GEOLOCATION_SHIM_JS).count(),
            1,
            "shim must be injected exactly once"
        );
    }

    #[tokio::test]
    async fn ws_shim_injected_without_head_tag() {
        let dir = tempfile::tempdir().unwrap();
        let key = "testkey123";
        // HTML with <body> but no </head> tag
        let html = "<body><div>Hello</div></body>";
        std::fs::write(dir.path().join("index.html"), html).unwrap();

        let result = response_body(
            sandbox_content_body(dir.path(), key, ApiVersion::V1, "index.html")
                .await
                .unwrap(),
        )
        .await;

        assert!(
            result.contains("FreenetWebSocket"),
            "WebSocket shim not injected when no </head> tag"
        );
        // Shim should appear before <body
        let shim_pos = result.find("FreenetWebSocket").unwrap();
        let body_pos = result.find("<body").unwrap();
        assert!(
            shim_pos < body_pos,
            "shim should be injected before <body> tag"
        );
        // The geolocation shim rides along on the same fallback path.
        let geo_pos = result
            .find(GEOLOCATION_SHIM_JS)
            .expect("geolocation shim not injected when no </head> tag");
        assert!(
            geo_pos < body_pos,
            "geolocation shim should be injected before <body> tag"
        );
    }

    #[tokio::test]
    async fn ws_shim_injected_in_minimal_html() {
        let dir = tempfile::tempdir().unwrap();
        let key = "testkey123";
        // Minimal HTML with no <head> or <body> tags
        let html = "<div>Hello World</div>";
        std::fs::write(dir.path().join("index.html"), html).unwrap();

        let result = response_body(
            sandbox_content_body(dir.path(), key, ApiVersion::V1, "index.html")
                .await
                .unwrap(),
        )
        .await;

        assert!(
            result.contains("FreenetWebSocket"),
            "WebSocket shim not injected in minimal HTML"
        );
        // Shim should be prepended (appears before the content)
        assert!(
            result.starts_with("<script>"),
            "shim should be prepended to content when no head/body tags"
        );
    }

    #[tokio::test]
    async fn shell_page_strips_sandbox_prefixed_params() {
        let token = AuthToken::generate();
        let qs = Some("__sandbox_extra=evil&invitation=abc&__sandboxFoo=bar".to_string());
        let html = response_body(
            shell_page(&token, "testkey123", ApiVersion::V1, qs, None, false).unwrap(),
        )
        .await;

        // __sandbox-prefixed params must be stripped
        assert!(
            !html.contains("__sandbox_extra"),
            "__sandbox_extra param should be stripped"
        );
        assert!(
            !html.contains("__sandboxFoo"),
            "__sandboxFoo param should be stripped"
        );
        // Normal params should be forwarded
        assert!(
            html.contains("invitation=abc"),
            "normal param should be forwarded"
        );
    }

    /// Regression test for the cross-contract `authToken` injection
    /// surface raised in review. A crafted cross-contract link with
    /// `?authToken=attacker_value` reaches `shell_page` via the
    /// `resolved.search` passthrough in the navigate bridge (or via a
    /// pasted deep link that the subpage redirect forwards). The
    /// iframe URL must never carry an attacker-supplied `authToken`
    /// because any webapp that reads credentials from
    /// `location.search` (Delta, River) would pick it up and use it
    /// as its WebSocket credential.
    #[tokio::test]
    async fn shell_page_strips_auth_token_from_forwarded_query() {
        let token = AuthToken::generate();
        let qs = Some("authToken=attacker_value&invite=abc&authTokenExtra=x".to_string());
        let html = response_body(
            shell_page(&token, "testkey123", ApiVersion::V1, qs, None, false).unwrap(),
        )
        .await;
        assert!(
            !html.contains("attacker_value"),
            "attacker-supplied authToken value must not reach iframe src"
        );
        assert!(
            !html.contains("authTokenExtra"),
            "authToken-prefixed params must also be stripped"
        );
        assert!(
            html.contains("invite=abc"),
            "harmless params must still be forwarded"
        );
        // The only authToken in the resulting HTML is the
        // freshly-generated one passed to `freenetBridge(authToken)`,
        // not a query-string value in the iframe src.
        assert!(
            html.contains(&format!("freenetBridge(\"{}\"", token.as_str())),
            "shell must still bind the freshly-generated auth token"
        );
    }

    /// PR #5750 review: the shell's `_freload` recovery stamp must not reach
    /// the app's iframe (its `data-src`), whatever the encoding of its name,
    /// while the app's own params still do.
    #[tokio::test]
    async fn shell_page_drops_recovery_stamp_from_iframe_params() {
        let token = AuthToken::generate();
        let qs = Some("invite=abc&_freload=1700000000000-0&_fre%6Coad=1-1&b=2".to_string());
        let html = response_body(
            shell_page(&token, "testkey123", ApiVersion::V1, qs, None, false).unwrap(),
        )
        .await;
        let data_src = html
            .split("data-src=\"")
            .nth(1)
            .and_then(|s| s.split('"').next())
            .expect("the shell has an iframe data-src");
        assert!(
            !data_src.contains("_freload") && !data_src.contains("_fre%6Coad"),
            "the recovery stamp must not be forwarded into the iframe: {data_src}"
        );
        assert!(
            data_src.contains("invite=abc") && data_src.contains("b=2"),
            "the app's own params must still be forwarded: {data_src}"
        );
    }

    #[tokio::test]
    async fn shell_page_escapes_html_in_query_params() {
        let token = AuthToken::generate();
        let qs = Some("foo=\"><script>alert(1)</script>".to_string());
        let html = response_body(
            shell_page(&token, "testkey123", ApiVersion::V1, qs, None, false).unwrap(),
        )
        .await;

        // The double quote and angle brackets must be escaped
        assert!(
            !html.contains("\"><script>alert"),
            "unescaped HTML injection in iframe src"
        );
        assert!(
            html.contains("&quot;"),
            "double quote should be HTML-escaped"
        );
    }

    /// Hosted mode (P2-frontend of #4381): the shell page must mint/load a
    /// durable per-user token in `localStorage` and hand it to the bridge as a
    /// second argument, so the proxied WebSocket upgrade carries
    /// `?userToken=<token>`.
    #[tokio::test]
    async fn shell_page_hosted_mode_injects_user_token() {
        let token = AuthToken::generate();
        let html = response_body(
            shell_page(&token, "testkey123", ApiVersion::V1, None, None, true).unwrap(),
        )
        .await;

        // The localStorage token-minting snippet must be present.
        assert!(
            html.contains("__freenet_user_token__"),
            "hosted-mode shell must include the durable localStorage token key; got: {html}"
        );
        assert!(
            html.contains("crypto.getRandomValues"),
            "hosted-mode token must be minted from crypto.getRandomValues, not request input"
        );
        assert!(
            html.contains("localStorage.setItem"),
            "hosted-mode token must be persisted to localStorage"
        );
        // New identities must mint a base58 access key: the shell must carry the
        // inline base58 encoder and the Bitcoin/bs58 alphabet, and must NOT use
        // the old hex encoding (`toString(16)`). The server hashes the raw token
        // string, so a previously stored hex token still works — this only pins
        // the format newly minted tokens take. See shell_user_token.js.
        assert!(
            html.contains("base58Encode")
                && html.contains("123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"),
            "hosted-mode token must be minted as base58 via the inline encoder; got: {html}"
        );
        assert!(
            !html.contains("toString(16)"),
            "hosted-mode token must no longer be hex-encoded (toString(16)); got: {html}"
        );
        // The bridge must be called with the user-token argument AND the
        // hosted-mode flag (so it can fail closed over http).
        assert!(
            html.contains(&format!(
                "freenetBridge(\"{}\", __freenet_user_token, true);",
                token.as_str()
            )),
            "hosted-mode shell must call freenetBridge with the user token and hosted flag; got: {html}"
        );
        // The bridge must NOT be called in the 1-arg form in hosted mode.
        assert!(
            !html.contains(&format!("freenetBridge(\"{}\");", token.as_str())),
            "hosted-mode shell must not emit the 1-arg freenetBridge call"
        );
    }

    /// Non-hosted mode must be byte-for-byte the pre-#4381 shell: no token
    /// snippet, the original 1-arg `freenetBridge(...)` call, and no `userToken`
    /// string anywhere. This is the no-regression guard for the default path.
    #[tokio::test]
    async fn shell_page_non_hosted_mode_omits_user_token() {
        let token = AuthToken::generate();
        let html = response_body(
            shell_page(&token, "testkey123", ApiVersion::V1, None, None, false).unwrap(),
        )
        .await;

        // The per-user-token MINTING machinery (the localStorage snippet and
        // its `__freenet_user_token` variable) must be absent: a non-hosted
        // visitor never gets a durable identity. Note the always-injected
        // `SHELL_BRIDGE_JS` still *mentions* `userToken` as an inert, undefined
        // closure argument guarded by `if (userToken)`, so we deliberately do
        // not assert the substring `userToken` is wholly absent — we assert the
        // minting snippet and the 2-arg call (the parts that actually activate
        // the feature) are absent.
        assert!(
            !html.contains("__freenet_user_token"),
            "non-hosted shell must not mint a per-user token; got: {html}"
        );
        // NB: the always-injected bridge legitimately calls `localStorage.setItem`
        // for per-contract notification preferences (consent / snooze — see
        // `bridge_js_notification_proxy_invariants`). That is NOT a per-user
        // identity token, so we do not blanket-ban `setItem` here; the
        // token-persistence guard is the absence of the token key
        // (`__freenet_user_token`, above) and of the 2-arg bridge call (below).
        assert!(
            !html.contains(", __freenet_user_token)"),
            "non-hosted shell must not call freenetBridge with a user token"
        );
        // The original single-argument bridge call must be emitted unchanged
        // (byte-for-byte the pre-#4381 output).
        assert!(
            html.contains(&format!("freenetBridge(\"{}\");", token.as_str())),
            "non-hosted shell must emit the original 1-arg freenetBridge call; got: {html}"
        );
    }

    /// Pins the shell's peer-restart recovery, which is driven AUTONOMOUSLY by
    /// the node's trusted stale-token close code (PR #4781, server-4401 design).
    /// On a node restart the shell's in-memory auth token is invalidated; the
    /// node answers the reconnecting WebSocket with application close code 4401
    /// (`AUTH_TOKEN_INVALID_CLOSE_CODE`) and closes it. The shell — which owns
    /// the WS and the token — sees that close and re-fetches THIS shell HTML
    /// (minting a fresh token) with a cache-busting top-level `location.replace`.
    /// The shell does NOT depend on the sandboxed app asking (the old, spoofable
    /// `type:'reload'` message path is removed).
    #[test]
    fn bridge_js_reloads_shell_on_auth_token_invalid_close() {
        assert!(
            SHELL_BRIDGE_JS.contains("code === 4401 && !clientClosed"),
            "shell must recover on the node's trusted stale-token close code (4401)"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("if (isTrustedStaleTokenClose(e.code, ws._clientClosed))"),
            "recovery must trigger on a SERVER-initiated 4401 close only"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("triggerRecoveryReload()"),
            "the 4401 close must drive the autonomous recovery reload"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("location.replace(decision.url)"),
            "recovery must be a cache-busting top-level navigation (location.replace)"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("_freload"),
            "recovery must cache-bust so a stale cached shell (dead token) can't loop"
        );
        // The untrusted, spoofable iframe-initiated reload path must be GONE.
        assert!(
            !SHELL_BRIDGE_JS.contains("msg.type === 'reload'"),
            "the iframe-initiated reload trigger must be removed (recovery is \
             driven by the node's trusted close code, not the app's say-so)"
        );
    }

    /// Call-site pins for the `_freload` hygiene in the shell bridge. The pure
    /// helpers are unit-tested in `shell_bridge_reload.test.mjs`, but those
    /// tests extract the helpers and cannot see whether the shell still calls
    /// them: reverting the same-contract navigation to building the frame path
    /// from `resolved.search` (which carries a link's stamp into the frame),
    /// or dropping the load-time `stripFreload()` call, passes every node test.
    #[test]
    fn bridge_js_calls_the_freload_hygiene_helpers() {
        assert!(
            SHELL_BRIDGE_JS.contains("var newIframePath = sameContractFramePath(")
                && SHELL_BRIDGE_JS.contains("navigateFrame(newIframePath);")
                && SHELL_BRIDGE_JS.contains("iframePath: newIframePath"),
            "same-contract navigation must build the frame src and \
             history.state.iframePath from sameContractFramePath (drops _freload)"
        );
        assert!(
            !SHELL_BRIDGE_JS.contains("resolved.pathname + resolved.search"),
            "the frame path must not be rebuilt from the raw resolved query"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("\n  stripFreload();\n"),
            "the shell must drop the recovery stamp from the address bar on load"
        );
    }

    /// Drift pin: the JS recovery guard hardcodes the literal `4401`, but the
    /// SERVER side that emits the close frame uses the Rust constant
    /// `AUTH_TOKEN_INVALID_CLOSE_CODE` as its single source of truth. Nothing
    /// but this test ties the two together, so a future change to the constant
    /// would silently break shell recovery (the node would close with a new
    /// code the JS no longer recognizes). This assertion FAILS if they drift.
    #[test]
    fn bridge_js_close_code_matches_rust_constant() {
        use crate::client_events::websocket::AUTH_TOKEN_INVALID_CLOSE_CODE;
        assert!(
            SHELL_BRIDGE_JS.contains(&format!(
                "code === {AUTH_TOKEN_INVALID_CLOSE_CODE} && !clientClosed"
            )),
            "shell_bridge.js must gate recovery on the server's \
             AUTH_TOKEN_INVALID_CLOSE_CODE ({AUTH_TOKEN_INVALID_CLOSE_CODE}); the JS literal \
             drifted from the Rust constant"
        );
    }

    /// Pins the two safeguards on the recovery reload (PR #4781 review, MAJOR #2):
    /// (1) it is UNFORGEABLE — a sandboxed contract cannot manufacture the 4401
    /// trigger by asking the shell to close its own socket, because the close
    /// proxy marks iframe-initiated closes (`_clientClosed`) and clamps any
    /// app-range (4000-4999) code the iframe requests; and (2) the reload cap is
    /// FAIL-CLOSED and storage-independent — it lives in the `_freload` URL param
    /// (not writable by the contract, always present even in private mode), so a
    /// loop is bounded even when sessionStorage is unavailable.
    #[test]
    fn bridge_js_recovery_reload_is_unforgeable_and_bounded() {
        // Unforgeable: iframe-requested closes are marked (`_clientClosed`) so the
        // trusted-close decision rejects them, AND their app-range codes are
        // clamped so 4401 can't even surface to onclose.
        assert!(
            SHELL_BRIDGE_JS.contains("ws._clientClosed = true"),
            "the close proxy must mark iframe-initiated closes so 4401 isn't trusted from them"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("function isTrustedStaleTokenClose(")
                && SHELL_BRIDGE_JS.contains("code === 4401 && !clientClosed"),
            "recovery must only trust a server-initiated 4401 close (not iframe-initiated)"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("function clampProxiedCloseCode(")
                && SHELL_BRIDGE_JS.contains("code >= 4000 && code <= 4999"),
            "the close proxy must clamp app-range close codes the iframe requests"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("ws.close(clampProxiedCloseCode(msg.code), msg.reason)"),
            "the close proxy must apply the clamp to the iframe-requested code"
        );
        // Fail-closed, storage-independent cap keyed on the top-document URL.
        assert!(
            SHELL_BRIDGE_JS.contains("function reloadUrlCapDecision("),
            "the reload cap must be computed from the URL (storage-independent, fail-closed)"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("reloadUrlCapDecision(location.href, Date.now())"),
            "recovery must consult the URL-param cap before reloading"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("count >= MAX"),
            "the URL cap must refuse once the per-window reload count is reached"
        );
    }

    /// Pins that the per-user-token machinery is wired through the bridge JS
    /// itself (not just the page wrapper): the WS-open handler must append the
    /// `userToken` query param to the real WebSocket URL when a token is set,
    /// and `SHELL_USER_TOKEN_JS` must mint it from OS entropy.
    #[test]
    fn bridge_js_appends_user_token_param() {
        assert!(
            SHELL_BRIDGE_JS
                .contains("function freenetBridge(authToken, userToken, hostedMode, options)"),
            "bridge function must accept the per-user token and hosted-mode arguments"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("u.searchParams.set('userToken', userToken)"),
            "bridge must append userToken to the real WebSocket URL"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("if (userToken"),
            "bridge must only append userToken when present (non-hosted = undefined)"
        );
        assert!(
            SHELL_USER_TOKEN_JS.contains("crypto.getRandomValues"),
            "user-token snippet must mint the token from OS entropy"
        );
        assert!(
            SHELL_USER_TOKEN_JS.contains("__freenet_user_token__"),
            "user-token snippet must persist under the durable localStorage key"
        );
    }

    /// freenet/river#408: the browser-notification proxy carries several
    /// security-relevant invariants (a sandboxed contract app hands notifications
    /// to the real-origin shell over the postMessage bridge). Pin them by source
    /// so a refactor can't silently drop them — same discipline as the other
    /// `SHELL_BRIDGE_JS.contains` guards above.
    #[test]
    fn bridge_js_notification_proxy_invariants() {
        // Consent key is derived ONLY from the trusted server-routed path, never
        // from message content, and matches BOTH API versions so a v2 load isn't
        // stranded (permission granted but every notification silently dropped).
        assert!(
            SHELL_BRIDGE_JS.contains(r"/\/v[12]\/contract\/web\/([^/?#]+)/"),
            "notification consent key must derive from the /v[12]/contract/web/<key> path"
        );
        // The markers bracket showAppNotification so shell_bridge_notifications
        // .test.mjs can extract and drive it. Pin them here: without this,
        // deleting the markers AND the .mjs cases together leaves CI green with
        // the #5043 status coverage silently gone.
        let show_start = SHELL_BRIDGE_JS
            .find("notify-show:BEGIN")
            .expect("notify-show:BEGIN marker must bracket showAppNotification");
        let show_end = SHELL_BRIDGE_JS[show_start..]
            .find("notify-show:END")
            .expect("notify-show:END marker must bracket showAppNotification");
        let show_slice = &SHELL_BRIDGE_JS[show_start..show_start + show_end];
        // Same for the enable-prompt ladder (#5043 item 3).
        let offer_start = SHELL_BRIDGE_JS
            .find("notify-offer:BEGIN")
            .expect("notify-offer:BEGIN marker must bracket maybeOfferNotifications");
        assert!(
            SHELL_BRIDGE_JS[offer_start..].contains("notify-offer:END"),
            "notify-offer:END marker must bracket maybeOfferNotifications"
        );
        // Every notification is gated on BOTH the browser permission AND this
        // contract's own consent. Asserted against the marker-bounded slice, so
        // the gates must live INSIDE showAppNotification — two file-wide
        // `contains` calls would stay green if a refactor moved them out.
        // (Two separate gates since #5043, so each drop can report its own
        // `notification_status` back to the app instead of returning silently.)
        assert!(
            show_slice.contains("Notification.permission !== 'granted'")
                && show_slice.contains("!contractHasConsent()"),
            "showAppNotification must gate on browser permission AND per-contract consent"
        );
        // "Not now" must be durable so a contract that re-sends the enable prompt
        // can't re-pin the host-owned bar over the app.
        assert!(
            SHELL_BRIDGE_JS.contains("isNotifySnoozed()")
                && SHELL_BRIDGE_JS.contains("setNotifySnoozed()"),
            "notification dismissal must be enforced via the snooze guard"
        );
        // Notifications pass a rate limiter (per-tag + rolling global cap) so a
        // consented contract can't flood the user with OS notifications.
        assert!(
            SHELL_BRIDGE_JS.contains("notifyLimiter.ok("),
            "notifications must pass the per-tag + global rate limiter"
        );
        // Attacker-controlled notification text is length-capped (text-only).
        assert!(
            SHELL_BRIDGE_JS.contains("String(msg.title).slice(0, 128)"),
            "notification title must be length-capped"
        );
        // The permission prompt is only fired from a real click on the shell
        // affordance (transient activation must come from the shell frame).
        assert!(
            SHELL_BRIDGE_JS.contains("Notification.requestPermission(done)"),
            "permission prompt must be requested from the shell affordance click"
        );
    }

    /// Reading `navigator.serviceWorker` throws a SecurityError in a sandboxed
    /// document without 'allow-same-origin': the property exists on Navigator
    /// (so an `'serviceWorker' in navigator` feature-check passes) but its
    /// GETTER throws. In 0.2.107 the eager installNotifyClickListener() call
    /// read it unguarded; the uncaught throw killed freenetBridge before its
    /// message handlers installed and every locally-served web app hung
    /// (#4945). All serviceWorker access must go through the try/catch
    /// accessor.
    #[test]
    fn bridge_js_service_worker_reads_survive_sandboxed_navigator() {
        assert!(
            SHELL_BRIDGE_JS.contains("function serviceWorkerOrNull()"),
            "the try/catch serviceWorker accessor must exist"
        );
        let body_start = SHELL_BRIDGE_JS
            .find("function serviceWorkerOrNull()")
            .unwrap();
        let body = &SHELL_BRIDGE_JS[body_start..body_start + 400];
        assert!(
            body.contains("try {") && body.contains("catch"),
            "serviceWorkerOrNull must guard the navigator.serviceWorker read with try/catch"
        );
        // Outside the accessor, `navigator.serviceWorker` may appear only as
        // the (already try-guarded) register call pinned by the mobile test
        // below — any new access must route through serviceWorkerOrNull().
        assert_eq!(
            SHELL_BRIDGE_JS.matches("navigator.serviceWorker").count(),
            2,
            "raw navigator.serviceWorker reads outside serviceWorkerOrNull() and \
             the try-guarded register call reintroduce the #4945 sandbox crash"
        );
        // The `in`-operator feature check is exactly the pattern that passed in
        // the sandbox and then blew up on read — it must not come back.
        assert!(
            !SHELL_BRIDGE_JS.contains("'serviceWorker' in navigator"),
            "feature-detect by attempting the read (serviceWorkerOrNull), not via `in`"
        );
    }

    /// #5043: a framed app can't read `Notification.permission` (opaque origin),
    /// so the shell reporting a status is its ONLY way to learn a notification
    /// was dropped. Regression pins for the two paths that were silent and were
    /// re-broken during review of the first fix — the rate-limiter drop, and the
    /// async service-worker chain, whose only rejection handler covered
    /// `showNotification` and left a rejected registration lookup (or a
    /// synchronous throw) with no reply at all.
    ///
    /// The exactly-one-status-per-message behavior is verified by driving the
    /// real extracted functions in `shell_bridge_notifications.test.mjs` (cases
    /// 9 and 10, run by the lint-assets CI job). These are source pins for the
    /// two specific silent-return shapes, in the same discipline as the
    /// `SHELL_BRIDGE_JS.contains` guards above, so a refactor that reintroduces
    /// either shape fails here too.
    #[test]
    fn bridge_js_notification_drops_are_never_silent() {
        let start = SHELL_BRIDGE_JS
            .find("notify-show:BEGIN")
            .expect("notify-show:BEGIN marker must bracket showAppNotification");
        let end = SHELL_BRIDGE_JS[start..]
            .find("notify-show:END")
            .expect("notify-show:END marker must bracket showAppNotification");
        let show = &SHELL_BRIDGE_JS[start..start + end];

        // The rate-limiter drop is the most frequent one (a busy room hits the
        // 3s per-tag throttle constantly). `if (...) return;` on one line is the
        // exact shape it had while it was silent.
        assert!(
            !show.contains("if (!notifyLimiter.ok(opts.tag, Date.now())) return;"),
            "the rate-limited drop must post a status, not return silently (#5043)"
        );
        assert!(
            show.contains("notifyLimiter.ok(") && show.contains("notifyStatusToIframe('granted')"),
            "the rate-limited drop must report 'granted' — permission and consent \
             are intact and the shell merely coalesced the message"
        );

        // The service-worker chain needs a terminal .catch: without it a rejected
        // notifyRegistrationReady, a synchronous throw from showNotification, or
        // a non-thenable return all leave the app with no reply.
        let sw_start = show
            .find("notifyRegistrationReady(")
            .expect("the mobile fallback must go through notifyRegistrationReady");
        let sw_chain = &show[sw_start..];
        assert!(
            sw_chain.contains(".catch("),
            "the service-worker delivery chain must end in a .catch so a rejected \
             registration lookup or a throwing showNotification still replies (#5043)"
        );
        // ...and that backstop must not turn one reply into two: every post from
        // the chain goes through the post-at-most-once helper, never through
        // notifyStatusToIframe directly.
        assert!(
            show.contains("var swReplied = false;") && sw_chain.contains("swReply("),
            "the service-worker chain's .catch backstop must be guarded so a throw \
             from the success-path status post can't produce a second reply"
        );
        assert!(
            !sw_chain.contains("notifyStatusToIframe("),
            "the service-worker chain must post via swReply(), which is what bounds \
             it to one reply — a direct notifyStatusToIframe call bypasses that"
        );

        // The constructor path's status post must sit OUTSIDE the try: inside, a
        // throw from it reads as "constructor unsupported" and the worker path
        // displays the SAME notification a second time.
        assert!(
            show.contains("shownByConstructor = true;")
                && show.contains("if (shownByConstructor) {"),
            "the constructor path must record delivery in a flag and report \
             outside the try, so a throwing status post can't double-deliver"
        );
    }

    /// Mobile browsers reject the page-level `new Notification()` constructor, so
    /// the shell must show notifications via a service worker's
    /// `showNotification()`. Pin the wiring by source so a refactor can't
    /// silently drop it and re-break mobile notifications.
    #[test]
    fn bridge_js_registers_notification_service_worker() {
        // The shell registers the same-origin notification service worker.
        assert!(
            SHELL_BRIDGE_JS.contains("NOTIFY_SW_URL = '/freenet-notify-sw.js'")
                && SHELL_BRIDGE_JS.contains("navigator.serviceWorker.register(NOTIFY_SW_URL)"),
            "shell must register the /freenet-notify-sw.js service worker"
        );
        // It falls back to showNotification() — the only path that works on
        // mobile, where `new Notification()` throws.
        assert!(
            SHELL_BRIDGE_JS.contains("reg.showNotification("),
            "shell must show notifications via the service worker on mobile"
        );
        // Desktop is UNCHANGED: the page-level constructor is still used, under
        // the same length cap. (The service worker only engages when it throws.)
        assert!(
            SHELL_BRIDGE_JS.contains("new Notification(title, opts)"),
            "desktop must still use the page-level Notification constructor"
        );
        // Constructor-FIRST ordering: the page-level constructor must appear
        // BEFORE the showNotification fallback. A refactor that inverts them
        // (SW-first) would silently switch desktop to SW-shown notifications and
        // onto the click-forwarding path — this catches it.
        let ctor = SHELL_BRIDGE_JS
            .find("new Notification(title, opts)")
            .expect("constructor call present");
        let sw_show = SHELL_BRIDGE_JS
            .find("reg.showNotification(")
            .expect("showNotification fallback present");
        assert!(
            ctor < sw_show,
            "the page-level constructor must be tried BEFORE the service-worker fallback"
        );
        // Click-routing tag contract: the shell writes the routing tag as
        // `fnTag` in notification data; the worker reads `data.fnTag` (pinned in
        // client_api.rs). A rename on the shell side silently breaks routing.
        assert!(
            SHELL_BRIDGE_JS.contains("fnTag: routeTag"),
            "shell must put the routing tag in notification data as fnTag"
        );
        // When neither the constructor nor the worker can display it, the app is
        // told so it can rely on the in-app unread badge.
        assert!(
            SHELL_BRIDGE_JS.contains("notifyStatusToIframe('undeliverable')"),
            "must report 'undeliverable' when neither the constructor nor the worker can show it"
        );
        // The worker's click (which fires in the worker, not the page) is
        // forwarded to the iframe as the same `notification_click` message.
        assert!(
            SHELL_BRIDGE_JS.contains("__freenet_notify_click__"),
            "the worker's notification click must be forwarded to the iframe"
        );
        // Registration is gated on a secure context, since it fails on a plain
        // http (non-localhost) origin — the desktop constructor covers that.
        assert!(
            SHELL_BRIDGE_JS.contains("window.isSecureContext"),
            "service worker registration must be gated on a secure context"
        );
        // The click-forward listener is a standalone function installed EAGERLY
        // at startup (not only on lazy registration), so a click on a persistent
        // notification that outlived a shell reload is still delivered. Pinned so
        // a refactor can't fold it back into ensureNotifyServiceWorker only.
        assert!(
            SHELL_BRIDGE_JS.contains("function installNotifyClickListener("),
            "the SW click-forward listener must be a standalone, eagerly-installed function"
        );
        // It must be CALLED at BOTH sites: lazily inside ensureNotifyServiceWorker
        // AND eagerly at shell startup. Assert two call sites by count, so
        // removing the eager call — reverting to lazy-only installation and
        // reintroducing the "click lost after reload" bug this fixes — fails
        // this test. (The `function installNotifyClickListener() {` definition
        // is `…()` + ` {`, not `…();`, so it isn't counted here.)
        assert!(
            SHELL_BRIDGE_JS
                .matches("installNotifyClickListener();")
                .count()
                >= 2,
            "installNotifyClickListener() must be called BOTH lazily and eagerly at startup"
        );
    }

    /// Regression for #4849: the notification-proxy flood-cap (the rolling
    /// global window in `makeNotifyRateLimiter`) must be PERSISTED per-contract
    /// so a full page reload can't reset it. Without this, a consented contract
    /// could fire the whole budget, force a reload (a same-contract v1<->v2
    /// `navigate`, which the shell reloads as cross-contract), and start over
    /// with an empty limiter. The behavioral proof is in
    /// shell_bridge_notifications.test.mjs (the reload rehydration case); this
    /// pins the WIRING at the source level so a refactor can't silently drop
    /// the persistence and re-open the reload-reset hole.
    #[test]
    fn bridge_js_notification_flood_cap_persisted_across_reload() {
        // The limiter is constructed WITH the persistence store, not the old
        // no-arg makeNotifyRateLimiter().
        assert!(
            SHELL_BRIDGE_JS.contains("makeNotifyRateLimiter(makeNotifyRateStore())"),
            "rate limiter must be constructed with the persistence store (#4849)"
        );
        // The store is keyed off the version-less contract consent key (so the
        // window survives a v1<->v2 reload) with a `:rate` suffix, and is backed
        // by sessionStorage (per-tab, same-origin, reload-surviving).
        assert!(
            SHELL_BRIDGE_JS.contains("ckey + ':rate'"),
            "rate window must use a contract-scoped storage key (#4849)"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("sessionStorage.getItem(storeKey)")
                && SHELL_BRIDGE_JS.contains("sessionStorage.setItem(storeKey"),
            "rate window must be persisted in sessionStorage (#4849)"
        );
        // The factory actually rehydrates from and saves to the injected store.
        assert!(
            SHELL_BRIDGE_JS.contains("store.load()")
                && SHELL_BRIDGE_JS.contains("store.save(recent)"),
            "limiter must rehydrate from and persist to the injected store (#4849)"
        );
        // The bfcache reset variant is closed by a `pageshow`-persisted resync
        // (the IIFE does not re-run on back-forward-cache restore, so the
        // in-memory window would otherwise stay stale). Pin the wiring so a
        // refactor can't silently drop it.
        assert!(
            SHELL_BRIDGE_JS.contains("pageshow")
                && SHELL_BRIDGE_JS.contains("notifyLimiter.resync()"),
            "flood-cap window must be resynced from the store on bfcache restore (#4849)"
        );
    }

    /// REFUSE-PLAINTEXT-TOKEN, client side (Codex review, #4513): the durable
    /// per-user token is a high-value bearer secret and must never cross a
    /// plaintext wire. Two INDEPENDENT guards enforce this so a refactor of
    /// either can't reopen the leak:
    ///   1. `SHELL_USER_TOKEN_JS` returns undefined on a non-https page BEFORE
    ///      touching localStorage (never loads/mints/transmits the token), and
    ///   2. the bridge WS-open handler gates the `userToken` append on
    ///      `location.protocol === 'https:'`.
    #[test]
    fn user_token_never_transmitted_over_plaintext() {
        // Guard 1: the https check must precede any localStorage access in the
        // minting IIFE, so an http page returns undefined without reading the
        // stored token.
        let https_guard = SHELL_USER_TOKEN_JS
            .find("location.protocol !== 'https:'")
            .expect("user-token snippet must refuse to run on a non-https page");
        // Anchor on the actual localStorage READ (`localStorage.getItem`), not
        // the bare word "localStorage" which also appears in the rationale
        // comment above the guard.
        let first_storage_access = SHELL_USER_TOKEN_JS
            .find("localStorage.getItem")
            .expect("user-token snippet must read from localStorage");
        assert!(
            https_guard < first_storage_access,
            "the https guard must run BEFORE any localStorage access so an http \
             page never even reads a previously-minted token"
        );
        assert!(
            SHELL_USER_TOKEN_JS.contains("return undefined"),
            "the non-https branch must yield an undefined token"
        );

        // Guard 2: the bridge append is gated on https as a second barrier.
        assert!(
            SHELL_BRIDGE_JS.contains("location.protocol === 'https:'"),
            "bridge must gate the userToken append on a secure connection"
        );
        let https_attach_guard = SHELL_BRIDGE_JS
            .find("userToken && location.protocol === 'https:'")
            .expect("bridge must only attach userToken over https");
        let set_user = SHELL_BRIDGE_JS
            .find("u.searchParams.set('userToken', userToken)")
            .expect("bridge must have a userToken append site");
        assert!(
            https_attach_guard < set_user,
            "the https guard must precede the userToken append"
        );
    }

    /// FAIL CLOSED, not shared-Local (Codex review, #4381): a HOSTED browser
    /// with no per-user token must REFUSE to operate, not silently connect onto
    /// the shared Local delegate-secret namespace. The token is absent for two
    /// reasons that BOTH must fail closed — plaintext http (token withheld by
    /// the transmit guards) and https-but-storage/crypto-failure (mint throws,
    /// catch returns undefined). The unified `hostedMode === true && !userToken`
    /// condition covers both, so the test keys off the token-absent condition
    /// rather than re-checking the protocol. The shell must (a) not load the
    /// app, showing a message instead, and (b) refuse all WebSocket opens.
    #[tokio::test]
    async fn hosted_shell_fails_closed_when_no_user_token() {
        // The hosted shell page must pass the hosted flag to the bridge so it
        // CAN fail closed; without the third `true` arg the bridge can't tell
        // it's hosted.
        let token = AuthToken::generate();
        let html = response_body(
            shell_page(&token, "testkey123", ApiVersion::V1, None, None, true).unwrap(),
        )
        .await;
        assert!(
            html.contains(&format!(
                "freenetBridge(\"{}\", __freenet_user_token, true);",
                token.as_str()
            )),
            "hosted shell must pass the hosted flag (true) to the bridge; got: {html}"
        );

        // Unified guard: hosted AND no token (for ANY reason). Keying off
        // `!userToken` covers both the http (token withheld) and the
        // https-but-storage-failure (mint returned undefined) cases with one
        // condition. Requires hostedMode === true so non-hosted (hostedMode
        // undefined) is always inert, and a truthy token (hosted+https+minted)
        // operates normally.
        assert!(
            SHELL_BRIDGE_JS.contains("hostedMode === true && !userToken"),
            "fail-closed must require hosted mode AND an absent token (any cause)"
        );
        // The guard must NOT re-check the protocol — that would miss the
        // https+storage-failure case (token undefined despite https).
        assert!(
            !SHELL_BRIDGE_JS.contains("hostedMode === true && location.protocol"),
            "fail-closed must not key off the protocol (misses https+no-storage)"
        );

        // Effect 1 — the app is not loaded: the iframe is removed and a message
        // is shown instead. Anchor on the removeChild of the iframe and the
        // alert role.
        assert!(
            SHELL_BRIDGE_JS.contains("removeChild(iframe)"),
            "fail-closed must not load the app iframe"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("role', 'alert'") || SHELL_BRIDGE_JS.contains("'alert'"),
            "fail-closed must render a visible alert message"
        );

        // Effect 2 — the WS-open handler refuses while hostedNoToken, BEFORE it
        // would otherwise open a socket on the shared Local namespace. Assert the
        // refusal check precedes the real WebSocket construction.
        let refuse = SHELL_BRIDGE_JS
            .find("if (hostedNoToken)")
            .expect("WS-open handler must refuse while hosted+no-token");
        let open_socket = SHELL_BRIDGE_JS
            .find("new WebSocket(u.toString()")
            .expect("bridge must have a WebSocket open site");
        assert!(
            refuse < open_socket,
            "the hostedNoToken refusal must precede opening the real socket"
        );
    }

    /// Regression test for #4645: the hosted fail-closed page must give the
    /// user an ACTIONABLE recovery path, not a dead end.
    ///
    /// The dominant real-world trigger is opening a Freenet app link as a NEW
    /// TAB/WINDOW from inside the sandboxed app iframe (the browser's "open
    /// link in new tab", a middle-click, a right-click menu, `window.open`, or
    /// a `target=_blank` link). Such a context inherits the iframe sandbox, so
    /// it has an opaque origin (`window.origin === 'null'`), so `localStorage`
    /// throws and the per-user token can't be read — and the shell fails
    /// closed. The pre-#4645 page only said "reconnect using https / enable
    /// storage", which is useless for that case: the tab already IS https with
    /// storage; the opaque origin is what blocks it. The page must instead
    /// detect the opaque-origin case and tell the user to re-open the address
    /// in a normal tab, surfacing the URL for one-click copy.
    #[test]
    fn fail_closed_page_gives_actionable_recovery_4645() {
        // Detects the opaque-origin (sandboxed new-tab) case. The tell-tale is
        // `window.origin` serializing to the string "null" for an opaque
        // origin (confirmed empirically against try.freenet.org).
        assert!(
            SHELL_BRIDGE_JS.contains("window.origin === 'null'"),
            "fail-closed page must detect the opaque-origin (sandboxed new-tab) \
             case so it can give the right recovery guidance (#4645)"
        );
        // The "open in a normal tab" recovery only helps on a SECURE connection:
        // over http even a fresh tab can't mint a token (SHELL_USER_TOKEN_JS
        // refuses), so the https guidance must win when a page is BOTH sandboxed
        // and plaintext. Pin that the reopen affordance is gated on
        // `opaqueOrigin && !plaintext` rather than opaqueOrigin alone (Codex P3).
        assert!(
            SHELL_BRIDGE_JS.contains("opaqueOrigin && !plaintext"),
            "the re-open recovery must be gated on a secure connection, so an \
             http+sandboxed page is told to use https rather than to re-open a \
             URL that still can't mint a token"
        );
        // For that case it surfaces the current URL so the user can re-open it
        // in a normal top-level tab (where a real origin lets the token mint).
        assert!(
            SHELL_BRIDGE_JS.contains("field.value = location.href"),
            "fail-closed page must surface the page URL for the user to re-open"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("Copy address"),
            "fail-closed page must offer a one-click copy of the address"
        );
        // The recovery copy must be explicit that THIS tab is the one stuck and
        // that reloading / retyping the URL here will keep failing — the exact
        // confusion a user reported (the address bar shows the clean URL, so a
        // reload looks like it should work but stays sandboxed). Steer them to a
        // genuinely new top-level tab.
        assert!(
            SHELL_BRIDGE_JS.contains("brand-new"),
            "recovery copy must tell the user to open a brand-new tab (a reload \
             of this sandbox-inherited tab keeps failing) (#4645)"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("Reloading or editing the address in this tab will"),
            "recovery copy must warn that reloading/editing the address in this \
             same tab will not work (#4645)"
        );
        // The three distinct causes (opaque-origin restricted tab, plain http,
        // storage disabled) get distinct headings so the guidance actually
        // matches the situation rather than blaming https/storage for all.
        assert!(
            SHELL_BRIDGE_JS.contains("Open this app in a normal tab")
                && SHELL_BRIDGE_JS.contains("Secure connection required")
                && SHELL_BRIDGE_JS.contains("Browser storage required"),
            "fail-closed page must tailor its heading to each of the three causes"
        );
        // Anti-footgun: the fail-closed block must NOT try to re-open the app
        // via `window.open` — a popup opened from this already-sandboxed context
        // inherits the sandbox and hits the exact same dead end. Recovery is the
        // user opening a fresh top-level tab themselves. (The bridge does call
        // window.open legitimately in the open_url handler far below, so scope
        // the check to the fail-closed rendering block.)
        let block_start = SHELL_BRIDGE_JS
            .find("if (hostedNoToken) {")
            .expect("fail-closed block present");
        // Anchor the block end on CODE from the normal (non-fail-closed) load
        // branch rather than a comment, so a future comment reword can't
        // silently move the boundary. `iframe.getAttribute('data-src')` is the
        // first statement of the else branch and never appears in the
        // fail-closed block.
        let block_end = SHELL_BRIDGE_JS[block_start..]
            .find("iframe.getAttribute('data-src')")
            .expect("fail-closed block is followed by the normal iframe-load branch")
            + block_start;
        let fail_closed_block = &SHELL_BRIDGE_JS[block_start..block_end];
        assert!(
            !fail_closed_block.contains("window.open("),
            "fail-closed recovery must not call window.open (a popup from this \
             sandboxed context inherits the sandbox and re-hits the dead end)"
        );
    }

    /// Regression test for #4645 (second half): the hosted Account popover must
    /// offer a "New ID" control so a user can start over with a fresh identity
    /// from the UI, instead of hand-deleting the token from browser devtools —
    /// the exact friction the try.freenet.org feedback reported. Minting is
    /// delegated to SHELL_USER_TOKEN_JS: clearing the stored key is enough
    /// because the next load mints a new random token when the key is absent.
    #[test]
    fn hosted_bar_offers_new_id_control_4645() {
        // The button exists in the Account popover.
        assert!(
            HOSTED_BAR_HTML.contains("id=\"fnnewid\""),
            "hosted bar must expose a New ID control (#4645)"
        );
        // The handler is wired to that button.
        let handler = HOSTED_BAR_JS
            .find("getElementById('fnnewid')")
            .expect("New ID button must have a click handler");
        // It clears the SAME storage key SHELL_USER_TOKEN_JS mints under, so the
        // reload re-mints a fresh token. Pin the exact key on BOTH sides: a
        // rename on either would silently turn "New ID" into a no-op (clears a
        // key nobody reads) or a broken reset (clears the wrong key).
        assert!(
            HOSTED_BAR_JS.contains("removeItem('__freenet_user_token__')"),
            "New ID must clear the stored per-user token"
        );
        assert!(
            SHELL_USER_TOKEN_JS.contains("__freenet_user_token__"),
            "New ID clears the key SHELL_USER_TOKEN_JS mints under; keep in sync"
        );
        // Destructive action: confirm BEFORE clearing, so a cancelled prompt
        // leaves the current identity intact.
        let confirm = HOSTED_BAR_JS[handler..]
            .find("window.confirm(")
            .map(|o| o + handler)
            .expect("New ID must confirm before discarding the current identity");
        let clear = HOSTED_BAR_JS[handler..]
            .find("removeItem('__freenet_user_token__')")
            .map(|o| o + handler)
            .expect("New ID must clear the token");
        assert!(
            confirm < clear,
            "the confirm prompt must run before the token is cleared, so \
             cancelling keeps the current identity"
        );
        // The reload (which re-mints) comes after clearing.
        let reload = HOSTED_BAR_JS[clear..]
            .find("location.reload()")
            .map(|o| o + clear)
            .expect("New ID must reload so a fresh token mints");
        assert!(clear < reload, "must clear the token before reloading");
    }

    /// A hosted visitor who has no peer must be told how to get one. Before
    /// this, the bar never said what Freenet is or how to install it, and the
    /// popover offered "Move to my peer" and a loopback import link with no
    /// install pointer, so a try.freenet.org visitor (typically arriving cold
    /// from a shared link) had no way forward.
    #[test]
    fn hosted_bar_points_visitors_without_a_peer_at_the_installer() {
        const QUICKSTART: &str = "href=\"https://freenet.org/quickstart/\"";
        let section = HOSTED_BAR_HTML
            .find("<h4>Your own peer</h4>")
            .expect("hosted bar must have a 'Your own peer' section");
        let migrate = HOSTED_BAR_HTML
            .find("id=\"fnmigrate\"")
            .expect("Move-to-my-peer button present");
        let reveal = HOSTED_BAR_HTML
            .find("id=\"fnmigrateout\"")
            .expect("migration hint block present");
        let open = HOSTED_BAR_HTML
            .find("id=\"fnmigrateopen\"")
            .expect("primary open control present");
        let acct = HOSTED_BAR_HTML
            .find("id=\"fnacct\"")
            .expect("Account control present");

        // (0) The always-visible bar itself, before the Account popover: the
        // brand links to what Freenet is, and an install pointer is one click
        // away without opening any menu.
        let bar = &HOSTED_BAR_HTML[..acct];
        assert!(
            bar.contains("href=\"https://freenet.org/\""),
            "the bar's Freenet brand must link to what Freenet is"
        );
        assert!(
            bar.contains(QUICKSTART),
            "the always-visible bar must carry an install link"
        );

        // (a) Visible BEFORE the user clicks "Move to my peer": in the section
        // intro, not only in the block revealed afterwards.
        let intro = &HOSTED_BAR_HTML[section..migrate];
        assert!(
            intro.contains(QUICKSTART),
            "the 'Your own peer' intro must link to the install quickstart"
        );
        // (b) Also in the post-click hint, which is where a visitor lands after
        // the peer tab failed to connect.
        let hint = &HOSTED_BAR_HTML[reveal..open];
        assert!(
            hint.contains(QUICKSTART),
            "the post-click migration hint must link to the install quickstart"
        );
        // (c) Each install link (and the brand link) opens in a new tab (leaving the hosted session
        // in place) with the opener severed.
        let mut links: Vec<_> = HOSTED_BAR_HTML.match_indices(QUICKSTART).collect();
        assert_eq!(
            links.len(),
            3,
            "expected the bar link plus the two popover links"
        );
        links.extend(HOSTED_BAR_HTML.match_indices("href=\"https://freenet.org/\""));
        for (i, _) in links {
            let tag_start = HOSTED_BAR_HTML[..i].rfind("<a").expect("inside an anchor");
            let tag_end = i + HOSTED_BAR_HTML[i..].find('>').expect("anchor closes");
            let tag = &HOSTED_BAR_HTML[tag_start..tag_end];
            assert!(
                tag.contains("target=\"_blank\"") && tag.contains("rel=\"noopener\""),
                "install link must open a new tab with rel=noopener: {tag}"
            );
        }
    }

    /// The hosted "Move to my peer" migration (#4592) must default to a
    /// ONE-CLICK open against the user's local peer, keeping copy-the-URL only
    /// as a SECONDARY fallback. Before this, the only affordance was a link the
    /// user had to hand-copy and paste into another browser — friction for the
    /// exact action we want them to take. This pins the whole primary/secondary
    /// contract so a refactor can't silently regress it back to copy-only.
    #[test]
    fn hosted_bar_migration_defaults_to_one_click_open_4592() {
        // (a) A PRIMARY "open on my peer" control that opens the peer import
        // page in a new browsing context (so the hosted tab is left intact).
        assert!(
            HOSTED_BAR_HTML.contains("id=\"fnmigrateopen\""),
            "hosted bar must expose a primary 'open on my peer' control (#4592)"
        );
        let open_idx = HOSTED_BAR_HTML
            .find("id=\"fnmigrateopen\"")
            .expect("primary open control present");
        // The control is an anchor with target=_blank in the SAME element, so a
        // plain click (or cmd/middle-click into another profile) opens the peer
        // import page directly — the "direct link" the friction complaint asked
        // for. Assert the target belongs to this control (nearby), not anywhere.
        // Search FROM the control, not from the start of the document: other
        // anchors (the "Install Freenet" pointer) legitimately carry
        // target=_blank earlier in the popover.
        let target_idx = HOSTED_BAR_HTML[open_idx..]
            .find("target=\"_blank\"")
            .map(|o| o + open_idx)
            .expect("the primary open control must target a new browsing context");
        assert!(
            target_idx > open_idx && target_idx - open_idx < 120,
            "target=_blank must be on the primary open control's own element"
        );

        // (b) The mint handler performs the one-click open: it opens a tab and
        // navigates it to the freshly minted LOCAL peer import link, instead of
        // only revealing a box to copy. Both the open and the loopback import
        // path must be present in the migrate handler.
        let mint = HOSTED_BAR_JS
            .find("getElementById('fnmigrate')")
            .expect("Move-to-my-peer button must have a click handler");
        assert!(
            HOSTED_BAR_JS[mint..].contains("window.open("),
            "the migration default must open the peer import page directly \
             (one-click), not merely surface a link to copy"
        );
        // Reverse-tabnabbing hardening: the freshly-opened tab must have its
        // window.opener severed so the destination peer page can't navigate the
        // hosted tab back to a spoofed origin. Set synchronously while the tab is
        // still about:blank; it survives the later peerWin.location navigation.
        assert!(
            HOSTED_BAR_JS[mint..].contains("peerWin.opener = null"),
            "the one-click open must sever window.opener to prevent \
             reverse tabnabbing"
        );
        assert!(
            HOSTED_BAR_JS.contains("/hosted/import?source="),
            "the one-click open must target the local peer's import page"
        );
        // The handler sets the primary control's href too, so the fallback link
        // (used when the pop-up is blocked) points at the same minted link.
        assert!(
            HOSTED_BAR_JS.contains("migrateOpen.href = link"),
            "the primary open control's href must be set to the minted link"
        );

        // (c) Copy-the-URL remains available as the SECONDARY option (kept for a
        // peer on a different computer/browser/profile) — never removed.
        assert!(
            HOSTED_BAR_HTML.contains("id=\"fnmigratecopy\"")
                && HOSTED_BAR_HTML.contains("id=\"fnmigratelink\""),
            "copy-the-URL must remain available as a secondary fallback"
        );
        assert!(
            HOSTED_BAR_JS.contains("getElementById('fnmigratecopy')"),
            "the secondary copy-link control must stay wired to clipboard copy"
        );
    }

    /// Non-hosted mode must NEVER reach the fail-closed path: the bridge is
    /// called with one argument, so `hostedMode` is undefined and the whole
    /// hostedNoToken branch is inert — the app loads and connects over http
    /// exactly as before #4381. (Single-user nodes commonly run over http.)
    #[tokio::test]
    async fn non_hosted_shell_never_fails_closed() {
        let token = AuthToken::generate();
        let html = response_body(
            shell_page(&token, "testkey123", ApiVersion::V1, None, None, false).unwrap(),
        )
        .await;
        // The 1-arg call leaves hostedMode undefined; `=== true` is then false.
        assert!(
            html.contains(&format!("freenetBridge(\"{}\");", token.as_str())),
            "non-hosted shell must use the 1-arg freenetBridge call; got: {html}"
        );
        // Checked on the bridge call itself: the bridge source is inlined in
        // the same page and has its own `, true);` calls.
        assert_eq!(
            html.matches("freenetBridge(").count(),
            html.matches(&format!("freenetBridge(\"{}\");", token.as_str()))
                .count()
                + html.matches("function freenetBridge(").count(),
            "non-hosted shell must not pass the hosted-mode flag to the bridge \
             (every `freenetBridge(` in the page, comments in the inlined bridge \
             source included, must be the 1-arg call or the declaration)"
        );
    }

    /// Isolation-boundary regression (Codex review, #4513): the sandboxed app
    /// must never be able to choose its own per-user (or auth) identity by
    /// putting a `userToken` / `authToken` on the WebSocket URL it asks the
    /// shell to open. The bridge must STRIP any caller-supplied credentials
    /// before injecting its own, and the strip must run BEFORE the conditional
    /// `set('userToken', ...)` — otherwise a caller token survives whenever the
    /// shell's minted token is undefined (localStorage disabled / private mode),
    /// letting the app pick its own secret namespace.
    #[test]
    fn bridge_js_strips_caller_supplied_user_token_before_injecting() {
        let delete_user = SHELL_BRIDGE_JS
            .find("u.searchParams.delete('userToken')")
            .expect("bridge must delete any caller-supplied userToken");
        let delete_auth = SHELL_BRIDGE_JS
            .find("u.searchParams.delete('authToken')")
            .expect("bridge must delete any caller-supplied authToken (defense-in-depth)");
        let set_auth = SHELL_BRIDGE_JS
            .find("u.searchParams.set('authToken', authToken)")
            .expect("bridge must inject the shell's authToken");
        // Anchor on the userToken append itself rather than the full
        // conditional, whose guard expression is allowed to evolve (it now also
        // carries the https barrier — see user_token_never_transmitted_over_plaintext).
        let conditional_set_user = SHELL_BRIDGE_JS
            .find("u.searchParams.set('userToken', userToken)")
            .expect("bridge must conditionally inject the shell's minted userToken");

        // The deletes must precede BOTH injection points, so a caller value can
        // never survive — including the undefined-token path where the
        // conditional set is skipped entirely.
        assert!(
            delete_user < conditional_set_user,
            "delete('userToken') must run before the conditional set so a caller \
             token cannot survive when the shell's token is undefined"
        );
        assert!(
            delete_user < set_auth && delete_auth < set_auth,
            "credential deletes must run before the authToken injection"
        );
    }

    #[test]
    fn bridge_js_contains_origin_check() {
        assert!(
            SHELL_BRIDGE_JS.contains("LOCAL_API_ORIGIN"),
            "bridge JS must validate WebSocket origin"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("u.protocol !== 'ws:'"),
            "bridge JS must explicitly check WebSocket protocol"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("MAX_CONNECTIONS"),
            "bridge JS must limit concurrent connections"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("connections.delete(msg.id)"),
            "bridge JS must clean up connections"
        );
        // Shell message handler must validate types and restrict favicon schemes
        assert!(
            SHELL_BRIDGE_JS.contains("typeof msg.title === 'string'"),
            "bridge JS must type-check title before setting"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("typeof msg.href === 'string'"),
            "bridge JS must type-check favicon href before setting"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("scheme !== 'https' && scheme !== 'data'"),
            "bridge JS must restrict favicon href to https/data schemes"
        );
        // Hash forwarding: iframe→shell must validate # prefix and truncate
        assert!(
            SHELL_BRIDGE_JS.contains("msg.type === 'hash'"),
            "bridge JS must handle hash shell messages"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("h.charAt(0) === '#'"),
            "bridge JS must require # prefix on hash values"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("location.hash.slice(0, 8192)"),
            "bridge JS must truncate hash to 8192 chars"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("history.replaceState"),
            "bridge JS must use replaceState for hash updates to avoid polluting browser history"
        );
        // Initial hash: built into iframe src from data-src for deep linking
        assert!(
            SHELL_BRIDGE_JS.contains("iframe.getAttribute('data-src')"),
            "bridge JS must read base URL from data-src attribute"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("navigateFrame(iframeSrc);"),
            "bridge JS must load the iframe from data-src (single load, no race)"
        );
        assert!(
            !SHELL_BRIDGE_JS.contains("iframe.addEventListener('load'"),
            "bridge JS must NOT use load event (race with WASM init; hash is in iframe URL via data-src)"
        );
        assert!(
            !SHELL_BRIDGE_JS.contains("slice(0, 1024)"),
            "hash limit must be 8192, not 1024"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("popstate"),
            "bridge JS must forward hash on browser back/forward"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("hashchange"),
            "bridge JS must forward hash on manual URL fragment edits"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("if (location.hash)"),
            "bridge JS must not forward empty hash to iframe"
        );
        // Clipboard proxy: shell writes to clipboard on behalf of sandboxed iframe
        assert!(
            SHELL_BRIDGE_JS.contains("msg.type === 'clipboard'"),
            "bridge JS must handle clipboard shell messages"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("navigator.clipboard.writeText"),
            "bridge JS must proxy clipboard writes through the shell"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("msg.text.slice(0, 2048)"),
            "bridge JS must truncate clipboard text to 2048 chars"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("lastClipboard"),
            "bridge JS must rate-limit clipboard writes"
        );
        assert!(
            !SHELL_BRIDGE_JS.contains("clipboard.readText")
                && !SHELL_BRIDGE_JS.contains("clipboard.read("),
            "bridge JS must be clipboard write-only — no read access"
        );
    }

    #[test]
    fn shim_js_validates_message_source() {
        assert!(
            WEBSOCKET_SHIM_JS.contains("event.source !== window.parent"),
            "shim JS must validate message source"
        );
    }

    // Regression guard for the OOPIF zero-copy send() fix. wasm-bindgen hands
    // send() a Uint8Array, which is NOT `instanceof ArrayBuffer`; the pre-fix
    // code therefore left the postMessage transfer list empty and every
    // outbound WS frame was structured-clone COPIED across the process
    // boundary (a ~2.7 s main-thread CPU burst on tab-focus flush). The fix
    // transfers the backing buffer for ArrayBuffer *views* too, copying exactly
    // the view window off `data.buffer` first (works for TypedArrays AND a
    // DataView, which has no `.slice()`) so it never detaches WASM linear
    // memory. The behavioural coverage is in
    // tests/playwright/tests/websocket-shim.spec.ts (a real browser asserting
    // the actual transfer list); this content guard runs in the default CI job
    // and fails fast if the JS is reverted.
    #[test]
    fn shim_js_transfers_array_buffer_views_zero_copy() {
        // The old, buggy one-liner must be gone.
        assert!(
            !WEBSOCKET_SHIM_JS.contains("data instanceof ArrayBuffer ? [data] : []"),
            "shim send() must not use the copy-everything transfer check (OOPIF copy regression)"
        );
        // Views (Uint8Array / DataView) must be recognised and their buffer
        // transferred.
        assert!(
            WEBSOCKET_SHIM_JS.contains("ArrayBuffer.isView(data)"),
            "shim send() must transfer ArrayBuffer views zero-copy"
        );
        // The view window must be copied off data.buffer (NOT data.slice(),
        // which a DataView lacks) before transfer, so WASM linear memory is
        // never detached.
        assert!(
            WEBSOCKET_SHIM_JS.contains("data.buffer.slice("),
            "shim send() must copy the view window off data.buffer (handles DataView too)"
        );
        assert!(
            !WEBSOCKET_SHIM_JS.contains("data.slice()"),
            "shim send() must not call data.slice() (a DataView has no .slice())"
        );
        assert!(
            WEBSOCKET_SHIM_JS.contains("transfer = [buf]"),
            "shim send() must transfer the freshly copied buffer, not the shared/WASM one"
        );
    }

    #[test]
    fn get_path_v1() {
        let req_path = "/v1/contract/HjpgVdSziPUmxFoBgTdMkQ8xiwhXdv1qn5ouQvSaApzD/state.html";
        let base_dir = PathBuf::from(
            "/tmp/freenet/webapp_cache/HjpgVdSziPUmxFoBgTdMkQ8xiwhXdv1qn5ouQvSaApzD/",
        );
        let parsed = relative_asset_path(req_path).unwrap();
        let result = base_dir.join(parsed);
        assert_eq!(
            PathBuf::from(
                "/tmp/freenet/webapp_cache/HjpgVdSziPUmxFoBgTdMkQ8xiwhXdv1qn5ouQvSaApzD/state.html"
            ),
            result
        );
    }

    #[test]
    fn get_path_v2() {
        let req_path = "/v2/contract/HjpgVdSziPUmxFoBgTdMkQ8xiwhXdv1qn5ouQvSaApzD/state.html";
        let base_dir = PathBuf::from(
            "/tmp/freenet/webapp_cache/HjpgVdSziPUmxFoBgTdMkQ8xiwhXdv1qn5ouQvSaApzD/",
        );
        let parsed = relative_asset_path(req_path).unwrap();
        let result = base_dir.join(parsed);
        assert_eq!(
            PathBuf::from(
                "/tmp/freenet/webapp_cache/HjpgVdSziPUmxFoBgTdMkQ8xiwhXdv1qn5ouQvSaApzD/state.html"
            ),
            result
        );
    }

    #[test]
    fn get_path_v2_web() {
        let req_path =
            "/v2/contract/web/HjpgVdSziPUmxFoBgTdMkQ8xiwhXdv1qn5ouQvSaApzD/assets/app.js";
        let parsed = relative_asset_path(req_path).unwrap();
        assert_eq!(parsed, "assets/app.js");
    }

    /// A filename with a space must extract cleanly — the old `Uri`-based
    /// extractor rejected it (SUB0PT1MAL/cirro CORS report, 2026-07-29).
    #[test]
    fn relative_asset_path_preserves_space_in_filename() {
        let req_path = "/v1/contract/web/HjpgVdSziPUmxFoBgTdMkQ8xiwhXdv1qn5ouQvSaApzD/my image.png";
        let parsed = relative_asset_path(req_path).unwrap();
        assert_eq!(parsed, "my image.png");
    }

    #[test]
    fn relative_asset_path_rejects_unknown_version() {
        let req_path = "/v3/contract/web/somekey/assets/app.js";
        let result = relative_asset_path(req_path);
        assert!(result.is_err(), "expected error for /v3/ prefix");
    }

    #[test]
    fn bridge_js_contains_navigate_handler() {
        // The shell bridge must handle 'navigate' messages for multi-page
        // website navigation within the sandboxed iframe (issue #3833).
        assert!(
            SHELL_BRIDGE_JS.contains("msg.type === 'navigate'"),
            "bridge JS must handle navigate shell messages"
        );
        // Navigate handler must validate that target paths live inside the
        // contract namespace. The shape check is the security boundary —
        // it rejects /v1/node/..., /v1/delegate/..., and other gateway
        // endpoints as navigation targets.
        assert!(
            SHELL_BRIDGE_JS.contains("CONTRACT_PREFIX_RE"),
            "navigate handler must reference the contract-shape regex"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("cleanPath.match(CONTRACT_PREFIX_RE)"),
            "navigate handler must enforce contract-shape check on target path"
        );
        // Same-contract branch: must update iframe.src in place, not do a
        // top-level navigation (preserves auth token and client state).
        assert!(
            SHELL_BRIDGE_JS.contains("newContractPrefix === contractPrefix"),
            "same-contract branch must compare prefixes"
        );
        // The frame path is built by `sameContractFramePath` (which also drops
        // the `_freload` recovery stamp); `bridge_js_calls_the_freload_hygiene_helpers`
        // pins that the handler calls it.
        assert!(
            SHELL_BRIDGE_JS.contains("u.searchParams.set('__sandbox', '1')")
                && SHELL_BRIDGE_JS.contains("var newIframePath = sameContractFramePath("),
            "same-contract branch must add __sandbox=1 to navigated URL"
        );
        // Cross-contract branch: must do a top-level window.location.assign
        // so the gateway's contract_home regenerates a fresh shell + auth
        // token. Reusing the iframe with a different contract would leak
        // the old auth token and misattribute server-side requests
        // (Codex review P1).
        assert!(
            SHELL_BRIDGE_JS.contains("window.location.assign"),
            "cross-contract branch must use top-level navigation so the gateway \
             regenerates a fresh shell + auth token for the new contract"
        );
        // Cross-contract branch must preserve the query string so any
        // app-level routing arguments on the link survive the hop. Dropping
        // `resolved.search` previously stripped query parameters that the
        // destination webapp depended on.
        // The hop goes through `crossContractTarget` (custom domains send it
        // to the public origin); outside clean-URL mode that helper returns
        // exactly `path + search + hash`, so both halves are pinned.
        let flat: String = SHELL_BRIDGE_JS.split_whitespace().collect();
        assert!(
            flat.contains(
                "window.location.assign(crossContractTarget(cleanPath,resolved.search,cappedHash,"
            ),
            "cross-contract branch must preserve the query string via resolved.search"
        );
        assert!(
            flat.contains(
                "varrel=path+search+hash;returncleanUrls&&publicOrigin?publicOrigin+rel:rel;"
            ),
            "crossContractTarget must keep path + query + hash in both modes"
        );
        // Navigate handler must validate same-origin
        assert!(
            SHELL_BRIDGE_JS.contains("resolved.origin !== location.origin"),
            "navigate handler must reject cross-origin navigation"
        );
        // Sandbox attributes themselves must not be widened — the fix is
        // scoped to the shell-side postMessage handler only.
        assert!(
            !SHELL_BRIDGE_JS.contains("allow-top-navigation"),
            "sandbox attributes must not be widened as part of the cross-contract nav fix"
        );
    }

    /// Decision returned by `navigate_shell_check` mirroring the JS handler.
    #[derive(Debug, PartialEq, Eq)]
    enum NavDecision {
        /// Same-contract hop: update iframe.src in place (keeps the shell).
        SameContract { new_prefix: String },
        /// Cross-contract hop: top-level window.location.assign reloads the
        /// shell with a fresh auth token via contract_home.
        CrossContract { new_prefix: String },
        /// Rejected — reason is only for test diagnostics.
        Reject(&'static str),
    }

    /// Pure-Rust mirror of the JS `navigate` postMessage handler's decision
    /// logic. Uses the `url` crate so WHATWG normalization (`..`, percent
    /// encoding, relative hrefs, protocol-relative URLs) matches what a
    /// browser would do inside `new URL(href, iframe.src)`.
    ///
    /// Returns the decision: accept as same-contract / accept as
    /// cross-contract / reject. Kept in sync with SHELL_BRIDGE_JS — any
    /// change to the JS regex or origin check must update both.
    fn navigate_shell_check(iframe_src: &str, current_prefix: &str, href: &str) -> NavDecision {
        use url::Url;

        if href.len() > 4096 {
            return NavDecision::Reject("href > 4096 bytes");
        }
        let base = match Url::parse(iframe_src) {
            Ok(u) => u,
            Err(_) => return NavDecision::Reject("iframe_src unparseable"),
        };
        let resolved = match base.join(href) {
            Ok(u) => u,
            Err(_) => return NavDecision::Reject("href unparseable"),
        };
        if resolved.origin() != base.origin() {
            return NavDecision::Reject("cross-origin");
        }
        let clean_path = resolved.path();
        let re = regex::Regex::new(r"^(/v[12]/contract/web/[^/]+/)").unwrap();
        let caps = match re.captures(clean_path) {
            Some(c) => c,
            None => return NavDecision::Reject("shape check failed"),
        };
        let new_prefix = caps.get(1).unwrap().as_str().to_string();
        if new_prefix == current_prefix {
            NavDecision::SameContract { new_prefix }
        } else {
            NavDecision::CrossContract { new_prefix }
        }
    }

    const IFRAME_SRC: &str = "http://127.0.0.1:50509/v1/contract/web/AAAA/?__sandbox=1";
    const CURRENT: &str = "/v1/contract/web/AAAA/";

    #[test]
    fn navigate_same_contract_subpage() {
        // Subpage inside the currently-loaded contract → same-contract hop.
        // The shell must NOT do a top-level navigation; it updates iframe.src
        // in place.
        let d = navigate_shell_check(
            IFRAME_SRC,
            CURRENT,
            "http://127.0.0.1:50509/v1/contract/web/AAAA/page2",
        );
        assert_eq!(
            d,
            NavDecision::SameContract {
                new_prefix: "/v1/contract/web/AAAA/".to_string()
            }
        );
    }

    #[test]
    fn navigate_cross_contract_hop() {
        // PRIMARY REGRESSION TEST for the Delta cross-contract-link report.
        // A link to a different contract must be ACCEPTED as a cross-contract
        // hop, which the shell handles via window.location.assign so the
        // gateway can regenerate a fresh auth token via contract_home.
        let d = navigate_shell_check(
            IFRAME_SRC,
            CURRENT,
            "http://127.0.0.1:50509/v1/contract/web/BBBB/welcome",
        );
        assert_eq!(
            d,
            NavDecision::CrossContract {
                new_prefix: "/v1/contract/web/BBBB/".to_string()
            }
        );
    }

    #[test]
    fn navigate_cross_contract_v2_api() {
        assert!(matches!(
            navigate_shell_check(
                IFRAME_SRC,
                CURRENT,
                "http://127.0.0.1:50509/v2/contract/web/CCCC/app"
            ),
            NavDecision::CrossContract { .. }
        ));
    }

    #[test]
    fn navigate_relative_same_contract() {
        // Relative href (most common real-world case for client-side
        // routing): `page2` resolves against iframe src → same-contract.
        assert!(matches!(
            navigate_shell_check(IFRAME_SRC, CURRENT, "page2"),
            NavDecision::SameContract { .. }
        ));
    }

    #[test]
    fn navigate_rejects_gateway_internal_path() {
        // The shape check is the security boundary. Navigation must not
        // become a ladder into non-contract gateway endpoints, including
        // via paths whose literal string matches contract shape but whose
        // WHATWG-normalized form escapes the namespace.
        for evil in [
            "http://127.0.0.1:50509/v1/node/status",
            "http://127.0.0.1:50509/v1/delegate/foo",
            "http://127.0.0.1:50509/api/secret",
            "http://127.0.0.1:50509/",
            "http://127.0.0.1:50509/v1/contract/AAAA/",
            "http://127.0.0.1:50509/v3/contract/web/AAAA/",
        ] {
            assert!(
                matches!(
                    navigate_shell_check(IFRAME_SRC, CURRENT, evil),
                    NavDecision::Reject(_)
                ),
                "non-contract path must be rejected: {evil}"
            );
        }
    }

    #[test]
    fn navigate_rejects_path_traversal() {
        // Path-traversal via `..` would break out of the contract namespace
        // post-normalization. `url::Url` resolves `..` the same way
        // browsers do via `new URL()`.
        for evil in [
            "http://127.0.0.1:50509/v1/contract/web/AAAA/../../node/status",
            "http://127.0.0.1:50509/v1/contract/web/AAAA/../../v1/node/status",
            // Relative variant resolved against IFRAME_SRC.
            "../../node/status",
        ] {
            let d = navigate_shell_check(IFRAME_SRC, CURRENT, evil);
            assert!(
                matches!(d, NavDecision::Reject(_)),
                "traversal must be rejected post-normalization: {evil} -> {d:?}"
            );
        }
    }

    #[test]
    fn navigate_rejects_cross_origin() {
        for evil in [
            "http://evil.example.com/v1/contract/web/AAAA/",
            "https://127.0.0.1:50509/v1/contract/web/AAAA/",
            // Protocol-relative resolves against IFRAME_SRC's scheme but
            // different host → cross-origin.
            "//evil.example.com/v1/contract/web/AAAA/",
        ] {
            assert!(
                matches!(
                    navigate_shell_check(IFRAME_SRC, CURRENT, evil),
                    NavDecision::Reject("cross-origin")
                ),
                "cross-origin must be rejected: {evil}"
            );
        }
    }

    #[test]
    fn navigate_rejects_non_http_schemes() {
        for evil in [
            "javascript:alert(1)",
            "data:text/html,<script>",
            "file:///etc/passwd",
        ] {
            let d = navigate_shell_check(IFRAME_SRC, CURRENT, evil);
            assert!(
                matches!(d, NavDecision::Reject(_)),
                "non-http scheme must be rejected: {evil} -> {d:?}"
            );
        }
    }

    #[test]
    fn navigate_rejects_oversized_href() {
        let huge = format!(
            "http://127.0.0.1:50509/v1/contract/web/AAAA/{}",
            "a".repeat(5000)
        );
        assert!(matches!(
            navigate_shell_check(IFRAME_SRC, CURRENT, &huge),
            NavDecision::Reject("href > 4096 bytes")
        ));
    }

    #[test]
    fn navigate_rejects_empty_contract_key_segment() {
        // `//foo` would leave the key segment empty; regex `[^/]+` rejects.
        assert!(matches!(
            navigate_shell_check(
                IFRAME_SRC,
                CURRENT,
                "http://127.0.0.1:50509/v1/contract/web//foo"
            ),
            NavDecision::Reject(_)
        ));
    }

    #[test]
    fn navigate_rejects_missing_trailing_slash() {
        // `/v1/contract/web/AAAA` without a trailing slash doesn't match the
        // shape regex. Pin this so a future regex tweak can't silently
        // loosen it.
        assert!(matches!(
            navigate_shell_check(
                IFRAME_SRC,
                CURRENT,
                "http://127.0.0.1:50509/v1/contract/web/AAAA"
            ),
            NavDecision::Reject(_)
        ));
    }

    #[test]
    fn navigation_interceptor_js_intercepts_clicks() {
        // The navigation interceptor must catch <a> clicks and route them
        // through postMessage for multi-page navigation (issue #3833).
        assert!(
            NAVIGATION_INTERCEPTOR_JS.contains("document.addEventListener('click'"),
            "interceptor must listen for click events"
        );
        assert!(
            NAVIGATION_INTERCEPTOR_JS.contains("type: 'navigate'"),
            "interceptor must send navigate messages to shell"
        );
        assert!(
            NAVIGATION_INTERCEPTOR_JS.contains("__freenet_shell__: true"),
            "interceptor must use __freenet_shell__ namespace"
        );
        assert!(
            NAVIGATION_INTERCEPTOR_JS.contains("e.preventDefault()"),
            "interceptor must prevent default link behavior"
        );
        // New-window activations are NOT routed through the shell: they open
        // natively so the browser sees a real user gesture (see
        // `navigation_interceptor_leaves_new_window_activations_native`).
        assert!(
            !NAVIGATION_INTERCEPTOR_JS.contains("type: 'open_url'"),
            "interceptor must not post open_url: the shell would then call \
             window.open from a `message` handler, which Firefox's popup \
             blocker refuses (#5087 follow-up)"
        );
        // An explicit non-_self target must be recognized and left alone.
        assert!(
            NAVIGATION_INTERCEPTOR_JS.contains("target.target"),
            "interceptor must respect target attribute"
        );
        // Must walk up DOM to handle clicks on child elements of <a>
        assert!(
            NAVIGATION_INTERCEPTOR_JS.contains("target.parentElement"),
            "interceptor must walk up DOM to find <a> ancestor"
        );
    }

    /// Regression test for freenet/river#208, under the escaped-popup design.
    ///
    /// A cross-origin link with NO new-window target would, left alone,
    /// navigate the app frame itself to a foreign origin — which the shell's
    /// `frame-src 'self'` refuses, so the click silently does nothing. It must
    /// therefore open a tab. The open has to happen HERE, inside the
    /// click/auxclick handler, because that is the only place a live user
    /// gesture exists: Firefox allows `window.open` only from events in
    /// `dom.popup_allowed_events`, which includes `click`/`auxclick` but NOT
    /// `message`, so the old "post `open_url` and let the shell open it" route
    /// was blocked outright in Firefox.
    ///
    /// The popup escapes the sandbox (`allow-popups-to-escape-sandbox` on the
    /// shell iframe), so the destination sees a real Origin instead of the
    /// `null` one that broke logged-in sites in river#208.
    #[test]
    fn navigation_interceptor_opens_untargeted_cross_origin_links_in_a_tab() {
        let js = NAVIGATION_INTERCEPTOR_JS;

        let cross_origin_idx = js
            .find("target.origin !== location.origin")
            .expect("cross-origin check present");
        // Bound the slice at the start of the same-origin branch so its
        // `postMessage` can't satisfy the assertions below.
        let same_origin_idx = js
            .find("// Same-origin in-contract link")
            .expect("same-origin in-contract branch present");
        // Fail with a message rather than a raw slice panic if the two branches
        // are ever reordered, the same way the sibling bound below does.
        assert!(
            cross_origin_idx < same_origin_idx,
            "expected the cross-origin classification before the same-origin \
             in-contract branch; if they were reordered, re-anchor this bound \
             rather than dropping the check"
        );
        let block = &js[cross_origin_idx..same_origin_idx];

        assert!(
            block.contains("preventDefault"),
            "cross-origin branch must preventDefault before opening the tab"
        );
        assert!(
            block.contains("window.open(target.href, '_blank', 'noopener,noreferrer')"),
            "cross-origin branch must open the tab itself, from the click \
             handler, with noopener/noreferrer (freenet/river#208)"
        );
        assert!(
            !block.contains("postMessage"),
            "cross-origin branch must not hand the open to the shell: \
             window.open from a `message` handler is popup-blocked in Firefox"
        );
    }

    /// Regression test for the Firefox half of #5087.
    ///
    /// #5087 fixed a blank tab on same-origin `target="_blank"` by routing the
    /// click through the shell's `open_url` bridge. That put `window.open`
    /// inside a `message` handler, and Firefox's popup blocker keys on the
    /// dispatching event type (`dom.popup_allowed_events` — no `message`), so
    /// every such click became a no-op in Firefox while Chrome/Safari kept
    /// working by propagating user activation across the frame tree. Users had
    /// to right-click → "Open in new tab", which bypasses JS entirely.
    ///
    /// The fix is `allow-popups-to-escape-sandbox` on the shell iframe: the
    /// natively-opened popup is a real top-level document at the node origin,
    /// so the shell's `frame-src 'self'` matches and the app frame loads. Pin
    /// that new-window activations are left to the browser, and that modifier
    /// clicks (which the postMessage route could never preserve) are too.
    ///
    /// Pin the two boundaries of "new-window activation" as well, because
    /// review found both drawn wrong on the first attempt and both failures
    /// were silent:
    ///
    ///   - A target is a new-window request only if it names a NEW context.
    ///     `_top`/`_parent` name an ANCESTOR, which the sandbox forbids
    ///     navigating, so returning early for them is a dead click — measured
    ///     in chromium and firefox, where `main` opened a tab and the first
    ///     draft of this branch did nothing at all. The comparison is also
    ///     lowercased, because browsers match the reserved keywords
    ///     ASCII-case-insensitively: `target="_SELF"` read as a new-window
    ///     request sent a cross-origin click into the app frame, which
    ///     `frame-src 'self'` then refused (chromium replaced the frame with
    ///     its error page).
    ///   - `e.button` must be tested for truthiness, not `=== 1`. `auxclick`
    ///     fires for the secondary button too, and `preventDefault` there does
    ///     not suppress the context menu, so a middle-button-only check left
    ///     right-click intercepted: menu AND unwanted tab.
    #[test]
    fn navigation_interceptor_leaves_new_window_activations_native() {
        let js = NAVIGATION_INTERCEPTOR_JS;

        let target_attr_idx = js
            .find("var targetName = target.target")
            .expect("target-attribute check present");
        let cross_origin_idx = js
            .find("target.origin !== location.origin")
            .expect("cross-origin check present");
        assert!(
            target_attr_idx < cross_origin_idx,
            "the new-window skip must run BEFORE origin classification, or a \
             cross-origin target=\"_blank\" gets intercepted again"
        );

        let block = &js[target_attr_idx..cross_origin_idx];
        assert!(
            block.contains(".toLowerCase()"),
            "the target keyword must be compared lowercased, or `target=\"_SELF\"` \
             is treated as a new-window request and a cross-origin click lands in \
             the app frame, which `frame-src 'self'` refuses"
        );
        assert!(
            block.contains("targetName !== '_self'")
                && block.contains("targetName !== '_top'")
                && block.contains("targetName !== '_parent'"),
            "only a target naming a NEW context may fall through: `_top` and \
             `_parent` name an ancestor the sandbox forbids navigating, so \
             handing one back to the browser is a silently dead click"
        );
        assert!(
            block.contains("e.button ||")
                && block.contains("e.ctrlKey")
                && block.contains("e.metaKey")
                && block.contains("e.shiftKey")
                && block.contains("e.altKey"),
            "middle/ctrl/cmd/shift-click must also fall through, restoring the \
             background-tab and new-window placement the postMessage route \
             collapsed into a plain foreground tab (#3853). Test `e.button` for \
             truthiness, not `=== 1`: `auxclick` fires for the secondary button \
             too, and preventDefault there does not suppress the context menu. \
             `altKey` is here for a different reason — it is the save-link \
             gesture, not a new window — but the same conclusion applies"
        );
        assert!(
            !block.contains("e.button === 1"),
            "a middle-button-only check leaves right-click intercepted — the \
             user gets the context menu AND an unwanted tab or app-frame \
             navigation, measured in chromium and firefox"
        );
    }

    /// Regression test for freenet/river#208.
    ///
    /// River (and any other webapp) transforms links to include
    /// `target="_blank"`. The original interceptor short-circuited on any
    /// anchor with an explicit target, so cross-origin clicks fell through
    /// to the browser. Without `allow-popups-to-escape-sandbox`, that
    /// produced a sandboxed popup with a null origin, which broke CORS on
    /// every external site (GitHub issues page reported by @lukors).
    ///
    /// Pin the contract: the cross-origin branch MUST be reached before
    /// the target-attribute check, i.e. the origin classification dominates.
    // SUPERSEDED by PR #5100: new-window activations are no longer routed
    // through the shell's `open_url` bridge, and the `window.open` override is
    // gone. Retained (ignored) as historical documentation of the pre-#5100
    // contract, per the project rule that superseded tests are #[ignore]d with
    // an explanation rather than deleted. The behaviour they pinned is what
    // broke `target="_blank"` in Firefox: `window.open` from a `message`
    // handler is refused by its popup blocker. Current contract is pinned by
    // `navigation_interceptor_leaves_new_window_activations_native` and
    // `navigation_interceptor_opens_untargeted_cross_origin_links_in_a_tab`.
    #[ignore]
    #[test]
    fn navigation_interceptor_handles_cross_origin_target_blank() {
        let js = NAVIGATION_INTERCEPTOR_JS;

        // Anchor the cross-origin check and the target-attribute check and
        // confirm the cross-origin check comes FIRST in the source order.
        let cross_origin_idx = js
            .find("target.origin !== location.origin")
            .expect("cross-origin check present");
        let target_attr_idx = js
            .find("target.target && target.target !== '_self'")
            .expect("target-attribute check present");
        assert!(
            cross_origin_idx < target_attr_idx,
            "cross-origin classification must run before the target-attribute \
             skip, otherwise target=\"_blank\" cross-origin links bypass the \
             open_url bridge (freenet/river#208). cross_origin_idx={cross_origin_idx}, \
             target_attr_idx={target_attr_idx}"
        );

        // The cross-origin branch must call preventDefault and send open_url,
        // not navigate.
        //
        // Match `e.preventDefault()` with the receiver and parens, not the bare
        // word: this block also spans the same-origin branch's COMMENT, which
        // discusses being "preventDefault-ed". A bare `preventDefault` needle is
        // satisfied by that prose alone, so deleting the real call here would
        // leave this river#208 / #3852 pin green while cross-origin
        // `target="_blank"` went back to opening null-origin sandboxed popups.
        // Verified by mutation: bare needle survives the deletion, this one does
        // not.
        let cross_origin_block = &js[cross_origin_idx..target_attr_idx];
        assert!(
            cross_origin_block.contains("e.preventDefault()"),
            "cross-origin branch must preventDefault before opening popup"
        );
        assert!(
            cross_origin_block.contains("type: 'open_url'"),
            "cross-origin branch must send open_url, not navigate"
        );
    }

    /// Regression test for freenet/freenet-core#3853.
    ///
    /// After #3852 fixed freenet/river#208, the cross-origin click handler
    /// unconditionally `preventDefault`ed and sent `open_url`. Middle-click,
    /// ctrl-click, shift-click and meta-click all collapsed to a single
    /// foreground tab because the interceptor dropped modifier state and
    /// the shell handler called `window.open` with no flags.
    ///
    /// A second latent bug: the listener was `click` only, but middle-click
    /// fires `auxclick` (not `click`), so middle-clicks on cross-origin
    /// links fell through to the browser's default handling and produced
    /// the same null-origin sandboxed popup #3852 was meant to prevent.
    ///
    /// We can only meaningfully preserve shift-click (via a popup window
    /// feature) because browsers refuse to honour background-tab placement
    /// when `window.open` is called outside a direct user gesture. Pin the
    /// minimal contract at both ends:
    ///   1. The interceptor registers BOTH `click` and `auxclick` so
    ///      middle-click is actually intercepted.
    ///   2. The interceptor's cross-origin branch forwards `shiftKey` in
    ///      the posted message, sourced from the MouseEvent.
    ///   3. The shell bridge's `open_url` handler reads `msg.shiftKey` and
    ///      uses the `popup` window feature when it's true.
    // SUPERSEDED by PR #5100: new-window activations are no longer routed
    // through the shell's `open_url` bridge, and the `window.open` override is
    // gone. Retained (ignored) as historical documentation of the pre-#5100
    // contract, per the project rule that superseded tests are #[ignore]d with
    // an explanation rather than deleted. The behaviour they pinned is what
    // broke `target="_blank"` in Firefox: `window.open` from a `message`
    // handler is refused by its popup blocker. Current contract is pinned by
    // `navigation_interceptor_leaves_new_window_activations_native` and
    // `navigation_interceptor_opens_untargeted_cross_origin_links_in_a_tab`.
    #[ignore]
    #[test]
    fn navigation_interceptor_forwards_shift_key_for_open_url() {
        let js = NAVIGATION_INTERCEPTOR_JS;

        let cross_origin_idx = js
            .find("type: 'open_url'")
            .expect("interceptor open_url branch present");
        let target_attr_idx = js
            .find("target.target && target.target !== '_self'")
            .expect("same-origin target check present");
        let block = &js[cross_origin_idx..target_attr_idx];

        // Match the payload shape, not a bare `shiftKey`. This region is the
        // one #5106 grew by ~30 comment lines, and a bare needle is satisfiable
        // by prose that merely discusses shift-clicking — the same way a bare
        // `preventDefault` needle in the sibling test above was left matching a
        // comment, mutation-confirmed, until it was tightened.
        assert!(
            block.contains("shiftKey: !!e.shiftKey"),
            "cross-origin open_url postMessage must include shiftKey to honour \
             shift-click as a new-window request (#3853); got block: {block}"
        );
        // Must be sourced from the actual event, not a hardcoded constant.
        assert!(
            block.contains("e.shiftKey"),
            "interceptor must forward `e.shiftKey` from the MouseEvent, not a literal (#3853)"
        );
    }

    /// Pins the same-origin new-window branch as the browser's job, through
    /// three attempts at it.
    ///
    /// Before #5089 this branch fell through to the browser, and the resulting
    /// popup INHERITED the iframe sandbox: opaque origin, so WebKit rendered it
    /// blank (#5087), a hosted node could not read the per-user access key and
    /// dead-ended (#4645), and `/permission/pending` answered 200 with an empty
    /// list to its `Origin: null`, so prompts silently never appeared.
    ///
    /// #5089 routed it through the shell's `open_url` bridge instead. That put
    /// `window.open` inside a `message` handler — refused outright by Firefox's
    /// popup blocker, which gates on the dispatching event type — so the click
    /// became a no-op there (#5106). It also dead-ended on a loopback node,
    /// because the bridge's `open_url` handler refuses `localhost`/`127.0.0.1`
    /// and the anchor branch had no fallback. #5107 reverted it.
    ///
    /// #5100 (this) keeps the fall-through and removes the reason it was ever
    /// costly: with `allow-popups-to-escape-sandbox` on the shell iframe the
    /// natively-opened popup is a real top-level document at the node origin,
    /// which fixes all three of the pre-#5089 symptoms without a bridge hop.
    ///
    /// So the branch must still `return`, and must still not grow a forward.
    /// The whole-file "no `type: 'open_url'` anywhere in the interceptor" pin
    /// lives in `navigation_interceptor_js_intercepts_clicks`; it strictly
    /// subsumes the per-handler forward COUNT this test used to carry while the
    /// cross-origin branch still forwarded, so that count is not repeated here.
    #[test]
    fn navigation_interceptor_leaves_same_origin_target_blank_to_the_browser() {
        let js = NAVIGATION_INTERCEPTOR_JS;

        let target_attr_idx = js
            .find("var targetName = target.target")
            .expect("same-origin target check present");
        let navigate_idx = js
            .find("type: 'navigate'")
            .expect("same-origin in-contract navigate branch present");
        assert!(
            target_attr_idx < navigate_idx,
            "the target-attribute check must precede the in-contract navigate branch"
        );
        let block = &js[target_attr_idx..navigate_idx];

        // Scope the `return;` to the target check itself. A block that runs to
        // the `navigate` branch also spans the modifier skip's `return;` and the
        // cross-origin branch's, so the conjunct would hold with the early
        // return deleted — mutation-confirmed.
        let button_idx = js
            .find("if (e.button ||")
            .expect("modifier/button skip present");
        assert!(
            target_attr_idx < button_idx,
            "the target check must precede the modifier skip"
        );
        let target_block = &js[target_attr_idx..button_idx];
        assert!(
            target_block.contains("targetName !== '_self'") && target_block.contains("return;"),
            "same-origin target=\"_blank\" must fall through to the browser. Routing it \
             through open_url dead-ends on a loopback node, where the shell's open_url \
             handler refuses the host and the click does nothing at all (#5106)"
        );
        assert!(
            !block.contains("type: 'open_url'"),
            "no open_url forward may be added to the same-origin new-window branch ahead \
             of the `return` (#5106). A bridge hop here runs `window.open` from a \
             `message` handler, which Firefox's popup blocker refuses, and is dropped \
             outright for a loopback host. If you are DELIBERATELY re-routing this \
             branch, this test is pinning the old behaviour and should be replaced, \
             not deleted piecemeal"
        );

        // Both assertions above scope to the branch, which leaves an evasion:
        // a re-route added as a SEPARATE EARLIER branch is outside the block
        // entirely, so `find()` still lands on the untouched `_self` check and
        // both pass while the bug is fully present. That is not contrived —
        // "special-case `_blank`, leave named targets alone" is a plausible
        // next attempt:
        //
        //     if (target.target === '_blank') { e.preventDefault(); /* open_url */ return; }
        //     if (target.target && target.target !== '_self') return;
        //
        // While the cross-origin branch still forwarded, the only way to catch
        // that was to count forwards across the whole handler and require
        // exactly one. #5100 removed the last forward, so the file-wide
        // assertion in `navigation_interceptor_js_intercepts_clicks` —
        // NO `type: 'open_url'` anywhere in the interceptor — catches the
        // same evasion and every variant of it. Restore a scoped count here if
        // a forward is ever legitimately reintroduced.
    }

    /// Regression test for freenet/freenet-core#4645.
    ///
    /// Anchor clicks are intercepted, but an app that calls `window.open()`
    /// from its own JS bypasses the click/auxclick listeners. In a sandboxed
    /// iframe (opaque origin, no `allow-popups-to-escape-sandbox`) that popup
    /// inherits the sandbox, gets a null origin, cannot read the per-user
    /// access key, and dead-ends on the "Open this app in a normal tab"
    /// per-user-isolation page — the exact symptom users hit when a hosted
    /// app opens a new tab. The interceptor must therefore override
    /// `window.open` and route http(s) targets through the shell's `open_url`
    /// bridge (real origin), returning null.
    ///
    /// Pin the contract so a future edit can't silently drop the override or
    /// regress the edge cases the review surfaced. Behavioral coverage lives in
    /// `crates/core/tests/playwright/tests/window-open.spec.ts` (runs in CI via
    /// playwright-shell.yml); these source pins are the cheap CI-required guard.
    ///   1. `window.open` is reassigned (the override exists).
    ///   2. The override forwards through the SAME `open_url` bridge as the
    ///      cross-origin anchor path, posting the RESOLVED ABSOLUTE url
    ///      (`resolved.href`) — not the raw arg, which would drop relative opens.
    ///   3. Targets are resolved against `document.baseURI` so the shell gets an
    ///      absolute URL.
    ///   4. Only http/https is forwarded; other schemes fall back to native.
    ///   5. `_self`/`_parent`/`_top` (in-place navigation) fall back to native.
    ///   6. Loopback targets fall back to native (open_url refuses them).
    ///   7. The arg is coerced to a string so URL objects are forwarded.
    // SUPERSEDED by PR #5100: new-window activations are no longer routed
    // through the shell's `open_url` bridge, and the `window.open` override is
    // gone. Retained (ignored) as historical documentation of the pre-#5100
    // contract, per the project rule that superseded tests are #[ignore]d with
    // an explanation rather than deleted. The behaviour they pinned is what
    // broke `target="_blank"` in Firefox: `window.open` from a `message`
    // handler is refused by its popup blocker. Current contract is pinned by
    // `navigation_interceptor_leaves_new_window_activations_native` and
    // `navigation_interceptor_opens_untargeted_cross_origin_links_in_a_tab`.
    #[ignore]
    #[test]
    fn navigation_interceptor_overrides_window_open() {
        let js = NAVIGATION_INTERCEPTOR_JS;
        assert!(
            js.contains("window.open = function"),
            "interceptor must override window.open so programmatic opens don't \
             create a sandbox-inherited null-origin popup (#4645)"
        );
        // The override is the final construct in the IIFE, so slicing to EOF
        // scopes assertions to it (nothing but the `})();` close follows).
        let open_fn_idx = js
            .find("window.open = function")
            .expect("window.open override present");
        let override_block = &js[open_fn_idx..];
        assert!(
            override_block.contains("type: 'open_url'"),
            "window.open override must forward through the open_url bridge (#4645)"
        );
        assert!(
            override_block.contains("__freenet_shell__: true"),
            "window.open override must use the __freenet_shell__ namespace (#4645)"
        );
        // Must post the RESOLVED absolute URL, not the raw (possibly relative)
        // arg — posting `url` raw would make open_url's `new URL(msg.url)` throw
        // on a relative target and silently drop the open.
        assert!(
            override_block.contains("url: resolved.href"),
            "window.open override must post the resolved absolute URL \
             (resolved.href), not the raw arg (#4645)"
        );
        // Resolve against the iframe base so relative targets become absolute.
        assert!(
            override_block.contains("document.baseURI"),
            "window.open override must resolve targets against document.baseURI \
             so the shell gets an absolute URL (#4645)"
        );
        // http(s)-only forward; everything else falls back to native open.
        assert!(
            override_block.contains("resolved.protocol !== 'http:'")
                && override_block.contains("resolved.protocol !== 'https:'"),
            "window.open override must only forward http(s); other schemes \
             fall back to native (#4645)"
        );
        // In-place navigation targets are not new-window requests -> native.
        // Names are normalized (case-insensitive) before the reserved check.
        assert!(
            override_block.contains("targetName === '_self'")
                && override_block.contains("String(name).toLowerCase()"),
            "window.open override must leave _self/_parent/_top (case-insensitive) \
             to native so in-place navigation isn't turned into a new tab (#4645)"
        );
        // Loopback targets must fall back to native: open_url refuses them, so
        // forwarding would silently drop the open on local nodes.
        assert!(
            override_block.contains("isLoopbackHost(resolved.hostname)"),
            "window.open override must fall back to native for loopback hosts \
             (open_url refuses them) so local-node opens aren't silently dropped (#4645)"
        );
        // Coerce the arg so window.open(new URL(...)) is forwarded, not sent to
        // native (which would recreate the dead end).
        assert!(
            override_block.contains("String(url)"),
            "window.open override must string-coerce the arg so URL objects are \
             forwarded rather than dead-ended (#4645)"
        );
        // Only the shell's DIRECT child forwards: a deeper descendant's parent
        // is an app frame the shell never hears, so it must stay native.
        assert!(
            override_block.contains("window.parent !== window.top"),
            "window.open override must only intercept the shell's direct child \
             (window.parent === window.top), else nested-frame opens are lost (#4645)"
        );
        // Non-forwarded cases delegate to the captured native window.open.
        assert!(
            override_block.contains("fallbackOpen"),
            "window.open override must fall back to native open for the \
             non-forwarded cases (#4645)"
        );
        // The forwarded case drops the WindowProxy (matches the shell's
        // noopener open) and asks for a plain tab (shiftKey false).
        assert!(
            override_block.contains("shiftKey: false"),
            "window.open override must request a plain tab (shiftKey false) (#4645)"
        );
        assert!(
            override_block.contains("return null;"),
            "window.open override must return null for the forwarded case (#4645)"
        );
    }

    /// Regression test for the middle-click half of #3853. Middle-click is
    /// dispatched as `auxclick` in modern browsers, NOT `click`, so a
    /// `click`-only listener never sees it.
    ///
    /// Today middle-click is deliberately left native (it is a new-window
    /// activation), so both listeners reach the same early return and the
    /// auxclick registration is not what produces the current behaviour. It
    /// stays because the two events must be CLASSIFIED alike: if the
    /// modifier/button skip is ever narrowed, a `click`-only interceptor would
    /// silently stop covering middle-click again, which is exactly how #3853
    /// happened.
    #[test]
    fn navigation_interceptor_listens_on_click_and_auxclick() {
        let js = NAVIGATION_INTERCEPTOR_JS;
        assert!(
            js.contains("addEventListener('click'"),
            "interceptor must register a click listener"
        );
        assert!(
            js.contains("addEventListener('auxclick'"),
            "interceptor must register an auxclick listener so middle-click is \
             classified too (#3853)"
        );
    }

    /// Regression test for freenet/freenet-core#3853 shell-side.
    ///
    /// The shell `open_url` handler must read `msg.shiftKey` and, when true,
    /// call `window.open` with the `popup` window feature so Firefox honours
    /// the shift-click-opens-new-window intent. Other browsers may fall back
    /// to a tab, which is acceptable.
    #[test]
    fn shell_open_url_handler_honours_shift_key() {
        let js = SHELL_BRIDGE_JS;

        // Locate the open_url branch and bound the slice to the next
        // `else if` branch so assertions can't match unrelated JS.
        let open_url_idx = js
            .find("msg.type === 'open_url'")
            .expect("shell open_url branch present");
        let rest = &js[open_url_idx..];
        let next_branch = rest[1..]
            .find("} else if")
            .map(|i| i + 1)
            .unwrap_or(rest.len());
        let block = &rest[..next_branch];

        assert!(
            block.contains("msg.shiftKey"),
            "open_url handler must read msg.shiftKey for new-window intent (#3853)"
        );
        // The popup window feature is the concrete mechanism; pin it so a
        // future refactor that reads shiftKey but forgets the feature is
        // caught.
        assert!(
            block.contains("'noopener,noreferrer,popup'"),
            "open_url handler must pass the `popup` window feature on shift-click \
             so Firefox honours the new-window intent (#3853); got block: {block}"
        );
        // The non-shift path must still use the plain new-tab features so
        // left-click behaviour is unchanged.
        assert!(
            block.contains("'noopener,noreferrer'"),
            "open_url handler must keep the plain new-tab path for non-shift clicks"
        );
    }

    /// Regression test for freenet/river#231.
    ///
    /// The shell `open_url` handler must accept `http:` URLs in addition to
    /// `https:`. The original https-only check silently dropped clicks on
    /// markdown links to plain-HTTP services (the trigger was the Network
    /// Telemetry dashboard linked from the Freenet River channel header,
    /// plain HTTP at the time and since moved to
    /// `https://telemetry.freenet.org/`) — the user clicked the link and
    /// nothing happened, no console output, no popup, no error. The
    /// localhost block stays so a pasted `http://127.0.0.1:NNNN/` link
    /// can't be used to target services running on the reader's machine.
    #[test]
    fn shell_open_url_handler_accepts_http_and_https_but_blocks_localhost() {
        let js = SHELL_BRIDGE_JS;
        let open_url_idx = js
            .find("msg.type === 'open_url'")
            .expect("shell open_url branch present");
        let rest = &js[open_url_idx..];
        let next_branch = rest[1..]
            .find("} else if")
            .map(|i| i + 1)
            .unwrap_or(rest.len());
        let block = &rest[..next_branch];

        // Both schemes accepted. The check must reject ONLY non-http(s),
        // not just non-https.
        assert!(
            block.contains("u.protocol !== 'https:'") && block.contains("u.protocol !== 'http:'"),
            "open_url handler must accept both http: and https: schemes \
             (freenet/river#231); got block: {block}"
        );
        // The check must NOT be a bare https-only filter that drops http: URLs
        // before they reach the localhost block. Pin the precise structure so
        // a future "tighten security" refactor that re-introduces the
        // https-only filter trips this test.
        assert!(
            !block.contains("if (u.protocol !== 'https:') return;"),
            "open_url handler must NOT reject http: URLs outright; the bug \
             this test pins (freenet/river#231) was that an https-only filter \
             silently dropped clicks on http: links the user pasted. Got: {block}"
        );
        // Localhost block must still be present — http: + localhost is the
        // CSRF/private-network surface the original check was guarding against.
        assert!(
            block.contains("'localhost'") && block.contains("'127.0.0.1'"),
            "open_url handler must continue to block localhost/loopback hosts \
             so http: scheme acceptance doesn't open a CSRF surface against \
             services on the reader's machine; got block: {block}"
        );
    }

    /// WHATWG `URL.hostname` serializes an IPv6 literal WITH brackets, so
    /// `new URL('http://[::1]/').hostname === '[::1]'`. The handler must
    /// therefore STRIP the brackets before comparing against `::1`, or the
    /// loopback refusal never matches and a forged link to the viewer's IPv6
    /// loopback slips through. (An earlier version of this test and the code
    /// comment both had the fact inverted — asserting hostname is bracket-LESS —
    /// so the test passed while the IPv6 loopback was in fact unblocked. #4645.)
    #[test]
    fn shell_open_url_handler_blocks_ipv6_loopback() {
        let js = SHELL_BRIDGE_JS;
        let open_url_idx = js
            .find("msg.type === 'open_url'")
            .expect("shell open_url branch present");
        let rest = &js[open_url_idx..];
        let next_branch = rest[1..]
            .find("} else if")
            .map(|i| i + 1)
            .unwrap_or(rest.len());
        let block = &rest[..next_branch];

        // The handler must strip surrounding brackets from the hostname before
        // the loopback comparison, so the serialized `[::1]` matches `::1`.
        assert!(
            block.contains(r"replace(/^\[/"),
            "open_url handler must strip the leading bracket from an IPv6 \
             hostname before comparing, else `[::1]` never matches `::1` and \
             IPv6 loopback is unblocked (#4645); got block: {block}"
        );
        assert!(
            block.contains("'::1'"),
            "open_url handler must compare the bracket-stripped hostname \
             against `::1`; got block: {block}"
        );
    }

    /// The shell `open_url` handler's loopback refusal is a SECURITY control:
    /// host in the list ⇒ refuse. It is what stops a contract forging an
    /// `{__freenet_shell__: true, type: 'open_url'}` message aimed at the
    /// viewer's own loopback services — the local node's API included. Any
    /// contract can post that message directly, so the control is live whether
    /// or not the injected interceptor ever sends one.
    ///
    /// #5100 removed the interceptor's `isLoopbackHost`, which existed only to
    /// PREDICT this refusal so the `window.open` override could fall back to
    /// native rather than forward an open the shell would drop. With the
    /// override gone there is no second list, so the parity half of this test
    /// (added in #5107) has nothing left to compare and is dropped with it —
    /// deliberately, not by accident. What survives is the floor: the refusal
    /// must still name every loopback host.
    ///
    /// Limits, so this is not over-trusted. It reads LITERALS, so #4846
    /// (complete the allow-list; it is exact-match today, e.g. `127.0.0.2` is
    /// not covered) implemented as a rule — `h.startsWith('127.')` — would
    /// remove the literals and trip this test even though the rule is strictly
    /// wider. That is the intended failure: come here and re-express the floor
    /// against the new shape rather than deleting it. It also cannot see a `||`
    /// flipped to `&&`, which is uncovered anywhere; the bracket-strip
    /// normalization that makes `[::1]` match is covered by
    /// `shell_open_url_handler_blocks_ipv6_loopback` above.
    #[test]
    fn shell_open_url_refusal_names_every_loopback_host() {
        // Collect the host literals from each `h === '<host>'` comparison in a
        // region.
        //
        // The needle is NOT self-limiting: it also matches the tail of
        // `hash === '` and `iframePath === '`, which occur elsewhere in
        // shell_bridge.js. What makes this sound is purely the REGION BOUNDS
        // chosen below — do not loosen them on the theory that `h` is unique.
        fn loopback_hosts(region: &str) -> Vec<String> {
            const NEEDLE: &str = "h === '";
            let mut out = Vec::new();
            let mut rest = region;
            while let Some(i) = rest.find(NEEDLE) {
                let after = &rest[i + NEEDLE.len()..];
                let end = after.find('\'').expect(
                    "unterminated host literal in a loopback comparison — the region \
                     bounds or the JS shape changed; failing loudly rather than \
                     comparing a silently truncated list",
                );
                out.push(after[..end].to_string());
                // Advances by at least NEEDLE.len() each iteration, so this
                // terminates; all indices are ASCII-needle finds, so every
                // slice lands on a char boundary.
                rest = &after[end..];
            }
            out.sort();
            out.dedup();
            out
        }

        // Anchor tightly on the refusal itself — `var h = u.hostname` up to the
        // `return;` that drops the message. The sibling tests here bound the
        // open_url branch with the next `} else if`, but open_url is the LAST
        // arm of that chain, so that bound silently runs to end-of-file; a
        // stray `h === 'string'` further down would then be read as a loopback
        // host. Slicing to the `return;` keeps this to the comparison chain.
        let refusal_idx = SHELL_BRIDGE_JS
            .find("var h = u.hostname")
            .expect("shell open_url loopback normalization present");
        let rest = &SHELL_BRIDGE_JS[refusal_idx..];
        let refusal_end = rest
            .find("return;")
            .expect("shell open_url loopback refusal returns");
        let shell_hosts = loopback_hosts(&rest[..refusal_end]);

        for host in ["localhost", "127.0.0.1", "::1", "0.0.0.0"] {
            assert!(
                shell_hosts.iter().any(|h| h == host),
                "the shell's open_url refusal no longer covers `{host}` — or the \
                 extraction above truncated, e.g. because the chain was split into \
                 per-host `if (h === '…') return;` lines, which the `return;` bound \
                 would cut short (check shell_bridge.js by eye). This list is a \
                 security boundary: widen it, never narrow it. Got: {shell_hosts:?}"
            );
        }
    }

    /// Direct postMessages from a malicious iframe can synthesize an
    /// `open_url` payload without going through the upstream
    /// `NAVIGATION_INTERCEPTOR_JS` scheme filter, so the shell-side
    /// `new URL().protocol` allow-list is the primary gate against
    /// `javascript:` / `data:` / `file:` / `blob:` / `chrome:`. This
    /// test pins the explicit allow-list shape so a refactor that
    /// drops the explicit comparison (e.g. switches to a regex or a
    /// blocklist) is forced to handle these schemes consciously.
    #[test]
    fn shell_open_url_handler_rejects_dangerous_schemes() {
        let js = SHELL_BRIDGE_JS;
        let open_url_idx = js
            .find("msg.type === 'open_url'")
            .expect("shell open_url branch present");
        let rest = &js[open_url_idx..];
        let next_branch = rest[1..]
            .find("} else if")
            .map(|i| i + 1)
            .unwrap_or(rest.len());
        let block = &rest[..next_branch];

        // The check must be an explicit allow-list of `http:` and `https:`.
        // `new URL('javascript:alert(1)').protocol === 'javascript:'`,
        // and `'javascript:' !== 'http:' && 'javascript:' !== 'https:'`,
        // so the explicit allow-list rejects it. Same for data:, blob:,
        // file:, chrome:, chrome-extension:, vbscript:.
        assert!(
            block.contains("u.protocol !== 'https:'")
                && block.contains("u.protocol !== 'http:'")
                && block.contains("&&"),
            "open_url handler must use an explicit `http:` AND `https:` \
             allow-list (joined with &&) so dangerous schemes \
             (javascript:, data:, file:, blob:, chrome:, vbscript:) \
             are rejected by the shell-side check, which is the \
             primary scheme gate (a malicious iframe can postMessage \
             open_url without going through the upstream interceptor); \
             got block: {block}"
        );
    }

    #[tokio::test]
    async fn sandbox_content_serves_sub_pages() {
        let dir = tempfile::tempdir().unwrap();
        let key = "testkey123";
        // Create a sub-page
        let sub_html = r#"<!DOCTYPE html><html><head></head><body><h1>News</h1></body></html>"#;
        std::fs::write(dir.path().join("news.html"), sub_html).unwrap();

        let result = response_body(
            sandbox_content_body(dir.path(), key, ApiVersion::V1, "news.html")
                .await
                .unwrap(),
        )
        .await;

        // Sub-page content must be served
        assert!(
            result.contains("<h1>News</h1>"),
            "sub-page content not served"
        );
        // WebSocket shim must be injected
        assert!(
            result.contains("FreenetWebSocket"),
            "WebSocket shim not injected in sub-page"
        );
        // Navigation interceptor must be injected
        assert!(
            result.contains("type: 'navigate'"),
            "navigation interceptor not injected in sub-page"
        );
    }

    #[tokio::test]
    async fn sandbox_content_serves_directory_index() {
        let dir = tempfile::tempdir().unwrap();
        let key = "testkey123";
        // Create a subdirectory with index.html
        std::fs::create_dir(dir.path().join("news")).unwrap();
        let sub_html =
            r#"<!DOCTYPE html><html><head></head><body><h1>News Index</h1></body></html>"#;
        std::fs::write(dir.path().join("news/index.html"), sub_html).unwrap();

        let result = response_body(
            sandbox_content_body(dir.path(), key, ApiVersion::V1, "news")
                .await
                .unwrap(),
        )
        .await;

        assert!(
            result.contains("<h1>News Index</h1>"),
            "directory index.html not served"
        );
        assert!(
            result.contains("FreenetWebSocket"),
            "WebSocket shim not injected in directory index"
        );
    }

    #[tokio::test]
    async fn sandbox_content_rejects_path_traversal() {
        let dir = tempfile::tempdir().unwrap();
        let key = "testkey123";
        std::fs::write(dir.path().join("index.html"), "<html></html>").unwrap();

        // Attempting to traverse above the contract directory must fail
        let result =
            sandbox_content_body(dir.path(), key, ApiVersion::V1, "../../../etc/passwd").await;
        assert!(result.is_err(), "path traversal should be rejected");
    }

    #[tokio::test]
    async fn sandbox_content_rejects_absolute_path() {
        let dir = tempfile::tempdir().unwrap();
        let key = "testkey123";
        std::fs::write(dir.path().join("index.html"), "<html></html>").unwrap();

        // Absolute paths would make Path::join replace the base directory entirely,
        // so they must be rejected by the component check.
        let result = sandbox_content_body(dir.path(), key, ApiVersion::V1, "/etc/passwd").await;
        assert!(result.is_err(), "absolute path should be rejected");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn sandbox_content_rejects_symlink_escape() {
        let dir = tempfile::tempdir().unwrap();
        let key = "testkey123";
        let outside = tempfile::tempdir().unwrap();
        std::fs::write(outside.path().join("secret.html"), "<html>secret</html>").unwrap();

        // Create a symlink inside the contract directory pointing outside it.
        // The canonicalize + starts_with check must catch this even though the
        // component-level ParentDir check would not.
        std::os::unix::fs::symlink(
            outside.path().join("secret.html"),
            dir.path().join("escape.html"),
        )
        .unwrap();

        let result = sandbox_content_body(dir.path(), key, ApiVersion::V1, "escape.html").await;
        assert!(result.is_err(), "symlink escape should be rejected");
    }

    #[test]
    fn bridge_js_navigate_pushes_history_state() {
        // Regression test for #3839: in-contract navigation must push a browser
        // history entry so back/forward works and the address bar updates.
        assert!(
            SHELL_BRIDGE_JS.contains("history.pushState"),
            "navigate handler must push a history entry"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("__freenet_nav__: true"),
            "history state must be tagged with __freenet_nav__ so popstate can recognise it"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("iframePath: newIframePath"),
            "history state must carry the iframe sandbox URL for popstate restore"
        );
        // The pushState URL must be the clean path (without __sandbox=1) so the
        // address bar shows the user-visible subpage URL, not the sandbox flag.
        // `addressBarPath` returns its input unchanged outside clean-URL mode
        // (custom domains only strip the contract prefix), pinned behaviourally
        // by shell_bridge_clean_urls.test.mjs.
        let flat: String = SHELL_BRIDGE_JS.split_whitespace().collect();
        assert!(
            flat.contains(
                "addressBarPath(cleanPath,contractPrefix,CLEAN_URLS)+addressBarSearch(resolved.href)+cappedHash"
            ),
            "pushState URL must be the clean (non-sandbox) path plus the link's \
             filtered query (#6550)"
        );
    }

    #[test]
    fn bridge_js_popstate_restores_iframe_from_state() {
        // Regression test for #3839: browser back/forward must restore the
        // iframe to the previously-visited subpage by reading history state.
        assert!(
            SHELL_BRIDGE_JS.contains("addEventListener('popstate'"),
            "bridge JS must listen for popstate events"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("state.__freenet_nav__ === true"),
            "popstate handler must check for the __freenet_nav__ marker"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("state.iframePath.indexOf(contractPrefix) === 0"),
            "popstate handler must validate the restored iframe path stays under the contract prefix"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("navigateFrame(state.iframePath)"),
            "popstate handler must restore the frame from state"
        );
        // Both the hop and the restore navigate the frame with
        // `location.replace`: a push navigation of the frame adds a history
        // entry of its own, so Back stepped only the frame and left the address
        // bar on the later URL (#6550). Scope: a spelling pin; the behaviour is
        // asserted in all three engines by shell.spec.ts ("browser Back
        // restores the previous subpage") and custom-domain.spec.ts.
        assert!(
            SHELL_BRIDGE_JS.contains("iframe.contentWindow.location.replace(abs)"),
            "navigateFrame must replace the frame's location, not push"
        );
    }

    #[test]
    fn bridge_js_seeds_initial_history_state() {
        // Regression test for #3839: the initial history entry must carry the
        // __freenet_nav__ marker so that navigating back to the first page
        // still restores the iframe via popstate.
        assert!(
            SHELL_BRIDGE_JS.contains("history.replaceState"),
            "bridge JS must seed history state on load"
        );
        // The replaceState call for hash forwarding must preserve existing
        // state (history.state) rather than passing null, or it would wipe the
        // __freenet_nav__ marker and break back-navigation.
        assert!(
            SHELL_BRIDGE_JS.contains("history.replaceState(history.state"),
            "hash replaceState must preserve the existing state object"
        );
    }

    #[test]
    fn bridge_js_navigate_caps_href_length() {
        // Prevent a malicious contract from bloating history.state / URL by
        // spamming arbitrarily large navigate hrefs.
        assert!(
            SHELL_BRIDGE_JS.contains("msg.href.length > 4096"),
            "navigate handler must cap msg.href length"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("resolved.hash.slice(0, 8192)"),
            "navigate handler must cap the hash component stored in history.state"
        );
    }

    #[test]
    fn bridge_js_hash_update_syncs_nav_state() {
        // When the iframe sends a hash update while sitting on a pushState
        // entry, the stored iframePath must be refreshed to include the new
        // fragment — otherwise back/forward loses the user's fragment.
        assert!(
            SHELL_BRIDGE_JS.contains("curState.__freenet_nav__ === true"),
            "hash handler must detect tagged nav state"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("basePath + h"),
            "hash handler must rewrite iframePath with the new fragment"
        );
    }

    #[test]
    fn bridge_js_popstate_skips_reload_when_iframe_on_target() {
        // bfcache restore can fire popstate while the iframe is already on
        // the target path. Re-assigning iframe.src would tear down live
        // WebSockets for no reason. The frame's current URL is `iframeUrl`
        // (the shell navigates with `location.replace`, which does not set
        // `iframe.src`, #6550).
        let flat: String = SHELL_BRIDGE_JS.split_whitespace().collect();
        assert!(
            flat.contains("(iframeUrl||iframe.src)!==newURL(state.iframePath,location.href).href"),
            "popstate handler must skip reload when iframe is already on the target"
        );
    }

    #[test]
    fn bridge_js_cleans_up_websockets_on_navigate() {
        // When navigating to a new page, existing WebSocket connections must be
        // closed to prevent resource leaks from orphaned connections.
        assert!(
            SHELL_BRIDGE_JS.contains("connections.forEach"),
            "navigate handler must close existing WebSocket connections"
        );
        assert!(
            SHELL_BRIDGE_JS.contains("connections.clear()"),
            "navigate handler must clear the connections map"
        );
    }

    #[tokio::test]
    async fn unpack_if_stale_negative_caches_bad_state_hash_and_recovers_on_new_hash() {
        let root = tempfile::tempdir().unwrap();
        let cache = WebappCache::with_root(root.path().to_path_buf());
        let (contract, bad_state) = oversized_archive_contract_and_state(&[0x5A; 16]);
        let instance_id = *contract.key().id();

        let (logs, log_guard) = crate::util::test_log_capture::install();

        // 1. First unpack with bad state fails with InvalidParam, logs WARN once,
        // and records `(instance_id, state_hash)` in the negative cache.
        let first_err = unpack_if_stale(&contract, bad_state.as_ref(), &cache)
            .await
            .expect_err("oversized archive must fail");
        let WebSocketApiError::InvalidParam {
            error_cause: first_cause,
        } = first_err
        else {
            panic!("expected InvalidParam, got {first_err:?}");
        };

        // 2. Drain all unpack permits on a clone sharing the same negative cache:
        // a cache hit must return immediately without acquiring an unpack slot
        // or spawning the blocking unpack task.
        let zero_slot_cache = WebappCache {
            unpacks: Arc::new(Semaphore::new(0)),
            ..cache.clone()
        };
        let second_err = tokio::time::timeout(
            Duration::from_secs(2),
            unpack_if_stale(&contract, bad_state.as_ref(), &zero_slot_cache),
        )
        .await
        .expect("negatively cached replay must not block on unpack semaphore")
        .expect_err("cached bad state must still return error");
        let WebSocketApiError::InvalidParam {
            error_cause: second_cause,
        } = second_err
        else {
            panic!("expected InvalidParam on replay, got {second_err:?}");
        };
        assert_eq!(second_cause, first_cause);

        // 3. Updating to a new valid state hash bypasses the negative cache,
        // unpacks successfully, and evicts the negative entry.
        let mut good_tar = tar::Builder::new(std::io::Cursor::new(Vec::new()));
        let html = b"<html><body>ok</body></html>";
        let mut header = tar::Header::new_gnu();
        header.set_size(html.len() as u64);
        header.set_mode(0o644);
        good_tar
            .append_data(&mut header, "index.html", &html[..])
            .unwrap();
        let good_state = WebApp::from_data(Vec::new(), good_tar)
            .unwrap()
            .pack()
            .unwrap();
        unpack_if_stale(&contract, &good_state, &cache)
            .await
            .expect("new valid state hash must unpack cleanly");
        assert!(
            tokio::fs::try_exists(cache.entry_dir(&instance_id).join("index.html"))
                .await
                .unwrap(),
            "valid archive must be unpacked to disk"
        );
        let bad_hash = *blake3::hash(bad_state.as_ref()).as_bytes();
        assert!(
            cache.get_negative_unpack(&instance_id, &bad_hash).is_none(),
            "successful unpack must evict prior negative cache entry"
        );

        drop(log_guard);
        let captured = logs.lock().unwrap();
        let warn_count = captured
            .iter()
            .filter(|line| line.starts_with("WARN ") && line.contains("web archive not unpacked:"))
            .count();
        let error_count = captured
            .iter()
            .filter(|line| line.starts_with("ERROR ") && line.contains("web archive not unpacked:"))
            .count();
        let debug_skip_count = captured
            .iter()
            .filter(|line| {
                line.starts_with("DEBUG ")
                    && line.contains("web archive unpack skipped (negatively cached state hash)")
            })
            .count();
        assert_eq!(
            warn_count, 1,
            "bad archive must emit WARN once, not on replay: {captured:?}"
        );
        assert_eq!(
            error_count, 0,
            "Refused/UnpackingError must log at WARN, not ERROR: {captured:?}"
        );
        assert_eq!(
            debug_skip_count, 1,
            "second call with same bad state hash must log DEBUG skip: {captured:?}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn unpack_if_stale_does_not_negative_cache_storing_error() {
        let root = tempfile::tempdir().unwrap();
        let cache = WebappCache::with_root(root.path().to_path_buf());
        let mut archive = tar::Builder::new(std::io::Cursor::new(Vec::new()));
        let html = b"<html><body>valid</body></html>";
        let mut header = tar::Header::new_gnu();
        header.set_size(html.len() as u64);
        header.set_mode(0o644);
        archive
            .append_data(&mut header, "index.html", &html[..])
            .unwrap();
        let packed = WebApp::from_data(Vec::new(), archive)
            .unwrap()
            .pack()
            .unwrap();
        let contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            Arc::new(ContractCode::from(vec![0x6B; 16])),
            Parameters::from(vec![0]),
        )));
        let instance_id = *contract.key().id();
        let state_hash = *blake3::hash(&packed).as_bytes();

        // Pause unpack right after `create_dir_all` and plant a pre-existing
        // dangling symlink at `entry_dir/index.html` so `WebApp::unpack` hits a
        // genuine local filesystem `WebContractError::StoringError` (works
        // identically under root and non-root test runners).
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(Semaphore::new(0));
        UNPACK_TEST_GATES.insert(instance_id, (started.clone(), release.clone()));

        let (logs, log_guard) = crate::util::test_log_capture::install();

        let first_handle = {
            let contract = contract.clone();
            let packed = packed.clone();
            let cache = cache.clone();
            tokio::spawn(async move { unpack_if_stale(&contract, &packed, &cache).await })
        };
        started.notified().await;
        std::os::unix::fs::symlink(
            root.path().join("nonexistent-target"),
            cache.entry_dir(&instance_id).join("index.html"),
        )
        .expect("plant blocker symlink");
        UNPACK_TEST_GATES.remove(&instance_id);
        release.add_permits(1);

        let err1 = first_handle
            .await
            .unwrap()
            .expect_err("local filesystem StoringError must fail unpack");
        assert!(matches!(err1, WebSocketApiError::InvalidParam { .. }));
        assert!(
            cache
                .get_negative_unpack(&instance_id, &state_hash)
                .is_none(),
            "StoringError must NOT be negatively cached"
        );

        // Second call with the same state recovers cleanly once the local fault is gone.
        unpack_if_stale(&contract, &packed, &cache)
            .await
            .expect("retry after transient local StoringError must succeed");
        assert!(
            tokio::fs::try_exists(cache.entry_dir(&instance_id).join("index.html"))
                .await
                .unwrap()
        );

        drop(log_guard);
        let captured = logs.lock().unwrap();
        let error_count = captured
            .iter()
            .filter(|line| line.starts_with("ERROR ") && line.contains("web archive not unpacked:"))
            .count();
        assert_eq!(
            error_count, 1,
            "StoringError must log at ERROR once on the failed attempt: {captured:?}"
        );
    }

    #[tokio::test]
    async fn unpack_if_stale_negative_caches_unpacking_error_and_contract_home_replays_it() {
        let root = tempfile::tempdir().unwrap();
        let cache = WebappCache::with_root(root.path().to_path_buf());

        // Duplicate entry produces WebContractError::UnpackingError.
        let mut dup_tar = tar::Builder::new(std::io::Cursor::new(Vec::new()));
        for _ in 0..2 {
            let mut header = tar::Header::new_gnu();
            header.set_size(1);
            header.set_mode(0o644);
            dup_tar
                .append_data(&mut header, "dup.txt", &b"x"[..])
                .unwrap();
        }
        let dup_state = WebApp::from_data(Vec::new(), dup_tar)
            .unwrap()
            .pack()
            .unwrap();
        let contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            Arc::new(ContractCode::from(vec![0x7C; 16])),
            Parameters::from(vec![0]),
        )));
        let instance_id = *contract.key().id();
        let key_str = instance_id.encode();

        let (logs, log_guard) = crate::util::test_log_capture::install();

        // Drive two consecutive `contract_home` calls against the same bad
        // contract state; the second uses a 0-permit unpack semaphore to prove
        // it hits `negative_unpack_cache` without spawning a blocking unpack.
        let (sender, mut rx) = request_channel();
        let first_task = {
            let sender = sender.clone();
            let cache = cache.clone();
            let key_str = key_str.clone();
            tokio::spawn(async move {
                contract_home(
                    key_str,
                    sender,
                    AuthToken::generate(),
                    ApiVersion::V1,
                    None,
                    None,
                    false,
                    &cache,
                    None,
                    &[],
                )
                .await
            })
        };
        let cb1 = expect_fetch_pair_holding_callbacks(&mut rx, instance_id).await;
        cb1.try_send(HostCallbackResult::Result {
            id: crate::client_events::ClientId::next(),
            result: Ok(HostResponse::ContractResponse(
                ContractResponse::GetResponse {
                    key: contract.key(),
                    contract: Some(contract.clone()),
                    state: WrappedState::new(dup_state.clone()),
                },
            )),
            delegate_origin: None,
        })
        .unwrap();
        let first_err = first_task
            .await
            .unwrap()
            .err()
            .expect("first contract_home with corrupt archive must fail");
        let WebSocketApiError::InvalidParam {
            error_cause: first_cause,
        } = first_err
        else {
            panic!("expected InvalidParam, got {first_err:?}");
        };
        // Drain the trailing Disconnect from the first call.
        let _ = rx.recv().await;

        let zero_slot_cache = WebappCache {
            unpacks: Arc::new(Semaphore::new(0)),
            ..cache.clone()
        };
        let second_task = {
            let sender = sender.clone();
            tokio::spawn(async move {
                contract_home(
                    key_str,
                    sender,
                    AuthToken::generate(),
                    ApiVersion::V1,
                    None,
                    None,
                    false,
                    &zero_slot_cache,
                    None,
                    &[],
                )
                .await
            })
        };
        let cb2 = expect_fetch_pair_holding_callbacks(&mut rx, instance_id).await;
        cb2.try_send(HostCallbackResult::Result {
            id: crate::client_events::ClientId::next(),
            result: Ok(HostResponse::ContractResponse(
                ContractResponse::GetResponse {
                    key: contract.key(),
                    contract: Some(contract.clone()),
                    state: WrappedState::new(dup_state),
                },
            )),
            delegate_origin: None,
        })
        .unwrap();
        let second_err = tokio::time::timeout(Duration::from_secs(2), second_task)
            .await
            .expect("second contract_home must hit negative cache without waiting on unpack slot")
            .unwrap()
            .err()
            .expect("second contract_home must still fail");
        let WebSocketApiError::InvalidParam {
            error_cause: second_cause,
        } = second_err
        else {
            panic!("expected InvalidParam on replay, got {second_err:?}");
        };
        assert_eq!(second_cause, first_cause);

        drop(log_guard);
        let captured = logs.lock().unwrap();
        let warn_count = captured
            .iter()
            .filter(|line| line.starts_with("WARN ") && line.contains("web archive not unpacked:"))
            .count();
        let error_count = captured
            .iter()
            .filter(|line| line.starts_with("ERROR ") && line.contains("web archive not unpacked:"))
            .count();
        let debug_skips = captured
            .iter()
            .filter(|line| {
                line.starts_with("DEBUG ")
                    && line.contains("web archive unpack skipped (negatively cached state hash)")
            })
            .count();
        assert_eq!(warn_count, 1, "UnpackingError must WARN once: {captured:?}");
        assert_eq!(
            error_count, 0,
            "UnpackingError must not log ERROR: {captured:?}"
        );
        assert_eq!(debug_skips, 1, "replay must log DEBUG skip: {captured:?}");
    }

    #[test]
    fn unpack_negative_cache_evicts_lru_at_capacity() {
        let mut neg = UnpackNegativeCache::default();
        let mut ids = Vec::new();
        for i in 0..=MAX_NEGATIVE_UNPACK_ENTRIES {
            let mut b = [0u8; 32];
            b[0..8].copy_from_slice(&(i as u64).to_be_bytes());
            ids.push(ContractInstanceId::new(b));
        }
        let h = [0xAAu8; 32];
        let wrong_h = [0xBBu8; 32];
        for id in &ids[..MAX_NEGATIVE_UNPACK_ENTRIES] {
            neg.insert(*id, h, Arc::from("refused"));
        }
        // Wrong-hash miss on ids[0] must NOT promote ids[0] in the LRU (peek guard).
        assert!(neg.get(&ids[0], &wrong_h).is_none());
        neg.insert(ids[MAX_NEGATIVE_UNPACK_ENTRIES], h, Arc::from("newest"));
        assert!(
            neg.get(&ids[0], &h).is_none(),
            "wrong-hash miss must not have promoted ids[0]; ids[0] should be evicted as LRU"
        );
        assert!(neg.get(&ids[1], &h).is_some(), "ids[1] remains cached");

        // Now ids[1] was touched (promoted), so ids[2] is LRU when inserting another key.
        let extra_id = ContractInstanceId::new([0xFFu8; 32]);
        neg.insert(extra_id, h, Arc::from("extra"));

        assert_eq!(neg.entries.len(), MAX_NEGATIVE_UNPACK_ENTRIES);
        assert!(
            neg.get(&ids[1], &h).is_some(),
            "matching-hash hit must promote entry so it survives eviction"
        );
        assert!(
            neg.get(&ids[2], &h).is_none(),
            "unaccessed LRU entry must be evicted at capacity"
        );
        assert!(neg.get(&extra_id, &h).is_some(), "newest entry inserted");
    }
}

/// Shared contract fetches (#6639): a reload, or any concurrent request for the
/// same contract, attaches to the GET already in flight, and the wait follows
/// the transfer's progress instead of a fixed 30 s.
///
/// These drive the real `ensure_contract_cached` against a scripted node, with
/// paused time. Each test uses its own cache and contract id, so none shares
/// the in-flight map, the progress cells or the disk.
#[cfg(test)]
mod shared_fetch_tests {
    use super::*;
    use crate::client_events::ClientId;
    use crate::util::get_progress::{
        AssemblyProgress, NodeKey, ProgressRegistration, with_progress_scope,
    };
    use tokio::sync::mpsc::{Receiver, Sender};

    fn fresh_cache() -> (WebappCache, tempfile::TempDir) {
        static NEXT_NODE: std::sync::atomic::AtomicUsize =
            std::sync::atomic::AtomicUsize::new(1 << 20);
        let dir = tempfile::tempdir().expect("cache root");
        let cache = WebappCache::with_root(dir.path().to_path_buf());
        // Each test is its own node: the progress map is process-wide.
        cache.set_node_key_for_test(NodeKey::for_test(
            NEXT_NODE.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        ));
        (cache, dir)
    }

    /// The reports the GET driver makes for `client`'s GET: what an assembly
    /// running in the scope `start_client_get` sets up would call. Fails if the
    /// gateway fetch did not register a cell under its client id before
    /// sending the GET.
    async fn report_for(cache: &WebappCache, client: ClientId) -> AssemblyProgress {
        let node = *cache.node_key.get().expect("fresh_cache sets the node");
        with_progress_scope(node, client, async {
            AssemblyProgress::for_current_scope()
                .expect("the gateway fetch must register a progress cell for its client")
        })
        .await
    }

    fn contract_id(n: u8) -> ContractInstanceId {
        ContractInstanceId::new([n; 32])
    }

    fn request_channel_of(capacity: usize) -> (HttpClientApiRequest, Receiver<ClientConnection>) {
        let (tx, rx) = tokio::sync::mpsc::channel::<ClientConnection>(capacity);
        (HttpClientApiRequest::from_sender(tx), rx)
    }

    fn request_channel() -> (HttpClientApiRequest, Receiver<ClientConnection>) {
        request_channel_of(16)
    }

    /// One scripted fetch: the channel replies go on, and the client the node
    /// assigned (the key the GET driver would report progress under).
    struct Fetch {
        callbacks: Sender<HostCallbackResult>,
        client: ClientId,
    }

    /// Plays the node's side of one fetch up to and including the `Get`.
    async fn accept_get(rx: &mut Receiver<ClientConnection>) -> Fetch {
        let callbacks = loop {
            match rx.recv().await.expect("a fetch must open a connection") {
                ClientConnection::NewConnection { callbacks, .. } => break callbacks,
                // A finished fetch releases its transient client.
                ClientConnection::Request { req, .. }
                    if matches!(req.as_ref(), ClientRequest::Disconnect { .. }) => {}
                other => panic!("expected NewConnection, got: {other:?}"),
            }
        };
        let client = ClientId::next();
        callbacks
            .try_send(HostCallbackResult::NewId { id: client })
            .expect("callback receiver live");
        match rx.recv().await.expect("Get must follow NewConnection") {
            ClientConnection::Request { req, .. } => assert!(
                matches!(
                    req.as_ref(),
                    ClientRequest::ContractOp(ContractRequest::Get { .. })
                ),
                "expected Get, got: {req:?}"
            ),
            other => panic!("expected Get request, got: {other:?}"),
        }
        Fetch { callbacks, client }
    }

    /// Plays the node for `n` fetches running at once, whose handshakes
    /// interleave: replies to each `NewConnection`, and returns once every
    /// fetch's `Get` has arrived.
    async fn accept_gets(rx: &mut Receiver<ClientConnection>, n: usize) -> Vec<Fetch> {
        let mut pending: Vec<(ClientId, Sender<HostCallbackResult>)> = Vec::new();
        let mut ready = Vec::new();
        while ready.len() < n {
            match rx.recv().await.expect("node channel open") {
                ClientConnection::NewConnection { callbacks, .. } => {
                    let client = ClientId::next();
                    callbacks
                        .try_send(HostCallbackResult::NewId { id: client })
                        .expect("callback receiver live");
                    pending.push((client, callbacks));
                }
                ClientConnection::Request { client_id, req, .. }
                    if matches!(
                        req.as_ref(),
                        ClientRequest::ContractOp(ContractRequest::Get { .. })
                    ) =>
                {
                    let at = pending.iter().position(|(c, _)| *c == client_id).unwrap();
                    let (client, callbacks) = pending.remove(at);
                    ready.push(Fetch { callbacks, client });
                }
                // A finished fetch releasing its client.
                ClientConnection::Request { .. } => {}
            }
        }
        ready
    }

    /// [`accept_gets`] that fails the test instead of hanging when a fetch
    /// never arrives (a regression that serialized or shared the fetches).
    async fn accept_gets_within(rx: &mut Receiver<ClientConnection>, n: usize) -> Vec<Fetch> {
        tokio::time::timeout(Duration::from_secs(5), accept_gets(rx, n))
            .await
            .expect("every fetch must reach the node")
    }

    /// Answers with `contract: None`, which the gateway maps to
    /// `MissingContract`: a terminal outcome that needs no archive on disk.
    fn answer_missing(callbacks: &Sender<HostCallbackResult>, id: ContractInstanceId) {
        callbacks
            .try_send(HostCallbackResult::Result {
                id: ClientId::next(),
                result: Ok(HostResponse::ContractResponse(
                    ContractResponse::GetResponse {
                        key: ContractKey::from_id_and_code(id, CodeHash::new([2u8; 32])),
                        contract: None,
                        state: WrappedState::new(Vec::new()),
                    },
                )),
                delegate_origin: None,
            })
            .expect("callback receiver live for GetResponse");
    }

    /// True when the node was sent nothing further. Waits long enough, in
    /// paused time, for any second fetch to have been issued.
    async fn no_second_fetch(rx: &mut Receiver<ClientConnection>) -> bool {
        tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .is_err()
    }

    fn is_missing(result: &Result<(), WebSocketApiError>) -> bool {
        matches!(result, Err(WebSocketApiError::MissingContract { .. }))
    }

    fn is_timeout(result: &Result<(), WebSocketApiError>) -> bool {
        matches!(
            result,
            Err(WebSocketApiError::AxumError {
                error: ErrorKind::RequestError(RequestError::Timeout)
            })
        )
    }

    /// Requests an app whose older copy is unpacked on disk and due for a
    /// refresh. Its GET fails with an `OperationError`, after the driver noted
    /// an interrupted download if `interrupted`. Returns the page served.
    async fn page_for_a_failed_get(n: u8, interrupted: bool) -> axum::response::Response {
        let (cache, _dir) = fresh_cache();
        let id = contract_id(n);
        let (sender, mut rx) = request_channel();
        std::fs::create_dir_all(cache.entry_dir(&id)).unwrap();
        std::fs::write(cache.entry_dir(&id).join("index.html"), "older copy").unwrap();
        std::fs::write(cache.hash_path(&id), 0u64.to_be_bytes()).unwrap();
        let request = {
            let cache = cache.clone();
            tokio::spawn(async move {
                serve_sandbox_content(id.to_string(), ApiVersion::V1, None, sender, &cache)
                    .await
                    .map(IntoResponse::into_response)
                    .unwrap_or_else(IntoResponse::into_response)
            })
        };
        let fetch = accept_get(&mut rx).await;
        if interrupted {
            let node = *cache.node_key.get().unwrap();
            with_progress_scope(node, fetch.client, async {
                crate::util::get_progress::note_download_interrupted();
            })
            .await;
        }
        fetch
            .callbacks
            .try_send(HostCallbackResult::Result {
                id: fetch.client,
                result: Err(ErrorKind::OperationError {
                    cause: "the same text either way".into(),
                }
                .into()),
                delegate_origin: None,
            })
            .expect("callback receiver live");
        request.await.unwrap()
    }

    /// An interrupted download used to be a plain 500. Nor is the older copy
    /// served as if it were current.
    #[tokio::test(start_paused = true)]
    async fn an_interrupted_download_serves_the_retry_page() {
        let response = page_for_a_failed_get(0xD1, true).await;
        assert_eq!(
            response.status(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE
        );
        let headers = response.headers();
        assert!(headers.contains_key(axum::http::header::RETRY_AFTER));
        assert_eq!(headers[axum::http::header::CACHE_CONTROL], "no-store");
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body = String::from_utf8_lossy(&body);
        assert!(body.contains(r#"<meta http-equiv="refresh""#), "{body}");
    }

    /// The same error without the driver's note (a banned contract, a corrupt
    /// payload) must not reload forever.
    #[tokio::test(start_paused = true)]
    async fn a_terminal_get_failure_does_not_serve_the_retry_page() {
        let response = page_for_a_failed_get(0xD2, false).await;
        assert_eq!(
            response.status(),
            axum::http::StatusCode::INTERNAL_SERVER_ERROR
        );
        assert!(
            !response
                .headers()
                .contains_key(axum::http::header::RETRY_AFTER)
        );
    }

    fn spawn_request(
        id: ContractInstanceId,
        sender: &HttpClientApiRequest,
        cache: &WebappCache,
    ) -> tokio::task::JoinHandle<Result<(), WebSocketApiError>> {
        let (sender, cache) = (sender.clone(), cache.clone());
        tokio::spawn(async move { ensure_contract_cached(id, &sender, None, &cache).await })
    }

    /// The bug: every request for a contract started its own network GET.
    #[tokio::test(start_paused = true)]
    async fn concurrent_requests_for_one_contract_share_one_get() {
        let (cache, _dir) = fresh_cache();
        let id = contract_id(0xA1);
        let (sender, mut rx) = request_channel();

        let callers: Vec<_> = (0..3).map(|_| spawn_request(id, &sender, &cache)).collect();

        let fetch = accept_get(&mut rx).await;
        assert!(
            no_second_fetch(&mut rx).await,
            "three requests for one contract must produce one network GET"
        );
        answer_missing(&fetch.callbacks, id);

        for caller in callers {
            let result = caller.await.unwrap();
            assert!(
                is_missing(&result),
                "every caller gets the outcome: {result:?}"
            );
        }
        assert_eq!(cache.inflight_fetches.len(), 0, "the entry must be removed");
    }

    /// The traced failure: the first request gave up at the retry page, and the
    /// reload started a second GET. The reload must find the first running.
    #[tokio::test(start_paused = true)]
    async fn reload_after_the_first_request_leaves_attaches_to_the_running_get() {
        let (cache, _dir) = fresh_cache();
        let id = contract_id(0xA2);
        let (sender, mut rx) = request_channel();

        let first = spawn_request(id, &sender, &cache);
        let fetch = accept_get(&mut rx).await;

        // The first requester goes away (browser abort / handler dropped).
        first.abort();
        first
            .await
            .expect_err("an aborted task reports cancellation");
        assert_eq!(
            cache.inflight_fetches.len(),
            1,
            "the fetch must outlive the request that started it"
        );

        let reload = spawn_request(id, &sender, &cache);
        assert!(
            no_second_fetch(&mut rx).await,
            "the reload must attach, not start a second GET"
        );
        answer_missing(&fetch.callbacks, id);
        assert!(is_missing(&reload.await.unwrap()));
        assert_eq!(cache.inflight_fetches.len(), 0);
    }

    /// A transfer that is still receiving fragments is not stalled, however
    /// long it runs.
    #[tokio::test(start_paused = true)]
    async fn a_slow_fetch_that_keeps_progressing_is_not_cut_off_at_30s() {
        let (cache, _dir) = fresh_cache();
        let id = contract_id(0xA3);
        let (sender, mut rx) = request_channel();
        let caller = spawn_request(id, &sender, &cache);
        let fetch = accept_get(&mut rx).await;

        // 90 s of steady fragments, three times the old fixed wait.
        let guard = report_for(&cache, fetch.client).await;
        for fragments in 1..=9 {
            tokio::time::sleep(Duration::from_secs(10)).await;
            guard.observe(fragments * 100);
        }
        answer_missing(&fetch.callbacks, id);
        drop(guard);

        let result = caller.await.unwrap();
        assert!(
            is_missing(&result),
            "a progressing fetch must complete, not time out: {result:?}"
        );
    }

    /// The stall timer counts from the LAST progress, not from the start: a
    /// fetch with fragments at 25 s and 50 s is alive at 70 s, though 30 s have
    /// long passed since it began.
    #[tokio::test(start_paused = true)]
    async fn the_stall_timer_counts_from_the_last_progress() {
        let (cache, _dir) = fresh_cache();
        let id = contract_id(0xA6);
        let (sender, mut rx) = request_channel();
        let caller = spawn_request(id, &sender, &cache);
        let fetch = accept_get(&mut rx).await;

        let guard = report_for(&cache, fetch.client).await;
        tokio::time::sleep(Duration::from_secs(25)).await;
        guard.observe(100);
        tokio::time::sleep(Duration::from_secs(25)).await;
        guard.observe(200);
        tokio::time::sleep(Duration::from_secs(20)).await; // 70 s in, 20 s since progress
        answer_missing(&fetch.callbacks, id);

        let result = caller.await.unwrap();
        assert!(
            is_missing(&result),
            "must not be cut at 30 s or 55 s: {result:?}"
        );
    }

    /// Another client's GET of the same contract must neither keep this fetch
    /// alive nor mask its stall.
    #[tokio::test(start_paused = true)]
    async fn another_clients_progress_does_not_keep_a_stalled_fetch_alive() {
        let (cache, _dir) = fresh_cache();
        let id = contract_id(0xA7);
        let (sender, mut rx) = request_channel();
        let started = tokio::time::Instant::now();
        let caller = spawn_request(id, &sender, &cache);
        let fetch = accept_get(&mut rx).await;

        let stranger_client = ClientId::next();
        let node = *cache.node_key.get().unwrap();
        let _stranger_cell = ProgressRegistration::register(node, stranger_client).unwrap();
        let stranger = with_progress_scope(node, stranger_client, async {
            AssemblyProgress::for_current_scope().unwrap()
        })
        .await;
        let ticker = tokio::spawn(async move {
            for fragments in 1..=20 {
                tokio::time::sleep(Duration::from_secs(5)).await;
                stranger.observe(fragments * 10);
            }
        });

        let result = caller.await.unwrap();
        assert!(is_timeout(&result), "{result:?}");
        assert!(
            started.elapsed() < Duration::from_secs(35),
            "the fetch's own stall decides, waited {:?}",
            started.elapsed()
        );
        ticker.abort();
        drop(fetch);
    }

    /// A fetch that has genuinely stalled still ends in the retry page, and
    /// leaves nothing behind for the next request to adopt.
    #[tokio::test(start_paused = true)]
    async fn a_stalled_fetch_times_out_and_cleans_up() {
        let (cache, _dir) = fresh_cache();
        let id = contract_id(0xA4);
        let (sender, mut rx) = request_channel();
        let started = tokio::time::Instant::now();
        let caller = spawn_request(id, &sender, &cache);
        let fetch = accept_get(&mut rx).await;

        // Fragments arrive for a while, then stop.
        let guard = report_for(&cache, fetch.client).await;
        guard.observe(100);
        tokio::time::sleep(Duration::from_secs(20)).await;
        guard.observe(200);

        let result = caller.await.unwrap();
        let waited = started.elapsed();
        assert!(
            is_timeout(&result),
            "a stall must give the retry page: {result:?}"
        );
        assert!(
            waited >= Duration::from_secs(50) && waited < Duration::from_secs(60),
            "stall is 30 s after the LAST fragment (at 20 s), waited {waited:?}"
        );
        assert_eq!(
            cache.inflight_fetches.len(),
            0,
            "a stall must remove the entry"
        );

        // The next request starts a fresh GET rather than adopting the dead one.
        let again = spawn_request(id, &sender, &cache);
        let second = accept_get(&mut rx).await;
        answer_missing(&second.callbacks, id);
        assert!(is_missing(&again.await.unwrap()));
        drop((guard, fetch));
    }

    /// The gap between retry attempts, and the store after the last assembly,
    /// report no fragments. They count from the moment the assembly ended, so a
    /// long transfer is not judged against its start time.
    #[tokio::test(start_paused = true)]
    async fn the_gap_after_an_assembly_is_not_judged_from_the_fetch_start() {
        let (cache, _dir) = fresh_cache();
        let id = contract_id(0xA8);
        let (sender, mut rx) = request_channel();
        let caller = spawn_request(id, &sender, &cache);
        let fetch = accept_get(&mut rx).await;

        let guard = report_for(&cache, fetch.client).await;
        for fragments in 1..=8 {
            tokio::time::sleep(Duration::from_secs(10)).await;
            guard.observe(fragments * 100);
        }
        drop(guard); // assembly ends at 80 s; the store takes 20 s more
        tokio::time::sleep(Duration::from_secs(20)).await;
        answer_missing(&fetch.callbacks, id);

        let result = caller.await.unwrap();
        assert!(
            is_missing(&result),
            "100 s after the start is not a stall: {result:?}"
        );
    }

    /// One request never holds past its own ceiling, but the fetch it was
    /// waiting on keeps running for the reload.
    #[tokio::test(start_paused = true)]
    async fn a_request_gives_up_at_its_ceiling_while_the_fetch_runs_on() {
        let (cache, _dir) = fresh_cache();
        let id = contract_id(0xA5);
        let (sender, mut rx) = request_channel();
        let first = spawn_request(id, &sender, &cache);
        let fetch = accept_get(&mut rx).await;

        let guard = report_for(&cache, fetch.client).await;
        let ticker = tokio::spawn(async move {
            for fragments in 1..=40 {
                tokio::time::sleep(Duration::from_secs(10)).await;
                guard.observe(fragments * 100);
            }
        });

        let result = first.await.unwrap();
        assert!(
            is_timeout(&result),
            "the request must hit its ceiling: {result:?}"
        );
        assert_eq!(
            cache.inflight_fetches.len(),
            1,
            "the progressing fetch must keep its entry"
        );

        let reload = spawn_request(id, &sender, &cache);
        assert!(no_second_fetch(&mut rx).await, "the reload must attach");
        answer_missing(&fetch.callbacks, id);
        assert!(is_missing(&reload.await.unwrap()));
        ticker.abort();
    }

    /// A trickle that never stops is cut at the fetch ceiling even though no
    /// waiter is left, and the client is released.
    #[tokio::test(start_paused = true)]
    async fn the_fetch_ceiling_ends_a_fetch_that_never_stalls() {
        let (cache, _dir) = fresh_cache();
        let id = contract_id(0xA9);
        let (sender, mut rx) = request_channel();
        let started = tokio::time::Instant::now();
        let first = spawn_request(id, &sender, &cache);
        let fetch = accept_get(&mut rx).await;
        let guard = report_for(&cache, fetch.client).await;
        let ticker = tokio::spawn(async move {
            for fragments in 1..=100 {
                tokio::time::sleep(Duration::from_secs(10)).await;
                guard.observe(fragments);
            }
        });

        // The only waiter leaves at its own ceiling; nobody is left.
        assert!(is_timeout(&first.await.unwrap()));
        assert_eq!(cache.inflight_fetches.len(), 1);

        let released = tokio::time::timeout(Duration::from_secs(700), rx.recv())
            .await
            .expect("the ceiling must end the fetch")
            .expect("channel open");
        assert!(matches!(
            &released,
            ClientConnection::Request { req, .. }
                if matches!(req.as_ref(), ClientRequest::Disconnect { .. })
        ));
        let at = started.elapsed();
        assert!(
            at >= FETCH_CEILING && at < FETCH_CEILING + Duration::from_secs(30),
            "ended at {at:?}, ceiling is {FETCH_CEILING:?}"
        );
        assert_eq!(cache.inflight_fetches.len(), 0);
        ticker.abort();
        drop(fetch);
    }

    /// A wedged node (the request channel never drained) must not hold the
    /// entry, the waiters or the permit behind a blocked `Disconnect`.
    #[tokio::test(start_paused = true)]
    async fn a_blocked_disconnect_does_not_hold_the_outcome_or_the_entry() {
        let (cache, _dir) = fresh_cache();
        let id = contract_id(0xAA);
        // Capacity 1: the Get fills the channel once the node stops reading.
        let (sender, mut rx) = request_channel_of(1);
        let lane = Arc::new(Semaphore::new(1));
        let slot = lane.clone().try_acquire_owned().unwrap();
        let caller = {
            let (sender, cache) = (sender.clone(), cache.clone());
            tokio::spawn(async move {
                ensure_contract_cached_holding(
                    id,
                    &sender,
                    None,
                    &cache,
                    FetchHold {
                        speculative_slot: Some(slot),
                        ..Default::default()
                    },
                )
                .await
            })
        };
        let callbacks = match rx.recv().await.unwrap() {
            ClientConnection::NewConnection { callbacks, .. } => callbacks,
            other => panic!("expected NewConnection, got: {other:?}"),
        };
        callbacks
            .try_send(HostCallbackResult::NewId {
                id: ClientId::next(),
            })
            .unwrap();
        // The node never reads the Get (it sits in the channel), answers
        // anyway, and never reads the Disconnect behind it.
        answer_missing(&callbacks, id);

        let started = tokio::time::Instant::now();
        let result = caller.await.unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "the outcome must not wait out the blocked Disconnect, waited {:?}",
            started.elapsed()
        );
        assert!(
            is_missing(&result),
            "outcome must not wait on the Disconnect: {result:?}"
        );
        assert_eq!(
            cache.inflight_fetches.len(),
            0,
            "entry must not wait on it either"
        );

        // The blocked Disconnect is cut off at its bound; then the permit returns.
        tokio::time::sleep(PRESENCE_QUERY_TIMEOUT + Duration::from_secs(1)).await;
        assert_eq!(lane.available_permits(), 1, "the permit must return");
        drop(rx);
    }

    /// A node that never answers the handshake cannot pin the fetch.
    #[tokio::test(start_paused = true)]
    async fn a_node_that_never_assigns_a_client_fails_the_fetch() {
        let (cache, _dir) = fresh_cache();
        let id = contract_id(0xAB);
        let (sender, mut rx) = request_channel();
        let caller = spawn_request(id, &sender, &cache);
        let _conn = rx.recv().await.expect("NewConnection");
        let result = caller.await.unwrap();
        assert!(
            matches!(result, Err(WebSocketApiError::NodeError { .. })),
            "{result:?}"
        );
        assert_eq!(cache.inflight_fetches.len(), 0);
    }

    /// Past the cap, callers fetch unshared: exactly one extra GET each, and
    /// the map does not grow.
    #[tokio::test(start_paused = true)]
    async fn a_full_map_falls_back_to_an_unshared_fetch() {
        let (cache, _dir) = fresh_cache();
        let mut roles = Vec::new();
        for n in 0..MAX_INFLIGHT_FETCHES {
            let role = cache
                .inflight_fetches
                .attach(ContractInstanceId::new([n as u8; 32]));
            assert!(matches!(role, FetchRole::Leader { .. }));
            roles.push(role);
        }
        let id = contract_id(0xFF);
        let (sender, mut rx) = request_channel();
        let first = spawn_request(id, &sender, &cache);
        let second = spawn_request(id, &sender, &cache);
        let [fetch_a, fetch_b]: [Fetch; 2] = accept_gets_within(&mut rx, 2)
            .await
            .try_into()
            .ok()
            .unwrap();
        assert_eq!(cache.inflight_fetches.len(), MAX_INFLIGHT_FETCHES);
        answer_missing(&fetch_a.callbacks, id);
        answer_missing(&fetch_b.callbacks, id);
        assert!(is_missing(&first.await.unwrap()));
        assert!(is_missing(&second.await.unwrap()));
        drop(roles);
    }

    /// A fetch bound to an auth token is the caller's own connection and is
    /// never shared.
    #[tokio::test(start_paused = true)]
    async fn a_fetch_with_an_assigned_token_is_not_shared() {
        let (cache, _dir) = fresh_cache();
        let id = contract_id(0xAC);
        let (sender, mut rx) = request_channel();
        let spawn_with_token = || {
            let (sender, cache) = (sender.clone(), cache.clone());
            tokio::spawn(async move {
                ensure_contract_cached(id, &sender, Some((AuthToken::generate(), id)), &cache).await
            })
        };
        let (a, b) = (spawn_with_token(), spawn_with_token());
        let [fetch_a, fetch_b]: [Fetch; 2] = accept_gets_within(&mut rx, 2)
            .await
            .try_into()
            .ok()
            .unwrap();
        assert_eq!(
            cache.inflight_fetches.len(),
            0,
            "tokened fetches are not shared"
        );
        answer_missing(&fetch_a.callbacks, id);
        answer_missing(&fetch_b.callbacks, id);
        assert!(is_missing(&a.await.unwrap()));
        assert!(is_missing(&b.await.unwrap()));
    }

    /// A leader that dies without publishing wakes its followers with a
    /// transient error and leaves no entry.
    #[tokio::test(start_paused = true)]
    async fn a_leader_that_dies_wakes_followers_and_clears_the_map() {
        let (cache, _dir) = fresh_cache();
        let id = contract_id(0xAD);
        let FetchRole::Leader { done, rx, guard } = cache.inflight_fetches.attach(id) else {
            panic!("first attach must lead");
        };
        let FetchRole::Follower(follower_rx) = cache.inflight_fetches.attach(id) else {
            panic!("second attach must follow");
        };
        let follower = tokio::spawn(await_shared_fetch_until(
            follower_rx,
            tokio::time::Instant::now() + SHARED_FETCH_MAX_WAIT,
        ));
        // The leader task panics: its guard and sender are dropped unpublished.
        drop((done, guard));
        let result = follower.await.unwrap();
        assert!(
            matches!(
                result,
                Err(WebSocketApiError::AxumError {
                    error: ErrorKind::ChannelClosed
                })
            ),
            "{result:?}"
        );
        assert_eq!(cache.inflight_fetches.len(), 0);
        drop(rx);
    }

    /// A follower runs no fetch, so it returns its speculative permit at once.
    #[tokio::test(start_paused = true)]
    async fn a_follower_returns_its_permit_at_once() {
        let (cache, _dir) = fresh_cache();
        let id = contract_id(0xAE);
        let (sender, mut rx) = request_channel();
        let leader = spawn_request(id, &sender, &cache);
        let fetch = accept_get(&mut rx).await;

        let lane = Arc::new(Semaphore::new(1));
        let slot = lane.clone().try_acquire_owned().unwrap();
        let follower = {
            let (sender, cache) = (sender.clone(), cache.clone());
            tokio::spawn(async move {
                ensure_contract_cached_holding(
                    id,
                    &sender,
                    None,
                    &cache,
                    FetchHold {
                        speculative_slot: Some(slot),
                        ..Default::default()
                    },
                )
                .await
            })
        };
        tokio::task::yield_now().await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(
            lane.available_permits(),
            1,
            "a follower must not hold a permit while it waits"
        );
        answer_missing(&fetch.callbacks, id);
        assert!(is_missing(&leader.await.unwrap()));
        assert!(is_missing(&follower.await.unwrap()));
    }

    /// `no_second_fetch` for tests on the real clock.
    /// A real-clock await that fails the test instead of hanging it when a
    /// regression leaves the future pending.
    async fn within<T>(fut: impl std::future::Future<Output = T>) -> T {
        tokio::time::timeout(Duration::from_secs(10), fut)
            .await
            .expect("must finish; a regression here would otherwise hang the test")
    }

    /// A real contract and its state, whose `GetResponse` the unpack step
    /// accepts without writing anything when the cache already holds the
    /// state's hash. `seed` varies the id.
    fn warm_contract(
        cache: &WebappCache,
        seed: u8,
    ) -> (ContractContainer, WrappedState, ContractInstanceId) {
        let contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            Arc::new(ContractCode::from(vec![seed, 2, 3, 4])),
            Parameters::from(vec![seed]),
        )));
        let id = *contract.key().id();
        let state = WrappedState::new(vec![seed; 3]);
        std::fs::create_dir_all(cache.hash_path(&id).parent().unwrap()).unwrap();
        std::fs::write(
            cache.hash_path(&id),
            hash_state(state.as_ref()).to_be_bytes(),
        )
        .unwrap();
        (contract, state, id)
    }

    fn answer_found(
        callbacks: &Sender<HostCallbackResult>,
        contract: &ContractContainer,
        state: &WrappedState,
    ) {
        callbacks
            .try_send(HostCallbackResult::Result {
                id: ClientId::next(),
                result: Ok(HostResponse::ContractResponse(
                    ContractResponse::GetResponse {
                        key: contract.key(),
                        contract: Some(contract.clone()),
                        state: state.clone(),
                    },
                )),
                delegate_origin: None,
            })
            .expect("callback receiver live for GetResponse");
    }

    async fn no_second_fetch_real(rx: &mut Receiver<ClientConnection>) -> bool {
        tokio::time::timeout(Duration::from_millis(300), rx.recv())
            .await
            .is_err()
    }

    /// A request for a contract already being fetched needs no permit, so a
    /// full lane cannot refuse the reload (#6639 under load).
    ///
    /// Real clock: the refresh path stats the filesystem, and a paused clock
    /// auto-advances while that blocking call is pending.
    #[tokio::test]
    async fn a_reload_attaches_even_when_the_speculative_lane_is_full() {
        let (cache, _dir) = fresh_cache();
        let id = contract_id(0xAF);
        let (sender, mut rx) = request_channel();
        let leader = spawn_request(id, &sender, &cache);
        let fetch = within(accept_get(&mut rx)).await;

        let lane = Semaphore::new(0);
        lane.close();
        let full = WebappCache {
            speculative_fetches: Arc::new(lane),
            ..cache.clone()
        };
        let reload = {
            let sender = sender.clone();
            tokio::spawn(async move { refresh_cache_if_due(id, &sender, &full).await })
        };
        assert!(no_second_fetch_real(&mut rx).await, "no new GET");
        answer_missing(&fetch.callbacks, id);
        assert!(is_missing(&within(leader).await.unwrap()));
        let reloaded = within(reload).await.unwrap();
        assert!(
            is_missing(&reloaded),
            "the reload must attach and get the fetch's outcome, not 'lane full': {reloaded:?}"
        );
    }

    /// The refresh lock is held across a fetch's whole wait by the request that
    /// started it. A request for the same contract must attach to that fetch
    /// without queuing on the lock, or each queued request would then start its
    /// own wait behind the last.
    #[tokio::test]
    async fn a_refresh_attaches_to_a_running_fetch_without_the_refresh_lock() {
        let (cache, _dir) = fresh_cache();
        let id = contract_id(0xB0);
        let (sender, mut rx) = request_channel();
        let leader = spawn_request(id, &sender, &cache);
        let fetch = within(accept_get(&mut rx)).await;

        let _held = acquire_refresh_lock(&id).await;
        let follower = {
            let (sender, cache) = (sender.clone(), cache.clone());
            tokio::spawn(async move { refresh_cache_if_due(id, &sender, &cache).await })
        };
        assert!(no_second_fetch_real(&mut rx).await, "no new GET");
        answer_missing(&fetch.callbacks, id);
        assert!(is_missing(&within(leader).await.unwrap()));
        let result = tokio::time::timeout(Duration::from_secs(5), follower)
            .await
            .expect("the follower must not wait on the held refresh lock")
            .unwrap();
        assert!(is_missing(&result), "{result:?}");
    }

    /// A request queued on the refresh lock is held to one request wait, not
    /// to however long the holder takes.
    #[tokio::test(start_paused = true)]
    async fn a_request_queued_on_the_refresh_lock_gives_up_at_its_deadline() {
        let (cache, _dir) = fresh_cache();
        let id = contract_id(0xB1);
        let (sender, _rx) = request_channel();
        let _held = acquire_refresh_lock(&id).await;
        let started = tokio::time::Instant::now();
        let queued = {
            let (sender, cache) = (sender.clone(), cache.clone());
            tokio::spawn(async move { refresh_cache_if_due(id, &sender, &cache).await })
        };
        let result = queued.await.unwrap();
        assert!(is_timeout(&result), "{result:?}");
        let waited = started.elapsed();
        assert!(
            waited >= SHARED_FETCH_MAX_WAIT
                && waited < SHARED_FETCH_MAX_WAIT + Duration::from_secs(5),
            "waited {waited:?}"
        );
    }

    /// A request that queued on the refresh lock while a fetch started must
    /// attach to it AFTER releasing the lock: holding the lock across the wait
    /// would stack one wait per queued request.
    #[tokio::test]
    async fn a_request_queued_on_the_lock_attaches_to_a_fetch_started_meanwhile() {
        let (cache, _dir) = fresh_cache();
        let id = contract_id(0xB3);
        let (sender, mut rx) = request_channel();

        let held = acquire_refresh_lock(&id).await;
        let queued = {
            let (sender, cache) = (sender.clone(), cache.clone());
            tokio::spawn(async move { refresh_cache_if_due(id, &sender, &cache).await })
        };
        // It is queued on the lock: it has started no fetch of its own.
        assert!(no_second_fetch_real(&mut rx).await, "queued, not fetching");

        // Someone else starts the fetch while it waits.
        let leader = spawn_request(id, &sender, &cache);
        let fetch = within(accept_get(&mut rx)).await;
        drop(held);

        // The queued request attaches (no second GET) and has let the lock go:
        // the lock is free while the fetch is still unanswered.
        assert!(
            no_second_fetch_real(&mut rx).await,
            "attached, not fetching"
        );
        drop(within(acquire_refresh_lock(&id)).await);

        answer_missing(&fetch.callbacks, id);
        assert!(is_missing(&within(leader).await.unwrap()));
        let attached = within(queued).await.unwrap();
        assert!(is_missing(&attached), "{attached:?}");
    }

    /// A refresh that attached to a fetch someone else started records the
    /// success the same way the request that ran it would: the refresh timer
    /// (so the next request is not due) and the access.
    #[tokio::test]
    async fn an_attached_refresh_records_the_timer_and_the_access() {
        let (cache, _dir) = fresh_cache();
        let (contract, state, id) = warm_contract(&cache, 0xB4);
        CONTRACT_CACHE_REFRESH.remove(&id);
        let (sender, mut rx) = request_channel();

        let leader = spawn_request(id, &sender, &cache);
        let fetch = within(accept_get(&mut rx)).await;
        let attached = {
            let (sender, cache) = (sender.clone(), cache.clone());
            tokio::spawn(async move { refresh_cache_if_due(id, &sender, &cache).await })
        };
        assert!(
            no_second_fetch_real(&mut rx).await,
            "attached, not fetching"
        );
        assert!(!cache_reconciled_recently(&id), "nothing recorded yet");
        let accessed_before = WEBAPP_CACHE_ACCESS
            .get(&id)
            .expect("noted on entry")
            .last_access;
        tokio::time::sleep(Duration::from_millis(20)).await;

        answer_found(&fetch.callbacks, &contract, &state);
        within(leader).await.unwrap().expect("fetch succeeds");
        within(attached).await.unwrap().expect("attached succeeds");
        assert!(cache_reconciled_recently(&id), "refresh timer recorded");
        assert!(
            WEBAPP_CACHE_ACCESS.get(&id).unwrap().last_access > accessed_before,
            "access recorded again after the wait"
        );
        CONTRACT_CACHE_REFRESH.remove(&id);
    }

    /// A cold fetch that proves the contract absent is remembered by the
    /// fetch's own task, so it holds when the request that started the fetch
    /// is gone and only attached requests saw the outcome. The next cold
    /// request then replays the answer instead of fetching again.
    #[tokio::test]
    async fn a_terminal_absence_is_recorded_when_only_attached_requests_saw_it() {
        let (cache, _dir) = fresh_cache();
        let id = contract_id(0xB5);
        let (sender, mut rx) = request_channel();

        let starter = {
            let (sender, cache) = (sender.clone(), cache.clone());
            tokio::spawn(async move { refresh_cache_if_due(id, &sender, &cache).await })
        };
        let fetch = within(accept_get(&mut rx)).await;
        let attached = {
            let (sender, cache) = (sender.clone(), cache.clone());
            tokio::spawn(async move { refresh_cache_if_due(id, &sender, &cache).await })
        };
        assert!(
            no_second_fetch_real(&mut rx).await,
            "attached, not fetching"
        );
        // The request that started the fetch goes away without seeing it end.
        starter.abort();
        starter.await.expect_err("aborted");

        answer_missing(&fetch.callbacks, id);
        let result = within(attached).await.unwrap();
        assert!(is_missing(&result), "{result:?}");

        // The fetch's task records it just after publishing.
        within(async {
            while acquire_refresh_lock(&id)
                .await
                .cold_fetch_failed_recently(&id)
                .is_none()
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        let next = within(refresh_cache_if_due(id, &sender, &cache)).await;
        assert!(
            is_missing(&next),
            "the next cold request replays the absence: {next:?}"
        );
        // Releasing the client is all the node is sent after the first fetch.
        while let Ok(Some(msg)) = tokio::time::timeout(Duration::from_millis(300), rx.recv()).await
        {
            assert!(
                matches!(
                    &msg,
                    ClientConnection::Request { req, .. }
                        if matches!(req.as_ref(), ClientRequest::Disconnect { .. })
                ),
                "no second fetch: {msg:?}"
            );
        }
    }

    /// The request's one wait, however it spent the time before it started the
    /// fetch, also bounds a request that STARTS the fetch (the leader path), and
    /// one that attaches. The fetch runs on.
    #[tokio::test(start_paused = true)]
    async fn a_request_that_starts_or_joins_a_fetch_keeps_its_own_deadline() {
        let (cache, _dir) = fresh_cache();
        let id = contract_id(0xB6);
        let (sender, mut rx) = request_channel();
        let started = tokio::time::Instant::now();

        let leader = {
            let (sender, cache) = (sender.clone(), cache.clone());
            tokio::spawn(async move {
                ensure_contract_cached_holding(
                    id,
                    &sender,
                    None,
                    &cache,
                    FetchHold {
                        deadline: Some(started + Duration::from_secs(5)),
                        ..Default::default()
                    },
                )
                .await
            })
        };
        let _fetch = accept_get(&mut rx).await;
        let joiner = {
            let (sender, cache) = (sender.clone(), cache.clone());
            tokio::spawn(async move {
                ensure_contract_cached_holding(
                    id,
                    &sender,
                    None,
                    &cache,
                    FetchHold {
                        deadline: Some(started + Duration::from_secs(3)),
                        ..Default::default()
                    },
                )
                .await
            })
        };
        let joined = joiner.await.unwrap();
        assert!(is_timeout(&joined), "{joined:?}");
        assert_eq!(started.elapsed(), Duration::from_secs(3));
        let led = leader.await.unwrap();
        assert!(is_timeout(&led), "{led:?}");
        assert_eq!(
            started.elapsed(),
            Duration::from_secs(5),
            "the starter stops waiting at its deadline, not a fresh 120 s"
        );
        assert_eq!(cache.inflight_fetches.len(), 1, "the fetch runs on");
    }

    /// A node that stops reading mid-handshake (here: its channel is full when
    /// the fetch sends the GET) cannot hold the entry past `LEADER_BOUND`.
    #[tokio::test(start_paused = true)]
    async fn a_wedged_node_cannot_hold_the_fetch_past_the_leader_bound() {
        let (cache, _dir) = fresh_cache();
        let id = contract_id(0xB2);
        let (sender, mut rx) = request_channel_of(1);
        let started = tokio::time::Instant::now();
        let caller = spawn_request(id, &sender, &cache);
        let callbacks = match rx.recv().await.unwrap() {
            ClientConnection::NewConnection { callbacks, .. } => callbacks,
            other => panic!("expected NewConnection, got: {other:?}"),
        };
        // Fill the one slot so the GET send blocks, then assign the client.
        let client = ClientId::next();
        sender
            .send(DisconnectOnDrop::message(ClientId::next()))
            .await
            .unwrap();
        callbacks
            .try_send(HostCallbackResult::NewId { id: client })
            .unwrap();

        // The request leaves at its own ceiling; the fetch is still pinned.
        assert!(is_timeout(&caller.await.unwrap()));
        assert_eq!(
            cache.inflight_fetches.len(),
            1,
            "the fetch is wedged, not done"
        );

        tokio::time::sleep(LEADER_BOUND).await;
        assert_eq!(
            cache.inflight_fetches.len(),
            0,
            "LEADER_BOUND must end the fetch ({:?} in)",
            started.elapsed()
        );
        drop((rx, callbacks));
    }
}
