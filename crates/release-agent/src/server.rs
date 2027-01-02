use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use anyhow::Result;
use axum::{
    Extension, Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use semver::Version;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::announcer::Announcer;
use crate::auth::{HEADER_SIGNATURE, check_clock_skew, verify_signature};
use crate::config::Config;
use crate::github::{GitHubRateLimited, LatestSource};
use crate::updater::{InFlightGuard, Updater};
use crate::version::{ServiceHealthCache, VersionCache};

/// Cap on the request body for `POST /update`. The legitimate body is ~60
/// bytes (a small JSON object). 4 KiB is generous and rejects megabyte
/// floods before they reach HMAC verification.
const UPDATE_BODY_LIMIT_BYTES: usize = 4 * 1024;

/// Cap on `POST /announce/river`. River chat messages are typically
/// 100-500 bytes; 8 KiB leaves room for multi-line release notes while
/// still rejecting outright floods.
const ANNOUNCE_BODY_LIMIT_BYTES: usize = 8 * 1024;

/// Cap on announcement payload text. Prevents an authenticated client
/// from posting megabyte-sized "messages" that would still pass the
/// body limit at the HTTP layer.
const ANNOUNCE_MESSAGE_MAX_LEN: usize = 4 * 1024;

/// Retry policy for `LatestSource::fetch_latest()` inside `POST /update`.
///
/// GitHub's `/releases/latest` endpoint can lag behind a newly published
/// release by tens of seconds. Retrying a bounded number of times when
/// `latest < target` (or on a transient lookup error) absorbs brief CDN
/// propagation lag, while `max_elapsed` strictly caps the total lookup phase
/// so `max_elapsed (16s) + lock timeout (5s) + spawn probe (1s) = 22s` stays
/// well under the workflow's 30s curl `--max-time`.
///
/// Retries apply +/-20% jitter (matching `code-style.md` retry rules) and fail
/// fast without retrying when `target` is not strictly greater than `latest`
/// or when GitHub reports rate-limit exhaustion and the release page redirect
/// (the fallback inside `GitHubLatest`) gave no version either.
#[derive(Debug, Clone, Copy)]
pub struct LatestRetryPolicy {
    /// Total number of attempts (clamped to at least 1).
    pub max_attempts: usize,
    /// Base delay between consecutive retry attempts (+/-20% jitter applied).
    pub retry_delay: Duration,
    /// Total wall-clock budget for all `fetch_latest` attempts and sleeps combined.
    pub max_elapsed: Duration,
}

impl Default for LatestRetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 3,
            retry_delay: Duration::from_secs(2),
            max_elapsed: Duration::from_secs(16),
        }
    }
}

impl LatestRetryPolicy {
    /// Single-attempt policy with no retries (useful for fast deterministic tests).
    pub fn none() -> Self {
        Self {
            max_attempts: 1,
            retry_delay: Duration::ZERO,
            max_elapsed: Duration::from_secs(10),
        }
    }
}

/// Apply +/-20% jitter to `base` using stdlib's randomized `RandomState` hasher.
fn jittered_retry_delay(base: Duration, attempt: usize) -> Duration {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};

    let base_ms = base.as_millis();
    if base_ms == 0 {
        return Duration::ZERO;
    }
    let mut hasher = RandomState::new().build_hasher();
    hasher.write_usize(attempt);
    // Map hash to [800, 1200] permille (0.8x..=1.2x, i.e., +/-20% jitter).
    let factor_permille = 800u128 + u128::from(hasher.finish() % 401);
    let jittered_ms = (base_ms * factor_permille) / 1000;
    Duration::from_millis(u64::try_from(jittered_ms).unwrap_or(u64::MAX))
}

/// Max concurrent in-flight GitHub `fetch_latest` retry loops per router,
/// preventing a leaked HMAC token from spawning unbounded sleeping tasks.
const MAX_CONCURRENT_LATEST_LOOKUPS: usize = 2;

#[derive(Clone)]
struct LatestLookupLimiter(Arc<tokio::sync::Semaphore>);

#[derive(Clone)]
pub struct AppState {
    pub config: Arc<Config>,
    pub secret: Arc<Vec<u8>>,
    pub latest_source: Arc<dyn LatestSource>,
    pub latest_retry_policy: LatestRetryPolicy,
    pub updater: Updater,
    pub announcer: Announcer,
    pub version_cache: VersionCache,
    /// Short-TTL cache of `systemctl is-active <managed_service>`, so the
    /// unauthenticated `/version` endpoint doesn't fork a subprocess on every
    /// request (the same self-DoS concern that motivates `version_cache`).
    pub service_health_cache: ServiceHealthCache,
    /// Path to the `systemctl` binary. Production is `systemctl` (resolved via
    /// PATH); tests point this at a stub script so the `/version` service-health
    /// reporting can be exercised over the HTTP layer without real systemd.
    pub systemctl_path: PathBuf,
    pub last_update_attempt: Arc<Mutex<Option<Instant>>>,
    pub last_announce_attempt: Arc<Mutex<Option<Instant>>>,
    /// In-flight guard for `POST /update`. `true` while an update's
    /// stop/restart of the gateway service is in progress. A second update
    /// POST that arrives during that window is rejected with `409 Conflict`
    /// rather than spawning a racing `systemctl stop/restart` that could
    /// SIGKILL the freshly started process (the nova 0.2.65 outage; issue
    /// #4271). This is ADDITIONAL to `last_update_attempt`, which only
    /// rate-limits *timing*, not concurrent *overlap*.
    pub update_in_flight: Arc<AtomicBool>,
}

#[derive(Serialize)]
pub struct VersionResponse {
    /// On-disk version of the freenet binary (`freenet --version`). This is
    /// NOT proof the gateway service is running it — see `service_active`.
    pub version: String,
    pub binary_path: String,
    /// Whether the managed gateway systemd unit is currently `active`
    /// (`systemctl is-active <managed_service>`). Added after the v0.2.71
    /// release, where vega's binary was swapped successfully but the service
    /// failed to restart, leaving `/version` reporting the new version while
    /// the gateway was DOWN. The release workflow MUST require this be `true`
    /// before declaring an update successful.
    ///
    /// NOTE: backward compatibility — older release-agent builds omit this
    /// field entirely, so consumers must treat its ABSENCE as "agent predates
    /// the check" (fall back to the binary-only check) rather than a failure.
    pub service_active: bool,
    /// The systemd unit name whose state `service_active` reflects. Surfaced so
    /// the workflow log records which unit was checked.
    pub managed_service: String,
}

#[derive(Deserialize, Serialize)]
pub struct UpdateRequest {
    pub version: String,
    pub issued_at: i64,
}

/// Request body for `POST /announce/river`.
#[derive(Deserialize, Serialize)]
pub struct AnnounceRequest {
    pub message: String,
    pub issued_at: i64,
    /// Release version this announcement is for (bare semver, no leading `v`).
    /// Optional for backward compatibility with older callers; when present it
    /// is forwarded to `announce-to-river.sh` so the script gates the post on
    /// the restarted node reporting this version — the deterministic fix for
    /// the #4496 announce/update race. Validated as strict semver before it
    /// leaves this handler.
    #[serde(default)]
    pub version: Option<String>,
}

/// Successful response from `POST /announce/river`.
#[derive(Serialize)]
pub struct AnnounceResponse {
    pub accepted: bool,
    pub dry_run: bool,
}

/// Successful response from `POST /update`.
///
/// **Caller contract**: a 200/202 response with `no_op == true` means the
/// gateway was already on `target_version`; the agent did NOT spawn the
/// update script. Callers that poll `/version` to confirm the upgrade must
/// inspect `no_op` to distinguish "already there" from "just kicked off".
#[derive(Serialize)]
pub struct UpdateResponse {
    pub accepted: bool,
    pub dry_run: bool,
    pub current_version: String,
    pub target_version: String,
    pub no_op: bool,
}

pub fn build_router(state: AppState) -> Router {
    let lookup_limiter = LatestLookupLimiter(Arc::new(tokio::sync::Semaphore::new(
        MAX_CONCURRENT_LATEST_LOOKUPS,
    )));
    Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/version", get(version_handler))
        .route(
            "/update",
            post(update_handler).layer(DefaultBodyLimit::max(UPDATE_BODY_LIMIT_BYTES)),
        )
        .route(
            "/announce/river",
            post(announce_river_handler).layer(DefaultBodyLimit::max(ANNOUNCE_BODY_LIMIT_BYTES)),
        )
        .layer(Extension(lookup_limiter))
        .with_state(state)
}

async fn version_handler(State(state): State<AppState>) -> Response {
    match state.version_cache.current(&state.config.binary_path).await {
        Ok(v) => {
            // Report the SERVICE's health, not just the on-disk binary: a
            // gateway whose binary was swapped but whose service failed to
            // restart must NOT look like a successful update (vega v0.2.71).
            // Cached with a short TTL so this unauthenticated endpoint doesn't
            // fork systemctl on every hit.
            let service_active = state
                .service_health_cache
                .is_active_with(&state.systemctl_path, &state.config.managed_service)
                .await;
            Json(VersionResponse {
                version: v.to_string(),
                binary_path: state.config.binary_path.display().to_string(),
                service_active,
                managed_service: state.config.managed_service.clone(),
            })
            .into_response()
        }
        Err(e) => {
            tracing::warn!(error = %e, "failed to read freenet --version");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                format!("version unavailable: {e}"),
            )
                .into_response()
        }
    }
}

async fn update_handler(
    State(state): State<AppState>,
    Extension(lookup_limiter): Extension<LatestLookupLimiter>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    // 1. HMAC over raw body — never deserialize untrusted input first.
    let sig = match headers.get(&HEADER_SIGNATURE).and_then(|v| v.to_str().ok()) {
        Some(s) => s,
        None => return (StatusCode::UNAUTHORIZED, "missing X-Signature").into_response(),
    };
    if let Err(e) = verify_signature(&state.secret, &body, sig) {
        tracing::warn!(error = %e, "signature verification failed");
        return (StatusCode::UNAUTHORIZED, "invalid signature").into_response();
    }

    // 2. Parse body
    let req: UpdateRequest = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(e) => return (StatusCode::BAD_REQUEST, format!("bad body: {e}")).into_response(),
    };

    // 3. Replay protection (rejects non-positive issued_at as well)
    if let Err(e) = check_clock_skew(req.issued_at, state.config.clock_skew_tolerance_seconds) {
        return (StatusCode::UNAUTHORIZED, format!("{e}")).into_response();
    }

    // 4. Parse target
    let target = match Version::parse(&req.version) {
        Ok(v) => v,
        Err(e) => return (StatusCode::BAD_REQUEST, format!("bad version: {e}")).into_response(),
    };

    // 5. Read current
    let current = match state.version_cache.current(&state.config.binary_path).await {
        Ok(v) => v,
        Err(e) => {
            tracing::error!(error = %e, "current version read failed");
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                "cannot read current version",
            )
                .into_response();
        }
    };

    // 6. No-op (already on the requested version)
    if target == current {
        return Json(UpdateResponse {
            accepted: true,
            dry_run: state.config.dry_run,
            current_version: current.to_string(),
            target_version: target.to_string(),
            no_op: true,
        })
        .into_response();
    }

    // 7. Refuse downgrade
    if target < current {
        return (
            StatusCode::FORBIDDEN,
            format!("refusing to downgrade from {current} to {target}"),
        )
            .into_response();
    }

    // 8. Independent verification: target must equal GitHub `latest`. A
    //    leaked HMAC token cannot install an arbitrary version this way.
    //    GitHub's `/releases/latest` can lag briefly behind a newly published
    //    release, so retry a bounded number of times when `latest < target` or
    //    on transient lookup errors, capped by `max_elapsed` so total handler
    //    latency stays well below the workflow's 30s curl timeout. Fail fast
    //    without retrying when `latest` is not strictly older than `target`
    //    (including build-metadata mismatches) or on GitHub rate-limit errors
    //    (returned only when the release page redirect failed too).
    let _lookup_permit = match lookup_limiter.0.clone().try_acquire_owned() {
        Ok(permit) => permit,
        Err(_) => {
            tracing::warn!("too many concurrent GitHub latest lookups in flight");
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                "GitHub latest lookup busy; retry shortly",
            )
                .into_response();
        }
    };
    let max_attempts = state.latest_retry_policy.max_attempts.max(1);
    let base_delay = state.latest_retry_policy.retry_delay;
    let deadline = Instant::now() + state.latest_retry_policy.max_elapsed;
    let mut last_seen_latest: Option<Version> = None;
    let mut matched_latest = false;
    for attempt in 1..=max_attempts {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if attempt > 1 && remaining.is_zero() {
            tracing::warn!(
                attempt,
                max_attempts,
                "GitHub latest lookup budget exhausted before retry"
            );
            break;
        }
        let lookup_result = if remaining.is_zero() {
            Err(anyhow::anyhow!("GitHub latest lookup budget exhausted"))
        } else {
            match tokio::time::timeout(remaining, state.latest_source.fetch_latest()).await {
                Ok(res) => res,
                Err(_) => Err(anyhow::anyhow!("GitHub latest lookup timed out")),
            }
        };
        match lookup_result {
            Ok(v) if v == target => {
                matched_latest = true;
                break;
            }
            Ok(v) if v.cmp_precedence(&target).is_lt() => {
                if attempt < max_attempts {
                    tracing::info!(
                        attempt,
                        max_attempts,
                        target = %target,
                        latest = %v,
                        "GitHub latest lags behind requested version; retrying"
                    );
                    last_seen_latest = Some(v);
                    let delay = jittered_retry_delay(base_delay, attempt);
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if !base_delay.is_zero() && remaining <= delay {
                        break;
                    }
                    // Axum cancels this handler future if the client disconnects,
                    // and `max_elapsed` strictly caps total retry wait time.
                    tokio::time::sleep(delay.min(remaining)).await;
                } else {
                    last_seen_latest = Some(v);
                }
            }
            Ok(v) => {
                // Covers both `target < v` and equal-precedence build-metadata
                // mismatches (e.g., `0.2.56+meta` vs `0.2.56`): retrying cannot help.
                return (
                    StatusCode::FORBIDDEN,
                    format!("requested version {target} does not match GitHub latest {v}"),
                )
                    .into_response();
            }
            Err(e) => {
                // Clear any earlier stale version so a subsequent outage or
                // rate-limit error reports 502 rather than masking it as 403.
                last_seen_latest = None;
                if e.downcast_ref::<GitHubRateLimited>().is_some() {
                    tracing::error!(error = %e, "GitHub API rate limit exhausted; failing fast");
                    break;
                }
                if attempt < max_attempts {
                    tracing::warn!(
                        attempt,
                        max_attempts,
                        error = %e,
                        "GitHub latest lookup failed; retrying"
                    );
                    let delay = jittered_retry_delay(base_delay, attempt);
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if !base_delay.is_zero() && remaining <= delay {
                        break;
                    }
                    // Axum cancels this handler future if the client disconnects,
                    // and `max_elapsed` strictly caps total retry wait time.
                    tokio::time::sleep(delay.min(remaining)).await;
                } else {
                    tracing::error!(error = %e, "GitHub latest lookup failed");
                }
            }
        }
    }
    drop(_lookup_permit);
    if !matched_latest {
        // Note: rate-limit window is NOT touched here, so a transient GitHub
        // lag or outage does not lock out a legitimate retry.
        return match last_seen_latest {
            Some(latest) => (
                StatusCode::FORBIDDEN,
                format!("requested version {target} does not match GitHub latest {latest}"),
            )
                .into_response(),
            None => (StatusCode::BAD_GATEWAY, "GitHub lookup failed").into_response(),
        };
    }

    // 9. Rate limit + spawn under a single lock. Holding the mutex across
    //    the spawn serialises concurrent requests, and we only mark the
    //    window consumed on actual spawn-success — so a transient GitHub
    //    5xx or an immediate sudo failure does NOT consume the window.
    //
    //    Acquire with a timeout so a stuck spawn doesn't deadlock all
    //    future requests forever. The probe duration in Updater::run is
    //    1s; allowing 5s here gives 5× headroom while still bounding the
    //    blast radius of a flood of authenticated requests.
    let mut guard = match tokio::time::timeout(
        Duration::from_secs(5),
        state.last_update_attempt.lock(),
    )
    .await
    {
        Ok(g) => g,
        Err(_) => {
            tracing::warn!("update mutex acquire timed out; spawn likely in progress");
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                "update in progress; retry shortly",
            )
                .into_response();
        }
    };
    if let Some(prev) = *guard {
        let since = prev.elapsed();
        let limit = Duration::from_secs(state.config.rate_limit_seconds);
        if since < limit {
            let remaining = (limit - since).as_secs();
            return (
                StatusCode::TOO_MANY_REQUESTS,
                format!("rate-limited; retry in {remaining}s"),
            )
                .into_response();
        }
    }

    // 10. In-flight guard. The rate-limit window above only bounds how OFTEN
    //     updates may start; it does not stop a second update from racing a
    //     restart already in progress. During the nova 0.2.65 rollout two
    //     updates landed ~1s apart: the second's `systemctl stop` SIGKILLed
    //     the process the first had just started, leaving the gateway DOWN.
    //     Claim the in-flight slot here (held across the whole restart window
    //     by `Updater::run`, bounded by a max-hold timeout) and reject any
    //     overlapping update with 409 instead of spawning a racing restart.
    //     See issue #4271.
    let in_flight = match InFlightGuard::try_acquire(&state.update_in_flight) {
        Some(g) => g,
        None => {
            tracing::warn!(
                target = %target,
                "rejecting overlapping update: an update is already in progress"
            );
            return (
                StatusCode::CONFLICT,
                "update already in progress; retry after it completes",
            )
                .into_response();
        }
    };

    if let Err(e) = state.updater.run(&target, in_flight).await {
        tracing::error!(error = %e, "updater spawn failed");
        // `in_flight` was moved into `run` and dropped there on the failure
        // path, so the slot is already free for a retry.
        //
        // Deliberately do NOT update last_update_attempt — the caller
        // should be able to retry once the underlying problem is fixed,
        // without waiting out the full rate-limit window.
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("update command failed: {e}"),
        )
            .into_response();
    }
    *guard = Some(Instant::now());
    drop(guard);

    tracing::info!(
        target = %target,
        current = %current,
        dry_run = state.config.dry_run,
        "update accepted"
    );

    let status = if state.config.dry_run {
        StatusCode::OK
    } else {
        StatusCode::ACCEPTED
    };
    (
        status,
        Json(UpdateResponse {
            accepted: true,
            dry_run: state.config.dry_run,
            current_version: current.to_string(),
            target_version: target.to_string(),
            no_op: false,
        }),
    )
        .into_response()
}

async fn announce_river_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    // 1. HMAC over raw body. We verify FIRST so an unauthenticated
    //    caller can't distinguish "endpoint disabled" (503) from
    //    "endpoint enabled, wrong key" (401) — both look the same.
    //    Otherwise an attacker can fingerprint which gateway runs
    //    `/announce/river` without proving knowledge of the secret.
    let sig = match headers.get(&HEADER_SIGNATURE).and_then(|v| v.to_str().ok()) {
        Some(s) => s,
        None => return (StatusCode::UNAUTHORIZED, "missing X-Signature").into_response(),
    };
    if let Err(e) = verify_signature(&state.secret, &body, sig) {
        tracing::warn!(error = %e, "announce signature verification failed");
        return (StatusCode::UNAUTHORIZED, "invalid signature").into_response();
    }

    // 2. Endpoint is opt-in via config. Off-by-default means a vega-style
    //    install (no Freenet node, no signing key) returns 503 instead of
    //    pretending to succeed.
    if !state.announcer.is_configured() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "river announcements not configured on this gateway",
        )
            .into_response();
    }

    // 2. Parse body
    let req: AnnounceRequest = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(e) => return (StatusCode::BAD_REQUEST, format!("bad body: {e}")).into_response(),
    };

    // 3. Replay protection
    if let Err(e) = check_clock_skew(req.issued_at, state.config.clock_skew_tolerance_seconds) {
        return (StatusCode::UNAUTHORIZED, format!("{e}")).into_response();
    }

    // 4. Sanity-check the message itself. Reject empty, oversize, or
    //    control-character payloads before paying for the sudo spawn.
    if req.message.is_empty() {
        return (StatusCode::BAD_REQUEST, "message must not be empty").into_response();
    }
    if req.message.len() > ANNOUNCE_MESSAGE_MAX_LEN {
        return (
            StatusCode::PAYLOAD_TOO_LARGE,
            format!(
                "message too long ({} bytes; max {})",
                req.message.len(),
                ANNOUNCE_MESSAGE_MAX_LEN
            ),
        )
            .into_response();
    }
    if req.message.chars().any(|c| c == '\0') {
        return (
            StatusCode::BAD_REQUEST,
            "message must not contain NUL bytes",
        )
            .into_response();
    }

    // 5. Rate-limit + spawn. 1-minute window: announcements are
    //    idempotent-ish from the caller's view (CI re-running would
    //    just re-announce), but rate-limiting prevents accidental
    //    storms from a stuck workflow.
    let mut guard = match tokio::time::timeout(
        Duration::from_secs(5),
        state.last_announce_attempt.lock(),
    )
    .await
    {
        Ok(g) => g,
        Err(_) => {
            return (StatusCode::SERVICE_UNAVAILABLE, "announce in progress").into_response();
        }
    };
    if let Some(prev) = *guard {
        if prev.elapsed() < Duration::from_secs(60) {
            return (
                StatusCode::TOO_MANY_REQUESTS,
                "rate-limited; announcements throttled to 1/min",
            )
                .into_response();
        }
    }

    // Validate the optional target version as strict semver before it reaches
    // the script. A malformed value must not be forwarded (the script would
    // then wait forever for a version the node can never report). Rejecting
    // here keeps the version-gate #4496 fix well-defined and gives the caller
    // a clear 400 rather than a silent late failure in journald.
    let target_version = match req.version.as_deref() {
        Some(raw) => {
            let normalized = raw.strip_prefix('v').unwrap_or(raw);
            match Version::parse(normalized) {
                Ok(v) => Some(v.to_string()),
                Err(e) => {
                    return (StatusCode::BAD_REQUEST, format!("bad version {raw:?}: {e}"))
                        .into_response();
                }
            }
        }
        None => None,
    };

    if let Err(e) = state
        .announcer
        .run(&req.message, target_version.as_deref())
        .await
    {
        tracing::error!(error = %e, "announcer spawn failed");
        // Same contract as /update: failure does NOT consume the window.
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("announce command failed: {e}"),
        )
            .into_response();
    }
    *guard = Some(Instant::now());
    drop(guard);

    let status = if state.config.dry_run {
        StatusCode::OK
    } else {
        StatusCode::ACCEPTED
    };
    (
        status,
        Json(AnnounceResponse {
            accepted: true,
            dry_run: state.config.dry_run,
        }),
    )
        .into_response()
}

pub async fn serve(addr: SocketAddr, router: Router) -> Result<()> {
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!(%addr, "release-agent listening");
    axum::serve(listener, router).await?;
    Ok(())
}
