use std::sync::Mutex;
use std::time::Duration;

use anyhow::{Context, Result};
use reqwest::{Client, StatusCode};
use semver::Version;
use serde::Deserialize;

/// Marker error returned when GitHub indicates the unauthenticated API rate
/// limit is exhausted (`X-RateLimit-Remaining: 0` on HTTP 403/429). Callers
/// fail fast on this error rather than burning further quota on retries.
#[derive(Debug, thiserror::Error)]
#[error("GitHub API rate limit exhausted (reset_unix={reset_unix:?})")]
pub struct GitHubRateLimited {
    pub reset_unix: Option<u64>,
}

/// Source of truth for "the latest released version on GitHub". Stored on
/// `AppState` as `Arc<dyn LatestSource>` so integration tests can inject a
/// fake without making real network calls — and so the security-critical
/// `target == latest` check in `update_handler` is automatically tested.
#[async_trait::async_trait]
pub trait LatestSource: Send + Sync {
    async fn fetch_latest(&self) -> Result<Version>;
}

/// Live source backed by `GET /repos/{repo}/releases/latest`.
///
/// Uses conditional `If-None-Match` with the last observed `ETag` alongside
/// `Cache-Control: no-cache`: GitHub's `304 Not Modified` responses do not
/// count against the 60 req/hr unauthenticated IP rate limit, while still
/// bypassing stale edge caches when a new release publishes.
///
/// **Caveat**: GitHub's `/releases/latest` endpoint excludes pre-releases
/// (releases marked with `prerelease=true`). A request for an `-rc1` /
/// `-beta` tag will be refused by `update_handler` even if such a release
/// exists, because it will never equal `latest`. This is intentional — the
/// release agent is for stable rollouts only.
pub struct GitHubLatest {
    pub client: Client,
    pub repo: String,
    /// Optional base URL override (defaults to `https://api.github.com`).
    /// Exposed for local HTTP tests against a mock server.
    pub api_base: Option<String>,
    /// Cached `(etag, version)` from the last 200 OK response so conditional
    /// `If-None-Match` polls return `304 Not Modified` without burning quota.
    etag_cache: Mutex<Option<(String, Version)>>,
}

impl GitHubLatest {
    pub fn new(client: Client, repo: String) -> Self {
        Self {
            client,
            repo,
            api_base: None,
            etag_cache: Mutex::new(None),
        }
    }

    pub fn with_api_base(client: Client, repo: String, api_base: String) -> Self {
        Self {
            client,
            repo,
            api_base: Some(api_base),
            etag_cache: Mutex::new(None),
        }
    }
}

#[derive(Deserialize)]
struct ReleaseInfo {
    tag_name: String,
}

#[async_trait::async_trait]
impl LatestSource for GitHubLatest {
    async fn fetch_latest(&self) -> Result<Version> {
        let base = self.api_base.as_deref().unwrap_or("https://api.github.com");
        let url = format!(
            "{}/repos/{}/releases/latest",
            base.trim_end_matches('/'),
            self.repo
        );

        let cached = self
            .etag_cache
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();

        let mut req = self
            .client
            .get(&url)
            .header("User-Agent", "freenet-release-agent")
            .header("Accept", "application/vnd.github+json")
            .header("Cache-Control", "no-cache")
            .timeout(Duration::from_secs(10));
        if let Some((ref etag, _)) = cached {
            req = req.header("If-None-Match", etag);
        }

        let resp = req.send().await.with_context(|| format!("GET {url}"))?;

        let status = resp.status();
        if status == StatusCode::NOT_MODIFIED {
            if let Some((_, version)) = cached {
                return Ok(version);
            }
            anyhow::bail!("unexpected 304 Not Modified from {url} without cached version");
        }

        if matches!(
            status,
            StatusCode::FORBIDDEN | StatusCode::TOO_MANY_REQUESTS
        ) {
            let remaining = resp
                .headers()
                .get("x-ratelimit-remaining")
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<u64>().ok());
            if remaining == Some(0) || status == StatusCode::TOO_MANY_REQUESTS {
                let reset_unix = resp
                    .headers()
                    .get("x-ratelimit-reset")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.parse::<u64>().ok());
                return Err(GitHubRateLimited { reset_unix }.into());
            }
        }

        let etag = resp
            .headers()
            .get(reqwest::header::ETAG)
            .and_then(|v| v.to_str().ok())
            .map(ToOwned::to_owned);

        let info: ReleaseInfo = resp
            .error_for_status()
            .with_context(|| format!("non-2xx from {url}"))?
            .json()
            .await
            .context("decode release JSON")?;

        let tag = info.tag_name.strip_prefix('v').unwrap_or(&info.tag_name);
        let version =
            Version::parse(tag).with_context(|| format!("parse tag {tag:?} as semver"))?;

        *self.etag_cache.lock().unwrap_or_else(|p| p.into_inner()) =
            etag.map(|e| (e, version.clone()));

        Ok(version)
    }
}

/// Test double — returns a pinned Version. Lives outside `#[cfg(test)]` so
/// integration tests under `tests/` (which compile as separate crates) can
/// also use it.
#[doc(hidden)]
pub struct StaticLatest(pub Version);

#[async_trait::async_trait]
impl LatestSource for StaticLatest {
    async fn fetch_latest(&self) -> Result<Version> {
        Ok(self.0.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Router, http::HeaderMap, response::IntoResponse, routing::get};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn sends_no_cache_uses_etag_for_304_and_detects_rate_limit() {
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_clone = hits.clone();

        let app = Router::new().route(
            "/repos/freenet/freenet-core/releases/latest",
            get(move |headers: HeaderMap| {
                let hits = hits_clone.clone();
                async move {
                    assert_eq!(
                        headers.get("cache-control").and_then(|v| v.to_str().ok()),
                        Some("no-cache"),
                        "must send Cache-Control: no-cache"
                    );
                    let n = hits.fetch_add(1, Ordering::SeqCst);
                    match n {
                        0 => (
                            StatusCode::OK,
                            [("etag", "\"etag-1\"")],
                            r#"{"tag_name":"v1.0.0"}"#,
                        )
                            .into_response(),
                        1 => {
                            assert_eq!(
                                headers.get("if-none-match").and_then(|v| v.to_str().ok()),
                                Some("\"etag-1\""),
                                "second poll must send cached If-None-Match ETag"
                            );
                            StatusCode::NOT_MODIFIED.into_response()
                        }
                        _ => (
                            StatusCode::FORBIDDEN,
                            [
                                ("x-ratelimit-remaining", "0"),
                                ("x-ratelimit-reset", "1700000000"),
                            ],
                            "rate limit exceeded",
                        )
                            .into_response(),
                    }
                }
            }),
        );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let src = GitHubLatest::with_api_base(
            Client::new(),
            "freenet/freenet-core".to_string(),
            format!("http://{addr}"),
        );

        // 1st call: 200 OK caches ETag + version.
        let v1 = src.fetch_latest().await.expect("first fetch");
        assert_eq!(v1, Version::new(1, 0, 0));

        // 2nd call: sends If-None-Match, gets 304 Not Modified, returns cached version.
        let v2 = src.fetch_latest().await.expect("304 cached fetch");
        assert_eq!(v2, Version::new(1, 0, 0));

        // 3rd call: 403 with x-ratelimit-remaining: 0 surfaces GitHubRateLimited.
        let err = src
            .fetch_latest()
            .await
            .expect_err("rate-limited fetch must fail");
        let rl = err
            .downcast_ref::<GitHubRateLimited>()
            .expect("error must downcast to GitHubRateLimited");
        assert_eq!(rl.reset_unix, Some(1_700_000_000));
    }
}
